"""Bot 统一通知模块（纯 HTML 渲染、权威统计重算、节流与终态补偿、限速单通道去重）。

设计原则：
1. 纯 stdlib 可独立 import，不强依赖 Pyrogram 或 loguru，便于单测与无依赖校验。
2. 所有用户可见文案统一使用 ParseMode.HTML，所有外部动态文本必须经过 esc() 转义。
3. 严禁在用户可见文案中使用 em dash（—），终态通知严禁输出文件大小。
4. 节流状态只归 TaskNotifier 持有，外部严禁提前改写进度 bucket。
"""

from __future__ import annotations

import asyncio
from collections import deque
import html
import logging
import os
import re
import threading
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Deque, Dict, Iterable, List, Optional, Sequence, Tuple

try:
    from loguru import logger
except ImportError:  # pragma: no cover - stdlib fallback
    logger = logging.getLogger("module.notify")  # type: ignore[assignment]

from module.language import Language, get_language
from utils.format import (
    create_progress_bar,
    format_byte,
    format_display_filename,
    format_duration_zh,
)

# =============================================================================
# 常量与数据模型
# =============================================================================

MAX_CARD_CHARS = 3800
MAX_FAILED_ITEMS = 5
PROGRESS_STEP_PCT = 20
PROGRESS_BUCKET_STEP = PROGRESS_STEP_PCT
DEFAULT_EDIT_GLOBAL_PER_MIN = 10
DEFAULT_EDIT_WINDOW_SEC = 60.0
MAX_FINAL_RETRIES = 3
ELAPSED_DISPLAY_MIN_SECONDS = 60.0
STOP_PANEL_MAX_ITEMS = 8

_HTML_TAG_RE = re.compile(r"<[^>]+>")


class TaskPhase(str, Enum):
    """任务卡片统一生命周期阶段。"""

    QUEUED = "queued"
    SCANNING = "scanning"
    RUNNING = "running"
    PAUSED = "paused"
    UPLOADING = "uploading"
    LISTENING = "listening"
    COMPLETED = "completed"
    SKIPPED = "skipped"
    FAILED = "failed"
    CANCELLED = "cancelled"
    EMPTY = "empty"


TERMINAL_PHASES = frozenset(
    {
        TaskPhase.COMPLETED,
        TaskPhase.SKIPPED,
        TaskPhase.FAILED,
        TaskPhase.CANCELLED,
        TaskPhase.EMPTY,
    }
)


@dataclass
class FailedItem:
    """失败文件明细项。"""

    msg_id: str = ""
    file_name: str = ""
    error_message: str = ""
    source_link: str = ""


@dataclass
class TaskStats:
    """任务卡片统计快照（权威重算结果）。"""

    total: int = 0
    success: int = 0
    failed: int = 0
    skipped: int = 0
    done: int = 0
    active_count: int = 0
    active_file_name: str = ""
    is_placeholder: bool = False
    progress_pct: int = 0
    speed_bps: float = 0.0
    is_upload: bool = False
    upload_kind: str = ""  # "tg" | "cloud" | ""
    upload_pct: int = 0
    upload_speed_bps: float = 0.0
    upload_speed_text: str = ""
    upload_file_name: str = ""
    completed_file_name: str = ""
    failed_items: List[FailedItem] = field(default_factory=list)
    source_link: str = ""


# =============================================================================
# 轻量中英双语词表（ZH 主 + EN 备，禁止 em dash）
# =============================================================================

_TEXTS: Dict[str, Tuple[str, str]] = {
    # 标题/状态
    "queued": ("排队中", "Queued"),
    "retry_queued": ("重试排队中", "Retry Queued"),
    "downloading": ("下载中", "Downloading"),
    "paused": ("已暂停", "Paused"),
    "download_done": ("下载完成", "Download Complete"),
    "download_failed": ("下载失败", "Download Failed"),
    "skipped": ("已跳过", "Skipped"),
    "cancelled": ("任务已取消", "Task Cancelled"),
    "batch_scanning": ("批量下载 · 扫描中", "Batch Download · Scanning"),
    "batch_downloading": ("批量下载中", "Batch Downloading"),
    "batch_paused": ("批量下载 · 已暂停", "Batch Download · Paused"),
    "batch_done": ("批量下载完成", "Batch Download Complete"),
    "batch_partial": ("批量下载完成（有失败）", "Batch Complete (With Failures)"),
    "batch_failed": ("批量下载失败", "Batch Download Failed"),
    "batch_skipped": ("批量任务已跳过", "Batch Download Skipped"),
    "batch_empty": ("批量下载结束", "Batch Download Ended"),
    "forward_preparing": ("转发准备中", "Preparing Forward"),
    "forward_comments_preparing": ("转发至评论区 · 准备中", "Forward to Comments · Preparing"),
    "forwarding": ("转发中", "Forwarding"),
    "forward_comments_running": ("转发至评论区", "Forwarding to Comments"),
    "forward_done": ("转发完成", "Forward Complete"),
    "forward_partial": ("转发完成（有失败）", "Forward Complete (With Failures)"),
    "forward_failed": ("转发中断", "Forward Interrupted"),
    "forward_empty": ("转发结束", "Forward Ended"),
    "listen_started": ("已开启监听转发", "Listen Forward Started"),
    "listen_running": ("监听转发运行中", "Listen Forward Running"),
    "listen_stopped": ("监听转发已停止", "Listen Forward Stopped"),
    "upload_tg": ("上传至 Telegram", "Uploading to Telegram"),
    "upload_cloud": ("上传至网盘", "Uploading to Cloud"),
    "upload_failed": ("上传失败", "Upload Failed"),
    # 字段与提示
    "source": ("来源", "Source"),
    "range": ("范围", "Range"),
    "latest": ("最新", "Latest"),
    "progress": ("进度", "Progress"),
    "current": ("当前", "Current"),
    "active_files": ("进行中：{n} 个文件", "Active: {n} files"),
    "result": ("结果", "Result"),
    "processed": ("已处理", "Processed"),
    "forwarded_count": ("已转发", "Forwarded"),
    "forwarded_total": ("累计转发", "Total Forwarded"),
    "reason": ("原因", "Reason"),
    "fetching_meta": ("正在获取文件信息…", "Fetching file metadata..."),
    "uploaded_cloud": ("已上传至网盘", "Uploaded to cloud drive"),
    "view_source": ("查看原消息", "View original"),
    "source_short": ("原消息", "Link"),
    "failed_details": ("失败明细", "Failure Details"),
    "more_in_webui": ("… 还有 {n} 条，请在 WebUI 查看", "... {n} more, check WebUI"),
    "no_matching_media": ("范围内无符合条件的媒体", "No matching media in range"),
    "elapsed": ("用时 {dur}", "Elapsed {dur}"),
    "total_n": ("共 {n}", "Total {n}"),
    "success_n": ("成功 {n}", "OK {n}"),
    "failed_n": ("失败 {n}", "Failed {n}"),
    "skipped_n": ("跳过 {n}", "Skipped {n}"),
    "msg_ref": ("消息 #{mid}", "Message #{mid}"),
    # 按钮
    "btn_pause": ("⏸ 暂停", "⏸ Pause"),
    "btn_resume": ("▶ 继续", "▶ Resume"),
    "btn_cancel": ("⏹ 取消", "⏹ Cancel"),
    "btn_stop": ("⏹ 停止", "⏹ Stop"),
    "btn_retry": ("🔄 重试", "🔄 Retry"),
    "btn_force_download": ("⬇️ 强制下载", "⬇️ Force Download"),
    "btn_stop_all": ("全部停止", "Stop All"),
    "btn_close": ("关闭", "Close"),
    "btn_confirm_stop_all": ("确认全部停止", "Confirm Stop All"),
    "btn_back": ("返回", "Back"),
    # 限速通知（V2：权威 FloodWait 420 / 全局静默限速 / 网络超时异常三通道隔离）
    "throttle_flood_title": ("Telegram 官方限速暂停", "Telegram Official Rate Limit"),
    "throttle_flood_wait": ("需等待 {wait}，到期后自动继续", "Waiting {wait}, will resume automatically"),
    "throttle_flood_recovered_title": ("Telegram 官方限速已结束", "Telegram Rate Limit Ended"),
    "throttle_flood_recovered_body": ("队列已自动恢复下载", "Download queue resumed automatically"),
    "throttle_scope": ("影响：{scope}", "Scope: {scope}"),
    "throttle_suspected_title": ("全局下载进入静默限速", "Global Silent Rate Limit"),
    "throttle_suspected_body": (
        "近 {sustain} 全局均速低于 {threshold}/s",
        "Global average speed stayed below {threshold}/s over {sustain}",
    ),
    "throttle_suspected_hint": ("任务继续运行中，稳定恢复后将通知你", "Tasks remain running; you will be notified on recovery"),
    "throttle_silent_low_body": (
        "近 {window} 全局均速 {avg}（累计 {total}，活跃任务 {tasks} 个）",
        "Global avg {avg} over {window} ({total}, {tasks} active tasks)",
    ),
    "throttle_silent_stall_body": (
        "全局已连续 {stall} 无新增下载字节（活跃任务 {tasks} 个）",
        "No global download progress for {stall} ({tasks} active tasks)",
    ),
    "throttle_silent_starvation_body": (
        "{starved}/{tasks} 任务持续无数据 {sustain}（占比 {pct}%，任务饿死型限速）",
        "{starved}/{tasks} tasks stalled for {sustain} ({pct}% starved, task starvation throttle)",
    ),
    "throttle_timeout_title": ("网络/代理连接异常", "Network / Proxy Connection Issue"),
    "throttle_timeout_body": (
        "连续出现连接超时，暂停 {wait} 后自动重试",
        "Repeated connection timeouts; pausing {wait} before retry",
    ),
    "throttle_timeout_body_count": (
        "连续 {count} 次连接超时，暂停 {wait} 后自动重试",
        "{count} consecutive connection timeouts; pausing {wait} before retry",
    ),
    "throttle_timeout_hint": (
        "请检查代理节点或网络连通性",
        "Please check proxy node or network connectivity",
    ),
    "throttle_recovered_title": ("全局限速已恢复", "Global Rate Limit Recovered"),
    "throttle_recovered_speed": ("近 {window} 稳定均速 {speed}/s（累计 {total}），任务继续处理中", "Stable avg {speed}/s over {window} ({total}); tasks continuing"),
    "throttle_recovered_speed_simple": ("下载速度恢复正常（当前 {speed}/s）", "Download speed back to normal ({speed}/s)"),
    "throttle_recovered_plain": ("限速冷却结束，继续处理中", "Rate-limit cooldown ended, resuming"),
    # 回调 toast 与 /stop 面板交互文案
    "toast_invalid_action": ("无效的操作", "Invalid action"),
    "toast_task_finished": ("该任务已结束", "Task already finished"),
    "toast_paused": ("已暂停", "Paused"),
    "toast_resumed": ("已继续", "Resumed"),
    "toast_cancelled": ("已取消", "Cancelled"),
    "toast_stopped": ("已停止", "Stopped"),
    "toast_unsupported": ("不支持的操作", "Unsupported action"),
    "toast_retry_unavailable": ("该任务已不在失败列表或已在队列中", "Task is no longer failed or already queued"),
    "toast_retry_queued": ("已重新加入下载队列", "Re-added to download queue"),
    "toast_force_unavailable": ("该跳过任务不可强制下载或已在队列中", "Skipped task is not force-downloadable or already queued"),
    "toast_force_queued": ("已加入强制下载队列", "Queued for force download"),
    "toast_closed": ("已关闭", "Closed"),
    "toast_confirm_stop_all": ("请确认是否全部停止", "Please confirm stopping all tasks"),
    "toast_all_stopped": ("已全部停止", "All tasks stopped"),
    "toast_btn_expired_stop": ("该按钮已过期，请重新发送 /stop", "Button expired, please send /stop again"),
    "toast_btn_expired": ("该按钮已过期", "Button expired"),
    "panel_closed_msg": ("已关闭停止面板", "Stop panel closed"),
    "panel_all_stopped_msg": ("⏹ <b>已停止全部任务</b>（共 {n} 个）", "⏹ <b>Stopped all tasks</b> ({n} total)"),
    # 跳过原因
    "skip_file_exists": ("文件已存在", "File already exists"),
    "skip_format_excluded": ("格式不在下载范围", "Media type not in download list"),
    "skip_no_media": ("消息无媒体", "No media in message"),
    "skip_duplicate_file": ("重复文件", "Duplicate file"),
    "skip_duplicate_file_in_channel": ("重复文件（已在频道 {channel} 下载）", "Duplicate file (already downloaded in {channel})"),
    "skip_duplicate_version": ("已有更高清版本", "Higher-quality version already exists"),
    "skip_duplicate_inflight": ("重复文件正在下载", "Duplicate file is currently downloading"),
    "skip_matched_channel": ("命中频道", "Matched channel"),
    "skip_matched_resolution": ("已有清晰度", "Existing quality"),
}


def _resolve_lang(lang: Optional[Language] = None) -> Language:
    resolved = lang if isinstance(lang, Language) else get_language()
    return Language.EN if resolved is Language.EN else Language.ZH


def _S(key: str, lang: Optional[Language] = None, **kwargs: Any) -> str:
    pair = _TEXTS.get(key)
    if not pair:
        return key
    template = pair[1] if _resolve_lang(lang) is Language.EN else pair[0]
    if kwargs:
        return template.format(**kwargs)
    return template


def notify_text(key: str, lang: Optional[Language] = None, **kwargs: Any) -> str:
    """获取中英双语通知/交互文案（供 bot 回调 toast、面板等模块复用）。"""
    return _S(key, lang, **kwargs)


_SKIP_REASON_ALIASES: Dict[str, str] = {
    "file_exists": "skip_file_exists",
    "文件已存在": "skip_file_exists",
    "file already exists": "skip_file_exists",
    "format_excluded": "skip_format_excluded",
    "格式不在下载范围": "skip_format_excluded",
    "media type not in download list": "skip_format_excluded",
    "no_media": "skip_no_media",
    "消息无媒体": "skip_no_media",
    "no media in message": "skip_no_media",
    "duplicate_file": "skip_duplicate_file",
    "重复文件": "skip_duplicate_file",
    "duplicate file": "skip_duplicate_file",
    "duplicate_version": "skip_duplicate_version",
    "已有更高清版本": "skip_duplicate_version",
    "higher-quality version already exists": "skip_duplicate_version",
    "duplicate_inflight": "skip_duplicate_inflight",
    "重复文件正在下载": "skip_duplicate_inflight",
    "duplicate file is currently downloading": "skip_duplicate_inflight",
}


def format_skip_reason(reason: Any, lang: Optional[Language] = None) -> str:
    """将跳过原因键或中文/英文原文格式化为当前语言文案。"""
    raw = str(reason or "").strip()
    if not raw:
        return _S("skip_file_exists", lang)
    mapped_key = _SKIP_REASON_ALIASES.get(raw) or _SKIP_REASON_ALIASES.get(raw.lower())
    if mapped_key:
        return _S(mapped_key, lang)
    return raw


# =============================================================================
# 转义、错误归一化、链接构造与预算裁剪
# =============================================================================

def esc(text: Any) -> str:
    """HTML 转义（仅转义 & < >，安全用于 Telegram ParseMode.HTML）。"""
    if text is None:
        return ""
    return html.escape(str(text), quote=False)


def esc_attr(text: Any) -> str:
    """HTML 属性值转义（转义 & < > " '，安全用于 href="..." 等属性）。"""
    if text is None:
        return ""
    return html.escape(str(text), quote=True)


def _strip_em_dash(text: str) -> str:
    """清理潜在 em dash，保证用户可见文案不含 —。"""
    return text.replace("\u2014", "-")


def build_source_link(chat_id: Any, msg_id: Any, username: str = "") -> str:
    """构造可点击的 Telegram 消息链接。"""
    if not msg_id:
        return ""
    if username:
        return f"https://t.me/{str(username).lstrip('@')}/{msg_id}"
    if not chat_id:
        return ""
    cid_str = str(chat_id).strip()
    if not cid_str or cid_str == "0":
        return ""
    if cid_str.startswith("-100"):
        return f"https://t.me/c/{cid_str[4:]}/{msg_id}"
    if cid_str.startswith("-"):
        return f"https://t.me/c/{cid_str[1:]}/{msg_id}"
    return ""


def humanize_error(raw: Any, max_len: int = 60, lang: Optional[Language] = None) -> str:
    """将底层异常/错误文本归一化为用户可读的简短摘要（≤ max_len 字符，无堆栈与类名）。"""
    is_en = _resolve_lang(lang) is Language.EN
    text = str(raw or "").strip()
    if not text:
        return "Unknown error" if is_en else "未知错误"

    upper = text.upper()
    lower = text.lower()

    mappings = (
        (("CHANNEL_PRIVATE", "CHAT_ADMIN_REQUIRED", "CHANNEL_INVALID", "CHAT_WRITE_FORBIDDEN"),
         ("无权访问该频道/群组", "No permission to access this chat")),
        (("MESSAGE_ID_INVALID", "MESSAGE_EMPTY"),
         ("消息不存在或已删除", "Message does not exist or was deleted")),
        (("FILE_REFERENCE_EXPIRED", "FILE_REFERENCE_INVALID"),
         ("文件引用已过期", "File reference expired")),
        (("PEER_ID_INVALID", "USERNAME_NOT_OCCUPIED", "USERNAME_INVALID"),
         ("无效的群组或频道链接", "Invalid chat or channel link")),
        (("FLOOD_WAIT", "FLOOD_PREMIUM_WAIT", "FLOODWAIT"),
         ("触发 Telegram 限速", "Telegram rate limit triggered")),
        (("TIMEOUTERROR", "TIMED OUT", "REQUEST TIMED OUT"),
         ("网络连接超时", "Network connection timed out")),
        (("CONNECTIONERROR", "CONNECTION LOST", "CLIENT HAS NOT BEEN STARTED"),
         ("网络连接中断", "Network connection lost")),
        (("USER_DEACTIVATED", "AUTH_KEY_UNREGISTERED", "SESSION_REVOKED"),
         ("账号会话失效，请重新登录", "Account session expired")),
    )

    for tokens, (zh_msg, en_msg) in mappings:
        if any(tok in upper or tok.lower() in lower for tok in tokens):
            # 若原文已是清晰中文说明（如“文件引用过期（重试3次后失败）”），保留更具体中文信息
            if not is_en and any("\u4e00" <= ch <= "\u9fff" for ch in text):
                break
            return en_msg if is_en else zh_msg

    # 剥离 <class '...'> 前缀、换行、多余空白与 em dash
    cleaned = re.sub(r"<class '[^']+'>\s*:?\s*", "", text)
    cleaned = _strip_em_dash(cleaned)
    first_line = cleaned.splitlines()[0].strip() if cleaned.splitlines() else ""
    first_line = re.sub(r"\s+", " ", first_line).strip()
    if not first_line:
        return "Unknown error" if is_en else "未知错误"

    limit = max(8, int(max_len or 60))
    if len(first_line) > limit:
        return first_line[: limit - 1].rstrip() + "…"
    return first_line


def _is_valid_chat_title(title: Any, from_user_id: Any = None) -> bool:
    s = str(title or "").strip()
    if not s or s.lower() == "none":
        return False
    if from_user_id not in (None, "", 0) and s == str(from_user_id):
        return False
    return True


def _strip_html_tags(text: str) -> str:
    """HTML 发送失败时的纯文本兜底。"""
    plain = _HTML_TAG_RE.sub("", text)
    return html.unescape(plain)


def _format_speed_rate(speed_bps: float) -> str:
    """将字节/秒格式化为速度字符串（不含 /s）。"""
    try:
        val = max(0.0, float(speed_bps or 0.0))
    except (TypeError, ValueError):
        val = 0.0
    if val <= 0:
        return ""
    if val >= 1024 * 1024:
        return f"{val / (1024 * 1024):.1f} MB"
    if val >= 1024:
        return f"{val / 1024:.0f} KB"
    return f"{int(val)} B"


def _parse_percentage_int(raw: Any) -> int:
    """安全解析 '52%' / '52.3%' / 52 为 [0, 100] 整数。"""
    s = str(raw or "").strip().rstrip("%").strip()
    try:
        val = int(float(s))
    except (TypeError, ValueError):
        val = 0
    return max(0, min(100, val))


def _norm_id(val: Any) -> str:
    if val is None:
        return ""
    return str(val).strip()


def _is_forward_node(node: Any) -> bool:
    task_type = getattr(node, "task_type", None)
    type_name = getattr(task_type, "name", str(task_type or ""))
    if type_name in ("Forward", "ListenForward"):
        return True
    return bool(getattr(node, "upload_telegram_chat_id", None))


def _is_listen_node(node: Any) -> bool:
    task_type = getattr(node, "task_type", None)
    return getattr(task_type, "name", str(task_type or "")) == "ListenForward"


def _is_single_download_node(node: Any) -> bool:
    return getattr(node, "limit", 0) == 1 and not _is_forward_node(node)


def _display_id(node: Any) -> str:
    did = str(getattr(node, "task_id_display", "") or "").strip()
    if did:
        return did
    tid = getattr(node, "task_id", "")
    return str(tid) if tid not in (None, "") else "0"


def _get_status_name(status_obj: Any) -> str:
    if status_obj is None:
        return ""
    return str(getattr(status_obj, "name", status_obj))


def _node_task_keys(node: Any) -> set:
    keys = set()
    tid = getattr(node, "task_id", None)
    if tid not in (None, "", 0):
        keys.add(str(tid))
    did = getattr(node, "task_id_display", "")
    if did:
        keys.add(str(did))
    return keys


# =============================================================================
# 权威统计重算（按 msg_id 集合去重）
# =============================================================================

def compute_task_stats(
    node: Any,
    download_result: Optional[Dict[str, Dict[str, Any]]] = None,
    failed_downloads: Optional[Sequence[Dict[str, Any]]] = None,
    *,
    is_terminal: bool = False,
) -> TaskStats:
    """权威重算任务统计，按 msg_id 集合去重，杜绝总数/成功/失败/跳过错位。"""
    stats = TaskStats()
    task_keys = _node_task_keys(node)
    norm_chat_id = _norm_id(getattr(node, "chat_id", ""))
    is_forward = _is_forward_node(node)
    is_cancelled = bool(getattr(node, "is_stop_transmission", False))

    # 1. 收集当前任务的活跃/已完成下载记录（同时匹配 task_id 与 task_id_display）
    active_entries: List[Tuple[str, Dict[str, Any]]] = []
    success_ids: set = set()
    completed_file_name = ""
    fallback_source_link = ""

    if download_result:
        # 优先扫描目标 chat，也兼容重定向 chat_id 的条目
        for cid, messages in download_result.items():
            if not isinstance(messages, dict):
                continue
            for mid, val in messages.items():
                if not isinstance(val, dict):
                    continue
                v_tid = str(val.get("task_id", "") or "")
                v_did = str(val.get("task_id_display", "") or "")
                matched = bool(task_keys & {k for k in (v_tid, v_did) if k})
                if not matched:
                    continue
                mid_str = _norm_id(mid)
                total_sz = int(val.get("total_size", 0) or 0)
                down_bt = int(val.get("down_byte", 0) or 0)
                fname = str(val.get("file_name", "") or "")
                if total_sz > 0 and down_bt >= total_sz:
                    success_ids.add(mid_str)
                    if fname and not completed_file_name:
                        completed_file_name = fname
                elif total_sz > 0:
                    active_entries.append((mid_str, val))

    # 2. 检查上传状态（Telegram 上传 & 网盘 rclone 上传）
    upload_stat_dict = getattr(node, "upload_stat_dict", None) or {}
    tg_up_total = 0
    tg_up_done = 0
    tg_up_speed = 0.0
    tg_up_name = ""
    for _mid, uval in upload_stat_dict.items():
        u_total = int(getattr(uval, "total_size", 0) or 0)
        u_done = int(getattr(uval, "upload_size", 0) or 0)
        if u_total > 0 and u_done < u_total:
            tg_up_total += u_total
            tg_up_done += u_done
            tg_up_speed += max(0.0, float(getattr(uval, "upload_speed", 0) or 0))
            if not tg_up_name:
                tg_up_name = str(getattr(uval, "file_name", "") or "")

    cloud_stat_dict = getattr(node, "cloud_drive_upload_stat_dict", None) or {}
    cloud_active = None
    for _mid, cval in cloud_stat_dict.items():
        c_trans = str(getattr(cval, "transferred", "") or "")
        c_total = str(getattr(cval, "total", "") or "")
        c_pct = _parse_percentage_int(getattr(cval, "percentage", 0))
        if c_pct < 100 and (not c_total or c_trans != c_total):
            cloud_active = (cval, c_pct)
            break

    if tg_up_total > 0:
        stats.is_upload = True
        stats.upload_kind = "tg"
        stats.upload_pct = max(0, min(100, int(tg_up_done * 100 / tg_up_total)))
        stats.upload_speed_bps = tg_up_speed
        stats.upload_speed_text = _format_speed_rate(tg_up_speed)
        stats.upload_file_name = tg_up_name
    elif cloud_active is not None:
        cval, c_pct = cloud_active
        stats.is_upload = True
        stats.upload_kind = "cloud"
        stats.upload_pct = c_pct
        stats.upload_speed_text = str(getattr(cval, "speed", "") or "").strip()
        stats.upload_file_name = str(getattr(cval, "file_name", "") or "")

    # 3. 活跃下载聚合进度与速率
    if active_entries:
        stats.active_count = len(active_entries)
        total_bytes = 0
        down_bytes = 0
        total_speed = 0.0
        placeholder_only = True
        first_fname = ""
        for _mid, val in active_entries:
            ts = int(val.get("total_size", 0) or 0)
            db = int(val.get("down_byte", 0) or 0)
            fn = str(val.get("file_name", "") or "")
            if ts > 1:
                placeholder_only = False
                total_bytes += ts
                down_bytes += min(db, ts)
                total_speed += max(0.0, float(val.get("download_speed", 0) or 0))
                if fn and not first_fname:
                    first_fname = fn
            elif not first_fname and fn and fn != "获取文件信息中...":
                first_fname = fn
        stats.is_placeholder = placeholder_only
        stats.active_file_name = first_fname or str(getattr(node, "current_file_name", "") or "")
        stats.speed_bps = total_speed
        if total_bytes > 0:
            stats.progress_pct = max(0, min(100, int(down_bytes * 100 / total_bytes)))
        else:
            stats.progress_pct = 0

    # 4. 收集失败明细（无视 node.failed_download_task 门控，按 msg_id 去重）
    failed_by_mid: Dict[str, FailedItem] = {}

    def _add_failed_item(mid_val: Any, fname: str, err: str, slink: str) -> None:
        mid_k = _norm_id(mid_val) or f"anon_{len(failed_by_mid)}"
        if mid_k in failed_by_mid:
            existing = failed_by_mid[mid_k]
            if not existing.file_name and fname:
                existing.file_name = fname
            if not existing.source_link and slink:
                existing.source_link = slink
            if (not existing.error_message or existing.error_message == "未知错误") and err:
                existing.error_message = err
            return
        failed_by_mid[mid_k] = FailedItem(
            msg_id=_norm_id(mid_val),
            file_name=str(fname or ""),
            error_message=str(err or ""),
            source_link=str(slink or ""),
        )

    if failed_downloads:
        for item in failed_downloads:
            if not isinstance(item, dict):
                continue
            f_tid = str(item.get("task_id", "") or "")
            f_int_tid = str(item.get("internal_task_id", "") or "")
            f_db_id = str(item.get("db_id") or item.get("id") or "")
            if task_keys & {k for k in (f_tid, f_int_tid, f_db_id) if k}:
                slink = str(item.get("source_link", "") or "")
                if not slink:
                    slink = build_source_link(item.get("chat_id"), item.get("msg_id"))
                _add_failed_item(
                    item.get("msg_id", ""),
                    str(item.get("file_name", "") or ""),
                    str(item.get("error_message", "") or ""),
                    slink,
                )

    # P2: 转发任务非受保护分支记录的失败明细
    for fitem in getattr(node, "forward_failed_items", None) or []:
        if isinstance(fitem, FailedItem):
            _add_failed_item(fitem.msg_id, fitem.file_name, fitem.error_message, fitem.source_link)
        elif isinstance(fitem, dict):
            slink = str(fitem.get("source_link", "") or "")
            if not slink:
                slink = build_source_link(
                    fitem.get("chat_id") or getattr(node, "chat_id", 0),
                    fitem.get("msg_id"),
                )
            _add_failed_item(
                fitem.get("msg_id", ""),
                str(fitem.get("file_name", "") or ""),
                str(fitem.get("error_message", "") or ""),
                slink,
            )

    # 5. 分支汇总：转发/监听 vs 下载
    if is_forward:
        stats.success = int(getattr(node, "success_forward_task", 0) or 0)
        stats.skipped = max(
            int(getattr(node, "skip_forward_task", 0) or 0),
            int(getattr(node, "skip_download_task", 0) or 0),
        )
        raw_failed = int(getattr(node, "failed_forward_task", 0) or 0)
        stats.failed_items = list(failed_by_mid.values())
        stats.failed = max(raw_failed, len(stats.failed_items))
        stats.done = stats.success + stats.failed + stats.skipped
        total_hint = max(
            int(getattr(node, "total_forward_task", 0) or 0),
            int(getattr(node, "total_task", 0) or 0),
        )
        if is_terminal and not is_cancelled:
            stats.total = stats.done
        else:
            stats.total = max(total_hint, stats.done)
    else:
        dl_status = getattr(node, "download_status", None) or {}
        for mid, st in dl_status.items():
            mid_k = _norm_id(mid)
            st_name = _get_status_name(st)
            if st_name == "SuccessDownload":
                success_ids.add(mid_k)
            elif st_name == "FailedDownload" and mid_k not in failed_by_mid:
                slink = build_source_link(getattr(node, "chat_id", 0), mid)
                _add_failed_item(mid_k, "", str(getattr(node, "error_summary", "") or ""), slink)

        failed_ids = {k for k in failed_by_mid.keys() if not k.startswith("anon_")}
        # 成功优先于失败（如果重下成功），跳过排除已成功和已失败
        failed_ids -= success_ids
        skipped_ids: set = set()
        if not is_cancelled:
            for mid, st in dl_status.items():
                mid_k = _norm_id(mid)
                if _get_status_name(st) == "SkipDownload" and mid_k not in success_ids and mid_k not in failed_ids:
                    skipped_ids.add(mid_k)

        stats.failed_items = [
            it for k, it in failed_by_mid.items() if k not in success_ids
        ]

        # 以 msg_id 集合为准，无集合记录时兼容回落到 node 计数器
        stats.success = len(success_ids) if (success_ids or dl_status) else int(getattr(node, "success_download_task", 0) or 0)
        stats.failed = len(stats.failed_items) if (stats.failed_items or dl_status) else int(getattr(node, "failed_download_task", 0) or 0)
        if is_cancelled:
            stats.skipped = len(skipped_ids)
        else:
            stats.skipped = len(skipped_ids) if (skipped_ids or dl_status) else int(getattr(node, "skip_download_task", 0) or 0)

        # 保障计数与 node 计数器的单向一致性（例如某些单测只设置了 node.success_download_task）
        if not dl_status and not download_result and not failed_downloads:
            stats.success = max(stats.success, int(getattr(node, "success_download_task", 0) or 0))
            stats.failed = max(stats.failed, int(getattr(node, "failed_download_task", 0) or 0))
            if not is_cancelled:
                stats.skipped = max(stats.skipped, int(getattr(node, "skip_download_task", 0) or 0))

        stats.done = stats.success + stats.failed + stats.skipped
        total_task = int(getattr(node, "total_task", 0) or 0)
        if is_terminal and not is_cancelled:
            # 终态严格满足 total == success + failed + skipped
            stats.total = stats.done
        else:
            # 区分入队待下载文件与过滤器跳过数，避免过滤跳过把非终态进度撑成 100%
            queued_done = max(
                int(getattr(node, "total_download_task", 0) or 0),
                stats.success + stats.failed + int(getattr(node, "skip_download_task", 0) or 0),
            )
            remaining_queued = max(0, total_task - queued_done)
            stats.total = max(total_task, stats.done + remaining_queued)

        # 批量下载进度百分比按已完成数/总数计算（有总数时）
        if not _is_single_download_node(node) and stats.total > 0:
            stats.progress_pct = max(0, min(100, int(stats.done * 100 / stats.total)))

    # 6. 文件名与来源链接兜底
    stats.completed_file_name = (
        completed_file_name
        or stats.active_file_name
        or str(getattr(node, "current_file_name", "") or "")
    )
    if not stats.completed_file_name and stats.failed_items:
        stats.completed_file_name = stats.failed_items[0].file_name

    if stats.failed_items and stats.failed_items[0].source_link:
        fallback_source_link = stats.failed_items[0].source_link
    if not fallback_source_link:
        src_cid = getattr(node, "source_chat_id", 0) or getattr(node, "chat_id", 0)
        src_mid = getattr(node, "source_message_id", 0)
        if not src_mid:
            dl_status = getattr(node, "download_status", None) or {}
            if dl_status:
                src_mid = next(iter(dl_status.keys()))
        fallback_source_link = build_source_link(src_cid, src_mid)
    stats.source_link = fallback_source_link

    return stats


# =============================================================================
# 阶段判定与纯 HTML 渲染函数族
# =============================================================================

def resolve_task_phase(
    node: Any,
    stats: TaskStats,
    *,
    force_phase: Optional[TaskPhase] = None,
    is_terminal_hint: bool = False,
    is_paused: bool = False,
) -> TaskPhase:
    """根据 node 与 stats 推断当前所处 TaskPhase。"""
    if force_phase is not None:
        return force_phase

    if _is_listen_node(node):
        if getattr(node, "is_stop_transmission", False) or not getattr(node, "is_running", True):
            return TaskPhase.CANCELLED
        return TaskPhase.LISTENING

    if getattr(node, "is_stop_transmission", False):
        return TaskPhase.CANCELLED

    is_single = _is_single_download_node(node)
    is_forward = _is_forward_node(node)

    # 判断是否已到终态
    node_finished = False
    is_finish_fn = getattr(node, "is_finish", None)
    if callable(is_finish_fn):
        try:
            node_finished = bool(is_finish_fn())
        except Exception:
            node_finished = False

    if is_terminal_hint or node_finished:
        if is_forward:
            if stats.done == 0 and getattr(node, "error_summary", ""):
                return TaskPhase.FAILED
            if stats.done == 0:
                return TaskPhase.EMPTY
            if stats.success == 0 and stats.failed > 0 and getattr(node, "error_summary", ""):
                return TaskPhase.FAILED
            return TaskPhase.COMPLETED
        if is_single:
            if stats.failed > 0:
                return TaskPhase.FAILED
            if stats.success > 0:
                return TaskPhase.COMPLETED
            if stats.skipped > 0:
                return TaskPhase.SKIPPED
            if getattr(node, "error_summary", ""):
                return TaskPhase.FAILED
            return TaskPhase.COMPLETED
        # 批量下载终态
        if stats.done == 0 and getattr(node, "total_task", 0) == 0:
            if getattr(node, "error_summary", ""):
                return TaskPhase.FAILED
            return TaskPhase.EMPTY
        if stats.success == 0 and stats.failed == 0 and stats.skipped > 0:
            return TaskPhase.SKIPPED
        if stats.success == 0 and stats.failed > 0 and stats.skipped == 0:
            return TaskPhase.FAILED
        return TaskPhase.COMPLETED

    # 非终态判断
    if is_paused:
        return TaskPhase.PAUSED
    if stats.is_upload:
        return TaskPhase.UPLOADING

    cur_phase = str(getattr(node, "phase", "") or "")
    if cur_phase == TaskPhase.PAUSED.value and not is_paused:
        cur_phase = str(getattr(node, "_pre_pause_phase", "") or "")
    if is_forward:
        if stats.done > 0 or stats.active_count > 0 or getattr(node, "is_running", False):
            return TaskPhase.RUNNING
        return TaskPhase.SCANNING

    if not is_single:
        if stats.done > 0 or stats.active_count > 0 or getattr(node, "total_task", 0) > 0:
            return TaskPhase.RUNNING
        if cur_phase == TaskPhase.SCANNING.value or getattr(node, "is_running", False):
            return TaskPhase.SCANNING
        return TaskPhase.QUEUED

    # 单文件进行中 vs 排队中
    if stats.active_count > 0 or stats.progress_pct > 0:
        return TaskPhase.RUNNING
    if cur_phase == TaskPhase.RUNNING.value:
        return TaskPhase.RUNNING
    return TaskPhase.QUEUED


def _format_result_summary(stats: TaskStats, lang: Optional[Language] = None) -> str:
    """构建紧凑汇总串，为 0 的次要项自动折叠（例如：共 10 · 成功 6 · 失败 2 · 跳过 2）。"""
    parts = [_S("total_n", lang, n=stats.total)]
    parts.append(_S("success_n", lang, n=stats.success))
    if stats.failed > 0:
        parts.append(_S("failed_n", lang, n=stats.failed))
    if stats.skipped > 0:
        parts.append(_S("skipped_n", lang, n=stats.skipped))
    return " · ".join(parts)


def _format_elapsed_line(node: Any, now: Optional[float], lang: Optional[Language]) -> str:
    created = float(getattr(node, "created_at", 0) or 0)
    if created <= 0:
        return ""
    cur = time.time() if now is None else float(now)
    elapsed = cur - created
    if elapsed < ELAPSED_DISPLAY_MIN_SECONDS:
        return ""
    if _resolve_lang(lang) is Language.EN:
        mins, secs = divmod(int(elapsed), 60)
        hours, mins = divmod(mins, 60)
        dur = f"{hours}h{mins}m" if hours else f"{mins}m{secs}s"
    else:
        dur = format_duration_zh(elapsed, compact=True)
    return _S("elapsed", lang, dur=dur)


def _format_failed_line(idx: int, item: FailedItem, lang: Optional[Language]) -> str:
    fallback = _S("msg_ref", lang, mid=item.msg_id or "?")
    fname = format_display_filename(item.file_name, max_width=24, fallback=fallback)
    err = humanize_error(item.error_message, max_len=32, lang=lang)
    line = f"{idx}. {esc(fname)} - {esc(err)}"
    if item.source_link:
        line += f' (<a href="{esc_attr(item.source_link)}">{esc(_S("source_short", lang))}</a>)'
    return line


def _append_failed_block_with_budget(
    base_lines: List[str],
    failed_items: Sequence[FailedItem],
    total_failed: int,
    lang: Optional[Language],
    budget: int = MAX_CARD_CHARS,
) -> str:
    """按 MAX_FAILED_ITEMS 与 3800 字符硬预算渲染失败明细块，保证 HTML 标签完整闭合。"""
    if not failed_items:
        fallback_only = "\n".join(base_lines)
        if len(fallback_only) <= budget:
            return fallback_only
    else:
        header = f"<b>{esc(_S('failed_details', lang))}</b>"
        total_count = max(total_failed, len(failed_items))
        max_show = min(MAX_FAILED_ITEMS, len(failed_items))

        # 从最多 5 条开始逐步缩减直到满足硬预算
        for show_n in range(max_show, -1, -1):
            lines = list(base_lines)
            if show_n > 0:
                lines.append("")
                lines.append(header)
                for idx in range(show_n):
                    lines.append(_format_failed_line(idx + 1, failed_items[idx], lang))
                remain = total_count - show_n
                if remain > 0:
                    lines.append(esc(_S("more_in_webui", lang, n=remain)))
            elif total_count > 0:
                lines.append(esc(_S("more_in_webui", lang, n=total_count)))

            candidate = "\n".join(lines)
            if len(candidate) <= budget:
                return candidate

    # 极端兜底：基础行本身超长时转为纯文本先截断再 HTML 转义，确保合法 HTML 且严格 <= budget
    fallback_text = "\n".join(base_lines)
    if len(fallback_text) <= budget:
        return fallback_text
    if budget <= 0:
        return ""
    plain = _strip_html_tags(fallback_text)
    max_body = max(0, budget - 1)
    hi = min(len(plain), max_body)
    escaped = esc(plain[:hi])
    while len(escaped) > max_body and hi > 0:
        excess = len(escaped) - max_body
        hi = max(0, hi - max(1, (excess + 3) // 4))
        escaped = esc(plain[:hi])
    return f"{escaped}…"


def _format_range_label(node: Any, lang: Optional[Language]) -> str:
    start_id = int(getattr(node, "start_offset_id", 0) or 0)
    end_id = int(getattr(node, "end_offset_id", 0) or 0)
    end_label = _S("latest", lang) if end_id == 0 else f"#{end_id}"
    return f"#{start_id} → {end_label}"


def _format_progress_line(pct: int, speed_bps: float = 0.0, speed_text: str = "", show_speed: bool = True) -> str:
    bar = create_progress_bar(pct)
    if show_speed:
        sp = speed_text.strip() if speed_text else _format_speed_rate(speed_bps)
        if sp:
            if not sp.endswith("/s") and not speed_text:
                sp = f"{sp}/s"
            return f"{bar} {pct}% · {esc(sp)}"
    return f"{bar} {pct}%"


def render_task_card(
    node: Any,
    phase: TaskPhase,
    stats: TaskStats,
    *,
    lang: Optional[Language] = None,
    now: Optional[float] = None,
) -> str:
    """渲染单文件 / 批量 / 转发 / 监听 / 上传任务卡片（纯 HTML，终态严禁含文件大小）。"""
    did = esc(_display_id(node))
    from_uid = getattr(node, "from_user_id", None)
    src_title = str(getattr(node, "source_chat_title", "") or "").strip()
    has_src = _is_valid_chat_title(src_title, from_uid)
    dst_title = str(getattr(node, "dst_chat_title", "") or "").strip()
    if not _is_valid_chat_title(dst_title):
        dst_cid = getattr(node, "upload_telegram_chat_id", None)
        dst_title = str(dst_cid) if dst_cid else ""

    is_listen = _is_listen_node(node)
    is_forward = _is_forward_node(node)
    is_single = _is_single_download_node(node)
    is_comment = bool(getattr(node, "is_reply_comment", False))

    # --- 1) 实时监听转发 ---
    if is_listen:
        if phase is TaskPhase.CANCELLED:
            lines = [f"⏹ <b>{esc(_S('listen_stopped', lang))}</b>  <code>#{did}</code>"]
            route = f"{esc(src_title or str(getattr(node, 'chat_id', '')))} → {esc(dst_title)}"
            lines.append(route)
            tail = _build_forward_count_parts(stats, lang)
            lines.append(f"{esc(_S('forwarded_total', lang))}：{tail}")
            return "\n".join(lines)

        title_key = "listen_running" if stats.done > 0 else "listen_started"
        lines = [f"📡 <b>{esc(_S(title_key, lang))}</b>  <code>#{did}</code>"]
        route = f"{esc(src_title or str(getattr(node, 'chat_id', '')))} → {esc(dst_title)}"
        lines.append(route)
        tail = _build_forward_count_parts(stats, lang)
        lines.append(f"{esc(_S('forwarded_count', lang))}：{tail}")
        return "\n".join(lines)

    # --- 2) 上传子阶段（非终态，仅非转发任务走独立上传卡；转发任务保留源→目标与已处理数） ---
    if phase is TaskPhase.UPLOADING and stats.is_upload and not is_forward:
        if stats.upload_kind == "cloud":
            title = _S("upload_cloud", lang)
            sp_text = stats.upload_speed_text
            sp_bps = 0.0
        else:
            title = _S("upload_tg", lang)
            sp_text = ""
            sp_bps = stats.upload_speed_bps
        lines = [f"⬆️ <b>{esc(title)}</b>  <code>#{did}</code>"]
        up_fname = format_display_filename(
            stats.upload_file_name or stats.completed_file_name,
            max_width=36,
            fallback="",
        )
        if up_fname:
            lines.append(esc(up_fname))
        lines.append(_format_progress_line(stats.upload_pct, speed_bps=sp_bps, speed_text=sp_text, show_speed=True))
        return "\n".join(lines)

    # --- 3) 转发任务 ---
    if is_forward:
        route = f"{esc(src_title or str(getattr(node, 'chat_id', '')))} → {esc(dst_title)}"
        if phase in (TaskPhase.QUEUED, TaskPhase.SCANNING):
            title_key = "forward_comments_preparing" if is_comment else "forward_preparing"
            lines = [
                f"⏳ <b>{esc(_S(title_key, lang))}</b>  <code>#{did}</code>",
                route,
                f"{esc(_S('range', lang))}：{esc(_format_range_label(node, lang))}",
            ]
            return "\n".join(lines)

        if phase in (TaskPhase.RUNNING, TaskPhase.PAUSED, TaskPhase.UPLOADING):
            icon = "⏸" if phase is TaskPhase.PAUSED else "➡️"
            title_key = "paused" if phase is TaskPhase.PAUSED else (
                "forward_comments_running" if is_comment else "forwarding"
            )
            lines = [f"{icon} <b>{esc(_S(title_key, lang))}</b>  <code>#{did}</code>", route]
            total_part = f"/{stats.total}" if stats.total > 0 else ""
            sub_parts = [_S("success_n", lang, n=stats.success)]
            if stats.failed > 0:
                sub_parts.append(_S("failed_n", lang, n=stats.failed))
            if stats.skipped > 0:
                sub_parts.append(_S("skipped_n", lang, n=stats.skipped))
            lines.append(f"{esc(_S('processed', lang))}：{stats.done}{total_part}（{' · '.join(sub_parts)}）")
            if stats.is_upload:
                lines.append(
                    f"⬆️ {esc(_S('upload_tg', lang))} "
                    + _format_progress_line(stats.upload_pct, speed_bps=stats.upload_speed_bps, show_speed=(phase is not TaskPhase.PAUSED))
                )
            elif stats.active_count > 0 and not stats.is_placeholder:
                lines.append(
                    f"⬇️ {esc(_S('downloading', lang))} "
                    + _format_progress_line(stats.progress_pct, speed_bps=stats.speed_bps, show_speed=(phase is not TaskPhase.PAUSED))
                )
            return "\n".join(lines)

        if phase is TaskPhase.CANCELLED:
            lines = [f"⏹ <b>{esc(_S('cancelled', lang))}</b>  <code>#{did}</code>", route]
            if stats.done > 0:
                total_part = f"/{stats.total}" if stats.total > 0 else ""
                lines.append(
                    f"{esc(_S('processed', lang))}：{stats.done}{total_part}（{_S('success_n', lang, n=stats.success)}）"
                )
            return "\n".join(lines)

        if phase is TaskPhase.EMPTY:
            return "\n".join(
                [
                    f"⏭ <b>{esc(_S('forward_empty', lang))}</b>  <code>#{did}</code>",
                    route,
                    esc(_S("no_matching_media", lang)),
                ]
            )

        if phase is TaskPhase.FAILED:
            err = humanize_error(getattr(node, "error_summary", ""), max_len=60, lang=lang)
            lines = [
                f"❌ <b>{esc(_S('forward_failed', lang))}</b>  <code>#{did}</code>",
                route,
                f"{esc(_S('processed', lang))}：{_S('success_n', lang, n=stats.success)} · {_S('failed_n', lang, n=stats.failed)}",
                f"{esc(_S('reason', lang))}：{esc(err)}",
            ]
            return _append_failed_block_with_budget(lines, stats.failed_items, stats.failed, lang)

        # COMPLETED（含部分失败）
        has_fail = stats.failed > 0
        icon = "⚠️" if has_fail else "✅"
        title_key = "forward_partial" if has_fail else "forward_done"
        lines = [
            f"{icon} <b>{esc(_S(title_key, lang))}</b>  <code>#{did}</code>",
            route,
            f"{esc(_S('result', lang))}：{_format_result_summary(stats, lang)}",
        ]
        elapsed_line = _format_elapsed_line(node, now, lang)
        if elapsed_line:
            lines.append(esc(elapsed_line))
        if has_fail:
            return _append_failed_block_with_budget(lines, stats.failed_items, stats.failed, lang)
        return "\n".join(lines)

    # --- 4) 单文件下载 ---
    if is_single:
        fname = format_display_filename(
            stats.completed_file_name or stats.active_file_name or getattr(node, "current_file_name", ""),
            max_width=36,
            fallback="",
        )
        if phase is TaskPhase.QUEUED:
            title_key = "retry_queued" if getattr(node, "is_retry", False) else "queued"
            lines = [f"⏳ <b>{esc(_S(title_key, lang))}</b>  <code>#{did}</code>"]
            if fname:
                lines.append(esc(fname))
            if has_src:
                lines.append(f"{esc(_S('source', lang))}：{esc(src_title)}")
            return "\n".join(lines)

        if phase is TaskPhase.RUNNING:
            lines = [f"⬇️ <b>{esc(_S('downloading', lang))}</b>  <code>#{did}</code>"]
            if stats.is_placeholder and not fname:
                lines.append(f"<i>{esc(_S('fetching_meta', lang))}</i>")
            elif fname:
                lines.append(esc(fname))
            elif has_src:
                lines.append(f"{esc(_S('source', lang))}：{esc(src_title)}")
            lines.append(_format_progress_line(stats.progress_pct, speed_bps=stats.speed_bps, show_speed=True))
            return "\n".join(lines)

        if phase is TaskPhase.PAUSED:
            lines = [f"⏸ <b>{esc(_S('paused', lang))}</b>  <code>#{did}</code>"]
            if fname:
                lines.append(esc(fname))
            elif has_src:
                lines.append(f"{esc(_S('source', lang))}：{esc(src_title)}")
            lines.append(_format_progress_line(stats.progress_pct, show_speed=False))
            return "\n".join(lines)

        if phase is TaskPhase.COMPLETED:
            lines = [f"✅ <b>{esc(_S('download_done', lang))}</b>  <code>#{did}</code>"]
            if fname:
                lines.append(esc(fname))
            if has_src:
                lines.append(f"{esc(_S('source', lang))}：{esc(src_title)}")
            if int(getattr(node, "upload_success_count", 0) or 0) > 0:
                lines.append(esc(_S("uploaded_cloud", lang)))
            elapsed_line = _format_elapsed_line(node, now, lang)
            if elapsed_line:
                lines.append(esc(elapsed_line))
            return "\n".join(lines)

        if phase is TaskPhase.SKIPPED:
            raw_skip = str(getattr(node, "skip_reason", "") or "").strip()
            dedupe_meta = getattr(node, "dedupe_meta", None)
            if not isinstance(dedupe_meta, dict):
                dedupe_meta = {}
            matched = dedupe_meta.get("matched") if isinstance(dedupe_meta.get("matched"), dict) else {}
            matched_channel = str(matched.get("chat_title") or "").strip()
            matched_res = str(matched.get("resolution") or matched.get("resolution_tag") or "").strip()

            if raw_skip == "duplicate_file":
                if matched_channel:
                    reason_text = _S("skip_duplicate_file_in_channel", lang, channel=matched_channel)
                else:
                    reason_text = _S("skip_duplicate_file", lang)
                if _resolve_lang(lang) is Language.EN:
                    lines = [f"⏭️ <b>{esc(_S('skipped', lang))}: {esc(reason_text)}</b>  <code>#{did}</code>"]
                else:
                    lines = [f"⏭️ <b>{esc(_S('skipped', lang))}：{esc(reason_text)}</b>  <code>#{did}</code>"]
            elif raw_skip == "duplicate_version":
                reason_text = _S("skip_duplicate_version", lang)
                if _resolve_lang(lang) is Language.EN:
                    lines = [f"⏭️ <b>{esc(_S('skipped', lang))}: {esc(reason_text)}</b>  <code>#{did}</code>"]
                else:
                    lines = [f"⏭️ <b>{esc(_S('skipped', lang))}：{esc(reason_text)}</b>  <code>#{did}</code>"]
                if matched_channel:
                    lines.append(f"{esc(_S('skip_matched_channel', lang))}：{esc(matched_channel)}")
                if matched_res:
                    lines.append(f"{esc(_S('skip_matched_resolution', lang))}：{esc(matched_res)}")
            elif raw_skip == "duplicate_inflight":
                lines = [f"⏳ <b>{esc(_S('skip_duplicate_inflight', lang))}</b>  <code>#{did}</code>"]
                if matched_channel:
                    lines.append(f"{esc(_S('skip_matched_channel', lang))}：{esc(matched_channel)}")
            else:
                skip_reason = format_skip_reason(raw_skip, lang=lang)
                if _resolve_lang(lang) is Language.EN:
                    lines = [f"⏭ <b>{esc(_S('skipped', lang))} ({esc(skip_reason)})</b>  <code>#{did}</code>"]
                else:
                    lines = [f"⏭ <b>{esc(_S('skipped', lang))}（{esc(skip_reason)}）</b>  <code>#{did}</code>"]
            if fname:
                lines.append(esc(fname))
            elif has_src:
                lines.append(f"{esc(_S('source', lang))}：{esc(src_title)}")
            return "\n".join(lines)

        if phase is TaskPhase.CANCELLED:
            lines = [f"⏹ <b>{esc(_S('cancelled', lang))}</b>  <code>#{did}</code>"]
            if fname:
                lines.append(esc(fname))
            elif has_src:
                lines.append(f"{esc(_S('source', lang))}：{esc(src_title)}")
            return "\n".join(lines)

        # FAILED（带归一化原因 + 可点击链接，无文件大小）
        lines = [f"❌ <b>{esc(_S('download_failed', lang))}</b>  <code>#{did}</code>"]
        f_item = stats.failed_items[0] if stats.failed_items else None
        raw_name = (f_item.file_name if f_item and f_item.file_name else "") or fname
        if raw_name:
            lines.append(esc(format_display_filename(raw_name, max_width=36)))
        else:
            mid = (f_item.msg_id if f_item and f_item.msg_id else "") or str(getattr(node, "source_message_id", "") or "")
            if mid:
                ref = _S("msg_ref", lang, mid=mid)
                if has_src:
                    ref = f"{ref}（{src_title}）"
                lines.append(esc(ref))
            elif has_src:
                lines.append(f"{esc(_S('source', lang))}：{esc(src_title)}")
        raw_err = (f_item.error_message if f_item and f_item.error_message else "") or getattr(node, "error_summary", "")
        lines.append(f"{esc(_S('reason', lang))}：{esc(humanize_error(raw_err, max_len=60, lang=lang))}")
        src_link = (f_item.source_link if f_item and f_item.source_link else "") or stats.source_link
        if src_link:
            lines.append(f'<a href="{esc_attr(src_link)}">{esc(_S("view_source", lang))}</a>')
        return "\n".join(lines)

    # --- 5) 批量下载（/download） ---
    if phase in (TaskPhase.QUEUED, TaskPhase.SCANNING):
        lines = [f"⏳ <b>{esc(_S('batch_scanning', lang))}</b>  <code>#{did}</code>"]
        src_label = src_title or str(getattr(node, "chat_id", ""))
        lines.append(f"{esc(_S('source', lang))}：{esc(src_label)}（{esc(_format_range_label(node, lang))}）")
        return "\n".join(lines)

    if phase in (TaskPhase.RUNNING, TaskPhase.PAUSED):
        icon = "⏸" if phase is TaskPhase.PAUSED else "⬇️"
        title_key = "batch_paused" if phase is TaskPhase.PAUSED else "batch_downloading"
        lines = [f"{icon} <b>{esc(_S(title_key, lang))}</b>  <code>#{did}</code>"]
        if has_src:
            lines.append(f"{esc(_S('source', lang))}：{esc(src_title)}")
        total_display = max(stats.total, stats.done)
        pct = int(stats.done * 100 / total_display) if total_display > 0 else stats.progress_pct
        lines.append(f"{esc(_S('progress', lang))}：{stats.done}/{total_display}  ({pct}%)")
        bar = create_progress_bar(pct)
        sp = _format_speed_rate(stats.speed_bps) if phase is TaskPhase.RUNNING else ""
        lines.append(f"{bar} {esc(sp)}/s" if sp else bar)
        if stats.active_count > 1:
            lines.append(esc(_S("active_files", lang, n=stats.active_count)))
        elif stats.active_count == 1 and stats.active_file_name:
            cur_name = format_display_filename(stats.active_file_name, max_width=32)
            lines.append(f"{esc(_S('current', lang))}：{esc(cur_name)}")
        return "\n".join(lines)

    if phase is TaskPhase.EMPTY:
        lines = [f"⏭ <b>{esc(_S('batch_empty', lang))}</b>  <code>#{did}</code>"]
        if has_src:
            lines.append(f"{esc(_S('source', lang))}：{esc(src_title)}")
        lines.append(esc(_S("no_matching_media", lang)))
        return "\n".join(lines)

    if phase is TaskPhase.SKIPPED:
        lines = [f"⏭️ <b>{esc(_S('batch_skipped', lang))}</b>  <code>#{did}</code>"]
        if has_src:
            lines.append(f"{esc(_S('source', lang))}：{esc(src_title)}")
        lines.append(f"{esc(_S('result', lang))}：{_format_result_summary(stats, lang)}")
        elapsed_line = _format_elapsed_line(node, now, lang)
        if elapsed_line:
            lines.append(esc(elapsed_line))
        return "\n".join(lines)

    if phase is TaskPhase.CANCELLED:
        lines = [f"⏹ <b>{esc(_S('cancelled', lang))}</b>  <code>#{did}</code>"]
        if has_src:
            lines.append(f"{esc(_S('source', lang))}：{esc(src_title)}")
        if stats.done > 0:
            total_part = f"/{stats.total}" if stats.total > 0 else ""
            lines.append(
                f"{esc(_S('processed', lang))}：{stats.done}{total_part}（{_S('success_n', lang, n=stats.success)}）"
            )
        return "\n".join(lines)

    # 批量终态（COMPLETED / FAILED）
    all_failed = stats.success == 0 and stats.failed > 0
    has_fail = stats.failed > 0 or phase is TaskPhase.FAILED
    if all_failed or (phase is TaskPhase.FAILED and stats.success == 0):
        icon = "❌"
        title_key = "batch_failed"
    elif has_fail:
        icon = "⚠️"
        title_key = "batch_partial"
    else:
        icon = "✅"
        title_key = "batch_done"

    lines = [f"{icon} <b>{esc(_S(title_key, lang))}</b>  <code>#{did}</code>"]
    if has_src:
        lines.append(f"{esc(_S('source', lang))}：{esc(src_title)}")
    lines.append(f"{esc(_S('result', lang))}：{_format_result_summary(stats, lang)}")
    elapsed_line = _format_elapsed_line(node, now, lang)
    if elapsed_line:
        lines.append(esc(elapsed_line))
    if has_fail:
        if not stats.failed_items and getattr(node, "error_summary", ""):
            lines.append(f"{esc(_S('reason', lang))}：{esc(humanize_error(node.error_summary, 60, lang))}")
            return "\n".join(lines)
        return _append_failed_block_with_budget(lines, stats.failed_items, stats.failed, lang)
    return "\n".join(lines)


def _build_forward_count_parts(stats: TaskStats, lang: Optional[Language]) -> str:
    parts = [str(stats.success)]
    extras = []
    if stats.failed > 0:
        extras.append(_S("failed_n", lang, n=stats.failed))
    if stats.skipped > 0:
        extras.append(_S("skipped_n", lang, n=stats.skipped))
    if extras:
        return f"{parts[0]}（{' · '.join(extras)}）"
    return parts[0]


# =============================================================================
# 菜单、命令报错、/get_info、/stop 与限速告警纯渲染函数
# =============================================================================

def render_help_menu(lang: Optional[Language] = None) -> str:
    if _resolve_lang(lang) is Language.EN:
        return (
            "<b>tgdown Media Downloader</b>\n\n"
            "<b>Quick Actions</b>\n"
            "• Send a message link → Download single item\n"
            "• Forward media to bot → Download that media\n\n"
            "<b>Commands</b>\n"
            "/download <code>link start end [filter]</code> Batch download\n"
            "/forward <code>src dst start end [filter]</code> Batch forward\n"
            "/forward_to_comments <code>src dst start end</code> Forward to comments\n"
            "/listen_forward <code>src dst [filter]</code> Live listen &amp; forward\n"
            "/stop Manage or stop running tasks\n"
            "/get_info <code>link</code> Inspect chat &amp; message info\n\n"
            "<i>More: /set_language zh|en · Ad rules /add_ad /remove_ad /set_ad</i>"
        )
    return (
        "<b>tgdown 媒体下载助手</b>\n\n"
        "<b>快捷操作</b>\n"
        "• 直接发送消息链接 → 下载单条\n"
        "• 转发媒体给机器人 → 下载该媒体\n\n"
        "<b>常用命令</b>\n"
        "/download <code>链接 起始ID 结束ID [过滤]</code> 批量下载\n"
        "/forward <code>源 目标 起始ID 结束ID [过滤]</code> 批量转发\n"
        "/forward_to_comments <code>源 目标 起始ID 结束ID</code> 转发到评论区\n"
        "/listen_forward <code>源 目标 [过滤]</code> 实时监听转发\n"
        "/stop 管理/停止运行中的任务\n"
        "/get_info <code>链接</code> 查看群组与消息信息\n\n"
        "<i>其他：/set_language zh|en · 广告规则 /add_ad /remove_ad /set_ad</i>"
    )


def get_bot_commands_spec(lang: Optional[Language] = None) -> List[Tuple[str, str]]:
    """精简后的 7 个核心 Bot 快捷菜单命令。"""
    if _resolve_lang(lang) is Language.EN:
        return [
            ("help", "Show help menu"),
            ("download", "Batch download media"),
            ("forward", "Batch forward messages"),
            ("forward_to_comments", "Forward media to post comments"),
            ("listen_forward", "Live listen and forward"),
            ("stop", "Manage or stop running tasks"),
            ("get_info", "Inspect chat and message info"),
        ]
    return [
        ("help", "查看帮助菜单"),
        ("download", "批量下载历史媒体"),
        ("forward", "批量转发到目标群"),
        ("forward_to_comments", "转发媒体到评论区"),
        ("listen_forward", "实时监听并自动转发"),
        ("stop", "管理或停止运行中的任务"),
        ("get_info", "查看群组与消息信息"),
    ]


def render_get_info(entity: Any, meta_data: Any = None, lang: Optional[Language] = None) -> str:
    """精简 /get_info 模板：仅输出非空字段，剔除重复别名与所有 None。"""
    is_en = _resolve_lang(lang) is Language.EN
    lines = [f"<b>{'Message Info' if is_en else '消息信息'}</b>"]

    if entity is not None:
        title = (
            getattr(entity, "title", None)
            or " ".join(
                p for p in (getattr(entity, "first_name", None), getattr(entity, "last_name", None)) if p
            ).strip()
            or getattr(entity, "username", None)
            or str(getattr(entity, "id", ""))
        )
        eid = getattr(entity, "id", None)
        lbl = "Chat" if is_en else "群组"
        if eid is not None:
            lines.append(f"{lbl}：{esc(title)}（<code>{esc(eid)}</code>）")
        else:
            lines.append(f"{lbl}：{esc(title)}")
        uname = getattr(entity, "username", None)
        if uname:
            lines.append(f"{'Username' if is_en else '用户名'}：@{esc(uname)}")

    if meta_data is not None:
        mid = getattr(meta_data, "message_id", None)
        mtype = getattr(meta_data, "media_type", None)
        if mid is not None or mtype:
            parts = []
            if mid is not None:
                parts.append(f"<code>#{esc(mid)}</code>")
            if mtype:
                parts.append(esc(mtype))
            lines.append(f"{'Message' if is_en else '消息'}：{' · '.join(parts)}")

        fname = getattr(meta_data, "media_file_name", None)
        if fname:
            lines.append(
                f"{'File' if is_en else '文件'}：{esc(format_display_filename(fname, max_width=40))}"
            )

        fsize = getattr(meta_data, "media_file_size", None)
        if fsize:
            lines.append(f"{'Size' if is_en else '大小'}：{esc(format_byte(fsize))}")

        w = getattr(meta_data, "media_width", None)
        h = getattr(meta_data, "media_height", None)
        dur = getattr(meta_data, "media_duration", None)
        spec_parts = []
        if w and h:
            spec_parts.append(f"{w}x{h}")
        if dur:
            spec_parts.append(format_duration_zh(dur, compact=True) if not is_en else f"{dur}s")
        if spec_parts:
            lines.append(f"{'Spec' if is_en else '规格'}：{' · '.join(spec_parts)}")

        mdate = getattr(meta_data, "message_date", None)
        if mdate:
            lines.append(f"{'Time' if is_en else '时间'}：{esc(mdate)}")

        sender_name = getattr(meta_data, "sender_name", None)
        if sender_name:
            lines.append(f"{'Sender' if is_en else '发送者'}：@{esc(sender_name)}")

    return "\n".join(lines)


def render_stop_panel(
    active_tasks: Sequence[Any],
    *,
    confirm_all: bool = False,
    lang: Optional[Language] = None,
) -> str:
    is_en = _resolve_lang(lang) is Language.EN
    count = len(active_tasks)
    if count == 0:
        return "No running tasks" if is_en else "当前没有运行中的任务"
    if confirm_all:
        if is_en:
            return f"⚠️ <b>Confirm Stop All</b>\nStop all {count} running tasks?"
        return f"⚠️ <b>确认全部停止</b>\n确定要停止当前全部 {count} 个运行中的任务吗？"
    if is_en:
        return f"⏹ <b>Select Task to Stop</b>\nRunning: {count}"
    return f"⏹ <b>选择要停止的任务</b>\n当前运行中：{count} 个"


def render_error_invalid_link(lang: Optional[Language] = None) -> str:
    if _resolve_lang(lang) is Language.EN:
        return (
            "❌ <b>Invalid Link</b>\n"
            "Please send a complete message link, e.g.:\n"
            "<code>https://t.me/channel/123</code> or <code>https://t.me/c/123456/78</code>"
        )
    return (
        "❌ <b>链接无效</b>\n"
        "请发送完整的消息链接，例如：\n"
        "<code>https://t.me/channel/123</code> 或 <code>https://t.me/c/123456/78</code>"
    )


def render_error_msg_unavailable(lang: Optional[Language] = None) -> str:
    if _resolve_lang(lang) is Language.EN:
        return (
            "❌ <b>Message Unavailable</b>\n"
            "The message may have been deleted, or the account has not joined the chat"
        )
    return (
        "❌ <b>无法获取该消息</b>\n"
        "消息可能已删除，或账号未加入该群组/频道"
    )


def render_error_no_media(lang: Optional[Language] = None) -> str:
    if _resolve_lang(lang) is Language.EN:
        return "❌ <b>No Downloadable Media</b>\nPlease forward a message containing media or send a message link"
    return "❌ <b>未检测到可下载媒体</b>\n请转发包含媒体的消息，或直接发送消息链接"


def render_duplicate_task(existing_display_id: str = "", lang: Optional[Language] = None) -> str:
    tag = f"  <code>#{esc(existing_display_id)}</code>" if existing_display_id else ""
    if _resolve_lang(lang) is Language.EN:
        return f"⚠️ <b>Already in Queue</b>{tag}\nThis message is already downloading or queued"
    return f"⚠️ <b>已在队列中</b>{tag}\n该消息正在下载或排队，无需重复提交"


def render_storage_error(err: Any, lang: Optional[Language] = None) -> str:
    short = humanize_error(err, max_len=60, lang=lang)
    if _resolve_lang(lang) is Language.EN:
        return f"❌ <b>Failed to Create Task</b>\nReason: {esc(short)}"
    return f"❌ <b>创建任务失败</b>\n原因：{esc(short)}"


def render_forward_ack(
    source_title: str = "",
    file_name: str = "",
    lang: Optional[Language] = None,
) -> str:
    """转发媒体即时占位卡（<0.5s 发送，后续由正式任务卡原地编辑复用）。"""
    is_en = _resolve_lang(lang) is Language.EN
    if is_en:
        lines = ["⏳ <b>Forward Received</b>", "Resolving source and adding to queue..."]
    else:
        lines = ["⏳ <b>已收到转发</b>", "正在解析来源并加入队列…"]
    short_name = format_display_filename(file_name, max_width=36, fallback="") if file_name else ""
    if short_name:
        lines.append(esc(short_name))
    clean_src = str(source_title or "").strip()
    if clean_src:
        sep = ": " if is_en else "："
        lines.append(f"{esc(_S('source', lang))}{sep}{esc(clean_src)}")
    return "\n".join(lines)


def render_error_download_usage(lang: Optional[Language] = None) -> str:
    if _resolve_lang(lang) is Language.EN:
        return (
            "❌ <b>Invalid Arguments</b>\n"
            "Usage: <code>/download chat_link start_id end_id [filter]</code>\n"
            "Example: <code>/download https://t.me/c/123456/1 1 0</code>\n"
            "<i>Use 0 as end_id to download until the latest message</i>"
        )
    return (
        "❌ <b>参数格式错误</b>\n"
        "用法：<code>/download 群链接 起始ID 结束ID [过滤条件]</code>\n"
        "示例：<code>/download https://t.me/c/123456/1 1 0</code>\n"
        "<i>结束ID 填 0 表示直到最新消息</i>"
    )


def render_error_range_invalid(start_id: int, end_id: int, lang: Optional[Language] = None) -> str:
    if _resolve_lang(lang) is Language.EN:
        return (
            "❌ <b>Invalid Message Range</b>\n"
            f"End ID ({end_id}) cannot be smaller than Start ID ({start_id})"
        )
    return (
        "❌ <b>消息范围无效</b>\n"
        f"结束 ID（{end_id}）不能小于起始 ID（{start_id}）"
    )


def render_error_forward_usage(cmd: str = "forward", lang: Optional[Language] = None) -> str:
    is_en = _resolve_lang(lang) is Language.EN
    if cmd == "forward_to_comments":
        if is_en:
            return (
                "❌ <b>Invalid Arguments</b>\n"
                "Usage: <code>/forward_to_comments src_link post_link start_id end_id</code>"
            )
        return (
            "❌ <b>参数格式错误</b>\n"
            "用法：<code>/forward_to_comments 源链接 目标帖子链接 起始ID 结束ID</code>"
        )
    if cmd == "listen_forward":
        if is_en:
            return (
                "❌ <b>Invalid Arguments</b>\n"
                "Usage: <code>/listen_forward src_link dst_link [filter]</code>"
            )
        return (
            "❌ <b>参数格式错误</b>\n"
            "用法：<code>/listen_forward 源链接 目标链接 [过滤条件]</code>"
        )
    if is_en:
        return (
            "❌ <b>Invalid Arguments</b>\n"
            "Usage: <code>/forward src_link dst_link start_id end_id [filter]</code>"
        )
    return (
        "❌ <b>参数格式错误</b>\n"
        "用法：<code>/forward 源链接 目标链接 起始ID 结束ID [过滤条件]</code>"
    )


def render_error_forward_self(lang: Optional[Language] = None) -> str:
    if _resolve_lang(lang) is Language.EN:
        return "❌ <b>Invalid Target</b>\nCannot forward to this bot, which would cause an infinite loop"
    return "❌ <b>目标无效</b>\n不能转发给当前机器人，会导致循环触发"


def render_error_filter_syntax(err: Any, lang: Optional[Language] = None) -> str:
    short = humanize_error(err, max_len=80, lang=lang)
    if _resolve_lang(lang) is Language.EN:
        return f"❌ <b>Filter Syntax Error</b>\n<code>{esc(short)}</code>"
    return f"❌ <b>过滤条件语法错误</b>\n<code>{esc(short)}</code>"


def render_error_chat_resolve(err: Any = "", lang: Optional[Language] = None) -> str:
    is_en = _resolve_lang(lang) is Language.EN
    short = humanize_error(err, max_len=60, lang=lang) if err else ""
    if is_en:
        body = f"\nReason: {esc(short)}" if short else "\nPlease check the group or channel link"
        return f"❌ <b>Failed to Resolve Chat</b>{body}"
    body = f"\n原因：{esc(short)}" if short else "\n请检查频道或群组链接是否正确"
    return f"❌ <b>无法解析群组/频道</b>{body}"


def render_error_get_info_usage(lang: Optional[Language] = None) -> str:
    if _resolve_lang(lang) is Language.EN:
        return "❌ <b>Invalid Arguments</b>\nUsage: <code>/get_info message_link</code>"
    return "❌ <b>参数格式错误</b>\n用法：<code>/get_info 消息链接</code>"


def render_language_usage(lang: Optional[Language] = None) -> str:
    if _resolve_lang(lang) is Language.EN:
        return "❌ <b>Invalid Arguments</b>\nUsage: <code>/set_language zh</code> or <code>/set_language en</code>"
    return "❌ <b>参数格式错误</b>\n用法：<code>/set_language zh</code> 或 <code>/set_language en</code>"


def render_language_updated(new_lang: Language) -> str:
    if new_lang is Language.EN:
        return "✅ <b>Language updated to English (EN)</b>"
    return f"✅ <b>语言已切换为中文（{esc(new_lang.name)}）</b>"


def render_ad_usage(cmd: str, lang: Optional[Language] = None) -> str:
    is_en = _resolve_lang(lang) is Language.EN
    usages = {
        "add_ad": ("/add_ad 关键词", "/add_ad keyword"),
        "remove_ad": ("/remove_ad 关键词", "/remove_ad keyword"),
        "add_replace_ad": ("/add_replace_ad 消息链接 关键词", "/add_replace_ad message_link keyword"),
        "remove_replace_ad": ("/remove_replace_ad 消息链接 关键词", "/remove_replace_ad message_link keyword"),
        "set_ad": ("/set_ad 群链接 [广告文案]", "/set_ad chat_link [ad_text]"),
    }
    zh_u, en_u = usages.get(cmd, (f"/{cmd}", f"/{cmd}"))
    if is_en:
        return f"❌ <b>Invalid Arguments</b>\nUsage: <code>{esc(en_u)}</code>"
    return f"❌ <b>参数格式错误</b>\n用法：<code>{esc(zh_u)}</code>"


def render_ad_result(action: str, detail: str = "", ok: bool = True, lang: Optional[Language] = None) -> str:
    is_en = _resolve_lang(lang) is Language.EN
    icon = "✅" if ok else "⚠️"
    labels = {
        "added": ("已添加广告过滤规则", "Ad filter added"),
        "exists": ("该广告过滤规则已存在", "Ad filter already exists"),
        "removed": ("已移除广告过滤规则", "Ad filter removed"),
        "not_found": ("未找到该广告过滤规则", "Ad filter not found"),
        "set_group": ("已设置群组广告文案", "Group advertisement updated"),
        "cleared_group": ("已清除该群组广告文案", "Group advertisement removed"),
        "no_group_ad": ("该群组尚未设置广告文案", "No advertisement set for this chat"),
        "failed": ("广告规则操作失败", "Ad filter operation failed"),
    }
    zh_lbl, en_lbl = labels.get(action, ("操作完成", "Done"))
    title = en_lbl if is_en else zh_lbl
    if action == "failed":
        icon = "❌"
    if detail:
        return f"{icon} <b>{esc(title)}</b>\n{esc(detail)}"
    return f"{icon} <b>{esc(title)}</b>"


def _format_window_bytes(num_bytes: int) -> str:
    val = max(0, int(num_bytes or 0))
    if val >= 1024 * 1024:
        return f"{val / (1024 * 1024):.1f} MB"
    if val >= 1024:
        return f"{val / 1024:.0f} KB"
    return f"{val} B"


def _format_window_label(window_sec: int, is_en: bool) -> str:
    sec = max(1, int(window_sec or 60))
    if sec >= 60 and sec % 60 == 0:
        mins = sec // 60
        return f"{mins} min" if is_en else f"{mins} 分钟"
    return f"{sec}s" if is_en else f"{sec} 秒"


def render_throttle_flood(wait_seconds: float, scope_hint: str = "", lang: Optional[Language] = None) -> str:
    is_en = _resolve_lang(lang) is Language.EN
    wait_str = f"{int(max(1, round(wait_seconds)))}s" if is_en else format_duration_zh(max(1, wait_seconds))
    scope = scope_hint or ("Download queue (global cooldown)" if is_en else "下载队列（全局冷却保护中）")
    return "\n".join(
        [
            f"⏸ <b>{esc(_S('throttle_flood_title', lang))}</b>",
            esc(_S("throttle_flood_wait", lang, wait=wait_str)),
            esc(_S("throttle_scope", lang, scope=scope)),
        ]
    )


def render_flood_recovered(lang: Optional[Language] = None) -> str:
    return "\n".join(
        [
            f"✅ <b>{esc(_S('throttle_flood_recovered_title', lang))}</b>",
            esc(_S("throttle_flood_recovered_body", lang)),
        ]
    )


def render_silent_throttle_enter(
    *,
    trigger_reason: str = "low_throughput",
    avg_kbps: float = 0.0,
    window_bytes: int = 0,
    window_sec: int = 120,
    no_progress_sec: float = 0.0,
    active_tasks: int = 0,
    starved_tasks: int = 0,
    starve_ratio: float = 0.0,
    task_starvation_sustain: float = 0.0,
    lang: Optional[Language] = None,
) -> str:
    """V2/V3 全局静默限速进入文案（严格全局，不含单任务信息）。"""
    is_en = _resolve_lang(lang) is Language.EN
    tasks_n = max(1, int(active_tasks or 1))
    if trigger_reason == "task_starvation":
        sustain_sec = max(1, int(round(task_starvation_sustain)))
        sustain_str = f"{sustain_sec}s" if is_en else format_duration_zh(sustain_sec)
        starved_n = max(0, int(starved_tasks or 0))
        pct_n = int(round(max(0.0, min(1.0, float(starve_ratio or 0.0))) * 100.0))
        body = _S(
            "throttle_silent_starvation_body",
            lang,
            starved=starved_n,
            tasks=tasks_n,
            sustain=sustain_str,
            pct=pct_n,
        )
    elif trigger_reason == "no_progress":
        stall_sec = max(1, int(round(no_progress_sec)))
        stall_str = f"{stall_sec}s" if is_en else format_duration_zh(stall_sec)
        body = _S("throttle_silent_stall_body", lang, stall=stall_str, tasks=tasks_n)
    else:
        avg_str = _format_speed_rate(max(0.0, float(avg_kbps or 0.0)) * 1024.0)
        avg_display = f"{avg_str}/s" if avg_str else "0 KB/s"
        total_str = _format_window_bytes(window_bytes)
        win_str = _format_window_label(window_sec, is_en)
        body = _S(
            "throttle_silent_low_body",
            lang,
            window=win_str,
            avg=avg_display,
            total=total_str,
            tasks=tasks_n,
        )
    return "\n".join(
        [
            f"⚠️ <b>{esc(_S('throttle_suspected_title', lang))}</b>",
            esc(body),
            esc(_S("throttle_suspected_hint", lang)),
        ]
    )


def render_silent_throttle_recovered(
    *,
    avg_kbps: float = 0.0,
    window_bytes: int = 0,
    window_sec: int = 60,
    lang: Optional[Language] = None,
) -> str:
    """V2 全局静默限速恢复文案（严格全局，不含单任务信息）。"""
    is_en = _resolve_lang(lang) is Language.EN
    sp = _format_speed_rate(max(0.0, float(avg_kbps or 0.0)) * 1024.0)
    if sp and window_bytes > 0:
        win_str = _format_window_label(window_sec, is_en)
        total_str = _format_window_bytes(window_bytes)
        body = _S("throttle_recovered_speed", lang, window=win_str, speed=sp, total=total_str)
    elif sp:
        body = _S("throttle_recovered_speed_simple", lang, speed=sp)
    else:
        body = _S("throttle_recovered_plain", lang)
    return f"✅ <b>{esc(_S('throttle_recovered_title', lang))}</b>\n{esc(body)}"


def render_throttle_suspected(
    threshold_bps: float = 80 * 1024,
    sustain_sec: float = 120,
    lang: Optional[Language] = None,
) -> str:
    is_en = _resolve_lang(lang) is Language.EN
    threshold = _format_speed_rate(threshold_bps) or "80 KB"
    sustain = f"{int(max(1, round(sustain_sec / 60)))} min" if is_en else format_duration_zh(sustain_sec)
    return "\n".join(
        [
            f"⚠️ <b>{esc(_S('throttle_suspected_title', lang))}</b>",
            esc(_S("throttle_suspected_body", lang, threshold=threshold, sustain=sustain)),
            esc(_S("throttle_suspected_hint", lang)),
        ]
    )


def render_throttle_timeout(
    backoff_seconds: float,
    scope_hint: str = "",
    *,
    consecutive: int = 0,
    lang: Optional[Language] = None,
) -> str:
    """连续网络/代理超时异常文案（不与静默限速混文案）。"""
    is_en = _resolve_lang(lang) is Language.EN
    wait_str = f"{int(max(1, round(backoff_seconds)))}s" if is_en else format_duration_zh(max(1, backoff_seconds))
    if consecutive and consecutive >= 2:
        body = _S("throttle_timeout_body_count", lang, count=int(consecutive), wait=wait_str)
    else:
        body = _S("throttle_timeout_body", lang, wait=wait_str)
    lines = [
        f"🌐 <b>{esc(_S('throttle_timeout_title', lang))}</b>",
        esc(body),
    ]
    if scope_hint:
        lines.append(esc(_S("throttle_scope", lang, scope=scope_hint)))
    else:
        lines.append(esc(_S("throttle_timeout_hint", lang)))
    return "\n".join(lines)


def render_throttle_recovered(
    current_speed_bps: float = 0.0,
    *,
    lang: Optional[Language] = None,
) -> str:
    sp = _format_speed_rate(current_speed_bps)
    body = _S("throttle_recovered_speed_simple", lang, speed=sp) if sp else _S("throttle_recovered_plain", lang)
    return f"✅ <b>{esc(_S('throttle_recovered_title', lang))}</b>\n{esc(body)}"


# =============================================================================
# InlineKeyboard 构建（兼容无 Pyrogram 环境）
# =============================================================================

@dataclass
class _StubInlineButton:
    text: str
    callback_data: str


@dataclass
class _StubInlineMarkup:
    inline_keyboard: List[List[Any]]


def _make_keyboard(rows: List[List[Tuple[str, str]]]) -> Any:
    if not rows:
        return None
    try:
        from pyrogram.types import InlineKeyboardButton, InlineKeyboardMarkup

        kb_rows = [
            [InlineKeyboardButton(text=t, callback_data=cb) for t, cb in row]
            for row in rows
            if row
        ]
        if not kb_rows:
            return None
        return InlineKeyboardMarkup(inline_keyboard=kb_rows)
    except Exception:
        kb_rows = [
            [_StubInlineButton(text=t, callback_data=cb) for t, cb in row]
            for row in rows
            if row
        ]
        return _StubInlineMarkup(inline_keyboard=kb_rows) if kb_rows else None


def keyboard_signature(markup: Any) -> str:
    """将 InlineKeyboardMarkup 编码为稳定签名，用于变更检测与去重。"""
    if markup is None:
        return ""
    rows = getattr(markup, "inline_keyboard", None)
    if not rows:
        return ""
    parts = []
    for row in rows:
        row_parts = []
        for btn in row:
            t = getattr(btn, "text", "")
            cb = getattr(btn, "callback_data", "")
            row_parts.append(f"{t}|{cb}")
        parts.append(",".join(row_parts))
    return ";".join(parts)


def build_task_keyboard(
    node: Any,
    phase: TaskPhase,
    *,
    lang: Optional[Language] = None,
) -> Any:
    """按任务类型与阶段构建任务卡 InlineKeyboard（终态除单文件失败外全部清空）。"""
    tid = getattr(node, "task_id", None)
    if tid in (None, ""):
        return None
    tid_str = str(tid)
    is_single = _is_single_download_node(node)

    if is_single:
        if phase is TaskPhase.QUEUED:
            return _make_keyboard([[(_S("btn_cancel", lang), f"t:cancel:{tid_str}")]])
        if phase in (TaskPhase.RUNNING, TaskPhase.UPLOADING):
            return _make_keyboard(
                [
                    [
                        (_S("btn_pause", lang), f"t:pause:{tid_str}"),
                        (_S("btn_cancel", lang), f"t:cancel:{tid_str}"),
                    ]
                ]
            )
        if phase is TaskPhase.PAUSED:
            return _make_keyboard(
                [
                    [
                        (_S("btn_resume", lang), f"t:resume:{tid_str}"),
                        (_S("btn_cancel", lang), f"t:cancel:{tid_str}"),
                    ]
                ]
            )
        if phase is TaskPhase.FAILED:
            retry_id = _display_id(node)
            cb = f"t:retry:{retry_id}"
            if len(cb.encode("utf-8")) > 64:
                cb = f"t:retry:{tid_str}"
            return _make_keyboard([[(_S("btn_retry", lang), cb)]])
        if phase is TaskPhase.SKIPPED:
            raw_skip = str(getattr(node, "skip_reason", "") or "").strip()
            dedupe_meta = getattr(node, "dedupe_meta", None)
            meta_force = dedupe_meta.get("force_downloadable") if isinstance(dedupe_meta, dict) else None
            can_force = (
                meta_force is True
                or (meta_force is None and raw_skip in ("duplicate_file", "duplicate_version"))
            )
            if can_force:
                force_id = _display_id(node)
                cb = f"t:force:{force_id}"
                if len(cb.encode("utf-8")) > 64:
                    cb = f"t:force:{tid_str}"
                return _make_keyboard([[(_S("btn_force_download", lang), cb)]])
            return None
        return None

    # 批量下载 / 转发 / 监听转发：活跃态仅 [停止]，终态清空
    if phase in TERMINAL_PHASES:
        return None
    return _make_keyboard([[(_S("btn_stop", lang), f"t:stop:{tid_str}")]])


def build_stop_panel(
    active_tasks: Sequence[Any],
    *,
    confirm_all: bool = False,
    lang: Optional[Language] = None,
) -> Tuple[str, Any]:
    """构建精简 /stop 面板（文案 + 按钮），使用 s: 前缀与人类可读 #task_id_display。"""
    text = render_stop_panel(active_tasks, confirm_all=confirm_all, lang=lang)
    if not active_tasks:
        return text, None

    if confirm_all:
        rows = [
            [
                (_S("btn_confirm_stop_all", lang), "s:all_ok"),
                (_S("btn_back", lang), "s:back"),
            ]
        ]
        return text, _make_keyboard(rows)

    rows: List[List[Tuple[str, str]]] = []
    for node in list(active_tasks)[:STOP_PANEL_MAX_ITEMS]:
        tid = getattr(node, "task_id", "")
        did = _display_id(node)
        raw_label = (
            str(getattr(node, "current_file_name", "") or "").strip()
            or str(getattr(node, "source_chat_title", "") or "").strip()
            or str(getattr(node, "dst_chat_title", "") or "").strip()
        )
        short_lbl = format_display_filename(raw_label, max_width=18) if raw_label else ""
        btn_text = f"⏹ #{did} {short_lbl}".strip() if short_lbl else f"⏹ #{did}"
        rows.append([(btn_text, f"s:one:{tid}")])

    rows.append(
        [
            (_S("btn_stop_all", lang), "s:all"),
            (_S("btn_close", lang), "s:close"),
        ]
    )
    return text, _make_keyboard(rows)


# =============================================================================
# ParseMode 与 Pyrogram 异常安全辅助
# =============================================================================

def get_html_parse_mode() -> Any:
    try:
        from pyrogram.enums import ParseMode

        return ParseMode.HTML
    except Exception:
        return "html"


def get_disabled_parse_mode() -> Any:
    """获取显式禁用解析的 ParseMode.DISABLED（无 Pyrogram 或旧桩回落为 'disabled'）。"""
    try:
        from pyrogram.enums import ParseMode

        disabled = getattr(ParseMode, "DISABLED", None)
        if disabled is not None:
            return disabled
    except Exception:
        pass
    return "disabled"


def _is_exception_named(exc: BaseException, names: Tuple[str, ...]) -> bool:
    cls = type(exc)
    if cls.__name__ in names:
        return True
    for base in cls.__mro__:
        if base.__name__ in names:
            return True
    return False


def _extract_flood_wait_seconds(exc: BaseException) -> Optional[int]:
    if _is_exception_named(exc, ("FloodWait", "FloodPremiumWait")):
        val = getattr(exc, "value", None)
        if val is not None:
            try:
                return max(1, int(val))
            except (TypeError, ValueError):
                return 30
        return 30
    return None


def _is_message_deleted_error(exc: BaseException) -> bool:
    if _is_exception_named(exc, ("MessageIdInvalid", "MessageDeleteForbidden", "MessageNotFound")):
        return True
    msg_upper = str(exc).upper()
    return any(
        tok in msg_upper
        for tok in ("MESSAGE_ID_INVALID", "MESSAGE_TO_EDIT_NOT_FOUND", "MESSAGE_DELETE_FORBIDDEN")
    )


def _is_html_parse_error(exc: BaseException) -> bool:
    msg = str(exc).lower()
    return "can't parse entities" in msg or "parse entities" in msg or "unsupported start tag" in msg


async def send_html(
    bot: Any,
    chat_id: Any,
    text: str,
    *,
    reply_to_message_id: Optional[int] = None,
    reply_markup: Any = None,
    disable_web_page_preview: bool = True,
    disable_notification: bool = False,
    timeout: float = 30.0,
) -> Any:
    """发送 HTML 消息，若触发实体解析错误则自动剥离标签降级纯文本重试一次。"""
    if bot is None or chat_id in (None, "", 0):
        return None
    target_chat = int(chat_id) if str(chat_id).lstrip("-").isdigit() else chat_id
    kwargs: Dict[str, Any] = {
        "parse_mode": get_html_parse_mode(),
        "disable_web_page_preview": disable_web_page_preview,
    }
    if disable_notification:
        kwargs["disable_notification"] = True
    if reply_to_message_id:
        kwargs["reply_to_message_id"] = reply_to_message_id
    if reply_markup is not None:
        kwargs["reply_markup"] = reply_markup
    try:
        return await asyncio.wait_for(bot.send_message(target_chat, text, **kwargs), timeout=timeout)
    except TypeError:
        # 兼容极简 mock / 旧签名不支持 disable_web_page_preview / disable_notification
        kwargs.pop("disable_web_page_preview", None)
        try:
            return await asyncio.wait_for(bot.send_message(target_chat, text, **kwargs), timeout=timeout)
        except TypeError:
            kwargs.pop("disable_notification", None)
            return await asyncio.wait_for(bot.send_message(target_chat, text, **kwargs), timeout=timeout)
    except Exception as exc:
        if _is_html_parse_error(exc):
            plain_kwargs = dict(kwargs)
            plain_kwargs["parse_mode"] = get_disabled_parse_mode()
            try:
                return await asyncio.wait_for(
                    bot.send_message(target_chat, _strip_html_tags(text), **plain_kwargs),
                    timeout=timeout,
                )
            except TypeError:
                plain_kwargs.pop("disable_web_page_preview", None)
                try:
                    return await asyncio.wait_for(
                        bot.send_message(target_chat, _strip_html_tags(text), **plain_kwargs),
                        timeout=timeout,
                    )
                except TypeError:
                    plain_kwargs.pop("disable_notification", None)
                    return await asyncio.wait_for(
                        bot.send_message(target_chat, _strip_html_tags(text), **plain_kwargs),
                        timeout=timeout,
                    )
        raise


# =============================================================================
# 通知配置与全局编辑闸门（GlobalEditGate：per-chat 滑窗令牌桶 + 全局 FloodWait 420 抑制）
# =============================================================================


@dataclass
class NotifyConfig:
    """notify 配置段（旧配置缺省时全部采用安全默认值，零侵入兼容）。"""

    enabled: bool = True
    edit_global_per_min: int = DEFAULT_EDIT_GLOBAL_PER_MIN
    card_progress_step_pct: int = PROGRESS_STEP_PCT

    @classmethod
    def from_dict(cls, raw: Optional[Dict[str, Any]]) -> "NotifyConfig":
        if not isinstance(raw, dict):
            return cls()

        def _parse_bool(val: Any, default: bool) -> bool:
            if val is None:
                return default
            if isinstance(val, bool):
                return val
            if isinstance(val, str):
                return val.strip().lower() not in ("false", "0", "no", "off")
            return bool(val)

        def _parse_int(val: Any, default: int, *, min_val: int = 1, max_val: Optional[int] = None) -> int:
            if val is None:
                return default
            try:
                v = max(min_val, int(val))
                return min(max_val, v) if max_val is not None else v
            except (TypeError, ValueError):
                return default

        return cls(
            enabled=_parse_bool(raw.get("enabled"), True),
            edit_global_per_min=_parse_int(
                raw.get("edit_global_per_min"),
                DEFAULT_EDIT_GLOBAL_PER_MIN,
                min_val=1,
            ),
            card_progress_step_pct=_parse_int(
                raw.get("card_progress_step_pct"),
                PROGRESS_STEP_PCT,
                min_val=1,
                max_val=100,
            ),
        )


class GlobalEditGate:
    """进程级单点 EditMessage 闸门（线程安全）。

    1. 滑窗限速：对同一 chat 在 window_sec（默认 60s）内最多允许 max_per_min（默认 10）次编辑。
    2. 全局 FloodWait 420 抑制：任意路径捕获 EditMessage 420 后立即置 flood_until = now + fw + 1，
       所有编辑路径（任务卡 / pin_status / forward 错误卡 / 交互面板等）在冷却期间一律跳过编辑。
    3. 仅约束编辑类 RPC，不阻断 send_message 发送新消息。
    """

    def __init__(
        self,
        *,
        max_per_min: int = DEFAULT_EDIT_GLOBAL_PER_MIN,
        window_sec: float = DEFAULT_EDIT_WINDOW_SEC,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.max_per_min: int = max(1, int(max_per_min))
        self.window_sec: float = max(1.0, float(window_sec))
        self._clock: Callable[[], float] = clock
        self._lock = threading.RLock()

        self.flood_until: float = 0.0
        self.flood_reason: str = ""
        self.flood_hits: int = 0
        self._chat_buckets: Dict[str, Deque[float]] = {}

    @staticmethod
    def _chat_key(chat_id: Any) -> str:
        if chat_id in (None, "", 0):
            return "_global_"
        return str(chat_id).strip() or "_global_"

    def _now(self, now: Optional[float] = None) -> float:
        return self._clock() if now is None else float(now)

    def _prune_locked(self, dq: Deque[float], ts: float) -> None:
        cutoff = ts - self.window_sec
        while dq and dq[0] <= cutoff:
            dq.popleft()

    def configure(
        self,
        *,
        max_per_min: Optional[int] = None,
        window_sec: Optional[float] = None,
    ) -> None:
        with self._lock:
            if max_per_min is not None:
                self.max_per_min = max(1, int(max_per_min))
            if window_sec is not None:
                self.window_sec = max(1.0, float(window_sec))

    def reset(self) -> None:
        with self._lock:
            self.flood_until = 0.0
            self.flood_reason = ""
            self.flood_hits = 0
            self._chat_buckets.clear()

    def note_flood_wait(
        self,
        sec: float,
        reason: str = "",
        *,
        chat_id: Any = None,
        now: Optional[float] = None,
    ) -> float:
        """记录 EditMessage 420 惩罚，立即关闭全局编辑闸门至 now + sec + 1。"""
        with self._lock:
            ts = self._now(now)
            wait_val = max(1.0, float(sec or 1.0))
            until = ts + wait_val + 1.0
            self.flood_hits += 1
            if until >= self.flood_until:
                self.flood_until = until
                if reason:
                    self.flood_reason = str(reason)
            elif reason and not self.flood_reason:
                self.flood_reason = str(reason)
            return self.flood_until

    def flood_remaining(self, *, now: Optional[float] = None) -> float:
        with self._lock:
            ts = self._now(now)
            return max(0.0, self.flood_until - ts)

    def is_flood_active(self, *, now: Optional[float] = None) -> bool:
        return self.flood_remaining(now=now) > 0.0

    def retry_after(self, chat_id: Any = None, *, now: Optional[float] = None) -> float:
        """返回距离下一次允许编辑的预估秒数（0.0 表示立即可用）。"""
        with self._lock:
            ts = self._now(now)
            if ts < self.flood_until:
                return max(0.0, self.flood_until - ts)
            key = self._chat_key(chat_id)
            dq = self._chat_buckets.get(key)
            if not dq:
                return 0.0
            self._prune_locked(dq, ts)
            if len(dq) < self.max_per_min:
                return 0.0
            return max(0.1, (dq[0] + self.window_sec) - ts)

    def should_skip_edit(
        self,
        chat_id: Any = None,
        *,
        cost: int = 1,
        consume: bool = False,
        bypass_rate_limit: bool = False,
        now: Optional[float] = None,
    ) -> bool:
        """检查本次编辑是否应被跳过。

        - 全局 FloodWait 期间（ts < flood_until）始终返回 True（即使 bypass_rate_limit=True）。
        - 同一 chat 在最近 window_sec 内已达 max_per_min 时返回 True。
        - 当 consume=True 且放行时，原子扣减预算并返回 False。
        """
        eff_cost = max(1, int(cost))
        with self._lock:
            ts = self._now(now)
            if ts < self.flood_until:
                return True
            key = self._chat_key(chat_id)
            dq = self._chat_buckets.get(key)
            if dq is None:
                dq = deque()
                self._chat_buckets[key] = dq
            self._prune_locked(dq, ts)
            if not bypass_rate_limit and (len(dq) + eff_cost) > self.max_per_min:
                return True
            if consume:
                for _ in range(eff_cost):
                    dq.append(ts)
            return False

    def try_acquire(
        self,
        chat_id: Any = None,
        *,
        cost: int = 1,
        bypass_rate_limit: bool = False,
        now: Optional[float] = None,
    ) -> bool:
        """原子申请一次编辑预算；返回 True 表示允许执行，False 表示应跳过。"""
        return not self.should_skip_edit(
            chat_id,
            cost=cost,
            consume=True,
            bypass_rate_limit=bypass_rate_limit,
            now=now,
        )

    def get_snapshot(self, chat_id: Any = None, *, now: Optional[float] = None) -> Dict[str, Any]:
        with self._lock:
            ts = self._now(now)
            rem = max(0.0, self.flood_until - ts)
            key = self._chat_key(chat_id)
            dq = self._chat_buckets.get(key)
            used = 0
            if dq is not None:
                self._prune_locked(dq, ts)
                used = len(dq)
            return {
                "flood_active": rem > 0.0,
                "flood_remaining": rem,
                "flood_until": self.flood_until,
                "flood_reason": self.flood_reason if rem > 0.0 else "",
                "flood_hits": self.flood_hits,
                "max_per_min": self.max_per_min,
                "window_sec": self.window_sec,
                "used_in_window": used,
                "remaining_budget": max(0, self.max_per_min - used),
            }


global_edit_gate = GlobalEditGate()


async def edit_html(
    bot: Any,
    chat_id: Any,
    message_id: int,
    text: str,
    *,
    reply_markup: Any = None,
    disable_web_page_preview: bool = True,
    timeout: float = 30.0,
    use_gate: bool = True,
    edit_gate: Optional[GlobalEditGate] = None,
    bypass_rate_limit: bool = False,
) -> Any:
    """编辑 HTML 消息（统一受 GlobalEditGate 约束，支持清空 reply_markup 与纯文本解析降级）。"""
    if bot is None or chat_id in (None, "", 0) or not message_id:
        return None
    target_chat = int(chat_id) if str(chat_id).lstrip("-").isdigit() else chat_id
    eff_gate = global_edit_gate if edit_gate is None else edit_gate
    if use_gate and eff_gate is not None:
        if eff_gate.should_skip_edit(
            target_chat,
            consume=True,
            bypass_rate_limit=bypass_rate_limit,
        ):
            logger.debug(
                f"edit_html skipped by GlobalEditGate (chat={target_chat} msg={message_id} "
                f"flood_rem={eff_gate.flood_remaining():.0f}s)"
            )
            return None
    kwargs: Dict[str, Any] = {
        "parse_mode": get_html_parse_mode(),
        "reply_markup": reply_markup,
        "disable_web_page_preview": disable_web_page_preview,
    }
    try:
        return await asyncio.wait_for(
            bot.edit_message_text(target_chat, int(message_id), text, **kwargs),
            timeout=timeout,
        )
    except TypeError:
        kwargs.pop("disable_web_page_preview", None)
        try:
            return await asyncio.wait_for(
                bot.edit_message_text(target_chat, int(message_id), text, **kwargs),
                timeout=timeout,
            )
        except Exception as exc2:
            fw2 = _extract_flood_wait_seconds(exc2)
            if use_gate and fw2 is not None and eff_gate is not None:
                eff_gate.note_flood_wait(fw2, f"edit_message FloodWait {fw2}s", chat_id=target_chat)
            raise
    except Exception as exc:
        fw = _extract_flood_wait_seconds(exc)
        if use_gate and fw is not None and eff_gate is not None:
            eff_gate.note_flood_wait(fw, f"edit_message FloodWait {fw}s", chat_id=target_chat)
        if _is_html_parse_error(exc):
            plain_kwargs = dict(kwargs)
            plain_kwargs["parse_mode"] = get_disabled_parse_mode()
            try:
                return await asyncio.wait_for(
                    bot.edit_message_text(target_chat, int(message_id), _strip_html_tags(text), **plain_kwargs),
                    timeout=timeout,
                )
            except TypeError:
                plain_kwargs.pop("disable_web_page_preview", None)
                try:
                    return await asyncio.wait_for(
                        bot.edit_message_text(target_chat, int(message_id), _strip_html_tags(text), **plain_kwargs),
                        timeout=timeout,
                    )
                except Exception as exc3:
                    fw3 = _extract_flood_wait_seconds(exc3)
                    if use_gate and fw3 is not None and eff_gate is not None:
                        eff_gate.note_flood_wait(fw3, f"edit_message FloodWait {fw3}s", chat_id=target_chat)
                    raise
            except Exception as exc3:
                fw3 = _extract_flood_wait_seconds(exc3)
                if use_gate and fw3 is not None and eff_gate is not None:
                    eff_gate.note_flood_wait(fw3, f"edit_message FloodWait {fw3}s", chat_id=target_chat)
                raise
        raise


# =============================================================================
# TaskNotifier（per-task 锁、节流、终态补偿、MessageIdInvalid 补发）
# =============================================================================

class TaskNotifier:
    """唯一负责维护任务卡片的发送、阈值/阶段驱动编辑与终态强制投递。

    设计铁律（用户定稿）：
    1. 主防线 = 阈值驱动（node.next_edit_pct 初始 20，每跨 20% 台阶编辑一次）+ 阶段/关键事件驱动；
    2. 严禁任何周期性/保活式定时编辑，严禁以时间节流作为主防线；
    3. 全局编辑闸门 GlobalEditGate 仅作保底防雪崩（每 chat 滑窗预算 + 全局 420 抑制）。
    """

    def __init__(
        self,
        *,
        progress_step_pct: int = PROGRESS_STEP_PCT,
        progress_bucket_step: Optional[int] = None,
        max_final_retries: int = MAX_FINAL_RETRIES,
        flood_wait_hook: Optional[Callable[[int, str], None]] = None,
        edit_gate: Optional[GlobalEditGate] = None,
        clock: Callable[[], float] = time.time,
        sleep_fn: Callable[[float], Any] = asyncio.sleep,
    ):
        eff_step = progress_bucket_step if progress_bucket_step is not None else progress_step_pct
        self.progress_step_pct = max(1, min(100, int(eff_step)))
        self.progress_bucket_step = self.progress_step_pct
        self.max_final_retries = max(1, int(max_final_retries))
        self._flood_wait_hook = flood_wait_hook
        self._edit_gate: GlobalEditGate = global_edit_gate if edit_gate is None else edit_gate
        self._clock = clock
        self._sleep = sleep_fn

        self._locks: Dict[Tuple[int, str], asyncio.Lock] = {}
        self._pending_final_tasks: Dict[str, asyncio.Task] = {}

    def configure(self, config: NotifyConfig) -> None:
        """从 NotifyConfig 同步更新进度台阶阈值与全局编辑闸门预算。"""
        if not isinstance(config, NotifyConfig):
            return
        self.progress_step_pct = max(1, min(100, int(config.card_progress_step_pct)))
        self.progress_bucket_step = self.progress_step_pct
        if self._edit_gate is not None:
            self._edit_gate.configure(max_per_min=config.edit_global_per_min)

    def _lock_for(self, node: Any) -> asyncio.Lock:
        loop_id = id(asyncio.get_running_loop())
        key = (loop_id, str(getattr(node, "task_id", id(node))))
        lock = self._locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[key] = lock
        return lock

    def cancel_pending_final(self, task_id: Any) -> bool:
        """取消指定任务的挂起终态补偿，避免旧节点补偿反写已被新任务复用的卡片。"""
        tid_str = str(task_id)
        pending = self._pending_final_tasks.pop(tid_str, None)
        if pending and not pending.done():
            pending.cancel()
            return True
        return False

    def release_task(self, task_id: Any) -> None:
        tid_str = str(task_id)
        for key in [k for k in list(self._locks.keys()) if k[1] == tid_str]:
            self._locks.pop(key, None)

    def reset_for_retry(self, node: Any) -> None:
        """重试复用同一张任务卡时重置终态锁与进度编辑台阶。"""
        node.final_notified = False
        node.card_deleted = False
        node.is_stop_transmission = False
        node.is_retry = True
        node.phase = TaskPhase.QUEUED.value
        node._pre_pause_phase = ""
        node.last_progress_key = None
        node.last_progress_pct = -1
        node.next_edit_pct = self.progress_step_pct
        node.last_edit_msg = ""
        node.last_keyboard_sig = ""
        node.error_summary = ""
        node.skip_reason = ""
        node.created_at = self._clock()
        self.cancel_pending_final(getattr(node, "task_id", ""))

    def _next_edit_threshold(self, pct: int) -> int:
        """计算超过当前进度 pct 的下一个 20% 台阶（0..19->20, 20..39->40, ..., 80..99->100, 100->120）。"""
        step = self.progress_step_pct
        p = max(0, int(pct))
        return ((p // step) + 1) * step

    def _get_node_next_edit_pct(self, node: Any) -> int:
        raw = getattr(node, "next_edit_pct", None)
        if raw is None:
            return self.progress_step_pct
        try:
            val = int(raw)
        except (TypeError, ValueError):
            return self.progress_step_pct
        return val if val > 0 else self.progress_step_pct

    def _tracked_progress_pct(self, node: Any, phase: TaskPhase, stats: TaskStats) -> int:
        """返回用于台阶门槛判定的当前百分比（0..100）。"""
        if phase is TaskPhase.UPLOADING or stats.is_upload:
            return max(0, min(100, int(stats.upload_pct)))
        if _is_listen_node(node):
            return 0
        if _is_forward_node(node):
            if stats.active_count > 0 and stats.total <= 1:
                return max(0, min(100, int(stats.progress_pct)))
            if stats.total > 0:
                return max(0, min(100, int(stats.done * 100 / stats.total)))
            return max(0, min(100, int(stats.progress_pct)))
        if not _is_single_download_node(node):
            if stats.total > 0:
                active_frac = (stats.progress_pct / 100.0) if stats.active_count > 0 else 0.0
                return max(0, min(100, int(((stats.done + active_frac) * 100.0) / stats.total)))
            return max(0, min(100, int(stats.progress_pct)))
        return max(0, min(100, int(stats.progress_pct)))

    def _advance_next_edit_pct(
        self,
        node: Any,
        phase: TaskPhase,
        tracked_pct: int,
        *,
        phase_changed: bool,
    ) -> None:
        if phase in (TaskPhase.RUNNING, TaskPhase.UPLOADING):
            nxt = self._next_edit_threshold(tracked_pct)
            if phase_changed:
                node.next_edit_pct = nxt
            else:
                node.next_edit_pct = max(self._get_node_next_edit_pct(node), nxt)
        elif phase in (TaskPhase.QUEUED, TaskPhase.SCANNING):
            node.next_edit_pct = self.progress_step_pct

    def compute_progress_key(self, node: Any, phase: TaskPhase, stats: TaskStats) -> Any:
        step = self.progress_step_pct
        if phase is TaskPhase.UPLOADING or stats.is_upload:
            return ("upload", stats.upload_kind, stats.upload_pct // step)
        if _is_forward_node(node) or _is_listen_node(node):
            sub_pct = (stats.progress_pct // step) if stats.active_count > 0 else -1
            return ("forward", stats.done, sub_pct)
        if not _is_single_download_node(node):
            return ("batch", stats.done, stats.progress_pct // step)
        return ("download", stats.progress_pct // step, 0 if stats.is_placeholder else 1)

    def _should_edit_progress(
        self,
        node: Any,
        phase: TaskPhase,
        stats: TaskStats,
        prog_key: Any,
        tracked_pct: int,
    ) -> bool:
        """同阶段非强刷判定：仅在跨过 node.next_edit_pct 台阶（默认 20%）或关键事件时放行。"""
        prev_key = getattr(node, "last_progress_key", None)
        next_pct = self._get_node_next_edit_pct(node)

        if phase is TaskPhase.UPLOADING or stats.is_upload:
            prev_kind = (
                prev_key[1]
                if isinstance(prev_key, tuple) and len(prev_key) >= 2 and prev_key[0] == "upload"
                else None
            )
            if prev_kind is not None and prev_kind != stats.upload_kind:
                return True
            return tracked_pct >= next_pct

        if _is_listen_node(node):
            prev_done = (
                prev_key[1]
                if isinstance(prev_key, tuple) and len(prev_key) >= 2 and prev_key[0] == "forward"
                else -1
            )
            return int(stats.done) != prev_done

        if _is_forward_node(node):
            prev_done = (
                prev_key[1]
                if isinstance(prev_key, tuple) and len(prev_key) >= 2 and prev_key[0] == "forward"
                else -1
            )
            if stats.active_count > 0 and stats.total <= 1:
                return tracked_pct >= next_pct
            if stats.total > 0 and stats.total > stats.done:
                return tracked_pct >= next_pct
            # 开放式转发（总数随转发数动态增长）按条目事件推进
            return int(stats.done) != prev_done

        if not _is_single_download_node(node):
            if stats.total > 0:
                return tracked_pct >= next_pct
            prev_done = (
                prev_key[1]
                if isinstance(prev_key, tuple) and len(prev_key) >= 2 and prev_key[0] == "batch"
                else -1
            )
            return int(stats.done) != prev_done

        # 单文件下载：占位符解析出真实文件名是一次性关键事件
        prev_ph = (
            prev_key[2]
            if isinstance(prev_key, tuple) and len(prev_key) >= 3 and prev_key[0] == "download"
            else -1
        )
        cur_ph = 0 if stats.is_placeholder else 1
        if prev_ph == 0 and cur_ph == 1:
            return True
        return tracked_pct >= next_pct

    def _target_chat_id(self, node: Any) -> Any:
        return getattr(node, "reply_chat_id", 0) or getattr(node, "from_user_id", 0)

    def _record_edit_flood_wait(
        self,
        node: Any,
        wait_seconds: int,
        reason: str,
        *,
        chat_id: Any = None,
        now: Optional[float] = None,
    ) -> None:
        ts = self._clock() if now is None else float(now)
        until = ts + max(1, int(wait_seconds)) + 1.0
        if node is not None:
            node.flood_wait_until = max(float(getattr(node, "flood_wait_until", 0.0) or 0.0), until)
        if self._edit_gate is not None:
            self._edit_gate.note_flood_wait(wait_seconds, reason, chat_id=chat_id, now=ts)
        # Bot API 420 (edit_message / send_message) is strictly isolated to per-node
        # cooldown and GlobalEditGate; NEVER propagate into _unified_flood_wait so
        # Telegram User Client downloads and pending task consumption are unaffected.

    def _maybe_propagate_flood_wait(self, wait_seconds: int, reason: str) -> None:
        """Deprecated no-op: Bot notification FloodWait MUST NEVER write _unified_flood_wait."""
        return

    async def send_initial_card(
        self,
        bot: Any,
        chat_id: Any,
        node: Any,
        phase: TaskPhase = TaskPhase.QUEUED,
        *,
        reply_to_message_id: Optional[int] = None,
        stats: Optional[TaskStats] = None,
        lang: Optional[Language] = None,
        existing_message: Any = None,
    ) -> Any:
        """发送初始任务卡并记录 reply_message_id / reply_chat_id / 状态签名。

        永不抛异常的通知函数：
        - 若传入 existing_message（如转发 Ack 占位卡），优先原地 edit_html 复用原卡以保证一任务一卡；
        - 若编辑闸门关闭、触发 FloodWait 420 或发生其它非删除类异常，保留原占位卡静默跳过编辑（不阻断任务入队）；
        - 仅当原卡被用户删除/不可编辑时降级 send_html 补发；补发或首次发送失败时返回 None 并记 warning。
        """
        now = self._clock()
        eff_stats = stats if stats is not None else TaskStats()

        existing_msg_id = getattr(existing_message, "id", 0) if existing_message is not None else 0
        existing_chat_obj = getattr(existing_message, "chat", None) if existing_message is not None else None
        existing_chat_id = getattr(existing_chat_obj, "id", None) or chat_id

        edit_skipped = False
        render_failed = False
        text = ""
        markup = None
        try:
            text = render_task_card(node, phase, eff_stats, lang=lang, now=now)
            markup = build_task_keyboard(node, phase, lang=lang)
        except Exception as render_exc:
            render_failed = True
            logger.warning(
                f"TaskNotifier send_initial_card render failed for {_display_id(node)}: {render_exc}; "
                + (
                    f"keeping existing card {existing_msg_id}"
                    if existing_msg_id
                    else "continuing without card"
                )
            )

        if render_failed:
            if existing_msg_id:
                sent = existing_message
                edit_skipped = True
            else:
                sent = None
        elif existing_msg_id:
            if self._edit_gate is not None and not self._edit_gate.try_acquire(existing_chat_id, now=now):
                logger.info(
                    f"send_initial_card: edit skipped by GlobalEditGate for existing card {existing_msg_id} "
                    f"(flood_rem={self._edit_gate.flood_remaining(now=now):.0f}s)"
                )
                sent = existing_message
                edit_skipped = True
            else:
                try:
                    edited = await edit_html(
                        bot,
                        existing_chat_id,
                        int(existing_msg_id),
                        text,
                        reply_markup=markup,
                        use_gate=False,
                        edit_gate=self._edit_gate,
                    )
                    sent = edited if (edited is not None and getattr(edited, "id", 0)) else existing_message
                except Exception as exc:
                    if _is_exception_named(exc, ("MessageNotModified",)):
                        sent = existing_message
                    elif _is_message_deleted_error(exc):
                        logger.info(
                            f"send_initial_card: existing card {existing_msg_id} unavailable ({exc}), falling back to send_html"
                        )
                        try:
                            sent = await send_html(
                                bot,
                                chat_id,
                                text,
                                reply_to_message_id=reply_to_message_id,
                                reply_markup=markup,
                            )
                        except Exception as send_exc:
                            fw_send = _extract_flood_wait_seconds(send_exc)
                            if fw_send is not None:
                                self._record_edit_flood_wait(
                                    node,
                                    fw_send,
                                    f"send_initial_card fallback send FloodWait {fw_send}s",
                                    chat_id=chat_id,
                                    now=now,
                                )
                                logger.warning(
                                    f"TaskNotifier send_initial_card fallback send FloodWait {fw_send}s "
                                    f"for {_display_id(node)}; continuing without card"
                                )
                            else:
                                logger.warning(
                                    f"TaskNotifier send_initial_card fallback send failed for {_display_id(node)}: "
                                    f"{send_exc}; continuing without card"
                                )
                            node.card_deleted = True
                            sent = None
                    else:
                        fw_sec = _extract_flood_wait_seconds(exc)
                        if fw_sec is not None:
                            self._record_edit_flood_wait(
                                node,
                                fw_sec,
                                f"send_initial_card edit FloodWait {fw_sec}s",
                                chat_id=existing_chat_id,
                                now=now,
                            )
                            logger.warning(
                                f"TaskNotifier send_initial_card edit FloodWait {fw_sec}s for {_display_id(node)}; "
                                f"keeping existing card {existing_msg_id}"
                            )
                        else:
                            logger.warning(
                                f"TaskNotifier send_initial_card edit failed for {_display_id(node)}: {exc}; "
                                f"keeping existing card {existing_msg_id}"
                            )
                        sent = existing_message
                        edit_skipped = True
        else:
            try:
                sent = await send_html(
                    bot,
                    chat_id,
                    text,
                    reply_to_message_id=reply_to_message_id,
                    reply_markup=markup,
                )
            except Exception as send_exc:
                fw_send = _extract_flood_wait_seconds(send_exc)
                if fw_send is not None:
                    self._record_edit_flood_wait(
                        node,
                        fw_send,
                        f"send_initial_card send FloodWait {fw_send}s",
                        chat_id=chat_id,
                        now=now,
                    )
                    logger.warning(
                        f"TaskNotifier send_initial_card send FloodWait {fw_send}s "
                        f"for {_display_id(node)}; continuing without card"
                    )
                else:
                    logger.warning(
                        f"TaskNotifier send_initial_card send failed for {_display_id(node)}: {send_exc}; "
                        f"continuing without card"
                    )
                sent = None

        try:
            if sent is None:
                if not getattr(node, "reply_chat_id", 0):
                    node.reply_chat_id = chat_id
                node.phase = phase.value
            else:
                node.reply_message_id = getattr(sent, "id", 0) or 0
                sent_chat = getattr(sent, "chat", None)
                node.reply_chat_id = getattr(sent_chat, "id", None) or existing_chat_id or chat_id
                node.phase = phase.value
                node.card_deleted = False
                node.final_notified = False
                if edit_skipped:
                    # 卡片尚未更新为最新文本：保留空签名，待闸门恢复后允许刷新覆盖旧 Ack 文案
                    node.last_edit_msg = ""
                    node.last_keyboard_sig = ""
                    node.last_card_edit_time = 0.0
                    node.last_reply_time = now
                    node.last_progress_key = None
                    node.last_progress_pct = -1
                    node.next_edit_pct = self.progress_step_pct
                else:
                    init_pct = self._tracked_progress_pct(node, phase, eff_stats)
                    node.last_edit_msg = text
                    node.last_keyboard_sig = keyboard_signature(markup)
                    node.last_card_edit_time = self._clock()
                    node.last_reply_time = node.last_card_edit_time
                    node.last_progress_key = self.compute_progress_key(node, phase, eff_stats)
                    node.last_progress_pct = init_pct
                    node.next_edit_pct = self._next_edit_threshold(init_pct)
        except Exception as state_exc:
            logger.warning(
                f"TaskNotifier send_initial_card state update failed for {_display_id(node)}: {state_exc}"
            )
        return sent

    async def on_progress(
        self,
        node: Any,
        *,
        force: bool = False,
        bot: Any = None,
        progress_pct: Optional[int] = None,
    ) -> bool:
        """高频进度回调快速入口：O(1) 阈值预过滤（无时间节流）后委托 refresh_task_card。"""
        if getattr(node, "final_notified", False):
            return False
        if getattr(node, "card_deleted", False) or not getattr(node, "reply_message_id", 0):
            return False
        now = self._clock()
        chat_id = self._target_chat_id(node)
        if self._edit_gate is not None and self._edit_gate.is_flood_active(now=now):
            return False
        if not force:
            if now < float(getattr(node, "flood_wait_until", 0.0) or 0.0):
                return False
            if progress_pct is not None:
                cur_phase = str(getattr(node, "phase", "") or "")
                if (
                    cur_phase in (TaskPhase.RUNNING.value, TaskPhase.UPLOADING.value)
                    and _is_single_download_node(node)
                    and not _is_forward_node(node)
                    and not _is_listen_node(node)
                    and int(progress_pct) < self._get_node_next_edit_pct(node)
                ):
                    return False
            if self._edit_gate is not None and self._edit_gate.should_skip_edit(chat_id, consume=False, now=now):
                return False
        return await self.refresh_task_card(node, force=force, bot=bot)

    async def refresh_task_card(
        self,
        node: Any,
        *,
        force: bool = False,
        force_phase: Optional[TaskPhase] = None,
        bot: Any = None,
        download_result: Optional[Dict[str, Dict[str, Any]]] = None,
        failed_downloads: Optional[Sequence[Dict[str, Any]]] = None,
        is_paused: Optional[bool] = None,
        lang: Optional[Language] = None,
    ) -> bool:
        """刷新任务卡（唯一入口）。返回 True 表示本次实际完成了编辑或补发。"""
        eff_bot = getattr(node, "bot", None) or bot
        if eff_bot is None:
            return False
        chat_id = self._target_chat_id(node)
        if not chat_id:
            return False

        # 单调终态锁：已送达终态后，任何迟到进度回调直接丢弃
        if getattr(node, "final_notified", False):
            return False

        lock = self._lock_for(node)
        async with lock:
            if getattr(node, "final_notified", False):
                return False

            now = self._clock()
            paused_flag = is_paused
            if paused_flag is None:
                paused_flag = self._check_node_paused(node)

            node_finished = self._is_node_finished(node)
            is_forced_terminal = force_phase in TERMINAL_PHASES if force_phase is not None else False
            likely_terminal = bool(
                is_forced_terminal
                or getattr(node, "is_stop_transmission", False)
                or (_is_listen_node(node) and not getattr(node, "is_running", True))
                or node_finished
            )

            # 非终态快速守卫：先检查卡片有效性、全局编辑闸门、FloodWait 与最小编辑间隔，避免无意义的失败表查询
            if not likely_terminal:
                if getattr(node, "card_deleted", False) or not getattr(node, "reply_message_id", 0):
                    return False
                if now < float(getattr(node, "flood_wait_until", 0.0) or 0.0):
                    return False
                if self._edit_gate is not None and self._edit_gate.is_flood_active(now=now):
                    return False

            if download_result is None:
                download_result, _ = await self._default_snapshots(need_dl=True, need_failed=False)

            prev_phase = str(getattr(node, "phase", "") or "")

            quick_stats: Optional[TaskStats] = None
            quick_phase: Optional[TaskPhase] = None
            if not likely_terminal and failed_downloads is None:
                quick_stats = compute_task_stats(node, download_result, (), is_terminal=False)
                quick_phase = resolve_task_phase(
                    node,
                    quick_stats,
                    force_phase=force_phase,
                    is_terminal_hint=False,
                    is_paused=bool(paused_flag),
                )
                if not force and quick_phase.value == prev_phase:
                    q_key = self.compute_progress_key(node, quick_phase, quick_stats)
                    q_pct = self._tracked_progress_pct(node, quick_phase, quick_stats)
                    if not self._should_edit_progress(node, quick_phase, quick_stats, q_key, q_pct):
                        return False

            if failed_downloads is None:
                skip_failed_query = (
                    not likely_terminal
                    and not force
                    and _is_single_download_node(node)
                    and int(getattr(node, "failed_download_task", 0) or 0) == 0
                )
                if skip_failed_query:
                    failed_downloads = []
                else:
                    _, failed_downloads = await self._default_snapshots(
                        need_dl=False, need_failed=True
                    )

            # 先用非终态快照预判阶段；若命中终态则以 is_terminal=True 重算保证恒等式
            if quick_stats is not None and not failed_downloads:
                pre_stats = quick_stats
                phase = quick_phase if quick_phase is not None else resolve_task_phase(
                    node,
                    pre_stats,
                    force_phase=force_phase,
                    is_terminal_hint=False,
                    is_paused=bool(paused_flag),
                )
            else:
                pre_stats = compute_task_stats(node, download_result, failed_downloads, is_terminal=False)
                phase = resolve_task_phase(
                    node,
                    pre_stats,
                    force_phase=force_phase,
                    is_terminal_hint=(force and force_phase is None and node_finished) or is_forced_terminal,
                    is_paused=bool(paused_flag),
                )
            is_terminal = phase in TERMINAL_PHASES
            stats = (
                compute_task_stats(node, download_result, failed_downloads, is_terminal=True)
                if is_terminal
                else pre_stats
            )

            text = render_task_card(node, phase, stats, lang=lang, now=now)
            markup = build_task_keyboard(node, phase, lang=lang)
            kb_sig = keyboard_signature(markup)

            if is_terminal:
                return await self._deliver_terminal(
                    eff_bot, chat_id, node, phase, text, markup, kb_sig, now
                )

            # 非终态：若无卡片或已被用户删除，直接停止编辑
            if getattr(node, "card_deleted", False) or not getattr(node, "reply_message_id", 0):
                return False

            if now < float(getattr(node, "flood_wait_until", 0.0) or 0.0):
                return False
            if self._edit_gate is not None and self._edit_gate.is_flood_active(now=now):
                return False

            phase_changed = phase.value != prev_phase
            prog_key = self.compute_progress_key(node, phase, stats)
            tracked_pct = self._tracked_progress_pct(node, phase, stats)

            # 主防线（阈值/阶段驱动，无时间节流、无周期保活）：
            # 普通同阶段进度回调未跨过 node.next_edit_pct 台阶时直接返回 False
            if not force and not phase_changed:
                if not self._should_edit_progress(node, phase, stats, prog_key, tracked_pct):
                    return False

            if text == getattr(node, "last_edit_msg", "") and kb_sig == getattr(node, "last_keyboard_sig", ""):
                if phase is TaskPhase.PAUSED and prev_phase and prev_phase != TaskPhase.PAUSED.value:
                    node._pre_pause_phase = prev_phase
                elif phase is not TaskPhase.PAUSED:
                    node._pre_pause_phase = ""
                node.phase = phase.value
                node.last_progress_key = prog_key
                node.last_progress_pct = tracked_pct
                self._advance_next_edit_pct(node, phase, tracked_pct, phase_changed=phase_changed)
                return False

            # 保底防雪崩：全局编辑预算闸门（合并所有任务到同一 chat 桶；超出则跳过本次卡片更新，不推进台阶）
            if self._edit_gate is not None and not self._edit_gate.try_acquire(chat_id, now=now):
                logger.debug(
                    f"TaskNotifier edit skipped by GlobalEditGate for task {_display_id(node)} "
                    f"(chat={chat_id} flood_rem={self._edit_gate.flood_remaining(now=now):.0f}s)"
                )
                return False

            try:
                await edit_html(
                    eff_bot,
                    chat_id,
                    int(node.reply_message_id),
                    text,
                    reply_markup=markup,
                    use_gate=False,
                    edit_gate=self._edit_gate,
                )
                if phase is TaskPhase.PAUSED and prev_phase and prev_phase != TaskPhase.PAUSED.value:
                    node._pre_pause_phase = prev_phase
                elif phase is not TaskPhase.PAUSED:
                    node._pre_pause_phase = ""
                node.phase = phase.value
                node.last_edit_msg = text
                node.last_keyboard_sig = kb_sig
                node.last_progress_key = prog_key
                node.last_card_edit_time = now
                node.last_reply_time = now
                node.last_progress_pct = tracked_pct
                self._advance_next_edit_pct(node, phase, tracked_pct, phase_changed=phase_changed)
                return True
            except Exception as exc:
                if _is_exception_named(exc, ("MessageNotModified",)):
                    if phase is TaskPhase.PAUSED and prev_phase and prev_phase != TaskPhase.PAUSED.value:
                        node._pre_pause_phase = prev_phase
                    elif phase is not TaskPhase.PAUSED:
                        node._pre_pause_phase = ""
                    node.phase = phase.value
                    node.last_edit_msg = text
                    node.last_keyboard_sig = kb_sig
                    node.last_progress_key = prog_key
                    node.last_card_edit_time = now
                    node.last_progress_pct = tracked_pct
                    self._advance_next_edit_pct(node, phase, tracked_pct, phase_changed=phase_changed)
                    return False
                if _is_exception_named(exc, ("MessageIdInvalid", "MessageDeleteForbidden")):
                    node.card_deleted = True
                    return False
                fw_sec = _extract_flood_wait_seconds(exc)
                if fw_sec is not None:
                    self._record_edit_flood_wait(
                        node,
                        fw_sec,
                        f"edit_message FloodWait {fw_sec}s",
                        chat_id=chat_id,
                        now=now,
                    )
                    logger.warning(f"TaskNotifier edit FloodWait {fw_sec}s for task {_display_id(node)}")
                    return False
                if isinstance(exc, (asyncio.TimeoutError, TimeoutError)):
                    logger.warning(f"TaskNotifier edit_message timed out for task {_display_id(node)}")
                    return False
                logger.debug(f"TaskNotifier edit_message failed for task {_display_id(node)}: {exc}")
                return False

    async def _deliver_terminal(
        self,
        bot: Any,
        chat_id: Any,
        node: Any,
        phase: TaskPhase,
        text: str,
        markup: Any,
        kb_sig: str,
        now: float,
    ) -> bool:
        """终态强制投递：原卡存在则编辑，原卡被删则补发，遇 FloodWait/超时进入补偿队列。"""
        if (
            not getattr(node, "card_deleted", False)
            and getattr(node, "reply_message_id", 0)
            and text == getattr(node, "last_edit_msg", "")
            and kb_sig == getattr(node, "last_keyboard_sig", "")
        ):
            node.phase = phase.value
            node.final_notified = True
            self.release_task(getattr(node, "task_id", ""))
            return False

        # 若已有运行中的终态补偿任务，跳过本次重复投递，交由补偿任务串行完成
        tid_str = str(getattr(node, "task_id", id(node)))
        pending = self._pending_final_tasks.get(tid_str)
        if pending and not pending.done():
            return False

        # 若仍处于节点或全局编辑 FloodWait 冷却期，直接入补偿队列并等到真实到期（绝不提前撞 420）
        use_send_initial = getattr(node, "card_deleted", False) or not getattr(node, "reply_message_id", 0)
        node_cooldown = max(0.0, float(getattr(node, "flood_wait_until", 0.0) or 0.0) - now)
        gate_cooldown = (
            self._edit_gate.flood_remaining(now=now)
            if (not use_send_initial and self._edit_gate is not None)
            else 0.0
        )
        cooldown = max(node_cooldown, gate_cooldown)
        if cooldown > 0:
            scheduled = self._schedule_final_retry(
                bot, chat_id, node, phase, text, markup, kb_sig, cooldown + 1.0, attempt=1
            )
            if scheduled is None:
                self.release_task(getattr(node, "task_id", ""))
            return False

        ok, retry_delay = await self._attempt_terminal_send_or_edit(bot, chat_id, node, text, markup)
        if ok:
            node.phase = phase.value
            node.last_edit_msg = text
            node.last_keyboard_sig = kb_sig
            node.last_card_edit_time = self._clock()
            node.last_reply_time = node.last_card_edit_time
            node.final_notified = True
            self.release_task(getattr(node, "task_id", ""))
            return True

        if retry_delay is not None:
            scheduled = self._schedule_final_retry(
                bot, chat_id, node, phase, text, markup, kb_sig, retry_delay, attempt=1
            )
            if scheduled is None:
                self.release_task(getattr(node, "task_id", ""))
        else:
            self.release_task(getattr(node, "task_id", ""))
        return False

    async def _attempt_terminal_send_or_edit(
        self,
        bot: Any,
        chat_id: Any,
        node: Any,
        text: str,
        markup: Any,
    ) -> Tuple[bool, Optional[float]]:
        """执行一次终态投递。返回 (succeeded, retry_delay_or_None)。"""
        use_send = getattr(node, "card_deleted", False) or not getattr(node, "reply_message_id", 0)
        now = self._clock()
        if not use_send and self._edit_gate is not None:
            if self._edit_gate.is_flood_active(now=now):
                return False, self._edit_gate.flood_remaining(now=now) + 1.0
            if not self._edit_gate.try_acquire(chat_id, now=now):
                return False, max(1.0, self._edit_gate.retry_after(chat_id, now=now) + 0.5)
        try:
            if use_send:
                sent = await send_html(bot, chat_id, text, reply_markup=markup)
                if sent is not None:
                    node.reply_message_id = getattr(sent, "id", 0) or node.reply_message_id
                    node.card_deleted = False
                return True, None
            await edit_html(
                bot,
                chat_id,
                int(node.reply_message_id),
                text,
                reply_markup=markup,
                use_gate=False,
                edit_gate=self._edit_gate,
            )
            return True, None
        except Exception as exc:
            if _is_exception_named(exc, ("MessageNotModified",)):
                return True, None
            if _is_exception_named(exc, ("MessageIdInvalid", "MessageDeleteForbidden")):
                node.card_deleted = True
                # 原卡已被删，立即降级 send_message 补发终态卡
                try:
                    sent = await send_html(bot, chat_id, text, reply_markup=markup)
                    if sent is not None:
                        node.reply_message_id = getattr(sent, "id", 0) or 0
                        node.card_deleted = False
                    return True, None
                except Exception as send_exc:
                    fw = _extract_flood_wait_seconds(send_exc)
                    if fw is not None:
                        self._record_edit_flood_wait(
                            node,
                            fw,
                            f"final send FloodWait {fw}s",
                            chat_id=chat_id,
                            now=self._clock(),
                        )
                        return False, float(fw + 1)
                    if isinstance(send_exc, (asyncio.TimeoutError, TimeoutError)):
                        return False, 5.0
                    logger.warning(f"TaskNotifier final fallback send failed for {_display_id(node)}: {send_exc}")
                    return False, None
            fw_sec = _extract_flood_wait_seconds(exc)
            if fw_sec is not None:
                self._record_edit_flood_wait(
                    node,
                    fw_sec,
                    f"final edit FloodWait {fw_sec}s",
                    chat_id=chat_id,
                    now=self._clock(),
                )
                logger.warning(f"TaskNotifier final edit FloodWait {fw_sec}s for {_display_id(node)}, scheduling retry")
                return False, float(fw_sec + 1)
            if isinstance(exc, (asyncio.TimeoutError, TimeoutError)):
                logger.warning(f"TaskNotifier final edit timeout for {_display_id(node)}, scheduling retry")
                return False, 5.0
            logger.warning(f"TaskNotifier final delivery failed for {_display_id(node)}: {exc}")
            return False, None

    def _schedule_final_retry(
        self,
        bot: Any,
        chat_id: Any,
        node: Any,
        phase: TaskPhase,
        text: str,
        markup: Any,
        kb_sig: str,
        delay: float,
        attempt: int,
    ) -> Optional[asyncio.Task]:
        tid_str = str(getattr(node, "task_id", id(node)))
        existing = self._pending_final_tasks.get(tid_str)
        if existing and not existing.done():
            return existing

        async def _runner():
            cur_delay = max(0.0, float(delay))
            cur_attempt = attempt
            cancelled = False
            try:
                while cur_attempt <= self.max_final_retries:
                    if getattr(node, "final_notified", False):
                        return
                    if cur_delay > 0:
                        await self._sleep(cur_delay)
                    async with self._lock_for(node):
                        if getattr(node, "final_notified", False):
                            return
                        ok, next_delay = await self._attempt_terminal_send_or_edit(
                            bot, chat_id, node, text, markup
                        )
                        if ok:
                            node.phase = phase.value
                            node.last_edit_msg = text
                            node.last_keyboard_sig = kb_sig
                            node.last_card_edit_time = self._clock()
                            node.last_reply_time = node.last_card_edit_time
                            node.final_notified = True
                            self.release_task(getattr(node, "task_id", ""))
                            return
                    if next_delay is None:
                        return
                    cur_delay = next_delay
                    cur_attempt += 1
            except asyncio.CancelledError:
                cancelled = True
                raise
            except Exception as exc:
                logger.warning(f"TaskNotifier final retry loop error for {_display_id(node)}: {exc}")
            finally:
                cur_task = asyncio.current_task()
                if self._pending_final_tasks.get(tid_str) is cur_task:
                    self._pending_final_tasks.pop(tid_str, None)
                if not cancelled:
                    self.release_task(getattr(node, "task_id", ""))

        try:
            task = asyncio.create_task(_runner())
            self._pending_final_tasks[tid_str] = task
            return task
        except RuntimeError:
            return None

    async def flush_pending_finals(self, timeout: Optional[float] = None) -> None:
        """等待所有待补偿的终态任务完成（支持有界超时，便于测试与优雅关闭）。"""
        tasks = [t for t in list(self._pending_final_tasks.values()) if not t.done()]
        if not tasks:
            return
        if timeout is None:
            await asyncio.gather(*tasks, return_exceptions=True)
            return
        done, pending = await asyncio.wait(tasks, timeout=max(0.0, float(timeout)))
        for t in pending:
            t.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

    @staticmethod
    async def _default_snapshots(
        *,
        need_dl: bool = True,
        need_failed: bool = True,
    ) -> Tuple[Dict[str, Dict[str, Any]], List[Dict[str, Any]]]:
        try:
            from module.download_stat import snapshot_download_result, snapshot_failed_downloads

            dl_snap = snapshot_download_result() if need_dl else {}
            fail_snap = (
                await asyncio.to_thread(snapshot_failed_downloads)
                if need_failed
                else []
            )
            return dl_snap, fail_snap
        except Exception:
            return {}, []

    @staticmethod
    def _is_node_finished(node: Any) -> bool:
        fn = getattr(node, "is_finish", None)
        if callable(fn):
            try:
                return bool(fn())
            except Exception:
                return False
        return False

    @staticmethod
    def _check_node_paused(node: Any) -> bool:
        try:
            from module.download_stat import is_task_paused

            tid = getattr(node, "task_id", None)
            if tid not in (None, "") and is_task_paused(tid):
                return True
            did = getattr(node, "task_id_display", "")
            if did and is_task_paused(did):
                return True
            cid = getattr(node, "chat_id", "")
            mid = getattr(node, "source_message_id", 0)
            if cid and mid and is_task_paused(f"{cid}_{mid}"):
                return True
        except Exception:
            pass
        return False


# =============================================================================
# ThrottleNotifier（V2 三通道隔离全局发信器：权威 FloodWait / 全局静默限速 / 网络超时异常）
# =============================================================================

class ThrottleNotifier:
    """全局限速与异常通知发信器（V2 通道隔离版）。

    - 权威 FloodWait 420 通道（最高优先级，<=30s 静默等待，>30s 全局通知）
    - 全局静默限速通道（由 GlobalThrottleState 5s tick 驱动，严格 1:1 进入/恢复）
    - 连续网络/代理超时异常通道（单次不通知，连续超时才通知，不与静默限速混文案）
    """

    def __init__(
        self,
        *,
        threshold_bps: float = 80 * 1024,
        sustain_sec: float = 120.0,
        clear_sustain_sec: float = 60.0,
        flood_wait_notify_min_sec: float = 30.0,
        timeout_notify_min_consecutive: int = 3,
        recovery_merge_sec: float = 60.0,
        clock: Callable[[], float] = time.time,
    ):
        self.threshold_bps = float(threshold_bps)
        self.sustain_sec = float(sustain_sec)
        self.clear_sustain_sec = float(clear_sustain_sec)
        self.flood_wait_notify_min_sec = float(flood_wait_notify_min_sec)
        self.timeout_notify_min_consecutive = int(max(1, timeout_notify_min_consecutive))
        self.recovery_merge_sec = float(recovery_merge_sec)
        self._clock = clock

        # Channel 1: Authoritative FloodWait 420
        self.flood_active: bool = False
        self.flood_tg_notified: bool = False
        self.flood_cooldown_until: float = 0.0
        self.flood_notified_at: float = 0.0
        self.flood_last_chat_id: Any = 0

        # Channel 2: Global Silent Throttle (V2 primary, driven by 5s tick)
        self.silent_active: bool = False
        self.silent_tg_notified: bool = False
        self.silent_notified_at: float = 0.0
        self.silent_last_chat_id: Any = 0

        # Channel 3: Consecutive Network / Proxy Timeout Anomaly
        self.timeout_active: bool = False
        self.timeout_notified_at: float = 0.0
        self.timeout_cooldown_until: float = 0.0
        self.timeout_last_chat_id: Any = 0

        # Shared recovery merge & legacy compatibility fields
        self.last_recovery_sent_at: float = 0.0
        self.slow_since: float = 0.0
        self.recovery_since: float = 0.0
        self.notified_at: float = 0.0
        self.last_chat_id: Any = 0
        self.last_message_id: int = 0

    @property
    def active(self) -> bool:
        return bool(self.flood_active or self.silent_active or self.timeout_active)

    @property
    def tg_notified(self) -> bool:
        return bool(self.flood_tg_notified or self.silent_tg_notified)

    @property
    def kind(self) -> str:
        if self.flood_active:
            return "flood_wait"
        if self.silent_active:
            return "slow_speed"
        if self.timeout_active:
            return "timeout"
        return ""

    @property
    def cooldown_until(self) -> float:
        return max(self.flood_cooldown_until, self.timeout_cooldown_until)

    def reset(self) -> None:
        self.flood_active = False
        self.flood_tg_notified = False
        self.flood_cooldown_until = 0.0
        self.flood_notified_at = 0.0
        self.flood_last_chat_id = 0

        self.silent_active = False
        self.silent_tg_notified = False
        self.silent_notified_at = 0.0
        self.silent_last_chat_id = 0

        self.timeout_active = False
        self.timeout_notified_at = 0.0
        self.timeout_cooldown_until = 0.0
        self.timeout_last_chat_id = 0

        self.last_recovery_sent_at = 0.0
        self.slow_since = 0.0
        self.recovery_since = 0.0
        self.notified_at = 0.0
        self.last_chat_id = 0
        self.last_message_id = 0

    def clear_speed_timers(self) -> None:
        """同步清零旧兼容速度计时器（保留接口兼容，V2 暂停/恢复不再调用以清零全局 THROTTLED）。"""
        self.slow_since = 0.0
        self.recovery_since = 0.0

    def _get_lock(self) -> asyncio.Lock:
        loop_id = id(asyncio.get_running_loop())
        if getattr(self, "_lock_loop_id", None) != loop_id:
            self._lock = asyncio.Lock()
            self._lock_loop_id = loop_id
        return self._lock

    async def notify_flood_wait(
        self,
        bot: Any,
        chat_id: Any,
        wait_seconds: float,
        *,
        scope_hint: str = "",
        lang: Optional[Language] = None,
        min_notify_sec: Optional[float] = None,
    ) -> bool:
        """权威 FloodWait 420 通知：<=30s 静默等待不通知，>30s 全局通知且不被静默限速遮挡。"""
        if bot is None or not chat_id:
            return False
        async with self._get_lock():
            now = self._clock()
            wait_val = max(0.0, float(wait_seconds or 0.0))
            min_sec = (
                self.flood_wait_notify_min_sec
                if min_notify_sec is None
                else float(min_notify_sec)
            )
            self.flood_cooldown_until = max(
                self.flood_cooldown_until, now + max(1.0, wait_val)
            )
            # <=30s 静默等待，不发通知
            if wait_val <= min_sec:
                return False
            if self.flood_active:
                return False
            text = render_throttle_flood(wait_val, scope_hint=scope_hint, lang=lang)
            try:
                sent = await send_html(bot, chat_id, text)
            except Exception as exc:
                logger.debug(f"ThrottleNotifier flood send failed: {exc}")
                return False
            self.flood_active = True
            self.flood_tg_notified = True
            self.flood_notified_at = now
            self.flood_last_chat_id = chat_id
            self.notified_at = now
            self.last_chat_id = chat_id
            self.last_message_id = getattr(sent, "id", 0) or 0
            return True

    async def notify_flood_recovered_if_active(
        self,
        bot: Any,
        chat_id: Any = 0,
        *,
        lang: Optional[Language] = None,
    ) -> bool:
        """权威 FloodWait 420 结束后的独立恢复通知（仅当此前确实发过 FloodWait 通知）。"""
        async with self._get_lock():
            if not self.flood_active:
                return False
            now = self._clock()
            if self.flood_cooldown_until > 0 and now < self.flood_cooldown_until:
                return False
            target_chat = chat_id or self.flood_last_chat_id or self.last_chat_id
            was_notified = self.flood_tg_notified
            self.flood_active = False
            self.flood_tg_notified = False
            self.flood_cooldown_until = 0.0
            if not was_notified or bot is None or not target_chat:
                return False
            if (
                self.last_recovery_sent_at > 0
                and (now - self.last_recovery_sent_at) < self.recovery_merge_sec
            ):
                return False
            text = render_flood_recovered(lang=lang)
            try:
                await send_html(bot, target_chat, text)
                self.last_recovery_sent_at = now
                return True
            except Exception as exc:
                logger.debug(f"ThrottleNotifier flood recovery send failed: {exc}")
                return False

    async def notify_silent_enter(
        self,
        bot: Any,
        chat_id: Any,
        *,
        trigger_reason: str = "low_throughput",
        avg_kbps: float = 0.0,
        window_bytes: int = 0,
        window_sec: int = 120,
        no_progress_sec: float = 0.0,
        active_tasks: int = 0,
        starved_tasks: int = 0,
        starve_ratio: float = 0.0,
        task_starvation_sustain: float = 0.0,
        lang: Optional[Language] = None,
    ) -> bool:
        """V2/V3 全局静默限速进入通知（严格全局 1 条，不含单任务信息，发送失败自动回滚）。"""
        if bot is None or not chat_id:
            return False
        async with self._get_lock():
            if self.silent_active:
                return False
            now = self._clock()
            text = render_silent_throttle_enter(
                trigger_reason=trigger_reason,
                avg_kbps=avg_kbps,
                window_bytes=window_bytes,
                window_sec=window_sec,
                no_progress_sec=no_progress_sec,
                active_tasks=active_tasks,
                starved_tasks=starved_tasks,
                starve_ratio=starve_ratio,
                task_starvation_sustain=task_starvation_sustain,
                lang=lang,
            )
            try:
                sent = await send_html(bot, chat_id, text)
            except Exception as exc:
                logger.debug(f"ThrottleNotifier silent enter send failed: {exc}")
                return False
            self.silent_active = True
            self.silent_tg_notified = True
            self.silent_notified_at = now
            self.silent_last_chat_id = chat_id
            self.notified_at = now
            self.last_chat_id = chat_id
            self.last_message_id = getattr(sent, "id", 0) or 0
            return True

    async def notify_silent_recovered(
        self,
        bot: Any,
        chat_id: Any = 0,
        *,
        avg_kbps: float = 0.0,
        window_bytes: int = 0,
        window_sec: int = 60,
        lang: Optional[Language] = None,
    ) -> bool:
        """V2 全局静默限速恢复通知（仅在确实发过进入通知且从 THROTTLED 退出时发）。"""
        async with self._get_lock():
            now = self._clock()
            was_notified = self.silent_tg_notified
            target_chat = chat_id or self.silent_last_chat_id or self.last_chat_id
            self.silent_active = False
            self.silent_tg_notified = False
            self.slow_since = 0.0
            self.recovery_since = 0.0
            if not was_notified or bot is None or not target_chat:
                return False
            if (
                self.last_recovery_sent_at > 0
                and (now - self.last_recovery_sent_at) < self.recovery_merge_sec
            ):
                return False
            text = render_silent_throttle_recovered(
                avg_kbps=avg_kbps,
                window_bytes=window_bytes,
                window_sec=window_sec,
                lang=lang,
            )
            try:
                await send_html(bot, target_chat, text)
                self.last_recovery_sent_at = now
                return True
            except Exception as exc:
                logger.debug(f"ThrottleNotifier silent recovery send failed: {exc}")
                return False

    def clear_silent_state(self) -> None:
        """Sync clear of silent throttle notifier flags on silent idle reset (sends nothing)."""
        self.silent_active = False
        self.silent_tg_notified = False
        self.slow_since = 0.0
        self.recovery_since = 0.0

    async def notify_timeout(
        self,
        bot: Any,
        chat_id: Any,
        backoff_seconds: float,
        *,
        scope_hint: str = "",
        consecutive: int = 3,
        lang: Optional[Language] = None,
    ) -> bool:
        """连续连接超时网络/代理异常通知（单次超时不通知，不与静默限速/FloodWait 混通道）。"""
        if bot is None or not chat_id:
            return False
        if int(consecutive) < self.timeout_notify_min_consecutive:
            return False
        async with self._get_lock():
            now = self._clock()
            if self.timeout_active and now < self.timeout_cooldown_until:
                return False
            text = render_throttle_timeout(
                backoff_seconds,
                scope_hint=scope_hint,
                consecutive=int(consecutive),
                lang=lang,
            )
            try:
                sent = await send_html(bot, chat_id, text)
            except Exception as exc:
                logger.debug(f"ThrottleNotifier timeout send failed: {exc}")
                return False
            self.timeout_active = True
            self.timeout_notified_at = now
            self.timeout_cooldown_until = now + max(300.0, float(backoff_seconds or 60.0))
            self.timeout_last_chat_id = chat_id
            self.last_chat_id = chat_id
            self.last_message_id = getattr(sent, "id", 0) or 0
            return True

    def clear_timeout_state(self) -> None:
        """Clear network timeout anomaly flag once downloads succeed."""
        self.timeout_active = False
        self.timeout_cooldown_until = 0.0

    async def on_speed_sample(
        self,
        bot: Any,
        chat_id: Any,
        total_speed_bps: float,
        has_active: bool,
        *,
        lang: Optional[Language] = None,
    ) -> Optional[str]:
        """兼容壳方法（V2 运行期由 GlobalThrottleState 5s tick 判定，进度回调不再调用本方法）。"""
        async with self._get_lock():
            now = self._clock()
            if not has_active:
                self.slow_since = 0.0
                self.recovery_since = 0.0
                return None

            speed = max(0.0, float(total_speed_bps or 0.0))
            if speed < self.threshold_bps:
                self.recovery_since = 0.0
                if self.slow_since == 0.0:
                    self.slow_since = now
                elif (now - self.slow_since) >= self.sustain_sec and not self.silent_active:
                    target_chat = chat_id or self.silent_last_chat_id or self.last_chat_id
                    sent_tg = False
                    if bot is not None and target_chat:
                        text = render_throttle_suspected(
                            self.threshold_bps, self.sustain_sec, lang=lang
                        )
                        try:
                            sent = await send_html(bot, target_chat, text)
                        except Exception as exc:
                            logger.debug(f"ThrottleNotifier slow_speed send failed: {exc}")
                            return None
                        self.last_message_id = getattr(sent, "id", 0) or 0
                        self.silent_last_chat_id = target_chat
                        self.last_chat_id = target_chat
                        sent_tg = True
                    self.silent_active = True
                    self.silent_tg_notified = sent_tg
                    self.silent_notified_at = now
                    self.notified_at = now
                    return "notified"
                return None

            # 速度 >= threshold
            self.slow_since = 0.0
            if not self.silent_active:
                self.recovery_since = 0.0
                return None

            if self.recovery_since == 0.0:
                self.recovery_since = now
                return None

            if (now - self.recovery_since) >= self.clear_sustain_sec:
                target_chat = chat_id or self.silent_last_chat_id or self.last_chat_id
                was_tg_notified = self.silent_tg_notified
                self.silent_active = False
                self.silent_tg_notified = False
                self.recovery_since = 0.0
                if was_tg_notified and bot is not None and target_chat:
                    text = render_throttle_recovered(current_speed_bps=speed, lang=lang)
                    try:
                        await send_html(bot, target_chat, text)
                        self.last_recovery_sent_at = now
                    except Exception as exc:
                        logger.debug(f"ThrottleNotifier recovery send failed: {exc}")
                    return "recovered"
                return None
            return None

    async def notify_recovered_if_active(
        self,
        bot: Any,
        chat_id: Any,
        *,
        current_speed_bps: float = 0.0,
        lang: Optional[Language] = None,
    ) -> bool:
        """仅在权威 FloodWait 420 冷却自然结束时发恢复通知；绝不对静默限速触发单文件完成误恢复。"""
        self.clear_timeout_state()
        return await self.notify_flood_recovered_if_active(bot, chat_id, lang=lang)


# 全局单例，供 pyrogram_extension / download_stat / media_downloader / bot / web 共享
task_notifier = TaskNotifier()
throttle_notifier = ThrottleNotifier()
