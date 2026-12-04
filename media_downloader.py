"""Downloads media from telegram."""
import asyncio
import logging
import os
import shutil
import time
from typing import List, Optional, Tuple, Union

import pyrogram
from loguru import logger
from pyrogram.types import Audio, Document, Photo, Video, VideoNote, Voice
from rich.logging import RichHandler

from module.app import Application, ChatDownloadConfig, DownloadStatus, TaskNode
from module.bot import start_download_bot, stop_download_bot
from module.download_stat import load_downloads, save_downloads, set_chat_title, update_download_status
from module.download_stat import add_failed_download as _add_failed_download
from module.download_stat import touch_task_heartbeat
from module.task_store import update_task_progress, update_download_state
from module.get_chat_history_v2 import get_chat_history_v2
from module.language import _t
from module.pyrogram_extension import (
    HookClient,
    _unified_flood_wait,
    fetch_message,
    get_extension,
    record_download_status,
    report_bot_download_status,
    set_max_concurrent_transmissions,
    set_meta_data,
    update_cloud_upload_stat,
    upload_telegram_chat,
)
from module.web import init_web
from utils.format import truncate_filename, validate_title
from utils.log import LogFilter
from utils.meta import print_meta
from utils.meta_data import MetaData

logging.basicConfig(
    level=logging.INFO,
    format="%(message)s",
    datefmt="[%X]",
    handlers=[RichHandler()],
)

CONFIG_NAME = "config.yaml"
DATA_FILE_NAME = "data.yaml"
APPLICATION_NAME = "media_downloader"
app = Application(CONFIG_NAME, DATA_FILE_NAME, APPLICATION_NAME)

queue: asyncio.Queue = None  # Created in main() after event loop starts
RETRY_TIME_OUT = 3

# ── Client connection error tracking & auto-reconnect ──
# When download_media hits connection-level errors (TimeoutError, OSError,
# FILE_REFERENCE_EXPIRED) consecutively, the Pyrogram session's underlying
# TCP connection is likely in a "half-dead" state — socket is alive but
# no data flows. Pyrogram's internal retry (3x) uses the same dead socket,
# so all retries fail. Auto-reconnect forces client.stop()+start() to build
# a fresh TCP connection + MTProto session, mirroring the manual fix of
# toggling the v2rayA node.
_client_conn_errors = {"count": 0}
_CLIENT_RECONNECT_THRESHOLD = 10
_client_reconnecting = {"active": False}
_client_last_reconnect = {"time": 0.0}
_CLIENT_RECONNECT_COOLDOWN = 300  # 5 min between reconnect attempts
_MAX_WATCHDOG_RETRIES = 2  # watchdog cancel 后最多重试次数
_watchdog_retry_count = {}  # task_id → 已重试次数
_main_client_ref = {"client": None}  # set in start_server()
_active_downloads = 0  # 内存计数器：当前正在下载的任务数（worker pick up +1, 完成/失败/cancel -1）
                       # 替代 get_downloading_tasks() JSON 读写做并发守卫，消除 TOCTOU 竞态

# --- 9-24 S1+ 静默限速超时重启器（用户方案）---
# 静默限速持续超过阈值时，断开节点重连一次（等效手动重启节点/v2rayA
# 切换），有时能重置 TG 侧限速状态。全局一个计时器：限速是账号/节点级
# 的，避免多任务各自触发重连打架。
_THROTTLE_RESTART_AFTER = 24 * 3600  # 24h 无任何下载进度
_THROTTLE_RESTART_MAX = 3            # 连续 N 次重连无效后只告警不再自动重连
_throttle_state = {
    "last_progress": 0.0,   # 最近一次任何任务的进度心跳时间（0=未初始化）
    "restarts": 0,          # 本轮连续重启次数（有进度即清零）
}

# --- 动态 worker 池（9-21）：WebUI 改 max_download_task 不重启即时生效 ---
import threading as _threading
_worker_pool_lock = _threading.Lock()
_live_workers = 0          # 当前存活的 worker 数（启动 +1，退出 -1）
_worker_exit_signal = False  # 缩容信号：多余 worker 在取到任务前自检退出


async def _spawn_one_worker(client):
    """在主 event loop 内创建一个 worker task（供 run_coroutine_threadsafe 调度）。"""
    import asyncio as _aio
    _aio.get_running_loop().create_task(worker(client))


def _worker_pool_set_target(n: int):
    """设置目标 worker 数并同步伸缩 worker 池（可能从 Flask 线程调用）。"""
    global _worker_exit_signal, _live_workers
    with _worker_pool_lock:
        cur = _live_workers
    if n > cur:
        # 扩容：补足差额。注意：本函数可能从 Flask 线程调用（无 running loop），
        # 必须把 create_task 调度到 pyrogram 主 event loop 上执行
        # 11-10：重置缩容信号，避免历史哨兵误杀；计数只由 worker() 入口/退出维护
        _worker_exit_signal = False
        import asyncio as _aio
        added = 0
        client = _main_client_ref.get("client")
        loop = client.loop if client and getattr(client, "loop", None) else None
        for _ in range(n - cur):
            try:
                if loop and loop.is_running():
                    # 线程安全提交：run_coroutine_threadsafe 包一层
                    fut = _aio.run_coroutine_threadsafe(_spawn_one_worker(client), loop)
                    fut.result(timeout=10)
                else:
                    _aio.get_running_loop().create_task(worker(client))
                added += 1
            except Exception as e:
                logger.error(
                    f"Worker pool: failed to spawn worker: {e} "
                    f"(loop={loop}, is_running={loop.is_running() if loop else None}, "
                    f"cur={cur}, n={n})"
                )
                break
        logger.info(f"Worker pool: scaled up {cur} -> {cur + added} workers")
    elif n < cur:
        # 缩容：置退出信号，用哨兵唤醒所有卡在 queue.get() 的 worker，
        # 多余的 worker 醒来后自检退出；多放的哨兵会被正常 worker 忽略
        global queue
        _worker_exit_signal = True
        excess = cur - n
        for _ in range(cur):  # 唤醒所有等待中的 worker
            try:
                queue.put_nowait(None)
            except Exception:
                pass
        logger.info(f"Worker pool: scaling down {cur} -> {n} workers ({excess} excess)")
    return cur

logging.getLogger("pyrogram.session.session").addFilter(LogFilter())
logging.getLogger("pyrogram.client").addFilter(LogFilter())

logging.getLogger("pyrogram").setLevel(logging.WARNING)


def _check_download_finish(media_size: int, download_path: str, ui_file_name: str):
    """Check download task if finish.

    大小不匹配时不再删除部分文件——保留为 .temp，下一次重试由
    _resume_download_from_temp 从断点续传（9-21 断点续传修复）。
    """
    download_size = os.path.getsize(download_path)
    if media_size == download_size:
        logger.success(f"{_t('Successfully downloaded')} - {ui_file_name}")
    else:
        logger.warning(
            f"{_t('Media downloaded with wrong size')}: "
            f"{download_size}, {_t('actual')}: "
            f"{media_size}, {_t('file name')}: {ui_file_name}"
        )
        # 保留部分文件 → 改名为 .temp 供断点续传（原逻辑: os.remove(download_path)）
        temp_path = download_path + ".temp"
        try:
            if os.path.exists(temp_path):
                os.remove(temp_path)
            os.rename(download_path, temp_path)
            logger.info(
                f"Partial file preserved for resume: {temp_path} "
                f"({download_size} bytes)"
            )
        except OSError as rename_err:
            logger.warning(f"Could not preserve partial file: {rename_err}")
            try:
                os.remove(download_path)
            except OSError:
                pass
        raise pyrogram.errors.exceptions.bad_request_400.BadRequest()


def _move_to_download_path(temp_download_path: str, download_path: str):
    """Move file to download path"""
    directory, _ = os.path.split(download_path)
    os.makedirs(directory, exist_ok=True)
    shutil.move(temp_download_path, download_path)


def _check_timeout(retry: int, _: int):
    """Check if message download timeout"""
    if retry == 2:
        return True
    return False


def _can_download(_type: str, file_formats: dict, file_format: Optional[str]) -> bool:
    """Check if the given file format can be downloaded."""
    if _type in ["audio", "document", "video"]:
        allowed_formats: list = file_formats.get(_type) or []
        if not allowed_formats or (
            file_format not in allowed_formats and "all" not in allowed_formats
        ):
            return False
    return True


def _is_exist(file_path: str) -> bool:
    """Check if a file exists and it is not a directory."""
    return not os.path.isdir(file_path) and os.path.exists(file_path)


def _cleanup_temp_file(temp_file_name: str):
    """Remove temp file only if it is empty (0 bytes).

    9-23 判死审计批次2：改为"只删 0 字节"（与 pyrogram 补丁同款语义）。
    原版无条件 os.remove，会删掉 _resume_download_from_temp 归位后的
    temp_file_name（不带 .temp 后缀的完整/部分数据）——判死路径上
    销毁可续传资产。0 字节空壳仍清理，避免垃圾堆积。
    """
    if temp_file_name and os.path.exists(temp_file_name):
        try:
            if os.path.getsize(temp_file_name) == 0:
                os.remove(temp_file_name)
        except OSError:
            pass


_MB = 1024 * 1024


async def _resume_download_from_temp(
    client: pyrogram.client.Client,
    message: pyrogram.types.Message,
    temp_file_name: str,
    media_size: int,
    node,
    ui_file_name: str,
    task_start_time: float,
) -> bool:
    """断点续传：若 .temp 已有部分数据，从 1MB 对齐的边界继续下载并追加。

    pyrogram 的 handle_download 用 open(path, "wb") 打开 temp 且 offset 固定 0，
    每次调用都会从头下载。此函数绕过它：
      1. 读取现有 .temp 大小，截断到 1MB 对齐边界（MTProto offset 要求）
      2. 从 fresh message 提取 FileId（文件引用已刷新）
      3. client.get_file(file_id, size, 0, offset_mb) 生成器逐块追加
    返回 True 表示续传完成（调用方继续走 _check_download_finish）。
    抛出异常表示续传失败（调用方按原有重试逻辑处理）。
    """
    from pyrogram.file_id import FileId
    from pyrogram import utils as pyrogram_utils
    import functools

    if not temp_file_name:
        return False
    # pyrogram 实际写盘路径是 <temp_file_name>.temp（handle_download 内部拼接），
    # temp_file_name 本身不带 .temp 后缀 —— 断点文件必须查 .temp 路径
    real_temp = temp_file_name if temp_file_name.endswith(".temp") else temp_file_name + ".temp"
    if not os.path.exists(real_temp):
        return False

    existing = os.path.getsize(real_temp)
    if existing <= 0:
        return False
    if media_size > 0 and existing >= media_size:
        # temp 已是完整大小，交回调用方校验
        return False

    aligned = (existing // _MB) * _MB
    offset_mb = aligned // _MB
    if aligned != existing:
        # 截断到 1MB 边界（1MB 内的残余数据丢弃）
        try:
            os.truncate(real_temp, aligned)
        except OSError as e:
            logger.warning(f"Resume: truncate failed: {e}, fallback to full re-download")
            return False

    if aligned <= 0:
        return False

    logger.info(
        f"Resume download: {ui_file_name} from {aligned/1024/1024:.0f}MB "
        f"(had {existing} bytes, aligned to {aligned})"
    )

    # 从 fresh message 提取 FileId（fetch_message 后 file_reference 已刷新）
    media = getattr(message, "video", None) or getattr(message, "document", None) \
        or getattr(message, "audio", None) or getattr(message, "photo", None) \
        or getattr(message, "voice", None) or getattr(message, "video_note", None) \
        or getattr(message, "animation", None)
    if media is None:
        logger.warning("Resume: no downloadable media in refreshed message")
        return False
    file_id_str = media if isinstance(media, str) else media.file_id
    file_id_obj = FileId.decode(file_id_str)
    real_size = getattr(media, "file_size", 0) or media_size

    from module.download_stat import update_download_status

    with open(real_temp, "r+b") as f:
        f.seek(aligned)
        async for chunk in client.get_file(
            file_id_obj, real_size, 0, offset_mb,
            progress=update_download_status,
            progress_args=(message.id, ui_file_name, task_start_time, node, client),
        ):
            f.write(chunk)

    final_size = os.path.getsize(real_temp)
    # 9-22 修复（0913-183 进度归零）：get_file 提前断流时 async for
    # 会"正常"结束而不抛异常，若把断流当成功就会归位 rename 并让外层
    # 误判完成 → 后续 client.download_media open("wb") 截断断点。
    # 断流必须显式抛错，保留 .temp 等下一轮续传。
    if media_size > 0 and final_size < media_size:
        raise ConnectionError(
            f"resume stream ended early: {final_size}/{media_size} bytes"
        )
    logger.info(
        f"Resume download finished: {ui_file_name} now {final_size} bytes "
        f"(expected {media_size})"
    )
    # 续传完成后把 <name>.temp 归位为 temp_file_name（模拟 pyrogram 成功路径），
    # 调用方的 _check_download_finish/_move_to_download_path 依赖该路径
    if real_temp != temp_file_name and os.path.exists(temp_file_name):
        os.remove(temp_file_name)
    os.rename(real_temp, temp_file_name)
    return True


def _cleanup_stale_temp_files():
    """Remove stale temp files on startup.

    Rules:
    - 0-byte .temp files: always delete (empty shells from failed downloads)
    - Non-zero .temp files: delete if corresponding target file exists in downloads/
    - Empty directories in temp/: delete
    """
    temp_dir = app.temp_save_path
    if not os.path.isdir(temp_dir):
        return

    removed = 0
    for root, dirs, files in os.walk(temp_dir, topdown=False):
        for f in files:
            if not f.endswith('.temp'):
                continue
            temp_path = os.path.join(root, f)
            try:
                file_size = os.path.getsize(temp_path)
            except OSError:
                continue

            if file_size == 0:
                # Empty temp file — always remove
                try:
                    os.remove(temp_path)
                    removed += 1
                except OSError:
                    pass
            else:
                # Non-zero: check if target already exists in downloads/
                # temp path: temp/chat_id/filename.ext.temp
                # target path: downloads/chat_id/filename.ext
                rel_path = os.path.relpath(temp_path, temp_dir)
                # Strip .temp suffix to get the target filename
                target_name = f[:-5] if f.endswith('.temp') else f
                target_path = os.path.join(
                    os.path.abspath("."), "downloads",
                    os.path.dirname(rel_path), target_name
                )
                if os.path.exists(target_path):
                    try:
                        target_size = os.path.getsize(target_path)
                        if target_size >= file_size:
                            os.remove(temp_path)
                            removed += 1
                    except OSError:
                        pass

        # Remove empty directories
        for d in dirs:
            dir_path = os.path.join(root, d)
            try:
                if not os.listdir(dir_path):
                    os.rmdir(dir_path)
            except OSError:
                pass

    if removed:
        logger.info(f"Startup cleanup: removed {removed} stale temp files")


async def _get_media_meta(
    chat_id: Union[int, str],
    message: pyrogram.types.Message,
    media_obj: Union[Audio, Document, Photo, Video, VideoNote, Voice],
    _type: str,
) -> Tuple[str, str, Optional[str]]:
    """Extract file name and file id from media object."""
    mime_type: str = getattr(media_obj, "mime_type", None) or ""
    if _type in ["audio", "document", "video"]:
        file_format: Optional[str] = mime_type.split("/")[-1] if mime_type else None
    else:
        file_format = None

    file_name = None
    temp_file_name = None
    dirname = validate_title(f"{chat_id}")
    if message.chat and message.chat.title:
        dirname = validate_title(f"{message.chat.title}")

    if message.date:
        datetime_dir_name = message.date.strftime(app.date_format)
    else:
        datetime_dir_name = "0"

    if _type in ["voice", "video_note"]:
        default_ext = "ogg" if _type == "voice" else "mp4"
        file_format = mime_type.split("/")[-1] if mime_type else default_ext
        file_save_path = app.get_file_save_path(_type, dirname, datetime_dir_name)
        file_name = "{} - {}_{}.{}".format(
            message.id, _type, media_obj.date.isoformat(), file_format,
        )
        file_name = validate_title(file_name)
        temp_file_name = os.path.join(app.temp_save_path, dirname, file_name)
        file_name = os.path.join(file_save_path, file_name)
    else:
        file_name = getattr(media_obj, "file_name", None)
        caption = getattr(message, "caption", None)

        file_name_suffix = ".unknown"
        if not file_name:
            file_name_suffix = get_extension(
                media_obj.file_id, mime_type
            )
        else:
            _, file_name_without_suffix = os.path.split(os.path.normpath(file_name))
            file_name, file_name_suffix = os.path.splitext(file_name_without_suffix)
            if not file_name_suffix:
                file_name_suffix = get_extension(
                    media_obj.file_id, mime_type
                )

        if caption:
            caption = validate_title(caption)
            app.set_caption_name(chat_id, message.media_group_id, caption)
        else:
            caption = app.get_caption_name(chat_id, message.media_group_id)

        if not file_name and message.photo:
            file_name = f"{message.photo.file_unique_id}"

        gen_file_name = (
            app.get_file_name(message.id, file_name, caption) + file_name_suffix
        )
        file_save_path = app.get_file_save_path(_type, dirname, datetime_dir_name)
        temp_file_name = os.path.join(app.temp_save_path, dirname, gen_file_name)
        file_name = os.path.join(file_save_path, gen_file_name)
    return truncate_filename(file_name), truncate_filename(temp_file_name), file_format


def _move_task_to_failed(node, message, error_message):
    """移任务到失败列表 + 清理 placeholder + 从 bot_tasks.json 删除。"""
    try:
        from module.download_stat import add_failed_download, delete_download_result_entry as _ddre
        from module.task_store import complete_task as _ct
        if node and node.task_id:
            msg_id = message.id if message else 0
            source_link = ""
            if getattr(node, 'source_chat_id', 0) and getattr(node, 'source_message_id', 0):
                sid = node.source_chat_id
                link_id = str(sid)[4:] if str(sid).startswith("-100") else str(sid)
                source_link = f"https://t.me/c/{link_id}/{node.source_message_id}"
            add_failed_download(
                chat_id=node.chat_id,
                msg_id=msg_id,
                task_id=getattr(node, "task_id_display", str(node.task_id)),
                file_name="",
                error_message=error_message,
                total_size=0,
                source_link=source_link,
                from_user_id=str(getattr(node, "from_user_id", "")) or "",
            )
            _ddre(node.chat_id, msg_id)
            _ct(node.task_id)
            _watchdog_retry_count.pop(node.task_id, None)
    except Exception:
        pass


async def _heartbeat_sleep(seconds: float, composite_key: str):
    """分段 sleep 并周期 touch 心跳——dl_task 内部所有长等待统一走这里。

    10-24 修复：zombie watchdog 以心跳为唯一存活信号（cf92719 降级后
    唯一兜底）。退避/FloodWait 长等待若不 touch，心跳停在上一个成功
    chunk，30 分钟后必被 zombie 误杀。分段 30s touch = "协程还活着"
    信号；真挂死（无回调无等待推进）不会有任何 touch。
    """
    from module.download_stat import touch_task_heartbeat
    _waited = 0.0
    while _waited < seconds:
        _chunk = min(30.0, seconds - _waited)
        await asyncio.sleep(_chunk)
        _waited += _chunk
        try:
            touch_task_heartbeat(composite_key)
        except Exception:
            pass


async def _reset_task_for_retry(node, message):
    """重置 node 状态，准备重新入队下载。"""
    from module.pyrogram_extension import remove_download_cache
    import time as _time
    # 清理 download_cache，防止 record_download_status 装饰器短路返回 Downloading
    # Cache 对象没有 .pop()，用 remove_download_cache 操作 .store 内部 dict
    remove_download_cache(node.chat_id, message.id)
    # 10-24 修复：不再删除 _download_result placeholder。旧逻辑 requeue 后
    # 若下载挂在启动阶段（无任何进度回调），placeholder 永不重建 → 任务
    # 从 Active 列表消失 + Pending 列表因 state=downloading 也排除 →
    # UI 三处全不可见（1012-198 个案：暂停的任务凭空消失）。
    # 保留条目：requeue 期间显示冻结进度（速度归 0），重挑后回调覆盖。
    # 最终失败路径 _move_task_to_failed 仍会删除条目。
    # 重置 node 状态
    node.total_task = 0
    node.total_download_task = 0
    node.success_download_task = 0
    node.failed_download_task = 0
    node.skip_download_task = 0
    node.download_status = {}
    node.last_reply_time = _time.time()
    node.last_edit_msg = ""
    node.last_progress_pct = -1
    node.initial_progress_reported = False


async def add_download_task(message: pyrogram.types.Message, node: TaskNode):
    """Add Download task"""
    if message.empty:
        return False
    if queue is None:
        logger.error(f"add_download_task: queue is None! msg {message.id} cannot be queued")
        return False
    node.download_status[message.id] = DownloadStatus.Downloading
    await queue.put((message, node))
    node.total_task += 1
    logger.info(f"add_download_task: put msg {message.id} into queue (size now {queue.qsize()}), task {getattr(node, 'task_id_display', node.task_id)}")
    return True


async def save_msg_to_file(app, chat_id: Union[int, str], message: pyrogram.types.Message):
    """Write message text into file"""
    dirname = validate_title(
        message.chat.title if message.chat and message.chat.title else str(chat_id)
    )
    datetime_dir_name = message.date.strftime(app.date_format) if message.date else "0"
    file_save_path = app.get_file_save_path("msg", dirname, datetime_dir_name)
    file_name = os.path.join(
        file_save_path,
        f"{app.get_file_name(message.id, None, None)}.txt",
    )
    os.makedirs(os.path.dirname(file_name), exist_ok=True)
    if _is_exist(file_name):
        return DownloadStatus.SkipDownload, None
    with open(file_name, "w", encoding="utf-8") as f:
        f.write(message.text or "")
    return DownloadStatus.SuccessDownload, file_name


async def download_task(client: pyrogram.Client, message: pyrogram.types.Message, node: TaskNode):
    """Download and Forward media"""
    message_id = message.id if message else getattr(node, "source_message_id", 0)
    download_status, file_name, error_message = await download_media(
        client, message, app.media_types, app.file_formats, node
    )
    # Backfill source_chat_title from cache (populated during download_media)
    if not node.source_chat_title and getattr(node, 'source_chat_id', 0):
        from module.download_stat import get_chat_title as _gct
        cached = _gct(node.source_chat_id)
        if cached:
            node.source_chat_title = cached
    if app.enable_download_txt and message and message.text and not message.media:
        download_status, file_name = await save_msg_to_file(app, node.chat_id, message)
    if not node.bot:
        app.set_download_id(node, message_id, download_status)
    node.download_status[message_id] = download_status
    file_size = os.path.getsize(file_name) if file_name else 0
    # Record failed downloads to the failed list for webui display
    if download_status is DownloadStatus.FailedDownload:
        # Get task_id_display (format: MMDD-N)
        task_id_display = getattr(node, "task_id_display", "") or str(node.task_id)
        # Build source link from node or message
        source_link = ""
        if getattr(node, 'source_chat_id', 0) and getattr(node, 'source_message_id', 0):
            # For forwarded messages, use source channel link
            source_id = node.source_chat_id
            if str(source_id).startswith("-100"):
                link_id = str(source_id)[4:]
            else:
                link_id = str(source_id)
            source_link = f"https://t.me/c/{link_id}/{node.source_message_id}"
        elif message and message.chat:
            # For direct messages, use current message link
            chat_id_for_link = message.chat.id
            if hasattr(message.chat, 'username') and message.chat.username:
                source_link = f"https://t.me/{message.chat.username}/{message_id}"
            else:
                if str(chat_id_for_link).startswith("-100"):
                    link_id = str(chat_id_for_link)[4:]
                else:
                    link_id = str(chat_id_for_link)
                source_link = f"https://t.me/c/{link_id}/{message_id}"
        _add_failed_download(
            chat_id=node.chat_id,
            msg_id=message_id,
            task_id=task_id_display,
            file_name=file_name or "",
            error_message=error_message or "下载失败",
            total_size=file_size,
            source_link=source_link,
            from_user_id=getattr(node, "from_user_id", "") or "",
        )
        # Remove from active download list so it doesn't stay in WebUI forever
        from module.download_stat import delete_download_result_entry as _ddre
        _ddre(node.chat_id, message_id)
    elif download_status is DownloadStatus.SkipDownload:
        # Remove placeholder from active download list
        from module.download_stat import delete_download_result_entry as _ddre
        _ddre(node.chat_id, message_id)
    await upload_telegram_chat(
        client, node.upload_user if node.upload_user else client,
        app, node, message, download_status, file_name,
    )
    if not node.upload_telegram_chat_id and download_status is DownloadStatus.SuccessDownload:
        ui_file_name = file_name
        if app.hide_file_name:
            ui_file_name = f"****{os.path.splitext(file_name)[-1]}"
        if await app.upload_file(file_name, update_cloud_upload_stat, (node, message_id, ui_file_name)):
            node.upload_success_count += 1
    await report_bot_download_status(node.bot, node, download_status, file_size)
    # Send final status with full stats immediately for single downloads
    if node.bot and node.is_finish() and not node.is_stop_transmission:
        from module.pyrogram_extension import report_bot_status
        try:
            await report_bot_status(node.bot, node, immediate_reply=True)
        except Exception as e:
            logger.warning(f"Failed to send final bot status for task {node.task_id}: {e}")
        try:
            from module.task_store import complete_task as _ct
            _ct(node.task_id)
        except Exception as e:
            logger.warning(f"Failed to complete task {node.task_id}: {e}")


@record_download_status
async def download_media(
    client: pyrogram.client.Client,
    message: pyrogram.types.Message,
    media_types: List[str],
    file_formats: dict,
    node: TaskNode,
):
    """Download media from Telegram. Each file retried 3 times with 5s delay.
    Returns: (DownloadStatus, file_name, error_message)
    """
    file_name: str = ""
    ui_file_name: str = ""
    task_start_time: float = time.time()
    media_size = 0
    _media = None
    error_message = ""  # Track specific error reason
    message_id = message.id if message else 0
    # 心跳 key：与 update_download_status / worker watchdog 一致
    composite_key = f"{node.chat_id}_{message_id}" if message else ""
    # Skip the initial fetch_message — the pending consumer already called
    # get_messages seconds ago, so the file reference is fresh. The extra
    # get_messages call here was causing indefinite blocks when TG rate-limits
    # the same chat. If the file reference does expire during download, the
    # retry loop below will call fetch_message to refresh it.

    # Cache chat title from message object
    if message and message.chat:
        chat_title = getattr(message.chat, 'title', None) or getattr(message.chat, 'first_name', None)
        if chat_title:
            set_chat_title(message.chat.id, chat_title)
    try:
        for _type in media_types:
            _media = getattr(message, _type, None)
            if _media is None:
                continue
            file_name, temp_file_name, file_format = await _get_media_meta(
                node.chat_id, message, _media, _type
            )
            media_size = getattr(_media, "file_size", 0)
            ui_file_name = file_name
            if app.hide_file_name:
                ui_file_name = f"****{os.path.splitext(file_name)[-1]}"

            if _can_download(_type, file_formats, file_format):
                if _is_exist(file_name):
                    file_size = os.path.getsize(file_name)
                    if media_size > 0 and file_size >= media_size:
                        logger.info(
                            f"id={message_id} {ui_file_name} "
                            f"{_t('already download,download skipped')}."
                        )
                        return DownloadStatus.SkipDownload, None, ""
                    elif file_size > 0:
                        # 先重命名原文件为 .bak，下载成功后再删除备份
                        backup_path = file_name + ".bak"
                        os.replace(file_name, backup_path)
                        logger.info(
                            f"id={message_id} {ui_file_name} "
                            f"{_t('File exists but size mismatch')}: "
                            f"{file_size} != {media_size}, {_t('re-downloading')}."
                        )
            else:
                return DownloadStatus.SkipDownload, None, ""
            break
    except Exception as e:
        logger.error(
            f"Message[{message_id}]: "
            f"{_t('could not be downloaded due to following exception')}:\n[{e}].",
            exc_info=True,
        )
        return DownloadStatus.SkipDownload, None, ""
    if _media is None:
        logger.warning(f"Message[{message_id}]: no media found in message, skipping download")
        return DownloadStatus.SkipDownload, None, ""
    # Build source link from message for failed downloads
    source_link = ""
    if message and message.chat:
        chat_id_for_link = message.chat.id
        # For private chats (user bot), use username if available
        if hasattr(message.chat, 'username') and message.chat.username:
            source_link = f"https://t.me/{message.chat.username}/{message_id}"
        else:
            # For channels/supergroups, use c/ prefix
            # Remove -100 prefix for channels
            if str(chat_id_for_link).startswith("-100"):
                link_id = str(chat_id_for_link)[4:]
            else:
                link_id = str(chat_id_for_link)
            source_link = f"https://t.me/c/{link_id}/{message_id}"

    total_wait = 0
    # 9-23 重构（Jayinne 2小时下载被3秒抖动判死）：for→while，
    # retry 显式管理——stream ended early 断流走独立退避（不消耗
    # 3 次下载重试），其他异常照旧推进 retry。
    retry = -1
    while retry < 2:
        retry += 1
        # 断点续传（9-21 修复）：每次尝试前，若 pyrogram 断点文件存在且有数据，先续传。
        # pyrogram 实际写盘为 temp_file_name + ".temp"，检查必须带后缀。
        _pyrogram_temp = (temp_file_name + ".temp") if temp_file_name else None
        # 9-22 修复（0913-183 进度归零）：.temp 有数据但本轮未续传成功时，
        # 绝不能掉进 client.download_media —— handle_download 的
        # open("wb") 会把断点文件截断为 0（606MB→0 元凶）。
        _resume_attempted = False
        if _pyrogram_temp and os.path.exists(_pyrogram_temp) \
                and os.path.getsize(_pyrogram_temp) > 0 \
                and not (media_size > 0 and os.path.getsize(_pyrogram_temp) >= media_size):
            _resume_attempted = True
            _pre_size = os.path.getsize(_pyrogram_temp) if os.path.exists(_pyrogram_temp) else 0
            if _pre_size > 0:
                try:
                    # 无条件刷新消息引用：上一轮的 message 对象引用可能已过期
                    # （FILE_REFERENCE_EXPIRED 正是这么发生的），fetch 幂等且便宜
                    try:
                        _refreshed = await fetch_message(client, message)
                        if _refreshed is None:
                            logger.error(f"Message[{message_id}] {ui_file_name}: 消息已被删除，终止续传")
                            error_message = "消息不存在或已被删除"
                            break
                        message = _refreshed
                    except Exception as fetch_err:
                        logger.warning(f"Message[{message_id}] {ui_file_name}: fetch_message failed: {fetch_err}")
                    resumed = await _resume_download_from_temp(
                        client, message, temp_file_name, media_size,
                        node, ui_file_name, task_start_time,
                    )
                    if resumed:
                        _check_download_finish(media_size, temp_file_name, ui_file_name)
                        await asyncio.sleep(0.5)
                        _move_to_download_path(temp_file_name, file_name)
                        _client_conn_errors["count"] = 0
                        logger.info(f"Message[{message_id}] {ui_file_name}: 断点续传完成（pre-loop）")
                        return DownloadStatus.SuccessDownload, file_name, ""
                except pyrogram.errors.exceptions.bad_request_400.BadRequest:
                    # 续传后大小仍不符 → 保留 temp 继续重试循环
                    logger.warning(f"Message[{message_id}]: resume pre-loop size mismatch, will retry")
                    error_message = "续传后大小不符"
                except Exception as resume_err:
                    # 关键：绝不回落到 client.download_media —— 它 open("wb")
                    # 会把断点文件截断为 0，销毁全部进度（16:36 事故根因）。
                    # 保留 .temp，跳到下一轮 retry，用新引用继续续传。
                    logger.warning(
                        f"Message[{message_id}] {ui_file_name}: pre-loop resume failed: "
                        f"{type(resume_err).__name__}: {str(resume_err)[:100]}, "
                        f"retry with fresh reference (temp preserved)"
                    )
                    # 9-23 修复（判死审计批次1）：网络类异常与逻辑错误同权，
                    # 3×3s 对网络抖动基本必死。识别网络类异常走独立退避，
                    # 不消耗 3 次下载重试（与 stream ended early 同策略）。
                    _err_str = str(resume_err)
                    _is_network_err = (
                        isinstance(resume_err, (ConnectionError, TimeoutError, OSError))
                        or "timed out" in _err_str.lower()
                        or "timeout" in _err_str.lower()
                        or "connection" in _err_str.lower()
                        or "flood" in _err_str.lower()
                    )
                    if _is_network_err:
                        # 9-24 用户确认：网络类续传错误无限重试，永不判死
                        # （诉求3：保持任务持续，直到消息不存在类才失败）。
                        # 退避封顶 600s 防刷请求；30min 僵尸兜底会周期性
                        # requeue 让任务换 worker，不存在永久占坑。
                        _net_retry = getattr(node, "_resume_net_retries", 0) + 1
                        node._resume_net_retries = _net_retry
                        # FloodWait/FloodPremiumWait：按服务器要求 sleep，
                        # 不计任何计数（9-24 个案：13 秒 flood 攒 8 次被判死）
                        import re as _re
                        _fw_m = _re.search(
                            r"FLOOD_(?:PREMIUM_)?WAIT_(\d+).*?wait of (\d+) seconds?",
                            _err_str, _re.IGNORECASE,
                        )
                        if _fw_m:
                            _fw = int(_fw_m.group(1) or _fw_m.group(2))
                            _fw = min(_fw + 5, 3600)
                            logger.warning(
                                f"Message[{message_id}] {ui_file_name}: "
                                f"resume FloodWait {_fw}s — sleeping, no retry counted"
                            )
                            _unified_flood_wait["until"] = time.time() + _fw + 5
                            _unified_flood_wait["reason"] = (
                                f"续传 FloodWait (msg {message_id})"
                            )
                            await _heartbeat_sleep(_fw, composite_key)
                            retry -= 1
                            continue
                        _backoff = min(15 * (2 ** (_net_retry - 1)), 600)
                        logger.warning(
                            f"Message[{message_id}] {ui_file_name}: "
                            f"resume network error (retry {_net_retry}), "
                            f"backoff {_backoff}s (does NOT consume download retries)"
                        )
                        error_message = f"续传网络错误，退避{_backoff}秒"
                        # 10-24：分段 touch 心跳（zombie 30min 兜底以心跳为
                        # 唯一存活信号，长退避不 touch 会被误杀）
                        await _heartbeat_sleep(_backoff, composite_key)
                        retry -= 1  # while 循环：本轮不消耗下载重试
                        continue
                    error_message = f"续传失败: {str(resume_err)[:60]}"
                    await asyncio.sleep(RETRY_TIME_OUT)
                    continue
            elif _resume_attempted:
                # 续传前置检查通过但 _resume_download_from_temp 返回 False
                # （media 提取失败等）——同样绝不走 download_media，防止
                # open("wb") 截断 .temp。等下一轮重新提取引用再试。
                logger.warning(
                    f"Message[{message_id}] {ui_file_name}: "
                    f"resume skipped (no media in refreshed message), "
                    f"temp preserved, retrying"
                )
                error_message = "续传跳过：刷新消息中无媒体"
                # 9-23 判死审计批次1：与网络类异常同策略——单独计数防死循环，
                # 不空耗 3 次配额（每次 sleep 3s 后 retry 前进）
                _skip_retry = getattr(node, "_resume_skip_retries", 0) + 1
                node._resume_skip_retries = _skip_retry
                if _skip_retry > 6:
                    logger.error(
                        f"Message[{message_id}] {ui_file_name}: "
                        f"resume skipped x{_skip_retry}, giving up (temp preserved)"
                    )
                    error_message = "续传跳过超限（刷新消息中持续无媒体）"
                    break
                await asyncio.sleep(RETRY_TIME_OUT)
                retry -= 1  # 本轮不消耗下载重试
                continue
        if _resume_attempted and _pyrogram_temp and os.path.exists(_pyrogram_temp) \
                and os.path.getsize(_pyrogram_temp) > 0:
            # 走到这里说明本轮续传没成功也没 continue 掉——保险拦截：
            # .temp 仍有数据时永远不进入 client.download_media（截断风险）
            logger.warning(
                f"Message[{message_id}] {ui_file_name}: "
                f"skip download_media to protect .temp "
                f"({os.path.getsize(_pyrogram_temp)} bytes), retrying"
            )
            error_message = "保护断点，等待续传"
            # 9-23 判死审计批次1：与 resume skipped 同策略——独立计数，
            # 不空耗 3 次配额
            _prot_retry = getattr(node, "_protect_retries", 0) + 1
            node._protect_retries = _prot_retry
            if _prot_retry > 6:
                logger.error(
                    f"Message[{message_id}] {ui_file_name}: "
                    f"protect-block x{_prot_retry}, giving up (temp preserved)"
                )
                error_message = "保护断点拦截超限（续传持续未完成）"
                break
            await asyncio.sleep(RETRY_TIME_OUT)
            retry -= 1  # 本轮不消耗下载重试
            continue
        try:
            temp_download_path = await client.download_media(
                message, file_name=temp_file_name,
                progress=update_download_status,
                progress_args=(message_id, ui_file_name, task_start_time, node, client),
            )
            if temp_download_path and isinstance(temp_download_path, str):
                _check_download_finish(media_size, temp_download_path, ui_file_name)
                await asyncio.sleep(0.5)
                _move_to_download_path(temp_download_path, file_name)
                # 清除 .bak 备份（下载成功）
                bak_path = file_name + ".bak"
                if os.path.exists(bak_path):
                    try:
                        os.remove(bak_path)
                    except OSError:
                        pass
                _client_conn_errors["count"] = 0  # Reset on success
                return DownloadStatus.SuccessDownload, file_name, ""
            else:
                # download_media returned None or non-str — Pyrogram couldn't fetch
                # without raising. Log details and set error_message for user.
                reason = "下载返回为空" if temp_download_path is None else f"下载返回类型异常: {type(temp_download_path).__name__}"
                logger.warning(
                    f"Message[{message_id}] {ui_file_name}: "
                    f"client.download_media returned {repr(temp_download_path)}, "
                    f"retry {retry + 1}/3"
                )
                error_message = reason
                await asyncio.sleep(RETRY_TIME_OUT)
                message = await fetch_message(client, message)
                if message is None:
                    logger.error(f"Message[{message_id}] {ui_file_name}: fetch_message returned None, message may be deleted")
                    error_message = "消息不存在或已被删除"
                    break
                if _check_timeout(retry, message_id):
                    logger.error(
                        f"Message[{message_id}] {ui_file_name}: "
                        f"download_media returned None/empty after 3 retries."
                    )
                    if error_message:
                        error_message = f"{error_message}（重试3次后失败）"
        except pyrogram.errors.exceptions.bad_request_400.BadRequest:
            # 断点续传（9-21 修复）：保留 .temp，刷新消息引用后从断点续传
            logger.warning(
                f"Message[{message_id}]: {_t('file reference expired, refetching')}..."
            )
            error_message = "文件引用过期"
            _client_conn_errors["count"] += 1
            if await _maybe_reconnect_client():
                error_message = "文件引用过期（触发客户端重连）"
            await asyncio.sleep(RETRY_TIME_OUT)
            message = await fetch_message(client, message)
            if message is None:
                logger.error(f"Message[{message_id}] {ui_file_name}: fetch_message returned None (file ref expired), message may be deleted")
                error_message = "消息不存在或已被删除（文件引用过期）"
                break
            # 尝试从 pyrogram 断点文件（temp_file_name + ".temp"）续传
            if temp_file_name and os.path.exists(temp_file_name + ".temp"):
                try:
                    resumed = await _resume_download_from_temp(
                        client, message, temp_file_name, media_size,
                        node, ui_file_name, task_start_time,
                    )
                    if resumed:
                        _check_download_finish(media_size, temp_file_name, ui_file_name)
                        await asyncio.sleep(0.5)
                        _move_to_download_path(temp_file_name, file_name)
                        _client_conn_errors["count"] = 0
                        logger.info(f"Message[{message_id}] {ui_file_name}: 断点续传完成")
                        return DownloadStatus.SuccessDownload, file_name, ""
                except pyrogram.errors.exceptions.bad_request_400.BadRequest:
                    # 续传后大小仍不符 → 下一轮 retry；temp 已保留
                    error_message = "文件引用过期（续传后大小仍不符）"
                    continue
                except Exception as resume_err:
                    logger.warning(
                        f"Message[{message_id}] {ui_file_name}: resume failed: "
                        f"{type(resume_err).__name__}: {str(resume_err)[:100]}, "
                        f"retry with fresh reference (temp preserved)"
                    )
                    error_message = f"续传失败: {str(resume_err)[:60]}"
                    # 不删除 temp，不回落到 download_media（会截断 .temp）
                    await asyncio.sleep(RETRY_TIME_OUT)
            if _check_timeout(retry, message_id):
                logger.error(
                    f"Message[{message_id}]: {_t('file reference expired for 3 retries, download skipped.')}"
                )
                error_message = "文件引用过期（重试3次后失败）"
        except (pyrogram.errors.exceptions.flood_420.FloodWait,
                pyrogram.errors.FloodPremiumWait) as wait_err:
            # FLOOD_PREMIUM_WAIT_X 与 FloodWait 是兄弟类（都继承 Flood），
            # 必须一并捕获，否则 premium 限速直接穿透到 except Exception
            # 把任务判死（9-22 修复）。两者都有 .value 等待秒数。
            # 注意：不删除 temp——断点文件是续传资产
            # 累计 FloodWait 超过600 秒则不再等待
            total_wait += wait_err.value
            if total_wait > 600:
                logger.error(
                    f"Message[{message_id}]: {_t('FloodWait total timeout exceeded, download skipped.')}"
                )
                error_message = f"频率限制总超时，累计等待{total_wait}秒"
                break
            # Set unified cooldown so edit_message and pending consumer pause too
            _unified_flood_wait["until"] = time.time() + wait_err.value + 5
            _unified_flood_wait["reason"] = f"download_media FloodWait {wait_err.value}s (msg {message_id})"
            # First FloodWait for this file: notify user so they know progress is paused
            if total_wait == wait_err.value and node and node.bot and getattr(node, "from_user_id", ""):
                try:
                    notify_text = (
                        "⏳ 下载遇到 TG 限速\n"
                        f"任务: {getattr(node, 'task_id_display', str(node.task_id))}\n"
                        f"文件: {ui_file_name}\n"
                        f"需等待 {wait_err.value} 秒后自动重试"
                    )
                    await node.bot.send_message(int(node.from_user_id), notify_text)
                except Exception:
                    pass
            await _heartbeat_sleep(wait_err.value, composite_key)
            logger.info("Message[{}]: FlowWait {}s, waiting (total={}s)", message_id, wait_err.value, total_wait)
            error_message = f"频率限制，等待{wait_err.value}秒"
            _check_timeout(retry, message_id)
            # Notify user that download has resumed after FloodWait
            if node and node.bot and getattr(node, "from_user_id", ""):
                try:
                    resume_text = (
                        "✅ 限速恢复，继续下载\n"
                        f"任务: {getattr(node, 'task_id_display', str(node.task_id))}\n"
                        f"文件: {ui_file_name}"
                    )
                    await node.bot.send_message(int(node.from_user_id), resume_text)
                except Exception:
                    pass
        except TypeError:
            _cleanup_temp_file(temp_file_name)
            logger.warning(
                f"{_t('Timeout Error occurred when downloading Message')}[{message_id}], "
                f"{_t('retrying after')} {RETRY_TIME_OUT} {_t('seconds')}"
            )
            error_message = "下载超时"
            await asyncio.sleep(RETRY_TIME_OUT)
            if _check_timeout(retry, message_id):
                logger.error(
                    f"Message[{message_id}]: {_t('Timing out after 3 reties, download skipped.')}"
                )
                error_message = "下载超时（重试3次后失败）"
        except TimeoutError as e:
            # TG 静默限速：连接超时，没有显式 FloodWait 错误码
            # 注意：TimeoutError 是 OSError 子类，必须放在 except OSError 之前
            _cleanup_temp_file(temp_file_name)
            # 递增退避：第1次60s，第2次120s，第3次300s
            backoff = [60, 120, 300][min(retry, 2)]
            _unified_flood_wait["until"] = time.time() + backoff + 5
            _unified_flood_wait["reason"] = f"连接超时疑似限速 (msg {message_id})"
            _client_conn_errors["count"] += 1
            if await _maybe_reconnect_client():
                backoff = 5  # Short backoff after reconnect
            # 第一次超时就通知用户
            if retry == 0 and node and node.bot and getattr(node, "from_user_id", ""):
                try:
                    notify_text = (
                        "⏸️ TG 连接超时，疑似限速\n"
                        f"任务: {getattr(node, 'task_id_display', str(node.task_id))}\n"
                        f"文件: {ui_file_name}\n"
                        f"暂停 {backoff} 秒后自动重试\n"
                        f"原因: Request timed out (非FloodWait)"
                    )
                    await node.bot.send_message(int(node.from_user_id), notify_text)
                except Exception:
                    pass
            await _heartbeat_sleep(backoff, composite_key)
            # 刷新消息引用（可能已过期），用 try-except 防止二次超时
            try:
                _refreshed = await fetch_message(client, message)
                if _refreshed is None:
                    logger.error(f"Message[{message_id}] {ui_file_name}: fetch_message returned None after timeout, message may be deleted")
                    error_message = "消息不存在或已被删除（超时刷新）"
                    break
                message = _refreshed
            except Exception as fetch_err:
                logger.warning(f"Message[{message_id}]: fetch_message 也超时: {fetch_err}")
            error_message = f"连接超时疑似限速（等待{backoff}秒后重试）"
        except OSError as e:
            # 连接级错误（网络断连、代理断开等）
            # TimeoutError 已被上面的 handler 拦截，这里处理非超时类连接错误
            # 但如果异常信息包含 timeout 关键字，也按限速处理（防御性）
            _cleanup_temp_file(temp_file_name)
            err_str = str(e).lower()
            if "timed out" in err_str or "timeout" in err_str:
                # 看起来像超时，用长退避 + 设 cooldown
                backoff = [60, 120, 300][min(retry, 2)]
                _unified_flood_wait["until"] = time.time() + backoff + 5
                _unified_flood_wait["reason"] = f"连接超时疑似限速 (msg {message_id})"
            else:
                # 普通连接错误，指数退避：10s, 60s, 300s
                # 9-23 判死审计批次2：上限从 40s 提到 300s——代理故障恢复
                # 常需数分钟，40s 上限对连续故障基本必死。
                # 9-24 watchdog 降级后：退避期间任务挂着等即可，
                # 无 watchdog cancel 兜底（僵尸兜底 30min 才触发）
                backoff = [10, 60, 300][min(retry, 2)]
            _client_conn_errors["count"] += 1
            if await _maybe_reconnect_client():
                backoff = 5  # Short backoff after reconnect
            logger.warning(
                f"Message[{message_id}] {ui_file_name}: connection error ({type(e).__name__}), "
                f"retry {retry + 1}/3 after {backoff}s backoff"
            )
            error_message = f"连接错误: {str(e)[:80]}"
            await _heartbeat_sleep(backoff, composite_key)
            message = await fetch_message(client, message)
            if message is None:
                logger.error(f"Message[{message_id}] {ui_file_name}: fetch_message returned None after connection error")
                error_message = "连接错误后消息不可用"
                break
            if _check_timeout(retry, message_id):
                logger.error(
                    f"Message[{message_id}] {ui_file_name}: connection failed after 3 retries"
                )
                error_message = f"连接错误（重试3次后失败）"
        except Exception as e:
            _cleanup_temp_file(temp_file_name)
            error_str = str(e)
            # "This message doesn't contain any downloadable media" happens when
            # the file reference is stale. Refresh the message and retry instead
            # of breaking immediately.
            if "doesn't contain any downloadable media" in error_str:
                logger.warning(
                    f"Message[{message_id}] {ui_file_name}: stale file reference "
                    f"(no downloadable media), refreshing message (retry {retry + 1}/3)"
                )
                error_message = "文件引用过期，正在刷新消息"
                await asyncio.sleep(RETRY_TIME_OUT)
                message = await fetch_message(client, message)
                if message is None:
                    logger.error(f"Message[{message_id}] {ui_file_name}: fetch_message returned None (stale file ref)")
                    error_message = "文件引用过期且消息不可用"
                    break
                if _check_timeout(retry, message_id):
                    logger.error(
                        f"Message[{message_id}] {ui_file_name}: "
                        f"still no downloadable media after 3 retries with message refresh"
                    )
                    error_message = "文件引用过期（刷新消息后重试3次仍失败）"
                continue
            logger.error(
                f"Message[{message_id}]: "
                f"{_t('could not be downloaded due to following exception')}:\n[{e}].",
                exc_info=True,
            )
            # 9-23 判死审计批次2：未知瞬时异常不再一次判死，先重试 1 次。
            # 计数器与重试配额双重防死循环：retry 循环本身最多 3 轮，
            # 且每轮重试消耗 1 次配额，最多多 1 次机会。
            _unknown_retries = getattr(node, "_unknown_err_retries", 0) + 1
            node._unknown_err_retries = _unknown_retries
            if _unknown_retries <= 1 and retry < 2:
                logger.warning(
                    f"Message[{message_id}] {ui_file_name}: "
                    f"unknown exception, retrying once before giving up "
                    f"(temp preserved, {_unknown_retries}/1)"
                )
                error_message = f"下载异常（重试{_unknown_retries}/1）: {error_str[:80]}"
                await asyncio.sleep(RETRY_TIME_OUT)
                try:
                    _refreshed = await fetch_message(client, message)
                    if _refreshed is None:
                        logger.error(f"Message[{message_id}] {ui_file_name}: fetch_message returned None (unknown exception), message may be deleted")
                        error_message = "消息不存在或已被删除"
                        break
                    message = _refreshed
                except Exception:
                    pass  # 刷新失败不影响重试本身
                continue
            error_message = f"下载异常: {error_str[:100]}"
            break
    # 修复：失败前检查文件是否已落盘
    # 场景1: pyrogram 已将文件写入 temp 但在返回前抛了异常
    if temp_file_name and os.path.exists(temp_file_name):
        temp_size = os.path.getsize(temp_file_name)
        if media_size > 0 and temp_size >= media_size:
            try:
                _move_to_download_path(temp_file_name, file_name)
                logger.info(f"Message[{message_id}] {ui_file_name}: 下载实际已完成(temp {temp_size}字节)")
                return DownloadStatus.SkipDownload, file_name, ""
            except Exception as e:
                logger.warning(f"Message[{message_id}]: 移动已完成文件失败: {e}")
    _cleanup_temp_file(temp_file_name)
    # 场景2: 目标文件已存在（可能被并发任务或之前的成功下载写入）
    if file_name and _is_exist(file_name):
        file_size = os.path.getsize(file_name)
        if media_size > 0 and file_size >= media_size:
            logger.info(f"Message[{message_id}] {ui_file_name}: 文件已存在({file_size}字节)，标记为跳过")
            return DownloadStatus.SkipDownload, None, ""
    # Log the specific failure reason before returning
    final_reason = error_message or "下载失败（未知原因）"
    logger.warning(f"Message[{message_id}] {ui_file_name}: download failed after 3 retries, reason: {final_reason}")
    return DownloadStatus.FailedDownload, None, final_reason


def _load_config():
    """Load config"""
    app.load_config()


def _check_config() -> bool:
    """Check config"""
    print_meta(logger)
    try:
        _load_config()

        logger.add(
            os.path.join(app.log_file_path, "tdl.log"),
            rotation="10 MB",
            retention="30 days",
            level=app.log_level,
        )

        logger.add(
            os.path.join(app.log_file_path, "download.log"),
            rotation="10 MB",
            retention="30 days",
            level=app.log_level,
            format="{time:YYYY-MM-DD HH:mm:ss.SSS} | {level:<8} | {name}:{function}:{line} - {message}",
        )

        load_downloads()
    except Exception as e:
        logger.exception(f"load config error: {e}")
        return False
    return True


async def worker(client: pyrogram.client.Client):
    """Work for download task

    9-24 watchdog 降级版：download_task 在独立 Task 中执行，worker 每 30s
    检查 _task_heartbeat。静默限速(S1)/断流退避(S2)造成的长时间无进度
    只记告警日志（5min 限频），不 cancel——保持任务持续挂起下载。
    仅当 30 分钟(_ZOMBIE_TIMEOUT) 无任何进度时才认定协程僵尸挂死
    （无异常抛出的真死 TCP），cancel 后走重连+requeue 续传。
    """
    from module.download_stat import (
        _TASK_HEARTBEAT_TIMEOUT, get_task_heartbeat_age, clear_task_heartbeat,
    )
    global _live_workers
    with _worker_pool_lock:
        _live_workers += 1
    try:
        while app.is_running:
            global _active_downloads
            # 11-10：本迭代是否真正取到任务。哨兵(None)/异常退出不得动并发计数——
            # 此前 try 包住了 queue.get()，finally 无条件 -1：每放一个缩容哨兵
            # 就白扣 1，计数变负后 bot.py 并发护栏（active+in_queue+consuming
            # >= max 才拦）永远放行，待下载任务被无限塞进队列（占位卡堆积）。
            _counted = False
            try:
                logger.info(f"Worker waiting for queue item...")
                item = await queue.get()
                # 动态缩容：哨兵 None 唤醒 → 若自己是多余的 worker 则退出
                if item is None:
                    with _worker_pool_lock:
                        target = max(1, getattr(app, "max_download_task", 2))
                        if _worker_exit_signal and _live_workers > target:
                            # 11-10：计数 -1 统一由函数末尾 finally 执行，此处不再手减
                            logger.info("Worker exiting (pool scale-down)")
                            return
                        # 非多余 worker：忽略哨兵，继续工作
                    continue
                message = item[0]
                node: TaskNode = item[1]
                _active_downloads += 1  # 并发计数 +1
                _counted = True
                logger.info(f"Worker picked up message {message.id} from chat {node.chat_id} for task {node.task_id_display} (active={_active_downloads})")
                _requeued = False  # 保留变量供 requeue 分支标记（不再影响计数，见 finally）
                # Mark task as actively downloading (no longer pending/in-queue)
                if node.task_id:
                    from module.bot import _bot
                    _bot._in_queue.discard(node.task_id)
                    update_download_state(node.task_id, "downloading")
                if node.is_stop_transmission:
                    continue

                target_client = node.client if node.client else client
                composite_key = f"{node.chat_id}_{message.id}"
                # 10-24 修复：pickup 即 seed 心跳。旧逻辑心跳只由进度回调
                # 设置——挂在启动阶段的任务（requeue 后无任何回调）心跳
                # 永远不存在，watchdog `age<0: continue` 形成永久盲区
                # （1012-198 挂死 57 分钟零告警）。seed 后 age 从 0 计，
                # 启动挂死 30min 也会被 zombie 兜底抓住。
                try:
                    touch_task_heartbeat(composite_key)
                except Exception:
                    pass

                # 用 Task 包裹 download_task，配合心跳 watchdog（9-24 降级版）
                dl_task = asyncio.create_task(
                    download_task(target_client, message, node)
                )
                dl_task_start = time.time()
                # 9-24 watchdog 重构（方案 v1，用户批准）：
                # 静默限速(S1)与死TCP在应用层都表现为"无心跳"，原 300s cancel
                # 是持续误杀——S1 场景任务本该挂着等。降级为两层：
                #   1) 300s 无心跳 → 只记告警（5min 限频），绝不 cancel
                #   2) 30min 无心跳且无退避标记 → 僵尸兜底 cancel（唯一覆盖
                #      "socket 挂死且不抛异常"的残余场景；正常死 TCP 会先被
                #      pyrogram TCP.TIMEOUT=900s 抛异常走异常分支）
                _ZOMBIE_TIMEOUT = 1800  # 30min：僵尸协程兜底（远超 TCP.TIMEOUT 900s）
                _last_warn = 0.0
                watchdog_triggered = False
                try:
                    while not dl_task.done():
                        done, _ = await asyncio.wait({dl_task}, timeout=30)
                        if dl_task in done:
                            break
                        age = get_task_heartbeat_age(composite_key)
                        # pickup 已 seed 心跳，age 恒 >= 0；无 -1 分支
                        if age > _TASK_HEARTBEAT_TIMEOUT:
                            now = time.time()
                            # 告警限频 5 分钟一条，S1 静默限速期间持续可见
                            if now - _last_warn >= 300:
                                logger.warning(
                                    f"Worker: task {node.task_id_display} (msg {message.id}) "
                                    f"no progress for {int(age)}s — likely silent throttle "
                                    f"(S1), keep waiting (no cancel)"
                                )
                                _last_warn = now
                            # 30min 僵尸兜底：超过即认定协程挂死（无异常抛出的真死）
                            if age > _ZOMBIE_TIMEOUT:
                                logger.error(
                                    f"Worker: task {node.task_id_display} (msg {message.id}) "
                                    f"no progress for {int(age)}s (>{_ZOMBIE_TIMEOUT}s zombie "
                                    f"threshold), cancelling — coroutine hung with no exception"
                                )
                                dl_task.cancel()
                                watchdog_triggered = True
                                break
                    # 等待 dl_task 完成（正常结束或 cancel）
                    await dl_task
                    # 正常完成 → 清理重试计数
                    _watchdog_retry_count.pop(node.task_id, None)
                except asyncio.CancelledError:
                    # dl_task 被 cancel 时 await 会抛 CancelledError
                    if watchdog_triggered:
                        logger.warning(
                            f"Worker: task {node.task_id_display} cancelled by zombie watchdog"
                        )
                        # 僵尸判定 = 协程挂死（大概率死 TCP），递增错误计数
                        _client_conn_errors["count"] += 3
                        # 同步等待重连结果（不是 fire-and-forget）
                        # 9-23 修复：重连进行中时 bounded-wait 等结果，
                        # 不再立即 False 判死（0916-29 误判根因）
                        reconnect_ok = await _maybe_reconnect_client(force=True)
                        if not reconnect_ok:
                            reconnect_ok = await _wait_for_reconnect_result(timeout=45)
                        retry_count = _watchdog_retry_count.get(node.task_id, 0)
                        if reconnect_ok and retry_count < _MAX_WATCHDOG_RETRIES:
                            # 重连成功 + 还有重试次数 → 重新入队
                            _watchdog_retry_count[node.task_id] = retry_count + 1
                            logger.info(
                                f"Worker: requeue task {node.task_id_display} "
                                f"(retry {retry_count + 1}/{_MAX_WATCHDOG_RETRIES}) after zombie cancel + reconnect"
                            )
                            await _reset_task_for_retry(node, message)
                            clear_task_heartbeat(composite_key)
                            node.total_task = 1
                            node.is_running = True
                            await queue.put((message, node))
                            _requeued = True
                            continue
                        else:
                            # 重连失败或重试次数用完 → 移到失败列表
                            if not reconnect_ok:
                                err_msg = "任务僵死被watchdog取消（重连失败）"
                            else:
                                err_msg = f"任务僵死被watchdog取消（重试{_MAX_WATCHDOG_RETRIES}次后仍失败）"
                            logger.warning(
                                f"Worker: moving task {node.task_id_display} to failed: {err_msg}"
                            )
                            _move_task_to_failed(node, message, err_msg)
                    else:
                        if not dl_task.done():
                            dl_task.cancel()
                        raise
                finally:
                    clear_task_heartbeat(composite_key)
            except Exception as e:
                logger.exception(f"Worker exception for task {getattr(node, 'task_id_display', '?')}: {e}")
                # 9-24 扩展网络识别：Connection lost(OSError)/TimeoutError/
                # CancelledError(get_messages 超时被 wait_for 取消)/Client
                # 未启动——全是断网期恢复路径外逃的典型。此前只认两个字符串，
                # TimeoutError/OSError 直接漏到判死（0916-1122/1123 根因）
                error_str = str(e)
                _worker_is_net = (
                    "Client has not been started" in error_str
                    or "ConnectionError" in error_str
                    or isinstance(e, (ConnectionError, TimeoutError, OSError))
                    or "Connection lost" in error_str
                    or "timed out" in error_str.lower()
                    or "timeout" in error_str.lower()
                    or isinstance(e, asyncio.CancelledError)
                )
                if _worker_is_net:
                    _client_conn_errors["count"] += 3
                    reconnect_ok = await _maybe_reconnect_client(force=True)
                    # 9-24 用户确认：网络类 Worker 异常不设重试预算——
                    # 重连成功即 requeue（断点 .temp 保留），失败则 sleep
                    # 后原地重入队，永不判死（对齐"网络类只退避不预算"）
                    if reconnect_ok:
                        _watchdog_retry_count.pop(node.task_id, None)
                        logger.info(
                            f"Worker: requeue task {node.task_id_display} "
                            f"after network exception + reconnect"
                        )
                        await _reset_task_for_retry(node, message)
                        clear_task_heartbeat(f"{node.chat_id}_{message.id}" if message else "")
                        node.total_task = 1
                        node.is_running = True
                        if message:
                            await queue.put((message, node))
                        _requeued = True
                        continue
                    # 重连失败：退避后原地重试（任务不离开 worker，不判死）
                    logger.warning(
                        f"Worker: reconnect failed for {node.task_id_display}, "
                        f"backoff 60s then requeue (temp preserved, NOT failing)"
                    )
                    await _reset_task_for_retry(node, message)
                    clear_task_heartbeat(f"{node.chat_id}_{message.id}" if message else "")
                    node.total_task = 1
                    node.is_running = True
                    await asyncio.sleep(60)
                    if message:
                        await queue.put((message, node))
                    _requeued = True
                    continue
                # 非网络异常（真逻辑错误）→ 判死进失败列表
                _move_task_to_failed(node, message, f"Worker异常: {error_str[:80]}")
            finally:
                # 并发计数 -1。9-23 批次3：requeue 分支也必须 -1。
                # 旧逻辑"_requeued 不减，新 worker 会 +1"是错的——同一个
                # worker 会立刻 queue.get() 捡回同一任务再 +1，一个任务
                # 占 2 个计数（22:53 事故 active=4 > max=3 的铁证），
                # watchdog 每循环一轮泄漏 +1，最终守卫被泄漏值误拦。
                # 任务在队列中的占用由守卫公式的 in_queue 项计入。
                if _counted:  # 11-10：仅真实取到任务的迭代才归还计数
                    _active_downloads -= 1
    finally:
        with _worker_pool_lock:
            _live_workers -= 1


async def download_chat_task(client: pyrogram.Client, chat_download_config: ChatDownloadConfig, node: TaskNode):
    """Download all task"""
    messages_iter = get_chat_history_v2(
        client, node.chat_id, limit=node.limit,
        max_id=node.end_offset_id, offset_id=chat_download_config.last_read_message_id, reverse=True,
    )
    chat_download_config.node = node
    if chat_download_config.ids_to_retry:
        logger.info(f"{_t('Downloading files failed during last run')}...")
        try:
            skipped_messages: list = await asyncio.wait_for(
                client.get_messages(
                    chat_id=node.chat_id, message_ids=chat_download_config.ids_to_retry
                ),
                timeout=120,  # 批量获取加 120s 超时，防止半死 TCP 上 hang 15分钟
            )
        except asyncio.TimeoutError:
            logger.error(
                f"download_chat_task: get_messages timeout (120s) for {len(chat_download_config.ids_to_retry)} "
                f"retry messages in chat {node.chat_id}, skipping retry this run"
            )
            skipped_messages = []
        for message in skipped_messages:
            await add_download_task(message, node)
    async for message in messages_iter:
        # 让出控制权，避免阻塞 handler
        await asyncio.sleep(0)
        
        # Cache chat title from message
        if message and message.chat:
            chat_title = getattr(message.chat, 'title', None) or getattr(message.chat, 'first_name', None)
            if chat_title:
                set_chat_title(message.chat.id, chat_title)
        meta_data = MetaData()
        caption = message.caption
        if caption:
            caption = validate_title(caption)
            app.set_caption_name(node.chat_id, message.media_group_id, caption)
        else:
            caption = app.get_caption_name(node.chat_id, message.media_group_id)
        set_meta_data(meta_data, message, caption)
        if app.need_skip_message(chat_download_config, message.id):
            continue
        if app.exec_filter(chat_download_config, meta_data):
            if message.media:  # Only add to download queue if message has media
                await add_download_task(message, node)
        else:
            node.download_status[message.id] = DownloadStatus.SkipDownload
            if message.media_group_id:
                await upload_telegram_chat(client, node.upload_user, app, node, message, DownloadStatus.SkipDownload)
        # Update task progress for crash recovery
        update_task_progress(node.task_id, message.id)
        # 降低 last_read_message_id 更新频率：每 200 条消息持久化一次
        # 这样崩溃时最多重复扫描 200 条，而不是每条都更新
        chat_download_config.last_read_message_id = max(
            chat_download_config.last_read_message_id, message.id
        )
        if message.id % 200 == 0:
            app.update_config(immediate=True)
    # 扫描结束后保存最终位置，确保重启时从正确位置继续
    chat_download_config.need_check = True
    chat_download_config.total_task = node.total_task
    node.is_running = True
    app.update_config(immediate=True)


async def download_all_chat(client: pyrogram.Client):
    """Download All chat"""
    for key, value in app.chat_download_config.items():
        value.node = TaskNode(chat_id=key)
        try:
            await download_chat_task(client, value, value.node)
        except Exception as e:
            logger.warning(f"Download {key} error: {e}")
        finally:
            value.need_check = True


async def run_until_all_task_finish():
    """Normal download"""
    while True:
        finish = all(value.need_check and value.total_task == value.finish_task for _, value in app.chat_download_config.items())
        if (not app.bot_token and finish) or app.restart_program:
            break
        await asyncio.sleep(1)


def _exec_loop():
    """Exec loop"""
    app.loop.run_until_complete(run_until_all_task_finish())


async def start_server(client: pyrogram.Client):
    """Start the server"""
    _main_client_ref["client"] = client
    await client.start()


async def _reconnect_client():
    """Force-reconnect the main Pyrogram client to recover from half-dead TCP sessions.

    Mirrors the manual fix of toggling the v2rayA node: client.stop() kills
    the stale TCP connection, client.start() builds a fresh one using the
    existing session file (no re-auth needed).

    所有操作都加 asyncio.wait_for 超时，防止 stop()/start() 在半死 TCP 上 hang
    15分钟（TCP.TIMEOUT=900s）导致 _client_reconnecting["active"] 永久锁死。

    SQLite 锁处理：stop() 超时后 Pyrogram 的 session DB 可能持有 EXCLUSIVE 锁
    未释放，导致 start() 报 "database is locked"。需要在 stop 超时后手动
    清理 SQLite journal 文件 + 重置 Pyrogram 内部 session 引用。
    """
    client = _main_client_ref["client"]
    if client is None:
        logger.error("Cannot reconnect: no client reference")
        return False

    _client_reconnecting["active"] = True
    try:
        # stop() 加 30s 硬超时（9-23 批次3）：不再 await wait_for(client.stop())——
        # Pyrogram stop() 内部同步阻塞时会卡住 event loop，wait_for 的超时回调
        # 不触发，worker 协程静默冻死（23:00 事故：3 worker 全冻结在 stop()）。
        # 改为 create_task + Event 监听：超时后放弃等待，直接返回 False，
        # 让 watchdog 走"重连失败→任务进失败列表"路径，worker 继续活着。
        # 绝不在 stop() 未确认完成时执行 start()——迟到的 stop() 完成时会
        # 把 start() 建立的新连接杀掉（memory: stop() 等所有进行中操作结束）。
        logger.warning("Client auto-reconnect: stop()...")
        stop_done = asyncio.Event()
        stop_task = asyncio.create_task(client.stop())

        def _stop_finished(_t=None):
            stop_done.set()

        stop_task.add_done_callback(_stop_finished)
        try:
            await asyncio.wait_for(stop_done.wait(), timeout=30)
            # stop() 在 30s 内正常结束（可能含异常，在 task 里捕获）
            try:
                stop_task.result()
            except Exception as e:
                logger.warning(f"client.stop() during reconnect failed (continuing): {e}")
                client.is_connected = False
                _force_release_session_lock(client)
        except asyncio.TimeoutError:
            logger.error(
                "client.stop() not finished within 30s (hard timeout) — "
                "abandoning reconnect, returning False (workers stay alive)"
            )
            # 不 cancel stop_task（Pyrogram 会吞 CancelledError，cancel 不掉还
            # 会污染日志）。让它留在后台，is_connected 强制置 False。
            client.is_connected = False
            _force_release_session_lock(client)
            return False  # 关键：不执行 start()，避免迟到 stop() 杀新连接
        except Exception as e:
            # Event.wait 被取消等意外情况——同样放弃，不碰 start()
            logger.error(f"reconnect stop-phase interrupted: {e}, abandoning")
            client.is_connected = False
            _force_release_session_lock(client)
            return False

        # start() 加 30s 超时 — 防止 start() 在未清理干净的 session 上 hang
        # 9-23 批次3：start() 同样用 Event 硬超时（与 stop() 同款防护）
        logger.warning("Client auto-reconnect: start()...")
        start_done = asyncio.Event()
        start_task = asyncio.create_task(client.start())

        def _start_finished(_t=None):
            start_done.set()

        start_task.add_done_callback(_start_finished)
        try:
            await asyncio.wait_for(start_done.wait(), timeout=30)
            try:
                start_task.result()
            except asyncio.TimeoutError:
                raise
            except Exception as e:
                error_str = str(e)
                if "database is locked" in error_str:
                    # 二次锁清理后重试一次
                    logger.warning("client.start() failed with database is locked, forcing release and retrying...")
                    _force_release_session_lock(client)
                    retry_done = asyncio.Event()
                    retry_task = asyncio.create_task(client.start())
                    retry_task.add_done_callback(lambda _t: retry_done.set())
                    try:
                        await asyncio.wait_for(retry_done.wait(), timeout=30)
                        retry_task.result()
                        logger.success("Client reconnected successfully on retry — fresh TCP session established")
                        _client_conn_errors["count"] = 0
                        return True
                    except Exception as e2:
                        logger.error(f"client.start() retry also failed: {e2}")
                        return False
                logger.error(f"client.start() during reconnect failed: {e}")
                return False
            logger.success("Client reconnected successfully — fresh TCP session established")
            _client_conn_errors["count"] = 0
            return True
        except asyncio.TimeoutError:
            logger.error(
                "client.start() not finished within 30s (hard timeout) — "
                "abandoning reconnect, returning False"
            )
            return False
    finally:
        _client_reconnecting["active"] = False


def _force_release_session_lock(client):
    """强制释放 Pyrogram session SQLite 锁。

    stop() 超时被 cancel 时，Pyrogram 内部的 SQLite transaction 不会被回滚，
    EXCLUSIVE 锁残留在 SQLite 连接上。清理方法：
    1. 关闭 storage 的 SQLite 连接（client.storage.conn）
    2. 关闭 MTProto session 的 TCP 连接（client.session）
    3. 删除 -journal 文件（SQLite WAL/journal 残留）
    4. 重置 client 内部状态，强制 start() 重新打开 DB
    """
    import os
    try:
        # 1. 关闭 storage 的 SQLite 连接 — 这才是持有锁的对象
        storage = getattr(client, "storage", None)
        if storage and getattr(storage, "conn", None):
            try:
                storage.conn.close()
                logger.info("Closed storage SQLite connection")
            except Exception:
                pass
            storage.conn = None
        # 2. 关闭 MTProto session 的 TCP 连接
        session = getattr(client, "session", None)
        if session:
            try:
                # Session.stop() 会关 connection，但可能 hang，用 disconnect
                conn = getattr(session, "connection", None)
                if conn:
                    try:
                        conn.close()
                    except Exception:
                        pass
            except Exception:
                pass
            client.session = None
        # 3. 删除 journal 文件
        session_path = os.path.join(app.session_file_path, "media_downloader.session")
        for suffix in ["-journal", "-wal", "-shm"]:
            f = session_path + suffix
            if os.path.exists(f):
                os.remove(f)
                logger.info(f"Removed stale SQLite file: {f}")
        # 4. 重置 client 内部状态
        client.is_initialized = False
        client.is_connected = False
        logger.info("Reset client session/storage/flags for clean restart")
    except Exception as e:
        logger.warning(f"Failed to release session lock: {e}")


async def _wait_for_reconnect_result(timeout: float = 45.0) -> bool:
    """Bounded-wait for an in-flight reconnect to finish and report its result.

    9-23 fix (0916-29 误判): two tasks watchdog-cancelled in the same second —
    the first starts the reconnect, the second gets "already in progress,
    skipping" → immediate False → task moved to failed while the reconnect
    actually SUCCEEDED 260ms later. Returning False immediately permanently
    discards recoverable tasks. This helper polls the in-flight reconnect
    (and client connection state) for up to `timeout` seconds before giving up.
    """
    deadline = time.time() + timeout
    while time.time() < deadline:
        if not _client_reconnecting["active"]:
            # In-flight reconnect finished — report actual connection state
            client = _main_client_ref.get("client")
            if client and getattr(client, "is_connected", False):
                return True
            # Reconnect finished but client still down — one more attempt
            return await _maybe_reconnect_client(force=True)
        await asyncio.sleep(2)
    # Timeout waiting — final state check
    client = _main_client_ref.get("client")
    return bool(client and getattr(client, "is_connected", False))


async def _maybe_reconnect_client(force=False):
    """Check if consecutive connection errors warrant a client reconnect.

    Returns True if client is currently connected (either was already connected,
    or reconnect succeeded). Returns False if reconnect failed or was skipped.

    Args:
        force: If True, skip cooldown check (used by watchdog cancel which
               has already determined the connection is dead).
    """
    if _client_conn_errors["count"] < _CLIENT_RECONNECT_THRESHOLD and not force:
        # Below threshold and not forced — assume client is fine
        return True

    if _client_reconnecting["active"]:
        logger.debug("Reconnect already in progress, skipping")
        # Another reconnect is in progress — wait for it to finish, then check result
        # Can't wait here (would block), so return False to be safe
        # Caller will move task to failed, which is correct — task can be retried later
        return False
    now = time.time()
    if not force and now - _client_last_reconnect["time"] < _CLIENT_RECONNECT_COOLDOWN:
        logger.debug(
            f"Reconnect cooldown active ({int(_CLIENT_RECONNECT_COOLDOWN - (now - _client_last_reconnect['time']))}s remaining), skipping"
        )
        # In cooldown — don't reconnect, but check if client is still connected
        client = _main_client_ref.get("client")
        if client and getattr(client, "is_connected", False):
            return True
        return False

    logger.warning(
        f"Client connection errors reached {_client_conn_errors['count']} "
        f"(threshold {_CLIENT_RECONNECT_THRESHOLD}) — triggering auto-reconnect"
    )
    _client_last_reconnect["time"] = now
    success = await _reconnect_client()
    if not success:
        # Reconnect failed — retry sooner (60s instead of full cooldown)
        _client_last_reconnect["time"] = now - _CLIENT_RECONNECT_COOLDOWN + 60
        return False
    return True


async def _throttle_restart_loop(client):
    """9-24 S1+ 静默限速超时重启器（用户方案第 2 条）。

    每 10 分钟检查一次全局下载进度：
    - 有下载中任务 且 全局无进度 ≥ 24h → 断开重连一次（等效手动重启节点）
    - 重连后仍有进度 → 计数清零；连续 3 次无效 → 停止自动重启，仅告警
    """
    from module.download_stat import get_download_result

    # 启动时初始化基线（避免容器重启后立即误判"无进度 24h"）
    while _throttle_state["last_progress"] == 0.0:
        await asyncio.sleep(60)
    while True:
        try:
            await asyncio.sleep(600)  # 10 分钟检查周期
            # 只在有活跃下载任务时计时（队列空了不算限速）
            dr = get_download_result()
            active = 0
            for _chat, msgs in dr.items():
                for _mid, v in msgs.items():
                    if 0 < v.get("down_byte", 0) < v.get("total_size", 0):
                        active += 1
                        break
                if active:
                    break
            if not active:
                # 无活跃任务：重置计时基线，防止"下完了挂一整天"误触发
                _throttle_state["last_progress"] = time.time()
                continue
            silent = time.time() - _throttle_state["last_progress"]
            if silent < _THROTTLE_RESTART_AFTER:
                continue
            if _throttle_state["restarts"] >= _THROTTLE_RESTART_MAX:
                logger.warning(
                    f"Throttle-restart: silent {int(silent/3600)}h, "
                    f"{_throttle_state['restarts']} restarts already tried without "
                    f"progress — manual node change suggested (no more auto-restarts)"
                )
                continue
            logger.warning(
                f"Throttle-restart: no download progress for {int(silent/3600)}h "
                f"({active} active tasks) — restarting node connection "
                f"(attempt {_throttle_state['restarts'] + 1}/{_THROTTLE_RESTART_MAX})"
            )
            _throttle_state["restarts"] += 1
            # 重连前把基线推到现在，防止重连失败后立即再触发
            _throttle_state["last_progress"] = time.time()
            ok = await _reconnect_client()
            if ok:
                logger.success(
                    "Throttle-restart: node connection restarted — "
                    "watching for progress to confirm throttle reset"
                )
            else:
                logger.error("Throttle-restart: reconnect failed, will retry next cycle")
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.error(f"throttle_restart_loop error: {e}")
            await asyncio.sleep(60)


async def stop_server(client: pyrogram.Client):
    """Stop the server"""
    await client.stop()


def main():
    """Main function"""
    # ── Patch A: Increase TCP timeout to 900s (15 min) ──
    # Pyrogram default TCP.TIMEOUT=10s causes reconnect storms when TG throttles
    # downloads — each chunk request waits >10s for a response, triggering
    # connection teardown + MTProto re-handshake, producing massive upload traffic.
    # Xray proxy has no idle timeout, so 900s is safe.
    from pyrogram.connection.transport.tcp import TCP as _TCP
    _TCP.TIMEOUT = 900
    logger.info(f"Patched TCP.TIMEOUT: 10s -> {_TCP.TIMEOUT}s")

    # ── Patch B: Swallow ChannelInvalid in Message._parse ──
    # When a monitored channel has messages that reply to messages in another
    # channel the user account can't access, Pyrogram's Message._parse tries
    # to fetch reply_to_message via client.get_messages → resolve_peer →
    # channels.GetChannels, which throws ChannelInvalid. This kills the entire
    # message_parser call in the dispatcher, so the update is silently dropped
    # and our NewMessage handler never fires — the download never starts.
    # Fix: wrap Message._parse so that on ChannelInvalid, we retry with a
    # client wrapper that returns None for inaccessible reply targets.
    from pyrogram.types import Message as _PMsg
    try:
        from pyrogram.errors import ChannelInvalid as _ChannelInvalidErr
    except ImportError:
        # Fallback for forks where ChannelInvalid is under subpackage
        from pyrogram.errors.exceptions.bad_request_400 import ChannelInvalid as _ChannelInvalidErr

    _orig_msg_parse = _PMsg._parse

    class _SafeReplyClient:
        """Pass-through client that swallows ChannelInvalid in reply fetches."""
        def __init__(self, client):
            self._client = client

        async def get_messages(self, *a, **kw):
            try:
                return await self._client.get_messages(*a, **kw)
            except _ChannelInvalidErr:
                return None

        async def get_stories(self, *a, **kw):
            try:
                return await self._client.get_stories(*a, **kw)
            except _ChannelInvalidErr:
                return None

        async def get_forum_topics_by_id(self, *a, **kw):
            try:
                return await self._client.get_forum_topics_by_id(*a, **kw)
            except _ChannelInvalidErr:
                return None

        def __getattr__(self, name):
            return getattr(self._client, name)

    async def _safe_msg_parse(client, *args, **kwargs):
        try:
            return await _orig_msg_parse(client, *args, **kwargs)
        except _ChannelInvalidErr:
            logger.warning(
                "ChannelInvalid in Message._parse — "
                "retrying without reply_to_message"
            )
            return await _orig_msg_parse(
                _SafeReplyClient(client), *args, **kwargs
            )

    _PMsg._parse = _safe_msg_parse
    logger.info("Patched Message._parse: ChannelInvalid no longer drops updates")

    tasks = []
    client = HookClient(
        "media_downloader", api_id=app.api_id, api_hash=app.api_hash,
        proxy=app.proxy, workdir=app.session_file_path,
        start_timeout=app.start_timeout, no_updates=False,
    )
    try:
        app.pre_run()
        _cleanup_stale_temp_files()
        init_web(app)
        set_max_concurrent_transmissions(client, app.max_concurrent_transmissions)
        app.loop.run_until_complete(start_server(client))
        # Create queue AFTER event loop is running to ensure it binds to the
        # correct loop. Creating asyncio.Queue at module import time (before
        # loop starts) can cause put/get to use different loop references,
        # resulting in workers never receiving items.
        global queue, _live_workers
        queue = asyncio.Queue()
        logger.success(_t("Successfully started (Press Ctrl+C to stop)"))
        app.loop.create_task(download_all_chat(client))
        # Worker 数量 = max_download_task，物理上限制并发
        # 之前硬编码 6 个 worker，并发守卫有竞态时直接放行超量任务
        _MAX_WORKERS = max(1, getattr(app, 'max_download_task', 2))
        logger.info(f"Starting {_MAX_WORKERS} workers (max_download_task={_MAX_WORKERS})")
        with _worker_pool_lock:
            _live_workers = 0  # 重置计数；存活数由 worker() 入口/退出唯一维护（11-10）
        for _ in range(_MAX_WORKERS):
            tasks.append(app.loop.create_task(worker(client)))
        # 9-24 S1+ 静默限速重启器（方案改动 3）
        tasks.append(app.loop.create_task(_throttle_restart_loop(client)))
        if app.bot_token:
            app.loop.run_until_complete(start_download_bot(app, client, add_download_task, download_chat_task))
        _exec_loop()
    except KeyboardInterrupt:
        logger.info(_t("KeyboardInterrupt"))
    except Exception as e:
        logger.exception("{}", e)
    finally:
        app.is_running = False
        save_downloads()
        if app.bot_token:
            app.loop.run_until_complete(stop_download_bot())
        app.loop.run_until_complete(stop_server(client))
        for task in tasks:
            task.cancel()
        app.executor.shutdown(wait=False)
        logger.info(_t("Stopped!"))
        logger.info(f"{_t('update config')}......")
        app.update_config()
        logger.success(
            f"{_t('Updated last read message_id to config file')},"
            f"{_t('total download')} {app.total_download_task}, "
            f"{_t('total upload file')} {app.cloud_drive_config.total_upload_success_file_count}"
        )


if __name__ == "__main__":
    if _check_config():
        main()