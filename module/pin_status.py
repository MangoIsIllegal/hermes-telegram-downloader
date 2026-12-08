"""Bot 私聊限速置顶状态标记模块（仅状态切换点驱动，零周期性 edit）。

设计要点：
1. 纯 stdlib + 仓库纯 stdlib 模块，零 Pyrogram / loguru 顶层硬依赖，便于无依赖单测。
2. 状态机仅在切换点操作 Telegram API：
   - 进入限速（静默限速 或 官方 FloodWait 420 > flood_wait_notify_min_sec）：send + pin(disable_notification=True)
   - 内部升降级（静默限速 <-> FloodWait 420，或静默原因 low_throughput <-> no_progress 切换）：原地 edit 一次
   - 恢复：keep_after_recover_sec > 0 时 edit「✅ 已恢复」并定时 unpin + delete；= 0 时立即 unpin + delete
   - 空闲归位（idle_reset）：无论 keep_after_recover_sec 为何值，一律立即 unpin + delete，不展示「✅ 已恢复」
   - 稳态期间严格 no-op，绝不做周期性 edit 刷新。
3. 失败安全降级（方案 C）：pin 失败时保留已发出的消息作为普通通知，绝不抛异常阻断下载/限速状态机；
   Bot 端 FloodWait 独立退避（pin_backoff_until），严禁写入 _unified_flood_wait。
4. 零数据库表：pinned_msg_id 纯内存态 + 启动时 get_chat().pinned_message 双重指纹对账。
"""

from __future__ import annotations

import asyncio
import inspect
import logging
import time
from datetime import datetime
from typing import Any, Callable, Dict, Optional

try:
    from loguru import logger
except ImportError:  # pragma: no cover - stdlib fallback for unit tests
    logger = logging.getLogger("module.pin_status")  # type: ignore[assignment]

from module.language import Language, get_language
from module.notify import (
    GlobalEditGate,
    _extract_flood_wait_seconds,
    _is_exception_named,
    _is_message_deleted_error,
    edit_html,
    esc,
    global_edit_gate,
    send_html,
)
from module.throttle import PinStatusConfig
from utils.format import format_duration_zh

# =============================================================================
# 常量与指纹识别
# =============================================================================

PIN_STATUS_SENTINEL = "\u200b\u2063"
PIN_HEADER_ZH = "📌 限速状态（自动置顶，解除后撤销）"
PIN_HEADER_EN = "📌 Rate Limit Status (Auto-pinned, removed on recovery)"


def _is_en(lang: Optional[Language]) -> bool:
    eff = lang if lang is not None else get_language()
    return eff == Language.EN


def _format_clock_hhmmss(ts: float) -> str:
    if ts <= 0:
        return "--:--:--"
    try:
        return datetime.fromtimestamp(ts).strftime("%H:%M:%S")
    except Exception:
        return "--:--:--"


def _format_duration(seconds: float, *, en: bool) -> str:
    sec = max(0, int(round(seconds)))
    if not en:
        return format_duration_zh(sec)
    if sec < 60:
        return f"{sec}s"
    mins, rem = divmod(sec, 60)
    if mins < 60:
        return f"{mins}m{rem}s" if rem else f"{mins}m"
    hours, rem_m = divmod(mins, 60)
    return f"{hours}h{rem_m}m" if rem_m else f"{hours}h"


def _is_valid_private_chat_id(chat_id: Any) -> bool:
    if isinstance(chat_id, bool) or chat_id in (None, "", 0):
        return False
    if isinstance(chat_id, int):
        return chat_id > 0
    if isinstance(chat_id, str) and chat_id.lstrip("-").isdigit():
        return int(chat_id) > 0
    return False


def _normalize_chat_id(chat_id: Any) -> int:
    if isinstance(chat_id, int) and not isinstance(chat_id, bool):
        return chat_id
    if isinstance(chat_id, str) and chat_id.lstrip("-").isdigit():
        return int(chat_id)
    return 0


def _is_message_not_modified(exc: BaseException) -> bool:
    if _is_exception_named(exc, ("MessageNotModified",)):
        return True
    return "MESSAGE_NOT_MODIFIED" in str(exc).upper()


def _is_bot_oneside_error(exc: BaseException) -> bool:
    return "BOT_ONESIDE_NOT_AVAIL" in str(exc).upper()


def is_pin_status_message(message: Any, bot_user_id: Optional[int] = None) -> bool:
    """双重指纹校验：确认消息由本 Bot 发出且属于限速置顶状态卡（绝不误伤用户消息或任务卡）。"""
    if message is None:
        return False
    if bot_user_id is not None:
        from_user = getattr(message, "from_user", None)
        sender_id = getattr(from_user, "id", None) if from_user is not None else None
        if sender_id != bot_user_id:
            return False
    text = getattr(message, "text", None) or getattr(message, "caption", None) or ""
    if not isinstance(text, str) or not text:
        return False
    return (
        PIN_STATUS_SENTINEL in text
        or PIN_HEADER_ZH in text
        or PIN_HEADER_EN in text
    )


# =============================================================================
# HTML 模板渲染（三套限速模板 + 恢复过渡模板，纯 HTML，禁止 em dash）
# =============================================================================


def render_pin_flood(
    *,
    remaining_sec: float,
    started_at: float = 0.0,
    reason: str = "",
    active_tasks: int = 0,
    lang: Optional[Language] = None,
) -> str:
    """模板 1：官方权威 FloodWait 420（置顶时刻快照值，不承诺实时倒计时）。"""
    en = _is_en(lang)
    dur = _format_duration(max(1.0, float(remaining_sec or 0.0)), en=en)
    start_str = _format_clock_hhmmss(started_at)
    tasks_n = max(0, int(active_tasks or 0))
    clean_reason = (reason or "").strip()

    if en:
        reason_text = esc(clean_reason) if clean_reason else "Telegram official API rate limit (FloodWait 420)"
        tasks_text = (
            f"{tasks_n} download tasks waiting, auto-resumes when expired"
            if tasks_n > 0
            else "Queue waiting, auto-resumes when expired"
        )
        lines = [
            f"<b>{PIN_HEADER_EN}</b>",
            f"⏳ <b>Rate Limited · Official FloodWait (approx. {esc(dur)} at pin time)</b>",
            f"Reason: {reason_text}",
            f"Started: {esc(start_str)} · Affected: {tasks_text}",
            f"<i>Snapshot at pin time (no live countdown); auto-unpinned on recovery</i>{PIN_STATUS_SENTINEL}",
        ]
    else:
        reason_text = esc(clean_reason) if clean_reason else "Telegram 官方 API 频率限制（FloodWait 420）"
        tasks_text = (
            f"{tasks_n} 个下载任务暂停等待，到期自动继续"
            if tasks_n > 0
            else "队列暂停等待，到期自动继续"
        )
        lines = [
            f"<b>{PIN_HEADER_ZH}</b>",
            f"⏳ <b>限速中 · 官方冷却（置顶时刻约剩 {esc(dur)}）</b>",
            f"原因：{reason_text}",
            f"开始：{esc(start_str)} · 受影响任务：{tasks_text}",
            f"<i>以上为置顶时刻快照值，不实时倒计时；解除时自动撤销</i>{PIN_STATUS_SENTINEL}",
        ]
    return "\n".join(lines)


def render_pin_silent(
    *,
    trigger_reason: str = "low_throughput",
    elapsed_sec: float = 0.0,
    started_at: float = 0.0,
    avg_kbps: float = 0.0,
    threshold_kbps: float = 80.0,
    exit_threshold_kbps: float = 200.0,
    window_sec: int = 120,
    no_progress_sec: float = 0.0,
    active_tasks: int = 0,
    zero_bucket_ratio: float = 0.0,
    p50_kbps: float = 0.0,
    stall_sustain_sec: float = 0.0,
    starve_ratio: float = 0.0,
    starved_tasks: int = 0,
    task_starvation_sustain: float = 0.0,
    lang: Optional[Language] = None,
) -> str:
    """模板 2A（持续低速） / 模板 2B（长时间无进度） / 模板 2C（零速+尖峰形态） / 模板 2D（任务饿死型限速）：全局静默限速（置顶时刻快照值）。"""
    en = _is_en(lang)
    elapsed_str = _format_duration(max(0.0, float(elapsed_sec or 0.0)), en=en)
    start_str = _format_clock_hhmmss(started_at)
    tasks_n = max(0, int(active_tasks or 0))
    avg_val = max(0.0, float(avg_kbps or 0.0))
    thr_val = max(1.0, float(threshold_kbps or 80.0))
    exit_val = max(1.0, float(exit_threshold_kbps or 200.0))
    win_str = _format_duration(max(10, int(window_sec or 120)), en=en)
    no_prog_str = _format_duration(max(1.0, float(no_progress_sec or 0.0)), en=en)
    is_starvation = trigger_reason == "task_starvation"
    is_no_progress = trigger_reason == "no_progress"
    is_stall = trigger_reason == "stall_pattern"
    zbr_pct = max(0.0, min(1.0, float(zero_bucket_ratio or 0.0))) * 100.0
    p50_val = max(0.0, float(p50_kbps or 0.0))
    stall_str = _format_duration(max(0.0, float(stall_sustain_sec or 0.0)), en=en)
    starved_n = max(0, int(starved_tasks or 0))
    starve_pct = max(0.0, min(1.0, float(starve_ratio or 0.0))) * 100.0
    starve_sustain_str = _format_duration(max(0.0, float(task_starvation_sustain or 0.0)), en=en)

    if en:
        tasks_text = (
            f"{tasks_n} active (downloads continue)"
            if tasks_n > 0
            else "Queue idle (grace period)"
        )
        if is_starvation:
            status_line = f"⏳ <b>Rate Limited · Task Starvation (elapsed {esc(elapsed_str)} at pin time)</b>"
            if tasks_n > 0:
                reason_line = (
                    f"Reason: {starved_n}/{tasks_n} tasks stalled for {esc(starve_sustain_str)} "
                    f"({starve_pct:.0f}% starved, task starvation throttle)"
                )
            else:
                reason_line = (
                    f"Reason: multiple tasks stalled for {esc(starve_sustain_str)} "
                    f"({starve_pct:.0f}% starved, task starvation throttle)"
                )
            hint_line = (
                f"Hint: Auto-clears once most tasks resume steady flow above {exit_val:.0f} KB/s"
            )
        elif is_stall:
            status_line = f"⏳ <b>Rate Limited · Zero-Speed Spikes (elapsed {esc(elapsed_str)} at pin time)</b>"
            reason_line = (
                f"Reason: zero-speed buckets {zbr_pct:.0f}% in last {esc(win_str)}, "
                f"median {p50_val:.1f} KB/s, sustained {esc(stall_str)} (spikes don't reset timer)"
            )
            hint_line = f"Hint: Auto-clears after sustaining above {exit_val:.0f} KB/s"
        elif is_no_progress:
            status_line = f"⏳ <b>Rate Limited · Stalled (elapsed {esc(elapsed_str)} at pin time)</b>"
            reason_line = f"Reason: No new download bytes for {esc(no_prog_str)}"
            hint_line = f"Hint: Auto-clears after sustaining above {exit_val:.0f} KB/s"
        else:
            status_line = f"⏳ <b>Rate Limited · Silent Throttle (elapsed {esc(elapsed_str)} at pin time)</b>"
            reason_line = (
                f"Reason: {esc(win_str)} global avg {avg_val:.0f} KB/s "
                f"(below threshold {thr_val:.0f} KB/s)"
            )
            hint_line = f"Hint: Auto-clears after sustaining above {exit_val:.0f} KB/s"
        lines = [
            f"<b>{PIN_HEADER_EN}</b>",
            status_line,
            reason_line,
            f"Started: {esc(start_str)} · Active tasks: {tasks_text}",
            hint_line,
            f"<i>Snapshot at pin time; auto-unpinned on recovery</i>{PIN_STATUS_SENTINEL}",
        ]
    else:
        tasks_text = (
            f"{tasks_n} 个（下载照常进行）"
            if tasks_n > 0
            else "当前队列空闲（宽限保持中）"
        )
        if is_starvation:
            status_line = f"⏳ <b>限速中 · 任务饿死型限速（置顶时刻已持续 {esc(elapsed_str)}）</b>"
            if tasks_n > 0:
                reason_line = (
                    f"原因：{starved_n}/{tasks_n} 任务持续无数据 {esc(starve_sustain_str)}"
                    f"（占比 {starve_pct:.0f}%，任务饿死型限速）"
                )
            else:
                reason_line = (
                    f"原因：多任务持续无数据 {esc(starve_sustain_str)}"
                    f"（占比 {starve_pct:.0f}%，任务饿死型限速）"
                )
            hint_line = f"提示：多数任务恢复持续下载且均速稳定高于 {exit_val:.0f} KB/s 后自动解除"
        elif is_stall:
            status_line = f"⏳ <b>限速中 · 零速尖峰形态（置顶时刻已持续 {esc(elapsed_str)}）</b>"
            reason_line = (
                f"原因：近 {esc(win_str)} 零速桶占比 {zbr_pct:.0f}%、"
                f"中位桶速 {p50_val:.1f} KB/s，已持续 {esc(stall_str)}（尖峰不重置计时）"
            )
            hint_line = f"提示：稳定恢复至 {exit_val:.0f} KB/s 以上后自动解除"
        elif is_no_progress:
            status_line = f"⏳ <b>限速中 · 静默卡顿（置顶时刻已持续 {esc(elapsed_str)}）</b>"
            reason_line = f"原因：全局已连续 {esc(no_prog_str)} 无新增下载字节"
            hint_line = f"提示：稳定恢复至 {exit_val:.0f} KB/s 以上后自动解除"
        else:
            status_line = f"⏳ <b>限速中 · 静默限速（置顶时刻已持续 {esc(elapsed_str)}）</b>"
            reason_line = (
                f"原因：近 {esc(win_str)} 全局均速 {avg_val:.0f} KB/s"
                f"（低于阈值 {thr_val:.0f} KB/s）"
            )
            hint_line = f"提示：稳定恢复至 {exit_val:.0f} KB/s 以上后自动解除"
        lines = [
            f"<b>{PIN_HEADER_ZH}</b>",
            status_line,
            reason_line,
            f"开始：{esc(start_str)} · 活跃任务：{tasks_text}",
            hint_line,
            f"<i>以上为置顶时刻快照值，解除时自动撤销</i>{PIN_STATUS_SENTINEL}",
        ]
    return "\n".join(lines)


def render_pin_recovered(
    *,
    duration_sec: float = 0.0,
    avg_kbps: float = 0.0,
    keep_sec: int = 60,
    lang: Optional[Language] = None,
) -> str:
    """模板 3：限速恢复过渡态（keep_after_recover_sec > 0 时先原地 edit，再到期撤顶删除）。"""
    en = _is_en(lang)
    dur_val = max(0.0, float(duration_sec or 0.0))
    avg_val = max(0.0, float(avg_kbps or 0.0))
    keep_val = max(1, int(keep_sec or 60))

    if en:
        if dur_val > 0 and avg_val > 0:
            detail = (
                f"Throttled for {esc(_format_duration(dur_val, en=True))}, "
                f"current 1m avg {avg_val:.0f} KB/s"
            )
        elif dur_val > 0:
            detail = f"Throttled for {esc(_format_duration(dur_val, en=True))}, queue resumed"
        elif avg_val > 0:
            detail = f"Rate limit cleared, current 1m avg {avg_val:.0f} KB/s"
        else:
            detail = "Rate limit cleared, download queue resumed"
        lines = [
            f"<b>{PIN_HEADER_EN}</b>",
            "✅ <b>Recovered · Queue Resumed</b>",
            detail,
            f"<i>This pin will be removed automatically in {keep_val}s</i>{PIN_STATUS_SENTINEL}",
        ]
    else:
        if dur_val > 0 and avg_val > 0:
            detail = (
                f"本次限速持续 {esc(_format_duration(dur_val, en=False))}，"
                f"当前 1 分钟均速 {avg_val:.0f} KB/s"
            )
        elif dur_val > 0:
            detail = f"本次限速持续 {esc(_format_duration(dur_val, en=False))}，队列已恢复处理"
        elif avg_val > 0:
            detail = f"限速已解除，当前 1 分钟均速 {avg_val:.0f} KB/s"
        else:
            detail = "限速已解除，队列恢复正常处理"
        lines = [
            f"<b>{PIN_HEADER_ZH}</b>",
            "✅ <b>已恢复 · 队列继续处理中</b>",
            detail,
            f"<i>本置顶将于 {keep_val} 秒后自动取消并清理</i>{PIN_STATUS_SENTINEL}",
        ]
    return "\n".join(lines)


# =============================================================================
# 置顶状态机协调器（纯切换点触发，无周期性 edit 刷新）
# =============================================================================


class ThrottlePinManager:
    """单实例私聊限速置顶状态协调器。

    - 仅在状态切换点发送 / 编辑 / 撤顶删除（无周期性 edit 定时器）。
    - pinned_msg_id 仅存内存态，启动时经 get_chat().pinned_message 双重指纹对账。
    - pin API 任意失败自动原地降级为方案 C（保留已发普通消息），绝不向上抛异常。
    """

    def __init__(
        self,
        config: Optional[PinStatusConfig] = None,
        *,
        notify_enabled: bool = True,
        edit_gate: Optional[GlobalEditGate] = None,
        clock: Callable[[], float] = time.time,
        sleep_fn: Callable[[float], Any] = asyncio.sleep,
    ) -> None:
        self.config: PinStatusConfig = config or PinStatusConfig()
        self.notify_enabled: bool = bool(notify_enabled)
        self._edit_gate: GlobalEditGate = global_edit_gate if edit_gate is None else edit_gate
        self._clock = clock
        self._sleep_fn = sleep_fn

        self.phase: str = "idle"  # "idle" | "silent" | "flood" | "recovering"
        self.active_trigger_reason: str = ""
        self.pinned_msg_id: int = 0
        self.pinned_chat_id: int = 0
        self.pin_degraded: bool = False
        self.episode_started_at: float = 0.0
        self.last_rendered_text: str = ""

        # 断连自愈与独立退避（严禁写入 _unified_flood_wait）
        self.pending_unpin_msg_id: int = 0
        self.pending_unpin_chat_id: int = 0
        self.pin_backoff_until: float = 0.0
        self._startup_reconciled: bool = False

        # 灾后单次自愈动作（因闸门跳过恢复 edit/unpin 时登记，flood 到期后一次性补执行，不做周期轮询）
        self.pending_action: Optional[Dict[str, Any]] = None
        self._pending_action_task: Optional[asyncio.Task] = None
        self._pending_action_deadline: float = 0.0

        # 恢复延迟清理任务与截止时间
        self._recover_task: Optional[asyncio.Task] = None
        self._recover_deadline: float = 0.0
        self._lock: Optional[asyncio.Lock] = None
        self._lock_loop_id: Optional[int] = None

    def _get_lock(self) -> asyncio.Lock:
        loop_id = id(asyncio.get_running_loop())
        if self._lock is None or self._lock_loop_id != loop_id:
            self._lock = asyncio.Lock()
            self._lock_loop_id = loop_id
        return self._lock

    def configure(
        self,
        config: Optional[PinStatusConfig],
        *,
        notify_enabled: Optional[bool] = None,
    ) -> None:
        self.config = config or PinStatusConfig()
        if notify_enabled is not None:
            self.notify_enabled = bool(notify_enabled)

    def set_notify_enabled(self, enabled: bool) -> None:
        self.notify_enabled = bool(enabled)

    def is_effective_enabled(self, *, notify_enabled: Optional[bool] = None) -> bool:
        eff_notify = self.notify_enabled if notify_enabled is None else bool(notify_enabled)
        return bool(eff_notify and self.config.enabled)

    def _cancel_recover_task(self) -> None:
        task = self._recover_task
        self._recover_task = None
        self._recover_deadline = 0.0
        if task is not None and not task.done():
            try:
                cur = asyncio.current_task()
            except RuntimeError:
                cur = None
            if task is not cur:
                try:
                    task.cancel()
                except Exception:
                    pass

    def _cancel_pending_action_task(self) -> None:
        task = self._pending_action_task
        self._pending_action_task = None
        self._pending_action_deadline = 0.0
        self.pending_action = None
        if task is not None and not task.done():
            try:
                cur = asyncio.current_task()
            except RuntimeError:
                cur = None
            if task is not cur:
                try:
                    task.cancel()
                except Exception:
                    pass

    def reset(self) -> None:
        """重置全部内存态并取消任何挂起清理定时器。"""
        self._cancel_recover_task()
        self._cancel_pending_action_task()
        self.phase = "idle"
        self.active_trigger_reason = ""
        self.pinned_msg_id = 0
        self.pinned_chat_id = 0
        self.pin_degraded = False
        self.episode_started_at = 0.0
        self.last_rendered_text = ""
        self.pending_unpin_msg_id = 0
        self.pending_unpin_chat_id = 0
        self.pin_backoff_until = 0.0
        self._startup_reconciled = False

    def _gate_wait_remaining(self, now: float) -> float:
        pin_rem = max(0.0, self.pin_backoff_until - now)
        gate_rem = self._edit_gate.flood_remaining(now=now) if self._edit_gate is not None else 0.0
        return max(pin_rem, gate_rem)

    def _note_bot_flood_backoff(
        self,
        exc: BaseException,
        *,
        is_edit: bool = False,
        chat_id: Any = None,
    ) -> None:
        wait = _extract_flood_wait_seconds(exc)
        if wait is not None:
            now = self._clock()
            self.pin_backoff_until = max(self.pin_backoff_until, now + wait + 5.0)
            if is_edit and self._edit_gate is not None:
                self._edit_gate.note_flood_wait(
                    wait,
                    f"pin_status edit FloodWait {wait}s",
                    chat_id=chat_id,
                    now=now,
                )

    def _clear_episode_state(self) -> None:
        self._cancel_recover_task()
        self._cancel_pending_action_task()
        self.phase = "idle"
        self.active_trigger_reason = ""
        self.pinned_msg_id = 0
        self.pinned_chat_id = 0
        self.pin_degraded = False
        self.episode_started_at = 0.0
        self.last_rendered_text = ""

    def _schedule_pending_action(
        self,
        action: Dict[str, Any],
        delay: float,
        *,
        now: Optional[float] = None,
    ) -> None:
        """登记单次灾后自愈动作，在 flood 到期后一次性补执行（不做周期轮询）。"""
        ts = self._clock() if now is None else float(now)
        eff_delay = max(0.0, float(delay))
        target_deadline = ts + eff_delay
        msg_id = int(action.get("msg_id", 0) or 0)
        kind = str(action.get("kind", "") or "")

        # 若已存在同一张卡的挂起单次任务且到期时间足以覆盖当前 flood，直接复用，避免重复重建
        if (
            self.pending_action is not None
            and self._pending_action_task is not None
            and not self._pending_action_task.done()
            and int(self.pending_action.get("msg_id", 0) or 0) == msg_id
            and str(self.pending_action.get("kind", "") or "") == kind
            and target_deadline <= self._pending_action_deadline + 1.0
        ):
            return

        self._cancel_pending_action_task()
        stored = dict(action)
        self.pending_action = stored
        self._pending_action_deadline = target_deadline

        async def _run_once() -> None:
            try:
                if eff_delay > 0:
                    await self._sleep_fn(eff_delay)
                async with self._get_lock():
                    if self.pending_action is not stored:
                        return
                    self.pending_action = None
                    self._pending_action_task = None
                    self._pending_action_deadline = 0.0
                    await self._execute_pending_action_locked(stored)
            except asyncio.CancelledError:
                return
            except Exception as exc:
                logger.warning(f"[THROTTLE_PIN] pending recovery action error: {exc}")

        try:
            loop = asyncio.get_running_loop()
            self._pending_action_task = loop.create_task(_run_once())
        except RuntimeError:
            self._pending_action_task = None

    async def _execute_pending_action_locked(self, action: Dict[str, Any]) -> str:
        """在持锁状态下执行单次灾后自愈动作（保证不残留「限速中」旧卡）。"""
        bot = action.get("bot")
        chat_id = int(action.get("chat_id", 0) or 0)
        msg_id = int(action.get("msg_id", 0) or 0)
        kind = str(action.get("kind", "") or "")
        delete_msg = action.get("delete_msg")

        if bot is None or not chat_id or not msg_id:
            return "noop"
        if self.pinned_msg_id and self.pinned_msg_id != msg_id:
            return "noop"

        if kind == "unpin":
            await self._unpin_and_delete(bot, chat_id, msg_id, delete_msg=delete_msg)
            self._clear_episode_state()
            logger.info(
                f"[THROTTLE_PIN] post-flood deferred unpin done chat={chat_id} msg_id={msg_id}"
            )
            return "unpinned"

        if kind == "recover":
            keep_sec = max(0, int(action.get("keep_sec", 0) or 0))
            rec_text = str(action.get("text", "") or "")
            if keep_sec <= 0 or not rec_text:
                await self._unpin_and_delete(bot, chat_id, msg_id, delete_msg=delete_msg)
                self._clear_episode_state()
                logger.info(
                    f"[THROTTLE_PIN] post-flood deferred cleanup done chat={chat_id} msg_id={msg_id}"
                )
                return "unpinned"

            res = await self._edit_existing(bot, chat_id, msg_id, rec_text)
            if res in ("ok", "unchanged"):
                self.phase = "recovering"
                self.active_trigger_reason = ""
                self._schedule_delayed_cleanup(bot, chat_id, msg_id, keep_sec)
                logger.info(
                    f"[THROTTLE_PIN] post-flood deferred recovery edit done chat={chat_id} msg_id={msg_id}"
                )
                return "recovering"
            if res == "deleted":
                self._clear_episode_state()
                return "unpinned"
            # 若补编辑仍受限/失败，直接撤顶删除，确保绝不残留「限速中」旧卡
            await self._unpin_and_delete(bot, chat_id, msg_id, delete_msg=delete_msg)
            self._clear_episode_state()
            logger.info(
                f"[THROTTLE_PIN] post-flood deferred edit fallback unpin done chat={chat_id} msg_id={msg_id}"
            )
            return "unpinned"

        return "noop"

    async def _pin_message(
        self,
        bot: Any,
        chat_id: int,
        message_id: int,
        *,
        timeout: float = 15.0,
    ) -> bool:
        """安全置顶消息：按真实 API 签名调用，绝不传入不支持的参数；失败返回 False 触发降级。"""
        pin_fn = getattr(bot, "pin_chat_message", None)
        if not callable(pin_fn):
            logger.warning("[THROTTLE_PIN] bot client has no pin_chat_message method; degrading to normal message")
            return False

        kwargs: Dict[str, Any] = {}
        supports_both_sides = False
        try:
            sig = inspect.signature(pin_fn)
            params = sig.parameters
            has_var_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
            if "disable_notification" in params or has_var_kw:
                kwargs["disable_notification"] = True
            # 仅当目标客户端签名显式声明 both_sides（如 Pyrogram MTProto Client）时才传入，
            # 避免向未定义该参数的 Bot API 封装/打桩客户端传入不存在的字段。
            if "both_sides" in params:
                kwargs["both_sides"] = True
                supports_both_sides = True
        except (TypeError, ValueError):
            kwargs["disable_notification"] = True

        try:
            svc_msg = await asyncio.wait_for(
                pin_fn(chat_id, int(message_id), **kwargs),
                timeout=timeout,
            )
        except TypeError as exc:
            # 兼容不接受部分关键字参数的极简桩/封装
            fallback_kw = {k: v for k, v in kwargs.items() if k == "disable_notification"}
            try:
                svc_msg = await asyncio.wait_for(
                    pin_fn(chat_id, int(message_id), **fallback_kw),
                    timeout=timeout,
                )
            except Exception as exc2:
                self._note_bot_flood_backoff(exc2)
                logger.warning(
                    f"[THROTTLE_PIN] pin_chat_message failed (chat={chat_id} msg={message_id}): {exc2} (first={exc})"
                )
                return False
        except Exception as exc:
            if _is_bot_oneside_error(exc) and not supports_both_sides:
                try:
                    retry_kw = dict(kwargs)
                    retry_kw["both_sides"] = True
                    svc_msg = await asyncio.wait_for(
                        pin_fn(chat_id, int(message_id), **retry_kw),
                        timeout=timeout,
                    )
                except Exception as exc2:
                    self._note_bot_flood_backoff(exc2)
                    logger.warning(
                        f"[THROTTLE_PIN] pin_chat_message retry failed (chat={chat_id} msg={message_id}): {exc2}"
                    )
                    return False
            else:
                self._note_bot_flood_backoff(exc)
                logger.warning(
                    f"[THROTTLE_PIN] pin_chat_message failed (chat={chat_id} msg={message_id}): {exc}"
                )
                return False

        # 可选：顺手清理 Telegram 自动生成的"置顶了一条消息"系统提示（失败静默忽略）
        if self.config.pin_service_msg_cleanup and svc_msg is not None:
            svc_id = getattr(svc_msg, "id", 0) or 0
            if svc_id and int(svc_id) != int(message_id):
                await self._delete_message_best_effort(bot, chat_id, int(svc_id), timeout=5.0)
        return True

    async def _delete_message_best_effort(
        self,
        bot: Any,
        chat_id: int,
        message_id: int,
        *,
        timeout: float = 10.0,
    ) -> bool:
        del_fn = getattr(bot, "delete_messages", None)
        if not callable(del_fn) or not message_id:
            return False
        try:
            await asyncio.wait_for(del_fn(chat_id, int(message_id)), timeout=timeout)
            return True
        except Exception as exc:
            self._note_bot_flood_backoff(exc)
            logger.debug(f"[THROTTLE_PIN] delete_messages ignored (chat={chat_id} msg={message_id}): {exc}")
            return False

    async def _unpin_and_delete(
        self,
        bot: Any,
        chat_id: int,
        message_id: int,
        *,
        delete_msg: Optional[bool] = None,
        timeout: float = 15.0,
    ) -> bool:
        """精确按 message_id 取消置顶并按配置删除临时状态卡（严禁 unpin_all）。"""
        if bot is None or not chat_id or not message_id:
            return False
        unpin_fn = getattr(bot, "unpin_chat_message", None)
        unpinned = False
        if callable(unpin_fn):
            try:
                await asyncio.wait_for(
                    unpin_fn(chat_id, message_id=int(message_id)),
                    timeout=timeout,
                )
                unpinned = True
            except TypeError:
                try:
                    await asyncio.wait_for(
                        unpin_fn(chat_id, int(message_id)),
                        timeout=timeout,
                    )
                    unpinned = True
                except Exception as exc2:
                    if _is_message_deleted_error(exc2):
                        unpinned = True
                    else:
                        self._note_bot_flood_backoff(exc2)
                        logger.warning(
                            f"[THROTTLE_PIN] unpin_chat_message failed (chat={chat_id} msg={message_id}): {exc2}"
                        )
            except Exception as exc:
                if _is_message_deleted_error(exc):
                    unpinned = True
                else:
                    self._note_bot_flood_backoff(exc)
                    logger.warning(
                        f"[THROTTLE_PIN] unpin_chat_message failed (chat={chat_id} msg={message_id}): {exc}"
                    )
        if not unpinned:
            self.pending_unpin_msg_id = int(message_id)
            self.pending_unpin_chat_id = int(chat_id)
            return False

        if self.pending_unpin_msg_id == int(message_id):
            self.pending_unpin_msg_id = 0
            self.pending_unpin_chat_id = 0

        should_del = self.config.delete_on_recover if delete_msg is None else bool(delete_msg)
        if should_del:
            await self._delete_message_best_effort(bot, chat_id, int(message_id), timeout=timeout)
        return True

    async def _flush_pending_unpin(self, bot: Any, *, now: float) -> bool:
        if not self.pending_unpin_msg_id or not self.pending_unpin_chat_id:
            return False
        if now < self.pin_backoff_until:
            return False
        ok = await self._unpin_and_delete(bot, self.pending_unpin_chat_id, self.pending_unpin_msg_id)
        return ok

    async def _edit_existing(
        self,
        bot: Any,
        chat_id: int,
        message_id: int,
        text: str,
        *,
        timeout: float = 15.0,
    ) -> str:
        """原地编辑置顶消息，返回 'ok' | 'unchanged' | 'gated' | 'deleted' | 'error'。"""
        if text == self.last_rendered_text:
            return "unchanged"
        now = self._clock()
        if self._edit_gate is not None and not self._edit_gate.try_acquire(chat_id, now=now):
            logger.debug(
                f"[THROTTLE_PIN] edit skipped by GlobalEditGate (chat={chat_id} msg={message_id} "
                f"flood_rem={self._edit_gate.flood_remaining(now=now):.0f}s)"
            )
            return "gated"
        try:
            await edit_html(
                bot,
                chat_id,
                int(message_id),
                text,
                timeout=timeout,
                use_gate=False,
                edit_gate=self._edit_gate,
            )
            self.last_rendered_text = text
            return "ok"
        except Exception as exc:
            if _is_message_not_modified(exc):
                self.last_rendered_text = text
                return "ok"
            if _is_message_deleted_error(exc):
                logger.info(f"[THROTTLE_PIN] pinned msg={message_id} was deleted externally; will recreate if still throttled")
                return "deleted"
            self._note_bot_flood_backoff(exc, is_edit=True, chat_id=chat_id)
            logger.warning(f"[THROTTLE_PIN] edit_html failed (chat={chat_id} msg={message_id}): {exc}")
            return "error"

    async def _send_and_pin(
        self,
        bot: Any,
        chat_id: int,
        text: str,
        *,
        desired_phase: str,
        trigger_reason: str,
        started_at: float,
        timeout: float = 15.0,
    ) -> str:
        try:
            sent = await send_html(
                bot,
                chat_id,
                text,
                disable_notification=True,
                timeout=timeout,
            )
        except Exception as exc:
            self._note_bot_flood_backoff(exc)
            logger.warning(f"[THROTTLE_PIN] send_html failed (chat={chat_id}): {exc}")
            return "error"

        msg_id = int(getattr(sent, "id", 0) or 0)
        if not msg_id:
            logger.warning("[THROTTLE_PIN] send_html returned no message id")
            return "error"

        pinned_ok = await self._pin_message(bot, chat_id, msg_id, timeout=timeout)
        self.phase = desired_phase
        self.active_trigger_reason = trigger_reason if desired_phase == "silent" else ""
        self.pinned_msg_id = msg_id
        self.pinned_chat_id = chat_id
        self.episode_started_at = started_at if started_at > 0 else self._clock()
        self.last_rendered_text = text
        if pinned_ok:
            self.pin_degraded = False
            logger.info(
                f"[THROTTLE_PIN] pinned status card phase={desired_phase} chat={chat_id} msg_id={msg_id}"
            )
            return "pinned"

        # 方案 C 降级：已发出的消息直接作为普通告警保留，不重发、不抛异常、退出时不删
        self.pin_degraded = True
        logger.warning(
            f"[THROTTLE_PIN] degraded to normal message (Plan C) phase={desired_phase} chat={chat_id} msg_id={msg_id}"
        )
        return "degraded"

    def _schedule_delayed_cleanup(
        self,
        bot: Any,
        chat_id: int,
        msg_id: int,
        keep_sec: int,
    ) -> None:
        self._cancel_recover_task()
        self._recover_deadline = self._clock() + keep_sec

        async def _cleanup_coro() -> None:
            try:
                await self._sleep_fn(keep_sec)
                async with self._get_lock():
                    if self.phase != "recovering" or self.pinned_msg_id != msg_id:
                        return
                    now_ts = self._clock()
                    wait_rem = self._gate_wait_remaining(now_ts)
                    if wait_rem > 0:
                        self._schedule_pending_action(
                            {
                                "kind": "unpin",
                                "bot": bot,
                                "chat_id": chat_id,
                                "msg_id": msg_id,
                                "delete_msg": self.config.delete_on_recover,
                            },
                            delay=wait_rem + 1.0,
                            now=now_ts,
                        )
                        return
                    await self._unpin_and_delete(bot, chat_id, msg_id)
                    self._clear_episode_state()
                    logger.info(
                        f"[THROTTLE_PIN] delayed recovery cleanup done chat={chat_id} msg_id={msg_id}"
                    )
            except asyncio.CancelledError:
                return
            except Exception as exc:
                logger.warning(f"[THROTTLE_PIN] delayed recovery cleanup error: {exc}")

        try:
            loop = asyncio.get_running_loop()
            self._recover_task = loop.create_task(_cleanup_coro())
        except RuntimeError:
            self._recover_task = None

    async def reconcile_on_startup(
        self,
        bot: Any,
        *,
        chat_id: Any,
        bot_user_id: Optional[int] = None,
        notify_enabled: Optional[bool] = None,
        timeout: float = 10.0,
    ) -> str:
        """启动对账（design §2.3）：探测 get_chat().pinned_message，清除本 Bot 遗留限速卡。

        返回：'cleaned' | 'noop' | 'skipped' | 'error'
        """
        if not self.is_effective_enabled(notify_enabled=notify_enabled):
            return "skipped"
        if bot is None or not _is_valid_private_chat_id(chat_id):
            return "skipped"
        target_chat = _normalize_chat_id(chat_id)
        get_chat_fn = getattr(bot, "get_chat", None)
        if not callable(get_chat_fn):
            return "skipped"

        async with self._get_lock():
            try:
                chat = await asyncio.wait_for(get_chat_fn(target_chat), timeout=timeout)
            except Exception as exc:
                self._note_bot_flood_backoff(exc)
                logger.warning(f"[THROTTLE_PIN] startup get_chat failed (chat={target_chat}): {exc}")
                return "error"

            self._startup_reconciled = True
            pinned = getattr(chat, "pinned_message", None)
            if pinned is None:
                return "noop"
            if not is_pin_status_message(pinned, bot_user_id=bot_user_id):
                other_id = getattr(pinned, "id", 0)
                logger.debug(
                    f"[THROTTLE_PIN] startup found non-throttle pin msg_id={other_id}, leaving untouched"
                )
                return "noop"

            stale_id = int(getattr(pinned, "id", 0) or 0)
            if not stale_id:
                return "noop"
            await self._unpin_and_delete(bot, target_chat, stale_id, delete_msg=True, timeout=timeout)
            self._clear_episode_state()
            logger.info(
                f"[THROTTLE_PIN] startup reconciled stale pin chat={target_chat} msg_id={stale_id}"
            )
            return "cleaned"

    @staticmethod
    def _compute_desired_state(
        *,
        flood_snapshot: Optional[dict],
        throttle_snapshot: Optional[dict],
        flood_min_notify_sec: float,
    ) -> str:
        fw = flood_snapshot or {}
        th = throttle_snapshot or {}

        fw_active = bool(fw.get("active", False))
        # 判断是否超过通知门槛：使用原始 wait_seconds（若缺省回落 remaining）
        fw_gate_val = float(fw.get("wait_seconds") or fw.get("remaining") or 0.0)
        flood_visible = fw_active and fw_gate_val > float(flood_min_notify_sec)

        silent_visible = bool(th.get("active", False)) and not bool(th.get("shadow_mode", False))

        if flood_visible:
            return "flood"
        if silent_visible:
            return "silent"
        return "idle"

    def _render_active_text(
        self,
        desired: str,
        *,
        flood_snapshot: dict,
        throttle_snapshot: dict,
        now: float,
        lang: Optional[Language],
    ) -> str:
        if desired == "flood":
            started_at = float(flood_snapshot.get("started_at", 0.0) or 0.0) or now
            remaining = float(
                flood_snapshot.get("remaining", 0.0)
                or flood_snapshot.get("wait_seconds", 0.0)
                or 0.0
            )
            return render_pin_flood(
                remaining_sec=remaining,
                started_at=started_at,
                reason=str(flood_snapshot.get("reason", "") or ""),
                active_tasks=int(throttle_snapshot.get("active_tasks", 0) or 0),
                lang=lang,
            )

        started_at = float(throttle_snapshot.get("since", 0.0) or 0.0) or now
        elapsed = float(throttle_snapshot.get("elapsed", 0.0) or 0.0)
        if elapsed <= 0.0 and started_at > 0.0:
            elapsed = max(0.0, now - started_at)
        return render_pin_silent(
            trigger_reason=str(throttle_snapshot.get("trigger_reason", "") or "low_throughput"),
            elapsed_sec=elapsed,
            started_at=started_at,
            avg_kbps=float(throttle_snapshot.get("avg_kbps", 0.0) or 0.0),
            threshold_kbps=float(throttle_snapshot.get("threshold_kbps", 80.0) or 80.0),
            exit_threshold_kbps=float(throttle_snapshot.get("exit_threshold_kbps", 200.0) or 200.0),
            window_sec=int(throttle_snapshot.get("window_sec", 120) or 120),
            no_progress_sec=float(throttle_snapshot.get("no_progress_sec", 0.0) or 0.0),
            active_tasks=int(throttle_snapshot.get("active_tasks", 0) or 0),
            zero_bucket_ratio=float(throttle_snapshot.get("zero_bucket_ratio", 0.0) or 0.0),
            p50_kbps=float(throttle_snapshot.get("p50_kbps", 0.0) or 0.0),
            stall_sustain_sec=float(throttle_snapshot.get("stall_sustain_sec", 0.0) or 0.0),
            starve_ratio=float(throttle_snapshot.get("starve_ratio", 0.0) or 0.0),
            starved_tasks=int(throttle_snapshot.get("starved_tasks", 0) or 0),
            task_starvation_sustain=float(throttle_snapshot.get("task_starvation_sustain", 0.0) or 0.0),
            lang=lang,
        )

    async def sync_state(
        self,
        bot: Any,
        chat_id: Any,
        *,
        flood_snapshot: Optional[dict] = None,
        throttle_snapshot: Optional[dict] = None,
        flood_min_notify_sec: float = 30.0,
        action_hint: Optional[str] = None,  # None | "enter" | "exit" | "idle_reset"
        exit_avg_kbps: float = 0.0,
        notify_enabled: Optional[bool] = None,
        lang: Optional[Language] = None,
    ) -> str:
        """状态切换点同步入口（绝不做周期性 edit 刷新）。

        返回动作码：
          'pinned' | 'edited' | 'recovering' | 'unpinned' | 'degraded' |
          'cleared_degraded' | 'noop' | 'error'
        """
        if not self.is_effective_enabled(notify_enabled=notify_enabled):
            return "noop"
        if bot is None or not _is_valid_private_chat_id(chat_id):
            return "noop"
        target_chat = _normalize_chat_id(chat_id)
        fw = flood_snapshot or {}
        th = throttle_snapshot or {}

        async with self._get_lock():
            now = self._clock()

            # 断连自愈：若有挂起的撤顶补偿任务且无 flood 冷却，先补撤
            if self.pending_unpin_msg_id and self._gate_wait_remaining(now) <= 0:
                await self._flush_pending_unpin(bot, now=now)

            desired = self._compute_desired_state(
                flood_snapshot=fw,
                throttle_snapshot=th,
                flood_min_notify_sec=flood_min_notify_sec,
            )
            new_trigger = str(th.get("trigger_reason", "") or "low_throughput") if desired == "silent" else ""

            # 若重新进入/保持限速态，撤销任何未执行的灾后恢复补偿，避免误撤新卡
            if desired in ("silent", "flood") and self.pending_action is not None:
                self._cancel_pending_action_task()

            # 特例铁律：idle_reset 强制静默立即撤顶（绝不展示「✅ 已恢复」）
            if action_hint == "idle_reset" and desired == "idle":
                self._cancel_recover_task()
                if self.pinned_msg_id and not self.pin_degraded:
                    msg_id = self.pinned_msg_id
                    chat_for_pin = self.pinned_chat_id or target_chat
                    wait_rem = self._gate_wait_remaining(now)
                    if wait_rem > 0:
                        self._schedule_pending_action(
                            {
                                "kind": "unpin",
                                "bot": bot,
                                "chat_id": chat_for_pin,
                                "msg_id": msg_id,
                                "delete_msg": True,
                            },
                            delay=wait_rem + 1.0,
                            now=now,
                        )
                        return "deferred"
                    await self._unpin_and_delete(bot, chat_for_pin, msg_id)
                    self._clear_episode_state()
                    return "unpinned"
                if self.phase != "idle":
                    self._clear_episode_state()
                    return "cleared_degraded"
                return "noop"

            # 恢复态遇 FloodWait 闸门或独立退避期：不打 API，登记单次灾后自愈延迟任务
            wait_rem = self._gate_wait_remaining(now)
            if (
                desired == "idle"
                and (
                    self.phase in ("silent", "flood")
                    or (self.phase == "recovering" and self._recover_deadline > 0 and now >= self._recover_deadline)
                )
                and wait_rem > 0
            ):
                if self.pin_degraded:
                    self._clear_episode_state()
                    return "cleared_degraded"
                if not self.pinned_msg_id:
                    self._clear_episode_state()
                    return "noop"
                msg_id = self.pinned_msg_id
                chat_for_pin = self.pinned_chat_id or target_chat
                keep_sec = max(0, int(self.config.keep_after_recover_sec))
                if self.phase == "recovering" or keep_sec <= 0:
                    self._schedule_pending_action(
                        {
                            "kind": "unpin",
                            "bot": bot,
                            "chat_id": chat_for_pin,
                            "msg_id": msg_id,
                            "delete_msg": self.config.delete_on_recover,
                        },
                        delay=wait_rem + 1.0,
                        now=now,
                    )
                else:
                    duration_sec = (
                        max(0.0, now - self.episode_started_at) if self.episode_started_at > 0 else 0.0
                    )
                    rec_text = render_pin_recovered(
                        duration_sec=duration_sec,
                        avg_kbps=exit_avg_kbps,
                        keep_sec=keep_sec,
                        lang=lang,
                    )
                    self._schedule_pending_action(
                        {
                            "kind": "recover",
                            "bot": bot,
                            "chat_id": chat_for_pin,
                            "msg_id": msg_id,
                            "text": rec_text,
                            "keep_sec": keep_sec,
                            "delete_msg": self.config.delete_on_recover,
                        },
                        delay=wait_rem + 1.0,
                        now=now,
                    )
                return "deferred"

            # 独立 Bot FloodWait 退避期内不打 API
            if now < self.pin_backoff_until:
                return "noop"

            # 情况 A：处于恢复保留期（recovering）
            if self.phase == "recovering":
                if desired == "idle":
                    # 虚拟时钟或定时到期兜底清理
                    if self._recover_deadline > 0 and now >= self._recover_deadline:
                        msg_id = self.pinned_msg_id
                        chat_for_pin = self.pinned_chat_id or target_chat
                        self._cancel_recover_task()
                        if msg_id and not self.pin_degraded:
                            await self._unpin_and_delete(bot, chat_for_pin, msg_id)
                        self._clear_episode_state()
                        return "unpinned"
                    return "noop"
                # 保留期内再次触发限速：立即取消清理定时器并原地 edit 复用置顶卡
                self._cancel_recover_task()
                text = self._render_active_text(
                    desired, flood_snapshot=fw, throttle_snapshot=th, now=now, lang=lang
                )
                started_at = (
                    float(fw.get("started_at", 0.0) or 0.0)
                    if desired == "flood"
                    else float(th.get("since", 0.0) or 0.0)
                ) or now
                if self.pinned_msg_id and not self.pin_degraded:
                    chat_for_pin = self.pinned_chat_id or target_chat
                    res = await self._edit_existing(bot, chat_for_pin, self.pinned_msg_id, text)
                    if res in ("ok", "unchanged"):
                        self.phase = desired
                        self.active_trigger_reason = new_trigger
                        self.episode_started_at = started_at
                        return "edited"
                    if res == "gated":
                        return "noop"
                    if res == "deleted":
                        self._clear_episode_state()
                        return await self._send_and_pin(
                            bot,
                            target_chat,
                            text,
                            desired_phase=desired,
                            trigger_reason=new_trigger,
                            started_at=started_at,
                        )
                    return "error"
                self._clear_episode_state()
                return await self._send_and_pin(
                    bot,
                    target_chat,
                    text,
                    desired_phase=desired,
                    trigger_reason=new_trigger,
                    started_at=started_at,
                )

            # 情况 B：从 idle 进入限速
            if self.phase == "idle":
                if desired == "idle":
                    return "noop"
                text = self._render_active_text(
                    desired, flood_snapshot=fw, throttle_snapshot=th, now=now, lang=lang
                )
                started_at = (
                    float(fw.get("started_at", 0.0) or 0.0)
                    if desired == "flood"
                    else float(th.get("since", 0.0) or 0.0)
                ) or now
                return await self._send_and_pin(
                    bot,
                    target_chat,
                    text,
                    desired_phase=desired,
                    trigger_reason=new_trigger,
                    started_at=started_at,
                )

            # 情况 C：当前已在限速态（silent 或 flood）
            # C1: 稳态无变化 -> 严格 no-op（不做周期性 edit！）
            if desired == self.phase and (
                desired != "silent" or new_trigger == self.active_trigger_reason
            ):
                return "noop"

            # C2: 内部升级 / 降级 / 静默原因变化 -> 原地 edit 一次（受全局编辑闸门约束）
            if desired in ("silent", "flood"):
                text = self._render_active_text(
                    desired, flood_snapshot=fw, throttle_snapshot=th, now=now, lang=lang
                )
                if self.pin_degraded:
                    # 方案 C 已降级本轮不再尝试 pin，只尽力原地 edit 已发出的普通消息或更新状态
                    if self.pinned_msg_id:
                        chat_for_pin = self.pinned_chat_id or target_chat
                        await self._edit_existing(bot, chat_for_pin, self.pinned_msg_id, text)
                    self.phase = desired
                    self.active_trigger_reason = new_trigger
                    return "edited"

                if self.pinned_msg_id:
                    chat_for_pin = self.pinned_chat_id or target_chat
                    res = await self._edit_existing(bot, chat_for_pin, self.pinned_msg_id, text)
                    if res in ("ok", "unchanged"):
                        self.phase = desired
                        self.active_trigger_reason = new_trigger
                        return "edited"
                    if res == "gated":
                        return "noop"
                    if res == "deleted":
                        # 用户手动删除了置顶卡 -> 自动重建并重新置顶
                        old_start = self.episode_started_at or now
                        self._clear_episode_state()
                        return await self._send_and_pin(
                            bot,
                            target_chat,
                            text,
                            desired_phase=desired,
                            trigger_reason=new_trigger,
                            started_at=old_start,
                        )
                    return "error"

                started_at = self.episode_started_at or now
                return await self._send_and_pin(
                    bot,
                    target_chat,
                    text,
                    desired_phase=desired,
                    trigger_reason=new_trigger,
                    started_at=started_at,
                )

            # C3: 恢复（desired == "idle"）
            if self.pin_degraded:
                # 方案 C 降级消息作为普通告警留痕，不撤顶、不删除
                self._clear_episode_state()
                return "cleared_degraded"

            if not self.pinned_msg_id:
                self._clear_episode_state()
                return "noop"

            msg_id = self.pinned_msg_id
            chat_for_pin = self.pinned_chat_id or target_chat
            keep_sec = max(0, int(self.config.keep_after_recover_sec))

            if keep_sec <= 0:
                await self._unpin_and_delete(bot, chat_for_pin, msg_id)
                self._clear_episode_state()
                return "unpinned"

            duration_sec = (
                max(0.0, now - self.episode_started_at) if self.episode_started_at > 0 else 0.0
            )
            rec_text = render_pin_recovered(
                duration_sec=duration_sec,
                avg_kbps=exit_avg_kbps,
                keep_sec=keep_sec,
                lang=lang,
            )
            res = await self._edit_existing(bot, chat_for_pin, msg_id, rec_text)
            if res == "deleted":
                self._clear_episode_state()
                return "unpinned"
            if res == "gated":
                retry_delay = (
                    self._edit_gate.retry_after(chat_for_pin, now=now)
                    if self._edit_gate is not None
                    else 5.0
                ) + 1.0
                self._schedule_pending_action(
                    {
                        "kind": "recover",
                        "bot": bot,
                        "chat_id": chat_for_pin,
                        "msg_id": msg_id,
                        "text": rec_text,
                        "keep_sec": keep_sec,
                        "delete_msg": self.config.delete_on_recover,
                    },
                    delay=retry_delay,
                    now=now,
                )
                return "deferred"
            self._cancel_pending_action_task()
            self.phase = "recovering"
            self.active_trigger_reason = ""
            self._schedule_delayed_cleanup(bot, chat_for_pin, msg_id, keep_sec)
            return "recovering"

    async def shutdown(
        self,
        bot: Any = None,
        *,
        cleanup_active_pin: bool = False,
        timeout: float = 3.0,
    ) -> None:
        """优雅关闭清理：取消挂起延迟清理定时器；若处于恢复过渡态或显式要求清理则有界撤顶。"""
        async with self._get_lock():
            was_recovering = self.phase == "recovering"
            msg_id = self.pinned_msg_id
            chat_id = self.pinned_chat_id
            degraded = self.pin_degraded
            self._cancel_recover_task()
            self._cancel_pending_action_task()

            should_cleanup = (
                bot is not None
                and msg_id > 0
                and chat_id > 0
                and not degraded
                and (was_recovering or cleanup_active_pin)
            )
            if should_cleanup:
                try:
                    await self._unpin_and_delete(bot, chat_id, msg_id, timeout=timeout)
                except Exception as exc:
                    logger.debug(f"[THROTTLE_PIN] shutdown cleanup ignored: {exc}")
                self._clear_episode_state()


# Process-wide singleton shared across bot, media_downloader, and pyrogram_extension
throttle_pin_manager = ThrottlePinManager()
