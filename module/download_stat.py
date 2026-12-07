"""Download Stat — live runtime metrics + thin facade over module.storage.

High-frequency transient metrics (down_byte, speed, eta, heartbeat, throttle_state)
stay strictly in memory protected by a single threading.RLock().
Persistent state (completed history, failed downloads, paused markers, chat titles)
is delegated to module.storage.get_storage() so both File and PostgreSQL backends
behave consistently without ever writing to PG inside Pyrogram progress callbacks.
"""

from __future__ import annotations

import asyncio
import logging
import os
import threading
import time
from collections import deque
from enum import Enum
from typing import Iterable, Optional, Sequence

try:
    from loguru import logger
except ImportError:  # pragma: no cover - stdlib fallback for unit tests
    logger = logging.getLogger("module.download_stat")  # type: ignore[assignment]

try:
    from pyrogram import Client
except ImportError:  # pragma: no cover - stdlib fallback for unit tests
    Client = object  # type: ignore[assignment,misc]

from module.app import TaskNode
from module.runtime import runtime
from module.storage import get_storage
from module.storage.base import safe_int
from module.throttle import global_throttle_state
from utils.format import format_byte


class DownloadState(Enum):
    """Download state"""

    Downloading = 1
    StopDownload = 2


# Unified reentrant lock protecting all in-memory state:
# _download_result / _paused_tasks / _cancelled_tasks /
# _chat_titles / _task_heartbeat / _task_id_heartbeat / _throttle_state.
# Rules: NEVER await and NEVER perform disk/DB I/O while holding _sync_lock.
_sync_lock = threading.RLock()

_download_result: dict = {}
_active_download_keys: set = set()  # set[(cid, mid)] of incomplete, non-placeholder entries
_dr_fingerprint: dict = {}          # cid -> (id(messages_dict), len(messages_dict)) for O(chats) drift detection
_task_speed_baselines: dict = {}    # (cid, mid) -> (baseline_byte, baseline_time) one-shot anchor for resume
_task_speed_samples: dict = {}      # (cid, mid) -> deque[(timestamp, down_byte)] for rolling throughput
_download_state: DownloadState = DownloadState.Downloading
_paused_tasks: set = set()
_downloads_loaded: bool = False

# Per-task live display speed parameters (display-only; never used for rate-limit V3).
# The UI displays actual throughput over a rolling window of observed byte samples,
# not a single chunk's delta and not a global EMA.  10 seconds is long enough to
# span two 256 KiB callbacks on a slow (~30 KB/s) task and short enough that a
# stalled task falls to zero promptly.
_TASK_SPEED_MIN_DT_SEC: float = 0.005
_TASK_SPEED_WINDOW_SEC: float = 10.0
_TASK_SPEED_SAMPLE_MAX: int = 120


def _calc_chunk_speed(delta_bytes: int, elapsed_sec: float) -> int:
    """Compute per-chunk integer bytes/sec directly from byte delta / elapsed time."""
    if delta_bytes <= 0 or elapsed_sec <= 0.0:
        return 0
    return max(0, int(delta_bytes / max(elapsed_sec, _TASK_SPEED_MIN_DT_SEC)))


def _clear_task_speed_samples_locked(cid: str, mid: str) -> None:
    """Drop rolling throughput samples for one task (caller must hold _sync_lock)."""
    _task_speed_samples.pop((_norm_id(cid), _norm_id(mid)), None)


def _record_task_speed_sample_locked(cid: str, mid: str, down_byte: int, now: float) -> None:
    """Append one real progress observation for rolling throughput (caller holds _sync_lock)."""
    key = (_norm_id(cid), _norm_id(mid))
    if not key[0] or not key[1]:
        return
    samples = _task_speed_samples.get(key)
    if samples is None:
        samples = deque()
        _task_speed_samples[key] = samples
    try:
        byte_val = max(0, int(down_byte or 0))
    except (TypeError, ValueError):
        byte_val = 0
    ts = float(now)
    # A restarted/resumed task can report a lower byte offset; discard the stale
    # tail instead of producing a negative rate.
    if samples and byte_val < samples[-1][1]:
        samples.clear()
    samples.append((ts, byte_val))
    cutoff = ts - _TASK_SPEED_WINDOW_SEC
    while samples and samples[0][0] < cutoff:
        samples.popleft()
    while len(samples) > _TASK_SPEED_SAMPLE_MAX:
        samples.popleft()


def _rolling_task_speed_locked(entry: Optional[dict], *, cid: str, mid: str, now: float) -> int:
    """Actual throughput over the recent observation window (caller holds _sync_lock).

    This is a rolling byte/time measurement, not an EMA and not a single chunk's
    instantaneous delta. It uses only bytes actually reported by Pyrogram progress
    callbacks, so it never invents traffic between callbacks.
    """
    key = (_norm_id(cid), _norm_id(mid))
    samples = _task_speed_samples.get(key)
    if samples is not None:
        cutoff = now - _TASK_SPEED_WINDOW_SEC
        while samples and samples[0][0] < cutoff:
            samples.popleft()
        if len(samples) >= 2:
            first_ts, first_byte = samples[0]
            last_ts, last_byte = samples[-1]
            dt = last_ts - first_ts
            delta = last_byte - first_byte
            if dt > 0.0 and delta > 0:
                return max(0, int(delta / dt))
            return 0
        if len(samples) == 1:
            # One point is not a throughput window yet. Keep the per-chunk value
            # only while it is fresh; otherwise there is no current rate.
            if now - samples[0][0] >= _TASK_SPEED_WINDOW_SEC:
                return 0
            try:
                return max(0, int(entry.get("download_speed", 0) or 0))
            except (TypeError, ValueError):
                return 0
        return 0
    # Legacy snapshots / tests without sample history fall back to the stored
    # per-chunk value, still guarded by its last update timestamp.
    try:
        raw = max(0, int(entry.get("download_speed", 0) or 0))
    except (TypeError, ValueError):
        return 0
    if raw <= 0:
        return 0
    try:
        end_ts = float(entry.get("end_time", 0) or 0)
    except (TypeError, ValueError):
        end_ts = 0.0
    if end_ts > 0.0 and (now - end_ts) >= _TASK_SPEED_WINDOW_SEC:
        return 0
    return raw


# L-04(3): Cancelled incomplete tasks with timestamp TTL (7 days) to prevent unbounded growth
_CANCELLED_TASK_TTL = 7 * 24 * 3600
_CANCELLED_TASK_MAX = 5000
_cancelled_tasks: dict = {}  # key (str) -> cancel timestamp (float)

_chat_titles: dict = {}  # chat_id (str) -> chat_title in-memory mirror

# 任务进度心跳 — 每次 Pyrogram 进度回调/pickup/退避更新
# S-11: 同时维护 composite_key (chat_id_msg_id) 和 task_id 维度聚合心跳
_task_heartbeat: dict = {}      # composite_key -> last heartbeat timestamp
_task_id_heartbeat: dict = {}   # str(task_id) -> last heartbeat timestamp
_TASK_HEARTBEAT_TIMEOUT = 300


def _is_active_entry(entry: Optional[dict]) -> bool:
    """Return True iff entry is an active (incomplete, non-placeholder, valid-size) download."""
    if not isinstance(entry, dict):
        return False
    try:
        total_size = int(entry.get("total_size", 0) or 0)
        down_byte = int(entry.get("down_byte", 0) or 0)
    except (TypeError, ValueError):
        return False
    # Exclude invalid size (<=0), placeholder (total_size<=1), and completed entries
    if total_size <= 1:
        return False
    if down_byte >= total_size:
        return False
    return True


def _record_dr_fingerprint_locked(cid: Optional[str] = None) -> None:
    """Keep _dr_fingerprint synchronized with _download_result (caller must hold _sync_lock)."""
    if cid is None:
        _dr_fingerprint.clear()
        for k, msgs in _download_result.items():
            if isinstance(msgs, dict):
                _dr_fingerprint[k] = (id(msgs), len(msgs))
        return
    msgs = _download_result.get(cid)
    if isinstance(msgs, dict):
        _dr_fingerprint[cid] = (id(msgs), len(msgs))
    else:
        _dr_fingerprint.pop(cid, None)


def _sync_active_keys_if_needed_locked() -> None:
    """Rebuild _active_download_keys ONLY if _download_result was mutated externally.

    In normal runtime every mutation goes through download_stat APIs, so this check
    is O(num_chats) and avoids scanning thousands of completed history records.
    """
    if len(_dr_fingerprint) == len(_download_result):
        matched = True
        for cid, msgs in _download_result.items():
            if not isinstance(msgs, dict) or _dr_fingerprint.get(cid) != (id(msgs), len(msgs)):
                matched = False
                break
        if matched:
            return
    _active_download_keys.clear()
    _dr_fingerprint.clear()
    for cid, msgs in _download_result.items():
        if not isinstance(msgs, dict):
            continue
        _dr_fingerprint[cid] = (id(msgs), len(msgs))
        for mid, val in msgs.items():
            if _is_active_entry(val):
                _active_download_keys.add((cid, mid))


def _is_task_cancelled_locked(key, now: float) -> bool:
    if key is None or key == "":
        return False
    key_str = str(key)
    ts = _cancelled_tasks.get(key_str)
    if ts is None:
        return False
    if now - ts > _CANCELLED_TASK_TTL:
        _cancelled_tasks.pop(key_str, None)
        return False
    return True


def _entry_effective_speed_locked(
    entry: Optional[dict],
    *,
    cid: str = "",
    mid: str = "",
    now: Optional[float] = None,
    stale_sec: float = 0.0,
) -> int:
    """Return actual throughput (bytes/sec) for one active task (caller holds _sync_lock).

    The rolling window uses real Pyrogram progress samples.  It is not a global
    EMA; total speed is the exact integer sum of this function across active tasks.
    Completed / placeholder / paused / cancelled entries always return 0.
    """
    if _download_state == DownloadState.StopDownload:
        return 0
    if not _is_active_entry(entry):
        return 0
    ts_now = time.time() if now is None else float(now)
    composite_key = f"{cid}_{mid}" if (cid and mid) else ""
    tid = str(entry.get("task_id", "") or "")
    tid_display = str(entry.get("task_id_display", "") or "")
    if (
        (composite_key and composite_key in _paused_tasks)
        or (tid and tid in _paused_tasks)
        or (tid_display and tid_display in _paused_tasks)
    ):
        return 0
    if (
        (composite_key and _is_task_cancelled_locked(composite_key, ts_now))
        or (tid and _is_task_cancelled_locked(tid, ts_now))
        or (tid_display and _is_task_cancelled_locked(tid_display, ts_now))
    ):
        return 0
    return _rolling_task_speed_locked(entry, cid=cid, mid=mid, now=ts_now)


def get_entry_download_speed(
    entry: Optional[dict],
    *,
    chat_id="",
    msg_id="",
    now: Optional[float] = None,
    stale_sec: float = 0.0,
) -> int:
    """Return the task's live download speed (bytes/sec) for an entry.

    Shared by WebUI /get_download_list and get_total_download_speed() so total speed
    strictly equals the sum of displayed per-task speeds.
    """
    cid = _norm_id(chat_id)
    mid = _norm_id(msg_id)
    with _sync_lock:
        return _entry_effective_speed_locked(
            entry, cid=cid, mid=mid, now=now, stale_sec=stale_sec
        )


def reset_task_speed_baseline(
    chat_id,
    msg_id,
    baseline_byte: int = 0,
    now: Optional[float] = None,
) -> None:
    """Anchor a task's speed baseline before resuming from a .temp offset.

    Ensures existing .temp bytes are never counted as a speed spike while allowing
    the very first resumed chunk to report its true delta/time download rate.
    """
    cid = _norm_id(chat_id)
    mid = _norm_id(msg_id)
    if not cid or not mid:
        return
    ts_now = time.time() if now is None else float(now)
    with _sync_lock:
        _task_speed_baselines[(cid, mid)] = (max(0, int(baseline_byte or 0)), ts_now)
        _task_speed_samples[(cid, mid)] = deque([(ts_now, max(0, int(baseline_byte or 0)))])
        entry = _download_result.get(cid, {}).get(mid)
        if entry is not None:
            entry["download_speed"] = 0
            entry["each_second_total_download"] = 0


def zero_task_download_speed(chat_id, msg_id) -> None:
    """Immediately zero a task's in-memory download_speed and clear any pending baseline."""
    cid = _norm_id(chat_id)
    mid = _norm_id(msg_id)
    if not cid or not mid:
        return
    with _sync_lock:
        _task_speed_baselines.pop((cid, mid), None)
        _task_speed_samples.pop((cid, mid), None)
        entry = _download_result.get(cid, {}).get(mid)
        if entry is not None:
            entry["download_speed"] = 0
            entry["each_second_total_download"] = 0


def _norm_id(v) -> str:
    """Normalize chat_id / msg_id to canonical str key so loaded history and runtime match (M-01)."""
    if v is None:
        return ""
    return str(v).strip()


def _prune_cancelled_tasks_locked(now: Optional[float] = None):
    """Evict expired entries from _cancelled_tasks (caller must hold _sync_lock)."""
    if not _cancelled_tasks:
        return
    ts_now = time.time() if now is None else now
    cutoff = ts_now - _CANCELLED_TASK_TTL
    expired = [k for k, ts in _cancelled_tasks.items() if ts < cutoff]
    for k in expired:
        _cancelled_tasks.pop(k, None)
    if len(_cancelled_tasks) > _CANCELLED_TASK_MAX:
        excess = len(_cancelled_tasks) - _CANCELLED_TASK_MAX
        oldest = sorted(_cancelled_tasks.items(), key=lambda kv: kv[1])[:excess]
        for k, _ in oldest:
            _cancelled_tasks.pop(k, None)


def is_task_cancelled(key) -> bool:
    """Check whether a task key is in the active cancelled set (respecting TTL)."""
    if key is None or key == "":
        return False
    key_str = str(key)
    with _sync_lock:
        ts = _cancelled_tasks.get(key_str)
        if ts is None:
            return False
        if time.time() - ts > _CANCELLED_TASK_TTL:
            _cancelled_tasks.pop(key_str, None)
            return False
        return True


def mark_task_cancelled(*keys):
    """Mark one or more task keys as cancelled with current timestamp."""
    now = time.time()
    with _sync_lock:
        _prune_cancelled_tasks_locked(now)
        for key in keys:
            if key is not None and str(key) != "":
                key_str = str(key)
                _cancelled_tasks[key_str] = now
                if "_" in key_str:
                    raw_cid, raw_mid = key_str.rsplit("_", 1)
                    _task_speed_baselines.pop((_norm_id(raw_cid), _norm_id(raw_mid)), None)
    global_throttle_state.unregister_task(*keys)


def clear_cancelled_task(*keys):
    """Remove one or more task keys from the cancelled set (called on retry/requeue)."""
    with _sync_lock:
        for key in keys:
            if key is not None and str(key) != "":
                _cancelled_tasks.pop(str(key), None)


def prune_stale_cancelled(since_ts, *keys):
    """Drop cancellation markers older than since_ts for the given keys.

    A successfully claimed task proves these keys refer to a live instance;
    markers stamped before the claim belong to a previous (already deleted)
    instance — e.g. the message was cancelled long ago and is now being
    re-downloaded as a new task. Keeping them would abort the fresh task at
    handoff or kill it mid-download (update_download_status cancel check).
    Markers created *after* since_ts (real delete during fetch) survive.
    """
    if not since_ts:
        return
    with _sync_lock:
        for key in keys:
            if key is None or str(key) == "":
                continue
            ts = _cancelled_tasks.get(str(key))
            if ts is not None and ts < since_ts:
                _cancelled_tasks.pop(str(key), None)


def has_active_download() -> bool:
    """O(1) check: 是否存在真实在跑的下载任务（非暂停/非取消/非占位）。"""
    try:
        return global_throttle_state.has_active_tasks(
            global_paused=(_download_state == DownloadState.StopDownload)
        )
    except Exception:
        return False


def get_throttle_snapshot() -> dict:
    """O(1) thread-safe snapshot of global silent-throttle V2 state."""
    return global_throttle_state.get_snapshot()


def get_download_result() -> dict:
    """get global download result"""
    return _download_result


def snapshot_download_result() -> dict:
    """Return a thread-safe shallow-cloned snapshot of _download_result."""
    with _sync_lock:
        return {
            chat_id: {msg_id: dict(val) for msg_id, val in messages.items()}
            for chat_id, messages in _download_result.items()
        }


def snapshot_failed_downloads() -> list:
    """Return a thread-safe snapshot list of failed downloads via active storage backend."""
    rows, _ = get_storage().list_failed(offset=0, limit=0)
    return [r.to_legacy_failed_dict() for r in rows]


def get_completed_count() -> int:
    """Return count of completed downloads via active storage backend."""
    return get_storage().count_completed()


def ensure_placeholder(
    chat_id,
    msg_id: int,
    task_id,
    task_id_display: str = "",
    source_chat_title: str = "",
    source_chat_id=0,
    source_message_id: int = 0,
) -> bool:
    """Create a placeholder entry in _download_result under _sync_lock if absent
    (or if an existing entry is already completed and is being re-downloaded).

    Returns True if a new placeholder was inserted, False if an active entry already existed.
    """
    now = time.time()
    cid = _norm_id(chat_id)
    mid = _norm_id(msg_id)
    with _sync_lock:
        if cid not in _download_result:
            _download_result[cid] = {}
        existing = _download_result[cid].get(mid)
        if existing is not None:
            ex_total = existing.get("total_size", 0)
            ex_down = existing.get("down_byte", 0)
            is_completed = ex_total > 0 and ex_down >= ex_total
            if not is_completed:
                return False
        _download_result[cid][mid] = {
            "down_byte": 0,
            "total_size": 1,  # Non-zero so web.py doesn't hide this entry
            "progress": 0,
            "file_name": "获取文件信息中...",
            "start_time": now,
            "end_time": now,
            "download_speed": 0,
            "each_second_total_download": 0,
            "task_id": task_id,
            "task_id_display": task_id_display or str(task_id),
            "source_chat_title": source_chat_title,
            "source_chat_id": source_chat_id or chat_id,
            "source_message_id": source_message_id or msg_id,
        }
        _active_download_keys.discard((cid, mid))
        _task_speed_baselines.pop((cid, mid), None)
        _task_speed_samples.pop((cid, mid), None)
        _record_dr_fingerprint_locked(cid)
    global_throttle_state.register_active_task(
        f"{cid}_{mid}",
        task_id=task_id,
        total_size=1,
        initial_offset=0,
        now=now,
    )
    return True


def clear_completed_downloads() -> int:
    """Clear all completed download records from memory and active storage backend."""
    with _sync_lock:
        for chat_id, messages in list(_download_result.items()):
            for msg_id, value in list(messages.items()):
                total_size = value.get("total_size", 0)
                down_byte = value.get("down_byte", 0)
                if total_size > 0 and down_byte >= total_size:
                    del _download_result[chat_id][msg_id]
                    _active_download_keys.discard((chat_id, msg_id))
                    _task_speed_baselines.pop((chat_id, msg_id), None)
            if chat_id in _download_result and not _download_result[chat_id]:
                del _download_result[chat_id]
        _record_dr_fingerprint_locked()
    return get_storage().clear_completed()


def get_total_download_speed(now: Optional[float] = None, stale_sec: float = 0.0) -> int:
    """Return the exact integer sum of live per-task speeds across active tasks (bytes/sec).

    Excludes completed, placeholder (total_size <= 1), invalid-size, paused,
    cancelled, and stale (no progress >= stale_sec) entries. Uses the exact same
    per-task speed calculation as WebUI /get_download_list (no global smoothing).
    """
    if _download_state == DownloadState.StopDownload:
        return 0
    ts_now = time.time() if now is None else float(now)
    total = 0
    with _sync_lock:
        _sync_active_keys_if_needed_locked()
        stale_keys = []
        for key in _active_download_keys:
            cid, mid = key
            msgs = _download_result.get(cid)
            if not msgs or mid not in msgs:
                stale_keys.append(key)
                continue
            entry = msgs[mid]
            if not _is_active_entry(entry):
                stale_keys.append(key)
                continue
            total += _entry_effective_speed_locked(
                entry,
                cid=cid,
                mid=mid,
                now=ts_now,
                stale_sec=stale_sec,
            )
        for key in stale_keys:
            _active_download_keys.discard(key)
            _task_speed_baselines.pop(key, None)
    return int(total)


def get_download_state() -> DownloadState:
    """get download state"""
    return _download_state


# pylint: disable = W0603
def set_download_state(state: DownloadState):
    """set download state"""
    global _download_state
    _download_state = state
    if state == DownloadState.StopDownload:
        with _sync_lock:
            _sync_active_keys_if_needed_locked()
            _task_speed_baselines.clear()
            for cid, mid in list(_active_download_keys):
                entry = _download_result.get(cid, {}).get(mid)
                if entry is not None:
                    entry["download_speed"] = 0
                    entry["each_second_total_download"] = 0


def is_task_paused(task_id) -> bool:
    """Check if a specific task is paused (O(1) in-memory mirror, safe inside progress callback)."""
    if task_id is None or task_id == "":
        return False
    with _sync_lock:
        return str(task_id) in _paused_tasks


def clear_task_heartbeat(composite_key: str):
    """清除单消息心跳记录（任务完成/失败/取消时调用）"""
    if not composite_key:
        return
    with _sync_lock:
        _task_heartbeat.pop(composite_key, None)


def clear_task_id_heartbeat(task_id):
    """清除 task_id 维度聚合心跳记录（TaskNode 移除时调用）"""
    if task_id is None or task_id == "":
        return
    with _sync_lock:
        _task_id_heartbeat.pop(str(task_id), None)


def touch_task_heartbeat(composite_key: str, task_id=None):
    """Touch heartbeat timestamp for composite_key and (if provided) task_id."""
    now = time.time()
    with _sync_lock:
        if composite_key:
            _task_heartbeat[composite_key] = now
        if task_id is not None and str(task_id) != "":
            _task_id_heartbeat[str(task_id)] = now


def get_task_heartbeat_age(composite_key: str) -> float:
    """返回单消息距上次心跳的秒数。无记录返回 -1。"""
    with _sync_lock:
        ts = _task_heartbeat.get(composite_key)
    if ts is None:
        return -1.0
    return max(0.0, time.time() - ts)


def get_task_heartbeat_age_for_task(
    task_id,
    chat_id=None,
    message_ids: Optional[Iterable] = None,
) -> float:
    """S-11: 按 task_id 维度聚合心跳，兼容单消息和批量一对多任务。无记录返回 -1。"""
    latest_ts = None
    tid_str = str(task_id) if task_id is not None and str(task_id) != "" else ""
    with _sync_lock:
        if tid_str:
            ts = _task_id_heartbeat.get(tid_str)
            if ts is not None:
                latest_ts = ts
        if chat_id is not None and message_ids:
            for mid in message_ids:
                ts = _task_heartbeat.get(f"{chat_id}_{mid}")
                if ts is not None and (latest_ts is None or ts > latest_ts):
                    latest_ts = ts
    if latest_ts is None:
        return -1.0
    return max(0.0, time.time() - latest_ts)


def pause_task(task_id) -> bool:
    """Pause a specific download task by task_id and immediately zero its speed.

    V2: Pausing marks the task paused in GlobalThrottleState without clearing
    global THROTTLED state (retained across idle_grace_sec).
    """
    task_id_str = str(task_id)
    extra_keys = set()
    with _sync_lock:
        _paused_tasks.add(task_id_str)
        zeroed = False
        if "_" in task_id_str:
            raw_cid, raw_mid = task_id_str.rsplit("_", 1)
            ncid, nmid = _norm_id(raw_cid), _norm_id(raw_mid)
            _task_speed_baselines.pop((ncid, nmid), None)
            entry = _download_result.get(ncid, {}).get(nmid)
            if entry is not None:
                entry["download_speed"] = 0
                entry["each_second_total_download"] = 0
                if entry.get("task_id"):
                    extra_keys.add(str(entry["task_id"]))
                zeroed = True
        if not zeroed:
            for chat_id, messages in _download_result.items():
                for msg_id, value in messages.items():
                    composite_key = f"{chat_id}_{msg_id}"
                    if composite_key == task_id_str or str(value.get("task_id", "")) == task_id_str:
                        value["download_speed"] = 0
                        value["each_second_total_download"] = 0
                        _task_speed_baselines.pop((chat_id, msg_id), None)
                        extra_keys.add(composite_key)
                        if value.get("task_id"):
                            extra_keys.add(str(value["task_id"]))
        _paused_tasks.update(extra_keys)
    global_throttle_state.mark_task_paused(task_id_str, *extra_keys)
    try:
        get_storage().pause_task(task_id_str)
    except Exception as e:
        logger.warning(f"Failed to persist pause_task({task_id_str}): {e}")
    return True


def resume_task(task_id) -> bool:
    """Resume a specific download task by task_id.

    V2: Resuming refreshes the task's warmup timer (resumed_at = now) without
    clearing global THROTTLED state.
    """
    task_id_str = str(task_id)
    alias_keys = {task_id_str}
    try:
        rec = get_storage().find_task(
            task_id_str,
            allowed_statuses=("pending", "fetching", "downloading", "interrupted"),
        )
        if rec is not None:
            if rec.composite_key:
                alias_keys.add(rec.composite_key)
            if rec.effective_task_id is not None:
                alias_keys.add(str(rec.effective_task_id))
            if rec.display_id:
                alias_keys.add(str(rec.display_id))
    except Exception:
        pass

    removed_mem = False
    linked_keys = set(alias_keys)
    with _sync_lock:
        for k in alias_keys:
            if k in _paused_tasks:
                _paused_tasks.discard(k)
                removed_mem = True
        # Also remove linked composite_key / task_id mirrors in _download_result
        for chat_id, messages in _download_result.items():
            for msg_id, value in messages.items():
                composite_key = f"{chat_id}_{msg_id}"
                val_tid = str(value.get("task_id", ""))
                if composite_key in alias_keys or (val_tid and val_tid in alias_keys):
                    linked_keys.add(composite_key)
                    if val_tid:
                        linked_keys.add(val_tid)
                    if composite_key in _paused_tasks:
                        _paused_tasks.discard(composite_key)
                        removed_mem = True
                    if val_tid and val_tid in _paused_tasks:
                        _paused_tasks.discard(val_tid)
                        removed_mem = True

    removed_store = False
    try:
        removed_store = get_storage().resume_task(task_id_str)
    except Exception as e:
        logger.warning(f"Failed to persist resume_task({task_id_str}): {e}")
    if removed_mem or removed_store:
        global_throttle_state.mark_task_resumed(*linked_keys)
    return removed_mem or removed_store


def delete_task(
    task_id,
    *,
    allowed_statuses: Optional[Sequence[str]] = None,
) -> bool:
    """Delete a specific task from download results and active storage backend.

    L-04(3): Only mark _cancelled_tasks when deleting an INCOMPLETE task so
    deleting completed history never blocks future re-downloads of the same message.
    S4: When allowed_statuses is provided, restrict both in-memory and storage deletion
    so deleting a completed/failed record never kills an active download for the same message.
    """
    task_id_str = str(task_id)
    allowed = set(allowed_statuses) if allowed_statuses is not None else None
    allow_active_mem = allowed is None or bool(allowed & {"fetching", "downloading"})
    allow_completed_mem = allowed is None or "completed" in allowed
    found_mem = False
    with _sync_lock:
        for chat_id, messages in list(_download_result.items()):
            for msg_id, value in list(messages.items()):
                composite_key = f"{chat_id}_{msg_id}"
                val_tid = str(value.get("task_id", ""))
                if composite_key == task_id_str or val_tid == task_id_str:
                    total_size = value.get("total_size", 0)
                    down_byte = value.get("down_byte", 0)
                    is_complete = total_size > 0 and down_byte >= total_size
                    if is_complete and not allow_completed_mem:
                        continue
                    if not is_complete and not allow_active_mem:
                        continue
                    if not is_complete:
                        now = time.time()
                        _prune_cancelled_tasks_locked(now)
                        _cancelled_tasks[task_id_str] = now
                        _cancelled_tasks[composite_key] = now
                        if val_tid:
                            _cancelled_tasks[val_tid] = now
                        _paused_tasks.discard(task_id_str)
                        _paused_tasks.discard(composite_key)
                        if val_tid:
                            _paused_tasks.discard(val_tid)
                    del _download_result[chat_id][msg_id]
                    _active_download_keys.discard((chat_id, msg_id))
                    _task_speed_baselines.pop((chat_id, msg_id), None)
                    if not _download_result[chat_id]:
                        del _download_result[chat_id]
                    _record_dr_fingerprint_locked(chat_id)
                    found_mem = True
                    break
            if found_mem:
                break
    if found_mem:
        global_throttle_state.unregister_task(task_id_str)

    deleted_rec = get_storage().delete_task(task_id_str, allowed_statuses=allowed_statuses)
    if deleted_rec is not None and (allowed is None or bool(allowed & {"pending", "fetching", "downloading", "interrupted"})):
        unreg_keys = [task_id_str]
        with _sync_lock:
            if deleted_rec.status in ("pending", "fetching", "downloading"):
                now = time.time()
                _prune_cancelled_tasks_locked(now)
                _cancelled_tasks[task_id_str] = now
                if deleted_rec.composite_key:
                    _cancelled_tasks[deleted_rec.composite_key] = now
                    unreg_keys.append(deleted_rec.composite_key)
                if deleted_rec.effective_task_id is not None:
                    _cancelled_tasks[str(deleted_rec.effective_task_id)] = now
                    unreg_keys.append(str(deleted_rec.effective_task_id))
                if deleted_rec.display_id:
                    _cancelled_tasks[str(deleted_rec.display_id)] = now
                    unreg_keys.append(str(deleted_rec.display_id))
            _paused_tasks.discard(task_id_str)
            if deleted_rec.composite_key:
                _paused_tasks.discard(deleted_rec.composite_key)
            if deleted_rec.effective_task_id is not None:
                _paused_tasks.discard(str(deleted_rec.effective_task_id))
            if deleted_rec.display_id:
                _paused_tasks.discard(str(deleted_rec.display_id))
        global_throttle_state.unregister_task(*unreg_keys)
    deleted_store = deleted_rec is not None
    return found_mem or deleted_store


def delete_download_result_entry(chat_id, msg_id) -> bool:
    """Delete a specific entry from _download_result by (chat_id, msg_id)."""
    found = False
    was_complete = False
    cid = _norm_id(chat_id)
    mid = _norm_id(msg_id)
    with _sync_lock:
        if cid in _download_result and mid in _download_result[cid]:
            val = _download_result[cid][mid]
            total_size = val.get("total_size", 0)
            was_complete = total_size > 0 and val.get("down_byte", 0) >= total_size
            del _download_result[cid][mid]
            _active_download_keys.discard((cid, mid))
            _task_speed_baselines.pop((cid, mid), None)
            if not _download_result[cid]:
                del _download_result[cid]
            _record_dr_fingerprint_locked(cid)
            found = True
    global_throttle_state.unregister_task(f"{cid}_{mid}")
    if was_complete:
        get_storage().delete_completed_by_chat_msg(chat_id, msg_id)
    return found


def add_failed_download(
    chat_id,
    msg_id,
    task_id,
    file_name,
    error_message,
    total_size=0,
    source_link="",
    from_user_id="",
    internal_task_id=None,
    reply_message_id=0,
    reply_chat_id="",
):
    """Record a failed download via active storage backend.

    S4: Distinguish internal numeric task_id (internal_task_id) from display_id
    (task_id, e.g. '1204-5') so PG mark_failed() updates the exact primary key row
    instead of falling through when safe_int('1204-5') returns None.
    """
    cid_int = safe_int(chat_id, 0)
    if cid_int is None:
        cid_int = 0
    mid_int = safe_int(msg_id)
    db_task_id = safe_int(internal_task_id) if internal_task_id is not None else safe_int(task_id)
    kwargs = {}
    if reply_message_id:
        kwargs["reply_message_id"] = reply_message_id
    if reply_chat_id not in (None, "", 0):
        kwargs["reply_chat_id"] = reply_chat_id
    get_storage().mark_failed(
        task_id=db_task_id,
        chat_id=cid_int,
        msg_id=mid_int,
        display_id=str(task_id),
        file_name=file_name or "",
        error_message=error_message or "Unknown error",
        total_size=int(total_size or 0),
        source_link=source_link or "",
        from_user_id=from_user_id or "",
        **kwargs,
    )


def get_failed_downloads() -> list:
    """Get thread-safe snapshot list of failed downloads."""
    return snapshot_failed_downloads()


def set_chat_title(chat_id, title: str):
    """Cache chat title for a chat_id in memory and active storage backend."""
    if not title:
        return
    cid = str(chat_id)
    changed = False
    with _sync_lock:
        if _chat_titles.get(cid) != title:
            _chat_titles[cid] = title
            changed = True
    if changed:
        try:
            get_storage().set_chat_title(chat_id, title)
        except Exception as e:
            logger.warning(f"Failed to persist chat title for {chat_id}: {e}")


def get_chat_title(chat_id) -> str:
    """Get cached chat title, fallback to storage backend then chat_id string."""
    cid = str(chat_id)
    with _sync_lock:
        cached = _chat_titles.get(cid)
    if cached:
        return cached
    try:
        title = get_storage().get_chat_title(chat_id)
        if title and title != cid:
            with _sync_lock:
                _chat_titles[cid] = title
            return title
    except Exception:
        pass
    return cid


def remove_failed_download(task_id) -> bool:
    """Remove a failed download entry by task_id."""
    return get_storage().remove_failed(str(task_id))


def batch_delete_tasks(
    task_ids: list,
    *,
    allowed_statuses: Optional[Sequence[str]] = None,
) -> int:
    """Delete multiple tasks from download results and active storage backend."""
    task_id_set = {str(tid) for tid in task_ids}
    allowed = set(allowed_statuses) if allowed_statuses is not None else None
    allow_active_mem = allowed is None or bool(allowed & {"fetching", "downloading"})
    allow_completed_mem = allowed is None or "completed" in allowed
    deleted_mem = 0
    now = time.time()
    with _sync_lock:
        _prune_cancelled_tasks_locked(now)
        for chat_id, messages in list(_download_result.items()):
            for msg_id, value in list(messages.items()):
                composite_key = f"{chat_id}_{msg_id}"
                val_tid = str(value.get("task_id", ""))
                if composite_key in task_id_set or (val_tid and val_tid in task_id_set):
                    total_size = value.get("total_size", 0)
                    down_byte = value.get("down_byte", 0)
                    is_complete = total_size > 0 and down_byte >= total_size
                    if is_complete and not allow_completed_mem:
                        continue
                    if not is_complete and not allow_active_mem:
                        continue
                    if not is_complete:
                        _cancelled_tasks[composite_key] = now
                        if val_tid:
                            _cancelled_tasks[val_tid] = now
                        _paused_tasks.discard(composite_key)
                        if val_tid:
                            _paused_tasks.discard(val_tid)
                    del _download_result[chat_id][msg_id]
                    _active_download_keys.discard((chat_id, msg_id))
                    _task_speed_baselines.pop((chat_id, msg_id), None)
                    deleted_mem += 1
            if chat_id in _download_result and not _download_result[chat_id]:
                del _download_result[chat_id]
            _record_dr_fingerprint_locked(chat_id)

    deleted_records = get_storage().batch_delete(
        [str(t) for t in task_ids], allowed_statuses=allowed_statuses
    )
    if deleted_records and (allowed is None or bool(allowed & {"pending", "fetching", "downloading", "interrupted"})):
        with _sync_lock:
            now_del = time.time()
            _prune_cancelled_tasks_locked(now_del)
            for rec in deleted_records:
                if rec.status in ("pending", "fetching", "downloading"):
                    if rec.composite_key:
                        _cancelled_tasks[rec.composite_key] = now_del
                    if rec.effective_task_id is not None:
                        _cancelled_tasks[str(rec.effective_task_id)] = now_del
                    if rec.display_id:
                        _cancelled_tasks[str(rec.display_id)] = now_del
                if rec.composite_key:
                    _paused_tasks.discard(rec.composite_key)
                if rec.effective_task_id is not None:
                    _paused_tasks.discard(str(rec.effective_task_id))
                if rec.display_id:
                    _paused_tasks.discard(str(rec.display_id))
    if deleted_mem > 0 or deleted_records:
        unreg = list(task_id_set)
        for rec in deleted_records:
            if rec.composite_key:
                unreg.append(rec.composite_key)
            if rec.effective_task_id is not None:
                unreg.append(str(rec.effective_task_id))
        global_throttle_state.unregister_task(*unreg)
    deleted_store = len(deleted_records)
    return max(deleted_mem, deleted_store)


def record_completed_download(
    chat_id,
    msg_id,
    *,
    task_id=None,
    display_id: str = "",
    file_name: str = "",
    save_path: str = "",
    total_size: int = 0,
    chat_title: str = "",
    start_time: float = 0.0,
    end_time: float = 0.0,
) -> None:
    """Persist a verified, finalized download as completed (M7).

    Called ONLY after _check_download_finish() and _finalize_downloaded_file()
    have succeeded, always recording the real finalized save_path (never '****.mp4').
    """
    now = time.time()
    cid = _norm_id(chat_id)
    mid = _norm_id(msg_id)
    real_path = save_path or file_name or ""
    eff_end = float(end_time or now)

    with _sync_lock:
        existing = _download_result.get(cid, {}).get(mid)
        if existing is not None:
            if not start_time:
                start_time = float(existing.get("start_time") or now)
            if not display_id:
                display_id = str(existing.get("task_id_display") or "")
            if not chat_title:
                chat_title = str(existing.get("source_chat_title") or _chat_titles.get(cid, ""))
            if total_size <= 0:
                total_size = int(existing.get("total_size") or 0)
            if task_id is None:
                task_id = existing.get("task_id")
            if total_size > 0:
                existing["down_byte"] = total_size
                existing["total_size"] = total_size
                existing["progress"] = 100.0
            existing["download_speed"] = 0
            existing["each_second_total_download"] = 0
            existing["end_time"] = eff_end
            if real_path:
                existing["file_name"] = real_path
        else:
            if not chat_title:
                chat_title = _chat_titles.get(cid, "")
        _active_download_keys.discard((cid, mid))
        _task_speed_baselines.pop((cid, mid), None)

    # Unregister from active throttle tracking (never clears global THROTTLED state)
    global_throttle_state.unregister_task(f"{cid}_{mid}", task_id)

    try:
        get_storage().mark_completed(
            task_id,
            chat_id=safe_int(chat_id, 0) or 0,
            msg_id=safe_int(msg_id),
            display_id=display_id or "",
            file_name=real_path,
            save_path=real_path,
            total_size=int(total_size or 0),
            chat_title=chat_title or "",
            start_time=float(start_time or eff_end),
            end_time=eff_end,
        )
    except Exception as e:
        logger.warning(f"Failed to persist completed download (chat={chat_id} msg={msg_id}): {e}")


def batch_delete_failed(task_ids: list) -> int:
    """Delete multiple failed downloads. Returns count deleted."""
    return get_storage().batch_delete_failed([str(t) for t in task_ids])


async def update_download_status(
    down_byte: int,
    total_size: int,
    message_id: int,
    file_name: str,
    start_time: float,
    node: TaskNode,
    client: Client,
):
    """update_download_status — high-frequency callback, writes storage ONLY on completion."""
    cur_time = time.time()

    if node.is_stop_transmission:
        client.stop_transmission()

    cid = _norm_id(node.chat_id)
    mid = _norm_id(message_id)
    composite_key = f"{cid}_{mid}"

    # Check if this task has been cancelled (deleted from UI)
    if is_task_cancelled(composite_key) or is_task_cancelled(node.task_id):
        global_throttle_state.unregister_task(composite_key, node.task_id)
        client.stop_transmission()
        return

    # Check if this individual task is paused (O(1) in-memory mirror)
    _waited_in_pause = False
    if is_task_paused(composite_key) or is_task_paused(node.task_id):
        _waited_in_pause = True
        zero_task_download_speed(cid, mid)
        global_throttle_state.mark_task_paused(composite_key, node.task_id)
        while is_task_paused(composite_key) or is_task_paused(node.task_id):
            if node.is_stop_transmission or is_task_cancelled(composite_key) or is_task_cancelled(node.task_id):
                global_throttle_state.unregister_task(composite_key, node.task_id)
                client.stop_transmission()
                return
            await asyncio.sleep(1)
            touch_task_heartbeat(composite_key, task_id=node.task_id)
        cur_time = time.time()
        global_throttle_state.mark_task_resumed(composite_key, node.task_id, now=cur_time)

    if get_download_state() == DownloadState.StopDownload:
        _waited_in_pause = True
        zero_task_download_speed(cid, mid)
        while get_download_state() == DownloadState.StopDownload:
            if node.is_stop_transmission or is_task_cancelled(composite_key) or is_task_cancelled(node.task_id):
                global_throttle_state.unregister_task(composite_key, node.task_id)
                client.stop_transmission()
                return
            await asyncio.sleep(1)
            touch_task_heartbeat(composite_key, task_id=node.task_id)
        cur_time = time.time()
        global_throttle_state.mark_task_resumed(composite_key, node.task_id, now=cur_time)

    touch_task_heartbeat(composite_key, task_id=node.task_id)
    runtime.record_progress(cur_time)

    _placeholder_resolved = False

    with _sync_lock:
        if not _download_result.get(cid):
            _download_result[cid] = {}

        key = (cid, mid)
        existing = _download_result[cid].get(mid)
        _existing_completed = (
            existing is not None
            and existing.get("total_size", 0) > 0
            and existing.get("down_byte", 0) >= existing.get("total_size", 0)
        )
        _is_redownload = _existing_completed and (
            down_byte < total_size or str(existing.get("task_id", "")) != str(node.task_id)
        )

        if existing is not None and not _is_redownload:
            entry = existing
            last_download_byte = entry["down_byte"]
            last_time = entry["end_time"]
            if last_time <= 0:
                last_time = entry.get("start_time") or cur_time

            _prev_total = entry.get("total_size", 0)
            _placeholder_resolved = _prev_total <= 1 and total_size > 1
            resume_baseline = _task_speed_baselines.pop(key, None)

            if _waited_in_pause:
                download_speed = 0
                end_time = cur_time
            elif resume_baseline is not None and down_byte >= resume_baseline[0]:
                base_byte, base_time = resume_baseline
                delta_bytes = down_byte - base_byte
                if delta_bytes > 0:
                    dt = cur_time - base_time
                    download_speed = _calc_chunk_speed(delta_bytes, dt) if dt > 0.0 else 0
                    end_time = cur_time
                else:
                    download_speed = 0
                    end_time = cur_time if _placeholder_resolved else last_time
            elif last_download_byte == 0 and down_byte > 2 * 1024 * 1024:
                # Unanchored resume offset jump: avoid multi-MB temp offset spike
                download_speed = 0
                end_time = cur_time
            elif down_byte < last_download_byte:
                # Restarted from scratch (or lower offset)
                if down_byte > 2 * 1024 * 1024:
                    download_speed = 0
                    end_time = cur_time
                else:
                    base_t = start_time if (0 < start_time < cur_time) else cur_time
                    delta_bytes = max(0, down_byte)
                    dt = cur_time - base_t
                    download_speed = _calc_chunk_speed(delta_bytes, dt) if dt > 0.0 else 0
                    end_time = cur_time if delta_bytes > 0 else last_time
            else:
                # Normal chunk progress: direct delta / elapsed on every chunk callback
                delta_bytes = max(0, down_byte - last_download_byte)
                if (
                    (_placeholder_resolved or last_download_byte == 0)
                    and start_time > 0
                    and last_time < start_time < cur_time
                ):
                    base_time = start_time
                else:
                    base_time = last_time

                if delta_bytes > 0:
                    dt = cur_time - base_time
                    if dt > 0.0:
                        download_speed = _calc_chunk_speed(delta_bytes, dt)
                        end_time = cur_time
                    else:
                        download_speed = max(0, int(entry.get("download_speed", 0) or 0))
                        end_time = last_time
                else:
                    download_speed = max(0, int(entry.get("download_speed", 0) or 0))
                    end_time = cur_time if _placeholder_resolved else last_time

            download_speed = max(download_speed, 0)
            _progress = round(down_byte / total_size * 100, 1) if total_size > 0 else 0

            entry["down_byte"] = down_byte
            entry["total_size"] = total_size
            entry["progress"] = _progress
            entry["file_name"] = file_name
            entry["end_time"] = end_time
            entry["download_speed"] = download_speed
            entry["each_second_total_download"] = 0

            if down_byte >= total_size and total_size > 0:
                # M7: Do NOT call mark_completed() here inside progress callback —
                # file is still in .temp and has not passed size check or finalization.
                # Persistence happens in download_task() via record_completed_download().
                entry["end_time"] = cur_time
                entry["download_speed"] = 0
                entry["each_second_total_download"] = 0
                _active_download_keys.discard(key)
                _task_speed_baselines.pop(key, None)
            elif _is_active_entry(entry):
                _active_download_keys.add(key)
            else:
                _active_download_keys.discard(key)
                _task_speed_baselines.pop(key, None)
        else:
            resume_baseline = _task_speed_baselines.pop(key, None)
            _progress = round(down_byte / total_size * 100, 1) if total_size > 0 else 0
            new_entry = {
                "down_byte": down_byte,
                "total_size": total_size,
                "progress": _progress,
                "file_name": file_name,
                "start_time": start_time,
                "end_time": cur_time,
                "download_speed": 0,
                "each_second_total_download": 0,
                "task_id": node.task_id,
                "task_id_display": getattr(node, "task_id_display", ""),
                "source_chat_title": getattr(node, "source_chat_title", ""),
                "source_chat_id": getattr(node, "source_chat_id", 0),
                "source_message_id": getattr(node, "source_message_id", 0),
            }
            _download_result[cid][mid] = new_entry

            if (
                resume_baseline is not None
                and not _is_redownload
                and not _waited_in_pause
                and down_byte >= resume_baseline[0]
            ):
                base_byte, base_time = resume_baseline
                delta_bytes = down_byte - base_byte
                dt = cur_time - base_time
                init_speed = _calc_chunk_speed(delta_bytes, dt) if (delta_bytes > 0 and dt > 0.0) else 0
            elif _waited_in_pause or down_byte <= 0 or down_byte > 2 * 1024 * 1024:
                init_speed = 0
            else:
                dt = (cur_time - start_time) if (0 < start_time < cur_time) else 0.0
                init_speed = _calc_chunk_speed(down_byte, dt) if dt > 0.0 else 0

            new_entry["download_speed"] = max(0, init_speed)
            if down_byte >= total_size and total_size > 0:
                new_entry["download_speed"] = 0
                new_entry["each_second_total_download"] = 0
                _active_download_keys.discard(key)
                _task_speed_baselines.pop(key, None)
            elif _is_active_entry(new_entry):
                _active_download_keys.add(key)
            else:
                _active_download_keys.discard(key)
                _task_speed_baselines.pop(key, None)
        if down_byte < total_size and total_size > 1:
            _record_task_speed_sample_locked(cid, mid, down_byte, cur_time)
        else:
            _task_speed_samples.pop(key, None)
        _record_dr_fingerprint_locked(cid)

        # 记录真实文件名供单文件任务卡（含后续取消/完成态）展示
        if file_name and file_name != "获取文件信息中...":
            node.current_file_name = file_name

    # V2: O(1) 全局字节累加与活跃登记（绝不在回调内做限速判定、发通知或扫全表）
    target_chat = getattr(node, "reply_chat_id", 0) or getattr(node, "from_user_id", 0)
    global_throttle_state.record_bytes(
        composite_key,
        down_byte,
        total_size,
        task_id=node.task_id,
        now=cur_time,
        bot=node.bot,
        chat_id=target_chat,
    )

    # When placeholder resolves to real file metadata, update storage once (fetching -> downloading)
    if _placeholder_resolved and getattr(node, "task_id", None):
        try:
            get_storage().mark_downloading(
                node.task_id,
                file_name=file_name,
                total_size=total_size,
            )
        except Exception as e:
            logger.warning(f"Failed to mark_downloading for task {node.task_id}: {e}")

    # 进度更新统一交由 TaskNotifier 阈值/阶段驱动（禁止外部改写 last_progress_pct 或误传 immediate_reply=True）
    if node.bot:
        from module.notify import task_notifier
        cur_pct = (
            max(0, min(100, int(down_byte * 100 / total_size)))
            if total_size > 1
            else 0
        )
        if _placeholder_resolved:
            if down_byte > 0:
                node.initial_progress_reported = True
            await task_notifier.on_progress(node, force=True)
        elif down_byte > 0:
            if not node.initial_progress_reported:
                node.initial_progress_reported = True
            # 若仍处于 QUEUED/SCANNING，refresh_task_card 会因 phase_changed 自动编辑一次；
            # 若已是 RUNNING，则严格按 node.next_edit_pct (20% 台阶) O(1) 过滤
            await task_notifier.on_progress(node, progress_pct=cur_pct)


def save_downloads():
    """Flush persistent download history (no-op for ACID PostgreSQL backend)."""
    try:
        storage = get_storage()
        flush_fn = getattr(storage, "flush", None)
        if callable(flush_fn):
            flush_fn()
    except Exception as e:
        logger.warning(f"Failed to flush download history: {e}")


def load_downloads(force: bool = False):
    """Hydrate in-memory mirrors (paused set, chat titles, and completed map in file mode) from storage."""
    global _downloads_loaded
    with _sync_lock:
        if _downloads_loaded and not force:
            return

    try:
        storage = get_storage()
        paused = storage.list_paused_identifiers()
        titles = storage.get_all_chat_titles()

        completed_records = []
        if storage.backend_name == "file":
            completed_records, _ = storage.list_completed(offset=0, limit=0)

        with _sync_lock:
            _paused_tasks.clear()
            _paused_tasks.update(paused)
            _chat_titles.clear()
            _chat_titles.update(titles)

            if storage.backend_name == "file":
                # Keep completed entries mirrored in _download_result for 100% file-mode compat
                for rec in completed_records:
                    cid = _norm_id(rec.chat_id)
                    mid = _norm_id(rec.message_id)
                    if cid and mid:
                        if cid not in _download_result:
                            _download_result[cid] = {}
                        _download_result[cid][mid] = {
                            "down_byte": rec.total_size,
                            "total_size": rec.total_size,
                            "file_name": rec.save_path or rec.file_name,
                            "start_time": rec.started_at or rec.created_at or 0,
                            "end_time": rec.completed_at or rec.started_at or 0,
                            "download_speed": 0,
                            "each_second_total_download": 0,
                            "task_id": str(rec.effective_task_id or ""),
                            "task_id_display": rec.display_id or "",
                            "source_chat_title": rec.chat_title or "",
                        }
                        _active_download_keys.discard((cid, mid))
                        _task_speed_samples.pop((cid, mid), None)
                        _record_dr_fingerprint_locked(cid)
            _downloads_loaded = True

        logger.info(
            f"Hydrated download_stat from storage (backend={storage.backend_name}, "
            f"paused={len(paused)}, chat_titles={len(titles)}, completed={storage.count_completed()})"
        )
    except Exception as e:
        logger.warning(f"Failed to load download history from storage: {e}")
