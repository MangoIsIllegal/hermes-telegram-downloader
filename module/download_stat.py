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
_download_state: DownloadState = DownloadState.Downloading
_paused_tasks: set = set()
_downloads_loaded: bool = False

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

# 静默限速检测状态机 (WebUI 横幅 + TG 告警)
_throttle_state: dict = {
    "since": 0.0,
    "notified": False,
    "last_active_time": 0.0,
    "recovery_since": 0.0,
}
_SLOW_THRESHOLD_BPS = 200 * 1024   # 200 KB/s
_SLOW_SUSTAIN_SEC = 120            # 持续 120 秒触发
_SLOW_CLEAR_SUSTAIN_SEC = 15       # 速度恢复持续 15 秒才解除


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
                _cancelled_tasks[str(key)] = now


def clear_cancelled_task(*keys):
    """Remove one or more task keys from the cancelled set (called on retry/requeue)."""
    with _sync_lock:
        for key in keys:
            if key is not None and str(key) != "":
                _cancelled_tasks.pop(str(key), None)


def has_active_download() -> bool:
    """是否存在真实在跑的下载任务（非暂停/非取消，0<已下<总量）。"""
    try:
        with _sync_lock:
            now = time.time()
            for _cid, _msgs in _download_result.items():
                for _mid, _val in _msgs.items():
                    _total = _val.get("total_size", 0)
                    _down = _val.get("down_byte", 0)
                    if _total > 0 and 0 < _down < _total:
                        _ckey = f"{_cid}_{_mid}"
                        _tid = str(_val.get("task_id", ""))
                        if _ckey in _paused_tasks or (_tid and _tid in _paused_tasks):
                            continue
                        _c_ts = _cancelled_tasks.get(_ckey)
                        if _c_ts is not None and (now - _c_ts) <= _CANCELLED_TASK_TTL:
                            continue
                        if _tid:
                            _t_ts = _cancelled_tasks.get(_tid)
                            if _t_ts is not None and (now - _t_ts) <= _CANCELLED_TASK_TTL:
                                continue
                        return True
    except Exception:
        return False
    return False


def _maybe_reset_throttle_if_idle():
    """无活跃下载任务时清空静默限速状态机（10-25）。"""
    with _sync_lock:
        if not _throttle_state["notified"] and _throttle_state["since"] == 0:
            return
        if has_active_download():
            return
        _throttle_state["notified"] = False
        _throttle_state["since"] = 0.0
        _throttle_state["recovery_since"] = 0.0


def get_throttle_snapshot() -> dict:
    """Thread-safe snapshot of silent-throttle UI state."""
    with _sync_lock:
        return dict(_throttle_state)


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
            "end_time": 0,
            "download_speed": 0,
            "each_second_total_download": 0,
            "task_id": task_id,
            "task_id_display": task_id_display or str(task_id),
            "source_chat_title": source_chat_title,
            "source_chat_id": source_chat_id or chat_id,
            "source_message_id": source_message_id or msg_id,
        }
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
            if chat_id in _download_result and not _download_result[chat_id]:
                del _download_result[chat_id]
    return get_storage().clear_completed()


def get_total_download_speed() -> int:
    """get total download speed — sum of all active (non-paused, non-completed, non-stale) task speeds."""
    now = time.time()
    total = 0
    with _sync_lock:
        for chat_id, messages in _download_result.items():
            for msg_id, value in messages.items():
                total_size = value.get("total_size", 0)
                if total_size > 0 and value.get("down_byte", 0) >= total_size:
                    continue
                composite_key = f"{chat_id}_{msg_id}"
                tid = str(value.get("task_id", ""))
                if composite_key in _paused_tasks or (tid and tid in _paused_tasks):
                    continue
                speed = value.get("download_speed", 0)
                last_update = value.get("end_time", 0)
                if speed > 0 and (now - last_update) > 3.0:
                    speed = 0
                total += int(speed)
    return total


def get_download_state() -> DownloadState:
    """get download state"""
    return _download_state


# pylint: disable = W0603
def set_download_state(state: DownloadState):
    """set download state"""
    global _download_state
    _download_state = state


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


def _reset_throttle_state():
    """清空静默限速状态机（10-27）。"""
    with _sync_lock:
        _throttle_state["notified"] = False
        _throttle_state["since"] = 0.0
        _throttle_state["recovery_since"] = 0.0


def pause_task(task_id) -> bool:
    """Pause a specific download task by task_id and immediately zero its speed."""
    task_id_str = str(task_id)
    extra_keys = set()
    with _sync_lock:
        _paused_tasks.add(task_id_str)
        zeroed = False
        if "_" in task_id_str:
            raw_cid, raw_mid = task_id_str.rsplit("_", 1)
            entry = _download_result.get(_norm_id(raw_cid), {}).get(_norm_id(raw_mid))
            if entry is not None:
                entry["download_speed"] = 0
                if entry.get("task_id"):
                    extra_keys.add(str(entry["task_id"]))
                zeroed = True
        if not zeroed:
            for chat_id, messages in _download_result.items():
                for msg_id, value in messages.items():
                    composite_key = f"{chat_id}_{msg_id}"
                    if composite_key == task_id_str or str(value.get("task_id", "")) == task_id_str:
                        value["download_speed"] = 0
                        extra_keys.add(composite_key)
                        if value.get("task_id"):
                            extra_keys.add(str(value["task_id"]))
        _paused_tasks.update(extra_keys)
        _throttle_state["notified"] = False
        _throttle_state["since"] = 0.0
        _throttle_state["recovery_since"] = 0.0
    try:
        get_storage().pause_task(task_id_str)
    except Exception as e:
        logger.warning(f"Failed to persist pause_task({task_id_str}): {e}")
    return True


def resume_task(task_id) -> bool:
    """Resume a specific download task by task_id."""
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
                    if composite_key in _paused_tasks:
                        _paused_tasks.discard(composite_key)
                        removed_mem = True
                    if val_tid and val_tid in _paused_tasks:
                        _paused_tasks.discard(val_tid)
                        removed_mem = True
        if removed_mem:
            _throttle_state["notified"] = False
            _throttle_state["since"] = 0.0
            _throttle_state["recovery_since"] = 0.0

    removed_store = False
    try:
        removed_store = get_storage().resume_task(task_id_str)
    except Exception as e:
        logger.warning(f"Failed to persist resume_task({task_id_str}): {e}")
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
                    if not _download_result[chat_id]:
                        del _download_result[chat_id]
                    found_mem = True
                    break
            if found_mem:
                break

    deleted_rec = get_storage().delete_task(task_id_str, allowed_statuses=allowed_statuses)
    if deleted_rec is not None and (allowed is None or bool(allowed & {"pending", "fetching", "downloading", "interrupted"})):
        with _sync_lock:
            if deleted_rec.status in ("pending", "fetching", "downloading"):
                now = time.time()
                _prune_cancelled_tasks_locked(now)
                _cancelled_tasks[task_id_str] = now
                if deleted_rec.composite_key:
                    _cancelled_tasks[deleted_rec.composite_key] = now
                if deleted_rec.effective_task_id is not None:
                    _cancelled_tasks[str(deleted_rec.effective_task_id)] = now
                if deleted_rec.display_id:
                    _cancelled_tasks[str(deleted_rec.display_id)] = now
            _paused_tasks.discard(task_id_str)
            if deleted_rec.composite_key:
                _paused_tasks.discard(deleted_rec.composite_key)
            if deleted_rec.effective_task_id is not None:
                _paused_tasks.discard(str(deleted_rec.effective_task_id))
            if deleted_rec.display_id:
                _paused_tasks.discard(str(deleted_rec.display_id))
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
            if not _download_result[cid]:
                del _download_result[cid]
            found = True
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
                    deleted_mem += 1
            if chat_id in _download_result and not _download_result[chat_id]:
                del _download_result[chat_id]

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
            existing["end_time"] = eff_end
            if real_path:
                existing["file_name"] = real_path
        else:
            if not chat_title:
                chat_title = _chat_titles.get(cid, "")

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
        client.stop_transmission()
        return

    # Check if this individual task is paused (O(1) in-memory mirror)
    while is_task_paused(composite_key) or is_task_paused(node.task_id):
        if node.is_stop_transmission or is_task_cancelled(composite_key) or is_task_cancelled(node.task_id):
            client.stop_transmission()
            return
        await asyncio.sleep(1)
        touch_task_heartbeat(composite_key, task_id=node.task_id)
        _maybe_reset_throttle_if_idle()

    while get_download_state() == DownloadState.StopDownload:
        if node.is_stop_transmission or is_task_cancelled(composite_key) or is_task_cancelled(node.task_id):
            client.stop_transmission()
            return
        await asyncio.sleep(1)
        touch_task_heartbeat(composite_key, task_id=node.task_id)
        _maybe_reset_throttle_if_idle()

    touch_task_heartbeat(composite_key, task_id=node.task_id)
    runtime.record_progress(cur_time)

    _placeholder_resolved = False
    _throttle_action = None  # None / "notify" / "clear"

    with _sync_lock:
        if not _download_result.get(cid):
            _download_result[cid] = {}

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
            download_speed = entry["download_speed"]
            each_second_total_download = entry["each_second_total_download"]
            end_time = entry["end_time"]

            _prev_total = entry.get("total_size", 0)
            _placeholder_resolved = _prev_total <= 1 and total_size > 1

            each_second_total_download += max(0, down_byte - last_download_byte)

            if cur_time - last_time >= 1.0:
                download_speed = int(each_second_total_download / (cur_time - last_time))
                end_time = cur_time
                each_second_total_download = 0

            download_speed = max(download_speed, 0)
            _progress = round(down_byte / total_size * 100, 1) if total_size > 0 else 0

            entry["down_byte"] = down_byte
            entry["total_size"] = total_size
            entry["progress"] = _progress
            entry["file_name"] = file_name
            entry["end_time"] = end_time
            entry["download_speed"] = download_speed
            entry["each_second_total_download"] = each_second_total_download

            if down_byte >= total_size and total_size > 0:
                # M7: Do NOT call mark_completed() here inside progress callback —
                # file is still in .temp and has not passed size check or finalization.
                # Persistence happens in download_task() via record_completed_download().
                entry["end_time"] = cur_time
                entry["download_speed"] = 0
        else:
            each_second_total_download = down_byte
            _progress = round(down_byte / total_size * 100, 1) if total_size > 0 else 0
            _download_result[cid][mid] = {
                "down_byte": down_byte,
                "total_size": total_size,
                "progress": _progress,
                "file_name": file_name,
                "start_time": start_time,
                "end_time": cur_time,
                "download_speed": down_byte / max(cur_time - start_time, 0.001),
                "each_second_total_download": each_second_total_download,
                "task_id": node.task_id,
                "task_id_display": getattr(node, "task_id_display", ""),
                "source_chat_title": getattr(node, "source_chat_title", ""),
                "source_chat_id": getattr(node, "source_chat_id", 0),
                "source_message_id": getattr(node, "source_message_id", 0),
            }
            if down_byte >= total_size and total_size > 0:
                _download_result[cid][mid]["download_speed"] = 0

        # === 静默限速检测（锁内只设 flag，锁外发通知）===
        _throttle_state["last_active_time"] = cur_time
        dl_entry = _download_result.get(cid, {}).get(mid)
        if dl_entry:
            cur_speed = dl_entry.get("download_speed", 0)
            dl_total = dl_entry.get("total_size", 0)
            dl_down = dl_entry.get("down_byte", 0)
            if dl_total > 0 and 0 < dl_down < dl_total:
                if cur_speed < _SLOW_THRESHOLD_BPS:
                    _throttle_state["recovery_since"] = 0.0
                    if _throttle_state["since"] == 0:
                        _throttle_state["since"] = cur_time
                    elif (
                        cur_time - _throttle_state["since"] >= _SLOW_SUSTAIN_SEC
                        and not _throttle_state["notified"]
                    ):
                        _throttle_state["notified"] = True
                        _throttle_action = "notify"
                else:
                    if _throttle_state["notified"]:
                        if _throttle_state["recovery_since"] == 0:
                            _throttle_state["recovery_since"] = cur_time
                        elif cur_time - _throttle_state["recovery_since"] >= _SLOW_CLEAR_SUSTAIN_SEC:
                            _throttle_action = "clear"
                            _throttle_state["since"] = 0.0
                            _throttle_state["notified"] = False
                            _throttle_state["recovery_since"] = 0.0
                    else:
                        _throttle_state["since"] = 0.0
                        _throttle_state["notified"] = False
                        _throttle_state["recovery_since"] = 0.0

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

    # === 静默限速通知（锁外发送，避免 await 阻塞锁）===
    if _throttle_action == "notify" and node.bot and getattr(node, "from_user_id", ""):
        try:
            runtime.inc_conn_errors(3)
            asyncio.create_task(runtime.maybe_reconnect_client())
        except Exception:
            pass
        try:
            await node.bot.send_message(
                int(node.from_user_id),
                "🐌 TG 下载疑似被限速\n"
                f"任务: {getattr(node, 'task_id_display', str(node.task_id))}\n"
                f"文件: {os.path.basename(file_name)}\n"
                f"速度持续低于 {format_byte(_SLOW_THRESHOLD_BPS)}/s 达 {_SLOW_SUSTAIN_SEC} 秒",
            )
        except Exception:
            pass
    elif _throttle_action == "clear" and node.bot and getattr(node, "from_user_id", ""):
        try:
            await node.bot.send_message(
                int(node.from_user_id),
                "✅ TG 限速已解除\n"
                f"任务: {getattr(node, 'task_id_display', str(node.task_id))}\n"
                "下载速度恢复正常",
            )
        except Exception:
            pass

    if _placeholder_resolved and node.bot:
        node.last_progress_pct = -1
        from module.pyrogram_extension import report_bot_status
        await report_bot_status(node.bot, node, immediate_reply=True)

    if node.bot and not node.initial_progress_reported and down_byte > 0:
        node.initial_progress_reported = True
        from module.pyrogram_extension import report_bot_status
        await report_bot_status(node.bot, node)

    elif node.bot and node.initial_progress_reported and down_byte > 0:
        from module.pyrogram_extension import report_bot_status
        total = 0
        weighted = 0
        with _sync_lock:
            dl_result = _download_result.get(cid, {})
            for _v in dl_result.values():
                if str(_v.get("task_id")) == str(node.task_id):
                    ts = _v.get("total_size", 0)
                    if ts > 0:
                        total += ts
                        weighted += _v.get("down_byte", 0)
        if total > 0:
            pct = int(weighted / total * 100)
            bucket = (pct // 20) * 20
            prev = (node.last_progress_pct // 20) * 20 if node.last_progress_pct >= 0 else -1
            if bucket != prev:
                node.last_progress_pct = pct
                await report_bot_status(node.bot, node)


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
            _downloads_loaded = True

        logger.info(
            f"Hydrated download_stat from storage (backend={storage.backend_name}, "
            f"paused={len(paused)}, chat_titles={len(titles)}, completed={storage.count_completed()})"
        )
    except Exception as e:
        logger.warning(f"Failed to load download history from storage: {e}")
