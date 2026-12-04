"""Download Stat"""
import asyncio
import json
import os
import tempfile
import threading
import time
from enum import Enum
from typing import Iterable, Optional

from loguru import logger
from pyrogram import Client

from module.app import TaskNode
from module.runtime import runtime
from utils.format import format_byte


class DownloadState(Enum):
    """Download state"""

    Downloading = 1
    StopDownload = 2


# Unified reentrant lock protecting all in-memory state:
# _download_result / _failed_downloads / _paused_tasks / _cancelled_tasks /
# _chat_titles / _task_heartbeat / _task_id_heartbeat / _throttle_state.
# Rules: NEVER await and NEVER perform disk I/O while holding _sync_lock.
_sync_lock = threading.RLock()

# Dedicated lock for atomic disk writes (log/download_history.json, log/paused_tasks.json).
_io_lock = threading.Lock()

_download_result: dict = {}
_download_state: DownloadState = DownloadState.Downloading
_paused_tasks: set = set()

# 10-24：暂停状态持久化——暂停是用户明确意图，容器重启丢失会导致
# 已暂停任务在重启后悄悄恢复下载。存 log/paused_tasks.json，启动时恢复。
_PAUSED_TASKS_FILE = os.path.join(os.path.abspath("."), "log", "paused_tasks.json")
_HISTORY_FILE = os.path.join(os.path.abspath("."), "log", "download_history.json")
_downloads_loaded: bool = False

# L-04(3): Cancelled incomplete tasks with timestamp TTL (7 days) to prevent unbounded growth
_CANCELLED_TASK_TTL = 7 * 24 * 3600
_CANCELLED_TASK_MAX = 5000
_cancelled_tasks: dict = {}  # key (str) -> cancel timestamp (float)

_failed_downloads: list = []
_chat_titles: dict = {}  # chat_id (str) -> chat_title mapping

# 任务进度心跳 — 每次 Pyrogram 进度回调/pickup/退避更新
# S-11: 同时维护 composite_key (chat_id_msg_id) 和 task_id 维度聚合心跳
_task_heartbeat: dict = {}      # composite_key -> last heartbeat timestamp
_task_id_heartbeat: dict = {}   # str(task_id) -> last heartbeat timestamp
# 9-24 watchdog 降级：此常量现在是"告警阈值"而非"判死阈值"——
# 超过只记日志（silent throttle S1），30min 僵尸兜底在 media_downloader.py
_TASK_HEARTBEAT_TIMEOUT = 300

# 静默限速检测状态机 (WebUI 横幅 + TG 告警)
# IDLE(since=0,notified=False) → 速度<阈值 → SLOW_PENDING(since=T,notified=False)
# SLOW_PENDING → 持续120s → THROTTLED(发TG通知) | 速度恢复 → IDLE(静默)
# THROTTLED → 速度恢复 → IDLE(发TG解除通知) | 下载完成 → 保持(基数保留给下个任务)
_throttle_state: dict = {
    "since": 0.0,             # 低速开始时间
    "notified": False,        # 是否已发过限速触发通知
    "last_active_time": 0.0,  # 最后一次进度回调时间
    "recovery_since": 0.0,    # 速度恢复开始时间（用于解除判定）
}
_SLOW_THRESHOLD_BPS = 200 * 1024   # 200 KB/s
_SLOW_SUSTAIN_SEC = 120            # 持续 120 秒触发
_SLOW_CLEAR_SUSTAIN_SEC = 15       # 速度恢复持续 15 秒才解除


def _norm_id(v) -> str:
    """Normalize chat_id / msg_id to canonical str key so loaded history and runtime match (M-01)."""
    if v is None:
        return ""
    return str(v).strip()


def _atomic_write_json(target_path: str, payload, indent: Optional[int] = 2):
    """Write JSON atomically inside _io_lock using same-directory NamedTemporaryFile + os.replace."""
    parent_dir = os.path.dirname(os.path.abspath(target_path))
    os.makedirs(parent_dir, exist_ok=True)
    prefix = f".{os.path.basename(target_path)}."
    tmp_path = None
    with _io_lock:
        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=parent_dir,
                prefix=prefix,
                suffix=".tmp",
                delete=False,
            ) as tmp_f:
                tmp_path = tmp_f.name
                json.dump(payload, tmp_f, ensure_ascii=False, indent=indent)
                tmp_f.flush()
                os.fsync(tmp_f.fileno())
            os.replace(tmp_path, target_path)
            tmp_path = None
        finally:
            if tmp_path and os.path.exists(tmp_path):
                try:
                    os.remove(tmp_path)
                except OSError:
                    pass


def _load_paused_tasks():
    """启动时从磁盘恢复暂停集合。"""
    try:
        if os.path.exists(_PAUSED_TASKS_FILE):
            with open(_PAUSED_TASKS_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, list):
                with _sync_lock:
                    _paused_tasks.update(str(x) for x in data)
    except Exception:
        pass  # 损坏文件不阻塞启动，等价于无暂停任务


def _save_paused_tasks():
    """暂停集合原子落盘（pause/resume 时调用，严禁持 _sync_lock 时调用）。"""
    try:
        with _sync_lock:
            paused_snapshot = sorted(_paused_tasks)
        _atomic_write_json(_PAUSED_TASKS_FILE, paused_snapshot, indent=0)
    except Exception as e:
        logger.warning(f"Failed to save paused tasks: {e}")


_load_paused_tasks()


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
        # Evict oldest entries first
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
    """是否存在真实在跑的下载任务（非暂停/非取消，0<已下<总量）。

    10-25：静默限速横幅的显示闸 & S-06 24h 重启器活跃判据。
    """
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
    """Return a thread-safe snapshot list of _failed_downloads."""
    with _sync_lock:
        return [dict(item) for item in _failed_downloads]


def get_completed_count() -> int:
    """Return count of completed entries under _sync_lock."""
    count = 0
    with _sync_lock:
        for messages in _download_result.values():
            for value in messages.values():
                total_size = value.get("total_size", 0)
                if total_size > 0 and value.get("down_byte", 0) >= total_size:
                    count += 1
    return count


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
    """Clear all completed download records from memory and persist (without touching disk files or _cancelled_tasks)."""
    cleared = 0
    with _sync_lock:
        for chat_id, messages in list(_download_result.items()):
            for msg_id, value in list(messages.items()):
                total_size = value.get("total_size", 0)
                down_byte = value.get("down_byte", 0)
                if total_size > 0 and down_byte >= total_size:
                    del _download_result[chat_id][msg_id]
                    cleared += 1
            if chat_id in _download_result and not _download_result[chat_id]:
                del _download_result[chat_id]
    if cleared > 0:
        save_downloads()
    return cleared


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
    """Check if a specific task is paused"""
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
    """Pause a specific download task by task_id and immediately zero its speed (L-02(3))."""
    task_id_str = str(task_id)
    with _sync_lock:
        _paused_tasks.add(task_id_str)
        # O(1) direct lookup when task_id is composite key "<chat_id>_<msg_id>"
        zeroed = False
        if "_" in task_id_str:
            raw_cid, raw_mid = task_id_str.rsplit("_", 1)
            entry = _download_result.get(_norm_id(raw_cid), {}).get(_norm_id(raw_mid))
            if entry is not None:
                entry["download_speed"] = 0
                zeroed = True
        if not zeroed:
            for chat_id, messages in _download_result.items():
                for msg_id, value in messages.items():
                    composite_key = f"{chat_id}_{msg_id}"
                    if composite_key == task_id_str or str(value.get("task_id", "")) == task_id_str:
                        value["download_speed"] = 0
        _throttle_state["notified"] = False
        _throttle_state["since"] = 0.0
        _throttle_state["recovery_since"] = 0.0
    _save_paused_tasks()
    return True


def resume_task(task_id) -> bool:
    """Resume a specific download task by task_id"""
    task_id_str = str(task_id)
    removed = False
    with _sync_lock:
        if task_id_str in _paused_tasks:
            _paused_tasks.discard(task_id_str)
            _throttle_state["notified"] = False
            _throttle_state["since"] = 0.0
            _throttle_state["recovery_since"] = 0.0
            removed = True
    if removed:
        _save_paused_tasks()
        return True
    return False


def delete_task(task_id) -> bool:
    """Delete a specific task from download results by task_id.

    L-04(3): Only mark _cancelled_tasks when deleting an INCOMPLETE task so
    deleting completed history never blocks future re-downloads of the same message.
    """
    task_id_str = str(task_id)
    found = False
    with _sync_lock:
        for chat_id, messages in list(_download_result.items()):
            for msg_id, value in list(messages.items()):
                composite_key = f"{chat_id}_{msg_id}"
                val_tid = str(value.get("task_id", ""))
                if composite_key == task_id_str or val_tid == task_id_str:
                    total_size = value.get("total_size", 0)
                    down_byte = value.get("down_byte", 0)
                    is_complete = total_size > 0 and down_byte >= total_size
                    if not is_complete:
                        now = time.time()
                        _prune_cancelled_tasks_locked(now)
                        _cancelled_tasks[task_id_str] = now
                        _cancelled_tasks[composite_key] = now
                        if val_tid:
                            _cancelled_tasks[val_tid] = now
                    del _download_result[chat_id][msg_id]
                    if not _download_result[chat_id]:
                        del _download_result[chat_id]
                    found = True
                    break
            if found:
                break
    if found:
        save_downloads()
    return found


def delete_download_result_entry(chat_id, msg_id) -> bool:
    """Delete a specific entry from _download_result by (chat_id, msg_id)."""
    found = False
    cid = _norm_id(chat_id)
    mid = _norm_id(msg_id)
    with _sync_lock:
        if cid in _download_result and mid in _download_result[cid]:
            del _download_result[cid][mid]
            if not _download_result[cid]:
                del _download_result[cid]
            found = True
    if found:
        save_downloads()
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
):
    """Track a failed download"""
    global _failed_downloads
    composite_key = f"{chat_id}_{msg_id}"
    with _sync_lock:
        _failed_downloads = [
            f for f in _failed_downloads
            if f"{f.get('chat_id', '')}_{f.get('msg_id', '')}" != composite_key
        ]
        _failed_downloads.append({
            "chat_id": chat_id,
            "msg_id": msg_id,
            "task_id": str(task_id),
            "file_name": file_name,
            "error_message": error_message,
            "total_size": total_size,
            "source_link": source_link,
            "from_user_id": from_user_id,
            "timestamp": time.time(),
        })
    save_downloads()  # 失败时立即持久化（锁外）


def get_failed_downloads() -> list:
    """Get thread-safe snapshot list of failed downloads."""
    return snapshot_failed_downloads()


def set_chat_title(chat_id, title: str):
    """Cache chat title for a chat_id"""
    with _sync_lock:
        _chat_titles[str(chat_id)] = title


def get_chat_title(chat_id) -> str:
    """Get cached chat title, fallback to chat_id string"""
    with _sync_lock:
        return _chat_titles.get(str(chat_id), str(chat_id))


def remove_failed_download(task_id) -> bool:
    """Remove a failed download entry by task_id"""
    global _failed_downloads
    removed = False
    with _sync_lock:
        before = len(_failed_downloads)
        _failed_downloads = [
            f for f in _failed_downloads if str(f.get("task_id", "")) != str(task_id)
        ]
        removed = len(_failed_downloads) < before
    if removed:
        save_downloads()
    return removed


def batch_delete_tasks(task_ids: list) -> int:
    """Delete multiple tasks from download results. Returns count deleted (single disk flush)."""
    task_id_set = {str(tid) for tid in task_ids}
    deleted = 0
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
                    if not is_complete:
                        _cancelled_tasks[composite_key] = now
                        if val_tid:
                            _cancelled_tasks[val_tid] = now
                    del _download_result[chat_id][msg_id]
                    deleted += 1
            if chat_id in _download_result and not _download_result[chat_id]:
                del _download_result[chat_id]
    if deleted > 0:
        save_downloads()
    return deleted


def batch_delete_failed(task_ids: list) -> int:
    """Delete multiple failed downloads. Returns count deleted."""
    global _failed_downloads
    with _sync_lock:
        before = len(_failed_downloads)
        task_id_set = {str(tid) for tid in task_ids}
        _failed_downloads = [
            f for f in _failed_downloads if str(f.get("task_id", "")) not in task_id_set
        ]
        deleted = before - len(_failed_downloads)
    if deleted > 0:
        save_downloads()
    return deleted


async def update_download_status(
    down_byte: int,
    total_size: int,
    message_id: int,
    file_name: str,
    start_time: float,
    node: TaskNode,
    client: Client,
):
    """update_download_status"""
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

    # Check if this individual task is paused (by composite key or task_id)
    while is_task_paused(composite_key) or is_task_paused(node.task_id):
        if node.is_stop_transmission or is_task_cancelled(composite_key) or is_task_cancelled(node.task_id):
            client.stop_transmission()
            return
        await asyncio.sleep(1)
        # 10-24：暂停期间持续 touch 心跳（含 task_id 维度）防 30min/1h zombie 误杀
        touch_task_heartbeat(composite_key, task_id=node.task_id)
        # 10-25：全部暂停/无活跃下载时清空静默限速状态机
        _maybe_reset_throttle_if_idle()

    while get_download_state() == DownloadState.StopDownload:
        if node.is_stop_transmission or is_task_cancelled(composite_key) or is_task_cancelled(node.task_id):
            client.stop_transmission()
            return
        await asyncio.sleep(1)
        touch_task_heartbeat(composite_key, task_id=node.task_id)
        _maybe_reset_throttle_if_idle()

    # 更新进度心跳（composite_key + task_id 双维度）
    touch_task_heartbeat(composite_key, task_id=node.task_id)
    # S-06 + M1: 通过共享 runtime 记录进度并清零连续重启次数
    runtime.record_progress(cur_time)

    _need_save = False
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
        # M-01: When re-downloading a previously completed message, reset timing/byte counters
        # so we never compute a negative byte delta or inherit stale start_time.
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

            # 检测占位符 → 真实数据转换，标记需要立即刷新 bot 消息
            _prev_total = entry.get("total_size", 0)
            _placeholder_resolved = _prev_total <= 1 and total_size > 1

            each_second_total_download += max(0, down_byte - last_download_byte)

            if cur_time - last_time >= 1.0:
                download_speed = int(each_second_total_download / (cur_time - last_time))
                end_time = cur_time
                each_second_total_download = 0

            download_speed = max(download_speed, 0)

            # Compute progress under lock so Flask reads a single atomic value
            _progress = round(down_byte / total_size * 100, 1) if total_size > 0 else 0

            entry["down_byte"] = down_byte
            entry["total_size"] = total_size
            entry["progress"] = _progress
            entry["file_name"] = file_name
            entry["end_time"] = end_time
            entry["download_speed"] = download_speed
            entry["each_second_total_download"] = each_second_total_download

            # Mark completion time when download finishes
            if down_byte >= total_size and total_size > 0:
                entry["end_time"] = cur_time
                entry["download_speed"] = 0
                _need_save = True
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
                _need_save = True

        # === 静默限速检测（锁内只设 flag，锁外发通知）===
        _throttle_state["last_active_time"] = cur_time
        dl_entry = _download_result.get(cid, {}).get(mid)
        if dl_entry:
            cur_speed = dl_entry.get("download_speed", 0)
            dl_total = dl_entry.get("total_size", 0)
            dl_down = dl_entry.get("down_byte", 0)
            # 只在实际下载中（有进度、未完成）才检测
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

    # 下载完成时锁外持久化（避免在 _sync_lock 内做磁盘 I/O）
    if _need_save:
        save_downloads()

    # === 静默限速通知（锁外发送，避免 await 阻塞锁）===
    if _throttle_action == "notify" and node.bot and getattr(node, "from_user_id", ""):
        # M1: 通过共享 runtime 递增错误计数并触发重连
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

    # 占位符→真实数据转换时强制刷新 bot 消息（避免卡在"获取文件信息中..."）
    if _placeholder_resolved and node.bot:
        node.last_progress_pct = -1
        from module.pyrogram_extension import report_bot_status
        await report_bot_status(node.bot, node, immediate_reply=True)

    # Send initial progress report when download first starts
    if node.bot and not node.initial_progress_reported and down_byte > 0:
        node.initial_progress_reported = True
        from module.pyrogram_extension import report_bot_status
        await report_bot_status(node.bot, node)

    # Report progress at every 20% milestone during active download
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
    """Save completed and failed downloads to file atomically (lock-free disk I/O)."""
    try:
        with _sync_lock:
            completed = []
            for chat_id, messages in _download_result.items():
                for msg_id, value in messages.items():
                    total_size = value.get("total_size", 0)
                    if total_size > 0 and value.get("down_byte", 0) >= total_size:
                        completed.append({
                            "task_id": str(value.get("task_id", "")),
                            "chat_id": str(chat_id),
                            "msg_id": str(msg_id),
                            "file_name": value.get("file_name", ""),
                            "total_size": total_size,
                            "chat_title": value.get("source_chat_title", "") or _chat_titles.get(str(chat_id), str(chat_id)),
                            "start_time": value.get("start_time", 0),
                            "end_time": value.get("end_time", 0),
                            "task_id_display": value.get("task_id_display", ""),
                        })
            failed_snapshot = [dict(f) for f in _failed_downloads]
            chat_titles_snapshot = dict(_chat_titles)

        data = {
            "completed": completed,
            "failed": failed_snapshot,
            "chat_titles": chat_titles_snapshot,
        }

        _atomic_write_json(_HISTORY_FILE, data, indent=2)
        logger.info(
            f"Saved {len(completed)} completed, {len(failed_snapshot)} failed downloads"
        )
    except Exception as e:
        logger.warning(f"Failed to save download history: {e}")


def load_downloads(force: bool = False):
    """Load completed and failed downloads from file."""
    global _failed_downloads, _chat_titles, _downloads_loaded
    with _sync_lock:
        if _downloads_loaded and not force:
            return
    try:
        if not os.path.exists(_HISTORY_FILE):
            with _sync_lock:
                _downloads_loaded = True
            return

        with open(_HISTORY_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)

        completed_items = data.get("completed", [])
        failed_items = data.get("failed", [])
        titles = data.get("chat_titles", {})

        with _sync_lock:
            _chat_titles = dict(titles) if isinstance(titles, dict) else {}
            for item in completed_items:
                chat_id = _norm_id(item.get("chat_id", ""))
                msg_id = _norm_id(item.get("msg_id", ""))
                if chat_id and msg_id:
                    if chat_id not in _download_result:
                        _download_result[chat_id] = {}
                    _download_result[chat_id][msg_id] = {
                        "down_byte": item.get("total_size", 0),
                        "total_size": item.get("total_size", 0),
                        "file_name": item.get("file_name", ""),
                        "start_time": item.get("start_time", 0),
                        "end_time": item.get("end_time", 0),
                        "download_speed": 0,
                        "each_second_total_download": 0,
                        "task_id": item.get("task_id", ""),
                        "task_id_display": item.get("task_id_display", ""),
                        "source_chat_title": item.get("chat_title", ""),
                    }
            _failed_downloads = list(failed_items) if isinstance(failed_items, list) else []
            _downloads_loaded = True

        logger.info(
            f"Loaded {len(completed_items)} completed, {len(failed_items)} failed downloads"
        )
    except Exception as e:
        logger.warning(f"Failed to load download history: {e}")
