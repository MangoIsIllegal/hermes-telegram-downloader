"""Bot task persistence store - save/restore tasks across restarts."""

import json
import os
import re
import threading
import time
from typing import Optional

from loguru import logger

_TASKS_FILE = os.path.join(os.path.abspath("."), "log", "bot_tasks.json")
_COUNTER_FILE = os.path.join(os.path.abspath("."), "log", "task_counter.json")
_lock = threading.Lock()


def _get_next_seq(date_str: str) -> int:
    """Get next sequential number for today, auto-increment.
    
    Date changes → seq resets to 1. Otherwise increments from last value.
    Thread-safe via _lock; caller must hold _lock.
    """
    try:
        if os.path.exists(_COUNTER_FILE):
            with open(_COUNTER_FILE, "r") as f:
                data = json.load(f)
            if data.get("date") == date_str:
                data["seq"] += 1
            else:
                data["date"] = date_str
                data["seq"] = 1
        else:
            data = {"date": date_str, "seq": 1}
        os.makedirs(os.path.dirname(_COUNTER_FILE), exist_ok=True)
        tmp = _COUNTER_FILE + ".tmp"
        with open(tmp, "w") as f:
            json.dump(data, f)
        os.replace(tmp, _COUNTER_FILE)
        return data["seq"]
    except Exception as e:
        logger.warning(f"task_counter read/write error: {e}")
        return 1


def _set_seq(date_str: str, seq: int):
    """Set the counter to at least `seq` for today (only increases, never decreases).
    Thread-safe via _lock; caller must hold _lock.
    """
    try:
        os.makedirs(os.path.dirname(_COUNTER_FILE), exist_ok=True)
        if os.path.exists(_COUNTER_FILE):
            with open(_COUNTER_FILE, "r") as f:
                data = json.load(f)
            if data.get("date") == date_str and data.get("seq", 0) >= seq:
                return  # already larger, no overwrite
        data = {"date": date_str, "seq": seq}
        tmp = _COUNTER_FILE + ".tmp"
        with open(tmp, "w") as f:
            json.dump(data, f)
        os.replace(tmp, _COUNTER_FILE)
    except Exception as e:
        logger.warning(f"task_counter write error: {e}")


def _parse_seq_from_display(task_id_display: str) -> int:
    """Extract the numeric part from 'MMDD-N' display id. Returns 0 if unparseable."""
    m = re.search(r"-(\d+)$", task_id_display)
    return int(m.group(1)) if m else 0


def _load_all() -> list:
    """Load all tasks from file."""
    try:
        if not os.path.exists(_TASKS_FILE):
            return []
        with open(_TASKS_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception as e:
        logger.warning(f"Failed to load bot tasks: {e}")
        return []


def _save_all(tasks: list):
    """Save all tasks to file (atomic write via tmp + os.replace)."""
    try:
        os.makedirs(os.path.dirname(_TASKS_FILE), exist_ok=True)
        tmp = _TASKS_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(tasks, f, ensure_ascii=False, indent=2)
        os.replace(tmp, _TASKS_FILE)
    except Exception as e:
        logger.warning(f"Failed to save bot tasks: {e}")


def save_task(task_id, chat_id, url, start_offset_id, end_offset_id,
              limit, download_filter, from_user_id, task_type="download",
              extra_data=None, replace_task_id=None, download_state="pending") -> bool:
    """Save a new bot task to the store.

    防覆盖保险：同 task_id 已有任务且消息不同 → 拒绝写入；
    同 (chat, message_id) 已有 pending/downloading 任务 → 拒绝写入。
    若提供 replace_task_id，在同一把 _lock 内跳过该占位条目的重复检查，
    并在写入新任务时原子移除该旧占位（S-01）。
    """
    with _lock:
        tasks = _load_all()
        new_mid = (extra_data or {}).get("message_id")
        replace_tid_str = str(replace_task_id) if replace_task_id is not None else None

        def _is_replaced(t) -> bool:
            if replace_task_id is None:
                return False
            tid = t.get("task_id")
            return tid == replace_task_id or str(tid) == replace_tid_str

        # Guard 1: refuse to overwrite a different task that holds the same id
        for t in tasks:
            if t.get("task_id") == task_id and not _is_replaced(t):
                old_mid = (t.get("extra_data") or {}).get("message_id")
                if str(old_mid) != str(new_mid):
                    logger.error(
                        f"REFUSED save_task: id {task_id} already holds task "
                        f"(chat {t.get('chat_id')} msg {old_mid}); "
                        f"new write (chat {chat_id} msg {new_mid}) would destroy it"
                    )
                    return False
                break
        # Guard 2: refuse if same (chat, msg) already pending/downloading
        if new_mid is not None:
            for t in tasks:
                if _is_replaced(t):
                    continue
                if (str(t.get("chat_id")) == str(chat_id)
                        and str((t.get("extra_data") or {}).get("message_id")) == str(new_mid)
                        and t.get("download_state") in ("pending", "downloading")):
                    logger.warning(
                        f"save_task skipped: chat {chat_id} msg {new_mid} already "
                        f"exists ({(t.get('extra_data') or {}).get('task_id_display')})"
                    )
                    return False
        # Remove existing task with same task_id and atomically remove replaced placeholder
        tasks = [t for t in tasks if t.get("task_id") != task_id and not _is_replaced(t)]
        tasks.append({
            "task_id": task_id,
            "chat_id": chat_id,
            "url": url,
            "start_offset_id": start_offset_id,
            "end_offset_id": end_offset_id,
            "limit": limit,
            "download_filter": download_filter,
            "from_user_id": from_user_id,
            "task_type": task_type,
            "extra_data": extra_data or {},
            "status": "running",
            "download_state": download_state,
            "last_message_id": start_offset_id,
            "created_at": time.time(),
        })
        _save_all(tasks)
        logger.info(f"Saved bot task {task_id} ({task_type}) to persistence store")
        return True


def update_task_progress(task_id, last_message_id):
    """Update the last processed message_id for a task."""
    with _lock:
        tasks = _load_all()
        for task in tasks:
            if task.get("task_id") == task_id:
                task["last_message_id"] = last_message_id
                task["updated_at"] = time.time()
                break
        _save_all(tasks)


def complete_task(task_id):
    """Mark a task as completed and remove it from the store."""
    with _lock:
        tasks = _load_all()
        tid = task_id if isinstance(task_id, int) else int(task_id) if str(task_id).isdigit() else task_id
        before = len(tasks)
        tasks = [t for t in tasks if t.get("task_id") != tid and str(t.get("task_id", "")) != str(task_id)]
        _save_all(tasks)
        if len(tasks) < before:
            logger.info(f"Removed completed bot task {task_id} from store")


def get_running_tasks() -> list:
    """Get all tasks with status='running' for recovery."""
    with _lock:
        tasks = _load_all()
        return [t for t in tasks if t.get("status") == "running"]


def get_pending_tasks() -> list:
    """Get all tasks with download_state='pending' (not yet started downloading).
    
    'queued' state has been removed — consumer uses _in_queue set (in-memory)
    to track tasks already in asyncio Queue. Only 'pending' tasks need consuming.
    """
    with _lock:
        tasks = _load_all()
        return [t for t in tasks if t.get("status") == "running"
                and t.get("download_state", "pending") == "pending"]


def update_download_state(task_id, state: str):
    """Update the download_state of a task ('pending' or 'downloading')."""
    with _lock:
        tasks = _load_all()
        for task in tasks:
            if task.get("task_id") == task_id:
                task["download_state"] = state
                break
        _save_all(tasks)


def remove_task(task_id) -> bool:
    """Remove a task from the store (matching int or str task_id)."""
    with _lock:
        tasks = _load_all()
        before = len(tasks)
        tid_str = str(task_id)
        tasks = [
            t for t in tasks
            if t.get("task_id") != task_id and str(t.get("task_id", "")) != tid_str
        ]
        if len(tasks) < before:
            _save_all(tasks)
            return True
        return False


def batch_remove_tasks(task_ids: list) -> int:
    """Remove multiple tasks from the store in a single atomic write. Returns count removed."""
    if not task_ids:
        return 0
    tid_str_set = {str(tid) for tid in task_ids}
    with _lock:
        tasks = _load_all()
        before = len(tasks)
        tasks = [t for t in tasks if str(t.get("task_id", "")) not in tid_str_set]
        removed = before - len(tasks)
        if removed > 0:
            _save_all(tasks)
        return removed
