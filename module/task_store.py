"""Bot task persistence facade — delegates all storage operations to module.storage.

Preserves 100% backward-compatible function signatures for existing callers
(bot.py, web.py, media_downloader.py) and docker-compose.yaml single-file mounts.
"""

from __future__ import annotations

import threading
import time
from typing import Any, List, Optional

from module.storage import get_storage
from module.storage.base import (
    TaskRecord,
    parse_seq_from_display,
    safe_int,
)

# Kept for backward compatibility if external code imports _lock
_lock = threading.RLock()


def _parse_seq_from_display(task_id_display: str) -> int:
    """Extract the numeric part from 'MMDD-N' display id. Returns 0 if unparseable."""
    return parse_seq_from_display(task_id_display)


def _get_next_seq(date_str: str) -> int:
    """Get next sequential number for today via active storage backend."""
    display_id = get_storage().next_display_id(date_str)
    seq = parse_seq_from_display(display_id)
    return seq if seq > 0 else 1


def _set_seq(date_str: str, seq: int) -> None:
    """Set the counter to at least `seq` for today via active storage backend."""
    get_storage().sync_min_seq(date_str, int(seq))


def save_task(
    task_id,
    chat_id,
    url,
    start_offset_id,
    end_offset_id,
    limit,
    download_filter,
    from_user_id,
    task_type: str = "download",
    extra_data: Optional[dict] = None,
    replace_task_id=None,
    download_state: str = "pending",
) -> bool:
    """Save a new bot task via the active storage backend."""
    extra = dict(extra_data or {})
    cid = safe_int(chat_id, 0)
    if cid is None:
        cid = 0
    mid = safe_int(extra.get("message_id"))
    src_cid = safe_int(extra.get("source_chat_id"))
    src_mid = safe_int(extra.get("source_message_id"))
    display_id = str(extra.get("task_id_display") or (str(task_id) if task_id is not None else ""))
    chat_title = str(extra.get("source_chat_title") or extra.get("chat_title") or "")

    rec = TaskRecord(
        id=safe_int(task_id),
        task_id=task_id,
        display_id=display_id,
        task_type=task_type or "download",
        status=download_state or "pending",
        chat_id=cid,
        message_id=mid,
        source_chat_id=src_cid,
        source_message_id=src_mid,
        chat_title=chat_title,
        url=url or "",
        source_link=url or "",
        from_user_id=safe_int(from_user_id),
        start_offset_id=safe_int(start_offset_id, 0) or 0,
        end_offset_id=safe_int(end_offset_id, 0) or 0,
        last_message_id=safe_int(start_offset_id, 0) or 0,
        msg_limit=safe_int(limit, 0) or 0,
        download_filter=str(download_filter or ""),
        file_name=str(extra.get("filename") or ""),
        total_size=safe_int(extra.get("total_size"), 0) or 0,
        extra_data=extra,
        created_at=time.time(),
    )
    created = get_storage().create_task(rec, replace_task_id=replace_task_id)
    return created is not None


def update_task_progress(task_id, last_message_id) -> None:
    """Update the last processed message_id for a task."""
    if last_message_id is None:
        return
    get_storage().update_scan_cursor(task_id, int(last_message_id))


def complete_task(task_id) -> None:
    """Mark a bot task as completed / remove from active bot task store."""
    get_storage().complete_bot_task(task_id)


def get_running_tasks() -> List[dict]:
    """Get all running/interrupted/pending tasks in legacy dict format."""
    return [r.to_legacy_bot_task_dict() for r in get_storage().list_running()]


def get_pending_tasks() -> List[dict]:
    """Get all pending tasks in legacy dict format."""
    rows, _ = get_storage().list_pending(offset=0, limit=0)
    return [r.to_legacy_bot_task_dict() for r in rows]


def update_download_state(task_id, state: str) -> None:
    """Update the download_state of a task ('pending', 'fetching', 'downloading', 'interrupted')."""
    get_storage().update_download_state(task_id, state)


def remove_task(task_id) -> bool:
    """Remove a non-completed bot task from the store."""
    return get_storage().remove_bot_task(task_id)


def batch_remove_tasks(task_ids: list) -> int:
    """Remove multiple bot tasks from the store in a single atomic operation."""
    return get_storage().batch_remove_bot_tasks(task_ids)
