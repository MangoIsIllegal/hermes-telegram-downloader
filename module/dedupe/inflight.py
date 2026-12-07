"""Process-local inflight download registry to prevent concurrent duplicate downloads."""

from __future__ import annotations

import threading
import time
from typing import Any, Dict, Optional, Tuple


class InflightRegistry:
    """Thread-safe in-memory registry keyed by file_unique_id and (chat_id, message_id)."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._by_uid: Dict[str, Dict[str, Any]] = {}
        self._by_chat_msg: Dict[Tuple[int, int], Dict[str, Any]] = {}
        self._by_task_id: Dict[str, Tuple[str, Optional[Tuple[int, int]]]] = {}

    def register(
        self,
        *,
        task_id: Any,
        file_unique_id: str = "",
        chat_id: int = 0,
        message_id: Optional[int] = None,
        display_id: str = "",
        chat_title: str = "",
        file_name: str = "",
        file_size: int = 0,
        duration_sec: int = 0,
        width: int = 0,
        height: int = 0,
    ) -> None:
        tid_str = str(task_id) if task_id not in (None, "") else ""
        uid = str(file_unique_id or "").strip()
        cm_key: Optional[Tuple[int, int]] = None
        if chat_id and message_id is not None and int(message_id) > 0:
            cm_key = (int(chat_id), int(message_id))

        entry: Dict[str, Any] = {
            "task_id": task_id,
            "display_id": str(display_id or tid_str),
            "file_unique_id": uid,
            "chat_id": int(chat_id or 0),
            "message_id": int(message_id) if message_id is not None else None,
            "chat_title": str(chat_title or ""),
            "file_name": str(file_name or ""),
            "file_size": int(file_size or 0),
            "duration_sec": int(duration_sec or 0),
            "width": int(width or 0),
            "height": int(height or 0),
            "started_at": time.time(),
        }

        with self._lock:
            if uid:
                self._by_uid[uid] = entry
            if cm_key is not None:
                self._by_chat_msg[cm_key] = entry
            if tid_str:
                self._by_task_id[tid_str] = (uid, cm_key)

    def unregister(
        self,
        *,
        task_id: Any = None,
        file_unique_id: str = "",
        chat_id: int = 0,
        message_id: Optional[int] = None,
    ) -> None:
        tid_str = str(task_id) if task_id not in (None, "") else ""
        uid = str(file_unique_id or "").strip()
        cm_key: Optional[Tuple[int, int]] = None
        if chat_id and message_id is not None and int(message_id) > 0:
            cm_key = (int(chat_id), int(message_id))

        with self._lock:
            if tid_str and tid_str in self._by_task_id:
                rec_uid, rec_cm = self._by_task_id.pop(tid_str)
                if not uid:
                    uid = rec_uid
                if cm_key is None:
                    cm_key = rec_cm

            if uid:
                cur = self._by_uid.get(uid)
                if cur is not None and (not tid_str or str(cur.get("task_id", "")) == tid_str):
                    self._by_uid.pop(uid, None)

            if cm_key is not None:
                cur_cm = self._by_chat_msg.get(cm_key)
                if cur_cm is not None and (not tid_str or str(cur_cm.get("task_id", "")) == tid_str):
                    self._by_chat_msg.pop(cm_key, None)

    def find_conflict(
        self,
        *,
        file_unique_id: str = "",
        chat_id: int = 0,
        message_id: Optional[int] = None,
        exclude_task_id: Any = None,
    ) -> Optional[Dict[str, Any]]:
        uid = str(file_unique_id or "").strip()
        cm_key: Optional[Tuple[int, int]] = None
        if chat_id and message_id is not None and int(message_id) > 0:
            cm_key = (int(chat_id), int(message_id))
        excl = str(exclude_task_id) if exclude_task_id not in (None, "") else ""

        with self._lock:
            if uid and uid in self._by_uid:
                entry = self._by_uid[uid]
                if not excl or str(entry.get("task_id", "")) != excl:
                    return dict(entry)
            if cm_key is not None and cm_key in self._by_chat_msg:
                entry = self._by_chat_msg[cm_key]
                if not excl or str(entry.get("task_id", "")) != excl:
                    return dict(entry)
        return None

    def clear(self) -> None:
        with self._lock:
            self._by_uid.clear()
            self._by_chat_msg.clear()
            self._by_task_id.clear()

    def count(self) -> int:
        with self._lock:
            return len(self._by_task_id)
