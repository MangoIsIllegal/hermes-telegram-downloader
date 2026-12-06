"""Local JSON file storage backend (FileStorageBackend).

Maintains 100% file-location and format compatibility with existing JSON stores:
- <data_dir>/bot_tasks.json
- <data_dir>/download_history.json
- <data_dir>/paused_tasks.json
- <data_dir>/task_counter.json

Improvements over legacy direct-file access (M3 / Phase S1):
- In-memory caches protected by a single threading.RLock (zero periodic disk re-reads)
- Lock-ordered atomic writes via PID+TID unique temp files + fsync + os.replace()
- Canonical chat_id / msg_id normalization (no int vs str key split)
- Single atomic flush for batch deletes
"""

from __future__ import annotations

import json
import os
import tempfile
import threading
import time
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

from module.storage.base import (
    TaskRecord,
    logger,
    parse_composite_key,
    parse_seq_from_display,
    safe_int,
)


def _norm_str(v: Any) -> str:
    if v is None:
        return ""
    return str(v).strip()


class FileStorageBackend:
    """Thread-safe, in-memory cached JSON storage backend."""

    backend_name: str = "file"

    def __init__(self, data_dir: Optional[str] = None) -> None:
        base_dir = data_dir or os.path.join(os.path.abspath("."), "log")
        self.data_dir = os.path.abspath(base_dir)
        self.tasks_file = os.path.join(self.data_dir, "bot_tasks.json")
        self.counter_file = os.path.join(self.data_dir, "task_counter.json")
        self.history_file = os.path.join(self.data_dir, "download_history.json")
        self.paused_file = os.path.join(self.data_dir, "paused_tasks.json")

        # Lock hierarchy: ALWAYS acquire _io_lock BEFORE _lock if both are needed.
        # Mutators only hold _lock; disk writers hold _io_lock, briefly acquire _lock
        # to snapshot immutable state, release _lock, then perform atomic I/O.
        self._lock = threading.RLock()
        self._io_lock = threading.Lock()
        self._initialized = False

        # In-memory caches
        self._bot_tasks: List[Dict[str, Any]] = []
        self._completed: Dict[Tuple[str, str], Dict[str, Any]] = {}  # (cid_str, mid_str) -> legacy dict
        self._failed: List[Dict[str, Any]] = []
        self._skipped: List[Dict[str, Any]] = []
        self._chat_titles: Dict[str, str] = {}
        self._paused: Set[str] = set()
        self._counter: Dict[str, Any] = {"date": "", "seq": 0, "last_task_id": 0}
        self._next_task_id: int = 0
        self._history_dirty: bool = False
        self._paused_dirty: bool = False

    # ------------------------------------------------------------------
    # Lifecycle & Health
    # ------------------------------------------------------------------

    def initialize(self) -> None:
        os.makedirs(self.data_dir, exist_ok=True)
        self.reload()
        self._initialized = True

    def reload(self) -> None:
        """Load all 4 JSON files from disk into memory caches."""
        bot_tasks = self._read_json_file(self.tasks_file, default=[])
        if not isinstance(bot_tasks, list):
            bot_tasks = []

        history = self._read_json_file(self.history_file, default={})
        if not isinstance(history, dict):
            history = {}

        paused = self._read_json_file(self.paused_file, default=[])
        if not isinstance(paused, list):
            paused = []

        counter = self._read_json_file(self.counter_file, default={})
        if not isinstance(counter, dict):
            counter = {}

        completed_map: Dict[Tuple[str, str], Dict[str, Any]] = {}
        for item in history.get("completed", []) or []:
            if not isinstance(item, dict):
                continue
            cid = _norm_str(item.get("chat_id"))
            mid = _norm_str(item.get("msg_id"))
            if cid and mid:
                completed_map[(cid, mid)] = {
                    "task_id": str(item.get("task_id", "")),
                    "chat_id": cid,
                    "msg_id": mid,
                    "file_name": item.get("file_name", ""),
                    "total_size": int(item.get("total_size", 0) or 0),
                    "chat_title": item.get("chat_title", ""),
                    "start_time": float(item.get("start_time", 0) or 0),
                    "end_time": float(item.get("end_time", 0) or 0),
                    "task_id_display": item.get("task_id_display", ""),
                }

        failed_list: List[Dict[str, Any]] = []
        for item in history.get("failed", []) or []:
            if isinstance(item, dict):
                failed_list.append(dict(item))

        skipped_list: List[Dict[str, Any]] = []
        for item in history.get("skipped", []) or []:
            if isinstance(item, dict):
                skipped_list.append(dict(item))

        titles = history.get("chat_titles", {})
        chat_titles = {str(k): str(v) for k, v in titles.items()} if isinstance(titles, dict) else {}

        with self._lock:
            self._bot_tasks = [dict(t) for t in bot_tasks if isinstance(t, dict)]
            self._completed = completed_map
            self._failed = failed_list
            self._skipped = skipped_list
            self._chat_titles = chat_titles
            self._paused = {str(x) for x in paused if x is not None and str(x) != ""}
            last_tid = safe_int(counter.get("last_task_id"), 0) or 0
            self._counter = {
                "date": str(counter.get("date", "")),
                "seq": int(counter.get("seq", 0) or 0),
                "last_task_id": last_tid,
            }
            max_id = max(last_tid, self.get_max_task_id())
            if max_id > self._next_task_id:
                self._next_task_id = max_id
            if self._next_task_id > self._counter["last_task_id"]:
                self._counter["last_task_id"] = self._next_task_id
            self._history_dirty = False
            self._paused_dirty = False

    def close(self) -> None:
        """Flush any in-memory state cleanly on shutdown."""
        if not self._initialized:
            return
        try:
            with self._lock:
                flush_hist = self._history_dirty
                flush_paused = self._paused_dirty
            if flush_hist:
                self._flush_history()
            if flush_paused:
                self._flush_paused()
        except Exception as e:
            logger.warning(f"FileStorageBackend close flush warning: {e}")

    def healthcheck(self) -> Dict[str, Any]:
        writable = os.path.isdir(self.data_dir) and os.access(self.data_dir, os.W_OK)
        with self._lock:
            counts = {
                "bot_tasks": len(self._bot_tasks),
                "completed": len(self._completed),
                "failed": len(self._failed),
                "skipped": len(self._skipped),
                "paused": len(self._paused),
            }
        return {
            "backend": self.backend_name,
            "ok": bool(writable),
            "data_dir": self.data_dir,
            "counts": counts,
        }

    # ------------------------------------------------------------------
    # Atomic JSON I/O Helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _read_json_file(path: str, default: Any) -> Any:
        try:
            if not os.path.exists(path):
                return default
            with open(path, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception as e:
            logger.warning(f"Failed to load {os.path.basename(path)}: {e}")
            return default

    def _atomic_write_json_unlocked(
        self,
        target_path: str,
        payload: Any,
        indent: Optional[int] = 2,
    ) -> None:
        """Write JSON atomically (caller MUST hold self._io_lock)."""
        parent_dir = os.path.dirname(os.path.abspath(target_path))
        os.makedirs(parent_dir, exist_ok=True)
        prefix = f".{os.path.basename(target_path)}.{os.getpid()}.{threading.get_ident()}."
        tmp_path: Optional[str] = None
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

    def _flush_bot_tasks(self) -> None:
        try:
            with self._io_lock:
                with self._lock:
                    snapshot = [dict(t) for t in self._bot_tasks]
                self._atomic_write_json_unlocked(self.tasks_file, snapshot, indent=2)
        except Exception as e:
            logger.warning(f"Failed to save bot tasks: {e}")

    def _flush_history(self) -> None:
        try:
            with self._io_lock:
                with self._lock:
                    completed_list = [dict(v) for v in self._completed.values()]
                    failed_list = [dict(f) for f in self._failed]
                    skipped_list = [dict(s) for s in self._skipped]
                    chat_titles = dict(self._chat_titles)
                    self._history_dirty = False
                payload = {
                    "completed": completed_list,
                    "failed": failed_list,
                    "skipped": skipped_list,
                    "chat_titles": chat_titles,
                }
                self._atomic_write_json_unlocked(self.history_file, payload, indent=2)
        except Exception as e:
            with self._lock:
                self._history_dirty = True
            logger.warning(f"Failed to save download history: {e}")

    def _flush_paused(self) -> None:
        try:
            with self._io_lock:
                with self._lock:
                    snapshot = sorted(self._paused)
                    self._paused_dirty = False
                self._atomic_write_json_unlocked(self.paused_file, snapshot, indent=0)
        except Exception as e:
            with self._lock:
                self._paused_dirty = True
            logger.warning(f"Failed to save paused tasks: {e}")

    def _flush_counter(self) -> None:
        try:
            with self._io_lock:
                with self._lock:
                    snapshot = dict(self._counter)
                self._atomic_write_json_unlocked(self.counter_file, snapshot, indent=None)
        except Exception as e:
            logger.warning(f"Failed to save task counter: {e}")

    def flush(self) -> None:
        """Explicitly flush history to disk (used by download_stat.save_downloads facade)."""
        self._flush_history()

    # ------------------------------------------------------------------
    # Conversion Helpers
    # ------------------------------------------------------------------

    def _bot_dict_to_record(self, d: Dict[str, Any]) -> TaskRecord:
        extra = dict(d.get("extra_data") or {})
        tid = d.get("task_id")
        cid = safe_int(d.get("chat_id"), 0)
        if cid is None:
            cid = 0
        mid = safe_int(extra.get("message_id"))
        src_cid = safe_int(extra.get("source_chat_id"))
        src_mid = safe_int(extra.get("source_message_id"))
        display_id = str(extra.get("task_id_display") or (str(tid) if tid is not None else ""))
        chat_title = (
            extra.get("chat_title")
            or extra.get("source_chat_title")
            or self._chat_titles.get(str(cid), "")
        )
        ckey = f"{cid}_{mid}" if mid is not None else ""
        paused = (
            (tid is not None and str(tid) in self._paused)
            or (bool(ckey) and ckey in self._paused)
            or (bool(display_id) and display_id in self._paused)
        )
        return TaskRecord(
            id=safe_int(tid),
            task_id=tid,
            display_id=display_id,
            task_type=str(d.get("task_type") or "download"),
            status=str(d.get("download_state") or "pending"),
            is_paused=paused,
            chat_id=cid,
            message_id=mid,
            source_chat_id=src_cid,
            source_message_id=src_mid,
            chat_title=str(chat_title or ""),
            url=str(d.get("url") or ""),
            source_link=str(d.get("url") or ""),
            from_user_id=safe_int(d.get("from_user_id")),
            start_offset_id=safe_int(d.get("start_offset_id"), 0) or 0,
            end_offset_id=safe_int(d.get("end_offset_id"), 0) or 0,
            last_message_id=safe_int(d.get("last_message_id"), 0) or 0,
            msg_limit=safe_int(d.get("limit"), 0) or 0,
            download_filter=str(d.get("download_filter") or ""),
            file_name=str(extra.get("filename") or ""),
            save_path=str(extra.get("save_path") or ""),
            total_size=safe_int(extra.get("total_size"), 0) or 0,
            extra_data=extra,
            created_at=float(d.get("created_at") or 0),
            updated_at=float(d.get("updated_at") or d.get("created_at") or 0),
        )

    def _completed_dict_to_record(self, item: Dict[str, Any]) -> TaskRecord:
        cid = safe_int(item.get("chat_id"), 0) or 0
        mid = safe_int(item.get("msg_id"))
        tid_raw = item.get("task_id", "")
        fname = str(item.get("file_name") or "")
        chat_title = str(item.get("chat_title") or self._chat_titles.get(str(cid), ""))
        start_ts = float(item.get("start_time") or 0)
        end_ts = float(item.get("end_time") or start_ts or 0)
        display_id = str(item.get("task_id_display") or "")
        return TaskRecord(
            id=safe_int(tid_raw),
            task_id=tid_raw if tid_raw != "" else f"{cid}_{mid}",
            display_id=display_id or f"{cid}_{mid}",
            task_type="direct",
            status="completed",
            is_paused=False,
            chat_id=cid,
            message_id=mid,
            chat_title=chat_title,
            file_name=fname,
            save_path=fname,
            total_size=int(item.get("total_size") or 0),
            created_at=start_ts,
            started_at=start_ts or None,
            completed_at=end_ts or None,
            updated_at=end_ts or start_ts,
        )

    def _failed_dict_to_record(self, item: Dict[str, Any]) -> TaskRecord:
        cid = safe_int(item.get("chat_id"), 0) or 0
        mid = safe_int(item.get("msg_id"))
        tid_raw = str(item.get("task_id") or "")
        internal_tid = safe_int(item.get("internal_task_id"))
        fname = str(item.get("file_name") or "")
        ts = float(item.get("timestamp") or 0)
        chat_title = self._chat_titles.get(str(cid), str(cid))
        extra_data: Dict[str, Any] = {}
        reply_mid = safe_int(item.get("reply_message_id"))
        if reply_mid and reply_mid > 0:
            extra_data["reply_message_id"] = reply_mid
        reply_cid = item.get("reply_chat_id")
        if reply_cid not in (None, "", 0):
            parsed_rcid = safe_int(reply_cid)
            extra_data["reply_chat_id"] = parsed_rcid if parsed_rcid is not None else reply_cid
        return TaskRecord(
            id=internal_tid if internal_tid is not None else safe_int(tid_raw),
            task_id=tid_raw,
            display_id=tid_raw,
            task_type="direct",
            status="failed",
            is_paused=False,
            chat_id=cid,
            message_id=mid,
            chat_title=chat_title,
            source_link=str(item.get("source_link") or ""),
            from_user_id=safe_int(item.get("from_user_id")),
            file_name=fname,
            save_path=fname,
            total_size=int(item.get("total_size") or 0),
            error_message=str(item.get("error_message") or "Unknown error"),
            extra_data=extra_data,
            created_at=ts,
            failed_at=ts or None,
            updated_at=ts,
        )

    def _skipped_dict_to_record(self, item: Dict[str, Any]) -> TaskRecord:
        cid = safe_int(item.get("chat_id"), 0) or 0
        mid = safe_int(item.get("msg_id"))
        tid_raw = str(item.get("task_id") or "")
        internal_tid = safe_int(item.get("internal_task_id"))
        if internal_tid is None:
            internal_tid = safe_int(item.get("db_id"))
        fname = str(item.get("file_name") or "")
        ts = float(item.get("skipped_at") or item.get("timestamp") or 0)
        chat_title = str(item.get("chat_title") or self._chat_titles.get(str(cid), str(cid)))
        skip_reason = str(item.get("skip_reason") or "")
        dedupe_meta = item.get("dedupe_meta")
        extra_data: Dict[str, Any] = {}
        if isinstance(dedupe_meta, dict):
            extra_data["dedupe_meta"] = dict(dedupe_meta)
        if item.get("file_unique_id"):
            extra_data["file_unique_id"] = str(item["file_unique_id"])
        if "force_downloadable" in item:
            dm = extra_data.setdefault("dedupe_meta", {})
            if isinstance(dm, dict) and "force_downloadable" not in dm:
                dm["force_downloadable"] = bool(item["force_downloadable"])
        reply_mid = safe_int(item.get("reply_message_id"))
        if reply_mid and reply_mid > 0:
            extra_data["reply_message_id"] = reply_mid
        reply_cid = item.get("reply_chat_id")
        if reply_cid not in (None, "", 0):
            parsed_rcid = safe_int(reply_cid)
            extra_data["reply_chat_id"] = parsed_rcid if parsed_rcid is not None else reply_cid
        return TaskRecord(
            id=internal_tid if internal_tid is not None else safe_int(tid_raw),
            task_id=internal_tid if internal_tid is not None else tid_raw,
            display_id=tid_raw or (str(internal_tid) if internal_tid is not None else f"{cid}_{mid}"),
            task_type="direct",
            status="skipped",
            is_paused=False,
            chat_id=cid,
            message_id=mid,
            chat_title=chat_title,
            source_link=str(item.get("source_link") or ""),
            from_user_id=safe_int(item.get("from_user_id")),
            file_name=fname,
            save_path=fname,
            total_size=int(item.get("total_size") or 0),
            skip_reason=skip_reason,
            extra_data=extra_data,
            created_at=ts,
            skipped_at=ts or None,
            updated_at=ts,
        )

    # ------------------------------------------------------------------
    # Display ID Counter
    # ------------------------------------------------------------------

    def next_seq(self, date_str: Optional[str] = None) -> int:
        """Atomically increment daily sequence number and persist task_counter.json."""
        d_str = date_str or time.strftime("%m%d")
        with self._lock:
            if self._counter.get("date") == d_str:
                self._counter["seq"] = int(self._counter.get("seq", 0)) + 1
            else:
                self._counter["date"] = d_str
                self._counter["seq"] = 1
            seq = self._counter["seq"]
        self._flush_counter()
        return seq

    def next_display_id(self, date_str: Optional[str] = None) -> str:
        d_str = date_str or time.strftime("%m%d")
        seq = self.next_seq(d_str)
        return f"{d_str}-{seq}"

    def sync_min_seq(self, date_str: str, seq: int) -> None:
        if seq <= 0:
            return
        changed = False
        with self._lock:
            if self._counter.get("date") == date_str and int(self._counter.get("seq", 0)) >= seq:
                return
            self._counter["date"] = date_str
            self._counter["seq"] = int(seq)
            changed = True
        if changed:
            self._flush_counter()

    def get_max_task_id(self) -> int:
        with self._lock:
            max_id = max(self._next_task_id, safe_int(self._counter.get("last_task_id"), 0) or 0)
            for t in self._bot_tasks:
                tid = safe_int(t.get("task_id"))
                if tid is not None and tid > max_id:
                    max_id = tid
            for v in self._completed.values():
                tid = safe_int(v.get("task_id"))
                if tid is not None and tid > max_id:
                    max_id = tid
            for f in self._failed:
                tid = safe_int(f.get("task_id"))
                if tid is not None and tid > max_id:
                    max_id = tid
            for s in self._skipped:
                for k in ("internal_task_id", "db_id", "task_id"):
                    tid = safe_int(s.get(k))
                    if tid is not None and tid > max_id:
                        max_id = tid
            return max_id

    def _allocate_next_task_id_unlocked(self) -> int:
        """Allocate next monotonic task_id (caller MUST hold self._lock; does not flush)."""
        base = max(self._next_task_id, self.get_max_task_id())
        self._next_task_id = base + 1
        if self._next_task_id > (safe_int(self._counter.get("last_task_id"), 0) or 0):
            self._counter["last_task_id"] = self._next_task_id
        return self._next_task_id

    def next_task_id(self) -> int:
        """Allocate next monotonic internal task_id (single source of truth, S2)."""
        with self._lock:
            allocated = self._allocate_next_task_id_unlocked()
        self._flush_counter()
        return allocated

    # ------------------------------------------------------------------
    # Task Writes & State Machine
    # ------------------------------------------------------------------

    def create_task(
        self,
        task: TaskRecord,
        *,
        replace_task_id: Optional[Any] = None,
    ) -> Optional[TaskRecord]:
        extra = dict(task.extra_data or {})
        if task.message_id is not None and "message_id" not in extra:
            extra["message_id"] = task.message_id
        if task.display_id and "task_id_display" not in extra:
            extra["task_id_display"] = task.display_id
        if task.source_chat_id and "source_chat_id" not in extra:
            extra["source_chat_id"] = task.source_chat_id
        if task.source_message_id and "source_message_id" not in extra:
            extra["source_message_id"] = task.source_message_id
        if task.chat_title and "source_chat_title" not in extra and "chat_title" not in extra:
            extra["source_chat_title"] = task.chat_title

        new_mid = extra.get("message_id")
        replace_tid_str = str(replace_task_id) if replace_task_id is not None else None

        def _is_replaced(t: Dict[str, Any]) -> bool:
            if replace_task_id is None:
                return False
            tid = t.get("task_id")
            return tid == replace_task_id or str(tid) == replace_tid_str

        counter_changed = False
        with self._lock:
            task_id = task.effective_task_id
            if task_id is None:
                task_id = self._allocate_next_task_id_unlocked()
                counter_changed = True
            elif isinstance(task_id, int) and not isinstance(task_id, bool) and task_id > self._next_task_id:
                self._next_task_id = task_id
                if task_id > (safe_int(self._counter.get("last_task_id"), 0) or 0):
                    self._counter["last_task_id"] = task_id
                    counter_changed = True

            # Guard 1: refuse to overwrite a different task holding the same task_id
            for t in self._bot_tasks:
                if t.get("task_id") == task_id and not _is_replaced(t):
                    old_mid = (t.get("extra_data") or {}).get("message_id")
                    if str(old_mid) != str(new_mid):
                        logger.error(
                            f"REFUSED create_task: id {task_id} already holds task "
                            f"(chat {t.get('chat_id')} msg {old_mid}); "
                            f"new write (chat {task.chat_id} msg {new_mid}) would destroy it"
                        )
                        return None
                    break

            # Guard 2: refuse duplicate active (chat_id, message_id)
            if new_mid is not None:
                for t in self._bot_tasks:
                    if _is_replaced(t):
                        continue
                    if (
                        str(t.get("chat_id")) == str(task.chat_id)
                        and str((t.get("extra_data") or {}).get("message_id")) == str(new_mid)
                        and t.get("download_state") in ("pending", "fetching", "downloading")
                    ):
                        logger.warning(
                            f"create_task skipped: chat {task.chat_id} msg {new_mid} already "
                            f"exists ({(t.get('extra_data') or {}).get('task_id_display')})"
                        )
                        return None

            self._bot_tasks = [
                t for t in self._bot_tasks
                if t.get("task_id") != task_id and not _is_replaced(t)
            ]
            now = task.created_at or time.time()
            entry: Dict[str, Any] = {
                "task_id": task_id,
                "chat_id": task.chat_id,
                "url": task.url or "",
                "start_offset_id": task.start_offset_id,
                "end_offset_id": task.end_offset_id,
                "limit": task.msg_limit,
                "download_filter": task.download_filter if task.download_filter != "" else None,
                "from_user_id": task.from_user_id if task.from_user_id is not None else "",
                "task_type": task.task_type,
                "extra_data": extra,
                "status": "running",
                "download_state": task.status or "pending",
                "last_message_id": task.last_message_id if task.last_message_id else task.start_offset_id,
                "created_at": now,
            }
            self._bot_tasks.append(entry)
            rec = self._bot_dict_to_record(entry)

        self._flush_bot_tasks()
        if counter_changed:
            self._flush_counter()
        logger.info(f"Saved bot task {task_id} ({task.task_type}) to file storage")
        return rec

    def claim_next_pending(
        self,
        exclude_task_ids: Optional[Set[Any]] = None,
    ) -> Optional[TaskRecord]:
        excluded_strs = {str(x) for x in (exclude_task_ids or set())}
        changed = False
        claimed: Optional[TaskRecord] = None

        with self._lock:
            # Sort indices by created_at ascending for strict FIFO
            indexed = sorted(
                enumerate(self._bot_tasks),
                key=lambda pair: (float(pair[1].get("created_at") or 0), pair[0]),
            )
            config_indices_to_remove: Set[int] = set()
            for idx, t in indexed:
                if t.get("status") != "running":
                    continue
                if t.get("download_state", "pending") != "pending":
                    continue
                tid = t.get("task_id")
                if tid is None or str(tid) == "":
                    continue
                if str(tid) in excluded_strs:
                    continue
                ttype = t.get("task_type", "")
                if ttype == "config":
                    config_indices_to_remove.add(idx)
                    continue
                if ttype in ("retry", "batch_download", "forward"):
                    continue
                t_chat_id = t.get("chat_id")
                t_extra = t.get("extra_data") or {}
                t_msg_id = t_extra.get("message_id") or t_extra.get("source_message_id")
                if not t_chat_id or not t_msg_id:
                    continue
                # Skip paused tasks (check composite key, task_id, and display_id)
                ckey = f"{t_chat_id}_{t_msg_id}"
                disp = str(t_extra.get("task_id_display") or "")
                if (
                    str(tid) in self._paused
                    or ckey in self._paused
                    or (disp and disp in self._paused)
                ):
                    continue
                t["download_state"] = "fetching"
                t["updated_at"] = time.time()
                claimed = self._bot_dict_to_record(t)
                changed = True
                break

            if config_indices_to_remove:
                self._bot_tasks = [
                    t for i, t in enumerate(self._bot_tasks) if i not in config_indices_to_remove
                ]
                changed = True

        if changed:
            self._flush_bot_tasks()
        return claimed

    def mark_downloading(
        self,
        task_id: Any,
        file_name: str = "",
        total_size: int = 0,
    ) -> None:
        changed = False
        tid_str = str(task_id)
        with self._lock:
            for t in self._bot_tasks:
                if t.get("task_id") == task_id or str(t.get("task_id", "")) == tid_str:
                    t["download_state"] = "downloading"
                    t["updated_at"] = time.time()
                    extra = t.setdefault("extra_data", {})
                    if file_name:
                        extra["filename"] = file_name
                    if total_size > 0:
                        extra["total_size"] = int(total_size)
                    changed = True
                    break
        if changed:
            self._flush_bot_tasks()

    def update_download_state(self, task_id: Any, state: str) -> None:
        changed = False
        tid_str = str(task_id)
        with self._lock:
            for t in self._bot_tasks:
                if t.get("task_id") == task_id or str(t.get("task_id", "")) == tid_str:
                    if t.get("download_state") != state:
                        t["download_state"] = state
                        t["updated_at"] = time.time()
                        changed = True
                    break
        if changed:
            self._flush_bot_tasks()

    def update_scan_cursor(self, task_id: Any, last_message_id: int) -> None:
        changed = False
        tid_str = str(task_id)
        with self._lock:
            for t in self._bot_tasks:
                if t.get("task_id") == task_id or str(t.get("task_id", "")) == tid_str:
                    t["last_message_id"] = last_message_id
                    t["updated_at"] = time.time()
                    changed = True
                    break
        if changed:
            self._flush_bot_tasks()

    def update_extra_data(self, task_id: Any, updates: Dict[str, Any]) -> None:
        if not updates:
            return
        changed = False
        tid_str = str(task_id)
        active_states = ("pending", "fetching", "downloading", "interrupted")
        with self._lock:
            target = None
            for t in self._bot_tasks:
                if str(t.get("download_state") or "pending") not in active_states:
                    continue
                if t.get("task_id") == task_id or str(t.get("task_id", "")) == tid_str:
                    target = t
                    break
            if target is None:
                for t in self._bot_tasks:
                    if str(t.get("download_state") or "pending") not in active_states:
                        continue
                    ex = t.get("extra_data")
                    if isinstance(ex, dict) and str(ex.get("task_id_display", "")) == tid_str:
                        target = t
                        break
            if target is not None:
                extra = target.get("extra_data")
                if not isinstance(extra, dict):
                    extra = {}
                    target["extra_data"] = extra
                    changed = True
                for k, v in updates.items():
                    if extra.get(k) != v:
                        extra[k] = v
                        changed = True
                if changed:
                    target["updated_at"] = time.time()
        if changed:
            self._flush_bot_tasks()

    def mark_completed(
        self,
        task_id: Optional[Any],
        *,
        chat_id: int = 0,
        msg_id: Optional[int] = None,
        display_id: str = "",
        file_name: str = "",
        save_path: str = "",
        total_size: int = 0,
        chat_title: str = "",
        start_time: float = 0.0,
        end_time: float = 0.0,
    ) -> None:
        now = time.time()
        bot_changed = False
        paused_changed = False
        cid_str = _norm_str(chat_id)
        mid_str = _norm_str(msg_id)
        fpath = save_path or file_name or ""

        with self._lock:
            # Resolve missing chat_id/msg_id/display_id from matching bot_task if available
            matched_idx: Optional[int] = None
            is_batch_task = False
            if task_id is not None and str(task_id) != "":
                tid_str = str(task_id)
                for idx, t in enumerate(self._bot_tasks):
                    if t.get("task_id") == task_id or str(t.get("task_id", "")) == tid_str:
                        extra = t.get("extra_data") or {}
                        if not cid_str or cid_str == "0":
                            cid_str = _norm_str(t.get("chat_id"))
                        if not mid_str:
                            mid_str = _norm_str(extra.get("message_id") or extra.get("source_message_id"))
                        if not display_id:
                            display_id = str(extra.get("task_id_display") or "")
                        if not chat_title:
                            chat_title = str(extra.get("source_chat_title") or extra.get("chat_title") or "")
                        if not start_time:
                            start_time = float(t.get("created_at") or 0)
                        if t.get("task_type") in ("batch_download", "forward"):
                            is_batch_task = True
                        else:
                            matched_idx = idx
                        break
            if not is_batch_task and display_id:
                disp_str = str(display_id)
                for t in self._bot_tasks:
                    if (
                        t.get("task_type") in ("batch_download", "forward")
                        and str((t.get("extra_data") or {}).get("task_id_display", "")) == disp_str
                    ):
                        is_batch_task = True
                        break

            if cid_str and mid_str:
                resolved_title = chat_title or self._chat_titles.get(cid_str, cid_str)
                self._completed[(cid_str, mid_str)] = {
                    "task_id": str(task_id if task_id is not None else ""),
                    "chat_id": cid_str,
                    "msg_id": mid_str,
                    "file_name": fpath,
                    "total_size": int(total_size or 0),
                    "chat_title": resolved_title,
                    "start_time": float(start_time or now),
                    "end_time": float(end_time or now),
                    "task_id_display": display_id or "",
                }
                self._history_dirty = True

            if matched_idx is not None:
                self._bot_tasks.pop(matched_idx)
                bot_changed = True

            before_p = len(self._paused)
            if cid_str and mid_str:
                self._paused.discard(f"{cid_str}_{mid_str}")
            if not is_batch_task:
                if task_id is not None and str(task_id) != "":
                    self._paused.discard(str(task_id))
                if display_id:
                    self._paused.discard(str(display_id))
            paused_changed = len(self._paused) < before_p
            if paused_changed:
                self._paused_dirty = True

        self._flush_history()
        if bot_changed:
            self._flush_bot_tasks()
        if paused_changed:
            self._flush_paused()

    def complete_bot_task(self, task_id: Any) -> None:
        removed = self.remove_bot_task(task_id)
        if removed:
            logger.info(f"Removed completed bot task {task_id} from file storage")

    def mark_failed(
        self,
        task_id: Optional[Any],
        *,
        chat_id: int,
        msg_id: Optional[int],
        display_id: str,
        file_name: str,
        error_message: str,
        total_size: int = 0,
        source_link: str = "",
        from_user_id: Any = 0,
        reply_message_id: int = 0,
        reply_chat_id: Any = 0,
    ) -> None:
        ckey = f"{chat_id}_{msg_id}"
        label_id = str(display_id or (task_id if task_id is not None else ""))
        bot_changed = False
        paused_changed = False
        with self._lock:
            prev_reply_mid = 0
            prev_reply_cid: Any = 0
            for prev_f in self._failed:
                if f"{prev_f.get('chat_id', '')}_{prev_f.get('msg_id', '')}" == ckey:
                    pm = safe_int(prev_f.get("reply_message_id"))
                    if pm and pm > 0:
                        prev_reply_mid = pm
                    pc = prev_f.get("reply_chat_id")
                    if pc not in (None, "", 0):
                        prev_reply_cid = pc
                    break

            self._failed = [
                f for f in self._failed
                if f"{f.get('chat_id', '')}_{f.get('msg_id', '')}" != ckey
            ]
            # Extract reply_message_id / reply_chat_id from matching single-file bot_tasks BEFORE removal
            reply_mid = 0
            reply_cid: Any = 0
            is_batch_task = False
            if task_id is not None and str(task_id) != "":
                tid_str = str(task_id)
                for t in self._bot_tasks:
                    if t.get("task_id") == task_id or str(t.get("task_id", "")) == tid_str:
                        if t.get("task_type") in ("batch_download", "forward"):
                            is_batch_task = True
                            break
                        ex = t.get("extra_data")
                        if isinstance(ex, dict):
                            rm = safe_int(ex.get("reply_message_id"))
                            if rm and rm > 0:
                                reply_mid = rm
                            rc = ex.get("reply_chat_id")
                            if rc not in (None, "", 0):
                                reply_cid = rc
            if not is_batch_task and not reply_mid:
                for t in self._bot_tasks:
                    if t.get("task_type") in ("batch_download", "forward"):
                        continue
                    ex = t.get("extra_data")
                    if not isinstance(ex, dict):
                        continue
                    same_disp = bool(label_id) and str(ex.get("task_id_display", "")) == label_id
                    same_cm = (
                        msg_id is not None
                        and safe_int(t.get("chat_id")) == chat_id
                        and safe_int(ex.get("message_id")) == msg_id
                    )
                    if same_disp or same_cm:
                        rm = safe_int(ex.get("reply_message_id"))
                        if rm and rm > 0:
                            reply_mid = rm
                        rc = ex.get("reply_chat_id")
                        if rc not in (None, "", 0):
                            reply_cid = rc
                        if reply_mid:
                            break
            if not reply_mid and prev_reply_mid:
                reply_mid = prev_reply_mid
            if reply_cid in (None, "", 0) and prev_reply_cid not in (None, "", 0):
                reply_cid = prev_reply_cid
            if not reply_mid and reply_message_id:
                rm = safe_int(reply_message_id)
                if rm and rm > 0:
                    reply_mid = rm
            if reply_cid in (None, "", 0) and reply_chat_id not in (None, "", 0):
                reply_cid = reply_chat_id

            failed_entry: Dict[str, Any] = {
                "chat_id": chat_id,
                "msg_id": msg_id if msg_id is not None else 0,
                "task_id": label_id,
                "file_name": file_name or "",
                "error_message": error_message or "Unknown error",
                "total_size": int(total_size or 0),
                "source_link": source_link or "",
                "from_user_id": str(from_user_id) if from_user_id not in (None, "", 0) else "",
                "timestamp": time.time(),
            }
            if task_id not in (None, ""):
                failed_entry["internal_task_id"] = str(task_id)
            if reply_mid and reply_mid > 0:
                failed_entry["reply_message_id"] = int(reply_mid)
            if reply_cid not in (None, "", 0):
                parsed_rc = safe_int(reply_cid)
                failed_entry["reply_chat_id"] = parsed_rc if parsed_rc is not None else reply_cid
            self._failed.append(failed_entry)
            self._history_dirty = True
            # If a matching single-message bot task exists by task_id, remove it from bot_tasks
            if task_id is not None and str(task_id) != "":
                tid_str = str(task_id)
                before = len(self._bot_tasks)
                self._bot_tasks = [
                    t for t in self._bot_tasks
                    if not (
                        (t.get("task_id") == task_id or str(t.get("task_id", "")) == tid_str)
                        and t.get("task_type") not in ("batch_download", "forward")
                    )
                ]
                bot_changed = len(self._bot_tasks) < before
            if not is_batch_task and label_id:
                for t in self._bot_tasks:
                    if (
                        t.get("task_type") in ("batch_download", "forward")
                        and str((t.get("extra_data") or {}).get("task_id_display", "")) == label_id
                    ):
                        is_batch_task = True
                        break

            before_p = len(self._paused)
            self._paused.discard(ckey)
            if not is_batch_task:
                if label_id:
                    self._paused.discard(label_id)
                if task_id is not None and str(task_id) != "":
                    self._paused.discard(str(task_id))
            paused_changed = len(self._paused) < before_p
            if paused_changed:
                self._paused_dirty = True

        self._flush_history()
        if bot_changed:
            self._flush_bot_tasks()
        if paused_changed:
            self._flush_paused()

    def retry_failed(self, identifier: str) -> Optional[TaskRecord]:
        ident = str(identifier).strip()
        parsed_ckey = parse_composite_key(ident)
        rec: Optional[TaskRecord] = None
        paused_changed = False

        with self._lock:
            match_idx: Optional[int] = None
            for idx, item in enumerate(self._failed):
                item_tid = str(item.get("task_id", ""))
                item_internal_tid = str(item.get("internal_task_id", "") or "")
                item_ckey = f"{item.get('chat_id', '')}_{item.get('msg_id', '')}"
                matched = (
                    item_tid == ident
                    or (bool(item_internal_tid) and item_internal_tid == ident)
                    or item_ckey == ident
                )
                if not matched and parsed_ckey is not None:
                    if safe_int(item.get("chat_id")) == parsed_ckey[0] and safe_int(item.get("msg_id")) == parsed_ckey[1]:
                        matched = True
                if matched:
                    match_idx = idx
                    break

            if match_idx is None:
                return None

            item = self._failed[match_idx]
            cid = safe_int(item.get("chat_id"), 0) or 0
            mid = safe_int(item.get("msg_id"))
            if not cid or mid is None or mid <= 0:
                return None

            # Check active (chat_id, msg_id) conflict before mutating self._failed
            for t in self._bot_tasks:
                if (
                    t.get("status", "running") == "running"
                    and t.get("download_state") in ("pending", "fetching", "downloading")
                    and safe_int(t.get("chat_id")) == cid
                    and safe_int((t.get("extra_data") or {}).get("message_id")) == mid
                ):
                    logger.warning(
                        f"retry_failed skipped for {identifier}: same ({cid}, {mid}) already active"
                    )
                    return None

            target = self._failed.pop(match_idx)
            self._history_dirty = True

            new_tid = self._allocate_next_task_id_unlocked()
            display_id = str(target.get("task_id") or "")
            source_link = str(target.get("source_link") or "")
            from_user_id = target.get("from_user_id", "")
            file_name = str(target.get("file_name") or "")
            total_size = int(target.get("total_size") or 0)
            now = time.time()

            extra: Dict[str, Any] = {
                "message_id": mid,
                "task_id_display": display_id or str(new_tid),
                "bypass_dedupe": True,
            }
            if file_name:
                extra["filename"] = file_name
            if total_size > 0:
                extra["total_size"] = total_size
            reply_mid = safe_int(target.get("reply_message_id"))
            if reply_mid and reply_mid > 0:
                extra["reply_message_id"] = reply_mid
            reply_cid = target.get("reply_chat_id")
            if reply_cid not in (None, "", 0):
                parsed_rc = safe_int(reply_cid)
                extra["reply_chat_id"] = parsed_rc if parsed_rc is not None else reply_cid
            chat_title = self._chat_titles.get(str(cid), "")
            if chat_title:
                extra["chat_title"] = chat_title

            ckey = f"{cid}_{mid}"
            before_p = len(self._paused)
            self._paused.discard(ckey)
            self._paused.discard(str(new_tid))
            if display_id:
                self._paused.discard(display_id)
            paused_changed = len(self._paused) < before_p
            if paused_changed:
                self._paused_dirty = True

            entry: Dict[str, Any] = {
                "task_id": new_tid,
                "chat_id": cid,
                "url": source_link,
                "start_offset_id": 0,
                "end_offset_id": 0,
                "limit": 1,
                "download_filter": None,
                "from_user_id": from_user_id if from_user_id not in (None, "", 0) else "",
                "task_type": "direct",
                "extra_data": extra,
                "status": "running",
                "download_state": "pending",
                "last_message_id": 0,
                "created_at": now,
                "updated_at": now,
            }
            self._bot_tasks.append(entry)
            rec = self._bot_dict_to_record(entry)
            rec.error_message = ""
            rec.failed_at = None
            rec.retry_count += 1

        self._flush_history()
        self._flush_bot_tasks()
        self._flush_counter()
        if paused_changed:
            self._flush_paused()
        return rec

    def mark_skipped(
        self,
        task_id: Optional[Any],
        *,
        chat_id: int,
        msg_id: Optional[int] = None,
        display_id: str = "",
        file_name: str = "",
        save_path: str = "",
        total_size: int = 0,
        chat_title: str = "",
        source_link: str = "",
        from_user_id: Any = 0,
        skip_reason: str = "",
        dedupe_meta: Optional[Dict[str, Any]] = None,
        reply_message_id: int = 0,
        reply_chat_id: Any = 0,
    ) -> Optional[TaskRecord]:
        now = time.time()
        ckey = f"{chat_id}_{msg_id}" if msg_id is not None else ""
        fpath = save_path or file_name or ""
        meta = dict(dedupe_meta) if isinstance(dedupe_meta, dict) else {}
        reason = str(skip_reason or meta.get("reason") or "file_exists").strip()
        if "reason" not in meta or not meta["reason"]:
            meta["reason"] = reason
        force_dl = meta.get("force_downloadable")
        if force_dl is None:
            force_dl = reason in ("duplicate_file", "duplicate_version", "file_exists")
            meta["force_downloadable"] = bool(force_dl)

        bot_changed = False
        paused_changed = False
        counter_changed = False

        with self._lock:
            reply_mid = 0
            reply_cid: Any = 0
            file_uid = str((meta.get("current") or {}).get("file_unique_id") or "")
            is_batch_task = False
            resolved_title = chat_title or ""
            resolved_display = display_id or ""
            resolved_tid = safe_int(task_id)

            if task_id is not None and str(task_id) != "":
                tid_str = str(task_id)
                for t in self._bot_tasks:
                    if t.get("task_id") == task_id or str(t.get("task_id", "")) == tid_str:
                        if t.get("task_type") in ("batch_download", "forward"):
                            is_batch_task = True
                            break
                        ex = t.get("extra_data")
                        if isinstance(ex, dict):
                            rm = safe_int(ex.get("reply_message_id"))
                            if rm and rm > 0:
                                reply_mid = rm
                            rc = ex.get("reply_chat_id")
                            if rc not in (None, "", 0):
                                reply_cid = rc
                            if not resolved_display:
                                resolved_display = str(ex.get("task_id_display") or "")
                            if not resolved_title:
                                resolved_title = str(ex.get("source_chat_title") or ex.get("chat_title") or "")
                            if not file_uid and ex.get("file_unique_id"):
                                file_uid = str(ex["file_unique_id"])
                        break

            if not reply_mid and reply_message_id:
                rm = safe_int(reply_message_id)
                if rm and rm > 0:
                    reply_mid = rm
            if reply_cid in (None, "", 0) and reply_chat_id not in (None, "", 0):
                reply_cid = reply_chat_id

            if resolved_tid is None or is_batch_task:
                resolved_tid = self._allocate_next_task_id_unlocked()
                counter_changed = True
            if not resolved_display:
                resolved_display = str(display_id or resolved_tid)
            if not resolved_title:
                resolved_title = self._chat_titles.get(str(chat_id), str(chat_id))

            if ckey:
                self._skipped = [
                    s for s in self._skipped
                    if f"{s.get('chat_id', '')}_{s.get('msg_id', '')}" != ckey
                ]

            skipped_entry: Dict[str, Any] = {
                "task_id": resolved_display,
                "internal_task_id": str(resolved_tid),
                "db_id": resolved_tid,
                "chat_id": int(chat_id),
                "msg_id": int(msg_id) if msg_id is not None else 0,
                "chat_title": resolved_title,
                "file_name": fpath,
                "total_size": int(total_size or 0),
                "source_link": source_link or "",
                "from_user_id": str(from_user_id) if from_user_id not in (None, "", 0) else "",
                "skip_reason": reason,
                "skipped_at": now,
                "force_downloadable": bool(force_dl),
                "dedupe_meta": meta,
            }
            if file_uid:
                skipped_entry["file_unique_id"] = file_uid
            if reply_mid and reply_mid > 0:
                skipped_entry["reply_message_id"] = int(reply_mid)
            if reply_cid not in (None, "", 0):
                parsed_rc = safe_int(reply_cid)
                skipped_entry["reply_chat_id"] = parsed_rc if parsed_rc is not None else reply_cid

            self._skipped.append(skipped_entry)
            self._history_dirty = True

            # Remove matching single-message task from active bot_tasks (never remove batch/forward parent)
            if not is_batch_task and task_id is not None and str(task_id) != "":
                tid_str = str(task_id)
                before = len(self._bot_tasks)
                self._bot_tasks = [
                    t for t in self._bot_tasks
                    if not (
                        (t.get("task_id") == task_id or str(t.get("task_id", "")) == tid_str)
                        and t.get("task_type") not in ("batch_download", "forward")
                    )
                ]
                bot_changed = len(self._bot_tasks) < before

            before_p = len(self._paused)
            if ckey:
                self._paused.discard(ckey)
            if not is_batch_task:
                if resolved_display:
                    self._paused.discard(resolved_display)
                if task_id is not None and str(task_id) != "":
                    self._paused.discard(str(task_id))
            paused_changed = len(self._paused) < before_p
            if paused_changed:
                self._paused_dirty = True

            rec = self._skipped_dict_to_record(skipped_entry)

        self._flush_history()
        if bot_changed:
            self._flush_bot_tasks()
        if counter_changed:
            self._flush_counter()
        if paused_changed:
            self._flush_paused()
        return rec

    def list_skipped(
        self,
        offset: int = 0,
        limit: int = 100,
        search: str = "",
        reason: str = "",
    ) -> Tuple[List[TaskRecord], int]:
        offset = max(0, int(offset))
        q = (search or "").strip().lower()
        r_filter = (reason or "").strip().lower()
        with self._lock:
            records = [self._skipped_dict_to_record(item) for item in self._skipped]

        if r_filter:
            records = [r for r in records if (r.skip_reason or "").lower() == r_filter]

        if q:
            filtered: List[TaskRecord] = []
            for rec in records:
                bname = os.path.basename(rec.file_name or rec.save_path or "")
                dm = (rec.extra_data or {}).get("dedupe_meta") or {}
                matched = dm.get("matched") if isinstance(dm, dict) else {}
                matched_title = str((matched or {}).get("chat_title") or "")
                matched_file = str((matched or {}).get("file_name") or "")
                searchable = (
                    f"{rec.composite_key} {rec.display_id} {bname} {rec.chat_title} "
                    f"{rec.skip_reason} {matched_title} {matched_file}"
                ).lower()
                if q in searchable:
                    filtered.append(rec)
            records = filtered

        records.sort(key=lambda r: (r.skipped_at or r.updated_at or 0.0, r.id or 0), reverse=True)
        total = len(records)
        if limit and limit > 0:
            return records[offset: offset + limit], total
        return records[offset:], total

    def count_skipped(self, reason: str = "") -> int:
        r_filter = (reason or "").strip().lower()
        with self._lock:
            if not r_filter:
                return len(self._skipped)
            return sum(1 for s in self._skipped if str(s.get("skip_reason") or "").lower() == r_filter)

    def clear_skipped(self) -> int:
        """Clear ONLY skipped audit records; never touches completed/failed/active or dedupe index."""
        with self._lock:
            count = len(self._skipped)
            if count == 0:
                return 0
            self._skipped.clear()
            self._history_dirty = True
        self._flush_history()
        return count

    def force_download_skipped(self, identifier: str) -> Optional[TaskRecord]:
        """Atomically transition a force_downloadable skipped task back to pending with bypass_dedupe=True."""
        ident = str(identifier).strip()
        if not ident:
            return None
        parsed_ckey = parse_composite_key(ident)
        rec: Optional[TaskRecord] = None
        paused_changed = False

        with self._lock:
            match_idx: Optional[int] = None
            for idx, item in enumerate(self._skipped):
                item_tid = str(item.get("task_id", ""))
                item_internal = str(item.get("internal_task_id", "") or "")
                item_db_id = str(item.get("db_id", "") or "")
                item_ckey = f"{item.get('chat_id', '')}_{item.get('msg_id', '')}"
                matched = (
                    item_tid == ident
                    or (bool(item_internal) and item_internal == ident)
                    or (bool(item_db_id) and item_db_id == ident)
                    or item_ckey == ident
                )
                if not matched and parsed_ckey is not None:
                    if safe_int(item.get("chat_id")) == parsed_ckey[0] and safe_int(item.get("msg_id")) == parsed_ckey[1]:
                        matched = True
                if matched:
                    match_idx = idx
                    break

            if match_idx is None:
                return None

            item = self._skipped[match_idx]
            meta = item.get("dedupe_meta") if isinstance(item.get("dedupe_meta"), dict) else {}
            force_dl = item.get("force_downloadable")
            if force_dl is None:
                force_dl = meta.get("force_downloadable", True)
            if not bool(force_dl):
                return None

            cid = safe_int(item.get("chat_id"), 0) or 0
            mid = safe_int(item.get("msg_id"))
            if not cid or mid is None or mid <= 0:
                return None

            # Refuse if same (chat_id, msg_id) is already active
            for t in self._bot_tasks:
                if (
                    t.get("status", "running") == "running"
                    and t.get("download_state") in ("pending", "fetching", "downloading")
                    and safe_int(t.get("chat_id")) == cid
                    and safe_int((t.get("extra_data") or {}).get("message_id")) == mid
                ):
                    logger.warning(
                        f"force_download_skipped refused for {identifier}: ({cid}, {mid}) already active"
                    )
                    return None

            target = self._skipped.pop(match_idx)
            self._history_dirty = True

            new_tid = self._allocate_next_task_id_unlocked()
            display_id = str(target.get("task_id") or "") or str(new_tid)
            source_link = str(target.get("source_link") or "")
            from_user_id = target.get("from_user_id", "")
            file_name = str(target.get("file_name") or "")
            total_size = int(target.get("total_size") or 0)
            chat_title = str(target.get("chat_title") or self._chat_titles.get(str(cid), ""))
            now = time.time()

            extra: Dict[str, Any] = {
                "message_id": mid,
                "task_id_display": display_id,
                "bypass_dedupe": True,
                "force_download": True,
            }
            if target.get("file_unique_id"):
                extra["file_unique_id"] = str(target["file_unique_id"])
            if isinstance(target.get("dedupe_meta"), dict):
                dm_copy = dict(target["dedupe_meta"])
                dm_copy["forced"] = True
                extra["dedupe_meta"] = dm_copy
            if file_name:
                extra["filename"] = file_name
            if total_size > 0:
                extra["total_size"] = total_size
            if chat_title:
                extra["chat_title"] = chat_title
                extra["source_chat_title"] = chat_title
            reply_mid = safe_int(target.get("reply_message_id"))
            if reply_mid and reply_mid > 0:
                extra["reply_message_id"] = reply_mid
            reply_cid = target.get("reply_chat_id")
            if reply_cid not in (None, "", 0):
                parsed_rc = safe_int(reply_cid)
                extra["reply_chat_id"] = parsed_rc if parsed_rc is not None else reply_cid

            ckey = f"{cid}_{mid}"
            before_p = len(self._paused)
            self._paused.discard(ckey)
            self._paused.discard(str(new_tid))
            if display_id:
                self._paused.discard(display_id)
            paused_changed = len(self._paused) < before_p
            if paused_changed:
                self._paused_dirty = True

            entry: Dict[str, Any] = {
                "task_id": new_tid,
                "chat_id": cid,
                "url": source_link,
                "start_offset_id": 0,
                "end_offset_id": 0,
                "limit": 1,
                "download_filter": None,
                "from_user_id": from_user_id if from_user_id not in (None, "", 0) else "",
                "task_type": "direct",
                "extra_data": extra,
                "status": "running",
                "download_state": "pending",
                "last_message_id": 0,
                "created_at": now,
                "updated_at": now,
            }
            self._bot_tasks.append(entry)
            rec = self._bot_dict_to_record(entry)

        self._flush_history()
        self._flush_bot_tasks()
        self._flush_counter()
        if paused_changed:
            self._flush_paused()
        return rec

    def recover_interrupted_tasks(self) -> int:
        """S-02 + S-03 crash recovery:
        - Remove leftover 'config' tasks
        - Leave transient 'retry' placeholders untouched
        - Mark batch/forward (or legacy range 'download' without msg_id) as 'interrupted'
        - Reset single-message fetching/downloading tasks to 'pending'
        Returns count of single-message tasks reset to 'pending'.
        """
        single_reset = 0
        batch_interrupted = 0
        changed = False

        with self._lock:
            kept: List[Dict[str, Any]] = []
            for t in self._bot_tasks:
                if t.get("status") != "running":
                    kept.append(t)
                    continue
                tid = t.get("task_id")
                if tid is None:
                    kept.append(t)
                    continue
                ttype = t.get("task_type", "")
                extra = t.get("extra_data") or {}
                has_msg_id = bool(extra.get("message_id") or extra.get("source_message_id"))

                if ttype == "config":
                    changed = True
                    continue
                if ttype == "retry":
                    kept.append(t)
                    continue
                if ttype in ("batch_download", "forward") or (ttype == "download" and not has_msg_id):
                    if t.get("download_state") != "interrupted":
                        t["download_state"] = "interrupted"
                        t["updated_at"] = time.time()
                        changed = True
                    batch_interrupted += 1
                    kept.append(t)
                    continue
                if has_msg_id and t.get("download_state") != "pending":
                    t["download_state"] = "pending"
                    t["updated_at"] = time.time()
                    single_reset += 1
                    changed = True
                kept.append(t)
            self._bot_tasks = kept

        if changed:
            self._flush_bot_tasks()
        if single_reset or batch_interrupted:
            logger.info(
                f"FileStorageBackend startup recovery: single reset to pending={single_reset}, "
                f"batch marked interrupted={batch_interrupted}"
            )
        return single_reset

    # ------------------------------------------------------------------
    # Pause / Resume
    # ------------------------------------------------------------------

    def pause_task(self, identifier: str) -> bool:
        """Record pause marker for identifier.

        Note: Unlike PostgresStorageBackend (which only updates existing active rows),
        FileStorageBackend accepts composite keys even without a bot_tasks entry to
        support pausing in-memory batch/forward sub-messages and pre-task markers.
        """
        ident = str(identifier).strip()
        if not ident:
            return False
        with self._lock:
            self._paused.add(ident)
            self._paused_dirty = True
        self._flush_paused()
        return True

    def resume_task(self, identifier: str) -> bool:
        ident = str(identifier).strip()
        if not ident:
            return False
        parsed_ckey = parse_composite_key(ident)
        removed = False
        with self._lock:
            keys_to_discard: Set[str] = {ident}
            # Resolve task_id / display_id / composite_key aliases so resuming from
            # Pending tab (by internal task_id) clears pause markers saved under chat_msg (M10).
            for t in self._bot_tasks:
                extra = t.get("extra_data") or {}
                tid_str = str(t.get("task_id", ""))
                disp = str(extra.get("task_id_display", ""))
                mid = extra.get("message_id")
                ckey = f"{t.get('chat_id')}_{mid}" if mid is not None else ""
                matched = ident in (tid_str, disp, ckey)
                if not matched and parsed_ckey is not None and mid is not None:
                    if safe_int(t.get("chat_id")) == parsed_ckey[0] and safe_int(mid) == parsed_ckey[1]:
                        matched = True
                if matched:
                    if tid_str:
                        keys_to_discard.add(tid_str)
                    if disp:
                        keys_to_discard.add(disp)
                    if ckey:
                        keys_to_discard.add(ckey)
            before = len(self._paused)
            self._paused.difference_update(keys_to_discard)
            removed = len(self._paused) < before
            if removed:
                self._paused_dirty = True
        if removed:
            self._flush_paused()
        return removed

    def is_paused(self, identifier: str) -> bool:
        ident = str(identifier).strip()
        if not ident:
            return False
        parsed_ckey = parse_composite_key(ident)
        with self._lock:
            if ident in self._paused:
                return True
            for t in self._bot_tasks:
                extra = t.get("extra_data") or {}
                tid_str = str(t.get("task_id", ""))
                disp = str(extra.get("task_id_display", ""))
                mid = extra.get("message_id")
                ckey = f"{t.get('chat_id')}_{mid}" if mid is not None else ""
                matched = ident in (tid_str, disp, ckey)
                if not matched and parsed_ckey is not None and mid is not None:
                    if safe_int(t.get("chat_id")) == parsed_ckey[0] and safe_int(mid) == parsed_ckey[1]:
                        matched = True
                if matched:
                    if (
                        (tid_str and tid_str in self._paused)
                        or (disp and disp in self._paused)
                        or (ckey and ckey in self._paused)
                    ):
                        return True
            return False

    def list_paused_identifiers(self) -> Set[str]:
        with self._lock:
            return set(self._paused)

    # ------------------------------------------------------------------
    # Queries & Pagination
    # ------------------------------------------------------------------

    def list_pending(self, offset: int = 0, limit: int = 100) -> Tuple[List[TaskRecord], int]:
        offset = max(0, int(offset))
        with self._lock:
            rows = [
                self._bot_dict_to_record(t)
                for t in self._bot_tasks
                if t.get("status") == "running" and t.get("download_state", "pending") == "pending"
            ]
        rows.sort(key=lambda r: (r.created_at or 0.0, r.id or 0))
        total = len(rows)
        if limit and limit > 0:
            return rows[offset: offset + limit], total
        return rows[offset:], total

    def list_running(self) -> List[TaskRecord]:
        with self._lock:
            return [
                self._bot_dict_to_record(t)
                for t in self._bot_tasks
                if t.get("status") == "running"
            ]

    def list_active(self) -> List[TaskRecord]:
        with self._lock:
            rows = [
                self._bot_dict_to_record(t)
                for t in self._bot_tasks
                if t.get("status") == "running"
                and t.get("download_state") in ("fetching", "downloading")
            ]
        rows.sort(key=lambda r: (r.updated_at or r.created_at or 0.0), reverse=True)
        return rows

    def list_completed(
        self,
        offset: int = 0,
        limit: int = 100,
        search: str = "",
    ) -> Tuple[List[TaskRecord], int]:
        offset = max(0, int(offset))
        q = (search or "").strip().lower()
        with self._lock:
            records = [self._completed_dict_to_record(v) for v in self._completed.values()]

        if q:
            filtered: List[TaskRecord] = []
            for rec in records:
                bname = os.path.basename(rec.file_name or rec.save_path or "")
                searchable = f"{rec.composite_key} {rec.display_id} {bname} {rec.chat_title}".lower()
                if q in searchable:
                    filtered.append(rec)
            records = filtered

        records.sort(
            key=lambda r: (r.completed_at or r.started_at or r.created_at or 0.0, r.id or 0),
            reverse=True,
        )
        total = len(records)
        if limit and limit > 0:
            return records[offset: offset + limit], total
        return records[offset:], total

    def count_completed(self) -> int:
        with self._lock:
            return len(self._completed)

    def clear_completed(self) -> int:
        with self._lock:
            count = len(self._completed)
            if count == 0:
                return 0
            self._completed.clear()
            self._history_dirty = True
        self._flush_history()
        return count

    def list_failed(self, offset: int = 0, limit: int = 200) -> Tuple[List[TaskRecord], int]:
        offset = max(0, int(offset))
        with self._lock:
            records = [self._failed_dict_to_record(item) for item in self._failed]
        records.sort(key=lambda r: (r.failed_at or 0.0), reverse=True)
        total = len(records)
        if limit and limit > 0:
            return records[offset: offset + limit], total
        return records[offset:], total

    def find_task(
        self,
        identifier: str,
        *,
        allowed_statuses: Optional[Sequence[str]] = None,
    ) -> Optional[TaskRecord]:
        ident = str(identifier).strip()
        if not ident:
            return None
        parsed_ckey = parse_composite_key(ident)
        allowed = set(allowed_statuses) if allowed_statuses is not None else None

        with self._lock:
            # 1. Check active/pending bot tasks
            for t in self._bot_tasks:
                t_state = str(t.get("download_state") or "pending")
                if allowed is not None and t_state not in allowed:
                    continue
                extra = t.get("extra_data") or {}
                tid_str = str(t.get("task_id", ""))
                disp = str(extra.get("task_id_display", ""))
                ckey = f"{t.get('chat_id')}_{extra.get('message_id')}" if extra.get("message_id") is not None else ""
                if ident in (tid_str, disp, ckey):
                    return self._bot_dict_to_record(t)
                if parsed_ckey is not None:
                    if safe_int(t.get("chat_id")) == parsed_ckey[0] and safe_int(extra.get("message_id")) == parsed_ckey[1]:
                        return self._bot_dict_to_record(t)

            # 2. Check completed
            if allowed is None or "completed" in allowed:
                if parsed_ckey is not None:
                    comp = self._completed.get((str(parsed_ckey[0]), str(parsed_ckey[1])))
                    if comp is not None:
                        return self._completed_dict_to_record(comp)
                for (cid, mid), comp in self._completed.items():
                    if (
                        f"{cid}_{mid}" == ident
                        or str(comp.get("task_id", "")) == ident
                        or str(comp.get("task_id_display", "")) == ident
                    ):
                        return self._completed_dict_to_record(comp)

            # 3. Check failed
            if allowed is None or "failed" in allowed:
                for f in self._failed:
                    f_ckey = f"{f.get('chat_id', '')}_{f.get('msg_id', '')}"
                    f_internal = str(f.get("internal_task_id", "") or "")
                    if (
                        str(f.get("task_id", "")) == ident
                        or (bool(f_internal) and f_internal == ident)
                        or f_ckey == ident
                    ):
                        return self._failed_dict_to_record(f)
                    if parsed_ckey is not None:
                        if safe_int(f.get("chat_id")) == parsed_ckey[0] and safe_int(f.get("msg_id")) == parsed_ckey[1]:
                            return self._failed_dict_to_record(f)

            # 4. Check skipped
            if allowed is None or "skipped" in allowed:
                for s in self._skipped:
                    s_ckey = f"{s.get('chat_id', '')}_{s.get('msg_id', '')}"
                    s_internal = str(s.get("internal_task_id", "") or "")
                    s_db_id = str(s.get("db_id", "") or "")
                    if (
                        str(s.get("task_id", "")) == ident
                        or (bool(s_internal) and s_internal == ident)
                        or (bool(s_db_id) and s_db_id == ident)
                        or s_ckey == ident
                    ):
                        return self._skipped_dict_to_record(s)
                    if parsed_ckey is not None:
                        if safe_int(s.get("chat_id")) == parsed_ckey[0] and safe_int(s.get("msg_id")) == parsed_ckey[1]:
                            return self._skipped_dict_to_record(s)
        return None

    # ------------------------------------------------------------------
    # Deletes (Single & Batch)
    # ------------------------------------------------------------------

    def remove_bot_task(self, task_id: Any) -> bool:
        tid_str = str(task_id)
        removed = False
        with self._lock:
            before = len(self._bot_tasks)
            self._bot_tasks = [
                t for t in self._bot_tasks
                if t.get("task_id") != task_id and str(t.get("task_id", "")) != tid_str
            ]
            removed = len(self._bot_tasks) < before
        if removed:
            self._flush_bot_tasks()
        return removed

    def batch_remove_bot_tasks(self, task_ids: List[Any]) -> int:
        if not task_ids:
            return 0
        tid_str_set = {str(tid) for tid in task_ids}
        with self._lock:
            before = len(self._bot_tasks)
            self._bot_tasks = [
                t for t in self._bot_tasks
                if str(t.get("task_id", "")) not in tid_str_set
            ]
            removed = before - len(self._bot_tasks)
        if removed > 0:
            self._flush_bot_tasks()
        return removed

    def delete_completed_by_chat_msg(self, chat_id: Any, msg_id: Any) -> bool:
        key = (_norm_str(chat_id), _norm_str(msg_id))
        removed = False
        with self._lock:
            if key in self._completed:
                del self._completed[key]
                removed = True
                self._history_dirty = True
        if removed:
            self._flush_history()
        return removed

    def remove_failed(self, identifier: str) -> bool:
        ident = str(identifier).strip()
        parsed_ckey = parse_composite_key(ident)
        removed = False
        with self._lock:
            before = len(self._failed)
            kept: List[Dict[str, Any]] = []
            for f in self._failed:
                f_ckey = f"{f.get('chat_id', '')}_{f.get('msg_id', '')}"
                matched = str(f.get("task_id", "")) == ident or f_ckey == ident
                if not matched and parsed_ckey is not None:
                    if safe_int(f.get("chat_id")) == parsed_ckey[0] and safe_int(f.get("msg_id")) == parsed_ckey[1]:
                        matched = True
                if not matched:
                    kept.append(f)
            self._failed = kept
            removed = len(self._failed) < before
            if removed:
                self._history_dirty = True
        if removed:
            self._flush_history()
        return removed

    def batch_delete_failed(self, identifiers: List[str]) -> int:
        if not identifiers:
            return 0
        id_set = {str(x).strip() for x in identifiers}
        with self._lock:
            before = len(self._failed)
            self._failed = [
                f for f in self._failed
                if str(f.get("task_id", "")) not in id_set
                and f"{f.get('chat_id', '')}_{f.get('msg_id', '')}" not in id_set
            ]
            removed = before - len(self._failed)
            if removed > 0:
                self._history_dirty = True
        if removed > 0:
            self._flush_history()
        return removed

    def delete_task(
        self,
        identifier: str,
        *,
        allowed_statuses: Optional[Sequence[str]] = None,
    ) -> Optional[TaskRecord]:
        deleted = self.batch_delete([identifier], allowed_statuses=allowed_statuses)
        return deleted[0] if deleted else None

    def batch_delete(
        self,
        identifiers: List[str],
        *,
        allowed_statuses: Optional[Sequence[str]] = None,
    ) -> List[TaskRecord]:
        if not identifiers:
            return []
        id_set = {str(x).strip() for x in identifiers if x is not None and str(x).strip()}
        if not id_set:
            return []
        ckey_set = {pk for ident in id_set if (pk := parse_composite_key(ident)) is not None}
        allowed = set(allowed_statuses) if allowed_statuses is not None else None

        deleted: List[TaskRecord] = []
        bot_changed = False
        history_changed = False
        paused_changed = False

        with self._lock:
            # 1. Remove from bot_tasks (filtered by allowed_statuses if specified, S4)
            kept_bot: List[Dict[str, Any]] = []
            for t in self._bot_tasks:
                t_state = str(t.get("download_state") or "pending")
                if allowed is not None and t_state not in allowed:
                    kept_bot.append(t)
                    continue
                extra = t.get("extra_data") or {}
                tid_str = str(t.get("task_id", ""))
                disp = str(extra.get("task_id_display", ""))
                mid = extra.get("message_id")
                ckey = f"{t.get('chat_id')}_{mid}" if mid is not None else ""
                matched = tid_str in id_set or (disp and disp in id_set) or (ckey and ckey in id_set)
                if not matched and ckey_set and mid is not None:
                    if (safe_int(t.get("chat_id")), safe_int(mid)) in ckey_set:
                        matched = True
                if matched:
                    deleted.append(self._bot_dict_to_record(t))
                    bot_changed = True
                else:
                    kept_bot.append(t)
            self._bot_tasks = kept_bot

            # 2. Remove from completed
            if allowed is None or "completed" in allowed:
                for key, comp in list(self._completed.items()):
                    cid, mid = key
                    ckey = f"{cid}_{mid}"
                    matched = (
                        ckey in id_set
                        or str(comp.get("task_id", "")) in id_set
                        or (comp.get("task_id_display") and str(comp.get("task_id_display")) in id_set)
                    )
                    if not matched and ckey_set:
                        if (safe_int(cid), safe_int(mid)) in ckey_set:
                            matched = True
                    if matched:
                        deleted.append(self._completed_dict_to_record(comp))
                        del self._completed[key]
                        history_changed = True

            # 3. Remove from failed
            if allowed is None or "failed" in allowed:
                kept_failed: List[Dict[str, Any]] = []
                for f in self._failed:
                    f_ckey = f"{f.get('chat_id', '')}_{f.get('msg_id', '')}"
                    matched = str(f.get("task_id", "")) in id_set or f_ckey in id_set
                    if not matched and ckey_set:
                        if (safe_int(f.get("chat_id")), safe_int(f.get("msg_id"))) in ckey_set:
                            matched = True
                    if matched:
                        deleted.append(self._failed_dict_to_record(f))
                        history_changed = True
                    else:
                        kept_failed.append(f)
                self._failed = kept_failed

            # 3b. Remove from skipped
            if allowed is None or "skipped" in allowed:
                kept_skipped: List[Dict[str, Any]] = []
                for s in self._skipped:
                    s_ckey = f"{s.get('chat_id', '')}_{s.get('msg_id', '')}"
                    s_internal = str(s.get("internal_task_id", "") or "")
                    s_db_id = str(s.get("db_id", "") or "")
                    matched = (
                        str(s.get("task_id", "")) in id_set
                        or (bool(s_internal) and s_internal in id_set)
                        or (bool(s_db_id) and s_db_id in id_set)
                        or s_ckey in id_set
                    )
                    if not matched and ckey_set:
                        if (safe_int(s.get("chat_id")), safe_int(s.get("msg_id"))) in ckey_set:
                            matched = True
                    if matched:
                        deleted.append(self._skipped_dict_to_record(s))
                        history_changed = True
                    else:
                        kept_skipped.append(s)
                self._skipped = kept_skipped

            # 4. Clean matching pause markers ONLY when active/pending tasks were deleted (or unrestricted)
            if allowed is None or bool(allowed & {"pending", "fetching", "downloading", "interrupted"}):
                before_p = len(self._paused)
                if allowed is None:
                    self._paused.difference_update(id_set)
                for rec in deleted:
                    if rec.composite_key:
                        self._paused.discard(rec.composite_key)
                    if rec.effective_task_id is not None:
                        self._paused.discard(str(rec.effective_task_id))
                    if rec.display_id:
                        self._paused.discard(rec.display_id)
                paused_changed = len(self._paused) < before_p
            if history_changed:
                self._history_dirty = True
            if paused_changed:
                self._paused_dirty = True

        if bot_changed:
            self._flush_bot_tasks()
        if history_changed:
            self._flush_history()
        if paused_changed:
            self._flush_paused()
        return deleted

    # ------------------------------------------------------------------
    # Chat Title Cache
    # ------------------------------------------------------------------

    def set_chat_title(self, chat_id: Any, title: str) -> None:
        cid = str(chat_id)
        if not cid or not title:
            return
        changed = False
        with self._lock:
            if self._chat_titles.get(cid) != title:
                self._chat_titles[cid] = title
                changed = True
                self._history_dirty = True
        if changed:
            self._flush_history()

    def get_chat_title(self, chat_id: Any) -> str:
        cid = str(chat_id)
        with self._lock:
            return self._chat_titles.get(cid, cid)

    def get_all_chat_titles(self) -> Dict[str, str]:
        with self._lock:
            return dict(self._chat_titles)
