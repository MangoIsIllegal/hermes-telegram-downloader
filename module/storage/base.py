"""Storage abstraction layer: unified DTO, Protocol interface, and helpers.

Zero third-party imports required at import time (pure stdlib + optional loguru).
"""

from __future__ import annotations

import logging
import re
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Protocol, Sequence, Set, Tuple, runtime_checkable
from urllib.parse import urlsplit, urlunsplit

try:
    from loguru import logger as _storage_logger
except ImportError:  # pragma: no cover - pure stdlib fallback for minimal test envs
    _storage_logger = logging.getLogger("module.storage")  # type: ignore[assignment]

logger = _storage_logger


class StorageError(Exception):
    """Base error raised by storage backends."""


class StorageStartupError(StorageError):
    """Raised when storage initialization fails under fail_fast policy."""


def parse_seq_from_display(display_id: str) -> int:
    """Extract the numeric sequence suffix from 'MMDD-N'. Returns 0 if unparseable."""
    if not display_id:
        return 0
    m = re.search(r"-(\d+)$", str(display_id))
    return int(m.group(1)) if m else 0


def safe_int(val: Any, default: Optional[int] = None) -> Optional[int]:
    """Convert value to int safely without raising."""
    if val is None or val == "":
        return default
    if isinstance(val, bool):
        return default
    if isinstance(val, int):
        return val
    try:
        s = str(val).strip()
        if not s:
            return default
        return int(s)
    except (ValueError, TypeError):
        return default


def parse_composite_key(identifier: str) -> Optional[Tuple[int, int]]:
    """Parse '<chat_id>_<msg_id>' (handling negative chat_ids like '-100123_456')."""
    if not identifier or "_" not in str(identifier):
        return None
    raw_cid, raw_mid = str(identifier).strip().rsplit("_", 1)
    cid = safe_int(raw_cid)
    mid = safe_int(raw_mid)
    if cid is None or mid is None:
        return None
    return cid, mid


def mask_dsn(dsn: str) -> str:
    """Mask password in a PostgreSQL URI or libpq conninfo string for safe logging."""
    if not dsn:
        return ""
    text = str(dsn)
    # URI style (scheme + userinfo password + host/port/dbname)
    if "://" in text:
        try:
            parts = urlsplit(text)
            if parts.password is not None:
                user = parts.username or ""
                host = parts.hostname or ""
                port = f":{parts.port}" if parts.port else ""
                netloc = f"{user}:***@{host}{port}" if user else f"***@{host}{port}"
                return urlunsplit((parts.scheme, netloc, parts.path, parts.query, parts.fragment))
        except Exception:
            pass
    # Key-value libpq style: password=xxx or password='xxx'
    text = re.sub(r"(password\s*=\s*)('[^']*'|\"[^\"]*\"|\S+)", r"\1***", text, flags=re.IGNORECASE)
    return text


def mask_pg_config(cfg: Dict[str, Any]) -> str:
    """Build a password-free summary string for PostgreSQL config logging."""
    if cfg.get("dsn"):
        return mask_dsn(str(cfg["dsn"]))
    host = cfg.get("host", "127.0.0.1")
    port = cfg.get("port", 5432)
    dbname = cfg.get("dbname", "tgdown")
    user = cfg.get("user", "tgdown")
    sslmode = cfg.get("sslmode", "prefer")
    return f"postgresql://{user}:***@{host}:{port}/{dbname}?sslmode={sslmode}"  # check-secrets: allow


@dataclass
class TaskRecord:
    """Unified task/history record shared across FileStorageBackend and PostgresStorageBackend."""

    id: Optional[int] = None
    task_id: Any = None  # int (preferred) or legacy string id (e.g. 'retry_...' in file mode)
    display_id: str = ""
    task_type: str = "direct"
    status: str = "pending"  # pending|fetching|downloading|completed|failed|cancelled|interrupted
    is_paused: bool = False

    chat_id: int = 0
    message_id: Optional[int] = None
    source_chat_id: Optional[int] = None
    source_message_id: Optional[int] = None
    chat_title: str = ""
    url: str = ""
    source_link: str = ""
    from_user_id: Optional[int] = None

    start_offset_id: int = 0
    end_offset_id: int = 0
    last_message_id: int = 0
    msg_limit: int = 0
    download_filter: str = ""

    file_name: str = ""
    save_path: str = ""
    total_size: int = 0
    error_message: str = ""
    retry_count: int = 0
    skip_reason: str = ""

    extra_data: Dict[str, Any] = field(default_factory=dict)
    legacy_key: Optional[str] = None

    created_at: float = field(default_factory=time.time)
    started_at: Optional[float] = None
    completed_at: Optional[float] = None
    failed_at: Optional[float] = None
    paused_at: Optional[float] = None
    skipped_at: Optional[float] = None
    updated_at: float = field(default_factory=time.time)

    def __post_init__(self) -> None:
        if self.task_id is None and self.id is not None:
            self.task_id = self.id
        elif self.id is None and isinstance(self.task_id, int) and not isinstance(self.task_id, bool):
            self.id = self.task_id
        if self.extra_data is None:
            self.extra_data = {}

    @property
    def composite_key(self) -> str:
        """Canonical '<chat_id>_<message_id>' key when message_id is present."""
        if self.message_id is not None:
            return f"{self.chat_id}_{self.message_id}"
        return ""

    @property
    def effective_task_id(self) -> Any:
        """Return int id if set, otherwise task_id."""
        return self.id if self.id is not None else self.task_id

    def to_legacy_bot_task_dict(self) -> Dict[str, Any]:
        """Serialize to the exact bot_tasks.json dict shape expected by legacy callers."""
        extra = dict(self.extra_data or {})
        if self.display_id and "task_id_display" not in extra:
            extra["task_id_display"] = self.display_id
        if self.message_id is not None and "message_id" not in extra:
            extra["message_id"] = self.message_id
        if self.source_chat_id and "source_chat_id" not in extra:
            extra["source_chat_id"] = self.source_chat_id
        if self.source_message_id and "source_message_id" not in extra:
            extra["source_message_id"] = self.source_message_id
        if self.chat_title:
            if "chat_title" not in extra and "source_chat_title" not in extra:
                extra["chat_title"] = self.chat_title
        if self.file_name and "filename" not in extra:
            extra["filename"] = self.file_name
        if self.total_size and "total_size" not in extra:
            extra["total_size"] = self.total_size

        tid = self.effective_task_id
        out: Dict[str, Any] = {
            "task_id": tid,
            "chat_id": self.chat_id,
            "url": self.url or "",
            "start_offset_id": self.start_offset_id,
            "end_offset_id": self.end_offset_id,
            "limit": self.msg_limit,
            "download_filter": self.download_filter if self.download_filter != "" else None,
            "from_user_id": self.from_user_id if self.from_user_id is not None else "",
            "task_type": self.task_type,
            "extra_data": extra,
            "status": "running",
            "download_state": self.status,
            "is_paused": bool(self.is_paused),
            "last_message_id": self.last_message_id,
            "created_at": self.created_at or time.time(),
        }
        if self.updated_at:
            out["updated_at"] = self.updated_at
        return out

    def to_legacy_completed_dict(self) -> Dict[str, Any]:
        """Serialize to download_history.json['completed'] item shape."""
        return {
            "task_id": str(self.effective_task_id if self.effective_task_id is not None else ""),
            "chat_id": str(self.chat_id),
            "msg_id": str(self.message_id if self.message_id is not None else ""),
            "file_name": self.save_path or self.file_name or "",
            "total_size": int(self.total_size or 0),
            "chat_title": self.chat_title or str(self.chat_id),
            "start_time": float(self.started_at or self.created_at or 0),
            "end_time": float(self.completed_at or self.started_at or 0),
            "task_id_display": self.display_id or "",
        }

    def to_legacy_failed_dict(self) -> Dict[str, Any]:
        """Serialize to download_history.json['failed'] item shape."""
        out: Dict[str, Any] = {
            "chat_id": self.chat_id,
            "msg_id": self.message_id if self.message_id is not None else 0,
            "task_id": str(self.display_id or self.effective_task_id or ""),
            "db_id": self.id,
            "file_name": self.save_path or self.file_name or "",
            "error_message": self.error_message or "Unknown error",
            "total_size": int(self.total_size or 0),
            "source_link": self.source_link or "",
            "from_user_id": str(self.from_user_id) if self.from_user_id not in (None, "", 0) else "",
            "timestamp": float(self.failed_at or self.updated_at or self.created_at or 0),
        }
        extra = self.extra_data if isinstance(self.extra_data, dict) else {}
        reply_mid = safe_int(extra.get("reply_message_id"))
        if reply_mid and reply_mid > 0:
            out["reply_message_id"] = reply_mid
        reply_cid = extra.get("reply_chat_id")
        if reply_cid not in (None, "", 0):
            parsed_rc = safe_int(reply_cid)
            out["reply_chat_id"] = parsed_rc if parsed_rc is not None else reply_cid
        if isinstance(extra.get("dedupe_meta"), dict):
            out["dedupe_meta"] = dict(extra["dedupe_meta"])
        return out

    def to_legacy_skipped_dict(self) -> Dict[str, Any]:
        """Serialize to download_history.json['skipped'] item shape."""
        extra = self.extra_data if isinstance(self.extra_data, dict) else {}
        dedupe_meta = extra.get("dedupe_meta") if isinstance(extra.get("dedupe_meta"), dict) else {}
        reason = str(self.skip_reason or dedupe_meta.get("reason") or "")
        force_dl = dedupe_meta.get("force_downloadable")
        if force_dl is None:
            force_dl = reason in ("duplicate_file", "duplicate_version", "file_exists")
        out: Dict[str, Any] = {
            "task_id": str(self.display_id or self.effective_task_id or ""),
            "internal_task_id": str(self.effective_task_id) if self.effective_task_id is not None else "",
            "db_id": self.id,
            "chat_id": self.chat_id,
            "msg_id": self.message_id if self.message_id is not None else 0,
            "chat_title": self.chat_title or str(self.chat_id),
            "file_name": self.save_path or self.file_name or "",
            "total_size": int(self.total_size or 0),
            "source_link": self.source_link or "",
            "from_user_id": str(self.from_user_id) if self.from_user_id not in (None, "", 0) else "",
            "skip_reason": reason,
            "skipped_at": float(self.skipped_at or self.updated_at or self.created_at or 0),
            "force_downloadable": bool(force_dl),
            "dedupe_meta": dict(dedupe_meta),
        }
        if extra.get("file_unique_id"):
            out["file_unique_id"] = str(extra["file_unique_id"])
        reply_mid = safe_int(extra.get("reply_message_id"))
        if reply_mid and reply_mid > 0:
            out["reply_message_id"] = reply_mid
        reply_cid = extra.get("reply_chat_id")
        if reply_cid not in (None, "", 0):
            parsed_rc = safe_int(reply_cid)
            out["reply_chat_id"] = parsed_rc if parsed_rc is not None else reply_cid
        return out


@runtime_checkable
class StorageBackend(Protocol):
    """Unified storage contract implemented by FileStorageBackend and PostgresStorageBackend."""

    backend_name: str

    # --- Lifecycle & Health ---
    def initialize(self) -> None: ...
    def close(self) -> None: ...
    def healthcheck(self) -> Dict[str, Any]: ...

    # --- Display ID Counter & Internal Task ID Sequence ---
    def next_task_id(self) -> int: ...
    def next_display_id(self, date_str: Optional[str] = None) -> str: ...
    def sync_min_seq(self, date_str: str, seq: int) -> None: ...
    def get_max_task_id(self) -> int: ...

    # --- Task Writes & State Machine ---
    def create_task(
        self,
        task: TaskRecord,
        *,
        replace_task_id: Optional[Any] = None,
    ) -> Optional[TaskRecord]: ...

    def claim_next_pending(
        self,
        exclude_task_ids: Optional[Set[Any]] = None,
    ) -> Optional[TaskRecord]: ...

    def mark_downloading(
        self,
        task_id: Any,
        file_name: str = "",
        total_size: int = 0,
    ) -> None: ...

    def update_download_state(self, task_id: Any, state: str) -> None: ...
    def update_scan_cursor(self, task_id: Any, last_message_id: int) -> None: ...
    def update_extra_data(self, task_id: Any, updates: Dict[str, Any]) -> None: ...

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
    ) -> None: ...

    def complete_bot_task(self, task_id: Any) -> None: ...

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
    ) -> None: ...

    def retry_failed(self, identifier: str) -> Optional[TaskRecord]: ...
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
    ) -> Optional[TaskRecord]: ...
    def list_skipped(
        self,
        offset: int = 0,
        limit: int = 100,
        search: str = "",
        reason: str = "",
    ) -> Tuple[List[TaskRecord], int]: ...
    def count_skipped(self, reason: str = "") -> int: ...
    def clear_skipped(self) -> int: ...
    def force_download_skipped(self, identifier: str) -> Optional[TaskRecord]: ...
    def recover_interrupted_tasks(self) -> int: ...

    # --- Pause / Resume (Persistent) ---
    def pause_task(self, identifier: str) -> bool: ...
    def resume_task(self, identifier: str) -> bool: ...
    def is_paused(self, identifier: str) -> bool: ...
    def list_paused_identifiers(self) -> Set[str]: ...

    # --- Queries & Pagination ---
    def list_pending(self, offset: int = 0, limit: int = 100) -> Tuple[List[TaskRecord], int]: ...
    def list_running(self) -> List[TaskRecord]: ...
    def list_active(self) -> List[TaskRecord]: ...
    def list_completed(
        self,
        offset: int = 0,
        limit: int = 100,
        search: str = "",
    ) -> Tuple[List[TaskRecord], int]: ...
    def count_completed(self) -> int: ...
    def clear_completed(self) -> int: ...
    def list_failed(self, offset: int = 0, limit: int = 200) -> Tuple[List[TaskRecord], int]: ...
    def find_task(
        self,
        identifier: str,
        *,
        allowed_statuses: Optional[Sequence[str]] = None,
    ) -> Optional[TaskRecord]: ...

    # --- Deletes (Single & Batch) ---
    def delete_task(
        self,
        identifier: str,
        *,
        allowed_statuses: Optional[Sequence[str]] = None,
    ) -> Optional[TaskRecord]: ...
    def remove_bot_task(self, task_id: Any) -> bool: ...
    def delete_completed_by_chat_msg(self, chat_id: Any, msg_id: Any) -> bool: ...
    def remove_failed(self, identifier: str) -> bool: ...
    def batch_delete(
        self,
        identifiers: List[str],
        *,
        allowed_statuses: Optional[Sequence[str]] = None,
    ) -> List[TaskRecord]: ...
    def batch_delete_failed(self, identifiers: List[str]) -> int: ...
    def batch_remove_bot_tasks(self, task_ids: List[Any]) -> int: ...

    # --- Chat Title Cache ---
    def set_chat_title(self, chat_id: Any, title: str) -> None: ...
    def get_chat_title(self, chat_id: Any) -> str: ...
    def get_all_chat_titles(self) -> Dict[str, str]: ...
