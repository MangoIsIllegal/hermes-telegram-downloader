"""Dedupe index stores: Protocol, InMemoryDedupeStore, JsonDedupeStore, PostgresDedupeStore.

Strictly PG-only for database storage:
- Production uses PostgresDedupeStore (reusing PostgresStorageBackend's psycopg3 pool when available).
- When PostgreSQL is unavailable (or storage.backend=file), falls back to JsonDedupeStore
  with atomic temp-file + fsync + os.replace writes (NEVER SQLite).
- Zero new file hashing: partial_hash_key is queryable (for future Cron backfill) but left empty on writes.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
import os
import tempfile
import threading
import time
from typing import Any, Dict, List, Optional, Protocol, runtime_checkable

from module.dedupe.models import MediaCandidate, MediaIndexRecord, UpgradeCandidateRecord

try:
    from loguru import logger as _dedupe_logger
except ImportError:  # pragma: no cover
    _dedupe_logger = logging.getLogger("module.dedupe")  # type: ignore[assignment]

logger = _dedupe_logger


def _dt_to_ts(val: Any) -> float:
    if val is None:
        return 0.0
    if isinstance(val, (int, float)):
        return float(val)
    if isinstance(val, dt.datetime):
        return val.timestamp()
    return 0.0


@runtime_checkable
class DedupeStore(Protocol):
    """Unified contract for dedupe index persistence."""

    backend_name: str

    def initialize(self) -> None: ...
    def close(self) -> None: ...
    def find_by_file_unique_id(self, file_unique_id: str, *, timeout_ms: int = 100) -> Optional[MediaIndexRecord]: ...
    def find_by_partial_hash(self, partial_hash_key: str, *, timeout_ms: int = 100) -> Optional[MediaIndexRecord]: ...
    def find_candidates(self, candidate: MediaCandidate, *, limit: int = 20, timeout_ms: int = 100) -> List[MediaIndexRecord]: ...
    def upsert_media(self, record: MediaIndexRecord) -> Optional[MediaIndexRecord]: ...
    def is_excluded(self, *, file_unique_id: str = "", chat_id: int = 0, message_id: Optional[int] = None, timeout_ms: int = 100) -> bool: ...
    def add_exclusion(
        self,
        *,
        file_unique_id: str = "",
        chat_id: int = 0,
        message_id: Optional[int] = None,
        reason: str = "force_download",
        created_by: str = "",
        task_id: Optional[int] = None,
    ) -> bool: ...
    def add_upgrade_candidate(self, cand: UpgradeCandidateRecord) -> Optional[UpgradeCandidateRecord]: ...
    def list_upgrade_candidates(self, *, status: str = "pending", limit: int = 100) -> List[UpgradeCandidateRecord]: ...
    def count_media(self) -> int: ...


class InMemoryDedupeStore:
    """Thread-safe in-memory dedupe store for unit & contract tests."""

    backend_name: str = "memory"

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._next_media_id = 1
        self._next_excl_id = 1
        self._next_upg_id = 1
        self._media: List[MediaIndexRecord] = []
        self._exclusions: List[Dict[str, Any]] = []
        self._upgrades: List[UpgradeCandidateRecord] = []

    def initialize(self) -> None:
        return None

    def close(self) -> None:
        return None

    def find_by_file_unique_id(self, file_unique_id: str, *, timeout_ms: int = 100) -> Optional[MediaIndexRecord]:
        uid = str(file_unique_id or "").strip()
        if not uid:
            return None
        with self._lock:
            for rec in reversed(self._media):
                if rec.status == "active" and rec.file_unique_id == uid:
                    return MediaIndexRecord.from_storage_dict(rec.to_storage_dict())
        return None

    def find_by_partial_hash(self, partial_hash_key: str, *, timeout_ms: int = 100) -> Optional[MediaIndexRecord]:
        pkey = str(partial_hash_key or "").strip()
        if not pkey:
            return None
        with self._lock:
            for rec in reversed(self._media):
                if rec.status == "active" and rec.partial_hash_key == pkey:
                    return MediaIndexRecord.from_storage_dict(rec.to_storage_dict())
        return None

    def find_candidates(self, candidate: MediaCandidate, *, limit: int = 20, timeout_ms: int = 100) -> List[MediaIndexRecord]:
        dur = int(candidate.duration_sec or 0)
        code = str(candidate.code_key or "").strip()
        norm_title = str(candidate.normalized_title or "").strip()
        fsize = int(candidate.file_size or 0)
        if not code and not norm_title and dur <= 0:
            return []
        dur_tol = max(5, int(dur * 0.05)) if dur > 0 else 0
        out: List[MediaIndexRecord] = []
        with self._lock:
            for rec in reversed(self._media):
                if rec.status != "active":
                    continue
                matched = False
                if code and rec.code_key and rec.code_key == code:
                    matched = True
                elif dur > 0 and rec.duration_sec > 0 and abs(rec.duration_sec - dur) <= dur_tol:
                    if norm_title and rec.normalized_title:
                        matched = True
                    elif fsize > 0 and rec.file_size == fsize:
                        matched = True
                if matched:
                    out.append(MediaIndexRecord.from_storage_dict(rec.to_storage_dict()))
                    if len(out) >= limit:
                        break
        return out

    def upsert_media(self, record: MediaIndexRecord) -> Optional[MediaIndexRecord]:
        now = time.time()
        with self._lock:
            existing: Optional[MediaIndexRecord] = None
            for rec in self._media:
                if (
                    record.chat_id
                    and record.message_id is not None
                    and rec.chat_id == record.chat_id
                    and rec.message_id == record.message_id
                ):
                    existing = rec
                    break
            if existing is None and record.file_unique_id:
                for rec in self._media:
                    if rec.file_unique_id == record.file_unique_id and rec.rel_path == record.rel_path:
                        existing = rec
                        break

            if existing is not None:
                existing.file_unique_id = record.file_unique_id or existing.file_unique_id
                existing.chat_title = record.chat_title or existing.chat_title
                existing.media_type = record.media_type or existing.media_type
                existing.raw_file_name = record.raw_file_name or existing.raw_file_name
                existing.derived_title = record.derived_title or existing.derived_title
                existing.normalized_title = record.normalized_title or existing.normalized_title
                existing.code_key = record.code_key or existing.code_key
                existing.episode_key = record.episode_key or existing.episode_key
                existing.resolution_tag = record.resolution_tag or existing.resolution_tag
                existing.version_tag = record.version_tag or existing.version_tag
                if record.file_size > 0:
                    existing.file_size = record.file_size
                if record.duration_sec > 0:
                    existing.duration_sec = record.duration_sec
                if record.width > 0:
                    existing.width = record.width
                if record.height > 0:
                    existing.height = record.height
                existing.status = record.status or "active"
                existing.rel_path = record.rel_path or existing.rel_path
                # Preserve any existing Cron-computed partial_hash_key; never overwrite with ''
                if record.partial_hash_key:
                    existing.partial_hash_key = record.partial_hash_key
                existing.task_id = record.task_id if record.task_id is not None else existing.task_id
                existing.display_id = record.display_id or existing.display_id
                existing.updated_at = now
                return MediaIndexRecord.from_storage_dict(existing.to_storage_dict())

            copy = MediaIndexRecord.from_storage_dict(record.to_storage_dict())
            copy.id = self._next_media_id
            self._next_media_id += 1
            copy.created_at = copy.created_at or now
            copy.updated_at = now
            self._media.append(copy)
            return MediaIndexRecord.from_storage_dict(copy.to_storage_dict())

    def is_excluded(
        self,
        *,
        file_unique_id: str = "",
        chat_id: int = 0,
        message_id: Optional[int] = None,
        timeout_ms: int = 100,
    ) -> bool:
        uid = str(file_unique_id or "").strip()
        with self._lock:
            for item in self._exclusions:
                if uid and item.get("file_unique_id") == uid:
                    return True
                if (
                    chat_id
                    and message_id is not None
                    and item.get("chat_id") == int(chat_id)
                    and item.get("message_id") == int(message_id)
                ):
                    return True
        return False

    def add_exclusion(
        self,
        *,
        file_unique_id: str = "",
        chat_id: int = 0,
        message_id: Optional[int] = None,
        reason: str = "force_download",
        created_by: str = "",
        task_id: Optional[int] = None,
    ) -> bool:
        uid = str(file_unique_id or "").strip()
        if not uid and not (chat_id and message_id is not None):
            return False
        with self._lock:
            if self.is_excluded(file_unique_id=uid, chat_id=chat_id, message_id=message_id):
                return True
            self._exclusions.append(
                {
                    "id": self._next_excl_id,
                    "file_unique_id": uid,
                    "chat_id": int(chat_id or 0),
                    "message_id": int(message_id) if message_id is not None else None,
                    "reason": str(reason or "force_download"),
                    "created_by": str(created_by or ""),
                    "task_id": task_id,
                    "created_at": time.time(),
                }
            )
            self._next_excl_id += 1
        return True

    def add_upgrade_candidate(self, cand: UpgradeCandidateRecord) -> Optional[UpgradeCandidateRecord]:
        now = time.time()
        with self._lock:
            copy = UpgradeCandidateRecord(**cand.to_storage_dict())
            copy.id = self._next_upg_id
            self._next_upg_id += 1
            copy.created_at = copy.created_at or now
            copy.updated_at = now
            self._upgrades.append(copy)
            return UpgradeCandidateRecord(**copy.to_storage_dict())

    def list_upgrade_candidates(self, *, status: str = "pending", limit: int = 100) -> List[UpgradeCandidateRecord]:
        with self._lock:
            rows = [
                UpgradeCandidateRecord(**u.to_storage_dict())
                for u in reversed(self._upgrades)
                if not status or u.status == status
            ]
        return rows[:limit] if limit and limit > 0 else rows

    def count_media(self) -> int:
        with self._lock:
            return sum(1 for r in self._media if r.status == "active")


class JsonDedupeStore(InMemoryDedupeStore):
    """Local JSON file fallback dedupe index (atomic temp+fsync+replace, NOT SQLite)."""

    backend_name: str = "json"

    def __init__(self, json_path: str = "./log/dedupe_index.json") -> None:
        super().__init__()
        self.json_path = os.path.abspath(json_path or "./log/dedupe_index.json")
        self._io_lock = threading.Lock()
        self._initialized = False

    def initialize(self) -> None:
        parent = os.path.dirname(self.json_path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        self.reload()
        self._initialized = True

    def reload(self) -> None:
        if not os.path.exists(self.json_path):
            return
        try:
            with open(self.json_path, "r", encoding="utf-8") as f:
                payload = json.load(f)
            if not isinstance(payload, dict):
                return
            media_raw = payload.get("media_index") or []
            excl_raw = payload.get("exclusions") or []
            upg_raw = payload.get("upgrade_candidates") or []

            media_list: List[MediaIndexRecord] = []
            max_mid = 0
            for item in media_raw:
                if isinstance(item, dict):
                    rec = MediaIndexRecord.from_storage_dict(item)
                    if rec.id and rec.id > max_mid:
                        max_mid = int(rec.id)
                    media_list.append(rec)

            excl_list: List[Dict[str, Any]] = []
            max_eid = 0
            for item in excl_raw:
                if isinstance(item, dict):
                    eid = int(item.get("id") or 0)
                    if eid > max_eid:
                        max_eid = eid
                    excl_list.append(dict(item))

            upg_list: List[UpgradeCandidateRecord] = []
            max_uid = 0
            for item in upg_raw:
                if isinstance(item, dict):
                    uid = int(item.get("id") or 0)
                    if uid > max_uid:
                        max_uid = uid
                    upg_list.append(
                        UpgradeCandidateRecord(
                            id=item.get("id"),
                            existing_media_id=item.get("existing_media_id"),
                            new_media_id=item.get("new_media_id"),
                            existing_rel_path=str(item.get("existing_rel_path") or ""),
                            new_rel_path=str(item.get("new_rel_path") or ""),
                            existing_file_unique_id=str(item.get("existing_file_unique_id") or ""),
                            new_file_unique_id=str(item.get("new_file_unique_id") or ""),
                            existing_chat_id=int(item.get("existing_chat_id") or 0),
                            existing_message_id=item.get("existing_message_id"),
                            new_chat_id=int(item.get("new_chat_id") or 0),
                            new_message_id=item.get("new_message_id"),
                            existing_width=int(item.get("existing_width") or 0),
                            existing_height=int(item.get("existing_height") or 0),
                            existing_file_size=int(item.get("existing_file_size") or 0),
                            existing_duration_sec=int(item.get("existing_duration_sec") or 0),
                            new_width=int(item.get("new_width") or 0),
                            new_height=int(item.get("new_height") or 0),
                            new_file_size=int(item.get("new_file_size") or 0),
                            new_duration_sec=int(item.get("new_duration_sec") or 0),
                            match_reason=str(item.get("match_reason") or ""),
                            status=str(item.get("status") or "pending"),
                            created_at=float(item.get("created_at") or 0.0),
                            updated_at=float(item.get("updated_at") or 0.0),
                        )
                    )

            with self._lock:
                self._media = media_list
                self._exclusions = excl_list
                self._upgrades = upg_list
                self._next_media_id = max(max_mid + 1, len(media_list) + 1)
                self._next_excl_id = max(max_eid + 1, len(excl_list) + 1)
                self._next_upg_id = max(max_uid + 1, len(upg_list) + 1)
        except Exception as exc:
            logger.warning(f"JsonDedupeStore failed to load {self.json_path}: {exc}")

    def _flush(self) -> None:
        parent_dir = os.path.dirname(self.json_path)
        if parent_dir:
            os.makedirs(parent_dir, exist_ok=True)
        with self._io_lock:
            with self._lock:
                payload = {
                    "version": 1,
                    "updated_at": time.time(),
                    "media_index": [r.to_storage_dict() for r in self._media],
                    "exclusions": [dict(e) for e in self._exclusions],
                    "upgrade_candidates": [u.to_storage_dict() for u in self._upgrades],
                }
            tmp_path: Optional[str] = None
            prefix = f".{os.path.basename(self.json_path)}.{os.getpid()}.{threading.get_ident()}."
            try:
                with tempfile.NamedTemporaryFile(
                    mode="w",
                    encoding="utf-8",
                    dir=parent_dir or ".",
                    prefix=prefix,
                    suffix=".tmp",
                    delete=False,
                ) as tmp_f:
                    tmp_path = tmp_f.name
                    json.dump(payload, tmp_f, ensure_ascii=False, indent=2)
                    tmp_f.flush()
                    os.fsync(tmp_f.fileno())
                os.replace(tmp_path, self.json_path)
                tmp_path = None
            finally:
                if tmp_path and os.path.exists(tmp_path):
                    try:
                        os.remove(tmp_path)
                    except OSError:
                        pass

    def upsert_media(self, record: MediaIndexRecord) -> Optional[MediaIndexRecord]:
        res = super().upsert_media(record)
        self._flush()
        return res

    def add_exclusion(
        self,
        *,
        file_unique_id: str = "",
        chat_id: int = 0,
        message_id: Optional[int] = None,
        reason: str = "force_download",
        created_by: str = "",
        task_id: Optional[int] = None,
    ) -> bool:
        ok = super().add_exclusion(
            file_unique_id=file_unique_id,
            chat_id=chat_id,
            message_id=message_id,
            reason=reason,
            created_by=created_by,
            task_id=task_id,
        )
        if ok:
            self._flush()
        return ok

    def add_upgrade_candidate(self, cand: UpgradeCandidateRecord) -> Optional[UpgradeCandidateRecord]:
        res = super().add_upgrade_candidate(cand)
        self._flush()
        return res


class PostgresDedupeStore:
    """PostgreSQL dedupe index store sharing PostgresStorageBackend's ConnectionPool."""

    backend_name: str = "postgres"

    def __init__(self, pg_storage_backend: Any) -> None:
        self._storage = pg_storage_backend

    def initialize(self) -> None:
        # Tables are created idempotently by 002_dedupe_index.sql via PostgresStorageBackend._run_migrations()
        return None

    def close(self) -> None:
        return None

    def _get_pool(self) -> Any:
        pool = getattr(self._storage, "_pool", None)
        if pool is None:
            raise RuntimeError("PostgreSQL connection pool is not initialized")
        return pool

    @staticmethod
    def _row_to_media(row: Dict[str, Any]) -> MediaIndexRecord:
        return MediaIndexRecord(
            id=row.get("id"),
            file_unique_id=str(row.get("file_unique_id") or ""),
            chat_id=int(row.get("chat_id") or 0),
            message_id=row.get("message_id"),
            chat_title=str(row.get("chat_title") or ""),
            media_type=str(row.get("media_type") or ""),
            raw_file_name=str(row.get("raw_file_name") or ""),
            derived_title=str(row.get("derived_title") or ""),
            normalized_title=str(row.get("normalized_title") or ""),
            code_key=str(row.get("code_key") or ""),
            episode_key=str(row.get("episode_key") or ""),
            resolution_tag=str(row.get("resolution_tag") or ""),
            version_tag=str(row.get("version_tag") or ""),
            file_size=int(row.get("file_size") or 0),
            duration_sec=int(row.get("duration_sec") or 0),
            width=int(row.get("width") or 0),
            height=int(row.get("height") or 0),
            status=str(row.get("status") or "active"),
            rel_path=str(row.get("rel_path") or ""),
            partial_hash_key=str(row.get("partial_hash_key") or ""),
            superseded_by_id=row.get("superseded_by_id"),
            task_id=row.get("task_id"),
            display_id=str(row.get("display_id") or ""),
            created_at=_dt_to_ts(row.get("created_at")),
            updated_at=_dt_to_ts(row.get("updated_at")),
        )

    @staticmethod
    def _row_to_upgrade(row: Dict[str, Any]) -> UpgradeCandidateRecord:
        return UpgradeCandidateRecord(
            id=row.get("id"),
            existing_media_id=row.get("existing_media_id"),
            new_media_id=row.get("new_media_id"),
            existing_rel_path=str(row.get("existing_rel_path") or ""),
            new_rel_path=str(row.get("new_rel_path") or ""),
            existing_file_unique_id=str(row.get("existing_file_unique_id") or ""),
            new_file_unique_id=str(row.get("new_file_unique_id") or ""),
            existing_chat_id=int(row.get("existing_chat_id") or 0),
            existing_message_id=row.get("existing_message_id"),
            new_chat_id=int(row.get("new_chat_id") or 0),
            new_message_id=row.get("new_message_id"),
            existing_width=int(row.get("existing_width") or 0),
            existing_height=int(row.get("existing_height") or 0),
            existing_file_size=int(row.get("existing_file_size") or 0),
            existing_duration_sec=int(row.get("existing_duration_sec") or 0),
            new_width=int(row.get("new_width") or 0),
            new_height=int(row.get("new_height") or 0),
            new_file_size=int(row.get("new_file_size") or 0),
            new_duration_sec=int(row.get("new_duration_sec") or 0),
            match_reason=str(row.get("match_reason") or ""),
            status=str(row.get("status") or "pending"),
            created_at=_dt_to_ts(row.get("created_at")),
            updated_at=_dt_to_ts(row.get("updated_at")),
        )

    def find_by_file_unique_id(self, file_unique_id: str, *, timeout_ms: int = 100) -> Optional[MediaIndexRecord]:
        uid = str(file_unique_id or "").strip()
        if not uid:
            return None
        pool = self._get_pool()
        conn_timeout = max(0.05, min(2.0, timeout_ms / 1000.0))
        with pool.connection(timeout=conn_timeout) as conn:
            with conn.cursor() as cur:
                cur.execute(f"SET LOCAL statement_timeout = {max(10, int(timeout_ms))}")
                cur.execute(
                    """
                    SELECT * FROM tgdown_media_index
                    WHERE file_unique_id = %s AND status = 'active'
                    ORDER BY created_at DESC, id DESC
                    LIMIT 1
                    """,
                    (uid,),
                )
                row = cur.fetchone()
            conn.rollback()
        return self._row_to_media(row) if row else None

    def find_by_partial_hash(self, partial_hash_key: str, *, timeout_ms: int = 100) -> Optional[MediaIndexRecord]:
        pkey = str(partial_hash_key or "").strip()
        if not pkey:
            return None
        pool = self._get_pool()
        conn_timeout = max(0.05, min(2.0, timeout_ms / 1000.0))
        with pool.connection(timeout=conn_timeout) as conn:
            with conn.cursor() as cur:
                cur.execute(f"SET LOCAL statement_timeout = {max(10, int(timeout_ms))}")
                cur.execute(
                    """
                    SELECT * FROM tgdown_media_index
                    WHERE partial_hash_key = %s AND status = 'active'
                    ORDER BY created_at DESC, id DESC
                    LIMIT 1
                    """,
                    (pkey,),
                )
                row = cur.fetchone()
            conn.rollback()
        return self._row_to_media(row) if row else None

    def find_candidates(self, candidate: MediaCandidate, *, limit: int = 20, timeout_ms: int = 100) -> List[MediaIndexRecord]:
        dur = int(candidate.duration_sec or 0)
        code = str(candidate.code_key or "").strip()
        norm_title = str(candidate.normalized_title or "").strip()
        fsize = int(candidate.file_size or 0)
        if not code and not norm_title and dur <= 0:
            return []

        clauses: List[str] = []
        params: List[Any] = []
        if code:
            clauses.append("code_key = %s")
            params.append(code)
        if dur > 0:
            dur_tol = max(5, int(dur * 0.05))
            clauses.append("(duration_sec BETWEEN %s AND %s)")
            params.extend([max(1, dur - dur_tol), dur + dur_tol])
        if fsize > 0 and not clauses:
            clauses.append("file_size = %s")
            params.append(fsize)
        if not clauses:
            return []

        where_or = " OR ".join(clauses)
        pool = self._get_pool()
        conn_timeout = max(0.05, min(2.0, timeout_ms / 1000.0))
        with pool.connection(timeout=conn_timeout) as conn:
            with conn.cursor() as cur:
                cur.execute(f"SET LOCAL statement_timeout = {max(10, int(timeout_ms))}")
                cur.execute(
                    f"""
                    SELECT * FROM tgdown_media_index
                    WHERE status = 'active' AND ({where_or})
                    ORDER BY created_at DESC, id DESC
                    LIMIT %s
                    """,
                    [*params, max(1, int(limit))],
                )
                rows = cur.fetchall()
            conn.rollback()
        return [self._row_to_media(r) for r in rows]

    def upsert_media(self, record: MediaIndexRecord) -> Optional[MediaIndexRecord]:
        pool = self._get_pool()
        with pool.connection(timeout=2.0) as conn:
            with conn.cursor() as cur:
                existing_id: Optional[int] = None
                if record.chat_id and record.message_id is not None:
                    cur.execute(
                        """
                        SELECT id FROM tgdown_media_index
                        WHERE chat_id = %s AND message_id = %s
                        ORDER BY id DESC LIMIT 1
                        """,
                        (int(record.chat_id), int(record.message_id)),
                    )
                    r0 = cur.fetchone()
                    if r0:
                        existing_id = int(r0["id"])

                if existing_id is not None:
                    cur.execute(
                        """
                        UPDATE tgdown_media_index
                        SET file_unique_id = CASE WHEN %s <> '' THEN %s ELSE file_unique_id END,
                            chat_title = CASE WHEN %s <> '' THEN %s ELSE chat_title END,
                            media_type = CASE WHEN %s <> '' THEN %s ELSE media_type END,
                            raw_file_name = CASE WHEN %s <> '' THEN %s ELSE raw_file_name END,
                            derived_title = CASE WHEN %s <> '' THEN %s ELSE derived_title END,
                            normalized_title = CASE WHEN %s <> '' THEN %s ELSE normalized_title END,
                            code_key = CASE WHEN %s <> '' THEN %s ELSE code_key END,
                            episode_key = CASE WHEN %s <> '' THEN %s ELSE episode_key END,
                            resolution_tag = CASE WHEN %s <> '' THEN %s ELSE resolution_tag END,
                            version_tag = CASE WHEN %s <> '' THEN %s ELSE version_tag END,
                            file_size = CASE WHEN %s > 0 THEN %s ELSE file_size END,
                            duration_sec = CASE WHEN %s > 0 THEN %s ELSE duration_sec END,
                            width = CASE WHEN %s > 0 THEN %s ELSE width END,
                            height = CASE WHEN %s > 0 THEN %s ELSE height END,
                            status = %s,
                            rel_path = CASE WHEN %s <> '' THEN %s ELSE rel_path END,
                            task_id = COALESCE(%s, task_id),
                            display_id = CASE WHEN %s <> '' THEN %s ELSE display_id END,
                            updated_at = NOW()
                        WHERE id = %s
                        RETURNING *
                        """,
                        (
                            record.file_unique_id, record.file_unique_id,
                            record.chat_title, record.chat_title,
                            record.media_type, record.media_type,
                            record.raw_file_name, record.raw_file_name,
                            record.derived_title, record.derived_title,
                            record.normalized_title, record.normalized_title,
                            record.code_key, record.code_key,
                            record.episode_key, record.episode_key,
                            record.resolution_tag, record.resolution_tag,
                            record.version_tag, record.version_tag,
                            int(record.file_size or 0), int(record.file_size or 0),
                            int(record.duration_sec or 0), int(record.duration_sec or 0),
                            int(record.width or 0), int(record.width or 0),
                            int(record.height or 0), int(record.height or 0),
                            record.status or "active",
                            record.rel_path, record.rel_path,
                            record.task_id,
                            record.display_id, record.display_id,
                            existing_id,
                        ),
                    )
                    row = cur.fetchone()
                else:
                    cur.execute(
                        """
                        INSERT INTO tgdown_media_index (
                            file_unique_id, chat_id, message_id, chat_title, media_type,
                            raw_file_name, derived_title, normalized_title, code_key, episode_key,
                            resolution_tag, version_tag, file_size, duration_sec, width, height,
                            status, rel_path, partial_hash_key, task_id, display_id
                        ) VALUES (
                            %s, %s, %s, %s, %s,
                            %s, %s, %s, %s, %s,
                            %s, %s, %s, %s, %s, %s,
                            %s, %s, '', %s, %s
                        )
                        RETURNING *
                        """,
                        (
                            record.file_unique_id,
                            int(record.chat_id or 0),
                            record.message_id,
                            record.chat_title,
                            record.media_type,
                            record.raw_file_name,
                            record.derived_title,
                            record.normalized_title,
                            record.code_key,
                            record.episode_key,
                            record.resolution_tag,
                            record.version_tag,
                            int(record.file_size or 0),
                            int(record.duration_sec or 0),
                            int(record.width or 0),
                            int(record.height or 0),
                            record.status or "active",
                            record.rel_path,
                            record.task_id,
                            record.display_id,
                        ),
                    )
                    row = cur.fetchone()
            conn.commit()
        return self._row_to_media(row) if row else None

    def is_excluded(
        self,
        *,
        file_unique_id: str = "",
        chat_id: int = 0,
        message_id: Optional[int] = None,
        timeout_ms: int = 100,
    ) -> bool:
        uid = str(file_unique_id or "").strip()
        clauses: List[str] = []
        params: List[Any] = []
        if uid:
            clauses.append("file_unique_id = %s")
            params.append(uid)
        if chat_id and message_id is not None:
            clauses.append("(chat_id = %s AND message_id = %s)")
            params.extend([int(chat_id), int(message_id)])
        if not clauses:
            return False
        pool = self._get_pool()
        conn_timeout = max(0.05, min(2.0, timeout_ms / 1000.0))
        with pool.connection(timeout=conn_timeout) as conn:
            with conn.cursor() as cur:
                cur.execute(f"SET LOCAL statement_timeout = {max(10, int(timeout_ms))}")
                cur.execute(
                    f"SELECT 1 FROM tgdown_dedupe_exclusions WHERE {' OR '.join(clauses)} LIMIT 1",
                    params,
                )
                hit = cur.fetchone() is not None
            conn.rollback()
        return hit

    def add_exclusion(
        self,
        *,
        file_unique_id: str = "",
        chat_id: int = 0,
        message_id: Optional[int] = None,
        reason: str = "force_download",
        created_by: str = "",
        task_id: Optional[int] = None,
    ) -> bool:
        uid = str(file_unique_id or "").strip()
        if not uid and not (chat_id and message_id is not None):
            return False
        pool = self._get_pool()
        with pool.connection(timeout=2.0) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO tgdown_dedupe_exclusions (
                        file_unique_id, chat_id, message_id, reason, created_by, task_id
                    ) VALUES (%s, %s, %s, %s, %s, %s)
                    """,
                    (
                        uid,
                        int(chat_id or 0),
                        int(message_id) if message_id is not None else None,
                        str(reason or "force_download"),
                        str(created_by or ""),
                        task_id,
                    ),
                )
            conn.commit()
        return True

    def add_upgrade_candidate(self, cand: UpgradeCandidateRecord) -> Optional[UpgradeCandidateRecord]:
        pool = self._get_pool()
        with pool.connection(timeout=2.0) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO tgdown_upgrade_candidates (
                        existing_media_id, new_media_id,
                        existing_rel_path, new_rel_path,
                        existing_file_unique_id, new_file_unique_id,
                        existing_chat_id, existing_message_id,
                        new_chat_id, new_message_id,
                        existing_width, existing_height, existing_file_size, existing_duration_sec,
                        new_width, new_height, new_file_size, new_duration_sec,
                        match_reason, status
                    ) VALUES (
                        %s, %s,
                        %s, %s,
                        %s, %s,
                        %s, %s,
                        %s, %s,
                        %s, %s, %s, %s,
                        %s, %s, %s, %s,
                        %s, %s
                    )
                    RETURNING *
                    """,
                    (
                        cand.existing_media_id,
                        cand.new_media_id,
                        cand.existing_rel_path,
                        cand.new_rel_path,
                        cand.existing_file_unique_id,
                        cand.new_file_unique_id,
                        int(cand.existing_chat_id or 0),
                        cand.existing_message_id,
                        int(cand.new_chat_id or 0),
                        cand.new_message_id,
                        int(cand.existing_width or 0),
                        int(cand.existing_height or 0),
                        int(cand.existing_file_size or 0),
                        int(cand.existing_duration_sec or 0),
                        int(cand.new_width or 0),
                        int(cand.new_height or 0),
                        int(cand.new_file_size or 0),
                        int(cand.new_duration_sec or 0),
                        cand.match_reason,
                        cand.status or "pending",
                    ),
                )
                row = cur.fetchone()
            conn.commit()
        return self._row_to_upgrade(row) if row else None

    def list_upgrade_candidates(self, *, status: str = "pending", limit: int = 100) -> List[UpgradeCandidateRecord]:
        pool = self._get_pool()
        with pool.connection(timeout=2.0) as conn:
            with conn.cursor() as cur:
                if status:
                    cur.execute(
                        """
                        SELECT * FROM tgdown_upgrade_candidates
                        WHERE status = %s
                        ORDER BY created_at DESC, id DESC
                        LIMIT %s
                        """,
                        (status, max(1, int(limit))),
                    )
                else:
                    cur.execute(
                        """
                        SELECT * FROM tgdown_upgrade_candidates
                        ORDER BY created_at DESC, id DESC
                        LIMIT %s
                        """,
                        (max(1, int(limit)),),
                    )
                rows = cur.fetchall()
            conn.rollback()
        return [self._row_to_upgrade(r) for r in rows]

    def count_media(self) -> int:
        pool = self._get_pool()
        with pool.connection(timeout=2.0) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) AS cnt FROM tgdown_media_index WHERE status = 'active'")
                row = cur.fetchone()
            conn.rollback()
        return int(row["cnt"]) if row else 0
