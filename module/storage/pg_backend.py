"""PostgreSQL storage backend (PostgresStorageBackend).

Implements StorageBackend using psycopg (v3) + psycopg_pool.ConnectionPool with
pure parameterized SQL (no ORM) and runtime-loaded idempotent DDL (001_init.sql).

IMPORTANT: psycopg and psycopg_pool are lazily imported ONLY inside this module's
runtime methods so backend=file deployments without psycopg installed continue
to work without any import errors.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple, TypeVar

from module.storage.base import (
    StorageError,
    TaskRecord,
    logger,
    mask_dsn,
    mask_pg_config,
    parse_composite_key,
    safe_int,
)

T = TypeVar("T")

_MIGRATIONS_DIR = Path(__file__).resolve().parent / "migrations"
_INIT_SQL_PATH = _MIGRATIONS_DIR / "001_init.sql"


def _ts_to_dt(ts: Optional[float]) -> Optional[dt.datetime]:
    if ts is None or ts <= 0:
        return None
    return dt.datetime.fromtimestamp(float(ts), tz=dt.timezone.utc)


def _dt_to_ts(val: Any) -> Optional[float]:
    if val is None:
        return None
    if isinstance(val, (int, float)):
        return float(val)
    if isinstance(val, dt.datetime):
        return val.timestamp()
    return None


class PostgresStorageBackend:
    """Thread-safe PostgreSQL backend backed by psycopg3 ConnectionPool."""

    backend_name: str = "postgres"

    def __init__(self, pg_config: Dict[str, Any]) -> None:
        self._cfg = dict(pg_config or {})
        self._pool: Any = None
        self._psycopg: Any = None
        self._dict_row: Any = None
        self._Jsonb: Any = None
        self._UniqueViolation: Any = None
        self._OperationalError: Any = None
        self._InterfaceError: Any = None

    # ------------------------------------------------------------------
    # Lazy Driver Loading & Connection Parameters
    # ------------------------------------------------------------------

    def _load_driver(self) -> Tuple[Any, Any]:
        """Lazily import psycopg3 & psycopg_pool."""
        try:
            import psycopg
            from psycopg.errors import InterfaceError, OperationalError, UniqueViolation
            from psycopg.rows import dict_row
            from psycopg.types.json import Jsonb
            from psycopg_pool import ConnectionPool
        except ImportError as exc:
            raise StorageError(
                "PostgreSQL backend requires 'psycopg>=3.1' and 'psycopg_pool'. "
                "Install with: pip install 'psycopg[binary]>=3.1' 'psycopg_pool>=3.1'"
            ) from exc

        self._psycopg = psycopg
        self._dict_row = dict_row
        self._Jsonb = Jsonb
        self._UniqueViolation = UniqueViolation
        self._OperationalError = OperationalError
        self._InterfaceError = InterfaceError
        return psycopg, ConnectionPool

    def _build_conninfo(self) -> str:
        """Build psycopg conninfo string, prioritizing TGDOWN_PG_PASSWORD env var."""
        env_password = os.environ.get("TGDOWN_PG_PASSWORD")
        dsn = self._cfg.get("dsn") or self._cfg.get("database_url")
        if dsn:
            # If DSN is provided directly (e.g. DATABASE_URL), allow TGDOWN_PG_PASSWORD override via kwargs
            return str(dsn)

        host = str(self._cfg.get("host", "127.0.0.1"))
        port = int(self._cfg.get("port", 5432))
        dbname = str(self._cfg.get("dbname", "tgdown"))
        user = str(self._cfg.get("user", "tgdown"))
        password = env_password if env_password not in (None, "") else str(self._cfg.get("password", ""))
        sslmode = str(self._cfg.get("sslmode", "prefer"))

        # Use psycopg.conninfo.make_conninfo so special chars in password are safely escaped
        return self._psycopg.conninfo.make_conninfo(
            host=host,
            port=port,
            dbname=dbname,
            user=user,
            password=password,
            sslmode=sslmode,
        )

    def safe_dsn_summary(self) -> str:
        """Return password-masked connection string for logs."""
        if self._cfg.get("dsn") or self._cfg.get("database_url"):
            return mask_dsn(str(self._cfg.get("dsn") or self._cfg.get("database_url")))
        return mask_pg_config(self._cfg)

    def _connect_kwargs(self) -> Dict[str, Any]:
        connect_timeout = int(self._cfg.get("connect_timeout", 5))
        statement_timeout_ms = int(self._cfg.get("statement_timeout_ms", 10000))
        lock_timeout_ms = int(self._cfg.get("lock_timeout_ms", 5000))
        timezone = str(self._cfg.get("timezone", "Asia/Shanghai"))
        kwargs: Dict[str, Any] = {
            "row_factory": self._dict_row,
            "connect_timeout": connect_timeout,
            "keepalives": 1,
            "keepalives_idle": 30,
            "keepalives_interval": 10,
            "keepalives_count": 3,
            "options": (
                f"-c statement_timeout={statement_timeout_ms} "
                f"-c lock_timeout={lock_timeout_ms} "
                f"-c timezone={timezone}"
            ),
        }
        # If DSN was passed without embedded password and TGDOWN_PG_PASSWORD is set
        if (self._cfg.get("dsn") or self._cfg.get("database_url")) and os.environ.get("TGDOWN_PG_PASSWORD"):
            kwargs["password"] = os.environ["TGDOWN_PG_PASSWORD"]
        return kwargs

    # ------------------------------------------------------------------
    # Lifecycle, Auto-Migration & Health Check
    # ------------------------------------------------------------------

    def initialize(self) -> None:
        _, ConnectionPool = self._load_driver()
        conninfo = self._build_conninfo()
        pool_min = int(self._cfg.get("pool_min", 2))
        pool_max = int(self._cfg.get("pool_max", 8))
        if pool_max < pool_min:
            pool_max = pool_min
        connect_timeout = float(self._cfg.get("connect_timeout", 5))
        auto_migrate = bool(self._cfg.get("auto_migrate", True))

        logger.info(
            f"Initializing PostgresStorageBackend: {self.safe_dsn_summary()} "
            f"(pool={pool_min}..{pool_max}, connect_timeout={connect_timeout}s, "
            f"statement_timeout_ms={self._cfg.get('statement_timeout_ms', 10000)})"
        )

        pool = ConnectionPool(
            conninfo=conninfo,
            min_size=pool_min,
            max_size=pool_max,
            timeout=connect_timeout,
            max_lifetime=1800,
            max_idle=300,
            check=ConnectionPool.check_connection,
            kwargs=self._connect_kwargs(),
            open=False,
        )
        try:
            pool.open(wait=True, timeout=connect_timeout)
            self._pool = pool
            if auto_migrate:
                self._run_migrations()
            self._self_check()
            self._sync_id_sequence()
            logger.info(f"PostgresStorageBackend ready: {self.safe_dsn_summary()}")
        except Exception:
            try:
                pool.close()
            except Exception:
                pass
            self._pool = None
            raise

    def _run_migrations(self) -> None:
        if not _MIGRATIONS_DIR.is_dir():
            raise StorageError(f"Migrations directory not found: {_MIGRATIONS_DIR}")
        sql_files = sorted(p for p in _MIGRATIONS_DIR.glob("*.sql") if p.is_file())
        if not sql_files:
            raise StorageError(f"No migration SQL files found in: {_MIGRATIONS_DIR}")
        with self._pool.connection(timeout=float(self._cfg.get("connect_timeout", 5))) as conn:
            for sql_path in sql_files:
                sql_text = sql_path.read_text(encoding="utf-8")
                with conn.cursor() as cur:
                    cur.execute(sql_text)
                conn.commit()
                logger.info(f"Applied idempotent PostgreSQL migration: {sql_path.name}")

    def _self_check(self) -> None:
        with self._pool.connection(timeout=float(self._cfg.get("connect_timeout", 5))) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1 AS ok")
                row = cur.fetchone()
                if not row or row.get("ok") != 1:
                    raise StorageError("PostgreSQL SELECT 1 self-check failed")
                cur.execute("SELECT MAX(version) AS ver FROM tgdown_schema_migrations")
                ver_row = cur.fetchone()
                if not ver_row or not ver_row.get("ver"):
                    raise StorageError("tgdown_schema_migrations is empty or uninitialized")
                cur.execute("SELECT id FROM tgdown_tasks LIMIT 1")
                cur.fetchall()

    def _sync_id_sequence(self) -> None:
        """Ensure BIGSERIAL sequence is at least MAX(id) on startup (S2)."""
        with self._pool.connection(timeout=float(self._cfg.get("connect_timeout", 5))) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT setval(
                        pg_get_serial_sequence('tgdown_tasks', 'id'),
                        GREATEST((SELECT COALESCE(MAX(id), 1) FROM tgdown_tasks), 1),
                        (SELECT EXISTS (SELECT 1 FROM tgdown_tasks))
                    )
                    """
                )
            conn.commit()

    def close(self) -> None:
        if self._pool is not None:
            try:
                self._pool.close()
                logger.info("PostgresStorageBackend connection pool closed")
            except Exception as e:
                logger.warning(f"Error closing PostgreSQL pool: {e}")
            finally:
                self._pool = None

    def healthcheck(self) -> Dict[str, Any]:
        if self._pool is None:
            return {"backend": self.backend_name, "ok": False, "error": "pool not initialized"}
        try:
            def _check(conn: Any) -> Dict[str, Any]:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1 AS ok")
                    cur.fetchone()
                    cur.execute("SELECT MAX(version) AS schema_version FROM tgdown_schema_migrations")
                    ver = cur.fetchone()
                return {
                    "backend": self.backend_name,
                    "ok": True,
                    "dsn": self.safe_dsn_summary(),
                    "schema_version": ver["schema_version"] if ver else 0,
                }
            return self._exec_with_retry(_check)
        except Exception as e:
            return {
                "backend": self.backend_name,
                "ok": False,
                "dsn": self.safe_dsn_summary(),
                "error": mask_dsn(str(e)),
            }

    # ------------------------------------------------------------------
    # Connection & Transient OperationalError Retry Helper
    # ------------------------------------------------------------------

    def _exec_with_retry(self, fn: Callable[[Any], T], *, retry_once: bool = True) -> T:
        if self._pool is None:
            raise StorageError("PostgresStorageBackend is not initialized")
        timeout = float(self._cfg.get("connect_timeout", 5))
        attempts = 2 if retry_once else 1
        last_exc: Optional[Exception] = None
        for attempt in range(attempts):
            try:
                with self._pool.connection(timeout=timeout) as conn:
                    return fn(conn)
            except (self._OperationalError, self._InterfaceError) as exc:
                last_exc = exc
                if attempt + 1 < attempts:
                    logger.warning(
                        f"Transient PostgreSQL error ({mask_dsn(str(exc))}), retrying once..."
                    )
                    time.sleep(0.2)
                    continue
                raise
        assert last_exc is not None
        raise last_exc

    # ------------------------------------------------------------------
    # Row <-> TaskRecord Mapping
    # ------------------------------------------------------------------

    @staticmethod
    def _row_to_record(row: Dict[str, Any]) -> TaskRecord:
        extra = row.get("extra_data")
        if not isinstance(extra, dict):
            extra = {}
        return TaskRecord(
            id=row.get("id"),
            task_id=row.get("id"),
            display_id=str(row.get("display_id") or ""),
            task_type=str(row.get("task_type") or "direct"),
            status=str(row.get("status") or "pending"),
            is_paused=bool(row.get("is_paused", False)),
            chat_id=int(row.get("chat_id") or 0),
            message_id=row.get("message_id"),
            source_chat_id=row.get("source_chat_id"),
            source_message_id=row.get("source_message_id"),
            chat_title=str(row.get("chat_title") or ""),
            url=str(row.get("url") or ""),
            source_link=str(row.get("source_link") or ""),
            from_user_id=row.get("from_user_id"),
            start_offset_id=int(row.get("start_offset_id") or 0),
            end_offset_id=int(row.get("end_offset_id") or 0),
            last_message_id=int(row.get("last_message_id") or 0),
            msg_limit=int(row.get("msg_limit") or 0),
            download_filter=str(row.get("download_filter") or ""),
            file_name=str(row.get("file_name") or ""),
            save_path=str(row.get("save_path") or ""),
            total_size=int(row.get("total_size") or 0),
            error_message=str(row.get("error_message") or ""),
            retry_count=int(row.get("retry_count") or 0),
            skip_reason=str(row.get("skip_reason") or ""),
            extra_data=extra,
            legacy_key=row.get("legacy_key"),
            created_at=_dt_to_ts(row.get("created_at")) or 0.0,
            started_at=_dt_to_ts(row.get("started_at")),
            completed_at=_dt_to_ts(row.get("completed_at")),
            failed_at=_dt_to_ts(row.get("failed_at")),
            paused_at=_dt_to_ts(row.get("paused_at")),
            skipped_at=_dt_to_ts(row.get("skipped_at")),
            updated_at=_dt_to_ts(row.get("updated_at")) or 0.0,
        )

    @staticmethod
    def _resolve_matching_ids(
        cur: Any,
        identifier: str,
        allowed_statuses: Optional[Sequence[str]] = None,
    ) -> List[int]:
        """Resolve task row id(s) with explicit precedence (S4):
        1. Composite key '<chat_id>_<msg_id>' -> exact (chat_id, message_id) match.
        2. Numeric identifier -> exact primary key id FIRST; only if none found,
           fall back to display_id, then extra_data->>'legacy_task_id'.
        3. Non-numeric identifier (e.g. 'MMDD-N') -> display_id FIRST,
           then extra_data->>'legacy_task_id'.
        Optional allowed_statuses restricts matching strictly to the given states.
        """
        ident = str(identifier).strip()
        if not ident:
            return []

        status_sql = ""
        status_params: List[Any] = []
        if allowed_statuses is not None:
            st_list = list(allowed_statuses)
            if not st_list:
                return []
            status_sql = " AND status = ANY(%s::text[])"
            status_params = [st_list]

        order_sql = (
            " ORDER BY CASE status "
            "WHEN 'downloading' THEN 1 WHEN 'fetching' THEN 2 WHEN 'pending' THEN 3 "
            "WHEN 'failed' THEN 4 WHEN 'completed' THEN 5 WHEN 'skipped' THEN 6 ELSE 7 END, "
            "updated_at DESC, id DESC"
        )

        def _query(where_clause: str, params: List[Any]) -> List[int]:
            cur.execute(
                f"SELECT id FROM tgdown_tasks WHERE {where_clause}{status_sql}{order_sql}",
                [*params, *status_params],
            )
            return [int(r["id"]) for r in cur.fetchall()]

        parsed_ckey = parse_composite_key(ident)
        if parsed_ckey is not None:
            return _query("chat_id = %s AND message_id = %s", [parsed_ckey[0], parsed_ckey[1]])

        id_int = safe_int(ident)
        if id_int is not None:
            ids = _query("id = %s", [id_int])
            if ids:
                return ids
            ids = _query("display_id = %s", [ident])
            if ids:
                return ids
            return _query("extra_data->>'legacy_task_id' = %s", [ident])

        ids = _query("display_id = %s", [ident])
        if ids:
            return ids
        return _query("extra_data->>'legacy_task_id' = %s", [ident])

    # ------------------------------------------------------------------
    # Display ID Counter
    # ------------------------------------------------------------------

    def next_seq(self, date_str: Optional[str] = None) -> int:
        d_str = (date_str or time.strftime("%m%d"))[:4]

        def _op(conn: Any) -> int:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO tgdown_task_counter (counter_date, last_seq)
                    VALUES (%s, 1)
                    ON CONFLICT (counter_date)
                    DO UPDATE SET last_seq = tgdown_task_counter.last_seq + 1, updated_at = NOW()
                    RETURNING last_seq
                    """,
                    (d_str,),
                )
                row = cur.fetchone()
            conn.commit()
            return int(row["last_seq"])

        return self._exec_with_retry(_op, retry_once=False)

    def next_display_id(self, date_str: Optional[str] = None) -> str:
        d_str = (date_str or time.strftime("%m%d"))[:4]
        seq = self.next_seq(d_str)
        return f"{d_str}-{seq}"

    def sync_min_seq(self, date_str: str, seq: int) -> None:
        if seq <= 0:
            return
        d_str = date_str[:4]

        def _op(conn: Any) -> None:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO tgdown_task_counter (counter_date, last_seq)
                    VALUES (%s, %s)
                    ON CONFLICT (counter_date)
                    DO UPDATE SET
                        last_seq = GREATEST(tgdown_task_counter.last_seq, EXCLUDED.last_seq),
                        updated_at = NOW()
                    """,
                    (d_str, int(seq)),
                )
            conn.commit()

        self._exec_with_retry(_op)

    def get_max_task_id(self) -> int:
        def _op(conn: Any) -> int:
            with conn.cursor() as cur:
                cur.execute("SELECT COALESCE(MAX(id), 0) AS max_id FROM tgdown_tasks")
                row = cur.fetchone()
            return int(row["max_id"]) if row else 0

        return self._exec_with_retry(_op)

    def next_task_id(self) -> int:
        """Allocate next internal task_id directly from PG BIGSERIAL sequence (single source, S2)."""
        def _op(conn: Any) -> int:
            with conn.cursor() as cur:
                cur.execute("SELECT pg_advisory_xact_lock(hashtext('tgdown_tasks_id_seq'))")
                cur.execute(
                    "SELECT nextval(pg_get_serial_sequence('tgdown_tasks', 'id')) AS next_id"
                )
                row = cur.fetchone()
            conn.commit()
            return int(row["next_id"])

        return self._exec_with_retry(_op, retry_once=False)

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
        msg_id = task.message_id
        if msg_id is None and extra.get("message_id") is not None:
            msg_id = safe_int(extra.get("message_id"))
        src_cid = task.source_chat_id or safe_int(extra.get("source_chat_id"))
        src_mid = task.source_message_id or safe_int(extra.get("source_message_id"))
        chat_title = task.chat_title or str(extra.get("source_chat_title") or extra.get("chat_title") or "")
        display_id = task.display_id or str(extra.get("task_id_display") or "")
        task_type = task.task_type or "direct"
        if task_type not in ("direct", "download", "forward", "config", "retry", "batch_download"):
            task_type = "direct"
        status = task.status or "pending"
        if status not in ("pending", "fetching", "downloading", "completed", "failed", "cancelled", "interrupted", "skipped"):
            status = "pending"

        explicit_id = safe_int(task.id)
        if explicit_id is None and task.task_id is not None and str(task.task_id) != "":
            # Legacy non-int identifier (if any) stored in extra_data while PG assigns BIGSERIAL
            extra["legacy_task_id"] = str(task.task_id)

        def _op(conn: Any) -> Optional[TaskRecord]:
            try:
                with conn.cursor() as cur:
                    cur.execute("SELECT pg_advisory_xact_lock(hashtext('tgdown_tasks_id_seq'))")
                    if replace_task_id is not None:
                        rep_ids = self._resolve_matching_ids(
                            cur,
                            str(replace_task_id),
                            allowed_statuses=("pending", "fetching", "downloading"),
                        )
                        if rep_ids:
                            cur.execute(
                                "DELETE FROM tgdown_tasks WHERE id = ANY(%s::bigint[])",
                                (rep_ids,),
                            )

                    if explicit_id is not None and explicit_id > 0:
                        cur.execute(
                            """
                            INSERT INTO tgdown_tasks (
                                id, display_id, task_type, status, is_paused,
                                chat_id, message_id, source_chat_id, source_message_id,
                                chat_title, url, source_link, from_user_id,
                                start_offset_id, end_offset_id, last_message_id, msg_limit,
                                download_filter, file_name, save_path, total_size,
                                error_message, retry_count, extra_data, legacy_key
                            ) VALUES (
                                %s, %s, %s, %s, %s,
                                %s, %s, %s, %s,
                                %s, %s, %s, %s,
                                %s, %s, %s, %s,
                                %s, %s, %s, %s,
                                %s, %s, %s, %s
                            )
                            RETURNING *
                            """,
                            (
                                explicit_id,
                                display_id or str(explicit_id),
                                task_type,
                                status,
                                bool(task.is_paused),
                                int(task.chat_id),
                                msg_id,
                                src_cid,
                                src_mid,
                                chat_title,
                                task.url or "",
                                task.source_link or "",
                                safe_int(task.from_user_id),
                                int(task.start_offset_id or 0),
                                int(task.end_offset_id or 0),
                                int(task.last_message_id or task.start_offset_id or 0),
                                int(task.msg_limit or 0),
                                task.download_filter or "",
                                task.file_name or str(extra.get("filename") or ""),
                                task.save_path or "",
                                int(task.total_size or safe_int(extra.get("total_size"), 0) or 0),
                                task.error_message or "",
                                int(task.retry_count or 0),
                                self._Jsonb(extra),
                                task.legacy_key,
                            ),
                        )
                        row = cur.fetchone()
                        # Monotonic sequence advance under advisory xact lock:
                        # only invoke setval when explicit_id exceeds current last_value so
                        # normal next_task_id()->create_task() calls never touch the sequence
                        # or race with concurrent id-less INSERTs (mark_completed/mark_failed).
                        cur.execute(
                            """
                            SELECT setval(
                                pg_get_serial_sequence('tgdown_tasks', 'id'),
                                GREATEST(%s, _s.seq_val),
                                TRUE
                            )
                            FROM (
                                SELECT COALESCE(
                                    (
                                        SELECT s.last_value
                                        FROM pg_sequences s
                                        JOIN pg_class c ON c.relname = s.sequencename
                                        JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = s.schemaname
                                        WHERE c.oid = pg_get_serial_sequence('tgdown_tasks', 'id')::regclass
                                    ),
                                    0
                                ) AS seq_val
                            ) _s
                            WHERE %s > _s.seq_val
                            """,
                            (explicit_id, explicit_id),
                        )
                    else:
                        cur.execute(
                            """
                            INSERT INTO tgdown_tasks (
                                display_id, task_type, status, is_paused,
                                chat_id, message_id, source_chat_id, source_message_id,
                                chat_title, url, source_link, from_user_id,
                                start_offset_id, end_offset_id, last_message_id, msg_limit,
                                download_filter, file_name, save_path, total_size,
                                error_message, retry_count, extra_data, legacy_key
                            ) VALUES (
                                %s, %s, %s, %s,
                                %s, %s, %s, %s,
                                %s, %s, %s, %s,
                                %s, %s, %s, %s,
                                %s, %s, %s, %s,
                                %s, %s, %s, %s
                            )
                            RETURNING *
                            """,
                            (
                                display_id or "pending",
                                task_type,
                                status,
                                bool(task.is_paused),
                                int(task.chat_id),
                                msg_id,
                                src_cid,
                                src_mid,
                                chat_title,
                                task.url or "",
                                task.source_link or "",
                                safe_int(task.from_user_id),
                                int(task.start_offset_id or 0),
                                int(task.end_offset_id or 0),
                                int(task.last_message_id or task.start_offset_id or 0),
                                int(task.msg_limit or 0),
                                task.download_filter or "",
                                task.file_name or str(extra.get("filename") or ""),
                                task.save_path or "",
                                int(task.total_size or safe_int(extra.get("total_size"), 0) or 0),
                                task.error_message or "",
                                int(task.retry_count or 0),
                                self._Jsonb(extra),
                                task.legacy_key,
                            ),
                        )
                        row = cur.fetchone()
                conn.commit()
                return self._row_to_record(row) if row else None
            except self._UniqueViolation as uv:
                conn.rollback()
                constraint_name = getattr(getattr(uv, "diag", None), "constraint_name", "") or ""
                if (
                    constraint_name == "uq_tgdown_tasks_active_chat_msg"
                    or (not constraint_name and "uq_tgdown_tasks_active_chat_msg" in str(uv))
                ):
                    logger.warning(
                        f"create_task skipped (duplicate active task) chat={task.chat_id} msg={msg_id}: {uv}"
                    )
                    return None
                logger.error(
                    f"create_task unique constraint conflict ({constraint_name or 'unknown'}) "
                    f"id={explicit_id} chat={task.chat_id} msg={msg_id}: {uv}"
                )
                raise StorageError(
                    f"create_task unique constraint conflict ({constraint_name or 'unknown'}): {uv}"
                ) from uv

        return self._exec_with_retry(_op, retry_once=False)

    def claim_next_pending(
        self,
        exclude_task_ids: Optional[Set[Any]] = None,
    ) -> Optional[TaskRecord]:
        excluded_ints = [
            v for v in (safe_int(x) for x in (exclude_task_ids or set())) if v is not None
        ]

        def _op(conn: Any) -> Optional[TaskRecord]:
            with conn.cursor() as cur:
                # Discard any stray config tasks so they never block FIFO
                cur.execute(
                    "DELETE FROM tgdown_tasks WHERE task_type = 'config' AND status = 'pending'"
                )
                cur.execute(
                    """
                    WITH next_row AS (
                        SELECT id FROM tgdown_tasks
                        WHERE status = 'pending'
                          AND is_paused = FALSE
                          AND task_type NOT IN ('config', 'retry', 'batch_download', 'forward')
                          AND message_id IS NOT NULL
                          AND NOT (id = ANY(%s::bigint[]))
                        ORDER BY created_at ASC, id ASC
                        LIMIT 1
                        FOR UPDATE SKIP LOCKED
                    )
                    UPDATE tgdown_tasks t
                    SET status = 'fetching', started_at = NOW(), updated_at = NOW()
                    FROM next_row
                    WHERE t.id = next_row.id
                    RETURNING t.*
                    """,
                    (excluded_ints,),
                )
                row = cur.fetchone()
            conn.commit()
            return self._row_to_record(row) if row else None

        return self._exec_with_retry(_op, retry_once=False)

    def mark_downloading(
        self,
        task_id: Any,
        file_name: str = "",
        total_size: int = 0,
    ) -> None:
        def _op(conn: Any) -> None:
            with conn.cursor() as cur:
                ids = self._resolve_matching_ids(
                    cur,
                    str(task_id),
                    allowed_statuses=("pending", "fetching", "downloading"),
                )
                if not ids:
                    return
                cur.execute(
                    """
                    UPDATE tgdown_tasks
                    SET status = 'downloading',
                        started_at = COALESCE(started_at, NOW()),
                        file_name = CASE WHEN %s <> '' THEN %s ELSE file_name END,
                        total_size = CASE WHEN %s > 0 THEN %s ELSE total_size END,
                        updated_at = NOW()
                    WHERE id = ANY(%s::bigint[])
                      AND status IN ('pending', 'fetching', 'downloading')
                    """,
                    (file_name, file_name, int(total_size or 0), int(total_size or 0), ids),
                )
            conn.commit()

        self._exec_with_retry(_op)

    def update_download_state(self, task_id: Any, state: str) -> None:
        if state not in ("pending", "fetching", "downloading", "interrupted", "cancelled"):
            return

        def _op(conn: Any) -> None:
            with conn.cursor() as cur:
                ids = self._resolve_matching_ids(
                    cur,
                    str(task_id),
                    allowed_statuses=("pending", "fetching", "downloading", "interrupted", "cancelled"),
                )
                if not ids:
                    return
                cur.execute(
                    """
                    UPDATE tgdown_tasks
                    SET status = %s,
                        started_at = CASE WHEN %s IN ('fetching', 'downloading') THEN COALESCE(started_at, NOW()) ELSE started_at END,
                        updated_at = NOW()
                    WHERE id = ANY(%s::bigint[])
                      AND status NOT IN ('completed', 'failed', 'skipped')
                    """,
                    (state, state, ids),
                )
            conn.commit()

        self._exec_with_retry(_op)

    def update_scan_cursor(self, task_id: Any, last_message_id: int) -> None:
        def _op(conn: Any) -> None:
            with conn.cursor() as cur:
                ids = self._resolve_matching_ids(cur, str(task_id))
                if not ids:
                    return
                cur.execute(
                    """
                    UPDATE tgdown_tasks
                    SET last_message_id = GREATEST(last_message_id, %s),
                        updated_at = NOW()
                    WHERE id = ANY(%s::bigint[])
                    """,
                    (int(last_message_id), ids),
                )
            conn.commit()

        self._exec_with_retry(_op)

    def update_extra_data(self, task_id: Any, updates: Dict[str, Any]) -> None:
        if not updates:
            return
        new_file_name = str(updates.get("filename") or "").strip()

        def _op(conn: Any) -> None:
            with conn.cursor() as cur:
                ids = self._resolve_matching_ids(
                    cur,
                    str(task_id),
                    allowed_statuses=("pending", "fetching", "downloading", "interrupted"),
                )
                if not ids:
                    return
                cur.execute(
                    """
                    UPDATE tgdown_tasks
                    SET extra_data = (
                            CASE
                                WHEN jsonb_typeof(extra_data) = 'object' THEN extra_data
                                ELSE '{}'::jsonb
                            END
                        ) || %s::jsonb,
                        file_name = CASE WHEN %s <> '' THEN %s ELSE file_name END,
                        updated_at = NOW()
                    WHERE id = ANY(%s::bigint[])
                      AND status IN ('pending', 'fetching', 'downloading', 'interrupted')
                    """,
                    (json.dumps(updates, ensure_ascii=False), new_file_name, new_file_name, ids),
                )
            conn.commit()

        self._exec_with_retry(_op)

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
        fpath = save_path or file_name or ""
        completed_dt = _ts_to_dt(end_time) or dt.datetime.now(tz=dt.timezone.utc)
        started_dt = _ts_to_dt(start_time)

        def _op(conn: Any) -> None:
            with conn.cursor() as cur:
                completed_id: Optional[int] = None
                resolved_cid = int(chat_id) if chat_id else 0
                resolved_mid = msg_id
                # 1. Try updating exact single-message row by task_id
                tid_int = safe_int(task_id)
                if tid_int is not None:
                    cur.execute(
                        """
                        UPDATE tgdown_tasks
                        SET status = 'completed',
                            is_paused = FALSE,
                            file_name = CASE WHEN %s <> '' THEN %s ELSE file_name END,
                            save_path = CASE WHEN %s <> '' THEN %s ELSE save_path END,
                            total_size = CASE WHEN %s > 0 THEN %s ELSE total_size END,
                            chat_title = CASE WHEN %s <> '' THEN %s ELSE chat_title END,
                            started_at = COALESCE(started_at, %s, created_at),
                            completed_at = %s,
                            updated_at = NOW()
                        WHERE id = %s
                          AND task_type NOT IN ('batch_download', 'forward')
                        RETURNING id, chat_id, message_id
                        """,
                        (
                            fpath, fpath, fpath, fpath,
                            int(total_size or 0), int(total_size or 0),
                            chat_title or "", chat_title or "",
                            started_dt, completed_dt, tid_int,
                        ),
                    )
                    r1 = cur.fetchone()
                    if r1:
                        completed_id = int(r1["id"])
                        if not resolved_cid:
                            resolved_cid = int(r1["chat_id"] or 0)
                        if resolved_mid is None:
                            resolved_mid = r1.get("message_id")

                # 2. Fallback: update active row matching (chat_id, message_id)
                if completed_id is None and resolved_cid and resolved_mid is not None:
                    cur.execute(
                        """
                        UPDATE tgdown_tasks
                        SET status = 'completed',
                            is_paused = FALSE,
                            display_id = CASE WHEN %s <> '' THEN %s ELSE display_id END,
                            file_name = CASE WHEN %s <> '' THEN %s ELSE file_name END,
                            save_path = CASE WHEN %s <> '' THEN %s ELSE save_path END,
                            total_size = CASE WHEN %s > 0 THEN %s ELSE total_size END,
                            chat_title = CASE WHEN %s <> '' THEN %s ELSE chat_title END,
                            started_at = COALESCE(started_at, %s, created_at),
                            completed_at = %s,
                            updated_at = NOW()
                        WHERE chat_id = %s AND message_id = %s
                          AND status IN ('pending', 'fetching', 'downloading')
                        RETURNING id
                        """,
                        (
                            display_id or "", display_id or "",
                            fpath, fpath, fpath, fpath,
                            int(total_size or 0), int(total_size or 0),
                            chat_title or "", chat_title or "",
                            started_dt, completed_dt,
                            int(resolved_cid), int(resolved_mid),
                        ),
                    )
                    r2 = cur.fetchone()
                    if r2:
                        completed_id = int(r2["id"])

                # 3. Insert new completed row (e.g. config chat / batch child message)
                if completed_id is None and resolved_cid:
                    cur.execute(
                        """
                        INSERT INTO tgdown_tasks (
                            display_id, task_type, status, is_paused,
                            chat_id, message_id, chat_title,
                            file_name, save_path, total_size,
                            created_at, started_at, completed_at, updated_at
                        ) VALUES (
                            %s, 'direct', 'completed', FALSE,
                            %s, %s, %s,
                            %s, %s, %s,
                            COALESCE(%s, NOW()), COALESCE(%s, NOW()), %s, NOW()
                        )
                        RETURNING id
                        """,
                        (
                            display_id or (f"{resolved_cid}_{resolved_mid}" if resolved_mid is not None else str(task_id or "completed")),
                            int(resolved_cid),
                            resolved_mid,
                            chat_title or "",
                            fpath,
                            fpath,
                            int(total_size or 0),
                            started_dt,
                            started_dt,
                            completed_dt,
                        ),
                    )
                    r3 = cur.fetchone()
                    if r3:
                        completed_id = int(r3["id"])

                # 4. Deduplicate older completed rows for the same (chat_id, message_id)
                # to match FileStorageBackend's overwrite-by-(chat_id, msg_id) semantics.
                if completed_id is not None and resolved_cid and resolved_mid is not None:
                    cur.execute(
                        """
                        DELETE FROM tgdown_tasks
                        WHERE chat_id = %s AND message_id = %s
                          AND status = 'completed'
                          AND id <> %s
                        """,
                        (int(resolved_cid), int(resolved_mid), completed_id),
                    )
            conn.commit()

        self._exec_with_retry(_op)

    def complete_bot_task(self, task_id: Any) -> None:
        """Remove active bot task without writing status='completed' (S1).

        Aligns strictly with FileStorageBackend.complete_bot_task(): only
        mark_completed() after verified file finalization may write
        status='completed'. Skipped, cancelled, stopped, zombie, or batch/forward
        parent tasks must never pollute completed history or statistics.
        """
        removed = self.remove_bot_task(task_id)
        if removed:
            logger.info(f"Removed active bot task {task_id} from postgres storage")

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
        def _op(conn: Any) -> None:
            with conn.cursor() as cur:
                updated = False
                failed_id: Optional[int] = None
                resolved_cid = int(chat_id) if chat_id else 0
                resolved_mid = msg_id
                tid_int = safe_int(task_id)
                if tid_int is not None:
                    cur.execute(
                        """
                        UPDATE tgdown_tasks
                        SET status = 'failed',
                            is_paused = FALSE,
                            display_id = CASE WHEN %s <> '' THEN %s ELSE display_id END,
                            file_name = CASE WHEN %s <> '' THEN %s ELSE file_name END,
                            save_path = CASE WHEN %s <> '' THEN %s ELSE save_path END,
                            error_message = %s,
                            total_size = CASE WHEN %s > 0 THEN %s ELSE total_size END,
                            source_link = CASE WHEN %s <> '' THEN %s ELSE source_link END,
                            from_user_id = COALESCE(%s, from_user_id),
                            failed_at = NOW(),
                            updated_at = NOW()
                        WHERE id = %s
                          AND task_type NOT IN ('batch_download', 'forward')
                        RETURNING id, chat_id, message_id
                        """,
                        (
                            display_id or "", display_id or "",
                            file_name or "", file_name or "",
                            file_name or "", file_name or "",
                            error_message or "Unknown error",
                            int(total_size or 0), int(total_size or 0),
                            source_link or "", source_link or "",
                            safe_int(from_user_id),
                            tid_int,
                        ),
                    )
                    r1 = cur.fetchone()
                    if r1:
                        updated = True
                        failed_id = int(r1["id"])
                        if not resolved_cid and r1.get("chat_id"):
                            resolved_cid = int(r1["chat_id"])
                        if resolved_mid is None and r1.get("message_id") is not None:
                            resolved_mid = r1["message_id"]

                if not updated and msg_id is not None:
                    cur.execute(
                        """
                        UPDATE tgdown_tasks
                        SET status = 'failed',
                            is_paused = FALSE,
                            display_id = CASE WHEN %s <> '' THEN %s ELSE display_id END,
                            file_name = CASE WHEN %s <> '' THEN %s ELSE file_name END,
                            save_path = CASE WHEN %s <> '' THEN %s ELSE save_path END,
                            error_message = %s,
                            total_size = CASE WHEN %s > 0 THEN %s ELSE total_size END,
                            source_link = CASE WHEN %s <> '' THEN %s ELSE source_link END,
                            from_user_id = COALESCE(%s, from_user_id),
                            failed_at = NOW(),
                            updated_at = NOW()
                        WHERE chat_id = %s AND message_id = %s
                          AND status IN ('pending', 'fetching', 'downloading', 'failed')
                        RETURNING id
                        """,
                        (
                            display_id or "", display_id or "",
                            file_name or "", file_name or "",
                            file_name or "", file_name or "",
                            error_message or "Unknown error",
                            int(total_size or 0), int(total_size or 0),
                            source_link or "", source_link or "",
                            safe_int(from_user_id),
                            int(chat_id), int(msg_id),
                        ),
                    )
                    r2 = cur.fetchone()
                    if r2:
                        updated = True
                        failed_id = int(r2["id"])

                if not updated:
                    cur.execute(
                        """
                        INSERT INTO tgdown_tasks (
                            display_id, task_type, status, is_paused,
                            chat_id, message_id, source_link, from_user_id,
                            file_name, save_path, total_size, error_message,
                            failed_at, updated_at
                        ) VALUES (
                            %s, 'direct', 'failed', FALSE,
                            %s, %s, %s, %s,
                            %s, %s, %s, %s,
                            NOW(), NOW()
                        )
                        RETURNING id
                        """,
                        (
                            display_id or str(task_id or f"{chat_id}_{msg_id}"),
                            int(chat_id),
                            msg_id,
                            source_link or "",
                            safe_int(from_user_id),
                            file_name or "",
                            file_name or "",
                            int(total_size or 0),
                            error_message or "Unknown error",
                        ),
                    )
                    r3 = cur.fetchone()
                    if r3:
                        failed_id = int(r3["id"])

                # 4. Deduplicate older failed rows for the same (chat_id, message_id)
                # to match FileStorageBackend's overwrite-by-(chat_id, msg_id) semantics.
                if failed_id is not None and resolved_cid and resolved_mid is not None:
                    cur.execute(
                        """
                        DELETE FROM tgdown_tasks
                        WHERE chat_id = %s AND message_id = %s
                          AND status = 'failed'
                          AND id <> %s
                        """,
                        (int(resolved_cid), int(resolved_mid), failed_id),
                    )
            conn.commit()

        self._exec_with_retry(_op)

    def retry_failed(self, identifier: str) -> Optional[TaskRecord]:
        """Atomically transition a failed task directly back to pending (NO retry_ fake tasks)."""

        def _op(conn: Any) -> Optional[TaskRecord]:
            try:
                with conn.cursor() as cur:
                    ids = self._resolve_matching_ids(cur, identifier, allowed_statuses=("failed",))
                    if not ids:
                        return None
                    cur.execute(
                        """
                        WITH target AS (
                            SELECT id FROM tgdown_tasks
                            WHERE id = ANY(%s::bigint[]) AND status = 'failed'
                              AND chat_id <> 0 AND message_id IS NOT NULL AND message_id > 0
                            ORDER BY failed_at DESC NULLS LAST, id DESC
                            LIMIT 1
                            FOR UPDATE
                        )
                        UPDATE tgdown_tasks t
                        SET status = 'pending',
                            is_paused = FALSE,
                            paused_at = NULL,
                            error_message = '',
                            failed_at = NULL,
                            retry_count = t.retry_count + 1,
                            extra_data = (
                                CASE
                                    WHEN jsonb_typeof(t.extra_data) = 'object' THEN t.extra_data
                                    ELSE '{}'::jsonb
                                END
                            ) || '{"bypass_dedupe": true}'::jsonb,
                            created_at = NOW(),
                            updated_at = NOW()
                        FROM target
                        WHERE t.id = target.id
                        RETURNING t.*
                        """,
                        (ids,),
                    )
                    row = cur.fetchone()
                conn.commit()
                return self._row_to_record(row) if row else None
            except self._UniqueViolation:
                conn.rollback()
                logger.warning(
                    f"retry_failed skipped for {identifier}: same (chat_id, message_id) already active"
                )
                return None

        return self._exec_with_retry(_op, retry_once=False)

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
        fpath = save_path or file_name or ""
        meta = dict(dedupe_meta) if isinstance(dedupe_meta, dict) else {}
        reason = str(skip_reason or meta.get("reason") or "file_exists").strip()
        if not meta.get("reason"):
            meta["reason"] = reason
        if "force_downloadable" not in meta:
            meta["force_downloadable"] = reason in ("duplicate_file", "duplicate_version", "file_exists")

        extra_patch: Dict[str, Any] = {"dedupe_meta": meta}
        cur_uid = str((meta.get("current") or {}).get("file_unique_id") or "")
        if cur_uid:
            extra_patch["file_unique_id"] = cur_uid
        rm = safe_int(reply_message_id)
        if rm and rm > 0:
            extra_patch["reply_message_id"] = rm
        if reply_chat_id not in (None, "", 0):
            parsed_rc = safe_int(reply_chat_id)
            extra_patch["reply_chat_id"] = parsed_rc if parsed_rc is not None else reply_chat_id
        extra_patch_json = json.dumps(extra_patch, ensure_ascii=False)

        def _op(conn: Any) -> Optional[TaskRecord]:
            with conn.cursor() as cur:
                row = None
                skipped_id: Optional[int] = None
                resolved_cid = int(chat_id) if chat_id else 0
                resolved_mid = msg_id
                tid_int = safe_int(task_id)

                if tid_int is not None:
                    cur.execute(
                        """
                        UPDATE tgdown_tasks
                        SET status = 'skipped',
                            is_paused = FALSE,
                            paused_at = NULL,
                            display_id = CASE WHEN %s <> '' THEN %s ELSE display_id END,
                            file_name = CASE WHEN %s <> '' THEN %s ELSE file_name END,
                            save_path = CASE WHEN %s <> '' THEN %s ELSE save_path END,
                            total_size = CASE WHEN %s > 0 THEN %s ELSE total_size END,
                            chat_title = CASE WHEN %s <> '' THEN %s ELSE chat_title END,
                            source_link = CASE WHEN %s <> '' THEN %s ELSE source_link END,
                            from_user_id = COALESCE(%s, from_user_id),
                            skip_reason = %s,
                            skipped_at = NOW(),
                            extra_data = (
                                CASE
                                    WHEN jsonb_typeof(extra_data) = 'object' THEN extra_data
                                    ELSE '{}'::jsonb
                                END
                            ) || %s::jsonb,
                            updated_at = NOW()
                        WHERE id = %s
                          AND task_type NOT IN ('batch_download', 'forward')
                        RETURNING *
                        """,
                        (
                            display_id or "", display_id or "",
                            fpath, fpath, fpath, fpath,
                            int(total_size or 0), int(total_size or 0),
                            chat_title or "", chat_title or "",
                            source_link or "", source_link or "",
                            safe_int(from_user_id),
                            reason,
                            extra_patch_json,
                            tid_int,
                        ),
                    )
                    r1 = cur.fetchone()
                    if r1:
                        row = r1
                        skipped_id = int(r1["id"])
                        if not resolved_cid:
                            resolved_cid = int(r1["chat_id"] or 0)
                        if resolved_mid is None:
                            resolved_mid = r1.get("message_id")

                if skipped_id is None and resolved_cid and resolved_mid is not None:
                    cur.execute(
                        """
                        UPDATE tgdown_tasks
                        SET status = 'skipped',
                            is_paused = FALSE,
                            paused_at = NULL,
                            display_id = CASE WHEN %s <> '' THEN %s ELSE display_id END,
                            file_name = CASE WHEN %s <> '' THEN %s ELSE file_name END,
                            save_path = CASE WHEN %s <> '' THEN %s ELSE save_path END,
                            total_size = CASE WHEN %s > 0 THEN %s ELSE total_size END,
                            chat_title = CASE WHEN %s <> '' THEN %s ELSE chat_title END,
                            source_link = CASE WHEN %s <> '' THEN %s ELSE source_link END,
                            from_user_id = COALESCE(%s, from_user_id),
                            skip_reason = %s,
                            skipped_at = NOW(),
                            extra_data = (
                                CASE
                                    WHEN jsonb_typeof(extra_data) = 'object' THEN extra_data
                                    ELSE '{}'::jsonb
                                END
                            ) || %s::jsonb,
                            updated_at = NOW()
                        WHERE chat_id = %s AND message_id = %s
                          AND status IN ('pending', 'fetching', 'downloading', 'skipped')
                        RETURNING *
                        """,
                        (
                            display_id or "", display_id or "",
                            fpath, fpath, fpath, fpath,
                            int(total_size or 0), int(total_size or 0),
                            chat_title or "", chat_title or "",
                            source_link or "", source_link or "",
                            safe_int(from_user_id),
                            reason,
                            extra_patch_json,
                            int(resolved_cid), int(resolved_mid),
                        ),
                    )
                    r2 = cur.fetchone()
                    if r2:
                        row = r2
                        skipped_id = int(r2["id"])

                if skipped_id is None:
                    cur.execute(
                        """
                        INSERT INTO tgdown_tasks (
                            display_id, task_type, status, is_paused,
                            chat_id, message_id, chat_title, source_link, from_user_id,
                            file_name, save_path, total_size,
                            skip_reason, skipped_at, extra_data, updated_at
                        ) VALUES (
                            %s, 'direct', 'skipped', FALSE,
                            %s, %s, %s, %s, %s,
                            %s, %s, %s,
                            %s, NOW(), %s::jsonb, NOW()
                        )
                        RETURNING *
                        """,
                        (
                            display_id or (f"{resolved_cid}_{resolved_mid}" if resolved_mid is not None else str(task_id or "skipped")),
                            int(resolved_cid),
                            resolved_mid,
                            chat_title or "",
                            source_link or "",
                            safe_int(from_user_id),
                            fpath,
                            fpath,
                            int(total_size or 0),
                            reason,
                            extra_patch_json,
                        ),
                    )
                    r3 = cur.fetchone()
                    if r3:
                        row = r3
                        skipped_id = int(r3["id"])

                if skipped_id is not None and resolved_cid and resolved_mid is not None:
                    cur.execute(
                        """
                        DELETE FROM tgdown_tasks
                        WHERE chat_id = %s AND message_id = %s
                          AND status = 'skipped'
                          AND id <> %s
                        """,
                        (int(resolved_cid), int(resolved_mid), skipped_id),
                    )
            conn.commit()
            return self._row_to_record(row) if row else None

        return self._exec_with_retry(_op)

    def list_skipped(
        self,
        offset: int = 0,
        limit: int = 100,
        search: str = "",
        reason: str = "",
    ) -> Tuple[List[TaskRecord], int]:
        q = (search or "").strip()
        r_filter = (reason or "").strip()

        def _op(conn: Any) -> Tuple[List[TaskRecord], int]:
            where = "status = 'skipped'"
            params: List[Any] = []
            if r_filter:
                where += " AND skip_reason = %s"
                params.append(r_filter)
            if q:
                q_esc = q.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
                like = f"%{q_esc}%"
                where += (
                    " AND ("
                    "regexp_replace(COALESCE(file_name, ''), '^.*[/\\\\]', '') ILIKE %s ESCAPE '\\'"
                    " OR chat_title ILIKE %s ESCAPE '\\'"
                    " OR display_id ILIKE %s ESCAPE '\\'"
                    " OR skip_reason ILIKE %s ESCAPE '\\'"
                    " OR (CAST(chat_id AS TEXT) || '_' || COALESCE(CAST(message_id AS TEXT), '')) ILIKE %s ESCAPE '\\'"
                    " OR COALESCE(extra_data->'dedupe_meta'->'matched'->>'chat_title', '') ILIKE %s ESCAPE '\\'"
                    ")"
                )
                params.extend([like, like, like, like, like, like])

            with conn.cursor() as cur:
                cur.execute(f"SELECT COUNT(*) AS cnt FROM tgdown_tasks WHERE {where}", params)
                total = int(cur.fetchone()["cnt"])
                if limit and limit > 0:
                    cur.execute(
                        f"""
                        SELECT * FROM tgdown_tasks
                        WHERE {where}
                        ORDER BY skipped_at DESC NULLS LAST, id DESC
                        LIMIT %s OFFSET %s
                        """,
                        [*params, int(limit), max(0, int(offset))],
                    )
                else:
                    cur.execute(
                        f"""
                        SELECT * FROM tgdown_tasks
                        WHERE {where}
                        ORDER BY skipped_at DESC NULLS LAST, id DESC
                        OFFSET %s
                        """,
                        [*params, max(0, int(offset))],
                    )
                rows = cur.fetchall()
            return [self._row_to_record(r) for r in rows], total

        return self._exec_with_retry(_op)

    def count_skipped(self, reason: str = "") -> int:
        r_filter = (reason or "").strip()

        def _op(conn: Any) -> int:
            with conn.cursor() as cur:
                if r_filter:
                    cur.execute(
                        "SELECT COUNT(*) AS cnt FROM tgdown_tasks WHERE status = 'skipped' AND skip_reason = %s",
                        (r_filter,),
                    )
                else:
                    cur.execute("SELECT COUNT(*) AS cnt FROM tgdown_tasks WHERE status = 'skipped'")
                return int(cur.fetchone()["cnt"])

        return self._exec_with_retry(_op)

    def clear_skipped(self) -> int:
        """Delete ONLY status='skipped' audit rows; never touches tgdown_media_index or other tables."""
        def _op(conn: Any) -> int:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM tgdown_tasks WHERE status = 'skipped'")
                count = cur.rowcount
            conn.commit()
            return int(count)

        return self._exec_with_retry(_op, retry_once=False)

    def force_download_skipped(self, identifier: str) -> Optional[TaskRecord]:
        """Atomically transition a force_downloadable skipped task back to pending with bypass_dedupe=True."""
        def _op(conn: Any) -> Optional[TaskRecord]:
            try:
                with conn.cursor() as cur:
                    ids = self._resolve_matching_ids(cur, identifier, allowed_statuses=("skipped",))
                    if not ids:
                        return None
                    cur.execute(
                        """
                        WITH target AS (
                            SELECT id FROM tgdown_tasks
                            WHERE id = ANY(%s::bigint[]) AND status = 'skipped'
                              AND chat_id <> 0 AND message_id IS NOT NULL AND message_id > 0
                              AND COALESCE((extra_data->'dedupe_meta'->>'force_downloadable')::boolean, TRUE) = TRUE
                            ORDER BY skipped_at DESC NULLS LAST, id DESC
                            LIMIT 1
                            FOR UPDATE
                        )
                        UPDATE tgdown_tasks t
                        SET status = 'pending',
                            is_paused = FALSE,
                            paused_at = NULL,
                            skip_reason = '',
                            skipped_at = NULL,
                            extra_data = (
                                CASE
                                    WHEN jsonb_typeof(t.extra_data) = 'object' THEN t.extra_data
                                    ELSE '{}'::jsonb
                                END
                            ) || '{"bypass_dedupe": true, "force_download": true}'::jsonb,
                            created_at = NOW(),
                            updated_at = NOW()
                        FROM target
                        WHERE t.id = target.id
                        RETURNING t.*
                        """,
                        (ids,),
                    )
                    row = cur.fetchone()
                conn.commit()
                return self._row_to_record(row) if row else None
            except self._UniqueViolation:
                conn.rollback()
                logger.warning(
                    f"force_download_skipped refused for {identifier}: same (chat_id, message_id) already active"
                )
                return None

        return self._exec_with_retry(_op, retry_once=False)

    def recover_interrupted_tasks(self) -> int:
        """S-02 + S-03 crash recovery for PostgreSQL.
        - Remove leftover 'config' tasks
        - Leave transient 'retry' placeholders untouched
        - Mark batch/forward (or legacy range 'download' without msg_id) as 'interrupted'
        - Reset single-message fetching/downloading tasks to 'pending'
        Returns count of single-message tasks reset to 'pending'.
        """
        def _op(conn: Any) -> int:
            with conn.cursor() as cur:
                # 1. Remove leftover config tasks
                cur.execute(
                    "DELETE FROM tgdown_tasks WHERE task_type = 'config' AND status IN ('pending', 'fetching', 'downloading')"
                )
                # 2. Mark interrupted range batch / forward tasks
                cur.execute(
                    """
                    UPDATE tgdown_tasks
                    SET status = 'interrupted', updated_at = NOW()
                    WHERE status IN ('pending', 'fetching', 'downloading')
                      AND (
                          task_type IN ('batch_download', 'forward')
                          OR (task_type = 'download' AND message_id IS NULL)
                      )
                    """
                )
                batch_count = cur.rowcount
                # 3. Reset single-message fetching/downloading tasks back to pending
                cur.execute(
                    """
                    UPDATE tgdown_tasks
                    SET status = 'pending', updated_at = NOW()
                    WHERE status IN ('fetching', 'downloading')
                      AND task_type NOT IN ('config', 'retry', 'batch_download', 'forward')
                      AND message_id IS NOT NULL
                    """
                )
                single_count = cur.rowcount
            conn.commit()
            if single_count or batch_count:
                logger.info(
                    f"PostgresStorageBackend startup recovery: single reset to pending={single_count}, "
                    f"batch marked interrupted={batch_count}"
                )
            return int(single_count)

        return self._exec_with_retry(_op)

    # ------------------------------------------------------------------
    # Pause / Resume
    # ------------------------------------------------------------------

    def pause_task(self, identifier: str) -> bool:
        def _op(conn: Any) -> bool:
            with conn.cursor() as cur:
                ids = self._resolve_matching_ids(
                    cur,
                    identifier,
                    allowed_statuses=("pending", "fetching", "downloading"),
                )
                if not ids:
                    return False
                cur.execute(
                    """
                    UPDATE tgdown_tasks
                    SET is_paused = TRUE, paused_at = NOW(), updated_at = NOW()
                    WHERE id = ANY(%s::bigint[])
                      AND status IN ('pending', 'fetching', 'downloading')
                    """,
                    (ids,),
                )
                affected = cur.rowcount
            conn.commit()
            return affected > 0

        return self._exec_with_retry(_op)

    def resume_task(self, identifier: str) -> bool:
        def _op(conn: Any) -> bool:
            with conn.cursor() as cur:
                ids = self._resolve_matching_ids(
                    cur,
                    identifier,
                    allowed_statuses=("pending", "fetching", "downloading", "interrupted"),
                )
                if not ids:
                    return False
                cur.execute(
                    """
                    UPDATE tgdown_tasks
                    SET is_paused = FALSE, paused_at = NULL, updated_at = NOW()
                    WHERE id = ANY(%s::bigint[])
                      AND is_paused = TRUE
                    """,
                    (ids,),
                )
                affected = cur.rowcount
            conn.commit()
            return affected > 0

        return self._exec_with_retry(_op)

    def is_paused(self, identifier: str) -> bool:
        def _op(conn: Any) -> bool:
            with conn.cursor() as cur:
                ids = self._resolve_matching_ids(
                    cur,
                    identifier,
                    allowed_statuses=("pending", "fetching", "downloading"),
                )
                if not ids:
                    return False
                cur.execute(
                    """
                    SELECT 1 FROM tgdown_tasks
                    WHERE id = ANY(%s::bigint[])
                      AND is_paused = TRUE
                      AND status IN ('pending', 'fetching', 'downloading')
                    LIMIT 1
                    """,
                    (ids,),
                )
                return cur.fetchone() is not None

        return self._exec_with_retry(_op)

    def list_paused_identifiers(self) -> Set[str]:
        def _op(conn: Any) -> Set[str]:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT id, display_id, chat_id, message_id
                    FROM tgdown_tasks
                    WHERE is_paused = TRUE
                      AND status IN ('pending', 'fetching', 'downloading')
                    """
                )
                rows = cur.fetchall()
            out: Set[str] = set()
            for r in rows:
                if r.get("id") is not None:
                    out.add(str(r["id"]))
                if r.get("display_id"):
                    out.add(str(r["display_id"]))
                if r.get("chat_id") is not None and r.get("message_id") is not None:
                    out.add(f"{r['chat_id']}_{r['message_id']}")
            return out

        return self._exec_with_retry(_op)

    # ------------------------------------------------------------------
    # Queries & Pagination
    # ------------------------------------------------------------------

    def list_pending(self, offset: int = 0, limit: int = 100) -> Tuple[List[TaskRecord], int]:
        def _op(conn: Any) -> Tuple[List[TaskRecord], int]:
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) AS cnt FROM tgdown_tasks WHERE status = 'pending'")
                total = int(cur.fetchone()["cnt"])
                if limit and limit > 0:
                    cur.execute(
                        """
                        SELECT * FROM tgdown_tasks
                        WHERE status = 'pending'
                        ORDER BY created_at ASC, id ASC
                        LIMIT %s OFFSET %s
                        """,
                        (int(limit), max(0, int(offset))),
                    )
                else:
                    cur.execute(
                        """
                        SELECT * FROM tgdown_tasks
                        WHERE status = 'pending'
                        ORDER BY created_at ASC, id ASC
                        OFFSET %s
                        """,
                        (max(0, int(offset)),),
                    )
                rows = cur.fetchall()
            return [self._row_to_record(r) for r in rows], total

        return self._exec_with_retry(_op)

    def list_running(self) -> List[TaskRecord]:
        def _op(conn: Any) -> List[TaskRecord]:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT * FROM tgdown_tasks
                    WHERE status IN ('pending', 'fetching', 'downloading', 'interrupted')
                    ORDER BY created_at ASC, id ASC
                    """
                )
                rows = cur.fetchall()
            return [self._row_to_record(r) for r in rows]

        return self._exec_with_retry(_op)

    def list_active(self) -> List[TaskRecord]:
        def _op(conn: Any) -> List[TaskRecord]:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT * FROM tgdown_tasks
                    WHERE status IN ('fetching', 'downloading')
                    ORDER BY started_at DESC NULLS LAST, id DESC
                    """
                )
                rows = cur.fetchall()
            return [self._row_to_record(r) for r in rows]

        return self._exec_with_retry(_op)

    def list_completed(
        self,
        offset: int = 0,
        limit: int = 100,
        search: str = "",
    ) -> Tuple[List[TaskRecord], int]:
        q = (search or "").strip()

        def _op(conn: Any) -> Tuple[List[TaskRecord], int]:
            where = "status = 'completed'"
            params: List[Any] = []
            if q:
                q_esc = q.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
                like = f"%{q_esc}%"
                where += (
                    " AND ("
                    "regexp_replace(COALESCE(file_name, ''), '^.*[/\\\\]', '') ILIKE %s ESCAPE '\\'"
                    " OR regexp_replace(COALESCE(save_path, ''), '^.*[/\\\\]', '') ILIKE %s ESCAPE '\\'"
                    " OR chat_title ILIKE %s ESCAPE '\\'"
                    " OR display_id ILIKE %s ESCAPE '\\'"
                    " OR (CAST(chat_id AS TEXT) || '_' || COALESCE(CAST(message_id AS TEXT), '')) ILIKE %s ESCAPE '\\'"
                    ")"
                )
                params.extend([like, like, like, like, like])

            with conn.cursor() as cur:
                cur.execute(f"SELECT COUNT(*) AS cnt FROM tgdown_tasks WHERE {where}", params)
                total = int(cur.fetchone()["cnt"])
                if limit and limit > 0:
                    cur.execute(
                        f"""
                        SELECT * FROM tgdown_tasks
                        WHERE {where}
                        ORDER BY completed_at DESC NULLS LAST, id DESC
                        LIMIT %s OFFSET %s
                        """,
                        [*params, int(limit), max(0, int(offset))],
                    )
                else:
                    cur.execute(
                        f"""
                        SELECT * FROM tgdown_tasks
                        WHERE {where}
                        ORDER BY completed_at DESC NULLS LAST, id DESC
                        OFFSET %s
                        """,
                        [*params, max(0, int(offset))],
                    )
                rows = cur.fetchall()
            return [self._row_to_record(r) for r in rows], total

        return self._exec_with_retry(_op)

    def count_completed(self) -> int:
        def _op(conn: Any) -> int:
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) AS cnt FROM tgdown_tasks WHERE status = 'completed'")
                return int(cur.fetchone()["cnt"])

        return self._exec_with_retry(_op)

    def clear_completed(self) -> int:
        def _op(conn: Any) -> int:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM tgdown_tasks WHERE status = 'completed'")
                count = cur.rowcount
            conn.commit()
            return int(count)

        return self._exec_with_retry(_op, retry_once=False)

    def list_failed(self, offset: int = 0, limit: int = 200) -> Tuple[List[TaskRecord], int]:
        def _op(conn: Any) -> Tuple[List[TaskRecord], int]:
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) AS cnt FROM tgdown_tasks WHERE status = 'failed'")
                total = int(cur.fetchone()["cnt"])
                if limit and limit > 0:
                    cur.execute(
                        """
                        SELECT * FROM tgdown_tasks
                        WHERE status = 'failed'
                        ORDER BY failed_at DESC NULLS LAST, id DESC
                        LIMIT %s OFFSET %s
                        """,
                        (int(limit), max(0, int(offset))),
                    )
                else:
                    cur.execute(
                        """
                        SELECT * FROM tgdown_tasks
                        WHERE status = 'failed'
                        ORDER BY failed_at DESC NULLS LAST, id DESC
                        OFFSET %s
                        """,
                        (max(0, int(offset)),),
                    )
                rows = cur.fetchall()
            return [self._row_to_record(r) for r in rows], total

        return self._exec_with_retry(_op)

    def find_task(
        self,
        identifier: str,
        *,
        allowed_statuses: Optional[Sequence[str]] = None,
    ) -> Optional[TaskRecord]:
        def _op(conn: Any) -> Optional[TaskRecord]:
            with conn.cursor() as cur:
                ids = self._resolve_matching_ids(
                    cur, identifier, allowed_statuses=allowed_statuses
                )
                if not ids:
                    return None
                cur.execute(
                    "SELECT * FROM tgdown_tasks WHERE id = %s LIMIT 1",
                    (ids[0],),
                )
                row = cur.fetchone()
            return self._row_to_record(row) if row else None

        return self._exec_with_retry(_op)

    # ------------------------------------------------------------------
    # Deletes (Single & Batch)
    # ------------------------------------------------------------------

    def remove_bot_task(self, task_id: Any) -> bool:
        def _op(conn: Any) -> bool:
            with conn.cursor() as cur:
                ids = self._resolve_matching_ids(
                    cur,
                    str(task_id),
                    allowed_statuses=("pending", "fetching", "downloading", "interrupted"),
                )
                if not ids:
                    return False
                cur.execute(
                    """
                    DELETE FROM tgdown_tasks
                    WHERE id = ANY(%s::bigint[])
                      AND status IN ('pending', 'fetching', 'downloading', 'interrupted')
                    """,
                    (ids,),
                )
                removed = cur.rowcount > 0
            conn.commit()
            return removed

        return self._exec_with_retry(_op, retry_once=False)

    def batch_remove_bot_tasks(self, task_ids: List[Any]) -> int:
        if not task_ids:
            return 0

        def _op(conn: Any) -> int:
            total_deleted = 0
            with conn.cursor() as cur:
                for tid in task_ids:
                    ids = self._resolve_matching_ids(
                        cur,
                        str(tid),
                        allowed_statuses=("pending", "fetching", "downloading", "interrupted"),
                    )
                    if not ids:
                        continue
                    cur.execute(
                        """
                        DELETE FROM tgdown_tasks
                        WHERE id = ANY(%s::bigint[])
                          AND status IN ('pending', 'fetching', 'downloading', 'interrupted')
                        """,
                        (ids,),
                    )
                    total_deleted += cur.rowcount
            conn.commit()
            return int(total_deleted)

        return self._exec_with_retry(_op, retry_once=False)

    def delete_completed_by_chat_msg(self, chat_id: Any, msg_id: Any) -> bool:
        cid = safe_int(chat_id)
        mid = safe_int(msg_id)
        if cid is None or mid is None:
            return False

        def _op(conn: Any) -> bool:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    DELETE FROM tgdown_tasks
                    WHERE chat_id = %s AND message_id = %s AND status = 'completed'
                    """,
                    (cid, mid),
                )
                removed = cur.rowcount > 0
            conn.commit()
            return removed

        return self._exec_with_retry(_op, retry_once=False)

    def remove_failed(self, identifier: str) -> bool:
        def _op(conn: Any) -> bool:
            with conn.cursor() as cur:
                ids = self._resolve_matching_ids(
                    cur, identifier, allowed_statuses=("failed",)
                )
                if not ids:
                    return False
                cur.execute(
                    "DELETE FROM tgdown_tasks WHERE id = ANY(%s::bigint[]) AND status = 'failed'",
                    (ids,),
                )
                removed = cur.rowcount > 0
            conn.commit()
            return removed

        return self._exec_with_retry(_op, retry_once=False)

    def batch_delete_failed(self, identifiers: List[str]) -> int:
        if not identifiers:
            return 0

        def _op(conn: Any) -> int:
            total = 0
            with conn.cursor() as cur:
                for ident in identifiers:
                    ids = self._resolve_matching_ids(
                        cur, str(ident), allowed_statuses=("failed",)
                    )
                    if not ids:
                        continue
                    cur.execute(
                        "DELETE FROM tgdown_tasks WHERE id = ANY(%s::bigint[]) AND status = 'failed'",
                        (ids,),
                    )
                    total += cur.rowcount
            conn.commit()
            return int(total)

        return self._exec_with_retry(_op, retry_once=False)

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

        def _op(conn: Any) -> List[TaskRecord]:
            deleted: List[TaskRecord] = []
            with conn.cursor() as cur:
                for ident in identifiers:
                    s = str(ident).strip()
                    if not s:
                        continue
                    ids = self._resolve_matching_ids(
                        cur, s, allowed_statuses=allowed_statuses
                    )
                    if not ids:
                        continue
                    if allowed_statuses is not None:
                        cur.execute(
                            "DELETE FROM tgdown_tasks WHERE id = ANY(%s::bigint[]) AND status = ANY(%s::text[]) RETURNING *",
                            (ids, list(allowed_statuses)),
                        )
                    else:
                        cur.execute(
                            "DELETE FROM tgdown_tasks WHERE id = ANY(%s::bigint[]) RETURNING *",
                            (ids,),
                        )
                    rows = cur.fetchall()
                    for r in rows:
                        deleted.append(self._row_to_record(r))
            conn.commit()
            return deleted

        return self._exec_with_retry(_op, retry_once=False)

    # ------------------------------------------------------------------
    # Chat Title Cache
    # ------------------------------------------------------------------

    def set_chat_title(self, chat_id: Any, title: str) -> None:
        cid = safe_int(chat_id)
        if cid is None or not title:
            return

        def _op(conn: Any) -> None:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO tgdown_chat_meta (chat_id, chat_title, updated_at)
                    VALUES (%s, %s, NOW())
                    ON CONFLICT (chat_id)
                    DO UPDATE SET chat_title = EXCLUDED.chat_title, updated_at = NOW()
                    WHERE tgdown_chat_meta.chat_title IS DISTINCT FROM EXCLUDED.chat_title
                    """,
                    (cid, str(title)),
                )
            conn.commit()

        self._exec_with_retry(_op)

    def get_chat_title(self, chat_id: Any) -> str:
        cid = safe_int(chat_id)
        if cid is None:
            return str(chat_id)

        def _op(conn: Any) -> str:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT chat_title FROM tgdown_chat_meta WHERE chat_id = %s",
                    (cid,),
                )
                row = cur.fetchone()
            if row and row.get("chat_title"):
                return str(row["chat_title"])
            return str(chat_id)

        return self._exec_with_retry(_op)

    def get_all_chat_titles(self) -> Dict[str, str]:
        def _op(conn: Any) -> Dict[str, str]:
            with conn.cursor() as cur:
                cur.execute("SELECT chat_id, chat_title FROM tgdown_chat_meta")
                rows = cur.fetchall()
            return {str(r["chat_id"]): str(r["chat_title"]) for r in rows}

        return self._exec_with_retry(_op)
