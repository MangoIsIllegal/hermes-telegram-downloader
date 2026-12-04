"""PostgreSQL storage backend (PostgresStorageBackend).

Implements StorageBackend using psycopg (v3) + psycopg_pool.ConnectionPool with
pure parameterized SQL (no ORM) and runtime-loaded idempotent DDL (001_init.sql).

IMPORTANT: psycopg and psycopg_pool are lazily imported ONLY inside this module's
runtime methods so backend=file deployments without psycopg installed continue
to work without any import errors.
"""

from __future__ import annotations

import datetime as dt
import os
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Set, Tuple, TypeVar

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
            logger.info(f"PostgresStorageBackend ready: {self.safe_dsn_summary()}")
        except Exception:
            try:
                pool.close()
            except Exception:
                pass
            self._pool = None
            raise

    def _run_migrations(self) -> None:
        if not _INIT_SQL_PATH.is_file():
            raise StorageError(f"Migration SQL file not found: {_INIT_SQL_PATH}")
        sql_text = _INIT_SQL_PATH.read_text(encoding="utf-8")
        with self._pool.connection(timeout=float(self._cfg.get("connect_timeout", 5))) as conn:
            with conn.cursor() as cur:
                cur.execute(sql_text)
            conn.commit()
        logger.info(f"Applied idempotent PostgreSQL migration: {_INIT_SQL_PATH.name}")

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
            extra_data=extra,
            legacy_key=row.get("legacy_key"),
            created_at=_dt_to_ts(row.get("created_at")) or 0.0,
            started_at=_dt_to_ts(row.get("started_at")),
            completed_at=_dt_to_ts(row.get("completed_at")),
            failed_at=_dt_to_ts(row.get("failed_at")),
            paused_at=_dt_to_ts(row.get("paused_at")),
            updated_at=_dt_to_ts(row.get("updated_at")) or 0.0,
        )

    @staticmethod
    def _build_identifier_where(identifier: str) -> Tuple[str, List[Any]]:
        """Build parameterized WHERE clause matching id, display_id, or (chat_id, message_id)."""
        ident = str(identifier).strip()
        clauses: List[str] = []
        params: List[Any] = []

        id_int = safe_int(ident)
        if id_int is not None:
            clauses.append("id = %s")
            params.append(id_int)

        parsed_ckey = parse_composite_key(ident)
        if parsed_ckey is not None:
            clauses.append("(chat_id = %s AND message_id = %s)")
            params.extend([parsed_ckey[0], parsed_ckey[1]])

        clauses.append("display_id = %s")
        params.append(ident)

        clauses.append("extra_data->>'legacy_task_id' = %s")
        params.append(ident)

        return "(" + " OR ".join(clauses) + ")", params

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
        if status not in ("pending", "fetching", "downloading", "completed", "failed", "cancelled", "interrupted"):
            status = "pending"

        explicit_id = safe_int(task.id)
        if explicit_id is None and task.task_id is not None and str(task.task_id) != "":
            # Legacy non-int identifier (if any) stored in extra_data while PG assigns BIGSERIAL
            extra["legacy_task_id"] = str(task.task_id)

        def _op(conn: Any) -> Optional[TaskRecord]:
            try:
                with conn.cursor() as cur:
                    if replace_task_id is not None:
                        w_sql, w_params = self._build_identifier_where(str(replace_task_id))
                        cur.execute(
                            f"DELETE FROM tgdown_tasks WHERE {w_sql} AND status IN ('pending', 'fetching', 'downloading')",
                            w_params,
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
                        cur.execute(
                            """
                            SELECT setval(
                                pg_get_serial_sequence('tgdown_tasks', 'id'),
                                GREATEST((SELECT COALESCE(MAX(id), 1) FROM tgdown_tasks), 1),
                                TRUE
                            )
                            """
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
                logger.warning(
                    f"create_task skipped (unique constraint) chat={task.chat_id} msg={msg_id}: {uv}"
                )
                return None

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
        w_sql, w_params = self._build_identifier_where(str(task_id))

        def _op(conn: Any) -> None:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    UPDATE tgdown_tasks
                    SET status = 'downloading',
                        started_at = COALESCE(started_at, NOW()),
                        file_name = CASE WHEN %s <> '' THEN %s ELSE file_name END,
                        total_size = CASE WHEN %s > 0 THEN %s ELSE total_size END,
                        updated_at = NOW()
                    WHERE {w_sql}
                      AND status IN ('pending', 'fetching', 'downloading')
                    """,
                    [file_name, file_name, int(total_size or 0), int(total_size or 0), *w_params],
                )
            conn.commit()

        self._exec_with_retry(_op)

    def update_download_state(self, task_id: Any, state: str) -> None:
        if state not in ("pending", "fetching", "downloading", "interrupted", "cancelled"):
            return
        w_sql, w_params = self._build_identifier_where(str(task_id))

        def _op(conn: Any) -> None:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    UPDATE tgdown_tasks
                    SET status = %s,
                        started_at = CASE WHEN %s IN ('fetching', 'downloading') THEN COALESCE(started_at, NOW()) ELSE started_at END,
                        updated_at = NOW()
                    WHERE {w_sql}
                      AND status NOT IN ('completed', 'failed')
                    """,
                    [state, state, *w_params],
                )
            conn.commit()

        self._exec_with_retry(_op)

    def update_scan_cursor(self, task_id: Any, last_message_id: int) -> None:
        w_sql, w_params = self._build_identifier_where(str(task_id))

        def _op(conn: Any) -> None:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    UPDATE tgdown_tasks
                    SET last_message_id = GREATEST(last_message_id, %s),
                        updated_at = NOW()
                    WHERE {w_sql}
                    """,
                    [int(last_message_id), *w_params],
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
                updated = False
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
                        """,
                        (
                            fpath, fpath, fpath, fpath,
                            int(total_size or 0), int(total_size or 0),
                            chat_title or "", chat_title or "",
                            started_dt, completed_dt, tid_int,
                        ),
                    )
                    updated = cur.rowcount > 0

                # 2. Fallback: update active row matching (chat_id, message_id)
                if not updated and chat_id and msg_id is not None:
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
                        """,
                        (
                            display_id or "", display_id or "",
                            fpath, fpath, fpath, fpath,
                            int(total_size or 0), int(total_size or 0),
                            chat_title or "", chat_title or "",
                            started_dt, completed_dt,
                            int(chat_id), int(msg_id),
                        ),
                    )
                    updated = cur.rowcount > 0

                # 3. Insert new completed row (e.g. config chat / batch child message)
                if not updated and chat_id:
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
                        """,
                        (
                            display_id or (f"{chat_id}_{msg_id}" if msg_id is not None else str(task_id or "completed")),
                            int(chat_id),
                            msg_id,
                            chat_title or "",
                            fpath,
                            fpath,
                            int(total_size or 0),
                            started_dt,
                            started_dt,
                            completed_dt,
                        ),
                    )
            conn.commit()

        self._exec_with_retry(_op)

    def complete_bot_task(self, task_id: Any) -> None:
        w_sql, w_params = self._build_identifier_where(str(task_id))

        def _op(conn: Any) -> None:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    UPDATE tgdown_tasks
                    SET status = 'completed',
                        is_paused = FALSE,
                        completed_at = COALESCE(completed_at, NOW()),
                        updated_at = NOW()
                    WHERE {w_sql}
                      AND status IN ('pending', 'fetching', 'downloading')
                    """,
                    w_params,
                )
            conn.commit()

        self._exec_with_retry(_op)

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
    ) -> None:
        def _op(conn: Any) -> None:
            with conn.cursor() as cur:
                updated = False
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
                    updated = cur.rowcount > 0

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
                    updated = cur.rowcount > 0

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
            conn.commit()

        self._exec_with_retry(_op)

    def retry_failed(self, identifier: str) -> Optional[TaskRecord]:
        """Atomically transition a failed task directly back to pending (NO retry_ fake tasks)."""
        w_sql, w_params = self._build_identifier_where(identifier)

        def _op(conn: Any) -> Optional[TaskRecord]:
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        f"""
                        WITH target AS (
                            SELECT id FROM tgdown_tasks
                            WHERE {w_sql} AND status = 'failed'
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
                            created_at = NOW(),
                            updated_at = NOW()
                        FROM target
                        WHERE t.id = target.id
                        RETURNING t.*
                        """,
                        w_params,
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

    def recover_interrupted_tasks(self) -> int:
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
        w_sql, w_params = self._build_identifier_where(identifier)

        def _op(conn: Any) -> bool:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    UPDATE tgdown_tasks
                    SET is_paused = TRUE, paused_at = NOW(), updated_at = NOW()
                    WHERE {w_sql}
                      AND status IN ('pending', 'fetching', 'downloading')
                    """,
                    w_params,
                )
                affected = cur.rowcount
            conn.commit()
            return affected > 0

        return self._exec_with_retry(_op)

    def resume_task(self, identifier: str) -> bool:
        w_sql, w_params = self._build_identifier_where(identifier)

        def _op(conn: Any) -> bool:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    UPDATE tgdown_tasks
                    SET is_paused = FALSE, paused_at = NULL, updated_at = NOW()
                    WHERE {w_sql}
                      AND is_paused = TRUE
                    """,
                    w_params,
                )
                affected = cur.rowcount
            conn.commit()
            return affected > 0

        return self._exec_with_retry(_op)

    def is_paused(self, identifier: str) -> bool:
        w_sql, w_params = self._build_identifier_where(identifier)

        def _op(conn: Any) -> bool:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    SELECT 1 FROM tgdown_tasks
                    WHERE {w_sql}
                      AND is_paused = TRUE
                      AND status IN ('pending', 'fetching', 'downloading')
                    LIMIT 1
                    """,
                    w_params,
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
                like = f"%{q}%"
                where += (
                    " AND (file_name ILIKE %s OR save_path ILIKE %s OR chat_title ILIKE %s "
                    "OR display_id ILIKE %s OR (CAST(chat_id AS TEXT) || '_' || COALESCE(CAST(message_id AS TEXT), '')) ILIKE %s)"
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

    def find_task(self, identifier: str) -> Optional[TaskRecord]:
        w_sql, w_params = self._build_identifier_where(identifier)

        def _op(conn: Any) -> Optional[TaskRecord]:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    SELECT * FROM tgdown_tasks
                    WHERE {w_sql}
                    ORDER BY
                        CASE status
                            WHEN 'downloading' THEN 1
                            WHEN 'fetching' THEN 2
                            WHEN 'pending' THEN 3
                            WHEN 'failed' THEN 4
                            WHEN 'completed' THEN 5
                            ELSE 6
                        END,
                        updated_at DESC,
                        id DESC
                    LIMIT 1
                    """,
                    w_params,
                )
                row = cur.fetchone()
            return self._row_to_record(row) if row else None

        return self._exec_with_retry(_op)

    # ------------------------------------------------------------------
    # Deletes (Single & Batch)
    # ------------------------------------------------------------------

    def remove_bot_task(self, task_id: Any) -> bool:
        w_sql, w_params = self._build_identifier_where(str(task_id))

        def _op(conn: Any) -> bool:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    DELETE FROM tgdown_tasks
                    WHERE {w_sql}
                      AND status IN ('pending', 'fetching', 'downloading', 'interrupted')
                    """,
                    w_params,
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
                    w_sql, w_params = self._build_identifier_where(str(tid))
                    cur.execute(
                        f"""
                        DELETE FROM tgdown_tasks
                        WHERE {w_sql}
                          AND status IN ('pending', 'fetching', 'downloading', 'interrupted')
                        """,
                        w_params,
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
        w_sql, w_params = self._build_identifier_where(identifier)

        def _op(conn: Any) -> bool:
            with conn.cursor() as cur:
                cur.execute(
                    f"DELETE FROM tgdown_tasks WHERE {w_sql} AND status = 'failed'",
                    w_params,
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
                    w_sql, w_params = self._build_identifier_where(str(ident))
                    cur.execute(
                        f"DELETE FROM tgdown_tasks WHERE {w_sql} AND status = 'failed'",
                        w_params,
                    )
                    total += cur.rowcount
            conn.commit()
            return int(total)

        return self._exec_with_retry(_op, retry_once=False)

    def delete_task(self, identifier: str) -> Optional[TaskRecord]:
        deleted = self.batch_delete([identifier])
        return deleted[0] if deleted else None

    def batch_delete(self, identifiers: List[str]) -> List[TaskRecord]:
        if not identifiers:
            return []

        def _op(conn: Any) -> List[TaskRecord]:
            deleted: List[TaskRecord] = []
            with conn.cursor() as cur:
                for ident in identifiers:
                    s = str(ident).strip()
                    if not s:
                        continue
                    w_sql, w_params = self._build_identifier_where(s)
                    cur.execute(
                        f"DELETE FROM tgdown_tasks WHERE {w_sql} RETURNING *",
                        w_params,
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
