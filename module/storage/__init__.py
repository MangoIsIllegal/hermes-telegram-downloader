"""Storage backend factory & lifecycle management.

Default backend is always 'file' when config omits 'storage' or sets backend='file'.
PostgreSQL driver (psycopg) is NEVER imported unless storage.backend == 'postgres'.
"""

from __future__ import annotations

import threading
import time
from typing import Any, Dict, Optional, Sequence, Tuple

from module.storage.base import (
    StorageBackend,
    StorageError,
    StorageStartupError,
    TaskRecord,
    logger,
    mask_pg_config,
)
from module.storage.file_backend import FileStorageBackend

_storage_lock = threading.RLock()
_storage_instance: Optional[StorageBackend] = None

# Startup retry schedule for postgres backend (2s -> 4s -> 8s)
_DEFAULT_PG_RETRY_DELAYS: Tuple[float, ...] = (2.0, 4.0, 8.0)


def _extract_storage_config(config: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    if not config or not isinstance(config, dict):
        return {}
    if "storage" in config and isinstance(config.get("storage"), dict):
        return dict(config["storage"])
    # Also accept a direct storage sub-dict (e.g. {"backend": "file", ...})
    if "backend" in config:
        return dict(config)
    return {}


def init_storage(
    config: Optional[Dict[str, Any]] = None,
    *,
    retry_delays: Optional[Sequence[float]] = None,
) -> StorageBackend:
    """Initialize global StorageBackend singleton from app config.

    - backend='file' (default): creates FileStorageBackend without importing pg_backend/psycopg.
    - backend='postgres': lazily imports PostgresStorageBackend and retries 3 times with
      exponential backoff (2s / 4s / 8s). Under on_startup_failure='fail_fast' (default),
      raises StorageStartupError so the process exits non-zero and compose restarts it.
    """
    global _storage_instance

    storage_cfg = _extract_storage_config(config)
    backend_name = str(storage_cfg.get("backend", "file") or "file").strip().lower()
    file_cfg = storage_cfg.get("file") if isinstance(storage_cfg.get("file"), dict) else {}
    data_dir = file_cfg.get("data_dir") or "./log"

    with _storage_lock:
        if _storage_instance is not None:
            try:
                _storage_instance.close()
            except Exception:
                pass
            _storage_instance = None

        if backend_name == "file":
            backend: StorageBackend = FileStorageBackend(data_dir=data_dir)
            backend.initialize()
            _storage_instance = backend
            logger.info(f"Storage initialized: backend=file (data_dir={backend.data_dir})")
            return backend

        if backend_name != "postgres":
            raise StorageStartupError(
                f"Unsupported storage.backend '{backend_name}'. Expected 'file' or 'postgres'."
            )

        # Lazy import: only reached when backend == 'postgres'
        from module.storage.pg_backend import PostgresStorageBackend

        pg_cfg = storage_cfg.get("postgres") if isinstance(storage_cfg.get("postgres"), dict) else {}
        on_failure = str(pg_cfg.get("on_startup_failure", "fail_fast") or "fail_fast").strip().lower()
        delays = tuple(_DEFAULT_PG_RETRY_DELAYS if retry_delays is None else retry_delays)
        max_attempts = 1 + len(delays)

        last_err: Optional[Exception] = None
        for attempt in range(1, max_attempts + 1):
            pg_backend = PostgresStorageBackend(pg_cfg)
            try:
                pg_backend.initialize()
                _storage_instance = pg_backend
                logger.info(f"Storage initialized: backend=postgres ({pg_backend.safe_dsn_summary()})")
                return pg_backend
            except Exception as exc:
                last_err = exc
                masked_dsn = mask_pg_config(pg_cfg)
                if attempt < max_attempts:
                    delay = float(delays[attempt - 1])
                    logger.warning(
                        f"PostgreSQL startup check failed (attempt {attempt}/{max_attempts}, "
                        f"target={masked_dsn}): {exc}. Retrying in {delay:g}s..."
                    )
                    if delay > 0:
                        time.sleep(delay)
                else:
                    logger.error(
                        f"PostgreSQL startup check failed after {max_attempts} attempts "
                        f"(target={masked_dsn}): {exc}"
                    )

        if on_failure in ("fallback_file", "fallback_to_file"):
            logger.warning(
                "storage.postgres.on_startup_failure=fallback_file: "
                f"falling back to FileStorageBackend (data_dir={data_dir})"
            )
            fallback: StorageBackend = FileStorageBackend(data_dir=data_dir)
            fallback.initialize()
            _storage_instance = fallback
            return fallback

        raise StorageStartupError(
            f"Failed to initialize PostgreSQL storage ({mask_pg_config(pg_cfg)}) "
            f"under on_startup_failure=fail_fast: {last_err}"
        ) from last_err


def get_storage() -> StorageBackend:
    """Return the active StorageBackend singleton (lazily defaults to FileStorageBackend)."""
    global _storage_instance
    with _storage_lock:
        if _storage_instance is None:
            backend = FileStorageBackend()
            backend.initialize()
            _storage_instance = backend
        return _storage_instance


def get_storage_backend_name() -> str:
    """Return active backend name ('file' or 'postgres')."""
    return get_storage().backend_name


def is_storage_initialized() -> bool:
    """Return True if init_storage() or get_storage() has created a backend."""
    with _storage_lock:
        return _storage_instance is not None


def shutdown_storage() -> None:
    """Gracefully close and reset the active storage backend."""
    global _storage_instance
    with _storage_lock:
        if _storage_instance is not None:
            try:
                _storage_instance.close()
            finally:
                _storage_instance = None


close_storage = shutdown_storage

__all__ = [
    "FileStorageBackend",
    "StorageBackend",
    "StorageError",
    "StorageStartupError",
    "TaskRecord",
    "close_storage",
    "get_storage",
    "get_storage_backend_name",
    "init_storage",
    "is_storage_initialized",
    "shutdown_storage",
]
