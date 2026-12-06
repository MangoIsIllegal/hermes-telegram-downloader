"""tgdown Phase 1 Deduplication module (PG-only index + JSON fallback, 0 new hashing)."""

from __future__ import annotations

import logging
import threading
from typing import Any, Dict, Optional

from module.dedupe.config import DedupeConfig
from module.dedupe.inflight import InflightRegistry
from module.dedupe.matcher import (
    evaluate_version_match,
    extract_code_key,
    extract_episode_key,
    extract_file_unique_id,
    extract_media_candidate,
    extract_media_object,
    extract_resolution_tag,
    extract_version_tag,
    normalize_title,
    resolution_tier_from_dims,
    resolve_candidate_display_name,
)
from module.dedupe.models import (
    FORCE_DOWNLOADABLE_REASONS,
    SKIP_REASONS,
    DedupeReason,
    DedupeResult,
    MediaCandidate,
    MediaIndexRecord,
    UpgradeCandidateRecord,
    format_resolution,
    reason_label,
)
from module.dedupe.service import DedupeService
from module.dedupe.store import (
    DedupeStore,
    InMemoryDedupeStore,
    JsonDedupeStore,
    PostgresDedupeStore,
)

try:
    from loguru import logger as _dedupe_logger
except ImportError:  # pragma: no cover
    _dedupe_logger = logging.getLogger("module.dedupe")  # type: ignore[assignment]

logger = _dedupe_logger

_dedupe_lock = threading.RLock()
_dedupe_service: Optional[DedupeService] = None


def _extract_dedupe_config(config: Optional[Any]) -> DedupeConfig:
    if isinstance(config, DedupeConfig):
        return config
    if isinstance(config, dict):
        if isinstance(config.get("dedupe"), (dict, DedupeConfig)):
            return DedupeConfig.from_dict(config["dedupe"])
        if any(k in config for k in ("enabled", "shadow_mode", "precheck_timeout_ms", "json_fallback_path")):
            return DedupeConfig.from_dict(config)
    return DedupeConfig()


def init_dedupe(
    config: Optional[Any] = None,
    *,
    storage: Optional[Any] = None,
    store: Optional[DedupeStore] = None,
) -> DedupeService:
    """Initialize global DedupeService singleton.

    - Uses PostgresDedupeStore when active storage backend is 'postgres'.
    - Always prepares JsonDedupeStore (at dedupe.json_fallback_path, inside ./log/)
      as fallback when PostgreSQL is unavailable or when storage.backend == 'file'.
    - Never uses SQLite.
    """
    global _dedupe_service

    cfg = _extract_dedupe_config(config)

    with _dedupe_lock:
        if _dedupe_service is not None:
            try:
                _dedupe_service.close()
            except Exception:
                pass
            _dedupe_service = None

        if store is not None:
            store.initialize()
            svc = DedupeService(config=cfg, store=store, fallback_store=None)
            _dedupe_service = svc
            logger.info(
                f"Dedupe initialized: backend={store.backend_name}, "
                f"enabled={cfg.enabled}, shadow_mode={cfg.shadow_mode}"
            )
            return svc

        fallback = JsonDedupeStore(cfg.json_fallback_path)
        try:
            fallback.initialize()
        except Exception as exc:
            logger.warning(f"JsonDedupeStore init warning ({cfg.json_fallback_path}): {exc}")

        eff_storage = storage
        if eff_storage is None:
            try:
                from module.storage import get_storage, is_storage_initialized
                if is_storage_initialized():
                    eff_storage = get_storage()
            except Exception:
                eff_storage = None

        primary: DedupeStore = fallback
        if eff_storage is not None and getattr(eff_storage, "backend_name", "") == "postgres":
            try:
                pg_store = PostgresDedupeStore(eff_storage)
                pg_store.initialize()
                primary = pg_store
            except Exception as exc:
                logger.warning(f"PostgresDedupeStore init failed, using JSON fallback: {exc}")
                primary = fallback

        svc = DedupeService(config=cfg, store=primary, fallback_store=fallback)
        _dedupe_service = svc
        logger.info(
            f"Dedupe initialized: backend={primary.backend_name}, "
            f"enabled={cfg.enabled}, shadow_mode={cfg.shadow_mode}, "
            f"timeout_ms={cfg.precheck_timeout_ms}"
        )
        return svc


def get_dedupe_service() -> DedupeService:
    """Return active global DedupeService singleton (lazily initializes if needed)."""
    global _dedupe_service
    with _dedupe_lock:
        if _dedupe_service is None:
            return init_dedupe()
        return _dedupe_service


def set_dedupe_service(service: Optional[DedupeService]) -> None:
    """Override global DedupeService (for tests)."""
    global _dedupe_service
    with _dedupe_lock:
        _dedupe_service = service


def shutdown_dedupe() -> None:
    """Close and reset global DedupeService singleton."""
    global _dedupe_service
    with _dedupe_lock:
        if _dedupe_service is not None:
            try:
                _dedupe_service.close()
            finally:
                _dedupe_service = None


__all__ = [
    "DedupeConfig",
    "DedupeReason",
    "DedupeResult",
    "DedupeService",
    "DedupeStore",
    "FORCE_DOWNLOADABLE_REASONS",
    "InMemoryDedupeStore",
    "InflightRegistry",
    "JsonDedupeStore",
    "MediaCandidate",
    "MediaIndexRecord",
    "PostgresDedupeStore",
    "SKIP_REASONS",
    "UpgradeCandidateRecord",
    "evaluate_version_match",
    "extract_code_key",
    "extract_episode_key",
    "extract_file_unique_id",
    "extract_media_candidate",
    "extract_media_object",
    "extract_resolution_tag",
    "extract_version_tag",
    "format_resolution",
    "get_dedupe_service",
    "init_dedupe",
    "normalize_title",
    "reason_label",
    "resolution_tier_from_dims",
    "resolve_candidate_display_name",
    "set_dedupe_service",
    "shutdown_dedupe",
]
