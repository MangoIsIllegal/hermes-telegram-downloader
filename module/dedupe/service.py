"""Fail-open DedupeService orchestrating precheck, inflight tracking, and post-download indexing."""

from __future__ import annotations

import concurrent.futures
import logging
import os
import time
from typing import Any, Optional

from module.dedupe.config import DedupeConfig
from module.dedupe.inflight import InflightRegistry
from module.dedupe.matcher import evaluate_version_match
from module.dedupe.models import (
    DedupeReason,
    DedupeResult,
    MediaCandidate,
    MediaIndexRecord,
    UpgradeCandidateRecord,
)
from module.dedupe.store import DedupeStore, JsonDedupeStore

try:
    from loguru import logger as _dedupe_logger
except ImportError:  # pragma: no cover
    _dedupe_logger = logging.getLogger("module.dedupe")  # type: ignore[assignment]

logger = _dedupe_logger


class DedupeService:
    """Thread-safe, fail-open deduplication orchestrator with hard precheck timeout."""

    def __init__(
        self,
        *,
        config: Optional[DedupeConfig] = None,
        store: Optional[DedupeStore] = None,
        fallback_store: Optional[JsonDedupeStore] = None,
        inflight: Optional[InflightRegistry] = None,
    ) -> None:
        self.config: DedupeConfig = config or DedupeConfig()
        self.store: Optional[DedupeStore] = store
        self.fallback_store: Optional[JsonDedupeStore] = fallback_store
        self.inflight: InflightRegistry = inflight or InflightRegistry()
        self._executor = concurrent.futures.ThreadPoolExecutor(
            max_workers=2,
            thread_name_prefix="dedupe_precheck",
        )

    def close(self) -> None:
        try:
            self._executor.shutdown(wait=False)
        except Exception:
            pass
        if self.store is not None:
            try:
                self.store.close()
            except Exception:
                pass
        if self.fallback_store is not None and self.fallback_store is not self.store:
            try:
                self.fallback_store.close()
            except Exception:
                pass

    def _active_store(self) -> Optional[DedupeStore]:
        return self.store or self.fallback_store

    def _run_with_timeout(self, fn, timeout_ms: int):
        timeout_sec = max(0.01, float(timeout_ms) / 1000.0)
        fut = self._executor.submit(fn)
        return fut.result(timeout=timeout_sec)

    def _precheck_sync(
        self,
        candidate: MediaCandidate,
        *,
        bypass_dedupe: bool = False,
        is_protected_forward: bool = False,
        exclude_task_id: Any = None,
    ) -> DedupeResult:
        if not self.config.enabled:
            return DedupeResult(action="allow", candidate=candidate)

        if is_protected_forward and self.config.protected_forward_exempt:
            return DedupeResult(action="allow", candidate=candidate)

        if bypass_dedupe:
            return DedupeResult(
                action="allow",
                reason=DedupeReason.FORCE_DOWNLOAD.value,
                candidate=candidate,
            )

        store = self._active_store()
        timeout_ms = int(self.config.precheck_timeout_ms or 100)

        # Check exclusions (forced download override)
        if store is not None:
            if store.is_excluded(
                file_unique_id=candidate.file_unique_id,
                chat_id=candidate.chat_id,
                message_id=candidate.message_id,
                timeout_ms=timeout_ms,
            ):
                return DedupeResult(
                    action="allow",
                    reason=DedupeReason.FORCE_DOWNLOAD.value,
                    candidate=candidate,
                )

            # 1. Exact file_unique_id match -> duplicate_file
            if candidate.file_unique_id:
                hit = store.find_by_file_unique_id(candidate.file_unique_id, timeout_ms=timeout_ms)
                if hit is not None:
                    return DedupeResult(
                        action="skip",
                        reason=DedupeReason.DUPLICATE_FILE.value,
                        match_detail=f"file_unique_id={candidate.file_unique_id}",
                        force_downloadable=True,
                        candidate=candidate,
                        matched_record=hit,
                    )

            # Optional read-only partial_hash_key lookup (if caller supplied one from external metadata)
            if candidate.partial_hash_key:
                ph_hit = store.find_by_partial_hash(candidate.partial_hash_key, timeout_ms=timeout_ms)
                if ph_hit is not None:
                    return DedupeResult(
                        action="skip",
                        reason=DedupeReason.DUPLICATE_FILE.value,
                        match_detail="partial_hash_key",
                        force_downloadable=True,
                        candidate=candidate,
                        matched_record=ph_hit,
                    )

            # 2. Conservative low-quality / version check (shadow_mode aware)
            candidates = store.find_candidates(candidate, limit=20, timeout_ms=timeout_ms)
            best_upgrade: Optional[MediaIndexRecord] = None
            best_upgrade_detail = ""
            for existing in candidates:
                outcome, detail = evaluate_version_match(
                    candidate,
                    existing,
                    min_size_bytes=self.config.min_size_bytes,
                )
                if outcome == "duplicate_version":
                    if self.config.shadow_mode:
                        logger.info(
                            f"[Dedupe shadow] would skip duplicate_version "
                            f"chat={candidate.chat_id} msg={candidate.message_id} "
                            f"({detail}) matched media_id={existing.id}"
                        )
                        return DedupeResult(
                            action="allow",
                            reason="",
                            shadow_hit=True,
                            shadow_reason=DedupeReason.DUPLICATE_VERSION.value,
                            match_detail=detail,
                            force_downloadable=False,
                            candidate=candidate,
                            matched_record=existing,
                        )
                    return DedupeResult(
                        action="skip",
                        reason=DedupeReason.DUPLICATE_VERSION.value,
                        match_detail=detail,
                        force_downloadable=True,
                        candidate=candidate,
                        matched_record=existing,
                    )
                if outcome == "upgrade_candidate" and best_upgrade is None:
                    best_upgrade = existing
                    best_upgrade_detail = detail

            if best_upgrade is not None:
                # 3. Still check inflight conflict before allowing upgrade download
                inflight_hit = self.inflight.find_conflict(
                    file_unique_id=candidate.file_unique_id,
                    chat_id=candidate.chat_id,
                    message_id=candidate.message_id,
                    exclude_task_id=exclude_task_id,
                )
                if inflight_hit is not None:
                    return DedupeResult(
                        action="skip",
                        reason=DedupeReason.DUPLICATE_INFLIGHT.value,
                        match_detail="inflight_conflict",
                        force_downloadable=False,
                        candidate=candidate,
                        matched_inflight=inflight_hit,
                    )
                return DedupeResult(
                    action="allow",
                    reason=DedupeReason.UPGRADE_CANDIDATE.value,
                    match_detail=best_upgrade_detail,
                    force_downloadable=False,
                    candidate=candidate,
                    upgrade_of=best_upgrade,
                )

        # 3. Inflight duplicate check (process-local)
        inflight_hit = self.inflight.find_conflict(
            file_unique_id=candidate.file_unique_id,
            chat_id=candidate.chat_id,
            message_id=candidate.message_id,
            exclude_task_id=exclude_task_id,
        )
        if inflight_hit is not None:
            return DedupeResult(
                action="skip",
                reason=DedupeReason.DUPLICATE_INFLIGHT.value,
                match_detail="inflight_conflict",
                force_downloadable=False,
                candidate=candidate,
                matched_inflight=inflight_hit,
            )

        # 4. Default ALLOW
        return DedupeResult(action="allow", candidate=candidate)

    def precheck(
        self,
        candidate: Optional[MediaCandidate],
        *,
        bypass_dedupe: bool = False,
        is_protected_forward: bool = False,
        exclude_task_id: Any = None,
    ) -> DedupeResult:
        """Execute fail-open precheck within `config.precheck_timeout_ms` hard deadline."""
        if candidate is None:
            return DedupeResult(action="allow")
        if not self.config.enabled:
            return DedupeResult(action="allow", candidate=candidate)
        if is_protected_forward and self.config.protected_forward_exempt:
            return DedupeResult(action="allow", candidate=candidate)
        if bypass_dedupe:
            return DedupeResult(
                action="allow",
                reason=DedupeReason.FORCE_DOWNLOAD.value,
                candidate=candidate,
            )

        timeout_ms = int(self.config.precheck_timeout_ms or 100)
        try:
            return self._run_with_timeout(
                lambda: self._precheck_sync(
                    candidate,
                    bypass_dedupe=bypass_dedupe,
                    is_protected_forward=is_protected_forward,
                    exclude_task_id=exclude_task_id,
                ),
                timeout_ms=timeout_ms,
            )
        except concurrent.futures.TimeoutError:
            logger.warning(
                f"Dedupe precheck timed out after {timeout_ms}ms "
                f"(chat={candidate.chat_id} msg={candidate.message_id}); fail-open ALLOW"
            )
            return DedupeResult(action="allow", candidate=candidate, fail_open=True)
        except Exception as exc:
            logger.warning(
                f"Dedupe precheck primary store failed ({exc}); trying fallback or fail-open ALLOW"
            )
            # If PG primary failed and JSON fallback is distinct, try fallback quickly (still fail-open)
            if self.fallback_store is not None and self.fallback_store is not self.store:
                try:
                    prev_store = self.store
                    self.store = self.fallback_store
                    try:
                        return self._precheck_sync(
                            candidate,
                            bypass_dedupe=bypass_dedupe,
                            is_protected_forward=is_protected_forward,
                            exclude_task_id=exclude_task_id,
                        )
                    finally:
                        self.store = prev_store
                except Exception as fb_exc:
                    logger.warning(f"Dedupe fallback precheck also failed ({fb_exc}); fail-open ALLOW")
            return DedupeResult(action="allow", candidate=candidate, fail_open=True)

    def register_inflight(
        self,
        candidate: Optional[MediaCandidate],
        *,
        task_id: Any,
        display_id: str = "",
    ) -> None:
        if candidate is None or not self.config.enabled:
            return
        try:
            self.inflight.register(
                task_id=task_id,
                file_unique_id=candidate.file_unique_id,
                chat_id=candidate.chat_id,
                message_id=candidate.message_id,
                display_id=display_id or candidate.display_id,
                chat_title=candidate.chat_title,
                file_name=candidate.raw_file_name or candidate.derived_title,
                file_size=candidate.file_size,
                duration_sec=candidate.duration_sec,
                width=candidate.width,
                height=candidate.height,
            )
        except Exception:
            pass

    def unregister_inflight(
        self,
        candidate: Optional[MediaCandidate] = None,
        *,
        task_id: Any = None,
    ) -> None:
        try:
            self.inflight.unregister(
                task_id=task_id,
                file_unique_id=candidate.file_unique_id if candidate else "",
                chat_id=candidate.chat_id if candidate else 0,
                message_id=candidate.message_id if candidate else None,
            )
        except Exception:
            pass

    def record_download_completed(
        self,
        candidate: Optional[MediaCandidate],
        *,
        save_path: str = "",
        save_root: str = "",
        actual_file_size: int = 0,
        upgrade_of: Optional[MediaIndexRecord] = None,
        match_reason: str = "",
    ) -> Optional[MediaIndexRecord]:
        """Persist completed download metadata into dedupe index (0 hashing, never deletes old files).

        Any write error is caught and logged; NEVER raises or affects download completion.
        """
        if candidate is None or not self.config.enabled:
            return None

        rel_path = candidate.rel_path or ""
        if save_path:
            if save_root:
                try:
                    rel_path = os.path.relpath(save_path, save_root).replace("\\", "/")
                except ValueError:
                    rel_path = save_path.replace("\\", "/")
            else:
                rel_path = save_path.replace("\\", "/")

        rec = MediaIndexRecord(
            file_unique_id=candidate.file_unique_id,
            chat_id=int(candidate.chat_id or 0),
            message_id=candidate.message_id,
            chat_title=candidate.chat_title,
            media_type=candidate.media_type,
            raw_file_name=candidate.raw_file_name or (os.path.basename(save_path) if save_path else ""),
            derived_title=candidate.derived_title,
            normalized_title=candidate.normalized_title,
            code_key=candidate.code_key,
            episode_key=candidate.episode_key,
            resolution_tag=candidate.resolution_tag,
            version_tag=candidate.version_tag,
            file_size=int(actual_file_size or candidate.file_size or 0),
            duration_sec=int(candidate.duration_sec or 0),
            width=int(candidate.width or 0),
            height=int(candidate.height or 0),
            status="active",
            rel_path=rel_path,
            partial_hash_key="",  # Phase 1: 0 new hashing
            task_id=candidate.task_id,
            display_id=candidate.display_id,
            created_at=time.time(),
            updated_at=time.time(),
        )

        saved: Optional[MediaIndexRecord] = None
        target_store = self._active_store()
        if target_store is not None:
            try:
                saved = target_store.upsert_media(rec)
            except Exception as exc:
                logger.warning(f"Dedupe record_download_completed failed on {target_store.backend_name}: {exc}")
                if self.fallback_store is not None and self.fallback_store is not target_store:
                    try:
                        saved = self.fallback_store.upsert_media(rec)
                        target_store = self.fallback_store
                    except Exception as fb_exc:
                        logger.warning(f"Dedupe record_download_completed fallback failed: {fb_exc}")
                        return None

        if upgrade_of is not None and target_store is not None:
            try:
                upg = UpgradeCandidateRecord(
                    existing_media_id=upgrade_of.id,
                    new_media_id=saved.id if saved else None,
                    existing_rel_path=upgrade_of.rel_path,
                    new_rel_path=rel_path,
                    existing_file_unique_id=upgrade_of.file_unique_id,
                    new_file_unique_id=rec.file_unique_id,
                    existing_chat_id=upgrade_of.chat_id,
                    existing_message_id=upgrade_of.message_id,
                    new_chat_id=rec.chat_id,
                    new_message_id=rec.message_id,
                    existing_width=upgrade_of.width,
                    existing_height=upgrade_of.height,
                    existing_file_size=upgrade_of.file_size,
                    existing_duration_sec=upgrade_of.duration_sec,
                    new_width=rec.width,
                    new_height=rec.height,
                    new_file_size=rec.file_size,
                    new_duration_sec=rec.duration_sec,
                    match_reason=match_reason or "upgrade_candidate",
                    status="pending",
                )
                target_store.add_upgrade_candidate(upg)
            except Exception as exc:
                logger.warning(f"Dedupe add_upgrade_candidate failed: {exc}")

        return saved

    def record_force_exclusion(
        self,
        *,
        file_unique_id: str = "",
        chat_id: int = 0,
        message_id: Optional[int] = None,
        reason: str = "force_download",
        created_by: str = "",
        task_id: Optional[int] = None,
    ) -> bool:
        """Write exclusion override on force_download so future runs won't re-block this item."""
        target_store = self._active_store()
        if target_store is None:
            return False
        try:
            return target_store.add_exclusion(
                file_unique_id=file_unique_id,
                chat_id=chat_id,
                message_id=message_id,
                reason=reason,
                created_by=created_by,
                task_id=task_id,
            )
        except Exception as exc:
            logger.warning(f"Dedupe add_exclusion failed on {target_store.backend_name}: {exc}")
            if self.fallback_store is not None and self.fallback_store is not target_store:
                try:
                    return self.fallback_store.add_exclusion(
                        file_unique_id=file_unique_id,
                        chat_id=chat_id,
                        message_id=message_id,
                        reason=reason,
                        created_by=created_by,
                        task_id=task_id,
                    )
                except Exception as fb_exc:
                    logger.warning(f"Dedupe add_exclusion fallback failed: {fb_exc}")
            return False
