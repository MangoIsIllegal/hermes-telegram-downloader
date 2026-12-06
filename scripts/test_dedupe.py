#!/usr/bin/env python3
"""Unit & contract tests for module/dedupe (Phase 1 PG-only + JSON fallback).

Covers:
- Matcher positive & negative cases (codes, episodes, resolutions, version tags, bad/garbage names)
- file_unique_id extraction across video/document/audio/animation/photo + media_group raw caption
- Exact file_unique_id hit -> duplicate_file
- Conservative low-quality version precheck: shadow_mode=True (log/allow) vs shadow_mode=False (skip)
- High-quality arrival -> upgrade_candidate (ALLOW + record tgdown_upgrade_candidates, never delete old)
- Inflight concurrency registry -> duplicate_inflight
- Protected forward exemption
- Fail-open on >precheck_timeout_ms timeout and store exceptions
- JsonDedupeStore atomic write & reload persistence (NO SQLite)
- Zero new hashing (partial_hash_key remains empty on writes, but existing partial_hash_key is queryable)
- Optional live PG contract check when TGDOWN_TEST_DATABASE_URL is set (InMemory otherwise)
"""

from __future__ import annotations

import json
import os
import sys
import tempfile
import time
import types
import unittest
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from module.dedupe import (
    DedupeConfig,
    DedupeReason,
    DedupeService,
    InMemoryDedupeStore,
    InflightRegistry,
    JsonDedupeStore,
    MediaCandidate,
    MediaIndexRecord,
    evaluate_version_match,
    extract_code_key,
    extract_episode_key,
    extract_file_unique_id,
    extract_media_candidate,
    extract_resolution_tag,
    extract_version_tag,
    normalize_title,
)


def _make_video_msg(
    *,
    chat_id=-100501,
    msg_id=10,
    chat_title="Cinema Hub",
    file_unique_id="AgAD_VID_1",
    file_name="SSIS-123 1080p.mp4",
    file_size=500 * 1024 * 1024,
    duration=3600,
    width=1920,
    height=1080,
    caption=None,
    media_group_id=None,
):
    video = types.SimpleNamespace(
        file_unique_id=file_unique_id,
        file_name=file_name,
        file_size=file_size,
        duration=duration,
        width=width,
        height=height,
    )
    chat = types.SimpleNamespace(id=chat_id, title=chat_title, username=None)
    return types.SimpleNamespace(
        id=msg_id,
        chat=chat,
        video=video,
        document=None,
        audio=None,
        animation=None,
        photo=None,
        voice=None,
        video_note=None,
        caption=caption,
        media_group_id=media_group_id,
    )


class TestMatcherPositiveNegative(unittest.TestCase):
    def test_code_episode_resolution_version_extraction(self):
        self.assertEqual(extract_code_key("SSIS-123 1080p.mp4"), "SSIS-123")
        self.assertEqual(extract_code_key("[FHD] JDMY007 第七集.mp4"), "JDMY-007")
        self.assertEqual(extract_code_key("FC2-PPV-1234567 4K.mp4"), "FC2-PPV-1234567")
        # Must NOT misclassify codecs/camera prefixes as codes
        self.assertEqual(extract_code_key("VID_20260724_100023.mp4"), "")
        self.assertEqual(extract_code_key("movie H265 1080p.mkv"), "")

        self.assertEqual(extract_episode_key("剧集 S01E02 1080p.mp4"), "S01E02")
        self.assertEqual(extract_episode_key("《凡人修仙传》 EP12.mp4"), "EP12")
        self.assertEqual(extract_episode_key("《凡人修仙传》 第七集.mp4"), "EP07")
        self.assertEqual(extract_episode_key("Part 2.mp4"), "PART2")

        self.assertEqual(extract_resolution_tag("foo.mp4", width=1920, height=1080), "1080p")
        self.assertEqual(extract_resolution_tag("foo 4K.mp4", width=0, height=0), "2160p")
        self.assertEqual(extract_version_tag("SSIS-123 中文字幕 无码破解.mp4"), "sub,uncensored")
        self.assertEqual(extract_version_tag("SSIS-123 1080p.mp4"), "")

    def test_garbage_names_normalize_to_empty(self):
        for bad in ("IMG_1234.mp4", "11月25日.mp4", "12345.mp4", "vdownload_999.mp4", "a.mp4"):
            self.assertEqual(normalize_title(bad), "", f"Expected empty normalized title for {bad}")

    def test_version_match_conservative_guards(self):
        existing_1080 = MediaIndexRecord(
            id=1,
            file_unique_id="AgAD_1080",
            chat_id=-100501,
            message_id=100,
            chat_title="HD Channel",
            media_type="video",
            raw_file_name="SSIS-123 1080p.mp4",
            derived_title="SSIS-123",
            normalized_title="ssis 123",
            code_key="SSIS-123",
            episode_key="",
            resolution_tag="1080p",
            version_tag="",
            file_size=800 * 1024 * 1024,
            duration_sec=3600,
            width=1920,
            height=1080,
            status="active",
        )

        # Positive: lower resolution 720p same code + same duration -> duplicate_version
        cand_720 = MediaCandidate(
            chat_id=-100502,
            message_id=200,
            media_type="video",
            file_unique_id="AgAD_720",
            raw_file_name="SSIS-123 720p.mp4",
            code_key="SSIS-123",
            resolution_tag="720p",
            file_size=400 * 1024 * 1024,
            duration_sec=3602,
            width=1280,
            height=720,
        )
        outcome, _ = evaluate_version_match(cand_720, existing_1080)
        self.assertEqual(outcome, "duplicate_version")

        # Negative 1: different version tag (中文字幕) -> MUST NOT match
        cand_sub = MediaCandidate(
            chat_id=-100502,
            message_id=201,
            media_type="video",
            file_unique_id="AgAD_SUB",
            code_key="SSIS-123",
            version_tag="sub",
            resolution_tag="720p",
            file_size=400 * 1024 * 1024,
            duration_sec=3600,
            width=1280,
            height=720,
        )
        self.assertEqual(evaluate_version_match(cand_sub, existing_1080)[0], "none")

        # Negative 2: different episode -> MUST NOT match
        cand_ep = MediaCandidate(
            chat_id=-100502,
            message_id=202,
            media_type="video",
            file_unique_id="AgAD_EP2",
            code_key="SSIS-123",
            episode_key="EP02",
            resolution_tag="720p",
            file_size=400 * 1024 * 1024,
            duration_sec=3600,
            width=1280,
            height=720,
        )
        self.assertEqual(evaluate_version_match(cand_ep, existing_1080)[0], "none")

        # Negative 3: missing duration or garbage title with no code -> MUST NOT match
        existing_garbage = MediaIndexRecord(
            id=2,
            chat_id=-100501,
            message_id=101,
            media_type="video",
            raw_file_name="IMG_9999.mp4",
            normalized_title="",
            code_key="",
            file_size=500 * 1024 * 1024,
            duration_sec=1800,
            width=1920,
            height=1080,
            status="active",
        )
        cand_garbage = MediaCandidate(
            chat_id=-100502,
            message_id=203,
            media_type="video",
            raw_file_name="IMG_8888.mp4",
            normalized_title="",
            code_key="",
            file_size=300 * 1024 * 1024,
            duration_sec=1800,
            width=1280,
            height=720,
        )
        self.assertEqual(evaluate_version_match(cand_garbage, existing_garbage)[0], "none")

        # Positive upgrade: 4K arriving after 1080p -> upgrade_candidate (NOT duplicate_version)
        cand_4k = MediaCandidate(
            chat_id=-100503,
            message_id=300,
            media_type="video",
            file_unique_id="AgAD_4K",
            code_key="SSIS-123",
            resolution_tag="2160p",
            file_size=1800 * 1024 * 1024,
            duration_sec=3600,
            width=3840,
            height=2160,
        )
        self.assertEqual(evaluate_version_match(cand_4k, existing_1080)[0], "upgrade_candidate")

    def test_file_unique_id_all_media_types_and_group_caption(self):
        for mtype in ("video", "document", "audio", "animation", "photo"):
            kwargs = {a: None for a in ("video", "document", "audio", "animation", "photo", "voice", "video_note")}
            kwargs[mtype] = types.SimpleNamespace(
                file_unique_id=f"UID_{mtype}",
                file_name=f"sample_{mtype}.bin" if mtype != "photo" else None,
                file_size=1024,
                duration=0,
                width=0,
                height=0,
            )
            msg = types.SimpleNamespace(
                id=1,
                chat=types.SimpleNamespace(id=-100501, title="Test"),
                caption=None,
                media_group_id="mg_1",
                **kwargs,
            )
            self.assertEqual(extract_file_unique_id(msg), f"UID_{mtype}")

        # Media group raw caption fallback via app.get_raw_caption_name
        fake_app = types.SimpleNamespace(
            naming=None,
            get_raw_caption_name=lambda cid, mgid: "#《仙逆》 EP05 1080p",
            get_caption_name=lambda cid, mgid: None,
        )
        bad_video_msg = _make_video_msg(file_name="IMG_0001.mp4", caption=None, media_group_id="mg_9")
        cand = extract_media_candidate(bad_video_msg, app=fake_app)
        self.assertIsNotNone(cand)
        self.assertIn("仙逆", cand.derived_title)
        self.assertEqual(cand.episode_key, "EP05")


class TestDedupeServiceFlows(unittest.TestCase):
    def test_exact_file_unique_id_and_partial_hash_read_only(self):
        store = InMemoryDedupeStore()
        svc = DedupeService(config=DedupeConfig(enabled=True, shadow_mode=True), store=store)
        try:
            # Seed index via record_download_completed (must write partial_hash_key == "")
            c1 = extract_media_candidate(_make_video_msg(chat_id=-100501, msg_id=1, file_unique_id="AgAD_EXACT"))
            saved = svc.record_download_completed(c1, save_path="/downloads/Cinema Hub/SSIS-123.mp4", save_root="/downloads")
            self.assertIsNotNone(saved)
            self.assertEqual(saved.partial_hash_key, "")

            # Exact file_unique_id hit -> skip duplicate_file
            c2 = extract_media_candidate(_make_video_msg(chat_id=-100502, msg_id=2, file_unique_id="AgAD_EXACT"))
            res = svc.precheck(c2)
            self.assertTrue(res.should_skip)
            self.assertEqual(res.reason, DedupeReason.DUPLICATE_FILE.value)
            self.assertTrue(res.force_downloadable)
            self.assertEqual(res.matched_record.chat_title, "Cinema Hub")

            # Exclusion override allows next precheck
            svc.record_force_exclusion(file_unique_id="AgAD_EXACT", chat_id=-100502, message_id=2)
            res_after_excl = svc.precheck(c2)
            self.assertFalse(res_after_excl.should_skip)
            self.assertEqual(res_after_excl.reason, DedupeReason.FORCE_DOWNLOAD.value)

            # Future Cron partial_hash_key is queryable without tgdown computing hashes
            store.upsert_media(MediaIndexRecord(
                file_unique_id="AgAD_CRON",
                chat_id=-100509,
                message_id=9,
                partial_hash_key="cron_ph_abc123",
                status="active",
            ))
            self.assertIsNotNone(store.find_by_partial_hash("cron_ph_abc123"))
        finally:
            svc.close()

    def test_low_quality_shadow_mode_vs_active_and_upgrade_candidate(self):
        store = InMemoryDedupeStore()
        svc_shadow = DedupeService(config=DedupeConfig(enabled=True, shadow_mode=True, min_size_mb=10), store=store)
        try:
            c_hd = extract_media_candidate(_make_video_msg(
                chat_id=-100501, msg_id=1, file_unique_id="AgAD_HD",
                file_name="SSIS-888 1080p.mp4", file_size=600 * 1024 * 1024,
                duration=3000, width=1920, height=1080,
            ))
            svc_shadow.record_download_completed(c_hd, save_path="/downloads/SSIS-888_1080p.mp4", save_root="/downloads")

            c_sd = extract_media_candidate(_make_video_msg(
                chat_id=-100502, msg_id=2, file_unique_id="AgAD_SD",
                file_name="SSIS-888 720p.mp4", file_size=300 * 1024 * 1024,
                duration=3001, width=1280, height=720,
            ))
            # Shadow mode=True -> ALLOW with shadow_hit=True
            r_shadow = svc_shadow.precheck(c_sd)
            self.assertFalse(r_shadow.should_skip)
            self.assertTrue(r_shadow.shadow_hit)
            self.assertEqual(r_shadow.shadow_reason, DedupeReason.DUPLICATE_VERSION.value)

            # Shadow mode=False -> SKIP duplicate_version
            svc_shadow.config.shadow_mode = False
            r_block = svc_shadow.precheck(c_sd)
            self.assertTrue(r_block.should_skip)
            self.assertEqual(r_block.reason, DedupeReason.DUPLICATE_VERSION.value)
            self.assertTrue(r_block.force_downloadable)

            # Higher-quality 4K -> ALLOW with reason=upgrade_candidate & records upgrade candidate
            c_4k = extract_media_candidate(_make_video_msg(
                chat_id=-100503, msg_id=3, file_unique_id="AgAD_4K",
                file_name="SSIS-888 2160p.mp4", file_size=1500 * 1024 * 1024,
                duration=3000, width=3840, height=2160,
            ))
            r_upg = svc_shadow.precheck(c_4k)
            self.assertFalse(r_upg.should_skip)
            self.assertEqual(r_upg.reason, DedupeReason.UPGRADE_CANDIDATE.value)
            self.assertIsNotNone(r_upg.upgrade_of)
            svc_shadow.record_download_completed(
                c_4k,
                save_path="/downloads/SSIS-888_2160p.mp4",
                save_root="/downloads",
                upgrade_of=r_upg.upgrade_of,
                match_reason=r_upg.match_detail,
            )
            upgs = store.list_upgrade_candidates(status="pending")
            self.assertEqual(len(upgs), 1)
            self.assertEqual(upgs[0].existing_file_unique_id, "AgAD_HD")
            self.assertEqual(upgs[0].new_file_unique_id, "AgAD_4K")
        finally:
            svc_shadow.close()

    def test_inflight_and_protected_forward_exemption(self):
        store = InMemoryDedupeStore()
        inflight = InflightRegistry()
        svc = DedupeService(config=DedupeConfig(enabled=True, protected_forward_exempt=True), store=store, inflight=inflight)
        try:
            c1 = extract_media_candidate(_make_video_msg(chat_id=-100501, msg_id=10, file_unique_id="AgAD_LIVE"))
            svc.register_inflight(c1, task_id=11, display_id="1206-11")

            # Another task for the same file_unique_id -> duplicate_inflight
            c2 = extract_media_candidate(_make_video_msg(chat_id=-100502, msg_id=20, file_unique_id="AgAD_LIVE"))
            r_inf = svc.precheck(c2, exclude_task_id=12)
            self.assertTrue(r_inf.should_skip)
            self.assertEqual(r_inf.reason, DedupeReason.DUPLICATE_INFLIGHT.value)
            self.assertFalse(r_inf.force_downloadable)

            # Same task itself (exclude_task_id=11) -> ALLOW
            self.assertFalse(svc.precheck(c1, exclude_task_id=11).should_skip)

            # Protected forward globally exempt even if duplicate/inflight
            self.assertFalse(svc.precheck(c2, is_protected_forward=True, exclude_task_id=12).should_skip)

            svc.unregister_inflight(c1, task_id=11)
            self.assertFalse(svc.precheck(c2, exclude_task_id=12).should_skip)
        finally:
            svc.close()

    def test_fail_open_on_timeout_and_exception(self):
        class _SlowStore(InMemoryDedupeStore):
            def is_excluded(self, **kwargs):
                time.sleep(0.35)
                return False

        class _BrokenStore(InMemoryDedupeStore):
            def is_excluded(self, **kwargs):
                raise RuntimeError("PG connection lost")

        cand = extract_media_candidate(_make_video_msg(file_unique_id="AgAD_FO"))
        svc_slow = DedupeService(config=DedupeConfig(enabled=True, precheck_timeout_ms=50), store=_SlowStore())
        try:
            t0 = time.monotonic()
            res = svc_slow.precheck(cand)
            elapsed_ms = (time.monotonic() - t0) * 1000
            self.assertFalse(res.should_skip)
            self.assertTrue(res.fail_open)
            self.assertLess(elapsed_ms, 300)
        finally:
            svc_slow.close()

        svc_broken = DedupeService(config=DedupeConfig(enabled=True), store=_BrokenStore())
        try:
            res2 = svc_broken.precheck(cand)
            self.assertFalse(res2.should_skip)
            self.assertTrue(res2.fail_open)
        finally:
            svc_broken.close()

    def test_json_fallback_atomic_write_and_reload(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            json_path = os.path.join(tmpdir, "dedupe_index.json")
            jstore = JsonDedupeStore(json_path)
            jstore.initialize()
            svc = DedupeService(config=DedupeConfig(enabled=True, json_fallback_path=json_path), store=jstore)
            try:
                cand = extract_media_candidate(_make_video_msg(file_unique_id="AgAD_JSON_1"))
                svc.record_download_completed(cand, save_path="/downloads/a.mp4", save_root="/downloads")
                svc.record_force_exclusion(file_unique_id="AgAD_EXCL_1", chat_id=-100501, message_id=99)
                self.assertTrue(os.path.isfile(json_path))
                # Ensure valid JSON (and no SQLite files created)
                with open(json_path, "r", encoding="utf-8") as f:
                    raw = json.load(f)
                self.assertEqual(len(raw["media_index"]), 1)
                self.assertEqual(len(raw["exclusions"]), 1)
                self.assertEqual([fn for fn in os.listdir(tmpdir) if fn.endswith((".db", ".sqlite", ".sqlite3"))], [])
            finally:
                svc.close()

            # Reload from disk into a fresh JsonDedupeStore
            jstore2 = JsonDedupeStore(json_path)
            jstore2.initialize()
            hit = jstore2.find_by_file_unique_id("AgAD_JSON_1")
            self.assertIsNotNone(hit)
            self.assertTrue(jstore2.is_excluded(file_unique_id="AgAD_EXCL_1"))


class TestPostgresDedupeOptionalContract(unittest.TestCase):
    """Runs against real PostgreSQL if TGDOWN_TEST_DATABASE_URL is provided; skips cleanly otherwise."""

    def test_pg_dedupe_store_if_configured(self):
        dsn = os.environ.get("TGDOWN_TEST_DATABASE_URL", "").strip()
        if not dsn:
            self.skipTest("TGDOWN_TEST_DATABASE_URL not set; InMemory/JSON contract verified above")
        from module.dedupe import PostgresDedupeStore
        from module.storage.pg_backend import PostgresStorageBackend

        pg = PostgresStorageBackend({"dsn": dsn, "auto_migrate": True})
        pg.initialize()
        try:
            pstore = PostgresDedupeStore(pg)
            pstore.initialize()
            svc = DedupeService(config=DedupeConfig(enabled=True), store=pstore)
            try:
                uid = f"AgAD_PG_{int(time.time() * 1000)}"
                cand = extract_media_candidate(_make_video_msg(file_unique_id=uid))
                svc.record_download_completed(cand, save_path="/downloads/pg.mp4", save_root="/downloads")
                res = svc.precheck(cand)
                self.assertTrue(res.should_skip)
                self.assertEqual(res.reason, DedupeReason.DUPLICATE_FILE.value)
            finally:
                svc.close()
        finally:
            pg.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
