#!/usr/bin/env python3
"""Web API & template contract tests for Phase 1 deduplication.

Covers:
- GET /get_skipped_list (offset/limit/search/reason + structured `dedupe` details)
- GET /get_skipped_count
- POST /force_download (CSRF guard, only allows skipped + force_downloadable, writes exclusion, moves to pending)
- POST /clear_skipped (CSRF guard, clears ONLY skipped audit, does NOT touch dedupe index or completed)
- POST /clear_completed does NOT clear skipped audit
- Existing /get_download_list, /get_completed_list, /get_pending_list, /get_failed_downloads keep old fields + optional `dedupe`
- WebUI index.html includes 5th「已跳过」tab, reason filter, and clear skipped modal
"""

from __future__ import annotations

import os
import sys
import tempfile
import unittest
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from module.dedupe import (
    DedupeConfig,
    DedupeService,
    InMemoryDedupeStore,
    MediaIndexRecord,
    set_dedupe_service,
    shutdown_dedupe,
)
from module.storage import TaskRecord, get_storage, init_storage, shutdown_storage
import module.web as web_mod


class TestWebDedupeContract(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        init_storage({"storage": {"backend": "file", "file": {"data_dir": self._tmpdir.name}}})
        self.dedupe_store = InMemoryDedupeStore()
        self.dedupe_svc = DedupeService(config=DedupeConfig(enabled=True), store=self.dedupe_store)
        set_dedupe_service(self.dedupe_svc)
        self.client = web_mod.get_flask_app().test_client()
        self.csrf_headers = {"X-Requested-With": "fetch"}

    def tearDown(self):
        shutdown_dedupe()
        shutdown_storage()
        self._tmpdir.cleanup()

    def test_skipped_list_count_filter_pagination_and_structured_details(self):
        st = get_storage()
        st.mark_skipped(
            101,
            chat_id=-100601,
            msg_id=11,
            display_id="1206-11",
            file_name="/downloads/movie_a.mp4",
            total_size=500 * 1024 * 1024,
            chat_title="Channel One",
            source_link="https://t.me/c/601/11",
            skip_reason="duplicate_file",
            dedupe_meta={
                "action": "skip",
                "reason": "duplicate_file",
                "force_downloadable": True,
                "current": {
                    "chat_id": -100601,
                    "chat_title": "Channel One",
                    "message_id": 11,
                    "file_unique_id": "AgAD_W1",
                    "width": 1920,
                    "height": 1080,
                    "resolution": "1920x1080 (1080p)",
                    "duration_sec": 1200,
                    "file_size": 500 * 1024 * 1024,
                },
                "matched": {
                    "chat_id": -100602,
                    "chat_title": "Archive Two",
                    "display_id": "1205-3",
                    "file_name": "orig_a.mp4",
                    "resolution": "1920x1080 (1080p)",
                },
            },
        )
        st.mark_skipped(
            102,
            chat_id=-100601,
            msg_id=12,
            display_id="1206-12",
            file_name="/downloads/movie_b.mp4",
            total_size=200 * 1024 * 1024,
            chat_title="Channel One",
            skip_reason="duplicate_inflight",
            dedupe_meta={
                "action": "skip",
                "reason": "duplicate_inflight",
                "force_downloadable": False,
            },
        )

        r_cnt = self.client.get("/get_skipped_count")
        self.assertEqual(r_cnt.status_code, 200)
        self.assertEqual(r_cnt.get_json()["total"], 2)

        r_cnt_dup = self.client.get("/get_skipped_count?reason=duplicate_file")
        self.assertEqual(r_cnt_dup.get_json()["total"], 1)

        # Paginated list + structured dedupe object
        r_page = self.client.get("/get_skipped_list?offset=0&limit=1")
        self.assertEqual(r_page.status_code, 200)
        body = r_page.get_json()
        self.assertEqual(body["total"], 2)
        self.assertEqual(len(body["tasks"]), 1)

        # Reason + search filter
        r_flt = self.client.get("/get_skipped_list?reason=duplicate_file&search=Archive")
        flt_body = r_flt.get_json()
        self.assertEqual(flt_body["total"], 1)
        item = flt_body["tasks"][0]
        self.assertEqual(item["skip_reason"], "duplicate_file")
        self.assertTrue(item["force_downloadable"])
        self.assertIsInstance(item["dedupe"], dict)
        self.assertEqual(item["dedupe"]["matched"]["chat_title"], "Archive Two")
        self.assertEqual(item["dedupe"]["current"]["resolution"], "1920x1080 (1080p)")

    def test_force_download_csrf_guard_validation_and_exclusion(self):
        st = get_storage()
        st.mark_skipped(
            201,
            chat_id=-100601,
            msg_id=21,
            display_id="1206-21",
            file_name="/downloads/dup.mp4",
            total_size=100 * 1024 * 1024,
            chat_title="Channel One",
            skip_reason="duplicate_file",
            dedupe_meta={
                "action": "skip",
                "reason": "duplicate_file",
                "force_downloadable": True,
                "current": {"file_unique_id": "AgAD_FORCE_ME"},
            },
        )
        st.mark_skipped(
            202,
            chat_id=-100601,
            msg_id=22,
            display_id="1206-22",
            file_name="/downloads/live.mp4",
            skip_reason="duplicate_inflight",
            dedupe_meta={"action": "skip", "reason": "duplicate_inflight", "force_downloadable": False},
        )

        # Missing CSRF header -> 403
        r_no_csrf = self.client.post("/force_download", json={"task_id": "1206-21"})
        self.assertEqual(r_no_csrf.status_code, 403)

        # Non-forceable reason -> 400
        r_non_force = self.client.post("/force_download", json={"task_id": "1206-22"}, headers=self.csrf_headers)
        self.assertEqual(r_non_force.status_code, 400)
        self.assertEqual(r_non_force.get_json()["code"], "0")

        # Non-existent / non-skipped task -> 404
        r_missing = self.client.post("/force_download", json={"task_id": "9999-99"}, headers=self.csrf_headers)
        self.assertEqual(r_missing.status_code, 404)

        # Valid force_download -> 200, writes exclusion, moves task to pending with bypass_dedupe=True
        r_ok = self.client.post("/force_download", json={"task_id": "1206-21"}, headers=self.csrf_headers)
        self.assertEqual(r_ok.status_code, 200)
        self.assertEqual(r_ok.get_json()["code"], "1")
        self.assertTrue(self.dedupe_store.is_excluded(file_unique_id="AgAD_FORCE_ME", chat_id=-100601, message_id=21))
        pending_rows, _ = st.list_pending()
        self.assertEqual(len(pending_rows), 1)
        self.assertTrue(pending_rows[0].extra_data.get("bypass_dedupe"))

    def test_clear_skipped_and_clear_completed_isolation_from_dedupe_index(self):
        st = get_storage()
        self.dedupe_store.upsert_media(MediaIndexRecord(
            file_unique_id="AgAD_IDX_KEEP",
            chat_id=-100601,
            message_id=1,
            status="active",
        ))
        st.mark_completed(
            None, chat_id=-100601, msg_id=1, display_id="1206-1",
            file_name="/downloads/c1.mp4", total_size=1234, chat_title="Chan",
        )
        st.mark_skipped(
            None, chat_id=-100601, msg_id=2, display_id="1206-2",
            file_name="/downloads/s1.mp4", skip_reason="duplicate_file",
            dedupe_meta={"reason": "duplicate_file", "force_downloadable": True},
        )

        # /clear_completed must NOT clear skipped audit or dedupe index
        r_cc = self.client.post("/clear_completed", headers=self.csrf_headers)
        self.assertEqual(r_cc.status_code, 200)
        self.assertEqual(r_cc.get_json()["cleared"], 1)
        self.assertEqual(st.count_skipped(), 1)
        self.assertEqual(self.dedupe_store.count_media(), 1)

        # /clear_skipped clears ONLY skipped audit and NEVER clears dedupe index
        r_cs = self.client.post("/clear_skipped", headers=self.csrf_headers)
        self.assertEqual(r_cs.status_code, 200)
        self.assertEqual(r_cs.get_json()["cleared"], 1)
        self.assertEqual(st.count_skipped(), 0)
        self.assertEqual(self.dedupe_store.count_media(), 1)
        self.assertIsNotNone(self.dedupe_store.find_by_file_unique_id("AgAD_IDX_KEEP"))

    def test_existing_endpoints_preserve_fields_and_support_optional_dedupe(self):
        st = get_storage()
        st.create_task(TaskRecord(
            task_id=301, display_id="1206-301", task_type="direct", status="pending",
            chat_id=-100601, message_id=31, chat_title="Chan",
            extra_data={"message_id": 31, "bypass_dedupe": True, "force_download": True, "file_unique_id": "AgAD_P1"},
        ))
        st.mark_completed(
            None, chat_id=-100601, msg_id=32, display_id="1206-302",
            file_name="/downloads/c32.mp4", total_size=5555, chat_title="Chan",
        )
        st.mark_failed(
            None, chat_id=-100601, msg_id=33, display_id="1206-303",
            file_name="/downloads/f33.mp4", error_message="timeout", total_size=100,
        )

        r_pend = self.client.get("/get_pending_list").get_json()
        self.assertEqual(r_pend["total"], 1)
        self.assertEqual(r_pend["tasks"][0]["task_id"], "301")
        self.assertEqual(r_pend["tasks"][0]["dedupe"]["reason"], "force_download")

        r_comp1 = self.client.get("/get_download_list?already_down=true").get_json()
        r_comp2 = self.client.get("/get_completed_list").get_json()
        self.assertEqual(r_comp1["total"], 1)
        self.assertEqual(r_comp2["total"], 1)
        self.assertEqual(r_comp1["tasks"][0]["filename"], "c32.mp4")

        r_fail = self.client.get("/get_failed_downloads").get_json()
        self.assertEqual(len(r_fail), 1)
        self.assertEqual(r_fail[0]["task_id"], "1206-303")

        # WebUI index.html renders with 5th Skipped tab and modal
        html = self.client.get("/").get_data(as_text=True)
        self.assertIn('data-tab="skipped"', html)
        self.assertIn('data-panel="skipped"', html)
        self.assertIn("skippedReasonFilter", html)
        self.assertIn("clearSkippedModalScrim", html)


if __name__ == "__main__":
    unittest.main(verbosity=2)
