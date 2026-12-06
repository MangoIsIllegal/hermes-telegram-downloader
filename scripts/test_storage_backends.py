#!/usr/bin/env python3
"""Unit & contract test suite for module/storage (FileBackend & PostgresBackend).

Runs:
  1. Full behavioral contract tests on FileStorageBackend (always runs; stdlib-only capable).
  2. Facade compatibility tests (module/task_store.py, module/download_stat.py),
     M5 TaskNode counter-burn guard, config storage preservation, startup fail_fast /
     fallback_file policy, zero-psycopg-import check under backend=file, and
     scripts/migrate_json_to_pg.py --dry-run test.
  3. Full identical contract tests + PG concurrency & migration idempotency tests on
     PostgresStorageBackend when TGDOWN_TEST_DATABASE_URL is provided (skipped cleanly with exit 0 if unset).

Usage:
  python scripts/test_storage_backends.py
  TGDOWN_TEST_DATABASE_URL=postgresql://tgdown@127.0.0.1:5432/tgdown_test python scripts/test_storage_backends.py
"""

from __future__ import annotations

import concurrent.futures
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import types
import unittest
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from module.storage import (
    FileStorageBackend,
    StorageStartupError,
    TaskRecord,
    get_storage,
    get_storage_backend_name,
    init_storage,
    shutdown_storage,
)
from module.storage.base import mask_dsn, parse_seq_from_display


class StorageContractMixin:
    """Shared contract test suite executed identically against File and Postgres backends."""

    backend = None  # Provided by subclass

    def _new_backend_same_store(self):
        raise NotImplementedError

    def test_01_healthcheck_and_backend_name(self):
        hc = self.backend.healthcheck()
        self.assertTrue(hc["ok"], f"healthcheck failed: {hc}")
        self.assertEqual(hc["backend"], self.backend.backend_name)

    def test_02_counter_monotonic_and_concurrent(self):
        # Single-thread rollover & sync_min_seq
        d1 = self.backend.next_display_id("1204")
        d2 = self.backend.next_display_id("1204")
        self.assertEqual(d1, "1204-1")
        self.assertEqual(d2, "1204-2")
        self.backend.sync_min_seq("1204", 10)
        d3 = self.backend.next_display_id("1204")
        self.assertEqual(d3, "1204-11")
        # sync_min_seq must never decrease
        self.backend.sync_min_seq("1204", 3)
        d4 = self.backend.next_display_id("1204")
        self.assertEqual(d4, "1204-12")

        # Concurrent 20-thread stress test (zero duplicates!)
        def _grab(_):
            return self.backend.next_display_id("1205")

        with concurrent.futures.ThreadPoolExecutor(max_workers=20) as ex:
            results = list(ex.map(_grab, range(40)))
        self.assertEqual(len(set(results)), 40, f"Duplicate display IDs found: {results}")
        seqs = sorted(parse_seq_from_display(x) for x in results)
        self.assertEqual(seqs, list(range(1, 41)))

    def test_03_create_dedup_and_claim_fifo(self):
        # Insert config task (should be discarded by claim) + batch task (skipped) + missing-msg task (skipped)
        self.backend.create_task(TaskRecord(
            task_id=1, display_id="config-1", task_type="config", status="pending",
            chat_id=-1001, message_id=10, created_at=100.0,
        ))
        self.backend.create_task(TaskRecord(
            task_id=2, display_id="1204-1", task_type="batch_download", status="pending",
            chat_id=-1001, message_id=None, created_at=101.0,
        ))
        self.backend.create_task(TaskRecord(
            task_id=3, display_id="1204-2", task_type="download", status="pending",
            chat_id=-1001, message_id=None, created_at=102.0,
        ))

        # Insert 2 normal single-message tasks
        r1 = self.backend.create_task(TaskRecord(
            task_id=4, display_id="1204-3", task_type="direct", status="pending",
            chat_id=-100100, message_id=501, chat_title="Alpha", created_at=103.0,
        ))
        self.assertIsNotNone(r1)

        # Duplicate active (chat_id, message_id) MUST be rejected
        dup = self.backend.create_task(TaskRecord(
            task_id=5, display_id="1204-4", task_type="direct", status="pending",
            chat_id=-100100, message_id=501, created_at=104.0,
        ))
        self.assertIsNone(dup)

        r2 = self.backend.create_task(TaskRecord(
            task_id=6, display_id="1204-5", task_type="direct", status="pending",
            chat_id=-100100, message_id=502, chat_title="Alpha", created_at=105.0,
        ))
        self.assertIsNotNone(r2)

        # Pause r1 -> claim_next_pending must skip r1 and claim r2 (no head-of-line blocking)
        self.assertTrue(self.backend.pause_task(f"{r1.chat_id}_{r1.message_id}"))
        claimed = self.backend.claim_next_pending()
        self.assertIsNotNone(claimed)
        self.assertEqual(claimed.message_id, 502)
        self.assertEqual(claimed.status, "fetching")

        # No other unpaused consumable pending tasks left
        self.assertIsNone(self.backend.claim_next_pending())

        # Resume r1 -> now r1 is claimable
        self.assertTrue(self.backend.resume_task(f"{r1.chat_id}_{r1.message_id}"))
        claimed2 = self.backend.claim_next_pending()
        self.assertIsNotNone(claimed2)
        self.assertEqual(claimed2.message_id, 501)

    def test_04_lifecycle_downloading_completed_search_pagination(self):
        self.backend.set_chat_title(-100200, "Cinema Channel")
        self.assertEqual(self.backend.get_chat_title(-100200), "Cinema Channel")

        for i in range(1, 6):
            rec = self.backend.create_task(TaskRecord(
                task_id=10 + i,
                display_id=f"1204-{10 + i}",
                task_type="direct",
                status="pending",
                chat_id=-100200,
                message_id=1000 + i,
                chat_title="Cinema Channel",
                created_at=200.0 + i,
            ))
            self.assertIsNotNone(rec)
            self.backend.mark_downloading(rec.effective_task_id, file_name=f"/downloads/movie_{i}.mp4", total_size=1024 * i)
            self.backend.mark_completed(
                rec.effective_task_id,
                chat_id=-100200,
                msg_id=1000 + i,
                display_id=f"1204-{10 + i}",
                file_name=f"/downloads/movie_{i}.mp4",
                save_path=f"/downloads/movie_{i}.mp4",
                total_size=1024 * i,
                chat_title="Cinema Channel",
                start_time=200.0 + i,
                end_time=300.0 + i,
            )

        self.assertEqual(self.backend.count_completed(), 5)
        page1, total = self.backend.list_completed(offset=0, limit=2)
        self.assertEqual(total, 5)
        self.assertEqual(len(page1), 2)
        # Reverse chronological order (newest first)
        self.assertEqual(page1[0].message_id, 1005)
        self.assertEqual(page1[1].message_id, 1004)

        # Search by filename, chat_title, and display_id
        by_file, t1 = self.backend.list_completed(search="movie_3")
        self.assertEqual(t1, 1)
        self.assertEqual(by_file[0].message_id, 1003)

        by_chat, t2 = self.backend.list_completed(search="cinema")
        self.assertEqual(t2, 5)

        by_disp, t3 = self.backend.list_completed(search="1204-12")
        self.assertEqual(t3, 1)
        self.assertEqual(by_disp[0].message_id, 1002)

        # Clear completed
        cleared = self.backend.clear_completed()
        self.assertEqual(cleared, 5)
        self.assertEqual(self.backend.count_completed(), 0)

    def test_05_failed_retry_and_recovery(self):
        rec = self.backend.create_task(TaskRecord(
            task_id=21, display_id="1204-21", task_type="direct", status="downloading",
            chat_id=-100300, message_id=701, created_at=400.0,
        ))
        self.assertIsNotNone(rec)
        # Batch task running at crash time
        self.backend.create_task(TaskRecord(
            task_id=22, display_id="1204-22", task_type="batch_download", status="downloading",
            chat_id=-100300, message_id=None, created_at=401.0,
        ))

        # Simulated crash recovery: single-message downloading -> pending; batch -> interrupted
        reset_cnt = self.backend.recover_interrupted_tasks()
        self.assertEqual(reset_cnt, 1)
        pending_list, p_total = self.backend.list_pending()
        self.assertEqual(p_total, 1)
        self.assertEqual(pending_list[0].message_id, 701)

        # Mark failed -> list_failed -> retry_failed
        self.backend.mark_failed(
            rec.effective_task_id,
            chat_id=-100300,
            msg_id=701,
            display_id="1204-21",
            file_name="/downloads/bad.mp4",
            error_message="BadRequest: test error",
            total_size=500,
            source_link="https://t.me/c/300/701",
            from_user_id=999,
        )
        failed, f_total = self.backend.list_failed()
        self.assertEqual(f_total, 1)
        self.assertEqual(failed[0].error_message, "BadRequest: test error")

        retried = self.backend.retry_failed("1204-21")
        self.assertIsNotNone(retried)
        self.assertEqual(retried.status, "pending")
        self.assertEqual(retried.error_message, "")
        _, f_after = self.backend.list_failed()
        self.assertEqual(f_after, 0)

    def test_06_pause_and_chat_title_persist_across_restart(self):
        r = self.backend.create_task(TaskRecord(
            task_id=31, display_id="1204-31", task_type="direct", status="pending",
            chat_id=-100400, message_id=801, created_at=500.0,
        ))
        self.assertIsNotNone(r)
        self.backend.pause_task(f"{r.chat_id}_{r.message_id}")
        self.backend.set_chat_title(-100400, "Persistent Chat")

        # Re-open fresh backend instance pointing at the same store
        fresh = self._new_backend_same_store()
        try:
            self.assertTrue(fresh.is_paused(f"{r.chat_id}_{r.message_id}"))
            self.assertIn(f"{r.chat_id}_{r.message_id}", fresh.list_paused_identifiers())
            self.assertEqual(fresh.get_chat_title(-100400), "Persistent Chat")
        finally:
            fresh.close()

    def test_07_single_and_batch_delete_across_states(self):
        # Pending
        self.backend.create_task(TaskRecord(
            task_id=41, display_id="1204-41", task_type="direct", status="pending",
            chat_id=-100500, message_id=901, created_at=600.0,
        ))
        # Completed
        self.backend.mark_completed(
            42, chat_id=-100500, msg_id=902, display_id="1204-42",
            file_name="/downloads/c.mp4", save_path="/downloads/c.mp4", total_size=2048,
        )
        # Failed
        self.backend.mark_failed(
            None, chat_id=-100500, msg_id=903, display_id="1204-43",
            file_name="/downloads/f.mp4", error_message="err",
        )

        # find_task across states
        self.assertIsNotNone(self.backend.find_task("-100500_901"))
        self.assertIsNotNone(self.backend.find_task("-100500_902"))
        self.assertIsNotNone(self.backend.find_task("1204-43"))

        deleted = self.backend.batch_delete(["-100500_901", "-100500_902", "1204-43"])
        self.assertEqual(len(deleted), 3)
        self.assertIsNone(self.backend.find_task("-100500_901"))
        self.assertIsNone(self.backend.find_task("-100500_902"))
        self.assertIsNone(self.backend.find_task("1204-43"))

    def test_08_complete_bot_task_never_pollutes_completed(self):
        """S1: complete_bot_task must remove active tasks without writing status='completed'."""
        r_single = self.backend.create_task(TaskRecord(
            task_id=self.backend.next_task_id(),
            display_id="1205-1",
            task_type="direct",
            status="downloading",
            chat_id=-100600,
            message_id=101,
            created_at=700.0,
        ))
        r_batch = self.backend.create_task(TaskRecord(
            task_id=self.backend.next_task_id(),
            display_id="1205-2",
            task_type="batch_download",
            status="downloading",
            chat_id=-100600,
            message_id=None,
            created_at=701.0,
        ))
        self.assertIsNotNone(r_single)
        self.assertIsNotNone(r_batch)

        self.backend.complete_bot_task(r_single.effective_task_id)
        self.backend.complete_bot_task(r_batch.effective_task_id)

        self.assertEqual(self.backend.count_completed(), 0)
        comp_rows, comp_total = self.backend.list_completed()
        self.assertEqual(comp_total, 0)
        self.assertEqual(comp_rows, [])
        self.assertIsNone(self.backend.find_task(str(r_single.effective_task_id)))
        self.assertIsNone(self.backend.find_task(str(r_batch.effective_task_id)))

    def test_09_next_task_id_single_source_no_pk_collision(self):
        """S2: Interleaving id-less mark_completed/mark_failed with next_task_id never collides."""
        self.backend.mark_completed(
            None,
            chat_id=-100610,
            msg_id=1,
            display_id="1205-10",
            file_name="/downloads/c1.mp4",
            save_path="/downloads/c1.mp4",
            total_size=512,
        )
        self.backend.mark_failed(
            None,
            chat_id=-100610,
            msg_id=2,
            display_id="1205-11",
            file_name="/downloads/f2.mp4",
            error_message="boom",
        )
        tid1 = self.backend.next_task_id()
        tid2 = self.backend.next_task_id()
        self.assertGreater(tid2, tid1)

        rec1 = self.backend.create_task(TaskRecord(
            id=tid1, task_id=tid1, display_id="1205-12", task_type="direct",
            status="pending", chat_id=-100610, message_id=3, created_at=710.0,
        ))
        rec2 = self.backend.create_task(TaskRecord(
            id=tid2, task_id=tid2, display_id="1205-13", task_type="direct",
            status="pending", chat_id=-100610, message_id=4, created_at=711.0,
        ))
        self.assertIsNotNone(rec1)
        self.assertIsNotNone(rec2)
        self.assertEqual(rec1.effective_task_id, tid1)
        self.assertEqual(rec2.effective_task_id, tid2)

    def test_10_scoped_delete_and_pending_pause_resume(self):
        """S4 + M10: allowed_statuses prevents cross-state delete; resume by internal id unblocks pending."""
        # Create completed + pending for the SAME (chat_id, message_id) (re-download scenario)
        self.backend.mark_completed(
            None,
            chat_id=-100620,
            msg_id=201,
            display_id="1205-20",
            file_name="/downloads/old.mp4",
            save_path="/downloads/old.mp4",
            total_size=1000,
        )
        tid = self.backend.next_task_id()
        pending_rec = self.backend.create_task(TaskRecord(
            id=tid, task_id=tid, display_id="1205-21", task_type="direct",
            status="pending", chat_id=-100620, message_id=201, created_at=720.0,
        ))
        self.assertIsNotNone(pending_rec)

        # Delete ONLY completed record via allowed_statuses=('completed',)
        deleted = self.backend.batch_delete(["-100620_201"], allowed_statuses=("completed",))
        self.assertEqual(len(deleted), 1)
        self.assertEqual(deleted[0].status, "completed")
        self.assertEqual(self.backend.count_completed(), 0)
        # Active pending task MUST still exist!
        still_pending = self.backend.find_task(str(pending_rec.effective_task_id), allowed_statuses=("pending",))
        self.assertIsNotNone(still_pending)

        # Pause by composite key, then resume by internal task_id (M10 pending tab resume flow)
        self.assertTrue(self.backend.pause_task("-100620_201"))
        self.assertIsNone(self.backend.claim_next_pending())
        self.assertTrue(self.backend.resume_task(str(pending_rec.effective_task_id)))
        claimed = self.backend.claim_next_pending()
        self.assertIsNotNone(claimed)
        self.assertEqual(claimed.message_id, 201)

    def test_11_interleaved_next_task_id_never_rewinds_sequence(self):
        """Round4.1a #1: create_task(explicit_id=t1) after t2=next_task_id() must never rewind sequence."""
        t1 = self.backend.next_task_id()
        t2 = self.backend.next_task_id()
        self.assertGreater(t2, t1)

        rec1 = self.backend.create_task(TaskRecord(
            id=t1, task_id=t1, display_id="1205-31", task_type="direct",
            status="pending", chat_id=-100630, message_id=301, created_at=730.0,
        ))
        self.assertIsNotNone(rec1)
        self.assertEqual(rec1.effective_task_id, t1)

        t3 = self.backend.next_task_id()
        self.assertGreater(t3, t2, f"Sequence rewound: t1={t1}, t2={t2}, t3={t3}")

        rec2 = self.backend.create_task(TaskRecord(
            id=t2, task_id=t2, display_id="1205-32", task_type="direct",
            status="pending", chat_id=-100630, message_id=302, created_at=731.0,
        ))
        rec3 = self.backend.create_task(TaskRecord(
            id=t3, task_id=t3, display_id="1205-33", task_type="direct",
            status="pending", chat_id=-100630, message_id=303, created_at=732.0,
        ))
        self.assertIsNotNone(rec2)
        self.assertIsNotNone(rec3)
        self.assertEqual(rec2.effective_task_id, t2)
        self.assertEqual(rec3.effective_task_id, t3)

    def test_12_update_extra_data_contract(self):
        """P0-2 + P2-1: StorageBackend.update_extra_data merges extra_data on active tasks only."""
        from module.storage.base import StorageBackend

        self.assertTrue(isinstance(self.backend, StorageBackend))
        self.assertTrue(callable(getattr(self.backend, "update_extra_data", None)))

        tid = self.backend.next_task_id()
        rec = self.backend.create_task(TaskRecord(
            id=tid,
            task_id=tid,
            display_id="1205-91",
            task_type="direct",
            status="pending",
            chat_id=-100640,
            message_id=401,
            created_at=740.0,
            extra_data={"message_id": 401, "task_id_display": "1205-91"},
        ))
        self.assertIsNotNone(rec)

        # Merge by internal id + idempotency
        self.backend.update_extra_data(tid, {"reply_message_id": 123, "reply_chat_id": 456})
        self.backend.update_extra_data(tid, {"reply_message_id": 123, "reply_chat_id": 456})
        found = self.backend.find_task(str(tid), allowed_statuses=("pending",))
        self.assertIsNotNone(found)
        self.assertEqual(found.extra_data.get("reply_message_id"), 123)
        self.assertEqual(found.extra_data.get("reply_chat_id"), 456)
        self.assertEqual(found.extra_data.get("message_id"), 401)

        # Merge by display_id on active task
        self.backend.update_extra_data("1205-91", {"source_chat_title": "Test Group"})
        found2 = self.backend.find_task(str(tid), allowed_statuses=("pending",))
        self.assertIsNotNone(found2)
        self.assertEqual(found2.extra_data.get("source_chat_title"), "Test Group")
        self.assertEqual(found2.extra_data.get("reply_message_id"), 123)

    def test_13_mark_failed_and_retry_preserve_reply_card(self):
        tid = self.backend.next_task_id()
        did = self.backend.next_display_id("1206")
        created = self.backend.create_task(TaskRecord(
            task_id=tid,
            display_id=did,
            task_type="direct",
            status="pending",
            chat_id=-100888,
            message_id=88,
            from_user_id=9001,
            extra_data={
                "message_id": 88,
                "task_id_display": did,
                "reply_message_id": 5001,
                "reply_chat_id": 9001,
            },
        ))
        self.assertIsNotNone(created)

        self.backend.mark_failed(
            tid,
            chat_id=-100888,
            msg_id=88,
            display_id=did,
            file_name="clip.mp4",
            error_message="network reset",
            from_user_id=9001,
        )
        failed_rec = self.backend.find_task(did, allowed_statuses=("failed",))
        self.assertIsNotNone(failed_rec)
        self.assertEqual(failed_rec.extra_data.get("reply_message_id"), 5001)
        self.assertEqual(failed_rec.extra_data.get("reply_chat_id"), 9001)
        legacy = failed_rec.to_legacy_failed_dict()
        self.assertEqual(legacy.get("reply_message_id"), 5001)
        self.assertEqual(legacy.get("reply_chat_id"), 9001)

        retried = self.backend.retry_failed(did)
        self.assertIsNotNone(retried)
        self.assertEqual(retried.extra_data.get("reply_message_id"), 5001)
        self.assertEqual(retried.extra_data.get("reply_chat_id"), 9001)
        self.assertTrue(retried.extra_data.get("bypass_dedupe"))

    def test_14_skipped_audit_clear_isolation_and_force_download(self):
        # 1. Create active task, mark skipped -> complete_bot_task MUST NOT delete skipped audit
        rec = self.backend.create_task(TaskRecord(
            task_id=self.backend.next_task_id(),
            display_id="1206-801",
            task_type="direct",
            status="pending",
            chat_id=-100801,
            message_id=101,
            chat_title="Source Alpha",
            extra_data={"reply_message_id": 5001, "reply_chat_id": 9001, "file_unique_id": "AgAD_SKIP_1"},
        ))
        self.assertIsNotNone(rec)
        skipped_rec = self.backend.mark_skipped(
            rec.effective_task_id,
            chat_id=-100801,
            msg_id=101,
            display_id="1206-801",
            file_name="/downloads/dup_movie.mp4",
            total_size=50_000_000,
            chat_title="Source Alpha",
            source_link="https://t.me/c/801/101",
            from_user_id=9001,
            skip_reason="duplicate_file",
            dedupe_meta={
                "action": "skip",
                "reason": "duplicate_file",
                "force_downloadable": True,
                "current": {"file_unique_id": "AgAD_SKIP_1", "chat_title": "Source Alpha"},
                "matched": {"chat_title": "Archive Beta", "display_id": "1205-12"},
            },
            reply_message_id=5001,
            reply_chat_id=9001,
        )
        self.assertIsNotNone(skipped_rec)
        self.assertEqual(skipped_rec.status, "skipped")
        self.assertEqual(skipped_rec.skip_reason, "duplicate_file")

        # complete_bot_task must NOT physically delete skipped audit record
        self.backend.complete_bot_task(rec.effective_task_id)
        self.assertEqual(self.backend.count_skipped(), 1)
        self.assertEqual(self.backend.count_completed(), 0)
        failed_rows, _ = self.backend.list_failed()
        self.assertEqual(len(failed_rows), 0)

        # 2. Add a non-forceable skipped item (duplicate_inflight) + completed item
        self.backend.mark_skipped(
            None,
            chat_id=-100801,
            msg_id=102,
            display_id="1206-802",
            file_name="/downloads/inflight_vid.mp4",
            total_size=20_000_000,
            chat_title="Source Alpha",
            skip_reason="duplicate_inflight",
            dedupe_meta={
                "action": "skip",
                "reason": "duplicate_inflight",
                "force_downloadable": False,
            },
        )
        self.backend.mark_completed(
            None,
            chat_id=-100801,
            msg_id=103,
            display_id="1206-803",
            file_name="/downloads/ok_vid.mp4",
            total_size=10_000_000,
            chat_title="Source Alpha",
        )

        # Filtering by reason and search
        self.assertEqual(self.backend.count_skipped(), 2)
        self.assertEqual(self.backend.count_skipped(reason="duplicate_file"), 1)
        dup_rows, dup_total = self.backend.list_skipped(reason="duplicate_file", search="Archive Beta")
        self.assertEqual(dup_total, 1)
        self.assertEqual(dup_rows[0].display_id, "1206-801")

        # clear_completed must NOT clear skipped
        cleared_comp = self.backend.clear_completed()
        self.assertEqual(cleared_comp, 1)
        self.assertEqual(self.backend.count_skipped(), 2)

        # Restart persistence: reload same store and verify skipped + force_download survive
        reloaded = self._new_backend_same_store()
        try:
            self.assertEqual(reloaded.count_skipped(), 2)
            # Non-forceable item MUST be rejected
            self.assertIsNone(reloaded.force_download_skipped("1206-802"))
            # Forceable item transitions to pending with bypass_dedupe=True & preserves card info
            forced = reloaded.force_download_skipped("1206-801")
            self.assertIsNotNone(forced)
            self.assertEqual(forced.status, "pending")
            self.assertTrue(forced.extra_data.get("bypass_dedupe"))
            self.assertTrue(forced.extra_data.get("force_download"))
            self.assertEqual(forced.extra_data.get("reply_message_id"), 5001)
            self.assertEqual(forced.extra_data.get("reply_chat_id"), 9001)
            # Second force-download on same item is rejected (already moved out of skipped)
            self.assertIsNone(reloaded.force_download_skipped("1206-801"))
            self.assertEqual(reloaded.count_skipped(), 1)

            # clear_skipped deletes ONLY remaining skipped audit, leaving pending untouched
            cleared_skip = reloaded.clear_skipped()
            self.assertEqual(cleared_skip, 1)
            self.assertEqual(reloaded.count_skipped(), 0)
            pending_rows, pending_total = reloaded.list_pending()
            self.assertGreaterEqual(pending_total, 1)
        finally:
            reloaded.close()


class TestFileBackend(StorageContractMixin, unittest.TestCase):
    """Contract + file-specific tests for FileStorageBackend."""

    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.data_dir = self._tmpdir.name
        self.backend = FileStorageBackend(data_dir=self.data_dir)
        self.backend.initialize()

    def tearDown(self):
        self.backend.close()
        self._tmpdir.cleanup()

    def _new_backend_same_store(self):
        b = FileStorageBackend(data_dir=self.data_dir)
        b.initialize()
        return b

    def test_file_layout_exact_four_json_files(self):
        self.backend.next_display_id("1204")
        self.backend.create_task(TaskRecord(
            task_id=101, display_id="1204-1", task_type="direct", status="pending",
            chat_id=-100999, message_id=11,
        ))
        self.backend.pause_task("-100999_11")
        self.backend.mark_completed(
            None, chat_id=-100999, msg_id=12, display_id="1204-2",
            file_name="/downloads/ok.mp4", total_size=999,
        )
        for fname in ("bot_tasks.json", "download_history.json", "paused_tasks.json", "task_counter.json"):
            p = os.path.join(self.data_dir, fname)
            self.assertTrue(os.path.isfile(p), f"Missing expected JSON file: {fname}")
            with open(p, "r", encoding="utf-8") as f:
                data = json.load(f)
            self.assertIsNotNone(data)

        with open(os.path.join(self.data_dir, "download_history.json"), "r", encoding="utf-8") as f:
            hist = json.load(f)
        self.assertIn("completed", hist)
        self.assertIn("failed", hist)
        self.assertIn("skipped", hist)
        self.assertIn("chat_titles", hist)

        with open(os.path.join(self.data_dir, "task_counter.json"), "r", encoding="utf-8") as f:
            cnt = json.load(f)
        self.assertEqual(cnt, {"date": "1204", "seq": 1, "last_task_id": 101})

    def test_file_concurrent_rw_and_batch_delete_stress(self):
        errors = []

        def _writer(tid: int):
            try:
                for j in range(10):
                    msg_id = tid * 100 + j
                    self.backend.create_task(TaskRecord(
                        task_id=msg_id, display_id=self.backend.next_display_id("1206"),
                        task_type="direct", status="pending", chat_id=-100777, message_id=msg_id,
                    ))
                    self.backend.list_pending(offset=0, limit=50)
                    self.backend.mark_completed(
                        msg_id, chat_id=-100777, msg_id=msg_id,
                        file_name=f"/downloads/f_{msg_id}.mp4", total_size=100,
                    )
            except Exception as e:
                errors.append(e)

        threads = [threading.Thread(target=_writer, args=(i,)) for i in range(1, 6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        self.assertEqual(errors, [], f"Concurrent errors: {errors}")
        self.assertEqual(self.backend.count_completed(), 50)


class TestFactoryFacadesAndMigration(unittest.TestCase):
    """Tests for factory policies, zero-psycopg import under file, facades, M5, and migration dry-run."""

    def tearDown(self):
        shutdown_storage()

    def test_default_file_does_not_import_psycopg(self):
        # The PG integration tests in this same process pre-import psycopg, so compare
        # against the pre-existing set: the file backend must not import any NEW psycopg module.
        def _psycopg_mods():
            return {m for m in sys.modules if m == "psycopg" or m.startswith("psycopg.")}

        before = _psycopg_mods()
        with tempfile.TemporaryDirectory() as tmp:
            b = init_storage({"storage": {"backend": "file", "file": {"data_dir": tmp}}})
            self.assertEqual(b.backend_name, "file")
            self.assertEqual(get_storage_backend_name(), "file")
            self.assertEqual(_psycopg_mods() - before, set())

            # Also verify omitted storage section defaults to file (isolate cwd so ./log is never touched)
            orig_cwd = os.getcwd()
            try:
                os.chdir(tmp)
                b2 = init_storage({})
                self.assertEqual(b2.backend_name, "file")
                self.assertEqual(_psycopg_mods() - before, set())
                shutdown_storage()
            finally:
                os.chdir(orig_cwd)

    def test_dsn_masking(self):
        sample_uri = "postgresql://tgdown:" + "SuperSecret123" + "@127.0.0.1:5432/tgdown"
        expected_uri = "postgresql://tgdown:" + "***" + "@127.0.0.1:5432/tgdown"
        self.assertEqual(mask_dsn(sample_uri), expected_uri)
        self.assertNotIn("SuperSecret123", mask_dsn("host=127.0.0.1 password=SuperSecret123 dbname=tgdown"))

    def test_pg_fail_fast_and_fallback_policy(self):
        # Unreachable port or missing psycopg should trigger fail_fast with retries
        cfg_fail = {
            "storage": {
                "backend": "postgres",
                "postgres": {
                    "host": "127.0.0.1",
                    "port": 1,
                    "dbname": "tgdown",
                    "user": "tgdown",
                    "password": "SensitivePassword999",
                    "connect_timeout": 1,
                    "on_startup_failure": "fail_fast",
                },
            }
        }
        with self.assertRaises(StorageStartupError) as ctx:
            init_storage(cfg_fail, retry_delays=(0.0, 0.0, 0.0))
        self.assertNotIn("SensitivePassword999", str(ctx.exception))

        # fallback_file policy falls back to FileStorageBackend
        with tempfile.TemporaryDirectory() as tmp:
            cfg_fb = {
                "storage": {
                    "backend": "postgres",
                    "file": {"data_dir": tmp},
                    "postgres": {
                        "host": "127.0.0.1",
                        "port": 1,
                        "password": "SensitivePassword999",
                        "connect_timeout": 1,
                        "on_startup_failure": "fallback_file",
                    },
                }
            }
            fb = init_storage(cfg_fb, retry_delays=(0.0,))
            self.assertEqual(fb.backend_name, "file")

    def test_task_store_facade_compatibility(self):
        with tempfile.TemporaryDirectory() as tmp:
            init_storage({"storage": {"backend": "file", "file": {"data_dir": tmp}}})
            from module import task_store

            ok = task_store.save_task(
                task_id=10, chat_id=-100888, url="https://t.me/c/888/1",
                start_offset_id=0, end_offset_id=0, limit=1, download_filter=None,
                from_user_id=12345, task_type="direct",
                extra_data={"message_id": 1, "task_id_display": "1204-1"},
            )
            self.assertTrue(ok)
            # Duplicate rejected
            dup = task_store.save_task(
                task_id=11, chat_id=-100888, url="", start_offset_id=0, end_offset_id=0,
                limit=1, download_filter=None, from_user_id=12345, task_type="direct",
                extra_data={"message_id": 1, "task_id_display": "1204-2"},
            )
            self.assertFalse(dup)
            self.assertEqual(len(task_store.get_pending_tasks()), 1)
            task_store.update_download_state(10, "downloading")
            self.assertEqual(len(task_store.get_pending_tasks()), 0)
            self.assertEqual(len(task_store.get_running_tasks()), 1)
            task_store.update_task_progress(10, 99)
            self.assertEqual(task_store.get_running_tasks()[0]["last_message_id"], 99)
            task_store.complete_task(10)
            self.assertEqual(len(task_store.get_running_tasks()), 0)

    def test_download_stat_facade_and_m5_task_node_no_counter_burn(self):
        # Provide minimal stubs for optional container-only deps if absent in local stdlib env
        stubbed = []
        for mod_name in ("loguru", "pyrogram", "ply", "ply.lex", "ply.yacc"):
            if mod_name not in sys.modules:
                try:
                    __import__(mod_name)
                except ImportError:
                    m = types.ModuleType(mod_name)
                    if mod_name == "loguru":
                        import logging
                        m.logger = logging.getLogger("stub.loguru")
                    elif mod_name == "pyrogram":
                        m.Client = object
                    elif mod_name == "ply":
                        m.lex = types.ModuleType("ply.lex")
                        m.yacc = types.ModuleType("ply.yacc")
                    elif mod_name == "ply.lex":
                        m.lex = lambda **kw: None
                    elif mod_name == "ply.yacc":
                        m.yacc = lambda **kw: None
                    sys.modules[mod_name] = m
                    stubbed.append(mod_name)
        if "ply" in stubbed:
            sys.modules["ply"].lex = sys.modules["ply.lex"]
            sys.modules["ply"].yacc = sys.modules["ply.yacc"]

        try:
            with tempfile.TemporaryDirectory() as tmp:
                init_storage({"storage": {"backend": "file", "file": {"data_dir": tmp}}})
                # Check M5: creating TaskNode without task_id_display must NOT touch task_counter.json
                from module import download_stat
                node = download_stat.TaskNode(chat_id=-1001)
                self.assertEqual(node.task_id_display, "")
                self.assertFalse(os.path.exists(os.path.join(tmp, "task_counter.json")))

                # Test Application.load_config / update_config preserves storage section
                from module.app import Application
                cfg_path = os.path.join(tmp, "config.yaml")
                data_path = os.path.join(tmp, "data.yaml")
                with open(cfg_path, "w", encoding="utf-8") as f:
                    f.write(
                        "api_id: 12345\n"
                        "api_hash: testhash\n"
                        "media_types: [video]\n"
                        "file_formats:\n  video: [mp4]\n"
                        "storage:\n  backend: file\n  file:\n    data_dir: ./log\n"
                    )
                app_inst = Application(cfg_path, data_path, "test_app")
                try:
                    app_inst.load_config()
                    self.assertEqual(app_inst.storage_config.get("backend"), "file")
                    app_inst.max_download_task = 3
                    app_inst.update_config(immediate=True)
                    with open(cfg_path, "r", encoding="utf-8") as f:
                        updated_text = f.read()
                    self.assertIn("storage:", updated_text)
                    self.assertIn("backend: file", updated_text)
                finally:
                    app_inst.executor.shutdown(wait=False)
                    app_inst.loop.close()

                # Test download_stat facade methods
                download_stat.load_downloads(force=True)
                download_stat.set_chat_title(-1001, "Facade Chat")
                self.assertEqual(download_stat.get_chat_title(-1001), "Facade Chat")
                download_stat.pause_task("-1001_55")
                self.assertTrue(download_stat.is_task_paused("-1001_55"))
                self.assertTrue(download_stat.resume_task("-1001_55"))
                self.assertFalse(download_stat.is_task_paused("-1001_55"))
                download_stat.add_failed_download(
                    chat_id=-1001, msg_id=55, task_id="1204-55",
                    file_name="/downloads/x.mp4", error_message="timeout",
                )
                self.assertEqual(len(download_stat.get_failed_downloads()), 1)
                self.assertTrue(download_stat.remove_failed_download("1204-55"))
                self.assertEqual(len(download_stat.get_failed_downloads()), 0)
        finally:
            for mod_name in stubbed:
                sys.modules.pop(mod_name, None)

    def test_migrate_script_dry_run_parses_four_json_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            log_dir = Path(tmp)
            (log_dir / "bot_tasks.json").write_text(json.dumps([
                {
                    "task_id": 1, "chat_id": -100111, "url": "", "start_offset_id": 0,
                    "end_offset_id": 0, "limit": 1, "download_filter": None,
                    "from_user_id": 42, "task_type": "direct",
                    "extra_data": {"message_id": 10, "task_id_display": "1204-5"},
                    "status": "running", "download_state": "downloading",
                    "last_message_id": 0, "created_at": time.time(),
                },
                {
                    "task_id": 2, "chat_id": -100111, "url": "", "start_offset_id": 1,
                    "end_offset_id": 100, "limit": 100, "download_filter": None,
                    "from_user_id": 42, "task_type": "batch_download",
                    "extra_data": {"task_id_display": "1204-6"},
                    "status": "running", "download_state": "downloading",
                    "last_message_id": 50, "created_at": time.time(),
                },
            ]), encoding="utf-8")
            (log_dir / "download_history.json").write_text(json.dumps({
                "completed": [{
                    "task_id": "3", "chat_id": "-100111", "msg_id": "20",
                    "file_name": "/downloads/a.mp4", "total_size": 1234,
                    "chat_title": "TestGrp", "start_time": 1700000000, "end_time": 1700000010,
                    "task_id_display": "1204-3",
                }],
                "failed": [{
                    "chat_id": -100111, "msg_id": 21, "task_id": "1204-4",
                    "file_name": "/downloads/b.mp4", "error_message": "boom",
                    "total_size": 0, "source_link": "", "from_user_id": "42",
                    "timestamp": 1700000020,
                }],
                "chat_titles": {"-100111": "TestGrp"},
            }), encoding="utf-8")
            (log_dir / "paused_tasks.json").write_text(json.dumps(["-100111_10"]), encoding="utf-8")
            (log_dir / "task_counter.json").write_text(json.dumps({"date": "1204", "seq": 6}), encoding="utf-8")

            proc = subprocess.run(
                [sys.executable, str(_REPO_ROOT / "scripts" / "migrate_json_to_pg.py"),
                 "--log-dir", str(log_dir), "--dry-run"],
                capture_output=True, text=True, check=False,
            )
            self.assertEqual(proc.returncode, 0, f"dry-run failed: {proc.stderr}\n{proc.stdout}")
            self.assertIn("completed      : 1", proc.stdout)
            self.assertIn("failed         : 1", proc.stdout)
            self.assertIn("pending        : 1 (paused=1)", proc.stdout)
            self.assertIn("interrupted    : 1", proc.stdout)

    def test_s5_pg_test_dbname_guard_blocks_libpq_kv_bypass(self):
        """S5: libpq key-value DSN with 'test' in host or non-*_test/test_* dbname must be rejected."""
        # Malicious / accidental bypasses that old urlparse().path allowed
        self.assertEqual(_extract_pg_dbname("host=test-nas.local port=5432 dbname=tgdown user=tgdown"), "tgdown")
        self.assertFalse(_is_safe_test_dbname(_extract_pg_dbname("host=test-nas.local dbname=tgdown")))
        self.assertFalse(_is_safe_test_dbname(_extract_pg_dbname("postgresql://tgdown@test-host:5432/tgdown")))
        self.assertFalse(_is_safe_test_dbname(_extract_pg_dbname("postgresql://tgdown@127.0.0.1:5432/latest")))
        self.assertFalse(_is_safe_test_dbname(_extract_pg_dbname("postgresql://tgdown@127.0.0.1:5432/contest")))
        self.assertFalse(_is_safe_test_dbname(""))
        # Valid dedicated test databases
        self.assertTrue(_is_safe_test_dbname(_extract_pg_dbname("postgresql://tgdown@127.0.0.1:5432/tgdown_test")))
        self.assertTrue(_is_safe_test_dbname(_extract_pg_dbname("postgresql://tgdown@127.0.0.1:5432/test_tgdown")))
        self.assertTrue(_is_safe_test_dbname(_extract_pg_dbname("host=127.0.0.1 port=5432 dbname=tgdown_test user=tgdown")))
        self.assertTrue(_is_safe_test_dbname(_extract_pg_dbname("host=127.0.0.1 dbname=test_db")))

    def test_s3_deploy_whitelist_includes_runtime_patches_storage(self):
        """S3: deploy_whitelist.py must include runtime.py, patches/, storage/ (with 001_init.sql)."""
        import importlib.util
        spec = importlib.util.spec_from_file_location(
            "deploy_whitelist", str(_REPO_ROOT / "scripts" / "deploy_whitelist.py")
        )
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        files = {p.as_posix() for p in mod.collect_whitelist_files(_REPO_ROOT)}
        for must_have in (
            "media_downloader.py",
            "module/runtime.py",
            "module/patches/pyrogram_patches.py",
            "module/storage/__init__.py",
            "module/storage/base.py",
            "module/storage/file_backend.py",
            "module/storage/pg_backend.py",
            "module/storage/migrations/001_init.sql",
        ):
            self.assertIn(must_have, files, f"deploy_whitelist missing {must_have}")
        for forbidden in ("config.yaml", "data.yaml", "docker-compose.yaml"):
            self.assertNotIn(forbidden, files)

    def test_l17_migrate_completed_dedup_last_wins(self):
        """L17: migrate_json_to_pg completed dedup must match FileBackend's last-wins overwrite."""
        import importlib.util
        spec = importlib.util.spec_from_file_location(
            "migrate_json_to_pg", str(_REPO_ROOT / "scripts" / "migrate_json_to_pg.py")
        )
        mod = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = mod
        spec.loader.exec_module(mod)
        with tempfile.TemporaryDirectory() as tmp:
            log_dir = Path(tmp)
            (log_dir / "download_history.json").write_text(json.dumps({
                "completed": [
                    {"task_id": "1", "chat_id": "-1001", "msg_id": "10", "file_name": "/downloads/old.mp4", "total_size": 100},
                    {"task_id": "2", "chat_id": "-1001", "msg_id": "10", "file_name": "/downloads/new.mp4", "total_size": 200},
                ],
                "failed": [],
                "chat_titles": {},
            }), encoding="utf-8")
            payload = mod.load_json_sources(log_dir)
            self.assertEqual(len(payload.completed), 1)
            self.assertEqual(payload.completed[0]["file_name"], "/downloads/new.mp4")
            self.assertEqual(payload.completed[0]["total_size"], 200)

    def test_s4_m7_download_stat_internal_id_and_real_path(self):
        """S4 + M7: add_failed_download forwards internal_task_id separately from display_id,
        and record_completed_download persists real finalized save_path (never ****.mp4)."""
        with tempfile.TemporaryDirectory() as tmp:
            init_storage({"storage": {"backend": "file", "file": {"data_dir": tmp}}})
            try:
                from module import download_stat as ds

                # S4: add_failed_download forwards internal_task_id separately from display_id
                calls = []
                orig_mark_failed = get_storage().mark_failed

                def _spy_mark_failed(task_id, **kwargs):
                    calls.append((task_id, kwargs))
                    return orig_mark_failed(task_id, **kwargs)

                get_storage().mark_failed = _spy_mark_failed
                try:
                    ds.add_failed_download(
                        chat_id=-100700, msg_id=15, task_id="1205-9",
                        file_name="/downloads/fail.mp4", error_message="err",
                        internal_task_id=88,
                    )
                finally:
                    get_storage().mark_failed = orig_mark_failed
                self.assertEqual(len(calls), 1)
                self.assertEqual(calls[0][0], 88)
                self.assertEqual(calls[0][1]["display_id"], "1205-9")

                # M7: record_completed_download persists real save_path (never ****.mp4)
                ds.record_completed_download(
                    -100700, 16, task_id=89, display_id="1205-10",
                    file_name="/downloads/real_movie.mp4",
                    save_path="/downloads/real_movie.mp4",
                    total_size=4096, chat_title="Movies",
                )
                comp_rows, comp_total = get_storage().list_completed()
                self.assertEqual(comp_total, 1)
                self.assertEqual(comp_rows[0].save_path, "/downloads/real_movie.mp4")

                # Round4.1a #3: Stopped-task cleanup deletes active progress only and preserves newly written failed row
                stop_tid = get_storage().next_task_id()
                get_storage().create_task(TaskRecord(
                    id=stop_tid, task_id=stop_tid, display_id="1205-12", task_type="direct",
                    status="downloading", chat_id=-100700, message_id=18, created_at=time.time(),
                ))
                ds.ensure_placeholder(chat_id=-100700, msg_id=18, task_id=stop_tid, task_id_display="1205-12")
                ds.add_failed_download(
                    chat_id=-100700, msg_id=18, task_id="1205-12",
                    file_name="/downloads/stopped.mp4", error_message="手动终止",
                    total_size=1024, internal_task_id=stop_tid,
                )
                ds.delete_task("-100700_18", allowed_statuses=("pending", "fetching", "downloading"))
                failed_rows, _ = get_storage().list_failed()
                stopped_matches = [r for r in failed_rows if r.chat_id == -100700 and r.message_id == 18]
                self.assertEqual(len(stopped_matches), 1)
                self.assertEqual(stopped_matches[0].error_message, "手动终止")
                self.assertNotIn(18, ds.snapshot_download_result().get("-100700", {}))
            finally:
                shutdown_storage()

    def test_m10_m12_web_csrf_cache_and_pending_resume(self):
        """M10 + M12: Verify CSRF Origin-before-X-Requested-With, Cache-Control, and pending is_paused + resume."""
        try:
            import flask  # noqa: F401
        except ImportError:
            self.skipTest("flask not installed in local stdlib test environment")

        with tempfile.TemporaryDirectory() as tmp:
            init_storage({"storage": {"backend": "file", "file": {"data_dir": tmp}}})
            try:
                from module import web as web_mod

                client = web_mod._flask_app.test_client()

                # M12: '/' has Cache-Control: no-cache
                idx_resp = client.get("/")
                self.assertEqual(idx_resp.status_code, 200)
                self.assertIn("no-cache", idx_resp.headers.get("Cache-Control", ""))

                # M12: Cross-origin Origin + X-Requested-With: fetch MUST be rejected (403)
                r_bad = client.post(
                    "/pause_task?task_id=1",
                    headers={"Origin": "https://evil.example", "X-Requested-With": "fetch"},
                )
                self.assertEqual(r_bad.status_code, 403)

                # M12: Same-origin Origin allowed
                r_same = client.post(
                    "/pause_task?task_id=-100700_17",
                    headers={"Origin": "http://localhost", "Host": "localhost"},
                )
                self.assertEqual(r_same.status_code, 200)

                # M12: No Origin/Referer + X-Requested-With: fetch allowed
                r_hdr = client.post(
                    "/pause_task?task_id=-100700_17",
                    headers={"X-Requested-With": "fetch"},
                )
                self.assertEqual(r_hdr.status_code, 200)

                # Round4.1a #5: CSRF default port normalization (http:80 / https:443) without relaxing non-default ports
                r_https_443 = client.post(
                    "/pause_task?task_id=-100700_17",
                    headers={
                        "Origin": "https://tgdown.example.com",
                        "Host": "127.0.0.1:5000",
                        "X-Forwarded-Host": "tgdown.example.com:443",
                    },
                )
                self.assertEqual(r_https_443.status_code, 200)

                r_http_80 = client.post(
                    "/pause_task?task_id=-100700_17",
                    headers={
                        "Origin": "http://tgdown.example.com:80",
                        "Host": "127.0.0.1:5000",
                        "X-Forwarded-Host": "tgdown.example.com",
                    },
                )
                self.assertEqual(r_http_80.status_code, 200)

                r_ipv6_443 = client.post(
                    "/pause_task?task_id=-100700_17",
                    headers={
                        "Origin": "https://[::1]",
                        "Host": "127.0.0.1:5000",
                        "X-Forwarded-Host": "[::1]:443",
                    },
                )
                self.assertEqual(r_ipv6_443.status_code, 200)

                # Scheme/default-port mismatch MUST be rejected (403)
                r_scheme_mismatch = client.post(
                    "/pause_task?task_id=-100700_17",
                    headers={
                        "Origin": "http://tgdown.example.com",
                        "Host": "127.0.0.1:5000",
                        "X-Forwarded-Host": "tgdown.example.com:443",
                    },
                )
                self.assertEqual(r_scheme_mismatch.status_code, 403)

                # Non-default port mismatch MUST be rejected (403)
                r_port_mismatch = client.post(
                    "/pause_task?task_id=-100700_17",
                    headers={
                        "Origin": "https://tgdown.example.com",
                        "Host": "127.0.0.1:5000",
                        "X-Forwarded-Host": "tgdown.example.com:8443",
                    },
                )
                self.assertEqual(r_port_mismatch.status_code, 403)

                # Exact non-default port match MUST be allowed (200)
                r_port_exact = client.post(
                    "/pause_task?task_id=-100700_17",
                    headers={
                        "Origin": "https://tgdown.example.com:8443",
                        "Host": "127.0.0.1:5000",
                        "X-Forwarded-Host": "tgdown.example.com:8443",
                    },
                )
                self.assertEqual(r_port_exact.status_code, 200)

                # M10: Pending task paused via composite key appears with is_paused=True and resumes via internal id
                p_tid = get_storage().next_task_id()
                get_storage().create_task(TaskRecord(
                    id=p_tid, task_id=p_tid, display_id="1205-11", task_type="direct",
                    status="pending", chat_id=-100700, message_id=17, created_at=time.time(),
                ))
                pending_resp = client.get("/get_pending_list")
                self.assertEqual(pending_resp.status_code, 200)
                p_data = pending_resp.get_json()
                self.assertEqual(p_data["total"], 1)
                self.assertTrue(p_data["tasks"][0]["is_paused"])
                self.assertEqual(p_data["tasks"][0]["queue_label"], "已暂停")

                res_resp = client.post(
                    f"/resume_task?task_id={p_tid}",
                    headers={"X-Requested-With": "fetch"},
                )
                self.assertEqual(res_resp.status_code, 200)
                self.assertEqual(res_resp.get_json()["code"], "1")
                pending_resp2 = client.get("/get_pending_list")
                self.assertFalse(pending_resp2.get_json()["tasks"][0]["is_paused"])

                # Round4.1a #4: /batch_delete with scope='pending' MUST NOT delete downloading tasks
                # and MUST clean paused markers for deleted pending tasks.
                p_del_tid = get_storage().next_task_id()
                d_keep_tid = get_storage().next_task_id()
                get_storage().create_task(TaskRecord(
                    id=p_del_tid, task_id=p_del_tid, display_id="1205-13", task_type="direct",
                    status="pending", chat_id=-100700, message_id=21, created_at=time.time(),
                ))
                get_storage().create_task(TaskRecord(
                    id=d_keep_tid, task_id=d_keep_tid, display_id="1205-14", task_type="direct",
                    status="downloading", chat_id=-100700, message_id=22, created_at=time.time(),
                ))
                get_storage().pause_task("-100700_21")
                get_storage().pause_task("-100700_22")

                bd_resp = client.post(
                    "/batch_delete",
                    json={"task_ids": [str(p_del_tid), str(d_keep_tid)], "scope": "pending"},
                    headers={"X-Requested-With": "fetch"},
                )
                self.assertEqual(bd_resp.status_code, 200)
                bd_json = bd_resp.get_json()
                self.assertEqual(bd_json["code"], "1")
                self.assertEqual(bd_json["deleted"], 1)
                self.assertIsNone(get_storage().find_task(str(p_del_tid)))
                self.assertFalse(get_storage().is_paused("-100700_21"))
                self.assertIsNotNone(get_storage().find_task(str(d_keep_tid), allowed_statuses=("downloading",)))
                self.assertTrue(get_storage().is_paused("-100700_22"))

                # Round4.1a #7: /check_file_exists with scope=completed ignores active downloading entry
                from module import download_stat as ds
                save_dir = os.path.join(tmp, "downloads")
                os.makedirs(save_dir, exist_ok=True)
                comp_file = os.path.join(save_dir, "done_movie.mp4")
                with open(comp_file, "wb") as fh:
                    fh.write(b"12345678")
                orig_app = web_mod._app
                web_mod._app = types.SimpleNamespace(save_path=save_dir)
                try:
                    get_storage().mark_completed(
                        None, chat_id=-100700, msg_id=25, display_id="1205-15",
                        file_name=comp_file, save_path=comp_file, total_size=8,
                    )
                    # Simulate concurrent re-download placeholder in _download_result (incomplete, empty file_name)
                    ds.ensure_placeholder(chat_id=-100700, msg_id=25, task_id=999, task_id_display="1205-16")
                    chk_resp = client.post(
                        "/check_file_exists?task_id=-100700_25&scope=completed",
                        headers={"X-Requested-With": "fetch"},
                    )
                    self.assertEqual(chk_resp.status_code, 200)
                    chk_json = chk_resp.get_json()
                    self.assertEqual(chk_json["code"], "1")
                    self.assertTrue(chk_json["exists"])
                    self.assertEqual(chk_json["filename"], "done_movie.mp4")
                finally:
                    web_mod._app = orig_app
                    ds.delete_download_result_entry(-100700, 25)
            finally:
                shutdown_storage()

    def test_round41a_bot_consume_lock_and_stopped_cleanup(self):
        """Round4.1a #2 & #3: _consume_one_pending lock enforces max_download_task; _cleanup_stopped_task keeps failed row."""
        try:
            import asyncio
            import pyrogram  # noqa: F401
            from ruamel import yaml as _ryaml  # noqa: F401
        except ImportError:
            self.skipTest("pyrogram/ruamel not installed in local stdlib test environment")

        with tempfile.TemporaryDirectory() as tmp:
            init_storage({"storage": {"backend": "file", "file": {"data_dir": tmp}}})
            try:
                from module import bot as bot_mod
                from module import download_stat as ds
                from module.runtime import runtime

                # --- Part A (#3): _cleanup_stopped_task preserves '手动终止' failed row ---
                stop_tid = get_storage().next_task_id()
                get_storage().create_task(TaskRecord(
                    id=stop_tid, task_id=stop_tid, display_id="1205-50", task_type="direct",
                    status="downloading", chat_id=-100750, message_id=501, created_at=time.time(),
                ))
                ds.ensure_placeholder(chat_id=-100750, msg_id=501, task_id=stop_tid, task_id_display="1205-50")
                fake_node = types.SimpleNamespace(
                    task_id=stop_tid,
                    task_id_display="1205-50",
                    source_chat_id=-100750,
                    source_message_id=501,
                    from_user_id="",
                )
                bot_mod._cleanup_stopped_task(fake_node)
                failed_rows, _ = get_storage().list_failed()
                matched = [r for r in failed_rows if r.chat_id == -100750 and r.message_id == 501]
                self.assertEqual(len(matched), 1)
                self.assertEqual(matched[0].error_message, "手动终止")
                self.assertNotIn(501, ds.snapshot_download_result().get("-100750", {}))

                # --- Part B (#2): Concurrent _consume_one_pending obeys max_download_task=2 ---
                for idx in range(1, 6):
                    tid = get_storage().next_task_id()
                    get_storage().create_task(TaskRecord(
                        id=tid, task_id=tid, display_id=f"1205-6{idx}", task_type="direct",
                        status="pending", chat_id=-100760, message_id=600 + idx, created_at=1000.0 + idx,
                    ))

                orig_claim = get_storage().claim_next_pending
                claim_calls = 0

                def _slow_claim(*args, **kwargs):
                    nonlocal claim_calls
                    time.sleep(0.05)
                    res = orig_claim(*args, **kwargs)
                    if res is not None:
                        claim_calls += 1
                    return res

                class _FakeClient:
                    async def get_messages(self, cid, mid):
                        await asyncio.sleep(0.15)
                        return types.SimpleNamespace(
                            id=mid, empty=False,
                            chat=types.SimpleNamespace(id=cid, title="TestChat"),
                        )

                enqueued = []

                async def _fake_add_download_task(msg, node):
                    enqueued.append(node.task_id)
                    return True

                orig_client = bot_mod._bot.client
                orig_bot = bot_mod._bot.bot
                orig_app = bot_mod._bot.app
                orig_add = bot_mod._bot.add_download_task
                orig_active = runtime.active_downloads
                orig_in_queue = set(bot_mod._bot._in_queue)
                orig_consuming = set(bot_mod._bot._consuming)

                get_storage().claim_next_pending = _slow_claim
                bot_mod._bot.client = _FakeClient()
                bot_mod._bot.bot = None
                bot_mod._bot.app = types.SimpleNamespace(max_download_task=2)
                bot_mod._bot.add_download_task = _fake_add_download_task
                runtime.active_downloads = 0
                bot_mod._bot._in_queue.clear()
                bot_mod._bot._consuming.clear()

                async def _run_concurrent():
                    await asyncio.gather(*(bot_mod._consume_one_pending() for _ in range(6)))

                try:
                    asyncio.run(_run_concurrent())
                finally:
                    get_storage().claim_next_pending = orig_claim
                    bot_mod._bot.client = orig_client
                    bot_mod._bot.bot = orig_bot
                    bot_mod._bot.app = orig_app
                    bot_mod._bot.add_download_task = orig_add
                    runtime.active_downloads = orig_active
                    bot_mod._bot._in_queue.clear()
                    bot_mod._bot._in_queue.update(orig_in_queue)
                    bot_mod._bot._consuming.clear()
                    bot_mod._bot._consuming.update(orig_consuming)
                    for mid in range(601, 606):
                        ds.delete_download_result_entry(-100760, mid)

                self.assertEqual(claim_calls, 2, f"Concurrency guard breached: claimed {claim_calls} > max_download_task=2")
                self.assertEqual(len(enqueued), 2)
                _, remaining_pending = get_storage().list_pending()
                self.assertEqual(remaining_pending, 3)
            finally:
                shutdown_storage()


def _extract_pg_dbname(dsn: str) -> str:
    """Extract PostgreSQL dbname accurately from either URI or libpq key-value DSN (S5).

    Prefers psycopg.conninfo.conninfo_to_dict() so libpq key-value strings like
    'host=test-nas dbname=tgdown' can NEVER bypass the guard by having 'test' in host.
    Falls back to a strict stdlib URI + key=value parser when psycopg is absent.
    """
    raw = (dsn or "").strip()
    if not raw:
        return ""
    try:
        from psycopg.conninfo import conninfo_to_dict
        parsed = conninfo_to_dict(raw)
        return str(parsed.get("dbname") or "").strip()
    except ImportError:
        pass
    except Exception:
        # Malformed DSN: fail closed with empty dbname
        return ""

    # Pure-stdlib fallback (URI or libpq key=value)
    if "://" in raw:
        from urllib.parse import urlparse as _up
        return (_up(raw).path or "").lstrip("/").strip()

    import shlex
    try:
        tokens = shlex.split(raw)
    except ValueError:
        return ""
    for tok in tokens:
        if "=" in tok:
            k, v = tok.split("=", 1)
            if k.strip().lower() == "dbname":
                return v.strip()
    return ""


def _is_safe_test_dbname(dbname: str) -> bool:
    """Strictly require dbname to be named '*_test' or 'test_*' (S5)."""
    name = (dbname or "").strip().lower()
    if not name:
        return False
    return name.endswith("_test") or name.startswith("test_")


_DATABASE_URL = os.environ.get("TGDOWN_TEST_DATABASE_URL", "").strip()
if _DATABASE_URL:
    # 安全约束 (S5)：测试套件会 TRUNCATE 表，只允许指向独立测试库（严格 *_test / test_*）。
    # 严禁用 TGDOWN_TEST_DATABASE_URL 指向生产库，否则测试清空线上数据。
    _dbname = _extract_pg_dbname(_DATABASE_URL)
    if not _is_safe_test_dbname(_dbname):
        print(
            f"[FATAL] TGDOWN_TEST_DATABASE_URL points to non-test database '{_dbname}' "
            f"(must match *_test or test_*), refusing to run destructive PG tests."
        )
        raise SystemExit(2)


@unittest.skipUnless(_DATABASE_URL, "TGDOWN_TEST_DATABASE_URL not set; skipping PostgreSQL backend tests")
class TestPostgresBackend(StorageContractMixin, unittest.TestCase):
    """Contract + PG-specific concurrency/migration tests (runs when TGDOWN_TEST_DATABASE_URL is provided)."""

    def setUp(self):
        from module.storage.pg_backend import PostgresStorageBackend
        self.backend = PostgresStorageBackend({"dsn": _DATABASE_URL, "pool_min": 2, "pool_max": 6, "auto_migrate": True})
        self.backend.initialize()
        self._truncate_all()

    def tearDown(self):
        if self.backend is not None:
            self._truncate_all()
            self.backend.close()

    def _truncate_all(self):
        def _clean(conn):
            with conn.cursor() as cur:
                # S5 二次断言：执行 TRUNCATE 前向服务端核实 current_database()
                cur.execute("SELECT current_database() AS db")
                row = cur.fetchone()
                cur_db = str((row or {}).get("db") or "")
                if not _is_safe_test_dbname(cur_db):
                    print(
                        f"[FATAL] Refusing to TRUNCATE non-test database current_database()='{cur_db}' "
                        f"(must match *_test or test_*)."
                    )
                    raise SystemExit(2)
                cur.execute("TRUNCATE TABLE tgdown_tasks, tgdown_task_counter, tgdown_chat_meta RESTART IDENTITY")
            conn.commit()
        self.backend._exec_with_retry(_clean, retry_once=False)

    def _new_backend_same_store(self):
        from module.storage.pg_backend import PostgresStorageBackend
        b = PostgresStorageBackend({"dsn": _DATABASE_URL, "pool_min": 1, "pool_max": 2, "auto_migrate": False})
        b.initialize()
        return b

    def test_pg_skip_locked_concurrent_claim_no_double_claim(self):
        for i in range(1, 21):
            self.backend.create_task(TaskRecord(
                display_id=f"1207-{i}", task_type="direct", status="pending",
                chat_id=-100900, message_id=i, created_at=1000.0 + i,
            ))

        def _claim_one(_):
            rec = self.backend.claim_next_pending()
            return rec.message_id if rec else None

        with concurrent.futures.ThreadPoolExecutor(max_workers=10) as ex:
            claimed = [x for x in ex.map(_claim_one, range(25)) if x is not None]

        self.assertEqual(len(claimed), 20)
        self.assertEqual(len(set(claimed)), 20, f"Double-claimed tasks: {claimed}")

    def test_pg_migration_idempotent_and_verify(self):
        with tempfile.TemporaryDirectory() as tmp:
            log_dir = Path(tmp)
            (log_dir / "bot_tasks.json").write_text(json.dumps([{
                "task_id": 100, "chat_id": -100999, "url": "", "start_offset_id": 0,
                "end_offset_id": 0, "limit": 1, "download_filter": None, "from_user_id": 7,
                "task_type": "direct",
                "extra_data": {"message_id": 50, "task_id_display": "1208-5"},
                "status": "running", "download_state": "downloading",
                "last_message_id": 0, "created_at": 1700000100,
            }]), encoding="utf-8")
            (log_dir / "download_history.json").write_text(json.dumps({
                "completed": [{
                    "task_id": "101", "chat_id": "-100999", "msg_id": "51",
                    "file_name": "/downloads/mig.mp4", "total_size": 4096,
                    "chat_title": "MigChat", "start_time": 1700000000, "end_time": 1700000005,
                    "task_id_display": "1208-1",
                }],
                "failed": [{
                    "chat_id": -100999, "msg_id": 52, "task_id": "1208-2",
                    "file_name": "/downloads/mig_fail.mp4", "error_message": "mig_err",
                    "total_size": 0, "source_link": "", "from_user_id": "7",
                    "timestamp": 1700000010,
                }],
                "chat_titles": {"-100999": "MigChat"},
            }), encoding="utf-8")
            (log_dir / "paused_tasks.json").write_text(json.dumps(["-100999_50"]), encoding="utf-8")
            (log_dir / "task_counter.json").write_text(json.dumps({"date": "1208", "seq": 5}), encoding="utf-8")

            cmd = [
                sys.executable, str(_REPO_ROOT / "scripts" / "migrate_json_to_pg.py"),
                "--dsn", _DATABASE_URL, "--log-dir", str(log_dir), "--no-backup", "--verify",
            ]
            # Run twice to verify full idempotency + verification
            for run_idx in (1, 2):
                proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
                self.assertEqual(
                    proc.returncode, 0,
                    f"Migration run {run_idx} failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}",
                )


if __name__ == "__main__":
    if not _DATABASE_URL:
        print("[INFO] TGDOWN_TEST_DATABASE_URL not set — running FileBackend + Factory/Facade tests (PG tests will be skipped).")
    unittest.main(verbosity=2)
