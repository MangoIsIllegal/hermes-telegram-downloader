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
        self.assertIn("chat_titles", hist)

        with open(os.path.join(self.data_dir, "task_counter.json"), "r", encoding="utf-8") as f:
            cnt = json.load(f)
        self.assertEqual(cnt, {"date": "1204", "seq": 1})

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
        with tempfile.TemporaryDirectory() as tmp:
            b = init_storage({"storage": {"backend": "file", "file": {"data_dir": tmp}}})
            self.assertEqual(b.backend_name, "file")
            self.assertEqual(get_storage_backend_name(), "file")
            self.assertNotIn("psycopg", sys.modules)
            self.assertNotIn("psycopg_pool", sys.modules)

            # Also verify omitted storage section defaults to file
            b2 = init_storage({})
            self.assertEqual(b2.backend_name, "file")
            self.assertNotIn("psycopg", sys.modules)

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


_DATABASE_URL = os.environ.get("TGDOWN_TEST_DATABASE_URL", "").strip()
if _DATABASE_URL:
    # 安全约束：测试套件会 TRUNCATE 表，只允许指向独立测试库（库名必须含 test）。
    # 严禁用 DATABASE_URL 指向生产库，否则测试清空线上数据。
    from urllib.parse import urlparse as _up
    _dbname = (_up(_DATABASE_URL).path or "").lstrip("/")
    if "test" not in _dbname.lower():
        print(f"[FATAL] TGDOWN_TEST_DATABASE_URL points to non-test database '{_dbname}', refusing to run destructive PG tests.")
        raise SystemExit(2)


@unittest.skipUnless(_DATABASE_URL, "DATABASE_URL not set; skipping PostgreSQL backend tests")
class TestPostgresBackend(StorageContractMixin, unittest.TestCase):
    """Contract + PG-specific concurrency/migration tests (runs when DATABASE_URL is provided)."""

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
        print("[INFO] DATABASE_URL not set — running FileBackend + Factory/Facade tests (PG tests will be skipped).")
    unittest.main(verbosity=2)
