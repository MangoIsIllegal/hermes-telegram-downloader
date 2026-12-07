"""Round 6 regression test suite covering Round 5 audit findings (F-01..F-15).

Runs in stdlib-only environments (installs minimal in-process stubs for optional
third-party runtime deps like pyrogram/loguru/flask/rich/ply ONLY when absent)
so every key runtime, storage, migration, and frontend invariant is verified
without touching workspace ./log or production config files.
"""

from __future__ import annotations

import asyncio
import importlib
import importlib.util
import json
import logging
import os
import sys
import tempfile
import threading
import time
import types
import unittest
from pathlib import Path
from typing import Any, Dict, List, Optional

_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from module.runtime import runtime
from module.storage import FileStorageBackend, TaskRecord, get_storage, init_storage, shutdown_storage
from module.storage.pg_backend import PostgresStorageBackend


def _ensure_optional_runtime_stubs() -> None:
    """Install minimal stubs for missing third-party packages so module.bot /
    media_downloader can be imported and unit-tested in stdlib-only envs."""

    # 1. loguru
    if "loguru" not in sys.modules:
        try:
            importlib.import_module("loguru")
        except ImportError:
            m = types.ModuleType("loguru")
            _lg = logging.getLogger("round6.stub.loguru")
            _lg.addHandler(logging.NullHandler())

            class _FakeLogger:
                def __getattr__(self, name):
                    if name in ("info", "warning", "error", "debug", "exception", "critical", "success", "trace"):
                        return lambda *a, **kw: None
                    if name in ("add", "remove", "configure", "bind"):
                        return lambda *a, **kw: self
                    return lambda *a, **kw: None

            m.logger = _FakeLogger()  # type: ignore[attr-defined]
            sys.modules["loguru"] = m

    # 2. rich / rich.logging
    if "rich" not in sys.modules:
        try:
            importlib.import_module("rich.logging")
        except ImportError:
            rich_mod = types.ModuleType("rich")
            rich_log = types.ModuleType("rich.logging")
            rich_console = types.ModuleType("rich.console")
            rich_table = types.ModuleType("rich.table")

            class _RichHandler(logging.NullHandler):
                def __init__(self, *a, **kw):
                    super().__init__()

            class _Console:
                def print(self, *a, **kw):
                    pass

            class _Table:
                def __init__(self, *a, **kw):
                    pass

                def add_column(self, *a, **kw):
                    pass

                def add_row(self, *a, **kw):
                    pass

            rich_log.RichHandler = _RichHandler  # type: ignore[attr-defined]
            rich_console.Console = _Console  # type: ignore[attr-defined]
            rich_table.Table = _Table  # type: ignore[attr-defined]
            rich_mod.logging = rich_log  # type: ignore[attr-defined]
            rich_mod.console = rich_console  # type: ignore[attr-defined]
            rich_mod.table = rich_table  # type: ignore[attr-defined]
            sys.modules["rich"] = rich_mod
            sys.modules["rich.logging"] = rich_log
            sys.modules["rich.console"] = rich_console
            sys.modules["rich.table"] = rich_table

    # 3. ply (used by module.filter)
    if "ply" not in sys.modules:
        try:
            importlib.import_module("ply.lex")
        except ImportError:
            ply_mod = types.ModuleType("ply")
            lex_mod = types.ModuleType("ply.lex")
            yacc_mod = types.ModuleType("ply.yacc")
            lex_mod.lex = lambda **kw: types.SimpleNamespace(input=lambda s: None, token=lambda: None)  # type: ignore[attr-defined]
            yacc_mod.yacc = lambda **kw: types.SimpleNamespace(parse=lambda s, **k: True)  # type: ignore[attr-defined]
            ply_mod.lex = lex_mod  # type: ignore[attr-defined]
            ply_mod.yacc = yacc_mod  # type: ignore[attr-defined]
            sys.modules["ply"] = ply_mod
            sys.modules["ply.lex"] = lex_mod
            sys.modules["ply.yacc"] = yacc_mod

    # 4. flask (only needed when importing media_downloader -> module.web)
    if "flask" not in sys.modules:
        try:
            importlib.import_module("flask")
        except ImportError:
            fl = types.ModuleType("flask")

            class _FakeFlask:
                def __init__(self, *a, **kw):
                    self.config: Dict[str, Any] = {}

                def route(self, *a, **kw):
                    return lambda fn: fn

                def before_request(self, fn):
                    return fn

                def after_request(self, fn):
                    return fn

                def run(self, *a, **kw):
                    pass

            fl.Flask = _FakeFlask  # type: ignore[attr-defined]
            fl.jsonify = lambda *a, **kw: a[0] if a else kw  # type: ignore[attr-defined]
            fl.make_response = lambda *a, **kw: a[0] if a else ""  # type: ignore[attr-defined]
            fl.render_template = lambda *a, **kw: ""  # type: ignore[attr-defined]
            fl.request = types.SimpleNamespace(args={}, headers={}, method="GET", path="/")  # type: ignore[attr-defined]
            fl.send_from_directory = lambda *a, **kw: ""  # type: ignore[attr-defined]
            sys.modules["flask"] = fl

    # 5. pyrogram (with realistic FloodWait / FloodPremiumWait / BadRequest / StopTransmission)
    if "pyrogram" not in sys.modules:
        try:
            importlib.import_module("pyrogram")
        except ImportError:
            pg = types.ModuleType("pyrogram")
            pg_types = types.ModuleType("pyrogram.types")
            pg_enums = types.ModuleType("pyrogram.enums")
            pg_errors = types.ModuleType("pyrogram.errors")
            pg_exc = types.ModuleType("pyrogram.errors.exceptions")
            pg_flood = types.ModuleType("pyrogram.errors.exceptions.flood_420")
            pg_bad = types.ModuleType("pyrogram.errors.exceptions.bad_request_400")
            pg_unauth = types.ModuleType("pyrogram.errors.exceptions.unauthorized_401")
            pg_filters = types.ModuleType("pyrogram.filters")
            pg_handlers = types.ModuleType("pyrogram.handlers")
            pg_raw = types.ModuleType("pyrogram.raw")
            pg_raw_types = types.ModuleType("pyrogram.raw.types")
            pg_raw_funcs = types.ModuleType("pyrogram.raw.functions")
            pg_raw_funcs_upload = types.ModuleType("pyrogram.raw.functions.upload")
            pg_raw_funcs_auth = types.ModuleType("pyrogram.raw.functions.auth")
            pg_file_id = types.ModuleType("pyrogram.file_id")
            pg_session = types.ModuleType("pyrogram.session")
            pg_utils = types.ModuleType("pyrogram.utils")
            pg_parser = types.ModuleType("pyrogram.parser")
            pg_client = types.ModuleType("pyrogram.client")
            pg_mime = types.ModuleType("pyrogram.mime_types")

            class _StopTransmission(Exception):
                pass

            class _FloodWait(Exception):
                def __init__(self, value: int = 30):
                    self.value = value
                    super().__init__(
                        f"Telegram says: [420 FLOOD_WAIT_X] - A wait of {value} seconds is required"
                    )

            class _FloodPremiumWait(_FloodWait):
                def __init__(self, value: int = 30):
                    self.value = value
                    Exception.__init__(
                        self,
                        f"Telegram says: [420 FLOOD_PREMIUM_WAIT_X] - A wait of {value} seconds is required",
                    )

            class _BadRequest(Exception):
                pass

            class _FileReferenceExpired(_BadRequest):
                pass

            class _ChannelInvalid(_BadRequest):
                pass

            class _PeerIdInvalid(_BadRequest):
                pass

            class _MessageIdInvalid(_BadRequest):
                pass

            class _MessageNotModified(_BadRequest):
                pass

            class _AuthBytesInvalid(Exception):
                pass

            class _RPCError(Exception):
                pass

            class _Client:
                def __init__(self, *a, **kw):
                    pass

                async def get_file(self, *a, **kw):
                    return None

            class _Dummy:
                def __init__(self, *a, **kw):
                    for k, v in kw.items():
                        setattr(self, k, v)

            pg.Client = _Client  # type: ignore[attr-defined]
            pg.StopTransmission = _StopTransmission  # type: ignore[attr-defined]
            pg.types = pg_types  # type: ignore[attr-defined]
            pg.enums = pg_enums  # type: ignore[attr-defined]
            pg.errors = pg_errors  # type: ignore[attr-defined]
            pg.filters = pg_filters  # type: ignore[attr-defined]
            pg.handlers = pg_handlers  # type: ignore[attr-defined]
            pg.raw = pg_raw  # type: ignore[attr-defined]
            pg.file_id = pg_file_id  # type: ignore[attr-defined]
            pg.session = pg_session  # type: ignore[attr-defined]
            pg.utils = pg_utils  # type: ignore[attr-defined]
            pg.parser = pg_parser  # type: ignore[attr-defined]
            pg.client = pg_client  # type: ignore[attr-defined]
            pg.mime_types = pg_mime  # type: ignore[attr-defined]

            for tname in (
                "Audio", "Document", "Photo", "Video", "VideoNote", "Voice",
                "Message", "CallbackQuery", "InlineKeyboardButton",
                "InlineKeyboardMarkup", "BotCommand", "InputMediaDocument",
                "InputMediaPhoto", "InputMediaVideo", "InputMediaAudio",
                "Animation", "Sticker", "Chat", "User",
            ):
                setattr(pg_types, tname, _Dummy)

            class _ChatType:
                CHANNEL = "channel"
                SUPERGROUP = "supergroup"
                GROUP = "group"
                PRIVATE = "private"
                BOT = "bot"

            class _ParseMode:
                MARKDOWN = "markdown"
                HTML = "html"

            class _MessageMediaType:
                VIDEO = "video"
                PHOTO = "photo"
                DOCUMENT = "document"
                AUDIO = "audio"
                VOICE = "voice"
                VIDEO_NOTE = "video_note"
                ANIMATION = "animation"
                STICKER = "sticker"

            class _MessageEntityType:
                URL = "url"
                TEXT_LINK = "text_link"

            pg_enums.ChatType = _ChatType  # type: ignore[attr-defined]
            pg_enums.ParseMode = _ParseMode  # type: ignore[attr-defined]
            pg_enums.MessageMediaType = _MessageMediaType  # type: ignore[attr-defined]
            pg_enums.MessageEntityType = _MessageEntityType  # type: ignore[attr-defined]

            pg_flood.FloodWait = _FloodWait  # type: ignore[attr-defined]
            pg_flood.FloodPremiumWait = _FloodPremiumWait  # type: ignore[attr-defined]
            pg_bad.BadRequest = _BadRequest  # type: ignore[attr-defined]
            pg_bad.FileReferenceExpired = _FileReferenceExpired  # type: ignore[attr-defined]
            pg_bad.ChannelInvalid = _ChannelInvalid  # type: ignore[attr-defined]
            pg_bad.PeerIdInvalid = _PeerIdInvalid  # type: ignore[attr-defined]
            pg_bad.MessageIdInvalid = _MessageIdInvalid  # type: ignore[attr-defined]
            pg_bad.MessageNotModified = _MessageNotModified  # type: ignore[attr-defined]
            pg_unauth.AuthBytesInvalid = _AuthBytesInvalid  # type: ignore[attr-defined]
            pg_unauth.Unauthorized = _AuthBytesInvalid  # type: ignore[attr-defined]

            pg_exc.flood_420 = pg_flood  # type: ignore[attr-defined]
            pg_exc.bad_request_400 = pg_bad  # type: ignore[attr-defined]
            pg_exc.unauthorized_401 = pg_unauth  # type: ignore[attr-defined]

            pg_errors.exceptions = pg_exc  # type: ignore[attr-defined]
            pg_errors.FloodWait = _FloodWait  # type: ignore[attr-defined]
            pg_errors.FloodPremiumWait = _FloodPremiumWait  # type: ignore[attr-defined]
            pg_errors.BadRequest = _BadRequest  # type: ignore[attr-defined]
            pg_errors.FileReferenceExpired = _FileReferenceExpired  # type: ignore[attr-defined]
            pg_errors.ChannelInvalid = _ChannelInvalid  # type: ignore[attr-defined]
            pg_errors.PeerIdInvalid = _PeerIdInvalid  # type: ignore[attr-defined]
            pg_errors.MessageIdInvalid = _MessageIdInvalid  # type: ignore[attr-defined]
            pg_errors.MessageNotModified = _MessageNotModified  # type: ignore[attr-defined]
            pg_errors.RPCError = _RPCError  # type: ignore[attr-defined]
            pg_errors.AuthBytesInvalid = _AuthBytesInvalid  # type: ignore[attr-defined]
            pg_errors.FileMigrate = _RPCError  # type: ignore[attr-defined]
            pg_errors.NetworkMigrate = _RPCError  # type: ignore[attr-defined]
            pg_errors.AuthKeyUnregistered = _AuthBytesInvalid  # type: ignore[attr-defined]
            pg_errors.SessionRevoked = _AuthBytesInvalid  # type: ignore[attr-defined]
            pg_errors.UserDeactivated = _AuthBytesInvalid  # type: ignore[attr-defined]

            pg_filters.command = lambda *a, **kw: None  # type: ignore[attr-defined]
            pg_filters.text = None  # type: ignore[attr-defined]
            pg_filters.private = None  # type: ignore[attr-defined]
            pg_filters.regex = lambda *a, **kw: None  # type: ignore[attr-defined]
            pg_filters.create = lambda *a, **kw: None  # type: ignore[attr-defined]
            pg_handlers.MessageHandler = _Dummy  # type: ignore[attr-defined]
            pg_handlers.CallbackQueryHandler = _Dummy  # type: ignore[attr-defined]
            pg_file_id.FileId = _Dummy  # type: ignore[attr-defined]
            pg_file_id.FileType = _Dummy  # type: ignore[attr-defined]
            pg_file_id.PHOTO_TYPES = ()  # type: ignore[attr-defined]
            pg_file_id.FILE_REFERENCE_FLAG = 1 << 25  # type: ignore[attr-defined]
            pg_file_id.WEB_LOCATION_FLAG = 1 << 24  # type: ignore[attr-defined]
            pg_file_id.b64_decode = lambda s: b""  # type: ignore[attr-defined]
            pg_file_id.rle_decode = lambda b: b""  # type: ignore[attr-defined]
            class _FakeCache:
                def __init__(self, capacity: int = 1000):
                    self.store: Dict[Any, Any] = {}

                def __getitem__(self, key):
                    return self.store.get(key)

                def __setitem__(self, key, value):
                    self.store[key] = value

            pg_client.Cache = _FakeCache  # type: ignore[attr-defined]
            pg_client.Client = _Client  # type: ignore[attr-defined]
            pg_mime.mime_types = ""  # type: ignore[attr-defined]
            pg_utils.datetime_to_timestamp = lambda dt: 0  # type: ignore[attr-defined]
            pg_utils.zero_datetime = lambda: None  # type: ignore[attr-defined]
            pg_utils.parse_messages = lambda *a, **kw: []  # type: ignore[attr-defined]
            pg_utils.get_peer_id = lambda p: 0  # type: ignore[attr-defined]
            pg_session.Session = _Dummy  # type: ignore[attr-defined]
            pg_session.Auth = _Dummy  # type: ignore[attr-defined]
            pg_raw.types = pg_raw_types  # type: ignore[attr-defined]
            pg_raw.functions = pg_raw_funcs  # type: ignore[attr-defined]
            pg_raw_funcs.upload = pg_raw_funcs_upload  # type: ignore[attr-defined]
            pg_raw_funcs.auth = pg_raw_funcs_auth  # type: ignore[attr-defined]
            pg_raw_types.InputDocumentFileLocation = _Dummy  # type: ignore[attr-defined]
            pg_raw_types.InputPhotoFileLocation = _Dummy  # type: ignore[attr-defined]
            pg_raw_funcs_upload.GetFile = _Dummy  # type: ignore[attr-defined]
            pg_raw_funcs_auth.ExportAuthorization = _Dummy  # type: ignore[attr-defined]
            pg_raw_funcs_auth.ImportAuthorization = _Dummy  # type: ignore[attr-defined]

            for name, mod in (
                ("pyrogram", pg),
                ("pyrogram.types", pg_types),
                ("pyrogram.enums", pg_enums),
                ("pyrogram.errors", pg_errors),
                ("pyrogram.errors.exceptions", pg_exc),
                ("pyrogram.errors.exceptions.flood_420", pg_flood),
                ("pyrogram.errors.exceptions.bad_request_400", pg_bad),
                ("pyrogram.errors.exceptions.unauthorized_401", pg_unauth),
                ("pyrogram.filters", pg_filters),
                ("pyrogram.handlers", pg_handlers),
                ("pyrogram.raw", pg_raw),
                ("pyrogram.raw.types", pg_raw_types),
                ("pyrogram.raw.functions", pg_raw_funcs),
                ("pyrogram.raw.functions.upload", pg_raw_funcs_upload),
                ("pyrogram.raw.functions.auth", pg_raw_funcs_auth),
                ("pyrogram.file_id", pg_file_id),
                ("pyrogram.session", pg_session),
                ("pyrogram.utils", pg_utils),
                ("pyrogram.parser", pg_parser),
                ("pyrogram.client", pg_client),
                ("pyrogram.mime_types", pg_mime),
            ):
                sys.modules[name] = mod


class TestRound6StorageAndMigration(unittest.TestCase):
    """F-01, F-02, F-03, F-07, F-08, F-13 regressions."""

    def tearDown(self):
        shutdown_storage()

    def test_f01_close_does_not_flush_unmodified_files(self):
        """F-01: FileStorageBackend.close() must NOT write or touch JSON files when clean."""
        with tempfile.TemporaryDirectory() as tmp:
            # 1) Empty directory: initialize + close must not create download_history/paused_tasks
            b = FileStorageBackend(data_dir=tmp)
            b.initialize()
            b.close()
            self.assertFalse(os.path.exists(os.path.join(tmp, "download_history.json")))
            self.assertFalse(os.path.exists(os.path.join(tmp, "paused_tasks.json")))

            # 2) Pre-existing files: initialize + close without writes preserves mtime & exact bytes
            hist_path = os.path.join(tmp, "download_history.json")
            paused_path = os.path.join(tmp, "paused_tasks.json")
            orig_hist = '{"completed": [], "failed": [], "chat_titles": {"1": "KeepMe"}}'
            orig_paused = '["-1001_2"]'
            Path(hist_path).write_text(orig_hist, encoding="utf-8")
            Path(paused_path).write_text(orig_paused, encoding="utf-8")
            old_ts = time.time() - 3600
            os.utime(hist_path, (old_ts, old_ts))
            os.utime(paused_path, (old_ts, old_ts))
            mtime_hist = os.path.getmtime(hist_path)
            mtime_paused = os.path.getmtime(paused_path)

            b2 = FileStorageBackend(data_dir=tmp)
            b2.initialize()
            b2.close()
            self.assertEqual(os.path.getmtime(hist_path), mtime_hist)
            self.assertEqual(os.path.getmtime(paused_path), mtime_paused)
            self.assertEqual(Path(hist_path).read_text(encoding="utf-8"), orig_hist)
            self.assertEqual(Path(paused_path).read_text(encoding="utf-8"), orig_paused)

    def test_f02_retry_failed_contract_file_backend(self):
        """F-02: FileStorageBackend.retry_failed() must enqueue into bot_tasks & guard active conflicts."""
        with tempfile.TemporaryDirectory() as tmp:
            b = FileStorageBackend(data_dir=tmp)
            b.initialize()
            try:
                b.mark_failed(
                    None,
                    chat_id=-100300,
                    msg_id=701,
                    display_id="1205-21",
                    file_name="/downloads/bad.mp4",
                    error_message="network reset",
                    total_size=500,
                    source_link="https://t.me/c/300/701",
                    from_user_id=999,
                )
                _, p_before = b.list_pending()
                self.assertEqual(p_before, 0)

                retried = b.retry_failed("1205-21")
                self.assertIsNotNone(retried)
                self.assertEqual(retried.status, "pending")
                self.assertEqual(retried.display_id, "1205-21")
                self.assertEqual(retried.source_link, "https://t.me/c/300/701")
                self.assertEqual(retried.from_user_id, 999)

                # Must now appear in list_pending and be claimable
                pending_rows, p_after = b.list_pending()
                self.assertEqual(p_after, 1)
                self.assertEqual(pending_rows[0].chat_id, -100300)
                self.assertEqual(pending_rows[0].message_id, 701)
                _, f_after = b.list_failed()
                self.assertEqual(f_after, 0)

                claimed = b.claim_next_pending()
                self.assertIsNotNone(claimed)
                self.assertEqual(claimed.chat_id, -100300)
                self.assertEqual(claimed.message_id, 701)

                # Active conflict: same (chat_id, msg_id) is currently fetching -> retry_failed returns None
                # and does NOT pop the failed entry.
                b.mark_failed(
                    None,
                    chat_id=-100300,
                    msg_id=701,
                    display_id="1205-22",
                    file_name="/downloads/bad2.mp4",
                    error_message="conflict test",
                    source_link="https://t.me/c/300/701",
                )
                self.assertIsNone(b.retry_failed("1205-22"))
                failed_rows, f_cnt = b.list_failed()
                self.assertEqual(f_cnt, 1)
                self.assertEqual(failed_rows[0].display_id, "1205-22")

                # Invalid msg_id=0 must be rejected (no unclaimable zombie)
                b.mark_failed(
                    None,
                    chat_id=-100300,
                    msg_id=0,
                    display_id="1205-23",
                    file_name="",
                    error_message="bad msg id",
                )
                self.assertIsNone(b.retry_failed("1205-23"))
            finally:
                b.close()

    def test_f03_next_task_id_survives_empty_active_restart(self):
        """F-03: next_task_id() must never wrap around to 1 after all active tasks finish & restart."""
        with tempfile.TemporaryDirectory() as tmp:
            b = FileStorageBackend(data_dir=tmp)
            b.initialize()
            t1 = b.create_task(TaskRecord(
                task_id=1, display_id="1205-1", task_type="direct", status="pending",
                chat_id=-100400, message_id=10, created_at=100.0,
            ))
            self.assertIsNotNone(t1)
            b.mark_completed(
                1, chat_id=-100400, msg_id=10, display_id="1205-1",
                file_name="/downloads/a.mp4", save_path="/downloads/a.mp4", total_size=1024,
            )
            # Active bot_tasks is now empty
            self.assertEqual(b.list_running(), [])
            b.close()

            # Re-open fresh instance on same directory
            b2 = FileStorageBackend(data_dir=tmp)
            b2.initialize()
            try:
                nxt = b2.next_task_id()
                self.assertGreater(nxt, 1)
                t2 = b2.create_task(TaskRecord(
                    task_id=nxt, display_id="1205-2", task_type="direct", status="pending",
                    chat_id=-100400, message_id=11, created_at=200.0,
                ))
                self.assertIsNotNone(t2)
                # Deleting new task must NOT affect completed task_id=1
                b2.delete_task(str(nxt))
                comp_rows, comp_total = b2.list_completed()
                self.assertEqual(comp_total, 1)
                self.assertEqual(comp_rows[0].message_id, 10)
            finally:
                b2.close()

            # Legacy compatibility: even if task_counter.json lacks last_task_id, scanning _completed prevents wrap
            Path(os.path.join(tmp, "task_counter.json")).write_text(
                json.dumps({"date": "1205", "seq": 1}), encoding="utf-8"
            )
            b3 = FileStorageBackend(data_dir=tmp)
            b3.initialize()
            try:
                self.assertGreater(b3.next_task_id(), 1)
            finally:
                b3.close()

    def test_f07_migration_filters_and_no_pk_pause_match(self):
        """F-07: migrate_json_to_pg filters non-running/null/dup bot_tasks, last-wins failed, no id=%s pause match."""
        spec = importlib.util.spec_from_file_location(
            "migrate_json_to_pg_r6", str(_REPO_ROOT / "scripts" / "migrate_json_to_pg.py")
        )
        mod = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = mod
        spec.loader.exec_module(mod)

        with tempfile.TemporaryDirectory() as tmp:
            log_dir = Path(tmp)
            (log_dir / "download_history.json").write_text(json.dumps({
                "completed": [
                    {"task_id": "1", "chat_id": "-1001", "msg_id": "1", "file_name": "/d/1.mp4", "total_size": 10},
                    {"task_id": "2", "chat_id": "-1001", "msg_id": "2", "file_name": "/d/2.mp4", "total_size": 20},
                ],
                "failed": [
                    {"task_id": "1205-1", "chat_id": -1001, "msg_id": 50, "error_message": "old err", "timestamp": 100},
                    {"task_id": "1205-2", "chat_id": -1001, "msg_id": 50, "error_message": "new err", "timestamp": 200},
                ],
                "chat_titles": {"-1001": "Test"},
            }), encoding="utf-8")
            (log_dir / "bot_tasks.json").write_text(json.dumps([
                {"task_id": None, "chat_id": -1001, "status": "running", "task_type": "direct", "extra_data": {"message_id": 60}},
                {"task_id": 100, "chat_id": -1001, "status": "completed", "task_type": "direct", "extra_data": {"message_id": 61}},
                {"task_id": 101, "chat_id": -1001, "status": "running", "task_type": "direct", "extra_data": {"message_id": 62, "task_id_display": "1205-10"}},
                {"task_id": 101, "chat_id": -1001, "status": "running", "task_type": "direct", "extra_data": {"message_id": 63, "task_id_display": "1205-11"}},
            ]), encoding="utf-8")
            (log_dir / "paused_tasks.json").write_text(json.dumps(["3"]), encoding="utf-8")

            payload = mod.load_json_sources(log_dir)
            self.assertEqual(len(payload.failed), 1)
            self.assertEqual(payload.failed[0]["error_message"], "new err")
            self.assertEqual(len(payload.pending), 1)
            self.assertEqual(payload.pending[0]["legacy_key"], "json:task:101")
            self.assertFalse(payload.pending[0]["is_paused"])
            self.assertEqual(payload.skipped_bot_tasks, 3)

        # Verify SQL in import_to_pg never matches BIGSERIAL `id = %s` for paused sync and checks EXISTS for setval
        src = (_REPO_ROOT / "scripts" / "migrate_json_to_pg.py").read_text(encoding="utf-8")
        self.assertNotIn('clauses.append("id = %s")', src)
        self.assertIn("(SELECT EXISTS (SELECT 1 FROM tgdown_tasks))", src)

    def test_f08_mark_failed_dedup_file_and_pg_sql(self):
        """F-08: Repeated mark_failed for same (chat_id, msg_id) keeps only 1 row; PG locks seq & deduplicates."""
        # 1) File backend behavioral test
        with tempfile.TemporaryDirectory() as tmp:
            b = FileStorageBackend(data_dir=tmp)
            b.initialize()
            try:
                t1 = b.create_task(TaskRecord(
                    task_id=10, display_id="1205-1", task_type="direct", status="downloading",
                    chat_id=-100800, message_id=99, created_at=100.0,
                ))
                b.mark_failed(t1.effective_task_id, chat_id=-100800, msg_id=99, display_id="1205-1",
                              file_name="v.mp4", error_message="err1")
                t2 = b.create_task(TaskRecord(
                    task_id=11, display_id="1205-2", task_type="direct", status="downloading",
                    chat_id=-100800, message_id=99, created_at=200.0,
                ))
                b.mark_failed(t2.effective_task_id, chat_id=-100800, msg_id=99, display_id="1205-2",
                              file_name="v.mp4", error_message="err2")
                rows, total = b.list_failed()
                self.assertEqual(total, 1)
                self.assertEqual(rows[0].error_message, "err2")
            finally:
                b.close()

        # 2) PG backend mock-cursor verification (runs even without PG server)
        executed: List[tuple] = []

        class _FakeCursor:
            def __init__(self, responses):
                self._responses = list(responses)

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def execute(self, sql, params=None):
                executed.append((sql, params))

            def fetchone(self):
                return self._responses.pop(0) if self._responses else None

        class _FakeConn:
            def __init__(self, responses):
                self._responses = responses
                self.committed = False

            def cursor(self):
                return _FakeCursor(self._responses)

            def commit(self):
                self.committed = True

            def rollback(self):
                pass

        pg = object.__new__(PostgresStorageBackend)
        pg._UniqueViolation = type("_UV", (Exception,), {})
        pg._Jsonb = lambda x: x

        # Verify mark_failed executes RETURNING id and DELETE deduplication
        fake_conn = _FakeConn([{"id": 42, "chat_id": -100800, "message_id": 99}])
        pg._exec_with_retry = lambda op, retry_once=True: op(fake_conn)
        pg.mark_failed(
            42, chat_id=-100800, msg_id=99, display_id="1205-2",
            file_name="v.mp4", error_message="err2",
        )
        self.assertTrue(fake_conn.committed)
        self.assertEqual(len(executed), 2)
        self.assertIn("RETURNING id", executed[0][0])
        self.assertIn("DELETE FROM tgdown_tasks", executed[1][0])
        self.assertIn("status = 'failed'", executed[1][0])
        self.assertEqual(executed[1][1], (-100800, 99, 42))

        # Verify next_task_id acquires pg_advisory_xact_lock
        executed.clear()
        fake_conn2 = _FakeConn([{"next_id": 77}])
        pg._exec_with_retry = lambda op, retry_once=True: op(fake_conn2)
        nxt = pg.next_task_id()
        self.assertEqual(nxt, 77)
        self.assertIn("pg_advisory_xact_lock(hashtext('tgdown_tasks_id_seq'))", executed[0][0])

    def test_f13_negative_offset_pause_alias_and_pg_search_sql(self):
        """F-13: negative offset clamped, is_paused resolves aliases, terminal states clear pause, PG SQL escapes."""
        with tempfile.TemporaryDirectory() as tmp:
            b = FileStorageBackend(data_dir=tmp)
            b.initialize()
            try:
                r = b.create_task(TaskRecord(
                    task_id=50, display_id="1205-50", task_type="direct", status="pending",
                    chat_id=-100900, message_id=5, created_at=100.0,
                ))
                self.assertIsNotNone(r)
                # Pause by composite key -> is_paused by internal task_id & display_id must both be True
                b.pause_task("-100900_5")
                self.assertTrue(b.is_paused("-100900_5"))
                self.assertTrue(b.is_paused("50"))
                self.assertTrue(b.is_paused("1205-50"))

                # Negative offset must behave as 0 (not Python negative slice)
                p_rows, p_tot = b.list_pending(offset=-5, limit=10)
                self.assertEqual(p_tot, 1)
                self.assertEqual(len(p_rows), 1)

                # mark_completed clears pause marker
                b.mark_completed(
                    50, chat_id=-100900, msg_id=5, display_id="1205-50",
                    file_name="/downloads/clip_1.mp4", save_path="/downloads/clip_1.mp4", total_size=100,
                )
                self.assertFalse(b.is_paused("-100900_5"))
                self.assertFalse(b.is_paused("50"))
                c_rows, c_tot = b.list_completed(offset=-3, limit=10)
                self.assertEqual(c_tot, 1)
                self.assertEqual(len(c_rows), 1)

                # mark_failed clears pause marker
                b.create_task(TaskRecord(
                    task_id=51, display_id="1205-51", task_type="direct", status="downloading",
                    chat_id=-100900, message_id=6, created_at=101.0,
                ))
                b.pause_task("-100900_6")
                self.assertTrue(b.is_paused("51"))
                b.mark_failed(51, chat_id=-100900, msg_id=6, display_id="1205-51",
                              file_name="bad.mp4", error_message="boom")
                self.assertFalse(b.is_paused("-100900_6"))
                self.assertFalse(b.is_paused("51"))
                f_rows, f_tot = b.list_failed(offset=-2, limit=10)
                self.assertEqual(f_tot, 1)
                self.assertEqual(len(f_rows), 1)

                # Batch task pause marker must NOT be cleared when a single sub-message completes/fails
                b.create_task(TaskRecord(
                    task_id=52, display_id="1205-52", task_type="batch_download", status="downloading",
                    chat_id=-100900, message_id=None, created_at=102.0,
                ))
                b.pause_task("52")
                b.mark_completed(
                    52, chat_id=-100900, msg_id=100, display_id="1205-52",
                    file_name="/downloads/batch_1.mp4", save_path="/downloads/batch_1.mp4", total_size=100,
                )
                self.assertTrue(b.is_paused("52"))
                b.mark_failed(
                    52, chat_id=-100900, msg_id=101, display_id="1205-52",
                    file_name="/downloads/batch_2.mp4", error_message="sub err",
                )
                self.assertTrue(b.is_paused("52"))
                b.pause_task("1205-52")
                b.pause_task("-100900_102")
                b.mark_failed(
                    None, chat_id=-100900, msg_id=102, display_id="1205-52",
                    file_name="/downloads/batch_3.mp4", error_message="sub err no tid",
                )
                self.assertFalse(b.is_paused("-100900_102"))
                self.assertTrue(b.is_paused("1205-52"))
                self.assertTrue(b.is_paused("52"))
            finally:
                b.close()

        # Verify PG SQL escapes wildcards, uses basename regexp_replace, and guards retry_failed
        pg_src = (_REPO_ROOT / "module" / "storage" / "pg_backend.py").read_text(encoding="utf-8")
        self.assertIn("ESCAPE '\\\\'", pg_src)
        self.assertIn("regexp_replace(COALESCE(save_path, '')", pg_src)
        self.assertIn("AND chat_id <> 0 AND message_id IS NOT NULL AND message_id > 0", pg_src)


class TestRound6RuntimeRegressions(unittest.TestCase):
    """F-04, F-05, F-06, F-09, F-10, F-15 runtime regressions."""

    @classmethod
    def setUpClass(cls):
        _ensure_optional_runtime_stubs()

    def tearDown(self):
        shutdown_storage()

    def test_f04_requeue_backfills_in_queue_and_preserves_batch_node(self):
        """F-04: _requeue_item backfills _bot._in_queue (concurrency guard holds) & keeps batch TaskNode intact."""
        import media_downloader as md
        from module import bot as bot_mod
        from module.app import DownloadStatus, TaskNode

        async def _run():
            orig_queue = md.queue
            orig_in_queue = set(bot_mod._bot._in_queue)
            orig_consuming = set(bot_mod._bot._consuming)
            orig_active = runtime.active_downloads
            try:
                md.queue = asyncio.Queue()
                bot_mod._bot._in_queue.clear()
                bot_mod._bot._consuming.clear()
                runtime.active_downloads = 0

                # 1) Single-message task requeue must backfill _bot._in_queue
                single_node = TaskNode(chat_id=-100500, limit=1, task_id=301, task_id_display="1205-301")
                msg = types.SimpleNamespace(id=1001, empty=False)
                await md._reset_task_for_retry(single_node, msg)
                await md._requeue_item(msg, single_node)
                self.assertIn(301, bot_mod._bot._in_queue)
                self.assertEqual(single_node.total_task, 1)
                self.assertEqual(md.queue.qsize(), 1)

                # With max_download_task=1, total_active = 0 + 1 + 0 >= 1 -> consumer guard must block
                with tempfile.TemporaryDirectory() as tmp:
                    init_storage({"storage": {"backend": "file", "file": {"data_dir": tmp}}})
                    get_storage().create_task(TaskRecord(
                        task_id=302, display_id="1205-302", task_type="direct", status="pending",
                        chat_id=-100500, message_id=1002, created_at=100.0,
                    ))
                    orig_app = bot_mod._bot.app
                    orig_client = bot_mod._bot.client
                    bot_mod._bot.app = types.SimpleNamespace(max_download_task=1)
                    bot_mod._bot.client = types.SimpleNamespace()
                    try:
                        await bot_mod._consume_one_pending()
                        # Task 302 must remain pending (guard intercepted claim)
                        pending_rows, p_tot = get_storage().list_pending()
                        self.assertEqual(p_tot, 1)
                        self.assertEqual(pending_rows[0].effective_task_id, 302)
                    finally:
                        bot_mod._bot.app = orig_app
                        bot_mod._bot.client = orig_client
                        shutdown_storage()

                # 2) Multi-message batch TaskNode must NOT lose total_task or sibling statuses
                batch_node = TaskNode(chat_id=-100500, limit=0, task_id=401, task_id_display="1205-401")
                batch_node.total_task = 5
                batch_node.total_download_task = 2
                batch_node.success_download_task = 2
                batch_node.download_status = {
                    2001: DownloadStatus.SuccessDownload,
                    2002: DownloadStatus.Downloading,
                }
                msg2 = types.SimpleNamespace(id=2002, empty=False)
                await md._reset_task_for_retry(batch_node, msg2)
                await md._requeue_item(msg2, batch_node)
                self.assertEqual(batch_node.total_task, 5)
                self.assertEqual(batch_node.total_download_task, 2)
                self.assertEqual(batch_node.download_status[2001], DownloadStatus.SuccessDownload)
                self.assertEqual(batch_node.download_status[2002], DownloadStatus.Downloading)
                self.assertNotIn(401, bot_mod._bot._in_queue)
            finally:
                md.queue = orig_queue
                bot_mod._bot._in_queue = orig_in_queue
                bot_mod._bot._consuming = orig_consuming
                runtime.active_downloads = orig_active

        asyncio.run(_run())

    def test_f05_delete_during_fetching_prevents_resurrection(self):
        """F-05: Deleting a task while get_messages() is blocked aborts handoff (no resurrection)."""
        from module import bot as bot_mod
        from module import download_stat as ds

        async def _run():
            with tempfile.TemporaryDirectory() as tmp:
                init_storage({"storage": {"backend": "file", "file": {"data_dir": tmp}}})
                orig_app = bot_mod._bot.app
                orig_client = bot_mod._bot.client
                orig_bot = bot_mod._bot.bot
                orig_add = bot_mod._bot.add_download_task
                orig_active = runtime.active_downloads
                orig_in_queue = set(bot_mod._bot._in_queue)
                orig_consuming = set(bot_mod._bot._consuming)
                try:
                    tid = get_storage().next_task_id()
                    get_storage().create_task(TaskRecord(
                        id=tid, task_id=tid, display_id="1205-55", task_type="direct", status="pending",
                        chat_id=-100555, message_id=555, created_at=100.0,
                    ))

                    entered = asyncio.Event()
                    release = asyncio.Event()
                    add_calls = []

                    class _BlockingClient:
                        async def get_messages(self, cid, mid):
                            entered.set()
                            await release.wait()
                            return types.SimpleNamespace(
                                id=mid, empty=False,
                                chat=types.SimpleNamespace(id=cid, title="FetchChat"),
                            )

                    async def _spy_add(msg, node):
                        add_calls.append((msg.id, node.task_id))
                        return True

                    bot_mod._bot.app = types.SimpleNamespace(max_download_task=2)
                    bot_mod._bot.client = _BlockingClient()
                    bot_mod._bot.bot = None
                    bot_mod._bot.add_download_task = _spy_add
                    runtime.active_downloads = 0
                    bot_mod._bot._in_queue.clear()
                    bot_mod._bot._consuming.clear()
                    bot_mod._bot._cached_messages.clear()

                    consumer = asyncio.create_task(bot_mod._consume_one_pending())
                    await asyncio.wait_for(entered.wait(), timeout=5.0)

                    # Task is now in 'fetching' state and not yet in _download_result
                    self.assertIsNotNone(get_storage().find_task(str(tid), allowed_statuses=("fetching",)))

                    # Simulate WebUI POST /delete_task?task_id=-100555_555&scope=active
                    deleted = ds.delete_task("-100555_555", allowed_statuses=("fetching", "downloading"))
                    self.assertTrue(deleted)
                    self.assertTrue(ds.is_task_cancelled("-100555_555"))

                    # Unblock get_messages
                    release.set()
                    await asyncio.wait_for(consumer, timeout=5.0)

                    # Must NOT enqueue, must NOT create placeholder, must NOT resurrect in storage
                    self.assertEqual(add_calls, [])
                    dr_chat = ds.snapshot_download_result().get("-100555", {})
                    self.assertNotIn("555", dr_chat)
                    self.assertNotIn(555, dr_chat)
                    self.assertIsNone(get_storage().find_task(str(tid)))
                finally:
                    bot_mod._bot.app = orig_app
                    bot_mod._bot.client = orig_client
                    bot_mod._bot.bot = orig_bot
                    bot_mod._bot.add_download_task = orig_add
                    runtime.active_downloads = orig_active
                    bot_mod._bot._in_queue = orig_in_queue
                    bot_mod._bot._consuming = orig_consuming
                    ds.clear_cancelled_task("-100555_555", str(tid), "1205-55")
                    shutdown_storage()

        asyncio.run(_run())

    def test_f06_remove_pending_status_gate_and_pause_cleanup(self):
        """F-06: delete_task(..., allowed_statuses=('pending', 'interrupted')) gates downloading & clears pause."""
        from module import download_stat as ds

        with tempfile.TemporaryDirectory() as tmp:
            init_storage({"storage": {"backend": "file", "file": {"data_dir": tmp}}})
            try:
                p_tid = get_storage().next_task_id()
                d_tid = get_storage().next_task_id()
                get_storage().create_task(TaskRecord(
                    id=p_tid, task_id=p_tid, display_id="1205-61", task_type="direct",
                    status="pending", chat_id=-100600, message_id=61, created_at=100.0,
                ))
                get_storage().create_task(TaskRecord(
                    id=d_tid, task_id=d_tid, display_id="1205-62", task_type="direct",
                    status="downloading", chat_id=-100600, message_id=62, created_at=101.0,
                ))
                ds.pause_task("-100600_61")
                ds.pause_task("-100600_62")

                # Pending task deleted + pause cleared
                self.assertTrue(ds.delete_task(p_tid, allowed_statuses=("pending", "interrupted")))
                self.assertIsNone(get_storage().find_task(str(p_tid)))
                self.assertFalse(ds.is_task_paused("-100600_61"))
                self.assertFalse(get_storage().is_paused("-100600_61"))

                # Downloading task refused + pause preserved
                self.assertFalse(ds.delete_task(d_tid, allowed_statuses=("pending", "interrupted")))
                self.assertIsNotNone(get_storage().find_task(str(d_tid), allowed_statuses=("downloading",)))
                self.assertTrue(get_storage().is_paused("-100600_62"))
            finally:
                ds.clear_cancelled_task("-100600_61", str(p_tid), "1205-61")
                ds.resume_task("-100600_62")
                shutdown_storage()

    def test_f09_resume_recognizes_real_floodwait_exception(self):
        """F-09: download_media pre-loop catches real FloodWait(value=120), updates _unified_flood_wait, sleeps, no retry burned."""
        import pyrogram
        import media_downloader as md
        from module.app import DownloadStatus, TaskNode

        async def _run():
            with tempfile.TemporaryDirectory() as tmp:
                init_storage({"storage": {"backend": "file", "file": {"data_dir": tmp}}})
                final_path = os.path.join(tmp, "video.mp4")
                temp_path = os.path.join(tmp, "video.mp4.part")
                pyro_temp = temp_path + ".temp"
                # Create >= 1MB .temp file so pre-loop resume branch triggers
                with open(pyro_temp, "wb") as f:
                    f.write(b"x" * (1024 * 1024 + 16))

                orig_resume = md._resume_download_from_temp
                orig_sleep = md._heartbeat_sleep
                orig_fetch = md._safe_fetch_message
                orig_fw = dict(md._unified_flood_wait)
                orig_get_file_name = md._get_media_meta

                sleep_calls = []
                resume_calls = 0

                async def _fake_fetch(client, msg, **kw):
                    return msg, False

                async def _fake_resume(client, msg, tname, msize, node, uiname, st):
                    nonlocal resume_calls
                    resume_calls += 1
                    if resume_calls == 1:
                        raise pyrogram.errors.exceptions.flood_420.FloodWait(120)
                    # On second iteration, prove retry was not consumed by stopping cleanly
                    raise pyrogram.StopTransmission()

                async def _fake_sleep(sec, ckey, task_id=None):
                    sleep_calls.append(sec)

                async def _fake_get_meta(chat_id, message, media_obj, media_type, **_kwargs):
                    return final_path, temp_path, "mp4"

                try:
                    md._resume_download_from_temp = _fake_resume
                    md._heartbeat_sleep = _fake_sleep
                    md._safe_fetch_message = _fake_fetch
                    md._get_media_meta = _fake_get_meta
                    md._unified_flood_wait["until"] = 0
                    md._unified_flood_wait["reason"] = ""

                    fake_media = types.SimpleNamespace(
                        file_name="video.mp4",
                        file_size=5 * 1024 * 1024,
                        mime_type="video/mp4",
                    )
                    fake_msg = types.SimpleNamespace(
                        id=9001,
                        chat=types.SimpleNamespace(id=-100999, title="FWChat"),
                        media=types.SimpleNamespace(value="video"),
                        video=fake_media,
                        empty=False,
                    )
                    node = TaskNode(chat_id=-100999, limit=1, task_id=901, task_id_display="1205-901")

                    before = time.time()
                    status, _, _ = await md.download_media(
                        client=types.SimpleNamespace(),
                        message=fake_msg,
                        media_types=["video"],
                        file_formats={"video": ["all"]},
                        node=node,
                    )
                    self.assertEqual(status, DownloadStatus.SkipDownload)
                    self.assertEqual(resume_calls, 2)
                    self.assertGreaterEqual(md._unified_flood_wait["until"], before + 120)
                    self.assertEqual(sleep_calls, [125])
                finally:
                    md._resume_download_from_temp = orig_resume
                    md._heartbeat_sleep = orig_sleep
                    md._safe_fetch_message = orig_fetch
                    md._get_media_meta = orig_get_file_name
                    md._unified_flood_wait.update(orig_fw)
                    shutdown_storage()

        asyncio.run(_run())

    def test_f10_consume_enqueue_failure_does_not_leak_placeholder(self):
        """F-10: When add_download_task returns False, _download_result has no leaked placeholder."""
        from module import bot as bot_mod
        from module import download_stat as ds

        async def _run():
            with tempfile.TemporaryDirectory() as tmp:
                init_storage({"storage": {"backend": "file", "file": {"data_dir": tmp}}})
                orig_app = bot_mod._bot.app
                orig_client = bot_mod._bot.client
                orig_bot = bot_mod._bot.bot
                orig_add = bot_mod._bot.add_download_task
                orig_active = runtime.active_downloads
                orig_in_queue = set(bot_mod._bot._in_queue)
                orig_consuming = set(bot_mod._bot._consuming)
                try:
                    tid = get_storage().next_task_id()
                    get_storage().create_task(TaskRecord(
                        id=tid, task_id=tid, display_id="1205-100", task_type="direct", status="pending",
                        chat_id=-100101, message_id=101, created_at=100.0,
                    ))

                    class _OkClient:
                        async def get_messages(self, cid, mid):
                            return types.SimpleNamespace(
                                id=mid, empty=False,
                                chat=types.SimpleNamespace(id=cid, title="QChat"),
                            )

                    async def _fail_add(msg, node):
                        return False

                    bot_mod._bot.app = types.SimpleNamespace(max_download_task=2)
                    bot_mod._bot.client = _OkClient()
                    bot_mod._bot.bot = None
                    bot_mod._bot.add_download_task = _fail_add
                    runtime.active_downloads = 0
                    bot_mod._bot._in_queue.clear()
                    bot_mod._bot._consuming.clear()
                    bot_mod._bot._cached_messages.clear()

                    await bot_mod._consume_one_pending()

                    dr_chat = ds.snapshot_download_result().get("-100101", {})
                    self.assertNotIn("101", dr_chat)
                    self.assertNotIn(101, dr_chat)
                    self.assertNotIn(tid, bot_mod._bot._in_queue)
                finally:
                    bot_mod._bot.app = orig_app
                    bot_mod._bot.client = orig_client
                    bot_mod._bot.bot = orig_bot
                    bot_mod._bot.add_download_task = orig_add
                    runtime.active_downloads = orig_active
                    bot_mod._bot._in_queue = orig_in_queue
                    bot_mod._bot._consuming = orig_consuming
                    shutdown_storage()

        asyncio.run(_run())

    def test_f11_f12_f14_f15_frontend_docker_and_threadsafe_dispatch(self):
        """F-11/F-12/F-14/F-15: XSS URL filter, modal/poll seq guards, tzdata in Dockerfile, call_soon_threadsafe."""
        html = (_REPO_ROOT / "module" / "templates" / "index.html").read_text(encoding="utf-8")
        self.assertIn("const safeHttpUrl", html)
        self.assertIn("/^https?:\\/\\//i.test(", html)
        self.assertIn("safeHttpUrl(t.source_link)", html)
        self.assertIn("const reqSeq = ++dm.seq;", html)
        self.assertIn("if (dm.seq !== reqSeq || !dm.open) return;", html)
        self.assertIn("inFlight.pendingPoll", html)
        self.assertIn("inFlight.completedPoll", html)
        self.assertIn("pruneSelectedForTab", html)
        self.assertIn("if (!res.ok || (s !== 'pause' && s !== 'continue'))", html)
        self.assertIn("state.completedSeq++;\n      state.completedLoading = false;", html.replace("\r\n", "\n"))

        dockerfile = (_REPO_ROOT / "Dockerfile").read_text(encoding="utf-8")
        runtime_stage = dockerfile.split("AS runtime", 1)[1]
        self.assertIn("tzdata", runtime_stage)

        web_src = (_REPO_ROOT / "module" / "web.py").read_text(encoding="utf-8")
        self.assertIn("runtime.call_soon_threadsafe(cleanup_pending_task_memory", web_src)

        # Verify runtime.call_soon_threadsafe actually executes on the event-loop thread
        async def _check_loop_thread():
            loop = asyncio.get_running_loop()
            loop_tid = threading.get_ident()
            orig_loop = runtime.loop
            runtime.loop = loop
            ran_on = []
            done = threading.Event()
            try:
                def _cb(val):
                    ran_on.append((threading.get_ident(), val))
                    done.set()

                def _worker():
                    ok = runtime.call_soon_threadsafe(_cb, 123)
                    self.assertTrue(ok)

                t = threading.Thread(target=_worker)
                t.start()
                t.join(timeout=5)
                await asyncio.sleep(0.05)
                self.assertTrue(done.is_set())
                self.assertEqual(ran_on, [(loop_tid, 123)])
            finally:
                runtime.loop = orig_loop

        asyncio.run(_check_loop_thread())


if __name__ == "__main__":
    unittest.main(verbosity=2)
