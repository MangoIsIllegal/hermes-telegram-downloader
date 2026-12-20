#!/usr/bin/env python3
"""Regression tests for TaskNotifier.send_initial_card exception isolation & direct_download defense-in-depth.

Pure stdlib unittest (works both with and without Pyrogram installed).
Covers:
1) Edit path generic RPCError (non-FloodWait) -> never raises, keeps existing card with edit_skipped semantics
2) Send path generic Exception -> never raises, returns None
3) Deleted card -> fallback send generic Exception -> never raises, marks card_deleted and returns None
4) direct_download (normal enqueue + dedupe-skip) and _finish_forward_media with monkeypatched raising
   send_initial_card -> task is still persisted / enqueued without bubbling to "Forward background enqueue failed"
5) Existing FloodWait / MessageNotModified / GlobalEditGate isolation semantics remain intact
"""

from __future__ import annotations

import asyncio
import os
import sys
import tempfile
import time
import types
import unittest
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional
from unittest import mock

_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from module.language import Language, set_language
from module.notify import (
    GlobalEditGate,
    TaskNotifier,
    TaskPhase,
    TaskStats,
)


class _FakeRPCError(Exception):
    """Simulated Telegram 500/400 generic RPCError (non-FloodWait)."""


class _FakeInternalServerError(_FakeRPCError):
    """Simulated Telegram 500 INTERNAL_SERVER_ERROR."""


class _FakeFloodWait(Exception):
    def __init__(self, value: int):
        super().__init__(f"FLOOD_WAIT_{value}")
        self.value = value


# Name must match _is_exception_named("FloodWait")
FloodWait = type("FloodWait", (_FakeFloodWait,), {})


class MessageNotModified(Exception):
    """Simulated Telegram MessageNotModified error."""


class MessageIdInvalid(Exception):
    """Simulated Telegram MessageIdInvalid (deleted card) error."""


@dataclass
class _FakeNode:
    bot: Any = None
    chat_id: int = -1001234567890
    from_user_id: int = 9001
    reply_message_id: int = 0
    reply_chat_id: int = 9001
    limit: int = 1
    task_id: int = 101
    task_id_display: str = "1207-101"
    source_chat_id: int = -1001234567890
    source_message_id: int = 42
    source_chat_title: str = "测试频道"
    current_file_name: str = "demo_video.mp4"
    phase: str = ""
    card_deleted: bool = False
    final_notified: bool = False
    is_running: bool = False
    is_stop_transmission: bool = False
    last_edit_msg: str = ""
    last_keyboard_sig: str = ""
    last_card_edit_time: float = 0.0
    last_reply_time: float = 0.0
    last_progress_key: Any = None
    last_progress_pct: int = -1
    next_edit_pct: int = 20
    flood_wait_until: float = 0.0
    total_task: int = 0
    total_download_task: int = 0
    success_download_task: int = 0
    failed_download_task: int = 0
    skip_download_task: int = 0
    total_forward_task: int = 0
    success_forward_task: int = 0
    failed_forward_task: int = 0
    skip_forward_task: int = 0
    download_status: Dict[int, Any] = field(default_factory=dict)
    upload_stat_dict: Dict[int, Any] = field(default_factory=dict)
    cloud_drive_upload_stat_dict: Dict[int, Any] = field(default_factory=dict)
    task_type: Any = field(default_factory=lambda: types.SimpleNamespace(name="Download"))


class _FakeBotClient:
    def __init__(self):
        self.sent: List[Dict[str, Any]] = []
        self.edited: List[Dict[str, Any]] = []
        self.send_side_effects: List[Any] = []
        self.edit_side_effects: List[Any] = []
        self._next_id = 5000
        self.is_connected = True

    async def send_message(self, chat_id, text, **kwargs):
        if self.send_side_effects:
            eff = self.send_side_effects.pop(0)
            if isinstance(eff, BaseException):
                raise eff
        self._next_id += 1
        rec = {"chat_id": chat_id, "text": text, "id": self._next_id, **kwargs}
        self.sent.append(rec)
        return types.SimpleNamespace(id=self._next_id, chat=types.SimpleNamespace(id=chat_id))

    async def edit_message_text(self, chat_id, message_id, text, **kwargs):
        if self.edit_side_effects:
            eff = self.edit_side_effects.pop(0)
            if isinstance(eff, BaseException):
                raise eff
        rec = {"chat_id": chat_id, "message_id": int(message_id), "text": text, **kwargs}
        self.edited.append(rec)
        return types.SimpleNamespace(id=int(message_id), chat=types.SimpleNamespace(id=chat_id))


class _FakeUserClient:
    def __init__(self, *, is_connected: bool = True, handler=None):
        self.is_connected = is_connected
        self._handler = handler
        self.get_messages_calls: List[Any] = []

    async def get_messages(self, chat_id, message_id):
        self.get_messages_calls.append((chat_id, message_id))
        if self._handler is not None:
            return await self._handler(chat_id, message_id)
        return None


def _make_forwarded_video_msg(
    *,
    pm_msg_id: int = 801,
    user_id: int = 9001,
    source_chat_id: int = -1001234567890,
    source_message_id: int = 42,
    source_title: str = "测试频道",
    file_name: str = "isolation_clip.mp4",
    file_unique_id: str = "AgAD_ISO_001",
    file_size: int = 80 * 1024 * 1024,
):
    video_obj = types.SimpleNamespace(
        file_id=f"FID_{pm_msg_id}",
        file_unique_id=file_unique_id,
        file_name=file_name,
        file_size=file_size,
        mime_type="video/mp4",
        width=1920,
        height=1080,
        duration=120,
    )
    fwd_chat = types.SimpleNamespace(
        id=source_chat_id,
        title=source_title,
        username="",
    )
    return types.SimpleNamespace(
        id=pm_msg_id,
        text=None,
        caption=None,
        chat=types.SimpleNamespace(id=user_id, title=None, first_name="TestUser", username="testuser"),
        from_user=types.SimpleNamespace(id=user_id, first_name="TestUser"),
        media=types.SimpleNamespace(value="video"),
        video=video_obj,
        photo=None,
        media_group_id=None,
        forward_from_chat=fwd_chat,
        forward_from_message_id=source_message_id,
        empty=False,
        date=None,
    )


def _make_source_video_msg(
    *,
    source_chat_id: int = -1001234567890,
    source_message_id: int = 42,
    source_title: str = "测试频道",
    file_name: str = "isolation_clip.mp4",
    file_unique_id: str = "AgAD_ISO_001",
    file_size: int = 80 * 1024 * 1024,
):
    video_obj = types.SimpleNamespace(
        file_id=f"SRC_FID_{source_message_id}",
        file_unique_id=file_unique_id,
        file_name=file_name,
        file_size=file_size,
        mime_type="video/mp4",
        width=1920,
        height=1080,
        duration=120,
    )
    return types.SimpleNamespace(
        id=source_message_id,
        text=None,
        caption=None,
        chat=types.SimpleNamespace(id=source_chat_id, title=source_title, username=""),
        media=types.SimpleNamespace(value="video"),
        video=video_obj,
        photo=None,
        media_group_id=None,
        empty=False,
        date=None,
    )


class TestSendInitialCardIsolation(unittest.TestCase):
    """Unit tests for TaskNotifier.send_initial_card exception isolation (Fix A)."""

    def setUp(self):
        set_language(Language.ZH)

    def test_1_edit_path_generic_rpc_error_does_not_raise_and_keeps_existing_card(self):
        async def _run():
            now = [1000.0]
            gate = GlobalEditGate(max_per_min=10, clock=lambda: now[0])
            notifier = TaskNotifier(edit_gate=gate, clock=lambda: now[0])
            bot = _FakeBotClient()
            bot.edit_side_effects.append(_FakeInternalServerError("500 INTERNAL_SERVER_ERROR"))

            ack = types.SimpleNamespace(id=777, chat=types.SimpleNamespace(id=9001))
            node = _FakeNode(bot=bot, task_id=1, task_id_display="1207-01")

            sent = await notifier.send_initial_card(
                bot,
                9001,
                node,
                TaskPhase.QUEUED,
                reply_to_message_id=801,
                existing_message=ack,
            )

            self.assertIs(sent, ack)
            self.assertEqual(node.reply_message_id, 777)
            self.assertEqual(node.reply_chat_id, 9001)
            self.assertEqual(node.phase, TaskPhase.QUEUED.value)
            self.assertFalse(node.card_deleted)
            # edit_skipped=True semantics: empty signature so future refresh overwrites Ack
            self.assertEqual(node.last_edit_msg, "")
            self.assertEqual(node.last_keyboard_sig, "")
            self.assertEqual(node.last_card_edit_time, 0.0)
            # Non-FloodWait error MUST NOT activate FloodWait suppression on GlobalEditGate
            self.assertFalse(gate.is_flood_active(now=now[0]))
            self.assertEqual(len(bot.sent), 0)

        asyncio.run(_run())

    def test_2_send_path_generic_exception_does_not_raise_and_returns_none(self):
        async def _run():
            now = [1000.0]
            gate = GlobalEditGate(max_per_min=10, clock=lambda: now[0])
            notifier = TaskNotifier(edit_gate=gate, clock=lambda: now[0])
            bot = _FakeBotClient()
            bot.send_side_effects.append(ConnectionError("network reset by peer"))

            node = _FakeNode(bot=bot, task_id=2, task_id_display="1207-02")

            sent = await notifier.send_initial_card(
                bot,
                9001,
                node,
                TaskPhase.QUEUED,
                reply_to_message_id=802,
            )

            self.assertIsNone(sent)
            self.assertEqual(node.reply_message_id, 0)
            self.assertEqual(node.reply_chat_id, 9001)
            self.assertEqual(node.phase, TaskPhase.QUEUED.value)
            self.assertFalse(gate.is_flood_active(now=now[0]))

        asyncio.run(_run())

    def test_3_deleted_card_fallback_send_generic_exception_does_not_raise(self):
        async def _run():
            now = [1000.0]
            gate = GlobalEditGate(max_per_min=10, clock=lambda: now[0])
            notifier = TaskNotifier(edit_gate=gate, clock=lambda: now[0])
            bot = _FakeBotClient()
            bot.edit_side_effects.append(MessageIdInvalid("400 MESSAGE_ID_INVALID"))
            bot.send_side_effects.append(_FakeRPCError("502 BAD_GATEWAY"))

            ack = types.SimpleNamespace(id=778, chat=types.SimpleNamespace(id=9001))
            node = _FakeNode(bot=bot, task_id=3, task_id_display="1207-03")

            sent = await notifier.send_initial_card(
                bot,
                9001,
                node,
                TaskPhase.QUEUED,
                reply_to_message_id=803,
                existing_message=ack,
            )

            self.assertIsNone(sent)
            self.assertTrue(node.card_deleted)
            self.assertEqual(node.reply_message_id, 0)
            self.assertEqual(node.reply_chat_id, 9001)
            self.assertEqual(node.phase, TaskPhase.QUEUED.value)
            self.assertFalse(gate.is_flood_active(now=now[0]))

        asyncio.run(_run())

    def test_3b_render_exception_isolated_on_both_edit_and_send_paths(self):
        async def _run():
            now = [1000.0]
            gate = GlobalEditGate(max_per_min=10, clock=lambda: now[0])
            notifier = TaskNotifier(edit_gate=gate, clock=lambda: now[0])
            bot = _FakeBotClient()
            ack = types.SimpleNamespace(id=779, chat=types.SimpleNamespace(id=9001))

            with mock.patch("module.notify.render_task_card", side_effect=ValueError("render boom")):
                node_edit = _FakeNode(bot=bot, task_id=31, task_id_display="1207-31")
                sent_edit = await notifier.send_initial_card(
                    bot, 9001, node_edit, TaskPhase.QUEUED, existing_message=ack
                )
                self.assertIs(sent_edit, ack)
                self.assertEqual(node_edit.reply_message_id, 779)
                self.assertEqual(node_edit.last_edit_msg, "")

                node_send = _FakeNode(bot=bot, task_id=32, task_id_display="1207-32")
                sent_send = await notifier.send_initial_card(
                    bot, 9001, node_send, TaskPhase.QUEUED
                )
                self.assertIsNone(sent_send)
                self.assertEqual(node_send.reply_message_id, 0)
                self.assertEqual(node_send.phase, TaskPhase.QUEUED.value)

            self.assertEqual(len(bot.edited), 0)
            self.assertEqual(len(bot.sent), 0)

        asyncio.run(_run())

    def test_5_floodwait_message_not_modified_and_gate_semantics_preserved(self):
        async def _run():
            now = [2000.0]
            propagated: List[int] = []
            gate = GlobalEditGate(max_per_min=10, clock=lambda: now[0])
            notifier = TaskNotifier(
                edit_gate=gate,
                clock=lambda: now[0],
                flood_wait_hook=lambda sec, _r: propagated.append(sec),
            )
            bot = _FakeBotClient()

            # 5a) MessageNotModified on edit -> returns existing card, NOT edit_skipped
            ack_same = types.SimpleNamespace(id=810, chat=types.SimpleNamespace(id=9001))
            node_same = _FakeNode(bot=bot, task_id=50, task_id_display="1207-50")
            bot.edit_side_effects.append(MessageNotModified("MESSAGE_NOT_MODIFIED"))
            sent_same = await notifier.send_initial_card(
                bot, 9001, node_same, TaskPhase.QUEUED, existing_message=ack_same
            )
            self.assertIs(sent_same, ack_same)
            self.assertEqual(node_same.reply_message_id, 810)
            self.assertNotEqual(node_same.last_edit_msg, "")
            self.assertFalse(gate.is_flood_active(now=now[0]))

            # 5b) Edit path FloodWait(6854) -> returns existing card, opens GlobalEditGate flood
            #     cooldown, sets node.flood_wait_until, NEVER propagates to user client hook
            ack_fw = types.SimpleNamespace(id=811, chat=types.SimpleNamespace(id=9001))
            node_fw = _FakeNode(bot=bot, task_id=51, task_id_display="1207-51")
            bot.edit_side_effects.append(FloodWait(6854))
            sent_fw = await notifier.send_initial_card(
                bot, 9001, node_fw, TaskPhase.QUEUED, existing_message=ack_fw
            )
            self.assertIs(sent_fw, ack_fw)
            self.assertEqual(node_fw.reply_message_id, 811)
            self.assertEqual(node_fw.last_edit_msg, "")
            self.assertTrue(gate.is_flood_active(now=now[0]))
            self.assertAlmostEqual(gate.flood_until, 2000.0 + 6854.0 + 1.0, places=3)
            self.assertAlmostEqual(node_fw.flood_wait_until, 2000.0 + 6854.0 + 1.0, places=3)
            self.assertEqual(propagated, [])

            # 5c) While GlobalEditGate flood is active, next edit is skipped without hitting RPC
            ack_gated = types.SimpleNamespace(id=812, chat=types.SimpleNamespace(id=9001))
            node_gated = _FakeNode(bot=bot, task_id=52, task_id_display="1207-52")
            bot.edit_side_effects.append(AssertionError("RPC must not be called while gate is flooded"))
            sent_gated = await notifier.send_initial_card(
                bot, 9001, node_gated, TaskPhase.QUEUED, existing_message=ack_gated
            )
            self.assertIs(sent_gated, ack_gated)
            self.assertEqual(node_gated.reply_message_id, 812)
            self.assertEqual(node_gated.last_edit_msg, "")
            bot.edit_side_effects.clear()

            # 5d) Send path FloodWait(120) -> returns None, updates cooldown, does not raise
            gate.reset()
            node_send_fw = _FakeNode(bot=bot, task_id=53, task_id_display="1207-53")
            bot.send_side_effects.append(FloodWait(120))
            sent_s_fw = await notifier.send_initial_card(
                bot, 9001, node_send_fw, TaskPhase.QUEUED
            )
            self.assertIsNone(sent_s_fw)
            self.assertTrue(gate.is_flood_active(now=now[0]))
            self.assertAlmostEqual(node_send_fw.flood_wait_until, 2000.0 + 120.0 + 1.0, places=3)

            # 5e) Deleted card -> fallback send FloodWait(90) -> returns None, card_deleted=True
            gate.reset()
            ack_del = types.SimpleNamespace(id=813, chat=types.SimpleNamespace(id=9001))
            node_del_fw = _FakeNode(bot=bot, task_id=54, task_id_display="1207-54")
            bot.edit_side_effects.append(MessageIdInvalid("400 MESSAGE_ID_INVALID"))
            bot.send_side_effects.append(FloodWait(90))
            sent_del_fw = await notifier.send_initial_card(
                bot, 9001, node_del_fw, TaskPhase.QUEUED, existing_message=ack_del
            )
            self.assertIsNone(sent_del_fw)
            self.assertTrue(node_del_fw.card_deleted)
            self.assertTrue(gate.is_flood_active(now=now[0]))
            self.assertAlmostEqual(node_del_fw.flood_wait_until, 2000.0 + 90.0 + 1.0, places=3)

        asyncio.run(_run())


class TestDirectDownloadAndForwardEnqueueIsolation(unittest.TestCase):
    """Integration tests: direct_download & _finish_forward_media persist tasks even if send_initial_card raises."""

    def setUp(self):
        from scripts.test_round6_regressions import _ensure_optional_runtime_stubs

        _ensure_optional_runtime_stubs()
        set_language(Language.ZH)

        from module.notify import global_edit_gate
        from module.storage import init_storage
        from module.dedupe import (
            DedupeConfig,
            DedupeService,
            JsonDedupeStore,
            set_dedupe_service,
        )

        global_edit_gate.reset()
        self._tmpdir = tempfile.TemporaryDirectory()
        init_storage({"storage": {"backend": "file", "file": {"data_dir": self._tmpdir.name}}})

        self.json_idx_path = os.path.join(self._tmpdir.name, "dedupe_index.json")
        self.json_store = JsonDedupeStore(self.json_idx_path)
        self.json_store.initialize()
        self.dedupe_svc = DedupeService(
            config=DedupeConfig(enabled=True, json_fallback_path=self.json_idx_path),
            store=self.json_store,
        )
        set_dedupe_service(self.dedupe_svc)

        import module.bot as bot_mod

        self._bot_mod = bot_mod
        self._orig_bot = bot_mod._bot.bot
        self._orig_client = bot_mod._bot.client
        self._orig_app = bot_mod._bot.app
        bot_mod._bot.task_node.clear()
        bot_mod._bot._cached_messages.clear()
        bot_mod._bot._in_queue.clear()
        bot_mod._bot._consuming.clear()
        bot_mod._bg_tasks.clear()
        bot_mod._bot.app = None

    def tearDown(self):
        from module.dedupe import shutdown_dedupe
        from module.storage import shutdown_storage

        bot_mod = self._bot_mod
        bot_mod._bot.bot = self._orig_bot
        bot_mod._bot.client = self._orig_client
        bot_mod._bot.app = self._orig_app
        bot_mod._bot.task_node.clear()
        bot_mod._bot._cached_messages.clear()
        bot_mod._bot._in_queue.clear()
        bot_mod._bot._consuming.clear()
        bot_mod._bg_tasks.clear()
        shutdown_dedupe()
        shutdown_storage()
        self._tmpdir.cleanup()

    def test_4a_forward_enqueue_succeeds_even_when_send_initial_card_raises_runtime_error(self):
        async def _run():
            bot_mod = self._bot_mod
            from module.storage import get_storage

            fake_bot = _FakeBotClient()
            src_msg = _make_source_video_msg(
                source_chat_id=-1001234567890,
                source_message_id=42,
                file_name="enqueue_must_survive.mp4",
                file_unique_id="AgAD_SURVIVE_001",
            )

            async def _get_src(_cid, _mid):
                return src_msg

            fake_user = _FakeUserClient(is_connected=True, handler=_get_src)
            bot_mod._bot.bot = fake_bot
            bot_mod._bot.client = fake_user

            fwd_msg = _make_forwarded_video_msg(
                pm_msg_id=901,
                user_id=9001,
                source_chat_id=-1001234567890,
                source_message_id=42,
                file_name="enqueue_must_survive.mp4",
                file_unique_id="AgAD_SURVIVE_001",
            )
            ack_msg = types.SimpleNamespace(id=7001, chat=types.SimpleNamespace(id=9001))

            calls: List[Any] = []

            async def _boom_send_initial_card(*args, **kwargs):
                calls.append((args, kwargs))
                raise RuntimeError("simulated notifier regression")

            with mock.patch.object(
                bot_mod.task_notifier,
                "send_initial_card",
                side_effect=_boom_send_initial_card,
            ):
                await bot_mod._finish_forward_media(
                    client=fake_bot,
                    message=fwd_msg,
                    ack_message=ack_msg,
                    source_chat_id=-1001234567890,
                    source_message_id=42,
                    source_chat_title="测试频道",
                    fwd_username="",
                    source_link="https://t.me/c/1234567890/42",
                )

            from module.task_store import get_pending_tasks

            self.assertEqual(len(calls), 1)
            # Task MUST be persisted in storage and active in _bot.task_node
            pending = get_pending_tasks()
            self.assertEqual(len(pending), 1, f"Expected 1 persisted pending task, got {pending}")
            self.assertEqual(int(pending[0]["chat_id"]), -1001234567890)
            self.assertEqual(int(pending[0]["extra_data"]["message_id"]), 42)
            self.assertEqual(len(bot_mod._bot.task_node), 1)
            node = next(iter(bot_mod._bot.task_node.values()))
            self.assertTrue(node.is_running)
            # Outer _finish_forward_media error handler MUST NOT have edited ack into an error card
            self.assertEqual(len(fake_bot.edited), 0)

        asyncio.run(_run())

    def test_4b_direct_download_dedupe_skip_persists_when_send_initial_card_raises(self):
        async def _run():
            bot_mod = self._bot_mod
            from module.dedupe import MediaIndexRecord
            from module.storage import get_storage

            # Seed dedupe index with an existing downloaded file so precheck triggers should_skip=True
            existing_file = os.path.join(self._tmpdir.name, "already_here.mp4")
            with open(existing_file, "wb") as fp:
                fp.write(b"x" * 1024)
            self.json_store.upsert_media(
                MediaIndexRecord(
                    file_unique_id="AgAD_DUP_SKIP_001",
                    chat_id=-1001234567890,
                    message_id=10,
                    chat_title="测试频道",
                    media_type="video",
                    raw_file_name="already_here.mp4",
                    file_size=1024,
                    rel_path=existing_file,
                    status="active",
                )
            )

            fake_bot = _FakeBotClient()
            fake_user = _FakeUserClient(is_connected=True)
            bot_mod._bot.bot = fake_bot
            bot_mod._bot.client = fake_user

            pm_msg = _make_forwarded_video_msg(
                pm_msg_id=902,
                user_id=9001,
                source_chat_id=-1001234567890,
                source_message_id=43,
                file_name="already_here.mp4",
                file_unique_id="AgAD_DUP_SKIP_001",
                file_size=1024,
            )
            src_msg = _make_source_video_msg(
                source_chat_id=-1001234567890,
                source_message_id=43,
                file_name="already_here.mp4",
                file_unique_id="AgAD_DUP_SKIP_001",
                file_size=1024,
            )
            ack_msg = types.SimpleNamespace(id=7002, chat=types.SimpleNamespace(id=9001))

            calls: List[Any] = []

            async def _boom_send_initial_card(*args, **kwargs):
                calls.append((args, kwargs))
                raise RuntimeError("simulated notifier regression on dedupe skip")

            with mock.patch.object(
                bot_mod.task_notifier,
                "send_initial_card",
                side_effect=_boom_send_initial_card,
            ):
                await bot_mod.direct_download(
                    bot_mod._bot,
                    -1001234567890,
                    pm_msg,
                    src_msg,
                    fake_user,
                    source_chat_id=-1001234567890,
                    source_message_id=43,
                    source_chat_title="测试频道",
                    existing_reply_message=ack_msg,
                    effective_message_id=43,
                    source_link="https://t.me/c/1234567890/43",
                    use_bot_client=False,
                )

            self.assertEqual(len(calls), 1)
            # Storage MUST have recorded the skipped task despite send_initial_card raising
            skipped_rec = get_storage().find_task("-1001234567890_43")
            self.assertIsNotNone(skipped_rec, "Expected dedupe-skipped task to be persisted in storage")
            self.assertEqual(skipped_rec.status, "skipped")

        asyncio.run(_run())


if __name__ == "__main__":
    unittest.main(verbosity=2)
