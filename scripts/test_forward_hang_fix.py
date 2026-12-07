#!/usr/bin/env python3
"""Regression tests for forwarded media hang fix (FORWARD_HANG_REVIEW).

Covers:
- T1: get_messages hangs forever -> handler returns <0.5s with Ack; bg timeout enqueues; strict 1-task-1-card
- T2: Connection lost / OSError -> single call only (no 3x15s, no 2nd link retry); no throttle pollution
- T3: User Client disconnected -> 0 get_messages calls; immediate fallback enqueue
- T4: 3 concurrent forwards + /help -> all 4 handlers return <0.5s without blocking each other
- T5: ChannelPrivate / empty -> Bot Client fallback (node.client is _bot.bot), composite key consistent,
      restart recovery via _consume_one_pending uses _bot.bot, _get_media_meta uses source_chat_title,
      direct upload also assigns _bot.bot
- T6: Local dedupe hit -> instant SKIPPED card (no Ack, 0 source fetch calls, canonical source IDs)
- T7: Rapid duplicate forward of same channel message -> unique constraint rejects 2nd, edits 2nd Ack to duplicate
- T8: Deleted Ack card fallback resend (no double card), background error updates Ack (no stuck Ack), ok path
- T9: retry() timeout & no trailing sleep after final attempt
"""

from __future__ import annotations

import asyncio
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

import module.bot as bot_mod
import module.pyrogram_extension as pe_mod
from module.app import Application
from module.dedupe import (
    DedupeConfig,
    DedupeService,
    JsonDedupeStore,
    MediaCandidate,
    MediaIndexRecord,
    extract_media_candidate,
    resolve_candidate_display_name,
    set_dedupe_service,
    shutdown_dedupe,
)
from module.language import Language, set_language
from module.notify import keyboard_signature
from module.storage import get_storage, init_storage, shutdown_storage


class MessageIdInvalid(Exception):
    """Simulated Pyrogram MessageIdInvalid error."""


class ChannelPrivate(Exception):
    """Simulated Pyrogram ChannelPrivate error."""


class _FakeBotClient:
    def __init__(self, *, deleted_edit_ids=None):
        self.sent = []
        self.edited = []
        self.get_messages_calls = []
        self.deleted_edit_ids = set(deleted_edit_ids or ())
        self._next_id = 7000
        self.is_connected = True
        self._messages = {}

    async def send_message(self, chat_id, text, **kwargs):
        self._next_id += 1
        rec = {"chat_id": chat_id, "text": text, "id": self._next_id, **kwargs}
        self.sent.append(rec)
        return types.SimpleNamespace(id=self._next_id, chat=types.SimpleNamespace(id=chat_id))

    async def edit_message_text(self, chat_id, message_id, text, **kwargs):
        if int(message_id) in self.deleted_edit_ids:
            raise MessageIdInvalid("400 MESSAGE_ID_INVALID")
        rec = {"chat_id": chat_id, "message_id": int(message_id), "text": text, **kwargs}
        self.edited.append(rec)
        return types.SimpleNamespace(id=int(message_id), chat=types.SimpleNamespace(id=chat_id))

    async def get_messages(self, chat_id, message_id):
        self.get_messages_calls.append((chat_id, message_id))
        return self._messages.get((chat_id, int(message_id)))


class _FakeUserClient:
    def __init__(self, *, is_connected: bool = True, handler=None):
        self.is_connected = is_connected
        self._handler = handler
        self.get_messages_calls = []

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
    source_username: str = "",
    file_name: str = "demo_clip_1080p.mp4",
    file_unique_id: str = "AgAD_FUID_001",
    file_size: int = 120 * 1024 * 1024,
    caption: str = None,
    media_group_id: str = None,
):
    video_obj = types.SimpleNamespace(
        file_id=f"FID_{pm_msg_id}",
        file_unique_id=file_unique_id,
        file_name=file_name,
        file_size=file_size,
        mime_type="video/mp4",
        width=1920,
        height=1080,
        duration=180,
    )
    fwd_chat = types.SimpleNamespace(
        id=source_chat_id,
        title=source_title,
        username=source_username,
    )
    return types.SimpleNamespace(
        id=pm_msg_id,
        text=None,
        caption=caption,
        chat=types.SimpleNamespace(id=user_id, title=None, first_name="TestUser", username="testuser"),
        from_user=types.SimpleNamespace(id=user_id, first_name="TestUser"),
        media=types.SimpleNamespace(value="video"),
        video=video_obj,
        photo=None,
        media_group_id=media_group_id,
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
    source_username: str = "",
    file_name: str = "demo_clip_1080p.mp4",
    file_unique_id: str = "AgAD_FUID_001",
    file_size: int = 120 * 1024 * 1024,
    caption: str = None,
    media_group_id: str = None,
):
    video_obj = types.SimpleNamespace(
        file_id=f"SRC_FID_{source_message_id}",
        file_unique_id=file_unique_id,
        file_name=file_name,
        file_size=file_size,
        mime_type="video/mp4",
        width=1920,
        height=1080,
        duration=180,
    )
    return types.SimpleNamespace(
        id=source_message_id,
        text=None,
        caption=caption,
        chat=types.SimpleNamespace(id=source_chat_id, title=source_title, username=source_username),
        media=types.SimpleNamespace(value="video"),
        video=video_obj,
        photo=None,
        media_group_id=media_group_id,
        empty=False,
        date=None,
    )


async def _drain_bg_tasks(timeout: float = 3.0):
    deadline = time.monotonic() + timeout
    while bot_mod._bg_tasks:
        pending = list(bot_mod._bg_tasks)
        remaining = max(0.05, deadline - time.monotonic())
        await asyncio.wait_for(asyncio.gather(*pending, return_exceptions=True), timeout=remaining)


class TestForwardHangFix(unittest.TestCase):
    def setUp(self):
        set_language(Language.ZH)
        # 全局编辑闸门是模块级单例：套件内前序用例的 edit 会消耗 per-chat 令牌，
        # 不重置会让后续用例的全部 edit 被闸掉（edited=0 断言连片失败）。
        from module.notify import global_edit_gate as _gate

        _gate.reset()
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

        self._orig_bot = bot_mod._bot.bot
        self._orig_client = bot_mod._bot.client
        self._orig_app = bot_mod._bot.app
        self._orig_timeout = bot_mod.FORWARD_SOURCE_FETCH_TIMEOUT
        self._orig_parse_link = bot_mod.parse_link
        self._orig_fw = dict(pe_mod._unified_flood_wait)
        self._orig_nb = dict(pe_mod._network_backoff)

        bot_mod._bot.task_node.clear()
        bot_mod._bot._cached_messages.clear()
        bot_mod._bot._in_queue.clear()
        bot_mod._bot._consuming.clear()
        bot_mod._bg_tasks.clear()
        bot_mod._bot.app = None
        pe_mod._unified_flood_wait["until"] = 0.0
        pe_mod._unified_flood_wait["reason"] = ""
        pe_mod._network_backoff["until"] = 0.0
        pe_mod._network_backoff["reason"] = ""

    def tearDown(self):
        bot_mod._bot.bot = self._orig_bot
        bot_mod._bot.client = self._orig_client
        bot_mod._bot.app = self._orig_app
        bot_mod.FORWARD_SOURCE_FETCH_TIMEOUT = self._orig_timeout
        bot_mod.parse_link = self._orig_parse_link
        pe_mod._unified_flood_wait.clear()
        pe_mod._unified_flood_wait.update(self._orig_fw)
        pe_mod._network_backoff.clear()
        pe_mod._network_backoff.update(self._orig_nb)
        bot_mod._bot.task_node.clear()
        bot_mod._bot._cached_messages.clear()
        bot_mod._bot._in_queue.clear()
        bot_mod._bot._consuming.clear()
        bot_mod._bg_tasks.clear()
        shutdown_dedupe()
        shutdown_storage()
        self._tmpdir.cleanup()

    def test_t1_get_messages_hangs_forever_ack_fast_and_one_card(self):
        async def _hang(_cid, _mid):
            await asyncio.sleep(999)

        fake_bot = _FakeBotClient()
        fake_user = _FakeUserClient(is_connected=True, handler=_hang)
        bot_mod._bot.bot = fake_bot
        bot_mod._bot.client = fake_user
        bot_mod.FORWARD_SOURCE_FETCH_TIMEOUT = 0.15

        msg = _make_forwarded_video_msg(
            pm_msg_id=801,
            source_chat_id=-100111222333,
            source_message_id=55,
            source_title="极速影院",
            file_name="movie_test_1080p.mp4",
        )

        async def _run():
            t0 = time.monotonic()
            await bot_mod.download_forward_media(fake_bot, msg)
            elapsed = time.monotonic() - t0
            self.assertLess(elapsed, 0.5, f"Handler must return <0.5s, took {elapsed:.3f}s")
            # Immediate Ack card sent before bg finishes
            self.assertEqual(len(fake_bot.sent), 1)
            self.assertIn("已收到转发", fake_bot.sent[0]["text"])
            self.assertIn("正在解析来源并加入队列", fake_bot.sent[0]["text"])

            # Wait for background bounded fetch to time out and enqueue via Branch 2A
            await _drain_bg_tasks()

            # Strict one-task-one-card: still 1 sent message, edited in-place once
            self.assertEqual(len(fake_bot.sent), 1)
            self.assertEqual(len(fake_bot.edited), 1)
            self.assertEqual(fake_bot.edited[0]["message_id"], fake_bot.sent[0]["id"])
            self.assertIn("排队中", fake_bot.edited[0]["text"])
            self.assertIn("极速影院", fake_bot.edited[0]["text"])
            self.assertIn("movie_test_1080p.mp4", fake_bot.edited[0]["text"])
            self.assertIsNotNone(fake_bot.edited[0].get("reply_markup"))
            self.assertIn("取消", keyboard_signature(fake_bot.edited[0]["reply_markup"]))

            # Single get_messages call only
            self.assertEqual(len(fake_user.get_messages_calls), 1)

            # Storage check: pending record uses canonical (source_chat_id, source_message_id)
            rows, total = get_storage().list_pending()
            self.assertEqual(total, 1)
            rec = rows[0]
            self.assertEqual(rec.chat_id, -100111222333)
            self.assertEqual(rec.message_id, 55)
            self.assertEqual(rec.chat_title, "极速影院")
            self.assertEqual(rec.file_name, "movie_test_1080p.mp4")
            self.assertEqual(rec.source_link, "https://t.me/c/111222333/55")
            self.assertFalse(bool(rec.extra_data.get("use_bot_client")))

            # Must NOT cache Bot PM message under User Client task_id (no composite key split)
            self.assertNotIn(rec.effective_task_id, bot_mod._bot._cached_messages)
            node = bot_mod._bot.task_node.get(rec.effective_task_id)
            self.assertIsNotNone(node)
            self.assertIs(node.client, fake_user)

        asyncio.run(_run())

    def test_t2_connection_lost_single_call_no_retry_no_throttle_pollution(self):
        async def _conn_lost(_cid, _mid):
            raise ConnectionError("Connection lost")

        parse_link_calls = []

        async def _spy_parse_link(*args, **kwargs):
            parse_link_calls.append((args, kwargs))
            return (-100111, 1, None)

        fake_bot = _FakeBotClient()
        fake_user = _FakeUserClient(is_connected=True, handler=_conn_lost)
        bot_mod._bot.bot = fake_bot
        bot_mod._bot.client = fake_user
        bot_mod.parse_link = _spy_parse_link

        msg = _make_forwarded_video_msg(
            pm_msg_id=802,
            source_chat_id=-100222333444,
            source_message_id=77,
            source_title="断连测试频道",
            source_username="public_channel",
        )

        async def _run():
            t0 = time.monotonic()
            await bot_mod.download_forward_media(fake_bot, msg)
            await _drain_bg_tasks()
            elapsed = time.monotonic() - t0
            self.assertLess(elapsed, 1.0, f"Connection lost must fail fast, took {elapsed:.3f}s")

            # Called get_messages ONCE only (no 3x15s retry, no 2nd link retry)
            self.assertEqual(len(fake_user.get_messages_calls), 1)
            self.assertEqual(len(parse_link_calls), 0)

            # Throttle V2 state untouched
            self.assertEqual(pe_mod._unified_flood_wait.get("until", 0.0), 0.0)
            self.assertEqual(pe_mod._network_backoff.get("until", 0.0), 0.0)

            # Task queued via Branch 2A
            rows, total = get_storage().list_pending()
            self.assertEqual(total, 1)
            self.assertEqual((rows[0].chat_id, rows[0].message_id), (-100222333444, 77))
            self.assertEqual(len(fake_bot.sent), 1)
            self.assertEqual(len(fake_bot.edited), 1)
            self.assertIn("排队中", fake_bot.edited[0]["text"])

        asyncio.run(_run())

    def test_t3_user_client_disconnected_zero_get_messages_calls(self):
        async def _should_not_run(_cid, _mid):
            raise AssertionError("get_messages must not be called when client is disconnected")

        fake_bot = _FakeBotClient()
        fake_user = _FakeUserClient(is_connected=False, handler=_should_not_run)
        bot_mod._bot.bot = fake_bot
        bot_mod._bot.client = fake_user

        msg = _make_forwarded_video_msg(
            pm_msg_id=803,
            source_chat_id=-100901,
            source_message_id=88,
            source_title="离线测试频道",
        )

        async def _run():
            t0 = time.monotonic()
            await bot_mod.download_forward_media(fake_bot, msg)
            await _drain_bg_tasks()
            self.assertLess(time.monotonic() - t0, 0.5)
            self.assertEqual(len(fake_user.get_messages_calls), 0)
            rows, total = get_storage().list_pending()
            self.assertEqual(total, 1)
            self.assertEqual((rows[0].chat_id, rows[0].message_id), (-100901, 88))
            self.assertEqual(len(fake_bot.sent), 1)
            self.assertEqual(len(fake_bot.edited), 1)
            self.assertIn("排队中", fake_bot.edited[0]["text"])

        asyncio.run(_run())

    def test_t4_three_concurrent_forwards_plus_help_all_fast(self):
        async def _hang(_cid, _mid):
            await asyncio.sleep(999)

        fake_bot = _FakeBotClient()
        fake_user = _FakeUserClient(is_connected=True, handler=_hang)
        bot_mod._bot.bot = fake_bot
        bot_mod._bot.client = fake_user
        bot_mod.FORWARD_SOURCE_FETCH_TIMEOUT = 0.15

        msgs = [
            _make_forwarded_video_msg(
                pm_msg_id=900 + i,
                source_chat_id=-100444555666,
                source_message_id=100 + i,
                source_title="并发频道",
                file_name=f"video_{i}.mp4",
                file_unique_id=f"AgAD_CONC_{i}",
            )
            for i in range(1, 4)
        ]
        help_msg = types.SimpleNamespace(
            id=999,
            chat=types.SimpleNamespace(id=9001),
            from_user=types.SimpleNamespace(id=9001),
            text="/help",
        )

        async def _run():
            t0 = time.monotonic()
            await asyncio.gather(
                bot_mod.download_forward_media(fake_bot, msgs[0]),
                bot_mod.download_forward_media(fake_bot, msgs[1]),
                bot_mod.download_forward_media(fake_bot, msgs[2]),
                bot_mod.help_command(fake_bot, help_msg),
            )
            elapsed = time.monotonic() - t0
            self.assertLess(elapsed, 0.5, f"All 4 handlers must finish <0.5s, took {elapsed:.3f}s")

            # Immediately: 3 Ack cards + 1 help message
            self.assertEqual(len(fake_bot.sent), 4)
            ack_count = sum(1 for m in fake_bot.sent if "已收到转发" in m["text"])
            help_count = sum(1 for m in fake_bot.sent if "/download" in m["text"] or "帮助" in m["text"] or "使用" in m["text"])
            self.assertEqual(ack_count, 3)
            self.assertEqual(help_count, 1)

            await _drain_bg_tasks()
            self.assertEqual(len(fake_bot.sent), 4)
            self.assertEqual(len(fake_bot.edited), 3)
            _, total = get_storage().list_pending()
            self.assertEqual(total, 3)

        asyncio.run(_run())

    def test_t5_channel_private_and_empty_bot_client_fallback_and_restart_recovery(self):
        for label, handler in (
            ("ChannelPrivate", lambda _c, _m: (_ for _ in ()).throw(ChannelPrivate("400 CHANNEL_PRIVATE"))),
            ("empty", lambda _c, _m: types.SimpleNamespace(id=99, empty=True, media=None)),
        ):
            with self.subTest(case=label):
                bot_mod._bot.task_node.clear()
                bot_mod._bot._cached_messages.clear()

                async def _async_handler(cid, mid, _h=handler):
                    return _h(cid, mid)

                fake_bot = _FakeBotClient()
                fake_user = _FakeUserClient(is_connected=True, handler=_async_handler)
                bot_mod._bot.bot = fake_bot
                bot_mod._bot.client = fake_user

                pm_id = 1001 if label == "ChannelPrivate" else 1002
                src_mid = 301 if label == "ChannelPrivate" else 302
                msg = _make_forwarded_video_msg(
                    pm_msg_id=pm_id,
                    user_id=9001,
                    source_chat_id=-100555666777,
                    source_message_id=src_mid,
                    source_title="私密频道Alpha",
                    file_name=f"private_{label}.mp4",
                    file_unique_id=f"AgAD_PRIV_{label}",
                )

                async def _run():
                    await bot_mod.download_forward_media(fake_bot, msg)
                    await _drain_bg_tasks()

                    rows, _ = get_storage().list_pending()
                    matching = [r for r in rows if r.message_id == pm_id]
                    self.assertEqual(len(matching), 1)
                    rec = matching[0]

                    # Bot Client perspective invariants:
                    # 1. Storage composite key == (message.chat.id, message.id)
                    self.assertEqual(rec.chat_id, 9001)
                    self.assertEqual(rec.message_id, pm_id)
                    # 2. Source channel metadata preserved for naming & UI
                    self.assertEqual(rec.source_chat_id, -100555666777)
                    self.assertEqual(rec.source_message_id, src_mid)
                    self.assertEqual(rec.chat_title, "私密频道Alpha")
                    self.assertEqual(rec.source_link, f"https://t.me/c/555666777/{src_mid}")
                    self.assertTrue(rec.extra_data.get("use_bot_client"))

                    # 3. Cached message matches task_id and message.id
                    tid = rec.effective_task_id
                    self.assertIs(bot_mod._bot._cached_messages.get(tid), msg)
                    self.assertEqual(bot_mod._bot._cached_messages[tid].id, rec.message_id)

                    # 4. TaskNode uses Bot Client
                    node = bot_mod._bot.task_node.get(tid)
                    self.assertIsNotNone(node)
                    self.assertIs(node.client, fake_bot)
                    self.assertEqual(node.source_chat_title, "私密频道Alpha")

                    # 5. Simulate container restart recovery: clear in-memory cache & node,
                    #    verify _consume_one_pending fetches from _bot.bot (NOT _bot.client)
                    #    and restores node.client == _bot.bot!
                    bot_mod._bot._cached_messages.clear()
                    bot_mod._bot.task_node.clear()
                    fake_bot._messages[(9001, pm_id)] = msg
                    user_calls_before = len(fake_user.get_messages_calls)
                    enqueued = []

                    async def _fake_add_download_task(m, n):
                        enqueued.append((m, n))
                        return True

                    orig_add = bot_mod._bot.add_download_task
                    orig_app = bot_mod._bot.app
                    orig_running = bot_mod._bot.is_running
                    bot_mod._bot.add_download_task = _fake_add_download_task
                    bot_mod._bot.app = types.SimpleNamespace(max_download_task=5)
                    bot_mod._bot.is_running = True
                    try:
                        await bot_mod._consume_one_pending()
                    finally:
                        bot_mod._bot.add_download_task = orig_add
                        bot_mod._bot.app = orig_app
                        bot_mod._bot.is_running = orig_running

                    self.assertEqual(len(fake_user.get_messages_calls), user_calls_before)
                    self.assertIn((9001, pm_id), fake_bot.get_messages_calls)
                    self.assertEqual(len(enqueued), 1)
                    rec_msg, rec_node = enqueued[0]
                    self.assertIs(rec_msg, msg)
                    self.assertIs(rec_node.client, fake_bot)
                    self.assertEqual(rec_node.source_chat_title, "私密频道Alpha")
                    self.assertEqual((rec_node.chat_id, rec_msg.id), (9001, pm_id))

                asyncio.run(_run())

    def test_t5b_direct_upload_uses_bot_client_and_media_meta_uses_source_title(self):
        import media_downloader as md

        fake_bot = _FakeBotClient()
        fake_user = _FakeUserClient(is_connected=True)
        bot_mod._bot.bot = fake_bot
        bot_mod._bot.client = fake_user

        direct_msg = _make_forwarded_video_msg(
            pm_msg_id=1050,
            user_id=9001,
            file_name="direct_upload.mp4",
            file_unique_id="AgAD_DIRECT_01",
        )
        direct_msg.forward_from_chat = None
        direct_msg.forward_from_message_id = None

        async def _run():
            await bot_mod.download_forward_media(fake_bot, direct_msg)
            rows, total = get_storage().list_pending()
            self.assertEqual(total, 1)
            rec = rows[0]
            self.assertEqual((rec.chat_id, rec.message_id), (9001, 1050))
            self.assertTrue(rec.extra_data.get("use_bot_client"))
            node = bot_mod._bot.task_node.get(rec.effective_task_id)
            self.assertIs(node.client, fake_bot)
            self.assertIs(bot_mod._bot._cached_messages.get(rec.effective_task_id), direct_msg)

            # Verify _get_media_meta respects source_chat_title for Bot PM forwarded messages
            orig_md_app = md.app
            md.app = types.SimpleNamespace(
                date_format="%Y_%m",
                file_path_prefix=["chat_title"],
                save_path=self._tmpdir.name,
                temp_save_path=os.path.join(self._tmpdir.name, "temp"),
                naming=None,
                get_file_save_path=lambda _t, d, _dt: os.path.join(self._tmpdir.name, d),
                get_caption_name=lambda _cid, _mgid: None,
                get_raw_caption_name=lambda _cid, _mgid: None,
                set_caption_name=lambda *_a, **_k: None,
                set_raw_caption_name=lambda *_a, **_k: None,
                get_file_name=lambda mid, fn, _cap: f"{mid} - {fn}",
            )
            try:
                fwd_pm = _make_forwarded_video_msg(
                    pm_msg_id=1051,
                    user_id=9001,
                    source_title="精选收藏频道",
                    file_name="clip.mp4",
                )
                fname, tname, _ = await md._get_media_meta(
                    9001, fwd_pm, fwd_pm.video, "video", source_chat_title="精选收藏频道"
                )
                self.assertIn("精选收藏频道", fname)
                self.assertNotIn("9001", fname)
                self.assertIn("精选收藏频道", tname)
            finally:
                md.app = orig_md_app

        asyncio.run(_run())

    def test_t6_dedupe_hit_instant_skipped_card_without_source_fetch(self):
        # Seed existing completed media in dedupe store
        self.json_store.upsert_media(
            MediaIndexRecord(
                file_unique_id="AgAD_DUP_HIT",
                chat_id=-100900,
                message_id=12,
                chat_title="已归档频道",
                media_type="video",
                raw_file_name="existing_movie.mp4",
                file_size=500 * 1024 * 1024,
                status="active",
            )
        )

        async def _hang(_cid, _mid):
            await asyncio.sleep(999)

        fake_bot = _FakeBotClient()
        fake_user = _FakeUserClient(is_connected=True, handler=_hang)
        bot_mod._bot.bot = fake_bot
        bot_mod._bot.client = fake_user

        msg = _make_forwarded_video_msg(
            pm_msg_id=1101,
            source_chat_id=-100777888999,
            source_message_id=66,
            source_title="新频道",
            file_name="dup_movie.mp4",
            file_unique_id="AgAD_DUP_HIT",
        )

        async def _run():
            t0 = time.monotonic()
            await bot_mod.download_forward_media(fake_bot, msg)
            elapsed = time.monotonic() - t0
            self.assertLess(elapsed, 0.5)
            # Zero User Client calls!
            self.assertEqual(len(fake_user.get_messages_calls), 0)
            # No Ack card, directly 1 final SKIPPED card
            self.assertEqual(len(fake_bot.sent), 1)
            self.assertEqual(len(fake_bot.edited), 0)
            self.assertIn("已跳过", fake_bot.sent[0]["text"])
            self.assertIn("重复文件", fake_bot.sent[0]["text"])
            self.assertIn("已归档频道", fake_bot.sent[0]["text"])
            kb = fake_bot.sent[0].get("reply_markup")
            self.assertIsNotNone(kb)
            self.assertIn("强制下载", keyboard_signature(kb))

            # Verify skipped record persisted with canonical source IDs
            skipped_rows, stotal = get_storage().list_skipped()
            self.assertEqual(stotal, 1)
            self.assertEqual(skipped_rows[0].chat_id, -100777888999)
            self.assertEqual(skipped_rows[0].message_id, 66)
            self.assertEqual(skipped_rows[0].source_link, "https://t.me/c/777888999/66")

        asyncio.run(_run())

    def test_t7_rapid_duplicate_forward_edits_second_ack_to_duplicate(self):
        fake_bot = _FakeBotClient()
        fake_user = _FakeUserClient(is_connected=False)
        bot_mod._bot.bot = fake_bot
        bot_mod._bot.client = fake_user

        msg1 = _make_forwarded_video_msg(
            pm_msg_id=1201,
            source_chat_id=-100999888777,
            source_message_id=888,
            source_title="去重连转频道",
            file_name="same_video.mp4",
            file_unique_id="AgAD_SAME_VIDEO",
        )
        msg2 = _make_forwarded_video_msg(
            pm_msg_id=1202,
            source_chat_id=-100999888777,
            source_message_id=888,
            source_title="去重连转频道",
            file_name="same_video.mp4",
            file_unique_id="AgAD_SAME_VIDEO",
        )

        async def _run():
            await bot_mod.download_forward_media(fake_bot, msg1)
            await bot_mod.download_forward_media(fake_bot, msg2)
            await _drain_bg_tasks()

            # Only 1 pending record in storage
            rows, total = get_storage().list_pending()
            self.assertEqual(total, 1)
            self.assertEqual((rows[0].chat_id, rows[0].message_id), (-100999888777, 888))

            # 2 Ack cards sent (one per forward), no extra cards sent
            self.assertEqual(len(fake_bot.sent), 2)
            # Second card ended up edited to "已在队列中"
            last_text_by_msg = {}
            for ed in fake_bot.edited:
                last_text_by_msg[ed["message_id"]] = ed["text"]
            final_texts = list(last_text_by_msg.values())
            self.assertEqual(len(final_texts), 2)
            self.assertTrue(any("排队中" in t for t in final_texts))
            self.assertTrue(any("已在队列中" in t for t in final_texts))

        asyncio.run(_run())

    def test_t8_deleted_ack_fallback_bg_error_and_ok_path(self):
        # 8a: Ack deleted by user -> send_initial_card falls back to send_html
        fake_bot = _FakeBotClient(deleted_edit_ids={7001})
        fake_user = _FakeUserClient(is_connected=False)
        bot_mod._bot.bot = fake_bot
        bot_mod._bot.client = fake_user

        msg_del = _make_forwarded_video_msg(
            pm_msg_id=1301,
            source_chat_id=-100123123123,
            source_message_id=10,
            source_title="删卡测试",
            file_name="deleted_ack.mp4",
            file_unique_id="AgAD_DEL_ACK",
        )

        async def _run_deleted():
            await bot_mod.download_forward_media(fake_bot, msg_del)
            await _drain_bg_tasks()
            # 1 Ack (id=7001, deleted) + 1 fallback QUEUED card (id=7002)
            self.assertEqual(len(fake_bot.sent), 2)
            self.assertIn("已收到转发", fake_bot.sent[0]["text"])
            self.assertIn("排队中", fake_bot.sent[1]["text"])
            rows, total = get_storage().list_pending()
            self.assertEqual(total, 1)
            self.assertEqual(rows[0].extra_data.get("reply_message_id"), 7002)

        asyncio.run(_run_deleted())

        # 8b: Background unexpected exception updates Ack card to explicit error (no stuck Ack)
        fake_bot_err = _FakeBotClient()
        fake_user_err = _FakeUserClient(is_connected=False)
        bot_mod._bot.bot = fake_bot_err
        bot_mod._bot.client = fake_user_err
        orig_gen = bot_mod._bot.gen_task_id

        def _boom():
            raise RuntimeError("simulated DB failure")

        bot_mod._bot.gen_task_id = _boom
        msg_err = _make_forwarded_video_msg(
            pm_msg_id=1302,
            source_chat_id=-100123123124,
            source_message_id=11,
            source_title="异常测试",
            file_name="err.mp4",
            file_unique_id="AgAD_ERR_BG",
        )
        try:
            async def _run_err():
                await bot_mod.download_forward_media(fake_bot_err, msg_err)
                await _drain_bg_tasks()
                self.assertEqual(len(fake_bot_err.sent), 1)
                self.assertEqual(len(fake_bot_err.edited), 1)
                self.assertIn("创建任务失败", fake_bot_err.edited[0]["text"])
                self.assertNotIn("正在解析来源", fake_bot_err.edited[0]["text"])

            asyncio.run(_run_err())
        finally:
            bot_mod._bot.gen_task_id = orig_gen

        # 8c: Normal ok path -> caches source_msg, node.client is _bot.client, 1-task-1-card
        src_msg = _make_source_video_msg(
            source_chat_id=-100123123125,
            source_message_id=12,
            source_title="正常频道",
            file_name="ok_movie.mp4",
            file_unique_id="AgAD_OK_PATH",
        )

        async def _ok_fetch(_cid, _mid):
            return src_msg

        fake_bot_ok = _FakeBotClient()
        fake_user_ok = _FakeUserClient(is_connected=True, handler=_ok_fetch)
        bot_mod._bot.bot = fake_bot_ok
        bot_mod._bot.client = fake_user_ok
        msg_ok = _make_forwarded_video_msg(
            pm_msg_id=1303,
            source_chat_id=-100123123125,
            source_message_id=12,
            source_title="正常频道",
            file_name="ok_movie.mp4",
            file_unique_id="AgAD_OK_PATH",
        )

        async def _run_ok():
            await bot_mod.download_forward_media(fake_bot_ok, msg_ok)
            await _drain_bg_tasks()
            self.assertEqual(len(fake_bot_ok.sent), 1)
            self.assertEqual(len(fake_bot_ok.edited), 1)
            self.assertIn("排队中", fake_bot_ok.edited[0]["text"])
            rows, _ = get_storage().list_pending()
            ok_rows = [r for r in rows if r.chat_id == -100123123125 and r.message_id == 12]
            self.assertEqual(len(ok_rows), 1)
            tid = ok_rows[0].effective_task_id
            self.assertIs(bot_mod._bot._cached_messages.get(tid), src_msg)
            self.assertIs(bot_mod._bot.task_node[tid].client, fake_user_ok)

        asyncio.run(_run_ok())

    def test_t9_retry_timeout_and_no_trailing_sleep(self):
        attempts = 0

        async def _always_fail():
            nonlocal attempts
            attempts += 1
            raise ConnectionError("boom")

        async def _hang():
            await asyncio.sleep(999)

        async def _run():
            # With max_attempts=2, wait_second=0.05 -> should sleep ONCE (not twice)
            t0 = time.monotonic()
            res = await pe_mod.retry(_always_fail, max_attempts=2, wait_second=0.05)
            elapsed = time.monotonic() - t0
            self.assertIsNone(res)
            self.assertEqual(attempts, 2)
            self.assertLess(elapsed, 0.25)

            # With timeout=0.05, max_attempts=1 -> returns None right after timeout (no wait_second sleep)
            t1 = time.monotonic()
            res2 = await pe_mod.retry(_hang, max_attempts=1, wait_second=10, timeout=0.05)
            elapsed2 = time.monotonic() - t1
            self.assertIsNone(res2)
            self.assertLess(elapsed2, 0.5)

        asyncio.run(_run())


class _FakeNamingApp:
    """Minimal Application double with NamingConfig and media-group raw caption LRU."""

    def __init__(self, save_root: str):
        from module.naming import NamingConfig

        self.naming = NamingConfig(enabled=True)
        self.date_format = "%Y_%m"
        self.file_path_prefix = ["chat_title"]
        self.save_path = save_root
        self.temp_save_path = os.path.join(save_root, "temp")
        self._raw_caps = {}
        self._caps = {}

    def set_raw_caption_name(self, chat_id, media_group_id, caption):
        if media_group_id and caption:
            self._raw_caps[(chat_id, media_group_id)] = str(caption)

    def get_raw_caption_name(self, chat_id, media_group_id):
        if not media_group_id:
            return None
        return self._raw_caps.get((chat_id, media_group_id))

    def set_caption_name(self, chat_id, media_group_id, caption):
        if media_group_id and caption:
            self._caps[(chat_id, media_group_id)] = str(caption)

    def get_caption_name(self, chat_id, media_group_id):
        if not media_group_id:
            return None
        return self._caps.get((chat_id, media_group_id))

    def get_file_save_path(self, _media_type, dirname, _dt):
        return os.path.join(self.save_path, dirname)

    def get_file_name(self, message_id, file_name, _caption):
        return file_name or str(message_id)


def _make_forwarded_photo_msg(
    *,
    pm_msg_id: int = 2001,
    user_id: int = 9001,
    source_chat_id: int = -1001234567890,
    source_message_id: int = 100,
    source_title: str = "西瓜短剧",
    file_unique_id: str = "AgAD_PHOTO_001",
    caption: str = None,
    media_group_id: str = None,
):
    photo_obj = types.SimpleNamespace(
        file_id=f"PFID_{pm_msg_id}",
        file_unique_id=file_unique_id,
        file_size=120_000,
        width=1080,
        height=1920,
    )
    fwd_chat = types.SimpleNamespace(id=source_chat_id, title=source_title, username="")
    return types.SimpleNamespace(
        id=pm_msg_id,
        text=None,
        caption=caption,
        chat=types.SimpleNamespace(id=user_id, title=None, first_name="TestUser", username="testuser"),
        from_user=types.SimpleNamespace(id=user_id, first_name="TestUser"),
        media=types.SimpleNamespace(value="photo"),
        video=None,
        photo=photo_obj,
        media_group_id=media_group_id,
        forward_from_chat=fwd_chat,
        forward_from_message_id=source_message_id,
        empty=False,
        date=None,
    )


class TestForwardCardNaming(unittest.TestCase):
    """Verify Ack/task card/extra_data naming prefers derived_title and matches _get_media_meta."""

    def setUp(self):
        set_language(Language.ZH)
        from module.notify import global_edit_gate as _gate
        _gate.reset()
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

        self._orig_bot = bot_mod._bot.bot
        self._orig_client = bot_mod._bot.client
        self._orig_app = bot_mod._bot.app
        self._orig_timeout = bot_mod.FORWARD_SOURCE_FETCH_TIMEOUT
        bot_mod._bot.task_node.clear()
        bot_mod._bot._cached_messages.clear()
        bot_mod._bot._in_queue.clear()
        bot_mod._bot._consuming.clear()
        bot_mod._bg_tasks.clear()
        self.fake_app = _FakeNamingApp(self._tmpdir.name)
        bot_mod._bot.app = self.fake_app

    def tearDown(self):
        bot_mod._bot.bot = self._orig_bot
        bot_mod._bot.client = self._orig_client
        bot_mod._bot.app = self._orig_app
        bot_mod.FORWARD_SOURCE_FETCH_TIMEOUT = self._orig_timeout
        bot_mod._bot.task_node.clear()
        bot_mod._bot._cached_messages.clear()
        bot_mod._bot._in_queue.clear()
        bot_mod._bot._consuming.clear()
        bot_mod._bg_tasks.clear()
        shutdown_dedupe()
        shutdown_storage()
        self._tmpdir.cleanup()

    def test_xigua_date_name_ack_card_extra_data_and_media_meta_consistent(self):
        import media_downloader as md

        src_msg = _make_source_video_msg(
            source_chat_id=-100901,
            source_message_id=211,
            source_title="西瓜短剧",
            file_name="12月5日 (1)(9).mp4",
            file_unique_id="AgAD_XIGUA_EP11",
            caption="《为母则淫》 EP11",
        )

        async def _ok_fetch(_cid, _mid):
            return src_msg

        fake_bot = _FakeBotClient()
        fake_user = _FakeUserClient(is_connected=True, handler=_ok_fetch)
        bot_mod._bot.bot = fake_bot
        bot_mod._bot.client = fake_user

        fwd_msg = _make_forwarded_video_msg(
            pm_msg_id=2101,
            source_chat_id=-100901,
            source_message_id=211,
            source_title="西瓜短剧",
            file_name="12月5日 (1)(9).mp4",
            file_unique_id="AgAD_XIGUA_EP11",
            caption="《为母则淫》 EP11",
        )

        async def _run():
            # Candidate itself derives the clean title
            cand = extract_media_candidate(
                fwd_msg,
                app=self.fake_app,
                chat_id=-100901,
                chat_title="西瓜短剧",
            )
            self.assertIsNotNone(cand)
            self.assertEqual(cand.derived_title, "《为母则淫》 EP11")
            self.assertEqual(resolve_candidate_display_name(cand), "《为母则淫》 EP11.mp4")

            await bot_mod.download_forward_media(fake_bot, fwd_msg)
            # Immediate Ack card already shows readable title, NOT date name
            self.assertEqual(len(fake_bot.sent), 1)
            ack_text = fake_bot.sent[0]["text"]
            self.assertIn("《为母则淫》 EP11", ack_text)
            self.assertNotIn("12月5日", ack_text)

            await _drain_bg_tasks()

            # QUEUED card edited in-place shows the same readable title
            self.assertEqual(len(fake_bot.edited), 1)
            queued_text = fake_bot.edited[0]["text"]
            self.assertIn("《为母则淫》 EP11", queued_text)
            self.assertNotIn("12月5日", queued_text)

            # Task record, extra_data, and node.current_file_name all match
            rows, total = get_storage().list_pending()
            self.assertEqual(total, 1)
            rec = rows[0]
            self.assertEqual(rec.file_name, "《为母则淫》 EP11.mp4")
            self.assertEqual(rec.extra_data.get("filename"), "《为母则淫》 EP11.mp4")
            node = bot_mod._bot.task_node[rec.effective_task_id]
            self.assertEqual(node.current_file_name, "《为母则淫》 EP11.mp4")

            # Actual download path from _get_media_meta matches the exact same filename
            orig_md_app = md.app
            md.app = self.fake_app
            try:
                disk_path, _tmp_path, _fmt = await md._get_media_meta(
                    -100901, src_msg, src_msg.video, "video", source_chat_title="西瓜短剧"
                )
                self.assertEqual(os.path.basename(disk_path), "《为母则淫》 EP11.mp4")
                self.assertEqual(os.path.basename(disk_path), rec.file_name)
            finally:
                md.app = orig_md_app

        asyncio.run(_run())

    def test_media_group_forward_user_client_and_bot_client_fallback(self):
        import media_downloader as md

        # Case A: User Client ok path with distinct PM/source media_group_id and out-of-order fetch
        src_photo = types.SimpleNamespace(
            id=300,
            text=None,
            caption="😀 精彩更新 #《为母则淫》 EP11\n更多精彩见频道",
            chat=types.SimpleNamespace(id=-100444555666, title="西瓜短剧", username=""),
            media=types.SimpleNamespace(value="photo"),
            video=None,
            photo=types.SimpleNamespace(file_id="SP_300", file_unique_id="AgAD_MG_P1", file_size=50_000, width=1080, height=1920),
            media_group_id="MG_SRC_1",
            empty=False,
            date=None,
        )
        src_video = _make_source_video_msg(
            source_chat_id=-100444555666,
            source_message_id=301,
            source_title="西瓜短剧",
            file_name="12月5日 (1)(9).mp4",
            file_unique_id="AgAD_MG_V1",
            caption=None,
            media_group_id="MG_SRC_1",
        )

        async def _mg_fetch(_cid, mid):
            if int(mid) == 300:
                await asyncio.sleep(0.05)  # photo resolves slower than video
                return src_photo
            return src_video

        fake_bot = _FakeBotClient()
        fake_user = _FakeUserClient(is_connected=True, handler=_mg_fetch)
        bot_mod._bot.bot = fake_bot
        bot_mod._bot.client = fake_user

        pm_photo = _make_forwarded_photo_msg(
            pm_msg_id=2200,
            source_chat_id=-100444555666,
            source_message_id=300,
            source_title="西瓜短剧",
            file_unique_id="AgAD_MG_P1",
            caption="😀 精彩更新 #《为母则淫》 EP11\n更多精彩见频道",
            media_group_id="MG_PM_1",
        )
        pm_video = _make_forwarded_video_msg(
            pm_msg_id=2201,
            source_chat_id=-100444555666,
            source_message_id=301,
            source_title="西瓜短剧",
            file_name="12月5日 (1)(9).mp4",
            file_unique_id="AgAD_MG_V1",
            caption=None,
            media_group_id="MG_PM_1",
        )

        async def _run_user_client():
            await bot_mod.download_forward_media(fake_bot, pm_photo)
            await bot_mod.download_forward_media(fake_bot, pm_video)
            # Video Ack card (2nd sent message) displays group-derived title
            self.assertEqual(len(fake_bot.sent), 2)
            self.assertIn("《为母则淫》 EP11", fake_bot.sent[1]["text"])
            self.assertNotIn("12月5日", fake_bot.sent[1]["text"])

            await _drain_bg_tasks()

            rows, _ = get_storage().list_pending()
            vrows = [r for r in rows if r.message_id == 301]
            self.assertEqual(len(vrows), 1)
            self.assertEqual(vrows[0].file_name, "《为母则淫》 EP11.mp4")
            self.assertEqual(vrows[0].extra_data.get("filename"), "《为母则淫》 EP11.mp4")

            # Verify video QUEUED card edited with derived title
            vid_ack_id = fake_bot.sent[1]["id"]
            vid_edits = [e for e in fake_bot.edited if e["message_id"] == vid_ack_id]
            self.assertEqual(len(vid_edits), 1)
            self.assertIn("《为母则淫》 EP11", vid_edits[0]["text"])
            self.assertNotIn("12月5日", vid_edits[0]["text"])

            # _get_media_meta on source video resolves identical filename
            orig_md_app = md.app
            md.app = self.fake_app
            try:
                disk_path, _, _ = await md._get_media_meta(
                    -100444555666, src_video, src_video.video, "video", source_chat_title="西瓜短剧"
                )
                self.assertEqual(os.path.basename(disk_path), "《为母则淫》 EP11.mp4")
            finally:
                md.app = orig_md_app

        asyncio.run(_run_user_client())

        # Case B: Bot Client fallback (ChannelPrivate) on forwarded media group
        async def _priv_fetch(_cid, _mid):
            raise ChannelPrivate("400 CHANNEL_PRIVATE")

        fake_bot_b = _FakeBotClient()
        fake_user_b = _FakeUserClient(is_connected=True, handler=_priv_fetch)
        bot_mod._bot.bot = fake_bot_b
        bot_mod._bot.client = fake_user_b

        pm_photo_b = _make_forwarded_photo_msg(
            pm_msg_id=2300,
            source_chat_id=-100555666777,
            source_message_id=400,
            source_title="私密西瓜短剧",
            file_unique_id="AgAD_MG_P2",
            caption="😀 精彩更新 #《为母则淫》 EP11\n更多精彩见频道",
            media_group_id="MG_PM_2",
        )
        pm_video_b = _make_forwarded_video_msg(
            pm_msg_id=2301,
            source_chat_id=-100555666777,
            source_message_id=401,
            source_title="私密西瓜短剧",
            file_name="12月5日 (1)(9).mp4",
            file_unique_id="AgAD_MG_V2",
            caption=None,
            media_group_id="MG_PM_2",
        )

        async def _run_bot_fallback():
            await bot_mod.download_forward_media(fake_bot_b, pm_photo_b)
            await bot_mod.download_forward_media(fake_bot_b, pm_video_b)
            self.assertIn("《为母则淫》 EP11", fake_bot_b.sent[1]["text"])
            self.assertNotIn("12月5日", fake_bot_b.sent[1]["text"])

            await _drain_bg_tasks()

            rows, _ = get_storage().list_pending()
            vrows = [r for r in rows if r.chat_id == 9001 and r.message_id == 2301]
            self.assertEqual(len(vrows), 1)
            self.assertTrue(vrows[0].extra_data.get("use_bot_client"))
            self.assertEqual(vrows[0].file_name, "《为母则淫》 EP11.mp4")
            self.assertEqual(vrows[0].extra_data.get("filename"), "《为母则淫》 EP11.mp4")

            vid_ack_id = fake_bot_b.sent[1]["id"]
            vid_edits = [e for e in fake_bot_b.edited if e["message_id"] == vid_ack_id]
            self.assertEqual(len(vid_edits), 1)
            self.assertIn("《为母则淫》 EP11", vid_edits[0]["text"])
            self.assertNotIn("12月5日", vid_edits[0]["text"])

            orig_md_app = md.app
            md.app = self.fake_app
            try:
                disk_path, _, _ = await md._get_media_meta(
                    9001, pm_video_b, pm_video_b.video, "video", source_chat_title="私密西瓜短剧"
                )
                self.assertEqual(os.path.basename(disk_path), "《为母则淫》 EP11.mp4")
            finally:
                md.app = orig_md_app

        asyncio.run(_run_bot_fallback())

    def test_direct_upload_and_bot_fallback_bad_names_img_digits_date(self):
        cases = [
            ("12月5日 (1)(9).mp4", "《为母则淫》 EP11", "《为母则淫》 EP11.mp4", "12月5日"),
            ("IMG_6271.mp4", "标题：海边日落", "海边日落.mp4", "IMG_6271"),
            ("123456.mp4", "标题：城市夜景", "城市夜景.mp4", "123456"),
        ]

        async def _priv_fetch(_cid, _mid):
            raise ChannelPrivate("400 CHANNEL_PRIVATE")

        for idx, (raw_fn, cap, expected_fn, bad_token) in enumerate(cases, start=1):
            with self.subTest(raw_fn=raw_fn):
                fake_bot = _FakeBotClient()
                fake_user = _FakeUserClient(is_connected=True, handler=_priv_fetch)
                bot_mod._bot.bot = fake_bot
                bot_mod._bot.client = fake_user

                # Direct upload (no forward_from_chat)
                direct_msg = _make_forwarded_video_msg(
                    pm_msg_id=2400 + idx,
                    user_id=9001,
                    file_name=raw_fn,
                    file_unique_id=f"AgAD_DIRECT_BAD_{idx}",
                    caption=cap,
                )
                direct_msg.forward_from_chat = None
                direct_msg.forward_from_message_id = None

                # Bot Client fallback forwarded message
                fwd_msg = _make_forwarded_video_msg(
                    pm_msg_id=2500 + idx,
                    user_id=9001,
                    source_chat_id=-100666777000 - idx,
                    source_message_id=500 + idx,
                    source_title="私密频道",
                    file_name=raw_fn,
                    file_unique_id=f"AgAD_FWD_BAD_{idx}",
                    caption=cap,
                )

                async def _run():
                    await bot_mod.download_forward_media(fake_bot, direct_msg)
                    self.assertEqual(len(fake_bot.sent), 1)
                    self.assertIn(expected_fn, fake_bot.sent[0]["text"])
                    self.assertNotIn(bad_token, fake_bot.sent[0]["text"])

                    await bot_mod.download_forward_media(fake_bot, fwd_msg)
                    self.assertEqual(len(fake_bot.sent), 2)
                    self.assertIn(expected_fn, fake_bot.sent[1]["text"])
                    self.assertNotIn(bad_token, fake_bot.sent[1]["text"])

                    await _drain_bg_tasks()

                    self.assertEqual(len(fake_bot.edited), 1)
                    self.assertIn(expected_fn, fake_bot.edited[0]["text"])
                    self.assertNotIn(bad_token, fake_bot.edited[0]["text"])

                    rows, _ = get_storage().list_pending()
                    by_mid = {r.message_id: r for r in rows}
                    self.assertEqual(by_mid[2400 + idx].file_name, expected_fn)
                    self.assertEqual(by_mid[2400 + idx].extra_data.get("filename"), expected_fn)
                    self.assertEqual(by_mid[2500 + idx].file_name, expected_fn)
                    self.assertEqual(by_mid[2500 + idx].extra_data.get("filename"), expected_fn)

                asyncio.run(_run())

    def test_good_name_preserved_and_empty_derived_title_falls_back_to_raw(self):
        import media_downloader as md

        # Unit check on resolve_candidate_display_name
        self.assertEqual(
            resolve_candidate_display_name(
                MediaCandidate(raw_file_name="raw_only.mp4", derived_title="")
            ),
            "raw_only.mp4",
        )
        self.assertEqual(
            resolve_candidate_display_name(
                MediaCandidate(raw_file_name="", derived_title="《为母则淫》 EP11")
            ),
            "《为母则淫》 EP11",
        )
        self.assertEqual(resolve_candidate_display_name(None), "")

        fake_bot = _FakeBotClient()
        fake_user = _FakeUserClient(is_connected=False)
        bot_mod._bot.bot = fake_bot
        bot_mod._bot.client = fake_user

        # Good filename must remain untouched even when caption is present
        good_msg = _make_forwarded_video_msg(
            pm_msg_id=2601,
            source_chat_id=-100902,
            source_message_id=601,
            source_title="高清影视",
            file_name="正常好名_1080p.mp4",
            file_unique_id="AgAD_GOOD_NAME_1",
            caption="《为母则淫》 EP11",
        )

        # Fallback path when derived_title is empty -> uses raw_file_name
        raw_fallback_msg = _make_forwarded_video_msg(
            pm_msg_id=2602,
            source_chat_id=-100902,
            source_message_id=602,
            source_title="高清影视",
            file_name="fallback_raw_name.mp4",
            file_unique_id="AgAD_RAW_FALLBACK_1",
            caption=None,
        )

        async def _run():
            await bot_mod.download_forward_media(fake_bot, good_msg)
            self.assertIn("正常好名_1080p.mp4", fake_bot.sent[0]["text"])
            self.assertNotIn("《为母则淫》", fake_bot.sent[0]["text"])

            await _drain_bg_tasks()

            self.assertIn("正常好名_1080p.mp4", fake_bot.edited[0]["text"])
            rows, _ = get_storage().list_pending()
            good_rows = [r for r in rows if r.message_id == 601]
            self.assertEqual(len(good_rows), 1)
            self.assertEqual(good_rows[0].file_name, "正常好名_1080p.mp4")

            orig_md_app = md.app
            md.app = self.fake_app
            try:
                disk_path, _, _ = await md._get_media_meta(
                    -100902, good_msg, good_msg.video, "video", source_chat_title="高清影视"
                )
                self.assertEqual(os.path.basename(disk_path), "正常好名_1080p.mp4")
            finally:
                md.app = orig_md_app

            # direct_download with prechecked candidate whose derived_title is "" -> falls back to raw
            cand_empty_derived = MediaCandidate(
                chat_id=-100902,
                message_id=602,
                chat_title="高清影视",
                media_type="video",
                file_unique_id="AgAD_RAW_FALLBACK_1",
                raw_file_name="fallback_raw_name.mp4",
                derived_title="",
                file_size=120 * 1024 * 1024,
            )
            await bot_mod.direct_download(
                bot_mod._bot,
                -100902,
                raw_fallback_msg,
                raw_fallback_msg,
                fake_user,
                source_chat_id=-100902,
                source_message_id=602,
                source_chat_title="高清影视",
                effective_message_id=602,
                cache_download_message=False,
                prechecked_dedupe=(cand_empty_derived, None),
            )
            rows2, _ = get_storage().list_pending()
            fb_rows = [r for r in rows2 if r.message_id == 602]
            self.assertEqual(len(fb_rows), 1)
            self.assertEqual(fb_rows[0].file_name, "fallback_raw_name.mp4")
            self.assertEqual(fb_rows[0].extra_data.get("filename"), "fallback_raw_name.mp4")
            self.assertIn("fallback_raw_name.mp4", fake_bot.sent[-1]["text"])

        asyncio.run(_run())


if __name__ == "__main__":
    unittest.main(verbosity=2)
