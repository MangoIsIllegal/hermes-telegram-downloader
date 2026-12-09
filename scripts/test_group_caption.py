# -*- coding: utf-8 -*-
"""Tests for module.group_caption (direct download + forward naming fallback)."""

from __future__ import annotations

import asyncio
import os
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest import mock

_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from scripts.test_round6_regressions import _ensure_optional_runtime_stubs

_ensure_optional_runtime_stubs()

from module import group_caption as gc
from module.app import Application
from module.dedupe import extract_media_candidate, resolve_candidate_display_name
from module.naming import NamingConfig
from module.runtime import runtime


class _FakeApp:
    def __init__(self, cache=None, naming=None):
        self.raw = dict(cache or {})
        self.legacy = {}
        self.naming = naming if naming is not None else NamingConfig(enabled=True)

    def get_raw_caption_name(self, chat_id, mgid):
        return self.raw.get((str(chat_id), str(mgid)), "")

    def set_raw_caption_name(self, chat_id, mgid, cap):
        self.raw[(str(chat_id), str(mgid))] = cap

    def get_caption_name(self, chat_id, mgid):
        return self.legacy.get((str(chat_id), str(mgid)), "")

    def set_caption_name(self, chat_id, mgid, cap):
        self.legacy[(str(chat_id), str(mgid))] = cap


class _FakeClient:
    def __init__(
        self,
        captions,
        raise_exc=None,
        *,
        is_bot=False,
        is_connected=True,
        delay=0.0,
        messages_by_id=None,
    ):
        self.captions = captions
        self.calls = 0
        self.msg_calls = 0
        self.raise_exc = raise_exc
        self.is_bot = is_bot
        self.is_connected = is_connected
        self.delay = delay
        self.messages_by_id = dict(messages_by_id or {})

    async def get_media_group(self, chat_id, msg_id):
        self.calls += 1
        if self.delay > 0:
            await asyncio.sleep(self.delay)
        if self.raise_exc:
            raise self.raise_exc
        return [
            types.SimpleNamespace(caption=c, media_group_id=14374568641450021, id=msg_id + i)
            for i, c in enumerate(self.captions)
        ]

    async def get_messages(self, chat_id, msg_id):
        self.msg_calls += 1
        if self.raise_exc:
            raise self.raise_exc
        return self.messages_by_id.get(int(msg_id))


def _make_video_msg(
    *,
    msg_id: int = 3771,
    chat_id: int = -1002533442302,
    chat_title: str = "西瓜短剧|AI短剧|AI漫剧",
    mgid=14374568641450021,
    caption=None,
    file_name: str = "12月5日 (1)(19).mp4",
    file_size: int = 342932409,
):
    video = types.SimpleNamespace(
        file_id=f"fid_{msg_id}",
        file_unique_id=f"uid_{msg_id}",
        file_name=file_name,
        file_size=file_size,
        mime_type="video/mp4",
        duration=264,
        width=1080,
        height=1920,
    )
    chat = types.SimpleNamespace(id=chat_id, title=chat_title, username="xgduanju")
    return types.SimpleNamespace(
        id=msg_id,
        chat=chat,
        date=None,
        media_group_id=mgid,
        caption=caption,
        video=video,
        document=None,
        audio=None,
        animation=None,
        photo=None,
        voice=None,
        video_note=None,
        media=types.SimpleNamespace(value="video"),
        empty=False,
    )


class TestGroupCaption(unittest.TestCase):
    def setUp(self):
        gc._attempted.clear()
        self._orig_main_client = runtime.get_main_client()
        runtime.set_main_client(None)

    def tearDown(self):
        runtime.set_main_client(self._orig_main_client)

    def test_cache_hit_no_rpc(self):
        app = _FakeApp({("-1001", "g1"): "#《已缓存》 EP1"})
        client = _FakeClient(["不应该被调用"])
        cap = asyncio.run(gc.ensure_group_caption(client, -1001, "g1", 900, app))
        self.assertEqual(cap, "#《已缓存》 EP1")
        self.assertEqual(client.calls, 0)

    def test_fetch_and_cache(self):
        app = _FakeApp()
        client = _FakeClient(["", "#《新剧》 EP3", "别的"])
        cap = asyncio.run(gc.ensure_group_caption(client, -1001, "g1", 900, app))
        self.assertEqual(cap, "#《新剧》 EP3")
        self.assertEqual(client.calls, 1)
        self.assertEqual(app.get_raw_caption_name(-1001, "g1"), "#《新剧》 EP3")
        # second call served from cache, no extra RPC
        cap2 = asyncio.run(gc.ensure_group_caption(client, -1001, "g1", 900, app))
        self.assertEqual(cap2, "#《新剧》 EP3")
        self.assertEqual(client.calls, 1)

    def test_empty_group_attempted_once(self):
        app = _FakeApp()
        client = _FakeClient(["", ""])
        self.assertEqual(asyncio.run(gc.ensure_group_caption(client, -1, "g2", 5, app)), "")
        self.assertEqual(client.calls, 1)
        # attempted-throttle: same group within TTL -> no second RPC
        self.assertEqual(asyncio.run(gc.ensure_group_caption(client, -1, "g2", 5, app)), "")
        self.assertEqual(client.calls, 1)

    def test_rpc_exception_is_swallowed_and_does_not_poison_retry(self):
        app = _FakeApp()
        bad_client = _FakeClient([], raise_exc=RuntimeError("boom"))
        self.assertEqual(asyncio.run(gc.ensure_group_caption(bad_client, -1, "g3", 5, app)), "")
        # Transient error must NOT lock out a subsequent healthy User Client retry
        good_client = _FakeClient(["#《恢复成功》 EP1"])
        self.assertEqual(
            asyncio.run(gc.ensure_group_caption(good_client, -1, "g3", 5, app)),
            "#《恢复成功》 EP1",
        )
        self.assertEqual(good_client.calls, 1)

    def test_missing_inputs_return_empty(self):
        app = _FakeApp()
        client = _FakeClient(["x"])
        self.assertEqual(asyncio.run(gc.ensure_group_caption(None, -1, "g4", 5, app)), "")
        self.assertEqual(asyncio.run(gc.ensure_group_caption(client, -1, None, 5, app)), "")
        self.assertEqual(client.calls, 0)

    def test_application_int_str_mgid_cache_key_normalization(self):
        """Root-cause regression: Pyrogram int media_group_id must hit cache written by ensure_group_caption."""
        app = Application.__new__(Application)
        from collections import OrderedDict
        app.caption_name_dict = OrderedDict()
        app.raw_caption_name_dict = OrderedDict()
        app._max_caption_cache = 100
        app.naming = NamingConfig(enabled=True)

        xigua_cap = "😀😀   #《我获得催眠系统后我把全家都睡了》 EP1\n正文\n关键词：#西瓜短剧"
        client = _FakeClient([xigua_cap, ""])
        msg3771 = _make_video_msg(msg_id=3771, mgid=14374568641450021, file_name="12月5日 (1)(19).mp4")

        cap = asyncio.run(
            gc.ensure_group_caption(client, msg3771.chat.id, msg3771.media_group_id, msg3771.id, app)
        )
        self.assertEqual(cap, xigua_cap)
        # Lookup with int mgid (as Pyrogram returns) AND str mgid must both hit!
        self.assertEqual(app.get_raw_caption_name(-1002533442302, 14374568641450021), xigua_cap)
        self.assertEqual(app.get_raw_caption_name("-1002533442302", "14374568641450021"), xigua_cap)

        cand = extract_media_candidate(
            msg3771,
            app=app,
            chat_id=msg3771.chat.id,
            chat_title=msg3771.chat.title,
        )
        self.assertIsNotNone(cand)
        self.assertEqual(
            resolve_candidate_display_name(cand),
            "《我获得催眠系统后我把全家都睡了》 EP1.mp4",
        )

    def test_resolve_bad_name_cache_miss_with_client_succeeds(self):
        """Cache miss + usable client -> fetches sibling photo caption and derives good name."""
        app = _FakeApp()
        client = _FakeClient(["😀   #《我获得催眠系统后我把全家都睡了》 EP2\n剧情", ""])
        msg3773 = _make_video_msg(msg_id=3773, mgid=14374579748856397, file_name="12月5日 (1)(20).mp4")

        resolved = asyncio.run(
            gc.resolve_bad_name_with_group_caption(
                msg3773,
                app=app,
                client=client,
                chat_id=-1002533442302,
                chat_title="西瓜短剧|AI短剧|AI漫剧",
                current_name="12月5日 (1)(20).mp4",
                media_type="video",
            )
        )
        self.assertEqual(resolved, "《我获得催眠系统后我把全家都睡了》 EP2.mp4")
        self.assertEqual(client.calls, 1)

    def test_client_none_safe_path_no_crash(self):
        """client=None must never crash and must safely fall back to cache-only / keep original."""
        app = _FakeApp()
        msg = _make_video_msg(msg_id=3771, mgid=14374568641450021, file_name="12月5日 (1)(19).mp4")

        # Cache miss + client=None -> returns "" safely
        resolved = asyncio.run(
            gc.resolve_bad_name_with_group_caption(
                msg,
                app=app,
                client=None,
                chat_id=-1002533442302,
                chat_title="西瓜短剧",
                current_name="12月5日 (1)(19).mp4",
            )
        )
        self.assertEqual(resolved, "")

        # fix_task_bad_name_once with client=None -> returns None safely, node untouched
        node = types.SimpleNamespace(current_file_name="12月5日 (1)(19).mp4")
        fixed = asyncio.run(
            gc.fix_task_bad_name_once(
                app=app,
                client=None,
                chat_id=-1002533442302,
                message_id=3771,
                current_name="12月5日 (1)(19).mp4",
                message=msg,
                node=node,
            )
        )
        self.assertIsNone(fixed)
        self.assertEqual(node.current_file_name, "12月5日 (1)(19).mp4")

        # Cache hit + client=None -> still resolves from cache without RPC
        app.set_raw_caption_name(-1002533442302, 14374568641450021, "#《缓存命中》 EP1")
        resolved_cached = asyncio.run(
            gc.resolve_bad_name_with_group_caption(
                msg,
                app=app,
                client=None,
                chat_id=-1002533442302,
                chat_title="西瓜短剧",
                current_name="12月5日 (1)(19).mp4",
            )
        )
        self.assertEqual(resolved_cached, "《缓存命中》 EP1.mp4")

    def test_bad_name_guards_never_degrade_good_names(self):
        """Good names are untouched (0 RPC); ad-only / bad derived captions are rejected."""
        app = _FakeApp()
        client = _FakeClient(["#《不应该被拉取》 EP9"])

        # 1. Good name pre-guard: 0 RPC, returns ""
        good_msg = _make_video_msg(file_name="《圣女承欢录》 EP4.mp4")
        res = asyncio.run(
            gc.resolve_bad_name_with_group_caption(
                good_msg,
                app=app,
                client=client,
                chat_id=-1002533442302,
                chat_title="西瓜短剧",
                current_name="《圣女承欢录》 EP4.mp4",
            )
        )
        self.assertEqual(res, "")
        self.assertEqual(client.calls, 0)

        # 2. Post-guard: ad-only / bad-name caption rejected
        ad_client = _FakeClient(["点击下方链接登录官网免费观看 @promo_bot"])
        bad_msg = _make_video_msg(msg_id=3990, mgid=999001, file_name="12月5日 (1)(19).mp4")
        res2 = asyncio.run(
            gc.resolve_bad_name_with_group_caption(
                bad_msg,
                app=app,
                client=ad_client,
                chat_id=-1002533442302,
                chat_title="西瓜短剧",
                current_name="12月5日 (1)(19).mp4",
            )
        )
        self.assertEqual(res2, "")

        # 3. Post-guard: caption that derives to another bad name (e.g. pure date) rejected
        date_client = _FakeClient(["12月9日 (2)"])
        bad_msg2 = _make_video_msg(msg_id=3991, mgid=999002, file_name="12月5日 (1)(19).mp4")
        res3 = asyncio.run(
            gc.resolve_bad_name_with_group_caption(
                bad_msg2,
                app=app,
                client=date_client,
                chat_id=-1002533442302,
                chat_title="西瓜短剧",
                current_name="12月5日 (1)(19).mp4",
            )
        )
        self.assertEqual(res3, "")

        # 4. Photo media never renamed
        photo_res = asyncio.run(
            gc.resolve_bad_name_with_group_caption(
                bad_msg,
                app=app,
                client=client,
                chat_id=-1002533442302,
                current_name="12月5日.jpg",
                media_type="photo",
            )
        )
        self.assertEqual(photo_res, "")
        self.assertEqual(client.calls, 0)

        # 5. per_chat disabled respects config
        app_disabled = _FakeApp(
            naming=NamingConfig(enabled=True, per_chat=[{"match": "西瓜短剧", "enabled": False}])
        )
        dis_res = asyncio.run(
            gc.resolve_bad_name_with_group_caption(
                bad_msg,
                app=app_disabled,
                client=client,
                chat_id=-1002533442302,
                chat_title="西瓜短剧|AI短剧",
                current_name="12月5日 (1)(19).mp4",
            )
        )
        self.assertEqual(dis_res, "")
        self.assertEqual(client.calls, 0)

    def test_pick_group_caption_client_prefers_user_client_over_bot(self):
        bot_cli = _FakeClient(["bot"], is_bot=True, is_connected=True)
        user_cli = _FakeClient(["user"], is_bot=False, is_connected=True)
        disconnected_user = _FakeClient(["off"], is_bot=False, is_connected=False)

        self.assertIs(gc.pick_group_caption_client(bot_cli, fallback_client=user_cli), user_cli)
        self.assertIs(gc.pick_group_caption_client(None, fallback_client=user_cli), user_cli)
        self.assertIs(gc.pick_group_caption_client(disconnected_user, fallback_client=user_cli), user_cli)
        self.assertIs(gc.pick_group_caption_client(bot_cli, fallback_client=disconnected_user), bot_cli)
        self.assertIsNone(gc.pick_group_caption_client(None, fallback_client=None))

    def test_async_fix_task_bad_name_once_idempotent_and_disk_rename(self):
        """One-shot async fix updates node + storage + disk file, and second run is a strict no-op."""
        app = _FakeApp()
        msg3771 = _make_video_msg(msg_id=3771, mgid=14374568641450021, file_name="12月5日 (1)(19).mp4")
        client = _FakeClient(
            ["😀   #《我获得催眠系统后我把全家都睡了》 EP1\n说明", ""],
            messages_by_id={3771: msg3771},
        )
        node = types.SimpleNamespace(current_file_name="12月5日 (1)(19).mp4")
        storage_updates = []
        fake_storage = types.SimpleNamespace(
            update_extra_data=lambda tid, upd: storage_updates.append((tid, dict(upd)))
        )
        card_refreshes = []
        disk_renames = []

        async def _on_updated(name):
            card_refreshes.append(name)

        async def _on_renamed(old_p, new_p):
            disk_renames.append((old_p, new_p))

        with tempfile.TemporaryDirectory() as td:
            old_path = os.path.join(td, "12月5日 (1)(19).mp4")
            with open(old_path, "wb") as f:
                f.write(b"video-bytes")

            # Run 1 (with message=None -> fetches message via get_messages, then album caption)
            fixed1 = asyncio.run(
                gc.fix_task_bad_name_once(
                    app=app,
                    client=client,
                    chat_id=-1002533442302,
                    message_id=3771,
                    current_name="12月5日 (1)(19).mp4",
                    chat_title="西瓜短剧|AI短剧|AI漫剧",
                    message=None,
                    node=node,
                    storage=fake_storage,
                    task_id=8225,
                    completed_file_path=old_path,
                    on_updated=_on_updated,
                    on_renamed=_on_renamed,
                )
            )
            expected = "《我获得催眠系统后我把全家都睡了》 EP1.mp4"
            self.assertEqual(fixed1, expected)
            self.assertEqual(node.current_file_name, expected)
            self.assertEqual(storage_updates, [(8225, {"filename": expected, "needs_name_fix": False})])
            self.assertEqual(card_refreshes, [expected])
            expected_path = os.path.join(td, expected)
            self.assertFalse(os.path.exists(old_path))
            self.assertTrue(os.path.isfile(expected_path))
            self.assertEqual(disk_renames, [(old_path, expected_path)])
            calls_after_first = (client.msg_calls, client.calls)

            # Run 2 (idempotent): node already has good name -> returns None, 0 extra RPC/writes/callbacks
            fixed2 = asyncio.run(
                gc.fix_task_bad_name_once(
                    app=app,
                    client=client,
                    chat_id=-1002533442302,
                    message_id=3771,
                    current_name="12月5日 (1)(19).mp4",
                    chat_title="西瓜短剧|AI短剧|AI漫剧",
                    message=None,
                    node=node,
                    storage=fake_storage,
                    task_id=8225,
                    completed_file_path=expected_path,
                    on_updated=_on_updated,
                    on_renamed=_on_renamed,
                )
            )
            self.assertIsNone(fixed2)
            self.assertEqual((client.msg_calls, client.calls), calls_after_first)
            self.assertEqual(len(storage_updates), 1)
            self.assertEqual(len(card_refreshes), 1)
            self.assertTrue(os.path.isfile(expected_path))

    def test_media_meta_uses_runtime_user_client_when_client_none_or_bot(self):
        """media_downloader._get_media_meta safely handles client=None and falls back to runtime user client."""
        import media_downloader as md

        msg3771 = _make_video_msg(msg_id=3771, mgid=14374568641450021, file_name="12月5日 (1)(19).mp4")
        fake_app = _FakeApp()
        fake_app.date_format = "%Y_%m"
        fake_app.temp_save_path = "/tmp/temp"
        fake_app.get_file_name = lambda mid, fname, cap: fname or str(mid)
        fake_app.get_file_save_path = lambda _t, d, dt: f"/tmp/dl/{d}"

        with mock.patch.object(md, "app", fake_app):
            # 1) client=None and runtime.main_client=None -> does NOT crash, keeps original bad name
            runtime.set_main_client(None)
            fn1, _, _ = asyncio.run(
                md._get_media_meta(-1002533442302, msg3771, msg3771.video, "video", client=None)
            )
            self.assertTrue(fn1.endswith("12月5日 (1)(19).mp4"), fn1)

            # 2) client=None and runtime.main_client available -> uses user client and names properly
            user_cli = _FakeClient(["😀   #《我获得催眠系统后我把全家都睡了》 EP1\n剧情", ""])
            runtime.set_main_client(user_cli)
            fn2, _, _ = asyncio.run(
                md._get_media_meta(-1002533442302, msg3771, msg3771.video, "video", client=None)
            )
            self.assertTrue(fn2.endswith("《我获得催眠系统后我把全家都睡了》 EP1.mp4"), fn2)
            self.assertEqual(user_cli.calls, 1)

            # 3) Bot client passed while runtime user client is available -> prefers user client
            fake_app2 = _FakeApp()
            fake_app2.date_format = "%Y_%m"
            fake_app2.temp_save_path = "/tmp/temp"
            fake_app2.get_file_name = lambda mid, fname, cap: fname or str(mid)
            fake_app2.get_file_save_path = lambda _t, d, dt: f"/tmp/dl/{d}"
            bot_cli = _FakeClient([], raise_exc=PermissionError("CHANNEL_INVALID"), is_bot=True)
            user_cli2 = _FakeClient(["😀   #《我获得催眠系统后我把全家都睡了》 EP2\n剧情", ""])
            msg3773 = _make_video_msg(msg_id=3773, mgid=14374579748856397, file_name="12月5日 (1)(20).mp4")
            runtime.set_main_client(user_cli2)
            with mock.patch.object(md, "app", fake_app2):
                fn3, _, _ = asyncio.run(
                    md._get_media_meta(-1002533442302, msg3773, msg3773.video, "video", client=bot_cli)
                )
            self.assertTrue(fn3.endswith("《我获得催眠系统后我把全家都睡了》 EP2.mp4"), fn3)
            self.assertEqual(bot_cli.calls, 0)
            self.assertEqual(user_cli2.calls, 1)

    def test_direct_download_enqueue_resolves_bad_name_and_schedules_async_fix_on_timeout(self):
        """direct_download resolves bad name via User Client at enqueue; on timeout marks needs_name_fix."""
        from module import bot as bot_mod

        async def _run():
            # Case A: direct_download with client=None (like download_from_link) -> uses download_bot.client
            app = _FakeApp()
            user_cli = _FakeClient(["😀   #《我获得催眠系统后我把全家都睡了》 EP1\n内容", ""])
            msg3771 = _make_video_msg(msg_id=3771, mgid=14374568641450021, file_name="12月5日 (1)(19).mp4")
            trigger_msg = types.SimpleNamespace(
                id=101,
                from_user=types.SimpleNamespace(id=1433424589),
                forward_from_chat=None,
            )

            saved_calls = []
            fake_storage = types.SimpleNamespace(
                next_task_id=lambda: 9001,
                next_display_id=lambda: "1209-99",
                update_extra_data=lambda tid, upd: None,
            )
            fake_dedupe = types.SimpleNamespace(
                precheck=lambda *a, **kw: types.SimpleNamespace(
                    should_skip=False, shadow_hit=False, reason="allow", upgrade_of=None
                )
            )
            fake_dl_bot = bot_mod.DownloadBot()
            fake_dl_bot.app = app
            fake_dl_bot.client = user_cli
            fake_dl_bot.bot = object()

            async def _fake_send_card(*args, **kwargs):
                return types.SimpleNamespace(id=55555)

            def _fake_save_task(**kwargs):
                saved_calls.append(kwargs)
                return True

            with (
                mock.patch.object(bot_mod, "_bot", fake_dl_bot),
                mock.patch.object(bot_mod, "get_storage", return_value=fake_storage),
                mock.patch.object(bot_mod, "get_dedupe_service", return_value=fake_dedupe),
                mock.patch.object(bot_mod, "save_task", side_effect=_fake_save_task),
                mock.patch.object(bot_mod.task_notifier, "send_initial_card", side_effect=_fake_send_card),
                mock.patch.object(bot_mod, "clear_cancelled_task"),
            ):
                await bot_mod.direct_download(
                    fake_dl_bot,
                    -1002533442302,
                    trigger_msg,
                    msg3771,
                    client=None,
                    source_chat_id=-1002533442302,
                    source_message_id=3771,
                    source_chat_title="西瓜短剧|AI短剧|AI漫剧",
                )

            self.assertEqual(len(saved_calls), 1)
            self.assertEqual(
                saved_calls[0]["extra_data"]["filename"],
                "《我获得催眠系统后我把全家都睡了》 EP1.mp4",
            )
            self.assertNotIn("needs_name_fix", saved_calls[0]["extra_data"])

            # Case B: direct_download short timeout -> enqueues with needs_name_fix=True and spawns one-shot async fix
            gc._attempted.clear()
            app_b = _FakeApp()
            slow_cli = _FakeClient(["😀   #《我获得催眠系统后我把全家都睡了》 EP2\n内容", ""], delay=0.2)
            msg3773 = _make_video_msg(msg_id=3773, mgid=14374579748856397, file_name="12月5日 (1)(20).mp4")
            saved_b = []
            storage_updates_b = []
            spawned = []

            fake_storage_b = types.SimpleNamespace(
                next_task_id=lambda: 9002,
                next_display_id=lambda: "1209-100",
                update_extra_data=lambda tid, upd: storage_updates_b.append((tid, dict(upd))),
            )
            fake_dl_bot_b = bot_mod.DownloadBot()
            fake_dl_bot_b.app = app_b
            fake_dl_bot_b.client = slow_cli
            fake_dl_bot_b.bot = object()

            def _capture_spawn(coro, loop=None):
                t = asyncio.create_task(coro)
                spawned.append(t)
                return t

            with (
                mock.patch.object(bot_mod, "_bot", fake_dl_bot_b),
                mock.patch.object(bot_mod, "DIRECT_GROUP_CAPTION_TIMEOUT", 0.02),
                mock.patch.object(bot_mod, "get_storage", return_value=fake_storage_b),
                mock.patch.object(bot_mod, "get_dedupe_service", return_value=fake_dedupe),
                mock.patch.object(bot_mod, "save_task", side_effect=lambda **kw: (saved_b.append(kw) or True)),
                mock.patch.object(bot_mod.task_notifier, "send_initial_card", side_effect=_fake_send_card),
                mock.patch.object(bot_mod.task_notifier, "refresh_task_card", side_effect=_fake_send_card),
                mock.patch.object(bot_mod, "clear_cancelled_task"),
                mock.patch.object(bot_mod, "_spawn_bg_task", side_effect=_capture_spawn),
            ):
                await bot_mod.direct_download(
                    fake_dl_bot_b,
                    -1002533442302,
                    trigger_msg,
                    msg3773,
                    client=None,
                    source_chat_id=-1002533442302,
                    source_message_id=3773,
                    source_chat_title="西瓜短剧|AI短剧|AI漫剧",
                )
                self.assertEqual(len(saved_b), 1)
                self.assertEqual(saved_b[0]["extra_data"]["filename"], "12月5日 (1)(20).mp4")
                self.assertTrue(saved_b[0]["extra_data"].get("needs_name_fix"))
                self.assertEqual(len(spawned), 1)
                # Wait for the one-shot background fix to complete (with faster delay)
                slow_cli.delay = 0.0
                await asyncio.gather(*spawned)

            self.assertEqual(
                storage_updates_b,
                [(9002, {"filename": "《我获得催眠系统后我把全家都睡了》 EP2.mp4", "needs_name_fix": False})],
            )
            self.assertEqual(
                fake_dl_bot_b.task_node[9002].current_file_name,
                "《我获得催眠系统后我把全家都睡了》 EP2.mp4",
            )

        asyncio.run(_run())

    def test_finish_forward_media_int_mgid_regression(self):
        """Forward entry (_finish_forward_media) with real Application + int media_group_id names correctly."""
        from collections import OrderedDict
        from module import bot as bot_mod

        async def _run():
            real_app = Application.__new__(Application)
            real_app.caption_name_dict = OrderedDict()
            real_app.raw_caption_name_dict = OrderedDict()
            real_app._max_caption_cache = 100
            real_app.naming = NamingConfig(enabled=True)

            source_msg = _make_video_msg(
                msg_id=3771,
                mgid=14374568641450021,  # int, matching live Pyrogram
                file_name="12月5日 (1)(19).mp4",
            )
            pm_msg = types.SimpleNamespace(
                id=88001,
                chat=types.SimpleNamespace(id=1433424589),
                from_user=types.SimpleNamespace(id=1433424589),
                forward_from_chat=types.SimpleNamespace(
                    id=-1002533442302, title="西瓜短剧|AI短剧|AI漫剧", username="xgduanju"
                ),
                forward_from_message_id=3771,
                media_group_id=None,
                caption=None,
                video=source_msg.video,
                media=types.SimpleNamespace(value="video"),
            )
            user_cli = _FakeClient(
                ["😀   #《我获得催眠系统后我把全家都睡了》 EP1\n剧情简介", ""],
                messages_by_id={3771: source_msg},
            )
            bot_cli = _FakeClient([], is_bot=True)

            dl_bot = bot_mod.DownloadBot()
            dl_bot.app = real_app
            dl_bot.client = user_cli
            dl_bot.bot = bot_cli

            saved_calls = []
            fake_storage = types.SimpleNamespace(
                next_task_id=lambda: 9101,
                next_display_id=lambda: "1209-101",
                update_extra_data=lambda tid, upd: None,
            )
            fake_dedupe = types.SimpleNamespace(
                precheck=lambda *a, **kw: types.SimpleNamespace(
                    should_skip=False, shadow_hit=False, reason="allow", upgrade_of=None
                )
            )

            async def _fake_send_card(*args, **kwargs):
                return types.SimpleNamespace(id=77777)

            with (
                mock.patch.object(bot_mod, "_bot", dl_bot),
                mock.patch.object(bot_mod, "get_storage", return_value=fake_storage),
                mock.patch.object(bot_mod, "get_dedupe_service", return_value=fake_dedupe),
                mock.patch.object(bot_mod, "save_task", side_effect=lambda **kw: (saved_calls.append(kw) or True)),
                mock.patch.object(bot_mod.task_notifier, "send_initial_card", side_effect=_fake_send_card),
                mock.patch.object(bot_mod, "clear_cancelled_task"),
            ):
                await bot_mod._finish_forward_media(
                    client=bot_cli,
                    message=pm_msg,
                    ack_message=types.SimpleNamespace(id=77777),
                    source_chat_id=-1002533442302,
                    source_message_id=3771,
                    source_chat_title="西瓜短剧|AI短剧|AI漫剧",
                    fwd_username="xgduanju",
                    source_link="https://t.me/xgduanju/3771",
                )

            self.assertEqual(len(saved_calls), 1)
            self.assertEqual(
                saved_calls[0]["extra_data"]["filename"],
                "《我获得催眠系统后我把全家都睡了》 EP1.mp4",
            )
            # Only 1 get_media_group RPC total (cached by _finish_forward_media, hit by direct_download!)
            self.assertEqual(user_cli.calls, 1)
            self.assertEqual(bot_cli.calls, 0)

        asyncio.run(_run())


if __name__ == "__main__":
    unittest.main(verbosity=2)
