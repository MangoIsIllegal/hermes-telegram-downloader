#!/usr/bin/env python3
"""TG Bot notification & callback contract tests for Phase 1 deduplication.

Covers:
- Skip card copy:
  - duplicate_file -> ⏭️ 已跳过：重复文件（已在频道 X 下载） + [⬇️ 强制下载] t:force:<id>
  - duplicate_version -> ⏭️ 已跳过：已有更高清版本 + [⬇️ 强制下载] t:force:<id>
  - duplicate_inflight -> ⏳ 重复文件正在下载 (no force button)
- Terminal cards NEVER contain file sizes
- Batch terminal stats: total = success + failed + skipped; all-skipped -> TaskPhase.SKIPPED (NOT 批量下载完成)
- Callback t:force:<id>: one-task-one-card reuse, double-click safety, writes exclusion (with JSON fallback),
  sets bypass_dedupe=True, preserves reply_message_id/reply_chat_id for restart recovery
"""

from __future__ import annotations

import asyncio
import os
import re
import sys
import tempfile
import types
import unittest
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from module.app import DownloadStatus, TaskNode
from module.dedupe import (
    DedupeConfig,
    DedupeService,
    JsonDedupeStore,
    set_dedupe_service,
    shutdown_dedupe,
)
from module.language import Language, set_language
from module.notify import (
    TaskPhase,
    TaskStats,
    build_task_keyboard,
    compute_task_stats,
    keyboard_signature,
    render_task_card,
    resolve_task_phase,
)
from module.storage import get_storage, init_storage, shutdown_storage

_FILE_SIZE_RE = re.compile(r"\b\d+(?:\.\d+)?\s*(?:B|KB|MB|GB|TB)\b")


class _FakeBotClient:
    def __init__(self):
        self.sent = []
        self.edited = []
        self.markup_cleared = []
        self._next_id = 5000

    async def send_message(self, chat_id, text, **kwargs):
        self._next_id += 1
        self.sent.append({"chat_id": chat_id, "text": text, "id": self._next_id, **kwargs})
        return types.SimpleNamespace(id=self._next_id, chat=types.SimpleNamespace(id=chat_id))

    async def edit_message_text(self, chat_id, message_id, text, **kwargs):
        self.edited.append({"chat_id": chat_id, "message_id": message_id, "text": text, **kwargs})
        return types.SimpleNamespace(id=message_id, chat=types.SimpleNamespace(id=chat_id))

    async def edit_message_reply_markup(self, chat_id, message_id, reply_markup=None):
        self.markup_cleared.append({"chat_id": chat_id, "message_id": message_id, "reply_markup": reply_markup})


class _FakeCallbackQuery:
    def __init__(self, data: str, chat_id: int, msg_id: int, user_id: int = 9001):
        self.data = data
        self.message = types.SimpleNamespace(id=msg_id, chat=types.SimpleNamespace(id=chat_id))
        self.from_user = types.SimpleNamespace(id=user_id)
        self.answers = []

    async def answer(self, text="", **kwargs):
        self.answers.append(text)


class TestBotDedupeContract(unittest.TestCase):
    def setUp(self):
        set_language(Language.ZH)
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

    def tearDown(self):
        shutdown_dedupe()
        shutdown_storage()
        self._tmpdir.cleanup()

    def test_skip_cards_copy_buttons_and_no_file_size(self):
        # 1. duplicate_file with matched channel
        n1 = TaskNode(chat_id=-100701, limit=1, task_id=101, task_id_display="1206-101")
        n1.skip_reason = "duplicate_file"
        n1.current_file_name = "movie_hd.mp4"
        n1.dedupe_meta = {
            "reason": "duplicate_file",
            "force_downloadable": True,
            "matched": {"chat_title": "电影归档频道", "file_size": 800 * 1024 * 1024},
        }
        txt1 = render_task_card(n1, TaskPhase.SKIPPED, TaskStats(total=1, skipped=1, done=1))
        self.assertIn("⏭️", txt1)
        self.assertIn("已跳过：重复文件（已在频道 电影归档频道 下载）", txt1)
        self.assertIsNone(_FILE_SIZE_RE.search(txt1))
        kb1 = build_task_keyboard(n1, TaskPhase.SKIPPED)
        self.assertIsNotNone(kb1)
        self.assertIn("⬇️ 强制下载|t:force:1206-101", keyboard_signature(kb1))

        # 2. duplicate_version
        n2 = TaskNode(chat_id=-100701, limit=1, task_id=102, task_id_display="1206-102")
        n2.skip_reason = "duplicate_version"
        n2.current_file_name = "movie_720p.mp4"
        n2.dedupe_meta = {
            "reason": "duplicate_version",
            "force_downloadable": True,
            "matched": {"chat_title": "高清影院", "resolution": "1920x1080 (1080p)", "file_size": 1200 * 1024 * 1024},
        }
        txt2 = render_task_card(n2, TaskPhase.SKIPPED, TaskStats(total=1, skipped=1, done=1))
        self.assertIn("已跳过：已有更高清版本", txt2)
        self.assertIsNone(_FILE_SIZE_RE.search(txt2))
        kb2 = build_task_keyboard(n2, TaskPhase.SKIPPED)
        self.assertIn("t:force:1206-102", keyboard_signature(kb2))

        # 3. duplicate_inflight -> no force button
        n3 = TaskNode(chat_id=-100701, limit=1, task_id=103, task_id_display="1206-103")
        n3.skip_reason = "duplicate_inflight"
        n3.dedupe_meta = {"reason": "duplicate_inflight", "force_downloadable": False}
        txt3 = render_task_card(n3, TaskPhase.SKIPPED, TaskStats(total=1, skipped=1, done=1))
        self.assertIn("⏳", txt3)
        self.assertIn("重复文件正在下载", txt3)
        self.assertIsNone(_FILE_SIZE_RE.search(txt3))
        self.assertIsNone(build_task_keyboard(n3, TaskPhase.SKIPPED))

    def test_batch_all_skipped_shows_skipped_phase_not_completed(self):
        bnode = TaskNode(chat_id=-100702, limit=0, task_id=201, task_id_display="1206-201")
        bnode.source_chat_title = "Batch Channel"
        bnode.is_running = True
        bnode.total_task = 4
        for mid in (1, 2, 3, 4):
            bnode.download_status[mid] = DownloadStatus.SkipDownload
            bnode.stat(DownloadStatus.SkipDownload)

        stats = compute_task_stats(bnode, {}, [], is_terminal=True)
        self.assertEqual((stats.total, stats.success, stats.failed, stats.skipped), (4, 0, 0, 4))
        self.assertEqual(stats.total, stats.success + stats.failed + stats.skipped)

        phase = resolve_task_phase(bnode, stats, is_terminal_hint=True)
        self.assertIs(phase, TaskPhase.SKIPPED)

        card = render_task_card(bnode, phase, stats)
        self.assertIn("跳过", card)
        self.assertNotIn("批量下载完成", card)
        self.assertIn("共 4 · 成功 0 · 跳过 4", card)
        self.assertIsNone(_FILE_SIZE_RE.search(card))
        self.assertIsNone(build_task_keyboard(bnode, phase))

    def test_force_callback_one_card_reuse_double_click_and_json_exclusion(self):
        import module.bot as bot_mod

        fake_bot = _FakeBotClient()
        prev_bot = bot_mod._bot.bot
        bot_mod._bot.bot = fake_bot
        bot_mod._bot.task_node.clear()
        try:
            st = get_storage()
            st.mark_skipped(
                301,
                chat_id=-100703,
                msg_id=55,
                display_id="1206-301",
                file_name="/downloads/dup_clip.mp4",
                total_size=50 * 1024 * 1024,
                chat_title="Clip Source",
                from_user_id=9001,
                skip_reason="duplicate_file",
                dedupe_meta={
                    "reason": "duplicate_file",
                    "force_downloadable": True,
                    "current": {"file_unique_id": "AgAD_TG_FORCE"},
                    "matched": {"chat_title": "Old Archive"},
                },
                reply_message_id=7777,
                reply_chat_id=9001,
            )

            async def _run():
                q1 = _FakeCallbackQuery("t:force:1206-301", chat_id=9001, msg_id=7777, user_id=9001)
                await bot_mod.on_query_handler(fake_bot, q1)
                self.assertEqual(len(fake_bot.sent), 0, "Must reuse existing card instead of sending a new one")
                self.assertEqual(len(fake_bot.edited), 1)
                self.assertEqual(fake_bot.edited[0]["message_id"], 7777)
                self.assertIn("排队中", fake_bot.edited[0]["text"])

                # Exclusion persisted into JSON fallback store
                self.assertTrue(self.json_store.is_excluded(file_unique_id="AgAD_TG_FORCE", chat_id=-100703, message_id=55))

                # Pending record carries bypass_dedupe=True + reply_message_id for restart recovery
                pending_rows, total = st.list_pending()
                self.assertEqual(total, 1)
                self.assertTrue(pending_rows[0].extra_data.get("bypass_dedupe"))
                self.assertEqual(pending_rows[0].extra_data.get("reply_message_id"), 7777)

                # Double-click safety: second click must NOT clear the active queued card's keyboard
                q2 = _FakeCallbackQuery("t:force:1206-301", chat_id=9001, msg_id=7777, user_id=9001)
                await bot_mod.on_query_handler(fake_bot, q2)
                self.assertEqual(len(fake_bot.markup_cleared), 0)

            asyncio.run(_run())
        finally:
            bot_mod._bot.task_node.clear()
            bot_mod._bot.bot = prev_bot


if __name__ == "__main__":
    unittest.main(verbosity=2)
