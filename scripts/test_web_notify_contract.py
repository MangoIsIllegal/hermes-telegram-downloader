"""WebUI 路由与 Telegram 任务卡同步契约测试（无真实 Flask/Pyrogram/PG 环境也可直接调用真实函数）。

验证项：
1. /delete_task（无 scope）删除历史 completed / failed 记录时，绝不调用 schedule_webui_card_sync 篡改旧卡；
   删除活跃 pending / downloading 记录时，正确投递 schedule_webui_card_sync("delete", ..., fallback_rec=...)。
2. /batch_delete 删除活跃/pending 记录时，补调 schedule_webui_card_sync("delete", ...)，历史 completed 不触发。
3. PG 模式下 /batch_retry 对每个成功重试的任务补调 schedule_webui_card_sync("retry_queued", ...)。
4. 不触碰仓库 ./log 或生产数据。
"""

from __future__ import annotations

import os
import sys
import tempfile
import types
import unittest
from pathlib import Path
from typing import Any, Dict, List

_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))


class _FakeRequest:
    def __init__(self):
        self.args: Dict[str, Any] = {}
        self._json: Any = None
        self.method: str = "POST"
        self.path: str = "/"
        self.headers: Dict[str, str] = {}

    def get_json(self, silent: bool = False):
        return self._json


def _ensure_flask_stub_and_import_web():
    """在纯 stdlib 环境下为 module.web 注入最小 Flask 桩（若真实 Flask 已安装则优先使用桩 request 上下文）。"""
    from scripts.test_round6_regressions import _ensure_optional_runtime_stubs

    _ensure_optional_runtime_stubs()

    fake_req = _FakeRequest()
    if "flask" not in sys.modules:
        try:
            import flask  # noqa: F401
        except ImportError:
            flask_mod = types.ModuleType("flask")

            class _FakeFlaskApp:
                def __init__(self, *args, **kwargs):
                    self.secret_key = ""
                    self.config: Dict[str, Any] = {}
                    self.jinja_env = types.SimpleNamespace(auto_reload=False)
                    self._routes: Dict[str, Any] = {}

                def route(self, rule, **options):
                    def _dec(fn):
                        self._routes[rule] = fn
                        return fn
                    return _dec

                def before_request(self, fn):
                    return fn

                def after_request(self, fn):
                    return fn

                def run(self, *args, **kwargs):
                    pass

            flask_mod.Flask = _FakeFlaskApp
            flask_mod.jsonify = lambda payload: payload
            flask_mod.make_response = lambda payload: payload
            flask_mod.render_template = lambda *a, **kw: ""
            flask_mod.request = fake_req
            sys.modules["flask"] = flask_mod

    import module.web as web_mod

    return web_mod, fake_req


class TestWebNotifyContract(unittest.TestCase):
    """直接调用 module.web 真实路由函数校验卡片同步契约。"""

    def setUp(self):
        self.web_mod, self.fake_req = _ensure_flask_stub_and_import_web()
        self._tmpdir = tempfile.TemporaryDirectory()
        from module.storage import get_storage, init_storage

        init_storage({"storage": {"backend": "file", "file": {"data_dir": self._tmpdir.name}}})
        self.assertEqual(
            os.path.realpath(str(get_storage().data_dir)),
            os.path.realpath(self._tmpdir.name),
        )
        self._orig_request = self.web_mod.request
        self._orig_jsonify = self.web_mod.jsonify
        self.web_mod.request = self.fake_req
        self.web_mod.jsonify = lambda payload: payload

    def tearDown(self):
        self.web_mod.request = self._orig_request
        self.web_mod.jsonify = self._orig_jsonify
        from module.storage import shutdown_storage

        shutdown_storage()
        self._tmpdir.cleanup()

    def test_delete_task_completed_vs_pending_card_sync(self):
        import module.bot as bot_mod
        from module.storage import get_storage
        from module.storage.base import TaskRecord

        st = get_storage()
        # 1) 历史 completed 记录 + 历史 failed 记录
        st.mark_completed(
            9101,
            chat_id=-100910,
            msg_id=1,
            display_id="1205-9101",
            file_name="/dl/done.mp4",
            save_path="/dl/done.mp4",
            total_size=1024,
        )
        st.mark_failed(
            9102,
            chat_id=-100910,
            msg_id=2,
            display_id="1205-9102",
            file_name="/dl/fail.mp4",
            error_message="boom",
        )
        # 2) 活跃 pending 记录（带 reply_message_id）
        st.create_task(
            TaskRecord(
                id=9103,
                task_id=9103,
                display_id="1205-9103",
                task_type="direct",
                status="pending",
                chat_id=-100910,
                message_id=3,
                from_user_id=9001,
                extra_data={"message_id": 3, "reply_message_id": 7777, "reply_chat_id": 9001},
            )
        )

        sync_calls: List[tuple] = []
        orig_sync = bot_mod.schedule_webui_card_sync
        bot_mod.schedule_webui_card_sync = lambda action, ident, *, fallback_rec=None: (
            sync_calls.append((action, str(ident), fallback_rec)) or True
        )
        try:
            # 无 scope 删除 completed -> 成功但不得同步卡片
            self.fake_req.args = {"task_id": "-100910_1"}
            res1 = self.web_mod.web_delete_task()
            self.assertEqual(res1["code"], "1")
            self.assertEqual(len(sync_calls), 0, "Deleting completed record must NOT trigger delete card sync")

            # 无 scope 删除 failed -> 成功但不得同步卡片
            self.fake_req.args = {"task_id": "1205-9102"}
            res2 = self.web_mod.web_delete_task()
            self.assertEqual(res2["code"], "1")
            self.assertEqual(len(sync_calls), 0, "Deleting failed record must NOT trigger delete card sync")

            # 无 scope 删除 pending -> 必须触发 delete 卡片同步且携带活跃 fallback_rec
            self.fake_req.args = {"task_id": "9103"}
            res3 = self.web_mod.web_delete_task()
            self.assertEqual(res3["code"], "1")
            self.assertEqual(len(sync_calls), 1)
            self.assertEqual(sync_calls[0][0], "delete")
            self.assertEqual(sync_calls[0][1], "9103")
            self.assertIsNotNone(sync_calls[0][2])
            self.assertEqual(sync_calls[0][2].status, "pending")
        finally:
            bot_mod.schedule_webui_card_sync = orig_sync

    def test_batch_delete_and_pg_batch_retry_card_sync(self):
        import module.bot as bot_mod
        from module.storage import get_storage
        from module.storage.base import TaskRecord

        st = get_storage()
        st.mark_completed(
            9201,
            chat_id=-100920,
            msg_id=1,
            display_id="1205-9201",
            file_name="/dl/c.mp4",
            save_path="/dl/c.mp4",
            total_size=512,
        )
        st.create_task(
            TaskRecord(
                id=9202,
                task_id=9202,
                display_id="1205-9202",
                task_type="direct",
                status="pending",
                chat_id=-100920,
                message_id=2,
                from_user_id=9001,
                extra_data={"message_id": 2, "reply_message_id": 8888, "reply_chat_id": 9001},
            )
        )

        sync_calls: List[tuple] = []
        orig_sync = bot_mod.schedule_webui_card_sync
        bot_mod.schedule_webui_card_sync = lambda action, ident, *, fallback_rec=None: (
            sync_calls.append((action, str(ident), fallback_rec)) or True
        )
        try:
            # /batch_delete 同时含 completed 与 pending -> 仅 pending 触发 delete 卡片同步
            self.fake_req._json = {"task_ids": ["-100920_1", "9202"]}
            res = self.web_mod.web_batch_delete()
            self.assertEqual(res["code"], "1")
            self.assertEqual(len(sync_calls), 1)
            self.assertEqual(sync_calls[0][0], "delete")
            self.assertEqual(sync_calls[0][1], "9202")
            self.assertIsNotNone(sync_calls[0][2])
            self.assertEqual(sync_calls[0][2].status, "pending")

            # PG 模式 /batch_retry -> 为每个重试任务触发 retry_queued 卡片同步
            sync_calls.clear()
            retried_rec = TaskRecord(
                id=9301,
                task_id=9301,
                display_id="1205-9301",
                task_type="direct",
                status="pending",
                chat_id=-100930,
                message_id=10,
                from_user_id=9001,
                extra_data={"reply_message_id": 9999, "reply_chat_id": 9001},
            )
            fake_pg = types.SimpleNamespace(
                backend_name="postgres",
                retry_failed=lambda ident: retried_rec if ident == "1205-9301" else None,
            )
            orig_get_storage = self.web_mod.get_storage
            self.web_mod.get_storage = lambda: fake_pg
            try:
                self.fake_req._json = {"task_ids": ["1205-9301", "missing-id"]}
                res_retry = self.web_mod.web_batch_retry()
                self.assertEqual(res_retry["code"], "1")
                self.assertEqual(res_retry["queued"], 1)
                self.assertEqual(len(res_retry["errors"]), 1)
                self.assertEqual(len(sync_calls), 1)
                self.assertEqual(sync_calls[0][0], "retry_queued")
                self.assertEqual(sync_calls[0][1], "9301")
                self.assertIs(sync_calls[0][2], retried_rec)
            finally:
                self.web_mod.get_storage = orig_get_storage
        finally:
            bot_mod.schedule_webui_card_sync = orig_sync

    def test_p0_file_backend_async_retry_reuses_card_and_reclaims_duplicate_card(self):
        import asyncio
        import module.bot as bot_mod
        from module.app import TaskNode
        from module.notify import TaskPhase, task_notifier
        from module.storage import get_storage
        from module.task_store import save_task
        from scripts.test_notify import _FakeBotClient

        async def _run():
            fake_bot = _FakeBotClient()

            class _FakeUserClient:
                async def get_messages(self, cid, mid):
                    return types.SimpleNamespace(
                        id=int(mid),
                        empty=False,
                        chat=types.SimpleNamespace(id=int(cid), title="重试测试群"),
                    )

            old_bot = bot_mod._bot.bot
            old_client = bot_mod._bot.client
            old_nodes = dict(bot_mod._bot.task_node)
            old_app = self.web_mod._app
            bot_mod._bot.bot = fake_bot
            bot_mod._bot.client = _FakeUserClient()
            bot_mod._bot.task_node.clear()

            try:
                st = get_storage()
                # 1) File 后端 save_task(reply_message_id=5001) -> mark_failed -> 移除内存节点 -> _async_retry_download
                save_task(
                    task_id=9401,
                    chat_id=-100940,
                    url="",
                    start_offset_id=0,
                    end_offset_id=0,
                    limit=1,
                    download_filter=None,
                    from_user_id=9001,
                    task_type="direct",
                    extra_data={
                        "message_id": 41,
                        "task_id_display": "1206-9401",
                        "reply_message_id": 5001,
                        "reply_chat_id": 9001,
                    },
                )
                st.mark_failed(
                    9401,
                    chat_id=-100940,
                    msg_id=41,
                    display_id="1206-9401",
                    file_name="retry_demo.mp4",
                    error_message="connection lost",
                    from_user_id=9001,
                )
                bot_mod._bot.remove_task_node(9401)
                failed_list = self.web_mod.get_failed_downloads()
                target = next((f for f in failed_list if f.get("task_id") == "1206-9401"), None)
                self.assertIsNotNone(target)
                self.assertEqual(target.get("reply_message_id"), 5001)
                self.assertEqual(target.get("reply_chat_id"), 9001)

                # 模拟 web_retry_task 先移除失败记录，再带 target 持久化 reply_id 触发 _async_retry_download
                self.web_mod.remove_failed_download("1206-9401")
                await self.web_mod._async_retry_download(
                    -100940,
                    41,
                    from_user_id="9001",
                    original_task_id="1206-9401",
                    reply_message_id=target.get("reply_message_id", 0),
                    reply_chat_id=target.get("reply_chat_id", ""),
                )
                self.assertEqual(fake_bot.sent, [], "Reusing failed card MUST NOT send a duplicate card")
                self.assertEqual(len(fake_bot.edited), 1)
                self.assertEqual(fake_bot.edited[-1]["message_id"], 5001)
                self.assertIn("重试排队中", fake_bot.edited[-1]["text"])

                # 1b) 不显式传 reply_message_id 时，直接调用 _async_retry_download 也能从 failed 存储回读 5002
                tid2 = st.next_task_id()
                save_task(
                    task_id=tid2,
                    chat_id=-100940,
                    url="",
                    start_offset_id=0,
                    end_offset_id=0,
                    limit=1,
                    download_filter=None,
                    from_user_id=9001,
                    task_type="direct",
                    extra_data={
                        "message_id": 42,
                        "task_id_display": "1206-9402",
                        "reply_message_id": 5002,
                        "reply_chat_id": 9001,
                    },
                )
                st.mark_failed(
                    tid2,
                    chat_id=-100940,
                    msg_id=42,
                    display_id="1206-9402",
                    file_name="retry_demo2.mp4",
                    error_message="timeout",
                    from_user_id=9001,
                )
                bot_mod._bot.remove_task_node(tid2)
                await self.web_mod._async_retry_download(
                    -100940,
                    42,
                    from_user_id="9001",
                    original_task_id="1206-9402",
                )
                self.assertEqual(fake_bot.sent, [])
                self.assertEqual(fake_bot.edited[-1]["message_id"], 5002)

                # 2) 命中内存 old_node 时移除旧节点并取消其未完成终态补偿，避免反写新卡
                tid3 = st.next_task_id()
                old_node = TaskNode(
                    chat_id=-100940,
                    from_user_id=9001,
                    reply_message_id=5003,
                    limit=1,
                    bot=fake_bot,
                    task_id=tid3,
                    task_id_display="1206-9403",
                )
                old_node.reply_chat_id = 9001
                bot_mod._bot.add_task_node(old_node)
                pending_final_task = asyncio.create_task(asyncio.sleep(60))
                task_notifier._pending_final_tasks[str(tid3)] = pending_final_task
                try:
                    await self.web_mod._async_retry_download(
                        -100940,
                        43,
                        from_user_id="9001",
                        original_task_id="1206-9403",
                    )
                    await asyncio.sleep(0)
                    self.assertNotIn(tid3, bot_mod._bot.task_node)
                    self.assertTrue(pending_final_task.cancelled())
                    self.assertEqual(fake_bot.sent, [])
                    self.assertEqual(fake_bot.edited[-1]["message_id"], 5003)
                finally:
                    if not pending_final_task.done():
                        pending_final_task.cancel()
                    task_notifier._pending_final_tasks.pop(str(tid3), None)

                # 3) save_task 返回 False（同 chat_id+msg_id 已在队列中）且本次新发了占位卡 -> 收回为重复提示且清键盘
                tid4 = st.next_task_id()
                save_task(
                    task_id=tid4,
                    chat_id=-100940,
                    url="",
                    start_offset_id=0,
                    end_offset_id=0,
                    limit=1,
                    download_filter=None,
                    from_user_id=9001,
                    task_type="direct",
                    extra_data={"message_id": 44, "task_id_display": "1206-9404"},
                )
                sent_before = len(fake_bot.sent)
                await self.web_mod._async_retry_download(
                    -100940,
                    44,
                    from_user_id="9001",
                    original_task_id="1206-missing",
                )
                self.assertEqual(len(fake_bot.sent), sent_before + 1)
                orphan_mid = fake_bot.sent[-1]["id"]
                self.assertEqual(fake_bot.edited[-1]["message_id"], orphan_mid)
                self.assertIn("已在队列中", fake_bot.edited[-1]["text"])
                self.assertIsNone(fake_bot.edited[-1]["reply_markup"])
            finally:
                bot_mod._bot.bot = old_bot
                bot_mod._bot.client = old_client
                bot_mod._bot.task_node = old_nodes
                self.web_mod._app = old_app

        asyncio.run(_run())

    def test_fix4_p1_reused_card_duplicate_reclaim_deleted_fallback_and_rollback_card_id(self):
        # Fix4 P1-3 & P2-5:
        # (1) 已有活跃 (chat=-100940, msg=45, reply=6002)，用 reply=6001 重试 -> 6001 变为“已在队列中”且清空键盘，6002 不被篡改
        # (2) 复用卡编辑遇 MessageIdInvalid (card_deleted=True) -> 清零 reply_message_id 并补发新卡写入 save_task
        # (3) _async_retry_download 取消息失败回滚 _restore_failed -> 保留 reply_message_id / reply_chat_id
        import asyncio
        import module.bot as bot_mod
        from module.storage import get_storage
        from module.task_store import save_task
        from scripts.test_notify import _FakeBotClient

        class MessageIdInvalid(Exception):
            pass

        async def _run():
            fake_bot = _FakeBotClient()
            fail_get_msg_ids = {47}

            class _FakeUserClient:
                async def get_messages(self, cid, mid):
                    if int(mid) in fail_get_msg_ids:
                        raise RuntimeError("network down")
                    return types.SimpleNamespace(
                        id=int(mid),
                        empty=False,
                        chat=types.SimpleNamespace(id=int(cid), title="重试复审群"),
                    )

            old_bot = bot_mod._bot.bot
            old_client = bot_mod._bot.client
            old_nodes = dict(bot_mod._bot.task_node)
            old_app = self.web_mod._app
            bot_mod._bot.bot = fake_bot
            bot_mod._bot.client = _FakeUserClient()
            bot_mod._bot.task_node.clear()

            try:
                st = get_storage()
                # 1) 已有活跃 (chat=-100940, msg=45, reply=6002)
                tid_active = st.next_task_id()
                save_task(
                    task_id=tid_active,
                    chat_id=-100940,
                    url="",
                    start_offset_id=0,
                    end_offset_id=0,
                    limit=1,
                    download_filter=None,
                    from_user_id=9001,
                    task_type="direct",
                    extra_data={
                        "message_id": 45,
                        "task_id_display": "1206-9405",
                        "reply_message_id": 6002,
                        "reply_chat_id": 9001,
                    },
                )
                # 用 reply=6001 重试同 (chat=-100940, msg=45) -> save_task=False -> 6001 必须回收为“已在队列中”且清键盘
                await self.web_mod._async_retry_download(
                    -100940,
                    45,
                    from_user_id="9001",
                    original_task_id="1206-old45",
                    reply_message_id=6001,
                    reply_chat_id=9001,
                )
                edits_6001 = [e for e in fake_bot.edited if e["message_id"] == 6001]
                edits_6002 = [e for e in fake_bot.edited if e["message_id"] == 6002]
                self.assertGreaterEqual(len(edits_6001), 2)
                self.assertIn("已在队列中", edits_6001[-1]["text"])
                self.assertIn("#1206-9405", edits_6001[-1]["text"])
                self.assertIsNone(edits_6001[-1]["reply_markup"])
                self.assertEqual(edits_6002, [], "Existing active task card 6002 must not be touched")

                # 2) 复用卡 6009 已被用户删除 (MessageIdInvalid) -> 清零 reply_message_id 并 send_initial_card 补发新卡
                sent_before = len(fake_bot.sent)
                fake_bot.edit_side_effects.append(MessageIdInvalid("MESSAGE_ID_INVALID"))
                await self.web_mod._async_retry_download(
                    -100940,
                    46,
                    from_user_id="9001",
                    original_task_id="1206-old46",
                    reply_message_id=6009,
                    reply_chat_id=9001,
                )
                self.assertEqual(len(fake_bot.sent), sent_before + 1, "Deleted reused card must fall back to send_initial_card")
                new_card_mid = fake_bot.sent[-1]["id"]
                self.assertNotEqual(new_card_mid, 6009)
                saved_46 = st.find_task("-100940_46", allowed_statuses=("pending", "fetching", "downloading"))
                self.assertIsNotNone(saved_46)
                self.assertEqual((saved_46.extra_data or {}).get("reply_message_id"), new_card_mid)

                # 3) 取消息失败触发 _restore_failed -> 失败记录保留原 reply_message_id=6010 / reply_chat_id=9001
                await self.web_mod._async_retry_download(
                    -100940,
                    47,
                    from_user_id="9001",
                    original_task_id="1206-old47",
                    reply_message_id=6010,
                    reply_chat_id=9001,
                )
                failed_list = self.web_mod.get_failed_downloads()
                rec_47 = next((f for f in failed_list if f.get("task_id") == "1206-old47"), None)
                self.assertIsNotNone(rec_47)
                self.assertEqual(rec_47.get("reply_message_id"), 6010)
                self.assertEqual(rec_47.get("reply_chat_id"), 9001)
            finally:
                bot_mod._bot.bot = old_bot
                bot_mod._bot.client = old_client
                bot_mod._bot.task_node = old_nodes
                self.web_mod._app = old_app

        asyncio.run(_run())


if __name__ == "__main__":
    unittest.main(verbosity=2)
