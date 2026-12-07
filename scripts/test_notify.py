"""Bot 通知系统全量单元测试（纯 stdlib 可运行，无需 Pyrogram，不触碰真实 ./log 或 PG）。

覆盖范围：
- 纯 HTML 渲染快照（单文件 / 批量 / 转发 / 监听 / 上传 / 菜单 / /get_info / /stop / 报错 / 限速）
- 终态不含文件大小、不含树状字符、不含反引号包裹、不含 em dash、不含 None
- HTML 转义、文件名视觉宽度截断（保扩展名与尾号）、3800 字符硬预算与标签闭合
- compute_task_stats 权威统计口径（批量 6 成功 + 2 失败 + 2 跳过 = 总数 10、跨 ID 匹配、_move_task_to_failed）
- TaskNotifier 节流（5s + 10% bucket + 30s 保活 + 状态跃迁强刷 + 转发/上传不锁死 0% + FloodWait 终态补偿 + MessageIdInvalid 补发 + 终态单调锁）
- ThrottleNotifier 并发限速去重与 15s 恢复防抖
- 交互回调（t:pause/resume/cancel/retry、s:one/all/all_ok/close、旧 stop_download 优雅过期、ListenForward 彻底停止）
- reply_message_id / reply_chat_id 持久化与重启恢复复用旧卡、旧任务缺字段降级补发并回写
"""

from __future__ import annotations

import asyncio
import html.parser
import importlib
import logging
import os
import re
import sys
import tempfile
import time
import types
import unittest
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional

_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

# 1. 先在完全无 Pyrogram 的纯 stdlib 环境下导入 module.notify 与 utils.format，验证零第三方强依赖
from module.language import Language, get_language, set_language
from module.notify import (
    MAX_CARD_CHARS,
    FailedItem,
    GlobalEditGate,
    TaskNotifier,
    TaskPhase,
    TaskStats,
    ThrottleNotifier,
    build_source_link,
    build_stop_panel,
    build_task_keyboard,
    compute_task_stats,
    esc,
    esc_attr,
    format_skip_reason,
    get_bot_commands_spec,
    humanize_error,
    keyboard_signature,
    notify_text,
    render_ad_result,
    render_ad_usage,
    render_duplicate_task,
    render_error_chat_resolve,
    render_error_download_usage,
    render_error_filter_syntax,
    render_error_forward_self,
    render_error_forward_usage,
    render_error_get_info_usage,
    render_error_invalid_link,
    render_error_msg_unavailable,
    render_error_no_media,
    render_error_range_invalid,
    render_get_info,
    render_help_menu,
    render_language_updated,
    render_language_usage,
    render_stop_panel,
    render_storage_error,
    render_task_card,
    render_throttle_flood,
    render_throttle_recovered,
    render_throttle_suspected,
    render_throttle_timeout,
)
from utils.format import (
    create_progress_bar,
    format_display_filename,
    format_duration_zh,
)

# 文件大小检测正则（终态绝不允许出现文件大小字符串）
_FILE_SIZE_RE = re.compile(r"\b\d+(?:\.\d+)?\s*(?:B|KB|MB|GB|TB)\b")


class _TagBalanceChecker(html.parser.HTMLParser):
    """校验 Telegram HTML 子集标签完整闭合。"""

    def __init__(self):
        super().__init__()
        self.stack: List[str] = []
        self.errors: List[str] = []

    def handle_starttag(self, tag: str, attrs):
        self.stack.append(tag)

    def handle_endtag(self, tag: str):
        if not self.stack or self.stack[-1] != tag:
            self.errors.append(f"Mismatched closing tag </{tag}> (stack={self.stack})")
            return
        self.stack.pop()

    def check(self, text: str) -> List[str]:
        self.stack.clear()
        self.errors.clear()
        self.feed(text)
        self.close()
        if self.stack:
            self.errors.append(f"Unclosed tags: {self.stack}")
        return list(self.errors)


def _assert_clean_user_html(tc: unittest.TestCase, text: str, *, terminal: bool = False):
    """通用视觉与 HTML 合规断言。"""
    tc.assertNotIn("├─", text)
    tc.assertNotIn("└─", text)
    tc.assertNotIn("│", text)
    tc.assertNotIn("`", text)
    tc.assertNotIn("\u2014", text, f"Found forbidden em dash in: {text}")
    tc.assertNotIn("<class '", text)
    tc.assertNotRegex(text, r"(?<!\w)None(?!\w)")
    tc.assertLessEqual(len(text), 4096)
    errs = _TagBalanceChecker().check(text)
    tc.assertEqual(errs, [], f"Unbalanced HTML in:\n{text}\nErrors: {errs}")
    if terminal:
        tc.assertIsNone(
            _FILE_SIZE_RE.search(text),
            f"Terminal card must NOT include file size:\n{text}",
        )


class _DummyEnum:
    def __init__(self, name: str):
        self.name = name


class _FakeNode:
    """不依赖 TaskNode / ruamel 的轻量节点桩，供纯 stdlib 渲染和节流单测使用。"""

    def __init__(
        self,
        *,
        task_id=101,
        task_id_display="1205-3",
        chat_id=-100123456,
        from_user_id=9001,
        reply_message_id=500,
        reply_chat_id=9001,
        limit=1,
        task_type_name="Download",
        upload_telegram_chat_id=None,
        source_chat_title="摄影精选频道",
        dst_chat_title="",
        source_chat_id=-100123456,
        source_message_id=42,
        start_offset_id=1,
        end_offset_id=0,
        bot=None,
        created_at=None,
    ):
        self.task_id = task_id
        self.task_id_display = task_id_display
        self.chat_id = chat_id
        self.from_user_id = from_user_id
        self.reply_message_id = reply_message_id
        self.reply_chat_id = reply_chat_id
        self.limit = limit
        self.task_type = _DummyEnum(task_type_name)
        self.upload_telegram_chat_id = upload_telegram_chat_id
        self.source_chat_title = source_chat_title
        self.dst_chat_title = dst_chat_title
        self.source_chat_id = source_chat_id
        self.source_message_id = source_message_id
        self.start_offset_id = start_offset_id
        self.end_offset_id = end_offset_id
        self.bot = bot
        self.total_task = 0
        self.total_download_task = 0
        self.success_download_task = 0
        self.failed_download_task = 0
        self.skip_download_task = 0
        self.total_forward_task = 0
        self.success_forward_task = 0
        self.failed_forward_task = 0
        self.skip_forward_task = 0
        self.upload_success_count = 0
        self.is_running = True
        self.is_stop_transmission = False
        self.download_status: Dict[Any, Any] = {}
        self.upload_stat_dict: Dict[Any, Any] = {}
        self.cloud_drive_upload_stat_dict: Dict[Any, Any] = {}
        self.phase = "queued"
        self.final_notified = False
        self.card_deleted = False
        self.last_edit_msg = ""
        self.last_keyboard_sig = ""
        self.last_progress_key = None
        self.last_progress_pct = -1
        self.last_card_edit_time = 0.0
        self.last_reply_time = 0.0
        self.flood_wait_until = 0.0
        self.skip_reason = ""
        self.error_summary = ""
        self.is_reply_comment = False
        self.is_retry = False
        self.current_file_name = ""
        self.forward_failed_items: List[Any] = []
        self.created_at = time.time() if created_at is None else created_at

    def is_finish(self):
        return self.is_stop_transmission or (
            self.is_running
            and self.task_type.name != "ListenForward"
            and self.total_task > 0
            and self.total_task == self.total_download_task
        )


class _FakeFloodWait(Exception):
    def __init__(self, value: int):
        self.value = value
        super().__init__(f"FLOOD_WAIT_{value}")


_FakeFloodWait.__name__ = "FloodWait"


class _FakeMessageIdInvalid(Exception):
    pass


_FakeMessageIdInvalid.__name__ = "MessageIdInvalid"


class _FakeBotClient:
    """记录所有 send_message / edit_message_text / edit_message_reply_markup 调用。"""

    def __init__(self):
        self.sent: List[Dict[str, Any]] = []
        self.edited: List[Dict[str, Any]] = []
        self.markup_cleared: List[Dict[str, Any]] = []
        self._next_id = 1000
        self.edit_side_effects: List[Any] = []
        self.send_side_effects: List[Any] = []

    async def send_message(self, chat_id, text, **kwargs):
        if self.send_side_effects:
            eff = self.send_side_effects.pop(0)
            if isinstance(eff, BaseException):
                raise eff
        mid = self._next_id
        self._next_id += 1
        self.sent.append({"id": mid, "chat_id": chat_id, "text": text, **kwargs})
        return types.SimpleNamespace(id=mid, chat=types.SimpleNamespace(id=chat_id), text=text)

    async def edit_message_text(self, chat_id, message_id, text, **kwargs):
        if self.edit_side_effects:
            eff = self.edit_side_effects.pop(0)
            if isinstance(eff, BaseException):
                raise eff
        self.edited.append(
            {"chat_id": chat_id, "message_id": message_id, "text": text, **kwargs}
        )
        return types.SimpleNamespace(id=message_id, chat=types.SimpleNamespace(id=chat_id), text=text)

    async def edit_message_reply_markup(self, chat_id, message_id, reply_markup=None):
        self.markup_cleared.append(
            {"chat_id": chat_id, "message_id": message_id, "reply_markup": reply_markup}
        )


class TestFormatAndEscaping(unittest.TestCase):
    """工具函数、HTML 转义、文件名截断与错误归一化测试。"""

    def setUp(self):
        set_language(Language.ZH)

    def test_progress_bar_clamping_and_chars(self):
        self.assertEqual(create_progress_bar(-10), "░░░░░░░░░░")
        self.assertEqual(create_progress_bar(0), "░░░░░░░░░░")
        self.assertEqual(create_progress_bar(50), "▓▓▓▓▓░░░░░")
        self.assertEqual(create_progress_bar(150), "▓▓▓▓▓▓▓▓▓▓")
        self.assertEqual(len(create_progress_bar(73)), 10)

    def test_display_filename_preserves_ext_and_tail_number(self):
        # 保留扩展名和尾号 EP12.mp4
        long_ep = "这是一个非常非常长的纪录片合集名称_高清完整未删减版_2026_EP12.mp4"
        short = format_display_filename(long_ep, max_width=28)
        self.assertTrue(short.endswith("EP12.mp4"), f"Expected tail preserved, got: {short}")
        self.assertIn("…", short)

        # 纯中文 80 字
        cjk80 = "测试中文文件名" * 12 + ".mkv"
        short_cjk = format_display_filename(cjk80, max_width=24)
        self.assertTrue(short_cjk.endswith(".mkv"))
        self.assertIn("…", short_cjk)

        # 无扩展名与特殊字符
        special = "/downloads/<script>&\"_'_[1080p]_🎬_无后缀文件"
        short_sp = format_display_filename(special, max_width=36)
        self.assertNotIn("/downloads/", short_sp)
        self.assertIn("<script>", short_sp)
        # 经 esc 后安全
        escaped = esc(short_sp)
        self.assertIn("&lt;script&gt;&amp;", escaped)
        self.assertNotIn("<script>", escaped)

    def test_duration_and_error_humanizer(self):
        self.assertEqual(format_duration_zh(45), "45 秒")
        self.assertEqual(format_duration_zh(135), "2 分 15 秒")
        self.assertEqual(format_duration_zh(135, compact=True), "2分15秒")
        self.assertEqual(format_duration_zh(3660, compact=True), "1小时1分")

        self.assertEqual(humanize_error("CHANNEL_PRIVATE"), "无权访问该频道/群组")
        self.assertEqual(humanize_error("MESSAGE_ID_INVALID"), "消息不存在或已删除")
        self.assertEqual(humanize_error("FILE_REFERENCE_EXPIRED"), "文件引用已过期")
        self.assertEqual(humanize_error("TimeoutError: Request timed out"), "网络连接超时")
        self.assertEqual(humanize_error("FLOOD_WAIT_120"), "触发 Telegram 限速")
        # 剥离 <class '...'> 与换行，无 em dash
        cleaned = humanize_error("<class 'RuntimeError'>: line1 — detail\nline2 traceback")
        self.assertNotIn("<class", cleaned)
        self.assertNotIn("\n", cleaned)
        self.assertNotIn("\u2014", cleaned)


class TestRenderSnapshotsAndBudget(unittest.TestCase):
    """全场景渲染快照、终态无文件大小与 3800 字符硬预算测试。"""

    def setUp(self):
        set_language(Language.ZH)

    def test_single_file_all_phases(self):
        now = 2000.0
        node = _FakeNode(created_at=now - 135)
        node.current_file_name = "2026_旅行Vlog_<HD>&精选_EP03.mp4"

        # Queued
        q_txt = render_task_card(node, TaskPhase.QUEUED, TaskStats(), now=now)
        _assert_clean_user_html(self, q_txt)
        self.assertIn("排队中", q_txt)
        self.assertIn("#1205-3", q_txt)
        self.assertIn("&lt;HD&gt;&amp;精选", q_txt)

        # Running
        run_stats = TaskStats(
            active_count=1,
            active_file_name=node.current_file_name,
            progress_pct=52,
            speed_bps=3.4 * 1024 * 1024,
        )
        r_txt = render_task_card(node, TaskPhase.RUNNING, run_stats, now=now)
        _assert_clean_user_html(self, r_txt)
        self.assertIn("▓▓▓▓▓░░░░░ 52% · 3.4 MB/s", r_txt)

        # Paused
        p_txt = render_task_card(node, TaskPhase.PAUSED, run_stats, now=now)
        _assert_clean_user_html(self, p_txt)
        self.assertIn("已暂停", p_txt)
        self.assertNotIn("MB/s", p_txt)

        # Completed (终态绝不含文件大小，含耗时 >= 60s)
        comp_stats = TaskStats(total=1, success=1, done=1, completed_file_name=node.current_file_name)
        c_txt = render_task_card(node, TaskPhase.COMPLETED, comp_stats, now=now)
        _assert_clean_user_html(self, c_txt, terminal=True)
        self.assertIn("下载完成", c_txt)
        self.assertIn("用时 2分15秒", c_txt)
        self.assertIsNone(build_task_keyboard(node, TaskPhase.COMPLETED))

        # Skipped
        node.skip_reason = "文件已存在"
        s_txt = render_task_card(node, TaskPhase.SKIPPED, TaskStats(total=1, skipped=1, done=1), now=now)
        _assert_clean_user_html(self, s_txt, terminal=True)
        self.assertIn("已跳过（文件已存在）", s_txt)
        self.assertIsNone(build_task_keyboard(node, TaskPhase.SKIPPED))

        # Cancelled
        x_txt = render_task_card(node, TaskPhase.CANCELLED, TaskStats(), now=now)
        _assert_clean_user_html(self, x_txt, terminal=True)
        self.assertIn("任务已取消", x_txt)
        self.assertNotIn("跳过", x_txt)
        self.assertIsNone(build_task_keyboard(node, TaskPhase.CANCELLED))

        # Failed (带归一化原因 + 可点击链接 + [重试] 按钮，不含文件大小)
        f_stats = TaskStats(
            total=1,
            failed=1,
            done=1,
            failed_items=[
                FailedItem(
                    msg_id="42",
                    file_name="纪录片_03.mkv",
                    error_message="FILE_REFERENCE_EXPIRED",
                    source_link="https://t.me/c/123456/42",
                )
            ],
            source_link="https://t.me/c/123456/42",
        )
        f_txt = render_task_card(node, TaskPhase.FAILED, f_stats, now=now)
        _assert_clean_user_html(self, f_txt, terminal=True)
        self.assertIn("下载失败", f_txt)
        self.assertIn("文件引用已过期", f_txt)
        self.assertIn('<a href="https://t.me/c/123456/42">查看原消息</a>', f_txt)
        kb = build_task_keyboard(node, TaskPhase.FAILED)
        self.assertIn("t:retry:1205-3", keyboard_signature(kb))

    def test_batch_partial_failure_and_3800_budget(self):
        node = _FakeNode(limit=0, task_id=202, task_id_display="1205-5", source_chat_title="纪录片合集")
        items = [
            FailedItem(
                msg_id=str(i),
                file_name=f"超长文件名_<tag>&测试_{'啊' * 40}_{i:03d}.mp4",
                error_message="网络连接超时 " + ("详细说明" * 20),
                source_link=f"https://t.me/c/123456/{i}",
            )
            for i in range(1, 101)
        ]
        stats = TaskStats(total=120, success=15, failed=100, skipped=5, done=120, failed_items=items)
        txt = render_task_card(node, TaskPhase.COMPLETED, stats)
        _assert_clean_user_html(self, txt, terminal=True)
        self.assertLessEqual(len(txt), MAX_CARD_CHARS)
        self.assertIn("共 120 · 成功 15 · 失败 100 · 跳过 5", txt)
        self.assertIn("还有 95 条，请在 WebUI 查看", txt)
        self.assertIn('<a href="https://t.me/c/123456/1">原消息</a>', txt)
        self.assertNotIn("6. ", txt)
        self.assertIsNone(build_task_keyboard(node, TaskPhase.COMPLETED))

        # 极端长链接导致 5 条超 3800 预算时自动缩减条数且标签闭合
        huge_items = [
            FailedItem(
                msg_id=str(i),
                file_name=f"f{i}.mp4",
                error_message="err",
                source_link="https://t.me/c/" + ("9" * 900) + f"/{i}",
            )
            for i in range(1, 10)
        ]
        huge_stats = TaskStats(total=10, success=1, failed=9, done=10, failed_items=huge_items)
        huge_txt = render_task_card(node, TaskPhase.COMPLETED, huge_stats)
        _assert_clean_user_html(self, huge_txt, terminal=True)
        self.assertLessEqual(len(huge_txt), MAX_CARD_CHARS)
        self.assertIn("请在 WebUI 查看", huge_txt)

    def test_batch_empty_forward_and_listen_templates(self):
        # 批量 0 媒体结束
        bnode = _FakeNode(limit=0, task_id=203, task_id_display="1205-6", source_chat_title="空频道")
        empty_txt = render_task_card(bnode, TaskPhase.EMPTY, TaskStats())
        _assert_clean_user_html(self, empty_txt, terminal=True)
        self.assertIn("范围内无符合条件的媒体", empty_txt)

        # 转发完成含失败明细
        fnode = _FakeNode(
            limit=0,
            task_id=204,
            task_id_display="1205-7",
            task_type_name="Forward",
            upload_telegram_chat_id=-100999,
            source_chat_title="频道A",
            dst_chat_title="归档群B",
        )
        fnode.success_forward_task = 8
        fnode.failed_forward_task = 2
        fnode.skip_forward_task = 1
        fnode.forward_failed_items = [
            FailedItem(msg_id="10", file_name="", error_message="CHAT_ADMIN_REQUIRED", source_link="https://t.me/c/1/10"),
            FailedItem(msg_id="11", file_name="", error_message="MESSAGE_ID_INVALID", source_link="https://t.me/c/1/11"),
        ]
        fstats = compute_task_stats(fnode, is_terminal=True)
        self.assertEqual((fstats.total, fstats.success, fstats.failed, fstats.skipped), (11, 8, 2, 1))
        ftxt = render_task_card(fnode, TaskPhase.COMPLETED, fstats)
        _assert_clean_user_html(self, ftxt, terminal=True)
        self.assertIn("频道A → 归档群B", ftxt)
        self.assertIn("共 11 · 成功 8 · 失败 2 · 跳过 1", ftxt)
        self.assertIn("无权访问该频道/群组", ftxt)
        self.assertNotIn("下载", ftxt)

        # 监听转发启动 -> 运行 -> 停止
        lnode = _FakeNode(
            limit=0,
            task_id=205,
            task_id_display="1205-8",
            task_type_name="ListenForward",
            upload_telegram_chat_id=-100999,
            source_chat_title="源频道",
            dst_chat_title="目标群",
        )
        l_start = render_task_card(lnode, TaskPhase.LISTENING, compute_task_stats(lnode))
        _assert_clean_user_html(self, l_start)
        self.assertIn("已开启监听转发", l_start)
        lnode.success_forward_task = 5
        l_stop = render_task_card(lnode, TaskPhase.CANCELLED, compute_task_stats(lnode))
        _assert_clean_user_html(self, l_stop, terminal=True)
        self.assertIn("监听转发已停止", l_stop)
        self.assertIn("累计转发：5", l_stop)

    def test_menus_info_errors_and_throttle_templates(self):
        samples = [
            render_help_menu(),
            render_get_info(
                types.SimpleNamespace(id=-1001, title="测试频道", first_name=None, last_name=None, username=None),
                types.SimpleNamespace(
                    message_id=99,
                    media_type="video",
                    media_file_name="clip.mp4",
                    media_file_size=None,
                    media_width=None,
                    media_height=None,
                    media_duration=None,
                    message_date="2026-12-05 20:00:00",
                    sender_name="",
                ),
            ),
            render_stop_panel([]),
            render_stop_panel([_FakeNode()], confirm_all=False),
            render_stop_panel([_FakeNode()], confirm_all=True),
            render_error_invalid_link(),
            render_error_msg_unavailable(),
            render_error_no_media(),
            render_duplicate_task("1205-1"),
            render_storage_error("<class 'OSError'>: disk full"),
            render_error_download_usage(),
            render_error_range_invalid(10, 5),
            render_error_forward_usage("forward"),
            render_error_forward_usage("forward_to_comments"),
            render_error_forward_usage("listen_forward"),
            render_error_forward_self(),
            render_error_filter_syntax("Syntax error at 'foo'"),
            render_error_chat_resolve("CHANNEL_PRIVATE"),
            render_error_get_info_usage(),
            render_language_usage(),
            render_language_updated(Language.ZH),
            render_ad_usage("add_ad"),
            render_ad_result("added", "广告词"),
            render_throttle_flood(135, "任务 #1205-3"),
            render_throttle_suspected(),
            render_throttle_timeout(60),
            render_throttle_recovered(4.2 * 1024 * 1024),
            render_throttle_recovered(0),
        ]
        for s in samples:
            _assert_clean_user_html(self, s)
        # /forward_to_comments 必须提示自己的命令名
        self.assertIn("/forward_to_comments", render_error_forward_usage("forward_to_comments"))
        self.assertEqual(len(get_bot_commands_spec()), 7)
        # 帮助菜单不含上游外链或版本号
        h = render_help_menu()
        self.assertNotIn("tangyoha", h)
        self.assertNotIn("版本", h)


class TestComputeTaskStats(unittest.TestCase):
    """权威统计口径测试（按 msg_id 集合去重，杜绝总数错位）。"""

    def test_batch_6_success_2_failed_2_skipped_equals_10(self):
        node = _FakeNode(limit=0, task_id=301, task_id_display="1205-10", chat_id=-100777)
        node.total_task = 10
        # 模拟 download_task 删掉了失败和跳过记录，_download_result 只剩 6 条成功记录
        dl_result = {
            "-100777": {
                str(i): {
                    "task_id": 301 if i % 2 == 0 else "1205-10",  # 混用 task_id 与 task_id_display
                    "task_id_display": "1205-10",
                    "down_byte": 1000,
                    "total_size": 1000,
                    "file_name": f"/dl/ok_{i}.mp4",
                    "download_speed": 0,
                }
                for i in range(1, 7)
            }
        }
        failed_list = [
            {
                "chat_id": -100777,
                "msg_id": 7,
                "task_id": "1205-10",
                "file_name": "/dl/bad_7.mp4",
                "error_message": "FILE_REFERENCE_EXPIRED",
                "source_link": "https://t.me/c/777/7",
            },
            {
                "chat_id": -100777,
                "msg_id": 8,
                "task_id": "301",
                "file_name": "/dl/bad_8.mp4",
                "error_message": "TimeoutError",
                "source_link": "https://t.me/c/777/8",
            },
        ]
        node.download_status = {
            **{i: _DummyEnum("SuccessDownload") for i in range(1, 7)},
            7: _DummyEnum("FailedDownload"),
            8: _DummyEnum("FailedDownload"),
            9: _DummyEnum("SkipDownload"),
            10: _DummyEnum("SkipDownload"),
        }

        stats = compute_task_stats(node, dl_result, failed_list, is_terminal=True)
        self.assertEqual(stats.total, 10)
        self.assertEqual(stats.success, 6)
        self.assertEqual(stats.failed, 2)
        self.assertEqual(stats.skipped, 2)
        self.assertEqual(stats.success + stats.failed + stats.skipped, stats.total)

        card = render_task_card(node, TaskPhase.COMPLETED, stats)
        _assert_clean_user_html(self, card, terminal=True)
        self.assertIn("共 10 · 成功 6 · 失败 2 · 跳过 2", card)

    def test_move_task_to_failed_without_counter_gate(self):
        # 即使 node.failed_download_task == 0，只要 failed_downloads 命中就必须计入失败
        # 使用真实 TaskRecord.to_legacy_failed_dict() 产物（含 db_id 而非虚构 internal_task_id）
        from module.storage.base import TaskRecord

        rec = TaskRecord(
            id=302,
            task_id=302,
            display_id="1205-11",
            status="failed",
            chat_id=-100888,
            message_id=55,
            file_name="hung_video.mp4",
            save_path="hung_video.mp4",
            error_message="任务僵死被watchdog取消",
            source_link="https://t.me/c/888/55",
            from_user_id=9001,
        )
        failed_list = [rec.to_legacy_failed_dict()]
        self.assertEqual(failed_list[0].get("db_id"), 302)

        # 1) 节点带 display_id 时命中
        node = _FakeNode(limit=1, task_id=302, task_id_display="1205-11", chat_id=-100888)
        node.failed_download_task = 0
        stats = compute_task_stats(node, {}, failed_list, is_terminal=True)
        self.assertEqual(stats.failed, 1)
        self.assertEqual(len(stats.failed_items), 1)
        self.assertEqual(stats.failed_items[0].file_name, "hung_video.mp4")

        # 2) 节点无 task_id_display 时，必须通过真实键 db_id 命中失败明细（P1-8）
        node_no_disp = _FakeNode(limit=1, task_id=302, task_id_display="", chat_id=-100888)
        node_no_disp.failed_download_task = 0
        stats2 = compute_task_stats(node_no_disp, {}, failed_list, is_terminal=True)
        self.assertEqual(stats2.failed, 1)
        self.assertEqual(len(stats2.failed_items), 1)
        self.assertEqual(stats2.failed_items[0].file_name, "hung_video.mp4")

    def test_filtered_batch_task_stats_non_terminal_and_terminal(self):
        # P1-4: total_task=5, total_download_task=1, download_status=1 成功 + 95 过滤跳过
        node = _FakeNode(limit=0, task_id=303, task_id_display="1205-12", chat_id=-100889)
        node.total_task = 5
        node.total_download_task = 1
        node.success_download_task = 1
        node.skip_download_task = 0
        node.download_status = {
            1: _DummyEnum("SuccessDownload"),
            **{i: _DummyEnum("SkipDownload") for i in range(2, 97)},
        }

        stats_running = compute_task_stats(node, {}, [], is_terminal=False)
        self.assertEqual(stats_running.done, 96)
        self.assertEqual(stats_running.total, 100)
        self.assertEqual(stats_running.progress_pct, 96)
        card_running = render_task_card(node, TaskPhase.RUNNING, stats_running)
        self.assertIn("96/100", card_running)
        self.assertIn("(96%)", card_running)

        # 终态：全部 5 条入队媒体成功 + 95 条过滤跳过 -> total=100=5+0+95
        node.total_download_task = 5
        node.success_download_task = 5
        for mid in (1, 101, 102, 103, 104):
            node.download_status[mid] = _DummyEnum("SuccessDownload")
        stats_done = compute_task_stats(node, {}, [], is_terminal=True)
        self.assertEqual(stats_done.success, 5)
        self.assertEqual(stats_done.failed, 0)
        self.assertEqual(stats_done.skipped, 95)
        self.assertEqual(stats_done.total, 100)
        self.assertEqual(
            stats_done.total,
            stats_done.success + stats_done.failed + stats_done.skipped,
        )

    def test_protected_forward_skip_download_and_upload_card_and_href_escape(self):
        from module.notify import resolve_task_phase

        # P1-9: 受保护转发节点下载阶段跳过计入 skipped，全跳过不误判 EMPTY
        fnode = _FakeNode(
            limit=0,
            task_id=304,
            task_id_display="1205-13",
            task_type_name="Forward",
            upload_telegram_chat_id=-100999,
            dst_chat_title="目标频道",
        )
        fnode.total_task = 5
        fnode.success_forward_task = 3
        fnode.skip_download_task = 2
        fstats = compute_task_stats(fnode, {}, [], is_terminal=True)
        self.assertEqual(fstats.total, 5)
        self.assertEqual(fstats.success, 3)
        self.assertEqual(fstats.skipped, 2)

        fnode_all_skip = _FakeNode(
            limit=0,
            task_id=305,
            task_id_display="1205-14",
            task_type_name="Forward",
            upload_telegram_chat_id=-100999,
            dst_chat_title="目标频道",
        )
        fnode_all_skip.total_task = 3
        fnode_all_skip.success_forward_task = 0
        fnode_all_skip.skip_download_task = 3
        fstats_all_skip = compute_task_stats(fnode_all_skip, {}, [], is_terminal=True)
        phase_all_skip = resolve_task_phase(fnode_all_skip, fstats_all_skip, is_terminal_hint=True)
        self.assertIs(phase_all_skip, TaskPhase.COMPLETED)

        # P2-3: 转发任务上传阶段保留 源 → 目标、已处理计数与上传进度条
        fnode_up = _FakeNode(
            limit=0,
            task_id=306,
            task_id_display="1205-15",
            task_type_name="Forward",
            upload_telegram_chat_id=-100999,
            source_chat_title="源频道A",
            dst_chat_title="目标频道B",
        )
        fnode_up.total_task = 10
        fnode_up.success_forward_task = 4
        fnode_up.upload_stat_dict = {
            99: types.SimpleNamespace(
                file_name="clip.mp4",
                total_size=1000,
                upload_size=500,
                upload_speed=2 * 1024 * 1024,
            )
        }
        up_stats = compute_task_stats(fnode_up, {}, [], is_terminal=False)
        up_phase = resolve_task_phase(fnode_up, up_stats)
        self.assertIs(up_phase, TaskPhase.UPLOADING)
        up_card = render_task_card(fnode_up, up_phase, up_stats)
        _assert_clean_user_html(self, up_card, terminal=False)
        self.assertIn("源频道A → 目标频道B", up_card)
        self.assertIn("已处理：4/10", up_card)
        self.assertIn("上传至 Telegram", up_card)
        self.assertIn("50%", up_card)

        # P2-4: href 含双引号必须被 quote=True 转义且标签平衡
        bad_url = 'https://t.me/c/123/45?q="quoted"&x=1'
        node_q = _FakeNode(limit=1, task_id=307, task_id_display="1205-16")
        stats_q = TaskStats(
            total=1,
            failed=1,
            done=1,
            failed_items=[
                FailedItem(
                    msg_id="45",
                    file_name="a.mp4",
                    error_message="TimeoutError",
                    source_link=bad_url,
                )
            ],
            source_link=bad_url,
        )
        single_fail_card = render_task_card(node_q, TaskPhase.FAILED, stats_q)
        _assert_clean_user_html(self, single_fail_card, terminal=True)
        self.assertIn("&quot;quoted&quot;", single_fail_card)

        batch_node_q = _FakeNode(limit=0, task_id=308, task_id_display="1205-17")
        batch_fail_card = render_task_card(batch_node_q, TaskPhase.FAILED, stats_q)
        _assert_clean_user_html(self, batch_fail_card, terminal=True)
        self.assertIn("&quot;quoted&quot;", batch_fail_card)



def _reset_global_edit_gate():
    """测试隔离：全局编辑闸门是模块级单例，跨用例必须清零预算与罚期。"""
    try:
        from module import notify as _nf
        gate = getattr(_nf, "global_edit_gate", None)
        if gate is not None:
            gate.reset()
    except Exception:
        pass


class TestTaskNotifierAndThrottle(unittest.TestCase):
    """节流、转发/上传进度刷新、FloodWait 补偿、MessageIdInvalid 补发、限速去重测试。"""

    def setUp(self):
        _reset_global_edit_gate()
        set_language(Language.ZH)

    def test_download_progress_20pct_step_threshold_and_no_keepalive(self):
        async def _run():
            now = [1000.0]
            bot = _FakeBotClient()
            gate = GlobalEditGate(max_per_min=10, clock=lambda: now[0])
            notifier = TaskNotifier(edit_gate=gate, clock=lambda: now[0])
            node = _FakeNode(bot=bot, task_id=401, task_id_display="1205-20")
            await notifier.send_initial_card(bot, 9001, node, TaskPhase.QUEUED)
            self.assertEqual(len(bot.sent), 1)
            self.assertEqual(node.next_edit_pct, 20)

            def _dl(pct, speed=2 * 1024 * 1024):
                return {
                    "-100123456": {
                        "42": {
                            "task_id": 401,
                            "task_id_display": "1205-20",
                            "down_byte": pct * 1000,
                            "total_size": 100 * 1000,
                            "file_name": "movie.mp4",
                            "download_speed": speed,
                        }
                    }
                }

            # 阶段跃迁 Queued -> Running 立即刷新，next_edit_pct 保持 20
            ok1 = await notifier.refresh_task_card(node, download_result=_dl(0), failed_downloads=[])
            self.assertTrue(ok1)
            self.assertEqual(len(bot.edited), 1)
            self.assertEqual(node.next_edit_pct, 20)

            # 进度 5% / 12% / 18% 未跨 20% 台阶 -> 无论经过多久（哪怕 600s 速度变化）均不得编辑（无周期保活！）
            now[0] += 2.0
            self.assertFalse(await notifier.refresh_task_card(node, download_result=_dl(5), failed_downloads=[]))
            now[0] += 60.0
            self.assertFalse(await notifier.refresh_task_card(node, download_result=_dl(12), failed_downloads=[]))
            now[0] += 600.0
            self.assertFalse(
                await notifier.refresh_task_card(node, download_result=_dl(18, speed=1024 * 1024), failed_downloads=[])
            )
            self.assertEqual(len(bot.edited), 1)

            # 跨过 20% 台阶（哪怕距上次回调仅 1s，无时间节流阻拦）-> 立即刷新，next_edit_pct 推进至 40
            now[0] += 1.0
            self.assertTrue(await notifier.refresh_task_card(node, download_result=_dl(20), failed_downloads=[]))
            self.assertEqual(len(bot.edited), 2)
            self.assertIn("20%", bot.edited[-1]["text"])
            self.assertEqual(node.next_edit_pct, 40)

            # 25%..39% 不编辑
            now[0] += 300.0
            self.assertFalse(await notifier.refresh_task_card(node, download_result=_dl(39), failed_downloads=[]))
            self.assertEqual(len(bot.edited), 2)

            # 跨过 40% 台阶 -> 刷新，next_edit_pct 推进至 60
            now[0] += 1.0
            self.assertTrue(await notifier.refresh_task_card(node, download_result=_dl(42), failed_downloads=[]))
            self.assertEqual(len(bot.edited), 3)
            self.assertIn("42%", bot.edited[-1]["text"])
            self.assertEqual(node.next_edit_pct, 60)

        asyncio.run(_run())

    def test_forward_and_upload_progress_not_locked_at_zero(self):
        async def _run():
            now = [2000.0]
            bot = _FakeBotClient()
            notifier = TaskNotifier(clock=lambda: now[0])

            # 1) 非受保护转发（_download_result 为空），按已完成计数正常刷新
            fnode = _FakeNode(
                bot=bot,
                limit=0,
                task_id=402,
                task_id_display="1205-21",
                task_type_name="Forward",
                upload_telegram_chat_id=-100999,
                source_chat_title="源群",
                dst_chat_title="目标群",
            )
            await notifier.send_initial_card(bot, 9001, fnode, TaskPhase.SCANNING)
            fnode.success_forward_task = 1
            fnode.total_forward_task = 1
            self.assertTrue(await notifier.refresh_task_card(fnode, download_result={}, failed_downloads=[]))
            self.assertIn("成功 1", bot.edited[-1]["text"])

            now[0] += 6.0
            fnode.success_forward_task = 5
            fnode.total_forward_task = 5
            self.assertTrue(await notifier.refresh_task_card(fnode, download_result={}, failed_downloads=[]))
            self.assertIn("成功 5", bot.edited[-1]["text"])

            # 2) 上传进度（_download_result 为空），按上传百分比 bucket 正常刷新
            unode = _FakeNode(bot=bot, limit=1, task_id=403, task_id_display="1205-22")
            await notifier.send_initial_card(bot, 9001, unode, TaskPhase.QUEUED)
            unode.upload_stat_dict[42] = types.SimpleNamespace(
                file_name="upload.mp4", total_size=1000, upload_size=200, upload_speed=500 * 1024
            )
            self.assertTrue(await notifier.refresh_task_card(unode, download_result={}, failed_downloads=[]))
            self.assertIn("20%", bot.edited[-1]["text"])

            now[0] += 6.0
            unode.upload_stat_dict[42].upload_size = 600
            self.assertTrue(await notifier.refresh_task_card(unode, download_result={}, failed_downloads=[]))
            self.assertIn("60%", bot.edited[-1]["text"])

        asyncio.run(_run())

    def test_terminal_floodwait_retry_message_deleted_fallback_and_monotonic_lock(self):
        async def _run():
            now = [3000.0]
            slept: List[float] = []
            propagated: List[int] = []
            bot = _FakeBotClient()

            async def _fake_sleep(sec: float):
                slept.append(sec)
                now[0] += sec

            notifier = TaskNotifier(
                clock=lambda: now[0],
                sleep_fn=_fake_sleep,
                flood_wait_hook=lambda sec, _r: propagated.append(sec),
            )

            # 1) 终态撞轻度 FloodWait(5s) -> 进入补偿队列最终送达，且不误伤 user client 全局冷却
            node1 = _FakeNode(bot=bot, task_id=410, task_id_display="1205-30")
            await notifier.send_initial_card(bot, 9001, node1, TaskPhase.RUNNING)
            node1.total_task = 1
            node1.total_download_task = 1
            node1.success_download_task = 1
            bot.edit_side_effects.append(_FakeFloodWait(5))

            await notifier.refresh_task_card(node1, force=True, download_result={}, failed_downloads=[])
            self.assertFalse(node1.final_notified)
            self.assertEqual(propagated, [])  # 5s < 30s 不联动全局冷却
            await notifier.flush_pending_finals()
            self.assertTrue(node1.final_notified)
            self.assertEqual(slept, [6.0])
            self.assertIn("下载完成", bot.edited[-1]["text"])
            self.assertIsNone(bot.edited[-1]["reply_markup"])

            # 终态后迟到的进度回调必须被单调锁拦截，绝不倒退
            edits_before = len(bot.edited)
            now[0] += 60.0
            self.assertFalse(
                await notifier.refresh_task_card(node1, force=True, force_phase=TaskPhase.RUNNING, download_result={}, failed_downloads=[])
            )
            self.assertEqual(len(bot.edited), edits_before)

            # 2) 原卡被用户删除（MessageIdInvalid）-> 终态自动 send_message 补发！
            node2 = _FakeNode(bot=bot, task_id=411, task_id_display="1205-31")
            await notifier.send_initial_card(bot, 9001, node2, TaskPhase.RUNNING)
            sent_before = len(bot.sent)
            bot.edit_side_effects.append(_FakeMessageIdInvalid("message deleted"))
            node2.error_summary = "消息不存在或已被删除"
            ok = await notifier.refresh_task_card(
                node2, force=True, force_phase=TaskPhase.FAILED, download_result={}, failed_downloads=[]
            )
            self.assertTrue(ok)
            self.assertTrue(node2.final_notified)
            self.assertEqual(len(bot.sent), sent_before + 1)
            self.assertIn("下载失败", bot.sent[-1]["text"])

        asyncio.run(_run())

    def test_throttle_notifier_dedup_and_15s_recovery_debounce(self):
        async def _run():
            now = [5000.0]
            bot = _FakeBotClient()
            tn = ThrottleNotifier(
                threshold_bps=80 * 1024,
                sustain_sec=120.0,
                clear_sustain_sec=15.0,
                flood_wait_notify_min_sec=30.0,
                clock=lambda: now[0],
            )

            # 未限速时高速样本绝不凭空发恢复
            res = await tn.on_speed_sample(bot, 9001, 5 * 1024 * 1024, True)
            self.assertIsNone(res)
            self.assertEqual(len(bot.sent), 0)

            # V2: <=30s FloodWait 静默等待不发通知；多个并发 >30s FloodWait 全局只发 1 条权威通知
            fw_results = await asyncio.gather(
                tn.notify_flood_wait(bot, 9001, 20),
                tn.notify_flood_wait(bot, 9001, 30),
                tn.notify_flood_wait(bot, 9001, 45),
                tn.notify_flood_wait(bot, 9001, 60),
            )
            self.assertEqual(sum(1 for r in fw_results if r), 1)
            self.assertEqual(len(bot.sent), 1)
            _assert_clean_user_html(self, bot.sent[0]["text"])

            # V2: 单次 Timeout 不通知，连续超时走独立网络异常通道且去重，不覆盖 FloodWait
            self.assertFalse(await tn.notify_timeout(bot, 9001, 60, consecutive=1))
            self.assertEqual(len(bot.sent), 1)
            to_results = await asyncio.gather(
                tn.notify_timeout(bot, 9001, 60, consecutive=3),
                tn.notify_timeout(bot, 9001, 120, consecutive=4),
            )
            self.assertEqual(sum(1 for r in to_results if r), 1)
            self.assertEqual(len(bot.sent), 2)
            self.assertIn("网络/代理连接异常", bot.sent[-1]["text"])
            _assert_clean_user_html(self, bot.sent[-1]["text"])

            # 权威 FloodWait 冷却结束后恢复通知只发 1 次
            now[0] += 70.0
            self.assertTrue(await tn.notify_flood_recovered_if_active(bot, 9001))
            self.assertEqual(len(bot.sent), 3)
            self.assertIn("限速已结束", bot.sent[-1]["text"])
            self.assertFalse(await tn.notify_flood_recovered_if_active(bot, 9001))

            # 静默限速通道 15s 恢复防抖（兼容壳验证）
            now[0] += 100.0
            self.assertIsNone(await tn.on_speed_sample(bot, 9001, 30 * 1024, True))
            now[0] += 125.0
            self.assertEqual(await tn.on_speed_sample(bot, 9001, 30 * 1024, True), "notified")
            self.assertEqual(len(bot.sent), 4)
            # 10s 后抖动掉回低速 -> 重置恢复计时，不发恢复
            now[0] += 5.0
            self.assertIsNone(await tn.on_speed_sample(bot, 9001, 3 * 1024 * 1024, True))
            now[0] += 10.0
            self.assertIsNone(await tn.on_speed_sample(bot, 9001, 30 * 1024, True))
            self.assertEqual(len(bot.sent), 4)

            # 重新高速持续 15s -> 仅发 1 条恢复通知
            now[0] += 1.0
            self.assertIsNone(await tn.on_speed_sample(bot, 9001, 4 * 1024 * 1024, True))
            now[0] += 15.0
            self.assertEqual(await tn.on_speed_sample(bot, 9001, 4 * 1024 * 1024, True), "recovered")
            self.assertEqual(len(bot.sent), 5)
            self.assertIn("限速已恢复", bot.sent[-1]["text"])

            # 再次高速不再重复发恢复
            now[0] += 20.0
            self.assertIsNone(await tn.on_speed_sample(bot, 9001, 4 * 1024 * 1024, True))
            self.assertEqual(len(bot.sent), 5)

        asyncio.run(_run())

    def test_terminal_retry_runner_and_concurrent_refresh_single_delivery(self):
        # P1-3: _runner 正在执行补发时并发调用 refresh_task_card，最终只能发出 1 条终态消息
        async def _run():
            now = [3000.0]
            entered_send = asyncio.Event()
            release_send = asyncio.Event()

            class _SlowSendBot(_FakeBotClient):
                def __init__(self):
                    super().__init__()
                    self.edit_attempts = 0

                async def edit_message_text(self, chat_id, message_id, text, **kwargs):
                    self.edit_attempts += 1
                    raise _FakeFloodWait(2)

                async def send_message(self, chat_id, text, **kwargs):
                    entered_send.set()
                    await release_send.wait()
                    return await super().send_message(chat_id, text, **kwargs)

            bot = _SlowSendBot()

            async def _fast_sleep(_sec):
                await asyncio.sleep(0)

            notifier = TaskNotifier(clock=lambda: now[0], sleep_fn=_fast_sleep)
            node = _FakeNode(bot=bot, task_id=409, task_id_display="1205-29", reply_message_id=999)
            node.success_download_task = 1
            node.total_task = 1
            node.total_download_task = 1

            # 首次终态编辑触发 FloodWait(2)，进入 _runner 补偿队列
            ok = await notifier.refresh_task_card(
                node, force=True, force_phase=TaskPhase.COMPLETED, download_result={}, failed_downloads=[]
            )
            self.assertFalse(ok)
            # 模拟原卡被删 + 冷却结束，_runner 醒来进入 send_message 补发
            node.card_deleted = True
            now[0] += 10.0
            await asyncio.wait_for(entered_send.wait(), timeout=2.0)

            # 在 _runner 挂起于 send_message 期间，并发调用 refresh_task_card
            concurrent_task = asyncio.create_task(
                notifier.refresh_task_card(
                    node, force=True, force_phase=TaskPhase.COMPLETED, download_result={}, failed_downloads=[]
                )
            )
            await asyncio.sleep(0)
            release_send.set()
            concurrent_res = await concurrent_task
            await notifier.flush_pending_finals(timeout=2.0)

            self.assertFalse(concurrent_res)
            self.assertTrue(node.final_notified)
            self.assertEqual(len(bot.sent), 1, "Terminal fallback MUST NOT send duplicate cards")

        asyncio.run(_run())

    def test_flush_pending_finals_bounded_timeout(self):
        # P2-5: flush_pending_finals(timeout=...) 在补偿任务长阻塞时按界限返回并清理
        async def _run():
            started = asyncio.Event()

            async def _hang_sleep(_sec):
                started.set()
                await asyncio.sleep(60)

            bot = _FakeBotClient()
            notifier = TaskNotifier(sleep_fn=_hang_sleep)
            node = _FakeNode(bot=bot, task_id=410, task_id_display="1205-30", reply_message_id=998)
            node.flood_wait_until = time.time() + 100.0
            await notifier.refresh_task_card(
                node, force=True, force_phase=TaskPhase.COMPLETED, download_result={}, failed_downloads=[]
            )
            await asyncio.wait_for(started.wait(), timeout=1.0)
            t0 = time.monotonic()
            await notifier.flush_pending_finals(timeout=0.05)
            elapsed = time.monotonic() - t0
            self.assertLess(elapsed, 1.0)
            self.assertEqual(len(notifier._pending_final_tasks), 0)

        asyncio.run(_run())


class TestBotCallbacksAndCardPersistence(unittest.TestCase):
    """集成测试：回调交互、旧按钮兼容、ListenForward 停止、reply_message_id 重启复用旧卡。"""

    def setUp(self):
        _reset_global_edit_gate()
        # 复用 round6 的轻量化可选依赖桩，确保无 pyrogram 环境也可测试 module.bot
        from scripts.test_round6_regressions import _ensure_optional_runtime_stubs

        _ensure_optional_runtime_stubs()
        set_language(Language.ZH)
        self._tmpdir = tempfile.TemporaryDirectory()
        from module.storage import get_storage, init_storage

        init_storage({"storage": {"backend": "file", "file": {"data_dir": self._tmpdir.name}}})
        self.assertEqual(
            os.path.realpath(str(get_storage().data_dir)),
            os.path.realpath(self._tmpdir.name),
        )

    def tearDown(self):
        from module.storage import shutdown_storage

        shutdown_storage()
        self._tmpdir.cleanup()

    def test_callbacks_pause_resume_cancel_retry_legacy_and_listen_stop(self):
        async def _run():
            import module.bot as bot_mod
            from module.app import TaskNode, TaskType
            from module.download_stat import add_failed_download
            from module.notify import task_notifier

            fake_bot = _FakeBotClient()
            old_bot_client = bot_mod._bot.bot
            old_nodes = dict(bot_mod._bot.task_node)
            old_listen = dict(bot_mod._bot.listen_forward_chat)
            bot_mod._bot.bot = fake_bot
            bot_mod._bot.task_node.clear()
            bot_mod._bot.listen_forward_chat.clear()

            try:
                node = TaskNode(
                    chat_id=-100500,
                    from_user_id=9001,
                    reply_message_id=0,
                    limit=1,
                    bot=fake_bot,
                    task_id=701,
                    task_id_display="1205-71",
                )
                node.source_chat_id = -100500
                node.source_message_id = 77
                node.source_chat_title = "测试群"
                node.current_file_name = "demo.mp4"
                node.is_running = True
                bot_mod._bot.add_task_node(node)
                await task_notifier.send_initial_card(fake_bot, 9001, node, TaskPhase.RUNNING)

                answers: List[str] = []

                def _make_query(cb_data: str, mid: int = 1000):
                    async def _ans(text=""):
                        answers.append(text)

                    return types.SimpleNamespace(
                        data=cb_data,
                        answer=_ans,
                        message=types.SimpleNamespace(
                            id=mid, chat=types.SimpleNamespace(id=9001)
                        ),
                    )

                # 1) 暂停 -> 继续 -> 取消
                await bot_mod.on_query_handler(fake_bot, _make_query("t:pause:701", node.reply_message_id))
                self.assertIn("已暂停", answers[-1])
                self.assertIn("已暂停", fake_bot.edited[-1]["text"])
                self.assertIn("t:resume:701", keyboard_signature(fake_bot.edited[-1]["reply_markup"]))

                await bot_mod.on_query_handler(fake_bot, _make_query("t:resume:701", node.reply_message_id))
                self.assertIn("已继续", answers[-1])
                self.assertIn("下载中", fake_bot.edited[-1]["text"])
                self.assertIn("t:pause:701", keyboard_signature(fake_bot.edited[-1]["reply_markup"]))

                await bot_mod.on_query_handler(fake_bot, _make_query("t:cancel:701", node.reply_message_id))
                self.assertIn("已取消", answers[-1])
                self.assertIn("任务已取消", fake_bot.edited[-1]["text"])
                self.assertIsNone(fake_bot.edited[-1]["reply_markup"])

                # 2) 单文件失败卡点 [重试] -> 使用 build_task_keyboard 真实生成的 callback_data，
                # 且先 remove_task_node 模拟 >3 秒节点清理后再点击重试（P0-3）
                failed_node = TaskNode(
                    chat_id=-100500,
                    from_user_id=9001,
                    reply_message_id=5555,
                    limit=1,
                    bot=fake_bot,
                    task_id=702,
                    task_id_display="1205-72",
                )
                failed_node.source_chat_id = -100500
                failed_node.source_message_id = 88
                bot_mod._bot.add_task_node(failed_node)
                add_failed_download(
                    chat_id=-100500,
                    msg_id=88,
                    task_id="1205-72",
                    file_name="retry_me.mp4",
                    error_message="网络连接超时",
                    source_link="https://t.me/c/500/88",
                    from_user_id="9001",
                    internal_task_id=702,
                )
                fail_markup = build_task_keyboard(failed_node, TaskPhase.FAILED)
                self.assertIsNotNone(fail_markup)
                real_retry_cb = fail_markup.inline_keyboard[0][0].callback_data
                self.assertEqual(real_retry_cb, "t:retry:1205-72")

                # 模拟 >3 秒后 update_reply_message 移除内存节点
                bot_mod._bot.remove_task_node(failed_node.task_id)
                self.assertIsNone(bot_mod._bot.find_task_node("702"))

                sent_before = len(fake_bot.sent)
                await bot_mod.on_query_handler(fake_bot, _make_query(real_retry_cb, mid=5555))
                self.assertIn("重新加入下载队列", answers[-1])
                self.assertEqual(len(fake_bot.sent), sent_before)  # 零新发消息
                self.assertEqual(fake_bot.edited[-1]["message_id"], 5555)
                self.assertIn("重试排队中", fake_bot.edited[-1]["text"])

                # 同时验证旧版按钮（t:retry:<internal_task_id>）在节点移除后依然兼容可重试
                add_failed_download(
                    chat_id=-100500,
                    msg_id=89,
                    task_id="1205-72b",
                    file_name="retry_legacy.mp4",
                    error_message="网络连接超时",
                    source_link="https://t.me/c/500/89",
                    from_user_id="9001",
                    internal_task_id=7020,
                )
                await bot_mod.on_query_handler(fake_bot, _make_query("t:retry:7020", mid=5556))
                self.assertIn("重新加入下载队列", answers[-1])
                self.assertEqual(fake_bot.edited[-1]["message_id"], 5556)

                # 3) ListenForward 可经 /stop 面板彻底停止（清 listen_forward_chat + is_running=False）
                lnode = TaskNode(
                    chat_id=-100600,
                    from_user_id=9001,
                    reply_message_id=0,
                    upload_telegram_chat_id=-100601,
                    bot=fake_bot,
                    task_id=703,
                    task_type=TaskType.ListenForward,
                    task_id_display="1205-73",
                )
                lnode.source_chat_title = "监听源"
                lnode.dst_chat_title = "监听目标"
                lnode.is_running = True
                bot_mod._bot.add_task_node(lnode)
                bot_mod._bot.listen_forward_chat[-100600] = lnode
                await task_notifier.send_initial_card(fake_bot, 9001, lnode, TaskPhase.LISTENING)

                await bot_mod.on_query_handler(fake_bot, _make_query("s:one:703", mid=7777))
                self.assertNotIn(-100600, bot_mod._bot.listen_forward_chat)
                self.assertFalse(lnode.is_running)
                self.assertTrue(lnode.is_stop_transmission)

                # 4) 旧版本回调 stop_download 优雅过期提示并清空键盘
                cleared_before = len(fake_bot.markup_cleared)
                await bot_mod.on_query_handler(fake_bot, _make_query("stop_download", mid=8888))
                self.assertIn("已过期", answers[-1])
                self.assertEqual(len(fake_bot.markup_cleared), cleared_before + 1)
                self.assertIsNone(fake_bot.markup_cleared[-1]["reply_markup"])
            finally:
                bot_mod._bot.bot = old_bot_client
                bot_mod._bot.task_node = old_nodes
                bot_mod._bot.listen_forward_chat = old_listen

        asyncio.run(_run())

    def test_reply_message_id_persistence_reuse_and_legacy_fallback(self):
        async def _run():
            import module.bot as bot_mod
            from module.storage import get_storage
            from module.task_store import save_task

            fake_bot = _FakeBotClient()
            old_bot = bot_mod._bot.bot
            old_client = bot_mod._bot.client
            old_add = bot_mod._bot.add_download_task
            old_app = bot_mod._bot.app
            old_nodes = dict(bot_mod._bot.task_node)

            class _FakeUserClient:
                async def get_messages(self, cid, mid):
                    return types.SimpleNamespace(
                        id=mid,
                        empty=False,
                        chat=types.SimpleNamespace(id=cid, title="恢复测试群"),
                    )

            queued_nodes = []

            async def _fake_add_download_task(msg, node):
                queued_nodes.append(node)
                return True

            bot_mod._bot.bot = fake_bot
            bot_mod._bot.client = _FakeUserClient()
            bot_mod._bot.add_download_task = _fake_add_download_task
            bot_mod._bot.app = types.SimpleNamespace(max_download_task=5)
            bot_mod._bot.task_node.clear()
            bot_mod._bot._in_queue.clear()
            bot_mod._bot._consuming.clear()

            try:
                # 场景 A：新任务持久化了 reply_message_id / reply_chat_id -> 重启后复用旧卡（不发新卡）
                save_task(
                    task_id=801,
                    chat_id=-100900,
                    url="",
                    start_offset_id=0,
                    end_offset_id=0,
                    limit=1,
                    download_filter=None,
                    from_user_id=9001,
                    task_type="direct",
                    extra_data={
                        "message_id": 101,
                        "task_id_display": "1205-81",
                        "reply_message_id": 6666,
                        "reply_chat_id": 9001,
                        "source_chat_title": "恢复测试群",
                    },
                )
                await bot_mod._consume_one_pending()
                self.assertEqual(len(fake_bot.sent), 0, "Restart recovery MUST reuse saved card, not send a new one")
                self.assertEqual(len(fake_bot.edited), 1)
                self.assertEqual(fake_bot.edited[0]["message_id"], 6666)
                self.assertEqual(queued_nodes[-1].reply_message_id, 6666)

                # 场景 B：旧任务缺少 reply_message_id -> 降级发新卡并回写存储 extra_data
                save_task(
                    task_id=802,
                    chat_id=-100900,
                    url="",
                    start_offset_id=0,
                    end_offset_id=0,
                    limit=1,
                    download_filter=None,
                    from_user_id=9001,
                    task_type="direct",
                    extra_data={
                        "message_id": 102,
                        "task_id_display": "1205-82",
                    },
                )
                await bot_mod._consume_one_pending()
                self.assertEqual(len(fake_bot.sent), 1)
                new_mid = fake_bot.sent[0]["id"]
                self.assertEqual(queued_nodes[-1].reply_message_id, new_mid)
                # 校验已回写到存储 extra_data
                persisted = get_storage().find_task("802")
                self.assertIsNotNone(persisted)
                self.assertEqual(persisted.extra_data.get("reply_message_id"), new_mid)
                self.assertEqual(persisted.extra_data.get("reply_chat_id"), 9001)
            finally:
                bot_mod._bot.bot = old_bot
                bot_mod._bot.client = old_client
                bot_mod._bot.add_download_task = old_add
                bot_mod._bot.app = old_app
                bot_mod._bot.task_node = old_nodes
                bot_mod._bot._in_queue.clear()
                bot_mod._bot._consuming.clear()

        asyncio.run(_run())

    def test_deploy_whitelist_includes_notify(self):
        from scripts.deploy_whitelist import (
            REQUIRED_CRITICAL_FILES,
            WHITELIST_MODULE_FILES,
            collect_whitelist_files,
        )

        self.assertIn("module/notify.py", WHITELIST_MODULE_FILES)
        self.assertIn("module/notify.py", REQUIRED_CRITICAL_FILES)
        resolved = {p.as_posix() for p in collect_whitelist_files(_REPO_ROOT)}
        self.assertIn("module/notify.py", resolved)

    def test_p0_update_upload_stat_and_protected_skip_forward(self):
        # P0-1 + P1-9: 直接调用真实 pyrogram_extension.update_upload_stat 与 upload_telegram_chat
        async def _run():
            import module.pyrogram_extension as pe
            from module.app import DownloadStatus, TaskNode, TaskType

            fake_bot = _FakeBotClient()
            node = TaskNode(
                chat_id=-100700,
                from_user_id=9001,
                reply_message_id=100,
                limit=0,
                upload_telegram_chat_id=-100701,
                bot=fake_bot,
                task_id=901,
                task_type=TaskType.Forward,
                task_id_display="1205-91",
            )
            fake_client = types.SimpleNamespace(stop_transmission=lambda: None)
            progress_calls = []
            orig_on_progress = pe.task_notifier.on_progress
            orig_time = pe.time.time
            clock = [5000.0]

            async def _spy_on_progress(n, **kwargs):
                progress_calls.append(n.task_id)
                return True

            pe.task_notifier.on_progress = _spy_on_progress
            pe.time.time = lambda: clock[0]
            try:
                # 首次回调：必须初始化 node.upload_stat_dict[msg_id]，且仅调用 1 次 on_progress
                await pe.update_upload_stat(200, 1000, 42, "clip.mp4", 4999.0, node, fake_client)
                self.assertIn(42, node.upload_stat_dict)
                self.assertEqual(node.upload_stat_dict[42].upload_size, 200)
                self.assertEqual(len(progress_calls), 1)

                # 1.5s 后第二次回调：必须递增更新 upload_size，且仍然仅调用 1 次 on_progress
                clock[0] += 1.5
                await pe.update_upload_stat(600, 1000, 42, "clip.mp4", 4999.0, node, fake_client)
                self.assertEqual(node.upload_stat_dict[42].upload_size, 600)
                self.assertGreater(node.upload_stat_dict[42].upload_speed, 0)
                self.assertEqual(len(progress_calls), 2)

                # node.bot=None 时第二次回调不得覆盖重置 UploadProgressStat
                node_nobot = TaskNode(chat_id=-100700, task_id=902, bot=None)
                await pe.update_upload_stat(100, 1000, 43, "a.mp4", 4999.0, node_nobot, fake_client)
                first_stat_obj = node_nobot.upload_stat_dict[43]
                clock[0] += 2.0
                await pe.update_upload_stat(500, 1000, 43, "a.mp4", 4999.0, node_nobot, fake_client)
                self.assertIs(node_nobot.upload_stat_dict[43], first_stat_obj)
                self.assertEqual(node_nobot.upload_stat_dict[43].upload_size, 500)

                # P1-9: 受保护转发下载阶段 SkipDownload 必须计入 skip_forward_task
                msg_skip = types.SimpleNamespace(id=55, media=True, media_group_id=None)
                await pe.upload_telegram_chat(
                    fake_client, fake_client, None, node, msg_skip, DownloadStatus.SkipDownload
                )
                self.assertEqual(node.skip_forward_task, 1)
                self.assertEqual(node.total_forward_task, 1)
            finally:
                pe.task_notifier.on_progress = orig_on_progress
                pe.time.time = orig_time

        asyncio.run(_run())

    def test_p0_pg_update_extra_data_and_file_null_extra_data(self):
        # P0-2: 验证 PostgresStorageBackend.update_extra_data 无 NameError 且具备 jsonb_typeof 防 null 守卫
        import json as _json
        from module.storage.file_backend import FileStorageBackend
        from module.storage.pg_backend import PostgresStorageBackend

        executed = []

        class _FakeCursor:
            def __init__(self, rows):
                self._rows = list(rows)

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def execute(self, sql, params=None):
                executed.append((sql, params))

            def fetchall(self):
                return self._rows.pop(0) if self._rows else []

        class _FakeConn:
            def __init__(self, rows):
                self._rows = rows
                self.committed = False

            def cursor(self):
                return _FakeCursor(self._rows)

            def commit(self):
                self.committed = True

        pg = object.__new__(PostgresStorageBackend)
        fake_conn = _FakeConn([[{"id": 501}]])
        pg._exec_with_retry = lambda op, retry_once=True: op(fake_conn)
        pg.update_extra_data(501, {"reply_message_id": 123, "reply_chat_id": 456})

        self.assertTrue(fake_conn.committed)
        self.assertEqual(len(executed), 2)
        # 1) _resolve_matching_ids 必须限定活跃状态
        self.assertIn("status = ANY", executed[0][0])
        self.assertEqual(
            set(executed[0][1][-1]),
            {"pending", "fetching", "downloading", "interrupted"},
        )
        # 2) UPDATE 必须带 jsonb_typeof(extra_data) = 'object' 防 JSON null，带活跃状态并发守卫，且正确序列化 JSON
        self.assertIn("jsonb_typeof(extra_data) = 'object'", executed[1][0])
        self.assertIn("status IN ('pending', 'fetching', 'downloading', 'interrupted')", executed[1][0])
        self.assertEqual(_json.loads(executed[1][1][0]), {"reply_message_id": 123, "reply_chat_id": 456})
        self.assertEqual(executed[1][1][1], [501])

        # P1-8: FileStorageBackend.update_extra_data 对旧 bot_tasks.json 中 "extra_data": null 安全
        with tempfile.TemporaryDirectory() as td:
            bot_tasks_path = Path(td) / "bot_tasks.json"
            bot_tasks_path.write_text(
                _json.dumps(
                    [
                        {
                            "task_id": 601,
                            "chat_id": -1001,
                            "url": "",
                            "status": "running",
                            "download_state": "pending",
                            "extra_data": None,
                        }
                    ]
                ),
                encoding="utf-8",
            )
            fb = FileStorageBackend(data_dir=td)
            fb.initialize()
            try:
                fb.update_extra_data(601, {"reply_message_id": 888, "reply_chat_id": 9001})
                rec = fb.find_task("601", allowed_statuses=("pending",))
                self.assertIsNotNone(rec)
                self.assertEqual(rec.extra_data.get("reply_message_id"), 888)
                self.assertEqual(rec.extra_data.get("reply_chat_id"), 9001)
            finally:
                fb.close()

    def test_p1_zombie_branch_and_consume_empty_msg_no_unbound_local(self):
        # P1-1: 全新进入 update_reply_message 僵尸分支与 _consume_one_pending queued_ok=False + msg.empty=True
        async def _run():
            import module.bot as bot_mod
            from module.app import TaskNode
            from module.storage import get_storage
            from module.task_store import save_task

            fake_bot = _FakeBotClient()
            old_bot = bot_mod._bot.bot
            old_client = bot_mod._bot.client
            old_add = bot_mod._bot.add_download_task
            old_app = bot_mod._bot.app
            old_nodes = dict(bot_mod._bot.task_node)
            old_running = bot_mod._bot.is_running

            try:
                # 1) update_reply_message 直接进入僵尸分支（此前未触发 completed/stopped 分支）
                bot_mod._bot.bot = fake_bot
                bot_mod._bot.app = types.SimpleNamespace(max_download_task=5, loop=asyncio.get_running_loop())
                bot_mod._bot.task_node.clear()
                bot_mod._bot._in_queue.clear()
                bot_mod._bot._consuming.clear()
                bot_mod._bot.is_running = True

                save_task(
                    task_id=850,
                    chat_id=-100950,
                    url="",
                    start_offset_id=0,
                    end_offset_id=0,
                    limit=1,
                    download_filter=None,
                    from_user_id=9001,
                    task_type="direct",
                    extra_data={"message_id": 50, "task_id_display": "1205-850"},
                )
                znode = TaskNode(
                    chat_id=-100950,
                    from_user_id=9001,
                    reply_message_id=7100,
                    limit=1,
                    bot=fake_bot,
                    task_id=850,
                    task_id_display="1205-850",
                )
                znode.reply_chat_id = 9001
                znode.is_running = True
                znode.total_task = 1
                znode.total_download_task = 0
                # 先模拟初始卡片已发过且文本一致，再把时间戳回拨 > 1h，确保直接落入僵尸清理分支
                await bot_mod.task_notifier.send_initial_card(fake_bot, 9001, znode, TaskPhase.QUEUED)
                znode.last_card_edit_time = time.time() - 4000
                znode.last_reply_time = time.time() - 4000
                bot_mod._bot.add_task_node(znode)

                orig_sleep = bot_mod.asyncio.sleep

                async def _stop_after_one_iter(_sec):
                    bot_mod._bot.is_running = False

                bot_mod.asyncio.sleep = _stop_after_one_iter
                try:
                    await bot_mod._bot.update_reply_message()
                finally:
                    bot_mod.asyncio.sleep = orig_sleep

                self.assertNotIn(850, bot_mod._bot.task_node)
                self.assertTrue(znode.final_notified)
                self.assertTrue(any("长时间无进展" in e["text"] for e in fake_bot.edited))

                # 2) _consume_one_pending 进入 queued_ok=False 且 msg.empty=True 分支 -> 不得抛 UnboundLocalError
                class _MsgBecomesEmptyClient:
                    async def get_messages(self, cid, mid):
                        return types.SimpleNamespace(
                            id=mid,
                            empty=False,
                            chat=types.SimpleNamespace(id=cid, title="空消息测试群"),
                        )

                async def _fake_add_fail_empty(msg, node):
                    msg.empty = True
                    return False

                bot_mod._bot.client = _MsgBecomesEmptyClient()
                bot_mod._bot.add_download_task = _fake_add_fail_empty
                save_task(
                    task_id=851,
                    chat_id=-100951,
                    url="https://t.me/c/951/51",
                    start_offset_id=0,
                    end_offset_id=0,
                    limit=1,
                    download_filter=None,
                    from_user_id=9001,
                    task_type="direct",
                    extra_data={
                        "message_id": 51,
                        "task_id_display": "1205-851",
                        "reply_message_id": 7101,
                        "reply_chat_id": 9001,
                    },
                )
                await bot_mod._consume_one_pending()
                failed_rows, f_total = get_storage().list_failed()
                self.assertGreaterEqual(f_total, 1)
                self.assertTrue(
                    any(r.display_id == "1205-851" and r.message_id == 51 for r in failed_rows),
                    "add_failed_download must record failed entry without UnboundLocalError",
                )
            finally:
                bot_mod._bot.bot = old_bot
                bot_mod._bot.client = old_client
                bot_mod._bot.add_download_task = old_add
                bot_mod._bot.app = old_app
                bot_mod._bot.task_node = old_nodes
                bot_mod._bot.is_running = old_running
                bot_mod._bot._in_queue.clear()
                bot_mod._bot._consuming.clear()

        asyncio.run(_run())

    def test_p1_download_from_link_filter_requires_text(self):
        # P1-2: download_from_link 必须包含 pyrogram.filters.text，download_forward_media 保留 ~web_page
        import module.bot as bot_mod

        class _Expr:
            def __init__(self, label):
                self.label = label

            def __and__(self, other):
                return _Expr(f"({self.label} & {other.label})")

            def __invert__(self):
                return _Expr(f"(~{self.label})")

        fake_filters = types.SimpleNamespace(
            command=lambda cmds: _Expr(f"command({cmds})"),
            user=lambda uids: _Expr("user"),
            text=_Expr("text"),
            regex=lambda pat: _Expr(f"regex({pat})"),
            media=_Expr("media"),
            web_page=_Expr("web_page"),
        )
        registered = []

        class _RecBot:
            def add_handler(self, handler):
                registered.append(handler)

        orig_filters = bot_mod.pyrogram.filters
        orig_mh = bot_mod.MessageHandler
        orig_cqh = bot_mod.CallbackQueryHandler
        old_bot = bot_mod._bot.bot
        old_allowed = bot_mod._bot.allowed_user_ids
        try:
            bot_mod.pyrogram.filters = fake_filters
            bot_mod.MessageHandler = lambda cb, filters=None: ("msg", cb, filters)
            bot_mod.CallbackQueryHandler = lambda cb, filters=None: ("cb", cb, filters)
            bot_mod._bot.bot = _RecBot()
            bot_mod._bot.allowed_user_ids = [9001]
            bot_mod._bot._register_bot_handlers()

            link_handlers = [h for h in registered if h[1] is bot_mod.download_from_link]
            media_handlers = [h for h in registered if h[1] is bot_mod.download_forward_media]
            self.assertEqual(len(link_handlers), 1)
            self.assertEqual(len(media_handlers), 1)
            self.assertIn("text", link_handlers[0][2].label)
            self.assertIn("regex", link_handlers[0][2].label)
            self.assertIn("media", media_handlers[0][2].label)
            self.assertIn("~web_page", media_handlers[0][2].label)
        finally:
            bot_mod.pyrogram.filters = orig_filters
            bot_mod.MessageHandler = orig_mh
            bot_mod.CallbackQueryHandler = orig_cqh
            bot_mod._bot.bot = old_bot
            bot_mod._bot.allowed_user_ids = old_allowed

    def test_p1_webui_sync_pending_cancel_throttle_and_listen_replace(self):
        # P1-5, P1-6, P1-7, P2-2, P2-5 综合契约测试
        async def _run():
            import module.bot as bot_mod
            import module.download_stat as ds
            from module.app import TaskNode, TaskType
            from module.notify import task_notifier, throttle_notifier
            from module.storage import get_storage
            from module.storage.base import TaskRecord
            from module.task_store import save_task

            fake_bot = _FakeBotClient()
            old_bot = bot_mod._bot.bot
            old_nodes = dict(bot_mod._bot.task_node)
            old_listen = dict(bot_mod._bot.listen_forward_chat)
            bot_mod._bot.bot = fake_bot
            bot_mod._bot.task_node.clear()
            bot_mod._bot.listen_forward_chat.clear()

            try:
                # 1) P1-5: delete 历史 completed/failed 不得篡改旧卡
                comp_rec = TaskRecord(
                    id=860,
                    task_id=860,
                    display_id="1205-860",
                    status="completed",
                    chat_id=-100860,
                    message_id=10,
                    from_user_id=9001,
                    extra_data={"reply_message_id": 6100, "reply_chat_id": 9001},
                )
                fail_rec = TaskRecord(
                    id=861,
                    task_id=861,
                    display_id="1205-861",
                    status="failed",
                    chat_id=-100860,
                    message_id=11,
                    from_user_id=9001,
                    extra_data={"reply_message_id": 6101, "reply_chat_id": 9001},
                )
                await bot_mod.sync_task_card_for_webui("delete", "1205-860", fallback_rec=comp_rec)
                await bot_mod.sync_task_card_for_webui("delete", "1205-861", fallback_rec=fail_rec)
                self.assertEqual(len(fake_bot.edited), 0, "Deleting completed/failed MUST NOT edit old cards")

                # 2) P1-5: resume pending 任务显示 排队中 而非 下载中；downloading 任务显示 下载中
                pend_rec = TaskRecord(
                    id=862,
                    task_id=862,
                    display_id="1205-862",
                    status="pending",
                    chat_id=-100860,
                    message_id=12,
                    from_user_id=9001,
                    file_name="queued.mp4",
                    extra_data={"reply_message_id": 6102, "reply_chat_id": 9001},
                )
                await bot_mod.sync_task_card_for_webui("resume", "1205-862", fallback_rec=pend_rec)
                self.assertEqual(len(fake_bot.edited), 1)
                self.assertIn("排队中", fake_bot.edited[-1]["text"])
                self.assertNotIn("下载中", fake_bot.edited[-1]["text"])

                dl_rec = TaskRecord(
                    id=863,
                    task_id=863,
                    display_id="1205-863",
                    status="downloading",
                    chat_id=-100860,
                    message_id=13,
                    from_user_id=9001,
                    file_name="active.mp4",
                    extra_data={"reply_message_id": 6103, "reply_chat_id": 9001},
                )
                await bot_mod.sync_task_card_for_webui("resume", "1205-863", fallback_rec=dl_rec)
                self.assertIn("下载中", fake_bot.edited[-1]["text"])

                # 3) P1-6: pending 卡片 [取消] 在内存无节点时回查存储，删除任务并刷新终态
                save_task(
                    task_id=864,
                    chat_id=-100864,
                    url="",
                    start_offset_id=0,
                    end_offset_id=0,
                    limit=1,
                    download_filter=None,
                    from_user_id=9001,
                    task_type="direct",
                    extra_data={
                        "message_id": 64,
                        "task_id_display": "1205-864",
                        "reply_message_id": 6104,
                        "reply_chat_id": 9001,
                    },
                )
                self.assertIsNone(bot_mod._bot.find_task_node("864"))
                answers = []

                def _mk_q(cb_data, mid=6104):
                    async def _ans(text=""):
                        answers.append(text)

                    return types.SimpleNamespace(
                        data=cb_data,
                        answer=_ans,
                        message=types.SimpleNamespace(id=mid, chat=types.SimpleNamespace(id=9001)),
                    )

                await bot_mod.on_query_handler(fake_bot, _mk_q("t:cancel:864", mid=6104))
                self.assertIn("已取消", answers[-1])
                self.assertIsNone(get_storage().find_task("864", allowed_statuses=("pending", "fetching", "interrupted")))
                self.assertEqual(fake_bot.edited[-1]["message_id"], 6104)
                self.assertIn("任务已取消", fake_bot.edited[-1]["text"])
                self.assertIsNone(fake_bot.edited[-1]["reply_markup"])

                # 4) P1-7 (V2): 暂停/恢复不清空全局 THROTTLED 状态，但恢复后重走 20s 预热不立即误报
                from module.throttle import global_throttle_state
                global_throttle_state.reset(now=8000.0, skip_startup_grace=True)
                try:
                    global_throttle_state.register_active_task(
                        "-100865_1",
                        task_id="8651",
                        total_size=50 * 1024 * 1024,
                        now=8000.0,
                        explicit_offset=True,
                    )
                    global_throttle_state.evaluate(8025.0)
                    self.assertEqual(global_throttle_state.last_eval_active_tasks, 1)

                    ds.pause_task("-100865_1")
                    self.assertTrue(global_throttle_state._active_tasks["-100865_1"].paused)
                    global_throttle_state.evaluate(8030.0)
                    self.assertEqual(global_throttle_state.last_eval_active_tasks, 0)

                    ds.resume_task("-100865_1")
                    meta = global_throttle_state._active_tasks["-100865_1"]
                    self.assertFalse(meta.paused)
                    self.assertGreater(meta.resumed_at, 0.0)
                    # 刚恢复处于 20s 预热期内，不得立即进入限速
                    dec = global_throttle_state.evaluate(meta.resumed_at + 5.0)
                    self.assertFalse(dec.throttled)
                    self.assertEqual(dec.active_tasks, 0)
                finally:
                    global_throttle_state.reset()

                # 5) P2-2: 同频道重复 /listen_forward 刷新旧卡为"监听转发已停止"并清按钮
                old_lnode = TaskNode(
                    chat_id=-100870,
                    from_user_id=9001,
                    reply_message_id=6200,
                    upload_telegram_chat_id=-100871,
                    bot=fake_bot,
                    task_id=870,
                    task_type=TaskType.ListenForward,
                    task_id_display="1205-870",
                )
                old_lnode.reply_chat_id = 9001
                old_lnode.source_chat_title = "监听源"
                old_lnode.dst_chat_title = "监听目标"
                old_lnode.is_running = True
                bot_mod._bot.add_task_node(old_lnode)
                bot_mod._bot.listen_forward_chat[-100870] = old_lnode

                new_lnode = TaskNode(
                    chat_id=-100870,
                    from_user_id=9001,
                    reply_message_id=6201,
                    upload_telegram_chat_id=-100872,
                    bot=fake_bot,
                    task_id=871,
                    task_type=TaskType.ListenForward,
                    task_id_display="1205-871",
                )
                orig_get_fwd = bot_mod.get_forward_task_node
                orig_reg = bot_mod._bot._register_listen_handler

                async def _fake_get_fwd(*args, **kwargs):
                    return new_lnode

                bot_mod.get_forward_task_node = _fake_get_fwd
                bot_mod._bot._register_listen_handler = lambda: None
                try:
                    msg_cmd = types.SimpleNamespace(
                        text="/listen_forward https://t.me/c/870 https://t.me/c/872",
                        from_user=types.SimpleNamespace(id=9001),
                    )
                    await bot_mod.set_listen_forward_msg(fake_bot, msg_cmd)
                finally:
                    bot_mod.get_forward_task_node = orig_get_fwd
                    bot_mod._bot._register_listen_handler = orig_reg

                self.assertIs(bot_mod._bot.listen_forward_chat[-100870], new_lnode)
                self.assertNotIn(870, bot_mod._bot.task_node)
                self.assertEqual(fake_bot.edited[-1]["message_id"], 6200)
                self.assertIn("监听转发已停止", fake_bot.edited[-1]["text"])
                self.assertIsNone(fake_bot.edited[-1]["reply_markup"])

                # 6) P2-5: Language.EN 回调 toast 与 skip_reason 无中文残留
                set_language(Language.EN)
                en_node = TaskNode(
                    chat_id=-100880,
                    from_user_id=9001,
                    reply_message_id=6300,
                    limit=1,
                    bot=fake_bot,
                    task_id=880,
                    task_id_display="1205-880",
                )
                en_node.reply_chat_id = 9001
                en_node.is_running = True
                bot_mod._bot.add_task_node(en_node)

                await bot_mod.on_query_handler(fake_bot, _mk_q("t:pause:880", mid=6300))
                self.assertEqual(answers[-1], "Paused")
                self.assertFalse(any("\u4e00" <= ch <= "\u9fff" for ch in answers[-1]))

                await bot_mod.on_query_handler(fake_bot, _mk_q("t:resume:880", mid=6300))
                self.assertEqual(answers[-1], "Resumed")

                await bot_mod.on_query_handler(fake_bot, _mk_q("t:cancel:880", mid=6300))
                self.assertEqual(answers[-1], "Cancelled")

                for key in ("file_exists", "format_excluded", "no_media", "文件已存在", "格式不在下载范围", "消息无媒体"):
                    en_reason = format_skip_reason(key, lang=Language.EN)
                    self.assertFalse(
                        any("\u4e00" <= ch <= "\u9fff" for ch in en_reason),
                        f"EN skip reason still has Chinese: {en_reason}",
                    )
                en_skip_node = _FakeNode(
                    limit=1, task_id=881, task_id_display="1205-881", source_chat_title="Test Group"
                )
                en_skip_node.skip_reason = "format_excluded"
                en_skip_card = render_task_card(
                    en_skip_node, TaskPhase.SKIPPED, TaskStats(total=1, skipped=1, done=1), lang=Language.EN
                )
                self.assertFalse(any("\u4e00" <= ch <= "\u9fff" for ch in en_skip_card))
                self.assertIn("Media type not in download list", en_skip_card)
            finally:
                set_language(Language.ZH)
                bot_mod._bot.bot = old_bot
                bot_mod._bot.task_node = old_nodes
                bot_mod._bot.listen_forward_chat = old_listen

        asyncio.run(_run())

    def test_fix3_p1_stop_one_terminal_guard_and_cancel_records_manual_stop(self):
        # Fix3 P1: s:one 终态守卫不删刚完成的 completed 历史；下载中单文件点 t:cancel 记录“手动终止”
        async def _run():
            import module.bot as bot_mod
            import module.download_stat as ds
            from module.app import TaskNode
            from module.storage import get_storage
            from module.task_store import save_task

            fake_bot = _FakeBotClient()
            old_bot = bot_mod._bot.bot
            old_nodes = dict(bot_mod._bot.task_node)
            bot_mod._bot.bot = fake_bot
            bot_mod._bot.task_node.clear()
            answers: List[str] = []

            def _mk_q(cb_data: str, mid: int):
                async def _ans(text=""):
                    answers.append(text)

                return types.SimpleNamespace(
                    data=cb_data,
                    answer=_ans,
                    message=types.SimpleNamespace(
                        id=mid, chat=types.SimpleNamespace(id=9001)
                    ),
                )

            try:
                st = get_storage()
                # 1) 已完成节点仍在内存（3 秒窗口），点击 s:one 不得删除 completed 历史
                st.mark_completed(
                    9501,
                    chat_id=-100950,
                    msg_id=101,
                    display_id="1206-9501",
                    file_name="/dl/finished.mp4",
                    save_path="/dl/finished.mp4",
                    total_size=2048,
                )
                with ds._sync_lock:
                    ds._download_result.setdefault("-100950", {})["101"] = {
                        "task_id": 9501,
                        "task_id_display": "1206-9501",
                        "file_name": "/dl/finished.mp4",
                        "total_size": 2048,
                        "down_byte": 2048,
                        "download_speed": 0,
                    }
                done_node = TaskNode(
                    chat_id=-100950,
                    from_user_id=9001,
                    reply_message_id=7501,
                    limit=1,
                    bot=fake_bot,
                    task_id=9501,
                    task_id_display="1206-9501",
                )
                done_node.reply_chat_id = 9001
                done_node.source_chat_id = -100950
                done_node.source_message_id = 101
                done_node.is_running = True
                done_node.total_task = 1
                done_node.total_download_task = 1
                done_node.success_download_task = 1
                done_node.final_notified = True
                bot_mod._bot.add_task_node(done_node)

                await bot_mod.on_query_handler(fake_bot, _mk_q("s:one:9501", mid=7599))
                self.assertIn("已结束", answers[-1])
                comp_rows, comp_total = st.list_completed()
                self.assertTrue(
                    any(r.chat_id == -100950 and r.message_id == 101 for r in comp_rows),
                    "Clicking s:one on completed node MUST NOT delete completed history",
                )
                self.assertGreaterEqual(comp_total, 1)
                self.assertFalse(await bot_mod._cancel_or_stop_node_and_refresh(done_node))

                # 2) 下载中单文件点击 t:cancel -> 记录“手动终止”到失败列表
                save_task(
                    task_id=9502,
                    chat_id=-100950,
                    url="",
                    start_offset_id=0,
                    end_offset_id=0,
                    limit=1,
                    download_filter=None,
                    from_user_id=9001,
                    task_type="direct",
                    extra_data={
                        "message_id": 102,
                        "task_id_display": "1206-9502",
                        "reply_message_id": 7502,
                        "reply_chat_id": 9001,
                    },
                )
                with ds._sync_lock:
                    ds._download_result.setdefault("-100950", {})["102"] = {
                        "task_id": 9502,
                        "task_id_display": "1206-9502",
                        "file_name": "/dl/in_progress.mp4",
                        "total_size": 10000,
                        "down_byte": 3500,
                        "download_speed": 1024,
                        "source_chat_id": -100950,
                        "source_message_id": 102,
                    }
                active_node = TaskNode(
                    chat_id=-100950,
                    from_user_id=9001,
                    reply_message_id=7502,
                    limit=1,
                    bot=fake_bot,
                    task_id=9502,
                    task_id_display="1206-9502",
                )
                active_node.reply_chat_id = 9001
                active_node.source_chat_id = -100950
                active_node.source_message_id = 102
                active_node.is_running = True
                active_node.total_task = 1
                active_node.total_download_task = 0
                bot_mod._bot.add_task_node(active_node)

                await bot_mod.on_query_handler(fake_bot, _mk_q("t:cancel:9502", mid=7502))
                failed_rows, _ = st.list_failed()
                self.assertTrue(
                    any(
                        r.chat_id == -100950
                        and r.message_id == 102
                        and r.error_message == "手动终止"
                        for r in failed_rows
                    ),
                    "Cancelling downloading single-file task MUST record '手动终止' in failed list",
                )
            finally:
                with ds._sync_lock:
                    ds._download_result.pop("-100950", None)
                bot_mod._bot.bot = old_bot
                bot_mod._bot.task_node = old_nodes

        asyncio.run(_run())

    def test_fix3_p1_restarted_pending_pause_resume_and_queued_resume(self):
        # Fix3 P1: 重启后 pending 卡片（不在内存）暂停/继续不误报结束，且恢复为排队中（带 [⏹ 取消]）
        async def _run():
            import module.bot as bot_mod
            import module.download_stat as ds
            from module.app import TaskNode
            from module.notify import task_notifier
            from module.task_store import save_task

            fake_bot = _FakeBotClient()
            old_bot = bot_mod._bot.bot
            old_nodes = dict(bot_mod._bot.task_node)
            bot_mod._bot.bot = fake_bot
            bot_mod._bot.task_node.clear()
            answers: List[str] = []

            def _mk_q(cb_data: str, mid: int):
                async def _ans(text=""):
                    answers.append(text)

                return types.SimpleNamespace(
                    data=cb_data,
                    answer=_ans,
                    message=types.SimpleNamespace(
                        id=mid, chat=types.SimpleNamespace(id=9001)
                    ),
                )

            try:
                save_task(
                    task_id=9601,
                    chat_id=-100960,
                    url="",
                    start_offset_id=0,
                    end_offset_id=0,
                    limit=1,
                    download_filter=None,
                    from_user_id=9001,
                    task_type="direct",
                    extra_data={
                        "message_id": 61,
                        "task_id_display": "1206-9601",
                        "filename": "wait_me.mp4",
                        "reply_message_id": 7601,
                        "reply_chat_id": 9001,
                    },
                )
                # 不入内存 task_node，模拟容器重启后 WebUI 暂停
                ds.pause_task("9601")
                await bot_mod.sync_task_card_for_webui("pause", 9601)
                self.assertIn("已暂停", fake_bot.edited[-1]["text"])
                self.assertIn("t:resume:9601", keyboard_signature(fake_bot.edited[-1]["reply_markup"]))
                self.assertTrue(ds.is_task_paused("9601"))

                # Telegram 卡片点击 [▶ 继续]
                await bot_mod.on_query_handler(fake_bot, _mk_q("t:resume:9601", mid=7601))
                self.assertIn("已继续", answers[-1])
                self.assertNotIn("已结束", answers[-1])
                self.assertFalse(ds.is_task_paused("9601"))
                self.assertIn("排队中", fake_bot.edited[-1]["text"])
                self.assertNotIn("下载中", fake_bot.edited[-1]["text"])
                self.assertIn("t:cancel:9601", keyboard_signature(fake_bot.edited[-1]["reply_markup"]))

                # 内存排队中节点（尚未下载）暂停再继续 -> 恢复排队中而非下载中
                qnode = TaskNode(
                    chat_id=-100960,
                    from_user_id=9001,
                    reply_message_id=0,
                    limit=1,
                    bot=fake_bot,
                    task_id=9602,
                    task_id_display="1206-9602",
                )
                qnode.source_chat_id = -100960
                qnode.source_message_id = 62
                qnode.current_file_name = "queued_mem.mp4"
                qnode.is_running = True
                bot_mod._bot.add_task_node(qnode)
                await task_notifier.send_initial_card(fake_bot, 9001, qnode, TaskPhase.QUEUED)

                await bot_mod.on_query_handler(fake_bot, _mk_q("t:pause:9602", mid=qnode.reply_message_id))
                self.assertIn("已暂停", fake_bot.edited[-1]["text"])
                await bot_mod.on_query_handler(fake_bot, _mk_q("t:resume:9602", mid=qnode.reply_message_id))
                self.assertIn("排队中", fake_bot.edited[-1]["text"])
                self.assertNotIn("下载中", fake_bot.edited[-1]["text"])
            finally:
                bot_mod._bot.bot = old_bot
                bot_mod._bot.task_node = old_nodes

        asyncio.run(_run())

    def test_fix3_p1_throttle_flood_not_silent_and_send_failure_rollback(self):
        # Fix3 P1: FloodWait 不误置 WebUI 静默限速 notified=True；发送失败必须回滚 active，后续不发幽灵恢复
        async def _run():
            import module.download_stat as ds
            from module.app import TaskNode
            from module.notify import throttle_notifier

            fake_bot = _FakeBotClient()
            now = [12000.0]
            orig_clock = throttle_notifier._clock
            throttle_notifier.reset()
            throttle_notifier._clock = lambda: now[0]

            try:
                # 1) FloodWait 激活后采样进度 -> WebUI throttle_snapshot.notified 必须为 False 且 since == 0
                ok = await throttle_notifier.notify_flood_wait(fake_bot, 9001, 45, scope_hint="task #1")
                self.assertTrue(ok)
                self.assertTrue(throttle_notifier.active)
                self.assertEqual(throttle_notifier.kind, "flood_wait")

                node = TaskNode(
                    chat_id=-100970,
                    from_user_id=9001,
                    reply_message_id=7701,
                    limit=1,
                    bot=fake_bot,
                    task_id=9701,
                    task_id_display="1206-9701",
                )
                node.reply_chat_id = 9001
                await ds.update_download_status(
                    down_byte=100 * 1024,
                    total_size=10 * 1024 * 1024,
                    message_id=71,
                    file_name="slow_test.mp4",
                    start_time=time.time() - 5.0,
                    node=node,
                    client=fake_bot,
                )
                snap = ds.get_throttle_snapshot()
                self.assertFalse(snap["notified"], "FloodWait MUST NOT set WebUI silent-throttle notified=True")
                self.assertEqual(snap["since"], 0.0)

                # 2) 发送失败回滚：notify_flood_wait / notify_timeout / on_speed_sample
                err_bot = _FakeBotClient()
                tn = ThrottleNotifier(threshold_bps=200 * 1024, sustain_sec=120.0, clear_sustain_sec=15.0, clock=lambda: now[0])

                err_bot.send_side_effects.append(RuntimeError("net err 1"))
                res_fw = await tn.notify_flood_wait(err_bot, 9001, 45)
                self.assertFalse(res_fw)
                self.assertFalse(tn.active)
                self.assertEqual(tn.kind, "")

                err_bot.send_side_effects.append(RuntimeError("net err 2"))
                res_to = await tn.notify_timeout(err_bot, 9001, 30, consecutive=3)
                self.assertFalse(res_to)
                self.assertFalse(tn.active)
                self.assertEqual(tn.kind, "")

                # slow_speed 持续 120s 触发发送但抛异常 -> 返回 None 且 active 回滚为 False
                self.assertIsNone(await tn.on_speed_sample(err_bot, 9001, 10 * 1024, True))
                now[0] += 130.0
                err_bot.send_side_effects.append(RuntimeError("net err 3"))
                res_slow = await tn.on_speed_sample(err_bot, 9001, 10 * 1024, True)
                self.assertIsNone(res_slow)
                self.assertFalse(tn.active)
                self.assertEqual(tn.kind, "")
                self.assertEqual(len(err_bot.send_side_effects), 0)

                # 后续调用 notify_recovered_if_active 不得凭空发恢复通知
                rec_ok = await tn.notify_recovered_if_active(err_bot, 9001, current_speed_bps=5 * 1024 * 1024)
                self.assertFalse(rec_ok)
                self.assertEqual(len(err_bot.sent), 0)
            finally:
                with ds._sync_lock:
                    ds._download_result.pop("-100970", None)
                throttle_notifier._clock = orig_clock
                throttle_notifier.reset()

        asyncio.run(_run())

    def test_fix3_p1_double_click_retry_keeps_new_card_keyboard(self):
        # Fix3 P1: 连续双击失败卡 [🔄 重试]，第二次回调不得清空第一次刚贴上的 [⏹ 取消] 键盘
        async def _run():
            import module.bot as bot_mod
            from module.storage import get_storage

            fake_bot = _FakeBotClient()
            old_bot = bot_mod._bot.bot
            old_nodes = dict(bot_mod._bot.task_node)
            bot_mod._bot.bot = fake_bot
            bot_mod._bot.task_node.clear()
            answers: List[str] = []

            def _mk_q(cb_data: str, mid: int):
                async def _ans(text=""):
                    answers.append(text)

                return types.SimpleNamespace(
                    data=cb_data,
                    answer=_ans,
                    message=types.SimpleNamespace(
                        id=mid, chat=types.SimpleNamespace(id=9001)
                    ),
                )

            try:
                st = get_storage()
                st.mark_failed(
                    9801,
                    chat_id=-100980,
                    msg_id=81,
                    display_id="1206-9801",
                    file_name="dbl_retry.mp4",
                    error_message="boom",
                    from_user_id=9001,
                )
                # 第一次点击：成功建立活跃节点并编辑原卡 7801 带 [⏹ 取消]
                await bot_mod.on_query_handler(fake_bot, _mk_q("t:retry:1206-9801", mid=7801))
                self.assertEqual(len(fake_bot.edited), 1)
                self.assertEqual(fake_bot.edited[-1]["message_id"], 7801)
                self.assertIn("t:cancel:", keyboard_signature(fake_bot.edited[-1]["reply_markup"]))
                self.assertEqual(len(fake_bot.markup_cleared), 0)

                # 第二次连续双击同一 callback：retried is None，因 7801 已绑定活跃节点，绝不清空键盘
                await bot_mod.on_query_handler(fake_bot, _mk_q("t:retry:1206-9801", mid=7801))
                self.assertEqual(
                    len(fake_bot.markup_cleared),
                    0,
                    "Double-click retry MUST NOT clear keyboard of newly bound active card",
                )
            finally:
                bot_mod._bot.bot = old_bot
                bot_mod._bot.task_node = old_nodes

        asyncio.run(_run())

    def test_fix3_p1_rebuild_light_node_preserves_forward_and_zero_limit(self):
        # Fix3 P1: 从存储重建 TaskNode 保留 forward / batch_download 与 msg_limit=0，渲染包含 源 → 目标
        async def _run():
            import module.bot as bot_mod
            from module.app import TaskType
            from module.storage import get_storage
            from module.storage.base import TaskRecord

            fake_bot = _FakeBotClient()
            old_bot = bot_mod._bot.bot
            old_nodes = dict(bot_mod._bot.task_node)
            bot_mod._bot.bot = fake_bot
            bot_mod._bot.task_node.clear()
            answers: List[str] = []

            def _mk_q(cb_data: str, mid: int):
                async def _ans(text=""):
                    answers.append(text)

                return types.SimpleNamespace(
                    data=cb_data,
                    answer=_ans,
                    message=types.SimpleNamespace(
                        id=mid, chat=types.SimpleNamespace(id=9001)
                    ),
                )

            try:
                st = get_storage()
                fwd_rec = TaskRecord(
                    id=9901,
                    task_id=9901,
                    display_id="1206-9901",
                    task_type="forward",
                    status="interrupted",
                    chat_id=-100990,
                    chat_title="源频道Alpha",
                    from_user_id=9001,
                    msg_limit=0,
                    extra_data={
                        "dst_chat_id": -100991,
                        "dst_chat_title": "目标频道Beta",
                        "reply_message_id": 7901,
                        "reply_chat_id": 9001,
                    },
                )
                st.create_task(fwd_rec)

                # 1) 验证 _build_light_node_from_record 对 forward 与 batch_download(msg_limit=0) 的类型与 limit
                ln_fwd = bot_mod._build_light_node_from_record(fwd_rec, bot=fake_bot)
                self.assertIsNotNone(ln_fwd)
                self.assertIs(ln_fwd.task_type, TaskType.Forward)
                self.assertEqual(ln_fwd.limit, 0)
                self.assertEqual(ln_fwd.upload_telegram_chat_id, -100991)
                self.assertEqual(ln_fwd.dst_chat_title, "目标频道Beta")

                batch_rec = TaskRecord(
                    id=9902,
                    task_id=9902,
                    display_id="1206-9902",
                    task_type="batch_download",
                    status="interrupted",
                    chat_id=-100990,
                    chat_title="批量源群",
                    from_user_id=9001,
                    msg_limit=0,
                    extra_data={"reply_message_id": 7902, "reply_chat_id": 9001},
                )
                ln_batch = bot_mod._build_light_node_from_record(batch_rec, bot=fake_bot)
                self.assertIsNotNone(ln_batch)
                self.assertEqual(ln_batch.limit, 0)

                # 2) sync_task_card_for_webui("delete", 9901, fallback_rec=fwd_rec) -> 渲染 源 → 目标
                await bot_mod.sync_task_card_for_webui("delete", 9901, fallback_rec=fwd_rec)
                self.assertIn("源频道Alpha → 目标频道Beta", fake_bot.edited[-1]["text"])

                # 3) on_query_handler t:stop:9901（无内存节点）-> 渲染 源 → 目标
                await bot_mod.on_query_handler(fake_bot, _mk_q("t:stop:9901", mid=7901))
                self.assertIn("源频道Alpha → 目标频道Beta", fake_bot.edited[-1]["text"])
            finally:
                bot_mod._bot.bot = old_bot
                bot_mod._bot.task_node = old_nodes

        asyncio.run(_run())

    def test_fix3_p2_html_fallback_escape_disabled_mode_and_nobot_guard(self):
        # Fix3 P2: (1) 3800 极端兜底先截断再 esc() 且严格 <=3800；(2) send_html/edit_html 显式 ParseMode.DISABLED；
        # (3) _report_bot_status 在 node.bot=None 且 reply_message_id=0 时返回 False 不补发
        async def _run():
            import module.notify as notify_mod
            import module.pyrogram_extension as pe
            from module.app import TaskNode

            # 1) 含 <foo>&bar 的超长 base_lines（>3800，按真实 HTML 卡片格式经 esc() 构造）兜底返回合法 HTML 且 len <= 3800
            long_base = ["<b>" + esc("<foo>&bar" * 700) + "</b>"]
            out1 = notify_mod._append_failed_block_with_budget(
                long_base,
                [FailedItem(msg_id="1", file_name="x.mp4", error_message="err")],
                1,
                Language.ZH,
                budget=3800,
            )
            self.assertLessEqual(len(out1), 3800)
            self.assertIn("&lt;foo&gt;&amp;bar", out1)
            self.assertNotIn("<foo>", out1)
            self.assertEqual(_TagBalanceChecker().check(out1), [])

            out2 = notify_mod._append_failed_block_with_budget(
                long_base, [], 0, Language.ZH, budget=3800
            )
            self.assertLessEqual(len(out2), 3800)
            self.assertIn("&lt;foo&gt;&amp;bar", out2)
            self.assertNotIn("<foo>", out2)
            self.assertEqual(_TagBalanceChecker().check(out2), [])

            # 2) send_html / edit_html 捕获实体解析错误降级时显式传 ParseMode.DISABLED / "disabled"
            fake_bot = _FakeBotClient()
            fake_bot.send_side_effects.append(RuntimeError("Bad Request: can't parse entities"))
            await notify_mod.send_html(fake_bot, 9001, "<b>broken <tag></b>")
            self.assertEqual(len(fake_bot.sent), 1)
            self.assertIn("parse_mode", fake_bot.sent[-1])
            self.assertEqual(fake_bot.sent[-1]["parse_mode"], notify_mod.get_disabled_parse_mode())

            fake_bot.edit_side_effects.append(RuntimeError("Bad Request: can't parse entities"))
            await notify_mod.edit_html(fake_bot, 9001, 555, "<b>broken <tag></b>")
            self.assertEqual(len(fake_bot.edited), 1)
            self.assertIn("parse_mode", fake_bot.edited[-1])
            self.assertEqual(fake_bot.edited[-1]["parse_mode"], notify_mod.get_disabled_parse_mode())

            # 当 pyrogram.enums.ParseMode.DISABLED 存在时，必须使用该枚举值。
            # 真实 Pyrogram 的 Enum 成员不可重新赋值，因此通过 patch get_disabled_parse_mode
            # 验证发送路径使用该值，而不是修改 enum 本身（std lib 单测与容器环境一致）。
            from unittest import mock

            sentinel = object()
            with mock.patch.object(notify_mod, "get_disabled_parse_mode", return_value=sentinel):
                self.assertIs(notify_mod.get_disabled_parse_mode(), sentinel)
                fake_bot.send_side_effects.append(RuntimeError("can't parse entities"))
                await notify_mod.send_html(fake_bot, 9001, "<b>bad</b>")
                self.assertIs(fake_bot.sent[-1]["parse_mode"], sentinel)

            # 3) P2-2: node.bot=None 且 reply_message_id=0 -> report_bot_status 返回 False 且不通过 user client 发消息
            user_client = _FakeBotClient()
            nobot_node = TaskNode(
                chat_id=-1001,
                from_user_id=9001,
                bot=None,
                reply_message_id=0,
                task_id=9950,
                task_id_display="1206-9950",
            )
            res = await pe.report_bot_status(user_client, nobot_node, immediate_reply=True)
            self.assertFalse(res)
            self.assertEqual(len(user_client.sent), 0)

        asyncio.run(_run())

    def test_fix4_p0_pg_same_task_id_retry_preserves_pending_and_queued_card(self):
        # Fix4 P0: PG 重试原地复用同一 task_id 时，sync_task_card_for_webui 与卡片重试回调
        # 必须取消旧终态补偿、移除旧终态节点并重建全新轻量节点，update_reply_message 不得删新 pending 任务或覆写失败卡
        async def _run():
            import module.bot as bot_mod
            from module.app import DownloadStatus, TaskNode
            from module.notify import task_notifier
            from module.storage import get_storage
            from module.storage.base import TaskRecord
            from module.task_store import save_task

            fake_bot = _FakeBotClient()
            old_bot = bot_mod._bot.bot
            old_nodes = dict(bot_mod._bot.task_node)
            old_running = bot_mod._bot.is_running
            old_sleep = bot_mod.asyncio.sleep
            bot_mod._bot.bot = fake_bot
            bot_mod._bot.task_node.clear()

            try:
                st = get_storage()
                old_tid = 9960
                # 1) 存储中模拟 PG retry_failed 原地复用同一主键 old_tid -> status='pending'
                save_task(
                    task_id=old_tid,
                    chat_id=-100996,
                    url="",
                    start_offset_id=0,
                    end_offset_id=0,
                    limit=1,
                    download_filter=None,
                    from_user_id=9001,
                    task_type="direct",
                    extra_data={
                        "message_id": 60,
                        "task_id_display": "1206-9960",
                        "filename": "pg_retry.mp4",
                        "reply_message_id": 8960,
                        "reply_chat_id": 9001,
                    },
                )
                retried_rec = TaskRecord(
                    id=old_tid,
                    task_id=old_tid,
                    display_id="1206-9960",
                    task_type="direct",
                    status="pending",
                    chat_id=-100996,
                    message_id=60,
                    from_user_id=9001,
                    file_name="pg_retry.mp4",
                    extra_data={"reply_message_id": 8960, "reply_chat_id": 9001},
                )

                # 旧失败节点仍在内存中（0-3s 窗口内，is_finish()==True 且 final_notified==True）
                old_node = TaskNode(
                    chat_id=-100996,
                    from_user_id=9001,
                    reply_message_id=8960,
                    limit=1,
                    bot=fake_bot,
                    task_id=old_tid,
                    task_id_display="1206-9960",
                )
                old_node.reply_chat_id = 9001
                old_node.source_chat_id = -100996
                old_node.source_message_id = 60
                old_node.current_file_name = "pg_retry.mp4"
                old_node.is_running = True
                old_node.total_task = 1
                old_node.total_download_task = 1
                old_node.failed_download_task = 1
                old_node.download_status[60] = DownloadStatus.FailedDownload
                old_node.final_notified = True
                self.assertTrue(old_node.is_finish())
                bot_mod._bot.add_task_node(old_node)

                pending_final_1 = asyncio.create_task(asyncio.sleep(60))
                task_notifier._pending_final_tasks[str(old_tid)] = pending_final_1

                # WebUI 触发 retry_queued 同步
                await bot_mod.sync_task_card_for_webui(
                    "retry_queued", old_tid, fallback_rec=retried_rec
                )
                await asyncio.sleep(0)

                self.assertTrue(pending_final_1.cancelled(), "Old pending final task must be cancelled")
                self.assertNotIn(old_tid, bot_mod._bot.task_node, "Old terminal node must be removed")
                self.assertEqual(len(fake_bot.edited), 1)
                self.assertIn("重试排队中", fake_bot.edited[-1]["text"])

                # 执行一轮真实的 update_reply_message 循环
                bot_mod._bot.is_running = True

                async def _stop_after_one_tick(_sec):
                    bot_mod._bot.is_running = False

                bot_mod.asyncio.sleep = _stop_after_one_tick
                try:
                    await bot_mod._bot.update_reply_message()
                finally:
                    bot_mod.asyncio.sleep = old_sleep

                # 断言：新 pending 存储记录未被删除，卡片仍停留在“重试排队中”
                still_pending = st.find_task(str(old_tid), allowed_statuses=("pending",))
                self.assertIsNotNone(still_pending, "Pending retried task MUST NOT be deleted by update_reply_message")
                self.assertEqual(len(fake_bot.edited), 1, "Card MUST NOT be overwritten back to FAILED")
                self.assertIn("重试排队中", fake_bot.edited[-1]["text"])

                # 2) _handle_card_retry_callback 命中同 task_id 的 existing_node 时也必须取消终态补偿并移除旧节点
                cb_tid = 9961
                old_cb_node = TaskNode(
                    chat_id=-100996,
                    from_user_id=9001,
                    reply_message_id=8961,
                    limit=1,
                    bot=fake_bot,
                    task_id=cb_tid,
                    task_id_display="1206-9961",
                )
                old_cb_node.reply_chat_id = 9001
                old_cb_node.is_running = True
                old_cb_node.total_task = 1
                old_cb_node.total_download_task = 1
                old_cb_node.failed_download_task = 1
                old_cb_node.final_notified = True
                bot_mod._bot.add_task_node(old_cb_node)

                pending_final_2 = asyncio.create_task(asyncio.sleep(60))
                task_notifier._pending_final_tasks[str(cb_tid)] = pending_final_2

                same_id_retried = TaskRecord(
                    id=cb_tid,
                    task_id=cb_tid,
                    display_id="1206-9961",
                    task_type="direct",
                    status="pending",
                    chat_id=-100996,
                    message_id=61,
                    from_user_id=9001,
                    file_name="same_id_cb.mp4",
                    extra_data={"reply_message_id": 8961, "reply_chat_id": 9001},
                )
                fake_pg_storage = types.SimpleNamespace(
                    retry_failed=lambda _cand: same_id_retried,
                    update_extra_data=lambda _tid, _upd: None,
                )
                orig_get_storage = bot_mod.get_storage
                bot_mod.get_storage = lambda: fake_pg_storage
                answers = []

                async def _ans(text=""):
                    answers.append(text)

                q = types.SimpleNamespace(
                    data=f"t:retry:{cb_tid}",
                    answer=_ans,
                    message=types.SimpleNamespace(id=8961, chat=types.SimpleNamespace(id=9001)),
                )
                try:
                    await bot_mod._handle_card_retry_callback(fake_bot, q, str(cb_tid))
                    await asyncio.sleep(0)
                finally:
                    bot_mod.get_storage = orig_get_storage

                self.assertTrue(pending_final_2.cancelled(), "Same-ID card retry must cancel pending final task")
                new_cb_node = bot_mod._bot.task_node.get(cb_tid)
                self.assertIsNotNone(new_cb_node)
                self.assertIsNot(new_cb_node, old_cb_node)
                self.assertFalse(new_cb_node.is_finish())
                self.assertEqual(new_cb_node.failed_download_task, 0)
                self.assertIn("重试排队中", fake_bot.edited[-1]["text"])
            finally:
                for tid_k in ("9960", "9961"):
                    t = task_notifier._pending_final_tasks.pop(tid_k, None)
                    if t and not t.done():
                        t.cancel()
                bot_mod._bot.bot = old_bot
                bot_mod._bot.task_node = old_nodes
                bot_mod._bot.is_running = old_running
                bot_mod.asyncio.sleep = old_sleep

        asyncio.run(_run())

    def test_fix4_p1_upload_stat_cleanup_fast_finish_error_and_cloud_drive(self):
        # Fix4 P1-1 & P2-1: (1) 0.2s 内完成上传更新 upload_size 且仅触发 1 次 on_progress；
        # (2) 首次登记上传 message_id 传 force=True 立即切换 Running -> Uploading，后续非 force；
        # (3) upload_telegram_chat_message 异常/失败退出 finally 清理 upload_stat_dict；
        # (4) 网盘上传未收到 100% 回调完成/异常后清理 cloud_drive_upload_stat_dict，is_upload=False
        async def _run():
            import module.pyrogram_extension as pe
            import media_downloader as md
            from module.app import DownloadStatus, ForwardStatus, TaskNode, TaskType

            fake_bot = _FakeBotClient()
            fake_client = types.SimpleNamespace(stop_transmission=lambda: None)
            now = [10000.0]
            notifier = TaskNotifier(clock=lambda: now[0])

            orig_pe_notifier = pe.task_notifier
            orig_pe_time = pe.time.time
            pe.task_notifier = notifier
            pe.time.time = lambda: now[0]

            try:
                # 1) t=10000s 处于 RUNNING 刚编辑过卡片，t=10001s（<5s）首次触发 update_upload_stat -> 立即刷新为上传中
                node = TaskNode(
                    chat_id=-100997,
                    from_user_id=9001,
                    reply_message_id=8970,
                    upload_telegram_chat_id=-100998,
                    limit=0,
                    bot=fake_bot,
                    task_id=9970,
                    task_type=TaskType.Forward,
                    task_id_display="1206-9970",
                )
                node.reply_chat_id = 9001
                node.source_chat_title = "源"
                node.dst_chat_title = "目标"
                node.is_running = True
                node.total_task = 3
                await notifier.refresh_task_card(
                    node, force=True, download_result={}, failed_downloads=[]
                )
                self.assertEqual(node.phase, TaskPhase.RUNNING.value)
                edits_after_running = len(fake_bot.edited)

                # t=10001.0s 首次上传回调（仅距上次编辑 1s < 5s）-> force=True 立即切到 Uploading
                now[0] = 10001.0
                await pe.update_upload_stat(200, 1000, 101, "part1.mp4", 10000.8, node, fake_client)
                self.assertEqual(len(fake_bot.edited), edits_after_running + 1)
                self.assertIn("上传至 Telegram", fake_bot.edited[-1]["text"])
                self.assertTrue(compute_task_stats(node, {}, []).is_upload)

                # t=10001.2s（仅 0.2s 后）收到最终回调 upload_size == total_size -> 必须更新且 is_upload=False
                now[0] = 10001.2
                await pe.update_upload_stat(1000, 1000, 101, "part1.mp4", 10000.8, node, fake_client)
                self.assertEqual(node.upload_stat_dict[101].upload_size, 1000)
                self.assertFalse(compute_task_stats(node, {}, []).is_upload)
                # 后续同 msg_id 非 force 回调在 5s 内不得重复编辑
                self.assertEqual(len(fake_bot.edited), edits_after_running + 1)

                # 2) upload_telegram_chat_message 中途异常退出 -> finally 清理 upload_stat_dict，is_upload=False
                orig_inner = pe._upload_telegram_chat_message

                async def _failing_inner(_c, _u, _a, n, m, fn):
                    await pe.update_upload_stat(400, 1000, m.id, fn or "bad.mp4", now[0], n, fake_client)
                    self.assertIn(m.id, n.upload_stat_dict)
                    raise RuntimeError("broken pipe")

                pe._upload_telegram_chat_message = _failing_inner
                try:
                    msg_fail = types.SimpleNamespace(
                        id=102, chat=types.SimpleNamespace(id=-100997, username="")
                    )
                    st_res = await pe.upload_telegram_chat_message(
                        fake_client, fake_client, None, node, msg_fail, "bad.mp4"
                    )
                    self.assertIs(st_res, ForwardStatus.FailedForward)
                    self.assertNotIn(102, node.upload_stat_dict)
                    self.assertFalse(compute_task_stats(node, {}, []).is_upload)
                finally:
                    pe._upload_telegram_chat_message = orig_inner

                # 3) 网盘上传完成未收到 100% 回调 & 异常退出 -> cloud_drive_upload_stat_dict 被清理，is_upload=False
                cloud_node = TaskNode(
                    chat_id=-100997,
                    from_user_id=9001,
                    reply_message_id=8971,
                    limit=0,
                    bot=fake_bot,
                    task_id=9971,
                    task_id_display="1206-9971",
                )
                cloud_node.reply_chat_id = 9001
                cloud_node.is_running = True
                cloud_node.total_task = 2
                await notifier.refresh_task_card(
                    cloud_node, force=True, download_result={}, failed_downloads=[]
                )
                self.assertEqual(cloud_node.phase, TaskPhase.RUNNING.value)

                tmp_clip = os.path.join(self._tmpdir.name, "cloud_clip.mp4")
                Path(tmp_clip).write_bytes(b"0" * 1024)

                async def _fake_download_media(*_a, **_kw):
                    return DownloadStatus.SuccessDownload, tmp_clip, ""

                async def _fake_upload_file_no_100(fname, cb, args):
                    n_arg, mid_arg, ui_fn = args
                    edits_before = len(fake_bot.edited)
                    # 在 Running 编辑后 1s(<5s) 首次调用 update_cloud_upload_stat -> force=True 立即切 Uploading
                    now[0] += 1.0
                    await cb("5 MiB", "10 MiB", "50%", "2 MiB/s", "2s", n_arg, mid_arg, ui_fn)
                    self.assertIn(mid_arg, n_arg.cloud_drive_upload_stat_dict)
                    self.assertTrue(compute_task_stats(n_arg, {}, []).is_upload)
                    self.assertEqual(len(fake_bot.edited), edits_before + 1)
                    self.assertIn("上传至网盘", fake_bot.edited[-1]["text"])
                    # 1s 后同 msg_id 第二次回调 -> force=False，5s 内节流不重复编辑
                    now[0] += 1.0
                    await cb("6 MiB", "10 MiB", "60%", "2 MiB/s", "1s", n_arg, mid_arg, ui_fn)
                    self.assertEqual(len(fake_bot.edited), edits_before + 1)
                    return True  # rclone 100% 1/1 场景未触发 100% 回调

                async def _fake_upload_file_raises(fname, cb, args):
                    n_arg, mid_arg, ui_fn = args
                    await cb("3 MiB", "10 MiB", "30%", "1 MiB/s", "5s", n_arg, mid_arg, ui_fn)
                    raise RuntimeError("rclone crashed")

                orig_dl_media = md.download_media
                orig_app = md.app
                orig_rec_done = md.record_completed_download
                orig_up_tg = md.upload_telegram_chat
                try:
                    md.download_media = _fake_download_media
                    md.record_completed_download = lambda *a, **kw: None

                    async def _noop_up_tg(*a, **kw):
                        return None

                    md.upload_telegram_chat = _noop_up_tg
                    md.app = types.SimpleNamespace(
                        media_types=[],
                        file_formats={},
                        enable_download_txt=False,
                        hide_file_name=False,
                        upload_file=_fake_upload_file_no_100,
                        is_running=True,
                        chat_download_config={},
                    )
                    msg_c1 = types.SimpleNamespace(
                        id=201, empty=False, text=None, media=True,
                        chat=types.SimpleNamespace(id=-100997, title="云盘群"),
                    )
                    await md.download_task(fake_client, msg_c1, cloud_node)
                    self.assertNotIn(201, cloud_node.cloud_drive_upload_stat_dict)
                    self.assertFalse(compute_task_stats(cloud_node, {}, []).is_upload)
                    self.assertEqual(cloud_node.upload_success_count, 1)

                    # 异常退出也必须清理
                    md.app.upload_file = _fake_upload_file_raises
                    msg_c2 = types.SimpleNamespace(
                        id=202, empty=False, text=None, media=True,
                        chat=types.SimpleNamespace(id=-100997, title="云盘群"),
                    )
                    with self.assertRaises(RuntimeError):
                        await md.download_task(fake_client, msg_c2, cloud_node)
                    self.assertNotIn(202, cloud_node.cloud_drive_upload_stat_dict)
                    self.assertFalse(compute_task_stats(cloud_node, {}, []).is_upload)
                finally:
                    md.download_media = orig_dl_media
                    md.app = orig_app
                    md.record_completed_download = orig_rec_done
                    md.upload_telegram_chat = orig_up_tg
            finally:
                pe.task_notifier = orig_pe_notifier
                pe.time.time = orig_pe_time

        asyncio.run(_run())

    def test_fix4_p1_move_task_to_failed_batch_keeps_running_and_summarizes(self):
        # Fix4 P1-2: 批量任务(limit=0, total_task=5) 第 1 条失败不触发终态/不删 bot_tasks，保留 [⏹ 停止]；
        # 其余 4 条完成后终态正确汇总 共 5 · 成功 4 · 失败 1
        async def _run():
            import media_downloader as md
            from module.app import DownloadStatus, TaskNode
            from module.notify import TaskPhase, task_notifier
            from module.storage import get_storage
            from module.task_store import save_task

            fake_bot = _FakeBotClient()
            st = get_storage()

            # 1) 批量任务：limit=0, total_task=5
            batch_tid = 9975
            save_task(
                task_id=batch_tid,
                chat_id=-100995,
                url="",
                start_offset_id=0,
                end_offset_id=0,
                limit=0,
                download_filter=None,
                from_user_id=9001,
                task_type="batch_download",
                extra_data={"task_id_display": "1206-9975", "reply_message_id": 8975, "reply_chat_id": 9001},
            )
            node = TaskNode(
                chat_id=-100995,
                from_user_id=9001,
                reply_message_id=8975,
                limit=0,
                bot=fake_bot,
                task_id=batch_tid,
                task_id_display="1206-9975",
            )
            node.reply_chat_id = 9001
            node.source_chat_title = "批量测试群"
            node.is_running = True
            node.total_task = 5

            msg1 = types.SimpleNamespace(
                id=1, chat=types.SimpleNamespace(id=-100995, username="")
            )
            node.current_file_name = "ep01.mp4"
            md._move_task_to_failed(node, msg1, "watchdog zombie")
            if md._bg_notify_tasks:
                await asyncio.gather(*list(md._bg_notify_tasks), return_exceptions=True)

            self.assertFalse(node.final_notified, "Batch task with remaining items MUST NOT finalize")
            self.assertFalse(node.is_finish())
            self.assertEqual(node.total_download_task, 1)
            self.assertEqual(node.failed_download_task, 1)
            self.assertIsNotNone(
                st.find_task(str(batch_tid), allowed_statuses=("pending", "fetching", "downloading", "interrupted")),
                "Batch task MUST remain in active bot_tasks until all items finish",
            )
            self.assertGreaterEqual(len(fake_bot.edited), 1)
            self.assertIn("t:stop:9975", keyboard_signature(fake_bot.edited[-1]["reply_markup"]))

            # 其余 4 条成功完成 -> 共 5 · 成功 4 · 失败 1
            for mid in (2, 3, 4, 5):
                node.download_status[mid] = DownloadStatus.SuccessDownload
                node.stat(DownloadStatus.SuccessDownload)
            self.assertTrue(node.is_finish())
            await task_notifier.refresh_task_card(node, force=True, bot=fake_bot)
            self.assertTrue(node.final_notified)
            self.assertIsNone(fake_bot.edited[-1]["reply_markup"])
            self.assertIn("共 5 · 成功 4 · 失败 1", fake_bot.edited[-1]["text"])

            # 2) 单文件(limit=1) 调用 _move_task_to_failed 仍应立即终态失败并删除 bot_tasks
            single_tid = 9976
            save_task(
                task_id=single_tid,
                chat_id=-100995,
                url="",
                start_offset_id=0,
                end_offset_id=0,
                limit=1,
                download_filter=None,
                from_user_id=9001,
                task_type="direct",
                extra_data={"message_id": 99, "task_id_display": "1206-9976", "reply_message_id": 8976, "reply_chat_id": 9001},
            )
            snode = TaskNode(
                chat_id=-100995,
                from_user_id=9001,
                reply_message_id=8976,
                limit=1,
                bot=fake_bot,
                task_id=single_tid,
                task_id_display="1206-9976",
            )
            snode.reply_chat_id = 9001
            snode.source_chat_id = -100995
            snode.source_message_id = 99
            snode.current_file_name = "solo.mp4"
            snode.is_running = True
            snode.total_task = 1
            msg_s = types.SimpleNamespace(id=99, chat=types.SimpleNamespace(id=-100995, username=""))
            md._move_task_to_failed(snode, msg_s, "fatal error")
            if md._bg_notify_tasks:
                await asyncio.gather(*list(md._bg_notify_tasks), return_exceptions=True)

            self.assertTrue(snode.final_notified)
            self.assertEqual(snode.phase, TaskPhase.FAILED.value)
            self.assertIsNone(
                st.find_task(str(single_tid), allowed_statuses=("pending", "fetching", "downloading", "interrupted")),
            )

        asyncio.run(_run())

    def test_fix4_p1_failed_snapshot_offloaded_and_skipped_for_non_terminal_single(self):
        # Fix4 P1-4: snapshot_failed_downloads 必须在 worker 线程执行（不阻塞主事件循环），
        # 且非终态单文件(failed_download_task==0, not force)与节流/FloodWait 轮询不反复查 list_failed
        async def _run():
            import threading
            from module.app import TaskNode
            from module.storage import get_storage

            fake_bot = _FakeBotClient()
            now = [20000.0]
            notifier = TaskNotifier(clock=lambda: now[0])
            main_tid = threading.get_ident()
            call_threads: List[int] = []

            st = get_storage()
            orig_list_failed = st.list_failed

            def _spy_list_failed(*args, **kwargs):
                call_threads.append(threading.get_ident())
                return orig_list_failed(*args, **kwargs)

            st.list_failed = _spy_list_failed
            try:
                # 1) 单文件非终态高频刷新（含超过 min_edit_interval）：跳过 list_failed（0 次调用）
                snode = TaskNode(
                    chat_id=-100994,
                    from_user_id=9001,
                    reply_message_id=8980,
                    limit=1,
                    bot=fake_bot,
                    task_id=9980,
                    task_id_display="1206-9980",
                )
                snode.reply_chat_id = 9001
                snode.source_chat_id = -100994
                snode.source_message_id = 10
                snode.is_running = True
                snode.total_task = 1

                dl1 = {"-100994": {"10": {"task_id": 9980, "total_size": 1000, "down_byte": 200, "download_speed": 100, "file_name": "a.mp4"}}}
                await notifier.refresh_task_card(snode, force=False, download_result=dl1)
                now[0] += 2.0
                dl2 = {"-100994": {"10": {"task_id": 9980, "total_size": 1000, "down_byte": 350, "download_speed": 100, "file_name": "a.mp4"}}}
                await notifier.refresh_task_card(snode, force=False, download_result=dl2)
                now[0] += 6.0
                dl3 = {"-100994": {"10": {"task_id": 9980, "total_size": 1000, "down_byte": 550, "download_speed": 100, "file_name": "a.mp4"}}}
                await notifier.refresh_task_card(snode, force=False, download_result=dl3)
                self.assertEqual(len(call_threads), 0, "Non-terminal single file with 0 failures MUST skip list_failed")

                # 2) 批量非终态：首次在 worker 线程查一次；5s 节流内及 FloodWait 冷却内直接短路不再查
                bnode = TaskNode(
                    chat_id=-100994,
                    from_user_id=9001,
                    reply_message_id=8981,
                    limit=0,
                    bot=fake_bot,
                    task_id=9981,
                    task_id_display="1206-9981",
                )
                bnode.reply_chat_id = 9001
                bnode.is_running = True
                bnode.total_task = 5
                await notifier.refresh_task_card(bnode, force=False, download_result={})
                self.assertEqual(len(call_threads), 1)
                self.assertNotEqual(call_threads[-1], main_tid, "list_failed MUST run in worker thread, not event loop thread")

                # 2s 内同阶段轮询 -> 被 min_edit_interval 拦截，不查 list_failed
                now[0] += 2.0
                await notifier.refresh_task_card(bnode, force=False, download_result={})
                self.assertEqual(len(call_threads), 1)

                # FloodWait 冷却内 -> 拦截，不查 list_failed
                bnode.flood_wait_until = now[0] + 30.0
                now[0] += 10.0
                await notifier.refresh_task_card(bnode, force=False, download_result={})
                self.assertEqual(len(call_threads), 1)

                # 3) 终态刷新 -> 在 worker 线程执行 list_failed
                snode.total_download_task = 1
                snode.success_download_task = 1
                await notifier.refresh_task_card(snode, force=True, download_result={})
                self.assertEqual(len(call_threads), 2)
                self.assertNotEqual(call_threads[-1], main_tid)
            finally:
                st.list_failed = orig_list_failed

        asyncio.run(_run())

    def test_fix4_p2_throttle_tg_notified_and_terminal_lock_release(self):
        # Fix4 P2-2 & P2-3:
        # (1) ThrottleNotifier.tg_notified: chat_id=0 静默低速后用户高速恢复不得发“限速已恢复”
        # (2) 终态不可重试异常 & 重试耗尽后均释放 TaskNotifier._locks，无锁泄漏
        async def _run():
            fake_bot = _FakeBotClient()
            now = [30000.0]
            tn = ThrottleNotifier(
                threshold_bps=200 * 1024,
                sustain_sec=120.0,
                clear_sustain_sec=15.0,
                clock=lambda: now[0],
            )
            # chat_id=0 触发 120s 静默低速（未向 TG 发消息）
            self.assertIsNone(await tn.on_speed_sample(fake_bot, 0, 50 * 1024, True))
            now[0] += 125.0
            self.assertEqual(await tn.on_speed_sample(fake_bot, 0, 50 * 1024, True), "notified")
            self.assertTrue(tn.active)
            self.assertFalse(tn.tg_notified)
            self.assertEqual(fake_bot.sent, [])

            # 后续用户 chat_id=9001 恢复高速 15s -> 不得向 9001 发恢复消息
            now[0] += 5.0
            self.assertIsNone(await tn.on_speed_sample(fake_bot, 9001, 5 * 1024 * 1024, True))
            now[0] += 20.0
            self.assertIsNone(await tn.on_speed_sample(fake_bot, 9001, 5 * 1024 * 1024, True))
            self.assertFalse(tn.active)
            self.assertFalse(tn.tg_notified)
            self.assertEqual(fake_bot.sent, [], "Must NOT send recovery to user when no TG alert was ever sent")

            # 同样验证单文件完成 notify_recovered_if_active 不误清静默限速，且 notify_silent_recovered 在 tg_notified=False 时不发消息
            now[0] += 10.0
            await tn.on_speed_sample(fake_bot, 0, 50 * 1024, True)
            now[0] += 125.0
            await tn.on_speed_sample(fake_bot, 0, 50 * 1024, True)
            self.assertTrue(tn.active)
            self.assertFalse(tn.tg_notified)
            rec = await tn.notify_recovered_if_active(fake_bot, 9001, current_speed_bps=4 * 1024 * 1024)
            self.assertFalse(rec)
            self.assertTrue(tn.silent_active, "Single-file completion MUST NOT clear silent throttle state")
            self.assertEqual(fake_bot.sent, [])
            rec_silent = await tn.notify_silent_recovered(fake_bot, 9001, avg_kbps=400.0)
            self.assertFalse(rec_silent)
            self.assertFalse(tn.active)
            self.assertEqual(fake_bot.sent, [])

            # 2) TaskNotifier 终态不可重试异常释放锁
            async def _no_sleep(_sec):
                return None

            notifier = TaskNotifier(clock=lambda: now[0], sleep_fn=_no_sleep)
            notifier.max_final_retries = 2

            bad_bot = _FakeBotClient()
            bad_bot.edit_side_effects.append(RuntimeError("UserIsBlocked"))
            n1 = _FakeNode(limit=1, task_id=9991, task_id_display="1206-9991", reply_message_id=8991, bot=bad_bot)
            n1.total_task = 1
            n1.total_download_task = 1
            n1.success_download_task = 1
            ok1 = await notifier.refresh_task_card(
                n1, force=True, force_phase=TaskPhase.COMPLETED, download_result={}, failed_downloads=[]
            )
            self.assertFalse(ok1)
            self.assertEqual(notifier._locks, {}, "Non-retryable terminal failure MUST release task lock")

            # 3) TaskNotifier 终态重试耗尽后释放锁
            timeout_bot = _FakeBotClient()
            timeout_bot.edit_side_effects.extend([TimeoutError("t1"), TimeoutError("t2"), TimeoutError("t3")])
            n2 = _FakeNode(limit=1, task_id=9992, task_id_display="1206-9992", reply_message_id=8992, bot=timeout_bot)
            n2.total_task = 1
            n2.total_download_task = 1
            n2.success_download_task = 1
            ok2 = await notifier.refresh_task_card(
                n2, force=True, force_phase=TaskPhase.COMPLETED, download_result={}, failed_downloads=[]
            )
            self.assertFalse(ok2)
            await notifier.flush_pending_finals(timeout=2.0)
            self.assertEqual(notifier._locks, {}, "Exhausted terminal retries MUST release task lock")
            self.assertEqual(notifier._pending_final_tasks, {})

        asyncio.run(_run())


if __name__ == "__main__":
    unittest.main(verbosity=2)
