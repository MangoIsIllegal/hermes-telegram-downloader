#!/usr/bin/env python3
"""Unit & simulation tests for GlobalEditGate, threshold-driven TaskNotifier (20% steps,
zero periodic keepalive), ThrottlePinManager post-flood self-healing, and forward error card
gate skipping.

Pure stdlib (no Pyrogram / PostgreSQL required).
"""

from __future__ import annotations

import asyncio
from collections import Counter
import os
import sys
import threading
import types
import unittest
from typing import Any, Dict, List

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from module.language import Language, set_language
from module.notify import (
    DEFAULT_EDIT_GLOBAL_PER_MIN,
    PROGRESS_STEP_PCT,
    GlobalEditGate,
    NotifyConfig,
    TaskNotifier,
    TaskPhase,
    edit_html,
    global_edit_gate,
    render_storage_error,
    send_html,
)
from module.pin_status import ThrottlePinManager
from module.throttle import PinStatusConfig


class FloodWait(Exception):
    def __init__(self, value: int):
        super().__init__(f"FLOOD_WAIT_{value}")
        self.value = value


class _FakeBotClient:
    def __init__(self):
        self.next_id = 100
        self.sent: List[Dict[str, Any]] = []
        self.edited: List[Dict[str, Any]] = []
        self.pinned: List[Dict[str, Any]] = []
        self.unpinned: List[Dict[str, Any]] = []
        self.deleted: List[Dict[str, Any]] = []
        self.edit_side_effects: List[Any] = []

    async def send_message(self, chat_id, text, **kwargs):
        self.next_id += 1
        mid = self.next_id
        self.sent.append({"id": mid, "chat_id": chat_id, "text": text, **kwargs})
        return types.SimpleNamespace(id=mid, chat=types.SimpleNamespace(id=chat_id))

    async def edit_message_text(self, chat_id, message_id, text, **kwargs):
        if self.edit_side_effects:
            eff = self.edit_side_effects.pop(0)
            if isinstance(eff, BaseException):
                raise eff
        self.edited.append(
            {"chat_id": chat_id, "message_id": message_id, "text": text, **kwargs}
        )
        return types.SimpleNamespace(id=message_id, chat=types.SimpleNamespace(id=chat_id))

    async def pin_chat_message(self, chat_id, message_id, disable_notification=True):
        self.pinned.append(
            {"chat_id": chat_id, "message_id": message_id, "disable_notification": disable_notification}
        )
        return None

    async def unpin_chat_message(self, chat_id, message_id=None):
        self.unpinned.append({"chat_id": chat_id, "message_id": message_id})
        return True

    async def delete_messages(self, chat_id, message_ids):
        self.deleted.append({"chat_id": chat_id, "message_ids": message_ids})
        return True


class _FakeNode:
    def __init__(
        self,
        *,
        bot: Any = None,
        task_id: int = 1,
        task_id_display: str = "1207-115",
        chat_id: int = -100123456,
        from_user_id: int = 1433424589,
        limit: int = 1,
    ):
        self.bot = bot
        self.task_id = task_id
        self.task_id_display = task_id_display
        self.chat_id = chat_id
        self.from_user_id = from_user_id
        self.reply_chat_id = from_user_id
        self.reply_message_id = 0
        self.limit = limit
        self.task_type = types.SimpleNamespace(name="Download")
        self.upload_telegram_chat_id = None
        self.source_chat_title = "测试频道"
        self.dst_chat_title = ""
        self.current_file_name = "sample.mp4"
        self.download_status: Dict[int, Any] = {}
        self.upload_stat_dict: Dict[int, Any] = {}
        self.cloud_drive_upload_stat_dict: Dict[int, Any] = {}
        self.total_task = 1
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
        self.is_retry = False
        self.phase = ""
        self._pre_pause_phase = ""
        self.last_edit_msg = ""
        self.last_keyboard_sig = ""
        self.last_card_edit_time = 0.0
        self.last_reply_time = 0.0
        self.last_progress_key = None
        self.last_progress_pct = -1
        self.next_edit_pct = PROGRESS_STEP_PCT
        self.flood_wait_until = 0.0
        self.card_deleted = False
        self.final_notified = False
        self.error_summary = ""
        self.skip_reason = ""
        self.created_at = 0.0

    def is_finish(self) -> bool:
        return (
            self.total_task > 0
            and (self.success_download_task + self.failed_download_task + self.skip_download_task)
            >= self.total_task
        )


def _dl_snap(task_id: int, display_id: str, pct: int, speed: float = 100 * 1024, msg_id: str = "42"):
    return {
        "-100123456": {
            msg_id: {
                "task_id": task_id,
                "task_id_display": display_id,
                "down_byte": pct * 1000,
                "total_size": 100 * 1000,
                "file_name": f"video_{task_id}.mp4",
                "download_speed": speed,
            }
        }
    }


def _flood_snap(*, active: bool, remaining: float = 0.0, wait_seconds: float = 0.0, reason: str = ""):
    return {
        "active": active,
        "remaining": remaining,
        "started_at": 1000.0 if active else 0.0,
        "wait_seconds": wait_seconds if active else 0.0,
        "reason": reason if active else "",
    }


def _silent_snap(*, active: bool, trigger_reason: str = "stall_pattern"):
    return {
        "active": active,
        "shadow_mode": False,
        "trigger_reason": trigger_reason if active else "",
        "elapsed": 60.0 if active else 0.0,
        "since": 940.0 if active else 0.0,
        "avg_kbps": 110.0,
        "threshold_kbps": 80.0,
        "exit_threshold_kbps": 200.0,
        "window_sec": 120,
        "no_progress_sec": 0.0,
        "active_tasks": 5,
        "zero_bucket_ratio": 0.75,
        "p50_kbps": 0.0,
        "stall_sustain_sec": 30.0,
    }


class TestEditGateAndThresholdDrivenNotify(unittest.TestCase):
    def setUp(self):
        set_language(Language.ZH)
        global_edit_gate.reset()

    def tearDown(self):
        global_edit_gate.reset()

    def test_defaults_and_notify_config_parsing(self):
        self.assertEqual(PROGRESS_STEP_PCT, 20)
        self.assertEqual(DEFAULT_EDIT_GLOBAL_PER_MIN, 10)

        # Old config missing notify section -> safe defaults
        cfg_default = NotifyConfig.from_dict(None)
        self.assertTrue(cfg_default.enabled)
        self.assertEqual(cfg_default.edit_global_per_min, 10)
        self.assertEqual(cfg_default.card_progress_step_pct, 20)

        # Custom overrides + clamping
        cfg_custom = NotifyConfig.from_dict(
            {
                "enabled": "false",
                "edit_global_per_min": 6,
                "card_progress_step_pct": 25,
            }
        )
        self.assertFalse(cfg_custom.enabled)
        self.assertEqual(cfg_custom.edit_global_per_min, 6)
        self.assertEqual(cfg_custom.card_progress_step_pct, 25)

        cfg_clamped = NotifyConfig.from_dict(
            {"edit_global_per_min": 0, "card_progress_step_pct": 999}
        )
        self.assertEqual(cfg_clamped.edit_global_per_min, 1)
        self.assertEqual(cfg_clamped.card_progress_step_pct, 100)

    def test_token_bucket_sliding_window_rate_and_thread_safety(self):
        now = [1000.0]
        gate = GlobalEditGate(max_per_min=10, window_sec=60.0, clock=lambda: now[0])

        # First 10 edits in 60s for chat 1433424589 succeed
        for _ in range(10):
            self.assertFalse(gate.should_skip_edit(1433424589))
            self.assertTrue(gate.try_acquire(1433424589))
            now[0] += 1.0

        # 11th..15th within 60s are blocked
        for _ in range(5):
            self.assertTrue(gate.should_skip_edit(1433424589))
            self.assertFalse(gate.try_acquire(1433424589))

        # Separate chat still has full 10-edit sliding window budget
        self.assertFalse(gate.should_skip_edit(999999))
        self.assertTrue(gate.try_acquire(999999))

        # Advance past first timestamp (1000.0 + 60.1) -> 1 slot frees up
        now[0] = 1060.1
        self.assertFalse(gate.should_skip_edit(1433424589))
        self.assertTrue(gate.try_acquire(1433424589))
        self.assertTrue(gate.should_skip_edit(1433424589))

        # Advance past all previous timestamps -> full 10 slots available again
        now[0] = 1200.0
        snap = gate.get_snapshot(1433424589)
        self.assertEqual(snap["used_in_window"], 0)
        self.assertEqual(snap["remaining_budget"], 10)

        # Thread safety: 20 concurrent threads trying to acquire from a 10-slot budget
        acquired_count = [0]
        cnt_lock = threading.Lock()

        def _worker():
            if gate.try_acquire(777777):
                with cnt_lock:
                    acquired_count[0] += 1

        threads = [threading.Thread(target=_worker) for _ in range(20)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(acquired_count[0], 10)

    def test_global_flood_suppression_across_all_paths(self):
        async def _run():
            now = [2000.0]
            bot = _FakeBotClient()
            gate = GlobalEditGate(max_per_min=10, clock=lambda: now[0])
            propagated: List[int] = []
            notifier = TaskNotifier(
                edit_gate=gate,
                clock=lambda: now[0],
                flood_wait_hook=lambda sec, _r: propagated.append(sec),
            )
            pin_mgr = ThrottlePinManager(
                PinStatusConfig(keep_after_recover_sec=60),
                edit_gate=gate,
                clock=lambda: now[0],
            )

            # Create 5 concurrent tasks matching the incident
            nodes = [
                _FakeNode(bot=bot, task_id=100 + i, task_id_display=f"1207-{115 + i}")
                for i in range(5)
            ]
            for n in nodes:
                await notifier.send_initial_card(bot, 1433424589, n, TaskPhase.QUEUED)

            # Pin silent status card before flood hits
            act_pin = await pin_mgr.sync_state(
                bot,
                1433424589,
                flood_snapshot=_flood_snap(active=False),
                throttle_snapshot=_silent_snap(active=True),
            )
            self.assertEqual(act_pin, "pinned")
            self.assertEqual(len(bot.edited), 0)

            # Task 0 hits EditMessage FloodWait 7857s -> sets global gate until now + 7858
            bot.edit_side_effects.append(FloodWait(7857))
            ok0 = await notifier.refresh_task_card(
                nodes[0],
                download_result=_dl_snap(nodes[0].task_id, nodes[0].task_id_display, 20),
                failed_downloads=[],
            )
            self.assertFalse(ok0)
            self.assertTrue(gate.is_flood_active())
            self.assertAlmostEqual(gate.flood_until, 2000.0 + 7857.0 + 1.0, places=3)
            self.assertEqual(propagated, [7857])

            # During the entire 7857s punishment window:
            # 1) Tasks 1..4 MUST NOT call edit_message_text (neither normal nor force=True)
            now[0] += 5.0
            for n in nodes[1:]:
                self.assertFalse(
                    await notifier.refresh_task_card(
                        n,
                        force=True,
                        download_result=_dl_snap(n.task_id, n.task_id_display, 25),
                        failed_downloads=[],
                    )
                )
                self.assertFalse(await notifier.on_progress(n, force=True))

            # 2) pin_status upgrade (silent -> flood) MUST NOT call edit_message_text
            act_up = await pin_mgr.sync_state(
                bot,
                1433424589,
                flood_snapshot=_flood_snap(active=True, remaining=7852.0, wait_seconds=7857.0),
                throttle_snapshot=_silent_snap(active=True),
            )
            self.assertEqual(act_up, "noop")

            # 3) Direct edit_html (e.g. /stop panel or forward error card) MUST NOT call TG
            res_direct = await edit_html(
                bot,
                1433424589,
                nodes[0].reply_message_id,
                "error card",
                edit_gate=gate,
            )
            self.assertIsNone(res_direct)

            # Confirm ZERO successful edits occurred during the flood window
            self.assertEqual(len(bot.edited), 0)

            # 4) Sending a NEW message (send_html) is NOT blocked by EditMessage gate
            sent_before = len(bot.sent)
            sent_new = await send_html(bot, 1433424589, "new alert message")
            self.assertIsNotNone(sent_new)
            self.assertEqual(len(bot.sent), sent_before + 1)

            # 5) After flood expires (now > flood_until), edits resume automatically
            now[0] = 2000.0 + 7859.0
            self.assertFalse(gate.is_flood_active())
            ok_after = await notifier.refresh_task_card(
                nodes[1],
                download_result=_dl_snap(nodes[1].task_id, nodes[1].task_id_display, 30),
                failed_downloads=[],
            )
            self.assertTrue(ok_after)
            self.assertEqual(len(bot.edited), 1)
            self.assertEqual(nodes[1].next_edit_pct, 40)

        asyncio.run(_run())

    def test_pin_post_flood_self_healing_with_fake_timer(self):
        async def _run():
            now = [5000.0]
            bot = _FakeBotClient()
            gate = GlobalEditGate(max_per_min=10, clock=lambda: now[0])
            sleeps: List[Dict[str, Any]] = []

            async def _fake_sleep(delay: float):
                ev = asyncio.Event()
                sleeps.append({"delay": delay, "event": ev})
                await ev.wait()

            pin_mgr = ThrottlePinManager(
                PinStatusConfig(keep_after_recover_sec=60, delete_on_recover=True),
                edit_gate=gate,
                clock=lambda: now[0],
                sleep_fn=_fake_sleep,
            )

            # 1) Enter silent throttle -> pin msg
            act1 = await pin_mgr.sync_state(
                bot,
                1433424589,
                flood_snapshot=_flood_snap(active=False),
                throttle_snapshot=_silent_snap(active=True),
            )
            self.assertEqual(act1, "pinned")
            pin_mid = pin_mgr.pinned_msg_id

            # 2) Global EditMessage FloodWait 120s starts
            gate.note_flood_wait(120, "edit_message FloodWait 120s", chat_id=1433424589)

            # 3) Recovery arrives while flood still has 101s left -> deferred (0 TG calls!)
            now[0] += 20.0
            act_rec = await pin_mgr.sync_state(
                bot,
                1433424589,
                flood_snapshot=_flood_snap(active=False),
                throttle_snapshot=_silent_snap(active=False),
                exit_avg_kbps=350.0,
            )
            self.assertEqual(act_rec, "deferred")
            self.assertIsNotNone(pin_mgr.pending_action)
            self.assertEqual(pin_mgr.pending_action["kind"], "recover")
            self.assertEqual(len(bot.edited), 0)
            self.assertEqual(len(bot.unpinned), 0)
            await asyncio.sleep(0)  # let one-shot task reach fake_sleep
            self.assertEqual(len(sleeps), 1)
            self.assertAlmostEqual(sleeps[0]["delay"], 102.0, places=1)

            # Repeated 5s ticks during flood MUST NOT create extra timers or hit TG
            for _ in range(5):
                now[0] += 5.0
                act_tick = await pin_mgr.sync_state(
                    bot,
                    1433424589,
                    flood_snapshot=_flood_snap(active=False),
                    throttle_snapshot=_silent_snap(active=False),
                )
                self.assertEqual(act_tick, "deferred")
            await asyncio.sleep(0)
            self.assertEqual(len(sleeps), 1, "Must remain a single one-shot timer (no periodic polling)")
            self.assertEqual(len(bot.edited), 0)
            self.assertEqual(len(bot.unpinned), 0)

            # 4) Flood expires -> release fake timer -> one-shot self-healing executes!
            pending_task = pin_mgr._pending_action_task
            self.assertIsNotNone(pending_task)
            now[0] = 5000.0 + 122.0
            sleeps[0]["event"].set()
            await pending_task
            await asyncio.sleep(0)

            self.assertIsNone(pin_mgr.pending_action)
            self.assertEqual(pin_mgr.phase, "recovering")
            self.assertEqual(len(bot.edited), 1)
            self.assertEqual(bot.edited[0]["message_id"], pin_mid)
            self.assertIn("已恢复", bot.edited[0]["text"])
            self.assertEqual(len(sleeps), 2)
            self.assertEqual(sleeps[1]["delay"], 60)

            # 5) Cleanup timer expires -> unpin + delete -> zero stale pin left!
            recover_task = pin_mgr._recover_task
            self.assertIsNotNone(recover_task)
            now[0] += 60.0
            sleeps[1]["event"].set()
            await recover_task
            self.assertEqual(pin_mgr.phase, "idle")
            self.assertEqual(pin_mgr.pinned_msg_id, 0)
            self.assertEqual(len(bot.unpinned), 1)
            self.assertEqual(bot.unpinned[0]["message_id"], pin_mid)
            self.assertEqual(len(bot.deleted), 1)

            # 6) Re-entering throttle cancels pending_action before it fires
            sleeps.clear()
            await pin_mgr.sync_state(
                bot,
                1433424589,
                flood_snapshot=_flood_snap(active=False),
                throttle_snapshot=_silent_snap(active=True),
            )
            new_mid = pin_mgr.pinned_msg_id
            gate.note_flood_wait(90, "edit_message FloodWait 90s", chat_id=1433424589)
            act_def = await pin_mgr.sync_state(
                bot,
                1433424589,
                flood_snapshot=_flood_snap(active=False),
                throttle_snapshot=_silent_snap(active=False),
                action_hint="idle_reset",
            )
            self.assertEqual(act_def, "deferred")
            self.assertIsNotNone(pin_mgr.pending_action)
            await asyncio.sleep(0)

            await pin_mgr.sync_state(
                bot,
                1433424589,
                flood_snapshot=_flood_snap(active=False),
                throttle_snapshot=_silent_snap(active=True),
            )
            self.assertIsNone(pin_mgr.pending_action)
            self.assertEqual(pin_mgr.pinned_msg_id, new_mid)
            if sleeps:
                sleeps[-1]["event"].set()
            await asyncio.sleep(0)
            self.assertEqual(len(bot.unpinned), 1, "Cancelled pending_action must not unpin active card")

        asyncio.run(_run())

    def test_notify_20pct_threshold_stage_events_no_keepalive_and_shared_budget(self):
        async def _run():
            now = [10000.0]
            bot = _FakeBotClient()
            gate = GlobalEditGate(max_per_min=10, clock=lambda: now[0])
            notifier = TaskNotifier(edit_gate=gate, clock=lambda: now[0])

            # --- Part A: Single-task 20% threshold + stage events + ZERO periodic keepalive ---
            node = _FakeNode(bot=bot, task_id=501, task_id_display="1207-201")
            await notifier.send_initial_card(bot, 1433424589, node, TaskPhase.QUEUED)
            self.assertEqual(node.next_edit_pct, 20)

            # Stage change QUEUED -> RUNNING (0%) edits immediately once
            self.assertTrue(
                await notifier.refresh_task_card(
                    node, download_result=_dl_snap(501, "1207-201", 0, speed=100 * 1024), failed_downloads=[]
                )
            )
            self.assertEqual(len(bot.edited), 1)
            self.assertEqual(node.next_edit_pct, 20)

            # Progress 1%..19% over 1,800s (30 min!) with fluctuating speed -> ZERO edits (NO periodic keepalive!)
            for pct in range(1, 20):
                now[0] += 90.0
                ok = await notifier.refresh_task_card(
                    node,
                    download_result=_dl_snap(501, "1207-201", pct, speed=(80 + pct * 3) * 1024),
                    failed_downloads=[],
                )
                self.assertFalse(ok, f"Must not edit at {pct}% (< next_edit_pct=20)")
            self.assertEqual(len(bot.edited), 1)

            # Crossing 20% -> edits immediately (even 1s later, NO time throttling!), next_edit_pct -> 40
            now[0] += 1.0
            self.assertTrue(
                await notifier.refresh_task_card(
                    node, download_result=_dl_snap(501, "1207-201", 20, speed=110 * 1024), failed_downloads=[]
                )
            )
            self.assertEqual(len(bot.edited), 2)
            self.assertIn("20%", bot.edited[-1]["text"])
            self.assertEqual(node.next_edit_pct, 40)

            # Pause & Resume at 35% -> key events edit once each; next_edit_pct stays 40 (no redundant edit at 36%)
            now[0] += 10.0
            self.assertTrue(
                await notifier.refresh_task_card(
                    node,
                    force=True,
                    force_phase=TaskPhase.PAUSED,
                    is_paused=True,
                    download_result=_dl_snap(501, "1207-201", 35),
                    failed_downloads=[],
                )
            )
            self.assertEqual(len(bot.edited), 3)
            self.assertEqual(node.next_edit_pct, 40)

            now[0] += 10.0
            self.assertTrue(
                await notifier.refresh_task_card(
                    node,
                    force=True,
                    force_phase=None,
                    is_paused=False,
                    download_result=_dl_snap(501, "1207-201", 35),
                    failed_downloads=[],
                )
            )
            self.assertEqual(len(bot.edited), 4)
            self.assertEqual(node.next_edit_pct, 40)

            # 36%..39% after resume -> SKIP
            self.assertFalse(
                await notifier.refresh_task_card(
                    node, download_result=_dl_snap(501, "1207-201", 39), failed_downloads=[]
                )
            )
            self.assertEqual(len(bot.edited), 4)

            # Jump from 39% -> 65% (crosses both 40% and 60%) -> edits ONCE, next_edit_pct -> 80
            now[0] += 1.0
            self.assertTrue(
                await notifier.refresh_task_card(
                    node, download_result=_dl_snap(501, "1207-201", 65), failed_downloads=[]
                )
            )
            self.assertEqual(len(bot.edited), 5)
            self.assertEqual(node.next_edit_pct, 80)

            # Stage transition RUNNING -> UPLOADING resets next_edit_pct to 20 for upload progress
            node.upload_stat_dict[42] = types.SimpleNamespace(
                file_name="video_501.mp4", total_size=1000, upload_size=50, upload_speed=500 * 1024
            )
            self.assertTrue(
                await notifier.refresh_task_card(node, download_result={}, failed_downloads=[])
            )
            self.assertEqual(len(bot.edited), 6)
            self.assertEqual(node.next_edit_pct, 20)
            # Upload 15% -> SKIP; Upload 25% -> EDIT (next_edit_pct -> 40)
            node.upload_stat_dict[42].upload_size = 150
            self.assertFalse(
                await notifier.refresh_task_card(node, download_result={}, failed_downloads=[])
            )
            node.upload_stat_dict[42].upload_size = 250
            self.assertTrue(
                await notifier.refresh_task_card(node, download_result={}, failed_downloads=[])
            )
            self.assertEqual(len(bot.edited), 7)
            self.assertEqual(node.next_edit_pct, 40)

            # --- Part B: GlobalEditGate backstop skips overflow without advancing next_edit_pct ---
            now[0] = 20000.0
            gate.reset()
            gate.configure(max_per_min=4)
            bot.edited.clear()
            tasks = [
                _FakeNode(bot=bot, task_id=600 + i, task_id_display=f"1207-30{i}")
                for i in range(5)
            ]
            for t in tasks:
                await notifier.send_initial_card(bot, 1433424589, t, TaskPhase.QUEUED)

            # All 5 cross to RUNNING at t=20000 -> first 4 succeed, 5th skipped by global budget
            results = []
            for t in tasks:
                ok = await notifier.refresh_task_card(
                    t,
                    download_result=_dl_snap(t.task_id, t.task_id_display, 20, msg_id=str(t.task_id)),
                    failed_downloads=[],
                )
                results.append(ok)
            self.assertEqual(results, [True, True, True, True, False])
            self.assertEqual(len(bot.edited), 4)
            # 5th task's next_edit_pct was NOT advanced; once window refills after 61s, it updates cleanly!
            self.assertEqual(tasks[4].next_edit_pct, 20)
            now[0] += 61.0
            ok5_later = await notifier.refresh_task_card(
                tasks[4],
                download_result=_dl_snap(tasks[4].task_id, tasks[4].task_id_display, 25, msg_id=str(tasks[4].task_id)),
                failed_downloads=[],
            )
            self.assertTrue(ok5_later)
            self.assertEqual(tasks[4].next_edit_pct, 40)

        asyncio.run(_run())

    def test_terminal_card_respects_long_flood_without_120s_hammering(self):
        async def _run():
            now = [30000.0]
            slept: List[float] = []
            bot = _FakeBotClient()
            gate = GlobalEditGate(max_per_min=10, clock=lambda: now[0])

            async def _fake_sleep(sec: float):
                slept.append(sec)
                now[0] += sec

            notifier = TaskNotifier(edit_gate=gate, clock=lambda: now[0], sleep_fn=_fake_sleep)
            node = _FakeNode(bot=bot, task_id=701, task_id_display="1207-401")
            await notifier.send_initial_card(bot, 1433424589, node, TaskPhase.RUNNING)

            # Active 7857s global EditMessage FloodWait
            gate.note_flood_wait(7857, "edit_message FloodWait 7857s", chat_id=1433424589)

            # Task completes during the 7857s flood
            node.success_download_task = 1
            node.total_download_task = 1
            ok = await notifier.refresh_task_card(
                node, force=True, download_result={}, failed_downloads=[]
            )
            self.assertFalse(ok)
            self.assertEqual(len(bot.edited), 0, "Must NOT hit TG during active FloodWait")

            # Wait for pending final delivery -> must wait FULL ~7859s, NOT 120s!
            await notifier.flush_pending_finals()
            self.assertEqual(len(slept), 1)
            self.assertGreaterEqual(slept[0], 7858.0)
            self.assertTrue(node.final_notified)
            self.assertEqual(len(bot.edited), 1)
            self.assertIn("下载完成", bot.edited[0]["text"])

        asyncio.run(_run())

    def test_forward_ack_reuse_and_error_card_skip_without_retry(self):
        async def _run():
            now = [40000.0]
            bot = _FakeBotClient()
            gate = GlobalEditGate(max_per_min=10, clock=lambda: now[0])
            notifier = TaskNotifier(edit_gate=gate, clock=lambda: now[0])

            # 1) Ack card sent (send_html allowed), then EditMessage FloodWait 6854s hits
            ack_msg = await send_html(bot, 1433424589, "⏳ 正在解析转发消息...")
            gate.note_flood_wait(6854, "edit_message FloodWait 6854s", chat_id=1433424589)

            # 2) send_initial_card(existing_message=ack_msg) skips edit gracefully (no crash, 0 TG edits)
            node = _FakeNode(bot=bot, task_id=801, task_id_display="1207-501")
            sent = await notifier.send_initial_card(
                bot,
                1433424589,
                node,
                TaskPhase.QUEUED,
                existing_message=ack_msg,
            )
            self.assertIs(sent, ack_msg)
            self.assertEqual(node.reply_message_id, ack_msg.id)
            self.assertEqual(node.last_edit_msg, "")
            self.assertEqual(len(bot.edited), 0)

            # 3) Forward error card edit goes through gate -> skipped immediately with NO retry!
            err_text = render_storage_error(RuntimeError("boom"))
            if not gate.should_skip_edit(1433424589, consume=True):
                await edit_html(bot, 1433424589, ack_msg.id, err_text, use_gate=False, edit_gate=gate)
            self.assertEqual(len(bot.edited), 0)

            # Direct edit_html with default use_gate=True also skips cleanly
            res = await edit_html(bot, 1433424589, ack_msg.id, err_text, edit_gate=gate)
            self.assertIsNone(res)
            self.assertEqual(len(bot.edited), 0)

            # 4) Fresh 420 outside flood -> records global flood, no retry
            now[0] += 7000.0
            self.assertFalse(gate.is_flood_active())
            bot.edit_side_effects.append(FloodWait(6854))
            with self.assertRaises(FloodWait):
                await edit_html(bot, 1433424589, ack_msg.id, err_text, edit_gate=gate)
            self.assertTrue(gate.is_flood_active())
            self.assertAlmostEqual(gate.flood_remaining(), 6855.0, places=1)
            self.assertEqual(len(bot.edited), 0)

        asyncio.run(_run())

    def test_simulation_5_tasks_1s_callbacks_3_hours_virtual_duration(self):
        """模拟测试：5 任务 × 每 1s 进度回调 × 3 小时虚拟时长（54,000 次回调）。

        断言：
        1. 实际 EditMessage 次数严格等于 每任务每 20% 台阶一次 + 关键事件次数（总量 << 100）；
        2. 30 分钟纯卡顿/零进度窗口内编辑次数为 0（彻底无周期保活）；
        3. 输出全部 180 分钟的每分钟 edit 频率分布统计，且峰值落于 0~3/min 量级。
        """
        async def _run():
            duration_sec = 3 * 3600  # 10,800s = 180 min
            base_ts = 100000.0
            now = [base_ts]
            bot = _FakeBotClient()
            gate = GlobalEditGate(max_per_min=10, clock=lambda: now[0])
            notifier = TaskNotifier(edit_gate=gate, clock=lambda: now[0])

            # 5 concurrent tasks with staggered start offsets (0s, 130s, 260s, 390s, 520s)
            # and realistic download durations (~9000..9600s) + a 1800s (30 min) stall plateau
            # where speed jitters every second while pct does NOT advance.
            task_specs = [
                {"id": 901, "did": "1207-115", "start": 0, "dl_dur": 10200},
                {"id": 902, "did": "1207-114", "start": 75, "dl_dur": 10350},
                {"id": 903, "did": "1207-113", "start": 150, "dl_dur": 10480},
                {"id": 904, "did": "1207-122", "start": 225, "dl_dur": 10250},
                {"id": 905, "did": "1207-119", "start": 300, "dl_dur": 10450},
            ]
            # Inject 1 explicit pause+resume key event on task 0 at t=4000 / t=4600
            pause_t = 4000
            resume_t = 4600
            # Global stall plateau window [2500s, 4300s): 30 min zero progress, fluctuating speed
            stall_start = 2500
            stall_end = 4300

            nodes: List[_FakeNode] = []
            for spec in task_specs:
                n = _FakeNode(bot=bot, task_id=spec["id"], task_id_display=spec["did"])
                await notifier.send_initial_card(bot, 1433424589, n, TaskPhase.QUEUED)
                nodes.append(n)

            edit_timestamps: List[float] = []
            per_task_edits: Dict[str, int] = {s["did"]: 0 for s in task_specs}
            total_callbacks = 0
            stall_window_progress_edits = 0

            # Precompute active download progress (0..99%) per task excluding stall window
            effective_elapsed = [0 for _ in task_specs]
            completed = [False for _ in task_specs]

            for sec in range(duration_sec):
                now[0] = base_ts + sec
                in_stall = stall_start <= sec < stall_end

                for idx, (spec, node) in enumerate(zip(task_specs, nodes)):
                    if completed[idx]:
                        continue
                    if sec < spec["start"]:
                        continue

                    # Key event: pause / resume on task 0
                    if idx == 0 and sec == pause_t:
                        cur_pct = min(99, int(effective_elapsed[idx] * 100 / (spec["dl_dur"] - (stall_end - stall_start))))
                        ok = await notifier.refresh_task_card(
                            node,
                            force=True,
                            force_phase=TaskPhase.PAUSED,
                            is_paused=True,
                            download_result=_dl_snap(spec["id"], spec["did"], cur_pct, msg_id=str(spec["id"])),
                            failed_downloads=[],
                        )
                        self.assertTrue(ok)
                        edit_timestamps.append(now[0])
                        per_task_edits[spec["did"]] += 1
                        continue
                    if idx == 0 and sec == resume_t:
                        cur_pct = min(99, int(effective_elapsed[idx] * 100 / (spec["dl_dur"] - (stall_end - stall_start))))
                        ok = await notifier.refresh_task_card(
                            node,
                            force=True,
                            force_phase=None,
                            is_paused=False,
                            download_result=_dl_snap(spec["id"], spec["did"], cur_pct, msg_id=str(spec["id"])),
                            failed_downloads=[],
                        )
                        self.assertTrue(ok)
                        edit_timestamps.append(now[0])
                        per_task_edits[spec["did"]] += 1
                        continue
                    if idx == 0 and pause_t < sec < resume_t:
                        continue

                    if not in_stall:
                        effective_elapsed[idx] += 1

                    active_budget = spec["dl_dur"] - (stall_end - stall_start)
                    if idx == 0:
                        # Task 0 also paused 300s after stall_end
                        active_budget -= (resume_t - stall_end)

                    if effective_elapsed[idx] >= active_budget:
                        # Terminal event: COMPLETED
                        node.success_download_task = 1
                        node.total_download_task = 1
                        ok = await notifier.refresh_task_card(
                            node,
                            force=True,
                            download_result={},
                            failed_downloads=[],
                        )
                        self.assertTrue(ok)
                        completed[idx] = True
                        edit_timestamps.append(now[0])
                        per_task_edits[spec["did"]] += 1
                        continue

                    pct = min(99, int(effective_elapsed[idx] * 100 / active_budget))
                    total_callbacks += 1

                    # Simulate O(1) on_progress pre-filter + full refresh_task_card when crossing threshold
                    # or phase != running
                    if node.phase == TaskPhase.RUNNING.value and pct < node.next_edit_pct:
                        # Still call real refresh_task_card every 60s even below threshold to prove
                        # refresh_task_card itself rejects non-threshold callbacks & has zero keepalive
                        if sec % 60 == 0:
                            ok = await notifier.refresh_task_card(
                                node,
                                download_result=_dl_snap(
                                    spec["id"],
                                    spec["did"],
                                    pct,
                                    speed=(100 + (sec % 25)) * 1024,
                                    msg_id=str(spec["id"]),
                                ),
                                failed_downloads=[],
                            )
                            self.assertFalse(ok)
                        continue

                    ok = await notifier.refresh_task_card(
                        node,
                        download_result=_dl_snap(
                            spec["id"],
                            spec["did"],
                            pct,
                            speed=(100 + (sec % 25)) * 1024,
                            msg_id=str(spec["id"]),
                        ),
                        failed_downloads=[],
                    )
                    if ok:
                        edit_timestamps.append(now[0])
                        per_task_edits[spec["did"]] += 1
                        if in_stall:
                            stall_window_progress_edits += 1

            # Ensure all 5 tasks completed
            self.assertTrue(all(completed), f"All 5 tasks should finish within 3h: {completed}")

            # Expected edits:
            # Each task: 1 (QUEUED->RUNNING) + 4 (20%, 40%, 60%, 80%) + 1 (COMPLETED) = 6 edits
            # Plus task 0 had 2 extra key events (PAUSE + RESUME) = 8 edits
            # Total expected = 8 + 6*4 = 32 edits!
            expected_total = 8 + 6 * 4
            actual_total = len(bot.edited)
            self.assertEqual(actual_total, expected_total)
            self.assertLess(actual_total, 100)
            self.assertEqual(stall_window_progress_edits, 0, "Zero progress edits allowed during 30m stall")

            # Per-minute frequency statistics across all 180 virtual minutes
            per_min_counts = [0] * 180
            for ts in edit_timestamps:
                minute_idx = min(179, int((ts - base_ts) // 60))
                per_min_counts[minute_idx] += 1

            max_per_min = max(per_min_counts)
            avg_per_min = actual_total / 180.0
            dist = dict(sorted(Counter(per_min_counts).items()))
            print(
                f"\n[3h Simulation Stats] tasks=5 duration=180min callbacks={total_callbacks} "
                f"total_edits={actual_total} per_task={per_task_edits} "
                f"avg={avg_per_min:.3f}/min max={max_per_min}/min distribution={dist}"
            )
            self.assertLessEqual(max_per_min, 3, f"Per-minute peak must stay in 0~3/min range, got {max_per_min}")

        asyncio.run(_run())


if __name__ == "__main__":
    unittest.main(verbosity=2)
