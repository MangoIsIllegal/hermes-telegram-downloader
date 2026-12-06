#!/usr/bin/env python3
"""Comprehensive regression & simulation suite for tgdown Rate-Limit V2 (T1-T14).

Verifies:
- Single-level global state machine (NORMAL <-> THROTTLED)
- O(1) 120x1s global byte ring collection & active task tracking
- T1: User timeline replay (10:09-10:36 Scenario A = 0 alerts; Scenario B = 1 enter + 1 recover)
- T2: 1-2s burst (680 KB/s instant) + 23.5s zero stall -> enters once, bursts don't false-recover
- T3: Deep stall (0 B/s for 90s) -> enters at t=110s (20s warmup + 90s stall)
- T4: Pyrogram sleep_threshold=30s hidden wait -> 0 false alarms
- T5: Multi-task aggregation (2x150 KB/s normal vs 2x30 KB/s throttled)
- T6: Fast sibling + slow task -> global aggregate stays NORMAL
- T7: Single-task strict validation (<50 KB/s AND 10s zero-bucket ratio >= 50%)
- T8: Small-file storm (<5 MB) -> 0 false alarms
- T9: Placeholder end_time=now & 150 MB resume offset spike guard
- T10: Pause / global pause / idle queue grace (<300s retain vs >=300s silent reset)
- T11: Single-file SuccessDownload never triggers silent-throttle recovery
- T12: FloodWait 420 (<=30s silent, >30s global notify, priority & freeze, post-end grace),
       TimeoutError (single silent, consecutive=3 network anomaly, never pollutes _unified_flood_wait),
       and _maybe_reconnect_client() False return when below threshold
- T13: Process restart + default config (shadow_mode=False) + shadow_mode=True toggle
- T14: WebUI /get_flood_wait contract, dynamic banner (no hardcoded 200 KB/s), & O(1) performance
"""

from __future__ import annotations

import asyncio
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from module.app import Application, TaskNode
import module.download_stat as ds
from module.notify import (
    ThrottleNotifier,
    render_flood_recovered,
    render_silent_throttle_enter,
    render_silent_throttle_recovered,
    render_throttle_flood,
    render_throttle_timeout,
)
import module.pyrogram_extension as pe
from module.storage import init_storage, shutdown_storage
from module.throttle import GlobalThrottleState, RateLimitConfig, global_throttle_state


class _FakeBot:
    def __init__(self):
        self.sent = []

    async def send_message(self, chat_id, text, **kwargs):
        msg_id = 1000 + len(self.sent) + 1
        self.sent.append({"chat_id": chat_id, "text": text, "kwargs": kwargs, "id": msg_id})
        return SimpleNamespace(id=msg_id)

    def stop_transmission(self):
        pass


class _SimHarness:
    """Deterministic virtual-clock driver pairing GlobalThrottleState + ThrottleNotifier."""

    def __init__(self, config: RateLimitConfig | None = None, start_time: float = 0.0):
        self.now = float(start_time)
        self.bot = _FakeBot()
        self.chat_id = 9001
        self.state = GlobalThrottleState(config or RateLimitConfig(), clock=lambda: self.now)
        self.notifier = ThrottleNotifier(
            flood_wait_notify_min_sec=self.state.config.flood_wait_notify_min_sec,
            clock=lambda: self.now,
        )

    async def tick(self, *, flood_active: bool = False, global_paused: bool = False):
        if not flood_active and self.notifier.flood_active:
            await self.notifier.notify_flood_recovered_if_active(self.bot, self.chat_id)

        dec = self.state.evaluate(
            self.now,
            flood_active=flood_active,
            global_paused=global_paused,
        )
        if dec.action == "idle_reset":
            self.notifier.clear_silent_state()
        elif dec.action == "enter" and dec.should_notify:
            sent = await self.notifier.notify_silent_enter(
                self.bot,
                self.chat_id,
                trigger_reason=dec.trigger_reason,
                avg_kbps=dec.avg_kbps,
                window_bytes=dec.window_bytes,
                window_sec=dec.window_sec,
                no_progress_sec=dec.no_progress_sec,
                active_tasks=dec.active_tasks,
            )
            if sent:
                self.state.mark_enter_notified(now=self.now)
        elif dec.action == "exit" and dec.should_notify:
            await self.notifier.notify_silent_recovered(
                self.bot,
                self.chat_id,
                avg_kbps=dec.avg_kbps,
                window_bytes=dec.window_bytes,
                window_sec=dec.window_sec,
            )
        elif dec.action == "exit":
            self.notifier.clear_silent_state()
        return dec


class TestRateLimitV2(unittest.TestCase):
    def setUp(self):
        self._orig_fw = dict(pe._unified_flood_wait)
        self._orig_nb = dict(pe._network_backoff)
        pe._unified_flood_wait["until"] = 0.0
        pe._unified_flood_wait["reason"] = ""
        pe._network_backoff["until"] = 0.0
        pe._network_backoff["reason"] = ""
        pe._network_backoff["consecutive_timeouts"] = 0
        pe._network_backoff["last_timeout_at"] = 0.0
        global_throttle_state.configure(RateLimitConfig())
        global_throttle_state.reset()

    def tearDown(self):
        pe._unified_flood_wait.update(self._orig_fw)
        pe._network_backoff.update(self._orig_nb)
        global_throttle_state.configure(RateLimitConfig())
        global_throttle_state.reset()

    # ------------------------------------------------------------------
    # T1: User timeline replay (10:09 - 10:36 = 1620s)
    # ------------------------------------------------------------------
    def test_t1_user_timeline_replay_scenario_a_and_b(self):
        async def _run():
            # Scenario A: normal slow-proxy fluctuation 130-230 KB/s + small completions + 2m queue gap => 0 alerts
            sim_a = _SimHarness(start_time=0.0)
            total_bytes = 500 * 1024 * 1024
            down = 0
            sim_a.state.register_active_task("c_1", task_id="1", total_size=total_bytes, now=0.0, explicit_offset=True)
            for t in range(1, 1621):
                sim_a.now = float(t)
                # 10:15-10:17 (t=360..480) queue empty for 2m
                if t == 360:
                    sim_a.state.unregister_task("c_1")
                elif t == 480:
                    down = 0
                    sim_a.state.register_active_task("c_2", task_id="2", total_size=total_bytes, now=float(t), explicit_offset=True)
                elif t < 360 or t > 480:
                    # Oscillate between 130 KB/s and 230 KB/s in 1 MB chunks (~5-7s per chunk)
                    rate_kbps = 130 if (t // 60) % 2 == 0 else 230
                    chunk_interval = max(1, int(round(1024 / rate_kbps)))
                    if t % chunk_interval == 0:
                        down += 1024 * 1024
                        key = "c_1" if t < 360 else "c_2"
                        sim_a.state.record_bytes(key, down, total_bytes, task_id=key, now=float(t))
                if t % 5 == 0:
                    await sim_a.tick()
            self.assertEqual(len(sim_a.bot.sent), 0, "Scenario A (130-230 KB/s normal fluctuation) MUST emit 0 alerts")
            self.assertFalse(sim_a.state.throttled)

            # Scenario B: real silent throttle 10:09-10:34 (35 KB/s pulse+stall),
            # 10:12 single file completes, 10:15-10:17 queue empty 2m (<300s),
            # 10:34 recovers to 400 KB/s, 10:36 brief 30s jitter => strictly 1 enter + 1 recover = 2 messages
            sim_b = _SimHarness(start_time=0.0)
            fsize = 400 * 1024 * 1024
            active_key = "c_10"
            down_b = 0
            sim_b.state.register_active_task(active_key, task_id="10", total_size=fsize, now=0.0, explicit_offset=True)
            for t in range(1, 1750):
                sim_b.now = float(t)
                if t == 180:
                    # 10:12 single file completes, another starts immediately
                    sim_b.state.unregister_task(active_key)
                    active_key = "c_11"
                    down_b = 0
                    sim_b.state.register_active_task(active_key, task_id="11", total_size=fsize, now=float(t), explicit_offset=True)
                elif t == 360:
                    # 10:15 queue empty for 2 minutes
                    sim_b.state.unregister_task(active_key)
                    active_key = ""
                elif t == 480:
                    # 10:17 new throttled task starts
                    active_key = "c_12"
                    down_b = 0
                    sim_b.state.register_active_task(active_key, task_id="12", total_size=fsize, now=float(t), explicit_offset=True)

                if active_key:
                    if t < 1500:
                        # 10:09-10:34 silent throttle: 1 MB every 29s (~35 KB/s)
                        if t % 29 == 0:
                            down_b += 1024 * 1024
                            sim_b.state.record_bytes(active_key, down_b, fsize, task_id=active_key, now=float(t))
                    elif t < 1620:
                        # 10:34-10:36 genuine recovery: 400 KB/s (400 KB/s steady)
                        down_b += 400 * 1024
                        sim_b.state.record_bytes(active_key, down_b, fsize, task_id=active_key, now=float(t))
                    elif t < 1650:
                        # 10:36 brief 30s jitter
                        pass
                    else:
                        down_b += 300 * 1024
                        sim_b.state.record_bytes(active_key, down_b, fsize, task_id=active_key, now=float(t))

                if t % 5 == 0:
                    await sim_b.tick()

            self.assertEqual(len(sim_b.bot.sent), 2, f"Expected strictly 1 enter + 1 recover, got: {sim_b.bot.sent}")
            self.assertIn("全局下载进入静默限速", sim_b.bot.sent[0]["text"])
            self.assertIn("全局限速已恢复", sim_b.bot.sent[1]["text"])
            # Must NOT contain single-task IDs or filenames
            self.assertNotIn("c_10", sim_b.bot.sent[0]["text"])
            self.assertNotIn("任务 #", sim_b.bot.sent[0]["text"])
            self.assertNotIn("任务 #", sim_b.bot.sent[1]["text"])

        asyncio.run(_run())

    # ------------------------------------------------------------------
    # T2: 1-2s short burst (680 KB/s instant) + 23.5s zero stall
    # ------------------------------------------------------------------
    def test_t2_short_burst_plus_long_zero_stall(self):
        async def _run():
            sim = _SimHarness(start_time=0.0)
            fsize = 200 * 1024 * 1024
            down = 0
            sim.state.register_active_task("c_1", task_id="1", total_size=fsize, now=0.0, explicit_offset=True)

            entered_at = None
            recovered_at = None
            for t in range(1, 720):
                sim.now = float(t)
                if t <= 140:
                    # 1 MB every 25s (t=25,50,75,100,125) => 5 MB / 120s = 42.7 KB/s, zero_ratio = 7/12 (58%)
                    if t in (25, 50, 75, 100, 125):
                        down += 1024 * 1024
                        sim.state.record_bytes("c_1", down, fsize, task_id="1", now=float(t))
                elif t < 600:
                    # Occasional 2 MB burst in 2s then 28s zero stall -> max 4 MB / 60s << 12 MB
                    cycle = (t - 140) % 30
                    if cycle in (1, 2):
                        down += 1024 * 1024
                        sim.state.record_bytes("c_1", down, fsize, task_id="1", now=float(t))
                else:
                    # Real recovery at t=600: steady 350 KB/s
                    down += 350 * 1024
                    sim.state.record_bytes("c_1", down, fsize, task_id="1", now=float(t))

                if t % 5 == 0:
                    dec = await sim.tick()
                    if dec.action == "enter":
                        entered_at = t
                    elif dec.action == "exit":
                        recovered_at = t

            self.assertEqual(entered_at, 140, f"Expected entry at t=140s, got {entered_at}")
            self.assertIsNotNone(recovered_at)
            self.assertGreaterEqual(recovered_at, 690)
            self.assertLessEqual(recovered_at, 705)
            self.assertEqual(len(sim.bot.sent), 2)
            # 30-min (1800s) cooldown is active after recovery
            self.assertGreaterEqual(sim.state.cooldown_until, recovered_at + 1800)

        asyncio.run(_run())

    # ------------------------------------------------------------------
    # T3: Deep stall (0 B/s for 90s)
    # ------------------------------------------------------------------
    def test_t3_zero_progress_90s_enters_directly(self):
        async def _run():
            sim = _SimHarness(start_time=0.0)
            sim.state.register_active_task("c_1", task_id="1", total_size=100 * 1024 * 1024, now=0.0, explicit_offset=True)

            entered_at = None
            reason = ""
            for t in range(5, 130, 5):
                sim.now = float(t)
                dec = await sim.tick()
                if dec.action == "enter":
                    entered_at = t
                    reason = dec.trigger_reason

            self.assertEqual(entered_at, 110, "Should enter at t=110s (20s warmup + 90s zero progress)")
            self.assertEqual(reason, "no_progress")
            self.assertEqual(len(sim.bot.sent), 1)
            self.assertIn("全局下载进入静默限速", sim.bot.sent[0]["text"])

        asyncio.run(_run())

    # ------------------------------------------------------------------
    # T4: Pyrogram sleep_threshold=30s hidden wait -> 0 false alarms
    # ------------------------------------------------------------------
    def test_t4_pyrogram_30s_hidden_sleep_no_false_alarm(self):
        async def _run():
            sim = _SimHarness(start_time=0.0)
            fsize = 200 * 1024 * 1024
            down = 0
            sim.state.register_active_task("c_1", task_id="1", total_size=fsize, now=0.0, explicit_offset=True)

            for t in range(1, 301):
                sim.now = float(t)
                # 35s hidden pause from t=100..135; normal 250 KB/s otherwise
                if not (100 <= t <= 135):
                    down += 250 * 1024
                    sim.state.record_bytes("c_1", down, fsize, task_id="1", now=float(t))
                if t % 5 == 0:
                    await sim.tick()

            self.assertFalse(sim.state.throttled)
            self.assertEqual(len(sim.bot.sent), 0)

        asyncio.run(_run())

    # ------------------------------------------------------------------
    # T5: Multi-task aggregation (2x150 KB/s normal vs 2x30 KB/s throttled)
    # ------------------------------------------------------------------
    def test_t5_multi_task_aggregation_normal_and_throttled(self):
        async def _run():
            # 2 tasks x 150 KB/s (1 MB chunk every 6.8s) -> 300 KB/s global -> NORMAL
            sim_ok = _SimHarness(start_time=0.0)
            fsize = 200 * 1024 * 1024
            d1 = d2 = 0
            sim_ok.state.register_active_task("c_1", task_id="1", total_size=fsize, now=0.0, explicit_offset=True)
            sim_ok.state.register_active_task("c_2", task_id="2", total_size=fsize, now=0.0, explicit_offset=True)
            for t in range(1, 241):
                sim_ok.now = float(t)
                if t % 7 == 0:
                    d1 += 1024 * 1024
                    sim_ok.state.record_bytes("c_1", d1, fsize, task_id="1", now=float(t))
                if (t + 3) % 7 == 0:
                    d2 += 1024 * 1024
                    sim_ok.state.record_bytes("c_2", d2, fsize, task_id="2", now=float(t))
                if t % 5 == 0:
                    await sim_ok.tick()
            self.assertFalse(sim_ok.state.throttled)
            self.assertEqual(len(sim_ok.bot.sent), 0)
            self.assertGreater(sim_ok.state.last_eval_avg_kbps, 250.0)

            # 2 tasks x 30 KB/s = 60 KB/s (< 80 KB/s multi-task threshold) -> THROTTLED
            sim_slow = _SimHarness(start_time=0.0)
            d1 = d2 = 0
            sim_slow.state.register_active_task("c_1", task_id="1", total_size=fsize, now=0.0, explicit_offset=True)
            sim_slow.state.register_active_task("c_2", task_id="2", total_size=fsize, now=0.0, explicit_offset=True)
            for t in range(1, 200):
                sim_slow.now = float(t)
                if t % 10 == 0:
                    d1 += 300 * 1024
                    d2 += 300 * 1024
                    sim_slow.state.record_bytes("c_1", d1, fsize, task_id="1", now=float(t))
                    sim_slow.state.record_bytes("c_2", d2, fsize, task_id="2", now=float(t))
                if t % 5 == 0:
                    await sim_slow.tick()
            self.assertTrue(sim_slow.state.throttled)
            self.assertEqual(len(sim_slow.bot.sent), 1)

        asyncio.run(_run())

    # ------------------------------------------------------------------
    # T6: Single slow task + fast sibling -> NORMAL
    # ------------------------------------------------------------------
    def test_t6_fast_sibling_absorbs_single_slow_task(self):
        async def _run():
            sim = _SimHarness(start_time=0.0)
            fsize = 300 * 1024 * 1024
            da = db = 0
            sim.state.register_active_task("c_a", task_id="a", total_size=fsize, now=0.0, explicit_offset=True)
            sim.state.register_active_task("c_b", task_id="b", total_size=fsize, now=0.0, explicit_offset=True)
            for t in range(1, 200):
                sim.now = float(t)
                da += 500 * 1024
                sim.state.record_bytes("c_a", da, fsize, task_id="a", now=float(t))
                if t % 20 == 0:
                    db += 400 * 1024
                    sim.state.record_bytes("c_b", db, fsize, task_id="b", now=float(t))
                if t % 5 == 0:
                    await sim.tick()
            self.assertFalse(sim.state.throttled)
            self.assertEqual(len(sim.bot.sent), 0)

        asyncio.run(_run())

    # ------------------------------------------------------------------
    # T7: Single-task strict dual-factor validation
    # ------------------------------------------------------------------
    def test_t7_single_task_strict_validation(self):
        async def _run():
            fsize = 200 * 1024 * 1024

            # 7a: Steady 70 KB/s single task -> NORMAL (> 50 KB/s)
            sim_70 = _SimHarness(start_time=0.0)
            down = 0
            sim_70.state.register_active_task("c_1", task_id="1", total_size=fsize, now=0.0, explicit_offset=True)
            for t in range(1, 200):
                sim_70.now = float(t)
                if t % 5 == 0:
                    down += 350 * 1024
                    sim_70.state.record_bytes("c_1", down, fsize, task_id="1", now=float(t))
                    await sim_70.tick()
            self.assertFalse(sim_70.state.throttled)

            # 7b: Steady 40 KB/s trickle every 5s (zero_ratio = 0% < 50%) -> NORMAL
            sim_trickle = _SimHarness(start_time=0.0)
            down = 0
            sim_trickle.state.register_active_task("c_1", task_id="1", total_size=fsize, now=0.0, explicit_offset=True)
            for t in range(1, 200):
                sim_trickle.now = float(t)
                if t % 5 == 0:
                    down += 200 * 1024
                    sim_trickle.state.record_bytes("c_1", down, fsize, task_id="1", now=float(t))
                    await sim_trickle.tick()
            self.assertFalse(sim_trickle.state.throttled, "Steady trickle with 0% zero-bucket ratio must NOT trigger single-task throttle")

            # 7c: Pulse+stall 35 KB/s (1 MB every 30s -> zero_ratio = 67% >= 50%) -> THROTTLED
            sim_pulse = _SimHarness(start_time=0.0)
            down = 0
            sim_pulse.state.register_active_task("c_1", task_id="1", total_size=fsize, now=0.0, explicit_offset=True)
            for t in range(1, 200):
                sim_pulse.now = float(t)
                if t % 30 == 0:
                    down += 1024 * 1024
                    sim_pulse.state.record_bytes("c_1", down, fsize, task_id="1", now=float(t))
                if t % 5 == 0:
                    await sim_pulse.tick()
            self.assertTrue(sim_pulse.state.throttled)
            self.assertEqual(len(sim_pulse.bot.sent), 1)

        asyncio.run(_run())

    # ------------------------------------------------------------------
    # T8: Small-file storm (<5 MB) -> 0 false alarms
    # ------------------------------------------------------------------
    def test_t8_small_file_storm_excluded(self):
        async def _run():
            sim = _SimHarness(start_time=0.0)
            for i in range(100):
                t_start = float(i * 3)
                key = f"c_{i}"
                sim.now = t_start
                sim.state.register_active_task(key, task_id=str(i), total_size=300 * 1024, now=t_start, explicit_offset=True)
                sim.now = t_start + 2.0
                sim.state.record_bytes(key, 300 * 1024, 300 * 1024, task_id=str(i), now=sim.now)
                if i % 2 == 0:
                    dec = await sim.tick()
                    self.assertEqual(dec.active_tasks, 0)
            self.assertFalse(sim.state.throttled)
            self.assertEqual(len(sim.bot.sent), 0)

        asyncio.run(_run())

    # ------------------------------------------------------------------
    # T9: Placeholder end_time=now & 150 MB resume offset spike guard
    # ------------------------------------------------------------------
    def test_t9_placeholder_end_time_and_resume_spike_guard(self):
        async def _run():
            with tempfile.TemporaryDirectory() as tmpdir:
                init_storage({"backend": "file", "file": {"data_dir": tmpdir}})
                try:
                    global_throttle_state.reset(now=1000.0, skip_startup_grace=True)
                    created = ds.ensure_placeholder("-100999", 55, task_id=555, task_id_display="1206-555")
                    self.assertTrue(created)
                    with ds._sync_lock:
                        entry = ds._download_result["-100999"]["55"]
                    self.assertGreater(entry["end_time"], 0.0, "ensure_placeholder MUST set end_time=now, not 0")

                    # Simulate first real chunk arriving 2s after placeholder
                    with ds._sync_lock:
                        entry["end_time"] = time.time() - 2.0
                    node = TaskNode(chat_id=-100999, from_user_id=9001, limit=1, bot=None, task_id=555, task_id_display="1206-555")
                    await ds.update_download_status(
                        down_byte=1024 * 1024,
                        total_size=50 * 1024 * 1024,
                        message_id=55,
                        file_name="test.mp4",
                        start_time=time.time() - 2.0,
                        node=node,
                        client=_FakeBot(),
                    )
                    with ds._sync_lock:
                        speed_first = ds._download_result["-100999"]["55"]["download_speed"]
                    self.assertGreater(speed_first, 100 * 1024, "First chunk after placeholder must not compute 0 B/s")

                    # Resume offset spike guard (both explicit initial_offset and fallback >2MB guard)
                    sim = _SimHarness(start_time=0.0)
                    # Put into THROTTLED first
                    sim.state.throttled = True
                    sim.state.entered_at = 10.0
                    sim.state.tg_notified = True
                    sim.now = 100.0
                    # Case 1: explicit initial_offset=150 MB -> first callback 151 MB adds ONLY 1 MB
                    sim.state.register_active_task(
                        "c_resume_1",
                        task_id="r1",
                        total_size=300 * 1024 * 1024,
                        initial_offset=150 * 1024 * 1024,
                        now=100.0,
                        explicit_offset=True,
                    )
                    delta1 = sim.state.record_bytes("c_resume_1", 151 * 1024 * 1024, 300 * 1024 * 1024, now=101.0)
                    self.assertEqual(delta1, 1024 * 1024)

                    # Case 2: fallback without explicit offset -> first callback 150 MB adds 0 bytes
                    delta2 = sim.state.record_bytes("c_resume_2", 150 * 1024 * 1024, 300 * 1024 * 1024, now=102.0)
                    self.assertEqual(delta2, 0)
                    delta3 = sim.state.record_bytes("c_resume_2", 151 * 1024 * 1024, 300 * 1024 * 1024, now=103.0)
                    self.assertEqual(delta3, 1024 * 1024)

                    # Total in 60s window is 2 MB << 12 MB -> must NOT false-recover!
                    self.assertEqual(sim.state.sum_window_bytes(105.0, 60), 2 * 1024 * 1024)
                    sim.now = 105.0
                    dec = await sim.tick()
                    self.assertTrue(dec.throttled)
                    self.assertEqual(len(sim.bot.sent), 0)
                finally:
                    with ds._sync_lock:
                        ds._download_result.pop("-100999", None)
                    shutdown_storage()

        asyncio.run(_run())

    # ------------------------------------------------------------------
    # T10: Pause / global pause / idle queue grace (<300s vs >=300s)
    # ------------------------------------------------------------------
    def test_t10_pause_and_idle_grace_300s(self):
        async def _run():
            sim = _SimHarness(start_time=0.0)
            fsize = 200 * 1024 * 1024
            sim.state.register_active_task("c_1", task_id="1", total_size=fsize, now=0.0, explicit_offset=True)

            # Enter THROTTLED via 90s zero progress at t=110
            for t in range(5, 115, 5):
                sim.now = float(t)
                await sim.tick()
            self.assertTrue(sim.state.throttled)
            self.assertEqual(len(sim.bot.sent), 1)

            # Pause task at t=120 -> MUST NOT clear THROTTLED
            sim.state.mark_task_paused("c_1", now=120.0)
            for t in range(120, 240, 5):  # 120s paused (< 300s)
                sim.now = float(t)
                await sim.tick()
            self.assertTrue(sim.state.throttled, "Pause < 300s must retain THROTTLED state")
            self.assertEqual(len(sim.bot.sent), 1)

            # Resume task at t=240 -> restarts 20s warmup, stays THROTTLED, NO second enter alert
            sim.state.mark_task_resumed("c_1", now=240.0)
            for t in range(245, 300, 5):
                sim.now = float(t)
                await sim.tick()
            self.assertTrue(sim.state.throttled)
            self.assertEqual(len(sim.bot.sent), 1, "Resuming while already THROTTLED must NOT send duplicate alert")

            # Now empty queue completely for >= 300s -> silent reset to NORMAL with NO recovery alert!
            sim.state.unregister_task("c_1")
            for t in range(300, 615, 5):
                sim.now = float(t)
                await sim.tick()
            self.assertFalse(sim.state.throttled, "Idle >= 300s must silently reset to NORMAL")
            self.assertEqual(len(sim.bot.sent), 1, "Idle reset MUST NOT send recovery notification")

        asyncio.run(_run())

    # ------------------------------------------------------------------
    # T11: Single-file SuccessDownload never triggers silent recovery
    # ------------------------------------------------------------------
    def test_t11_single_file_completion_never_recovers_silent_throttle(self):
        async def _run():
            sim = _SimHarness(start_time=0.0)
            sim.state.register_active_task("c_main", task_id="m", total_size=500 * 1024 * 1024, now=0.0, explicit_offset=True)
            for t in range(5, 115, 5):
                sim.now = float(t)
                await sim.tick()
            self.assertTrue(sim.state.throttled)
            self.assertEqual(len(sim.bot.sent), 1)

            # Complete 10 small/medium files while main download stays slow; call notify_recovered_if_active
            for i in range(10):
                t = 120.0 + i * 10.0
                sim.now = t
                k = f"c_f{i}"
                sim.state.record_bytes(k, 500 * 1024, 500 * 1024, task_id=k, now=t)
                # Explicit check: calling legacy notify_recovered_if_active on completion does NOT recover silent throttle
                rec = await sim.notifier.notify_recovered_if_active(sim.bot, sim.chat_id)
                self.assertFalse(rec)
                await sim.tick()

            self.assertTrue(sim.state.throttled)
            self.assertEqual(len(sim.bot.sent), 1, "10 file completions without 200 KB/s x 60s MUST NOT send recovery")

        asyncio.run(_run())

    # ------------------------------------------------------------------
    # T12: FloodWait 420 priority/threshold, TimeoutError isolation, _maybe_reconnect_client fix
    # ------------------------------------------------------------------
    def test_t12_floodwait_timeout_and_reconnect_semantics(self):
        async def _run():
            sim = _SimHarness(start_time=0.0)

            # 1) FloodWait <= 30s is silent; > 30s notifies globally
            self.assertFalse(await sim.notifier.notify_flood_wait(sim.bot, sim.chat_id, 15))
            self.assertFalse(await sim.notifier.notify_flood_wait(sim.bot, sim.chat_id, 30))
            self.assertEqual(len(sim.bot.sent), 0)

            # Enter silent throttle first, then verify authoritative FloodWait > 30s STILL notifies!
            sim.state.register_active_task("c_1", task_id="1", total_size=200 * 1024 * 1024, now=0.0, explicit_offset=True)
            for t in range(5, 115, 5):
                sim.now = float(t)
                await sim.tick()
            self.assertTrue(sim.state.throttled)
            self.assertEqual(len(sim.bot.sent), 1)

            # Authoritative FloodWait 120s during THROTTLED MUST NOT be swallowed
            sent_fw = await sim.notifier.notify_flood_wait(sim.bot, sim.chat_id, 120)
            self.assertTrue(sent_fw)
            self.assertEqual(len(sim.bot.sent), 2)
            self.assertIn("Telegram 官方限速暂停", sim.bot.sent[-1]["text"])

            # During FloodWait, silent-throttle evaluation is frozen; after FloodWait ends, 120s grace applies
            sim2 = _SimHarness(start_time=0.0)
            sim2.state.register_active_task("c_1", task_id="1", total_size=200 * 1024 * 1024, now=0.0, explicit_offset=True)
            for t in range(5, 160, 5):
                sim2.now = float(t)
                await sim2.tick(flood_active=True)
            self.assertFalse(sim2.state.throttled, "Silent throttle MUST remain frozen during FloodWait")
            # FloodWait ends at t=160 -> 120s grace until t=280 -> no immediate false entry at t=165..275
            for t in range(160, 280, 5):
                sim2.now = float(t)
                await sim2.tick(flood_active=False)
            self.assertFalse(sim2.state.throttled, "Post-FloodWait 120s grace must prevent immediate false alarm")

            # 2) TimeoutError: single timeout does NOT notify and does NOT pollute _unified_flood_wait
            pe._unified_flood_wait["until"] = 0.0
            pe._unified_flood_wait["reason"] = ""
            pe.reset_timeout_errors()
            pe.set_network_backoff(60, "timeout 1")
            c1 = pe.record_timeout_error("timeout 1", now=1000.0)
            self.assertEqual(c1, 1)
            self.assertFalse(pe.is_flood_wait_active(), "TimeoutError MUST NOT pollute _unified_flood_wait")
            self.assertEqual(pe._unified_flood_wait["until"], 0.0)
            self.assertFalse(await sim.notifier.notify_timeout(sim.bot, sim.chat_id, 60, consecutive=c1))

            c2 = pe.record_timeout_error("timeout 2", now=1020.0)
            self.assertFalse(await sim.notifier.notify_timeout(sim.bot, sim.chat_id, 120, consecutive=c2))

            c3 = pe.record_timeout_error("timeout 3", now=1040.0)
            self.assertEqual(c3, 3)
            self.assertTrue(await sim.notifier.notify_timeout(sim.bot, sim.chat_id, 300, consecutive=c3))
            self.assertIn("网络/代理连接异常", sim.bot.sent[-1]["text"])
            self.assertNotIn("静默限速", sim.bot.sent[-1]["text"])

            # 3) _maybe_reconnect_client() returns False when conn_errors < threshold (does NOT turn 60s backoff into 5s)
            import media_downloader as md
            from module.runtime import runtime
            orig_errs = runtime.client_conn_errors["count"]
            try:
                runtime.client_conn_errors["count"] = 1
                reconnected = await md._maybe_reconnect_client(force=False)
                self.assertFalse(reconnected, "_maybe_reconnect_client MUST return False when error count < threshold")
            finally:
                runtime.client_conn_errors["count"] = orig_errs

        asyncio.run(_run())

    # ------------------------------------------------------------------
    # T13: Restart, Default Config (no rate_limit section), & shadow_mode toggle
    # ------------------------------------------------------------------
    def test_t13_restart_default_config_and_shadow_mode(self):
        async def _run():
            # Default config without rate_limit section must activate V2 with shadow_mode=False
            cfg_default = RateLimitConfig.from_dict(None)
            self.assertTrue(cfg_default.enabled)
            self.assertFalse(cfg_default.shadow_mode)
            self.assertEqual(cfg_default.min_active_tasks, 1)
            self.assertEqual(cfg_default.window_sec, 120)
            self.assertEqual(cfg_default.enter_avg_kbps, 80.0)
            self.assertEqual(cfg_default.single_task_enter_avg_kbps, 50.0)
            self.assertEqual(cfg_default.no_progress_sec, 90.0)
            self.assertEqual(cfg_default.exit_avg_kbps, 200.0)
            self.assertEqual(cfg_default.exit_stable_sec, 60.0)
            self.assertEqual(cfg_default.idle_grace_sec, 300.0)
            self.assertEqual(cfg_default.cooldown_sec, 1800.0)
            self.assertEqual(cfg_default.flood_wait_notify_min_sec, 30.0)
            self.assertEqual(cfg_default.startup_grace_sec, 20.0)
            self.assertEqual(cfg_default.min_file_size_mb, 5.0)

            # Shadow mode = True: evaluates internally, suppresses TG notifications & WebUI active banner
            cfg_shadow = RateLimitConfig.from_dict({"enabled": True, "shadow_mode": True})
            sim_s = _SimHarness(config=cfg_shadow, start_time=0.0)
            sim_s.state.register_active_task("c_1", task_id="1", total_size=200 * 1024 * 1024, now=0.0, explicit_offset=True)
            for t in range(5, 130, 5):
                sim_s.now = float(t)
                await sim_s.tick()
            self.assertTrue(sim_s.state.throttled, "shadow_mode=True still tracks internal virtual state")
            self.assertEqual(len(sim_s.bot.sent), 0, "shadow_mode=True MUST send 0 TG notifications")
            snap_s = sim_s.state.get_snapshot(now=125.0)
            self.assertFalse(snap_s["active"], "shadow_mode=True MUST keep WebUI banner inactive")
            self.assertTrue(snap_s["shadow_mode"])
            self.assertTrue(snap_s["shadow_throttled"])

            # Restart recovery: fresh state starts NORMAL, resumed 100 MB .temp runs 20s warmup + normal speed -> 0 alarms
            sim_r = _SimHarness(start_time=5000.0)
            self.assertFalse(sim_r.state.throttled)
            fsize = 300 * 1024 * 1024
            sim_r.state.register_active_task(
                "c_restart",
                task_id="99",
                total_size=fsize,
                initial_offset=100 * 1024 * 1024,
                now=5000.0,
                explicit_offset=True,
            )
            down = 100 * 1024 * 1024
            for dt in range(1, 180):
                sim_r.now = 5000.0 + dt
                if dt % 4 == 0:
                    down += 1024 * 1024  # 256 KB/s
                    sim_r.state.record_bytes("c_restart", down, fsize, task_id="99", now=sim_r.now)
                if dt % 5 == 0:
                    await sim_r.tick()
            self.assertFalse(sim_r.state.throttled)
            self.assertEqual(len(sim_r.bot.sent), 0)

        asyncio.run(_run())

    # ------------------------------------------------------------------
    # T14: WebUI /get_flood_wait contract, HTML check, & O(1) performance
    # ------------------------------------------------------------------
    def test_t14_webui_contract_and_o1_performance(self):
        # 1) HTML check: hardcoded 200 KB/s banner copy removed; dynamic throttleSub & FloodWait priority present
        html_text = (REPO_ROOT / "module" / "templates" / "index.html").read_text(encoding="utf-8")
        self.assertNotIn("下载速度持续低于 200 KB/s", html_text)
        self.assertIn('id="throttleSub"', html_text)
        self.assertIn("!showFlood", html_text)

        # 2) /get_flood_wait JSON contract
        import module.web as web_mod
        with tempfile.TemporaryDirectory() as tmpdir:
            init_storage({"backend": "file", "file": {"data_dir": tmpdir}})
            try:
                client = web_mod._flask_app.test_client()
                global_throttle_state.reset(now=1000.0, skip_startup_grace=True)
                global_throttle_state.register_active_task("c_1", task_id="1", total_size=100 * 1024 * 1024, now=1000.0, explicit_offset=True)
                global_throttle_state.evaluate(1025.0)
                global_throttle_state.evaluate(1120.0)  # enters via 90s no_progress

                resp = client.get("/get_flood_wait")
                self.assertEqual(resp.status_code, 200)
                data = resp.get_json()
                self.assertIn("active", data)
                self.assertIn("remaining", data)
                self.assertIn("throttle", data)
                th = data["throttle"]
                self.assertTrue(th["active"])
                self.assertEqual(th["trigger_reason"], "no_progress")
                for k in ("avg_kbps", "window_bytes", "window_sec", "no_progress_sec", "active_tasks", "threshold_kbps"):
                    self.assertIn(k, th)
            finally:
                shutdown_storage()

        # 3) Performance benchmark: 5,000 history records in _download_result + 10,000 O(1) record_bytes()
        with ds._sync_lock:
            orig_res = dict(ds._download_result)
            ds._download_result.clear()
            ds._download_result["-1009999"] = {
                str(i): {"down_byte": 1000, "total_size": 1000, "download_speed": 0, "end_time": 1.0}
                for i in range(5000)
            }
        try:
            state = GlobalThrottleState(RateLimitConfig())
            state.register_active_task("bench_1", task_id="b1", total_size=50 * 1024 * 1024 * 1024, now=1000.0, explicit_offset=True)
            t0 = time.perf_counter()
            down = 0
            for i in range(10000):
                down += 1024
                state.record_bytes("bench_1", down, 50 * 1024 * 1024 * 1024, task_id="b1", now=1000.0 + (i % 120))
            elapsed_us = (time.perf_counter() - t0) * 1e6 / 10000.0
            self.assertLess(elapsed_us, 25.0, f"record_bytes() must be O(1) fast, got {elapsed_us:.2f} us/call")

            # Verify get_total_download_speed & has_active_download do NOT scan the 5,000 history entries
            t1 = time.perf_counter()
            for _ in range(1000):
                ds.get_total_download_speed()
                ds.has_active_download()
            scan_us = (time.perf_counter() - t1) * 1e6 / 1000.0
            self.assertLess(scan_us, 100.0, f"get_total_download_speed/has_active_download must be O(1), got {scan_us:.2f} us")
        finally:
            with ds._sync_lock:
                ds._download_result.clear()
                ds._download_result.update(orig_res)

        # 4) Verify all V2 templates have clean HTML without em dash
        for text in (
            render_silent_throttle_enter(trigger_reason="low_throughput", avg_kbps=34.2, window_bytes=4 * 1024 * 1024, active_tasks=2),
            render_silent_throttle_enter(trigger_reason="no_progress", no_progress_sec=90, active_tasks=1),
            render_silent_throttle_recovered(avg_kbps=420.0, window_bytes=25 * 1024 * 1024),
            render_throttle_flood(135),
            render_flood_recovered(),
            render_throttle_timeout(120, consecutive=3),
        ):
            self.assertNotIn("—", text)
            self.assertTrue(len(text.strip()) > 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
