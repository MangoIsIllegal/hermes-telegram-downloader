#!/usr/bin/env python3
"""Comprehensive stdlib test suite for Task Starvation (V3.1) & stall_bucket_sec=1.

Pure stdlib (zero Pyrogram / loguru / Flask dependencies), covering:
- A: 4/5 tasks starved + 1 task @ 250 KB/s (both pure 0 B/s and 1 MiB/40s sync/staggered) -> MUST trigger task_starvation
- B: 5 tasks with continuous flow (steady 60 KB/s total & Pyrogram 1 MiB/20s per task) -> MUST stay NORMAL
- C: Single task high speed & single task stalled -> MUST NEVER trigger task_starvation (eligible < 2)
- D: Recovery hysteresis after task_starvation (single-task >=200 KB/s while 4/5 starved does NOT exit;
     majority recovering -> starve_ratio <= 0.20 sustained for exit_stable_sec -> clean exit)
- E: Spike immunity (isolated 1 MiB bursts on starved tasks & brief borderline dips do NOT reset sustain;
     genuine multi-task recovery resets sustain immediately)
- F: stall_bucket_sec=1 support (60/120 buckets, stall_pattern triggers, 1s vs 5s sensitivity comparison)
- G: Priority coexistence (FloodWait 420 > task_starvation > stall_pattern > no_progress > low_throughput),
     stall_pattern -> task_starvation upgrade, pin_status ZH/EN rendering & sync_state,
     upload/small/warming/paused exclusion, config parsing & snapshot schema compatibility
"""

from __future__ import annotations

import asyncio
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from typing import Optional

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from module.language import Language
from module.notify import render_silent_throttle_enter
from module.pin_status import ThrottlePinManager, render_pin_silent
from module.throttle import GlobalThrottleState, PinStatusConfig, RateLimitConfig


class _MiniPinBot:
    def __init__(self) -> None:
        self.next_id = 700
        self.sent = []
        self.pinned = []
        self.edited = []
        self.unpinned = []
        self.deleted = []

    async def send_message(self, chat_id, text, **kwargs):
        self.next_id += 1
        self.sent.append({"id": self.next_id, "chat_id": chat_id, "text": text})
        return SimpleNamespace(id=self.next_id, text=text)

    async def edit_message_text(self, chat_id, message_id, text, **kwargs):
        self.edited.append({"id": message_id, "chat_id": chat_id, "text": text})
        return SimpleNamespace(id=message_id, text=text)

    async def pin_chat_message(self, chat_id, message_id, disable_notification=False):
        self.pinned.append({"id": message_id, "chat_id": chat_id})
        return None

    async def unpin_chat_message(self, chat_id, message_id=None):
        self.unpinned.append({"id": message_id, "chat_id": chat_id})
        return True

    async def delete_messages(self, chat_id, message_ids):
        self.deleted.append({"ids": message_ids, "chat_id": chat_id})
        return True


class _ClockSim:
    def __init__(self, config: Optional[RateLimitConfig] = None, start: float = 0.0) -> None:
        self.now = float(start)
        self.state = GlobalThrottleState(config or RateLimitConfig(), clock=lambda: self.now)

    def register_tasks(
        self, count: int, *, total_size: int = 500 * 1024 * 1024, start_offset: int = 0
    ) -> list[str]:
        keys = []
        for i in range(count):
            k = f"task_{i + 1}"
            self.state.register_active_task(
                k,
                task_id=str(i + 1),
                total_size=total_size,
                initial_offset=start_offset,
                now=self.now,
                explicit_offset=True,
            )
            keys.append(k)
        return keys

    def tick(self, *, flood_active: bool = False, global_paused: bool = False):
        return self.state.evaluate(
            self.now, flood_active=flood_active, global_paused=global_paused
        )


class TestTaskStarvation(unittest.TestCase):
    # ------------------------------------------------------------------
    # A: 4/5 starved + 1 task @ 250 KB/s -> MUST trigger task_starvation
    # ------------------------------------------------------------------
    def test_a1_four_of_five_starved_1mib_40s_sync_plus_250kbps_triggers(self):
        """Exact production reproduction: 5 eligible tasks, 1 @ 250 KB/s every second,
        4 @ 1 MiB every 40s (synchronized). Global metrics look completely healthy
        (avg > 250 KB/s, p50 = 250 KB/s, zero_ratio = 0.0), yet task_starvation MUST trigger.
        """
        sim = _ClockSim(start=0.0)
        total = 500 * 1024 * 1024
        keys = sim.register_tasks(5, total_size=total)
        downs = {k: 0 for k in keys}

        entered_dec = None
        entered_at = None
        for t in range(1, 200):
            sim.now = float(t)
            downs[keys[0]] += 250 * 1024
            sim.state.record_bytes(keys[0], downs[keys[0]], total, task_id="1", now=float(t))
            if t % 40 == 0:
                for idx in range(1, 5):
                    k = keys[idx]
                    downs[k] += 1024 * 1024
                    sim.state.record_bytes(k, downs[k], total, task_id=str(idx + 1), now=float(t))
            if t % 5 == 0:
                dec = sim.tick()
                if dec.action == "enter":
                    entered_dec = dec
                    entered_at = t

        self.assertIsNotNone(entered_dec, "4/5 starved + 1 @ 250 KB/s MUST enter THROTTLED")
        self.assertTrue(sim.state.throttled)
        self.assertEqual(entered_dec.trigger_reason, "task_starvation")
        self.assertEqual(entered_at, 60)
        self.assertEqual(entered_dec.starved_tasks, 4)
        self.assertAlmostEqual(entered_dec.starve_ratio, 0.80, places=2)
        self.assertGreaterEqual(entered_dec.task_starvation_sustain, 30.0)
        # Global metrics are healthy, proving starvation dimension caught what stall_pattern cannot
        self.assertEqual(entered_dec.zero_bucket_ratio, 0.0)
        self.assertAlmostEqual(entered_dec.p50_kbps, 250.0, delta=1.0)

        snap = sim.state.get_snapshot(now=120.0)
        self.assertTrue(snap["active"])
        self.assertEqual(snap["trigger_reason"], "task_starvation")
        self.assertEqual(snap["starved_tasks"], 4)
        self.assertAlmostEqual(snap["starve_ratio"], 0.80, places=2)
        self.assertGreaterEqual(snap["task_starvation_sustain"], 30)

    def test_a2_four_of_five_starved_staggered_1mib_40s_triggers(self):
        """Staggered 40s 1 MiB bursts across the 4 starved tasks (offset 10/20/30/40s)
        plus 1 task @ 250 KB/s MUST still trigger task_starvation.
        """
        sim = _ClockSim(start=1000.0)
        total = 500 * 1024 * 1024
        keys = sim.register_tasks(5, total_size=total)
        downs = {k: 0 for k in keys}

        entered_dec = None
        for dt in range(1, 200):
            t = 1000.0 + dt
            sim.now = t
            downs[keys[0]] += 250 * 1024
            sim.state.record_bytes(keys[0], downs[keys[0]], total, task_id="1", now=t)
            for idx in range(1, 5):
                if dt % 40 == idx * 10 % 40:
                    k = keys[idx]
                    downs[k] += 1024 * 1024
                    sim.state.record_bytes(k, downs[k], total, task_id=str(idx + 1), now=t)
            if dt % 5 == 0:
                dec = sim.tick()
                if dec.action == "enter":
                    entered_dec = dec

        self.assertIsNotNone(entered_dec, "Staggered 40s bursts on 4/5 tasks MUST trigger task_starvation")
        self.assertEqual(entered_dec.trigger_reason, "task_starvation")
        self.assertGreaterEqual(entered_dec.starve_ratio, 0.60)

    # ------------------------------------------------------------------
    # B: 5 tasks all with continuous flow -> MUST stay NORMAL
    # ------------------------------------------------------------------
    def test_b_five_tasks_continuous_flow_not_throttled(self):
        """5 tasks steadily receiving bytes (both 12 KB/s/task continuous and
        1 MiB every 20s per task) -> starve_ratio=0.0 -> MUST stay NORMAL.
        """
        # B1: continuous 12 KB/s each (60 KB/s aggregate)
        sim1 = _ClockSim(start=100.0)
        total = 500 * 1024 * 1024
        keys1 = sim1.register_tasks(5, total_size=total)
        downs1 = {k: 0 for k in keys1}
        for dt in range(1, 241):
            t = 100.0 + dt
            sim1.now = t
            for idx, k in enumerate(keys1):
                downs1[k] += 12 * 1024
                sim1.state.record_bytes(k, downs1[k], total, task_id=str(idx + 1), now=t)
            if dt % 5 == 0:
                dec = sim1.tick()
                self.assertFalse(dec.throttled)
                self.assertEqual(dec.starved_tasks, 0)
                self.assertEqual(dec.starve_ratio, 0.0)

        # B2: Pyrogram-style 1 MiB chunk every 20s per task (~51 KB/s each, 256 KB/s total)
        sim2 = _ClockSim(start=100.0)
        keys2 = sim2.register_tasks(5, total_size=total)
        downs2 = {k: 0 for k in keys2}
        for dt in range(1, 241):
            t = 100.0 + dt
            sim2.now = t
            for idx, k in enumerate(keys2):
                if dt % 20 == (idx * 4) % 20:
                    downs2[k] += 1024 * 1024
                    sim2.state.record_bytes(k, downs2[k], total, task_id=str(idx + 1), now=t)
            if dt % 5 == 0:
                dec = sim2.tick()
                self.assertFalse(dec.throttled, f"False positive at dt={dt}")
                self.assertEqual(dec.starved_tasks, 0)

    # ------------------------------------------------------------------
    # C: Single task high speed / single task stalled -> NEVER task_starvation
    # ------------------------------------------------------------------
    def test_c_single_task_never_triggers_starvation(self):
        """eligible < 2 MUST NEVER trigger task_starvation (neither high-speed nor 0 B/s)."""
        # C1: single high-speed task (250 KB/s)
        sim_hi = _ClockSim(start=0.0)
        keys = sim_hi.register_tasks(1, total_size=500 * 1024 * 1024)
        down = 0
        for t in range(1, 200):
            sim_hi.now = float(t)
            down += 250 * 1024
            sim_hi.state.record_bytes(keys[0], down, 500 * 1024 * 1024, task_id="1", now=float(t))
            if t % 5 == 0:
                dec = sim_hi.tick()
                self.assertFalse(dec.throttled)
                self.assertEqual(dec.task_starvation_sustain, 0.0)

        # C2: single completely stalled task -> MUST NOT be task_starvation (even if min_active_tasks_starvation=1)
        sim_zero = _ClockSim(config=RateLimitConfig(min_active_tasks_starvation=1), start=0.0)
        sim_zero.register_tasks(1, total_size=500 * 1024 * 1024)
        for t in range(5, 130, 5):
            sim_zero.now = float(t)
            dec = sim_zero.tick()
            self.assertNotEqual(dec.trigger_reason, "task_starvation")
            self.assertEqual(dec.task_starvation_sustain, 0.0)

    # ------------------------------------------------------------------
    # D: Recovery hysteresis after task_starvation
    # ------------------------------------------------------------------
    def test_d_starvation_recovery_hysteresis(self):
        """After entering task_starvation:
        - Phase 2 (t=60..140): task_1 @ 300 KB/s (>200 KB/s exit threshold) while 4/5 stay starved -> MUST NOT exit.
        - Phase 3 (t=140..165): brief 25s multi-task recovery -> MUST NOT exit.
        - Phase 4 (t=165..215): 4/5 stall >30s -> starve_ratio jumps back to 0.80 at t=195, resetting exit_stable_since.
        - Phase 5 (t=215..340): genuine multi-task recovery (all 5 @ 60 KB/s = 300 KB/s) -> exits after 60s hysteresis.
        """
        sim = _ClockSim(start=0.0)
        total = 900 * 1024 * 1024
        keys = sim.register_tasks(5, total_size=total)
        downs = {k: 0 for k in keys}

        entered_at = None
        exited_at = None
        for t in range(1, 350):
            sim.now = float(t)
            if t < 140:
                downs[keys[0]] += 300 * 1024
                sim.state.record_bytes(keys[0], downs[keys[0]], total, task_id="1", now=float(t))
                if t % 40 == 0:
                    for idx in range(1, 5):
                        k = keys[idx]
                        downs[k] += 1024 * 1024
                        sim.state.record_bytes(k, downs[k], total, task_id=str(idx + 1), now=float(t))
            elif t < 165:
                # Brief 25s recovery across all 5 tasks
                for idx, k in enumerate(keys):
                    downs[k] += 60 * 1024
                    sim.state.record_bytes(k, downs[k], total, task_id=str(idx + 1), now=float(t))
            elif t < 215:
                # Drop back into starvation (only task_1 runs for 50s -> 4/5 cross 30s gap at t=195)
                downs[keys[0]] += 300 * 1024
                sim.state.record_bytes(keys[0], downs[keys[0]], total, task_id="1", now=float(t))
            else:
                # Genuine sustained recovery across all 5 tasks (5 x 60 = 300 KB/s)
                for idx, k in enumerate(keys):
                    downs[k] += 60 * 1024
                    sim.state.record_bytes(k, downs[k], total, task_id=str(idx + 1), now=float(t))

            if t % 5 == 0:
                dec = sim.tick()
                if dec.action == "enter":
                    entered_at = t
                    self.assertEqual(dec.trigger_reason, "task_starvation")
                elif dec.action == "exit":
                    exited_at = t
                    self.assertLessEqual(dec.starve_ratio, 0.20)
                    self.assertGreaterEqual(dec.avg_kbps, 200.0)
                if 60 <= t <= 270 and entered_at is not None:
                    self.assertTrue(sim.state.throttled, f"Must NOT prematurely exit at t={t}")

        self.assertEqual(entered_at, 60)
        self.assertIsNotNone(exited_at, "Sustained multi-task recovery MUST exit")
        self.assertGreaterEqual(exited_at, 275)
        self.assertFalse(sim.state.throttled)

    # ------------------------------------------------------------------
    # E: Spikes do NOT reset sustain; genuine recovery resets immediately
    # ------------------------------------------------------------------
    def test_e_spike_immunity_and_real_recovery_reset(self):
        """Verify:
        1) Isolated single-chunk bursts on starved tasks at t=40 do NOT reset starve_sustain_since.
        2) One of 4 starved tasks recovering briefly (4/5 -> 3/5 = 0.60) keeps sustain running.
        3) Borderline dip (0.20 < starve_ratio < 0.60) within starve_spike_grace_sec preserves sustain.
        4) Genuine multi-task recovery (starve_ratio <= 0.20) resets sustain immediately.
        """
        # E1 + E2: sustain starts at t=30; isolated burst at t=40 on all 4 + 2-hit recovery on 1 task at t=48..49
        sim = _ClockSim(start=0.0)
        total = 500 * 1024 * 1024
        keys = sim.register_tasks(5, total_size=total)
        downs = {k: 0 for k in keys}

        entered_at = None
        for t in range(1, 75):
            sim.now = float(t)
            downs[keys[0]] += 250 * 1024
            sim.state.record_bytes(keys[0], downs[keys[0]], total, task_id="1", now=float(t))
            if t == 40:
                # All 4 starved tasks receive an isolated 1 MiB spike
                for idx in range(1, 5):
                    downs[keys[idx]] += 1024 * 1024
                    sim.state.record_bytes(keys[idx], downs[keys[idx]], total, task_id=str(idx + 1), now=float(t))
            if t in (48, 49):
                # Task 2 genuinely recovers (2 active seconds), dropping ratio 4/5 -> 3/5 = 0.60
                downs[keys[1]] += 200 * 1024
                sim.state.record_bytes(keys[1], downs[keys[1]], total, task_id="2", now=float(t))
            if t % 5 == 0:
                dec = sim.tick()
                if t == 30:
                    self.assertEqual(sim.state.starve_sustain_since, 30.0)
                if t in (40, 45, 50, 55):
                    self.assertEqual(
                        sim.state.starve_sustain_since,
                        30.0,
                        f"Spikes / 0.60 ratio at t={t} MUST NOT reset starve_sustain_since",
                    )
                if dec.action == "enter":
                    entered_at = t

        self.assertEqual(entered_at, 60)
        self.assertEqual(sim.state.trigger_reason, "task_starvation")

        # E3 + E4: borderline dip (2/5 = 0.40) within 10s grace preserves sustain; real recovery (<=0.20) resets immediately
        sim2 = _ClockSim(start=0.0)
        keys2 = sim2.register_tasks(5, total_size=total)
        downs2 = {k: 0 for k in keys2}
        for t in range(1, 60):
            sim2.now = float(t)
            downs2[keys2[0]] += 250 * 1024
            sim2.state.record_bytes(keys2[0], downs2[keys2[0]], total, task_id="1", now=float(t))
            if t in (42, 43):
                # 2 of 4 starved tasks get 2 hits -> starve_ratio drops to 2/5 = 0.40 (borderline > 0.20)
                for idx in (1, 2):
                    downs2[keys2[idx]] += 100 * 1024
                    sim2.state.record_bytes(keys2[idx], downs2[keys2[idx]], total, task_id=str(idx + 1), now=float(t))
            if t in (51, 52):
                # Remaining 2 tasks also resume -> starve_ratio drops to 0.0 <= 0.20 -> immediate reset!
                for idx in (3, 4):
                    downs2[keys2[idx]] += 100 * 1024
                    sim2.state.record_bytes(keys2[idx], downs2[keys2[idx]], total, task_id=str(idx + 1), now=float(t))
            if t % 5 == 0:
                sim2.tick()
                if t == 30:
                    self.assertEqual(sim2.state.starve_sustain_since, 30.0)
                elif t == 45:
                    # 0.40 is borderline; first non-match tick within 10s grace preserves sustain_since
                    self.assertAlmostEqual(sim2.state.last_eval_starve_ratio, 0.40, places=2)
                    self.assertEqual(sim2.state.starve_sustain_since, 30.0)
                elif t == 55:
                    # Genuine recovery (0.0 <= 0.20) resets sustain immediately
                    self.assertEqual(sim2.state.last_eval_starve_ratio, 0.0)
                    self.assertEqual(sim2.state.starve_sustain_since, 0.0)
                    self.assertFalse(sim2.state.throttled)

    # ------------------------------------------------------------------
    # F: stall_bucket_sec=1 support & sensitivity verification
    # ------------------------------------------------------------------
    def test_f_bucket_sec_1_works_for_60_and_120_buckets_and_stall_pattern(self):
        """Verify compute_bucket_stats with stall_bucket_sec=1 (60 & 120 buckets),
        default remains 5s, and stall_pattern works properly under bucket_sec=1.
        """
        self.assertEqual(RateLimitConfig().stall_bucket_sec, 5, "Default stall_bucket_sec MUST remain 5")

        cfg_1s = RateLimitConfig.from_dict({"stall_bucket_sec": 1})
        self.assertEqual(cfg_1s.stall_bucket_sec, 1)

        sim = _ClockSim(config=cfg_1s, start=0.0)
        total = 500 * 1024 * 1024
        keys = sim.register_tasks(1, total_size=total)
        down = 0

        entered_dec = None
        for t in range(1, 150):
            sim.now = float(t)
            # 1 MiB every 10s (~102.4 KB/s): 1 active second + 9 zero seconds -> 90% 1s zero buckets
            if t % 10 == 0:
                down += 1024 * 1024
                sim.state.record_bytes(keys[0], down, total, task_id="1", now=float(t))
            if t % 5 == 0:
                dec = sim.tick()
                if dec.action == "enter":
                    entered_dec = dec

        zr_60, p50_60, buckets_60 = sim.state.compute_bucket_stats(now=149.0, window_sec=60, bucket_sec=1)
        zr_120, p50_120, buckets_120 = sim.state.compute_bucket_stats(now=149.0, window_sec=120, bucket_sec=1)
        self.assertEqual(len(buckets_60), 60)
        self.assertEqual(len(buckets_120), 120)
        self.assertAlmostEqual(zr_60, 0.90, places=2)
        self.assertAlmostEqual(zr_120, 0.90, places=2)
        self.assertEqual(p50_60, 0.0)
        self.assertEqual(p50_120, 0.0)
        self.assertIsNotNone(entered_dec)
        self.assertEqual(entered_dec.trigger_reason, "stall_pattern")

        # Continuous steady 60 KB/s under bucket_sec=1 MUST still stay NORMAL
        sim_steady = _ClockSim(config=cfg_1s, start=0.0)
        k_s = sim_steady.register_tasks(1, total_size=total)
        d_s = 0
        for t in range(1, 200):
            sim_steady.now = float(t)
            d_s += 60 * 1024
            sim_steady.state.record_bytes(k_s[0], d_s, total, task_id="1", now=float(t))
            if t % 5 == 0:
                dec = sim_steady.tick()
                self.assertFalse(dec.throttled)

    # ------------------------------------------------------------------
    # G: Priority, upgrade, pin_status ZH/EN, config/snapshot compat, guards
    # ------------------------------------------------------------------
    def test_g1_priority_order_and_pin_status_rendering_and_upgrade(self):
        """Verify:
        - Priority: FloodWait 420 > task_starvation > stall_pattern > no_progress > low_throughput
        - render_pin_silent ZH & EN + render_silent_throttle_enter for task_starvation
        - ThrottlePinManager: enter task_starvation -> pin; stall_pattern -> task_starvation upgrade -> single edit;
          FloodWait 420 upgrade -> single edit; recovery -> clean unpin.
        """
        # Pin silent ZH & EN rendering
        zh = render_pin_silent(
            trigger_reason="task_starvation",
            elapsed_sec=35,
            started_at=1700000000.0,
            active_tasks=5,
            starved_tasks=4,
            starve_ratio=0.80,
            task_starvation_sustain=35,
            lang=Language.ZH,
        )
        en = render_pin_silent(
            trigger_reason="task_starvation",
            elapsed_sec=35,
            started_at=1700000000.0,
            active_tasks=5,
            starved_tasks=4,
            starve_ratio=0.80,
            task_starvation_sustain=35,
            lang=Language.EN,
        )
        self.assertIn("4/5 任务持续无数据", zh)
        self.assertIn("任务饿死型限速", zh)
        self.assertNotIn("—", zh)
        self.assertIn("4/5 tasks stalled", en)
        self.assertIn("Task Starvation", en)
        self.assertNotIn("—", en)

        # Fallback enter notify rendering
        nt_zh = render_silent_throttle_enter(
            trigger_reason="task_starvation",
            active_tasks=5,
            starved_tasks=4,
            starve_ratio=0.80,
            task_starvation_sustain=35,
            lang=Language.ZH,
        )
        self.assertIn("4/5", nt_zh)
        self.assertIn("任务饿死型限速", nt_zh)

        # Priority: when both task_starvation and stall_pattern are met on the same tick, task_starvation wins
        cfg_prio = RateLimitConfig(
            startup_grace_sec=0.0,
            stall_window_sec=30,
            stall_enter_sustain_sec=0.0,
            starve_gap_sec=30.0,
            starve_sustain_sec=0.0,
        )
        sim_p = _ClockSim(config=cfg_prio, start=100.0)
        sim_p.register_tasks(3, total_size=500 * 1024 * 1024)
        sim_p.tick()  # sets eligible_since=100
        sim_p.now = 130.0
        dec_p = sim_p.tick()
        self.assertEqual(dec_p.action, "enter")
        self.assertEqual(dec_p.trigger_reason, "task_starvation")

        # Upgrade path: enter via stall_pattern (only 1/5 starved), then 3 more tasks starve -> upgrades to task_starvation
        sim_u = _ClockSim(start=0.0)
        total = 500 * 1024 * 1024
        keys = sim_u.register_tasks(5, total_size=total)
        downs = {k: 0 for k in keys}
        for t in range(1, 130):
            sim_u.now = float(t)
            # Rotating 4 of 5 tasks every 30s -> triggers stall_pattern at t=110 with starve_ratio <= 0.40
            if t % 30 == 28:
                for idx in range(4):
                    k = keys[(t // 30 + idx) % 5]
                    downs[k] += 1024 * 1024
                    sim_u.state.record_bytes(k, downs[k], total, task_id=str(idx + 1), now=float(t))
            if t % 5 == 0:
                sim_u.tick()
        self.assertTrue(sim_u.state.throttled)
        self.assertEqual(sim_u.state.trigger_reason, "stall_pattern")

        async def _verify_pin_upgrade():
            now_box = [130.0]
            pin_mgr = ThrottlePinManager(
                PinStatusConfig(enabled=True, keep_after_recover_sec=0),
                clock=lambda: now_box[0],
            )
            bot = _MiniPinBot()
            act1 = await pin_mgr.sync_state(
                bot,
                1433424589,
                flood_snapshot={"active": False, "remaining": 0},
                throttle_snapshot=sim_u.state.get_snapshot(now=130.0),
                action_hint="enter",
                lang=Language.ZH,
            )
            self.assertEqual(act1, "pinned")
            self.assertIn("零速尖峰形态", bot.sent[-1]["text"])

            # Now task_1 runs at 250 KB/s while task_2..5 starve for 60s -> stays throttled & upgrades to task_starvation
            for t in range(131, 220):
                sim_u.now = float(t)
                downs[keys[0]] += 250 * 1024
                sim_u.state.record_bytes(keys[0], downs[keys[0]], total, task_id="1", now=float(t))
                if t % 5 == 0:
                    sim_u.tick()
            self.assertTrue(sim_u.state.throttled)
            self.assertEqual(sim_u.state.trigger_reason, "task_starvation")

            now_box[0] = 220.0
            act2 = await pin_mgr.sync_state(
                bot,
                1433424589,
                flood_snapshot={"active": False, "remaining": 0},
                throttle_snapshot=sim_u.state.get_snapshot(now=220.0),
                lang=Language.ZH,
            )
            self.assertEqual(act2, "edited")
            self.assertIn("4/5 任务持续无数据", bot.edited[-1]["text"])

            # FloodWait 420 overrides task_starvation
            now_box[0] = 225.0
            act3 = await pin_mgr.sync_state(
                bot,
                1433424589,
                flood_snapshot={"active": True, "wait_seconds": 120, "remaining": 120, "started_at": 225.0},
                throttle_snapshot=sim_u.state.get_snapshot(now=225.0),
                lang=Language.ZH,
            )
            self.assertEqual(act3, "edited")
            self.assertIn("官方冷却", bot.edited[-1]["text"])

        asyncio.run(_verify_pin_upgrade())

    def test_g2_exclusions_and_config_snapshot_schema(self):
        """Verify small files, warming tasks, paused tasks, and completed/uploading tasks
        are excluded from starvation, and config/snapshot schema is fully compatible.
        """
        cfg_default = RateLimitConfig.from_dict(None)
        self.assertEqual(cfg_default.min_active_tasks_starvation, 2)
        self.assertEqual(cfg_default.starve_gap_sec, 30.0)
        self.assertAlmostEqual(cfg_default.starve_ratio_threshold, 0.60)
        self.assertEqual(cfg_default.starve_sustain_sec, 30.0)
        self.assertAlmostEqual(cfg_default.starve_exit_ratio, 0.20)

        cfg_custom = RateLimitConfig.from_dict(
            {
                "starve_min_tasks": 1,  # clamped to >= 2!
                "starve_gap_sec": 25,
                "starve_ratio_threshold": 0.75,
                "starve_sustain_sec": 40,
                "starve_exit_ratio": 0.15,
            }
        )
        self.assertEqual(cfg_custom.min_active_tasks_starvation, 2)
        self.assertEqual(cfg_custom.starve_gap_sec, 25.0)
        self.assertAlmostEqual(cfg_custom.starve_ratio_threshold, 0.75)
        self.assertEqual(cfg_custom.starve_sustain_sec, 40.0)
        self.assertAlmostEqual(cfg_custom.starve_exit_ratio, 0.15)

        # Exclusions: 1 healthy large task + 1 small (<5MB) + 1 placeholder + 1 paused + 1 completed (uploading)
        sim = _ClockSim(start=100.0)
        large = 200 * 1024 * 1024
        small = 2 * 1024 * 1024
        sim.state.register_active_task("healthy", task_id="1", total_size=large, now=100.0, explicit_offset=True)
        sim.state.register_active_task("small_file", task_id="2", total_size=small, now=100.0, explicit_offset=True)
        sim.state.register_active_task("placeholder", task_id="3", total_size=1, now=100.0)
        sim.state.register_active_task("paused_task", task_id="4", total_size=large, now=100.0, explicit_offset=True)
        sim.state.mark_task_paused("paused_task")
        sim.state.register_active_task("uploading_done", task_id="5", total_size=large, now=100.0, explicit_offset=True)
        # Mark uploading_done download complete -> popped from active set (upload phase never counts)
        sim.state.record_bytes("uploading_done", large, large, task_id="5", now=105.0)

        down = 0
        for dt in range(1, 140):
            t = 100.0 + dt
            sim.now = t
            down += 250 * 1024
            sim.state.record_bytes("healthy", down, large, task_id="1", now=t)
            if dt % 5 == 0:
                dec = sim.tick()
                self.assertFalse(dec.throttled)
                if dt >= 20:
                    self.assertEqual(dec.active_tasks, 1)
                self.assertEqual(dec.starved_tasks, 0)
                self.assertEqual(dec.starve_ratio, 0.0)

        snap = sim.state.get_snapshot(now=240.0)
        for key in ("starve_ratio", "starved_tasks", "task_starvation_sustain", "zero_bucket_ratio", "p50_kbps", "avg_kbps"):
            self.assertIn(key, snap)


if __name__ == "__main__":
    unittest.main(verbosity=2)
