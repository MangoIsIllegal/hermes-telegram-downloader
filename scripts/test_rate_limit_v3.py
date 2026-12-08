#!/usr/bin/env python3
"""Comprehensive stdlib unit & simulation suite for tgdown Rate-Limit V3.

Pure stdlib (zero Pyrogram / loguru / Flask dependencies), covering:
- A: Zero-speed dominant + intermittent 100~200 KB/s spikes (incl. exact 5-task 16 MiB/120s = 136.5 KB/s field replay) -> MUST enter THROTTLED
- B: Steady low speed > p50 threshold (e.g. steady 60 KB/s multi-task & single-task, 130-230 KB/s Pyrogram chunks) -> MUST stay NORMAL
- C: Normal high speed & fast-sibling + Pyrogram 35s hidden sleep -> MUST stay NORMAL
- D: Post-throttle recovery hysteresis (spikes don't recover; avg >= exit_avg_kbps for exit_stable_sec recovers cleanly)
- E: Spike immunity (intermittent spikes & single-tick boundary straddling do NOT reset sustain timer; continuous flow DOES reset)
- F: Old/missing config keys -> V3 defaults apply automatically; snapshot schema 100% backward compatible (incl. pin_status integration & state.elapsed)
- G: Deep stall (no_progress 90s), continuous micro-trickle (<5 KB/s), FloodWait 420 freeze, shadow_mode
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

from module.pin_status import ThrottlePinManager
from module.throttle import GlobalThrottleState, PinStatusConfig, RateLimitConfig


class _MiniPinBot:
    """Minimal fake Bot client to verify ThrottlePinManager consumes V3 snapshots cleanly."""

    def __init__(self) -> None:
        self.next_id = 500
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
    """Deterministic virtual clock wrapper around GlobalThrottleState."""

    def __init__(self, config: Optional[RateLimitConfig] = None, start: float = 0.0) -> None:
        self.now = float(start)
        self.state = GlobalThrottleState(config or RateLimitConfig(), clock=lambda: self.now)

    def register_tasks(self, count: int, *, total_size: int = 500 * 1024 * 1024, start_offset: int = 0) -> list[str]:
        keys = []
        for i in range(count):
            k = f"chat_{i + 1}"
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
        return self.state.evaluate(self.now, flood_active=flood_active, global_paused=global_paused)


class TestRateLimitV3(unittest.TestCase):
    # ------------------------------------------------------------------
    # A: Zero-speed dominant + intermittent spikes -> MUST THROTTLE
    # ------------------------------------------------------------------
    def test_a1_field_replay_five_tasks_16mib_136kbps_burst_stall(self):
        """Reproduce exact 2026-12-07 field incident:
        5 active tasks, 16 MiB / 120s (avg_kbps = 136.5 KB/s > 80 KB/s threshold!),
        arriving as 4 bursts of 4 MiB every 30s (long zero stalls + brief spikes).
        V2 missed this completely; V3 MUST detect THROTTLED via stall_pattern.
        """
        sim = _ClockSim(start=0.0)
        total = 500 * 1024 * 1024
        keys = sim.register_tasks(5, total_size=total)
        downs = {k: 0 for k in keys}

        entered_dec = None
        entered_at = None
        for t in range(1, 200):
            sim.now = float(t)
            # Every 30s (t=28, 58, 88, 118, 148, 178): 4 of 5 tasks each deliver 1 MiB chunk in 1s
            # Over any 120s window: 4 bursts * 4 MiB = 16 MiB = 16,777,216 B => avg_kbps = 136.5 KB/s!
            if t % 30 == 28:
                for idx in range(4):
                    k = keys[(t // 30 + idx) % 5]
                    downs[k] += 1024 * 1024
                    sim.state.record_bytes(k, downs[k], total, task_id=str(idx + 1), now=float(t))
            if t % 5 == 0:
                dec = sim.tick()
                if dec.action == "enter":
                    entered_dec = dec
                    entered_at = t

        self.assertIsNotNone(entered_dec, "5-task 16 MiB/120s burst-stall MUST trigger THROTTLED")
        self.assertTrue(sim.state.throttled)
        self.assertEqual(entered_dec.trigger_reason, "stall_pattern")
        self.assertGreater(entered_dec.avg_kbps, 80.0, "120s avg is > 80 KB/s, proving V2 average check alone fails")
        self.assertGreaterEqual(entered_dec.zero_bucket_ratio, 0.60)
        self.assertLess(entered_dec.p50_kbps, 5.0)
        self.assertEqual(entered_dec.active_tasks, 5)
        self.assertIsNotNone(entered_at)
        self.assertLessEqual(entered_at, 120)

        # Verify exact 16 MiB = 136.5 KB/s arithmetic when 4 bursts sit inside 120s window
        snap = sim.state.get_snapshot(now=150.0)
        self.assertTrue(snap["active"])
        self.assertEqual(snap["active_tasks"], 5)
        self.assertEqual(snap["trigger_reason"], "stall_pattern")
        self.assertEqual(snap["window_bytes"], 16 * 1024 * 1024)
        self.assertAlmostEqual(snap["avg_kbps"], 136.5, places=1)
        self.assertGreaterEqual(snap["zero_bucket_ratio"], 0.80)
        self.assertEqual(snap["p50_kbps"], 0.0)
        self.assertGreater(snap["elapsed"], 0)

    def test_a2_synthetic_zero_dominant_with_100_200kbps_spikes(self):
        """Synthetic sequence: mostly 0 KB/s, every 15s a 1-2s spike of 150 KB/s (total 300 KB/15s).
        60s / 5s buckets -> 8/12 zero (0.67 >= 0.60), p50 = 0.0 < 5.0 -> MUST enter THROTTLED.
        """
        sim = _ClockSim(start=0.0)
        total = 300 * 1024 * 1024
        keys = sim.register_tasks(3, total_size=total)
        downs = {k: 0 for k in keys}

        entered_dec = None
        for t in range(1, 180):
            sim.now = float(t)
            # Spike at t % 15 in (13, 14): 150 KB/s aggregate across all 3 tasks (50 KB/s each)
            # so no task is individually starved (>30s), isolating pure global stall_pattern.
            if t % 15 in (13, 14):
                for idx, k in enumerate(keys):
                    downs[k] += 50 * 1024
                    sim.state.record_bytes(k, downs[k], total, task_id=str(idx + 1), now=float(t))
            if t % 5 == 0:
                dec = sim.tick()
                if dec.action == "enter":
                    entered_dec = dec

        self.assertIsNotNone(entered_dec, "Zero-dominant + 150 KB/s 2s spikes every 15s MUST trigger THROTTLED")
        self.assertTrue(sim.state.throttled)
        self.assertEqual(entered_dec.trigger_reason, "stall_pattern")
        self.assertGreaterEqual(entered_dec.zero_bucket_ratio, 0.60)
        self.assertEqual(entered_dec.p50_kbps, 0.0)
        # Note no_progress_sec never reached 90s because spikes reset it every 15s
        self.assertLess(entered_dec.no_progress_sec, 20.0)

    # ------------------------------------------------------------------
    # B: Steady low speed > p50 threshold -> MUST NOT THROTTLE
    # ------------------------------------------------------------------
    def test_b1_steady_60kbps_multi_task_not_throttled(self):
        """5 tasks steadily delivering 60 KB/s aggregate (300 KB every 5s) -> zero_ratio=0, p50=60 -> NORMAL."""
        sim = _ClockSim(start=0.0)
        total = 300 * 1024 * 1024
        keys = sim.register_tasks(5, total_size=total)
        downs = {k: 0 for k in keys}

        for t in range(1, 301):
            sim.now = float(t)
            # Steady 12 KB/s per task * 5 tasks = 60 KB/s continuous
            for idx, k in enumerate(keys):
                downs[k] += 12 * 1024
                sim.state.record_bytes(k, downs[k], total, task_id=str(idx + 1), now=float(t))
            if t % 5 == 0:
                dec = sim.tick()
                self.assertFalse(dec.throttled, f"Steady 60 KB/s multi-task false positive at t={t}")

        snap = sim.state.get_snapshot(now=300.0)
        self.assertFalse(snap["active"])
        self.assertEqual(snap["zero_bucket_ratio"], 0.0)
        self.assertAlmostEqual(snap["p50_kbps"], 60.0, delta=0.5)
        self.assertAlmostEqual(snap["avg_kbps"], 60.0, delta=0.5)

    def test_b2_steady_low_speed_single_task_40_and_60kbps_not_throttled(self):
        """Single task steady 60 KB/s and steady 40 KB/s -> MUST stay NORMAL."""
        for rate_kbps in (60, 40):
            sim = _ClockSim(start=0.0)
            total = 300 * 1024 * 1024
            keys = sim.register_tasks(1, total_size=total)
            down = 0
            for t in range(1, 260):
                sim.now = float(t)
                if t % 5 == 0:
                    down += rate_kbps * 5 * 1024
                    sim.state.record_bytes(keys[0], down, total, task_id="1", now=float(t))
                    dec = sim.tick()
                    self.assertFalse(dec.throttled, f"Steady {rate_kbps} KB/s single task false positive at t={t}")
            self.assertEqual(sim.state.last_eval_zero_bucket_ratio, 0.0)
            self.assertAlmostEqual(sim.state.last_eval_p50_kbps, float(rate_kbps), delta=0.5)

    def test_b3_pyrogram_1mib_chunks_130_to_230kbps_not_throttled(self):
        """Normal slow-proxy fluctuation 130-230 KB/s in 1 MiB chunks (1 chunk every 4-8s) -> NORMAL."""
        sim = _ClockSim(start=0.0)
        total = 500 * 1024 * 1024
        keys = sim.register_tasks(1, total_size=total)
        down = 0
        for t in range(1, 360):
            sim.now = float(t)
            rate = 130 if (t // 60) % 2 == 0 else 230
            interval = max(1, int(round(1024 / rate)))
            if t % interval == 0:
                down += 1024 * 1024
                sim.state.record_bytes(keys[0], down, total, task_id="1", now=float(t))
            if t % 5 == 0:
                dec = sim.tick()
                self.assertFalse(dec.throttled, f"Normal 130-230 KB/s Pyrogram chunks false positive at t={t}")

    # ------------------------------------------------------------------
    # C: Normal high speed & Pyrogram hidden sleep -> MUST NOT THROTTLE
    # ------------------------------------------------------------------
    def test_c1_normal_high_speed_not_throttled(self):
        """5 tasks downloading at 600 KB/s total -> zero_ratio=0.0, p50=600 -> NORMAL."""
        sim = _ClockSim(start=0.0)
        total = 500 * 1024 * 1024
        keys = sim.register_tasks(5, total_size=total)
        downs = {k: 0 for k in keys}
        for t in range(1, 240):
            sim.now = float(t)
            for idx, k in enumerate(keys):
                downs[k] += 120 * 1024
                sim.state.record_bytes(k, downs[k], total, task_id=str(idx + 1), now=float(t))
            if t % 5 == 0:
                dec = sim.tick()
                self.assertFalse(dec.throttled)
        self.assertEqual(sim.state.last_eval_zero_bucket_ratio, 0.0)
        self.assertGreater(sim.state.last_eval_p50_kbps, 500.0)

    def test_c2_fast_sibling_and_pyrogram_35s_hidden_sleep_not_throttled(self):
        """1 fast sibling (500 KB/s) + 1 slow task, AND 35s Pyrogram hidden sleep -> NORMAL."""
        sim = _ClockSim(start=0.0)
        total = 500 * 1024 * 1024
        keys = sim.register_tasks(2, total_size=total)
        d0 = d1 = 0
        for t in range(1, 300):
            sim.now = float(t)
            if not (120 <= t <= 155):  # 35s hidden sleep
                d0 += 500 * 1024
                sim.state.record_bytes(keys[0], d0, total, task_id="1", now=float(t))
                if t % 20 == 0:
                    d1 += 200 * 1024
                    sim.state.record_bytes(keys[1], d1, total, task_id="2", now=float(t))
            if t % 5 == 0:
                dec = sim.tick()
                self.assertFalse(dec.throttled, f"False positive during fast sibling / 35s hidden sleep at t={t}")

    # ------------------------------------------------------------------
    # D: Recovery hysteresis after THROTTLED -> exit requires avg >= exit_avg_kbps for exit_stable_sec
    # ------------------------------------------------------------------
    def test_d_recovery_hysteresis_exit_condition(self):
        """Enter THROTTLED via stall_pattern; intermittent spikes & short recovery (<60s) do NOT exit;
        sustained >= 200 KB/s for >= 60s exits cleanly and activates cooldown.
        """
        sim = _ClockSim(start=0.0)
        total = 800 * 1024 * 1024
        keys = sim.register_tasks(2, total_size=total)
        down = 0
        down2 = 0

        entered_at = None
        exited_at = None
        for t in range(1, 500):
            sim.now = float(t)
            if t < 160:
                # Phase 1: stall + occasional 150 KB/s 2s spike every 20s -> enters THROTTLED
                if t % 20 in (18, 19):
                    down += 150 * 1024
                    sim.state.record_bytes(keys[0], down, total, task_id="1", now=float(t))
            elif t < 240:
                # Phase 2: 2 MiB spike every 25s (still < 200 KB/s avg over 60s) -> MUST stay THROTTLED
                if (t - 160) % 25 == 5:
                    down += 2 * 1024 * 1024
                    sim.state.record_bytes(keys[0], down, total, task_id="1", now=float(t))
            elif t < 280:
                # Phase 3: brief 40s recovery at 300 KB/s (< 60s exit_stable_sec) -> MUST NOT exit yet
                down += 150 * 1024
                down2 += 150 * 1024
                sim.state.record_bytes(keys[0], down, total, task_id="1", now=float(t))
                sim.state.record_bytes(keys[1], down2, total, task_id="2", now=float(t))
            elif t < 310:
                # Phase 4: drops back to 0 for 30s -> resets exit_stable_since
                pass
            else:
                # Phase 5: genuine sustained recovery at 350 KB/s across both tasks -> exits cleanly
                down += 200 * 1024
                down2 += 150 * 1024
                sim.state.record_bytes(keys[0], down, total, task_id="1", now=float(t))
                sim.state.record_bytes(keys[1], down2, total, task_id="2", now=float(t))

            if t % 5 == 0:
                dec = sim.tick()
                if dec.action == "enter":
                    entered_at = t
                elif dec.action == "exit":
                    exited_at = t
                    self.assertGreaterEqual(dec.avg_kbps, 200.0)
                if 160 <= t <= 340 and entered_at is not None:
                    self.assertTrue(sim.state.throttled, f"Must NOT prematurely exit at t={t}")

        self.assertIsNotNone(entered_at)
        self.assertIsNotNone(exited_at, "Sustained 350 KB/s MUST trigger hysteresis exit")
        self.assertGreaterEqual(exited_at, 370)
        self.assertFalse(sim.state.throttled)
        self.assertGreaterEqual(sim.state.cooldown_until, exited_at + 1800)

    # ------------------------------------------------------------------
    # E: Spikes MUST NOT reset sustain timer
    # ------------------------------------------------------------------
    def test_e1_spike_during_sustain_does_not_reset_timer(self):
        """Start sustain timer at t=80 (20s warmup + 60s mature window).
        Inject a 2s 200 KB/s spike at t=94..95 and a 1 MiB burst at t=104 (resetting no_progress_sec to 0!).
        stall_sustain_since MUST NOT reset, triggering THROTTLED right on time at t=110.
        """
        sim = _ClockSim(start=0.0)
        total = 300 * 1024 * 1024
        keys = sim.register_tasks(1, total_size=total)
        down = 0

        entered_at = None
        entered_dec = None
        for t in range(1, 130):
            sim.now = float(t)
            # Earlier occasional spike so it's not pure no_progress
            if t == 50:
                down += 200 * 1024
                sim.state.record_bytes(keys[0], down, total, task_id="1", now=float(t))
            # Mid-sustain spikes at t=94,95 (200 KB/s x 2s) and t=104 (1 MiB burst)
            elif t in (94, 95):
                down += 200 * 1024
                sim.state.record_bytes(keys[0], down, total, task_id="1", now=float(t))
            elif t == 104:
                down += 1024 * 1024
                sim.state.record_bytes(keys[0], down, total, task_id="1", now=float(t))

            if t % 5 == 0:
                dec = sim.tick()
                if t == 80:
                    self.assertEqual(sim.state.stall_sustain_since, 80.0)
                if t in (95, 100, 105):
                    # Sustain timer MUST stay pinned at 80.0 despite spikes!
                    self.assertEqual(
                        sim.state.stall_sustain_since,
                        80.0,
                        f"Spike at t={t} MUST NOT reset stall_sustain_since",
                    )
                if dec.action == "enter":
                    entered_at = t
                    entered_dec = dec

        self.assertEqual(entered_at, 110, f"Expected uninterrupted sustain entry at t=110, got {entered_at}")
        self.assertEqual(entered_dec.trigger_reason, "stall_pattern")
        self.assertLess(entered_dec.no_progress_sec, 10.0, "no_progress_sec was reset by t=104 burst, proving stall_pattern won")

    def test_e2_boundary_straddle_spike_grace_and_continuous_reset(self):
        """A single borderline tick (0.40 <= zero_ratio < 0.60) preserves stall_sustain_since
        within stall_spike_grace_sec, while continuous traffic (zero_ratio < 0.40) resets it immediately.
        """
        cfg = RateLimitConfig(
            startup_grace_sec=0.0,
            stall_window_sec=60,
            stall_bucket_sec=5,
            stall_zero_bucket_ratio=0.60,
            stall_p50_kbps=5.0,
            stall_enter_sustain_sec=30.0,
            stall_spike_grace_sec=10.0,
            stall_reset_zero_bucket_ratio=0.40,
        )
        sim = _ClockSim(config=cfg, start=1000.0)
        total = 300 * 1024 * 1024
        keys = sim.register_tasks(1, total_size=total)
        down = 0

        # Establish eligible_since at t=1000, mature at t=1060 with 4 sparse buckets (zero_ratio = 8/12 = 0.67)
        sim.tick()
        for t_spike in (1010, 1025, 1040, 1055):
            sim.now = float(t_spike)
            down += 200 * 1024
            sim.state.record_bytes(keys[0], down, total, task_id="1", now=float(t_spike))

        sim.now = 1060.0
        sim.tick()
        self.assertEqual(sim.state.stall_sustain_since, 1060.0)

        # At t=1065: add one extra bucket (t=1064) so 5/12 non-zero -> zero_ratio = 7/12 = 0.583 (borderline!)
        sim.now = 1064.0
        down += 200 * 1024
        sim.state.record_bytes(keys[0], down, total, task_id="1", now=1064.0)
        sim.now = 1065.0
        dec_65 = sim.tick()
        self.assertAlmostEqual(dec_65.zero_bucket_ratio, 7 / 12, places=2)
        # MUST NOT reset stall_sustain_since because 0.583 >= 0.40 and within 10s spike grace
        self.assertEqual(sim.state.stall_sustain_since, 1060.0)

        # At t=1070: t=1010 falls out of [1011..1070], back to 4/12 non-zero -> zero_ratio = 8/12 = 0.67 -> continues seamlessly!
        sim.now = 1070.0
        dec_70 = sim.tick()
        self.assertGreaterEqual(dec_70.zero_bucket_ratio, 0.60)
        self.assertEqual(sim.state.stall_sustain_since, 1060.0)

        # Now feed continuous 60 KB/s traffic across 8 consecutive 5s buckets -> zero_ratio drops < 0.40 -> resets immediately!
        for t in range(1071, 1111):
            sim.now = float(t)
            down += 60 * 1024
            sim.state.record_bytes(keys[0], down, total, task_id="1", now=float(t))
            if t % 5 == 0:
                sim.tick()
        self.assertEqual(sim.state.stall_sustain_since, 0.0)
        self.assertFalse(sim.state.throttled)

    # ------------------------------------------------------------------
    # F: Old config missing V3 keys -> defaults apply & snapshot schema compat
    # ------------------------------------------------------------------
    def test_f_backward_compatible_config_and_snapshot_schema(self):
        """Missing rate_limit section OR V2-only config dict must populate all V3 defaults cleanly,
        and get_snapshot() must preserve every V2/legacy key expected by pin_status & WebUI.
        """
        cfg_none = RateLimitConfig.from_dict(None)
        cfg_v2_legacy = RateLimitConfig.from_dict(
            {
                "enabled": True,
                "shadow_mode": False,
                "window_sec": 120,
                "enter_avg_kbps": 80,
                "no_progress_sec": 90,
                "exit_avg_kbps": 200,
                "exit_stable_sec": 60,
            }
        )
        for cfg in (cfg_none, cfg_v2_legacy):
            self.assertEqual(cfg.stall_window_sec, 60)
            self.assertEqual(cfg.stall_bucket_sec, 5)
            self.assertAlmostEqual(cfg.stall_zero_bucket_ratio, 0.60)
            self.assertAlmostEqual(cfg.stall_p50_kbps, 5.0)
            self.assertAlmostEqual(cfg.stall_enter_sustain_sec, 30.0)
            self.assertAlmostEqual(cfg.stall_spike_grace_sec, 10.0)
            self.assertAlmostEqual(cfg.stall_reset_zero_bucket_ratio, 0.40)

        # Verify custom V3 overrides parse & clamp safely
        cfg_custom = RateLimitConfig.from_dict(
            {
                "stall_window_sec": 90,
                "stall_bucket_sec": 10,
                "stall_zero_bucket_ratio": 0.70,
                "stall_p50_kbps": 8.5,
                "stall_enter_sustain_sec": 45,
                "stall_spike_grace_sec": 15,
                "stall_reset_zero_bucket_ratio": 0.35,
            }
        )
        self.assertEqual(cfg_custom.stall_window_sec, 90)
        self.assertEqual(cfg_custom.stall_bucket_sec, 10)
        self.assertAlmostEqual(cfg_custom.stall_zero_bucket_ratio, 0.70)
        self.assertAlmostEqual(cfg_custom.stall_p50_kbps, 8.5)
        self.assertAlmostEqual(cfg_custom.stall_enter_sustain_sec, 45.0)
        self.assertAlmostEqual(cfg_custom.stall_spike_grace_sec, 15.0)
        self.assertAlmostEqual(cfg_custom.stall_reset_zero_bucket_ratio, 0.35)

        # Verify snapshot schema retains ALL V2/legacy keys + adds V3 keys, and pin_status consumes it cleanly
        sim = _ClockSim(config=cfg_v2_legacy, start=1000.0)
        keys = sim.register_tasks(2, total_size=200 * 1024 * 1024)
        down = 0
        for dt in range(1, 130):
            sim.now = 1000.0 + dt
            if dt % 25 == 0:
                down += 200 * 1024
                sim.state.record_bytes(keys[0], down, 200 * 1024 * 1024, task_id="1", now=sim.now)
            if dt % 5 == 0:
                sim.tick()

        self.assertTrue(sim.state.throttled)
        snap = sim.state.get_snapshot(now=1145.0)
        required_v2_keys = {
            "active",
            "elapsed",
            "avg_kbps",
            "window_bytes",
            "window_sec",
            "no_progress_sec",
            "active_tasks",
            "trigger_reason",
            "threshold_kbps",
            "exit_threshold_kbps",
            "zero_bucket_ratio",
            "shadow_mode",
            "shadow_throttled",
            "notified",
            "since",
            "recovery_since",
            "last_active_time",
        }
        required_v3_keys = {
            "p50_kbps",
            "stall_window_sec",
            "stall_bucket_sec",
            "stall_sustain_sec",
            "stall_zero_bucket_threshold",
            "stall_p50_threshold_kbps",
        }
        self.assertTrue(required_v2_keys.issubset(snap.keys()))
        self.assertTrue(required_v3_keys.issubset(snap.keys()))
        self.assertTrue(snap["active"])
        self.assertGreater(snap["elapsed"], 0)

        # Feed snapshot directly into ThrottlePinManager to prove pin_status compatibility
        async def _verify_pin():
            pin_mgr = ThrottlePinManager(PinStatusConfig(enabled=True, keep_after_recover_sec=0), clock=lambda: 1145.0)
            bot = _MiniPinBot()
            act = await pin_mgr.sync_state(
                bot,
                1433424589,
                flood_snapshot={"active": False, "remaining": 0},
                throttle_snapshot=snap,
                flood_min_notify_sec=30.0,
                action_hint="enter",
            )
            self.assertEqual(act, "pinned")
            self.assertEqual(len(bot.pinned), 1)
            # Steady-state tick must stay strict no-op
            act2 = await pin_mgr.sync_state(
                bot,
                1433424589,
                flood_snapshot={"active": False, "remaining": 0},
                throttle_snapshot=sim.state.get_snapshot(now=1160.0),
                flood_min_notify_sec=30.0,
            )
            self.assertEqual(act2, "noop")

        asyncio.run(_verify_pin())

    # ------------------------------------------------------------------
    # G: Deep stall (no_progress 90s), continuous micro-trickle (<5 KB/s), FloodWait freeze, shadow_mode
    # ------------------------------------------------------------------
    def test_g_no_progress_micro_trickle_flood_freeze_and_shadow(self):
        # 1a) Pure 0 B/s deep stall on 1 task with default config: both stall_pattern (60+30=90s)
        #     and no_progress (90s) trigger at t=110 -> priority stall_pattern > no_progress wins.
        sim_np = _ClockSim(start=0.0)
        sim_np.register_tasks(1, total_size=200 * 1024 * 1024)
        entered_at = None
        reason = ""
        for t in range(5, 130, 5):
            sim_np.now = float(t)
            dec = sim_np.tick()
            if dec.action == "enter":
                entered_at = t
                reason = dec.trigger_reason
        self.assertEqual(entered_at, 110)
        self.assertEqual(reason, "stall_pattern")

        # 1b) When no_progress_sec triggers before stall_pattern matures (e.g. 60s), no_progress fires.
        sim_np2 = _ClockSim(config=RateLimitConfig(no_progress_sec=60.0), start=0.0)
        sim_np2.register_tasks(1, total_size=200 * 1024 * 1024)
        entered_at2 = None
        reason2 = ""
        for t in range(5, 130, 5):
            sim_np2.now = float(t)
            dec = sim_np2.tick()
            if dec.action == "enter":
                entered_at2 = t
                reason2 = dec.trigger_reason
        self.assertEqual(entered_at2, 80)
        self.assertEqual(reason2, "no_progress")

        # 2) Continuous 2 KB/s micro-trickle (zero_ratio=0.0, p50=2.0 < 5.0, avg_120=2.0 < 50) -> low_throughput
        sim_tr = _ClockSim(start=0.0)
        keys = sim_tr.register_tasks(1, total_size=200 * 1024 * 1024)
        down = 0
        for t in range(1, 160):
            sim_tr.now = float(t)
            down += 2 * 1024
            sim_tr.state.record_bytes(keys[0], down, 200 * 1024 * 1024, task_id="1", now=float(t))
            if t % 5 == 0:
                sim_tr.tick()
        self.assertTrue(sim_tr.state.throttled)
        self.assertEqual(sim_tr.state.trigger_reason, "low_throughput")

        # 3) FloodWait 420 active freezes stall_pattern evaluation & post-end grace applies
        sim_fw = _ClockSim(start=0.0)
        sim_fw.register_tasks(2, total_size=200 * 1024 * 1024)
        for t in range(5, 160, 5):
            sim_fw.now = float(t)
            sim_fw.tick(flood_active=True)
        self.assertFalse(sim_fw.state.throttled)
        for t in range(160, 275, 5):
            sim_fw.now = float(t)
            sim_fw.tick(flood_active=False)
        self.assertFalse(sim_fw.state.throttled)

        # 4) Shadow mode evaluates internally but keeps snapshot active=False
        sim_sh = _ClockSim(config=RateLimitConfig(shadow_mode=True), start=0.0)
        keys_sh = sim_sh.register_tasks(2, total_size=200 * 1024 * 1024)
        down_sh = 0
        for t in range(1, 140):
            sim_sh.now = float(t)
            if t % 20 == 18:
                down_sh += 200 * 1024
                sim_sh.state.record_bytes(keys_sh[0], down_sh, 200 * 1024 * 1024, task_id="1", now=float(t))
            if t % 5 == 0:
                sim_sh.tick()
        self.assertTrue(sim_sh.state.throttled)
        snap_sh = sim_sh.state.get_snapshot(now=140.0)
        self.assertFalse(snap_sh["active"])
        self.assertTrue(snap_sh["shadow_mode"])
        self.assertTrue(snap_sh["shadow_throttled"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
