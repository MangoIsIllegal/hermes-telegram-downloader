"""Unit tests for WebUI global speed display smoothing, formatting, and frontend contract.

Pure stdlib runnable (no Pyrogram / Flask required; runs additional Flask endpoint checks
when Flask is available). Covers:
- Uniform fine-grained byte stream -> exact smooth speed
- Periodic 1 MiB Pyrogram chunk stream -> smooth near true mean (no 102.4/0 binary toggle)
- Production 2026-12-07 2x1MiB burst replay -> smooth near true mean (no flat 204.8KB/s / 0.0b/s)
- Sudden stall after high speed / single burst -> strictly monotonic decay to 0 (no upward bounce)
- Fast recovery & fresh task takeoff responsiveness
- Idle / paused / placeholder / completed -> 0 and unified "0.00 B/s"
- format_byte / format_speed unified "X.XX UNIT/s" formatting contract
- O(1) performance budget & zero side-effects on evaluate()
- Inline JS syntax check (node --check) & frontend telemetry/wake contract
"""

from __future__ import annotations

import math
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from module.throttle import GlobalThrottleState, RateLimitConfig
from utils.format import format_byte, format_speed

MB = 1024 * 1024


class _FakeClock:
    def __init__(self, start: float = 1000.0):
        self.t = float(start)

    def __call__(self) -> float:
        return self.t

    def set(self, val: float) -> None:
        self.t = float(val)


class TestSpeedDisplaySmoothing(unittest.TestCase):
    def _make_state(self, start: float = 1000.0):
        clk = _FakeClock(start)
        st = GlobalThrottleState(RateLimitConfig(), clock=clk)
        st.reset(now=start, skip_startup_grace=True)
        return st, clk

    def test_01_uniform_fine_grained_stream_is_exact(self):
        """Steady 50 KB/s arriving every 1s -> exact 51,200 B/s (50.00 KB/s)."""
        st, clk = self._make_state(1000.0)
        total_size = 100 * MB
        st.register_active_task("c_1", task_id="1", total_size=total_size, now=1000.0)
        down = 0
        for dt in range(1, 91):
            clk.set(1000.0 + dt)
            down += 50 * 1024
            st.record_bytes("c_1", down, total_size, task_id="1", now=clk.t)

        samples = []
        for dt in range(91, 111):
            clk.set(1000.0 + dt)
            down += 50 * 1024
            st.record_bytes("c_1", down, total_size, task_id="1", now=clk.t)
            bps = st.get_recent_speed_bps(now=clk.t, window_sec=10)
            samples.append(bps)

        for bps in samples:
            self.assertAlmostEqual(bps, 50 * 1024, delta=64)
            self.assertEqual(format_speed(bps), "50.00 KB/s")

    def test_02_periodic_1mib_chunk_stream_smooth_near_true_mean(self):
        """1 MiB every 20s (true mean 51.2 KB/s): no 102.4/0 binary toggle, smooth near mean."""
        st, clk = self._make_state(1000.0)
        total_size = 100 * MB
        st.register_active_task("c_1", task_id="1", total_size=total_size, now=1000.0)
        down = 0
        samples_kbps = []
        for dt in range(1, 141):
            clk.set(1000.0 + dt)
            if dt % 20 == 0:
                down += MB
                st.record_bytes("c_1", down, total_size, task_id="1", now=clk.t)
            if dt >= 80:
                bps = st.get_recent_speed_bps(now=clk.t, window_sec=10)
                samples_kbps.append(bps / 1024.0)

        mean_kbps = sum(samples_kbps) / len(samples_kbps)
        # True mean is 1024 / 20 = 51.2 KB/s
        self.assertGreater(min(samples_kbps), 25.0, f"Must not drop to 0 between 1MiB chunks: min={min(samples_kbps):.1f}")
        self.assertLess(max(samples_kbps), 90.0, f"Must not spike to 102.4KB/s plateau: max={max(samples_kbps):.1f}")
        self.assertAlmostEqual(mean_kbps, 51.2, delta=2.0)

    def test_03_field_replay_2mib_burst_no_204_8_to_0_toggle(self):
        """Replay 2026-12-07 2x1MiB bursts every 25s (true mean 81.9 KB/s):
        Old 10s boxcar froze at 204.8KB/s for 10s then dropped to 0.0b/s for 15s.
        Smoothed output must stay smooth near 81.9 KB/s with no flat plateau and no 0 cliff.
        """
        for mode in ("same_sec", "adjacent_sec"):
            with self.subTest(mode=mode):
                st, clk = self._make_state(2000.0)
                total_size = 200 * MB
                st.register_active_task("c_1", task_id="1", total_size=total_size, now=2000.0)
                st.register_active_task("c_2", task_id="2", total_size=total_size, now=2000.0)
                d1 = 0
                d2 = 0
                samples_kbps = []
                for dt in range(1, 151):
                    clk.set(2000.0 + dt)
                    if dt % 25 == 0:
                        d1 += MB
                        st.record_bytes("c_1", d1, total_size, task_id="1", now=clk.t)
                        if mode == "same_sec":
                            d2 += MB
                            st.record_bytes("c_2", d2, total_size, task_id="2", now=clk.t)
                    elif mode == "adjacent_sec" and dt % 25 == 1 and dt > 1:
                        d2 += MB
                        st.record_bytes("c_2", d2, total_size, task_id="2", now=clk.t)

                    if dt >= 75:
                        bps = st.get_recent_speed_bps(now=clk.t, window_sec=10)
                        samples_kbps.append(bps / 1024.0)

                mean_kbps = sum(samples_kbps) / len(samples_kbps)
                self.assertGreater(min(samples_kbps), 35.0, f"{mode}: must not collapse to 0")
                self.assertLess(max(samples_kbps), 160.0, f"{mode}: must not hit 204.8KB/s plateau")
                self.assertAlmostEqual(mean_kbps, 81.92, delta=3.0)

                # Verify no flat plateau of 3+ consecutive identical readings
                flat_runs = 0
                for i in range(2, len(samples_kbps)):
                    if (
                        abs(samples_kbps[i] - samples_kbps[i - 1]) < 0.05
                        and abs(samples_kbps[i - 1] - samples_kbps[i - 2]) < 0.05
                    ):
                        flat_runs += 1
                self.assertEqual(flat_runs, 0, f"{mode}: speed should vary smoothly, not freeze flat")

    def test_04_sudden_stall_decays_monotonically_without_bounce(self):
        """2 MB/s -> sudden complete stall must decay strictly monotonically to 0."""
        st, clk = self._make_state(3000.0)
        total_size = 500 * MB
        st.register_active_task("c_1", task_id="1", total_size=total_size, now=3000.0)
        down = 0
        for dt in range(1, 101):
            clk.set(3000.0 + dt)
            down += 2 * MB
            st.record_bytes("c_1", down, total_size, task_id="1", now=clk.t)

        seq = []
        for dt in range(100, 163):
            clk.set(3000.0 + dt)
            seq.append(st.get_recent_speed_bps(now=clk.t, window_sec=10))

        # Strictly non-increasing (zero upward bounce)
        for i in range(1, len(seq)):
            self.assertLessEqual(
                seq[i],
                seq[i - 1],
                f"Stall decay bounced up at +{i}s: {seq[i - 1]} -> {seq[i]}",
            )
        self.assertGreater(seq[0], 1900 * 1024)
        self.assertLess(seq[10], 400 * 1024)   # fast decay after 10s stall
        self.assertLess(seq[20], 60 * 1024)    # near-zero after 20s stall
        self.assertEqual(seq[60], 0)           # exact 0 after 60s horizon

    def test_05_single_isolated_burst_then_dead_decays_monotonically(self):
        """Single 2 MiB burst then total silence: no 204.8 plateau, monotonic decay to 0."""
        st, clk = self._make_state(4000.0)
        total_size = 100 * MB
        st.register_active_task("c_1", task_id="1", total_size=total_size, now=4000.0)
        # Task running for 60s, then a single 2 MiB burst at +60s
        clk.set(4060.0)
        st.record_bytes("c_1", 2 * MB, total_size, task_id="1", now=clk.t)

        seq = []
        for dt in range(60, 122):
            clk.set(4000.0 + dt)
            seq.append(st.get_recent_speed_bps(now=clk.t, window_sec=10))

        for i in range(1, len(seq)):
            self.assertLessEqual(seq[i], seq[i - 1])
        self.assertLess(seq[0] / 1024.0, 180.0)
        self.assertEqual(seq[60], 0)

    def test_06_fast_recovery_and_fresh_takeoff(self):
        """Fresh takeoff (1 MiB in 2s) and recovery (0 -> 2 MB/s) respond quickly."""
        # Fresh takeoff
        st, clk = self._make_state(5000.0)
        st.register_active_task("c_1", task_id="1", total_size=100 * MB, now=5000.0)
        clk.set(5002.0)
        st.record_bytes("c_1", MB, 100 * MB, task_id="1", now=5002.0)
        takeoff_kbps = st.get_recent_speed_bps(now=5002.0, window_sec=10) / 1024.0
        self.assertGreater(takeoff_kbps, 300.0, f"Fresh takeoff should not be crushed by 60s div: {takeoff_kbps}")

        # Recovery 0 -> 2 MB/s after 60s idle
        st2, clk2 = self._make_state(6000.0)
        st2.register_active_task("c_2", task_id="2", total_size=500 * MB, now=6000.0)
        down = 0
        for dt in range(60, 71):
            clk2.set(6000.0 + dt)
            down += 2 * MB
            st2.record_bytes("c_2", down, 500 * MB, task_id="2", now=clk2.t)
        rec_kbps = st2.get_recent_speed_bps(now=6070.0, window_sec=10) / 1024.0
        self.assertGreater(rec_kbps, 1600.0, f"Recovery after 10s of 2MB/s should exceed 1600 KB/s, got {rec_kbps}")

    def test_07_idle_paused_placeholder_completed_return_zero(self):
        """Idle, global pause, per-task pause, placeholder-only, and completed all return 0."""
        st, clk = self._make_state(7000.0)
        # Idle
        self.assertEqual(st.get_recent_speed_bps(now=7000.0), 0)
        self.assertEqual(format_speed(st.get_recent_speed_bps(now=7000.0)), "0.00 B/s")

        # Placeholder only (total_size=1)
        st.register_active_task("c_ph", task_id="ph", total_size=1, now=7000.0)
        self.assertEqual(st.get_recent_speed_bps(now=7001.0), 0)

        # Active task with bytes -> non-zero
        st.register_active_task("c_1", task_id="1", total_size=20 * MB, now=7000.0)
        clk.set(7002.0)
        st.record_bytes("c_1", MB, 20 * MB, task_id="1", now=7002.0)
        self.assertGreater(st.get_recent_speed_bps(now=7002.0), 0)

        # Global paused -> 0
        self.assertEqual(st.get_recent_speed_bps(now=7002.0, global_paused=True), 0)

        # Task paused -> 0
        st.mark_task_paused("c_1", now=7003.0)
        self.assertEqual(st.get_recent_speed_bps(now=7003.0), 0)

        # Task resumed -> pre-pause bytes do not leak into freshly resumed window
        clk.set(7010.0)
        st.mark_task_resumed("c_1", now=7010.0)
        self.assertEqual(st.get_recent_speed_bps(now=7010.0), 0)

        # Task completes -> 0
        clk.set(7012.0)
        st.record_bytes("c_1", 20 * MB, 20 * MB, task_id="1", now=7012.0)
        self.assertEqual(st.get_recent_speed_bps(now=7012.0), 0)

    def test_08_format_byte_and_format_speed_unified_contract(self):
        """All speed outputs unify to 'X.XX UNIT/s'; zero is '0.00 B/s' (never '0.0b/s')."""
        self.assertEqual(format_byte(0), "0.00 B")
        self.assertEqual(format_byte(0.5), "0.50 B")
        self.assertEqual(format_byte(512), "512.00 B")
        self.assertEqual(format_byte(1024), "1.00 KB")
        self.assertEqual(format_byte(209715), "204.80 KB")
        self.assertEqual(format_byte(1048576), "1.00 MB")
        self.assertEqual(format_byte(1048576 * 1024), "1.00 GB")

        with self.assertRaises(ValueError):
            format_byte(-1)

        self.assertEqual(format_speed(0), "0.00 B/s")
        self.assertEqual(format_speed(-100), "0.00 B/s")
        self.assertEqual(format_speed(float("nan")), "0.00 B/s")
        self.assertEqual(format_speed(float("inf")), "0.00 B/s")
        self.assertEqual(format_speed(None), "0.00 B/s")
        self.assertEqual(format_speed(51200), "50.00 KB/s")
        self.assertEqual(format_speed(209715), "204.80 KB/s")
        self.assertEqual(format_speed(1572864), "1.50 MB/s")
        self.assertNotIn("0.0b", format_speed(0))

    def test_09_o1_performance_and_evaluate_isolation(self):
        """get_recent_speed_bps stays O(1) and does not alter evaluate() throttle semantics."""
        st, clk = self._make_state(8000.0)
        st.register_active_task("c_1", task_id="1", total_size=200 * MB, now=8000.0)
        down = 0
        for dt in range(1, 121):
            clk.set(8000.0 + dt)
            down += 50 * 1024
            st.record_bytes("c_1", down, 200 * MB, task_id="1", now=clk.t)

        # Warmup & benchmark
        for _ in range(20):
            st.get_recent_speed_bps(now=clk.t, window_sec=10)
        t0 = time.perf_counter()
        iters = 500
        for _ in range(iters):
            st.get_recent_speed_bps(now=clk.t, window_sec=10)
        avg_us = (time.perf_counter() - t0) * 1e6 / iters
        self.assertLess(avg_us, 150.0, f"Expected fast O(1) speed query, got {avg_us:.1f} us")

        # evaluate() still reads raw ring untouched (steady 50 KB/s stays NORMAL under V3)
        dec = st.evaluate(now=clk.t)
        self.assertFalse(dec.throttled)
        self.assertAlmostEqual(dec.avg_kbps, 50.0, delta=0.5)

    def test_10_frontend_inline_js_syntax_and_contracts(self):
        """Extract inline <script> from index.html, validate with node --check & verify guards."""
        html_path = _REPO_ROOT / "module" / "templates" / "index.html"
        html = html_path.read_text(encoding="utf-8")
        scripts = re.findall(r"<script(?:\s[^>]*)?>(.*?)</script>", html, flags=re.S | re.I)
        self.assertGreaterEqual(len(scripts), 1, "Expected inline <script> in index.html")
        main_js = max(scripts, key=len)

        # Contract checks: unified formatting, abort timeout, visibility/wake refresh, null-safe render
        self.assertIn("function formatSpeedBps", main_js)
        self.assertIn("function normalizeSpeedLabel", main_js)
        self.assertIn("download_speed_bps", main_js)
        self.assertIn("AbortController", main_js)
        self.assertIn("visibilitychange", main_js)
        self.assertIn("fetchDownloadStatus(true)", main_js)
        self.assertIn("['#totalSpeed', '#mobSpeed', '#tabSpeed']", main_js)

        node_bin = shutil.which("node")
        if node_bin:
            with tempfile.NamedTemporaryFile("w", suffix=".js", encoding="utf-8", delete=False) as tmp:
                tmp.write(main_js)
                tmp_path = tmp.name
            try:
                res = subprocess.run(
                    [node_bin, "--check", tmp_path],
                    capture_output=True,
                    text=True,
                    timeout=15,
                )
                self.assertEqual(
                    res.returncode,
                    0,
                    f"node --check failed:\nSTDOUT: {res.stdout}\nSTDERR: {res.stderr}",
                )
            finally:
                try:
                    os.remove(tmp_path)
                except OSError:
                    pass

            # Also execute pure helper unit checks in node to verify JS formatter & parser parity
            helper_snippet = (
                re.search(
                    r"function formatSpeedBps[\s\S]*?function parseSpeedToMBs[\s\S]*?\n\}",
                    main_js,
                ).group(0)
                + """
                const assert = require('assert');
                assert.strictEqual(formatSpeedBps(0), '0.00 B/s');
                assert.strictEqual(formatSpeedBps(-5), '0.00 B/s');
                assert.strictEqual(formatSpeedBps(NaN), '0.00 B/s');
                assert.strictEqual(formatSpeedBps(209715), '204.80 KB/s');
                assert.strictEqual(formatSpeedBps(1572864), '1.50 MB/s');
                assert.strictEqual(normalizeSpeedLabel('0.0b/s'), '0.00 B/s');
                assert.strictEqual(normalizeSpeedLabel('204.8KB/s'), '204.80 KB/s');
                assert.strictEqual(normalizeSpeedLabel('', 0), '0.00 B/s');
                assert.strictEqual(normalizeSpeedLabel('anything', 51200), '50.00 KB/s');
                assert.ok(Math.abs(parseSpeedToMBs('204.80 KB/s') - 0.2) < 1e-3);
                assert.strictEqual(parseSpeedToMBs('0.0b/s'), 0);
                """
            )
            res2 = subprocess.run(
                [node_bin, "-e", helper_snippet],
                capture_output=True,
                text=True,
                timeout=15,
            )
            self.assertEqual(
                res2.returncode,
                0,
                f"JS helper checks failed:\nSTDOUT: {res2.stdout}\nSTDERR: {res2.stderr}",
            )

    def test_11_flask_endpoints_unified_speed_format(self):
        """When Flask is installed, verify /get_download_status and /get_download_list share 'X.XX UNIT/s'."""
        try:
            import flask  # noqa: F401
        except ImportError:
            self.skipTest("Flask not installed in stdlib test environment")

        import asyncio
        try:
            asyncio.get_event_loop()
        except RuntimeError:
            asyncio.set_event_loop(asyncio.new_event_loop())

        from module.storage import init_storage
        import module.download_stat as ds
        from module.throttle import global_throttle_state
        from module.web import get_flask_app

        orig_clock = global_throttle_state._clock
        with tempfile.TemporaryDirectory() as td:
            init_storage({"storage": {"backend": "file", "file": {"data_dir": td}}})
            global_throttle_state.reset(skip_startup_grace=True)
            ds.set_download_state(ds.DownloadState.Downloading)
            try:
                client = get_flask_app().test_client()
                r0 = client.get("/get_download_status").get_json()
                self.assertEqual(r0["download_speed"], "0.00 B/s")
                self.assertEqual(r0["download_speed_bps"], 0)
                self.assertEqual(r0["upload_speed"], "0.00 B/s")

                base_now = time.time()
                global_throttle_state._clock = lambda: base_now
                global_throttle_state.register_active_task(
                    "-1001_10", task_id="10", total_size=100 * MB, now=base_now - 60
                )
                for dt in range(59, -1, -1):
                    global_throttle_state.record_bytes(
                        "-1001_10",
                        (60 - dt) * 50 * 1024,
                        100 * MB,
                        task_id="10",
                        now=base_now - dt,
                    )
                r1 = client.get("/get_download_status").get_json()
                self.assertEqual(r1["download_speed"], "50.00 KB/s")
                self.assertAlmostEqual(r1["download_speed_bps"], 51200, delta=64)

                # Verify downloading row with 0 speed formats as "0.00 B/s", never "0.0b/s"
                with ds._sync_lock:
                    ds._download_result["-1001"] = {
                        "10": {
                            "down_byte": 1024,
                            "total_size": 100 * MB,
                            "progress": 0.1,
                            "file_name": "sample.mp4",
                            "start_time": base_now - 20,
                            "end_time": base_now - 10,
                            "download_speed": 0,
                            "each_second_total_download": 0,
                            "task_id": "10",
                            "task_id_display": "10",
                            "source_chat_title": "TestChat",
                        }
                    }
                rows = client.get("/get_download_list?already_down=false").get_json()
                self.assertEqual(len(rows), 1)
                self.assertEqual(rows[0]["download_speed"], "0.00 B/s")
            finally:
                global_throttle_state._clock = orig_clock
                global_throttle_state.reset(skip_startup_grace=True)
                with ds._sync_lock:
                    ds._download_result.clear()


if __name__ == "__main__":
    unittest.main(verbosity=2)
