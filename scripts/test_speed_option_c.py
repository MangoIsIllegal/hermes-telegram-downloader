# -*- coding: utf-8 -*-
"""Option C speed statistics tests: per-task 1s settlement bucket, total = exact sum.

Pure stdlib; no Pyrogram/Flask required.
"""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from module import download_stat as ds


class TestBucketMath(unittest.TestCase):
    def test_accumulate_then_settle_at_one_second(self):
        entry = {
            "down_byte": 1000,
            "total_size": 10_000_000,
            "end_time": 100.0,
            "start_time": 99.0,
            "download_speed": 0,
            "each_second_total_download": 0,
        }
        # <1s: no settlement, accumulator keeps growing, speed unchanged
        speed, end_ts, accum = ds._bucket_settle_speed(entry, 3000, 100.4)
        self.assertEqual(speed, 0)
        self.assertEqual(end_ts, 100.0)
        self.assertEqual(accum, 2000)
        entry["each_second_total_download"] = accum
        # >=1s: settle = bytes occurred within this callback delta over window
        speed, end_ts, accum = ds._bucket_settle_speed(
            {**entry, "down_byte": 3000}, 5000, 101.1
        )
        self.assertEqual(accum, 0)
        self.assertEqual(end_ts, 101.1)
        self.assertEqual(speed, int(4000 / 1.1))

    def test_between_settlements_keeps_previous_speed(self):
        entry = {
            "down_byte": 5000,
            "total_size": 10_000_000,
            "end_time": 200.0,
            "download_speed": 123456,
            "each_second_total_download": 0,
        }
        speed, end_ts, accum = ds._bucket_settle_speed(entry, 5100, 200.2)
        self.assertEqual(speed, 123456)  # keep last settled value
        self.assertEqual(end_ts, 200.0)
        self.assertEqual(accum, 100)

    def test_no_delta_keeps_speed(self):
        entry = {
            "down_byte": 5000,
            "total_size": 10_000_000,
            "end_time": 300.0,
            "download_speed": 777,
            "each_second_total_download": 0,
        }
        speed, _, accum = ds._bucket_settle_speed(entry, 5000, 300.5)
        self.assertEqual(speed, 777)
        self.assertEqual(accum, 0)


class TestEffectiveSpeedAndTotal(unittest.TestCase):
    def setUp(self):
        with ds._sync_lock:
            ds._download_result.clear()
            ds._active_download_keys.clear()
            ds._paused_tasks.clear()
        ds._download_state = ds.DownloadState.Downloading

    def _entry(self, down_byte, total_size, speed, end_time):
        return {
            "down_byte": down_byte,
            "total_size": total_size,
            "download_speed": speed,
            "end_time": end_time,
            "start_time": 0,
            "task_id": 1,
            "task_id_display": "1",
        }

    def test_fresh_and_stale_cutoff(self):
        entry = self._entry(1000, 10_000, 5000, 100.0)
        self.assertEqual(ds._entry_effective_speed_locked(entry, now=103.0), 5000)
        # Option C staleness: >5s without settlement -> 0
        self.assertEqual(ds._entry_effective_speed_locked(entry, now=105.5), 0)

    def test_total_is_exact_sum(self):
        with ds._sync_lock:
            ds._download_result["-100"] = {
                "1": self._entry(1000, 10_000, 3000, 100.0),
                "2": self._entry(2000, 10_000, 7000, 100.0),
                "3": self._entry(3000, 10_000, 9999, 90.0),  # stale -> 0
            }
            ds._active_download_keys.update({("-100", "1"), ("-100", "2"), ("-100", "3")})
        self.assertEqual(ds.get_total_download_speed(now=101.0), 10_000)

    def test_total_zero_when_all_zero(self):
        with ds._sync_lock:
            ds._download_result["-100"] = {"1": self._entry(1000, 10_000, 0, 100.0)}
            ds._active_download_keys.add(("-100", "1"))
        self.assertEqual(ds.get_total_download_speed(now=101.0), 0)

    def test_paused_and_completed_excluded(self):
        with ds._sync_lock:
            ds._download_result["-100"] = {
                "1": self._entry(1000, 10_000, 4000, 100.0),
                "2": self._entry(10_000, 10_000, 4000, 100.0),  # completed
            }
            ds._active_download_keys.update({("-100", "1"), ("-100", "2")})
            ds._paused_tasks.add("-100_1")
        try:
            self.assertEqual(ds.get_total_download_speed(now=101.0), 0)
        finally:
            with ds._sync_lock:
                ds._paused_tasks.clear()


if __name__ == "__main__":
    unittest.main(verbosity=2)
