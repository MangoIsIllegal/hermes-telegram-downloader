"""Global Rate-Limit / Silent-Throttle Detector V3 (Single-Level Global State Machine).

Design principles (RATE_LIMIT_V3):
- Single-level global state: ``NORMAL`` <-> ``THROTTLED`` (no SUSPECTED intermediate state).
- Authoritative 420 FloodWait/FloodPremiumWait is strictly isolated and highest priority.
- Collection and evaluation are physically decoupled:
  - Worker progress callbacks only call O(1) ``record_bytes()`` (zero awaits, zero scans).
  - A single global 5s tick coroutine calls ``evaluate()`` and emits at most 1:1 global notices.
- Primary silent-throttle indicator (V3): trailing ``stall_window_sec`` (default 60s) sampled
  in ``stall_bucket_sec`` (default 5s) buckets -> ``zero_bucket_ratio >= 0.60`` AND median
  bucket speed ``p50_kbps < 5.0`` sustained for ``stall_enter_sustain_sec`` (default 30s).
  Intermittent spikes (e.g. 1-2s @ 100-200 KB/s or 1-4 MiB bursts) do NOT reset the sustain
  timer, catching ISP soft-throttling even when 120s average > 80 KB/s while avoiding false
  positives on steady low-speed links (e.g. continuous 60 KB/s).
"""

from __future__ import annotations

import logging
import math
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Tuple

try:
    from loguru import logger
except ImportError:  # pragma: no cover - stdlib fallback for unit tests
    logger = logging.getLogger("module.throttle")  # type: ignore[assignment]


_RESUME_SPIKE_GUARD_BYTES = 2 * 1024 * 1024  # > 2 Pyrogram 1MB chunks on first callback => resume baseline


def _as_bool(val: Any, default: bool) -> bool:
    if isinstance(val, bool):
        return val
    if isinstance(val, str):
        low = val.strip().lower()
        if low in ("true", "1", "yes", "on"):
            return True
        if low in ("false", "0", "no", "off"):
            return False
    if isinstance(val, (int, float)):
        return bool(val)
    return default


def _as_float(val: Any, default: float, *, minimum: Optional[float] = None) -> float:
    try:
        out = float(val)
    except (TypeError, ValueError):
        return default
    if minimum is not None and out < minimum:
        return minimum
    return out


def _as_int(val: Any, default: int, *, minimum: Optional[int] = None) -> int:
    try:
        out = int(val)
    except (TypeError, ValueError):
        return default
    if minimum is not None and out < minimum:
        return minimum
    return out


@dataclass
class PinStatusConfig:
    """Configuration for Bot DM pinned rate-limit status card.

    Updates occur ONLY on state transitions (enter / upgrade / downgrade / recover / idle_reset),
    with NO periodic edit refresh timer.
    """

    enabled: bool = True
    keep_after_recover_sec: int = 60
    delete_on_recover: bool = True
    replace_enter_notify: bool = True
    pin_service_msg_cleanup: bool = True

    @classmethod
    def from_dict(cls, data: Optional[dict]) -> "PinStatusConfig":
        if not isinstance(data, dict):
            return cls()
        keep_raw = data.get("keep_after_recover_sec")
        if keep_raw is None:
            keep_raw = data.get("keep_after_recover")
        keep_sec = _as_int(keep_raw, 60, minimum=0)
        if keep_sec > 600:
            keep_sec = 600
        return cls(
            enabled=_as_bool(data.get("enabled"), True),
            keep_after_recover_sec=keep_sec,
            delete_on_recover=_as_bool(data.get("delete_on_recover"), True),
            replace_enter_notify=_as_bool(data.get("replace_enter_notify"), True),
            pin_service_msg_cleanup=_as_bool(data.get("pin_service_msg_cleanup"), True),
        )


@dataclass
class RateLimitConfig:
    """Configuration for Global Rate-Limit Detection V3 (backward compatible with V2 configs).

    Defaults take effect automatically when ``rate_limit:`` or V3 keys are omitted from config.yaml.
    """

    enabled: bool = True
    shadow_mode: bool = False
    tick_interval_sec: float = 5.0
    min_active_tasks: int = 1
    window_sec: int = 120
    enter_avg_kbps: float = 80.0
    enter_bytes_threshold: Optional[int] = None
    single_task_enter_avg_kbps: float = 50.0
    single_task_zero_bucket_ratio: float = 0.50
    no_progress_sec: float = 90.0
    # V3 primary stall-pattern parameters (zero-bucket ratio + p50 bucket speed + spike-immune sustain)
    stall_window_sec: int = 60
    stall_bucket_sec: int = 5
    stall_zero_bucket_ratio: float = 0.60
    stall_p50_kbps: float = 5.0
    stall_enter_sustain_sec: float = 30.0
    stall_spike_grace_sec: float = 10.0
    stall_reset_zero_bucket_ratio: float = 0.40
    # V3.1 per-task starvation parameters (parallel to global stall_pattern; eligible >= 2 only)
    min_active_tasks_starvation: int = 2
    starve_gap_sec: float = 30.0
    starve_ratio_threshold: float = 0.60
    starve_sustain_sec: float = 30.0
    starve_exit_ratio: float = 0.20
    starve_spike_grace_sec: float = 10.0
    exit_window_sec: int = 60
    exit_avg_kbps: float = 200.0
    exit_bytes_threshold: Optional[int] = None
    exit_stable_sec: float = 60.0
    exit_max_stall_sec: float = 15.0
    idle_grace_sec: float = 300.0
    cooldown_sec: float = 1800.0
    reconnect_grace_sec: float = 120.0
    flood_wait_notify_min_sec: float = 30.0
    startup_grace_sec: float = 20.0
    min_file_size_mb: float = 5.0
    hard_cap_window_sec: float = 7200.0
    hard_cap_max_notifies: int = 2
    pin_status: PinStatusConfig = field(default_factory=PinStatusConfig)

    @property
    def warmup_sec(self) -> float:
        return self.startup_grace_sec

    @property
    def min_file_size_bytes(self) -> int:
        return int(max(0.0, self.min_file_size_mb) * 1024 * 1024)

    @property
    def effective_enter_bytes(self) -> int:
        if self.enter_bytes_threshold is not None and self.enter_bytes_threshold > 0:
            return int(self.enter_bytes_threshold)
        return int(self.enter_avg_kbps * 1024 * self.window_sec)

    @property
    def effective_single_enter_bytes(self) -> int:
        return int(self.single_task_enter_avg_kbps * 1024 * self.window_sec)

    @property
    def effective_exit_bytes(self) -> int:
        if self.exit_bytes_threshold is not None and self.exit_bytes_threshold > 0:
            return int(self.exit_bytes_threshold)
        return int(self.exit_avg_kbps * 1024 * self.exit_window_sec)

    @classmethod
    def from_dict(cls, data: Optional[dict]) -> "RateLimitConfig":
        if not isinstance(data, dict):
            return cls()
        startup_raw = data.get("startup_grace_sec")
        if startup_raw is None:
            startup_raw = data.get("warmup_sec")
        enter_bytes_raw = data.get("enter_bytes_threshold")
        exit_bytes_raw = data.get("exit_bytes_threshold")
        stall_win = _as_int(data.get("stall_window_sec"), 60, minimum=10)
        stall_bsec = min(stall_win, _as_int(data.get("stall_bucket_sec"), 5, minimum=1))
        stall_zratio = min(1.0, _as_float(data.get("stall_zero_bucket_ratio"), 0.60, minimum=0.0))
        stall_reset_zratio = min(
            stall_zratio,
            _as_float(data.get("stall_reset_zero_bucket_ratio"), 0.40, minimum=0.0),
        )
        starve_min_raw = data.get("min_active_tasks_starvation")
        if starve_min_raw is None:
            starve_min_raw = data.get("starve_min_tasks")
        starve_min_tasks = _as_int(starve_min_raw, 2, minimum=2)
        starve_ratio_thr = min(
            1.0,
            _as_float(data.get("starve_ratio_threshold"), 0.60, minimum=0.0),
        )
        starve_exit_r = min(
            starve_ratio_thr,
            _as_float(data.get("starve_exit_ratio"), 0.20, minimum=0.0),
        )
        return cls(
            enabled=_as_bool(data.get("enabled"), True),
            shadow_mode=_as_bool(data.get("shadow_mode"), False),
            tick_interval_sec=_as_float(data.get("tick_interval_sec"), 5.0, minimum=1.0),
            min_active_tasks=_as_int(data.get("min_active_tasks"), 1, minimum=1),
            window_sec=_as_int(data.get("window_sec"), 120, minimum=10),
            enter_avg_kbps=_as_float(data.get("enter_avg_kbps"), 80.0, minimum=1.0),
            enter_bytes_threshold=(
                _as_int(enter_bytes_raw, 0, minimum=1) if enter_bytes_raw is not None else None
            ),
            single_task_enter_avg_kbps=_as_float(
                data.get("single_task_enter_avg_kbps"), 50.0, minimum=1.0
            ),
            single_task_zero_bucket_ratio=_as_float(
                data.get("single_task_zero_bucket_ratio"), 0.50, minimum=0.0
            ),
            no_progress_sec=_as_float(data.get("no_progress_sec"), 90.0, minimum=5.0),
            stall_window_sec=stall_win,
            stall_bucket_sec=stall_bsec,
            stall_zero_bucket_ratio=stall_zratio,
            stall_p50_kbps=_as_float(data.get("stall_p50_kbps"), 5.0, minimum=0.0),
            stall_enter_sustain_sec=_as_float(
                data.get("stall_enter_sustain_sec"), 30.0, minimum=0.0
            ),
            stall_spike_grace_sec=_as_float(
                data.get("stall_spike_grace_sec"), 10.0, minimum=0.0
            ),
            stall_reset_zero_bucket_ratio=stall_reset_zratio,
            min_active_tasks_starvation=starve_min_tasks,
            starve_gap_sec=_as_float(data.get("starve_gap_sec"), 30.0, minimum=5.0),
            starve_ratio_threshold=starve_ratio_thr,
            starve_sustain_sec=_as_float(
                data.get("starve_sustain_sec"), 30.0, minimum=0.0
            ),
            starve_exit_ratio=starve_exit_r,
            starve_spike_grace_sec=_as_float(
                data.get("starve_spike_grace_sec"), 10.0, minimum=0.0
            ),
            exit_window_sec=_as_int(data.get("exit_window_sec"), 60, minimum=10),
            exit_avg_kbps=_as_float(data.get("exit_avg_kbps"), 200.0, minimum=1.0),
            exit_bytes_threshold=(
                _as_int(exit_bytes_raw, 0, minimum=1) if exit_bytes_raw is not None else None
            ),
            exit_stable_sec=_as_float(data.get("exit_stable_sec"), 60.0, minimum=5.0),
            exit_max_stall_sec=_as_float(data.get("exit_max_stall_sec"), 15.0, minimum=1.0),
            idle_grace_sec=_as_float(data.get("idle_grace_sec"), 300.0, minimum=0.0),
            cooldown_sec=_as_float(data.get("cooldown_sec"), 1800.0, minimum=0.0),
            reconnect_grace_sec=_as_float(data.get("reconnect_grace_sec"), 120.0, minimum=0.0),
            flood_wait_notify_min_sec=_as_float(
                data.get("flood_wait_notify_min_sec"), 30.0, minimum=0.0
            ),
            startup_grace_sec=_as_float(startup_raw, 20.0, minimum=0.0),
            min_file_size_mb=_as_float(data.get("min_file_size_mb"), 5.0, minimum=0.0),
            hard_cap_window_sec=_as_float(data.get("hard_cap_window_sec"), 7200.0, minimum=60.0),
            hard_cap_max_notifies=_as_int(data.get("hard_cap_max_notifies"), 2, minimum=1),
            pin_status=PinStatusConfig.from_dict(
                data.get("pin_status") if isinstance(data.get("pin_status"), dict) else None
            ),
        )


@dataclass
class ActiveTaskMeta:
    """Lightweight per-task metadata (at most max_download_task entries, typically 1-6)."""

    key: str
    task_id: str = ""
    total_size: int = 0
    created_at: float = 0.0
    started_at: float = 0.0
    resumed_at: float = 0.0
    last_counted_byte: int = 0
    last_progress_at: float = 0.0
    baseline_initialized: bool = False
    paused: bool = False
    completed: bool = False
    # Per-task starvation state (single isolated chunk spike after >starve_gap_sec drought does not un-starve)
    starved: bool = False
    _last_progress_sec: int = -1
    _starve_recovery_hits: int = 0
    # 12 x 10s sub-buckets for O(1) per-task diagnostics & high-speed veto
    _sub_bytes: List[int] = field(default_factory=lambda: [0] * 12)
    _sub_ts: List[int] = field(default_factory=lambda: [-1] * 12)

    def add_bytes(self, now: float, delta: int) -> None:
        if delta <= 0:
            return
        bucket = int(now) // 10
        idx = bucket % 12
        if self._sub_ts[idx] != bucket:
            self._sub_ts[idx] = bucket
            self._sub_bytes[idx] = delta
        else:
            self._sub_bytes[idx] += delta

    def sum_bytes(self, now: float, window_sec: int = 60) -> int:
        cur_bucket = int(now) // 10
        span = max(1, (window_sec + 9) // 10)
        cutoff = cur_bucket - span + 1
        total = 0
        for i in range(12):
            bts = self._sub_ts[i]
            if cutoff <= bts <= cur_bucket:
                total += self._sub_bytes[i]
        return total

    def avg_kbps(self, now: float, window_sec: int = 60) -> float:
        return self.sum_bytes(now, window_sec) / 1024.0 / max(1, window_sec)


@dataclass
class ThrottleDecision:
    """Output of a single global 5s evaluate() tick."""

    action: Optional[str] = None  # None | "enter" | "exit" | "idle_reset"
    should_notify: bool = False
    throttled: bool = False
    trigger_reason: str = ""
    avg_kbps: float = 0.0
    window_bytes: int = 0
    window_sec: int = 120
    no_progress_sec: float = 0.0
    zero_bucket_ratio: float = 0.0
    active_tasks: int = 0
    shadow: bool = False
    p50_kbps: float = 0.0
    stall_sustain_sec: float = 0.0
    starve_ratio: float = 0.0
    starved_tasks: int = 0
    task_starvation_sustain: float = 0.0


class GlobalThrottleState:
    """Single global silent-throttle state machine (NORMAL <-> THROTTLED).

    Thread-safe via RLock for concurrent access from worker callbacks, the 5s tick
    coroutine, and Flask WebUI threads.
    """

    def __init__(
        self,
        config: Optional[RateLimitConfig] = None,
        *,
        clock: Callable[[], float] = time.time,
    ):
        self._lock = threading.RLock()
        self._clock = clock
        self.config: RateLimitConfig = config or RateLimitConfig()
        self._ring_size: int = max(
            120,
            self.config.window_sec,
            self.config.exit_window_sec,
            self.config.stall_window_sec,
        )
        self._ring_bytes: List[int] = [0] * self._ring_size
        self._ring_ts: List[int] = [-1] * self._ring_size
        self._active_tasks: Dict[str, ActiveTaskMeta] = {}
        self._recent_notify_timestamps: deque = deque()

        now = self._clock()
        self.throttled: bool = False
        self.entered_at: float = 0.0
        self.trigger_reason: str = ""
        self.tg_notified: bool = False
        self.last_notified_at: float = 0.0
        self.last_recovered_at: float = 0.0
        self.eligible_since: float = 0.0
        self.last_global_progress_at: float = 0.0
        self.no_progress_since: float = 0.0
        self.stall_sustain_since: float = 0.0
        self.stall_non_match_since: float = 0.0
        self.starve_sustain_since: float = 0.0
        self.starve_non_match_since: float = 0.0
        self.exit_stable_since: float = 0.0
        self.idle_since: float = 0.0
        self.cooldown_until: float = 0.0
        self.grace_until: float = 0.0
        self.startup_grace_until: float = now + self.config.startup_grace_sec
        self.last_flood_active: bool = False

        # Cached snapshot metrics updated on each evaluate() tick
        self.window_bytes: int = 0
        self.last_eval_window_bytes: int = 0
        self.last_eval_avg_kbps: float = 0.0
        self.last_eval_exit_avg_kbps: float = 0.0
        self.last_eval_no_progress_sec: float = 0.0
        self.last_eval_zero_bucket_ratio: float = 0.0
        self.last_eval_p50_kbps: float = 0.0
        self.last_eval_stall_sustain_sec: float = 0.0
        self.last_eval_starve_ratio: float = 0.0
        self.last_eval_starved_tasks: int = 0
        self.last_eval_starve_sustain_sec: float = 0.0
        self.last_eval_active_tasks: int = 0
        self.last_active_time: float = 0.0

        # Last seen Bot / target chat for global tick notifications
        self.notify_bot: Any = None
        self.notify_chat_id: Any = 0

    @property
    def throttled_since(self) -> float:
        return self.entered_at

    @property
    def state_name(self) -> str:
        return "THROTTLED" if self.throttled else "NORMAL"

    def configure(self, config: Optional[RateLimitConfig], *, now: Optional[float] = None) -> None:
        """Apply a RateLimitConfig (resizes ring buffer if needed without dropping recent data)."""
        cfg = config or RateLimitConfig()
        ts_now = self._clock() if now is None else float(now)
        with self._lock:
            old_size = self._ring_size
            old_bytes = self._ring_bytes
            old_ts = self._ring_ts
            self.config = cfg
            needed = max(120, cfg.window_sec, cfg.exit_window_sec, cfg.stall_window_sec)
            if needed != old_size:
                self._ring_size = needed
                self._ring_bytes = [0] * needed
                self._ring_ts = [-1] * needed
                cur_sec = int(ts_now)
                for i in range(old_size):
                    slot_ts = old_ts[i]
                    if slot_ts >= 0 and (cur_sec - needed) < slot_ts <= cur_sec:
                        idx = slot_ts % needed
                        self._ring_ts[idx] = slot_ts
                        self._ring_bytes[idx] = old_bytes[i]
            # Refresh startup grace only if we haven't already passed it
            if self.startup_grace_until > ts_now:
                self.startup_grace_until = min(
                    self.startup_grace_until, ts_now + cfg.startup_grace_sec
                )

    def reset(self, *, now: Optional[float] = None, skip_startup_grace: bool = False) -> None:
        """Reset all runtime metrics and state to clean NORMAL."""
        ts_now = self._clock() if now is None else float(now)
        with self._lock:
            self._ring_bytes = [0] * self._ring_size
            self._ring_ts = [-1] * self._ring_size
            self._active_tasks.clear()
            self._recent_notify_timestamps.clear()
            self.throttled = False
            self.entered_at = 0.0
            self.trigger_reason = ""
            self.tg_notified = False
            self.last_notified_at = 0.0
            self.last_recovered_at = 0.0
            self.eligible_since = 0.0
            self.last_global_progress_at = 0.0
            self.no_progress_since = 0.0
            self.stall_sustain_since = 0.0
            self.stall_non_match_since = 0.0
            self.starve_sustain_since = 0.0
            self.starve_non_match_since = 0.0
            self.exit_stable_since = 0.0
            self.idle_since = 0.0
            self.cooldown_until = 0.0
            self.grace_until = 0.0
            self.startup_grace_until = (
                ts_now if skip_startup_grace else ts_now + self.config.startup_grace_sec
            )
            self.last_flood_active = False
            self.window_bytes = 0
            self.last_eval_window_bytes = 0
            self.last_eval_avg_kbps = 0.0
            self.last_eval_exit_avg_kbps = 0.0
            self.last_eval_no_progress_sec = 0.0
            self.last_eval_zero_bucket_ratio = 0.0
            self.last_eval_p50_kbps = 0.0
            self.last_eval_stall_sustain_sec = 0.0
            self.last_eval_starve_ratio = 0.0
            self.last_eval_starved_tasks = 0
            self.last_eval_starve_sustain_sec = 0.0
            self.last_eval_active_tasks = 0
            self.last_active_time = 0.0
            self.notify_bot = None
            self.notify_chat_id = 0

    def _add_ring_bytes_locked(self, now: float, delta: int) -> None:
        if delta <= 0:
            return
        sec = int(now)
        idx = sec % self._ring_size
        if self._ring_ts[idx] != sec:
            self._ring_ts[idx] = sec
            self._ring_bytes[idx] = delta
        else:
            self._ring_bytes[idx] += delta

    def sum_window_bytes(self, now: Optional[float] = None, window_sec: Optional[int] = None) -> int:
        """Sum global byte increments over the trailing ``window_sec`` integer seconds."""
        ts_now = self._clock() if now is None else float(now)
        win = self.config.window_sec if window_sec is None else max(1, int(window_sec))
        cur_sec = int(ts_now)
        cutoff = cur_sec - win  # strictly greater than cutoff => [cur_sec - win + 1, cur_sec]
        total = 0
        with self._lock:
            ring_ts = self._ring_ts
            ring_bytes = self._ring_bytes
            for i in range(self._ring_size):
                ts = ring_ts[i]
                if cutoff < ts <= cur_sec:
                    total += ring_bytes[i]
        return total

    def compute_bucket_stats(
        self,
        now: Optional[float] = None,
        window_sec: Optional[int] = None,
        bucket_sec: Optional[int] = None,
    ) -> Tuple[float, float, List[float]]:
        """Compute bucketed speed statistics over the trailing ``window_sec``.

        Returns ``(zero_bucket_ratio, p50_kbps, bucket_kbps_list)`` where each bucket spans
        ``bucket_sec`` integer seconds (default: 60s / 5s = 12 buckets).
        """
        ts_now = self._clock() if now is None else float(now)
        win = self.config.stall_window_sec if window_sec is None else max(1, int(window_sec))
        bsec = self.config.stall_bucket_sec if bucket_sec is None else max(1, int(bucket_sec))
        num_buckets = max(1, win // bsec)
        effective_win = num_buckets * bsec
        cur_sec = int(ts_now)
        cutoff = cur_sec - effective_win
        bucket_bytes = [0] * num_buckets
        with self._lock:
            ring_ts = self._ring_ts
            ring_bytes = self._ring_bytes
            for i in range(self._ring_size):
                ts = ring_ts[i]
                if cutoff < ts <= cur_sec and ring_bytes[i] > 0:
                    age = cur_sec - ts
                    b_idx = age // bsec
                    if 0 <= b_idx < num_buckets:
                        bucket_bytes[b_idx] += ring_bytes[i]
        denom = 1024.0 * float(bsec)
        bucket_kbps = [b / denom for b in bucket_bytes]
        zero_count = sum(1 for b in bucket_bytes if b <= 0)
        zero_ratio = zero_count / float(num_buckets)
        sorted_kbps = sorted(bucket_kbps)
        mid = num_buckets // 2
        if num_buckets % 2 == 1:
            p50_kbps = sorted_kbps[mid]
        else:
            p50_kbps = (sorted_kbps[mid - 1] + sorted_kbps[mid]) / 2.0
        return zero_ratio, p50_kbps, bucket_kbps

    def compute_zero_bucket_ratio(
        self,
        now: Optional[float] = None,
        window_sec: Optional[int] = None,
        bucket_sec: Optional[int] = None,
    ) -> float:
        """Fraction of ``bucket_sec`` sub-buckets with 0 bytes in the trailing ``window_sec``."""
        zero_ratio, _, _ = self.compute_bucket_stats(
            now=now,
            window_sec=window_sec,
            bucket_sec=bucket_sec,
        )
        return zero_ratio

    def register_active_task(
        self,
        key: str,
        *,
        task_id: Any = "",
        total_size: int = 0,
        initial_offset: int = 0,
        now: Optional[float] = None,
        explicit_offset: bool = False,
    ) -> ActiveTaskMeta:
        """Register or update an active task (placeholder or resume baseline alignment).

        Calling with ``initial_offset > 0`` (or ``explicit_offset=True``) aligns
        ``last_counted_byte`` so the first resumed progress callback does not inject
        a fake multi-hundred-MB spike into the global byte ring.
        """
        ts_now = self._clock() if now is None else float(now)
        key_str = str(key)
        tid_str = str(task_id) if task_id not in (None, "") else ""
        size_int = max(0, int(total_size or 0))
        offset_int = max(0, int(initial_offset or 0))
        with self._lock:
            meta = self._active_tasks.get(key_str)
            if meta is None or meta.completed:
                is_real = size_int > 1
                meta = ActiveTaskMeta(
                    key=key_str,
                    task_id=tid_str,
                    total_size=size_int,
                    created_at=ts_now,
                    started_at=ts_now if is_real else 0.0,
                    resumed_at=ts_now if (is_real and offset_int > 0) else 0.0,
                    last_counted_byte=offset_int,
                    last_progress_at=ts_now if is_real else 0.0,
                    baseline_initialized=bool(is_real and (explicit_offset or offset_int > 0)),
                    paused=False,
                    completed=False,
                )
                self._active_tasks[key_str] = meta
            else:
                if tid_str:
                    meta.task_id = tid_str
                if size_int > 1:
                    if meta.total_size <= 1:
                        meta.started_at = ts_now
                    meta.total_size = size_int
                if explicit_offset or offset_int > 0:
                    meta.last_counted_byte = offset_int
                    meta.baseline_initialized = True
                    if offset_int > 0:
                        meta.resumed_at = ts_now
                meta.paused = False
                meta.completed = False
            return meta

    def record_bytes(
        self,
        key: str,
        down_byte: int,
        total_size: int,
        *,
        task_id: Any = "",
        now: Optional[float] = None,
        bot: Any = None,
        chat_id: Any = 0,
    ) -> int:
        """O(1) progress recording from worker callbacks. Zero awaits, zero full-table scans.

        Returns the non-negative delta bytes credited to the global 120s ring buffer.
        """
        ts_now = self._clock() if now is None else float(now)
        key_str = str(key)
        tid_str = str(task_id) if task_id not in (None, "") else ""
        down_int = max(0, int(down_byte or 0))
        total_int = max(0, int(total_size or 0))

        with self._lock:
            self.last_active_time = ts_now
            if bot is not None:
                self.notify_bot = bot
            if chat_id:
                self.notify_chat_id = chat_id

            meta = self._active_tasks.get(key_str)
            if meta is None:
                is_real = total_int > 1
                meta = ActiveTaskMeta(
                    key=key_str,
                    task_id=tid_str,
                    total_size=total_int,
                    created_at=ts_now,
                    started_at=ts_now if is_real else 0.0,
                    resumed_at=0.0,
                    last_counted_byte=0,
                    last_progress_at=ts_now if is_real else 0.0,
                    baseline_initialized=False,
                    paused=False,
                    completed=False,
                )
                self._active_tasks[key_str] = meta
            else:
                if tid_str:
                    meta.task_id = tid_str
                if meta.paused:
                    meta.paused = False
                    meta.resumed_at = ts_now
                    meta.starved = False
                    meta._starve_recovery_hits = 0
                if meta.total_size <= 1 and total_int > 1:
                    # Placeholder resolved to real file metadata
                    meta.total_size = total_int
                    meta.started_at = ts_now
                    meta.last_progress_at = ts_now
                    meta.last_counted_byte = 0
                    meta.baseline_initialized = False
                    meta.starved = False
                    meta._starve_recovery_hits = 0
                elif total_int > 1:
                    meta.total_size = total_int

            delta = 0
            if total_int > 1:
                if not meta.baseline_initialized:
                    meta.baseline_initialized = True
                    if down_int > _RESUME_SPIKE_GUARD_BYTES:
                        # Safety net: first callback > 2 MB without explicit initial_offset
                        # is treated as resume baseline alignment (no fake spike).
                        meta.last_counted_byte = down_int
                        delta = 0
                    else:
                        delta = max(0, down_int - meta.last_counted_byte)
                        meta.last_counted_byte = max(meta.last_counted_byte, down_int)
                elif down_int < meta.last_counted_byte:
                    # Task restarted from scratch / redownloading same key
                    if down_int > _RESUME_SPIKE_GUARD_BYTES:
                        delta = 0
                    else:
                        delta = down_int
                    meta.last_counted_byte = down_int
                else:
                    delta = down_int - meta.last_counted_byte
                    meta.last_counted_byte = down_int

            if delta > 0:
                sec_int = int(ts_now)
                ref_prev = max(meta.last_progress_at, meta.started_at, meta.resumed_at)
                gap_before = max(0.0, ts_now - ref_prev)
                if gap_before > self.config.starve_gap_sec:
                    # Single isolated chunk after >starve_gap_sec drought does not clear starvation;
                    # require a follow-up active second within starve_gap_sec to prove genuine flow.
                    meta.starved = True
                    meta._starve_recovery_hits = 1
                elif meta.starved:
                    if sec_int > meta._last_progress_sec:
                        meta._starve_recovery_hits += 1
                        if meta._starve_recovery_hits >= 2:
                            meta.starved = False
                            meta._starve_recovery_hits = 0
                meta._last_progress_sec = sec_int
                self._add_ring_bytes_locked(ts_now, delta)
                meta.add_bytes(ts_now, delta)
                meta.last_progress_at = ts_now
                self.last_global_progress_at = ts_now

            if total_int > 0 and down_int >= total_int:
                meta.completed = True
                self._active_tasks.pop(key_str, None)

            return delta

    def mark_task_paused(self, *identifiers: Any, now: Optional[float] = None) -> None:
        """Mark matching tasks paused. NEVER clears global THROTTLED state."""
        targets = {str(x) for x in identifiers if x not in (None, "")}
        if not targets:
            return
        with self._lock:
            for meta in self._active_tasks.values():
                if meta.key in targets or (meta.task_id and meta.task_id in targets):
                    meta.paused = True

    def mark_task_resumed(self, *identifiers: Any, now: Optional[float] = None) -> None:
        """Mark matching tasks resumed and restart their warmup window. NEVER clears THROTTLED."""
        targets = {str(x) for x in identifiers if x not in (None, "")}
        if not targets:
            return
        ts_now = self._clock() if now is None else float(now)
        with self._lock:
            for meta in self._active_tasks.values():
                if meta.key in targets or (meta.task_id and meta.task_id in targets):
                    meta.paused = False
                    meta.resumed_at = ts_now
                    meta.last_progress_at = ts_now
                    meta.starved = False
                    meta._starve_recovery_hits = 0

    def unregister_task(self, *identifiers: Any) -> None:
        """Remove completed/failed/cancelled tasks from active set. NEVER clears THROTTLED."""
        targets = {str(x) for x in identifiers if x not in (None, "")}
        if not targets:
            return
        with self._lock:
            to_remove = [
                k
                for k, meta in self._active_tasks.items()
                if k in targets or (meta.task_id and meta.task_id in targets)
            ]
            for k in to_remove:
                self._active_tasks.pop(k, None)

    def _apply_grace_reset_locked(self, reason: str, ts_now: float) -> None:
        grace = self.config.reconnect_grace_sec
        self.grace_until = max(self.grace_until, ts_now + grace)
        self.eligible_since = 0.0
        self.last_global_progress_at = max(self.last_global_progress_at, ts_now)
        self.no_progress_since = 0.0
        self.stall_sustain_since = 0.0
        self.stall_non_match_since = 0.0
        self.last_eval_stall_sustain_sec = 0.0
        self.starve_sustain_since = 0.0
        self.starve_non_match_since = 0.0
        self.last_eval_starve_ratio = 0.0
        self.last_eval_starved_tasks = 0
        self.last_eval_starve_sustain_sec = 0.0
        self.exit_stable_since = 0.0
        for meta in self._active_tasks.values():
            meta.starved = False
            meta._starve_recovery_hits = 0
        if reason:
            logger.debug(
                f"[THROTTLE_V3] grace_reset reason={reason} grace_sec={int(grace)}"
            )

    def on_grace_reset(self, reason: str = "", *, now: Optional[float] = None) -> None:
        """Apply post-reconnect / post-FloodWait grace period to prevent immediate false entry."""
        ts_now = self._clock() if now is None else float(now)
        with self._lock:
            self._apply_grace_reset_locked(reason, ts_now)

    def has_active_tasks(self, *, global_paused: bool = False) -> bool:
        """O(1) check whether at least one real non-paused download task is active."""
        if global_paused:
            return False
        with self._lock:
            for meta in self._active_tasks.values():
                if meta.completed or meta.paused:
                    continue
                if meta.total_size > 1 and meta.last_counted_byte < meta.total_size:
                    return True
        return False

    def get_recent_speed_bps(
        self,
        *,
        now: Optional[float] = None,
        window_sec: int = 10,
        smooth_window_sec: int = 60,
        global_paused: bool = False,
    ) -> int:
        """O(1) smoothed global download speed in bytes/sec for WebUI dashboard display.

        Pyrogram's ``upload.GetFile`` fetches media in 1 MiB chunks and only fires progress
        callbacks once per chunk. Under throttled links (< 100 KB/s or bursty 1-2 MiB arrivals),
        a plain 10s boxcar produces a flat ``204.8 KB/s`` plateau followed by a cliff to ``0``.

        Instead, this computes an O(60) burst-interval-aware EWMA over the trailing ring buffer
        (up to ``max(window_sec, smooth_window_sec)`` seconds) without altering ``evaluate()``:
        - Adapts decay time constant ``tau`` from the inter-arrival spacing of active bursts
          (fast ``~5s`` on continuous/high-speed streams, smooth ``~20s`` on sparse 1 MiB chunks).
        - Exact on uniform continuous streams, smooth near true mean on periodic 1 MiB chunks,
          and strictly monotonic decay toward 0 on sudden stalls (no upward bounce).
        - Immediately returns 0 when paused, idle, or when no bytes arrived in the horizon.
        """
        if global_paused:
            return 0
        ts_now = self._clock() if now is None else float(now)
        win = max(1, int(window_sec))
        smooth_win = max(1, int(smooth_window_sec))
        with self._lock:
            earliest_start: Optional[float] = None
            has_live = False
            for meta in self._active_tasks.values():
                if meta.completed or meta.paused or meta.total_size <= 1:
                    continue
                has_live = True
                eff = max(meta.started_at, meta.resumed_at)
                if eff > 0 and (earliest_start is None or eff < earliest_start):
                    earliest_start = eff
            if not has_live:
                return 0

            ring_size = self._ring_size
            ring_ts = self._ring_ts
            ring_bytes = self._ring_bytes
            cur_sec = int(ts_now)
            eff_horizon = max(1, min(ring_size, max(win, smooth_win)))

            if earliest_start is not None:
                span_secs = max(
                    int(math.ceil(max(1.0, ts_now - earliest_start))),
                    cur_sec - int(earliest_start) + 1,
                )
                w_eff = max(1, min(eff_horizon, span_secs))
            else:
                w_eff = eff_horizon

            start_sec = cur_sec - w_eff + 1

            # Single chronological pass over [start_sec, cur_sec] (at most 60 slots)
            n = 0
            first_ts = -1
            last_ts = -1
            run_prev = -1
            run_len = 0
            is_continuous = False
            burst_count = 0
            first_burst_ts = -1
            last_burst_ts = -1
            active_k: List[int] = []
            active_b: List[int] = []

            for sec in range(start_sec, cur_sec + 1):
                idx = sec % ring_size
                if ring_ts[idx] == sec:
                    b = ring_bytes[idx]
                    if b > 0:
                        if n == 0:
                            first_ts = sec
                            first_burst_ts = sec
                            last_burst_ts = sec
                            burst_count = 1
                            run_prev = sec
                            run_len = 1
                        else:
                            if sec - run_prev <= 2:
                                run_prev = sec
                                run_len += 1
                                if run_len >= 4:
                                    is_continuous = True
                            else:
                                burst_count += 1
                                last_burst_ts = sec
                                run_prev = sec
                                run_len = 1
                        last_ts = sec
                        n += 1
                        active_k.append(cur_sec - sec)
                        active_b.append(b)

            if n == 0:
                return 0

            tau_min = max(3.0, min(float(win) * 0.5, 6.0))
            tau_max = min(float(eff_horizon) / 3.0, 20.0)
            if tau_max < tau_min:
                tau_max = tau_min

            if is_continuous:
                avg_gap = (last_ts - first_ts) / float(n - 1)
            elif burst_count >= 2:
                avg_gap = (last_burst_ts - first_burst_ts) / float(burst_count - 1)
            else:
                # Single chunk or single short burst in window: look back for prior active
                # second (clamped to earliest_start) to distinguish slow-periodic vs fast-stall.
                prev_ts = -1
                lookback_floor = cur_sec - ring_size + 1
                if earliest_start is not None:
                    lookback_floor = max(lookback_floor, int(earliest_start))
                for sec in range(start_sec - 1, lookback_floor - 1, -1):
                    idx = sec % ring_size
                    if ring_ts[idx] == sec and ring_bytes[idx] > 0:
                        prev_ts = sec
                        break
                if prev_ts >= 0:
                    avg_gap = float(first_burst_ts - prev_ts)
                else:
                    avg_gap = 12.0

            tau = tau_min if avg_gap < tau_min else (tau_max if avg_gap > tau_max else avg_gap)
            q = math.exp(-1.0 / tau)
            denom = (1.0 - (q ** w_eff)) / (1.0 - q)
            num = 0.0
            for k, b in zip(active_k, active_b):
                num += b * (q ** k)
            return max(0, int(num / denom))

    def _can_send_enter_notify_locked(self, ts_now: float) -> bool:
        cfg = self.config
        if cfg.shadow_mode:
            return False
        if ts_now < self.cooldown_until:
            return False
        cap_cutoff = ts_now - cfg.hard_cap_window_sec
        while self._recent_notify_timestamps and self._recent_notify_timestamps[0] < cap_cutoff:
            self._recent_notify_timestamps.popleft()
        if len(self._recent_notify_timestamps) >= cfg.hard_cap_max_notifies:
            return False
        return True

    def mark_enter_notified(self, *, now: Optional[float] = None) -> None:
        """Record that a global enter notification was actually delivered to Telegram."""
        ts_now = self._clock() if now is None else float(now)
        with self._lock:
            if self.throttled:
                self.tg_notified = True
                self.last_notified_at = ts_now
                self._recent_notify_timestamps.append(ts_now)

    def _update_starvation_metrics_locked(
        self,
        ts_now: float,
        eligible_tasks: List[ActiveTaskMeta],
    ) -> Tuple[int, float, float]:
        """Update per-task starvation states and global task-starvation sustain timer.

        Returns ``(starved_tasks, starve_ratio, starve_sustain_sec)``.
        """
        cfg = self.config
        eligible_count = len(eligible_tasks)
        starve_min = max(2, cfg.min_active_tasks_starvation)

        starved_tasks = 0
        for meta in eligible_tasks:
            task_ref = max(
                meta.last_progress_at,
                meta.started_at,
                meta.resumed_at,
                self.grace_until,
            )
            task_gap = max(0.0, ts_now - task_ref)
            if task_gap >= cfg.starve_gap_sec:
                meta.starved = True
                meta._starve_recovery_hits = 0
            if meta.starved:
                starved_tasks += 1

        starve_ratio = (
            starved_tasks / float(eligible_count) if eligible_count > 0 else 0.0
        )

        # Single task (eligible < max(2, min_active_tasks_starvation)) NEVER triggers starvation
        if (
            eligible_count < starve_min
            or ts_now < self.grace_until
            or ts_now < self.startup_grace_until
        ):
            self.starve_sustain_since = 0.0
            self.starve_non_match_since = 0.0
            starve_sustain_sec = 0.0
        elif starve_ratio >= cfg.starve_ratio_threshold:
            if self.starve_sustain_since == 0.0:
                self.starve_sustain_since = ts_now
            self.starve_non_match_since = 0.0
            starve_sustain_sec = max(0.0, ts_now - self.starve_sustain_since)
        else:
            # Genuine recovery (majority of tasks continuously receiving bytes:
            # starve_ratio <= starve_exit_ratio) resets sustain immediately;
            # brief borderline dips preserve sustain up to starve_spike_grace_sec.
            if starve_ratio <= cfg.starve_exit_ratio:
                self.starve_sustain_since = 0.0
                self.starve_non_match_since = 0.0
                starve_sustain_sec = 0.0
            elif self.starve_sustain_since > 0.0:
                if self.starve_non_match_since == 0.0:
                    self.starve_non_match_since = ts_now
                if (ts_now - self.starve_non_match_since) > cfg.starve_spike_grace_sec:
                    self.starve_sustain_since = 0.0
                    self.starve_non_match_since = 0.0
                    starve_sustain_sec = 0.0
                else:
                    starve_sustain_sec = max(0.0, ts_now - self.starve_sustain_since)
            else:
                starve_sustain_sec = 0.0

        self.last_eval_starved_tasks = starved_tasks
        self.last_eval_starve_ratio = starve_ratio
        self.last_eval_starve_sustain_sec = starve_sustain_sec
        return starved_tasks, starve_ratio, starve_sustain_sec

    def evaluate(
        self,
        now: Optional[float] = None,
        *,
        flood_active: bool = False,
        global_paused: bool = False,
    ) -> ThrottleDecision:
        """Run one global state-machine tick (invoked exclusively by the 5s tick loop)."""
        ts_now = self._clock() if now is None else float(now)
        with self._lock:
            cfg = self.config
            if not cfg.enabled:
                return ThrottleDecision(
                    action=None,
                    should_notify=False,
                    throttled=False,
                    shadow=cfg.shadow_mode,
                )

            enter_win = cfg.window_sec
            exit_win = cfg.exit_window_sec
            stall_win = cfg.stall_window_sec
            stall_bsec = cfg.stall_bucket_sec
            bytes_120 = self.sum_window_bytes(ts_now, enter_win)
            avg_kbps_120 = bytes_120 / 1024.0 / max(1, enter_win)
            bytes_60 = self.sum_window_bytes(ts_now, exit_win)
            avg_kbps_60 = bytes_60 / 1024.0 / max(1, exit_win)
            zero_ratio, p50_kbps, _ = self.compute_bucket_stats(ts_now, stall_win, stall_bsec)

            self.window_bytes = bytes_120
            self.last_eval_window_bytes = bytes_120
            self.last_eval_avg_kbps = avg_kbps_120
            self.last_eval_exit_avg_kbps = avg_kbps_60
            self.last_eval_zero_bucket_ratio = zero_ratio
            self.last_eval_p50_kbps = p50_kbps

            # 1. Authoritative FloodWait 420 freeze & post-end grace reset
            if flood_active:
                self.last_flood_active = True
                self.exit_stable_since = 0.0
                self.stall_sustain_since = 0.0
                self.stall_non_match_since = 0.0
                self.last_eval_stall_sustain_sec = 0.0
                self.starve_sustain_since = 0.0
                self.starve_non_match_since = 0.0
                self.last_eval_starve_sustain_sec = 0.0
                return ThrottleDecision(
                    action=None,
                    should_notify=False,
                    throttled=self.throttled,
                    trigger_reason=self.trigger_reason,
                    avg_kbps=avg_kbps_120,
                    window_bytes=bytes_120,
                    window_sec=enter_win,
                    no_progress_sec=self.last_eval_no_progress_sec,
                    zero_bucket_ratio=zero_ratio,
                    active_tasks=self.last_eval_active_tasks,
                    shadow=cfg.shadow_mode,
                    p50_kbps=p50_kbps,
                    stall_sustain_sec=0.0,
                    starve_ratio=self.last_eval_starve_ratio,
                    starved_tasks=self.last_eval_starved_tasks,
                    task_starvation_sustain=0.0,
                )

            if self.last_flood_active:
                self.last_flood_active = False
                self._apply_grace_reset_locked("flood_wait_end", ts_now)

            # 2. Classify active tasks (excluding paused/completed/uploading/small/warming/placeholder)
            min_size = cfg.min_file_size_bytes
            warmup = cfg.startup_grace_sec
            eligible_tasks: List[ActiveTaskMeta] = []
            has_warming_or_fetching = False
            has_any_live_non_paused = False

            if not global_paused:
                for meta in self._active_tasks.values():
                    if meta.completed or meta.paused:
                        continue
                    if meta.total_size > 1 and meta.last_counted_byte >= meta.total_size:
                        continue
                    has_any_live_non_paused = True
                    if meta.total_size <= 1:
                        # Placeholder still fetching metadata; only debounce takeoff while fresh
                        if (ts_now - meta.created_at) < warmup:
                            has_warming_or_fetching = True
                        continue
                    if meta.total_size < min_size:
                        # Small file (< 5 MB): excluded from denominator
                        continue
                    eff_start = max(meta.started_at, meta.resumed_at)
                    if (ts_now - eff_start) < warmup:
                        has_warming_or_fetching = True
                        continue
                    eligible_tasks.append(meta)

            eligible_count = len(eligible_tasks)
            self.last_eval_active_tasks = eligible_count

            # 3. Handle eligible_count == 0 (idle / paused / only small / only warming)
            if eligible_count == 0:
                self.starve_sustain_since = 0.0
                self.starve_non_match_since = 0.0
                self.last_eval_starved_tasks = 0
                self.last_eval_starve_ratio = 0.0
                self.last_eval_starve_sustain_sec = 0.0

                # Special recovery shortcut: if already THROTTLED and live small/warming tasks
                # are genuinely sustaining high throughput >= exit threshold, allow recovery!
                can_small_recover = (
                    self.throttled
                    and not global_paused
                    and has_any_live_non_paused
                    and bytes_60 >= cfg.effective_exit_bytes
                    and (
                        self.last_global_progress_at > 0
                        and (ts_now - self.last_global_progress_at) < cfg.exit_max_stall_sec
                    )
                )
                if can_small_recover:
                    self.idle_since = 0.0
                    no_prog = max(0.0, ts_now - self.last_global_progress_at)
                    self.last_eval_no_progress_sec = no_prog
                    return self._evaluate_exit_locked(
                        ts_now,
                        bytes_60=bytes_60,
                        avg_kbps_60=avg_kbps_60,
                        no_progress_sec=no_prog,
                        zero_ratio=zero_ratio,
                        p50_kbps=p50_kbps,
                        eligible_count=eligible_count,
                        starve_ratio=0.0,
                        starved_tasks=0,
                        starve_sustain_sec=0.0,
                    )

                self.eligible_since = 0.0
                self.exit_stable_since = 0.0
                self.no_progress_since = 0.0
                self.stall_sustain_since = 0.0
                self.stall_non_match_since = 0.0
                self.last_eval_no_progress_sec = 0.0
                self.last_eval_stall_sustain_sec = 0.0

                if self.throttled:
                    if self.idle_since == 0.0:
                        self.idle_since = ts_now
                    if (ts_now - self.idle_since) >= cfg.idle_grace_sec:
                        tag = "[THROTTLE_V3][SHADOW]" if cfg.shadow_mode else "[THROTTLE_V3]"
                        logger.info(
                            f"{tag} IDLE_RESET THROTTLED -> NORMAL "
                            f"(idle={int(ts_now - self.idle_since)}s >= {int(cfg.idle_grace_sec)}s, silent)"
                        )
                        self.throttled = False
                        self.entered_at = 0.0
                        self.trigger_reason = ""
                        self.tg_notified = False
                        self.idle_since = 0.0
                        self.exit_stable_since = 0.0
                        self.stall_sustain_since = 0.0
                        self.stall_non_match_since = 0.0
                        self.starve_sustain_since = 0.0
                        self.starve_non_match_since = 0.0
                        self.cooldown_until = max(self.cooldown_until, ts_now + cfg.cooldown_sec)
                        return ThrottleDecision(
                            action="idle_reset",
                            should_notify=False,
                            throttled=False,
                            trigger_reason="",
                            avg_kbps=avg_kbps_120,
                            window_bytes=bytes_120,
                            window_sec=enter_win,
                            no_progress_sec=0.0,
                            zero_bucket_ratio=zero_ratio,
                            active_tasks=0,
                            shadow=cfg.shadow_mode,
                            p50_kbps=p50_kbps,
                            stall_sustain_sec=0.0,
                            starve_ratio=0.0,
                            starved_tasks=0,
                            task_starvation_sustain=0.0,
                        )
                else:
                    self.idle_since = 0.0

                return ThrottleDecision(
                    action=None,
                    should_notify=False,
                    throttled=self.throttled,
                    trigger_reason=self.trigger_reason,
                    avg_kbps=avg_kbps_120,
                    window_bytes=bytes_120,
                    window_sec=enter_win,
                    no_progress_sec=0.0,
                    zero_bucket_ratio=zero_ratio,
                    active_tasks=0,
                    shadow=cfg.shadow_mode,
                    p50_kbps=p50_kbps,
                    stall_sustain_sec=0.0,
                    starve_ratio=0.0,
                    starved_tasks=0,
                    task_starvation_sustain=0.0,
                )

            # 4. eligible_count >= 1
            self.idle_since = 0.0
            if eligible_count >= cfg.min_active_tasks and self.eligible_since == 0.0:
                self.eligible_since = ts_now
            elif eligible_count < cfg.min_active_tasks:
                self.eligible_since = 0.0
                self.stall_sustain_since = 0.0
                self.stall_non_match_since = 0.0

            stall_ref = max(self.last_global_progress_at, self.eligible_since, self.grace_until)
            no_progress_sec = max(0.0, ts_now - stall_ref) if stall_ref > 0 else 0.0
            self.no_progress_since = stall_ref
            self.last_eval_no_progress_sec = no_progress_sec

            starved_tasks, starve_ratio, starve_sustain_sec = self._update_starvation_metrics_locked(
                ts_now, eligible_tasks
            )
            starve_min = max(2, cfg.min_active_tasks_starvation)
            is_starvation_triggered = (
                eligible_count >= starve_min
                and starve_ratio >= cfg.starve_ratio_threshold
                and starve_sustain_sec >= cfg.starve_sustain_sec
            )

            # 5. If already THROTTLED -> allow strictly upward priority upgrade & evaluate exit path
            if self.throttled:
                self.last_eval_stall_sustain_sec = 0.0
                if is_starvation_triggered and self.trigger_reason != "task_starvation":
                    prev_reason = self.trigger_reason
                    self.trigger_reason = "task_starvation"
                    tag = "[THROTTLE_V3][SHADOW]" if cfg.shadow_mode else "[THROTTLE_V3]"
                    logger.warning(
                        f"{tag} UPGRADE reason={prev_reason} -> task_starvation "
                        f"starved={starved_tasks}/{eligible_count} ({starve_ratio:.2f}) "
                        f"sustain={starve_sustain_sec:.0f}s avg_120s={avg_kbps_120:.1f}KB/s"
                    )
                return self._evaluate_exit_locked(
                    ts_now,
                    bytes_60=bytes_60,
                    avg_kbps_60=avg_kbps_60,
                    no_progress_sec=no_progress_sec,
                    zero_ratio=zero_ratio,
                    p50_kbps=p50_kbps,
                    eligible_count=eligible_count,
                    starve_ratio=starve_ratio,
                    starved_tasks=starved_tasks,
                    starve_sustain_sec=starve_sustain_sec,
                )

            # 6. Currently NORMAL -> evaluate direct entry into THROTTLED
            if ts_now < self.grace_until or ts_now < self.startup_grace_until:
                self.stall_sustain_since = 0.0
                self.stall_non_match_since = 0.0
                self.last_eval_stall_sustain_sec = 0.0
                return ThrottleDecision(
                    action=None,
                    should_notify=False,
                    throttled=False,
                    avg_kbps=avg_kbps_120,
                    window_bytes=bytes_120,
                    window_sec=enter_win,
                    no_progress_sec=no_progress_sec,
                    zero_bucket_ratio=zero_ratio,
                    active_tasks=eligible_count,
                    shadow=cfg.shadow_mode,
                    p50_kbps=p50_kbps,
                    stall_sustain_sec=0.0,
                    starve_ratio=starve_ratio,
                    starved_tasks=starved_tasks,
                    task_starvation_sustain=0.0,
                )

            if eligible_count < cfg.min_active_tasks:
                self.last_eval_stall_sustain_sec = 0.0
                return ThrottleDecision(
                    action=None,
                    should_notify=False,
                    throttled=False,
                    avg_kbps=avg_kbps_120,
                    window_bytes=bytes_120,
                    window_sec=enter_win,
                    no_progress_sec=no_progress_sec,
                    zero_bucket_ratio=zero_ratio,
                    active_tasks=eligible_count,
                    shadow=cfg.shadow_mode,
                    p50_kbps=p50_kbps,
                    stall_sustain_sec=0.0,
                    starve_ratio=starve_ratio,
                    starved_tasks=starved_tasks,
                    task_starvation_sustain=starve_sustain_sec,
                )

            # Concurrent takeoff debounce: if 1 task is eligible while siblings are warming up (<20s),
            # defer evaluation until siblings finish warmup so multi-task aggregation runs.
            if eligible_count == 1 and has_warming_or_fetching:
                self.last_eval_stall_sustain_sec = 0.0
                return ThrottleDecision(
                    action=None,
                    should_notify=False,
                    throttled=False,
                    avg_kbps=avg_kbps_120,
                    window_bytes=bytes_120,
                    window_sec=enter_win,
                    no_progress_sec=no_progress_sec,
                    zero_bucket_ratio=zero_ratio,
                    active_tasks=eligible_count,
                    shadow=cfg.shadow_mode,
                    p50_kbps=p50_kbps,
                    stall_sustain_sec=0.0,
                    starve_ratio=starve_ratio,
                    starved_tasks=starved_tasks,
                    task_starvation_sustain=0.0,
                )

            # Evaluate all silent-throttle entry detectors, then select by strict priority:
            # Official FloodWait 420 > task_starvation > stall_pattern > no_progress > low_throughput
            stall_sustain_sec = 0.0
            stall_triggered = False
            stall_window_mature = (
                self.eligible_since > 0
                and (ts_now - self.eligible_since) >= stall_win
            )
            if stall_window_mature:
                is_stall_pattern = (
                    zero_ratio >= cfg.stall_zero_bucket_ratio
                    and p50_kbps < cfg.stall_p50_kbps
                    and bytes_60 < cfg.effective_exit_bytes
                )
                if is_stall_pattern:
                    if self.stall_sustain_since == 0.0:
                        self.stall_sustain_since = ts_now
                    self.stall_non_match_since = 0.0
                    stall_sustain_sec = max(0.0, ts_now - self.stall_sustain_since)
                    if stall_sustain_sec >= cfg.stall_enter_sustain_sec:
                        stall_triggered = True
                else:
                    # Intermittent spikes do NOT reset sustain timing; reset immediately only on
                    # genuine continuous traffic (low zero-bucket ratio) or exit-level throughput,
                    # otherwise preserve across brief boundary-straddling dips up to spike grace.
                    if (
                        bytes_60 >= cfg.effective_exit_bytes
                        or zero_ratio < cfg.stall_reset_zero_bucket_ratio
                    ):
                        self.stall_sustain_since = 0.0
                        self.stall_non_match_since = 0.0
                    elif self.stall_sustain_since > 0.0:
                        if self.stall_non_match_since == 0.0:
                            self.stall_non_match_since = ts_now
                        if (ts_now - self.stall_non_match_since) > cfg.stall_spike_grace_sec:
                            self.stall_sustain_since = 0.0
                            self.stall_non_match_since = 0.0
                        else:
                            stall_sustain_sec = max(0.0, ts_now - self.stall_sustain_since)
            else:
                self.stall_sustain_since = 0.0
                self.stall_non_match_since = 0.0

            no_progress_triggered = no_progress_sec >= cfg.no_progress_sec

            low_throughput_triggered = False
            if (
                self.eligible_since > 0
                and (ts_now - self.eligible_since) >= enter_win
                and p50_kbps < cfg.stall_p50_kbps
            ):
                if eligible_count >= 2:
                    if bytes_120 < cfg.effective_enter_bytes:
                        max_task_60s = max(
                            (m.avg_kbps(ts_now, exit_win) for m in eligible_tasks),
                            default=0.0,
                        )
                        if max_task_60s < cfg.exit_avg_kbps:
                            low_throughput_triggered = True
                else:
                    if bytes_120 < cfg.effective_single_enter_bytes:
                        low_throughput_triggered = True

            trigger_reason = ""
            if is_starvation_triggered:
                trigger_reason = "task_starvation"
            elif stall_triggered:
                trigger_reason = "stall_pattern"
            elif no_progress_triggered:
                trigger_reason = "no_progress"
            elif low_throughput_triggered:
                trigger_reason = "low_throughput"

            self.last_eval_stall_sustain_sec = stall_sustain_sec

            if trigger_reason:
                self.throttled = True
                self.entered_at = ts_now
                self.trigger_reason = trigger_reason
                self.exit_stable_since = 0.0
                self.idle_since = 0.0
                self.stall_sustain_since = 0.0
                self.stall_non_match_since = 0.0
                should_notify = self._can_send_enter_notify_locked(ts_now)
                tag = "[THROTTLE_V3][SHADOW]" if cfg.shadow_mode else "[THROTTLE_V3]"
                per_task_diag = ",".join(
                    f"{m.key}:{m.avg_kbps(ts_now, enter_win):.1f}KB/s"
                    for m in eligible_tasks
                )
                logger.warning(
                    f"{tag} ENTER NORMAL -> THROTTLED reason={trigger_reason} "
                    f"avg_120s={avg_kbps_120:.1f}KB/s bytes_120s={bytes_120} "
                    f"zero_ratio={zero_ratio:.2f} p50={p50_kbps:.1f}KB/s "
                    f"sustain={stall_sustain_sec:.0f}s starved={starved_tasks}/{eligible_count} "
                    f"starve_ratio={starve_ratio:.2f} starve_sustain={starve_sustain_sec:.0f}s "
                    f"no_progress={no_progress_sec:.0f}s "
                    f"eligible={eligible_count} notify={should_notify} tasks=[{per_task_diag}]"
                )
                return ThrottleDecision(
                    action="enter",
                    should_notify=should_notify,
                    throttled=True,
                    trigger_reason=trigger_reason,
                    avg_kbps=avg_kbps_120,
                    window_bytes=bytes_120,
                    window_sec=enter_win,
                    no_progress_sec=no_progress_sec,
                    zero_bucket_ratio=zero_ratio,
                    active_tasks=eligible_count,
                    shadow=cfg.shadow_mode,
                    p50_kbps=p50_kbps,
                    stall_sustain_sec=stall_sustain_sec,
                    starve_ratio=starve_ratio,
                    starved_tasks=starved_tasks,
                    task_starvation_sustain=starve_sustain_sec,
                )

            return ThrottleDecision(
                action=None,
                should_notify=False,
                throttled=False,
                avg_kbps=avg_kbps_120,
                window_bytes=bytes_120,
                window_sec=enter_win,
                no_progress_sec=no_progress_sec,
                zero_bucket_ratio=zero_ratio,
                active_tasks=eligible_count,
                shadow=cfg.shadow_mode,
                p50_kbps=p50_kbps,
                stall_sustain_sec=stall_sustain_sec,
                starve_ratio=starve_ratio,
                starved_tasks=starved_tasks,
                task_starvation_sustain=starve_sustain_sec,
            )

    def _evaluate_exit_locked(
        self,
        ts_now: float,
        *,
        bytes_60: int,
        avg_kbps_60: float,
        no_progress_sec: float,
        zero_ratio: float,
        p50_kbps: float = 0.0,
        eligible_count: int,
        starve_ratio: float = 0.0,
        starved_tasks: int = 0,
        starve_sustain_sec: float = 0.0,
    ) -> ThrottleDecision:
        cfg = self.config
        exit_win = cfg.exit_window_sec
        starve_min = max(2, cfg.min_active_tasks_starvation)
        starve_recovered = (
            eligible_count < starve_min
            or starve_ratio <= cfg.starve_exit_ratio
        )
        meets_exit = (
            bytes_60 >= cfg.effective_exit_bytes
            and no_progress_sec < cfg.exit_max_stall_sec
            and starve_recovered
        )
        if meets_exit:
            if self.exit_stable_since == 0.0:
                self.exit_stable_since = ts_now
            elif (ts_now - self.exit_stable_since) >= cfg.exit_stable_sec:
                was_notified = self.tg_notified
                duration = max(0.0, ts_now - self.entered_at) if self.entered_at > 0 else 0.0
                self.throttled = False
                self.entered_at = 0.0
                self.trigger_reason = ""
                self.tg_notified = False
                self.exit_stable_since = 0.0
                self.idle_since = 0.0
                self.stall_sustain_since = 0.0
                self.stall_non_match_since = 0.0
                self.last_eval_stall_sustain_sec = 0.0
                self.starve_sustain_since = 0.0
                self.starve_non_match_since = 0.0
                self.last_eval_starve_sustain_sec = 0.0
                self.last_recovered_at = ts_now
                self.cooldown_until = max(self.cooldown_until, ts_now + cfg.cooldown_sec)
                should_notify = bool(was_notified and not cfg.shadow_mode)
                tag = "[THROTTLE_V3][SHADOW]" if cfg.shadow_mode else "[THROTTLE_V3]"
                logger.info(
                    f"{tag} EXIT THROTTLED -> NORMAL avg_60s={avg_kbps_60:.1f}KB/s "
                    f"bytes_60s={bytes_60} zero_ratio={zero_ratio:.2f} p50={p50_kbps:.1f}KB/s "
                    f"starve_ratio={starve_ratio:.2f} starved={starved_tasks}/{eligible_count} "
                    f"duration={int(duration)}s notify={should_notify} cooldown={int(cfg.cooldown_sec)}s"
                )
                return ThrottleDecision(
                    action="exit",
                    should_notify=should_notify,
                    throttled=False,
                    trigger_reason="",
                    avg_kbps=avg_kbps_60,
                    window_bytes=bytes_60,
                    window_sec=exit_win,
                    no_progress_sec=no_progress_sec,
                    zero_bucket_ratio=zero_ratio,
                    active_tasks=eligible_count,
                    shadow=cfg.shadow_mode,
                    p50_kbps=p50_kbps,
                    stall_sustain_sec=0.0,
                    starve_ratio=starve_ratio,
                    starved_tasks=starved_tasks,
                    task_starvation_sustain=0.0,
                )
        else:
            self.exit_stable_since = 0.0

        return ThrottleDecision(
            action=None,
            should_notify=False,
            throttled=True,
            trigger_reason=self.trigger_reason,
            avg_kbps=self.last_eval_avg_kbps,
            window_bytes=self.last_eval_window_bytes,
            window_sec=cfg.window_sec,
            no_progress_sec=no_progress_sec,
            zero_bucket_ratio=zero_ratio,
            active_tasks=eligible_count,
            shadow=cfg.shadow_mode,
            p50_kbps=p50_kbps,
            stall_sustain_sec=0.0,
            starve_ratio=starve_ratio,
            starved_tasks=starved_tasks,
            task_starvation_sustain=starve_sustain_sec,
        )

    def resolve_notify_target(self, runtime_obj: Any = None) -> Tuple[Any, Any]:
        """Resolve (bot, chat_id) for global tick notifications (with runtime fallback)."""
        with self._lock:
            bot = self.notify_bot
            chat_id = self.notify_chat_id
        if bot is not None and chat_id:
            return bot, chat_id
        if runtime_obj is not None:
            rt_bot_wrap = getattr(runtime_obj, "bot", None)
            if bot is None and rt_bot_wrap is not None:
                bot = getattr(rt_bot_wrap, "bot", None)
            if not chat_id:
                # Prefer numeric private user IDs already resolved by DownloadBot.start()
                # (handles default config allowed_user_ids: ['me'] on cold start).
                candidate_lists = []
                if rt_bot_wrap is not None:
                    bot_allowed = getattr(rt_bot_wrap, "allowed_user_ids", None)
                    if bot_allowed:
                        candidate_lists.append(bot_allowed)
                app_obj = getattr(runtime_obj, "app", None)
                app_allowed = getattr(app_obj, "allowed_user_ids", None) if app_obj is not None else None
                if app_allowed:
                    candidate_lists.append(app_allowed)
                for allowed in candidate_lists:
                    for uid in allowed:
                        if isinstance(uid, int) and not isinstance(uid, bool) and uid > 0:
                            chat_id = uid
                            break
                        if isinstance(uid, str) and uid.lstrip("-").isdigit():
                            parsed = int(uid)
                            if parsed > 0:
                                chat_id = parsed
                                break
                    if chat_id:
                        break
                # Secondary fallback: allow any non-zero numeric ID if no positive DM ID found
                if not chat_id:
                    for allowed in candidate_lists:
                        for uid in allowed:
                            if isinstance(uid, int) and not isinstance(uid, bool) and uid != 0:
                                chat_id = uid
                                break
                            if isinstance(uid, str) and uid.lstrip("-").isdigit():
                                parsed = int(uid)
                                if parsed != 0:
                                    chat_id = parsed
                                    break
                        if chat_id:
                            break
        return bot, chat_id

    def get_snapshot(self, *, now: Optional[float] = None) -> dict:
        """O(1) thread-safe snapshot for WebUI ``/get_flood_wait`` & legacy callers."""
        ts_now = self._clock() if now is None else float(now)
        with self._lock:
            cfg = self.config
            visible_active = bool(self.throttled and cfg.enabled and not cfg.shadow_mode)
            elapsed = (
                max(0, int(ts_now - self.entered_at))
                if (visible_active and self.entered_at > 0)
                else 0
            )
            threshold_kbps = (
                cfg.single_task_enter_avg_kbps
                if self.last_eval_active_tasks == 1
                else cfg.enter_avg_kbps
            )
            return {
                # V2 fields (100% preserved for pin_status / WebUI / legacy callers)
                "active": visible_active,
                "elapsed": elapsed,
                "avg_kbps": round(self.last_eval_avg_kbps, 1),
                "window_bytes": int(self.last_eval_window_bytes),
                "window_sec": int(cfg.window_sec),
                "no_progress_sec": int(self.last_eval_no_progress_sec),
                "active_tasks": int(self.last_eval_active_tasks),
                "trigger_reason": self.trigger_reason if visible_active else "",
                "threshold_kbps": round(float(threshold_kbps), 1),
                "exit_threshold_kbps": round(float(cfg.exit_avg_kbps), 1),
                "zero_bucket_ratio": round(self.last_eval_zero_bucket_ratio, 2),
                "shadow_mode": bool(cfg.shadow_mode),
                "shadow_throttled": bool(self.throttled),
                # V3 additive stall-pattern diagnostics
                "p50_kbps": round(self.last_eval_p50_kbps, 1),
                "stall_window_sec": int(cfg.stall_window_sec),
                "stall_bucket_sec": int(cfg.stall_bucket_sec),
                "stall_sustain_sec": int(self.last_eval_stall_sustain_sec),
                "stall_zero_bucket_threshold": round(float(cfg.stall_zero_bucket_ratio), 2),
                "stall_p50_threshold_kbps": round(float(cfg.stall_p50_kbps), 1),
                # V3.1 additive per-task starvation diagnostics
                "starve_ratio": round(self.last_eval_starve_ratio, 2),
                "starved_tasks": int(self.last_eval_starved_tasks),
                "task_starvation_sustain": int(self.last_eval_starve_sustain_sec),
                "starve_gap_sec": int(cfg.starve_gap_sec),
                "starve_ratio_threshold": round(float(cfg.starve_ratio_threshold), 2),
                "starve_exit_ratio": round(float(cfg.starve_exit_ratio), 2),
                # Legacy compatibility keys (for existing callers/tests)
                "notified": visible_active,
                "since": self.entered_at if visible_active else 0.0,
                "recovery_since": self.exit_stable_since if visible_active else 0.0,
                "last_active_time": self.last_active_time,
            }


# Process-wide singleton shared across download_stat, media_downloader, web, and notify
global_throttle_state = GlobalThrottleState()
