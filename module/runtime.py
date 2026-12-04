"""Shared runtime state singleton (M1).

Zero business-module imports by design so any module (media_downloader,
download_stat, bot, web, pyrogram_extension) can import ``runtime`` without
circular imports or hitting the ``__main__`` dual-module trap.
"""

import asyncio
import threading
import time
from typing import Any, Callable, Optional


class RuntimeState:
    """Process-wide runtime references, counters, callbacks, and loop bridges."""

    def __init__(self):
        self._lock = threading.RLock()
        self.loop: Optional[asyncio.AbstractEventLoop] = None
        self.queue: Optional[asyncio.Queue] = None
        self.app: Any = None
        self.bot: Any = None
        self._main_client: Any = None

        # Active download counter (worker pickup +1, finish/fail/cancel -1)
        self.active_downloads: int = 0

        # Shared connection error counter for main Pyrogram client
        self.client_conn_errors: dict = {"count": 0}

        # 24h silent-throttle restarter state (S-06):
        # - last_progress: latest download progress timestamp across all tasks (0 = uninitialized)
        # - restarts: consecutive auto-restarts without progress (reset to 0 on any progress)
        self.throttle_state: dict = {
            "last_progress": 0.0,
            "restarts": 0,
        }

        # Registered callbacks (set by media_downloader.main())
        self._set_worker_target_cb: Optional[Callable[[int], Any]] = None
        self._maybe_reconnect_client_cb: Optional[Callable[..., Any]] = None

    @property
    def main_client(self) -> Any:
        """Get the main Pyrogram user client."""
        return self._main_client

    @main_client.setter
    def main_client(self, client: Any):
        """Set the main Pyrogram user client."""
        self._main_client = client

    def get_main_client(self) -> Any:
        """Explicit getter for main Pyrogram user client."""
        return self._main_client

    def set_main_client(self, client: Any):
        """Explicit setter for main Pyrogram user client."""
        self._main_client = client

    def register_callbacks(
        self,
        *,
        set_worker_target: Optional[Callable[[int], Any]] = None,
        maybe_reconnect_client: Optional[Callable[..., Any]] = None,
    ):
        """Register runtime control callbacks from media_downloader."""
        with self._lock:
            if set_worker_target is not None:
                self._set_worker_target_cb = set_worker_target
            if maybe_reconnect_client is not None:
                self._maybe_reconnect_client_cb = maybe_reconnect_client

    def set_worker_target(self, target: int) -> Any:
        """Invoke registered worker-pool scaling callback."""
        cb = self._set_worker_target_cb
        if cb is None:
            raise RuntimeError("runtime.set_worker_target callback is not registered")
        return cb(target)

    async def maybe_reconnect_client(self, force: bool = False) -> bool:
        """Invoke registered client reconnect coroutine."""
        cb = self._maybe_reconnect_client_cb
        if cb is None:
            return False
        return await cb(force=force)

    def record_progress(self, ts: Optional[float] = None):
        """Record latest download progress timestamp and reset consecutive restart count (S-06)."""
        now = time.time() if ts is None else float(ts)
        with self._lock:
            self.throttle_state["last_progress"] = now
            self.throttle_state["restarts"] = 0

    def inc_conn_errors(self, delta: int = 1) -> int:
        """Increment main client connection error count."""
        with self._lock:
            self.client_conn_errors["count"] += delta
            return self.client_conn_errors["count"]

    def reset_conn_errors(self):
        """Reset main client connection error count to 0."""
        with self._lock:
            self.client_conn_errors["count"] = 0

    def call_soon_threadsafe(self, callback: Callable, *args) -> bool:
        """Schedule a synchronous callback onto the main asyncio event loop."""
        loop = self.loop
        if loop is None or loop.is_closed():
            return False
        if loop.is_running():
            loop.call_soon_threadsafe(callback, *args)
            return True
        return False

    def run_coro_threadsafe(self, coro):
        """Submit a coroutine to the main asyncio event loop from another thread."""
        loop = self.loop
        if loop is None or loop.is_closed() or not loop.is_running():
            coro.close()
            raise RuntimeError("runtime event loop is not running")
        return asyncio.run_coroutine_threadsafe(coro, loop)


runtime = RuntimeState()
