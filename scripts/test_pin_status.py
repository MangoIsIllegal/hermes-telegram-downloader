#!/usr/bin/env python3
"""Unit tests for module/pin_status.py (Bot DM pinned rate-limit status state machine).

Pure stdlib + fake Bot client stubs (zero Pyrogram / network / DB dependencies).
Covers:
- Config parsing & defaults (enabled=True, keep_after_recover_sec=60) + resolve_notify_target
- Enter throttle -> send + pin(disable_notification=True) + HTML snapshot copy fields
- No periodic edit refresh during steady throttled state
- Internal upgrade / downgrade (silent <-> FloodWait 420) & trigger_reason change -> single in-place edit
- Recovery -> edit "✅ 已恢复" -> timeout -> unpin(message_id=...) + delete
- Re-entering throttle during recovery grace period -> cancel cleanup timer + in-place edit
- keep_after_recover_sec=0 -> immediate unpin + delete on recovery (no recovery edit)
- idle_reset -> immediate unpin + delete even when keep_after_recover_sec > 0
- Pin failure -> Plan C degradation (keep normal alert, no retry, no delete on exit, no exception)
- Startup reconciliation all 4 timings + user pin / task card false-delete protection
- notify_enabled=False / pin_status.enabled=False / shadow_mode=True / non-DM chat -> full no-op
- Isolated Bot FloodWait backoff & EN template coverage
"""

from __future__ import annotations

import asyncio
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from typing import Any, List, Optional

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from module.language import Language
from module.pin_status import (
    PIN_HEADER_EN,
    PIN_HEADER_ZH,
    PIN_STATUS_SENTINEL,
    ThrottlePinManager,
    is_pin_status_message,
    render_pin_flood,
    render_pin_recovered,
    render_pin_silent,
)
from module.throttle import GlobalThrottleState, PinStatusConfig, RateLimitConfig


class MessageIdInvalid(Exception):
    pass


class FloodWait(Exception):
    def __init__(self, value: int):
        super().__init__(f"FLOOD_WAIT_{value}")
        self.value = value


class FakeBotClient:
    """Fake Bot API client (does NOT declare both_sides in pin_chat_message)."""

    def __init__(
        self,
        *,
        pinned_message: Any = None,
        pin_error: Optional[Exception] = None,
        edit_error: Optional[Exception] = None,
        unpin_error: Optional[Exception] = None,
        send_error: Optional[Exception] = None,
        get_chat_error: Optional[Exception] = None,
        emit_service_msg_on_pin: bool = True,
    ) -> None:
        self.next_id = 100
        self.pinned_message = pinned_message
        self.pin_error = pin_error
        self.edit_error = edit_error
        self.unpin_error = unpin_error
        self.send_error = send_error
        self.get_chat_error = get_chat_error
        self.emit_service_msg_on_pin = emit_service_msg_on_pin

        self.sent: List[dict] = []
        self.edited: List[dict] = []
        self.pinned: List[dict] = []
        self.unpinned: List[dict] = []
        self.deleted: List[dict] = []
        self.get_chat_calls: List[Any] = []

    async def send_message(
        self,
        chat_id: Any,
        text: str,
        parse_mode: Any = None,
        disable_web_page_preview: bool = False,
        disable_notification: bool = False,
        reply_markup: Any = None,
    ) -> Any:
        if self.send_error is not None:
            raise self.send_error
        self.next_id += 1
        rec = {
            "id": self.next_id,
            "chat_id": chat_id,
            "text": text,
            "parse_mode": parse_mode,
            "disable_web_page_preview": disable_web_page_preview,
            "disable_notification": disable_notification,
            "reply_markup": reply_markup,
        }
        self.sent.append(rec)
        return SimpleNamespace(id=self.next_id, text=text)

    async def edit_message_text(
        self,
        chat_id: Any,
        message_id: int,
        text: str,
        parse_mode: Any = None,
        reply_markup: Any = None,
        disable_web_page_preview: bool = False,
    ) -> Any:
        if self.edit_error is not None:
            err = self.edit_error
            if isinstance(err, list):
                if err:
                    nxt = err.pop(0)
                    if nxt is not None:
                        raise nxt
            else:
                raise err
        rec = {
            "chat_id": chat_id,
            "message_id": message_id,
            "text": text,
            "parse_mode": parse_mode,
        }
        self.edited.append(rec)
        return SimpleNamespace(id=message_id, text=text)

    async def pin_chat_message(
        self,
        chat_id: Any,
        message_id: int,
        disable_notification: bool = False,
    ) -> Any:
        if self.pin_error is not None:
            raise self.pin_error
        self.pinned.append(
            {
                "chat_id": chat_id,
                "message_id": message_id,
                "disable_notification": disable_notification,
            }
        )
        if self.emit_service_msg_on_pin:
            self.next_id += 1
            return SimpleNamespace(id=self.next_id)
        return None

    async def unpin_chat_message(self, chat_id: Any, message_id: Optional[int] = None) -> bool:
        if self.unpin_error is not None:
            err = self.unpin_error
            if isinstance(err, list):
                if err:
                    nxt = err.pop(0)
                    if nxt is not None:
                        raise nxt
            else:
                raise err
        self.unpinned.append({"chat_id": chat_id, "message_id": message_id})
        return True

    async def delete_messages(self, chat_id: Any, message_ids: Any) -> bool:
        self.deleted.append({"chat_id": chat_id, "message_ids": message_ids})
        return True

    async def get_chat(self, chat_id: Any) -> Any:
        self.get_chat_calls.append(chat_id)
        if self.get_chat_error is not None:
            raise self.get_chat_error
        return SimpleNamespace(id=chat_id, pinned_message=self.pinned_message)


class FakePyrogramClient(FakeBotClient):
    """Fake Pyrogram MTProto client whose pin_chat_message explicitly declares both_sides."""

    async def pin_chat_message(
        self,
        chat_id: Any,
        message_id: int,
        disable_notification: bool = False,
        both_sides: bool = False,
    ) -> Any:
        if not both_sides:
            raise RuntimeError("BOT_ONESIDE_NOT_AVAIL")
        if self.pin_error is not None:
            raise self.pin_error
        self.pinned.append(
            {
                "chat_id": chat_id,
                "message_id": message_id,
                "disable_notification": disable_notification,
                "both_sides": both_sides,
            }
        )
        return None


def _flood_snap(
    *,
    active: bool = False,
    remaining: float = 0.0,
    wait_seconds: float = 0.0,
    started_at: float = 1700000000.0,
    reason: str = "",
) -> dict:
    return {
        "active": active,
        "remaining": remaining,
        "wait_seconds": wait_seconds if wait_seconds else remaining,
        "started_at": started_at if active else 0.0,
        "reason": reason if active else "",
    }


def _silent_snap(
    *,
    active: bool = False,
    trigger_reason: str = "low_throughput",
    elapsed: int = 120,
    since: float = 1700000000.0,
    avg_kbps: float = 34.0,
    threshold_kbps: float = 80.0,
    exit_threshold_kbps: float = 200.0,
    window_sec: int = 120,
    no_progress_sec: int = 0,
    active_tasks: int = 2,
    shadow_mode: bool = False,
) -> dict:
    return {
        "active": active,
        "trigger_reason": trigger_reason if active else "",
        "elapsed": elapsed if active else 0,
        "since": since if active else 0.0,
        "avg_kbps": avg_kbps,
        "threshold_kbps": threshold_kbps,
        "exit_threshold_kbps": exit_threshold_kbps,
        "window_sec": window_sec,
        "no_progress_sec": no_progress_sec,
        "active_tasks": active_tasks,
        "shadow_mode": shadow_mode,
    }


class TestPinStatus(unittest.TestCase):
    def test_config_defaults_aliases_and_resolve_notify_target(self):
        cfg_default = RateLimitConfig.from_dict(None)
        self.assertTrue(cfg_default.pin_status.enabled)
        self.assertEqual(cfg_default.pin_status.keep_after_recover_sec, 60)

        cfg_custom = RateLimitConfig.from_dict(
            {"pin_status": {"enabled": False, "keep_after_recover": 0}}
        )
        self.assertFalse(cfg_custom.pin_status.enabled)
        self.assertEqual(cfg_custom.pin_status.keep_after_recover_sec, 0)

        cfg_clamped = PinStatusConfig.from_dict({"keep_after_recover_sec": 9999})
        self.assertEqual(cfg_clamped.keep_after_recover_sec, 600)

        # resolve_notify_target prefers numeric private UID from runtime.bot.allowed_user_ids
        # even when app.allowed_user_ids is ['me'].
        gts = GlobalThrottleState()
        fake_bot = FakeBotClient()
        rt = SimpleNamespace(
            bot=SimpleNamespace(bot=fake_bot, allowed_user_ids=[1433424589]),
            app=SimpleNamespace(allowed_user_ids=["me"]),
        )
        b, cid = gts.resolve_notify_target(rt)
        self.assertIs(b, fake_bot)
        self.assertEqual(cid, 1433424589)

    def test_enter_silent_and_no_periodic_edit(self):
        async def _run():
            now = [1700000100.0]
            bot = FakeBotClient()
            mgr = ThrottlePinManager(PinStatusConfig(enabled=True, keep_after_recover_sec=60), clock=lambda: now[0])

            act = await mgr.sync_state(
                bot,
                1433424589,
                flood_snapshot=_flood_snap(active=False),
                throttle_snapshot=_silent_snap(active=True, avg_kbps=34.0, active_tasks=2),
                lang=Language.ZH,
            )
            self.assertEqual(act, "pinned")
            self.assertEqual(mgr.phase, "silent")
            self.assertEqual(len(bot.sent), 1)
            self.assertTrue(bot.sent[0]["disable_notification"])
            text = bot.sent[0]["text"]
            self.assertIn(PIN_HEADER_ZH, text)
            self.assertIn("⏳", text)
            self.assertIn("34 KB/s", text)
            self.assertIn("80 KB/s", text)
            self.assertIn("2 个", text)
            self.assertIn("快照值", text)
            self.assertIn("解除时自动撤销", text)
            self.assertIn(PIN_STATUS_SENTINEL, text)
            self.assertNotIn("—", text)

            self.assertEqual(len(bot.pinned), 1)
            self.assertEqual(bot.pinned[0]["message_id"], bot.sent[0]["id"])
            self.assertTrue(bot.pinned[0]["disable_notification"])
            # Service msg cleanup happened
            self.assertEqual(len(bot.deleted), 1)
            self.assertNotEqual(bot.deleted[0]["message_ids"], bot.sent[0]["id"])

            # Advance clock 60s, 180s, 600s -> strictly NO periodic edit!
            for delta in (60, 180, 600):
                now[0] += delta
                act2 = await mgr.sync_state(
                    bot,
                    1433424589,
                    flood_snapshot=_flood_snap(active=False),
                    throttle_snapshot=_silent_snap(active=True, elapsed=120 + delta, avg_kbps=25.0),
                    lang=Language.ZH,
                )
                self.assertEqual(act2, "noop")
            self.assertEqual(len(bot.edited), 0, "MUST NOT do periodic edit refresh")
            self.assertEqual(len(bot.sent), 1)
            self.assertEqual(len(bot.pinned), 1)

        asyncio.run(_run())

    def test_flood_wait_gate_and_pyrogram_both_sides_signature(self):
        async def _run():
            now = [1700000200.0]
            pyro_bot = FakePyrogramClient()
            mgr = ThrottlePinManager(PinStatusConfig(), clock=lambda: now[0])

            # <= 30s FloodWait -> silent, no pin
            act_short = await mgr.sync_state(
                pyro_bot,
                1433424589,
                flood_snapshot=_flood_snap(active=True, remaining=20.0, wait_seconds=20.0),
                throttle_snapshot=_silent_snap(active=False),
                flood_min_notify_sec=30.0,
                lang=Language.ZH,
            )
            self.assertEqual(act_short, "noop")
            self.assertEqual(len(pyro_bot.sent), 0)

            # > 30s FloodWait -> sends + pins (passing both_sides=True because FakePyrogramClient declares it)
            act_long = await mgr.sync_state(
                pyro_bot,
                1433424589,
                flood_snapshot=_flood_snap(
                    active=True,
                    remaining=180.0,
                    wait_seconds=180.0,
                    reason="download <script> FloodWait 180s",
                ),
                throttle_snapshot=_silent_snap(active=False, active_tasks=3),
                flood_min_notify_sec=30.0,
                lang=Language.ZH,
            )
            self.assertEqual(act_long, "pinned")
            self.assertEqual(mgr.phase, "flood")
            self.assertEqual(len(pyro_bot.pinned), 1)
            self.assertTrue(pyro_bot.pinned[0]["both_sides"])
            body = pyro_bot.sent[0]["text"]
            self.assertIn(PIN_HEADER_ZH, body)
            self.assertIn("&lt;script&gt;", body)
            self.assertNotIn("<script>", body)
            self.assertIn("快照值", body)
            self.assertIn("解除时自动撤销", body)
            self.assertNotIn("—", body)

        asyncio.run(_run())

    def test_upgrade_downgrade_and_trigger_reason_change_edit(self):
        async def _run():
            now = [1700000300.0]
            bot = FakeBotClient(emit_service_msg_on_pin=False)
            mgr = ThrottlePinManager(PinStatusConfig(), clock=lambda: now[0])

            # 1) Enter silent low_throughput
            act1 = await mgr.sync_state(
                bot,
                1433424589,
                flood_snapshot=_flood_snap(active=False),
                throttle_snapshot=_silent_snap(active=True, trigger_reason="low_throughput"),
                lang=Language.ZH,
            )
            self.assertEqual(act1, "pinned")
            msg_id = mgr.pinned_msg_id
            self.assertEqual(len(bot.sent), 1)
            self.assertEqual(len(bot.pinned), 1)

            # 2) trigger_reason changes low_throughput -> no_progress -> in-place edit once
            act2 = await mgr.sync_state(
                bot,
                1433424589,
                flood_snapshot=_flood_snap(active=False),
                throttle_snapshot=_silent_snap(
                    active=True, trigger_reason="no_progress", no_progress_sec=135
                ),
                lang=Language.ZH,
            )
            self.assertEqual(act2, "edited")
            self.assertEqual(len(bot.edited), 1)
            self.assertEqual(bot.edited[0]["message_id"], msg_id)
            self.assertIn("无新增下载字节", bot.edited[0]["text"])
            self.assertEqual(len(bot.sent), 1)
            self.assertEqual(len(bot.pinned), 1)

            # 3) Upgrade silent -> FloodWait 420 stacked -> in-place edit once
            act3 = await mgr.sync_state(
                bot,
                1433424589,
                flood_snapshot=_flood_snap(active=True, remaining=270.0, wait_seconds=270.0),
                throttle_snapshot=_silent_snap(active=True, trigger_reason="no_progress"),
                lang=Language.ZH,
            )
            self.assertEqual(act3, "edited")
            self.assertEqual(mgr.phase, "flood")
            self.assertEqual(len(bot.edited), 2)
            self.assertEqual(bot.edited[1]["message_id"], msg_id)
            self.assertIn("官方冷却", bot.edited[1]["text"])
            self.assertEqual(len(bot.sent), 1)
            self.assertEqual(len(bot.pinned), 1)

            # 4) Downgrade FloodWait 420 -> silent still active -> in-place edit once
            act4 = await mgr.sync_state(
                bot,
                1433424589,
                flood_snapshot=_flood_snap(active=False),
                throttle_snapshot=_silent_snap(active=True, trigger_reason="low_throughput", avg_kbps=40.0),
                lang=Language.ZH,
            )
            self.assertEqual(act4, "edited")
            self.assertEqual(mgr.phase, "silent")
            self.assertEqual(len(bot.edited), 3)
            self.assertEqual(bot.edited[2]["message_id"], msg_id)
            self.assertIn("静默限速", bot.edited[2]["text"])
            self.assertEqual(len(bot.sent), 1)
            self.assertEqual(len(bot.pinned), 1)

        asyncio.run(_run())

    def test_recover_edit_then_timeout_unpin_delete_and_reenter_cancel(self):
        async def _run():
            now = [1700000400.0]
            sleep_gate = asyncio.Event()

            async def _controlled_sleep(_sec: float) -> None:
                await sleep_gate.wait()

            bot = FakeBotClient(emit_service_msg_on_pin=False)
            mgr = ThrottlePinManager(
                PinStatusConfig(enabled=True, keep_after_recover_sec=60),
                clock=lambda: now[0],
                sleep_fn=_controlled_sleep,
            )

            # Enter -> Recover -> edit "✅ 已恢复" -> timer fires -> unpin + delete
            await mgr.sync_state(
                bot,
                1433424589,
                flood_snapshot=_flood_snap(active=False),
                throttle_snapshot=_silent_snap(active=True, since=1700000100.0),
                lang=Language.ZH,
            )
            msg_id = mgr.pinned_msg_id
            now[0] += 180.0
            act_rec = await mgr.sync_state(
                bot,
                1433424589,
                flood_snapshot=_flood_snap(active=False),
                throttle_snapshot=_silent_snap(active=False),
                action_hint="exit",
                exit_avg_kbps=420.0,
                lang=Language.ZH,
            )
            self.assertEqual(act_rec, "recovering")
            self.assertEqual(mgr.phase, "recovering")
            self.assertEqual(len(bot.edited), 1)
            self.assertIn(PIN_HEADER_ZH, bot.edited[0]["text"])
            self.assertIn("✅", bot.edited[0]["text"])
            self.assertIn("已恢复", bot.edited[0]["text"])
            self.assertIn("420 KB/s", bot.edited[0]["text"])
            self.assertIn("60 秒后", bot.edited[0]["text"])
            self.assertEqual(len(bot.unpinned), 0)

            # Release delayed timer -> unpin(message_id=msg_id) + delete
            sleep_gate.set()
            if mgr._recover_task is not None:
                await mgr._recover_task
            self.assertEqual(mgr.phase, "idle")
            self.assertEqual(mgr.pinned_msg_id, 0)
            self.assertEqual(len(bot.unpinned), 1)
            self.assertEqual(bot.unpinned[0]["message_id"], msg_id)
            self.assertEqual(len(bot.deleted), 1)
            self.assertEqual(bot.deleted[0]["message_ids"], msg_id)

            # Part B: Re-enter during recovery grace period cancels cleanup timer & edits in place
            sleep_gate2 = asyncio.Event()

            async def _controlled_sleep2(_sec: float) -> None:
                await sleep_gate2.wait()

            mgr2 = ThrottlePinManager(
                PinStatusConfig(enabled=True, keep_after_recover_sec=60),
                clock=lambda: now[0],
                sleep_fn=_controlled_sleep2,
            )
            bot2 = FakeBotClient(emit_service_msg_on_pin=False)
            await mgr2.sync_state(
                bot2,
                1433424589,
                flood_snapshot=_flood_snap(active=True, remaining=120.0, wait_seconds=120.0),
                throttle_snapshot=_silent_snap(active=False),
                lang=Language.ZH,
            )
            mid2 = mgr2.pinned_msg_id
            act_r2 = await mgr2.sync_state(
                bot2,
                1433424589,
                flood_snapshot=_flood_snap(active=False),
                throttle_snapshot=_silent_snap(active=False),
                lang=Language.ZH,
            )
            self.assertEqual(act_r2, "recovering")
            old_task = mgr2._recover_task
            # Re-enter silent throttle after 20s
            now[0] += 20.0
            act_re = await mgr2.sync_state(
                bot2,
                1433424589,
                flood_snapshot=_flood_snap(active=False),
                throttle_snapshot=_silent_snap(active=True, avg_kbps=30.0),
                lang=Language.ZH,
            )
            self.assertEqual(act_re, "edited")
            self.assertEqual(mgr2.phase, "silent")
            self.assertEqual(mgr2.pinned_msg_id, mid2)
            self.assertEqual(len(bot2.sent), 1)
            self.assertEqual(len(bot2.pinned), 1)
            # Even after letting loop run & signalling old event, cancelled task must NOT unpin!
            sleep_gate2.set()
            await asyncio.sleep(0)
            if old_task is not None:
                self.assertTrue(old_task.cancelled() or old_task.done())
            self.assertEqual(len(bot2.unpinned), 0)
            self.assertEqual(len(bot2.deleted), 0)

        asyncio.run(_run())

    def test_keep_after_recover_zero_and_idle_reset(self):
        async def _run():
            now = [1700000500.0]
            bot = FakeBotClient(emit_service_msg_on_pin=False)
            mgr = ThrottlePinManager(
                PinStatusConfig(enabled=True, keep_after_recover_sec=0),
                clock=lambda: now[0],
            )
            await mgr.sync_state(
                bot,
                1433424589,
                flood_snapshot=_flood_snap(active=False),
                throttle_snapshot=_silent_snap(active=True),
                lang=Language.ZH,
            )
            mid = mgr.pinned_msg_id
            act = await mgr.sync_state(
                bot,
                1433424589,
                flood_snapshot=_flood_snap(active=False),
                throttle_snapshot=_silent_snap(active=False),
                action_hint="exit",
                lang=Language.ZH,
            )
            self.assertEqual(act, "unpinned")
            self.assertEqual(mgr.phase, "idle")
            self.assertEqual(len(bot.edited), 0, "keep_after_recover_sec=0 MUST NOT edit to recovered")
            self.assertEqual(len(bot.unpinned), 1)
            self.assertEqual(bot.unpinned[0]["message_id"], mid)
            self.assertEqual(len(bot.deleted), 1)
            self.assertEqual(bot.deleted[0]["message_ids"], mid)

            # idle_reset with keep_after_recover_sec=60 MUST also immediately unpin + delete (no "✅ 已恢复")
            bot2 = FakeBotClient(emit_service_msg_on_pin=False)
            mgr2 = ThrottlePinManager(
                PinStatusConfig(enabled=True, keep_after_recover_sec=60),
                clock=lambda: now[0],
            )
            await mgr2.sync_state(
                bot2,
                1433424589,
                flood_snapshot=_flood_snap(active=False),
                throttle_snapshot=_silent_snap(active=True),
                lang=Language.ZH,
            )
            mid2 = mgr2.pinned_msg_id
            act_idle = await mgr2.sync_state(
                bot2,
                1433424589,
                flood_snapshot=_flood_snap(active=False),
                throttle_snapshot=_silent_snap(active=False),
                action_hint="idle_reset",
                lang=Language.ZH,
            )
            self.assertEqual(act_idle, "unpinned")
            self.assertEqual(mgr2.phase, "idle")
            self.assertEqual(len(bot2.edited), 0)
            self.assertEqual(len(bot2.unpinned), 1)
            self.assertEqual(bot2.unpinned[0]["message_id"], mid2)
            self.assertEqual(len(bot2.deleted), 1)

        asyncio.run(_run())

    def test_pin_failure_degrades_to_normal_message_plan_c(self):
        async def _run():
            now = [1700000600.0]
            bot = FakeBotClient(pin_error=PermissionError("CHAT_ADMIN_REQUIRED"))
            mgr = ThrottlePinManager(PinStatusConfig(enabled=True, keep_after_recover_sec=60), clock=lambda: now[0])

            # Enter -> send succeeds, pin raises -> degrades cleanly without raising
            act = await mgr.sync_state(
                bot,
                1433424589,
                flood_snapshot=_flood_snap(active=False),
                throttle_snapshot=_silent_snap(active=True),
                lang=Language.ZH,
            )
            self.assertEqual(act, "degraded")
            self.assertTrue(mgr.pin_degraded)
            self.assertEqual(mgr.phase, "silent")
            self.assertEqual(len(bot.sent), 1, "Must keep already-sent message without sending a duplicate")

            # Steady state -> noop, does NOT retry pin
            act2 = await mgr.sync_state(
                bot,
                1433424589,
                flood_snapshot=_flood_snap(active=False),
                throttle_snapshot=_silent_snap(active=True),
                lang=Language.ZH,
            )
            self.assertEqual(act2, "noop")
            self.assertEqual(len(bot.sent), 1)

            # Recover -> cleared_degraded, does NOT unpin or delete the normal alert message
            act3 = await mgr.sync_state(
                bot,
                1433424589,
                flood_snapshot=_flood_snap(active=False),
                throttle_snapshot=_silent_snap(active=False),
                action_hint="exit",
                lang=Language.ZH,
            )
            self.assertEqual(act3, "cleared_degraded")
            self.assertEqual(mgr.phase, "idle")
            self.assertFalse(mgr.pin_degraded)
            self.assertEqual(len(bot.unpinned), 0)
            self.assertEqual(len(bot.deleted), 0)

        asyncio.run(_run())

    def test_startup_reconciliation_four_timings_and_non_throttle_protection(self):
        async def _run():
            bot_uid = 888001
            chat_id = 1433424589

            # Timing 1: Cold start (no old pin) -> noop, then immediate FloodWait enters & pins
            bot1 = FakeBotClient(pinned_message=None, emit_service_msg_on_pin=False)
            mgr1 = ThrottlePinManager(PinStatusConfig())
            r1 = await mgr1.reconcile_on_startup(bot1, chat_id=chat_id, bot_user_id=bot_uid)
            self.assertEqual(r1, "noop")
            a1 = await mgr1.sync_state(
                bot1,
                chat_id,
                flood_snapshot=_flood_snap(active=True, remaining=90.0, wait_seconds=90.0),
                throttle_snapshot=_silent_snap(active=False),
            )
            self.assertEqual(a1, "pinned")

            # Timing 2: Reconnect during throttle (transient unpin failure retry + deleted card rebuild)
            bot2 = FakeBotClient(
                emit_service_msg_on_pin=False,
                edit_error=[MessageIdInvalid("MESSAGE_ID_INVALID")],
                unpin_error=[ConnectionError("temporary disconnect"), None],
            )
            mgr2 = ThrottlePinManager(PinStatusConfig(keep_after_recover_sec=0))
            await mgr2.sync_state(
                bot2,
                chat_id,
                flood_snapshot=_flood_snap(active=False),
                throttle_snapshot=_silent_snap(active=True, trigger_reason="low_throughput"),
            )
            first_id = mgr2.pinned_msg_id
            # Upgrade while user deleted card -> MessageIdInvalid triggers clean rebuild + pin
            a2_rebuild = await mgr2.sync_state(
                bot2,
                chat_id,
                flood_snapshot=_flood_snap(active=True, remaining=120.0, wait_seconds=120.0),
                throttle_snapshot=_silent_snap(active=True),
            )
            self.assertEqual(a2_rebuild, "pinned")
            second_id = mgr2.pinned_msg_id
            self.assertNotEqual(second_id, first_id)
            # Recover hits transient unpin failure -> records pending_unpin_msg_id
            await mgr2.sync_state(
                bot2,
                chat_id,
                flood_snapshot=_flood_snap(active=False),
                throttle_snapshot=_silent_snap(active=False),
            )
            self.assertEqual(mgr2.pending_unpin_msg_id, second_id)
            # Next sync after reconnect automatically flushes pending unpin + delete
            await mgr2.sync_state(
                bot2,
                chat_id,
                flood_snapshot=_flood_snap(active=False),
                throttle_snapshot=_silent_snap(active=False),
            )
            self.assertEqual(mgr2.pending_unpin_msg_id, 0)
            self.assertEqual(len(bot2.unpinned), 1)
            self.assertEqual(bot2.unpinned[0]["message_id"], second_id)
            self.assertEqual(len(bot2.deleted), 1)

            # Timing 3: Restart while throttled (stale active pin #500 cleared first, then new observation pins #101)
            stale_active = SimpleNamespace(
                id=500,
                from_user=SimpleNamespace(id=bot_uid),
                text=render_pin_silent(avg_kbps=30.0, lang=Language.ZH),
            )
            bot3 = FakeBotClient(pinned_message=stale_active, emit_service_msg_on_pin=False)
            mgr3 = ThrottlePinManager(PinStatusConfig())
            r3 = await mgr3.reconcile_on_startup(bot3, chat_id=chat_id, bot_user_id=bot_uid)
            self.assertEqual(r3, "cleaned")
            self.assertEqual(bot3.unpinned[0]["message_id"], 500)
            self.assertEqual(bot3.deleted[0]["message_ids"], 500)
            a3 = await mgr3.sync_state(
                bot3,
                chat_id,
                flood_snapshot=_flood_snap(active=False),
                throttle_snapshot=_silent_snap(active=True),
            )
            self.assertEqual(a3, "pinned")
            self.assertNotEqual(mgr3.pinned_msg_id, 500)

            # Timing 4: Restart right as recovered (stale "✅ 已恢复" pin #600 cleared on startup -> 0 ghost pins)
            stale_recovered = SimpleNamespace(
                id=600,
                from_user=SimpleNamespace(id=bot_uid),
                text=render_pin_recovered(duration_sec=300, avg_kbps=350, keep_sec=60, lang=Language.ZH),
            )
            bot4 = FakeBotClient(pinned_message=stale_recovered, emit_service_msg_on_pin=False)
            mgr4 = ThrottlePinManager(PinStatusConfig())
            r4 = await mgr4.reconcile_on_startup(bot4, chat_id=chat_id, bot_user_id=bot_uid)
            self.assertEqual(r4, "cleaned")
            self.assertEqual(bot4.unpinned[0]["message_id"], 600)
            self.assertEqual(bot4.deleted[0]["message_ids"], 600)

            # Protection: user's own pin or user-pinned bot task card MUST NEVER be unpinned/deleted
            user_pin = SimpleNamespace(
                id=700,
                from_user=SimpleNamespace(id=chat_id),
                text=f"user note {PIN_STATUS_SENTINEL}",
            )
            self.assertFalse(is_pin_status_message(user_pin, bot_user_id=bot_uid))
            bot_u = FakeBotClient(pinned_message=user_pin)
            r_u = await ThrottlePinManager().reconcile_on_startup(bot_u, chat_id=chat_id, bot_user_id=bot_uid)
            self.assertEqual(r_u, "noop")
            self.assertEqual(len(bot_u.unpinned), 0)
            self.assertEqual(len(bot_u.deleted), 0)

            task_card_pin = SimpleNamespace(
                id=701,
                from_user=SimpleNamespace(id=bot_uid),
                text="⬇️ <b>下载中</b>\n进度：50%",
            )
            self.assertFalse(is_pin_status_message(task_card_pin, bot_user_id=bot_uid))
            bot_t = FakeBotClient(pinned_message=task_card_pin)
            r_t = await ThrottlePinManager().reconcile_on_startup(bot_t, chat_id=chat_id, bot_user_id=bot_uid)
            self.assertEqual(r_t, "noop")
            self.assertEqual(len(bot_t.unpinned), 0)
            self.assertEqual(len(bot_t.deleted), 0)

        asyncio.run(_run())

    def test_notify_disabled_pin_disabled_shadow_mode_and_group_chat(self):
        async def _run():
            bot = FakeBotClient(
                pinned_message=SimpleNamespace(
                    id=500,
                    from_user=SimpleNamespace(id=888),
                    text=render_pin_silent(lang=Language.ZH),
                )
            )
            # 1) notify_enabled=False -> EVERYTHING is no-op (zero API calls)
            mgr_off = ThrottlePinManager(PinStatusConfig(enabled=True), notify_enabled=False)
            r_rec = await mgr_off.reconcile_on_startup(bot, chat_id=1433424589, bot_user_id=888)
            self.assertEqual(r_rec, "skipped")
            a1 = await mgr_off.sync_state(
                bot,
                1433424589,
                flood_snapshot=_flood_snap(active=True, remaining=180.0, wait_seconds=180.0),
                throttle_snapshot=_silent_snap(active=True),
            )
            self.assertEqual(a1, "noop")
            self.assertEqual(len(bot.get_chat_calls), 0)
            self.assertEqual(len(bot.sent), 0)
            self.assertEqual(len(bot.pinned), 0)
            self.assertEqual(len(bot.unpinned), 0)

            # 2) pin_status.enabled=False -> all no-op
            mgr_pin_off = ThrottlePinManager(PinStatusConfig(enabled=False), notify_enabled=True)
            self.assertEqual(
                await mgr_pin_off.reconcile_on_startup(bot, chat_id=1433424589, bot_user_id=888),
                "skipped",
            )
            self.assertEqual(
                await mgr_pin_off.sync_state(
                    bot,
                    1433424589,
                    flood_snapshot=_flood_snap(active=True, remaining=180.0, wait_seconds=180.0),
                    throttle_snapshot=_silent_snap(active=True),
                ),
                "noop",
            )

            # 3) shadow_mode=True -> no-op
            mgr_on = ThrottlePinManager(PinStatusConfig(enabled=True), notify_enabled=True)
            self.assertEqual(
                await mgr_on.sync_state(
                    bot,
                    1433424589,
                    flood_snapshot=_flood_snap(active=False),
                    throttle_snapshot=_silent_snap(active=True, shadow_mode=True),
                ),
                "noop",
            )

            # 4) Group/channel chat_id <= 0 or bot=None -> no-op
            self.assertEqual(
                await mgr_on.sync_state(
                    bot,
                    -1001234567890,
                    flood_snapshot=_flood_snap(active=True, remaining=180.0, wait_seconds=180.0),
                    throttle_snapshot=_silent_snap(active=False),
                ),
                "noop",
            )
            self.assertEqual(
                await mgr_on.sync_state(
                    None,
                    1433424589,
                    flood_snapshot=_flood_snap(active=True, remaining=180.0, wait_seconds=180.0),
                    throttle_snapshot=_silent_snap(active=False),
                ),
                "noop",
            )
            self.assertEqual(len(bot.sent), 0)
            self.assertEqual(len(bot.pinned), 0)

        asyncio.run(_run())

    def test_bot_flood_backoff_shutdown_and_en_templates(self):
        async def _run():
            now = [1700001000.0]
            bot_fw = FakeBotClient(send_error=FloodWait(25))
            mgr = ThrottlePinManager(PinStatusConfig(), clock=lambda: now[0])
            act = await mgr.sync_state(
                bot_fw,
                1433424589,
                flood_snapshot=_flood_snap(active=False),
                throttle_snapshot=_silent_snap(active=True),
            )
            self.assertEqual(act, "error")
            self.assertGreaterEqual(mgr.pin_backoff_until, now[0] + 30.0)
            # During backoff window -> skips API calls cleanly
            bot_fw.send_error = None
            self.assertEqual(
                await mgr.sync_state(
                    bot_fw,
                    1433424589,
                    flood_snapshot=_flood_snap(active=False),
                    throttle_snapshot=_silent_snap(active=True),
                ),
                "noop",
            )

            # Graceful shutdown while in recovering phase unpins + deletes immediately
            bot_sd = FakeBotClient(emit_service_msg_on_pin=False)
            gate = asyncio.Event()
            mgr_sd = ThrottlePinManager(
                PinStatusConfig(keep_after_recover_sec=60),
                clock=lambda: now[0],
                sleep_fn=lambda _s: gate.wait(),
            )
            await mgr_sd.sync_state(
                bot_sd,
                1433424589,
                flood_snapshot=_flood_snap(active=False),
                throttle_snapshot=_silent_snap(active=True),
            )
            mid_sd = mgr_sd.pinned_msg_id
            await mgr_sd.sync_state(
                bot_sd,
                1433424589,
                flood_snapshot=_flood_snap(active=False),
                throttle_snapshot=_silent_snap(active=False),
            )
            self.assertEqual(mgr_sd.phase, "recovering")
            await mgr_sd.shutdown(bot_sd, timeout=2.0)
            self.assertEqual(mgr_sd.phase, "idle")
            self.assertEqual(len(bot_sd.unpinned), 1)
            self.assertEqual(bot_sd.unpinned[0]["message_id"], mid_sd)
            self.assertEqual(len(bot_sd.deleted), 1)

            # EN templates sanity check (header, sentinel, no em dash)
            for txt in (
                render_pin_flood(remaining_sec=120, started_at=now[0], active_tasks=2, lang=Language.EN),
                render_pin_silent(trigger_reason="low_throughput", elapsed_sec=180, lang=Language.EN),
                render_pin_silent(trigger_reason="no_progress", no_progress_sec=95, lang=Language.EN),
                render_pin_recovered(duration_sec=240, avg_kbps=310, keep_sec=60, lang=Language.EN),
            ):
                self.assertIn(PIN_HEADER_EN, txt)
                self.assertIn(PIN_STATUS_SENTINEL, txt)
                self.assertNotIn("—", txt)

        asyncio.run(_run())


if __name__ == "__main__":
    unittest.main(verbosity=2)
