"""Centralized Pyrogram patches and Client/Session hooks (M2 + S-05).

All Pyrogram monkey-patches live here and are applied once at startup via
``apply_pyrogram_patches(tcp_timeout=900)`` before any Client is instantiated:
  1. TCP.TIMEOUT increase (prevents reconnect storms during TG throttling)
  2. Message._parse ChannelInvalid wrapper (idempotent, preserves _SafeReplyClient)
  3. Client.handle_download resume-preserving patch (S-05 optimal fix)
  4. HookSession / HookClient with configurable start timeout
"""

import asyncio
import os
import re
import shutil
from io import BytesIO

import pyrogram
from loguru import logger


class HookSession(pyrogram.session.Session):
    """Hook Session with configurable START_TIMEOUT."""

    def start_timeout(self: pyrogram.session.Session, start_timeout: int):
        """Set the start timeout for the session."""
        self.START_TIMEOUT = start_timeout


# pylint: disable=all
class HookClient(pyrogram.Client):
    """Hook Client that injects HookSession with custom START_TIME_OUT."""

    START_TIME_OUT = 60

    def __init__(self, name: str, **kwargs):
        if "start_timeout" in kwargs:
            value = kwargs.get("start_timeout")
            if value:
                self.START_TIME_OUT = value
            kwargs.pop("start_timeout")

        super().__init__(name, **kwargs)

    async def connect(self) -> bool:
        """Connect the client to Telegram servers using HookSession."""
        if self.is_connected:  # type: ignore
            raise ConnectionError("Client is already connected")

        await self.load_session()

        self.session = HookSession(
            self,
            await self.storage.dc_id(),
            await self.storage.auth_key(),
            await self.storage.test_mode(),
        )
        self.session.start_timeout(self.START_TIME_OUT)

        await self.session.start()

        self.is_connected = True

        return bool(await self.storage.user_id())

    async def start(self):
        """Start the client by performing necessary initialization steps."""
        is_authorized = await self.connect()

        try:
            if not is_authorized:
                await self.authorize()

            if not await self.storage.is_bot() and self.takeout:
                self.takeout_id = (
                    await self.invoke(
                        pyrogram.raw.functions.account.InitTakeoutSession()
                    )
                ).id
                logger.warning(f"Takeout session {self.takeout_id} initiated")

            await self.invoke(pyrogram.raw.functions.updates.GetState())
        except (Exception, KeyboardInterrupt):
            await self.disconnect()
            raise
        else:
            self.me = await self.get_me()
            await self.initialize()
            await self.dispatcher.start()

            return self


def _patch_tcp_timeout(tcp_timeout: int = 900):
    """Patch A: Increase Pyrogram TCP.TIMEOUT to avoid reconnect storms under throttling."""
    from pyrogram.connection.transport.tcp import TCP as _TCP

    old_timeout = getattr(_TCP, "TIMEOUT", None)
    _TCP.TIMEOUT = tcp_timeout
    if old_timeout != tcp_timeout:
        logger.info(f"Patched TCP.TIMEOUT: {old_timeout}s -> {_TCP.TIMEOUT}s")


def _patch_message_parse():
    """Patch B: Swallow ChannelInvalid in Message._parse (idempotent).

    When a monitored channel has messages replying to another channel the user
    account cannot access, Message._parse throws ChannelInvalid and drops the
    entire update. Wrap Message._parse so it retries with _SafeReplyClient.
    """
    from pyrogram.types import Message as _PMsg

    if getattr(_PMsg._parse, "_tgdown_channel_invalid_patch", False):
        return

    try:
        from pyrogram.errors import ChannelInvalid as _ChannelInvalidErr
    except ImportError:
        from pyrogram.errors.exceptions.bad_request_400 import (
            ChannelInvalid as _ChannelInvalidErr,
        )

    _orig_msg_parse = _PMsg._parse

    class _SafeReplyClient:
        """Pass-through client that swallows ChannelInvalid in reply fetches."""

        def __init__(self, client):
            self._client = client

        async def get_messages(self, *a, **kw):
            try:
                return await self._client.get_messages(*a, **kw)
            except _ChannelInvalidErr:
                return None

        async def get_stories(self, *a, **kw):
            try:
                return await self._client.get_stories(*a, **kw)
            except _ChannelInvalidErr:
                return None

        async def get_forum_topics_by_id(self, *a, **kw):
            try:
                return await self._client.get_forum_topics_by_id(*a, **kw)
            except _ChannelInvalidErr:
                return None

        def __getattr__(self, name):
            return getattr(self._client, name)

    async def _safe_msg_parse(client, *args, **kwargs):
        try:
            return await _orig_msg_parse(client, *args, **kwargs)
        except _ChannelInvalidErr:
            logger.warning(
                "ChannelInvalid in Message._parse — "
                "retrying without reply_to_message"
            )
            return await _orig_msg_parse(_SafeReplyClient(client), *args, **kwargs)

    _safe_msg_parse._tgdown_channel_invalid_patch = True
    _PMsg._parse = _safe_msg_parse
    logger.info("Patched Message._parse: ChannelInvalid no longer drops updates")


def _patch_handle_download():
    """Patch C (S-05): Preserve non-empty .temp on error & propagate real exceptions.

    - Preserves non-empty .temp files (only removes 0-byte shells)
    - Opens existing non-empty .temp with 'r+b' instead of 'wb' to avoid truncation
    - Only pyrogram.StopTransmission returns None (user cancel/stop)
    - KeyboardInterrupt / SystemExit are re-raised immediately
    - CancelledError, FloodWait, FloodPremiumWait, BadRequest, TimeoutError,
      OSError, ConnectionError (and any other exception) are logged and re-raised
    """
    from pyrogram.client import Client as _Client

    if getattr(_Client.handle_download, "_tgdown_resume_patch", False):
        return

    async def handle_download_keep_temp(self, packet):
        file_id, directory, file_name, in_memory, file_size, progress, progress_args = packet

        if not in_memory:
            os.makedirs(directory, exist_ok=True)
        temp_file_path = (
            os.path.abspath(re.sub("\\\\", "/", os.path.join(directory, file_name)))
            + ".temp"
        )

        # Open existing non-empty .temp with "r+b" so get_file failure won't
        # truncate previously downloaded bytes to 0.
        used_rplus = False
        if (
            not in_memory
            and os.path.exists(temp_file_path)
            and os.path.getsize(temp_file_path) > 0
        ):
            file = open(temp_file_path, "r+b")
            used_rplus = True
        else:
            file = BytesIO() if in_memory else open(temp_file_path, "wb")

        try:
            async for chunk in self.get_file(
                file_id, file_size, 0, 0, progress, progress_args
            ):
                file.write(chunk)
        except BaseException as e:
            if not in_memory:
                try:
                    file.close()
                except Exception:
                    pass
                # Preserve non-empty .temp for resume; only delete 0-byte empty shell
                try:
                    if os.path.exists(temp_file_path) and os.path.getsize(temp_file_path) == 0:
                        os.remove(temp_file_path)
                except Exception:
                    pass

            if isinstance(e, (KeyboardInterrupt, SystemExit)):
                raise

            if isinstance(e, pyrogram.StopTransmission):
                return None

            if isinstance(e, asyncio.CancelledError):
                logger.debug(f"handle_download cancelled for {file_name}")
                raise

            logger.warning(
                f"handle_download failed for {file_name}: {type(e).__name__}: {e}"
            )
            raise
        else:
            if in_memory:
                file.name = file_name
                return file
            if used_rplus:
                try:
                    file.truncate()
                except Exception:
                    pass
            file.close()
            file_path = os.path.splitext(temp_file_path)[0]
            shutil.move(temp_file_path, file_path)
            return file_path

    handle_download_keep_temp._tgdown_resume_patch = True
    _Client.handle_download = handle_download_keep_temp
    logger.info("Patched Client.handle_download: preserve .temp and propagate errors")


def apply_pyrogram_patches(tcp_timeout: int = 900):
    """Apply all Pyrogram monkey-patches (idempotent, call once before Client init)."""
    _patch_tcp_timeout(tcp_timeout=tcp_timeout)
    _patch_message_parse()
    _patch_handle_download()
