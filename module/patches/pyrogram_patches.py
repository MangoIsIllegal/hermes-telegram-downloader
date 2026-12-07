"""Centralized Pyrogram patches and Client/Session hooks (M2 + S-05).

All Pyrogram monkey-patches live here and are applied once at startup via
``apply_pyrogram_patches(tcp_timeout=900)`` before any Client is instantiated:
  1. TCP.TIMEOUT increase (prevents reconnect storms during TG throttling)
  2. Message._parse ChannelInvalid wrapper (idempotent, preserves _SafeReplyClient)
  3. Client.handle_download resume-preserving patch (S-05 optimal fix)
  4. Client.get_file finer download chunk size (256 KiB for ~4s live speed updates)
  5. HookSession / HookClient with configurable start timeout
"""

import asyncio
import functools
import inspect
import logging
import os
import re
import shutil
from hashlib import sha256
from io import BytesIO

import pyrogram
from loguru import logger

# Pyrogram upstream default chunk size is 1 MiB (1024 * 1024).
# Shrinking to 256 KiB (4x finer) makes progress callbacks fire every ~4s at 64 KB/s
# (and ~2s at 128 KB/s) while staying aligned with MTProto (power-of-2 divisor of 1 MiB),
# AES-CTR (16-byte blocks), and Telegram CDN file hashes (128 KiB blocks).
DEFAULT_PYROGRAM_CHUNK_SIZE: int = 1024 * 1024
DOWNLOAD_CHUNK_SIZE: int = 256 * 1024
_VALID_DOWNLOAD_CHUNK_SIZES = (
    128 * 1024,
    256 * 1024,
    512 * 1024,
    1024 * 1024,
)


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


def get_download_chunk_size(client=None) -> int:
    """Return the active download chunk size (bytes) for Client.get_file.

    Inspects the client's get_file method first, then pyrogram.client.Client.get_file,
    falling back to Pyrogram's upstream 1 MiB default if unpatched.
    """
    if client is not None:
        fn = getattr(client, "get_file", None)
        cs = getattr(fn, "_tgdown_chunk_size", None)
        if isinstance(cs, int) and cs > 0:
            return cs
    try:
        from pyrogram.client import Client as _Client

        cs = getattr(_Client.get_file, "_tgdown_chunk_size", None)
        if isinstance(cs, int) and cs > 0:
            return cs
    except Exception:
        pass
    return DEFAULT_PYROGRAM_CHUNK_SIZE


def _resolve_get_file_deps():
    """Resolve Pyrogram internals needed by Client.get_file dynamically."""
    import pyrogram.client as _pclient

    raw = getattr(_pclient, "raw", None) or getattr(pyrogram, "raw", None)
    utils = getattr(_pclient, "utils", None) or getattr(pyrogram, "utils", None)

    get_session = getattr(_pclient, "get_session", None)
    if get_session is None:
        from pyrogram.methods.messages.inline_session import (
            get_session as _gs,
        )

        get_session = _gs

    Session = getattr(_pclient, "Session", None)
    if Session is None:
        from pyrogram.session import Session as _Sess

        Session = _Sess

    Auth = getattr(_pclient, "Auth", None)
    if Auth is None:
        from pyrogram.session import Auth as _Auth

        Auth = _Auth

    aes = getattr(_pclient, "aes", None)
    if aes is None:
        from pyrogram.crypto import aes as _aes

        aes = _aes

    FileType = getattr(_pclient, "FileType", None)
    ThumbnailSource = getattr(_pclient, "ThumbnailSource", None)
    if FileType is None or ThumbnailSource is None:
        from pyrogram.file_id import (
            FileType as _FileType,
            ThumbnailSource as _ThumbnailSource,
        )

        FileType = FileType or _FileType
        ThumbnailSource = ThumbnailSource or _ThumbnailSource

    errors_mod = getattr(pyrogram, "errors", None)
    CDNFileHashMismatch = getattr(_pclient, "CDNFileHashMismatch", None) or getattr(
        errors_mod, "CDNFileHashMismatch", None
    )
    VolumeLocNotFound = getattr(_pclient, "VolumeLocNotFound", None) or getattr(
        errors_mod, "VolumeLocNotFound", None
    )
    FloodWait = getattr(_pclient, "FloodWait", None) or getattr(
        errors_mod, "FloodWait", None
    )
    FloodPremiumWait = getattr(_pclient, "FloodPremiumWait", None) or getattr(
        errors_mod, "FloodPremiumWait", None
    )
    if FloodWait is None or FloodPremiumWait is None:
        try:
            from pyrogram.errors.exceptions import flood_420 as _f420

            FloodWait = FloodWait or getattr(_f420, "FloodWait", None)
            FloodPremiumWait = FloodPremiumWait or getattr(
                _f420, "FloodPremiumWait", None
            )
        except Exception:
            pass

    pyro_log = getattr(_pclient, "log", None) or logging.getLogger("pyrogram.client")

    return (
        raw,
        utils,
        get_session,
        Session,
        Auth,
        aes,
        FileType,
        ThumbnailSource,
        CDNFileHashMismatch,
        VolumeLocNotFound,
        FloodWait,
        FloodPremiumWait,
        pyro_log,
    )


def _patch_get_file(chunk_size: int = DOWNLOAD_CHUNK_SIZE):
    """Patch D: Shrink Client.get_file download chunk_size from 1 MiB to 256 KiB (idempotent).

    Preserves all upstream Pyrogram Client.get_file semantics:
      - offset is measured in chunk units (offset_bytes = abs(offset) * chunk_size)
      - limit stops after abs(limit) chunks
      - file_size clamping and sync/async progress(current, total, *progress_args)
      - CHAT_PHOTO / PHOTO / DOCUMENT file locations
      - CDN redirect (upload.FileCdnRedirect), upload.GetCdnFile, CdnFileReuploadNeeded,
        AES-CTR256 decryption, and upload.GetCdnFileHashes verification bounded to
        the fetched decrypted chunk (since Telegram may return up to 1 MiB of 128 KiB hashes)
      - StopTransmission, FloodWait, and FloodPremiumWait propagation
    """
    if not isinstance(chunk_size, int) or chunk_size not in _VALID_DOWNLOAD_CHUNK_SIZES:
        raise ValueError(
            f"chunk_size must be one of {_VALID_DOWNLOAD_CHUNK_SIZES}, got {chunk_size!r}"
        )

    from pyrogram.client import Client as _Client

    current_fn = _Client.get_file
    if (
        getattr(current_fn, "_tgdown_chunk_patch", False)
        and getattr(current_fn, "_tgdown_chunk_size", None) == chunk_size
    ):
        return

    orig_get_file = getattr(current_fn, "_tgdown_orig_get_file", current_fn)

    async def get_file_small_chunks(
        self,
        file_id,
        file_size: int = 0,
        limit: int = 0,
        offset: int = 0,
        progress=None,
        progress_args: tuple = (),
    ):
        (
            raw,
            utils,
            get_session,
            Session,
            Auth,
            aes,
            FileType,
            ThumbnailSource,
            CDNFileHashMismatch,
            VolumeLocNotFound,
            FloodWait,
            FloodPremiumWait,
            pyro_log,
        ) = _resolve_get_file_deps()

        flood_exc_types = tuple(
            cls
            for cls in (FloodWait, FloodPremiumWait)
            if isinstance(cls, type) and issubclass(cls, BaseException)
        )
        vol_exc_types = (
            (VolumeLocNotFound,)
            if isinstance(VolumeLocNotFound, type)
            and issubclass(VolumeLocNotFound, BaseException)
            else ()
        )

        async with self.get_file_semaphore:
            file_type = file_id.file_type

            if file_type == FileType.CHAT_PHOTO:
                if file_id.chat_id > 0:
                    peer = raw.types.InputPeerUser(
                        user_id=file_id.chat_id,
                        access_hash=file_id.chat_access_hash,
                    )
                else:
                    if file_id.chat_access_hash == 0:
                        peer = raw.types.InputPeerChat(
                            chat_id=-file_id.chat_id,
                        )
                    else:
                        peer = raw.types.InputPeerChannel(
                            channel_id=utils.get_channel_id(file_id.chat_id),
                            access_hash=file_id.chat_access_hash,
                        )

                location = raw.types.InputPeerPhotoFileLocation(
                    peer=peer,
                    photo_id=file_id.media_id,
                    big=file_id.thumbnail_source == ThumbnailSource.CHAT_PHOTO_BIG,
                )
            elif file_type == FileType.PHOTO:
                location = raw.types.InputPhotoFileLocation(
                    id=file_id.media_id,
                    access_hash=file_id.access_hash,
                    file_reference=file_id.file_reference,
                    thumb_size=file_id.thumbnail_size,
                )
            else:
                location = raw.types.InputDocumentFileLocation(
                    id=file_id.media_id,
                    access_hash=file_id.access_hash,
                    file_reference=file_id.file_reference,
                    thumb_size=file_id.thumbnail_size,
                )

            current = 0
            total = abs(limit) or (1 << 31) - 1
            offset_bytes = abs(offset) * chunk_size

            dc_id = file_id.dc_id

            try:
                session = await get_session(self, dc_id)

                r = await session.invoke(
                    raw.functions.upload.GetFile(
                        location=location,
                        offset=offset_bytes,
                        limit=chunk_size,
                    ),
                    sleep_threshold=30,
                )

                if isinstance(r, raw.types.upload.File):
                    while True:
                        chunk = r.bytes

                        yield chunk

                        current += 1
                        offset_bytes += chunk_size

                        if progress:
                            func = functools.partial(
                                progress,
                                min(offset_bytes, file_size)
                                if file_size != 0
                                else offset_bytes,
                                file_size,
                                *progress_args,
                            )

                            if inspect.iscoroutinefunction(progress):
                                await func()
                            else:
                                loop = getattr(self, "loop", None) or asyncio.get_running_loop()
                                executor = getattr(self, "executor", None)
                                await loop.run_in_executor(executor, func)

                        if len(chunk) < chunk_size or current >= total:
                            break

                        r = await session.invoke(
                            raw.functions.upload.GetFile(
                                location=location,
                                offset=offset_bytes,
                                limit=chunk_size,
                            ),
                            sleep_threshold=30,
                        )

                elif isinstance(r, raw.types.upload.FileCdnRedirect):
                    cdn_session = Session(
                        self,
                        r.dc_id,
                        await Auth(
                            self, r.dc_id, await self.storage.test_mode()
                        ).create(),
                        await self.storage.test_mode(),
                        is_media=True,
                        is_cdn=True,
                    )

                    try:
                        await cdn_session.start()

                        while True:
                            r2 = await cdn_session.invoke(
                                raw.functions.upload.GetCdnFile(
                                    file_token=r.file_token,
                                    offset=offset_bytes,
                                    limit=chunk_size,
                                )
                            )

                            if isinstance(
                                r2, raw.types.upload.CdnFileReuploadNeeded
                            ):
                                try:
                                    await session.invoke(
                                        raw.functions.upload.ReuploadCdnFile(
                                            file_token=r.file_token,
                                            request_token=r2.request_token,
                                        )
                                    )
                                except vol_exc_types:
                                    break
                                else:
                                    continue

                            chunk = r2.bytes

                            # https://core.telegram.org/cdn#decrypting-files
                            decrypted_chunk = aes.ctr256_decrypt(
                                chunk,
                                r.encryption_key,
                                bytearray(
                                    r.encryption_iv[:-4]
                                    + (offset_bytes // 16).to_bytes(4, "big")
                                ),
                            )

                            hashes = await session.invoke(
                                raw.functions.upload.GetCdnFileHashes(
                                    file_token=r.file_token,
                                    offset=offset_bytes,
                                )
                            )

                            # https://core.telegram.org/cdn#verifying-files
                            # GetCdnFileHashes may return hashes for up to 1 MiB
                            # (128 KiB per FileHash) starting at offset_bytes.
                            # Verify every 128 KiB block covering decrypted_chunk
                            # and stop once past len(decrypted_chunk).
                            decrypted_len = len(decrypted_chunk)
                            verified_end = 0
                            for i, h in enumerate(hashes):
                                h_offset = getattr(h, "offset", None)
                                rel_start = (
                                    (h_offset - offset_bytes)
                                    if h_offset is not None
                                    else (h.limit * i)
                                )
                                if rel_start < 0:
                                    continue
                                if rel_start >= decrypted_len:
                                    break
                                cdn_chunk = decrypted_chunk[
                                    rel_start : rel_start + h.limit
                                ]
                                matched = h.hash == sha256(cdn_chunk).digest()
                                if hasattr(CDNFileHashMismatch, "check"):
                                    CDNFileHashMismatch.check(
                                        matched,
                                        "h.hash == sha256(cdn_chunk).digest()",
                                    )
                                elif not matched:
                                    raise CDNFileHashMismatch(
                                        "h.hash == sha256(cdn_chunk).digest()"
                                    )
                                verified_end = max(
                                    verified_end, rel_start + len(cdn_chunk)
                                )

                            if decrypted_len > 0 and verified_end < decrypted_len:
                                if hasattr(CDNFileHashMismatch, "check"):
                                    CDNFileHashMismatch.check(
                                        False,
                                        "CDN hashes did not cover full decrypted chunk",
                                    )
                                else:
                                    raise CDNFileHashMismatch(
                                        "CDN hashes did not cover full decrypted chunk"
                                    )

                            yield decrypted_chunk

                            current += 1
                            offset_bytes += chunk_size

                            if progress:
                                func = functools.partial(
                                    progress,
                                    min(offset_bytes, file_size)
                                    if file_size != 0
                                    else offset_bytes,
                                    file_size,
                                    *progress_args,
                                )

                                if inspect.iscoroutinefunction(progress):
                                    await func()
                                else:
                                    loop = (
                                        getattr(self, "loop", None)
                                        or asyncio.get_running_loop()
                                    )
                                    executor = getattr(self, "executor", None)
                                    await loop.run_in_executor(executor, func)

                            if len(chunk) < chunk_size or current >= total:
                                break
                    except Exception as e:
                        raise e
                    finally:
                        await cdn_session.stop()
            except pyrogram.StopTransmission:
                raise
            except flood_exc_types:
                raise
            except Exception as e:
                pyro_log.exception(e)

    get_file_small_chunks._tgdown_chunk_patch = True
    get_file_small_chunks._tgdown_chunk_size = chunk_size
    get_file_small_chunks._tgdown_orig_get_file = orig_get_file
    _Client.get_file = get_file_small_chunks
    logger.info(
        f"Patched Client.get_file: chunk_size={chunk_size // 1024} KiB "
        f"(was {DEFAULT_PYROGRAM_CHUNK_SIZE // 1024} KiB)"
    )


def apply_pyrogram_patches(
    tcp_timeout: int = 900,
    chunk_size: int = DOWNLOAD_CHUNK_SIZE,
):
    """Apply all Pyrogram monkey-patches (idempotent, call once before Client init)."""
    _patch_tcp_timeout(tcp_timeout=tcp_timeout)
    _patch_message_parse()
    _patch_handle_download()
    _patch_get_file(chunk_size=chunk_size)
