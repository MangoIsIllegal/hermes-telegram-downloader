# -*- coding: utf-8 -*-
"""Media-group caption fallback for naming (direct download + forward).

Forwarding or link-downloading a single video out of a Telegram album often
loses the album context: the caption usually lives on a sibling photo while the
video itself carries a date/random filename and no caption.

This helper:
1. Actively fetches the source album (``get_media_group``) via User Client and
   caches the caption into ``app`` (with normalized key handling).
2. Provides ``resolve_bad_name_with_group_caption`` with strict bidirectional
   ``is_bad_name`` guards (never degrades a good name, never replaces with a
   bad/empty name).
3. Provides one-shot idempotent ``fix_task_bad_name_once`` for non-blocking
   background/post-enqueue correction (no periodic loops).

Pure-stdlib aside from the injected Pyrogram client; safe to import on the NAS
host as well.
"""

from __future__ import annotations

import asyncio
import os
import re
import time
from typing import Any, Awaitable, Callable, Dict, Optional, Tuple

from module.naming import derive_display_name, is_bad_name, resolve_chat_config

# Bounded bookkeeping so repeated lookups of a genuinely empty album never hammer TG.
_ATTEMPT_TTL_SEC = 600.0          # reconsider an empty group after 10 min
_ATTEMPT_MAX = 4096
_attempted: Dict[Tuple[str, str], float] = {}

_EXT_RE = re.compile(r"^\.[A-Za-z0-9]{1,8}$")


def _norm(v: Any) -> str:
    return "" if v is None else str(v).strip()


def _prune(now: Optional[float] = None) -> None:
    ts = time.time() if now is None else now
    if len(_attempted) <= _ATTEMPT_MAX:
        return
    for key, t in list(_attempted.items()):
        if ts - t >= _ATTEMPT_TTL_SEC:
            _attempted.pop(key, None)
    while len(_attempted) > _ATTEMPT_MAX:
        _attempted.pop(next(iter(_attempted)), None)


def _is_client_usable(client: Any) -> bool:
    """Return True if a client looks usable (connected or mock without is_connected attr)."""
    if client is None:
        return False
    conn = getattr(client, "is_connected", None)
    if conn is False:
        return False
    return callable(getattr(client, "get_media_group", None)) or callable(
        getattr(client, "get_messages", None)
    )


def _is_bot_client(client: Any) -> bool:
    """Heuristic to detect Pyrogram Bot clients (which often lack channel album access)."""
    if client is None:
        return False
    if getattr(client, "is_bot", False) is True:
        return True
    if bool(getattr(client, "bot_token", None)):
        return True
    return False


def pick_group_caption_client(
    primary_client: Any = None,
    *,
    fallback_client: Any = None,
) -> Any:
    """Pick the best client for ``get_media_group`` (preferring User Client over Bot Client).

    - If ``primary_client`` is a Bot Client and ``fallback_client`` (User Client)
      is usable, prefer ``fallback_client``.
    - If ``primary_client`` is None or disconnected, fall back to ``fallback_client``.
    - Returns None safely when neither is usable.
    """
    if primary_client is not None and _is_client_usable(primary_client):
        if _is_bot_client(primary_client) and _is_client_usable(fallback_client):
            return fallback_client
        return primary_client
    if fallback_client is not None and _is_client_usable(fallback_client):
        return fallback_client
    return None


def _read_cached_caption(app: Any, chat_id: Any, media_group_id: Any) -> str:
    if app is None or not media_group_id:
        return ""
    mgid_str = _norm(media_group_id)
    cap = ""
    try:
        getter = getattr(app, "get_raw_caption_name", None)
        if callable(getter):
            cap = (getter(chat_id, media_group_id) or "").strip()
            if not cap and mgid_str and mgid_str != media_group_id:
                cap = (getter(chat_id, mgid_str) or "").strip()
        if not cap:
            getter2 = getattr(app, "get_caption_name", None)
            if callable(getter2):
                cap = (getter2(chat_id, media_group_id) or "").strip()
                if not cap and mgid_str and mgid_str != media_group_id:
                    cap = (getter2(chat_id, mgid_str) or "").strip()
    except Exception:
        cap = ""
    return cap


def _write_cached_caption(app: Any, chat_id: Any, media_group_id: Any, cap: str) -> None:
    if app is None or not media_group_id or not cap:
        return
    mgid_str = _norm(media_group_id)
    try:
        setter = getattr(app, "set_raw_caption_name", None)
        if callable(setter):
            setter(chat_id, mgid_str, cap)
            if media_group_id != mgid_str:
                setter(chat_id, media_group_id, cap)
        setter2 = getattr(app, "set_caption_name", None)
        if callable(setter2):
            setter2(chat_id, mgid_str, cap)
            if media_group_id != mgid_str:
                setter2(chat_id, media_group_id, cap)
    except Exception:
        pass


async def ensure_group_caption(
    client: Any,
    chat_id: Any,
    media_group_id: Any,
    message_id: Any,
    app: Any,
    *,
    timeout: float = 15.0,
) -> str:
    """Ensure ``app`` caches the caption for ``(chat_id, media_group_id)``.

    Returns the caption (may be "").  Never raises.  Network work is a single
    ``get_media_group`` call, de-duplicated per genuinely-empty group for 10 min.
    Transient exceptions/timeouts do NOT poison the 10-min dedupe cache so a
    subsequent User Client retry or background fix can succeed.
    """
    mgid = _norm(media_group_id)
    cid = _norm(chat_id)
    if not client or not app or not mgid or not cid:
        return ""
    if getattr(client, "is_connected", None) is False:
        return ""

    # Cache hit?
    cap = _read_cached_caption(app, chat_id, media_group_id)
    if cap:
        return cap

    key = (cid, mgid)
    now = time.time()
    last = _attempted.get(key)
    if last is not None and now - last < _ATTEMPT_TTL_SEC:
        return ""

    try:
        msg_id_int = int(message_id)
        chat_id_int = int(cid)
    except (TypeError, ValueError):
        return ""

    async def _fetch() -> str:
        msgs = await client.get_media_group(chat_id_int, msg_id_int)
        for m in msgs or []:
            c = (getattr(m, "caption", None) or "").strip()
            if c:
                return c
        return ""

    try:
        cap = await asyncio.wait_for(_fetch(), timeout=timeout)
    except Exception:
        # Do NOT record transient RPC/timeout/permission errors in _attempted
        # so a later User Client retry or background fix is not blocked for 10m.
        return ""

    if cap:
        _attempted.pop(key, None)
        _write_cached_caption(app, chat_id, media_group_id, cap)
        return cap

    # Confirmed empty album (no caption on any sibling) -> dedupe for 10 min
    _attempted[key] = now
    _prune(now)
    return ""


def _split_name_and_ext(name: str) -> Tuple[str, str]:
    base = os.path.basename(str(name or "").strip())
    if not base:
        return "", ""
    stem, ext = os.path.splitext(base)
    if ext and _EXT_RE.match(ext):
        return stem, ext
    return base, ""


async def resolve_bad_name_with_group_caption(
    message: Any,
    *,
    app: Any,
    client: Any = None,
    chat_id: Any = None,
    chat_title: str = "",
    current_name: str = "",
    media_type: str = "",
    timeout: float = 4.0,
    source_chat_id: Any = None,
    source_message_id: Any = None,
) -> str:
    """Derive a guarded replacement filename for a bad-named media item.

    Safety & idempotency guarantees:
    - Photos are never renamed (returns "").
    - Respects ``naming.enabled`` and ``per_chat`` overrides.
    - Pre-guard: if ``current_name`` is non-empty and NOT ``is_bad_name``,
      returns "" immediately (never touches a good filename).
    - Post-guard: if derived name is empty or still ``is_bad_name``, returns ""
      (never degrades a filename).
    - Never raises; ``client=None`` safely falls back to cache-only lookup.
    """
    if media_type == "photo":
        return ""
    if message is None and not (source_chat_id and source_message_id):
        return ""
    if message is not None and not media_type and getattr(message, "photo", None) is not None:
        if not any(
            getattr(message, attr, None) is not None
            for attr in ("video", "document", "audio", "animation")
        ):
            return ""

    naming_cfg = getattr(app, "naming", None) if app is not None else None
    eff_cid = chat_id if chat_id not in (None, "") else source_chat_id
    if eff_cid in (None, "") and message is not None:
        eff_cid = getattr(getattr(message, "chat", None), "id", None)
    eff_title = str(chat_title or "").strip()
    if not eff_title and message is not None:
        msg_chat = getattr(message, "chat", None)
        eff_title = str(
            getattr(msg_chat, "title", None)
            or getattr(msg_chat, "first_name", None)
            or ""
        ).strip()

    eff_cfg = resolve_chat_config(naming_cfg, chat_id=eff_cid, chat_title=eff_title)
    if not eff_cfg.enabled:
        return ""

    # Determine original name & extension
    raw_name = str(current_name or "").strip()
    if not raw_name and message is not None:
        for attr in ("video", "document", "audio", "animation"):
            obj = getattr(message, attr, None)
            if obj is not None:
                raw_name = str(getattr(obj, "file_name", None) or "").strip()
                break

    orig_base = os.path.basename(raw_name) if raw_name else ""
    orig_stem, orig_ext = _split_name_and_ext(orig_base)

    # Pre-guard: never touch an already-good filename
    if orig_base and not is_bad_name(orig_base, eff_cfg):
        return ""

    raw_caption = (getattr(message, "caption", None) or "").strip() if message is not None else ""
    mgid = getattr(message, "media_group_id", None) if message is not None else None
    msg_id = getattr(message, "id", None) if message is not None else None
    fetch_cid = eff_cid
    fetch_mid = msg_id
    if not fetch_cid and source_chat_id:
        fetch_cid = source_chat_id
    if not fetch_mid and source_message_id:
        fetch_mid = source_message_id

    group_cap = ""
    if not raw_caption and mgid:
        group_cap = _read_cached_caption(app, fetch_cid, mgid)
        if not group_cap and client is not None and fetch_cid and fetch_mid:
            try:
                group_cap = await ensure_group_caption(
                    client,
                    fetch_cid,
                    mgid,
                    fetch_mid,
                    app,
                    timeout=timeout,
                )
            except Exception:
                group_cap = ""

    if not raw_caption and not group_cap:
        return ""

    try:
        derived = derive_display_name(
            orig_stem or None,
            raw_caption or None,
            group_cap or None,
            eff_cfg,
        )
    except Exception:
        return ""

    derived = (derived or "").strip()
    # Post-guard: never accept empty or still-bad derived name
    if not derived or is_bad_name(derived, eff_cfg):
        return ""

    if orig_ext and not derived.lower().endswith(orig_ext.lower()):
        final_name = f"{derived}{orig_ext}"
    else:
        final_name = derived

    if orig_base and final_name == orig_base:
        return ""
    return final_name


async def fix_task_bad_name_once(
    *,
    app: Any,
    client: Any,
    chat_id: Any,
    message_id: Any,
    current_name: str,
    chat_title: str = "",
    message: Any = None,
    node: Any = None,
    storage: Any = None,
    task_id: Any = None,
    media_type: str = "",
    completed_file_path: str = "",
    on_updated: Optional[Callable[[str], Awaitable[None]]] = None,
    on_renamed: Optional[Callable[[str, str], Awaitable[None]]] = None,
    timeout: float = 12.0,
) -> Optional[str]:
    """One-shot idempotent asynchronous bad-name fixer (never periodic, never raises).

    Used when direct-download enqueue could not immediately obtain the album
    caption (e.g. short-timeout miss, transient disconnect, delayed source
    fetch).  If the task is already good-named, returns None immediately.
    If a file was already finalized on disk under a bad name, safely renames it
    in place when the target path does not already exist.
    """
    try:
        naming_cfg = getattr(app, "naming", None) if app is not None else None
        eff_cfg = resolve_chat_config(naming_cfg, chat_id=chat_id, chat_title=chat_title)
        if not eff_cfg.enabled:
            return None

        # Idempotent pre-check against both passed name and live node name
        live_name = (
            str(getattr(node, "current_file_name", "") or "").strip()
            if node is not None
            else ""
        )
        check_name = os.path.basename(live_name) if live_name else os.path.basename(str(current_name or "").strip())
        if check_name and not is_bad_name(check_name, eff_cfg):
            return None

        if client is None or not _is_client_usable(client):
            return None

        eff_msg = message
        # If message is missing or lacks media_group_id/caption, fetch once from source
        if (
            (eff_msg is None or (not getattr(eff_msg, "caption", None) and not getattr(eff_msg, "media_group_id", None)))
            and chat_id
            and message_id
            and callable(getattr(client, "get_messages", None))
        ):
            try:
                fetched = await asyncio.wait_for(
                    client.get_messages(int(str(chat_id).strip()), int(message_id)),
                    timeout=min(timeout, 10.0),
                )
                if fetched is not None and not getattr(fetched, "empty", False):
                    eff_msg = fetched
            except Exception:
                pass

        if eff_msg is None:
            return None

        new_name = await resolve_bad_name_with_group_caption(
            eff_msg,
            app=app,
            client=client,
            chat_id=chat_id,
            chat_title=chat_title,
            current_name=check_name,
            media_type=media_type,
            timeout=timeout,
            source_chat_id=chat_id,
            source_message_id=message_id,
        )
        if not new_name:
            return None

        # Final post-guard before mutating state
        if is_bad_name(new_name, eff_cfg):
            return None

        # Re-check live node name to avoid racing with another completed update
        if node is not None:
            latest = str(getattr(node, "current_file_name", "") or "").strip()
            latest_base = os.path.basename(latest) if latest else ""
            if latest_base and not is_bad_name(latest_base, eff_cfg):
                return None
            if latest and (os.sep in latest or "/" in latest):
                node.current_file_name = os.path.join(os.path.dirname(latest), new_name)
            else:
                node.current_file_name = new_name

        # Persist updated display filename into active storage record
        if storage is not None and task_id is not None:
            upd = getattr(storage, "update_extra_data", None)
            if callable(upd):
                try:
                    await asyncio.to_thread(
                        upd,
                        task_id,
                        {"filename": new_name, "needs_name_fix": False},
                    )
                except Exception:
                    pass

        # Optional safe on-disk rename if the file was already written under a bad name
        if completed_file_path and os.path.isfile(completed_file_path):
            old_base = os.path.basename(completed_file_path)
            if old_base and is_bad_name(old_base, eff_cfg):
                new_path = os.path.join(os.path.dirname(completed_file_path), new_name)
                if new_path != completed_file_path and not os.path.exists(new_path):
                    try:
                        os.replace(completed_file_path, new_path)
                        if on_renamed is not None:
                            try:
                                await on_renamed(completed_file_path, new_path)
                            except Exception:
                                pass
                    except OSError:
                        pass

        if on_updated is not None:
            try:
                await on_updated(new_name)
            except Exception:
                pass

        return new_name
    except Exception:
        return None
