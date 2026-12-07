# -*- coding: utf-8 -*-
"""Media-group caption fallback for naming.

Forwarding a single video out of a Telegram album loses the album context: the
caption usually lives on a sibling photo and the forwarded copy carries neither
the caption nor a usable media_group.  This helper actively fetches the source
album (``get_media_group``) once and caches the caption into the app's raw
caption cache so both the forward Ack card and the later download path can name
the file from it.

Pure-stdlib aside from the injected Pyrogram client; safe to import on the NAS
host as well.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any, Dict, Optional, Tuple

# Bounded bookkeeping so repeated forwards of the same album never hammer TG.
_ATTEMPT_TTL_SEC = 600.0          # reconsider a failed/empty group after 10 min
_ATTEMPT_MAX = 4096
_attempted: Dict[Tuple[str, str], float] = {}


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
    ``get_media_group`` call, de-duplicated per group for 10 minutes.
    """
    mgid = _norm(media_group_id)
    cid = _norm(chat_id)
    if not client or not app or not mgid or not cid:
        return ""
    # Cache hit?
    cap = ""
    try:
        getter = getattr(app, "get_raw_caption_name", None)
        if callable(getter):
            cap = (getter(chat_id, mgid) or "").strip()
        if not cap:
            getter2 = getattr(app, "get_caption_name", None)
            if callable(getter2):
                cap = (getter2(chat_id, mgid) or "").strip()
    except Exception:
        cap = ""
    if cap:
        return cap

    key = (cid, mgid)
    now = time.time()
    last = _attempted.get(key)
    if last is not None and now - last < _ATTEMPT_TTL_SEC:
        return ""
    _attempted[key] = now
    _prune(now)

    try:
        msg_id_int = int(message_id)
    except (TypeError, ValueError):
        return ""

    async def _fetch() -> str:
        msgs = await client.get_media_group(int(cid), msg_id_int)
        for m in msgs or []:
            c = (getattr(m, "caption", None) or "").strip()
            if c:
                return c
        return ""

    try:
        cap = await asyncio.wait_for(_fetch(), timeout=timeout)
    except Exception:
        return ""
    if cap:
        try:
            setter = getattr(app, "set_raw_caption_name", None)
            if callable(setter):
                setter(chat_id, mgid, cap)
            setter2 = getattr(app, "set_caption_name", None)
            if callable(setter2):
                setter2(chat_id, mgid, cap)
        except Exception:
            pass
    return cap
