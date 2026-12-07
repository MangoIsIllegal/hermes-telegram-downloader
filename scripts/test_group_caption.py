# -*- coding: utf-8 -*-
"""Tests for module.group_caption.ensure_group_caption (forward/download naming fallback)."""

from __future__ import annotations

import asyncio
import sys
import types
import unittest
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from module import group_caption as gc


class _FakeApp:
    def __init__(self, cache=None):
        self.raw = dict(cache or {})
        self.legacy = {}

    def get_raw_caption_name(self, chat_id, mgid):
        return self.raw.get((str(chat_id), str(mgid)), "")

    def set_raw_caption_name(self, chat_id, mgid, cap):
        self.raw[(str(chat_id), str(mgid))] = cap

    def get_caption_name(self, chat_id, mgid):
        return self.legacy.get((str(chat_id), str(mgid)), "")

    def set_caption_name(self, chat_id, mgid, cap):
        self.legacy[(str(chat_id), str(mgid))] = cap


class _FakeClient:
    def __init__(self, captions, raise_exc=None):
        self.captions = captions
        self.calls = 0
        self.raise_exc = raise_exc

    async def get_media_group(self, chat_id, msg_id):
        self.calls += 1
        if self.raise_exc:
            raise self.raise_exc
        return [
            types.SimpleNamespace(caption=c, media_group_id="g1", id=msg_id + i)
            for i, c in enumerate(self.captions)
        ]


class TestGroupCaption(unittest.TestCase):
    def setUp(self):
        gc._attempted.clear()

    def test_cache_hit_no_rpc(self):
        app = _FakeApp({("-1001", "g1"): "#《已缓存》 EP1"})
        client = _FakeClient(["不应该被调用"])
        cap = asyncio.run(gc.ensure_group_caption(client, -1001, "g1", 900, app))
        self.assertEqual(cap, "#《已缓存》 EP1")
        self.assertEqual(client.calls, 0)

    def test_fetch_and_cache(self):
        app = _FakeApp()
        client = _FakeClient(["", "#《新剧》 EP3", "别的"])
        cap = asyncio.run(gc.ensure_group_caption(client, -1001, "g1", 900, app))
        self.assertEqual(cap, "#《新剧》 EP3")
        self.assertEqual(client.calls, 1)
        self.assertEqual(app.get_raw_caption_name(-1001, "g1"), "#《新剧》 EP3")
        # second call served from cache, no extra RPC
        cap2 = asyncio.run(gc.ensure_group_caption(client, -1001, "g1", 900, app))
        self.assertEqual(cap2, "#《新剧》 EP3")
        self.assertEqual(client.calls, 1)

    def test_empty_group_attempted_once(self):
        app = _FakeApp()
        client = _FakeClient(["", ""])
        self.assertEqual(asyncio.run(gc.ensure_group_caption(client, -1, "g2", 5, app)), "")
        self.assertEqual(client.calls, 1)
        # attempted-throttle: same group within TTL -> no second RPC
        self.assertEqual(asyncio.run(gc.ensure_group_caption(client, -1, "g2", 5, app)), "")
        self.assertEqual(client.calls, 1)

    def test_rpc_exception_is_swallowed(self):
        app = _FakeApp()
        client = _FakeClient([], raise_exc=RuntimeError("boom"))
        self.assertEqual(asyncio.run(gc.ensure_group_caption(client, -1, "g3", 5, app)), "")

    def test_missing_inputs_return_empty(self):
        app = _FakeApp()
        client = _FakeClient(["x"])
        self.assertEqual(asyncio.run(gc.ensure_group_caption(None, -1, "g4", 5, app)), "")
        self.assertEqual(asyncio.run(gc.ensure_group_caption(client, -1, None, 5, app)), "")
        self.assertEqual(client.calls, 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
