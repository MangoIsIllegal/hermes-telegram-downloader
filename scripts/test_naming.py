#!/usr/bin/env python3
"""Unit tests for module/naming.py and scripts/rename_bad_names.py.

Pure stdlib unittest suite — does not require pyrogram or any third-party package.
Fake messages use types.SimpleNamespace to verify getattr-safe access in naming.py.
"""

from __future__ import annotations

import json
import os
import sys
import tempfile
import types
import unittest
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from module import naming  # noqa: E402
from scripts import rename_bad_names  # noqa: E402


class TestIsBadName(unittest.TestCase):
    """Verify all 8 built-in bad-name classes, custom regexes, and 4 good-name classes."""

    def test_eight_bad_name_classes(self):
        bad_cases = [
            # 1. Pure date
            "11月25日(5).mp4",
            "3月4日.mp4",
            "12月1日 (12)",
            "12月5日 (1)(9).mp4",
            "12月5日 (1) (9).mp4",
            "12月5日（1）（9）.mp4",
            # 2. Pure digits
            "1.mp4",
            "003.mp4",
            "123456.MP4",
            # 3. Camera capture names
            "IMG_6271.MP4",
            "VID_20260724_100023_536.mp4",
            "VIDEO_0012.mp4",
            "PXL_20260101_010203.mp4",
            "DSC09876.MP4",
            # 4. UUID
            "1a9f973a-6e5d-46f3-baf9-a53788a35732.mp4",
            "1A9F973A-6E5D-46F3-BAF9-A53788A35732 (2).mp4",
            # 5. Platform export vdownload_
            "vdownload_hembed_com_409445_1080p_mp4_secure=abc123.mp4",
            "VDOWNLOAD_test_720p.mp4",
            # 6. Numeric id + resolution
            "409455-2160p.mp4",
            "12345-720P.mp4",
            # 7. TG@ channel export pattern
            "TG@guoman18 (32).mp4",
            "VAM国漫精品收藏 TG@guoman18 (32).mp4",
            # 8. Long alphanumeric hash without spaces (>=20 chars)
            "a1b2c3d4e5f6g7h8i9j0k1l2.mp4",
            "ABCDEF1234567890XYZ99",
        ]
        for sample in bad_cases:
            with self.subTest(sample=sample):
                self.assertTrue(
                    naming.is_bad_name(sample),
                    f"Expected bad name: {sample!r}",
                )

    def test_four_good_name_classes_untouched(self):
        good_cases = [
            "推特墨西哥高颜值博主_xxx.mp4",
            "Fyronyx 卡在柜子的妈妈 .mp4",
            "【HD】xxx.mp4",
            "AI短剧_新金瓶梅_第1_2集_xxx.mp4",
        ]
        for sample in good_cases:
            with self.subTest(sample=sample):
                self.assertFalse(
                    naming.is_bad_name(sample),
                    f"Expected good name (must NOT match bad pattern): {sample!r}",
                )

    def test_custom_bad_name_patterns_in_cfg(self):
        cfg = naming.NamingConfig(bad_name_patterns=[r"^#"])
        self.assertFalse(naming.is_bad_name("#青襞 Lovey-DOVEY.mp4"))
        self.assertTrue(naming.is_bad_name("#青襞 Lovey-DOVEY.mp4", cfg))


class TestDeriveTitle(unittest.TestCase):
    """Verify caption extraction rules (a)-(e) across real-world channel styles."""

    def test_xigua_book_title_and_ep_from_group_caption(self):
        # Video has empty caption; sibling photo caption passed via fallback_caption
        msg = types.SimpleNamespace(caption=None)
        group_cap = "😀 精彩更新 #《任意门》 EP7\n更多精彩见频道"
        title = naming.derive_title(msg, group_cap)
        self.assertEqual(title, "《任意门》 EP7")

        # Range EP format
        msg2 = types.SimpleNamespace(caption="😀… #《任意门》 EP7-EP8")
        self.assertEqual(naming.derive_title(msg2, None), "《任意门》 EP7-EP8")

    def test_xigua_multi_suffix_date_name_with_book_title_caption(self):
        self.assertTrue(naming.is_bad_name("12月5日 (1)(9).mp4"))
        derived = naming.derive_display_name("12月5日 (1)(9)", "《为母则淫》 EP11")
        self.assertEqual(derived, "《为母则淫》 EP11")

    def test_acg_work_name_pattern(self):
        msg = types.SimpleNamespace(
            caption="🎨 作品名称：Flower of Love（蒂法 / 伊芙 双版本）| Patreon 精品收录"
        )
        title = naming.derive_title(msg, None)
        self.assertEqual(title, "Flower of Love（蒂法 / 伊芙 双版本）")
        cleaned = naming.sanitize(title)
        self.assertEqual(cleaned, "Flower of Love（蒂法 伊芙 双版本）")

    def test_western_title_and_actress_multiline(self):
        msg = types.SimpleNamespace(
            caption="标题：欧美年轻情侣的第一次开房体验\n女优：Melody Marks"
        )
        title = naming.derive_title(msg, None)
        self.assertEqual(title, "欧美年轻情侣的第一次开房体验")

    def test_vam_first_line_tags_filter_blacklist(self):
        msg = types.SimpleNamespace(
            caption="#淫乱母女 #中配剧情 #3D动漫 #vam\n阿漫评语：作者 #香蕉香油 出品"
        )
        title = naming.derive_title(msg, None)
        self.assertEqual(title, "淫乱母女")

        # Short-drama tag blacklist
        msg2 = types.SimpleNamespace(
            caption="#新金瓶梅 #ai成人短剧 #ai短剧 #黄豆短剧"
        )
        self.assertEqual(naming.derive_title(msg2, None), "新金瓶梅")

    def test_91_style_code_and_episode_tags(self):
        msg = types.SimpleNamespace(caption="#JDMY05 #第七集")
        title = naming.derive_title(msg, None)
        self.assertEqual(title, "JDMY05 第七集")

        msg2 = types.SimpleNamespace(caption="#JDMY007 #密友 #第七集 #精东影业")
        title2 = naming.derive_title(msg2, None)
        self.assertEqual(title2, "JDMY007 密友 第七集")

    def test_pure_ad_caption_returns_empty(self):
        ad_captions = [
            "🔥 关注频道 @demo_channel 点击进入 https://t.me/demo （登录官网尽享超清）",
            "关键词： （登录官网尽享超清） https://example.com @helper_bot",
            "#VAM #3D动漫 #中配剧情 #店长推荐",
            "👉 更多精彩视频请登录官网观看 https://example.org/vip",
            "🎉🎉🎉 @my_channel",
        ]
        for cap in ad_captions:
            with self.subTest(cap=cap):
                msg = types.SimpleNamespace(caption=cap)
                self.assertEqual(naming.derive_title(msg, None), "")

    def test_long_caption_with_url_truncates_cleanly(self):
        long_cap = (
            "🎬 Midnight Walk Across Ancient Kyoto Temples and Bamboo Forests in Autumn "
            "https://example.com/very/long/tracking/url/with/many/segments/1234567890 "
            "featuring serene lantern reflections along the riverfront and quiet stone alleys "
            "captured in crisp cinema quality for archival viewing across all seasons "
            "（登录官网尽享超清） @demo_bot"
        )
        self.assertGreater(len(long_cap), 200)
        cfg = naming.NamingConfig(enabled=True, max_len=60)
        derived = naming.derive_display_name("11月25日(5)", long_cap, None, cfg)
        self.assertLessEqual(len(derived), 60)
        self.assertTrue(derived.startswith("Midnight Walk Across Ancient Kyoto"))
        self.assertNotIn("http", derived.lower())
        self.assertNotIn("@demo_bot", derived)


class TestSanitizeAndPerChat(unittest.TestCase):
    """Verify sanitize edge cases and per_chat overrides."""

    def test_sanitize_illegal_chars_and_suffixes(self):
        raw = '  ...#Bad/Name\\With:Illegal*Chars?"<>|Here.mp4.MP4...  '
        self.assertEqual(naming.sanitize(raw), "Bad Name With Illegal Chars Here")

    def test_sanitize_truncation_avoids_splitting_english_words(self):
        text = "Beautiful Sunset Over Extraordinary Mountains"
        # Cut at 25 would land inside "Extraordinary" ("Beautiful Sunset Over Ext")
        res = naming.sanitize(text, max_len=25)
        self.assertLessEqual(len(res), 25)
        self.assertEqual(res, "Beautiful Sunset Over")

        # Chinese punctuation boundary preference
        cn = "这是一段非常详细的作品标题，包含了很多补充信息以及后续说明文字"
        res_cn = naming.sanitize(cn, max_len=16)
        self.assertLessEqual(len(res_cn), 16)
        self.assertEqual(res_cn, "这是一段非常详细的作品标题")

    def test_sanitize_empty_result(self):
        self.assertEqual(naming.sanitize(""), "")
        self.assertEqual(naming.sanitize("   ...///:::***\n\t  "), "")
        self.assertEqual(naming.sanitize(".mp4"), "")

    def test_per_chat_disabled_returns_original_name(self):
        cfg = naming.NamingConfig.from_dict(
            {
                "enabled": True,
                "max_len": 80,
                "per_chat": [
                    {"match": "-1001234567890", "enabled": False},
                    {"match": "保留原名", "enabled": False},
                ],
            }
        )
        cap = "标题：不应该被改名的作品"
        # Matched by chat_id string -> original returned
        self.assertEqual(
            naming.derive_display_name(
                "11月25日(5)", cap, None, cfg, chat_id="-1001234567890"
            ),
            "11月25日(5)",
        )
        # Matched by chat_title substring -> original returned
        self.assertEqual(
            naming.derive_display_name(
                "IMG_6271", cap, None, cfg, chat_id="-100999", chat_title="我的保留原名频道"
            ),
            "IMG_6271",
        )
        # Unmatched chat -> normal rename applies
        self.assertEqual(
            naming.derive_display_name(
                "11月25日(5)", cap, None, cfg, chat_id="-100999", chat_title="普通频道"
            ),
            "不应该被改名的作品",
        )


class TestRenameBadNamesPlanMatches(unittest.TestCase):
    """Verify core matching logic in scripts/rename_bad_names.py (`plan_matches` & `execute_plan`)."""

    def test_duplicate_fname_filtered_by_size(self):
        entry = rename_bad_names.FileEntry(
            name="11月25日(5).mp4",
            path="/tmp/chan/11月25日(5).mp4",
            stem="11月25日(5)",
            ext=".mp4",
            size=204800,
            mtime=1700000500.0,
        )
        msgs = [
            {
                "id": 10,
                "date": "2026-11-25T10:00:00",
                "mgid": None,
                "cap": "标题：错误大小对应的标题",
                "fname": "11月25日(5).mp4",
                "size": 100000,
                "dur": 60,
                "type": "video",
            },
            {
                "id": 11,
                "date": "2026-11-25T10:05:00",
                "mgid": None,
                "cap": "标题：正确大小对应的标题",
                "fname": "11月25日(5).mp4",
                "size": 204800,
                "dur": 120,
                "type": "video",
            },
        ]
        plan = rename_bad_names.plan_matches(
            [entry],
            msgs,
            duration_probe=lambda e: 120.4,
        )
        self.assertEqual(plan["stats"]["planned"], 1)
        self.assertEqual(plan["planned"][0]["msg_id"], 11)
        self.assertEqual(plan["planned"][0]["dst_name"], "正确大小对应的标题.mp4")

    def test_duplicate_fname_and_size_picks_closest_mtime(self):
        entry = rename_bad_names.FileEntry(
            name="IMG_6271.MP4",
            path="/tmp/chan/IMG_6271.MP4",
            stem="IMG_6271",
            ext=".MP4",
            size=512000,
            mtime=1700001000.0,
        )
        msgs = [
            {
                "id": 21,
                "date": 1700000000,  # delta = 1000s
                "mgid": None,
                "cap": "标题：较远时间的消息",
                "fname": "IMG_6271.MP4",
                "size": 512000,
                "dur": 90,
                "type": "video",
            },
            {
                "id": 22,
                "date": 1700000980,  # delta = 20s (closest!)
                "mgid": None,
                "cap": "标题：最近时间的消息",
                "fname": "IMG_6271.MP4",
                "size": 512000,
                "dur": 90,
                "type": "video",
            },
            {
                "id": 23,
                "date": 1700005000,  # delta = 4000s
                "mgid": None,
                "cap": "标题：更晚时间的消息",
                "fname": "IMG_6271.MP4",
                "size": 512000,
                "dur": 90,
                "type": "video",
            },
        ]
        plan = rename_bad_names.plan_matches(
            [entry],
            msgs,
            duration_probe=lambda e: 90.0,
        )
        self.assertEqual(plan["stats"]["planned"], 1)
        self.assertEqual(plan["planned"][0]["msg_id"], 22)
        self.assertEqual(plan["planned"][0]["dst_name"], "最近时间的消息.MP4")

    def test_dur_mismatch_dedup_mgid_and_execute_with_sidecars_idempotent(self):
        with tempfile.TemporaryDirectory() as tmp:
            # Create files:
            # 1) 1.mp4 + sidecars (same media_group as photo caption -> 《任意门》 EP7)
            # 2) 2.mp4 (same derived title -> 《任意门》 EP7 (2))
            # 3) 3.mp4 (duration mismatch > 1.0s -> skipped dur_mismatch)
            # 4) 4.mp4 (target already exists on disk -> skipped dst_exists)
            # 5) 好名已存在.mp4 (existing file on disk, good name)
            # 6) 5 (no extension -> ignored)
            files_to_create = {
                "1.mp4": b"a" * 100,
                "1-poster.jpg": b"poster",
                "1.nfo": b"<movie/>",
                "2.mp4": b"b" * 200,
                "3.mp4": b"c" * 300,
                "4.mp4": b"d" * 400,
                "已存在作品.mp4": b"existing",
                "5": b"noext",
            }
            for fname, content in files_to_create.items():
                (Path(tmp) / fname).write_bytes(content)

            msgs = [
                {
                    "id": 100,
                    "date": 1700000100,
                    "mgid": "mg_1",
                    "cap": "😀 #《任意门》 EP7",
                    "fname": "",
                    "size": 50,
                    "dur": None,
                    "type": "photo",
                },
                {
                    "id": 101,
                    "date": 1700000101,
                    "mgid": "mg_1",
                    "cap": "",
                    "fname": "1.mp4",
                    "size": 100,
                    "dur": 60,
                    "type": "video",
                },
                {
                    "id": 102,
                    "date": 1700000102,
                    "mgid": "mg_1",
                    "cap": "",
                    "fname": "2.mp4",
                    "size": 200,
                    "dur": 60,
                    "type": "video",
                },
                {
                    "id": 103,
                    "date": 1700000103,
                    "mgid": None,
                    "cap": "标题：时长不匹配测试",
                    "fname": "3.mp4",
                    "size": 300,
                    "dur": 60,
                    "type": "video",
                },
                {
                    "id": 104,
                    "date": 1700000104,
                    "mgid": None,
                    "cap": "标题：已存在作品",
                    "fname": "4.mp4",
                    "size": 400,
                    "dur": 60,
                    "type": "video",
                },
            ]

            def fake_probe(entry: rename_bad_names.FileEntry):
                if entry.name == "3.mp4":
                    return 62.5  # diff 2.5s > 1.0s -> dur_mismatch
                return 60.2

            entries, existing = rename_bad_names.scan_directory(tmp)
            plan = rename_bad_names.plan_matches(
                entries,
                msgs,
                chat_id="-1001234567890",
                duration_probe=fake_probe,
                existing_names=existing,
            )
            self.assertEqual(plan["stats"]["planned"], 2)
            self.assertEqual(plan["stats"]["skipped"]["dur_mismatch"], 1)
            self.assertEqual(plan["stats"]["skipped"]["dst_exists"], 1)

            dst_names = sorted(item["dst_name"] for item in plan["planned"])
            self.assertEqual(dst_names, ["《任意门》 EP7 (2).mp4", "《任意门》 EP7.mp4"])

            rollback_tsv = os.path.join(tmp, "rollback.tsv")
            rename_bad_names.execute_plan(plan, rollback_tsv)
            self.assertEqual(plan["stats"]["ok"], 2)
            self.assertEqual(plan["stats"]["fail"], 0)

            # Verify video + sidecars renamed
            self.assertTrue((Path(tmp) / "《任意门》 EP7.mp4").is_file())
            self.assertTrue((Path(tmp) / "《任意门》 EP7-poster.jpg").is_file())
            self.assertTrue((Path(tmp) / "《任意门》 EP7.nfo").is_file())
            self.assertTrue((Path(tmp) / "《任意门》 EP7 (2).mp4").is_file())
            self.assertFalse((Path(tmp) / "1.mp4").exists())
            self.assertFalse((Path(tmp) / "1-poster.jpg").exists())
            self.assertFalse((Path(tmp) / "1.nfo").exists())

            # Verify rollback TSV contains old\tnew entries (2 videos + 2 sidecars = 4 rows)
            rb_lines = Path(rollback_tsv).read_text(encoding="utf-8").strip().splitlines()
            self.assertEqual(len(rb_lines), 4)
            for line in rb_lines:
                self.assertEqual(len(line.split("\t")), 2)

            # Idempotency: re-scanning renamed files yields 0 new candidates for them
            entries2, existing2 = rename_bad_names.scan_directory(tmp)
            plan2 = rename_bad_names.plan_matches(
                entries2,
                msgs,
                chat_id="-1001234567890",
                duration_probe=fake_probe,
                existing_names=existing2,
            )
            self.assertEqual(plan2["stats"]["planned"], 0)
            self.assertFalse(naming.is_bad_name("《任意门》 EP7.mp4"))
            self.assertFalse(naming.is_bad_name("《任意门》 EP7 (2).mp4"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
