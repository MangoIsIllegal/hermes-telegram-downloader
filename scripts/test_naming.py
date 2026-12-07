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


class TestUpgradedBadNameRules(unittest.TestCase):
    """Verify §6.2 R01-R12 positive/negative cases, Base64 guard, Layer 2, and §7.3 tests."""

    def test_trailing_dots_and_numeric_variants(self):
        # §7.3 #1: R02 + Step 0 trailing dots
        bad_cases = [
            "11334..mp4",
            "2136..mp4",
            "106810..mp4",
            "(19).mp4",
            "1 (13).mp4",
            "0317 (1)(1).mp4",
            "1760598020811.mp4",
            "-173587904_456239857.mp4",
            "1_1766126713266.mp4",
            "5_6064405337035774715.mp4",
            "__76827.mp4",
            "[12].mp4",
            "【99】.mp4",
        ]
        for sample in bad_cases:
            with self.subTest(sample=sample):
                self.assertTrue(naming.is_bad_name(sample), f"Expected bad: {sample!r}")

        # Negative cases for R02
        self.assertFalse(naming.is_bad_name("2024年度精选合集.mp4"))
        self.assertFalse(naming.is_bad_name("12345_Midnight_Walk.mp4"))

    def test_camera_rule_end_anchor_no_false_positive(self):
        # §7.3 #2: R03 end anchor releases 3 legacy false positives and catches new exports
        good_cases = [
            "video_2024-03-25_12-32-55云曦.mp4",
            "video_2024-03-25_12-33-千仞雪11.mp4",
            "video_2024-03-25_云曦12-33-33.mp4",
        ]
        for sample in good_cases:
            with self.subTest(good=sample):
                self.assertFalse(naming.is_bad_name(sample), f"Must NOT flag: {sample!r}")

        bad_cases = [
            "document_6296318817807114027.mp4",
            "60090_20703_IMG_8849.MP4",
            "509. 3. VID_20241103_212659_523 (1).mp4",
            "_VID_20241109_002448_297_mp4_mov「1920x1080,15分55秒,957_98MB」.mp4",
            "video_1280x709_6010216632310308749.mp4",
            "mmexport1712345678901.mp4",
            "wx_camera_1712345678901.mp4",
            "screenrecord_20250101_120000.mp4",
        ]
        for sample in bad_cases:
            with self.subTest(bad=sample):
                self.assertTrue(naming.is_bad_name(sample), f"Expected bad: {sample!r}")

    def test_hash_vs_camelcase_english_no_false_positive(self):
        # §7.3 #3 + all 7 legacy Rule 8 false positives released
        good_cases = [
            "47HoteenFuckedAROOMMAEforHERSNAPCHAShortversionLitteReisin.mp4",
            "50OHDAMNStepsisterFuckedStepBroAndgotCrempieShesdispesed.mp4",
            "51Cssmtecnthndeithmytightpussygirgetcrempied.mp4",
            "52BoggerDrnkHisMikinRetitionReisintkesspicythinginhermouth.mp4",
            "RiskyPubicMsturbtionAndStretchMyAssReisinOutdoor.mp4",
            "WILDSexOnNUDEBEACHReisinVction.mp4",
            "BlackedRawHopeHeavmp4.mp4",
            "OnlyPing_1080p.mp4",
            "HunnyBunny_2024.mp4",
            "404HotFound.mp4",
            "JeshByJesh240320mp4.mp4",
            "2023_05_11_I_Wanted_Dream_Girl.mp4",
        ]
        for sample in good_cases:
            with self.subTest(good=sample):
                self.assertFalse(naming.is_bad_name(sample), f"Must NOT flag: {sample!r}")

        bad_cases = [
            "7653c7bb8b50.mp4",
            "0gyme41d9g4i55m5k9fwz_source.mp4",
            "M7_8026_90d3.mp4",
            "M7_22528_9fda.mp4",
            "9CxX1-4B7NQBbKU8.mp4",
            "28 2f382ed8-e597-46d9-9552-a1d5046f2f4a.mp4",
            "8ba001b9-e87b-4cf6-a81b-5b5703d3ecca_0.mp4",
            "5debaaac_fa20-2026-0816.mp4",
            "__295aa.mp4",
            "15_4e189260a1b2c3d4e5f60718293a4b5c.mp4",
            "d6fe0f541c85784fb10acd4151550622_d6fe0f541c85784fb10acd4151550622.mp4",
        ]
        for sample in bad_cases:
            with self.subTest(bad=sample):
                self.assertTrue(naming.is_bad_name(sample), f"Expected bad: {sample!r}")

    def test_base64_random_id_guard_eight_cases(self):
        # §6.2 note: 4 positive + 4 negative exact vectors
        must_hit = [
            "0IYf1WmUcWqUfu",
            "9CxX1-4B7NQBbKU8",
            "LCPShPESCiI92S",
            "fWMQA6rUcqCAARSn",
        ]
        must_miss = [
            "OnlyPing_1080p",
            "HunnyBunny_2024",
            "404HotFound",
            "JeshByJesh240320mp4",
        ]
        for s in must_hit:
            with self.subTest(hit=s):
                self.assertTrue(naming._is_random_base64_id(s))
                self.assertTrue(naming.is_bad_name(f"{s}.mp4"))
        for s in must_miss:
            with self.subTest(miss=s):
                self.assertFalse(naming._is_random_base64_id(s))
                self.assertFalse(naming.is_bad_name(f"{s}.mp4"))

    def test_multiformat_dates_and_timecodes(self):
        # §7.3 #4: R01 / R06 / R09
        bad_cases = [
            "2026.01.09.mp4",
            "1 2022-06-01__1.mp4",
            "25 2022-11-28_None_1.mp4",
            "2023-08-08_at_21-25_id_545330885956743168.mp4",
            "2025-09-21 22-38-58.mp4",
            "20251226-221057_000000.mp4",
            "VaM 2022-09-09 13-51-16.mp4",
            "Day 4.mp4",
            "1月.mp4",
            "1月2.mp4",
            "1月19日_(3).mp4",
            "4月20日2.mp4",
            "2024年11月25日.mp4",
            "2025.04.04 😋😋😋.mp4",
            "(2)-00.00.00.267-00.05.13.167.mp4",
            "1080P_8000K_382189142.mp4",
            "1080P_8000K_342254971_-00.00.03.167-00.16.43.346.mp4",
            "1080p-00.00.03.100-00.05.33.067.mp4",
            "191-1080.mp4",
        ]
        for sample in bad_cases:
            with self.subTest(sample=sample):
                self.assertTrue(naming.is_bad_name(sample), f"Expected bad: {sample!r}")

        # Negative cases for R01 / R06 / R09
        self.assertFalse(naming.is_bad_name("2026-01-09 东京夜景漫步.mp4"))
        self.assertFalse(naming.is_bad_name("11月25日 闺蜜派对.mp4"))
        self.assertFalse(naming.is_bad_name("Sunset_Beach_1080p.mp4"))

    def test_channel_watermark_vs_titled_prefix(self):
        # §7.3 #5: R05 & R07 positive vs negative
        bad_cases = [
            "@newyearst6 [24-01-2020 - 14-02-2025] (79).mp4",
            "gc2048.com-(1).mp4",
            "www.98T.la@ (2).mp4",
            "[TG@MarioBase]2.mp4",
            "TG@vamanimeXhelloVenus 4.mp4",
            "@aa3837-Telegram-@ciyuanbb-@guoqihua.mp4",
            "www.acgwg.com.mp4",
            "tg@msgget123_video_1001799652960_40919.mp4",
            "65328_tg@msgget123_video_1001799652960_65327.mp4",
            "Telegram(@sheshewu).mp4",
            "2024.05.30（@pdd68868）.mp4",
        ]
        for sample in bad_cases:
            with self.subTest(bad=sample):
                self.assertTrue(naming.is_bad_name(sample), f"Expected bad: {sample!r}")

        good_cases = [
            "www.98T.la@一对一钢琴家教的性爱教学4K版4P1V.mp4",
            "TG@ssck999_26_06_08_Husband_Away_on_Business.mp4",
            "#ME1787-www.98T.la@4354322WillPayCash-SummerBrooks-1080.mp4",
            "@kittyxkumschooluniformcosplayvstentacles(4K60帧).mp4",
        ]
        for sample in good_cases:
            with self.subTest(good=sample):
                self.assertFalse(naming.is_bad_name(sample), f"Must NOT flag: {sample!r}")

    def test_cjk_generic_episode_vs_titled_prefix(self):
        # §7.3 #6: R10 positive vs negative
        bad_cases = [
            "第一集.mp4",
            "第三集_2.mp4",
            "第11集.mp4",
            "16期.mp4",
            "205 无名009.mp4",
            "完整版tg.mp4",
            "AI合集5月22日.mp4",
            "第一集完整版11111111111.mp4",
        ]
        for sample in bad_cases:
            with self.subTest(bad=sample):
                self.assertTrue(naming.is_bad_name(sample), f"Expected bad: {sample!r}")

        good_cases = [
            "中文字幕tushy_23_04_09_kelly_collins.mp4",
            "A-39.01.雷电影.mp4",
            "新金瓶梅第一集.mp4",
        ]
        for sample in good_cases:
            with self.subTest(good=sample):
                self.assertFalse(naming.is_bad_name(sample), f"Must NOT flag: {sample!r}")

    def test_short_code_and_placeholder_words(self):
        # §7.3 #7: R11 & R12 positive vs negative
        bad_cases = [
            "（new）_ (3).mp4",
            "mp4_ (63).mp4",
            "V-004.mp4",
            "G1008.mp4",
            "OF (11).mp4",
            "v1 (39).mp4",
            "V.mp4",
            "251012j.mp4",
            "0Z.mp4",
            "TG.mp4",
            "compressP (1).mp4",
            "preview-00-1.mp4",
            "S-C-Full.mp4",
            "x_video (1).mp4",
            "OnlyFans+d1.mp4",
            "🔥🔥🔥.mp4",
        ]
        for sample in bad_cases:
            with self.subTest(bad=sample):
                self.assertTrue(naming.is_bad_name(sample), f"Expected bad: {sample!r}")

        self.assertFalse(naming.is_bad_name("New_York_Night_Tour.mp4"))
        self.assertFalse(naming.is_bad_name("V2_Cyberpunk_Story.mp4"))

    def test_unicode_math_bold_and_multilingual_protection(self):
        # §7.3 #8: NFKC math bold + Cyrillic / Hangul / Japanese Kana protection
        good_cases = [
            "𝗛𝗮𝗽𝗽𝘆_𝗘𝗻𝗱𝗶𝗻𝗴_𝗦𝗹𝗲𝗲𝗽𝗼𝘃𝗲𝗿_𝘄𝗶𝘁𝗵_𝗛𝗶𝗺𝗲_🙈💞.mp4",
            "𝗙𝗿𝗲𝗲_𝗨𝘀𝗲_𝗣𝗿𝗶𝗻𝗰𝗲𝘀𝘀.mp4",
            "2023_08_10_Трахнулась_с_парнем_моей_лучшей_подруги_у_нее_дома.mp4",
            "No_2104_25_09_14_얼굴_완전_공개_미녀_풀_영상‼️.mp4",
            "フェラ.mp4",
            "[251213] 【H컵 미녀와 놀았습니다】②.mp4",
        ]
        for sample in good_cases:
            with self.subTest(sample=sample):
                self.assertFalse(naming.is_bad_name(sample), f"Must protect multilingual: {sample!r}")

    def test_allow_patterns_and_semantic_check_toggle(self):
        # §7.3 #9: allow_patterns whitelist + semantic_check switch
        # Default (semantic_check=True, no allow_patterns): L2 catches short/gibberish/codes
        self.assertTrue(naming.is_bad_name("ME!ME!ME!.mp4"))
        self.assertTrue(naming.is_bad_name("#MJ1626-FC2-880652-C.mp4"))
        self.assertTrue(naming.is_bad_name("wweYUf11IWR.mp4"))
        self.assertTrue(naming.is_bad_name("女14.mp4"))

        # With allow_patterns: whitelisted items pass
        cfg_allow = naming.NamingConfig(
            allow_patterns=[r"^ME!ME!ME!$", r"(?:^|[-_\s])FC2[-_]?\d{3,}"]
        )
        self.assertFalse(naming.is_bad_name("ME!ME!ME!.mp4", cfg_allow))
        self.assertFalse(naming.is_bad_name("#MJ1626-FC2-880652-C.mp4", cfg_allow))
        self.assertTrue(naming.is_bad_name("wweYUf11IWR.mp4", cfg_allow))

        # With semantic_check=False: only Layer 1 runs (L2-only items pass, L1 items still caught)
        cfg_l1_only = naming.NamingConfig(semantic_check=False)
        self.assertFalse(naming.is_bad_name("ME!ME!ME!.mp4", cfg_l1_only))
        self.assertFalse(naming.is_bad_name("女14.mp4", cfg_l1_only))
        self.assertTrue(naming.is_bad_name("11334..mp4", cfg_l1_only))
        self.assertTrue(naming.is_bad_name("0IYf1WmUcWqUfu.mp4", cfg_l1_only))


class TestGapFixesAndHardening(unittest.TestCase):
    """Verify all 8 protection gaps from §5 and §7.3 #10-#14."""

    def test_derive_title_emoji_and_url_in_book_and_tags(self):
        # §7.3 #10 & §5 Gap 1
        self.assertEqual(naming.derive_title("#《🔥🔥🔥》"), "")
        self.assertEqual(naming.derive_display_name("11月25日(5)", "#《🔥🔥🔥》"), "11月25日(5)")
        self.assertEqual(naming.derive_title("#🔥🔥🔥 #3D动漫"), "")
        self.assertEqual(naming.derive_title("#★ #VAM"), "")

        cleaned_book = naming.derive_title("#《🔥测试 https://t.me/ad @bot》 EP1")
        self.assertEqual(cleaned_book, "《测试》 EP1")
        self.assertNotIn("🔥", cleaned_book)
        self.assertNotIn("http", cleaned_book)
        self.assertNotIn("@bot", cleaned_book)

    def test_derive_title_labeled_ad_and_short_guard(self):
        # §7.3 #11 & §5 Gap 2 + Gap 3 idempotency guard
        self.assertEqual(
            naming.derive_display_name("11月25日(5)", "标题：登录官网尽享超清免费观看更多精彩视频"),
            "11月25日(5)",
        )
        self.assertEqual(
            naming.derive_display_name("11月25日(5)", "标题：A"),
            "11月25日(5)",
        )
        self.assertEqual(
            naming.derive_display_name(
                "11月25日(5)",
                "作品名称：星际迷航 登录官网www.abc.com 更多精彩内容",
            ),
            "星际迷航",
        )
        # §5 Gap 3: idempotency guard rejects bad derived names
        self.assertEqual(naming.derive_display_name("11月25日(5)", "2024-11-25"), "11月25日(5)")
        self.assertEqual(naming.derive_display_name("11月25日(5)", "🔥🔥 A - B 🔥🔥"), "11月25日(5)")
        self.assertEqual(naming.derive_display_name("11月25日(5)", "#《11月26日_(3)》"), "11月25日(5)")

    def test_derive_title_multiline_fallback_and_pipe_right(self):
        # §7.3 #12 & §5 Gap 5
        cap_multiline = "#VAM #3D动漫\n云曦与千仞雪的秘密故事"
        self.assertEqual(naming.derive_title(cap_multiline), "云曦与千仞雪的秘密故事")

        cap_pipe = "🔥官方精选 | 真正的好作品标题名称"
        self.assertEqual(naming.derive_title(cap_pipe), "真正的好作品标题名称")

        cap_en_ad = "Join VIP channel now click link below free"
        self.assertEqual(naming.derive_title(cap_en_ad), "")
        self.assertEqual(naming.derive_display_name("11月25日(5)", cap_en_ad), "11月25日(5)")

    def test_sanitize_utf8_byte_limit_and_win_reserved(self):
        # §7.3 #13 & §5 Gap 4 + Gap 6
        long_cn = "《" + "测试超长中文作品标题" * 9 + "》"  # 92 chars, 276 UTF-8 bytes
        res = naming.sanitize(long_cn, max_len=80, max_bytes=180)
        self.assertTrue(res)
        self.assertLessEqual(len(res), 80)
        self.assertLessEqual(len(res.encode("utf-8")), 180)
        self.assertEqual(res.count("《"), res.count("》"))

        # Trailing unclosed parenthesis stripped cleanly after truncation
        long_paren = "这是一个非常完整的中文作品主标题名称用来验证截断后括号配对" + "（" + "附带极长的补充描述说明文字" * 5 + "）"
        res_p = naming.sanitize(long_paren, max_len=80, max_bytes=180)
        self.assertLessEqual(len(res_p.encode("utf-8")), 180)
        self.assertEqual(res_p.count("（"), res_p.count("）"))

        # Windows / SMB reserved device names rejected
        for reserved in ("CON", "con", "NUL", "PRN", "AUX", "COM1", "LPT9", "CON.txt"):
            with self.subTest(reserved=reserved):
                self.assertEqual(naming.sanitize(reserved), "")
        self.assertEqual(naming.derive_display_name("11月25日(5)", "标题：CON"), "11月25日(5)")

        # Pure emoji/symbols rejected by sanitize
        self.assertEqual(naming.sanitize("🔥🔥🔥"), "")
        self.assertEqual(naming.sanitize("《🔥🔥🔥》"), "")
        self.assertEqual(naming.sanitize("★☆●"), "")

    def test_per_chat_exact_regex_and_new_config_fields(self):
        # §5 Gap 8 & NamingConfig.from_dict backward/forward compatibility
        cfg = naming.NamingConfig.from_dict(
            {
                "enabled": True,
                "max_len": 80,
                "max_bytes": 160,
                "semantic_check": True,
                "strip_emoji": True,
                "allow_patterns": [r"^ME!ME!ME!$"],
                "per_chat": [
                    {"match_exact": "欧美", "enabled": False},
                    {"match_regex": r"^3d$", "semantic_check": False},
                ],
            }
        )
        self.assertEqual(cfg.max_bytes, 160)
        self.assertTrue(cfg.semantic_check)
        self.assertTrue(cfg.strip_emoji)
        self.assertEqual(cfg.allow_patterns, [r"^ME!ME!ME!$"])

        # match_exact="欧美" only matches "欧美", NOT "欧美精品资源"
        eff_eu = naming.resolve_chat_config(cfg, chat_title="欧美")
        eff_eu_sub = naming.resolve_chat_config(cfg, chat_title="欧美精品资源")
        self.assertFalse(eff_eu.enabled)
        self.assertTrue(eff_eu_sub.enabled)

        # match_regex="^3d$" overrides semantic_check
        eff_3d = naming.resolve_chat_config(cfg, chat_title="3d")
        self.assertFalse(eff_3d.semantic_check)

    def test_rename_bad_names_mov_and_config_loading(self):
        # §7.3 #14 & §5 Gap 7: .MOV support, YAML config loading, --limit, byte-budget dedup
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            chan_dir = tmp_path / "欧美精品资源"
            chan_dir.mkdir()
            (chan_dir / "IMG_0807.MOV").write_bytes(b"m" * 1024)
            (chan_dir / "11334..mp4").write_bytes(b"n" * 2048)
            (chan_dir / "2136..mp4").write_bytes(b"p" * 2048)
            (chan_dir / "ME!ME!ME!.mp4").write_bytes(b"q" * 512)

            cfg_file = tmp_path / "config.yaml"
            cfg_file.write_text(
                "\n".join(
                    [
                        "naming:",
                        "  enabled: true",
                        "  max_len: 80",
                        "  max_bytes: 120",
                        "  semantic_check: true",
                        "  allow_patterns:",
                        "    - '^ME!ME!ME!$'",
                        "  per_chat:",
                        "    - match: '欧美精品资源'",
                        "      strip_tags: ['频道定制标签']",
                    ]
                ),
                encoding="utf-8",
            )

            loaded_cfg = rename_bad_names.load_naming_config(str(cfg_file))
            self.assertEqual(loaded_cfg.max_bytes, 120)
            self.assertEqual(loaded_cfg.allow_patterns, ["^ME!ME!ME!$"])

            # Verify stdlib minimal YAML fallback parser as well
            fallback_dict = rename_bad_names._minimal_yaml_load(cfg_file.read_text(encoding="utf-8"))
            fallback_cfg = naming.NamingConfig.from_dict(fallback_dict["naming"])
            self.assertEqual(fallback_cfg.max_bytes, 120)
            self.assertEqual(fallback_cfg.allow_patterns, ["^ME!ME!ME!$"])

            msgs = [
                {
                    "id": 1,
                    "date": 1700000100,
                    "cap": "标题：高清实拍城市夜景记录",
                    "fname": "IMG_0807.MOV",
                    "size": 1024,
                    "dur": 45,
                    "type": "video",
                },
                {
                    "id": 2,
                    "date": 1700000200,
                    "cap": "标题：" + "非常长的中文系列剧集名称测试字节限制" * 4,
                    "fname": "11334..mp4",
                    "size": 2048,
                    "dur": 60,
                    "type": "video",
                },
                {
                    "id": 3,
                    "date": 1700000300,
                    "cap": "标题：" + "非常长的中文系列剧集名称测试字节限制" * 4,
                    "fname": "2136..mp4",
                    "size": 2048,
                    "dur": 60,
                    "type": "video",
                },
                {
                    "id": 4,
                    "date": 1700000400,
                    "cap": "标题：不应被改名",
                    "fname": "ME!ME!ME!.mp4",
                    "size": 512,
                    "dur": 30,
                    "type": "video",
                },
            ]

            entries, existing = rename_bad_names.scan_directory(str(chan_dir))
            plan = rename_bad_names.plan_matches(
                entries,
                msgs,
                loaded_cfg,
                chat_title="欧美精品资源",
                duration_probe=lambda e: 45.0 if e.ext.lower() == ".mov" else 60.0,
                existing_names=existing,
            )
            # ME!ME!ME!.mp4 whitelisted -> 3 candidates (IMG_0807.MOV, 11334..mp4, 2136..mp4)
            self.assertEqual(plan["stats"]["candidates"], 3)
            self.assertEqual(plan["stats"]["planned"], 3)
            by_src = {item["src_name"]: item for item in plan["planned"]}
            self.assertEqual(by_src["IMG_0807.MOV"]["dst_name"], "高清实拍城市夜景记录.MOV")
            # Dedup suffix respects max_bytes=120
            for item in plan["planned"]:
                self.assertLessEqual(len(item["dst_stem"].encode("utf-8")), 120)
                self.assertFalse(naming.is_bad_name(item["dst_stem"], loaded_cfg))

            # Verify --limit caps planned count
            plan_lim = rename_bad_names.plan_matches(
                entries,
                msgs,
                loaded_cfg,
                chat_title="欧美精品资源",
                duration_probe=lambda e: 45.0 if e.ext.lower() == ".mov" else 60.0,
                existing_names=existing,
                limit=2,
            )
            self.assertEqual(plan_lim["stats"]["planned"], 2)

            # Verify CLI --rollback-dir default and --config integration (dry-run)
            msgs_file = tmp_path / "msgs.json"
            msgs_file.write_text(json.dumps(msgs, ensure_ascii=False), encoding="utf-8")
            plan_json = tmp_path / "plan.json"
            rc = rename_bad_names.main(
                [
                    "--dir", str(chan_dir),
                    "--msgs", str(msgs_file),
                    "--config", str(cfg_file),
                    "--limit", "2",
                    "--dry-run",
                    "--ffprobe", "__nonexistent_ffprobe_for_test__",
                    "--plan-out", str(plan_json),
                ]
            )
            self.assertEqual(rc, 0)
            out_data = json.loads(plan_json.read_text(encoding="utf-8"))
            self.assertEqual(out_data["stats"]["planned"], 2)

            # Verify default rollback_dir follows the env override / /tmp fallback
            parser = rename_bad_names.build_arg_parser()
            parsed_args = parser.parse_args(["--dir", str(chan_dir), "--msgs", str(msgs_file)])
            expected_default = (
                os.environ.get("TGDOWN_RENAME_ROLLBACK_DIR") or "/tmp/tgdown_rename_logs"
            )
            self.assertEqual(parsed_args.rollback_dir, expected_default)


if __name__ == "__main__":
    unittest.main(verbosity=2)
