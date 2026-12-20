#!/usr/bin/env python3
"""Full-inventory offline dry-run audit script for module/naming.py.

Evaluates all 23,065 records in video_inventory.tsv against:
  - Legacy baseline (8 rules, no trailing-dot strip)
  - Upgraded Layer 1 (Step 0 + R01-R12 + Base64 random ID guard)
  - Upgraded Layer 1 + Layer 2 (multilingual-safe semantic fallback)

Outputs all 6 acceptance gates defined in §7.1 plus §5 gap regression checks.
"""

from __future__ import annotations

import argparse
import os
import random
import re
import sys
import tempfile
import unicodedata
from collections import Counter, defaultdict
from pathlib import Path
from typing import Dict, List, Tuple

_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from module import naming  # noqa: E402

_DEFAULT_INVENTORY = str(Path(os.environ.get("TMPDIR") or tempfile.gettempdir()) / "video_inventory.tsv")

# Legacy 8 baseline patterns (verbatim from pre-upgrade module/naming.py)
_BASELINE_PATTERNS: Tuple[re.Pattern, ...] = tuple(
    re.compile(p, re.IGNORECASE)
    for p in (
        r"^\d{1,2}月\d{1,2}日(?:\s*[（(]\d+[)）])*$",
        r"^\d{1,6}$",
        r"^(?:IMG|VID|VIDEO|PXL|DSC)[_-]?\d+",
        r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}(?:\s*\(\d+\))?$",
        r"^vdownload_",
        r"^\d{4,6}-\d{3,4}p$",
        r"^(?:.*\s)?TG@\S+\s*\(\d+\)$",
        r"^[A-Za-z0-9]{20,}$",
    )
)

_FOREIGN_RE = re.compile(r"[\u0400-\u04ff\uac00-\ud7af\u3040-\u30ff]")
_TRAILING_DOT_NUM_RE = re.compile(r"^\d+\.+\.(?:mp4|mkv|mov|avi|webm|m4v)$", re.IGNORECASE)


def _baseline_strip_ext(name: str) -> str:
    s = os.path.basename(name.strip())
    while True:
        lower = s.lower()
        stripped = False
        for ext in naming._KNOWN_EXTENSIONS:
            if lower.endswith(ext) and len(s) > len(ext):
                s = s[: -len(ext)]
                stripped = True
                break
        if not stripped:
            break
    return s.strip()


def _baseline_is_bad(filename: str) -> Tuple[bool, str]:
    stem = _baseline_strip_ext(filename)
    if not stem:
        return False, ""
    for idx, pat in enumerate(_BASELINE_PATTERNS, start=1):
        if pat.search(stem):
            return True, f"OldR{idx}"
    return False, ""


def _load_inventory(tsv_path: str) -> List[Tuple[str, str, int]]:
    rows: List[Tuple[str, str, int]] = []
    with open(tsv_path, "r", encoding="utf-8") as f:
        for line_no, raw in enumerate(f, start=1):
            line = raw.rstrip("\r\n")
            if not line:
                continue
            parts = line.split("\t")
            if len(parts) < 2:
                continue
            ch, fname = parts[0], parts[1]
            if line_no == 1 and ch == "channel_dir" and fname == "filename":
                continue
            try:
                sz = int(parts[2]) if len(parts) >= 3 else 0
            except ValueError:
                sz = 0
            rows.append((ch, fname, sz))
    return rows


def _is_emoji_or_symbol_only(text: str) -> bool:
    if not text:
        return False
    no_emoji = naming._strip_emoji(text).strip()
    return not any(ch.isalnum() for ch in no_emoji)


def run_audit(inventory_path: str) -> int:
    rows = _load_inventory(inventory_path)
    scanned = len(rows)

    cfg_l1 = naming.NamingConfig(semantic_check=False)
    cfg_l2 = naming.NamingConfig(semantic_check=True)

    baseline_bad_items: List[Tuple[str, str, str]] = []
    new_l1_items: List[Tuple[str, str, str]] = []
    new_l2_items: List[Tuple[str, str, str]] = []
    delta_added: List[Tuple[str, str, str]] = []
    delta_removed: List[Tuple[str, str, str]] = []

    rule_counts_l2: Counter = Counter()
    rule_counts_l1: Counter = Counter()
    channel_added: Dict[str, List[Tuple[str, str]]] = defaultdict(list)
    channel_total: Counter = Counter()
    channel_l2: Counter = Counter()
    channel_base: Counter = Counter()

    foreign_total = 0
    foreign_flagged_l1: List[Tuple[str, str, str]] = []
    foreign_flagged_l2: List[Tuple[str, str, str]] = []

    non_mp4_total: Counter = Counter()
    non_mp4_bad: List[Tuple[str, str, str, str]] = []

    max_utf8_bytes = 0
    max_utf8_sample = ""
    emoji_only_count = 0
    win_reserved_count = 0
    trailing_dot_num_total = 0
    trailing_dot_num_caught = 0
    non_bad_sanitized_to_bad: List[Tuple[str, str, str]] = []

    for ch, fname, _sz in rows:
        channel_total[ch] += 1
        ext = os.path.splitext(fname)[1].lower()
        if ext != ".mp4":
            non_mp4_total[ext] += 1

        b_bad, b_rule = _baseline_is_bad(fname)
        r_l1 = naming._match_bad_name_reason(fname, cfg_l1)
        r_l2 = naming._match_bad_name_reason(fname, cfg_l2)

        if b_bad:
            baseline_bad_items.append((ch, fname, b_rule))
            channel_base[ch] += 1
        if r_l1 is not None:
            new_l1_items.append((ch, fname, r_l1))
            rule_counts_l1[r_l1] += 1
        if r_l2 is not None:
            new_l2_items.append((ch, fname, r_l2))
            rule_counts_l2[r_l2] += 1
            channel_l2[ch] += 1

        if not b_bad and r_l2 is not None:
            delta_added.append((ch, fname, r_l2))
            channel_added[ch].append((fname, r_l2))
        if b_bad and r_l2 is None:
            delta_removed.append((ch, fname, b_rule))

        # Foreign-title check (Cyrillic / Hangul / Kana >= 2 chars)
        stem = naming._strip_known_extension(fname)
        norm = unicodedata.normalize("NFKC", naming._strip_emoji(stem))
        if len(_FOREIGN_RE.findall(norm)) >= 2:
            foreign_total += 1
            if r_l1 is not None:
                foreign_flagged_l1.append((ch, fname, r_l1))
            if r_l2 is not None:
                foreign_flagged_l2.append((ch, fname, r_l2))

        if ext != ".mp4" and r_l2 is not None:
            non_mp4_bad.append((ch, fname, ext, r_l2))

        # Trailing dot pure numeric check (e.g. 11334..mp4)
        if _TRAILING_DOT_NUM_RE.match(fname):
            trailing_dot_num_total += 1
            if r_l2 is not None:
                trailing_dot_num_caught += 1

        # Sanitize safety gate across all stems
        san = naming.sanitize(stem, max_len=80, max_bytes=180, strip_emoji=True)
        if san:
            blen = len(san.encode("utf-8"))
            if blen > max_utf8_bytes:
                max_utf8_bytes = blen
                max_utf8_sample = san
            if _is_emoji_or_symbol_only(san):
                emoji_only_count += 1
            if naming._is_win_reserved_name(san):
                win_reserved_count += 1
            if r_l2 is None and naming.is_bad_name(san, cfg_l2):
                non_bad_sanitized_to_bad.append((ch, fname, san))

    print("=" * 78)
    print("GATE 1: Global Funnel (video_inventory.tsv)")
    print("=" * 78)
    print(f"scanned       : {scanned}")
    print(f"baseline_bad  : {len(baseline_bad_items)} ({len(baseline_bad_items)/scanned*100:.2f}%)")
    print(f"new_bad_l1    : {len(new_l1_items)} ({len(new_l1_items)/scanned*100:.2f}%)")
    print(f"new_bad_l2    : {len(new_l2_items)} ({len(new_l2_items)/scanned*100:.2f}%)")
    print(f"delta_added   : +{len(delta_added)}")
    print(f"delta_removed : -{len(delta_removed)}")
    print(f"trailing_dot_numeric (e.g. 11334..mp4): {trailing_dot_num_caught}/{trailing_dot_num_total} caught")

    print("\n" + "=" * 78)
    print("GATE 2: Per-Rule Hit Breakdown (L1 + L2)")
    print("=" * 78)
    order = ["STEP0"] + [f"R{i:02d}" for i in range(1, 13)] + ["R08_B64", "L2"]
    for key in order:
        cnt = rule_counts_l2.get(key, 0)
        pct = (cnt / len(new_l2_items) * 100) if new_l2_items else 0.0
        print(f"  {key:<8}: {cnt:>5} ({pct:5.2f}%)")
    print(f"  {'TOTAL':<8}: {sum(rule_counts_l2.values()):>5}")

    print("\n" + "=" * 78)
    print(f"GATE 3a: All delta_removed ({len(delta_removed)} items — expected 10 legacy FPs)")
    print("=" * 78)
    for idx, (ch, fname, b_rule) in enumerate(delta_removed, start=1):
        print(f"  {idx:>2}. [{b_rule}] [{ch}] {fname}")

    print("\n" + "=" * 78)
    print("GATE 3b: Top 20 Channels by New Detections (+ up to 5 deterministic samples)")
    print("=" * 78)
    rng = random.Random(20261207)
    top_channels = sorted(channel_added.items(), key=lambda kv: (-len(kv[1]), kv[0]))[:20]
    for rank, (ch, items) in enumerate(top_channels, start=1):
        print(
            f"  {rank:>2}. {ch} | total={channel_total[ch]} base={channel_base[ch]} "
            f"new_l2={channel_l2[ch]} (+{len(items)})"
        )
        samples = rng.sample(items, min(5, len(items)))
        for fn, rule in samples:
            print(f"       - [{rule}] {fn}")

    print("\n" + "=" * 78)
    print("GATE 4: Foreign Title Protection (Cyrillic / Hangul / Kana >= 2 chars)")
    print("=" * 78)
    print(f"  foreign_total      : {foreign_total}")
    print(f"  foreign_flagged_l1 : {len(foreign_flagged_l1)}")
    print(f"  foreign_flagged_l2 : {len(foreign_flagged_l2)}")
    for ch, fn, rule in foreign_flagged_l2[:20]:
        print(f"    [FLAGGED {rule}] [{ch}] {fn}")

    print("\n" + "=" * 78)
    print("GATE 5: Non-MP4 Video Coverage")
    print("=" * 78)
    print(f"  non_mp4_counts : {dict(non_mp4_total)}")
    print(f"  non_mp4_bad    : {len(non_mp4_bad)}")
    for ch, fn, ext, rule in non_mp4_bad:
        print(f"    [{ext}][{rule}] [{ch}] {fn}")

    print("\n" + "=" * 78)
    print("GATE 6: sanitize() Safety Gate (max_len=80, max_bytes=180)")
    print("=" * 78)
    print(f"  max_utf8_bytes            : {max_utf8_bytes} (limit <= 180)")
    print(f"  max_utf8_sample           : {max_utf8_sample}")
    print(f"  emoji_only_count          : {emoji_only_count} (limit == 0)")
    print(f"  win_reserved_count        : {win_reserved_count} (limit == 0)")
    print(f"  non_bad_sanitized_to_bad  : {len(non_bad_sanitized_to_bad)}")
    for ch, fn, san in non_bad_sanitized_to_bad[:10]:
        print(f"    [WARN] [{ch}] {fn!r} -> {san!r}")

    print("\n" + "=" * 78)
    print("CHECK L2-ONLY ITEMS (for audit visibility)")
    print("=" * 78)
    l2_only = [(ch, fn) for ch, fn, r in new_l2_items if r == "L2"]
    print(f"  L2-only count: {len(l2_only)}")
    for idx, (ch, fn) in enumerate(l2_only, start=1):
        print(f"  {idx:>2}. [{ch}] {fn}")

    # Gate assertions
    failures: List[str] = []
    if len(delta_removed) != 10:
        failures.append(f"delta_removed={len(delta_removed)} != 10")
    if len(foreign_flagged_l2) != 0:
        failures.append(f"foreign_flagged_l2={len(foreign_flagged_l2)} != 0")
    if max_utf8_bytes > 180:
        failures.append(f"max_utf8_bytes={max_utf8_bytes} > 180")
    if emoji_only_count != 0:
        failures.append(f"emoji_only_count={emoji_only_count} != 0")
    if win_reserved_count != 0:
        failures.append(f"win_reserved_count={win_reserved_count} != 0")
    if trailing_dot_num_caught != trailing_dot_num_total:
        failures.append(
            f"trailing_dot_num caught {trailing_dot_num_caught}/{trailing_dot_num_total}"
        )

    print("\n" + "=" * 78)
    print("GATE 7: §5 Eight Protection Gaps Concrete Reproduction Checks")
    print("=" * 78)
    gap_checks: List[Tuple[str, bool, str]] = []

    # Gap 1: Emoji / URL / mention in #《...》 & #tags
    r1a = naming.derive_display_name("11月25日(5)", "#《🔥🔥🔥》")
    r1b = naming.derive_title("#🔥🔥🔥 #3D动漫")
    r1c = naming.derive_title("#★ #VAM")
    r1d = naming.derive_title("#《🔥测试 https://t.me/ad @bot》 EP1")
    ok1 = (r1a == "11月25日(5)" and r1b == "" and r1c == "" and r1d == "《测试》 EP1")
    gap_checks.append(("Gap1(P0 Emoji/URL in #《》/#tags)", ok1, f"r1a={r1a!r} r1b={r1b!r} r1c={r1c!r} r1d={r1d!r}"))

    # Gap 2: Branch (c) labeled ad & single-char guard
    r2a = naming.derive_display_name("11月25日(5)", "标题：登录官网尽享超清免费观看更多精彩视频")
    r2b = naming.derive_display_name("11月25日(5)", "标题：A")
    r2c = naming.derive_display_name("11月25日(5)", "作品名称：星际迷航 登录官网www.abc.com 更多精彩内容")
    ok2 = (r2a == "11月25日(5)" and r2b == "11月25日(5)" and r2c == "星际迷航")
    gap_checks.append(("Gap2(P0 Labeled ad/single-char)", ok2, f"r2a={r2a!r} r2b={r2b!r} r2c={r2c!r}"))

    # Gap 3: Idempotency guard & 571 trailing-dot numeric items
    r3a = naming.derive_display_name("11月25日(5)", "2024-11-25")
    r3b = naming.derive_display_name("11月25日(5)", "🔥🔥 A - B 🔥🔥")
    r3c = naming.derive_display_name("11月25日(5)", "#《11月26日_(3)》")
    ok3 = (
        r3a == "11月25日(5)"
        and r3b == "11月25日(5)"
        and r3c == "11月25日(5)"
        and trailing_dot_num_caught == 571
        and len(non_bad_sanitized_to_bad) == 0
    )
    gap_checks.append((
        "Gap3(P0 Idempotency guard + 571 trailing dots)",
        ok3,
        f"r3a={r3a!r} r3b={r3b!r} r3c={r3c!r} dots={trailing_dot_num_caught}/{trailing_dot_num_total} san_to_bad={len(non_bad_sanitized_to_bad)}",
    ))

    # Gap 4: Dual limit max_len=80 & max_bytes=180
    r4 = naming.sanitize("《" + "测试超长中文作品标题" * 9 + "》", max_len=80, max_bytes=180)
    r4_bytes = len(r4.encode("utf-8"))
    ok4 = (len(r4) <= 80 and r4_bytes <= 180 and max_utf8_bytes <= 180)
    gap_checks.append(("Gap4(P0 UTF-8 max_bytes<=180)", ok4, f"len={len(r4)} bytes={r4_bytes} inv_max={max_utf8_bytes}"))

    # Gap 5: Multiline fallback + pipe right-segment + English ad rejection
    r5a = naming.derive_title("#VAM #3D动漫\n云曦与千仞雪的秘密故事")
    r5b = naming.derive_title("🔥官方精选 | 真正的好作品标题名称")
    r5c = naming.derive_title("Join VIP channel now click link below free")
    ok5 = (r5a == "云曦与千仞雪的秘密故事" and r5b == "真正的好作品标题名称" and r5c == "")
    gap_checks.append(("Gap5(P1 Multiline/Pipe/EN-ad)", ok5, f"r5a={r5a!r} r5b={r5b!r} r5c={r5c!r}"))

    # Gap 6: Windows reserved names & bracket closing after truncation
    r6a = naming.derive_display_name("11月25日(5)", "标题：CON")
    r6b = naming.sanitize("NUL")
    ok6 = (r6a == "11月25日(5)" and r6b == "" and r4.count("《") == r4.count("》"))
    gap_checks.append(("Gap6(P1 Win reserved + bracket close)", ok6, f"r6a={r6a!r} r6b={r6b!r} balanced={r4.count('《')}=={r4.count('》')}"))

    # Gap 7: rename_bad_names.py non-MP4 extensions & --config support
    from scripts import rename_bad_names as _rbn
    ok7 = (
        ".mov" in _rbn._VIDEO_EXTS
        and ".mkv" in _rbn._VIDEO_EXTS
        and ".avi" in _rbn._VIDEO_EXTS
        and ".webm" in _rbn._VIDEO_EXTS
        and ".m4v" in _rbn._VIDEO_EXTS
        and len(non_mp4_bad) == 10
        and hasattr(_rbn, "load_naming_config")
    )
    gap_checks.append(("Gap7(P1 Non-MP4 + --config)", ok7, f"exts={sorted(_rbn._VIDEO_EXTS)} non_mp4_bad={len(non_mp4_bad)}"))

    # Gap 8: per_chat match_exact / match_regex precision
    cfg_g8 = naming.NamingConfig.from_dict({"per_chat": [{"match_exact": "欧美", "enabled": False}]})
    ok8 = (
        not naming.resolve_chat_config(cfg_g8, chat_title="欧美").enabled
        and naming.resolve_chat_config(cfg_g8, chat_title="欧美精品资源").enabled
    )
    gap_checks.append(("Gap8(P2 per_chat match_exact)", ok8, "exact='欧美' disabled, '欧美精品资源' stays enabled"))

    for label, passed, detail in gap_checks:
        status = "PASS" if passed else "FAIL"
        print(f"  [{status}] {label}: {detail}")
        if not passed:
            failures.append(f"{label} failed")

    print("\n" + "=" * 78)
    if failures:
        print("GATE STATUS: FAILED -> " + "; ".join(failures))
        return 1
    print("GATE STATUS: ALL GATES PASSED")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Audit naming rules against video_inventory.tsv.")
    parser.add_argument("--inventory", default=_DEFAULT_INVENTORY)
    args = parser.parse_args()
    return run_audit(args.inventory)


if __name__ == "__main__":
    sys.exit(main())
