"""Bad-filename detection and caption-based display name derivation.

Pure stdlib module shared by both the tgdown container runtime
(`media_downloader.py` / `module/app.py`) and NAS host batch tools
(`scripts/rename_bad_names.py`).
"""

from __future__ import annotations

import os
import re
import unicodedata
from dataclasses import dataclass, field
from typing import Any, List, Optional, Sequence, Set, Tuple, Union

# Known extensions stripped when evaluating `is_bad_name` or cleaning duplicate tails.
_KNOWN_EXTENSIONS: Tuple[str, ...] = (
    ".mp4",
    ".mkv",
    ".mov",
    ".avi",
    ".webm",
    ".flv",
    ".wmv",
    ".m4v",
    ".ts",
    ".mpg",
    ".mpeg",
    ".3gp",
    ".mp3",
    ".m4a",
    ".aac",
    ".flac",
    ".ogg",
    ".wav",
    ".opus",
    ".jpg",
    ".jpeg",
    ".png",
    ".gif",
    ".webp",
    ".pdf",
    ".zip",
    ".rar",
    ".7z",
    ".unknown",
)

# Built-in Layer 1 bad-filename patterns (R01-R12), matched case-insensitively on
# Step-0 normalized stem (stripped extensions & trailing dots, stripped emoji, NFKC).
DEFAULT_BAD_NAME_PATTERNS: Tuple[str, ...] = (
    # R01. Chinese month-day dates (optional year, missing day, underscore/duplicate tails)
    r"^(?:\d{2,4}年)?\d{1,2}月(?:\d{1,2}日?)?(?:[\s_-]*(?:\d+|\(\d+\)))*$",
    # R02. Pure digits and bracketed / spaced / long timestamp / negative ID variants
    r"^[-_]*(?:\(\d+\)|\[\d+\]|【\d+】|\d+)(?:[\s_-]*(?:\d+|\(\d+\)|\[\d+\]|【\d+】))*[-_]*$",
    # R03. Camera / screen recording / WeChat / TG document export (anchored with $ to avoid FP)
    r"^(?:(?:\d+(?:[\s_.-]+\d+)*[\s_.-]+)|_+)??(?:IMG|VID|VIDEO|PXL|DSC|MOV|REC|SCREEN|SCREENRECORD|MMEXPORT|WX_CAMERA|DOCUMENT)[_-]?\d+(?:[\s_xX.-]*(?:\d+|mp4|mov|mkv|avi|raw|hdr|hd|fhd|uhd|4k|8k|\d{3,4}p|\d{3,4}k|\(\d+\)|「[^」]*」))*$",
    # R04. UUID with optional numeric prefix and duplicate/source tails
    r"^(?:\d+(?:[\s_.-]+\d+)*[\s_-]+)?[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}(?:[\s_-]*(?:source|orig|raw|\d+|\(\d+\)))*$",
    # R05. Platform / bot exporter prefix
    r"^(?:vdownload_|(?:\d+_)?tg@[a-z0-9_]+_video_\d+)",
    # R06. Numeric ID + resolution / bitrate / timecode
    r"^(?:\d{1,12}[-_]\d{3,4}p?(?:\s*\(\d+\))*|\d{3,4}p[_-]\d+k[_-]\d+(?:[_-]*\d{2}\.\d{2}\.\d{2}\.\d{3}-\d{2}\.\d{2}\.\d{2}\.\d{3})*|\d{3,4}p[_-]\d{2}\.\d{2}\.\d{2}\.\d{3}-\d{2}\.\d{2}\.\d{2}\.\d{3})$",
    # R07. Pure channel / site watermark dump names (never eats real titled suffixes)
    r"^(?:(?:.*\s)?TG@\S+\s*\(\d+\)$|(?:[\[\(【]?(?:TG\s*[:：]?\s*)?@[A-Za-z0-9]+[\]\)】]?|www\.[A-Za-z0-9.-]+\.[A-Za-z]{2,6}@?|[A-Za-z0-9-]+\.(?:com|la|cc|tv|net|org)@?)(?:[\s_-]*(?:\[[\d\s.\-/]+\]|\(\d+\)|\d+(?:[._-]\d+)*|[A-Za-z]{1,2}\d+|\d{2,4}\.\d{1,2}\.\d{1,2}|@[A-Za-z0-9_-]+|Telegram))*)$",
    # R08. Hash / short hex / Base36 / M7 scraper ID (requires digits and forbids >=7 consecutive letters)
    r"^(?:(?:\d+[\s_-]+)?(?=[0-9a-f]*\d)[0-9a-f]{10,}(?:[_-](?:[0-9a-f]{10,}|source|orig|raw|\d{3,4}p|\d+))?(?:\s*\(\d+\))*|[0-9a-f]{8}_fa\d+-\d{4}-\d{4}|__[0-9a-f]{5,8}|(?:\d+[\s_-]+)?(?=[A-Za-z0-9]*\d)(?=[A-Za-z0-9]*[A-Za-z])(?![A-Za-z0-9]*[A-Za-z]{7})[A-Za-z0-9]{12,}(?:[\s_-]+(?:source|orig|raw|\d{3,4}p))?(?:\s*\(\d+\))*|[A-Za-z]\d[_-]\d{3,8}[_-][0-9a-f]{4})$",
    # R09. Multi-format dates / timestamps / editing timecodes
    r"^(?:(?:\d+[\s_-]+)?\d{4}[-_.]\d{1,2}[-_.]\d{1,2}(?:[\s_-]+(?:at[\s_-]+\d{2}[-_]\d{2}[\s_-]+id[\s_-]+\d+|(?:new\s+)?(?:none|fyp|raw|orig|hd|sd|mp4)?\d*(?:[._-]\d+)*))?|\d{8}[-_]\d{6}(?:[-_]\d+)?|(?:VaM|Day)[\s_-]+(?:\d{4}[-_.]\d{1,2}[-_.]\d{1,2}[\s_-]+\d{2}[-_]\d{2}[-_]\d{2}|\d+)|\d{4}\.\d{2}\.__|(?:\(\d+\)[_-]*|\d+[_-]+)?\d{2}\.\d{2}\.\d{2}\.\d{3}-\d{2}\.\d{2}\.\d{2}\.\d{3}(?:-seg\d+)?|\d+[\s_-]+\d{2}[_.:]\d{2}[_.:]\d{2}[-_]*|\d{1,2}\.\d{1,2}(?:\.\d{2,4}|-\d{1,2}-\d{1,2})(?:\s*\(\d+\))*)$",
    # R10. Pure CJK episode numbers / generic placeholder words
    r"^(?:(?:第[一二三四五六七八九十百千万\d]+[集话期部回]|\d+[集话期部回])(?:[\s_-]*(?:完整版|高清|无码|未删减|\d+))*|(?:\d+[\s_-]+)?(?:无名|合集|完整版|高清版?|超清版?|未删减|中文字幕|无字幕)(?:[\s_-]*(?:\d+|\(\d+\)|\d{1,2}月\d{1,2}日)|(?:^|[\s_-]|(?<=[\u4e00-\u9fff]))(?:tg|ai|qk))?|(?:AI)?合集\d{1,2}月\d{1,2}日)$",
    # R11. Pure English placeholder words / export tags
    r"^(?:[\(\[【]?(?:new|video|x_video|preview|full|raw|copy|temp|tmp|test|output|export|render|compressp|untitled|none|s-c-full|onlyfans)[\)\]】]?)(?:[\s_+-]*(?:\d+|\(\d+\)|[a-z]\d+))*$",
    # R12. 1-2 letter short codes & mp4_ placeholders
    r"^(?:#?[A-Za-z]{1,2}(?:[\s_-]*(?:\(\d+\)|\d+(?:[-_.]\d+)*))*|\d+[-_.]?[A-Za-z]{1,2}(?:\s*\(\d+\))*|mp4[\s_-]*(?:\(\d+\)|\d+)*)$",
)

_COMPILED_DEFAULT_BAD_PATTERNS: Tuple[re.Pattern, ...] = tuple(
    re.compile(p, re.IGNORECASE) for p in DEFAULT_BAD_NAME_PATTERNS
)

# Base64 random ID helper regexes (case-sensitive!)
_BASE64_CHARSET_RE = re.compile(r"^[A-Za-z0-9_-]{10,20}$")
_BASE64_SAFE_SUFFIX_RE = re.compile(
    r"(?:_(?:1080p|720p|480p|2160p|4k|8k|20\d{2})|mp4)$",
    re.IGNORECASE,
)
_LOWER_RUN_5_RE = re.compile(r"[a-z]{5,}")

# Layer 2 semantic fallback regexes and noise vocabulary
_SEM_UUID_RE = re.compile(
    r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}",
    re.IGNORECASE,
)
_SEM_URL_RE = re.compile(
    r"(?:https?://[A-Za-z0-9._~:/?#\[\]!$&'()*+,;=%-]+|"
    r"t\.me/[A-Za-z0-9_./-]+|"
    r"www\.[A-Za-z0-9.-]+\.[A-Za-z]{2,6}@?|"
    r"(?<![A-Za-z0-9])[A-Za-z0-9-]+\.(?:com|net|org|la|cc|tv|me|io|co|cn|jp|ru|xyz|info|biz|top|vip|pro|live|club|site|online|app|html|php)@?(?![A-Za-z0-9]))",
    re.IGNORECASE,
)
# Stop at underscore / hyphen / whitespace and cap length so real titles like
# `TG@ssck999_26_06_08_Husband_Away` or `@kittyxkumschooluniformcosplayvstentacles` are preserved.
_SEM_MENTION_RE = re.compile(
    r"(?:TG\s*[:：]?\s*)?@[A-Za-z0-9]{1,24}(?![A-Za-z0-9])",
    re.IGNORECASE,
)

_SEM_MULTILINGUAL_RE = re.compile(r"[\u0400-\u04ff\uac00-\ud7af\u3040-\u30ff]")
_SEM_CJK_CHAR_RE = re.compile(r"[\u4e00-\u9fff\u3400-\u4dbf]")
_SEM_CJK_DATE_DUR_EP_RE = re.compile(
    r"(?:\d{2,4}年)?\d{1,2}月(?:\d{1,2}日?)?|"
    r"\d+分\d+秒|"
    r"第[一二三四五六七八九十百千万\d]+[集话期部回]|"
    r"\d+[集话期部回]"
)
_SEM_CJK_GENERIC_TAG_RE = re.compile(
    r"(?<![\u4e00-\u9fff])"
    r"(?:中文字幕|无字幕|完整版|未删减|高清版|超清版|原版|无名|合集|高清|超清|无码|原创|"
    r"视频|短片|电影|新建|副本|录屏|截屏|导出|备份|精选|精品|推荐|福利)"
    r"(?![\u4e00-\u9fff])"
)
_SEM_TOKEN_SPLIT_RE = re.compile(r"[^A-Za-z0-9]+")
_SEM_ALPHA_WORD_RE = re.compile(r"[A-Za-z]{3,}")
_SEM_ALPHA_RUN_7_RE = re.compile(r"[A-Za-z]{7,}")
_SEM_HEX_ONLY_RE = re.compile(r"^[0-9a-fA-F]{6,}$")

# Production English noise words (108 words: §4.3 list excluding "xxx" to keep `【HD】xxx.mp4` valid).
_SEM_ENGLISH_NOISE_WORDS: Set[str] = {
    # Core media / capture tokens
    "img", "vid", "video", "dsc", "pxl", "tg", "ep", "hd", "fhd", "uhd",
    "mp4", "mp3", "part", "uncensored",
    # Container / codec / resolution / export placeholders
    "mkv", "mov", "avi", "flv", "wmv", "webm", "m4v", "mpg", "mpeg", "m3u8",
    "aac", "opus", "flac", "wav", "jpg", "jpeg", "png", "gif", "webp",
    "x264", "x265", "h264", "h265", "hevc", "avc", "av1", "vp9", "nvenc",
    "fps", "hdr", "sdr", "raw", "full", "sub", "dub", "eng", "chn", "jpn",
    "document", "source", "processed", "vdownload", "download", "export",
    "render", "output", "screen", "record", "recording", "rec", "clip",
    "compress", "compressed", "compressp", "trim", "trimmed", "cut", "edit",
    "copy", "final", "temp", "tmp", "test", "new", "none", "null", "unknown",
    "untitled", "unnamed", "noname", "default", "file", "media", "movie",
    "preview", "sample", "demo", "ver", "version", "seg", "day", "md5",
    "fyp", "short", "mini", "orig", "original", "master",
    # Platforms / domains / generic tags / time abbreviations
    "www", "com", "net", "org", "http", "https", "html", "php",
    "pornhub", "onlyfans", "twitter", "telegram", "whatsapp", "wechat",
    "mmexport", "douyin", "tiktok", "capcut", "ffmpeg", "vam", "nsfw",
    "vip", "free", "bot", "channel", "group",
    "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "sept", "oct", "nov", "dec",
    "mon", "tue", "wed", "thu", "fri", "sat", "sun",
    "sec", "min", "hour", "utc", "gmt",
}

# Windows / SMB reserved device names (case-insensitive)
_WIN_RESERVED_NAMES: Set[str] = {
    "CON", "PRN", "AUX", "NUL",
    "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8", "COM9",
    "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
}

# Default generic/category hashtags filtered out when picking the most specific #tag.
DEFAULT_STRIP_TAGS: Tuple[str, ...] = (
    "AI动漫",
    "AI generated",
    "AI_generated",
    "AIgenerated",
    "中配剧情",
    "3D动漫",
    "3D国漫",
    "3D",
    "VAM",
    "vam",
    "ai成人短剧",
    "ai短剧",
    "黄豆短剧",
    "黄果短剧",
    "短剧",
    "成人短剧",
    "淫妻绿帽",
    "中文字幕",
    "欧美",
    "媚黑",
    "3P",
    "内射",
    "店长推荐",
    "精东影业",
    "精选",
    "精品",
    "推荐",
    "完整版",
    "高清",
    "无码",
    "原创",
    "热门",
    "福利",
    "合集",
)

# Regexes for structured title extraction
_BOOK_TITLE_RE = re.compile(r"#《([^《》\r\n]+?)》")
_EP_RE = re.compile(
    r"(?<![A-Za-z0-9])(EP\s*\d+(?:\s*-\s*(?:EP)?\s*\d+)?)(?![A-Za-z0-9])",
    re.IGNORECASE,
)
_LABELED_TITLE_RE = re.compile(
    r"(?:作品名称|片名|名称|标题)\s*[:：]\s*([^\r\n]+)",
    re.IGNORECASE,
)
_HASH_TAG_RE = re.compile(r"#([^\s#,，。；;|｜/\\]+)")
_EP_TAG_RE = re.compile(
    r"^(?:第[一二三四五六七八九十百千万\d]+[集话期部回]|EP\s*\d+(?:\s*-\s*(?:EP)?\s*\d+)?|E\d+)$",
    re.IGNORECASE,
)
_CODE_TAG_RE = re.compile(r"^[A-Za-z]{2,8}[-_]?\d{2,6}$")

# Cleaning regexes for captions
_URL_RE = re.compile(r"(?:https?://\S+|t\.me/\S+|www\.\S+)", re.IGNORECASE)
_MENTION_RE = re.compile(r"(?:TG\s*)?@\w+", re.IGNORECASE)
_LEADING_LABEL_RE = re.compile(
    r"^(?:作品名称|片名|名称|标题|关键词|关键字|标签|TAG|TAGS|简介|说明)\s*[:：]\s*",
    re.IGNORECASE,
)
_BRACKET_AD_RE = re.compile(
    r"[（(\[【][^）)\]】]{0,80}?"
    r"(?:登录|官网|超清|进群|加群|关注|订阅|广告|商务|合作|客服|下载\s*app|"
    r"免费[观看]|永久地址|防走丢|点击|解锁|频道|导航|机器人|投稿|联系|私信|vip|patreon)"
    r"[^）)\]】]*[）)\]】]",
    re.IGNORECASE,
)
_TRAILING_AD_RE = re.compile(
    r"(?:登录官网[^\s，。、；;]*|"
    r"点击(?:进入|下方|关注|订阅|观看|领取|链接)[^\s，。、；;]*|"
    r"关注(?:频道|我们|不迷路|公众号)[^\s，。、；;]*|"
    r"更多(?:资源|精彩|视频|福利|内容)[^\s，。、；;]*|"
    r"永久(?:地址|域名|回家|链接)[^\s，。、；;]*|"
    r"防走丢[^\s，。、；;]*|"
    r"商务合作[^\s，。、；;]*|"
    r"(?:进群|加群|入群)[^\s，。、；;]*|"
    r"联系客服[^\s，。、；;]*|"
    r"免费观看[^\s，。、；;]*|"
    r"下载\s*app[^\s，。、；;]*|"
    r"请(?:登录|访问|点击)[^\s，。、；;]*)",
    re.IGNORECASE,
)
_AD_ONLY_WORD_RE = re.compile(
    r"(?:登录|官网|超清|尽享|频道|广告|链接|点击|进入|下方|关注|资源|福利|"
    r"免费|观看|私信|合作|客服|进群|加群|解锁|完整版|无水印|更多|精彩|视频|"
    r"永久|地址|防走丢|不迷路|机器人|导航|订阅|精品收录|官方|精选|精品|推荐|请|"
    r"(?<![A-Za-z])(?:join|vip|channel|subscribe|click|link|below|now|patreon|"
    r"free|watch|download|follow|group|bot|telegram|official|more|exclusive|here)(?![A-Za-z]))",
    re.IGNORECASE,
)

_ILLEGAL_CHARS_RE = re.compile(r'[\\/:*?"<>|\x00-\x1f\x7f]')
_MULTISPACE_RE = re.compile(r"\s+")
_BREAK_CHARS = set(" \t，。、；,;：:|｜—-）)】]》")
_KEEP_CLOSING_BREAK_CHARS = set("）)】]》")
_TRAILING_TRIM_CHARS = " .，、；,;：:-—_([（【《·•!！?？~+"
_BRACKET_PAIRS: Tuple[Tuple[str, str], ...] = (
    ("《", "》"),
    ("【", "】"),
    ("（", "）"),
    ("(", ")"),
    ("[", "]"),
)


@dataclass
class NamingConfig:
    """Configuration for bad-filename auto-naming."""

    enabled: bool = True
    max_len: int = 80
    bad_name_patterns: List[str] = field(default_factory=list)
    strip_tags: List[str] = field(default_factory=list)
    strip_suffixes: List[str] = field(default_factory=list)
    per_chat: List[dict] = field(default_factory=list)
    max_bytes: int = 180
    semantic_check: bool = True
    strip_emoji: bool = True
    allow_patterns: List[str] = field(default_factory=list)

    @classmethod
    def from_dict(cls, data: Optional[dict]) -> "NamingConfig":
        """Build NamingConfig from a YAML/dict section with safe defaults."""
        if isinstance(data, cls):
            return data
        if not isinstance(data, dict):
            return cls()

        def _parse_bool(val: Any, default: bool) -> bool:
            if val is None:
                return default
            if isinstance(val, bool):
                return val
            if isinstance(val, str):
                low = val.strip().lower()
                if low in ("false", "0", "no", "off"):
                    return False
                if low in ("true", "1", "yes", "on"):
                    return True
            return bool(val)

        enabled = _parse_bool(data.get("enabled"), True)
        semantic_check = _parse_bool(data.get("semantic_check"), True)
        strip_emoji = _parse_bool(data.get("strip_emoji"), True)

        raw_max_len = data.get("max_len", 80)
        try:
            max_len = max(8, int(raw_max_len))
        except (TypeError, ValueError):
            max_len = 80

        raw_max_bytes = data.get("max_bytes", 180)
        try:
            max_bytes = max(8, int(raw_max_bytes))
        except (TypeError, ValueError):
            max_bytes = 180

        def _str_list(val: Any) -> List[str]:
            if isinstance(val, (list, tuple)):
                return [str(x).strip() for x in val if x is not None and str(x).strip()]
            return []

        per_chat_raw = data.get("per_chat")
        per_chat: List[dict] = []
        if isinstance(per_chat_raw, list):
            for entry in per_chat_raw:
                if isinstance(entry, dict) and (
                    entry.get("match") is not None
                    or entry.get("match_exact") is not None
                    or entry.get("match_regex") is not None
                ):
                    per_chat.append(dict(entry))
        elif isinstance(per_chat_raw, dict):
            for k, v in per_chat_raw.items():
                if isinstance(v, dict):
                    item = dict(v)
                    item.setdefault("match", str(k))
                    per_chat.append(item)

        return cls(
            enabled=enabled,
            max_len=max_len,
            bad_name_patterns=_str_list(data.get("bad_name_patterns")),
            strip_tags=_str_list(data.get("strip_tags")),
            strip_suffixes=_str_list(data.get("strip_suffixes")),
            per_chat=per_chat,
            max_bytes=max_bytes,
            semantic_check=semantic_check,
            strip_emoji=strip_emoji,
            allow_patterns=_str_list(data.get("allow_patterns")),
        )


def _coerce_config(cfg: Optional[Union[NamingConfig, dict]]) -> NamingConfig:
    if isinstance(cfg, NamingConfig):
        return cfg
    if isinstance(cfg, dict):
        return NamingConfig.from_dict(cfg)
    return NamingConfig()


def resolve_chat_config(
    cfg: Optional[Union[NamingConfig, dict]],
    chat_id: Any = None,
    chat_title: Optional[str] = None,
) -> NamingConfig:
    """Resolve effective NamingConfig after applying matching `per_chat` overrides."""
    base = _coerce_config(cfg)
    if not base.per_chat:
        return base

    cid_str = str(chat_id).strip() if chat_id is not None and str(chat_id).strip() else ""
    title_str = str(chat_title or "").strip()
    title_lower = title_str.lower()

    if not cid_str and not title_lower:
        return base

    enabled = base.enabled
    max_len = base.max_len
    max_bytes = base.max_bytes
    semantic_check = base.semantic_check
    strip_emoji = base.strip_emoji
    bad_patterns = list(base.bad_name_patterns)
    allow_patterns = list(base.allow_patterns)
    strip_tags = list(base.strip_tags)
    strip_suffixes = list(base.strip_suffixes)

    for rule in base.per_chat:
        if not isinstance(rule, dict):
            continue

        matched = False
        match_val = str(rule.get("match", "")).strip()
        match_exact = str(rule.get("match_exact", "")).strip()
        match_regex = str(rule.get("match_regex", "")).strip()

        if match_exact:
            if cid_str and match_exact == cid_str:
                matched = True
            elif title_lower and match_exact.lower() == title_lower:
                matched = True
        elif match_regex:
            if title_str:
                try:
                    if re.search(match_regex, title_str, re.IGNORECASE):
                        matched = True
                except re.error:
                    matched = False
        elif match_val:
            if cid_str and match_val == cid_str:
                matched = True
            elif title_lower and match_val.lower() in title_lower:
                matched = True

        if not matched:
            continue

        if "enabled" in rule:
            enabled = bool(rule["enabled"])
        if "semantic_check" in rule:
            semantic_check = bool(rule["semantic_check"])
        if "strip_emoji" in rule:
            strip_emoji = bool(rule["strip_emoji"])
        if "max_len" in rule:
            try:
                max_len = max(8, int(rule["max_len"]))
            except (TypeError, ValueError):
                pass
        if "max_bytes" in rule:
            try:
                max_bytes = max(8, int(rule["max_bytes"]))
            except (TypeError, ValueError):
                pass
        if isinstance(rule.get("bad_name_patterns"), (list, tuple)):
            bad_patterns.extend(
                str(x).strip()
                for x in rule["bad_name_patterns"]
                if x is not None and str(x).strip()
            )
        if isinstance(rule.get("allow_patterns"), (list, tuple)):
            allow_patterns.extend(
                str(x).strip()
                for x in rule["allow_patterns"]
                if x is not None and str(x).strip()
            )
        if isinstance(rule.get("strip_tags"), (list, tuple)):
            strip_tags.extend(
                str(x).strip()
                for x in rule["strip_tags"]
                if x is not None and str(x).strip()
            )
        if isinstance(rule.get("strip_suffixes"), (list, tuple)):
            strip_suffixes.extend(
                str(x).strip()
                for x in rule["strip_suffixes"]
                if x is not None and str(x).strip()
            )

    return NamingConfig(
        enabled=enabled,
        max_len=max_len,
        bad_name_patterns=bad_patterns,
        strip_tags=strip_tags,
        strip_suffixes=strip_suffixes,
        per_chat=[],
        max_bytes=max_bytes,
        semantic_check=semantic_check,
        strip_emoji=strip_emoji,
        allow_patterns=allow_patterns,
    )


def _strip_known_extension(name: str) -> str:
    """Strip one or more known media extensions and trailing dots/spaces from a filename."""
    s = os.path.basename(name.strip())
    while True:
        lower = s.lower()
        stripped = False
        for ext in _KNOWN_EXTENSIONS:
            if lower.endswith(ext) and len(s) > len(ext):
                s = s[: -len(ext)].rstrip(" .")
                stripped = True
                break
        if not stripped:
            break
    return s.strip(" .")


def _strip_emoji(text: str) -> str:
    """Remove emoji, pictographs, variation selectors, and format chars."""
    out: List[str] = []
    for ch in text:
        cat = unicodedata.category(ch)
        if cat in ("So", "Cf"):
            out.append(" ")
            continue
        cp = ord(ch)
        if (
            0x1F000 <= cp <= 0x1FAFF
            or 0x2600 <= cp <= 0x27BF
            or 0xFE00 <= cp <= 0xFE0F
            or cp == 0x200D
        ):
            out.append(" ")
            continue
        out.append(ch)
    return "".join(out)


def _normalize_for_bad_check(base: str) -> Tuple[str, str]:
    """Step 0 pre-normalization returning (raw_stem, normalized_stem)."""
    stem = _strip_known_extension(base)
    if not stem:
        return "", ""
    no_emoji = _strip_emoji(stem)
    nfkc = unicodedata.normalize("NFKC", no_emoji)
    norm = _MULTISPACE_RE.sub(" ", nfkc).strip(" .")
    return stem, norm


def _is_random_base64_id(norm: str) -> bool:
    """Case-sensitive guard for 10-20 char random Base64/YouTube-style IDs.

    Catches strings like `0IYf1WmUcWqUfu`, `9CxX1-4B7NQBbKU8`, `LCPShPESCiI92S`,
    `fWMQA6rUcqCAARSn`, while avoiding false positives on CamelCase names such as
    `OnlyPing_1080p`, `HunnyBunny_2024`, `404HotFound`, `JeshByJesh240320mp4`.
    """
    if not norm or not _BASE64_CHARSET_RE.match(norm):
        return False
    if norm.count("-") + norm.count("_") > 1:
        return False
    if _BASE64_SAFE_SUFFIX_RE.search(norm):
        return False
    if _LOWER_RUN_5_RE.search(norm):
        return False

    has_digit = False
    has_upper = False
    has_lower = False
    letters: List[str] = []
    for ch in norm:
        if "0" <= ch <= "9":
            has_digit = True
        elif "A" <= ch <= "Z":
            has_upper = True
            letters.append(ch)
        elif "a" <= ch <= "z":
            has_lower = True
            letters.append(ch)

    if not (has_digit and has_upper and has_lower):
        return False

    switches = 0
    for idx in range(1, len(letters)):
        if letters[idx - 1].isupper() != letters[idx].isupper():
            switches += 1
    return switches >= 4


def _is_hash_like_token(tok: str) -> bool:
    """Return True if an alphanumeric token looks like a hash or random scraper ID."""
    if not tok:
        return True
    has_digit = any("0" <= c <= "9" for c in tok)
    has_alpha = any(c.isalpha() for c in tok)
    if not has_alpha:
        return True
    # >= 6 hex chars with at least one digit
    if has_digit and _SEM_HEX_ONLY_RE.match(tok):
        return True
    # Digit/letter alternating random string without >=7 consecutive letters
    if has_digit and not _SEM_ALPHA_RUN_7_RE.search(tok):
        transitions = 0
        prev_is_digit = tok[0].isdigit()
        for ch in tok[1:]:
            cur_is_digit = ch.isdigit()
            if cur_is_digit != prev_is_digit:
                transitions += 1
                prev_is_digit = cur_is_digit
        if transitions >= 2:
            return True
    # High case-switching low-vowel gibberish
    letters = [c for c in tok if ("A" <= c <= "Z" or "a" <= c <= "z")]
    if len(letters) >= 6:
        switches = sum(
            1 for i in range(1, len(letters)) if letters[i - 1].isupper() != letters[i].isupper()
        )
        vowels = sum(1 for c in letters if c.lower() in "aeiouy")
        if switches >= 3 and (vowels / len(letters)) < 0.25 and not _LOWER_RUN_5_RE.search(tok):
            return True
    return False


def _is_low_info_semantic(norm: str) -> bool:
    """Layer 2 multilingual-safe semantic low-information check.

    Returns False if `norm` carries meaningful CJK (>=2), multilingual
    Cyrillic/Hangul/Kana (>=2), or >=1 non-noise English word (>=3 letters).
    Otherwise returns True.
    """
    s = _SEM_UUID_RE.sub(" ", norm)
    s = _SEM_URL_RE.sub(" ", s)
    s = _SEM_MENTION_RE.sub(" ", s)

    # 1. Multilingual protection: Cyrillic / Hangul / Japanese Kana >= 2 chars
    if len(_SEM_MULTILINGUAL_RE.findall(s)) >= 2:
        return False

    # 2. Meaningful CJK characters >= 2 (after stripping date/duration/episode/generic tags)
    cjk_s = _SEM_CJK_DATE_DUR_EP_RE.sub(" ", s)
    cjk_s = _SEM_CJK_GENERIC_TAG_RE.sub(" ", cjk_s)
    if len(_SEM_CJK_CHAR_RE.findall(cjk_s)) >= 2:
        return False

    # 3. Meaningful English word >= 3 letters (non-hash token, not in noise vocabulary)
    for tok in _SEM_TOKEN_SPLIT_RE.split(s):
        if not tok or _is_hash_like_token(tok):
            continue
        for word in _SEM_ALPHA_WORD_RE.findall(tok):
            if word.lower() not in _SEM_ENGLISH_NOISE_WORDS:
                return False

    return True


def _match_bad_name_reason(
    base: Optional[str],
    cfg: Optional[Union[NamingConfig, dict]] = None,
) -> Optional[str]:
    """Internal helper returning the rule/layer code that flagged `base`, or None if good."""
    if not base or not isinstance(base, str):
        return None
    if not base.strip():
        return None

    conf = _coerce_config(cfg)
    stem, norm = _normalize_for_bad_check(base)

    # Step 0: empty after stripping extensions/dots/emoji, or pure symbols
    if not stem or not norm or not any(ch.isalnum() for ch in norm):
        return "STEP0"

    # Step 0.5: allow_patterns whitelist short-circuit
    for raw_allow in conf.allow_patterns:
        if not raw_allow:
            continue
        try:
            if re.search(raw_allow, norm, re.IGNORECASE) or (
                stem != norm and re.search(raw_allow, stem, re.IGNORECASE)
            ):
                return None
        except re.error:
            continue

    # Layer 1: R01-R12 built-in patterns
    for idx, pat in enumerate(_COMPILED_DEFAULT_BAD_PATTERNS, start=1):
        if pat.search(norm):
            return f"R{idx:02d}"

    # Layer 1: Base64 random ID guard (case-sensitive)
    if _is_random_base64_id(norm):
        return "R08_B64"

    # Layer 1: custom bad_name_patterns from config
    for raw_pat in conf.bad_name_patterns:
        if not raw_pat:
            continue
        try:
            if re.search(raw_pat, norm, re.IGNORECASE) or (
                stem != norm and re.search(raw_pat, stem, re.IGNORECASE)
            ):
                return "CUSTOM"
        except re.error:
            continue

    # Layer 2: multilingual-safe semantic low-information fallback
    if conf.semantic_check and _is_low_info_semantic(norm):
        return "L2"

    return None


def is_bad_name(base: Optional[str], cfg: Optional[Union[NamingConfig, dict]] = None) -> bool:
    """Return True if `base` (stem or filename) is a low-information / bad filename.

    Pipeline:
      - Step 0: strip known extensions & trailing dots, strip emoji, NFKC normalize
      - Step 0.5: allow_patterns whitelist short-circuit
      - Layer 1: 12 built-in regexes (R01-R12) + Base64 random ID guard + custom patterns
      - Layer 2: optional multilingual-safe semantic fallback (`cfg.semantic_check`)
    """
    return _match_bad_name_reason(base, cfg) is not None


def _norm_tag(tag: str) -> str:
    return re.sub(r"[\s_]+", " ", tag.strip()).lower()


def _build_blacklist(cfg: NamingConfig) -> Set[str]:
    items: Set[str] = set()
    for t in DEFAULT_STRIP_TAGS:
        items.add(_norm_tag(t))
        items.add(t.strip().lower().replace(" ", ""))
    for t in cfg.strip_tags:
        items.add(_norm_tag(t))
        items.add(t.strip().lower().replace(" ", ""))
    return items


def _extract_caption_text(message: Any, fallback_caption: Optional[str]) -> str:
    raw = None
    if isinstance(message, str):
        raw = message
    elif isinstance(message, dict):
        raw = message.get("caption") or message.get("cap") or message.get("text")
    elif message is not None:
        raw = getattr(message, "caption", None) or getattr(message, "text", None)

    text = str(raw).strip() if raw else ""
    if not text and fallback_caption:
        text = str(fallback_caption).strip()
    return text


def _first_non_empty_lines(text: str, limit: int = 3) -> List[str]:
    lines: List[str] = []
    for line in text.splitlines():
        s = line.strip()
        if s:
            lines.append(s)
            if len(lines) >= limit:
                break
    return lines


def _tag_specificity_score(tag: str, index: int) -> Tuple[int, int]:
    """Score a hashtag for specificity (higher is more specific)."""
    weight = 0
    for ch in tag:
        if "\u4e00" <= ch <= "\u9fff":
            weight += 2
        elif ch.isalnum():
            weight += 1
    # Slight tie-breaker preferring earlier tags on the line
    return (weight, -index)


def _is_ad_only_or_too_short(text: str, min_non_ad: int = 2) -> bool:
    """Return True if removing promo/ad filler words and symbols leaves < min_non_ad chars."""
    non_ad = _AD_ONLY_WORD_RE.sub("", text)
    non_ad = re.sub(r"[\W_]+", "", non_ad)
    return len(non_ad) < min_non_ad


def _clean_text_fragment(raw: str) -> str:
    """Strip URLs, @mentions, bracket ads, emoji, and trailing ad tails from a text fragment."""
    s = _URL_RE.sub(" ", raw)
    s = _MENTION_RE.sub(" ", s)
    s = _BRACKET_AD_RE.sub(" ", s)
    s = _strip_emoji(s)
    s = _TRAILING_AD_RE.sub(" ", s)
    s = _MULTISPACE_RE.sub(" ", s).strip()
    return s


def _pick_pipe_segment(s: str, *, min_non_ad: int = 2) -> str:
    """When pipe separator exists, prefer left segment unless it is empty/ad-only, then try right."""
    if "|" not in s and "｜" not in s:
        return s
    parts = [p.strip() for p in re.split(r"[|｜]", s) if p.strip()]
    for part in parts:
        cleaned = _TRAILING_AD_RE.sub(" ", part)
        cleaned = _MULTISPACE_RE.sub(" ", cleaned).strip(
            " .·•-—_=+~|｜:：,，。;；!！?？#()（）[]【】"
        )
        if cleaned and any(ch.isalnum() for ch in cleaned) and not _is_ad_only_or_too_short(
            cleaned, min_non_ad=min_non_ad
        ):
            return part
    return parts[0] if parts else ""


def _clean_first_line(line: str, blacklist: Set[str]) -> str:
    """Clean a caption line by removing emoji, URLs, mentions, blacklisted tags, and ad tails."""
    s = line
    s = _URL_RE.sub(" ", s)
    s = _MENTION_RE.sub(" ", s)

    # Remove blacklisted #tags completely; unwrap leading '#' on remaining words
    def _replace_tag(m: re.Match) -> str:
        t = _strip_emoji(m.group(1)).strip()
        if not t or not any(ch.isalnum() for ch in t):
            return " "
        norm = _norm_tag(t)
        compact = t.lower().replace(" ", "")
        if norm in blacklist or compact in blacklist:
            return " "
        return t

    s = _HASH_TAG_RE.sub(_replace_tag, s)
    s = _BRACKET_AD_RE.sub(" ", s)
    s = _strip_emoji(s)
    s = _LEADING_LABEL_RE.sub("", s.strip())

    # Pipe separator: prefer left segment when usable, otherwise fall back to right
    s = _pick_pipe_segment(s, min_non_ad=2)

    s = _TRAILING_AD_RE.sub(" ", s)
    s = _MULTISPACE_RE.sub(" ", s).strip()
    s = s.strip(" .·•-—_=+~|｜:：,，。;；!！?？#()（）[]【】")
    s = _MULTISPACE_RE.sub(" ", s).strip()
    if not s or not any(ch.isalnum() for ch in s):
        return ""

    if _is_ad_only_or_too_short(s, min_non_ad=2):
        return ""

    return s


def derive_title(
    message: Any,
    fallback_caption: Optional[str] = None,
    cfg: Optional[Union[NamingConfig, dict]] = None,
) -> str:
    """Extract a clean human-readable title from message caption or sibling group caption.

    Rules tried in order:
      (a) message.caption or fallback_caption
      (b) `#《title》` (+ optional `EP\\d+(-EP?\\d+)?` in the same paragraph)
      (c) `作品名称:` / `片名:` / `名称:` / `标题:` (smart pipe handling + ad stripping)
      (d) Most specific `#tag` on the first usable line (scanning up to 3 non-empty lines)
      (e) Cleaned line (no emoji/URL/@mention/ad tails), accepted if length >= 4
    Returns "" if all rules fail.
    """
    text = _extract_caption_text(message, fallback_caption)
    if not text:
        return ""

    conf = _coerce_config(cfg)
    blacklist = _build_blacklist(conf)

    # (b) #《title》 + optional EP token in same paragraph/line
    for m_book in _BOOK_TITLE_RE.finditer(text):
        title_core = _clean_text_fragment(m_book.group(1))
        title_core = title_core.strip(" .·•-—_=+~|｜:：,，。;；!！?？#")
        if (
            title_core
            and any(ch.isalnum() for ch in title_core)
            and not _is_ad_only_or_too_short(title_core, min_non_ad=2)
            and not is_bad_name(title_core, conf)
        ):
            # Find the paragraph/line containing the match
            para_start = text.rfind("\n", 0, m_book.start())
            para_start = 0 if para_start == -1 else para_start + 1
            para_end = text.find("\n", m_book.end())
            para_end = len(text) if para_end == -1 else para_end
            paragraph = text[para_start:para_end]

            result = f"《{title_core}》"
            m_ep = _EP_RE.search(paragraph)
            if m_ep:
                ep_str = re.sub(r"\s+", "", m_ep.group(1)).upper()
                if ep_str.lower() not in title_core.lower():
                    result = f"{result} {ep_str}"
            return result

    # (c) 作品名称： / 片名： / 名称： / 标题：
    for m_label in _LABELED_TITLE_RE.finditer(text):
        raw_val = _clean_text_fragment(m_label.group(1))
        raw_val = _pick_pipe_segment(raw_val, min_non_ad=2)
        raw_val = _TRAILING_AD_RE.sub(" ", raw_val)
        raw_val = _MULTISPACE_RE.sub(" ", raw_val).strip(" .·•-—_=+~|｜:：,，。;；!！?？#")
        if (
            raw_val
            and any(ch.isalnum() for ch in raw_val)
            and not _is_ad_only_or_too_short(raw_val, min_non_ad=2)
        ):
            return raw_val

    candidate_lines = _first_non_empty_lines(text, limit=3)
    if not candidate_lines:
        return ""

    # Scan up to first 3 non-empty lines, skipping pure blacklisted-tag or pure-ad lines
    for line in candidate_lines:
        # (d) Line #tags, filtering blacklisted generic tags
        raw_tags = _HASH_TAG_RE.findall(line)
        if raw_tags:
            kept_tags: List[str] = []
            ep_tags: List[str] = []
            seen_lower: Set[str] = set()
            for tag in raw_tags:
                t = _clean_text_fragment(tag)
                t = t.strip(" .·•-—_=+~|｜:：,，。;；!！?？#《》()（）[]【】")
                if not t or not any(ch.isalnum() for ch in t):
                    continue
                norm = _norm_tag(t)
                compact = t.lower().replace(" ", "")
                if norm in blacklist or compact in blacklist:
                    continue
                if _is_ad_only_or_too_short(t, min_non_ad=2):
                    continue
                if norm in seen_lower:
                    continue
                seen_lower.add(norm)
                if _EP_TAG_RE.match(t):
                    ep_tags.append(t)
                else:
                    kept_tags.append(t)

            if kept_tags:
                # Handle code + title + episode style, e.g. #JDMY007 #密友 #第七集
                first_tag = kept_tags[0]
                if len(kept_tags) >= 2 and _CODE_TAG_RE.match(first_tag):
                    rest_best = max(
                        enumerate(kept_tags[1:], start=1),
                        key=lambda kv: _tag_specificity_score(kv[1], kv[0]),
                    )[1]
                    chosen = f"{first_tag} {rest_best}"
                else:
                    best_tag = max(
                        enumerate(kept_tags),
                        key=lambda kv: _tag_specificity_score(kv[1], kv[0]),
                    )[1]
                    chosen = best_tag
                    # 双 tag 拼接（如 #清漪 #骑乘合集 / #凡人修仙传 #宋玉）：
                    # 仅当第二名也是纯中文且总长 <= 12 时拼接，输出按原行顺序。
                    # 纯英文/混合 tag（账号名 #hannazuki22 等）与属性tag流不拼。
                    if len(kept_tags) >= 2:
                        second = max(
                            (kv for kv in enumerate(kept_tags) if kv[1] != best_tag),
                            key=lambda kv: _tag_specificity_score(kv[1], kv[0]),
                        )[1]
                        cjk = re.compile(r"^[\u4e00-\u9fff·]+$")
                        if (
                            cjk.match(best_tag)
                            and cjk.match(second)
                            and len(best_tag) + len(second) + 1 <= 12
                        ):
                            pair = [t for t in kept_tags if t in (best_tag, second)]
                            chosen = " ".join(pair[:2])

                if ep_tags:
                    ep = ep_tags[0]
                    if ep.lower() not in chosen.lower():
                        chosen = f"{chosen} {ep}"
                return chosen

            # If this line consisted solely of blacklisted/empty #tags, skip to next line
            non_tag_remainder = _HASH_TAG_RE.sub(" ", line)
            non_tag_remainder = _clean_text_fragment(non_tag_remainder).strip(
                " .·•-—_:：,，。;；!！?？"
            )
            if len(non_tag_remainder) < 4:
                continue

        # (e) Clean line and require length >= 4
        cleaned_line = _clean_first_line(line, blacklist)
        if len(cleaned_line) >= 4:
            return cleaned_line

    return ""


def _char_cap_for_utf8_bytes(text: str, max_bytes: int) -> int:
    """Return largest prefix char length whose UTF-8 encoding is <= max_bytes."""
    if max_bytes <= 0:
        return len(text)
    total = 0
    for idx, ch in enumerate(text):
        ch_len = len(ch.encode("utf-8"))
        if total + ch_len > max_bytes:
            return idx
        total += ch_len
    return len(text)


def _truncate_chars_smart(text: str, max_len: int) -> str:
    """Truncate text to <= max_len chars, preferring punctuation/space boundaries
    and avoiding slicing an English/ASCII word in half."""
    if max_len <= 0 or len(text) <= max_len:
        return text

    cut = text[:max_len]
    next_ch = text[max_len]

    # Already right at a clean boundary
    if next_ch in _BREAK_CHARS or cut[-1] in _BREAK_CHARS:
        return cut.rstrip(_TRAILING_TRIM_CHARS)

    # Prefer breaking at last space/punctuation within the back half of max_len
    min_keep = max(1, int(max_len * 0.5))
    for idx in range(len(cut) - 1, min_keep - 1, -1):
        ch = cut[idx]
        if ch in _BREAK_CHARS:
            candidate = cut[: idx + 1] if ch in _KEEP_CLOSING_BREAK_CHARS else cut[:idx]
            candidate = candidate.rstrip(_TRAILING_TRIM_CHARS)
            if candidate:
                return candidate

    # Avoid splitting an ASCII word in half even if boundary is earlier than 50%
    if cut[-1].isascii() and cut[-1].isalnum() and next_ch.isascii() and next_ch.isalnum():
        backed = re.sub(r"[A-Za-z0-9]+$", "", cut).rstrip(_TRAILING_TRIM_CHARS)
        if backed:
            return backed

    return cut.rstrip(_TRAILING_TRIM_CHARS)


def _truncate_smart(text: str, max_len: int, max_bytes: int = 0) -> str:
    """Truncate text cleanly to both <= max_len chars and <= max_bytes UTF-8 bytes."""
    s = text
    if max_len > 0 and len(s) > max_len:
        s = _truncate_chars_smart(s, max_len)
    if max_bytes > 0 and len(s.encode("utf-8")) > max_bytes:
        byte_char_cap = _char_cap_for_utf8_bytes(s, max_bytes)
        if byte_char_cap <= 0:
            return ""
        s = _truncate_chars_smart(s, byte_char_cap)
        if len(s.encode("utf-8")) > max_bytes:
            s = s[: _char_cap_for_utf8_bytes(s, max_bytes)].rstrip(_TRAILING_TRIM_CHARS)
    return s


def _fix_unbalanced_brackets(text: str, max_len: int, max_bytes: int) -> str:
    """Close or trim dangling open brackets left behind by truncation."""
    s = text
    for open_ch, close_ch in _BRACKET_PAIRS:
        while s.count(open_ch) > s.count(close_ch):
            stack: List[int] = []
            for idx, ch in enumerate(s):
                if ch == open_ch:
                    stack.append(idx)
                elif ch == close_ch and stack:
                    stack.pop()
            if not stack:
                break
            pos = stack[-1]
            prefix = s[:pos].rstrip(_TRAILING_TRIM_CHARS)

            # For a whole-title book bracket `《...` (or when opening starts at pos 0),
            # prefer closing with `》` while staying within max_len and max_bytes.
            if open_ch == "《" and (pos == 0 or len(s) - pos >= 4):
                close_bytes = len(close_ch.encode("utf-8"))
                trimmed = s.rstrip(_TRAILING_TRIM_CHARS)
                while trimmed and (
                    (max_len > 0 and len(trimmed) + len(close_ch) > max_len)
                    or (max_bytes > 0 and len(trimmed.encode("utf-8")) + close_bytes > max_bytes)
                ):
                    trimmed = trimmed[:-1].rstrip(_TRAILING_TRIM_CHARS)
                if trimmed and len(trimmed) > pos + 1:
                    s = trimmed + close_ch
                elif prefix:
                    s = prefix
                else:
                    s = s[pos + 1 :].strip(" .")
            elif prefix and len(prefix) >= 2:
                # Trailing incomplete parenthetical: drop from unmatched open bracket onwards
                s = prefix
            else:
                # Bracket at the very start: close if feasible, otherwise unwrap
                close_bytes = len(close_ch.encode("utf-8"))
                trimmed = s.rstrip(_TRAILING_TRIM_CHARS)
                if (
                    len(trimmed) > pos + 1
                    and (max_len <= 0 or len(trimmed) + len(close_ch) <= max_len)
                    and (max_bytes <= 0 or len(trimmed.encode("utf-8")) + close_bytes <= max_bytes)
                ):
                    s = trimmed + close_ch
                else:
                    s = s[:pos] + s[pos + 1 :]
                    s = s.strip(" .")
    return s


def _is_win_reserved_name(stem: str) -> bool:
    """Return True if stem (or stem before first dot) is a Windows/SMB reserved device name."""
    head = stem.split(".", 1)[0].strip().upper()
    return head in _WIN_RESERVED_NAMES


def sanitize(
    name: Optional[str],
    max_len: int = 80,
    strip_suffixes: Optional[Sequence[str]] = None,
    max_bytes: int = 180,
    strip_emoji: bool = True,
) -> str:
    """Sanitize a derived title into a safe filename stem.

    - Optionally strips emoji/pictographs/format characters (`strip_emoji=True`)
    - Replaces illegal filesystem chars (\\/:*?"<>| and control chars) with spaces
    - Collapses whitespace
    - Strips leading `#` prefixes and leading/trailing dots & spaces
    - Strips trailing duplicate extensions (`.mp4`, etc.) and optional custom suffixes
    - Truncates cleanly to both `max_len` chars and `max_bytes` UTF-8 bytes
    - Closes or trims unbalanced brackets caused by truncation
    - Rejects Windows/SMB reserved names and pure-symbol/emoji stems
    - Returns "" if nothing usable remains
    """
    if not name or not isinstance(name, str):
        return ""

    s = _strip_emoji(name) if strip_emoji else name
    s = _ILLEGAL_CHARS_RE.sub(" ", s)
    s = _MULTISPACE_RE.sub(" ", s).strip()
    s = re.sub(r"^#+\s*", "", s)

    suffixes_to_strip: List[str] = list(_KNOWN_EXTENSIONS)
    if strip_suffixes:
        for suf in strip_suffixes:
            if suf and isinstance(suf, str):
                suffixes_to_strip.append(suf)

    def _strip_tails(val: str) -> str:
        cur = val.rstrip(" .").lstrip(" ")
        while cur:
            lower = cur.lower()
            changed = False
            for suf in suffixes_to_strip:
                suf_l = suf.lower()
                if suf_l and lower.endswith(suf_l):
                    cur = cur[: -len(suf)].rstrip(" .").lstrip(" ")
                    changed = True
                    break
            if not changed:
                break
        return cur.strip(" .")

    s = _strip_tails(s)
    s = re.sub(r"^#+\s*", "", s)
    s = _MULTISPACE_RE.sub(" ", s).strip(" .")

    if not s:
        return ""

    truncated = False
    if (max_len and max_len > 0 and len(s) > max_len) or (
        max_bytes and max_bytes > 0 and len(s.encode("utf-8")) > max_bytes
    ):
        truncated = True
        s = _truncate_smart(s, max_len=max_len, max_bytes=max_bytes)
        s = _fix_unbalanced_brackets(s, max_len=max_len, max_bytes=max_bytes)
        s = _strip_tails(s)
        s = _MULTISPACE_RE.sub(" ", s).strip(" .")
        if max_len and max_len > 0 and len(s) > max_len:
            s = s[:max_len].strip(" .")
        if max_bytes and max_bytes > 0 and len(s.encode("utf-8")) > max_bytes:
            s = s[: _char_cap_for_utf8_bytes(s, max_bytes)].strip(" .")
        if truncated:
            s = _fix_unbalanced_brackets(s, max_len=max_len, max_bytes=max_bytes)
            s = _MULTISPACE_RE.sub(" ", s).strip(" .")

    s = re.sub(r"^#+\s*", "", s).strip(" .")
    if not s or not any(ch.isalnum() for ch in s):
        return ""
    if _is_win_reserved_name(s):
        return ""
    return s


def derive_display_name(
    original_base: Optional[str],
    caption: Any,
    group_caption: Optional[str] = None,
    cfg: Optional[Union[NamingConfig, dict]] = None,
    chat_id: Any = None,
    chat_title: Optional[str] = None,
) -> str:
    """Full naming pipeline: per_chat check -> is_bad_name -> derive_title -> sanitize.

    Returns `original_base` (or "" if None) whenever naming is disabled,
    `original_base` is already a good name, or no usable title can be derived.
    """
    orig = "" if original_base is None else str(original_base)
    eff_cfg = resolve_chat_config(cfg, chat_id=chat_id, chat_title=chat_title)
    if not eff_cfg.enabled:
        return orig

    # If original_base is present and NOT a bad name, leave it untouched.
    if orig and not is_bad_name(orig, eff_cfg):
        return orig

    raw_title = derive_title(caption, group_caption, eff_cfg)
    if not raw_title:
        return orig

    cleaned = sanitize(
        raw_title,
        max_len=eff_cfg.max_len,
        strip_suffixes=eff_cfg.strip_suffixes,
        max_bytes=eff_cfg.max_bytes,
        strip_emoji=eff_cfg.strip_emoji,
    )
    if not cleaned:
        return orig

    # Guard idempotency: never rename a bad name into another bad name.
    if is_bad_name(cleaned, eff_cfg):
        return orig

    return cleaned
