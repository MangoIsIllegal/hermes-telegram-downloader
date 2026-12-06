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
from typing import Any, Iterable, List, Optional, Sequence, Set, Tuple, Union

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

# Built-in bad-filename patterns (all matched case-insensitively on stem without ext).
DEFAULT_BAD_NAME_PATTERNS: Tuple[str, ...] = (
    # 1. Pure Chinese month-day date, e.g. 11月25日 / 11月25日(5) / 12月5日 (1)(9)
    r"^\d{1,2}月\d{1,2}日(?:\s*[（(]\d+[)）])*$",
    # 2. Pure digits, e.g. 1 / 003 / 123456
    r"^\d{1,6}$",
    # 3. Camera / phone capture names, e.g. IMG_6271 / VID_20260724_100023_536
    r"^(?:IMG|VID|VIDEO|PXL|DSC)[_-]?\d+",
    # 4. UUID (with optional duplicate index suffix)
    r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}(?:\s*\(\d+\))?$",
    # 5. Platform exporter prefix vdownload_
    r"^vdownload_",
    # 6. Numeric id + resolution suffix, e.g. 409455-2160p
    r"^\d{4,6}-\d{3,4}p$",
    # 7. Telegram channel dump pattern, e.g. TG@guoman18 (32) or VAM国漫精品收藏 TG@guoman18 (32)
    r"^(?:.*\s)?TG@\S+\s*\(\d+\)$",
    # 8. Long alphanumeric hash without spaces/separators (>=20 chars)
    r"^[A-Za-z0-9]{20,}$",
)

_COMPILED_DEFAULT_BAD_PATTERNS: Tuple[re.Pattern, ...] = tuple(
    re.compile(p, re.IGNORECASE) for p in DEFAULT_BAD_NAME_PATTERNS
)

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

# Cleaning regexes for first-line fallback
_URL_RE = re.compile(r"(?:https?://\S+|t\.me/\S+|www\.\S+)", re.IGNORECASE)
_MENTION_RE = re.compile(r"(?:TG\s*)?@\w+", re.IGNORECASE)
_LEADING_LABEL_RE = re.compile(
    r"^(?:关键词|关键字|标签|TAG|TAGS|简介|说明)\s*[:：]\s*",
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
    r"永久|地址|防走丢|不迷路|机器人|导航|订阅|精品收录|请)",
    re.IGNORECASE,
)

_ILLEGAL_CHARS_RE = re.compile(r'[\\/:*?"<>|\x00-\x1f\x7f]')
_MULTISPACE_RE = re.compile(r"\s+")
_BREAK_CHARS = set(" \t，。、；,;：:|｜—-）)】]》")
_KEEP_CLOSING_BREAK_CHARS = set("）)】]》")
_TRAILING_TRIM_CHARS = " .，、；,;：:-—_([（【《·•!！?？~+"


@dataclass
class NamingConfig:
    """Configuration for bad-filename auto-naming."""

    enabled: bool = True
    max_len: int = 80
    bad_name_patterns: List[str] = field(default_factory=list)
    strip_tags: List[str] = field(default_factory=list)
    strip_suffixes: List[str] = field(default_factory=list)
    per_chat: List[dict] = field(default_factory=list)

    @classmethod
    def from_dict(cls, data: Optional[dict]) -> "NamingConfig":
        """Build NamingConfig from a YAML/dict section with safe defaults."""
        if isinstance(data, cls):
            return data
        if not isinstance(data, dict):
            return cls()

        enabled = data.get("enabled", True)
        if not isinstance(enabled, bool):
            enabled = bool(enabled)

        raw_max_len = data.get("max_len", 80)
        try:
            max_len = max(8, int(raw_max_len))
        except (TypeError, ValueError):
            max_len = 80

        def _str_list(val: Any) -> List[str]:
            if isinstance(val, (list, tuple)):
                return [str(x).strip() for x in val if x is not None and str(x).strip()]
            return []

        per_chat_raw = data.get("per_chat")
        per_chat: List[dict] = []
        if isinstance(per_chat_raw, list):
            for entry in per_chat_raw:
                if isinstance(entry, dict) and entry.get("match") is not None:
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
    bad_patterns = list(base.bad_name_patterns)
    strip_tags = list(base.strip_tags)
    strip_suffixes = list(base.strip_suffixes)

    for rule in base.per_chat:
        if not isinstance(rule, dict):
            continue
        match_val = str(rule.get("match", "")).strip()
        if not match_val:
            continue
        matched = False
        if cid_str and match_val == cid_str:
            matched = True
        elif title_lower and match_val.lower() in title_lower:
            matched = True

        if not matched:
            continue

        if "enabled" in rule:
            enabled = bool(rule["enabled"])
        if "max_len" in rule:
            try:
                max_len = max(8, int(rule["max_len"]))
            except (TypeError, ValueError):
                pass
        if isinstance(rule.get("bad_name_patterns"), (list, tuple)):
            bad_patterns.extend(
                str(x).strip()
                for x in rule["bad_name_patterns"]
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
    )


def _strip_known_extension(name: str) -> str:
    """Strip one or more known media extensions from the end of a filename."""
    s = os.path.basename(name.strip())
    while True:
        lower = s.lower()
        stripped = False
        for ext in _KNOWN_EXTENSIONS:
            if lower.endswith(ext) and len(s) > len(ext):
                s = s[: -len(ext)]
                stripped = True
                break
        if not stripped:
            break
    return s.strip()


def is_bad_name(base: Optional[str], cfg: Optional[Union[NamingConfig, dict]] = None) -> bool:
    """Return True if `base` (stem or filename) matches a bad-filename pattern.

    Supports all 8 built-in patterns plus extra regexes from `cfg.bad_name_patterns`,
    evaluated case-insensitively.
    """
    if not base or not isinstance(base, str):
        return False
    stem = _strip_known_extension(base)
    if not stem:
        return False

    for pat in _COMPILED_DEFAULT_BAD_PATTERNS:
        if pat.search(stem):
            return True

    conf = _coerce_config(cfg)
    for raw_pat in conf.bad_name_patterns:
        if not raw_pat:
            continue
        try:
            if re.search(raw_pat, stem, re.IGNORECASE):
                return True
        except re.error:
            continue
    return False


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


def _first_non_empty_line(text: str) -> str:
    for line in text.splitlines():
        s = line.strip()
        if s:
            return s
    return ""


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


def _clean_first_line(line: str, blacklist: Set[str]) -> str:
    """Clean first line by removing emoji, URLs, mentions, blacklisted tags, and ad tails."""
    s = line
    s = _URL_RE.sub(" ", s)
    s = _MENTION_RE.sub(" ", s)

    # Remove blacklisted #tags completely; unwrap leading '#' on remaining words
    def _replace_tag(m: re.Match) -> str:
        t = m.group(1)
        norm = _norm_tag(t)
        compact = t.strip().lower().replace(" ", "")
        if norm in blacklist or compact in blacklist:
            return " "
        return t

    s = _HASH_TAG_RE.sub(_replace_tag, s)
    s = _BRACKET_AD_RE.sub(" ", s)
    s = _strip_emoji(s)
    s = _LEADING_LABEL_RE.sub("", s.strip())

    # If pipe separator exists (e.g. "Title | Patreon 精品收录"), prefer left segment when usable
    if "|" in s or "｜" in s:
        left = re.split(r"[|｜]", s, maxsplit=1)[0].strip()
        if left:
            s = left

    s = _TRAILING_AD_RE.sub(" ", s)
    s = _MULTISPACE_RE.sub(" ", s).strip()
    s = s.strip(" .·•-—_=+~|｜:：,，。;；!！?？#()（）[]【】")
    s = _MULTISPACE_RE.sub(" ", s).strip()
    if not s:
        return ""

    # Reject if removing common promo/ad filler words leaves almost nothing
    non_ad = _AD_ONLY_WORD_RE.sub("", s)
    non_ad = re.sub(r"[\W_]+", "", non_ad)
    if len(non_ad) < 2:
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
      (c) `作品名称:` / `名称:` / `标题:` (cutting before `|` or line end)
      (d) Most specific `#tag` on the first line after filtering blacklisted generic tags
      (e) Cleaned first line (no emoji/URL/@mention/ad tails), accepted if length >= 4
    Returns "" if all rules fail.
    """
    text = _extract_caption_text(message, fallback_caption)
    if not text:
        return ""

    conf = _coerce_config(cfg)
    blacklist = _build_blacklist(conf)

    # (b) #《title》 + optional EP token in same paragraph/line
    m_book = _BOOK_TITLE_RE.search(text)
    if m_book:
        title_core = m_book.group(1).strip()
        if title_core:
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

    # (c) 作品名称： / 名称： / 标题：
    m_label = _LABELED_TITLE_RE.search(text)
    if m_label:
        raw_val = m_label.group(1).strip()
        raw_val = re.split(r"\s*[|｜]\s*", raw_val, maxsplit=1)[0].strip()
        raw_val = _URL_RE.sub(" ", raw_val)
        raw_val = _MENTION_RE.sub(" ", raw_val)
        raw_val = _BRACKET_AD_RE.sub(" ", raw_val)
        raw_val = _strip_emoji(raw_val)
        raw_val = _MULTISPACE_RE.sub(" ", raw_val).strip()
        if raw_val:
            return raw_val

    first_line = _first_non_empty_line(text)
    if not first_line:
        return ""

    # (d) First-line #tags, filtering blacklisted generic tags
    raw_tags = _HASH_TAG_RE.findall(first_line)
    if raw_tags:
        kept_tags: List[str] = []
        ep_tags: List[str] = []
        seen_lower: Set[str] = set()
        for tag in raw_tags:
            t = tag.strip()
            if not t:
                continue
            norm = _norm_tag(t)
            compact = t.lower().replace(" ", "")
            if norm in blacklist or compact in blacklist:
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
                    if cjk.match(best_tag) and cjk.match(second) and len(best_tag) + len(second) + 1 <= 12:
                        pair = [t for t in kept_tags if t in (best_tag, second)]
                        chosen = " ".join(pair[:2])

            if ep_tags:
                ep = ep_tags[0]
                if ep.lower() not in chosen.lower():
                    chosen = f"{chosen} {ep}"
            return chosen

        # If the first line consisted solely of blacklisted #tags, do not fall back to them in (e)
        non_tag_remainder = _HASH_TAG_RE.sub(" ", first_line)
        non_tag_remainder = _URL_RE.sub(" ", non_tag_remainder)
        non_tag_remainder = _MENTION_RE.sub(" ", non_tag_remainder)
        non_tag_remainder = _strip_emoji(non_tag_remainder).strip(" .·•-—_:：,，。;；!！?？")
        if len(non_tag_remainder) < 4:
            return ""

    # (e) Clean first line and require length >= 4
    cleaned_line = _clean_first_line(first_line, blacklist)
    if len(cleaned_line) >= 4:
        return cleaned_line

    return ""


def _truncate_smart(text: str, max_len: int) -> str:
    """Truncate text to <= max_len, preferring punctuation/space boundaries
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


def sanitize(
    name: Optional[str],
    max_len: int = 80,
    strip_suffixes: Optional[Sequence[str]] = None,
) -> str:
    """Sanitize a derived title into a safe filename stem.

    - Replaces illegal filesystem chars (\\/:*?"<>| and control chars) with spaces
    - Collapses whitespace
    - Strips leading `#` prefixes and leading/trailing dots & spaces
    - Strips trailing duplicate extensions (`.mp4`, etc.) and optional custom suffixes
    - Truncates cleanly to `max_len` without splitting English words
    - Returns "" if nothing usable remains
    """
    if not name or not isinstance(name, str):
        return ""

    s = _ILLEGAL_CHARS_RE.sub(" ", name)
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

    if max_len and max_len > 0 and len(s) > max_len:
        s = _truncate_smart(s, max_len)
        s = _strip_tails(s)
        s = _MULTISPACE_RE.sub(" ", s).strip(" .")
        if len(s) > max_len:
            s = s[:max_len].strip(" .")

    s = re.sub(r"^#+\s*", "", s).strip(" .")
    if not s or all(ch in " ._-" for ch in s):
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
    )
    if not cleaned:
        return orig

    # Guard idempotency: never rename a bad name into another bad name.
    if is_bad_name(cleaned, eff_cfg):
        return orig

    return cleaned
