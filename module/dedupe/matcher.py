"""Conservative media metadata extraction, normalization, and version matching.

Design rules:
- Pure stdlib (+ module.naming reuse), zero ffmpeg/ffprobe, zero file hashing.
- High-precision low-quality precheck: NEVER block on garbage names, empty titles,
  missing durations, different episodes, or distinct version tags (subtitled/uncensored/etc.).
- Supports video, document, audio, animation, photo, voice, video_note file_unique_id extraction.
"""

from __future__ import annotations

import os
import re
from difflib import SequenceMatcher
from typing import Any, Optional, Tuple

from module.dedupe.models import MediaCandidate, MediaIndexRecord
from module.naming import derive_display_name, derive_title, is_bad_name

_SUPPORTED_MEDIA_ATTRS: Tuple[str, ...] = (
    "video",
    "document",
    "audio",
    "animation",
    "photo",
    "voice",
    "video_note",
)

# Extensions stripped during normalization
_EXT_RE = re.compile(
    r"(?:\.(?:mp4|mkv|mov|avi|webm|flv|wmv|m4v|ts|mpg|mpeg|3gp|mp3|m4a|aac|flac|ogg|wav|opus|jpg|jpeg|png|gif|webp|pdf|zip|rar|7z|unknown))+$",
    re.IGNORECASE,
)

# Resolution patterns in filenames / captions
_RES_PATTERNS: Tuple[Tuple[re.Pattern, str, int], ...] = (
    (re.compile(r"(?<![A-Za-z0-9])(?:2160p|4k|uhd)(?![A-Za-z0-9])", re.IGNORECASE), "2160p", 2160),
    (re.compile(r"(?<![A-Za-z0-9])(?:1440p|2k|qhd)(?![A-Za-z0-9])", re.IGNORECASE), "1440p", 1440),
    (re.compile(r"(?<![A-Za-z0-9])(?:1080p|fhd|full\s*hd)(?![A-Za-z0-9])", re.IGNORECASE), "1080p", 1080),
    (re.compile(r"(?<![A-Za-z0-9])(?:720p|hd720)(?![A-Za-z0-9])", re.IGNORECASE), "720p", 720),
    (re.compile(r"(?<![A-Za-z0-9])(?:540p)(?![A-Za-z0-9])", re.IGNORECASE), "540p", 540),
    (re.compile(r"(?<![A-Za-z0-9])(?:480p|sd480)(?![A-Za-z0-9])", re.IGNORECASE), "480p", 480),
    (re.compile(r"(?<![A-Za-z0-9])(?:360p)(?![A-Za-z0-9])", re.IGNORECASE), "360p", 360),
)

# Code key patterns (e.g. SSIS-123, ABP-888, JDMY007, FC2-PPV-1234567)
_FC2_CODE_RE = re.compile(
    r"(?<![A-Za-z0-9])(FC2)[-_ ]?(?:PPV[-_ ]?)?(\d{5,8})(?![A-Za-z0-9])",
    re.IGNORECASE,
)
_STD_CODE_RE = re.compile(
    r"(?<![A-Za-z0-9])([A-Za-z]{2,6})[-_]?(\d{3,5})(?![A-Za-z0-9])",
    re.IGNORECASE,
)
_CODE_PREFIX_BLACKLIST = frozenset(
    {
        "MP4",
        "MKV",
        "MOV",
        "AVI",
        "FLV",
        "WMV",
        "M4V",
        "HEVC",
        "AVC",
        "H264",
        "H265",
        "X264",
        "X265",
        "AAC",
        "AC3",
        "DTS",
        "FPS",
        "HDR",
        "SDR",
        "WEB",
        "RIP",
        "VID",
        "IMG",
        "DSC",
        "PXL",
        "MOVI",
        "CLIP",
        "PART",
        "DISC",
        "VOL",
        "EP",
        "EPS",
        "CH",
        "NO",
        "ID",
        "TG",
        "HD",
        "SD",
        "FHD",
        "UHD",
        "BIT",
        "UTF",
        "HTTP",
        "HTTPS",
        "WWW",
        "COM",
        "NET",
        "ORG",
    }
)

# Episode key patterns
_S_E_RE = re.compile(r"(?<![A-Za-z0-9])S(\d{1,2})\s*E(\d{1,3})(?![A-Za-z0-9])", re.IGNORECASE)
_EP_RANGE_RE = re.compile(
    r"(?<![A-Za-z0-9])(?:EP|E)\s*(\d{1,3})\s*[-~]\s*(?:EP|E)?\s*(\d{1,3})(?![A-Za-z0-9])",
    re.IGNORECASE,
)
_EP_SINGLE_RE = re.compile(r"(?<![A-Za-z0-9])(?:EP|E)\s*(\d{1,3})(?![A-Za-z0-9])", re.IGNORECASE)
_CN_EP_RE = re.compile(r"第\s*(\d{1,3}|[一二三四五六七八九十百]+)\s*[集话話期部回卷]")
_PART_RE = re.compile(r"(?<![A-Za-z0-9])(?:PART|PT|CD|DISC)\s*[-_.]?\s*(\d{1,2})(?![A-Za-z0-9])", re.IGNORECASE)

# Version tags that indicate semantically distinct editions (must not be treated as identical quality dupes)
_VERSION_RULES: Tuple[Tuple[re.Pattern, str], ...] = (
    (re.compile(r"(?:无码|無碼|uncensored|破解|步兵|流出|leaked?)", re.IGNORECASE), "uncensored"),
    (re.compile(r"(?:中字|中文字幕|字幕版|硬字幕|双语字幕|chinese\s*sub|chs|cht|[-_\s]c(?![A-Za-z0-9]))", re.IGNORECASE), "sub"),
    (re.compile(r"(?:导演剪辑|導演剪輯|director'?s?\s*cut|加长版|未删减|uncut)", re.IGNORECASE), "director_cut"),
    (re.compile(r"(?:预告|預告|trailer|preview|sample|试看|試看|片段|剪辑版|精简版)", re.IGNORECASE), "preview"),
    (re.compile(r"(?<![A-Za-z0-9])(?:vr|3d\s*sbs|180deg|360deg)(?![A-Za-z0-9])", re.IGNORECASE), "vr"),
    (re.compile(r"(?:60\s*fps|120\s*fps|高帧率)", re.IGNORECASE), "hfr"),
    (re.compile(r"(?:ai修复|ai\s*upscale|remaster|重制版)", re.IGNORECASE), "remaster"),
)

# Noise tokens stripped when normalizing title
_TITLE_NOISE_RE = re.compile(
    r"(?:2160p|1440p|1080p|720p|540p|480p|360p|4k|2k|uhd|fhd|hd|sd|"
    r"h\.?264|h\.?265|x264|x265|hevc|avc|av1|aac|flac|mp3|web-?dl|webrip|bluray|bdrip|dvdrip|"
    r"60fps|30fps|10bit|8bit|hdr|sdr|完整版|高清|超清|原画|蓝光|无水印)",
    re.IGNORECASE,
)
_URL_RE = re.compile(r"(?:https?://\S+|t\.me/\S+|www\.\S+)", re.IGNORECASE)
_MENTION_RE = re.compile(r"(?:TG\s*)?@\w+", re.IGNORECASE)
_PUNCT_RE = re.compile(r"[\s\-_.,:;!！?？/\\|｜()（）\[\]【】《》<>\"'`~+·•#@]+")

_CN_DIGIT_MAP = {
    "零": 0, "一": 1, "二": 2, "两": 2, "三": 3, "四": 4,
    "五": 5, "六": 6, "七": 7, "八": 8, "九": 9,
}


def _cn_to_int(text: str) -> Optional[int]:
    if not text:
        return None
    if text.isdigit():
        return int(text)
    if text == "十":
        return 10
    total = 0
    if "百" in text:
        parts = text.split("百", 1)
        h = _CN_DIGIT_MAP.get(parts[0], 1 if parts[0] == "" else None)
        if h is None:
            return None
        total += h * 100
        text = parts[1]
    if "十" in text:
        parts = text.split("十", 1)
        t = _CN_DIGIT_MAP.get(parts[0], 1 if parts[0] == "" else None)
        if t is None:
            return None
        total += t * 10
        text = parts[1]
    if text:
        u = _CN_DIGIT_MAP.get(text)
        if u is None:
            return None
        total += u
    return total if total > 0 else None


def extract_code_key(*texts: Optional[str]) -> str:
    """Extract normalized release/catalogue code (e.g. 'SSIS-123', 'FC2-PPV-1234567')."""
    for raw in texts:
        if not raw:
            continue
        s = str(raw)
        m_fc2 = _FC2_CODE_RE.search(s)
        if m_fc2:
            return f"FC2-PPV-{m_fc2.group(2)}"
        for m in _STD_CODE_RE.finditer(s):
            prefix = m.group(1).upper()
            num = m.group(2)
            if prefix in _CODE_PREFIX_BLACKLIST:
                continue
            # Avoid matching S01E02 or dates like 202601
            if prefix == "S" or (prefix == "E" and len(num) <= 3):
                continue
            return f"{prefix}-{num}"
    return ""


def extract_episode_key(*texts: Optional[str]) -> str:
    """Extract canonical episode/part identifier (e.g. 'S01E02', 'EP03', 'EP01-03', 'PART2')."""
    for raw in texts:
        if not raw:
            continue
        s = str(raw)
        m = _S_E_RE.search(s)
        if m:
            return f"S{int(m.group(1)):02d}E{int(m.group(2)):02d}"
        m = _EP_RANGE_RE.search(s)
        if m:
            return f"EP{int(m.group(1)):02d}-{int(m.group(2)):02d}"
        m = _EP_SINGLE_RE.search(s)
        if m:
            return f"EP{int(m.group(1)):02d}"
        m = _CN_EP_RE.search(s)
        if m:
            n = _cn_to_int(m.group(1))
            if n is not None:
                return f"EP{n:02d}"
        m = _PART_RE.search(s)
        if m:
            return f"PART{int(m.group(1))}"
    return ""


def resolution_tier_from_dims(width: int = 0, height: int = 0, resolution_tag: str = "") -> int:
    """Return canonical numeric resolution tier (e.g. 2160, 1440, 1080, 720, 480, 360, or 0 if unknown)."""
    w = int(width or 0)
    h = int(height or 0)
    if w > 0 and h > 0:
        short_side = min(w, h)
        if short_side >= 2100:
            return 2160
        if short_side >= 1400:
            return 1440
        if short_side >= 1000:
            return 1080
        if short_side >= 700:
            return 720
        if short_side >= 520:
            return 540
        if short_side >= 460:
            return 480
        if short_side >= 340:
            return 360
        return short_side
    tag = str(resolution_tag or "").strip().lower()
    if tag:
        m = re.match(r"^(\d{3,4})p$", tag)
        if m:
            return int(m.group(1))
    return 0


def extract_resolution_tag(*texts: Optional[str], width: int = 0, height: int = 0) -> str:
    """Determine canonical resolution tag from dimensions first, then text hints."""
    w = int(width or 0)
    h = int(height or 0)
    if w > 0 and h > 0:
        tier = resolution_tier_from_dims(w, h)
        if tier > 0:
            return f"{tier}p"
    for raw in texts:
        if not raw:
            continue
        s = str(raw)
        for pat, tag, _tier in _RES_PATTERNS:
            if pat.search(s):
                return tag
    return ""


def extract_version_tag(*texts: Optional[str]) -> str:
    """Extract sorted, comma-joined semantic version qualifiers (e.g. 'sub,uncensored')."""
    tags = []
    seen = set()
    for raw in texts:
        if not raw:
            continue
        s = str(raw)
        for pat, label in _VERSION_RULES:
            if label not in seen and pat.search(s):
                seen.add(label)
                tags.append(label)
    if not tags:
        return ""
    return ",".join(sorted(tags))


def normalize_title(text: Optional[str]) -> str:
    """Normalize a title/filename stem for conservative matching.

    Returns '' for garbage/bad names or overly short strings so bad names can never
    trigger false-positive duplicate blocking.
    """
    if not text:
        return ""
    s = os.path.basename(str(text).strip())
    s = _EXT_RE.sub("", s).strip()
    if not s or is_bad_name(s):
        return ""
    s = _URL_RE.sub(" ", s)
    s = _MENTION_RE.sub(" ", s)
    s = _TITLE_NOISE_RE.sub(" ", s)
    # Remove leading message_id prefix like "12345 - title"
    s = re.sub(r"^\d{1,9}\s*[-_]\s*", "", s)
    s = _PUNCT_RE.sub(" ", s).strip().lower()
    if not s or is_bad_name(s):
        return ""
    compact = s.replace(" ", "")
    cjk_count = sum(1 for ch in compact if "\u4e00" <= ch <= "\u9fff")
    alnum_count = sum(1 for ch in compact if ch.isalnum())
    # Require meaningful content: either >= 4 CJK chars or >= 6 total alnum chars
    if cjk_count < 4 and alnum_count < 6:
        return ""
    # Reject pure digits after stripping
    if compact.isdigit():
        return ""
    return s


def extract_media_object(message: Any) -> Tuple[Optional[Any], str]:
    """Extract the primary downloadable media object and its media_type name from a Pyrogram message."""
    if message is None:
        return None, ""
    for attr in _SUPPORTED_MEDIA_ATTRS:
        obj = getattr(message, attr, None)
        if obj is not None:
            return obj, attr
    return None, ""


def extract_file_unique_id(message: Any, media_obj: Any = None) -> str:
    """Persistently extract Telegram file_unique_id from video/document/audio/animation/photo/etc."""
    obj = media_obj
    if obj is None and message is not None:
        obj, _ = extract_media_object(message)
    if obj is None:
        return ""
    uid = getattr(obj, "file_unique_id", None)
    if uid:
        return str(uid).strip()
    return ""


def extract_media_candidate(
    message: Any,
    *,
    app: Any = None,
    chat_id: Any = None,
    chat_title: str = "",
    media_obj: Any = None,
    media_type: str = "",
    rel_path: str = "",
    task_id: Optional[int] = None,
    display_id: str = "",
    source_link: str = "",
) -> Optional[MediaCandidate]:
    """Extract a complete MediaCandidate from a Telegram message without touching disk or ffmpeg."""
    if media_obj is None:
        media_obj, detected_type = extract_media_object(message)
        if not media_type:
            media_type = detected_type
    if media_obj is None:
        return None

    msg_chat = getattr(message, "chat", None)
    eff_chat_id = chat_id if chat_id not in (None, "") else getattr(msg_chat, "id", 0)
    try:
        eff_chat_id_int = int(eff_chat_id or 0)
    except (TypeError, ValueError):
        eff_chat_id_int = 0

    eff_msg_id = getattr(message, "id", None)
    try:
        eff_msg_id_int = int(eff_msg_id) if eff_msg_id is not None else None
    except (TypeError, ValueError):
        eff_msg_id_int = None

    eff_title = (
        str(chat_title or "").strip()
        or str(getattr(msg_chat, "title", None) or getattr(msg_chat, "first_name", None) or "").strip()
    )

    file_unique_id = extract_file_unique_id(message, media_obj)
    raw_file_name = str(getattr(media_obj, "file_name", None) or "").strip()
    file_size = int(getattr(media_obj, "file_size", 0) or 0)
    duration_sec = int(getattr(media_obj, "duration", 0) or 0)
    width = int(getattr(media_obj, "width", 0) or 0)
    height = int(getattr(media_obj, "height", 0) or 0)

    raw_caption = getattr(message, "caption", None)
    group_caption = None
    mgid = getattr(message, "media_group_id", None)
    if app is not None and mgid:
        if raw_caption and hasattr(app, "set_raw_caption_name"):
            try:
                app.set_raw_caption_name(eff_chat_id_int, mgid, str(raw_caption))
            except Exception:
                pass
        if not raw_caption and hasattr(app, "get_raw_caption_name"):
            try:
                group_caption = app.get_raw_caption_name(eff_chat_id_int, mgid)
            except Exception:
                group_caption = None
        if not group_caption and not raw_caption and hasattr(app, "get_caption_name"):
            try:
                group_caption = app.get_caption_name(eff_chat_id_int, mgid)
            except Exception:
                group_caption = None

    naming_cfg = getattr(app, "naming", None) if app is not None else None
    orig_stem = _EXT_RE.sub("", os.path.basename(raw_file_name)).strip() if raw_file_name else ""

    derived_title = ""
    if media_type != "photo":
        derived_title = derive_display_name(
            orig_stem or None,
            raw_caption,
            group_caption,
            cfg=naming_cfg,
            chat_id=eff_chat_id_int,
            chat_title=eff_title,
        )
        if not derived_title:
            derived_title = derive_title(raw_caption, group_caption, cfg=naming_cfg) or orig_stem
    else:
        derived_title = orig_stem or file_unique_id

    text_sources = (raw_file_name, derived_title, str(raw_caption or ""), str(group_caption or ""))
    code_key = extract_code_key(*text_sources)
    episode_key = extract_episode_key(*text_sources)
    resolution_tag = extract_resolution_tag(*text_sources, width=width, height=height)
    version_tag = extract_version_tag(*text_sources)
    normalized_title = normalize_title(derived_title) or normalize_title(orig_stem)

    if not raw_file_name and derived_title:
        raw_file_name = derived_title

    return MediaCandidate(
        chat_id=eff_chat_id_int,
        message_id=eff_msg_id_int,
        chat_title=eff_title,
        media_type=str(media_type or ""),
        file_unique_id=file_unique_id,
        raw_file_name=raw_file_name,
        derived_title=derived_title,
        normalized_title=normalized_title,
        code_key=code_key,
        episode_key=episode_key,
        resolution_tag=resolution_tag,
        version_tag=version_tag,
        file_size=file_size,
        duration_sec=duration_sec,
        width=width,
        height=height,
        rel_path=str(rel_path or ""),
        partial_hash_key="",  # Phase 1: 0 new hashing
        task_id=task_id,
        display_id=str(display_id or ""),
        source_link=str(source_link or ""),
    )


_DISPLAY_EXT_RE = re.compile(r"^\.[A-Za-z0-9]{1,8}$")


def resolve_candidate_display_name(candidate: Optional[MediaCandidate]) -> str:
    """Resolve user-facing display file name from a MediaCandidate.

    Prefers `derived_title` (from `module.naming`) over `raw_file_name`, preserving
    the original file extension when available so good names keep their exact
    filename and renamed bad names match `_get_media_meta()`. Falls back to
    `raw_file_name` when `derived_title` is empty.
    """
    if candidate is None:
        return ""
    derived = str(getattr(candidate, "derived_title", "") or "").strip()
    raw = str(getattr(candidate, "raw_file_name", "") or "").strip()
    if not derived:
        return raw
    if raw:
        raw_base = os.path.basename(raw)
        _, ext = os.path.splitext(raw_base)
        if (
            ext
            and _DISPLAY_EXT_RE.match(ext)
            and not derived.lower().endswith(ext.lower())
        ):
            return f"{derived}{ext}"
    return derived


def _titles_high_confidence_match(norm_a: str, norm_b: str) -> bool:
    if not norm_a or not norm_b:
        return False
    if norm_a == norm_b:
        return True
    # Guard against short-string false positives
    min_len = min(len(norm_a.replace(" ", "")), len(norm_b.replace(" ", "")))
    if min_len < 6:
        return False
    ratio = SequenceMatcher(None, norm_a, norm_b).ratio()
    return ratio >= 0.90


def evaluate_version_match(
    candidate: MediaCandidate,
    existing: MediaIndexRecord,
    *,
    min_size_bytes: int = 10 * 1024 * 1024,
) -> Tuple[str, str]:
    """Conservatively compare `candidate` against an active `existing` MediaIndexRecord.

    Returns (outcome, detail) where outcome is one of:
      - "none"              : not a high-confidence match (ALLOW)
      - "duplicate_version" : existing is clearly higher or equal quality (candidate is lower/equal)
      - "upgrade_candidate" : candidate is clearly higher quality (ALLOW + register upgrade candidate)
    """
    if existing.status != "active":
        return "none", ""

    # Only compare video / video-like documents / animations with valid size & duration
    if candidate.media_type in ("photo", "voice"):
        return "none", ""
    if existing.media_type in ("photo", "voice"):
        return "none", ""

    # Never match exact same (chat_id, message_id) as version dup unless file_unique_id already caught it
    if (
        candidate.chat_id
        and existing.chat_id == candidate.chat_id
        and candidate.message_id is not None
        and existing.message_id == candidate.message_id
    ):
        return "none", ""

    cand_size = int(candidate.file_size or 0)
    ex_size = int(existing.file_size or 0)
    cand_dur = int(candidate.duration_sec or 0)
    ex_dur = int(existing.duration_sec or 0)

    # Size threshold: at least one side must meet min_size_bytes (and both must have positive size)
    if cand_size <= 0 or ex_size <= 0:
        return "none", ""
    if max(cand_size, ex_size) < min_size_bytes:
        return "none", ""

    # Duration is mandatory for conservative low-quality / version matching
    if cand_dur <= 0 or ex_dur <= 0:
        return "none", ""
    dur_tol = max(3, int(min(cand_dur, ex_dur) * 0.02))
    if abs(cand_dur - ex_dur) > dur_tol:
        return "none", ""

    # Episode safety guard: different episodes or one-sided episode tag must NEVER match
    if candidate.episode_key or existing.episode_key:
        if candidate.episode_key != existing.episode_key:
            return "none", ""

    # Version qualifier safety guard: e.g. subtitled vs raw, uncensored vs censored, preview vs full
    if candidate.version_tag != existing.version_tag:
        return "none", ""

    # Identity verification (HIGH confidence required; never rely on garbage/missing names)
    identity_reason = ""
    if candidate.code_key and existing.code_key:
        if candidate.code_key != existing.code_key:
            return "none", ""
        identity_reason = f"code={candidate.code_key}"
    elif candidate.code_key != existing.code_key:
        # One has a code_key and the other does not: require very strong normalized_title match
        if not _titles_high_confidence_match(candidate.normalized_title, existing.normalized_title):
            return "none", ""
        identity_reason = "title_exact_with_duration"
    else:
        # Neither has code_key -> require non-empty high-confidence normalized_title match
        if not _titles_high_confidence_match(candidate.normalized_title, existing.normalized_title):
            return "none", ""
        identity_reason = "title_match"

    # Resolution & bitrate quality comparison
    cand_tier = resolution_tier_from_dims(candidate.width, candidate.height, candidate.resolution_tag)
    ex_tier = resolution_tier_from_dims(existing.width, existing.height, existing.resolution_tag)

    # Require known resolution on both sides OR exact same file_size + duration
    same_exact_size = cand_size == ex_size
    if cand_tier <= 0 or ex_tier <= 0:
        if same_exact_size and abs(cand_dur - ex_dur) <= 2:
            return "duplicate_version", f"{identity_reason}+exact_size+duration"
        return "none", ""

    cand_bitrate = cand_size / max(1, cand_dur)
    ex_bitrate = ex_size / max(1, ex_dur)

    # Case 1: Candidate is clearly HIGHER quality -> upgrade_candidate (ALLOW + record candidate)
    if (
        (cand_tier > ex_tier and cand_size >= int(ex_size * 1.15))
        or (cand_tier >= ex_tier and cand_size >= int(ex_size * 1.50) and cand_bitrate >= ex_bitrate * 1.45)
    ):
        return (
            "upgrade_candidate",
            f"{identity_reason} ({ex_tier}p->{cand_tier}p, {ex_size}->{cand_size})",
        )

    # Case 2: Existing is clearly HIGHER resolution and not significantly smaller -> duplicate_version
    if ex_tier > cand_tier and ex_size >= int(cand_size * 0.90):
        return (
            "duplicate_version",
            f"{identity_reason} (existing {ex_tier}p > incoming {cand_tier}p)",
        )

    # Case 3: Same resolution tier and incoming size/bitrate is <= existing (within 5%) -> duplicate_version
    if ex_tier == cand_tier and cand_size <= int(ex_size * 1.05):
        return (
            "duplicate_version",
            f"{identity_reason} (same {cand_tier}p, size {cand_size} <= {ex_size})",
        )

    return "none", ""
