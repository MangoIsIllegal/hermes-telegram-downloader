"""util format"""

import math
import os
import re
import unicodedata
from dataclasses import dataclass
from datetime import datetime
from typing import Optional, Union
from urllib.parse import parse_qs, urlparse


@dataclass
class Link:
    """Telegram Link"""

    group_id: Union[str, int, None] = None
    post_id: Optional[int] = None
    comment_id: Optional[int] = None
    topic_id: Optional[int] = None


def format_byte(size: float, dot=2):
    """format byte"""

    # pylint: disable = R0912
    if 0 <= size < 1:
        human_size = str(round(size / 0.125, dot)) + "b"
    elif 1 <= size < 1024:
        human_size = str(round(size, dot)) + "B"
    elif math.pow(1024, 1) <= size < math.pow(1024, 2):
        human_size = str(round(size / math.pow(1024, 1), dot)) + "KB"
    elif math.pow(1024, 2) <= size < math.pow(1024, 3):
        human_size = str(round(size / math.pow(1024, 2), dot)) + "MB"
    elif math.pow(1024, 3) <= size < math.pow(1024, 4):
        human_size = str(round(size / math.pow(1024, 3), dot)) + "GB"
    elif math.pow(1024, 4) <= size < math.pow(1024, 5):
        human_size = str(round(size / math.pow(1024, 4), dot)) + "TB"
    elif math.pow(1024, 5) <= size < math.pow(1024, 6):
        human_size = str(round(size / math.pow(1024, 5), dot)) + "PB"
    elif math.pow(1024, 6) <= size < math.pow(1024, 7):
        human_size = str(round(size / math.pow(1024, 6), dot)) + "EB"
    elif math.pow(1024, 7) <= size < math.pow(1024, 8):
        human_size = str(round(size / math.pow(1024, 7), dot)) + "ZB"
    elif math.pow(1024, 8) <= size < math.pow(1024, 9):
        human_size = str(round(size / math.pow(1024, 8), dot)) + "YB"
    elif math.pow(1024, 9) <= size < math.pow(1024, 10):
        human_size = str(round(size / math.pow(1024, 9), dot)) + "BB"
    elif math.pow(1024, 10) <= size < math.pow(1024, 11):
        human_size = str(round(size / math.pow(1024, 10), dot)) + "NB"
    elif math.pow(1024, 11) <= size < math.pow(1024, 12):
        human_size = str(round(size / math.pow(1024, 11), dot)) + "DB"
    elif math.pow(1024, 12) <= size:
        human_size = str(round(size / math.pow(1024, 12), dot)) + "CB"
    else:
        raise ValueError(
            f'format_byte() takes number than or equal to 0, " \
            " but less than 0 given. {size}'
        )
    return human_size


class SearchDateTimeResult:
    """search result for datetime"""

    def __init__(
        self,
        value: str = "",
        right_str: str = "",
        left_str: str = "",
        match: bool = False,
    ):
        self.value = value
        self.right_str = right_str
        self.left_str = left_str
        self.match = match


def get_date_time(text: str, fmt: str) -> SearchDateTimeResult:
    """Get first of date time,and split two part

    Parameters
    ----------
    text: str
        ready to search text

    Returns
    -------
    SearchDateTimeResult

    """
    res = SearchDateTimeResult()
    search_text = re.sub(r"\s+", " ", text)
    regex_list = [
        # 2013.8.15 22:46:21
        r"\d{4}[-/\.]{1}\d{1,2}[-/\.]{1}\d{1,2}[ ]{1,}\d{1,2}:\d{1,2}:\d{1,2}",
        # "2013.8.15 22:46"
        r"\d{4}[-/\.]{1}\d{1,2}[-/\.]{1}\d{1,2}[ ]{1,}\d{1,2}:\d{1,2}",
        # "2014.5.11"
        r"\d{4}[-/\.]{1}\d{1,2}[-/\.]{1}\d{1,2}",
        # "2014.5"
        r"\d{4}[-/\.]{1}\d{1,2}",
    ]

    format_list = [
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%d %H:%M",
        "%Y-%m-%d",
        "%Y-%m",
    ]

    for i, value in enumerate(regex_list):
        search_res = re.search(value, search_text)
        if search_res:
            time_str = search_res.group(0)
            try:
                res.value = datetime.strptime(
                    time_str.replace("/", "-").replace(".", "-").strip(), format_list[i]
                ).strftime(fmt)
            except Exception:
                break
            if search_res.start() != 0:
                res.left_str = search_text[0 : search_res.start()]
            if search_res.end() + 1 <= len(search_text):
                res.right_str = search_text[search_res.end() :]
            res.match = True
            return res

    return res


def replace_date_time(text: str, fmt: str = "%Y-%m-%d %H:%M:%S") -> str:
    """Replace text all datetime to the right fmt

    Parameters
    ----------
    text: str
        ready to search text

    fmt: str
        the right datetime format

    Returns
    -------
    str
        The right format datetime str

    """

    if not text:
        return text
    res_str = ""
    res = get_date_time(text, fmt)
    if not res.match:
        return text
    if res.left_str:
        res_str += replace_date_time(res.left_str, fmt)
    res_str += res.value
    if res.right_str:
        res_str += replace_date_time(res.right_str, fmt)

    return res_str


_BYTE_UNIT = ["B", "KB", "MB", "GB", "TB"]


def get_byte_from_str(byte_str: str) -> Optional[int]:
    """Get byte from str

    Parameters
    ----------
    byte_str: str
        Include byte str

    Returns
    -------
    int
        Byte
    """
    search_res = re.match(r"(\d{1,})(B|KB|MB|GB|TB)", byte_str)
    if search_res:
        unit_str = search_res.group(2)
        unit: int = 1
        for it in _BYTE_UNIT:
            if it == unit_str:
                break
            unit *= 1024

        return int(search_res.group(1)) * unit

    return None


def truncate_filename(path: str, limit: int = 230) -> str:
    """Truncate filename to the max len.

    Parameters
    ----------
    path: str
        File name path

    limit: int
        limit file name len(utf-8 byte)

    Returns
    -------
    str
        if file name len more than limit then return truncate filename or return filename

    """
    p, f = os.path.split(os.path.normpath(path))
    f, e = os.path.splitext(f)
    f_max = limit - len(e.encode("utf-8"))
    f = unicodedata.normalize("NFC", f)
    f_trunc = f.encode()[:f_max].decode("utf-8", errors="ignore")
    return os.path.join(p, f_trunc + e)


def extract_info_from_link(link: str) -> Link:
    """Extract info from link"""
    if link in ("me", "self"):
        return Link(group_id=link)

    try:
        u = urlparse(link)
        paths = [p for p in u.path.split("/") if p]
        query = parse_qs(u.query)
    except ValueError:
        return Link()

    result = Link()

    if "comment" in query:
        result.group_id = paths[0]
        result.comment_id = int(query["comment"][0])
    elif len(paths) == 1 and paths[0] != "c":
        result.group_id = paths[0]
    elif len(paths) == 2:
        if paths[0] == "c":
            result.group_id = int(f"-100{paths[1]}")
        else:
            result.group_id = paths[0]
            result.post_id = int(paths[1])
    elif len(paths) == 3:
        if paths[0] == "c":
            result.group_id = int(f"-100{paths[1]}")
            result.post_id = int(paths[2])
        else:
            result.group_id = paths[0]
            result.topic_id = int(paths[1])
            result.post_id = int(paths[2])
    elif len(paths) == 4 and paths[0] == "c":
        result.group_id = int(f"-100{paths[1]}")
        result.topic_id = int(paths[2])
        result.post_id = int(paths[3])

    return result


def validate_title(title: str) -> str:
    """Fix if title validation fails

    Parameters
    ----------
    title: str
        Chat title

    """
    if not title:
        return "_"
    r_str = r"[/\\:*?\"<>|\x00-\x1f\x7f]"  # '/ \ : * ? " < > |' and control chars
    new_title = re.sub(r_str, "_", title)
    stripped = new_title.strip()
    if not stripped or all(ch == "." for ch in stripped):
        return "_"
    return new_title


def create_progress_bar(progress, total_bars: int = 10, filled: str = "▓", empty: str = "░") -> str:
    """构建固定格数的进度条，自动将 progress 钳制在 [0, 100]。"""
    try:
        pct = float(progress)
    except (TypeError, ValueError):
        pct = 0.0
    if pct != pct:  # NaN 防护
        pct = 0.0
    pct = max(0.0, min(100.0, pct))
    bars = max(1, int(total_bars or 10))
    completed_bars = max(0, min(bars, int(pct * bars / 100)))
    remaining_bars = bars - completed_bars
    return filled * completed_bars + empty * remaining_bars


def _char_display_width(ch: str) -> int:
    """估算单个字符在手机窄屏下的视觉宽度（CJK 宽字符计 2，其余计 1）。"""
    if not ch:
        return 0
    return 2 if unicodedata.east_asian_width(ch) in ("W", "F") else 1


def _text_display_width(text: str) -> int:
    """计算字符串视觉宽度。"""
    return sum(_char_display_width(ch) for ch in text)


def _take_prefix_by_width(text: str, max_width: int) -> str:
    """按视觉宽度截取字符串前缀。"""
    if max_width <= 0:
        return ""
    out = []
    used = 0
    for ch in text:
        w = _char_display_width(ch)
        if used + w > max_width:
            break
        out.append(ch)
        used += w
    return "".join(out)


def _take_suffix_by_width(text: str, max_width: int) -> str:
    """按视觉宽度截取字符串后缀。"""
    if max_width <= 0:
        return ""
    out = []
    used = 0
    for ch in reversed(text):
        w = _char_display_width(ch)
        if used + w > max_width:
            break
        out.append(ch)
        used += w
    return "".join(reversed(out))


def format_display_filename(
    path_or_name: Optional[str],
    max_width: int = 36,
    fallback: str = "",
) -> str:
    """面向通知展示的文件名截断（按视觉宽度计算，保留扩展名和末尾尾号）。"""
    raw = str(path_or_name or "").strip()
    if raw:
        # 兼容 Windows 与 POSIX 路径分隔符
        base = raw.replace("\\", "/").rsplit("/", 1)[-1].strip()
    else:
        base = ""
    if not base:
        return fallback

    max_w = max(4, int(max_width or 36))
    if _text_display_width(base) <= max_w:
        return base

    stem, ext = os.path.splitext(base)
    ext_w = _text_display_width(ext)
    # 仅保留合理的扩展名，避免无扩展名或超长后缀挤占正文
    if not stem or ext_w > max(10, max_w // 2):
        stem, ext, ext_w = base, "", 0

    ellipsis = "…"
    ellipsis_w = 1
    avail = max_w - ext_w - ellipsis_w
    if avail <= 0:
        return _take_prefix_by_width(base, max(1, max_w - ellipsis_w)) + ellipsis

    # 优先保留末尾最多 4 个字符（避免截掉 EP01 / 02 等序列尾号）
    tail_candidates = stem[-4:] if len(stem) > 4 else ""
    tail = ""
    if tail_candidates and avail >= 6:
        max_tail_w = min(_text_display_width(tail_candidates), max(2, avail // 3))
        tail = _take_suffix_by_width(tail_candidates, max_tail_w)

    tail_w = _text_display_width(tail)
    prefix_avail = avail - tail_w
    if prefix_avail <= 0:
        tail = ""
        prefix_avail = avail

    prefix = _take_prefix_by_width(stem, prefix_avail)
    # 防止前缀与后缀在边界上重叠
    if tail and len(prefix) + len(tail) >= len(stem):
        return stem + ext
    return f"{prefix}{ellipsis}{tail}{ext}"


def format_duration_zh(seconds: float, compact: bool = False) -> str:
    """将秒数格式化为可读中文时长。

    compact=False: 用于限速等待提示（如 "45 秒"、"2 分 15 秒"、"1 小时 5 分"）
    compact=True: 用于终态耗时展示（如 "2分15秒"、"1小时5分"）
    """
    try:
        total = max(0, int(round(float(seconds))))
    except (TypeError, ValueError):
        total = 0

    sep = "" if compact else " "
    if total < 60:
        return f"{total}{sep}秒"

    hours, rem = divmod(total, 3600)
    minutes, secs = divmod(rem, 60)
    if hours > 0:
        if minutes > 0:
            return f"{hours}{sep}小时{sep}{minutes}{sep}分"
        return f"{hours}{sep}小时"
    if secs > 0:
        return f"{minutes}{sep}分{sep}{secs}{sep}秒"
    return f"{minutes}{sep}分"
