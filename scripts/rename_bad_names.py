#!/usr/bin/env python3
"""Batch-rename existing bad-named MP4 files in a NAS channel directory.

Pure stdlib script designed to run on the NAS host. Imports all naming rules
directly from `module/naming.py` (never duplicates rules).

Default mode is `--dry-run` (read-only preview). Pass `--go` to perform actual
`os.rename` operations, rename matching sidecars (`{base}-poster.jpg` and
`{base}.nfo`), and emit a rollback TSV (`old\\tnew`).

Usage:
  python scripts/rename_bad_names.py --dir /path/to/channel --chat-id -1001234567890 --msgs msgs.json --dry-run
  python scripts/rename_bad_names.py --dir /path/to/channel --chat-id -1001234567890 --msgs msgs.json --go
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime
import json
import os
import re
import subprocess
import sys
import tempfile
import time
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple

# Ensure repository / instance root is on sys.path so `module.naming` is importable
_INSTANCE_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _INSTANCE_ROOT not in sys.path:
    sys.path.insert(0, _INSTANCE_ROOT)

from module import naming  # noqa: E402

_MP4_EXTS = {".mp4"}
_SIDECAR_SUFFIXES = ("-poster.jpg", ".nfo")


@dataclass(frozen=True)
class FileEntry:
    """Lightweight representation of a file discovered by os.scandir."""

    name: str
    path: str
    stem: str
    ext: str
    size: int
    mtime: float


def scan_directory(target_dir: str) -> Tuple[List[FileEntry], Set[str]]:
    """Scan a directory with os.scandir and return (all_file_entries, lower_filenames)."""
    entries: List[FileEntry] = []
    existing_lower: Set[str] = set()
    with os.scandir(target_dir) as it:
        for de in it:
            try:
                if not de.is_file(follow_symlinks=False):
                    continue
                st = de.stat(follow_symlinks=False)
            except OSError:
                continue
            name = de.name
            existing_lower.add(name.lower())
            stem, ext = os.path.splitext(name)
            entries.append(
                FileEntry(
                    name=name,
                    path=de.path,
                    stem=stem,
                    ext=ext,
                    size=int(st.st_size),
                    mtime=float(st.st_mtime),
                )
            )
    entries.sort(key=lambda e: (e.mtime, e.name))
    return entries, existing_lower


def parse_msg_timestamp(raw_date: Any) -> Optional[float]:
    """Parse message `date` (ISO-8601 string, YYYY-MM-DD HH:MM:SS, or unix epoch) to float."""
    if raw_date is None or raw_date == "":
        return None
    if isinstance(raw_date, (int, float)):
        return float(raw_date)
    s = str(raw_date).strip()
    if not s:
        return None
    if re.fullmatch(r"\d+(?:\.\d+)?", s):
        return float(s)
    # Handle trailing 'Z' for Python < 3.11 compatibility
    iso_s = s[:-1] + "+00:00" if s.endswith("Z") else s
    try:
        return datetime.fromisoformat(iso_s).timestamp()
    except ValueError:
        pass
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y/%m/%d %H:%M:%S", "%Y-%m-%d"):
        try:
            return datetime.strptime(s, fmt).timestamp()
        except ValueError:
            continue
    return None


class CachedFFprobe:
    """Cached ffprobe duration helper for local video verification."""

    def __init__(self, ffprobe_bin: str = "ffprobe", timeout: float = 15.0):
        self.ffprobe_bin = ffprobe_bin
        self.timeout = timeout
        self._cache: Dict[Tuple[str, int, float], Optional[float]] = {}
        self._missing_warned = False

    def __call__(self, entry: FileEntry) -> Optional[float]:
        key = (entry.path, entry.size, entry.mtime)
        if key in self._cache:
            return self._cache[key]

        cmd = [
            self.ffprobe_bin,
            "-v",
            "error",
            "-show_entries",
            "format=duration",
            "-of",
            "default=noprint_wrappers=1:nokey=1",
            entry.path,
        ]
        dur: Optional[float] = None
        try:
            proc = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=self.timeout,
                check=False,
            )
            if proc.returncode == 0:
                out = proc.stdout.strip().splitlines()
                if out:
                    val = float(out[0].strip())
                    if val >= 0:
                        dur = val
        except FileNotFoundError:
            if not self._missing_warned:
                print(
                    f"[rename_bad_names] WARNING: ffprobe binary not found ({self.ffprobe_bin}); "
                    "duration check skipped.",
                    file=sys.stderr,
                )
                self._missing_warned = True
        except (subprocess.SubprocessError, ValueError, OSError):
            dur = None

        self._cache[key] = dur
        return dur


def _build_message_indexes(
    msgs: Sequence[Dict[str, Any]],
) -> Tuple[Dict[str, List[Dict[str, Any]]], Dict[str, str]]:
    """Build `fname_lower -> [msgs]` and `mgid -> sibling_caption` indexes."""
    fname_index: Dict[str, List[Dict[str, Any]]] = {}
    mgid_caption: Dict[str, str] = {}

    for msg in msgs:
        if not isinstance(msg, dict):
            continue
        mgid = msg.get("mgid")
        cap = (msg.get("cap") or msg.get("caption") or "").strip()
        if mgid is not None and str(mgid).strip() and cap:
            mg_key = str(mgid).strip()
            # Keep the longest non-empty caption for the media group
            if mg_key not in mgid_caption or len(cap) > len(mgid_caption[mg_key]):
                mgid_caption[mg_key] = cap

        raw_fname = (msg.get("fname") or "").strip()
        if raw_fname:
            base = os.path.basename(raw_fname).lower()
            fname_index.setdefault(base, []).append(msg)
            stem_only, ext_only = os.path.splitext(base)
            if not ext_only and stem_only:
                fname_index.setdefault(f"{stem_only}.mp4", []).append(msg)

    return fname_index, mgid_caption


def _select_best_message(
    entry: FileEntry,
    candidates: Sequence[Dict[str, Any]],
) -> Tuple[Optional[Dict[str, Any]], str]:
    """Select the best matching message for `entry` by exact size, then closest mtime.

    Returns (matched_msg, skip_reason). `skip_reason` is "" when matched.
    """
    if not candidates:
        return None, "no_msg"

    # Filter by exact byte size when positive sizes are recorded
    exact_size_matches: List[Dict[str, Any]] = []
    unknown_size_matches: List[Dict[str, Any]] = []
    has_positive_size = False

    for msg in candidates:
        raw_sz = msg.get("size")
        try:
            msg_sz = int(raw_sz) if raw_sz is not None else 0
        except (TypeError, ValueError):
            msg_sz = 0
        if msg_sz > 0:
            has_positive_size = True
            if msg_sz == entry.size:
                exact_size_matches.append(msg)
        else:
            unknown_size_matches.append(msg)

    if exact_size_matches:
        pool = exact_size_matches
    elif has_positive_size:
        return None, "size_mismatch"
    else:
        pool = unknown_size_matches

    if len(pool) == 1:
        return pool[0], ""

    # Multiple candidates with same fname & size: pick closest msg date to file mtime
    def _sort_key(m: Dict[str, Any]) -> Tuple[float, int]:
        ts = parse_msg_timestamp(m.get("date"))
        dist = abs(entry.mtime - ts) if ts is not None else float("inf")
        try:
            mid = int(m.get("id") or 0)
        except (TypeError, ValueError):
            mid = 0
        return (dist, mid)

    best = min(pool, key=_sort_key)
    return best, ""


def _with_dedup_suffix(base_title: str, index: int, max_len: int) -> str:
    """Append ` (2)`, ` (3)`, ... while keeping stem within max_len."""
    if index <= 1:
        return base_title
    suffix = f" ({index})"
    if max_len > 0 and len(base_title) + len(suffix) > max_len:
        trimmed = naming.sanitize(base_title, max_len=max(1, max_len - len(suffix)))
        if trimmed:
            return f"{trimmed}{suffix}"
        return f"{base_title[: max(1, max_len - len(suffix))]}{suffix}"
    return f"{base_title}{suffix}"


def plan_matches(
    files: Sequence[FileEntry],
    msgs: Sequence[Dict[str, Any]],
    cfg: Optional[naming.NamingConfig] = None,
    *,
    chat_id: str = "",
    chat_title: str = "",
    duration_probe: Optional[Callable[[FileEntry], Optional[float]]] = None,
    existing_names: Optional[Set[str]] = None,
) -> Dict[str, Any]:
    """Core testable planner matching bad-named MP4 files to Telegram dump messages.

    Returns a plan dictionary containing `planned`, `skipped`, and `stats`.
    """
    eff_cfg = naming.resolve_chat_config(cfg, chat_id=chat_id, chat_title=chat_title)
    fname_index, mgid_caption = _build_message_indexes(msgs)

    disk_names_lower: Set[str] = (
        {n.lower() for n in existing_names}
        if existing_names is not None
        else {f.name.lower() for f in files}
    )

    skipped_counts: Dict[str, int] = {
        "no_msg": 0,
        "size_mismatch": 0,
        "dur_mismatch": 0,
        "no_title": 0,
        "dst_exists": 0,
    }
    planned: List[Dict[str, Any]] = []
    skipped: List[Dict[str, Any]] = []

    candidates: List[FileEntry] = []
    for entry in files:
        # Only consider .mp4 / .MP4 files (skip extensionless and other types)
        if not entry.ext or entry.ext.lower() not in _MP4_EXTS:
            continue
        if not entry.stem:
            continue
        if naming.is_bad_name(entry.stem, eff_cfg):
            candidates.append(entry)

    # Track planned target allocation for multi-episode deduplication
    title_seq: Dict[Tuple[str, str], int] = {}
    planned_targets_lower: Set[str] = set()

    for entry in candidates:
        msg_candidates = fname_index.get(entry.name.lower(), [])
        matched_msg, reason = _select_best_message(entry, msg_candidates)
        if matched_msg is None:
            skipped_counts[reason] += 1
            skipped.append(
                {
                    "src_name": entry.name,
                    "reason": reason,
                    "detail": f"size={entry.size} matches={len(msg_candidates)}",
                }
            )
            continue

        # Duration verification (only for video with positive msg dur)
        msg_type = (matched_msg.get("type") or "").lower()
        raw_dur = matched_msg.get("dur")
        msg_dur: Optional[float] = None
        if raw_dur is not None:
            try:
                val = float(raw_dur)
                if val > 0:
                    msg_dur = val
            except (TypeError, ValueError):
                msg_dur = None

        local_dur: Optional[float] = None
        is_video_msg = msg_type in ("", "video", "animation", "document")
        if is_video_msg and msg_dur is not None and duration_probe is not None:
            local_dur = duration_probe(entry)
            if local_dur is not None and abs(local_dur - msg_dur) > 1.0:
                skipped_counts["dur_mismatch"] += 1
                skipped.append(
                    {
                        "src_name": entry.name,
                        "reason": "dur_mismatch",
                        "detail": f"local={local_dur:.2f}s msg={msg_dur:.2f}s msg_id={matched_msg.get('id')}",
                    }
                )
                continue

        # Derive display name via shared module.naming
        mgid = matched_msg.get("mgid")
        group_cap = mgid_caption.get(str(mgid).strip(), "") if mgid is not None else ""
        msg_cap = matched_msg.get("cap") or matched_msg.get("caption") or ""
        derived = naming.derive_display_name(
            entry.stem,
            msg_cap,
            group_cap,
            eff_cfg,
        )
        if not derived or derived == entry.stem or naming.is_bad_name(derived, eff_cfg):
            skipped_counts["no_title"] += 1
            skipped.append(
                {
                    "src_name": entry.name,
                    "reason": "no_title",
                    "detail": f"msg_id={matched_msg.get('id')}",
                }
            )
            continue

        # Multi-episode deduplication: same derived title gets " (2)", " (3)", ...
        ext = entry.ext
        seq_key = (derived.lower(), ext.lower())
        seq_num = title_seq.get(seq_key, 0) + 1
        while True:
            dst_stem = _with_dedup_suffix(derived, seq_num, eff_cfg.max_len)
            dst_name = f"{dst_stem}{ext}"
            if dst_name.lower() not in planned_targets_lower:
                break
            seq_num += 1
        title_seq[seq_key] = seq_num

        # If target already exists on disk (not the source itself), skip as dst_exists
        if dst_name.lower() in disk_names_lower and dst_name.lower() != entry.name.lower():
            skipped_counts["dst_exists"] += 1
            skipped.append(
                {
                    "src_name": entry.name,
                    "reason": "dst_exists",
                    "detail": f"target={dst_name}",
                }
            )
            continue

        planned_targets_lower.add(dst_name.lower())
        parent_dir = os.path.dirname(entry.path)
        dst_path = os.path.join(parent_dir, dst_name) if parent_dir else dst_name
        planned.append(
            {
                "src_name": entry.name,
                "dst_name": dst_name,
                "src_path": entry.path,
                "dst_path": dst_path,
                "src_stem": entry.stem,
                "dst_stem": dst_stem,
                "ext": ext,
                "msg_id": matched_msg.get("id"),
                "size": entry.size,
                "local_dur": local_dur,
                "msg_dur": msg_dur,
                "title": derived,
            }
        )

    return {
        "chat_id": str(chat_id),
        "planned": planned,
        "skipped": skipped,
        "stats": {
            "scanned": len(files),
            "candidates": len(candidates),
            "planned": len(planned),
            "ok": 0,
            "skipped": skipped_counts,
            "fail": 0,
        },
    }


def execute_plan(
    plan: Dict[str, Any],
    rollback_tsv_path: str,
) -> Dict[str, Any]:
    """Execute planned renames with sidecars (`-poster.jpg`, `.nfo`) and write rollback TSV."""
    ok_count = 0
    fail_count = 0
    rollback_rows: List[Tuple[str, str]] = []

    for item in plan["planned"]:
        src_path = item["src_path"]
        dst_path = item["dst_path"]
        src_stem = item["src_stem"]
        dst_stem = item["dst_stem"]
        parent_dir = os.path.dirname(src_path)

        if os.path.exists(dst_path):
            plan["stats"]["skipped"]["dst_exists"] += 1
            plan["skipped"].append(
                {
                    "src_name": item["src_name"],
                    "reason": "dst_exists",
                    "detail": f"target appeared before rename: {item['dst_name']}",
                }
            )
            continue

        try:
            os.rename(src_path, dst_path)
            rollback_rows.append((src_path, dst_path))
            ok_count += 1
        except OSError as exc:
            fail_count += 1
            print(
                f"[rename_bad_names] FAIL rename {src_path!r} -> {dst_path!r}: {exc}",
                file=sys.stderr,
            )
            continue

        # Rename sidecars if present; silently skip if missing
        for sc_suf in _SIDECAR_SUFFIXES:
            sc_old = os.path.join(parent_dir, f"{src_stem}{sc_suf}")
            sc_new = os.path.join(parent_dir, f"{dst_stem}{sc_suf}")
            if os.path.isfile(sc_old) and not os.path.exists(sc_new):
                try:
                    os.rename(sc_old, sc_new)
                    rollback_rows.append((sc_old, sc_new))
                except OSError as exc:
                    print(
                        f"[rename_bad_names] WARN sidecar rename failed {sc_old!r} -> {sc_new!r}: {exc}",
                        file=sys.stderr,
                    )

    if rollback_rows:
        rb_dir = os.path.dirname(os.path.abspath(rollback_tsv_path))
        if rb_dir:
            os.makedirs(rb_dir, exist_ok=True)
        with open(rollback_tsv_path, "w", encoding="utf-8", newline="\n") as f:
            for old_p, new_p in rollback_rows:
                f.write(f"{old_p}\t{new_p}\n")

    plan["stats"]["ok"] = ok_count
    plan["stats"]["fail"] = fail_count
    plan["rollback_tsv"] = rollback_tsv_path if rollback_rows else ""
    return plan


def print_plan_summary(plan: Dict[str, Any], *, preview_limit: int = 30, dry_run: bool = True) -> None:
    """Print human-readable preview table (first N items) and final statistics."""
    mode = "DRY-RUN" if dry_run else "EXECUTE"
    planned_items = plan["planned"]
    print(f"\n=== Rename Plan ({mode}) chat_id={plan.get('chat_id') or '-'} ===")
    if planned_items:
        shown = planned_items[:preview_limit]
        print(f"Showing {len(shown)} / {len(planned_items)} planned renames:")
        print(f"{'#':>3} | {'Original':<40} | {'New Name'}")
        print("-" * 100)
        for idx, item in enumerate(shown, start=1):
            src_disp = item["src_name"]
            if len(src_disp) > 40:
                src_disp = src_disp[:37] + "..."
            print(f"{idx:>3} | {src_disp:<40} | {item['dst_name']}")
        if len(planned_items) > preview_limit:
            print(f"... ({len(planned_items) - preview_limit} more items in plan JSON)")
    else:
        print("No files planned for rename.")

    st = plan["stats"]
    sk = st["skipped"]
    sk_total = sum(sk.values())
    print(
        f"\nStats: scanned={st['scanned']} candidates={st['candidates']} "
        f"planned={st['planned']} ok={st['ok']} "
        f"skipped={sk_total}("
        f"no_msg={sk['no_msg']},"
        f"size_mismatch={sk['size_mismatch']},"
        f"dur_mismatch={sk['dur_mismatch']},"
        f"no_title={sk['no_title']},"
        f"dst_exists={sk['dst_exists']}) "
        f"fail={st['fail']}"
    )


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Batch-rename bad-named MP4 files in a channel directory using dumped Telegram metadata."
    )
    parser.add_argument(
        "--dir",
        required=True,
        dest="target_dir",
        help="Absolute path to the channel directory.",
    )
    parser.add_argument(
        "--chat-id",
        default="",
        help="Chat ID (used for logging and optional per_chat matching).",
    )
    parser.add_argument(
        "--msgs",
        required=True,
        help="Path to dump JSON generated by scripts/dump_channel.py.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Preview rename plan without modifying files (default when --go is not given).",
    )
    parser.add_argument(
        "--go",
        action="store_true",
        help="Execute os.rename, rename sidecars (-poster.jpg / .nfo), and write rollback TSV.",
    )
    parser.add_argument(
        "--max-len",
        type=int,
        default=80,
        help="Maximum derived filename stem length (default: 80).",
    )
    parser.add_argument(
        "--ffprobe",
        default="ffprobe",
        help="Path to ffprobe binary (default: ffprobe).",
    )
    parser.add_argument(
        "--plan-out",
        default="",
        help="Output path for plan JSON (default: temp directory).",
    )
    parser.add_argument(
        "--rollback-out",
        default="",
        help="Output path for rollback TSV when --go is used (default: temp directory).",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    target_dir = os.path.abspath(args.target_dir)
    if not os.path.isdir(target_dir):
        print(f"[rename_bad_names] ERROR: directory not found: {target_dir}", file=sys.stderr)
        return 2
    if not os.path.isfile(args.msgs):
        print(f"[rename_bad_names] ERROR: msgs JSON not found: {args.msgs}", file=sys.stderr)
        return 2

    with open(args.msgs, "r", encoding="utf-8") as f:
        msgs = json.load(f)
    if not isinstance(msgs, list):
        print("[rename_bad_names] ERROR: msgs JSON must be a list of message objects.", file=sys.stderr)
        return 2

    cfg = naming.NamingConfig(enabled=True, max_len=max(8, int(args.max_len)))
    entries, existing_lower = scan_directory(target_dir)
    probe = CachedFFprobe(ffprobe_bin=args.ffprobe)

    plan = plan_matches(
        entries,
        msgs,
        cfg,
        chat_id=args.chat_id,
        chat_title=os.path.basename(target_dir),
        duration_probe=probe,
        existing_names=existing_lower,
    )

    ts = time.strftime("%Y%m%d_%H%M%S")
    safe_tag = re.sub(r"[^A-Za-z0-9_-]+", "_", str(args.chat_id or os.path.basename(target_dir))) or "chat"
    plan_out = args.plan_out or os.path.join(
        tempfile.gettempdir(), f"tgdown_rename_plan_{safe_tag}_{ts}.json"
    )
    rollback_out = args.rollback_out or os.path.join(
        tempfile.gettempdir(), f"tgdown_rename_rollback_{safe_tag}_{ts}.tsv"
    )

    do_execute = bool(args.go) and not bool(args.dry_run)
    if do_execute:
        execute_plan(plan, rollback_out)

    plan_dir = os.path.dirname(os.path.abspath(plan_out))
    if plan_dir:
        os.makedirs(plan_dir, exist_ok=True)
    with open(plan_out, "w", encoding="utf-8") as f:
        json.dump(plan, f, ensure_ascii=False, indent=2)

    print_plan_summary(plan, preview_limit=30, dry_run=not do_execute)
    print(f"Plan JSON: {plan_out}")
    if do_execute and plan.get("rollback_tsv"):
        print(f"Rollback TSV: {plan['rollback_tsv']}")

    return 0 if plan["stats"]["fail"] == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
