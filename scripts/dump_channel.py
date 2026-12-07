#!/usr/bin/env python3
"""Dump Telegram channel/group message metadata to JSON inside the tgdown container.

Pure stdlib + pyrogram. Copies the active Pyrogram SQLite session to a temporary
snapshot in `/app/temp/_xgp_dump_<chat>.session` so it never locks or corrupts
the running downloader's session file.

Usage:
  python scripts/dump_channel.py --chat-id -1001234567890 --out /app/temp/msgs.json --limit 800
  python scripts/dump_channel.py --chat-id @channel_name --out /app/temp/msgs.json --full
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
import shutil
import sqlite3
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple, Union
from urllib.parse import urlparse


def _strip_yaml_scalar(raw: str) -> str:
    """Parse a simple YAML scalar value while stripping inline comments and quotes."""
    val = raw.strip()
    if not val:
        return ""
    if val[0] in ("'", '"'):
        quote = val[0]
        end = val.find(quote, 1)
        if end != -1:
            return val[1:end]
        return val.strip(quote)
    # Strip trailing inline comment preceded by whitespace
    val = re.sub(r"\s+#.*$", "", val).strip()
    return val


def load_tg_config(config_path: Path) -> Dict[str, Any]:
    """Parse api_id, api_hash, and proxy dict from config.yaml using pure stdlib."""
    if not config_path.is_file():
        raise FileNotFoundError(f"Config file not found: {config_path}")

    text = config_path.read_text(encoding="utf-8")
    api_id: Optional[Union[int, str]] = None
    api_hash: str = ""
    proxy: Dict[str, Any] = {}

    in_proxy = False
    proxy_indent = 0

    for raw_line in text.splitlines():
        if not raw_line.strip() or raw_line.lstrip().startswith("#"):
            continue
        indent = len(raw_line) - len(raw_line.lstrip(" "))
        stripped = raw_line.strip()

        if in_proxy:
            if indent <= proxy_indent:
                in_proxy = False
            else:
                if ":" in stripped:
                    k, v = stripped.split(":", 1)
                    k = k.strip()
                    val = _strip_yaml_scalar(v)
                    if k == "port" and val.isdigit():
                        proxy[k] = int(val)
                    elif val != "":
                        proxy[k] = val
                continue

        if indent == 0 and ":" in stripped:
            k, v = stripped.split(":", 1)
            k = k.strip()
            val = _strip_yaml_scalar(v)
            if k == "api_id":
                api_id = int(val) if val.isdigit() else val
            elif k == "api_hash":
                api_hash = val
            elif k == "proxy":
                if val.lower() in ("null", "none", "~", "{}"):
                    proxy = {}
                else:
                    in_proxy = True
                    proxy_indent = indent

    return {
        "api_id": api_id,
        "api_hash": api_hash,
        "proxy": proxy if proxy.get("hostname") and proxy.get("port") else None,
    }


def proxy_from_env() -> Optional[Dict[str, Any]]:
    """Build a Pyrogram proxy dict from standard proxy environment variables."""
    for env_key in (
        "http_proxy",
        "HTTP_PROXY",
        "https_proxy",
        "HTTPS_PROXY",
        "all_proxy",
        "ALL_PROXY",
    ):
        raw = os.environ.get(env_key, "").strip()
        if not raw:
            continue
        if "://" not in raw:
            raw = f"http://{raw}"
        parsed = urlparse(raw)
        if not parsed.hostname or not parsed.port:
            continue
        scheme = (parsed.scheme or "http").lower()
        if scheme == "https":
            scheme = "http"
        elif scheme == "socks5h":
            scheme = "socks5"
        elif scheme == "socks4a":
            scheme = "socks4"
        proxy: Dict[str, Any] = {
            "scheme": scheme,
            "hostname": parsed.hostname,
            "port": int(parsed.port),
        }
        if parsed.username:
            proxy["username"] = parsed.username
        if parsed.password:
            proxy["password"] = parsed.password
        return proxy
    return None


def parse_chat_id(raw_chat_id: str) -> Union[int, str]:
    """Convert numeric chat_id string to int, otherwise keep @username/username."""
    val = raw_chat_id.strip()
    if re.fullmatch(r"-?\d+", val):
        return int(val)
    return val


def safe_chat_tag(raw_chat_id: str) -> str:
    """Create a filesystem-safe tag for temporary session naming."""
    cleaned = re.sub(r"[^A-Za-z0-9_-]+", "_", raw_chat_id.strip().lstrip("@"))
    return cleaned or "chat"


def copy_session_snapshot(src_session: Path, dst_session: Path) -> None:
    """Create a consistent copy of a live SQLite Pyrogram session file."""
    if not src_session.is_file():
        raise FileNotFoundError(f"Source session file not found: {src_session}")
    dst_session.parent.mkdir(parents=True, exist_ok=True)
    for ext in ("", "-wal", "-shm", "-journal"):
        p = Path(f"{dst_session}{ext}")
        if p.exists():
            try:
                p.unlink()
            except OSError:
                pass

    try:
        src_conn = sqlite3.connect(f"file:{src_session}?mode=ro", uri=True, timeout=10.0)
        try:
            dst_conn = sqlite3.connect(str(dst_session), timeout=10.0)
            try:
                src_conn.backup(dst_conn)
            finally:
                dst_conn.close()
        finally:
            src_conn.close()
        return
    except sqlite3.Error:
        # Fallback to plain file copy if URI read-only backup is not permitted
        shutil.copy2(src_session, dst_session)


def cleanup_session_files(dst_session: Path) -> None:
    """Remove temporary session snapshot and SQLite sidecar files."""
    for ext in ("", "-wal", "-shm", "-journal"):
        p = Path(f"{dst_session}{ext}")
        if p.exists():
            try:
                p.unlink()
            except OSError:
                pass


def serialize_message(msg: Any) -> Dict[str, Any]:
    """Serialize a Pyrogram message into `{id, date, mgid, cap, fname, size, dur, type}`."""
    msg_date = getattr(msg, "date", None)
    if msg_date is not None and hasattr(msg_date, "isoformat"):
        date_val: Any = msg_date.isoformat()
    elif msg_date is not None:
        date_val = str(msg_date)
    else:
        date_val = None

    mgid_raw = getattr(msg, "media_group_id", None)
    mgid = str(mgid_raw) if mgid_raw is not None else None
    cap = getattr(msg, "caption", None) or ""

    media_type: Optional[str] = None
    media_obj: Any = None
    for attr in ("video", "document", "animation", "audio", "photo", "voice", "video_note"):
        obj = getattr(msg, attr, None)
        if obj is not None:
            media_type = attr
            media_obj = obj
            break

    fname = ""
    size = 0
    dur: Optional[Union[int, float]] = None
    if media_obj is not None:
        fname = getattr(media_obj, "file_name", None) or ""
        size = int(getattr(media_obj, "file_size", 0) or 0)
        raw_dur = getattr(media_obj, "duration", None)
        if raw_dur is not None:
            dur = raw_dur

    return {
        "id": int(getattr(msg, "id", 0) or 0),
        "date": date_val,
        "mgid": mgid,
        "cap": cap,
        "fname": fname,
        "size": size,
        "dur": dur,
        "type": media_type,
    }


async def dump_channel_messages(
    chat_id_raw: str,
    out_path: Path,
    *,
    limit: int = 800,
    full: bool = False,
    config_path: Path = Path("/app/config.yaml"),
    session_path: Path = Path("/app/sessions/media_downloader.session"),
    temp_dir: Path = Path("/app/temp"),
) -> int:
    """Connect using a copied session and dump channel history to `out_path`."""
    try:
        from pyrogram import Client
        from pyrogram.errors import FloodWait
    except ImportError as exc:
        raise RuntimeError(
            "pyrogram is required to run dump_channel.py (run inside the tgdown container)."
        ) from exc

    cfg = load_tg_config(config_path)
    api_id = cfg.get("api_id")
    api_hash = cfg.get("api_hash")
    if not api_id or not api_hash:
        raise RuntimeError(f"Missing api_id or api_hash in {config_path}")

    proxy = cfg.get("proxy") or proxy_from_env()
    chat_target = parse_chat_id(chat_id_raw)
    tag = safe_chat_tag(chat_id_raw)
    session_name = f"_xgp_dump_{tag}"
    dst_session = temp_dir / f"{session_name}.session"

    copy_session_snapshot(session_path, dst_session)
    records: List[Dict[str, Any]] = []
    fetch_limit = 0 if full else max(1, int(limit))

    try:
        client = Client(
            session_name,
            api_id=api_id,
            api_hash=api_hash,
            workdir=str(temp_dir),
            proxy=proxy,
            no_updates=True,
        )
        await client.start()
        try:
            # Resolve chat first (handles FloodWait if needed)
            while True:
                try:
                    chat = await client.get_chat(chat_target)
                    print(
                        f"[dump_channel] Connected to chat={chat_target} "
                        f"title={getattr(chat, 'title', '')!r} limit={'ALL' if fetch_limit == 0 else fetch_limit}",
                        file=sys.stderr,
                    )
                    break
                except FloodWait as fw:
                    wait_sec = int(getattr(fw, "value", 5)) + 1
                    print(f"[dump_channel] FloodWait on get_chat: sleeping {wait_sec}s", file=sys.stderr)
                    await asyncio.sleep(wait_sec)

            count = 0
            async for msg in client.get_chat_history(chat_target, limit=fetch_limit):
                records.append(serialize_message(msg))
                count += 1
                if count % 200 == 0:
                    print(f"[dump_channel] Fetched {count} messages...", file=sys.stderr)
        finally:
            await client.stop()
    finally:
        cleanup_session_files(dst_session)

    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_out = out_path.with_suffix(out_path.suffix + ".tmp")
    tmp_out.write_text(json.dumps(records, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp_out, out_path)
    print(f"[dump_channel] Wrote {len(records)} messages to {out_path}", file=sys.stderr)
    return len(records)


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Dump Telegram channel/group history metadata to JSON (runs inside container)."
    )
    parser.add_argument(
        "--chat-id",
        required=True,
        help="Target chat ID (numeric, e.g. -1001234567890) or @username.",
    )
    parser.add_argument(
        "--out",
        required=True,
        help="Output JSON file path (required).",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=800,
        help="Max messages to dump from newest backwards (default: 800; ignored when --full is set).",
    )
    parser.add_argument(
        "--full",
        action="store_true",
        help="Dump full channel history instead of limiting to --limit.",
    )
    parser.add_argument(
        "--config",
        default="/app/config.yaml",
        help="Path to tgdown config.yaml (default: /app/config.yaml).",
    )
    parser.add_argument(
        "--session",
        default="/app/sessions/media_downloader.session",
        help="Path to source Pyrogram session file (default: /app/sessions/media_downloader.session).",
    )
    parser.add_argument(
        "--temp-dir",
        default="/app/temp",
        help="Temporary directory for session snapshot (default: /app/temp).",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    if not str(args.out).strip():
        parser.error("--out must be a non-empty file path")

    config_path = Path(args.config)
    if not config_path.is_file():
        repo_fallback = Path(__file__).resolve().parent.parent / "config.yaml"
        if repo_fallback.is_file():
            config_path = repo_fallback

    try:
        asyncio.run(
            dump_channel_messages(
                args.chat_id,
                Path(args.out),
                limit=args.limit,
                full=args.full,
                config_path=config_path,
                session_path=Path(args.session),
                temp_dir=Path(args.temp_dir),
            )
        )
        return 0
    except Exception as exc:
        print(f"[dump_channel] ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
