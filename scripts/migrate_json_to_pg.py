#!/usr/bin/env python3
"""Idempotent migration tool: local JSON files (log/*.json) -> PostgreSQL.

Reads the 4 legacy JSON files under --log-dir (default ./log):
  - bot_tasks.json
  - download_history.json (completed, failed, chat_titles)
  - paused_tasks.json
  - task_counter.json

Imports into PostgreSQL idempotently (INSERT ... ON CONFLICT DO NOTHING,
chat_meta upsert, task_counter GREATEST upsert, sequence alignment).

Supports:
  --dry-run       Parse, map, and validate source JSON without writing to PG
  --verify        Verify per-category counts + 20-record field-level sample after import
                  (non-zero exit code on ANY deviation)
  --verify-only   Run verification against existing PG data without importing
  --backup        Copy ./log/*.json to ./log/backup_pre_pg_<timestamp>/ before import (default: on)
  --no-backup     Skip pre-migration JSON backup

Usage:
  python scripts/migrate_json_to_pg.py --config config.yaml --dry-run
  python scripts/migrate_json_to_pg.py --config config.yaml --verify
  DATABASE_URL=postgresql://tgdown@127.0.0.1:5432/tgdown TGDOWN_PG_PASSWORD=... \
    python scripts/migrate_json_to_pg.py --log-dir ./log --verify
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import random
import shutil
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

# Ensure repository root is importable when invoked as `python scripts/migrate_json_to_pg.py`
_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from module.storage.base import (
    mask_dsn,
    mask_pg_config,
    parse_composite_key,
    parse_seq_from_display,
    safe_int,
)

_INIT_SQL_PATH = _REPO_ROOT / "module" / "storage" / "migrations" / "001_init.sql"
_JSON_FILES = (
    "bot_tasks.json",
    "download_history.json",
    "paused_tasks.json",
    "task_counter.json",
)


@dataclass
class MigrationPayload:
    """Normalized records parsed from the 4 JSON files."""

    chat_titles: Dict[int, str] = field(default_factory=dict)
    completed: List[Dict[str, Any]] = field(default_factory=list)
    failed: List[Dict[str, Any]] = field(default_factory=list)
    pending: List[Dict[str, Any]] = field(default_factory=list)
    interrupted: List[Dict[str, Any]] = field(default_factory=list)
    skipped_bot_tasks: int = 0
    paused_identifiers: Set[str] = field(default_factory=set)
    counter_date: str = ""
    counter_seq: int = 0
    max_imported_display_seq: Dict[str, int] = field(default_factory=dict)


def _read_json(path: Path, default: Any) -> Any:
    if not path.is_file():
        return default
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def _ts_to_dt(ts: Any) -> Optional[dt.datetime]:
    try:
        val = float(ts)
        if val <= 0:
            return None
        return dt.datetime.fromtimestamp(val, tz=dt.timezone.utc)
    except (ValueError, TypeError):
        return None


def _track_display_seq(seq_map: Dict[str, int], display_id: str) -> None:
    if not display_id or "-" not in display_id:
        return
    prefix = display_id.split("-", 1)[0]
    if len(prefix) == 4 and prefix.isdigit():
        seq = parse_seq_from_display(display_id)
        if seq > seq_map.get(prefix, 0):
            seq_map[prefix] = seq


def load_json_sources(log_dir: Path) -> MigrationPayload:
    """Parse and normalize all 4 JSON files under log_dir into a MigrationPayload."""
    payload = MigrationPayload()

    history = _read_json(log_dir / "download_history.json", {})
    if not isinstance(history, dict):
        history = {}

    bot_tasks = _read_json(log_dir / "bot_tasks.json", [])
    if not isinstance(bot_tasks, list):
        bot_tasks = []

    paused = _read_json(log_dir / "paused_tasks.json", [])
    if not isinstance(paused, list):
        paused = []

    counter = _read_json(log_dir / "task_counter.json", {})
    if not isinstance(counter, dict):
        counter = {}

    # 1. chat_titles
    raw_titles = history.get("chat_titles", {})
    if isinstance(raw_titles, dict):
        for k, v in raw_titles.items():
            cid = safe_int(k)
            if cid is not None and v is not None and str(v) != "":
                payload.chat_titles[cid] = str(v)

    # 2. paused identifiers
    payload.paused_identifiers = {str(x).strip() for x in paused if x is not None and str(x).strip()}

    # 3. completed history (deduped by (chat_id, msg_id) with last-wins semantics
    # matching FileStorageBackend.reload(), L17)
    completed_by_key: Dict[str, Dict[str, Any]] = {}
    for item in history.get("completed", []) or []:
        if not isinstance(item, dict):
            continue
        cid = safe_int(item.get("chat_id"))
        mid = safe_int(item.get("msg_id"))
        if cid is None or mid is None:
            continue
        lkey = f"json:completed:{cid}:{mid}"
        disp = str(item.get("task_id_display") or item.get("task_id") or f"{cid}_{mid}")
        _track_display_seq(payload.max_imported_display_seq, disp)
        fname = str(item.get("file_name") or "")
        start_ts = float(item.get("start_time") or 0)
        end_ts = float(item.get("end_time") or start_ts or 0)
        completed_by_key[lkey] = {
            "legacy_key": lkey,
            "display_id": disp,
            "task_type": "direct",
            "status": "completed",
            "is_paused": False,
            "chat_id": cid,
            "message_id": mid,
            "chat_title": str(item.get("chat_title") or payload.chat_titles.get(cid, "")),
            "file_name": fname,
            "save_path": fname,
            "total_size": int(item.get("total_size") or 0),
            "error_message": "",
            "source_link": "",
            "from_user_id": None,
            "created_at": _ts_to_dt(start_ts) or _ts_to_dt(end_ts),
            "started_at": _ts_to_dt(start_ts),
            "completed_at": _ts_to_dt(end_ts),
            "failed_at": None,
            "extra_data": {"legacy_task_id": str(item.get("task_id", ""))} if item.get("task_id") else {},
        }
    payload.completed = list(completed_by_key.values())

    # 4. failed downloads (last-wins on duplicate legacy_key, matching FileStorageBackend)
    failed_by_key: Dict[str, Dict[str, Any]] = {}
    for item in history.get("failed", []) or []:
        if not isinstance(item, dict):
            continue
        cid = safe_int(item.get("chat_id"))
        mid = safe_int(item.get("msg_id"))
        if cid is None:
            continue
        lkey = f"json:failed:{cid}:{mid if mid is not None else item.get('task_id', '')}"
        disp = str(item.get("task_id") or f"{cid}_{mid}")
        _track_display_seq(payload.max_imported_display_seq, disp)
        fname = str(item.get("file_name") or "")
        ts = float(item.get("timestamp") or 0)
        failed_by_key[lkey] = {
            "legacy_key": lkey,
            "display_id": disp,
            "task_type": "direct",
            "status": "failed",
            "is_paused": False,
            "chat_id": cid,
            "message_id": mid,
            "chat_title": payload.chat_titles.get(cid, ""),
            "file_name": fname,
            "save_path": fname,
            "total_size": int(item.get("total_size") or 0),
            "error_message": str(item.get("error_message") or "Unknown error"),
            "source_link": str(item.get("source_link") or ""),
            "from_user_id": safe_int(item.get("from_user_id")),
            "created_at": _ts_to_dt(ts),
            "started_at": None,
            "completed_at": None,
            "failed_at": _ts_to_dt(ts),
            "extra_data": {},
        }
    payload.failed = list(failed_by_key.values())

    # 5. bot_tasks.json (normalize active single-message tasks to 'pending', batch/forward to 'interrupted')
    seen_active_chat_msg: Set[Tuple[int, int]] = set()
    seen_task_keys: Set[str] = set()
    for t in bot_tasks:
        if not isinstance(t, dict):
            continue
        if t.get("status", "running") != "running":
            payload.skipped_bot_tasks += 1
            continue
        tid = t.get("task_id")
        if tid is None or str(tid).strip() == "":
            payload.skipped_bot_tasks += 1
            continue
        lkey = f"json:task:{tid}"
        if lkey in seen_task_keys:
            payload.skipped_bot_tasks += 1
            continue
        ttype = str(t.get("task_type") or "download")
        if ttype in ("config", "retry"):
            payload.skipped_bot_tasks += 1
            continue
        cid = safe_int(t.get("chat_id"))
        if cid is None:
            payload.skipped_bot_tasks += 1
            continue
        extra = dict(t.get("extra_data") or {})
        mid = safe_int(extra.get("message_id") or extra.get("source_message_id"))
        src_cid = safe_int(extra.get("source_chat_id"))
        src_mid = safe_int(extra.get("source_message_id"))
        disp = str(extra.get("task_id_display") or tid or f"{cid}_{mid}")
        _track_display_seq(payload.max_imported_display_seq, disp)

        is_batch = ttype in ("batch_download", "forward") or (ttype == "download" and mid is None)
        if not is_batch and mid is not None:
            if (cid, mid) in seen_active_chat_msg:
                payload.skipped_bot_tasks += 1
                continue
            seen_active_chat_msg.add((cid, mid))
        seen_task_keys.add(lkey)

        target_status = "interrupted" if is_batch else "pending"
        ckey = f"{cid}_{mid}" if mid is not None else ""
        is_paused = (
            (tid is not None and str(tid) in payload.paused_identifiers)
            or (bool(ckey) and ckey in payload.paused_identifiers)
            or (bool(disp) and disp in payload.paused_identifiers)
        )
        if tid is not None:
            extra["legacy_task_id"] = str(tid)

        mapped = {
            "legacy_key": lkey,
            "display_id": disp,
            "task_type": ttype if ttype in ("direct", "download", "forward", "batch_download") else "direct",
            "status": target_status,
            "is_paused": is_paused,
            "chat_id": cid,
            "message_id": mid,
            "source_chat_id": src_cid,
            "source_message_id": src_mid,
            "chat_title": str(extra.get("source_chat_title") or extra.get("chat_title") or payload.chat_titles.get(cid, "")),
            "url": str(t.get("url") or ""),
            "source_link": str(t.get("url") or ""),
            "from_user_id": safe_int(t.get("from_user_id")),
            "start_offset_id": safe_int(t.get("start_offset_id"), 0) or 0,
            "end_offset_id": safe_int(t.get("end_offset_id"), 0) or 0,
            "last_message_id": safe_int(t.get("last_message_id"), 0) or 0,
            "msg_limit": safe_int(t.get("limit"), 0) or 0,
            "download_filter": str(t.get("download_filter") or ""),
            "file_name": str(extra.get("filename") or ""),
            "save_path": str(extra.get("save_path") or ""),
            "total_size": safe_int(extra.get("total_size"), 0) or 0,
            "error_message": "",
            "created_at": _ts_to_dt(t.get("created_at")),
            "started_at": None,
            "completed_at": None,
            "failed_at": None,
            "extra_data": extra,
        }
        if target_status == "interrupted":
            payload.interrupted.append(mapped)
        else:
            payload.pending.append(mapped)

    # 6. task_counter.json
    c_date = str(counter.get("date") or "").strip()
    c_seq = safe_int(counter.get("seq"), 0) or 0
    if len(c_date) == 4 and c_date.isdigit():
        payload.counter_date = c_date
        payload.counter_seq = max(c_seq, payload.max_imported_display_seq.get(c_date, 0))
        payload.max_imported_display_seq[c_date] = payload.counter_seq

    return payload


def load_pg_config(config_path: Optional[Path], dsn_override: Optional[str]) -> Dict[str, Any]:
    """Resolve PostgreSQL connection config from CLI --dsn / DATABASE_URL / config.yaml."""
    if dsn_override:
        return {"dsn": dsn_override}
    env_url = os.environ.get("DATABASE_URL")
    if env_url:
        return {"dsn": env_url}
    if config_path and config_path.is_file():
        try:
            from ruamel import yaml as _ruamel_yaml
            y = _ruamel_yaml.YAML()
            with open(config_path, "r", encoding="utf-8") as f:
                cfg = y.load(f.read()) or {}
        except ImportError:
            raise RuntimeError("ruamel.yaml is required to read --config; or pass --dsn / DATABASE_URL")
        pg = (cfg.get("storage") or {}).get("postgres") if isinstance(cfg, dict) else None
        if isinstance(pg, dict):
            return dict(pg)
    return {}


def backup_json_files(log_dir: Path) -> Path:
    """Copy existing JSON files to log/backup_pre_pg_<YYYYMMDD_HHMMSS>/."""
    ts = time.strftime("%Y%m%d_%H%M%S")
    backup_dir = log_dir / f"backup_pre_pg_{ts}"
    backup_dir.mkdir(parents=True, exist_ok=True)
    copied = 0
    for name in _JSON_FILES:
        src = log_dir / name
        if src.is_file():
            shutil.copy2(src, backup_dir / name)
            copied += 1
    print(f"[backup] Copied {copied} JSON file(s) to {backup_dir}")
    return backup_dir


def _connect_pg(pg_cfg: Dict[str, Any]):
    try:
        import psycopg
        from psycopg.rows import dict_row
        from psycopg.types.json import Jsonb
    except ImportError as exc:
        raise RuntimeError(
            "psycopg>=3.1 is required for PostgreSQL migration. "
            "Install with: pip install 'psycopg[binary]>=3.1' 'psycopg_pool>=3.1'"
        ) from exc

    connect_timeout = int(pg_cfg.get("connect_timeout", 5))
    statement_timeout_ms = int(pg_cfg.get("statement_timeout_ms", 30000))
    kwargs: Dict[str, Any] = {
        "row_factory": dict_row,
        "connect_timeout": connect_timeout,
        "options": f"-c statement_timeout={statement_timeout_ms} -c timezone=Asia/Shanghai",
    }

    if pg_cfg.get("dsn"):
        dsn = str(pg_cfg["dsn"])
        if os.environ.get("TGDOWN_PG_PASSWORD"):
            kwargs["password"] = os.environ["TGDOWN_PG_PASSWORD"]
        conn = psycopg.connect(dsn, **kwargs)
    else:
        env_pw = os.environ.get("TGDOWN_PG_PASSWORD")
        pw = env_pw if env_pw not in (None, "") else str(pg_cfg.get("password", ""))
        conninfo = psycopg.conninfo.make_conninfo(
            host=str(pg_cfg.get("host", "127.0.0.1")),
            port=int(pg_cfg.get("port", 5432)),
            dbname=str(pg_cfg.get("dbname", "tgdown")),
            user=str(pg_cfg.get("user", "tgdown")),
            password=pw,
            sslmode=str(pg_cfg.get("sslmode", "prefer")),
        )
        conn = psycopg.connect(conninfo, **kwargs)

    return conn, Jsonb


def import_to_pg(conn: Any, Jsonb: Any, payload: MigrationPayload) -> Dict[str, int]:
    """Execute idempotent single-transaction import into PostgreSQL."""
    sql_init = _INIT_SQL_PATH.read_text(encoding="utf-8")
    stats = {
        "chat_titles_upserted": 0,
        "completed_inserted": 0,
        "failed_inserted": 0,
        "pending_inserted": 0,
        "interrupted_inserted": 0,
        "paused_updated": 0,
        "counters_upserted": 0,
    }

    with conn.cursor() as cur:
        # 1. Idempotent DDL
        cur.execute(sql_init)

        # 2. Chat titles
        for cid, title in payload.chat_titles.items():
            cur.execute(
                """
                INSERT INTO tgdown_chat_meta (chat_id, chat_title, updated_at)
                VALUES (%s, %s, NOW())
                ON CONFLICT (chat_id)
                DO UPDATE SET chat_title = EXCLUDED.chat_title, updated_at = NOW()
                """,
                (cid, title),
            )
            stats["chat_titles_upserted"] += 1

        # 3. Tasks (completed, failed, pending, interrupted)
        def _insert_task_row(row: Dict[str, Any]) -> bool:
            cur.execute(
                """
                INSERT INTO tgdown_tasks (
                    display_id, task_type, status, is_paused,
                    chat_id, message_id, source_chat_id, source_message_id,
                    chat_title, url, source_link, from_user_id,
                    start_offset_id, end_offset_id, last_message_id, msg_limit,
                    download_filter, file_name, save_path, total_size,
                    error_message, extra_data, legacy_key,
                    created_at, started_at, completed_at, failed_at,
                    paused_at, updated_at
                ) VALUES (
                    %s, %s, %s, %s,
                    %s, %s, %s, %s,
                    %s, %s, %s, %s,
                    %s, %s, %s, %s,
                    %s, %s, %s, %s,
                    %s, %s, %s,
                    COALESCE(%s, NOW()), %s, %s, %s,
                    CASE WHEN %s THEN NOW() ELSE NULL END, NOW()
                )
                ON CONFLICT DO NOTHING
                """,
                (
                    row["display_id"],
                    row["task_type"],
                    row["status"],
                    bool(row.get("is_paused", False)),
                    row["chat_id"],
                    row.get("message_id"),
                    row.get("source_chat_id"),
                    row.get("source_message_id"),
                    row.get("chat_title", ""),
                    row.get("url", ""),
                    row.get("source_link", ""),
                    row.get("from_user_id"),
                    int(row.get("start_offset_id", 0)),
                    int(row.get("end_offset_id", 0)),
                    int(row.get("last_message_id", 0)),
                    int(row.get("msg_limit", 0)),
                    row.get("download_filter", ""),
                    row.get("file_name", ""),
                    row.get("save_path", ""),
                    int(row.get("total_size", 0)),
                    row.get("error_message", ""),
                    Jsonb(row.get("extra_data") or {}),
                    row["legacy_key"],
                    row.get("created_at"),
                    row.get("started_at"),
                    row.get("completed_at"),
                    row.get("failed_at"),
                    bool(row.get("is_paused", False)),
                ),
            )
            return cur.rowcount > 0

        for r in payload.completed:
            if _insert_task_row(r):
                stats["completed_inserted"] += 1
        for r in payload.failed:
            if _insert_task_row(r):
                stats["failed_inserted"] += 1
        for r in payload.pending:
            if _insert_task_row(r):
                stats["pending_inserted"] += 1
        for r in payload.interrupted:
            if _insert_task_row(r):
                stats["interrupted_inserted"] += 1

        # 4. Sync paused markers onto matching non-completed rows
        # Never match against newly assigned BIGSERIAL `id` (would hit unrelated rows).
        for ident in sorted(payload.paused_identifiers):
            parsed_ckey = parse_composite_key(ident)
            clauses = ["display_id = %s", "extra_data->>'legacy_task_id' = %s"]
            params: List[Any] = [ident, ident]
            if parsed_ckey is not None:
                clauses.append("(chat_id = %s AND message_id = %s)")
                params.extend([parsed_ckey[0], parsed_ckey[1]])
            cur.execute(
                f"""
                UPDATE tgdown_tasks
                SET is_paused = TRUE, paused_at = COALESCE(paused_at, NOW()), updated_at = NOW()
                WHERE ({' OR '.join(clauses)})
                  AND status IN ('pending', 'fetching', 'downloading')
                """,
                params,
            )
            stats["paused_updated"] += cur.rowcount

        # 5. Upsert daily task counters (take GREATEST)
        for d_str, seq in sorted(payload.max_imported_display_seq.items()):
            if seq <= 0:
                continue
            cur.execute(
                """
                INSERT INTO tgdown_task_counter (counter_date, last_seq, updated_at)
                VALUES (%s, %s, NOW())
                ON CONFLICT (counter_date)
                DO UPDATE SET
                    last_seq = GREATEST(tgdown_task_counter.last_seq, EXCLUDED.last_seq),
                    updated_at = NOW()
                """,
                (d_str[:4], int(seq)),
            )
            stats["counters_upserted"] += 1

        # 6. Align BIGSERIAL sequence to GREATEST(MAX(id), 1)
        cur.execute(
            """
            SELECT setval(
                pg_get_serial_sequence('tgdown_tasks', 'id'),
                GREATEST((SELECT COALESCE(MAX(id), 1) FROM tgdown_tasks), 1),
                (SELECT EXISTS (SELECT 1 FROM tgdown_tasks))
            )
            """
        )

    conn.commit()
    return stats


def verify_migration(
    conn: Any,
    payload: MigrationPayload,
    sample_size: int = 20,
    seed: int = 42,
) -> Tuple[bool, List[str]]:
    """Compare per-category counts and up to 20 sampled records field-by-field.

    Returns (ok, deviations_list). Any deviation makes ok=False (caller exits non-zero).
    """
    deviations: List[str] = []

    with conn.cursor() as cur:
        # 1. Per-category count verification (scoped by legacy_key prefix for exact parity)
        cur.execute("SELECT COUNT(*) AS cnt FROM tgdown_chat_meta")
        pg_chat_cnt = int(cur.fetchone()["cnt"])
        if pg_chat_cnt < len(payload.chat_titles):
            deviations.append(
                f"chat_titles count mismatch: source={len(payload.chat_titles)}, pg={pg_chat_cnt}"
            )

        category_checks = [
            ("completed", "json:completed:%", len(payload.completed)),
            ("failed", "json:failed:%", len(payload.failed)),
            ("pending", "json:task:%", len(payload.pending)),
            ("interrupted", "json:task:%", len(payload.interrupted)),
        ]
        print("\n=== Migration Verification Summary ===")
        print(f"  chat_titles : source={len(payload.chat_titles):>6} | pg={pg_chat_cnt:>6}")

        for status_name, prefix, expected_cnt in category_checks:
            cur.execute(
                "SELECT COUNT(*) AS cnt FROM tgdown_tasks WHERE status = %s AND legacy_key LIKE %s",
                (status_name, prefix),
            )
            actual_cnt = int(cur.fetchone()["cnt"])
            marker = "OK" if actual_cnt == expected_cnt else "MISMATCH"
            print(f"  {status_name:<11} : source={expected_cnt:>6} | pg={actual_cnt:>6} [{marker}]")
            if actual_cnt != expected_cnt:
                deviations.append(
                    f"{status_name} count mismatch: source={expected_cnt}, pg={actual_cnt}"
                )

        # Paused count on imported pending tasks
        expected_paused = sum(1 for r in payload.pending if r.get("is_paused"))
        cur.execute(
            "SELECT COUNT(*) AS cnt FROM tgdown_tasks WHERE status = 'pending' AND is_paused = TRUE AND legacy_key LIKE 'json:task:%'"
        )
        pg_paused = int(cur.fetchone()["cnt"])
        marker = "OK" if pg_paused == expected_paused else "MISMATCH"
        print(f"  {'paused':<11} : source={expected_paused:>6} | pg={pg_paused:>6} [{marker}]")
        if pg_paused != expected_paused:
            deviations.append(f"paused count mismatch: source={expected_paused}, pg={pg_paused}")

        # Counter check
        if payload.counter_date and payload.counter_seq > 0:
            cur.execute(
                "SELECT last_seq FROM tgdown_task_counter WHERE counter_date = %s",
                (payload.counter_date,),
            )
            crow = cur.fetchone()
            pg_seq = int(crow["last_seq"]) if crow else 0
            marker = "OK" if pg_seq >= payload.counter_seq else "MISMATCH"
            print(
                f"  counter[{payload.counter_date}]: source={payload.counter_seq:>6} | pg={pg_seq:>6} [{marker}]"
            )
            if pg_seq < payload.counter_seq:
                deviations.append(
                    f"counter[{payload.counter_date}] mismatch: source={payload.counter_seq}, pg={pg_seq}"
                )

        # 2. Field-level sample verification (up to 20 records across completed, failed, pending, interrupted)
        all_source = payload.completed + payload.failed + payload.pending + payload.interrupted
        rng = random.Random(seed)
        sample = all_source if len(all_source) <= sample_size else rng.sample(all_source, sample_size)
        checked_samples = 0

        for src in sample:
            cur.execute(
                """
                SELECT display_id, status, is_paused, chat_id, message_id,
                       file_name, total_size, error_message
                FROM tgdown_tasks
                WHERE legacy_key = %s
                """,
                (src["legacy_key"],),
            )
            pg_row = cur.fetchone()
            if pg_row is None:
                deviations.append(f"sample missing in PG: legacy_key={src['legacy_key']}")
                continue

            checks = [
                ("chat_id", int(src["chat_id"]), int(pg_row["chat_id"])),
                ("message_id", src.get("message_id"), pg_row.get("message_id")),
                ("display_id", str(src["display_id"]), str(pg_row["display_id"])),
                ("status", str(src["status"]), str(pg_row["status"])),
                ("is_paused", bool(src.get("is_paused", False)), bool(pg_row["is_paused"])),
                ("file_name", str(src.get("file_name", "")), str(pg_row["file_name"])),
                ("total_size", int(src.get("total_size", 0)), int(pg_row["total_size"])),
                ("error_message", str(src.get("error_message", "")), str(pg_row["error_message"])),
            ]
            for fname, exp, act in checks:
                if exp != act:
                    deviations.append(
                        f"sample field mismatch ({src['legacy_key']}).{fname}: expected={exp!r}, actual={act!r}"
                    )
            checked_samples += 1

        print(f"  field sample: checked {checked_samples}/{len(sample)} records")

    return len(deviations) == 0, deviations


def print_dry_run_report(payload: MigrationPayload, log_dir: Path, pg_cfg: Dict[str, Any]) -> None:
    target = mask_dsn(str(pg_cfg["dsn"])) if pg_cfg.get("dsn") else (mask_pg_config(pg_cfg) if pg_cfg else "(not configured)")
    print("=== DRY-RUN: JSON -> PostgreSQL Migration Plan ===")
    print(f"  source log_dir : {log_dir}")
    print(f"  target PG      : {target}")
    print(f"  chat_titles    : {len(payload.chat_titles)}")
    print(f"  completed      : {len(payload.completed)}")
    print(f"  failed         : {len(payload.failed)}")
    print(f"  pending        : {len(payload.pending)} (paused={sum(1 for r in payload.pending if r.get('is_paused'))})")
    print(f"  interrupted    : {len(payload.interrupted)}")
    print(f"  skipped tasks  : {payload.skipped_bot_tasks} (config/retry/duplicate)")
    print(f"  paused keys    : {len(payload.paused_identifiers)}")
    print(f"  counter        : date={payload.counter_date or '-'} seq={payload.counter_seq}")
    print(f"  all counters   : {payload.max_imported_display_seq}")
    print("  (dry-run mode: no PostgreSQL writes performed)")


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Idempotent JSON (log/*.json) -> PostgreSQL migration and verification tool."
    )
    parser.add_argument("--config", default="config.yaml", help="Path to config.yaml (default: config.yaml)")
    parser.add_argument("--dsn", default=None, help="PostgreSQL DSN override (or set DATABASE_URL env var)")
    parser.add_argument("--log-dir", default="./log", help="Directory containing the 4 JSON files (default: ./log)")
    parser.add_argument("--dry-run", action="store_true", help="Parse and print migration plan without writing to PG")
    parser.add_argument("--verify", action="store_true", help="Verify counts + 20-record sample after import (non-zero on deviation)")
    parser.add_argument("--verify-only", action="store_true", help="Only run verification against PG without importing")
    parser.add_argument("--backup", dest="backup", action="store_true", default=True, help="Backup JSON files before import (default: True)")
    parser.add_argument("--no-backup", dest="backup", action="store_false", help="Skip pre-import JSON backup")
    parser.add_argument("--sample-size", type=int, default=20, help="Number of records for field-level verification (default: 20)")
    args = parser.parse_args(argv)

    log_dir = Path(args.log_dir).resolve()
    config_path = Path(args.config).resolve() if args.config else None

    if not log_dir.is_dir():
        print(f"ERROR: log directory not found: {log_dir}", file=sys.stderr)
        return 2

    payload = load_json_sources(log_dir)
    pg_cfg = load_pg_config(config_path, args.dsn)

    if args.dry_run:
        print_dry_run_report(payload, log_dir, pg_cfg)
        return 0

    if not pg_cfg:
        print(
            "ERROR: No PostgreSQL config found. Provide --dsn, DATABASE_URL, or --config with storage.postgres.",
            file=sys.stderr,
        )
        return 2

    target_desc = mask_dsn(str(pg_cfg["dsn"])) if pg_cfg.get("dsn") else mask_pg_config(pg_cfg)
    print(f"[migrate] Connecting to PostgreSQL: {target_desc}")
    conn, Jsonb = _connect_pg(pg_cfg)
    try:
        if not args.verify_only:
            if args.backup:
                backup_json_files(log_dir)
            stats = import_to_pg(conn, Jsonb, payload)
            print(f"[migrate] Import committed: {stats}")

        if args.verify or args.verify_only:
            ok, deviations = verify_migration(conn, payload, sample_size=args.sample_size)
            if not ok:
                print("\nERROR: Verification FAILED with deviations:", file=sys.stderr)
                for d in deviations:
                    print(f"  - {d}", file=sys.stderr)
                return 1
            print("\n[verify] PASSED: all counts and sampled fields match 100%.")
        return 0
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(main())
