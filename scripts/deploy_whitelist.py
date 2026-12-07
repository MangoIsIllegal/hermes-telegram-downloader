#!/usr/bin/env python3
"""Whitelist one-way deployer: local git repository -> NAS target directory.

IMPORTANT OPERATIONAL RULES:
- Strict ONE-WAY flow only: local dev repo -> NAS build/deploy target.
- NAS 实例目录禁 git 操作（严禁在 NAS 运行实例目录执行 git init / git pull / git push 或反向同步回本地仓库）。
- Explicitly NEVER syncs runtime/secret assets:
  config.yaml, data.yaml, bot.yaml, docker-compose.yaml, .env*,
  sessions/, log/, temp/, downloads/, exports/, .git/.

Configuration (priority: CLI args > config JSON > environment variables):
  Create a local gitignored `deploy.local.json` (never commit it):
    {
      "host": "<nas-host-or-ip>",
      "user": "<ssh-user>",
      "port": 22,
      "remote_dir": "/path/to/nas/tgdown-src",
      "method": "auto"
    }
  Or set env vars:
    TGDOWN_NAS_HOST, TGDOWN_NAS_USER, TGDOWN_NAS_PORT, TGDOWN_NAS_DIR, TGDOWN_DEPLOY_METHOD

Usage:
  python scripts/deploy_whitelist.py --dry-run
  python scripts/deploy_whitelist.py --config deploy.local.json --dry-run
  python scripts/deploy_whitelist.py --config deploy.local.json
"""

from __future__ import annotations

import argparse
import io
import json
import os
import shutil
import subprocess
import sys
import tarfile
from pathlib import Path
from typing import List, Optional, Sequence, Set

# Explicit root-level code/build files allowed to sync
WHITELIST_ROOT_FILES: Sequence[str] = (
    "media_downloader.py",
    "Dockerfile",
    "requirements.txt",
    ".dockerignore",
)

# Explicit module/*.py allowlist (no wildcard blind sync)
WHITELIST_MODULE_FILES: Sequence[str] = (
    "module/__init__.py",
    "module/app.py",
    "module/bot.py",
    "module/cloud_drive.py",
    "module/download_stat.py",
    "module/filter.py",
    "module/get_chat_history_v2.py",
    "module/language.py",
    "module/group_caption.py",
    "module/naming.py",
    "module/notify.py",
    "module/pin_status.py",
    "module/pyrogram_extension.py",
    "module/runtime.py",
    "module/send_media_group_v2.py",
    "module/task_store.py",
    "module/throttle.py",
    "module/web.py",
)

# Explicit subdirectories allowed to sync (filtered against forbidden rules)
WHITELIST_DIRS: Sequence[str] = (
    "module/dedupe",
    "module/patches",
    "module/storage",
    "module/templates",
    "module/static",
    "utils",
)

# Explicit operational scripts allowed to sync (migration & naming tooling)
WHITELIST_SCRIPT_FILES: Sequence[str] = (
    "scripts/dump_channel.py",
    "scripts/migrate_json_to_pg.py",
    "scripts/rename_bad_names.py",
    "scripts/test_naming.py",
)

# Critical files asserted to exist in the resolved deploy set (S3 guard)
REQUIRED_CRITICAL_FILES: Sequence[str] = (
    "media_downloader.py",
    "Dockerfile",
    "requirements.txt",
    "module/notify.py",
    "module/pin_status.py",
    "module/runtime.py",
    "module/throttle.py",
    "module/patches/pyrogram_patches.py",
    "module/storage/__init__.py",
    "module/storage/base.py",
    "module/storage/file_backend.py",
    "module/storage/pg_backend.py",
    "module/storage/migrations/001_init.sql",
    "module/storage/migrations/002_dedupe_index.sql",
    "module/dedupe/__init__.py",
    "module/dedupe/service.py",
    "module/dedupe/store.py",
    "module/dedupe/matcher.py",
)

# Hard-blocked path components & filenames (defense-in-depth)
FORBIDDEN_NAMES: Set[str] = {
    "config.yaml",
    "data.yaml",
    "bot.yaml",
    "docker-compose.yaml",
    "docker-compose.override.yaml",
    "docker-compose.nas.yaml",
    "docker-compose.local.yaml",
    "deploy.local.json",
    "deploy.local.yaml",
    ".env",
    ".git",
    "sessions",
    "log",
    "logs",
    "temp",
    "downloads",
    "exports",
    "__pycache__",
}

FORBIDDEN_SUFFIXES: Sequence[str] = (
    ".pyc",
    ".pyo",
    ".pyd",
    ".session",
    ".session-journal",
    ".session-wal",
    ".session-shm",
    ".bak",
    ".log",
    ".zip",
)


def _is_forbidden(rel_path: Path) -> bool:
    parts = rel_path.parts
    for part in parts:
        if part in FORBIDDEN_NAMES:
            return True
        if part.startswith(".env.") and part != ".env.example":
            return True
    name = rel_path.name.lower()
    if any(name.endswith(suf) for suf in FORBIDDEN_SUFFIXES):
        return True
    return False


def collect_whitelist_files(repo_root: Path) -> List[Path]:
    """Resolve and validate the exact list of repo-relative files to deploy."""
    selected: List[Path] = []
    seen: Set[str] = set()

    def _add(rel_str: str):
        rel = Path(rel_str)
        norm = rel.as_posix()
        if norm in seen:
            return
        if _is_forbidden(rel):
            raise RuntimeError(f"Refusing to include forbidden path: {norm}")
        abs_path = repo_root / rel
        if not abs_path.is_file():
            raise FileNotFoundError(f"Whitelisted file not found: {norm}")
        seen.add(norm)
        selected.append(rel)

    for rel_str in WHITELIST_ROOT_FILES:
        _add(rel_str)

    for rel_str in WHITELIST_MODULE_FILES:
        _add(rel_str)

    for rel_str in WHITELIST_SCRIPT_FILES:
        _add(rel_str)

    for dir_rel in WHITELIST_DIRS:
        base = repo_root / dir_rel
        if not base.is_dir():
            raise FileNotFoundError(f"Whitelisted directory not found: {dir_rel}")
        dir_count = 0
        for root, dirs, files in os.walk(base):
            # Prune forbidden directories in place
            dirs[:] = sorted(d for d in dirs if d not in FORBIDDEN_NAMES)
            for fname in sorted(files):
                abs_f = Path(root) / fname
                rel_f = abs_f.relative_to(repo_root)
                if _is_forbidden(rel_f):
                    continue
                norm = rel_f.as_posix()
                dir_count += 1
                if norm not in seen:
                    seen.add(norm)
                    selected.append(rel_f)
        if dir_count == 0:
            raise FileNotFoundError(f"Whitelisted directory contains no deployable files: {dir_rel}")

    missing_critical = [p for p in REQUIRED_CRITICAL_FILES if p not in seen]
    if missing_critical:
        raise FileNotFoundError(
            f"Deploy whitelist missing critical files: {', '.join(missing_critical)}"
        )

    return sorted(selected, key=lambda p: p.as_posix())


def run_secret_check(repo_root: Path, rel_files: Sequence[Path]) -> bool:
    """Run scripts/check_secrets.py on all files in the deploy whitelist."""
    checker = repo_root / "scripts" / "check_secrets.py"
    if not checker.is_file():
        print("WARNING: scripts/check_secrets.py not found; skipping secret scan.", file=sys.stderr)
        return True
    cmd = [sys.executable, str(checker), "--files", *[p.as_posix() for p in rel_files]]
    proc = subprocess.run(cmd, cwd=str(repo_root), check=False)
    return proc.returncode == 0


def load_deploy_config(config_path: Optional[Path]) -> dict:
    """Load NAS target settings from optional local JSON config + environment."""
    cfg: dict = {}
    if config_path and config_path.is_file():
        with open(config_path, "r", encoding="utf-8") as f:
            data = json.load(f)
            if isinstance(data, dict):
                cfg.update(data)
    env_map = {
        "host": "TGDOWN_NAS_HOST",
        "user": "TGDOWN_NAS_USER",
        "port": "TGDOWN_NAS_PORT",
        "remote_dir": "TGDOWN_NAS_DIR",
        "method": "TGDOWN_DEPLOY_METHOD",
    }
    for key, env_name in env_map.items():
        val = os.environ.get(env_name)
        if val and key not in cfg:
            cfg[key] = int(val) if key == "port" else val
    return cfg


def build_tar_bytes(repo_root: Path, rel_files: Sequence[Path]) -> bytes:
    """Pack whitelisted files into an in-memory POSIX tar archive."""
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tf:
        for rel in rel_files:
            tf.add(repo_root / rel, arcname=rel.as_posix(), recursive=False)
    return buf.getvalue()


def deploy_via_rsync(
    repo_root: Path,
    rel_files: Sequence[Path],
    host: str,
    user: str,
    port: int,
    remote_dir: str,
    dry_run: bool,
) -> int:
    ssh_cmd = f"ssh -p {port}"
    target = f"{user}@{host}:{remote_dir.rstrip('/')}/"
    cmd = [
        "rsync",
        "-av",
        "--relative",
        "--files-from=-",
        "-e",
        ssh_cmd,
    ]
    if dry_run:
        cmd.append("--dry-run")
    cmd.extend([".", target])

    file_list_input = "\n".join(p.as_posix() for p in rel_files) + "\n"
    if dry_run:
        print(f"[DRY-RUN] Would run: {' '.join(cmd)}")
        return 0
    proc = subprocess.run(
        cmd,
        cwd=str(repo_root),
        input=file_list_input.encode("utf-8"),
        check=False,
    )
    return proc.returncode


def deploy_via_ssh_tar(
    repo_root: Path,
    rel_files: Sequence[Path],
    host: str,
    user: str,
    port: int,
    remote_dir: str,
    dry_run: bool,
) -> int:
    # Single-quote remote_dir safely for remote sh
    safe_dir = "'" + remote_dir.replace("'", "'\"'\"'") + "'"
    remote_cmd = f"mkdir -p {safe_dir} && tar -xf - -C {safe_dir}"
    cmd = ["ssh", "-p", str(port), f"{user}@{host}", remote_cmd]
    if dry_run:
        print(f"[DRY-RUN] Would stream tar archive ({len(rel_files)} files) via: {' '.join(cmd)}")
        return 0
    payload = build_tar_bytes(repo_root, rel_files)
    proc = subprocess.run(cmd, input=payload, check=False)
    return proc.returncode


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=(
            "One-way whitelist deployer to NAS target (NEVER syncs config.yaml, "
            "data.yaml, docker-compose.yaml, sessions/, log/, temp/)."
        )
    )
    parser.add_argument(
        "--config",
        default="deploy.local.json",
        help="Path to local deploy JSON config (default: deploy.local.json).",
    )
    parser.add_argument("--host", help="NAS SSH hostname or IP.")
    parser.add_argument("--user", help="NAS SSH username.")
    parser.add_argument("--port", type=int, help="NAS SSH port (default: 22).")
    parser.add_argument("--remote-dir", help="NAS target code directory.")
    parser.add_argument(
        "--method",
        choices=("auto", "rsync", "ssh-tar"),
        help="Transport method (default: auto).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Preview whitelist files and commands without transferring anything.",
    )
    parser.add_argument(
        "--skip-secret-check",
        action="store_true",
        help="Skip scripts/check_secrets.py pre-flight scan (not recommended).",
    )
    args = parser.parse_args(argv)

    repo_root = Path(__file__).resolve().parent.parent
    cfg_path = Path(args.config)
    if not cfg_path.is_absolute():
        cfg_path = repo_root / cfg_path
    cfg = load_deploy_config(cfg_path)

    host = args.host or cfg.get("host", "")
    user = args.user or cfg.get("user", "")
    port = int(args.port or cfg.get("port", 22))
    remote_dir = args.remote_dir or cfg.get("remote_dir", "")
    method = args.method or cfg.get("method", "auto")

    rel_files = collect_whitelist_files(repo_root)

    print(f"Whitelist resolved: {len(rel_files)} files (one-way deploy)")
    print("Explicitly excluded: config.yaml, data.yaml, docker-compose.yaml, sessions/, log/, temp/, downloads/, .git/")
    for p in rel_files:
        print(f"  + {p.as_posix()}")

    if not args.skip_secret_check:
        print("\nRunning pre-deploy secret scan on whitelisted files...")
        if not run_secret_check(repo_root, rel_files):
            print("Deploy aborted due to secret scan failure.", file=sys.stderr)
            return 1

    if method == "auto":
        method = "rsync" if shutil.which("rsync") else "ssh-tar"

    if args.dry_run:
        target_desc = (
            f"{user or '<user>'}@{host or '<nas-host>'}:{remote_dir or '<remote-dir>'} (port {port})"
        )
        print(f"\n[DRY-RUN] Target: {target_desc}")
        print(f"[DRY-RUN] Method: {method}")
        print("[DRY-RUN] Reminder: NAS 实例目录禁 git 操作 (no git pull/push on NAS instance dir).")
        if host and user and remote_dir:
            if method == "rsync":
                return deploy_via_rsync(repo_root, rel_files, host, user, port, remote_dir, dry_run=True)
            return deploy_via_ssh_tar(repo_root, rel_files, host, user, port, remote_dir, dry_run=True)
        print("[DRY-RUN] No target configured yet; pass --config deploy.local.json or --host/--user/--remote-dir.")
        return 0

    if not (host and user and remote_dir):
        print(
            "ERROR: Missing NAS target settings (host, user, remote_dir). "
            "Provide deploy.local.json, env vars, or CLI flags.",
            file=sys.stderr,
        )
        return 2

    print(f"\nDeploying {len(rel_files)} files to {user}@{host}:{remote_dir} via {method}...")
    if method == "rsync":
        rc = deploy_via_rsync(repo_root, rel_files, host, user, port, remote_dir, dry_run=False)
    else:
        rc = deploy_via_ssh_tar(repo_root, rel_files, host, user, port, remote_dir, dry_run=False)

    if rc == 0:
        print("Deploy complete. Reminder: NAS 实例目录禁 git 操作.")
    else:
        print(f"Deploy failed with exit code {rc}.", file=sys.stderr)
    return rc


if __name__ == "__main__":
    sys.exit(main())
