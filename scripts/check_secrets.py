#!/usr/bin/env python3
"""Pre-commit / pre-deploy secret & sensitive data scanner for tgdown.

Default mode scans git staged changes (`git diff --cached`) and staged file paths.
Optionally accepts explicit file paths via `--files` (or `--all` for tracked files).

Exit codes:
    0 - No sensitive patterns detected
    1 - One or more sensitive files/patterns detected (lists file:line)
    2 - Invocation / git error
"""

from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Iterable, List, Sequence, Tuple

# Repo-relative paths skipped for content pattern scanning (the scanner itself
# contains pattern definitions that would otherwise match its own rules).
SELF_SKIP_PATHS = {
    "scripts/check_secrets.py",
}

# Inline opt-out marker for verified false positives in docs/examples
INLINE_ALLOW_MARKER = "check-secrets: allow"

# 1. Forbidden file path patterns (staged / target filenames)
FORBIDDEN_FILE_PATTERNS: List[Tuple[str, re.Pattern]] = [
    (
        "Forbidden config/data file",
        re.compile(r"(?:^|/)(?:config|data|bot)(?:\.[^/]+)?\.ya?ml$", re.IGNORECASE),
    ),
    (
        "Forbidden .env file",
        re.compile(r"(?:^|/)\.env(?:\.[^/]+)?$", re.IGNORECASE),
    ),
    (
        "Forbidden Telegram session file",
        re.compile(r"\.session(?:-(?:wal|shm|journal))?$", re.IGNORECASE),
    ),
    (
        "Forbidden runtime directory file",
        re.compile(r"(?:^|/)(?:log|logs|sessions|temp|downloads|exports)/", re.IGNORECASE),
    ),
    (
        "Forbidden local/NAS compose or deploy config",
        re.compile(
            r"(?:^|/)(?:docker-compose\.(?:nas|local|override)\.ya?ml|docker-compose\.yaml\.bak.*|deploy\.local\.(?:json|ya?ml))$",
            re.IGNORECASE,
        ),
    ),
    (
        "Forbidden backup archive",
        re.compile(r"(?:^|/)backup_pre_pg_[^/]+/|\.zip$", re.IGNORECASE),
    ),
]

# Allowed template files that would otherwise match forbidden config patterns
ALLOWED_TEMPLATE_RE = re.compile(
    r"(?:^|/)(?:config\.yaml\.example|docker-compose\.example\.ya?ml|\.env\.example)$",
    re.IGNORECASE,
)

# Placeholder values exempted from password/secret/chat_id rules
PLACEHOLDER_VALUE_RE = re.compile(
    r"^(?:your[_-].*|<[^>]+>|change[_-]?me|example|placeholder|dummy|xxx+|test|none|null|true|false|\$\{[^}]+\}|os\.environ.*|secrets\.token_hex.*)$",
    re.IGNORECASE,
)

DOC_EXAMPLE_CHAT_IDS = {
    "-1001234567890",
    "-100123456789",
    "-10012345678",
    "-100123456",
    "-100123",
}

# 2. Content patterns (checked line by line on added/target lines)
CONTENT_RULES: List[Tuple[str, re.Pattern]] = [
    (
        "Telegram api_id credential",
        re.compile(r"""\bapi_id\s*[:=]\s*['"]?\d{6,10}['"]?\b""", re.IGNORECASE),
    ),
    (
        "Telegram api_hash credential (32-64 hex)",
        re.compile(
            r"""\bapi_hash\s*[:=]\s*['"]?[0-9a-fA-F]{32,64}['"]?\b""", re.IGNORECASE
        ),
    ),
    (
        "64-char hex secret/key literal",
        re.compile(r"""(?<![0-9a-fA-F/])[0-9a-fA-F]{64}(?![0-9a-fA-F])"""),
    ),
    (
        "Telegram bot_token",
        re.compile(r"""\b\d{8,12}:[A-Za-z0-9_-]{30,}\b"""),
    ),
    (
        "Hardcoded password/secret/token assignment",
        re.compile(
            r"""\b(?:password|passwd|[a-z0-9_]*_secret|secret_key|access_token|bot_token)\s*[:=]\s*['"]([^'"]{4,})['"]""",
            re.IGNORECASE,
        ),
    ),
    (
        "Hardcoded YAML password/secret value",
        re.compile(
            r"""^\s*(?:password|passwd|[a-z0-9_]*_secret|secret_key)\s*:\s*(?!['"]\s*['"]|["']?$|\s*#)(\S{4,})""",
            re.IGNORECASE,
        ),
    ),
    (
        "Database URI with embedded password",
        re.compile(r"""postgres(?:ql)?://[^:\s/]+:[^@\s]+@""", re.IGNORECASE),
    ),
    (
        "Private Telegram chat_id (-100...)",
        re.compile(r"""\bchat_id\s*[:=]\s*['"]?(-100\d{7,})['"]?""", re.IGNORECASE),
    ),
    (
        "Intranet IP (192.168.x.x)",
        re.compile(r"""\b192\.168\.\d{1,3}\.\d{1,3}\b"""),
    ),
    (
        "Intranet IP (172.16-31.x.x)",
        re.compile(r"""\b172\.(?:1[6-9]|2\d|3[01])\.\d{1,3}\.\d{1,3}\b"""),
    ),
    (
        "Tailscale CGNAT IP (100.64-127.x.x)",
        re.compile(r"""\b100\.(?:6[4-9]|[7-9]\d|1[01]\d|12[0-7])\.\d{1,3}\.\d{1,3}\b"""),
    ),
    (
        "Private host PG port (:54331)",
        re.compile(r""":54331\b"""),
    ),
    (
        "NAS volume path (/volumeN/...)",
        re.compile(r"""/volume\d+/[^\s'"]+""", re.IGNORECASE),
    ),
    (
        "Personal Windows absolute path",
        re.compile(r"""[A-Za-z]:\\(?:Users|\u684c\u9762)\\""", re.IGNORECASE),
    ),
    (
        "Personal path/identity keyword",
        # M13: Require path separator around '桌面' so UI docs discussing '桌面端/桌面布局'
        # don't false-positive while personal Windows/Linux desktop paths are still blocked.
        re.compile(r"""(?:[\\/]\u684c\u9762|\u684c\u9762[\\/]|\bHenry\b|henry\u4e2a\u4eba\u8d44\u6599)""", re.IGNORECASE),
    ),
]


def _normalize_path(path_str: str) -> str:
    return path_str.replace("\\", "/").lstrip("./")


def _is_forbidden_filename(path_str: str) -> Tuple[bool, str]:
    norm = _normalize_path(path_str)
    if ALLOWED_TEMPLATE_RE.search(norm):
        return False, ""
    for label, pattern in FORBIDDEN_FILE_PATTERNS:
        if pattern.search(norm):
            return True, label
    return False, ""


def _is_false_positive(rule_name: str, match: re.Match, line: str) -> bool:
    if INLINE_ALLOW_MARKER in line:
        return True
    if rule_name.startswith("Hardcoded ") and match.lastindex:
        val = match.group(1).strip().strip("'\"")
        if not val or PLACEHOLDER_VALUE_RE.match(val):
            return True
    if rule_name.startswith("Private Telegram chat_id") and match.lastindex:
        cid = match.group(1)
        if cid in DOC_EXAMPLE_CHAT_IDS:
            return True
    return False


def scan_lines(file_path: str, lines: Iterable[Tuple[int, str]]) -> List[str]:
    """Scan (line_no, line_text) pairs and return formatted violation messages."""
    norm = _normalize_path(file_path)
    if norm in SELF_SKIP_PATHS:
        return []

    findings: List[str] = []
    for line_no, line in lines:
        for rule_name, pattern in CONTENT_RULES:
            for m in pattern.finditer(line):
                if _is_false_positive(rule_name, m, line):
                    continue
                snippet = line.strip()
                if len(snippet) > 120:
                    snippet = snippet[:117] + "..."
                findings.append(f"{norm}:{line_no}: [{rule_name}] {snippet}")
                break  # one finding per rule per line
    return findings


def scan_file_on_disk(file_path: Path, repo_root: Path) -> List[str]:
    """Scan a single file on disk (filename check + full content scan)."""
    try:
        rel = _normalize_path(str(file_path.resolve().relative_to(repo_root.resolve())))
    except ValueError:
        rel = _normalize_path(str(file_path))

    findings: List[str] = []
    forbidden, reason = _is_forbidden_filename(rel)
    if forbidden:
        findings.append(f"{rel}:0: [{reason}] Forbidden file must not be committed/deployed")

    if not file_path.is_file():
        return findings

    try:
        raw = file_path.read_bytes()
    except OSError as exc:
        return findings + [f"{rel}:0: [ReadError] {exc}"]

    if b"\x00" in raw[:4096]:
        # Binary file: skip text regex scanning
        return findings

    text = raw.decode("utf-8", errors="replace")
    numbered = ((idx, line) for idx, line in enumerate(text.splitlines(), start=1))
    findings.extend(scan_lines(rel, numbered))
    return findings


def _run_git(args: Sequence[str], cwd: Path) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["git", *args],
        cwd=str(cwd),
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
    )


def scan_staged(repo_root: Path) -> Tuple[List[str], int]:
    """Scan git staged filenames and staged added lines (`git diff --cached`)."""
    findings: List[str] = []

    name_proc = _run_git(
        ["diff", "--cached", "--name-only", "--diff-filter=ACMR"], repo_root
    )
    if name_proc.returncode != 0:
        print(
            f"ERROR: git diff --cached failed: {name_proc.stderr.strip()}",
            file=sys.stderr,
        )
        return findings, 2

    staged_files = [line.strip() for line in name_proc.stdout.splitlines() if line.strip()]
    for rel in staged_files:
        forbidden, reason = _is_forbidden_filename(rel)
        if forbidden:
            findings.append(
                f"{_normalize_path(rel)}:0: [{reason}] Forbidden file staged in git index"
            )

    diff_proc = _run_git(
        ["diff", "--cached", "--unified=0", "--no-color", "--diff-filter=ACMR"],
        repo_root,
    )
    if diff_proc.returncode != 0:
        print(
            f"ERROR: git diff --cached content check failed: {diff_proc.stderr.strip()}",
            file=sys.stderr,
        )
        return findings, 2

    current_file: str | None = None
    current_line = 0
    hunk_re = re.compile(r"^@@ -\d+(?:,\d+)? \+(\d+)(?:,\d+)? @@")
    staged_added: dict[str, List[Tuple[int, str]]] = {}

    for raw_line in diff_proc.stdout.splitlines():
        if raw_line.startswith("+++ b/"):
            current_file = _normalize_path(raw_line[6:])
            current_line = 0
            continue
        if raw_line.startswith("+++ /dev/null"):
            current_file = None
            continue
        if raw_line.startswith("@@ "):
            m = hunk_re.match(raw_line)
            if m:
                current_line = int(m.group(1))
            continue
        if current_file is None:
            continue
        if raw_line.startswith("+") and not raw_line.startswith("+++"):
            staged_added.setdefault(current_file, []).append(
                (current_line, raw_line[1:])
            )
            current_line += 1

    for rel, lines in staged_added.items():
        findings.extend(scan_lines(rel, lines))

    return findings, (1 if findings else 0)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Scan git staged changes or specified files for secrets/sensitive info."
    )
    parser.add_argument(
        "--files",
        nargs="+",
        help="Scan specific file paths instead of git staged changes.",
    )
    parser.add_argument(
        "--all",
        action="store_true",
        help="Scan all git-tracked files in the repository.",
    )
    args = parser.parse_args(argv)

    repo_root = Path(__file__).resolve().parent.parent

    if args.files:
        findings: List[str] = []
        for f in args.files:
            p = Path(f)
            if not p.is_absolute():
                p = repo_root / p
            findings.extend(scan_file_on_disk(p, repo_root))
        exit_code = 1 if findings else 0
    elif args.all:
        ls_proc = _run_git(["ls-files"], repo_root)
        if ls_proc.returncode != 0:
            print(f"ERROR: git ls-files failed: {ls_proc.stderr.strip()}", file=sys.stderr)
            return 2
        findings = []
        for rel in ls_proc.stdout.splitlines():
            rel = rel.strip()
            if rel:
                findings.extend(scan_file_on_disk(repo_root / rel, repo_root))
        exit_code = 1 if findings else 0
    else:
        findings, exit_code = scan_staged(repo_root)

    if findings:
        print("SECRET / SENSITIVE DATA CHECK FAILED:", file=sys.stderr)
        for item in findings:
            print(f"  {item}", file=sys.stderr)
        print(
            f"\nTotal violations: {len(findings)}. Commit/deploy aborted.",
            file=sys.stderr,
        )
        return exit_code

    print("Secret check passed (0 violations).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
