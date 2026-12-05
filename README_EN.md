<h1 align="center">Hermes Telegram Downloader</h1>

<p align="center">
<strong>Telegram media download / forward / listen tool with task persistence, crash recovery, and modern WebUI</strong>
</p>

<p align="center">
<a href="https://github.com/MangoIsIllegal/hermes-telegram-downloader/blob/master/LICENSE"><img alt="License: MIT" src="https://img.shields.io/badge/License-MIT-yellow.svg"></a>
<a href="https://github.com/MangoIsIllegal/hermes-telegram-downloader/releases"><img alt="Version" src="https://img.shields.io/badge/version-1.0.0-blue"></a>
<a href="https://www.python.org/downloads/"><img alt="Python" src="https://img.shields.io/badge/python-3.11+-blue"></a>
<a href="https://hub.docker.com/"><img alt="Docker" src="https://img.shields.io/badge/docker-ready-blue"></a>
</p>

<p align="center">
  <a href="./README.md">中文</a> ·
  <a href="#features">Features</a> ·
  <a href="#architecture">Architecture</a> ·
  <a href="#quick-start">Quick Start</a> ·
  <a href="#configuration">Configuration</a> ·
  <a href="#storage-backend">Storage Backend</a> ·
  <a href="#bot-commands">Bot Commands</a> ·
  <a href="#web-api">Web API</a> ·
  <a href="./DEPLOY.md">Deploy Guide</a> ·
  <a href="#changes-from-upstream">Changes from Upstream</a>
</p>

---

## Features

### Download

- **Multi-type media** — audio / document / photo / video / voice / animation / video_note
- **Batch download** — specify message ID range `[start, end]` with optional filter
- **Single download** — send a `t.me` link to the Bot
- **Forwarded media** — forward a media message to the Bot, downloads from source channel
- **Skip detection** — file size ≥ downloaded size = already complete, skip
- **Size mismatch** — backs up existing file (.bak), re-downloads, deletes backup on success
- **3 retries** — per file, with exponential backoff for connection errors (10s/20s/40s)
- **File reference refresh** — auto fetch_message on BadRequest
- **Temp file cleanup** — failed downloads clean up `.temp` files, stale files removed on startup

### Forward

- **Cross-channel forward** — normal and protected channels (has_protected_content)
- **Protected channels** — auto-switch to download-then-upload mode
- **Comments forward** — `/forward_to_comments` forwards media to a post's comment section
- **Listen forward** — `/listen_forward` uses NewMessage event-driven, triggers download/forward immediately on new channel messages (not polling)
- **Config.yaml monitoring** — chats in config file also auto-monitor new messages, real-time updates after startup

### Ad Filtering

- **Keyword filtering** — `/add_ad` adds ad keywords, auto-skips messages containing these keywords during forwarding
- **Keyword removal** — `/remove_ad` removes ad keywords
- **Content replacement** — `/add_replace_ad` adds replacement rules, auto-removes matching ad text from caption
- **Replacement removal** — `/remove_replace_ad` removes replacement rules
- **Group ads** — `/set_ad` sets appended ad text for specific groups, auto-added to caption during forwarding

### Task Management

- **Task persistence** — all download/forward tasks persisted via `module/storage/` (`file` JSON or `postgres`), survive container restarts
- **Crash recovery** — single-message incomplete tasks re-enter pending queue on restart; batch/forward tasks marked `interrupted`
- **Task ID** — `MMDD-N` format (e.g. `0628-1`), resets daily, atomic persistent counter
- **Pending queue** — tasks enter `pending` first, claimed one by one via `claim_next_pending()` (PostgreSQL `FOR UPDATE SKIP LOCKED`) and fed to workers by the 2s consumer loop
- **Download progress persistence** — auto-saves `last_read_message_id` every 50 messages, no progress loss on interruption
- **Download history** — completed/failed records stored via unified storage backend (`log/download_history.json` or PostgreSQL `tgdown_tasks`)
- **Manual stop** — stopped tasks' incomplete files recorded as failed (reason: manually stopped)

### FLOOD_WAIT Handling

- **Non-blocking** — sets a cooldown timestamp instead of sleeping, doesn't block the queue
- **Pending consumer throttling** — get_messages FloodWait triggers global cooldown, task stays pending
- **Download throttling** — cumulative FloodWait > 600s = skip file
- **Message edit throttling** — edit_message FloodWait sets node-level cooldown
- **User notification** — sends Telegram message when rate-limited
- **Silent throttle detection** — detects TG silent rate-limiting (speed < 200 KB/s for 120s) without explicit FloodWait error, shows WebUI banner with elapsed timer + sends TG notification (trigger & recovery, once each)

### WebUI

- **Modern light theme** — no layui, pure HTML/CSS/JS, responsive
- **Four tabs**:
  - 📥 **Active** — live progress / speed / ETA
  - ✅ **Completed** — infinite scroll, server-side search
  - ❌ **Failed** — error reason + source link, retry supported
  - ⏳ **Pending** — queue with wait time
- **Actions** — pause/resume, delete (single/batch), retry (single/batch)
- **Real-time** — total speed = sum of active task speeds, 3s stale check
- **Sticky nav** — tabs stay visible while scrolling

### Notifications

- **Single live HTML card per task** — unified `ParseMode.HTML` rendering with 10% milestone + 30s keepalive throttling, no file sizes on terminal cards, and automatic keyboard cleanup
- **Completion** — deduplicated by `msg_id` set with guaranteed terminal delivery (FloodWait retry queue)
- **Failure** — normalized error summary with clickable source link (batch capped at 5 items + WebUI pointer) and one-tap retry on single-file failures
- **Interactive controls** — inline `[Pause]/[Resume]/[Cancel]/[Retry]` card buttons synced with `/stop` panel and WebUI actions
- **Unified rate-limit channel** — merges FloodWait, connection timeout, and global-speed silent throttle (< 200 KB/s for 120s) into a single deduplicated alert/recovery channel
- **Card reuse across restarts** — persists `reply_message_id` / `reply_chat_id` so restarts and retries edit the original card instead of sending duplicates

### Other

- **Multilingual** — Chinese / English (config retains ru / ua compatibility)
- **rclone cloud upload** — optional post-download cloud drive upload
- **Proxy** — Pyrogram native proxy + Docker environment variable proxy
- **Local dev mode** — `run_local.py` with mock data, no Telegram account needed
- **Log separation** — `tdl.log` + `download.log`, 10MB rotation, 30-day retention

---

## Architecture

```
┌─────────────────────────────────────────────────────┐
│                    Docker Container                  │
│                                                       │
│  ┌──────────┐   ┌──────────────┐   ┌──────────────┐ │
│  │ Bot (TG) │   │  WebUI :5000 │   │  Worker Pool │ │
│  │ Pyrogram │   │   Flask      │   │  (N workers) │ │
│  └────┬─────┘   └──────┬───────┘   └──────┬───────┘ │
│       │                │                   │         │
│       │    ┌───────────┼───────────────────┘         │
│       │    │           │                             │
│       ▼    ▼           ▼                             │
│  ┌────────────────────────────┐                      │
│  │    asyncio.Queue           │                      │
│  │  (message, node) tuples    │                      │
│  └────────────┬───────────────┘                      │
│               │                                      │
│               ▼                                      │
│  ┌────────────────────────────┐                      │
│  │  Pending Consumer Loop     │                      │
│  │  (every 2s, fill workers)  │                      │
│  └────────────┬───────────────┘                      │
│               │                                      │
│               ▼                                      │
│  ┌───────────────────────────────────────┐           │
│  │  Unified Storage (module/storage/)    │           │
│  │  ├─ FileBackend: ./log/*.json         │           │
│  │  └─ PostgresBackend: tgdown_tasks     │           │
│  └───────────────────────────────────────┘           │
│                                                       │
│  ┌────────────────────────────┐                      │
│  │  Downloads / Sessions      │                      │
│  │  /app/downloads/           │                      │
│  │  /app/sessions/            │                      │
│  └────────────────────────────┘                      │
└─────────────────────────────────────────────────────┘
```

### Core Flow

1. **User sends command** → Bot handler creates `TaskNode` → `save_task()` persists (`pending`) → consumer claims & enqueues via `add_download_task()`
2. **Worker dequeues** → `download_task()` → `download_media()` → Pyrogram download
3. **Progress callback** → `update_download_status()` updates in-memory `_download_result` → 10% milestone + 30s keepalive throttled Bot card refresh
4. **Download complete** → file size verified & finalized → `record_completed_download()` persists `completed` → `complete_task()` cleans active tracking
5. **Download failed** → `add_failed_download()` persists `failed` → WebUI retry available
6. **Container restart** → `recover_interrupted_tasks()` resets single-message tasks to `pending` (and batch/forward to `interrupted`) → 2s consumer loop feeds workers

### Pending Consumer

On restart, all incomplete single-message tasks enter the `pending` queue instead of resuming directly. This prevents FLOOD_WAIT storms from 100+ tasks resuming simultaneously.

```
pending task → claim_next_pending() (pending -> fetching) → get_messages(300s timeout)
    ├─ success → create placeholder → add_download_task() → mark_downloading() → worker downloads
    ├─ FloodWait / FloodPremiumWait → global cooldown → release back to pending → notify user
    ├─ timeout / network error → exponential backoff (60s..600s) → release back to pending (never fails on network)
    └─ permanent error / deleted msg → record as failed → remove from active queue

_pending_consumer_loop() every 2s:
    └─ fill up to max_download_task pending tasks into worker queue
```

### TCP Timeout Patch

Pyrogram's default `TCP.TIMEOUT=10s` causes reconnect storms when Telegram throttles downloads. Patched to 900s:

```python
from pyrogram.connection.transport.tcp import TCP as _TCP
_TCP.TIMEOUT = 900
```

---

## Quick Start

### Docker (Recommended, Pure Image)

Uses a **pure-image workflow** (code is baked into the image at build time; no per-file code bind mounts): edit code → `DOCKER_BUILDKIT=0 docker compose build` → `docker compose up -d`.

> In environments with restricted Docker Hub access (e.g., NAS), pass `DOCKER_BUILDKIT=0` to use the classic builder and avoid BuildKit metadata timeouts.

```bash
git clone https://github.com/MangoIsIllegal/hermes-telegram-downloader.git
cd hermes-telegram-downloader

cp config.yaml.example config.yaml
cp docker-compose.example.yaml docker-compose.yaml
# Edit config.yaml with your api_id / api_hash / bot_token

# Build image (classic builder)
DOCKER_BUILDKIT=0 docker compose build

# First run (foreground, for Telegram session authorization)
docker compose run --rm hermes-telegram-downloader

# Subsequent runs (background)
docker compose up -d

# View logs
docker compose logs -f
```

See [DEPLOY.md](./DEPLOY.md) for the full deployment, PostgreSQL switch/rollback, and backup runbook.

### Manual Install

```bash
git clone https://github.com/MangoIsIllegal/hermes-telegram-downloader.git
cd hermes-telegram-downloader
pip install -r requirements.txt

cp config.yaml.example config.yaml
# Edit config.yaml...

python media_downloader.py
```

### Local Dev Mode

```bash
# No Telegram account needed, mock data for WebUI debugging
python run_local.py
# Open http://localhost:5000
```

---

## Configuration

### config.yaml

```yaml
# Telegram API credentials (required)
api_id: your_api_id
api_hash: your_api_hash
bot_token: your_bot_token

# Media types
media_types:
  - audio
  - document
  - photo
  - video
  - voice
  - animation

# File format filter (all = all formats)
file_formats:
  audio:
    - all
  document:
    - pdf
    - epub
  video:
    - mp4

# Download settings
save_path: /app/downloads
file_path_prefix:
  - chat_title
  - media_datetime
file_name_prefix:
  - file_name
hide_file_name: false

# Concurrency
max_download_task: 5  # number of workers

# WebUI
web_host: 0.0.0.0
web_port: 5000

# Permissions
allowed_user_ids:
  - 'me'  # 'me' = currently logged-in account

# Other
language: ZH
date_format: '%Y_%m'
enable_download_txt: false
log_level: DEBUG

# Proxy (optional, host proxy from inside Docker)
proxy:
  scheme: http
  hostname: your-proxy-host
  port: 20172
```

### Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `api_id` | Telegram API ID ([my.telegram.org](https://my.telegram.org/apps)) | — |
| `api_hash` | Telegram API Hash | — |
| `bot_token` | Bot Token ([@BotFather](https://t.me/BotFather)) | — |
| `media_types` | Media types to download | — |
| `file_formats` | Format filter per type | — |
| `save_path` | File save path | `./downloads` |
| `max_download_task` | Concurrent download workers | `5` |
| `web_port` | WebUI port | `5000` |
| `allowed_user_ids` | Allowed Bot users (`'me'` = self) | `[]` |
| `language` | UI language (`ZH` / `EN` / `RU` / `UA`) | `EN` |
| `proxy` | Proxy config (scheme / hostname / port) | `{}` |
| `log_level` | Log level | `INFO` |
| `hide_file_name` | Hide filenames in UI | `false` |
| `enable_download_txt` | Save text-only messages as .txt | `false` |
| `date_format` | Date directory format | `%Y_%m` |
| `storage.backend` | Persistence backend (`file` / `postgres`) | `file` |

---

## Storage Backend

`storage.backend` supports `file` (default, local `./log/*.json`) or `postgres` (PostgreSQL via `psycopg3` pool with automatic idempotent DDL).

```yaml
storage:
  backend: postgres  # file (default) | postgres
  file:
    data_dir: ./log
  postgres:
    host: 127.0.0.1
    port: 5432
    dbname: tgdown
    user: tgdown
    password: ""               # Leave empty and inject via TGDOWN_PG_PASSWORD
    sslmode: prefer
    pool_min: 2
    pool_max: 8
    connect_timeout: 5
    statement_timeout_ms: 10000
    auto_migrate: true
    on_startup_failure: fail_fast
```

- **Switch to PostgreSQL**: stop container → run migration (`--dry-run` then `--verify`) → set `storage.backend: postgres` and `TGDOWN_PG_PASSWORD` → start container.
- **Rollback to `file`**: stop container → set `storage.backend: file` (restore `./log/backup_pre_pg_*` if needed) → start container.

```bash
# Migrate local JSON -> PostgreSQL (idempotent; auto-backs up JSON to log/backup_pre_pg_*)
python scripts/migrate_json_to_pg.py --config config.yaml --dry-run
TGDOWN_PG_PASSWORD='<your-password>' python scripts/migrate_json_to_pg.py --config config.yaml --verify

# Run storage contract tests (TGDOWN_TEST_DATABASE_URL MUST point to a *_test DB; tables are TRUNCATEd)
python scripts/test_storage_backends.py
TGDOWN_TEST_DATABASE_URL='postgresql://tgdown@127.0.0.1:5432/tgdown_test' TGDOWN_PG_PASSWORD='<your-password>' \
  python scripts/test_storage_backends.py
```

---

## Bot Commands

| Command | Description | Example |
|---------|-------------|---------|
| `/download <link> <start> <end> [filter]` | Batch download | `/download https://t.me/c/123 1 100` |
| `/forward <src> <dst> <start> <end> [filter]` | Forward messages | `/forward https://t.me/c/A https://t.me/c/B 1 500` |
| `/forward_to_comments <src> <dst> <start> <end>` | Forward to comments | `/forward_to_comments https://t.me/c/A https://t.me/c/B 1 10` |
| `/listen_forward <src> <dst> [filter]` | Listen and auto-forward | `/listen_forward https://t.me/c/A https://t.me/c/B` |
| `/get_info <link>` | Get chat/message info | `/get_info https://t.me/c/123/456` |
| `/add_ad <keyword>` | Add ad keyword (skip during forward) | `/add_ad 推广` |
| `/remove_ad <keyword>` | Remove ad keyword | `/remove_ad 推广` |
| `/add_replace_ad <msg_link> <keyword>` | Add replacement rule (remove from caption) | `/add_replace_ad https://t.me/c/123/456 广告` |
| `/remove_replace_ad <msg_link> <keyword>` | Remove replacement rule | `/remove_replace_ad https://t.me/c/123/456 广告` |
| `/set_ad <msg_link> <ad_text>` | Set group append ad (empty to delete) | `/set_ad https://t.me/c/123 关注我` |
| `/set_language <lang>` | Set UI & notification language (`zh`/`en`; config retains `ru`/`ua` compat) | `/set_language zh` |
| `/stop` | Stop download/forward/listen (interactive) | `/stop` |
| `/help` `/start` | Show help | — |

### Shortcuts (no command needed)

- **Send a `t.me` link** → downloads single message
- **Forward media to Bot** → downloads from source channel

### Message IDs

- `start_id = 1` → from the earliest message
- `end_id = 0` → up to the latest message
- `[filter]` is optional

---

## Web API

> **Security boundary**: WebUI has no built-in authentication and is designed for localhost/LAN use with same-origin enforcement on all `POST` endpoints (`Origin`/`Referer` or `X-Requested-With: fetch`). **Do not expose it directly to the public internet**; place it behind a VPN or an authenticating reverse proxy (Nginx / Caddy / Authelia).

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/` | GET | WebUI page |
| `/get_download_list` | GET | Download list (`already_down=true` completed, `false` active) |
| `/get_download_list?offset=0&limit=50&search=keyword` | GET | Completed list (pagination + search) |
| `/get_pending_list` | GET | Pending queue |
| `/get_failed_downloads` | GET | Failed list |
| `/get_download_status` | GET | Total download speed |
| `/get_download_state` | GET | Global state (downloading / paused) |
| `/get_completed_count` | GET | Completed count (lightweight polling) |
| `/get_flood_wait` | GET | FloodWait cooldown status + remaining seconds |
| `/get_app_version` | GET | App version |
| `/get_storage_backend` | GET | Active storage backend (`file` / `postgres`) |
| `/get_max_workers` | GET | Current max concurrent workers |
| `/set_max_workers` | POST | Dynamically adjust concurrent workers (`n=1..6`) |
| `/check_file_exists` | POST | Check if local file exists for a completed task |
| `/set_download_state` | POST | Global pause/resume (`state=pause` / `state=continue`) |
| `/pause_task` | POST | Pause a task |
| `/resume_task` | POST | Resume a task (active or paused pending) |
| `/delete_task` | POST | Delete a task (supports `scope=active|pending|completed|failed`) |
| `/batch_delete` | POST | Batch delete (JSON: `{"task_ids": [...], "scope": "..."}`) |
| `/clear_completed` | POST | Clear all completed download history records |
| `/retry_task` | POST | Retry a failed task |
| `/batch_retry` | POST | Batch retry (JSON: `{"task_ids": [...]}`) |
| `/remove_pending` | POST | Remove a pending task |

---

## Docker Management

Pure-image deployment (no per-file code mounts): edit code → `DOCKER_BUILDKIT=0 docker compose build` → `docker compose up -d`.

```bash
# Build (use DOCKER_BUILDKIT=0 on restricted networks such as NAS)
DOCKER_BUILDKIT=0 docker compose build

# Start
docker compose up -d

# Logs
docker compose logs -f

# Stop
docker compose down

# Restart
docker compose restart

# Rebuild and restart after code updates
DOCKER_BUILDKIT=0 docker compose build && docker compose up -d
```

### Data Persistence

Only 6 host-specific config/data mounts are used (see [DEPLOY.md](./DEPLOY.md)):

| Path | Description |
|------|-------------|
| `./downloads/` | Downloaded files |
| `./config.yaml` | Config file |
| `./data.yaml` | Runtime data (ids_to_retry, etc.) |
| `./log/` | Logs + `file` backend JSON persistence + pre-PG backups (`backup_pre_pg_*`) |
| `./sessions/` | Telegram session files |
| `./temp/` | Download temp files |

---

## Changes from Upstream

Based on [tangyoha/telegram_media_downloader](https://github.com/tangyoha/telegram_media_downloader) v2.2.6, heavily modified.

### New Modules

| Module | Description |
|--------|-------------|
| `module/task_store.py` | Task persistence + crash recovery, JSON storage, atomic writes, thread-safe |
| `run_local.py` | Local dev mode with mock data, no Telegram needed |

### Core Changes

| Change | Upstream | This Project |
|--------|---------|--------------|
| **Task persistence** | None (lost on restart) | `bot_tasks.json` + `task_counter.json`, auto-recovery |
| **Download history** | None | `download_history.json`, completed/failed records |
| **Task ID** | Incrementing int | `MMDD-N` format, daily reset, persistent counter |
| **Web UI** | layui framework | Pure HTML/CSS/JS, light theme, responsive |
| **WebUI features** | Basic list | 4 tabs + pause/resume + delete + retry + search + infinite scroll |
| **Pending queue** | None | Restart tasks enter pending, consumed one by one, prevents FLOOD_WAIT storm |
| **FLOOD_WAIT** | Blocking sleep | Non-blocking cooldown timestamp |
| **Silent throttle** | Not detected | Speed < 200 KB/s for 120s → WebUI banner + TG notification (trigger & recovery) |
| **Worker count** | Fixed (config) | WebUI dropdown 1-6, dynamically adjusts concurrency |
| **Progress notification** | Timed polling | 10% milestone + 30s keepalive + immediate terminal card + deduplicated `msg_id` stats |
| **Failure handling** | Log only | Failed list persisted + error reason + source link + WebUI retry |
| **Stop task** | Direct stop | Incomplete files recorded as failed (manually stopped) |
| **TCP timeout** | 10s (default) | 900s, prevents reconnect storm during throttling |
| **Download retry** | 3x 5s interval | 3x, OSError exponential backoff (10s/20s/40s) |
| **Size mismatch** | Overwrite | Backup .bak, re-download, delete backup on success |
| **File reference** | Log only | Auto fetch_message to refresh |
| **Queue init** | Module import time | After event loop starts, avoids loop mismatch |
| **Logging** | Single file | `tdl.log` + `download.log`, 10MB rotation, 30-day retention |
| **Bot notifications** | Simple status | Progress + completed file list + failure reasons + rate limit + recovery |
| **Docker** | Single stage | Multi-stage build (alpine), rclone built-in |
| **Version** | v2.2.6 | v1.0.0 (independent line) |

---

## License

[MIT](./LICENSE)

## Acknowledgements

- Upstream: [tangyoha/telegram_media_downloader](https://github.com/tangyoha/telegram_media_downloader)
- Pyrogram: [pyrogram](https://github.com/pyrogram/pyrogram)
