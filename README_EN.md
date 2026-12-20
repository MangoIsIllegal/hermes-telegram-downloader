<h1 align="center">Hermes Telegram Downloader</h1>

<p align="center">
<strong>Telegram media download / forward / listen tool with task persistence, crash recovery, smart naming & dedupe, and Material 3 WebUI</strong>
</p>

<p align="center">
<a href="https://github.com/MangoIsIllegal/hermes-telegram-downloader/blob/master/LICENSE"><img alt="License: MIT" src="https://img.shields.io/badge/License-MIT-yellow.svg"></a>
<a href="https://github.com/MangoIsIllegal/hermes-telegram-downloader/tags"><img alt="Version" src="https://img.shields.io/github/v/tag/MangoIsIllegal/hermes-telegram-downloader?label=version&color=blue"></a>
<a href="https://www.python.org/downloads/"><img alt="Python" src="https://img.shields.io/badge/python-3.11+-blue"></a>
<a href="https://hub.docker.com/r/henryshi1109/tgdown"><img alt="Docker Hub" src="https://img.shields.io/badge/docker-henryshi1109%2Ftgdown-blue"></a>
</p>

<p align="center">
  <a href="./README.md">中文</a> ·
  <a href="#features">Features</a> ·
  <a href="#architecture">Architecture</a> ·
  <a href="#smart-naming--deduplication">Naming & Dedupe</a> ·
  <a href="#quick-start">Quick Start</a> ·
  <a href="#configuration">Configuration</a> ·
  <a href="#storage-backend">Storage Backend</a> ·
  <a href="#bot-commands">Bot Commands</a> ·
  <a href="#web-api">Web API</a> ·
  <a href="./DEPLOY.md">Deploy Guide</a> ·
  <a href="./VERSIONING.md">Versioning</a> ·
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
- **Download deduplication & skip audit (`module/dedupe/`)** — zero-hash precheck (100ms fail-open timeout) catching exact `file_unique_id` duplicates, in-flight duplicates, and lower-resolution versions (`shadow_mode: true` by default; protected forwards exempt); backed by PostgreSQL `tgdown_media_index` with atomic `./log/dedupe_index.json` fallback; skipped items appear in the WebUI Skipped view with one-click force download
- **Size mismatch** — backs up existing file (`.bak`), re-downloads, deletes backup on success
- **Smart retries & tiered backoff** — up to 3 retries per file: connection errors back off `10s/60s/300s`, network/proxy timeouts back off `60s/120s/300s` (`5s` after successful reconnect); transient resume errors use independent exponential backoff (`15s..600s`) without consuming retry attempts
- **File reference refresh** — auto `fetch_message` on BadRequest
- **Temp file cleanup** — failed downloads clean up `.temp` files, stale files removed on startup
- **Automatic bad-filename renaming (`module/naming.py`)** — 12 built-in bad-name rules (dates, pure digits, UUIDs, watermarks, hashes, placeholders, etc.) plus a Layer 2 semantic fallback; derives clean filenames from message/album captions during both forward Ack and download (actively fetching album captions via User Client), with `per_chat` overrides; includes `scripts/dump_channel.py` and `scripts/rename_bad_names.py` for batch-renaming existing files (`--dry-run` default, sidecar sync, and rollback TSV)

### Forward

- **Cross-channel forward** — normal and protected channels (`has_protected_content`)
- **Protected channels** — auto-switch to download-then-upload mode
- **Comments forward** — `/forward_to_comments` forwards media to a post's comment section
- **Listen forward** — `/listen_forward` uses NewMessage event-driven triggers immediately on new channel messages (not polling)
- **Config.yaml monitoring** — chats in config file also auto-monitor new messages with real-time updates after startup

### Ad Filtering

- **Keyword filtering** — `/add_ad` adds ad keywords, auto-skips messages containing these keywords during forwarding
- **Keyword removal** — `/remove_ad` removes ad keywords
- **Content replacement** — `/add_replace_ad` adds replacement rules, auto-removes matching ad text from caption
- **Replacement removal** — `/remove_replace_ad` removes replacement rules
- **Group ads** — `/set_ad` sets appended ad text for specific groups, auto-added to caption during forwarding

### Task Management

- **Task persistence** — all download/forward tasks persisted via `module/storage/` (`file` JSON or `postgres`), survive container restarts
- **Crash recovery** — single-message incomplete tasks re-enter `pending` queue on restart; batch/forward tasks marked `interrupted`
- **Task ID** — `MMDD-N` format (e.g. `1220-1`), resets daily, atomic persistent counter
- **Pending queue** — tasks enter `pending` first, claimed one by one via `claim_next_pending()` (PostgreSQL `FOR UPDATE SKIP LOCKED`) and fed to workers by the 2s consumer loop
- **Download progress persistence** — auto-saves `last_read_message_id` every 50 messages, no progress loss on interruption
- **Download history** — completed/failed/skipped records stored via unified storage backend (`log/download_history.json` or PostgreSQL `tgdown_tasks`)
- **Manual stop** — stopped tasks' incomplete files recorded as failed (reason: manually stopped)

### FLOOD_WAIT & Silent Throttle V3.1

- **Non-blocking** — sets a cooldown timestamp instead of sleeping, doesn't block the queue
- **Pending consumer throttling** — `get_messages` FloodWait triggers global cooldown while tasks remain `pending`
- **Download throttling** — cumulative FloodWait > 600s skips the file; authoritative FloodWait 420 `<= 30s` waits silently while `> 30s` triggers layered alerts
- **Message edit throttling** — `edit_message` FloodWait sets node-level cooldown, strictly isolated from User Client downloads
- **Silent throttle detection V3.1 (`module/throttle.py`)** — single-level global state machine (`NORMAL <-> THROTTLED`) combining a primary stall-pattern detector (60s window / 5s buckets, `zero_bucket_ratio >= 60%` & `p50 < 5 KB/s` for 30s) in parallel with multi-task starvation (`>= 60%` of eligible tasks stalled for 30s), plus 90s no-progress and ultra-low average fallbacks; recovers after 60s steady average `>= 200 KB/s` (with starvation `<= 20%`)
- **Pinned rate-limit status card (`module/pin_status.py`)** — pins a live status card in Bot DM strictly on state transitions (zero periodic edits) and auto-unpins/deletes 60s after recovery

### WebUI

- **Material Design 3 (M3) Console** — zero-framework native HTML/CSS/JS with Light/Dark theme switching, desktop navigation rail + mobile bottom bar & collapsible live cockpit, and PWA support (`manifest.json` + multi-size icons)
- **Four main destinations (with Failed / Skipped segmented sub-views)**:
  - 📥 **Active** — live progress / speed / ETA, pause & cancel
  - ⏳ **Pending** — paginated pending queue, wait time, paused-state badges & resume
  - ✅ **Completed** — infinite scroll, server-side search, clear history (without deleting disk files) & optional local file deletion
  - ⚠️ **Failed / Skipped (M3 segmented toggle)** — *Failed* shows normalized errors, source links & single/batch retry; *Skipped* shows dedupe/existing-file audit records with reason filter chips, search, collapsible dedupe comparison, one-click force download & clear audit log
- **Real-time speed (Option C)** — per-task 1-second settlement buckets; total speed equals the exact integer sum of active task speeds, resetting to 0 after 5s without a settlement
- **Live concurrency & container self-restart** — 1–6 segmented buttons resize the worker pool live; on load, WebUI probes `GET /get_capabilities` and displays the header restart button with confirmation dialog only when `/var/run/docker.sock` is mounted (auto-hidden otherwise; restarts only the current container and auto-reloads once back online)

### Notifications

- **Single live HTML card & global edit gate** — unified `ParseMode.HTML` cards driven strictly by 20% progress steps (`notify.card_progress_step_pct: 20`, zero periodic keepalive edits) and guarded by a global per-chat `EditMessage` rate gate (default 10/min); terminal cards omit file sizes and clear inline keyboards
- **Notification isolation** — Bot API `FloodWait 420` never propagates into User Client downloads; `send_initial_card` never raises, ensuring rendering/network/RPC failures never block task enqueueing or persistence
- **Completion** — deduplicated by `msg_id` set with guaranteed terminal delivery (FloodWait retry queue)
- **Failure** — normalized error summary with clickable source link (batch capped at 5 items + WebUI pointer) and one-tap retry on single-file failures
- **Interactive controls** — inline `[Pause]/[Resume]/[Cancel]/[Retry]` card buttons synced with `/stop` panel and WebUI actions
- **Layered rate-limit alerts & pinned card** — deduplicated trigger/recovery alerts separating authoritative FloodWait 420 (`> 30s`), repeated connection timeouts (`>= 3`), and V3.1 silent throttling, paired with an auto-managed Bot DM pinned status card
- **Card reuse across restarts** — persists `reply_message_id` / `reply_chat_id` so restarts and retries edit the original card instead of sending duplicates

### Other

- **Multilingual** — Chinese (`ZH`, default) / English (`EN`), config retains `RU` / `UA` compatibility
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
│  │ Pyrogram │   │   Flask (M3) │   │ (1-6 workers)│ │
│  └────┬─────┘   └──────┬───────┘   └──────┬───────┘ │
│       │                │                   │         │
│       │    ┌───────────┼───────────────────┘         │
│       │    │           │                             │
│       ▼    ▼           ▼                             │
│  ┌────────────────────────────┐                      │
│  │  Naming + Dedupe Precheck  │                      │
│  │  asyncio.Queue (msg, node) │                      │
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
│  │                      + dedupe_index   │           │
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

1. **User sends command / forward** → Naming + Dedupe precheck (100ms fail-open) → creates `TaskNode` → `save_task()` persists (`pending`) → consumer claims & enqueues via `add_download_task()`
2. **Worker dequeues** → `download_task()` → `download_media()` → Pyrogram download
3. **Progress callback** → `update_download_status()` updates in-memory `_download_result` (Option C: 1s settlement bucket, 5s stale reset) → refreshes Bot card only on 20% step crossings passing the global edit gate
4. **Download complete** → file size verified & finalized → `record_completed_download()` persists `completed` and updates dedupe index → `complete_task()` cleans active tracking
5. **Download failed** → `add_failed_download()` persists `failed` → WebUI retry available
6. **Container restart** → `recover_interrupted_tasks()` resets single-message tasks to `pending` (and batch/forward to `interrupted`) → 2s consumer loop feeds workers

### Pending Consumer

On restart, all incomplete single-message tasks enter the `pending` queue instead of resuming directly, preventing `FLOOD_WAIT` storms from 100+ tasks resuming simultaneously:

```
pending task → claim_next_pending() (pending -> fetching) → get_messages(300s timeout)
    ├─ success → create placeholder → add_download_task() → mark_downloading() → worker downloads
    ├─ FloodWait / FloodPremiumWait → global cooldown → release back to pending → notify user
    ├─ timeout / network error → exponential backoff (60s..600s) → release back to pending (never fails on network)
    └─ permanent error / deleted msg → record as failed → remove from active queue

_pending_consumer_loop() every 2s:
    └─ fill up to max_download_task pending tasks into worker queue
```

### Pyrogram Patches & TCP Timeout

Pyrogram's default `TCP.TIMEOUT=10s` causes reconnect storms when Telegram throttles downloads. All Pyrogram patches (`TCP.TIMEOUT=900`, startup timeout, chunking) are centralized in `module/patches/pyrogram_patches.py`:

```python
from module.patches.pyrogram_patches import apply_pyrogram_patches
apply_pyrogram_patches(tcp_timeout=900)
```

---

## Smart Naming & Deduplication

### Automatic Bad-Filename Renaming (`module/naming.py` + `module/group_caption.py`)

- **12 built-in regex rules (R01–R12) + Layer 2 semantic fallback**: detects dates, pure digits, camera/screen exports, UUIDs, watermark dumps, random hashes, timestamps, and generic placeholders while leaving readable filenames untouched.
- **Active album caption fetching**: during forward Ack and download, the User Client fetches sibling captions within the same `media_group_id`, cleans emojis/tags, and derives safe names respecting `max_len`, `max_bytes`, `allow_patterns`, and `per_chat` overrides.
- **Batch tools for existing libraries**:
  - `scripts/dump_channel.py`: exports channel metadata using a temporary session snapshot without locking the live process;
  - `scripts/rename_bad_names.py`: previews changes with `--dry-run` (default) and applies renames with `--go`, syncing `-poster.jpg` / `.nfo` sidecars and writing a rollback TSV.

### Download Deduplication & Skip Audit (`module/dedupe/`)

- **Zero-hash & 100ms fail-open**: prechecks rely strictly on Telegram metadata (`file_unique_id`, resolution, duration, size); timeouts or errors fail-open to normal downloading.
- **Three match modes**: exact duplicates (`file_unique_id`), in-flight duplicates (`duplicate_inflight`), and lower-resolution versions (`duplicate_version`, `shadow_mode: true` by default); protected forwards are exempt by default.
- **Observable with one-click override**: indexed in PostgreSQL `tgdown_media_index` (atomic `./log/dedupe_index.json` fallback); skipped tasks are auditable under WebUI *Failed / Skipped → Skipped* with one-click force download (`POST /force_download`).

---

## Quick Start

### Docker (Recommended: Pull from Docker Hub)

Official prebuilt images are published to Docker Hub at `henryshi1109/tgdown` (`linux/amd64`).

```bash
# 1. Pull image
docker pull henryshi1109/tgdown:latest

# 2. Prepare config (no git clone required; export config template from image)
mkdir -p tgdown && cd tgdown
docker run --rm --entrypoint cat henryshi1109/tgdown:latest /app/config.yaml.example > config.yaml
touch data.yaml
# Edit config.yaml with your api_id / api_hash / bot_token / allowed_user_ids
```

Minimal `docker-compose.yaml`:

```yaml
services:
  hermes-telegram-downloader:
    image: henryshi1109/tgdown:latest
    # image: henryshi1109/tgdown:2026-1220-1  # pin version for production
    container_name: hermes-telegram-downloader
    network_mode: bridge
    stdin_open: true
    tty: true
    ports:
      - "5000:5000"
    environment:
      - TZ=Asia/Shanghai
    volumes:
      - "./downloads:/app/downloads/"
      - "./config.yaml:/app/config.yaml"
      - "./data.yaml:/app/data.yaml"
      - "./log:/app/log/"
      - "./sessions:/app/sessions"
      - "./temp:/app/temp"
      # Optional: enable WebUI one-click container restart (trusted LANs only)
      # - "/var/run/docker.sock:/var/run/docker.sock"
    restart: unless-stopped
```

Authorize and start:

```bash
# First run (foreground, for Telegram session authorization)
docker compose run --rm hermes-telegram-downloader

# Subsequent runs (background)
docker compose up -d

# View logs
docker compose logs -f
```

> **Local source build fallback**: clone the repo, uncomment `build: .` in `docker-compose.yaml`, and run `docker compose build` (or `DOCKER_BUILDKIT=0 docker compose build` on restricted networks). See [DEPLOY.md](./DEPLOY.md) for the full deployment, PostgreSQL switch/rollback, and backup runbook.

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

See [config.yaml.example](./config.yaml.example) for the complete commented template. Common settings:

```yaml
# Telegram API credentials (required)
api_id: your_api_id
api_hash: your_api_hash
bot_token: your_bot_token

# Media types & format filters
media_types:
  - audio
  - document
  - photo
  - video
  - voice
  - animation

file_formats:
  audio: [all]
  document: [pdf, epub]
  video: [mp4]

# Download & path settings
save_path: /app/downloads
file_name_prefix:
  - file_name
hide_file_name: false
date_format: ''  # Empty = flat directory; omitted key defaults to '%Y_%m'

# Concurrency & WebUI
max_download_task: 5
web_host: 0.0.0.0
web_port: 5000

# Permissions & language
allowed_user_ids:
  - 'me'
language: ZH
enable_download_txt: false
log_level: DEBUG

# Proxy (optional)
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
| `max_download_task` | Concurrent download workers (1–6, live-adjustable in WebUI) | `5` |
| `web_host` | WebUI bind address | `0.0.0.0` |
| `web_port` | WebUI port | `5000` |
| `allowed_user_ids` | Allowed Bot users (`'me'` = self) | `[]` |
| `language` | UI & notification language (`ZH` / `EN` / `RU` / `UA`) | `ZH` |
| `proxy` | Proxy config (`scheme` / `hostname` / `port`) | `{}` |
| `log_level` | Log level | `INFO` |
| `hide_file_name` | Hide filenames in UI (`****.mp4`) | `false` |
| `enable_download_txt` | Save text-only messages as `.txt` | `false` |
| `date_format` | Date directory format (`''` disables date folders; omitted defaults to `%Y_%m`) | `%Y_%m` |
| `storage.backend` | Persistence backend (`file` / `postgres`) | `file` |
| `naming.*` | Bad-name auto-naming (`enabled`), length/byte limits (`max_len: 80` / `max_bytes: 180`), semantic fallback, emoji stripping & `per_chat` overrides | Enabled |
| `dedupe.*` | Deduplication (`enabled`), `shadow_mode` (`true`), precheck timeout (`100ms`), min size (`10MB`), protected forward exemption & JSON fallback path | Enabled (shadow) |
| `rate_limit.*` | Global silent throttle V3.1 (`zero_bucket_ratio: 0.60`, `p50: 5.0 KB/s`, starvation `0.60`, exit `200 KB/s`) & `pin_status` pinned DM status card | Enabled |
| `notify.*` | Global notification toggle (`enabled`), per-chat edit gate (`edit_global_per_min: 10`), progress step (`card_progress_step_pct: 20`) | Enabled |

---

## Storage Backend

Task queues, download history, pause state, dedupe index, and daily task counters are persisted via the unified storage layer (`module/storage/`), supporting two backends:

- **`file` (default)**: local JSON files under `./log/`, zero external dependencies, compatible with existing setups.
- **`postgres`**: PostgreSQL persistence (`psycopg3` pool) with automatic idempotent DDL (`module/storage/migrations/*.sql`, currently `001_init.sql` and `002_dedupe_index.sql`).

### Configuration (`config.yaml`)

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

### Switch & Rollback

- **Switch to PostgreSQL**: stop container → run `scripts/migrate_json_to_pg.py --dry-run` then `--verify` → set `storage.backend: postgres` and inject `TGDOWN_PG_PASSWORD` → start container.
- **Rollback to `file`**: stop container → set `storage.backend: file` (restore `./log/backup_pre_pg_*` if needed) → start container.

See [DEPLOY.md](./DEPLOY.md) for the step-by-step runbook.

### Migration Script

Use [scripts/migrate_json_to_pg.py](./scripts/migrate_json_to_pg.py) to idempotently import `./log/*.json` into PostgreSQL (automatically backs up JSON to `log/backup_pre_pg_<timestamp>/` before writing):

```bash
# 1. Dry-run: parse and print migration plan without writing to PostgreSQL
python scripts/migrate_json_to_pg.py --config config.yaml --dry-run

# 2. Import + full count & 20-record sampled field verification
TGDOWN_PG_PASSWORD='<your-password>' python scripts/migrate_json_to_pg.py --config config.yaml --verify

# Or specify target DB via DATABASE_URL (never put passwords in CLI args or git)
DATABASE_URL='postgresql://tgdown@127.0.0.1:5432/tgdown' TGDOWN_PG_PASSWORD='<your-password>' \
  python scripts/migrate_json_to_pg.py --log-dir ./log --verify
```

### Contract Tests

Run [scripts/test_storage_backends.py](./scripts/test_storage_backends.py) to verify storage contracts and concurrency:

```bash
# Local FileBackend & facade/factory tests (no PostgreSQL required)
python scripts/test_storage_backends.py

# Include PostgreSQL backend tests
# Note: TGDOWN_TEST_DATABASE_URL MUST point to a dedicated *_test DB; tables are TRUNCATEd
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
| `/add_ad <keyword>` | Add ad keyword (skip during forward) | `/add_ad promo` |
| `/remove_ad <keyword>` | Remove ad keyword | `/remove_ad promo` |
| `/add_replace_ad <msg_link> <keyword>` | Add replacement rule (remove from caption) | `/add_replace_ad https://t.me/c/123/456 ad` |
| `/remove_replace_ad <msg_link> <keyword>` | Remove replacement rule | `/remove_replace_ad https://t.me/c/123/456 ad` |
| `/set_ad <msg_link> <ad_text>` | Set group append ad (empty to delete) | `/set_ad https://t.me/c/123 follow` |
| `/set_language <lang>` | Set UI & notification language (`zh`/`en`; config retains `ru`/`ua` compat) | `/set_language zh` |
| `/stop` | Stop download/forward/listen (interactive) | `/stop` |
| `/help` `/start` | Show help | — |

### Shortcuts (no command needed)

- **Send a `t.me` link** → downloads single message
- **Forward media to Bot** → downloads from source channel (with automatic album caption lookup for bad names)

### Message IDs

- `start_id = 1` → from the earliest message
- `end_id = 0` → up to the latest message
- `[filter]` is optional

---

## Web API

> **Security boundary**: WebUI has no built-in authentication and is designed for localhost/LAN use with same-origin enforcement on all `POST` endpoints (`Origin`/`Referer` or `X-Requested-With: fetch`) and `save_path` download-directory whitelist checks. **Do not expose it directly to the public internet**; place it behind a VPN or an authenticating reverse proxy (Nginx / Caddy / Authelia).

All 29 endpoints exposed by `module/web.py`:

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/` | GET | WebUI page (`Cache-Control: no-cache`) |
| `/get_download_list` | GET | Download list (`already_down=true/false`, `offset`, `limit`, `search`, optional `dedupe` metadata) |
| `/get_completed_count` | GET | Completed count (lightweight polling) |
| `/get_completed_list` | GET | Paginated completed list (`offset`/`limit`/`search`, optional structured `dedupe`) |
| `/get_skipped_count` | GET | Total skipped audit records (optional `?reason=` filter) |
| `/get_skipped_list` | GET | Paginated skipped audit records (`offset`/`limit`/`search`/`reason`, dedupe comparison & `force_downloadable`) |
| `/force_download` | POST | Force-download a single `skipped` task (`task_id`, writes dedupe exclusion & re-enqueues) |
| `/clear_skipped` | POST | Clear skipped audit log (leaves dedupe index & disk files untouched) |
| `/get_pending_list` | GET | Paginated pending queue (`offset`/`limit`, returns `{"tasks":[...], "total":N}` with `is_paused`, `queue_label`, optional `dedupe`) |
| `/get_failed_downloads` | GET | Failed list (reverse chronological, normalized error reason, source link & optional `dedupe`) |
| `/get_download_status` | GET | Total download speed (Option C: exact integer sum of active 1s buckets, includes `download_speed_bps`) |
| `/get_download_state` | GET | Global state (`downloading` / `paused`) |
| `/get_flood_wait` | GET | FloodWait 420 cooldown state + V3.1 silent throttle snapshot (`zero_bucket_ratio`, `p50_kbps`, `starve_ratio`, `starved_tasks`, etc.) |
| `/get_app_version` | GET | App version (`utils.__version__`; also used for post-restart recovery probing) |
| `/get_storage_backend` | GET | Active storage backend (`file` / `postgres`) |
| `/get_capabilities` | GET | Optional runtime capabilities (`{"can_restart": bool}`; hides WebUI restart buttons when `false`) |
| `/restart_container` | POST | Self-restart current container (`/etc/hostname` only; ignores client params; requires `/var/run/docker.sock`, 1s delayed execution) |
| `/get_max_workers` | GET | Current max concurrent workers |
| `/set_max_workers` | POST | Dynamically adjust concurrent workers (`n=1..6`, hot-resizes worker pool and saves config) |
| `/check_file_exists` | POST | Check if local file exists (`task_id`, `scope`, enforced `save_path` whitelist check) |
| `/set_download_state` | POST | Global pause/resume (`state=pause` / `state=continue`) |
| `/pause_task` | POST | Pause a single task and sync Bot card |
| `/resume_task` | POST | Resume a task (active or paused pending) |
| `/delete_task` | POST | Delete a task (`task_id`, `scope=active\|pending\|completed\|failed\|skipped`, optional `delete_file=true`) |
| `/batch_delete` | POST | Batch delete (JSON: `{"task_ids": [...], "scope": "...", "delete_file": false}`, supports `skipped`) |
| `/clear_completed` | POST | Clear completed history records (records only, without touching disk files) |
| `/retry_task` | POST | Retry a failed task (atomic `failed -> pending` on PG, reuses original Bot card) |
| `/batch_retry` | POST | Batch retry (JSON: `{"task_ids": [...]}`) |
| `/remove_pending` | POST | Remove a `pending` / `interrupted` task and clean memory/card state |

---

## Docker Management

```bash
# Pull latest image and upgrade (recommended)
docker compose pull && docker compose up -d

# Start / stop / restart / logs
docker compose up -d
docker compose down
docker compose restart
docker compose logs -f

# Local source build fallback (uncomment build: . in docker-compose.yaml)
docker compose build && docker compose up -d
# On restricted networks where BuildKit metadata times out:
# DOCKER_BUILDKIT=0 docker compose build && docker compose up -d
```

### Data Persistence

Only 6 host-specific config/data mounts are required (see [DEPLOY.md](./DEPLOY.md) for environment variables including `WEB_SECRET_KEY` and `TGDOWN_PG_PASSWORD`):

| Path | Description |
|------|-------------|
| `./downloads/` | Downloaded files |
| `./config.yaml` | Config file |
| `./data.yaml` | Runtime data (`ids_to_retry`, etc.) |
| `./log/` | Logs + `file` backend JSON + `dedupe_index.json` + pre-PG backups (`backup_pre_pg_*`) |
| `./sessions/` | Telegram session files |
| `./temp/` | Download temp files |

> **Optional mount (WebUI container restart)**: To enable one-click self-restart from WebUI (`POST /restart_container`), mount `/var/run/docker.sock:/var/run/docker.sock` (read-write) in `docker-compose.yaml`. Because `docker.sock` grants elevated host privileges, only enable it on trusted LANs; when omitted, WebUI detects `can_restart: false` via `GET /get_capabilities` and hides the restart buttons automatically.

---

## Changes from Upstream

Based on [tangyoha/telegram_media_downloader](https://github.com/tangyoha/telegram_media_downloader) v2.2.6, heavily modified.

### New Modules

| Module / Script | Description |
|-----------------|-------------|
| `module/storage/` | Unified dual-backend storage (`FileBackend` JSON / `PostgresBackend` `psycopg3` pool + idempotent migrations) |
| `module/task_store.py` | Task persistence & crash recovery facade |
| `module/notify.py` | Single HTML task card, 20% step updates, global edit gate, terminal retry queue & failure isolation |
| `module/throttle.py` | Global silent throttle detector V3.1 (zero-bucket ratio + p50 + multi-task starvation) |
| `module/pin_status.py` | Bot DM pinned rate-limit status card (transition-only, zero periodic edits) |
| `module/naming.py` / `module/group_caption.py` | 12 bad-name rules + semantic fallback naming & User Client album caption lookup |
| `module/dedupe/` | Zero-hash dedupe engine (PG index + JSON fallback, in-flight dedupe, shadow mode & force-download exclusions) |
| `module/patches/pyrogram_patches.py` | Centralized Pyrogram patches (`TCP.TIMEOUT=900`, startup timeout, etc.) |
| `module/runtime.py` | Cross-thread shared runtime & live worker pool resizing |
| `scripts/migrate_json_to_pg.py` | `./log/*.json` → PostgreSQL idempotent migration & sampled verification |
| `scripts/dump_channel.py` / `scripts/rename_bad_names.py` | Channel metadata dumper & batch bad-filename renamer (sidecar sync & rollback TSV) |
| `run_local.py` | Local WebUI dev mode with mock data, no Telegram needed |

### Core Changes

| Change | Upstream | This Project |
|--------|---------|--------------|
| **Task persistence** | None (lost on restart) | Unified storage (`file` JSON / PostgreSQL), auto-recovery |
| **History & skip audit** | None | Completed / Failed / Skipped records persisted & searchable |
| **Task ID** | Incrementing int | `MMDD-N` format, daily reset, persistent counter |
| **Web UI** | layui framework | Native Material Design 3 console, Light/Dark themes + PWA + responsive desktop/mobile |
| **WebUI features** | Basic list | 4 destinations (Failed/Skipped sub-views) + pause/resume + delete + retry + force download + search + self-restart |
| **Pending queue** | None | Restart tasks enter pending, consumed one by one, prevents `FLOOD_WAIT` storm |
| **FLOOD_WAIT** | Blocking sleep | Non-blocking cooldown timestamp with layered alerting |
| **Silent throttle** | Not detected | Rate-Limit V3.1 (zero-bucket ratio + p50 + task starvation) → WebUI banner + Bot DM pinned status card |
| **Worker count** | Fixed (config) | WebUI 1–6 segmented controls, hot-resizes worker pool live |
| **Progress notification** | Timed polling | 20% step-driven (no keepalive) + global edit gate + failure isolation + deduplicated `msg_id` stats |
| **Naming & dedupe** | None | 12 bad-name rules + semantic fallback + zero-hash dedupe precheck |
| **Failure handling** | Log only | Failed list persisted + normalized error reason + source link + WebUI retry |
| **Stop task** | Direct stop | Incomplete files recorded as failed (manually stopped) |
| **TCP timeout** | 10s (default) | 900s (in `pyrogram_patches.py`), prevents reconnect storm during throttling |
| **Download retry** | 3x 5s interval | 3x tiered backoff (OSError `10s/60s/300s`, timeout `60s/120s/300s`, independent resume backoff) |
| **Size mismatch** | Overwrite | Backup `.bak`, re-download, delete backup on success |
| **File reference** | Log only | Auto `fetch_message` to refresh |
| **Logging** | Single file | `tdl.log` + `download.log`, 10MB rotation, 30-day retention |
| **Docker** | Single stage | Multi-stage Alpine whitelist image + entrypoint validation + healthcheck + Docker Hub CI |
| **Version** | v2.2.6 | Date-based `YYYY-MMDD-X` (single source of truth in `utils/__init__.py`; see [VERSIONING.md](./VERSIONING.md)) |

---

## License

[MIT](./LICENSE)

## Acknowledgements

- Upstream: [tangyoha/telegram_media_downloader](https://github.com/tangyoha/telegram_media_downloader)
- Pyrogram: [pyrogram](https://github.com/pyrogram/pyrogram)
