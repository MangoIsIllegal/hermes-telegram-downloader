-- Round 3: Hermes Telegram Downloader PostgreSQL Schema (Idempotent DDL)
-- Matches agy_merge_db.md §3.2 (plus Round 2 S-03 batch_download/interrupted compatibility)

-- 1. Schema version table (enables smooth incremental migrations)
CREATE TABLE IF NOT EXISTS tgdown_schema_migrations (
    version     INTEGER PRIMARY KEY,
    name        TEXT NOT NULL,
    applied_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. Chat metadata cache (replaces download_history.json chat_titles)
CREATE TABLE IF NOT EXISTS tgdown_chat_meta (
    chat_id     BIGINT PRIMARY KEY,
    chat_title  TEXT NOT NULL DEFAULT '',
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 3. Daily display ID counter (replaces task_counter.json, supports MMDD-N)
CREATE TABLE IF NOT EXISTS tgdown_task_counter (
    counter_date CHAR(4) PRIMARY KEY,            -- 'MMDD', local timezone Asia/Shanghai
    last_seq     INTEGER NOT NULL DEFAULT 0 CHECK (last_seq >= 0),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 4. Core unified task table (merges bot_tasks.json + download_history.json + paused_tasks.json)
CREATE TABLE IF NOT EXISTS tgdown_tasks (
    id                 BIGSERIAL PRIMARY KEY,     -- monotonic internal task_id (never resets on restart)
    display_id         TEXT NOT NULL,             -- display label e.g. '1204-17' or 'config--100123-456'
    task_type          TEXT NOT NULL DEFAULT 'direct'
                       CHECK (task_type IN ('direct', 'download', 'forward', 'config', 'retry', 'batch_download')),

    -- Unified state machine: pending -> fetching -> downloading -> completed | failed | cancelled | interrupted
    status             TEXT NOT NULL DEFAULT 'pending'
                       CHECK (status IN ('pending', 'fetching', 'downloading', 'completed', 'failed', 'cancelled', 'interrupted')),
    is_paused          BOOLEAN NOT NULL DEFAULT FALSE,

    -- Telegram source & target identifiers (strongly typed BIGINT)
    chat_id            BIGINT NOT NULL,
    message_id         BIGINT,                    -- exact message id for single/direct tasks; NULL for range scans
    source_chat_id     BIGINT,                    -- original source channel ID for forwarded messages
    source_message_id  BIGINT,
    chat_title         TEXT NOT NULL DEFAULT '',
    url                TEXT NOT NULL DEFAULT '',
    source_link        TEXT NOT NULL DEFAULT '',
    from_user_id       BIGINT,

    -- Range batch / forward cursor fields
    start_offset_id    BIGINT NOT NULL DEFAULT 0,
    end_offset_id      BIGINT NOT NULL DEFAULT 0,
    last_message_id    BIGINT NOT NULL DEFAULT 0,
    msg_limit          INTEGER NOT NULL DEFAULT 0,
    download_filter    TEXT NOT NULL DEFAULT '',

    -- File & execution outcome fields
    file_name          TEXT NOT NULL DEFAULT '',
    save_path          TEXT NOT NULL DEFAULT '',
    total_size         BIGINT NOT NULL DEFAULT 0,
    error_message      TEXT NOT NULL DEFAULT '',
    retry_count        INTEGER NOT NULL DEFAULT 0,

    -- Low-frequency extension attributes (dst_chat_id, dst_chat_link, media_group_id, etc.)
    extra_data         JSONB NOT NULL DEFAULT '{}'::jsonb,

    -- Idempotent migration fingerprint (only written by migration script, NULL during normal runs)
    legacy_key         TEXT UNIQUE,

    -- Timestamps
    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at         TIMESTAMPTZ,
    completed_at       TIMESTAMPTZ,
    failed_at          TIMESTAMPTZ,
    paused_at          TIMESTAMPTZ,
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- [Constraint 1] At most 1 active task per (chat_id, message_id)
CREATE UNIQUE INDEX IF NOT EXISTS uq_tgdown_tasks_active_chat_msg
    ON tgdown_tasks (chat_id, message_id)
    WHERE status IN ('pending', 'fetching', 'downloading') AND message_id IS NOT NULL;

-- [Index 2] FIFO pending queue claim (FOR UPDATE SKIP LOCKED) & Pending Tab pagination
CREATE INDEX IF NOT EXISTS idx_tgdown_tasks_pending_fifo
    ON tgdown_tasks (created_at ASC, id ASC)
    WHERE status = 'pending';

-- [Index 3] Completed history reverse-chronological pagination & count
CREATE INDEX IF NOT EXISTS idx_tgdown_tasks_completed_desc
    ON tgdown_tasks (completed_at DESC NULLS LAST, id DESC)
    WHERE status = 'completed';

-- [Index 4] Failed tasks reverse-chronological listing
CREATE INDEX IF NOT EXISTS idx_tgdown_tasks_failed_desc
    ON tgdown_tasks (failed_at DESC NULLS LAST, id DESC)
    WHERE status = 'failed';

-- [Index 5] Active downloads / display_id / (chat_id, message_id) lookup
CREATE INDEX IF NOT EXISTS idx_tgdown_tasks_active
    ON tgdown_tasks (started_at DESC NULLS LAST, id DESC)
    WHERE status IN ('fetching', 'downloading');

CREATE INDEX IF NOT EXISTS idx_tgdown_tasks_display_id
    ON tgdown_tasks (display_id);

CREATE INDEX IF NOT EXISTS idx_tgdown_tasks_chat_msg
    ON tgdown_tasks (chat_id, message_id)
    WHERE message_id IS NOT NULL;

-- Record migration version idempotently
INSERT INTO tgdown_schema_migrations (version, name)
VALUES (1, '001_init')
ON CONFLICT (version) DO NOTHING;
