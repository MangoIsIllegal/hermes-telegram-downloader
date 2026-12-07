-- Phase 1: tgdown Download Deduplication Index & Skipped Task Audit (Idempotent DDL)
-- PG-only index tables (NO SQLite). partial_hash_key is reserved for future Cron backfill (tgdown writes '').

-- 1. Extend tgdown_tasks with skipped audit columns and status='skipped'
ALTER TABLE tgdown_tasks
    ADD COLUMN IF NOT EXISTS skip_reason TEXT NOT NULL DEFAULT '';

ALTER TABLE tgdown_tasks
    ADD COLUMN IF NOT EXISTS skipped_at TIMESTAMPTZ;

DO $$
DECLARE
    con_name TEXT;
BEGIN
    FOR con_name IN
        SELECT c.conname
        FROM pg_constraint c
        JOIN pg_class t ON t.oid = c.conrelid
        JOIN pg_namespace n ON n.oid = t.relnamespace
        WHERE t.relname = 'tgdown_tasks'
          AND n.nspname = current_schema()
          AND c.contype = 'c'
          AND pg_get_constraintdef(c.oid) ILIKE '%status%'
          AND pg_get_constraintdef(c.oid) NOT ILIKE '%skipped%'
    LOOP
        EXECUTE format('ALTER TABLE tgdown_tasks DROP CONSTRAINT IF EXISTS %I', con_name);
    END LOOP;

    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint c
        JOIN pg_class t ON t.oid = c.conrelid
        JOIN pg_namespace n ON n.oid = t.relnamespace
        WHERE t.relname = 'tgdown_tasks'
          AND n.nspname = current_schema()
          AND c.contype = 'c'
          AND pg_get_constraintdef(c.oid) ILIKE '%status%'
          AND pg_get_constraintdef(c.oid) ILIKE '%skipped%'
    ) THEN
        ALTER TABLE tgdown_tasks
            ADD CONSTRAINT tgdown_tasks_status_check
            CHECK (status IN ('pending', 'fetching', 'downloading', 'completed', 'failed', 'cancelled', 'interrupted', 'skipped'));
    END IF;
END
$$;

CREATE INDEX IF NOT EXISTS idx_tgdown_tasks_skipped_desc
    ON tgdown_tasks (skipped_at DESC NULLS LAST, id DESC)
    WHERE status = 'skipped';

CREATE INDEX IF NOT EXISTS idx_tgdown_tasks_skip_reason
    ON tgdown_tasks (skip_reason, skipped_at DESC NULLS LAST)
    WHERE status = 'skipped';

-- 2. Media dedupe index (independent from skipped/completed UI audit; never cleared by UI clear buttons)
CREATE TABLE IF NOT EXISTS tgdown_media_index (
    id                BIGSERIAL PRIMARY KEY,
    file_unique_id    TEXT NOT NULL DEFAULT '',
    chat_id           BIGINT NOT NULL DEFAULT 0,
    message_id        BIGINT,
    chat_title        TEXT NOT NULL DEFAULT '',
    media_type        TEXT NOT NULL DEFAULT '',
    raw_file_name     TEXT NOT NULL DEFAULT '',
    derived_title     TEXT NOT NULL DEFAULT '',
    normalized_title  TEXT NOT NULL DEFAULT '',
    code_key          TEXT NOT NULL DEFAULT '',
    episode_key       TEXT NOT NULL DEFAULT '',
    resolution_tag    TEXT NOT NULL DEFAULT '',
    version_tag       TEXT NOT NULL DEFAULT '',
    file_size         BIGINT NOT NULL DEFAULT 0,
    duration_sec      INTEGER NOT NULL DEFAULT 0,
    width             INTEGER NOT NULL DEFAULT 0,
    height            INTEGER NOT NULL DEFAULT 0,
    status            TEXT NOT NULL DEFAULT 'active'
                      CHECK (status IN ('active', 'superseded', 'deleted')),
    rel_path          TEXT NOT NULL DEFAULT '',
    partial_hash_key  TEXT NOT NULL DEFAULT '',
    superseded_by_id  BIGINT REFERENCES tgdown_media_index(id) ON DELETE SET NULL,
    task_id           BIGINT,
    display_id        TEXT NOT NULL DEFAULT '',
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_tgdown_media_index_file_unique_id
    ON tgdown_media_index (file_unique_id)
    WHERE file_unique_id <> '';

CREATE INDEX IF NOT EXISTS idx_tgdown_media_index_chat_msg
    ON tgdown_media_index (chat_id, message_id)
    WHERE message_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_tgdown_media_index_file_size
    ON tgdown_media_index (file_size);

CREATE INDEX IF NOT EXISTS idx_tgdown_media_index_code_key
    ON tgdown_media_index (code_key)
    WHERE code_key <> '';

CREATE INDEX IF NOT EXISTS idx_tgdown_media_index_duration
    ON tgdown_media_index (duration_sec);

CREATE INDEX IF NOT EXISTS idx_tgdown_media_index_rel_path
    ON tgdown_media_index (rel_path)
    WHERE rel_path <> '';

CREATE INDEX IF NOT EXISTS idx_tgdown_media_index_status
    ON tgdown_media_index (status);

CREATE INDEX IF NOT EXISTS idx_tgdown_media_index_partial_hash
    ON tgdown_media_index (partial_hash_key)
    WHERE partial_hash_key <> '';

-- 3. Dedupe exclusions (populated on force_download so forced files are not blocked again)
CREATE TABLE IF NOT EXISTS tgdown_dedupe_exclusions (
    id              BIGSERIAL PRIMARY KEY,
    file_unique_id  TEXT NOT NULL DEFAULT '',
    chat_id         BIGINT NOT NULL DEFAULT 0,
    message_id      BIGINT,
    reason          TEXT NOT NULL DEFAULT 'force_download',
    created_by      TEXT NOT NULL DEFAULT '',
    task_id         BIGINT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_tgdown_dedupe_excl_file_uid
    ON tgdown_dedupe_exclusions (file_unique_id)
    WHERE file_unique_id <> '';

CREATE INDEX IF NOT EXISTS idx_tgdown_dedupe_excl_chat_msg
    ON tgdown_dedupe_exclusions (chat_id, message_id)
    WHERE message_id IS NOT NULL;

-- 4. Upgrade candidates (recorded when higher-quality version arrives; tgdown NEVER deletes old files)
CREATE TABLE IF NOT EXISTS tgdown_upgrade_candidates (
    id                      BIGSERIAL PRIMARY KEY,
    existing_media_id       BIGINT REFERENCES tgdown_media_index(id) ON DELETE SET NULL,
    new_media_id            BIGINT REFERENCES tgdown_media_index(id) ON DELETE SET NULL,
    existing_rel_path       TEXT NOT NULL DEFAULT '',
    new_rel_path            TEXT NOT NULL DEFAULT '',
    existing_file_unique_id TEXT NOT NULL DEFAULT '',
    new_file_unique_id      TEXT NOT NULL DEFAULT '',
    existing_chat_id        BIGINT NOT NULL DEFAULT 0,
    existing_message_id     BIGINT,
    new_chat_id             BIGINT NOT NULL DEFAULT 0,
    new_message_id          BIGINT,
    existing_width          INTEGER NOT NULL DEFAULT 0,
    existing_height         INTEGER NOT NULL DEFAULT 0,
    existing_file_size      BIGINT NOT NULL DEFAULT 0,
    existing_duration_sec   INTEGER NOT NULL DEFAULT 0,
    new_width               INTEGER NOT NULL DEFAULT 0,
    new_height              INTEGER NOT NULL DEFAULT 0,
    new_file_size           BIGINT NOT NULL DEFAULT 0,
    new_duration_sec        INTEGER NOT NULL DEFAULT 0,
    match_reason            TEXT NOT NULL DEFAULT '',
    status                  TEXT NOT NULL DEFAULT 'pending'
                            CHECK (status IN ('pending', 'reviewed', 'applied', 'dismissed')),
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_tgdown_upgrade_candidates_status
    ON tgdown_upgrade_candidates (status, created_at DESC);

-- Record migration version idempotently
INSERT INTO tgdown_schema_migrations (version, name)
VALUES (2, '002_dedupe_index')
ON CONFLICT (version) DO NOTHING;
