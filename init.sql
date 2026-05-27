CREATE TABLE IF NOT EXISTS event_logs (
    id BIGSERIAL PRIMARY KEY,
    event_id UUID NOT NULL UNIQUE,
    user_id VARCHAR(64) NOT NULL,
    event_type VARCHAR(32) NOT NULL,
    event_time TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    attributes JSONB NOT NULL DEFAULT '{}'::jsonb
);

ALTER TABLE event_logs
    ADD COLUMN IF NOT EXISTS event_id UUID,
    ADD COLUMN IF NOT EXISTS event_time TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW();

DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM information_schema.columns
        WHERE table_name = 'event_logs' AND column_name = 'timestamp'
    ) THEN
        EXECUTE '
            UPDATE event_logs
            SET event_time = COALESCE(event_time, "timestamp")
            WHERE event_time IS NULL
        ';
    END IF;

    UPDATE event_logs
    SET event_id = md5(id::text || clock_timestamp()::text)::uuid
    WHERE event_id IS NULL;

    ALTER TABLE event_logs
        ALTER COLUMN event_id SET NOT NULL,
        ALTER COLUMN event_time SET NOT NULL;

    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'event_logs_event_id_key'
    ) THEN
        ALTER TABLE event_logs
            ADD CONSTRAINT event_logs_event_id_key UNIQUE (event_id);
    END IF;

    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'event_logs_event_type_check'
    ) THEN
        ALTER TABLE event_logs
            ADD CONSTRAINT event_logs_event_type_check
            CHECK (event_type IN ('click', 'purchase', 'error', 'page_view'));
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS idx_event_logs_event_time
    ON event_logs (event_time);

CREATE INDEX IF NOT EXISTS idx_event_logs_event_type
    ON event_logs (event_type);

CREATE INDEX IF NOT EXISTS idx_event_logs_event_type_event_time
    ON event_logs (event_type, event_time DESC);

CREATE INDEX IF NOT EXISTS idx_event_logs_attributes
    ON event_logs USING GIN (attributes);
