CREATE TABLE IF NOT EXISTS bqtail_ch_batches (
    id text PRIMARY KEY,
    feed text NOT NULL,
    state text NOT NULL CHECK (state IN ('submitted', 'done', 'held')),
    submitted_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    failure text
);

CREATE TABLE IF NOT EXISTS bqtail_ch_objects (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    feed text NOT NULL,
    bucket text NOT NULL,
    name text NOT NULL,
    generation bigint NOT NULL CHECK (generation > 0),
    bytes bigint NOT NULL CHECK (bytes >= 0),
    received_at timestamptz NOT NULL DEFAULT now(),
    revision text NOT NULL,
    config jsonb NOT NULL,
    batch_id text REFERENCES bqtail_ch_batches(id),
    UNIQUE (feed, bucket, name)
);

CREATE INDEX IF NOT EXISTS bqtail_ch_pending_id
    ON bqtail_ch_objects (id) WHERE batch_id IS NULL;
CREATE INDEX IF NOT EXISTS bqtail_ch_pending_group
    ON bqtail_ch_objects (feed, revision, id) WHERE batch_id IS NULL;
CREATE INDEX IF NOT EXISTS bqtail_ch_batch_members
    ON bqtail_ch_objects (batch_id) WHERE batch_id IS NOT NULL;

ALTER TABLE bqtail_ch_batches
    ADD COLUMN IF NOT EXISTS written_at timestamptz,
    ADD COLUMN IF NOT EXISTS write_after timestamptz NOT NULL DEFAULT now(),
    ADD COLUMN IF NOT EXISTS write_failures integer NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS verify_after timestamptz NOT NULL DEFAULT now(),
    ADD COLUMN IF NOT EXISTS verify_failures integer NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS verify_token text;
ALTER TABLE bqtail_ch_batches DROP CONSTRAINT IF EXISTS bqtail_ch_batches_state_check;
ALTER TABLE bqtail_ch_batches ADD CONSTRAINT bqtail_ch_batches_state_check
    CHECK (state IN ('submitted', 'retry_write', 'written', 'verified', 'done', 'held'));
CREATE INDEX IF NOT EXISTS bqtail_ch_write_retry_queue
    ON bqtail_ch_batches (write_after, id) WHERE state = 'retry_write';
CREATE INDEX IF NOT EXISTS bqtail_ch_verification_queue
    ON bqtail_ch_batches (verify_after, written_at, id) WHERE state = 'written';
