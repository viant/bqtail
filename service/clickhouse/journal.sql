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
