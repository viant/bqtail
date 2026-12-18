CREATE DATABASE IF NOT EXISTS ingest;

CREATE TABLE ingest.events_local
(
    event_id UInt64,
    event_time DateTime64(3, 'UTC'),
    account_id UInt64,
    _ingest_batch_id String,
    _source_path String,
    INDEX ingest_batch_idx _ingest_batch_id TYPE bloom_filter(0.0001) GRANULARITY 1
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (event_time, event_id);
