# Direct GCS ingestion pilot

Deploy this repository's `ClickHouseTail` CloudEvent entry point for a dedicated GCS finalize trigger. It stores object metadata in PostgreSQL and returns when the journal write commits. Run `cmd/bqclickhouse` as a separate long-lived process. It claims batches and asks ClickHouse to read the original Parquet objects. The existing BqTail entry point and dispatcher serve legacy workloads.

## Milestones

| Phase | Milestone | Exit criterion |
| --- | --- | --- |
| 1. Route and configuration | Dedicated CloudEvent handler and strict YAML | Finalize events are routed by bucket, prefix and suffix. Target and typed insert settings are validated. |
| 2. Durable asynchronous processing | PostgreSQL journal, bulk writer and bounded verifier | The event handler finishes after admission. Insert slots release after durable acknowledgement. Verification retries independently, and ambiguous writes remain held for reconciliation. |
| 3. Local verification | Batch, journal, HTTP protocol and ClickHouse SQL smoke checks | Exercise 253 inputs, including duplicate delivery, age-based flush and a failed acknowledgement. |
| 4. Cluster pilot | One immutable append-only Parquet feed | Verify real GCS reads and row parity, then measure 100, 250 and 500 files per batch under peak load. Record sustained files/sec, MiB/sec, ingest lag, active parts and merge backlog. |

## Configuration and launch

1. Use an immutable GCS prefix with flat filenames made of letters, digits, dots, underscores and hyphens. Route one independently retained source prefix to the pilot. Configure the producer to use unique names and generation-match-zero creates, and enforce permissions and retention so an admitted name cannot refer to different bytes or vanish while queued. `immutable_names: true` declares that prerequisite. The worker's `gcs()` read addresses object names. The journal records the generation and rejects a second generation of the same admitted name. Use a different loader for mutable names.
2. Apply [table.sql](table.sql) through the normal ClickHouse migration workflow. Set `target` and `expected_engine` in [rule.yaml](rule.yaml). The endpoint must address a specific HTTPS ClickHouse node with stable read-after-write behavior for the local table. The ingest identity needs access to the named GCS collection and privileges to insert and read the audit fields on the target. The collection uses scoped server-side GCS credentials and allows the worker to supply the exact source URL, format and structure. Keep that credential scope limited to the intended source bucket.
3. Create or migrate the journal using an account allowed to manage the two tables and indexes. On an upgrade, run this command before starting the new worker. Use a dedicated PostgreSQL database or schema, with TLS verification for remote connections.

   ```bash
   go run -mod=mod ./cmd/bqclickhouse -migrate
   ```

4. Set `BQTAIL_CH_CONFIG` to the mounted YAML path for the CloudEvent handler and set `BQTAIL_CH_JOURNAL_DSN` on both processes using secret-backed runtime configuration. Set `BQTAIL_CH_USER` and `BQTAIL_CH_PASSWORD` on the worker only. The YAML contains a TLS endpoint and a GCS collection name. A manifest pins the endpoint, target, and settings from the rule version that admitted the object. Configure failed-event redelivery and an operator-visible error path.
5. Start with one worker process, two insert slots and one verification slot. Add slots after measuring ClickHouse's headroom. Both limits are per process.

   ```bash
   go run -mod=mod ./cmd/bqclickhouse -workers 2 -verifiers 1
   ```

The worker closes a batch on file count, bytes or elapsed age. It selects the oldest ready rule revision. For an append feed, the example caps batches at 250 files and 512 MiB of source objects. Age is based on admission time and is evaluated even if arrivals stop. The SQL reads a bounded exact filename list through `gcs()`. One object larger than the byte cap becomes a held singleton. Empty Parquet files produce no audit path and cause the batch to be held. Feed onboarding should verify that the producer emits nonempty files and that the source schema matches the configured projection.

The CloudEvent handler returns after durable admission. The ClickHouse bulk insert uses foreground acknowledgement. After the journal records `written`, the insert worker is free to claim another batch. A bounded verifier checks the exact source paths by batch ID and sends the common GCS prefix once. Verification retries back off from 30 seconds to four minutes. A coverage mismatch, an HTTP 401, 403, or 404, or five failed verification reads holds the batch. `verified` records source coverage. Row-count parity is a separate pilot check.

### Throughput tuning

Start with the sample YAML. Playback the same immutable input twice into separate equivalent tables. Compare with the verifier paused (`-verifiers 0`) and enabled (`-verifiers 1`), then measure verifier drain. Count `source_bytes` at the durable `written` checkpoint, measure `write_ms` and verification lag, and compare ClickHouse memory, active parts, delayed inserts, merges, and foreground query p95. The paused run intentionally accumulates written work that the verifier can drain later.

Sweep the compressed source batch cap independently of the uncompressed ClickHouse insert-block threshold. At a fixed worker count, test a larger `min_insert_block_size_bytes` against the sample and watch part creation and peak memory. Then ramp worker count or `max_insert_threads` one at a time. More insert threads can improve throughput and also create extra parts and compete with merges. The worker issues server-side bulk reads from GCS, so small-write buffering is disabled. For independently placed append data, ClickHouse's `s3Cluster` with shard-local writes is a separate benchmark that changes routing and recovery behavior. [Bulk-loading performance](https://clickhouse.com/docs/integrations/connectors/data-ingestion/AWS/performance) · [Asynchronous inserts](https://clickhouse.com/docs/concepts/features/operations/insert/asyncinserts)

### Switching MergeTree engines and settings

Create and validate a new table, then change `target` and `expected_engine` in YAML. The append-only pilot accepts `MergeTree` and `ReplicatedMergeTree`. The worker checks the actual local table engine before inserting. A table migration owns engine arguments, sort and partition keys, TTL, and table-level settings. YAML owns the per-insert settings allowlist. For a multi-replica target, use the `insert_quorum` override only after checking replica availability and acknowledgement requirements.

The pilot loads configuration at process startup. For a target cutover, deploy a second handler version behind a disjoint source prefix or drain the old trigger before switching at a controlled boundary. A rolling change on an overlapping prefix can admit a file under either version. Each file's first successful admission pins its configuration. A redelivered event cannot move it between targets.

## Inspecting a run

```sql
-- PostgreSQL
SELECT state, count(*) FROM bqtail_ch_batches GROUP BY state;
SELECT id, feed, state, submitted_at, written_at, failure
FROM bqtail_ch_batches
WHERE state IN ('submitted', 'retry_write', 'written', 'held') ORDER BY submitted_at;

-- ClickHouse, on the endpoint pinned by the manifest
SELECT _source_path, count()
FROM ingest.events_local
WHERE _ingest_batch_id = 'bqtail-<id>'
GROUP BY _source_path ORDER BY _source_path;
```

`submitted` is durable before dispatch. A forced exit or a failed acknowledgement update can leave that state. A retryable engine lookup failure moves the batch to `retry_write` with backoff from 10 to 80 seconds, then holds it on the fifth failure. The worker reuses the exact manifest and batch ID because the bulk INSERT has yet to be sent. `held` requires operator reconciliation, including when an INSERT might have partially completed. Compare the manifest and target per-file counts and inspect ClickHouse query IDs (batch ID, `-engine`, and `-verify-<lease>`). Confirm the original query is terminal before deciding on repair. Only `written` batches enter the verification queue, and verification leases can recover after worker exit. Legacy `done` rows already passed the old inline coverage check. Keep the journal, source objects, and original target available through reconciliation. The pilot relies on GCS event delivery for discovery.

On SIGTERM, the worker stops claiming batches and lets active writes finish within their existing deadlines. Allow at least the largest configured `max_execution_time` plus 50 seconds of worker termination grace for the preflight, HTTP request, and journal checkpoint. Apply the journal migration before starting the updated worker.

## Tests

```bash
go test -mod=mod ./service/clickhouse ./cmd/bqclickhouse .
BQTAIL_CH_TEST_DSN='<disposable postgres DSN>' \
  go test -mod=mod -race ./service/clickhouse -count=1
```

The PostgreSQL integration tests create isolated schemas and use a local TLS mock of ClickHouse. They check 253 distinct source objects across two 125-file inserts and a three-file age flush, duplicate and overwrite handling, target pinning, ready-revision ordering, concurrent claims, expired verification leases, and write progress while verification is blocked. They also cover retry of a preflight error with the original manifest, shutdown during an active insert, the verification retry limit, and a late insert error that holds a batch.

The local ClickHouse 26.9.27.3 smoke test checked the sample DDL, parsed the named-collection bulk SQL, and loaded 125 generated Parquet files through an exact brace list using the local `file()` reader. It returned 125 rows, 125 distinct source files and the expected sum of 7,750. The real-cluster pilot separately verifies named-collection permissions, GCS object selection, complete row parity and sustained throughput.
