# Direct GCS ingestion pilot

Deploy this repository's `ClickHouseTail` CloudEvent entry point for a dedicated GCS finalize trigger. It stores object metadata in PostgreSQL and returns when the journal write commits. Run `cmd/bqclickhouse` as a separate long-lived process. It claims batches and asks ClickHouse to read the original Parquet objects. The existing BqTail entry point and dispatcher serve legacy workloads.

## Milestones

| Phase | Milestone | Exit criterion |
| --- | --- | --- |
| 1. Route and configuration | Dedicated CloudEvent handler and strict YAML | Finalize events are routed by bucket, prefix and suffix. Target and typed insert settings are validated. |
| 2. Durable asynchronous processing | PostgreSQL journal and bulk worker | Concurrent workers assign each immutable object once. The event handler can finish while ClickHouse is unavailable. Ambiguous results remain held. |
| 3. Local verification | Batch, journal, HTTP protocol and ClickHouse SQL smoke checks | Exercise 253 inputs, including duplicate delivery, age-based flush and a failed acknowledgement. |
| 4. Cluster pilot | One immutable append-only Parquet feed | Verify real GCS reads and row parity, then measure 100, 250 and 500 files per batch under peak load. Record sustained files/sec, MiB/sec, ingest lag, active parts and merge backlog. |

## Configuration and launch

1. Use an immutable GCS prefix with flat filenames made of letters, digits, dots, underscores and hyphens. Route one independently retained source prefix to the pilot. Configure the producer to use unique names and generation-match-zero creates, and enforce permissions and retention so an admitted name cannot refer to different bytes or vanish while queued. `immutable_names: true` declares that prerequisite. The worker's `gcs()` read addresses object names. The journal records the generation and rejects a second generation of the same admitted name. Use a different loader for mutable names.
2. Apply [table.sql](table.sql) through the normal ClickHouse migration workflow. Set `target` and `expected_engine` in [rule.yaml](rule.yaml). The endpoint must address a specific HTTPS ClickHouse node with stable read-after-write behavior for the local table. The ingest identity needs access to the named GCS collection and privileges to insert and read the audit fields on the target. The collection uses scoped server-side GCS credentials and allows the worker to supply the exact source URL, format and structure. Keep that credential scope limited to the intended source bucket.
3. Create the journal using an account allowed to create the two tables and indexes. Use a dedicated PostgreSQL database or schema, with TLS verification for remote connections.

   ```bash
   go run -mod=mod ./cmd/bqclickhouse -migrate
   ```

4. Set `BQTAIL_CH_CONFIG` to the mounted YAML path for the CloudEvent handler and set `BQTAIL_CH_JOURNAL_DSN` on both processes using secret-backed runtime configuration. Set `BQTAIL_CH_USER` and `BQTAIL_CH_PASSWORD` on the worker only. The YAML contains a TLS endpoint and a GCS collection name. A manifest pins the endpoint, target, and settings from the rule version that admitted the object. Configure failed-event redelivery and an operator-visible error path.
5. Start with one worker process and two insert slots. Add slots after measuring ClickHouse's headroom. The limit is per process.

   ```bash
   go run -mod=mod ./cmd/bqclickhouse -workers 2
   ```

The worker closes a batch on file count, bytes or elapsed age. For an append feed, the example caps batches at 250 files and 512 MiB of source objects. Age is based on admission time and is evaluated even if arrivals stop. The SQL reads a bounded exact filename list through `gcs()`. One object larger than the byte cap becomes a held singleton. Empty Parquet files produce no audit path and cause the batch to be held. Feed onboarding should verify that the producer emits nonempty files and that the source schema matches the configured projection.

The queue is asynchronous. The ClickHouse bulk insert uses foreground acknowledgement and disables small-write async buffering. `max_threads`, `max_insert_threads`, memory and block size settings tune the bulk statement. The worker then checks that every expected source path appears under this batch ID. This detects missing files and does not replace row-count reconciliation during the pilot. [ClickHouse async inserts](https://clickhouse.com/docs/concepts/features/operations/insert/asyncinserts) · [GCS table function](https://clickhouse.com/docs/reference/functions/table-functions/gcs)

### Switching MergeTree engines and settings

Create and validate a new table, then change `target` and `expected_engine` in YAML. The worker checks the actual local table engine before inserting. A table migration owns engine arguments, sort and partition keys, TTL, and table-level settings. YAML owns the per-insert settings allowlist. For a multi-replica target, use the `insert_quorum` override only after checking replica availability and acknowledgement requirements.

The pilot loads configuration at process startup. For a target cutover, deploy a second handler version behind a disjoint source prefix or drain the old trigger before switching at a controlled boundary. A rolling change on an overlapping prefix can admit a file under either version. Each file's first successful admission pins its configuration. A redelivered event cannot move it between targets. A replacing-engine table is compatible with the writer's INSERT shape, but use it only when source routing, version keys and downstream reads already have the intended replacement semantics. The load test and rollout milestone use an append-only table.

## Inspecting a run

```sql
-- PostgreSQL
SELECT state, count(*) FROM bqtail_ch_batches GROUP BY state;
SELECT id, feed, state, submitted_at, failure
FROM bqtail_ch_batches
WHERE state IN ('submitted', 'held') ORDER BY submitted_at;

-- ClickHouse, on the endpoint pinned by the manifest
SELECT _source_path, count()
FROM ingest.events_local
WHERE _ingest_batch_id = 'bqtail-<id>'
GROUP BY _source_path ORDER BY _source_path;
```

`submitted` is durable before any HTTP request. A worker crash can leave that state. `held` records a known validation failure or a potentially partial ClickHouse result. Compare the manifest and the target's per-file counts and inspect ClickHouse query IDs (batch ID, `-engine`, and `-verify`). Confirm the original query is terminal before deciding on repair. Automatic resend is disabled for both states. Keep the journal, source objects, and original target available through reconciliation. The pilot relies on GCS event delivery for discovery. An inventory sweep and operator replay workflow are production follow-ups.

## Tests

```bash
go test -mod=mod ./service/clickhouse ./cmd/bqclickhouse .
BQTAIL_CH_TEST_DSN='<disposable postgres DSN>' \
  go test -mod=mod -race ./service/clickhouse -run TestJournalWorker253Files -count=1
```

The PostgreSQL integration test creates an isolated schema and a local TLS mock of ClickHouse. It checks 253 distinct source objects across two 125-file inserts and a three-file age flush, duplicate and overwrite handling, target pinning across a rule revision, concurrent claims, and a late HTTP error.

The local ClickHouse 26.9.27.3 smoke test checked the sample DDL, parsed the named-collection bulk SQL, and loaded 125 generated Parquet files through an exact brace list using the local `file()` reader. It returned 125 rows, 125 distinct source files and the expected sum of 7,750. The real-cluster pilot separately verifies named-collection permissions, GCS object selection, complete row parity and sustained throughput.
