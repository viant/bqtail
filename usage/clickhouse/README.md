# Direct GCS to ClickHouse ingestion

Deploy the existing `BqTail` and scheduled `BqDispatch` Cloud Functions. A source finalize event makes BqTail register a GCS batch window and return. BqDispatch publishes a trigger for the due window. The subsequent BqTail invocation freezes the file list, submits bulk SQL, and records the acknowledgement. ClickHouse pulls Parquet directly from GCS. A later BqTail invocation verifies source coverage.

## Configuration

1. Add [rule.yaml](rule.yaml) to the existing BqTail `RulesURL`. Deploy a GCS finalize trigger for the source bucket and the existing operational trigger bucket. Scope the rule to one immutable feed and ensure that no other enabled rule matches it. Each batch window discovers files in one directory. Use literal directory segments and unique filenames. Enforce immutability and retain objects through verification and reconciliation.
2. Apply [table.sql](table.sql) for a local target, or configure the Distributed target below. Use a stable HTTPS endpoint so verification can see acknowledged inserts. Give the ClickHouse identity INSERT and audit-column read privileges. Set `ClickHouse.GCSCollection` to a named collection with scoped source access, or leave it empty to use the server's existing authentication for the source URL. Without matching server credentials, only publicly readable objects can be loaded in that mode. Provide `BQTAIL_CH_USER` and `BQTAIL_CH_PASSWORD` to BqTail using its secret-backed runtime configuration.
3. Use the existing GCS `AsyncTaskURL`, trigger bucket and `BatchPrefix`. Restrict writes to these operational locations to the BQTail service identities. Enable retries for the Cloud Function and alert on repeated invocation errors and old batch windows. Set `FUNCTION_TIMEOUT_SEC` for BqTail below the deployed invocation timeout. Allow time for file discovery plus at least `MaxExecutionTime + 55` seconds for the engine check, INSERT, and marker operations.
4. Keep the previous YAML paths stable through the rollout. For a change to routing, drain the old window at a controlled boundary or use a disjoint source prefix. Each window pins its matcher and ClickHouse target settings.

`Batch.Window.DurationInSec` sets the BQTail batching window. `ClickHouse.Batch` caps the files and compressed source bytes per INSERT. A large window can contain multiple INSERTs. BqTail also caps the exact filename selector. An unsupported name or individually oversized object stops the window with an error. A redelivery skips acknowledged chunks, so an invocation can resume the remainder after running out of time before submission.

## Distributed targets

Set `ClickHouse.ExpectedEngine: Distributed` and point `ClickHouse.Target` at the wrapper. Use an explicit sharding key and append-only `MergeTree` or `ReplicatedMergeTree` backing tables. The wrapper and every backing table need `_ingest_batch_id String` and `_source_path String`. Keep `skip_unavailable_shards` off in the wrapper definition and give the initiating node access to the GCS source.

BqTail forces foreground shard delivery and normal sharding-key routing for this mode. The initiating ClickHouse node reads GCS and routes the rows. Use `internal_replication=true` on shards backed by replicated tables. Foreground delivery then acknowledges one replica per shard, and the pilot's `InsertQuorum` override is limited to direct `ReplicatedMergeTree` targets. Verification reads through the wrapper across shards and may need to retry while replicas catch up. A foreground INSERT can still fail after some shards accepted rows, so reconcile any unresolved submission across the shards before repair. Existing query joins continue to use the table's existing shard placement.

## Inspecting a run

Under `AsyncTaskURL/clickhouse-state/<window>/`, `manifest.json` records the pinned destination and the frozen list of exact filenames partitioned into INSERT chunks. Each chunk can have the following markers.

| Marker | Meaning |
| --- | --- |
| `.submitted` | A BqTail invocation acquired the right to send this INSERT. |
| `.written` | ClickHouse acknowledged the INSERT and BqTail checkpointed it. |
| `.verified` | The later verification invocation confirmed exact source-path coverage. |

An INSERT can have reached ClickHouse even when only `.submitted` exists. Inspect ClickHouse query logs using the ID in the marker and confirm the original query is terminal before repair. Compare the manifest against the target using the same ID.

```sql
SELECT _source_path, count()
FROM ingest.events_local
WHERE _ingest_batch_id = 'bqtail-<id from marker>'
GROUP BY _source_path
ORDER BY _source_path;
```

Set the GCS retention period longer than the event redelivery horizon and any operator reconciliation window. While a window remains open, BqDispatch republishes a trigger that is at least 30 minutes old. Existing submission markers still protect uncertain INSERTs from replay. Verification retries are read-only and follow the trigger's delivery policy. Republish the verification trigger if those retries expire after resolving the underlying error. Coverage verifies that each expected file contributed rows. Row-count parity is a separate pilot check.

Measure peak file arrival rate, time from window end to acknowledgement, acknowledged compressed bytes per second, active parts, merge backlog, and foreground query p95. Tune the file and byte caps alongside ClickHouse thread settings and function concurrency. Test the chosen settings on live GCS and the target cluster before rollout.

For an IAM-protected Cloud Run proxy, set BQTAIL_CH_IAM_ORIGIN to its exact HTTPS origin (no trailing slash) and use that origin as the rule endpoint. BqTail obtains an audience-bound ID token from its runtime identity for matching requests, sends it in X-Serverless-Authorization, and passes ClickHouse Basic authentication separately. Grant the runtime identity Cloud Run Invoker on the proxy.

Set `ClickHouse.GCSReadView` to a parameterized view in the target database when the loader login should only be able to read a specific source. The view takes `prefix` and `selector` string parameters and returns the configured input columns plus `source_file` (the base filename). The view must read the rule's source bucket, reject selectors and prefixes outside that rule, and use a scoped reader credential. Use a definer with source access and grant the loader SELECT on the view. Choose either `GCSReadView` or `GCSCollection`.
