# Direct GCS to ClickHouse ingestion

Deploy the existing `BqTail` and scheduled `BqDispatch` Cloud Functions. A source finalize event makes BqTail register a GCS batch window and return. BqDispatch publishes a trigger for the due window. The subsequent BqTail invocation freezes the file list, submits bulk SQL, and records the acknowledgement. ClickHouse pulls Parquet directly from GCS. A later BqTail invocation verifies source coverage.

## Configuration

1. Add [rule.yaml](rule.yaml) to the existing BqTail `RulesURL`. Deploy a GCS finalize trigger for the source bucket and the existing operational trigger bucket. Scope the rule to one immutable feed and ensure that no other enabled rule matches it. Each batch window discovers files in one directory. Use literal directory segments and unique filenames. Enforce immutability and retain objects through verification and reconciliation.
2. Apply [table.sql](table.sql). The pilot accepts `MergeTree` and `ReplicatedMergeTree`. Use a stable HTTPS endpoint for the local table so verification sees acknowledged inserts. Give the ClickHouse identity INSERT and audit-column read privileges, and configure the named collection with scoped GCS access to the source. Provide `BQTAIL_CH_USER` and `BQTAIL_CH_PASSWORD` to BqTail using its secret-backed runtime configuration.
3. Use the existing GCS `AsyncTaskURL`, trigger bucket and `BatchPrefix`. Restrict writes to these operational locations to the BQTail service identities. Enable retries for the Cloud Function and alert on repeated invocation errors and old batch windows. Set `FUNCTION_TIMEOUT_SEC` for BqTail below the deployed invocation timeout. Allow time for file discovery plus at least `MaxExecutionTime + 55` seconds for the engine check, INSERT, and marker operations.
4. Keep the previous YAML paths stable through the rollout. For a change to routing, drain the old window at a controlled boundary or use a disjoint source prefix. Each window pins its matcher and ClickHouse target settings.

`Batch.Window.DurationInSec` sets the BQTail batching window. `ClickHouse.Batch` caps the files and compressed source bytes per INSERT. A large window can contain multiple INSERTs. BqTail also caps the exact filename selector. An unsupported name or individually oversized object stops the window with an error. A redelivery skips acknowledged chunks, so an invocation can resume the remainder after running out of time before submission.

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
