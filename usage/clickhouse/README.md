# Direct GCS to ClickHouse ingestion

Deploy the existing `BqTail` and scheduled `BqDispatch` Cloud Functions. A source finalize event makes BqTail register a GCS batch window and return. BqDispatch publishes a trigger for the due window. The subsequent BqTail invocation freezes the file list, submits bulk SQL, and records the acknowledgement. ClickHouse pulls Parquet directly from GCS. A later BqTail invocation verifies source coverage.

## Additive destinations and actions

Existing BigQuery rules keep their current path when no ClickHouse extension or action is present. Do not add a `Mode` or action-level `Service` selector.

- [rule-additive.yaml](rule-additive.yaml): retain the existing BigQuery `Dest` fields and add `Dest.ClickHouse`. Both read original GCS inputs. Root success follows final BigQuery destination delivery and ClickHouse source verification. Its `clickhouse.query` example appends a summary before deleting the source.
- [rule-bq-then-clickhouse.yaml](rule-bq-then-clickhouse.yaml): a normal BigQuery rule whose root success runs `clickhouse.load`. That action reads and verifies the same original GCS inputs, then its nested success deletes them. This is a sequential copy, not a copy of BigQuery-transformed rows.
- For ClickHouse-only ingestion put only `ClickHouse` inside `Dest`; its own `Target` names the table. Keep `Dest.Table` exclusively for BigQuery. Root-level `ClickHouse` is rejected with an error directing the rule author to `Dest.ClickHouse`. Older pilot windows are unsupported; reconcile and retire them before upgrading.

`clickhouse.query` accepts an append-only `SELECT`, `Dest: database.table` and optional `Append: true`. `$TempTable` resolves to source columns filtered to that workflow's frozen ClickHouse chunk IDs, including multiple source directories. It never means the whole accumulated target. Existing `query`, `copy`, `export`, `drop` and SQL dialects remain BigQuery. A query following a `clickhouse.load` parent uses that load's ClickHouse context. Nested success/failure actions keep their dependencies; sibling actions can be submitted independently.

New extension workflows persist a frozen rule, source generations and original event context before side effects. BigQuery keeps its own native jobs and completion polling; ClickHouse continuations use the existing GCS window/trigger mechanism and do not enter the BigQuery poller. Source ownership survives metadata updates and redelivery. A source-generation conflict holds the complete workflow instead of silently omitting a file. Keep rule file URLs and multi-rule entry order stable while their source generations are replayable; use a disjoint prefix for migration. Do not delete ownership/checkpoint state with the source files. Define operational state retention to exceed the redelivery/reconciliation horizon.

Source deletion is generation-protected, reports actual failures, and waits for required source loads. The original objects must stay immutable through load, query and reconciliation. A known terminal load/action validation failure selects its failure hooks; a submitted operation with a lost acknowledgment is held for reconciliation, not automatically reinserted. Notifications remain at-least-once. BigQuery failure in a new combined workflow retains original inputs instead of running the legacy quarantine/subset-retry path; BigQuery-only recovery is unchanged.

### Late file notifications

For a single directory, BQTail persists the file list in `flow.json` before sealing the window. A multi-path rule seals directory registration before discovery. When a file notification arrives after sealing but before its individual claim, BQTail checks the rule, destination, file URL, generation, and size against the saved workflow. It acknowledges a matching file if the intake window, continuation window, or completion marker still exists. This acknowledgement confirms batch membership. Check `done` and the destination checkpoints to verify delivery.

If the source changed, the manifest is unavailable, or both windows disappeared before completion, BQTail reports a retryable error. Reconcile the saved workflow and its checkpoints before replaying. Removing the seal or re-uploading a file under a new name can create a duplicate load.

### Conservative defaults

These are BqTail defaults applied field by field at rule decoding; they do not modify BigQuery settings or an in-flight frozen plan.

| Omitted setting | Value |
| --- | --- |
| IngestionMode | coordinator_read |
| Batch.MaxFiles / MaxBytes | 100 / 64 MiB compressed source |
| MaxThreads / MaxInsertThreads | 2 / 1 |
| MaxMemoryUsage | 1 GiB per query |
| MaxExecutionTime | 60 seconds |
| MinInsertBlockRows / MinInsertBlockBytes | 0 / 16 MiB uncompressed |

Missing engine assertions and cluster names are resolved from the actual target before ClickHouse submission and frozen with the logical load. An explicit assertion is checked; there is no guessed cluster or automatic mode fallback. Discovery does not block BigQuery submission. Cluster modes require a Distributed target. Endpoint, target, source bucket, columns and immutable-name contract remain explicit. A file above the byte cap needs a larger explicit cap.

An omitted outer Batch on a new ClickHouse-only rule uses a 10-second window. Adding ClickHouse to an unbatched BigQuery rule preserves per-file grouping. Existing outer BigQuery batches retain their configured grouping and window. Function deadlines must allow query execution plus preflight and checkpoint headroom; start with at least 180 seconds for the default 60-second query budget. Per-query memory/thread caps do not cap aggregate cluster concurrency.

### Current boundaries and rollout

Parquet source loads and append-only ClickHouse queries are supported. JSON/CSV/Avro BigQuery-only rules remain unchanged; they do not acquire ClickHouse format support automatically. New extension workflows reject OnLoad, rolling/cross-window groups, source move actions, SDK ForceSendFields/NullFields overrides, and ClickHouse action conditions. Combined BigQuery groups above 10,000 source URIs are rejected before submission because the legacy multi-part path is not verified. These restrictions are scoped to rules opting into the extension.

Upgrade and verify all readers/executors for the rule scope before installing nested-provider rules: older readers can ignore `Dest.ClickHouse` and run existing source cleanup. An old action runner rejects `clickhouse.query`/`clickhouse.load`, protecting against silently routing those operations to BigQuery, but it does not solve the nested-destination rollout requirement. Handle old pending state and rollback at an explicit boundary. Keep the six shared pilot query tables and GLOBAL joins unchanged.

The additive destination/action implementation has local regression, transport and race checks. The real-GCS performance numbers below belong to the earlier loader revision; they are not a live-cluster benchmark of the new coordination path.

## Configuration

Choose one example for each feed. All destination examples use `Dest.ClickHouse`; load actions use `Request.ClickHouse`. [rule-distributed.yaml](rule-distributed.yaml) contains the distributed-read settings used in the shorter-window benchmark. [rule.yaml](rule.yaml) retains the conservative local `MergeTree` example. Replace the example feed, bucket, endpoint, cluster, target and column schema before installing a rule; the benchmark's temporary infrastructure has been removed.

1. Add the chosen rule to the existing BqTail `RulesURL`. Deploy a GCS finalize trigger for the source bucket and the existing operational trigger bucket. Scope the rule to one immutable feed and ensure that no other enabled rule matches it. Each batch window discovers files in one directory. Use literal directory segments and unique filenames. Enforce immutability and retain objects through verification and reconciliation.
2. Precreate the Distributed wrapper and matching backing tables for `rule-distributed.yaml`, as described below. [table.sql](table.sql) matches the local target in `rule.yaml`. Use a stable HTTPS endpoint so verification can see acknowledged inserts. Give the ClickHouse identity INSERT and audit-column read privileges. Set `Dest.ClickHouse.GCSCollection` to a named collection with scoped source access, or leave it empty to use the server's existing authentication for the source URL. Without matching server credentials, only publicly readable objects can be loaded in that mode. Provide `BQTAIL_CH_USER` and `BQTAIL_CH_PASSWORD` to BqTail using its secret-backed runtime configuration.
3. Use the existing GCS `AsyncTaskURL`, trigger bucket and `BatchPrefix`. Restrict writes to these operational locations to the BQTail service identities. Enable retries for the Cloud Function and alert on repeated invocation errors and old batch windows. Set `FUNCTION_TIMEOUT_SEC` for BqTail below the deployed invocation timeout. Allow time for file discovery, up to 20 seconds of engine and source-view preflight, and at least `MaxExecutionTime + 45` seconds after preflight for submission and durable acknowledgment.
4. Keep the previous YAML paths stable through the rollout. For a change to routing, drain the old window at a controlled boundary or use a disjoint source prefix. Each window pins its matcher and ClickHouse target settings.

`Batch.Window.DurationInSec` sets the BQTail batching window. `Dest.ClickHouse.Batch` caps the files and compressed source bytes per INSERT. A large window can contain multiple INSERTs. BqTail also caps the exact filename selector. An unsupported name or individually oversized object stops the window with an error. A redelivery skips acknowledged chunks, so an invocation can resume the remainder after running out of time before submission.

### Route Parquet files by table name

ClickHouse-only rules can capture a table name from the object path with the same `Dest.Pattern` and `Dest.Parameters` used by BigQuery rules. Set `Dest.ClickHouse.Target` to a fixed database and a table parameter, and enumerate the permitted targets in `Dest.AllowedClickHouseTargets`. For example, add the following routing fields to a ClickHouse rule for `/ready/segments/`.

```yaml
Dest:
  Pattern: '^/ready/segments/([a-z0-9_]+)/[^/]+/[^/]+\.parquet$'
  Parameters:
    - Name: tableName
      Expression: '$1'
  AllowedClickHouseTargets:
    - ingest.segments_a
    - ingest.segments_b
  ClickHouse:
    Target: 'ingest.${tableName}'
    # Supply the endpoint, source bucket, columns, and settings for these tables.
```

All targets in one rule use its declared Parquet schema. BQTail assigns files to windows by their resolved table and pins the table for retries. A YAML file can contain one rule or a list of rules. Keep the file URL and list order stable while old windows can be replayed.

### Tested distributed-read profile

The distributed example uses a 10-second window, `distributed_read`, a matching Distributed target, up to 1,000 files or 1 GiB compressed per INSERT, 16 read threads, eight insert threads, a 32 GiB per-query memory limit and 512 MiB insert blocks. It uses direct `s3Cluster` reads with server-configured source credentials. Provision those credentials and the required remote-reader privileges on every reader node before activation, as described under ingestion modes.

Two five-minute runs each offered 19,200 GCS files (9.862 GiB compressed) at about 64 files/s. With this profile, the 10-second arm measured median file-to-written latency of 24.6 seconds, p95 of 76.2 seconds, and 31.6 MiB/s including the final drain. The 30-second arm used the same insert settings and measured 44.9 seconds, 103.6 seconds and 27.3 MiB/s, respectively. Each arm retained exactly 629,145,600 rows after replaying all batch windows and 128 sampled original source notifications. Exact per-file sequence checks, sharding and single-INSERT checks passed.

These were paced tests with synthetic Parquet data in real private GCS, with an offered rate around 33.7 MiB/s. They do not establish maximum throughput for another schema or cluster. Dispatch waiting dominated the latency tail. The existing one-minute scheduler had approximately 55-second invocations and occasional gaps near two minutes between starts, so a 10-second collection window does not promise 10-second ingestion latency. The memory limit applies per query; concurrent queries share cluster resources. Tune concurrency and merge headroom for the target cluster. Selecting this example does not change the code default of `coordinator_read` when `IngestionMode` is omitted.

## Distributed targets

Set `Dest.ClickHouse.ExpectedEngine: Distributed` and point `Dest.ClickHouse.Target` at the wrapper. Use an explicit sharding key and append-only `MergeTree` or `ReplicatedMergeTree` backing tables. The wrapper and every backing table need `_ingest_batch_id String` and `_source_path String`. Keep `skip_unavailable_shards` off in the wrapper definition and give the initiating node access to the GCS source.

With the default `coordinator_read`, BqTail uses foreground shard delivery and the target sharding key. The initiating ClickHouse node reads GCS and routes the rows. The other ingestion modes below select parallel reads and shard-local placement explicitly. Use `internal_replication=true` on shards backed by replicated tables. Foreground delivery then acknowledges one replica per shard, and the pilot's `InsertQuorum` override is limited to direct `ReplicatedMergeTree` targets. Verification reads through the wrapper across shards and may need to retry while replicas catch up. A foreground INSERT can still fail after some shards accepted rows, so reconcile any unresolved submission across the shards before repair. Choose the ingestion mode to match the placement expected by query joins.

## Inspecting a run

Under `AsyncTaskURL/clickhouse-state/<window>/`, `manifest.json` records the pinned destination and the frozen list of exact filenames partitioned into INSERT chunks. Each chunk can have the following markers.

| Marker | Meaning |
| --- | --- |
| `.submitted` | A BqTail invocation acquired the right to send this INSERT. |
| `.written` | ClickHouse acknowledged the INSERT and BqTail checkpointed it. |
| `.verified` | BqTail checked the chunk's paths and confirmed zero rows in any missing files using the frozen GCS generations. |

Verification lists the directory's checkpoint objects once, then queries up to 128 pending INSERT IDs together with a 4 MiB estimated response budget. A larger individual chunk runs alone. BqTail groups paths by `_ingest_batch_id` and checkpoints each chunk independently. It logs the query ID, chunk count, rows read, bytes read and elapsed time. A retry skips durable verification checkpoints.

For large MergeTree tables, check the batch-ID index on each backing table. The [example schema](table.sql) uses a low Bloom filter false-positive rate because an `IN` list gives each unrelated granule multiple chances to match. Existing tables need their own index coverage, including older parts. Use representative IDs from the markers and compare selected granules against total granules on a backing table.

```sql
EXPLAIN indexes = 1
SELECT _ingest_batch_id, groupUniqArray(_source_path)
FROM ingest.events_local
WHERE _ingest_batch_id IN ('bqtail-<first ID>', 'bqtail-<second ID>')
GROUP BY _ingest_batch_id
SETTINGS use_query_condition_cache = 0, use_skip_indexes_on_data_read = 0;
```

An INSERT can have reached ClickHouse even when only `.submitted` exists. Inspect ClickHouse query logs using the ID in the marker and confirm the original query is terminal before repair. Compare the manifest against the configured `Dest.ClickHouse.Target` using the same ID. For the distributed example, query `ingest.events` so the check covers all shards. For the local example, use `ingest.events_local`.

```sql
SELECT _source_path, count()
FROM ingest.events
WHERE _ingest_batch_id = 'bqtail-<id from marker>'
GROUP BY _source_path
ORDER BY _source_path;
```

Set the GCS retention period longer than the event redelivery horizon and any operator reconciliation window. While a window remains open, BqDispatch republishes a trigger that is at least 30 minutes old. Existing submission markers still protect uncertain INSERTs from replay. Verification retries are read-only and follow the trigger's delivery policy. Republish the verification trigger if those retries expire after resolving the underlying error. Coverage verifies that each expected file contributed rows. Row-count parity is a separate pilot check.

Measure peak file arrival rate, time from window end to acknowledgement, acknowledged compressed bytes per second, active parts, merge backlog, and foreground query p95. Tune the file and byte caps alongside ClickHouse thread settings and function concurrency. Test the chosen settings on live GCS and the target cluster before rollout.

The standalone YAML examples include authentication: `rule.yaml` uses direct HTTPS with encrypted ClickHouse credentials (`IAM: false`); `rule-distributed.yaml`, `rule-additive.yaml`, and `rule-bq-then-clickhouse.yaml` show IAP with encrypted ClickHouse credentials. Replace the example endpoint, OAuth client ID, and secret references before use. For a Cloud Run IAM proxy, keep `IAM: true` and omit `IAPClientID`.

### Per-destination authentication

Configure authentication independently for each cluster using `Dest.ClickHouse.Auth` or `Request.ClickHouse.Auth` in a `clickhouse.load` action:

```yaml
Dest:
  ClickHouse:
    Endpoint: https://cluster-a-ingest.example.net
    Auth:
      IAM: true
      Credentials:
        URL: gs://config-bucket/Secrets/cluster-a.json.enc
        Key: projects/my-project/locations/us-east4/keyRings/my-ring/cryptoKeys/my-key
    # Keep the target, source columns, and other ingestion settings here.
```

`Credentials` uses BqTail's existing encrypted-file secret convention (`base.Secret`): KMS-encrypted JSON containing `Username` and `Password`. Use a full KMS key resource name. Give the runtime identity read access to that encrypted object and permission to decrypt its key. Resolved credentials stay in memory, are cached for five minutes per endpoint/secret reference, and are never added to the rule or workflow journal. Use distinct secret references for different clusters. Warm instances can retain previous credentials for up to five minutes after rotation.

`IAM` defaults to false. When true and `IAPClientID` is absent, BqTail derives the Google ID-token audience from the endpoint's exact HTTPS origin (without a trailing slash), obtains the token using its runtime identity, and sends it in `X-Serverless-Authorization`. ClickHouse Basic authentication uses `Authorization` separately. There is no separate Audience field. Grant the runtime identity Cloud Run Invoker on the proxy. If the endpoint is a custom load-balancer hostname, configure that same origin as an accepted custom audience on the receiving Cloud Run service.

For an IAP-protected HTTPS load balancer that forwards directly to private ClickHouse, add the accepted OAuth client ID:

```yaml
Dest:
  ClickHouse:
    Endpoint: https://clickhouse-ingest.example.net
    Auth:
      IAM: true
      IAPClientID: "123456789-example.apps.googleusercontent.com"
      Credentials:
        URL: gs://config-bucket/Secrets/cluster-a.json.enc
        Key: projects/my-project/locations/us-east4/keyRings/my-ring/cryptoKeys/my-key
    # Include the usual target, source columns, and ingestion settings.
```

With `IAPClientID`, BqTail uses the client ID as the token audience and sends it in `Proxy-Authorization`, leaving ClickHouse Basic auth in `Authorization`. The metadata request uses `format=full` for the identity claims required by IAP. `IAPClientID` requires `IAM: true`. Without it, the existing Cloud Run header and endpoint-origin audience are unchanged. Tokens never follow redirects.

Enable IAP on the load balancer backend, configure the OAuth client as accepted for programmatic access, and grant the BqTail runtime service account `roles/iap.httpsResourceAccessor` on that IAP resource. No OAuth client secret is needed in the BqTail rule. Keep the backend private and restrict paths that could bypass IAP. See [IAP programmatic authentication](https://docs.cloud.google.com/iap/docs/authentication-howto).

A `clickhouse.load` action accepts the identical configuration:

```yaml
OnSuccess:
  - Action: clickhouse.load
    Request:
      ClickHouse:
        Endpoint: https://cluster-b-ingest.example.net
        Auth:
          IAM: true
          Credentials:
            URL: gs://config-bucket/Secrets/cluster-b.json.enc
            Key: projects/my-project/locations/us-east4/keyRings/my-ring/cryptoKeys/my-key
        # Include the target, source columns, and other ingestion settings.
```

`clickhouse.query` inherits its preceding ClickHouse load's endpoint and authentication along with its frozen batch relation. It cannot switch that relation to another cluster; use a separate `clickhouse.load` for that cluster.

For existing rules, omitted `Auth.Credentials` retains `BQTAIL_CH_USER` / `BQTAIL_CH_PASSWORD` as a fallback. Omitted `Auth` also retains the legacy exact-origin `BQTAIL_CH_IAM_ORIGIN` opt-in. An explicit `Auth` block controls IAM itself, so `Auth: {}` disables the legacy IAM setting. New multi-cluster rules should configure credentials per destination rather than rely on these process-wide defaults.

Set `Dest.ClickHouse.GCSReadView` to a parameterized view in the target database when the loader login should only be able to read a specific source. The view takes `prefix` and `selector` string parameters and returns the configured input columns plus `source_file` (the base filename). The view must read the rule's source bucket, reject selectors and prefixes outside that rule, and use a scoped reader credential. Use a definer with source access and grant the loader SELECT on the view. Choose either `GCSReadView` or `GCSCollection`.

## Ingestion modes

These are BqTail configuration values. Each maps to ClickHouse SQL as follows.

| IngestionMode | Source reader | parallel_distributed_insert_select | Placement |
| --- | --- | --- | --- |
| coordinator_read (default) | gcs | 0 | Target sharding key |
| distributed_read | s3Cluster | 0 | Target sharding key |
| shard_local | s3Cluster | 2 | Reading shard |

ClickHouse documents the underlying [cluster source function](https://clickhouse.com/docs/sql-reference/table-functions/s3Cluster) and [parallel_distributed_insert_select setting](https://clickhouse.com/docs/operations/settings/settings#parallel_distributed_insert_select).


Omitting `Dest.ClickHouse.IngestionMode` keeps `coordinator_read`, which reads GCS on the initiating node and routes rows with the destination table's sharding key.

```yaml
Dest:
  ClickHouse:
    IngestionMode: distributed_read
    Cluster: poc
```

`distributed_read` uses `s3Cluster()` to distribute GCS reads, gathers the results at the coordinator, and routes rows through the Distributed target's sharding key. `shard_local` uses `s3Cluster()` and mode 2 to insert on the reading shard. File assignment determines row placement in `shard_local`, so queries requiring a sharding-key placement guarantee should use `coordinator_read` or `distributed_read`. Keep GLOBAL joins where related feeds use different placement.

Both cluster modes require a Distributed target whose cluster matches `Cluster`. Every reader needs the source credentials and permissions, and all destination shards must be available. Source-file selection, GCS acknowledgments and redelivery markers apply to every mode. Change modes using a fresh source prefix or after draining pending windows, since each manifest pins its mode.

For `distributed_read` with `GCSReadView`, supply a parameterized view that accepts `prefix`, `selector`, and `cluster`, uses `s3Cluster()`, and returns the configured columns plus `source_file`. The view owner must restrict source prefixes, filenames and permitted clusters. Deploy matching credentials to its reader nodes. Existing coordinator-read views keep the original two-parameter interface. The view must call `s3Cluster` with either the literal configured cluster or `{cluster:String}` as its first argument. Preflight checks that the execution plan uses only cluster reads. `shard_local` requires a direct source or named collection and rejects `GCSReadView`, because wrapping the source in a view prevents ClickHouse’s local-write optimization.

Cluster readers also need external-source privileges under the identity used for secondary queries. A source view's definer rights on the coordinator can be insufficient on remote readers. The pilot cluster's secondary reads also required `CREATE TEMPORARY TABLE`; check the loader's effective privileges for the target cluster and version. Verify a real multi-node read as the loader identity before activation. On clusters with legacy source grants, READ can expand to the legacy S3 privilege, which includes WRITE. Review the server's source-grant configuration and effective permissions before granting it.

## Experimental background file loads (disabled by default)

For an existing distributed_read rule with a direct s3Cluster source, the
following fields go under Dest.ClickHouse or a clickhouse.load action’s
Request.ClickHouse. Keep root Async enabled.

```yaml
IngestionMode: distributed_read
BackgroundInsert: true
MaxChunksPerPass: 8
```

Enable BqDispatch first. MaxConcurrentClickHouse defaults to 0, which
disables budget allocation. Example dispatcher settings (separate from the rule)

```yaml
MaxConcurrentClickHouse: 32
ClickHouseRepublishInSec: 60
```

Choose the concurrency limit based on available memory.
BqDispatch reserves capacity in storage and prioritizes older windows.
The default per-pass cap is 8. Pending windows can still check completion
with zero new submissions. The default republish interval is 60 seconds
for pending background work, subject to dispatcher scheduling.

Each invocation submits granted chunks in parallel and returns without
polling for completion. A submission has a 10 s HTTP timeout. A successful
submission leaves the workflow pending. The trigger can complete while the
durable window remains for BqDispatch. On subsequent passes BqTail checks
system.processes and system.query_log across replicas, up to 128 attempts
per request. Grant access to those tables and clusterAllReplicas before use.
Only QueryFinish with matching read/written rows and the expected file counter
allows completion. These aggregate counters do not establish per-file identity.
No target scans or footer reads run on this path. clickhouse.query actions
retain foreground execution.

The batch ID stays stable. The first .submitted marker and subsequent
.submitted-N markers are immutable claims. Query IDs end in -N. An
.attempt-N.json records the decision. Only a confirmed ExceptionBeforeStart
with code 201 or 202 and no coordinator or shard writes allows automatic retry of an unacknowledged chunk. Transport
errors stay pending. Execution exceptions, persistent mismatches and
missing evidence after ten minutes require reconciliation. Keep sources
and markers, inspect all shards by batch ID and query ID before recovery.
Never replay by deleting a claim.
An eligible frozen flow can adopt BackgroundInsert from its live rule.
Its source files, chunk boundaries, schema and destination stay frozen.
A bare .submitted claim is attempt 1. Its query ID is the original batch
ID. A retry needs a new grant for .submitted-2 and uses the ID ending in -2.

### Manually releasing one held chunk

Only an operator with write access to the workflow state should authorize
replay. A recovery marker is an assertion that cleanup is complete. BqTail
does not inspect the destination table to verify it.

1. Keep the chunk's `.failed` marker in place. Identify the latest immutable
   claim N and its batch ID. Check the frozen manifest and confirm that every
   original source file is still available and unchanged.
2. Confirm that all attempts have stopped on every replica using
   `system.processes` and that no queued writes can arrive later. Inspect
   rows by `_ingest_batch_id` on every replica. Stop if any node is
   unreachable or the outcome is uncertain.
3. If partial rows need removal, check dependent views and downstream
   effects first. For a replicated MergeTree target, run a
   [lightweight delete](https://clickhouse.com/docs/reference/statements/delete)
   once per shard against its local table, for example
   `DELETE FROM db.local_events WHERE _ingest_batch_id = '<batch-id>'`.
   Confirm zero matching rows on every replica and check for running writes
   again. Never authorize replay of a complete batch with rows still present.
4. Recheck that the latest claim is unchanged. Create `<chunk>.recovered-N`
   beside it, then remove only the original `<chunk>.failed` using its GCS
   generation precondition. Keep all submissions and attempt records.
   BqDispatch must grant attempt N+1 before another INSERT can run.

Validate query log counters on the intended topology before rollout.
Some local Distributed writes double count written rows. A saturated
ClickHouse workload can also delay admission beyond the HTTP timeout.
