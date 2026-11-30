# flink

Flink 2.2 benchmark jobs. The Kafka scenarios read Kafka (Avro via Confluent
Schema Registry) → SQL → blackhole; the `clickhouse` scenario reads FTW
field-boundary Parquet from a public S3 bucket → ClickHouse. See the
[root README](../README.md) for the scenario definitions and the overall
benchmark protocol. Both jobs ship in the same uber jar; the
`FlinkDeployment`'s `entryClass` selects one.

`SqlBenchmarkJob` (Table API) creates the `kafka_source` table over the datagen
topic (DDL columns mirror [`user_record.avsc`](../datagen/src/user_record.avsc)),
runs the scenario selected by the `SCENARIO` env var (`projection`, `filter`, or
`dynamic-table`), and writes to an anonymous blackhole sink.

`ClickHouseBenchmarkJob` (DataStream) reads the FTW fiboa Parquet prefix with
a continuously-monitoring `FileSource` (path from the `S3_PATH` env;
DataStream because the ClickHouse sink is DataStream-only) and writes
`RowData` to ClickHouse with the official
[`flink-connector-clickhouse`](https://github.com/ClickHouse/flink-connector-clickhouse)
async sink (HTTP + RowBinary, at-least-once). Batching matches the other
engines' 1M-records / 1s config: with 4 sink subtasks each caps at 250k
rows with a 1s flush, plus flink-only memory guards (512 MB/batch, 2
in-flight, 300k buffered per subtask) — the deployment shrinks managed
memory so the heap can hold that worst case. Every batching knob is a
`SINK_*` env var in the FlinkDeployment (defaults in the job class), so
tuning needs a re-apply, not an image rebuild; keep
`SINK_MAX_BUFFERED_REQUESTS` strictly above `SINK_MAX_BATCH_SIZE`. The sink mapper renames the colon-separated fiboa fields, flattens
the nested `bbox` group (read via the vectorized `NestedColumnReader`) to
four `bbox_*` columns, hex-encodes the
WKB geometry (the connector's RowBinary serializer stringifies `byte[]`, so
raw bytes cannot be written; the other engines hex for parity), and derives
`row_id = id + "_" + md5(raw WKB)` — the same derivation as the streamling
SQL transform and the bento mapping (root README explains why). It bootstraps
the database/table DDL over plain HTTP on startup.

## Build

Requires JDK 17.

```sh
mvn test        # no-cluster tests: Kafka + JDBC lookup DDL/SQL planning + clickhouse mapper/fixture parquet read
mvn package     # uber jar with Kafka, JDBC (PostgreSQL), ClickHouse connectors, and parquet format bundled
```

Image (from the repo root, on Apple Silicon add `--platform linux/amd64`):

```sh
docker build --platform linux/amd64 -t 306856845084.dkr.ecr.us-east-1.amazonaws.com/streamling-comparison-benchmarks/flink:latest flink/
```

## Install the operator

The [Flink Kubernetes Operator](https://nightlies.apache.org/flink/flink-kubernetes-operator-docs-release-1.15/)
1.15 runs the `FlinkDeployment`. Install it once per cluster
([quick start](https://nightlies.apache.org/flink/flink-kubernetes-operator-docs-release-1.15/docs/try-flink-kubernetes-operator/quick-start/)):

```sh
# 1. cert-manager (required by the operator's admission webhook)
kubectl apply -f https://github.com/jetstack/cert-manager/releases/download/v1.18.2/cert-manager.yaml

# 2. operator Helm chart, version 1.15.0
helm repo add flink-operator-repo https://downloads.apache.org/flink/flink-kubernetes-operator-1.15.0/
helm install flink-kubernetes-operator flink-operator-repo/flink-kubernetes-operator

# 3. verify the operator pod is running
kubectl get pods
```

The chart also creates the `flink` service account and its Role/RoleBinding in the
operator's namespace — that is the `serviceAccount: flink` the `FlinkDeployment`
runs as (it lets the job manager create task-manager pods and HA config maps), so
no service account manifest ships in this module. Deploy the `FlinkDeployment` in
the operator's namespace; to run it elsewhere, recreate that RBAC in the target
namespace per the operator's
[RBAC docs](https://nightlies.apache.org/flink/flink-kubernetes-operator-docs-release-1.15/docs/operations/rbac/).

## Deploy

Also needs the `streamling-msk` secret and the in-cluster Schema Registry (see
root README).

```sh
kubectl apply -f flink/flink-deployment-kafka.yaml
```

Configuration lives in the `FlinkDeployment` env vars: `SCENARIO`, `KAFKA_TOPIC`,
`KAFKA_CONSUMER_GROUP`, plus the MSK connection from the secret. Job parallelism
is set by `spec.job.parallelism` (4) in `flink-deployment-kafka.yaml`. The job manager
runs on the `common` node group; the task manager (3 CPU / 13 Gi, 4 slots,
parallelism 4) on the `bench` node group.

## Benchmarking

Per measured run:

1. Set `SCENARIO`, bump `KAFKA_CONSUMER_GROUP`, and set `scenario` in
   `metrics.reporter.otel.scope.variables.additional` to match, then
   `kubectl apply -f flink/flink-deployment-kafka.yaml` — the operator redeploys the
   job. The source always re-reads from earliest (`scan.startup.mode` =
   `earliest-offset`); the fresh group name is so broker-side lag metrics track
   this run instead of a previous run's committed offsets.
2. Engine metrics: the job's OpenTelemetry reporter (bundled `metrics-otel`
   plugin, enabled in `flinkConfiguration`) pushes OTLP/gRPC straight to the
   CloudWatch agent — no scrape port — which forwards to CloudWatch (PromQL /
   Query Studio — see the root [README Metrics](../README.md#metrics)), labeled
   `engine`/`scenario`. Throughput comes from the Flink source/sink operator
   metrics `numRecordsInPerSecond` / `numRecordsOut` and `busyTimeMsPerSecond`
   (confirm the exact OTLP-exported metric name in Query Studio). The Flink UI
   (`kubectl port-forward svc/flink-sql-benchmark-rest 8081`) shows `numRecordsIn`
   live.
3. Wall clock = job start (UI) until source lag reaches zero / `numRecordsIn`
   stops growing at the preloaded count.

First run against a freshly registered schema: check the task manager logs for
Avro deserialization errors before trusting numbers — the reader schema is derived
from the DDL, so a DDL/`user_record.avsc` mismatch surfaces there (nullable
columns silently null-fill on field-name typos).

### clickhouse scenario

Needs the `clickhouse` secret (root README) instead of the MSK one — the
source bucket is public and read anonymously:

```sh
kubectl apply -f flink/flink-deployment-clickhouse.yaml
```

[`flink-deployment-clickhouse.yaml`](flink-deployment-clickhouse.yaml) sets
`entryClass` to `ClickHouseBenchmarkJob`, stages the `flink-s3-fs-hadoop`
plugin (`ENABLE_BUILT_IN_PLUGINS`), and configures anonymous s3a access
(`s3.aws.credentials.provider: …AnonymousAWSCredentialsProvider` — the public
bucket rejects requests signed by principals without S3 IAM permissions —
plus path-style addressing, since the dotted bucket name breaks TLS with
virtual-host URLs). `S3_PATH` accepts any prefix or a single object, but the
default is the whole dataset — streamling cannot scope narrower, and all
engines must read the same data. The DDL bootstrap and the
sink's connection ping run in `main()` on the job manager, so ClickHouse
must be reachable from the `common` node group too.

Measure from deploy until the sink's `numRecordsIn` plateaus at the
ground-truth count (root README), and confirm with
`SELECT count() FROM benchmark.ftw_fields_flink FINAL`; `TRUNCATE` the table
between measured runs. The DDL bootstrap is `CREATE TABLE IF NOT EXISTS`, so
after any schema change (or a run with an outdated image) `DROP` the table —
a stale-schema table silently persists and either corrupts or rejects the
next run's inserts. The source monitors the paths continuously (like the
Kafka scenarios), so the job keeps running after the backlog drains.
Checkpointing is off (no durable checkpoint storage exists in this setup, and
the memory-backed default cannot hold the sink's buffered rows), so a failed
job restarts from scratch and re-reads — same semantics as a restarted
streamling/bento pod; the at-least-once duplicates collapse via
ReplacingMergeTree. It is also a hard blocker with this dataset: the
connector's sink-state serializer uses `writeUTF`, which caps strings at
64 KB, and giant polygons hex-encode well past that — with checkpointing on,
any such row buffered at snapshot time fails the checkpoint and (with the
default zero tolerated failures) restart-loops the job.

### dynamic-table scenario

Needs both `streamling-msk` and `streamling-postgres` secrets, a seeded
`streamling.bench_watchlist` table, and a freshly built Flink image containing
`flink-connector-jdbc-core`, `flink-connector-jdbc-postgres`, and the PostgreSQL
JDBC driver:

```sh
kubectl apply -f flink/flink-deployment-dynamic-table.yaml
```

[`flink-deployment-dynamic-table.yaml`](flink-deployment-dynamic-table.yaml)
sets `SCENARIO=dynamic-table` on `SqlBenchmarkJob`, joining `kafka_source`
against the `watchlist` JDBC lookup table (`lookup.cache = 'PARTIAL'`,
`cache-missing-key = 'true'`, `expire-after-write = '1h'`). Per measured run:

1. Set `KEYSPACE_SIZE` (`K`) and `LOOKUP_CACHE_MAX_ROWS` (`≥ K`, e.g. `1.1 × K`
   to avoid premature LRU eviction), bump `KAFKA_CONSUMER_GROUP`, and update
   `scenario` in `metrics.reporter.otel.scope.variables.additional`
   (`dynamic-table-s|m|l|xl|cold-1m|cold-10m`).
2. `flink-connector-jdbc` (`4.0.0-2.0`) supports only `PARTIAL` (or `NONE`)
   caching, does not implement `SupportsLookupCustomShuffle`, and runs
   synchronous lookups (1 in-flight query per subtask). Because `test.user` is
   not partitioned by `id % K`, at `parallelism = P` each subtask warms and
   holds up to `K` entries (`P × K` queries and entries across the TaskManager)
   with `P` concurrent PG connections. Run constrained-memory comparisons at
   `parallelism: 1` for a direct `1×` cache footprint. (An eager full-table
   load in Flink requires DataStream broadcast state or Flink CDC + temporal
   join, which is outside this SQL-only JDBC comparison.)
3. `taskmanager.memory.managed.fraction: "0.05"` maximizes JVM heap for the
   Guava lookup cache since the job holds no RocksDB state.

## Local

Create `.env` (gitignored) to hold local defaults for running against a local Kafka +
Schema Registry (e.g. the Redpanda one-liner in [`datagen/README.md`](../datagen/README.md)).
The planning smoke test (`mvn test`) covers SQL/DDL validity without any services.
