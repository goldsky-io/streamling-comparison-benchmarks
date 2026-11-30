# streamling

Streamling benchmark pipelines. The Kafka scenarios read Kafka (Avro via
Confluent Schema Registry) → SQL → blackhole; the `clickhouse` scenario reads
FTW field-boundary Parquet from a public S3 bucket → ClickHouse. See the
[root README](../README.md) for the scenario definitions and the overall
benchmark protocol.

[`configmap.yaml`](configmap.yaml) holds the pipelines (`projection.yaml`,
`filter.yaml`, `clickhouse.yaml`, and per-tier `dynamic-table-{10k,100k,1m,10m}.yaml`);
[`deployment-kafka.yaml`](deployment-kafka.yaml) runs `projection` or `filter` —
the pipeline file passed in `args` selects it — [`deployment-clickhouse.yaml`](deployment-clickhouse.yaml)
runs `clickhouse`, and [`deployment-dynamic-table.yaml`](deployment-dynamic-table.yaml)
runs `dynamic-table`. Kafka/Schema Registry connection comes from `STREAMLING__*`
env vars fed by the shared `streamling-msk` secret; `dynamic-table` additionally
uses the `streamling-postgres` secret (`STREAMLING__DYNAMIC_TABLE_BACKEND__POSTGRES__*`);
`clickhouse` instead reads the public bucket anonymously (`AWS_SKIP_SIGNATURE=true` +
`AWS_REGION` env — the file source's object_store reads the environment; the
bucket rejects requests signed by principals without S3 IAM permissions) and
uses the `clickhouse` secret (`STREAMLING__CLICKHOUSE_SINK__*`), see the root
README setup.

## Build

The image downloads the prebuilt linux/x86_64 streamling release binary
(pinned via `STREAMLING_VERSION` in the [`Dockerfile`](Dockerfile)):

```sh
docker build --platform linux/amd64 -t 306856845084.dkr.ecr.us-east-1.amazonaws.com/streamling-comparison-benchmarks/streamling:latest streamling/
```

## Deploy

```sh
kubectl apply -f streamling/configmap.yaml
kubectl apply -f streamling/deployment-kafka.yaml
```

## Benchmarking

Per measured run:

1. Pick the scenario (`args` in `deployment-kafka.yaml`), bump the
   `STREAMLING__KAFKA_SOURCE__CONSUMER_GROUP_ID` suffix, and set the `scenario`
   value in `STREAMLING__OPEN_TELEMETRY_METRICS__GLOBAL_TAGS` to match, then
   re-apply. The read position comes from checkpoint state, which lives in
   `/tmp/state.db` — fresh per pod, so every run reads from `earliest` (persisted
   state would otherwise override `starting_offsets`). The fresh group id is for
   broker-side lag metrics, which would otherwise start from a previous run's
   committed offsets.
2. Measure one of two ways:
   - **Timed run**: add
     `STREAMLING__NUM_RECORDS_BEFORE_STOP=<N>` to the env — the process exits
     cleanly once the sink has seen ≥ N rows. Wall clock = first to last log
     timestamp (`kubectl logs`). Note the container restarts under a Deployment
     after exiting; grab logs from the completed run
     (`kubectl logs <pod> --previous`). For the `filter` scenario N is the
     *post-filter* count (~10% of the preload).
   - **Lag drain**: watch broker-side consumer-group lag reach zero (offsets are
     committed at each 5s checkpoint).
3. Engine metrics: `deployment-kafka.yaml` pushes OTLP to the CloudWatch agent, which
   forwards to CloudWatch (PromQL / Query Studio — see the root
   [README Metrics](../README.md#metrics)). Streamling is OTLP push-only (no
   scrape endpoint). Exported, labeled `engine`/`scenario`:
   `streamling_input_rows_total`, `streamling_output_rows_total`,
   `streamling_elapsed_compute_milliseconds_sum`.

### clickhouse scenario

```sh
kubectl apply -f streamling/deployment-clickhouse.yaml
```

The `file` source runs in its default continuous mode (polls the path for new
files, never terminates), so the pipeline behaves like the unbounded Kafka
scenarios. The SQL transform renames the colon-separated fiboa fields,
flattens the nested `bbox` group to four `bbox_*` columns, hex-encodes the
WKB geometry, and derives
`row_id = id || '_' || md5(geometry)` — the same derivation as the flink
mapper and the bento mapping (root README explains why).
Measure from deploy until `streamling_output_rows_total` plateaus at the
ground-truth count (root README), and confirm with
`SELECT count() FROM benchmark.ftw_fields_streamling FINAL`. The sink
auto-creates the table (`ReplacingMergeTree() PRIMARY KEY (row_id)
ORDER BY (row_id)`; `schema_override` in the pipeline pins `row_id`
non-Nullable, since a Nullable ORDER BY key is rejected); `TRUNCATE` it
between measured runs. Checkpoint state lives in `/tmp/state.db` (fresh per
pod), so a restarted pod re-reads the prefix from scratch — duplicates
collapse via ReplacingMergeTree (row_id is content-deterministic).

### dynamic-table scenario

Needs both `streamling-msk` and `streamling-postgres` secrets, plus a seeded
`streamling.bench_watchlist` table (see root README). Streamling pipeline YAML
does not interpolate `${ENV}` inside SQL, so each tier has its own entry in
`configmap.yaml` (`dynamic-table-10k.yaml`, `dynamic-table-100k.yaml`,
`dynamic-table-1m.yaml`, `dynamic-table-10m.yaml`):

```sh
kubectl apply -f streamling/configmap.yaml
kubectl apply -f streamling/deployment-dynamic-table.yaml
```

Per measured run:

1. Select the tier pipeline in `args`, bump
   `STREAMLING__KAFKA_SOURCE__CONSUMER_GROUP_ID`, and set `scenario` in
   `STREAMLING__OPEN_TELEMETRY_METRICS__GLOBAL_TAGS`
   (`dynamic-table-s|m|l|xl|cold-1m|cold-10m`).
2. `STREAMLING__DYNAMIC_TABLE_BACKEND__POSTGRES__CACHE_ENABLED=true` eagerly
   cursor-loads the full Postgres table into local memory at startup and then
   serves boolean `dynamic_table_check()` from RAM (~1 QPS `MAX(updated_at)`
   heartbeat in steady state; append-only — deletes/updates require restart).
   Set it to `false` for ad-hoc uncached checks.
3. For the decoupled `M ≫ K` primary tiers (`cold-1m`: `M=1M`, `cold-10m`:
   `M=10M` at `K=100k`), keep `args` on `dynamic-table-100k.yaml` and re-seed
   Postgres with the target `TABLE_ROWS`.

## Local

Against a local Kafka + Schema Registry (e.g. the Redpanda one-liner in
[`datagen/README.md`](../datagen/README.md)), after producing with datagen: copy
the pipeline block out of `configmap.yaml` into a local file, then

```sh
STREAMLING__KAFKA_SOURCE__BROKERS=localhost:9092 \
STREAMLING__KAFKA_SOURCE__SCHEMA_REGISTRY_URL=http://localhost:8081 \
STREAMLING__KAFKA_SOURCE__CONSUMER_GROUP_ID=bench-local-1 \
STREAMLING__STATE_BACKEND__SQLITE__DATABASE_PATH=/tmp/streamling-bench-state.db \
STREAMLING__NUM_RECORDS_BEFORE_STOP=100000 \
streamling projection.yaml
```

The `clickhouse` pipeline runs locally against
`docker run -p 8123:8123 clickhouse/clickhouse-server` — the bucket is public,
so no credentials. The full prefix is ~218 GiB; for a small local run,
download one object into a local directory and point the source `path` at
that directory instead (single-object paths don't work — see above):

```sh
AWS_SKIP_SIGNATURE=true AWS_REGION=us-west-2 \
STREAMLING__CLICKHOUSE_SINK__URL=http://localhost:8123 \
STREAMLING__CLICKHOUSE_SINK__DATABASE=default \
STREAMLING__STATE_BACKEND__SQLITE__DATABASE_PATH=/tmp/streamling-bench-state.db \
streamling clickhouse.yaml
```
