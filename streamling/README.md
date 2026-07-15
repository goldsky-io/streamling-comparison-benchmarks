# streamling

Streamling benchmark pipelines. The Kafka scenarios read Kafka (Avro via
Confluent Schema Registry) → SQL → blackhole; the `clickhouse` scenario reads
Parquet from R2 → ClickHouse. See the [root README](../README.md) for the
scenario definitions and the overall benchmark protocol.

[`configmap.yaml`](configmap.yaml) holds the pipelines (`projection.yaml`,
`filter.yaml`, `clickhouse.yaml`); [`deployment-kafka.yaml`](deployment-kafka.yaml) runs one
of the Kafka scenarios — the pipeline file passed in `args` selects it — and
[`deployment-clickhouse.yaml`](deployment-clickhouse.yaml) runs the `clickhouse`
scenario. Kafka/Schema Registry connection comes from `STREAMLING__*` env vars
fed by the shared `streamling-msk` secret; the `clickhouse` scenario instead
uses the `r2-credentials` secret (standard `AWS_*` vars — the file source's
object_store reads the environment) and the `clickhouse` secret
(`STREAMLING__CLICKHOUSE_SINK__*`), see the root README setup.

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
scenarios. Rescope the dataset by editing the source `path` in
`configmap.yaml` and re-applying (`STREAMLING__*` env vars only override app
config sections, not pipeline fields). The path must be a `/`-terminated
directory prefix — globs are not expanded for `s3://` URLs, and a prefix above
the `dt=` dirs would ingest the entire dataset history and add an auto-detected
`dt` partition column to the table — so the scope is always one day partition
(default `.../dt=2025-06-01/`), and the flink/bento runs must point at the same
day. When changing the day between runs, `DROP`/`TRUNCATE` the table first.
Measure from deploy until `streamling_output_rows_total` plateaus at the
ground-truth count (root README), and confirm with
`SELECT count() FROM benchmark.ethereum_logs_streamling FINAL`. The sink
auto-creates the table (`ReplacingMergeTree() PRIMARY KEY (id) ORDER BY (id)`;
`schema_override` in the pipeline pins non-Nullable columns matching the other
engines); `TRUNCATE` it between measured runs. Checkpoint state lives in
`/tmp/state.db` (fresh per pod), so a restarted pod re-reads the prefix from
scratch — duplicates collapse via ReplacingMergeTree.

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
`docker run -p 8123:8123 clickhouse/clickhouse-server` with the R2 credentials
in the environment (the pipeline already points at a single day partition):

```sh
AWS_ENDPOINT=https://<account-id>.r2.cloudflarestorage.com \
AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... AWS_REGION=auto \
STREAMLING__CLICKHOUSE_SINK__URL=http://localhost:8123 \
STREAMLING__CLICKHOUSE_SINK__DATABASE=default \
STREAMLING__STATE_BACKEND__SQLITE__DATABASE_PATH=/tmp/streamling-bench-state.db \
streamling clickhouse.yaml
```
