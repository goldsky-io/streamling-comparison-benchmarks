# streamling

Streamling benchmark pipelines. The current scenarios read Kafka (Avro via
Confluent Schema Registry) → SQL → blackhole; more will be added over time. See the
[root README](../README.md) for the scenario definitions and the overall benchmark
protocol.

[`configmap.yaml`](configmap.yaml) holds both pipelines (`projection.yaml`,
`filter.yaml`); [`deployment.yaml`](deployment.yaml) runs one of them — the
pipeline file passed in `args` selects the scenario. Kafka/Schema Registry
connection comes from `STREAMLING__*` env vars fed by the shared `streamling-msk`
secret.

## Build

The image downloads the prebuilt linux/x86_64 streamling release binary
(pinned via `STREAMLING_VERSION` in the [`Dockerfile`](Dockerfile)):

```sh
docker build --platform linux/amd64 -t 306856845084.dkr.ecr.us-east-1.amazonaws.com/streamling-comparison-benchmarks/streamling:latest streamling/
```

## Deploy

```sh
kubectl apply -f streamling/configmap.yaml
kubectl apply -f streamling/deployment.yaml
```

## Benchmarking

Per measured run:

1. Pick the scenario (`args` in `deployment.yaml`), bump the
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
3. Engine metrics: `deployment.yaml` pushes OTLP to the CloudWatch agent, which
   forwards to CloudWatch (PromQL / Query Studio — see the root
   [README Metrics](../README.md#metrics)). Streamling is OTLP push-only (no
   scrape endpoint). Exported, labeled `engine`/`scenario`:
   `streamling_input_rows_total`, `streamling_output_rows_total`,
   `streamling_elapsed_compute_milliseconds_sum`.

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
