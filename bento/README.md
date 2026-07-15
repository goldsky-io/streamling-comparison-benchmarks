# bento

[Bento](https://warpstreamlabs.github.io/bento/) benchmark pipelines. The Kafka
scenarios read Kafka (Avro via Confluent Schema Registry) → Bloblang mapping →
drop (no-op); the `clickhouse` scenario reads Parquet from R2 → ClickHouse. See
the [root README](../README.md) for the scenario definitions and the overall
benchmark protocol.

[`configmap.yaml`](configmap.yaml) holds the pipelines (`projection.yaml`,
`filter.yaml`, `clickhouse.yaml`); [`deployment-kafka.yaml`](deployment-kafka.yaml) runs one
of the Kafka scenarios — the config file passed in `args` selects it — and
[`job-clickhouse.yaml`](job-clickhouse.yaml) runs the `clickhouse` scenario as a
one-shot Job (bento's `aws_s3` input exits when the prefix is drained, so unlike
the other engines there is nothing to keep running). Connections come from
`${ENV}` interpolation fed by the shared `streamling-msk` secret (Kafka) or the
`r2-credentials` + `clickhouse` secrets (see the root README setup).

## Components

- **Input**: [`kafka_franz`](https://warpstreamlabs.github.io/bento/docs/components/inputs/kafka_franz)
  reading the datagen topic from oldest, over TLS + SASL/SCRAM (MSK).
- **Decode**: [`schema_registry_decode`](https://warpstreamlabs.github.io/bento/docs/components/processors/schema_registry_decode)
  with `avro_raw_json: true` — resolves the Confluent-framed Avro to JSON.
- **Transform**: a [`mapping`](https://warpstreamlabs.github.io/bento/docs/components/processors/mapping)
  (Bloblang) — projection reshapes/derives columns; filter drops rows with
  `deleted()`.
- **Output**: [`drop`](https://warpstreamlabs.github.io/bento/docs/components/outputs/drop),
  the no-op sink.

Note: the Confluent decoder surfaces the Avro decimal `price` as raw bytes, so the
projection's arithmetic column is computed on the numeric `total_bytes` field
rather than `price` (the Flink/streamling SQL multiplies `price`). Everything else
is identical across engines.

The `clickhouse` scenario uses a different stack:

- **Input**: [`aws_s3`](https://warpstreamlabs.github.io/bento/docs/components/inputs/aws_s3)
  walking the R2 prefix (custom `endpoint` + `force_path_style_urls`, region
  `auto`) with the `to_the_end` scanner — each Parquet object arrives whole as
  one message.
- **Decode**: [`parquet_decode`](https://warpstreamlabs.github.io/bento/docs/components/processors/parquet_decode)
  (experimental) — one structured message per row; this dataset's BINARY
  columns are STRING-annotated, so everything lands as plain strings/ints.
- **Output**: [`sql_insert`](https://warpstreamlabs.github.io/bento/docs/components/outputs/sql_insert)
  with `driver: clickhouse` (clickhouse-go, native protocol), batching 20k rows
  / 5s, `max_in_flight: 2`, and an idempotent `init_statement` that creates
  `ethereum_logs_bento` (`ReplacingMergeTree ORDER BY id`).

## Deploy

No image build — Bento runs the upstream `ghcr.io/warpstreamlabs/bento` image with
the config mounted from the ConfigMap.

```sh
kubectl apply -f bento/configmap.yaml
kubectl apply -f bento/deployment-kafka.yaml
```

## Benchmarking

Per measured run:

1. Pick the scenario (`args` in `deployment-kafka.yaml`: `projection.yaml` or
   `filter.yaml`), bump the `KAFKA_CONSUMER_GROUP` suffix, and set the `scenario`
   pod label to match, then re-apply. A fresh group with `start_from_oldest: true`
   re-reads the topic from the beginning.
2. Measure via:
   - Bento's Prometheus metrics at `:4195/metrics` — scraped by the CloudWatch
     agent and forwarded to CloudWatch (PromQL / Query Studio — see the root
     [README Metrics](../README.md#metrics)). Labeled `engine`/`scenario` via the
     pod labels + scrape annotations, and prefixed `bento_` (via `metrics.mapping`)
     to match the streamling/flink naming. Key counters `bento_input_received` /
     `bento_output_sent` (`bento_output_sent` ≈ 10% of input for `filter`, ≈ input
     for `projection`);
   - broker-side consumer-group lag (offsets commit every 5s by default).

### clickhouse scenario

```sh
kubectl apply -f bento/job-clickhouse.yaml
```

Unlike streamling/flink (long-lived Deployments watching for new files), this
runs as a one-shot Job: bento's `aws_s3` input exits once the prefix is
drained, completing the Job. Wall clock:

```sh
kubectl get job bento-clickhouse -o jsonpath='{.status.startTime} {.status.completionTime}'
```

Rescope the dataset via the `S3_PREFIX` env var (a plain string prefix; the
default is the `.../dt=2025-06-01` day partition — bento could take a broader
prefix like `.../dt=2025-06`, but streamling can only scope a single day, so
keep all engines on the same day for a valid comparison). Verify with
`SELECT count() FROM benchmark.ethereum_logs_bento FINAL` against the
ground-truth count (root README); `TRUNCATE` the table and
`kubectl delete job bento-clickhouse` between measured runs (a Job's pod spec
is immutable, so re-applying requires deleting it first). `backoffLimit: 0`
means a mid-run failure is not retried — delete, truncate, and re-apply.

## Local

Against a local Kafka + Schema Registry (e.g. the Redpanda one-liner in
[`datagen/README.md`](../datagen/README.md)), after producing with datagen: copy a
pipeline out of `configmap.yaml` into a local file, drop the `tls`/`sasl` blocks
(local Redpanda is plaintext), point the brokers/registry at localhost, then

```sh
bento -c projection.yaml
```

The `clickhouse` pipeline runs locally against
`docker run -p 9000:9000 clickhouse/clickhouse-server` (native port; drop
`?secure=true` from the DSN and use a single-day `S3_PREFIX` first):

```sh
S3_PREFIX=ethereum/raw/logs/v2.0.0/dt=2025-06-01 \
AWS_ENDPOINT=https://<account-id>.r2.cloudflarestorage.com \
AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... \
CLICKHOUSE_HOST=localhost CLICKHOUSE_NATIVE_PORT=9000 \
CLICKHOUSE_USER=default CLICKHOUSE_PASSWORD= CLICKHOUSE_DATABASE=default \
bento -c clickhouse.yaml
```

Sanity-check the experimental `parquet_decode` output after the run: `id` and
`address` should be readable strings (`log_0x…` / `0x…`), not base64.
