# bento

[Bento](https://warpstreamlabs.github.io/bento/) benchmark pipelines. The Kafka
scenarios read Kafka (Avro via Confluent Schema Registry) → Bloblang mapping →
drop (no-op); the `clickhouse` scenario reads FTW field-boundary Parquet from a
public S3 bucket → ClickHouse. See the [root README](../README.md) for the
scenario definitions and the overall benchmark protocol.

> **The `clickhouse` scenario is broken on upstream bento images**: their
> vendored parquet-go v0.29.0 cannot parse these files (reproduced against
> both 1.18.1 and latest with a real object from the bucket, while
> duckdb/pyarrow read the same files fine, and bento has no other parquet
> decoder). The root cause is a parquet-go thrift decoding bug fixed in
> v0.30.0 — the [custom Docker image](#custom-docker-image) builds bento with
> the fixed library.

[`configmap.yaml`](configmap.yaml) holds the pipelines (`projection.yaml`,
`filter.yaml`, `clickhouse.yaml`, `dynamic-table.yaml`);
[`deployment-kafka.yaml`](deployment-kafka.yaml) runs `projection` or `filter` —
the config file passed in `args` selects it — [`job-clickhouse.yaml`](job-clickhouse.yaml)
runs `clickhouse` as a one-shot Job (bento's `aws_s3` input exits when the
prefix is drained, so unlike the other engines there is nothing to keep
running), and [`deployment-dynamic-table.yaml`](deployment-dynamic-table.yaml)
runs `dynamic-table` using the upstream `ghcr.io/warpstreamlabs/bento:1.18.1`
image (which already bundles the `postgres` SQL driver). Connections come from
`${ENV}` interpolation fed by `streamling-msk` (Kafka), `streamling-postgres`
(RDS PostgreSQL), or `clickhouse` (see the root README setup).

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
  walking the bucket prefix (`force_path_style_urls` — the dotted bucket name
  breaks TLS with virtual-host addressing) with the `to_the_end` scanner —
  each Parquet object arrives whole as one message (≤ ~330 MB in this
  dataset). The bucket rejects requests signed by principals without S3 IAM
  permissions, and bento's `credentials` config has no anonymous mode — the
  Job instead forces unsigned requests via the SDK env
  `AWS_AUTH_SCHEME_PREFERENCE=noAuth`, so no AWS credentials or IAM grant
  are involved, like the other engines.
- **Decode**: [`parquet_decode`](https://warpstreamlabs.github.io/bento/docs/components/processors/parquet_decode)
  (experimental) — one structured message per row; see [Memory](#memory) for
  its cost.
- **Transform**: `sql_insert.args_mapping` renames the colon-separated fiboa
  fields, flattens the nested `bbox` group to four `bbox_*` columns,
  hex-encodes the WKB geometry, and derives
  `row_id = id + "_" + md5(raw WKB)` — the same derivation as the
  streamling SQL transform and the flink mapper (root README explains why).
- **Output**: [`sql_insert`](https://warpstreamlabs.github.io/bento/docs/components/outputs/sql_insert)
  with `driver: clickhouse` (clickhouse-go, native protocol), batching rows, 
  `max_in_flight: 2`, and an idempotent `init_statement` that creates
  `ftw_fields_bento` (`ReplacingMergeTree ORDER BY row_id`).

## Custom Docker image

The [`Dockerfile`](Dockerfile) builds bento v1.19.0 from source with
parquet-go bumped from the pinned v0.29.0 to v0.30.1, because v0.29.0 cannot
decode this dataset's Parquet footers:

Recent Parquet writers can include `is_min_value_exact` and
`is_max_value_exact` boolean fields in column statistics. In parquet-go
v0.29.0, skipping one of these compact-Thrift booleans incorrectly consumes an
extra byte. The decoder then becomes misaligned and starts interpreting
arbitrary bytes as Thrift field headers, producing exactly this family of
errors:

- `missing required field`
- `skipping unsupported thrift type`
- `int16 varint out of range`
- nonsensical nested `FIELD<MAP>`, `FIELD<SET>`, and `FIELD<STRUCT>` paths

The upstream issue describes the same cascading failures, and the fix prevents
the decoder from consuming the extra byte. It was released in parquet-go
v0.30.0; v0.30.1 is currently the latest release.

## Deploy

The Kafka scenarios run the upstream `ghcr.io/warpstreamlabs/bento` image with
the config mounted from the ConfigMap; only the `clickhouse` scenario needs
the custom image above (build, push, and point `job-clickhouse.yaml` at it).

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

On upstream images every file fails at decode (the parquet-go bug above), so
use the custom image.

#### Memory

`parquet_decode` explodes each whole S3 object into ONE in-memory batch of
per-row messages at ~4.0–4.6 KB live per row (measured). Per-file row counts
span 15k–7,709,667 (footer scan of all 1000 objects; avg 3.2M — compressed
size is a poor proxy, row *count* is what matters), so an average file needs
~14 GB live and the densest needs 30+ GB. That is a floor — processors
materialize all their output before the sink consumes any of it, so no
config streams it — which is why this Job requests 40+ Gi and needs a much
bigger node than the other engines; an undersized pod is OOMkilled
mid-insert, which ClickHouse reports as `ATTEMPT_TO_READ_AFTER_EOF` (the
native-protocol stream cuts off when the client dies). The config keeps 
everything else minimal:

- `pipeline.threads: 1` — the default is the core count, which holds that
  many decoded objects in memory at once;
- the per-row derivation lives in `sql_insert.args_mapping`, not a `mapping`
  processor — a mapping would materialize a second hex-inflated (~2×) copy
  of the whole decoded batch; with it, even a single ~300 MiB object
  OOMkilled a 13 Gi pod;
- `max_in_flight: 2` bounds in-flight insert batches (~100 MB each) while
  still overlapping insert round-trips;
- `GOMEMLIMIT` (~1 Gi under the container limit) — Go does not read cgroup
  limits, so without it the GC overshoots into the kill.

Unlike streamling/flink (long-lived Deployments watching for new files), this
runs as a one-shot Job: bento's `aws_s3` input exits once the prefix is
drained, completing the Job. Wall clock:

```sh
kubectl get job bento-clickhouse -o jsonpath='{.status.startTime} {.status.completionTime}'
```

Rescope the dataset via the `S3_PREFIX` env var (a plain string prefix; the
default is the whole flat dataset — a longer prefix like
`.../ftw_global_000` covers 100 files, but streamling can only read the whole
prefix, so keep engines on the same scope for a valid comparison).
Verify with `SELECT count() FROM benchmark.ftw_fields_bento FINAL` against the
ground-truth count (root README); `TRUNCATE` the table and
`kubectl delete job bento-clickhouse` between measured runs (a Job's pod spec
is immutable, so re-applying requires deleting it first). `backoffLimit: 0`
means a mid-run failure is not retried — delete, truncate, and re-apply.

### dynamic-table scenario

Needs both `streamling-msk` and `streamling-postgres` secrets plus a seeded
`streamling.bench_watchlist` table (see root README). Uses the upstream
`ghcr.io/warpstreamlabs/bento:1.18.1` image (no custom build needed):

```sh
kubectl apply -f bento/configmap.yaml
kubectl apply -f bento/deployment-dynamic-table.yaml
```

The pipeline (`dynamic-table.yaml`) decodes Avro via `schema_registry_decode`,
runs a `branch` whose `cached` (`memory` cache, `default_ttl: 1h`) processor
wraps `sql_select` against `streamling.bench_watchlist` followed by a `mapping`
that collapses hits/misses into a 1-byte `"1"` / `"0"` flag, and projects
matching rows (`this._matched`) while dropping non-matches with `deleted()`.
Caching `"1"` / `"0"` stores both hits and misses for the TTL window without
paying per-entry JSON array overhead or per-hit JSON parsing in steady state.

Per measured run:

1. Set `KEYSPACE_SIZE` (`K`), bump `KAFKA_CONSUMER_GROUP`, and update the
   `scenario` pod label (`dynamic-table-s|m|l|xl|cold-1m|cold-10m`).
2. `PIPELINE_THREADS` and `PG_MAX_CONNS` default to `16` (tunable via env vars
   without rebuilding). Because `watchlist_cache` is shared process-wide across
   threads, Bento decouples warmup Postgres concurrency from cache duplication
   (`1 × K` entries regardless of thread count).
3. Keep `GOMEMLIMIT` ~10–15% below the container memory limit (`11GiB` for a
   `13Gi` pod; `~880MiB` for a `1Gi` pod) and match `GOMAXPROCS` to the CPU
   limit so Go does not overshoot cgroup limits into an OOMKill at large `K`.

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
`?secure=true` from the DSN; use a bento build with the parquet-go fix, and
scope to a single object first — one whole object's rows decode into memory,
see [Memory](#memory)):

```sh
S3_PREFIX=tge-labs/ftw-global-data/predictions/vectors/alpha/results-fiboa/ftw_global_00996 \
AWS_AUTH_SCHEME_PREFERENCE=noAuth \
CLICKHOUSE_HOST=localhost CLICKHOUSE_NATIVE_PORT=9000 \
CLICKHOUSE_USER=default CLICKHOUSE_PASSWORD= CLICKHOUSE_DATABASE=default \
bento -c clickhouse.yaml
```

With an upstream bento build this is also the quickest reproduction of the
parquet-go decode failure (`skipping unsupported thrift type …`).
