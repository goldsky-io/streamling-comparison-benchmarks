# streamling-comparison-benchmarks

Throughput benchmarks comparing [Streamling](https://github.com/goldsky-io/streamling),
[Apache Flink](https://flink.apache.org/), and [Bento](https://warpstreamlabs.github.io/bento/) on identical
streaming pipelines.

## Layout

| Module | What it is |
| --- | --- |
| [`datagen/`](datagen/) | Rust load generator: produces Avro `UserRecord`s (Confluent wire format + Schema Registry) to a Kafka topic |
| [`flink/`](flink/) | Flink 2.2 jobs — Table API for the Kafka scenarios, DataStream for `clickhouse` |
| [`streamling/`](streamling/) | Streamling pipelines (YAML) running the same scenarios |
| [`bento/`](bento/) | Bento pipelines (YAML) running the same scenarios via Bloblang |
| [`infra/`](infra/) | Terraform for EKS + MSK + ECR, plus in-cluster support manifests — Schema Registry and Redpanda Console — in `infra/k8s/` |

## Scenarios

| Scenario | Shape | Selectivity |
| --- | --- | --- |
| `projection` | Kafka → select every payload column (defeats projection pushdown, forces full-record decode) plus `lower(country)` and one arithmetic column → blackhole | 1.0 |
| `filter` | Kafka → thin projection with `id % 10 = 0` (~10% of uniform random ids) → blackhole | ~0.1 |
| `clickhouse` | FTW field-boundary Parquet from public S3 → ClickHouse `ReplacingMergeTree ORDER BY row_id` | 1.0 |

`projection` and `filter` run against the datagen `UserRecord` schema
([`datagen/src/user_record.avsc`](datagen/src/user_record.avsc)) and sink to a
blackhole/no-op, so they measure source decode + transform compute only. Flink
and streamling express them in SQL; Bento uses a Bloblang mapping. The
projection's arithmetic column is float math: Flink/streamling multiply
the `price` decimal by 1.1 (streamling's DataFusion coerces to Float64, the Flink
SQL casts `1.1` to DOUBLE); Bento's Confluent decoder surfaces that decimal as raw
bytes, so it multiplies the numeric `total_bytes` field instead.

`clickhouse` is the first full source→sink scenario: it reads the
[Fields of The World](https://source.coop/tge-labs/ftw-global-data) field-boundary
predictions (fiboa GeoParquet) from the **public** bucket prefix
`s3://us-west-2.opendata.source.coop/tge-labs/ftw-global-data/predictions/vectors/alpha/results-fiboa/`
— one flat directory, 1000 files (`ftw_global_00000..00999.parquet`),
~218 GiB / 3.2B rows (14k–7.7M rows per file) — into per-engine ClickHouse
tables
(`ftw_fields_{streamling,flink,bento}`, identical DDL:
`ENGINE = ReplacingMergeTree ORDER BY row_id`). Each engine applies the same
transform: rename the colon-separated fiboa fields (`metrics:area` → `area`,
…), flatten the nested `bbox` group to four `bbox_*` columns, hex-encode the
WKB `geometry` (the flink ClickHouse connector cannot write raw bytes, so
every engine stores hex for parity), and derive the dedup key
`row_id = id || '_' || md5(raw WKB)` — the
parquet `id`s restart at 1 in every file, so `id` alone would collapse 3.2B
rows to ~8M, while the content-deterministic md5 keeps rows unique *and* lets
at-least-once replays collapse. The scope is the **whole dataset**: streamling's
continuous file source ingests directory prefixes only (no globs or filename
prefixes on s3://), and since the directory is flat there is no narrower scope 
every engine can express — flink (any path) and bento (string prefix) could scope 
tighter, but comparisons must read the same data. The source is treated as unbounded —
streamling and flink keep watching for new files, like the Kafka scenarios, so
their runs are measured from deploy until the sink row count plateaus at the
dataset's ground truth.

The bucket is public but rejects requests signed by principals without S3 IAM
permissions, so streamling sends unsigned requests (`AWS_SKIP_SIGNATURE`) and
flink uses the s3a `AnonymousAWSCredentialsProvider` — no AWS credentials
anywhere (bento reaches the same via the SDK env
`AWS_AUTH_SCHEME_PREFERENCE=noAuth`). Bento is the exception twice over:
upstream bento images cannot decode these files at all (a parquet-go thrift
bug, fixed in v0.30.0), so the scenario runs a custom-built image; and its
`parquet_decode` materializes each whole object's rows in memory (~31–36 GB
for the densest 7.7M-row file), so its Job runs with a large limit on a much
larger node than the other engines — see [`bento/README.md`](bento/README.md)
for both.

```sql
-- ground truth, run once on ClickHouse itself (the bucket is public — NOSIGN):
SELECT count() FROM s3('https://s3.us-west-2.amazonaws.com/us-west-2.opendata.source.coop/tge-labs/ftw-global-data/predictions/vectors/alpha/results-fiboa/*.parquet', NOSIGN, Parquet);
-- per-engine result (FINAL collapses restart-replay duplicates):
SELECT count() FROM benchmark.ftw_fields_streamling FINAL;
SELECT count() FROM benchmark.ftw_fields_flink FINAL;
SELECT count() FROM benchmark.ftw_fields_bento FINAL;
```

## Setup

1. **Infrastructure** — `cd infra && terraform apply` (set `msk_sasl_password` in a
   local `terraform.tfvars`; it is gitignored). Creates the EKS cluster (`common` +
   `bench` node groups), the MSK cluster (SASL/SCRAM), and ECR repositories.
   Then `aws eks update-kubeconfig --name streamling-comparison-benchmarks`.

2. **MSK secret** — every module reads the shared `streamling-msk` secret.
   Get brokers from `terraform output msk_bootstrap_brokers_sasl_scram`:

   ```yaml
   apiVersion: v1
   kind: Secret
   metadata:
     name: streamling-msk
   type: Opaque
   stringData:
     KAFKA_BOOTSTRAP_SERVERS: "<bootstrap brokers, port 9096>"
     KAFKA_SECURITY_PROTOCOL: "SASL_SSL"
     KAFKA_SASL_MECHANISM: "SCRAM-SHA-512"
     KAFKA_SASL_USERNAME: "bench"
     KAFKA_SASL_PASSWORD: "<msk_sasl_password>"
   ```

   Keep it in a local `*-secret.yaml` file (gitignored) and `kubectl apply` it.

3. **ClickHouse secret** (only for the `clickhouse` scenario) — an **external**
   ClickHouse (e.g. ClickHouse Cloud: HTTPS on 8443, native TLS on 9440;
   `ReplacingMergeTree` is auto-translated to `SharedReplacingMergeTree` there,
   the DDL is unchanged). The source bucket is public and read anonymously by
   every engine, so no S3 credentials secret is needed. Like the
   MSK secret, keep it in a local gitignored `*-secret.yaml` file and
   `kubectl apply` it:

   ```yaml
   apiVersion: v1
   kind: Secret
   metadata:
     name: clickhouse
   type: Opaque
   stringData:
     CLICKHOUSE_URL: "https://<host>:8443"   # HTTP interface (streamling, flink)
     CLICKHOUSE_HOST: "<host>"               # native protocol (bento)
     CLICKHOUSE_NATIVE_PORT: "9440"
     CLICKHOUSE_USER: "default"
     # Use a password without @ : / ? % — flink/streamling consume this key
     # raw, while bento interpolates the same value into a DSN URL, so no
     # single encoding satisfies both if those characters are present.
     CLICKHOUSE_PASSWORD: "<password>"
     CLICKHOUSE_DATABASE: "benchmark"
   ```

   Create the database once: `CREATE DATABASE IF NOT EXISTS benchmark` (the
   flink job also issues it on startup). Each engine creates its own table.

4. **Schema Registry** — `kubectl apply -f infra/k8s/schema-registry.yaml`.
   Serves `http://schema-registry:8081` in-cluster, backed by MSK.

   Optional: **Redpanda Console** — `kubectl apply -f infra/k8s/redpanda-console.yaml`
   for a web UI to browse the MSK topics/messages/consumer groups. It reads MSK
   over SASL/SCRAM (the `streamling-msk` secret) and decodes the Avro payloads via
   the Schema Registry. Access it with
   `kubectl port-forward svc/redpanda-console 8080:80` → `http://localhost:8080`.

5. **Images** — build and push `datagen`, `flink`, and `streamling`. The nodes are
   x86_64, so on Apple Silicon build with `--platform linux/amd64`:

   ```sh
   aws ecr get-login-password | docker login --username AWS --password-stdin 306856845084.dkr.ecr.us-east-1.amazonaws.com
   docker build --platform linux/amd64 -t 306856845084.dkr.ecr.us-east-1.amazonaws.com/streamling-comparison-benchmarks/<module>:latest <module>/
   docker push 306856845084.dkr.ecr.us-east-1.amazonaws.com/streamling-comparison-benchmarks/<module>:latest
   ```

   `bento` needs no build or ECR repo — it runs the upstream
   `ghcr.io/warpstreamlabs/bento` image with its config mounted from a ConfigMap.

## Metrics

All three engines emit metrics into **one CloudWatch pipeline**, queryable with
**PromQL in CloudWatch Query Studio**. Every application metric carries uniform
labels **`engine`** (`streamling|flink|bento`) and **`scenario`**
(`projection|filter|clickhouse`) — bump the scenario value on each engine per
measured run (streamling's `GLOBAL_TAGS` env, flink's
`scope.variables.additional`, bento's `scenario` pod label). The `clickhouse`
scenario ships as separate always-labeled manifests
(`streamling/deployment-clickhouse.yaml`, `flink/flink-deployment-clickhouse.yaml`,
`bento/job-clickhouse.yaml`); run one engine at a time — there is a single
`bench` node.

Streamling and flink **push OTLP**; bento is **scraped**. The CloudWatch agent
(the `amazon-cloudwatch-observability` addon, configured in `infra/eks.tf` via
`agent.otelConfig`) reconciles both:

```
streamling ─ OTLP push (http :4318) ─┐   CloudWatch agent (OTel collector)
flink ────── OTLP push (grpc :4317) ─┤   otlp + prometheus receivers
bento :4195 ─ Prometheus scrape ─────┴─► otlphttp + sigv4auth
                                         └► https://monitoring.us-east-1.amazonaws.com/v1/metrics
                                              │  (PromQL / Query Studio)
Container Insights (pod CPU/mem) ─────► CloudWatch        (addon, already on)
MSK consumer-lag (DEFAULT level) ─────► CloudWatch AWS/Kafka  (free, automatic)
```

What to look at per run:

| Signal | Where | Examples |
| --- | --- | --- |
| Throughput | Query Studio (PromQL) | `rate(streamling_input_rows_total[1m])`, flink `numRecordsInPerSecond` (source), `rate(bento_input_received[1m])` — all filterable by `engine`/`scenario` |
| Output / selectivity | Query Studio | `output/input` ≈ 1.0 (`projection`), ≈ 0.1 (`filter`): `streamling_output_rows_total`, flink `numRecordsOut`, `bento_output_sent` |
| Compute cost | Query Studio | `streamling_elapsed_compute_milliseconds_sum`, flink `busyTimeMsPerSecond`, `bento_processor_latency_ns` |
| CPU / memory | Container Insights | `pod_cpu_utilization_over_pod_limit`, `pod_memory_utilization_over_pod_limit` (fair: all engines get 3 CPU / 13 Gi) |
| Kafka lag / drain time | CloudWatch `AWS/Kafka` | `SumOffsetLag`, `MaxOffsetLag`, `EstimatedMaxTimeLag` by `(Consumer Group, Topic)` |

Derived comparisons are PromQL/CloudWatch math over the above — e.g. throughput
per vCPU (throughput ÷ CPU) and time-to-drain N (lag → 0). See each module README
for its exact metric config. MSK needs no change (lag is a free DEFAULT-level
metric); Container Insights is already collected by the addon.
