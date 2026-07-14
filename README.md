# streamling-comparison-benchmarks

Throughput benchmarks comparing [Streamling](https://github.com/goldsky-io/streamling),
[Apache Flink](https://flink.apache.org/), and [Bento](https://warpstreamlabs.github.io/bento/) on identical
streaming pipelines.

## Layout

| Module | What it is |
| --- | --- |
| [`datagen/`](datagen/) | Rust load generator: produces Avro `UserRecord`s (Confluent wire format + Schema Registry) to a Kafka topic |
| [`flink/`](flink/) | Flink 2.2 Table API job running the benchmark scenarios against the same topic |
| [`streamling/`](streamling/) | Streamling pipelines (YAML) running the same scenarios |
| [`bento/`](bento/) | Bento pipelines (YAML) running the same scenarios via Bloblang |
| [`infra/`](infra/) | Terraform for EKS + MSK + ECR, plus in-cluster support manifests — Schema Registry and Redpanda Console — in `infra/k8s/` |

## Scenarios

The two scenarios below are the current set (more will follow, not all
Kafka-sourced). All three engines run them against the datagen `UserRecord`
schema ([`datagen/src/user_record.avsc`](datagen/src/user_record.avsc)). Flink
and streamling express them in SQL; Bento uses a Bloblang mapping:

| Scenario | Shape | Selectivity |
| --- | --- | --- |
| `projection` | Select every payload column (defeats projection pushdown, forces full-record decode) plus `lower(country)` and one arithmetic column | 1.0 |
| `filter` | Thin projection with `id % 10 = 0` (~10% of uniform random ids) | ~0.1 |

All sink to a blackhole/no-op, so runs measure source decode + transform compute
only. The projection's arithmetic column is float math: Flink/streamling multiply
the `price` decimal by 1.1 (streamling's DataFusion coerces to Float64, the Flink
SQL casts `1.1` to DOUBLE); Bento's Confluent decoder surfaces that decimal as raw
bytes, so it multiplies the numeric `total_bytes` field instead.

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

3. **Schema Registry** — `kubectl apply -f infra/k8s/schema-registry.yaml`.
   Serves `http://schema-registry:8081` in-cluster, backed by MSK.

   Optional: **Redpanda Console** — `kubectl apply -f infra/k8s/redpanda-console.yaml`
   for a web UI to browse the MSK topics/messages/consumer groups. It reads MSK
   over SASL/SCRAM (the `streamling-msk` secret) and decodes the Avro payloads via
   the Schema Registry. Access it with
   `kubectl port-forward svc/redpanda-console 8080:80` → `http://localhost:8080`.

4. **Images** — build and push `datagen`, `flink`, and `streamling`. The nodes are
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
(`projection|filter`) — bump the scenario value on each engine per measured run
(streamling's `GLOBAL_TAGS` env, flink's `scope.variables.additional`, bento's
`scenario` pod label).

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
