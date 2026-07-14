# bento

[Bento](https://warpstreamlabs.github.io/bento/) benchmark pipelines. The current
scenarios read Kafka (Avro via Confluent Schema Registry) → Bloblang mapping →
drop (no-op); more will be added over time. See the [root README](../README.md)
for the scenario definitions and the overall benchmark protocol.

[`configmap.yaml`](configmap.yaml) holds both pipelines (`projection.yaml`,
`filter.yaml`); [`deployment.yaml`](deployment.yaml) runs one of them — the config
file passed in `args` selects the scenario. Kafka/Schema Registry connection comes
from `${ENV}` interpolation fed by the shared `streamling-msk` secret.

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

## Deploy

No image build — Bento runs the upstream `ghcr.io/warpstreamlabs/bento` image with
the config mounted from the ConfigMap.

```sh
kubectl apply -f bento/configmap.yaml
kubectl apply -f bento/deployment.yaml
```

## Benchmarking

Per measured run:

1. Pick the scenario (`args` in `deployment.yaml`: `projection.yaml` or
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

## Local

Against a local Kafka + Schema Registry (e.g. the Redpanda one-liner in
[`datagen/README.md`](../datagen/README.md)), after producing with datagen: copy a
pipeline out of `configmap.yaml` into a local file, drop the `tls`/`sasl` blocks
(local Redpanda is plaintext), point the brokers/registry at localhost, then

```sh
bento -c projection.yaml
```
