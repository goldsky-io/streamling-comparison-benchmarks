# datagen

Load generator for the streaming benchmarks. Produces synthetic `UserRecord`s to Kafka,
Avro-encoded via Confluent Schema Registry (Confluent wire format: magic byte + schema id +
Avro body). On startup it creates the topic (idempotent) and registers the schema.

The record schema is [`src/user_record.avsc`](src/user_record.avsc).

## Run locally

Needs a Kafka broker + Schema Registry. Quickest is a single-node Redpanda (bundles both):

```sh
docker run -d --name redpanda -p 9092:9092 -p 8081:8081 \
  redpandadata/redpanda:latest redpanda start \
  --overprovisioned --smp 1 --memory 1G --node-id 0 --check=false \
  --schema-registry-addr 0.0.0.0:8081 \
  --kafka-addr 0.0.0.0:9092 --advertise-kafka-addr localhost:9092

DATAGEN_TOTAL=100 RUST_LOG=info cargo run
```

Defaults target `localhost:9092` / `http://localhost:8081`, topic `test.user`.

## Configuration (all via env vars)

| Env var | Description | Default |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka brokers | `localhost:9092` |
| `KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT` / `SSL` / `SASL_SSL` / `SASL_PLAINTEXT` | `PLAINTEXT` |
| `KAFKA_SASL_MECHANISM` | e.g. `SCRAM-SHA-512` (required when protocol is SASL) | unset |
| `KAFKA_SASL_USERNAME` | required when protocol is SASL | unset |
| `KAFKA_SASL_PASSWORD` | required when protocol is SASL | unset |
| `SCHEMA_REGISTRY_URL` | Schema Registry base URL | `http://localhost:8081` |
| `SCHEMA_REGISTRY_USERNAME` | Schema Registry basic-auth user | unset |
| `SCHEMA_REGISTRY_PASSWORD` | Schema Registry basic-auth password | unset |
| `KAFKA_TOPIC` | target topic (subject is `<topic>-value`) | `test.user` |
| `KAFKA_TOPIC_PARTITIONS` | partitions when creating the topic | `1` |
| `KAFKA_TOPIC_REPLICATION_FACTOR` | replication factor when creating the topic | `1` |
| `KAFKA_LINGER_MS` | producer `linger.ms` | `100` |
| `KAFKA_BATCH_SIZE` | producer `batch.size` (**bytes**) | `1000000` |
| `KAFKA_COMPRESSION` | producer `compression.type` (`none`/`gzip`/`lz4`/...) | `lz4` |
| `DATAGEN_RATE` | throttle to N msgs/sec | unset = max throughput |
| `DATAGEN_TOTAL` | produce N messages then exit | unset = until Ctrl-C |
| `DATAGEN_FLUSH_EVERY` | flush the producer every N records (`0` = only at exit) | `10000` |

`RUST_LOG` controls log level (e.g. `info`).

## Container

```sh
docker build -t datagen .
docker run --rm -e KAFKA_BOOTSTRAP_SERVERS=... datagen
```

`job.yaml` runs it as a Kubernetes Job in the bench EKS cluster — it produces
`DATAGEN_TOTAL` records once and completes (no restart, no duplicates) — pulling MSK
credentials from the shared `streamling-msk` secret.
