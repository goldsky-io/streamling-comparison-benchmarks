use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, Context, Result};
use apache_avro::types::Value;
use apache_avro::Decimal;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::producer::{BaseRecord, DeliveryResult, Producer, ProducerContext, ThreadedProducer};
use rdkafka::util::Timeout;
use rdkafka::{ClientConfig, ClientContext, Message};
use schema_registry_converter::async_impl::avro::AvroEncoder;
use schema_registry_converter::async_impl::schema_registry::{post_schema, SrSettings};
use schema_registry_converter::schema_registry_common::{
    SchemaType, SubjectNameStrategy, SuppliedSchema,
};
use tracing::{error, info, warn};

const SCHEMA_STR: &str = include_str!("user_record.avsc");

const COUNTRIES: &[&str] = &["US", "CA", "GB", "DE", "FR", "JP", "BR", "IN"];
const DEVICES: &[&str] = &["ios", "android", "web", "desktop"];
const COMMENTS: &[&str] = &["ok", "vip", "trial", "churn-risk", "new"];

const STRING_SIZE: usize = 256;
const FLUSH_TIMEOUT: Duration = Duration::from_secs(30);
const QUEUE_FULL_POLL: Duration = Duration::from_millis(100);

struct Config {
    brokers: String,
    security_protocol: String,
    sasl_mechanism: Option<String>,
    sasl_username: Option<String>,
    sasl_password: Option<String>,
    sr_url: String,
    sr_username: Option<String>,
    sr_password: Option<String>,
    topic: String,
    topic_partitions: i32,
    topic_replication_factor: i32,
    linger_ms: String,
    batch_size: String,
    compression: String,
    rate: Option<f64>,
    total: Option<u64>,
    flush_every: u64,
}

impl Config {
    fn from_env() -> Result<Self> {
        let opt = |k: &str| std::env::var(k).ok();
        let or = |k: &str, default: &str| opt(k).unwrap_or_else(|| default.to_string());
        let parse = |k: &str, default: &str| -> Result<i32> {
            let raw = or(k, default);
            raw.parse().with_context(|| format!("invalid {k}={raw}"))
        };
        let rate = match opt("DATAGEN_RATE") {
            Some(v) => Some(v.parse().with_context(|| format!("invalid DATAGEN_RATE={v}"))?),
            None => None,
        };
        let total = match opt("DATAGEN_TOTAL") {
            Some(v) => Some(v.parse().with_context(|| format!("invalid DATAGEN_TOTAL={v}"))?),
            None => None,
        };
        let flush_every_raw = or("DATAGEN_FLUSH_EVERY", "10000");
        let flush_every = flush_every_raw
            .parse()
            .with_context(|| format!("invalid DATAGEN_FLUSH_EVERY={flush_every_raw}"))?;
        Ok(Config {
            brokers: or("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            security_protocol: or("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT"),
            sasl_mechanism: opt("KAFKA_SASL_MECHANISM"),
            sasl_username: opt("KAFKA_SASL_USERNAME"),
            sasl_password: opt("KAFKA_SASL_PASSWORD"),
            sr_url: or("SCHEMA_REGISTRY_URL", "http://localhost:8081"),
            sr_username: opt("SCHEMA_REGISTRY_USERNAME"),
            sr_password: opt("SCHEMA_REGISTRY_PASSWORD"),
            topic: or("KAFKA_TOPIC", "test.user"),
            topic_partitions: parse("KAFKA_TOPIC_PARTITIONS", "1")?,
            topic_replication_factor: parse("KAFKA_TOPIC_REPLICATION_FACTOR", "1")?,
            linger_ms: or("KAFKA_LINGER_MS", "100"),
            batch_size: or("KAFKA_BATCH_SIZE", "1000000"),
            compression: or("KAFKA_COMPRESSION", "lz4"),
            rate,
            total,
            flush_every,
        })
    }

    fn subject(&self) -> String {
        format!("{}-value", self.topic)
    }
}

/// Shared bootstrap/security/SASL settings for both the producer and the admin client.
fn base_client_config(c: &Config) -> Result<ClientConfig> {
    let mut cfg = ClientConfig::new();
    cfg.set("bootstrap.servers", &c.brokers)
        .set("security.protocol", &c.security_protocol);
    if c.security_protocol.to_lowercase().contains("sasl") {
        cfg.set(
            "sasl.mechanism",
            c.sasl_mechanism
                .as_deref()
                .context("KAFKA_SASL_MECHANISM required when security protocol is SASL")?,
        )
        .set(
            "sasl.username",
            c.sasl_username
                .as_deref()
                .context("KAFKA_SASL_USERNAME required when security protocol is SASL")?,
        )
        .set(
            "sasl.password",
            c.sasl_password
                .as_deref()
                .context("KAFKA_SASL_PASSWORD required when security protocol is SASL")?,
        );
    }
    Ok(cfg)
}

struct DatagenContext {
    delivery_failures: Arc<AtomicU64>,
}

impl ClientContext for DatagenContext {}

impl ProducerContext for DatagenContext {
    type DeliveryOpaque = ();

    fn delivery(&self, result: &DeliveryResult<'_>, _: ()) {
        if let Err((err, msg)) = result {
            self.delivery_failures.fetch_add(1, Ordering::Relaxed);
            error!(topic = msg.topic(), "message delivery failed: {err}");
        }
    }
}

type DatagenProducer = ThreadedProducer<DatagenContext>;

fn build_producer(c: &Config, delivery_failures: Arc<AtomicU64>) -> Result<DatagenProducer> {
    let mut cfg = base_client_config(c)?;
    cfg.set("acks", "all")
        .set("message.timeout.ms", "600000")
        .set("linger.ms", &c.linger_ms)
        .set("batch.size", &c.batch_size)
        .set("compression.type", &c.compression);
    cfg.create_with_context(DatagenContext { delivery_failures })
        .context("failed to create Kafka producer")
}

fn build_sr_settings(c: &Config) -> Result<SrSettings> {
    let mut builder = SrSettings::new_builder(c.sr_url.clone());
    if let (Some(user), Some(pass)) = (&c.sr_username, &c.sr_password) {
        builder.set_basic_authorization(user, Some(pass.as_str()));
    }
    builder
        .build()
        .map_err(|e| anyhow!("failed to build schema registry settings: {e}"))
}

async fn ensure_topic(c: &Config) -> Result<()> {
    let admin: AdminClient<DefaultClientContext> = base_client_config(c)?
        .create()
        .context("failed to create Kafka admin client")?;
    let new_topic = NewTopic::new(
        &c.topic,
        c.topic_partitions,
        TopicReplication::Fixed(c.topic_replication_factor),
    );
    let results = admin
        .create_topics([&new_topic], &AdminOptions::new())
        .await
        .context("create_topics call failed")?;
    for result in results {
        match result {
            Ok(topic) => info!(
                topic,
                partitions = c.topic_partitions,
                replication_factor = c.topic_replication_factor,
                "created topic"
            ),
            Err((topic, RDKafkaErrorCode::TopicAlreadyExists)) => {
                info!(topic, "topic already exists")
            }
            Err((topic, code)) => return Err(anyhow!("failed to create topic {topic}: {code}")),
        }
    }
    Ok(())
}

async fn register_schema(sr: &SrSettings, subject: String) -> Result<u32> {
    let supplied = SuppliedSchema {
        name: None,
        schema_type: SchemaType::Avro,
        schema: SCHEMA_STR.to_string(),
        references: vec![],
    };
    let registered = post_schema(sr, subject.clone(), supplied)
        .await
        .map_err(|e| anyhow!("failed to register schema for {subject}: {e}"))?;
    info!(subject, id = registered.id, "registered schema");
    Ok(registered.id)
}

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before epoch")
        .as_millis() as i64
}

fn random_string(len: usize) -> String {
    (0..len).map(|_| fastrand::alphanumeric()).collect()
}

/// Builds a UserRecord `Value` matching `user_record.avsc` exactly and returns it with the
/// message key (the record id). Every schema field must be present, and each `categories`
/// element is a union where index 0 is null and index 1 is long.
fn build_user_record() -> (String, Value) {
    let id = fastrand::i64(1..1_000_000_000);
    let username = format!("user{id}");
    let email = format!("{username}@example.com");
    let country = COUNTRIES[fastrand::usize(..COUNTRIES.len())];
    let device = DEVICES[fastrand::usize(..DEVICES.len())];

    // Decimal is unscaled-integer-times-10^-scale; the scale lives in the schema, so we only
    // encode the big-endian two's-complement bytes of the unscaled value here.
    let unscaled_price = fastrand::i64(1..1_000_000_000_000);
    let price = Value::Decimal(Decimal::from(unscaled_price.to_be_bytes()));

    let category_count = fastrand::usize(..5);
    let categories = (0..category_count)
        .map(|_| {
            if fastrand::u8(0..4) == 0 {
                Value::Union(0, Box::new(Value::Null))
            } else {
                Value::Union(1, Box::new(Value::Long(fastrand::i64(0..1000))))
            }
        })
        .collect();

    let comment = COMMENTS[fastrand::usize(..COMMENTS.len())].to_string();

    let record = Value::Record(vec![
        ("id".into(), Value::Long(id)),
        ("username".into(), Value::String(username)),
        ("email".into(), Value::String(email)),
        ("country".into(), Value::String(country.to_string())),
        ("device".into(), Value::String(device.to_string())),
        ("price".into(), price),
        ("timestamp".into(), Value::TimestampMillis(now_millis())),
        ("categories".into(), Value::Array(categories)),
        (
            "metadata".into(),
            Value::Record(vec![("comment".into(), Value::String(comment))]),
        ),
        ("address".into(), Value::String(random_string(STRING_SIZE))),
        ("bio".into(), Value::String(random_string(STRING_SIZE))),
        ("session_token".into(), Value::String(random_string(STRING_SIZE))),
        ("user_agent".into(), Value::String(random_string(STRING_SIZE))),
        ("login_count".into(), Value::Int(fastrand::i32(1_000_000..100_000_000))),
        ("total_bytes".into(), Value::Long(fastrand::i64(1_000_000_000..1_000_000_000_000))),
        ("total_events".into(), Value::Long(fastrand::i64(1_000_000_000..1_000_000_000_000))),
    ]);
    (id.to_string(), record)
}

/// Sends one record, applying librdkafka back-pressure: on a full queue, poll to let the
/// background thread drain, then retry the same record.
fn send_with_backpressure(
    producer: &DatagenProducer,
    topic: &str,
    key: &str,
    payload: &[u8],
) -> Result<()> {
    let mut record = BaseRecord::to(topic).key(key).payload(payload);
    loop {
        match producer.send(record) {
            Ok(()) => return Ok(()),
            Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), returned)) => {
                record = returned;
                producer.poll(QUEUE_FULL_POLL);
            }
            Err((err, _)) => return Err(anyhow!("failed to send message: {err}")),
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let config = Config::from_env()?;
    let sr = build_sr_settings(&config)?;

    ensure_topic(&config).await?;
    register_schema(&sr, config.subject()).await?;

    let encoder = AvroEncoder::new(sr);
    let strategy = SubjectNameStrategy::TopicNameStrategy(config.topic.clone(), false);

    let delivery_failures = Arc::new(AtomicU64::new(0));
    let producer = build_producer(&config, delivery_failures.clone())?;

    let running = Arc::new(AtomicBool::new(true));
    tokio::spawn({
        let running = running.clone();
        async move {
            if tokio::signal::ctrl_c().await.is_ok() {
                info!("received Ctrl-C, draining");
                running.store(false, Ordering::SeqCst);
            }
        }
    });

    info!(
        topic = config.topic,
        rate = config.rate,
        total = config.total,
        flush_every = config.flush_every,
        "producing"
    );

    let start = Instant::now();
    let mut sent: u64 = 0;
    while running.load(Ordering::SeqCst) && config.total.is_none_or(|total| sent < total) {
        let (key, record) = build_user_record();
        let payload = encoder
            .encode_value(record, &strategy)
            .await
            .map_err(|e| anyhow!("failed to Avro-encode record: {e}"))?;
        send_with_backpressure(&producer, &config.topic, &key, &payload)?;
        sent += 1;

        if config.flush_every > 0 && sent % config.flush_every == 0 {
            if let Err(e) = producer.flush(Timeout::After(FLUSH_TIMEOUT)) {
                warn!(sent, "periodic flush failed: {e}");
            }
        }

        if let Some(rate) = config.rate {
            let target_elapsed = Duration::from_secs_f64(sent as f64 / rate);
            if let Some(sleep) = target_elapsed.checked_sub(start.elapsed()) {
                tokio::time::sleep(sleep).await;
            }
        }
    }

    info!("flushing");
    producer
        .flush(Timeout::After(FLUSH_TIMEOUT))
        .map_err(|e| anyhow!("failed to flush producer: {e}"))?;
    let failures = delivery_failures.load(Ordering::Relaxed);
    if failures > 0 {
        warn!(sent, delivery_failures = failures, "done with delivery failures");
    } else {
        info!(sent, delivery_failures = failures, "done");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use apache_avro::{to_avro_datum, Schema};

    #[test]
    fn user_record_matches_schema() {
        let schema = Schema::parse_str(SCHEMA_STR).expect("schema parses");
        for _ in 0..1000 {
            let (_key, value) = build_user_record();
            to_avro_datum(&schema, value).expect("record encodes against schema");
        }
    }
}
