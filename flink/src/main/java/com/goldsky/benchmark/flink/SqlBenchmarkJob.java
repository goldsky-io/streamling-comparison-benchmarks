package com.goldsky.benchmark.flink;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableDescriptor;
import org.apache.flink.table.api.TableEnvironment;

import java.util.Map;

/**
 * Kafka (Avro via Confluent Schema Registry) → SQL → blackhole benchmark job.
 *
 * <p>Runs one of two scenarios over the datagen UserRecord schema
 * (datagen/src/user_record.avsc). The blackhole sink discards results, so the
 * job measures source decode + SQL compute only.
 */
public final class SqlBenchmarkJob {

    // Scenario 1 — projection: select every payload column (so projection
    // pushdown cannot prune the decode) plus per-row compute; emits every row
    // (selectivity 1.0). The fee multiplier is cast to DOUBLE so the math is
    // float, matching streamling's DataFusion coercion of decimal * 1.1.
    private static final String PROJECTION_SQL =
            "SELECT id, username, email, LOWER(country) AS country, device, "
                    + "price, price * CAST(1.1 AS DOUBLE) AS price_with_fee, `timestamp`, "
                    + "categories, metadata, address, bio, session_token, user_agent, "
                    + "login_count, total_bytes, total_events "
                    + "FROM kafka_source";

    // Scenario 2 — filter: thin projection with a predicate that passes ~10% of
    // rows (datagen ids are uniform random, so MOD(id, 10) = 0 matches ~1 in
    // 10), exercising predicate evaluation at a 10:1 source:sink work ratio.
    private static final String FILTER_SQL =
            "SELECT id, username, email, country, `timestamp` "
                    + "FROM kafka_source WHERE MOD(id, 10) = 0";

    static final Map<String, String> SCENARIOS =
            Map.of("projection", PROJECTION_SQL, "filter", FILTER_SQL);

    public static void main(String[] args) {
        String scenario = env("SCENARIO", "projection");
        String sql = SCENARIOS.get(scenario);
        if (sql == null) {
            throw new IllegalArgumentException(
                    "unknown SCENARIO '" + scenario + "'; available: " + SCENARIOS.keySet());
        }

        TableEnvironment tableEnv = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
        tableEnv.executeSql(sourceDdl());
        // Anonymous blackhole sink: the schema is derived from the query.
        tableEnv.sqlQuery(sql).executeInsert(TableDescriptor.forConnector("blackhole").build());
    }

    /** Kafka source table over the datagen topic; columns mirror user_record.avsc. */
    static String sourceDdl() {
        String topic = env("KAFKA_TOPIC", "test.user");
        String bootstrapServers = env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        String consumerGroup = env("KAFKA_CONSUMER_GROUP", "flink-bench-1");
        String schemaRegistryUrl = env("SCHEMA_REGISTRY_URL", "http://localhost:8081");

        return "CREATE TABLE kafka_source (\n"
                + "  id BIGINT,\n"
                + "  username STRING,\n"
                + "  email STRING,\n"
                + "  country STRING,\n"
                + "  device STRING,\n"
                + "  price DECIMAL(20, 4),\n"
                + "  `timestamp` TIMESTAMP(3),\n"
                + "  categories ARRAY<BIGINT>,\n"
                + "  metadata ROW<`comment` STRING>,\n"
                + "  address STRING,\n"
                + "  bio STRING,\n"
                + "  session_token STRING,\n"
                + "  user_agent STRING,\n"
                + "  login_count INT,\n"
                + "  total_bytes BIGINT,\n"
                + "  total_events BIGINT\n"
                + ") WITH (\n"
                + "  'connector' = 'kafka',\n"
                + "  'topic' = '" + topic + "',\n"
                + "  'properties.bootstrap.servers' = '" + bootstrapServers + "',\n"
                + "  'properties.group.id' = '" + consumerGroup + "',\n"
                + "  'scan.startup.mode' = 'earliest-offset',\n"
                + saslProperties()
                + "  'value.format' = 'avro-confluent',\n"
                + "  'value.avro-confluent.url' = '" + schemaRegistryUrl + "'\n"
                + ")";
    }

    /** SASL/SCRAM client properties, emitted only when the protocol is SASL_*. */
    private static String saslProperties() {
        String securityProtocol = env("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT");
        if (!securityProtocol.toUpperCase().contains("SASL")) {
            return "";
        }
        String mechanism = requireEnv("KAFKA_SASL_MECHANISM");
        String username = requireEnv("KAFKA_SASL_USERNAME");
        String password = requireEnv("KAFKA_SASL_PASSWORD");
        String jaas = "org.apache.kafka.common.security.scram.ScramLoginModule required"
                + " username=\"" + username + "\" password=\"" + password + "\";";
        return "  'properties.security.protocol' = '" + securityProtocol + "',\n"
                + "  'properties.sasl.mechanism' = '" + mechanism + "',\n"
                + "  'properties.sasl.jaas.config' = '" + jaas + "',\n";
    }

    private static String env(String name, String defaultValue) {
        String value = System.getenv(name);
        return value == null || value.isEmpty() ? defaultValue : value;
    }

    private static String requireEnv(String name) {
        String value = System.getenv(name);
        if (value == null || value.isEmpty()) {
            throw new IllegalArgumentException(
                    name + " is required when KAFKA_SECURITY_PROTOCOL is SASL");
        }
        return value;
    }

    private SqlBenchmarkJob() {}
}
