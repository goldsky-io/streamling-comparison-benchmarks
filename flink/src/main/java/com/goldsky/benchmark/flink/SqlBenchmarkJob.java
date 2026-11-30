package com.goldsky.benchmark.flink;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableDescriptor;
import org.apache.flink.table.api.TableEnvironment;

import java.util.Map;

/**
 * Kafka (Avro via Confluent Schema Registry) → SQL → blackhole benchmark job.
 *
 * <p>Runs one of three scenarios over the datagen UserRecord schema
 * (datagen/src/user_record.avsc): {@code projection}, {@code filter}, or
 * {@code dynamic-table} (PostgreSQL JDBC lookup join with partial caching).
 */
public final class SqlBenchmarkJob {

    static final String SCENARIO_PROJECTION = "projection";
    static final String SCENARIO_FILTER = "filter";
    static final String SCENARIO_DYNAMIC_TABLE = "dynamic-table";

    private static final long DEFAULT_KEYSPACE_SIZE = 100_000L;
    private static final double DEFAULT_LOOKUP_CACHE_HEADROOM = 1.1;
    private static final String DEFAULT_LOOKUP_CACHE_EXPIRE_AFTER_WRITE = "1h";
    private static final String DEFAULT_PG_HOST = "localhost";
    private static final String DEFAULT_PG_PORT = "5432";
    private static final String DEFAULT_PG_DATABASE = "benchmark";
    private static final String DEFAULT_PG_USER = "bench";
    private static final String DEFAULT_PG_SSLMODE = "require";
    private static final String WATCHLIST_TABLE_NAME = "streamling.bench_watchlist";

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
            Map.of(SCENARIO_PROJECTION, PROJECTION_SQL, SCENARIO_FILTER, FILTER_SQL);

    public static void main(String[] args) {
        String scenario = env("SCENARIO", SCENARIO_PROJECTION);
        TableEnvironment tableEnv = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
        tableEnv.executeSql(sourceDdl());

        String sql;
        if (SCENARIO_DYNAMIC_TABLE.equals(scenario)) {
            long keyspaceSize = positiveLongEnv("KEYSPACE_SIZE", DEFAULT_KEYSPACE_SIZE);
            tableEnv.executeSql(watchlistDdl(keyspaceSize));
            sql = dynamicTableSql(keyspaceSize);
        } else {
            sql = SCENARIOS.get(scenario);
            if (sql == null) {
                throw new IllegalArgumentException(
                        "unknown SCENARIO '"
                                + scenario
                                + "'; available: [projection, filter, dynamic-table]");
            }
        }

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
                + "  total_events BIGINT,\n"
                + "  proc_time AS PROCTIME()\n"
                + ") WITH (\n"
                + "  'connector' = 'kafka',\n"
                + "  'topic' = '" + escapeSqlLiteral(topic) + "',\n"
                + "  'properties.bootstrap.servers' = '" + escapeSqlLiteral(bootstrapServers) + "',\n"
                + "  'properties.group.id' = '" + escapeSqlLiteral(consumerGroup) + "',\n"
                + "  'scan.startup.mode' = 'earliest-offset',\n"
                + saslProperties()
                + "  'value.format' = 'avro-confluent',\n"
                + "  'value.avro-confluent.url' = '" + escapeSqlLiteral(schemaRegistryUrl) + "'\n"
                + ")";
    }

    /**
     * PostgreSQL JDBC lookup table for the {@code dynamic-table} scenario.
     *
     * <p>{@code lookup.partial-cache.max-rows} applies per subtask, so at parallelism P each
     * subtask maintains its own cache of up to this many keys.
     */
    static String watchlistDdl(long keyspaceSize) {
        validatePositive("keyspaceSize", keyspaceSize);
        long defaultCacheMaxRows =
                Math.max(1L, (long) Math.ceil(keyspaceSize * DEFAULT_LOOKUP_CACHE_HEADROOM));
        long cacheMaxRows = positiveLongEnv("LOOKUP_CACHE_MAX_ROWS", defaultCacheMaxRows);
        String expireAfterWrite =
                env("LOOKUP_CACHE_EXPIRE_AFTER_WRITE", DEFAULT_LOOKUP_CACHE_EXPIRE_AFTER_WRITE);

        String pgHost = env("PGHOST", DEFAULT_PG_HOST);
        String pgPort = env("PGPORT", DEFAULT_PG_PORT);
        String pgDatabase = env("PGDATABASE", DEFAULT_PG_DATABASE);
        String pgUser = env("PGUSER", DEFAULT_PG_USER);
        String pgPassword = env("PGPASSWORD", "");
        String pgSslMode = env("PGSSLMODE", DEFAULT_PG_SSLMODE);
        String jdbcUrl =
                "jdbc:postgresql://"
                        + pgHost
                        + ":"
                        + pgPort
                        + "/"
                        + pgDatabase
                        + "?sslmode="
                        + pgSslMode;

        return "CREATE TABLE watchlist (\n"
                + "  `value` STRING,\n"
                + "  PRIMARY KEY (`value`) NOT ENFORCED\n"
                + ") WITH (\n"
                + "  'connector' = 'jdbc',\n"
                + "  'url' = '" + escapeSqlLiteral(jdbcUrl) + "',\n"
                + "  'table-name' = '" + WATCHLIST_TABLE_NAME + "',\n"
                + "  'username' = '" + escapeSqlLiteral(pgUser) + "',\n"
                + "  'password' = '" + escapeSqlLiteral(pgPassword) + "',\n"
                + "  'lookup.cache' = 'PARTIAL',\n"
                + "  'lookup.partial-cache.max-rows' = '" + cacheMaxRows + "',\n"
                + "  'lookup.partial-cache.expire-after-write' = '"
                + escapeSqlLiteral(expireAfterWrite)
                + "',\n"
                + "  'lookup.partial-cache.cache-missing-key' = 'true'\n"
                + ")";
    }

    /** Lookup-join membership filter over {@code kafka_source} using {@code id % K}. */
    static String dynamicTableSql(long keyspaceSize) {
        validatePositive("keyspaceSize", keyspaceSize);
        return "SELECT k.id, k.username, k.email, k.country, k.`timestamp` "
                + "FROM kafka_source AS k "
                + "INNER JOIN watchlist FOR SYSTEM_TIME AS OF k.proc_time AS w "
                + "ON CAST(MOD(k.id, " + keyspaceSize + ") AS STRING) = w.`value`";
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
        return "  'properties.security.protocol' = '" + escapeSqlLiteral(securityProtocol) + "',\n"
                + "  'properties.sasl.mechanism' = '" + escapeSqlLiteral(mechanism) + "',\n"
                + "  'properties.sasl.jaas.config' = '" + escapeSqlLiteral(jaas) + "',\n";
    }

    private static String env(String name, String defaultValue) {
        String value = System.getenv(name);
        return value == null || value.isEmpty() ? defaultValue : value;
    }

    private static long positiveLongEnv(String name, long defaultValue) {
        String raw = System.getenv(name);
        if (raw == null || raw.isEmpty()) {
            return defaultValue;
        }
        long parsed;
        try {
            parsed = Long.parseLong(raw);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(name + " must be a positive integer, got: " + raw, e);
        }
        validatePositive(name, parsed);
        return parsed;
    }

    private static void validatePositive(String name, long value) {
        if (value <= 0) {
            throw new IllegalArgumentException(name + " must be > 0, got: " + value);
        }
    }

    private static String escapeSqlLiteral(String value) {
        return value.replace("'", "''");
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
