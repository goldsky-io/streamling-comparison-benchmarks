package com.goldsky.benchmark.flink;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableDescriptor;
import org.apache.flink.table.api.TableEnvironment;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Plans every scenario end-to-end (DDL parse, connector/format factory lookup,
 * option validation, SQL type-check, sink schema derivation) without a cluster
 * or a live Kafka/Schema Registry/PostgreSQL. Catches wrong table options or
 * SQL that the compiler alone cannot.
 */
class SqlPlanningTest {

    private static final long TEST_KEYSPACE_SIZE = 100_000L;

    @Test
    void everyScenarioPlans() {
        for (var scenario : SqlBenchmarkJob.SCENARIOS.entrySet()) {
            TableEnvironment tableEnv =
                    TableEnvironment.create(EnvironmentSettings.inStreamingMode());
            tableEnv.executeSql(SqlBenchmarkJob.sourceDdl());
            String plan = tableEnv
                    .sqlQuery(scenario.getValue())
                    .insertInto(TableDescriptor.forConnector("blackhole").build())
                    .explain();
            assertTrue(plan.contains("TableSourceScan"),
                    scenario.getKey() + " plan should scan the Kafka source:\n" + plan);
        }
    }

    @Test
    void dynamicTableScenarioPlans() {
        TableEnvironment tableEnv =
                TableEnvironment.create(EnvironmentSettings.inStreamingMode());
        tableEnv.executeSql(SqlBenchmarkJob.sourceDdl());
        tableEnv.executeSql(SqlBenchmarkJob.watchlistDdl(TEST_KEYSPACE_SIZE));
        String plan = tableEnv
                .sqlQuery(SqlBenchmarkJob.dynamicTableSql(TEST_KEYSPACE_SIZE))
                .insertInto(TableDescriptor.forConnector("blackhole").build())
                .explain();

        assertTrue(plan.contains("TableSourceScan"),
                "dynamic-table plan should scan the Kafka source:\n" + plan);
        assertTrue(plan.contains("LookupJoin"),
                "dynamic-table plan should perform a JDBC LookupJoin:\n" + plan);
        assertTrue(plan.contains("watchlist"),
                "dynamic-table plan should reference the watchlist lookup table:\n" + plan);
    }

    @Test
    void rejectsNonPositiveKeyspaceSize() {
        assertThrows(IllegalArgumentException.class, () -> SqlBenchmarkJob.dynamicTableSql(0));
        assertThrows(IllegalArgumentException.class, () -> SqlBenchmarkJob.watchlistDdl(-1));
    }
}
