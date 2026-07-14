package com.goldsky.benchmark.flink;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableDescriptor;
import org.apache.flink.table.api.TableEnvironment;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Plans every scenario end-to-end (DDL parse, connector/format factory lookup,
 * option validation, SQL type-check, sink schema derivation) without a cluster
 * or a live Kafka/Schema Registry. Catches wrong table options or SQL that the
 * compiler alone cannot.
 */
class SqlPlanningTest {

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
}
