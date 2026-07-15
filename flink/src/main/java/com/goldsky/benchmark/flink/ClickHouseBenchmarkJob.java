package com.goldsky.benchmark.flink;

import com.clickhouse.data.ClickHouseDataType;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.clickhouse.convertor.ClickHouseConvertor;
import org.apache.flink.connector.clickhouse.convertor.ColumnBinding;
import org.apache.flink.connector.clickhouse.convertor.DataMapper;
import org.apache.flink.connector.clickhouse.sink.ClickHouseAsyncSink;
import org.apache.flink.connector.clickhouse.sink.ClickHouseClientConfig;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.FileSourceSplit;
import org.apache.flink.core.fs.Path;
import org.apache.flink.formats.parquet.ParquetColumnarRowInputFormat;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Scenario 3 — clickhouse: Ethereum raw-logs Parquet from R2 (S3 API) into a
 * ClickHouse ReplacingMergeTree keyed by id.
 *
 * <p>The FileSource monitors the day-partition paths continuously (the source
 * is treated as unbounded, like the Kafka scenarios), so the job runs until
 * deleted; the measurement is sink throughput until the row count plateaus at
 * the dataset's ground truth. The sink is at-least-once; duplicates collapse
 * in ClickHouse at merge time via ReplacingMergeTree ORDER BY id.
 */
public final class ClickHouseBenchmarkJob {

    // Parquet schema of ethereum/raw/logs/v2.0.0; every BINARY column carries
    // the STRING logical annotation. Order is load-bearing: rowType(), the
    // mapper's positional getters, and tableDdl() all follow it.
    static final String[] COLUMNS = {
            "address", "log_index", "transaction_hash", "transaction_index",
            "topics", "data", "block_number", "block_hash", "block_timestamp", "id"};

    private static final int PARQUET_READ_BATCH_SIZE = 2048;
    // ~250 B/row makes 50k rows ≈ 12 MB per insert, inside ClickHouse's
    // recommended 10k–100k rows per insert.
    private static final int SINK_MAX_BATCH_SIZE = 50_000;
    private static final long SINK_MAX_BATCH_SIZE_BYTES = 64L * 1024 * 1024;
    private static final int SINK_MAX_IN_FLIGHT_REQUESTS = 4;
    private static final int SINK_MAX_BUFFERED_REQUESTS = 200_000;
    private static final long SINK_MAX_TIME_IN_BUFFER_MS = 5_000;
    // A row larger than this cap is a permanent poison pill (the async sink
    // throws and every restart replays it). The log `data` column is unbounded
    // hex text that can exceed 1 MB in extreme blocks, so leave generous room.
    private static final long SINK_MAX_RECORD_SIZE_BYTES = 8L * 1024 * 1024;
    private static final Duration SOURCE_MONITOR_INTERVAL = Duration.ofSeconds(30);

    static RowType rowType() {
        LogicalType string = new VarCharType(VarCharType.MAX_LENGTH);
        LogicalType int64 = new BigIntType();
        return RowType.of(
                new LogicalType[] {
                        string, int64, string, int64, string,
                        string, int64, string, int64, string},
                COLUMNS);
    }

    static String tableDdl(String database, String table) {
        // Columns are non-Nullable: the data has no nulls, and a Nullable id
        // could not be the ORDER BY key anyway.
        return "CREATE TABLE IF NOT EXISTS " + database + "." + table + " (\n"
                + "  address String,\n"
                + "  log_index Int64,\n"
                + "  transaction_hash String,\n"
                + "  transaction_index Int64,\n"
                + "  topics String,\n"
                + "  data String,\n"
                + "  block_number Int64,\n"
                + "  block_hash String,\n"
                + "  block_timestamp Int64,\n"
                + "  id String\n"
                + ") ENGINE = ReplacingMergeTree ORDER BY id";
    }

    /** One path per Hive day partition, both dates inclusive. */
    static Path[] dayPaths(String basePath, String dateStart, String dateEnd) {
        List<Path> paths = new ArrayList<>();
        for (LocalDate day = LocalDate.parse(dateStart);
                !day.isAfter(LocalDate.parse(dateEnd));
                day = day.plusDays(1)) {
            paths.add(new Path(basePath + "/dt=" + day));
        }
        return paths.toArray(new Path[0]);
    }

    /** RowData → ClickHouse RowBinary mapping for the 10-column logs schema. */
    static final class EthereumLogMapper extends DataMapper<RowData> {
        @Override
        public void toMap(RowData row, Map<String, Object> map) {
            map.put("address", string(row, 0));
            map.put("log_index", int64(row, 1));
            map.put("transaction_hash", string(row, 2));
            map.put("transaction_index", int64(row, 3));
            map.put("topics", string(row, 4));
            map.put("data", string(row, 5));
            map.put("block_number", int64(row, 6));
            map.put("block_hash", string(row, 7));
            map.put("block_timestamp", int64(row, 8));
            map.put("id", string(row, 9));
        }

        @Override
        public List<ColumnBinding> bindings() {
            return List.of(
                    ColumnBinding.scalar("address", "address", ClickHouseDataType.String),
                    ColumnBinding.scalar("log_index", "log_index", ClickHouseDataType.Int64),
                    ColumnBinding.scalar("transaction_hash", "transaction_hash", ClickHouseDataType.String),
                    ColumnBinding.scalar("transaction_index", "transaction_index", ClickHouseDataType.Int64),
                    ColumnBinding.scalar("topics", "topics", ClickHouseDataType.String),
                    ColumnBinding.scalar("data", "data", ClickHouseDataType.String),
                    ColumnBinding.scalar("block_number", "block_number", ClickHouseDataType.Int64),
                    ColumnBinding.scalar("block_hash", "block_hash", ClickHouseDataType.String),
                    ColumnBinding.scalar("block_timestamp", "block_timestamp", ClickHouseDataType.Int64),
                    ColumnBinding.scalar("id", "id", ClickHouseDataType.String));
        }

        // The parquet fields are declared optional but hold no nulls in
        // practice; the non-Nullable target columns get a cheap default just
        // in case.
        private static String string(RowData row, int position) {
            return row.isNullAt(position) ? "" : row.getString(position).toString();
        }

        private static long int64(RowData row, int position) {
            return row.isNullAt(position) ? 0L : row.getLong(position);
        }
    }

    public static void main(String[] args) throws Exception {
        String basePath = env("S3_BASE_PATH", "s3a://indexed-xyz-wnam/ethereum/raw/logs/v2.0.0");
        String dateStart = env("DATE_START", "2025-06-01");
        String dateEnd = env("DATE_END", "2025-06-30");
        String clickhouseUrl = env("CLICKHOUSE_URL", "http://localhost:8123");
        String clickhouseUser = env("CLICKHOUSE_USER", "default");
        String clickhousePassword = env("CLICKHOUSE_PASSWORD", "");
        String clickhouseDatabase = env("CLICKHOUSE_DATABASE", "benchmark");
        String clickhouseTable = env("CLICKHOUSE_TABLE", "ethereum_logs_flink");

        // The official connector does not create tables; bootstrap the schema
        // over the plain HTTP interface (no extra dependency).
        executeDdl(clickhouseUrl, clickhouseUser, clickhousePassword,
                "CREATE DATABASE IF NOT EXISTS " + clickhouseDatabase);
        executeDdl(clickhouseUrl, clickhouseUser, clickhousePassword,
                tableDdl(clickhouseDatabase, clickhouseTable));

        RowType rowType = rowType();
        ParquetColumnarRowInputFormat<FileSourceSplit> parquetFormat =
                new ParquetColumnarRowInputFormat<>(
                        new org.apache.hadoop.conf.Configuration(),
                        rowType,
                        InternalTypeInfo.of(rowType),
                        PARQUET_READ_BATCH_SIZE,
                        /* isUtcTimestamp */ true,
                        /* isCaseSensitive */ true);

        FileSource<RowData> source = FileSource
                .forBulkFileFormat(parquetFormat, dayPaths(basePath, dateStart, dateEnd))
                .monitorContinuously(SOURCE_MONITOR_INTERVAL)
                .build();

        // Typed (POJO) mode forces RowBinaryWithNamesAndTypes. The convertor
        // serializes each element inside write(), before the vectorized reader
        // reuses the RowData instance, so no defensive copy is needed.
        ClickHouseAsyncSink<RowData> sink = ClickHouseAsyncSink.<RowData>builder()
                .setElementConverter(new ClickHouseConvertor<>(RowData.class, new EthereumLogMapper()))
                .setClickHouseClientConfig(new ClickHouseClientConfig(
                        clickhouseUrl, clickhouseUser, clickhousePassword,
                        clickhouseDatabase, clickhouseTable))
                .setMaxBatchSize(SINK_MAX_BATCH_SIZE)
                .setMaxBatchSizeInBytes(SINK_MAX_BATCH_SIZE_BYTES)
                .setMaxInFlightRequests(SINK_MAX_IN_FLIGHT_REQUESTS)
                .setMaxBufferedRequests(SINK_MAX_BUFFERED_REQUESTS)
                .setMaxTimeInBufferMS(SINK_MAX_TIME_IN_BUFFER_MS)
                .setMaxRecordSizeInBytes(SINK_MAX_RECORD_SIZE_BYTES)
                .build();

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "r2-parquet-logs")
                .sinkTo(sink)
                .name("clickhouse");
        env.execute("clickhouse-benchmark");
    }

    private static void executeDdl(String url, String user, String password, String ddl)
            throws Exception {
        HttpResponse<String> response = HttpClient.newHttpClient().send(
                HttpRequest.newBuilder(URI.create(url + "/"))
                        .header("X-ClickHouse-User", user)
                        .header("X-ClickHouse-Key", password)
                        .POST(HttpRequest.BodyPublishers.ofString(ddl))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200) {
            throw new IllegalStateException(
                    "ClickHouse DDL failed (" + response.statusCode() + "): " + response.body());
        }
    }

    private static String env(String name, String defaultValue) {
        String value = System.getenv(name);
        return value == null || value.isEmpty() ? defaultValue : value;
    }

    private ClickHouseBenchmarkJob() {}
}
