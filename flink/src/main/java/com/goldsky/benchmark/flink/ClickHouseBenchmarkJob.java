package com.goldsky.benchmark.flink;

import com.clickhouse.data.ClickHouseColumn;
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
import org.apache.flink.table.types.logical.DoubleType;
import org.apache.flink.table.types.logical.FloatType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.table.types.logical.VarBinaryType;
import org.apache.flink.table.types.logical.VarCharType;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;

/**
 * Scenario 3 — clickhouse: FTW field-boundary Parquet (fiboa) from the public
 * source.coop bucket into a ClickHouse ReplacingMergeTree keyed by row_id.
 *
 * <p>The parquet ids restart at 1 in every file, so the dedup key is
 * {@code id + '_' + md5(raw WKB geometry)} — content-deterministic, so
 * at-least-once replays collapse at merge time. The WKB itself is stored
 * hex-encoded: the connector's RowBinary serializer stringifies byte[] via
 * String.valueOf, so raw bytes cannot be written, and the other engines hex
 * for parity. The nested bbox group is read as a nested RowType (vectorized
 * NestedColumnReader) and flattened to four bbox_* columns, like the other
 * engines.
 *
 * <p>The FileSource monitors the prefix continuously (the source is treated
 * as unbounded, like the Kafka scenarios), so the job runs until deleted; the
 * measurement is sink throughput until the row count plateaus at the
 * dataset's ground truth.
 */
public final class ClickHouseBenchmarkJob {

    // Parquet fields to read, in fiboa's colon-separated naming. Order is
    // load-bearing: rowType() and the mapper's positional getters follow it.
    static final String[] PARQUET_FIELDS = {
            "metrics:area", "metrics:perimeter", "id",
            "determination:datetime", "determination:method", "geometry", "bbox"};

    // ClickHouse columns: PARQUET_FIELDS renamed to plain identifiers, the
    // bbox group flattened, plus the derived row_id last. tableDdl() and
    // bindings() follow this order.
    static final String[] CLICKHOUSE_COLUMNS = {
            "area", "perimeter", "id",
            "determination_datetime", "determination_method", "geometry",
            "bbox_xmin", "bbox_ymin", "bbox_xmax", "bbox_ymax", "row_id"};

    private static final int PARQUET_READ_BATCH_SIZE = 2048;
    // Sink batching defaults, each overridable via the same-named env var
    // (no image rebuild to tune). Parity with the other engines'
    // 1M-records / 1s config (streamling batch_size + batch_flush_interval,
    // bento batching count + period): those caps are per engine, and this
    // job runs 4 sink subtasks (deployment parallelism 4), so each subtask
    // gets a quarter of the record ceiling and the same 1s flush. In
    // practice the timer dominates in every engine — a subtask would need
    // >250k rows/s to fill a batch first.
    private static final int SINK_MAX_BATCH_SIZE = 250_000;
    private static final long SINK_MAX_TIME_IN_BUFFER_MS = 1_000;
    // Memory guards, not batching knobs (the other engines have no
    // equivalent). Worst case per TM at ~4.3 KB serialized/row:
    // 4 subtasks × (300k buffered × 4.3 KB + 2 in-flight × 512 MB) ≈ 9 GB,
    // inside the ~11 Gi heap the deployment frees up by zeroing managed
    // memory (flink-deployment-clickhouse.yaml). The buffered cap must stay
    // strictly above the batch size (AsyncSink builder check).
    private static final long SINK_MAX_BATCH_SIZE_BYTES = 512L * 1024 * 1024;
    private static final int SINK_MAX_IN_FLIGHT_REQUESTS = 2;
    private static final int SINK_MAX_BUFFERED_REQUESTS = 300_000;
    // A row larger than this cap is a permanent poison pill (the async sink
    // throws and every restart replays it). Hex doubles the WKB, so an 8 MB
    // cap admits polygons up to 4 MB of raw WKB — far beyond the ~2 KB mean.
    private static final long SINK_MAX_RECORD_SIZE_BYTES = 8L * 1024 * 1024;
    private static final Duration SOURCE_MONITOR_INTERVAL = Duration.ofSeconds(30);

    static RowType rowType() {
        LogicalType string = new VarCharType(VarCharType.MAX_LENGTH);
        LogicalType doubleType = new DoubleType();
        RowType bbox = RowType.of(
                new LogicalType[] {doubleType, doubleType, doubleType, doubleType},
                new String[] {"xmin", "ymin", "xmax", "ymax"});
        return RowType.of(
                new LogicalType[] {
                        new FloatType(), new FloatType(), string,
                        new TimestampType(3), string,
                        new VarBinaryType(VarBinaryType.MAX_LENGTH), bbox},
                PARQUET_FIELDS);
    }

    static String tableDdl(String database, String table) {
        return "CREATE TABLE IF NOT EXISTS " + database + "." + table + " (\n"
                + "  area Nullable(Float32),\n"
                + "  perimeter Nullable(Float32),\n"
                + "  id String,\n"
                + "  determination_datetime Nullable(DateTime64(3)),\n"
                + "  determination_method Nullable(String),\n"
                + "  geometry String,\n"
                + "  bbox_xmin Nullable(Float64),\n"
                + "  bbox_ymin Nullable(Float64),\n"
                + "  bbox_xmax Nullable(Float64),\n"
                + "  bbox_ymax Nullable(Float64),\n"
                + "  row_id String\n"
                + ") ENGINE = ReplacingMergeTree ORDER BY row_id";
    }

    /**
     * RowData → ClickHouse RowBinary mapping, plus the derived columns: hex
     * geometry and the md5-based row_id (same derivation as the streamling
     * SQL transform and the bento Bloblang mapping).
     */
    static final class FtwFieldMapper extends DataMapper<RowData> {
        private transient MessageDigest md5;

        @Override
        public void toMap(RowData row, Map<String, Object> map) {
            map.put("area", row.isNullAt(0) ? null : row.getFloat(0));
            map.put("perimeter", row.isNullAt(1) ? null : row.getFloat(1));
            String id = row.getString(2).toString();
            map.put("id", id);
            // DateTime64 serialization interprets LocalDateTime in the
            // column's zone, which defaults to UTC — matching the parquet
            // annotation (adjusted-to-UTC millis).
            map.put("determination_datetime",
                    row.isNullAt(3) ? null : row.getTimestamp(3, 3).toLocalDateTime());
            map.put("determination_method",
                    row.isNullAt(4) ? null : row.getString(4).toString());
            byte[] wkb = row.getBinary(5);
            map.put("geometry", HexFormat.of().formatHex(wkb));
            // Both the bbox group and each of its fields are optional.
            RowData bbox = row.isNullAt(6) ? null : row.getRow(6, 4);
            map.put("bbox_xmin", bboxField(bbox, 0));
            map.put("bbox_ymin", bboxField(bbox, 1));
            map.put("bbox_xmax", bboxField(bbox, 2));
            map.put("bbox_ymax", bboxField(bbox, 3));
            map.put("row_id", id + "_" + HexFormat.of().formatHex(md5().digest(wkb)));
        }

        private static Double bboxField(RowData bbox, int position) {
            return bbox == null || bbox.isNullAt(position) ? null : bbox.getDouble(position);
        }

        @Override
        public List<ColumnBinding> bindings() {
            return List.of(
                    ColumnBinding.scalar("area", "area",
                            ClickHouseDataType.Float32, true, false),
                    ColumnBinding.scalar("perimeter", "perimeter",
                            ClickHouseDataType.Float32, true, false),
                    ColumnBinding.scalar("id", "id", ClickHouseDataType.String),
                    ColumnBinding.of("determination_datetime", "determination_datetime",
                            ClickHouseColumn.of("determination_datetime",
                                    "Nullable(DateTime64(3))")),
                    ColumnBinding.scalar("determination_method", "determination_method",
                            ClickHouseDataType.String, true, false),
                    ColumnBinding.scalar("geometry", "geometry", ClickHouseDataType.String),
                    ColumnBinding.scalar("bbox_xmin", "bbox_xmin",
                            ClickHouseDataType.Float64, true, false),
                    ColumnBinding.scalar("bbox_ymin", "bbox_ymin",
                            ClickHouseDataType.Float64, true, false),
                    ColumnBinding.scalar("bbox_xmax", "bbox_xmax",
                            ClickHouseDataType.Float64, true, false),
                    ColumnBinding.scalar("bbox_ymax", "bbox_ymax",
                            ClickHouseDataType.Float64, true, false),
                    ColumnBinding.scalar("row_id", "row_id", ClickHouseDataType.String));
        }

        // The mapper is serialized to task managers; the digest is per-use
        // (digest() resets it) on the sink writer's single thread.
        private MessageDigest md5() {
            if (md5 == null) {
                try {
                    md5 = MessageDigest.getInstance("MD5");
                } catch (NoSuchAlgorithmException e) {
                    throw new IllegalStateException(e);
                }
            }
            return md5;
        }
    }

    public static void main(String[] args) throws Exception {
        String s3Path = env("S3_PATH",
                "s3a://us-west-2.opendata.source.coop/tge-labs/ftw-global-data/predictions/vectors/alpha/results-fiboa/");
        String clickhouseUrl = env("CLICKHOUSE_URL", "http://localhost:8123");
        String clickhouseUser = env("CLICKHOUSE_USER", "default");
        String clickhousePassword = env("CLICKHOUSE_PASSWORD", "");
        String clickhouseDatabase = env("CLICKHOUSE_DATABASE", "benchmark");
        String clickhouseTable = env("CLICKHOUSE_TABLE", "ftw_fields_flink");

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
                .forBulkFileFormat(parquetFormat, new Path(s3Path))
                .monitorContinuously(SOURCE_MONITOR_INTERVAL)
                .build();

        // Typed (POJO) mode forces RowBinaryWithNamesAndTypes. The convertor
        // serializes each element inside write(), before the vectorized reader
        // reuses the RowData instance, so no defensive copy is needed.
        ClickHouseAsyncSink<RowData> sink = ClickHouseAsyncSink.<RowData>builder()
                .setElementConverter(new ClickHouseConvertor<>(RowData.class, new FtwFieldMapper()))
                .setClickHouseClientConfig(new ClickHouseClientConfig(
                        clickhouseUrl, clickhouseUser, clickhousePassword,
                        clickhouseDatabase, clickhouseTable))
                .setMaxBatchSize(envInt("SINK_MAX_BATCH_SIZE", SINK_MAX_BATCH_SIZE))
                .setMaxBatchSizeInBytes(
                        envLong("SINK_MAX_BATCH_SIZE_BYTES", SINK_MAX_BATCH_SIZE_BYTES))
                .setMaxInFlightRequests(
                        envInt("SINK_MAX_IN_FLIGHT_REQUESTS", SINK_MAX_IN_FLIGHT_REQUESTS))
                .setMaxBufferedRequests(
                        envInt("SINK_MAX_BUFFERED_REQUESTS", SINK_MAX_BUFFERED_REQUESTS))
                .setMaxTimeInBufferMS(
                        envLong("SINK_MAX_TIME_IN_BUFFER_MS", SINK_MAX_TIME_IN_BUFFER_MS))
                .setMaxRecordSizeInBytes(SINK_MAX_RECORD_SIZE_BYTES)
                .build();

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "ftw-parquet-fields")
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

    private static int envInt(String name, int defaultValue) {
        return Integer.parseInt(env(name, String.valueOf(defaultValue)));
    }

    private static long envLong(String name, long defaultValue) {
        return Long.parseLong(env(name, String.valueOf(defaultValue)));
    }

    private ClickHouseBenchmarkJob() {}
}
