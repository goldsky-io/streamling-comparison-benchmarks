package com.goldsky.benchmark.flink;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.file.src.FileSourceSplit;
import org.apache.flink.connector.file.src.reader.BulkFormat;
import org.apache.flink.core.fs.Path;
import org.apache.flink.formats.parquet.ParquetColumnarRowInputFormat;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.nio.file.Files;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Validates the clickhouse scenario's pieces that don't need a cluster or a
 * live ClickHouse: the mapper/bindings/DDL column agreement (including the
 * derived row_id) and reading the committed fixture — 50 rows sliced from a
 * real bucket object, so the fiboa colon field names, FLOAT, INT64-millis
 * timestamp, raw BINARY, projected-away bbox group, and the hadoop classpath
 * are all exercised against the production schema.
 */
class ClickHouseJobTest {

    // md5("abc") — RFC 1321 test vector; keeps the mapper assert independent
    // of the code under test.
    private static final String MD5_ABC = "900150983cd24fb0d6963f7d28e17f72";

    @Test
    void mapperBindingsAndDdlAgreeOnColumns() {
        var mapper = new ClickHouseBenchmarkJob.FtwFieldMapper();

        List<String> bindingColumns =
                mapper.bindings().stream().map(binding -> binding.columnName).toList();
        assertEquals(List.of(ClickHouseBenchmarkJob.CLICKHOUSE_COLUMNS), bindingColumns);

        String ddl = ClickHouseBenchmarkJob.tableDdl("benchmark", "ftw_fields_flink");
        for (String column : ClickHouseBenchmarkJob.CLICKHOUSE_COLUMNS) {
            assertTrue(ddl.contains(column), "DDL should declare column " + column);
        }
        assertTrue(ddl.contains("ReplacingMergeTree ORDER BY row_id"));

        Map<String, Object> map = new HashMap<>();
        GenericRowData row = GenericRowData.of(
                1.5f, 2.5f, StringData.fromString("63134"),
                TimestampData.fromEpochMillis(1_704_067_200_000L),
                StringData.fromString("auto-imagery"),
                "abc".getBytes(),
                GenericRowData.of(1.0d, 2.0d, 3.0d, 4.0d));
        mapper.toMap(row, map);
        assertEquals("63134", map.get("id"));
        assertEquals(1.5f, map.get("area"));
        assertEquals("616263", map.get("geometry"));
        assertEquals(1.0d, map.get("bbox_xmin"));
        assertEquals(4.0d, map.get("bbox_ymax"));
        assertEquals("63134_" + MD5_ABC, map.get("row_id"));
        assertEquals("2024-01-01T00:00", map.get("determination_datetime").toString());

        Map<String, Object> nullMap = new HashMap<>();
        GenericRowData nullableRow = GenericRowData.of(
                null, null, StringData.fromString("1"), null, null, "abc".getBytes(), null);
        mapper.toMap(nullableRow, nullMap);
        assertNull(nullMap.get("area"));
        assertNull(nullMap.get("determination_datetime"));
        assertNull(nullMap.get("determination_method"));
        assertNull(nullMap.get("bbox_xmin"));
        assertNull(nullMap.get("bbox_ymax"));
    }

    // Reads a fixture sliced (with the schema preserved) from a real bucket
    // object. Constructing the format alone is not enough: the reader's class
    // hierarchy pulls in hadoop-mapreduce classes only when a file is actually
    // opened, so this also catches missing hadoop jars in the bundle.
    @Test
    void fixtureParquetReadsProductionSchema() throws Exception {
        java.nio.file.Path local = Files.createTempFile("ftw_sample", ".parquet");
        try (InputStream fixture =
                getClass().getClassLoader().getResourceAsStream("ftw_sample.parquet")) {
            Files.copy(fixture, local, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        }
        Path file = new Path(local.toUri());

        var rowType = ClickHouseBenchmarkJob.rowType();
        var format = new ParquetColumnarRowInputFormat<FileSourceSplit>(
                new org.apache.hadoop.conf.Configuration(),
                rowType, InternalTypeInfo.of(rowType), 2048, true, true);
        long fileLength = file.getFileSystem().getFileStatus(file).getLen();
        var split = new FileSourceSplit("test", file, 0, fileLength, 0, fileLength);

        var mapper = new ClickHouseBenchmarkJob.FtwFieldMapper();
        Map<String, Object> firstRow = null;
        long rows = 0;
        try (BulkFormat.Reader<RowData> reader = format.createReader(new Configuration(), split)) {
            BulkFormat.RecordIterator<RowData> batch;
            while ((batch = reader.readBatch()) != null) {
                for (var record = batch.next(); record != null; record = batch.next()) {
                    if (rows == 0) {
                        firstRow = new HashMap<>();
                        mapper.toMap(record.getRecord(), firstRow);
                    }
                    rows++;
                }
                batch.releaseBatch();
            }
        }

        assertEquals(50, rows);
        // Expected values computed on the fixture with pyarrow/hashlib.
        assertEquals("63134", firstRow.get("id"));
        assertEquals(69416.148f, (float) firstRow.get("area"), 0.001f);
        assertEquals("auto-imagery", firstRow.get("determination_method"));
        assertEquals("2024-01-01T00:00", firstRow.get("determination_datetime").toString());
        String geometryHex = (String) firstRow.get("geometry");
        assertEquals(2077 * 2, geometryHex.length());
        assertTrue(geometryHex.startsWith("0103000000010000"));
        // The nested bbox group, read via the vectorized NestedColumnReader
        // (FLINK-26548) and flattened by the mapper; values from pyarrow.
        assertEquals(156.00955446318105, (double) firstRow.get("bbox_xmin"), 1e-12);
        assertEquals(56.666035366664, (double) firstRow.get("bbox_ymin"), 1e-12);
        assertEquals(156.01197990553243, (double) firstRow.get("bbox_xmax"), 1e-12);
        assertEquals(56.6735811873128, (double) firstRow.get("bbox_ymax"), 1e-12);
        assertEquals("63134_042c7ba2e9d2ce19f76aa4ef57b91c3a", firstRow.get("row_id"));
    }
}
