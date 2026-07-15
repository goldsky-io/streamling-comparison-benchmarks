package com.goldsky.benchmark.flink;

import org.apache.flink.api.common.serialization.BulkWriter;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.file.src.FileSourceSplit;
import org.apache.flink.connector.file.src.reader.BulkFormat;
import org.apache.flink.core.fs.FSDataOutputStream;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.core.fs.Path;
import org.apache.flink.formats.parquet.ParquetColumnarRowInputFormat;
import org.apache.flink.formats.parquet.row.ParquetRowDataBuilder;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Validates the clickhouse scenario's pieces that don't need a cluster or a
 * live ClickHouse: the mapper/bindings/DDL column agreement, the day-partition
 * path expansion, and parquet format construction (which catches missing
 * hadoop classes on the classpath).
 */
class ClickHouseJobTest {

    @Test
    void mapperBindingsAndDdlAgreeOnColumns() {
        var mapper = new ClickHouseBenchmarkJob.EthereumLogMapper();

        List<String> bindingColumns =
                mapper.bindings().stream().map(binding -> binding.columnName).toList();
        assertEquals(List.of(ClickHouseBenchmarkJob.COLUMNS), bindingColumns);

        String ddl = ClickHouseBenchmarkJob.tableDdl("benchmark", "ethereum_logs_flink");
        for (String column : ClickHouseBenchmarkJob.COLUMNS) {
            assertTrue(ddl.contains(column), "DDL should declare column " + column);
        }
        assertTrue(ddl.contains("ReplacingMergeTree ORDER BY id"));

        Map<String, Object> map = new HashMap<>();
        GenericRowData row = GenericRowData.of(
                StringData.fromString("0xabc"), 1L, StringData.fromString("0xtx"), 2L,
                StringData.fromString("[]"), StringData.fromString("0x"), 3L,
                StringData.fromString("0xblk"), 4L, StringData.fromString("log_0x1"));
        mapper.toMap(row, map);
        assertEquals("log_0x1", map.get("id"));
        assertEquals(3L, map.get("block_number"));
        assertEquals("0xabc", map.get("address"));
    }

    @Test
    void dayPathsExpandInclusiveHivePartitions() {
        var paths = ClickHouseBenchmarkJob.dayPaths("s3a://bucket/base", "2025-06-01", "2025-06-30");
        assertEquals(30, paths.length);
        assertTrue(paths[0].toString().endsWith("base/dt=2025-06-01"));
        assertTrue(paths[29].toString().endsWith("base/dt=2025-06-30"));
    }

    // Write→read round trip through the real parquet code path. Constructing
    // the format alone is not enough: the reader's class hierarchy pulls in
    // hadoop-mapreduce classes only when a file is actually opened, so this is
    // the test that catches missing hadoop jars in the bundle.
    @Test
    void parquetRoundTripReadsRows(@TempDir java.nio.file.Path tempDir) throws Exception {
        var rowType = ClickHouseBenchmarkJob.rowType();
        Path file = new Path(tempDir.resolve("logs.parquet").toUri());

        var writerFactory = ParquetRowDataBuilder.createWriterFactory(
                rowType, new org.apache.hadoop.conf.Configuration(), true);
        try (FSDataOutputStream out = file.getFileSystem()
                .create(file, FileSystem.WriteMode.NO_OVERWRITE)) {
            BulkWriter<RowData> writer = writerFactory.create(out);
            for (long i = 0; i < 3; i++) {
                writer.addElement(GenericRowData.of(
                        StringData.fromString("0xaddr" + i), i,
                        StringData.fromString("0xtx" + i), i,
                        StringData.fromString("[]"), StringData.fromString("0x"), 100L + i,
                        StringData.fromString("0xblk"), 1_700_000_000L,
                        StringData.fromString("log_0x" + i)));
            }
            writer.finish();
        }

        var format = new ParquetColumnarRowInputFormat<FileSourceSplit>(
                new org.apache.hadoop.conf.Configuration(),
                rowType, InternalTypeInfo.of(rowType), 2048, true, true);
        long fileLength = file.getFileSystem().getFileStatus(file).getLen();
        var split = new FileSourceSplit("test", file, 0, fileLength, 0, fileLength);

        long rows = 0;
        String lastId = null;
        try (BulkFormat.Reader<RowData> reader = format.createReader(new Configuration(), split)) {
            BulkFormat.RecordIterator<RowData> batch;
            while ((batch = reader.readBatch()) != null) {
                for (var record = batch.next(); record != null; record = batch.next()) {
                    rows++;
                    lastId = record.getRecord().getString(9).toString();
                }
                batch.releaseBatch();
            }
        }
        assertEquals(3, rows);
        assertEquals("log_0x2", lastId);
    }
}
