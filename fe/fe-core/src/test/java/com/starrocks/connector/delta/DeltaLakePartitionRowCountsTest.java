// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package com.starrocks.connector.delta;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.DeltaLakeTable;
import com.starrocks.common.Config;
import com.starrocks.common.Pair;
import com.starrocks.connector.hive.IHiveMetastore;
import com.starrocks.connector.metastore.MetastoreTable;
import com.starrocks.connector.statistics.ConnectorMetadataSummary;
import com.starrocks.connector.statistics.ConnectorMetadataSummaryStore;
import com.starrocks.connector.statistics.IdentityPartitionCount;
import com.starrocks.connector.statistics.IdentityPartitionSummary;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsRequest;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.VarcharType;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.internal.SnapshotImpl;
import io.delta.kernel.types.StructType;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

// Per-partition row counts from the Delta transaction log, used by bounded-cost ANALYZE extrapolation.
public class DeltaLakePartitionRowCountsTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @TempDir
    public Path temp;

    private DeltaLakeTable table(Path tableDir, String schema, String partitionColumns, String... adds)
            throws Exception {
        return tableWithConfig(tableDir, schema, partitionColumns, "{}", adds);
    }

    private DeltaLakeTable tableWithConfig(Path tableDir, String schema, String partitionColumns,
                                           String configuration, String... adds) throws Exception {
        return tableWithProtocol(tableDir, "{\"minReaderVersion\":1,\"minWriterVersion\":2}", schema,
                partitionColumns, configuration, adds);
    }

    private DeltaLakeTable tableWithProtocol(Path tableDir, String protocol, String schema, String partitionColumns,
                                             String configuration, String... adds) throws Exception {
        Path log = Files.createDirectories(tableDir.resolve("_delta_log"));
        StringBuilder sb = new StringBuilder();
        sb.append("{\"protocol\":").append(protocol).append("}\n");
        sb.append("{\"metaData\":{\"id\":\"test\",\"format\":{\"provider\":\"parquet\",\"options\":{}},"
                + "\"schemaString\":").append(MAPPER.writeValueAsString(schema))
                .append(",\"partitionColumns\":").append(partitionColumns)
                .append(",\"configuration\":").append(configuration).append(",\"createdTime\":0}}\n");
        for (String add : adds) {
            sb.append("{\"add\":").append(add).append("}\n");
        }
        Files.writeString(log.resolve("00000000000000000000.json"), sb.toString());

        Cache<Pair<DeltaLakeFileStatus, StructType>, List<ColumnarBatch>> checkpointCache =
                CacheBuilder.newBuilder().build();
        Cache<DeltaLakeFileStatus, List<JsonNode>> jsonCache = CacheBuilder.newBuilder().build();
        DeltaLakeEngine engine = DeltaLakeEngine.create(new Configuration(),
                new DeltaLakeCatalogProperties(Map.of()), checkpointCache, jsonCache);
        SnapshotImpl snapshot = (SnapshotImpl) io.delta.kernel.Table.forPath(engine, tableDir.toString())
                .getLatestSnapshot(engine);
        return DeltaUtils.convertDeltaSnapshotToSRTable("delta0",
                new DeltaLakeSnapshot("db", "t", engine, snapshot,
                        new MetastoreTable("db", "t", tableDir.toString(), 0)));
    }

    private static String add(String path, String partitionValues, long size, String stats) {
        StringBuilder sb = new StringBuilder();
        sb.append("{\"path\":\"").append(path).append("\",\"partitionValues\":").append(partitionValues)
                .append(",\"size\":").append(size).append(",\"modificationTime\":0,\"dataChange\":true");
        if (stats != null) {
            sb.append(",\"stats\":").append(stats);
        }
        sb.append("}");
        return sb.toString();
    }

    @Test
    public void testPartitionRowCountsFromNumRecordsAndBytesFallback() throws Exception {
        String schema = "{\"type\":\"struct\",\"fields\":["
                + "{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}},"
                + "{\"name\":\"p\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]}";
        DeltaLakeTable table = table(temp.resolve("table"), schema, "[\"p\"]",
                add("p=a/a.parquet", "{\"p\":\"a\"}", 1000, "\"{\\\"numRecords\\\":100}\""),
                add("p=a/b.parquet", "{\"p\":\"a\"}", 1000, "\"{\\\"numRecords\\\":50}\""),
                add("p=b/c.parquet", "{\"p\":\"b\"}", 2000, null),
                add("p=c/d.parquet", "{\"p\":\"c\"}", 2000, "\"{\\\"numRecords\\\":0}\""));

        Map<String, Long> counts = DeltaLakeMetadata.partitionRowCounts(table);
        Assertions.assertEquals(150L, counts.get("p=a"));
        // A partition whose only add-file has no numRecords has an unknown total, not a bytes estimate.
        Assertions.assertFalse(counts.containsKey("p=b"));
        // An explicit numRecords of 0 is an exact zero-row partition.
        Assertions.assertEquals(0L, counts.get("p=c"));
    }

    @Test
    public void testBoundedScanStopsEarly() throws Exception {
        String schema = "{\"type\":\"struct\",\"fields\":["
                + "{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}]}";
        DeltaLakeTable table = table(temp.resolve("bounded"), schema, "[]",
                add("a.parquet", "{}", 1000, "\"{\\\"numRecords\\\":7}\""),
                add("b.parquet", "{}", 1000, "\"{\\\"numRecords\\\":3}\""));
        Assertions.assertTrue(DeltaLakeMetadata.partitionRowCounts(table, 1, 0, null).isEmpty());
        Assertions.assertTrue(DeltaLakeMetadata.partitionRowCounts(table, 0, System.currentTimeMillis() - 1, null)
                .isEmpty());
        Assertions.assertTrue(DeltaLakeMetadata.partitionRowCounts(table, 0, 0, () -> true).isEmpty());
    }

    @Test
    public void testColumnMappedPartitionEnumerationUsesLogicalNames() throws Exception {
        String schema = "{\"type\":\"struct\",\"fields\":["
                + "{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}},"
                + "{\"name\":\"p\",\"type\":\"string\",\"nullable\":true,\"metadata\":{"
                + "\"delta.columnMapping.id\":1,\"delta.columnMapping.physicalName\":\"col-p\"}}]}";
        Path dir = temp.resolve("cm");
        DeltaLakeTable table = tableWithConfig(dir, schema, "[\"p\"]",
                "{\"delta.columnMapping.mode\":\"name\"}",
                add("p=a/a.parquet", "{\"col-p\":\"a\"}", 1000, "\"{\\\"numRecords\\\":100}\""));

        Assertions.assertEquals(Map.of("p=a", 100L), DeltaLakeMetadata.partitionRowCounts(table));
        IHiveMetastore delegate = Mockito.mock(IHiveMetastore.class);
        Mockito.when(delegate.getMetastoreTable("db", "t"))
                .thenReturn(new MetastoreTable("db", "t", dir.toString(), 0));
        HMSBackedDeltaMetastore metastore = new HMSBackedDeltaMetastore("delta-cm-test", delegate,
                new Configuration(), new DeltaLakeCatalogProperties(Map.of()));
        try {
            Assertions.assertEquals(List.of("p=a"), metastore.getPartitionKeys("db", "t"));
        } finally {
            metastore.releaseCaches();
        }
    }

    @Test
    public void testUnpartitionedTableIsKeyedByName() throws Exception {
        String schema = "{\"type\":\"struct\",\"fields\":["
                + "{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}]}";
        DeltaLakeTable table = table(temp.resolve("flat"), schema, "[]",
                add("a.parquet", "{}", 1000, "\"{\\\"numRecords\\\":7}\""),
                add("b.parquet", "{}", 1000, "\"{\\\"numRecords\\\":3}\""));

        Assertions.assertEquals(Map.of("t", 10L), DeltaLakeMetadata.partitionRowCounts(table));
    }

    @Test
    public void testIdentityPartitionSummary() throws Exception {
        String schema = "{\"type\":\"struct\",\"fields\":["
                + "{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}},"
                + "{\"name\":\"p\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}},"
                + "{\"name\":\"n\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}},"
                + "{\"name\":\"ts\",\"type\":\"timestamp\",\"nullable\":true,\"metadata\":{}}]}";
        DeltaLakeTable table = table(temp.resolve("summary"), schema, "[\"p\",\"n\",\"ts\"]",
                add("a1.parquet", "{\"p\":\"a\",\"n\":\"1\",\"ts\":\"2026-01-01 00:00:00\"}", 1000,
                        "\"{\\\"numRecords\\\":100}\""),
                add("a2.parquet", "{\"p\":\"a\",\"n\":\"1\",\"ts\":\"2026-01-01 00:00:00\"}", 1000,
                        "\"{\\\"numRecords\\\":50}\""),
                add("b.parquet", "{\"p\":\"b\",\"n\":\"2\",\"ts\":\"2026-01-01 00:00:00\"}", 1000,
                        "\"{\\\"numRecords\\\":30}\""),
                add("null.parquet", "{\"p\":null,\"n\":\"2\",\"ts\":\"2026-01-01 00:00:00\"}", 1000,
                        "\"{\\\"numRecords\\\":7}\""));
        IdentityPartitionSummary summary = DeltaLakeMetadata.buildPartitionSummary(table, 0);
        Assertions.assertEquals(3, summary.partitionCount());
        Assertions.assertEquals(187, summary.totalRows());
        Assertions.assertEquals(List.of("p", "n", "ts"), summary.columns());
        // the row count a histogram's sample ratio is sized on: of the summary this FE keeps, 0 without one
        ConnectorMetadataSummaryStore.get().clear();
        Assertions.assertEquals(0, table.metadataRowCountForSampling().getAsDouble(), 0.1);
        ConnectorMetadataSummaryStore.get().buildNow(DeltaLakeMetadata.partitionSummaryKey(table), "t",
                previous -> summary);
        Assertions.assertEquals(187, table.metadataRowCountForSampling().getAsDouble(), 0.1);
        ConnectorMetadataSummaryStore.get().clear();

        ColumnRefOperator p = new ColumnRefOperator(1, VarcharType.VARCHAR, "p", true);
        ColumnRefOperator n = new ColumnRefOperator(2, IntegerType.INT, "n", true);
        ColumnRefOperator ts = new ColumnRefOperator(3, DateType.DATETIME, "ts", true);
        Map<ColumnRefOperator, Column> columns = Map.of(p, table.getColumn("p"), n, table.getColumn("n"),
                ts, table.getColumn("ts"));
        ScalarOperator onP = BinaryPredicateOperator.eq(p, ConstantOperator.createVarchar("a"));
        ScalarOperator onN = BinaryPredicateOperator.ge(n, ConstantOperator.createInt(1));
        // a TIMESTAMP partition value does not bind: left to the optimizer
        ScalarOperator onTs = new IsNullPredicateOperator(true, ts);
        ScanStatsRequest request = new ScanStatsRequest(null, "delta0", table, columns, List.of(),
                Utils.compoundAnd(onP, onN, onTs), -1, null);
        Statistics statistics = IdentityPartitionCount.count(request, summary, -1, "test");
        Assertions.assertEquals(150, statistics.getOutputRowCount(), 0.1);
        Assertions.assertEquals(List.of(onP, onN), statistics.getAppliedConjuncts());
    }

    // over the limit the greatest partitions are kept and the rows of the others by their first value
    @Test
    public void testIdentityPartitionSummaryOfTooManyPartitions() throws Exception {
        String schema = "{\"type\":\"struct\",\"fields\":["
                + "{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}},"
                + "{\"name\":\"n\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}]}";
        String[] files = new String[10];
        for (int i = 0; i < files.length; i++) {
            // the greatest first, two files a partition
            files[i] = add("f" + i + ".parquet", "{\"n\":\"" + (9 - i) / 2 + "\"}", 1000,
                    "\"{\\\"numRecords\\\":" + (10 - i) + "}\"");
        }
        DeltaLakeTable table = table(temp.resolve("many"), schema, "[\"n\"]", files);
        long maxPartitions = Config.connector_metadata_summary_max_partitions_per_table;
        try {
            Config.connector_metadata_summary_max_partitions_per_table = 2;
            IdentityPartitionSummary summary = DeltaLakeMetadata.buildPartitionSummary(table, 0);
            Assertions.assertEquals(2, summary.partitionCount());
            Assertions.assertEquals(55, summary.totalRows());
            ColumnRefOperator n = new ColumnRefOperator(2, IntegerType.INT, "n", true);
            // the partitions 0 to 2 hold 1 + 2, 3 + 4 and 5 + 6 rows
            ScanStatsRequest request = new ScanStatsRequest(null, "delta0", table, Map.of(n, table.getColumn("n")),
                    List.of(), BinaryPredicateOperator.le(n, ConstantOperator.createInt(2)), -1, null);
            Assertions.assertEquals(21, IdentityPartitionCount.count(request, summary, -1, "test")
                    .getOutputRowCount(), 0.1);
        } finally {
            Config.connector_metadata_summary_max_partitions_per_table = maxPartitions;
        }
    }

    @Test
    public void testIdentityPartitionSummaryLessDeletionVectorRows() throws Exception {
        String schema = "{\"type\":\"struct\",\"fields\":["
                + "{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}},"
                + "{\"name\":\"p\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]}";
        String protocol = "{\"minReaderVersion\":3,\"minWriterVersion\":7,"
                + "\"readerFeatures\":[\"deletionVectors\"],\"writerFeatures\":[\"deletionVectors\"]}";
        String withDv = add("p=a/a.parquet", "{\"p\":\"a\"}", 1000, "\"{\\\"numRecords\\\":100}\"");
        withDv = withDv.substring(0, withDv.length() - 1) + ",\"deletionVector\":{\"storageType\":\"u\","
                + "\"pathOrInlineDv\":\"ab^-aqEH.-t@S}K{vb[*k^\",\"offset\":1,\"sizeInBytes\":36,"
                + "\"cardinality\":90}}";
        DeltaLakeTable table = tableWithProtocol(temp.resolve("dv"), protocol, schema, "[\"p\"]",
                "{\"delta.enableDeletionVectors\":\"true\"}", withDv,
                add("p=b/b.parquet", "{\"p\":\"b\"}", 1000, "\"{\\\"numRecords\\\":30}\""));
        IdentityPartitionSummary summary = DeltaLakeMetadata.buildPartitionSummary(table, 0);
        Assertions.assertEquals(2, summary.partitionCount());
        // 100 records less the 90 the deletion vector deletes, and 30
        Assertions.assertEquals(40, summary.totalRows());
    }

    @Test
    public void testIdentityPartitionSummaryNeedsRecordCounts() throws Exception {
        String schema = "{\"type\":\"struct\",\"fields\":["
                + "{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}},"
                + "{\"name\":\"p\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]}";
        // an add file without numRecords: its rows would be estimated from its size
        DeltaLakeTable table = table(temp.resolve("estimated"), schema, "[\"p\"]",
                add("p=a/a.parquet", "{\"p\":\"a\"}", 1000, "\"{\\\"numRecords\\\":100}\""),
                add("p=b/b.parquet", "{\"p\":\"b\"}", 1000, null));
        Assertions.assertThrows(IllegalStateException.class, () -> DeltaLakeMetadata.buildPartitionSummary(table, 0));
        // the key of its summary holds the id in its Delta log
        Assertions.assertTrue(DeltaLakeMetadata.partitionSummaryKey(table).endsWith("|test"));
    }

    // A build stops once it reads more add files than allowed, whatever its partitions
    @Test
    public void testIdentityPartitionSummaryBoundedByFiles() throws Exception {
        String schema = "{\"type\":\"struct\",\"fields\":["
                + "{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}},"
                + "{\"name\":\"p\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]}";
        DeltaLakeTable table = table(temp.resolve("files"), schema, "[\"p\"]",
                add("p=a/a1.parquet", "{\"p\":\"a\"}", 1000, "\"{\\\"numRecords\\\":1}\""),
                add("p=a/a2.parquet", "{\"p\":\"a\"}", 1000, "\"{\\\"numRecords\\\":2}\""),
                add("p=a/a3.parquet", "{\"p\":\"a\"}", 1000, "\"{\\\"numRecords\\\":3}\""));
        long maxFiles = Config.connector_metadata_summary_max_data_files_per_build;
        try {
            Config.connector_metadata_summary_max_data_files_per_build = 2;
            Assertions.assertTrue(Assertions.assertThrows(ConnectorMetadataSummary.TooLargeException.class,
                    () -> DeltaLakeMetadata.buildPartitionSummary(table, 0)).overFileLimit());
            Config.connector_metadata_summary_max_data_files_per_build = 3;
            Assertions.assertEquals(6, DeltaLakeMetadata.buildPartitionSummary(table, 0).totalRows());
        } finally {
            Config.connector_metadata_summary_max_data_files_per_build = maxFiles;
        }
    }
}
