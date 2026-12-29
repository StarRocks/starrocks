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
package com.starrocks.connector.paimon;

import com.starrocks.catalog.Column;
import com.starrocks.catalog.PaimonTable;
import com.starrocks.common.Config;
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
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.time.LocalDate;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class PaimonPartitionSummariesTest {
    private static final ColumnRefOperator ID = new ColumnRefOperator(1, IntegerType.INT, "id", true);
    private static final ColumnRefOperator Y = new ColumnRefOperator(2, VarcharType.VARCHAR, "y", true);
    private static final ColumnRefOperator DT = new ColumnRefOperator(3, DateType.DATE, "dt", true);
    private static final Map<ColumnRefOperator, Column> COLUMNS = Map.of(ID, new Column("id", IntegerType.INT),
            Y, new Column("y", VarcharType.VARCHAR), DT, new Column("dt", DateType.DATE));

    // partitioned by (y, dt); two commits, the second adding to a partition of the first
    private static FileStoreTable table(java.nio.file.Path dir) throws Exception {
        LocalFileIO io = LocalFileIO.create();
        Path path = new Path(dir.toUri());
        new SchemaManager(io, path).createTable(Schema.newBuilder()
                .column("id", DataTypes.INT())
                .column("y", DataTypes.STRING())
                .column("dt", DataTypes.DATE())
                .partitionKeys("y", "dt")
                .options(Map.of("bucket", "-1"))
                .build());
        FileStoreTable table = FileStoreTableFactory.create(io, path);
        write(table, row(1, "2026", 1), row(2, "2026", 1), row(3, "2026", 2), row(4, "2025", 1),
                row(5, null, 1));
        write(table, row(6, "2026", 1), row(7, "2024", 3));
        return table;
    }

    private static void write(FileStoreTable table, GenericRow... rows) throws Exception {
        var builder = table.newBatchWriteBuilder();
        try (var writer = builder.newWrite(); var commit = builder.newCommit()) {
            for (GenericRow row : rows) {
                writer.write(row);
            }
            commit.commit(writer.prepareCommit());
        }
    }

    private static GenericRow row(int id, String y, int day) {
        return GenericRow.of(id, y == null ? null : BinaryString.fromString(y),
                (int) LocalDate.of(2026, 9, day).toEpochDay());
    }

    private static ConstantOperator date(int day) {
        return ConstantOperator.createDate(LocalDate.of(2026, 9, day).atStartOfDay());
    }

    private static Statistics count(IdentityPartitionSummary summary, ScalarOperator... conjuncts) {
        ScanStatsRequest request = new ScanStatsRequest(null, "paimon", null, COLUMNS, List.of(),
                conjuncts.length == 0 ? null : Utils.compoundAnd(conjuncts), -1, null);
        return IdentityPartitionCount.count(request, summary, -1, "test");
    }

    @Test
    public void testBuildsPartitionsOfTheSnapshot(@TempDir java.nio.file.Path dir) throws Exception {
        FileStoreTable table = table(dir);
        long snapshotId = table.snapshotManager().latestSnapshotId();
        IdentityPartitionSummary summary = PaimonPartitionSummaries.build(table, snapshotId);
        assertEquals(snapshotId, summary.version());
        assertEquals(List.of("y", "dt"), summary.columns());
        // (2026, 1), (2026, 2), (2025, 1), (NULL, 1), (2024, 3)
        assertEquals(5, summary.partitionCount());
        assertEquals(7, summary.totalRows());

        Statistics statistics = count(summary);
        assertEquals(7, statistics.getOutputRowCount(), 0.1);
        assertEquals(Statistics.RowCountGranularity.PARTITION, statistics.getRowCountGranularity());

        ScalarOperator y = BinaryPredicateOperator.eq(Y, ConstantOperator.createVarchar("2026"));
        ScalarOperator dt = BinaryPredicateOperator.eq(DT, date(1));
        ScalarOperator onData = BinaryPredicateOperator.gt(ID, ConstantOperator.createInt(2));
        statistics = count(summary, y, dt, onData);
        assertEquals(3, statistics.getOutputRowCount(), 0.1);
        assertEquals(List.of(y, dt), statistics.getAppliedConjuncts());

        ScalarOperator isNull = new IsNullPredicateOperator(Y);
        statistics = count(summary, isNull);
        assertEquals(1, statistics.getOutputRowCount(), 0.1);
        assertTrue(statistics.getAppliedConjuncts().contains(isNull));
    }

    // over the limit the greatest partitions are kept and the others counted by their first value
    @Test
    public void testTooManyPartitions(@TempDir java.nio.file.Path dir) throws Exception {
        FileStoreTable table = table(dir);
        long maxPartitions = Config.connector_metadata_summary_max_partitions_per_table;
        try {
            Config.connector_metadata_summary_max_partitions_per_table = 1;
            IdentityPartitionSummary summary = PaimonPartitionSummaries.build(table,
                    table.snapshotManager().latestSnapshotId());
            assertEquals(1, summary.partitionCount());
            assertEquals(7, summary.totalRows());
            assertEquals(5, count(summary, BinaryPredicateOperator.ge(Y, ConstantOperator.createVarchar("2025")))
                    .getOutputRowCount(), 0.1);
            assertEquals(1, count(summary, new IsNullPredicateOperator(Y)).getOutputRowCount(), 0.1);
            assertNull(count(summary, BinaryPredicateOperator.eq(DT, date(1))));
        } finally {
            Config.connector_metadata_summary_max_partitions_per_table = maxPartitions;
        }
    }

    // the histogram sample is sized on the records of the latest snapshot; a table without one has none
    @Test
    public void testRowCountForSampling(@TempDir java.nio.file.Path dir) throws Exception {
        PaimonTable table = new PaimonTable("catalog", "db", "t", List.of(), table(dir));
        assertTrue(table.supportsHistogramStatistics());
        assertTrue(table.capsStatisticsScans());
        assertEquals(7, table.metadataRowCountForSampling().getAsDouble(), 0.1);

        PaimonTable systemTable = new PaimonTable();
        assertFalse(systemTable.supportsHistogramStatistics());
        assertFalse(systemTable.capsStatisticsScans());
        assertEquals(0, systemTable.metadataRowCountForSampling().getAsDouble(), 0.1);
    }

    @Test
    public void testBuildsAnEarlierSnapshot(@TempDir java.nio.file.Path dir) throws Exception {
        FileStoreTable table = table(dir);
        FileStoreTable first = table.copy(Map.of("scan.snapshot-id", "1"));
        IdentityPartitionSummary summary = PaimonPartitionSummaries.build(first, 1);
        assertEquals(4, summary.partitionCount());
        assertEquals(5, summary.totalRows());
    }

    // The summary of a later snapshot is kept while the table still has that snapshot; after a rollback to before it,
    // the summary of the snapshot read replaces it
    @Test
    public void testRollbackReplacesTheSummaryOfALaterSnapshot(@TempDir java.nio.file.Path dir) throws Exception {
        FileStoreTable table = table(dir);
        ConnectorMetadataSummaryStore store = new ConnectorMetadataSummaryStore();
        assertEquals(7, ((IdentityPartitionSummary) store.buildNow("t", "t",
                PaimonPartitionSummaries.builder(table, 2))).totalRows());

        FileStoreTable first = table.copy(Map.of("scan.snapshot-id", "1"));
        assertEquals(2, store.buildNow("t", "t", PaimonPartitionSummaries.builder(first, 1)).version());

        table.rollbackTo(1);
        ConnectorMetadataSummary summary = store.buildNow("t", "t", PaimonPartitionSummaries.builder(first, 1));
        assertEquals(1, summary.version());
        assertEquals(5, ((IdentityPartitionSummary) summary).totalRows());
    }

    // A partition whose files are all removed is merged away, as the SDK's listPartitionEntries does
    @Test
    public void testDropsARemovedPartition(@TempDir java.nio.file.Path dir) throws Exception {
        FileStoreTable table = table(dir);
        var builder = table.newBatchWriteBuilder();
        try (var commit = builder.newCommit()) {
            commit.truncatePartitions(List.of(Map.of("y", "2024", "dt", "2026-09-03")));
        }
        IdentityPartitionSummary summary = PaimonPartitionSummaries.build(table,
                table.snapshotManager().latestSnapshotId());
        assertEquals(4, summary.partitionCount());
        assertEquals(6, summary.totalRows());
    }

    // A build is not started over more file entries than its manifest list counts as allowed
    @Test
    public void testBuildOverTooManyFilesIsNotStarted(@TempDir java.nio.file.Path dir) throws Exception {
        FileStoreTable table = table(dir);
        long snapshotId = table.snapshotManager().latestSnapshotId();
        long maxFiles = Config.connector_metadata_summary_max_data_files_per_build;
        try {
            Config.connector_metadata_summary_max_data_files_per_build = 2;
            assertTrue(assertThrows(ConnectorMetadataSummary.TooLargeException.class,
                    () -> PaimonPartitionSummaries.build(table, snapshotId)).overFileLimit());
            Config.connector_metadata_summary_max_data_files_per_build = 0;
            assertEquals(5, PaimonPartitionSummaries.build(table, snapshotId).partitionCount());
        } finally {
            Config.connector_metadata_summary_max_data_files_per_build = maxFiles;
        }
    }

    // With scan.bucket set, only the manifests of that bucket count against the file limit, as only they are read
    @Test
    public void testFileLimitCountsTheScannedBucket(@TempDir java.nio.file.Path dir) throws Exception {
        LocalFileIO io = LocalFileIO.create();
        Path path = new Path(dir.toString(), "bucketed");
        new SchemaManager(io, path).createTable(Schema.newBuilder()
                .column("id", DataTypes.INT())
                .column("y", DataTypes.STRING())
                .column("dt", DataTypes.DATE())
                .partitionKeys("y", "dt")
                .options(Map.of("bucket", "2", "bucket-key", "id", "write-only", "true"))
                .build());
        FileStoreTable table = FileStoreTableFactory.create(io, path);
        // one commit, and so one manifest of one bucket, per row (no compaction)
        for (int id = 1; id <= 6; id++) {
            write(table, row(id, "2026", 1));
        }
        long snapshotId = table.snapshotManager().latestSnapshotId();
        FileStoreTable bucket0 = table.copy(Map.of("scan.bucket", "0"));
        long rows0 = PaimonPartitionSummaries.build(bucket0, snapshotId).totalRows();
        assertTrue(rows0 > 0 && rows0 < 6, "rows of bucket 0: " + rows0);
        long maxFiles = Config.connector_metadata_summary_max_data_files_per_build;
        try {
            Config.connector_metadata_summary_max_data_files_per_build = 5;
            assertThrows(ConnectorMetadataSummary.TooLargeException.class,
                    () -> PaimonPartitionSummaries.build(table, snapshotId));
            assertEquals(rows0, PaimonPartitionSummaries.build(bucket0, snapshotId).totalRows());
        } finally {
            Config.connector_metadata_summary_max_data_files_per_build = maxFiles;
        }
    }
}
