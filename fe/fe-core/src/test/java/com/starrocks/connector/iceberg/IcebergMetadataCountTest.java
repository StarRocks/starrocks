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

package com.starrocks.connector.iceberg;

import com.starrocks.catalog.Column;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.common.Config;
import com.starrocks.common.tvr.TvrTableSnapshot;
import com.starrocks.connector.iceberg.cost.IcebergStatisticProvider;
import com.starrocks.connector.statistics.ConnectorMetadataSummary;
import com.starrocks.connector.statistics.ConnectorMetadataSummaryStore;
import com.starrocks.connector.statistics.FoldedPartitions;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.OptimizerFactory;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsRequest;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.VarcharType;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class IcebergMetadataCountTest {
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.optional(1, "tenant", Types.IntegerType.get()),
            Types.NestedField.optional(2, "ts", Types.TimestampType.withoutZone()));
    private static final ColumnRefOperator TENANT = new ColumnRefOperator(1, IntegerType.INT, "tenant", true);
    private static final ColumnRefOperator TS = new ColumnRefOperator(2, DateType.DATETIME, "ts", true);

    @TempDir
    Path tempDir;

    private final ConnectorMetadataSummaryStore store = ConnectorMetadataSummaryStore.get();

    @BeforeEach
    public void setUp() {
        store.clear();
        IcebergMetadataCount.clearManifestCounts();
    }

    @AfterEach
    public void tearDown() throws InterruptedException {
        // a scan without a summary queues a build: let it finish before the table's directory is removed
        store.awaitBuilds(10_000);
        store.clear();
        IcebergMetadataCount.clearManifestCounts();
    }

    private org.apache.iceberg.Table create(String name, PartitionSpec spec) {
        return new HadoopTables(new Configuration()).create(SCHEMA, spec, Map.of("format-version", "3"),
                tempDir.resolve(name).toString());
    }

    private static IcebergTable icebergTable(org.apache.iceberg.Table nativeTable, String uuid, Set<String> columns) {
        IcebergTable table = mock(IcebergTable.class);
        when(table.getNativeTable()).thenReturn(nativeTable);
        when(table.getReadSchema()).thenAnswer(invocation -> nativeTable.schema());
        when(table.getUUID()).thenReturn(uuid);
        when(table.getCatalogDBName()).thenReturn("db1");
        when(table.getCatalogTableName()).thenReturn("t1");
        when(table.getPartitionSourceColumnNames()).thenReturn(columns);
        when(table.getPartitionColumnNames()).thenReturn(List.copyOf(columns));
        return table;
    }

    private static ScanStatsRequest request(IcebergTable table, ScalarOperator predicate) {
        return request(table, predicate, table.getNativeTable().currentSnapshot().snapshotId());
    }

    private static ScanStatsRequest request(IcebergTable table, ScalarOperator predicate, long snapshotId) {
        Map<ColumnRefOperator, Column> columns = new HashMap<>();
        columns.put(TENANT, new Column("tenant", IntegerType.INT));
        columns.put(TS, new Column("ts", DateType.DATETIME));
        return new ScanStatsRequest(OptimizerFactory.mockContext(new ColumnRefFactory()), "catalog", table, columns,
                List.of(), predicate, -1,
                TvrTableSnapshot.of(Optional.of(snapshotId)));
    }

    private IcebergPartitionSummary buildNow(String uuid, org.apache.iceberg.Table table) {
        return (IcebergPartitionSummary) store.buildNow(IcebergPartitionSummary.tableKey(uuid), uuid,
                IcebergPartitionSummary.builder(table, table.currentSnapshot()));
    }

    private Statistics count(IcebergTable table, ScalarOperator predicate) {
        return IcebergMetadataCount.count(request(table, predicate), table, new IcebergStatisticProvider(), store);
    }

    private static int files;

    private static DataFile file(PartitionSpec spec, String partition, long rows) {
        return DataFiles.builder(spec).withPath("/data/" + (files++) + ".parquet").withFileSizeInBytes(100)
                .withRecordCount(rows).withPartitionPath(partition).build();
    }

    private static DataFile dayFile(PartitionSpec spec, String day, long rows, String lo, String hi) {
        Map<Integer, java.nio.ByteBuffer> lower = Map.of(2,
                Conversions.toByteBuffer(Types.TimestampType.withoutZone(), micros(lo)));
        Map<Integer, java.nio.ByteBuffer> upper = Map.of(2,
                Conversions.toByteBuffer(Types.TimestampType.withoutZone(), micros(hi)));
        return DataFiles.builder(spec).withPath("/data/" + (files++) + ".parquet").withFileSizeInBytes(100)
                .withPartitionPath("ts_day=" + day)
                .withMetrics(new Metrics(rows, null, null, Map.of(2, 0L), null, lower, upper)).build();
    }

    private static DeleteFile dv(PartitionSpec spec, String partition, DataFile dataFile, long rows) {
        return FileMetadata.deleteFileBuilder(spec).ofPositionDeletes().withFormat(FileFormat.PUFFIN)
                .withPath("/data/dv-" + (files++) + ".puffin").withPartitionPath(partition).withRecordCount(rows)
                .withFileSizeInBytes(10).withReferencedDataFile(dataFile.location())
                .withContentOffset(4).withContentSizeInBytes(6).build();
    }

    private static long micros(String timestamp) {
        return LocalDateTime.parse(timestamp).toEpochSecond(ZoneOffset.UTC) * 1_000_000L;
    }

    private static ScalarOperator tenant(BinaryType type, int value) {
        return new BinaryPredicateOperator(type, TENANT, ConstantOperator.createInt(value));
    }

    private static ScalarOperator ts(BinaryType type, String value) {
        return new BinaryPredicateOperator(type, TS, ConstantOperator.createDatetime(LocalDateTime.parse(value)));
    }

    @Test
    public void testIdentityEqualityOverPartitionsAndOverManifests() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = create("identity", spec);
        table.newFastAppend().appendFile(file(spec, "tenant=1", 7)).appendFile(file(spec, "tenant=2", 9000))
                .appendFile(file(spec, "tenant=1", 13)).commit();
        IcebergTable icebergTable = icebergTable(table, "identity", Set.of("tenant"));
        ScalarOperator predicate = tenant(BinaryType.EQ, 1);

        // no summary yet: one manifest holds both tenants, so the manifest list cannot decide the conjunct and leaves
        // it whole to the optimizer
        Statistics overManifests = count(icebergTable, predicate);
        assertEquals(9020, overManifests.getOutputRowCount());
        assertEquals(List.of(), overManifests.getAppliedConjuncts());
        assertEquals(Statistics.RowCountGranularity.MANIFEST, overManifests.getRowCountGranularity());

        IcebergPartitionSummary summary = buildNow("identity", table);
        assertNotNull(summary);
        assertTrue(summary.estimatedBytes() > 0);
        Statistics overPartitions = count(icebergTable, predicate);
        assertEquals(20, overPartitions.getOutputRowCount());
        assertEquals(List.of(predicate), overPartitions.getAppliedConjuncts());
        assertEquals(List.of(), overPartitions.getEstimatedConjuncts());
        assertEquals(Statistics.RowCountGranularity.PARTITION, overPartitions.getRowCountGranularity());
        // the whole table, without a predicate
        assertEquals(9020, count(icebergTable, null).getOutputRowCount());
    }

    @Test
    public void testScansOfOneQueryKeepTheSourceTheFirstOneHad() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = create("pinned", spec);
        table.newFastAppend().appendFile(file(spec, "tenant=1", 7)).appendFile(file(spec, "tenant=2", 9000))
                .commit();
        IcebergTable icebergTable = icebergTable(table, "pinned", Set.of("tenant"));
        ScanStatsRequest first = request(icebergTable, tenant(BinaryType.EQ, 1));
        IcebergStatisticProvider provider = new IcebergStatisticProvider();
        assertEquals(Statistics.RowCountGranularity.MANIFEST,
                IcebergMetadataCount.count(first, icebergTable, provider, store).getRowCountGranularity());
        buildNow("pinned", table);
        // another scan of the same query: still the manifests
        ScanStatsRequest second = new ScanStatsRequest(first.session(), first.catalogName(), icebergTable,
                first.columns(), List.of(), tenant(BinaryType.EQ, 2), -1, first.versionRange());
        Statistics sameQuery = IcebergMetadataCount.count(second, icebergTable, provider, store);
        assertEquals(Statistics.RowCountGranularity.MANIFEST, sameQuery.getRowCountGranularity());
        assertEquals(9007, sameQuery.getOutputRowCount());
        // the next query: the summary
        Statistics nextQuery = count(icebergTable, tenant(BinaryType.EQ, 2));
        assertEquals(Statistics.RowCountGranularity.PARTITION, nextQuery.getRowCountGranularity());
        assertEquals(9000, nextQuery.getOutputRowCount());
    }

    @Test
    public void testAFileDeletedWholeAddsNoRange() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).day("ts").build();
        org.apache.iceberg.Table table = create("deleted-whole", spec);
        DataFile morning = dayFile(spec, "2026-12-02", 100, "2026-12-02T00:00:00", "2026-12-02T12:00:00");
        DataFile afternoon = dayFile(spec, "2026-12-02", 100, "2026-12-02T12:00:00", "2026-12-03T00:00:00");
        table.newFastAppend().appendFile(morning).appendFile(afternoon).commit();
        table.newRowDelta().addDeletes(dv(spec, "ts_day=2026-12-02", morning, 100)).commit();
        buildNow("deleted-whole", table);
        IcebergTable icebergTable = icebergTable(table, "deleted-whole", Set.of("ts"));
        // only the afternoon is left, and the morning range is not its range
        assertEquals(1, count(icebergTable, ts(BinaryType.LT, "2026-12-02T12:00:00")).getOutputRowCount());
        assertEquals(50, count(icebergTable, ts(BinaryType.GE, "2026-12-02T18:00:00")).getOutputRowCount());
        assertEquals(100, count(icebergTable, null).getOutputRowCount());
    }

    @Test
    public void testRollbackToAnEarlierSnapshotIsBuilt() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = create("rollback", spec);
        table.newFastAppend().appendFile(file(spec, "tenant=1", 7)).commit();
        long first = table.currentSnapshot().snapshotId();
        table.newFastAppend().appendFile(file(spec, "tenant=2", 9)).commit();
        buildNow("rollback", table);
        table.manageSnapshots().rollbackTo(first).commit();
        IcebergPartitionSummary rolledBack = buildNow("rollback", table);
        assertEquals(first, rolledBack.snapshotId);
        assertEquals(1, rolledBack.partitionCount);
    }

    @Test
    public void testSummaryOfAnEarlierSnapshotStandsInAfterAppends() throws InterruptedException {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = create("stale", spec);
        DataFile first = file(spec, "tenant=1", 7);
        table.newFastAppend().appendFile(first).appendFile(file(spec, "tenant=2", 9)).commit();
        long built = table.currentSnapshot().snapshotId();
        IcebergPartitionSummary summary = buildNow("stale", table);
        table.newFastAppend().appendFile(file(spec, "tenant=3", 4)).commit();
        Snapshot appended = table.currentSnapshot();
        // only appended to: the summary stands in, one snapshot behind
        assertEquals(1, IcebergMetadataCount.snapshotsBehind(table, summary.snapshotId, appended));
        IcebergTable icebergTable = icebergTable(table, "stale", Set.of("tenant"));
        // its tenant values miss tenant=3: no NDV is reported from it, unlike from the summary of the snapshot
        Statistics all = count(icebergTable, null);
        assertEquals(Statistics.RowCountGranularity.PARTITION, all.getRowCountGranularity());
        assertEquals(16, all.getOutputRowCount());
        assertFalse(all.getVersionDistinctValues().containsKey(TENANT));
        store.awaitBuilds(10_000);
        assertEquals(20, count(icebergTable, null).getOutputRowCount());
        assertTrue(count(icebergTable, null).getVersionDistinctValues().containsKey(TENANT));
        store.clear();
        store.buildNow(IcebergPartitionSummary.tableKey("stale"), "stale",
                IcebergPartitionSummary.builder(table, table.snapshot(built)));
        // a single-table query counts over it too, rather than having no count
        ScanStatsRequest single = request(icebergTable, tenant(BinaryType.EQ, 1));
        single.session().getSessionVariable().setDisableTableStatsFromMetadataForSingleTable(true);
        single.session().setSourceTablesCount(1);
        Statistics statistics = IcebergMetadataCount.count(single, icebergTable, new IcebergStatisticProvider(), store);
        assertEquals(Statistics.RowCountGranularity.PARTITION, statistics.getRowCountGranularity());
        assertEquals(7, statistics.getOutputRowCount());

        // a rewrite keeps the rows: still stands in
        DataFile rewritten = file(spec, "tenant=1", 7);
        table.newRewrite().rewriteFiles(Set.of(first), Set.of(rewritten)).commit();
        assertEquals(2, IcebergMetadataCount.snapshotsBehind(table, summary.snapshotId, table.currentSnapshot()));
        // a delete may remove rows the summary counts
        table.newDelete().deleteFile(rewritten).commit();
        assertEquals(-1, IcebergMetadataCount.snapshotsBehind(table, summary.snapshotId, table.currentSnapshot()));
        // nor for a snapshot before the summary's
        table.manageSnapshots().rollbackTo(built).commit();
        table.newFastAppend().appendFile(file(spec, "tenant=4", 1)).commit();
        IcebergPartitionSummary later = buildNow("stale", table);
        assertEquals(-1, IcebergMetadataCount.snapshotsBehind(table, later.snapshotId, appended));
        assertEquals(-1, IcebergMetadataCount.snapshotsBehind(table, later.snapshotId, table.snapshot(built)));
    }

    @Test
    public void testSingleTableWithoutSummaryReadsNoManifest() throws InterruptedException {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = create("single", spec);
        table.newFastAppend().appendFile(file(spec, "tenant=1", 7)).appendFile(file(spec, "tenant=2", 9)).commit();
        IcebergTable icebergTable = icebergTable(table, "single", Set.of("tenant"));
        ScanStatsRequest request = request(icebergTable, tenant(BinaryType.EQ, 1));
        request.session().getSessionVariable().setDisableTableStatsFromMetadataForSingleTable(true);
        request.session().setSourceTablesCount(1);
        assertNull(IcebergMetadataCount.count(request, icebergTable, new IcebergStatisticProvider(), store));
        // the summary is still asked for: the next query counts over it
        store.awaitBuilds(10_000);
        ScanStatsRequest next = request(icebergTable, tenant(BinaryType.EQ, 1));
        next.session().getSessionVariable().setDisableTableStatsFromMetadataForSingleTable(true);
        next.session().setSourceTablesCount(1);
        assertEquals(7, IcebergMetadataCount.count(next, icebergTable, new IcebergStatisticProvider(), store)
                .getOutputRowCount());
    }

    @Test
    public void testPartitionCountKeepsToThePlanningBudget() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = create("budget", spec);
        table.newFastAppend().appendFile(file(spec, "tenant=1", 7)).appendFile(file(spec, "tenant=2", 9)).commit();
        IcebergPartitionSummary summary = buildNow("budget", table);
        IcebergTable icebergTable = icebergTable(table, "budget", Set.of("tenant"));
        long budget = Config.iceberg_scan_stats_planning_budget_ms;
        try {
            // 0: no partition count, the manifests only
            Config.iceberg_scan_stats_planning_budget_ms = 0;
            assertEquals(Statistics.RowCountGranularity.MANIFEST,
                    count(icebergTable, tenant(BinaryType.EQ, 1)).getRowCountGranularity());
            assertEquals(0, summary.counts.size());
            Config.iceberg_scan_stats_planning_budget_ms = 100;
            // a count past its deadline gives up
            List<IcebergMetadataCount.Candidate> candidates = IcebergMetadataCount.candidates(
                    request(icebergTable, tenant(BinaryType.EQ, 1)), icebergTable);
            assertNull(IcebergMetadataCount.countPartitions(summary, table.specs(), candidates, 0));
            assertNotNull(IcebergMetadataCount.countPartitions(summary, table.specs(), candidates, Long.MAX_VALUE));
            // a scan whose count ran out of time earlier in the query counts over the manifests
            ScanStatsRequest request = request(icebergTable, tenant(BinaryType.EQ, 1));
            String key = "[" + candidates.get(0).key() + "]";
            request.session().getExternalScanStatsCache().rememberTimedOut(
                    IcebergPartitionSummary.tableKey("budget") + "@" + table.currentSnapshot().snapshotId() + "|"
                            + key, 100);
            assertEquals(Statistics.RowCountGranularity.MANIFEST, IcebergMetadataCount.count(request, icebergTable,
                    new IcebergStatisticProvider(), store).getRowCountGranularity());
            // within the budget: over the partitions; the cached count is charged within the summary's reserve, which
            // its estimated size holds from the start
            long built = summary.estimatedBytes();
            assertEquals(Statistics.RowCountGranularity.PARTITION,
                    count(icebergTable, tenant(BinaryType.EQ, 1)).getRowCountGranularity());
            assertTrue(IcebergMetadataCount.predictedNanos(summary, candidates) > 0);
            assertTrue(summary.countBytes.get() > 0);
            assertEquals(built, summary.estimatedBytes());
            // 0 keeps to the manifests even when the count over the partitions is cached
            Config.iceberg_scan_stats_planning_budget_ms = 0;
            assertEquals(Statistics.RowCountGranularity.MANIFEST,
                    count(icebergTable, tenant(BinaryType.EQ, 1)).getRowCountGranularity());
            // a single-table query keeping the default statistics reads no manifest when the partitions are declined
            ScanStatsRequest single = request(icebergTable, tenant(BinaryType.EQ, 2));
            single.session().getSessionVariable().setDisableTableStatsFromMetadataForSingleTable(true);
            single.session().setSourceTablesCount(1);
            assertNull(IcebergMetadataCount.count(single, icebergTable, new IcebergStatisticProvider(), store));
        } finally {
            Config.iceberg_scan_stats_planning_budget_ms = budget;
        }
    }

    @Test
    public void testManifestsKeptWholeOrDroppedApplyTheConjunct() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = create("manifests", spec);
        table.newFastAppend().appendFile(file(spec, "tenant=1", 7)).commit();
        table.newFastAppend().appendFile(file(spec, "tenant=2", 9000)).commit();
        IcebergTable icebergTable = icebergTable(table, "manifests", Set.of("tenant"));
        ScalarOperator predicate = tenant(BinaryType.EQ, 1);
        Statistics statistics = count(icebergTable, predicate);
        assertEquals(7, statistics.getOutputRowCount());
        assertEquals(List.of(predicate), statistics.getAppliedConjuncts());
    }

    private static final Schema STRING_DATE_SCHEMA = new Schema(
            Types.NestedField.optional(1, "tenant", Types.IntegerType.get()),
            Types.NestedField.optional(2, "dt", Types.StringType.get()));

    private static ScalarOperator dt(BinaryType type, String day) {
        return new BinaryPredicateOperator(type, new CastOperator(DateType.DATETIME,
                new ColumnRefOperator(2, VarcharType.VARCHAR, "dt", true)),
                ConstantOperator.createDatetime(LocalDateTime.parse(day + "T00:00:00")));
    }

    // a table partitioned by a STRING date, one manifest for each of `days` holding 10, 20, 30... rows
    private org.apache.iceberg.Table stringDateTable(String name, String... days) {
        PartitionSpec spec = PartitionSpec.builderFor(STRING_DATE_SCHEMA).identity("dt").build();
        org.apache.iceberg.Table table = new HadoopTables(new Configuration()).create(STRING_DATE_SCHEMA, spec,
                Map.of("format-version", "3", "commit.manifest-merge.enabled", "false"),
                tempDir.resolve(name).toString());
        for (int i = 0; i < days.length; i++) {
            table.newFastAppend().appendFile(file(spec, "dt=" + days[i], 10L * (i + 1))).commit();
        }
        return table;
    }

    private void assertCount(IcebergTable table, long rows, ScalarOperator predicate, boolean applied,
                             Statistics.RowCountGranularity granularity) {
        long budget = Config.iceberg_scan_stats_planning_budget_ms;
        try {
            if (granularity == Statistics.RowCountGranularity.MANIFEST) {
                // no summary is requested, which could be published before the next count
                Config.iceberg_scan_stats_planning_budget_ms = 0;
            }
            Statistics statistics = count(table, predicate);
            assertEquals(rows, statistics.getOutputRowCount(), predicate.toString());
            assertEquals(applied ? List.of(predicate) : List.of(), statistics.getAppliedConjuncts());
            assertEquals(granularity, statistics.getRowCountGranularity());
        } finally {
            Config.iceberg_scan_stats_planning_budget_ms = budget;
        }
    }

    @Test
    public void testStringPartitionCastToDate() {
        // the values are compared as dates, whatever their format: in string order '20200614' is neither equal to nor
        // comparable with a rendered '2020-06-14'
        for (String[] days : List.of(new String[] {"2020-06-13", "2020-06-14", "2020-06-15"},
                new String[] {"20200613", "20200614", "20200615"})) {
            String name = "stringDate" + days[0];
            org.apache.iceberg.Table table = stringDateTable(name, days);
            IcebergTable icebergTable = icebergTable(table, name, Set.of("dt"));
            for (Statistics.RowCountGranularity granularity : List.of(Statistics.RowCountGranularity.MANIFEST,
                    Statistics.RowCountGranularity.PARTITION)) {
                if (granularity == Statistics.RowCountGranularity.PARTITION) {
                    assertNotNull(buildNow(name, table));
                }
                assertCount(icebergTable, 20, dt(BinaryType.EQ, "2020-06-14"), true, granularity);
                assertCount(icebergTable, 50, dt(BinaryType.GE, "2020-06-14"), true, granularity);
                assertCount(icebergTable, 10, dt(BinaryType.LT, "2020-06-14"), true, granularity);
                // nothing matches: the least row count
                assertCount(icebergTable, 1, dt(BinaryType.GT, "2020-06-15"), true, granularity);
            }
        }
    }

    @Test
    public void testStringPartitionThatIsNoDateLeavesTheCast() {
        org.apache.iceberg.Table table = stringDateTable("noDate", "2020-06-14", "unknown");
        IcebergTable icebergTable = icebergTable(table, "noDate", Set.of("dt"));
        ScalarOperator predicate = dt(BinaryType.EQ, "2020-06-14");
        assertCount(icebergTable, 30, predicate, false, Statistics.RowCountGranularity.MANIFEST);
        assertNotNull(buildNow("noDate", table));
        assertCount(icebergTable, 30, predicate, false, Statistics.RowCountGranularity.PARTITION);
    }

    @Test
    public void testStringPartitionCastOverManifestsOfSeveralDates() {
        PartitionSpec spec = PartitionSpec.builderFor(STRING_DATE_SCHEMA).identity("dt").build();
        org.apache.iceberg.Table table = new HadoopTables(new Configuration()).create(STRING_DATE_SCHEMA, spec,
                Map.of("format-version", "3"), tempDir.resolve("severalDates").toString());
        table.newFastAppend().appendFile(file(spec, "dt=2020-06-13", 10)).appendFile(file(spec, "dt=2020-06-15", 30))
                .commit();
        IcebergTable icebergTable = icebergTable(table, "severalDates", Set.of("dt"));
        Statistics.RowCountGranularity manifest = Statistics.RowCountGranularity.MANIFEST;
        // the bounds are kept, dropped, or do not tell
        assertCount(icebergTable, 40, dt(BinaryType.GE, "2020-06-13"), true, manifest);
        assertCount(icebergTable, 1, dt(BinaryType.EQ, "2020-06-16"), true, manifest);
        assertCount(icebergTable, 40, dt(BinaryType.GE, "2020-06-14"), false, manifest);
        assertCount(icebergTable, 40, dt(BinaryType.EQ, "2020-06-14"), false, manifest);
    }

    @Test
    public void testManifestOfAColumnAlsoBucketedIsDecidedByItsIdentityField() {
        // identity and bucket fields on the same column: the conjunct is decided by the identity value alone, not
        // by a projection onto the bucket field the one-value row leaves unset
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").bucket("tenant", 4).build();
        org.apache.iceberg.Table table = create("identity_bucket", spec);
        table.newFastAppend().appendFile(file(spec, tenantAndBucket(1), 7)).commit();
        table.newFastAppend().appendFile(file(spec, tenantAndBucket(2), 9000)).commit();
        IcebergTable icebergTable = icebergTable(table, "identity_bucket", Set.of("tenant"));
        ScalarOperator predicate = tenant(BinaryType.EQ, 1);
        Statistics statistics = count(icebergTable, predicate);
        assertEquals(7, statistics.getOutputRowCount());
        assertEquals(List.of(predicate), statistics.getAppliedConjuncts());
        ScalarOperator in = new InPredicateOperator(false, TENANT, ConstantOperator.createInt(1),
                ConstantOperator.createInt(2));
        assertEquals(9007, count(icebergTable, in).getOutputRowCount());
    }

    private static String tenantAndBucket(int tenant) {
        int bucket = org.apache.iceberg.transforms.Transforms.bucket(4).bind(Types.IntegerType.get()).apply(tenant);
        return "tenant=" + tenant + "/tenant_bucket=" + bucket;
    }

    @Test
    public void testConjunctSomePartitionCannotDecideIsLeftWhole() {
        // files written before the table was partitioned have no tenant value: `tenant = 1` cannot be decided there
        PartitionSpec unpartitioned = PartitionSpec.unpartitioned();
        org.apache.iceberg.Table table = new HadoopTables(new Configuration()).create(SCHEMA, unpartitioned,
                Map.of("format-version", "3"), tempDir.resolve("evolved").toString());
        table.newFastAppend().appendFile(DataFiles.builder(unpartitioned).withPath("/data/old.parquet")
                .withFileSizeInBytes(100).withRecordCount(100).build()).commit();
        table.updateSpec().addField("tenant").commit();
        PartitionSpec spec = table.spec();
        table.newFastAppend().appendFile(file(spec, "tenant=1", 7)).appendFile(file(spec, "tenant=2", 9000))
                .commit();
        assertNotNull(buildNow("evolved", table));
        IcebergTable icebergTable = icebergTable(table, "evolved", Set.of("tenant"));
        // the IN list is decided everywhere it can be, but the old partition keeps it unknown: not applied at all,
        // not even to drop tenant 2
        ScalarOperator in = new InPredicateOperator(false, TENANT, ConstantOperator.createInt(1),
                ConstantOperator.createInt(3));
        Statistics statistics = count(icebergTable, in);
        assertEquals(9107, statistics.getOutputRowCount());
        assertEquals(List.of(), statistics.getAppliedConjuncts());
    }

    @Test
    public void testPartlyKeptDayIsInterpolatedAndRangesOfOneColumnTogether() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).day("ts").build();
        org.apache.iceberg.Table table = create("day", spec);
        DataFile first = dayFile(spec, "2026-12-01", 10, "2026-12-01T00:00:00", "2026-12-02T00:00:00");
        DataFile last = dayFile(spec, "2026-12-02", 1000, "2026-12-02T00:00:00", "2026-12-03T00:00:00");
        table.newFastAppend().appendFile(first).appendFile(last).commit();
        // a deletion vector of a live file is subtracted
        table.newRowDelta().addDeletes(dv(spec, "ts_day=2026-12-02", last, 200)).commit();
        assertNotNull(buildNow("day", table));
        IcebergTable icebergTable = icebergTable(table, "day", Set.of("ts"));

        ScalarOperator from = ts(BinaryType.GE, "2026-12-02T06:00:00");
        Statistics statistics = count(icebergTable, from);
        // three quarters of the 800 live rows of the last day
        assertEquals(600, statistics.getOutputRowCount());
        assertEquals(List.of(from), statistics.getAppliedConjuncts());
        assertEquals(List.of(from), statistics.getEstimatedConjuncts());

        // two ranges keeping the same day in part keep their overlap, not the product of their shares
        ScalarOperator to = ts(BinaryType.LT, "2026-12-02T18:00:00");
        Statistics between = count(icebergTable, Utils.compoundAnd(from, to));
        assertEquals(400, between.getOutputRowCount());
        assertEquals(2, between.getAppliedConjuncts().size());

        // aligned with the day: exact
        ScalarOperator aligned = ts(BinaryType.GE, "2026-12-02T00:00:00");
        Statistics exact = count(icebergTable, aligned);
        assertEquals(800, exact.getOutputRowCount());
        assertEquals(List.of(), exact.getEstimatedConjuncts());
    }

    @Test
    public void testDeletionVectorOfARemovedFileAndOtherDeletes() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = create("deletes", spec);
        DataFile kept = file(spec, "tenant=1", 7);
        table.newFastAppend().appendFile(kept).commit();
        DataFile gone = file(spec, "tenant=1", 13);
        table.newRowDelta().addDeletes(dv(spec, "tenant=1", kept, 2)).addDeletes(dv(spec, "tenant=1", gone, 5))
                .commit();
        IcebergPartitionSummary summary = buildNow("deletes", table);
        assertEquals(0, summary.unsubtractedDeleteFiles);
        assertEquals(5, count(icebergTable(table, "deletes", Set.of("tenant")), tenant(BinaryType.EQ, 1))
                .getOutputRowCount());
    }

    @Test
    public void testCountIsReusedByPredicateAndDroppedWithTheSnapshot() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = create("reuse", spec);
        table.newFastAppend().appendFile(file(spec, "tenant=1", 7)).appendFile(file(spec, "tenant=2", 9)).commit();
        IcebergPartitionSummary summary = buildNow("reuse", table);
        IcebergTable icebergTable = icebergTable(table, "reuse", Set.of("tenant"));
        count(icebergTable, tenant(BinaryType.EQ, 1));
        IcebergMetadataCount.Count first = summary.counts.values().iterator().next();
        // another scan of the same predicate (other column references) reuses the count
        ColumnRefOperator other = new ColumnRefOperator(7, IntegerType.INT, "tenant", true);
        ScanStatsRequest request = new ScanStatsRequest(OptimizerFactory.mockContext(new ColumnRefFactory()),
                "catalog", icebergTable, Map.of(other, new Column("tenant", IntegerType.INT)), List.of(),
                new BinaryPredicateOperator(BinaryType.EQ, other, ConstantOperator.createInt(1)), -1,
                TvrTableSnapshot.of(Optional.of(table.currentSnapshot().snapshotId())));
        assertEquals(7, IcebergMetadataCount.count(request, icebergTable, new IcebergStatisticProvider(), store)
                .getOutputRowCount());
        assertEquals(1, summary.counts.size());
        assertSame(first, summary.counts.values().iterator().next());

        // a new snapshot is not served by the old summary
        table.newFastAppend().appendFile(file(spec, "tenant=1", 100)).commit();
        assertNull(store.published(IcebergPartitionSummary.tableKey("reuse"), table.currentSnapshot().snapshotId()));
    }

    @Test
    public void testIncrementalBuildMatchesAFullBuild() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = create("incremental", spec);
        table.newFastAppend().appendFile(file(spec, "tenant=1", 7)).commit();
        IcebergPartitionSummary previous = buildNow("incremental", table);
        table.newFastAppend().appendFile(file(spec, "tenant=1", 3)).appendFile(file(spec, "tenant=2", 9)).commit();
        IcebergPartitionSummary extended = IcebergPartitionSummary.build(table, table.currentSnapshot(), previous,
                true, Long.MAX_VALUE, Long.MAX_VALUE, () -> false);
        IcebergPartitionSummary full = IcebergPartitionSummary.build(table, table.currentSnapshot(), null, false,
                Long.MAX_VALUE, Long.MAX_VALUE, () -> false);
        assertEquals(full.partitionCount, extended.partitionCount);
        full.partitions.get(spec.specId()).forEach((key, counts) -> {
            IcebergPartitionSummary.Counts other = extended.partitions.get(spec.specId()).get(key);
            assertEquals(counts.rows, other.rows);
            assertEquals(counts.files, other.files);
        });
        // the previous summary is left as it was
        assertEquals(7, previous.partitions.get(spec.specId()).values().iterator().next().rows);
    }

    private IcebergPartitionSummary buildWithin(long maxPartitions, String uuid, org.apache.iceberg.Table table) {
        long limit = Config.connector_metadata_summary_max_partitions_per_table;
        try {
            Config.connector_metadata_summary_max_partitions_per_table = maxPartitions;
            return buildNow(uuid, table);
        } finally {
            Config.connector_metadata_summary_max_partitions_per_table = limit;
        }
    }

    // partitions tenant=0 .. tenants-1 of 10 rows, several files to a manifest
    private org.apache.iceberg.Table tenants(String name, PartitionSpec spec, int tenants, int manifests) {
        org.apache.iceberg.Table table = create(name, spec);
        for (int m = 0; m < manifests; m++) {
            org.apache.iceberg.AppendFiles append = table.newFastAppend();
            for (int tenant = m; tenant < tenants; tenant += manifests) {
                append.appendFile(file(spec, "tenant=" + tenant, 10));
            }
            append.commit();
        }
        return table;
    }

    @Test
    public void testPartitionsPastTheLimitAreFolded() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = tenants("folded", spec, 100, 3);
        IcebergPartitionSummary summary = buildWithin(10, "folded", table);
        assertEquals(10, summary.partitionCount);
        assertEquals(90, summary.foldedRanges.get(spec.specId()).size());
        IcebergTable icebergTable = icebergTable(table, "folded", Set.of("tenant"));
        assertEquals(1000, count(icebergTable, null).getOutputRowCount(), 0.001);
        // the kept ones, and folded ones a value a range: exact
        for (ScalarOperator predicate : List.of(tenant(BinaryType.GE, 95), tenant(BinaryType.LT, 5),
                new InPredicateOperator(TENANT, ConstantOperator.createInt(3), ConstantOperator.createInt(50),
                        ConstantOperator.createInt(91), ConstantOperator.createInt(92), ConstantOperator.createInt(93)))) {
            Statistics statistics = count(icebergTable, predicate);
            assertEquals(50, statistics.getOutputRowCount(), 0.001);
            assertEquals(List.of(predicate), statistics.getAppliedConjuncts());
            assertTrue(statistics.getEstimatedConjuncts().isEmpty());
        }
        assertEquals(5, count(icebergTable, tenant(BinaryType.GE, 95)).getVersionDistinctValues().get(TENANT).ndv(), 0.1);
        // the values of the folded ones are not known
        assertTrue(count(icebergTable, tenant(BinaryType.LT, 5)).getVersionDistinctValues().isEmpty());
        assertThrows(ConnectorMetadataSummary.TooLargeException.class, () -> IcebergPartitionSummary.build(table,
                table.currentSnapshot(), null, false, 0, 1L << 20, () -> false));
    }

    @Test
    public void testFoldedRangesOfSeveralValues() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = tenants("ranges", spec, 5000, 2);
        IcebergPartitionSummary summary = buildWithin(2000, "ranges", table);
        List<FoldedPartitions.Range<Object>> ranges = summary.foldedRanges.get(spec.specId());
        assertTrue(ranges.size() <= FoldedPartitions.MAX_RANGES);
        IcebergTable icebergTable = icebergTable(table, "ranges", Set.of("tenant"));
        for (int end = 1000; end < 1010; end++) {
            assertEquals(10 * end, count(icebergTable, tenant(BinaryType.LT, end)).getOutputRowCount(), 200);
            assertEquals(10 * (5000 - end), count(icebergTable, tenant(BinaryType.GE, end)).getOutputRowCount(), 200);
        }
        FoldedPartitions.Range<Object> range = ranges.stream().filter(r -> !r.isOneValue()).findFirst().orElseThrow();
        int least = (Integer) range.least();
        Statistics statistics = count(icebergTable, tenant(BinaryType.EQ, least));
        assertEquals(10, statistics.getOutputRowCount(), 0.001);
        assertEquals(1, statistics.getEstimatedConjuncts().size());
        // the constants of every range, unordered, and some of no partition
        List<ScalarOperator> in = new ArrayList<>(List.of(TENANT, ConstantOperator.createInt(-5)));
        for (int i = 299; i >= 0; i--) {
            in.add(ConstantOperator.createInt(i * 10));
        }
        in.add(ConstantOperator.createInt(9000));
        assertEquals(3000, count(icebergTable, new InPredicateOperator(false, in)).getOutputRowCount(), 0.001);
        // NOT IN is left to the optimizer, as without folded partitions
        assertTrue(count(icebergTable, new InPredicateOperator(true, TENANT, ConstantOperator.createInt(least)))
                .getAppliedConjuncts().isEmpty());
        assertEquals(1, count(icebergTable, new IsNullPredicateOperator(TENANT)).getOutputRowCount(), 0.001);
        assertEquals(50_000, count(icebergTable, new IsNullPredicateOperator(true, TENANT)).getOutputRowCount(), 0.001);
    }

    @Test
    public void testFoldedDays() {
        // the bucket does not keep the order of its column: folded by the day, and a condition on it left undecided
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).bucket("tenant", 4).day("ts").build();
        org.apache.iceberg.Table table = create("days", spec);
        org.apache.iceberg.AppendFiles append = table.newFastAppend();
        for (int day = 1; day <= 20; day++) {
            append.appendFile(file(spec, String.format("tenant_bucket=%d/ts_day=2024-01-%02d", day % 4, day), 10));
        }
        append.commit();
        buildWithin(5, "days", table);
        IcebergTable icebergTable = icebergTable(table, "days", Set.of("tenant", "ts"));
        Statistics statistics = count(icebergTable, ts(BinaryType.LT, "2024-01-11T00:00:00"));
        assertEquals(100, statistics.getOutputRowCount(), 0.001);
        assertTrue(statistics.getEstimatedConjuncts().isEmpty());
        // half of a day kept in part
        statistics = count(icebergTable, ts(BinaryType.LT, "2024-01-11T18:00:00"));
        assertEquals(105, statistics.getOutputRowCount(), 0.001);
        assertEquals(1, statistics.getEstimatedConjuncts().size());
        ScalarOperator latest = ts(BinaryType.LT, "2024-01-11T00:00:00");
        statistics = count(icebergTable, Utils.compoundAnd(latest, tenant(BinaryType.EQ, 1)));
        assertEquals(100, statistics.getOutputRowCount(), 0.001);
        assertEquals(List.of(latest), statistics.getAppliedConjuncts());
    }

    @Test
    public void testFoldedStringDates() {
        // 3000 days from 2020-01-01: past the ranges of one value
        LocalDateTime first = LocalDateTime.parse("2020-01-01T00:00:00");
        for (String format : List.of("yyyy-MM-dd", "yyyyMMdd", "yyyy-M-d")) {
            PartitionSpec spec = PartitionSpec.builderFor(STRING_DATE_SCHEMA).identity("dt").build();
            String name = "foldedDates" + format;
            org.apache.iceberg.Table table = new HadoopTables(new Configuration()).create(STRING_DATE_SCHEMA, spec,
                    Map.of("format-version", "3"), tempDir.resolve(name).toString());
            org.apache.iceberg.AppendFiles append = table.newFastAppend();
            java.time.format.DateTimeFormatter formatter = java.time.format.DateTimeFormatter.ofPattern(format);
            for (int day = 0; day < 3000; day++) {
                append.appendFile(file(spec, "dt=" + formatter.format(first.plusDays(day)), 10));
            }
            append.commit();
            IcebergPartitionSummary summary = buildWithin(100, name, table);
            assertTrue(summary.foldedRanges.get(spec.specId()).stream().anyMatch(range -> !range.isOneValue()));
            Statistics statistics = count(icebergTable(table, name, Set.of("dt")), dt(BinaryType.LT, "2024-07-01"));
            if (format.equals("yyyy-M-d")) {
                // not ordered as the dates are: left to the optimizer
                assertTrue(statistics.getAppliedConjuncts().isEmpty());
                assertEquals(30_000, statistics.getOutputRowCount(), 0.001);
            } else {
                assertEquals(1, statistics.getAppliedConjuncts().size());
                assertEquals(16_430, statistics.getOutputRowCount(), 40);
            }
        }
        assertFalse(IcebergStringDateConjunct.sameSortableFormat("2024-1-31", "2024-2-01"));
        assertFalse(IcebergStringDateConjunct.sameSortableFormat("2024-01-31", "20240131"));
        assertTrue(IcebergStringDateConjunct.sameSortableFormat("2024-01-31 00:00:00", "2024-02-01 12:00:00"));
    }

    @Test
    public void testFoldedAcrossSpecsAndAppends() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = tenants("evolved", spec, 8, 1);
        table.updateSpec().removeField("tenant").addField(
                org.apache.iceberg.expressions.Expressions.day("ts")).commit();
        PartitionSpec days = table.spec();
        org.apache.iceberg.AppendFiles append = table.newFastAppend();
        for (int day = 1; day <= 4; day++) {
            append.appendFile(file(days, "ts_day=2024-01-0" + day, 100));
        }
        append.commit();
        // the later spec's are kept first
        IcebergPartitionSummary first = buildWithin(3, "evolved", table);
        assertEquals(3, first.partitions.get(days.specId()).size());
        assertEquals(0, first.partitions.get(spec.specId()).size());
        assertEquals(8, first.foldedRanges.get(spec.specId()).size());
        assertEquals(1, first.foldedRanges.get(days.specId()).size());

        // an append to folded and to kept partitions, and a new one: the summary is extended as a full build
        table.newFastAppend().appendFile(file(days, "ts_day=2024-01-01", 1)).appendFile(
                file(days, "ts_day=2024-01-04", 2)).appendFile(file(days, "ts_day=2024-01-05", 3)).commit();
        IcebergPartitionSummary extended = IcebergPartitionSummary.build(table, table.currentSnapshot(), first, true, 3,
                1L << 20, () -> false);
        IcebergPartitionSummary full = IcebergPartitionSummary.build(table, table.currentSnapshot(), null, false, 3,
                1L << 20, () -> false);
        assertEquals(full.foldedRanges, extended.foldedRanges);
        assertEquals(full.partitions.get(days.specId()).keySet(), extended.partitions.get(days.specId()).keySet());
        assertEquals(2, extended.foldedRanges.get(days.specId()).size());
        assertEquals(1, first.foldedRanges.get(days.specId()).size());
        // under a greater limit there is room for the folded ones again
        assertEquals(13, IcebergPartitionSummary.build(table, table.currentSnapshot(), first, true, 100, 1L << 20,
                () -> false).partitionCount);
    }

    @Test
    public void testDeletedRowsAreNotFolded() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = create("foldeddvs", spec);
        DataFile first = file(spec, "tenant=1", 7);
        DataFile second = file(spec, "tenant=2", 9);
        table.newFastAppend().appendFile(first).appendFile(second).appendFile(file(spec, "tenant=3", 5))
                .appendFile(file(spec, "tenant=4", 5)).commit();
        table.newRowDelta().addDeletes(dv(spec, "tenant=1", first, 3)).addDeletes(dv(spec, "tenant=2", second, 9))
                .commit();
        IcebergPartitionSummary summary = buildWithin(2, "foldeddvs", table);
        assertEquals(1, summary.foldedRanges.get(spec.specId()).size());
        assertEquals(4, summary.foldedRanges.get(spec.specId()).get(0).rows(), 0.001);
    }

    @Test
    public void testKeysOfStringLiteralsHoldingTheDelimitersDiffer() {
        Expression first = org.apache.iceberg.expressions.Expressions.in("p", "a", "b\", \"c");
        Expression second = org.apache.iceberg.expressions.Expressions.in("p", "a\", \"b", "c");
        assertEquals(first.toString(), second.toString());
        assertNotEquals(IcebergMetadataCount.key(first), IcebergMetadataCount.key(second));
        assertEquals(IcebergMetadataCount.key(first),
                IcebergMetadataCount.key(org.apache.iceberg.expressions.Expressions.in("p", "a", "b\", \"c")));
    }

    @Test
    public void testManifestCountKeepsToThePlanningBudget() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = create("manifests", spec);
        // 130 manifests
        for (int i = 0; i < 130; i++) {
            table.newFastAppend().appendFile(file(spec, "tenant=" + (i % 2), 1)).commit();
        }
        IcebergTable icebergTable = icebergTable(table, "manifests", Set.of("tenant"));
        List<IcebergMetadataCount.Candidate> candidates = IcebergMetadataCount.candidates(
                request(icebergTable, tenant(BinaryType.EQ, 1)), icebergTable);
        IcebergMetadataCount.Count within = IcebergMetadataCount.countManifests(icebergTable,
                table.currentSnapshot(), candidates, 100);
        assertEquals(65, within.rows());
        assertEquals(1, within.applied().size());
        // over a budget of 1 ms (four conjuncts, about 2 ms predicted): the conjuncts are left to the optimizer and
        // the whole snapshot is counted
        IcebergMetadataCount.Count limited = IcebergMetadataCount.countManifests(icebergTable,
                table.currentSnapshot(), List.of(candidates.get(0), candidates.get(0), candidates.get(0),
                        candidates.get(0)), 1);
        assertEquals(130, limited.rows());
        assertEquals(Set.of(), limited.applied());
    }

    @Test
    public void testManifestCountLimitedByTheBudgetIsNotReusedUnderALargerOne() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = create("rebudget", spec);
        for (int i = 0; i < 130; i++) {
            table.newFastAppend().appendFile(file(spec, "tenant=" + (i % 2), 1)).commit();
        }
        long historical = table.currentSnapshot().snapshotId();
        // a later snapshot: the one read is historical, so no summary is built for it
        table.newFastAppend().appendFile(file(spec, "tenant=1", 1)).commit();
        IcebergTable icebergTable = icebergTable(table, "rebudget", Set.of("tenant"));
        ScalarOperator predicate = Utils.compoundAnd(tenant(BinaryType.EQ, 1), tenant(BinaryType.GE, 0),
                tenant(BinaryType.LE, 1), tenant(BinaryType.LT, 2));
        long budget = Config.iceberg_scan_stats_planning_budget_ms;
        try {
            Config.iceberg_scan_stats_planning_budget_ms = 1;
            Statistics limited = IcebergMetadataCount.count(request(icebergTable, predicate, historical),
                    icebergTable, new IcebergStatisticProvider(), store);
            assertEquals(130, limited.getOutputRowCount(), 0.001);
            assertTrue(limited.getAppliedConjuncts().isEmpty());
            Config.iceberg_scan_stats_planning_budget_ms = -1;
            Statistics unlimited = IcebergMetadataCount.count(request(icebergTable, predicate, historical),
                    icebergTable, new IcebergStatisticProvider(), store);
            assertEquals(65, unlimited.getOutputRowCount(), 0.001);
            assertTrue(unlimited.getAppliedConjuncts().contains(tenant(BinaryType.EQ, 1)));
        } finally {
            Config.iceberg_scan_stats_planning_budget_ms = budget;
        }
    }

    @Test
    public void testManifestCountWeighsEachValueOfAnInList() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = create("inlist", spec);
        for (int i = 0; i < 130; i++) {
            table.newFastAppend().appendFile(file(spec, "tenant=" + (i % 2), 1)).commit();
        }
        IcebergTable icebergTable = icebergTable(table, "inlist", Set.of("tenant"));
        List<ScalarOperator> values = new java.util.ArrayList<>();
        values.add(TENANT);
        for (int v = 0; v < 1000; v++) {
            values.add(ConstantOperator.createInt(v + 1));
        }
        List<IcebergMetadataCount.Candidate> candidates = IcebergMetadataCount.candidates(
                request(icebergTable, new InPredicateOperator(false, values)), icebergTable);
        // 130 manifests and 1000 values, about 520 ms predicted: over a budget of 100 ms
        IcebergMetadataCount.Count limited = IcebergMetadataCount.countManifests(icebergTable,
                table.currentSnapshot(), candidates, 100);
        assertEquals(130, limited.rows());
        assertEquals(Set.of(), limited.applied());
        IcebergMetadataCount.Count unlimited = IcebergMetadataCount.countManifests(icebergTable,
                table.currentSnapshot(), candidates, -1);
        assertEquals(65, unlimited.rows());
        assertEquals(1, unlimited.applied().size());
    }

    @Test
    public void testManifestWithoutRowOrFileCountsIsNotCountedAsEmpty() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = create("inline", spec);
        table.newFastAppend().appendFile(file(spec, "tenant=1", 7)).commit();
        IcebergTable icebergTable = icebergTable(table, "inline", Set.of("tenant"));
        // a manifest listed inline by an old v1 snapshot: no row and no file counts
        org.apache.iceberg.ManifestFile unknown = mock(org.apache.iceberg.ManifestFile.class);
        // Mockito answers 0 for a boxed number: the nulls are set
        when(unknown.addedRowsCount()).thenReturn(null);
        when(unknown.existingRowsCount()).thenReturn(null);
        when(unknown.addedFilesCount()).thenReturn(null);
        when(unknown.existingFilesCount()).thenReturn(null);
        org.apache.iceberg.Snapshot snapshot = mock(org.apache.iceberg.Snapshot.class);
        when(snapshot.dataManifests(org.mockito.ArgumentMatchers.any())).thenReturn(List.of(unknown));
        assertNull(IcebergMetadataCount.countManifests(icebergTable, snapshot, List.of(), -1));
        // no rows of a kind its file count says has no files: zero rows
        org.apache.iceberg.ManifestFile empty = mock(org.apache.iceberg.ManifestFile.class);
        when(empty.addedRowsCount()).thenReturn(null);
        when(empty.existingRowsCount()).thenReturn(null);
        when(empty.addedFilesCount()).thenReturn(0);
        when(empty.existingFilesCount()).thenReturn(0);
        when(snapshot.dataManifests(org.mockito.ArgumentMatchers.any())).thenReturn(List.of(empty));
        assertEquals(0, IcebergMetadataCount.countManifests(icebergTable, snapshot, List.of(), -1).rows());
    }

    @Test
    public void testEachEstimateOfAQueryKeepsItsTrace() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = create("traced", spec);
        table.newFastAppend().appendFile(file(spec, "tenant=1", 7)).appendFile(file(spec, "tenant=2", 9)).commit();
        IcebergTable icebergTable = icebergTable(table, "traced", Set.of("tenant"));
        com.starrocks.common.profile.Tracers.register();
        com.starrocks.common.profile.Tracers.init(com.starrocks.common.profile.Tracers.Mode.VARS,
                com.starrocks.common.profile.Tracers.Module.EXTERNAL, false, false);
        try {
            IcebergMetadataCount.count(request(icebergTable, tenant(BinaryType.EQ, 1)).withEstimateId(1),
                    icebergTable, new IcebergStatisticProvider(), store);
            IcebergMetadataCount.count(request(icebergTable, tenant(BinaryType.EQ, 2)).withEstimateId(2),
                    icebergTable, new IcebergStatisticProvider(), store);
            String vars = com.starrocks.common.profile.Tracers.printVars();
            assertTrue(vars.contains("ICEBERG.metadataCount.1"), vars);
            assertTrue(vars.contains("ICEBERG.metadataCount.2"), vars);
        } finally {
            com.starrocks.common.profile.Tracers.close();
        }
    }

    @Test
    public void testDeletionVectorsCountAgainstThePartitionLimit() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = create("dvs", spec);
        DataFile first = file(spec, "tenant=1", 7);
        DataFile second = file(spec, "tenant=1", 9);
        table.newFastAppend().appendFile(first).appendFile(second).commit();
        table.newRowDelta().addDeletes(dv(spec, "tenant=1", first, 1)).addDeletes(dv(spec, "tenant=1", second, 2))
                .commit();
        long limit = Config.connector_metadata_summary_max_partitions_per_table;
        try {
            Config.connector_metadata_summary_max_partitions_per_table = 1;
            assertNull(buildNow("dvs", table));
            Config.connector_metadata_summary_max_partitions_per_table = 2;
            assertEquals(13, buildNow("dvs", table).liveCounts[0].liveRows());
        } finally {
            Config.connector_metadata_summary_max_partitions_per_table = limit;
        }
    }

    @Test
    public void testZeroBudgetRequestsNoSummary() throws InterruptedException {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = create("zero", spec);
        table.newFastAppend().appendFile(file(spec, "tenant=1", 7)).commit();
        IcebergTable icebergTable = icebergTable(table, "zero", Set.of("tenant"));
        String tableKey = IcebergPartitionSummary.tableKey("zero");
        long snapshotId = table.currentSnapshot().snapshotId();
        long budget = Config.iceberg_scan_stats_planning_budget_ms;
        try {
            Config.iceberg_scan_stats_planning_budget_ms = 0;
            assertEquals(Statistics.RowCountGranularity.MANIFEST,
                    count(icebergTable, tenant(BinaryType.EQ, 1)).getRowCountGranularity());
            store.awaitBuilds(10_000);
            assertNull(store.published(tableKey, snapshotId));
            Config.iceberg_scan_stats_planning_budget_ms = 100;
            count(icebergTable, tenant(BinaryType.EQ, 1));
            store.awaitBuilds(10_000);
            assertNotNull(store.published(tableKey, snapshotId));
        } finally {
            Config.iceberg_scan_stats_planning_budget_ms = budget;
        }
    }

    @Test
    public void testCountLargerThanTheReserveIsNotKept() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = create("oversized", spec);
        table.newFastAppend().appendFile(file(spec, "tenant=1", 7)).commit();
        IcebergPartitionSummary summary = buildNow("oversized", table);
        IcebergTable icebergTable = icebergTable(table, "oversized", Set.of("tenant"));
        count(icebergTable, tenant(BinaryType.EQ, 1));
        assertEquals(1, summary.counts.size());
        long kept = summary.countBytes.get();
        // four IN lists of 1000 distinct values each: one count key larger than the whole reserve
        List<ScalarOperator> lists = new java.util.ArrayList<>();
        for (int l = 0; l < 4; l++) {
            List<ScalarOperator> values = new java.util.ArrayList<>();
            values.add(TENANT);
            for (int v = 0; v < 1000; v++) {
                values.add(ConstantOperator.createInt(1_000_000_000 + l * 1000 + v));
            }
            lists.add(new InPredicateOperator(false, values));
        }
        assertEquals(Statistics.RowCountGranularity.PARTITION,
                count(icebergTable, Utils.compoundAnd(lists)).getRowCountGranularity());
        // the large count is not kept, and the one already cached is not cleared for it
        assertEquals(1, summary.counts.size());
        assertEquals(kept, summary.countBytes.get());
    }

    @Test
    public void testCountsOfOneSummaryKeepWithinItsReserve() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = create("reserve", spec);
        table.newFastAppend().appendFile(file(spec, "tenant=1", 7)).commit();
        IcebergPartitionSummary summary = buildNow("reserve", table);
        IcebergTable icebergTable = icebergTable(table, "reserve", Set.of("tenant"));
        long built = summary.estimatedBytes();
        assertEquals(IcebergPartitionSummary.maxCountBytes(0), summary.maxCountBytes);
        for (int i = 0; i < 2000; i++) {
            count(icebergTable, tenant(BinaryType.EQ, i));
            assertTrue(summary.countBytes.get() <= summary.maxCountBytes);
        }
        assertTrue(summary.counts.size() < 2000);
        assertEquals(built, summary.estimatedBytes());
        assertEquals(64L << 10, IcebergPartitionSummary.maxCountBytes(1));
        assertEquals(1L << 20, IcebergPartitionSummary.maxCountBytes(4L << 20));
        assertEquals(4L << 20, IcebergPartitionSummary.maxCountBytes(1L << 30));
    }

    @Test
    public void testBuildPastItsByteBudgetStops() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = create("bytes", spec);
        table.newFastAppend().appendFile(file(spec, "tenant=1", 7)).appendFile(file(spec, "tenant=2", 9)).commit();
        assertThrows(ConnectorMetadataSummary.TooLargeException.class, () -> IcebergPartitionSummary.build(table,
                table.currentSnapshot(), null, false, Long.MAX_VALUE, 100, () -> false));
        assertEquals(2, IcebergPartitionSummary.build(table, table.currentSnapshot(), null, false, Long.MAX_VALUE,
                1L << 20, () -> false).partitionCount);
    }

    @Test
    public void testPartitionsAreFoldedToFitTheByteBudget() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = tenants("foldbytes", spec, 3900, 2);
        // the least budget the 3900 partitions fit
        long fits = 1L << 24;
        for (long step = fits / 2; step > 1000; step /= 2) {
            fits -= buildFits(table, 3900, fits - step) ? step : 0;
        }
        assertTrue(buildFits(table, 2000, fits));
        long budget = fits * 9 / 10;
        assertFalse(buildFits(table, 3900, budget));
        IcebergPartitionSummary summary = IcebergPartitionSummary.build(table, table.currentSnapshot(), null, false,
                2000, budget, () -> false);
        assertEquals(2000, summary.partitionCount);
        assertEquals(19_000, summary.foldedRanges.get(spec.specId()).stream()
                .mapToDouble(FoldedPartitions.Range::rows).sum(), 0.001);
        // also less than a quarter over the limit
        assertFalse(buildFits(table, 3900, fits * 97 / 100));
        assertTrue(buildFits(table, 3300, fits * 97 / 100));
        assertFalse(buildFits(table, 2000, fits / 4));
    }

    private static boolean buildFits(org.apache.iceberg.Table table, long maxPartitions, long maxBytes) {
        try {
            IcebergPartitionSummary.build(table, table.currentSnapshot(), null, false, maxPartitions, maxBytes,
                    () -> false);
            return true;
        } catch (ConnectorMetadataSummary.TooLargeException e) {
            return false;
        }
    }

    // A build is not started over more file entries than the manifest list counts as allowed; an append extending the
    // published summary counts only the manifests it reads
    @Test
    public void testBuildOverTooManyFilesIsNotStarted() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = create("files", spec);
        table.newFastAppend().appendFile(file(spec, "tenant=1", 7)).appendFile(file(spec, "tenant=2", 9)).commit();
        IcebergPartitionSummary previous = IcebergPartitionSummary.build(table, table.currentSnapshot(), null, false,
                Long.MAX_VALUE, Long.MAX_VALUE, () -> false);
        table.newFastAppend().appendFile(file(spec, "tenant=3", 5)).commit();
        long maxFiles = Config.connector_metadata_summary_max_data_files_per_build;
        try {
            Config.connector_metadata_summary_max_data_files_per_build = 2;
            assertThrows(ConnectorMetadataSummary.TooLargeException.class, () -> IcebergPartitionSummary.build(table,
                    table.currentSnapshot(), null, false, Long.MAX_VALUE, Long.MAX_VALUE, () -> false));
            assertEquals(3, IcebergPartitionSummary.build(table, table.currentSnapshot(), previous, true,
                    Long.MAX_VALUE, Long.MAX_VALUE, () -> false).partitionCount);
        } finally {
            Config.connector_metadata_summary_max_data_files_per_build = maxFiles;
        }
    }

    // Over the file limit on a v1 table the build stops as a file-limit failure (an old v1 manifest list may not count
    // the files, the build is then bounded as it reads them), and the limit counts exactly the entries read
    @Test
    public void testV1TableBoundedByFiles() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = new HadoopTables(new Configuration()).create(SCHEMA, spec,
                Map.of("format-version", "1"), tempDir.resolve("v1files").toString());
        table.newFastAppend().appendFile(file(spec, "tenant=1", 7)).appendFile(file(spec, "tenant=2", 9))
                .appendFile(file(spec, "tenant=3", 5)).commit();
        long maxFiles = Config.connector_metadata_summary_max_data_files_per_build;
        try {
            Config.connector_metadata_summary_max_data_files_per_build = 2;
            ConnectorMetadataSummary.TooLargeException e = assertThrows(
                    ConnectorMetadataSummary.TooLargeException.class, () -> IcebergPartitionSummary.build(table,
                            table.currentSnapshot(), null, false, Long.MAX_VALUE, Long.MAX_VALUE, () -> false));
            assertTrue(e.overFileLimit());
            Config.connector_metadata_summary_max_data_files_per_build = 3;
            assertEquals(3, IcebergPartitionSummary.build(table, table.currentSnapshot(), null, false,
                    Long.MAX_VALUE, Long.MAX_VALUE, () -> false).partitionCount);
        } finally {
            Config.connector_metadata_summary_max_data_files_per_build = maxFiles;
        }
    }

    @Test
    public void testBuildChargesPartitionsLikeTheSummaryItBuilds() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").day("ts").build();
        org.apache.iceberg.Table table = create("charge", spec);
        org.apache.iceberg.AppendFiles append = table.newFastAppend();
        for (int tenant = 0; tenant < 500; tenant++) {
            append.appendFile(file(spec, "tenant=" + tenant + "/ts_day=2026-12-01", 3));
        }
        append.commit();
        IcebergPartitionSummary built = IcebergPartitionSummary.build(table, table.currentSnapshot(), null, false,
                Long.MAX_VALUE, Long.MAX_VALUE, () -> false);
        assertEquals(500, built.partitionCount);
        // the shared partition type is no heap of a partition: charged per partition, the build would stop
        // long before the summary it builds reaches its budget
        assertEquals(500, IcebergPartitionSummary.build(table, table.currentSnapshot(), null, false, Long.MAX_VALUE,
                2 * built.estimatedBytes, () -> false).partitionCount);
    }

    @Test
    public void testBuildChargesEachKeyForItsOwnValues() {
        Schema schema = new Schema(Types.NestedField.optional(1, "name", Types.StringType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("name").build();
        org.apache.iceberg.Table table = new HadoopTables(new Configuration()).create(schema, spec,
                Map.of("format-version", "3"), tempDir.resolve("skewed").toString());
        org.apache.iceberg.AppendFiles append = table.newFastAppend();
        // a short key first, then long ones, all in one manifest
        append.appendFile(file(spec, "name=a", 3));
        String longValue = "x".repeat(10_000);
        for (int i = 0; i < 20; i++) {
            append.appendFile(file(spec, "name=" + longValue + i, 3));
        }
        append.commit();
        IcebergPartitionSummary built = IcebergPartitionSummary.build(table, table.currentSnapshot(), null, false,
                Long.MAX_VALUE, Long.MAX_VALUE, () -> false);
        assertEquals(21, built.partitionCount);
        // charged by the first key alone, the build would hold the long keys far past the budget; charged per key,
        // it stops on its memory budget
        assertThrows(
                ConnectorMetadataSummary.TooLargeException.class,
                () -> IcebergPartitionSummary.build(table, table.currentSnapshot(), null, false, Long.MAX_VALUE,
                        built.estimatedBytes / 2, () -> false));
    }

    private static StructLike structKey(Object value) {
        return new StructLike() {
            @Override
            public int size() {
                return 1;
            }

            @Override
            public <T> T get(int pos, Class<T> javaClass) {
                return javaClass.cast(value);
            }

            @Override
            public <T> void set(int pos, T value) {
                throw new UnsupportedOperationException();
            }
        };
    }

    @Test
    public void testBuildChargesAllocatedBoxedKeyValuesPerKey() {
        long[] fixed = {-1};
        long cached = IcebergPartitionSummary.valueBytes(structKey(1), fixed);
        // a value past the boxed cache owns a shell the first key's cached value cannot stand for
        long allocated = IcebergPartitionSummary.valueBytes(structKey(1000), fixed);
        assertTrue(allocated > cached, "allocated " + allocated + " vs cached " + cached);
    }

    @Test
    public void testBuildChargesVariableLengthBounds() {
        Schema schema = new Schema(Types.NestedField.optional(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "s", Types.StringType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).bucket("s", 4).build();
        org.apache.iceberg.Table table = new HadoopTables(new Configuration()).create(schema, spec,
                Map.of("format-version", "3"), tempDir.resolve("longbounds").toString());
        String lo = "a".repeat(5_000);
        String hi = "z".repeat(5_000);
        Map<Integer, java.nio.ByteBuffer> lower = Map.of(2,
                Conversions.toByteBuffer(Types.StringType.get(), lo));
        Map<Integer, java.nio.ByteBuffer> upper = Map.of(2,
                Conversions.toByteBuffer(Types.StringType.get(), hi));
        table.newFastAppend().appendFile(DataFiles.builder(spec)
                .withPath("/data/long.parquet").withFileSizeInBytes(100).withRecordCount(3)
                .withPartitionPath("s_bucket=0")
                .withMetrics(new Metrics(3L, null, null, Map.of(2, 0L), null, lower, upper)).build()).commit();
        IcebergPartitionSummary built = IcebergPartitionSummary.build(table, table.currentSnapshot(), null, false,
                Long.MAX_VALUE, Long.MAX_VALUE, () -> false);
        assertEquals(1, built.partitionCount);
        // the two long bounds hold about 20 KB: charging them stops a build budget that does not hold them
        assertThrows(ConnectorMetadataSummary.TooLargeException.class,
                () -> IcebergPartitionSummary.build(table, table.currentSnapshot(), null, false, Long.MAX_VALUE,
                        10_000, () -> false));
    }

    @Test
    public void testKeysOfBinaryLiteralsFollowTheirBytes() {
        Expression first = org.apache.iceberg.expressions.Expressions.equal("p",
                java.nio.ByteBuffer.wrap(new byte[] {1}));
        Expression second = org.apache.iceberg.expressions.Expressions.equal("p",
                java.nio.ByteBuffer.wrap(new byte[] {2}));
        assertNotEquals(IcebergMetadataCount.key(first), IcebergMetadataCount.key(second));
        assertEquals(IcebergMetadataCount.key(first), IcebergMetadataCount.key(
                org.apache.iceberg.expressions.Expressions.equal("p", java.nio.ByteBuffer.wrap(new byte[] {1}))));
    }

    @Test
    public void testIdentityNdvNotExactUnderUnsubtractedDeletes() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = create("posdel", spec);
        DataFile data = file(spec, "tenant=1", 7);
        table.newFastAppend().appendFile(data).appendFile(file(spec, "tenant=2", 9)).commit();
        IcebergTable icebergTable = icebergTable(table, "posdel", Set.of("tenant"));
        IcebergPartitionSummary clean = buildNow("posdel", table);
        List<IcebergMetadataCount.Candidate> all = IcebergMetadataCount.candidates(
                request(icebergTable, tenant(BinaryType.GE, 1)), icebergTable);
        assertEquals(Map.of(1, 2L), IcebergMetadataCount.countPartitions(clean, table.specs(), all, Long.MAX_VALUE)
                .identityNdv());
        // an equality delete file (not subtracted, unlike a deletion vector) may delete all rows of a value
        table.newRowDelta().addDeletes(FileMetadata.deleteFileBuilder(spec).ofEqualityDeletes(1)
                .withFormat(FileFormat.PARQUET).withPath("/data/eq-" + (files++) + ".parquet")
                .withPartitionPath("tenant=1").withRecordCount(7).withFileSizeInBytes(10).build()).commit();
        IcebergPartitionSummary withDeletes = buildNow("posdel", table);
        assertEquals(1, withDeletes.unsubtractedDeleteFiles);
        assertEquals(Map.of(), IcebergMetadataCount.countPartitions(withDeletes, table.specs(), all, Long.MAX_VALUE)
                .identityNdv());
    }
}
