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
import com.starrocks.connector.ConnectorProperties;
import com.starrocks.connector.ConnectorType;
import com.starrocks.connector.iceberg.cost.IcebergStatisticProvider;
import com.starrocks.connector.iceberg.procedure.IcebergProcedureRegistry;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.OptimizerFactory;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsDeadline;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsPlan;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsRequest;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.ResidualEvaluator;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class IcebergFileStatsSourceTest {
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.optional(1, "tenant", Types.IntegerType.get()),
            Types.NestedField.optional(2, "ts", Types.TimestampType.withoutZone()));

    @TempDir
    Path tempDir;

    private long previousBudget;

    // No limit: the manifests these tests write are not in any cache, so they are read from storage.
    @BeforeEach
    public void readManifestsFromStorage() {
        previousBudget = Config.external_scan_stats_planning_budget_ms;
        Config.external_scan_stats_planning_budget_ms = -1;
    }

    @AfterEach
    public void restoreBudget() {
        Config.external_scan_stats_planning_budget_ms = previousBudget;
    }

    private static ScanStatsPlan plan(ScanStatsRequest request, IcebergCatalog catalog) {
        return IcebergFileStatsSource.plan(request, IcebergFileStatsSource.ManifestEntries.of(catalog),
                new IcebergStatisticProvider());
    }

    private ScanStatsRequest request(org.apache.iceberg.Table nativeTable, long snapshotId) {
        IcebergTable table = mock(IcebergTable.class);
        when(table.getNativeTable()).thenReturn(nativeTable);
        when(table.getReadSchema()).thenAnswer(invocation -> nativeTable.schema());
        when(table.getCatalogDBName()).thenReturn("db1");
        when(table.getCatalogTableName()).thenReturn("t1");
        when(table.getPartitionSourceColumnNames()).thenReturn(Set.of("tenant"));
        when(table.getPartitionColumnNames()).thenReturn(List.of("tenant"));
        ColumnRefOperator ref = new ColumnRefOperator(1, IntegerType.INT, "tenant", true);
        ScalarOperator predicate = new BinaryPredicateOperator(BinaryType.EQ, ref, ConstantOperator.createInt(1));
        return new ScanStatsRequest(OptimizerFactory.mockContext(new ColumnRefFactory()), "catalog", table,
                Map.of(ref, new Column("tenant", IntegerType.INT)), List.of(), predicate, -1,
                TvrTableSnapshot.of(Optional.of(snapshotId)));
    }

    @Test
    public void testRealManifestProjectionAndSnapshotBinding() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = new HadoopTables(new Configuration()).create(SCHEMA, spec,
                Map.of("format-version", "2"), tempDir.resolve("table").toString());
        DataFile removed = file(spec, "tenant=1", 13);
        table.newFastAppend().appendFile(file(spec, "tenant=1", 7))
                .appendFile(file(spec, "tenant=2", 9000)).appendFile(removed).commit();
        long originalSnapshot = table.currentSnapshot().snapshotId();
        ScanStatsRequest original = request(table, originalSnapshot);
        IcebergCatalog catalog = mock(IcebergCatalog.class);
        ScanStatsPlan plan = plan(original, catalog);
        assertNotNull(plan);
        assertEquals(3, plan.work().coldEntries());
        ColumnRefOperator ref = original.columns().keySet().iterator().next();
        ScalarOperator or = com.starrocks.sql.optimizer.Utils.compoundOr(original.predicate(),
                new BinaryPredicateOperator(BinaryType.EQ, ref, ConstantOperator.createInt(2)));
        ScanStatsRequest compound = new ScanStatsRequest(original.session(), original.catalogName(), original.table(),
                original.columns(), original.partitionKeys(), or, -1, original.versionRange());
        assertNull(plan(compound, catalog));
        Statistics statistics = plan.collector().collect(ScanStatsDeadline.NONE, true);
        assertEquals(20, statistics.getOutputRowCount());
        assertEquals(List.of(original.predicate()), statistics.getAppliedConjuncts());
        assertEquals(Statistics.RowCountGranularity.PARTITION, statistics.getRowCountGranularity());

        table.newDelete().deleteFile(removed).commit();
        // A metadata delete leaves a deleted manifest entry, not a delete file.
        plan = plan(request(table, table.currentSnapshot().snapshotId()), catalog);
        assertNotNull(plan);
        assertEquals(3, plan.work().coldEntries());
        assertEquals(7, plan.collector().collect(ScanStatsDeadline.NONE, true).getOutputRowCount());
        assertEquals(20, plan(original, catalog).collector().collect(ScanStatsDeadline.NONE, true).getOutputRowCount());
        table.newRowDelta().addDeletes(FileMetadata.deleteFileBuilder(spec).ofPositionDeletes()
                .withPath("/data/delete.parquet").withPartitionPath("tenant=1")
                .withRecordCount(1).withFileSizeInBytes(10).build()).commit();
        // A position delete file is read with the snapshot but not subtracted: the count is an upper bound.
        plan = plan(request(table, table.currentSnapshot().snapshotId()), catalog);
        assertEquals(4, plan.work().coldEntries());
        assertEquals(7, plan.collector().collect(ScanStatsDeadline.NONE, true).getOutputRowCount());
    }

    @Test
    public void testCollectedStatisticsFollowTheScanStatsContract() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = new HadoopTables(new Configuration()).create(SCHEMA, spec,
                Map.of("format-version", "2"), tempDir.resolve("contract").toString());
        table.newFastAppend().appendFile(file(spec, "tenant=1", 7))
                .appendFile(file(spec, "tenant=2", 9000)).commit();
        ScanStatsRequest request = request(table, table.currentSnapshot().snapshotId());
        ScanStatsPlan plan = plan(request, mock(IcebergCatalog.class));
        assertNotNull(plan);
        Statistics statistics = plan.collector().collect(ScanStatsDeadline.NONE, true);
        assertNotNull(statistics);
        // the invariants every source of a scan estimate must keep
        assertTrue(Double.isFinite(statistics.getOutputRowCount()));
        assertTrue(statistics.getOutputRowCount() >= 0);
        assertTrue(statistics.hasReportedAppliedConjuncts());
        assertEquals(Statistics.RowCountGranularity.PARTITION, statistics.getRowCountGranularity());
        List<ScalarOperator> predicateConjuncts =
                com.starrocks.sql.optimizer.Utils.extractConjuncts(request.predicate());
        for (ScalarOperator applied : statistics.getAppliedConjuncts()) {
            assertTrue(predicateConjuncts.stream().anyMatch(conjunct -> conjunct == applied));
        }
        for (ScalarOperator estimated : statistics.getEstimatedConjuncts()) {
            assertTrue(statistics.getAppliedConjuncts().stream().anyMatch(conjunct -> conjunct == estimated));
        }
    }

    @Test
    public void testCatalogSwitchDisablesPartitionSource() {
        IcebergMetadata metadata = new IcebergMetadata("catalog", null, mock(IcebergCatalog.class), null,
                new IcebergCatalogProperties(Map.of("iceberg.catalog.type", "hive")),
                new ConnectorProperties(ConnectorType.ICEBERG,
                        Map.of(ConnectorProperties.ENABLE_GET_STATS_FROM_EXTERNAL_METADATA, "false")),
                new IcebergProcedureRegistry());
        org.apache.iceberg.Table table = mock(org.apache.iceberg.Table.class);
        assertNull(metadata.planFileStatistics(request(table, 1)));
        org.mockito.Mockito.verifyNoInteractions(table);
    }

    @Test
    public void testCachedManifestDoesNotOpenDataManifest() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = new HadoopTables(new Configuration()).create(SCHEMA, spec,
                Map.of("format-version", "2"), tempDir.resolve("cached").toString());
        DataFile a = file(spec, "tenant=1", 7);
        DataFile b = file(spec, "tenant=2", 9000);
        table.newFastAppend().appendFile(a).appendFile(b).commit();
        org.apache.iceberg.ManifestFile manifest = table.currentSnapshot().dataManifests(table.io()).get(0);
        CachingIcebergCatalog catalog = mock(CachingIcebergCatalog.class);
        when(catalog.cachedPartitionStatsFiles(manifest)).thenReturn(Set.of(a, b));
        ScanStatsPlan plan = plan(
                request(table, table.currentSnapshot().snapshotId()), catalog);
        // Remove only this test's own manifest: a cache hit must not try to read it.
        table.io().deleteFile(manifest.path());
        assertEquals(7, plan.collector().collect(ScanStatsDeadline.NONE, true).getOutputRowCount());
    }

    @Test
    public void testCachedFileOfAnotherSpecDeclines() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = new HadoopTables(new Configuration()).create(SCHEMA, spec,
                Map.of("format-version", "2"), tempDir.resolve("other-spec").toString());
        table.newFastAppend().appendFile(file(spec, "tenant=1", 7)).commit();
        org.apache.iceberg.ManifestFile manifest = table.currentSnapshot().dataManifests(table.io()).get(0);
        // cached under another spec: the manifest's partition evaluator cannot read its partition
        PartitionSpec other = PartitionSpec.builderFor(SCHEMA).withSpecId(manifest.partitionSpecId() + 1)
                .identity("tenant").build();
        CachingIcebergCatalog catalog = mock(CachingIcebergCatalog.class);
        when(catalog.cachedPartitionStatsFiles(manifest)).thenReturn(Set.of(file(other, "tenant=1", 7)));
        ScanStatsPlan plan = plan(request(table, table.currentSnapshot().snapshotId()), catalog);
        assertNull(plan.collector().collect(ScanStatsDeadline.NONE, true));
    }

    @Test
    public void testPartitionEvolutionDeclinesIfOldSpecCannotResolvePredicate() {
        PartitionSpec spec = PartitionSpec.unpartitioned();
        org.apache.iceberg.Table table = new HadoopTables(new Configuration()).create(SCHEMA, spec,
                Map.of("format-version", "2"), tempDir.resolve("evolved").toString());
        table.newFastAppend().appendFile(DataFiles.builder(spec).withPath("/data/old.parquet")
                .withFileSizeInBytes(100).withRecordCount(10).build()).commit();
        table.updateSpec().addField("tenant").commit();
        table.newFastAppend().appendFile(file(table.spec(), "tenant=1", 7)).commit();
        ScanStatsPlan plan = plan(
                request(table, table.currentSnapshot().snapshotId()), mock(IcebergCatalog.class));
        assertNotNull(plan);
        assertNull(plan.collector().collect(ScanStatsDeadline.NONE, true));
    }

    private static DataFile file(PartitionSpec spec, String partition, long rows) {
        return DataFiles.builder(spec).withPath("/data/" + rows + ".parquet").withFileSizeInBytes(100)
                .withRecordCount(rows).withPartitionPath(partition).build();
    }

    @Test
    public void testSkewedPartitionsWithinOneManifest() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        List<DataFile> files = List.of(file(spec, "tenant=1", 7), file(spec, "tenant=2", 9000),
                file(spec, "tenant=1", 13));
        assertEquals(20, IcebergFileStatsSource.countRows(files, spec,
                ResidualEvaluator.of(spec, Expressions.equal("tenant", 1), true)));
        assertEquals(9000, IcebergFileStatsSource.countRows(files, spec,
                ResidualEvaluator.of(spec, Expressions.equal("tenant", 2), true)));
        assertEquals(0, IcebergFileStatsSource.countRows(files, spec,
                ResidualEvaluator.of(spec, Expressions.equal("tenant", 3), true)));
    }

    @Test
    public void testAlignedTransformAndPartialRange() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).day("ts").build();
        List<DataFile> files = List.of(file(spec, "ts_day=2026-12-01", 10),
                file(spec, "ts_day=2026-12-02", 1000));
        assertEquals(1000, IcebergFileStatsSource.countRows(files, spec, ResidualEvaluator.of(spec,
                Expressions.greaterThanOrEqual("ts", "2026-12-02T00:00:00"), true)));
        // 20 of the day's 24 hours
        assertEquals(833, IcebergFileStatsSource.countRows(files, spec, ResidualEvaluator.of(spec,
                Expressions.greaterThanOrEqual("ts", "2026-12-02T04:00:00"), true)));
        // [04:00, 10:00) of 2026-12-01 and [00:00, 10:00) of 2026-12-02
        assertEquals(Math.round(10 * 20 / 24.0 + 1000 * 10 / 24.0), IcebergFileStatsSource.countRows(files, spec,
                ResidualEvaluator.of(spec, Expressions.and(
                        Expressions.greaterThanOrEqual("ts", "2026-12-01T04:00:00"),
                        Expressions.lessThan("ts", "2026-12-02T10:00:00")), true)));
        // A file's column bounds narrow its range within the partition: [02:00, 06:00) of [00:00, 08:00]
        DataFile bounded = DataFiles.builder(spec).withPath("/data/bounded.parquet").withFileSizeInBytes(100)
                .withPartitionPath("ts_day=2026-12-02")
                .withMetrics(new Metrics(800L, null, null, null, null,
                        Map.of(2, Conversions.toByteBuffer(Types.TimestampType.withoutZone(), micros("2026-12-02T00:00:00"))),
                        Map.of(2, Conversions.toByteBuffer(Types.TimestampType.withoutZone(),
                                micros("2026-12-02T08:00:00") - 1))))
                .build();
        assertEquals(400, IcebergFileStatsSource.countRows(List.of(bounded), spec, ResidualEvaluator.of(spec,
                Expressions.and(Expressions.greaterThanOrEqual("ts", "2026-12-02T02:00:00"),
                        Expressions.lessThan("ts", "2026-12-02T06:00:00")), true)));
        // a writer's null count for the column is not in the range: half the file NULL halves the share
        DataFile withNulls = DataFiles.builder(spec).withPath("/data/nulls.parquet").withFileSizeInBytes(100)
                .withPartitionPath("ts_day=2026-12-02")
                .withMetrics(new Metrics(800L, null, null, Map.of(2, 400L), null,
                        Map.of(2, Conversions.toByteBuffer(Types.TimestampType.withoutZone(), micros("2026-12-02T00:00:00"))),
                        Map.of(2, Conversions.toByteBuffer(Types.TimestampType.withoutZone(),
                                micros("2026-12-02T08:00:00") - 1))))
                .build();
        assertEquals(200, IcebergFileStatsSource.countRows(List.of(withNulls), spec, ResidualEvaluator.of(spec,
                Expressions.and(Expressions.greaterThanOrEqual("ts", "2026-12-02T02:00:00"),
                        Expressions.lessThan("ts", "2026-12-02T06:00:00")), true)));
        // OR is not a range to interpolate
        assertEquals(-1, IcebergFileStatsSource.countRows(files, spec, ResidualEvaluator.of(spec,
                Expressions.or(Expressions.lessThan("ts", "2026-12-02T02:00:00"),
                        Expressions.greaterThan("ts", "2026-12-02T06:00:00")), true)));
    }

    @Test
    public void testPartialMatchOfAnOrderlessTransformDeclines() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).bucket("tenant", 4).build();
        List<DataFile> files = List.of(file(spec, "tenant_bucket=1", 10));
        assertEquals(-1, IcebergFileStatsSource.countRows(files, spec, ResidualEvaluator.of(spec,
                Expressions.greaterThan("tenant", 3), true)));
        // month and year ranges are calendar months and years
        PartitionSpec months = PartitionSpec.builderFor(SCHEMA).month("ts").build();
        assertEquals(Math.round(310 * 21 / 31.0), IcebergFileStatsSource.countRows(
                List.of(file(months, "ts_month=" + ((2026 - 1970) * 12 + 11), 310)), months, ResidualEvaluator.of(months,
                        Expressions.lessThan("ts", "2026-12-22T00:00:00"), true)));
    }

    @Test
    public void testEstimatesThatCannotBeTrustedDecline() {
        // A file written before the column was partitioned leaves IS NOT NULL in its residual: its NULL rows are not
        // known apart, even with bounds for the column.
        PartitionSpec unpartitioned = PartitionSpec.builderFor(SCHEMA).withSpecId(0).build();
        PartitionSpec days = PartitionSpec.builderFor(SCHEMA).withSpecId(1).day("ts").build();
        DataFile old = DataFiles.builder(unpartitioned).withPath("/data/old.parquet").withFileSizeInBytes(100)
                .withMetrics(new Metrics(100L, null, null, Map.of(2, 90L), null,
                        Map.of(2, Conversions.toByteBuffer(Types.TimestampType.withoutZone(),
                                micros("2026-12-02T00:00:00"))),
                        Map.of(2, Conversions.toByteBuffer(Types.TimestampType.withoutZone(),
                                micros("2026-12-03T00:00:00")))))
                .build();
        assertEquals(-1, IcebergFileStatsSource.countRows(List.of(old), unpartitioned,
                ResidualEvaluator.of(unpartitioned, Expressions.notNull("ts"), true)));
        assertEquals(-1, IcebergFileStatsSource.countRows(List.of(old), unpartitioned,
                ResidualEvaluator.of(unpartitioned, Expressions.and(Expressions.notNull("ts"),
                        Expressions.greaterThanOrEqual("ts", "2026-12-02T12:00:00")), true)));
        // without the leftover IS NOT NULL, the same range interpolates over the day partition
        assertEquals(50, IcebergFileStatsSource.countRows(List.of(file(days, "ts_day=2026-12-02", 100)), days,
                ResidualEvaluator.of(days, Expressions.and(Expressions.notNull("ts"),
                        Expressions.greaterThanOrEqual("ts", "2026-12-02T12:00:00")), true)));

        // A BIGINT beyond 2^53 has no unit step as a double.
        Schema longs = new Schema(Types.NestedField.optional(1, "id", Types.LongType.get()));
        PartitionSpec truncated = PartitionSpec.builderFor(longs).truncate("id", 10).build();
        DataFile huge = DataFiles.builder(truncated).withPath("/data/huge.parquet").withFileSizeInBytes(100)
                .withRecordCount(100).withPartitionPath("id_trunc=9007199254741000").build();
        assertEquals(-1, IcebergFileStatsSource.countRows(List.of(huge), truncated, ResidualEvaluator.of(truncated,
                Expressions.equal("id", 9007199254741004L), true)));
        DataFile small = DataFiles.builder(truncated).withPath("/data/small.parquet").withFileSizeInBytes(100)
                .withRecordCount(100).withPartitionPath("id_trunc=1000").build();
        assertEquals(10, IcebergFileStatsSource.countRows(List.of(small), truncated, ResidualEvaluator.of(truncated,
                Expressions.equal("id", 1004L), true)));
    }

    @Test
    public void testPartlyKeptFileCountsItsShareOfColumnStatistics() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).day("ts").build();
        org.apache.iceberg.Table table = new HadoopTables(new Configuration()).create(SCHEMA, spec,
                Map.of("format-version", "2"), tempDir.resolve("scaled").toString());
        // tenant is never NULL on the first day and always NULL on the second
        java.nio.ByteBuffer one = Conversions.toByteBuffer(Types.IntegerType.get(), 1);
        DataFile first = DataFiles.builder(spec).withPath("/data/first.parquet").withFileSizeInBytes(100)
                .withPartitionPath("ts_day=2026-12-01")
                .withMetrics(new Metrics(1000L, Map.of(1, 4000L), Map.of(1, 1000L), Map.of(1, 0L), null,
                        Map.of(1, one), Map.of(1, one))).build();
        // all NULL: no bounds for tenant, those of ts only
        java.nio.ByteBuffer dayStart = Conversions.toByteBuffer(Types.TimestampType.withoutZone(),
                micros("2026-12-02T00:00:00"));
        java.nio.ByteBuffer dayEnd = Conversions.toByteBuffer(Types.TimestampType.withoutZone(),
                micros("2026-12-03T00:00:00") - 1);
        DataFile second = DataFiles.builder(spec).withPath("/data/second.parquet").withFileSizeInBytes(100)
                .withPartitionPath("ts_day=2026-12-02")
                .withMetrics(new Metrics(1000L, Map.of(1, 4000L), Map.of(1, 1000L), Map.of(1, 1000L, 2, 500L), null,
                        Map.of(2, dayStart), Map.of(2, dayEnd))).build();
        IcebergFileStatsSource.BoundsAccumulator accumulator =
                new IcebergFileStatsSource.BoundsAccumulator(table, new IcebergStatisticProvider(), false);
        IcebergFileStatsSource.RowCount count = new IcebergFileStatsSource.RowCount(Map.of(), true);
        // the whole first day and a tenth of the second's non-NULL ts values (half of them NULL): 5% of its rows
        assertEquals(IcebergFileStatsSource.CountResult.OK, IcebergFileStatsSource.countRows(List.of(first, second),
                -1, spec, ResidualEvaluator.of(spec, Expressions.lessThan("ts", "2026-12-02T02:24:00"), true), null,
                accumulator, count));
        assertEquals(1050, Math.round(count.rows));
        assertEquals(1050, accumulator.stats().getRecordCount());
        assertEquals(50, accumulator.stats().getNullCounts().get(1));
        // the kept rows of the interpolated column are not NULL
        assertEquals(0, accumulator.stats().getNullCounts().getOrDefault(2, 0L));
        // byte sizes scale with the share, not capped at its rows
        assertEquals(4200, accumulator.stats().getColumnSizes().get(1));
    }

    @Test
    public void testSingleValueFileKeepsComparisonEnds() {
        // a decimal file whose bounds are both 12.34, in the truncate[10] partition 12.30: <= keeps it, > does not
        Schema decimals = new Schema(Types.NestedField.optional(1, "d", Types.DecimalType.of(10, 2)));
        PartitionSpec truncated = PartitionSpec.builderFor(decimals).truncate("d", 10).build();
        java.nio.ByteBuffer point = Conversions.toByteBuffer(Types.DecimalType.of(10, 2),
                new java.math.BigDecimal("12.34"));
        DataFile single = DataFiles.builder(truncated).withPath("/data/single.parquet").withFileSizeInBytes(100)
                .withPartitionPath("d_trunc=12.30")
                .withMetrics(new Metrics(100L, null, null, null, null, Map.of(1, point), Map.of(1, point)))
                .build();
        List<DataFile> files = List.of(single);
        java.math.BigDecimal value = new java.math.BigDecimal("12.34");
        assertEquals(100, IcebergFileStatsSource.countRows(files, truncated,
                ResidualEvaluator.of(truncated, Expressions.lessThanOrEqual("d", value), true)));
        assertEquals(0, IcebergFileStatsSource.countRows(files, truncated,
                ResidualEvaluator.of(truncated, Expressions.greaterThan("d", value), true)));
        assertEquals(100, IcebergFileStatsSource.countRows(files, truncated,
                ResidualEvaluator.of(truncated, Expressions.greaterThanOrEqual("d", value), true)));
        assertEquals(0, IcebergFileStatsSource.countRows(files, truncated,
                ResidualEvaluator.of(truncated, Expressions.lessThan("d", value), true)));
    }

    private static long micros(String timestamp) {
        return java.time.LocalDateTime.parse(timestamp).toEpochSecond(java.time.ZoneOffset.UTC) * 1_000_000L;
    }

    @Test
    public void testPartiallyMatchedPartitionIsInterpolatedAndApplied() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).day("ts").build();
        org.apache.iceberg.Table table = new HadoopTables(new Configuration()).create(SCHEMA, spec,
                Map.of("format-version", "3"), tempDir.resolve("day").toString());
        DataFile first = file(spec, "ts_day=2026-12-01", 10);
        DataFile last = file(spec, "ts_day=2026-12-02", 1000);
        table.newFastAppend().appendFile(first).appendFile(last).commit();
        // a deletion vector of the partly matched file counts by the same share
        table.newRowDelta().addDeletes(dv(spec, "ts_day=2026-12-02", last, 240)).commit();
        IcebergTable icebergTable = mock(IcebergTable.class);
        when(icebergTable.getNativeTable()).thenReturn(table);
        when(icebergTable.getReadSchema()).thenAnswer(invocation -> table.schema());
        when(icebergTable.getPartitionSourceColumnNames()).thenReturn(Set.of("ts"));
        when(icebergTable.getPartitionColumnNames()).thenReturn(List.of("ts"));
        ColumnRefOperator ts = new ColumnRefOperator(2, DateType.DATETIME, "ts", true);
        ScalarOperator predicate = new BinaryPredicateOperator(BinaryType.GE, ts,
                ConstantOperator.createDatetime(java.time.LocalDateTime.parse("2026-12-02T18:00:00")));
        ScanStatsRequest request = new ScanStatsRequest(OptimizerFactory.mockContext(new ColumnRefFactory()),
                "catalog", icebergTable, Map.of(ts, new Column("ts", DateType.DATETIME)), List.of(), predicate, -1,
                TvrTableSnapshot.of(Optional.of(table.currentSnapshot().snapshotId())));
        ScanStatsPlan plan = plan(request, mock(IcebergCatalog.class));
        assertNotNull(plan);
        assertEquals(List.of(predicate), plan.appliedConjuncts());
        Statistics statistics = plan.collector().collect(ScanStatsDeadline.NONE, true);
        // a quarter of the last day: (1000 - 240) / 4
        assertEquals(190, statistics.getOutputRowCount());
        assertEquals(List.of(predicate), statistics.getAppliedConjuncts());
        // applied as an estimate, told apart from the exact ones
        assertEquals(List.of(predicate), statistics.getEstimatedConjuncts());
        // aligned with the day: exact
        ScalarOperator aligned = new BinaryPredicateOperator(BinaryType.GE, ts,
                ConstantOperator.createDatetime(java.time.LocalDateTime.parse("2026-12-02T00:00:00")));
        Statistics exact = plan(withPredicate(request, aligned, -1), mock(IcebergCatalog.class)).collector().collect(
                ScanStatsDeadline.NONE, true);
        assertEquals(760, exact.getOutputRowCount());
        assertEquals(List.of(aligned), exact.getAppliedConjuncts());
        assertEquals(List.of(), exact.getEstimatedConjuncts());
        // the predicate may keep a day in part; asked for an exact count, the partly kept day declines it
        assertEquals(List.of(predicate), plan.interpolableConjuncts());
        assertNull(plan.collector().collect(ScanStatsDeadline.NONE, false));
        assertEquals(760, plan(withPredicate(request, aligned, -1), mock(IcebergCatalog.class)).collector()
                .collect(ScanStatsDeadline.NONE, false).getOutputRowCount());
    }

    @Test
    public void testDeletionVectorOfARemovedDataFileSubtractsNothing() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = new HadoopTables(new Configuration()).create(SCHEMA, spec,
                Map.of("format-version", "3"), tempDir.resolve("dangling-dv").toString());
        DataFile kept = file(spec, "tenant=1", 7);
        table.newFastAppend().appendFile(kept).commit();
        // a vector whose data file is gone, as some writers leave it behind when they rewrite the file
        DataFile gone = file(spec, "tenant=1", 13);
        table.newRowDelta().addDeletes(dv(spec, "tenant=1", kept, 2)).addDeletes(dv(spec, "tenant=1", gone, 5))
                .commit();
        ScanStatsPlan plan = plan(request(table, table.currentSnapshot().snapshotId()), mock(IcebergCatalog.class));
        assertEquals(5, plan.collector().collect(ScanStatsDeadline.NONE, true).getOutputRowCount());
    }

    @Test
    public void testUnknownPhysicalEntryCostDeclines() {
        ManifestFile manifest = mock(ManifestFile.class);
        when(manifest.addedFilesCount()).thenReturn(2);
        when(manifest.existingFilesCount()).thenReturn(3);
        when(manifest.deletedFilesCount()).thenReturn(100);
        assertEquals(105, IcebergFileStatsSource.manifestEntries(List.of(manifest)));
        when(manifest.deletedFilesCount()).thenReturn(null);
        assertEquals(-1, IcebergFileStatsSource.manifestEntries(List.of(manifest)));
    }

    private static IcebergMetadata metadata() {
        return new IcebergMetadata("catalog", null, mock(IcebergCatalog.class), null,
                new IcebergCatalogProperties(Map.of("iceberg.catalog.type", "hive")),
                new ConnectorProperties(ConnectorType.ICEBERG, Map.of()), new IcebergProcedureRegistry());
    }

    private static ScanStatsRequest withPredicate(ScanStatsRequest request, ScalarOperator predicate, long limit) {
        return new ScanStatsRequest(request.session(), request.catalogName(), request.table(), request.columns(),
                request.partitionKeys(), predicate, limit, request.versionRange());
    }

    private org.apache.iceberg.Table tenantTable(String name) {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = new HadoopTables(new Configuration()).create(SCHEMA, spec,
                Map.of("format-version", "2"), tempDir.resolve(name).toString());
        table.newFastAppend().appendFile(file(spec, "tenant=1", 7)).appendFile(file(spec, "tenant=2", 9000))
                .appendFile(file(spec, "tenant=1", 13)).commit();
        return table;
    }

    @Test
    public void testMetadataPlansSnapshotAndDeclinesOtherScans() {
        org.apache.iceberg.Table table = tenantTable("metadata");
        ScanStatsRequest request = request(table, table.currentSnapshot().snapshotId());
        IcebergMetadata metadata = metadata();
        ScanStatsPlan plan = metadata.planFileStatistics(request);
        assertNotNull(plan);
        assertEquals(3, plan.work().coldEntries());
        assertEquals(1, plan.work().coldManifests());
        assertEquals(20, plan.collector().collect(ScanStatsDeadline.NONE, true).getOutputRowCount());
        // a small snapshot and a scan without a predicate are counted too
        assertEquals(9020, metadata.planFileStatistics(withPredicate(request, null, -1))
                .collector().collect(ScanStatsDeadline.NONE, true).getOutputRowCount());

        // A LIMIT scan and an unknown snapshot keep the existing estimate.
        assertNull(metadata.planFileStatistics(withPredicate(request, request.predicate(), 10)));
        assertNull(metadata.planFileStatistics(request(table, -1L)));

        // A manifest that disappears before collection falls back instead of failing the query.
        ScanStatsPlan stale = metadata.planFileStatistics(request);
        table.currentSnapshot().dataManifests(table.io()).forEach(m -> table.io().deleteFile(m.path()));
        assertNull(stale.collector().collect(ScanStatsDeadline.NONE, true));
    }

    @Test
    public void testPassedDeadlineGivesUp() {
        org.apache.iceberg.Table table = tenantTable("deadline");
        ScanStatsPlan plan = plan(request(table, table.currentSnapshot().snapshotId()), mock(IcebergCatalog.class));
        assertNull(plan.collector().collect(ScanStatsDeadline.afterMillis(-1), true));
        assertEquals(20, plan.collector().collect(ScanStatsDeadline.NONE, true).getOutputRowCount());
    }

    @Test
    public void testDeletionVectorsAreSubtractedFromTheirPartition() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = new HadoopTables(new Configuration()).create(SCHEMA, spec,
                Map.of("format-version", "3"), tempDir.resolve("dv").toString());
        DataFile small = file(spec, "tenant=1", 7);
        DataFile other = file(spec, "tenant=2", 9000);
        table.newFastAppend().appendFile(small).appendFile(other).commit();
        table.newRowDelta().addDeletes(dv(spec, "tenant=1", small, 3)).addDeletes(dv(spec, "tenant=2", other, 100))
                .commit();
        ScanStatsRequest request = request(table, table.currentSnapshot().snapshotId());
        ScanStatsPlan plan = plan(request, mock(IcebergCatalog.class));
        // one data and one delete manifest, both kept by tenant = 1
        assertEquals(2, plan.work().coldManifests());
        // the deletion vector of tenant=2 belongs to a pruned partition; the whole table is 7 + 9000 - 3 - 100
        assertEquals(4, plan.collector().collect(ScanStatsDeadline.NONE, true).getOutputRowCount());
        assertEquals(8904, plan(withPredicate(request, null, -1), mock(IcebergCatalog.class))
                .collector().collect(ScanStatsDeadline.NONE, true).getOutputRowCount());
    }

    private static DeleteFile dv(PartitionSpec spec, String partition, DataFile dataFile, long rows) {
        return FileMetadata.deleteFileBuilder(spec).ofPositionDeletes().withFormat(FileFormat.PUFFIN)
                .withPath("/data/dv-" + rows + ".puffin").withPartitionPath(partition).withRecordCount(rows)
                .withFileSizeInBytes(10).withReferencedDataFile(dataFile.location())
                .withContentOffset(4).withContentSizeInBytes(6).build();
    }

    @Test
    public void testColumnBoundsAggregatedWithTheSwitch() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = new HadoopTables(new Configuration()).create(SCHEMA, spec,
                Map.of("format-version", "2"), tempDir.resolve("bounds").toString());
        table.newFastAppend().appendFile(withBounds(spec, "tenant=1", 7, 10, 20))
                .appendFile(withBounds(spec, "tenant=1", 13, 5, 15))
                .appendFile(withBounds(spec, "tenant=2", 9000, 0, 1000)).commit();
        ScanStatsRequest request = request(table, table.currentSnapshot().snapshotId());
        ColumnRefOperator tenant = request.columns().keySet().iterator().next();

        ScanStatsPlan rowsOnly = plan(request, mock(IcebergCatalog.class));
        assertEquals(false, rowsOnly.work().decodesBounds());
        assertEquals(true, rowsOnly.collector().collect(ScanStatsDeadline.NONE, true).getColumnStatistic(tenant).isUnknown());

        request.session().getSessionVariable().setEnableIcebergColumnStatistics(true);
        ScanStatsPlan bounds = plan(request, mock(IcebergCatalog.class));
        assertEquals(true, bounds.work().decodesBounds());
        Statistics statistics = bounds.collector().collect(ScanStatsDeadline.NONE, true);
        assertEquals(20, statistics.getOutputRowCount());
        // only the files of tenant = 1 count
        assertEquals(5, statistics.getColumnStatistic(tenant).getMinValue());
        assertEquals(20, statistics.getColumnStatistic(tenant).getMaxValue());
        assertNotEquals(rowsOnly.cacheKey(), bounds.cacheKey());
    }

    @Test
    public void testColumnsTheCacheDoesNotKeepStayUnknown() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = new HadoopTables(new Configuration()).create(SCHEMA, spec,
                Map.of("format-version", "2"), tempDir.resolve("partly-kept").toString());
        table.newFastAppend().appendFile(withBounds(spec, "tenant=1", 7, 10, 20)).commit();
        ScanStatsRequest tenantOnly = request(table, table.currentSnapshot().snapshotId());
        ColumnRefOperator tenant = tenantOnly.columns().keySet().iterator().next();
        ColumnRefOperator ts = new ColumnRefOperator(2, DateType.DATETIME, "ts", true);
        Map<ColumnRefOperator, Column> columns = new HashMap<>(tenantOnly.columns());
        columns.put(ts, new Column("ts", DateType.DATETIME));
        ScanStatsRequest request = new ScanStatsRequest(tenantOnly.session(), tenantOnly.catalogName(),
                tenantOnly.table(), columns, tenantOnly.partitionKeys(), tenantOnly.predicate(), -1,
                tenantOnly.versionRange());
        request.session().getSessionVariable().setEnableIcebergColumnStatistics(true);

        // the cache keeps the statistics of tenant only: its bounds are still aggregated, ts stays unknown
        ScanStatsPlan plan = IcebergFileStatsSource.plan(request, IcebergFileStatsSource.ManifestEntries.NONE,
                new IcebergStatisticProvider(), fieldIds -> Set.of(1));
        assertEquals(true, plan.work().decodesBounds());
        Statistics statistics = plan.collector().collect(ScanStatsDeadline.NONE, true);
        assertEquals(10, statistics.getColumnStatistic(tenant).getMinValue());
        assertEquals(true, statistics.getColumnStatistic(ts).isUnknown());

        // none kept: rows only
        plan = IcebergFileStatsSource.plan(request, IcebergFileStatsSource.ManifestEntries.NONE,
                new IcebergStatisticProvider(), fieldIds -> Set.of());
        assertEquals(false, plan.work().decodesBounds());
        assertEquals(true, plan.collector().collect(ScanStatsDeadline.NONE, true).getColumnStatistic(tenant).isUnknown());
    }

    @Test
    public void testPredicateColumnBoundsOfTheCountedFiles() {
        // partitioned by tenant only: ts is an ordinary column, and each tenant writes its own time range
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = new HadoopTables(new Configuration()).create(SCHEMA, spec,
                Map.of("format-version", "2"), tempDir.resolve("predicate-bounds").toString());
        java.time.LocalDateTime day10 = java.time.LocalDateTime.of(2026, 10, 10, 0, 10);
        table.newFastAppend().appendFile(withTsBounds(spec, "tenant=1", 2000, day10, day10.plusHours(1)))
                .appendFile(withTsBounds(spec, "tenant=2", 100000, day10.minusDays(9), day10.plusHours(1)))
                .commit();
        ScanStatsRequest tenantOnly = request(table, table.currentSnapshot().snapshotId());
        ColumnRefOperator tenant = tenantOnly.columns().keySet().iterator().next();
        ColumnRefOperator ts = new ColumnRefOperator(2, DateType.DATETIME, "ts", true);
        Map<ColumnRefOperator, Column> columns = new HashMap<>(tenantOnly.columns());
        columns.put(ts, new Column("ts", DateType.DATETIME));
        ScalarOperator tsRange = new BinaryPredicateOperator(BinaryType.GE, ts,
                ConstantOperator.createDatetime(day10.withHour(0).withMinute(0)));
        ScanStatsRequest request = new ScanStatsRequest(tenantOnly.session(), tenantOnly.catalogName(),
                tenantOnly.table(), columns, tenantOnly.partitionKeys(),
                com.starrocks.sql.optimizer.Utils.compoundAnd(tenantOnly.predicate(), tsRange), -1,
                tenantOnly.versionRange());
        IcebergCatalog catalog = mock(IcebergCatalog.class);

        // not asked for: rows only
        ScanStatsPlan rowsOnly = plan(request, catalog);
        assertEquals(false, rowsOnly.work().decodesBounds());
        assertEquals(true, rowsOnly.collector().collect(ScanStatsDeadline.NONE, true).getColumnStatistic(ts).isUnknown());

        // asked for: the bounds of ts over the counted files of tenant 1, the other columns stay unknown
        ScanStatsPlan bounds = plan(request.withPredicateColumnBounds(), catalog);
        assertEquals(true, bounds.work().decodesBounds());
        assertNotEquals(rowsOnly.cacheKey(), bounds.cacheKey());
        Statistics statistics = bounds.collector().collect(ScanStatsDeadline.NONE, true);
        assertEquals(2000, statistics.getOutputRowCount());
        assertEquals(List.of(tenantOnly.predicate()), statistics.getAppliedConjuncts());
        ColumnStatistic tsStatistic = statistics.getColumnStatistic(ts);
        assertEquals(false, tsStatistic.isUnknown());
        assertEquals(3600, tsStatistic.getMaxValue() - tsStatistic.getMinValue());
        assertEquals(true, statistics.getColumnStatistic(tenant).isUnknown());

        // nothing pruned: the counted rows are the whole table, whose distribution ANALYZE already describes
        ScanStatsRequest tsOnly = new ScanStatsRequest(request.session(), request.catalogName(), request.table(),
                columns, request.partitionKeys(), tsRange, -1, request.versionRange());
        assertEquals(false, plan(tsOnly.withPredicateColumnBounds(), catalog).work().decodesBounds());

        // only the asked columns' bounds are decoded, whatever else an entry keeps
        DataFile both = DataFiles.builder(spec).withPath("/data/both.parquet").withFileSizeInBytes(100)
                .withPartitionPath("tenant=1")
                .withMetrics(new Metrics(10L, Map.of(1, 40L, 2, 80L), Map.of(1, 10L, 2, 10L), Map.of(1, 0L, 2, 0L), null,
                        Map.of(1, Conversions.toByteBuffer(Types.IntegerType.get(), 1),
                                2, Conversions.toByteBuffer(Types.TimestampType.withoutZone(), micros(day10))),
                        Map.of(1, Conversions.toByteBuffer(Types.IntegerType.get(), 1),
                                2, Conversions.toByteBuffer(Types.TimestampType.withoutZone(), micros(day10)))))
                .build();
        IcebergFileStatsSource.BoundsAccumulator accumulator = new IcebergFileStatsSource.BoundsAccumulator(table,
                new IcebergStatisticProvider(), false, Set.of(2));
        accumulator.add(both, 0, 1, Set.of());
        assertEquals(Set.of(2), accumulator.stats().getMinValues().keySet());
        assertEquals(Set.of(2), accumulator.stats().getMaxValues().keySet());
    }

    // A Puffin NDV of the snapshot read adds no work: it goes with the statistics of the columns aggregated anyway, and
    // is reported apart for the merge with an ANALYZE distribution.
    @Test
    public void testPuffinNdvOfTheSnapshotRead() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = new HadoopTables(new Configuration()).create(SCHEMA, spec,
                Map.of("format-version", "2"), tempDir.resolve("puffin").toString());
        java.time.LocalDateTime day10 = java.time.LocalDateTime.of(2026, 10, 10, 0, 10);
        table.newFastAppend().appendFile(withTsBounds(spec, "tenant=1", 2000, day10, day10.plusHours(1)))
                .appendFile(withTsBounds(spec, "tenant=2", 100000, day10.minusDays(9), day10.plusHours(1)))
                .commit();
        long snapshotId = table.currentSnapshot().snapshotId();
        table.updateStatistics().setStatistics(new org.apache.iceberg.GenericStatisticsFile(snapshotId,
                "/path/to/stats.puffin", 100, 10, List.of(new org.apache.iceberg.GenericBlobMetadata(
                        org.apache.iceberg.puffin.StandardBlobTypes.APACHE_DATASKETCHES_THETA_V1, snapshotId, 1,
                        List.of(2), Map.of("ndv", "500")), new org.apache.iceberg.GenericBlobMetadata(
                        org.apache.iceberg.puffin.StandardBlobTypes.APACHE_DATASKETCHES_THETA_V1, snapshotId, 1,
                        List.of(1), Map.of("ndv", "1000"))))).commit();
        ScanStatsRequest tenantOnly = request(table, snapshotId);
        ColumnRefOperator tenant = tenantOnly.columns().keySet().iterator().next();
        ColumnRefOperator ts = new ColumnRefOperator(2, DateType.DATETIME, "ts", true);
        Map<ColumnRefOperator, Column> columns = new HashMap<>(tenantOnly.columns());
        columns.put(ts, new Column("ts", DateType.DATETIME));
        ScanStatsRequest request = new ScanStatsRequest(tenantOnly.session(), tenantOnly.catalogName(),
                tenantOnly.table(), columns, tenantOnly.partitionKeys(), tenantOnly.predicate(), -1,
                tenantOnly.versionRange());
        IcebergCatalog catalog = mock(IcebergCatalog.class);

        // nothing aggregated: rows only, the Puffin NDV reported by itself
        ScanStatsPlan rowsOnlyWithNdv = plan(request, catalog);
        assertEquals(false, rowsOnlyWithNdv.work().decodesBounds());
        Statistics statistics = rowsOnlyWithNdv.collector().collect(ScanStatsDeadline.NONE, true);
        assertEquals(2000, statistics.getOutputRowCount());
        assertEquals(true, statistics.getColumnStatistic(ts).isUnknown());
        long computedAt = table.snapshot(snapshotId).timestampMillis();
        // tenant = 1 is applied exactly: one tenant in the scan, not the snapshot's 1000
        assertEquals(Map.of(ts, new Statistics.VersionNdv(500, computedAt), tenant, Statistics.VersionNdv.exact(1)),
                statistics.getVersionDistinctValues());

        // the columns aggregated anyway carry it, with the identity partition values of the counted files: one tenant
        request.session().getSessionVariable().setEnableIcebergColumnStatistics(true);
        ScanStatsPlan withBounds = plan(request, catalog);
        assertEquals(true, withBounds.work().decodesBounds());
        statistics = withBounds.collector().collect(ScanStatsDeadline.NONE, true);
        ColumnStatistic tsStatistic = statistics.getColumnStatistic(ts);
        assertEquals(500, tsStatistic.getDistinctValuesCount());
        assertEquals(3600, tsStatistic.getMaxValue() - tsStatistic.getMinValue());
        assertEquals(Map.of(ts, new Statistics.VersionNdv(500, computedAt), tenant, Statistics.VersionNdv.exact(1)),
                statistics.getVersionDistinctValues());

        // a position delete may remove a partition's last rows: the identity count is no longer exact
        table.newRowDelta().addDeletes(FileMetadata.deleteFileBuilder(spec).ofPositionDeletes()
                .withPath("/data/puffin-delete.parquet").withPartitionPath("tenant=1")
                .withRecordCount(1).withFileSizeInBytes(10).build()).commit();
        long deleteSnapshotId = table.currentSnapshot().snapshotId();
        ScalarOperator bothTenants = new BinaryPredicateOperator(BinaryType.GE, tenant, ConstantOperator.createInt(1));
        ScanStatsRequest afterDelete = new ScanStatsRequest(request.session(), request.catalogName(),
                request.table(), columns, request.partitionKeys(), bothTenants, -1,
                request(table, deleteSnapshotId).versionRange());
        statistics = plan(afterDelete, catalog).collector().collect(ScanStatsDeadline.NONE, true);
        assertEquals(false, statistics.getVersionDistinctValues().containsKey(tenant));
        assertNotEquals(2, statistics.getColumnStatistic(tenant).getDistinctValuesCount());
        request.session().getSessionVariable().setEnableIcebergColumnStatistics(false);

        // not read: rows only
        request.session().getSessionVariable().setEnableReadIcebergPuffinNdv(false);
        ScanStatsPlan rowsOnly = plan(request, catalog);
        assertEquals(false, rowsOnly.work().decodesBounds());
        assertEquals(Map.of(tenant, Statistics.VersionNdv.exact(1)),
                rowsOnly.collector().collect(ScanStatsDeadline.NONE, true).getVersionDistinctValues());
    }

    // A partly matched file may keep no row of its identity partition value: the count is then not exact.
    @Test
    public void testPartlyMatchedFileMakesIdentityCountNotExact() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").day("ts").build();
        org.apache.iceberg.Table table = new HadoopTables(new Configuration()).create(SCHEMA, spec,
                Map.of("format-version", "2"), tempDir.resolve("partial-identity").toString());
        table.newFastAppend().appendFile(file(spec, "tenant=1/ts_day=2026-12-02", 100))
                .appendFile(file(spec, "tenant=2/ts_day=2026-12-02", 200)).commit();
        IcebergTable icebergTable = mock(IcebergTable.class);
        when(icebergTable.getNativeTable()).thenReturn(table);
        when(icebergTable.getReadSchema()).thenAnswer(invocation -> table.schema());
        when(icebergTable.getPartitionSourceColumnNames()).thenReturn(Set.of("tenant", "ts"));
        when(icebergTable.getPartitionColumnNames()).thenReturn(List.of("tenant", "ts"));
        ColumnRefOperator tenant = new ColumnRefOperator(1, IntegerType.INT, "tenant", true);
        ColumnRefOperator ts = new ColumnRefOperator(2, DateType.DATETIME, "ts", true);
        ScalarOperator partial = new BinaryPredicateOperator(BinaryType.GE, ts,
                ConstantOperator.createDatetime(java.time.LocalDateTime.parse("2026-12-02T18:00:00")));
        ScanStatsRequest request = new ScanStatsRequest(OptimizerFactory.mockContext(new ColumnRefFactory()),
                "catalog", icebergTable, Map.of(tenant, new Column("tenant", IntegerType.INT),
                ts, new Column("ts", DateType.DATETIME)), List.of(), partial, -1,
                TvrTableSnapshot.of(Optional.of(table.currentSnapshot().snapshotId())));
        request.session().getSessionVariable().setEnableIcebergColumnStatistics(true);
        Statistics statistics = plan(request, mock(IcebergCatalog.class)).collector()
                .collect(ScanStatsDeadline.NONE, true);
        assertEquals(List.of(partial), statistics.getEstimatedConjuncts());
        assertEquals(false, statistics.getVersionDistinctValues().containsKey(tenant));
        assertNotEquals(2, statistics.getColumnStatistic(tenant).getDistinctValuesCount());
        // aligned with the day: both files kept whole, the count is exact
        ScalarOperator aligned = new BinaryPredicateOperator(BinaryType.GE, ts,
                ConstantOperator.createDatetime(java.time.LocalDateTime.parse("2026-12-02T00:00:00")));
        statistics = plan(withPredicate(request, aligned, -1), mock(IcebergCatalog.class)).collector()
                .collect(ScanStatsDeadline.NONE, true);
        assertEquals(Statistics.VersionNdv.exact(2), statistics.getVersionDistinctValues().get(tenant));
    }

    // A file its deletion vectors delete whole keeps no row of its identity partition: its value is not counted.
    @Test
    public void testFileDeletedWholeAddsNoIdentityValue() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = new HadoopTables(new Configuration()).create(SCHEMA, spec,
                Map.of("format-version", "2"), tempDir.resolve("dv-identity").toString());
        IcebergFileStatsSource.BoundsAccumulator accumulator = new IcebergFileStatsSource.BoundsAccumulator(table,
                new IcebergStatisticProvider(), true, Set.of(1));
        accumulator.add(withBounds(spec, "tenant=1", 7, 1, 1), 7, 1, Set.of());
        accumulator.add(withBounds(spec, "tenant=2", 9, 2, 2), 3, 1, Set.of());
        assertEquals(Map.of(1, 1L), accumulator.identityPartitionNdv());
    }

    // A file whose ts column (field 2) holds values in [min, max].
    private static DataFile withTsBounds(PartitionSpec spec, String partition, long rows,
                                         java.time.LocalDateTime min, java.time.LocalDateTime max) {
        return DataFiles.builder(spec).withPath("/data/ts-" + rows + ".parquet").withFileSizeInBytes(100)
                .withPartitionPath(partition)
                .withMetrics(new Metrics(rows, Map.of(2, 80L), Map.of(2, rows), Map.of(2, 0L), null,
                        Map.of(2, Conversions.toByteBuffer(Types.TimestampType.withoutZone(), micros(min))),
                        Map.of(2, Conversions.toByteBuffer(Types.TimestampType.withoutZone(), micros(max)))))
                .build();
    }

    private static long micros(java.time.LocalDateTime time) {
        return time.toEpochSecond(java.time.ZoneOffset.UTC) * 1_000_000L;
    }

    @Test
    public void testOnlyManifestsInMemoryAreReadWithinABudget() {
        org.apache.iceberg.Table table = tenantTable("in-memory");
        ScanStatsRequest request = request(table, table.currentSnapshot().snapshotId());
        ScanStatsPlan cold = plan(request, mock(IcebergCatalog.class));
        assertEquals(1, cold.work().coldManifests());
        assertEquals(0, cold.work().cachedEntries());
        Config.external_scan_stats_planning_budget_ms = 1000;
        // a manifest not in memory declines before anything is read
        assertNull(plan(request, mock(IcebergCatalog.class)));
        IcebergFileStatsSource.ManifestEntries inMemory = new IcebergFileStatsSource.ManifestEntries() {
            @Override
            public Set<DataFile> dataFiles(ManifestFile manifest) {
                return null;
            }

            @Override
            public Set<DeleteFile> deleteFiles(ManifestFile manifest) {
                return null;
            }

            @Override
            public boolean holdsDataFiles(ManifestFile manifest) {
                return true;
            }
        };
        ScanStatsPlan warm = IcebergFileStatsSource.plan(request, inMemory, new IcebergStatisticProvider());
        assertEquals(0, warm.work().coldManifests());
        assertEquals(cold.work().coldEntries(), warm.work().cachedEntries());
        assertTrue(warm.work().estimateMillis() < cold.work().estimateMillis());
    }

    // A file whose tenant column (field 1) holds values in [min, max].
    private static DataFile withBounds(PartitionSpec spec, String partition, long rows, int min, int max) {
        return DataFiles.builder(spec).withPath("/data/b-" + rows + ".parquet").withFileSizeInBytes(100)
                .withPartitionPath(partition)
                .withMetrics(new Metrics(rows, Map.of(1, 40L), Map.of(1, rows), Map.of(1, 0L), null,
                        Map.of(1, Conversions.toByteBuffer(Types.IntegerType.get(), min)),
                        Map.of(1, Conversions.toByteBuffer(Types.IntegerType.get(), max))))
                .build();
    }

    @Test
    public void testConjunctShapesOutsideTheContract() {
        org.apache.iceberg.Table table = tenantTable("shapes");
        ScanStatsRequest request = request(table, table.currentSnapshot().snapshotId());
        IcebergCatalog catalog = mock(IcebergCatalog.class);
        ColumnRefOperator tenant = request.columns().keySet().iterator().next();
        // A conjunct on a non-partition column is left to selectivity and does not stop the partition count.
        ColumnRefOperator other = new ColumnRefOperator(2, IntegerType.INT, "c2", true);
        ScalarOperator nonPartition = new BinaryPredicateOperator(BinaryType.GT, other, ConstantOperator.createInt(0));
        ScanStatsPlan plan = plan(withPredicate(request,
                com.starrocks.sql.optimizer.Utils.compoundAnd(request.predicate(), nonPartition), -1), catalog);
        assertNotNull(plan);
        assertEquals(List.of(request.predicate()), plan.collector().collect(ScanStatsDeadline.NONE, true).getAppliedConjuncts());
        // Only a non-partition conjunct: nothing to apply.
        // a conjunct on other columns only is left to the selectivity of the whole count
        assertEquals(List.of(), plan(withPredicate(request, nonPartition, -1), catalog).appliedConjuncts());
        // A function over the partition column would stay in selectivity, so the source declines.
        ScalarOperator function = new BinaryPredicateOperator(BinaryType.EQ,
                new CallOperator("abs", IntegerType.INT, List.of(tenant)), ConstantOperator.createInt(1));
        assertNull(plan(withPredicate(request, function, -1), catalog));
    }

    @Test
    public void testNullPartitionNeverMatchesComparisons() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = new HadoopTables(new Configuration()).create(SCHEMA, spec,
                Map.of("format-version", "2"), tempDir.resolve("nulls").toString());
        DataFile one = file(spec, "tenant=1", 7);
        DataFile nulls = file(spec, "tenant=__HIVE_DEFAULT_PARTITION__", 9000);
        table.newFastAppend().appendFile(one).appendFile(nulls).commit();
        ScanStatsRequest request = request(table, table.currentSnapshot().snapshotId());
        ColumnRefOperator tenant = request.columns().keySet().iterator().next();
        ManifestFile manifest = table.currentSnapshot().dataManifests(table.io()).get(0);
        CachingIcebergCatalog cached = mock(CachingIcebergCatalog.class);
        when(cached.cachedPartitionStatsFiles(manifest)).thenReturn(Set.of(one, nulls));
        for (IcebergCatalog catalog : List.of(mock(IcebergCatalog.class), cached)) {
            assertEquals(7, collect(request, new BinaryPredicateOperator(BinaryType.LT, tenant,
                    ConstantOperator.createInt(2)), catalog));
            assertEquals(7, collect(request, new BinaryPredicateOperator(BinaryType.LE, tenant,
                    ConstantOperator.createInt(1)), catalog));
            // != is outside the conjuncts the optimizer drops from selectivity, so the source leaves it alone.
            assertNull(plan(withPredicate(request, new BinaryPredicateOperator(
                    BinaryType.NE, tenant, ConstantOperator.createInt(1)), -1), catalog));
            assertEquals(9000, collect(request, new IsNullPredicateOperator(false, tenant), catalog));
            assertEquals(7, collect(request, new IsNullPredicateOperator(true, tenant), catalog));
        }
    }

    private static double collect(ScanStatsRequest request, ScalarOperator predicate, IcebergCatalog catalog) {
        ScanStatsPlan plan = plan(withPredicate(request, predicate, -1), catalog);
        assertNotNull(plan);
        assertEquals(List.of(predicate), plan.appliedConjuncts());
        return plan.collector().collect(ScanStatsDeadline.NONE, true).getOutputRowCount();
    }

    @Test
    public void testHistoricalReadSchemaAppliesNoPartitionPredicate() {
        org.apache.iceberg.Table table = tenantTable("renamed");
        Schema historical = table.schema();
        table.updateSchema().addColumn("c3", Types.IntegerType.get()).commit();
        ScanStatsRequest request = request(table, table.currentSnapshot().snapshotId());
        assertNotNull(plan(request, mock(IcebergCatalog.class)));
        // The query is bound to the schema of an older snapshot: its column names may not be the current ones.
        when(((IcebergTable) request.table()).getReadSchema()).thenReturn(historical);
        assertNull(plan(request, mock(IcebergCatalog.class)));
        // without a partition predicate the partition specs are not needed: the whole snapshot is counted
        ScanStatsPlan whole = plan(withPredicate(request, null, -1), mock(IcebergCatalog.class));
        assertNotNull(whole);
        assertEquals(List.of(), whole.appliedConjuncts());
    }

    @Test
    public void testLongInListDeclines() {
        org.apache.iceberg.Table table = tenantTable("in-list");
        ScanStatsRequest request = request(table, table.currentSnapshot().snapshotId());
        ColumnRefOperator tenant = request.columns().keySet().iterator().next();
        assertEquals(9020, collect(request, in(tenant, 3), mock(IcebergCatalog.class)));
        assertNull(plan(withPredicate(request,
                in(tenant, IcebergFileStatsSource.MAX_IN_VALUES + 1), -1), mock(IcebergCatalog.class)));
    }

    // tenant IN (1, 2, ..., n)
    private static ScalarOperator in(ColumnRefOperator column, int values) {
        List<ScalarOperator> children = new java.util.ArrayList<>();
        children.add(column);
        for (int i = 1; i <= values; i++) {
            children.add(ConstantOperator.createInt(i));
        }
        return new InPredicateOperator(false, children);
    }
}
