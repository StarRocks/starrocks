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

import com.starrocks.catalog.Column;
import com.starrocks.common.Config;
import com.starrocks.common.tvr.TvrTableSnapshot;
import com.starrocks.connector.GetRemoteFilesParams;
import com.starrocks.connector.RemoteFileInfo;
import com.starrocks.connector.RemoteFileInfoSource;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.OptimizerFactory;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.LikePredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.VarcharType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

// The statistics read the add-files of a Delta table as a stream and keep only their aggregate, which a scan derived
// again in the same query reuses; the scan lists its files on its own, whatever the incremental scan range setting.
public class DeltaLakeStatisticsEnumerationTest {
    // 120 adds over 4 commits, a checkpoint, then 3 tail commits of 100 adds
    private static final int FILES = 120 + 300;
    private static String path;

    private ConnectContext ctx;
    private long budget;

    @BeforeAll
    public static void buildTable() throws Exception {
        path = DeltaLakePlanningBench.buildTable(120, 7, 30, 3);
    }

    @BeforeEach
    public void saveBudget() {
        budget = Config.delta_lake_scan_stats_planning_budget_ms;
    }

    @AfterEach
    public void tearDown() {
        ConnectContext.remove();
        Config.delta_lake_scan_stats_planning_budget_ms = budget;
    }

    private OptimizerContext optimizerContext(boolean incremental) {
        ctx = new ConnectContext();
        ctx.setThreadLocalInfo();
        ctx.getSessionVariable().setEnableConnectorIncrementalScanRanges(incremental);
        OptimizerContext oc = OptimizerFactory.mockContext(ctx, new ColumnRefFactory());
        oc.getSessionVariable().setDisableTableStatsFromMetadataForSingleTable(false);
        return oc;
    }

    private static Map<ColumnRefOperator, Column> columns(DeltaLakePlanningBench.Env env, OptimizerContext oc) {
        Map<ColumnRefOperator, Column> columns = new HashMap<>();
        for (Column c : env.table.getFullSchema()) {
            columns.put(oc.getColumnRefFactory().create(c.getName(), c.getType(), c.isAllowNull()), c);
        }
        return columns;
    }

    // The scan's statistics as the policy plans them: the file-level source is a ScanStatsPlan, and the shared runner
    // owns the budget, the query cache and the deadline.
    private static Statistics stats(DeltaLakeMetadata metadata, DeltaLakePlanningBench.Env env, OptimizerContext oc,
                                    Map<ColumnRefOperator, Column> columns) {
        return stats(metadata, env, oc, columns, null);
    }

    private static Statistics stats(DeltaLakeMetadata metadata, DeltaLakePlanningBench.Env env, OptimizerContext oc,
                                    Map<ColumnRefOperator, Column> columns, ScalarOperator predicate) {
        return DeltaLakePlanningBench.plannedStatistics(metadata, env, oc, columns, predicate);
    }

    private static String cacheKey(DeltaLakePlanningBench.Env env, boolean columnStatistics,
                                   Map<ColumnRefOperator, Column> columns, ScalarOperator predicate) {
        return DeltaLakeMetadata.statisticsCacheKey(env.table, env.table.getDeltaSnapshot().getVersion(), predicate,
                columns.values(), columnStatistics);
    }

    private static GetRemoteFilesParams scanParams(DeltaLakePlanningBench.Env env) {
        return GetRemoteFilesParams.newBuilder()
                .setTableVersionRange(TvrTableSnapshot.of(env.table.getDeltaSnapshot().getVersion())).build();
    }

    private static long rowsOf(List<RemoteFileInfo> files) {
        return files.stream().mapToLong(f -> ((DeltaRemoteFileInfo) f).getFileScanTask().getRecords()).sum();
    }

    @Test
    public void testScanListsItsOwnFiles() throws Exception {
        for (boolean incremental : Arrays.asList(true, false)) {
            OptimizerContext oc = optimizerContext(incremental);
            DeltaLakePlanningBench.Env env = DeltaLakePlanningBench.openTable(path);
            Map<ColumnRefOperator, Column> columns = columns(env, oc);
            DeltaLakeMetadata metadata = DeltaLakePlanningBench.newMetadata();

            Statistics first = stats(metadata, env, oc, columns);

            RemoteFileInfoSource source = metadata.getRemoteFilesAsync(env.table, scanParams(env));
            int n = 0;
            long rows = 0;
            while (source.hasMoreOutput()) {
                rows += ((DeltaRemoteFileInfo) source.getOutput()).getFileScanTask().getRecords();
                n++;
            }
            source.close();
            Assertions.assertEquals(FILES, n);
            Assertions.assertEquals(rows, (long) first.getOutputRowCount());

            // every listing enumerates again, and returns the same files
            for (int i = 0; i < 2; i++) {
                List<RemoteFileInfo> files = metadata.getRemoteFiles(env.table, scanParams(env));
                Assertions.assertEquals(FILES, files.size());
                Assertions.assertEquals(rows, rowsOf(files));
            }
            ConnectContext.remove();
        }
    }

    @Test
    public void testStatisticsReusedInQuery() throws Exception {
        Config.delta_lake_scan_stats_planning_budget_ms = -1;
        OptimizerContext oc = optimizerContext(true);
        DeltaLakePlanningBench.Env env = DeltaLakePlanningBench.openTable(path);
        Map<ColumnRefOperator, Column> columns = columns(env, oc);
        DeltaLakeMetadata metadata = DeltaLakePlanningBench.newMetadata();
        boolean columnStatistics = oc.getSessionVariable().enableDeltaLakeColumnStatistics();

        Statistics first = stats(metadata, env, oc, columns);
        Assertions.assertEquals(Statistics.StatsSource.TABLE_METADATA, first.getStatsSource());
        Assertions.assertNotNull(oc.getExternalScanStatsCache().collected(
                cacheKey(env, columnStatistics, columns, null)));

        // the same scan derived again in the query is served from the query's cache
        Statistics again = stats(metadata, env, oc, columns);
        Assertions.assertEquals(Statistics.StatsSource.TABLE_METADATA, again.getStatsSource());
        Assertions.assertEquals(first.getOutputRowCount(), again.getOutputRowCount());
        // another scan of the same snapshot (a self-join without a filter): the same collection, on its own references
        Map<ColumnRefOperator, Column> other = columns(env, oc);
        Statistics otherStats = stats(metadata, env, oc, other);
        Assertions.assertEquals(Statistics.StatsSource.TABLE_METADATA, otherStats.getStatsSource());
        Assertions.assertEquals(first.getOutputRowCount(), otherStats.getOutputRowCount());
        Assertions.assertEquals(other.keySet(), otherStats.getColumnStatistics().keySet());

        // with the source turned off a scan is not served from the cache either
        Config.delta_lake_scan_stats_planning_budget_ms = 0;
        Assertions.assertEquals(Statistics.StatsSource.NONE, stats(metadata, env, oc, columns).getStatsSource());

        // another query is planned from scratch
        Config.delta_lake_scan_stats_planning_budget_ms = -1;
        OptimizerContext next = OptimizerFactory.mockContext(ctx, new ColumnRefFactory());
        Statistics nextStats = stats(metadata, env, next, columns(env, next));
        Assertions.assertEquals(Statistics.StatsSource.TABLE_METADATA, nextStats.getStatsSource());
        Assertions.assertEquals(first.getOutputRowCount(), nextStats.getOutputRowCount());
    }

    @Test
    public void testPredicateGroupingKeepsStatisticsApart() throws Exception {
        Config.delta_lake_scan_stats_planning_budget_ms = -1;
        OptimizerContext oc = optimizerContext(true);
        DeltaLakePlanningBench.Env env = DeltaLakePlanningBench.openTable(path);
        Map<ColumnRefOperator, Column> columns = columns(env, oc);
        DeltaLakeMetadata metadata = DeltaLakePlanningBench.newMetadata();
        boolean columnStatistics = oc.getSessionVariable().enableDeltaLakeColumnStatistics();
        List<ColumnRefOperator> refs = new ArrayList<>(columns.keySet());
        ScalarOperator p = new IsNullPredicateOperator(refs.get(0));
        ScalarOperator q = new IsNullPredicateOperator(refs.get(1));
        ScalarOperator r = new IsNullPredicateOperator(refs.get(2));
        // (p OR q) AND r and p OR (q AND r) print alike without their grouping
        ScalarOperator orFirst = CompoundPredicateOperator.and(CompoundPredicateOperator.or(p, q), r);
        ScalarOperator andFirst = CompoundPredicateOperator.or(p, CompoundPredicateOperator.and(q, r));
        Assertions.assertEquals(orFirst.toString(), andFirst.toString());

        Assertions.assertEquals(Statistics.StatsSource.TABLE_METADATA,
                stats(metadata, env, oc, columns, orFirst).getStatsSource());
        Assertions.assertNotNull(oc.getExternalScanStatsCache().collected(
                cacheKey(env, columnStatistics, columns, orFirst)));
        // the other grouping printed the same: the cache does not conflate them
        Assertions.assertNull(oc.getExternalScanStatsCache().collected(
                cacheKey(env, columnStatistics, columns, andFirst)));
        Assertions.assertEquals(Statistics.StatsSource.TABLE_METADATA,
                stats(metadata, env, oc, columns, andFirst).getStatsSource());
        Assertions.assertNotNull(oc.getExternalScanStatsCache().collected(
                cacheKey(env, columnStatistics, columns, andFirst)));
    }

    @Test
    public void testRowCountReusedAcrossProjections() throws Exception {
        Config.delta_lake_scan_stats_planning_budget_ms = -1;
        OptimizerContext oc = optimizerContext(true);
        oc.getSessionVariable().setEnableDeltaLakeColumnStatistics(false);
        DeltaLakePlanningBench.Env env = DeltaLakePlanningBench.openTable(path);
        DeltaLakeMetadata metadata = DeltaLakePlanningBench.newMetadata();
        List<Map.Entry<ColumnRefOperator, Column>> all = new ArrayList<>(columns(env, oc).entrySet());
        Map<ColumnRefOperator, Column> first = Map.of(all.get(0).getKey(), all.get(0).getValue());
        Map<ColumnRefOperator, Column> second = Map.of(all.get(1).getKey(), all.get(1).getValue());

        Statistics firstStats = stats(metadata, env, oc, first);
        Assertions.assertEquals(Statistics.StatsSource.TABLE_METADATA, firstStats.getStatsSource());
        Assertions.assertNotNull(oc.getExternalScanStatsCache().collected(cacheKey(env, false, first, null)));
        // another projection of the same snapshot (SELECT a ... UNION ALL SELECT b ...): the same row count,
        // rebuilt on its own column
        Statistics secondStats = stats(metadata, env, oc, second);
        Assertions.assertEquals(Statistics.StatsSource.TABLE_METADATA, secondStats.getStatsSource());
        Assertions.assertEquals(firstStats.getOutputRowCount(), secondStats.getOutputRowCount());
        Assertions.assertEquals(second.keySet(), secondStats.getColumnStatistics().keySet());
    }

    @Test
    public void testCacheKeyTellsColumnSetsApart() throws Exception {
        DeltaLakePlanningBench.Env env = DeltaLakePlanningBench.openTable(path);
        List<Column> joined = List.of(new Column("a,b", IntegerType.INT));
        List<Column> split = List.of(new Column("a", IntegerType.INT), new Column("b", IntegerType.INT));
        Assertions.assertNotEquals(DeltaLakeMetadata.statisticsCacheKey(env.table, 1, null, joined, true),
                DeltaLakeMetadata.statisticsCacheKey(env.table, 1, null, split, true));
        // without column statistics only the row count is collected: the columns do not matter
        Assertions.assertEquals(DeltaLakeMetadata.statisticsCacheKey(env.table, 1, null, joined, false),
                DeltaLakeMetadata.statisticsCacheKey(env.table, 1, null, split, false));
    }

    @Test
    public void testBudget() throws Exception {
        OptimizerContext oc = optimizerContext(true);
        DeltaLakePlanningBench.Env env = DeltaLakePlanningBench.openTable(path);
        Map<ColumnRefOperator, Column> columns = columns(env, oc);
        DeltaLakeMetadata metadata = DeltaLakePlanningBench.newMetadata();

        Config.delta_lake_scan_stats_planning_budget_ms = 0;
        Assertions.assertEquals(Statistics.StatsSource.NONE, stats(metadata, env, oc, columns).getStatsSource());

        // reading the snapshot's log and checkpoint takes longer than 1.5 ms: the collection gives up
        Config.delta_lake_scan_stats_planning_budget_ms = 1;
        Statistics timedOut = stats(metadata, env, oc, columns);
        Assertions.assertEquals(Statistics.StatsSource.NONE, timedOut.getStatsSource());

        // without a limit the same scan is read in full
        Config.delta_lake_scan_stats_planning_budget_ms = -1;
        Statistics full = stats(metadata, env, oc, columns);
        Assertions.assertEquals(Statistics.StatsSource.TABLE_METADATA, full.getStatsSource());
        Assertions.assertEquals(rowsOf(metadata.getRemoteFiles(env.table, scanParams(env))),
                (long) full.getOutputRowCount());
    }

    private static ColumnRefOperator ref(Map<ColumnRefOperator, Column> columns, String name) {
        return columns.keySet().stream().filter(column -> column.getName().equals(name)).findFirst().orElseThrow();
    }

    private static ScalarOperator eq(ScalarOperator column, String value) {
        return new BinaryPredicateOperator(BinaryType.EQ, column, ConstantOperator.createVarchar(value));
    }

    // The statistics report the conjuncts their row count includes: a conjunct on the partition column that the
    // kernel predicate takes whole, an OR of them included. They report them on the scan's own references, whether
    // collected or reused (keyed by column names), with column statistics or without.
    @Test
    public void testReportsWholePartitionConjuncts() throws Exception {
        Config.delta_lake_scan_stats_planning_budget_ms = -1;
        for (boolean columnStatistics : Arrays.asList(true, false)) {
            OptimizerContext oc = optimizerContext(true);
            oc.getSessionVariable().setEnableDeltaLakeColumnStatistics(columnStatistics);
            DeltaLakePlanningBench.Env env = DeltaLakePlanningBench.openTable(path);
            DeltaLakeMetadata metadata = DeltaLakePlanningBench.newMetadata();
            Map<ColumnRefOperator, Column> columns = columns(env, oc);
            ColumnRefOperator dt = ref(columns, "dt");
            ColumnRefOperator c1 = ref(columns, "c1");

            long one = (long) stats(metadata, env, oc, columns, eq(dt, "2025-0001")).getOutputRowCount();
            long two = (long) stats(metadata, env, oc, columns, eq(dt, "2025-0002")).getOutputRowCount();
            ScalarOperator either = CompoundPredicateOperator.or(eq(dt, "2025-0001"), eq(dt, "2025-0002"));
            // a data column only skips files by their min/max
            ScalarOperator dataRange = new BinaryPredicateOperator(BinaryType.GT, c1, ConstantOperator.createBigint(1));
            // only one side of the AND is converted: the files of dt = '2025-0001' stay, beyond the conjunct's rows
            ScalarOperator partial = CompoundPredicateOperator.or(
                    CompoundPredicateOperator.and(eq(dt, "2025-0001"),
                            eq(new CallOperator("concat", VarcharType.VARCHAR, List.of(dt, dt)), "x")),
                    eq(dt, "2025-0002"));
            ScalarOperator predicate = Utils.compoundAnd(either, dataRange, partial);
            Statistics collected = stats(metadata, env, oc, columns, Utils.compoundAnd(either, partial));
            Assertions.assertEquals(one + two, (long) collected.getOutputRowCount());
            Assertions.assertEquals(List.of(either), collected.getAppliedConjuncts());
            Assertions.assertEquals(List.of(either), stats(metadata, env, oc, columns, predicate).getAppliedConjuncts());

            // another scan of the snapshot with the same predicate reuses the collection: reported on its references
            Map<ColumnRefOperator, Column> other = columns(env, oc);
            ColumnRefOperator otherDt = ref(other, "dt");
            ScalarOperator otherEither = CompoundPredicateOperator.or(eq(otherDt, "2025-0001"), eq(otherDt, "2025-0002"));
            Statistics reused = stats(metadata, env, oc, other, otherEither);
            Assertions.assertEquals(one + two, (long) reused.getOutputRowCount());
            Assertions.assertEquals(List.of(otherEither), reused.getAppliedConjuncts());
            ConnectContext.remove();
        }
    }

    @Test
    public void testReportsAStringPartitionCastComparisonOnly() throws Exception {
        OptimizerContext oc = optimizerContext(true);
        DeltaLakePlanningBench.Env env = DeltaLakePlanningBench.openTable(path);
        ColumnRefOperator dt = ref(columns(env, oc), "dt");
        // dt is a string partition column: the planning evaluates its casts on each file's partition value
        ScalarOperator castGe = new BinaryPredicateOperator(BinaryType.GE, new CastOperator(DateType.DATETIME, dt),
                ConstantOperator.createDatetime(LocalDateTime.of(2025, 1, 1, 0, 0)));
        Assertions.assertEquals(List.of(castGe), DeltaLakeMetadata.appliedConjuncts(env.table, castGe));
        // an OR the residual may not fold (a LIKE, or a NULL partition value) keeps files: not reported
        ScalarOperator castOrLike = CompoundPredicateOperator.or(castGe, new LikePredicateOperator(
                LikePredicateOperator.LikeType.LIKE, dt, ConstantOperator.createVarchar("2025_03%")));
        ScalarOperator castOrEq = CompoundPredicateOperator.or(castGe, eq(dt, "2025-0001"));
        Assertions.assertEquals(List.of(), DeltaLakeMetadata.appliedConjuncts(env.table,
                Utils.compoundAnd(castOrLike, castOrEq)));
        ConnectContext.remove();
    }
}
