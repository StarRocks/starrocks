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

package com.starrocks.sql.plan;

import com.starrocks.catalog.OlapTable;
import com.starrocks.common.FeConstants;
import com.starrocks.sql.optimizer.statistics.CachedStatisticStorage;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.Histogram;
import com.starrocks.statistic.StatisticsMetaManager;
import com.starrocks.thrift.TExplainLevel;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

class WindowSkewTest extends PlanTestBase {

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        FeConstants.runningUnitTest = true;
        connectContext.getGlobalStateMgr().setStatisticStorage(new CachedStatisticStorage());
        starRocksAssert.withTable(
                """
                        CREATE TABLE `window_skew_table` (
                          `p` int NULL,
                          `s` int NULL,
                          `x` int NULL
                        ) ENGINE=OLAP
                        DUPLICATE KEY(`p`, `s`, `x`)
                        DISTRIBUTED BY HASH(`p`) BUCKETS 3
                        PROPERTIES (
                          "replication_num" = "1",
                          "in_memory" = "false"
                        );
                        """
        );
        starRocksAssert.withTable(
                """
                        CREATE TABLE `window_skew_table_join` (
                          `id` int NULL,
                          `val` int NULL
                        ) ENGINE=OLAP
                        DUPLICATE KEY(`id`, `val`)
                        DISTRIBUTED BY HASH(`id`) BUCKETS 3
                        PROPERTIES (
                          "replication_num" = "1",
                          "in_memory" = "false"
                        );
                        """
        );

        if (!starRocksAssert.databaseExist("_statistics_")) {
            StatisticsMetaManager m = new StatisticsMetaManager();
            m.createStatisticsTablesForTest();
        }
    }

    @BeforeEach
    @Override
    public void setUp() {
        super.setUp();
        connectContext.getSessionVariable().setEnableSplitWindowSkewToUnion(true);
    }

    @Test
    void testWindowWithSkew() throws Exception {

        final var table = getOlapTable("window_skew_table");

        final var statisticStorage = connectContext.getGlobalStateMgr().getStatisticStorage();
        final var skewedColumnStat = ColumnStatistic.builder().setNullsFraction(0.3).build();

        setTableStatistics(table, 1000);
        statisticStorage.refreshColumnStatistics(table, List.of("p", "s", "x"), true);
        statisticStorage.addColumnStatistic(table, "p", skewedColumnStat);
        statisticStorage.getColumnStatistics(table, List.of("p", "s", "x"));

        String sql = "select p, s, sum(x) over (partition by p order by s) from window_skew_table";

        String plan = getFragmentPlan(sql, TExplainLevel.COSTS, "");

        assertContains(plan, "Output Exprs:1: p | 2: s | 4: sum(3: x)");
        assertContains(plan, "UNION");
        // Validate that data is split into NULL and NOT NULL paths
        assertContains(plan, "Predicates: 5: p IS NOT NULL");
        assertContains(plan, "Predicates: 1: p IS NULL");
        // Validate Union child expressions match the expected columns from both branches
        assertContains(plan,
                "ANALYTIC\n" +
                        "  |  functions: [, sum[([7: x, INT, true]); args: INT; result: BIGINT; args nullable: true;" +
                        " result nullable: true], ]\n" +
                        "  |  partition by: [5: p, INT, true]\n" +
                        "  |  order by: [6: s, INT, true] ASC\n" +
                        "  |  window: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW\n" +
                        "  |  cardinality: 700\n" +
                        "  |  column statistics: \n" +
                        "  |  * p-->[-Infinity, Infinity, 0.0, NaN, NaN] ESTIMATE\n" +
                        "  |  * s-->[-Infinity, Infinity, 0.0, 1.0, 1.0] UNKNOWN\n" +
                        "  |  * x-->[-Infinity, Infinity, 0.0, 1.0, 1.0] UNKNOWN\n" +
                        "  |  * sum(7: x)-->[-Infinity, Infinity, 0.0, 1.0, 1.0] UNKNOWN");

        assertContains(plan,
                "ANALYTIC\n" +
                        "  |  functions: [, sum[([3: x, INT, true]); args: INT; result: BIGINT; args nullable: true; " +
                        "result nullable: true], ]\n" +
                        "  |  order by: [2: s, INT, true] ASC\n" +
                        "  |  window: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW\n" +
                        "  |  cardinality: 300\n" +
                        "  |  column statistics: \n" +
                        "  |  * p-->[-Infinity, Infinity, 1.0, NaN, NaN] ESTIMATE\n" +
                        "  |  * s-->[-Infinity, Infinity, 0.0, 1.0, 1.0] UNKNOWN\n" +
                        "  |  * x-->[-Infinity, Infinity, 0.0, 1.0, 1.0] UNKNOWN\n" +
                        "  |  * sum(3: x)-->[-Infinity, Infinity, 0.0, 1.0, 1.0] UNKNOWN");
    }

    @Test
    void testWindowWithoutSkew() throws Exception {
        String sql = "select p, s, sum(x) over (partition by p order by s) from window_skew_table";

        final var nonSkewedColumnStat = ColumnStatistic.builder().setNullsFraction(0.1).build();

        final var table = getOlapTable("window_skew_table");
        final var statisticStorage = connectContext.getGlobalStateMgr().getStatisticStorage();
        statisticStorage.addColumnStatistic(table, "p", nonSkewedColumnStat);
        statisticStorage.getColumnStatistics(table, List.of("p", "s", "x"));
        setTableStatistics(table, 10000);

        String plan = getFragmentPlan(sql);

        assertNotContains(plan, "UNION");
        assertContains(plan, "ANALYTIC");
    }

    @Test
    void testWindowWithMultipleSkewedColumns() throws Exception {
        OlapTable table = getOlapTable("window_skew_table");
        final var statisticStorage = connectContext.getGlobalStateMgr().getStatisticStorage();

        final var skewedP = ColumnStatistic.builder().setNullsFraction(0.4).build();
        final var skewedS = ColumnStatistic.builder().setNullsFraction(0.4).build();

        setTableStatistics(table, 1000);
        statisticStorage.refreshColumnStatistics(table, List.of("p", "s", "x"), true);
        statisticStorage.addColumnStatistic(table, "p", skewedP);
        statisticStorage.addColumnStatistic(table, "s", skewedS);
        statisticStorage.getColumnStatistics(table, List.of("p", "s", "x"));

        // Partition by multiple columns
        String sql = "select p, s, sum(x) over (partition by p, s order by x) from window_skew_table";

        String plan = getFragmentPlan(sql, TExplainLevel.COSTS, "");

        assertNotContains(plan, "UNION");
        assertContains(plan, "ANALYTIC");
    }

    @Test
    void testWindowWithMCVSkew() throws Exception {
        OlapTable table = getOlapTable("window_skew_table");
        final var statisticStorage = connectContext.getGlobalStateMgr().getStatisticStorage();

        Histogram histogram = new Histogram(
                /* buckets */ List.of(),
                /* mcv */ Map.of("1", 300L));

        final var skewedMCV = ColumnStatistic.builder().setNullsFraction(0.0).setHistogram(histogram).build();

        setTableStatistics(table, 1000);
        statisticStorage.refreshColumnStatistics(table, List.of("p", "s", "x"), true);
        statisticStorage.addColumnStatistic(table, "p", skewedMCV);
        statisticStorage.getColumnStatistics(table, List.of("p", "s", "x"));

        String sql = "select p, s, sum(x) over (partition by p order by s) from window_skew_table";
        String plan = getFragmentPlan(sql, TExplainLevel.COSTS, "");
        System.out.println(plan);
        assertContains(plan, "UNION");
        assertContains(plan, "Predicates: [1: p, INT, true] = 1");
        // Ensure that unskewed partition preserves NULLs
        assertContains(plan, "Predicates: (CAST(5: p AS VARCHAR(1048576)) != '1') OR (5: p IS NULL)");

        assertContains(plan,
                "ANALYTIC\n" +
                        "  |  functions: [, sum[([7: x, INT, true]); args: INT; result: BIGINT; args nullable: true;" +
                        " result nullable: true], ]\n" +
                        "  |  partition by: [5: p, INT, true]\n" +
                        "  |  order by: [6: s, INT, true] ASC\n" +
                        "  |  window: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW\n" +
                        "  |  cardinality: 730\n" +
                        "  |  column statistics: \n" +
                        "  |  * p-->[-Infinity, Infinity, 0.0, NaN, NaN] MCV: [[1:300]] ESTIMATE\n" +
                        "  |  * s-->[-Infinity, Infinity, 0.0, 1.0, 1.0] UNKNOWN\n" +
                        "  |  * x-->[-Infinity, Infinity, 0.0, 1.0, 1.0] UNKNOWN\n" +
                        "  |  * sum(7: x)-->[-Infinity, Infinity, 0.0, 1.0, 1.0] UNKNOWN");
        assertContains(plan,
                "ANALYTIC\n" +
                        "  |  functions: [, sum[([3: x, INT, true]); args: INT; result: BIGINT; args nullable: true;" +
                        " result nullable: true], ]\n" +
                        "  |  order by: [2: s, INT, true] ASC\n" +
                        "  |  window: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW\n" +
                        "  |  cardinality: 300\n" +
                        "  |  column statistics: \n" +
                        "  |  * p-->[1.0, 1.0, 0.0, NaN, NaN] MCV: [[1:300]] ESTIMATE\n" +
                        "  |  * s-->[-Infinity, Infinity, 0.0, 1.0, 1.0] UNKNOWN\n" +
                        "  |  * x-->[-Infinity, Infinity, 0.0, 1.0, 1.0] UNKNOWN\n" +
                        "  |  * sum(3: x)-->[-Infinity, Infinity, 0.0, 1.0, 1.0] UNKNOWN");
    }

    @Test
    void testOtherAnalyticalFunctionsWithSkew() throws Exception {
        OlapTable table = getOlapTable("window_skew_table");
        final var statisticStorage = connectContext.getGlobalStateMgr().getStatisticStorage();
        final var skewedColumnStat = ColumnStatistic.builder().setNullsFraction(0.5).build();

        setTableStatistics(table, 1000);
        statisticStorage.addColumnStatistic(table, "p", skewedColumnStat);

        String sql = "select p, s, avg(x) over (partition by p order by s), " +
                "rank() over (partition by p order by s) from window_skew_table";

        String plan = getFragmentPlan(sql, TExplainLevel.COSTS, "");

        assertContains(plan, "Output Exprs:1: p | 2: s | 4: avg(3: x) | 5: rank()");
        assertContains(plan, "UNION");
        assertContains(plan, "Predicates: 6: p IS NOT NULL");
        assertContains(plan, "Predicates: 1: p IS NULL");
    }

    @Test
    void testWindowSkewOptimizationDisabled() throws Exception {
        connectContext.getSessionVariable().setEnableSplitWindowSkewToUnion(false);
        OlapTable table = getOlapTable("window_skew_table");
        final var statisticStorage = connectContext.getGlobalStateMgr().getStatisticStorage();
        final var skewedColumnStat = ColumnStatistic.builder().setNullsFraction(0.3).build();

        setTableStatistics(table, 1000);
        statisticStorage.addColumnStatistic(table, "p", skewedColumnStat);
        statisticStorage.getColumnStatistics(table, List.of("p", "s", "x"));

        String sql = "select p, s, sum(x) over (partition by p order by s) from window_skew_table";

        String plan = getFragmentPlan(sql);

        assertNotContains(plan, "UNION");
        assertContains(plan, "ANALYTIC");

    }

    @Test
    void testWindowWithoutOrderBy() throws Exception {
        OlapTable table = getOlapTable("window_skew_table");
        final var statisticStorage = connectContext.getGlobalStateMgr().getStatisticStorage();
        final var skewedColumnStat = ColumnStatistic.builder().setNullsFraction(0.3).build();

        setTableStatistics(table, 1000);
        statisticStorage.addColumnStatistic(table, "p", skewedColumnStat);
        statisticStorage.getColumnStatistics(table, List.of("p", "s", "x"));

        String sql = "select p, s, sum(x) over (partition by p) from window_skew_table";

        String plan = getFragmentPlan(sql);

        assertNotContains(plan, "UNION");
        assertContains(plan, "ANALYTIC");
    }

    @Test
    void testWindowWithComplexPartition() throws Exception {
        OlapTable table = getOlapTable("window_skew_table");
        final var statisticStorage = connectContext.getGlobalStateMgr().getStatisticStorage();
        final var skewedColumnStat = ColumnStatistic.builder().setNullsFraction(0.3).build();

        setTableStatistics(table, 1000);
        statisticStorage.addColumnStatistic(table, "p", skewedColumnStat);
        statisticStorage.getColumnStatistics(table, List.of("p", "s", "x"));

        // Partition by expression (case when) instead of direct column
        String sql = "select p, s, sum(x) " +
                "over (partition by case when p is null then -1 else p end order by s) from window_skew_table";

        String plan = getFragmentPlan(sql);

        assertNotContains(plan, "UNION");
        assertContains(plan, "ANALYTIC");
    }
    @Test
    void testWindowSkewHintWithJoinBeforeWindow() throws Exception {
        // Test that the skew hint works correctly when there is a join before the window function
        final var table = getOlapTable("window_skew_table");
        final var joinTable = getOlapTable("window_skew_table_join");

        final var statisticStorage = connectContext.getGlobalStateMgr().getStatisticStorage();
        final var skewedColumnStat = ColumnStatistic.builder().setNullsFraction(0.3).build();
        setTableStatistics(table, 1000);
        setTableStatistics(joinTable, 500);
        statisticStorage.addColumnStatistic(table, "p", skewedColumnStat);
        statisticStorage.getColumnStatistics(table, List.of("p", "s", "x"));


        String sql = "select a.p, a.s, b.val, sum(a.x) over (partition by a.p order by a.s) " +
                "from window_skew_table a " +
                "join [skew|b.id(NULL)] window_skew_table_join b on a.p = b.id";
        String plan = getFragmentPlan(sql, TExplainLevel.COSTS, "");

        // Verify UNION rewrite is triggered
        assertContains(plan, "UNION");
        // Verify JOIN is present in the plan
        assertContains(plan, "JOIN");
        // Verify the NULL/NOT NULL predicates for skew handling
        assertContains(plan, "IS NULL");
        assertContains(plan, "IS NOT NULL");
        // Verify ANALYTIC window function is present
        assertContains(plan, "ANALYTIC");
    }

    @Test
    void testWindowSkewStatisticsBasedWithCTEAndMultiDistinct() throws Exception {
        OlapTable table = getOlapTable("window_skew_table");
        final var statisticStorage = connectContext.getGlobalStateMgr().getStatisticStorage();

        Histogram histogram = new Histogram(List.of(), Map.of("1", 300L));
        final var skewedMCV = ColumnStatistic.builder().setNullsFraction(0.0).setHistogram(histogram).build();

        setTableStatistics(table, 1000);
        statisticStorage.refreshColumnStatistics(table, List.of("p", "s", "x"), true);
        statisticStorage.addColumnStatistic(table, "p", skewedMCV);
        statisticStorage.getColumnStatistics(table, List.of("p", "s", "x"));

        String sql = "with cte_0 as (\n" +
                "    select p, s, x from window_skew_table\n" +
                "),\n" +
                "cte_1 as (\n" +
                "    select p, s, sum(x) over (partition by p order by s) as wx from cte_0\n" +
                "),\n" +
                "cte_2 as (\n" +
                "    select p, s, wx from cte_1\n" +
                "    union all\n" +
                "    select p, s, x from cte_0\n" +
                ")\n" +
                "select count(distinct wx), count(distinct s) from cte_2;";

        String plan = getFragmentPlan(sql, TExplainLevel.COSTS, "");
        assertContains(plan, "UNION");
        long analyticCount = plan.lines().filter(l -> l.contains("ANALYTIC")).count();
        assertEquals(2, analyticCount,
                "Expected exactly 2 ANALYTIC operators after UNION split, but found " + analyticCount);
    }
}
