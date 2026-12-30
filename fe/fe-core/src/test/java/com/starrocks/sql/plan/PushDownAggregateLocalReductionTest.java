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
import com.starrocks.sql.optimizer.statistics.MultiColumnCombinedStatistics;
import com.starrocks.sql.optimizer.statistics.StatisticStorage;
import mockit.Mock;
import mockit.MockUp;
import org.apache.commons.lang3.StringUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

<<<<<<< HEAD
=======
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

>>>>>>> ddc60d9b224 ([Enhancement][RB-3330] Do not push an aggregation down when an instance has fewer rows than groups (#75857))
/**
 * Auto-mode aggregation push down below a join must not shuffle rows that the plan without it would not move, and
 * must keep the push downs that still reduce.
 */
public class PushDownAggregateLocalReductionTest extends PlanTestBase {
    private static final String SALES_JOINS = "pd_fact f join pd_dim i on f.k = i.k join pd_date d on f.dk = d.dk";

    private int oldMode;
    private int oldDop;
    private String oldPushDownAggregate;

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        FeConstants.runningUnitTest = true;
        connectContext.getGlobalStateMgr().setStatisticStorage(new CachedStatisticStorage());
        // fact rows are distributed by id, so grouping by k or dk needs a shuffle
        starRocksAssert.withTable("CREATE TABLE pd_fact (id BIGINT, k INT, dk INT, sk INT) DUPLICATE KEY(id) " +
                "DISTRIBUTED BY HASH(id) BUCKETS 8 PROPERTIES ('replication_num' = '1')");
        // fact rows distributed by dk: an aggregation grouped by dk finishes without a shuffle
        starRocksAssert.withTable("CREATE TABLE pd_fact_dk (id BIGINT, dk INT, sk INT) DUPLICATE KEY(id) " +
                "DISTRIBUTED BY HASH(dk) BUCKETS 8 PROPERTIES ('replication_num' = '1')");
        starRocksAssert.withTable("CREATE TABLE pd_dim (k INT, n INT) DUPLICATE KEY(k) " +
                "DISTRIBUTED BY HASH(k) BUCKETS 8 PROPERTIES ('replication_num' = '1')");
        starRocksAssert.withTable("CREATE TABLE pd_part (k INT, n INT) DUPLICATE KEY(k) PARTITION BY RANGE(n) " +
                "(START ('0') END ('10') EVERY (1)) " +
                "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        starRocksAssert.withTable("CREATE TABLE pd_small (k INT) DUPLICATE KEY(k) " +
                "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        starRocksAssert.withTable("CREATE TABLE pd_date (dk INT, y INT) DUPLICATE KEY(dk) " +
                "DISTRIBUTED BY HASH(dk) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
    }

    @BeforeEach
    public void before() {
        oldMode = connectContext.getSessionVariable().getCboPushDownAggregateMode();
        oldDop = connectContext.getSessionVariable().getPipelineDop();
        oldPushDownAggregate = connectContext.getSessionVariable().getCboPushDownAggregate();
        connectContext.getSessionVariable().setCboPushDownAggregateMode(0);
        connectContext.getSessionVariable().setPipelineDop(8);
    }

    @AfterEach
    public void after() {
        connectContext.getSessionVariable().setCboPushDownAggregateMode(oldMode);
        connectContext.getSessionVariable().setPipelineDop(oldDop);
        connectContext.getSessionVariable().setCboPushDownAggregate(oldPushDownAggregate);
    }

    private static ColumnStatistic ndv(double ndv) {
        return ColumnStatistic.builder().setMinValue(1).setMaxValue(ndv).setNullsFraction(0)
                .setDistinctValuesCount(ndv).setAverageRowSize(4).build();
    }

    private void stats(String tableName, long rows, Object... columnNdvs) {
        OlapTable table = getOlapTable(tableName);
        StatisticStorage storage = connectContext.getGlobalStateMgr().getStatisticStorage();
        for (int i = 0; i < columnNdvs.length; i += 2) {
            storage.addColumnStatistic(table, (String) columnNdvs[i], ndv(((Number) columnNdvs[i + 1]).doubleValue()));
        }
        setTableStatistics(table, rows);
    }

    private void combinedStats(String tableName, String column1, String column2, long ndv) {
        OlapTable table = getOlapTable(tableName);
        MultiColumnCombinedStatistics statistics = new MultiColumnCombinedStatistics(
                Set.of(table.getColumn(column1).getUniqueId(), table.getColumn(column2).getUniqueId()), ndv);
        new MockUp<CachedStatisticStorage>() {
            @Mock
            public MultiColumnCombinedStatistics getMultiColumnCombinedStatistics(Long tableId) {
                return tableId == table.getId() ? statistics : MultiColumnCombinedStatistics.EMPTY;
            }
        };
    }

    private static int aggNum(String plan) {
        return StringUtils.countMatches(plan, ":AGGREGATE (");
    }

    @Test
    public void testNoPushDownThatShufflesEveryRow() throws Exception {
        // 1M groups of k leave the local phase with as many rows as it read, so the pushed aggregation shuffles
        // all 600M rows, while the aggregation above the join reduces to 25 groups locally.
        stats("pd_fact", 600_000_000L, "id", 600_000_000L, "k", 1_000_000);
        stats("pd_dim", 1_000_000L, "k", 1_000_000, "n", 25);
        String plan = getFragmentPlan("select d.n, count(*) from pd_fact f join pd_dim d on f.k = d.k group by d.n");
        Assertions.assertEquals(2, aggNum(plan), plan);
    }

    // TPC-DS 10T on 10 nodes with 16 pipelines each: sales of one or two years by item. The hint of the outer join, as
    // MERGE INTO adds one, keeps the joins below in the order of the SQL, so the scan is right below the item join.
    // One instance reads fewer rows than there are (k, dk) groups: the pushed aggregation would shuffle every row.
    @ParameterizedTest(name = "{0} rows, {1}, group by {2}")
    @CsvSource({
            "27504010469, 'd.y in (100, 101)', 'f.k'",
            "27504010469, 'd.y in (100, 101)', 'f.k, d.y'",
            "14327953968, 'd.y in (100, 101)', 'f.k'",
            "7198162681, 'd.y in (100, 101)', 'f.k'",
            "27504010469, 'd.y = 100', 'f.k'",
            "14327953968, 'd.y = 100', 'f.k'",
            "7198162681, 'd.y = 100', 'f.k'"})
    public void testNoPushDownWithMoreGroupsThanLocalRows(long rows, String years, String groupBy) throws Exception {
        String plan = getSalesPlan(rows, 397_239, years, groupBy);
        Assertions.assertEquals(2, aggNum(plan), plan);
    }

    @Test
    public void testPushDownWithFewCombinedGroups() throws Exception {
        // Multi-column statistics know that every k has one dk: 400K groups for the 172M rows of an instance.
        combinedStats("pd_fact", "k", "dk", 400_000);
        String plan = getSalesPlan(27_504_010_469L, 397_239, "d.y = 100", "f.k");
        Assertions.assertTrue(aggNum(plan) > 2, plan);
    }

    @ParameterizedTest
    @CsvSource({"1250000, false", "1300000, true"})
    public void testNoPushDownNeedsFiveRowsPerOriginalGroup(long keys, boolean pushDown) throws Exception {
        // An instance reads 6.25M rows, 5 or 4.8 of them per k.
        stats("pd_fact", 1_000_000_000L, "id", 1_000_000_000L, "k", keys, "dk", 100, "sk", 1_000_000);
        stats("pd_date", 400_000, "dk", 400_000, "y", 202);
        String plan = getPlanWith160Instances(
                "select f.k, sum(f.sk) from pd_fact f join pd_date d on f.dk = d.dk group by f.k");
        Assertions.assertEquals(pushDown, aggNum(plan) > 2, plan);
    }

    @ParameterizedTest
    @CsvSource({"73049, false", "100000000, true"})
    public void testShuffleJoinAboveBroadcastJoin(long dateRows, boolean pushDown) throws Exception {
        // 100M rows of pd_date cannot be broadcast. The plan without the push down shuffles every row for that join, so
        // more groups than an instance has rows do not stop the push down.
        String plan = getSalesPlan(27_504_010_469L, 397_239, 397_239, dateRows,
                "select f.k, sum(f.sk) from " + SALES_JOINS + " where d.y > 0 group by f.k");
        Assertions.assertEquals(pushDown, aggNum(plan) > 2, plan);
    }

    @ParameterizedTest
    @CsvSource({"true, false", "false, true"})
    public void testCorrelatedJoinKeys(boolean combined, boolean pushDown) throws Exception {
        // Multi-column statistics know that (k, n) is unique in pd_dim. Without them it can have up to 20 rows per key.
        if (combined) {
            combinedStats("pd_dim", "k", "n", 300_000);
        }
        String plan = getSalesPlan(2_000_000_000L, 15_000, 300_000, 73_049, "select f.k, sum(f.sk) from pd_fact f " +
                "join pd_dim i on f.k = i.k and f.dk = i.n group by f.k");
        Assertions.assertEquals(pushDown, aggNum(plan) > 2, plan);
    }

    @Test
    public void testPushDownWithCorrelatedGroupBy() throws Exception {
        // Sales by (customer, date): a customer buys on few days, about 12 items each time. The NDV product is over the
        // rows, so the statistics cannot tell that the pushed aggregation reduces nothing.
        String plan = getSalesPlan(14_327_953_968L, 12_000_000, "d.y > 0", "f.k");
        Assertions.assertTrue(aggNum(plan) > 2, plan);
    }

    @ParameterizedTest
    @CsvSource({"402000, 'd.y > 0', false", "794478, 'd.y > 0', true", "794478, 'd.y = 100', true"})
    public void testJoinThatMultipliesRows(long dimRows, String years, boolean pushDown) throws Exception {
        // With 2 rows of pd_dim per k the aggregation above the joins would read twice the rows of the scan. One year of
        // pd_date keeps 1/5 of them, but its runtime filter drops the others at the scan, before a pushed aggregation.
        String plan = getSalesPlan(27_504_010_469L, 397_239, dimRows, 73_049,
                "select f.k, sum(f.sk) from " + SALES_JOINS + " where " + years + " group by f.k");
        Assertions.assertEquals(pushDown, aggNum(plan) > 2, plan);
    }

    @ParameterizedTest
    @CsvSource({
            "'join pd_dim i on f.k = i.k', true",
            "'join pd_dim i on f.k = i.k and f.dk > i.n', true",
            "'left join pd_dim i on f.k = i.k', true",
            "'left semi join pd_dim i on f.k = i.k', false"})
    public void testJoinThatCanMultiplyRows(String join, boolean pushDown) throws Exception {
        // pd_dim has 10 rows for 1/10 of the keys, so the joins return about as many rows as the scan has. They can still
        // multiply the rows with a match 10 times, except for the semi join.
        String plan = getSalesPlan(27_504_010_469L, 397_239, 397_239, 39_723, 73_049, "select f.k, sum(f.sk) from pd_fact f " +
                join + " join pd_date d on f.dk = d.dk where d.y > 0 group by f.k");
        Assertions.assertEquals(pushDown, aggNum(plan) > 2, plan);
    }

    @ParameterizedTest
    @CsvSource({
            "pd_dim, 1000000, 'where d.n = 1', false",
            "pd_dim, 10000000, 'where d.n = 1', true",
            "pd_part, 100000, '', false",
            "pd_part, 1000000, 'where d.n = 1', true",
            "'(select i.k from pd_dim i join pd_date m on i.n = m.dk)', 1000000, '', true"})
    public void testBuildSideThatHidesRowsPerKey(String build, long rows, String filter, boolean pushDown) throws Exception {
        // The build side repeats a key 10 times or more in the cases with a push down, but its estimated rows do not show
        // it: the filter caps the NDV of k, the rows are those of one partition, or the join below is underestimated.
        stats("pd_fact", 1_000_000_000L, "id", 1_000_000_000L, "k", 20_000, "dk", 1000, "sk", 1_000_000);
        stats("pd_dim", rows, "k", 1_000_000, "n", build.startsWith("(") ? 1_000_000 : 10);
        stats("pd_part", rows, "k", 1_000_000, "n", 10);
        stats("pd_date", 100_000, "dk", 1000, "y", 10);
        String plan = getPlanWith160Instances("select f.k, sum(f.sk) from pd_fact f join [broadcast] " + build +
                " d on f.dk = d.k " + filter + " group by f.k");
        Assertions.assertEquals(pushDown, aggNum(plan) > 2, plan);
    }

    @Test
    public void testFilterThatKeepsRepeatedKeys() throws Exception {
        // pd_dim has 1.1 rows per key on average, but 50000 rows for each of the two keys that the filter keeps
        stats("pd_fact", 1_000_000_000L, "id", 1_000_000_000L, "k", 20_000, "dk", 1000, "sk", 1_000_000);
        stats("pd_dim", 1_099_998, "k", 1_000_000, "n", 25);
        connectContext.getGlobalStateMgr().getStatisticStorage().addColumnStatistic(getOlapTable("pd_dim"), "k",
                ColumnStatistic.buildFrom(ndv(1_000_000))
                        .setHistogram(new Histogram(List.of(), Map.of("1", 50_000L, "3", 50_000L))).build());
        String plan = getPlanWith160Instances("select f.k, sum(f.sk) from pd_fact f left join [broadcast] pd_dim d " +
                "on f.dk = d.k and d.k in (1, 3) group by f.k");
        Assertions.assertTrue(aggNum(plan) > 2, plan);
    }

    @ParameterizedTest
    @CsvSource({"=, false", "<=>, true"})
    public void testJoinKeyWithNulls(String op, boolean pushDown) throws Exception {
        // 100000 rows of pd_dim have no key: only <=> matches them, and the NDV of k leaves them out.
        stats("pd_fact", 1_000_000_000L, "id", 1_000_000_000L, "k", 20_000, "dk", 1000, "sk", 1_000_000);
        stats("pd_dim", 1_000_000, "k", 900_000, "n", 25);
        connectContext.getGlobalStateMgr().getStatisticStorage().addColumnStatistic(getOlapTable("pd_dim"), "k",
                ColumnStatistic.buildFrom(ndv(900_000)).setNullsFraction(0.1).build());
        String plan = getPlanWith160Instances("select f.k, sum(f.sk) from pd_fact f join [broadcast] pd_dim d on f.dk " + op +
                " d.k group by f.k");
        Assertions.assertEquals(pushDown, aggNum(plan) > 2, plan);
    }

    @ParameterizedTest
    @CsvSource({"200000000, 1500, 'f.k', false", "7198162681, 50000, 'f.k', false", "7198162681, 50000, 'i.n', true"})
    public void testPushDownAboveSmallBroadcastJoinMustReduce(long rows, long keys, String groupBy, boolean pushDown)
            throws Exception {
        // pd_dim is small enough to push the aggregation above its join when the scan is refused. By (k, dk) that
        // reduces as little as at the scan, by (n, dk) it reduces.
        String plan = getSalesPlan(rows, keys, keys, 73_049, "select " + groupBy + " as k, sum(f.sk) from " + SALES_JOINS +
                " where d.y > 0 group by " + groupBy);
        Assertions.assertEquals(pushDown, aggNum(plan) > 2, plan);
    }

    @ParameterizedTest
    @CsvSource({
            "'select f.k, f.sk from pd_fact f join pd_dim i on f.k = i.k join pd_date d on f.dk = d.dk', ''",
            "'select k, dk, sk from pd_fact', 'join pd_dim i on u.k = i.k join pd_date d on u.dk = d.dk'"})
    public void testPushDownBelowUnion(String branch, String joins) throws Exception {
        // The scans have more (k, dk) groups than an instance has rows, but that is not judged below a union: one refused
        // child would stop the push down to all. The joins above the union do not refuse the scans below it either.
        String plan = getSalesPlan(1_000_000_000L, 397_239, 402_000, 73_049, "select u.k, sum(u.sk) from (" + branch +
                " union all " + branch + ") u " + joins + " group by u.k");
        Assertions.assertTrue(aggNum(plan) > 2, plan);
    }

    private String getSalesPlan(long rows, long keys, String years, String groupBy) throws Exception {
        return getSalesPlan(rows, keys, keys, 73_049, "select " + groupBy + ", sum(f.sk) from " + SALES_JOINS +
                " where " + years + " group by " + groupBy);
    }

    private String getSalesPlan(long rows, long keys, long dimRows, long dateRows, String sales) throws Exception {
        return getSalesPlan(rows, keys, dimRows, keys, dateRows, sales);
    }

    private String getSalesPlan(long rows, long keys, long dimRows, long dimKeys, long dateRows, String sales)
            throws Exception {
        stats("pd_fact", rows, "id", rows, "k", keys, "dk", 1823, "sk", 1_000_000);
        stats("pd_dim", dimRows, "k", dimKeys, "n", 25);
        stats("pd_date", dateRows, "dk", dateRows, "y", 202);
        stats("pd_small", 10L, "k", 10);
        return getPlanWith160Instances("select * from (" + sales + ") s left join [shuffle] pd_small t on s.k = t.k");
    }

    private String getPlanWith160Instances(String sql) throws Exception {
        connectContext.getSessionVariable().setPipelineDop(16);
        connectContext.getSessionVariable().setCboDebugAliveBackendNumber(10);
        try {
            return getFragmentPlan(sql);
        } finally {
            connectContext.getSessionVariable().setCboDebugAliveBackendNumber(0);
        }
    }

    @Test
    public void testPushDownWithFewGroupsBelowShuffleJoin() throws Exception {
        // 40K groups fit a small hash table: the local phase reduces ~25x before the join
        stats("pd_fact", 24_000_000L, "id", 24_000_000L, "k", 40_000);
        stats("pd_dim", 1_000_000L, "k", 1_000_000, "n", 25);
        String plan = getFragmentPlan(
                "select d.n, count(*) from pd_fact f join [shuffle] pd_dim d on f.k = d.k group by d.n");
        Assertions.assertTrue(aggNum(plan) > 2, plan);
    }

    @Test
    public void testPushDownAboveSmallBroadcastJoinKeepsDistribution() throws Exception {
        // Pushing to pd_fact_dk itself is refused by the small broadcast join NDV limit, so the aggregation lands on
        // `pd_fact_dk JOIN pd_small`, grouped by dk, which is the distribution of its rows: no shuffle is added.
        stats("pd_fact_dk", 600_000_000L, "id", 600_000_000L, "dk", 1_000_000, "sk", 10);
        stats("pd_small", 10L, "k", 10);
        stats("pd_dim", 1_000_000L, "k", 1_000_000, "n", 25);
        String plan = getFragmentPlan("select d.n, count(*) from pd_fact_dk f join [broadcast] pd_small s on f.sk = s.k " +
                "join [broadcast] pd_dim d on f.dk = d.k group by d.n");
        Assertions.assertTrue(aggNum(plan) > 2, plan);
    }

    @Test
    public void testPushDownBelowForcedShuffleJoin() throws Exception {
        // The hint shuffles all 600M fact rows anyway: the push down shuffles 1M groups of k instead, and saves the
        // join probe.
        stats("pd_fact", 600_000_000L, "id", 600_000_000L, "k", 1_000_000);
        stats("pd_dim", 1_000_000L, "k", 1_000_000, "n", 25);
        String plan = getFragmentPlan(
                "select d.n, count(*) from pd_fact f join [shuffle] pd_dim d on f.k = d.k group by d.n");
        Assertions.assertTrue(aggNum(plan) > 2, plan);
    }

    @Test
    public void testPushDownBelowJoinTooBigToBroadcast() throws Exception {
        // pd_dim is over the broadcast row limit, so the plan without the push down shuffles the fact rows too.
        stats("pd_fact", 600_000_000L, "id", 600_000_000L, "k", 1_000_000);
        stats("pd_dim", 100_000_000L, "k", 1_000_000, "n", 25);
        String plan = getFragmentPlan("select d.n, count(*) from pd_fact f join pd_dim d on f.k = d.k group by d.n");
        Assertions.assertTrue(aggNum(plan) > 2, plan);
    }

    @Test
    public void testLocalPushDownShufflesNothing() throws Exception {
        // a local-only pushed aggregation adds no shuffle, so the check that guards against one does not apply
        connectContext.getSessionVariable().setCboPushDownAggregate("local");
        stats("pd_fact", 600_000_000L, "id", 600_000_000L, "k", 1_000_000);
        stats("pd_dim", 1_000_000L, "k", 1_000_000, "n", 25);
        String plan = getFragmentPlan("select d.n, count(*) from pd_fact f join pd_dim d on f.k = d.k group by d.n");
        Assertions.assertTrue(aggNum(plan) > 2, plan);
    }

    @Test
    public void testCheckReductionOff() throws Exception {
        connectContext.getSessionVariable().setCboPushDownAggregateCheckReduction(false);
        try {
            stats("pd_fact", 600_000_000L, "id", 600_000_000L, "k", 1_000_000);
            stats("pd_dim", 1_000_000L, "k", 1_000_000, "n", 25);
            String plan = getFragmentPlan("select d.n, count(*) from pd_fact f join pd_dim d on f.k = d.k group by d.n");
            Assertions.assertTrue(aggNum(plan) > 2, plan);
        } finally {
            connectContext.getSessionVariable().setCboPushDownAggregateCheckReduction(true);
        }
    }
}
