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

import com.starrocks.catalog.LocalTablet;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.RangeDistributionInfo;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.Tablet;
import com.starrocks.catalog.TabletRange;
import com.starrocks.catalog.Tuple;
import com.starrocks.catalog.Variant;
import com.starrocks.common.Range;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.planner.OlapScanNode;
import com.starrocks.qe.PrepareStmtContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.PrepareStmtPlanner;
import com.starrocks.sql.analyzer.Analyzer;
import com.starrocks.sql.ast.ExecuteStmt;
import com.starrocks.sql.ast.PrepareStmt;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.optimizer.statistics.Bucket;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.Histogram;
import com.starrocks.sql.optimizer.statistics.StatisticStorage;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.type.IntegerType;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class RangeSingleTabletPlanTest extends DistributedEnvPlanTestBase {
    private Histogram tenants = new Histogram(
            List.of(new Bucket(20, 25, 300_000L, 40_000L), new Bucket(30, 99, 76_260_000L, 20_000L)),
            Map.of("10", 3_500_000L, "100", 240_000L, "500", 80_000_000L));
    private SessionVariable savedVariables;
    private StatisticStorage savedStorage;

    @BeforeAll
    public static void beforeClass() throws Exception {
        DistributedEnvPlanTestBase.beforeClass();
        for (String name : List.of("events_range", "events_hash", "events_pk")) {
            boolean primary = name.equals("events_pk");
            starRocksAssert.withTable("create table " + name + " (tenant bigint not null, ts bigint not null, kind int) "
                    + (primary ? "primary" : "duplicate") + " key(tenant, ts) distributed by hash(tenant) buckets 2 "
                    + (primary ? "order by(ts) " : "") + "properties('replication_num'='1')");
            OlapTable table = (OlapTable) connectContext.getGlobalStateMgr().getLocalMetastore().getDb("test").getTable(name);
            Partition partition = table.getPartitions().iterator().next();
            PhysicalPartition physical = partition.getDefaultPhysicalPartition();
            long version = Partition.PARTITION_INIT_VERSION + 1;
            physical.setVisibleVersion(version, System.currentTimeMillis());
            physical.setDataVersion(version);
            MaterializedIndex index = physical.getLatestBaseIndex();
            index.setRowCount(160_000_000L);
            for (Tablet tablet : index.getTablets()) {
                ((LocalTablet) tablet).getImmutableReplicas().forEach(replica -> {
                    replica.updateVersionInfo(version, -1, version);
                    replica.updateStat(0, 80_000_000L, 1, 0);
                });
            }
            if (!name.equals("events_hash")) {
                // Give the two real tablets adjacent ranges on (tenant, ts).
                table.setDefaultDistributionInfo(new RangeDistributionInfo());
                partition.setDistributionInfo(table.getDefaultDistributionInfo());
                Tuple split = new Tuple(List.of(Variant.of(IntegerType.BIGINT, "500"), Variant.of(IntegerType.BIGINT, "0")));
                index.getTablets().get(0).setRange(new TabletRange(Range.of(null, split, false, false)));
                index.getTablets().get(1).setRange(new TabletRange(Range.of(split, null, true, false)));
            }
        }
    }

    @BeforeEach
    public void setUpStats() {
        savedVariables = connectContext.getSessionVariable();
        connectContext.setSessionVariable((SessionVariable) savedVariables.clone());
        savedStorage = connectContext.getGlobalStateMgr().getStatisticStorage();
        connectContext.getGlobalStateMgr().setStatisticStorage(new StatisticStorage() {
            @Override
            public ColumnStatistic getColumnStatistic(Table table, String column) {
                return column.equals("tenant") ? new ColumnStatistic(1, 500, 0, 8, 400) : ColumnStatistic.unknown();
            }

            @Override
            public List<ColumnStatistic> getColumnStatistics(Table table, List<String> columns) {
                return columns.stream().map(column -> getColumnStatistic(table, column)).toList();
            }

            @Override
            public void addColumnStatistic(Table table, String column, ColumnStatistic statistic) {
            }

            @Override
            public Map<String, Histogram> getHistogramStatistics(Table table, List<String> columns) {
                return tenants != null && columns.contains("tenant") ? Map.of("tenant", tenants) : Map.of();
            }
        });
    }

    @AfterEach
    public void restore() {
        connectContext.setSessionVariable(savedVariables);
        connectContext.getGlobalStateMgr().setStatisticStorage(savedStorage);
    }

    @Test
    public void testSkewedTenants() throws Exception {
        assertSingle("tenant = 100");
        assertDistributed("tenant = 10");
        assertDistributed("tenant = 10 and ts between 1 and 2 and kind = 1");
    }

    @Test
    public void testRangeBounds() throws Exception {
        assertSingle("tenant >= 20 and tenant < 30");
        assertSingle("tenant = 22");
        assertDistributed("tenant >= 20 and tenant <= 30");
        assertDistributed("tenant between 10 and 25");
        assertDistributed("tenant = 31");
        assertDistributed("tenant = 9");
    }

    @Test
    public void testRoutingKeyDoesNotBoundPhysicalScan() throws Exception {
        // Tenant prunes the PK range, but the scan is ordered by ts.
        assertContains(getFragmentPlan(query("events_pk", "tenant = 100")),
                "tabletRatio=1/2", "AGGREGATE (update serialize)", "EXCHANGE");
    }

    @Test
    public void testHistoricalScanUsesTabletRowCount() throws Exception {
        assertSingle("tenant = 100");
        assertContains(getFragmentPlan(query("events_range before '12345'", "tenant = 100")),
                "tabletRatio=1/2", "AGGREGATE (update serialize)", "EXCHANGE");
    }

    @Test
    public void testLargeIntegerRange() throws Exception {
        // The hot key rounds to the excluded lower bound when represented as a double.
        tenants = new Histogram(List.of(), Map.of("9007199254740993", 20_000_000L, "9007199254740994", 1L));
        assertDistributed("tenant > 9007199254740992 and tenant < 9007199254740996");
        assertSingle("tenant = 9007199254740994");

        // The histogram may already have rounded a bucket endpoint to the exclusive upper bound.
        tenants = new Histogram(List.of(new Bucket(9007199254740996D, 9007199254740996D, 20_000_000L, 1L)),
                Map.of("9007199254740994", 1L));
        assertDistributed("tenant >= 9007199254740994 and tenant < 9007199254740996");
    }

    @Test
    public void testDirectOutput() throws Exception {
        // Use plain scans so no other operator imposes its own gather.
        assertContains(getFragmentPlan("select kind from events_range where tenant = 10"), "EXCHANGE");
        ExecPlan small = getExecPlan("select kind from events_range where tenant = 100");
        assertNotContains(small.getExplainString(TExplainLevel.NORMAL), "EXCHANGE");
        assertEquals(1, small.getFragments().size());

        // A selective non-key predicate or a limit cannot discount the leading key.
        ExecPlan limited = getExecPlan("select kind from events_range where tenant = 10 and kind = 1 limit 2");
        assertTrue(((OlapScanNode) limited.getScanNodes().get(0)).getSingleTabletRangeTooLarge().orElseThrow());
        assertContains(limited.getExplainString(TExplainLevel.NORMAL), "EXCHANGE");
    }

    @Test
    public void testTopNScanSize() throws Exception {
        // Split Top-N builds its own merge exchange before the direct-output check.
        // Check the scan decision independently of that ordering requirement.
        String sql = "select kind from events_range where tenant = %d order by kind limit 2";
        ExecPlan small = getExecPlan(String.format(sql, 100));
        ExecPlan hot = getExecPlan(String.format(sql, 10));
        assertFalse(((OlapScanNode) small.getScanNodes().get(0)).getSingleTabletRangeTooLarge().orElseThrow());
        assertTrue(((OlapScanNode) hot.getScanNodes().get(0)).getSingleTabletRangeTooLarge().orElseThrow());
        assertContains(hot.getExplainString(TExplainLevel.NORMAL), "MERGING-EXCHANGE");
    }

    @Test
    public void testCachedPointQueryRechecksRangeSize() throws Exception {
        connectContext.getSessionVariable().setEnablePrepareStmt(true);
        PrepareStmt stmt = (PrepareStmt) UtFrameUtils.parseStmtWithNewParser(
                "prepare range_lookup from select kind from events_range where tenant = ? and ts = ?", connectContext);
        connectContext.putPreparedStmt(stmt.getName(), new PrepareStmtContext(stmt, connectContext, null));
        try {
            // Both tenants prune to the same tablet, but only the smaller one can use direct output.
            ExecPlan hot = executeLookup(stmt, 10);
            assertContains(hot.getExplainString(TExplainLevel.NORMAL), "tabletRatio=1/2", "EXCHANGE");
            ExecPlan small = executeLookup(stmt, 100);
            assertSame(hot.getPhysicalPlan(), small.getPhysicalPlan());
            assertNotContains(small.getExplainString(TExplainLevel.NORMAL), "EXCHANGE");
            ExecPlan hotAgain = executeLookup(stmt, 10);
            assertSame(hot.getPhysicalPlan(), hotAgain.getPhysicalPlan());
            assertContains(hotAgain.getExplainString(TExplainLevel.NORMAL), "EXCHANGE");
        } finally {
            connectContext.removePreparedStmt(stmt.getName());
        }
    }

    private static ExecPlan executeLookup(PrepareStmt stmt, long tenant) {
        connectContext.setQueryId(UUIDUtil.genUUID());
        connectContext.setExecutionId(UUIDUtil.toTUniqueId(connectContext.getQueryId()));
        connectContext.setThreadLocalInfo();
        List<Expr> params = List.of(new IntLiteral(tenant, IntegerType.BIGINT), new IntLiteral(1, IntegerType.BIGINT));
        ExecuteStmt execute = new ExecuteStmt(stmt.getName(), params);
        Analyzer.analyze(execute, connectContext);
        return PrepareStmtPlanner.plan(execute, stmt.assignValues(params), connectContext);
    }

    @Test
    public void testSessionThreshold() throws Exception {
        connectContext.getSessionVariable().setOneTabletOptMaxTabletRows(240_000);
        assertSingle("tenant = 100");
        connectContext.getSessionVariable().setOneTabletOptMaxTabletRows(239_999);
        assertDistributed("tenant = 100");
        connectContext.getSessionVariable().setOneTabletOptMaxTabletRows(0);
        assertDistributed("tenant = 100");
        connectContext.getSessionVariable().setOneTabletOptMaxTabletRows(-1);
        assertSingle("tenant = 10");
    }

    @Test
    public void testRangeCapOnlyRelaxesOversizedTablets() throws Exception {
        tenants = new Histogram(List.of(), Map.of("10", 1_048_576L, "100", 1_048_577L));
        assertSingle("tenant = 10");
        assertDistributed("tenant = 100");
        connectContext.getSessionVariable().setOneTabletOptMaxTabletRows(80_000_000);
        assertSingle("tenant = 100");
    }

    @Test
    public void testMissingHistogram() throws Exception {
        // Even the hot tenant would look small at the table-wide average of 400K rows.
        tenants = null;
        assertDistributed("tenant = 10");
        assertDistributed("tenant = 100");
    }

    @Test
    public void testFallbacks() throws Exception {
        assertContains(getFragmentPlan(query("events_range", "tenant in (100, 500)")), "tabletRatio=2/2", "EXCHANGE");
        assertContains(getFragmentPlan(query("events_hash", "tenant = 100")), "tabletRatio=1/2", "EXCHANGE");
        long firstTablet = getOlapTable("events_range").getPartitions().iterator().next()
                .getDefaultPhysicalPartition().getLatestBaseIndex().getTablets().get(0).getId();
        assertContains(getFragmentPlan(query("events_range tablet(" + firstTablet + ")", "ts = 100 and kind = 1")),
                "tabletRatio=1/2", "EXCHANGE");
        connectContext.getGlobalStateMgr().setStatisticStorage(savedStorage);
        assertDistributed("tenant = 100");
    }

    private static String query(String table, String predicate) {
        return "select kind, count(*) from " + table + " where " + predicate + " group by kind";
    }

    private void assertSingle(String predicate) throws Exception {
        ExecPlan plan = getExecPlan(query("events_range", predicate));
        String explain = plan.getExplainString(TExplainLevel.NORMAL);
        assertContains(explain, "tabletRatio=1/2", "AGGREGATE (update finalize)");
        assertNotContains(explain, "EXCHANGE");
        assertEquals(1, plan.getFragments().size(), explain);
    }

    private void assertDistributed(String predicate) throws Exception {
        String explain = getFragmentPlan(query("events_range", predicate));
        assertContains(explain, "tabletRatio=1/2", "AGGREGATE (update serialize)", "AGGREGATE (merge finalize)", "EXCHANGE");
    }
}
