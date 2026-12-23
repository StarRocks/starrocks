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

import com.google.gson.GsonBuilder;
import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.LocalTablet;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PartitionNames;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.Table;
import com.starrocks.common.FeConstants;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.OptimizerFactory;
import com.starrocks.sql.optimizer.base.ColumnIdentifier;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.dump.QueryDumpInfo;
import com.starrocks.sql.optimizer.dump.QueryDumpSerializer;
import com.starrocks.sql.optimizer.operator.logical.LogicalAggregationOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalOlapScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalProjectOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.rule.transformation.RewriteSimpleAggToMetaScanRule;
import com.starrocks.sql.optimizer.statistics.ColumnMinMaxMgr;
import com.starrocks.sql.optimizer.statistics.IMinMaxStatsMgr;
import com.starrocks.sql.optimizer.statistics.StatsVersion;
import com.starrocks.sql.optimizer.transformer.LogicalPlan;
import com.starrocks.statistic.StatisticUtils;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;

public class AggregateMetaTest extends PlanTestBase {

    @Test
    public void testAggregateMinMaxMeta() throws Exception {
        new MockUp<ColumnMinMaxMgr>() {
            @Mock
            public Optional<IMinMaxStatsMgr.ColumnMinMax> getStats(ColumnIdentifier identifier, StatsVersion version) {
                return Optional.of(new IMinMaxStatsMgr.ColumnMinMax("1", "200"));
            }
        };

        connectContext.getSessionVariable().setEnableRewriteSimpleAggToMetaScan(true);
        String sql = "SELECT MAX(v2), MIN(v3) FROM t0";
        String plan = getFragmentPlan(sql);

        assertContains(plan, "  1:Project\n"
                + "  |  <slot 4> : 200\n"
                + "  |  <slot 5> : 1\n"
                + "  |  \n"
                + "  0:UNION\n"
                + "     constant exprs: \n"
                + "         1");
        new MockUp<ColumnMinMaxMgr>() {
            @Mock
            public Optional<IMinMaxStatsMgr.ColumnMinMax> getStats(ColumnIdentifier identifier, StatsVersion version) {
                if (identifier.getColumnName().getId().equals("v3")) {
                    return Optional.of(new IMinMaxStatsMgr.ColumnMinMax("1", "200"));
                } else {
                    return Optional.empty();
                }
            }
        };
        plan = getFragmentPlan(sql);
        assertContains(plan, "  2:Project\n" +
                "  |  <slot 4> : 4: max\n" +
                "  |  <slot 5> : 1\n" +
                "  |  \n" +
                "  1:AGGREGATE (update finalize)\n" +
                "  |  output: max(2: v2)\n" +
                "  |  group by:");
    }

    @Test
    public void testCaptureColumnMinMaxIntoQueryDump() throws Exception {
        OlapTable t0 = (OlapTable) starRocksAssert.getTable("test", "t0");
        // Seed the real replay path (no BE) so the meta-scan rule accepts the min/max and the capture hook fires;
        // this also exercises the ColumnMinMaxMgr.getStats replay short-circuit.
        ColumnMinMaxMgr.replayPut(t0.getId(), ColumnId.create("v2"), new IMinMaxStatsMgr.ColumnMinMax("1", "200"));
        ColumnMinMaxMgr.replayPut(t0.getId(), ColumnId.create("v3"), new IMinMaxStatsMgr.ColumnMinMax("1", "200"));
        connectContext.getSessionVariable().setEnableRewriteSimpleAggToMetaScan(true);
        connectContext.getSessionVariable().setEnableQueryDump(true);
        try {
            getFragmentPlan("SELECT MAX(v2), MIN(v3) FROM t0");
            QueryDumpInfo dumpInfo = (QueryDumpInfo) connectContext.getDumpInfo();
            Assertions.assertTrue(dumpInfo.getTableColumnMinMaxMap().values().stream()
                            .anyMatch(m -> m.containsKey("v2") && m.containsKey("v3")),
                    "meta-scan rewrite should capture v2/v3 min/max into the dump");
            String json = new GsonBuilder()
                    .registerTypeAdapter(QueryDumpInfo.class, new QueryDumpSerializer())
                    .create().toJson(dumpInfo, QueryDumpInfo.class);
            Assertions.assertTrue(json.contains("column_min_max") && json.contains("200"),
                    "serialized dump should carry a column_min_max section, json:\n" + json);
        } finally {
            connectContext.getSessionVariable().setEnableRewriteSimpleAggToMetaScan(false);
            connectContext.getSessionVariable().setEnableQueryDump(false);
            ColumnMinMaxMgr.clearReplayMinMax();
        }
    }

    @Test
    public void testAggregateMinMaxMetaDatetimeTypeFallback() throws Exception {
        new MockUp<StatisticUtils>() {
            @Mock
            public LocalDateTime getTableLastUpdateTime(Table table) {
                return LocalDateTime.now();
            }
        };
        new MockUp<ColumnMinMaxMgr>() {
            @Mock
            public Optional<IMinMaxStatsMgr.ColumnMinMax> getStats(ColumnIdentifier identifier, StatsVersion version) {
                if ("t1b".equals(identifier.getColumnName().getId())) {
                    return Optional.of(new IMinMaxStatsMgr.ColumnMinMax("0", "100"));
                }
                return Optional.empty();
            }
        };

        connectContext.getSessionVariable().setEnableRewriteSimpleAggToMetaScan(true);
        connectContext.getSessionVariable().setScanOlapPartitionNumLimit(0);
        String sql = "SELECT min(id_datetime), max(t1b) FROM test_all_type_not_null";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  2:Project\n" +
                "  |  <slot 11> : 11: min\n" +
                "  |  <slot 12> : 100\n" +
                "  |  \n" +
                "  1:AGGREGATE (update finalize)\n" +
                "  |  output: min(8: id_datetime)\n" +
                "  |  group by: \n" +
                "  |  \n" +
                "  0:OlapScanNode");
    }

    @Test
    public void testAggregateCountMeta() throws Exception {
        new MockUp<MaterializedIndex>() {
            @Mock
            public long getRowCount() {
                return 3;
            }
        };
        // The COUNT(*) fold no longer trusts a wall-clock stamp from TabletStatMgr, nor the row count
        // cached on the index: it sums the tablets, and each must produce a count a stat collection
        // proved was computed from that partition's visible version (issue #72271). t0 has 3 tablets,
        // so one row apiece keeps the folded total at the 3 this test asserts.
        new MockUp<LocalTablet>() {
            @Mock
            public long getRowCountAtVersion(long version) {
                return 1;
            }
        };
        connectContext.getSessionVariable().setEnableRewriteSimpleAggToMetaScan(true);
        String sql = "SELECT COUNT() FROM t0";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  1:Project\n" +
                "  |  <slot 4> : 3\n" +
                "  |  \n" +
                "  0:UNION\n" +
                "     constant exprs: \n" +
                "         1");
        sql = "SELECT cast(9 as INT), cast(226237 as BIGINT), cast(COUNT(1) as BIGINT), cast(COUNT(1)\n" +
                "* 1024 as BIGINT), hex(hll_serialize(hll_empty())), cast(0 as BIGINT), '', '' , cast(-1 as BIGINT) FROM " +
                "(select `v1` as column_key from `t0` partition `t0`) tt;";
        plan = getFragmentPlan(sql);
        assertContains(plan, "  1:Project\n" +
                "  |  <slot 4> : 3\n" +
                "  |  <slot 5> : 9\n" +
                "  |  <slot 6> : 226237\n" +
                "  |  <slot 7> : 3072\n" +
                "  |  <slot 8> : hex(hll_serialize(hll_empty()))\n" +
                "  |  <slot 9> : 0\n" +
                "  |  <slot 11> : ''\n" +
                "  |  <slot 12> : -1\n" +
                "  |  \n" +
                "  0:UNION\n" +
                "     constant exprs: \n" +
                "         1");
        starRocksAssert.withTable("CREATE TABLE `t_bug` (\n" +
                "  `k1` varchar(65533) NULL COMMENT \"\"\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`k1`)\n" +
                "DISTRIBUTED BY HASH(`k1`) BUCKETS 1\n" +
                "PROPERTIES (\n" +
                "\"compression\" = \"LZ4\",\n" +
                "\"fast_schema_evolution\" = \"true\",\n" +
                "\"replicated_storage\" = \"true\",\n" +
                "\"replication_num\" = \"1\"\n" +
                ");");

        sql = "SELECT COUNT(), hex(1) FROM t_bug";
        String thriftPlan = getThriftPlan(sql);
        assertContains(thriftPlan, "union_node:TUnionNode(tuple_id:0,");
        String descTbl = getDescTbl(sql);
        assertContains(descTbl, "TSlotDescriptor(id:6, parent:0, " +
                "slotType:TTypeDesc(types:[TTypeNode(type:SCALAR, scalar_type:TScalarType(type:BIGINT))])");
    }

    @Test
    public void testDisableCountMetaFastPathForRangeDistributionTable() throws Exception {
        new MockUp<MaterializedIndex>() {
            @Mock
            public long getRowCount() {
                return 3;
            }
        };
        // The COUNT(*) fold no longer trusts a wall-clock stamp from TabletStatMgr, nor the row count
        // cached on the index: it sums the tablets, and each must produce a count a stat collection
        // proved was computed from that partition's visible version (issue #72271). t0 has 3 tablets,
        // so one row apiece keeps the folded total at the 3 this test asserts.
        new MockUp<LocalTablet>() {
            @Mock
            public long getRowCountAtVersion(long version) {
                return 1;
            }
        };

        boolean oldEnableRangeDistribution = connectContext.getSessionVariable().isEnableRangeDistribution();
        boolean oldEnableRewriteSimpleAggToMetaScan = connectContext.getSessionVariable().isEnableRewriteSimpleAggToMetaScan();
        connectContext.getSessionVariable().setEnableRewriteSimpleAggToMetaScan(true);
        connectContext.getSessionVariable().setEnableRangeDistribution(true);
        try {
            String createTableSql = "CREATE TABLE `t_range_dist_dup` (\n" +
                    "  `k1` int NOT NULL COMMENT \"\",\n" +
                    "  `v1` int NULL\n" +
                    ") ENGINE=OLAP\n" +
                    "DUPLICATE KEY(`k1`)\n" +
                    "PROPERTIES (\n" +
                    "\"replication_num\" = \"1\"\n" +
                    ");";
            starRocksAssert.withTable(createTableSql, (tbl) -> {
                OlapTable table = getOlapTable((String) tbl);
                Assertions.assertTrue(table.isRangeDistribution(), "Expect range distribution table: " + tbl);

                String plan = getFragmentPlan("SELECT COUNT(*) FROM " + tbl);
                assertContains(plan, "OlapScanNode", "TABLE: " + tbl);
                assertNotContains(plan, "MetaScan");
                assertNotContains(plan, "constant exprs");

                // COUNT(1) has the same semantics as COUNT(*) and may share the same fast path
                plan = getFragmentPlan("SELECT COUNT(1) FROM " + tbl);
                assertContains(plan, "OlapScanNode", "TABLE: " + tbl);
                assertNotContains(plan, "MetaScan");
                assertNotContains(plan, "constant exprs");

                // Segment metadata covers the rows of every tablet that shares the segment after a split.
                long tabletId = firstTabletId(table);
                for (String query : List.of(
                        "SELECT COUNT(k1) FROM " + tbl,
                        "SELECT COUNT(k1), MIN(k1) FROM " + tbl,
                        "SELECT MIN(k1) FROM " + tbl + " TABLET (" + tabletId + ")")) {
                    plan = getFragmentPlan(query);
                    assertContains(plan, "OlapScanNode", "TABLE: " + tbl);
                    assertNotContains(plan, "MetaScan");
                    assertNotContains(plan, "constant exprs");
                }
                assertContains(getFragmentPlan("SELECT MIN(k1) FROM " + tbl), "MetaScan");
            });
        } finally {
            connectContext.getSessionVariable().setEnableRangeDistribution(oldEnableRangeDistribution);
            connectContext.getSessionVariable().setEnableRewriteSimpleAggToMetaScan(oldEnableRewriteSimpleAggToMetaScan);
        }
    }

    @Test
    public void testCountTabletHintStaysOnMetaScan() throws Exception {
        mockProvenTabletRowCount();
        boolean oldRewrite = connectContext.getSessionVariable().isEnableRewriteSimpleAggToMetaScan();
        connectContext.getSessionVariable().setEnableRewriteSimpleAggToMetaScan(true);
        boolean created = false;
        try {
            OlapTable table = createUnpartitionedTable("t_rb1437_tab");
            created = true;
            long tabletId = firstTabletId(table);
            long folded = provenRows(table);
            String plan = getFragmentPlan("SELECT COUNT(*) FROM t_rb1437_tab TABLET (" + tabletId + ")");
            assertContains(plan, "MetaScan", "TabletIds: [" + tabletId + "]");
            assertNotContains(plan, "constant exprs");

            plan = getFragmentPlan("SELECT COUNT(*) FROM t_rb1437_tab");
            assertFoldedCount(plan, folded);
        } finally {
            if (created) {
                starRocksAssert.dropTable("t_rb1437_tab");
            }
            connectContext.getSessionVariable().setEnableRewriteSimpleAggToMetaScan(oldRewrite);
        }
    }

    @Test
    public void testCountPartitionClauseUsesMetaScan() throws Exception {
        mockProvenTabletRowCount();
        boolean oldRewrite = connectContext.getSessionVariable().isEnableRewriteSimpleAggToMetaScan();
        connectContext.getSessionVariable().setEnableRewriteSimpleAggToMetaScan(true);
        boolean created = false;
        try {
            OlapTable table = createRangeTable("t_rb1437_part");
            created = true;
            setDataVersion(table, "p1");
            setDataVersion(table, "p2");
            long folded = provenRows(table);

            String plan = getFragmentPlan("SELECT COUNT(*) FROM t_rb1437_part PARTITION (p1)");
            assertContains(plan, "MetaScan", "Partitions: [p1]\n");
            assertNotContains(plan, "constant exprs");
            plan = getFragmentPlan("SELECT COUNT(*) FROM t_rb1437_part PARTITION (p3)");
            assertContains(plan, "MetaScan", "Partitions: [p3]\n");
            assertNotContains(plan, "constant exprs");
            // p1 and p2 are every partition that has data, so the count still folds.
            plan = getFragmentPlan("SELECT COUNT(*) FROM t_rb1437_part PARTITION (p1, p2)");
            assertFoldedCount(plan, folded);
            plan = getFragmentPlan("SELECT COUNT(*) FROM t_rb1437_part");
            assertFoldedCount(plan, folded);
        } finally {
            if (created) {
                starRocksAssert.dropTable("t_rb1437_part");
            }
            connectContext.getSessionVariable().setEnableRewriteSimpleAggToMetaScan(oldRewrite);
        }
    }

    @Test
    public void testCountPartitionClauseSkipsPrunedPartition() throws Exception {
        boolean oldRewrite = connectContext.getSessionVariable().isEnableRewriteSimpleAggToMetaScan();
        connectContext.getSessionVariable().setEnableRewriteSimpleAggToMetaScan(true);
        // A predicate on the partition column is only removed when that column is not a distribution column.
        starRocksAssert.withTable("CREATE TABLE t_count_pruned (k1 date NOT NULL, v int NOT NULL)\n" +
                "DUPLICATE KEY(k1)\n" +
                "PARTITION BY RANGE(k1) (\n" +
                "  PARTITION p1 VALUES LESS THAN (\"2020-07-01\"),\n" +
                "  PARTITION p2 VALUES LESS THAN (\"2020-08-01\"),\n" +
                "  PARTITION p3 VALUES LESS THAN (\"2020-09-01\")\n" +
                ")\n" +
                "DISTRIBUTED BY HASH(v) BUCKETS 3\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
        try {
            OlapTable table = (OlapTable) starRocksAssert.getTable("test", "t_count_pruned");
            for (Partition partition : table.getPartitions()) {
                UtFrameUtils.setPartitionVersion(partition, 2);
            }
            // The predicate prunes p1 and covers the whole of p2.
            String plan = getFragmentPlan("SELECT COUNT(*) FROM t_count_pruned PARTITION (p1, p2) " +
                    "WHERE k1 >= '2020-07-01' AND k1 < '2020-08-01'");
            assertContains(plan, "MetaScan", "Partitions: [p2]\n");
        } finally {
            starRocksAssert.dropTable("t_count_pruned");
            connectContext.getSessionVariable().setEnableRewriteSimpleAggToMetaScan(oldRewrite);
        }
    }

    @Test
    public void testCountPartitionNameCaseUsesCanonicalMetaScan() throws Exception {
        mockProvenTabletRowCount();
        boolean oldRewrite = connectContext.getSessionVariable().isEnableRewriteSimpleAggToMetaScan();
        connectContext.getSessionVariable().setEnableRewriteSimpleAggToMetaScan(true);
        boolean created = false;
        try {
            OlapTable table = createRangeTable("t_rb1437_case");
            created = true;
            setDataVersion(table, "p1");
            setDataVersion(table, "p2");
            long tabletId = table.getPartition("p1").getDefaultPhysicalPartition()
                    .getQueryableBaseIndex().getTablets().get(0).getId();

            String plan = getFragmentPlan("SELECT COUNT(*) FROM t_rb1437_case PARTITION (P1)");
            assertContains(plan, "MetaScan", "Partitions: [p1]\n");
            assertNotContains(plan, "constant exprs");

            plan = getFragmentPlan("SELECT COUNT(*) FROM t_rb1437_case PARTITION (P1, P2) TABLET (" + tabletId + ")");
            assertContains(plan, "MetaScan", "Partitions: [p1, p2]\n", "TabletIds: [" + tabletId + "]");
            assertNotContains(plan, "constant exprs");
        } finally {
            if (created) {
                starRocksAssert.dropTable("t_rb1437_case");
            }
            connectContext.getSessionVariable().setEnableRewriteSimpleAggToMetaScan(oldRewrite);
        }
    }

    @Test
    public void testCountTemporaryPartitionUsesMetaScan() throws Exception {
        mockProvenTabletRowCount();
        boolean oldRewrite = connectContext.getSessionVariable().isEnableRewriteSimpleAggToMetaScan();
        boolean oldUnitTestView = FeConstants.unitTestView;
        connectContext.getSessionVariable().setEnableRewriteSimpleAggToMetaScan(true);
        // A view cannot carry TEMPORARY PARTITION, and the plan helper re-analyzes the SQL as one.
        FeConstants.unitTestView = false;
        boolean created = false;
        try {
            OlapTable table = createTempTable("t_rb1437_temp");
            created = true;
            setDataVersion(table, "p1");
            setDataVersion(table, "tp1", true);
            long folded = provenRows(table);

            String plan = getFragmentPlan("SELECT COUNT(*) FROM t_rb1437_temp TEMPORARY PARTITION (tp1)");
            assertContains(plan, "MetaScan", "Partitions: [tp1]\n");
            assertNotContains(plan, "constant exprs");
            plan = getFragmentPlan("SELECT COUNT(*) FROM t_rb1437_temp");
            assertFoldedCount(plan, folded);
        } finally {
            FeConstants.unitTestView = oldUnitTestView;
            if (created) {
                starRocksAssert.dropTable("t_rb1437_temp");
            }
            connectContext.getSessionVariable().setEnableRewriteSimpleAggToMetaScan(oldRewrite);
        }
    }

    @Test
    public void testUnprunedPartitionClauseDoesNotFoldCount() throws Exception {
        mockProvenTabletRowCount();
        boolean created = false;
        try {
            OlapTable table = createUnpartitionedTable("t_rb1437_direct");
            created = true;
            QueryStatement statement = (QueryStatement) UtFrameUtils.parseStmtWithNewParser(
                    "SELECT COUNT(*) FROM t_rb1437_direct", connectContext);
            ColumnRefFactory factory = new ColumnRefFactory();
            LogicalPlan logicalPlan = UtFrameUtils.getQueryLogicalPlan(connectContext, factory, statement);
            OptExpression agg = findAggregation(logicalPlan.getRoot());
            Assertions.assertNotNull(agg, "no aggregation in " + logicalPlan.getRoot().getOp().getOpType());
            Assertions.assertInstanceOf(LogicalProjectOperator.class, agg.inputAt(0).getOp());
            LogicalOlapScanOperator scan = (LogicalOlapScanOperator) agg.inputAt(0).inputAt(0).getOp();
            // The logical plan has not been through partition prune yet.
            Assertions.assertNull(scan.getSelectedPartitionId());
            Assertions.assertNull(scan.getPartitionNames());

            OptimizerContext context = OptimizerFactory.mockContext(connectContext, factory);
            RewriteSimpleAggToMetaScanRule rule = new RewriteSimpleAggToMetaScanRule();

            LogicalOlapScanOperator narrowed = LogicalOlapScanOperator.builder()
                    .withOperator(scan)
                    .setSelectedPartitionId(null)
                    .setPartitionNames(new PartitionNames(false, List.of("p1")))
                    .build();
            OptExpression narrowedAgg = OptExpression.create(agg.getOp(),
                    OptExpression.create(agg.inputAt(0).getOp(), OptExpression.create(narrowed)));
            Assertions.assertTrue(rule.tryReplaceByMetaData(narrowedAgg, context, factory).isEmpty());

            Optional<OptExpression> folded = rule.tryReplaceByMetaData(agg, context, factory);
            Assertions.assertTrue(folded.isPresent());
            LogicalProjectOperator project = (LogicalProjectOperator) folded.get().getOp();
            long foldedCount = project.getColumnRefMap().values().stream()
                    .filter(ConstantOperator.class::isInstance)
                    .map(ConstantOperator.class::cast)
                    .mapToLong(ConstantOperator::getBigint)
                    .findFirst()
                    .orElseThrow();
            Assertions.assertEquals(provenRows(table), foldedCount);
        } finally {
            if (created) {
                starRocksAssert.dropTable("t_rb1437_direct");
            }
        }
    }

    private OlapTable createUnpartitionedTable(String name) throws Exception {
        starRocksAssert.withTable("CREATE TABLE `" + name + "` (\n" +
                "  `k1` int NOT NULL,\n" +
                "  `v` int NOT NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`k1`)\n" +
                "DISTRIBUTED BY HASH(`k1`) BUCKETS 3\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
        OlapTable table = (OlapTable) starRocksAssert.getTable("test", name);
        for (Partition partition : table.getPartitions()) {
            UtFrameUtils.setPartitionVersion(partition, 2);
        }
        return table;
    }

    private OlapTable createRangeTable(String name) throws Exception {
        starRocksAssert.withTable("CREATE TABLE `" + name + "` (\n" +
                "  `k1` date NOT NULL,\n" +
                "  `v` int NOT NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`k1`)\n" +
                "PARTITION BY RANGE(`k1`) (\n" +
                "  PARTITION p1 VALUES LESS THAN (\"2020-07-01\"),\n" +
                "  PARTITION p2 VALUES LESS THAN (\"2020-08-01\"),\n" +
                "  PARTITION p3 VALUES LESS THAN (\"2020-09-01\")\n" +
                ")\n" +
                "DISTRIBUTED BY HASH(`k1`) BUCKETS 3\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
        return (OlapTable) starRocksAssert.getTable("test", name);
    }

    private OlapTable createTempTable(String name) throws Exception {
        starRocksAssert.withTable("CREATE TABLE `" + name + "` (\n" +
                "  `k1` date NOT NULL,\n" +
                "  `v` int NOT NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`k1`)\n" +
                "PARTITION BY RANGE(`k1`) (\n" +
                "  PARTITION p1 VALUES LESS THAN (\"2020-07-01\"),\n" +
                "  PARTITION p2 VALUES LESS THAN (\"2020-08-01\")\n" +
                ")\n" +
                "DISTRIBUTED BY HASH(`k1`) BUCKETS 3\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
        starRocksAssert.alterTable("ALTER TABLE " + name +
                " ADD TEMPORARY PARTITION tp1 VALUES LESS THAN (\"2020-07-01\")");
        return (OlapTable) starRocksAssert.getTable("test", name);
    }

    private static void setDataVersion(OlapTable table, String partition) {
        setDataVersion(table, partition, false);
    }

    private static void setDataVersion(OlapTable table, String partition, boolean temporary) {
        UtFrameUtils.setPartitionVersion(table.getPartition(partition, temporary), 2);
    }

    private static long firstTabletId(OlapTable table) {
        return table.getPartitions().iterator().next().getDefaultPhysicalPartition()
                .getQueryableBaseIndex().getTablets().get(0).getId();
    }

    private static long provenRows(OlapTable table) {
        long total = 0;
        for (Partition partition : table.getVisiblePartitions()) {
            PhysicalPartition physical = partition.getDefaultPhysicalPartition();
            if (physical.getVisibleVersion() > 1) {
                total += physical.getQueryableBaseIndex().getTablets().size();
            }
        }
        return total;
    }

    private static void assertFoldedCount(String plan, long expected) {
        assertContains(plan, "constant exprs", ": " + expected + "\n");
        assertNotContains(plan, "MetaScan");
    }

    private static void mockProvenTabletRowCount() {
        new MockUp<LocalTablet>() {
            @Mock
            public long getRowCountAtVersion(long version) {
                return version > 1 ? 1 : 0;
            }
        };
    }

    private static OptExpression findAggregation(OptExpression root) {
        if (root.getOp() instanceof LogicalAggregationOperator) {
            return root;
        }
        for (OptExpression input : root.getInputs()) {
            OptExpression found = findAggregation(input);
            if (found != null) {
                return found;
            }
        }
        return null;
    }
}
