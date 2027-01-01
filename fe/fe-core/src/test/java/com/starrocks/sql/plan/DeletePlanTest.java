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

import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.Table;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.connector.ConnectorMetadata;
import com.starrocks.connector.MockedMetadataMgr;
import com.starrocks.connector.iceberg.MockIcebergMetadata;
import com.starrocks.planner.IcebergScanNode;
import com.starrocks.planner.PlanFragment;
import com.starrocks.planner.PlanNode;
import com.starrocks.planner.ProjectNode;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.QueryState;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.qe.scheduler.dag.ExecutionFragment;
import com.starrocks.qe.scheduler.dag.FragmentInstance;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.StatementPlanner;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.optimizer.dump.QueryDumpInfo;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.thrift.TPartitionType;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class DeletePlanTest extends PlanTestBase {
    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        ConnectorPlanTestBase.mockCatalog(connectContext, MockIcebergMetadata.MOCKED_ICEBERG_CATALOG_NAME);
<<<<<<< HEAD
=======
        String columns = "  `k1` date NOT NULL,\n" +
                "  `city` varchar(20) NOT NULL,\n" +
                "  `pk` bigint NOT NULL,\n" +
                "  `v1` bigint NULL\n" +
                ") ENGINE=OLAP\n" +
                "PRIMARY KEY(`k1`, `city`, `pk`)\n";
        String distribution = "DISTRIBUTED BY HASH(`pk`) BUCKETS 3\n" +
                "PROPERTIES (\"replication_num\" = \"1\");";
        starRocksAssert.withTable("CREATE TABLE `tprimary_range_for_delete` (\n" + columns +
                "PARTITION BY RANGE(`k1`) (\n" +
                "  PARTITION p1 VALUES LESS THAN ('2025-02-01'),\n" +
                "  PARTITION p2 VALUES LESS THAN ('2025-03-01'),\n" +
                "  PARTITION p3 VALUES LESS THAN ('2025-04-01')\n" +
                ")\n" + distribution);
        starRocksAssert.withTable("CREATE TABLE `tprimary_multi_range_for_delete` (\n" + columns +
                "PARTITION BY RANGE(`k1`, `pk`) (\n" +
                "  PARTITION p1 VALUES LESS THAN ('2025-02-01', '100'),\n" +
                "  PARTITION p2 VALUES LESS THAN ('2025-03-01', '200'),\n" +
                "  PARTITION p3 VALUES LESS THAN ('2025-04-01', '300')\n" +
                ")\n" + distribution);
        starRocksAssert.withTable("CREATE TABLE `tprimary_list_for_delete` (\n" + columns +
                "PARTITION BY LIST(`city`) (\n" +
                "  PARTITION p_bj VALUES IN ('beijing'),\n" +
                "  PARTITION p_sh VALUES IN ('shanghai'),\n" +
                "  PARTITION p_gz VALUES IN ('guangzhou')\n" +
                ")\n" + distribution);
        starRocksAssert.withTable("CREATE TABLE `tprimary_multi_list_for_delete` (\n" + columns +
                "PARTITION BY LIST(`city`, `k1`) (\n" +
                "  PARTITION p1 VALUES IN (('beijing', '2025-01-01')),\n" +
                "  PARTITION p2 VALUES IN (('shanghai', '2025-01-01')),\n" +
                "  PARTITION p3 VALUES IN (('beijing', '2025-02-01'), ('shanghai', '2025-02-01'))\n" +
                ")\n" + distribution);
        // A scan skips partitions that were never loaded, so load them all to see which ones a DELETE reads.
        for (String table : List.of("tprimary_range_for_delete", "tprimary_multi_range_for_delete",
                "tprimary_list_for_delete", "tprimary_multi_list_for_delete")) {
            markLoaded(olapTableOf(table));
        }
    }

    @Test
    public void testIcebergDeleteNamingTablets() {
        Exception e = Assertions.assertThrows(Exception.class,
                () -> getDeleteExecPlan("delete from iceberg0.unpartitioned_db.t0 tablet (1) where id = 1"));
        assertTrue(e.getMessage().contains(
                "The `tablet` clause of DELETE is only supported for primary key tables"), e.getMessage());
    }

    // Whatever the table is partitioned by, a DELETE on a primary key table that names partitions reads only those
    // partitions, and its sink writes only to them.
    @Test
    public void testPrimaryKeyDeleteNamingPartitions() throws Exception {
        String[][] cases = {
                // table, the partitions the DELETE names, the partitions its sink writes to
                {"tprimary_range_for_delete", "p1, p3", "[p1, p3]"},
                {"tprimary_multi_range_for_delete", "p1, p3", "[p1, p3]"},
                {"tprimary_list_for_delete", "p_gz, p_bj", "[p_bj, p_gz]"},
                {"tprimary_multi_list_for_delete", "p1, p3", "[p1, p3]"},
        };
        for (String[] c : cases) {
            ExecPlan plan = getDeleteExecPlan("delete from " + c[0] + " partitions (" + c[1] + ") where v1 > 0");
            String explain = plan.getExplainString(TExplainLevel.NORMAL);
            assertTrue(explain.contains("partitions=2/3"), c[0] + ": " + explain);
            assertEquals(c[2], sinkPartitionNames(plan).toString(), c[0]);
        }
    }

    // The sink finds the partition of a deleted row by the partition column, so the rows carry it. They carry no other
    // generated column.
    @Test
    public void testPrimaryKeyDeletePartitionedByGeneratedColumn() throws Exception {
        starRocksAssert.withTable("CREATE TABLE tprimary_generated_partition (k1 int NOT NULL, dt datetime NOT NULL, " +
                "v1 bigint, week_start datetime AS (date_trunc('week', dt)), v2 bigint AS (v1 + 1)) " +
                "PRIMARY KEY(k1, dt) PARTITION BY (week_start) DISTRIBUTED BY HASH(k1) BUCKETS 1 " +
                "PROPERTIES('replication_num' = '1')");
        ExecPlan plan = getDeleteExecPlan("delete from tprimary_generated_partition where v1 > 0");
        OlapTableSink sink = (OlapTableSink) plan.getFragments().get(0).getSink();
        List<String> columns = sink.getTupleDescriptor().getSlots().stream()
                .map(slot -> slot.getColumn().getName()).collect(Collectors.toList());
        assertEquals(List.of("k1", "dt", "week_start", "__op"), columns);
        assertEquals(columns.size(), plan.getOutputExprs().size());
    }

    // A partition named twice is written once; without PARTITION the sink writes to every partition.
    @Test
    public void testPrimaryKeyDeleteSinkPartitions() throws Exception {
        ExecPlan plan = getDeleteExecPlan("delete from tprimary_range_for_delete partitions (p2, p2) where v1 > 0");
        assertEquals(List.of("p2"), sinkPartitionNames(plan));

        plan = getDeleteExecPlan("delete from tprimary_range_for_delete where v1 > 0");
        assertEquals(List.of("p1", "p2", "p3"), sinkPartitionNames(plan));
    }

    // PARTITION limits only the table it follows: the same table read again in a subquery is read in full.
    @Test
    public void testPrimaryKeyDeletePartitionLimitsOnlyTheDeletedTable() throws Exception {
        String explain = getDeleteExecPlanString("delete from tprimary_range_for_delete partition (p1) " +
                "where pk in (select pk from tprimary_range_for_delete where v1 > 0)");
        assertTrue(explain.contains("partitions=1/3"), explain);
        assertTrue(explain.contains("partitions=3/3"), explain);
    }

    // A DELETE on a primary key table that names a tablet reads only that tablet, and its sink writes only to the
    // partition that holds it.
    @Test
    public void testPrimaryKeyDeleteNamingTablets() throws Exception {
        long tablet = olapTableOf("tprimary_range_for_delete").getPartition("p2").getDefaultPhysicalPartition()
                .getQueryableBaseIndex().getTabletIdsInOrder().get(0);
        ExecPlan plan = getDeleteExecPlan("delete from tprimary_range_for_delete tablet (" + tablet + ") where v1 > 0");
        List<List<Long>> scanTabletIds = plan.getScanNodes().stream()
                .map(scan -> ((OlapScanNode) scan).getScanTabletIds())
                .collect(Collectors.toList());
        assertEquals(List.of(List.of(tablet)), scanTabletIds);
        assertEquals(List.of("p2"), sinkPartitionNames(plan));
    }

    // The audit log, the query history and the profile record a DELETE sent along with other statements as SQL
    // rebuilt from the analyzed statement, which keeps the hints, PARTITION and TABLET of the DELETE. Run as recorded,
    // a DELETE with those clauses does what the DELETE sent does: it runs with the same hints and, through the same
    // plan, reads and writes the same partitions and tablets; on a table without a primary key it deletes by the same
    // partitions and conditions; or it fails with the same error.
    @Test
    public void testRebuiltDeleteWithPartitionsTabletsAndHintsRunsAsSent() {
        String target = "tprimary_range_for_delete";
        long tablet = olapTableOf(target).getPartition("p2").getDefaultPhysicalPartition()
                .getQueryableBaseIndex().getTabletIdsInOrder().get(0);
        List<String> deletes = List.of(
                // a primary key table takes PARTITION and TABLET
                "delete from " + target + " partition (p1, p3) where v1 > 0",
                "delete from " + target + " partitions p1, p3 where v1 > 0",
                "delete from " + target + " temporary partition (p1) where v1 > 0",
                "delete from " + target + " tablet (" + tablet + ") where v1 > 0",
                "delete from " + target + " partition (p2) tablet (" + tablet + ", " + tablet + ") where v1 > 0",
                "delete /*+ set_var(query_timeout = 10) */ from " + target + " partition (p2) tablet (" + tablet
                        + ") where v1 > 0",
                // a table without a primary key takes PARTITION but not TABLET
                "delete from part_t1 partition (p1) where v5 = 1",
                "delete from part_t1 tablet (" + tablet + ") where v5 = 1");
        Assertions.assertAll(deletes.stream().map(sent -> () -> assertRebuiltRunsAsSent(sent)));
    }

    private static void assertRebuiltRunsAsSent(String sent) {
        StatementBase stmt = SqlParser.parse(sent, connectContext.getSessionVariable()).get(0);
        String sentOutcome = runOutcome(stmt, sent);
        // as the audit log rebuilds a statement sent along with others, from the statement once analyzed
        String rebuilt = AstToSQLBuilder.toSQL(stmt);
        StatementBase rebuiltStmt = SqlParser.parse(rebuilt, connectContext.getSessionVariable()).get(0);
        assertEquals(sentOutcome, runOutcome(rebuiltStmt, rebuilt), sent + "\n  was rebuilt as\n" + rebuilt);
    }

    // What running a DELETE comes to: the hints it runs with, and the plan and the partitions its sink writes to, or,
    // on a table without a primary key, the partitions and conditions it deletes by, or the error it fails with. The
    // error leaves out the position it quotes, which differs between two spellings of one statement.
    private static String runOutcome(StatementBase stmt, String sql) {
        String hints = stmt.getHintNodes() == null ? "[]"
                : stmt.getHintNodes().stream().map(HintNode::toSql).collect(Collectors.toList()).toString();
        try {
            connectContext.setQueryId(UUIDUtil.genUUID());
            connectContext.setExecutionId(UUIDUtil.toTUniqueId(connectContext.getQueryId()));
            connectContext.setDumpInfo(new QueryDumpInfo(connectContext));
            connectContext.getDumpInfo().setOriginStmt(sql);
            ExecPlan plan = StatementPlanner.plan(stmt, connectContext);
            if (plan == null) {
                // DeleteMgr runs it, by the partitions and conditions the analysis left on the statement
                DeleteStmt delete = (DeleteStmt) stmt;
                return "hints " + hints + ", deletes from partitions " + delete.getPartitionNamesList() + " where "
                        + delete.getDeleteConditions().stream().map(ExprToSql::toSqlWithoutTbl)
                        .collect(Collectors.toList());
            }
            String writes = plan.getFragments().get(0).getSink() instanceof OlapTableSink
                    ? ", writes to partitions " + sinkPartitionNames(plan) : "";
            return "hints " + hints + writes + "\n" + plan.getExplainString(TExplainLevel.NORMAL);
        } catch (Exception e) {
            return "hints " + hints + ", fails: " + String.valueOf(e.getMessage())
                    .replaceAll(" from line \\d+, column \\d+ to line \\d+, column \\d+", "");
        }
    }

    // An optimistic DELETE needs a shared-data table: with the session variable on, a DELETE on a primary key table of
    // a shared-nothing cluster fails rather than running as a last-write-wins DELETE.
    @Test
    public void testOptimisticDeleteNeedsSharedDataTable() {
        connectContext.getSessionVariable().setEnableOptimisticDelete(true);
        try {
            Exception e = Assertions.assertThrows(SemanticException.class,
                    () -> getDeleteExecPlan("delete from tprimary where pk = 1"));
            assertTrue(e.getMessage().contains("cannot run as an optimistic DELETE: the table is not a shared-data table"),
                    e.getMessage());
        } finally {
            connectContext.getSessionVariable().setEnableOptimisticDelete(false);
        }
>>>>>>> cf8936187be ([BugFix][RB-1512] Fix constant arguments in streaming pre-aggregation, OR bloom filter pruning, array_sum folding and other wrong results (#76184))
    }

    @Test
    public void testDelete() throws Exception {
        String explainString = getDeleteExecPlanString("delete from tprimary where pk = 1");
        assertTrue(explainString.contains("PREDICATES: 1: pk = 1"));

        testExplain("explain delete from tprimary where pk = 1");
        testExplain("explain verbose delete from tprimary where pk = 1");
        testExplain("explain costs delete from tprimary where pk = 1");
    }

    @Test
    public void testIcebergDeleteWithMultipleConditions() throws Exception {
        // Test DELETE with multiple WHERE conditions
        String[] deleteStatements = {
                "delete from iceberg0.unpartitioned_db.t0_v2 where id = 1",
                "delete from iceberg0.unpartitioned_db.t0_v2 where id > 100",
                "delete from iceberg0.unpartitioned_db.t0_v2 where id between 10 and 100",
                "delete from iceberg0.unpartitioned_db.t0_v2 where data like '%test%'"
        };

        for (String sql : deleteStatements) {
            String explainString = getDeleteExecPlanString(sql);
            assertNotNull(explainString, "Explain plan should not be null for SQL: " + sql);
            assertTrue(explainString.contains("ICEBERG DELETE SINK"));
        }
    }

    @Test
    public void testPartitionedIcebergTableDelete() throws Exception {
        // Test DELETE on partitioned Iceberg tables
        String[] deleteStatements = {
                "delete from iceberg0.partitioned_db.t1_v2 where id = 1",
                "delete from iceberg0.partitioned_db.t1_v2 where `date` = '2023-01-01'",
                "delete from iceberg0.partitioned_db.t1_v2 where id > 100 and `date` >= '2023-01-01'"
        };

        for (String sql : deleteStatements) {
            ExecPlan execPlan = getDeleteExecPlan(sql);

            assertNotNull(execPlan);
            assertNotNull(execPlan.getFragments());
            assertFalse(execPlan.getFragments().isEmpty());
            assertSame(TPartitionType.HASH_PARTITIONED, execPlan.getFragments().get(1).getOutputPartition().getType());
        }
    }

    // A row-level DELETE writes Parquet position delete files, which Iceberg rejects at commit on format
    // version 3 (it requires deletion vectors there). Planning refuses it instead, before the BE writes files
    // the commit would throw away. t0 and t1 are real format-version-3 tables.
    @Test
    public void testRowLevelIcebergDeleteOnFormatVersion3IsRefused() {
        String[] deleteStatements = {
                "delete from iceberg0.unpartitioned_db.t0 where id = 1",
                "delete from iceberg0.partitioned_db.t1 where id > 100 and `date` >= '2023-01-01'",
                "delete from iceberg0.unpartitioned_db.t0 where id in (select id from iceberg0.partitioned_db.t1)"
        };
        for (String sql : deleteStatements) {
            SemanticException e = Assertions.assertThrows(SemanticException.class, () -> getDeleteExecPlan(sql), sql);
            assertTrue(e.getMessage().contains("format version 3"), e.getMessage());
            assertTrue(e.getMessage().contains("deletion vectors"), e.getMessage());
        }
    }

    // A DELETE that removes whole partitions or files writes no delete files, so it stays allowed on format
    // version 3. The refusal must come after the metadata-delete check, not before it.
    @Test
    public void testMetadataIcebergDeleteOnFormatVersion3StillPlans() throws Exception {
        new MockUp<MockIcebergMetadata>() {
            @Mock
            public boolean canDeleteUsingMetadata(Table table, ScalarOperator predicate) {
                return true;
            }
        };
        ExecPlan execPlan = getDeleteExecPlan("delete from iceberg0.partitioned_db.t1 where `date` = '2023-01-01'");
        assertTrue(execPlan.isIcebergMetadataDelete());
    }

    // Format version 1 has no delete files: row-level deletes must fail at plan time, not at commit.
    @Test
    public void testRowLevelIcebergDeleteOnFormatVersion1IsRefused() {
        mockFormatVersion1IcebergTables();
        String[] deleteStatements = {
                "delete from iceberg0.unpartitioned_db.t0 where id = 1",
                "delete from iceberg0.partitioned_db.t1 where id > 100 and `date` >= '2023-01-01'",
                "delete from iceberg0.unpartitioned_db.t0 where id in (select id from iceberg0.partitioned_db.t1)"
        };
        for (String sql : deleteStatements) {
            SemanticException e = Assertions.assertThrows(SemanticException.class, () -> getDeleteExecPlan(sql), sql);
            assertTrue(e.getMessage().contains("DELETE on Iceberg format version 1 table"), e.getMessage());
            assertTrue(e.getMessage().contains("require format version 2 or later"), e.getMessage());
        }
    }

    // Metadata deletes write no delete files, so they remain supported on format version 1 tables.
    @Test
    public void testMetadataIcebergDeleteOnFormatVersion1StillPlans() throws Exception {
        mockFormatVersion1IcebergTables();
        new MockUp<MockIcebergMetadata>() {
            @Mock
            public boolean canDeleteUsingMetadata(Table table, ScalarOperator predicate) {
                return true;
            }
        };
        ExecPlan execPlan = getDeleteExecPlan("delete from iceberg0.partitioned_db.t1 where `date` = '2023-01-01'");
        assertTrue(execPlan.isIcebergMetadataDelete());
    }

    // Format version 2 keeps writing position deletes.
    @Test
    public void testRowLevelIcebergDeleteOnFormatVersion2StillPlans() throws Exception {
        String explainString = getDeleteExecPlanString("delete from iceberg0.unpartitioned_db.t0_v2 where id = 1");
        assertTrue(explainString.contains("ICEBERG DELETE SINK"));
    }

    private static void mockFormatVersion1IcebergTables() {
        new MockUp<IcebergTable>() {
            @Mock
            public int getFormatVersion() {
                return 1;
            }
        };
    }

    @Test
    public void testIcebergDeleteWithSubquery() throws Exception {
        // Test DELETE with subquery (like: DELETE WHERE id IN (SELECT id FROM other_table))
        String sql = "delete from iceberg0.unpartitioned_db.t0_v2 where id in (select id from iceberg0.partitioned_db.t1)";
        String explainString = getDeleteExecPlanString(sql);
        assertTrue(explainString.contains("ICEBERG DELETE SINK"));
    }

    @Test
    public void testIcebergMetadataDeleteOnlyWhenFilterIsWholeCondition() throws Exception {
        MockedMetadataMgr metadataMgr = (MockedMetadataMgr) GlobalStateMgr.getCurrentState().getMetadataMgr();
        String catalog = MockIcebergMetadata.MOCKED_ICEBERG_CATALOG_NAME;
        ConnectorMetadata original = metadataMgr.getOptionalMetadata(catalog).orElseThrow();
        // Accept every predicate, so the plan shows whether the planner offers a metadata delete at all
        metadataMgr.registerMockedMetadata(catalog, new MockIcebergMetadata() {
            @Override
            public boolean canDeleteUsingMetadata(Table table, ScalarOperator predicate) {
                return true;
            }
        });
        try {
            String plan = getDeleteExecPlanString("delete from iceberg0.unpartitioned_db.t0_v2 where id > 0");
            assertTrue(plan.contains("ICEBERG METADATA DELETE"), plan);

            // The subquery match is an apply below the filter, so the filter alone is not the delete condition
            plan = getDeleteExecPlanString("delete from iceberg0.unpartitioned_db.t0_v2 "
                    + "where id in (select id from iceberg0.partitioned_db.t1) and id > 0");
            assertFalse(plan.contains("ICEBERG METADATA DELETE"), plan);
            assertTrue(plan.contains("ICEBERG DELETE SINK"), plan);
        } finally {
            metadataMgr.registerMockedMetadata(catalog, original);
        }
    }

    @Test
    public void testIcebergDeleteOutputColumns() throws Exception {
        // Test that DELETE returns _file and _pos columns for Iceberg position delete
        String sql = "delete from iceberg0.unpartitioned_db.t0_v2 where id = 1";
        ExecPlan execPlan = getDeleteExecPlan(sql);

        assertNotNull(execPlan);
        assertNotNull(execPlan.getOutputExprs());
        assertTrue(execPlan.getOutputExprs().size() >= 2, "Should output _file and _pos");
        assertTrue(execPlan.getOutputExprs().get(0).debugString().contains("_file"));
        assertTrue(execPlan.getOutputExprs().get(1).debugString().contains("_pos"));
    }

    @Test
    public void testUnpartitionedIcebergDeleteUsesExplicitPipelineSinkDop() throws Exception {
        int previousSinkDop = connectContext.getSessionVariable().getPipelineSinkDop();
        try {
            connectContext.getSessionVariable().setPipelineSinkDop(8);
            ExecPlan execPlan = getDeleteExecPlan("delete from iceberg0.unpartitioned_db.t0_v2 where id = 1");
            FragmentInstance instance = createFragmentInstance(execPlan.getTopFragment());
            Assertions.assertEquals(8, instance.getTableSinkDop());
        } finally {
            connectContext.getSessionVariable().setPipelineSinkDop(previousSinkDop);
        }
    }

    @Test
    public void testUnpartitionedIcebergDeleteUsesSinkDefaultDopWhenPipelineSinkDopUnset() throws Exception {
        int previousSinkDop = connectContext.getSessionVariable().getPipelineSinkDop();
        int previousPipelineDop = connectContext.getSessionVariable().getPipelineDop();
        try {
            new MockUp<com.starrocks.system.BackendResourceStat>() {
                @Mock
                public int getAvgNumCoresOfBe(long warehouseId) {
                    return 18;
                }
            };
            connectContext.getSessionVariable().setPipelineSinkDop(0);
            connectContext.getSessionVariable().setPipelineDop(0);

            ExecPlan execPlan = getDeleteExecPlan("delete from iceberg0.unpartitioned_db.t0_v2 where id = 1");
            FragmentInstance instance = createFragmentInstance(execPlan.getTopFragment());
            Assertions.assertEquals(6, instance.getTableSinkDop());
        } finally {
            connectContext.getSessionVariable().setPipelineSinkDop(previousSinkDop);
            connectContext.getSessionVariable().setPipelineDop(previousPipelineDop);
        }
    }

    @Test
    public void testPartitionedIcebergDeleteKeepsOriginalPipelineSinkDopBehavior() throws Exception {
        int previousSinkDop = connectContext.getSessionVariable().getPipelineSinkDop();
        try {
            connectContext.getSessionVariable().setPipelineSinkDop(0);
            ExecPlan execPlan = getDeleteExecPlan("delete from iceberg0.partitioned_db.t1_v2 where id = 1");
            FragmentInstance instance = createFragmentInstance(execPlan.getTopFragment());
            Assertions.assertEquals(0, instance.getTableSinkDop());
        } finally {
            connectContext.getSessionVariable().setPipelineSinkDop(previousSinkDop);
        }
    }

    @Test
    public void testIcebergDeleteFallsBackToFragmentDopWhenConnectContextIsMissing() throws Exception {
        ExecPlan execPlan = getDeleteExecPlan("delete from iceberg0.unpartitioned_db.t0_v2 where id = 1");
        FragmentInstance instance = createFragmentInstance(execPlan.getTopFragment());
        int fragmentDop = execPlan.getTopFragment().getPipelineDop();

        try {
            ConnectContext.remove();
            Assertions.assertEquals(fragmentDop, instance.getTableSinkDop());
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    @Test
    public void testIsIcebergDeleteOperation() throws Exception {
        // Test case 1: Output columns contain _file and _pos
        String sql1 = "delete from iceberg0.unpartitioned_db.t0_v2 where id = 1";
        ExecPlan execPlan1 = getDeleteExecPlan(sql1);
        assertNotNull(execPlan1);
        
        // Test case 2: Regular select statement (should not be considered DELETE)
        String sql2 = "select * from iceberg0.unpartitioned_db.t0 where id = 1";
        connectContext.setQueryId(UUIDUtil.genUUID());
        connectContext.setExecutionId(UUIDUtil.toTUniqueId(connectContext.getQueryId()));
        connectContext.setDumpInfo(new QueryDumpInfo(connectContext));
        List<StatementBase> statements = com.starrocks.sql.parser.SqlParser.parse(
                sql2, connectContext.getSessionVariable().getSqlMode());
        ExecPlan execPlan2 = StatementPlanner.plan(statements.get(0), connectContext);
        assertNotNull(execPlan2);
        
        // Verify that the delete plan has the DELETE flag set
        List<PlanFragment> deleteFragments = execPlan1.getFragments();
        boolean hasDeleteScanNode = false;
        for (PlanFragment fragment : deleteFragments) {
            PlanNode root = fragment.getPlanRoot();
            if (root instanceof IcebergScanNode) {
                IcebergScanNode icebergScanNode = (IcebergScanNode) root;
                if (icebergScanNode.isUsedForDelete()) {
                    hasDeleteScanNode = true;
                    break;
                }
            } else if (root instanceof ProjectNode) {
                // Check child nodes
                PlanNode child = root.getChild(0);
                if (child instanceof IcebergScanNode) {
                    IcebergScanNode icebergScanNode = (IcebergScanNode) child;
                    if (icebergScanNode.isUsedForDelete()) {
                        hasDeleteScanNode = true;
                        break;
                    }
                }
            }
        }
        assertTrue(hasDeleteScanNode, "DELETE plan should have IcebergScanNode with usedForDelete=true");
        
        // Verify that the select plan does not have the DELETE flag set
        List<PlanFragment> selectFragments = execPlan2.getFragments();
        boolean hasSelectDeleteScanNode = false;
        for (PlanFragment fragment : selectFragments) {
            PlanNode root = fragment.getPlanRoot();
            if (root instanceof IcebergScanNode) {
                IcebergScanNode icebergScanNode = (IcebergScanNode) root;
                if (icebergScanNode.isUsedForDelete()) {
                    hasSelectDeleteScanNode = true;
                    break;
                }
            } else if (root instanceof ProjectNode) {
                // Check child nodes
                PlanNode child = root.getChild(0);
                if (child instanceof IcebergScanNode) {
                    IcebergScanNode icebergScanNode = (IcebergScanNode) child;
                    if (icebergScanNode.isUsedForDelete()) {
                        hasSelectDeleteScanNode = true;
                        break;
                    }
                }
            }
        }
        assertFalse(hasSelectDeleteScanNode, "SELECT plan should not have IcebergScanNode with usedForDelete=true");
    }

    private void testExplain(String explainStmt) throws Exception {
        connectContext.setQueryId(UUIDUtil.genUUID());
        connectContext.setExecutionId(UUIDUtil.toTUniqueId(connectContext.getQueryId()));
        connectContext.getState().reset();
        List<StatementBase> statements =
                com.starrocks.sql.parser.SqlParser.parse(explainStmt, connectContext.getSessionVariable().getSqlMode());
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, statements.get(0));
        stmtExecutor.execute();
        Assertions.assertEquals(QueryState.MysqlStateType.EOF, connectContext.getState().getStateType());
    }

    // A connector sink turns spill on for its statement; it has to happen before planning, so no fragment keeps
    // runtime adaptive DOP (which must not run together with spill), and only on a copy of the session variable.
    @Test
    public void testIcebergDeleteConnectorSinkSpillBeforePlanning() throws Exception {
        String sql = "delete from iceberg0.unpartitioned_db.t0_v2 where id in " +
                "(select id from iceberg0.partitioned_db.t1_v2 group by id)";
        SessionVariable original = connectContext.getSessionVariable();
        SessionVariable sv = (SessionVariable) original.clone();
        connectContext.setSessionVariable(sv);
        try {
            sv.setEnableRuntimeAdaptiveDop(true);
            sv.setEnableSpill(false);

            // without connector sink spill the plan does use runtime adaptive DOP
            Deencapsulation.setField(sv, "enableConnectorSinkSpill", false);
            ExecPlan execPlan = getDeleteExecPlan(sql);
            assertTrue(execPlan.getFragments().stream().anyMatch(PlanFragment::isUseRuntimeAdaptiveDop));
            assertSame(sv, connectContext.getSessionVariable());

            Deencapsulation.setField(sv, "enableConnectorSinkSpill", true);
            execPlan = getDeleteExecPlan(sql);
            assertTrue(execPlan.getFragments().stream().noneMatch(PlanFragment::isUseRuntimeAdaptiveDop));
            assertTrue(connectContext.getSessionVariable().isEnableSpill());
            // the user's session variable is left untouched
            assertFalse(sv.isEnableSpill());
        } finally {
            connectContext.setSessionVariable(original);
        }
    }

    private static ExecPlan getDeleteExecPlan(String originStmt) throws Exception {
        connectContext.setQueryId(UUIDUtil.genUUID());
        connectContext.setExecutionId(UUIDUtil.toTUniqueId(connectContext.getQueryId()));
        connectContext.setDumpInfo(new QueryDumpInfo(connectContext));
        StatementBase statementBase =
                com.starrocks.sql.parser.SqlParser.parse(originStmt, connectContext.getSessionVariable().getSqlMode())
                        .get(0);
        connectContext.getDumpInfo().setOriginStmt(originStmt);
        return StatementPlanner.plan(statementBase, connectContext);
    }

    private static String getDeleteExecPlanString(String originStmt) throws Exception {
        ExecPlan execPlan = getDeleteExecPlan(originStmt);
        return execPlan.getExplainString(TExplainLevel.NORMAL);
    }

    static FragmentInstance createFragmentInstance(PlanFragment fragment) {
        connectContext.setThreadLocalInfo();
        ExecutionFragment execFragment = new ExecutionFragment(null, fragment, 0);
        return new FragmentInstance(null, execFragment);
    }
}
