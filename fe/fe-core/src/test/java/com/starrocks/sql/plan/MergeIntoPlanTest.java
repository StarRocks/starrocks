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

import com.starrocks.catalog.Column;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.common.FeConstants;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.connector.iceberg.IcebergMetadata;
<<<<<<< HEAD
=======
import com.starrocks.connector.iceberg.IcebergRemoteFileInfo;
import com.starrocks.connector.iceberg.IcebergRowDeltaSalt;
>>>>>>> f6c998e35f7 ([Enhancement][RB-3341] Spread an Iceberg V2 UPDATE or MERGE INTO of few partitions over more sink drivers (#75929))
import com.starrocks.connector.iceberg.MockIcebergMetadata;
import com.starrocks.connector.statistics.ConnectorTableColumnStats;
import com.starrocks.planner.DataPartition;
import com.starrocks.planner.DescriptorTable;
import com.starrocks.planner.EmptySetNode;
import com.starrocks.planner.EnforceUniqueRowLocatorNode;
import com.starrocks.planner.HashJoinNode;
import com.starrocks.planner.IcebergRowDeltaSink;
import com.starrocks.planner.IcebergScanNode;
import com.starrocks.planner.JoinNode;
import com.starrocks.planner.NestLoopJoinNode;
import com.starrocks.planner.OlapScanNode;
import com.starrocks.planner.PlanFragment;
import com.starrocks.planner.PlanFragmentId;
import com.starrocks.planner.PlanNode;
import com.starrocks.planner.PlanNodeId;
import com.starrocks.planner.SlotDescriptor;
import com.starrocks.planner.SlotId;
import com.starrocks.planner.TupleDescriptor;
import com.starrocks.qe.SessionVariable;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.MergeIntoPlanner;
import com.starrocks.sql.StatementPlanner;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.JoinOperator;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.optimizer.dump.QueryDumpInfo;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.EmptyStatisticStorage;
import com.starrocks.sql.optimizer.statistics.StatisticStorage;
import com.starrocks.statistic.StatisticUtils;
import com.starrocks.system.BackendResourceStat;
import com.starrocks.thrift.TExplainLevel;
<<<<<<< HEAD
=======
import com.starrocks.thrift.TIcebergTableSink;
import com.starrocks.thrift.TPartitionType;
>>>>>>> f6c998e35f7 ([Enhancement][RB-3341] Spread an Iceberg V2 UPDATE or MERGE INTO of few partitions over more sink drivers (#75929))
import com.starrocks.thrift.TPlan;
import com.starrocks.thrift.TPlanNode;
import com.starrocks.type.IntegerType;
import com.starrocks.type.VarcharType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Consumer;
<<<<<<< HEAD
=======
import java.util.function.DoubleSupplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
>>>>>>> f6c998e35f7 ([Enhancement][RB-3341] Spread an Iceberg V2 UPDATE or MERGE INTO of few partitions over more sink drivers (#75929))

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class MergeIntoPlanTest extends PlanTestBase {

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        ConnectorPlanTestBase.mockCatalog(connectContext, MockIcebergMetadata.MOCKED_ICEBERG_CATALOG_NAME);
    }

    private static ExecPlan getMergeExecPlan(String sql) throws Exception {
        connectContext.setQueryId(UUIDUtil.genUUID());
        connectContext.setExecutionId(UUIDUtil.toTUniqueId(connectContext.getQueryId()));
        connectContext.setDumpInfo(new QueryDumpInfo(connectContext));
        StatementBase statementBase =
                com.starrocks.sql.parser.SqlParser.parse(sql, connectContext.getSessionVariable().getSqlMode())
                        .get(0);
        connectContext.getDumpInfo().setOriginStmt(sql);
        // MERGE planning replaces the session variable with a clone that turns connector sink spill on;
        // StmtExecutor puts the original back after the statement, so do the same here.
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        try {
            return StatementPlanner.plan(statementBase, connectContext);
        } finally {
            connectContext.setSessionVariable(sessionVariable);
        }
    }

    private static String getMergeExecPlanString(String sql) throws Exception {
        ExecPlan execPlan = getMergeExecPlan(sql);
        return execPlan.getExplainString(TExplainLevel.NORMAL);
    }

    private static boolean containsEnforceUnique(ExecPlan execPlan) {
        // The EnforceUniqueRowLocatorNode sits in the merge join's fragment, which is
        // not necessarily the sink fragment, so search across all fragments.
        return findNode(execPlan, EnforceUniqueRowLocatorNode.class) != null;
    }


    @Test
    public void testMergePlanContainsEnforceUnique() throws Exception {
        String sql = "MERGE INTO iceberg0.unpartitioned_db.t0_v2 AS t " +
                "USING (SELECT 1 AS id, 'new' AS data, '2024-01-01' AS date) AS s " +
                "ON t.id = s.id " +
                "WHEN MATCHED THEN UPDATE SET data = s.data";
        ExecPlan execPlan = getMergeExecPlan(sql);
        assertNotNull(execPlan);

        // The sink fragment root should be an EnforceUniqueRowLocatorNode
        PlanFragment sinkFragment = execPlan.getFragments().get(0);
        PlanNode root = sinkFragment.getPlanRoot();
        assertTrue(root instanceof EnforceUniqueRowLocatorNode,
                "Sink fragment root should be EnforceUniqueRowLocatorNode, was: " + root.getClass().getSimpleName());
    }

    @Test
    public void testMergePlanContainsRowDeltaSink() throws Exception {
        String sql = "MERGE INTO iceberg0.unpartitioned_db.t0_v2 AS t " +
                "USING (SELECT 1 AS id, 'new' AS data, '2024-01-01' AS date) AS s " +
                "ON t.id = s.id " +
                "WHEN MATCHED THEN UPDATE SET data = s.data";
        ExecPlan execPlan = getMergeExecPlan(sql);
        assertNotNull(execPlan);

        PlanFragment sinkFragment = execPlan.getFragments().get(0);
        assertNotNull(sinkFragment.getSink());
        assertTrue(sinkFragment.getSink() instanceof IcebergRowDeltaSink,
                "Sink should be IcebergRowDeltaSink");
    }

    @Test
    public void testMergePlanExplainContainsRowDelta() throws Exception {
        String sql = "MERGE INTO iceberg0.unpartitioned_db.t0_v2 AS t " +
                "USING (SELECT 1 AS id, 'new' AS data, '2024-01-01' AS date) AS s " +
                "ON t.id = s.id " +
                "WHEN MATCHED THEN UPDATE SET data = s.data";
        String explainString = getMergeExecPlanString(sql);
        assertTrue(explainString.contains("ICEBERG ROW DELTA SINK"),
                "Explain plan should contain ICEBERG ROW DELTA SINK");
    }

    @Test
    public void testMergePlanContainsEnforceUniqueInExplain() throws Exception {
        String sql = "MERGE INTO iceberg0.unpartitioned_db.t0_v2 AS t " +
                "USING (SELECT 1 AS id, 'new' AS data, '2024-01-01' AS date) AS s " +
                "ON t.id = s.id " +
                "WHEN MATCHED THEN DELETE";
        String explainString = getMergeExecPlanString(sql);
        assertTrue(explainString.contains("ENFORCE UNIQUE"),
                "Explain plan should contain ENFORCE UNIQUE: " + explainString);
    }

    @Test
    public void testMergePlanPartitionedTableHasShuffle() throws Exception {
        // t1_v2 is partitioned by 'date' — verify plan generates correctly for partitioned tables.
        // Note: with a trivial constant source, the optimizer may choose NESTLOOP JOIN with
        // broadcast rather than HASH shuffle. The partition shuffle property is set correctly
        // by the planner, but the optimizer may produce a different distribution based on cost.
        // This test verifies correctness (plan generates, sink is correct), not specific distribution.
        String sql = "MERGE INTO iceberg0.partitioned_db.t1_v2 AS t " +
                "USING (SELECT 1 AS id, 'new' AS data, '2024-01-01' AS date) AS s " +
                "ON t.id = s.id " +
                "WHEN MATCHED THEN UPDATE SET data = s.data";
        ExecPlan execPlan = getMergeExecPlan(sql);
        assertNotNull(execPlan);

        String explainString = execPlan.getExplainString(TExplainLevel.NORMAL);
        assertTrue(explainString.contains("ENFORCE UNIQUE"),
                "Partitioned MERGE should contain ENFORCE UNIQUE node");
        assertTrue(explainString.contains("ICEBERG ROW DELTA SINK"),
                "Partitioned MERGE should produce ICEBERG ROW DELTA SINK");
    }

    @Test
    public void testMergeRejectsMergeJoinImplementation() {
        // join_implementation_mode=merge makes the optimizer pick a sort-merge join (MergeJoinNode),
        // which the BE cannot execute (exec_factory.cpp has no MERGE_JOIN_NODE branch). MERGE planning
        // must fail fast at the FE with a clear error instead of emitting an unexecutable plan.
        String prevJoinImplementationMode = connectContext.getSessionVariable().getJoinImplementationMode();
        try {
            connectContext.getSessionVariable().setJoinImplementationMode("merge");
            String sql = "MERGE INTO iceberg0.partitioned_db.t1_v2 AS t " +
                    "USING (SELECT id, data, date FROM iceberg0.partitioned_db.t1_v2) AS s " +
                    "ON t.id = s.id AND t.data = s.data AND t.date = s.date " +
                    "WHEN MATCHED THEN UPDATE SET data = s.data";
            Exception e = assertThrows(Exception.class, () -> getMergeExecPlan(sql));
            assertTrue(e.getMessage() != null && e.getMessage().toLowerCase().contains("unsupported join shape"),
                    "MERGE under join_implementation_mode=merge must be rejected with a clear error; got: "
                            + e.getMessage());
        } finally {
            connectContext.getSessionVariable().setJoinImplementationMode(prevJoinImplementationMode);
        }
    }

    @Test
    public void testMergePlanContainsIcebergScanNode() throws Exception {
        String sql = "MERGE INTO iceberg0.unpartitioned_db.t0_v2 AS t " +
                "USING (SELECT 1 AS id, 'new' AS data, '2024-01-01' AS date) AS s " +
                "ON t.id = s.id " +
                "WHEN MATCHED THEN UPDATE SET data = s.data";
        String explainString = getMergeExecPlanString(sql);
        assertTrue(explainString.contains("IcebergScanNode"),
                "Explain plan should contain IcebergScanNode");
    }

    @Test
    public void testMergePlanAllClauses() throws Exception {
        // All three clause types in a single MERGE statement
        String sql = "MERGE INTO iceberg0.unpartitioned_db.t0_v2 AS t " +
                "USING (SELECT 1 AS id, 'new' AS data, '2024-01-01' AS date) AS s " +
                "ON t.id = s.id " +
                "WHEN MATCHED AND s.data = 'delete' THEN DELETE " +
                "WHEN MATCHED THEN UPDATE SET data = s.data " +
                "WHEN NOT MATCHED THEN INSERT (id, data, date) VALUES (s.id, s.data, s.date)";
        ExecPlan execPlan = getMergeExecPlan(sql);
        assertNotNull(execPlan);

        String explainString = execPlan.getExplainString(TExplainLevel.NORMAL);
        assertTrue(explainString.contains("ICEBERG ROW DELTA SINK"),
                "All-clauses MERGE should produce ICEBERG ROW DELTA SINK");
        assertTrue(explainString.contains("ENFORCE UNIQUE"),
                "All-clauses MERGE should have ENFORCE UNIQUE node");
    }

    @Test
    public void testMergePlanPartitionedTableExplainContainsSink() throws Exception {
        String sql = "MERGE INTO iceberg0.partitioned_db.t1_v2 AS t " +
                "USING (SELECT 1 AS id, 'new' AS data, '2024-01-01' AS date) AS s " +
                "ON t.id = s.id " +
                "WHEN MATCHED THEN UPDATE SET data = s.data";
        String explainString = getMergeExecPlanString(sql);
        assertTrue(explainString.contains("ICEBERG ROW DELTA SINK"),
                "Partitioned MERGE should produce ICEBERG ROW DELTA SINK");
    }

    @Test
    public void testMergePlanNotMatchedInsert() throws Exception {
        String sql = "MERGE INTO iceberg0.unpartitioned_db.t0_v2 AS t " +
                "USING (SELECT 2 AS id, 'inserted' AS data, '2024-01-01' AS date) AS s " +
                "ON t.id = s.id " +
                "WHEN NOT MATCHED THEN INSERT (id, data, date) VALUES (s.id, s.data, s.date)";
        ExecPlan execPlan = getMergeExecPlan(sql);
        assertNotNull(execPlan);

        PlanFragment sinkFragment = execPlan.getFragments().get(0);
        assertNotNull(sinkFragment.getSink());
        assertTrue(sinkFragment.getSink() instanceof IcebergRowDeltaSink,
                "NOT MATCHED INSERT MERGE should use IcebergRowDeltaSink");
    }

    @Test
    public void testSelfMergePlanGeneratesSuccessfully() throws Exception {
        // Self-merge: MERGE INTO t USING t — both scans are the same table.
        // Verify the plan generates successfully.
        String sql = "MERGE INTO iceberg0.unpartitioned_db.t0_v2 AS t " +
                "USING iceberg0.unpartitioned_db.t0_v2 AS s " +
                "ON t.id = s.id " +
                "WHEN MATCHED THEN UPDATE SET data = s.data";
        ExecPlan execPlan = getMergeExecPlan(sql);
        assertNotNull(execPlan);

        String explainString = execPlan.getExplainString(TExplainLevel.NORMAL);
        assertTrue(explainString.contains("ENFORCE UNIQUE"),
                "Self-merge should contain ENFORCE UNIQUE node");
        assertTrue(explainString.contains("ICEBERG ROW DELTA SINK"),
                "Self-merge should produce ICEBERG ROW DELTA SINK");
        // Should have two IcebergScanNode instances (one for source, one for target)
        int scanCount = explainString.split("IcebergScanNode").length - 1;
        assertTrue(scanCount >= 2,
                "Self-merge should have at least 2 IcebergScanNodes, found: " + scanCount);
    }

    @Test
    public void testSelfMergeSourceMetadataUsesTargetScanForConflictFilter() throws Exception {
        // The source side deliberately reads _file so its IcebergScanNode is also
        // marked usedForDelete. The conflict filter must still come from the MERGE
        // target side (t.date predicate), not from the source scan (s.id predicate).
        String sql = "MERGE INTO iceberg0.unpartitioned_db.t0_v2 AS t " +
                "USING (" +
                "  SELECT id, data, date, _file AS src_file " +
                "  FROM iceberg0.unpartitioned_db.t0_v2 " +
                "  WHERE id = 1" +
                ") AS s " +
                "ON t.id = s.id AND t.date = '2024-01-02' " +
                "WHEN MATCHED AND s.src_file IS NOT NULL THEN UPDATE SET data = s.data";
        ExecPlan execPlan = getMergeExecPlan(sql);
        assertNotNull(execPlan);

        List<IcebergScanNode> scanNodes = findNodes(execPlan, IcebergScanNode.class);
        long usedForDeleteCount = scanNodes.stream().filter(IcebergScanNode::isUsedForDelete).count();
        assertTrue(usedForDeleteCount >= 2,
                "Both source metadata scan and target row-locator scan should be marked usedForDelete");

        IcebergRowDeltaSink sink = (IcebergRowDeltaSink) execPlan.getFragments().get(0).getSink();
        IcebergMetadata.IcebergSinkExtra extra = sink.getSinkExtraInfo();
        assertNotNull(extra);
        assertNotNull(extra.getConflictDetectionFilter(),
                "Target-side date predicate should produce a conflict detection filter");
        String filter = extra.getConflictDetectionFilter().toString();
        assertTrue(filter.contains("date"),
                "Conflict filter must come from target scan, not source metadata scan: " + filter);
    }

    @Test
    public void testMergePlanPositionalInsertValues() throws Exception {
        // INSERT VALUES without column list — positional mapping to schema order
        String sql = "MERGE INTO iceberg0.unpartitioned_db.t0_v2 AS t " +
                "USING (SELECT 99 AS id, 'new' AS data, '2024-01-01' AS date) AS s " +
                "ON t.id = s.id " +
                "WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.data, s.date)";
        ExecPlan execPlan = getMergeExecPlan(sql);
        assertNotNull(execPlan);

        String explainString = execPlan.getExplainString(TExplainLevel.NORMAL);
        assertTrue(explainString.contains("ICEBERG ROW DELTA SINK"),
                "Positional INSERT MERGE should produce ICEBERG ROW DELTA SINK");
    }

    @Test
    public void testMergeDuplicateSetLastWins() throws Exception {
        // Regression for dup-SET precedence: when the SET list targets the
        // same column twice, the LAST assignment must reach the plan — matching
        // StarRocks OLAP UPDATE and MySQL. Prior to the fix, the analyzer's
        // emission layer (getMatchedColumnValue) returned on the FIRST match
        // while the validation-layer Map.put() was last-wins, so the two
        // layers silently disagreed.
        String sql = "MERGE INTO iceberg0.unpartitioned_db.t0_v2 AS t " +
                "USING (SELECT 1 AS id) AS s " +
                "ON t.id = s.id " +
                "WHEN MATCHED THEN UPDATE SET data = 'first_wins', data = 'last_wins'";
        String explainString = getMergeExecPlanString(sql);
        assertTrue(explainString.contains("'last_wins'"),
                "Duplicate SET should emit the LAST literal in the plan; " +
                        "got:\n" + explainString);
        assertTrue(!explainString.contains("'first_wins'"),
                "Duplicate SET must NOT emit the first literal in the plan; " +
                        "got:\n" + explainString);
    }

    @Test
    public void testEnforceUniqueKeySlotIdsMatchOutputExprs() throws Exception {
        // EnforceUniqueRowLocatorNode hands the BE the SLOT IDS of _file and _pos; the BE
        // resolves the chunk columns through the chunk's slot-id map. The UNION
        // ALL source forces source-side slots to interleave with _file/_pos slot
        // ids, which under the old physical-index contract used to shift the key
        // positions away from [0, 1].
        String sql = "MERGE INTO iceberg0.unpartitioned_db.t0_v2 AS t " +
                "USING (" +
                "  SELECT 1 AS id, 'a' AS data, '2024-01-01' AS date " +
                "  UNION ALL SELECT 2 AS id, 'b' AS data, '2024-01-01' AS date " +
                "  UNION ALL SELECT 3 AS id, 'c' AS data, '2024-01-01' AS date " +
                ") AS s " +
                "ON t.id = s.id " +
                "WHEN MATCHED THEN UPDATE SET data = s.data " +
                "WHEN NOT MATCHED THEN INSERT (id, data, date) VALUES (s.id, s.data, s.date)";
        ExecPlan execPlan = getMergeExecPlan(sql);
        assertNotNull(execPlan);

        PlanFragment sinkFragment = execPlan.getFragments().get(0);
        PlanNode root = sinkFragment.getPlanRoot();
        assertTrue(root instanceof EnforceUniqueRowLocatorNode,
                "Sink fragment root must be EnforceUniqueRowLocatorNode; was: " + root.getClass().getSimpleName());
        EnforceUniqueRowLocatorNode enforceNode = (EnforceUniqueRowLocatorNode) root;
        List<Integer> slotIds = enforceNode.getUniqueKeySlotIds();
        assertEquals(2, slotIds.size(), "Expected exactly 2 unique-key slots (_file, _pos)");
        assertNotEquals(slotIds.get(0), slotIds.get(1), "_file and _pos slots must differ");

        // outputExprs[0] is _file, outputExprs[1] is _pos (MergeIntoAnalyzer order).
        List<com.starrocks.sql.ast.expression.Expr> outputExprs = execPlan.getOutputExprs();
        SlotId expectedFileSlot = ((com.starrocks.sql.ast.expression.SlotRef) outputExprs.get(0)).getSlotId();
        SlotId expectedPosSlot = ((com.starrocks.sql.ast.expression.SlotRef) outputExprs.get(1)).getSlotId();
        assertEquals(expectedFileSlot.asInt(), slotIds.get(0).intValue(),
                "uniqueKeySlotIds[0] must be the _file slot; got " + slotIds);
        assertEquals(expectedPosSlot.asInt(), slotIds.get(1).intValue(),
                "uniqueKeySlotIds[1] must be the _pos slot; got " + slotIds);
    }

    @Test
    public void testEnforceUniqueSitsAboveShuffleMergeJoinInSameFragment() throws Exception {
        // The duplicate-match check is a LOCAL check whose correctness rests on the
        // merge join: the analyzer pins a SHUFFLE hint so the target side is never
        // broadcast (each target row owned by one instance), and the planner places
        // the check in the join's fragment, before any write-distribution exchange.
        String sql = "MERGE INTO iceberg0.unpartitioned_db.t0_v2 AS t " +
                "USING (" +
                "  SELECT 1 AS id, 'a' AS data, '2024-01-01' AS date " +
                "  UNION ALL SELECT 2 AS id, 'b' AS data, '2024-01-01' AS date " +
                ") AS s " +
                "ON t.id = s.id " +
                "WHEN MATCHED THEN UPDATE SET data = s.data " +
                "WHEN NOT MATCHED THEN INSERT (id, data, date) VALUES (s.id, s.data, s.date)";
        ExecPlan execPlan = getMergeExecPlan(sql);
        assertNotNull(execPlan);

        EnforceUniqueRowLocatorNode enforceNode = findNode(execPlan, EnforceUniqueRowLocatorNode.class);
        assertNotNull(enforceNode, "Plan must contain an EnforceUniqueRowLocatorNode");
        HashJoinNode joinNode = findNode(execPlan, HashJoinNode.class);
        assertNotNull(joinNode, "Plan must contain the merge HashJoinNode");

        assertEquals(JoinNode.DistributionMode.PARTITIONED, joinNode.getDistrMode(),
                "Merge join must be a shuffle join (target side never broadcast)");
        assertEquals(enforceNode.getFragment(), joinNode.getFragment(),
                "The duplicate check must sit in the merge join's fragment, before any "
                        + "write-distribution exchange");
    }

    @Test
    public void testMergeHashJoinDisablesPostJoinPassthrough() throws Exception {
        boolean previous = setHashJoinInterpolatePassthrough(true);
        try {
            String sql = "MERGE INTO iceberg0.unpartitioned_db.t0_v2 AS t " +
                    "USING (" +
                    "  SELECT 1 AS id, 'a' AS data, '2024-01-01' AS date " +
                    "  UNION ALL SELECT 2 AS id, 'b' AS data, '2024-01-01' AS date " +
                    ") AS s " +
                    "ON t.id = s.id " +
                    "WHEN MATCHED THEN UPDATE SET data = s.data " +
                    "WHEN NOT MATCHED THEN INSERT (id, data, date) VALUES (s.id, s.data, s.date)";
            ExecPlan execPlan = getMergeExecPlan(sql);
            HashJoinNode joinNode = findNode(execPlan, HashJoinNode.class);
            assertNotNull(joinNode, "Plan must contain the merge HashJoinNode");
            assertFalse(joinNode.getCanLocalShuffle(),
                    "MERGE planner must suppress post-join passthrough on the target join");

            TPlanNode thriftJoin = findThriftNode(joinNode.treeToThrift(), joinNode.getId().asInt());
            assertNotNull(thriftJoin, "Join node must be serialized to thrift");
            assertFalse(thriftJoin.hash_join_node.isSetInterpolate_passthrough()
                            && thriftJoin.hash_join_node.isInterpolate_passthrough(),
                    "MERGE duplicate checking relies on the join's local key distribution; "
                            + "post-join passthrough must be disabled");
        } finally {
            setHashJoinInterpolatePassthrough(previous);
        }
    }

    @Test
    public void testDuplicateConstantSourceMergeContainsEnforceUnique() throws Exception {
        int previousPipelineDop = connectContext.getSessionVariable().getPipelineDop();
        int previousPipelineSinkDop = connectContext.getSessionVariable().getPipelineSinkDop();
        connectContext.getSessionVariable().setPipelineDop(4);
        connectContext.getSessionVariable().setPipelineSinkDop(4);
        try {
            String sql = "MERGE INTO iceberg0.unpartitioned_db.t0_v2 AS t " +
                    "USING (" +
                    "  SELECT 1 AS id, 'a' AS data, '2024-01-01' AS date " +
                    "  UNION ALL SELECT 1 AS id, 'b' AS data, '2024-01-01' AS date " +
                    ") AS s " +
                    "ON t.id = s.id " +
                    "WHEN MATCHED THEN UPDATE SET data = s.data";
            ExecPlan execPlan = getMergeExecPlan(sql);
            assertNotNull(execPlan);

            String explainString = execPlan.getExplainString(TExplainLevel.NORMAL);
            EnforceUniqueRowLocatorNode enforceNode = findNode(execPlan, EnforceUniqueRowLocatorNode.class);
            assertNotNull(enforceNode, "Plan must contain an EnforceUniqueRowLocatorNode:\n" + explainString);
            assertTrue(explainString.contains("ENFORCE UNIQUE"),
                    "Explain plan should contain ENFORCE UNIQUE:\n" + explainString);
            HashJoinNode joinNode = findNode(execPlan, HashJoinNode.class);
            assertNotNull(joinNode, "Plan must contain the merge HashJoinNode:\n" + explainString);
            // Both source rows reach every driver that scans the target, so a target row meets them together.
            assertEquals(JoinNode.DistributionMode.BROADCAST, joinNode.getDistrMode(),
                    "Merge join must broadcast the source");
        } finally {
            connectContext.getSessionVariable().setPipelineDop(previousPipelineDop);
            connectContext.getSessionVariable().setPipelineSinkDop(previousPipelineSinkDop);
        }
    }

    @Test
    public void testMergeTargetLocatorRejectsRowLocatorSlotsWithoutTargetScan() throws Exception {
        ExecPlan execPlan = new ExecPlan();
        DescriptorTable descTbl = execPlan.getDescTbl();

        TupleDescriptor sourceTuple = descTbl.createTupleDescriptor("synthetic-source");
        SlotDescriptor sourceSlot = descTbl.addSlotDescriptor(sourceTuple);
        sourceSlot.setColumn(new Column("id", IntegerType.INT));
        sourceSlot.setIsMaterialized(true);
        sourceTuple.computeMemLayout();

        TupleDescriptor targetTuple = descTbl.createTupleDescriptor("synthetic-target-row-locator");
        SlotDescriptor fileSlot = descTbl.addSlotDescriptor(targetTuple);
        fileSlot.setColumn(new Column("_file", VarcharType.VARCHAR));
        fileSlot.setIsMaterialized(true);
        SlotDescriptor posSlot = descTbl.addSlotDescriptor(targetTuple);
        posSlot.setColumn(new Column("_pos", IntegerType.BIGINT));
        posSlot.setIsMaterialized(true);
        targetTuple.computeMemLayout();

        PlanNode source = new EmptySetNode(new PlanNodeId(0), new ArrayList<>(List.of(sourceTuple.getId())));
        PlanNode rowLocatorOnlyTarget =
                new EmptySetNode(new PlanNodeId(1), new ArrayList<>(List.of(targetTuple.getId())));
        HashJoinNode joinNode = new HashJoinNode(new PlanNodeId(2), source, rowLocatorOnlyTarget,
                JoinOperator.LEFT_OUTER_JOIN, Collections.emptyList(), Collections.emptyList());
        execPlan.getFragments().add(new PlanFragment(new PlanFragmentId(0), joinNode, DataPartition.UNPARTITIONED));
        execPlan.getOutputExprs().add(new SlotRef(fileSlot));
        execPlan.getOutputExprs().add(new SlotRef(posSlot));

        Method method = MergeIntoPlanner.class.getDeclaredMethod(
                "findMergeTargetContext", ExecPlan.class, IcebergTable.class, boolean.class);
        method.setAccessible(true);
        IcebergTable targetTable = new IcebergTable(1, "srTableName", "iceberg0", "resource_name",
                "unpartitioned_db", "t0_v2", "", Collections.emptyList(), null, new HashMap<>());

        InvocationTargetException exception = assertThrows(InvocationTargetException.class,
                () -> method.invoke(null, execPlan, targetTable, false));
        assertTrue(exception.getCause() instanceof IllegalStateException,
                "Row-locator slots without target scan must fail loud: " + exception.getCause());
        assertTrue(exception.getCause().getMessage().contains("target scan"),
                "Error should mention missing target scan: " + exception.getCause().getMessage());
    }

    @Test
    public void testMergeRejectsNonEquiOnClause() {
        // Without a target-source equality predicate the join degrades to a
        // (broadcast-only) nestloop join. With a SCANNED source that replicates
        // target rows across instances and would let duplicate matches escape the
        // local check; the planner must reject it instead of silently planning it.
        // (A pure-constant source is exempt: its fragment runs single-instance.)
        String sql = "MERGE INTO iceberg0.unpartitioned_db.t0_v2 AS t " +
                "USING iceberg0.unpartitioned_db.t0_v2 AS s " +
                "ON t.id > s.id " +
                "WHEN MATCHED THEN UPDATE SET data = s.data";
        Exception e = assertThrows(Exception.class, () -> getMergeExecPlan(sql));
        assertTrue(e.getMessage().contains("equality predicate"),
                "Error should mention the equality predicate requirement: " + e.getMessage());
    }

    @Test
    public void testConstantSourceNestLoopMergeIsAccepted() throws Exception {
        // Constant folding rewrites the ON equality against a literal source into a
        // pushed-down predicate (t.id = 1), leaving a nestloop join with no equality
        // predicate. Its probe side is a pure constant relation, which the scheduler
        // runs as a single instance, so the local duplicate check stays sound and the
        // planner must ACCEPT this shape. Locks in the constant-source exemption of
        // validateMergeJoinKeepsTargetUnreplicated; if a future optimizer keeps the
        // hash join for constant sources, relax the nestloop assertion accordingly.
        String sql = "MERGE INTO iceberg0.unpartitioned_db.t0_v2 AS t " +
                "USING (SELECT 1 AS id, 'new' AS data, '2024-01-01' AS date) AS s " +
                "ON t.id = s.id " +
                "WHEN MATCHED THEN UPDATE SET data = s.data";
        ExecPlan execPlan = getMergeExecPlan(sql);
        assertNotNull(execPlan);

        NestLoopJoinNode nestLoopJoin = findNode(execPlan, NestLoopJoinNode.class);
        assertNotNull(nestLoopJoin,
                "Constant-source MERGE is expected to fold the ON equality and plan a nestloop join");
        assertFalse(nestLoopJoin.getCanLocalShuffle(),
                "MERGE planner must suppress post-join passthrough on the target join");
        EnforceUniqueRowLocatorNode enforceNode = findNode(execPlan, EnforceUniqueRowLocatorNode.class);
        assertNotNull(enforceNode, "Plan must contain an EnforceUniqueRowLocatorNode");
        assertEquals(enforceNode.getFragment(), nestLoopJoin.getFragment(),
                "The duplicate check must sit in the merge join's fragment");
    }

    @Test
    public void testEmptySourceMergeSkipsEnforceUnique() throws Exception {
        // A provably-empty source (a constant relation with a false filter) lets the
        // optimizer eliminate the merge join entirely. With no source rows there are no
        // matches and thus no possible duplicate match, so the planner must skip the
        // duplicate-match check and still produce a valid (no-op) plan, rather than
        // failing with "MERGE INTO physical plan must contain a join".
        String sql = "MERGE INTO iceberg0.unpartitioned_db.t0_v2 AS t " +
                "USING (SELECT 1 AS id, 'new' AS data, '2024-01-01' AS date WHERE 1 = 0) AS s " +
                "ON t.id = s.id " +
                "WHEN MATCHED THEN DELETE " +
                "WHEN NOT MATCHED THEN INSERT (id, data, date) VALUES (s.id, s.data, s.date)";
        ExecPlan execPlan = getMergeExecPlan(sql);
        assertNotNull(execPlan);

        assertNull(findNode(execPlan, JoinNode.class),
                "Empty-source MERGE should let the optimizer eliminate the merge join");
        assertNull(findNode(execPlan, EnforceUniqueRowLocatorNode.class),
                "With no merge join the duplicate-match check must be skipped, not inserted");
    }

    @Test
    public void testInsertOnlyMergeDoesNotTreatSourceJoinAsMergeJoin() throws Exception {
        // ON 1=0 lets the optimizer remove the target side of the MERGE join, but the
        // USING subquery still has its own join whose right side scans the target
        // table and reads Iceberg row-locator metadata. The duplicate-match check
        // must not attach to that source join.
        String sql = "MERGE INTO iceberg0.unpartitioned_db.t0_v2 AS t " +
                "USING (" +
                "  SELECT cast(s2._pos AS INT) AS id, s2._file AS data, s1.date " +
                "  FROM iceberg0.partitioned_db.t1_v2 AS s1 " +
                "  JOIN iceberg0.unpartitioned_db.t0_v2 AS s2 ON s1.id = s2.id" +
                ") AS s " +
                "ON 1 = 0 " +
                "WHEN NOT MATCHED THEN INSERT (id, data, date) VALUES (s.id, s.data, s.date)";
        ExecPlan execPlan = getMergeExecPlan(sql);
        assertNotNull(execPlan);

        assertNotNull(findNode(execPlan, JoinNode.class),
                "The source subquery join should remain in the physical plan");
        assertNull(findNode(execPlan, EnforceUniqueRowLocatorNode.class),
                "Insert-only MERGE must not insert duplicate-match check above a source join");
    }

    @Test
    public void testMergeRejectsMultiRowConstantNestLoop() {
        // A multi-row constant source with no source-target equality (ON references
        // only the target) plans a broadcast nestloop join. Both source rows match
        // every qualifying target row, so a target row is matched more than once. The
        // broadcast target is replicated and the multi-row probe is split across
        // drivers under pipeline_dop > 1, so the per-driver seen-sets would miss the
        // duplicate — the planner must reject this shape rather than plan it.
        String sql = "MERGE INTO iceberg0.unpartitioned_db.t0_v2 AS t " +
                "USING (" +
                "  SELECT 1 AS id, 'a' AS data, '2024-01-01' AS date " +
                "  UNION ALL SELECT 2 AS id, 'b' AS data, '2024-01-01' AS date " +
                ") AS s " +
                "ON t.id = 1 " +
                "WHEN MATCHED THEN UPDATE SET data = s.data";
        Exception e = assertThrows(Exception.class, () -> getMergeExecPlan(sql));
        assertTrue(e.getMessage().contains("equality predicate"),
                "Error should mention the equality predicate requirement: " + e.getMessage());
    }

    @Test
    public void testPartitionedMergeChecksInJoinFragmentBeforePartitionShuffle() throws Exception {
        // For partitioned targets the sink fragment is hash-partitioned by the
        // partition columns (write clustering). The duplicate check must stay in the
        // JOIN's fragment, BELOW that exchange, so the write distribution is free to
        // redistribute rows without affecting check correctness.
        String sql = "MERGE INTO iceberg0.partitioned_db.t1_v2 AS t " +
                "USING (" +
                "  SELECT 1 AS id, 'a' AS data, '2024-01-01' AS date " +
                "  UNION ALL SELECT 2 AS id, 'b' AS data, '2024-01-02' AS date " +
                ") AS s " +
                "ON t.id = s.id " +
                "WHEN MATCHED THEN UPDATE SET data = s.data " +
                "WHEN NOT MATCHED THEN INSERT (id, data, date) VALUES (s.id, s.data, s.date)";
        ExecPlan execPlan = getMergeExecPlan(sql);
        assertNotNull(execPlan);

        EnforceUniqueRowLocatorNode enforceNode = findNode(execPlan, EnforceUniqueRowLocatorNode.class);
        assertNotNull(enforceNode, "Plan must contain an EnforceUniqueRowLocatorNode");
        HashJoinNode joinNode = findNode(execPlan, HashJoinNode.class);
        assertNotNull(joinNode, "Plan must contain the merge HashJoinNode");

        assertEquals(JoinNode.DistributionMode.PARTITIONED, joinNode.getDistrMode(),
                "Merge join must be a shuffle join (target side never broadcast)");
        assertEquals(enforceNode.getFragment(), joinNode.getFragment(),
                "The duplicate check must sit in the merge join's fragment");
        assertNotEquals(execPlan.getFragments().get(0), enforceNode.getFragment(),
                "For partitioned targets the check must sit BELOW the partition-column "
                        + "shuffle, not in the sink fragment");
    }

    @Test
    public void testMergeSwapsJoinSidesForSmallSource() throws Exception {
        // The analyzer pins the shuffle distribution but not the build side. With a
        // two-row source and a larger target the optimizer swaps source LEFT JOIN target
        // to target RIGHT JOIN source, so the small source builds the hash table. The
        // planner must find the target on child 0 and guard the swapped join the same way.
        String sql = "MERGE INTO iceberg0.unpartitioned_db.t0_v2 AS t " +
                "USING (" +
                "  SELECT 1 AS id, 'a' AS data, '2024-01-01' AS date " +
                "  UNION ALL SELECT 2 AS id, 'b' AS data, '2024-01-01' AS date " +
                ") AS s " +
                "ON t.id = s.id " +
                "WHEN MATCHED THEN UPDATE SET data = s.data " +
                "WHEN NOT MATCHED THEN INSERT (id, data, date) VALUES (s.id, s.data, s.date)";
        ExecPlan execPlan = getMergeExecPlan(sql);
        String explainString = execPlan.getExplainString(TExplainLevel.NORMAL);

        HashJoinNode joinNode = findNode(execPlan, HashJoinNode.class);
        assertNotNull(joinNode, "Plan must contain the merge HashJoinNode:\n" + explainString);
        assertEquals(JoinOperator.RIGHT_OUTER_JOIN, joinNode.getJoinOp(),
                "The small source should become the build side:\n" + explainString);
        assertNotNull(findNodeUnder(joinNode.getChild(0), IcebergScanNode.class),
                "The target scan must be on the probe side of the swapped join:\n" + explainString);
        assertNull(findNodeUnder(joinNode.getChild(1), IcebergScanNode.class),
                "The build side of the swapped join is the source:\n" + explainString);
        assertEquals(JoinNode.DistributionMode.PARTITIONED, joinNode.getDistrMode(),
                "The swapped merge join must still be a shuffle join:\n" + explainString);
        assertFalse(joinNode.getCanLocalShuffle(),
                "MERGE planner must suppress post-join passthrough on the swapped join");

        EnforceUniqueRowLocatorNode enforceNode = findNode(execPlan, EnforceUniqueRowLocatorNode.class);
        assertNotNull(enforceNode, "The swapped merge join still needs the duplicate-match check");
        assertEquals(enforceNode.getFragment(), joinNode.getFragment(),
                "The duplicate check must sit in the swapped merge join's fragment");
    }

    @Test
    public void testMergeKeepsShuffleForLargeBucketedSource() throws Exception {
        // A large source keeps the target on the build side. The source is bucketed by the
        // join key, so a hint-free join could run as a bucket-shuffle join; the merge
        // join's shuffle hint must still force a shuffle on both sides.
        OlapTable source = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getDb("test").getTable("t0");
        List<Long> previousRowCounts = new ArrayList<>();
        for (Partition partition : source.getAllPartitions()) {
            previousRowCounts.add(partition.getDefaultPhysicalPartition().getLatestBaseIndex().getRowCount());
        }
        setTableStatistics(source, 10000000L);
        // Keep the data-less test partitions instead of pruning them, so the source row count applies.
        boolean previousRunningUnitTest = FeConstants.runningUnitTest;
        FeConstants.runningUnitTest = true;
        try {
            String sql = "MERGE INTO iceberg0.unpartitioned_db.t0_v2 AS t " +
                    "USING (SELECT v1 AS id, CAST(v2 AS VARCHAR) AS data, '2024-01-01' AS date FROM test.t0) AS s " +
                    "ON t.id = s.id " +
                    "WHEN MATCHED THEN UPDATE SET data = s.data " +
                    "WHEN NOT MATCHED THEN INSERT (id, data, date) VALUES (s.id, s.data, s.date)";
            ExecPlan execPlan = getMergeExecPlan(sql);
            String explainString = execPlan.getExplainString(TExplainLevel.NORMAL);

            HashJoinNode joinNode = findNode(execPlan, HashJoinNode.class);
            assertNotNull(joinNode, "Plan must contain the merge HashJoinNode:\n" + explainString);
            assertEquals(JoinOperator.LEFT_OUTER_JOIN, joinNode.getJoinOp(),
                    "A large source should stay on the probe side:\n" + explainString);
            assertNotNull(findNodeUnder(joinNode.getChild(1), IcebergScanNode.class),
                    "The target scan must be on the build side:\n" + explainString);
            assertTrue(joinNode.getDistrMode() == JoinNode.DistributionMode.PARTITIONED
                            || joinNode.getDistrMode() == JoinNode.DistributionMode.SHUFFLE_HASH_BUCKET,
                    "The merge join must shuffle both sides, got " + joinNode.getDistrMode() + ":\n"
                            + explainString);
            assertNotNull(findNode(execPlan, EnforceUniqueRowLocatorNode.class),
                    "Plan must contain an EnforceUniqueRowLocatorNode");
        } finally {
            FeConstants.runningUnitTest = previousRunningUnitTest;
            int i = 0;
            for (Partition partition : source.getAllPartitions()) {
                partition.getDefaultPhysicalPartition().getLatestBaseIndex().setRowCount(previousRowCounts.get(i++));
            }
        }
    }

    @Test
    public void testMergeWithSubqueriesInClausesChecksMergeJoin() throws Exception {
        // A subquery in a WHEN condition, an UPDATE SET value or an INSERT value is planned as a
        // join above the MERGE join, which passes the target row-locator slots up from the MERGE
        // join. The duplicate-match check must still guard the MERGE join below it, with its
        // sides swapped or not.
        String merge = "MERGE INTO iceberg0.unpartitioned_db.t0_v2 AS t " +
                "USING (SELECT v1 AS id, CAST(v2 AS VARCHAR) AS data, '2024-01-01' AS date FROM test.t0) AS s " +
                "ON t.id = s.id ";
        String insert = "WHEN NOT MATCHED THEN INSERT (id, data, date) VALUES (s.id, s.data, s.date)";
        List<String> clauses = List.of(
                "WHEN MATCHED AND s.data IN (SELECT CAST(v5 AS VARCHAR) FROM test.t1) " +
                        "THEN UPDATE SET data = s.data " + insert,
                "WHEN MATCHED THEN UPDATE SET data = (SELECT CAST(max(v5) AS VARCHAR) FROM test.t1) " + insert,
                "WHEN MATCHED AND EXISTS (SELECT 1 FROM test.t1 WHERE v4 = s.id) " +
                        "THEN UPDATE SET data = s.data " + insert,
                "WHEN NOT MATCHED THEN INSERT (id, data, date) " +
                        "VALUES (s.id, (SELECT CAST(max(v5) AS VARCHAR) FROM test.t1), s.date)");
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        boolean previousDisableJoinReorder = sessionVariable.isDisableJoinReorder();
        try {
            // The small source swaps the MERGE join to target RIGHT JOIN source; with join
            // reorder disabled it stays source LEFT JOIN target.
            for (boolean enableJoinReorder : new boolean[] {true, false}) {
                sessionVariable.enableJoinReorder(enableJoinReorder);
                JoinOperator mergeJoinOp = enableJoinReorder ? JoinOperator.RIGHT_OUTER_JOIN : JoinOperator.LEFT_OUTER_JOIN;
                for (String clause : clauses) {
                    ExecPlan execPlan = getMergeExecPlan(merge + clause);
                    String explainString = execPlan.getExplainString(TExplainLevel.NORMAL);
                    List<JoinNode> joins = findJoinsAboveTargetScan(execPlan, explainString);
                    assertTrue(joins.size() > 1,
                            "The subquery should be planned as a join above the MERGE join:\n" + explainString);
                    JoinNode mergeJoin = joins.get(joins.size() - 1);
                    assertEquals(mergeJoinOp, mergeJoin.getJoinOp(), explainString);
                    assertGuardedMergeJoin(execPlan, mergeJoin, explainString);
                }
            }
        } finally {
            sessionVariable.enableJoinReorder(!previousDisableJoinReorder);
        }
    }

    @Test
    public void testMatchedOnlyMergeBroadcastsSmallSource() throws Exception {
        // Without WHEN NOT MATCHED the MERGE join only has to keep the matched rows, so a small source can be
        // broadcast, unless broadcast joins are disabled. The target is then probed where it is scanned, and every
        // match of a target row comes from the one driver that probes it.
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        long previousLimit = sessionVariable.getBroadcastRowCountLimit();
        try {
            for (String target : List.of("iceberg0.unpartitioned_db.t0_v2", "iceberg0.partitioned_db.t1_v2")) {
                for (long limit : new long[] {previousLimit, 0}) {
                    sessionVariable.setBroadcastRowCountLimit(limit);
                    ExecPlan execPlan = getMergeExecPlan("MERGE INTO " + target + " AS t " +
                            "USING (" +
                            "  SELECT 1 AS id, 'a' AS data UNION ALL SELECT 2 AS id, 'b' AS data" +
                            ") AS s " +
                            "ON t.id = s.id " +
                            "WHEN MATCHED THEN UPDATE SET data = s.data");
                    String explainString = execPlan.getExplainString(TExplainLevel.NORMAL);
                    List<JoinNode> joins = findJoinsAboveTargetScan(execPlan, explainString);
                    assertEquals(1, joins.size(), explainString);
                    assertGuardedMergeJoin(execPlan, joins.get(0), explainString);
                    assertEquals(limit == 0 ? JoinNode.DistributionMode.PARTITIONED : JoinNode.DistributionMode.BROADCAST,
                            joins.get(0).getDistrMode(), "broadcast_row_limit " + limit + ":\n" + explainString);
                }
            }
        } finally {
            sessionVariable.setBroadcastRowCountLimit(previousLimit);
        }
    }

    @Test
    public void testMatchedOnlyMergeNeverBroadcastsTarget() throws Exception {
        // A broadcast target would let two source rows match the same target row on different drivers. A large
        // source must therefore shuffle, also when the target is small enough to be broadcast, and the target
        // should still be the build side, however many tables the source joins, with and without join reorder.
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        boolean previousDisableJoinReorder = sessionVariable.isDisableJoinReorder();
        try {
            withTableRowCounts(Map.of("t0", 1000000000L, "t1", 1000000000L, "t2", 1000000000L), () -> {
                List<List<String>> tables = List.of(List.of("t0", "v1"), List.of("t1", "v4"), List.of("t2", "v7"));
                for (boolean enableJoinReorder : new boolean[] {false, true}) {
                    sessionVariable.enableJoinReorder(enableJoinReorder);
                    StringBuilder from = new StringBuilder("test.t0 x0");
                    for (int n = 1; n <= 8; n++) {
                        ExecPlan execPlan = getMergeExecPlan("MERGE INTO iceberg0.unpartitioned_db.t0_v2 AS t " +
                                "USING (SELECT x0.v1 AS id, CAST(x0.v2 AS VARCHAR) AS data FROM " + from + ") AS s " +
                                "ON t.id = s.id " +
                                "WHEN MATCHED THEN UPDATE SET data = s.data");
                        String explainString = n + " source tables, join reorder " + enableJoinReorder + ":\n"
                                + execPlan.getExplainString(TExplainLevel.NORMAL);
                        List<JoinNode> joins = findJoinsAboveTargetScan(execPlan, explainString);
                        assertEquals(1, joins.size(), explainString);
                        assertGuardedMergeJoin(execPlan, joins.get(0), explainString);
                        assertEquals(JoinNode.DistributionMode.PARTITIONED, joins.get(0).getDistrMode(), explainString);
                        assertNotNull(findNodeUnder(joins.get(0).getChild(1), IcebergScanNode.class),
                                "The small target should be the build side:\n" + explainString);
                        List<String> table = tables.get(n % tables.size());
                        from.append(" JOIN test.").append(table.get(0)).append(" x").append(n)
                                .append(" ON x0.v1 = x").append(n).append(".").append(table.get(1));
                    }
                }
            });
        } finally {
            sessionVariable.enableJoinReorder(!previousDisableJoinReorder);
        }
    }

    @Test
    public void testMatchedOnlyMergePlansWhereverTheOuterJoinDoes() throws Exception {
        // The inner join of a MERGE without WHEN NOT MATCHED must not reject a source or an ON condition that the
        // outer join accepts, and its duplicate-match check must guard the join of target and source. A subquery in ON
        // can add a join between that join and the target scan, some of them inner or cross joins.
        List<String> sources = List.of(
                "(SELECT v1 AS id, CAST(v2 AS VARCHAR) AS data FROM test.t0)",
                "(SELECT v1 AS id, CAST(v2 AS VARCHAR) AS data FROM test.t0 WHERE v1 = 5)",
                "(SELECT max(v1) AS id, CAST(max(v2) AS VARCHAR) AS data FROM test.t0)",
                "(SELECT 1 AS id, 'a' AS data)",
                "(SELECT 1 AS id, 'a' AS data UNION ALL SELECT 1 AS id, 'b' AS data)",
                "(SELECT 1 AS id, 'a' AS data WHERE 1 = 0)");
        List<String> conditions = List.of(
                "t.id = s.id",
                "t.id = s.id AND t.id = 5",
                "t.id = s.id AND s.id = 5",
                "t.id = s.id AND t.data > s.data",
                "t.id <=> s.id",
                "t.id = s.id OR t.data = s.data",
                "t.id = s.id AND 1 = 0",
                "t.id = s.id AND t.data IN (SELECT CAST(v5 AS VARCHAR) FROM test.t1)",
                "t.id = s.id AND t.id > (SELECT max(v4) FROM test.t1)",
                "t.id = s.id AND s.id > (SELECT max(v4) FROM test.t1)",
                "t.id = s.id AND t.id > (SELECT max(v5) FROM test.t1 WHERE v4 = t.id)",
                "t.id = s.id AND EXISTS (SELECT 1 FROM test.t1 WHERE v4 = t.id)");
        for (String source : sources) {
            for (String condition : conditions) {
                assertPlansLikeOuterJoin(source, condition, "default settings");
            }
        }
    }

    @Test
    public void testMatchedOnlyMergeWithSubqueriesInClausesChecksMergeJoin() throws Exception {
        // The subqueries are planned as joins above the MERGE join, some of them inner or cross joins. The
        // duplicate-match check must still guard the MERGE join, the last join above the target scan, also when
        // the source is a single constant row, which would let the optimizer drop an ordinary inner join.
        List<String> sources = List.of(
                "(SELECT v1 AS id, CAST(v2 AS VARCHAR) AS data FROM test.t0)",
                "(SELECT 1 AS id, 'a' AS data UNION ALL SELECT 2 AS id, 'b' AS data)",
                "(SELECT 1 AS id, 'a' AS data)");
        List<String> clauses = List.of(
                "WHEN MATCHED THEN DELETE",
                "WHEN MATCHED AND s.data IN (SELECT CAST(v5 AS VARCHAR) FROM test.t1) THEN UPDATE SET data = s.data",
                "WHEN MATCHED THEN UPDATE SET data = (SELECT CAST(max(v5) AS VARCHAR) FROM test.t1)",
                "WHEN MATCHED AND EXISTS (SELECT 1 FROM test.t1 WHERE v4 = s.id) THEN UPDATE SET data = s.data");
        for (String source : sources) {
            for (String clause : clauses) {
                ExecPlan execPlan = getMergeExecPlan("MERGE INTO iceberg0.unpartitioned_db.t0_v2 AS t " +
                        "USING " + source + " AS s ON t.id = s.id " + clause);
                String explainString = source + " " + clause + ":\n" + execPlan.getExplainString(TExplainLevel.NORMAL);
                List<JoinNode> joins = findJoinsAboveTargetScan(execPlan, explainString);
                JoinNode mergeJoin = joins.get(joins.size() - 1);
                assertEquals(clause.contains("SELECT"), joins.size() > 1, explainString);
                if (mergeJoin instanceof NestLoopJoinNode) {
                    assertEquals(sources.get(2), source, explainString);
                    assertFalse(mergeJoin.getCanLocalShuffle(), explainString);
                    assertEquals(findNode(execPlan, EnforceUniqueRowLocatorNode.class).getFragment(),
                            mergeJoin.getFragment(), explainString);
                } else {
                    assertGuardedMergeJoin(execPlan, mergeJoin, explainString);
                }
            }
        }
    }

    @Test
    public void testMatchedOnlyMergePlansUnderOtherSettings() throws Exception {
        // Rules that are off by default rewrite inner joins in ways the duplicate-match check does not survive, such
        // as a union of one join for each side of an OR, or no join at all. They must treat the MERGE join of a
        // MERGE without WHEN NOT MATCHED like the outer join of one with it.
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        Map<String, Consumer<Boolean>> settings = new LinkedHashMap<>();
        settings.put("enable_rewrite_or_to_union_all_join", sessionVariable::setEnabledRewriteOrToUnionAllJoin);
        settings.put("enable_cross_join=false", on -> sessionVariable.setEnableCrossJoin(!on));
        settings.put("cbo_derive_range_join_predicate", sessionVariable::setCboDeriveRangeJoinPredicate);
        settings.put("disable_join_reorder", on -> sessionVariable.enableJoinReorder(!on));
        settings.put("enable_rbo_table_prune", sessionVariable::setEnableRboTablePrune);
        settings.put("enable_cbo_table_prune", sessionVariable::setEnableCboTablePrune);
        settings.put("enable_ukfk_opt", sessionVariable::setEnableUKFKOpt);
        assertFalse(sessionVariable.isEnabledRewriteOrToUnionAllJoin() || !sessionVariable.isEnableCrossJoin()
                || sessionVariable.enableCboDeriveRangeJoinPredicate() || sessionVariable.isDisableJoinReorder()
                || sessionVariable.isEnableRboTablePrune() || sessionVariable.isEnableCboTablePrune()
                || sessionVariable.isEnableUKFKOpt(), "The test turns these settings off again");
        List<String> sources = List.of("iceberg0.partitioned_db.t1_v2", "(SELECT 1 AS id, 'a' AS data, 'b' AS date)");
        List<String> conditions = List.of(
                "t.id = s.id",
                "t.id = s.id OR t.data = s.data",
                "t.id = s.id AND s.data >= t.data AND s.data < t.date");
        List<Executable> tests = new ArrayList<>();
        settings.forEach((name, setting) -> {
            for (String source : sources) {
                for (String condition : conditions) {
                    tests.add(() -> {
                        setting.accept(true);
                        try {
                            assertPlansLikeOuterJoin(source, condition, name);
                        } finally {
                            setting.accept(false);
                        }
                    });
                }
            }
        });
        assertAll(tests);
    }

    @Test
    public void testMatchedOnlyMergeKeepsOuterJoinForWindowFunctions() throws Exception {
        // A window function in a clause also counts the source rows without a match, which an inner join drops. One in
        // the source is computed below the MERGE join.
        String merge = "MERGE INTO iceberg0.unpartitioned_db.t0_v2 AS t " +
                "USING (SELECT id, data, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM (" +
                "  SELECT 1 AS id, 'a' AS data UNION ALL SELECT 2 AS id, 'b' AS data) x) AS s " +
                "ON t.id = s.id ";
        Map<String, Boolean> clauses = Map.of(
                "WHEN MATCHED THEN UPDATE SET data = CAST(COUNT(*) OVER () AS VARCHAR)", true,
                "WHEN MATCHED AND ROW_NUMBER() OVER (ORDER BY s.id) = 1 THEN DELETE", true,
                "WHEN MATCHED AND s.rn = 1 THEN UPDATE SET data = s.data", false);
        for (Map.Entry<String, Boolean> clause : clauses.entrySet()) {
            ExecPlan execPlan = getMergeExecPlan(merge + clause.getKey());
            String explainString = clause.getKey() + "\n" + execPlan.getExplainString(TExplainLevel.NORMAL);
            List<JoinNode> joins = findJoinsAboveTargetScan(execPlan, explainString);
            assertEquals(1, joins.size(), explainString);
            assertEquals(clause.getValue(), joins.get(0).getJoinOp().isOuterJoin(), explainString);
        }
    }

    @Test
    public void testMatchedOnlyMergeKeepsOuterJoinsOfSource() throws Exception {
        // Only the MERGE join may drop the rows without a match, not a join of the source with the same hint.
        ExecPlan execPlan = getMergeExecPlan("MERGE INTO iceberg0.unpartitioned_db.t0_v2 AS t " +
                "USING (SELECT a.id AS id, b.data AS data FROM iceberg0.partitioned_db.t1_v2 a " +
                "  LEFT JOIN [shuffle_commutative] iceberg0.unpartitioned_db.t0_v2 b ON a.id = b.id) AS s " +
                "ON t.id = s.id " +
                "WHEN MATCHED THEN UPDATE SET data = s.data");
        String explainString = execPlan.getExplainString(TExplainLevel.NORMAL);
        List<JoinNode> joins = findJoinsAboveTargetScan(execPlan, explainString);
        assertEquals(1, joins.size(), explainString);
        assertGuardedMergeJoin(execPlan, joins.get(0), explainString);
        List<JoinNode> sourceJoins = new ArrayList<>();
        joins.get(0).getChildren().forEach(child -> sourceJoins.addAll(findNodesUnder(child, JoinNode.class)));
        assertEquals(1, sourceJoins.size(), explainString);
        assertTrue(sourceJoins.get(0).getJoinOp().isOuterJoin(), explainString);
    }

    // A MERGE without WHEN NOT MATCHED fails to plan only where one with it does, and its duplicate-match check guards
    // the join of target and source.
    private static void assertPlansLikeOuterJoin(String source, String condition, String setting) throws Exception {
        String merge = "MERGE INTO iceberg0.unpartitioned_db.t0_v2 AS t USING " + source + " AS s ON " + condition +
                " WHEN MATCHED THEN UPDATE SET data = s.data";
        String description = setting + ": " + merge;
        try {
            getMergeExecPlan(merge + " WHEN NOT MATCHED THEN INSERT (id, data) VALUES (s.id, s.data)");
        } catch (SemanticException e) {
            assertTrue(e.getMessage().contains("equality predicate"), description + ": " + e.getMessage());
            assertThrows(SemanticException.class, () -> getMergeExecPlan(merge), description);
            return;
        }
        ExecPlan execPlan = assertDoesNotThrow(() -> getMergeExecPlan(merge), description);
        String explainString = description + "\n" + execPlan.getExplainString(TExplainLevel.NORMAL);
        if (findNode(execPlan, JoinNode.class) == null) {
            // The optimizer proved that no row matches.
            assertNull(findNode(execPlan, EnforceUniqueRowLocatorNode.class), explainString);
            return;
        }
        JoinNode mergeJoin = findJoinsAboveTargetScan(execPlan, explainString).get(0);
        assertFalse(mergeJoin.getCanLocalShuffle(),
                "The planner must bind the duplicate check to the MERGE join:\n" + explainString);
        if (mergeJoin instanceof HashJoinNode) {
            assertGuardedMergeJoin(execPlan, mergeJoin, explainString);
        }
    }

    // Runs the test with these row counts of tables in database test, and restores the previous ones.
    private static void withTableRowCounts(Map<String, Long> rowCounts, Executable test) throws Exception {
        Map<Partition, Long> previousRowCounts = new HashMap<>();
        for (Map.Entry<String, Long> entry : rowCounts.entrySet()) {
            OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getDb("test").getTable(entry.getKey());
            for (Partition partition : table.getAllPartitions()) {
                previousRowCounts.put(partition, partition.getDefaultPhysicalPartition().getLatestBaseIndex().getRowCount());
            }
            setTableStatistics(table, entry.getValue());
        }
        // Keep the data-less test partitions instead of pruning them, so the row counts apply.
        boolean previousRunningUnitTest = FeConstants.runningUnitTest;
        FeConstants.runningUnitTest = true;
        try {
            test.execute();
        } catch (Exception | Error e) {
            throw e;
        } catch (Throwable e) {
            throw new IllegalStateException(e);
        } finally {
            FeConstants.runningUnitTest = previousRunningUnitTest;
            previousRowCounts.forEach((partition, rowCount) ->
                    partition.getDefaultPhysicalPartition().getLatestBaseIndex().setRowCount(rowCount));
        }
    }

    @Test
    public void testMergeWithTargetScanInSubqueryChecksMergeJoin() throws Exception {
        // The WHEN subquery scans the MERGE target table itself, so the join planned above the
        // MERGE join has a scan of the target table on the side it does not preserve. Only the
        // MERGE join takes the target row-locator slots from that side, so the duplicate-match
        // check and the conflict filter must come from it and its target scan.
        String sql = "MERGE INTO iceberg0.unpartitioned_db.t0_v2 AS t " +
                "USING (SELECT v1 AS id, CAST(v2 AS VARCHAR) AS data, '2024-01-01' AS date FROM test.t0) AS s " +
                "ON t.id = s.id AND t.date = '2024-01-02' " +
                "WHEN MATCHED AND s.data IN (SELECT data FROM iceberg0.unpartitioned_db.t0_v2 WHERE id > 5) " +
                "THEN UPDATE SET data = s.data";
        ExecPlan execPlan = getMergeExecPlan(sql);
        String explainString = execPlan.getExplainString(TExplainLevel.NORMAL);
        List<JoinNode> joins = findJoinsAboveTargetScan(execPlan, explainString);
        assertTrue(joins.size() > 1,
                "The subquery should be planned as a join above the MERGE join:\n" + explainString);
        assertGuardedMergeJoin(execPlan, joins.get(joins.size() - 1), explainString);

        IcebergRowDeltaSink sink = (IcebergRowDeltaSink) execPlan.getFragments().get(0).getSink();
        IcebergMetadata.IcebergSinkExtra extra = sink.getSinkExtraInfo();
        assertNotNull(extra.getConflictDetectionFilter(),
                "Target-side date predicate should produce a conflict detection filter");
        String filter = extra.getConflictDetectionFilter().toString();
        assertTrue(filter.contains("date"),
                "Conflict filter must come from the MERGE target scan, not the subquery scan: " + filter);
    }

    @Test
    public void testInsertOnlyMergeWithSubquerySkipsEnforceUnique() throws Exception {
        // ON 1 = 0 removes the target side of the MERGE join, while the subquery in the WHEN
        // condition still adds a join. With no target row to match, the planner must skip the
        // duplicate-match check instead of failing on the subquery join.
        String sql = "MERGE INTO iceberg0.unpartitioned_db.t0_v2 AS t " +
                "USING (SELECT v1 AS id, CAST(v2 AS VARCHAR) AS data, '2024-01-01' AS date FROM test.t0) AS s " +
                "ON 1 = 0 " +
                "WHEN NOT MATCHED AND s.data IN (SELECT CAST(v5 AS VARCHAR) FROM test.t1) " +
                "THEN INSERT (id, data, date) VALUES (s.id, s.data, s.date)";
        ExecPlan execPlan = getMergeExecPlan(sql);
        String explainString = execPlan.getExplainString(TExplainLevel.NORMAL);
        assertNotNull(findNode(execPlan, JoinNode.class), "The subquery join should remain:\n" + explainString);
        assertNull(findNode(execPlan, IcebergScanNode.class), "The target side should be removed:\n" + explainString);
        assertNull(findNode(execPlan, EnforceUniqueRowLocatorNode.class),
                "With no target side the duplicate-match check must be skipped:\n" + explainString);
    }

    @Test
    public void testMergeJoinOnlySwapsItsOwnSides() throws Exception {
        // MERGE INTO binds the duplicate-match check, the conflict filter and the base snapshot to
        // the target side of the MERGE join, so join reorder may swap the two sides of that join
        // but must not move a source join across it or onto its target side. Sources of 3, 6 and
        // 12 tables, written in a poor join order, run the exhaustive join rules (up to 4 inner
        // joins by default), the DP and greedy multi-join reorder (above that), the left-deep
        // reorder alone, and the reorder of RBO table pruning.
        String[][] chainTables = {
                {"t0", "v1", "v2", "v3"}, {"t1", "v4", "v5", "v6"}, {"t2", "v7", "v8", "v9"},
                {"t3", "v10", "v11", "v12"}, {"t4", "v13", "v14", "v15"}, {"t5", "v16", "v17", "v18"}};
        long[] rowCounts = {1000000000L, 100L, 1000000L, 10L, 100000000L, 1000L};
        Map<String, Consumer<SessionVariable>> settings = new LinkedHashMap<>();
        settings.put("default", sessionVariable -> { });
        settings.put("left-deep only", sessionVariable -> {
            sessionVariable.disableDPJoinReorder();
            sessionVariable.disableGreedyJoinReorder();
        });
        settings.put("exhaustive", sessionVariable -> sessionVariable.setMaxTransformReorderJoins(25));
        settings.put("rbo table prune", sessionVariable -> sessionVariable.setEnableRboTablePrune(true));

        List<OlapTable> tables = new ArrayList<>();
        List<List<Long>> previousRowCounts = new ArrayList<>();
        for (int i = 0; i < chainTables.length; i++) {
            OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getDb("test").getTable(chainTables[i][0]);
            List<Long> counts = new ArrayList<>();
            for (Partition partition : table.getAllPartitions()) {
                counts.add(partition.getDefaultPhysicalPartition().getLatestBaseIndex().getRowCount());
            }
            tables.add(table);
            previousRowCounts.add(counts);
            setTableStatistics(table, rowCounts[i]);
        }
        // Keep the data-less test partitions instead of pruning them, so the row counts apply.
        boolean previousRunningUnitTest = FeConstants.runningUnitTest;
        FeConstants.runningUnitTest = true;
        SessionVariable previousSessionVariable = connectContext.getSessionVariable();
        try {
            for (int n : new int[] {3, 6, 12}) {
                StringBuilder from = new StringBuilder("test.t0 x0");
                for (int i = 1; i < n; i++) {
                    String[] previous = chainTables[(i - 1) % chainTables.length];
                    String[] current = chainTables[i % chainTables.length];
                    from.append(" JOIN test.").append(current[0]).append(" x").append(i)
                            .append(" ON x").append(i - 1).append(".").append(previous[2])
                            .append(" = x").append(i).append(".").append(current[1]);
                }
                String sql = "MERGE INTO iceberg0.unpartitioned_db.t0_v2 AS t " +
                        "USING (SELECT x0.v1 AS id, CAST(x" + (n - 1) + "." + chainTables[(n - 1) % chainTables.length][3] +
                        " AS VARCHAR) AS data, '2024-01-01' AS date FROM " + from + ") AS s " +
                        "ON t.id = s.id " +
                        "WHEN MATCHED THEN UPDATE SET data = s.data " +
                        "WHEN NOT MATCHED THEN INSERT (id, data, date) VALUES (s.id, s.data, s.date)";
                for (Map.Entry<String, Consumer<SessionVariable>> setting : settings.entrySet()) {
                    SessionVariable sessionVariable = (SessionVariable) previousSessionVariable.clone();
                    setting.getValue().accept(sessionVariable);
                    connectContext.setSessionVariable(sessionVariable);
                    ExecPlan execPlan = getMergeExecPlan(sql);
                    String explainString = n + " source tables, " + setting.getKey() + ":\n"
                            + execPlan.getExplainString(TExplainLevel.NORMAL);

                    List<JoinNode> joins = findJoinsAboveTargetScan(execPlan, explainString);
                    assertEquals(1, joins.size(), "No source join may move above the MERGE join:\n" + explainString);
                    JoinNode mergeJoin = joins.get(0);
                    assertGuardedMergeJoin(execPlan, mergeJoin, explainString);
                    int targetChild = mergeJoin.getJoinOp().isRightOuterJoin() ? 0 : 1;
                    assertNull(findNodeUnder(mergeJoin.getChild(targetChild), JoinNode.class),
                            "No join may move onto the target side of the MERGE join:\n" + explainString);
                    assertEquals(n, findNodesUnder(mergeJoin.getChild(1 - targetChild), OlapScanNode.class).size(),
                            "Every source table must stay on the source side of the MERGE join:\n" + explainString);
                }
            }
        } finally {
            connectContext.setSessionVariable(previousSessionVariable);
            FeConstants.runningUnitTest = previousRunningUnitTest;
            for (int t = 0; t < tables.size(); t++) {
                int i = 0;
                for (Partition partition : tables.get(t).getAllPartitions()) {
                    partition.getDefaultPhysicalPartition().getLatestBaseIndex()
                            .setRowCount(previousRowCounts.get(t).get(i++));
                }
            }
        }
    }

    @Test
    public void testMergeTargetLocatorRejectsRowLocatorSlotsWithoutTargetScanOnSwappedJoin() throws Exception {
        // Same defensive invariant as the unswapped join, with the target on child 0 of a RIGHT JOIN.
        IllegalStateException exception = invokeLocatorOnSyntheticJoin(JoinOperator.RIGHT_OUTER_JOIN, 0);
        assertTrue(exception.getMessage().contains("target scan"),
                "Error should mention missing target scan: " + exception.getMessage());
    }

    @Test
    public void testMergeTargetLocatorRejectsTargetScanWithoutMergeJoin() throws Exception {
        // Target row-locator slots that reach the sink from the target scan without passing the
        // target side of a MERGE join, here through an INNER JOIN, through the side a LEFT JOIN
        // preserves, or through no join at all, must fail loud: the duplicate-match check could
        // not be bound to a join. An INNER JOIN is only the MERGE join without WHEN NOT MATCHED.
        for (JoinOperator joinOp : Arrays.asList(JoinOperator.INNER_JOIN, JoinOperator.LEFT_OUTER_JOIN, null)) {
            for (boolean matchedOnly : new boolean[] {false, true}) {
                if (matchedOnly && joinOp == JoinOperator.INNER_JOIN) {
                    continue;
                }
                IllegalStateException exception = invokeLocatorOnTargetScanWithoutMergeJoin(joinOp, matchedOnly);
                assertTrue(exception.getMessage().contains("without a MERGE join"),
                        "Error should report the missing MERGE join: " + exception.getMessage());
            }
        }
    }

    // Plans a MERGE, then re-roots its sink fragment so that the target scan reaches the sink
    // through child 0 of a synthetic joinOp join, or directly when joinOp is null, and returns
    // the error findMergeTargetContext must throw.
    private static IllegalStateException invokeLocatorOnTargetScanWithoutMergeJoin(JoinOperator joinOp,
                                                                                   boolean matchedOnly)
            throws Exception {
        ExecPlan execPlan = getMergeExecPlan("MERGE INTO iceberg0.unpartitioned_db.t0_v2 AS t " +
                "USING (SELECT 1 AS id, 'a' AS data, '2024-01-01' AS date) AS s " +
                "ON t.id = s.id " +
                "WHEN MATCHED THEN UPDATE SET data = s.data");
        IcebergScanNode targetScan = findRowLocatorScan(execPlan);
        assertNotNull(targetScan, "The MERGE target scan must produce the row-locator outputs");
        PlanNode root = targetScan;
        if (joinOp != null) {
            DescriptorTable descTbl = execPlan.getDescTbl();
            TupleDescriptor sourceTuple = descTbl.createTupleDescriptor("synthetic-source");
            SlotDescriptor sourceSlot = descTbl.addSlotDescriptor(sourceTuple);
            sourceSlot.setColumn(new Column("id", IntegerType.INT));
            sourceSlot.setIsMaterialized(true);
            sourceTuple.computeMemLayout();
            PlanNode source = new EmptySetNode(execPlan.getNextNodeId(), new ArrayList<>(List.of(sourceTuple.getId())));
            root = new HashJoinNode(execPlan.getNextNodeId(), targetScan, source, joinOp,
                    Collections.emptyList(), Collections.emptyList());
        }
        execPlan.getFragments().get(0).setPlanRoot(root);

        Method method = MergeIntoPlanner.class.getDeclaredMethod(
                "findMergeTargetContext", ExecPlan.class, IcebergTable.class, boolean.class);
        method.setAccessible(true);
        InvocationTargetException exception = assertThrows(InvocationTargetException.class,
                () -> method.invoke(null, execPlan, targetScan.getIcebergTable(), matchedOnly));
        assertTrue(exception.getCause() instanceof IllegalStateException,
                "Row-locator slots without a MERGE join must fail loud: " + exception.getCause());
        return (IllegalStateException) exception.getCause();
    }

    // Runs findMergeTargetContext on a join whose child rowLocatorChild emits the target
    // row-locator slots but holds no target scan, and returns the error it must throw.
    private static IllegalStateException invokeLocatorOnSyntheticJoin(JoinOperator joinOp, int rowLocatorChild)
            throws Exception {
        ExecPlan execPlan = new ExecPlan();
        DescriptorTable descTbl = execPlan.getDescTbl();

        TupleDescriptor sourceTuple = descTbl.createTupleDescriptor("synthetic-source");
        SlotDescriptor sourceSlot = descTbl.addSlotDescriptor(sourceTuple);
        sourceSlot.setColumn(new Column("id", IntegerType.INT));
        sourceSlot.setIsMaterialized(true);
        sourceTuple.computeMemLayout();

        TupleDescriptor targetTuple = descTbl.createTupleDescriptor("synthetic-target-row-locator");
        SlotDescriptor fileSlot = descTbl.addSlotDescriptor(targetTuple);
        fileSlot.setColumn(new Column("_file", VarcharType.VARCHAR));
        fileSlot.setIsMaterialized(true);
        SlotDescriptor posSlot = descTbl.addSlotDescriptor(targetTuple);
        posSlot.setColumn(new Column("_pos", IntegerType.BIGINT));
        posSlot.setIsMaterialized(true);
        targetTuple.computeMemLayout();

        PlanNode source = new EmptySetNode(new PlanNodeId(0), new ArrayList<>(List.of(sourceTuple.getId())));
        PlanNode rowLocatorOnlyTarget =
                new EmptySetNode(new PlanNodeId(1), new ArrayList<>(List.of(targetTuple.getId())));
        PlanNode left = rowLocatorChild == 0 ? rowLocatorOnlyTarget : source;
        PlanNode right = rowLocatorChild == 0 ? source : rowLocatorOnlyTarget;
        HashJoinNode joinNode = new HashJoinNode(new PlanNodeId(2), left, right,
                joinOp, Collections.emptyList(), Collections.emptyList());
        execPlan.getFragments().add(new PlanFragment(new PlanFragmentId(0), joinNode, DataPartition.UNPARTITIONED));
        execPlan.getOutputExprs().add(new SlotRef(fileSlot));
        execPlan.getOutputExprs().add(new SlotRef(posSlot));

        Method method = MergeIntoPlanner.class.getDeclaredMethod(
                "findMergeTargetContext", ExecPlan.class, IcebergTable.class, boolean.class);
        method.setAccessible(true);
        IcebergTable targetTable = new IcebergTable(1, "srTableName", "iceberg0", "resource_name",
                "unpartitioned_db", "t0_v2", "", Collections.emptyList(), null, new HashMap<>());

        InvocationTargetException exception = assertThrows(InvocationTargetException.class,
                () -> method.invoke(null, execPlan, targetTable, false));
        assertTrue(exception.getCause() instanceof IllegalStateException,
                "Row-locator slots on an unbound join must fail loud: " + exception.getCause());
        return (IllegalStateException) exception.getCause();
    }

    // The MERGE target scan: the Iceberg scan producing the _file/_pos outputs.
    private static IcebergScanNode findRowLocatorScan(ExecPlan execPlan) {
        int fileSlotId = ((SlotRef) execPlan.getOutputExprs().get(0)).getSlotId().asInt();
        int posSlotId = ((SlotRef) execPlan.getOutputExprs().get(1)).getSlotId().asInt();
        for (IcebergScanNode scanNode : findNodes(execPlan, IcebergScanNode.class)) {
            var slotIds = scanNode.getSlotIds(execPlan.getDescTbl());
            if (slotIds.contains(fileSlotId) && slotIds.contains(posSlotId)) {
                return scanNode;
            }
        }
        return null;
    }

    // The joins on the way from the duplicate-match check down to the MERGE target scan, topmost
    // first. With no join between the MERGE join and its target scan, the MERGE join is the last.
    private static List<JoinNode> findJoinsAboveTargetScan(ExecPlan execPlan, String explainString) {
        EnforceUniqueRowLocatorNode enforceNode = findNode(execPlan, EnforceUniqueRowLocatorNode.class);
        assertNotNull(enforceNode, "Plan must contain an EnforceUniqueRowLocatorNode:\n" + explainString);
        IcebergScanNode targetScan = findRowLocatorScan(execPlan);
        assertNotNull(targetScan, "Plan must contain the MERGE target scan:\n" + explainString);
        List<PlanNode> path = findPath(enforceNode, targetScan);
        assertNotNull(path, "The duplicate check must sit above the MERGE target scan:\n" + explainString);
        List<JoinNode> joins = new ArrayList<>();
        for (PlanNode node : path) {
            if (node instanceof JoinNode joinNode) {
                joins.add(joinNode);
            }
        }
        assertFalse(joins.isEmpty(), "The duplicate check must sit above the MERGE join:\n" + explainString);
        return joins;
    }

    // The nodes from root down to target, or null when target is not under root.
    private static List<PlanNode> findPath(PlanNode root, PlanNode target) {
        if (root == target) {
            return new ArrayList<>(List.of(root));
        }
        for (PlanNode child : root.getChildren()) {
            List<PlanNode> path = findPath(child, target);
            if (path != null) {
                path.add(0, root);
                return path;
            }
        }
        return null;
    }

    // The duplicate-match check guards mergeJoin: a shuffle join with the MERGE target scan on the
    // side it does not preserve, or an inner join with the target as child 0 that may also broadcast
    // the source, in the fragment of the check, with post-join passthrough off.
    private static void assertGuardedMergeJoin(ExecPlan execPlan, JoinNode mergeJoin, String explainString) {
        assertTrue(mergeJoin instanceof HashJoinNode, "The MERGE join must be a hash join:\n" + explainString);
        JoinOperator joinOp = mergeJoin.getJoinOp();
        assertTrue(joinOp == JoinOperator.LEFT_OUTER_JOIN || joinOp == JoinOperator.RIGHT_OUTER_JOIN
                || joinOp == JoinOperator.INNER_JOIN, "Unexpected MERGE join " + joinOp + ":\n" + explainString);
        int targetChild = joinOp == JoinOperator.LEFT_OUTER_JOIN ? 1 : 0;
        assertTrue(findNodesUnder(mergeJoin.getChild(targetChild), IcebergScanNode.class)
                .contains(findRowLocatorScan(execPlan)), "The MERGE target scan is on the wrong side:\n" + explainString);
        // A broadcast join replicates child 1, the source of an inner join.
        if (joinOp != JoinOperator.INNER_JOIN || mergeJoin.getDistrMode() != JoinNode.DistributionMode.BROADCAST) {
            assertEquals(JoinNode.DistributionMode.PARTITIONED, mergeJoin.getDistrMode(),
                    "The MERGE join must not broadcast the target:\n" + explainString);
        }
        assertFalse(mergeJoin.getCanLocalShuffle(),
                "The planner must bind the duplicate check to the MERGE join:\n" + explainString);
        assertEquals(findNode(execPlan, EnforceUniqueRowLocatorNode.class).getFragment(), mergeJoin.getFragment(),
                "The duplicate check must sit in the MERGE join's fragment:\n" + explainString);
    }

    private static <T extends PlanNode> List<T> findNodesUnder(PlanNode root, Class<T> clazz) {
        List<T> matches = new ArrayList<>();
        Queue<PlanNode> queue = new ArrayDeque<>();
        queue.add(root);
        while (!queue.isEmpty()) {
            PlanNode node = queue.poll();
            if (clazz.isInstance(node)) {
                matches.add(clazz.cast(node));
            }
            queue.addAll(node.getChildren());
        }
        return matches;
    }

    private static <T extends PlanNode> T findNodeUnder(PlanNode root, Class<T> clazz) {
        Queue<PlanNode> queue = new ArrayDeque<>();
        queue.add(root);
        while (!queue.isEmpty()) {
            PlanNode node = queue.poll();
            if (clazz.isInstance(node)) {
                return clazz.cast(node);
            }
            queue.addAll(node.getChildren());
        }
        return null;
    }

<<<<<<< HEAD
=======
    // A partitioned V3 MERGE shuffles a matched row by its file's key and an inserted row
    // (NULL _file) by the current spec id and the partition value of its new `date`, which the planner finds by
    // name: `date` is output 4 but schema column 2. An inserted row takes salt 0, or rand() with
    // enable_iceberg_merge_insert_spread. An unpartitioned MERGE shuffles by _file, plus a random number for the
    // inserted rows. Without NOT MATCHED, the file side keys alone and the source rows no clause matches (NULL _file,
    // dropped by the sink) still spread. The sink output is
    // [_file, _pos, data..., row lineage, file shuffle..., op_code], and the duplicate check stays in the join's
    // fragment, below the new shuffle. An encrypted table is refused.
    @Test
    public void testIcebergV3MergeShufflesByDataFile() throws Exception {
        // a two-row source: a one-row source plans a nest-loop join gathered to one instance, with no shuffle at all
        String sql = "MERGE INTO iceberg0.partitioned_db.t1 AS t " +
                "USING (SELECT 1 AS id, 'a' AS data, '2024-01-01' AS date " +
                "UNION ALL SELECT 2 AS id, 'b' AS data, '2024-01-02' AS date) AS s " +
                "ON t.id = s.id " +
                "WHEN MATCHED THEN UPDATE SET data = s.data " +
                "WHEN NOT MATCHED THEN INSERT (id, data, date) VALUES (s.id, s.data, s.date)";
        ExecPlan execPlan = planUnderV3RowDelta(sql, 4);

        // spec id, partition value of date, old partition key, salt
        assertEquals(List.of("iceberg_file_shuffle", "iceberg_file_shuffle", "$file_old_partition_key",
                "iceberg_file_shuffle"), sinkShuffleColumnNames(execPlan));
        List<Expr> shuffle = sinkShuffleExprs(execPlan);
        assertTrue(shuffle.get(0).getType().isInt());
        assertTrue(shuffle.get(1).getType().isStringType());
        assertTrue(shuffle.get(3).getType().isBigint());
        // the optimizer shares `_file IS NULL` as a common expression, so the CASE shows its slot
        String explain = execPlan.getExplainString(TExplainLevel.NORMAL);
        assertTrue(explain.contains("THEN 0 ELSE pmod(CAST(murmur_hash3_32("), explain);
        assertFalse(explain.contains("rand()"), explain);

        List<Expr> outputs = execPlan.getOutputExprs();
        assertEquals(12, outputs.size());
        assertTrue(outputs.get(11).getType().isTinyint(), "op_code must stay the last sink column");
        assertEquals(List.of(IcebergTable.FILE_PATH, IcebergTable.ROW_POSITION, "id", "data", "date",
                IcebergTable.ROW_ID, IcebergTable.LAST_UPDATED_SEQUENCE_NUMBER,
                "$file_shuffle_0", "$file_shuffle_1", "$file_shuffle_2", "$file_shuffle_3", "op_code"),
                sinkColumnNames(execPlan));
        // the file shuffle columns right before op_code are the hash columns, so the BE hashes the same values
        for (int i = 0; i < shuffle.size(); i++) {
            assertEquals(((SlotRef) shuffle.get(i)).getSlotId(), ((SlotRef) outputs.get(7 + i)).getSlotId());
        }
        // and the sink tells the BE how many there are
        assertEquals(4, execPlan.getFragments().get(0).sinkToThrift().getIceberg_table_sink()
                .getRow_delta_file_shuffle_column_count());
        // every row writes a NULL sequence number, which inherits the sequence number of this commit
        SlotId sequenceNumber = ((SlotRef) outputs.get(6)).getSlotId();
        assertTrue(findNodes(execPlan, ProjectNode.class).stream()
                .map(project -> project.getSlotMap().get(sequenceNumber))
                .anyMatch(expr -> expr instanceof NullLiteral));

        EnforceUniqueRowLocatorNode enforceNode = findNode(execPlan, EnforceUniqueRowLocatorNode.class);
        assertNotNull(enforceNode);
        assertNotEquals(execPlan.getFragments().get(0), enforceNode.getFragment());

        String spread = "THEN rand() ELSE 0.0 END";
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        sessionVariable.setEnableIcebergMergeInsertSpread(true);
        try {
            execPlan = planUnderV3RowDelta(sql, 1);
            assertTrue(sinkShuffleExprs(execPlan).get(3).getType().isDouble());
            explain = execPlan.getExplainString(TExplainLevel.NORMAL);
            assertTrue(explain.contains(spread), explain);
        } finally {
            sessionVariable.setEnableIcebergMergeInsertSpread(false);
        }

        String matchedOnly = sql.substring(0, sql.indexOf(" WHEN NOT MATCHED"));
        execPlan = planUnderV3RowDelta(matchedOnly, 1);
        assertEquals(List.of("$file_spec_id", "$file_partition_value_0", "$file_old_partition_key",
                "iceberg_file_shuffle"), sinkShuffleColumnNames(execPlan));
        explain = execPlan.getExplainString(TExplainLevel.NORMAL);
        assertTrue(explain.contains(spread), explain);
        assertTrue(explain.contains("INNER JOIN (BROADCAST)"), explain);

        for (String unpartitioned : List.of(sql, matchedOnly)) {
            execPlan = planUnderV3RowDelta(unpartitioned.replace("partitioned_db.t1", "unpartitioned_db.t0"), 1);
            assertEquals(List.of(IcebergTable.FILE_PATH, "iceberg_file_shuffle"), sinkShuffleColumnNames(execPlan));
            assertTrue(sinkShuffleExprs(execPlan).get(1).getType().isDouble());
            // plus _file and the random column again, as file shuffle columns
            assertEquals(10, execPlan.getOutputExprs().size());
        }

        // the row delta writes its files unencrypted, so an encrypted table fails before any is written, as for DELETE
        DeletePlanTest.mockEncryptedIcebergTables();
        for (String merge : List.of(sql, matchedOnly)) {
            SemanticException e = assertThrows(SemanticException.class, () -> planUnderV3RowDelta(merge, 1), merge);
            assertTrue(e.getMessage().contains("MERGE INTO on encrypted Iceberg table"), e.getMessage());
        }
    }

    // enable_iceberg_merge_insert_spread sends the inserted rows of a partition to all sink drivers, each of which
    // writes a file for the partition. So the sink then keeps the DOP of the fragment instead of one driver per core.
    @Test
    public void testIcebergV3MergeSinkDop() throws Exception {
        String sql = "MERGE INTO iceberg0.partitioned_db.t1 AS t " +
                "USING (SELECT 1 AS id, 'a' AS data, '2024-01-01' AS date " +
                "UNION ALL SELECT 2 AS id, 'b' AS data, '2024-01-02' AS date) AS s " +
                "ON t.id = s.id " +
                "WHEN MATCHED THEN UPDATE SET data = s.data " +
                "WHEN NOT MATCHED THEN INSERT (id, data, date) VALUES (s.id, s.data, s.date)";
        String matchedOnly = sql.substring(0, sql.indexOf(" WHEN NOT MATCHED"));
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        int previousPipelineDop = sessionVariable.getPipelineDop();
        try {
            sessionVariable.setPipelineDop(3);
            assertEquals(0, tableSinkDop(planUnderV3RowDelta(sql, 1)));
            // a salt of _file bounds the files of a partition by itself
            assertEquals(0, tableSinkDop(planUnderV3RowDelta(sql, 4)));

            sessionVariable.setEnableIcebergMergeInsertSpread(true);
            assertEquals(3, tableSinkDop(planUnderV3RowDelta(sql, 1)));
            // only the rows that the sink drops are spread
            assertEquals(0, tableSinkDop(planUnderV3RowDelta(matchedOnly, 1)));
        } finally {
            sessionVariable.setEnableIcebergMergeInsertSpread(false);
            sessionVariable.setPipelineDop(previousPipelineDop);
        }
    }

    // A matched row of a data file of an older partition spec shuffles by the file's old partition, or by its path, so
    // every sink driver may write files of every current partition: the sink keeps the DOP of the fragment.
    @Test
    public void testIcebergV3MergeOlderSpecFileSinkDop() throws Exception {
        String sql = "MERGE INTO iceberg0.partitioned_db.t1 AS t " +
                "USING (SELECT 1 AS id, 'a' AS data UNION ALL SELECT 2 AS id, 'b' AS data) AS s " +
                "ON t.id = s.id WHEN MATCHED THEN UPDATE SET data = s.data";
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        int previousPipelineDop = sessionVariable.getPipelineDop();
        try {
            sessionVariable.setPipelineDop(3);
            mockScannedFiles(0);
            assertEquals(0, tableSinkDop(planUnderV3RowDelta(sql, 1)));
            mockScannedFiles(0, 1);
            assertEquals(3, tableSinkDop(planUnderV3RowDelta(sql, 1)));
        } finally {
            sessionVariable.setPipelineDop(previousPipelineDop);
        }
    }

    // The scans of Iceberg tables find a data file of each partition spec; the mocked tables have spec 0.
    static void mockScannedFiles(int... specIds) {
        List<RemoteFileInfo> files = new ArrayList<>();
        for (int specId : specIds) {
            PartitionSpec spec = PartitionSpec.builderFor(new Schema()).withSpecId(specId).build();
            DataFile file = DataFiles.builder(spec).withPath("/data/" + specId + ".parquet").withFileSizeInBytes(10)
                    .withRecordCount(1).build();
            files.add(new IcebergRemoteFileInfo(new BaseFileScanTask(file, new DeleteFile[0],
                    SchemaParser.toJson(spec.schema()), PartitionSpecParser.toJson(spec),
                    ResidualEvaluator.unpartitioned(Expressions.alwaysTrue()))));
        }
        new MockUp<MetadataMgr>() {
            @Mock
            public List<RemoteFileInfo> getRemoteFiles(Table table, GetRemoteFilesParams params) {
                return files;
            }
        };
    }

    // The snapshots of the mocked tables have data files of these partition specs.
    static void mockSnapshotSpecs(int... specIds) {
        Map<Integer, PartitionSpec> specs = new HashMap<>();
        for (int specId : specIds) {
            specs.put(specId, PartitionSpec.builderFor(new Schema()).withSpecId(specId).build());
        }
        new MockUp<IcebergMetadata>() {
            @Mock
            public Map<Integer, PartitionSpec> getSnapshotSpecs(IcebergTable table, long snapshotId) {
                return specs;
            }
        };
    }

    private static int tableSinkDop(ExecPlan execPlan) {
        return DeletePlanTest.createFragmentInstance(execPlan.getTopFragment()).getTableSinkDop();
    }

    // A partitioned V2 MERGE shuffles by partition. With iceberg_row_delta_salt_buckets above 1 it shuffles as a V3 one
    // does, but an inserted row, whose _file is NULL, takes a salt of the source columns of its new partition, one per
    // node, or rand() with enable_iceberg_merge_insert_spread, which alone does not change a V2 plan.
    @Test
    public void testIcebergV2MergeShufflesByDataFileWithSaltBuckets() throws Exception {
        String sql = "MERGE INTO iceberg0.partitioned_db.t1_v2 AS t " +
                "USING (SELECT 1 AS id, 'a' AS data, '2024-01-01' AS date " +
                "UNION ALL SELECT 2 AS id, 'b' AS data, '2024-01-02' AS date) AS s " +
                "ON t.id = s.id " +
                "WHEN MATCHED THEN UPDATE SET data = s.data " +
                "WHEN NOT MATCHED THEN INSERT (id, data, date) VALUES (s.id, s.data, s.date)";
        List<String> dataColumns = List.of(IcebergTable.FILE_PATH, IcebergTable.ROW_POSITION, "id", "data", "date");
        SessionVariable sessionVariable = connectContext.getSessionVariable();

        for (boolean insertSpread : List.of(false, true)) {
            sessionVariable.setEnableIcebergMergeInsertSpread(insertSpread);
            try {
                ExecPlan execPlan = planUnderV3RowDelta(sql, 1);
                assertEquals(1, sinkShuffleExprs(execPlan).size());
                List<String> sinkColumns = new ArrayList<>(dataColumns);
                sinkColumns.add("op_code");
                assertEquals(sinkColumns, sinkColumnNames(execPlan));
                assertFalse(execPlan.getExplainString(TExplainLevel.VERBOSE).contains("$file_"));
                assertFalse(execPlan.getFragments().get(0).sinkToThrift().getIceberg_table_sink()
                        .isSetRow_delta_file_shuffle_column_count());

                execPlan = planUnderV3RowDelta(sql, 4);
                // spec id, partition value of date, old partition key, salt
                assertEquals(List.of("iceberg_file_shuffle", "iceberg_file_shuffle", "$file_old_partition_key",
                        "iceberg_file_shuffle"), sinkShuffleColumnNames(execPlan));
                sinkColumns.addAll(dataColumns.size(),
                        List.of("$file_shuffle_0", "$file_shuffle_1", "$file_shuffle_2", "$file_shuffle_3"));
                assertEquals(sinkColumns, sinkColumnNames(execPlan));
                TIcebergTableSink sink = execPlan.getFragments().get(0).sinkToThrift().getIceberg_table_sink();
                assertEquals(2, sink.getFormat_version());
                assertEquals(4, sink.getRow_delta_file_shuffle_column_count());
                String explain = execPlan.getExplainString(TExplainLevel.NORMAL);
                // the salt bounds the files of a partition, unless the inserted rows go to all sink drivers
                assertEquals(insertSpread ? execPlan.getTopFragment().getPipelineDop() : 0, tableSinkDop(execPlan));
                int nodes = connectContext.getQueryExecNodeNumber();
                assertTrue(Pattern.compile(insertSpread ? "THEN rand\\(\\) ELSE CAST\\(pmod\\(CAST\\(murmur_hash3_32\\("
                        : "THEN pmod\\(CAST\\(murmur_hash3_32\\(coalesce\\(.*, ''\\)\\) AS BIGINT\\), " + nodes
                        + "\\) ELSE pmod\\(CAST\\(murmur_hash3_32\\(").matcher(explain).find(), explain);
            } finally {
                sessionVariable.setEnableIcebergMergeInsertSpread(false);
            }
        }
    }

    // iceberg_row_delta_salt_buckets = 0: the planner decides the buckets of a V2 table. Of the conditions only those
    // of the join on the target alone filter it: a WHEN clause does not, as a row it rejects may match another one.
    @Test
    public void testIcebergV2MergeWithSaltBucketsThePlannerDecides() throws Exception {
        int[] buckets = {1};
        List<String> asked = new ArrayList<>();
        List<Boolean> joined = new ArrayList<>();
        List<Set<String>> columns = new ArrayList<>();
        List<Double> estimates = new ArrayList<>();
        new MockUp<IcebergRowDeltaSalt>() {
            @Mock
            public IcebergRowDeltaSalt.Salt decide(IcebergTable table, List<ScalarOperator> conjuncts,
                                                   boolean isJoined, Set<String> filterColumns, int nodes,
                                                   int driversPerNode, DoubleSupplier estimatedRows) {
                estimates.add(estimatedRows.getAsDouble());
                joined.add(isJoined);
                columns.add(filterColumns);
                conjuncts.forEach(conjunct -> asked.add(conjunct.toString().replaceAll("\\d+: ", "")));
                return new IcebergRowDeltaSalt.Salt(buckets[0], buckets[0] == 1 ? 0 : 2000000);
            }
        };
        String sql = "MERGE INTO iceberg0.partitioned_db.t1_v2 AS t " +
                "USING (SELECT 1 AS id, 'a' AS data, '2024-01-01' AS date " +
                "UNION ALL SELECT 2 AS id, 'b' AS data, '2024-01-02' AS date) AS s " +
                "ON t.id = s.id AND t.date = '2024-01-03' AND s.data > 'A' " +
                "WHEN MATCHED AND t.data = 'x' THEN UPDATE SET data = s.data " +
                "WHEN NOT MATCHED THEN INSERT (id, data, date) VALUES (s.id, s.data, s.date)";
        String partitionShuffle = planUnderV3RowDelta(sql, 1).getExplainString(TExplainLevel.NORMAL);
        assertEquals(List.of(), asked);
        ExecPlan execPlan = planUnderV3RowDelta(sql, 0);
        assertEquals(List.of("date = 2024-01-03"), asked);
        assertEquals(List.of(true), joined);
        // also those of the WHEN clauses, but not those of the source, though they have the same names
        assertEquals(List.of(Set.of("id", "date", "data")), columns);
        columns.clear();
        planUnderV3RowDelta(sql.replace("AND t.data = 'x' ", ""), 0);
        assertEquals(List.of(Set.of("id", "date")), columns);
        asked.clear();
        joined.clear();
        assertEquals(withoutSlotIds(partitionShuffle), withoutSlotIds(execPlan.getExplainString(TExplainLevel.NORMAL)));
        assertFalse(execPlan.getFragments().get(0).sinkToThrift().getIceberg_table_sink()
                .isSetRow_delta_file_shuffle_column_count());

        buckets[0] = 7;
        execPlan = planUnderV3RowDelta(sql, 0);
        assertEquals(4, sinkShuffleExprs(execPlan).size());
        String explain = execPlan.getExplainString(TExplainLevel.NORMAL);
        assertTrue(Pattern.compile("pmod\\(CAST\\(murmur_hash3_32\\(.* DIV 2000000 AS .*, 7\\)")
                .matcher(explain).find(), explain);

        // the dates come from the source
        joined.clear();
        asked.clear();
        String update = " AS s ON t.id = s.id AND t.date = s.date WHEN MATCHED THEN UPDATE SET data = 'x'";
        planUnderV3RowDelta("MERGE INTO iceberg0.partitioned_db.t1_v2 AS t " +
                "USING (SELECT id, date FROM iceberg0.partitioned_db.t1)" + update, 0);
        assertEquals(List.of(true), joined);
        assertEquals(List.of(), asked);
        // a single constant row
        planUnderV3RowDelta("MERGE INTO iceberg0.partitioned_db.t1_v2 AS t " +
                "USING (SELECT 1 AS id, '2024-01-01' AS date)" + update, 0);
        assertEquals(List.of("id = 1", "date = 2024-01-01"), asked);

        // the rows of the final plan, but not if the join has no statistics to tell them
        estimates.clear();
        String merge = "MERGE INTO iceberg0.partitioned_db.t1_v2 AS t USING iceberg0.unpartitioned_db.t0 AS s " +
                "ON t.id = s.id WHEN MATCHED THEN UPDATE SET data = s.data";
        planUnderV3RowDelta(merge, 0);
        // nor those that no WHEN clause matches, which the plan has until the sink drops them
        double written;
        try (AutoCloseable ignored = analyzeColumns()) {
            execPlan = planUnderV3RowDelta(merge, 0);
            planUnderV3RowDelta(merge.replace("WHEN MATCHED", "WHEN MATCHED AND s.id = 7"), 0);
            written = getExecPlan("SELECT t.data FROM iceberg0.partitioned_db.t1_v2 AS t " +
                    "JOIN iceberg0.unpartitioned_db.t0 AS s ON t.id = s.id WHERE s.id = 7")
                    .getPhysicalPlan().getStatistics().getOutputRowCount();
        }
        double all = execPlan.getPhysicalPlan().getStatistics().getOutputRowCount();
        assertTrue(written < all / 10, written + " of " + all);
        assertEquals(List.of(Double.POSITIVE_INFINITY, all, written), estimates);
    }

    // iceberg_row_delta_salt_buckets = 0: the planner counts the rows of the join that a WHEN clause matches, and all of
    // them if it cannot tell.
    @Test
    public void testIcebergV2MergeEstimatesTheRowsItWrites() throws Exception {
        List<Double> estimates = new ArrayList<>();
        new MockUp<IcebergRowDeltaSalt>() {
            @Mock
            public IcebergRowDeltaSalt.Salt decide(IcebergTable table, List<ScalarOperator> conjuncts,
                                                   boolean isJoined, Set<String> filterColumns, int nodes,
                                                   int driversPerNode, DoubleSupplier estimatedRows) {
                estimates.add(estimatedRows.getAsDouble());
                return new IcebergRowDeltaSalt.Salt(1, 0);
            }
        };
        String merge = "MERGE INTO iceberg0.partitioned_db.t1_v2 AS t USING iceberg0.unpartitioned_db.t0 AS s " +
                "ON t.id = s.id ";
        String update = "WHEN MATCHED THEN UPDATE SET data = s.data ";
        String updateSome = "WHEN MATCHED AND s.id = 7 THEN UPDATE SET data = s.data ";
        String deleteSome = "WHEN MATCHED AND s.id = 8 THEN DELETE ";
        String insert = "WHEN NOT MATCHED THEN INSERT (id, data, date) VALUES (s.id, s.data, '2024-01-01')";
        try (AutoCloseable ignored = analyzeColumns()) {
            double all = planUnderV3RowDelta(merge + update + insert, 0).getPhysicalPlan().getStatistics()
                    .getOutputRowCount();
            // a clause for every row, whatever the others are
            planUnderV3RowDelta(merge + deleteSome + update + insert, 0);
            assertEquals(List.of(all, all), estimates);

            estimates.clear();
            planUnderV3RowDelta(merge + updateSome + insert, 0);
            planUnderV3RowDelta(merge + deleteSome + updateSome + insert, 0);
            for (double estimate : estimates) {
                assertTrue(estimate < all / 5, estimate + " of " + all);
            }

            // a condition that hardly leaves out a row
            estimates.clear();
            planUnderV3RowDelta(merge + update.replace("WHEN MATCHED", "WHEN MATCHED AND t.data <> s.data") + insert, 0);
            assertEquals(all, estimates.get(0), all / 100);

            // a condition on a column without statistics
            estimates.clear();
            try (AutoCloseable ignoredToo = analyzeColumns("data")) {
                String unknown = merge + update.replace("WHEN MATCHED", "WHEN MATCHED AND s.data <> 'x'");
                planUnderV3RowDelta(unknown, 0);
                planUnderV3RowDelta(unknown + insert, 0);
                // one that becomes a condition of the join
                planUnderV3RowDelta(unknown.replace("s.data <> 'x'", "s.data <> t.data"), 0);
            }
            assertEquals(List.of(all, all, all), estimates);
        }
    }

    // The planner decides on a salt for the drivers the sink then has: one per core, but with
    // enable_iceberg_merge_insert_spread as many as its fragment has.
    @Test
    public void testIcebergV2MergeSaltCountsTheDriversOfTheSink() throws Exception {
        new MockUp<BackendResourceStat>() {
            @Mock
            public int getAvgNumCoresOfBe(long warehouseId) {
                return 32;
            }
        };
        List<Integer> drivers = new ArrayList<>();
        new MockUp<IcebergRowDeltaSalt>() {
            @Mock
            public IcebergRowDeltaSalt.Salt decide(IcebergTable table, List<ScalarOperator> conjuncts,
                                                   boolean isJoined, Set<String> filterColumns, int nodes,
                                                   int driversPerNode, DoubleSupplier estimatedRows) {
                drivers.add(driversPerNode);
                return new IcebergRowDeltaSalt.Salt(4, 0);
            }
        };
        String update = "MERGE INTO iceberg0.partitioned_db.t1_v2 AS t USING iceberg0.unpartitioned_db.t0 AS s " +
                "ON t.id = s.id WHEN MATCHED THEN UPDATE SET data = s.data";
        String upsert = update + " WHEN NOT MATCHED THEN INSERT (id, data, date) VALUES (s.id, s.data, '2024-01-01')";
        SessionVariable previous = connectContext.getSessionVariable();
        // the drivers the planner counts and the DOP of the sink, 0 for one per core
        BiFunction<String, Consumer<SessionVariable>, List<Integer>> countedAndSinkDop = (sql, set) -> {
            // planning replaces the session variable by a copy
            SessionVariable sessionVariable = (SessionVariable) previous.clone();
            sessionVariable.setEnableIcebergMergeInsertSpread(true);
            set.accept(sessionVariable);
            connectContext.setSessionVariable(sessionVariable);
            drivers.clear();
            try {
                int sinkDop = tableSinkDop(planUnderV3RowDelta(sql, 0));
                assertEquals(1, drivers.size());
                return List.of(drivers.get(0), sinkDop);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        };
        try {
            assertEquals(List.of(32, 0), countedAndSinkDop.apply(upsert, sv -> sv.setEnableIcebergMergeInsertSpread(false)));
            // no inserted rows to spread
            assertEquals(List.of(32, 0), countedAndSinkDop.apply(update, sv -> { }));
            assertEquals(List.of(8, 8), countedAndSinkDop.apply(upsert, sv -> { }));
            assertEquals(List.of(16, 16), countedAndSinkDop.apply(upsert, sv -> sv.setPipelineSinkDop(16)));
            assertEquals(List.of(3, 3), countedAndSinkDop.apply(upsert, sv -> sv.setPipelineDop(3)));
            assertEquals(List.of(2, 2), countedAndSinkDop.apply(upsert, sv -> {
                sv.setEnableAdaptiveSinkDop(false);
                sv.setParallelExecInstanceNum(2);
            }));
        } finally {
            connectContext.setSessionVariable(previous);
        }
    }

    // Gives every column of the external tables statistics until closed, as the cache loads them: none for a scan that
    // asks for a column its table does not have. Except the columns of these names.
    static AutoCloseable analyzeColumns(String... except) {
        StatisticStorage original = GlobalStateMgr.getCurrentState().getStatisticStorage();
        GlobalStateMgr.getCurrentState().setStatisticStorage(new EmptyStatisticStorage() {
            @Override
            public List<ConnectorTableColumnStats> getConnectorTableStatistics(Table table, List<String> columns) {
                boolean loaded = columns.stream().allMatch(
                        column -> StatisticUtils.resolveQueryStatisticsColumnType(table, column) != null);
                return columns.stream().map(column -> loaded && !List.of(except).contains(column)
                        ? new ConnectorTableColumnStats(new ColumnStatistic(0, 1000, 0, 8, 500), 1000, "")
                        : ConnectorTableColumnStats.unknown()).toList();
            }
        });
        return () -> GlobalStateMgr.getCurrentState().setStatisticStorage(original);
    }

    private static ExecPlan planUnderV3RowDelta(String sql, int saltBuckets) throws Exception {
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        int previousSaltBuckets = sessionVariable.getIcebergRowDeltaSaltBuckets();
        sessionVariable.setIcebergRowDeltaSaltBuckets(saltBuckets);
        try {
            return getMergeExecPlan(sql);
        } finally {
            sessionVariable.setIcebergRowDeltaSaltBuckets(previousSaltBuckets);
        }
    }

    static String withoutSlotIds(String explain) {
        return explain.replaceAll("\\d+: |<slot \\d+> |slots: \\[[\\d, ]+]", "");
    }

    // The columns the sink fragment's input is hash-partitioned by.
    static List<Expr> sinkShuffleExprs(ExecPlan execPlan) {
        DataPartition partition = execPlan.getFragments().get(0).getDataPartition();
        assertSame(TPartitionType.HASH_PARTITIONED, partition.getType());
        return partition.getPartitionExprs();
    }

    static List<String> sinkShuffleColumnNames(ExecPlan execPlan) {
        return sinkShuffleExprs(execPlan).stream()
                .map(expr -> ExprToSql.toSql(expr).replaceFirst("^\\d+: ", "")).toList();
    }

    // The column names of the row-delta sink's tuple, by which the BE maps each column to an Iceberg field id.
    static List<String> sinkColumnNames(ExecPlan execPlan) {
        String explain = execPlan.getFragments().get(0).getSink().getExplainString("", TExplainLevel.NORMAL);
        Matcher tupleId = Pattern.compile("TUPLE ID: (\\d+)").matcher(explain);
        assertTrue(tupleId.find(), explain);
        return execPlan.getDescTbl().getTupleDesc(new TupleId(Integer.parseInt(tupleId.group(1)))).getSlots()
                .stream().map(slot -> slot.getColumn().getName()).toList();
    }

>>>>>>> f6c998e35f7 ([Enhancement][RB-3341] Spread an Iceberg V2 UPDATE or MERGE INTO of few partitions over more sink drivers (#75929))
    // A partition of the target stays on one sink driver of a node, so the sink runs with one driver per core (0), as
    // for an INSERT. An unpartitioned target keeps the DOP of the fragment.
    @Test
    public void testIcebergMergeSinkDop() throws Exception {
        String sql = "MERGE INTO iceberg0.partitioned_db.t1_v2 AS t " +
                "USING (SELECT 1 AS id, 'a' AS data, '2024-01-01' AS date " +
                "UNION ALL SELECT 2 AS id, 'b' AS data, '2024-01-02' AS date) AS s " +
                "ON t.id = s.id " +
                "WHEN MATCHED THEN UPDATE SET data = s.data " +
                "WHEN NOT MATCHED THEN INSERT (id, data, date) VALUES (s.id, s.data, s.date)";
        int previousPipelineDop = connectContext.getSessionVariable().getPipelineDop();
        connectContext.getSessionVariable().setPipelineDop(3);
        try {
            assertEquals(0, tableSinkDop(getMergeExecPlan(sql)));
            assertEquals(3, tableSinkDop(getMergeExecPlan(
                    sql.replace("partitioned_db.t1_v2", "unpartitioned_db.t0_v2"))));
        } finally {
            connectContext.getSessionVariable().setPipelineDop(previousPipelineDop);
        }
    }

    // Seed the BFS from EVERY fragment's plan root, not just the sink fragment.
    // After insertEnforceUniqueRowLocatorNode calls joinFragment.setPlanRoot(enforce),
    // the new root sits ABOVE the join, but the receiving ExchangeNode in the parent
    // fragment still links to the OLD root — so a getChildren() walk seeded only from
    // the sink fragment would never reach the enforce node. (The BE serializes each
    // fragment from its own planRoot, so this divergence is purely an FE-traversal
    // artifact and does not affect execution.)
    private static <T extends PlanNode> T findNode(ExecPlan execPlan, Class<T> clazz) {
        Queue<PlanNode> queue = new ArrayDeque<>();
        for (PlanFragment fragment : execPlan.getFragments()) {
            queue.add(fragment.getPlanRoot());
        }
        while (!queue.isEmpty()) {
            PlanNode node = queue.poll();
            if (clazz.isInstance(node)) {
                return clazz.cast(node);
            }
            queue.addAll(node.getChildren());
        }
        return null;
    }

    private static <T extends PlanNode> List<T> findNodes(ExecPlan execPlan, Class<T> clazz) {
        List<T> matches = new ArrayList<>();
        Queue<PlanNode> queue = new ArrayDeque<>();
        for (PlanFragment fragment : execPlan.getFragments()) {
            queue.add(fragment.getPlanRoot());
        }
        while (!queue.isEmpty()) {
            PlanNode node = queue.poll();
            if (clazz.isInstance(node)) {
                matches.add(clazz.cast(node));
            }
            queue.addAll(node.getChildren());
        }
        return matches;
    }

    private static TPlanNode findThriftNode(TPlan plan, int nodeId) {
        return plan.getNodes().stream()
                .filter(node -> node.node_id == nodeId)
                .findFirst()
                .orElse(null);
    }

    private static boolean setHashJoinInterpolatePassthrough(boolean value) throws Exception {
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        Field field = SessionVariable.class.getDeclaredField("hashJoinInterpolatePassthrough");
        field.setAccessible(true);
        boolean previous = field.getBoolean(sessionVariable);
        field.setBoolean(sessionVariable, value);
        return previous;
    }

    @Test
    public void testMergeRejectsNonPipelineEngine() {
        // The BE EnforceUniqueRowLocatorNode is pipeline-only; planning must fail fast
        // with a clear message instead of erroring out on the BE at runtime.
        String sql = "MERGE INTO iceberg0.unpartitioned_db.t0_v2 AS t " +
                "USING (SELECT 1 AS id, 'new' AS data, '2024-01-01' AS date) AS s " +
                "ON t.id = s.id " +
                "WHEN MATCHED THEN UPDATE SET data = s.data";
        boolean prev = connectContext.getSessionVariable().isEnablePipelineEngine();
        connectContext.getSessionVariable().setEnablePipelineEngine(false);
        try {
            Exception e = assertThrows(Exception.class, () -> getMergeExecPlan(sql));
            assertTrue(e.getMessage().contains("requires the pipeline engine"),
                    "Error should mention pipeline engine: " + e.getMessage());
        } finally {
            connectContext.getSessionVariable().setEnablePipelineEngine(prev);
        }
    }
}
