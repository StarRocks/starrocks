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

package com.starrocks.qe.feedback.analyzer;

import com.google.common.base.Predicates;
import com.google.common.collect.Maps;
import com.starrocks.common.FeConstants;
import com.starrocks.common.Pair;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.Status;
import com.starrocks.qe.DefaultCoordinator;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.qe.feedback.NodeExecStats;
import com.starrocks.qe.feedback.OperatorTuningGuides;
import com.starrocks.qe.feedback.PlanTuningAdvisor;
import com.starrocks.qe.feedback.guide.LeftChildEstimationErrorTuningGuide;
import com.starrocks.qe.feedback.guide.RightChildEstimationErrorTuningGuide;
import com.starrocks.qe.feedback.guide.StreamingAggTuningGuide;
import com.starrocks.qe.feedback.skeleton.ScanNode;
import com.starrocks.qe.feedback.skeleton.SkeletonBuilder;
import com.starrocks.qe.feedback.skeleton.SkeletonNode;
import com.starrocks.qe.feedback.skeleton.StreamingAggNode;
import com.starrocks.qe.scheduler.Coordinator.ScheduleOption;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.plan.DistributedEnvPlanTestBase;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;


class PlanTuningAnalyzerTest extends DistributedEnvPlanTestBase {

    @BeforeAll
    public static void beforeClass() throws Exception {
        DistributedEnvPlanTestBase.beforeClass();
        FeConstants.runningUnitTest = true;
    }

    @Test
    void testStreamingAnalyzer() throws Exception {
        String sql = "select count(*) from lineitem group by l_shipmode";
        ExecPlan execPlan = getExecPlan(sql);
        OptExpression root = execPlan.getPhysicalPlan();

        NodeExecStats localAgg = new NodeExecStats(1, 3000000000L, 2000000000L, 0, 0, 0);
        NodeExecStats globalAgg = new NodeExecStats(3, 500000, 7, 0, 0, 0);
        Map<Integer, NodeExecStats> map = Maps.newHashMap();
        map.put(1, localAgg);
        map.put(3, globalAgg);
        SkeletonBuilder skeletonBuilder = new SkeletonBuilder(map);
        Pair<SkeletonNode, Map<Integer, SkeletonNode>> pair = skeletonBuilder.buildSkeleton(root);
        OperatorTuningGuides tuningGuides = new OperatorTuningGuides(UUID.randomUUID(), 50);
        PlanTuningAnalyzer.getInstance().analyzePlan(execPlan.getPhysicalPlan(), pair.second, tuningGuides);
        Assertions.assertTrue(tuningGuides.getTuningGuides(2).get(0) instanceof StreamingAggTuningGuide);
    }

    private static void addStreamingAggGuide(Pair<SkeletonNode, Map<Integer, SkeletonNode>> pair,
                                             OperatorTuningGuides tuningGuides) {
        StreamingAggNode node = (StreamingAggNode) pair.second.values().stream()
                .filter(n -> n instanceof StreamingAggNode).findFirst().orElseThrow();
        tuningGuides.addTuningGuide(node.getNodeId(), node.getOperatorId(), new StreamingAggTuningGuide(node));
    }

    private OperatorTuningGuides analyzeAgg(String sql, NodeExecStats localAgg, NodeExecStats globalAgg)
            throws Exception {
        ExecPlan execPlan = getExecPlan(sql);
        Map<Integer, NodeExecStats> map = Maps.newHashMap();
        map.put(1, localAgg);
        map.put(3, globalAgg);
        Pair<SkeletonNode, Map<Integer, SkeletonNode>> pair =
                new SkeletonBuilder(map).buildSkeleton(execPlan.getPhysicalPlan());
        OperatorTuningGuides tuningGuides = new OperatorTuningGuides(UUID.randomUUID(), 50);
        PlanTuningAnalyzer.getInstance().analyzePlan(execPlan.getPhysicalPlan(), pair.second, tuningGuides);
        return tuningGuides;
    }

    // Post-filter count reads 200M/7 and would fire; the real 10M groups read 200M/10M = 20 and must not.
    @Test
    void testStreamingAnalyzerUsesGroupCountNotPostHavingRows() throws Exception {
        String sql = "select count(*) as c from lineitem group by l_shipmode having count(*) > 315";
        NodeExecStats localAgg = new NodeExecStats(1, 200000000L, 150000000L, 0, 0, 0);
        NodeExecStats globalAgg = new NodeExecStats(3, 200000000L, 7, 9999993L, 0, 0);
        Assertions.assertNull(analyzeAgg(sql, localAgg, globalAgg).getTuningGuides(2));
    }

    // The filter drops 5000000 of the 10000000 groups, HAVING then drops 4999993 of the 5000000 left
    // and 7 survive, so the three counters telescope back to the cardinality. On pull rows alone
    // 200M/7 would fire; on the real 10M groups it reads 20 and must not.
    @Test
    void testStreamingAnalyzerCountsRuntimeFilteredGroups() throws Exception {
        String sql = "select count(*) as c from lineitem group by l_shipmode having count(*) > 315";
        NodeExecStats localAgg = new NodeExecStats(1, 200000000L, 150000000L, 0, 0, 0);
        NodeExecStats globalAgg = new NodeExecStats(3, 200000000L, 7, 4999993L, 0, 5000000L);
        Assertions.assertNull(analyzeAgg(sql, localAgg, globalAgg).getTuningGuides(2));
    }

    // The predicate drops almost nothing, so the guide must still be produced.
    @Test
    void testStreamingAnalyzerStillFiresWhenHavingKeepsMostGroups() throws Exception {
        String sql = "select count(*) as c from lineitem group by l_shipmode having count(*) > 315";
        NodeExecStats localAgg = new NodeExecStats(1, 3000000000L, 2000000000L, 0, 0, 0);
        NodeExecStats globalAgg = new NodeExecStats(3, 500000, 7, 3, 0, 0);
        Assertions.assertTrue(analyzeAgg(sql, localAgg, globalAgg)
                .getTuningGuides(2).get(0) instanceof StreamingAggTuningGuide);
    }

    // An instance can run out of memory before it returns a batch with statistics. Then the coordinator throws and only
    // its status tells why the query failed; the guides must be dropped all the same.
    @Test
    void testOutOfMemoryWithoutResultBatchDiscardsTuningGuides() throws Exception {
        Pair<SkeletonNode, OperatorTuningGuides> advice =
                runFailedTunedQueryWithoutBatch(TStatusCode.MEM_LIMIT_EXCEEDED, 0);

        // A blacklisted pattern does not accept the same guides again.
        String sql = "select count(*) from lineitem group by l_shipmode";
        PlanTuningAdvisor.getInstance().putTuningGuides(sql, advice.first, advice.second);
        Assertions.assertEquals(0, PlanTuningAdvisor.getInstance().getAdvisorSize());
        PlanTuningAdvisor.getInstance().clearAllAdvisor();

        runFailedTunedQueryWithoutBatch(TStatusCode.CANCELLED, 1);
        PlanTuningAdvisor.getInstance().clearAllAdvisor();
    }

    // Without blacklisting the guides are still dropped, but a later execution may generate them again.
    @Test
    void testOutOfMemoryWithoutResultBatchDiscardsTuningGuidesWithoutBlacklist() throws Exception {
        boolean old = connectContext.getSessionVariable().isEnablePlanAdvisorBlacklist();
        connectContext.getSessionVariable().setEnablePlanAdvisorBlacklist(false);
        try {
            Pair<SkeletonNode, OperatorTuningGuides> advice =
                    runFailedTunedQueryWithoutBatch(TStatusCode.MEM_LIMIT_EXCEEDED, 0);
            String sql = "select count(*) from lineitem group by l_shipmode";
            PlanTuningAdvisor.getInstance().putTuningGuides(sql, advice.first, advice.second);
            Assertions.assertEquals(1, PlanTuningAdvisor.getInstance().getAdvisorSize());
            PlanTuningAdvisor.getInstance().clearAllAdvisor();
        } finally {
            connectContext.getSessionVariable().setEnablePlanAdvisorBlacklist(old);
        }
    }

    private Pair<SkeletonNode, OperatorTuningGuides> runFailedTunedQueryWithoutBatch(TStatusCode errorCode,
                                                                                     int expectedAdvisorSize)
            throws Exception {
        PlanTuningAdvisor.getInstance().clearAllAdvisor();
        String sql = "select count(*) from lineitem group by l_shipmode";
        StmtExecutor executor = new StmtExecutor(connectContext, UtFrameUtils.parseStmtWithNewParser(sql, connectContext));
        connectContext.setExecutor(executor);
        Pair<SkeletonNode, OperatorTuningGuides> advice = putStreamingAggGuide(sql);
        OperatorTuningGuides tuningGuides = advice.second;

        AtomicReference<OperatorTuningGuides> usedTuningGuides = new AtomicReference<>();
        new MockUp<DefaultCoordinator>() {
            @Mock
            public void startScheduling(ScheduleOption option) throws StarRocksException {
                usedTuningGuides.set(PlanTuningAdvisor.getInstance().getOperatorTuningGuides(connectContext.getQueryId()));
                throw new StarRocksException("query failed");
            }

            @Mock
            public Status getExecStatus() {
                return new Status(errorCode, "query failed");
            }
        };

        executor.execute();

        Assertions.assertTrue(connectContext.getState().isError());
        Assertions.assertSame(tuningGuides, usedTuningGuides.get());
        Assertions.assertNull(PlanTuningAdvisor.getInstance().getOperatorTuningGuides(connectContext.getQueryId()));
        Assertions.assertEquals(expectedAdvisorSize, PlanTuningAdvisor.getInstance().getAdvisorSize());
        connectContext.getState().reset();
        return advice;
    }

    private Pair<SkeletonNode, OperatorTuningGuides> putStreamingAggGuide(String sql) throws Exception {
        ExecPlan execPlan = getExecPlan(sql);
        Map<Integer, NodeExecStats> execStats = Maps.newHashMap();
        execStats.put(1, new NodeExecStats(1, 3000000000L, 2000000000L, 0, 0, 0));
        execStats.put(3, new NodeExecStats(3, 500000, 7, 0, 0, 0));
        Pair<SkeletonNode, Map<Integer, SkeletonNode>> pair =
                new SkeletonBuilder(execStats).buildSkeleton(execPlan.getPhysicalPlan());
        OperatorTuningGuides tuningGuides = new OperatorTuningGuides(UUID.randomUUID(), 50000);
        addStreamingAggGuide(pair, tuningGuides);
        PlanTuningAdvisor.getInstance().putTuningGuides(sql, pair.first, tuningGuides);
        return Pair.create(pair.first, tuningGuides);
    }

    @Test
    void testJoinAnalyzer() throws Exception {
        {
            String sql = "select * from (select * from customer where c_acctbal > 5000 ) c " +
                    "join (select * from supplier where s_acctbal = 1) s on abs(c_custkey) = abs(s_suppkey)";
            ExecPlan execPlan = getExecPlan(sql);
            OptExpression root = execPlan.getPhysicalPlan();
            NodeExecStats left = new NodeExecStats(0, 500000, 500000, 0, 0, 0);
            NodeExecStats right = new NodeExecStats(4, 20000000, 20000000, 0, 0, 0);
            Map<Integer, NodeExecStats> map = Maps.newHashMap();
            map.put(0, left);
            map.put(4, right);
            SkeletonBuilder skeletonBuilder = new SkeletonBuilder(map);
            Pair<SkeletonNode, Map<Integer, SkeletonNode>> pair = skeletonBuilder.buildSkeleton(root);
            OperatorTuningGuides tuningGuides = new OperatorTuningGuides(UUID.randomUUID(), 50);
            PlanTuningAnalyzer.getInstance().analyzePlan(execPlan.getPhysicalPlan(), pair.second, tuningGuides);
            Assertions.assertTrue(tuningGuides.getTuningGuides(0).get(0) instanceof RightChildEstimationErrorTuningGuide);
        }

        {
            String sql = "select * from (select * from customer) c " +
                    "join (select * from supplier) s on abs(c_custkey) = abs(s_suppkey)";
            ExecPlan execPlan = getExecPlan(sql);
            OptExpression root = execPlan.getPhysicalPlan();
            NodeExecStats left = new NodeExecStats(0, 500000, 500000, 0, 0, 0);
            NodeExecStats right = new NodeExecStats(4, 20, 20, 0, 0, 0);
            Map<Integer, NodeExecStats> map = Maps.newHashMap();
            map.put(0, left);
            map.put(4, right);
            SkeletonBuilder skeletonBuilder = new SkeletonBuilder(map);
            Pair<SkeletonNode, Map<Integer, SkeletonNode>> pair = skeletonBuilder.buildSkeleton(root);
            OperatorTuningGuides tuningGuides = new OperatorTuningGuides(UUID.randomUUID(), 50);
            PlanTuningAnalyzer.getInstance().analyzePlan(execPlan.getPhysicalPlan(), pair.second, tuningGuides);
            Assertions.assertTrue(tuningGuides.getTuningGuides(0).get(0) instanceof RightChildEstimationErrorTuningGuide);
        }

        {
            String sql = "select * from (select * from customer) c " +
                    "join (select * from supplier) s on abs(c_custkey) = abs(s_suppkey)";
            ExecPlan execPlan = getExecPlan(sql);
            OptExpression root = execPlan.getPhysicalPlan();
            NodeExecStats left = new NodeExecStats(0, 500, 500, 0, 0, 0);
            NodeExecStats right = new NodeExecStats(4, 20000000, 20000000, 0, 0, 0);
            Map<Integer, NodeExecStats> map = Maps.newHashMap();
            map.put(0, left);
            map.put(4, right);
            SkeletonBuilder skeletonBuilder = new SkeletonBuilder(map);
            Pair<SkeletonNode, Map<Integer, SkeletonNode>> pair = skeletonBuilder.buildSkeleton(root);
            OperatorTuningGuides tuningGuides = new OperatorTuningGuides(UUID.randomUUID(), 50);
            PlanTuningAnalyzer.getInstance().analyzePlan(execPlan.getPhysicalPlan(), pair.second, tuningGuides);
            Assertions.assertTrue(tuningGuides.getTuningGuides(0).get(0) instanceof LeftChildEstimationErrorTuningGuide);
            PlanTuningAdvisor.getInstance().putTuningGuides(sql, pair.first, tuningGuides);
            List<List<String>> showResult = PlanTuningAdvisor.getInstance().getShowResult();
            Assertions.assertEquals(8, showResult.get(0).size());
        }
    }

    @Test
    public void testTuneGuidesInfoFormat() throws Exception {
        String sql = "select * from (select * from customer where c_acctbal > 5000 ) c " +
                     "join (select * from supplier where s_acctbal = 1) s on abs(c_custkey) = abs(s_suppkey)";
        ExecPlan execPlan = getExecPlan(sql);
        OptExpression root = execPlan.getPhysicalPlan();
        NodeExecStats left = new NodeExecStats(0, 500000, 500000, 0, 0, 0);
        NodeExecStats right = new NodeExecStats(4, 20000000, 20000000, 0, 0, 0);
        Map<Integer, NodeExecStats> map = Maps.newHashMap();
        map.put(0, left);
        map.put(4, right);
        SkeletonBuilder skeletonBuilder = new SkeletonBuilder(map);
        Pair<SkeletonNode, Map<Integer, SkeletonNode>> pair = skeletonBuilder.buildSkeleton(root);
        OperatorTuningGuides tuningGuides = new OperatorTuningGuides(UUID.randomUUID(), 50);
        PlanTuningAnalyzer.getInstance().analyzePlan(execPlan.getPhysicalPlan(), pair.second, tuningGuides);

        String tuneGuidesInfo = tuningGuides.getTuneGuidesInfo(false);
        String fullTuneGuidesInfo = tuningGuides.getFullTuneGuidesInfo();

        Assertions.assertEquals("[PlanNode 5] (RightChildEstimationErrorTuningGuide)", tuneGuidesInfo);
        Assertions.assertEquals("[PlanNode 5] (RightChildEstimationErrorTuningGuide) " +
                                "(Reason: Right child statistics of JoinNode 5 had been underestimated.) " +
                                "(Advice: Adjust the distribution join execution type " +
                                "and join plan to improve the performance.)", fullTuneGuidesInfo);
    }

    @Test
    public void testSameScanNode() throws Exception {
        String sql = "select * from customer l join customer r on l.c_custkey = r.c_custkey";
        ExecPlan execPlan = getExecPlan(sql);
        OptExpression root = execPlan.getPhysicalPlan();
        NodeExecStats left = new NodeExecStats(0, 500, 500, 0, 0, 0);
        NodeExecStats right = new NodeExecStats(1, 20000000, 20000000, 0, 0, 0);
        Map<Integer, NodeExecStats> map = Maps.newHashMap();
        map.put(0, left);
        map.put(1, right);
        SkeletonBuilder skeletonBuilder = new SkeletonBuilder(map);
        Pair<SkeletonNode, Map<Integer, SkeletonNode>> pair = skeletonBuilder.buildSkeleton(root);
        SkeletonNode rootSkeletonNode = pair.first;
        List<ScanNode> scanNodeList = new ArrayList<>();
        rootSkeletonNode.collectAll(Predicates.instanceOf(ScanNode.class), scanNodeList);
        Assertions.assertNotEquals(scanNodeList.get(0), scanNodeList.get(1));
        Assertions.assertEquals(scanNodeList.get(0).getTableIdentifier(), scanNodeList.get(1).getTableIdentifier());
        Assertions.assertEquals(scanNodeList.get(0).getTableId(), scanNodeList.get(1).getTableId());
    }
}