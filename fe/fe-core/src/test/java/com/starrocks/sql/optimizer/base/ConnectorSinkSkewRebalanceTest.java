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

package com.starrocks.sql.optimizer.base;

import com.starrocks.catalog.HiveTable;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.planner.AggregationNode;
import com.starrocks.planner.DataPartition;
import com.starrocks.planner.DataStreamSink;
import com.starrocks.planner.DescriptorTable;
import com.starrocks.planner.EmptySetNode;
import com.starrocks.planner.ExchangeNode;
import com.starrocks.planner.MultiCastDataSink;
import com.starrocks.planner.PlanFragment;
import com.starrocks.planner.PlanFragmentId;
import com.starrocks.planner.PlanNode;
import com.starrocks.planner.PlanNodeId;
import com.starrocks.planner.ProjectNode;
import com.starrocks.planner.SlotDescriptor;
import com.starrocks.planner.SlotId;
import com.starrocks.planner.SortInfo;
import com.starrocks.planner.SortNode;
import com.starrocks.planner.TupleDescriptor;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.thrift.TPartitionType;
import com.starrocks.thrift.TQueryOptions;
import com.starrocks.type.IntegerType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.mockito.Mockito.mock;

public class ConnectorSinkSkewRebalanceTest {

    private static ExecPlan buildTwoFragmentPlan(SessionVariable sv,
                                                 PlanNode sinkRootOverride,
                                                 boolean multiCastChild,
                                                 DataPartition childOutputPartition) {
        ExecPlan plan = new ExecPlan();
        plan.getConnectContext().setSessionVariable(sv);

        DescriptorTable descTbl = plan.getDescTbl();
        TupleDescriptor tuple = descTbl.createTupleDescriptor("t");
        SlotDescriptor slot = descTbl.addSlotDescriptor(tuple, new SlotId(1));
        slot.setType(IntegerType.INT);
        slot.setIsMaterialized(true);
        slot.setIsOutputColumn(true);
        tuple.computeMemLayout();

        List<Expr> keys = List.of(new SlotRef(slot));
        DataPartition hashPartition = childOutputPartition != null
                ? childOutputPartition : DataPartition.hashPartitioned(keys);

        EmptySetNode scan = new EmptySetNode(new PlanNodeId(0), new ArrayList<>(List.of(tuple.getId())));
        PlanFragment childFragment = new PlanFragment(new PlanFragmentId(1), scan, DataPartition.RANDOM);
        ExchangeNode exchange = new ExchangeNode(new PlanNodeId(1), scan, hashPartition);

        PlanNode root = sinkRootOverride != null ? sinkRootOverride : exchange;
        if (sinkRootOverride != null && sinkRootOverride.getChildren().isEmpty()) {
            sinkRootOverride.addChild(exchange);
        }
        PlanFragment sinkFragment = new PlanFragment(new PlanFragmentId(0), root, hashPartition);
        exchange.setFragment(sinkFragment);
        childFragment.setOutputPartition(hashPartition);
        childFragment.setDestination(exchange);
        if (multiCastChild) {
            childFragment.setSink(new MultiCastDataSink());
        } else {
            DataStreamSink streamSink = new DataStreamSink(exchange.getId());
            streamSink.setPartition(hashPartition);
            childFragment.setSink(streamSink);
        }

        plan.getFragments().add(sinkFragment);
        plan.getFragments().add(childFragment);
        return plan;
    }

    @Test
    public void testSessionVariableDefaultsAndToThrift() {
        SessionVariable sv = new SessionVariable();
        Assertions.assertFalse(sv.isEnableConnectorSinkSkewRebalance());
        Assertions.assertTrue(sv.isEnableConnectorSinkSkewRebalanceBackpressure());

        TQueryOptions defaultOpts = sv.toThrift();
        Assertions.assertTrue(defaultOpts.isSetEnable_connector_sink_skew_rebalance_backpressure());
        Assertions.assertTrue(defaultOpts.isEnable_connector_sink_skew_rebalance_backpressure());

        sv.setEnableConnectorSinkSkewRebalanceBackpressure(false);
        TQueryOptions disabledOpts = sv.toThrift();
        Assertions.assertFalse(disabledOpts.isEnable_connector_sink_skew_rebalance_backpressure());
    }

    @Test
    public void testDedicatedSinkExchangeRewrittenWhenEnabled() {
        SessionVariable sv = new SessionVariable();
        sv.setEnableConnectorSinkSkewRebalance(true);

        ExecPlan hivePlan = buildTwoFragmentPlan(sv, null, false, null);
        new HiveSinkShuffleSpec(mock(HiveTable.class)).applyToExecPlan(hivePlan, null);

        PlanFragment sinkFragment = hivePlan.getTopFragment();
        PlanFragment childFragment = sinkFragment.getChild(0);
        DataStreamSink streamSink = (DataStreamSink) childFragment.getSink();
        Assertions.assertEquals(TPartitionType.ADAPTIVE_HASH_PARTITIONED, sinkFragment.getDataPartition().getType());
        Assertions.assertEquals(TPartitionType.ADAPTIVE_HASH_PARTITIONED, childFragment.getOutputPartition().getType());
        Assertions.assertEquals(TPartitionType.ADAPTIVE_HASH_PARTITIONED, streamSink.getOutputPartition().getType());
        Assertions.assertTrue(streamSink.getExplainString("", TExplainLevel.NORMAL)
                .contains("ADAPTIVE_HASH_PARTITIONED:"));

        // Disabled by default: keeps HASH_PARTITIONED.
        SessionVariable disabled = new SessionVariable();
        ExecPlan defaultPlan = buildTwoFragmentPlan(disabled, null, false, null);
        new IcebergSinkShuffleSpec(mock(IcebergTable.class)).applyToExecPlan(defaultPlan, null);
        Assertions.assertEquals(TPartitionType.HASH_PARTITIONED,
                defaultPlan.getTopFragment().getDataPartition().getType());

        // Non-pipeline engine: keeps HASH_PARTITIONED because legacy DataStreamSender does not support adaptive hash.
        SessionVariable nonPipeline = new SessionVariable();
        nonPipeline.setEnableConnectorSinkSkewRebalance(true);
        nonPipeline.setEnablePipelineEngine(false);
        ExecPlan nonPipelinePlan = buildTwoFragmentPlan(nonPipeline, null, false, null);
        new IcebergSinkShuffleSpec(mock(IcebergTable.class)).applyToExecPlan(nonPipelinePlan, null);
        Assertions.assertEquals(TPartitionType.HASH_PARTITIONED,
                nonPipelinePlan.getTopFragment().getDataPartition().getType());
    }

    @Test
    public void testProjectAndLocalSortWrappersAllowedAboveExchange() {
        SessionVariable sv = new SessionVariable();
        sv.setEnableConnectorSinkSkewRebalance(true);

        ExecPlan base = buildTwoFragmentPlan(sv, null, false, null);
        PlanFragment sinkFrag = base.getTopFragment();
        ExchangeNode exchange = (ExchangeNode) sinkFrag.getPlanRoot();
        TupleDescriptor tuple = base.getDescTbl().getTupleDesc(exchange.getTupleIds().get(0));

        // ProjectNode wrapper (e.g., Iceberg transform projection) -> allowed.
        ProjectNode project = new ProjectNode(new PlanNodeId(2), tuple, exchange, Map.of(), Map.of());
        sinkFrag.setPlanRoot(project);
        Assertions.assertTrue(ConnectorSinkShuffleSpec.applyAdaptiveHashPartitioning(base));
        Assertions.assertEquals(TPartitionType.ADAPTIVE_HASH_PARTITIONED, sinkFrag.getDataPartition().getType());

        // Non-limit local SortNode wrapper (e.g., Iceberg host sort) -> allowed.
        ExecPlan sortPlan = buildTwoFragmentPlan(sv, null, false, null);
        ExchangeNode sortExch = (ExchangeNode) sortPlan.getTopFragment().getPlanRoot();
        TupleDescriptor sortTuple = sortPlan.getDescTbl().getTupleDesc(sortExch.getTupleIds().get(0));
        SortInfo sortInfo = new SortInfo(Collections.emptyList(), 0, Collections.emptyList(),
                Collections.emptyList(), Collections.emptyList());
        sortInfo.setMaterializedTupleInfo(sortTuple, List.of(new SlotRef(sortTuple.getSlots().get(0))));
        SortNode localSort = new SortNode(new PlanNodeId(3), sortExch, sortInfo, false, false, 0);
        sortPlan.getTopFragment().setPlanRoot(localSort);
        Assertions.assertTrue(ConnectorSinkShuffleSpec.applyAdaptiveHashPartitioning(sortPlan));

        // TopN SortNode wrapper -> NOT allowed.
        ExecPlan topNPlan = buildTwoFragmentPlan(sv, null, false, null);
        ExchangeNode topNExch = (ExchangeNode) topNPlan.getTopFragment().getPlanRoot();
        TupleDescriptor topNTuple = topNPlan.getDescTbl().getTupleDesc(topNExch.getTupleIds().get(0));
        SortInfo topNSortInfo = new SortInfo(Collections.emptyList(), 0, Collections.emptyList(),
                Collections.emptyList(), Collections.emptyList());
        topNSortInfo.setMaterializedTupleInfo(topNTuple, List.of(new SlotRef(topNTuple.getSlots().get(0))));
        SortNode topNSort = new SortNode(new PlanNodeId(4), topNExch, topNSortInfo, true, false, 0);
        topNPlan.getTopFragment().setPlanRoot(topNSort);
        Assertions.assertFalse(ConnectorSinkShuffleSpec.applyAdaptiveHashPartitioning(topNPlan));
        Assertions.assertEquals(TPartitionType.HASH_PARTITIONED,
                topNPlan.getTopFragment().getDataPartition().getType());
    }

    @Test
    public void testStatefulOperatorAndMultiCastExchangeNotRewritten() {
        SessionVariable sv = new SessionVariable();
        sv.setEnableConnectorSinkSkewRebalance(true);

        // Stateful AggregationNode above ExchangeNode -> MUST stay HASH_PARTITIONED.
        AggregationNode agg = mock(AggregationNode.class);
        ExecPlan aggPlan = buildTwoFragmentPlan(sv, agg, false, null);
        Assertions.assertFalse(ConnectorSinkShuffleSpec.applyAdaptiveHashPartitioning(aggPlan));
        Assertions.assertEquals(TPartitionType.HASH_PARTITIONED,
                aggPlan.getTopFragment().getDataPartition().getType());

        // MultiCastDataSink on child fragment -> MUST stay HASH_PARTITIONED.
        ExecPlan multiCastPlan = buildTwoFragmentPlan(sv, null, true, null);
        Assertions.assertFalse(ConnectorSinkShuffleSpec.applyAdaptiveHashPartitioning(multiCastPlan));
        Assertions.assertEquals(TPartitionType.HASH_PARTITIONED,
                multiCastPlan.getTopFragment().getDataPartition().getType());
    }
}
