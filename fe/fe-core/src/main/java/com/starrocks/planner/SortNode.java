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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/planner/SortNode.java

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.planner;

import com.google.common.base.Joiner;
import com.google.common.base.MoreObjects;
import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.starrocks.common.IdGenerator;
import com.starrocks.planner.expression.ExprToThrift;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprToSql;
import com.starrocks.sql.optimizer.operator.TopNType;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.thrift.TLateMaterializeMode;
import com.starrocks.thrift.TNormalPlanNode;
import com.starrocks.thrift.TNormalSortInfo;
import com.starrocks.thrift.TNormalSortNode;
import com.starrocks.thrift.TPlanNode;
import com.starrocks.thrift.TPlanNodeType;
import com.starrocks.thrift.TRuntimeFilterDescription;
import com.starrocks.thrift.TSortInfo;
import com.starrocks.thrift.TSortNode;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.stream.Collectors;

public class SortNode extends PlanNode implements RuntimeFilterBuildNode {

    private static final Logger LOG = LogManager.getLogger(SortNode.class);
    private final SortInfo info;
    private final boolean useTopN;
    private final boolean isDefaultLimit;

    private TopNType topNType = TopNType.ROW_NUMBER;

    private long offset;
    // if SortNode(TopNNode in BE) is followed by AnalyticNode with partition_exprs, this partition_exprs is
    // also added to TopNNode to hint that local shuffle operator is prepended to TopNNode in
    // order to eliminate merging operation in pipeline execution engine.
    private List<Expr> analyticPartitionExprs = Collections.emptyList();

    // When true, forces the SortNode to produce a single merged output stream instead of
    // partition-sorted streams. Required when the downstream AnalyticNode consumes a single,
    // globally-ordered input (currently the skewed-partition path).
    private boolean analyticNeedsMerge = false;

    // info_.sortTupleSlotExprs_ substituted with the outputSmap_ for materialized slots in init().
    public List<Expr> resolvedTupleExprs;

    private final List<RuntimeFilterDescription> buildRuntimeFilters = Lists.newArrayList();
    private boolean withRuntimeFilters = false;

    private List<Expr> preAggFnCalls;

    private List<SlotId> preAggOutputColumnId;

    private boolean perPipeline;

    public void setAnalyticPartitionExprs(List<Expr> exprs) {
        this.analyticPartitionExprs = exprs;
    }

    public void setAnalyticNeedsMerge(boolean needsMerge) {
        analyticNeedsMerge = needsMerge;
    }

    private DataPartition inputPartition;

    private boolean useParallelMerge = true;

    public SortNode(PlanNodeId id, PlanNode input, SortInfo info, boolean useTopN,
                    boolean isDefaultLimit, long offset) {
        super(id, useTopN ? "TOP-N" : (info.getPartitionExprs().isEmpty() ? "SORT" : "PARTITION-TOP-N"));
        this.info = info;
        this.useTopN = useTopN;
        this.isDefaultLimit = isDefaultLimit;
        this.tupleIds.addAll(Lists.newArrayList(info.getSortTupleDescriptor().getId()));
        this.nullableTupleIds.addAll(input.getNullableTupleIds());
        this.children.add(input);
        this.offset = offset;
        if (info.getPreAggTupleDesc_() != null && !info.getPreAggTupleDesc_().getSlots().isEmpty()) {
            this.tupleIds.addAll(Lists.newArrayList(info.getPreAggTupleDesc_().getId()));
        }
        Preconditions.checkArgument(info.getOrderingExprs().size() == info.getIsAscOrder().size());
    }

    public TopNType getTopNType() {
        return topNType;
    }

    public void setTopNType(TopNType topNType) {
        this.topNType = topNType;
    }

    public boolean isUseTopN() {
        return useTopN;
    }

    public long getOffset() {
        return offset;
    }

    public void setOffset(long offset) {
        this.offset = offset;
    }

    public SortInfo getSortInfo() {
        return info;
    }

    public void setPreAggFnCalls(List<Expr> preAggFnCalls) {
        this.preAggFnCalls = preAggFnCalls;
    }

    public boolean isPerPipeline() {
        return perPipeline;
    }

    public void setPerPipeline(boolean perPipeline) {
        this.perPipeline = perPipeline;
    }

<<<<<<< HEAD
=======
    // A per-pipeline top-n applies its limit in every driver and does not merge them, so an instance emits up to
    // dop * limit rows: its limit is no bound on its output.
    @Override
    public long getOutputLimit() {
        return perPipeline ? -1 : limit;
    }

    // Mirrors need_merge in be/src/exec/topn_node.cpp: one instance merges its drivers into a single ordered stream,
    // instead of leaving one stream per driver or per partition.
    public boolean isMergedWithinInstance() {
        return !perPipeline && info.getPartitionExprs().isEmpty()
                && (analyticPartitionExprs.isEmpty() || analyticNeedsMerge);
    }

>>>>>>> 770ff9bfd36... [BugFix][RB-2070] Do not take over the limit of a per-pipeline top-n as a bound on its output (#71613)
    @Override
    protected void computeStats() {
    }

    public void setUseParallelMerge(boolean useParallelMerge) {
        this.useParallelMerge = useParallelMerge;
    }

    public boolean isUseParallelMerge() {
        return useParallelMerge;
    }

    @Override
    public List<RuntimeFilterDescription> getBuildRuntimeFilters() {
        return buildRuntimeFilters;
    }

    @Override
    public void buildRuntimeFilters(IdGenerator<RuntimeFilterId> generator, DescriptorTable descTbl,
                                    ExecGroupSets execGroupSets) {
        SessionVariable sessionVariable = ConnectContext.get().getSessionVariable();
        // only support the runtime filter in TopN when limit > 0
        // When agg topn runtime filter is enabled, we don't need to build runtime filter for SortNode.
        if ((perPipeline && sessionVariable.getTopNPushDownAggMode() >= 1) || limit < 0 || !sessionVariable.getEnableTopNRuntimeFilter() ||
                getSortInfo().getOrderingExprs().isEmpty()) {
            return;
        }

        // RuntimeFilter only works for the first column
        Expr orderBy = getSortInfo().getOrderingExprs().get(0);

        RuntimeFilterDescription rf = new RuntimeFilterDescription(sessionVariable);
        rf.setFilterId(generator.getNextId().asInt());
        rf.setBuildPlanNodeId(getId().asInt());
        rf.setExprOrder(0);
        rf.setJoinMode(JoinNode.DistributionMode.BROADCAST);
        rf.setOnlyLocal(true);
        rf.setSortInfo(getSortInfo());
        rf.setBuildExpr(orderBy);
        rf.setRuntimeFilterType(RuntimeFilterDescription.RuntimeFilterType.TOPN_FILTER);
        rf.setTopN(offset < 0 ? limit : offset + limit);
        RuntimeFilterPushDownContext rfPushDownCtx = new RuntimeFilterPushDownContext(rf, descTbl, execGroupSets);
        for (PlanNode child : children) {
            if (child.pushDownRuntimeFilters(rfPushDownCtx, orderBy, Lists.newArrayList())) {
                this.buildRuntimeFilters.add(rf);
            }
        }
        withRuntimeFilters = !buildRuntimeFilters.isEmpty();
    }

    @Override
    public void clearBuildRuntimeFilters() {
        buildRuntimeFilters.clear();
    }

    public void setPreAggOutputColumnId(List<SlotId> preAggOutputColumnId) {
        this.preAggOutputColumnId = preAggOutputColumnId;
    }

    @Override
    protected String debugString() {
        List<String> strings = Lists.newArrayList();
        for (Boolean isAsc : info.getIsAscOrder()) {
            strings.add(isAsc ? "a" : "d");
        }
        return MoreObjects.toStringHelper(this).add("ordering_exprs",
                Expr.debugString(info.getOrderingExprs())).add("is_asc",
                "[" + Joiner.on(" ").join(strings) + "]").addValue(super.debugString()).toString();
    }

    @Override
    protected void toThrift(TPlanNode msg) {
        msg.node_type = TPlanNodeType.SORT_NODE;
        TSortInfo sortInfo = info.toTSortInfo();
        sortInfo.setSort_tuple_slot_exprs(ExprToThrift.treesToThrift(resolvedTupleExprs));

        msg.sort_node = new TSortNode(sortInfo, useTopN);
        msg.sort_node.setOffset(offset);
        SessionVariable sessionVariable = ConnectContext.get().getSessionVariable();
        SessionVariable defaultVariable = GlobalStateMgr.getCurrentState().getVariableMgr().getDefaultSessionVariable();
        if (sessionVariable.getFullSortMaxBufferedBytes() != defaultVariable.getFullSortMaxBufferedBytes()) {
            msg.sort_node.setMax_buffered_bytes(sessionVariable.getFullSortMaxBufferedBytes());
        }
        if (sessionVariable.getFullSortMaxBufferedRows() != defaultVariable.getFullSortMaxBufferedRows()) {
            msg.sort_node.setMax_buffered_rows(sessionVariable.getFullSortMaxBufferedRows());
        }

        msg.sort_node.setLate_materialization(sessionVariable.isFullSortLateMaterialization());
        msg.sort_node.setEnable_parallel_merge(isUseParallelMerge());
        TLateMaterializeMode mode = TLateMaterializeMode.valueOf(sessionVariable.getParallelMergeLateMaterializationMode().toUpperCase());
        msg.sort_node.setParallel_merge_late_materialize_mode(mode);

        if (info.getPartitionExprs() != null) {
            msg.sort_node.setPartition_exprs(ExprToThrift.treesToThrift(info.getPartitionExprs()));
            msg.sort_node.setPartition_limit(info.getPartitionLimit());
        }
        msg.sort_node.setTopn_type(topNType.toThrift());
        // TODO(lingbin): remove blew codes, because it is duplicate with TSortInfo
        msg.sort_node.setOrdering_exprs(ExprToThrift.treesToThrift(info.getOrderingExprs()));
        msg.sort_node.setIs_asc_order(info.getIsAscOrder());
        msg.sort_node.setNulls_first(info.getNullsFirst());
        msg.sort_node.setAnalytic_partition_exprs(ExprToThrift.treesToThrift(analyticPartitionExprs));
        msg.sort_node.setAnalytic_need_merge(analyticNeedsMerge);
        if (info.getSortTupleSlotExprs() != null) {
            msg.sort_node.setSort_tuple_slot_exprs(ExprToThrift.treesToThrift(info.getSortTupleSlotExprs()));
        }
        msg.sort_node.setHas_outer_join_child(hasNullableGenerateChild);
        // For profile printing `SortKeys`
        Iterator<Expr> expr = info.getOrderingExprs().iterator();
        Iterator<Boolean> direction = info.getIsAscOrder().iterator();
        StringBuilder sqlSortKeysBuilder = new StringBuilder();
        while (expr.hasNext()) {
            if (sqlSortKeysBuilder.length() > 0) {
                sqlSortKeysBuilder.append(", ");
            }
            sqlSortKeysBuilder.append(ExprToSql.toSql(expr.next()).replaceAll("<slot\\s[0-9]+>\\s+", "")).append(" ");
            sqlSortKeysBuilder.append(direction.next() ? "ASC" : "DESC");
        }
        if (sqlSortKeysBuilder.length() > 0) {
            msg.sort_node.setSql_sort_keys(sqlSortKeysBuilder.toString());
        }

        if (!buildRuntimeFilters.isEmpty()) {
            List<TRuntimeFilterDescription> tRuntimeFilterDescriptions =
                    RuntimeFilterDescription.toThriftRuntimeFilterDescriptions(buildRuntimeFilters);
            msg.sort_node.setBuild_runtime_filters(tRuntimeFilterDescriptions);
        }

        if (preAggFnCalls != null && !preAggFnCalls.isEmpty()) {
            msg.sort_node.setPre_agg_exprs(ExprToThrift.treesToThrift(preAggFnCalls));
            msg.sort_node.setPre_agg_insert_local_shuffle(
                    ConnectContext.get().getSessionVariable().isInsertLocalShuffleForWindowPreAgg());
        }
        if (preAggOutputColumnId != null && !preAggOutputColumnId.isEmpty()) {
            List<Integer> outputColumnsId = preAggOutputColumnId.stream().map(slotId -> slotId.asInt()).collect(
                    Collectors.toList());
            msg.sort_node.setPre_agg_output_slot_id(outputColumnsId);
        }

        msg.sort_node.setPer_pipeline(perPipeline);
    }

    @Override
    protected String getNodeExplainString(String detailPrefix, TExplainLevel detailLevel) {
        StringBuilder output = new StringBuilder();
        if (!TopNType.ROW_NUMBER.equals(topNType)) {
            output.append(detailPrefix).append("type: ").append(topNType.toString()).append("\n");
        }
        Iterator<Expr> partitionExpr = info.getPartitionExprs().iterator();
        boolean start = true;
        while (partitionExpr.hasNext()) {
            if (start) {
                start = false;
                output.append(detailPrefix).append("partition by: ");
            } else {
                output.append(", ");
            }
            if (detailLevel.equals(TExplainLevel.NORMAL)) {
                output.append(explainExpr(partitionExpr.next())).append(" ");
            } else {
                output.append(explainExpr(TExplainLevel.VERBOSE, List.of(partitionExpr.next()))).append(" ");
            }
        }
        if (!start) {
            output.append("\n");
            output.append(detailPrefix).append("partition limit: ").append(info.getPartitionLimit()).append("\n");
        }
        output.append(detailPrefix).append("order by: ");
        Iterator<Expr> orderExpr = info.getOrderingExprs().iterator();
        Iterator<Boolean> isAsc = info.getIsAscOrder().iterator();
        start = true;
        while (orderExpr.hasNext()) {
            if (start) {
                start = false;
            } else {
                output.append(", ");
            }
            if (detailLevel.equals(TExplainLevel.NORMAL)) {
                output.append(explainExpr(orderExpr.next())).append(" ");
            } else {
                output.append(explainExpr(TExplainLevel.VERBOSE, List.of(orderExpr.next()))).append(" ");
            }
            output.append(isAsc.next() ? "ASC" : "DESC");
        }
        output.append("\n");

        if (preAggFnCalls != null && !preAggFnCalls.isEmpty()) {
            output.append(detailPrefix).append("pre agg functions: ");
            List<String> strings = Lists.newArrayList();

            for (Expr fnCall : preAggFnCalls) {
                strings.add("[");
                if (detailLevel.equals(TExplainLevel.NORMAL)) {
                    strings.add(ExprToSql.toSql(fnCall));
                } else {
                    strings.add(ExprToSql.explain(fnCall));
                }
                strings.add("]");
            }
            output.append(Joiner.on(", ").join(strings));
            output.append("\n");
        }

        if (!analyticPartitionExprs.isEmpty()) {
            output.append(detailPrefix).append("analytic partition by: ");
            start = true;
            for (Expr expr : analyticPartitionExprs) {
                if (start) {
                    start = false;
                } else {
                    output.append(", ");
                }
                if (detailLevel.equals(TExplainLevel.NORMAL)) {
                    output.append(ExprToSql.toSql(expr));
                } else {
                    output.append(ExprToSql.explain(expr));
                }
            }
            output.append("\n");
        }

        if (detailLevel == TExplainLevel.VERBOSE) {
            if (!buildRuntimeFilters.isEmpty()) {
                output.append(detailPrefix).append("build runtime filters:\n");
                for (RuntimeFilterDescription rf : buildRuntimeFilters) {
                    output.append(detailPrefix).append("- ").append(rf.toExplainString(-1)).append("\n");
                }
            }
        }
        output.append(detailPrefix).append("offset: ").append(offset).append("\n");
        return output.toString();
    }

    @Override
    public boolean canUseRuntimeAdaptiveDop() {
        return !withRuntimeFilters && getChildren().stream().allMatch(PlanNode::canUseRuntimeAdaptiveDop);
    }

    @Override
    public boolean canPushDownRuntimeFilter() {
        return !useTopN;
    }

    @Override
    public boolean pushDownRuntimeFilters(RuntimeFilterPushDownContext context, Expr probeExpr,
                                          List<Expr> partitionByExprs) {
        // A full (non-TopN) blocking sort is a deterministic pipeline breaker: a TopN runtime filter
        // pushed through it cannot reach a scan below in time, so mark the path so the scan skips
        // back-pressure. (TopN sorts return false in canPushDownRuntimeFilter and never push below.)
        context.enterNonAggPipelineBreaker();
        try {
            return super.pushDownRuntimeFilters(context, probeExpr, partitionByExprs);
        } finally {
            context.exitNonAggPipelineBreaker();
        }
    }

    @Override
    public boolean extractConjunctsToNormalize(FragmentNormalizer normalizer) {
        if (!useTopN) {
            return super.extractConjunctsToNormalize(normalizer);
        }
        return false;
    }

    @Override
    protected void toNormalForm(TNormalPlanNode planNode, FragmentNormalizer normalizer) {
        TNormalSortNode sortNode = new TNormalSortNode();
        TNormalSortInfo sortInfo = new TNormalSortInfo();
        sortInfo.setOrdering_exprs(normalizer.normalizeOrderedExprs(info.getOrderingExprs()));
        sortInfo.setIs_asc_order(info.getIsAscOrder());
        sortInfo.setNulls_first(info.getNullsFirst());
        if (info.getSortTupleSlotExprs() != null) {
            sortInfo.setSort_tuple_slot_exprs(normalizer.normalizeOrderedExprs(info.getSortTupleSlotExprs()));
        }
        sortNode.setSort_info(sortInfo);
        sortNode.setUse_top_n(useTopN);
        sortNode.setOffset(offset);
        if (info.getPartitionExprs() != null) {
            sortNode.setPartition_exprs(normalizer.normalizeOrderedExprs(info.getPartitionExprs()));
            sortNode.setPartition_limit(info.getPartitionLimit());
        }
        sortNode.setTopn_type(topNType.toThrift());
        if (analyticPartitionExprs != null) {
            sortNode.setAnalytic_partition_exprs(normalizer.normalizeOrderedExprs(analyticPartitionExprs));
        }
        sortNode.setHas_outer_join_child(hasNullableGenerateChild);
        planNode.setSort_node(sortNode);
        planNode.setNode_type(TPlanNodeType.SORT_NODE);
        normalizeConjuncts(normalizer, planNode, conjuncts);
    }

    @Override
    public boolean canEvaluateRuntimeFilter() {
        // Decomposes into a partition-sort sink plus a (parallel) merge-sort source, which never calls
        // Operator::eval_runtime_bloom_filters(): a filter parked here is silently never applied.
        return false;
    }
}
