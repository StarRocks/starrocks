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

package com.starrocks.planner;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.starrocks.common.Pair;
import com.starrocks.planner.expression.ExprToThrift;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprToSql;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.thrift.TNormalPlanNode;
import com.starrocks.thrift.TNormalProjectNode;
import com.starrocks.thrift.TPlanNode;
import com.starrocks.thrift.TPlanNodeType;
import com.starrocks.thrift.TProjectNode;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;

public class ProjectNode extends PlanNode {
    // ProjectOperator only computes the projection; it never evaluates runtime filters.
    @Override
    public boolean canEvaluateRuntimeFilter() {
        return false;
    }

    private final Map<SlotId, Expr> slotMap;
    private final Map<SlotId, Expr> commonSlotMap;

    public ProjectNode(PlanNodeId id, TupleDescriptor tupleDescriptor, PlanNode child,
                       Map<SlotId, Expr> slotMap,
                       Map<SlotId, Expr> commonSlotMap) {
        super(id, tupleDescriptor.getId().asList(), "Project");
        addChild(child);
        this.slotMap = slotMap;
        this.commonSlotMap = commonSlotMap;
    }

    public Map<SlotId, Expr> getSlotMap() {
        return slotMap;
    }

    public Map<SlotId, Expr> getCommonSlotMap() {
        return commonSlotMap;
    }

    @Override
    protected void toThrift(TPlanNode msg) {
        msg.node_type = TPlanNodeType.PROJECT_NODE;
        msg.project_node = new TProjectNode();
        slotMap.forEach((key, value) -> msg.project_node.putToSlot_map(key.asInt(), ExprToThrift.treeToThrift(value)));
        commonSlotMap.forEach((key, value) -> msg.project_node.putToCommon_slot_map(
                key.asInt(), ExprToThrift.treeToThrift(value)));
    }

    @Override
    protected String getNodeExplainString(String prefix, TExplainLevel detailLevel) {
        StringBuilder output = new StringBuilder();

        if (detailLevel == TExplainLevel.VERBOSE) {
            output.append(prefix);
            output.append("output columns:\n");
        }

        List<Pair<SlotId, Expr>> outputColumns = new ArrayList<>();
        for (Map.Entry<SlotId, Expr> kv : slotMap.entrySet()) {
            outputColumns.add(new Pair<>(kv.getKey(), kv.getValue()));
        }
        outputColumns.sort(Comparator.comparingInt(o -> o.first.asInt()));

        for (Pair<SlotId, Expr> kv : outputColumns) {
            output.append(prefix);
            if (detailLevel == TExplainLevel.VERBOSE) {
                output.append(kv.first).append(" <-> ")
                        .append(ExprToSql.explain(kv.second)).append("\n");
            } else {
                output.append("<slot ").
                        append(kv.first).
                        append("> : ").
                        append(explainExpr(kv.second)).
                        append("\n");
            }
        }
        if (!commonSlotMap.isEmpty()) {
            output.append(prefix);
            output.append("common expressions:\n");
            for (Map.Entry<SlotId, Expr> kv : commonSlotMap.entrySet()) {
                output.append(prefix);
                if (detailLevel == TExplainLevel.VERBOSE) {
                    output.append(kv.getKey()).append(" <-> ").append(ExprToSql.explain(kv.getValue())).append("\n");
                } else {
                    output.append("<slot ").
                            append(kv.getKey()).
                            append("> : ").
                            append(explainExpr(kv.getValue())).
                            append("\n");
                }
            }
        }

        return output.toString();
    }

    @Override
    public boolean canUseRuntimeAdaptiveDop() {
        return getChildren().stream().allMatch(PlanNode::canUseRuntimeAdaptiveDop);
    }

    public Optional<List<List<Expr>>> candidatesOfSlotExprs(List<Expr> exprs, Function<Expr, Boolean> couldBound) {
        if (!exprs.stream().allMatch(expr -> candidatesOfSlotExpr(expr, couldBound).isPresent())) {
            // NOTE: This is necessary, when expr is partition_by_epxr because
            // partition_by_exprs may exist in JoinNode below the ProjectNode.
            return Optional.of(ImmutableList.of(exprs));
        }
        List<List<Expr>> candidatesOfSlotExprs =
                exprs.stream().map(expr -> candidatesOfSlotExpr(expr, couldBound).get()).collect(Collectors.toList());
        return Optional.of(candidateOfPartitionByExprs(candidatesOfSlotExprs));
    }

    @Override
    public Optional<List<Expr>> candidatesOfSlotExpr(Expr expr, Function<Expr, Boolean> couldBound) {
        if (!couldBound.apply(expr)) {
            return Optional.empty();
        }
        if (expr instanceof SlotRef) {
            List<Expr> newExprs = Lists.newArrayList();
            for (Map.Entry<SlotId, Expr> kv : slotMap.entrySet()) {
                // Replace the probeExpr only when:
                // 1. when probeExpr is slot ref
                // 2. and probe expr slot id == kv.getKey()
                // then replace probeExpr with kv.getValue()
                // and push down kv.getValue()
                if (ExprUtils.isBound(expr, kv.getKey())) {
                    newExprs.add(kv.getValue());
                }
            }
            return newExprs.size() > 0 ? Optional.of(newExprs) : Optional.empty();
        }
        // The expr is no longer a bare SlotRef because an upper projection already rewrote it --
        // typically into the implicit widening CAST of a join key. It can still descend as long as
        // every slot it references is merely *relayed* by this projection: substituting a computed
        // slot instead would move that computation into the child's per-row runtime-filter
        // evaluation, so give up in that case and let this node probe with the filter itself.
        Expr relayed = expr.clone();
        if (!relaySlotRefsThroughProjection(relayed)) {
            return Optional.empty();
        }
        return Optional.of(Lists.newArrayList(relayed));
    }

    // Rewrite every SlotRef inside `node` to what this projection relays it from. Returns false as
    // soon as a slot is produced by an expression rather than relayed, leaving `node` unusable.
    private boolean relaySlotRefsThroughProjection(Expr node) {
        for (int i = 0; i < node.getChildren().size(); i++) {
            Expr child = node.getChild(i);
            if (child instanceof SlotRef) {
                Expr relayedFrom = slotMap.get(((SlotRef) child).getSlotId());
                if (!(relayedFrom instanceof SlotRef)) {
                    return false;
                }
                node.setChild(i, relayedFrom.clone());
            } else if (!relaySlotRefsThroughProjection(child)) {
                return false;
            }
        }
        return true;
    }

    private boolean requiresProjection(Expr expr) {
        return expr.contains(node -> {
            if (!(node instanceof SlotRef slot)) {
                return false;
            }
            Expr definition = slotMap.get(slot.getSlotId());
            return definition != null && definition.contains(child ->
                    (child instanceof FunctionCallExpr call && call.isNondeterministicBuiltinFnName()) ||
                    (child instanceof SlotRef ref && commonSlotMap.containsKey(ref.getSlotId())));
        });
    }

    @Override
    public boolean pushDownRuntimeFilters(RuntimeFilterPushDownContext context,
                                          Expr probeExpr,
                                          List<Expr> partitionByExprs) {
        RuntimeFilterDescription description = context.getDescription();
        DescriptorTable descTbl = context.getDescTbl();
        if (!canPushDownRuntimeFilter()) {
            return false;
        }

        if (!couldBound(probeExpr, description, descTbl)) {
            return false;
        }

        // Re-evaluating a non-deterministic expression can change the probe value or select the
        // wrong filter partition. Common slots are available only within this projection.
        if (requiresProjection(probeExpr) || partitionByExprs.stream().anyMatch(this::requiresProjection)) {
            return false;
        }

        Optional<List<Expr>> optProbeExprCandidates = candidatesOfSlotExpr(probeExpr, couldBound(description, descTbl));
        optProbeExprCandidates.ifPresent(exprs -> exprs.removeIf(ExprUtils::containsDictMappingExpr));

        return pushdownRuntimeFilterForChildOrAccept(context, probeExpr,
                optProbeExprCandidates,
                partitionByExprs, candidatesOfSlotExprs(partitionByExprs, couldBoundForPartitionExpr(descTbl)), 0, true);
    }

    // This functions is used by query cache to compute digest of fragments. for examples:
    // Q1: select count(v1) from t0;
    // Q2: select count(v1) from t0 where dt between '2022-01-01' and '2022-01-01';
    // in Q1 PlanFragment is: OlapScanNode(v1)->Aggregation(count(v1))
    // in Q2 PlanFragment is: OlapScanNode(v1, dt)->ProjectNode(v1)->Aggregation(count(v1))
    // Explicitly, Q2 can reuse Q1's result, but presence of ProjectNode in Q2 gives a different
    // digest from Q1, the ProjectNode is trivial, it just extract v1 from outputs of the
    // OlapScanNode, so we can ignore the trivial project when we compute digest of the fragment.
    public boolean isTrivial() {
        return slotMap.entrySet().stream().allMatch(
                e -> e.getValue() instanceof SlotRef && ((SlotRef) e.getValue()).getSlotId().equals(e.getKey())) &&
                commonSlotMap.isEmpty() &&
                (!(getChild(0) instanceof ScanNode) || ((ScanNode) getChild(0)).getHeavyExprs().isEmpty());
    }

    @Override
    protected void toNormalForm(TNormalPlanNode planNode, FragmentNormalizer normalizer) {
        TNormalProjectNode projectNode = new TNormalProjectNode();
        projectNode.setCse_slot_ids(Lists.newArrayList());
        projectNode.setCse_exprs(Lists.newArrayList());
        if ((getChild(0) instanceof ScanNode)) {
            ScanNode scanNode = (ScanNode) getChild(0);
            normalizer.addSlotsUseAggColumns(scanNode.getHeavyExprs());
            Pair<List<Integer>, List<ByteBuffer>> slotIdsAndHeavyExprs =
                    normalizer.normalizeSlotIdsAndExprs(scanNode.getHeavyExprs());
            projectNode.getCse_slot_ids().addAll(slotIdsAndHeavyExprs.first);
            projectNode.getCse_exprs().addAll(slotIdsAndHeavyExprs.second);
        }
        normalizer.addSlotsUseAggColumns(commonSlotMap);
        normalizer.addSlotsUseAggColumns(slotMap);
        Pair<List<Integer>, List<ByteBuffer>> cseSlotIdsAndExprs = normalizer.normalizeSlotIdsAndExprs(commonSlotMap);
        projectNode.getCse_slot_ids().addAll(cseSlotIdsAndExprs.first);
        projectNode.getCse_exprs().addAll(cseSlotIdsAndExprs.second);

        Pair<List<Integer>, List<ByteBuffer>> slotIdAndExprs = normalizer.normalizeSlotIdsAndExprs(slotMap);
        projectNode.setSlot_ids(slotIdAndExprs.first);
        projectNode.setExprs(slotIdAndExprs.second);
        planNode.setNode_type(TPlanNodeType.PROJECT_NODE);
        planNode.setProject_node(projectNode);
        normalizeConjuncts(normalizer, planNode, conjuncts);
    }

    @Override
    public List<SlotId> getOutputSlotIds(DescriptorTable descriptorTable) {
        return slotMap.keySet().stream().sorted(Comparator.comparing(SlotId::asInt)).collect(Collectors.toList());
    }

    @Override
    public void collectEquivRelation(FragmentNormalizer normalizer) {
        slotMap.forEach((k, v) -> {
            if (v instanceof SlotRef) {
                normalizer.getEquivRelation().union(k, ((SlotRef) v).getSlotId());
            }
        });
    }
}
