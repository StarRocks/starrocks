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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/planner/HashJoinNode.java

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

import com.google.common.base.MoreObjects;
import com.google.common.base.Preconditions;
import com.google.common.base.Predicates;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.starrocks.common.FeConstants;
import com.starrocks.common.IdGenerator;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.ast.JoinOperator;
import com.starrocks.sql.ast.expression.BinaryPredicate;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.optimizer.operator.UKFKConstraints;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.thrift.TJoinDistributionMode;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Hash join between left child and right child.
 * The right child must be a leaf node, ie, can only materialize
 * a single input tuple.
 */
public abstract class JoinNode extends PlanNode implements RuntimeFilterBuildNode {

    private static final Logger LOG = LogManager.getLogger(JoinNode.class);

    protected final JoinOperator joinOp;
    // predicates of the form 'a=b' or 'a<=>b'
    protected List<BinaryPredicate> eqJoinConjuncts = Lists.newArrayList();
    // join conjuncts from the JOIN clause that aren't equi-join predicates
    protected List<Expr> otherJoinConjuncts;
    // ASOF JOIN temporal inequality condition for finding closest match (only one per ASOF JOIN)
    protected BinaryPredicate asofJoinConjunct;
    protected boolean isPushDown;
    protected DistributionMode distrMode;
    protected String colocateReason = ""; // if can not do colocate join, set reason here
    // the flag for local bucket shuffle join
    protected boolean isLocalHashBucket = false;
    protected UKFKConstraints.JoinProperty ukfkProperty;

    protected final List<RuntimeFilterDescription> buildRuntimeFilters = Lists.newArrayList();
    protected final List<Integer> filter_null_value_columns = Lists.newArrayList();
    protected List<Expr> partitionExprs;

    // contains both the cols required by parent node and cols required by
    // other join conjuncts and predicates
    protected List<Integer> outputSlots;
    protected boolean enableLateMaterialization = false;

    // The partitionByExprs which need to check the probe side for partition join.
    protected List<Expr> probePartitionByExprs;
    protected boolean canLocalShuffle = false;
    protected Map<SlotId, Expr> commonSlotMap;

    // Only meaningful for skew join: 0=left child, 1=right child, -1=unknown/not skew join.
    // TODO: Support runtime filters for right-skew joins safely, instead of disabling them.
    protected int skewSideChildIndex = -1;

    public List<RuntimeFilterDescription> getBuildRuntimeFilters() {
        return buildRuntimeFilters;
    }

    public void clearBuildRuntimeFilters() {
        buildRuntimeFilters.removeIf(RuntimeFilterDescription::isHasRemoteTargets);
    }

    public JoinNode(String planNodename, PlanNodeId id, PlanNode outer, PlanNode inner, JoinOperator joinOp,
                    List<Expr> eqJoinConjuncts, List<Expr> otherJoinConjuncts) {
        super(id, planNodename);
        Preconditions.checkArgument(otherJoinConjuncts != null);
        tupleIds.addAll(outer.getTupleIds());
        tupleIds.addAll(inner.getTupleIds());

        this.joinOp = joinOp;
        for (Expr eqJoinPredicate : eqJoinConjuncts) {
            Preconditions.checkArgument(eqJoinPredicate instanceof BinaryPredicate);
            this.eqJoinConjuncts.add((BinaryPredicate) eqJoinPredicate);
        }
        this.distrMode = DistributionMode.NONE;
        this.otherJoinConjuncts = otherJoinConjuncts;
        children.add(outer);
        children.add(inner);
        this.isPushDown = false;

        // Inherits all the nullable tuple from the children
        // Mark tuples that form the "nullable" side of the outer join as nullable.
        nullableTupleIds.addAll(inner.getNullableTupleIds());
        nullableTupleIds.addAll(outer.getNullableTupleIds());
        if (joinOp.equals(JoinOperator.FULL_OUTER_JOIN)) {
            nullableTupleIds.addAll(outer.getTupleIds());
            nullableTupleIds.addAll(inner.getTupleIds());
        } else if (joinOp.equals(JoinOperator.LEFT_OUTER_JOIN)) {
            nullableTupleIds.addAll(inner.getTupleIds());
        } else if (joinOp.equals(JoinOperator.RIGHT_OUTER_JOIN)) {
            nullableTupleIds.addAll(outer.getTupleIds());
        }
    }

    public void setEnableLateMaterialization(boolean enableLateMaterialization) {
        this.enableLateMaterialization = enableLateMaterialization;
    }

    public void setProbePartitionByExprs(List<Expr> probePartitionByExprs) {
        this.probePartitionByExprs = probePartitionByExprs;
    }

    public List<Expr> getProbePartitionByExprs() {
        return this.probePartitionByExprs;
    }

    @Override
    public void buildRuntimeFilters(IdGenerator<RuntimeFilterId> runtimeFilterIdIdGenerator, DescriptorTable descTbl,
                                    ExecGroupSets execGroupSets) {
        SessionVariable sessionVariable = ConnectContext.get().getSessionVariable();
        JoinOperator joinOp = getJoinOp();
        PlanNode inner = getChild(1);
        if (!joinOp.isAnyInnerJoin() && !joinOp.isLeftSemiJoin() && !joinOp.isRightJoin() && !joinOp.isCrossJoin()) {
            return;
        }

        // TODO: Enable RF for right-skew joins once we can guarantee GRF contains skew values or
        //       RF pushdown won't cross the split boundary into the skew branch.
        if (this instanceof HashJoinNode hashJoinNode) {
            if (hashJoinNode.isSkewJoin() && getSkewSideChildIndex() == 1) {
                return;
            }
        }

        // The filters pushed sideways are built by other joins, so the size limits on this join's own filters below
        // do not apply to them.
        pushDownRuntimeFiltersSideways(descTbl, execGroupSets);

        // A partitioned join always plans its global runtime filters: the BE enforces
        // global_runtime_filter_build_max_size on the actual build rows, and keeps only min/max beyond it. When the
        // estimate is unknown or above the limit, tell the BE to give the bloom filter up before building it.
        boolean buildSizeUncertain = false;
        if (distrMode.equals(DistributionMode.PARTITIONED) || distrMode.equals(DistributionMode.SHUFFLE_HASH_BUCKET)) {
            long card = inner.getCardinality();
            long buildMaxSize = sessionVariable.getGlobalRuntimeFilterBuildMaxSize();
            buildSizeUncertain = buildMaxSize > 0 && (card <= 0 || card > buildMaxSize);
        }

        // if this is skew join's broadcast join and corresponding shuffle join decide not to generate grf
        // this join node should not generate grf either
        if (this instanceof HashJoinNode) {
            HashJoinNode hashJoinNode = (HashJoinNode) this;
            if (hashJoinNode.isSkewBroadJoin()) {
                if (hashJoinNode.getSkewJoinFriend() != null) {
                    HashJoinNode skewShuffleJoin = hashJoinNode.getSkewJoinFriend();
                    if (skewShuffleJoin.getBuildRuntimeFilters() == null ||
                            skewShuffleJoin.getBuildRuntimeFilters().isEmpty()) {
                        return;
                    }
                }
            }
        }

        for (int i = 0; i < eqJoinConjuncts.size(); ++i) {
            BinaryPredicate joinConjunct = eqJoinConjuncts.get(i);
            Preconditions.checkArgument(BinaryPredicate.IS_EQ_NULL_PREDICATE.apply(joinConjunct) ||
                    BinaryPredicate.IS_EQ_PREDICATE.apply(joinConjunct));

            RuntimeFilterDescription rf = new RuntimeFilterDescription(sessionVariable);
            rf.setBuildPlanNodeId(this.id.asInt());
            rf.setBuildPlanNode(this);
            rf.setExprOrder(i);
            rf.setJoinMode(distrMode);
            rf.setEqualCount(eqJoinConjuncts.size());
            rf.setBuildCardinality(inner.getCardinality());
            rf.setBuildSizeUncertain(buildSizeUncertain);
            rf.setEqualForNull(BinaryPredicate.IS_EQ_NULL_PREDICATE.apply(joinConjunct));

            Expr left = joinConjunct.getChild(0);
            Expr right = joinConjunct.getChild(1);
            if (!joinOp.isCrossJoin()) {
                rf.setFilterId(runtimeFilterIdIdGenerator.getNextId().asInt());
                ArrayList<TupleId> buildTupleIds = inner.getTupleIds();
                // swap left and right if necessary, and always push down right.
                if (!ExprUtils.isBoundByTupleIds(left, buildTupleIds)) {
                    Expr temp = left;
                    left = right;
                    right = temp;
                }

                // push down rf to left child node, and build it only when it
                // can be accepted by left child node.
                rf.setBuildExpr(left);
                RuntimeFilterPushDownContext rfPushDownCxt =
                        new RuntimeFilterPushDownContext(rf, descTbl, execGroupSets);
                if (getChild(0).pushDownRuntimeFilters(rfPushDownCxt, right, probePartitionByExprs)) {
                    buildRuntimeFilters.add(rf);
                    // record i->rf in eqJoinConjunctsIndexToRf for skew shuffle join
                    if (this instanceof HashJoinNode) {
                        HashJoinNode hashJoinNode = (HashJoinNode) this;
                        if (hashJoinNode.isSkewShuffleJoin()) {
                            hashJoinNode.getEqJoinConjunctsIndexToRfId().put(i, rf.getFilterId());
                        }
                    }
                }
            } else {
                // For cross-join, the filter could only be pushed down to left side when
                // left expr is slot ref.
                if (!(left instanceof SlotRef)) {
                    continue;
                }
                if (!ExprUtils.isBoundByTupleIds(right, getChild(1).getTupleIds())) {
                    continue;
                }

                rf.setFilterId(runtimeFilterIdIdGenerator.getNextId().asInt());
                rf.setBuildExpr(right);
                rf.setOnlyLocal(true);
                RuntimeFilterPushDownContext rfPushDownCxt =
                        new RuntimeFilterPushDownContext(rf, descTbl, execGroupSets);
                if (getChild(0).pushDownRuntimeFilters(rfPushDownCxt, left, probePartitionByExprs)) {
                    this.getBuildRuntimeFilters().add(rf);
                }
            }
        }
    }

    /**
     * Push the runtime filters built by broadcast joins under the build side of this join into its probe side.
     * <p>
     * A runtime filter only drops probe rows that can not contribute to the output of the join building it, so each
     * non-null value its probe column carries out of that join is in the filter, and no operator above invents one.
     * When that column is the build key of an equal conjunct of this join, every non-null build key reaching this
     * join is in the filter, so a probe row whose key is not in it finds no match. The filter is then valid wherever
     * a filter this join builds on that key is, and is pushed along the same conjunct onto the probe key. It is built
     * by a broadcast join, whose build is small, under this join's build side, so it arrives before any filter this
     * join builds.
     */
    private void pushDownRuntimeFiltersSideways(DescriptorTable descTbl, ExecGroupSets execGroupSets) {
        if (joinOp.isCrossJoin() || !(getChild(1) instanceof ExchangeNode)) {
            return;
        }
        if (this instanceof HashJoinNode hashJoinNode && hashJoinNode.isSkewJoin()) {
            return;
        }
        List<RuntimeFilterDescription> filters = collectBroadcastJoinRuntimeFilters(getChild(1));
        if (filters.isEmpty()) {
            return;
        }
        for (BinaryPredicate joinConjunct : eqJoinConjuncts) {
            // a null build key matches a null probe key under <=>, but a filter never holds null keys
            if (!BinaryPredicate.IS_EQ_PREDICATE.apply(joinConjunct)) {
                continue;
            }
            Expr buildExpr = joinConjunct.getChild(0);
            Expr probeExpr = joinConjunct.getChild(1);
            if (!ExprUtils.isBoundByTupleIds(buildExpr, getChild(1).getTupleIds())) {
                buildExpr = joinConjunct.getChild(1);
                probeExpr = joinConjunct.getChild(0);
            }
            if (!(buildExpr instanceof SlotRef buildSlot)) {
                continue;
            }
            for (RuntimeFilterDescription rf : filters) {
                if (rf.getEqualForNull() || !rf.canPushAcrossExchangeNode()) {
                    continue;
                }
                boolean boundsBuildKey = rf.getNodeIdToProbeExpr().values().stream().anyMatch(
                        expr -> expr instanceof SlotRef slot && slot.getSlotId().equals(buildSlot.getSlotId()));
                if (!boundsBuildKey) {
                    continue;
                }
                // The filter is built in a fragment under the build-side exchange of this join, so every target it
                // gets on the probe side is remote.
                RuntimeFilterPushDownContext rfPushDownCxt =
                        new RuntimeFilterPushDownContext(rf, descTbl, execGroupSets);
                rf.enterExchangeNode();
                boolean accepted = getChild(0).pushDownRuntimeFilters(rfPushDownCxt, probeExpr, Lists.newArrayList());
                rf.exitExchangeNode();
                if (accepted) {
                    rf.setHasRemoteTargets(true);
                }
            }
        }
    }

    private static List<RuntimeFilterDescription> collectBroadcastJoinRuntimeFilters(PlanNode root) {
        List<RuntimeFilterDescription> filters = Lists.newArrayList();
        List<JoinNode> joinNodes = Lists.newArrayList();
        root.collectAll(Predicates.instanceOf(JoinNode.class), joinNodes);
        for (JoinNode joinNode : joinNodes) {
            joinNode.getBuildRuntimeFilters().stream()
                    .filter(RuntimeFilterDescription::isBroadcastJoin)
                    .forEach(filters::add);
        }
        return filters;
    }

    /**
     * Each slotExpr can deduce many slotExprs which is adjective because each join's conjunct can deduce left/right exprs.
     */
    public Optional<List<Expr>> candidatesOfSlotExprForChild(Expr expr, int childIdx) {
        if (!(expr instanceof SlotRef)) {
            return Optional.empty();
        }
        List<Expr> newSlotExprs = Lists.newArrayList();
        for (BinaryPredicate eqConjunct : eqJoinConjuncts) {
            Expr lhs = eqConjunct.getChild(0);
            Expr rhs = eqConjunct.getChild(1);
            // distinguish lhs/rhs belongs to left child or right child to decrease iterative times.
            if ((lhs instanceof SlotRef) && ExprUtils.isBound(expr, ((SlotRef) lhs).getSlotId()) ||
                    (rhs instanceof SlotRef) && ExprUtils.isBound(expr, ((SlotRef) rhs).getSlotId())) {
                if (ExprUtils.isBoundByTupleIds(lhs, getChild(childIdx).getTupleIds())) {
                    newSlotExprs.add(lhs);
                }
                if (ExprUtils.isBoundByTupleIds(rhs, getChild(childIdx).getTupleIds())) {
                    newSlotExprs.add(rhs);
                }
            }
        }
        return newSlotExprs.size() > 0 ? Optional.of(newSlotExprs) : Optional.empty();
    }

    public Optional<List<List<Expr>>> candidatesOfSlotExprsForChild(List<Expr> exprs, int childIdx) {
        if (!exprs.stream().allMatch(expr -> candidatesOfSlotExprForChild(expr, childIdx).isPresent())) {
            return Optional.empty();
        }
        List<List<Expr>> candidatesOfSlotExprs =
                exprs.stream().map(expr -> candidatesOfSlotExprForChild(expr, childIdx).get())
                        .collect(Collectors.toList());
        return Optional.of(candidateOfPartitionByExprs(candidatesOfSlotExprs));
    }

    public boolean pushDownRuntimeFiltersForChild(RuntimeFilterPushDownContext context,
                                                  Expr probeExpr,
                                                  List<Expr> partitionByExprs, int childIdx) {
        if (childIdx == 1) {
            context.enterJoinBuildSide();
        }
        try {
            return pushdownRuntimeFilterForChildOrAccept(context, probeExpr,
                    candidatesOfSlotExprForChild(probeExpr, childIdx),
                    partitionByExprs, candidatesOfSlotExprsForChild(partitionByExprs, childIdx), childIdx, false);
        } finally {
            if (childIdx == 1) {
                context.exitJoinBuildSide();
            }
        }
    }

    private Optional<Boolean> pushDownRuntimeFilterBilaterally(RuntimeFilterPushDownContext context,
                                                                      Expr probeExpr,
                                                                      List<Expr> partitionByExprs) {
        if (joinOp.isCrossJoin() || joinOp.isNullAwareLeftAntiJoin() || eqJoinConjuncts.isEmpty()) {
            return Optional.empty();
        }

        if (!(probeExpr instanceof SlotRef)) {
            return Optional.empty();
        }
        SlotRef probeSlotRefExpr = probeExpr.cast();
        int slotId = probeSlotRefExpr.getSlotId().asInt();
        boolean probeExprIsNotJoinColumn = eqJoinConjuncts.stream()
                .filter(conj -> conj.getOp().equals(BinaryType.EQ) ||
                        isIcebergEqDeletePruningConjunct(conj, context.getDescription()))
                .noneMatch(conj -> ExprUtils.getUsedSlotIds(conj).contains(slotId));

        if (probeExprIsNotJoinColumn) {
            return Optional.empty();
        }

        // An outer join outputs a null for the probe column of its null-supplying side on every preserved row without
        // a match. When the filter keeps such a row above this join, pushing it into an input is wrong: it would test
        // the preserved row's own key instead, or drop the partner of a matched row and turn that row into a
        // null-extended one the filter keeps.
        if (keepsNullProbeRows(context.getDescription()) && isNullSuppliedSlot(probeExpr)) {
            return Optional.empty();
        }

        // for join types except null-aware-left-anti-join and cross join
        // runtime-filer probe expr uses join column, it can always be push down to both side of the join.
        boolean hasPushedDown = pushDownRuntimeFiltersForChild(context, probeExpr, partitionByExprs, 0);
        hasPushedDown |= pushDownRuntimeFiltersForChild(context, probeExpr, partitionByExprs, 1);
        return Optional.of(hasPushedDown);
    }

    // Whether rows with a null probe value may be needed above the builder of the filter: a null-safe join filter
    // matches them, and a TopN or aggregation filter of a NULLS FIRST order puts them ahead of every value (an
    // aggregation IN filter has no order, and the groups it keeps may include the null one).
    private static boolean keepsNullProbeRows(RuntimeFilterDescription description) {
        if (description.getEqualForNull()) {
            return true;
        }
        RuntimeFilterDescription.RuntimeFilterType type = description.runtimeFilterType();
        return (type.isTopNFilter() || type.isAggInFilter()) && description.isNullsFirst();
    }

    // whether the outer join outputs expr as null for the preserved rows that find no match
    private boolean isNullSuppliedSlot(Expr expr) {
        return (joinOp.isAnyLeftOuterJoin() || joinOp.isFullOuterJoin())
                && ExprUtils.isBoundByTupleIds(expr, getChild(1).getTupleIds())
                || (joinOp.isRightOuterJoin() || joinOp.isFullOuterJoin())
                && ExprUtils.isBoundByTupleIds(expr, getChild(0).getTupleIds());
    }

    // A filter from an ancestor join may also reach the delete side of an Iceberg equality-delete anti join through a
    // `<=>` on an identity partition column. Dropping the deletes of a rejected partition lets its data rows through
    // this join, but the join that built the filter drops them: only a join filter of an inner or left semi join
    // whose probe side holds this join guarantees that, and only if no limit on the way can keep such a row in place
    // of a live one.
    private boolean isIcebergEqDeletePruningConjunct(BinaryPredicate conj, RuntimeFilterDescription description) {
        if (!joinOp.isLeftAntiJoin() || joinOp.isNullAwareLeftAntiJoin() || conj.getOp() != BinaryType.EQ_FOR_NULL ||
                description.runtimeFilterType() != RuntimeFilterDescription.RuntimeFilterType.JOIN_FILTER) {
            return false;
        }
        if (!(description.getBuildPlanNode() instanceof JoinNode buildJoin) ||
                !(buildJoin.getJoinOp().isInnerJoin() || buildJoin.getJoinOp().isLeftSemiJoin()) ||
                !isOnPathWithoutLimit(buildJoin.getChild(0), this)) {
            return false;
        }
        PlanNode deleteScan = getChild(1);
        while (deleteScan instanceof ExchangeNode && deleteScan.getChildren().size() == 1) {
            deleteScan = deleteScan.getChild(0);
        }
        if (!(deleteScan instanceof IcebergScanNode icebergScan)) {
            return false;
        }
        for (Expr side : conj.getChildren()) {
            if (side instanceof SlotRef slot && ExprUtils.isBoundByTupleIds(slot, getChild(1).getTupleIds())) {
                return icebergScan.isRuntimeFilterPruningSlot(slot.getSlotId());
            }
        }
        return false;
    }

    // whether target is under root and no node from root down to target, both included, has a limit
    private static boolean isOnPathWithoutLimit(PlanNode root, PlanNode target) {
        if (root == target) {
            return !root.hasLimit();
        }
        if (root.hasLimit()) {
            return false;
        }
        return root.getChildren().stream().anyMatch(child -> isOnPathWithoutLimit(child, target));
    }

    private Optional<Boolean> pushDownRuntimeFilterUnilaterally(RuntimeFilterPushDownContext context,
                                                                Expr probeExpr,
                                                                List<Expr> partitionByExprs) {
        List<Integer> sides = ImmutableList.of();
        if (joinOp.isAsofJoin()) {
            // an ASOF join picks each left row's match among the right rows: filtering the right input makes it pick
            // another (earlier) row instead of dropping the left row
            sides = ImmutableList.of(0);
        } else if (joinOp.isLeftAntiJoin() || joinOp.isAnyLeftOuterJoin()) {
            sides = ImmutableList.of(0);
        } else if (joinOp.isRightAntiJoin() || joinOp.isRightOuterJoin()) {
            sides = ImmutableList.of(1);
        } else if (joinOp.isAnyInnerJoin() || joinOp.isSemiJoin() || joinOp.isCrossJoin()) {
            sides = ImmutableList.of(0, 1);
        }

        boolean result = false;
        Optional<List<List<Expr>>> optCandidatePartitionByExprs =
                canPushDownRuntimeFilterCrossExchange(partitionByExprs, context.getDescTbl());
        if (optCandidatePartitionByExprs.isEmpty()) {
            return Optional.of(false);
        }
        List<List<Expr>> candidatePartitionByExprs = optCandidatePartitionByExprs.get();
        for (Integer side : sides) {
            if (side == 1) {
                context.enterJoinBuildSide();
            }
            if (candidatePartitionByExprs.isEmpty()) {
                result = getChild(side).pushDownRuntimeFilters(context, probeExpr, Lists.newArrayList());
            } else {
                for (List<Expr> partByExprs : candidatePartitionByExprs) {
                    result = getChild(side).pushDownRuntimeFilters(context, probeExpr, partByExprs);
                    if (result) {
                        break;
                    }
                }
            }
            if (side == 1) {
                context.exitJoinBuildSide();
            }
            if (result) {
                break;
            }
        }
        return Optional.of(result);
    }

    @Override
    public boolean pushDownRuntimeFilters(RuntimeFilterPushDownContext context, Expr probeExpr,
                                          List<Expr> partitionByExprs) {
        RuntimeFilterDescription description = context.getDescription();
        if (!canPushDownRuntimeFilter()) {
            return false;
        }

        if (ExprUtils.isBoundByTupleIds(probeExpr, getTupleIds())) {

            Optional<Boolean> pushDownResult = pushDownRuntimeFilterBilaterally(context, probeExpr, partitionByExprs);
            if (pushDownResult.isEmpty()) {
                pushDownResult = pushDownRuntimeFilterUnilaterally(context, probeExpr, partitionByExprs);
            }

            if (pushDownResult.isPresent() && pushDownResult.get()) {
                return true;
            }

            // use runtime filter at this level if rf can not be pushed down to children.
            // The probe side needs every partition-by expr to locate a row's partition of a partitioned
            // global filter; if one is only produced above this join, leave the filter to that ancestor.
            Function<Expr, Boolean> partitionExprBound = couldBoundForPartitionExpr(context.getDescTbl());
            if (partitionByExprs.stream().allMatch(partitionExprBound::apply)
                    && description.canProbeUse(this, context)) {
                description.addProbeExpr(id.asInt(), probeExpr);
                description.addPartitionByExprsIfNeeded(id.asInt(), probeExpr, partitionByExprs);
                probeRuntimeFilters.add(description);
                return true;
            }
        }
        return false;
    }

    public JoinOperator getJoinOp() {
        return joinOp;
    }

    public List<BinaryPredicate> getEqJoinConjuncts() {
        return eqJoinConjuncts;
    }

    public DistributionMode getDistrMode() {
        return distrMode;
    }

    public void setDistributionMode(DistributionMode distrMode) {
        this.distrMode = distrMode;
    }

    public boolean isBroadcast() {
        return this.distrMode == DistributionMode.BROADCAST;
    }

    public boolean isLocalHashBucket() {
        return isLocalHashBucket;
    }

    public void setColocate(boolean colocate, String reason) {
        isColocate = colocate;
        colocateReason = reason;
    }

    public void setLocalHashBucket(boolean localHashBucket) {
        isLocalHashBucket = localHashBucket;
    }

    public void setPartitionExprs(List<Expr> exprs) {
        partitionExprs = exprs;
    }

    public void setAsofJoinConjunct(Expr asofJoinConjunct) {
        Preconditions.checkArgument(asofJoinConjunct instanceof BinaryPredicate);
        this.asofJoinConjunct = (BinaryPredicate) asofJoinConjunct;
    }

    @Override
    public void computeStats() {
    }

    @Override
    protected String debugString() {
        return MoreObjects.toStringHelper(this).add("eqJoinConjuncts",
                eqJoinConjunctsDebugString()).addValue(super.debugString()).toString();
    }

    private String eqJoinConjunctsDebugString() {
        MoreObjects.ToStringHelper helper = MoreObjects.toStringHelper(this);
        for (BinaryPredicate expr : eqJoinConjuncts) {
            helper.add("lhs", expr.getChild(0)).add("rhs", expr.getChild(1));
        }
        return helper.toString();
    }

    public void setIsPushDown(boolean isPushDown) {
        this.isPushDown = isPushDown;
    }

    public boolean getCanLocalShuffle() {
        return canLocalShuffle;
    }

    public void setCanLocalShuffle(boolean v) {
        canLocalShuffle = v;
    }

    public void setUkfkProperty(UKFKConstraints.JoinProperty ukfkProperty) {
        this.ukfkProperty = ukfkProperty;
    }

    public void setCommonSlotMap(Map<SlotId, Expr> commonSlotMap) {
        this.commonSlotMap = commonSlotMap;
    }

    public int getSkewSideChildIndex() {
        return skewSideChildIndex;
    }

    public void setSkewSideChildIndex(int skewSideChildIndex) {
        this.skewSideChildIndex = skewSideChildIndex;
    }

    @Override
    protected String getNodeExplainString(String detailPrefix, TExplainLevel detailLevel) {
        String distrModeStr =
                (distrMode != DistributionMode.NONE) ? (" (" + distrMode.toString() + ")") : "";
        StringBuilder output = new StringBuilder().append(
                detailPrefix + "join op: " + joinOp.toString() + distrModeStr + "\n");

        if (detailLevel == TExplainLevel.VERBOSE) {
            if (isColocate) {
                output.append(detailPrefix).append("colocate: ").append(isColocate).append("\n");
            }
        } else {
            output.append(detailPrefix).append("colocate: ").append(isColocate)
                    .append(isColocate ? "" : ", reason: " + colocateReason).append("\n");
        }

        for (BinaryPredicate eqJoinPredicate : eqJoinConjuncts) {
            output.append(detailPrefix).append("equal join conjunct: ");
            if (detailLevel.equals(TExplainLevel.VERBOSE)) {
                output.append(explainExpr(detailLevel, List.of(eqJoinPredicate)));
            } else {
                output.append(explainExpr(eqJoinPredicate));
            }
            output.append("\n");
        }

        if (asofJoinConjunct != null) {
            output.append(detailPrefix).append("asof join conjunct: ");
            output.append(explainExpr(detailLevel, List.of(asofJoinConjunct))).append("\n");
        }

        if (!otherJoinConjuncts.isEmpty()) {
            output.append(detailPrefix).append("other join predicates: ")
                    .append(explainExpr(detailLevel, otherJoinConjuncts)).append("\n");
        }
        if (!conjuncts.isEmpty()) {
            output.append(detailPrefix).append("other predicates: ")
                    .append(explainExpr(detailLevel, conjuncts))
                    .append("\n");
        }

        if (commonSlotMap != null && !commonSlotMap.isEmpty()) {
            output.append(detailPrefix).append("  common sub expr:").append("\n");
            for (Map.Entry<SlotId, Expr> entry : commonSlotMap.entrySet()) {
                output.append(detailPrefix).append("  <slot ").append(entry.getKey().toString()).append("> : ")
                        .append(explainExpr(entry.getValue())).append("\n");
            }
        }

        if (detailLevel == TExplainLevel.VERBOSE) {

            if (!buildRuntimeFilters.isEmpty()) {
                output.append(detailPrefix).append("build runtime filters:\n");
                for (RuntimeFilterDescription rf : buildRuntimeFilters) {
                    output.append(detailPrefix).append("- ").append(rf.toExplainString(-1)).append("\n");
                }
            }

            if (outputSlots != null) {
                output.append(detailPrefix).append("output columns: ");
                output.append(outputSlots.stream().map(Object::toString).collect(Collectors.joining(", ")));
                output.append("\n");
            }

            if (FeConstants.showJoinLocalShuffleInExplain) {
                output.append(detailPrefix).append("can local shuffle: " + canLocalShuffle + "\n");
            }
        }
        return output.toString();
    }

    public enum DistributionMode {
        NONE("NONE"),
        BROADCAST("BROADCAST"),
        PARTITIONED("PARTITIONED"),
        // The hash algorithms of the two bucket shuffle ways are different
        LOCAL_HASH_BUCKET("BUCKET_SHUFFLE"),
        SHUFFLE_HASH_BUCKET("BUCKET_SHUFFLE(S)"),
        COLOCATE("COLOCATE"),
        REPLICATED("REPLICATED");

        private final String description;

        DistributionMode(String desc) {
            this.description = desc;
        }

        @Override
        public String toString() {
            return description;
        }

        public boolean areBothSidesShuffled() {
            return this == SHUFFLE_HASH_BUCKET || this == PARTITIONED;
        }

        public TJoinDistributionMode toThrift() {
            switch (this) {
                case BROADCAST:
                    return TJoinDistributionMode.BROADCAST;
                case PARTITIONED:
                    return TJoinDistributionMode.PARTITIONED;
                case LOCAL_HASH_BUCKET:
                    return TJoinDistributionMode.LOCAL_HASH_BUCKET;
                case SHUFFLE_HASH_BUCKET:
                    return TJoinDistributionMode.SHUFFLE_HASH_BUCKET;
                case COLOCATE:
                    return TJoinDistributionMode.COLOCATE;
                case REPLICATED:
                    return TJoinDistributionMode.REPLICATED;
                default:
                    return TJoinDistributionMode.NONE;
            }
        }
    }

    @Override
    public void checkRuntimeFilterOnNullValue(RuntimeFilterDescription description, Expr probeExpr) {
        // note(yan): outer join may generate null values, and if runtime filter does not accept null value
        // we have opportunity to filter those values out.
        boolean slotRefWithNullValue = false;
        SlotId slotId = null;
        if (probeExpr instanceof SlotRef) {
            SlotRef slotRef = (SlotRef) probeExpr;
            if (slotRef.isNullable()) {
                slotRefWithNullValue = true;
                slotId = slotRef.getSlotId();
            }
        }

        if (joinOp.isOuterJoin() && !description.getEqualForNull() && slotRefWithNullValue) {
            filter_null_value_columns.add(slotId.asInt());
        }
    }

    public void setOutputSlots(List<Integer> outputSlots) {
        this.outputSlots = outputSlots;
    }

    @Override
    public boolean needCollectExecStats() {
        return true;
    }
}
