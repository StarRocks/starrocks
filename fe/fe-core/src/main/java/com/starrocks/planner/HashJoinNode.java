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

import com.starrocks.analysis.BinaryPredicate;
import com.starrocks.analysis.BinaryType;
import com.starrocks.analysis.Expr;
import com.starrocks.analysis.JoinOperator;
import com.starrocks.analysis.SlotId;
import com.starrocks.analysis.SlotRef;
import com.starrocks.analysis.TableRef;
import com.starrocks.common.Config;
import com.starrocks.common.Pair;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.thrift.TAsofJoinCondition;
import com.starrocks.thrift.TEqJoinCondition;
import com.starrocks.thrift.THashJoinNode;
import com.starrocks.thrift.TNormalHashJoinNode;
import com.starrocks.thrift.TNormalPlanNode;
import com.starrocks.thrift.TPlanNode;
import com.starrocks.thrift.TPlanNodeType;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Hash join between left child and right child.
 * The right child must be a leaf node, ie, can only materialize
 * a single input tuple.
 */
public class HashJoinNode extends JoinNode {
    private boolean isSkewJoin = false;
    // only set when isSkewJoin = true
    private HashJoinNode skewJoinFriend;

    // Null aware left anti join: otherJoinConjuncts only compare the join keys again.
    private boolean onlyNullAwareKeyConjuncts = false;

    // only set when isSkewJoin = true && shuffle join
    private Map<Integer, Integer> eqJoinConjunctsIndexToRfId;
    public HashJoinNode(PlanNodeId id, PlanNode outer, PlanNode inner, TableRef innerRef,
                        List<Expr> eqJoinConjuncts, List<Expr> otherJoinConjuncts) {
        super("HASH JOIN", id, outer, inner, innerRef, eqJoinConjuncts, otherJoinConjuncts);
    }

    public HashJoinNode(PlanNodeId id, PlanNode outer, PlanNode inner, JoinOperator joinOp,
                        List<Expr> eqJoinConjuncts, List<Expr> otherJoinConjuncts) {
        super("HASH JOIN", id, outer, inner, joinOp, eqJoinConjuncts, otherJoinConjuncts);
    }

    public boolean isSkewJoin() {
        return isSkewJoin;
    }

    public void setSkewJoin(boolean skewJoin) {
        isSkewJoin = skewJoin ;
    }

    public void setOnlyNullAwareKeyConjuncts(boolean onlyNullAwareKeyConjuncts) {
        this.onlyNullAwareKeyConjuncts = onlyNullAwareKeyConjuncts;
    }

    public boolean isSkewShuffleJoin() {
        return isSkewJoin && distrMode == DistributionMode.PARTITIONED;
    }

    public boolean isSkewBroadJoin() {
        return isSkewJoin && distrMode == DistributionMode.BROADCAST;
    }

    public HashJoinNode getSkewJoinFriend() {
        return skewJoinFriend;
    }

    public void setSkewJoinFriend(HashJoinNode skewJoinFriend) {
        this.skewJoinFriend = skewJoinFriend;
    }

    public Map<Integer, Integer> getEqJoinConjunctsIndexToRfId() {
        if (eqJoinConjunctsIndexToRfId == null) {
            eqJoinConjunctsIndexToRfId = new HashMap<>();
        }
        return eqJoinConjunctsIndexToRfId;
    }

    public int getRfIdByEqJoinConjunctsIndex(int index) {
        return eqJoinConjunctsIndexToRfId.get(index);
    }

    @Override
    protected void toThrift(TPlanNode msg) {
        msg.node_type = TPlanNodeType.HASH_JOIN_NODE;
        msg.hash_join_node = new THashJoinNode();
        msg.hash_join_node.join_op = joinOp.toThrift();
        msg.hash_join_node.distribution_mode = distrMode.toThrift();
        StringBuilder sqlJoinPredicatesBuilder = new StringBuilder();
        for (BinaryPredicate eqJoinPredicate : eqJoinConjuncts) {
            TEqJoinCondition eqJoinCondition = new TEqJoinCondition(eqJoinPredicate.getChild(0).treeToThrift(),
                    eqJoinPredicate.getChild(1).treeToThrift());
            eqJoinCondition.setOpcode(eqJoinPredicate.getOp().getOpcode());
            msg.hash_join_node.addToEq_join_conjuncts(eqJoinCondition);
            if (sqlJoinPredicatesBuilder.length() > 0) {
                sqlJoinPredicatesBuilder.append(", ");
            }
            sqlJoinPredicatesBuilder.append(eqJoinPredicate.toSql());
        }

        if (joinOp.isAsofJoin() && asofJoinConjunct != null) {
            TAsofJoinCondition asofJoinCondition = new TAsofJoinCondition(asofJoinConjunct.getChild(0).treeToThrift(),
                    asofJoinConjunct.getChild(1).treeToThrift(), asofJoinConjunct.getOpcode());
            msg.hash_join_node.setAsof_join_condition(asofJoinCondition);
            if (!sqlJoinPredicatesBuilder.isEmpty()) {
                sqlJoinPredicatesBuilder.append(", ");
            }
            sqlJoinPredicatesBuilder.append(asofJoinConjunct.toSql());
        }

        for (Expr e : otherJoinConjuncts) {
            msg.hash_join_node.addToOther_join_conjuncts(e.treeToThrift());
            if (sqlJoinPredicatesBuilder.length() > 0) {
                sqlJoinPredicatesBuilder.append(", ");
            }
            sqlJoinPredicatesBuilder.append(e.toSql());
        }
        if (sqlJoinPredicatesBuilder.length() > 0) {
            msg.hash_join_node.setSql_join_predicates(sqlJoinPredicatesBuilder.toString());
        }
        if (!conjuncts.isEmpty()) {
            StringBuilder sqlPredicatesBuilder = new StringBuilder();
            for (Expr e : conjuncts) {
                if (sqlPredicatesBuilder.length() > 0) {
                    sqlPredicatesBuilder.append(", ");
                }
                sqlPredicatesBuilder.append(e.toSql());
            }
            if (sqlPredicatesBuilder.length() > 0) {
                msg.hash_join_node.setSql_predicates(sqlPredicatesBuilder.toString());
            }
        }
        msg.hash_join_node.setIs_push_down(isPushDown);
        if (innerRef != null) {
            msg.hash_join_node.setIs_rewritten_from_not_in(innerRef.isJoinRewrittenFromNotIn());
        }
        if (!buildRuntimeFilters.isEmpty()) {
            msg.hash_join_node.setBuild_runtime_filters(
                    RuntimeFilterDescription.toThriftRuntimeFilterDescriptions(buildRuntimeFilters));
        }
        SessionVariable sv = ConnectContext.get().getSessionVariable();

        msg.hash_join_node.setLate_materialization(enableLateMaterialization);
        // predicate filtration rate
        double predicateRate = getCardinality() / (double) getChild(0).getCardinality();
        if (enableLateMaterialization) {
            // If join late materialize is turned on higher filtering can lead to performance degradation.
            if (predicateRate > Config.partition_hash_join_min_cardinality_rate) {
                msg.hash_join_node.setEnable_partition_hash_join(sv.enablePartitionHashJoin());
            } else {
                msg.hash_join_node.setEnable_partition_hash_join(false);
            }
        } else {
            msg.hash_join_node.setEnable_partition_hash_join(sv.enablePartitionHashJoin());
        }
        msg.hash_join_node.setBuild_runtime_filters_from_planner(sv.getEnableGlobalRuntimeFilter());

        if (partitionExprs != null) {
            msg.hash_join_node.setPartition_exprs(Expr.treesToThrift(partitionExprs));
        }
        msg.setFilter_null_value_columns(filter_null_value_columns);

        if (outputSlots != null) {
            msg.hash_join_node.setOutput_columns(outputSlots);
        }

        if (getCanLocalShuffle()) {
            msg.hash_join_node.setInterpolate_passthrough(sv.isHashJoinInterpolatePassthrough());
        }
        if (isSkewJoin) {
            msg.hash_join_node.setIs_skew_join(isSkewJoin);
        }
        if (onlyNullAwareKeyConjuncts) {
            msg.hash_join_node.setOnly_null_aware_key_conjuncts(true);
        }
        if (commonSlotMap != null) {
            commonSlotMap.forEach((key, value) -> msg.hash_join_node.putToCommon_slot_map(key.asInt(), value.treeToThrift()));
        }
    }

    @Override
    protected void toNormalForm(TNormalPlanNode planNode, FragmentNormalizer normalizer) {
        TNormalHashJoinNode hashJoinNode = new TNormalHashJoinNode();
        hashJoinNode.setJoin_op(getJoinOp().toThrift());
        hashJoinNode.setDistribution_mode(getDistrMode().toThrift());
        hashJoinNode.setEq_join_conjuncts(normalizer.normalizeExprs(new ArrayList<>(eqJoinConjuncts)));
        hashJoinNode.setOther_join_conjuncts(normalizer.normalizeExprs(otherJoinConjuncts));
        hashJoinNode.setIs_rewritten_from_not_in(innerRef != null && innerRef.isJoinRewrittenFromNotIn());
        hashJoinNode.setPartition_exprs(normalizer.normalizeOrderedExprs(partitionExprs));
        hashJoinNode.setOutput_columns(normalizer.remapIntegerSlotIds(outputSlots));
        hashJoinNode.setLate_materialization(enableLateMaterialization);
        // An ASOF join's temporal condition is split out of the ON clause by PlanFragmentBuilder
        // and is carried by neither eqJoinConjuncts nor otherJoinConjuncts, so nothing below
        // normalizes it: `... and t.ts >= s.ts` and `... and t.ts > s.ts` produce the same digest
        // while selecting different nearest matches, and the second query is served the first
        // one's cached rows.
        //
        // The route in is a nested one. On the leftmost path an ASOF join is rejected outright --
        // JoinOperator.isLeftTransform() lists INNER/LEFT_SEMI/LEFT_OUTER/LEFT_ANTI and was never
        // extended to ASOF_INNER_JOIN/ASOF_LEFT_OUTER_JOIN, so isTransformJoin() is false. But
        // isTransformJoin() is only consulted for joins ON the leftmost path; a join nested in a
        // right subtree is filtered only by isCacheable(), which admits any HashJoinNode. An ASOF
        // join in a build side therefore does sit inside the digested subtree, and it decides
        // which rows the cached per-tablet aggregate is built from.
        //
        // The fragment is marked uncacheable rather than the condition being added to the digest.
        // Normalizing it would work, but it buys a cache for a shape that only reaches the
        // digested subtree by nesting, at the cost of a thrift field and of one more thing that
        // has to be kept in step every time the ASOF representation changes. Refusing to cache
        // cannot go stale: whatever an ASOF join grows next, it still will not be cached.
        if (joinOp.isAsofJoin()) {
            normalizer.setUncacheable(true);
        }
        // Same reasoning as NestLoopJoinNode: the conjuncts reference these definitions by slot id.
        // A HashJoinNode reaches the digested subtree under narrower conditions (isTransformJoin()
        // also demands a left-transform op and a non-shuffled distribution), and no probe of mine
        // made this one collide, but the omission is identical and costs nothing to close.
        if (commonSlotMap != null) {
            Pair<List<Integer>, List<ByteBuffer>> cse = normalizer.normalizeSlotIdsAndExprs(commonSlotMap);
            hashJoinNode.setCse_slot_ids(cse.first);
            hashJoinNode.setCse_exprs(cse.second);
        }
        planNode.setHash_join_node(hashJoinNode);
        planNode.setNode_type(TPlanNodeType.HASH_JOIN_NODE);
        normalizeConjuncts(normalizer, planNode, conjuncts);
    }

    @Override
    public void collectEquivRelation(FragmentNormalizer normalizer) {
        if (!joinOp.isSemiJoin() && !joinOp.isInnerJoin()) {
            return;
        }
        for (BinaryPredicate eq : eqJoinConjuncts) {
            if (!eq.getOp().equals(BinaryType.EQ)) {
                continue;
            }
            SlotId lhsSlotId = ((SlotRef) eq.getChild(0)).getSlotId();
            SlotId rhsSlotId = ((SlotRef) eq.getChild(1)).getSlotId();
            normalizer.getEquivRelation().union(lhsSlotId, rhsSlotId);
        }
    }

    @Override
    public boolean extractConjunctsToNormalize(FragmentNormalizer normalizer) {
        if (!joinOp.isInnerJoin() && joinOp.isSemiJoin()) {
            return false;
        }
        return super.extractConjunctsToNormalize(normalizer);
    }

    @Override
    public boolean canUseRuntimeAdaptiveDop() {
        if (joinOp.isRightJoin() || joinOp.isFullOuterJoin()) {
            return false;
        }
        if (!AdaptiveDopStartGroup.buildCreatedBeforeProbe(getChild(1), getChild(0))) {
            return false;
        }

        return getChildren().stream().allMatch(PlanNode::canUseRuntimeAdaptiveDop);
    }
}
