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

package com.starrocks.sql.optimizer.rule.tree;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Function;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.base.LogicalProperty;
import com.starrocks.sql.optimizer.operator.Operator;
import com.starrocks.sql.optimizer.operator.Projection;
import com.starrocks.sql.optimizer.operator.physical.PhysicalDistributionOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalHashAggregateOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalLimitOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalProjectOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.task.TaskContext;
import com.starrocks.type.Type;
import com.starrocks.type.VarcharType;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Rewrites hll_union(hll_hash(x)) and hll_raw_agg(hll_hash(x)) to hll_sketch_agg(x), which builds the same HLL
 * (same bytes) without materializing one HLL object per input row.
 *
 * It runs on the final physical plan, i.e. after both rule-based and cost-based materialized view rewrite, so MV
 * matching still sees hll_union(hll_hash(x)); it rewrites the base-table branch of an MV union rewrite, MV refresh
 * plans and plain queries alike. It runs before the low-cardinality (global dictionary) rewrite, which does not
 * know hll_sketch_agg and so keeps feeding it decoded strings.
 *
 * Only aggregations that consume input rows are rewritten: LOCAL (update serialize, or update finalize when not
 * split) and one-phase GLOBAL (update finalize). A merge phase above keeps hll_union: its input is the same HLL
 * intermediate either way. hll_hash(x) is taken from the child (a Project operator, as in the base-table branch of
 * an MV union rewrite, or another operator's projection), from the first such operator below exchanges and
 * limits (e.g. a one-phase aggregation over a shuffle), or from the call itself; its argument,
 * including the cast to VARCHAR the analyzer adds for non-string x, is projected instead of the hash.
 */
public class RewriteHllUnionToHllSketchAggRule implements TreeRewriteRule {
    private boolean rewritten = false;

    /**
     * Whether the last rewrite() changed any aggregate. The caller then decides pre-aggregation again: it was decided
     * on hll_union(hll_hash(x)), which an aggregate-key table cannot pre-aggregate, while hll_sketch_agg(key column)
     * can (an HLL ignores duplicate values, so rows not yet merged by key give the same sketch).
     */
    public boolean hasRewritten() {
        return rewritten;
    }

    @Override
    public OptExpression rewrite(OptExpression root, TaskContext taskContext) {
        if (!taskContext.getOptimizerContext().getSessionVariable().isEnableRewriteHllUnionToHllSketchAgg()) {
            return root;
        }
        Function fn = ExprUtils.getBuiltinFunction(FunctionSet.HLL_SKETCH_AGG, new Type[] {VarcharType.VARCHAR},
                Function.CompareMode.IS_IDENTICAL);
        if (fn == null) {
            return root;
        }
        visit(root, fn, taskContext.getOptimizerContext().getColumnRefFactory());
        return root;
    }

    private void visit(OptExpression expr, Function fn, ColumnRefFactory factory) {
        for (OptExpression input : expr.getInputs()) {
            visit(input, fn, factory);
        }
        if (expr.getOp() instanceof PhysicalHashAggregateOperator && expr.getInputs().size() == 1) {
            rewriteAggregate(expr, fn, factory);
        }
    }

    private static boolean consumesInputRows(PhysicalHashAggregateOperator agg) {
        if (agg.hasRemovedDistinctFunc()) {
            return false;
        }
        return agg.getType().isLocal() || (agg.getType().isGlobal() && !agg.isSplit());
    }

    private static boolean isHllHash(ScalarOperator op) {
        return op instanceof CallOperator && FunctionSet.HLL_HASH.equalsIgnoreCase(((CallOperator) op).getFnName())
                && op.getChildren().size() == 1;
    }

    private static ColumnRefOperator findRef(Map<ColumnRefOperator, ScalarOperator> map, ScalarOperator value) {
        for (Map.Entry<ColumnRefOperator, ScalarOperator> e : map.entrySet()) {
            if (e.getValue().equals(value)) {
                return e.getKey();
            }
        }
        return null;
    }

    // where the aggregate's input columns are computed: a Project operator, or the projection of another operator
    private static boolean computesColumns(Operator op) {
        return op instanceof PhysicalProjectOperator || op.getProjection() != null;
    }

    private static Map<ColumnRefOperator, ScalarOperator> columnsOf(Operator op) {
        if (op instanceof PhysicalProjectOperator) {
            return ((PhysicalProjectOperator) op).getColumnRefMap();
        }
        return op.getProjection() == null ? Maps.newHashMap() : op.getProjection().getColumnRefMap();
    }

    private void rewriteAggregate(OptExpression aggExpr, Function fn, ColumnRefFactory factory) {
        PhysicalHashAggregateOperator agg = (PhysicalHashAggregateOperator) aggExpr.getOp();
        if (!consumesInputRows(agg)) {
            return;
        }
        // the operator that computes hll_hash(x): the child (a Project operator or an operator's projection), or the
        // first one below exchanges and limits, which pass their input's columns through (e.g. a one-phase
        // aggregation over a shuffle)
        List<OptExpression> passThrough = Lists.newArrayList();
        OptExpression holderParent = aggExpr;
        OptExpression holder = aggExpr.inputAt(0);
        while (!computesColumns(holder.getOp()) && holder.getInputs().size() == 1
                && holder.getOp().getPredicate() == null
                && (holder.getOp() instanceof PhysicalDistributionOperator
                || holder.getOp() instanceof PhysicalLimitOperator)) {
            passThrough.add(holder);
            holderParent = holder;
            holder = holder.inputAt(0);
        }
        Operator holderOp = holder.getOp();
        Map<ColumnRefOperator, ScalarOperator> projectionMap = columnsOf(holderOp);

        Map<ColumnRefOperator, CallOperator> newAggregations = Maps.newLinkedHashMap(agg.getAggregations());
        Map<ColumnRefOperator, ScalarOperator> projectionAdds = Maps.newLinkedHashMap();
        Set<ColumnRefOperator> replacedHashRefs = new HashSet<>();
        boolean changed = false;

        for (Map.Entry<ColumnRefOperator, CallOperator> entry : agg.getAggregations().entrySet()) {
            CallOperator call = entry.getValue();
            String name = call.getFnName();
            if (!FunctionSet.HLL_UNION.equalsIgnoreCase(name) && !FunctionSet.HLL_RAW_AGG.equalsIgnoreCase(name)) {
                continue;
            }
            if (call.isDistinct() || call.isRemovedDistinct() || call.getArguments().size() != 1) {
                continue;
            }
            ScalarOperator arg = call.getArguments().get(0);
            CallOperator hash;
            ColumnRefOperator hashRef = null;
            if (isHllHash(arg)) {
                hash = (CallOperator) arg;
            } else if (arg instanceof ColumnRefOperator && isHllHash(projectionMap.get(arg))) {
                hashRef = (ColumnRefOperator) arg;
                hash = (CallOperator) projectionMap.get(arg);
            } else {
                continue;
            }
            // hll_hash takes VARCHAR; the analyzer has already cast anything else, keep that cast as it is
            ScalarOperator value = hash.getChild(0);
            if (!value.getType().isStringType()) {
                continue;
            }

            ScalarOperator newArg;
            if (hashRef == null) {
                // the aggregate evaluates hll_hash's argument itself, as it evaluated hll_hash(value)
                newArg = value;
            } else if (value instanceof ColumnRefOperator) {
                ScalarOperator existing = projectionMap.get(value);
                if (existing != null && !existing.equals(value)) {
                    continue;
                }
                newArg = value;
                projectionAdds.put((ColumnRefOperator) value, value);
            } else {
                // reuse a column the projection already computes for the same expression (e.g. the same cast)
                ColumnRefOperator valueRef = findRef(projectionAdds, value);
                if (valueRef == null) {
                    valueRef = findRef(projectionMap, value);
                }
                if (valueRef == null) {
                    valueRef = factory.create(value, value.getType(), value.isNullable());
                    projectionAdds.put(valueRef, value);
                }
                newArg = valueRef;
            }
            if (hashRef != null) {
                replacedHashRefs.add(hashRef);
            }
            newAggregations.put(entry.getKey(),
                    new CallOperator(FunctionSet.HLL_SKETCH_AGG, call.getType(), Lists.newArrayList(newArg), fn));
            changed = true;
        }
        if (!changed) {
            return;
        }

        if (!projectionAdds.isEmpty() || !replacedHashRefs.isEmpty()) {
            Map<ColumnRefOperator, ScalarOperator> newProjectionMap = Maps.newLinkedHashMap(projectionMap);
            newProjectionMap.putAll(projectionAdds);
            // stop computing hll_hash(x) when nothing reads it any more
            ColumnRefSet stillUsed = new ColumnRefSet();
            newAggregations.values().forEach(c -> stillUsed.union(c.getUsedColumns()));
            agg.getGroupBys().forEach(stillUsed::union);
            agg.getPartitionByColumns().forEach(stillUsed::union);
            for (ColumnRefOperator ref : replacedHashRefs) {
                if (!stillUsed.contains(ref)) {
                    newProjectionMap.remove(ref);
                }
            }
            OptExpression newHolder;
            if (holderOp instanceof PhysicalProjectOperator) {
                PhysicalProjectOperator project = (PhysicalProjectOperator) holderOp;
                PhysicalProjectOperator newProject =
                        new PhysicalProjectOperator(newProjectionMap, project.getCommonSubOperatorMap());
                newProject.setLimit(project.getLimit());
                newProject.setPredicate(project.getPredicate());
                newProject.setProjection(project.getProjection());
                newHolder = OptExpression.builder().with(holder).setOp(newProject).build();
            } else {
                Projection projection = holderOp.getProjection();
                Projection newProjection = new Projection(newProjectionMap, projection.getCommonSubOperatorMap());
                newProjection.setNeedReuseLambdaDependentExpr(projection.needReuseLambdaDependentExpr());
                holderOp.setProjection(newProjection);
                newHolder = holder;
            }
            // output columns changed: give the changed nodes their own logical property (it may be shared)
            ColumnRefSet outputs = new ColumnRefSet(newHolder.getRowOutputInfo().getOutputColRefs());
            if (newHolder.getLogicalProperty() != null) {
                LogicalProperty property = new LogicalProperty(newHolder.getLogicalProperty());
                property.setOutputColumns(outputs);
                newHolder.setLogicalProperty(property);
            }
            holderParent.setChild(0, newHolder);
            for (OptExpression node : passThrough) {
                if (node.getLogicalProperty() != null) {
                    LogicalProperty property = new LogicalProperty(node.getLogicalProperty());
                    property.setOutputColumns(outputs.clone());
                    node.setLogicalProperty(property);
                }
            }
        }
        agg.setAggregations(newAggregations);
        rewritten = true;
    }
}
