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
import com.starrocks.sql.ast.JoinOperator;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.CTEContext;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.operator.Operator;
import com.starrocks.sql.optimizer.operator.logical.LogicalCTEConsumeOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalFilterOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalJoinOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalProjectOperator;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rule.transformation.InnerToSemiRule;
import com.starrocks.sql.optimizer.task.TaskContext;

import java.util.List;
import java.util.Objects;

/**
 * Remove a semi join on a CTE that another semi join on the same column already implies, when these are the only
 * two references to the CTE.
 *
 * <p>For example (TPC-DS Q95)
 * <pre>
 * WITH c AS (SELECT a.k FROM t a JOIN t b ON a.k = b.k AND a.w != b.w)
 * SELECT ... FROM f
 * WHERE f.k IN (SELECT k FROM c)
 *   AND f.k IN (SELECT r.k FROM r JOIN c ON r.k = c.k)
 * </pre>
 * becomes
 * <pre>
 * SELECT ... FROM f
 * WHERE f.k IN (SELECT r.k FROM r JOIN c ON r.k = c.k)
 *   -- c: SELECT a.k FROM t a WHERE EXISTS (SELECT 1 FROM t b WHERE a.k = b.k AND a.w != b.w)
 * </pre>
 *
 * Soundness:
 * - A row that passes the second semi join has a row of c with c.k = f.k, so it passes the first one too.
 * - The remaining reference is only read below the build side of a semi join, where duplicate rows do not matter. An
 *   inner join in c that outputs columns of one side only can therefore become a semi join.
 *
 * The second step is not optional. With one reference left, c is inlined, and an inner join in it would be reordered
 * together with the joins around the reference: one of the t scans may end up where no runtime filter reaches it, which
 * costs more than the removed semi join saves. So nothing is rewritten if an inner join would remain on top of c.
 */
public class EliminateImpliedSemiJoinRule implements TreeRewriteRule {
    private CTEContext cteContext;
    private OptimizerContext context;
    private boolean enableJdbcJoinPushDown;
    private boolean canCommuteInnerJoin;

    // The reference counts in the CTEContext and the logical properties of the tree must be up to date.
    @Override
    public OptExpression rewrite(OptExpression root, TaskContext taskContext) {
        context = taskContext.getOptimizerContext();
        cteContext = context.getCteContext();
        enableJdbcJoinPushDown = context.getSessionVariable().isEnableJdbcJoinPushDown();
        canCommuteInnerJoin = InnerToSemiRule.canCommuteInnerJoin(root, context);
        return visit(root);
    }

    private OptExpression visit(OptExpression expr) {
        OptExpression result = expr;
        for (OptExpression next = result; next != null; next = eliminate(result)) {
            result = next;
        }
        for (int i = 0; i < result.arity(); i++) {
            result.setChild(i, visit(result.inputAt(i)));
        }
        return result;
    }

    // Look at the semi joins below top, and the filters and projects between them. A column keeps its ColumnRef through
    // a project, so two semi joins on the same ColumnRef check the same value. Null if nothing can be removed.
    private OptExpression eliminate(OptExpression top) {
        if (!isPlainLeftSemiJoin(top)) {
            return null;
        }
        List<OptExpression> spine = Lists.newArrayList();
        for (OptExpression cur = top; isSpineNode(cur); cur = cur.inputAt(0)) {
            spine.add(cur);
        }
        for (int i = 0; i < spine.size(); i++) {
            CTEKey implied = getImpliedCandidate(spine.get(i));
            if (implied == null) {
                continue;
            }
            for (int j = 0; j < spine.size(); j++) {
                if (i == j || !isPlainLeftSemiJoin(spine.get(j))) {
                    continue;
                }
                OptExpression implying = spine.get(j);
                OptExpression newRight = rewriteBuildSide(implying, implied);
                if (newRight == null) {
                    continue;
                }
                implying.setChild(1, newRight);
                OptExpression below = spine.get(i).inputAt(0);
                if (i == 0) {
                    return below;
                }
                spine.get(i - 1).setChild(0, below);
                return top;
            }
        }
        return null;
    }

    // "probe IN (SELECT produceColumn FROM cte)"
    private record CTEKey(ColumnRefOperator probe, int cteId, ColumnRefOperator produceColumn) {
    }

    private CTEKey getImpliedCandidate(OptExpression expr) {
        if (!isPlainLeftSemiJoin(expr)) {
            return null;
        }
        LogicalJoinOperator join = expr.getOp().cast();
        List<ScalarOperator> conjuncts = Utils.extractConjuncts(join.getOnPredicate());
        if (!join.getJoinHint().isEmpty() || conjuncts.size() != 1 || !isColumnEquality(conjuncts.get(0))) {
            return null;
        }
        OptExpression right = expr.inputAt(1);
        ColumnRefOperator key = pickColumn(conjuncts.get(0), right.getOutputColumns());
        ColumnRefOperator probe = pickColumn(conjuncts.get(0), expr.inputAt(0).getOutputColumns());
        while (key != null && right.getOp() instanceof LogicalProjectOperator project && isPlain(project)) {
            key = project.getColumnRefMap().get(key) instanceof ColumnRefOperator column ? column : null;
            right = right.inputAt(0);
        }
        if (key == null || probe == null || !(right.getOp() instanceof LogicalCTEConsumeOperator consume)
                || consume.hasLimit() || consume.getProjection() != null
                || cteContext.getCTEConsumeNum(consume.getCteId()) != 2
                || cteContext.isForceCTE(consume.getCteId())) {
            return null;
        }
        // any other predicate would make this reference smaller than the one that has to imply it
        for (ScalarOperator conjunct : Utils.extractConjuncts(consume.getPredicate())) {
            if (!(conjunct instanceof IsNullPredicateOperator isNull) || !isNull.isNotNull()
                    || !conjunct.getChild(0).equals(key)) {
                return null;
            }
        }
        return new CTEKey(probe, consume.getCteId(), consume.getCteOutputColumnRefMap().get(key));
    }

    private OptExpression rewriteBuildSide(OptExpression semiJoin, CTEKey implied) {
        LogicalJoinOperator join = semiJoin.getOp().cast();
        OptExpression right = semiJoin.inputAt(1);
        List<ColumnRefOperator> keys = Lists.newArrayList();
        addEqualColumns(join.getOnPredicate(), implied.probe, keys);
        keys.removeIf(key -> !right.getOutputColumns().contains(key));
        return rewriteReference(right, keys, implied);
    }

    /**
     * Find the reference to the CTE below {@code expr} whose key column equals one of {@code keys} on every output row
     * of {@code expr}, and return {@code expr} with the CTE's inner joins turned into semi joins. Only operators that
     * keep "duplicates do not matter" true for their input may be crossed. Null if there is no such reference.
     */
    private OptExpression rewriteReference(OptExpression expr, List<ColumnRefOperator> keys, CTEKey implied) {
        Operator op = expr.getOp();
        if (keys.isEmpty() || !isPlain(op)) {
            return null;
        }
        if (op instanceof LogicalCTEConsumeOperator consume) {
            if (consume.getCteId() != implied.cteId || expr.arity() != 1 || keys.stream().noneMatch(
                    key -> Objects.equals(consume.getCteOutputColumnRefMap().get(key), implied.produceColumn))) {
                return null;
            }
            OptExpression child = innerToSemi(expr.inputAt(0), expr.getOutputColumns());
            return withChild(expr, 0, child);
        }
        if (op instanceof LogicalFilterOperator) {
            return withChild(expr, 0, rewriteReference(expr.inputAt(0), keys, implied));
        }
        if (op instanceof LogicalProjectOperator project) {
            List<ColumnRefOperator> childKeys = Lists.newArrayList();
            for (ColumnRefOperator key : keys) {
                if (project.getColumnRefMap().get(key) instanceof ColumnRefOperator column) {
                    childKeys.add(column);
                }
            }
            return withChild(expr, 0, rewriteReference(expr.inputAt(0), childKeys, implied));
        }
        if (op instanceof LogicalJoinOperator join && (join.getJoinType() == JoinOperator.INNER_JOIN
                || join.getJoinType() == JoinOperator.LEFT_SEMI_JOIN)) {
            List<ColumnRefOperator> allKeys = Lists.newArrayList(keys);
            for (ColumnRefOperator key : keys) {
                addEqualColumns(join.getOnPredicate(), key, allKeys);
            }
            for (int i = 0; i < 2; i++) {
                ColumnRefSet childColumns = expr.inputAt(i).getOutputColumns();
                List<ColumnRefOperator> childKeys = allKeys.stream().filter(childColumns::contains).toList();
                OptExpression child = rewriteReference(expr.inputAt(i), childKeys, implied);
                if (child != null) {
                    return withChild(expr, i, child);
                }
            }
        }
        return null;
    }

    /**
     * Turn the inner joins on top of {@code expr} into semi joins, given that only {@code required} is read and that
     * duplicates do not matter. Null if an inner join has to stay.
     */
    private OptExpression innerToSemi(OptExpression expr, ColumnRefSet required) {
        Operator op = expr.getOp();
        if (op.hasLimit()) {
            // joins are not reordered across a limit
            return expr;
        }
        if (op instanceof LogicalProjectOperator project) {
            if (!isPlain(op)) {
                return null;
            }
            ColumnRefSet childRequired = new ColumnRefSet();
            project.getColumnRefMap().values().forEach(v -> childRequired.union(v.getUsedColumns()));
            return withChild(expr, 0, innerToSemi(expr.inputAt(0), childRequired));
        }
        if (op instanceof LogicalFilterOperator) {
            if (!isPlain(op)) {
                return null;
            }
            ColumnRefSet childRequired = required.clone();
            childRequired.union(op.getPredicate().getUsedColumns());
            return withChild(expr, 0, innerToSemi(expr.inputAt(0), childRequired));
        }
        if (!(op instanceof LogicalJoinOperator join) || !join.isInnerOrCrossJoin()) {
            return expr;
        }
        if (join.getJoinType() != JoinOperator.INNER_JOIN || !isPlain(join) || join.getPredicate() != null
                || !join.getJoinHint().isEmpty() || join.getSkewColumn() != null
                || Utils.extractConjuncts(join.getOnPredicate()).stream().noneMatch(
                EliminateImpliedSemiJoinRule::isEquality)) {
            return null;
        }
        // only inner joins are pushed down to a JDBC source
        if (enableJdbcJoinPushDown && Utils.hasMultipleSameCatalogJDBCScans(expr)) {
            return null;
        }
        for (int i = 0; i < 2; i++) {
            OptExpression output = expr.inputAt(i);
            if (output.getOutputColumns().containsAll(required)) {
                Utils.calculateStatistics(expr, context);
                if (expr.getStatistics() == null || InnerToSemiRule.shouldKeepInnerJoin(expr, output,
                        expr.inputAt(1 - i), i == 1 || canCommuteInnerJoin, context)) {
                    return null;
                }
                ColumnRefSet outputRequired = join.getOnPredicate().getUsedColumns().clone();
                outputRequired.intersect(output.getOutputColumns());
                outputRequired.union(required);
                OptExpression newOutput = innerToSemi(output, outputRequired);
                return newOutput == null ? null : create(
                        new LogicalJoinOperator(JoinOperator.LEFT_SEMI_JOIN, join.getOnPredicate()),
                        Lists.newArrayList(newOutput, expr.inputAt(1 - i)));
            }
        }
        return null;
    }

    private static OptExpression withChild(OptExpression expr, int index, OptExpression child) {
        if (child == null) {
            return null;
        }
        List<OptExpression> children = Lists.newArrayList(expr.getInputs());
        children.set(index, child);
        return create(expr.getOp(), children);
    }

    private static OptExpression create(Operator op, List<OptExpression> children) {
        OptExpression result = OptExpression.create(op, children);
        result.deriveLogicalPropertyItself();
        return result;
    }

    private static boolean isSpineNode(OptExpression expr) {
        return isPlainLeftSemiJoin(expr) || ((expr.getOp() instanceof LogicalFilterOperator
                || expr.getOp() instanceof LogicalProjectOperator) && isPlain(expr.getOp()));
    }

    private static boolean isPlainLeftSemiJoin(OptExpression expr) {
        return expr.getOp() instanceof LogicalJoinOperator join && join.getJoinType() == JoinOperator.LEFT_SEMI_JOIN
                && join.getPredicate() == null && isPlain(join);
    }

    // A limit picks rows, so the rows below it must not change. Neither may the rows that a non-deterministic
    // expression is evaluated on.
    private static boolean isPlain(Operator op) {
        if (op.hasLimit() || op.getProjection() != null || isNonDeterministic(op.getPredicate())) {
            return false;
        }
        if (op instanceof LogicalJoinOperator join) {
            return !isNonDeterministic(join.getOnPredicate());
        }
        if (op instanceof LogicalProjectOperator project) {
            return project.getColumnRefMap().values().stream().noneMatch(Utils::hasNonDeterministicFunc);
        }
        return true;
    }

    private static boolean isNonDeterministic(ScalarOperator predicate) {
        return predicate != null && Utils.hasNonDeterministicFunc(predicate);
    }

    // Not "<=>": it accepts a NULL key, which "=" rejects.
    private static boolean isEquality(ScalarOperator predicate) {
        return predicate instanceof BinaryPredicateOperator binary && binary.getBinaryType() == BinaryType.EQ;
    }

    private static boolean isColumnEquality(ScalarOperator predicate) {
        return isEquality(predicate) && predicate.getChild(0) instanceof ColumnRefOperator
                && predicate.getChild(1) instanceof ColumnRefOperator;
    }

    private static ColumnRefOperator pickColumn(ScalarOperator equality, ColumnRefSet columns) {
        for (ScalarOperator child : equality.getChildren()) {
            if (columns.contains((ColumnRefOperator) child)) {
                return (ColumnRefOperator) child;
            }
        }
        return null;
    }

    private static void addEqualColumns(ScalarOperator onPredicate, ColumnRefOperator column,
                                        List<ColumnRefOperator> result) {
        for (ScalarOperator conjunct : Utils.extractConjuncts(onPredicate)) {
            if (isColumnEquality(conjunct)) {
                for (int i = 0; i < 2; i++) {
                    if (conjunct.getChild(i).equals(column)) {
                        result.add((ColumnRefOperator) conjunct.getChild(1 - i));
                    }
                }
            }
        }
    }
}
