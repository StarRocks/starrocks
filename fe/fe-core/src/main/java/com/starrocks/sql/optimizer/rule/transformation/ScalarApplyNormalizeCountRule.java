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

package com.starrocks.sql.optimizer.rule.transformation;

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Function;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.SubqueryUtils;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.logical.LogicalAggregationOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalApplyOperator;
import com.starrocks.sql.optimizer.operator.pattern.Pattern;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CaseWhenOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.ReplaceColumnRefRewriter;
import com.starrocks.sql.optimizer.rewrite.ScalarOperatorRewriter;
import com.starrocks.sql.optimizer.rule.RuleType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.Type;
import org.apache.commons.lang3.StringUtils;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;

/*
 * The scalar aggregation in the subquery will be converted into a vector aggregation in scalar sub-query
 * but the scalar aggregation will return at least one row.
 * So we need to do special processing on count and the other functions that return 0 without any input row,
 * other aggregate functions do not need special processing because they return NULL
 *
 * before:
 *          Apply(subquery operator = count)
 *         /      \
 *      Leaf       AGG(count)
 *
 * after:
 *          Apply(subquery operator = ifnull(count))
 *         /      \
 *      Leaf       AGG(count)
 *
 * A HAVING of the subquery is the predicate of the Apply. As a join condition it would make a rejected group look like
 * a missing one, whose count is 0, but a rejected group makes the subquery return no row, i.e. NULL. So it is evaluated
 * on the normalized count too:
 *          Apply(subquery operator = case when having(ifnull(count)) then ifnull(count) end)
 */
public class ScalarApplyNormalizeCountRule extends TransformationRule {
    // The aggregate functions that return 0 without any input row. So do their _merge combinators, while the _if
    // combinators return NULL.
    private static final Set<String> ZERO_WITHOUT_INPUT = ImmutableSet.of(FunctionSet.COUNT, FunctionSet.COUNT_IF,
            FunctionSet.MULTI_DISTINCT_COUNT, FunctionSet.NDV, FunctionSet.APPROX_COUNT_DISTINCT,
            FunctionSet.APPROX_COUNT_DISTINCT_HLL_SKETCH, FunctionSet.DS_HLL_COUNT_DISTINCT,
            FunctionSet.DS_THETA_COUNT_DISTINCT, FunctionSet.BITMAP_UNION_COUNT, FunctionSet.BITMAP_UNION_INT,
            FunctionSet.HLL_UNION_AGG);

    // The aggregate functions known to return NULL without any input row. A function in neither set, such as
    // approx_top_k, which returns an empty array, keeps HAVING below the join.
    private static final Set<String> NULL_WITHOUT_INPUT = ImmutableSet.of(FunctionSet.SUM, FunctionSet.MULTI_DISTINCT_SUM,
            FunctionSet.AVG, FunctionSet.MIN, FunctionSet.MAX, FunctionSet.MIN_BY, FunctionSet.MAX_BY,
            FunctionSet.ANY_VALUE, FunctionSet.STDDEV, FunctionSet.STDDEV_POP, FunctionSet.STDDEV_SAMP,
            FunctionSet.VARIANCE, FunctionSet.VARIANCE_POP, FunctionSet.VARIANCE_SAMP, FunctionSet.VAR_POP,
            FunctionSet.VAR_SAMP, FunctionSet.PERCENTILE_APPROX, FunctionSet.PERCENTILE_APPROX_WEIGHTED,
            FunctionSet.PERCENTILE_CONT, FunctionSet.PERCENTILE_DISC, FunctionSet.GROUP_CONCAT, FunctionSet.BOOL_OR);

    public ScalarApplyNormalizeCountRule() {
        super(RuleType.TF_SCALAR_APPLY_NORMALIZED_COUNT,
                Pattern.create(OperatorType.LOGICAL_APPLY, OperatorType.PATTERN_LEAF, OperatorType.LOGICAL_AGGR));
    }

    @Override
    public boolean check(OptExpression input, OptimizerContext context) {
        LogicalApplyOperator apply = (LogicalApplyOperator) input.getOp();
        return apply.isScalar() && !SubqueryUtils.containsCorrelationSubquery(input);
    }

    @Override
    public List<OptExpression> transform(OptExpression input, OptimizerContext context) {
        LogicalApplyOperator apply = input.getOp().cast();
        LogicalAggregationOperator agg = input.inputAt(1).getOp().cast();

        ScalarOperator subqueryOperator = apply.getSubqueryOperator();
        // The aggregation was a scalar one if the rows need no check.
        ScalarOperator having = apply.isNeedCheckMaxRows() ? null : apply.getPredicate();
        boolean evaluateHaving = having != null && agg.getAggregations().entrySet().stream()
                .filter(e -> having.getUsedColumns().contains(e.getKey()))
                .allMatch(e -> returnsZeroWithoutInput(e.getValue()) || returnsNullWithoutInput(e.getValue()));
        // If HAVING can not be evaluated above the join, a rejected group looks like a missing one. Only count is changed
        // to 0 then, as it always was.
        List<ColumnRefOperator> countRefs = Lists.newArrayList();
        agg.getAggregations().forEach((k, v) -> {
            if (FunctionSet.COUNT.equals(v.getFnName()) ||
                    ((having == null || evaluateHaving) && returnsZeroWithoutInput(v))) {
                countRefs.add(k);
            }
        });

        // An aggregate function that is not in countRefs is NULL for a rejected and for a missing group, which is right for
        // the former, and for the latter without an expression on it.
        boolean normalizeHaving = evaluateHaving && (!subqueryOperator.isColumnRef() || countRefs.contains(subqueryOperator));
        if (!normalizeHaving && !subqueryOperator.getUsedColumns().containsAny(countRefs)) {
            return Collections.emptyList();
        }
        // HAVING rejects a missing group too, such as count(*) > 1. Both groups are NULL, as the aggregate is above the
        // join, and HAVING can stay below it and reduce its input.
        if (normalizeHaving && subqueryOperator.isColumnRef() && rejectsMissingGroup(having, agg, countRefs)) {
            return Collections.emptyList();
        }

        Map<ColumnRefOperator, ScalarOperator> replaceMaps = Maps.newHashMap();
        for (ColumnRefOperator countRef : countRefs) {
            CallOperator call = new CallOperator(FunctionSet.IFNULL, IntegerType.BIGINT,
                    Lists.newArrayList(countRef, ConstantOperator.createBigint(0)),
                    ExprUtils.getBuiltinFunction(FunctionSet.IFNULL, new Type[] {IntegerType.BIGINT, IntegerType.BIGINT},
                            Function.CompareMode.IS_IDENTICAL));
            replaceMaps.put(countRef, call);
        }

        ReplaceColumnRefRewriter rewriter = new ReplaceColumnRefRewriter(replaceMaps);
        ScalarOperator newSubqueryOperator = rewriter.rewrite(subqueryOperator);
        LogicalApplyOperator.Builder builder = LogicalApplyOperator.builder().withOperator(apply);
        if (normalizeHaving) {
            newSubqueryOperator = new CaseWhenOperator(subqueryOperator.getType(), null, null,
                    Lists.newArrayList(rewriter.rewrite(having), newSubqueryOperator));
            builder.setPredicate(null);
        }
        LogicalApplyOperator newApply = builder.setSubqueryOperator(newSubqueryOperator).build();
        return Lists.newArrayList(OptExpression.create(newApply, input.getInputs()));
    }

    private static boolean returnsZeroWithoutInput(CallOperator aggregate) {
        return aggregate.getType().isBigint() && ZERO_WITHOUT_INPUT.contains(
                StringUtils.removeEnd(aggregate.getFnName(), FunctionSet.AGG_STATE_MERGE_SUFFIX));
    }

    private static boolean returnsNullWithoutInput(CallOperator aggregate) {
        String name = aggregate.getFnName();
        String ifBase = StringUtils.removeEnd(name, FunctionSet.AGG_STATE_IF_SUFFIX);
        return NULL_WITHOUT_INPUT.contains(StringUtils.removeEnd(ifBase, FunctionSet.AGG_STATE_MERGE_SUFFIX))
                || (!ifBase.equals(name) && !returnsZeroWithoutInput(aggregate) && ZERO_WITHOUT_INPUT.contains(ifBase));
    }

    // Whether HAVING is not true on the values that the aggregate functions return without any input row
    private static boolean rejectsMissingGroup(ScalarOperator having, LogicalAggregationOperator agg,
                                               List<ColumnRefOperator> countRefs) {
        Map<ColumnRefOperator, ScalarOperator> values = Maps.newHashMap();
        agg.getAggregations().keySet().forEach(ref -> values.put(ref, countRefs.contains(ref)
                ? ConstantOperator.createBigint(0) : ConstantOperator.createNull(ref.getType())));
        ScalarOperator result = new ScalarOperatorRewriter().rewrite(
                new ReplaceColumnRefRewriter(values).rewrite(having), ScalarOperatorRewriter.DEFAULT_REWRITE_RULES);
        return result.isConstantFalse() || result.isConstantNull();
    }
}
