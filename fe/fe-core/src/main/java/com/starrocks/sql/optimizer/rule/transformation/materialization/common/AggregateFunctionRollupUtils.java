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

package com.starrocks.sql.optimizer.rule.transformation.materialization.common;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.starrocks.catalog.AggregateFunction;
import com.starrocks.catalog.Function;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.combinator.AggStateCombineCombinator;
import com.starrocks.catalog.combinator.AggStateUnionCombinator;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperatorUtil;
import com.starrocks.sql.optimizer.rule.transformation.materialization.equivalent.RewriteEquivalent;
import com.starrocks.type.Type;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static com.starrocks.catalog.Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF;
import static com.starrocks.sql.optimizer.operator.scalar.ScalarOperatorUtil.findArithmeticFunction;

/**
 * `AggregateFunctionRewriter` will try to rewrite some agg functions to some transformations so can be
 * better to be rewritten.
 * eg: AVG -> SUM / COUNT
 */
public class AggregateFunctionRollupUtils {
    private static final Logger LOG = LogManager.getLogger(AggregateFunctionRollupUtils.class);

    // Unsafe means not exactly equal for each other, cannot be used directly and need
    // extra routines to handle the difference.
    // eg: count(col) = coalesce(sum(col), 0)
    public static final Map<String, String> UNSAFE_REWRITE_ROLLUP_FUNCTION_MAP = ImmutableMap.<String, String>builder()
            .put(FunctionSet.COUNT, FunctionSet.SUM)
            .build();

    // Functions that rollup function name is different from original function name.
    public static final Map<String, String> SAFE_REWRITE_ROLLUP_FUNCTION_MAP = ImmutableMap.<String, String>builder()
            // Functions and rollup functions are the same.
            .put(FunctionSet.SUM, FunctionSet.SUM)
            .put(FunctionSet.MAX, FunctionSet.MAX)
            .put(FunctionSet.MIN, FunctionSet.MIN)
            // NOTE: MIN_N/MAX_N are not included - cannot merge ARRAY results correctly during rollup
            .put(FunctionSet.BITMAP_UNION, FunctionSet.BITMAP_UNION)
            .put(FunctionSet.HLL_UNION, FunctionSet.HLL_UNION)
            .put(FunctionSet.PERCENTILE_UNION, FunctionSet.PERCENTILE_UNION)
            .put(FunctionSet.ANY_VALUE, FunctionSet.ANY_VALUE)
            // Functions and rollup functions are different.
            .put(FunctionSet.BITMAP_AGG, FunctionSet.BITMAP_UNION)
            .put(FunctionSet.ARRAY_AGG_DISTINCT, FunctionSet.ARRAY_UNIQUE_AGG)
            .build();

    public static final Set<String> NON_CUMULATIVE_ROLLUP_FUNCTION_MAP = ImmutableSet.<String>builder()
            .add(FunctionSet.MAX)
            .add(FunctionSet.MIN)
            .build();

    public static final Map<String, String> REWRITE_ROLLUP_FUNCTION_MAP = ImmutableMap.<String, String>builder()
            .putAll(UNSAFE_REWRITE_ROLLUP_FUNCTION_MAP)
            .putAll(SAFE_REWRITE_ROLLUP_FUNCTION_MAP)
            .build();

    public static final Map<String, String> SUPPORTED_DISTINCT_ROLLUP_FUNCTIONS = ImmutableMap.<String, String>builder()
            .put(FunctionSet.ARRAY_AGG, FunctionSet.ARRAY_UNIQUE_AGG)
            .build(); // array_agg is not supported to rollup yet.

    // Functions that rollup function name is different from original function name.
    public static final Map<String, String> TO_REWRITE_ROLLUP_FUNCTION_MAP = ImmutableMap.<String, String>builder()
            .put(FunctionSet.COUNT, FunctionSet.SUM)
            .put(FunctionSet.BITMAP_AGG, FunctionSet.BITMAP_UNION)
            .put(FunctionSet.ARRAY_AGG_DISTINCT, FunctionSet.ARRAY_UNIQUE_AGG)
            .build();

    /**
     * There is some difference between whether it's a mv union rewrite or not.
     * eg: count(distinct) is not supported to rollup in mv rewrite, but it's safe for mv union rewrite
     * if no group has the same value in both branches, which the caller has to check.
     * @param aggFunc: original aggregate function to get the associated rollup function
     * @param isUnionRewrite: whether it's a mv union rewrite
     * @return: the associated rollup function name
     */
    public static String getRollupFunctionName(CallOperator aggFunc, boolean isUnionRewrite) {
        String fn = aggFunc.getFnName();
        if ((isUnionRewrite || !aggFunc.isDistinct()) && REWRITE_ROLLUP_FUNCTION_MAP.containsKey(fn)) {
            return REWRITE_ROLLUP_FUNCTION_MAP.get(fn);
        }

        if (aggFunc.isDistinct() && SUPPORTED_DISTINCT_ROLLUP_FUNCTIONS.containsKey(fn)) {
            return SUPPORTED_DISTINCT_ROLLUP_FUNCTIONS.get(fn);
        }
        return null;
    }

    public static boolean isSupportedAggFunctionRollup(CallOperator aggCall) {
        if (aggCall == null) {
            return false;
        }
        String funcName = aggCall.getFnName();
        if (REWRITE_ROLLUP_FUNCTION_MAP.containsKey(funcName)) {
            return true;
        }

        return false;
    }

    /**
     * Project the rolled-up result as the query's aggregate: cast a scalar rollup back to the aggregate's type,
     * and wrap the rollup of a count in `coalesce(..., 0)` when the query has no group-by keys.
     * @param aggCall the original aggregate of the query
     * @param rollup the rolled-up result: the new aggregate's column ref, or a scalar function over it
     *               such as array_length(array_unique_agg(...)) for count(distinct)
     */
    public static ScalarOperator genRollupProject(CallOperator aggCall, ScalarOperator rollup,
                                                  boolean hasGroupByKeys) {
        // array_length(...), the rollup of count(distinct), returns INT for a BIGINT count
        if (rollup instanceof CallOperator && !rollup.getType().equals(aggCall.getType())) {
            rollup = new CastOperator(aggCall.getType(), rollup, true);
        }
        if (!hasGroupByKeys && (aggCall.getFnName().equals(FunctionSet.COUNT)
                || aggCall.getFnName().equals(FunctionSet.MULTI_DISTINCT_COUNT))) {
            // NOTE: This can only happen when query has no group-by keys.
            // A scalar aggregate returns one row even over no input: count returns 0 there, but its rollup
            // (sum(count_col), array_length(array_unique_agg(...)), ...) returns NULL.
            // Add `coalesce(rollup, 0)` to avoid return NULL instead of 0 for count rollup.
            List<ScalarOperator> args = Arrays.asList(rollup, ConstantOperator.createBigint(0L));
            Type[] argTypes = args.stream().map(a -> a.getType()).toArray(Type[]::new);
            return new CallOperator(FunctionSet.COALESCE, aggCall.getType(), args,
                    ExprUtils.getBuiltinFunction(FunctionSet.COALESCE, argTypes, IS_NONSTRICT_SUPERTYPE_OF));
        } else {
            return rollup;
        }
    }

    public static boolean isNonCumulativeFunction(CallOperator aggCall) {
        if (NON_CUMULATIVE_ROLLUP_FUNCTION_MAP.contains(aggCall.getFnName())) {
            return true;
        }
        if (FunctionSet.COUNT.equals(aggCall.getFnName()) && aggCall.isDistinct()) {
            return true;
        }
        return false;
    }

    /**
     * Check whether the agg function is supported to push down.
     * @param call input agg function
     */
    public static boolean isSupportedAggFunctionPushDown(CallOperator call) {
        String funcName = call.getFnName();
        // avg is pushed down as a non-distinct sum / count pair, which would turn avg(DISTINCT x) into avg(x).
        if (call.isDistinct() && FunctionSet.AVG.equalsIgnoreCase(funcName)) {
            return false;
        }
        // case1: rollup map functions
        if (REWRITE_ROLLUP_FUNCTION_MAP.containsKey(funcName)) {
            return true;
        }

        // case2: equivalent supported functions
        if (RewriteEquivalent.AGGREGATE_EQUIVALENTS.stream().anyMatch(x -> x.isSupportPushDownRewrite(call))) {
            return true;
        }
        return false;
    }

    /**
     * Return rollup aggregate of the input agg function.
     * NOTE: this is only targeted for aggregate functions which are supported by function rollup not equivalent class rewrite.
     * eg: count(col) -> sum(col)
     */
    public static CallOperator getRollupAggregateFunc(CallOperator aggCall,
                                                      ColumnRefOperator targetColumn,
                                                      boolean isUnionRewrite) {
        if (aggCall.getFunction() instanceof AggStateUnionCombinator) {
            Type[] argTypes = { targetColumn.getType() };
            String rollupFuncName = aggCall.getFnName();
            Function rollupFn = findArithmeticFunction(argTypes, rollupFuncName);
            return new CallOperator(rollupFuncName, aggCall.getFunction().getReturnType(),
                    Lists.newArrayList(targetColumn), rollupFn);
        }

        String rollupFuncName = getRollupFunctionName(aggCall, isUnionRewrite);
        if (rollupFuncName == null) {
            return null;
        }

        String aggFuncName = aggCall.getFnName();
        if (TO_REWRITE_ROLLUP_FUNCTION_MAP.containsKey(aggFuncName)) {
            Type[] argTypes = { targetColumn.getType() };
            Function rollupFn = findArithmeticFunction(argTypes, rollupFuncName);
            if (rollupFn != null) {
                // e.g. array_unique_agg is registered as ARRAY<DECIMAL128(-1, -1)>; pin the analyzed types.
                rollupFn = ScalarOperatorUtil.withConcreteTypes(rollupFn, argTypes,
                        aggCall.getFunction().getReturnType());
            }
            return new CallOperator(rollupFuncName, aggCall.getFunction().getReturnType(),
                    Lists.newArrayList(targetColumn), rollupFn);
        } else {
            // NOTE:
            // 1. Change fn's type  as 1th child has change, otherwise physical plan
            // will still use old arg input's type.
            // 2. the rollup function is the same as origin, but use the new column as argument
            Function newFunc = aggCall.getFunction()
                    .updateArgType(new Type[] { targetColumn.getType() });
            return new CallOperator(aggCall.getFnName(), aggCall.getType(), Lists.newArrayList(targetColumn),
                    newFunc);
        }
    }

    public static CallOperator getIntermediateStateAggregateFunc(CallOperator aggCall) {
        Preconditions.checkArgument(aggCall.getFunction() instanceof AggregateFunction);
        Function aggFunc = aggCall.getFunction();
        if (aggFunc instanceof AggStateUnionCombinator || aggFunc instanceof AggStateCombineCombinator) {
            // If the agg call is already an intermediate state aggregate function, return it directly.
            return aggCall;
        } else {
            throw new SemanticException(
                    "Unsupported aggregate function for intermediate state aggregate: %s", aggCall);
        }
    }
}