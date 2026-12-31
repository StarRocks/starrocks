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

package com.starrocks.sql.optimizer.rule.transformation.materialization.equivalent;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.starrocks.analysis.Expr;
import com.starrocks.catalog.ArrayType;
import com.starrocks.catalog.Function;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.Type;
import com.starrocks.common.Pair;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperatorUtil;

import java.util.Map;

import static com.starrocks.catalog.FunctionSet.ARRAY_AGG;
import static com.starrocks.catalog.FunctionSet.ARRAY_LENGTH;
import static com.starrocks.catalog.FunctionSet.COUNT;
import static com.starrocks.catalog.FunctionSet.MULTI_DISTINCT_COUNT;
import static com.starrocks.catalog.FunctionSet.MULTI_DISTINCT_SUM;
import static com.starrocks.catalog.FunctionSet.SUM;

/**
 * Rewrite array_agg function
 * Examples:
 * 1. count(distinct x) => array_length(array_agg_distinct(x))
 * 2. sum(distinct x) => array_sum(array_agg_distinct(x))
 * Note: COUNT(DISTINCT x) excludes NULLs, but ARRAY_AGG_DISTINCT(x) retains NULLs in the array,
 * so remove NULL elements before measuring the array length for a nullable input.
 * Multi-argument distinct functions (e.g., count(distinct x, y)) are not supported because
 * the MV only stores single-column array_agg_distinct.
 */
public class ArrayRewriteEquivalent extends IAggregateRewriteEquivalent {

    public static IAggregateRewriteEquivalent INSTANCE = new ArrayRewriteEquivalent();

    private static final Map<String, String> MAPPING = ImmutableMap.of(
            COUNT, ARRAY_LENGTH,
            MULTI_DISTINCT_COUNT, ARRAY_LENGTH,
            MULTI_DISTINCT_SUM, FunctionSet.ARRAY_SUM,
            SUM, FunctionSet.ARRAY_SUM);

    @Override
    public RewriteEquivalentContext prepare(ScalarOperator input) {
        // TODO: use pattern-match instead of manual check
        if (input.getOpType() != OperatorType.CALL) {
            return null;
        }
        CallOperator call = (CallOperator) input;
        if (!isArrayAggDistinct(call)) {
            return null;
        }

        return new RewriteEquivalentContext(call.getChild(0), input);
    }

    private static boolean isArrayAggDistinct(CallOperator call) {
        String fn = call.getFnName();
        return fn.equalsIgnoreCase(FunctionSet.ARRAY_AGG_DISTINCT) ||
                (call.isDistinct() && fn.equalsIgnoreCase(ARRAY_AGG));
    }

    private static final ImmutableSet<String> SUPPORTED_PUSHDOWN_AGG_FUNCTIONS = ImmutableSet.of(
            MULTI_DISTINCT_COUNT, MULTI_DISTINCT_SUM
    );
    private static final ImmutableSet<String> SUPPORTED_PUSHDOWN_AGG_DISTINCT_FUNCTIONS = ImmutableSet.of(
            COUNT, SUM, ARRAY_AGG
    );

    private static boolean hasSupportedArgument(CallOperator call) {
        if (call.getArguments().size() != 1) {
            return false;
        }
        ScalarOperator argument = call.getChild(0);
        // The backend's ARRAY_REMOVE does not support DECIMAL256 elements.
        return !ARRAY_LENGTH.equals(MAPPING.get(call.getFnName()))
                || !argument.isNullable() || !argument.getType().isDecimal256();
    }

    @Override
    public boolean isSupportPushDownRewrite(CallOperator call) {
        String fn = call.getFnName();
        return hasSupportedArgument(call)
                && (call.isDistinct() ? SUPPORTED_PUSHDOWN_AGG_DISTINCT_FUNCTIONS.contains(fn)
                        : SUPPORTED_PUSHDOWN_AGG_FUNCTIONS.contains(fn));
    }

    @Override
    public ScalarOperator rewrite(RewriteEquivalentContext eqContext,
                                  EquivalentShuttleContext shuttleContext,
                                  ColumnRefOperator replace,
                                  ScalarOperator newInput) {
        CallOperator call = (CallOperator) newInput;
        String fn = call.getFnName();
        if (!hasSupportedArgument(call) || !call.getChild(0).equals(eqContext.getEquivalent())) {
            return null;
        }
        if (call.isDistinct() && ARRAY_AGG.equalsIgnoreCase(fn)) {
            return rewriteImpl(shuttleContext, call, replace);
        }
        if ((call.isDistinct() && (COUNT.equalsIgnoreCase(fn) || SUM.equalsIgnoreCase(fn)))
                || MULTI_DISTINCT_COUNT.equalsIgnoreCase(fn) || MULTI_DISTINCT_SUM.equalsIgnoreCase(fn)) {
            Preconditions.checkState(MAPPING.containsKey(fn));
            return rewriteImpl(shuttleContext, call, replace);
        }
        return null;
    }

    CallOperator makeArrayUniqAggFunc(ScalarOperator arg0, CallOperator aggFunc, Function.CompareMode compareMode) {
        Type newInputArgType = aggFunc.getChild(0).getType();
        Type[] argTypes = new Type[] {new ArrayType(newInputArgType)};
        Function rollup = Expr.getBuiltinFunction(FunctionSet.ARRAY_UNIQUE_AGG, argTypes, compareMode);
        if (rollup == null) {
            return null;
        }
        rollup = ScalarOperatorUtil.withConcreteTypes(rollup, argTypes, argTypes[0]);
        return new CallOperator(FunctionSet.ARRAY_UNIQUE_AGG, new ArrayType(newInputArgType), Lists.newArrayList(arg0), rollup);
    }

    CallOperator makeRollupAggFunc(ScalarOperator replace, CallOperator call,
                                   Function.CompareMode compareMode, String mapped) {
<<<<<<< HEAD
        Type newInputArgType = call.getChild(0).getType();
        Type[] argTypes = new Type[] {new ArrayType(newInputArgType)};
        Function replaced = Expr.getBuiltinFunction(mapped, argTypes, compareMode);
        if (replaced == null) {
            return null;
        }
        Function rollup = Expr.getBuiltinFunction(FunctionSet.ARRAY_UNIQUE_AGG, argTypes, compareMode);
=======
        CallOperator rollup = makeArrayUniqAggFunc(replace, call, compareMode);
>>>>>>> 8bb8817 ([BugFix] Fix incorrect COUNT DISTINCT rewrite using MV arrays (#86779))
        if (rollup == null) {
            return null;
        }
        return finishArrayAggregate(rollup, call, compareMode, mapped);
    }

    ScalarOperator makeNoRollupAggFunc(ScalarOperator replace, CallOperator call,
                                         Function.CompareMode compareMode, String mapped) {
        CallOperator mappedCall = finishArrayAggregate(replace, call, compareMode, mapped);
        if (mappedCall == null || mappedCall.getType().equals(call.getType())) {
            return mappedCall;
        }
        return new CastOperator(call.getType(), mappedCall, true);
    }

    /**
     * array_length returns INT while count returns BIGINT: type the mapped call as what it really returns, or
     * BE reads its INT result as a BIGINT. array_sum's integer and floating results already match sum's, and
     * its decimal result takes the precision of the query's sum.
     */
    private static Type getMappedType(CallOperator call, Function mapped) {
        Type returnType = mapped.getReturnType();
        return returnType.isDecimalV3() ? call.getType() : returnType;
    }

<<<<<<< HEAD
    ScalarOperator makeNoRollupAggFunc(ScalarOperator replace, CallOperator call,
                                       Function.CompareMode compareMode, String mapped) {
        Type newInputArgType = call.getChild(0).getType();
        Type[] argTypes = new Type[] {new ArrayType(newInputArgType)};
        Function replaced = Expr.getBuiltinFunction(mapped, argTypes, compareMode);
=======
    private CallOperator finishArrayAggregate(ScalarOperator array, CallOperator call,
                                              Function.CompareMode compareMode, String mapped) {
        Type[] argTypes = {array.getType()};
        Function replaced = ExprUtils.getBuiltinFunction(mapped, argTypes, compareMode);
>>>>>>> 8bb8817 ([BugFix] Fix incorrect COUNT DISTINCT rewrite using MV arrays (#86779))
        if (replaced == null) {
            return null;
        }
        if (ARRAY_LENGTH.equals(mapped) && call.getChild(0).isNullable()) {
            // ARRAY_AGG_DISTINCT retains NULL elements, which COUNT DISTINCT excludes.
            Type elementType = call.getChild(0).getType();
            Type[] removeTypes = {array.getType(), elementType};
            Function remove = ExprUtils.getBuiltinFunction(FunctionSet.ARRAY_REMOVE, removeTypes, compareMode);
            if (remove == null) {
                return null;
            }
            remove = ScalarOperatorUtil.withConcreteTypes(remove, removeTypes, array.getType());
            array = new CallOperator(FunctionSet.ARRAY_REMOVE, array.getType(),
                    Lists.newArrayList(array, ConstantOperator.createNull(elementType)), remove);
        }
        return new CallOperator(mapped, getMappedType(call, replaced), Lists.newArrayList(array), replaced);
    }

    @Override
    public ScalarOperator rewriteRollupAggregateFunc(EquivalentShuttleContext shuttleContext,
                                                     CallOperator aggFunc,
                                                     ColumnRefOperator replace) {
        String fn = aggFunc.getFnName();
        if (fn.equals(ARRAY_AGG)) {
            return makeArrayUniqAggFunc(replace, aggFunc, Function.CompareMode.IS_IDENTICAL);
        } else {
            String mapped = MAPPING.get(fn);
            Preconditions.checkState(mapped != null);
            return makeRollupAggFunc(replace, aggFunc, Function.CompareMode.IS_IDENTICAL, mapped);
        }
    }

    @Override
    public ScalarOperator rewriteAggregateFuncWithoutRollup(EquivalentShuttleContext shuttleContext,
                                                            CallOperator aggFunc,
                                                            ColumnRefOperator replace) {
        String fn = aggFunc.getFnName();
        if (fn.equals(ARRAY_AGG)) {
            return makeArrayUniqAggFunc(replace, aggFunc, Function.CompareMode.IS_IDENTICAL);
        } else {
            String mapped = MAPPING.get(fn);
            Preconditions.checkState(mapped != null);
            return makeNoRollupAggFunc(replace, aggFunc, Function.CompareMode.IS_IDENTICAL, mapped);
        }
    }

    @Override
    public Pair<CallOperator, CallOperator> rewritePushDownRollupAggregateFunc(EquivalentShuttleContext shuttleContext,
                                                                               CallOperator aggFunc,
                                                                               ColumnRefOperator replace) {
        String fn = aggFunc.getFnName();
        if (fn.equals(ARRAY_AGG)) {
            CallOperator partialFn = makeArrayUniqAggFunc(replace, aggFunc, Function.CompareMode.IS_IDENTICAL);
            CallOperator finalFn = makeArrayUniqAggFunc(replace, aggFunc, Function.CompareMode.IS_IDENTICAL);
            return Pair.create(partialFn, finalFn);
        } else {
            String mapped = MAPPING.get(fn);
            Preconditions.checkState(mapped != null);
            CallOperator partialFn = makeArrayUniqAggFunc(replace, aggFunc, Function.CompareMode.IS_IDENTICAL);
            CallOperator finalFn = makeRollupAggFunc(replace, aggFunc, Function.CompareMode.IS_IDENTICAL, mapped);
            return Pair.create(partialFn, finalFn);
        }
    }
}
