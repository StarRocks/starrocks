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

package com.starrocks.sql.optimizer.rewrite;

import com.google.common.base.Preconditions;
import com.starrocks.catalog.AggregateFunction;
import com.starrocks.catalog.Function;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.sql.analyzer.DecimalV3FunctionAnalyzer;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.common.ErrorType;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.optimizer.operator.physical.PhysicalHashAggregateOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalTopNOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalWindowOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.thrift.TFunctionBinaryType;
import com.starrocks.type.Type;

import java.util.Locale;

import static com.starrocks.catalog.Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF;

/**
 * Function bindings for DISTINCT aggregation. Planning retains native DISTINCT requirements until execution
 * lowering, so choosing a backend flag cannot change splitting or aggregate pruning. Execution entry points take
 * the owning operator: a merge over an existing state must never be rewritten to a different state implementation.
 */
public final class AggregateDistinctUtils {
    private AggregateDistinctUtils() {
    }

    public static boolean canRewriteByMultiFunctions(CallOperator call) {
        Type type = call.getChild(0).getType();
        return !type.isComplexType() && !type.isJsonType() &&
                !FunctionSet.GROUP_CONCAT.equalsIgnoreCase(call.getFnName()) &&
                !(FunctionSet.ARRAY_AGG.equalsIgnoreCase(call.getFnName()) && type.isDecimalOfAnyVersion());
    }

    public static boolean canRewriteInTwoPhases(CallOperator call) {
        if (FunctionSet.GROUP_CONCAT.equalsIgnoreCase(call.getFnName()) ||
                FunctionSet.AVG.equalsIgnoreCase(call.getFnName())) {
            return false;
        }
        if (FunctionSet.ARRAY_AGG.equalsIgnoreCase(call.getFnName())) {
            AggregateFunction function = (AggregateFunction) call.getFunction();
            return (function.getIsAscOrder() == null || function.getIsAscOrder().isEmpty()) &&
                    !call.getChild(0).getType().isDecimalOfAnyVersion();
        }
        return true;
    }

    public static CallOperator rewriteTwoPhaseAggregate(CallOperator call) {
        switch (call.getFnName().toLowerCase(Locale.ROOT)) {
            case FunctionSet.COUNT:
                return requireBinding(buildMultiCountDistinct(call), call);
            case FunctionSet.SUM:
                return buildMultiSumDistinct(call);
            case FunctionSet.ARRAY_AGG:
                Type type = call.getChild(0).getType();
                if (call.getUsedColumns().isEmpty() && type.isDecimalOfAnyVersion()) {
                    return call;
                }
                CallOperator distinct = tryRewriteArrayAggDistinct(call);
                if (distinct == null) {
                    if (type.isScalarType() || call.getUsedColumns().isEmpty()) {
                        // Choose the native STRUCT state before splitting and preserve the requirement
                        // on both phases. The late lowering pass only adds the backend flag.
                        return call;
                    }
                    return null;
                }
                // The dedicated state uses its catalog type, but the final result keeps its analyzed
                // type (e.g. ARRAY<VARCHAR(N)> rather than the compatible ARRAY<CHAR> overload).
                return new CallOperator(distinct.getFnName(), call.getType(), distinct.getChildren(),
                        distinct.getFunction());
            case FunctionSet.GROUP_CONCAT:
                return call;
            case FunctionSet.AVG:
                // This path is only selected for constant input; duplicates do not affect AVG.
                return withoutDistinct(call, call.getFunction());
            default:
                throw unresolved(call);
        }
    }

    public static CallOperator rewriteMultiFunctionAggregate(CallOperator call) {
        if (!call.isDistinct()) {
            return call;
        }
        switch (call.getFnName().toLowerCase(Locale.ROOT)) {
            case FunctionSet.COUNT:
                return requireBinding(buildMultiCountDistinct(call), call);
            case FunctionSet.SUM:
                return buildMultiSumDistinct(call);
            case FunctionSet.ARRAY_AGG:
                if (call.getColumnRefs().size() == 1 &&
                        !call.getColumnRefs().get(0).getType().isDecimalOfAnyVersion()) {
                    CallOperator distinct = tryRewriteArrayAggDistinct(call);
                    return distinct == null ? call : distinct;
                }
                return call;
            default:
                // AVG decomposition and native DISTINCT remain the responsibility of the selected plan.
                return call;
        }
    }

    public static CallOperator buildMultiCountDistinct(CallOperator source) {
        Preconditions.checkArgument(source.getChildren().size() == 1, "DISTINCT state needs one input: %s", source);
        Function function = ExprUtils.getBuiltinFunction(FunctionSet.MULTI_DISTINCT_COUNT,
                new Type[] {source.getChild(0).getType()}, IS_NONSTRICT_SUPERTYPE_OF);
        return function == null ? null : new CallOperator(FunctionSet.MULTI_DISTINCT_COUNT,
                function.getReturnType(), source.getChildren(), function);
    }

    public static CallOperator buildMultiSumDistinct(CallOperator source) {
        Preconditions.checkArgument(source.getChildren().size() == 1, "DISTINCT state needs one input: %s", source);
        Function function = DecimalV3FunctionAnalyzer.convertSumToMultiDistinctSum(
                source.getFunction(), source.getChild(0).getType());
        return new CallOperator(FunctionSet.MULTI_DISTINCT_SUM, function.getReturnType(), source.getChildren(), function);
    }

    /**
     * Return a dedicated binding only for one unordered raw input with a compatible analyzed result type.
     * Unsupported types and ordered calls return null so optional rewrites can keep their original plan.
     */
    public static CallOperator tryRewriteArrayAggDistinct(CallOperator source) {
        if (!FunctionSet.ARRAY_AGG.equalsIgnoreCase(source.getFnName()) ||
                !(source.getFunction() instanceof AggregateFunction function) ||
                source.getChildren().size() != 1 || function.getArgs().length != 1 ||
                (function.getIsAscOrder() != null && !function.getIsAscOrder().isEmpty())) {
            return null;
        }
        return bindArrayAggDistinct(source);
    }

    private static CallOperator bindArrayAggDistinct(CallOperator source) {
        if (source.getFunction().getBinaryType() != TFunctionBinaryType.BUILTIN) {
            return null;
        }
        Type argument = source.getChild(0).getType();
        AggregateFunction function = (AggregateFunction) ExprUtils.getArrayAggDistinctFunction(new Type[] {argument});
        if (function == null) {
            return null;
        }
        if (argument.isDecimalOfAnyVersion()) {
            function = DecimalV3FunctionAnalyzer.rectifyAggregationFunction(function, argument,
                    source.getFunction().getReturnType());
        }
        // A catalog match alone is insufficient: e.g. TIME is registered with ARRAY<DATETIME> but has
        // no dedicated BE kernel. Do not overwrite nondecimal return types before checking compatibility.
        if (!function.getReturnType().matchesType(source.getType())) {
            return null;
        }
        return new CallOperator(FunctionSet.ARRAY_AGG_DISTINCT, function.getReturnType(), source.getChildren(), function);
    }

    public static CallOperator rewriteForExecution(CallOperator call, PhysicalHashAggregateOperator owner) {
        if (!call.isDistinct()) {
            return call;
        }
        requireBuiltinAggregate(call);
        if (owner.isSplit()) {
            // State layout has already been chosen. Only native tagging is allowed here.
            return enableNativeDistinct(call);
        }
        switch (call.getFnName().toLowerCase(Locale.ROOT)) {
            case FunctionSet.COUNT:
                return requireBinding(buildMultiCountDistinct(call), call);
            case FunctionSet.SUM:
                return buildMultiSumDistinct(call);
            case FunctionSet.ARRAY_AGG:
                return rewriteArrayAggForExecution(call);
            case FunctionSet.GROUP_CONCAT:
                return enableNativeDistinct(call);
            default:
                throw unresolved(call);
        }
    }

    /** Rank pre-aggregation can only split DISTINCT when its selected implementation preserves the values. */
    public static boolean canSplitWindowAggregate(CallOperator call) {
        return !call.isDistinct() || supportsNativeDistinct(call.getFunction()) || isDedicatedArrayDistinct(call);
    }

    public static CallOperator rewriteForExecution(CallOperator call, PhysicalWindowOperator owner) {
        if (!call.isDistinct()) {
            return call;
        }
        if (isDedicatedArrayDistinct(call)) {
            return withoutDistinct(call, call.getFunction());
        }
        if (!supportsNativeDistinct(call.getFunction())) {
            throw new StarRocksPlannerException(ErrorType.USER_ERROR,
                    "Unsupported DISTINCT window aggregate: %s", call);
        }
        if (owner.isInputIsBinary()) {
            // The Top-N has already selected the intermediate state implementation.
            return enableNativeDistinct(call);
        }
        return rewriteArrayAggForExecution(call);
    }

    public static CallOperator rewriteForExecution(ColumnRefOperator output, PhysicalTopNOperator owner) {
        // Resolve the call through its owner rather than scanning all calls to check membership.
        CallOperator call = owner.getPreAggCall() == null ? null : owner.getPreAggCall().get(output);
        Preconditions.checkArgument(call != null, "Column is not a Top-N aggregate output: %s", output);
        if (!call.isDistinct()) {
            return call;
        }
        // Embedded calls produce the state consumed by a binary-input window; do not rebind one phase.
        return isDedicatedArrayDistinct(call) ? withoutDistinct(call, call.getFunction()) : enableNativeDistinct(call);
    }

    private static boolean isDedicatedArrayDistinct(CallOperator call) {
        return call.getFunction() instanceof AggregateFunction &&
                call.getFunction().getBinaryType() == TFunctionBinaryType.BUILTIN &&
                FunctionSet.ARRAY_AGG_DISTINCT.equalsIgnoreCase(call.getFunction().functionName());
    }

    private static CallOperator rewriteArrayAggForExecution(CallOperator source) {
        CallOperator binding = tryRewriteArrayAggDistinct(source);
        if (binding == null) {
            // Ordered input and types without a compatible dedicated kernel use native DISTINCT.
            return enableNativeDistinct(source);
        }
        // The old aggregate fragment fallback normalized return metadata to the analyzed function type.
        // Do this only after compatibility has been checked, so TIME's incompatible binding is rejected.
        AggregateFunction function = (AggregateFunction) binding.getFunction().copy();
        function.setRetType(source.getFunction().getReturnType());
        CallOperator result = new CallOperator(binding.getFnName(), source.getType(), binding.getChildren(), function,
                false, source.isRemovedDistinct());
        result.setIgnoreNulls(source.getIgnoreNulls());
        return result;
    }

    private static CallOperator enableNativeDistinct(CallOperator call) {
        requireBuiltinAggregate(call);
        if (!supportsNativeDistinct(call.getFunction())) {
            throw unresolved(call);
        }
        AggregateFunction function = (AggregateFunction) call.getFunction().copy();
        function.setIsDistinct(true);
        return withoutDistinct(call, function);
    }

    /** Whether the resolved builtin function implements the backend DISTINCT flag. */
    public static boolean supportsNativeDistinct(Function function) {
        if (!(function instanceof AggregateFunction) || function.getBinaryType() != TFunctionBinaryType.BUILTIN) {
            return false;
        }
        return switch (function.functionName().toLowerCase(Locale.ROOT)) {
            case FunctionSet.ARRAY_AGG, FunctionSet.GROUP_CONCAT -> true;
            default -> false;
        };
    }

    private static void requireBuiltinAggregate(CallOperator call) {
        if (!(call.getFunction() instanceof AggregateFunction) ||
                call.getFunction().getBinaryType() != TFunctionBinaryType.BUILTIN) {
            throw unresolved(call);
        }
    }

    private static CallOperator withoutDistinct(CallOperator call, Function function) {
        CallOperator result = new CallOperator(call.getFnName(), call.getType(), call.getChildren(), function,
                false, call.isRemovedDistinct());
        result.setIgnoreNulls(call.getIgnoreNulls());
        return result;
    }

    private static CallOperator requireBinding(CallOperator result, CallOperator original) {
        if (result == null) {
            throw unresolved(original);
        }
        result.setIgnoreNulls(original.getIgnoreNulls());
        return result;
    }

    private static StarRocksPlannerException unresolved(CallOperator call) {
        return new StarRocksPlannerException(ErrorType.INTERNAL_ERROR, "Unresolved DISTINCT aggregate: %s", call);
    }
}
