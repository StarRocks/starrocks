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

package com.starrocks.sql.optimizer.validate;

import com.starrocks.catalog.AggregateFunction;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.operator.AggType;
import com.starrocks.sql.optimizer.operator.physical.PhysicalHashAggregateOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalWindowOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.thrift.TFunctionBinaryType;
import com.starrocks.type.ArrayType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.StructType;
import com.starrocks.type.Type;
import com.starrocks.type.VarcharType;
import com.starrocks.type.VariantType;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DistinctAggregateValidatorTest {
    private void validate(OptExpression root) {
        DistinctAggregateValidator.getInstance().validate(root, null);
    }

    private CallOperator call(String name, boolean optimizerDistinct, boolean backendDistinct) {
        Type input = FunctionSet.GROUP_CONCAT.equals(name) ? VarcharType.VARCHAR : IntegerType.INT;
        Type result = name.startsWith(FunctionSet.ARRAY_AGG) ? new ArrayType(input) :
                FunctionSet.GROUP_CONCAT.equals(name) ? VarcharType.VARCHAR : IntegerType.BIGINT;
        Type state = FunctionSet.ARRAY_AGG.equals(name) || FunctionSet.GROUP_CONCAT.equals(name) ?
                new StructType(List.of(new ArrayType(input))) : result;
        AggregateFunction function = AggregateFunction.createBuiltin(name, List.of(input), result, state,
                false, true, false);
        function.setIsDistinct(backendDistinct);
        return new CallOperator(name, result, List.of(new ColumnRefOperator(1, input, "x", true)),
                function, optimizerDistinct);
    }

    private OptExpression aggregate(CallOperator call, OptExpression... inputs) {
        ColumnRefOperator output = new ColumnRefOperator(10, call.getType(), "result", true);
        PhysicalHashAggregateOperator aggregate = new PhysicalHashAggregateOperator(AggType.GLOBAL,
                List.of(), List.of(), Map.of(output, call), false, -1, null, null);
        return OptExpression.create(aggregate, inputs);
    }

    @Test
    void rejectPendingOptimizerDistinctEvenWithNativeFlag() {
        for (String name : List.of(FunctionSet.COUNT, FunctionSet.ARRAY_AGG)) {
            CallOperator call = call(name, true, FunctionSet.ARRAY_AGG.equals(name));
            StarRocksPlannerException error = assertThrows(StarRocksPlannerException.class,
                    () -> validate(aggregate(call)));
            assertTrue(error.getMessage().contains("optimizer DISTINCT remains"));
        }
    }

    @Test
    void rejectNativeFlagOnFunctionsWithoutSupport() {
        for (String name : List.of(FunctionSet.COUNT, FunctionSet.SUM, FunctionSet.AVG, FunctionSet.ARRAY_AGG_DISTINCT)) {
            StarRocksPlannerException error = assertThrows(StarRocksPlannerException.class,
                    () -> validate(aggregate(call(name, false, true))));
            assertTrue(error.getMessage().contains("backend DISTINCT is unsupported"));
        }
    }

    @Test
    void rejectUserFunctionAndUnsupportedResolvedFunction() {
        CallOperator user = call(FunctionSet.ARRAY_AGG, false, true);
        user.getFunction().setBinaryType(TFunctionBinaryType.SRJAR);
        assertThrows(StarRocksPlannerException.class, () -> validate(aggregate(user)));

        CallOperator count = call(FunctionSet.COUNT, false, true);
        CallOperator mismatched = new CallOperator(FunctionSet.ARRAY_AGG, count.getType(), count.getChildren(),
                count.getFunction());
        assertThrows(StarRocksPlannerException.class, () -> validate(aggregate(mismatched)));
    }

    @Test
    void acceptNativeArrayWithoutAddingInputTypeRestrictions() {
        Type input = new ArrayType(VariantType.VARIANT);
        Type result = new ArrayType(input);
        AggregateFunction function = AggregateFunction.createBuiltin(FunctionSet.ARRAY_AGG, List.of(input),
                result, new StructType(List.of(result)), false, true, false);
        function.setIsDistinct(true);
        CallOperator call = new CallOperator(FunctionSet.ARRAY_AGG, result,
                List.of(new ColumnRefOperator(1, input, "x", true)), function);
        assertDoesNotThrow(() -> validate(aggregate(call)));
        CallOperator alias = new CallOperator("array_agg_alias", result, call.getChildren(), function);
        assertDoesNotThrow(() -> validate(aggregate(alias)));
    }

    @Test
    void acceptNativeUpdateAndMergeUsingOriginalArgumentType() {
        Type result = new ArrayType(IntegerType.INT);
        Type state = new StructType(List.of(result));
        AggregateFunction function = AggregateFunction.createBuiltin(FunctionSet.ARRAY_AGG, List.of(IntegerType.INT),
                result, state, false, true, false);
        function.setIsDistinct(true);
        ColumnRefOperator output = new ColumnRefOperator(10, result, "result", true);
        CallOperator update = new CallOperator(FunctionSet.ARRAY_AGG, state,
                List.of(new ColumnRefOperator(1, IntegerType.INT, "x", true)), function);
        CallOperator merge = new CallOperator(FunctionSet.ARRAY_AGG, result,
                List.of(new ColumnRefOperator(10, state, "state", true)), function);
        PhysicalHashAggregateOperator local = new PhysicalHashAggregateOperator(AggType.LOCAL,
                List.of(), List.of(), Map.of(output, update), true, -1, null, null);
        PhysicalHashAggregateOperator global = new PhysicalHashAggregateOperator(AggType.GLOBAL,
                List.of(), List.of(), Map.of(output, merge), true, -1, null, null);
        assertDoesNotThrow(() -> validate(
                OptExpression.create(global, OptExpression.create(local))));
    }

    @Test
    void acceptSupportedNativeAndOrdinaryDedicatedFunctions() {
        for (String name : List.of(FunctionSet.ARRAY_AGG, FunctionSet.GROUP_CONCAT)) {
            assertDoesNotThrow(() -> validate(aggregate(call(name, false, true))));
        }
        for (String name : List.of(FunctionSet.COUNT, FunctionSet.SUM, FunctionSet.ARRAY_AGG_DISTINCT)) {
            assertDoesNotThrow(() -> validate(aggregate(call(name, false, false))));
        }
    }

    @Test
    void checkHashAggregatesBeneathWindows() {
        CallOperator windowCall = call(FunctionSet.ARRAY_AGG, false, true);
        ColumnRefOperator output = new ColumnRefOperator(20, windowCall.getType(), "window", true);
        PhysicalWindowOperator window = new PhysicalWindowOperator(Map.of(output, windowCall), List.of(), List.of(),
                null, List.of(), false, false, null, List.of(), false, false, -1, null, null);
        OptExpression child = aggregate(call(FunctionSet.SUM, false, true));
        OptExpression root = OptExpression.create(window, aggregate(call(FunctionSet.COUNT, false, false), child));
        assertThrows(StarRocksPlannerException.class, () -> validate(root));
        assertDoesNotThrow(() -> validate(
                OptExpression.create(window, aggregate(call(FunctionSet.COUNT, false, false)))));
    }

    @Test
    void rejectPendingOptimizerDistinctOnWindows() {
        CallOperator windowCall = call(FunctionSet.ARRAY_AGG, true, false);
        ColumnRefOperator output = new ColumnRefOperator(20, windowCall.getType(), "window", true);
        PhysicalWindowOperator window = new PhysicalWindowOperator(Map.of(output, windowCall), List.of(), List.of(),
                null, List.of(), false, false, null, List.of(), false, false, -1, null, null);
        StarRocksPlannerException error = assertThrows(StarRocksPlannerException.class, () -> validate(
                OptExpression.create(window, aggregate(call(FunctionSet.COUNT, false, false)))));
        assertTrue(error.getMessage().contains("optimizer DISTINCT remains on window"));
    }

    @Test
    void respectPlanValidationSetting() {
        ConnectContext context = new ConnectContext();
        context.setThreadLocalInfo();
        try {
            PlanValidator validator = new PlanValidator();
            validator.enableAllCheckers();
            OptExpression invalid = aggregate(call(FunctionSet.COUNT, false, true));
            context.getSessionVariable().setEnablePlanValidation(false);
            assertDoesNotThrow(() -> validator.validatePlan(invalid, null));
            context.getSessionVariable().setEnablePlanValidation(true);
            StarRocksPlannerException error = assertThrows(StarRocksPlannerException.class,
                    () -> validator.validatePlan(invalid, null));
            assertTrue(error.getMessage().contains("backend DISTINCT is unsupported"));
        } finally {
            ConnectContext.remove();
        }
    }
}
