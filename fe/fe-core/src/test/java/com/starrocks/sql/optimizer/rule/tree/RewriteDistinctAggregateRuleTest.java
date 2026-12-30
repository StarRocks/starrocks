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

import com.starrocks.catalog.AggregateFunction;
import com.starrocks.catalog.ArrayType;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.MapType;
import com.starrocks.catalog.ScalarType;
import com.starrocks.catalog.StructType;
import com.starrocks.catalog.Type;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.operator.AggType;
import com.starrocks.sql.optimizer.operator.physical.PhysicalHashAggregateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.rewrite.AggregateDistinctUtils;
import com.starrocks.thrift.TFunctionBinaryType;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class RewriteDistinctAggregateRuleTest {
    private final Type decimal = ScalarType.createDecimalV3NarrowestType(18, 2);
    private final Type resultType = new ArrayType(decimal);
    private final Type intermediateType = new StructType(List.of(resultType));
    private final ColumnRefOperator output = new ColumnRefOperator(10, resultType, "array", true);

    private AggregateFunction arrayFunction() {
        return AggregateFunction.createBuiltin(FunctionSet.ARRAY_AGG, List.of(decimal), resultType,
                intermediateType, false, true, false);
    }

    private PhysicalHashAggregateOperator owner(AggType type, boolean split, CallOperator call) {
        return new PhysicalHashAggregateOperator(type, List.of(), List.of(), Map.of(output, call),
                split, -1, null, null);
    }

    @Test
    public void testLiteralCountTupleKeepsNullExclusionWithOneStateInput() {
        AggregateFunction function = AggregateFunction.createBuiltin(FunctionSet.COUNT, List.of(Type.BIGINT),
                Type.BIGINT, Type.BIGINT, false, true, false);
        for (boolean hasNull : new boolean[] {false, true}) {
            CallOperator tuple = new CallOperator(FunctionSet.COUNT, Type.BIGINT,
                    List.of(ConstantOperator.createBigint(1), hasNull ? ConstantOperator.createNull(Type.BIGINT) :
                            ConstantOperator.createBigint(2)), function, true);
            CallOperator lowered = AggregateDistinctUtils.buildMultiCountDistinct(tuple);
            assertEquals(FunctionSet.MULTI_DISTINCT_COUNT, lowered.getFnName());
            assertEquals(1, lowered.getChildren().size());
            assertEquals(hasNull, ((ConstantOperator) lowered.getChild(0)).isNull());
            assertFalse(lowered.isDistinct());
            assertEquals(2, tuple.getChildren().size());
        }
    }

    @Test
    public void testNativeLoweringPreservesBothStateLayoutsAndIsIdempotent() {
        AggregateFunction function = arrayFunction();
        CallOperator update = new CallOperator(FunctionSet.ARRAY_AGG, intermediateType,
                List.of(ConstantOperator.createDecimal(new BigDecimal("7.00"), decimal)), function, true, true);
        update.setIgnoreNulls(true);
        CallOperator merge = new CallOperator(FunctionSet.ARRAY_AGG, resultType,
                List.of(new ColumnRefOperator(output.getId(), intermediateType, "array", true)), function, true);
        PhysicalHashAggregateOperator updateOwner = owner(AggType.LOCAL, true, update);
        PhysicalHashAggregateOperator mergeOwner = owner(AggType.GLOBAL, true, merge);
        OptExpression root = OptExpression.create(mergeOwner, OptExpression.create(updateOwner));

        RewriteDistinctAggregateRule rule = new RewriteDistinctAggregateRule();
        assertSame(root, rule.rewrite(root, null));
        CallOperator rewrittenUpdate = updateOwner.getAggregations().get(output);
        CallOperator rewrittenMerge = mergeOwner.getAggregations().get(output);
        for (CallOperator rewritten : List.of(rewrittenUpdate, rewrittenMerge)) {
            assertFalse(rewritten.isDistinct());
            assertTrue(((AggregateFunction) rewritten.getFunction()).isDistinct());
            assertNotSame(function, rewritten.getFunction());
            assertEquals(intermediateType, ((AggregateFunction) rewritten.getFunction()).getIntermediateType());
            assertEquals(resultType, rewritten.getFunction().getReturnType());
        }
        assertEquals(intermediateType, rewrittenUpdate.getType());
        assertEquals(resultType, rewrittenMerge.getType());
        assertEquals(intermediateType, rewrittenMerge.getChild(0).getType());
        assertTrue(rewrittenUpdate.isRemovedDistinct());
        assertFalse(rewrittenMerge.isRemovedDistinct());
        assertTrue(rewrittenUpdate.getIgnoreNulls());
        assertFalse(function.isDistinct());
        assertTrue(update.isDistinct());
        Map<ColumnRefOperator, CallOperator> updateCalls = updateOwner.getAggregations();
        rule.rewrite(root, null);
        assertSame(updateCalls, updateOwner.getAggregations());
        assertSame(rewrittenMerge, mergeOwner.getAggregations().get(output));
    }

    @Test
    public void testMultipleArraysRewriteOnlyDistinctCalls() {
        AggregateFunction function = arrayFunction();
        ColumnRefOperator secondOutput = new ColumnRefOperator(11, resultType, "second array", true);
        ColumnRefOperator ordinaryOutput = new ColumnRefOperator(12, resultType, "ordinary array", true);
        CallOperator first = new CallOperator(FunctionSet.ARRAY_AGG, resultType,
                List.of(ConstantOperator.createDecimal(new BigDecimal("7.00"), decimal)), function, true);
        CallOperator second = new CallOperator(FunctionSet.ARRAY_AGG, resultType,
                List.of(ConstantOperator.createDecimal(new BigDecimal("8.00"), decimal)), function, true);
        CallOperator ordinary = new CallOperator(FunctionSet.ARRAY_AGG, resultType,
                List.of(ConstantOperator.createDecimal(new BigDecimal("9.00"), decimal)), function);
        PhysicalHashAggregateOperator aggregate = new PhysicalHashAggregateOperator(AggType.GLOBAL, List.of(), List.of(),
                Map.of(output, first, secondOutput, second, ordinaryOutput, ordinary), false, -1, null, null);
        OptExpression root = OptExpression.create(aggregate);
        RewriteDistinctAggregateRule rule = new RewriteDistinctAggregateRule();
        assertSame(root, rule.rewrite(root, null));
        for (ColumnRefOperator column : List.of(output, secondOutput)) {
            CallOperator lowered = aggregate.getAggregations().get(column);
            assertEquals(FunctionSet.ARRAY_AGG_DISTINCT, lowered.getFnName());
            assertFalse(lowered.isDistinct());
            assertFalse(lowered.getFunction().toThrift().getAggregate_fn().isIs_distinct());
            assertNotSame(function, lowered.getFunction());
            assertEquals(resultType, lowered.getType());
            assertEquals(resultType, lowered.getFunction().getReturnType());
            assertEquals(resultType, ((AggregateFunction) lowered.getFunction()).getIntermediateTypeOrReturnType());
        }
        assertSame(ordinary, aggregate.getAggregations().get(ordinaryOutput));
        assertFalse(function.isDistinct());
        assertTrue(first.isDistinct());
        assertTrue(second.isDistinct());
        Map<ColumnRefOperator, CallOperator> calls = aggregate.getAggregations();
        assertSame(root, rule.rewrite(root, null));
        assertSame(calls, aggregate.getAggregations());
    }

    @Test
    public void testCannotChangeAnAlreadySplitCountState() {
        AggregateFunction function = AggregateFunction.createBuiltin(FunctionSet.COUNT, List.of(decimal),
                Type.BIGINT, Type.BIGINT, false, true, false);
        CallOperator call = new CallOperator(FunctionSet.COUNT, Type.BIGINT,
                List.of(new ColumnRefOperator(1, Type.BIGINT, "count state", false)), function, true);
        StarRocksPlannerException error = assertThrows(StarRocksPlannerException.class,
                () -> AggregateDistinctUtils.rewriteForExecution(call, owner(AggType.GLOBAL, true, call)));
        assertTrue(error.getMessage().contains("Unresolved DISTINCT aggregate"));
    }

    @Test
    public void testNativeFlagCannotBeAppliedToUserFunction() {
        AggregateFunction function = arrayFunction();
        function.setBinaryType(TFunctionBinaryType.SRJAR);
        CallOperator call = new CallOperator(FunctionSet.ARRAY_AGG, resultType,
                List.of(new ColumnRefOperator(1, decimal, "x", true)), function, true);
        assertThrows(StarRocksPlannerException.class,
                () -> AggregateDistinctUtils.rewriteForExecution(call, owner(AggType.LOCAL, true, call)));
        assertThrows(StarRocksPlannerException.class,
                () -> AggregateDistinctUtils.rewriteForExecution(call, owner(AggType.GLOBAL, false, call)));
        assertNull(AggregateDistinctUtils.tryRewriteArrayAggDistinct(call));
    }

    @Test
    public void testNativeFallbackPreservesEachSupportedBinding() {
        for (Type input : List.of(Type.JSON, Type.VARBINARY, new ArrayType(Type.INT),
                new MapType(Type.INT, Type.VARBINARY),
                new StructType(List.of(new ArrayType(Type.JSON))))) {
            Type result = new ArrayType(input);
            Type state = new StructType(List.of(result));
            AggregateFunction function = AggregateFunction.createBuiltin(FunctionSet.ARRAY_AGG, List.of(input),
                    result, state, false, true, false);
            CallOperator first = new CallOperator(FunctionSet.ARRAY_AGG, result,
                    List.of(new ColumnRefOperator(1, input, "x", true)), function, true);
            CallOperator second = new CallOperator(FunctionSet.ARRAY_AGG, result,
                    List.of(new ColumnRefOperator(2, input, "y", true)), function, true);
            for (Map<ColumnRefOperator, CallOperator> calls : List.of(Map.of(output, first),
                    Map.of(output, first, new ColumnRefOperator(11, result, "second", true), second))) {
                PhysicalHashAggregateOperator aggregate = new PhysicalHashAggregateOperator(AggType.GLOBAL,
                        List.of(), List.of(), calls, false, -1, null, null);
                new RewriteDistinctAggregateRule().rewrite(OptExpression.create(aggregate), null);
                aggregate.getAggregations().values().forEach(call -> {
                    assertEquals(FunctionSet.ARRAY_AGG, call.getFnName());
                    assertFalse(call.isDistinct());
                    assertTrue(((AggregateFunction) call.getFunction()).isDistinct());
                    assertEquals(input, call.getFunction().getArgs()[0]);
                    assertEquals(result, call.getFunction().getReturnType());
                    assertEquals(state, ((AggregateFunction) call.getFunction()).getIntermediateType());
                });
            }
            assertFalse(function.isDistinct());
        }
    }

    @Test
    public void testNativeFallbackPreservesExistingTypeAcceptance() {
        for (Type input : List.of(Type.BITMAP, Type.VARBINARY, new ArrayType(Type.BITMAP),
                new MapType(Type.INT, new ArrayType(Type.VARBINARY)),
                new StructType(List.of(new ArrayType(Type.BITMAP))))) {
            Type result = new ArrayType(input);
            AggregateFunction function = AggregateFunction.createBuiltin(FunctionSet.ARRAY_AGG, List.of(input),
                    result, new StructType(List.of(result)), false, true, false);
            CallOperator call = new CallOperator(FunctionSet.ARRAY_AGG, result,
                    List.of(new ColumnRefOperator(1, input, "x", true)), function, true);
            for (boolean split : new boolean[] {false, true}) {
                CallOperator lowered = AggregateDistinctUtils.rewriteForExecution(call, owner(AggType.GLOBAL, split, call));
                assertEquals(FunctionSet.ARRAY_AGG, lowered.getFnName());
                assertFalse(lowered.isDistinct());
                assertTrue(((AggregateFunction) lowered.getFunction()).isDistinct());
                assertEquals(input, lowered.getFunction().getArgs()[0]);
                assertEquals(result, lowered.getType());
            }
        }
    }

    @Test
    public void testOptionalDedicatedArrayBindingDeclinesOrderedInput() {
        AggregateFunction function = arrayFunction();
        function.setArgsType(new Type[] {decimal, Type.INT});
        function.setIsAscOrder(List.of(true));
        CallOperator call = new CallOperator(FunctionSet.ARRAY_AGG, resultType,
                List.of(new ColumnRefOperator(1, decimal, "x", true), ConstantOperator.createInt(1)), function, true);
        assertNull(AggregateDistinctUtils.tryRewriteArrayAggDistinct(call));
    }

}
