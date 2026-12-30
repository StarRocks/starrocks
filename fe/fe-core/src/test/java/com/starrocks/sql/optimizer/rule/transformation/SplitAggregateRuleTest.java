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

import com.starrocks.catalog.AggregateFunction;
import com.starrocks.catalog.ArrayType;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.ScalarType;
import com.starrocks.catalog.StructType;
import com.starrocks.catalog.Type;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class SplitAggregateRuleTest {
    private final Type decimal = ScalarType.createDecimalV3NarrowestType(18, 2);
    private final Type resultType = new ArrayType(decimal);
    private final Type intermediateType = new StructType(List.of(resultType));
    private final ColumnRefOperator output = new ColumnRefOperator(10, resultType, "array", true);

    private AggregateFunction arrayFunction() {
        return AggregateFunction.createBuiltin(FunctionSet.ARRAY_AGG, List.of(decimal), resultType,
                intermediateType, false, true, false);
    }

    @Test
    public void testBothPhasesPreservePendingDistinctAndConcreteTypes() {
        AggregateFunction function = arrayFunction();
        CallOperator original = new CallOperator(FunctionSet.ARRAY_AGG, resultType,
                List.of(ConstantOperator.createDecimal(new BigDecimal("7.00"), decimal)), function, true);
        SplitAggregateRule.AggregationStages stages =
                SplitTwoPhaseAggRule.getInstance().prepareAggregationStages(Map.of(output, original));

        // Preparing snapshots the definition; a later mutation of the original function cannot alter either phase.
        function.setIsDistinct(true);
        CallOperator update = stages.updateAggregations().get(output);
        CallOperator merge = stages.mergeAggregations().get(output);
        assertTrue(update.isDistinct());
        assertTrue(merge.isDistinct());
        assertEquals(intermediateType, update.getType());
        assertEquals(resultType, merge.getType());
        assertEquals(intermediateType, merge.getChild(0).getType());
        assertEquals(output.getId(), ((ColumnRefOperator) merge.getChild(0)).getId());
        assertNotSame(function, merge.getFunction());
        assertFalse(merge.getFunction().toThrift().getAggregate_fn().isIs_distinct());
    }

    @Test
    public void testConsumedDistinctPreservesNativeFinalizationAndPhaseRoles() {
        AggregateFunction function = arrayFunction();
        function.setIsDistinct(true);
        function.setArgsType(new Type[] {decimal, decimal});
        function.setIntermediateType(new StructType(List.of(resultType, resultType)));
        function.setIsAscOrder(List.of(true));
        function.setNullsFirst(List.of(false));
        CallOperator consumed = new CallOperator(FunctionSet.ARRAY_AGG, resultType,
                List.of(ConstantOperator.createDecimal(new BigDecimal("7.00"), decimal),
                        ConstantOperator.createDecimal(new BigDecimal("1.00"), decimal)), function, false, true);
        consumed.setIgnoreNulls(true);
        SplitAggregateRule.AggregationStages stages =
                SplitTwoPhaseAggRule.getInstance().prepareAggregationStages(Map.of(output, consumed));

        CallOperator update = stages.updateAggregations().get(output);
        CallOperator merge = stages.mergeAggregations().get(output);
        assertFalse(update.isDistinct());
        assertFalse(merge.isDistinct());
        assertTrue(update.isRemovedDistinct());
        assertFalse(merge.isRemovedDistinct());
        assertTrue(merge.getIgnoreNulls());
        assertTrue(merge.getFunction().toThrift().getAggregate_fn().isIs_distinct());
        assertEquals(List.of(true), ((AggregateFunction) merge.getFunction()).getIsAscOrder());
        assertEquals(List.of(false), ((AggregateFunction) merge.getFunction()).getNullsFirst());
    }
}
