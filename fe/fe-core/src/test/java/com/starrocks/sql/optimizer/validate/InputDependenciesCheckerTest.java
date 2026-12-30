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

import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.operator.AggType;
import com.starrocks.sql.optimizer.operator.Operator;
import com.starrocks.sql.optimizer.operator.Projection;
import com.starrocks.sql.optimizer.operator.logical.LogicalAggregationOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalValuesOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalHashAggregateOperator;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.type.IntegerType;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class InputDependenciesCheckerTest {
    // The input outputs k and v. The aggregation groups by k and outputs k and cnt.
    private static final ColumnRefOperator K = column(1, "k");
    private static final ColumnRefOperator V = column(2, "v");
    private static final ColumnRefOperator CNT = column(3, "cnt");
    private static final ColumnRefOperator A = column(4, "a");
    private static final ColumnRefOperator B = column(5, "b");

    private static ColumnRefOperator column(int id, String name) {
        return new ColumnRefOperator(id, IntegerType.BIGINT, name, true);
    }

    private static ScalarOperator plusOne(ScalarOperator arg) {
        return new CallOperator("add", IntegerType.BIGINT, List.of(arg, ConstantOperator.createBigint(1)));
    }

    private static ScalarOperator positive(ScalarOperator arg) {
        return new BinaryPredicateOperator(BinaryType.GT, arg, ConstantOperator.createBigint(0));
    }

    private static Map<ColumnRefOperator, CallOperator> count() {
        return Map.of(CNT, new CallOperator("count", IntegerType.BIGINT, List.of(V)));
    }

    private static Operator logicalAgg(ScalarOperator having, Map<ColumnRefOperator, ScalarOperator> havingCommon,
                                       Projection projection) {
        LogicalAggregationOperator agg = new LogicalAggregationOperator(AggType.GLOBAL, List.of(K), List.of(K), count(),
                false, Operator.DEFAULT_LIMIT, having);
        agg.setPredicateCommonOperators(havingCommon);
        agg.setProjection(projection);
        return agg;
    }

    private static Operator physicalAgg(ScalarOperator having, Map<ColumnRefOperator, ScalarOperator> havingCommon,
                                        Projection projection) {
        PhysicalHashAggregateOperator agg = new PhysicalHashAggregateOperator(AggType.GLOBAL, List.of(K), List.of(K),
                count(), false, Operator.DEFAULT_LIMIT, having, projection);
        agg.setPredicateCommonOperators(havingCommon);
        return agg;
    }

    private static void validate(Operator agg) {
        OptExpression input = OptExpression.create(new LogicalValuesOperator(List.of(K, V)));
        InputDependenciesChecker.getInstance().validate(OptExpression.create(agg, input), null);
    }

    private static void assertValid(ScalarOperator having, Map<ColumnRefOperator, ScalarOperator> havingCommon,
                                    Projection projection) {
        assertDoesNotThrow(() -> validate(logicalAgg(having, havingCommon, projection)));
        assertDoesNotThrow(() -> validate(physicalAgg(having, havingCommon, projection)));
    }

    private static void assertInvalid(String missed, ScalarOperator having,
                                      Map<ColumnRefOperator, ScalarOperator> havingCommon, Projection projection) {
        for (Operator agg : List.of(logicalAgg(having, havingCommon, projection),
                physicalAgg(having, havingCommon, projection))) {
            StarRocksPlannerException e = assertThrows(StarRocksPlannerException.class, () -> validate(agg));
            assertTrue(e.getMessage().contains("required cols " + missed + " cannot obtain"), e.getMessage());
        }
    }

    @Test
    void projectionReadsOperatorOutput() {
        assertValid(null, null, new Projection(Map.of(K, K, A, plusOne(CNT))));
    }

    @Test
    void projectionReadsCommonSubExpression() {
        assertValid(null, null, new Projection(Map.of(A, plusOne(B)), Map.of(B, plusOne(CNT))));
    }

    @Test
    void projectionPassesThroughMissingColumn() {
        assertInvalid("{2}", null, null, new Projection(Map.of(K, K, V, V)));
    }

    @Test
    void projectionReadsItsOwnOutput() {
        assertInvalid("{5}", null, null, new Projection(Map.of(A, plusOne(B), B, plusOne(CNT))));
    }

    @Test
    void havingReadsAggregateOutput() {
        assertValid(positive(CNT), null, null);
        assertValid(positive(K), null, null);
        assertValid(positive(B), Map.of(B, plusOne(CNT)), null);
    }

    @Test
    void havingReadsInputColumn() {
        assertInvalid("{2}", positive(V), null, null);
        assertInvalid("{2}", positive(B), Map.of(B, plusOne(V)), null);
    }
}
