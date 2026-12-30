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

import com.starrocks.catalog.Column;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.PaimonTable;
import com.starrocks.common.VectorIndexParams;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.base.Ordering;
import com.starrocks.sql.optimizer.operator.Projection;
import com.starrocks.sql.optimizer.operator.logical.LogicalPaimonScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalTopNOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalPaimonScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.ArrayOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.task.TaskContext;
import com.starrocks.type.ArrayType;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.TypeFactory;
import com.starrocks.type.VarcharType;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class RewriteToPaimonVectorPlanRuleTest {
    private final ArrayType vectorType = new ArrayType(FloatType.FLOAT);
    private final ColumnRefOperator vectorColumn = new ColumnRefOperator(1, vectorType, "vec", false);
    private final ColumnRefOperator outputScore = new ColumnRefOperator(2, FloatType.FLOAT, "score", false);
    private final ArrayOperator vector = new ArrayOperator(vectorType, false,
            List.of(ConstantOperator.createFloat(1), ConstantOperator.createFloat(2)));
    private final RewriteToPaimonVectorPlanRule rule = new RewriteToPaimonVectorPlanRule();

    private OptExpression input(String function, boolean ascending, long limit, long offset, boolean filtered) {
        Column column = new Column("embedding", vectorType);
        var scan = new LogicalPaimonScanOperator(mock(PaimonTable.class), Map.of(vectorColumn, column),
                Map.of(column, vectorColumn), -1L, filtered ? ConstantOperator.createBoolean(true) : null);
        scan.setProjection(new Projection(Map.of(outputScore,
                new CallOperator(function, FloatType.FLOAT, List.of(vectorColumn, vector)))));
        var topN = new LogicalTopNOperator(List.of(new Ordering(outputScore, ascending, ascending)), limit, offset);
        return OptExpression.create(topN, OptExpression.create(scan));
    }

    @Test
    void rejectsUnevaluatedArrayElementsAndCasts() {
        var cosine = new CallOperator("cos", FloatType.DOUBLE, List.of(ConstantOperator.createDouble(0)));
        for (ScalarOperator literal : List.of(
                new ArrayOperator(vectorType, false, List.of(cosine, cosine)),
                new CastOperator(vectorType, new ArrayOperator(new ArrayType(FloatType.DOUBLE), false,
                        List.of(cosine, cosine))),
                new ArrayOperator(vectorType, true, List.of(ConstantOperator.createNull(FloatType.FLOAT))),
                new CastOperator(vectorType, ConstantOperator.createVarchar("[]")),
                new CastOperator(vectorType, ConstantOperator.createVarchar("[1, NaN]")),
                new CastOperator(vectorType, ConstantOperator.createVarchar("[1, 2,]")),
                new CastOperator(vectorType, ConstantOperator.createVarchar("not-an-array")),
                new ArrayOperator(vectorType, false, List.of(new CastOperator(FloatType.FLOAT,
                        ConstantOperator.createVarchar("1.0")))),
                new CastOperator(vectorType, new ArrayOperator(new ArrayType(VarcharType.VARCHAR), false,
                        List.of(ConstantOperator.createVarchar("1.0")))),
                new CastOperator(vectorType, new ArrayOperator(new ArrayType(FloatType.DOUBLE), false,
                        List.of(ConstantOperator.createDouble(1e100), ConstantOperator.createDouble(1.0)))),
                new ArrayOperator(vectorType, false, List.of(new CastOperator(FloatType.FLOAT,
                        ConstantOperator.createDouble(-1e100)), ConstantOperator.createFloat(1.0F))))) {
            var original = input(FunctionSet.APPROX_L2_DISTANCE, true, 1, 0, false);
            LogicalPaimonScanOperator scan = original.inputAt(0).getOp().cast();
            scan.setProjection(new Projection(Map.of(outputScore,
                    new CallOperator(FunctionSet.APPROX_L2_DISTANCE, FloatType.FLOAT, List.of(vectorColumn, literal)))));
            assertTrue(rule.transform(original, context("auto")).isEmpty(), literal.toString());
            assertNull(scan.getVectorSearchQuery());
        }
    }

    @Test
    void acceptsUncastNumericArrayLiteralsAndNumericElementCasts() {
        var decimalType = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL32, 4, 1);
        for (ScalarOperator literal : List.of(
                new CastOperator(vectorType, new ArrayOperator(new ArrayType(FloatType.DOUBLE), false,
                        List.of(ConstantOperator.createDouble(1.0), ConstantOperator.createDouble(-2.5)))),
                new CastOperator(vectorType, new ArrayOperator(new ArrayType(decimalType), false,
                        List.of(new CastOperator(decimalType, ConstantOperator.createInt(1)),
                                ConstantOperator.createDecimal(new BigDecimal("-2.5"), decimalType)))),
                new ArrayOperator(vectorType, false, List.of(
                        new CastOperator(FloatType.FLOAT, ConstantOperator.createInt(1)),
                        new CastOperator(FloatType.FLOAT, ConstantOperator.createDouble(-2.5)))),
                new CastOperator(vectorType, new ArrayOperator(new ArrayType(IntegerType.INT), false,
                        List.of(ConstantOperator.createInt(1), ConstantOperator.createInt(-2)))),
                new CastOperator(vectorType, ConstantOperator.createVarchar("[1.0, -2.5]")))) {
            var original = input(FunctionSet.APPROX_L2_DISTANCE, true, 2, 0, false);
            LogicalPaimonScanOperator scan = original.inputAt(0).getOp().cast();
            scan.setProjection(new Projection(Map.of(outputScore,
                    new CallOperator(FunctionSet.APPROX_L2_DISTANCE, FloatType.FLOAT, List.of(vectorColumn, literal)))));
            var rewritten = rule.transform(original, context("auto"));
            assertEquals(1, rewritten.size(), literal.toString());
            LogicalPaimonScanOperator candidate = rewritten.get(0).inputAt(0).getOp().cast();
            assertEquals(2, candidate.getVectorSearchQuery().queryVector().size());
            assertEquals(1.0F, candidate.getVectorSearchQuery().queryVector().get(0));
        }
    }

    private static OptimizerContext context(String mode) {
        var context = mock(OptimizerContext.class);
        var variables = new SessionVariable();
        variables.setPaimonGlobalIndexMode(mode);
        when(context.getSessionVariable()).thenReturn(variables);
        return context;
    }

    @Test
    void keepsScoreAndTopNWhileBindingTheActualColumn() {
        var original = input(FunctionSet.APPROX_L2_DISTANCE, true, 3, 2, false);
        var rewritten = rule.transform(original, context("auto")).get(0);
        assertSame(original.getOp(), rewritten.getOp());
        LogicalPaimonScanOperator scan = rewritten.inputAt(0).getOp().cast();
        assertSame(original.inputAt(0).getOp().getProjection(), scan.getProjection());
        assertEquals("embedding", scan.getVectorSearchQuery().columnName());
        assertEquals(List.of(1F, 2F), scan.getVectorSearchQuery().queryVector());
        assertEquals(5, scan.getVectorSearchQuery().k());
        assertEquals(VectorIndexParams.MetricsType.L2_DISTANCE, scan.getVectorSearchQuery().metricType());
        assertNotEquals(original.inputAt(0).getOp(), scan);
        assertEquals(scan.getVectorSearchQuery(), new PhysicalPaimonScanOperator(scan).getVectorSearchQuery());
    }

    @Test
    void onlyRewritesCompatibleMetricDirectionAndQueryShape() {
        var auto = context("auto");
        for (String metric : List.of(FunctionSet.APPROX_COSINE_SIMILARITY, FunctionSet.APPROX_INNER_PRODUCT)) {
            assertEquals(1, rule.transform(input(metric, false, 3, 0, false), auto).size());
            assertTrue(rule.transform(input(metric, true, 3, 0, false), auto).isEmpty());
        }
        assertTrue(rule.transform(input(FunctionSet.APPROX_L2_DISTANCE, false, 3, 0, false), auto).isEmpty());
        var filtered = input(FunctionSet.APPROX_L2_DISTANCE, true, 3, 0, true);
        var result = rule.transform(filtered, auto);
        assertEquals(1, result.size());
        assertSame(filtered.inputAt(0).getOp().getPredicate(), result.get(0).inputAt(0).getOp().getPredicate());
        assertTrue(rule.transform(input(FunctionSet.APPROX_L2_DISTANCE, true, Integer.MAX_VALUE, 1, false), auto).isEmpty());
        assertTrue(rule.transform(input(FunctionSet.APPROX_L2_DISTANCE, true, 3, 0, false), context("off")).isEmpty());

        // Wrapped floating-point CAST around approx_* score expression is also recognized.
        var wrapped = input(FunctionSet.APPROX_L2_DISTANCE, true, 3, 0, false);
        LogicalPaimonScanOperator wrappedScan = wrapped.inputAt(0).getOp().cast();
        ScalarOperator scoreCall = wrappedScan.getProjection().getColumnRefMap().get(outputScore);
        ColumnRefOperator doubleScore = new ColumnRefOperator(3, FloatType.DOUBLE, "score_d", false);
        wrappedScan.setProjection(new Projection(Map.of(doubleScore, new CastOperator(FloatType.DOUBLE, scoreCall))));
        OptExpression wrappedTopN = OptExpression.create(
                new LogicalTopNOperator(List.of(new Ordering(doubleScore, true, true)), 3, 0),
                OptExpression.create(wrappedScan));
        assertEquals(1, rule.transform(wrappedTopN, auto).size());
    }

    @Test
    void columnPruningPreservesVectorSearchQueryOnPaimonScan() {
        var rewritten = rule.transform(input(FunctionSet.APPROX_L2_DISTANCE, true, 3, 0, false), context("auto")).get(0);
        LogicalPaimonScanOperator scan = rewritten.inputAt(0).getOp().cast();
        Column idCol = new Column("id", IntegerType.INT);
        Column vecCol = new Column("embedding", vectorType);
        ColumnRefOperator idRef = new ColumnRefOperator(10, IntegerType.INT, "id", false);
        PaimonTable paimonTable = mock(PaimonTable.class);
        when(paimonTable.getPartitionColumnNames()).thenReturn(List.of());
        var twoColScan = new LogicalPaimonScanOperator.Builder()
                .withOperator(scan)
                .setTable(paimonTable)
                .setColRefToColumnMetaMap(Map.of(idRef, idCol, vectorColumn, vecCol))
                .setColumnMetaToColRefMap(Map.of(idCol, idRef, vecCol, vectorColumn))
                .build();
        twoColScan.getScanOptimizeOption().setCanUseAnyColumn(true);
        var optCtx = context("auto");
        ColumnRefFactory columnRefFactory = mock(ColumnRefFactory.class);
        when(columnRefFactory.getColumn(idRef)).thenReturn(idCol);
        when(columnRefFactory.getColumn(vectorColumn)).thenReturn(vecCol);
        when(optCtx.getColumnRefFactory()).thenReturn(columnRefFactory);
        var taskCtx = mock(TaskContext.class);
        when(taskCtx.getRequiredColumns()).thenReturn(new ColumnRefSet(List.of(idRef)));
        when(optCtx.getTaskContext()).thenReturn(taskCtx);
        var pruned = new PruneHDFSScanColumnRule().transform(OptExpression.create(twoColScan), optCtx);
        assertEquals(1, pruned.size());
        LogicalPaimonScanOperator prunedScan = pruned.get(0).getOp().cast();
        assertEquals(scan.getVectorSearchQuery(), prunedScan.getVectorSearchQuery());
        assertEquals(Map.of(idRef, idCol), prunedScan.getColRefToColumnMetaMap());
        assertNotSame(twoColScan.getScanOptimizeOption(), prunedScan.getScanOptimizeOption());
        assertTrue(twoColScan.getScanOptimizeOption().getCanUseAnyColumn());
        assertFalse(prunedScan.getScanOptimizeOption().getCanUseAnyColumn());
    }
}
