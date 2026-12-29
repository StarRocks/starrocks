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

import com.starrocks.catalog.Function;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.OptimizerFactory;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.base.PhysicalPropertySet;
import com.starrocks.sql.optimizer.operator.AggType;
import com.starrocks.sql.optimizer.operator.logical.LogicalAggregationOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalProjectOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalValuesOperator;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.task.TaskContext;
import com.starrocks.sql.plan.PlanTestBase;
import com.starrocks.type.IntegerType;
import com.starrocks.type.Type;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

// The aggregate rewrite rules rebuild the aggregation; a predicate (HAVING) or limit already on it must survive and
// must read the rebuilt aggregates
public class AggregateRewriteKeepPredicateTest extends PlanTestBase {

    private static CallOperator sum(ColumnRefOperator arg) {
        Function fn = ExprUtils.getBuiltinFunction(FunctionSet.SUM, new Type[] {IntegerType.BIGINT},
                Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF);
        return new CallOperator(FunctionSet.SUM, IntegerType.BIGINT, List.of(arg), fn);
    }

    private static OptimizerContext context(ColumnRefFactory factory) {
        OptimizerContext context = OptimizerFactory.mockContext(connectContext, factory);
        context.setTaskContext(new TaskContext(context, new PhysicalPropertySet(), new ColumnRefSet(),
                Double.MAX_VALUE));
        return context;
    }

    @Test
    public void testDuplicateAggregateKeepsPredicateAndLimit() {
        ColumnRefFactory factory = new ColumnRefFactory();
        ColumnRefOperator g = factory.create("g", IntegerType.INT, true);
        ColumnRefOperator v = factory.create("v", IntegerType.BIGINT, true);
        ColumnRefOperator sum1 = factory.create("sum1", IntegerType.BIGINT, true);
        ColumnRefOperator sum2 = factory.create("sum2", IntegerType.BIGINT, true);

        Map<ColumnRefOperator, CallOperator> aggregations = new LinkedHashMap<>();
        aggregations.put(sum1, sum(v));
        aggregations.put(sum2, sum(v));
        ScalarOperator having = new BinaryPredicateOperator(BinaryType.GT,
                new CallOperator(FunctionSet.ADD, IntegerType.BIGINT, List.of(sum1, sum2)),
                ConstantOperator.createBigint(10));
        LogicalAggregationOperator agg = LogicalAggregationOperator.builder()
                .setType(AggType.GLOBAL)
                .setGroupingKeys(List.of(g))
                .setPartitionByColumns(List.of(g))
                .setAggregations(aggregations)
                .setPredicate(having)
                .setLimit(5)
                .build();
        OptExpression input = OptExpression.create(agg,
                OptExpression.create(new LogicalValuesOperator(List.of(g, v), List.of())));

        RewriteDuplicateAggregateFnRule rule = new RewriteDuplicateAggregateFnRule();
        OptimizerContext context = context(factory);
        Assertions.assertTrue(rule.check(input, context));
        List<OptExpression> result = rule.transform(input, context);

        Assertions.assertEquals(1, result.size());
        Assertions.assertInstanceOf(LogicalProjectOperator.class, result.get(0).getOp());
        LogicalAggregationOperator newAgg = (LogicalAggregationOperator) result.get(0).inputAt(0).getOp();
        Assertions.assertEquals(1, newAgg.getAggregations().size());
        Assertions.assertEquals(5, newAgg.getLimit());
        Assertions.assertNotNull(newAgg.getPredicate());
        ColumnRefOperator kept = newAgg.getAggregations().keySet().iterator().next();
        Assertions.assertEquals(new ColumnRefSet(List.of(kept)), newAgg.getPredicate().getUsedColumns());
    }

    @Test
    public void testSumByAssociativeKeepsPredicateAndLimit() {
        ColumnRefFactory factory = new ColumnRefFactory();
        ColumnRefOperator v = factory.create("v", IntegerType.BIGINT, true);
        ColumnRefOperator expr = factory.create("expr", IntegerType.BIGINT, true);
        ColumnRefOperator sum1 = factory.create("sum1", IntegerType.BIGINT, true);

        Function addFn = ExprUtils.getBuiltinFunction(FunctionSet.ADD,
                new Type[] {IntegerType.BIGINT, IntegerType.BIGINT}, Function.CompareMode.IS_IDENTICAL);
        CallOperator add = new CallOperator(FunctionSet.ADD, IntegerType.BIGINT,
                List.of(v, ConstantOperator.createBigint(1)), addFn);
        Map<ColumnRefOperator, ScalarOperator> preAggProjections = new LinkedHashMap<>();
        preAggProjections.put(expr, add);
        OptExpression preAggProject = OptExpression.create(new LogicalProjectOperator(preAggProjections),
                OptExpression.create(new LogicalValuesOperator(List.of(v), List.of())));

        Map<ColumnRefOperator, CallOperator> aggregations = new LinkedHashMap<>();
        aggregations.put(sum1, sum(expr));
        ScalarOperator having = new BinaryPredicateOperator(BinaryType.GT, sum1, ConstantOperator.createBigint(10));
        LogicalAggregationOperator agg = LogicalAggregationOperator.builder()
                .setType(AggType.GLOBAL)
                .setGroupingKeys(List.of())
                .setPartitionByColumns(List.of())
                .setAggregations(aggregations)
                .setPredicate(having)
                .setLimit(3)
                .build();
        OptExpression input = OptExpression.create(agg, preAggProject);

        RewriteSumByAssociativeRule rule = new RewriteSumByAssociativeRule();
        OptimizerContext context = context(factory);
        Assertions.assertTrue(rule.check(input, context));
        List<OptExpression> result = rule.transform(input, context);

        Assertions.assertEquals(1, result.size());
        Assertions.assertInstanceOf(LogicalProjectOperator.class, result.get(0).getOp());
        LogicalAggregationOperator newAgg = (LogicalAggregationOperator) result.get(0).inputAt(0).getOp();
        Assertions.assertFalse(newAgg.getAggregations().containsKey(sum1));
        Assertions.assertEquals(3, newAgg.getLimit());
        Assertions.assertNotNull(newAgg.getPredicate());
        // the predicate reads only the new aggregates, as sum(v) + count(v) * 1 > 10
        ColumnRefSet newAggOutputs = new ColumnRefSet(newAgg.getAggregations().keySet());
        Assertions.assertTrue(newAggOutputs.containsAll(newAgg.getPredicate().getUsedColumns()));
        Assertions.assertFalse(newAgg.getPredicate().getUsedColumns().isEmpty());
    }
}
