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

import com.google.common.collect.Lists;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.OptimizerFactory;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.base.Ordering;
import com.starrocks.sql.optimizer.operator.Operator;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.TopNType;
import com.starrocks.sql.optimizer.operator.logical.LogicalLimitOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalTopNOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.type.IntegerType;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class MergeLimitWithSortRuleTest {

    @Test
    public void transform() {
        OptExpression limit = new OptExpression(LogicalLimitOperator.init(10, 2));
        OptExpression sort = new OptExpression(new LogicalTopNOperator(
                Lists.newArrayList(new Ordering(new ColumnRefOperator(1, IntegerType.INT, "name", true), false, false))));

        limit.getInputs().add(sort);

        MergeLimitWithSortRule rule = new MergeLimitWithSortRule();
        List<OptExpression> list = rule.transform(limit, OptimizerFactory.mockContext(new ColumnRefFactory()));

        assertEquals(OperatorType.LOGICAL_TOPN, list.get(0).getOp().getOpType());
        assertEquals(2, ((LogicalTopNOperator) list.get(0).getOp()).getOffset());
        assertEquals(10, ((LogicalTopNOperator) list.get(0).getOp()).getLimit());
    }

    private static final ColumnRefOperator NAME = new ColumnRefOperator(1, IntegerType.INT, "name", true);

    private static OptExpression limitOverTopN(LogicalLimitOperator limit, LogicalTopNOperator topN) {
        OptExpression input = new OptExpression(limit);
        input.getInputs().add(new OptExpression(topN));
        return input;
    }

    private static LogicalTopNOperator topN(long limit, long offset) {
        return new LogicalTopNOperator(Lists.newArrayList(new Ordering(NAME, true, false)), limit, offset);
    }

    // merges limit(limitLimit, limitOffset) over topN(10, 5) and returns {limit, offset} of the merged top-N
    private static long[] mergeOverTopN10Offset5(long limitLimit, long limitOffset) {
        OptimizerContext context = OptimizerFactory.mockContext(new ColumnRefFactory());
        OptExpression input = limitOverTopN(LogicalLimitOperator.init(limitLimit, limitOffset), topN(10, 5));
        MergeLimitWithSortRule rule = new MergeLimitWithSortRule();
        assertTrue(rule.check(input, context));
        LogicalTopNOperator merged = (LogicalTopNOperator) rule.transform(input, context).get(0).getOp();
        return new long[] {merged.getLimit(), merged.getOffset()};
    }

    @Test
    public void testMergeIntoTopNWithLimitAndOffset() {
        // topN(10, 5) keeps rows [5, 15) of the ordering
        // limit 3: rows [5, 8)
        assertArrayEquals(new long[] {3, 5}, mergeOverTopN10Offset5(3, 0));
        // limit 20: still rows [5, 15)
        assertArrayEquals(new long[] {10, 5}, mergeOverTopN10Offset5(20, 0));
        // limit 3 offset 2: rows [7, 10)
        assertArrayEquals(new long[] {3, 7}, mergeOverTopN10Offset5(3, 2));
        // limit 3 offset 8: rows [13, 15)
        assertArrayEquals(new long[] {2, 13}, mergeOverTopN10Offset5(3, 8));
    }

    @Test
    public void testNotMerged() {
        OptimizerContext context = OptimizerFactory.mockContext(new ColumnRefFactory());
        MergeLimitWithSortRule rule = new MergeLimitWithSortRule();

        // the limit skips all 10 rows the top-N keeps
        assertFalse(rule.check(limitOverTopN(LogicalLimitOperator.init(3, 10), topN(10, 5)), context));

        // a partitioned top-N keeps rows per partition, not the first rows of the ordering
        LogicalTopNOperator partitioned = LogicalTopNOperator.builder().withOperator(topN(Operator.DEFAULT_LIMIT, 0))
                .setPartitionByColumns(List.of(NAME))
                .setPartitionLimit(2)
                .setTopNType(TopNType.RANK)
                .build();
        assertFalse(rule.check(limitOverTopN(LogicalLimitOperator.init(3), partitioned), context));
    }
}