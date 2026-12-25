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

package com.starrocks.sql.optimizer.statistics;

import com.starrocks.catalog.Column;
import com.starrocks.catalog.LanceTable;
import com.starrocks.common.FeConstants;
import com.starrocks.sql.optimizer.ExpressionContext;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerFactory;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.operator.logical.LogicalLanceScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static com.starrocks.type.IntegerType.BIGINT;

public class LanceScanStatisticsTest {
    private final ColumnRefFactory factory = new ColumnRefFactory();
    private final ColumnRefOperator key = factory.create("key", BIGINT, true);
    private final ColumnRefOperator payload = factory.create("payload", BIGINT, true);
    private final ColumnStatistic known = new ColumnStatistic(1, 100, 0, 8, 100);

    private LogicalLanceScanOperator scan() {
        Column keyColumn = new Column("key", BIGINT, true);
        Column payloadColumn = new Column("payload", BIGINT, true);
        LanceTable table = new LanceTable(12, "lance", "default", "tbl", List.of(keyColumn, payloadColumn),
                "file:///unused/statistics-test.lance", 7);
        return new LogicalLanceScanOperator(table, Map.of(key, keyColumn, payload, payloadColumn),
                Map.of(keyColumn, key, payloadColumn, payload), -1, null);
    }

    private OptExpression derive(LogicalLanceScanOperator scan, Statistics statistics) {
        OptExpression expression = OptExpression.create(scan);
        ExpressionContext context = new ExpressionContext(expression);
        context.setStatistics(statistics);
        new StatisticsCalculator(context, factory, OptimizerFactory.mockContext(factory)).estimatorStats();
        return expression;
    }

    @Test
    public void testUnknownBeforeDerivation() {
        Assertions.assertTrue(Utils.hasUnknownColumnsStats(OptExpression.create(scan())));
    }

    @Test
    public void testKnownStatisticsPassProductionJoinReorderGate() {
        boolean original = FeConstants.runningUnitTest;
        try {
            // ReorderJoinRule bypasses the unknown gate in ordinary unit-test mode.
            FeConstants.runningUnitTest = false;
            OptExpression expression = derive(scan(), Statistics.builder().setOutputRowCount(100)
                    .addColumnStatistic(key, known).addColumnStatistic(payload, known).build());
            Assertions.assertFalse(Utils.hasUnknownColumnsStats(expression));
        } finally {
            FeConstants.runningUnitTest = original;
        }
    }

    @Test
    public void testMissingRequestedColumnRemainsUnknown() {
        OptExpression expression = derive(scan(), Statistics.builder().setOutputRowCount(100)
                .addColumnStatistic(key, known).build());
        Assertions.assertTrue(Utils.hasUnknownColumnsStats(expression));
    }

    @Test
    public void testExplicitUnknownColumnRemainsUnknown() {
        OptExpression expression = derive(scan(), Statistics.builder().setOutputRowCount(100)
                .addColumnStatistic(key, known).addColumnStatistic(payload, ColumnStatistic.unknown()).build());
        Assertions.assertTrue(Utils.hasUnknownColumnsStats(expression));
    }

    @Test
    public void testRederivationAndBuilderPreserveConservativeState() {
        LogicalLanceScanOperator scan = scan();
        derive(scan, Statistics.builder().setOutputRowCount(100)
                .addColumnStatistic(key, known).addColumnStatistic(payload, known).build());
        LogicalLanceScanOperator copy = new LogicalLanceScanOperator.Builder().withOperator(scan).build();
        Assertions.assertFalse(Utils.hasUnknownColumnsStats(OptExpression.create(copy)));
        derive(copy, Statistics.builder().setOutputRowCount(100)
                .addColumnStatistic(key, ColumnStatistic.unknown()).addColumnStatistic(payload, known).build());
        Assertions.assertTrue(Utils.hasUnknownColumnsStats(OptExpression.create(copy)));
        Assertions.assertFalse(scan.hasUnknownColumn());
        LogicalLanceScanOperator unknownCopy = new LogicalLanceScanOperator.Builder().withOperator(copy).build();
        Assertions.assertTrue(unknownCopy.hasUnknownColumn());
    }
}
