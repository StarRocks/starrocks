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
import com.google.common.collect.Maps;
import com.starrocks.catalog.AggregateFunction;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.common.tvr.TvrTableSnapshot;
import com.starrocks.connector.iceberg.IcebergMORParams;
import com.starrocks.connector.iceberg.IcebergTableMORParams;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.operator.AggType;
import com.starrocks.sql.optimizer.operator.Projection;
import com.starrocks.sql.optimizer.operator.logical.LogicalAggregationOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalIcebergScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.type.IntegerType;
import com.starrocks.type.Type;
import mockit.Expectations;
import mockit.Mocked;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

public class RewriteSimpleAggToHDFSScanRuleTest {
    private final ColumnRefOperator idColumn = new ColumnRefOperator(1, IntegerType.INT, "id", true);
    private final ColumnRefOperator markerNamedColumn = new ColumnRefOperator(2, IntegerType.INT, "___count___", true);
    private final ColumnRefOperator placeholderNamedColumn =
            new ColumnRefOperator(3, IntegerType.INT, "___COUNT___id", true);
    private final ColumnRefOperator hiddenColumn = new ColumnRefOperator(4, IntegerType.BIGINT, "_pos", true);

    @Test
    public void testCountOfDataColumnQualifies(@Mocked IcebergTable table, @Mocked OptimizerContext context) {
        enableRewrite(context);
        Assertions.assertTrue(RewriteSimpleAggToHDFSScanRule.SCAN_NO_PROJECT.check(countOver(table, idColumn), context));
    }

    @Test
    public void testCountOfColumnNamedLikePlaceholderDoesNotQualify(@Mocked IcebergTable table,
                                                                    @Mocked OptimizerContext context) {
        enableRewrite(context);
        Assertions.assertFalse(
                RewriteSimpleAggToHDFSScanRule.SCAN_NO_PROJECT.check(countOver(table, markerNamedColumn), context));
        Assertions.assertFalse(
                RewriteSimpleAggToHDFSScanRule.SCAN_NO_PROJECT.check(countOver(table, placeholderNamedColumn), context));
    }

    /**
     * Data files record no null counts for a hidden metadata column, so counting one is left to the scan.
     */
    @Test
    public void testCountOfHiddenColumnDoesNotQualify(@Mocked IcebergTable table, @Mocked OptimizerContext context) {
        enableRewrite(context);
        Assertions.assertFalse(RewriteSimpleAggToHDFSScanRule.SCAN_NO_PROJECT.check(countOver(table, hiddenColumn), context));
    }

    @Test
    public void testCountOfColumnWhosePlaceholderNameIsTakenDoesNotQualify(@Mocked IcebergTable table,
                                                                           @Mocked OptimizerContext context) {
        enableRewrite(context);
        new Expectations() {
            {
                table.getFullSchema();
                result = List.of(new Column("id", IntegerType.INT), new Column("___count___ID", IntegerType.INT));
                minTimes = 0;
            }
        };
        Assertions.assertFalse(RewriteSimpleAggToHDFSScanRule.SCAN_NO_PROJECT.check(countOver(table, idColumn), context));
    }

    @Test
    public void testCountOverFilesWithEqualityDeletesDoesNotQualify(@Mocked IcebergTable table,
                                                                    @Mocked OptimizerContext context) {
        enableRewrite(context);
        OptExpression count = countOver(table, idColumn);
        scanOf(count).setMORParam(IcebergMORParams.DATA_FILE_WITH_EQ_DELETE);
        Assertions.assertFalse(RewriteSimpleAggToHDFSScanRule.SCAN_NO_PROJECT.check(count, context));
    }

    @Test
    public void testMetaScanReadsTheSameFilesUnderEqualityDeletes(@Mocked IcebergTable table,
                                                                  @Mocked OptimizerContext context) {
        ColumnRefFactory columnRefFactory = new ColumnRefFactory();
        for (ColumnRefOperator column : List.of(idColumn, markerNamedColumn, placeholderNamedColumn, hiddenColumn)) {
            columnRefFactory.updateColumnToRelationIds(column.getId(), 1);
        }
        new Expectations() {
            {
                context.getColumnRefFactory();
                result = columnRefFactory;
                minTimes = 0;
            }
        };
        OptExpression count = countOver(table, idColumn);
        IcebergTableMORParams tableFullMORParams = new IcebergTableMORParams(1, List.of(
                IcebergMORParams.DATA_FILE_WITHOUT_EQ_DELETE, IcebergMORParams.DATA_FILE_WITH_EQ_DELETE));
        scanOf(count).setMORParam(IcebergMORParams.DATA_FILE_WITHOUT_EQ_DELETE);
        scanOf(count).setTableFullMORParams(tableFullMORParams);
        scanOf(count).setFromEqDeleteRewriteRule(true);

        OptExpression rewritten = RewriteSimpleAggToHDFSScanRule.SCAN_NO_PROJECT.transform(count, context).get(0);
        LogicalIcebergScanOperator metaScan = scanOf(rewritten.getInputs().get(0));
        Assertions.assertEquals(IcebergMORParams.DATA_FILE_WITHOUT_EQ_DELETE, metaScan.getMORParam());
        Assertions.assertSame(tableFullMORParams, metaScan.getTableFullMORParams());
        Assertions.assertTrue(metaScan.isFromEqDeleteRewriteRule());
    }

    @Test
    public void testCountUnderHavingOrProjectionDoesNotQualify(@Mocked IcebergTable table,
                                                               @Mocked OptimizerContext context) {
        enableRewrite(context);
        OptExpression having = countOver(table, idColumn);
        having.getOp().setPredicate(ConstantOperator.TRUE);
        Assertions.assertFalse(RewriteSimpleAggToHDFSScanRule.SCAN_NO_PROJECT.check(having, context));

        OptExpression projected = countOver(table, idColumn);
        ColumnRefOperator countRef = ((LogicalAggregationOperator) projected.getOp()).getAggregations().keySet()
                .iterator().next();
        projected.getOp().setProjection(new Projection(Map.of(countRef, countRef)));
        Assertions.assertFalse(RewriteSimpleAggToHDFSScanRule.SCAN_NO_PROJECT.check(projected, context));
    }

    private static LogicalIcebergScanOperator scanOf(OptExpression aggregation) {
        return (LogicalIcebergScanOperator) aggregation.getInputs().get(0).getOp();
    }

    private static void enableRewrite(OptimizerContext context) {
        new Expectations() {
            {
                context.getSessionVariable().isEnableRewriteSimpleAggToHdfsScan();
                result = true;
                minTimes = 0;
            }
        };
    }

    /**
     * A count of {@code counted} over a scan of the table, whose Iceberg read schema holds every scanned column but
     * the hidden {@code _pos}.
     */
    private OptExpression countOver(IcebergTable table, ColumnRefOperator counted) {
        new Expectations() {
            {
                table.getReadSchema();
                result = new Schema(Types.NestedField.optional(1, "id", Types.IntegerType.get()),
                        Types.NestedField.optional(2, "___count___", Types.IntegerType.get()),
                        Types.NestedField.optional(3, "___COUNT___id", Types.IntegerType.get()));
                minTimes = 0;
            }
        };
        Map<ColumnRefOperator, Column> scanColumns = Map.of(
                idColumn, new Column("id", IntegerType.INT),
                markerNamedColumn, new Column("___count___", IntegerType.INT),
                placeholderNamedColumn, new Column("___COUNT___id", IntegerType.INT),
                hiddenColumn, new Column("_pos", IntegerType.BIGINT));
        LogicalIcebergScanOperator scan = new LogicalIcebergScanOperator(table, scanColumns, Maps.newHashMap(), -1,
                null, TvrTableSnapshot.empty());

        AggregateFunction countFunction = AggregateFunction.createBuiltin(FunctionSet.COUNT,
                Lists.<Type>newArrayList(IntegerType.INT), IntegerType.BIGINT, IntegerType.BIGINT, false, true, false);
        CallOperator count = new CallOperator(FunctionSet.COUNT, IntegerType.BIGINT, List.of(counted), countFunction);
        LogicalAggregationOperator aggregation = new LogicalAggregationOperator(AggType.GLOBAL, List.of(),
                Map.of(new ColumnRefOperator(10, IntegerType.BIGINT, "count", false), count));
        return OptExpression.create(aggregation, OptExpression.create(scan));
    }
}
