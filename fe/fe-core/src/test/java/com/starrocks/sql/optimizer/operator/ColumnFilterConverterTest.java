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


package com.starrocks.sql.optimizer.operator;

import com.google.common.collect.Lists;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.ExpressionRangePartitionInfo;
import com.starrocks.catalog.ExpressionRangePartitionInfoV2;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PartitionType;
import com.starrocks.catalog.RandomDistributionInfo;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.FeConstants;
import com.starrocks.persist.ColumnIdExpr;
import com.starrocks.planner.PartitionColumnFilter;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.NullLiteral;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.ast.expression.VarBinaryLiteral;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.type.BooleanType;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.VarbinaryType;
import com.starrocks.type.VarcharType;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ColumnFilterConverterTest {

    private static ConnectContext connectContext;
    private static StarRocksAssert starRocksAssert;

    @BeforeAll
    public static void beforeClass() throws Exception {
        FeConstants.runningUnitTest = true;
        Config.dynamic_partition_enable = false;
        UtFrameUtils.createMinStarRocksCluster();
        // create connect context
        connectContext = UtFrameUtils.createDefaultCtx();
        starRocksAssert = new StarRocksAssert(connectContext);

        starRocksAssert.withDatabase("test").useDatabase("test")
                .withTable("CREATE TABLE `bill_detail` (\n" +
                        "  `bill_code` varchar(200) NOT NULL DEFAULT \"\" COMMENT \"\"\n" +
                        ") ENGINE=OLAP \n" +
                        "PRIMARY KEY(`bill_code`)\n" +
                        "COMMENT \"OLAP\"\n" +
                        "PARTITION BY RANGE(CAST(substring(bill_code, 3, 13) AS BIGINT))\n" +
                        "(PARTITION p1 VALUES [(\"0\"), (\"5000000\")),\n" +
                        "PARTITION p2 VALUES [(\"5000000\"), (\"10000000\")),\n" +
                        "PARTITION p3 VALUES [(\"10000000\"), (\"15000000\")),\n" +
                        "PARTITION p4 VALUES [(\"15000000\"), (\"20000000\")))\n" +
                        "DISTRIBUTED BY HASH(`bill_code`) BUCKETS 10 \n" +
                        "PROPERTIES (\n" +
                        "\"replication_num\" = \"1\"\n" +
                        ");");
    }

    @Test
    public void convertColumnFilterNormal() {
        ScalarOperator root1 = new BinaryPredicateOperator(BinaryType.EQ,
                new ColumnRefOperator(1, IntegerType.INT, "age", true),
                ConstantOperator.createInt(1));

        ScalarOperator root2 = new InPredicateOperator(new ColumnRefOperator(2, IntegerType.INT, "name", true),
                ConstantOperator.createVarchar("1"),
                ConstantOperator.createVarchar("2"),
                ConstantOperator.createVarchar("3"),
                ConstantOperator.createVarchar("4"));

        ScalarOperator root3 = new IsNullPredicateOperator(new ColumnRefOperator(3, BooleanType.BOOLEAN, "sex", true));

        ScalarOperator root4 = ConstantOperator.createBoolean(true);

        ScalarOperator root5 = new BinaryPredicateOperator(BinaryType.EQ,
                ConstantOperator.createInt(2),
                ConstantOperator.createInt(1));

        ScalarOperator root6 = new BinaryPredicateOperator(BinaryType.EQ,
                new ColumnRefOperator(4, IntegerType.INT, "value1", true),
                new ColumnRefOperator(5, IntegerType.INT, "value2", true));

        List<ScalarOperator> list = Lists.newArrayList(root1, root2, root3, root4, root5, root6);

        Map<String, PartitionColumnFilter> result = ColumnFilterConverter.convertColumnFilter(list);

        assertEquals(3, result.size());

        assertTrue(result.containsKey("age"));
        assertTrue(result.containsKey("name"));
        assertTrue(result.containsKey("sex"));

        assertEquals(new IntLiteral(1), result.get("age").getLowerBound());
        assertEquals(new IntLiteral(1), result.get("age").getUpperBound());

        assertEquals(4, result.get("name").getInPredicateLiterals().size());
        assertEquals(new StringLiteral("1"), result.get("name").getInPredicateLiterals().get(0));
        assertEquals(new StringLiteral("2"), result.get("name").getInPredicateLiterals().get(1));
        assertEquals(new StringLiteral("3"), result.get("name").getInPredicateLiterals().get(2));
        assertEquals(new StringLiteral("4"), result.get("name").getInPredicateLiterals().get(3));

        assertEquals(new NullLiteral(), result.get("sex").getLowerBound());
        assertEquals(new NullLiteral(), result.get("sex").getUpperBound());
    }

    @Test
    public void testIsNullOnCastColumn() {
        {
            // cast(c0 as smallint) is null.
            IsNullPredicateOperator isNullPredicate = new IsNullPredicateOperator(false,
                    new CastOperator(IntegerType.SMALLINT, new ColumnRefOperator(1, IntegerType.INT, "c0", true)));
            List<ScalarOperator> list = Lists.newArrayList(isNullPredicate);
            Map<String, PartitionColumnFilter> result = ColumnFilterConverter.convertColumnFilter(list);
            assertEquals(result.size(), 0);
        }
        {
            // c0 is null.
            IsNullPredicateOperator isNullPredicate =
                    new IsNullPredicateOperator(false, new ColumnRefOperator(1, IntegerType.INT, "c0", true));
            List<ScalarOperator> list = Lists.newArrayList(isNullPredicate);
            Map<String, PartitionColumnFilter> result = ColumnFilterConverter.convertColumnFilter(list);
            assertEquals(result.size(), 1);
            PartitionColumnFilter filter = result.get("c0");
            assertEquals(filter.getLowerBound(), new NullLiteral());
            assertEquals(filter.getUpperBound(), new NullLiteral());
        }
    }

    @Test
    public void convertColumnFilterExpr() {
        List<ScalarOperator> list = buildOperator("day", BinaryType.EQ);
        Map<String, PartitionColumnFilter> result = ColumnFilterConverter.convertColumnFilter(list);
        assertEquals(0, result.size());

        OlapTable olapTable = buildOlapTable("day");
        Map<String, PartitionColumnFilter> result1 = ColumnFilterConverter.convertColumnFilter(list, olapTable);
        assertEquals(1, result1.size());
    }

    @Test
    public void convertColumnFilterExprBinaryType() {
        List<ScalarOperator> listEq = buildOperator("day", BinaryType.EQ);
        OlapTable olapTable = buildOlapTable("day");
        Map<String, PartitionColumnFilter> resultEq = ColumnFilterConverter.convertColumnFilter(listEq, olapTable);
        assertEquals(1, resultEq.size());

        List<ScalarOperator> listGe = buildOperator("day", BinaryType.GE);
        Map<String, PartitionColumnFilter> resultGe = ColumnFilterConverter.convertColumnFilter(listGe, olapTable);
        assertEquals(1, resultGe.size());

        List<ScalarOperator> listGt = buildOperator("day", BinaryType.GT);
        Map<String, PartitionColumnFilter> resultGt = ColumnFilterConverter.convertColumnFilter(listGt, olapTable);
        assertEquals(1, resultGt.size());

        List<ScalarOperator> listLe = buildOperator("day", BinaryType.LE);
        Map<String, PartitionColumnFilter> resultLe = ColumnFilterConverter.convertColumnFilter(listLe, olapTable);
        assertEquals(1, resultLe.size());

        List<ScalarOperator> listLt = buildOperator("day", BinaryType.LT);
        Map<String, PartitionColumnFilter> resultLt = ColumnFilterConverter.convertColumnFilter(listLt, olapTable);
        assertEquals(1, resultLt.size());
    }

    @Test
    public void convertColumnFilterExprDateTruncContains() {
        OlapTable olapTable = buildOlapTable("month");

        List<ScalarOperator> listDay = buildOperator("day", BinaryType.EQ);
        Map<String, PartitionColumnFilter> resultDay = ColumnFilterConverter.convertColumnFilter(listDay, olapTable);
        assertEquals(1, resultDay.size());

        List<ScalarOperator> listWeek = buildOperator("week", BinaryType.EQ);
        Map<String, PartitionColumnFilter> resultWeek = ColumnFilterConverter.convertColumnFilter(listWeek, olapTable);
        assertEquals(0, resultWeek.size());

        List<ScalarOperator> listMonth = buildOperator("month", BinaryType.EQ);
        Map<String, PartitionColumnFilter> resultMonth =
                ColumnFilterConverter.convertColumnFilter(listMonth, olapTable);
        assertEquals(1, resultMonth.size());

        List<ScalarOperator> listYear = buildOperator("year", BinaryType.EQ);
        Map<String, PartitionColumnFilter> resultYear = ColumnFilterConverter.convertColumnFilter(listYear, olapTable);
        assertEquals(0, resultYear.size());
    }

    // An IN on the partition expression lists values of the expression, so the filter is marked for both tablet
    // pruners; an IN on the column itself is not.
    @Test
    public void testInOnPartitionExpressionIsMarkedFromFunctionCall() {
        OlapTable olapTable = buildOlapTable("day");
        ColumnRefOperator dateCol = new ColumnRefOperator(2, DateType.DATE, "date_col", true);
        ScalarOperator day = ConstantOperator.createDate(LocalDateTime.of(2022, 12, 23, 0, 0, 0));
        ScalarOperator dateTrunc = new CallOperator("date_trunc", DateType.DATE,
                Lists.newArrayList(ConstantOperator.createVarchar("day"), dateCol));

        PartitionColumnFilter filter = ColumnFilterConverter.convertColumnFilter(
                List.of(new InPredicateOperator(false, dateTrunc, day)), olapTable).get("date_col");
        assertNotNull(filter);
        assertEquals(1, filter.getInPredicateLiterals().size());
        assertTrue(filter.isFromFunctionCall());
        assertTrue(filter.isInPredicateFromFunctionCall());

        filter = ColumnFilterConverter.convertColumnFilter(
                List.of(new InPredicateOperator(false, dateCol, day)), olapTable).get("date_col");
        assertNotNull(filter);
        assertFalse(filter.isFromFunctionCall());
        assertFalse(filter.isInPredicateFromFunctionCall());
    }

    private List<ScalarOperator> buildOperator(String timeKey, BinaryType binaryType) {
        List<ScalarOperator> arguments = new ArrayList<>(2);
        arguments.add(ConstantOperator.createVarchar(timeKey));
        arguments.add(new ColumnRefOperator(2, IntegerType.INT, "date_col", true));
        ScalarOperator callOperator = new CallOperator("date_trunc", DateType.DATE, arguments);

        ScalarOperator root1 = new BinaryPredicateOperator(binaryType,
                callOperator,
                ConstantOperator.createDate(LocalDateTime.of(2022, 12, 23, 0, 0, 0)));

        return Lists.newArrayList(root1);
    }

    private OlapTable buildOlapTable(String timeKey) {
        List<ColumnIdExpr> exprList = new ArrayList<>();
        List<Expr> params = new ArrayList<>();
        List<Column> columns = new ArrayList<>();
        StringLiteral stringLiteral = new StringLiteral(timeKey);
        params.add(stringLiteral);
        TableName tableName = new TableName("testdb", "testtbl");
        SlotRef slotRefDate = new SlotRef(tableName, "date_col");
        slotRefDate.setType(DateType.DATE);
        params.add(slotRefDate);
        FunctionCallExpr zdtestCallExpr = new FunctionCallExpr(FunctionSet.DATE_TRUNC,
                params);
        exprList.add(ColumnIdExpr.create(zdtestCallExpr));
        columns.add(new Column("date_col", DateType.DATE));
        ExpressionRangePartitionInfo expressionRangePartitionInfo = new ExpressionRangePartitionInfo(exprList, columns,
                PartitionType.RANGE);

        return new OlapTable(1L, "table1", columns, KeysType.AGG_KEYS, expressionRangePartitionInfo,
                new RandomDistributionInfo(10));
    }

    @Test
    public void testConvertPredicate() {
        List<ScalarOperator> argument = Lists.newArrayList();
        ColumnRefOperator columnRefOperator = new ColumnRefOperator(1, VarcharType.VARCHAR, "bill_code", false);
        ConstantOperator constantOperator = new ConstantOperator("JT2921712368984", VarcharType.VARCHAR);
        argument.add(columnRefOperator);
        argument.add(constantOperator);
        ScalarOperator predicate = new BinaryPredicateOperator(BinaryType.EQ, argument);

        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test").getTable("bill_detail");
        ExpressionRangePartitionInfoV2 partitionInfo = (ExpressionRangePartitionInfoV2) ((OlapTable) table).getPartitionInfo();
        ScalarOperator afterConvert = ColumnFilterConverter.convertPredicate(predicate, partitionInfo, table.getIdToColumn());
        Assertions.assertEquals(2921712368984L, ((ConstantOperator) afterConvert.getChild(1)).getValue());
    }

    @Test
    public void testFromUnixtimePartitionWithIntConstant() throws Exception {
        starRocksAssert.withTable("CREATE TABLE `int32test` (\n" +
                "  `collect_api_receive_time` int(11) NOT NULL DEFAULT \"0\" COMMENT \"time\"\n" +
                ") ENGINE=OLAP \n" +
                "DUPLICATE KEY(`collect_api_receive_time`)\n" +
                "PARTITION BY RANGE(from_unixtime(collect_api_receive_time))()\n" +
                "DISTRIBUTED BY HASH(`collect_api_receive_time`) BUCKETS 2 \n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\"\n" +
                ");");

        // Test INT constant (this would cause ClassCastException before the fix)
        ColumnRefOperator intColumnRef = new ColumnRefOperator(1, IntegerType.INT, "collect_api_receive_time", false);
        ConstantOperator intConstant = ConstantOperator.createInt(0);  // INT type constant
        ScalarOperator intPredicate = new BinaryPredicateOperator(BinaryType.GT, intColumnRef, intConstant);

        Table intTable = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test")
                .getTable("int32test");
        ExpressionRangePartitionInfoV2 intPartitionInfo = (ExpressionRangePartitionInfoV2) ((OlapTable) intTable)
                .getPartitionInfo();
        
        // This should not throw ClassCastException after the fix
        ScalarOperator afterConvertInt = ColumnFilterConverter.convertPredicate(
                intPredicate, intPartitionInfo, intTable.getIdToColumn());
        assertNotNull(afterConvertInt);
        
        // Test BIGINT constant (this should work before and after the fix)
        ConstantOperator bigintConstant = ConstantOperator.createBigint(0L);  // BIGINT type constant
        ScalarOperator bigintPredicate = new BinaryPredicateOperator(BinaryType.GT, intColumnRef, bigintConstant);
        
        ScalarOperator afterConvertBigint = ColumnFilterConverter.convertPredicate(
                bigintPredicate, intPartitionInfo, intTable.getIdToColumn());
        assertNotNull(afterConvertBigint);
        
        // Test that both INT and BIGINT constants produce equivalent results
        assertEquals(afterConvertInt.getClass(), afterConvertBigint.getClass());
    }

    @Test
    public void testRewritePredicateFromUnixtimeWithDifferentIntTypes() {
        SlotRef timeSlotRef = new SlotRef(new TableName(null, "test"), "collect_api_receive_time");
        List<Expr> args = Lists.newArrayList(timeSlotRef);
        FunctionCallExpr fromUnixtimeCall = new FunctionCallExpr(FunctionSet.FROM_UNIXTIME, args);
        
        ColumnRefOperator columnRef = new ColumnRefOperator(1, IntegerType.INT, "collect_api_receive_time", false);
        
        ConstantOperator intConstant = ConstantOperator.createInt(1000);
        boolean result1 = ColumnFilterConverter.rewritePredicate(fromUnixtimeCall, columnRef, intConstant);
        assertTrue(result1);
        
        ConstantOperator tinyintConstant = ConstantOperator.createTinyInt((byte) 5);
        try {
            ColumnFilterConverter.rewritePredicate(fromUnixtimeCall, columnRef, tinyintConstant);
        } catch (ClassCastException e) {
            assertTrue(e.getMessage().contains("cannot be cast"));
        }
        
        ConstantOperator smallintConstant = ConstantOperator.createSmallInt((short) 100);
        try {
            ColumnFilterConverter.rewritePredicate(fromUnixtimeCall, columnRef, smallintConstant);
        } catch (ClassCastException e) {
            assertTrue(e.getMessage().contains("cannot be cast"));
        }
    }

    /**
     * Test FROM_UNIXTIME_MS function with BIGINT constant
     */
    @Test 
    public void testRewritePredicateFromUnixtimeMs() {
        SlotRef timeSlotRef = new SlotRef(new TableName(null, "test"), "collect_api_receive_time");
        List<Expr> args = Lists.newArrayList(timeSlotRef);
        FunctionCallExpr fromUnixtimeMsCall = new FunctionCallExpr(FunctionSet.FROM_UNIXTIME_MS, args);
        
        ColumnRefOperator columnRef = new ColumnRefOperator(1, IntegerType.BIGINT, "collect_api_receive_time", false);
        
        ConstantOperator bigintConstant = ConstantOperator.createBigint(1640995200000L);
        boolean result = ColumnFilterConverter.rewritePredicate(fromUnixtimeMsCall, columnRef, bigintConstant);
        assertTrue(result);
        
        Expr firstChild = fromUnixtimeMsCall.getChild(0);
        assertInstanceOf(IntLiteral.class, firstChild);
        IntLiteral intLiteral = (IntLiteral) firstChild;
        assertEquals(1640995200000L, intLiteral.getValue());
    }

    private static ScalarOperator binaryPredicate(BinaryType type, ColumnRefOperator col, byte[] value) {
        return new BinaryPredicateOperator(type, col, ConstantOperator.createBinary(value, VarbinaryType.VARBINARY));
    }

    @Test
    public void testVarbinaryColumnFilter() {
        ColumnRefOperator col = new ColumnRefOperator(1, VarbinaryType.VARBINARY, "vb", true);

        // point filter keeps the raw bytes
        PartitionColumnFilter point = ColumnFilterConverter.convertColumnFilter(
                Lists.newArrayList(binaryPredicate(BinaryType.EQ, col, new byte[] {0x00, (byte) 0x80, (byte) 0xFF})))
                .get("vb");
        assertNotNull(point);
        assertInstanceOf(VarBinaryLiteral.class, point.getLowerBound());
        assertArrayEquals(new byte[] {0x00, (byte) 0x80, (byte) 0xFF},
                ((VarBinaryLiteral) point.getLowerBound()).getValue());
        assertArrayEquals(new byte[] {0x00, (byte) 0x80, (byte) 0xFF},
                ((VarBinaryLiteral) point.getUpperBound()).getValue());
        assertTrue(point.isPoint());

        // empty value
        PartitionColumnFilter empty = ColumnFilterConverter.convertColumnFilter(
                Lists.newArrayList(binaryPredicate(BinaryType.EQ, col, new byte[0]))).get("vb");
        assertNotNull(empty);
        assertTrue(empty.isPoint());
        assertEquals(0, ((VarBinaryLiteral) empty.getLowerBound()).getValue().length);

        // IN list
        ScalarOperator in = new InPredicateOperator(col,
                ConstantOperator.createBinary(new byte[] {0x00}, VarbinaryType.VARBINARY),
                ConstantOperator.createBinary(new byte[] {(byte) 0xFF}, VarbinaryType.VARBINARY));
        PartitionColumnFilter inFilter = ColumnFilterConverter.convertColumnFilter(Lists.newArrayList(in)).get("vb");
        assertNotNull(inFilter);
        assertEquals(2, inFilter.getInPredicateLiterals().size());
        assertArrayEquals(new byte[] {0x00},
                ((VarBinaryLiteral) inFilter.getInPredicateLiterals().get(0)).getValue());
        assertArrayEquals(new byte[] {(byte) 0xFF},
                ((VarBinaryLiteral) inFilter.getInPredicateLiterals().get(1)).getValue());

        // repeated bounds merge to the tightest range
        PartitionColumnFilter range = ColumnFilterConverter.convertColumnFilter(Lists.newArrayList(
                binaryPredicate(BinaryType.GE, col, new byte[] {0x10}),
                binaryPredicate(BinaryType.GE, col, new byte[] {0x20}),
                binaryPredicate(BinaryType.LT, col, new byte[] {(byte) 0x90}),
                binaryPredicate(BinaryType.LT, col, new byte[] {(byte) 0x80}))).get("vb");
        assertNotNull(range);
        assertArrayEquals(new byte[] {0x20}, ((VarBinaryLiteral) range.getLowerBound()).getValue());
        assertArrayEquals(new byte[] {(byte) 0x80}, ((VarBinaryLiteral) range.getUpperBound()).getValue());
        assertTrue(range.lowerBoundInclusive);
        assertFalse(range.upperBoundInclusive);

        // NULL constant
        PartitionColumnFilter nul = ColumnFilterConverter.convertColumnFilter(Lists.newArrayList(
                new BinaryPredicateOperator(BinaryType.EQ, col, ConstantOperator.createNull(VarbinaryType.VARBINARY))))
                .get("vb");
        assertNotNull(nul);
        assertEquals(new NullLiteral(), nul.getLowerBound());
        assertEquals(new NullLiteral(), nul.getUpperBound());

        // the public conversion is unchanged
        assertThrows(AnalysisException.class, () -> ColumnFilterConverter.convertLiteral(
                ConstantOperator.createBinary(new byte[] {0x01}, VarbinaryType.VARBINARY)));
    }

}
