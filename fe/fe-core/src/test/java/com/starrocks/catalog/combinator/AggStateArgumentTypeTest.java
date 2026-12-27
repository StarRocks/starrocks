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

package com.starrocks.catalog.combinator;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Function;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.load.Load;
import com.starrocks.planner.DescriptorTable;
import com.starrocks.planner.SlotDescriptor;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.sql.analyzer.FunctionAnalyzer;
import com.starrocks.sql.ast.expression.FunctionParams;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.thrift.TBrokerScanRangeParams;
import com.starrocks.type.ArrayType;
import com.starrocks.type.BooleanType;
import com.starrocks.type.DateType;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.JsonType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeFactory;
import com.starrocks.type.VarbinaryType;
import com.starrocks.type.VarcharType;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

public class AggStateArgumentTypeTest {
    private static final Type CHAR_8 = TypeFactory.createCharType(8);
    private static final Type VARCHAR_8 = TypeFactory.createVarcharType(8);
    private static final Type DECIMAL_18_2 = TypeFactory.createDecimalV3NarrowestType(18, 2);
    private static final Type DECIMAL_38_20 = TypeFactory.createDecimalV3NarrowestType(38, 20);
    private static final Type DECIMAL_76_40 = TypeFactory.createDecimalV3NarrowestType(76, 40);

    private static ConnectContext connectContext;
    private static StarRocksAssert starRocksAssert;

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        connectContext = UtFrameUtils.createDefaultCtx();
        starRocksAssert = new StarRocksAssert(connectContext);
        starRocksAssert.withDatabase("agg_state_arg").useDatabase("agg_state_arg")
                .withTable("CREATE TABLE t (k INT, i INT, c CHAR(8), v VARCHAR(8)) "
                        + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
    }

    private static Function analyzeCombinator(String functionName, Type argumentType) {
        return FunctionAnalyzer.getAnalyzedAggregateFunction(connectContext, functionName,
                new FunctionParams(false, Lists.newArrayList()), new Type[] {argumentType}, new Boolean[] {false},
                NodePosition.ZERO);
    }

    private static void assertArgumentType(String combinator, Type argumentType, Type expected) {
        Function function = analyzeCombinator(combinator, argumentType);
        Assertions.assertNotNull(function, combinator);
        Assertions.assertEquals(List.of(expected), function.getAggStateDesc().getArgTypes(), combinator);
        Assertions.assertArrayEquals(new Type[] {expected}, function.getArgs(), combinator);
    }

    private static Stream<Arguments> argumentsBackendCannotAggregate() {
        return Stream.of(
                Arguments.of(FunctionSet.MIN, CHAR_8, VarcharType.VARCHAR),
                Arguments.of(FunctionSet.MAX, CHAR_8, VarcharType.VARCHAR),
                Arguments.of(FunctionSet.SUM, VARCHAR_8, FloatType.DOUBLE),
                Arguments.of(FunctionSet.SUM, DateType.DATETIME, FloatType.DOUBLE),
                Arguments.of(FunctionSet.AVG, CHAR_8, FloatType.DOUBLE),
                Arguments.of(FunctionSet.MULTI_DISTINCT_SUM, VARCHAR_8, FloatType.DOUBLE),
                Arguments.of(FunctionSet.BITMAP_AGG, VARCHAR_8, IntegerType.BIGINT),
                Arguments.of(FunctionSet.BITMAP_AGG, DECIMAL_18_2, IntegerType.BIGINT),
                Arguments.of(FunctionSet.BOOL_OR, IntegerType.INT, BooleanType.BOOLEAN),
                Arguments.of(FunctionSet.VARIANCE, DECIMAL_18_2, FloatType.DOUBLE),
                Arguments.of(FunctionSet.STDDEV, VARCHAR_8, FloatType.DOUBLE));
    }

    @ParameterizedTest
    @MethodSource("argumentsBackendCannotAggregate")
    public void testUnsupportedArgumentUsesSignatureType(String aggregate, Type argumentType, Type signatureType) {
        assertArgumentType(AggStateUtils.aggStateCombineFunctionName(aggregate), argumentType, signatureType);
        boolean isMinOrMax = FunctionSet.MIN.equals(aggregate) || FunctionSet.MAX.equals(aggregate);
        assertArgumentType(AggStateUtils.aggStateFunctionName(aggregate), argumentType,
                isMinOrMax ? signatureType : argumentType);
    }

    private static Stream<Arguments> argumentsBackendAggregatesAsIs() {
        return Stream.of(
                Arguments.of(FunctionSet.MIN, VARCHAR_8),
                Arguments.of(FunctionSet.ANY_VALUE, CHAR_8),
                Arguments.of(FunctionSet.NDV, CHAR_8),
                Arguments.of(FunctionSet.APPROX_COUNT_DISTINCT, DECIMAL_18_2),
                Arguments.of(FunctionSet.DS_HLL_COUNT_DISTINCT, CHAR_8),
                Arguments.of(FunctionSet.MULTI_DISTINCT_COUNT, VARCHAR_8),
                Arguments.of(FunctionSet.ARRAY_AGG_DISTINCT, VARCHAR_8),
                Arguments.of(FunctionSet.ARRAY_UNIQUE_AGG, new ArrayType(VARCHAR_8)),
                Arguments.of(FunctionSet.ARRAY_UNIQUE_AGG, new ArrayType(DECIMAL_18_2)),
                Arguments.of(FunctionSet.SUM, DECIMAL_18_2),
                Arguments.of(FunctionSet.SUM, DECIMAL_38_20),
                Arguments.of(FunctionSet.SUM, DECIMAL_76_40),
                Arguments.of(FunctionSet.AVG, DECIMAL_38_20),
                Arguments.of(FunctionSet.AVG, DECIMAL_76_40),
                Arguments.of(FunctionSet.MULTI_DISTINCT_SUM, DECIMAL_38_20),
                Arguments.of(FunctionSet.MULTI_DISTINCT_SUM, DECIMAL_76_40));
    }

    // A synchronous materialized view whose stored descriptor differs from the re-analyzed one becomes unresolvable,
    // so a type that already works must not change.
    @ParameterizedTest
    @MethodSource("argumentsBackendAggregatesAsIs")
    public void testSupportedArgumentTypeIsKept(String aggregate, Type argumentType) {
        assertArgumentType(AggStateUtils.aggStateFunctionName(aggregate), argumentType, argumentType);
        assertArgumentType(AggStateUtils.aggStateCombineFunctionName(aggregate), argumentType, argumentType);
    }

    // The plain call plans array_agg(DISTINCT) for these types instead of casting to the overload it resolves.
    @Test
    public void testArrayAggDistinctIsNotCast() {
        String combine = AggStateUtils.aggStateCombineFunctionName(FunctionSet.ARRAY_AGG_DISTINCT);
        assertArgumentType(combine, JsonType.JSON, JsonType.JSON);
        assertArgumentType(combine, VarbinaryType.VARBINARY, VarbinaryType.VARBINARY);
    }

    @Test
    public void testPlanCastsTheArgument() throws Exception {
        starRocksAssert.query("SELECT any_value_state(c) FROM t").explainContains("any_value_state(3: c)");
        starRocksAssert.query("SELECT sum_combine(v) FROM t GROUP BY k")
                .explainContains("sum_combine(CAST(4: v AS DOUBLE))");
        starRocksAssert.query("SELECT bitmap_agg_combine(v) FROM t GROUP BY k")
                .explainContains("bitmap_agg_combine(CAST(4: v AS BIGINT))");
    }

    // The type inference visits the mappings in hash order, so check both assignments of the mappings to columns.
    private static void assertLoadTypes(String mapping, String stateMapping, Type sourceType) throws Exception {
        for (String columns : List.of("k, src, i = " + mapping + ", v = " + stateMapping,
                "k, src, v = " + mapping + ", i = " + stateMapping)) {
            Map<String, SlotDescriptor> slotDescByName = Maps.newHashMap();
            DescriptorTable descriptorTable = new DescriptorTable();
            Load.initColumns(starRocksAssert.getTable("agg_state_arg", "t"),
                    SqlParser.parseImportColumns("COLUMNS (" + columns + ")", SqlModeHelper.MODE_DEFAULT).getColumns(),
                    null, Maps.newHashMap(), descriptorTable, descriptorTable.createTupleDescriptor(), slotDescByName,
                    new TBrokerScanRangeParams(), true, true, Lists.newArrayList(), false);
            Assertions.assertEquals(sourceType, slotDescByName.get("src").getType(), columns);
        }
    }

    @Test
    public void testLoadStateFunctionDoesNotTypeSourceField() throws Exception {
        for (String aggregate : List.of(FunctionSet.SUM, FunctionSet.AVG, FunctionSet.VARIANCE, FunctionSet.BOOL_OR,
                FunctionSet.BITMAP_AGG, FunctionSet.MIN)) {
            String state = AggStateUtils.aggStateFunctionName(aggregate) + "(src)";
            assertLoadTypes("src", state, VarcharType.VARCHAR);
            assertLoadTypes("bin(src)", state, IntegerType.BIGINT);
        }
    }
}
