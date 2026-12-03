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

package com.starrocks.connector.iceberg;

import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.LikePredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.type.CharType;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.VarcharType;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.InclusiveMetricsEvaluator;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

public class IcebergLikePredicateTest {
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.optional(1, "s", Types.StringType.get()),
            Types.NestedField.optional(2, "n", Types.LongType.get()));
    private static final ColumnRefOperator S = new ColumnRefOperator(1, VarcharType.VARCHAR, "s", true, false);
    private static final ColumnRefOperator N = new ColumnRefOperator(2, IntegerType.BIGINT, "n", true, false);
    private final ScalarOperatorToIcebergExpr converter = new ScalarOperatorToIcebergExpr();
    private final ScalarOperatorToIcebergExpr.IcebergContext context =
            new ScalarOperatorToIcebergExpr.IcebergContext(SCHEMA.asStruct());
    private ConnectContext previous;

    @BeforeEach
    public void setUp() {
        previous = ConnectContext.get();
        new ConnectContext().setThreadLocalInfo();
    }

    @AfterEach
    public void tearDown() {
        if (previous == null) {
            ConnectContext.remove();
        } else {
            previous.setThreadLocalInfo();
        }
    }

    @Test
    public void testComplexPercentPatternsUseOnlyFixedPrefix() {
        String[][] cases = {
                {"www.example.test/travel/link?ref=%target=%", "www.example.test/travel/link?ref="},
                {"Mozilla/%ScriptShell/%", "Mozilla/"}, {"verify-account-%.test", "verify-account-"},
                {"abc%%tail%", "abc"}, {"abc%%", "abc"}, {"中文😀%后缀%", "中文😀"}};
        for (String[] entry : cases) {
            ScalarOperator predicate = like(S, entry[0]);
            String before = predicate.toString();
            Assertions.assertEquals(Expressions.startsWith("s", entry[1]).toString(), convert(predicate).toString());
            Assertions.assertEquals(before, predicate.toString(), "Keep the full LIKE as the row residual");
        }
    }

    @Test
    public void testLegacyExactPrefixAndEmptyLiteral() {
        for (String pattern : List.of("abc%", "?中文😀%", "%")) {
            Assertions.assertEquals(Expressions.startsWith("s", pattern.substring(0, pattern.length() - 1)).toString(),
                    convert(like(S, pattern)).toString());
            Assertions.assertNotNull(converter.convertStrict(List.of(like(S, pattern)), context));
        }
        for (String pattern : List.of("", "plain", "%tail", "%%", "a_c%", "a_c%tail", "a\\%b%", "a\\_%")) {
            Assertions.assertEquals(Expressions.alwaysTrue(), convert(like(S, pattern)), pattern);
        }
        Assertions.assertEquals(Expressions.alwaysTrue(), convert(new LikePredicateOperator(
                LikePredicateOperator.LikeType.LIKE, S, ConstantOperator.createNull(VarcharType.VARCHAR))));
    }

    @Test
    public void testComplexPrefixRequiresRealVarcharStringColumn() {
        List<ScalarOperator> columns = List.of(new ColumnRefOperator(3, CharType.CHAR, "s", true, false),
                new ColumnRefOperator(4, FloatType.DOUBLE, "s", true, false), N,
                new CastOperator(VarcharType.VARCHAR, S),
                new ColumnRefOperator(5, VarcharType.VARCHAR, "missing", true, false));
        for (ScalarOperator column : columns) {
            Assertions.assertEquals(Expressions.alwaysTrue(), convert(like(column, "abc%tail%")), column.toString());
        }
    }

    @Test
    public void testPruningSwitchAndStrictConversion() {
        ScalarOperator complex = like(S, "abc%tail%");
        Assertions.assertNull(converter.convertStrict(List.of(complex), context));
        Assertions.assertEquals(Expressions.alwaysTrue(), converter.convert(List.of(complex),
                new ScalarOperatorToIcebergExpr.IcebergContext(SCHEMA.asStruct(), true, false)));
        ConnectContext.get().getSessionVariable().setEnableIcebergFunctionPredicatePruning(false);
        Assertions.assertEquals(Expressions.alwaysTrue(), convert(complex));
        Assertions.assertEquals(Expressions.startsWith("s", "abc").toString(), convert(like(S, "abc%")).toString());
        ConnectContext.remove();
        Assertions.assertEquals(Expressions.alwaysTrue(), convert(complex));
    }

    @Test
    public void testBooleanContextsKeepUnsupportedOrBranches() {
        ScalarOperator complex = like(S, "abc%tail%");
        ScalarOperator range = new BinaryPredicateOperator(BinaryType.GT, N, ConstantOperator.createBigint(0));
        ScalarOperator unsupported = like(S, "%tail");
        for (CompoundPredicateOperator.CompoundType type : List.of(
                CompoundPredicateOperator.CompoundType.AND, CompoundPredicateOperator.CompoundType.OR)) {
            ScalarOperator both = new CompoundPredicateOperator(type, complex, range);
            Expression expected = type == CompoundPredicateOperator.CompoundType.AND
                    ? Expressions.and(Expressions.startsWith("s", "abc"), Expressions.greaterThan("n", 0L))
                    : Expressions.or(Expressions.startsWith("s", "abc"), Expressions.greaterThan("n", 0L));
            Assertions.assertEquals(expected.toString(), convert(both).toString());
            Assertions.assertEquals(Expressions.alwaysTrue(), convert(new CompoundPredicateOperator(
                    CompoundPredicateOperator.CompoundType.NOT, both)));
        }
        Assertions.assertEquals(Expressions.alwaysTrue(), convert(new CompoundPredicateOperator(
                CompoundPredicateOperator.CompoundType.OR, complex, unsupported)));
        Assertions.assertEquals(Expressions.startsWith("s", "abc").toString(), convert(new CompoundPredicateOperator(
                CompoundPredicateOperator.CompoundType.AND, complex, unsupported)).toString());
        Assertions.assertEquals(Expressions.alwaysTrue(), convert(new CompoundPredicateOperator(
                CompoundPredicateOperator.CompoundType.NOT, complex)));
    }

    @Test
    public void testSdkMetricsRetainEveryMatchingValueAndMissingStatistics() {
        String[][] cases = { {"Mozilla/%ScriptShell/%", "Mozilla/xScriptShell/y", "Mozilla/ScriptShell/"},
                {"verify-account-%.test", "verify-account-a.test", "verify-account-.test"},
                {"www.example.test/travel/link?ref=%target=%", "www.example.test/travel/link?ref=xtarget=y"},
                {"中文😀%后缀%", "中文😀任意后缀余", "中文😀后缀"}, {"abc%%tail%", "abctail", "abcZZtailQ"}};
        for (String[] entry : cases) {
            InclusiveMetricsEvaluator evaluator = new InclusiveMetricsEvaluator(SCHEMA, convert(like(S, entry[0])));
            for (int i = 1; i < entry.length; i++) {
                Assertions.assertTrue(matches(entry[i], entry[0]), entry[i]);
                Assertions.assertTrue(evaluator.eval(file(entry[i])), entry[0] + " / " + entry[i]);
            }
            Assertions.assertFalse(evaluator.eval(file("zzz")), entry[0]);
            DataFile missing = DataFiles.builder(PartitionSpec.unpartitioned()).withPath("/missing.parquet")
                    .withFormat(FileFormat.PARQUET).withFileSizeInBytes(64).withRecordCount(1).build();
            Assertions.assertTrue(evaluator.eval(missing), entry[0]);
            DataFile nulls = DataFiles.builder(PartitionSpec.unpartitioned()).withPath("/nulls.parquet")
                    .withFormat(FileFormat.PARQUET).withFileSizeInBytes(64)
                    .withMetrics(new Metrics(1L, null, Map.of(1, 1L), Map.of(1, 1L), null, null, null)).build();
            Assertions.assertFalse(evaluator.eval(nulls), entry[0]);
        }
    }

    private Expression convert(ScalarOperator predicate) {
        return converter.convert(List.of(predicate), context);
    }

    private static ScalarOperator like(ScalarOperator column, String pattern) {
        return new LikePredicateOperator(LikePredicateOperator.LikeType.LIKE, column, ConstantOperator.createVarchar(pattern));
    }

    private static DataFile file(String value) {
        return DataFiles.builder(PartitionSpec.unpartitioned()).withPath("/bounds.parquet").withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(64).withMetrics(new Metrics(1L, null, Map.of(1, 1L), Map.of(1, 0L), null,
                        Map.of(1, Conversions.toByteBuffer(Types.StringType.get(), value)),
                        Map.of(1, Conversions.toByteBuffer(Types.StringType.get(), value)))).build();
    }

    // Independent percent-only SQL LIKE oracle; '?' and Unicode code points are literal characters.
    private static boolean matches(String value, String pattern) {
        return value.matches("(?s)" + String.join(".*", java.util.Arrays.stream(pattern.split("%", -1))
                .map(Pattern::quote).toList()));
    }
}
