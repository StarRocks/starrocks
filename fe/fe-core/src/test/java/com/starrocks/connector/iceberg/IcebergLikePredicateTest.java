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
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.LikePredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.BaseScalarOperatorShuttle;
import com.starrocks.sql.optimizer.rule.tree.VariantPathRewriteRule;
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
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.expressions.Evaluator;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.InclusiveMetricsEvaluator;
import org.apache.iceberg.expressions.Projections;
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
        for (String pattern : List.of("", "plain", "%tail", "%%", "_abc%", "_%tail", "a\\%b%", "a\\_%")) {
            Assertions.assertEquals(Expressions.alwaysTrue(), convert(like(S, pattern)), pattern);
        }
        Assertions.assertEquals(Expressions.alwaysTrue(), convert(new LikePredicateOperator(
                LikePredicateOperator.LikeType.LIKE, S, ConstantOperator.createNull(VarcharType.VARCHAR))));
    }

    @Test
    public void testComplexPrefixRequiresRealVarcharStringColumn() {
        ColumnRefOperator derived = new ColumnRefOperator(6, VarcharType.VARCHAR, "s", true, false);
        derived.setHints(List.of(VariantPathRewriteRule.COLUMN_REF_HINT));
        List<ScalarOperator> columns = List.of(derived, new CallOperator("lower", VarcharType.VARCHAR, List.of(S)),
                new ColumnRefOperator(3, CharType.CHAR, "s", true, false),
                new ColumnRefOperator(4, FloatType.DOUBLE, "s", true, false), N,
                new CastOperator(VarcharType.VARCHAR, S),
                new ColumnRefOperator(5, VarcharType.VARCHAR, "missing", true, false));
        for (ScalarOperator column : columns) {
            for (String pattern : List.of("abc%tail%", "abc_tail%", "abc_")) {
                Assertions.assertEquals(Expressions.alwaysTrue(), convert(like(column, pattern)), column.toString());
            }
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

    @Test
    public void testUnderscorePatternsUsePrefixBeforeEitherWildcard() {
        String[][] cases = { {"MISCELLANEOUS_%", "MISCELLANEOUS"}, {"NEWLY_%", "NEWLY"},
                {"a_c%", "a"}, {"abc_", "abc"}, {"abc__tail%", "abc"}, {"abc%_tail", "abc"},
                {"中文😀_后缀%", "中文😀"}, {"abc_%_tail", "abc"}};
        for (String[] entry : cases) {
            ScalarOperator predicate = like(S, entry[0]);
            String before = predicate.toString();
            Assertions.assertEquals(Expressions.startsWith("s", entry[1]).toString(), convert(predicate).toString());
            Assertions.assertEquals(before, predicate.toString(), "Keep the complete row residual");
            Assertions.assertNull(converter.convertStrict(List.of(predicate), context));
            Assertions.assertEquals(Expressions.alwaysTrue(), converter.convert(List.of(predicate),
                    new ScalarOperatorToIcebergExpr.IcebergContext(SCHEMA.asStruct(), true, false)));
            Assertions.assertEquals(Expressions.alwaysTrue(), convert(new CompoundPredicateOperator(
                    CompoundPredicateOperator.CompoundType.NOT, predicate)));
        }
        ConnectContext.get().getSessionVariable().setEnableIcebergFunctionPredicatePruning(false);
        Assertions.assertEquals(Expressions.alwaysTrue(), convert(like(S, "abc_%")));
        Assertions.assertEquals(Expressions.startsWith("s", "abc").toString(), convert(like(S, "abc%")).toString());
    }

    @Test
    public void testExplicitEscapeIsNotInterpretedAsDefaultLike() {
        LikePredicateOperator escaped = new LikePredicateOperator(LikePredicateOperator.LikeType.LIKE, true,
                S, ConstantOperator.createVarchar("abc#_%"));
        Assertions.assertEquals(Expressions.alwaysTrue(), convert(escaped));
        Assertions.assertNull(converter.convertStrict(List.of(escaped), context));
        Assertions.assertTrue(((LikePredicateOperator) escaped.clone()).hasExplicitEscape());
        Assertions.assertNotEquals(escaped, like(S, "abc#_%"));
    }

    @Test
    public void testConsolidatedLikeProofIsBoundedAndPreserved() {
        LikePredicateOperator first = (LikePredicateOperator) like(S, "MISCELLANEOUS_%");
        LikePredicateOperator second = (LikePredicateOperator) like(S, "NEWLY_%");
        ConstantOperator regex = ConstantOperator.createVarchar("^((MISCELLANEOUS..*)|(NEWLY..*))$");
        LikePredicateOperator combined = LikePredicateOperator.consolidatedLikes(S, regex, List.of(first, second));
        Expression expected = Expressions.or(Expressions.startsWith("s", "MISCELLANEOUS"),
                Expressions.startsWith("s", "NEWLY"));
        Assertions.assertEquals(expected.toString(), convert(combined).toString());
        Assertions.assertEquals(expected.toString(), convert(combined.clone()).toString());
        LikePredicateOperator copy = combined.withChildren(List.of(S.clone(), regex.clone()));
        Assertions.assertEquals(combined, copy);
        Assertions.assertEquals(combined.hashCode(), copy.hashCode());
        copy.setChild(0, S.clone());
        copy.setChild(1, regex.clone());
        Assertions.assertEquals(expected.toString(), convert(copy).toString());
        LikePredicateOperator arbitrary = new LikePredicateOperator(LikePredicateOperator.LikeType.REGEXP, S, regex);
        Assertions.assertNotEquals(combined, arbitrary);
        Assertions.assertEquals(Expressions.alwaysTrue(), convert(arbitrary));
        Assertions.assertEquals(Expressions.alwaysTrue(), convert(combined.withChildren(List.of(S,
                ConstantOperator.createVarchar(".*")))));
        Assertions.assertNull(converter.convertStrict(List.of(combined), context));
        Assertions.assertEquals(Expressions.alwaysTrue(), convert(new CompoundPredicateOperator(
                CompoundPredicateOperator.CompoundType.NOT, combined)));
        Assertions.assertTrue(LikePredicateOperator.consolidatedLikes(S, regex,
                java.util.Collections.nCopies(2, first)).getSourceLikePatterns().size() == 2);
        Assertions.assertTrue(LikePredicateOperator.consolidatedLikes(S, regex,
                java.util.Collections.nCopies(3, first)).getSourceLikePatterns().isEmpty());
        Assertions.assertEquals(Expressions.alwaysTrue(), convert(LikePredicateOperator.consolidatedLikes(S, regex,
                List.of(first, (LikePredicateOperator) like(S, "_%unsafe")))));
        Assertions.assertTrue(LikePredicateOperator.consolidatedLikes(S, regex,
                List.of((LikePredicateOperator) like(S, "abc%"), (LikePredicateOperator) like(S, "def%tail%")))
                .getSourceLikePatterns().isEmpty(), "Keep the legacy percent-only consolidation path");
        LikePredicateOperator escaped = new LikePredicateOperator(LikePredicateOperator.LikeType.LIKE, true,
                S, ConstantOperator.createVarchar("abc#_%"));
        Assertions.assertTrue(LikePredicateOperator.consolidatedLikes(S, regex,
                List.of(first, escaped)).getSourceLikePatterns().isEmpty());
    }

    @Test
    public void testLikeProofAndEscapeSurviveColumnRewrite() {
        LikePredicateOperator source = (LikePredicateOperator) like(S, "abc_%");
        ConstantOperator regex = ConstantOperator.createVarchar("^((abc..*))$");
        LikePredicateOperator combined = LikePredicateOperator.consolidatedLikes(S, regex, List.of(source));
        BaseScalarOperatorShuttle rename = new BaseScalarOperatorShuttle() {
            @Override
            public ScalarOperator visitVariableReference(ColumnRefOperator column, Void ignored) {
                return new ColumnRefOperator(99, VarcharType.VARCHAR, "s", true, false);
            }
        };
        LikePredicateOperator rewritten = (LikePredicateOperator) combined.accept(rename, null);
        Assertions.assertEquals(combined.getSourceLikePatterns(), rewritten.getSourceLikePatterns());
        Assertions.assertEquals(Expressions.startsWith("s", "abc").toString(), convert(rewritten).toString());
        LikePredicateOperator escaped = new LikePredicateOperator(LikePredicateOperator.LikeType.LIKE, true,
                S, ConstantOperator.createVarchar("abc#_%"));
        Assertions.assertTrue(((LikePredicateOperator) escaped.accept(rename, null)).hasExplicitEscape());
        Assertions.assertEquals(Expressions.alwaysTrue(), convert(escaped.accept(rename, null)));
    }

    @Test
    public void testUnderscoreOrAndUnsupportedBranch() {
        ScalarOperator first = like(S, "MISCELLANEOUS_%");
        ScalarOperator second = like(S, "NEWLY_%");
        ScalarOperator both = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR, first, second);
        Assertions.assertEquals(Expressions.or(Expressions.startsWith("s", "MISCELLANEOUS"),
                Expressions.startsWith("s", "NEWLY")).toString(), convert(both).toString());
        Assertions.assertEquals(Expressions.alwaysTrue(), convert(new CompoundPredicateOperator(
                CompoundPredicateOperator.CompoundType.OR, first, like(S, "_%tail"))));
        Assertions.assertEquals(Expressions.startsWith("s", "MISCELLANEOUS").toString(),
                convert(new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND,
                        first, like(S, "_%tail"))).toString());
    }

    @Test
    public void testUnderscoreNecessaryPrefixRetainsRowsFilesAndPartitions() {
        String[][] cases = { {"MISCELLANEOUS_%", "MISCELLANEOUSX", "MISCELLANEOUS😀", "MISCELLANEOUS_X"},
                {"NEWLY_%", "NEWLY_", "NEWLYé", "NEWLY😀tail"},
                {"中文😀_后缀%", "中文😀中后缀", "中文😀😁后缀余"},
                {"a__%_", "abcd", "a😀中é"}, {"abc%_tail", "abcXtail", "abc😀tail"}};
        for (String[] entry : cases) {
            Expression filter = convert(like(S, entry[0]));
            InclusiveMetricsEvaluator files = new InclusiveMetricsEvaluator(SCHEMA, filter);
            Evaluator rows = new Evaluator(SCHEMA.asStruct(), filter);
            for (int i = 1; i < entry.length; i++) {
                Assertions.assertTrue(matches(entry[i], entry[0]), entry[i]);
                GenericRecord row = GenericRecord.create(SCHEMA);
                row.setField("s", entry[i]);
                Assertions.assertTrue(rows.eval(row));
                Assertions.assertTrue(files.eval(file(entry[i])));
                for (PartitionSpec spec : List.of(PartitionSpec.builderFor(SCHEMA).identity("s").build(),
                        PartitionSpec.builderFor(SCHEMA).bucket("s", 8).build(),
                        PartitionSpec.builderFor(SCHEMA).truncate("s", 1).build())) {
                    org.apache.iceberg.PartitionKey key = new org.apache.iceberg.PartitionKey(spec, SCHEMA);
                    key.partition(row);
                    Assertions.assertTrue(new Evaluator(spec.partitionType(),
                            Projections.inclusive(spec).project(filter)).eval(key), entry[0]);
                }
            }
            Assertions.assertFalse(files.eval(file("zzz")));
            Assertions.assertTrue(files.eval(DataFiles.builder(PartitionSpec.unpartitioned())
                    .withPath("/missing.parquet").withFileSizeInBytes(64).withRecordCount(1).build()));
        }
        // This deliberate false positive must be removed by the unchanged full LIKE row residual.
        Assertions.assertFalse(matches("MISCELLANEOUS", "MISCELLANEOUS_%"));
        Assertions.assertTrue(new InclusiveMetricsEvaluator(SCHEMA, convert(like(S, "MISCELLANEOUS_%")))
                .eval(file("MISCELLANEOUS")));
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

    // Independent SQL LIKE oracle for patterns without escapes; Java regex '.' consumes one Unicode code point.
    private static boolean matches(String value, String pattern) {
        StringBuilder regex = new StringBuilder("(?s)");
        pattern.codePoints().forEach(cp -> regex.append(cp == '%' ? ".*" : cp == '_' ? "."
                : Pattern.quote(new String(Character.toChars(cp)))));
        return value.matches(regex.toString());
    }
}
