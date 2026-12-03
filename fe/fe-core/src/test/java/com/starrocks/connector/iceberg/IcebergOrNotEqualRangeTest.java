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

import com.starrocks.catalog.IcebergTable;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.LikePredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperatorVisitor;
import com.starrocks.sql.optimizer.rule.tree.VariantPathRewriteRule;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.VarcharType;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.expressions.And;
import org.apache.iceberg.expressions.Evaluator;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.InclusiveMetricsEvaluator;
import org.apache.iceberg.expressions.Projections;
import org.apache.iceberg.types.Comparators;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.function.Predicate;

import static com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator.CompoundType.AND;
import static com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator.CompoundType.NOT;
import static com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator.CompoundType.OR;

public class IcebergOrNotEqualRangeTest {
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.optional(1, "s", Types.StringType.get()),
            Types.NestedField.optional(2, "i", Types.IntegerType.get()),
            Types.NestedField.optional(3, "n", Types.LongType.get()));
    private static final ColumnRefOperator S = new ColumnRefOperator(1, VarcharType.VARCHAR, "s", true);
    private static final ColumnRefOperator I = new ColumnRefOperator(2, IntegerType.INT, "i", true);
    private static final ColumnRefOperator N = new ColumnRefOperator(3, IntegerType.BIGINT, "n", true);
    private final ScalarOperatorToIcebergExpr converter = new ScalarOperatorToIcebergExpr();

    @Test
    public void testCustomerNullOrBranchIsPreserved() {
        ScalarOperator predicate = or(ne(S, text("None")), new IsNullPredicateOperator(false, S));
        Expression actual = convert(predicate);
        Assertions.assertTrue(actual.toString().contains("<"), actual.toString());
        Evaluator rows = new Evaluator(SCHEMA.asStruct(), actual);
        for (String s : Arrays.asList(null, "", "None", "None ", "other", "中文", "😀")) {
            Assertions.assertEquals(!"None".equals(s), rows.eval(row(s, 0, 0L)), String.valueOf(s));
        }
        InclusiveMetricsEvaluator files = new InclusiveMetricsEvaluator(SCHEMA, actual);
        Assertions.assertFalse(files.eval(file(List.of(row("None", 0, 0L)), false, false)));
        Assertions.assertTrue(files.eval(file(Arrays.asList(row("None", 0, 0L), row(null, 0, 0L)), false, false)));
        Assertions.assertTrue(files.eval(file(List.of(row(null, 0, 0L)), false, false)));
        // With unknown NULL counts, IS NULL must still retain the file. A global NE supplement is incorrect here.
        Assertions.assertTrue(files.eval(file(List.of(row("None", 0, 0L)), true, false)));
    }

    @Test
    public void testDifferentColumnOrRetainsMatchingSiblingAndPrunesExcludedNullableFile() {
        ScalarOperator predicate = or(ne(S, text("None")), eq(I, ConstantOperator.createInt(7)));
        Expression actual = convert(predicate);
        Assertions.assertTrue(new Evaluator(SCHEMA.asStruct(), actual).eval(row("None", 7, 0L)));
        DataFile excluded = file(Arrays.asList(row("None", 0, 0L), row(null, 0, 0L)), false, false);
        Assertions.assertTrue(new InclusiveMetricsEvaluator(SCHEMA,
                Expressions.or(Expressions.notEqual("s", "None"), Expressions.equal("i", 7))).eval(excluded));
        Assertions.assertFalse(new InclusiveMetricsEvaluator(SCHEMA, actual).eval(excluded));
        Assertions.assertTrue(new InclusiveMetricsEvaluator(SCHEMA, actual)
                .eval(file(List.of(row("None", 7, 0L)), false, false)));
        Assertions.assertTrue(new InclusiveMetricsEvaluator(SCHEMA, actual)
                .eval(file(List.of(row("None", 0, 0L)), true, true)));
    }

    @Test
    public void testNestedAndOrRowTruthAndImmutableResidual() {
        ScalarOperator predicate = and(or(ne(S, text("a")), eq(I, ConstantOperator.createInt(7))),
                or(ne(N, ConstantOperator.createBigint(9)), new IsNullPredicateOperator(false, N)));
        String before = predicate.toString();
        Expression actual = convert(predicate);
        Evaluator evaluator = new Evaluator(SCHEMA.asStruct(), actual);
        for (String s : Arrays.asList(null, "a", "b")) {
            for (Integer i : Arrays.asList(null, 0, 7)) {
                for (Long n : Arrays.asList(null, 9L, 10L)) {
                    boolean expected = (s != null && !s.equals("a") || Integer.valueOf(7).equals(i))
                            && !Long.valueOf(9).equals(n);
                    Assertions.assertEquals(expected, evaluator.eval(row(s, i, n)), s + "/" + i + "/" + n);
                }
            }
        }
        Assertions.assertEquals(before, predicate.toString());
        And root = (And) actual;
        Assertions.assertEquals(0, count(root.left(), Expression.Operation.LT), "Keep the original complete gate first");
    }

    @Test
    public void testSingletonNotInAndConstantLeftNe() {
        for (ScalarOperator scalar : List.of(ne(S, text("a")), ne(text("a"), S),
                new InPredicateOperator(true, List.of(S, text("a"))))) {
            Expression actual = convert(or(scalar, eq(I, ConstantOperator.createInt(7))));
            Assertions.assertTrue(count(actual, Expression.Operation.LT) > 0, actual.toString());
            Evaluator evaluator = new Evaluator(SCHEMA.asStruct(), actual);
            Assertions.assertFalse(evaluator.eval(row("a", 0, 0L)));
            Assertions.assertTrue(evaluator.eval(row("a", 7, 0L)));
            Assertions.assertTrue(evaluator.eval(row("b", 0, 0L)));
            Assertions.assertFalse(evaluator.eval(row(null, 0, 0L)));
        }
    }

    @Test
    public void testIntegerExtremesAndExactMixedWidthLiterals() {
        for (long v : new long[] {Integer.MIN_VALUE, Integer.MAX_VALUE, Long.MIN_VALUE, Long.MAX_VALUE,
                9007199254740993L}) {
            ColumnRefOperator column = v >= Integer.MIN_VALUE && v <= Integer.MAX_VALUE ? I : N;
            ConstantOperator constant = column == I ? ConstantOperator.createLargeInt(BigInteger.valueOf(v))
                    : ConstantOperator.createBigint(v);
            Expression actual = convert(or(ne(column, constant), new IsNullPredicateOperator(false, column)));
            Evaluator evaluator = new Evaluator(SCHEMA.asStruct(), actual);
            Assertions.assertFalse(evaluator.eval(column == I ? row("", (int) v, 0L) : row("", 0, v)));
            Assertions.assertTrue(evaluator.eval(row("", null, null)));
            long different = v == Long.MAX_VALUE ? v - 1 : v + 1;
            Assertions.assertTrue(evaluator.eval(column == I ? row("", (int) different, 0L) : row("", 0, different)));
        }
        Expression actual = convert(or(ne(N, ConstantOperator.createInt(7)), eq(I, ConstantOperator.createInt(1))));
        Assertions.assertFalse(new Evaluator(SCHEMA.asStruct(), actual).eval(row("", 0, 7L)));
    }

    @Test
    public void testStrictInsideNotAndNegatedSubtreeKeepOriginal() {
        ScalarOperator predicate = or(ne(S, text("a")), new IsNullPredicateOperator(false, S));
        Assertions.assertEquals(0, count(converter.convertStrict(List.of(predicate), context()), Expression.Operation.LT));
        Assertions.assertEquals(0, count(converter.convert(List.of(predicate),
                new ScalarOperatorToIcebergExpr.IcebergContext(SCHEMA.asStruct(), true, false)), Expression.Operation.LT));
        Assertions.assertEquals(0, count(convert(new CompoundPredicateOperator(NOT, predicate)), Expression.Operation.LT));
        ScalarOperator negated = new CompoundPredicateOperator(NOT, eq(I, ConstantOperator.createInt(7)));
        Assertions.assertEquals(0, count(convert(or(ne(S, text("a")), negated)), Expression.Operation.LT));
    }

    @Test
    public void testUnsafeTypesLiteralsAndSyntheticColumnsDoNotRefine() {
        ColumnRefOperator hinted = new ColumnRefOperator(1, VarcharType.VARCHAR, "s", true);
        hinted.setHints(List.of(VariantPathRewriteRule.COLUMN_REF_HINT));
        ColumnRefOperator missing = new ColumnRefOperator(99, VarcharType.VARCHAR, "not_a_table_column", true);
        ColumnRefOperator wrong = new ColumnRefOperator(2, IntegerType.BIGINT, "i", true);
        ColumnRefOperator floating = new ColumnRefOperator(2, FloatType.DOUBLE, "i", true);
        for (ScalarOperator unsupported : List.of(ne(hinted, text("a")), ne(missing, text("a")),
                ne(wrong, ConstantOperator.createBigint(7)), ne(floating, ConstantOperator.createDouble(7)),
                ne(new CastOperator(VarcharType.VARCHAR, I), text("7")),
                ne(new CastOperator(VarcharType.VARCHAR, S), text("a")),
                ne(S, ConstantOperator.createNull(VarcharType.VARCHAR)),
                ne(I, ConstantOperator.createBigint((long) Integer.MAX_VALUE + 1)),
                ne(N, ConstantOperator.createLargeInt(BigInteger.ONE.shiftLeft(63))),
                ne(S, text("x".repeat(257))))) {
            Expression actual = convert(or(unsupported, new IsNullPredicateOperator(false, S)));
            Assertions.assertEquals(0, count(actual, Expression.Operation.LT), unsupported.toString());
        }
    }

    @Test
    public void testLargeNotInAndOrdinaryPredicatesDoNotChange() {
        ScalarOperator eq = eq(I, ConstantOperator.createInt(7));
        Assertions.assertEquals(Expressions.equal("i", 7).toString(), convert(eq).toString());
        ScalarOperator multi = new InPredicateOperator(true, List.of(S, text("a"), text("c")));
        Assertions.assertEquals(Expressions.or(Expressions.notIn("s", "a", "c"), Expressions.equal("i", 7)).toString(),
                convert(or(multi, eq)).toString());
        // Existing top-level multi-value supplements are still generated, before the new OR subtree.
        Assertions.assertEquals(2, count(convert(multi), Expression.Operation.LT));
        Expression mixed = converter.convert(List.of(multi, or(ne(N, ConstantOperator.createBigint(9)), eq)), context());
        Assertions.assertEquals(2, count(((And) ((And) mixed).left()).right(), Expression.Operation.LT));
    }

    @Test
    public void testBudgetsRetainNativeFallbackAndBoundTreeSize() {
        List<ScalarOperator> candidates = new ArrayList<>();
        for (int j = 0; j < 1000; j++) {
            candidates.add(or(ne(S, text("blocked" + j)), new IsNullPredicateOperator(false, S)));
        }
        Expression actual = converter.convert(candidates.subList(0, 32), context());
        Assertions.assertEquals(16, count(actual, Expression.Operation.LT));
        ScalarOperator deep = or(ne(S, text("a")), new IsNullPredicateOperator(false, S));
        for (int j = 0; j < 130; j++) {
            deep = and(deep, eq(I, ConstantOperator.createInt(7)));
        }
        Assertions.assertEquals(0, count(convert(deep), Expression.Operation.LT));
        List<ScalarOperator> longStrings = new ArrayList<>();
        for (int j = 0; j < 6; j++) {
            longStrings.add(or(ne(S, text(Integer.toString(j).repeat(256))), eq(I, ConstantOperator.createInt(7))));
        }
        Assertions.assertEquals(4, count(converter.convert(longStrings, context()), Expression.Operation.LT));
    }

    @Test
    public void testRandomNullableFileSetsAndMissingStatisticsAreSound() {
        ScalarOperator predicate = or(and(ne(S, text("a")), ne(N, ConstantOperator.createBigint(9))),
                eq(I, ConstantOperator.createInt(7)));
        Expression actual = convert(predicate);
        Predicate<GenericRecord> matches = r -> (r.getField("s") != null && !r.getField("s").equals("a")
                && r.getField("n") != null && !r.getField("n").equals(9L)) || Integer.valueOf(7).equals(r.getField("i"));
        InclusiveMetricsEvaluator evaluator = new InclusiveMetricsEvaluator(SCHEMA, actual);
        Random random = new Random(1656);
        String[] strings = {null, "", "a", "b", "中文", "😀"};
        Integer[] ints = {null, 0, 7};
        Long[] longs = {null, Long.MIN_VALUE, 9L, 9007199254740993L, Long.MAX_VALUE};
        for (int f = 0; f < 600; f++) {
            List<GenericRecord> rows = new ArrayList<>();
            for (int n = 0, size = 1 + random.nextInt(10); n < size; n++) {
                rows.add(row(strings[random.nextInt(strings.length)], ints[random.nextInt(ints.length)],
                        longs[random.nextInt(longs.length)]));
            }
            boolean hasMatch = rows.stream().anyMatch(matches);
            if (hasMatch) {
                Assertions.assertTrue(evaluator.eval(file(rows, f % 3 == 0, f % 5 == 0)), "file " + f);
            }
            Evaluator rowEval = new Evaluator(SCHEMA.asStruct(), actual);
            for (GenericRecord row : rows) {
                Assertions.assertEquals(matches.test(row), rowEval.eval(row), row.toString());
            }
        }
    }

    @Test
    public void testNonIdentityPartitionProjectionNeverRejectsMatchingRows() {
        Expression actual = convert(or(ne(S, text("None")), new IsNullPredicateOperator(false, S)));
        for (PartitionSpec spec : List.of(PartitionSpec.builderFor(SCHEMA).identity("s").build(),
                PartitionSpec.builderFor(SCHEMA).truncate("s", 2).build(),
                PartitionSpec.builderFor(SCHEMA).bucket("s", 8).build())) {
            Evaluator evaluator = new Evaluator(spec.partitionType(), Projections.inclusive(spec).project(actual));
            PartitionKey key = new PartitionKey(spec, SCHEMA);
            for (String s : Arrays.asList(null, "", "No", "NoneX", "other", "中文", "😀")) {
                key.partition(row(s, 0, 0L));
                Assertions.assertTrue(evaluator.eval(key), spec + ": " + s);
            }
        }
    }

    @Test
    public void testFailedOrBranchCannotLeakSupplementIntoSurvivingAnd() {
        ScalarOperator function = new CallOperator("lower", VarcharType.VARCHAR, List.of(S));
        ScalarOperator unsupportedOr = or(ne(S, text("a")), ne(function, text("none")));
        ScalarOperator surviving = eq(I, ConstantOperator.createInt(7));
        Assertions.assertEquals(Expressions.equal("i", 7).toString(), convert(and(unsupportedOr, surviving)).toString());
        Assertions.assertEquals(Expression.Operation.TRUE, convert(unsupportedOr).op());
        Expression nullLiteral = convert(or(ne(S, ConstantOperator.createNull(VarcharType.VARCHAR)), surviving));
        Assertions.assertEquals(0, count(nullLiteral, Expression.Operation.LT));
        Assertions.assertTrue(new Evaluator(SCHEMA.asStruct(), nullLiteral).eval(row(null, 7, null)));
    }

    @Test
    public void testEmptyAllNullAndTruncatedBounds() {
        Expression actual = convert(or(ne(S, text("None")), eq(I, ConstantOperator.createInt(7))));
        InclusiveMetricsEvaluator files = new InclusiveMetricsEvaluator(SCHEMA, actual);
        Assertions.assertFalse(files.eval(file(List.of(), false, false)));
        Assertions.assertFalse(files.eval(file(List.of(row(null, null, null)), false, false)));
        Assertions.assertTrue(files.eval(file(List.of(row(null, 7, null)), false, false)));
        Assertions.assertTrue(files.eval(file(List.of(row("None-but-not-equal", 0, 0L)), true, true)));
        // A wider/truncated string upper bound must stay conservative, even when it ends at the excluded value.
        Assertions.assertTrue(files.eval(file(List.of(row("Non", 0, 0L), row("None", 0, 0L)), true, false)));
    }

    @Test
    public void testUnicodeAndEmptyStringExclusionsRetainEveryOtherValue() {
        List<String> values = List.of("", "a", "a ", "é", "中", String.valueOf((char) 0xE000), "😀", "😁");
        for (String excluded : values) {
            Expression actual = convert(or(ne(S, text(excluded)), eq(I, ConstantOperator.createInt(7))));
            Evaluator evaluator = new Evaluator(SCHEMA.asStruct(), actual);
            for (String value : values) {
                Assertions.assertEquals(!excluded.equals(value), evaluator.eval(row(value, 0, 0L)));
                Assertions.assertTrue(evaluator.eval(row(value, 7, 0L)));
            }
        }
    }

    @Test
    public void testLargeSiblingInListShortCircuitsSupplementBeforeLiteralConversion() {
        List<ScalarOperator> values = new ArrayList<>();
        values.add(I);
        for (int v = 0; v < 1000; v++) {
            values.add(ConstantOperator.createInt(v));
        }
        ScalarOperator largeSibling = new InPredicateOperator(false, values);
        ScalarOperator predicate = or(ne(S, text("None")), largeSibling);
        Expression actual = convert(predicate);
        Assertions.assertEquals(0, count(actual, Expression.Operation.LT), "128-node budget includes IN operands");
        Assertions.assertTrue(new Evaluator(SCHEMA.asStruct(), actual).eval(row("None", 777, 0L)));
    }

    @Test
    public void testFailedOrDoesNotReconvertSkippedSibling() {
        CountingComparison skipped = new CountingComparison(BinaryType.NE, S, text("a"));
        ScalarOperator predicate = or(new CompoundPredicateOperator(NOT, eq(I, ConstantOperator.createInt(1))),
                and(skipped, eq(I, ConstantOperator.createInt(7))));
        Expression actual = convert(predicate);
        Assertions.assertEquals(1, skipped.visits, "Only native conversion may visit the doomed right branch");
        Assertions.assertEquals(0, count(actual, Expression.Operation.LT));
        Evaluator evaluator = new Evaluator(SCHEMA.asStruct(), actual);
        Assertions.assertFalse(evaluator.eval(row("a", 1, 0L)));
        Assertions.assertTrue(evaluator.eval(row("a", 0, 0L)));
    }

    @Test
    public void testSkippedOrBranchChargesExclusionAndStringBudgets() {
        ScalarOperator negated = new CompoundPredicateOperator(NOT, eq(I, ConstantOperator.createInt(1)));
        List<ScalarOperator> exclusions = new ArrayList<>();
        for (int i = 0; i < 16; i++) {
            exclusions.add(ne(S, text("blocked" + i)));
        }
        ScalarOperator failed = or(negated, disjunction(exclusions, 0, exclusions.size()));
        ScalarOperator tail = or(ne(N, ConstantOperator.createBigint(9)), eq(I, ConstantOperator.createInt(7)));
        Expression actual = converter.convert(List.of(failed, tail), context());
        Assertions.assertEquals(0, count(actual, Expression.Operation.LT),
                "Early failure must not preserve sixteen exclusion slots for later roots");

        exclusions.clear();
        for (int i = 0; i < 4; i++) {
            exclusions.add(ne(S, text(Integer.toString(i).repeat(256))));
        }
        failed = or(negated, disjunction(exclusions, 0, exclusions.size()));
        ScalarOperator stringTail = or(ne(S, text("a")), eq(I, ConstantOperator.createInt(7)));
        actual = converter.convert(List.of(failed, stringTail, tail), context());
        Assertions.assertEquals(1, count(actual, Expression.Operation.LT),
                "The skipped strings exhaust their budget, without consuming the integer tail's eligibility");
        Evaluator evaluator = new Evaluator(SCHEMA.asStruct(), actual);
        Assertions.assertTrue(evaluator.eval(row("other", 7, 9L)));
    }

    @Test
    public void testFailedOrStillAllowsLaterCandidateWithinBudget() {
        ScalarOperator failed = or(new CompoundPredicateOperator(NOT, eq(I, ConstantOperator.createInt(1))),
                ne(S, text("a")));
        ScalarOperator valid = or(ne(N, ConstantOperator.createBigint(9)), eq(I, ConstantOperator.createInt(7)));
        Expression actual = converter.convert(List.of(failed, valid), context());
        Assertions.assertEquals(1, count(actual, Expression.Operation.LT));
        Assertions.assertTrue(new Evaluator(SCHEMA.asStruct(), actual).eval(row("other", 7, 9L)));
    }

    @Test
    public void testRepeatedFailedOrRootsDoNotReconvertTheirRightBranches() {
        CountingComparison skipped = new CountingComparison(BinaryType.NE, S, text("a"));
        ScalarOperator failed = or(new CompoundPredicateOperator(NOT, eq(I, ConstantOperator.createInt(1))), skipped);
        Expression actual = converter.convert(java.util.Collections.nCopies(1000, failed), context());
        Assertions.assertEquals(1000, skipped.visits);
        Assertions.assertEquals(0, count(actual, Expression.Operation.LT));
    }

    @Test
    public void testLongLikeDoesNotReconvertButOrdinaryLikeStillRefines() {
        CountingLike longLike = new CountingLike(text("x".repeat(1024 * 1024) + "%"));
        Expression actual = convert(or(ne(S, text("a")), longLike));
        Assertions.assertEquals(1, longLike.visits, "Do not copy a huge LIKE prefix into the supplement");
        Assertions.assertEquals(0, count(actual, Expression.Operation.LT));
        Assertions.assertTrue(new Evaluator(SCHEMA.asStruct(), actual).eval(row("other", 0, 0L)));

        CountingLike boundary = new CountingLike(text("x".repeat(4095) + "%"));
        actual = convert(or(ne(S, text("a")), boundary));
        Assertions.assertEquals(2, boundary.visits);
        Assertions.assertEquals(1, count(actual, Expression.Operation.LT));
        Assertions.assertFalse(new Evaluator(SCHEMA.asStruct(), actual).eval(row("a", 0, 0L)));
        Assertions.assertTrue(new Evaluator(SCHEMA.asStruct(), actual).eval(row("other", 0, 0L)));
    }

    @Test
    public void testLikeCopyBudgetIsSharedButLargeEqualityIsNotRejected() {
        List<ScalarOperator> roots = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            roots.add(or(ne(S, text("a" + i)), new CountingLike(text("x".repeat(2047) + "%"))));
        }
        Assertions.assertEquals(2, count(converter.convert(roots, context()), Expression.Operation.LT));
        CountingComparison largeEquality = new CountingComparison(BinaryType.EQ, S,
                text("x".repeat(1024 * 1024)));
        Expression actual = convert(or(ne(S, text("a")), largeEquality));
        Assertions.assertEquals(2, largeEquality.visits, "EQ reuses its literal; it is not a LIKE payload copy");
        Assertions.assertEquals(1, count(actual, Expression.Operation.LT));
    }

    @Test
    public void testConsolidatedLikeSourcesKeepTheirNativePruningAndCopyBudget() {
        ConnectContext previous = ConnectContext.get();
        try {
            new ConnectContext().setThreadLocalInfo();
            LikePredicateOperator shortSources = LikePredicateOperator.consolidatedLikes(S, text("left.*|right.*"),
                    List.of(new CountingLike(text("left_%")), new CountingLike(text("right_%"))));
            Expression shortResult = convert(or(ne(S, text("a")), shortSources));
            Assertions.assertEquals(1, count(shortResult, Expression.Operation.LT));
            Evaluator rows = new Evaluator(SCHEMA.asStruct(), shortResult);
            Assertions.assertTrue(rows.eval(row("left_match", 0, 0L)));
            Assertions.assertFalse(rows.eval(row("a", 0, 0L)));

            LikePredicateOperator largeSources = LikePredicateOperator.consolidatedLikes(S, text("large.*"),
                    List.of(new CountingLike(text("x".repeat(1024 * 1024) + "_%"))));
            Expression nativeOnly = convert(or(ne(S, text("a")), largeSources));
            Assertions.assertEquals(0, count(nativeOnly, Expression.Operation.LT),
                    "Do not copy a large source LIKE again just because its REGEXP literal is short");
            Assertions.assertEquals(1, count(nativeOnly, Expression.Operation.STARTS_WITH),
                    "The native consolidated LIKE filter remains intact when the optional pass stops");
            Assertions.assertTrue(new Evaluator(SCHEMA.asStruct(), nativeOnly).eval(row("other", 0, 0L)));

            String largeRegex = "x".repeat(1024 * 1024);
            LikePredicateOperator copiedRegex = LikePredicateOperator.consolidatedLikes(S, text(largeRegex),
                    List.of(new CountingLike(text("short_%"))))
                    .withChildren(List.of(S, text(new String(largeRegex.toCharArray()))));
            Expression boundedProof = convert(or(ne(S, text("a")), copiedRegex));
            Assertions.assertEquals(0, count(boundedProof, Expression.Operation.LT),
                    "Bound revalidation of an equal but copied REGEXP before reading the source proof");
            Assertions.assertEquals(1, count(boundedProof, Expression.Operation.STARTS_WITH));
        } finally {
            if (previous == null) {
                ConnectContext.remove();
            } else {
                previous.setThreadLocalInfo();
            }
        }
    }

    @Test
    public void testRecoveryCoexistsWithExistingExclusionGatesAndResetsBetweenCalls() {
        ScalarOperator recovery = or(ne(text("a"), S), eq(I, ConstantOperator.createInt(7)));
        ScalarOperator multi = new InPredicateOperator(true, List.of(S, text("x"), text("y")));
        ScalarOperator single = ne(N, ConstantOperator.createBigint(9));
        Expression actual = converter.convert(List.of(multi, single, recovery), context());
        And root = (And) actual;
        Assertions.assertEquals(0, count(((And) root.left()).left(), Expression.Operation.LT),
                "Native predicates remain before both existing and OR supplements");
        Assertions.assertEquals(4, count(actual, Expression.Operation.LT));
        Evaluator evaluator = new Evaluator(SCHEMA.asStruct(), actual);
        Assertions.assertFalse(evaluator.eval(row("a", 0, 10L)));
        Assertions.assertTrue(evaluator.eval(row("a", 7, 10L)));
        Assertions.assertFalse(evaluator.eval(row("x", 7, 10L)));
        Assertions.assertFalse(evaluator.eval(row("a", 7, 9L)));

        List<ScalarOperator> many = new ArrayList<>();
        for (int i = 0; i < 32; i++) {
            many.add(or(ne(S, text("blocked" + i)), eq(I, ConstantOperator.createInt(7))));
        }
        converter.convert(many, context());
        Assertions.assertEquals(1, count(convert(recovery), Expression.Operation.LT),
                "A reused converter must not retain the previous call's budget");
    }

    @Test
    public void testNativeBindingFailureIsNotRecoveredByOptionalRefinement() {
        CountingComparison normal = new CountingComparison(BinaryType.NE, S, text("a"));
        ColumnRefOperator synthetic = new ColumnRefOperator(99, IntegerType.BIGINT, IcebergTable.ROW_ID, true);
        Expression actual = convert(or(normal, eq(synthetic, ConstantOperator.createBigint(7))));
        Assertions.assertEquals(Expression.Operation.TRUE, actual.op());
        Assertions.assertEquals(1, normal.visits, "Native binding failure must not enter optional conversion");
    }

    private static ScalarOperator disjunction(List<ScalarOperator> values, int start, int end) {
        if (end - start == 1) {
            return values.get(start);
        }
        int middle = start + (end - start) / 2;
        return or(disjunction(values, start, middle), disjunction(values, middle, end));
    }

    private static class CountingComparison extends BinaryPredicateOperator {
        private int visits;

        CountingComparison(BinaryType type, ScalarOperator left, ScalarOperator right) {
            super(type, left, right);
        }

        @Override
        public <R, C> R accept(ScalarOperatorVisitor<R, C> visitor, C context) {
            visits++;
            return super.accept(visitor, context);
        }
    }

    private static class CountingLike extends LikePredicateOperator {
        private int visits;

        CountingLike(ScalarOperator pattern) {
            super(LikeType.LIKE, S, pattern);
        }

        @Override
        public <R, C> R accept(ScalarOperatorVisitor<R, C> visitor, C context) {
            visits++;
            return super.accept(visitor, context);
        }
    }

    private Expression convert(ScalarOperator predicate) {
        return converter.convert(List.of(predicate), context());
    }

    private static ScalarOperatorToIcebergExpr.IcebergContext context() {
        return new ScalarOperatorToIcebergExpr.IcebergContext(SCHEMA.asStruct());
    }

    private static ConstantOperator text(String s) {
        return ConstantOperator.createVarchar(s);
    }

    private static ScalarOperator ne(ScalarOperator a, ScalarOperator b) {
        return new BinaryPredicateOperator(BinaryType.NE, a, b);
    }

    private static ScalarOperator eq(ScalarOperator a, ScalarOperator b) {
        return new BinaryPredicateOperator(BinaryType.EQ, a, b);
    }

    private static ScalarOperator or(ScalarOperator a, ScalarOperator b) {
        return new CompoundPredicateOperator(OR, a, b);
    }

    private static ScalarOperator and(ScalarOperator a, ScalarOperator b) {
        return new CompoundPredicateOperator(AND, a, b);
    }

    private static GenericRecord row(String s, Integer i, Long n) {
        GenericRecord row = GenericRecord.create(SCHEMA);
        row.setField("s", s);
        row.setField("i", i);
        row.setField("n", n);
        return row;
    }

    private static DataFile file(List<GenericRecord> rows, boolean unknownNulls, boolean missingBounds) {
        Map<Integer, Long> counts = new HashMap<>();
        Map<Integer, Long> nulls = new HashMap<>();
        Map<Integer, ByteBuffer> lower = new HashMap<>();
        Map<Integer, ByteBuffer> upper = new HashMap<>();
        for (int pos = 0; pos < SCHEMA.columns().size(); pos++) {
            Types.NestedField field = SCHEMA.columns().get(pos);
            List<Object> values = new ArrayList<>();
            long numNulls = 0;
            for (GenericRecord row : rows) {
                Object value = row.get(pos, Object.class);
                if (value == null) {
                    ++numNulls;
                } else {
                    values.add(value);
                }
            }
            counts.put(field.fieldId(), (long) rows.size());
            if (!unknownNulls) {
                nulls.put(field.fieldId(), numNulls);
            }
            if (!missingBounds && !values.isEmpty()) {
                Type type = field.type();
                values.sort(Comparators.forType(type.asPrimitiveType()));
                lower.put(field.fieldId(), Conversions.toByteBuffer(type, values.get(0)));
                upper.put(field.fieldId(), Conversions.toByteBuffer(type, values.get(values.size() - 1)));
            }
        }
        return DataFiles.builder(PartitionSpec.unpartitioned()).withPath("fixture.parquet").withFileSizeInBytes(100)
                .withMetrics(new Metrics((long) rows.size(), null, counts, unknownNulls ? null : nulls, null, lower, upper))
                .build();
    }

    private static int count(Expression expression, Expression.Operation operation) {
        if (expression.op() == Expression.Operation.AND) {
            And and = (And) expression;
            return count(and.left(), operation) + count(and.right(), operation);
        }
        if (expression.op() == Expression.Operation.OR) {
            org.apache.iceberg.expressions.Or or = (org.apache.iceberg.expressions.Or) expression;
            return count(or.left(), operation) + count(or.right(), operation);
        }
        return expression.op() == operation ? 1 : 0;
    }
}
