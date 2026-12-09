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

import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.operator.scalar.SubfieldOperator;
import com.starrocks.sql.optimizer.rule.tree.VariantPathRewriteRule;
import com.starrocks.type.AnyStructType;
import com.starrocks.type.DateType;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.TypeFactory;
import com.starrocks.type.VarcharType;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.GenericRecord;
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

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

import static com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator.CompoundType.AND;
import static com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator.CompoundType.NOT;
import static com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator.CompoundType.OR;

public class IcebergExclusionRangeTest {
    private static final String BMP_AFTER_SURROGATES = String.valueOf((char) 0xE000);
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.optional(1, "s", Types.StringType.get()),
            Types.NestedField.optional(2, "i", Types.IntegerType.get()),
            Types.NestedField.optional(3, "n", Types.LongType.get()));
    private static final ColumnRefOperator S = new ColumnRefOperator(1, VarcharType.VARCHAR, "s", true);
    private static final ColumnRefOperator I = new ColumnRefOperator(2, IntegerType.INT, "i", true);
    private static final ColumnRefOperator N = new ColumnRefOperator(3, IntegerType.BIGINT, "n", true);
    private final ScalarOperatorToIcebergExpr converter = new ScalarOperatorToIcebergExpr();

    @Test
    public void testStringNotInRetainsNativeFilterAndRejectsNullRows() {
        Expression actual = convert(notIn(S, "c", "a"));
        Assertions.assertTrue(actual.toString().contains(Expressions.notIn("s", "c", "a").toString()));
        Evaluator evaluator = new Evaluator(SCHEMA.asStruct(), actual);
        PartitionSpec identity = PartitionSpec.builderFor(SCHEMA).identity("s").build();
        Evaluator partitions = new Evaluator(identity.partitionType(), Projections.inclusive(identity).project(actual));
        for (String value : new String[] {null, "", "a", "aa", "b", "c", "d"}) {
            Assertions.assertEquals(value != null && !List.of("a", "c").contains(value), evaluator.eval(row(value)),
                    String.valueOf(value));
            PartitionData partition = new PartitionData(identity.partitionType());
            partition.set(0, value);
            Assertions.assertEquals(value != null && !List.of("a", "c").contains(value), partitions.eval(partition),
                    "partition: " + value);
        }
        Assertions.assertEquals(((org.apache.iceberg.expressions.And) convert(notIn(S, "a", "c"))).right().toString(),
                ((org.apache.iceberg.expressions.And) convert(notIn(S, "c", "a"))).right().toString());
    }

    @Test
    public void testMainSdkNullableAndUnknownNullCountsGain() {
        Expression nativeFilter = Expressions.notIn("s", "a", "c");
        InclusiveMetricsEvaluator nativeEval = new InclusiveMetricsEvaluator(SCHEMA, nativeFilter);
        InclusiveMetricsEvaluator improved = new InclusiveMetricsEvaluator(SCHEMA, convert(notIn(S, "a", "c")));
        // Iceberg 1.12 already prunes an excluded constant when it knows there are no NULLs.
        DataFile nonNull = stringFile("nonnull", "a", "a", 10L, 0L, true);
        Assertions.assertFalse(nativeEval.eval(nonNull));
        Assertions.assertFalse(improved.eval(nonNull));
        for (DataFile file : List.of(stringFile("mixed-null", "a", "a", 10L, 4L, true),
                stringFile("all-null", null, null, 10L, 10L, true),
                stringFile("unknown-null", "a", "a", 10L, null, true),
                stringFile("unknown-counts", "a", "a", 10L, null, false))) {
            Assertions.assertTrue(nativeEval.eval(file), file.path().toString());
            Assertions.assertFalse(improved.eval(file), file.path().toString());
        }
        for (DataFile file : List.of(stringFile("valid", "b", "b", 10L, 0L, true),
                stringFile("spans", "a", "c", 10L, 0L, true),
                stringFile("missing", null, null, 10L, null, false),
                stringFile("truncated-bounds", "a", "d", 10L, null, false))) {
            Assertions.assertTrue(improved.eval(file), file.path().toString());
        }
    }

    @Test
    public void testNotEqualKeepsNativePredicate() {
        ScalarOperator scalar = new BinaryPredicateOperator(BinaryType.NE, S, ConstantOperator.createVarchar("a"));
        Expression actual = convert(scalar);
        Assertions.assertTrue(actual.toString().contains(Expressions.notEqual("s", "a").toString()));
        Assertions.assertEquals(1, count(actual, Expression.Operation.LT));
        Assertions.assertEquals(1, count(actual, Expression.Operation.GT));
        Assertions.assertFalse(new InclusiveMetricsEvaluator(SCHEMA, actual)
                .eval(stringFile("a-and-null", "a", "a", 10L, 2L, true)));
    }

    @Test
    public void testIntegerBoundsAndNullFilesPruneWithoutOverflow() {
        for (ColumnRefOperator column : List.of(I, N)) {
            long min = column == I ? Integer.MIN_VALUE : Long.MIN_VALUE;
            long max = column == I ? Integer.MAX_VALUE : Long.MAX_VALUE;
            Expression actual = convert(numberNotIn(column, min, 0, max));
            Assertions.assertEquals(3, count(actual, Expression.Operation.LT));
            Assertions.assertEquals(3, count(actual, Expression.Operation.GT));
            Evaluator rows = new Evaluator(SCHEMA.asStruct(), actual);
            for (Long value : Arrays.asList(null, min, min + 1, -1L, 0L, 1L, max - 1, max)) {
                boolean expected = value != null && value != min && value != 0 && value != max;
                Assertions.assertEquals(expected, rows.eval(numberRow(column, value)), column + ": " + value);
            }
            InclusiveMetricsEvaluator evaluator = new InclusiveMetricsEvaluator(SCHEMA, actual);
            for (long excluded : new long[] {min, 0, max}) {
                for (Long nulls : Arrays.asList(0L, 4L, null)) {
                    Assertions.assertFalse(evaluator.eval(numberFile(column, excluded, excluded, 10, nulls, true)));
                }
            }
            Assertions.assertFalse(evaluator.eval(numberFile(column, null, null, 10, 10L, true)));
            Assertions.assertTrue(evaluator.eval(numberFile(column, -1L, 1L, 10, 0L, true)));
            Assertions.assertTrue(evaluator.eval(numberFile(column, null, null, 10, null, false)));
            ConstantOperator zero = column == I ? ConstantOperator.createInt(0) : ConstantOperator.createBigint(0);
            Assertions.assertTrue(convert(new BinaryPredicateOperator(BinaryType.NE, column, zero)).toString()
                    .contains(Expressions.notEqual(column.getName(), integerValue(column, 0)).toString()));
        }
    }

    @Test
    public void testIntegerRawListLimitsAndDuplicates() {
        for (ColumnRefOperator column : List.of(I, N)) {
            for (int size : new int[] {1, 2, 16, 17, 20, 29, 32, 33, 1000}) {
                long[] values = new long[size];
                for (int i = 0; i < size; i++) {
                    values[i] = i * 2L;
                }
                Expression actual = convert(numberNotIn(column, values));
                Assertions.assertEquals(size <= 32 ? size : 0,
                        count(actual, Expression.Operation.LT), column + ": " + size);
                Assertions.assertEquals(size <= 32 ? size : 0,
                        count(actual, Expression.Operation.GT), column + ": " + size);
                if (size <= 32) {
                    Assertions.assertTrue(depth(actual) <= 18);
                }
            }
            for (int size : new int[] {2, 32, 33, 1000}) {
                long[] duplicates = new long[size];
                Arrays.fill(duplicates, 7);
                Expression actual = convert(numberNotIn(column, duplicates));
                Assertions.assertEquals(0, count(actual, Expression.Operation.LT));
                Assertions.assertEquals(0, count(actual, Expression.Operation.GT));
            }
        }
    }

    @Test
    public void testIntegerLiteralWidthsAndBigintPrecision() {
        Expression ints = convert(new InPredicateOperator(true, List.of(I,
                ConstantOperator.createTinyInt((byte) -3), ConstantOperator.createSmallInt((short) 2),
                ConstantOperator.createBigint(5))));
        Assertions.assertEquals(3, count(ints, Expression.Operation.LT));
        Evaluator intRows = new Evaluator(SCHEMA.asStruct(), ints);
        Assertions.assertFalse(intRows.eval(numberRow(I, -3L)));
        Assertions.assertTrue(intRows.eval(numberRow(I, -2L)));
        long beyondDouble = 9007199254740993L;
        InPredicateOperator source = new InPredicateOperator(true, List.of(N, ConstantOperator.createInt(-1),
                ConstantOperator.createBigint(beyondDouble),
                ConstantOperator.createLargeInt(BigInteger.valueOf(Long.MIN_VALUE))));
        String before = source.toString();
        List<ScalarOperator> children = new ArrayList<>(source.getChildren());
        Expression longs = convert(source);
        Assertions.assertEquals(3, count(longs, Expression.Operation.LT));
        Evaluator longRows = new Evaluator(SCHEMA.asStruct(), longs);
        Assertions.assertFalse(longRows.eval(numberRow(N, beyondDouble)));
        Assertions.assertTrue(longRows.eval(numberRow(N, beyondDouble - 1)));
        Assertions.assertTrue(longRows.eval(numberRow(N, beyondDouble + 1)));
        Assertions.assertFalse(longRows.eval(numberRow(N, Long.MIN_VALUE)));
        Assertions.assertEquals(before, source.toString());
        for (int i = 0; i < children.size(); i++) {
            Assertions.assertSame(children.get(i), source.getChild(i));
        }
    }

    @Test
    public void testUnsafeIntegerLiteralsKeepNativeFallback() {
        List<ConstantOperator> invalidInts = List.of(ConstantOperator.createBigint((long) Integer.MAX_VALUE + 1),
                ConstantOperator.createBigint((long) Integer.MIN_VALUE - 1),
                ConstantOperator.createLargeInt(BigInteger.ONE.shiftLeft(63)),
                ConstantOperator.createDouble(1.5), ConstantOperator.createFloat(1),
                ConstantOperator.createDecimal(new BigDecimal("1.00"),
                        TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL32, 5, 2)),
                ConstantOperator.createVarchar("1"));
        for (ColumnRefOperator column : List.of(I, N)) {
            for (ConstantOperator invalid : invalidInts) {
                if (column == N && invalid.getType().isBigint()) {
                    continue; // Every BIGINT literal is exactly representable by the matching LONG schema.
                }
                Expression actual = convert(new InPredicateOperator(true,
                        List.of(column, ConstantOperator.createInt(0), invalid)));
                Assertions.assertEquals(0, count(actual, Expression.Operation.LT), invalid.toString());
                Assertions.assertEquals(0, count(actual, Expression.Operation.GT), invalid.toString());
            }
            Expression withNull = convert(new InPredicateOperator(true,
                    List.of(column, ConstantOperator.createInt(0), ConstantOperator.createNull(column.getType()))));
            Assertions.assertEquals(0, count(withNull, Expression.Operation.LT));
            ScalarOperator cast = new CastOperator(column.getType(), ConstantOperator.createInt(7));
            Assertions.assertEquals(0, count(convert(new InPredicateOperator(true,
                    List.of(column, ConstantOperator.createInt(0), cast))), Expression.Operation.LT));
        }
    }

    @Test
    public void testIntegerStrictNotOrAndSchemaGuards() {
        ScalarOperator exclusion = numberNotIn(N, 1, 3);
        Expression nativeFilter = Expressions.notIn("n", 1L, 3L);
        Assertions.assertEquals(nativeFilter.toString(), converter.convertStrict(List.of(exclusion), context()).toString());
        Assertions.assertEquals(Expressions.not(nativeFilter).toString(),
                convert(new CompoundPredicateOperator(NOT, exclusion)).toString());
        ScalarOperator other = new BinaryPredicateOperator(BinaryType.EQ, I, ConstantOperator.createInt(7));
        ScalarOperator mixedWidths = new InPredicateOperator(true,
                List.of(N, ConstantOperator.createInt(1), ConstantOperator.createBigint(3)));
        Expression or = convert(new CompoundPredicateOperator(OR, mixedWidths, other));
        Assertions.assertEquals(0, count(or, Expression.Operation.LT));
        GenericRecord matchingOther = numberRow(N, 1L);
        matchingOther.setField("i", 7);
        Assertions.assertTrue(new Evaluator(SCHEMA.asStruct(), or).eval(matchingOther));
        Assertions.assertNull(converter.convertStrict(List.of(mixedWidths), context()));
        ColumnRefOperator intOnLong = new ColumnRefOperator(3, IntegerType.INT, "n", true);
        Assertions.assertEquals(0, count(convert(numberNotIn(intOnLong, 1, 3)), Expression.Operation.LT));
        ColumnRefOperator synthetic = new ColumnRefOperator(3, IntegerType.BIGINT, "n", true);
        synthetic.setHints(List.of(VariantPathRewriteRule.COLUMN_REF_HINT));
        Assertions.assertEquals(Expression.Operation.TRUE, convert(numberNotIn(synthetic, 1, 3)).op());
        ScalarOperator cast = new CastOperator(IntegerType.BIGINT, N);
        Expression castFilter = convert(new InPredicateOperator(true, List.of(cast,
                ConstantOperator.createBigint(1), ConstantOperator.createBigint(3))));
        Assertions.assertEquals(0, count(castFilter, Expression.Operation.LT));
    }

    @Test
    public void testIntegerPerConversionBudgetAndBaseGate() {
        List<ScalarOperator> predicates = new ArrayList<>();
        for (int p = 0; p < 5; p++) {
            long[] values = new long[32];
            for (int i = 0; i < values.length; i++) {
                values[i] = p * 100L + i;
            }
            predicates.add(numberNotIn(N, values));
        }
        Expression limited = converter.convert(predicates, context());
        org.apache.iceberg.expressions.And root = (org.apache.iceberg.expressions.And) limited;
        Assertions.assertEquals(0, count(root.left(), Expression.Operation.LT));
        Assertions.assertEquals(128, count(root.right(), Expression.Operation.LT));
        Assertions.assertEquals(128, count(root.right(), Expression.Operation.GT));
        Assertions.assertEquals(2, count(convert(numberNotIn(N, 1, 3)), Expression.Operation.LT));
    }

    @Test
    public void testRandomIntegerFilesAndPartitionProjectionsAreSound() {
        java.util.Random random = new java.util.Random(158132L);
        for (ColumnRefOperator column : List.of(I, N)) {
            List<Long> domain = new ArrayList<>(List.of(-100L, -3L, -1L, 0L, 1L, 2L, 3L, 4L, 100L));
            if (column == I) {
                domain.addAll(List.of((long) Integer.MIN_VALUE, (long) Integer.MAX_VALUE));
            } else {
                domain.addAll(List.of(Long.MIN_VALUE, Long.MAX_VALUE, 9007199254740992L, 9007199254740993L));
            }
            for (int trial = 0; trial < 200; trial++) {
                List<Long> shuffled = new ArrayList<>(domain);
                java.util.Collections.shuffle(shuffled, random);
                List<Long> excluded = shuffled.subList(0, 2 + random.nextInt(6));
                Expression actual = convert(numberNotIn(column, excluded.stream().mapToLong(Long::longValue).toArray()));
                Evaluator rows = new Evaluator(SCHEMA.asStruct(), actual);
                for (Long value : domain) {
                    Assertions.assertEquals(!excluded.contains(value), rows.eval(numberRow(column, value)));
                }
                Assertions.assertFalse(rows.eval(numberRow(column, null)));
                List<Long> fileRows = new ArrayList<>();
                for (int n = 1 + random.nextInt(12); n > 0; n--) {
                    fileRows.add(domain.get(random.nextInt(domain.size())));
                }
                fileRows.sort(Long::compare);
                long nulls = random.nextBoolean() ? 3 : 0;
                DataFile file = numberFile(column, fileRows.get(0), fileRows.get(fileRows.size() - 1),
                        fileRows.size() + nulls, trial % 3 == 0 ? null : nulls, trial % 4 != 0);
                if (fileRows.stream().anyMatch(v -> !excluded.contains(v))) {
                    Assertions.assertTrue(new InclusiveMetricsEvaluator(SCHEMA, actual).eval(file));
                }
            }
            Expression filter = convert(numberNotIn(column, -3, 1, 4));
            for (PartitionSpec spec : List.of(PartitionSpec.builderFor(SCHEMA).identity(column.getName()).build(),
                    PartitionSpec.builderFor(SCHEMA).bucket(column.getName(), 8).build(),
                    PartitionSpec.builderFor(SCHEMA).truncate(column.getName(), 3).build())) {
                Evaluator partition = new Evaluator(spec.partitionType(), Projections.inclusive(spec).project(filter));
                org.apache.iceberg.PartitionKey key = new org.apache.iceberg.PartitionKey(spec, SCHEMA);
                for (long value : new long[] {-100, -4, -2, 0, 2, 3, 5, 100}) {
                    key.partition(numberRow(column, value));
                    Assertions.assertTrue(partition.eval(key), spec + ": " + value);
                }
            }
        }
    }

    @Test
    public void testTwelveValueSdkNullablePruning() {
        String[] excluded = new String[12];
        for (int i = 0; i < excluded.length; i++) {
            excluded[i] = String.format("blocked%02d", i);
        }
        Expression actual = convert(notIn(S, excluded));
        InclusiveMetricsEvaluator nativeEval = new InclusiveMetricsEvaluator(SCHEMA, Expressions.notIn("s", excluded));
        InclusiveMetricsEvaluator evaluator = new InclusiveMetricsEvaluator(SCHEMA, actual);
        DataFile excludedAndNull = stringFile("blocked-and-null", "blocked03", "blocked03", 10L, 3L, true);
        Assertions.assertTrue(nativeEval.eval(excludedAndNull));
        Assertions.assertFalse(evaluator.eval(excludedAndNull));
        Assertions.assertTrue(evaluator.eval(stringFile("valid-between", "blocked03a", "blocked03a", 10L, 0L, true)));
        Assertions.assertTrue(evaluator.eval(stringFile("unknown", null, null, 10L, null, false)));
    }

    @Test
    public void testUnicodeUsesSqlUtf8Order() {
        List<String> ordered = new ArrayList<>(List.of("", "a", "a ", "é", "中", BMP_AFTER_SURROGATES, "😀", "😁"));
        Comparator<String> utf8 = (a, b) -> Arrays.compareUnsigned(a.getBytes(StandardCharsets.UTF_8),
                b.getBytes(StandardCharsets.UTF_8));
        ordered.sort(utf8);
        Comparator<CharSequence> sdk = Comparators.charSequences();
        for (String a : ordered) {
            for (String b : ordered) {
                Assertions.assertEquals(Integer.signum(utf8.compare(a, b)), Integer.signum(sdk.compare(a, b)));
            }
        }
        // Natural Java UTF-16 ordering puts a supplementary character before U+E000; SQL UTF-8 does not.
        Assertions.assertTrue("😀".compareTo(BMP_AFTER_SURROGATES) < 0);
        Expression filter = convert(notIn(S, "😀", BMP_AFTER_SURROGATES, ""));
        Evaluator evaluator = new Evaluator(SCHEMA.asStruct(), filter);
        for (String value : ordered) {
            Assertions.assertEquals(!List.of("😀", BMP_AFTER_SURROGATES, "").contains(value), evaluator.eval(row(value)), value);
        }
    }

    @Test
    public void testNoMatchingFileLostForNullableStringFixtures() {
        String[] values = {"", "a", "b", "c", BMP_AFTER_SURROGATES, "😀"};
        InclusiveMetricsEvaluator evaluator = new InclusiveMetricsEvaluator(SCHEMA, convert(notIn(S, "a", "c", "😀")));
        Comparator<CharSequence> comparator = Comparators.charSequences();
        for (int mask = 1; mask < (1 << values.length); mask++) {
            List<String> rows = new ArrayList<>();
            for (int i = 0; i < values.length; i++) {
                if ((mask & (1 << i)) != 0) {
                    rows.add(values[i]);
                }
            }
            rows.sort(comparator);
            boolean hasMatch = rows.stream().anyMatch(s -> !List.of("a", "c", "😀").contains(s));
            for (long nulls : new long[] {0, 3}) {
                DataFile file = stringFile("mask-" + mask + "-" + nulls, rows.get(0), rows.get(rows.size() - 1),
                        rows.size() + nulls, nulls, true);
                if (hasMatch) {
                    Assertions.assertTrue(evaluator.eval(file), file.path().toString());
                }
            }
        }
    }

    @Test
    public void testNotOrAndStrictDoNotUseSqlDomainRanges() {
        ScalarOperator exclusion = notIn(S, "a", "c");
        ScalarOperator id = new BinaryPredicateOperator(BinaryType.EQ, I, ConstantOperator.createInt(1));
        Expression nativeFilter = Expressions.notIn("s", "a", "c");
        Assertions.assertEquals(nativeFilter.toString(), converter.convertStrict(List.of(exclusion), context()).toString());
        Assertions.assertEquals(Expressions.not(nativeFilter).toString(),
                convert(new CompoundPredicateOperator(NOT, exclusion)).toString());
        Assertions.assertEquals(Expressions.or(nativeFilter, Expressions.equal("i", 1)).toString(),
                convert(new CompoundPredicateOperator(OR, exclusion, id)).toString());
        Expression and = convert(new CompoundPredicateOperator(AND, exclusion, id));
        Assertions.assertTrue(and.toString().contains("<"), and.toString());
        // A matching OR branch must retain rows whose string is excluded by the other branch.
        Evaluator evaluator = new Evaluator(SCHEMA.asStruct(),
                convert(new CompoundPredicateOperator(OR, exclusion, id)));
        GenericRecord row = row("a");
        row.setField("i", 1);
        Assertions.assertTrue(evaluator.eval(row));
        Assertions.assertEquals(nativeFilter.toString(), converter.convert(List.of(exclusion),
                new ScalarOperatorToIcebergExpr.IcebergContext(SCHEMA.asStruct(), true, false)).toString());
    }

    @Test
    public void testRawValueBoundariesAndBoundedDecisionTree() {
        for (int size : new int[] {1, 2, 12, 16, 17, 32, 33}) {
            String[] values = new String[size];
            for (int i = 0; i < size; i++) {
                values[i] = String.format("value%02d", i);
            }
            Expression actual = convert(notIn(S, values));
            if (size > 16) {
                Assertions.assertEquals(Expressions.notIn("s", values).toString(), actual.toString());
            } else {
                Assertions.assertEquals(size, count(actual, Expression.Operation.LT));
                Assertions.assertEquals(size, count(actual, Expression.Operation.GT));
                Assertions.assertTrue(depth(actual) <= 15, "Endpoint guards plus balanced decisions must remain bounded");
            }
        }
    }

    @Test
    public void testDuplicateValuesKeepNativePredicate() {
        for (int inputSize : new int[] {2, 16, 256}) {
            String[] repeated = new String[inputSize];
            Arrays.fill(repeated, "only");
            Assertions.assertEquals(Expressions.notIn("s", repeated).toString(), convert(notIn(S, repeated)).toString());
        }
        Assertions.assertEquals(Expressions.notIn("s", "a", "c", "a", "c").toString(),
                convert(notIn(S, "a", "c", "a", "c")).toString());
    }

    @Test
    public void testRawInputAndLiteralLengthBudgets() {
        List<ScalarOperator> repeated = new ArrayList<>(List.of(S));
        for (int i = 0; i < 256; i++) {
            repeated.add(ConstantOperator.createVarchar(i % 2 == 0 ? "a" : "c"));
        }
        Assertions.assertEquals(Expression.Operation.NOT_IN, convert(new InPredicateOperator(true, repeated)).op());
        repeated.add(ConstantOperator.createVarchar("a"));
        Assertions.assertEquals(Expression.Operation.NOT_IN, convert(new InPredicateOperator(true, repeated)).op());
        Assertions.assertEquals(2, count(convert(notIn(S, "a".repeat(256), "b")), Expression.Operation.LT));
        Assertions.assertEquals(Expression.Operation.NOT_IN, convert(notIn(S, "a".repeat(257), "b")).op());
    }

    @Test
    public void testPerConversionValueAndStringBudgets() {
        List<ScalarOperator> predicates = new ArrayList<>();
        for (int i = 0; i < 9; i++) {
            String[] values = new String[16];
            for (int j = 0; j < values.length; j++) {
                values[j] = String.format("p%02d_%02d", i, j);
            }
            predicates.add(notIn(S, values));
        }
        Expression limited = converter.convert(predicates, context());
        Assertions.assertEquals(128, count(limited, Expression.Operation.LT));
        Assertions.assertEquals(128, count(limited, Expression.Operation.GT));
        predicates.clear();
        for (int i = 0; i < 9; i++) {
            predicates.add(notIn(S, "a".repeat(252) + String.format("%04d", i * 2),
                    "a".repeat(252) + String.format("%04d", i * 2 + 1)));
        }
        limited = converter.convert(predicates, context());
        Assertions.assertEquals(16, count(limited, Expression.Operation.LT));
        Assertions.assertEquals(16, count(limited, Expression.Operation.GT));
        // Each conversion has a fresh budget; a previous query must not disable later pruning.
        Assertions.assertEquals(2, count(convert(notIn(S, "a", "c")), Expression.Operation.LT));
    }

    @Test
    public void testAllNativePredicatesPrecedeSupplement() {
        ScalarOperator exclusion = notIn(S, "a", "c");
        ScalarOperator positive = new BinaryPredicateOperator(BinaryType.EQ, I, ConstantOperator.createInt(7));
        for (List<ScalarOperator> predicates : List.of(List.of(exclusion, positive), List.of(positive, exclusion))) {
            Expression actual = converter.convert(predicates, context());
            org.apache.iceberg.expressions.And root = (org.apache.iceberg.expressions.And) actual;
            Expression expectedBase = Expressions.and(predicates.get(0) == exclusion
                            ? Expressions.notIn("s", "a", "c") : Expressions.equal("i", 7),
                    predicates.get(1) == exclusion ? Expressions.notIn("s", "a", "c") : Expressions.equal("i", 7));
            Assertions.assertEquals(expectedBase.toString(), root.left().toString());
            Assertions.assertTrue(root.right().toString().contains("not_null"), root.right().toString());
        }
    }

    @Test
    public void testMultipleSupplementsShareOneBaseGate() {
        ScalarOperator a = notIn(S, "a", "c");
        ScalarOperator b = notIn(S, "b", "d");
        ScalarOperator positive = new BinaryPredicateOperator(BinaryType.EQ, I, ConstantOperator.createInt(7));
        Expression actual = converter.convert(List.of(a, positive, b), context());
        org.apache.iceberg.expressions.And root = (org.apache.iceberg.expressions.And) actual;
        Assertions.assertEquals(Expressions.and(Expressions.and(Expressions.notIn("s", "a", "c"),
                Expressions.equal("i", 7)), Expressions.notIn("s", "b", "d")).toString(), root.left().toString());
        Assertions.assertEquals(0, count(root.left(), Expression.Operation.LT));
        Assertions.assertEquals(0, count(root.left(), Expression.Operation.GT));
        Assertions.assertEquals(4, count(root.right(), Expression.Operation.LT));
        Assertions.assertEquals(4, count(root.right(), Expression.Operation.GT));
    }

    @Test
    public void testRandomNullableFilesDoNotLoseMatchingRows() {
        java.util.Random random = new java.util.Random(1581L);
        Comparator<CharSequence> comparator = Comparators.charSequences();
        List<String> domain = List.of("", "a", "a ", "b", "c", "é", "中", BMP_AFTER_SURROGATES, "😀", "😁");
        for (int trial = 0; trial < 600; trial++) {
            List<String> shuffled = new ArrayList<>(domain);
            java.util.Collections.shuffle(shuffled, random);
            List<String> excluded = shuffled.subList(0, 2 + random.nextInt(8));
            Expression actual = convert(notIn(S, excluded.toArray(String[]::new)));
            InclusiveMetricsEvaluator evaluator = new InclusiveMetricsEvaluator(SCHEMA, actual);
            List<String> rows = new ArrayList<>();
            for (int r = 0, n = 1 + random.nextInt(16); r < n; r++) {
                rows.add(domain.get(random.nextInt(domain.size())));
            }
            rows.sort(comparator);
            boolean hasMatch = rows.stream().anyMatch(value -> !excluded.contains(value));
            long nulls = random.nextBoolean() ? 3 : 0;
            DataFile file = stringFile("random-" + trial, rows.get(0), rows.get(rows.size() - 1),
                    rows.size() + nulls, trial % 3 == 0 ? null : nulls, trial % 4 != 0);
            if (hasMatch) {
                Assertions.assertTrue(evaluator.eval(file), "Must retain matching random file " + trial);
            }
            Evaluator rowEval = new Evaluator(SCHEMA.asStruct(), actual);
            for (String value : domain) {
                Assertions.assertEquals(!excluded.contains(value), rowEval.eval(row(value)), "row " + trial);
            }
            Assertions.assertFalse(rowEval.eval(row(null)));
        }
    }

    @Test
    public void testBucketAndTruncateProjectionRetainMatchingRows() {
        Expression actual = convert(notIn(S, "a", "c", "😀"));
        for (PartitionSpec spec : List.of(PartitionSpec.builderFor(SCHEMA).identity("s").build(),
                PartitionSpec.builderFor(SCHEMA).bucket("s", 8).build(),
                PartitionSpec.builderFor(SCHEMA).truncate("s", 1).build())) {
            Evaluator partitions = new Evaluator(spec.partitionType(), Projections.inclusive(spec).project(actual));
            org.apache.iceberg.PartitionKey key = new org.apache.iceberg.PartitionKey(spec, SCHEMA);
            for (String value : List.of("", "aa", "b", "c0", BMP_AFTER_SURROGATES, "😁")) {
                key.partition(row(value));
                Assertions.assertTrue(partitions.eval(key), spec + ": " + value);
            }
        }
    }

    @Test
    public void testNullAndNonConstantValuesKeepNativeFallback() {
        Assertions.assertEquals(Expression.Operation.NOT_IN, convert(new InPredicateOperator(true, List.of(S))).op());
        Assertions.assertEquals(Expression.Operation.NOT_IN, convert(new InPredicateOperator(true, true,
                S, ConstantOperator.createVarchar("a"), ConstantOperator.createVarchar("c"))).op());
        Assertions.assertEquals(Expression.Operation.NOT_IN, convert(new InPredicateOperator(true,
                List.of(S, ConstantOperator.createVarchar("a"), ConstantOperator.createNull(VarcharType.VARCHAR)))).op());
        ScalarOperator cast = new CastOperator(VarcharType.VARCHAR, ConstantOperator.createInt(1));
        Assertions.assertEquals(Expression.Operation.TRUE,
                convert(new InPredicateOperator(true, List.of(S, cast, ConstantOperator.createVarchar("a")))).op());
    }

    @Test
    public void testCastSubfieldAndSyntheticReferencesKeepFallback() {
        ScalarOperator identityCast = new CastOperator(VarcharType.VARCHAR, S);
        Expression nativeFilter = Expressions.notIn("s", "a", "c");
        Assertions.assertEquals(nativeFilter.toString(), convert(notIn(identityCast, "a", "c")).toString());
        ColumnRefOperator derived = new ColumnRefOperator(4, VarcharType.VARCHAR, "s", true);
        derived.setHints(List.of(VariantPathRewriteRule.COLUMN_REF_HINT));
        Assertions.assertEquals(Expression.Operation.TRUE, convert(notIn(derived, "a", "c")).op());
        ColumnRefOperator missing = new ColumnRefOperator(4, VarcharType.VARCHAR, "missing", true);
        Assertions.assertEquals(Expression.Operation.TRUE, convert(notIn(missing, "a", "c")).op());
        Schema nested = new Schema(Types.NestedField.optional(4, "nested", Types.StructType.of(
                Types.NestedField.optional(5, "s", Types.StringType.get()))));
        ScalarOperator subfield = new SubfieldOperator(
                new ColumnRefOperator(4, AnyStructType.ANY_STRUCT, "nested", true), VarcharType.VARCHAR, List.of("s"));
        Assertions.assertEquals(Expressions.notIn("nested.s", "a", "c").toString(),
                converter.convert(List.of(notIn(subfield, "a", "c")),
                        new ScalarOperatorToIcebergExpr.IcebergContext(nested.asStruct())).toString());
    }

    @Test
    public void testExcludedTypesAndMismatchedConstantsKeepNativePredicate() {
        List<com.starrocks.type.Type> feTypes = List.of(FloatType.FLOAT, FloatType.DOUBLE, DateType.DATE, DateType.DATETIME,
                TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL32, 5, 2), ConstantOperator.createChar("a").getType());
        List<Type> sdkTypes = List.of(Types.FloatType.get(), Types.DoubleType.get(), Types.DateType.get(),
                Types.TimestampType.withoutZone(), Types.DecimalType.of(5, 2), Types.StringType.get());
        List<ConstantOperator> constants = List.of(ConstantOperator.createFloat(1), ConstantOperator.createDouble(1),
                ConstantOperator.createDate(LocalDateTime.of(2026, 1, 1, 0, 0)),
                ConstantOperator.createDatetime(LocalDateTime.of(2026, 1, 1, 0, 0)),
                ConstantOperator.createDecimal(new BigDecimal("1.00"), feTypes.get(4)), ConstantOperator.createChar("a"));
        for (int i = 0; i < feTypes.size(); i++) {
            ColumnRefOperator column = new ColumnRefOperator(1, feTypes.get(i), "v", true);
            Schema schema = new Schema(Types.NestedField.optional(1, "v", sdkTypes.get(i)));
            Expression actual = converter.convert(List.of(new InPredicateOperator(true, List.of(column, constants.get(i)))),
                    new ScalarOperatorToIcebergExpr.IcebergContext(schema.asStruct()));
            Assertions.assertEquals(Expression.Operation.NOT_IN, actual.op(), feTypes.get(i).toString());
        }
        // A singleton now shares exact integer normalization with bounded multi-value NOT IN.
        Expression widened = convert(new InPredicateOperator(true, List.of(I, ConstantOperator.createBigint(1))));
        Assertions.assertEquals(1, count(widened, Expression.Operation.LT));
        ColumnRefOperator stringOnInt = new ColumnRefOperator(2, VarcharType.VARCHAR, "i", true);
        Expression incompatible = convert(notIn(stringOnInt, "1", "2"));
        Assertions.assertEquals(Expression.Operation.TRUE, incompatible.op());
    }

    @Test
    public void testFloatingNaNsAreNotPrunedByAddedRanges() {
        ColumnRefOperator f = new ColumnRefOperator(1, FloatType.DOUBLE, "f", true);
        Schema schema = new Schema(Types.NestedField.optional(1, "f", Types.DoubleType.get()));
        Expression filter = converter.convert(List.of(new InPredicateOperator(true,
                List.of(f, ConstantOperator.createDouble(1), ConstantOperator.createDouble(2)))),
                new ScalarOperatorToIcebergExpr.IcebergContext(schema.asStruct()));
        Assertions.assertEquals(Expression.Operation.NOT_IN, filter.op());
        DataFile allNaN = DataFiles.builder(PartitionSpec.unpartitioned()).withPath("nan.parquet").withFileSizeInBytes(10)
                .withMetrics(new Metrics(10L, null, Map.of(1, 10L), Map.of(1, 0L), Map.of(1, 10L), null, null)).build();
        Assertions.assertTrue(new InclusiveMetricsEvaluator(schema, filter).eval(allNaN));
    }

    private Expression convert(ScalarOperator predicate) {
        return converter.convert(List.of(predicate), context());
    }

    private static ScalarOperatorToIcebergExpr.IcebergContext context() {
        return new ScalarOperatorToIcebergExpr.IcebergContext(SCHEMA.asStruct());
    }

    private static InPredicateOperator notIn(ScalarOperator column, String... values) {
        List<ScalarOperator> args = new ArrayList<>(List.of(column));
        for (String value : values) {
            args.add(ConstantOperator.createVarchar(value));
        }
        return new InPredicateOperator(true, args);
    }

    private static InPredicateOperator numberNotIn(ScalarOperator column, long... values) {
        List<ScalarOperator> children = new ArrayList<>(List.of(column));
        for (long value : values) {
            if (column.getType().getPrimitiveType() == PrimitiveType.INT) {
                children.add(ConstantOperator.createInt(Math.toIntExact(value)));
            } else {
                children.add(ConstantOperator.createBigint(value));
            }
        }
        return new InPredicateOperator(true, children);
    }

    private static Object integerValue(ColumnRefOperator column, long value) {
        if (column == I) {
            return Integer.valueOf(Math.toIntExact(value));
        }
        return Long.valueOf(value);
    }

    private static GenericRecord numberRow(ColumnRefOperator column, Long value) {
        GenericRecord row = GenericRecord.create(SCHEMA);
        row.setField(column.getName(), value == null ? null : integerValue(column, value));
        return row;
    }

    private static DataFile numberFile(ColumnRefOperator column, Long min, Long max, long count,
                                       Long nulls, boolean counts) {
        int id = column.getId();
        Type type = SCHEMA.findType(id);
        Map<Integer, ByteBuffer> lower = min == null ? null
                : Map.of(id, Conversions.toByteBuffer(type, integerValue(column, min)));
        Map<Integer, ByteBuffer> upper = max == null ? null
                : Map.of(id, Conversions.toByteBuffer(type, integerValue(column, max)));
        return DataFiles.builder(PartitionSpec.unpartitioned()).withPath("numbers-" + id + ".parquet")
                .withFileSizeInBytes(10).withMetrics(new Metrics(count, null, counts ? Map.of(id, count) : null,
                        nulls == null ? null : Map.of(id, nulls), null, lower, upper)).build();
    }

    private static GenericRecord row(String value) {
        GenericRecord row = GenericRecord.create(SCHEMA);
        row.setField("s", value);
        return row;
    }

    private static DataFile stringFile(String name, String min, String max, long count, Long nulls, boolean counts) {
        Map<Integer, ByteBuffer> lower = min == null ? null : Map.of(1, Conversions.toByteBuffer(Types.StringType.get(), min));
        Map<Integer, ByteBuffer> upper = max == null ? null : Map.of(1, Conversions.toByteBuffer(Types.StringType.get(), max));
        Metrics metrics = new Metrics(count, null, counts ? Map.of(1, count) : null,
                nulls == null ? null : Map.of(1, nulls), null, lower, upper);
        return DataFiles.builder(PartitionSpec.unpartitioned()).withPath(name + ".parquet")
                .withFileSizeInBytes(10).withMetrics(metrics).build();
    }

    private static int count(Expression expression, Expression.Operation op) {
        if (expression instanceof org.apache.iceberg.expressions.And and) {
            return count(and.left(), op) + count(and.right(), op);
        }
        if (expression instanceof org.apache.iceberg.expressions.Or or) {
            return count(or.left(), op) + count(or.right(), op);
        }
        return expression.op() == op ? 1 : 0;
    }

    private static int depth(Expression expression) {
        if (expression instanceof org.apache.iceberg.expressions.And and) {
            return 1 + Math.max(depth(and.left()), depth(and.right()));
        }
        if (expression instanceof org.apache.iceberg.expressions.Or or) {
            return 1 + Math.max(depth(or.left()), depth(or.right()));
        }
        return 1;
    }
}
