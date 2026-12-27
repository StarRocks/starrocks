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
import com.starrocks.sql.optimizer.rule.tree.VariantPathRewriteRule;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.VarcharType;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.GenericPartitionFieldSummary;
import org.apache.iceberg.ManifestFile;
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
import org.apache.iceberg.expressions.ManifestEvaluator;
import org.apache.iceberg.expressions.Projections;
import org.apache.iceberg.types.Comparators;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator.CompoundType.AND;
import static com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator.CompoundType.NOT;
import static com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator.CompoundType.OR;

public class IcebergNotEqualRangeTest {
    private static final String BMP_AFTER_SURROGATES = String.valueOf((char) 0xE000);
    private static final Schema SCHEMA = new Schema(Types.NestedField.optional(1, "s", Types.StringType.get()),
            Types.NestedField.optional(2, "i", Types.IntegerType.get()),
            Types.NestedField.optional(3, "n", Types.LongType.get()));
    private static final ColumnRefOperator S = new ColumnRefOperator(1, VarcharType.VARCHAR, "s", true);
    private static final ColumnRefOperator I = new ColumnRefOperator(2, IntegerType.INT, "i", true);
    private static final ColumnRefOperator N = new ColumnRefOperator(3, IntegerType.BIGINT, "n", true);
    private final ScalarOperatorToIcebergExpr converter = new ScalarOperatorToIcebergExpr();

    @Test
    public void testStringSingletonFormsPruneExcludedAndNullFiles() {
        for (String excluded : List.of("", "NA", "a ", "é", "中", BMP_AFTER_SURROGATES, "😀")) {
            ConstantOperator constant = ConstantOperator.createVarchar(excluded);
            for (ScalarOperator predicate : List.of(ne(S, constant), singleton(S, constant))) {
                Expression filter = convert(predicate);
                Assertions.assertEquals(1, count(filter, Expression.Operation.LT));
                Assertions.assertEquals(1, count(filter, Expression.Operation.GT));
                InclusiveMetricsEvaluator evaluator = new InclusiveMetricsEvaluator(SCHEMA, filter);
                for (int mode : new int[] {0, 1, 2}) {
                    Assertions.assertFalse(evaluator.eval(file(S, Arrays.asList(excluded, excluded, null), mode)), excluded);
                }
                Assertions.assertFalse(evaluator.eval(file(S, Arrays.asList(null, null), 0)));
                Assertions.assertTrue(evaluator.eval(file(S, Arrays.asList(excluded, excluded + "x", null), 0)));
                Assertions.assertTrue(evaluator.eval(file(S, List.of(excluded), 3)), "Missing all statistics");
                Evaluator rows = new Evaluator(SCHEMA.asStruct(), filter);
                for (String value : Arrays.asList(null, "", "NA", "NAA", "a ", "é", "中", BMP_AFTER_SURROGATES, "😀")) {
                    Assertions.assertEquals(value != null && !excluded.equals(value), rows.eval(row(S, value)));
                }
            }
        }
    }

    @Test
    public void testIntegerSingletonBoundsAndExactLiteralWidths() {
        for (ColumnRefOperator column : List.of(I, N)) {
            long min = column == I ? Integer.MIN_VALUE : Long.MIN_VALUE;
            long max = column == I ? Integer.MAX_VALUE : Long.MAX_VALUE;
            for (long excluded : new long[] {min, 0, max, column == I ? 123 : 9007199254740993L}) {
                ConstantOperator constant = constant(column, number(column, excluded));
                for (ScalarOperator predicate : List.of(ne(column, constant), singleton(column, constant))) {
                    String before = predicate.toString();
                    Expression filter = convert(predicate);
                    Assertions.assertEquals(before, predicate.toString());
                    Assertions.assertEquals(1, count(filter, Expression.Operation.LT));
                    InclusiveMetricsEvaluator files = new InclusiveMetricsEvaluator(SCHEMA, filter);
                    for (int mode : new int[] {0, 1, 2}) {
                        Assertions.assertFalse(files.eval(file(column, Arrays.asList(number(column, excluded), null), mode)));
                    }
                    Evaluator rows = new Evaluator(SCHEMA.asStruct(), filter);
                    for (Long value : Arrays.asList(null, min, min + 1, -1L, 0L, 1L, max - 1, max)) {
                        Assertions.assertEquals(value != null && value != excluded,
                                rows.eval(row(column, value == null ? null : number(column, value))));
                    }
                }
            }
            for (ConstantOperator literal : List.of(ConstantOperator.createTinyInt((byte) 7),
                    ConstantOperator.createSmallInt((short) 7), ConstantOperator.createInt(7),
                    ConstantOperator.createBigint(7), ConstantOperator.createLargeInt(BigInteger.valueOf(7)))) {
                Assertions.assertEquals(1, count(convert(ne(column, literal)), Expression.Operation.LT));
            }
        }
        Expression min = convert(ne(N, ConstantOperator.createLargeInt(BigInteger.valueOf(Long.MIN_VALUE))));
        Assertions.assertTrue(min.toString().contains(Long.toString(Long.MIN_VALUE)));
        Assertions.assertFalse(new Evaluator(SCHEMA.asStruct(), min).eval(row(N, Long.MIN_VALUE)));
    }

    @Test
    public void testStrictNotAndUnsafeReferencesKeepTheirBoundaries() {
        ScalarOperator predicate = ne(S, ConstantOperator.createVarchar("NA"));
        Expression nativeFilter = Expressions.notEqual("s", "NA");
        Assertions.assertEquals(nativeFilter.toString(), converter.convertStrict(List.of(predicate), context()).toString());
        Assertions.assertEquals(Expressions.not(nativeFilter).toString(),
                convert(new CompoundPredicateOperator(NOT, predicate)).toString());
        ScalarOperator id = new BinaryPredicateOperator(BinaryType.EQ, I, ConstantOperator.createInt(7));
        Expression or = convert(new CompoundPredicateOperator(OR, predicate, id));
        Assertions.assertEquals(1, count(or, Expression.Operation.LT));
        Assertions.assertEquals(0, count(((And) or).left(), Expression.Operation.LT),
                "The new OR refinement must preserve the original complete native gate");
        GenericRecord nonMatching = row(S, "NA");
        nonMatching.setField("i", 0);
        Assertions.assertFalse(new Evaluator(SCHEMA.asStruct(), or).eval(nonMatching));
        GenericRecord matchingOther = row(S, "NA");
        matchingOther.setField("i", 7);
        Assertions.assertTrue(new Evaluator(SCHEMA.asStruct(), or).eval(matchingOther));
        Assertions.assertEquals(1, count(convert(new CompoundPredicateOperator(AND, predicate, id)), Expression.Operation.LT));
        Assertions.assertEquals(nativeFilter.toString(), converter.convert(List.of(predicate),
                new ScalarOperatorToIcebergExpr.IcebergContext(SCHEMA.asStruct(), true, false)).toString());
        ScalarOperator cast = new CastOperator(VarcharType.VARCHAR, S);
        Assertions.assertEquals(nativeFilter.toString(), convert(ne(cast, ConstantOperator.createVarchar("NA"))).toString());
        ColumnRefOperator synthetic = new ColumnRefOperator(1, VarcharType.VARCHAR, "s", true);
        synthetic.setHints(List.of(VariantPathRewriteRule.COLUMN_REF_HINT));
        Assertions.assertEquals(Expression.Operation.TRUE, convert(ne(synthetic, ConstantOperator.createVarchar("NA"))).op());
        ColumnRefOperator mismatch = new ColumnRefOperator(3, IntegerType.INT, "n", true);
        Assertions.assertEquals(0, count(convert(ne(mismatch, ConstantOperator.createInt(7))), Expression.Operation.LT));
    }

    @Test
    public void testUnsafeConstantsAndUnsupportedTypesHaveNoSupplement() {
        for (ColumnRefOperator column : List.of(I, N)) {
            for (ConstantOperator invalid : List.of(ConstantOperator.createDouble(7), ConstantOperator.createFloat(7),
                    ConstantOperator.createVarchar("7"), ConstantOperator.createLargeInt(BigInteger.ONE.shiftLeft(64)))) {
                Assertions.assertEquals(0, count(convert(ne(column, invalid)), Expression.Operation.LT));
            }
        }
        Assertions.assertEquals(0, count(convert(ne(I, ConstantOperator.createBigint((long) Integer.MAX_VALUE + 1))),
                Expression.Operation.LT));
        ScalarOperator rhsCast = new CastOperator(VarcharType.VARCHAR, ConstantOperator.createInt(7));
        Assertions.assertEquals(0, count(convert(new BinaryPredicateOperator(BinaryType.NE, S, rhsCast)),
                Expression.Operation.LT));
        Assertions.assertEquals(0, count(convert(ne(S, ConstantOperator.createVarchar("a".repeat(257)))),
                Expression.Operation.LT));
        ColumnRefOperator d = new ColumnRefOperator(1, FloatType.DOUBLE, "s", true);
        Schema doubles = new Schema(Types.NestedField.optional(1, "s", Types.DoubleType.get()));
        Expression nan = converter.convert(List.of(ne(d, ConstantOperator.createDouble(7))),
                new ScalarOperatorToIcebergExpr.IcebergContext(doubles.asStruct()));
        Assertions.assertEquals(0, count(nan, Expression.Operation.LT));
        DataFile allNaN = DataFiles.builder(PartitionSpec.unpartitioned()).withPath("nan.parquet").withFileSizeInBytes(10)
                .withMetrics(new Metrics(10L, null, Map.of(1, 10L), Map.of(1, 0L), Map.of(1, 10L), null, null)).build();
        Assertions.assertTrue(new InclusiveMetricsEvaluator(doubles, nan).eval(allNaN));
    }

    @Test
    public void testSingletonBudgetsAndWholeNativeGate() {
        List<ScalarOperator> predicates = new ArrayList<>();
        for (int i = 0; i < 129; i++) {
            predicates.add(ne(I, ConstantOperator.createInt(i)));
        }
        Expression limited = converter.convert(predicates, context());
        org.apache.iceberg.expressions.And gate = (org.apache.iceberg.expressions.And) limited;
        Assertions.assertEquals(0, count(gate.left(), Expression.Operation.LT));
        Assertions.assertEquals(128, count(gate.right(), Expression.Operation.LT));
        Assertions.assertEquals(128, count(gate.right(), Expression.Operation.GT));
        predicates.clear();
        for (int i = 0; i < 17; i++) {
            predicates.add(ne(S, ConstantOperator.createVarchar("x".repeat(255) + (char) ('a' + i))));
        }
        Assertions.assertEquals(16, count(converter.convert(predicates, context()), Expression.Operation.LT));
        ScalarOperator ne = ne(S, ConstantOperator.createVarchar("NA"));
        ScalarOperator equals = new BinaryPredicateOperator(BinaryType.EQ, I, ConstantOperator.createInt(7));
        Expression combined = converter.convert(List.of(ne, equals), context());
        gate = (org.apache.iceberg.expressions.And) combined;
        Assertions.assertTrue(gate.left().toString().contains(Expressions.equal("i", 7).toString()));
        Assertions.assertEquals(0, count(gate.left(), Expression.Operation.LT));
        Assertions.assertEquals(1, count(gate.right(), Expression.Operation.LT));
        Assertions.assertEquals(1, count(convert(ne), Expression.Operation.LT), "Fresh budget per conversion");
    }

    @Test
    public void testNewSingletonDoesNotDisplaceExistingMultiValueRanges() {
        for (ScalarOperator first : List.of(ne(S, ConstantOperator.createVarchar("NA")),
                singleton(S, ConstantOperator.createVarchar("NA")))) {
            List<ScalarOperator> predicates = new ArrayList<>(List.of(first));
            for (int group = 0; group < 4; group++) {
                List<ScalarOperator> children = new ArrayList<>(List.of(N));
                for (int value = 0; value < 32; value++) {
                    children.add(ConstantOperator.createBigint(group * 1000L + value));
                }
                predicates.add(new InPredicateOperator(true, children));
            }
            Expression actual = converter.convert(predicates, context());
            Assertions.assertEquals(128, count(actual, Expression.Operation.LT));
            Assertions.assertEquals(128, count(actual, Expression.Operation.GT));
            Map<Integer, ByteBuffer> bounds = Map.of(1, Conversions.toByteBuffer(Types.StringType.get(), "valid"),
                    3, Conversions.toByteBuffer(Types.LongType.get(), 3007L));
            DataFile lastExcluded = DataFiles.builder(PartitionSpec.unpartitioned()).withPath("last-excluded.parquet")
                    .withFileSizeInBytes(10).withMetrics(new Metrics(10L, null, Map.of(1, 10L, 3, 10L),
                            Map.of(1, 0L, 3, 3L), null, bounds, bounds)).build();
            // Native NOT IN cannot reject the nullable file. The fourth old multi-value supplement still must.
            Assertions.assertFalse(new InclusiveMetricsEvaluator(SCHEMA, actual).eval(lastExcluded));
        }
    }

    @Test
    public void testNativeRejectionDoesNotReadSupplementaryBounds() {
        for (ColumnRefOperator column : List.of(S, I, N)) {
            Object excluded = column == S ? "NA" : number(column, 7);
            DataFile source = file(column, List.of(excluded), 0);
            BoundReads baseline = new BoundReads(source);
            BoundReads patched = new BoundReads(source);
            Assertions.assertFalse(new InclusiveMetricsEvaluator(SCHEMA,
                    Expressions.notEqual(column.getName(), excluded)).eval(baseline.file));
            Assertions.assertFalse(new InclusiveMetricsEvaluator(SCHEMA,
                    convert(ne(column, constant(column, excluded)))).eval(patched.file));
            Assertions.assertEquals(baseline.reads(), patched.reads(), column.toString());
        }
    }

    @Test
    public void testNoMatchingRowsLostWithNullableFilesAndPartitionTransforms() {
        List<List<Object>> populations = List.of(Arrays.asList(null, "", "NA", "NAA", "é", "中", BMP_AFTER_SURROGATES, "😀"),
                Arrays.asList(null, Integer.MIN_VALUE, -1, 0, 7, Integer.MAX_VALUE),
                Arrays.asList(null, Long.MIN_VALUE, -1L, 0L, 7L, 9007199254740993L, Long.MAX_VALUE));
        for (int kind = 0; kind < 3; kind++) {
            ColumnRefOperator column = List.of(S, I, N).get(kind);
            List<Object> population = populations.get(kind);
            List<PartitionSpec> specs = List.of(PartitionSpec.builderFor(SCHEMA).identity(column.getName()).build(),
                    PartitionSpec.builderFor(SCHEMA).bucket(column.getName(), 7).build(),
                    PartitionSpec.builderFor(SCHEMA).truncate(column.getName(), 2).build());
            for (Object excluded : population.subList(1, population.size())) {
                Expression filter = convert(ne(column, constant(column, excluded)));
                Evaluator rows = new Evaluator(SCHEMA.asStruct(), filter);
                InclusiveMetricsEvaluator files = new InclusiveMetricsEvaluator(SCHEMA, filter);
                for (Object value : population) {
                    boolean truth = value != null && !value.equals(excluded);
                    GenericRecord input = row(column, value);
                    Assertions.assertEquals(truth, rows.eval(input));
                    for (PartitionSpec spec : specs) {
                        PartitionKey key = new PartitionKey(spec, SCHEMA);
                        key.partition(input);
                        Evaluator partitions = new Evaluator(spec.partitionType(), Projections.inclusive(spec).project(filter));
                        if (truth) {
                            Assertions.assertTrue(partitions.eval(key));
                        }
                    }
                }
                for (Object first : population) {
                    for (Object second : population) {
                        List<Object> values = Arrays.asList(first, second, null);
                        boolean hasMatch = values.stream().anyMatch(value -> value != null && !value.equals(excluded));
                        for (int mode = 0; mode < 4; mode++) {
                            if (hasMatch) {
                                Assertions.assertTrue(files.eval(file(column, values, mode)), column + ": " + values);
                            }
                        }
                    }
                }
            }
        }
    }

    @Test
    public void testManifestProjectionRetainsMatchingPartitions() {
        for (ColumnRefOperator column : List.of(S, I, N)) {
            Object excluded = column == S ? "NA" : number(column, 7);
            Object included = column == S ? "NAA" : number(column, 8);
            Expression filter = convert(ne(column, constant(column, excluded)));
            for (PartitionSpec spec : List.of(PartitionSpec.builderFor(SCHEMA).identity(column.getName()).build(),
                    PartitionSpec.builderFor(SCHEMA).bucket(column.getName(), 7).build(),
                    PartitionSpec.builderFor(SCHEMA).truncate(column.getName(), 2).build())) {
                ManifestEvaluator evaluator = ManifestEvaluator.forRowFilter(filter, spec, false);
                Assertions.assertTrue(evaluator.eval(manifest(column, spec, Arrays.asList(excluded, included, null))));
                ManifestFile unknown = Mockito.mock(ManifestFile.class);
                Mockito.when(unknown.partitions()).thenReturn(null);
                Assertions.assertTrue(evaluator.eval(unknown));
                if (spec.fields().get(0).transform().isIdentity()) {
                    Assertions.assertFalse(evaluator.eval(manifest(column, spec, Arrays.asList(excluded, null))));
                }
            }
        }
    }

    private Expression convert(ScalarOperator predicate) {
        return converter.convert(List.of(predicate), context());
    }

    private static ScalarOperatorToIcebergExpr.IcebergContext context() {
        return new ScalarOperatorToIcebergExpr.IcebergContext(SCHEMA.asStruct());
    }

    private static BinaryPredicateOperator ne(ScalarOperator column, ConstantOperator constant) {
        return new BinaryPredicateOperator(BinaryType.NE, column, constant);
    }

    private static InPredicateOperator singleton(ColumnRefOperator column, ConstantOperator constant) {
        return new InPredicateOperator(true, List.of(column, constant));
    }

    private static Object number(ColumnRefOperator column, long value) {
        return column == I ? (Object) Math.toIntExact(value) : value;
    }

    private static ConstantOperator constant(ColumnRefOperator column, Object value) {
        if (column == S) {
            return ConstantOperator.createVarchar((String) value);
        }
        return column == I ? ConstantOperator.createInt((Integer) value) : ConstantOperator.createBigint((Long) value);
    }

    private static GenericRecord row(ColumnRefOperator column, Object value) {
        GenericRecord row = GenericRecord.create(SCHEMA);
        row.setField(column.getName(), value);
        return row;
    }

    private static DataFile file(ColumnRefOperator column, List<Object> values, int mode) {
        Type.PrimitiveType type = SCHEMA.findType(column.getId()).asPrimitiveType();
        List<Object> nonNull = new ArrayList<>();
        for (Object value : values) {
            if (value != null) {
                nonNull.add(value);
            }
        }
        nonNull.sort(Comparators.forType(type));
        int id = column.getId();
        Map<Integer, ByteBuffer> lower = nonNull.isEmpty() || mode == 3 ? null
                : Map.of(id, Conversions.toByteBuffer(type, nonNull.get(0)));
        Map<Integer, ByteBuffer> upper = nonNull.isEmpty() || mode == 3 ? null
                : Map.of(id, Conversions.toByteBuffer(type, nonNull.get(nonNull.size() - 1)));
        return DataFiles.builder(PartitionSpec.unpartitioned()).withPath("nullable-ne.parquet").withFileSizeInBytes(10)
                .withMetrics(new Metrics((long) values.size(), null, mode == 2 ? null : Map.of(id, (long) values.size()),
                        mode == 1 || mode == 2 || mode == 3 ? null : Map.of(id, (long) values.size() - nonNull.size()),
                        null, lower, upper)).build();
    }

    private static ManifestFile manifest(ColumnRefOperator column, PartitionSpec spec, List<Object> values) {
        List<Object> partitions = new ArrayList<>();
        for (Object value : values) {
            if (value != null) {
                PartitionKey key = new PartitionKey(spec, SCHEMA);
                key.partition(row(column, value));
                partitions.add(key.get(0, Object.class));
            }
        }
        Type.PrimitiveType type = spec.partitionType().fields().get(0).type().asPrimitiveType();
        partitions.sort(Comparators.forType(type));
        ByteBuffer lower = Conversions.toByteBuffer(type, partitions.get(0));
        ByteBuffer upper = Conversions.toByteBuffer(type, partitions.get(partitions.size() - 1));
        ManifestFile manifest = Mockito.mock(ManifestFile.class);
        Mockito.when(manifest.partitions()).thenReturn(List.of(new GenericPartitionFieldSummary(true, false, lower, upper)));
        return manifest;
    }

    private static int count(Expression expression, Expression.Operation operation) {
        if (expression instanceof org.apache.iceberg.expressions.And and) {
            return count(and.left(), operation) + count(and.right(), operation);
        }
        if (expression instanceof org.apache.iceberg.expressions.Or or) {
            return count(or.left(), operation) + count(or.right(), operation);
        }
        return expression.op() == operation ? 1 : 0;
    }

    private static class CountingBounds extends HashMap<Integer, ByteBuffer> {
        private int reads;

        private CountingBounds(Map<Integer, ByteBuffer> bounds) {
            super(bounds);
        }

        @Override
        public ByteBuffer get(Object key) {
            reads++;
            return super.get(key);
        }
    }

    private static class BoundReads {
        private final DataFile file = Mockito.mock(DataFile.class);
        private final CountingBounds lower;
        private final CountingBounds upper;

        private BoundReads(DataFile source) {
            lower = new CountingBounds(source.lowerBounds());
            upper = new CountingBounds(source.upperBounds());
            Mockito.when(file.recordCount()).thenReturn(source.recordCount());
            Mockito.when(file.valueCounts()).thenReturn(source.valueCounts());
            Mockito.when(file.nullValueCounts()).thenReturn(source.nullValueCounts());
            Mockito.when(file.nanValueCounts()).thenReturn(source.nanValueCounts());
            Mockito.when(file.lowerBounds()).thenReturn(lower);
            Mockito.when(file.upperBounds()).thenReturn(upper);
        }

        private int reads() {
            return lower.reads + upper.reads;
        }
    }
}
