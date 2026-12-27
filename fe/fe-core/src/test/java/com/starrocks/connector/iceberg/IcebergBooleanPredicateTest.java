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
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.operator.scalar.SubfieldOperator;
import com.starrocks.sql.optimizer.rule.tree.VariantPathRewriteRule;
import com.starrocks.type.AnyStructType;
import com.starrocks.type.BooleanType;
import com.starrocks.type.IntegerType;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.expressions.Evaluator;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.InclusiveMetricsEvaluator;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;

import static com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator.CompoundType.AND;
import static com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator.CompoundType.NOT;
import static com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator.CompoundType.OR;

public class IcebergBooleanPredicateTest {
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.optional(1, "flag", Types.BooleanType.get()),
            Types.NestedField.optional(2, "id", Types.IntegerType.get()));
    private static final ColumnRefOperator FLAG = new ColumnRefOperator(1, BooleanType.BOOLEAN, "flag", true);
    private static final ColumnRefOperator ID = new ColumnRefOperator(2, IntegerType.INT, "id", true);
    private static final ScalarOperator ID_EQ_ONE =
            new BinaryPredicateOperator(BinaryType.EQ, ID, ConstantOperator.createInt(1));
    private final ScalarOperatorToIcebergExpr converter = new ScalarOperatorToIcebergExpr();

    @Test
    public void testBareBooleanMatchesSqlTrueRows() {
        Expression filter = convert(FLAG);
        Assertions.assertEquals(Expressions.equal("flag", true).toString(), filter.toString());
        Evaluator evaluator = new Evaluator(SCHEMA.asStruct(), filter);
        for (Boolean value : new Boolean[] {true, false, null}) {
            GenericRecord row = GenericRecord.create(SCHEMA);
            row.setField("flag", value);
            Assertions.assertEquals(Boolean.TRUE.equals(value), evaluator.eval(row));
        }
    }

    @Test
    public void testAndOrPreserveThreeValuedFiltering() {
        for (CompoundPredicateOperator.CompoundType op : List.of(AND, OR)) {
            Expression filter = convert(new CompoundPredicateOperator(op, FLAG, ID_EQ_ONE));
            Evaluator evaluator = new Evaluator(SCHEMA.asStruct(), filter);
            for (Boolean value : new Boolean[] {true, false, null}) {
                for (int id : new int[] {1, 2}) {
                    GenericRecord row = GenericRecord.create(SCHEMA);
                    row.setField("flag", value);
                    row.setField("id", id);
                    boolean expected = op == AND ? Boolean.TRUE.equals(value) && id == 1
                            : Boolean.TRUE.equals(value) || id == 1;
                    Assertions.assertEquals(expected, evaluator.eval(row), op + ": " + value + ", " + id);
                }
            }
        }
    }

    @Test
    public void testNotAndStrictKeepFallback() {
        Assertions.assertEquals(Expression.Operation.TRUE, convert(new CompoundPredicateOperator(NOT, FLAG)).op());
        Assertions.assertEquals(Expression.Operation.TRUE, convert(new CompoundPredicateOperator(NOT,
                new CompoundPredicateOperator(AND, FLAG, ID_EQ_ONE))).op());
        Assertions.assertNull(converter.convertStrict(List.of(FLAG), context()));
        Assertions.assertEquals(Expression.Operation.TRUE, converter.convert(List.of(FLAG),
                new ScalarOperatorToIcebergExpr.IcebergContext(SCHEMA.asStruct(), false, true)).op());
    }

    @Test
    public void testMissingAndIncompatibleSchemaKeepFallback() {
        Assertions.assertEquals(Expression.Operation.TRUE, convert(ID).op());
        for (String name : List.of("missing", "missing.child", "id")) {
            Assertions.assertEquals(Expression.Operation.TRUE,
                    convert(new ColumnRefOperator(3, BooleanType.BOOLEAN, name, true)).op(), name);
        }
        ColumnRefOperator struct = new ColumnRefOperator(3, AnyStructType.ANY_STRUCT, "struct", true);
        Assertions.assertEquals(Expression.Operation.TRUE,
                convert(new SubfieldOperator(struct, BooleanType.BOOLEAN, List.of("flag"))).op());
        Assertions.assertEquals(Expression.Operation.TRUE, convert(new CastOperator(BooleanType.BOOLEAN, ID)).op());
        ScalarOperator unsupported = new ColumnRefOperator(3, BooleanType.BOOLEAN, "missing", true);
        Assertions.assertEquals(Expression.Operation.TRUE,
                convert(new CompoundPredicateOperator(OR, FLAG, unsupported)).op());
        Assertions.assertEquals(Expressions.equal("flag", true).toString(),
                convert(new CompoundPredicateOperator(AND, FLAG, unsupported)).toString());
    }

    @Test
    public void testSyntheticVariantReferenceKeepsFallback() {
        ColumnRefOperator derived = new ColumnRefOperator(3, BooleanType.BOOLEAN, "flag", true);
        derived.setHints(List.of(VariantPathRewriteRule.COLUMN_REF_HINT));
        Assertions.assertEquals(Expression.Operation.TRUE, convert(derived).op());
    }

    @Test
    public void testFalseEqualityUnchanged() {
        Assertions.assertEquals(Expressions.equal("flag", false).toString(),
                convert(new BinaryPredicateOperator(BinaryType.EQ, FLAG, ConstantOperator.createBoolean(false))).toString());
    }

    @Test
    public void testRealSdkPrunesFalseAndNullFiles() {
        Expression filter = convert(FLAG);
        InclusiveMetricsEvaluator evaluator = new InclusiveMetricsEvaluator(SCHEMA, filter);
        DataFile falseFile = file("false", false, false, 0);
        DataFile trueFile = file("true", true, true, 0);
        DataFile mixed = file("mixed", false, true, 2);
        DataFile allNull = file("null", null, null, 10);
        DataFile missingStats = DataFiles.builder(PartitionSpec.unpartitioned()).withPath("missing.parquet")
                .withFileSizeInBytes(10).withRecordCount(10).build();
        Assertions.assertFalse(evaluator.eval(falseFile));
        Assertions.assertTrue(evaluator.eval(trueFile));
        Assertions.assertTrue(evaluator.eval(mixed));
        Assertions.assertFalse(evaluator.eval(allNull));
        Assertions.assertTrue(evaluator.eval(missingStats));
        InclusiveMetricsEvaluator old = new InclusiveMetricsEvaluator(SCHEMA, Expressions.alwaysTrue());
        Assertions.assertTrue(List.of(falseFile, trueFile, mixed, allNull, missingStats).stream().allMatch(old::eval));
    }

    private Expression convert(ScalarOperator predicate) {
        return converter.convert(List.of(predicate), context());
    }

    private static ScalarOperatorToIcebergExpr.IcebergContext context() {
        return new ScalarOperatorToIcebergExpr.IcebergContext(SCHEMA.asStruct());
    }

    private static DataFile file(String name, Boolean min, Boolean max, long nulls) {
        Map<Integer, ByteBuffer> lower = min == null ? Map.of()
                : Map.of(1, Conversions.toByteBuffer(Types.BooleanType.get(), min));
        Map<Integer, ByteBuffer> upper = max == null ? Map.of()
                : Map.of(1, Conversions.toByteBuffer(Types.BooleanType.get(), max));
        Metrics metrics = new Metrics(10L, null, Map.of(1, 10L), Map.of(1, nulls), null, lower, upper);
        return DataFiles.builder(PartitionSpec.unpartitioned()).withPath(name + ".parquet")
                .withFileSizeInBytes(10).withMetrics(metrics).build();
    }
}
