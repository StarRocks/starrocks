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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.LikePredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.operator.scalar.SubfieldOperator;
import com.starrocks.sql.optimizer.rule.tree.VariantPathRewriteRule;
import com.starrocks.type.AnyStructType;
import com.starrocks.type.BooleanType;
import com.starrocks.type.DateType;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.StringType;
import com.starrocks.type.TypeFactory;
import com.starrocks.type.VarcharType;
import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.And;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

public class IcebergExprVisitorTest {
    private static final Schema SCHEMA =
            new Schema(
                    Types.NestedField.optional(1, "k1", Types.IntegerType.get()),
                    Types.NestedField.optional(2, "k2", Types.IntegerType.get()),
                    Types.NestedField.optional(3, "k3", Types.DateType.get()),
                    Types.NestedField.optional(4, "k4", Types.TimestampType.withoutZone()),
                    Types.NestedField.optional(5, "k5", Types.BooleanType.get()),
                    Types.NestedField.optional(6, "k6", Types.StringType.get()),
                    Types.NestedField.optional(7, "k7", Types.LongType.get()),
                    Types.NestedField.optional(8, "k8", Types.FloatType.get()),
                    Types.NestedField.optional(9, "k9", Types.DoubleType.get()),
                    Types.NestedField.optional(10, "k10", Types.StructType.of(
                            Types.NestedField.optional(11, "k11", Types.IntegerType.get()),
                            Types.NestedField.optional(12, "k12", Types.DateType.get()),
                            Types.NestedField.optional(13, "k13", Types.TimestampType.withZone()),
                            Types.NestedField.optional(14, "k14", Types.BooleanType.get()),
                            Types.NestedField.optional(15, "k15", Types.StringType.get()),
                            Types.NestedField.optional(16, "k16", Types.FloatType.get())
                    )),
                    Types.NestedField.optional(17, "k17.double", Types.DoubleType.get()),
                    Types.NestedField.optional(18, "k18", Types.DecimalType.of(5, 2)));

    private static final ColumnRefOperator K1 = new ColumnRefOperator(3, IntegerType.INT, "k1", true, false);
    private static final ColumnRefOperator K2 = new ColumnRefOperator(4, IntegerType.INT, "k2", true, false);
    private static final ColumnRefOperator K3 = new ColumnRefOperator(5, DateType.DATE, "k3", true, false);
    private static final ColumnRefOperator K4 = new ColumnRefOperator(6, DateType.DATETIME, "k4", true, false);
    private static final ColumnRefOperator K5 = new ColumnRefOperator(7, BooleanType.BOOLEAN, "k5", true, false);
    private static final ColumnRefOperator K6 = new ColumnRefOperator(8, StringType.STRING, "k6", true, false);
    private static final ColumnRefOperator K7 = new ColumnRefOperator(9, IntegerType.BIGINT, "k7", true, false);
    private static final ColumnRefOperator K8 = new ColumnRefOperator(10, FloatType.FLOAT, "k8", true, false);
    private static final ColumnRefOperator K9 = new ColumnRefOperator(11, FloatType.DOUBLE, "k9", true, false);
    private static final ColumnRefOperator K10 = new ColumnRefOperator(12, AnyStructType.ANY_STRUCT, "k10", true, false);
    private static final SubfieldOperator K11 = new SubfieldOperator(K10, IntegerType.INT, ImmutableList.of("k11"));
    private static final SubfieldOperator K12 = new SubfieldOperator(K10, DateType.DATE, ImmutableList.of("k12"));
    private static final SubfieldOperator K13 = new SubfieldOperator(K10, DateType.DATETIME, ImmutableList.of("k13"));
    private static final SubfieldOperator K14 = new SubfieldOperator(K10, BooleanType.BOOLEAN, ImmutableList.of("k14"));
    private static final SubfieldOperator K15 = new SubfieldOperator(K10, StringType.STRING, ImmutableList.of("k15"));
    private static final SubfieldOperator K16 = new SubfieldOperator(K10, FloatType.FLOAT, ImmutableList.of("k16"));
    private static final ColumnRefOperator K17 = new ColumnRefOperator(17, FloatType.DOUBLE, "k17.double", true, false);
    private static final ColumnRefOperator K18 = new ColumnRefOperator(
            19, TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL32, 5, 2), "k18", true, false);
    private static final ColumnRefOperator LAST_UPDATED_SEQUENCE_NUMBER = new ColumnRefOperator(
            18, IntegerType.BIGINT, IcebergTable.LAST_UPDATED_SEQUENCE_NUMBER, true, false);

    @Test
    public void testToIcebergExpression() {
        ScalarOperatorToIcebergExpr.IcebergContext context = new ScalarOperatorToIcebergExpr.IcebergContext(SCHEMA.asStruct());
        ScalarOperatorToIcebergExpr converter = new ScalarOperatorToIcebergExpr();

        Expression convertedExpr;
        Expression expectedExpr;

        // isNull
        convertedExpr = converter.convert(Lists.newArrayList(new IsNullPredicateOperator(false, K1)), context);
        expectedExpr = Expressions.isNull("k1");
        Assertions.assertEquals(expectedExpr.toString(), convertedExpr.toString(),
                "Generated isNull expression should be correct");

        // notNUll
        convertedExpr = converter.convert(Lists.newArrayList(new IsNullPredicateOperator(true, K1)), context);
        expectedExpr = Expressions.notNull("k1");
        Assertions.assertEquals(expectedExpr.toString(), convertedExpr.toString(),
                "Generated notNull expression should be correct");

        // equal date
        ConstantOperator value = ConstantOperator.createDate(LocalDate.parse("2022-11-11").atTime(0, 0, 0, 0));
        long epochDay = value.getDatetime().toLocalDate().toEpochDay();
        convertedExpr = converter.convert(Lists.newArrayList(
                new BinaryPredicateOperator(BinaryType.EQ, K3, value)), context);
        expectedExpr = Expressions.equal("k3", epochDay);
        Assertions.assertEquals(expectedExpr.toString(), convertedExpr.toString(),
                "Generated equal expression should be correct");

        // equal datetime
        value = ConstantOperator.createDatetime(LocalDateTime.of(2022, 11, 11, 11, 11, 11));
        long epochSec = value.getDatetime().toEpochSecond(ZoneOffset.UTC);
        convertedExpr = converter.convert(Lists.newArrayList(
                new BinaryPredicateOperator(BinaryType.EQ, K4, value)), context);
        expectedExpr = Expressions.equal("k4", TimeUnit.MICROSECONDS.convert(epochSec, TimeUnit.SECONDS));
        Assertions.assertEquals(expectedExpr.toString(), convertedExpr.toString(),
                "Generated equal expression should be correct");

        // equal timestamp
        value = ConstantOperator.createDatetime(LocalDateTime.of(2023, 8, 18, 15, 13, 12, 634297000));
        long secs = value.getDatetime().atZone(ZoneOffset.UTC).toEpochSecond() * 1000
                * 1000 * 1000 + value.getDatetime().getNano();
        epochSec = TimeUnit.MICROSECONDS.convert(secs, TimeUnit.NANOSECONDS);
        convertedExpr = converter.convert(Lists.newArrayList(
                new BinaryPredicateOperator(BinaryType.EQ, K4, value)), context);
        expectedExpr = Expressions.equal("k4", epochSec);
        Assertions.assertEquals(expectedExpr.toString(), convertedExpr.toString(),
                "Generated equal expression should be correct");

        // timestamps outside 1677..2262 overflow when counted in nanoseconds
        for (LocalDateTime t : List.of(LocalDateTime.of(1500, 1, 1, 0, 0, 0, 123000),
                LocalDateTime.of(2300, 1, 1, 0, 0), LocalDateTime.of(9999, 12, 31, 23, 59, 59))) {
            convertedExpr = converter.convert(Lists.newArrayList(new BinaryPredicateOperator(BinaryType.LT, K4,
                    ConstantOperator.createDatetime(t))), context);
            long micros = Math.addExact(Math.multiplyExact(t.toEpochSecond(ZoneOffset.UTC), 1_000_000L),
                    t.getNano() / 1000);
            Assertions.assertEquals(Expressions.lessThan("k4", micros).toString(), convertedExpr.toString());
        }

        // notEqual
        value = ConstantOperator.createBoolean(true);
        convertedExpr = converter.convert(Lists.newArrayList(
                new BinaryPredicateOperator(BinaryType.NE, K5, value)), context);
        expectedExpr = Expressions.notEqual("k5", true);
        Assertions.assertEquals(expectedExpr.toString(), convertedExpr.toString(),
                "Generated notEqual expression should be correct");

        // lessThan
        value = ConstantOperator.createInt(5);
        convertedExpr = converter.convert(Lists.newArrayList(
                new BinaryPredicateOperator(BinaryType.LT, K2, value)), context);
        expectedExpr = Expressions.lessThan("k2", value.getInt());
        Assertions.assertEquals(expectedExpr.toString(), convertedExpr.toString(),
                "Generated lessThan expression should be correct");

        // lessThanOrEqual
        convertedExpr = converter.convert(Lists.newArrayList(
                new BinaryPredicateOperator(BinaryType.LE, K2, value)), context);
        expectedExpr = Expressions.lessThanOrEqual("k2", value.getInt());
        Assertions.assertEquals(expectedExpr.toString(), convertedExpr.toString(),
                "Generated lessThanOrEqual expression should be correct");

        // greaterThan
        convertedExpr = converter.convert(Lists.newArrayList(
                new BinaryPredicateOperator(BinaryType.GT, K2, value)), context);
        expectedExpr = Expressions.greaterThan("k2", value.getInt());
        Assertions.assertEquals(expectedExpr.toString(), convertedExpr.toString(),
                "Generated greaterThan expression should be correct");

        // greaterThanOrEqual
        convertedExpr = converter.convert(Lists.newArrayList(
                new BinaryPredicateOperator(BinaryType.GE, K2, value)), context);
        expectedExpr = Expressions.greaterThanOrEqual("k2", value.getInt());
        Assertions.assertEquals(expectedExpr.toString(), convertedExpr.toString(),
                "Generated greaterThanOrEqual expression should be correct");

        List<ScalarOperator> inOp = Lists.newArrayList();
        inOp.add(K6);
        inOp.add(ConstantOperator.createVarchar("123"));
        inOp.add(ConstantOperator.createVarchar("456"));
        inOp.add(ConstantOperator.createVarchar("789"));
        inOp.add(ConstantOperator.createVarchar("jqk"));
        List<String> inList = inOp.stream()
                .filter(x -> !(x instanceof ColumnRefOperator))
                .map(x -> (ConstantOperator) x)
                .map(ConstantOperator::getVarchar)
                .collect(Collectors.toList());

        InPredicateOperator predicate = new InPredicateOperator(false, inOp);
        convertedExpr = converter.convert(Lists.newArrayList(predicate), context);
        expectedExpr = Expressions.in("k6", inList);
        Assertions.assertEquals(expectedExpr.toString(), convertedExpr.toString(), "Generated in expression should be correct");

        // notIn
        convertedExpr = converter.convert(Lists.newArrayList(new InPredicateOperator(true, inOp)), context);
        expectedExpr = Expressions.notIn("k6", inList);
        Assertions.assertTrue(convertedExpr.toString().contains(expectedExpr.toString()),
                "Generated notIn expression must retain the native predicate");
        Assertions.assertTrue(convertedExpr instanceof And);
        Assertions.assertEquals(expectedExpr.toString(), ((And) convertedExpr).left().toString(),
                "The supplementary ranges must preserve the original complete native gate");

        // like
        value = ConstantOperator.createVarchar("a%");
        convertedExpr = converter.convert(Lists.newArrayList(
                new LikePredicateOperator(LikePredicateOperator.LikeType.LIKE, K6, value)), context);
        expectedExpr = Expressions.startsWith("k6", "a");
        Assertions.assertEquals(expectedExpr.toString(), convertedExpr.toString(), "Generated like expression should be correct");

        // or
        BinaryPredicateOperator op1 = new BinaryPredicateOperator(
                BinaryType.GT, K1, ConstantOperator.createInt(10));
        BinaryPredicateOperator op2 = new BinaryPredicateOperator(
                BinaryType.LT, K1, ConstantOperator.createInt(5));

        Expression expression1 = converter.convert(Lists.newArrayList(op1), context);
        Expression expression2 = converter.convert(Lists.newArrayList(op2), context);
        convertedExpr = converter.convert(Lists.newArrayList(
                new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR, op1, op2)), context);
        expectedExpr = Expressions.or(expression1, expression2);
        Assertions.assertEquals(expectedExpr.toString(), convertedExpr.toString(), "Generated or expression should be correct");
    }

    @Test
    public void testToIcebergExpressionStructSubColumn() {
        ScalarOperatorToIcebergExpr.IcebergContext context = new ScalarOperatorToIcebergExpr.IcebergContext(SCHEMA.asStruct());
        ScalarOperatorToIcebergExpr converter = new ScalarOperatorToIcebergExpr();

        Expression convertedExpr;
        Expression expectedExpr;

        // isNull
        convertedExpr = converter.convert(Lists.newArrayList(new IsNullPredicateOperator(false, K11)), context);
        expectedExpr = Expressions.isNull("k10.k11");
        Assertions.assertEquals(expectedExpr.toString(), convertedExpr.toString());

        // notNUll
        convertedExpr = converter.convert(Lists.newArrayList(new IsNullPredicateOperator(true, K11)), context);
        expectedExpr = Expressions.notNull("k10.k11");
        Assertions.assertEquals(expectedExpr.toString(), convertedExpr.toString(),
                "Generated notNull expression should be correct");

        // equal date
        ConstantOperator value = ConstantOperator.createDate(LocalDate.parse("2022-11-11").atTime(0, 0, 0, 0));
        long epochDay = value.getDatetime().toLocalDate().toEpochDay();
        convertedExpr = converter.convert(Lists.newArrayList(
                new BinaryPredicateOperator(BinaryType.EQ, K12, value)), context);
        expectedExpr = Expressions.equal("k10.k12", epochDay);
        Assertions.assertEquals(expectedExpr.toString(), convertedExpr.toString(),
                "Generated equal expression should be correct");

        // equal datetime
        value = ConstantOperator.createDatetime(LocalDateTime.of(2022, 11, 11, 11, 11, 11));
        long epochSec = value.getDatetime().toEpochSecond(OffsetDateTime.now().getOffset());
        convertedExpr = converter.convert(Lists.newArrayList(
                new BinaryPredicateOperator(BinaryType.EQ, K13, value)), context);
        expectedExpr = Expressions.equal("k10.k13", TimeUnit.MICROSECONDS.convert(epochSec, TimeUnit.SECONDS));
        Assertions.assertEquals(expectedExpr.toString(), convertedExpr.toString(),
                "Generated equal expression should be correct");

        // equal timestamp
        value = ConstantOperator.createDatetime(LocalDateTime.of(2023, 8, 18, 15, 13, 12, 634297000));
        epochSec = 1692342792634297L;
        convertedExpr = converter.convert(Lists.newArrayList(
                new BinaryPredicateOperator(BinaryType.EQ, K13, value)), context);
        expectedExpr = Expressions.equal("k10.k13", TimeUnit.MICROSECONDS.convert(epochSec, TimeUnit.MICROSECONDS));
        Assertions.assertEquals(expectedExpr.toString(), convertedExpr.toString(),
                "Generated equal expression should be correct");

        // notEqual
        value = ConstantOperator.createBoolean(true);
        convertedExpr = converter.convert(Lists.newArrayList(
                new BinaryPredicateOperator(BinaryType.NE, K14, value)), context);
        expectedExpr = Expressions.notEqual("k10.k14", true);
        Assertions.assertEquals(expectedExpr.toString(), convertedExpr.toString(),
                "Generated notEqual expression should be correct");

        // lessThan
        value = ConstantOperator.createInt(5);
        convertedExpr = converter.convert(Lists.newArrayList(
                new BinaryPredicateOperator(BinaryType.LT, K11, value)), context);
        expectedExpr = Expressions.lessThan("k10.k11", value.getInt());
        Assertions.assertEquals(expectedExpr.toString(), convertedExpr.toString(),
                "Generated lessThan expression should be correct");

        // lessThanOrEqual
        convertedExpr = converter.convert(Lists.newArrayList(
                new BinaryPredicateOperator(BinaryType.LE, K11, value)), context);
        expectedExpr = Expressions.lessThanOrEqual("k10.k11", value.getInt());
        Assertions.assertEquals(expectedExpr.toString(), convertedExpr.toString(),
                "Generated lessThanOrEqual expression should be correct");

        // greaterThan
        convertedExpr = converter.convert(Lists.newArrayList(
                new BinaryPredicateOperator(BinaryType.GT, K11, value)), context);
        expectedExpr = Expressions.greaterThan("k10.k11", value.getInt());
        Assertions.assertEquals(expectedExpr.toString(), convertedExpr.toString(),
                "Generated greaterThan expression should be correct");

        // greaterThanOrEqual
        convertedExpr = converter.convert(Lists.newArrayList(
                new BinaryPredicateOperator(BinaryType.GE, K11, value)), context);
        expectedExpr = Expressions.greaterThanOrEqual("k10.k11", value.getInt());
        Assertions.assertEquals(expectedExpr.toString(), convertedExpr.toString(),
                "Generated greaterThanOrEqual expression should be correct");

        List<ScalarOperator> inOp = Lists.newArrayList();
        inOp.add(K15);
        inOp.add(ConstantOperator.createVarchar("123"));
        inOp.add(ConstantOperator.createVarchar("456"));
        inOp.add(ConstantOperator.createVarchar("789"));
        inOp.add(ConstantOperator.createVarchar("jqk"));
        List<String> inList = inOp.stream()
                .filter(x -> !(x instanceof ColumnRefOperator || x instanceof SubfieldOperator))
                .map(x -> (ConstantOperator) x)
                .map(ConstantOperator::getVarchar)
                .collect(Collectors.toList());

        InPredicateOperator predicate = new InPredicateOperator(false, inOp);
        convertedExpr = converter.convert(Lists.newArrayList(predicate), context);
        expectedExpr = Expressions.in("k10.k15", inList);
        Assertions.assertEquals(expectedExpr.toString(), convertedExpr.toString(), "Generated in expression should be correct");

        // notIn
        convertedExpr = converter.convert(Lists.newArrayList(new InPredicateOperator(true, inOp)), context);
        expectedExpr = Expressions.notIn("k10.k15", inList);
        Assertions.assertEquals(expectedExpr.toString(), convertedExpr.toString(),
                "Generated notIn expression should be correct");

        // like
        value = ConstantOperator.createVarchar("a%");
        convertedExpr = converter.convert(Lists.newArrayList(
                new LikePredicateOperator(LikePredicateOperator.LikeType.LIKE, K15, value)), context);
        expectedExpr = Expressions.startsWith("k10.k15", "a");
        Assertions.assertEquals(expectedExpr.toString(), convertedExpr.toString(), "Generated like expression should be correct");

        // or
        BinaryPredicateOperator op1 = new BinaryPredicateOperator(
                BinaryType.GT, K11, ConstantOperator.createInt(10));
        BinaryPredicateOperator op2 = new BinaryPredicateOperator(
                BinaryType.LT, K11, ConstantOperator.createInt(5));

        Expression expression1 = converter.convert(Lists.newArrayList(op1), context);
        Expression expression2 = converter.convert(Lists.newArrayList(op2), context);
        convertedExpr = converter.convert(Lists.newArrayList(
                new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR, op1, op2)), context);
        expectedExpr = Expressions.or(expression1, expression2);
        Assertions.assertEquals(expectedExpr.toString(), convertedExpr.toString(), "Generated or expression should be correct");
    }

    @Test
    public void testToIcebergCastExpression() {
        ScalarOperatorToIcebergExpr.IcebergContext context = new ScalarOperatorToIcebergExpr.IcebergContext(SCHEMA.asStruct());
        ScalarOperatorToIcebergExpr converter = new ScalarOperatorToIcebergExpr();

        Expression convertedExpr;
        Expression expectedExpr;

        // Non-identity casts must remain residual predicates.
        ConstantOperator value = ConstantOperator.createDate(LocalDate.parse("2022-11-11").atTime(0, 0, 0, 0));
        CastOperator cast = new CastOperator(DateType.DATE, K6);
        convertedExpr = converter.convert(Lists.newArrayList(
                new BinaryPredicateOperator(BinaryType.EQ, cast, value)), context);
        Assertions.assertEquals(Expression.Operation.TRUE, convertedExpr.op());

        // The same applies even when the literal can be rendered in the source type.
        value = ConstantOperator.createVarchar("2022-11-11");
        cast = new CastOperator(VarcharType.VARCHAR, K3);
        convertedExpr = converter.convert(Lists.newArrayList(
                new BinaryPredicateOperator(BinaryType.LT, cast, value)), context);
        Assertions.assertEquals(Expression.Operation.TRUE, convertedExpr.op());

        // cast string column to int
        // don't support cast string to int, different comparator
        value = ConstantOperator.createInt(11);
        cast = new CastOperator(IntegerType.INT, K6);
        convertedExpr = converter.convert(Lists.newArrayList(
                new BinaryPredicateOperator(BinaryType.LT, cast, value)), context);
        Assertions.assertEquals(Expression.Operation.TRUE, convertedExpr.op());

        // don't support cast float to varchar, different comparator
        value = ConstantOperator.createVarchar("11.11");
        cast = new CastOperator(VarcharType.VARCHAR, K8);
        convertedExpr = converter.convert(Lists.newArrayList(
                new BinaryPredicateOperator(BinaryType.LT, cast, value)), context);
        Assertions.assertEquals(Expression.Operation.TRUE, convertedExpr.op());

        // don't support cast double to varchar, different comparator
        value = ConstantOperator.createVarchar("11.11");
        cast = new CastOperator(VarcharType.VARCHAR, K9);
        convertedExpr = converter.convert(Lists.newArrayList(
                new BinaryPredicateOperator(BinaryType.LT, cast, value)), context);
        Assertions.assertEquals(Expression.Operation.TRUE, convertedExpr.op());

        // 11.11 -> LONG throw exception
        value = ConstantOperator.createVarchar("11.11");
        cast = new CastOperator(VarcharType.VARCHAR, K7);
        convertedExpr = converter.convert(Lists.newArrayList(
                new BinaryPredicateOperator(BinaryType.LT, cast, value)), context);
        Assertions.assertEquals(Expression.Operation.TRUE, convertedExpr.op());

        // time cast throw exception
        value = ConstantOperator.createTime(124578990d);
        cast = new CastOperator(DateType.TIME, K4);
        convertedExpr = converter.convert(Lists.newArrayList(
                new BinaryPredicateOperator(BinaryType.EQ, cast, value)), context);
        Assertions.assertEquals(Expression.Operation.TRUE, convertedExpr.op());

        // LONG -> char
        value = ConstantOperator.createBigint(11);
        cast = new CastOperator(IntegerType.BIGINT, K6);
        convertedExpr = converter.convert(Lists.newArrayList(
                new BinaryPredicateOperator(BinaryType.EQ, cast, value)), context);
        Assertions.assertEquals(Expression.Operation.TRUE, convertedExpr.op());

        // Double -> char
        value = ConstantOperator.createDouble(11.11);
        cast = new CastOperator(FloatType.DOUBLE, K6);
        convertedExpr = converter.convert(Lists.newArrayList(
                new BinaryPredicateOperator(BinaryType.EQ, cast, value)), context);
        Assertions.assertEquals(Expression.Operation.TRUE, convertedExpr.op());

        // Float -> char
        value = ConstantOperator.createFloat(11.11);
        cast = new CastOperator(FloatType.FLOAT, K6);
        convertedExpr = converter.convert(Lists.newArrayList(
                new BinaryPredicateOperator(BinaryType.EQ, cast, value)), context);
        Assertions.assertEquals(Expression.Operation.TRUE, convertedExpr.op());

        // DECIMAL 10.50 projects to BIGINT 10. Rewriting this as DECIMAL = 10.00 would prune matching files.
        value = ConstantOperator.createBigint(10);
        cast = new CastOperator(IntegerType.BIGINT, K18);
        convertedExpr = converter.convert(Lists.newArrayList(
                new BinaryPredicateOperator(BinaryType.EQ, cast, value)), context);
        Assertions.assertEquals(Expression.Operation.TRUE, convertedExpr.op());
        convertedExpr = converter.convertStrict(Lists.newArrayList(
                new BinaryPredicateOperator(BinaryType.EQ, cast, value)), context);
        Assertions.assertNull(convertedExpr);

        // Identity casts are safe to unwrap.
        value = ConstantOperator.createInt(11);
        cast = new CastOperator(IntegerType.INT, K1);
        convertedExpr = converter.convert(Lists.newArrayList(
                new BinaryPredicateOperator(BinaryType.EQ, cast, value)), context);
        expectedExpr = Expressions.equal("k1", 11);
        Assertions.assertEquals(expectedExpr.toString(), convertedExpr.toString());

    }

    @Test
    public void testToIcebergExpressionDotColumn() {
        ScalarOperatorToIcebergExpr.IcebergContext context = new ScalarOperatorToIcebergExpr.IcebergContext(SCHEMA.asStruct());
        ScalarOperatorToIcebergExpr converter = new ScalarOperatorToIcebergExpr();

        Expression convertedExpr;

        ConstantOperator value = ConstantOperator.createVarchar("11.11");
        CastOperator cast = new CastOperator(VarcharType.VARCHAR, K17);
        convertedExpr = converter.convert(Lists.newArrayList(
                new BinaryPredicateOperator(BinaryType.LT, cast, value)), context);
        Assertions.assertEquals(Expression.Operation.TRUE, convertedExpr.op());
    }

    @Test
    public void testAndPartialPushdown() {
        ScalarOperatorToIcebergExpr.IcebergContext context = new ScalarOperatorToIcebergExpr.IcebergContext(SCHEMA.asStruct());
        ScalarOperatorToIcebergExpr converter = new ScalarOperatorToIcebergExpr();

        // Build a convertible predicate: k1 > 10
        BinaryPredicateOperator convertible = new BinaryPredicateOperator(
                BinaryType.GT, K1, ConstantOperator.createInt(10));

        // Build an unconvertible predicate: CAST(k6 AS INT) < 5
        // The remaining non-identity cast cannot be converted to an Iceberg predicate.
        CastOperator cast = new CastOperator(IntegerType.INT, K6);
        BinaryPredicateOperator unconvertible = new BinaryPredicateOperator(
                BinaryType.LT, cast, ConstantOperator.createInt(5));

        // Verify that the unconvertible predicate alone produces alwaysTrue
        Expression unconvertibleExpr = converter.convert(Lists.newArrayList(unconvertible), context);
        Assertions.assertEquals(Expression.Operation.TRUE, unconvertibleExpr.op(),
                "Unconvertible predicate should produce alwaysTrue");

        Expression convertedExpr;
        Expression expectedExpr;

        // AND(convertible, unconvertible) -> returns the convertible side
        convertedExpr = converter.convert(Lists.newArrayList(
                new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND,
                        convertible, unconvertible)), context);
        expectedExpr = Expressions.greaterThan("k1", 10);
        Assertions.assertEquals(expectedExpr.toString(), convertedExpr.toString(),
                "AND(convertible, unconvertible) should push down the convertible side");

        // AND(unconvertible, convertible) -> returns the convertible side
        convertedExpr = converter.convert(Lists.newArrayList(
                new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND,
                        unconvertible, convertible)), context);
        expectedExpr = Expressions.greaterThan("k1", 10);
        Assertions.assertEquals(expectedExpr.toString(), convertedExpr.toString(),
                "AND(unconvertible, convertible) should push down the convertible side");

        // OR(convertible, unconvertible) -> returns alwaysTrue (no partial pushdown for OR)
        convertedExpr = converter.convert(Lists.newArrayList(
                new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR,
                        convertible, unconvertible)), context);
        Assertions.assertEquals(Expression.Operation.TRUE, convertedExpr.op(),
                "OR(convertible, unconvertible) should NOT do partial pushdown");

        // NOT(AND(convertible, unconvertible)) -> returns alwaysTrue (no partial pushdown inside NOT)
        CompoundPredicateOperator andOp = new CompoundPredicateOperator(
                CompoundPredicateOperator.CompoundType.AND, convertible, unconvertible);
        convertedExpr = converter.convert(Lists.newArrayList(
                new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.NOT, andOp)), context);
        Assertions.assertEquals(Expression.Operation.TRUE, convertedExpr.op(),
                "NOT(AND(convertible, unconvertible)) should NOT do partial pushdown");

        // AND(convertible1, convertible2) -> returns and(left, right) (regression test)
        BinaryPredicateOperator convertible2 = new BinaryPredicateOperator(
                BinaryType.LT, K2, ConstantOperator.createInt(20));
        convertedExpr = converter.convert(Lists.newArrayList(
                new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND,
                        convertible, convertible2)), context);
        expectedExpr = Expressions.and(
                Expressions.greaterThan("k1", 10),
                Expressions.lessThan("k2", 20));
        Assertions.assertEquals(expectedExpr.toString(), convertedExpr.toString(),
                "AND(convertible1, convertible2) should return and(left, right)");

        // Nested AND: AND(AND(convertible, unconvertible), convertible2) -> returns and(convertible, convertible2)
        CompoundPredicateOperator innerAnd = new CompoundPredicateOperator(
                CompoundPredicateOperator.CompoundType.AND, convertible, unconvertible);
        convertedExpr = converter.convert(Lists.newArrayList(
                new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND,
                        innerAnd, convertible2)), context);
        expectedExpr = Expressions.and(
                Expressions.greaterThan("k1", 10),
                Expressions.lessThan("k2", 20));
        Assertions.assertEquals(expectedExpr.toString(), convertedExpr.toString(),
                "AND(AND(convertible, unconvertible), convertible2) should return and(convertible, convertible2)");

        // Strict mode: AND(convertible, unconvertible) -> returns null (no partial pushdown)
        convertedExpr = converter.convertStrict(Lists.newArrayList(
                new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND,
                        convertible, unconvertible)), context);
        Assertions.assertNull(convertedExpr,
                "Strict mode: AND(convertible, unconvertible) should return null");
    }

    @Test
    public void testConvertLastUpdatedSequenceNumberPredicate() {
        ScalarOperatorToIcebergExpr.IcebergContext context = new ScalarOperatorToIcebergExpr.IcebergContext(SCHEMA.asStruct());
        ScalarOperatorToIcebergExpr converter = new ScalarOperatorToIcebergExpr();

        Expression convertedExpr = converter.convert(Lists.newArrayList(
                        new BinaryPredicateOperator(BinaryType.EQ, LAST_UPDATED_SEQUENCE_NUMBER,
                                ConstantOperator.createBigint(1))),
                context);
        Assertions.assertEquals(Expression.Operation.TRUE, convertedExpr.op());
    }

    @Test
    public void testSkipSyntheticVariantRewriteColumn() {
        ScalarOperatorToIcebergExpr.IcebergContext context = new ScalarOperatorToIcebergExpr.IcebergContext(SCHEMA.asStruct());
        ScalarOperatorToIcebergExpr converter = new ScalarOperatorToIcebergExpr();

        ColumnRefOperator syntheticVariantColumn = new ColumnRefOperator(19, IntegerType.INT, "v.a.b", true, false);
        syntheticVariantColumn.setHints(List.of(VariantPathRewriteRule.COLUMN_REF_HINT));

        Expression convertedExpr = converter.convert(Lists.newArrayList(
                        new BinaryPredicateOperator(BinaryType.EQ, syntheticVariantColumn, ConstantOperator.createInt(10))),
                context);
        Assertions.assertEquals(Expression.Operation.TRUE, convertedExpr.op());
    }

    // _pos is not a column of the table schema: predicates on it are left to the BE instead of failing planning
    @Test
    public void testMetadataColumnPredicateNotPushedDown() {
        ScalarOperatorToIcebergExpr.IcebergContext context = new ScalarOperatorToIcebergExpr.IcebergContext(SCHEMA.asStruct());
        ScalarOperatorToIcebergExpr converter = new ScalarOperatorToIcebergExpr();
        ColumnRefOperator pos = new ColumnRefOperator(100, IntegerType.BIGINT, "_pos", true, false);
        List<ScalarOperator> predicates = List.of(
                new BinaryPredicateOperator(BinaryType.EQ, pos, ConstantOperator.createBigint(0)),
                new InPredicateOperator(false, pos, ConstantOperator.createBigint(1), ConstantOperator.createBigint(2)),
                new IsNullPredicateOperator(false, pos));
        for (ScalarOperator predicate : predicates) {
            Assertions.assertNull(converter.convertStrict(Lists.newArrayList(predicate), context));
            Assertions.assertEquals(Expressions.alwaysTrue().toString(),
                    converter.convert(Lists.newArrayList(predicate), context).toString());
        }
    }

    @Test
    public void testNullConstantNotPushedDown() {
        ScalarOperatorToIcebergExpr.IcebergContext context = new ScalarOperatorToIcebergExpr.IcebergContext(SCHEMA.asStruct());
        ScalarOperatorToIcebergExpr converter = new ScalarOperatorToIcebergExpr();
        ConstantOperator nullDatetime = ConstantOperator.createNull(DateType.DATETIME);
        ConstantOperator datetime = ConstantOperator.createDatetime(LocalDateTime.of(2023, 1, 1, 0, 0, 0));

        List<ScalarOperator> predicates = Lists.newArrayList();
        // k4 is timestamp, k10.k13 is timestamptz
        for (ScalarOperator column : List.of(K4, K13)) {
            predicates.add(new BinaryPredicateOperator(BinaryType.EQ_FOR_NULL, column, nullDatetime));
            predicates.add(new BinaryPredicateOperator(BinaryType.EQ, column, nullDatetime));
            predicates.add(new InPredicateOperator(false, column, datetime, nullDatetime));
            predicates.add(new InPredicateOperator(true, column, datetime, nullDatetime));
        }
        predicates.add(new InPredicateOperator(false, K5, ConstantOperator.createBoolean(true),
                ConstantOperator.createNull(BooleanType.BOOLEAN)));
        predicates.add(new InPredicateOperator(true, K1, ConstantOperator.createInt(1),
                ConstantOperator.createNull(IntegerType.INT)));

        for (ScalarOperator predicate : predicates) {
            Assertions.assertNull(converter.convertStrict(Lists.newArrayList(predicate), context), predicate.toString());
            Assertions.assertEquals(Expression.Operation.TRUE,
                    converter.convert(Lists.newArrayList(predicate), context).op(), predicate.toString());
        }
    }

    @Test
    public void testLikePrefixPushdownRejectsWildcardsAndEscapes() {
        ScalarOperatorToIcebergExpr.IcebergContext context = new ScalarOperatorToIcebergExpr.IcebergContext(SCHEMA.asStruct());
        ScalarOperatorToIcebergExpr converter = new ScalarOperatorToIcebergExpr();

        // a plain prefix is still pushed down
        Assertions.assertEquals(Expressions.startsWith("k6", "abc").toString(),
                convertLike(converter, context, K6, "abc%").toString());

        // 'a_c%' also matches abc1 and axc2, so pushing startsWith("a_c") prunes the data files whose bounds
        // only hold those two and the rows in them go missing
        Assertions.assertEquals(Expression.Operation.TRUE, convertLike(converter, context, K6, "a_c%").op(),
                "Without a session, approximate prefix pruning remains disabled");
        Assertions.assertEquals(Expression.Operation.TRUE, convertLike(converter, context, K15, "a_c%").op(),
                "Approximate prefix pruning remains disabled for nested columns");

        // '\' escapes the character behind it, so the prefix as written is not what the pattern matches
        Assertions.assertEquals(Expression.Operation.TRUE, convertLike(converter, context, K6, "a\\_c%").op(),
                "An escaped underscore is a literal underscore, not the two characters as written");
        Assertions.assertEquals(Expression.Operation.TRUE, convertLike(converter, context, K6, "abc\\%").op(),
                "An escaped trailing percent sign is a literal, not a wildcard");

        // unchanged: a wildcard anywhere but the end was never a prefix match
        Assertions.assertEquals(Expression.Operation.TRUE, convertLike(converter, context, K6, "%abc%").op());
        Assertions.assertEquals(Expression.Operation.TRUE, convertLike(converter, context, K6, "abc").op());
    }

    private static Expression convertLike(ScalarOperatorToIcebergExpr converter,
                                          ScalarOperatorToIcebergExpr.IcebergContext context,
                                          ScalarOperator column, String pattern) {
        return converter.convert(Lists.newArrayList(new LikePredicateOperator(
                LikePredicateOperator.LikeType.LIKE, column, ConstantOperator.createVarchar(pattern))), context);
    }
}
