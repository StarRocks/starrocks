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

package com.starrocks.connector.paimon;

import com.google.common.collect.Lists;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CaseWhenOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.LargeInPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.LikePredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.type.IntegerType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.StringType;
import com.starrocks.type.VarcharType;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.predicate.And;
import org.apache.paimon.predicate.CompoundPredicate;
import org.apache.paimon.predicate.Equal;
import org.apache.paimon.predicate.GreaterOrEqual;
import org.apache.paimon.predicate.GreaterThan;
import org.apache.paimon.predicate.IsNotNull;
import org.apache.paimon.predicate.IsNull;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.LessOrEqual;
import org.apache.paimon.predicate.LessThan;
import org.apache.paimon.predicate.NotEqual;
import org.apache.paimon.predicate.Or;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.predicate.StartsWith;
import org.apache.paimon.types.BigIntType;
import org.apache.paimon.types.BooleanType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.DateType;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.FloatType;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.LocalZonedTimestampType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.SmallIntType;
import org.apache.paimon.types.TimestampType;
import org.apache.paimon.types.TinyIntType;
import org.apache.paimon.types.VarCharType;
import org.apache.paimon.utils.InstantiationUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.List;

public class PaimonPredicateConverterTest {

    private static final List<DataField> DATA_FIELDS =
            Arrays.asList(
                    new DataField(0, "f0", new IntType()),
                    new DataField(1, "f1", new VarCharType()),
                    new DataField(2, "f2", new FloatType()),
                    new DataField(3, "f3", new DateType()),
                    new DataField(4, "f4", new BooleanType()),
                    new DataField(5, "f5", new TimestampType()),
                    new DataField(6, "f6", new BigIntType()),
                    new DataField(7, "f7", new DecimalType()),
                    new DataField(8, "f8", new SmallIntType()),
                    new DataField(9, "f9", new TinyIntType()));
    private static final ColumnRefOperator F0 = new ColumnRefOperator(0, IntegerType.INT, "f0", true, false);
    private static final ColumnRefOperator F1 = new ColumnRefOperator(1, VarcharType.VARCHAR, "f1", true, false);
    private static final ColumnRefOperator F2 = new ColumnRefOperator(2, com.starrocks.type.FloatType.FLOAT, "f2", true, false);
    private static final ColumnRefOperator F3 = new ColumnRefOperator(3, com.starrocks.type.DateType.DATE, "f3", true, false);
    private static final ColumnRefOperator F4 = new ColumnRefOperator(4, com.starrocks.type.BooleanType.BOOLEAN,
            "f4", true, false);
    private static final ColumnRefOperator F5 = new ColumnRefOperator(5, com.starrocks.type.DateType.DATETIME, "f5", true, false);
    private static final ColumnRefOperator F6 = new ColumnRefOperator(6, IntegerType.BIGINT, "f6", true, false);
    private static final ColumnRefOperator F7 = new ColumnRefOperator(7,
            com.starrocks.type.DecimalType.DEFAULT_DECIMAL128, "f7", true, false);
    private static final ColumnRefOperator F8 = new ColumnRefOperator(8, IntegerType.SMALLINT, "f8", true, false);
    private static final ColumnRefOperator F9 = new ColumnRefOperator(9, IntegerType.TINYINT, "f9", true, false);
    private static final PaimonPredicateConverter CONVERTER = new PaimonPredicateConverter(new RowType(DATA_FIELDS));

    @Test
    public void testNull() {
        Predicate result = CONVERTER.convert(null);
        Assertions.assertNull(result);
    }

    @Test
    public void testEq() {
        ConstantOperator value = ConstantOperator.createInt(5);
        ScalarOperator op = new BinaryPredicateOperator(BinaryType.EQ, F0, value);
        Predicate result = CONVERTER.convert(op);
        Assertions.assertTrue(result instanceof LeafPredicate);
        LeafPredicate leafPredicate = (LeafPredicate) result;
        Assertions.assertTrue(leafPredicate.function() instanceof Equal);
        Assertions.assertEquals(5, leafPredicate.literals().get(0));
    }

    @Test
    public void testNotEq() {
        ConstantOperator value = ConstantOperator.createInt(5);
        ScalarOperator op = new BinaryPredicateOperator(BinaryType.NE, F0, value);
        Predicate result = CONVERTER.convert(op);
        Assertions.assertTrue(result instanceof LeafPredicate);
        LeafPredicate leafPredicate = (LeafPredicate) result;
        Assertions.assertTrue(leafPredicate.function() instanceof NotEqual);
        Assertions.assertEquals(5, leafPredicate.literals().get(0));
        ConstantOperator bool = ConstantOperator.createBoolean(false);
        op = new BinaryPredicateOperator(BinaryType.NE, F4, bool);
        result = CONVERTER.convert(op);
        Assertions.assertTrue(result instanceof LeafPredicate);
        leafPredicate = (LeafPredicate) result;
        Assertions.assertTrue(leafPredicate.function() instanceof NotEqual);
        Assertions.assertEquals(false, leafPredicate.literals().get(0));
    }

    @Test
    public void testLessEq() {
        ConstantOperator value = ConstantOperator.createInt(5);
        ScalarOperator op = new BinaryPredicateOperator(BinaryType.LE, F0, value);
        Predicate result = CONVERTER.convert(op);
        Assertions.assertTrue(result instanceof LeafPredicate);
        LeafPredicate leafPredicate = (LeafPredicate) result;
        Assertions.assertTrue(leafPredicate.function() instanceof LessOrEqual);
        Assertions.assertEquals(5, leafPredicate.literals().get(0));
    }

    @Test
    public void testLessThan() {
        ConstantOperator value = ConstantOperator.createInt(5);
        ScalarOperator op = new BinaryPredicateOperator(BinaryType.LT, F0, value);
        Predicate result = CONVERTER.convert(op);
        Assertions.assertTrue(result instanceof LeafPredicate);
        LeafPredicate leafPredicate = (LeafPredicate) result;
        Assertions.assertTrue(leafPredicate.function() instanceof LessThan);
        Assertions.assertEquals(5, leafPredicate.literals().get(0));
    }

    @Test
    public void testGreaterEq() {
        ConstantOperator value = ConstantOperator.createInt(5);
        ScalarOperator op = new BinaryPredicateOperator(BinaryType.GE, F0, value);
        Predicate result = CONVERTER.convert(op);
        Assertions.assertTrue(result instanceof LeafPredicate);
        LeafPredicate leafPredicate = (LeafPredicate) result;
        Assertions.assertTrue(leafPredicate.function() instanceof GreaterOrEqual);
        Assertions.assertEquals(5, leafPredicate.literals().get(0));
    }

    @Test
    public void testGreaterThan() {
        ConstantOperator value = ConstantOperator.createInt(5);
        ScalarOperator op = new BinaryPredicateOperator(BinaryType.GT, F0, value);
        Predicate result = CONVERTER.convert(op);
        Assertions.assertTrue(result instanceof LeafPredicate);
        LeafPredicate leafPredicate = (LeafPredicate) result;
        Assertions.assertTrue(leafPredicate.function() instanceof GreaterThan);
        Assertions.assertEquals(5, leafPredicate.literals().get(0));
    }

    @Test
    public void testNullOp() {
        ScalarOperator op = new IsNullPredicateOperator(false, F0);
        Predicate result = CONVERTER.convert(op);
        Assertions.assertTrue(result instanceof LeafPredicate);
        LeafPredicate leafPredicate = (LeafPredicate) result;
        Assertions.assertTrue(leafPredicate.function() instanceof IsNull);
    }

    @Test
    public void testNotNullOp() {
        ScalarOperator op = new IsNullPredicateOperator(true, F0);
        Predicate result = CONVERTER.convert(op);
        Assertions.assertTrue(result instanceof LeafPredicate);
        LeafPredicate leafPredicate = (LeafPredicate) result;
        Assertions.assertTrue(leafPredicate.function() instanceof IsNotNull);
    }

    @Test
    public void testIn() {
        List<ScalarOperator> inOp = Lists.newArrayList();
        inOp.add(F0);
        inOp.add(ConstantOperator.createInt(11));
        inOp.add(ConstantOperator.createInt(22));
        inOp.add(ConstantOperator.createInt(333));
        InPredicateOperator op = new InPredicateOperator(false, inOp);
        Predicate result = CONVERTER.convert(op);
        Assertions.assertTrue(result instanceof CompoundPredicate);
        CompoundPredicate compoundPredicate = (CompoundPredicate) result;
        Assertions.assertTrue(compoundPredicate.function() instanceof Or);
        Assertions.assertEquals(2, compoundPredicate.children().size());

        // Paimon 2.0 builds OR chains as a balanced binary tree split at the midpoint
        // (PredicateBuilder.buildBinaryTree), so three literals become Or(11, Or(22, 333)).
        Assertions.assertTrue(compoundPredicate.children().get(0) instanceof LeafPredicate);
        LeafPredicate child1 = (LeafPredicate) compoundPredicate.children().get(0);
        Assertions.assertTrue(child1.function() instanceof Equal);
        Assertions.assertEquals(1, child1.literals().size());
        Assertions.assertEquals(11, child1.literals().get(0));

        Assertions.assertTrue(compoundPredicate.children().get(1) instanceof CompoundPredicate);
        CompoundPredicate child2 = (CompoundPredicate) compoundPredicate.children().get(1);
        Assertions.assertTrue(child2.function() instanceof Or);
        Assertions.assertEquals(2, child2.children().size());

        LeafPredicate child21 = (LeafPredicate) child2.children().get(0);
        Assertions.assertTrue(child21.function() instanceof Equal);
        Assertions.assertEquals(1, child21.literals().size());
        Assertions.assertEquals(22, child21.literals().get(0));

        LeafPredicate child22 = (LeafPredicate) child2.children().get(1);
        Assertions.assertTrue(child22.function() instanceof Equal);
        Assertions.assertEquals(1, child22.literals().size());
        Assertions.assertEquals(333, child22.literals().get(0));
    }

    @Test
    public void testLike() {
        ConstantOperator value = ConstantOperator.createVarchar("ttt%");
        ScalarOperator op = new LikePredicateOperator(LikePredicateOperator.LikeType.LIKE, F1, value);
        Predicate result = CONVERTER.convert(op);
        Assertions.assertTrue(result instanceof LeafPredicate);
        LeafPredicate leafPredicate = (LeafPredicate) result;
        Assertions.assertTrue(leafPredicate.function() instanceof StartsWith);
        Assertions.assertEquals("ttt", leafPredicate.literals().get(0).toString());
    }

    @Test
    public void testAnd() {
        BinaryPredicateOperator op1 = new BinaryPredicateOperator(
                BinaryType.GT, F0, ConstantOperator.createInt(2));
        BinaryPredicateOperator op2 = new BinaryPredicateOperator(
                BinaryType.LT, F0, ConstantOperator.createInt(5));
        ScalarOperator op = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND, op1, op2);
        Predicate result = CONVERTER.convert(op);
        Assertions.assertTrue(result instanceof CompoundPredicate);
        CompoundPredicate compoundPredicate = (CompoundPredicate) result;
        Assertions.assertTrue(compoundPredicate.function() instanceof And);
        Assertions.assertEquals(2, compoundPredicate.children().size());

        Assertions.assertTrue(compoundPredicate.children().get(0) instanceof LeafPredicate);
        LeafPredicate p1 = (LeafPredicate) compoundPredicate.children().get(0);
        Assertions.assertTrue(p1.function() instanceof GreaterThan);
        Assertions.assertEquals(2, p1.literals().get(0));

        Assertions.assertTrue(compoundPredicate.children().get(1) instanceof LeafPredicate);
        LeafPredicate p2 = (LeafPredicate) compoundPredicate.children().get(1);
        Assertions.assertTrue(p2.function() instanceof LessThan);
        Assertions.assertEquals(5, p2.literals().get(0));
    }

    @Test
    public void testOr() {
        BinaryPredicateOperator op1 = new BinaryPredicateOperator(
                BinaryType.GE, F0, ConstantOperator.createInt(44));
        BinaryPredicateOperator op2 = new BinaryPredicateOperator(
                BinaryType.LE, F0, ConstantOperator.createInt(22));
        ScalarOperator op = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR, op1, op2);
        Predicate result = CONVERTER.convert(op);
        Assertions.assertTrue(result instanceof CompoundPredicate);
        CompoundPredicate compoundPredicate = (CompoundPredicate) result;
        Assertions.assertTrue(compoundPredicate.function() instanceof Or);
        Assertions.assertEquals(2, compoundPredicate.children().size());

        Assertions.assertTrue(compoundPredicate.children().get(0) instanceof LeafPredicate);
        LeafPredicate p1 = (LeafPredicate) compoundPredicate.children().get(0);
        Assertions.assertTrue(p1.function() instanceof GreaterOrEqual);
        Assertions.assertEquals(44, p1.literals().get(0));

        Assertions.assertTrue(compoundPredicate.children().get(1) instanceof LeafPredicate);
        LeafPredicate p2 = (LeafPredicate) compoundPredicate.children().get(1);
        Assertions.assertTrue(p2.function() instanceof LessOrEqual);
        Assertions.assertEquals(22, p2.literals().get(0));
    }

    @Test
    public void testBinaryString() {
        ConstantOperator value = ConstantOperator.createVarchar("ttt");
        ScalarOperator op = new BinaryPredicateOperator(BinaryType.EQ, F1, value);
        Predicate result = CONVERTER.convert(op);
        Assertions.assertTrue(result instanceof LeafPredicate);
        LeafPredicate leafPredicate = (LeafPredicate) result;
        Assertions.assertEquals(BinaryString.fromString("ttt"), leafPredicate.literals().get(0));
    }

    @Test
    public void testDecimal() {
        ConstantOperator value = ConstantOperator.createDecimal(new BigDecimal(14.11),
                com.starrocks.type.DecimalType.DEFAULT_DECIMAL128);
        ScalarOperator op = new BinaryPredicateOperator(BinaryType.EQ, F2, value);
        Predicate result = CONVERTER.convert(op);
        Assertions.assertTrue(result instanceof LeafPredicate);
        LeafPredicate leafPredicate = (LeafPredicate) result;
        Assertions.assertEquals(14.11, leafPredicate.literals().get(0));
    }

    @Test
    public void testCastOnColumnIsNotPushedDown() {
        // a cast on the column can change the comparison (rounding, narrowing, string formats), so the
        // predicate stays with StarRocks, same as the BE converter which only accepts bare slots
        Object[][] cases = {
                {IntegerType.INT, F0, ConstantOperator.createDouble(11.11)},
                {com.starrocks.type.DateType.DATE, F1, ConstantOperator.createVarchar("2025-01-01")},
                {com.starrocks.type.FloatType.DOUBLE, F2, ConstantOperator.createFloat(11.11)},
                {StringType.STRING, F3, ConstantOperator.createDate(LocalDate.parse("2025-01-01").atTime(0, 0))},
                {IntegerType.INT, F1, ConstantOperator.createBoolean(true)},
                {IntegerType.INT, F0, ConstantOperator.createBoolean(false)},
                {VarcharType.VARCHAR, F1, ConstantOperator.createDatetime(LocalDate.parse("2025-01-01").atTime(0, 0))},
                {com.starrocks.type.BooleanType.BOOLEAN, F4, ConstantOperator.createTinyInt((byte) 0)},
                {com.starrocks.type.DateType.DATETIME, F5, ConstantOperator.createVarchar("2025-01-01 00:00:00")},
                {IntegerType.BIGINT, F6, ConstantOperator.createInt(200)},
                {IntegerType.BIGINT, F8, ConstantOperator.createInt(200)},
                {IntegerType.BIGINT, F9, ConstantOperator.createInt(10)},
                {com.starrocks.type.DecimalType.DEFAULT_DECIMAL128, F7, ConstantOperator.createDouble(14.11)},
        };
        for (Object[] c : cases) {
            CastOperator cast = new CastOperator((com.starrocks.type.Type) c[0], (ColumnRefOperator) c[1]);
            Predicate result = CONVERTER.convert(new BinaryPredicateOperator(BinaryType.EQ, cast, (ConstantOperator) c[2]));
            Assertions.assertNull(result, "cast to " + c[0] + " on " + ((ColumnRefOperator) c[1]).getName());
        }
        Assertions.assertNull(CONVERTER.convert(new IsNullPredicateOperator(false, new CastOperator(IntegerType.BIGINT, F0))));
        Assertions.assertNull(CONVERTER.convert(new InPredicateOperator(false, new CastOperator(IntegerType.BIGINT, F0),
                ConstantOperator.createInt(1), ConstantOperator.createInt(2))));

        // CAST(d AS DECIMAL(15,1)) = 1.2 on DECIMAL(15,2): stored 1.16 matches the SQL predicate after
        // rounding but not a pushed-down d = 1.20, so it must not be pushed; the bare column still is
        RowType rowType = new RowType(List.of(new DataField(0, "d", new DecimalType(15, 2))));
        PaimonPredicateConverter converter = new PaimonPredicateConverter(rowType);
        ColumnRefOperator d = new ColumnRefOperator(0,
                new com.starrocks.type.DecimalType(PrimitiveType.DECIMAL64, 15, 2), "d", true, false);
        ConstantOperator lit = ConstantOperator.createDecimal(new BigDecimal("1.2"),
                new com.starrocks.type.DecimalType(PrimitiveType.DECIMAL64, 15, 1));
        CastOperator rounding = new CastOperator(new com.starrocks.type.DecimalType(PrimitiveType.DECIMAL64, 15, 1), d);
        Assertions.assertNull(converter.convert(new BinaryPredicateOperator(BinaryType.EQ, rounding, lit)));
        assertDecimalLeaf(converter.convert(new BinaryPredicateOperator(BinaryType.EQ, d, lit)), Equal.class, "1.20", 15, 2);
    }

    @Test
    public void testOrWithFunction() {
        //    (f0 = 44 and (case when f0 = 44 then 'test' end) = 'test')
        // OR (f0 <= 46 and (case when f0 = 44 then 'test' end) = 'test')
        // OR((case when f0 = 44 then 'test' end) = 'test' and f1 like 'ttt%')
        // return f0 = 44 OR f0 <= 46 OR f0 <= 20
        BinaryPredicateOperator op2 = new BinaryPredicateOperator(
                BinaryType.EQ, F0, ConstantOperator.createInt(44));
        CaseWhenOperator caseWhenOperator = new CaseWhenOperator(IntegerType.INT, op2, null,
                Lists.newArrayList(op2, ConstantOperator.createVarchar("test")));
        BinaryPredicateOperator test =
                new BinaryPredicateOperator(BinaryType.EQ, caseWhenOperator, ConstantOperator.createVarchar("test"));
        ScalarOperator op20 = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND, op2,
                test.clone());

        BinaryPredicateOperator op12 = new BinaryPredicateOperator(
                BinaryType.LE, F0, ConstantOperator.createInt(46));
        ScalarOperator op21 = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND, op12,
                test.clone());

        ConstantOperator value = ConstantOperator.createVarchar("ttt%");
        ScalarOperator op13 = new LikePredicateOperator(LikePredicateOperator.LikeType.LIKE, F1, value);
        ScalarOperator op22 = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND,
                test.clone(), op13);

        CompoundPredicateOperator compoundPredicateOperator =
                new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR, op20, op21);
        CompoundPredicateOperator compoundPredicateOperator1 =
                new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR, compoundPredicateOperator,
                        op22);
        CompoundPredicate convert = (CompoundPredicate) CONVERTER.convert(compoundPredicateOperator1);
        Assertions.assertTrue(
                "Or([Or([Equal(f0, 44), LessOrEqual(f0, 46)]), StartsWith(f1, ttt)])".equals(convert.toString()));

        // (case when f0 = 44 then 'test' end) = 'test'
        // OR (f0 <= 46 and (case when f0 = 44 then 'test' end) = 'test')
        // return null
        ScalarOperator op40 = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR, test.clone(),
                op21.clone());
        CompoundPredicate convert1 = (CompoundPredicate) CONVERTER.convert(op40.clone());
        Assertions.assertTrue(convert1 == null);

        // NOT ((case when f0 = 44 then 'test' end) = 'test' and  f1 like 'ttt%')
        // return null
        ScalarOperator op52 = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.NOT, op22.clone());
        Predicate convert2 = CONVERTER.convert(op52);
        Assertions.assertTrue(convert2 == null);
    }

    private static Predicate convertDecimalPredicate(PrimitiveType srType, int precision, int scale,
                                                     BinaryType op, ConstantOperator literal) {
        RowType rowType = new RowType(List.of(new DataField(0, "d", new DecimalType(precision, scale))));
        ColumnRefOperator col = new ColumnRefOperator(0,
                new com.starrocks.type.DecimalType(srType, precision, scale), "d", true, false);
        return new PaimonPredicateConverter(rowType).convert(new BinaryPredicateOperator(op, col, literal));
    }

    private static void assertDecimalLeaf(Predicate result, Class<?> function, String expected, int precision,
                                          int scale) {
        Assertions.assertNotNull(result, "decimal predicate must be pushed down");
        Assertions.assertTrue(result instanceof LeafPredicate);
        LeafPredicate leaf = (LeafPredicate) result;
        Assertions.assertTrue(function.isInstance(leaf.function()));
        Decimal literal = (Decimal) leaf.literals().get(0);
        Assertions.assertEquals(precision, literal.precision());
        Assertions.assertEquals(scale, literal.scale());
        Assertions.assertEquals(new BigDecimal(expected), literal.toBigDecimal());
    }

    @Test
    public void testDecimalColumnPredicateUsesColumnPrecisionAndScale() {
        Predicate d64 = convertDecimalPredicate(PrimitiveType.DECIMAL64, 15, 2, BinaryType.LT,
                ConstantOperator.createDecimal(new BigDecimal("5.00"),
                        new com.starrocks.type.DecimalType(PrimitiveType.DECIMAL64, 15, 2)));
        assertDecimalLeaf(d64, LessThan.class, "5.00", 15, 2);

        Predicate d32 = convertDecimalPredicate(PrimitiveType.DECIMAL32, 9, 2, BinaryType.EQ,
                ConstantOperator.createDecimal(new BigDecimal("123.45"),
                        new com.starrocks.type.DecimalType(PrimitiveType.DECIMAL32, 9, 2)));
        assertDecimalLeaf(d32, Equal.class, "123.45", 9, 2);

        Predicate d128 = convertDecimalPredicate(PrimitiveType.DECIMAL128, 38, 9, BinaryType.GE,
                ConstantOperator.createDecimal(new BigDecimal("12345678901234567890.123456789"),
                        com.starrocks.type.DecimalType.DEFAULT_DECIMAL128));
        assertDecimalLeaf(d128, GreaterOrEqual.class, "12345678901234567890.123456789", 38, 9);
    }

    @Test
    public void testDecimalColumnWithIntegerLiteral() {
        Predicate result = convertDecimalPredicate(PrimitiveType.DECIMAL64, 15, 2, BinaryType.LT,
                ConstantOperator.createInt(5));
        assertDecimalLeaf(result, LessThan.class, "5.00", 15, 2);
    }

    @Test
    public void testDecimalLiteralSurvivesPredicateSerialization() throws Exception {
        // the JNI reader gets the predicate through this serialization; a wrong scale used to become 5e14 here
        Predicate pushed = convertDecimalPredicate(PrimitiveType.DECIMAL64, 15, 2, BinaryType.GT,
                ConstantOperator.createDecimal(new BigDecimal("0.05"),
                        new com.starrocks.type.DecimalType(PrimitiveType.DECIMAL64, 15, 2)));
        assertDecimalLeaf(pushed, GreaterThan.class, "0.05", 15, 2);
        Predicate roundTrip = InstantiationUtil.deserializeObject(InstantiationUtil.serializeObject(pushed),
                getClass().getClassLoader());
        assertDecimalLeaf(roundTrip, GreaterThan.class, "0.05", 15, 2);
        InternalRow minValues = GenericRow.of(Decimal.fromBigDecimal(new BigDecimal("0.00"), 15, 2));
        InternalRow maxValues = GenericRow.of(Decimal.fromBigDecimal(new BigDecimal("0.10"), 15, 2));
        Assertions.assertTrue(roundTrip.test(100, minValues, maxValues, new GenericArray(new Long[] {0L})));

        Predicate trailingZeros = convertDecimalPredicate(PrimitiveType.DECIMAL64, 15, 2, BinaryType.LT,
                ConstantOperator.createDecimal(new BigDecimal("5.000"),
                        new com.starrocks.type.DecimalType(PrimitiveType.DECIMAL64, 15, 3)));
        assertDecimalLeaf(trailingZeros, LessThan.class, "5.00", 15, 2);
    }

    @Test
    public void testDecimalLiteralExceedingColumnPrecisionIsNotPushedDown() {
        // 21 digits do not fit DECIMAL(15,2); Decimal.fromBigDecimal returns null instead of truncating
        Predicate result = convertDecimalPredicate(PrimitiveType.DECIMAL64, 15, 2, BinaryType.GT,
                ConstantOperator.createDecimal(new BigDecimal("100000000000000000000"),
                        com.starrocks.type.DecimalType.DEFAULT_DECIMAL128));
        Assertions.assertNull(result);
        // 13 integer digits is the most DECIMAL(15,2) holds
        Predicate fits = convertDecimalPredicate(PrimitiveType.DECIMAL64, 15, 2, BinaryType.GT,
                ConstantOperator.createDecimal(new BigDecimal("9999999999999.99"),
                        new com.starrocks.type.DecimalType(PrimitiveType.DECIMAL64, 15, 2)));
        assertDecimalLeaf(fits, GreaterThan.class, "9999999999999.99", 15, 2);
    }

    @Test
    public void testDecimalLiteralWiderScaleThanColumnIsNotPushedDown() {
        Predicate result = convertDecimalPredicate(PrimitiveType.DECIMAL64, 15, 2, BinaryType.LT,
                ConstantOperator.createDecimal(new BigDecimal("5.005"),
                        new com.starrocks.type.DecimalType(PrimitiveType.DECIMAL64, 15, 3)));
        Assertions.assertNull(result);
    }

    @Test
    public void testLikePrefixPushdownRejectsWildcardsAndEscapes() {
        // 'a_c%' also matches abc1 and axc2, so pushing startsWith("a_c") prunes the data files whose
        // statistics only hold those two and the rows in them go missing
        Assertions.assertNull(CONVERTER.convert(new LikePredicateOperator(
                        LikePredicateOperator.LikeType.LIKE, F1, ConstantOperator.createVarchar("a_c%"))),
                "A single-character wildcard has no prefix form");

        // '\' escapes the character behind it, so the prefix as written is not what the pattern matches
        Assertions.assertNull(CONVERTER.convert(new LikePredicateOperator(
                        LikePredicateOperator.LikeType.LIKE, F1, ConstantOperator.createVarchar("a\\_c%"))),
                "An escaped underscore is a literal underscore, not the two characters as written");
        Assertions.assertNull(CONVERTER.convert(new LikePredicateOperator(
                        LikePredicateOperator.LikeType.LIKE, F1, ConstantOperator.createVarchar("abc\\%"))),
                "An escaped trailing percent sign is a literal, not a wildcard");
    }

    @Test
    public void testReversedComparisonsAndLiteralCasts() {
        PredicateBuilder builder = new PredicateBuilder(new RowType(DATA_FIELDS));
        // Reversed comparisons commute cleanly to column-on-left.
        Assertions.assertEquals(builder.greaterThan(0, 5),
                CONVERTER.convert(new BinaryPredicateOperator(BinaryType.LT, ConstantOperator.createInt(5), F0)));
        Assertions.assertEquals(builder.greaterOrEqual(0, 5),
                CONVERTER.convert(new BinaryPredicateOperator(BinaryType.LE, ConstantOperator.createInt(5), F0)));
        Assertions.assertEquals(builder.lessThan(0, 5),
                CONVERTER.convert(new BinaryPredicateOperator(BinaryType.GT, ConstantOperator.createInt(5), F0)));
        Assertions.assertEquals(builder.lessOrEqual(0, 5),
                CONVERTER.convert(new BinaryPredicateOperator(BinaryType.GE, ConstantOperator.createInt(5), F0)));
        Assertions.assertEquals(builder.equal(0, 5),
                CONVERTER.convert(new BinaryPredicateOperator(BinaryType.EQ, ConstantOperator.createInt(5), F0)));
        Assertions.assertEquals(builder.notEqual(0, 5),
                CONVERTER.convert(new BinaryPredicateOperator(BinaryType.NE, ConstantOperator.createInt(5), F0)));

        // Unresolved CAST on a literal must not be stripped: CAST(CAST(2 AS BOOLEAN) AS INT) is 1, not 2.
        CastOperator nestedCast = new CastOperator(IntegerType.INT,
                new CastOperator(com.starrocks.type.BooleanType.BOOLEAN, ConstantOperator.createInt(2)));
        ScalarOperator castEq = new BinaryPredicateOperator(BinaryType.EQ, F0, nestedCast);
        Assertions.assertNull(CONVERTER.convert(castEq));

        // Nested AND/OR with an unsupported child: keep safe over-approximation for AND, drop whole OR.
        ScalarOperator eq1 = new BinaryPredicateOperator(BinaryType.EQ, F0, ConstantOperator.createInt(1));
        ScalarOperator eq2 = new BinaryPredicateOperator(BinaryType.EQ, F0, ConstantOperator.createInt(2));
        ScalarOperator andInsideOr = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR,
                new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND, eq1, castEq), eq2);
        Assertions.assertEquals(PredicateBuilder.or(builder.equal(0, 1), builder.equal(0, 2)),
                CONVERTER.convert(andInsideOr));
        ScalarOperator orWithUnsupported = new CompoundPredicateOperator(
                CompoundPredicateOperator.CompoundType.OR, eq1, castEq);
        Assertions.assertNull(CONVERTER.convert(orWithUnsupported));
    }

    @Test
    public void testNullLiteralsRemainResidual() {
        for (ColumnRefOperator column : List.of(F0, F1, F2, F3, F4, F5, F6, F7, F8, F9)) {
            ConstantOperator nullValue = ConstantOperator.createNull(column.getType());
            Assertions.assertNull(CONVERTER.convert(new BinaryPredicateOperator(BinaryType.EQ, column, nullValue)));
            Assertions.assertNull(CONVERTER.convert(new BinaryPredicateOperator(BinaryType.EQ, nullValue, column)));
            Assertions.assertNull(CONVERTER.convert(new InPredicateOperator(false, column, nullValue)));
            Assertions.assertNull(CONVERTER.convert(new InPredicateOperator(true, column, nullValue)));
        }
        Assertions.assertNull(CONVERTER.convert(new CallOperator(
                "starts_with", com.starrocks.type.BooleanType.BOOLEAN,
                List.of(F1, ConstantOperator.createNull(VarcharType.VARCHAR)))));
        Assertions.assertTrue(CONVERTER.convert(new IsNullPredicateOperator(false, F0)) instanceof LeafPredicate);
    }

    @Test
    public void testStartsWithAndNegation() {
        PredicateBuilder builder = new PredicateBuilder(new RowType(DATA_FIELDS));
        // Direct starts_with accepts literal prefixes including '_' and '\' without LIKE wildcard semantics.
        Predicate startsWith = CONVERTER.convert(new CallOperator(
                "starts_with", com.starrocks.type.BooleanType.BOOLEAN,
                List.of(F1, ConstantOperator.createVarchar("a_c\\"))));
        Assertions.assertEquals(builder.startsWith(1, BinaryString.fromString("a_c\\")), startsWith);

        var prefix = ConstantOperator.createVarchar("us");
        var call = new CallOperator("starts_with", com.starrocks.type.BooleanType.BOOLEAN, List.of(F1, prefix));
        Assertions.assertNull(CONVERTER.convert(new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.NOT, call)));
        Assertions.assertNull(CONVERTER.convert(new CallOperator("starts_with", com.starrocks.type.BooleanType.BOOLEAN,
                List.of(F0, prefix))));
        Assertions.assertNull(CONVERTER.convert(new CallOperator("starts_with", com.starrocks.type.BooleanType.BOOLEAN,
                List.of(F1, ConstantOperator.createInt(1)))));
        var charConverter = new PaimonPredicateConverter(new RowType(List.of(new DataField(1, "f1", DataTypes.CHAR(5)))));
        Assertions.assertNull(charConverter.convert(call));
        var supported = new BinaryPredicateOperator(BinaryType.EQ, F0, ConstantOperator.createInt(1));
        var residual = new BinaryPredicateOperator(BinaryType.EQ, F0, new CastOperator(IntegerType.INT, prefix));
        for (var type : List.of(CompoundPredicateOperator.CompoundType.AND, CompoundPredicateOperator.CompoundType.OR)) {
            var partial = new CompoundPredicateOperator(type, supported, residual);
            Assertions.assertNull(CONVERTER.convert(
                    new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.NOT, partial)));
        }
    }

    @Test
    public void testUnknownColumnsAndIncompatibleLiteralsAreResidual() {
        var missing = new ColumnRefOperator(23, VarcharType.VARCHAR, "missing", true);
        var prefix = ConstantOperator.createVarchar("us%");
        Assertions.assertNull(CONVERTER.convert(new IsNullPredicateOperator(false, missing)));
        Assertions.assertNull(CONVERTER.convert(new BinaryPredicateOperator(BinaryType.EQ, prefix, missing)));
        Assertions.assertNull(CONVERTER.convert(new InPredicateOperator(false, missing, prefix)));
        Assertions.assertNull(CONVERTER.convert(new LikePredicateOperator(LikePredicateOperator.LikeType.LIKE, missing, prefix)));
        Assertions.assertNull(CONVERTER.convert(new BinaryPredicateOperator(BinaryType.EQ, F0, prefix)));
        Assertions.assertNull(CONVERTER.convert(new BinaryPredicateOperator(BinaryType.EQ_FOR_NULL, prefix, F1)));
        Assertions.assertNull(CONVERTER.convert(new LargeInPredicateOperator("1,2", List.of(1, 2), 2, false,
                IntegerType.INT, List.of(F0))));
        var ltz = new PaimonPredicateConverter(new RowType(List.of(new DataField(5, "f5", new LocalZonedTimestampType(3)))));
        Assertions.assertNull(ltz.convert(new BinaryPredicateOperator(BinaryType.EQ, F5,
                ConstantOperator.createDatetime(LocalDate.of(2026, 1, 1).atStartOfDay()))));
    }
}
