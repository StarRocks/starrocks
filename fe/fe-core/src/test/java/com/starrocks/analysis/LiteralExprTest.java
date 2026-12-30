// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.analysis;

import com.starrocks.sql.ast.expression.BoolLiteral;
import com.starrocks.sql.ast.expression.DateLiteral;
import com.starrocks.sql.ast.expression.DecimalLiteral;
import com.starrocks.sql.ast.expression.FloatLiteral;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.LargeIntLiteral;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.LiteralExprFactory;
import com.starrocks.sql.ast.expression.NullLiteral;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.ast.expression.VarBinaryLiteral;
import com.starrocks.type.BooleanType;
import com.starrocks.type.CharType;
import com.starrocks.type.DateType;
import com.starrocks.type.DecimalType;
import com.starrocks.type.FloatType;
import com.starrocks.type.HLLType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.NullType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.ScalarType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeFactory;
import com.starrocks.type.VarcharType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.HashSet;
import java.util.List;
import java.util.TimeZone;

public class LiteralExprTest {

    @BeforeAll
    public static void setUp() {
        TimeZone tz = TimeZone.getTimeZone("ETC/GMT-0");
        TimeZone.setDefault(tz);
    }

    @Test
    public void testCreateDefaultNullType() throws Exception {
        Type type = NullType.NULL;
        LiteralExpr expr = LiteralExprFactory.createDefault(type);
        Assertions.assertTrue(expr instanceof NullLiteral);
    }

    @Test
    public void testCreateDefaultBooleanType() throws Exception {
        Type type = BooleanType.BOOLEAN;
        LiteralExpr expr = LiteralExprFactory.createDefault(type);
        Assertions.assertTrue(expr instanceof BoolLiteral);
        Assertions.assertEquals(false, ((BoolLiteral) expr).getValue());
    }

    @Test
    public void testCreateDefaultIntType() throws Exception {
        Type type = IntegerType.INT;
        LiteralExpr expr = LiteralExprFactory.createDefault(type);
        Assertions.assertTrue(expr instanceof IntLiteral);
        Assertions.assertEquals(0, ((IntLiteral) expr).getLongValue());
    }

    @Test
    public void testCreateDefaultBigIntType() throws Exception {
        Type type = IntegerType.BIGINT;
        LiteralExpr expr = LiteralExprFactory.createDefault(type);
        Assertions.assertTrue(expr instanceof IntLiteral);
        Assertions.assertEquals(0, ((IntLiteral) expr).getLongValue());
    }

    @Test
    public void testCreateDefaultLargeIntType() throws Exception {
        Type type = IntegerType.LARGEINT;
        LiteralExpr expr = LiteralExprFactory.createDefault(type);
        Assertions.assertTrue(expr instanceof LargeIntLiteral);
        Assertions.assertEquals(BigInteger.ZERO, ((LargeIntLiteral) expr).getValue());
    }

    @Test
    public void testCreateDefaultFloatType() throws Exception {
        Type type = FloatType.FLOAT;
        LiteralExpr expr = LiteralExprFactory.createDefault(type);
        Assertions.assertTrue(expr instanceof FloatLiteral);
        Assertions.assertEquals(0.0, ((FloatLiteral) expr).getValue());
    }

    @Test
    public void testCreateDefaultDoubleType() throws Exception {
        Type type = FloatType.DOUBLE;
        LiteralExpr expr = LiteralExprFactory.createDefault(type);
        Assertions.assertTrue(expr instanceof FloatLiteral);
        Assertions.assertEquals(0.0, ((FloatLiteral) expr).getValue());
    }

    @Test
    public void testCreateDefaultDecimalType() throws Exception {
        Type type = DecimalType.DECIMALV2;
        LiteralExpr expr = LiteralExprFactory.createDefault(type);
        Assertions.assertTrue(expr instanceof DecimalLiteral);
        Assertions.assertEquals("0", ((DecimalLiteral) expr).getStringValue());
    }

    @Test
    public void testCreateDefaultVarcharType() throws Exception {
        Type type = VarcharType.VARCHAR;
        LiteralExpr expr = LiteralExprFactory.createDefault(type);
        Assertions.assertTrue(expr instanceof StringLiteral);
        Assertions.assertEquals("", ((StringLiteral) expr).getValue());
    }

    @Test
    public void testCreateDefaultCharType() throws Exception {
        Type type = CharType.CHAR;
        LiteralExpr expr = LiteralExprFactory.createDefault(type);
        Assertions.assertTrue(expr instanceof StringLiteral);
        Assertions.assertEquals("", ((StringLiteral) expr).getValue());
    }

    @Test
    public void testCreateDefaultDateType() throws Exception {
        Type type = DateType.DATE;
        LiteralExpr expr = LiteralExprFactory.createDefault(type);
        Assertions.assertTrue(expr instanceof DateLiteral);
        Assertions.assertEquals("1970-01-01", ((DateLiteral) expr).getStringValue());
    }

    @Test
    public void testCreateDefaultDateTimeType() throws Exception {
        Type type = DateType.DATETIME;
        LiteralExpr expr = LiteralExprFactory.createDefault(type);
        Assertions.assertTrue(expr instanceof DateLiteral);
        Assertions.assertEquals("1970-01-01 00:00:00", ((DateLiteral) expr).getStringValue());
    }

    @Test
    public void testVarBinaryLiteralEqualsAndHashByBytes() {
        // Literals parsed separately hold separate arrays; equal bytes must give equal hash codes
        VarBinaryLiteral a = new VarBinaryLiteral(new byte[] {0x01, (byte) 0xAB});
        VarBinaryLiteral b = new VarBinaryLiteral(new byte[] {0x01, (byte) 0xAB});
        VarBinaryLiteral c = new VarBinaryLiteral(new byte[] {0x01});
        Assertions.assertEquals(a, b);
        Assertions.assertEquals(a.hashCode(), b.hashCode());
        Assertions.assertEquals(1, new HashSet<>(List.of(a, b)).size());
        Assertions.assertNotEquals(a, c);
        // equality ignores the type, so the hash must too
        b.setType(new ScalarType(PrimitiveType.BINARY));
        Assertions.assertEquals(a, b);
        Assertions.assertEquals(a.hashCode(), b.hashCode());
    }

    @Test
    public void testStringLiteralWithType() {
        StringLiteral charLiteral = new StringLiteral("ab", CharType.CHAR);
        Assertions.assertEquals(CharType.CHAR, charLiteral.getType());
        Assertions.assertEquals("ab", charLiteral.getValue());
        Type varchar10 = TypeFactory.createVarcharType(10);
        Assertions.assertEquals(varchar10, new StringLiteral("ab", varchar10).getType());
        Assertions.assertEquals(VarcharType.VARCHAR, new StringLiteral("ab").getType());
        Assertions.assertThrows(IllegalArgumentException.class, () -> new StringLiteral("1", IntegerType.INT));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new StringLiteral("x", HLLType.HLL));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new StringLiteral("x", (Type) null));
    }

}
