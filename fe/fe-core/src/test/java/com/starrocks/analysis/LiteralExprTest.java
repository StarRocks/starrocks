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
import com.starrocks.sql.ast.expression.Expr;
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
import com.starrocks.type.IntegerType;
import com.starrocks.type.NullType;
import com.starrocks.type.Type;
import com.starrocks.type.VarcharType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.HashMap;
import java.util.Map;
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
    public void testVarBinaryLiteralHashCodeMatchesEquals() {
        // Regression test for issue 84424 (Object.hashCode contract): equal VARBINARY literals built
        // from distinct byte[] instances must produce the same hashCode() so hash-based Expr maps
        // (e.g., ExpressionMapping) look them up by value rather than array identity.
        VarBinaryLiteral hexLower = new VarBinaryLiteral("4a");
        VarBinaryLiteral hexUpper = new VarBinaryLiteral("4A");
        VarBinaryLiteral fromBytes = new VarBinaryLiteral(new byte[] {0x4a});
        VarBinaryLiteral different = new VarBinaryLiteral("4b");

        Assertions.assertEquals(hexLower, hexUpper);
        Assertions.assertEquals(hexLower.hashCode(), hexUpper.hashCode());
        Assertions.assertEquals(hexLower, fromBytes);
        Assertions.assertEquals(hexLower.hashCode(), fromBytes.hashCode());
        Assertions.assertNotEquals(hexLower, different);

        Map<Expr, String> exprMap = new HashMap<>();
        exprMap.put(hexLower, "found");
        Assertions.assertEquals("found", exprMap.get(hexUpper));
        Assertions.assertEquals("found", exprMap.get(fromBytes));

        VarBinaryLiteral emptyFromHex = new VarBinaryLiteral("");
        VarBinaryLiteral emptyFromBytes = new VarBinaryLiteral(new byte[0]);
        Assertions.assertEquals(emptyFromHex, emptyFromBytes);
        Assertions.assertEquals(emptyFromHex.hashCode(), emptyFromBytes.hashCode());

        VarBinaryLiteral nullVal1 = new VarBinaryLiteral();
        VarBinaryLiteral nullVal2 = new VarBinaryLiteral();
        Assertions.assertEquals(nullVal1, nullVal2);
        Assertions.assertEquals(nullVal1.hashCode(), nullVal2.hashCode());
        Assertions.assertNotEquals(nullVal1, emptyFromBytes);
    }

}
