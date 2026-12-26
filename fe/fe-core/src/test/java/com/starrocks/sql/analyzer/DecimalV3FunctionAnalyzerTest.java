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


package com.starrocks.sql.analyzer;

import com.google.common.collect.Lists;
import com.starrocks.catalog.AggregateFunction;
import com.starrocks.catalog.Function;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.TableName;
import com.starrocks.common.AnalysisException;
import com.starrocks.sql.ast.expression.ArithmeticExpr;
import com.starrocks.sql.ast.expression.DecimalLiteral;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.ast.expression.FloatLiteral;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.type.ArrayType;
import com.starrocks.type.BooleanType;
import com.starrocks.type.DecimalType;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.NullType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeFactory;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Arrays;
import java.util.List;

public class DecimalV3FunctionAnalyzerTest {

    @Test
    public void testGetFnOfTruncateForDouble() throws AnalysisException {
        List<Expr> params = Lists.newArrayList();
        params.add(new FloatLiteral(18450.76));
        params.add(new IntLiteral(1));
        FunctionCallExpr node = new FunctionCallExpr(FunctionSet.TRUNCATE, params);

        List<Type> paramTypes = Lists.newArrayList();
        paramTypes.add(FloatType.DOUBLE);
        paramTypes.add(IntegerType.TINYINT);

        Function function = ExprUtils.getBuiltinFunction(FunctionSet.TRUNCATE, paramTypes.toArray(new Type[0]),
                Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF);
        Assertions.assertNotNull(function);
        Function newFn = DecimalV3FunctionAnalyzer.getFunctionOfRound(node, function, paramTypes);
        Type returnType = newFn.getReturnType();
        Assertions.assertTrue(returnType.isDouble());
    }

    @Test
    public void testGetFnOfTruncateForDecimalAndIntLiteral() {
        List<Expr> params = Lists.newArrayList();
        params.add(new DecimalLiteral(new BigDecimal(new BigInteger("1845076"), 2)));
        params.add(new IntLiteral(1));
        FunctionCallExpr node = new FunctionCallExpr(FunctionSet.TRUNCATE, params);

        List<Type> paramTypes = Lists.newArrayList();
        paramTypes.add(TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL32, 7, 2));
        paramTypes.add(IntegerType.TINYINT);

        Function function = ExprUtils.getBuiltinFunction(FunctionSet.TRUNCATE, paramTypes.toArray(new Type[0]),
                Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF);
        Assertions.assertNotNull(function);
        Function newFn = DecimalV3FunctionAnalyzer.getFunctionOfRound(node, function, paramTypes);
        Type returnType = newFn.getReturnType();
        Assertions.assertTrue(returnType.isDecimalV3());
        Assertions.assertEquals(Integer.valueOf(38), returnType.getPrecision());
    }

    @Test
    public void testGetFnOfTruncateForDecimalAndSlotRef() {
        List<Expr> params = Lists.newArrayList();
        params.add(new DecimalLiteral(new BigDecimal(new BigInteger("1845076"), 2)));
        TableName tableName = new TableName("db", "table");
        SlotRef slotRef = new SlotRef(tableName, "v1");
        params.add(slotRef);
        FunctionCallExpr node = new FunctionCallExpr(FunctionSet.TRUNCATE, params);

        List<Type> paramTypes = Lists.newArrayList();
        paramTypes.add(TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL32, 7, 2));
        paramTypes.add(IntegerType.TINYINT);

        Function function = ExprUtils.getBuiltinFunction(FunctionSet.TRUNCATE, paramTypes.toArray(new Type[0]),
                Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF);
        Assertions.assertNotNull(function);
        Function newFn = DecimalV3FunctionAnalyzer.getFunctionOfRound(node, function, paramTypes);
        Type returnType = newFn.getReturnType();
        Assertions.assertTrue(returnType.isDecimalV3());
        Assertions.assertEquals(Integer.valueOf(38), returnType.getPrecision());
    }

    @Test
    public void testGetFnOfTruncateForDecimalAndConstantExpression() {
        List<Expr> params = Lists.newArrayList();
        params.add(new DecimalLiteral(new BigDecimal(new BigInteger("1845076"), 2)));
        params.add(new ArithmeticExpr(ArithmeticExpr.Operator.ADD, new IntLiteral(1), new IntLiteral(1)));
        FunctionCallExpr node = new FunctionCallExpr(FunctionSet.TRUNCATE, params);

        List<Type> paramTypes = Lists.newArrayList();
        paramTypes.add(TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL32, 7, 2));
        paramTypes.add(IntegerType.TINYINT);

        Function function = ExprUtils.getBuiltinFunction(FunctionSet.TRUNCATE, paramTypes.toArray(new Type[0]),
                Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF);
        Assertions.assertNotNull(function);
        Function newFn = DecimalV3FunctionAnalyzer.getFunctionOfRound(node, function, paramTypes);
        Type returnType = newFn.getReturnType();
        Assertions.assertTrue(returnType.isDouble());
    }

    /**
     * Required return type is double, but the function return type is decimal
     */
    @Test
    public void testDecimalStd() {
        List<Expr> params = Lists.newArrayList();
        params.add(new DecimalLiteral(new BigDecimal(new BigInteger("1845076"), 2)));

        List<Type> paramTypes = Lists.newArrayList();
        paramTypes.add(DecimalType.DECIMAL128);

        List<String> stdFunctions =
                Arrays.asList(FunctionSet.STD, FunctionSet.STDDEV, FunctionSet.VARIANCE, FunctionSet.VARIANCE_POP,
                        FunctionSet.VAR_POP, FunctionSet.VARIANCE_SAMP, FunctionSet.VAR_SAMP, FunctionSet.STDDEV_POP,
                        FunctionSet.STDDEV_SAMP);
        for (String funcName : stdFunctions) {
            AggregateFunction function =
                    (AggregateFunction) ExprUtils.getBuiltinFunction(funcName, paramTypes.toArray(new Type[0]),
                            Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF);
            Assertions.assertNotNull(function);
            Type argType = TypeFactory.createWildcardDecimalV3Type(PrimitiveType.DECIMAL128);
            Type retType = FloatType.DOUBLE;
            AggregateFunction aggFunc =
                    DecimalV3FunctionAnalyzer.rectifyAggregationFunction(function, argType, retType);
            Type returnType = aggFunc.getReturnType();
            Assertions.assertTrue(returnType.isDecimalV3());
        }
    }

    @Test
    public void testArrayContainsAndPositionWithUntypedNull() {
        // Expected behavior from issue 84420: an untyped NULL first argument with a DecimalV3
        // element must route through DecimalV3FunctionAnalyzer so the resolved builtin gets
        // concrete (precision, scale) argument types instead of wildcard DECIMAL types.
        Type decimal32 = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL32, 2, 1);
        Type decimal64 = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL64, 10, 2);
        Type decimal128 = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL128, 38, 0);
        Type decimal256 = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL256, 40, 2);

        for (String fnName : Arrays.asList(FunctionSet.ARRAY_CONTAINS, FunctionSet.ARRAY_POSITION)) {
            Assertions.assertTrue(DecimalV3FunctionAnalyzer.argumentTypeContainDecimalV3(
                    fnName, new Type[] {NullType.NULL, decimal32}));
            Assertions.assertTrue(DecimalV3FunctionAnalyzer.argumentTypeContainDecimalV3(
                    fnName, new Type[] {NullType.NULL, decimal64}));
            Assertions.assertTrue(DecimalV3FunctionAnalyzer.argumentTypeContainDecimalV3(
                    fnName, new Type[] {NullType.NULL, decimal128}));
            Assertions.assertTrue(DecimalV3FunctionAnalyzer.argumentTypeContainDecimalV3(
                    fnName, new Type[] {NullType.NULL, decimal256}));
            // Nested decimal array elements stay on the polymorphic generic path (PR 51835).
            Assertions.assertFalse(DecimalV3FunctionAnalyzer.argumentTypeContainDecimalV3(
                    fnName, new Type[] {NullType.NULL, new ArrayType(decimal32)}));
            Assertions.assertFalse(DecimalV3FunctionAnalyzer.argumentTypeContainDecimalV3(
                    fnName, new Type[] {new ArrayType(new ArrayType(decimal32)), new ArrayType(decimal32)}));
            Assertions.assertFalse(DecimalV3FunctionAnalyzer.argumentTypeContainDecimalV3(
                    fnName, new Type[] {NullType.NULL, IntegerType.INT}));
            Assertions.assertFalse(DecimalV3FunctionAnalyzer.argumentTypeContainDecimalV3(
                    fnName, new Type[] {NullType.NULL, NullType.NULL}));
            Assertions.assertFalse(DecimalV3FunctionAnalyzer.argumentTypeContainDecimalV3(
                    fnName, new Type[] {}));
            Assertions.assertFalse(DecimalV3FunctionAnalyzer.argumentTypeContainDecimalV3(
                    fnName, new Type[] {NullType.NULL}));
            Assertions.assertFalse(DecimalV3FunctionAnalyzer.argumentTypeContainDecimalV3(
                    fnName, new Type[] {NullType.NULL, decimal32, decimal32}));

            Type expectedRetType = FunctionSet.ARRAY_CONTAINS.equals(fnName) ? BooleanType.BOOLEAN : IntegerType.INT;
            for (Type decimalType : Arrays.asList(decimal32, decimal64, decimal128)) {
                Function fn = DecimalV3FunctionAnalyzer.getDecimalV3Function(
                        null, fnName, null, new Type[] {NullType.NULL, decimalType}, NodePosition.ZERO);
                Assertions.assertNotNull(fn);
                Assertions.assertEquals(expectedRetType, fn.getReturnType());
                Assertions.assertEquals(new ArrayType(decimalType), fn.getArgs()[0]);
                Assertions.assertEquals(decimalType, fn.getArgs()[1]);
                Assertions.assertFalse(fn.getArgs()[1].isWildcardDecimal());
                Assertions.assertFalse(((ArrayType) fn.getArgs()[0]).getItemType().isWildcardDecimal());
            }

            SemanticException ex = Assertions.assertThrows(SemanticException.class, () ->
                    DecimalV3FunctionAnalyzer.getDecimalV3Function(
                            null, fnName, null, new Type[] {NullType.NULL, decimal256}, NodePosition.ZERO));
            Assertions.assertTrue(ex.getMessage().contains("not supported for DECIMAL256 type"), ex.getMessage());
        }
    }
}
