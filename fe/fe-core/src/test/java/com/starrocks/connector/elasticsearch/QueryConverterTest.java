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


package com.starrocks.connector.elasticsearch;

import com.starrocks.catalog.Column;
import com.starrocks.common.ExceptionChecker;
import com.starrocks.common.IdGenerator;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.planner.SlotDescriptor;
import com.starrocks.planner.SlotId;
import com.starrocks.sql.ast.expression.BinaryPredicate;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.ast.expression.CastExpr;
import com.starrocks.sql.ast.expression.CompoundPredicate;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.InPredicate;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.IsNullPredicate;
import com.starrocks.sql.ast.expression.LikePredicate;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.type.BooleanType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.StringType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeFactory;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

public class QueryConverterTest {

    static IdGenerator<SlotId> idGenerator = SlotId.createGenerator();

    QueryConverter queryConverter = new QueryConverter();

    @Test
    public void testDecimalPrecisionCastStaysLocal() {
        // A cast to DECIMAL(3, 0) turns 9999 into NULL, which a pushed-down `k` IS NULL would miss
        SlotRef kSlotRef = mockSlotRef("k", IntegerType.BIGINT);
        CastExpr explicit = new CastExpr(TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL32, 3, 0), kSlotRef);
        explicit.setImplicit(false);
        QueryConverter converter = new QueryConverter();
        IsNullPredicate isNull = new IsNullPredicate(explicit, false);
        Assertions.assertEquals("{\"match_all\":{}}", converter.convert(List.of(isNull)).toString());
        Assertions.assertEquals(List.of(isNull), converter.localConjuncts());

        CastExpr implicit = new CastExpr(TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL32, 3, 0), kSlotRef);
        Assertions.assertEquals("{\"bool\":{\"must_not\":{\"exists\":{\"field\":\"k\"}}}}",
                queryConverter.convert(new IsNullPredicate(implicit, false)).toString());
    }

    @Test
    public void testTranslateIsNullPredicate() {
        SlotRef kSlotRef = mockSlotRef("k", BooleanType.BOOLEAN);
        IsNullPredicate isNullPredicate = new IsNullPredicate(kSlotRef, false);
        IsNullPredicate isNotNullPredicate = new IsNullPredicate(kSlotRef, true);
        Assertions.assertEquals("{\"bool\":{\"must_not\":{\"exists\":{\"field\":\"k\"}}}}",
                queryConverter.convert(isNullPredicate).toString());
        Assertions.assertEquals("{\"exists\":{\"field\":\"k\"}}",
                queryConverter.convert(isNotNullPredicate).toString());
    }

    @Test
    public void testTranslateInPredicate() {
        SlotRef codeSlotRef = mockSlotRef("code", IntegerType.INT);
        List<Expr> codeLiterals = new ArrayList<>();
        IntLiteral codeLiteral1 = new IntLiteral(1);
        IntLiteral codeLiteral2 = new IntLiteral(2);
        IntLiteral codeLiteral3 = new IntLiteral(3);
        codeLiterals.add(codeLiteral1);
        codeLiterals.add(codeLiteral2);
        codeLiterals.add(codeLiteral3);
        InPredicate inPredicate = new InPredicate(codeSlotRef, codeLiterals, false);
        InPredicate notInPredicate = new InPredicate(codeSlotRef, codeLiterals, true);
        Assertions.assertEquals("{\"terms\":{\"code\":[1,2,3]}}", queryConverter.convert(inPredicate).toString());
        Assertions.assertEquals("{\"bool\":{\"must_not\":{\"terms\":{\"code\":[1,2,3]}}}}",
                queryConverter.convert(notInPredicate).toString());
    }

    @Test
    public void testTranslateRawQuery() {
        SlotRef serviceSlotRef = mockSlotRef("service", StringType.STRING);
        // normal test
        String normalValue = "{\"term\":{\"service\":{\"value\":\"starrocks\"}}}";
        StringLiteral normalValueLiteral = new StringLiteral(normalValue);
        List<Expr> params = new ArrayList<>();
        params.add(serviceSlotRef);
        params.add(normalValueLiteral);
        FunctionCallExpr normalESQueryExpr = new FunctionCallExpr("esquery", params);
        Assertions.assertEquals(normalValue, queryConverter.convert(normalESQueryExpr).toString());
        // illegal test
        String illegalValue = "{\"term\":{\"service\":{\"value\":\"starrocks\"}},\"k\":3}";
        StringLiteral illegalValueLiteral = new StringLiteral(illegalValue);
        List<Expr> illegalParams = new ArrayList<>();
        illegalParams.add(serviceSlotRef);
        illegalParams.add(illegalValueLiteral);
        FunctionCallExpr illegalESQueryExpr = new FunctionCallExpr("esquery", illegalParams);
        ExceptionChecker.expectThrows(StarRocksConnectorException.class, () -> queryConverter.convert(illegalESQueryExpr));
    }

    @Test
    public void testTranslateLikePredicate() {
        SlotRef name = mockSlotRef("name", StringType.STRING);
        StringLiteral nameLiteral1 = new StringLiteral("%1%");
        StringLiteral nameLiteral2 = new StringLiteral("*1*");
        StringLiteral nameLiteral3 = new StringLiteral("1_2");
        LikePredicate likePredicate1 = new LikePredicate(LikePredicate.Operator.LIKE, name, nameLiteral1);
        LikePredicate regexPredicate = new LikePredicate(LikePredicate.Operator.REGEXP, name, nameLiteral2);
        LikePredicate likePredicate2 = new LikePredicate(LikePredicate.Operator.LIKE, name, nameLiteral3);

        Assertions.assertEquals("{\"wildcard\":{\"name\":\"*1*\"}}", queryConverter.convert(likePredicate1).toString());
        Assertions.assertEquals("{\"wildcard\":{\"name\":\"*1*\"}}", queryConverter.convert(regexPredicate).toString());
        Assertions.assertEquals("{\"wildcard\":{\"name\":\"1?2\"}}", queryConverter.convert(likePredicate2).toString());
    }

    @Test
    public void testTranslateLikePredicateWithEscape() {
        SlotRef name = mockSlotRef("name", StringType.STRING);

        // `a\%b` matches the literal `a%b`, so `%` must be emitted as itself and the escape stripped.
        LikePredicate escapedPercent = new LikePredicate(
                LikePredicate.Operator.LIKE, name, new StringLiteral("a\\%b"));
        Assertions.assertEquals("{\"wildcard\":{\"name\":\"a%b\"}}",
                queryConverter.convert(escapedPercent).toString());

        // `a\_b` matches the literal `a_b`.
        LikePredicate escapedUnderscore = new LikePredicate(
                LikePredicate.Operator.LIKE, name, new StringLiteral("a\\_b"));
        Assertions.assertEquals("{\"wildcard\":{\"name\":\"a_b\"}}",
                queryConverter.convert(escapedUnderscore).toString());

        // `\\%` is a literal backslash followed by a wildcard `%` -> `\*`.
        LikePredicate literalBackslashThenWildcard = new LikePredicate(
                LikePredicate.Operator.LIKE, name, new StringLiteral("\\\\%"));
        Assertions.assertEquals("{\"wildcard\":{\"name\":\"\\\\*\"}}",
                queryConverter.convert(literalBackslashThenWildcard).toString());

        // `\\\%` is a literal backslash followed by an escaped literal `%` -> `\%`.
        LikePredicate literalBackslashThenLiteralPercent = new LikePredicate(
                LikePredicate.Operator.LIKE, name, new StringLiteral("\\\\\\%"));
        Assertions.assertEquals("{\"wildcard\":{\"name\":\"\\\\%\"}}",
                queryConverter.convert(literalBackslashThenLiteralPercent).toString());

        // Unescaped wildcards still translate normally.
        LikePredicate plainWildcards = new LikePredicate(
                LikePredicate.Operator.LIKE, name, new StringLiteral("a%b_c"));
        Assertions.assertEquals("{\"wildcard\":{\"name\":\"a*b?c\"}}",
                queryConverter.convert(plainWildcards).toString());
    }

    @Test
    public void testTranslateRangePredicate() {
        SlotRef valueSlotRef = mockSlotRef("value", IntegerType.INT);
        IntLiteral intLiteral = new IntLiteral(1000);
        Expr leExpr = new BinaryPredicate(BinaryType.LE, valueSlotRef, intLiteral);
        Expr ltExpr = new BinaryPredicate(BinaryType.LT, valueSlotRef, intLiteral);
        Expr geExpr = new BinaryPredicate(BinaryType.GE, valueSlotRef, intLiteral);
        Expr gtExpr = new BinaryPredicate(BinaryType.GT, valueSlotRef, intLiteral);

        Expr eqExpr = new BinaryPredicate(BinaryType.EQ, valueSlotRef, intLiteral);
        Expr neExpr = new BinaryPredicate(BinaryType.NE, valueSlotRef, intLiteral);
        Assertions.assertEquals("{\"range\":{\"value\":{\"lt\":1000}}}",
                queryConverter.convert(ltExpr).toString());
        Assertions.assertEquals("{\"range\":{\"value\":{\"lte\":1000}}}",
                queryConverter.convert(leExpr).toString());
        Assertions.assertEquals("{\"range\":{\"value\":{\"gt\":1000}}}",
                queryConverter.convert(gtExpr).toString());
        Assertions.assertEquals("{\"range\":{\"value\":{\"gte\":1000}}}",
                queryConverter.convert(geExpr).toString());
        Assertions.assertEquals("{\"term\":{\"value\":1000}}", queryConverter.convert(eqExpr).toString());
        Assertions.assertEquals("{\"bool\":{\"must_not\":{\"term\":{\"value\":1000}}}}",
                queryConverter.convert(neExpr).toString());
    }

    @Test
    public void testTranslateCompoundPredicate() {
        SlotRef col1SlotRef = mockSlotRef("col1", IntegerType.INT);
        IntLiteral intLiteral1 = new IntLiteral(100);
        SlotRef col2SlotRef = mockSlotRef("col2", IntegerType.INT);

        IntLiteral intLiteral2 = new IntLiteral(200);
        BinaryPredicate bp1 = new BinaryPredicate(BinaryType.EQ, col1SlotRef, intLiteral1);
        BinaryPredicate bp2 = new BinaryPredicate(BinaryType.GT, col2SlotRef, intLiteral2);
        CompoundPredicate andPredicate =
                new CompoundPredicate(CompoundPredicate.Operator.AND, bp1, bp2);
        Assertions.assertEquals("{\"bool\":{\"must\":[{\"term\":{\"col1\":100}},{\"range\":{\"col2\":{\"gt\":200}}}]}}",
                queryConverter.convert(andPredicate).toString());

        CompoundPredicate orPredicate =
                new CompoundPredicate(CompoundPredicate.Operator.OR, bp1, bp2);
        Assertions.assertEquals("{\"bool\":{\"should\":[{\"term\":{\"col1\":100}},{\"range\":{\"col2\":{\"gt\":200}}}]}}",
                queryConverter.convert(orPredicate).toString());

        CompoundPredicate notPredicate = new CompoundPredicate(CompoundPredicate.Operator.NOT, bp2, null);
        Assertions.assertEquals("{\"bool\":{\"must_not\":{\"range\":{\"col2\":{\"gt\":200}}}}}",
                queryConverter.convert(notPredicate).toString());
    }

    SlotRef mockSlotRef(String colName, Type type) {
        SlotDescriptor slotDesc = new SlotDescriptor(idGenerator.getNextId(), "", type, true);
        slotDesc.setColumn(new Column(colName, type));
        SlotRef slotRef = new SlotRef(randomLabel(), slotDesc);
        return slotRef;
    }

    String randomLabel() {
        String str = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
        Random random = new Random();
        StringBuffer stringBuffer = new StringBuffer();
        for (int i = 0; i < 10; i++) {
            int number = random.nextInt(str.length());
            stringBuffer.append(str.charAt(number));
        }
        return stringBuffer.toString();

    }
}
