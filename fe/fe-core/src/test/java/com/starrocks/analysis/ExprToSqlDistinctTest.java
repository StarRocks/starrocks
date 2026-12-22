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

package com.starrocks.analysis;

import com.starrocks.catalog.AggregateFunction;
import com.starrocks.catalog.ArrayType;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.Type;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.sql.analyzer.AstToSQLBuilder;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.parser.SqlParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ExprToSqlDistinctTest {
    private static Stream<Arguments> distinctFlags() {
        return Stream.of(FunctionSet.ARRAY_AGG, FunctionSet.GROUP_CONCAT).flatMap(name -> Stream.of(
                Arguments.of(name, false, false), Arguments.of(name, true, false),
                Arguments.of(name, false, true), Arguments.of(name, true, true)));
    }

    private static FunctionCallExpr call(String name, boolean logicalDistinct, boolean nativeDistinct) {
        boolean groupConcat = FunctionSet.GROUP_CONCAT.equals(name);
        List<Expr> arguments = groupConcat ? List.of(new StringLiteral("x"), new StringLiteral(",")) :
                List.of(new StringLiteral("x"));
        List<Type> argumentTypes = groupConcat ? List.of(Type.VARCHAR, Type.VARCHAR) :
                List.of(Type.VARCHAR);
        Type result = groupConcat ? Type.VARCHAR : new ArrayType(Type.VARCHAR);
        AggregateFunction function = AggregateFunction.createBuiltin(name, argumentTypes, result, result,
                false, true, false);
        function.setIsDistinct(nativeDistinct);
        FunctionCallExpr call = new FunctionCallExpr(name, new FunctionParams(logicalDistinct, arguments));
        call.setFn(function);
        call.setType(result);
        return call;
    }

    private static FunctionCallExpr reparse(String expression) {
        QueryStatement statement = (QueryStatement) SqlParser.parseSingleStatement("select " + expression,
                SqlModeHelper.MODE_DEFAULT);
        SelectRelation select = (SelectRelation) statement.getQueryRelation();
        return (FunctionCallExpr) select.getSelectList().getItems().get(0).getExpr();
    }

    @ParameterizedTest
    @MethodSource("distinctFlags")
    void retainDistinctInSqlAndExplain(String name, boolean logicalDistinct, boolean nativeDistinct) {
        FunctionCallExpr call = call(name, logicalDistinct, nativeDistinct);
        String distinct = logicalDistinct || nativeDistinct ? "DISTINCT " : "";
        String explainDistinct = logicalDistinct || nativeDistinct ? "distinct " : "";
        String arguments = FunctionSet.GROUP_CONCAT.equals(name) ? "'x', ','" : "'x'";
        assertEquals(name + "(" + distinct + arguments + ")", call.toSql());
        assertTrue(call.explain().startsWith(name + "[(" + explainDistinct + arguments));

        for (String sql : List.of(call.toSql(), AstToSQLBuilder.toSQL(call))) {
            FunctionCallExpr reparsed = reparse(sql);
            assertEquals(logicalDistinct || nativeDistinct, reparsed.isDistinct(), sql);
            assertEquals(name, reparsed.getFnName().getFunction());
        }
        // Rendering must not restore optimizer requirements or mutate the backend function.
        assertEquals(logicalDistinct, call.isDistinct());
        assertEquals(nativeDistinct, ((AggregateFunction) call.getFn()).isDistinct());
    }

    @Test
    void dedicatedFunctionKeepsItsNameWithoutDistinctAnnotation() {
        FunctionCallExpr call = call(FunctionSet.ARRAY_AGG_DISTINCT, false, false);
        assertEquals("array_agg_distinct('x')", call.toSql());
        assertEquals("array_agg_distinct('x')", AstToSQLBuilder.toSQL(call));
        assertFalse(call.explain().contains("DISTINCT "));
    }

    @Test
    void unresolvedFunctionRetainsLogicalDistinct() {
        FunctionCallExpr call = reparse("count(DISTINCT 'x')");
        assertEquals("count(DISTINCT 'x')", call.toSql());
        assertEquals("count(DISTINCT 'x')", AstToSQLBuilder.toSQL(call));
    }
}
