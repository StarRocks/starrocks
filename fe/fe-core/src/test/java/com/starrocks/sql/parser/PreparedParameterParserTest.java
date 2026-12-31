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

package com.starrocks.sql.parser;

import com.starrocks.qe.GlobalVariable;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.sql.ast.PrepareStmt;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.expression.AnalyticExpr;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.Parameter;
import com.starrocks.sql.ast.expression.StringLiteral;
import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.CommonTokenStream;
import org.antlr.v4.runtime.ParserRuleContext;
import org.junit.jupiter.api.Test;

import java.util.IdentityHashMap;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

class PreparedParameterParserTest {
    @Test
    void testRegisteredParameterSkipsParentTraversal() {
        ParserRuleContext root = new ParserRuleContext();
        StarRocksParser.LiteralExpressionContext literal = new StarRocksParser.LiteralExpressionContext(root, -1);
        StarRocksParser.ParameterContext first = new StarRocksParser.ParameterContext(literal);
        StarRocksParser.ParameterContext second = new StarRocksParser.ParameterContext(literal) {
            @Override
            public ParserRuleContext getParent() {
                throw new AssertionError("A registered parameter should not walk back to the root");
            }
        };
        root.addChild(first);
        root.addChild(second);
        AstBuilder builder = new AstBuilder(SqlModeHelper.MODE_DEFAULT, GlobalVariable.enableTableNameCaseInsensitive,
                new IdentityHashMap<>());

        builder.visitParameter(first);
        assertSame(builder.getParameters().get(1), builder.visitParameter(second));
    }

    @Test
    void testParameterSlotsResetBetweenStatementsAndPreservePositions() {
        String sql = "select ?\nfrom t where c0 = ?\norder by concat(c0, ?); select 1; select ?";
        StarRocksLexer lexer = new StarRocksLexer(new CaseInsensitiveStream(CharStreams.fromString(sql)));
        lexer.setSqlMode(SqlModeHelper.MODE_DEFAULT);
        StarRocksParser parser = new StarRocksParser(new CommonTokenStream(lexer));
        List<StarRocksParser.SingleStatementContext> statements = parser.sqlStatements().singleStatement();
        AstBuilder builder = new AstBuilder(SqlModeHelper.MODE_DEFAULT, GlobalVariable.enableTableNameCaseInsensitive,
                new IdentityHashMap<>());

        QueryStatement first = (QueryStatement) builder.visitSingleStatement(statements.get(0));
        List<Parameter> firstParameters = builder.getParameters();
        SelectRelation select = (SelectRelation) first.getQueryRelation();
        assertEquals(List.of(0, 1, 2), firstParameters.stream().map(Parameter::getSlotId).toList());
        assertSame(firstParameters.get(0), select.getSelectList().getItems().get(0).getExpr());
        assertSame(firstParameters.get(1), select.getPredicate().getChild(1));
        assertSame(firstParameters.get(2), select.getOrderBy().get(0).getExpr().getChild(1));
        assertEquals(List.of(1, 2, 3), firstParameters.stream().map(p -> p.getPos().getLine()).toList());
        assertEquals(List.of(7, 18, 20), firstParameters.stream().map(p -> p.getPos().getCol()).toList());
        builder.visitSingleStatement(statements.get(1));
        assertNull(builder.getParameters());
        builder.visitSingleStatement(statements.get(2));
        assertEquals(List.of(0), builder.getParameters().stream().map(Parameter::getSlotId).toList());
        assertEquals(List.of(0, 1, 2), firstParameters.stream().map(Parameter::getSlotId).toList());
    }

    @Test
    void testParameterClonePreservesBindingAndSourcePosition() {
        Parameter parameter = new Parameter(3, new StringLiteral("bound value"), new NodePosition(2, 7, 2, 8));
        Parameter clone = (Parameter) parameter.clone();
        assertNotSame(parameter, clone);
        assertEquals(3, clone.getSlotId());
        assertEquals("bound value", ((StringLiteral) clone.getExpr()).getStringValue());
        assertEquals(parameter.getType(), clone.getType());
        assertEquals(2, clone.getPos().getLine());
        assertEquals(7, clone.getPos().getCol());
        assertEquals(2, clone.getPos().getEndLine());
        assertEquals(8, clone.getPos().getEndCol());
    }

    @Test
    void testQuotedQuestionMarksAreNotParameters() {
        PrepareStmt stmt = (PrepareStmt) SqlParser.parseSingleStatement(
                "select '?' as marker, ? as bound_value /* ? */ from t where c0 = ? order by concat(c0, ?)",
                SqlModeHelper.MODE_DEFAULT);
        SelectRelation select = (SelectRelation) ((QueryStatement) stmt.getInnerStmt()).getQueryRelation();
        assertEquals(List.of("$0", "$1", "$2"), stmt.getParameterLabels());
        assertSame(stmt.getParameters().get(0), select.getSelectList().getItems().get(1).getExpr());
        assertSame(stmt.getParameters().get(1), select.getPredicate().getChild(1));
        assertSame(stmt.getParameters().get(2), select.getOrderBy().get(0).getExpr().getChild(1));
    }

    @Test
    void testQuotedPreparedStatementParameterOrder() {
        PrepareStmt stmt = (PrepareStmt) SqlParser.parseSingleStatement(
                "PREPARE stmt FROM 'select c0 from t where c0 = ? order by concat(c0, ?)'",
                SqlModeHelper.MODE_DEFAULT);
        SelectRelation select = (SelectRelation) ((QueryStatement) stmt.getInnerStmt()).getQueryRelation();
        assertEquals(List.of("$0", "$1"), stmt.getParameterLabels());
        assertSame(stmt.getParameters().get(0), select.getPredicate().getChild(1));
        assertSame(stmt.getParameters().get(1), select.getOrderBy().get(0).getExpr().getChild(1));
    }

    @Test
    void testStandaloneExpressionParameterOrder() {
        String expression = "row_number() over (partition by ? order by ?)";
        for (Expr parsed : List.of(SqlParser.parseExpression(expression, new SessionVariable()),
                SqlParser.parseSqlToExpr(expression, SqlModeHelper.MODE_DEFAULT))) {
            AnalyticExpr analytic = (AnalyticExpr) parsed;
            assertEquals(0, ((Parameter) analytic.getPartitionExprs().get(0)).getSlotId());
            assertEquals(1, ((Parameter) analytic.getOrderByElements().get(0).getExpr()).getSlotId());
        }

        List<Expr> expressions = SqlParser.parseSqlToExprs("?, " + expression, new SessionVariable());
        assertEquals(0, ((Parameter) expressions.get(0)).getSlotId());
        AnalyticExpr analytic = (AnalyticExpr) expressions.get(1);
        assertEquals(1, ((Parameter) analytic.getPartitionExprs().get(0)).getSlotId());
        assertEquals(2, ((Parameter) analytic.getOrderByElements().get(0).getExpr()).getSlotId());
    }
}
