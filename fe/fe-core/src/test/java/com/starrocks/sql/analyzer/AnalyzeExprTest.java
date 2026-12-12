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

import com.starrocks.sql.ast.QueryRelation;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.expression.ArrowExpr;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.LambdaFunctionExpr;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.transformer.ExpressionMapping;
import com.starrocks.sql.optimizer.transformer.SqlToScalarOperatorTranslator;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.type.ArrayType;
import com.starrocks.type.BooleanType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.MapType;
import com.starrocks.type.NullType;
import com.starrocks.type.Type;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;

import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeFail;
import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeSuccess;

public class AnalyzeExprTest {
    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        AnalyzeTestUtil.init();
    }

    /**
     * col->'key' should be translated to function call json_query(col, 'key')
     */
    @Test
    public void testArrowExpr() {
        analyzeSuccess("select v_json->'k1' from tjson");
        // Test for qualified name.
        analyzeSuccess("select tjson.v_json->'k1' from tjson");
        analyzeSuccess("select test.tjson.v_json->'k1' from tjson");

        analyzeSuccess("select v_json->'k1'->'k2' from tjson");
        analyzeSuccess("select parse_json('{\"a\": 1}')->'k1'");

        analyzeFail("select v_int -> 'k1' from tjson");
        analyzeFail("select v_json -> 1 from tjson");
        analyzeFail("select v_json -> k1 from tjson");
    }

    @Test
    public void testTranslateArrowExprForValue() {
        // NOTE quotes will be removed in toString
        testTranslateArrowExprForValue("select parse_json('{\"a\": 1}')->'k1'",
                "json_query(parse_json({\"a\": 1}), k1)");
    }

    private void testTranslateArrowExprForValue(String sql, String expected) {
        QueryRelation query = ((QueryStatement) analyzeSuccess(sql)).getQueryRelation();
        List<Expr> row = ((SelectRelation) query).getOutputExpression();
        ArrowExpr arrow = (ArrowExpr) row.get(0);

        // translate arrow expression
        ScalarOperator so =
                SqlToScalarOperatorTranslator.translate(arrow, new ExpressionMapping(null, Collections.emptyList()),
                        new ColumnRefFactory());
        Assertions.assertEquals(OperatorType.CALL, so.getOpType());
        CallOperator callOperator = (CallOperator) so;
        Assertions.assertEquals(expected, callOperator.toString());
    }

    @Test
    public void testQuotedToString() {
        QueryRelation query = ((QueryStatement) analyzeSuccess(
                " select (select 1 as v),v1 from t0")).getQueryRelation();
        Assertions.assertEquals("(SELECT 1 AS v),v1", String.join(",", query.getColumnOutputNames()));
    }

    @Test
    public void testExpressionPreceding() {
        String sql = "select v2&~v1|v3^1 from t0";
        StatementBase statementBase = analyzeSuccess(sql);
        Assertions.assertTrue(AstToStringBuilder.toString(statementBase)
                .contains("(test.t0.v2 & (~test.t0.v1)) | (test.t0.v3 ^ 1)"));

        sql = "select v1 * v1 / v1 % v1 + v1 - v1 DIV v1 from t0";
        statementBase = analyzeSuccess(sql);
        Assertions.assertTrue(AstToStringBuilder.toString(statementBase)
                .contains("((((test.t0.v1 * test.t0.v1) / test.t0.v1) % test.t0.v1) + test.t0.v1) " +
                        "- (test.t0.v1 DIV test.t0.v1)"));
    }

    @Test
    public void testLambdaFunction() {
        analyzeSuccess("select array_map(x -> x,[])");
        analyzeSuccess("select array_map(x -> x,[null])");
        analyzeSuccess("select array_map(x -> x,[1])");
        analyzeSuccess("select array_map(x -> x is null,null)");
        analyzeSuccess("select array_map(x -> array_map(y-> array_map(z -> z + array_length(x),y),x), [[[1,23],[4,3,2]],[[3]]])");
        analyzeSuccess("select array_map(x -> x is null,[null]),array_map(x -> x is null,null)");
        analyzeSuccess("select array_map((x,y) -> x + y, [], [])");
        analyzeSuccess("select array_map((x,y) -> x, [], [])");
        analyzeSuccess("select array_map((x,y)->((x is null) and (y is null)), [1232], [[['abc']]])");
        analyzeSuccess("select array_map([1], x -> x)");
        analyzeSuccess("select array_map([1], x -> x + v1) from t0");
        analyzeSuccess("select transform([1], x -> x)");
        analyzeSuccess("select arr,array_length(arr) from (select array_map(x->x+1, [1,2]) as arr)T");
        analyzeSuccess("select array_agg(array_length(array_map(x->x*2, v3))) from tarray");
        analyzeSuccess("select array_map(x->x+ array_length(array_agg(v1)),[2,6]) from tarray");
        analyzeSuccess("select array_agg(v1), array_map(x->(array_map((y,z)->y+z, x, array_agg(v1))), [[2,4]]) from tarray");
        analyzeSuccess("select array_map(x->x+12, array_agg(v1)) from tarray");
        analyzeSuccess("select array_map(x->x >  count(v1), v3) from tarray group by v3");
        analyzeSuccess("select array_map(x-> x +  count(v1) over (partition by v1 order by v2),[111]) from tarray");
        analyzeSuccess("select v1, v2, count(v1) over (partition by v1 order by v2) from tarray");
        analyzeSuccess("select v1, v2, count(v1) over (partition by array_sum(array_map(x->x+1, [1])) order by v2) from tarray");
        analyzeSuccess("with x2 as (select array_map((ss) -> ss * v1, v3) from tarray) select * from x2;");
        analyzeSuccess("select array_map(array_map(x2->x2+1,[1,2,3]),array_map(x1->x1+2,[1,2,3]),(x,y)->(x+y))");
        analyzeSuccess("select array_map((x,y,z) -> x is null and y is not null or z is not null, [[1]], [null],['abc'])");
        // a string literal body also reads as the JSON arrow `x -> 'path'`
        analyzeSuccess("select array_map(x -> 'a', [1])");
        analyzeSuccess("select array_map((x) -> 'mr', ['a', 'b'])");
        analyzeSuccess("select array_map([1], x -> 'a')");
        analyzeSuccess("select transform([1], x -> 'a')");
        analyzeSuccess("select array_sortby(x -> 'k', ['b', 'a'])");
        analyzeSuccess("select array_map(x -> 'a', v3) from tarray");
        // a JSON arrow over a column stays one outside the lambda position of a high-order function
        analyzeSuccess("select json_length(v_json -> '$.a') from tjson");
        analyzeSuccess("select ifnull(v_json -> '$.a', parse_json('1')) from tjson");
        analyzeSuccess("select array_map(x -> x, [v_json -> '$.a']) from tjson");


        analyzeFail("select array_map(x,y -> x + y, [], [])"); // should be (x,y)
        analyzeFail("select array_map((x,y,z) -> x + y, [], [])");
        analyzeFail("select array_map(x -> z,[1])");
        analyzeFail("select array_map(x -> x,[1],null)");
        analyzeFail("select arrayMap(x -> x,[1])");
        analyzeFail("select array_map(x -> x+1, 1)");
        analyzeFail("select array_map((x,x) -> x+1, [1],[1])");
        analyzeFail("select array_map((x,y) -> x+1)");
        analyzeFail("select array_map((x,x) -> x+1, [1], x ->x+1)");
        analyzeFail("select array_map()");
        analyzeFail("select array_map(null)");
        analyzeFail("select array_map(null, [1])");
        analyzeFail("select array_map(null, null)");
        analyzeFail("select array_map([1],null);");
        analyzeFail("select array_map(1)");
        analyzeFail("select transform()");
        analyzeFail("select transform(null)");
        analyzeFail("select transform(null, [1])");
        analyzeFail("select transform(null, null)");
        analyzeFail("select transform([1],null);");
        analyzeFail("select transform(1)");
        analyzeFail("select array_map(x->x+ array_length(array_agg(x)),[2,6]) from tarray");
        analyzeFail("select array_map(x->x >  count(v1), v3) from tarray");
        analyzeFail("select array_map(array_map(x2->x2+1,[1,2,3]),array_map(x1->x1+x2,[1,2,3]),(x,y)->(x+y))");
    }

    @Test
    public void testLambdaWithStringBodyIsParsedAsLambda() {
        // x -> 'a' also matches the JSON arrow; in the lambda position of a built-in high-order function the parser
        // builds the lambda, so the arguments and the params of the call are the same lambda
        for (String sql : List.of("array_map(x -> 'a', [1])", "array_map((x) -> 'a', [1])", "array_map([1], x -> 'a')",
                "transform([1], x -> 'a')", "array_sortby(x -> 'k', ['a'])", "``.array_map(x -> 'a', [1])")) {
            FunctionCallExpr call = (FunctionCallExpr) SqlParser.parseSqlToExpr(sql, 0);
            int last = call.getChildren().size() - 1;
            int position = call.getChild(0) instanceof LambdaFunctionExpr ? 0 : last;
            Assertions.assertInstanceOf(LambdaFunctionExpr.class, call.getChild(position), sql);
            Assertions.assertSame(call.getChild(position), call.getParams().exprs().get(position), sql);
        }
        // a JSON arrow outside a high-order function, and in a database-qualified call (a UDF), stays one
        for (String sql : List.of("ifnull(j -> '$.a', 1)", "db1.transform_values(j -> '$.a', 1)",
                "array_map(x -> x, [j -> '$.a'])")) {
            FunctionCallExpr call = (FunctionCallExpr) SqlParser.parseSqlToExpr(sql, 0);
            Assertions.assertFalse(call.getChildren().stream().anyMatch(c -> c instanceof LambdaFunctionExpr
                    && c.getChild(0).toString().contains("$.a")), sql);
            Assertions.assertTrue(call.getChildren().stream().anyMatch(c -> c instanceof ArrowExpr
                    || c.getChildren().stream().anyMatch(g -> g instanceof ArrowExpr)), sql);
        }
    }

    @Test
    public void testLambdaFunctionArrayFilter() {
        analyzeSuccess("select array_filter(x -> x,[])");
        analyzeSuccess("select array_filter(x -> x,[null])");
        analyzeSuccess("select array_filter(x -> x,[1])");
        analyzeSuccess("select array_filter(x -> x is null,null)");
        analyzeSuccess("select array_filter(x -> x is null,[null]),array_map(x -> x is null,null)");
        analyzeSuccess("select array_filter((x,y) -> x + y, [], [])");
        analyzeSuccess("select array_filter((x,y) -> x, [], [])");
        analyzeSuccess("select array_filter((x,y)->((x is null) and (y is null)), [1232], [[['abc']]])");
        analyzeSuccess("select array_filter((x,y,z) -> x is null and y is not null or z is not null, [[1]], [null],['abc'])");

        analyzeFail("select array_filter(x,y -> x + y, [], [])"); // should be (x,y)
        analyzeFail("select array_filter((x,y,z) -> x + y, [], [])");
        analyzeFail("select arrayFilter([1], x -> x)");
        analyzeFail("select array_filter(x -> z,[1])");
        analyzeFail("select array_filter(x -> x,[1],null)");
        analyzeFail("select array_filter(1,[2])");
        analyzeFail("select array_filter([],[],[])");
        analyzeFail("select array_filter([2],1)");
    }

    @Test
    public void testLambdaFunctionArrayMatch() {
        analyzeSuccess("select all_match((x,y) -> x < y, null, [4,5,6])");
        analyzeSuccess("select all_match((x,y) -> x < y, [], [])");
        analyzeSuccess("select all_match((x,y) -> x < y, null, [])");
        analyzeSuccess("select all_match((x,y) -> x < y, null, null)");
        analyzeSuccess("select any_match((x,y) -> x < y, null, [4,5,6])");
        analyzeSuccess("select any_match((x,y) -> x < y, [], [])");
        analyzeSuccess("select any_match((x,y) -> x < y, null, [])");
        analyzeSuccess("select any_match((x,y) -> x < y, null, null)");
        analyzeSuccess("select all_match([0],x->1)");
        analyzeSuccess("select any_match([0],x->1)");
        analyzeSuccess("select any_match([],x->1)");
        analyzeSuccess("select any_match(null)");
        analyzeSuccess("select any_match([])");
        analyzeSuccess("select all_match([])");
        // none_match shares the lambda handling of its siblings; these cover the two entry points it
        // adds: the high-order whitelist (lambda form) and the registered signature (no-lambda form).
        analyzeSuccess("select none_match([0],x->1)");
        analyzeSuccess("select none_match([])");

        analyzeFail("select all_match((x,y) -> x < y, []);");
        analyzeFail("select all_match((x,y) -> x < y, [],{});");
        analyzeFail("select all_match([],null)");
        analyzeFail("select all_match({})");
        analyzeFail("select all_match()");
        analyzeFail("select all_match(null,[])");
        analyzeFail("select all_match(null,null)");
        analyzeFail("select any_match((x,y) -> x < y, []);");
        analyzeFail("select any_match((x,y) -> x < y, [],{});");
        analyzeFail("select any_match([],null)");
        analyzeFail("select any_match({})");
        analyzeFail("select any_match()");
        analyzeFail("select any_match(null,[])");
        analyzeFail("select any_match(null,null)");
        analyzeFail("select all_match([[]])");
    }
    @Test
    public void testLambdaFunctionMapApply() {
        analyzeSuccess("select map_apply((k,v)->(k+1,length(v)), col_map) from " +
                "(select map_from_arrays([1,3,null,2,null],['ab','cdd',null,null,'']) as col_map " +
                "union all select map_from_arrays(null,null) " +
                "union all select map_from_arrays([],[]) union all select map_from_arrays([null],[null]))A;");
        analyzeSuccess("select map_apply((k,v)->(null,null), col_map) from " +
                "(select map_from_arrays([1,3,null,2,null],['ab','cdd',null,null,'']) as col_map union all select\n" +
                "map_from_arrays(null,null) union all select map_from_arrays([],[]) " +
                "union all select map_from_arrays([null],[null]))A");
        analyzeSuccess("select map_apply((k,v)->(k,null), col_map) from " +
                "(select map_from_arrays([1,3,null,2,null],['ab','cdd',null,null,'']) as col_map " +
                "union all select map_from_arrays(null,null) union all select map_from_arrays([],[]) " +
                "union all select map_from_arrays([null],[null]))A;");
        analyzeSuccess("select transform_keys((k,v)->(k+1>length(v)), col_map) from " +
                "(select map_from_arrays([1,3,null,2,null],['ab','cdd',null,null,'abc']) as col_map)A");
        analyzeSuccess("select transform_values((k,v)->(k+1>length(v)), col_map) from " +
                "(select map_from_arrays([1,3,null,2,null],['ab','cdd',null,null,'abc']) as col_map)A;");
        analyzeSuccess("select transform_values((k,v)->(k is null), col_map) from " +
                "(select map_from_arrays([1,3,null,2,null],['ab','cdd',null,null,'abc']) as col_map)A;");
        analyzeSuccess("select transform_values((k,v)->null, col_map) from " +
                "(select map_from_arrays([1,3,null,2,null],['ab','cdd',null,null,'abc']) as col_map)A;");

        analyzeFail("select map_apply((k,v)->(k+1,length(v)), col_map) from (select null as col_map)A;");
        analyzeFail(" select map_apply((k)->(k,k), col_map) from (select map_from_arrays([1,3,null,2,null]," +
                "['ab','cdd',null,null,'']) as col_map)A;");
        analyzeFail("select map_apply((k,k,k)->(k,k), col_map) from (select map_from_arrays([1,3,null,2," +
                "null],['ab','cdd',null,null,'']) as col_map)A;");
        analyzeFail("select map_apply((k,k)->(k,k), col_map) from (select map_from_arrays([1,3,null,2," +
                "null],['ab','cdd',null,null,'']) as col_map)A;");
        analyzeFail("select map_apply((k,v)->(k,v1), col_map) from (select map_from_arrays([1,3,null,2," +
                "null],['ab','cdd',null,null,'']) as col_map)A;");
        analyzeFail("select map_apply(()->(k,k), col_map) from (select map_from_arrays([1,3,null,2," +
                "null],['ab','cdd',null,null,'']) as col_map)A;");
        analyzeFail("select map_apply((k,v)->, col_map) from (select map_from_arrays([1,3,null,2," +
                "null],['ab','cdd',null,null,'']) as col_map)A;");
        analyzeFail("select map_apply((k,v), col_map) from (select map_from_arrays([1,3,null,2," +
                "null],['ab','cdd',null,null,'']) as col_map)A;");
        analyzeFail("select map_apply(null, col_map) from (select map_from_arrays([1,3,null,2," +
                "null],['ab','cdd',null,null,'']) as col_map)A;");
        analyzeFail("select map_apply((k,v)->(v,k), null) from (select map_from_arrays([1,3,null,2," +
                "null],['ab','cdd',null,null,'']) as col_map)A;");
        analyzeFail("select map_apply((k,v)->(v,k), col_map,col_map) from (select map_from_arrays" +
                "([1,3,null,2,null],['ab','cdd',null,null,'']) as col_map)A;");
        analyzeFail("select transform_keys((k,v)->(k,v), col_map) from " +
                "(select map_from_arrays([1,3,null,2,null],['ab','cdd',null,null,'abc']) as col_map)A;");
        analyzeFail(" select transform_values((k)->null, col_map) from " +
                "(select map_from_arrays([1,3,null,2,null],['ab','cdd',null,null,'abc']) as col_map)A;");
        analyzeFail("select transform_values((k,null)->null, col_map) from " +
                "(select map_from_arrays([1,3,null,2,null],['ab','cdd',null,null,'abc']) as col_map)A;");
    }

    @Test
    public void testLambdaFunctionMapFilter() {
        analyzeSuccess("select map_filter((k,v)->k > 1, col_map) from " +
                "(select map_from_arrays([1,3,null,2,null],['ab','cdd',null,null,'abc']) as col_map)A;");
        analyzeSuccess("select map_filter((k,v)->k is null, col_map) from " +
                "(select map_from_arrays([1,3,null,2,null],['ab','cdd',null,null,'abc']) as col_map)A;");
        analyzeSuccess("select map_filter((k,v)-> null, col_map) from " +
                "(select map_from_arrays([1,3,null,2,null],['ab','cdd',null,null,'abc']) as col_map)A;");
        analyzeSuccess("select map_filter((k,v)-> 1, col_map) from " +
                "(select map_from_arrays([1,3,null,2,null],['ab','cdd',null,null,'abc']) as col_map)A;");
        analyzeSuccess("select map_filter((k,v)-> 1, col_map) from " +
                "(select map_from_arrays([],[]) as col_map)A;");
        analyzeSuccess("select map_filter(col_map, map_values(col_map)) from " +
                "(select map_from_arrays([],[]) as col_map)A;");

        analyzeFail("select map_filter((k,v)-> null, null)");
        analyzeFail("select map_filter((k)-> null, col_map) from " +
                "(select map_from_arrays([1,3,null,2,null],['ab','cdd',null,null,'abc']) as col_map)A");
        analyzeFail("select map_filter((k,v,a)-> null, col_map) from " +
                "(select map_from_arrays([1,3,null,2,null],['ab','cdd',null,null,'abc']) as col_map)A");
        analyzeFail("select map_filter(col_map) from " +
                "(select map_from_arrays([1,3,null,2,null],['ab','cdd',null,null,'abc']) as col_map)A");
        analyzeFail("select map_filter((k,v)-> null, col_map, col_map) from " +
                "(select map_from_arrays([1,3,null,2,null],['ab','cdd',null,null,'abc']) as col_map)A");
        analyzeFail("select map_filter((k,v)-> null, col_map, null) from " +
                "(select map_from_arrays([1,3,null,2,null],['ab','cdd',null,null,'abc']) as col_map)A");
        analyzeFail("select map_filter((k,v)-> null,  null) from " +
                "(select map_from_arrays([1,3,null,2,null],['ab','cdd',null,null,'abc']) as col_map)A;");
        analyzeFail("select map_filter((k,v)-> , col_map) from (select map_from_arrays([],[]) as col_map)A");
    }

    @Test
    public void testBinaryLiteral() {
        analyzeSuccess("select x'0000'");
        analyzeSuccess("select x'0000' from tbinary ");
        analyzeSuccess("select x\"0000\" from tbinary ");
        analyzeSuccess("select hex(x'0000') from tbinary ");
        analyzeSuccess("select hex(x\"0000\") from tbinary ");
        analyzeSuccess("select hex(v_varbinary4) from tbinary ");
        analyzeSuccess("select hex(v_varbinary) from tbinary ");
        analyzeSuccess("insert into tbinary values(1, x'0000', x'0000' )");
    }

    @Test
    public void testArrayAgg() {
        analyzeSuccess("select array_agg(v1 order by v2 desc), array_agg(v1 order by v2) from t0;");
        analyzeSuccess("select array_agg(v1 order by v2, v3 desc nulls last) from t0 group by v3;");
        analyzeSuccess("select array_agg(null) from t0;");
        analyzeSuccess("select array_agg(null order by null) from t0;");
        analyzeSuccess("select array_agg(v1 order by null) from t0;");
        analyzeSuccess("select array_agg(v1 order by 1) from t0;");
        analyzeSuccess("select array_agg(null);");
        analyzeSuccess("select array_agg(v1 order by v1) from t0;");
        analyzeSuccess("select array_agg(null order by 1,1);");
        analyzeSuccess("select array_agg(1 order by null,null);");
        analyzeSuccess("select array_agg(1 order by null,null,v1) from t0 group by v2;");
        analyzeSuccess("select array_agg(a order by b) from (select null as a, null as b " +
                "union all select v1 as a, v3 as b from t0)A;");
        analyzeSuccess("select array_agg(v1 order by v1),array_sortby(array_agg(v1),array_agg(v2)) from t0;");
        analyzeSuccess("select array_agg(case when c1='a' then [1,3] else [1,2] end order by c3) as arr1 " +
                "from (select 'a' as c1, 1 as c2, 2 as c3)t");
        analyzeSuccess("select array_agg(case when c1='a' then map(1,3) else map(1,2) end order by c3) as arr1 " +
                "from (select 'a' as c1, 1 as c2, 2 as c3)t");
        analyzeSuccess("select array_agg(case when c1='a' then struct(1,3) else struct(1,2) end order by c3) as arr1" +
                " from (select 'a' as c1, 1 as c2, 2 as c3)t");
        analyzeSuccess("select array_agg(vj) from ttypes group by v1;");
        analyzeSuccess("select array_agg(vm) from ttypes group by v1;");

        analyzeSuccess("select array_agg(distinct v1), array_agg(v1) from t0;");
        analyzeSuccess("select array_agg(distinct v1), count(distinct v1) from t0;");
        analyzeSuccess("select array_agg(distinct v1) from t0 group by v3;");
        analyzeSuccess("select array_agg(distinct v3) from t0 group by v1;");
        analyzeSuccess("select array_agg(distinct null) from t0;");
        analyzeSuccess("select array_agg(1) from t0;");
        analyzeSuccess("select array_agg(distinct 1) from t0 group by v2;");
        analyzeSuccess("select array_agg(distinct vm) from ttypes group by v1;");
        analyzeSuccess("select array_agg(distinct v2), count(distinct v3) from t0 group by rollup(v1);");
        analyzeSuccess("select array_agg(distinct v2), array_agg(distinct v3) from t0");
        analyzeSuccess("select array_agg(distinct v2), array_agg(distinct v3) from t0 group by rollup(v1);");

        analyzeFail("select array_agg(distinct vj) from ttypes group by v1;");
        analyzeFail("select array_agg(null order by 11);");
        analyzeFail("select array_agg(null order by);");
        analyzeFail("select array_agg(null,'a');");
        analyzeFail("select array_agg(1,1);");
        analyzeFail("select array_agg(1 order by 1 nulls first desc)");
        analyzeFail("select array_agg(case when c1='a' then struct(1,3) else map(1,2) end order by c3) as arr1 from " +
                " (select 'a' as c1, 1 as c2, 2 as c3)t");
        analyzeFail("select array_agg(case when c1='a' then [1,3] else map(1,2) end order by c3) as arr1" +
                " from (select 'a' as c1, 1 as c2, 2 as c3)t");

        analyzeSuccess("select array_agg_distinct(v1), array_agg(distinct v1),array_agg(v1) from t0;");
    }

    @Test
    public void testGroupConcat() {
        analyzeSuccess("select group_concat(v1 order by v2 desc), group_concat(distinct v1 order by v2) from t0;");
        analyzeSuccess("select group_concat(v1 order by v2, v3 desc nulls last) from t0 group by v3;");
        analyzeSuccess("select group_concat(null) from t0;");
        analyzeSuccess("select group_concat(null order by null) from t0;");
        analyzeSuccess("select group_concat(v1 order by null) from t0;");
        analyzeSuccess("select group_concat(v1 order by 1) from t0;");
        analyzeSuccess("select group_concat(null);");
        analyzeSuccess("select group_concat(v1 order by v1) from t0;");
        analyzeSuccess("select group_concat(distinct null order by 1,1);");
        analyzeSuccess("select group_concat(1 order by null,null);");
        analyzeSuccess("select group_concat(1 order by null,null,v1) from t0 group by v2;");
        analyzeSuccess("select group_concat(a order by b) from (select null as a, null as b " +
                "union all select v1 as a, v3 as b from t0)A;");
        analyzeSuccess("select group_concat(v1 order by v1), group_concat(v1),group_concat(v2) from t0;");
        analyzeSuccess("select group_concat(null,'a');");
        analyzeSuccess("select group_concat(1,1);");
        analyzeSuccess("select group_concat(1 order by 1 desc nulls first)");

        analyzeFail("select group_concat(case when c1='a' then [1,3] else [1,2] end order by c3) as arr1 " +
                "from (select 'a' as c1, 1 as c2, 2 as c3)t");
        analyzeFail("select group_concat(case when c1='a' then map(1,3) else map(1,2) end order by c3) as arr1 " +
                "from (select 'a' as c1, 1 as c2, 2 as c3)t");
        analyzeFail("select group_concat(case when c1='a' then struct(1,3) else struct(1,2) end order by c3) as arr1" +
                " from (select 'a' as c1, 1 as c2, 2 as c3)t");
        analyzeFail("select group_concat(null order by 11);");
        analyzeFail("select group_concat(null order by);");
        analyzeFail("select group_concat()");
        analyzeFail("select group_concat(separator '')");
        analyzeFail("select group_concat(case when c1='a' then struct(1,3) else map(1,2) end order by c3) as arr1 from " +
                " (select 'a' as c1, 1 as c2, 2 as c3)t");
        analyzeFail("select group_concat(case when c1='a' then [1,3] else map(1,2) end order by c3) as arr1" +
                " from (select 'a' as c1, 1 as c2, 2 as c3)t");
        analyzeFail("select group_concat(1 order by 1 nulls first desc)");
        analyzeFail("select group_concat(name) over (partition by id) from ss");
    }

    @Test
    public void testMapTypeConstructor() {
        analyzeSuccess("select map()");
        analyzeSuccess("select map(NULL,NULL)");
        analyzeSuccess("select map(1,NULL)");
        analyzeSuccess("select map{}");
        analyzeSuccess("select map{NULL:NULL}");
        analyzeSuccess("select map<int,map<varchar,int>>{2:map{3:3}}");
        analyzeSuccess("select map<int,map<int,int>>{2:map{'3':3}}");

        analyzeFail("select map<int,map<int,int>>{map{3:3}:2}");
        analyzeFail("select map<int,map<int,int>>{'2s':map{3:3}}");
        analyzeFail("select map(null)");
        analyzeFail("select map(1:4)");
        analyzeFail("select map(1,3,4)");
        analyzeFail("select {)");
        analyzeFail("select map{NULL}");
        analyzeFail("select map{1,3}");
        analyzeFail("select map{1:3:3}");
        analyzeFail("select map{1:3,}");
        analyzeFail("select map<hll,int>{1:3}");
        analyzeFail("select map<map<int,int>,int>{{1:3}:11}");
    }


    @Test
    public void testEmptyTypedCollectionLiteralKeepsDeclaredType() {
        // Untyped empty literals keep the NULL placeholder and take their types from the context.
        Assertions.assertEquals(ArrayType.ARRAY_NULL, firstOutputType("select []"));
        Assertions.assertEquals(new MapType(NullType.NULL, NullType.NULL), firstOutputType("select map{}"));
        Assertions.assertEquals(new MapType(NullType.NULL, NullType.NULL), firstOutputType("select map()"));
        Assertions.assertEquals(new ArrayType(IntegerType.TINYINT), firstOutputType("select [] union all select [1]"));

        // A typed empty literal has the same type as a typed non-empty one, and keeps it after rendering.
        for (String[] literals : new String[][] {
                {"ARRAY<INT>[]", "ARRAY<INT>[1]"},
                {"ARRAY<ARRAY<DATE>>[]", "ARRAY<ARRAY<DATE>>[NULL]"},
                {"MAP<INT, VARCHAR(10)>{}", "MAP<INT, VARCHAR(10)>{1:'a'}"},
                {"MAP<VARCHAR(10), ARRAY<BIGINT>>{}", "MAP<VARCHAR(10), ARRAY<BIGINT>>{'a':[1]}"}}) {
            String emptySql = "select " + literals[0];
            Type declared = firstOutputType("select " + literals[1]);
            Assertions.assertEquals(declared, firstOutputType(emptySql), emptySql);

            String rendered = AstToSQLBuilder.toSQL(AnalyzeTestUtil.analyzeWithoutTestView(emptySql));
            Assertions.assertEquals(declared, firstOutputType(rendered), rendered);
        }

        // The declared type takes part in common type inference instead of being absorbed by the other side.
        Assertions.assertEquals(new ArrayType(IntegerType.BIGINT),
                firstOutputType("select ARRAY<BIGINT>[] union all select [1]"));
        analyzeFail("select ARRAY<ARRAY<INT>>[] union all select [1]", "Incompatible return types");
    }

    @Test
    public void testEmptyCollectionLiteralWithDeclaredBooleanType() {
        // A declared BOOLEAN type is a real type, unlike the BOOLEAN stand-in once printed for a NULL type.
        Assertions.assertEquals(new ArrayType(BooleanType.BOOLEAN), firstOutputType("select ARRAY<BOOLEAN>[]"));
        Assertions.assertEquals(new MapType(IntegerType.INT, BooleanType.BOOLEAN),
                firstOutputType("select MAP<INT,BOOLEAN>{}"));
    }

    @Test
    public void testAnalyzeMapFunc() {
        analyzeSuccess("select cardinality(map{1:3,3:5,2:45})");
        analyzeSuccess("select cardinality(map{})");
        analyzeSuccess("select element_at(map{1:2,3:3,4:3},3)");
        analyzeSuccess("select element_at(map{1:2,3:3,4:3},312)");
        analyzeSuccess("select element_at(map{1:2,3:3,4:3},null)");
        analyzeSuccess("select map_concat(NULL)");
        analyzeSuccess("select map_concat(NULL,NULL)");
        analyzeSuccess("select map_concat(NULL,map{})");
        analyzeSuccess("select map_concat(NULL,map{to_date(\"2020-02-02 00:00:00\"):2})");

        analyzeFail("select cardinality();");
        analyzeFail("select cardinality(map{},map{})");
        analyzeFail("select cardinality(1)");
        analyzeFail("select element_at(map{1:2,3:3,4:3})");
        analyzeFail("select map_concat()");
    }

    @Test
    public void testAnalyzeStructFunc() {
        analyzeFail("select row('a', 1, 'b', 2)[0]");
        analyzeFail("select row('a', 1, 'b', 2)[5]");
        analyzeFail("select row('a', 1, 'b', 2)[-5]");
        analyzeSuccess("select row('a', 1, 'b', 2)[1]");
        analyzeSuccess("select row('a', 1, 'b', 2)[-1]");
    }

    @Test
    public void testAnalyzeArrayFunc() {
        analyzeFail("select array_append('aaa','a')");
        analyzeFail("select array_avg('aaa')");
        analyzeFail("select array_concat('aaa','a')");
        analyzeFail("select array_contains('abc','a')");
        analyzeFail("select array_contains_all('abc','[]')");
        analyzeFail("select array_cum_sum('arr')");
        analyzeFail("select array_difference('aaa')");
        analyzeFail("select ARRAY_DISTINCT('aa')");
        analyzeFail("select array_filter('a','b')");
        analyzeFail("select array_intersect('b','bb')");
        analyzeFail("select ARRAY_JOIN('abc','-')");
        analyzeFail("select array_length('abc')");
        analyzeFail("select array_map('abc', x->upper(x))");
        analyzeFail("select array_max('abc')");
        analyzeFail("select array_min('bcd')");
        analyzeFail("select arrays_overlap('abc','ab')");
        analyzeFail("select array_position('abc','a')");
        analyzeFail("select array_remove('abc','a')");
        analyzeFail("select array_slice('abc', 1,2)");
        analyzeFail("select ARRAY_SORT('abc')");
        analyzeFail("select array_sortby('abc','b')");
        analyzeFail("select array_sum('abc')");
        analyzeFail("select array_to_bitmap('abc')");

        analyzeFail("select array_append('[1,2]','a')");
        analyzeFail("select array_avg('[1,2]')");
        analyzeFail("select array_concat('[1,2]','a')");
        analyzeFail("select array_contains('[1,2]','a')");
        analyzeFail("select array_contains_all('[1,2]','[1]')");
        analyzeFail("select array_cum_sum('[1,2]')");
        analyzeFail("select array_difference('[1,2]')");
        analyzeFail("select ARRAY_DISTINCT('[1,2]')");
        analyzeFail("select array_filter('[1,2]','[1,2]')");
        analyzeFail("select array_intersect('[1,2]','[1]')");
        analyzeFail("select ARRAY_JOIN('[1,2]','-')");
        analyzeFail("select array_length('[1,2]')");
        analyzeFail("select array_map('[1,2]', x->upper(x))");
        analyzeFail("select array_max('[1,2]')");
        analyzeFail("select array_min('[1,2]')");
        analyzeFail("select arrays_overlap('[1,2]','[1,2,4]')");
        analyzeFail("select array_position('[1,2]','1')");
        analyzeFail("select array_remove('[1,2]','1')");
        analyzeFail("select array_slice('[1,3,2]', 1,2)");
        analyzeFail("select ARRAY_SORT('[1,2]')");
        analyzeFail("select array_sortby('[a,b]','[1,2]')");
        analyzeFail("select array_sum('[1,2]')");
        analyzeFail("select array_to_bitmap('[1,2]')");
        analyzeFail("select array_sortby([1, 2, 3])");
        analyzeFail("select array_sortby([1, 2, 3], [1, 2, 3], 'a')");
        analyzeFail("select array_sortby([map{'a':1, 'b':2, 'c':3}], " +
                "[map{'a':1, 'b':2, 'c':3}], [map{'c':4, 'd':5, 'e':6}])");
    }
    @Test
    public void testArraySort() {
        // Basic array_sort with lambda comparator
        analyzeSuccess("select array_sort([1, 2, 3], (x, y) -> IF(x < y, 1, IF(x = y, 0, -1)))");
        analyzeSuccess("select array_sort([3, 2, 5, 1, 2], (x, y) -> IF(x < y, 1, IF(x = y, 0, -1)))");
        analyzeSuccess("select array_sort(['bc', 'ab', 'dc'], (x, y) -> IF(x < y, 1, IF(x = y, 0, -1)))");

        // Empty arrays
        analyzeSuccess("select array_sort([], (x, y) -> IF(x < y, -1, IF(x = y, 0, 1)))");
        analyzeSuccess("select array_sort([], (x, y) -> 0)");

        // Null arrays
        analyzeSuccess("select array_sort(null, (x, y) -> 0)");
        analyzeSuccess("select array_sort(null, (x, y) -> IF(x < y, -1, IF(x = y, 0, 1)))");

        // Null handling in comparator
        analyzeSuccess("select array_sort([3, 2, null, 5, null, 1, 2]," +
                "  (x, y) -> CASE WHEN x IS NULL THEN -1" +
                "               WHEN y IS NULL THEN 1" +
                "               WHEN x < y THEN 1" +
                "               WHEN x = y THEN 0" +
                "               ELSE -1 END)");

        // Sort with complex expressions
        analyzeSuccess("select array_sort(['a', 'abcd', 'abc']," +
                "  (x, y) -> IF(length(x) < length(y), -1," +
                "               IF(length(x) = length(y), 0, 1)))");

        // Sort nested arrays by cardinality
        analyzeSuccess("select array_sort([[2, 3, 1], [4, 2, 1, 4], [1, 2]]," +
                "  (x, y) -> IF(cardinality(x) < cardinality(y), -1," +
                "               IF(cardinality(x) = cardinality(y), 0, 1)))");

        // Ascending order
        analyzeSuccess("select array_sort([3, 2, 5, 1, 2], (x, y) -> IF(x < y, -1, IF(x = y, 0, 1)))");

        // Multiple parameter combinations
        analyzeSuccess("select array_sort([1], (x, y) -> x - y)");
        analyzeSuccess("select array_sort([null], (x, y) -> IF(x IS NULL, 0, 1))");

        // With column reference
        analyzeSuccess("select array_sort(v3, (x, y) -> IF(x < y, -1, IF(x = y, 0, 1))) from tarray");

        // With array_agg
        analyzeSuccess("select array_sort(array_agg(v1), (x, y) -> IF(x < y, -1, IF(x = y, 0, 1))) from tarray");

        // Nested in other functions
        analyzeSuccess("select array_length(array_sort([1, 2, 3], (x, y) -> 0))");
        analyzeSuccess("select array_concat(array_sort([1, 2], (x, y) -> 0), [3, 4])");

        // Multiple comparisons with captured variables
        analyzeSuccess("select array_sort([1, 2, 3], (x, y) -> IF(x + v1 < y + v1, -1, 0)) from t0");

        // Invalid comparator - not a lambda
        analyzeFail("select array_sort([1, 2, 3], 1)");

        // Wrong number of lambda parameters
        analyzeFail("select array_sort([1, 2, 3], (x) -> x)");
        analyzeFail("select array_sort([1, 2, 3], (x, y, z) -> x)");

        // Undefined variable in comparator
        analyzeFail("select array_sort([1, 2, 3], (x, y) -> z)");

        // Wrong array type
        analyzeFail("select array_sort('not_an_array', (x, y) -> 0)");
        analyzeFail("select array_sort(123, (x, y) -> 0)");

        // Duplicate parameter names
        analyzeFail("select array_sort([1, 2, 3], (x, x) -> 0)");

        // No parameters in lambda
        analyzeFail("select array_sort([1, 2, 3], () -> 0)");
    }

    @Test
    public void testArraySortLambdaDispatch() {
        // Verify that array_sort with lambda is correctly dispatched to array_sort_lambda function
        analyzeSuccess(
                "select array_sort([3, 2, 5, 1, 2], (x, y) -> IF(x < y, 1, IF(x = y, 0, -1)))");

    }

    @Test
    public void testAnalyseNullToBoolean() {
        analyzeSuccess("select coalesce(map{to_date(\"2020-02-02 00:00:00\"):1}, map{})");
        analyzeSuccess("select coalesce([to_date(\"2020-02-02 00:00:00\")], [])");
        analyzeSuccess("select coalesce(struct(to_date(\"2020-02-02 00:00:00\")), NULL)");
        analyzeSuccess("select ifnull(map{to_date(\"2020-02-02 00:00:00\"):1}, map{})");
        analyzeSuccess("select map_from_arrays([1, 2], NULL)");
    }

    @Test
    public void testRenderMapLiteralWithNullType() {
        // A map whose type still contains NULL took that type from the context. It renders without the BOOLEAN
        // stand-in for NULL, which would otherwise turn into a real declared type on the way back in.
        for (String sql : new String[] {"select map{}", "select map{1:NULL}", "select map{1:[]}",
                "select map{DATE '2020-02-02':NULL}", "select map{DATETIME '2020-02-02 01:02:03':NULL}",
                "select map{DATE '2020-02-02':[]}", "select [map{DATE '2020-02-02':NULL}]",
                "select map{1:NULL,1.1:NULL}", "select [map{1:NULL,1.1:NULL}]", "select [map{1:NULL}, map{1.1:NULL}]",
                "select map{1:[],300:[]}"}) {
            String rendered = AstToSQLBuilder.toSQL(AnalyzeTestUtil.analyzeWithoutTestView(sql));
            Assertions.assertFalse(rendered.contains("BOOLEAN"), rendered);
            Assertions.assertEquals(firstOutputType(sql), firstOutputType(rendered), rendered);
        }
        // analyzeSuccess analyzes the rendered SQL again: a frozen MAP<TINYINT,BOOLEAN> has no common type with
        // MAP<TINYINT,DATE>.
        analyzeSuccess("select coalesce(map{1:to_date('2020-02-02')}, map{1:NULL})");

        // Without the prefix, a key whose type has no NULL in it is cast to that type: 1 is printed as the decimal
        // 1E0, and 1E0 and 1.1 alone would read back as DECIMAL32(2,1), not the DECIMAL32(4,1) a TINYINT and a
        // DECIMAL32(2,1) share.
        String renderedDecimal = AstToSQLBuilder.toSQL(
                AnalyzeTestUtil.analyzeWithoutTestView("select map{1:NULL,1.1:NULL}"));
        Assertions.assertTrue(renderedDecimal.startsWith("SELECT MAP{CAST("), renderedDecimal);
        Assertions.assertTrue(renderedDecimal.contains("AS DECIMAL32(4,1)):NULL"), renderedDecimal);
        String renderedDate = AstToSQLBuilder.toSQL(
                AnalyzeTestUtil.analyzeWithoutTestView("select map{DATETIME '2020-02-02 01:02:03':NULL}"));
        Assertions.assertTrue(renderedDate.contains("MAP{CAST(DATETIME '2020-02-02 01:02:03' AS DATETIME):NULL}"),
                renderedDate);

        // The digest is a fingerprint and never reads back: it prints neither the BOOLEAN stand-in nor the casts.
        String digest = AstToSQLBuilder.toDigest(AnalyzeTestUtil.analyzeWithoutTestView("select map{1:NULL,1.1:NULL}"));
        Assertions.assertTrue(digest.contains("MAP{?:?,?:?}"), digest);

        // A map without NULL in its type keeps rendering its declared type.
        String rendered = AstToSQLBuilder.toSQL(AnalyzeTestUtil.analyzeWithoutTestView("select MAP<INT,DATE>{1:NULL}"));
        Assertions.assertTrue(rendered.contains("MAP<INT,DATE>{"), rendered);
    }

    private static Type firstOutputType(String sql) {
        StatementBase statement = AnalyzeTestUtil.analyzeWithoutTestView(sql);
        return ((QueryStatement) statement).getQueryRelation().getRelationFields().getFieldByIndex(0).getType();
    }

    @Test
    public void testMapInvalidKeyType() {
        analyzeSuccess("select map(1, 2)");
        analyzeSuccess("select map(1, [])");
        analyzeSuccess("select map('a', row(1, 2))");
        analyzeSuccess("select map('abc', row(1, 2))");
        analyzeSuccess("select map(cast('2020-02-20' as date), row(1, 2))");
        analyzeSuccess("select map(cast('2020-02-20' as datetime), row(1, 2))");

        analyzeFail("select map([], 123)");
        analyzeFail("select map(row(1,2,3), 123)");
        analyzeFail("select map(map(1,2), 123)");
        analyzeFail("select map(parse_json('{\"a\": 1}'), map(1,2))");
    }

    @Test
    public void testNgramSearch() {
        // missing gram_num argument
        analyzeFail("select ngram_search('abc', 'a')");
        // non-string first parameter
        analyzeFail("select ngram_search(date('2020-06-23'), \"2020\", 4);");
        // non-string haystack column (th is datetime in tall)
        analyzeFail("select ngram_search(th, th, 4) from tall;");
        // non-string non-constant needle must also be rejected (type check, not constant check)
        analyzeFail("select ngram_search(ta, th, 4) from tall;");
        // non-constant needle is now allowed
        analyzeSuccess("select ngram_search(ta, ta, 4) from tall;");
        // non-constant gram_num is still rejected
        analyzeFail("select ngram_search(ta, ta, tc) from tall;");
        // gram_num must be a positive integer constant: a constant expression of some other type is
        // not enough. The BE reads it as a raw INT const column (including from the ngram bloom
        // filter path in the storage layer), so a JSON/NULL constant used to crash the BE.
        analyzeFail("select ngram_search(ta, 'aabaa', json_query(cast(4 as json), '$.a')) from tall;");
        analyzeFail("select ngram_search(ta, 'aabaa', null) from tall;");
        analyzeFail("select ngram_search(ta, 'aabaa', cast(null as int)) from tall;");
        analyzeFail("select ngram_search(ta, 'aabaa', 0) from tall;");
        analyzeFail("select ngram_search(ta, 'aabaa', -1) from tall;");
        analyzeSuccess("select ngram_search(ta, 'aabaa', cast(4 as int)) from tall;");
    }

    @Test
    public void testTokenize() {
        analyzeSuccess("select tokenize('english', 'Today is saturday')");
        analyzeSuccess("select tokenize('standard', 'Today is saturday')");
        analyzeSuccess("select tokenize('chinese', '中华人民共和国')");
        // The tokenizer name is read by the BE as a raw VARCHAR const column at prepare time, so a
        // constant of any other type (or NULL) used to crash the BE.
        analyzeFail("select tokenize(cast('english' as time), 'Today is saturday')");
        analyzeFail("select tokenize(cast('english' as int), 'Today is saturday')");
        analyzeFail("select tokenize(json_query(cast(4 as json), '$.a'), 'Today is saturday')");
        // a NULL tokenizer is still accepted: the whole call folds to NULL and never reaches the BE
        analyzeSuccess("select tokenize(null, 'Today is saturday')");
        analyzeSuccess("select tokenize(cast(null as varchar), 'Today is saturday')");
        // a cast to a string type over a string literal is still a constant string
        analyzeSuccess("select tokenize(cast('english' as varchar), 'Today is saturday')");
        // unknown tokenizer
        analyzeFail("select tokenize('nosuchtokenizer', 'Today is saturday')");
        // non-constant tokenizer name
        analyzeFail("select tokenize(ta, ta) from tall");
    }

    @Test
    public void testArithmeticFunctionTakesExactlyTwoArguments() {
        // Each of these is the function form of a binary operator, so a third argument must not be dropped silently
        for (String fn : List.of("subtract", "multiply", "divide", "int_divide", "bitand", "bitor", "bitxor")) {
            analyzeSuccess("select " + fn + "(7, 3)");
            analyzeFail("select " + fn + "(7)", "Incorrect number of arguments in expr '" + fn + "'");
            analyzeFail("select " + fn + "(7, 3, 1)", "Incorrect number of arguments in expr '" + fn + "'");
        }
    }
}
