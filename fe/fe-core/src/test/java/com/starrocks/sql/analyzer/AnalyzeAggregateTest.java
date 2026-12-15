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
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeFail;
import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeSuccess;

public class AnalyzeAggregateTest {
    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        AnalyzeTestUtil.init();
    }

    @Test
    public void testAggregate() {
        analyzeFail("select v1 from t0 where abs(sum(v2)) = 2;",
                "WHERE clause cannot contain aggregations");
        analyzeFail("select sum(v1) from t0 order by sum(max(v2) over ())",
                "Unsupported nest window function inside aggregation.");
        analyzeFail("select sum(v1) from t0 order by sum(abs(max(v2) over ()))",
                "Unsupported nest window function inside aggregation.");
        analyzeFail("select sum(v1) from t0 order by sum(max(v2))",
                "Unsupported nest aggregation function inside aggregation.");
        analyzeFail("select sum(v1) from t0 order by sum(abs(max(v2)))",
                "Unsupported nest aggregation function inside aggregation.");
        analyzeFail("select sum(max(v2)) from t0",
                "Unsupported nest aggregation function inside aggregation.");
        analyzeFail("select sum(1 + max(v2)) from t0",
                "Unsupported nest aggregation function inside aggregation.");
        analyzeFail("select min(v1) col from t0 order by min(col) + 1,  min(col)",
                "Column 'col' cannot be resolved");

        analyzeFail("select v1 from t0 group by v1,cast(v2 as int) having cast(v2 as boolean)",
                "must be an aggregate expression or appear in GROUP BY clause");
        analyzeSuccess("select abs(count(distinct b1)) from test_object;");
        analyzeSuccess("select date_add(ti, INTERVAL 2 DAY) from tall group by date_add(ti, INTERVAL 2 DAY)");

        analyzeSuccess("select v1,count(*) FROM t0 group by v1 having array_position([1,2,3,4],v1) = 1");
        analyzeSuccess("select v1,count(*) FROM t0 group by v1 having array_position([1,2,3,v1],4) = 1");
        analyzeFail("select v1,count(*) FROM t0 group by v1 having array_position([1,2,3,4],v2) = 1");
        analyzeFail("select v1,count(*) FROM t0 group by v1 having array_position([v1,v2,v3],v1) = 1");
        analyzeSuccess("select v1,count(*) FROM t0 group by v1 having array_position([1,2,3,4],sum(v2)) = 1");
        analyzeSuccess("select v1 from t0 group by v1 having parse_json('{\"a\": 1}')->'a'=1");
        analyzeSuccess("select ta,tc from tall group by ta,tc having ta = @@sql_mode");
        analyzeSuccess("select ta,tc from tall group by ta,tc having ta = user()");

        analyzeSuccess("select count() from t0");

        analyzeSuccess("select max_by(v1,v2) from t0");
        analyzeFail("select max_by(v1) from t0", "No matching function with signature: max_by(bigint(20)).");
        analyzeFail("select max_by(v1,v2,v3) from t0",
                "No matching function with signature: max_by(bigint(20), bigint(20), bigint(20)).");
        analyzeFail("select max_by(v1,1) from t0", "max_by function args must be column");
        analyzeFail("select max_by(1,v1) from t0", "max_by function args must be column");

        analyzeSuccess("select min_by(v1,v2) from t0");
        analyzeFail("select min_by(v1) from t0", "No matching function with signature: min_by(bigint(20)).");
        analyzeFail("select min_by(v1,v2,v3) from t0",
                "No matching function with signature: min_by(bigint(20), bigint(20), bigint(20)).");
        analyzeFail("select min_by(v1,1) from t0", "min_by function args must be column");
        analyzeFail("select min_by(1,v1) from t0", "min_by function args must be column");
    }

    @Test
    public void testCollectionSubscriptIsSubjectToGroupBy() {
        // The subscript of a collection element is an ordinary expression: a bare column there is no more
        // legal than anywhere else. It used to slip past this check and blow up later in the optimizer
        // with an unactionable "Invalid plan:".
        analyzeFail("select map_agg(v1, v2)[v3] from t0",
                "must be an aggregate expression or appear in GROUP BY clause");
        analyzeFail("select map_agg(v1, v2)[v3] from t0 group by v1",
                "must be an aggregate expression or appear in GROUP BY clause");

        analyzeSuccess("select map_agg(v1, v2)[1] from t0");
        analyzeSuccess("select map_agg(v1, v2)[v3] from t0 group by v3");

        // The same rule has to hold wherever the check runs, not only in the select list.
        analyzeFail("select v1 from t0 group by v1 having map_agg(v1, v2)[v3] = 'x'",
                "must be an aggregate expression or appear in GROUP BY clause");
        analyzeFail("select map_agg(v1, v2)[v3] from t0 order by map_agg(v1, v2)[v3]",
                "must be an aggregate expression or appear in GROUP BY clause");
    }

    @Test
    public void testEveryChildIsSubjectToGroupBy() {
        // Several visitors used to look at only some of their children, so a bare column in the other ones
        // reached the optimizer, which rejected its own plan with an unactionable "Invalid plan:".

        // The LIKE pattern only has to be a string expression, so it can be a column.
        analyzeFail("select max(ta) like ta from tall",
                "must be an aggregate expression or appear in GROUP BY clause");
        analyzeSuccess("select max(ta) like ta from tall group by ta");
        analyzeSuccess("select max(ta) like 'a%' from tall");

        // BITNOT is a unary ArithmeticExpr: asking for a second child yields null, which used to NPE.
        analyzeSuccess("select ~v1, count(*) from t0 group by v1");
        analyzeFail("select ~v1, count(*) from t0",
                "must be an aggregate expression or appear in GROUP BY clause");
    }

    @Test
    public void testGrouping() {
        analyzeFail("select grouping(foo) from t0 group by grouping sets((v1), (v2))",
                "cannot be resolved");

        //The arguments to GROUPING must be expressions referenced by GROUP BY
        analyzeFail("select grouping(v3) from t0 group by grouping sets((v1), (v2))",
                "The arguments of GROUPING must be expressions referenced by GROUP BY");

        //Grouping operations are not allowed in order by
        analyzeFail("select v1 from t0 group by v1 order by grouping(v1)",
                "ORDER BY clause cannot contain grouping");

        //cannot use GROUPING functions without [grouping sets|rollup|cube] clause
        analyzeFail("select grouping(v1) from t0",
                "cannot use GROUPING functions without [grouping sets|rollup|cube] clause");
        analyzeFail("select grouping(v1), sum(v2) from t0",
                "cannot use GROUPING functions without [grouping sets|rollup|cube] clause");
        analyzeFail("select grouping(v1) from t0 group by v1",
                "cannot use GROUPING functions without [grouping sets|rollup|cube] clause");

        //The arguments of GROUPING must be expressions referenced by GROUP BY
        analyzeFail("select v1, grouping(v1+1) from t0 group by grouping sets((v1))",
                "The arguments of GROUPING must be expressions referenced by GROUP BY.");

        //cannot contain grouping
        analyzeFail("select v1 from t0 inner join t1 on grouping(v1)= v4", "JOIN clause cannot contain grouping");
        analyzeFail("select v1 from t0 where grouping(v1) = 1", "WHERE clause cannot contain grouping");
        analyzeFail("select v1 from t0 where abs(grouping(v1)) = 1", "WHERE clause cannot contain grouping");
        analyzeFail("select v1 from t0 group by grouping(v1)", "GROUP BY clause cannot contain grouping");
        analyzeFail(" select sum(v1) from t0 group by grouping sets((v1),(v2)) having grouping(v2) = 1",
                "HAVING clause cannot contain grouping");
    }

    @Test
    public void testAggInSort() {
        analyzeSuccess("SELECT max(v1) FROM t0 WHERE true ORDER BY sum(1)");
        analyzeSuccess("SELECT v1 FROM t0 group by v1 ORDER BY sum(1)");
        analyzeFail("SELECT 1 FROM t0 WHERE true ORDER BY sum(1)",
                "ORDER BY contains aggregate function and applies to the result of a non-aggregated query");
        analyzeFail("SELECT v1 FROM t0 WHERE true ORDER BY sum(1)",
                "must be an aggregate expression or appear in GROUP BY clause");
    }

    @Test
    public void testDistinct() {
        analyzeSuccess("select distinct v1, v2 from t0 order by v1");
        analyzeSuccess("select distinct v1, v2 as v from t0 order by v");
        analyzeSuccess("select distinct abs(v1) as v from t0 order by v");
        analyzeFail("select distinct v1 from t0 order by v2",
                "must be an aggregate expression or appear in GROUP BY clause");
        analyzeFail("select distinct v1 as v from t0 order by v2",
                " must be an aggregate expression or appear in GROUP BY clause");
        analyzeFail("select * from t0 order by max(v2)",
                "column must appear in the GROUP BY clause or be used in an aggregate function.");
        analyzeFail("select distinct max(v1) from t0");
        analyzeFail("select distinct abs(v1) from t0 order by max(v1)",
                "for SELECT DISTINCT, ORDER BY expressions must appear in select list");
        analyzeFail("select distinct abs(v1) from t0 order by max(v2)",
                "for SELECT DISTINCT, ORDER BY expressions must appear in select list");

        analyzeSuccess("select distinct v1 as v from t0 having v = 1");
        analyzeFail("select distinct v1 as v from t0 having v2 = 2",
                "must be an aggregate expression or appear in GROUP BY clause");

        analyzeFail("select distinct v1,sum(v2) from t0");
        analyzeSuccess("select distinct v2 from t0 group by v1,v2");

        analyzeSuccess("select distinct v1, v2 from t0");
        analyzeFail("select v2, distinct v1 from t0");
        analyzeSuccess("select distinct abs(v1) from t0");
        analyzeSuccess("select distinct v1 from t0 order by v1");
        analyzeSuccess("select distinct v1, v2 from t0 order by v2");
        analyzeSuccess("select distinct v1 from t0 where v1 = 1");
        analyzeSuccess("select distinct v1 from t0 having v1 = 1");
        analyzeSuccess("select distinct v1 from t0 where v2 = 1");
        analyzeFail("select distinct v1,v2 from t0 order by v3");
        analyzeFail("select distinct v1 from t0 order by sum(v2)");

        analyzeSuccess("select count(distinct v1), count(distinct v3) from tarray");

        analyzeFail("select abs(distinct v1) from t0");
        analyzeFail("SELECT VAR_SAMP ( DISTINCT v2 ) FROM v0");
        analyzeFail("select distinct v1 from t0 having sum(v1) > 2");
    }

    @Test
    public void testDistinctWithAggFunc() {
        analyzeSuccess("select distinct v1, count(v2) from t0 group by v1");
        analyzeSuccess("select distinct v1, count(v2) from t0 group by v1, v2");
        analyzeSuccess("select distinct v1 + v2, count(v2) from t0 group by v1, v2");
        analyzeFail("select distinct v1 * v2, sum(v3) from t0 group by v2");
        analyzeFail("select distinct v1 + v2, sum(v3) from t0 group by v1, v2 + 1");
        analyzeSuccess("select distinct v1 + 1, sum(v3) from t0 group by v1, v2 + 1");
        analyzeSuccess("select distinct v1 + v2, count(v2) from t0 group by v1, v2 having max(v1) = 1");
        analyzeFail("select distinct v1 + v2, count(v2) from t0 having max(v1) = 1");
        analyzeSuccess("select distinct v1 from t0 having abs(v1) = 1");
        analyzeFail("select distinct v1 + v2 from t0 having abs(v1) = 1");
        analyzeSuccess("select distinct v1 from t0 having v1 > 1");
        analyzeFail("select distinct v1 from t0 having v2 > 1");
        analyzeSuccess("select distinct v1 from t0 group by v1");
        analyzeFail("select distinct v1 from t0 group by v2");
        analyzeSuccess("select distinct vs.a, avg(vs.b) from ttypes group by vs.a");
        analyzeSuccess("select distinct vs.a, avg(vs1.b) from ttypes group by vs.a");
        analyzeFail("select distinct vs.a, vs1.b from ttypes group by vs.a");
        analyzeFail("select distinct vs.a, vs1.b from ttypes group by vs");
        analyzeSuccess("select distinct vs.a, vs1.b from ttypes group by vs.a, vs1.b");
    }
    
    @Test
    public void testDistinctAggOnComplexTypes() {
        analyzeSuccess("select count(distinct va) from ttypes group by v1");
        analyzeSuccess("select count(*) from ttypes group by va");

        // more than one count distinct
        analyzeSuccess("select count(distinct va), count(distinct va1) from ttypes group by v1");
        analyzeSuccess("select count(distinct va), count(distinct va1) from ttypes");
        analyzeSuccess("select count(distinct vm), count(distinct vm1) from ttypes group by v1");
        analyzeSuccess("select count(distinct vm), count(distinct vm1) from ttypes");
        analyzeSuccess("select count(distinct vs), count(distinct vs1) from ttypes group by v1");
        analyzeSuccess("select count(distinct vs), count(distinct vs1) from ttypes");
        analyzeFail("select count(distinct vj), count(distinct vj1) from ttypes group by v1");
        analyzeFail("select count(distinct vj), count(distinct vj1) from ttypes");

        // single count distinct
        analyzeSuccess("select count(distinct vm) from ttypes");
        analyzeSuccess("select count(distinct vs) from ttypes");
        analyzeFail("select count(distinct vj) from ttypes");
        analyzeSuccess("select count(distinct vm) from ttypes group by v1");
        analyzeSuccess("select count(distinct vs) from ttypes group by v1");
        analyzeFail("select count(distinct vj) from ttypes group by v1");
        analyzeSuccess("select count(distinct va),count(distinct vm) from ttypes group by v1");

        // group by complex types
        analyzeSuccess("select count(*) from ttypes group by vm");
        analyzeSuccess("select count(*) from ttypes group by vs");
        analyzeFail("select count(*) from ttypes group by vj");
    }

    @Test
    public void testGroupByUseOutput() {
        analyzeSuccess("select v1 + 1 as v from t0 group by v");
        analyzeSuccess("select v1 + 1 as v from t0 group by grouping sets((v))");
        analyzeSuccess("select v1 + 1 as v from t0 group by cube(v)");
        analyzeSuccess("select v1 + 1 as v from t0 group by rollup(v)");
    }

    @Test
    public void testForQualifiedName() {
        QueryRelation query = ((QueryStatement) analyzeSuccess("select grouping_id(t0.v1, t0.v3), " +
                "grouping(t0.v2) from t0 group by cube(t0.v1, t0.v2, t0.v3);"))
                .getQueryRelation();
        Assertions.assertEquals("grouping(t0.v1, t0.v3), grouping(t0.v2)",
                String.join(", ", query.getColumnOutputNames()));

        query = ((QueryStatement) analyzeSuccess(
                "select grouping_id(test.t0.v1, test.t0.v3), grouping(test.t0.v2) from t0 " +
                        "group by cube(test.t0.v1, test.t0.v2, test.t0.v3);"))
                .getQueryRelation();
        Assertions.assertEquals("grouping(test.t0.v1, test.t0.v3), grouping(test.t0.v2)",
                String.join(", ", query.getColumnOutputNames()));

        query = ((QueryStatement) analyzeSuccess("select grouping(t0.v1), grouping(t0.v2), grouping_id(t0.v1,t0.v2), " +
                "v1,v2 from t0 group by grouping sets((t0.v1,t0.v2),(t0.v1),(t0.v2))"))
                .getQueryRelation();
        Assertions.assertEquals("grouping(t0.v1), grouping(t0.v2), grouping(t0.v1, t0.v2), v1, v2",
                String.join(", ", query.getColumnOutputNames()));

        query = ((QueryStatement) analyzeSuccess("select grouping(test.t0.v1), grouping(test.t0.v2), " +
                "grouping_id(test.t0.v1,test.t0.v2), v1,v2 from t0 " +
                "group by grouping sets((test.t0.v1,test.t0.v2),(test.t0.v1),(test.t0.v2))"))
                .getQueryRelation();
        Assertions.assertEquals("grouping(test.t0.v1), grouping(test.t0.v2), grouping(test.t0.v1, test.t0.v2), v1, v2",
                String.join(", ", query.getColumnOutputNames()));

        query = ((QueryStatement) analyzeSuccess("select t0.v1, t0.v2, grouping_id(t0.v1, t0.v2), " +
                "SUM(t0.v3) from t0 group by cube(t0.v1, t0.v2)"))
                .getQueryRelation();
        Assertions.assertEquals("v1, v2, grouping(t0.v1, t0.v2), sum(t0.v3)",
                String.join(", ", query.getColumnOutputNames()));

        query = ((QueryStatement) analyzeSuccess(
                "select test.t0.v1, test.t0.v2, grouping_id(test.t0.v1, test.t0.v2), " +
                        "SUM(test.t0.v3) from t0 group by cube(test.t0.v1, test.t0.v2)"))
                .getQueryRelation();
        Assertions.assertEquals("v1, v2, grouping(test.t0.v1, test.t0.v2), sum(test.t0.v3)",
                String.join(", ", query.getColumnOutputNames()));

        query = ((QueryStatement) analyzeSuccess("select grouping(v1), grouping(v2), grouping_id(v1,v2), " +
                "v1,v2 from t0 group by grouping sets((v1,v2),(v1),(v2))"))
                .getQueryRelation();
        Assertions.assertEquals("grouping(v1), grouping(v2), grouping(v1, v2), v1, v2",
                String.join(", ", query.getColumnOutputNames()));
    }

    @Test
    public void testAnyValueFunction() {
        analyzeSuccess("select v1, any_value(v2) from t0 group by v1");
    }

    @Test
    public void testPercentileFunction() {
        analyzeFail("select percentile_approx(0.5) from tall group by tb");
        analyzeFail("select percentile_approx('c',0.5) from tall group by tb");
        analyzeFail("select percentile_approx(1,'c') from tall group by tb");
        analyzeFail("select percentile_approx(1,1,'c') from tall group by tb");
        analyzeFail("select percentile_approx(1,1,0.5,tc) from tall group by tb");
        analyzeSuccess("select percentile_approx(1,1,tc) from tall group by tb");
        analyzeSuccess("select percentile_approx(1,5) from tall group by tb");
        analyzeSuccess("select percentile_approx(1,0.5,1047) from tall group by tb");
        analyzeSuccess("select percentile_disc(tj,0.5) from tall group by tb");
        analyzeSuccess("select percentile_cont(tj,0.5) from tall group by tb");
        analyzeSuccess("select percentile_cont(tj, cast(0.5 as double)) from tall group by tb");
        analyzeSuccess("select percentile_cont(1, 0.4);");
        analyzeSuccess("select percentile_cont(1, cast(0.4 as double));");
    }

    @Test
    public void testWindowFunnelFunction() {
        // For the argument `window_size`.
        analyzeFail("SELECT window_funnel(-1, ti, 0, [ta='a', ta='b']) FROM tall",
                "window argument must >= 0");
        analyzeFail("SELECT window_funnel('VARCHAR', ti, 0, [ta='a', ta='b']) FROM tall",
                "window argument must be numerical type");
        analyzeFail("SELECT window_funnel(tc, ti, 0, [ta='a', ta='b']) FROM tall",
                "window argument must be numerical type");

        // For the argument `mode`.
        analyzeFail("SELECT window_funnel(1, ti, -1, [ta='a', ta='b']) FROM tall",
                "mode argument's range must be [0-7]");
        analyzeFail("SELECT window_funnel(1, ti, 8, [ta='a', ta='b']) FROM tall",
                "mode argument's range must be [0-7]");
        analyzeFail("SELECT window_funnel(1, ti, 'VARCHAR', [ta='a', ta='b']) FROM tall",
                "mode argument must be numerical type");
        analyzeFail("SELECT window_funnel(1, ti, ta, [ta='a', ta='b']) FROM tall",
                "mode argument must be numerical type");

        // For the argument `time`.
        analyzeFail("SELECT window_funnel(1, '2022-01-01', 0, [ta='a', ta='b']) FROM tall",
                "time arg must be column");

        // For the argument `condition`.
        analyzeFail("SELECT window_funnel(1, ti, 0, ti) FROM tall",
                "No matching function with signature");

        // Successful statements.
        analyzeSuccess("SELECT window_funnel(0, ti, 0, [ta='a', ta='b']) FROM tall");
        analyzeSuccess("SELECT window_funnel(1, ti, 0, [ta='a', ta='b']) FROM tall");
        analyzeSuccess("SELECT window_funnel(1, ta, 0, [ta='a', ta='b']) FROM tall");
        analyzeSuccess("SELECT window_funnel(1, ta, 0, [true, true, false]) FROM tall");
    }
<<<<<<< HEAD
=======

    @Test
    public void testMinNMaxNFunction() {
        // Test MIN_N with valid parameters
        analyzeSuccess("select min_n(v1, 3) from t0");
        analyzeSuccess("select min_n(v1, 1) from t0");
        analyzeSuccess("select min_n(v1, 10000) from t0");
        analyzeSuccess("select max_n(v1, 3) from t0");
        analyzeSuccess("select max_n(v1, 1) from t0");
        analyzeSuccess("select max_n(v1, 10000) from t0");

        // Test MIN_N/MAX_N with invalid second parameter - missing parameter
        analyzeFail("select min_n(v1) from t0", "No matching function with signature");
        analyzeFail("select max_n(v1) from t0", "No matching function with signature");

        // Test MIN_N/MAX_N with invalid second parameter - not constant
        analyzeFail("select min_n(v1, v2) from t0",
                "The second parameter of min_n must be a constant positive integer");
        analyzeFail("select max_n(v1, v2) from t0",
                "The second parameter of max_n must be a constant positive integer");

        // Test MIN_N/MAX_N with invalid second parameter - zero or negative
        analyzeFail("select min_n(v1, 0) from t0",
                "The second parameter of min_n must be a constant positive integer");
        analyzeFail("select min_n(v1, -1) from t0",
                "The second parameter of min_n must be a constant positive integer");
        analyzeFail("select max_n(v1, 0) from t0",
                "The second parameter of max_n must be a constant positive integer");
        analyzeFail("select max_n(v1, -1) from t0",
                "The second parameter of max_n must be a constant positive integer");

        // Test MIN_N/MAX_N with invalid second parameter - exceeds maximum
        analyzeFail("select min_n(v1, 10001) from t0",
                "The second parameter of min_n cannot exceed 10000");
        analyzeFail("select max_n(v1, 10001) from t0",
                "The second parameter of max_n cannot exceed 10000");
    }

    @Test
    public void testGroupByAll() {
        // basic: non-agg columns auto-collected as group by keys
        analyzeSuccess("select v1, v2, sum(v3) from t0 group by all");
        analyzeSuccess("select v1, sum(v2) from t0 group by all");

        // only aggregate functions in select list — group by all yields empty group by (scalar agg)
        analyzeSuccess("select sum(v1), count(v2) from t0 group by all");

        // no aggregate functions — group by all collects all columns
        analyzeSuccess("select v1, v2, v3 from t0 group by all");

        // expression that contains aggregate: sum(v1)+1 should NOT be a group by key
        analyzeSuccess("select v1, sum(v1) + 1 from t0 group by all");

        // expression without aggregate: v1+v2 should be a group by key
        analyzeSuccess("select v1 + v2, sum(v3) from t0 group by all");

        // nested agg expression: count(*) is aggregate, should be excluded
        analyzeSuccess("select v1, v2, count(*) from t0 group by all");

        // multiple agg functions mixed with non-agg
        analyzeSuccess("select v1, sum(v2), avg(v3), count(*) from t0 group by all");

        // alias in select list — group by all should work with aliased expressions
        analyzeSuccess("select v1 as id, sum(v2) as total from t0 group by all");

        // having clause combined with group by all
        analyzeSuccess("select v1, sum(v2) from t0 group by all having sum(v2) > 0");

        // subquery in from clause
        analyzeSuccess("select a, sum(b) from (select v1 as a, v2 as b from t0) t group by all");

        // join with group by all
        analyzeSuccess("select t0.v1, t1.v4, sum(t0.v2) from t0 join t1 on t0.v1 = t1.v4 group by all");

        // group by all with order by
        analyzeSuccess("select v1, sum(v2) from t0 group by all order by v1");

        // group by all with limit
        analyzeSuccess("select v1, sum(v2) from t0 group by all limit 10");

        // group by all with where clause
        analyzeSuccess("select v1, sum(v2) from t0 where v3 > 0 group by all");

        // window function in select — window expr should NOT be a group by key
        analyzeFail("select v1, sum(v2) over(), sum(v3) from t0 group by all",
                "GROUP BY clause cannot contain window function");

        // group by all should reject window functions as group by keys
        analyzeFail("select v1, sum(v2) over() from t0 group by all",
                "GROUP BY clause cannot contain window function");

        // group by all with star projection should be supported
        analyzeSuccess("select *, sum(v1) from t0 group by all");
        analyzeSuccess("select * exclude(v3), sum(v1) from t0 group by all");
        analyzeSuccess("select *, sum(v1) from t0 group by all having sum(v1) > 0");

        // duplicate non-aggregate expressions should be deduplicated as group by keys
        analyzeSuccess("select v1, v1, sum(v2) from t0 group by all");
        analyzeSuccess("select v1 as a, v1 as b, sum(v2) from t0 group by all");

    }

    @Test
    public void testGroupByAllRegressionCases() {
        analyzeSuccess("select v1, sum(v2) + grouping(v1) from t0 group by all");
        analyzeSuccess("select grouping(v1), sum(v2) from t0 group by all");
        analyzeSuccess("select grouping(v1) from t0 group by all");
        analyzeSuccess("select *, sum(v1) from t0 group by all");
    }

    @Test
    public void testDistinctOverPercentile() {
        // count(distinct <PERCENTILE>) has no meaning and no rewrite (unlike count(distinct bitmap)
        // / count(distinct hll), which the optimizer rewrites to bitmap_union_count / hll
        // cardinality), so it used to reach the BE as a raw distinct aggregate and crash when the
        // PercentileColumn was down_cast to a BinaryColumn. It must be rejected up front.
        analyzeFail("select count(distinct percentile_hash(cast(1 as double)))",
                "DISTINCT aggregation is not supported for PERCENTILE type");
        analyzeFail("select count(distinct p1) from test_object",
                "DISTINCT aggregation is not supported for PERCENTILE type");
        // count(distinct bitmap) / count(distinct hll) stay supported -- only PERCENTILE is rejected.
        analyzeSuccess("select count(distinct b1) from test_object");
        analyzeSuccess("select count(distinct h1) from test_object");
    }

    @Test
    public void testArrayAggDistinctRejectsMetricValues() {
        for (String value : List.of("to_bitmap(v1)", "hll_hash(cast(v1 as varchar))",
                "percentile_hash(cast(v1 as double))")) {
            String error = "DISTINCT ARRAY_AGG is not supported for";
            analyzeFail("select array_agg(distinct " + value + ") from t0", error);
            analyzeFail("select array_agg(distinct " + value + " order by v2) from t0", error);
            analyzeFail("select array_agg(distinct " + value + "), array_agg(distinct " +
                    value + " order by v2) from t0", error);
            analyzeFail("select array_agg(distinct " + value + ") over (partition by v2) from t0", error);
            analyzeSuccess("select array_agg(" + value + ") from t0");
        }
        // These different singleton bitmaps collide in the native DISTINCT hash. They must never reach its
        // unsupported equality implementation, which would report one value in release builds or assert in debug.
        analyzeFail("select /*+set_var(new_planner_agg_stage=1) */ array_agg(distinct to_bitmap(x)) " +
                        "from (values (878205294), (325291348)) t(x)",
                "DISTINCT ARRAY_AGG is not supported for BITMAP type");
    }

    @Test
    public void testArrayAggDistinctRejectsNestedMetricValues() {
        for (String value : List.of("to_bitmap(v1)", "hll_hash(cast(v1 as varchar))",
                "percentile_hash(cast(v1 as double))")) {
            for (String nested : List.of("[" + value + "]", "named_struct('x', " + value + ")",
                    "map(1, " + value + ")", "named_struct('x', [map(1, " + value + ")])")) {
                String error = "DISTINCT ARRAY_AGG is not supported for";
                analyzeFail("select array_agg(distinct " + nested + ") from t0", error);
                analyzeFail("select array_agg(distinct " + nested + ") over (partition by v2) from t0", error);
                analyzeSuccess("select array_agg(" + nested + ") from t0");
            }
        }
    }

    @Test
    public void testMetricArrayCheckPreservesOtherDistinctPaths() {
        analyzeSuccess("select count(distinct b1), count(distinct h1) from test_object");
        analyzeSuccess("select count(distinct cast(v1 as variant)) from t0");
        analyzeSuccess("select group_concat(distinct cast(v1 as variant)) from t0");
        analyzeSuccess("select array_agg(distinct cast(v1 as variant)) from t0");
        analyzeSuccess("select array_agg(distinct cast(v1 as variant) order by v2) from t0");
        analyzeSuccess("select array_agg(distinct to_binary(cast(v1 as varchar))) from t0");
        analyzeSuccess("select array_agg(distinct curtime()) from t0");
    }

    @Test
    public void testDistinctOverGeo() {
        for (String constructor : List.of("ST_GeogFromText(%s)", "ST_GeomFromText(%s, 'EPSG:3857')")) {
            String geoTypeSql = constructor.startsWith("ST_Geog") ? "GEOGRAPHY" : "GEOMETRY('EPSG:3857')";
            String error = "DISTINCT aggregation is not supported for " + geoTypeSql + " type";
            String source = " from (select v1, v2, "
                    + String.format(constructor, "if(v1 IS NULL, NULL, 'POINT (1 2)')") + " g from t0) t";
            analyzeFail("select count(distinct v1, g)" + source, error);
            analyzeFail("select count(distinct v1, g, v2)" + source, error);
            analyzeFail("select 1" + source + " having count(distinct v1, g) > 0", error);
            analyzeFail("select count(*)" + source + " order by count(distinct v1, g)", error);
            analyzeFail("select count(distinct v1, g) over (partition by v2)" + source, error);
            analyzeFail("select count(distinct g) over (partition by v2)" + source,
                    "No matching function with signature: count(");
            analyzeFail("select 1" + source + " having count(distinct g) > 0",
                    "No matching function with signature: count(");
            analyzeFail("select array_agg(distinct g)" + source, error);
            for (String value : List.of("NULL", "'POINT EMPTY'", "'POINT (1 2)'")) {
                analyzeFail("select count(distinct 1, " + String.format(constructor, value) + ")", error);
            }
            analyzeSuccess("select count(distinct ST_AsText(g)), count(distinct ST_AsBinary(g))" + source);
        }
        analyzeSuccess("select count(distinct v1, v2) from t0");
        // Legacy one-argument ST_GeomFromText returns VARCHAR.
        analyzeSuccess("select count(distinct ST_GeomFromText('POINT (1 2)'))");
    }

    @Test
    public void testDistinctOverTypedNestedGeo() {
        for (String geoSql : List.of("ST_GeogFromText('POINT (1 2)')",
                "ST_GeomFromText('POINT (1 2)', 'EPSG:3857')")) {
            Type geo = ((QueryStatement) analyzeSuccess("select " + geoSql)).getQueryRelation()
                    .getRelationFields().getFieldByIndex(0).getType();
            String geoTypeSql = geoSql.startsWith("ST_Geog") ? "GEOGRAPHY" : "GEOMETRY('EPSG:3857')";
            for (Type type : List.of(geo, new ArrayType(geo), new MapType(VarcharType.VARCHAR, geo),
                    new StructType(List.of(geo)), new ArrayType(new StructType(List.of(geo))))) {
                SlotRef argument = new SlotRef(null, "g");
                argument.setType(type);
                FunctionCallExpr call = new FunctionCallExpr("count",
                        new FunctionParams(true, List.of(new IntLiteral(1), argument)));
                call.setFn(FunctionAnalyzer.getAnalyzedFunction(AnalyzeTestUtil.getConnectContext(), call,
                        new Type[] {call.getChild(0).getType(), type}));
                Assertions.assertNotNull(call.getFn());
                // Call the owning guard directly: SQL analysis rejects nested geo earlier via 7.0a.
                SemanticException error = Assertions.assertThrows(SemanticException.class,
                        () -> FunctionAnalyzer.analyze(call));
                String expectedPrefix = "DISTINCT aggregation is not supported for ";
                if (type.isGeoType()) {
                    expectedPrefix += geoTypeSql + " type";
                } else if (type.isArrayType() && ((ArrayType) type).getItemType().isGeoType()) {
                    expectedPrefix += "ARRAY<" + geoTypeSql + "> type";
                }
                Assertions.assertTrue(error.getMessage().contains(expectedPrefix), error.getMessage());
                Assertions.assertTrue(error.getMessage().contains(geoTypeSql), error.getMessage());
            }
        }
    }
>>>>>>> 32ca848 ([BugFix] Fix DISTINCT execution for split and multi-call aggregates (backport #86958) (#87092))
}
