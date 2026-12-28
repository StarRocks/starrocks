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

package com.starrocks.sql.plan;

import com.starrocks.qe.SetExecutor;
import com.starrocks.sql.StatementPlanner;
import com.starrocks.sql.ast.PrepareStmt;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.SetStmt;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

// Every EXECUTE of a prepared statement plans the same statement again, as these tests do. It has to give the plan of
// the query with the value that the variable has now, not the one that PREPARE or an earlier EXECUTE has seen.
public class PreparedLimitUserVariableTest extends PlanTestBase {

    private static void setLimit(long value) throws Exception {
        SetStmt stmt = (SetStmt) UtFrameUtils.parseStmtWithNewParser("set @prepared_limit = " + value, connectContext);
        new SetExecutor(connectContext, stmt).execute();
    }

    private static StatementBase parse(String sql) {
        return SqlParser.parse(sql, connectContext.getSessionVariable()).get(0);
    }

    private static String plan(StatementBase stmt) {
        return StatementPlanner.plan(stmt, connectContext).getExplainString(TExplainLevel.NORMAL);
    }

    private static void assertPlansWithTheCurrentValue(String sql, long... values) throws Exception {
        setLimit(values[0]);
        StatementBase prepared = parse(sql);
        Set<String> plans = new HashSet<>();
        for (long value : values) {
            setLimit(value);
            String expected = plan(parse(sql));
            Assertions.assertEquals(expected, plan(prepared), "@prepared_limit = " + value);
            plans.add(expected);
        }
        // The values give different plans: otherwise, equal plans would prove nothing.
        Assertions.assertTrue(plans.size() > 1, sql);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "select v1 from t0 limit @prepared_limit",
            "select v1 from t0 order by v1 limit @prepared_limit",
            "select v1 from t0 order by v1 limit 2, @prepared_limit",
            "select distinct v1 from t0 order by v1 limit @prepared_limit",
            "select v1, count(*) from t0 group by v1 order by v1 limit @prepared_limit",
            "select count(*) from (select v1 from t0 order by v1 limit @prepared_limit) x",
            "with c as (select v1 from t0 order by v1 limit @prepared_limit) select count(*) from c",
            "select v1 from t0 where v1 in (select v4 from t1 order by v4 limit @prepared_limit)",
            "select v1 from t0 where v1 not in (select v4 from t1 order by v4 limit @prepared_limit)",
            "select v1 from t0 union all (select v4 from t1 order by v4 limit @prepared_limit)"})
    public void testLimit(String sql) throws Exception {
        assertPlansWithTheCurrentValue(sql, 1, 3, 2);
        // -1 is no limit. The plan without a limit drops the ORDER BY of a subquery, the next one needs it again.
        assertPlansWithTheCurrentValue(sql, -1, 3, -1, 2);
    }

    // With -1 the plan is the one of the query without a LIMIT, and not only because both are planned the same wrong way.
    // A correlated subquery cannot be planned at all with its ORDER BY.
    @ParameterizedTest
    @ValueSource(strings = {
            "select v1 from t0 order by v1%s",
            "select count(*) from (select v1 from t0 order by v1%s) x",
            "select v1 from t0 where v1 in (select v4 from t1 order by v4%s)",
            "select v1 from t0 where v1 in (select v4 from t1 where t1.v5 = t0.v2 order by v4%s)",
            "select v1 from t0 where exists (select 1 from t1 where t1.v4 = t0.v1 order by t1.v5%s)",
            "select v1 from t0 where v2 > (select max(v5) from t1 where t1.v4 = t0.v1 order by max(v5)%s)"})
    public void testNoLimit(String sql) throws Exception {
        setLimit(-1);
        String expected = plan(parse(String.format(sql, "")));
        StatementBase prepared = parse(String.format(sql, " limit @prepared_limit"));
        Assertions.assertEquals(expected, plan(prepared));
        Assertions.assertEquals(expected, plan(prepared));
    }

    @Test
    public void testOffset() throws Exception {
        assertPlansWithTheCurrentValue("select v1 from t0 order by v1 limit @prepared_limit, 2", 1, 3, 0, 2);
    }

    // The next analysis starts from the ORDER BY as it is written. An ordinal has to be an ordinal there again, not the
    // literal or the subquery that it stands for.
    @ParameterizedTest
    @ValueSource(strings = {
            "select 100 as c, v1 from t0 order by 1",
            "select * from (select 100 as c, v1 from t0 order by 1) x",
            "select * from (select 100 as c, v1 from t0 order by 1 limit @prepared_limit) x",
            "select * from (select (select max(v4) from t1) as m, v1 from t0 order by 1) x",
            "select v1, v2 from t0 order by all"})
    public void testOrderByAgain(String sql) throws Exception {
        setLimit(-1);
        StatementBase prepared = parse(sql);
        String expected = plan(parse(sql));
        Assertions.assertEquals(expected, plan(prepared));
        Assertions.assertEquals(expected, plan(prepared));
    }

    // The plan of a point query is kept for the next EXECUTE, when the variable may be a limit.
    @Test
    public void testNoPointQuery() throws Exception {
        setLimit(-1);
        String sql = "prepare p from select v1 from tprimary where pk = ?";
        Assertions.assertTrue(isPointQuery(sql));
        Assertions.assertFalse(isPointQuery(sql + " limit @prepared_limit"));
    }

    private static boolean isPointQuery(String sql) throws Exception {
        PrepareStmt stmt = (PrepareStmt) UtFrameUtils.parseStmtWithNewParser(sql, connectContext);
        return ((QueryStatement) stmt.assignValues(List.of(new IntLiteral(1)))).isPointQuery();
    }
}
