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

package com.starrocks.connector.parser.druid;

import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.formatter.AST2SQLVisitor;
import com.starrocks.sql.formatter.FormatOptions;
import com.starrocks.sql.parser.ParsingException;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;

/**
 * Druid SQL syntax compatibility tests.
 *
 * <p>Every case asserts the StarRocks SQL rendered from the parsed statement, so a failing test shows
 * both the accepted Druid input and the SQL StarRocks eventually executes. The rendered SQL is also
 * parsed back with the StarRocks dialect to make sure it is valid StarRocks SQL.
 */
public class DruidSqlParserTest {
    private static ConnectContext ctx;
    private static String originalDialect;

    @BeforeAll
    public static void beforeAll() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        ctx = UtFrameUtils.createDefaultCtx();
        originalDialect = ctx.getSessionVariable().getSqlDialect();
        ctx.getSessionVariable().setSqlDialect("druid");
    }

    @AfterAll
    public static void afterAll() {
        ctx.getSessionVariable().setSqlDialect(originalDialect);
    }

    private static String getSRSQL(String sql) {
        List<StatementBase> statements = SqlParser.parse(sql, ctx.getSessionVariable());
        Assertions.assertEquals(1, statements.size());
        return AST2SQLVisitor.withOptions(FormatOptions.allEnable()
                        .setColumnSimplifyTableName(false)
                        .setEnableDigest(false)
                        .setEnableNewLine(false))
                .visit(statements.get(0)).trim();
    }

    private static String normalize(String sql) {
        return sql.replaceAll("\\s+", " ").trim();
    }

    private static void assertRewrite(String druidSQL, String expectedStarRocksSQL) {
        String starRocksSQL = getSRSQL(druidSQL);
        // The SQL printer may leave runs of spaces (for example before LIMIT); compare on normalized text.
        Assertions.assertEquals(normalize(expectedStarRocksSQL), normalize(starRocksSQL));
        // The rewritten SQL must be accepted by the StarRocks dialect.
        ctx.getSessionVariable().setSqlDialect("StarRocks");
        try {
            SqlParser.parse(starRocksSQL, ctx.getSessionVariable());
        } finally {
            ctx.getSessionVariable().setSqlDialect("druid");
        }
    }

    @Test
    public void testSimpleQuery() {
        assertRewrite("select a from t1", "SELECT `a` FROM `t1`");
        assertRewrite("select \"a\" from \"t1\"", "SELECT `a` FROM `t1`");
        assertRewrite("select 1", "SELECT 1 AS `EXPR$0`");
    }

    @Test
    public void testQuotedIdentifiersAndLiterals() {
        assertRewrite("select \"select\", \"from\" from \"t1\"", "SELECT `select`, `from` FROM `t1`");
        assertRewrite("select 'x' from \"t1\"", "SELECT 'x' AS `EXPR$0` FROM `t1`");
    }

    @Test
    public void testWhereGroupByAddsImplicitOrderBy() {
        assertRewrite("select a from t1 where a > 1 group by a",
                "SELECT `a` FROM `t1` WHERE `a` > 1 GROUP BY `a` ORDER BY `a` ASC NULLS FIRST");
    }

    @Test
    public void testLimitRewrite() {
        assertRewrite("select a from t1 order by a limit 5, 10",
                "SELECT `a` FROM `t1` ORDER BY `a` ASC NULLS FIRST LIMIT 5, 10");
        assertRewrite("select a from t1 limit 10 offset 5", "SELECT `a` FROM `t1` LIMIT 5, 10");
    }

    @Test
    public void testFloorToMinute() {
        assertRewrite("select floor(__time to MINUTE) as __time from t1",
                "SELECT date_format(time_slice(`__time`, INTERVAL 1 minute, floor), "
                        + "'%Y-%m-%dT%H:%i:%s.000+08:00') AS `__time` FROM `t1`");
    }

    @Test
    public void testGranularityKeyword() {
        assertRewrite("select floor(__time to FIVE_MINUTE) as __time from t1",
                "SELECT date_format(time_slice(`__time`, INTERVAL 5 minute, floor), "
                        + "'%Y-%m-%dT%H:%i:%s.000+08:00') AS `__time` FROM `t1`");
    }

    @Test
    public void testTimeColumnRewrite() {
        assertRewrite("select __time from t1",
                "SELECT date_format(`__time`, '%Y-%m-%dT%H:%i:%s.000+08:00') AS `__time` FROM `t1`");
    }

    @Test
    public void testTimeFunctions() {
        assertRewrite("select time_extract(__time, 'HOUR') from t1",
                "SELECT date_format(`__time`, '%k') AS `EXPR$0` FROM `t1`");
        assertRewrite("select time_parse(a, 'yyyy-MM-dd') from t1", "SELECT `a` FROM `t1`");
        assertRewrite("select timestampdiff(MINUTE, a, b) from t1",
                "SELECT timestampdiff(MINUTE, `a`, `b`) AS `EXPR$0` FROM `t1`");
    }

    @Test
    public void testAggregations() {
        assertRewrite("select accurate_cardinality(a) from t1",
                "SELECT count(DISTINCT `a`) AS `EXPR$0` FROM `t1`");
        assertRewrite("select approx_quantile(x, 0.5) from t1",
                "SELECT percentile_approx(`x`, 0.5) AS `EXPR$0` FROM `t1`");
        assertRewrite("select approx_count_distinct(x) from t1",
                "SELECT approx_count_distinct(`x`) AS `EXPR$0` FROM `t1`");
    }

    @Test
    public void testFilterClause() {
        assertRewrite("select sum(x) filter (where y > 1) from t1",
                "SELECT sum(CASE WHEN (`y` > 1) THEN `x` ELSE 0 END) AS `EXPR$0` FROM `t1`");
    }

    @Test
    public void testFunctions() {
        assertRewrite("select strpos(a, 'b') from t1", "SELECT strpos(`a`, 'b') AS `EXPR$0` FROM `t1`");
    }

    @Test
    public void testUnionAndSubquery() {
        assertRewrite("select a from t1 union all select b from t2",
                "SELECT `a` FROM `t1` UNION ALL SELECT `b` FROM `t2`");
        assertRewrite("select a from (select a from t1) x",
                "SELECT `a` FROM (SELECT `a` FROM `t1`) `x`");
        assertRewrite("select a from t1 where a in (select b from t2)",
                "SELECT `a` FROM `t1` WHERE `a` IN (((SELECT `b` FROM `t2`)))");
    }

    @Test
    public void testComplexQuery() {
        assertRewrite("select sum(\"count\") as y, floor(__time to MINUTE) as __time from \"t1\" "
                        + "where __time >= TIMESTAMP '2025-08-25 14:03:00' group by floor(__time to MINUTE)",
                "SELECT sum(`count`) AS `y`, date_format(time_slice(`__time`, INTERVAL 1 minute, floor), "
                        + "'%Y-%m-%dT%H:%i:%s.000+08:00') AS `__time` FROM `t1` "
                        + "WHERE `__time` >= '2025-08-25 14:03:00' "
                        + "GROUP BY date_format(time_slice(`__time`, INTERVAL 1 minute, floor), "
                        + "'%Y-%m-%dT%H:%i:%s.000+08:00') "
                        + "ORDER BY date_format(time_slice(`__time`, INTERVAL 1 minute, floor), "
                        + "'%Y-%m-%dT%H:%i:%s.000+08:00') ASC NULLS FIRST");
    }

    @Test
    public void testMultiStatementNotSupported() {
        Assertions.assertThrows(ParsingException.class,
                () -> SqlParser.parse("select 1; select 2", ctx.getSessionVariable()));
    }

    @Test
    public void testDdlNotSupported() {
        Assertions.assertThrows(ParsingException.class,
                () -> SqlParser.parse("create table t1 (a int)", ctx.getSessionVariable()));
    }
}
