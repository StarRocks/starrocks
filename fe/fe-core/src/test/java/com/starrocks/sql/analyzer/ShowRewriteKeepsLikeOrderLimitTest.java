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

import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.ShowStmt;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeSuccess;

// A SHOW with a WHERE is answered by a SELECT on information_schema. That SELECT must keep the SHOW's LIKE pattern,
// ORDER BY and LIMIT as well, and a LIKE given together with a WHERE must not drop the WHERE.
public class ShowRewriteKeepsLikeOrderLimitTest {

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        AnalyzeTestUtil.init();
    }

    private static String convert(String sql) throws Exception {
        ShowStmt stmt = (ShowStmt) analyzeSuccess(sql);
        QueryStatement query = ShowStmtToSelectStmtConverter.toSelectStmt(stmt);
        Assertions.assertNotNull(query, sql);
        String converted = AstToStringBuilder.toString(query).replaceAll(" +", " ").trim();
        // the converted query must also analyze, e.g. ORDER BY on the SHOW's column name
        Analyzer.analyze(query, AnalyzeTestUtil.getConnectContext());
        return converted;
    }

    @Test
    public void testShowDatabasesLikeAndWhere() throws Exception {
        String sql = convert("show databases like 'te%' where `Database` = 'test'");
        Assertions.assertTrue(sql.contains("WHERE (information_schema.schemata.SCHEMA_NAME = 'test') " +
                "AND (information_schema.schemata.SCHEMA_NAME LIKE 'te%')"), sql);
        sql = convert("show schemas like 'te%' where `Database` = 'test'");
        Assertions.assertTrue(sql.contains("LIKE 'te%'"), sql);
    }

    @Test
    public void testShowTablesLikeAndWhere() throws Exception {
        String sql = convert("show tables from test like 't%' where Tables_in_test = 't0'");
        Assertions.assertTrue(sql.contains("information_schema.tables.TABLE_SCHEMA = 'test'"), sql);
        Assertions.assertTrue(sql.contains("information_schema.tables.TABLE_NAME = 't0'"), sql);
        Assertions.assertTrue(sql.contains("information_schema.tables.TABLE_NAME LIKE 't%'"), sql);
    }

    @Test
    public void testOtherRewrittenShowsKeepLike() throws Exception {
        String sql = convert("show columns from t0 like 'V%' where Field = 'v1'");
        Assertions.assertTrue(sql.contains("lower(information_schema.COLUMNS.COLUMN_NAME)) LIKE 'v%'"), sql);

        sql = convert("show table status from test like 't0' where Engine = 'OLAP'");
        Assertions.assertTrue(sql.contains("information_schema.tables.TABLE_NAME LIKE 't0'"), sql);

        sql = convert("show variables like 'sql_mode' where Value is not null");
        Assertions.assertTrue(sql.contains("information_schema.SESSION_VARIABLES.VARIABLE_NAME LIKE 'sql_mode'"), sql);
    }

    @Test
    public void testOrderByAndLimitReachTheQuery() throws Exception {
        String sql = convert("show databases where `Database` like 'te%' order by `Database` desc limit 1");
        Assertions.assertTrue(sql.endsWith("ORDER BY Database DESC LIMIT 1"), sql);

        sql = convert("show tables from test where Tables_in_test like 't%' " +
                "order by Tables_in_test desc limit 1, 2");
        Assertions.assertTrue(sql.endsWith("ORDER BY Tables_in_test DESC LIMIT 1, 2"), sql);

        sql = convert("show full columns from t0 where Field like 'v%' order by Field limit 2");
        Assertions.assertTrue(sql.endsWith("ORDER BY Field ASC LIMIT 2"), sql);

        sql = convert("show variables where Variable_name like 'sql%' order by Value, Variable_name desc");
        Assertions.assertTrue(sql.endsWith("ORDER BY Value ASC, Variable_name DESC"), sql);
    }

    @Test
    public void testNoClausesNoRewrite() throws Exception {
        ConnectContext ctx = AnalyzeTestUtil.getConnectContext();
        Assertions.assertNull(ShowStmtToSelectStmtConverter.toSelectStmt(
                (ShowStmt) UtFrameUtils.parseStmtWithNewParser("show databases like 'te%' order by `Database`", ctx)));
    }
}
