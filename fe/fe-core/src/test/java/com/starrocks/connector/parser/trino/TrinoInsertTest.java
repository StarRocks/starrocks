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

package com.starrocks.connector.parser.trino;

import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.StatementBase;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class TrinoInsertTest extends TrinoTestBase {
    @BeforeAll
    public static void beforeClass() throws Exception {
        TrinoTestBase.beforeClass();
    }

    @BeforeEach
    public void setUp() {
        connectContext.getSessionVariable().setSqlDialect("trino");
    }

    @Test
    public void testInsertTrinoDialect() throws Exception {
        String insertSql = "insert into t3 select doy(date '2022-03-06')";
        assertPlanContains(insertSql, "dayofyear('2022-03-06 00:00:00')");

        connectContext.getSessionVariable().setSqlDialect("starrocks");
        analyzeFail(insertSql, "No matching function with signature: doy(date)");
    }

    @Test
    public void testInsertValues() throws Exception {
        String sql = "insert into t0(v1) values (1)";
        assertPlanContains(sql, "Project\n" +
                "  |  <slot 1> : 1: column_0\n" +
                "  |  <slot 2> : NULL\n" +
                "  |  <slot 3> : NULL");

        sql = "insert into t0(v1, v2) values (1, 2)";
        assertPlanContains(sql, "Project\n" +
                "  |  <slot 1> : 1: column_0\n" +
                "  |  <slot 2> : 2: column_1\n" +
                "  |  <slot 3> : NULL");

        sql = "insert into t0 values (1, 2, 3)";
        assertPlanContains(sql, "constant exprs: \n" +
                "         1 | 2 | 3");

        sql = "insert into t3(day) values (20220306)";
        assertPlanContains(sql, "0:UNION\n" +
                "     constant exprs: \n" +
                "         20220306");

        sql = "insert into t3 values (20220306)";
        assertPlanContains(sql, "0:UNION\n" +
                "     constant exprs: \n" +
                "         20220306");
    }

    @Test
    public void testInsertKeepsGeneratedColumnDivisionOfItsDefiningDialect() throws Exception {
        connectContext.getSessionVariable().setSqlDialect("starrocks");
        starRocksAssert.withTable("CREATE TABLE t_generated_divide (k BIGINT, a BIGINT, b BIGINT, " +
                "q DOUBLE AS (a / b)) DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 " +
                "PROPERTIES ('replication_num' = '1')");
        connectContext.getSessionVariable().setSqlDialect("trino");

        // The column was defined with StarRocks division, so a Trino session must not store a truncated quotient
        String plan = getFragmentPlan("insert into t_generated_divide(k, a, b) select v1, v2, v3 from t0");
        Assertions.assertTrue(plan.contains(" AS DOUBLE) / CAST("), plan);
        Assertions.assertFalse(plan.contains(" DIV "), plan);
    }

    @Test
    public void testExplainInsert() throws Exception {
        String sql = "explain insert into t0 select * from t1";
        StatementBase statement = analyzeSuccess(sql);
        Assertions.assertInstanceOf(InsertStmt.class, statement);
        Assertions.assertTrue(statement.isExplain());
        assertPlanContains(sql, "OLAP TABLE SINK");
    }

    @Test
    public void testExplainAnalyzeInsert() throws Exception {
        String sql = "explain analyze insert into t0 select * from t1";
        StatementBase statement = analyzeSuccess(sql);
        Assertions.assertInstanceOf(InsertStmt.class, statement);
        Assertions.assertTrue(statement.isExplainAnalyze());
        assertPlanContains(sql, "OLAP TABLE SINK");
    }
}
