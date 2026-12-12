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
package com.starrocks.common.util;

import com.starrocks.qe.SqlModeHelper;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.parser.SqlParser;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class SqlUtilsTest {

    @Test
    public void testEscapeSqlString() {
        // Exact escaped body: backslash escaped first, then single quote doubled.
        Assertions.assertEquals("a''b", SqlUtils.escapeSqlString("a'b"));
        Assertions.assertEquals("a\\\\b", SqlUtils.escapeSqlString("a\\b"));
        Assertions.assertEquals("a\\\\''b", SqlUtils.escapeSqlString("a\\'b"));
        Assertions.assertEquals("plain", SqlUtils.escapeSqlString("plain"));
        Assertions.assertEquals("", SqlUtils.escapeSqlString(""));
        Assertions.assertThrows(NullPointerException.class, () -> SqlUtils.escapeSqlString(null));
    }

    @Test
    public void testEscapeSqlStringRoundTrips() {
        // The security property: whatever the input, embedding escapeSqlString(input) inside a
        // single-quoted literal must parse back to exactly input - i.e. the value can never break
        // out of the literal. Doubling quotes alone would fail the backslash cases below.
        String[] payloads = {
                "t1' OR '1'='1",
                "q1' UNION SELECT 1 -- ",
                "x\\",                       // trailing backslash - the escapeSql bypass
                "x\\' OR 1=1 -- ",
                "a'b\\c'd",
                "'; DROP TABLE x; --",
                "no_special_chars",
        };
        for (String payload : payloads) {
            String literal = "'" + SqlUtils.escapeSqlString(payload) + "'";
            Assertions.assertEquals(payload, parseStringLiteralValue(literal),
                    "value escaped into a SQL literal must round-trip unchanged: " + payload);
        }
    }

    private static String parseStringLiteralValue(String singleQuotedLiteral) {
        StatementBase stmt =
                SqlParser.parseSingleStatement("select " + singleQuotedLiteral, SqlModeHelper.MODE_DEFAULT);
        SelectRelation select = (SelectRelation) ((QueryStatement) stmt).getQueryRelation();
        Expr expr = select.getSelectList().getItems().get(0).getExpr();
        return ((StringLiteral) expr).getStringValue();
    }

    @Test
    public void testIsPreQuerySQL() {
        Assertions.assertTrue(SqlUtils.isPreQuerySQL(
                SqlParser.parseSingleStatement("select @@query_timeout", SqlModeHelper.MODE_DEFAULT)));

        Assertions.assertTrue(SqlUtils.isPreQuerySQL(
                SqlParser.parseSingleStatement("SET NAMES utf8mb4", SqlModeHelper.MODE_DEFAULT)));

        Assertions.assertTrue(SqlUtils.isPreQuerySQL(
                SqlParser.parseSingleStatement("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
                        SqlModeHelper.MODE_DEFAULT)));

        Assertions.assertFalse(SqlUtils.isPreQuerySQL(
                SqlParser.parseSingleStatement("SET password = 'xxx'", SqlModeHelper.MODE_DEFAULT)));

        Assertions.assertFalse(SqlUtils.isPreQuerySQL(
                SqlParser.parseSingleStatement("SET @ a = 1", SqlModeHelper.MODE_DEFAULT)));

        Assertions.assertFalse(SqlUtils.isPreQuerySQL(
                SqlParser.parseSingleStatement("SET property for 'root' \"max_user_connections\"=\"1000\"",
                        SqlModeHelper.MODE_DEFAULT)));

        Assertions.assertTrue(SqlUtils.isPreQuerySQL(
                SqlParser.parseSingleStatement("set query_timeout=600", SqlModeHelper.MODE_DEFAULT)));

        Assertions.assertFalse(SqlUtils.isPreQuerySQL(
                SqlParser.parseSingleStatement("select sleep(10)", SqlModeHelper.MODE_DEFAULT)));

        Assertions.assertTrue(SqlUtils.isPreQuerySQL(
                SqlParser.parseSingleStatement("select connection_id()", SqlModeHelper.MODE_DEFAULT)));

        Assertions.assertTrue(SqlUtils.isPreQuerySQL(
                SqlParser.parseSingleStatement("select session_id()", SqlModeHelper.MODE_DEFAULT)));
    }

    @Test
    public void testIsInformationQuery() {
        Assertions.assertTrue(SqlUtils.isInformationQuery(
                SqlParser.parseSingleStatement("select * from information_schema.tables",
                        SqlModeHelper.MODE_DEFAULT)));

        Assertions.assertFalse(SqlUtils.isInformationQuery(
                SqlParser.parseSingleStatement("select * from test_db.test_tbl",
                        SqlModeHelper.MODE_DEFAULT)));
    }
}
