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

import com.starrocks.mysql.MysqlCommand;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.ast.PrepareStmt;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

public class TextProtocolPlaceholderTest {
    private static final String MSG = "? placeholders are only allowed in prepared statements";

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        AnalyzeTestUtil.init();
    }

    private static StatementBase analyze(String sql, MysqlCommand command) {
        ConnectContext ctx = AnalyzeTestUtil.getConnectContext();
        MysqlCommand old = ctx.getCommand();
        ctx.setCommand(command);
        try {
            StatementBase stmt = AnalyzeTestUtil.parseSql(sql);
            Analyzer.analyze(stmt, ctx);
            return stmt;
        } finally {
            ctx.setCommand(old);
        }
    }

    @Test
    public void testPlaceholderInTextProtocolQuery() {
        for (String sql : new String[] {
                "select ?",
                "select v1 from t0 where v1 = ?",
                "select exists (select v4 from t1 where v4 = ?) from t0"}) {
            SemanticException e = Assertions.assertThrows(SemanticException.class,
                    () -> analyze(sql, MysqlCommand.COM_QUERY), sql);
            Assertions.assertTrue(e.getMessage().contains(MSG), e.getMessage());
        }
        // a non-query keeps its own message
        SemanticException e = Assertions.assertThrows(SemanticException.class,
                () -> analyze("insert into t0 values (?, 1, 2)", MysqlCommand.COM_QUERY));
        Assertions.assertTrue(e.getMessage().contains("not supported in the prepared statement protocol"),
                e.getMessage());
    }

    @Test
    public void testPreparedStatements() {
        // PREPARE ... FROM over the text protocol
        StatementBase stmt = analyze("prepare s1 from 'select v1 from t0 where v1 = ?'", MysqlCommand.COM_QUERY);
        Assertions.assertEquals("s1", ((PrepareStmt) stmt).getName());
        // COM_STMT_PREPARE: ConnectProcessor names the statement with its id before it is analyzed
        StatementBase parsed = AnalyzeTestUtil.parseSql("select v1 from t0 where v1 = ?");
        ((PrepareStmt) parsed).setName("1");
        ConnectContext ctx = AnalyzeTestUtil.getConnectContext();
        MysqlCommand old = ctx.getCommand();
        ctx.setCommand(MysqlCommand.COM_STMT_PREPARE);
        try {
            Analyzer.analyze(parsed, ctx);
        } finally {
            ctx.setCommand(old);
        }
        // a query without placeholders is not a PrepareStmt
        analyze("select v1 from t0 where v1 = 1", MysqlCommand.COM_QUERY);
    }
}
