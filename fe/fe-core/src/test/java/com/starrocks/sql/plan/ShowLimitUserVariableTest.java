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

import com.starrocks.common.AnalysisException;
import com.starrocks.qe.SetExecutor;
import com.starrocks.sql.analyzer.Analyzer;
import com.starrocks.sql.ast.SetStmt;
import com.starrocks.sql.ast.ShowLoadWarningsStmt;
import com.starrocks.sql.ast.ShowProfilelistStmt;
import com.starrocks.sql.ast.ShowRoutineLoadStmt;
import com.starrocks.sql.ast.ShowRunningQueriesStmt;
import com.starrocks.sql.ast.ShowStmt;
import com.starrocks.sql.ast.ShowStreamLoadStmt;
import com.starrocks.sql.ast.expression.LimitElement;
import com.starrocks.sql.ast.expression.UserVariableExpr;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

// RB-1074: a user variable in the LIMIT / OFFSET of a SHOW reached the executor unanalyzed and failed with a bare
// IllegalStateException ("Unknown error")
public class ShowLimitUserVariableTest extends PlanTestBase {

    private static void set(String sql) throws Exception {
        SetStmt stmt = (SetStmt) UtFrameUtils.parseStmtWithNewParser(sql, connectContext);
        new SetExecutor(connectContext, stmt).execute();
    }

    @Test
    public void testShowLimitUserVariable() throws Exception {
        set("set @show_limit = 2");
        set("set @show_offset = 1");
        String[] sqls = {
                "show databases limit @show_limit",
                "show engines limit @show_limit offset @show_offset",
                "show variables where variable_name like 'x%' limit @show_offset, @show_limit",
                "show tables from test limit @show_limit",
        };
        for (String sql : sqls) {
            ShowStmt stmt = (ShowStmt) UtFrameUtils.parseStmtWithNewParser(sql, connectContext);
            Assertions.assertEquals(2, stmt.getLimitElement().getLimit(), sql);
            long offset = sql.contains("offset") || sql.contains("@show_offset,") ? 1 : 0;
            Assertions.assertEquals(offset, stmt.getLimitElement().getOffset(), sql);
        }

        set("set @show_limit_str = 'a'");
        // UtFrameUtils reports the SemanticException as an AnalysisException
        AnalysisException e = Assertions.assertThrows(AnalysisException.class,
                () -> UtFrameUtils.parseStmtWithNewParser("show databases limit @show_limit_str", connectContext));
        assertContains(e.getMessage(), "LIMIT clause");
    }

    // SHOW ROUTINE LOAD / SHOW STREAM LOAD apply the limit through their FunctionalExprProvider, and SHOW LOAD
    // WARNINGS through getLimitNum()
    @Test
    public void testLoadShowLimitUserVariable() throws Exception {
        set("set @show_limit = 2");
        set("set @show_offset = 1");
        ShowRoutineLoadStmt routineLoad = (ShowRoutineLoadStmt) UtFrameUtils.parseStmtWithNewParser(
                "show routine load from test limit @show_offset, @show_limit", connectContext);
        Assertions.assertEquals(2, routineLoad.getFunctionalExprProvider(connectContext).getLimitCount());
        Assertions.assertEquals(1, routineLoad.getFunctionalExprProvider(connectContext).getSkipCount());

        ShowStreamLoadStmt streamLoad = (ShowStreamLoadStmt) UtFrameUtils.parseStmtWithNewParser(
                "show stream load from test limit @show_limit offset @show_offset", connectContext);
        Assertions.assertEquals(2, streamLoad.getFunctionalExprProvider(connectContext).getLimitCount());
        Assertions.assertEquals(1, streamLoad.getFunctionalExprProvider(connectContext).getSkipCount());

        ShowLoadWarningsStmt warnings = (ShowLoadWarningsStmt) UtFrameUtils.parseStmtWithNewParser(
                "show load warnings from test where label = 'abc' limit @show_limit", connectContext);
        Assertions.assertEquals(2, warnings.getLimitNum());
    }

    // SHOW PROFILELIST / SHOW RUNNING QUERIES apply the limit themselves through getLimit(); they used to read it
    // while parsing, before a user variable there had a value
    @Test
    public void testSelfLimitShowLimitUserVariable() throws Exception {
        set("set @show_limit = 2");
        ShowProfilelistStmt profilelist = (ShowProfilelistStmt) UtFrameUtils.parseStmtWithNewParser(
                "show profilelist limit @show_limit", connectContext);
        Assertions.assertEquals(2, profilelist.getLimit());
        ShowRunningQueriesStmt runningQueries = (ShowRunningQueriesStmt) UtFrameUtils.parseStmtWithNewParser(
                "show running queries limit @show_limit", connectContext);
        Assertions.assertEquals(2, runningQueries.getLimit());

        profilelist = (ShowProfilelistStmt) UtFrameUtils.parseStmtWithNewParser("show profilelist limit 3",
                connectContext);
        Assertions.assertEquals(3, profilelist.getLimit());
        runningQueries = (ShowRunningQueriesStmt) UtFrameUtils.parseStmtWithNewParser("show running queries",
                connectContext);
        Assertions.assertEquals(-1, runningQueries.getLimit());

        set("set @show_limit_str = 'a'");
        AnalysisException e = Assertions.assertThrows(AnalysisException.class,
                () -> UtFrameUtils.parseStmtWithNewParser("show profilelist limit @show_limit_str", connectContext));
        assertContains(e.getMessage(), "LIMIT clause");
        e = Assertions.assertThrows(AnalysisException.class,
                () -> UtFrameUtils.parseStmtWithNewParser("show running queries limit @show_limit_str",
                        connectContext));
        assertContains(e.getMessage(), "LIMIT clause");
    }

    // The parsed LIMIT is not replaced by the analyzed value: analyzing the same statement again reads the
    // variable again
    @Test
    public void testShowLimitUserVariableIsNotFrozenIntoAst() throws Exception {
        set("set @show_limit = 2");
        ShowStmt stmt = (ShowStmt) UtFrameUtils.parseStmtWithNewParser("show databases limit @show_limit",
                connectContext);
        LimitElement parsed = stmt.getLimitElement();
        Assertions.assertInstanceOf(UserVariableExpr.class, parsed.getLimitExpr());
        Assertions.assertEquals(2, parsed.getLimit());

        set("set @show_limit = 5");
        Analyzer.analyze(stmt, connectContext);
        Assertions.assertSame(parsed, stmt.getLimitElement());
        Assertions.assertInstanceOf(UserVariableExpr.class, stmt.getLimitElement().getLimitExpr());
        Assertions.assertEquals(5, stmt.getLimitElement().getLimit());
    }
}
