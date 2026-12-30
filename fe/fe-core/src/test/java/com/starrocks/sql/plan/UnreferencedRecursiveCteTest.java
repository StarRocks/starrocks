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
import com.starrocks.catalog.Database;
import com.starrocks.sql.analyzer.AnalyzerUtils;
import com.starrocks.sql.ast.AstRewriter;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.automv.qe.CollectAstVisitor;
import com.starrocks.sql.spm.SPMAstCheckVisitor;
import com.starrocks.sql.spm.SPMUpdateExprVisitor;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

/**
 * With enable_recursive_cte off, a self-referencing WITH RECURSIVE CTE that the main query does not use
 * still leaves a cycle in the analyzed AST (CTE -> recursive member -> the same CTE). DBCollector, used by
 * StmtExecutor to tell a statistics job, expanded that cycle until StackOverflowError ("Unknown error"), and so
 * did AstRewriter, the auto-MV CollectAstVisitor and the SPM visitors.
 */
public class UnreferencedRecursiveCteTest extends PlanTestBase {

    private static final String SQL = "with recursive cte1(n) as " +
            "(select 1 union all select n + 1 from cte1 where n < 3) select v1 from t0";

    @Test
    public void testCollectDatabasesOfUnreferencedRecursiveCte() throws Exception {
        Assertions.assertFalse(connectContext.getSessionVariable().isEnableRecursiveCTE());
        StatementBase stmt = UtFrameUtils.parseStmtWithNewParser(SQL, connectContext);
        Map<String, Database> dbs = AnalyzerUtils.collectAllDatabase(connectContext, stmt);
        Assertions.assertTrue(dbs.containsKey("test"), dbs.toString());
        Assertions.assertFalse(AnalyzerUtils.isStatisticsJob(connectContext, stmt));
    }

    // The other AST walkers that expand a CTE's query statement must stop at the recursive reference as well
    @Test
    public void testAstWalkersStopAtRecursiveReference() throws Exception {
        // the anchor reads a table: SPMAstCheckVisitor does not compare a SELECT without FROM
        String cte = "with recursive cte1(n) as (select v1 from t0 union all select n + 1 from cte1 where n < 3) ";
        List<String> sqls = List.of(cte + "select v1 from t0", cte + "select n from cte1");
        for (String sql : sqls) {
            QueryStatement stmt = (QueryStatement) UtFrameUtils.parseStmtWithNewParser(sql, connectContext);
            QueryStatement other = (QueryStatement) UtFrameUtils.parseStmtWithNewParser(sql, connectContext);
            Assertions.assertDoesNotThrow(() -> new AstRewriter<Void>().visit(stmt), sql);
            Assertions.assertDoesNotThrow(() -> new SPMUpdateExprVisitor<Void>().visit(stmt), sql);
            Assertions.assertDoesNotThrow(() -> new SPMAstCheckVisitor().check(stmt, other), sql);
            Assertions.assertDoesNotThrow(() -> CollectAstVisitor.collectTableNames(stmt, connectContext), sql);
        }
    }

    @Test
    public void testPlanUnreferencedRecursiveCte() throws Exception {
        String plan = getFragmentPlan(SQL);
        assertContains(plan, "TABLE: t0");
    }
}
