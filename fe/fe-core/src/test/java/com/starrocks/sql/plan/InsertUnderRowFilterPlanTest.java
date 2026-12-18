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

import com.starrocks.authorization.SecurityPolicyRewriteRule;
import com.starrocks.catalog.TableName;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.connector.iceberg.MockIcebergMetadata;
import com.starrocks.sql.StatementPlanner;
import com.starrocks.sql.analyzer.Authorizer;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.optimizer.dump.QueryDumpInfo;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.thrift.TExplainLevel;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Map;

/**
 * An INSERT under a row access policy writes only rows its user may see (DmlTargetPolicyCheck): the plan checks
 * every row it writes, as stored, against the policy.
 */
public class InsertUnderRowFilterPlanTest extends PlanTestBase {

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        ConnectorPlanTestBase.mockCatalog(connectContext, MockIcebergMetadata.MOCKED_ICEBERG_CATALOG_NAME);
    }

    private static Expr expr(String sql) {
        return SqlParser.parseSqlToExpr(sql, connectContext.getSessionVariable().getSqlMode());
    }

    /** The plan of `sql` with rowFilter on every table named `table`; marked as a client's statement or not. */
    private static String plan(String sql, String table, Expr rowFilter, boolean marked) throws Exception {
        connectContext.setQueryId(UUIDUtil.genUUID());
        connectContext.setExecutionId(UUIDUtil.toTUniqueId(connectContext.getQueryId()));
        connectContext.setDumpInfo(new QueryDumpInfo(connectContext));
        try (MockedStatic<Authorizer> authorizer = Mockito.mockStatic(Authorizer.class, Mockito.CALLS_REAL_METHODS)) {
            authorizer.when(() -> Authorizer.getRowAccessPolicy(Mockito.any(),
                    Mockito.argThat((TableName t) -> t != null && table.equals(t.getTbl())))).thenReturn(rowFilter);
            authorizer.when(() -> Authorizer.getColumnMaskingPolicy(Mockito.any(), Mockito.any(), Mockito.any()))
                    .thenReturn(Map.of());
            StatementBase statement = SqlParser.parse(sql, connectContext.getSessionVariable()).get(0);
            if (marked) {
                SecurityPolicyRewriteRule.markRelationsForRewrite(statement);
            }
            return StatementPlanner.plan(statement, connectContext).getExplainString(TExplainLevel.NORMAL);
        }
    }

    @Test
    public void everyRowWrittenIsCheckedAgainstTheRowFilter() throws Exception {
        String olap = plan("INSERT INTO t0 SELECT v4, v5, v6 FROM t1", "t0", expr("v2 = 1"), true);
        String iceberg = plan("INSERT INTO iceberg0.unpartitioned_db.t0_v2 (id, data) VALUES (1, 'a')", "t0_v2",
                expr("id = 1"), true);

        Assertions.assertTrue(olap.contains("assert_true(coalesce("), olap);
        Assertions.assertTrue(olap.contains("'Access denied; a row written into test.t0"), olap);
        Assertions.assertTrue(iceberg.contains("assert_true(coalesce("), iceberg);
    }

    @Test
    public void aColumnTheInsertLeavesOutIsCheckedWithItsDefault() throws Exception {
        // v2 gets its default, NULL: the filter evaluates to NULL and the row is refused, as in Trino. The
        // optimizer folds the check to a constant, still evaluated when the row is written.
        String plan = plan("INSERT INTO t0 (v1) VALUES (1)", "t0", expr("v2 = 1"), true);

        Assertions.assertTrue(plan.contains("assert_true(FALSE, 'Access denied; a row written into"), plan);
    }

    @Test
    public void withoutAPolicyOrFromTheFeItselfNothingIsChecked() throws Exception {
        String none = plan("INSERT INTO t0 SELECT v4, v5, v6 FROM t1", "t0", null, true);
        String internal = plan("INSERT INTO t0 SELECT v4, v5, v6 FROM t1", "t0", expr("v2 = 1"), false);

        Assertions.assertFalse(none.contains("assert_true"), none);
        Assertions.assertFalse(internal.contains("assert_true"), internal);
    }

    @Test
    public void aLambdaInThePolicyKeepsItsOwnArguments() throws Exception {
        // x is the lambda's argument, not a column of t0.
        String own = plan("INSERT INTO t0 SELECT v4, v5, v6 FROM t1", "t0",
                expr("any_match(x -> x = v1, [1, 2])"), true);
        // Here the argument is named v2, as a column of t0: in the lambda, v2 is the argument, the element of [v1].
        String shadowing = plan("INSERT INTO t0 SELECT v4, v5, v6 FROM t1", "t0",
                expr("any_match(v2 -> v2 = 1, [v1])"), true);

        // v1 is written from t1.v4, slot 1; t0.v2 from t1.v5, slot 2.
        Assertions.assertTrue(own.contains("assert_true(coalesce(any_match(array_map(<slot 4> -> "
                + "CAST(<slot 4> AS BIGINT) = 1: v4, [1,2]))"), own);
        Assertions.assertTrue(shadowing.contains("assert_true(coalesce(any_match(array_map(<slot 4> -> "
                + "<slot 4> = 1, [1: v4]))"), shadowing);
        Assertions.assertFalse(shadowing.contains("2: v5 = 1"), shadowing);
    }
}
