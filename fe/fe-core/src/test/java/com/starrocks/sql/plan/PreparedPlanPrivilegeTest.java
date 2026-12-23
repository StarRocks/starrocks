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

import com.starrocks.authorization.AccessController;
import com.starrocks.authorization.AccessDeniedException;
import com.starrocks.authorization.ExternalAccessController;
import com.starrocks.authorization.PrivilegeType;
import com.starrocks.catalog.InternalCatalog;
import com.starrocks.catalog.TableName;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.PrepareStmtContext;
import com.starrocks.sql.PrepareStmtPlanner;
import com.starrocks.sql.analyzer.Analyzer;
import com.starrocks.sql.analyzer.Authorizer;
import com.starrocks.sql.ast.ExecuteStmt;
import com.starrocks.sql.ast.PrepareStmt;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.FloatLiteral;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

// An EXECUTE that reuses the cached plan does not go through StatementPlanner, which is where a query is authorized.
public class PreparedPlanPrivilegeTest extends PlanTestBase {
    private static final String NAME = "point_query";
    private static final Expr ONE = new IntLiteral(1, IntegerType.BIGINT);

    private boolean oldEnablePrepare;
    private PrepareStmt stmt;
    private PrepareStmtContext prepared;

    @BeforeEach
    public void prepare() throws Exception {
        oldEnablePrepare = connectContext.getSessionVariable().isEnablePrepareStmt();
        connectContext.getSessionVariable().setEnablePrepareStmt(true);
        stmt = (PrepareStmt) UtFrameUtils.parseStmtWithNewParser(
                "prepare " + NAME + " from select v1 from tprimary where pk = ?", connectContext);
        prepared = new PrepareStmtContext(stmt, connectContext, null);
        connectContext.putPreparedStmt(NAME, prepared);
    }

    @AfterEach
    public void restore() {
        connectContext.getSessionVariable().setEnablePrepareStmt(oldEnablePrepare);
    }

    @Test
    public void testCachedPlanIsNotServedWithoutThePrivilege() throws Exception {
        UserIdentity reader = new UserIdentity("point_query_reader", "%");
        String grant = "grant select on table test.tprimary to user point_query_reader";
        starRocksAssert.ddl("create user point_query_reader");
        try {
            starRocksAssert.ddl(grant);
            ExecPlan cached = executeAs(reader);
            Assertions.assertTrue(prepared.isCached());
            assertReuses(cached, executeAs(reader));

            starRocksAssert.ddl("revoke select on table test.tprimary from user point_query_reader");
            assertAccessDenied(() -> executeAs(reader));
            // the same connection can go on as someone else, as EXECUTE AS does
            assertReuses(cached, executeAs(UserIdentity.ROOT));
            assertAccessDenied(() -> executeAs(reader));

            starRocksAssert.ddl(grant);
            assertReuses(cached, executeAs(reader));
        } finally {
            starRocksAssert.ddl("drop user point_query_reader");
        }
    }

    // Ranger authorizes the columns that a query reads, which takes an optimizer pass over the statement.
    @Test
    public void testCachedPlanIsNotServedWithoutTheColumnPrivilege() {
        Set<String> denied = new HashSet<>();
        String catalog = InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME;
        AccessController oldController = Authorizer.getInstance().getAccessControlOrDefault(catalog);
        Authorizer.getInstance().setAccessControl(catalog, new ExternalAccessController() {
            @Override
            public void checkColumnAction(ConnectContext context, TableName tableName, String column,
                                          PrivilegeType privilegeType) throws AccessDeniedException {
                if (denied.contains(column)) {
                    throw new AccessDeniedException();
                }
            }
        });
        try {
            ExecPlan cached = execute(ONE);
            Assertions.assertTrue(prepared.isCached());
            assertReuses(cached, execute(ONE));

            denied.add("v1");
            assertAccessDenied(() -> execute(ONE));
            // a parameter that the cached plan cannot take is planned from the start
            assertAccessDenied(() -> execute(new FloatLiteral(1.0, FloatType.DOUBLE)));
        } finally {
            Authorizer.getInstance().setAccessControl(catalog, oldController);
        }
    }

    private ExecPlan executeAs(UserIdentity user) throws Exception {
        UserIdentity oldUser = connectContext.getCurrentUserIdentity();
        Set<Long> oldRoles = connectContext.getCurrentRoleIds();
        connectContext.setCurrentUserIdentity(user);
        connectContext.setCurrentRoleIds(user);
        try {
            return execute(ONE);
        } finally {
            connectContext.setCurrentUserIdentity(oldUser);
            connectContext.setCurrentRoleIds(oldRoles);
        }
    }

    private ExecPlan execute(Expr key) {
        connectContext.setQueryId(UUIDUtil.genUUID());
        connectContext.setExecutionId(UUIDUtil.toTUniqueId(connectContext.getQueryId()));
        connectContext.setThreadLocalInfo();
        ExecuteStmt executeStmt = new ExecuteStmt(NAME, List.of(key));
        Analyzer.analyze(executeStmt, connectContext);
        return PrepareStmtPlanner.plan(executeStmt, stmt.assignValues(executeStmt.getParamsExpr()), connectContext);
    }

    private static void assertReuses(ExecPlan cached, ExecPlan plan) {
        Assertions.assertSame(cached.getPhysicalPlan(), plan.getPhysicalPlan());
    }

    private static void assertAccessDenied(Executable execution) {
        Exception e = Assertions.assertThrows(Exception.class, execution);
        Assertions.assertTrue(e.getMessage().contains("Access denied"), e.getMessage());
    }
}
