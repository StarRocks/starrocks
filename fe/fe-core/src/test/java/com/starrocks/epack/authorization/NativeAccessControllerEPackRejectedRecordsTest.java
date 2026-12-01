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

package com.starrocks.epack.authorization;

import com.starrocks.authorization.AccessController;
import com.starrocks.authorization.AuthorizationMgr;
import com.starrocks.authorization.SecurityPolicyRewriteRule;
import com.starrocks.catalog.InternalCatalog;
import com.starrocks.catalog.TableName;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.common.FeConstants;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.load.rejected.RejectedRecordsTable;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.StatementPlanner;
import com.starrocks.sql.analyzer.Authorizer;
import com.starrocks.sql.ast.CreateUserStmt;
import com.starrocks.sql.ast.GrantPrivilegeStmt;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.expression.BoolLiteral;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * The enterprise access controller overrides the row access policy lookup for user-defined policies. It must keep
 * the built-in policy of {@code _statistics_.rejected_records}: a user holding SELECT on the system table sees only
 * the rejected rows of the tables they can SELECT.
 */
public class NativeAccessControllerEPackRejectedRecordsTest {

    private static final TableName REJECTED_RECORDS = new TableName(InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME,
            RejectedRecordsTable.DATABASE_NAME, RejectedRecordsTable.TABLE_NAME);
    private static final String QUERY = "select * from _statistics_.rejected_records";

    private static ConnectContext ctx;
    private static UserIdentity reader;
    private static UserIdentity nobody;
    // What a user gets when no policy applies: root's plan of QUERY.
    private static String unrestrictedPlan;

    @BeforeAll
    public static void setUp() throws Exception {
        ctx = UtFrameUtils.initCtxForNewPrivilege(UserIdentity.ROOT);
        UtFrameUtils.createMinStarRocksCluster();
        // The system table has no partition until a rejected row is synced, and the planner replaces a scan of no
        // partition, its predicates included, by an EMPTYSET. Keep the scan so that the plans below show the policy.
        FeConstants.enablePruneEmptyOutputScan = false;
        StarRocksAssert starRocksAssert = new StarRocksAssert(ctx);
        if (!starRocksAssert.databaseExist(RejectedRecordsTable.DATABASE_NAME)) {
            starRocksAssert.withDatabaseWithoutAnalyze(RejectedRecordsTable.DATABASE_NAME);
        }
        starRocksAssert.withTable(RejectedRecordsTable.CREATE_TABLE);
        starRocksAssert.withDatabase("rr_db");
        String columns = "(k int) duplicate key(k) distributed by hash(k) buckets 1 properties('replication_num' = '1')";
        starRocksAssert.withTable("create table rr_db.visible_tbl " + columns);
        starRocksAssert.withTable("create table rr_db.hidden_tbl " + columns);

        GlobalStateMgr globalStateMgr = ctx.getGlobalStateMgr();
        AuthorizationMgr authorizationMgr = globalStateMgr.getAuthorizationMgr();
        for (String user : new String[] {"rr_reader", "rr_nobody"}) {
            CreateUserStmt createUserStmt =
                    (CreateUserStmt) UtFrameUtils.parseStmtWithNewParser("create user " + user, ctx);
            globalStateMgr.getAuthenticationMgr().createUser(createUserStmt);
            authorizationMgr.grant((GrantPrivilegeStmt) UtFrameUtils.parseStmtWithNewParser(
                    "grant select on _statistics_.rejected_records to " + user, ctx));
        }
        authorizationMgr.grant((GrantPrivilegeStmt) UtFrameUtils.parseStmtWithNewParser(
                "grant select on rr_db.visible_tbl to rr_reader", ctx));
        reader = UserIdentity.createAnalyzedUserIdentWithIp("rr_reader", "%");
        nobody = UserIdentity.createAnalyzedUserIdentWithIp("rr_nobody", "%");
        actAs(UserIdentity.ROOT);
        unrestrictedPlan = planAsClient(QUERY);
    }

    @AfterEach
    public void resetUser() {
        actAs(UserIdentity.ROOT);
    }

    private static void actAs(UserIdentity user) {
        ctx.setCurrentUserIdentity(user);
        ctx.setCurrentRoleIds(user);
    }

    /**
     * Plans {@code sql} as a client statement is planned: ConnectProcessor marks its relations for the policy
     * rewrite first. Without that mark the analyzer applies no policy, and the plan says nothing about one.
     */
    private static String planAsClient(String sql) throws Exception {
        ctx.setQueryId(UUIDUtil.genUUID());
        ctx.setExecutionId(UUIDUtil.toTUniqueId(ctx.getQueryId()));
        ctx.setThreadLocalInfo();
        StatementBase statement = SqlParser.parse(sql, ctx.getSessionVariable()).get(0);
        SecurityPolicyRewriteRule.markRelationsForRewrite(statement);
        return StatementPlanner.plan(statement, ctx).getExplainString(TExplainLevel.NORMAL);
    }

    private static AccessController internalController() {
        return Authorizer.getInstance().getAccessControlOrDefault(InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME);
    }

    @Test
    public void testInternalCatalogUsesTheEnterpriseController() {
        // Otherwise the tests below never reach the override under test.
        Assertions.assertInstanceOf(NativeAccessControllerEPack.class, internalController());
    }

    @Test
    public void testRootSeesEveryRow() {
        Assertions.assertNull(internalController().getRowAccessPolicy(ctx, REJECTED_RECORDS));
    }

    @Test
    public void testUserWithoutSelectOnAnyTargetSeesNoRow() throws Exception {
        actAs(nobody);
        Expr policy = internalController().getRowAccessPolicy(ctx, REJECTED_RECORDS);
        Assertions.assertNotNull(policy, "the built-in policy of _statistics_.rejected_records was dropped");
        Assertions.assertFalse(policy instanceof BoolLiteral && ((BoolLiteral) policy).getValue());
        String plan = planAsClient(QUERY);
        Assertions.assertNotEquals(unrestrictedPlan, plan, "the scan of the system table is not restricted");
        Assertions.assertFalse(plan.contains("'visible_tbl'"), plan);
        Assertions.assertFalse(plan.contains("'hidden_tbl'"), plan);
    }

    @Test
    public void testUserSeesOnlyTheRowsOfTablesTheyCanSelect() throws Exception {
        actAs(reader);
        Assertions.assertNotNull(internalController().getRowAccessPolicy(ctx, REJECTED_RECORDS),
                "the built-in policy of _statistics_.rejected_records was dropped");
        String plan = planAsClient(QUERY);
        Assertions.assertTrue(plan.contains("'visible_tbl'"), plan);
        Assertions.assertFalse(plan.contains("'hidden_tbl'"), plan);
    }

    @Test
    public void testOtherTablesKeepNoBuiltInPolicy() {
        actAs(reader);
        TableName other = new TableName(InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME, "rr_db", "visible_tbl");
        Assertions.assertNull(internalController().getRowAccessPolicy(ctx, other));
    }
}
