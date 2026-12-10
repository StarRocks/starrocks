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

package com.starrocks.authorization;

import com.starrocks.authorization.ranger.starrocks.RangerStarRocksAccessController;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.InternalCatalog;
import com.starrocks.catalog.Table;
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
import com.starrocks.sql.ast.expression.BinaryPredicate;
import com.starrocks.sql.ast.expression.BoolLiteral;
import com.starrocks.sql.ast.expression.CompoundPredicate;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.apache.ranger.plugin.model.RangerServiceDef;
import org.apache.ranger.plugin.policyengine.RangerAccessRequest;
import org.apache.ranger.plugin.policyengine.RangerAccessRequestImpl;
import org.apache.ranger.plugin.policyengine.RangerAccessResource;
import org.apache.ranger.plugin.policyengine.RangerAccessResult;
import org.apache.ranger.plugin.service.RangerBasePlugin;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The built-in row access policy of {@code _statistics_.rejected_records} on a running catalog: which names of the
 * system table get it, and which tables it lets the rejected rows of through. A rejected row names its target table
 * by database and table name, so only a name that is a table or a materialized view the user can SELECT may be let
 * through.
 */
public class RejectedRecordsRowAccessPolicyTest {

    private static final String DB = "rr_policy_db";
    private static final String COLUMNS =
            "(k int) duplicate key(k) distributed by hash(k) buckets 1 properties('replication_num' = '1')";
    private static final String QUERY = "select * from _statistics_.rejected_records";
    private static final String DEFAULT_CATALOG = InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME;
    private static final TableName SYSTEM_TABLE =
            new TableName(DEFAULT_CATALOG, RejectedRecordsTable.DATABASE_NAME, RejectedRecordsTable.TABLE_NAME);

    // Tables Database#getTables of DB returns to the test thread although they were dropped: what an enumeration of
    // the tables sees when a table is dropped after it was listed and before its SELECT is checked.
    private static final ThreadLocal<List<Table>> LISTED_BUT_DROPPED = new ThreadLocal<>();
    // Makes AuthorizationMgr#mergePrivilegeCollection fail on the test thread.
    private static final ThreadLocal<Boolean> MERGE_FAILS = ThreadLocal.withInitial(() -> false);

    private static ConnectContext ctx;
    private static StarRocksAssert starRocksAssert;
    // SELECT on DB.granted_tbl.
    private static UserIdentity reader;
    // SELECT on every table of DB.
    private static UserIdentity dbReader;
    // SELECT on every materialized view of DB.
    private static UserIdentity mvReader;
    // SELECT on every view of DB.
    private static UserIdentity viewReader;
    // SELECT on nothing in DB.
    private static UserIdentity nobody;
    private static boolean pruneEmptyOutputScan;

    @BeforeAll
    public static void setUp() throws Exception {
        ctx = UtFrameUtils.initCtxForNewPrivilege(UserIdentity.ROOT);
        UtFrameUtils.createMinStarRocksCluster();
        // The system table has no partition until a rejected row is synced, and the planner replaces a scan of no
        // partition, its predicates included, by an EMPTYSET. Keep the scan so that the plans below show the policy.
        pruneEmptyOutputScan = FeConstants.enablePruneEmptyOutputScan;
        FeConstants.enablePruneEmptyOutputScan = false;
        starRocksAssert = new StarRocksAssert(ctx);
        if (!starRocksAssert.databaseExist(RejectedRecordsTable.DATABASE_NAME)) {
            starRocksAssert.withDatabaseWithoutAnalyze(RejectedRecordsTable.DATABASE_NAME);
        }
        starRocksAssert.withTable(RejectedRecordsTable.CREATE_TABLE);
        starRocksAssert.withDatabase(DB);
        starRocksAssert.withTable("create table " + DB + ".granted_tbl " + COLUMNS);
        starRocksAssert.withTable("create table " + DB + ".other_tbl " + COLUMNS);
        starRocksAssert.withView("create view " + DB + ".view_tbl as select k from " + DB + ".granted_tbl");
        starRocksAssert.withMaterializedView(createMaterializedView("mv_tbl"));

        GlobalStateMgr globalStateMgr = ctx.getGlobalStateMgr();
        for (String user : new String[] {"rr_policy_reader", "rr_policy_db_reader", "rr_policy_mv_reader",
                "rr_policy_view_reader", "rr_policy_nobody"}) {
            CreateUserStmt createUserStmt =
                    (CreateUserStmt) UtFrameUtils.parseStmtWithNewParser("create user " + user, ctx);
            globalStateMgr.getAuthenticationMgr().createUser(createUserStmt);
            grant("grant select on _statistics_.rejected_records to " + user);
        }
        grant("grant select on " + DB + ".granted_tbl to rr_policy_reader");
        grant("grant select on all tables in database " + DB + " to rr_policy_db_reader");
        grant("grant select on all materialized views in database " + DB + " to rr_policy_mv_reader");
        grant("grant select on all views in database " + DB + " to rr_policy_view_reader");
        reader = UserIdentity.createAnalyzedUserIdentWithIp("rr_policy_reader", "%");
        dbReader = UserIdentity.createAnalyzedUserIdentWithIp("rr_policy_db_reader", "%");
        mvReader = UserIdentity.createAnalyzedUserIdentWithIp("rr_policy_mv_reader", "%");
        viewReader = UserIdentity.createAnalyzedUserIdentWithIp("rr_policy_view_reader", "%");
        nobody = UserIdentity.createAnalyzedUserIdentWithIp("rr_policy_nobody", "%");
    }

    @AfterAll
    public static void tearDown() {
        FeConstants.enablePruneEmptyOutputScan = pruneEmptyOutputScan;
    }

    @AfterEach
    public void resetUser() {
        actAs(UserIdentity.ROOT);
    }

    /** Makes Database#getTables of DB also return {@code tables} to the test thread while LISTED_BUT_DROPPED is set. */
    private static void listDroppedTables(List<Table> tables) {
        new MockUp<Database>() {
            @Mock
            public List<Table> getTables(Invocation invocation) {
                List<Table> listed = invocation.proceed();
                Database invoked = invocation.getInvokedInstance();
                List<Table> dropped = LISTED_BUT_DROPPED.get();
                if (dropped == null || !DB.equals(invoked.getFullName())) {
                    return listed;
                }
                List<Table> withDropped = new ArrayList<>(listed);
                withDropped.addAll(dropped);
                return withDropped;
            }
        };
        LISTED_BUT_DROPPED.set(tables);
    }

    private static String createMaterializedView(String name) {
        return "create materialized view " + DB + "." + name + " distributed by hash(k) refresh deferred manual "
                + "properties('replication_num' = '1') as select k from " + DB + ".granted_tbl";
    }

    private static void grant(String sql) throws Exception {
        ctx.getGlobalStateMgr().getAuthorizationMgr()
                .grant((GrantPrivilegeStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx));
    }

    private static void actAs(UserIdentity user) {
        ctx.setCurrentUserIdentity(user);
        ctx.setCurrentRoleIds(user);
    }

    /** The policy the current user gets on the system table named in {@code catalog}. */
    private static Expr policyIn(String catalog) {
        Expr policy = Authorizer.getRowAccessPolicy(ctx,
                new TableName(catalog, RejectedRecordsTable.DATABASE_NAME, RejectedRecordsTable.TABLE_NAME));
        Assertions.assertNotNull(policy, "no policy on the system table named in " + catalog);
        return policy;
    }

    /** The policy the current user gets from an access controller that confirms no grant, as Ranger's. */
    private static Expr policyWithoutConfirmation() {
        Expr policy = RejectedRecordsRowAccessPolicy.buildPolicy(ctx, SYSTEM_TABLE);
        Assertions.assertNotNull(policy);
        return policy;
    }

    /** The tables of DB, as "db.table", whose rejected rows {@code policy} lets through. */
    private static Set<String> targetsInDb(Expr policy) {
        Set<String> targets = new HashSet<>();
        collectTargets(policy, targets);
        targets.removeIf(target -> !target.startsWith(DB + "."));
        return targets;
    }

    // The policy is BoolLiteral(false), or an OR chain of (target_database = 'db' AND target_table = 'table').
    private static void collectTargets(Expr node, Set<String> out) {
        if (node instanceof BoolLiteral && !((BoolLiteral) node).getValue()) {
            return;
        }
        Assertions.assertInstanceOf(CompoundPredicate.class, node, "unexpected node in the policy: " + node);
        CompoundPredicate predicate = (CompoundPredicate) node;
        if (predicate.getOp() == CompoundPredicate.Operator.OR) {
            collectTargets(predicate.getChild(0), out);
            collectTargets(predicate.getChild(1), out);
            return;
        }
        Assertions.assertEquals(CompoundPredicate.Operator.AND, predicate.getOp());
        String db = ((StringLiteral) ((BinaryPredicate) predicate.getChild(0)).getChild(1)).getValue();
        String table = ((StringLiteral) ((BinaryPredicate) predicate.getChild(1)).getChild(1)).getValue();
        out.add(db + "." + table);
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

    private static void assertOnlyGrantedTblLetThrough(String plan) {
        Assertions.assertTrue(plan.contains("'granted_tbl'"), plan);
        Assertions.assertFalse(plan.contains("'other_tbl'"), plan);
    }

    @Test
    public void testInternalCatalogNamedInAnyCaseGetsThePolicy() throws Exception {
        actAs(reader);
        Set<String> expected = targetsInDb(policyIn(DEFAULT_CATALOG));
        Assertions.assertTrue(expected.contains(DB + ".granted_tbl"), expected.toString());
        Assertions.assertFalse(expected.contains(DB + ".other_tbl"), expected.toString());
        for (String catalog : new String[] {"DEFAULT_CATALOG", "Default_Catalog"}) {
            Assertions.assertEquals(expected, targetsInDb(policyIn(catalog)), catalog);
        }

        // The analyzer hands the policy the catalog name of the query, and of SET CATALOG for an unqualified one.
        assertOnlyGrantedTblLetThrough(planAsClient("select * from DEFAULT_CATALOG._statistics_.rejected_records"));
        ctx.changeCatalog("DEFAULT_CATALOG");
        try {
            assertOnlyGrantedTblLetThrough(planAsClient(QUERY));
        } finally {
            ctx.changeCatalog(DEFAULT_CATALOG);
        }
    }

    @Test
    public void testMaterializedViewIsLetThroughOnlyWithSelectOnIt() {
        // A refresh logs the rejected rows of a materialized view under its name. They are let through to a user with
        // SELECT on the materialized view; a grant on tables or on views does not cover one.
        actAs(mvReader);
        Assertions.assertEquals(Set.of(DB + ".mv_tbl"), targetsInDb(policyIn(DEFAULT_CATALOG)));
        Assertions.assertEquals(Set.of(DB + ".mv_tbl"), targetsInDb(policyWithoutConfirmation()));
        for (UserIdentity user : new UserIdentity[] {nobody, reader, dbReader, viewReader}) {
            actAs(user);
            Set<String> targets = targetsInDb(policyIn(DEFAULT_CATALOG));
            Assertions.assertFalse(targets.contains(DB + ".mv_tbl"), user + ": " + targets);
            targets = targetsInDb(policyWithoutConfirmation());
            Assertions.assertFalse(targets.contains(DB + ".mv_tbl"), user + " without confirmation: " + targets);
        }
    }

    @Test
    public void testViewIsNotLetThrough() {
        // No load writes to a view: a view named in a rejected row took the name of a target table that is gone. It
        // does not let the row through, whatever grants the user holds.
        for (UserIdentity user : new UserIdentity[] {nobody, reader, dbReader, mvReader, viewReader}) {
            actAs(user);
            Set<String> targets = targetsInDb(policyIn(DEFAULT_CATALOG));
            Assertions.assertFalse(targets.contains(DB + ".view_tbl"), user + ": " + targets);
        }
        // The tables of the database still are.
        actAs(dbReader);
        Set<String> targets = targetsInDb(policyIn(DEFAULT_CATALOG));
        Assertions.assertTrue(targets.contains(DB + ".granted_tbl"), targets.toString());
        Assertions.assertTrue(targets.contains(DB + ".other_tbl"), targets.toString());
    }

    @Test
    public void testTableDroppedWhileTheTablesAreEnumeratedIsNotLetThrough() throws Exception {
        starRocksAssert.withTable("create table " + DB + ".dropped_tbl " + COLUMNS);
        starRocksAssert.withMaterializedView(createMaterializedView("dropped_mv"));
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB);
        List<Table> dropped = List.of(db.getTable("dropped_tbl"), db.getTable("dropped_mv"));
        starRocksAssert.dropTable(DB + ".dropped_tbl");
        starRocksAssert.dropMaterializedView(DB + ".dropped_mv");
        listDroppedTables(dropped);
        try {
            // The SELECT check by name finds no object to check and has no verdict. The check by ids finds the grant
            // on every table, or on every materialized view, of the database, but the names no longer name them. An
            // access controller that confirms no grant, as Ranger's, gets the same.
            Map<UserIdentity, Set<String>> expected = Map.of(
                    nobody, Set.of(),
                    reader, Set.of(DB + ".granted_tbl"),
                    dbReader, Set.of(DB + ".granted_tbl", DB + ".other_tbl"),
                    mvReader, Set.of(DB + ".mv_tbl"));
            for (Map.Entry<UserIdentity, Set<String>> entry : expected.entrySet()) {
                actAs(entry.getKey());
                Assertions.assertEquals(entry.getValue(), targetsInDb(policyIn(DEFAULT_CATALOG)),
                        entry.getKey().toString());
                Assertions.assertEquals(entry.getValue(), targetsInDb(policyWithoutConfirmation()),
                        entry.getKey() + " without confirmation");
            }
        } finally {
            LISTED_BUT_DROPPED.remove();
        }
    }

    @Test
    public void testRangerChecksTablesAndMaterializedViewsAsTheirOwnResources() throws Exception {
        starRocksAssert.withTable("create table " + DB + ".ranger_dropped_tbl " + COLUMNS);
        Table dropped = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(DB, "ranger_dropped_tbl");
        starRocksAssert.dropTable(DB + ".ranger_dropped_tbl");
        // Ranger decides by name. Its policies here grant SELECT on every table resource of DB to the database reader,
        // and on every materialized view resource of DB to the materialized view reader.
        new MockUp<RangerBasePlugin>() {
            @Mock
            void init() {
            }

            @Mock
            RangerAccessResult isAccessAllowed(RangerAccessRequest request) {
                RangerAccessResource resource = request.getResource();
                boolean anyTable = "rr_policy_db_reader".equals(request.getUser())
                        && resource.getValue("table") != null;
                boolean anyMaterializedView = "rr_policy_mv_reader".equals(request.getUser())
                        && resource.getValue("materialized_view") != null;
                RangerAccessResult result = new RangerAccessResult(1, "starrocks", new RangerServiceDef(),
                        new RangerAccessRequestImpl());
                result.setIsAllowed(DB.equals(resource.getValue("database")) && (anyTable || anyMaterializedView));
                return result;
            }
        };
        AccessControlProvider provider = Authorizer.getInstance();
        AccessController nativeController = provider.getAccessControlOrDefault(DEFAULT_CATALOG);
        provider.setAccessControl(DEFAULT_CATALOG, new RangerStarRocksAccessController());
        listDroppedTables(List.of(dropped));
        try {
            // A materialized view is a materialized_view resource: a policy on every table does not cover it. The
            // dropped table is let through by name, but its name no longer names a table.
            actAs(dbReader);
            Assertions.assertEquals(Set.of(DB + ".granted_tbl", DB + ".other_tbl"),
                    targetsInDb(policyIn(DEFAULT_CATALOG)));
            actAs(mvReader);
            Assertions.assertEquals(Set.of(DB + ".mv_tbl"), targetsInDb(policyIn(DEFAULT_CATALOG)));
        } finally {
            LISTED_BUT_DROPPED.remove();
            provider.setAccessControl(DEFAULT_CATALOG, nativeController);
        }
    }

    @Test
    public void testTemporaryTableIsNotLetThrough() throws Exception {
        // The privilege lookup by name never finds a temporary table, so a SELECT check on its name has no verdict.
        starRocksAssert.withTemporaryTable("create temporary table " + DB + ".tmp_tbl " + COLUMNS);
        try {
            actAs(dbReader);
            Set<String> targets = targetsInDb(policyIn(DEFAULT_CATALOG));
            Assertions.assertTrue(targets.contains(DB + ".granted_tbl"), targets.toString());
            Assertions.assertFalse(targets.contains(DB + ".tmp_tbl"), targets.toString());
        } finally {
            actAs(UserIdentity.ROOT);
            starRocksAssert.dropTemporaryTable(DB + ".tmp_tbl", true);
        }
    }

    @Test
    public void testCheckThatFailsUnexpectedlySkipsOnlyThatTable() {
        actAs(dbReader);
        Expr policy = RejectedRecordsRowAccessPolicy.buildPolicy(ctx, SYSTEM_TABLE, (context, db, table) -> {
            if ("other_tbl".equals(table.getName())) {
                throw new IllegalStateException("injected by the test");
            }
        });
        Assertions.assertEquals(Set.of(DB + ".granted_tbl"), targetsInDb(policy));
    }

    @Test
    public void testCheckByIdsChecksThePrivilegeOfTheObjectTypeAndFailsClosed() throws Exception {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB);
        Table table = db.getTable("granted_tbl");
        Table mv = db.getTable("mv_tbl");
        actAs(dbReader);
        NativeAccessController.checkActionByIds(ctx, db, table, PrivilegeType.SELECT);
        Assertions.assertThrows(AccessDeniedException.class,
                () -> NativeAccessController.checkActionByIds(ctx, db, mv, PrivilegeType.SELECT));
        actAs(mvReader);
        NativeAccessController.checkActionByIds(ctx, db, mv, PrivilegeType.SELECT);
        Assertions.assertThrows(AccessDeniedException.class,
                () -> NativeAccessController.checkActionByIds(ctx, db, table, PrivilegeType.SELECT));

        // A user whose privileges cannot be merged holds none.
        new MockUp<AuthorizationMgr>() {
            @Mock
            public PrivilegeCollectionV2 mergePrivilegeCollection(Invocation invocation, UserIdentity userIdentity,
                                                                  Set<String> groups, Set<Long> roleIds)
                    throws PrivilegeException {
                if (MERGE_FAILS.get()) {
                    throw new PrivilegeException("injected by the test");
                }
                return invocation.proceed();
            }
        };
        MERGE_FAILS.set(true);
        try {
            Assertions.assertThrows(AccessDeniedException.class,
                    () -> NativeAccessController.checkActionByIds(ctx, db, mv, PrivilegeType.SELECT));
        } finally {
            MERGE_FAILS.remove();
        }
    }
}
