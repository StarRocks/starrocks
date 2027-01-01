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

import com.starrocks.authorization.AccessController;
import com.starrocks.authorization.PrivilegeType;
import com.starrocks.catalog.InternalCatalog;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.common.FeConstants;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.DDLStmtExecutor;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.server.CatalogMgr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.KillAnalyzeStmt;
import com.starrocks.sql.plan.ConnectorPlanTestBase;
import com.starrocks.statistic.ExternalAnalyzeStatus;
import com.starrocks.statistic.StatsConstants;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.mockito.Mockito;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;

/**
 * The statistics commands on an external table must be authorized against that table, not against whatever
 * default_catalog holds under the same database and table name.
 */
public class ExternalStatsPrivilegeTest {
    private static final String TABLE = "hive0.tpch.customer";
    private static final long ANALYZE_ID = 99112233L;
    private static final List<String> STATEMENTS = List.of(
            "ANALYZE TABLE " + TABLE,
            "CREATE ANALYZE TABLE " + TABLE,
            "DROP STATS " + TABLE,
            "ANALYZE TABLE " + TABLE + " DROP HISTOGRAM ON c_custkey");

    private static ConnectContext root;
    private static ConnectContext user;
    private static StarRocksAssert starRocksAssert;

    @BeforeAll
    public static void beforeClass() throws Exception {
        FeConstants.runningUnitTest = true;
        UtFrameUtils.createMinStarRocksCluster();
        root = UtFrameUtils.initCtxForNewPrivilege(UserIdentity.ROOT);
        starRocksAssert = new StarRocksAssert(root);
        ConnectorPlanTestBase.mockHiveCatalog(root);
        asRoot("CREATE USER u1");
        asRoot("GRANT USAGE ON CATALOG hive0 TO u1");
        user = UtFrameUtils.initCtxForNewPrivilege(UserIdentity.createAnalyzedUserIdentWithIp("u1", "%"));

        GlobalStateMgr.getCurrentState().getAnalyzeMgr().addAnalyzeStatus(new ExternalAnalyzeStatus(ANALYZE_ID,
                "hive0", "tpch", "customer", "customer", List.of(), StatsConstants.AnalyzeType.FULL,
                StatsConstants.ScheduleType.ONCE, Map.of(), LocalDateTime.now()));
    }

    @AfterEach
    public void tearDown() throws Exception {
        root.setThreadLocalInfo();
        if (GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("tpch") != null) {
            starRocksAssert.dropDatabase("tpch");
        }
    }

    private static void asRoot(String sql) throws Exception {
        root.setThreadLocalInfo();
        DDLStmtExecutor.execute(UtFrameUtils.parseStmtWithNewParser(sql, root), root);
    }

    private static void changePrivilege(String catalog, String sql) throws Exception {
        root.setCurrentCatalog(catalog);
        try {
            asRoot(sql);
        } finally {
            root.setCurrentCatalog(InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME);
        }
    }

    private static void check(String sql) throws Exception {
        user.setThreadLocalInfo();
        Authorizer.check(UtFrameUtils.parseStmtWithNewParser(sql, user), user);
    }

    private static void checkKill() {
        user.setThreadLocalInfo();
        new StmtExecutor(user, new KillAnalyzeStmt(ANALYZE_ID)).checkPrivilegeForKillAnalyzeStmt(user, ANALYZE_ID);
    }

    private static Executable denied(String name, String privilege, Executable action) {
        return () -> {
            Exception e = Assertions.assertThrows(Exception.class, action, name);
            Assertions.assertTrue(e.getMessage().contains("Access denied") && e.getMessage().contains(privilege),
                    name + ": " + e.getMessage());
        };
    }

    private static void assertAllDenied(String privilege) {
        Assertions.assertAll(
                denied(STATEMENTS.get(0), privilege, () -> check(STATEMENTS.get(0))),
                denied(STATEMENTS.get(1), privilege, () -> check(STATEMENTS.get(1))),
                denied(STATEMENTS.get(2), privilege, () -> check(STATEMENTS.get(2))),
                denied(STATEMENTS.get(3), privilege, () -> check(STATEMENTS.get(3))),
                denied("KILL ANALYZE", privilege, ExternalStatsPrivilegeTest::checkKill));
    }

    private static void assertAllAllowed() throws Exception {
        for (String sql : STATEMENTS) {
            check(sql);
        }
        checkKill();
    }

    private static void createInternalNamesake() throws Exception {
        root.setThreadLocalInfo();
        starRocksAssert.withDatabase("tpch").withTable("CREATE TABLE tpch.customer (c_custkey INT) " +
                "DUPLICATE KEY(c_custkey) DISTRIBUTED BY HASH(c_custkey) BUCKETS 1 " +
                "PROPERTIES('replication_num'='1')");
    }

    @Test
    public void testDeniedWithoutPrivilege() throws Exception {
        assertAllDenied("SELECT");

        // SELECT alone is not enough.
        changePrivilege("hive0", "GRANT SELECT ON TABLE tpch.customer TO u1");
        try {
            assertAllDenied("INSERT");
        } finally {
            changePrivilege("hive0", "REVOKE SELECT ON TABLE tpch.customer FROM u1");
        }
    }

    @Test
    public void testAllowedWithPrivilege() throws Exception {
        // The user holds nothing on the internal tables, neither the namesake nor any other.
        createInternalNamesake();
        changePrivilege("hive0", "GRANT SELECT, INSERT ON TABLE tpch.customer TO u1");
        try {
            assertAllAllowed();
        } finally {
            changePrivilege("hive0", "REVOKE SELECT, INSERT ON TABLE tpch.customer FROM u1");
        }
    }

    @Test
    public void testInternalNamesakeDoesNotAuthorize() throws Exception {
        createInternalNamesake();
        changePrivilege("default_catalog", "GRANT SELECT, INSERT ON TABLE tpch.customer TO u1");
        assertAllDenied("SELECT");
    }

    @Test
    public void testExternalAccessControllerGetsCatalog() throws Exception {
        AccessController controller = Mockito.mock(AccessController.class);
        AccessController previous = Authorizer.getInstance().catalogToAccessControl.get("hive0");
        Authorizer.getInstance().setAccessControl("hive0", controller);
        try {
            assertAllAllowed();
            TableName expected = new TableName("hive0", "tpch", "customer");
            int commands = STATEMENTS.size() + 1;
            Mockito.verify(controller, Mockito.times(commands)).checkTableAction(user, expected, PrivilegeType.SELECT);
            Mockito.verify(controller, Mockito.times(commands)).checkTableAction(user, expected, PrivilegeType.INSERT);
        } finally {
            if (previous == null) {
                Authorizer.getInstance().removeAccessControl("hive0");
            } else {
                Authorizer.getInstance().setAccessControl("hive0", previous);
            }
        }
    }

    @Test
    public void testResourceMappingTableStaysInDefaultCatalog() throws Exception {
        // A table created with ENGINE=HIVE lives in default_catalog, although it reports a resource mapping catalog.
        Table table = Mockito.mock(Table.class);
        Mockito.when(table.getType()).thenReturn(Table.TableType.HIVE);
        Mockito.when(table.isTable()).thenReturn(true);
        Mockito.when(table.getName()).thenReturn("t1");
        Mockito.when(table.getCatalogName()).thenReturn(
                CatalogMgr.ResourceMappingCatalog.getResourceMappingCatalogName("r1", "hive"));

        String catalog = InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME;
        AccessController controller = Mockito.mock(AccessController.class);
        AccessController previous = Authorizer.getInstance().catalogToAccessControl.get(catalog);
        Authorizer.getInstance().setAccessControl(catalog, controller);
        try {
            java.lang.reflect.Method m = Authorizer.class.getDeclaredMethod("doCheckTableLikeObject",
                    com.starrocks.qe.ConnectContext.class, String.class, com.starrocks.catalog.BasicTable.class,
                    PrivilegeType.class);
            m.setAccessible(true);
            m.invoke(null, user, "db1", table, PrivilegeType.SELECT);
            Mockito.verify(controller).checkTableAction(user, new TableName(catalog, "db1", "t1"), PrivilegeType.SELECT);
        } finally {
            Authorizer.getInstance().setAccessControl(catalog, previous);
        }
    }
}
