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

import com.google.common.collect.Maps;
import com.starrocks.authorization.AccessController;
import com.starrocks.authorization.AccessDeniedException;
import com.starrocks.authorization.PrivilegeType;
import com.starrocks.catalog.InternalCatalog;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.catalog.system.information.InfoSchemaDb;
import com.starrocks.common.ErrorReportException;
import com.starrocks.connector.CatalogConnectorMetadata;
import com.starrocks.connector.MockedMetadataMgr;
import com.starrocks.connector.hive.MockedHiveMetadata;
import com.starrocks.connector.informationschema.InformationSchemaMetadata;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.DDLStmtExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.Authorizer;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.plan.ConnectorPlanTestBase;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.Map;

/**
 * The information_schema StarRocks synthesizes for an external catalog is covered by the grants on the internal
 * information_schema (the public role's SELECT on it), as default_catalog.information_schema is.
 */
public class ExternalInfoSchemaPrivilegeTest {
    private static final String CATALOG = MockedHiveMetadata.MOCKED_HIVE_CATALOG_NAME;
    // A catalog whose source serves its own information_schema, as Delta on Unity does.
    private static final String SELF_INFO_SCHEMA_CATALOG = "hive_self_info_schema";
    // A catalog whose connector cannot be reached: a check that needs no table of it must not touch it.
    private static final String UNREACHABLE_CATALOG = "hive_unreachable";
    // A catalog whose first metadata access installs its own controller, as a lazy Ranger catalog does after replay.
    private static final String LAZY_CONTROLLER_CATALOG = "hive_lazy_controller";
    private static final String TEST_USER = "u_ext_info_schema";

    private static StarRocksAssert starRocksAssert;
    private static UserIdentity testUser;

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        starRocksAssert = new StarRocksAssert(UtFrameUtils.initCtxForNewPrivilege(UserIdentity.ROOT));
        ConnectContext ctx = starRocksAssert.getCtx();
        ctx.getGlobalStateMgr().getAuthorizationMgr().initBuiltinRolesAndUsers();

        ConnectorPlanTestBase.mockHiveCatalog(ctx);
        MockedMetadataMgr metadataMgr = (MockedMetadataMgr) ctx.getGlobalStateMgr().getMetadataMgr();
        metadataMgr.registerMockedMetadata(CATALOG, new CatalogConnectorMetadata(
                new MockedHiveMetadata(), new InformationSchemaMetadata(CATALOG), null));

        Map<String, String> properties = Maps.newHashMap();
        properties.put("type", "hive");
        properties.put("hive.metastore.uris", "thrift://127.0.0.1:9083");
        GlobalStateMgr.getCurrentState().getCatalogMgr().createCatalog("hive", SELF_INFO_SCHEMA_CATALOG, "", properties);
        MockedHiveMetadata selfInfoSchema = new MockedHiveMetadata() {
            @Override
            public boolean hasSelfInfoSchema() {
                return true;
            }

            // Stands for the source being looked up remotely: the privilege check must not depend on it.
            @Override
            public Table getTable(ConnectContext context, String dbName, String tblName) {
                throw new IllegalStateException("remote lookup of " + dbName + "." + tblName);
            }
        };
        metadataMgr.registerMockedMetadata(SELF_INFO_SCHEMA_CATALOG, new CatalogConnectorMetadata(
                selfInfoSchema, new InformationSchemaMetadata(SELF_INFO_SCHEMA_CATALOG), null));

        GlobalStateMgr.getCurrentState().getCatalogMgr().createCatalog("hive", UNREACHABLE_CATALOG, "", properties);
        metadataMgr.registerMockedMetadata(UNREACHABLE_CATALOG, new MockedHiveMetadata() {
            @Override
            public boolean hasSelfInfoSchema() {
                throw new IllegalStateException("connector of " + UNREACHABLE_CATALOG + " is unreachable");
            }
        });

        GlobalStateMgr.getCurrentState().getCatalogMgr().createCatalog("hive", LAZY_CONTROLLER_CATALOG, "", properties);
        MockedHiveMetadata lazyController = new MockedHiveMetadata() {
            @Override
            public boolean hasSelfInfoSchema() {
                Authorizer.getInstance().setAccessControl(LAZY_CONTROLLER_CATALOG, new AccessController() {
                });
                return false;
            }
        };
        metadataMgr.registerMockedMetadata(LAZY_CONTROLLER_CATALOG, new CatalogConnectorMetadata(
                lazyController, new InformationSchemaMetadata(LAZY_CONTROLLER_CATALOG), null));

        runAsRoot("CREATE USER " + TEST_USER + " IDENTIFIED BY ''");
        testUser = new UserIdentity(TEST_USER, "%");
    }

    @AfterEach
    public void tearDown() throws Exception {
        runAsRoot("GRANT SELECT ON ALL TABLES IN DATABASE information_schema TO ROLE public");
    }

    private static void runAsRoot(String sql) throws Exception {
        runAsRoot(InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME, sql);
    }

    private static void runAsRoot(String catalog, String sql) throws Exception {
        ConnectContext ctx = starRocksAssert.getCtx();
        ctx.setCurrentUserIdentity(UserIdentity.ROOT);
        ctx.setCurrentRoleIds(UserIdentity.ROOT);
        ctx.setCurrentCatalog(catalog);
        try {
            DDLStmtExecutor.execute(UtFrameUtils.parseStmtWithNewParser(sql, ctx), ctx);
        } finally {
            ctx.setCurrentCatalog(InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME);
        }
    }

    private static ConnectContext asTestUser() {
        ConnectContext ctx = starRocksAssert.getCtx();
        ctx.setCurrentUserIdentity(testUser);
        ctx.setCurrentRoleIds(testUser);
        return ctx;
    }

    private static void checkAsTestUser(String sql) throws Exception {
        ConnectContext ctx = starRocksAssert.getCtx();
        ctx.setCurrentUserIdentity(UserIdentity.ROOT);
        ctx.setCurrentRoleIds(UserIdentity.ROOT);
        StatementBase stmt = UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        ctx.setCurrentUserIdentity(testUser);
        ctx.setCurrentRoleIds(testUser);
        Authorizer.check(stmt, ctx);
    }

    @Test
    public void testSelectAllowedByPublicRole() throws Exception {
        checkAsTestUser("SELECT * FROM " + CATALOG + ".information_schema.tables");
        checkAsTestUser("SELECT * FROM " + CATALOG + ".information_schema.columns");
    }

    @Test
    public void testDescribeAllowedByPublicRole() throws Exception {
        checkAsTestUser("DESC " + CATALOG + ".information_schema.tables");
        checkAsTestUser("SHOW CREATE TABLE " + CATALOG + ".information_schema.tables");
    }

    @Test
    public void testRevokeFromPublicAlsoCoversExternalCatalog() throws Exception {
        runAsRoot("REVOKE SELECT ON ALL TABLES IN DATABASE information_schema FROM ROLE public");
        String sql = "SELECT * FROM " + CATALOG + ".information_schema.tables";
        ErrorReportException e = Assertions.assertThrows(ErrorReportException.class, () -> checkAsTestUser(sql));
        Assertions.assertTrue(e.getMessage().contains("Access denied"), e.getMessage());
        Assertions.assertThrows(AccessDeniedException.class, () -> Authorizer.checkAnyActionOnTable(
                asTestUser(), new TableName(CATALOG, InfoSchemaDb.DATABASE_NAME, "tables")));

        // A grant on the external object itself still applies.
        runAsRoot(CATALOG, "GRANT SELECT ON TABLE information_schema.tables TO USER " + TEST_USER);
        try {
            checkAsTestUser(sql);
        } finally {
            runAsRoot(CATALOG, "REVOKE SELECT ON TABLE information_schema.tables FROM USER " + TEST_USER);
        }
    }

    @Test
    public void testInternalGrantCoversTheSameTableOnly() throws Exception {
        runAsRoot("REVOKE SELECT ON ALL TABLES IN DATABASE information_schema FROM ROLE public");
        runAsRoot("GRANT SELECT ON TABLE information_schema.tables TO USER " + TEST_USER);
        try {
            ConnectContext ctx = asTestUser();
            Authorizer.checkTableAction(ctx, new TableName(CATALOG, InfoSchemaDb.DATABASE_NAME, "tables"),
                    PrivilegeType.SELECT);
            Assertions.assertThrows(AccessDeniedException.class, () -> Authorizer.checkTableAction(ctx,
                    new TableName(CATALOG, InfoSchemaDb.DATABASE_NAME, "columns"), PrivilegeType.SELECT));
        } finally {
            runAsRoot("REVOKE SELECT ON TABLE information_schema.tables FROM USER " + TEST_USER);
        }
    }

    @Test
    public void testOrdinaryExternalDbNotCovered() {
        ConnectContext ctx = asTestUser();
        TableName tableName = new TableName(CATALOG, "tpch", "tables");
        Assertions.assertThrows(AccessDeniedException.class,
                () -> Authorizer.checkTableAction(ctx, tableName, PrivilegeType.SELECT));
        Assertions.assertThrows(AccessDeniedException.class, () -> Authorizer.checkAnyActionOnTable(ctx, tableName));
    }

    @Test
    public void testWildcardDoesNotReachConnector() {
        TableName tableName = new TableName(UNREACHABLE_CATALOG, InfoSchemaDb.DATABASE_NAME, "*");
        Assertions.assertThrows(AccessDeniedException.class, () -> Authorizer.checkAnyActionOnTable(asTestUser(), tableName));
    }

    @Test
    public void testOnlySelectIsCoveredByInternalGrants() throws Exception {
        runAsRoot("GRANT ALL ON ALL TABLES IN ALL DATABASES TO USER " + TEST_USER);
        try {
            ConnectContext ctx = starRocksAssert.getCtx();
            ctx.setCurrentUserIdentity(testUser);
            ctx.setCurrentRoleIds(testUser);
            TableName tableName = new TableName(CATALOG, InfoSchemaDb.DATABASE_NAME, "tables");
            Assertions.assertThrows(AccessDeniedException.class,
                    () -> Authorizer.checkTableAction(ctx, tableName, PrivilegeType.INSERT));
        } finally {
            runAsRoot("REVOKE ALL ON ALL TABLES IN ALL DATABASES FROM USER " + TEST_USER);
        }
    }

    @Test
    public void testSourceOwnedInformationSchemaNotCovered() {
        ConnectContext ctx = starRocksAssert.getCtx();
        ctx.setCurrentUserIdentity(testUser);
        ctx.setCurrentRoleIds(testUser);
        TableName tableName = new TableName(SELF_INFO_SCHEMA_CATALOG, InfoSchemaDb.DATABASE_NAME, "tables");
        Assertions.assertThrows(AccessDeniedException.class,
                () -> Authorizer.checkTableAction(ctx, tableName, PrivilegeType.SELECT));
        Assertions.assertThrows(AccessDeniedException.class,
                () -> Authorizer.checkAnyActionOnTable(ctx, tableName));
    }

    @Test
    public void testControllerInstalledDuringCheckDecides() {
        TableName tableName = new TableName(LAZY_CONTROLLER_CATALOG, InfoSchemaDb.DATABASE_NAME, "tables");
        try {
            Authorizer.getInstance().setAccessControl(LAZY_CONTROLLER_CATALOG, new NativeAccessControllerEPack());
            Assertions.assertThrows(AccessDeniedException.class,
                    () -> Authorizer.checkTableAction(asTestUser(), tableName, PrivilegeType.SELECT));
            Authorizer.getInstance().setAccessControl(LAZY_CONTROLLER_CATALOG, new NativeAccessControllerEPack());
            Assertions.assertThrows(AccessDeniedException.class,
                    () -> Authorizer.checkAnyActionOnTable(asTestUser(), tableName));
        } finally {
            Authorizer.getInstance().removeAccessControl(LAZY_CONTROLLER_CATALOG);
        }
    }
}
