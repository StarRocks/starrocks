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

package com.starrocks.alter;

import com.starrocks.catalog.Database;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableProperty;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.DdlException;
import com.starrocks.common.util.PropertyAnalyzer;
import com.starrocks.lake.LakeTable;
import com.starrocks.persist.OperationType;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.ShowResultSet;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.sql.ast.AlterTableStmt;
import com.starrocks.sql.ast.CreateDbStmt;
import com.starrocks.sql.ast.CreateTableStmt;
import com.starrocks.sql.ast.ShowCreateTableStmt;
import com.starrocks.utframe.StarRocksTestBase;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

/**
 * The enable_tablet_write_log table property: set at CREATE TABLE or by ALTER TABLE ... SET, shown by SHOW CREATE TABLE
 * once on, kept across replay and image load, and refused on a table whose tablets are not cloud-native.
 */
public class LakeTableEnableTabletWriteLogTest extends StarRocksTestBase {
    private static final String DB_NAME = "test_lake_enable_tablet_write_log";
    private static ConnectContext connectContext;

    @BeforeAll
    public static void setUp() throws Exception {
        UtFrameUtils.createMinStarRocksCluster(RunMode.SHARED_DATA);
        connectContext = UtFrameUtils.createDefaultCtx();
        CreateDbStmt createDbStmt =
                (CreateDbStmt) UtFrameUtils.parseStmtWithNewParser("create database " + DB_NAME, connectContext);
        GlobalStateMgr.getCurrentState().getLocalMetastore().createDb(createDbStmt.getFullDbName());
        connectContext.setDatabase(DB_NAME);
    }

    private static LakeTable createTable(String tableName, String properties) throws Exception {
        String sql = String.format("CREATE TABLE %s.%s (c0 INT, c1 INT) DUPLICATE KEY(c0) " +
                "DISTRIBUTED BY HASH(c0) BUCKETS 1 %s", DB_NAME, tableName, properties);
        CreateTableStmt createTableStmt = (CreateTableStmt) UtFrameUtils.parseStmtWithNewParser(sql, connectContext);
        GlobalStateMgr.getCurrentState().getLocalMetastore().createTable(createTableStmt);
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(createTableStmt.getDbName());
        return (LakeTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(db.getFullName(), createTableStmt.getTableName());
    }

    private static void alterTable(String tableName, String value) throws Exception {
        String sql = String.format("ALTER TABLE %s.%s SET ('enable_tablet_write_log' = '%s')", DB_NAME, tableName,
                value);
        AlterTableStmt stmt = (AlterTableStmt) UtFrameUtils.parseStmtWithNewParser(sql, connectContext);
        GlobalStateMgr.getCurrentState().getLocalMetastore().alterTable(connectContext, stmt);
    }

    private static String showCreateTable(String tableName) throws Exception {
        ShowCreateTableStmt showStmt = (ShowCreateTableStmt) UtFrameUtils.parseStmtWithNewParser(
                "SHOW CREATE TABLE " + DB_NAME + "." + tableName, connectContext);
        ShowResultSet resultSet = GlobalStateMgr.getCurrentState().getShowExecutor().execute(showStmt, connectContext);
        return resultSet.getResultRows().get(0).get(1);
    }

    @Test
    public void testCreateTableWithProperty() throws Exception {
        LakeTable table = createTable("t_create_on", "PROPERTIES('enable_tablet_write_log' = 'true')");
        Assertions.assertTrue(table.enableTabletWriteLog());
        String ddl = showCreateTable("t_create_on");
        Assertions.assertTrue(ddl.contains("\"enable_tablet_write_log\" = \"true\""), ddl);
    }

    @Test
    public void testCreateTableWithoutProperty() throws Exception {
        LakeTable table = createTable("t_create_default", "");
        Assertions.assertFalse(table.enableTabletWriteLog());
        String ddl = showCreateTable("t_create_default");
        Assertions.assertFalse(ddl.contains("enable_tablet_write_log"), ddl);
    }

    @Test
    public void testCreateTableWithInvalidValue() {
        Assertions.assertThrows(Exception.class,
                () -> createTable("t_create_invalid", "PROPERTIES('enable_tablet_write_log' = 'yes')"));
    }

    @Test
    public void testAlterTableTurnsPropertyOnAndOff() throws Exception {
        LakeTable table = createTable("t_alter", "");
        Assertions.assertFalse(table.enableTabletWriteLog());

        alterTable("t_alter", "true");
        Assertions.assertTrue(table.enableTabletWriteLog());
        Assertions.assertTrue(showCreateTable("t_alter").contains("\"enable_tablet_write_log\" = \"true\""));

        alterTable("t_alter", "false");
        Assertions.assertFalse(table.enableTabletWriteLog());
        Assertions.assertFalse(showCreateTable("t_alter").contains("enable_tablet_write_log"));
    }

    @Test
    public void testAlterTableWithInvalidValue() throws Exception {
        createTable("t_alter_invalid", "");
        String sql = String.format("ALTER TABLE %s.t_alter_invalid SET ('enable_tablet_write_log' = '1')", DB_NAME);
        // UtFrameUtils.parseStmtWithNewParser wraps SemanticException as AnalysisException
        Assertions.assertThrows(AnalysisException.class, () -> UtFrameUtils.parseStmtWithNewParser(sql, connectContext));
    }

    @Test
    public void testAlterTablePropertiesRefusesNonCloudNativeTable() throws Exception {
        LakeTable table = createTable("t_non_cloud_native", "");
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        new MockUp<Table>() {
            @Mock
            public boolean isCloudNativeTable() {
                return false;
            }
        };
        Map<String, String> properties = new HashMap<>();
        properties.put(PropertyAnalyzer.PROPERTIES_ENABLE_TABLET_WRITE_LOG, "true");
        Assertions.assertThrows(DdlException.class,
                () -> GlobalStateMgr.getCurrentState().getLocalMetastore().alterTableProperties(db, table, properties));
        Assertions.assertFalse(table.enableTabletWriteLog());
    }

    // A follower rebuilds the value from the journaled properties, and an image load from the property map: neither
    // serializes the field itself.
    @Test
    public void testReplayAndImageLoadKeepProperty() throws Exception {
        Map<String, String> properties = new HashMap<>();
        properties.put(PropertyAnalyzer.PROPERTIES_ENABLE_TABLET_WRITE_LOG, "true");
        TableProperty replayed = new TableProperty(new HashMap<>());
        replayed.modifyTableProperties(properties);
        replayed.buildProperty(OperationType.OP_ALTER_TABLE_PROPERTIES);
        Assertions.assertTrue(replayed.enableTabletWriteLog());

        TableProperty loaded = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(replayed), TableProperty.class);
        Assertions.assertTrue(loaded.enableTabletWriteLog());
        Assertions.assertTrue(replayed.copy().enableTabletWriteLog());
    }
}
