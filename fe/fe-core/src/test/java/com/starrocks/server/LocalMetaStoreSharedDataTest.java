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

package com.starrocks.server;

import com.starrocks.catalog.Database;
import com.starrocks.catalog.OlapTable;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.FeConstants;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.ast.CreateTableStmt;
import com.starrocks.storagevolume.StorageVolume;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Set;

public class LocalMetaStoreSharedDataTest {
    private static ConnectContext connectContext;
    private static StarRocksAssert starRocksAssert;

    @BeforeAll
    public static void beforeClass() throws Exception {
        Config.alter_scheduler_interval_millisecond = 1000;
        FeConstants.runningUnitTest = true;
        UtFrameUtils.createMinStarRocksCluster(true, RunMode.SHARED_DATA);
        // create connect context
        connectContext = UtFrameUtils.createDefaultCtx();
        connectContext.setQueryId(UUIDUtil.genUUID());
        starRocksAssert = new StarRocksAssert(connectContext);

        starRocksAssert.withDatabase("test").useDatabase("test")
                .withTable(
                        "CREATE TABLE test.t1(k1 int, k2 int, k3 int)" +
                                " distributed by hash(k1) buckets 3 properties('replication_num' = '1');");
    }

    @BeforeEach
    public void setUp() {
        UtFrameUtils.setUpForPersistTest();
    }

    @AfterEach
    public void teardown() {
        UtFrameUtils.tearDownForPersisTest();
    }

    @Test
    public void testRejectBinlogOnLakeTable() {
        StorageVolumeMgr svMgr = GlobalStateMgr.getCurrentState().getStorageVolumeMgr();
        int boundTables = svMgr.storageVolumeToTables.values().stream().mapToInt(Set::size).sum();
        DdlException createError = Assertions.assertThrows(DdlException.class,
                () -> starRocksAssert.withTable("CREATE TABLE test.lake_binlog(k INT) DUPLICATE KEY(k) "
                        + "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('binlog_enable'='true')"));
        Assertions.assertTrue(createError.getMessage().contains("shared-nothing"), createError.getMessage());
        Assertions.assertEquals(boundTables, svMgr.storageVolumeToTables.values().stream().mapToInt(Set::size).sum());

        DdlException alterError = Assertions.assertThrows(DdlException.class,
                () -> starRocksAssert.ddl("ALTER TABLE test.t1 SET ('binlog_enable'='true')"));
        Assertions.assertTrue(alterError.getMessage().contains("shared-nothing"), alterError.getMessage());
    }

    @Test
    public void testBaseCompactionForbiddenTimeRangesForLakeTables() throws Exception {
        starRocksAssert.withTable("CREATE TABLE test.base_window_dup(k int) DUPLICATE KEY(k) "
                + "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES("
                + "'base_compaction_forbidden_time_ranges' = '* 8-20 * * *')");
        starRocksAssert.withTable("CREATE TABLE test.base_window_pk(k int NOT NULL, v int) PRIMARY KEY(k) "
                + "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES("
                + "'base_compaction_forbidden_time_ranges' = '* 8-20 * * *')");

        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        OlapTable dup = (OlapTable) metastore.getTable("test", "base_window_dup");
        OlapTable pk = (OlapTable) metastore.getTable("test", "base_window_pk");
        Assertions.assertEquals("* 8-20 * * *", dup.getBaseCompactionForbiddenTimeRanges());
        Assertions.assertEquals("* 8-20 * * *", pk.getBaseCompactionForbiddenTimeRanges());

        starRocksAssert.ddl("ALTER TABLE test.base_window_pk SET ("
                + "'base_compaction_forbidden_time_ranges' = '* 0-5 * * *')");
        Assertions.assertEquals("* 0-5 * * *", pk.getBaseCompactionForbiddenTimeRanges());
    }

    @Test
    public void testAlterDatabaseSetProperty() {
        boolean oldVal = Config.enable_storage_volume_access_check;
        Config.enable_storage_volume_access_check = false;
        try {
            testAlterDatabaseSetPropertyImpl();
        } finally {
            Config.enable_storage_volume_access_check = oldVal;
        }
    }

    private void testAlterDatabaseSetPropertyImpl() {
        String dbName = "db_for_alter_db_set_property";
        Assertions.assertDoesNotThrow(() -> starRocksAssert.withDatabase(dbName));

        DdlException ddlException = Assertions.assertThrows(DdlException.class, () -> starRocksAssert.ddl(
                String.format("ALTER DATABASE %s SET ('prop1' = 'value1')", dbName)));
        Assertions.assertEquals("Unknown properties: prop1", ddlException.getMessage());

        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        StorageVolumeMgr svMgr = GlobalStateMgr.getCurrentState().getStorageVolumeMgr();
        StorageVolume defaultSv = svMgr.getDefaultStorageVolume();

        Database db = metastore.getDb(dbName);
        String dbSvId = svMgr.getStorageVolumeIdOfDb(db.getId());
        Assertions.assertEquals(defaultSv.getId(), dbSvId);

        // Nothing changed
        Assertions.assertDoesNotThrow(() -> {
            starRocksAssert.ddl(
                    String.format("ALTER DATABASE %s SET ('storage_volume' = '%s')", dbName, defaultSv.getName()));
        });

        // Bind to a non-exist storage volume
        DdlException exception1 = Assertions.assertThrows(DdlException.class, () -> starRocksAssert.ddl(
                String.format("ALTER DATABASE %s SET ('storage_volume' = 'non-exist-storage-volume')", dbName)));
        Assertions.assertEquals("Storage volume non-exist-storage-volume does not exist", exception1.getMessage());

        Assertions.assertDoesNotThrow(() -> {
            starRocksAssert.ddl(
                    "CREATE STORAGE VOLUME hdfsvolDisabled type = HDFS locations = ('hdfs://localhost:8020/user/sv') PROPERTIES ('enabled'='false');");
        });
        StorageVolume hdfsSvDisabled = svMgr.getStorageVolumeByName("hdfsvolDisabled");
        Assertions.assertFalse(hdfsSvDisabled.getEnabled());

        // Bind to a disabled storage volume
        DdlException exception2 = Assertions.assertThrows(DdlException.class, () -> starRocksAssert.ddl(
                String.format("ALTER DATABASE %s SET ('storage_volume' = 'hdfsvolDisabled')", dbName)));
        Assertions.assertEquals("Storage volume hdfsvolDisabled is disabled", exception2.getMessage());

        Assertions.assertDoesNotThrow(() -> {
            starRocksAssert.ddl(
                    "CREATE STORAGE VOLUME hdfsvol type = HDFS locations = ('hdfs://localhost:8020/user/sv');");
        });
        StorageVolume hdfsSv = svMgr.getStorageVolumeByName("hdfsvol");
        Assertions.assertTrue(hdfsSv.getEnabled());

        // Bind to an enabled storage volume
        Assertions.assertDoesNotThrow(() -> {
            starRocksAssert.ddl(
                    String.format("ALTER DATABASE %s SET ('storage_volume' = '%s')", dbName, hdfsSv.getName()));
        });
        String dbSvId2 = svMgr.getStorageVolumeIdOfDb(db.getId());
        Assertions.assertEquals(hdfsSv.getId(), dbSvId2);
    }

    @Test
    public void testInvalidStatisticAutoCollectLeavesNoStorageVolumeBinding() throws Exception {
        StorageVolumeMgr svMgr = GlobalStateMgr.getCurrentState().getStorageVolumeMgr();
        int boundTables = svMgr.storageVolumeToTables.values().stream().mapToInt(Set::size).sum();

        CreateTableStmt stmt = (CreateTableStmt) UtFrameUtils.parseStmtWithNewParser(
                "CREATE TABLE test.t_invalid_auto_collect(k1 int) DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1 " +
                        "PROPERTIES ('enable_statistic_auto_collect' = 'off')", connectContext);
        DdlException exception = Assertions.assertThrows(DdlException.class,
                () -> GlobalStateMgr.getCurrentState().getLocalMetastore().createTable(stmt));
        Assertions.assertTrue(exception.getMessage().contains("enable_statistic_auto_collect"), exception.getMessage());
        Assertions.assertEquals(boundTables, svMgr.storageVolumeToTables.values().stream().mapToInt(Set::size).sum());
    }
}
