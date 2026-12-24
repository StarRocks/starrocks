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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/test/java/org/apache/doris/catalog/DropPartitionTest.java

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.catalog;

import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ExceptionChecker;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.DDLStmtExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.AlterTableStmt;
import com.starrocks.sql.ast.CreateDbStmt;
import com.starrocks.sql.ast.CreateTableStmt;
import com.starrocks.sql.ast.DropTableStmt;
import com.starrocks.sql.ast.RecoverPartitionStmt;
import com.starrocks.transaction.PartitionCommitInfo;
import com.starrocks.transaction.TableCommitInfo;
import com.starrocks.transaction.TransactionState;
import com.starrocks.transaction.TransactionStatus;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

public class DropPartitionTest {
    private static ConnectContext connectContext;

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();

        // create connect context
        connectContext = UtFrameUtils.createDefaultCtx();
        // create database
        String createDbStmtStr = "create database test;";
        createDb(createDbStmtStr);
    }

    private static void waitPartitionClearFinished(long id, long time) {
        while (GlobalStateMgr.getCurrentState().getRecycleBin().getRecyclePartitionInfo(id) != null) {
            GlobalStateMgr.getCurrentState().getRecycleBin().erasePartition(time);
            try {
                Thread.sleep(100);
            } catch (Exception ignore) {
            }
        }
    }

    private static void createDb(String sql) throws Exception {
        CreateDbStmt createDbStmt = (CreateDbStmt) UtFrameUtils.parseStmtWithNewParser(sql, connectContext);
        GlobalStateMgr.getCurrentState().getLocalMetastore().createDb(createDbStmt.getFullDbName());
    }

    @BeforeEach
    public void createTable() throws Exception {
        String createTableStr = "create table test.tbl1(d1 date, k1 int, k2 bigint) duplicate key(d1, k1) "
                + "PARTITION BY RANGE(d1) (PARTITION p20210201 VALUES [('2021-02-01'), ('2021-02-02')),"
                + "PARTITION p20210202 VALUES [('2021-02-02'), ('2021-02-03')),"
                + "PARTITION p20210203 VALUES [('2021-02-03'), ('2021-02-04'))) distributed by hash(k1) "
                + "buckets 1 properties('replication_num' = '1');";
        CreateTableStmt createTableStmt = (CreateTableStmt) UtFrameUtils.parseStmtWithNewParser(createTableStr, connectContext);
        StarRocksAssert.utCreateTableWithRetry(createTableStmt);
    }

    @AfterEach
    public void dropTable() throws Exception {
        String dropTableStr = "drop table if exists test.tbl1 force";
        DropTableStmt dropTableStmt = (DropTableStmt) UtFrameUtils.parseStmtWithNewParser(dropTableStr, connectContext);
        StarRocksAssert.utDropTableWithRetry(dropTableStmt);
    }

    private void dropPartition(String sql) throws Exception {
        AlterTableStmt alterTableStmt = (AlterTableStmt) UtFrameUtils.parseStmtWithNewParser(sql, connectContext);
        DDLStmtExecutor.execute(alterTableStmt, connectContext);
    }

    @Test
    public void testNormalDropPartition() throws Exception {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "tbl1");
        Partition partition = table.getPartition("p20210201");
        long tabletId = partition.getDefaultPhysicalPartition().getLatestBaseIndex().getTablets().get(0).getId();
        String dropPartitionSql = " alter table test.tbl1 drop partition p20210201;";
        dropPartition(dropPartitionSql);
        List<Replica> replicaList =
                GlobalStateMgr.getCurrentState().getTabletInvertedIndex().getReplicasByTabletId(tabletId);
        partition = table.getPartition("p20210201");
        Assertions.assertEquals(1, replicaList.size());
        Assertions.assertNull(partition);
        String recoverPartitionSql = "recover partition p20210201 from test.tbl1";
        RecoverPartitionStmt recoverPartitionStmt =
                (RecoverPartitionStmt) UtFrameUtils.parseStmtWithNewParser(recoverPartitionSql, connectContext);
        GlobalStateMgr.getCurrentState().getLocalMetastore().recoverPartition(recoverPartitionStmt);
        partition = table.getPartition("p20210201");
        Assertions.assertNotNull(partition);
        Assertions.assertEquals("p20210201", partition.getName());
    }

    @Test
    public void testForceDropPartition() throws Exception {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "tbl1");
        Partition partition = table.getPartition("p20210202");
        long partitionId = partition.getId();
        long tabletId = partition.getDefaultPhysicalPartition().getLatestBaseIndex().getTablets().get(0).getId();
        String dropPartitionSql = " alter table test.tbl1 drop partition p20210202 force;";
        dropPartition(dropPartitionSql);
        List<Replica> replicaList;
        replicaList = GlobalStateMgr.getCurrentState().getTabletInvertedIndex().getReplicasByTabletId(tabletId);
        partition = table.getPartition("p20210202");
        Assertions.assertFalse(replicaList.isEmpty());
        Assertions.assertNull(partition);
        // a user's force drop keeps nothing: the next recycle bin pass erases the partition
        Assertions.assertEquals(0,
                GlobalStateMgr.getCurrentState().getRecycleBin().getRecyclePartitionInfo(partitionId).getRetentionPeriod());
        String recoverPartitionSql = "recover partition p20210202 from test.tbl1";
        RecoverPartitionStmt recoverPartitionStmt =
                (RecoverPartitionStmt) UtFrameUtils.parseStmtWithNewParser(recoverPartitionSql, connectContext);
        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "No partition named 'p20210202' in recycle bin that belongs to table 'tbl1'",
                () -> GlobalStateMgr.getCurrentState().getLocalMetastore().recoverPartition(recoverPartitionStmt));

        GlobalStateMgr.getCurrentState().getRecycleBin().erasePartition(System.currentTimeMillis());
        waitPartitionClearFinished(partitionId, System.currentTimeMillis());
        replicaList = GlobalStateMgr.getCurrentState().getTabletInvertedIndex().getReplicasByTabletId(tabletId);
        Assertions.assertTrue(replicaList.isEmpty());
    }

    @Test
    public void testDropPartitionWithCommittedTxn() throws Exception {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "tbl1");

        // a load into p20210201 is committed but not published yet
        PhysicalPartition physicalPartition = table.getPartition("p20210201").getDefaultPhysicalPartition();
        long txnId = GlobalStateMgr.getCurrentState().getNextId();
        List<Long> tableIds = List.of(table.getId());
        TransactionState.TxnCoordinator coordinator =
                new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, "127.0.0.1");
        TransactionState txnState = new TransactionState(db.getId(), tableIds, txnId, "load_p20210201", null,
                TransactionState.LoadJobSourceType.INSERT_STREAMING, coordinator, -1L, 600_000L);
        PartitionCommitInfo partitionCommitInfo =
                new PartitionCommitInfo(physicalPartition.getId(), physicalPartition.getNextVersion(), 0L);
        TableCommitInfo tableCommitInfo = new TableCommitInfo(table.getId());
        tableCommitInfo.addPartitionCommitInfo(partitionCommitInfo);
        txnState.putIdToTableCommitInfo(table.getId(), tableCommitInfo);
        txnState.setCommitTime(System.currentTimeMillis());
        txnState.setTransactionStatus(TransactionStatus.COMMITTED);
        GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().replayUpsertTransactionState(txnState);

        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "There are still some transactions in the COMMITTED state waiting to be completed. " +
                        "The partition [p20210201] cannot be dropped.",
                () -> dropPartition("alter table test.tbl1 drop partition p20210201"));
        Assertions.assertNotNull(table.getPartition("p20210201"));

        // the load holds back no other partition
        dropPartition("alter table test.tbl1 drop partition p20210202");
        Assertions.assertNull(table.getPartition("p20210202"));

        dropPartition("alter table test.tbl1 drop partition p20210201 force");
        Assertions.assertNull(table.getPartition("p20210201"));
    }

    @Test
    public void testDropPartitionAndReserveTablets() throws Exception {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "tbl1");
        Partition partition = table.getPartition("p20210203");
        long tabletId = partition.getDefaultPhysicalPartition().getLatestBaseIndex().getTablets().get(0).getId();
        table.dropPartitionAndReserveTablet("p20210203");
        List<Replica> replicaList =
                GlobalStateMgr.getCurrentState().getTabletInvertedIndex().getReplicasByTabletId(tabletId);
        partition = table.getPartition("p20210203");
        Assertions.assertEquals(1, replicaList.size());
        Assertions.assertNull(partition);
    }

    @Test
    public void testNormalDropMultiRangePartition() throws Exception {
        String dbName = "test";
        String tableName = "tbl1";
        String dropPartitionSql = "alter table %s.%s DROP PARTITIONS " +
                "IF EXISTS START(\"2021-02-01\") END(\"2021-02-03\") EVERY (INTERVAL 1 DAY);";
        checkNormalDropPartitions(dbName, tableName, dropPartitionSql);
    }

    @Test
    public void testForceDropMultiRangePartition() throws Exception {
        String dropPartitionSql = "alter table test.tbl1 DROP PARTITIONS " +
                "IF EXISTS START(\"2021-02-01\") END(\"2021-02-03\") EVERY (INTERVAL 1 DAY) force;";
        checkForceDropPartitions(dropPartitionSql);
    }

    @Test
    public void testNormalDropIdentifierListPartition() throws Exception {
        String dbName = "test";
        String tableName = "tbl1";
        String dropPartitionSql = "alter table %s.%s DROP PARTITIONS " +
                "IF EXISTS (p20210201,p20210202) ";
        checkNormalDropPartitions(dbName, tableName, dropPartitionSql);
    }

    @Test
    public void testForceDropIdentifierListPartition() throws Exception {
        String dropPartitionSql = "alter table test.tbl1 DROP PARTITIONS " +
                "IF EXISTS (p20210201,p20210202) force;";
        checkForceDropPartitions(dropPartitionSql);
    }

    private void checkNormalDropPartitions(String dbName, String tableName, String dropPartitionSql) throws Exception {
        List<String> partitionNames = new ArrayList<>();
        partitionNames.add("p20210201");
        partitionNames.add("p20210202");
        List<Long> tabletIds = new ArrayList<>();
        for (String partitionName : partitionNames) {
            Table table = getTable(dbName, tableName);
            Partition partition = table.getPartition(partitionName);
            long tabletId = partition.getDefaultPhysicalPartition().getLatestBaseIndex().getTablets().get(0).getId();
            tabletIds.add(tabletId);
        }
        dropPartition(String.format(dropPartitionSql, dbName, tableName));
        for (int i = 0; i < partitionNames.size(); i++) {
            String partitionName = partitionNames.get(i);
            long tabletId = tabletIds.get(i);
            checkBeforeDrop(dbName, tableName, partitionName, tabletId);
            checkAfterRecover(dbName, tableName, partitionName);
        }
    }

    private void checkForceDropPartitions(String dropPartitionSql) throws Exception {
        List<String> partitionNames = new ArrayList<>();
        List<Long> tabletIds = new ArrayList<>();
        List<Long> paritionIds = new ArrayList<>();
        String dbName = "test";
        String tableName = "tbl1";
        partitionNames.add("p20210201");
        partitionNames.add("p20210202");
        for (String partitionName : partitionNames) {
            Table table = getTable(dbName, tableName);
            Partition partition = table.getPartition(partitionName);
            long tabletId = partition.getDefaultPhysicalPartition().getLatestBaseIndex().getTablets().get(0).getId();
            tabletIds.add(tabletId);
            paritionIds.add(partition.getId());
        }
        dropPartition(dropPartitionSql);
        Table table = getTable(dbName, tableName);
        for (int i = 0; i < partitionNames.size(); i++) {
            String partitionName = partitionNames.get(i);
            long tabletId = tabletIds.get(i);
            List<Replica> replicaList =
                    GlobalStateMgr.getCurrentState().getTabletInvertedIndex().getReplicasByTabletId(tabletId);
            Partition partition = table.getPartition(partitionName);
            Assertions.assertFalse(replicaList.isEmpty());
            Assertions.assertNull(partition);
            String recoverPartitionSql = "recover partition %s from test.tbl1";
            RecoverPartitionStmt recoverPartitionStmt =
                    (RecoverPartitionStmt) UtFrameUtils.parseStmtWithNewParser(String.format(recoverPartitionSql,
                            partitionName), connectContext);
            ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                    String.format("No partition named '%s' in recycle bin that belongs to table '%s'", partitionName, "tbl1"),
                    () -> GlobalStateMgr.getCurrentState().getLocalMetastore().recoverPartition(recoverPartitionStmt));
        }
        GlobalStateMgr.getCurrentState().getRecycleBin().erasePartition(System.currentTimeMillis());
        for (long partId : paritionIds) {
            waitPartitionClearFinished(partId, System.currentTimeMillis());
        }
        for (int i = 0; i < partitionNames.size(); i++) {
            long tabletId = tabletIds.get(i);
            List<Replica> replicaList = GlobalStateMgr.getCurrentState().getTabletInvertedIndex().getReplicasByTabletId(tabletId);
            Assertions.assertTrue(replicaList.isEmpty());
        }
    }

    private void checkBeforeDrop(String dbName, String tableName, String partitionName, long tabletId) {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbName);
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), tableName);
        List<Replica> replicaList =
                GlobalStateMgr.getCurrentState().getTabletInvertedIndex().getReplicasByTabletId(tabletId);
        Partition partition = table.getPartition(partitionName);
        Assertions.assertEquals(1, replicaList.size());
        Assertions.assertNull(partition);
    }

    private void checkAfterRecover(String dbName, String tableName, String partitionName) throws Exception {
        Partition partition = recoverPartition(dbName, tableName, partitionName);
        Assertions.assertNotNull(partition);
        Assertions.assertEquals(partitionName, partition.getName());
    }

    private Partition recoverPartition(String db, String table, String partitionName) throws Exception {
        String recoverPartitionSql = String.format("recover partition %s from %s.%s", partitionName, db, table);
        RecoverPartitionStmt recoverPartitionStmt =
                (RecoverPartitionStmt) UtFrameUtils.parseStmtWithNewParser(recoverPartitionSql, connectContext);
        GlobalStateMgr.getCurrentState().getLocalMetastore().recoverPartition(recoverPartitionStmt);
        return getTable(db, table).getPartition(partitionName);
    }

    private Table getTable(String dbName, String tableName) {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbName);
        return (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), tableName);
    }

    @Test
    public void testDropPartitionWithRetention() {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "tbl1");

        // partition is not in recycle bin
        Assertions.assertTrue(GlobalStateMgr.getCurrentState().getRecycleBin().getPartitions(table.getId()).isEmpty());

        Partition partition = table.getPartition("p20210203");
        table.dropPartitionWithRetention(db.getId(), "p20210203", 100);
        partition = table.getPartition("p20210203");

        // after drop with retention, partition is put into recycle bin
        Assertions.assertFalse(GlobalStateMgr.getCurrentState().getRecycleBin().getPartitions(table.getId()).isEmpty());
        // but partition has been removed from inner state
        Assertions.assertNull(partition);
    }

    @Test
    public void testTTLDropPartitionKeepsTabletsForRetentionPeriod() throws Exception {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "tbl1");
        Partition partition = table.getPartition("p20210201");
        long partitionId = partition.getId();
        long tabletId = partition.getDefaultPhysicalPartition().getLatestBaseIndex().getTablets().get(0).getId();

        // every partition of tbl1 is outside this condition
        String alterSql = "alter table test.tbl1 set ('partition_retention_condition' = " +
                "'d1 >= current_date() - interval 1 month')";
        AlterTableStmt alterTableStmt = (AlterTableStmt) UtFrameUtils.parseStmtWithNewParser(alterSql, connectContext);
        DDLStmtExecutor.execute(alterTableStmt, connectContext);
        GlobalStateMgr.getCurrentState().getDynamicPartitionScheduler()
                .executePartitionTTLForTable(db.getId(), table.getId());
        Assertions.assertNull(table.getPartition("p20210201"));

        // the partition is non-recoverable, but kept for partition_recycle_retention_period_secs
        CatalogRecycleBin recycleBin = GlobalStateMgr.getCurrentState().getRecycleBin();
        RecyclePartitionInfo recycled = recycleBin.getRecyclePartitionInfo(partitionId);
        Assertions.assertNotNull(recycled);
        Assertions.assertFalse(recycled.isRecoverable());
        Assertions.assertEquals(Config.partition_recycle_retention_period_secs, recycled.getRetentionPeriod());
        String recoverPartitionSql = "recover partition p20210201 from test.tbl1";
        RecoverPartitionStmt recoverPartitionStmt =
                (RecoverPartitionStmt) UtFrameUtils.parseStmtWithNewParser(recoverPartitionSql, connectContext);
        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "No partition named 'p20210201' in recycle bin that belongs to table 'tbl1'",
                () -> GlobalStateMgr.getCurrentState().getLocalMetastore().recoverPartition(recoverPartitionStmt));

        // a recycle bin pass within the retention period keeps the tablets
        long now = System.currentTimeMillis();
        recycleBin.erasePartition(now);
        Assertions.assertNotNull(recycleBin.getRecyclePartitionInfo(partitionId));
        Assertions.assertFalse(
                GlobalStateMgr.getCurrentState().getTabletInvertedIndex().getReplicasByTabletId(tabletId).isEmpty());

        // once the retention period has passed, the partition is erased
        waitPartitionClearFinished(partitionId, now + recycled.getRetentionPeriod() * 1000L + 1000L);
        Assertions.assertTrue(
                GlobalStateMgr.getCurrentState().getTabletInvertedIndex().getReplicasByTabletId(tabletId).isEmpty());
    }
}
