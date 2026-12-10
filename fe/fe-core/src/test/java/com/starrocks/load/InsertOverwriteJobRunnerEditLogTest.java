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

package com.starrocks.load;

import com.google.common.collect.Lists;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.DistributionInfo;
import com.starrocks.catalog.HashDistributionInfo;
import com.starrocks.catalog.LocalTablet;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PartitionInfo;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.Replica;
import com.starrocks.catalog.SinglePartitionInfo;
import com.starrocks.catalog.TableProperty;
import com.starrocks.catalog.TabletInvertedIndex;
import com.starrocks.catalog.TabletMeta;
import com.starrocks.common.Config;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.persist.InsertOverwriteStateChangeInfo;
import com.starrocks.persist.OperationType;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LocalMetastore;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.common.DmlException;
import com.starrocks.thrift.TStorageMedium;
import com.starrocks.thrift.TStorageType;
import com.starrocks.transaction.GlobalTransactionMgr;
import com.starrocks.transaction.PartitionCommitInfo;
import com.starrocks.transaction.TableCommitInfo;
import com.starrocks.transaction.TransactionState;
import com.starrocks.transaction.TransactionStatus;
import com.starrocks.type.IntegerType;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class InsertOverwriteJobRunnerEditLogTest {
    private static final String DB_NAME = "test_insert_overwrite_editlog";
    private static final String TABLE_NAME = "t1";

    private static final long INDEX_ID = 41007L;
    // Backend id used by the single replica of every tablet built in this test. The
    // replicas exist so that markTabletForceDelete has backend ids to record; they are
    // deliberately NOT registered in the tablet inverted index.
    private static final long BACKEND_ID = 20001L;

    private Database db;
    private OlapTable table;
    private long oldPartitionRetentionSecs;
    private long dbId;
    private long tableId;
    private long sourcePartitionId;
    private long sourcePhysicalPartitionId;
    private long tempPartitionId;
    private long tempPhysicalPartitionId;
    private long sourceTabletId;
    private long tempTabletId;

    @BeforeEach
    public void setUp() throws Exception {
        UtFrameUtils.setUpForPersistTest();
        oldPartitionRetentionSecs = Config.partition_recycle_retention_period_secs;
        Config.partition_recycle_retention_period_secs = 0;
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        dbId = GlobalStateMgr.getCurrentState().getNextId();
        tableId = GlobalStateMgr.getCurrentState().getNextId();
        sourcePartitionId = GlobalStateMgr.getCurrentState().getNextId();
        sourcePhysicalPartitionId = GlobalStateMgr.getCurrentState().getNextId();
        tempPartitionId = GlobalStateMgr.getCurrentState().getNextId();
        tempPhysicalPartitionId = GlobalStateMgr.getCurrentState().getNextId();
        sourceTabletId = GlobalStateMgr.getCurrentState().getNextId();
        tempTabletId = GlobalStateMgr.getCurrentState().getNextId();

        db = new Database(dbId, DB_NAME);
        metastore.unprotectCreateDb(db);
        table = createHashOlapTable(dbId, tableId, TABLE_NAME, sourcePartitionId, sourcePhysicalPartitionId,
                sourceTabletId);
        db.registerTableUnlocked(table);
        addTempPartition(dbId, table, sourcePartitionId, tempPartitionId, tempPhysicalPartitionId, tempTabletId,
                TABLE_NAME + "_tmp");
    }

    @AfterEach
    public void tearDown() {
        Config.partition_recycle_retention_period_secs = oldPartitionRetentionSecs;
        UtFrameUtils.tearDownForPersisTest();
    }

    @Test
    public void testDoCommitAndReplayCommitWithEditLog() throws Exception {
        InsertOverwriteJob job = new InsertOverwriteJob(2002L, db.getId(), table.getId(),
                Lists.newArrayList(sourcePartitionId), false);
        job.setJobState(InsertOverwriteJobState.OVERWRITE_RUNNING);
        job.setTmpPartitionIds(Lists.newArrayList(tempPartitionId));
        job.setSourcePartitionNames(Lists.newArrayList(TABLE_NAME));

        InsertOverwriteJobRunner runner = new InsertOverwriteJobRunner(job);
        runner.testDoCommit(false);

        Partition replaced = table.getPartition(TABLE_NAME);
        Assertions.assertNotNull(replaced);
        Assertions.assertEquals(tempPartitionId, replaced.getId());
        Assertions.assertFalse(table.existTempPartitions());

        resetTableForReplay();

        InsertOverwriteStateChangeInfo info = (InsertOverwriteStateChangeInfo) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_INSERT_OVERWRITE_STATE_CHANGE);
        Assertions.assertEquals(InsertOverwriteJobState.OVERWRITE_SUCCESS, info.getToState());
        Assertions.assertEquals(Lists.newArrayList(sourcePartitionId), info.getSourcePartitionIds());
        Assertions.assertEquals(Lists.newArrayList(tempPartitionId), info.getTmpPartitionIds());

        runner.replayStateChange(info);

        Partition replayed = table.getPartition(TABLE_NAME);
        Assertions.assertNotNull(replayed);
        Assertions.assertEquals(tempPartitionId, replayed.getId());
        Assertions.assertFalse(table.existTempPartitions());
    }

    @Test
    public void testDoCommitRejectsUnpublishedDataOnNonDefaultTempPhysicalPartition() {
        Partition tempPartition = addUnpublishedWriteToTempPhysicalPartition();
        InsertOverwriteJob job = new InsertOverwriteJob(2103L, dbId, tableId, List.of(sourcePartitionId), false);
        job.setJobState(InsertOverwriteJobState.OVERWRITE_RUNNING);
        job.setTmpPartitionIds(List.of(tempPartitionId));
        job.setSourcePartitionNames(List.of(TABLE_NAME));
        InsertOverwriteJobRunner runner = new InsertOverwriteJobRunner(job);

        DmlException ex = Assertions.assertThrows(DmlException.class, () -> runner.testDoCommit(false));
        Assertions.assertTrue(ex.getMessage().contains(
                "temp partition " + tempPartition.getName() + " still has committed transactions not visible"));
        Assertions.assertEquals(sourcePartitionId, table.getPartition(TABLE_NAME).getId());
        Assertions.assertSame(tempPartition, table.getPartition(TABLE_NAME + "_tmp", true));
    }

    @Test
    public void testReplayPreviouslyAcceptedOverwriteWithUnpublishedTempPhysicalPartition() throws Exception {
        Partition tempPartition = addUnpublishedWriteToTempPhysicalPartition();
        InsertOverwriteJob job = new InsertOverwriteJob(2104L, dbId, tableId, List.of(sourcePartitionId), false);
        job.setJobState(InsertOverwriteJobState.OVERWRITE_RUNNING);
        job.setSourcePartitionNames(List.of(TABLE_NAME));

        // An older FE could journal this swap while the transaction was still COMMITTED.
        InsertOverwriteStateChangeInfo recordedSwap = new InsertOverwriteStateChangeInfo(job.getJobId(),
                InsertOverwriteJobState.OVERWRITE_RUNNING, InsertOverwriteJobState.OVERWRITE_SUCCESS,
                List.of(sourcePartitionId), List.of(TABLE_NAME), List.of(tempPartitionId), job.getTxnId());
        GlobalStateMgr.getCurrentState().getEditLog().logInsertOverwriteStateChange(recordedSwap);
        InsertOverwriteStateChangeInfo replayedSwap = (InsertOverwriteStateChangeInfo) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_INSERT_OVERWRITE_STATE_CHANGE);
        new InsertOverwriteJobRunner(job).replayStateChange(replayedSwap);

        Assertions.assertSame(tempPartition, table.getPartition(TABLE_NAME));
        Assertions.assertFalse(table.existTempPartitions());
    }

    private Partition addUnpublishedWriteToTempPhysicalPartition() {
        Partition tempPartition = table.getPartition(TABLE_NAME + "_tmp", true);
        long secondPhysicalPartitionId = GlobalStateMgr.getCurrentState().getNextId();
        PhysicalPartition secondPhysicalPartition = new PhysicalPartition(secondPhysicalPartitionId, tempPartitionId,
                new MaterializedIndex(INDEX_ID, MaterializedIndex.IndexState.NORMAL));
        tempPartition.addSubPartition(secondPhysicalPartition);
        table.addPhysicalPartition(secondPhysicalPartition);
        Assertions.assertEquals(tempPhysicalPartitionId, tempPartition.getDefaultPhysicalPartition().getId());

        long txnId = GlobalStateMgr.getCurrentState().getNextId();
        TransactionState txnState = new TransactionState(dbId, List.of(tableId), txnId, "overwrite_temp_load", null,
                TransactionState.LoadJobSourceType.INSERT_STREAMING,
                new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, "127.0.0.1"), -1L, 600_000L);
        TableCommitInfo tableCommitInfo = new TableCommitInfo(tableId);
        tableCommitInfo.addPartitionCommitInfo(
                new PartitionCommitInfo(secondPhysicalPartitionId, secondPhysicalPartition.getNextVersion(), 0L));
        txnState.putIdToTableCommitInfo(tableId, tableCommitInfo);
        txnState.setCommitTime(System.currentTimeMillis());
        txnState.setTransactionStatus(TransactionStatus.COMMITTED);
        GlobalTransactionMgr txnMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
        txnMgr.replayUpsertTransactionState(txnState);
        Assertions.assertTrue(txnMgr.existCommittedTxns(dbId, tableId, secondPhysicalPartitionId));
        Assertions.assertFalse(txnMgr.existCommittedTxns(dbId, tableId, tempPartitionId));
        Assertions.assertFalse(txnMgr.existCommittedTxns(dbId, tableId, tempPhysicalPartitionId));
        return tempPartition;
    }

    @Test
    public void testGcAndReplayGCWithEditLog() throws Exception {
        InsertOverwriteJob job = new InsertOverwriteJob(2004L, db.getId(), table.getId(),
                Lists.newArrayList(sourcePartitionId), false);
        job.setJobState(InsertOverwriteJobState.OVERWRITE_RUNNING);
        job.setTmpPartitionIds(Lists.newArrayList(tempPartitionId));

        InsertOverwriteJobRunner runner = new InsertOverwriteJobRunner(job);
        runner.testGc(false);
        Assertions.assertFalse(table.existTempPartitions());

        addTempPartition(dbId, table, sourcePartitionId, tempPartitionId, tempPhysicalPartitionId, tempTabletId,
                TABLE_NAME + "_tmp");

        InsertOverwriteStateChangeInfo info = (InsertOverwriteStateChangeInfo) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_INSERT_OVERWRITE_STATE_CHANGE);
        Assertions.assertEquals(InsertOverwriteJobState.OVERWRITE_FAILED, info.getToState());
        Assertions.assertEquals(Lists.newArrayList(tempPartitionId), info.getTmpPartitionIds());
        runner.replayStateChange(info);

        Assertions.assertFalse(table.existTempPartitions());
    }

    /**
     * A swapped-in temp partition keeps its id, so a job that fails after the swap still lists it among its temp
     * partitions. gc() and its replay must leave that live partition and its tablets alone and drop only the
     * partitions that are still temp.
     */
    @Test
    public void testGcAndReplayGCKeepSwappedInPartition() throws Exception {
        // The swap the commit applies: the temp partition replaces the source one and keeps its id.
        table.replacePartition(dbId, TABLE_NAME, TABLE_NAME + "_tmp");
        long remainingTempPartitionId = GlobalStateMgr.getCurrentState().getNextId();
        long remainingTempPhysicalPartitionId = GlobalStateMgr.getCurrentState().getNextId();
        long remainingTempTabletId = GlobalStateMgr.getCurrentState().getNextId();
        addTempPartition(dbId, table, tempPartitionId, remainingTempPartitionId, remainingTempPhysicalPartitionId,
                remainingTempTabletId, TABLE_NAME + "_tmp2");
        InsertOverwriteJob job = new InsertOverwriteJob(2011L, db.getId(), table.getId(),
                Lists.newArrayList(sourcePartitionId), false);
        job.setJobState(InsertOverwriteJobState.OVERWRITE_FAILED);
        job.setTmpPartitionIds(Lists.newArrayList(tempPartitionId, remainingTempPartitionId));

        InsertOverwriteJobRunner runner = new InsertOverwriteJobRunner(job);
        // A failed job runs gc().
        runner.handle();

        Assertions.assertEquals(tempPartitionId, table.getPartition(TABLE_NAME).getId());
        Assertions.assertFalse(table.existTempPartitions());
        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        Assertions.assertFalse(invertedIndex.tabletForceDelete(tempTabletId, BACKEND_ID));
        Assertions.assertTrue(invertedIndex.tabletForceDelete(remainingTempTabletId, BACKEND_ID));

        addTempPartition(dbId, table, tempPartitionId, remainingTempPartitionId, remainingTempPhysicalPartitionId,
                remainingTempTabletId, TABLE_NAME + "_tmp2");
        InsertOverwriteStateChangeInfo info = (InsertOverwriteStateChangeInfo) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_INSERT_OVERWRITE_STATE_CHANGE);
        Assertions.assertEquals(InsertOverwriteJobState.OVERWRITE_FAILED, info.getToState());
        runner.replayStateChange(info);

        Assertions.assertEquals(tempPartitionId, table.getPartition(TABLE_NAME).getId());
        Assertions.assertFalse(table.existTempPartitions());
    }

    @Test
    public void testDoCommitMarksSourceTabletsForceDelete() {
        InsertOverwriteJob job = new InsertOverwriteJob(2007L, db.getId(), table.getId(),
                Lists.newArrayList(sourcePartitionId), false);
        job.setJobState(InsertOverwriteJobState.OVERWRITE_RUNNING);
        job.setTmpPartitionIds(Lists.newArrayList(tempPartitionId));
        job.setSourcePartitionNames(Lists.newArrayList(TABLE_NAME));

        InsertOverwriteJobRunner runner = new InsertOverwriteJobRunner(job);
        runner.testDoCommit(false);

        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        // the swapped-out source tablets must be marked so BE drops them directly
        // instead of moving them to trash
        Assertions.assertTrue(invertedIndex.tabletForceDelete(sourceTabletId, BACKEND_ID));
        // the tablets of the new (previously temp) partition are live and must never
        // be marked
        Assertions.assertFalse(invertedIndex.tabletForceDelete(tempTabletId, BACKEND_ID));
    }

    @Test
    public void testPostCommitFailureDoesNotFailCommittedJob() {
        InsertStmt insertStmt = mock(InsertStmt.class);
        when(insertStmt.getTargetPartitionIds()).thenReturn(Lists.newArrayList(sourcePartitionId));
        // doCommit's critical section never touches insertStmt for a non-dynamic job,
        // so this throws exactly inside postCommit's statistics collection
        when(insertStmt.getTxnId()).thenThrow(new RuntimeException("injected post-commit failure"));

        InsertOverwriteJob job = new InsertOverwriteJob(2008L, insertStmt, db.getId(), table.getId(),
                0L, false);
        job.setJobState(InsertOverwriteJobState.OVERWRITE_RUNNING);
        job.setTmpPartitionIds(Lists.newArrayList(tempPartitionId));
        job.setSourcePartitionNames(Lists.newArrayList(TABLE_NAME));

        InsertOverwriteJobRunner runner = new InsertOverwriteJobRunner(job, null, null);
        // the swap is journaled before post-commit work runs; a post-commit failure
        // must not escape doCommit, otherwise the job would be routed to gc(), which
        // would drop the partitions that just became live
        Assertions.assertDoesNotThrow(() -> runner.testDoCommit(false));

        Partition replaced = table.getPartition(TABLE_NAME);
        Assertions.assertNotNull(replaced);
        Assertions.assertEquals(tempPartitionId, replaced.getId());
        Assertions.assertFalse(table.existTempPartitions());
        // marking precedes the failing statistics collection, so it must have happened
        Assertions.assertTrue(GlobalStateMgr.getCurrentState().getTabletInvertedIndex()
                .tabletForceDelete(sourceTabletId, BACKEND_ID));
    }

    @Test
    public void testGcWritesNoFailedJournalWhenTableDroppedDuringLockWait() throws Exception {
        InsertOverwriteJob job = new InsertOverwriteJob(2010L, db.getId(), table.getId(),
                Lists.newArrayList(sourcePartitionId), false);
        job.setJobState(InsertOverwriteJobState.OVERWRITE_FAILED);
        job.setTmpPartitionIds(Lists.newArrayList(tempPartitionId));
        InsertOverwriteJobRunner runner = new InsertOverwriteJobRunner(job);

        // hold the table WRITE lock so that gc() passes its pre-lock existence check and
        // parks on the lock, then drop the table while it waits — exactly the interleaving
        // of a concurrent DROP TABLE winning the race against gc()
        Locker blocker = new Locker();
        Assertions.assertTrue(blocker.lockTableAndCheckDbExist(db, tableId, LockType.WRITE));
        AtomicReference<Throwable> gcFailure = new AtomicReference<>();
        Thread gcThread = new Thread(() -> {
            try {
                runner.testGc(false);
            } catch (Throwable t) {
                gcFailure.set(t);
            }
        });
        try {
            gcThread.start();
            long deadlineMs = System.currentTimeMillis() + 30_000;
            while (gcThread.isAlive() && gcThread.getState() != Thread.State.WAITING
                    && gcThread.getState() != Thread.State.TIMED_WAITING) {
                Assertions.assertTrue(System.currentTimeMillis() < deadlineMs,
                        "gc() never parked on the table WRITE lock");
                Thread.sleep(10);
            }
            db.dropTable(TABLE_NAME);
        } finally {
            blocker.unLockTableWithIntensiveDbLock(db.getId(), tableId, LockType.WRITE);
        }
        gcThread.join(60_000);
        Assertions.assertFalse(gcThread.isAlive());
        Assertions.assertNull(gcFailure.get());

        // the cleanup must not have run through the reference resolved before the lock:
        // the dropped table's tablets must not be marked for force delete
        Assertions.assertFalse(GlobalStateMgr.getCurrentState().getTabletInvertedIndex()
                .tabletForceDelete(tempTabletId, BACKEND_ID));

        // and no FAILED entry may be journaled for the dropped table: ordered after the
        // DROP TABLE entry, it would kill every FE that replays it
        Exception e = Assertions.assertThrows(Exception.class, () -> UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_INSERT_OVERWRITE_STATE_CHANGE));
        Assertions.assertTrue(e.getMessage().contains("queue is empty"), e.getMessage());
    }

    @Test
    public void testReplayFailedStateChangeToleratesDroppedTable() {
        // the journal stream can legally contain "DROP TABLE t" followed by an
        // OVERWRITE_FAILED state change for t (see the test above). Replay must treat
        // the missing table as "nothing left to clean up" instead of failing, which
        // would make every replaying FE exit.
        InsertOverwriteJob job = new InsertOverwriteJob(2011L, db.getId(), table.getId(),
                Lists.newArrayList(sourcePartitionId), false);
        job.setJobState(InsertOverwriteJobState.OVERWRITE_RUNNING);
        InsertOverwriteStateChangeInfo info = new InsertOverwriteStateChangeInfo(2011L,
                InsertOverwriteJobState.OVERWRITE_RUNNING, InsertOverwriteJobState.OVERWRITE_FAILED,
                Lists.newArrayList(sourcePartitionId), null, Lists.newArrayList(tempPartitionId), -1L);

        db.dropTable(TABLE_NAME);

        InsertOverwriteJobRunner runner = new InsertOverwriteJobRunner(job);
        Assertions.assertDoesNotThrow(() -> runner.replayStateChange(info));
        Assertions.assertEquals(InsertOverwriteJobState.OVERWRITE_FAILED, job.getJobState());
    }

    @Test
    public void testReplayFailedStateChangeToleratesDroppedDb() {
        long droppedDbId = GlobalStateMgr.getCurrentState().getNextId();
        InsertOverwriteJob job = new InsertOverwriteJob(2012L, droppedDbId, table.getId(),
                Lists.newArrayList(sourcePartitionId), false);
        job.setJobState(InsertOverwriteJobState.OVERWRITE_RUNNING);
        InsertOverwriteStateChangeInfo info = new InsertOverwriteStateChangeInfo(2012L,
                InsertOverwriteJobState.OVERWRITE_RUNNING, InsertOverwriteJobState.OVERWRITE_FAILED,
                Lists.newArrayList(sourcePartitionId), null, Lists.newArrayList(tempPartitionId), -1L);

        InsertOverwriteJobRunner runner = new InsertOverwriteJobRunner(job);
        Assertions.assertDoesNotThrow(() -> runner.replayStateChange(info));
        Assertions.assertEquals(InsertOverwriteJobState.OVERWRITE_FAILED, job.getJobState());
    }

    @Test
    public void testGcAbortsDynamicTxnWhenTableDropped() throws Exception {
        long txnId = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().beginTransaction(
                dbId, Lists.newArrayList(tableId), "test_dynamic_overwrite_gc_abort",
                new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, "127.0.0.1"),
                TransactionState.LoadJobSourceType.INSERT_STREAMING, 600);

        InsertOverwriteJob job = new InsertOverwriteJob(2009L, db.getId(), table.getId(), null, true);
        job.setJobState(InsertOverwriteJobState.OVERWRITE_FAILED);
        job.setTxnId(txnId);

        // drop the target table so gc() hits the early table-not-exist exit
        db.dropTable(TABLE_NAME);

        InsertOverwriteJobRunner runner = new InsertOverwriteJobRunner(job);
        Assertions.assertThrows(DmlException.class, () -> runner.testGc(false));

        // the PREPARE transaction must not leak until the txn timeout checker reaps
        // it: gc() aborts it even though the table is gone
        TransactionState txnState = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                .getTransactionState(dbId, txnId);
        Assertions.assertNotNull(txnState);
        Assertions.assertEquals(TransactionStatus.ABORTED, txnState.getTransactionStatus());
    }

    private static OlapTable createHashOlapTable(long dbId, long tableId, String tableName, long partitionId,
                                                 long physicalPartitionId, long tabletId) {
        List<Column> columns = new ArrayList<>();
        Column col1 = new Column("k1", IntegerType.BIGINT);
        col1.setIsKey(true);
        columns.add(col1);
        columns.add(new Column("k2", IntegerType.BIGINT));

        PartitionInfo partitionInfo = new SinglePartitionInfo();
        partitionInfo.setDataProperty(partitionId, com.starrocks.catalog.DataProperty.DEFAULT_DATA_PROPERTY);
        partitionInfo.setReplicationNum(partitionId, (short) 1);

        DistributionInfo distributionInfo = new HashDistributionInfo(1, List.of(col1));

        MaterializedIndex baseIndex = new MaterializedIndex(INDEX_ID, MaterializedIndex.IndexState.NORMAL);
        LocalTablet tablet = new LocalTablet(tabletId);
        tablet.addReplica(new Replica(tabletId + 10000L, BACKEND_ID, Replica.ReplicaState.NORMAL, 1L, 0), false);
        TabletMeta tabletMeta = new TabletMeta(dbId, tableId, partitionId, INDEX_ID, TStorageMedium.HDD);
        baseIndex.addTablet(tablet, tabletMeta);

        Partition partition = new Partition(partitionId, physicalPartitionId, tableName, baseIndex, distributionInfo);

        OlapTable olapTable = new OlapTable(tableId, tableName, columns, KeysType.DUP_KEYS,
                partitionInfo, distributionInfo);
        olapTable.setIndexMeta(INDEX_ID, tableName, columns, 0, 0, (short) 1, TStorageType.COLUMN, KeysType.DUP_KEYS);
        olapTable.setBaseIndexMetaId(INDEX_ID);
        olapTable.setDefaultDistributionInfo(distributionInfo);
        olapTable.addPartition(partition);
        olapTable.setTableProperty(new TableProperty(new HashMap<>()));
        return olapTable;
    }

    private static void addTempPartition(long dbId, OlapTable table, long sourcePartitionId, long partitionId,
                                         long physicalPartitionId, long tabletId, String partitionName) {
        MaterializedIndex baseIndex = new MaterializedIndex(INDEX_ID, MaterializedIndex.IndexState.NORMAL);
        LocalTablet tablet = new LocalTablet(tabletId);
        tablet.addReplica(new Replica(tabletId + 10000L, BACKEND_ID, Replica.ReplicaState.NORMAL, 1L, 0), false);
        TabletMeta tabletMeta = new TabletMeta(dbId, table.getId(), partitionId, INDEX_ID, TStorageMedium.HDD);
        baseIndex.addTablet(tablet, tabletMeta);

        DistributionInfo distributionInfo = table.getDefaultDistributionInfo();
        Partition partition = new Partition(partitionId, physicalPartitionId, partitionName, baseIndex,
                distributionInfo);

        table.addTempPartition(partition);
        table.getPartitionInfo().addPartition(partitionId,
                table.getPartitionInfo().getDataProperty(sourcePartitionId),
                table.getPartitionInfo().getReplicationNum(sourcePartitionId));
    }

    private void resetTableForReplay() {
        GlobalStateMgr.getCurrentState().getRecycleBin().removePartitionFromRecycleBin(sourcePartitionId);
        GlobalStateMgr.getCurrentState().getRecycleBin().removePartitionFromRecycleBin(tempPartitionId);
        table.dropPartition(dbId, TABLE_NAME, true);
        GlobalStateMgr.getCurrentState().getRecycleBin().removePartitionFromRecycleBin(tempPartitionId);

        Partition sourcePartition = buildPartition(dbId, table, sourcePartitionId, sourcePhysicalPartitionId,
                sourceTabletId, TABLE_NAME);
        table.addPartition(sourcePartition);
        table.getPartitionInfo().addPartition(sourcePartitionId,
                com.starrocks.catalog.DataProperty.DEFAULT_DATA_PROPERTY, (short) 1);

        addTempPartition(dbId, table, sourcePartitionId, tempPartitionId, tempPhysicalPartitionId, tempTabletId,
                TABLE_NAME + "_tmp");
    }

    private static Partition buildPartition(long dbId, OlapTable table, long partitionId, long physicalPartitionId,
                                            long tabletId, String partitionName) {
        MaterializedIndex baseIndex = new MaterializedIndex(INDEX_ID, MaterializedIndex.IndexState.NORMAL);
        LocalTablet tablet = new LocalTablet(tabletId);
        tablet.addReplica(new Replica(tabletId + 10000L, BACKEND_ID, Replica.ReplicaState.NORMAL, 1L, 0), false);
        TabletMeta tabletMeta = new TabletMeta(dbId, table.getId(), partitionId, INDEX_ID, TStorageMedium.HDD);
        baseIndex.addTablet(tablet, tabletMeta);
        DistributionInfo distributionInfo = table.getDefaultDistributionInfo();
        return new Partition(partitionId, physicalPartitionId, partitionName, baseIndex, distributionInfo);
    }
}
