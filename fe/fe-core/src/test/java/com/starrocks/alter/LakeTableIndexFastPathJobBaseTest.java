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

import com.starrocks.catalog.Column;
import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.Index;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.SchemaInfo;
import com.starrocks.catalog.Tablet;
import com.starrocks.common.Config;
import com.starrocks.lake.LakeTablet;
import com.starrocks.lake.Utils;
import com.starrocks.lake.compaction.CompactionMgr;
import com.starrocks.lake.compaction.PartitionIdentifier;
import com.starrocks.lake.compaction.Quantiles;
import com.starrocks.persist.EditLog;
import com.starrocks.persist.WALApplier;
import com.starrocks.proto.TxnTypePB;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.VariableMgr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LeaderLease;
import com.starrocks.server.LocalMetastore;
import com.starrocks.server.MetadataMgr;
import com.starrocks.server.NodeMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.ast.IndexDef;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.SystemInfoService;
import com.starrocks.task.AgentBatchTask;
import com.starrocks.task.AgentTask;
import com.starrocks.task.AgentTaskExecutor;
import com.starrocks.task.AgentTaskQueue;
import com.starrocks.task.AlterReplicaTask;
import com.starrocks.thrift.TAlterTabletReqV2;
import com.starrocks.thrift.TStorageType;
import com.starrocks.thrift.TTabletSchema;
import com.starrocks.thrift.TTaskType;
import com.starrocks.transaction.GlobalTransactionMgr;
import com.starrocks.transaction.GtidGenerator;
import com.starrocks.transaction.TransactionIdGenerator;
import com.starrocks.transaction.TransactionState;
import com.starrocks.transaction.TransactionStatus;
import com.starrocks.warehouse.Warehouse;
import com.starrocks.warehouse.cngroup.CRAcquireContext;
import com.starrocks.warehouse.cngroup.ComputeResource;
import com.starrocks.warehouse.cngroup.ComputeResourceProvider;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Tests for {@link LakeTableIndexFastPathJobBase} lifecycle methods.
 *
 * <p>Covers getInfo, getTransactionId, replay branches, cancelImpl, plus the
 * lifecycle hooks runPendingJob / runWaitingTxnJob / runRunningJob /
 * runFinishedRewritingJob, lakePublishVersion, and the dispatchAllTasks /
 * updateNextVersion internals (called via reflection).
 *
 * <p>{@link LakeTableAddIndexJob} is used as a concrete instantiation of the
 * abstract base.
 */
public class LakeTableIndexFastPathJobBaseTest {
    private static final LeaderLease TEST_LEADER_LEASE = new LeaderLease(10L, 1L);

    /** An ADD INDEX job with one index to build, so a dispatch has a payload to send. */
    private LakeTableAddIndexJob newJob() {
        Index index = new Index("idx_c1", List.of(ColumnId.create("c1")), IndexDef.IndexType.BITMAP, "",
                new HashMap<>());
        return new LakeTableAddIndexJob(1L, 2L, 3L, "t", 60_000L, List.of(index));
    }

    private static void setField(Object o, String name, Object value) throws Exception {
        Field f = findField(o.getClass(), name);
        f.setAccessible(true);
        f.set(o, value);
    }

    private static Field findField(Class<?> c, String name) throws NoSuchFieldException {
        Class<?> cur = c;
        while (cur != null) {
            try {
                return cur.getDeclaredField(name);
            } catch (NoSuchFieldException ignored) {
                cur = cur.getSuperclass();
            }
        }
        throw new NoSuchFieldException(name);
    }

    // -------- getTransactionId --------

    @Test
    public void testGetTransactionIdEmptyBeforeWatershed() {
        LakeTableAddIndexJob job = newJob();
        assertEquals(Optional.empty(), job.getTransactionId());
    }

    @Test
    public void testGetTransactionIdPresentAfterWatershed() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "watershedTxnId", 99L);
        assertEquals(Optional.of(99L), job.getTransactionId());
    }

    // -------- getInfo --------

    @Test
    public void testGetInfoSharedDataMode() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "watershedTxnId", 12345L);

        GlobalStateMgr gsm = mock(GlobalStateMgr.class);
        WarehouseManager wm = mock(WarehouseManager.class);
        Warehouse wh = mock(Warehouse.class);
        when(wh.getName()).thenReturn("wh1");
        when(wm.getWarehouseAllowNull(anyLong())).thenReturn(wh);
        when(gsm.getWarehouseMgr()).thenReturn(wm);
        // TimeUtils.longToTimeString (called from getInfo) consults
        // GlobalStateMgr.getVariableMgr().getDefaultSessionVariable() for
        // the session timezone. The mock returns null by default; wire a
        // VariableMgr stub returning the static DEFAULT_SESSION_VARIABLE.
        VariableMgr vm = mock(VariableMgr.class);
        when(vm.getDefaultSessionVariable()).thenReturn(SessionVariable.DEFAULT_SESSION_VARIABLE);
        when(gsm.getVariableMgr()).thenReturn(vm);

        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
                MockedStatic<RunMode> rmStatic = Mockito.mockStatic(RunMode.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            rmStatic.when(RunMode::getCurrentRunMode).thenReturn(RunMode.SHARED_DATA);
            List<List<Comparable>> infos = new ArrayList<>();
            job.getInfo(infos);
            assertEquals(1, infos.size());
            List<Comparable> row = infos.get(0);
            assertEquals(14, row.size());
            assertEquals("wh1", row.get(13));
        }
    }

    @Test
    public void testGetInfoSharedNothingMode() {
        LakeTableAddIndexJob job = newJob();
        try (MockedStatic<RunMode> rmStatic = Mockito.mockStatic(RunMode.class)) {
            rmStatic.when(RunMode::getCurrentRunMode).thenReturn(RunMode.SHARED_NOTHING);
            List<List<Comparable>> infos = new ArrayList<>();
            job.getInfo(infos);
            assertEquals(1, infos.size());
            assertEquals(13, infos.get(0).size());
        }
    }

    @Test
    public void testGetInfoSharedDataModeNullWarehouse() {
        LakeTableAddIndexJob job = newJob();
        GlobalStateMgr gsm = mock(GlobalStateMgr.class);
        WarehouseManager wm = mock(WarehouseManager.class);
        when(wm.getWarehouseAllowNull(anyLong())).thenReturn(null);
        when(gsm.getWarehouseMgr()).thenReturn(wm);
        // Same VariableMgr wiring as testGetInfoSharedDataMode: getInfo
        // formats createTimeMs / finishedTimeMs via TimeUtils which needs a
        // SessionVariable for the timezone.
        VariableMgr vm = mock(VariableMgr.class);
        when(vm.getDefaultSessionVariable()).thenReturn(SessionVariable.DEFAULT_SESSION_VARIABLE);
        when(gsm.getVariableMgr()).thenReturn(vm);
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
                MockedStatic<RunMode> rmStatic = Mockito.mockStatic(RunMode.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            rmStatic.when(RunMode::getCurrentRunMode).thenReturn(RunMode.SHARED_DATA);
            List<List<Comparable>> infos = new ArrayList<>();
            job.getInfo(infos);
            assertEquals("null", infos.get(0).get(13));
        }
    }

    // -------- cancelImpl --------

    /** Build a {@link GlobalStateMgr} mock wired up for catalog reads + lock fallback. */
    private GlobalStateMgr buildLockableGsm(Database db, OlapTable table) {
        GlobalStateMgr gsm = mock(GlobalStateMgr.class);
        when(gsm.captureLeaderLease()).thenReturn(TEST_LEADER_LEASE);
        when(gsm.isLeaderLeaseValid(TEST_LEADER_LEASE)).thenReturn(true);
        LocalMetastore lm = mock(LocalMetastore.class);
        when(lm.getDb(anyLong())).thenReturn(db);
        when(lm.getTable(anyLong(), anyLong())).thenReturn(table);
        when(gsm.getLocalMetastore()).thenReturn(lm);
        // Locker.lockDatabase falls through to MetadataMgr.getDb when the lock
        // manager is disabled; supply the same Database mock there.
        MetadataMgr mm = mock(MetadataMgr.class);
        when(mm.getDb(anyLong())).thenReturn(db);
        when(gsm.getMetadataMgr()).thenReturn(mm);
        // Locker.lockTablesWithIntensiveDbLock dereferences
        // GlobalStateMgr.getCurrentState().getLockManager(); supply a real
        // LockManager so cancelImpl can take its locks.
        when(gsm.getLockManager()).thenReturn(new com.starrocks.common.util.concurrent.lock.LockManager());
        when(gsm.getCompactionMgr()).thenReturn(new CompactionMgr());
        // Build the EditLog mock OUTSIDE the chained when(..) to avoid
        // Mockito's UnfinishedStubbing detection (mockEditLog itself does
        // doAnswer().when(edit) which Mockito interprets as nested
        // stubbing if invoked inside another when().thenReturn(...) chain).
        EditLog editLog = mockEditLog();
        when(gsm.getEditLog()).thenReturn(editLog);
        // runRunningJob looks up the nodes its in-flight tasks went to; by default the cluster knows all of them.
        SystemInfoService clusterInfo = mock(SystemInfoService.class);
        ComputeNode knownNode = mock(ComputeNode.class);
        when(clusterInfo.getBackendOrComputeNode(anyLong())).thenReturn(knownNode);
        NodeMgr nodeMgr = mock(NodeMgr.class);
        when(nodeMgr.getClusterInfo()).thenReturn(clusterInfo);
        when(gsm.getNodeMgr()).thenReturn(nodeMgr);
        return gsm;
    }

    @Test
    public void testCancelImpl_FromPending_ResetsState() {
        LakeTableAddIndexJob job = newJob();
        Database db = new Database(2L, "db");
        OlapTable table = mock(OlapTable.class);
        when(table.getState()).thenReturn(OlapTable.OlapTableState.SCHEMA_CHANGE);

        GlobalStateMgr gsm = buildLockableGsm(db, table);
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            assertTrue(job.cancelImpl("err"));
            verify(table).setState(OlapTable.OlapTableState.NORMAL);
            assertEquals(AlterJobV2.JobState.CANCELLED, job.getJobState());
        }
    }

    @Test
    public void testCancelImpl_AlreadyFinishedReturnsFalse() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.FINISHED);
        assertFalse(job.cancelImpl("err"));
    }

    @Test
    public void testCancelImpl_RemovesAgentTasks() throws Exception {
        LakeTableAddIndexJob job = newJob();
        AgentBatchTask batch = new AgentBatchTask();
        AgentTask t = mock(AgentTask.class);
        when(t.getBackendId()).thenReturn(11L);
        when(t.getSignature()).thenReturn(22L);
        batch.addTask(t);
        setField(job, "batchTask", batch);

        Database db = new Database(2L, "db");
        OlapTable table = mock(OlapTable.class);
        when(table.getState()).thenReturn(OlapTable.OlapTableState.NORMAL);
        GlobalStateMgr gsm = buildLockableGsm(db, table);

        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
                MockedStatic<AgentTaskQueue> queueStatic = Mockito.mockStatic(AgentTaskQueue.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            assertTrue(job.cancelImpl("oops"));
            queueStatic.verify(() -> AgentTaskQueue.removeTask(11L, TTaskType.ALTER, 22L), times(1));
        }
    }

    @Test
    public void testCancelImpl_NullDatabaseStillCancels() {
        LakeTableAddIndexJob job = newJob();
        GlobalStateMgr gsm = buildLockableGsm(null, null);
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            assertTrue(job.cancelImpl("err"));
            assertEquals(AlterJobV2.JobState.CANCELLED, job.getJobState());
        }
    }

    @Test
    public void testCancelImpl_FinishedRewriting_NonForceRefused() throws Exception {
        // A non-force cancel out of FINISHED_REWRITING must be REFUSED: the job
        // has reserved commit version V and bumped nextVersion to V+1 but not
        // yet published V. Releasing the table here would leave a version-chain
        // hole that hangs subsequent loads on publish. The operator must use the
        // force escape hatch instead.
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.FINISHED_REWRITING);
        Map<Long, Long> commit = new HashMap<>();
        commit.put(100L, 5L);
        setField(job, "commitVersionMap", commit);

        Database db = new Database(2L, "db");
        OlapTable table = mock(OlapTable.class);
        GlobalStateMgr gsm = buildLockableGsm(db, table);
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            assertFalse(job.cancelImpl("err", false));
            // Still in FINISHED_REWRITING; table never released to NORMAL.
            assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job.getJobState());
            verify(table, never()).setState(OlapTable.OlapTableState.NORMAL);
            assertFalse(job.isForceSkippedAtCommitted());
        }
    }

    @Test
    public void testCancelImpl_FinishedRewriting_ForceHealsVersionChain() throws Exception {
        // A force cancel out of FINISHED_REWRITING must no-op publish the reserved
        // commit version V on BE and advance FE's VisibleVersion to V before
        // releasing the table, so the version chain is healthy when new loads
        // race in. visibleVersion V-1 -> V.
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.FINISHED_REWRITING);
        Map<Long, Long> commit = new HashMap<>();
        commit.put(100L, 5L);
        setField(job, "commitVersionMap", commit);

        Database db = new Database(2L, "db");
        OlapTable table = mock(OlapTable.class);
        when(table.getState()).thenReturn(OlapTable.OlapTableState.SCHEMA_CHANGE);
        when(table.isFileBundling()).thenReturn(false);
        PhysicalPartition pp = mock(PhysicalPartition.class);
        MaterializedIndex idx = mock(MaterializedIndex.class);
        when(idx.getTablets()).thenReturn(new ArrayList<>());
        when(pp.getLatestMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE))
                .thenReturn(Collections.singletonList(idx));
        when(pp.getVisibleVersion()).thenReturn(4L);
        when(table.getPhysicalPartition(100L)).thenReturn(pp);

        GlobalStateMgr gsm = buildLockableGsm(db, table);
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
                MockedStatic<Utils> utilsStatic = Mockito.mockStatic(Utils.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            utilsStatic.when(() -> Utils.noOpPublishForForceSkip(anyLong(), any(), anyLong(), anyLong(),
                    any(), any(), any(), anyBoolean())).thenReturn(true);

            assertTrue(job.cancelImpl("force skip", true));

            assertEquals(AlterJobV2.JobState.CANCELLED, job.getJobState());
            assertTrue(job.isForceSkippedAtCommitted());
            // VisibleVersion advanced V-1 (4) -> V (5); table released.
            verify(pp).setVisibleVersion(eq(5L), anyLong());
            verify(table).setState(OlapTable.OlapTableState.NORMAL);
        }
    }

    @Test
    public void testCancelImpl_FinishedRewriting_ForcePublishFailsStaysRewriting() throws Exception {
        // If the no-op publish RPC fails, the force cancel must NOT proceed:
        // leave the job in FINISHED_REWRITING so the operator can retry, and do
        // not mark it force-skipped (replay must not bump VisibleVersion).
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.FINISHED_REWRITING);
        Map<Long, Long> commit = new HashMap<>();
        commit.put(100L, 5L);
        setField(job, "commitVersionMap", commit);

        Database db = new Database(2L, "db");
        OlapTable table = mock(OlapTable.class);
        when(table.isFileBundling()).thenReturn(false);
        PhysicalPartition pp = mock(PhysicalPartition.class);
        MaterializedIndex idx = mock(MaterializedIndex.class);
        when(idx.getTablets()).thenReturn(new ArrayList<>());
        when(pp.getLatestMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE))
                .thenReturn(Collections.singletonList(idx));
        when(pp.getVisibleVersion()).thenReturn(4L);
        when(table.getPhysicalPartition(100L)).thenReturn(pp);

        GlobalStateMgr gsm = buildLockableGsm(db, table);
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
                MockedStatic<Utils> utilsStatic = Mockito.mockStatic(Utils.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            utilsStatic.when(() -> Utils.noOpPublishForForceSkip(anyLong(), any(), anyLong(), anyLong(),
                    any(), any(), any(), anyBoolean())).thenReturn(false);

            assertFalse(job.cancelImpl("force skip", true));

            assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job.getJobState());
            assertFalse(job.isForceSkippedAtCommitted());
            verify(pp, never()).setVisibleVersion(anyLong(), anyLong());
            verify(table, never()).setState(OlapTable.OlapTableState.NORMAL);
        }
    }

    @Test
    public void testCancelImpl_FinishedRewriting_ForceRefusedWhileEarlierLoadNotVisible() throws Exception {
        // Reserved V=5 but visible is 3: a load holding 4 has not finished on FE.
        // It may already be published on BE, so the no-op publish of 5 would
        // succeed while the visible bump to 5 is skipped, leaving 5 invisible
        // forever. The force cancel must be refused before any no-op publish.
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.FINISHED_REWRITING);
        Map<Long, Long> commit = new HashMap<>();
        commit.put(100L, 5L);
        setField(job, "commitVersionMap", commit);

        Database db = new Database(2L, "db");
        OlapTable table = mock(OlapTable.class);
        PhysicalPartition pp = mock(PhysicalPartition.class);
        when(pp.getVisibleVersion()).thenReturn(3L);
        when(table.getPhysicalPartition(100L)).thenReturn(pp);

        GlobalStateMgr gsm = buildLockableGsm(db, table);
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
                MockedStatic<Utils> utilsStatic = Mockito.mockStatic(Utils.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);

            assertFalse(job.cancelImpl("force skip", true));

            assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job.getJobState());
            assertFalse(job.isForceSkippedAtCommitted());
            utilsStatic.verify(() -> Utils.noOpPublishForForceSkip(anyLong(), any(), anyLong(), anyLong(),
                    any(), any(), any(), anyBoolean()), never());
            verify(pp, never()).setVisibleVersion(anyLong(), anyLong());
            verify(table, never()).setState(OlapTable.OlapTableState.NORMAL);
        }
    }

    // -------- txn abort of a cancelled job --------

    private static Map<Long, List<Long>> twoPartitionsThreeTablets() {
        Map<Long, List<Long>> partitionToTablets = new HashMap<>();
        partitionToTablets.put(100L, List.of(11L, 12L));
        partitionToTablets.put(200L, List.of(21L));
        return partitionToTablets;
    }

    @Test
    public void testCancelImpl_FromRunning_AbortsTxnOnEveryTablet() throws Exception {
        // The tasks of a RUNNING job may have written their txn logs and .idx files on any tablet, a tablet whose
        // task failed included. Once CANCELLED is journaled the txn is never published, so the cancel aborts it with
        // cleanup on every tablet the job dispatched to.
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.RUNNING);
        setField(job, "watershedTxnId", 1000L);
        setField(job, "partitionToTablets", twoPartitionsThreeTablets());
        // This leader dispatched tablets 11 and 12, so their nodes need no lookup; 21 has none recorded.
        Map<Long, Long> dispatchedNodes = Map.of(11L, 1L, 12L, 2L);
        AgentBatchTask batch = new AgentBatchTask();
        for (Map.Entry<Long, Long> dispatched : dispatchedNodes.entrySet()) {
            AgentTask task = mock(AgentTask.class);
            when(task.getTabletId()).thenReturn(dispatched.getKey());
            when(task.getSignature()).thenReturn(dispatched.getKey());
            when(task.getBackendId()).thenReturn(dispatched.getValue());
            batch.addTask(task);
        }
        setField(job, "batchTask", batch);

        Database db = new Database(2L, "db");
        OlapTable table = mock(OlapTable.class);
        when(table.getState()).thenReturn(OlapTable.OlapTableState.SCHEMA_CHANGE);
        GlobalStateMgr gsm = buildLockableGsm(db, table);
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
                MockedStatic<Utils> utilsStatic = Mockito.mockStatic(Utils.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            assertTrue(job.cancelImpl("fast-path index alter task failed after retries"));
            assertEquals(AlterJobV2.JobState.CANCELLED, job.getJobState());
            utilsStatic.verify(() -> Utils.abortTxnWithCleanup(
                    argThat(tabletIds -> tabletIds.size() == 3 && tabletIds.containsAll(List.of(11L, 12L, 21L))),
                    eq(dispatchedNodes),
                    argThat(txnInfo -> txnInfo.txnId == 1000L && !txnInfo.combinedTxnLog
                            && txnInfo.txnType == TxnTypePB.TXN_NORMAL),
                    any()), times(1));
        }
    }

    @Test
    public void testCancelImpl_BeforeWatershed_SendsNoAbort() throws Exception {
        // Without a watershed txn id no task was ever sent, so there is no txn log to abort.
        LakeTableAddIndexJob job = newJob();
        setField(job, "partitionToTablets", twoPartitionsThreeTablets());

        Database db = new Database(2L, "db");
        OlapTable table = mock(OlapTable.class);
        when(table.getState()).thenReturn(OlapTable.OlapTableState.SCHEMA_CHANGE);
        GlobalStateMgr gsm = buildLockableGsm(db, table);
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
                MockedStatic<Utils> utilsStatic = Mockito.mockStatic(Utils.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            assertTrue(job.cancelImpl("err"));
            utilsStatic.verify(() -> Utils.abortTxnWithCleanup(any(), any(), any(), any()), never());
        }
    }

    @Test
    public void testCancelImpl_ForcedOutOfFinishedRewriting_SendsNoAbort() throws Exception {
        // A job in FINISHED_REWRITING has reserved its commit version and may have published on some tablets
        // before the operator forced the cancel; deleting the files of its txn logs would pull them from under the
        // published metadata.
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.FINISHED_REWRITING);
        setField(job, "watershedTxnId", 1000L);
        setField(job, "partitionToTablets", twoPartitionsThreeTablets());
        Map<Long, Long> commit = new HashMap<>();
        commit.put(100L, 5L);
        setField(job, "commitVersionMap", commit);

        Database db = new Database(2L, "db");
        OlapTable table = mock(OlapTable.class);
        when(table.getState()).thenReturn(OlapTable.OlapTableState.SCHEMA_CHANGE);
        when(table.isFileBundling()).thenReturn(false);
        PhysicalPartition pp = mock(PhysicalPartition.class);
        MaterializedIndex idx = mock(MaterializedIndex.class);
        when(idx.getTablets()).thenReturn(new ArrayList<>());
        when(pp.getLatestMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE))
                .thenReturn(Collections.singletonList(idx));
        when(pp.getVisibleVersion()).thenReturn(4L);
        when(table.getPhysicalPartition(100L)).thenReturn(pp);

        GlobalStateMgr gsm = buildLockableGsm(db, table);
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
                MockedStatic<Utils> utilsStatic = Mockito.mockStatic(Utils.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            utilsStatic.when(() -> Utils.noOpPublishForForceSkip(anyLong(), any(), anyLong(), anyLong(),
                    any(), any(), any(), anyBoolean())).thenReturn(true);

            assertTrue(job.cancelImpl("force skip", true));

            assertEquals(AlterJobV2.JobState.CANCELLED, job.getJobState());
            utilsStatic.verify(() -> Utils.abortTxnWithCleanup(any(), any(), any(), any()), never());
        }
    }

    @Test
    public void testHandleFinishReportOfRemovedTask_AbortsOnlyForJobCancelledBeforeReservingVersion()
            throws Exception {
        // A task still running or queued on a node when its job was cancelled writes its txn log after the cancel's
        // abort looked for it; its finish report aborts again, on that tablet only.
        LakeTableAddIndexJob cancelled = newJob();
        setField(cancelled, "jobState", AlterJobV2.JobState.CANCELLED);
        setField(cancelled, "watershedTxnId", 1000L);
        // Cancelled by force out of FINISHED_REWRITING: some tablet may have published.
        LakeTableAddIndexJob forcedOut = newJob();
        setField(forcedOut, "jobState", AlterJobV2.JobState.CANCELLED);
        setField(forcedOut, "watershedTxnId", 1001L);
        Map<Long, Long> commit = new HashMap<>();
        commit.put(100L, 5L);
        setField(forcedOut, "commitVersionMap", commit);
        // A duplicate report while the job runs, and one after it finished, are not the job's to clean up.
        LakeTableAddIndexJob running = newJob();
        setField(running, "jobState", AlterJobV2.JobState.RUNNING);
        setField(running, "watershedTxnId", 1002L);
        LakeTableAddIndexJob finished = newJob();
        setField(finished, "jobState", AlterJobV2.JobState.FINISHED);
        setField(finished, "watershedTxnId", 1003L);
        setField(finished, "commitVersionMap", new HashMap<>(commit));

        // The reporting node: FE's heartbeat state says it is down, yet it has just sent the report.
        ComputeNode reporter = new ComputeNode(5L, "cn-5", 9050);
        reporter.setAlive(false);
        GlobalStateMgr gsm = buildLockableGsm(null, null);
        when(gsm.getNodeMgr().getClusterInfo().getBackendOrComputeNode(5L)).thenReturn(reporter);

        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
                MockedStatic<Utils> utilsStatic = Mockito.mockStatic(Utils.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            for (LakeTableAddIndexJob job : List.of(cancelled, forcedOut, running, finished)) {
                job.handleFinishReportOfRemovedTask(11L, 5L);
            }
            // The abort goes to the node that sent the report, with no lookup.
            utilsStatic.verify(() -> Utils.sendAbortTxnWithCleanup(same(reporter), eq(List.of(11L)),
                    argThat(txnInfo -> txnInfo.txnId == 1000L)), times(1));
            utilsStatic.verify(() -> Utils.sendAbortTxnWithCleanup(any(), any(), any()), times(1));
            utilsStatic.verify(() -> Utils.abortTxnWithCleanup(any(), any(), any(), any()), never());

            // A dropped node reports too. Its tablet is aborted on the node it is assigned to now.
            when(gsm.getNodeMgr().getClusterInfo().getBackendOrComputeNode(-1L)).thenReturn(null);
            for (LakeTableAddIndexJob job : List.of(cancelled, forcedOut, running, finished)) {
                job.handleFinishReportOfRemovedTask(11L, -1L);
            }
            utilsStatic.verify(() -> Utils.abortTxnWithCleanup(eq(List.of(11L)), eq(Map.of()),
                    argThat(txnInfo -> txnInfo.txnId == 1000L), any()), times(1));
            utilsStatic.verify(() -> Utils.abortTxnWithCleanup(any(), any(), any(), any()), times(1));
            utilsStatic.verify(() -> Utils.sendAbortTxnWithCleanup(any(), any(), any()), times(1));
        }
    }

    @Test
    public void testHandleFinishReportOfRemovedTask_RunningJobDoesNotWaitForTheJobLock() throws Exception {
        // After a leader change every task the previous leader sent reports to a job that no longer has it queued,
        // while run() holds the job's monitor through the whole dispatch. Those reports must not wait for it.
        LakeTableAddIndexJob running = newJob();
        setField(running, "jobState", AlterJobV2.JobState.RUNNING);
        setField(running, "watershedTxnId", 1002L);
        CountDownLatch locked = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Thread holder = new Thread(() -> {
            synchronized (running) {
                locked.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        });
        holder.start();
        try {
            assertTrue(locked.await(10, TimeUnit.SECONDS));
            CompletableFuture<Void> report =
                    CompletableFuture.runAsync(() -> running.handleFinishReportOfRemovedTask(11L, 5L));
            report.get(10, TimeUnit.SECONDS);
        } finally {
            release.countDown();
            holder.join();
        }
    }

    @Test
    public void testCancelImpl_MarksItselfBeforeRemovingTasks() throws Exception {
        // A report of a task the cancel removed must see the cancel's outcome: the cancel marks itself before it
        // removes any task from AgentTaskQueue, so such a report passes the lock-free check and waits for the
        // monitor the cancel holds (handleFinishReportOfRemovedTask).
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.RUNNING);
        setField(job, "watershedTxnId", 1000L);
        setField(job, "partitionToTablets", twoPartitionsThreeTablets());
        AgentBatchTask batch = new AgentBatchTask();
        AgentTask task = mock(AgentTask.class);
        when(task.getTabletId()).thenReturn(11L);
        when(task.getSignature()).thenReturn(11L);
        when(task.getBackendId()).thenReturn(1L);
        batch.addTask(task);
        setField(job, "batchTask", batch);

        Database db = new Database(2L, "db");
        OlapTable table = mock(OlapTable.class);
        when(table.getState()).thenReturn(OlapTable.OlapTableState.SCHEMA_CHANGE);
        GlobalStateMgr gsm = buildLockableGsm(db, table);
        List<Object> markedAtRemoval = new ArrayList<>();
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
                MockedStatic<AgentTaskQueue> queueStatic = Mockito.mockStatic(AgentTaskQueue.class);
                MockedStatic<Utils> utilsStatic = Mockito.mockStatic(Utils.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            queueStatic.when(() -> AgentTaskQueue.removeTask(1L, TTaskType.ALTER, 11L))
                    .thenAnswer(inv -> markedAtRemoval.add(getField(job, "cancelStarted")));
            assertTrue(job.cancelImpl("err"));
        }
        assertEquals(List.of(true), markedAtRemoval);
    }

    @Test
    public void testCancelImpl_RejectedJournalLeavesTheJobUnmarked() throws Exception {
        // A cancel the journal rejects (e.g. the leader is being demoted) did not happen: the job runs on, possibly
        // under this FE again, and reports of its tasks must not wait for its monitor any more.
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.RUNNING);
        setField(job, "watershedTxnId", 1000L);

        Database db = new Database(2L, "db");
        OlapTable table = mock(OlapTable.class);
        when(table.getState()).thenReturn(OlapTable.OlapTableState.SCHEMA_CHANGE);
        GlobalStateMgr gsm = buildLockableGsm(db, table);
        EditLog rejecting = mock(EditLog.class);
        Mockito.doThrow(new IllegalStateException("journal write rejected"))
                .when(rejecting).logAlterJob(any(), any(WALApplier.class));
        when(gsm.getEditLog()).thenReturn(rejecting);
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
                MockedStatic<Utils> utilsStatic = Mockito.mockStatic(Utils.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            assertThrows(IllegalStateException.class, () -> job.cancelImpl("err"));
            utilsStatic.verify(() -> Utils.abortTxnWithCleanup(any(), any(), any(), any()), never());
        }
        assertEquals(AlterJobV2.JobState.RUNNING, job.getJobState());
        assertEquals(false, getField(job, "cancelStarted"));

        // A leader change resets the mark too, like the rest of the leader-session state.
        setField(job, "cancelStarted", true);
        job.resetTransientState();
        assertEquals(false, getField(job, "cancelStarted"));
    }

    @Test
    public void testReadyToForceSkipPublish_NothingToCheckIsReady() throws Exception {
        // Nothing reserved, or the db / table / partition is gone: there is no
        // version to advance, so the check must not block the force cancel.
        LakeTableAddIndexJob job = newJob();
        Map<Long, Long> commit = new HashMap<>();
        assertTrue(job.readyToForceSkipPublish(null));
        assertTrue(job.readyToForceSkipPublish(commit));
        commit.put(100L, 5L);

        OlapTable table = mock(OlapTable.class);
        when(table.getPhysicalPartition(100L)).thenReturn(null);
        List<GlobalStateMgr> states = List.of(buildLockableGsm(null, null),
                buildLockableGsm(new Database(2L, "db"), null), buildLockableGsm(new Database(2L, "db"), table));
        for (GlobalStateMgr gsm : states) {
            try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
                gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
                assertTrue(job.readyToForceSkipPublish(commit));
            }
        }
    }

    @Test
    public void testCancelImpl_FinishedRewriting_NonForceTableDroppedStillCancels() throws Exception {
        // The FINISHED_REWRITING refusal only applies while the table still
        // exists (&& tableStillExists). If the table was dropped, there is no
        // version chain to heal, so even a non-force cancel must proceed.
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.FINISHED_REWRITING);
        Map<Long, Long> commit = new HashMap<>();
        commit.put(100L, 5L);
        setField(job, "commitVersionMap", commit);

        Database db = new Database(2L, "db");
        GlobalStateMgr gsm = buildLockableGsm(db, null); // table dropped
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            assertTrue(job.cancelImpl("err", false));
            assertEquals(AlterJobV2.JobState.CANCELLED, job.getJobState());
            assertFalse(job.isForceSkippedAtCommitted());
        }
    }

    @Test
    public void testCancelImpl_FinishedRewriting_ForceTableDroppedSkipsPublish() throws Exception {
        // Force cancel with the table already dropped: no no-op publish, no
        // VisibleVersion bump, marker stays false, job still cancels. Utils must
        // never be touched.
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.FINISHED_REWRITING);
        Map<Long, Long> commit = new HashMap<>();
        commit.put(100L, 5L);
        setField(job, "commitVersionMap", commit);

        Database db = new Database(2L, "db");
        GlobalStateMgr gsm = buildLockableGsm(db, null); // table dropped
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
                MockedStatic<Utils> utilsStatic = Mockito.mockStatic(Utils.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            assertTrue(job.cancelImpl("force skip", true));
            assertEquals(AlterJobV2.JobState.CANCELLED, job.getJobState());
            assertFalse(job.isForceSkippedAtCommitted());
            utilsStatic.verify(() -> Utils.noOpPublishForForceSkip(anyLong(), any(), anyLong(), anyLong(),
                    any(), any(), any(), anyBoolean()), never());
        }
    }

    @Test
    public void testLakePublishVersionWithSkip_FileBundlingDispatchesAggregate() throws Exception {
        // The no-op publish must be keyed on the table's CURRENT file-bundling
        // format so V is written in the format subsequent loads expect:
        // isFileBundling()==true -> useAggregatePublish=true is passed through.
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.FINISHED_REWRITING);
        Map<Long, Long> commit = new HashMap<>();
        commit.put(100L, 5L);
        setField(job, "commitVersionMap", commit);

        Database db = new Database(2L, "db");
        OlapTable table = mock(OlapTable.class);
        when(table.getState()).thenReturn(OlapTable.OlapTableState.SCHEMA_CHANGE);
        when(table.isFileBundling()).thenReturn(true);
        PhysicalPartition pp = mock(PhysicalPartition.class);
        MaterializedIndex idx = mock(MaterializedIndex.class);
        when(idx.getTablets()).thenReturn(new ArrayList<>());
        when(pp.getLatestMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE))
                .thenReturn(Collections.singletonList(idx));
        when(pp.getVisibleVersion()).thenReturn(4L);
        when(table.getPhysicalPartition(100L)).thenReturn(pp);

        GlobalStateMgr gsm = buildLockableGsm(db, table);
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
                MockedStatic<Utils> utilsStatic = Mockito.mockStatic(Utils.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            utilsStatic.when(() -> Utils.noOpPublishForForceSkip(anyLong(), any(), anyLong(), anyLong(),
                    any(), any(), any(), anyBoolean())).thenReturn(true);

            assertTrue(job.cancelImpl("force skip", true));

            // useAggregatePublish (last arg) must be true for a file-bundling table.
            utilsStatic.verify(() -> Utils.noOpPublishForForceSkip(anyLong(), any(), anyLong(), anyLong(),
                    any(), any(), any(), eq(true)), times(1));
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testLakePublishVersionWithSkip_IgnoresLegacyTabletSnapshot() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "commitVersionMap", Map.of(100L, 5L));
        Tablet oldTablet = new LakeTablet(101L);
        // A persisted job created before generation-aware snapshots can retain
        // a superseded tablet ID. FORCE recovery must rebuild from current
        // latest partition metadata rather than publishing this legacy value.
        setField(job, "partitionToTablets", Map.of(100L, List.of(oldTablet.getId())));

        Database db = new Database(2L, "db");
        OlapTable table = mock(OlapTable.class);
        when(table.isFileBundling()).thenReturn(false);
        PhysicalPartition pp = mock(PhysicalPartition.class);
        MaterializedIndex oldIndex = mock(MaterializedIndex.class);
        when(oldIndex.getTablets()).thenReturn(List.of(oldTablet));
        Tablet latestTablet = new LakeTablet(201L);
        MaterializedIndex latestIndex = mock(MaterializedIndex.class);
        when(latestIndex.getTablets()).thenReturn(List.of(latestTablet));
        when(pp.getAllMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE))
                .thenReturn(List.of(oldIndex, latestIndex));
        when(pp.getLatestMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE))
                .thenReturn(List.of(latestIndex));
        when(table.getPhysicalPartition(100L)).thenReturn(pp);

        GlobalStateMgr gsm = buildLockableGsm(db, table);
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
                MockedStatic<Utils> utilsStatic = Mockito.mockStatic(Utils.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            utilsStatic.when(() -> Utils.noOpPublishForForceSkip(anyLong(), any(), anyLong(), anyLong(),
                    any(), any(), any(), anyBoolean())).thenReturn(true);

            assertTrue(job.lakePublishVersionWithSkip("force skip"));

            ArgumentCaptor<Map<Long, List<Tablet>>> tabletsCaptor = ArgumentCaptor.forClass(Map.class);
            utilsStatic.verify(() -> Utils.noOpPublishForForceSkip(anyLong(), any(), anyLong(), anyLong(), any(),
                    tabletsCaptor.capture(), any(), eq(false)), times(1));
            Map<Long, List<Tablet>> tabletsByPartition = tabletsCaptor.getValue();
            assertEquals(List.of(latestTablet), tabletsByPartition.get(100L));
            assertEquals(201L, tabletsByPartition.get(100L).get(0).getId());
        }
    }

    @Test
    public void testCopyForPersist_PreservesForceSkippedMarker() throws Exception {
        // The force-skip marker must survive copyForPersist() so it is captured
        // in the edit log / image and replay can reproduce the VisibleVersion
        // bump. Locks the persist link that the replay tests rely on.
        LakeTableAddIndexJob job = newJob();
        setField(job, "forceSkippedAtCommitted", true);
        AlterJobV2 copy = job.copyForPersist();
        assertTrue(copy.isForceSkippedAtCommitted());
    }

    // -------- replay --------

    private LakeTableAddIndexJob makeReplayDriver(AlterJobV2.JobState state) throws Exception {
        LakeTableAddIndexJob other = newJob();
        setField(other, "jobState", state);
        setField(other, "watershedTxnId", 7L);
        return other;
    }

    private void runReplay(LakeTableAddIndexJob target, LakeTableAddIndexJob other,
                           Database db, OlapTable table) {
        // replay() now takes the table WRITE lock around its catalog mutations
        // (mirroring the live path), so the GSM mock must expose a real
        // LockManager. Reuse the same lockable wiring as the cancelImpl tests.
        GlobalStateMgr gsm = buildLockableGsm(db, table);
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            target.replay(other);
        }
    }

    @Test
    public void testReplay_PendingFlipsTableToSchemaChange() throws Exception {
        LakeTableAddIndexJob target = newJob();
        LakeTableAddIndexJob other = makeReplayDriver(AlterJobV2.JobState.PENDING);
        OlapTable table = mock(OlapTable.class);
        runReplay(target, other, new Database(2L, "db"), table);
        verify(table).setState(OlapTable.OlapTableState.SCHEMA_CHANGE);
    }

    @Test
    public void testReplay_WaitingTxnFlipsToSchemaChange() throws Exception {
        LakeTableAddIndexJob target = newJob();
        LakeTableAddIndexJob other = makeReplayDriver(AlterJobV2.JobState.WAITING_TXN);
        OlapTable table = mock(OlapTable.class);
        runReplay(target, other, new Database(2L, "db"), table);
        verify(table).setState(OlapTable.OlapTableState.SCHEMA_CHANGE);
    }

    @Test
    public void testReplay_RunningFlipsToSchemaChange() throws Exception {
        LakeTableAddIndexJob target = newJob();
        LakeTableAddIndexJob other = makeReplayDriver(AlterJobV2.JobState.RUNNING);
        OlapTable table = mock(OlapTable.class);
        runReplay(target, other, new Database(2L, "db"), table);
        verify(table).setState(OlapTable.OlapTableState.SCHEMA_CHANGE);
    }

    @Test
    public void testReplay_FinishedRewritingFlipsToSchemaChange() throws Exception {
        LakeTableAddIndexJob target = newJob();
        LakeTableAddIndexJob other = makeReplayDriver(AlterJobV2.JobState.FINISHED_REWRITING);
        OlapTable table = mock(OlapTable.class);
        runReplay(target, other, new Database(2L, "db"), table);
        verify(table).setState(OlapTable.OlapTableState.SCHEMA_CHANGE);
    }

    @Test
    public void testReplay_FinishedAppliesCatalogMutationAndNormal() throws Exception {
        LakeTableAddIndexJob target = newJob();
        LakeTableAddIndexJob other = makeReplayDriver(AlterJobV2.JobState.FINISHED);
        // Empty commitVersionMap → no partition lookup, just applyCatalogMutation + setState.
        OlapTable table = mock(OlapTable.class);
        when(table.getIndexes()).thenReturn(new ArrayList<>());
        runReplay(target, other, new Database(2L, "db"), table);
        verify(table).setState(OlapTable.OlapTableState.NORMAL);
        verify(table).getIndexes(); // confirms applyCatalogMutation ran.
    }

    @Test
    public void testReplay_FinishedBumpsVisibleVersionWhenStale() throws Exception {
        LakeTableAddIndexJob target = newJob();
        LakeTableAddIndexJob other = makeReplayDriver(AlterJobV2.JobState.FINISHED);
        Map<Long, Long> commitMap = new HashMap<>();
        commitMap.put(100L, 5L);
        setField(other, "commitVersionMap", commitMap);
        setField(other, "finishedTimeMs", 12345L);

        OlapTable table = mock(OlapTable.class);
        when(table.getIndexes()).thenReturn(new ArrayList<>());
        PhysicalPartition pp = mock(PhysicalPartition.class);
        when(pp.getVisibleVersion()).thenReturn(2L);
        when(table.getPhysicalPartition(100L)).thenReturn(pp);

        runReplay(target, other, new Database(2L, "db"), table);
        verify(pp).setVisibleVersion(5L, 12345L);
    }

    @Test
    public void testReplay_FinishedSkipsVisibleVersionBumpWhenAdvanced() throws Exception {
        LakeTableAddIndexJob target = newJob();
        LakeTableAddIndexJob other = makeReplayDriver(AlterJobV2.JobState.FINISHED);
        Map<Long, Long> commitMap = new HashMap<>();
        commitMap.put(100L, 5L);
        setField(other, "commitVersionMap", commitMap);

        OlapTable table = mock(OlapTable.class);
        when(table.getIndexes()).thenReturn(new ArrayList<>());
        PhysicalPartition pp = mock(PhysicalPartition.class);
        when(pp.getVisibleVersion()).thenReturn(10L);
        when(table.getPhysicalPartition(100L)).thenReturn(pp);

        runReplay(target, other, new Database(2L, "db"), table);
        verify(pp, never()).setVisibleVersion(anyLong(), anyLong());
    }

    @Test
    public void testReplay_FinishedRewritingBumpsNextVersion() throws Exception {
        // Regression: the live runRunningJob bumps each partition's nextVersion
        // to commitVersion+1 at FINISHED_REWRITING. Replay must reproduce it,
        // otherwise the partition stays one version behind and a later job that
        // asserts nextVersion == its reserved commitVersion (e.g.
        // LakeTableSchemaChangeJob.updateNextVersion) aborts journal replay.
        LakeTableAddIndexJob target = newJob();
        LakeTableAddIndexJob other = makeReplayDriver(AlterJobV2.JobState.FINISHED_REWRITING);
        Map<Long, Long> commitMap = new HashMap<>();
        commitMap.put(100L, 12L);
        setField(other, "commitVersionMap", commitMap);

        OlapTable table = mock(OlapTable.class);
        PhysicalPartition pp = mock(PhysicalPartition.class);
        when(pp.getNextVersion()).thenReturn(12L);
        when(table.getPhysicalPartition(100L)).thenReturn(pp);

        runReplay(target, other, new Database(2L, "db"), table);
        verify(table).setState(OlapTable.OlapTableState.SCHEMA_CHANGE);
        verify(pp).setNextVersion(13L);
    }

    @Test
    public void testReplay_FinishedBumpsNextVersionWhenStale() throws Exception {
        // FINISHED replay must reproduce BOTH the nextVersion bump (in case the
        // image predates the FINISHED_REWRITING journal) and the visibleVersion
        // bump.
        LakeTableAddIndexJob target = newJob();
        LakeTableAddIndexJob other = makeReplayDriver(AlterJobV2.JobState.FINISHED);
        Map<Long, Long> commitMap = new HashMap<>();
        commitMap.put(100L, 12L);
        setField(other, "commitVersionMap", commitMap);
        setField(other, "finishedTimeMs", 12345L);

        OlapTable table = mock(OlapTable.class);
        when(table.getIndexes()).thenReturn(new ArrayList<>());
        PhysicalPartition pp = mock(PhysicalPartition.class);
        when(pp.getNextVersion()).thenReturn(12L);
        when(pp.getVisibleVersion()).thenReturn(11L);
        when(table.getPhysicalPartition(100L)).thenReturn(pp);

        runReplay(target, other, new Database(2L, "db"), table);
        verify(pp).setNextVersion(13L);
        verify(pp).setVisibleVersion(12L, 12345L);
    }

    @Test
    public void testReplay_NextVersionBumpIsIdempotent() throws Exception {
        // A later operation already advanced the partition past commitVersion+1
        // (e.g. replay-after-checkpoint); replay must not regress nextVersion.
        LakeTableAddIndexJob target = newJob();
        LakeTableAddIndexJob other = makeReplayDriver(AlterJobV2.JobState.FINISHED_REWRITING);
        Map<Long, Long> commitMap = new HashMap<>();
        commitMap.put(100L, 12L);
        setField(other, "commitVersionMap", commitMap);

        OlapTable table = mock(OlapTable.class);
        PhysicalPartition pp = mock(PhysicalPartition.class);
        when(pp.getNextVersion()).thenReturn(20L);
        when(table.getPhysicalPartition(100L)).thenReturn(pp);

        runReplay(target, other, new Database(2L, "db"), table);
        verify(pp, never()).setNextVersion(anyLong());
    }

    @Test
    public void testReplay_CancelledBumpsNextVersionWhenReserved() throws Exception {
        // Force-cancelled out of FINISHED_REWRITING: the version was reserved
        // and nextVersion bumped on the live FE, so replay must reproduce it.
        LakeTableAddIndexJob target = newJob();
        LakeTableAddIndexJob other = makeReplayDriver(AlterJobV2.JobState.CANCELLED);
        Map<Long, Long> commitMap = new HashMap<>();
        commitMap.put(100L, 12L);
        setField(other, "commitVersionMap", commitMap);

        OlapTable table = mock(OlapTable.class);
        PhysicalPartition pp = mock(PhysicalPartition.class);
        when(pp.getNextVersion()).thenReturn(12L);
        when(table.getPhysicalPartition(100L)).thenReturn(pp);

        runReplay(target, other, new Database(2L, "db"), table);
        verify(table).setState(OlapTable.OlapTableState.NORMAL);
        verify(pp).setNextVersion(13L);
    }

    @Test
    public void testReplay_CancelledFlipsToNormal() throws Exception {
        LakeTableAddIndexJob target = newJob();
        LakeTableAddIndexJob other = makeReplayDriver(AlterJobV2.JobState.CANCELLED);
        OlapTable table = mock(OlapTable.class);
        runReplay(target, other, new Database(2L, "db"), table);
        verify(table).setState(OlapTable.OlapTableState.NORMAL);
    }

    @Test
    public void testReplay_CancelledForceSkippedAdvancesVisibleVersion() throws Exception {
        // A job force-cancelled out of FINISHED_REWRITING no-op published V on BE
        // and the live path advanced VisibleVersion to V. Replay must reproduce
        // BOTH the nextVersion bump and the VisibleVersion bump (forceSkipped
        // marker copied from the persisted job), so a recovered FE matches the
        // leader byte-for-byte.
        LakeTableAddIndexJob target = newJob();
        LakeTableAddIndexJob other = makeReplayDriver(AlterJobV2.JobState.CANCELLED);
        Map<Long, Long> commitMap = new HashMap<>();
        commitMap.put(100L, 5L);
        setField(other, "commitVersionMap", commitMap);
        setField(other, "forceSkippedAtCommitted", true);
        setField(other, "finishedTimeMs", 12345L);

        OlapTable table = mock(OlapTable.class);
        PhysicalPartition pp = mock(PhysicalPartition.class);
        when(pp.getNextVersion()).thenReturn(5L);
        when(pp.getVisibleVersion()).thenReturn(4L);
        when(table.getPhysicalPartition(100L)).thenReturn(pp);

        runReplay(target, other, new Database(2L, "db"), table);

        assertTrue(target.isForceSkippedAtCommitted());
        verify(pp).setNextVersion(6L);
        verify(pp).setVisibleVersion(5L, 12345L);
        verify(table).setState(OlapTable.OlapTableState.NORMAL);
    }

    @Test
    public void testReplay_CancelledNotForceSkippedSkipsVisibleVersion() throws Exception {
        // A cancel that never reached FINISHED_REWRITING (forceSkipped=false)
        // must NOT advance VisibleVersion on replay — only the nextVersion bump
        // (no-op when commitVersionMap is empty) and the NORMAL flip.
        LakeTableAddIndexJob target = newJob();
        LakeTableAddIndexJob other = makeReplayDriver(AlterJobV2.JobState.CANCELLED);
        Map<Long, Long> commitMap = new HashMap<>();
        commitMap.put(100L, 5L);
        setField(other, "commitVersionMap", commitMap);

        OlapTable table = mock(OlapTable.class);
        PhysicalPartition pp = mock(PhysicalPartition.class);
        when(pp.getNextVersion()).thenReturn(5L);
        when(table.getPhysicalPartition(100L)).thenReturn(pp);

        runReplay(target, other, new Database(2L, "db"), table);

        assertFalse(target.isForceSkippedAtCommitted());
        verify(pp).setNextVersion(6L);
        verify(pp, never()).setVisibleVersion(anyLong(), anyLong());
        verify(table).setState(OlapTable.OlapTableState.NORMAL);
    }

    @Test
    public void testReplay_TableMissingIsNoOp() throws Exception {
        LakeTableAddIndexJob target = newJob();
        LakeTableAddIndexJob other = makeReplayDriver(AlterJobV2.JobState.PENDING);
        Database db = new Database(2L, "db");
        // table=null path: replay should not throw.
        GlobalStateMgr gsm = mock(GlobalStateMgr.class);
        LocalMetastore lm = mock(LocalMetastore.class);
        when(lm.getDb(2L)).thenReturn(db);
        when(lm.getTable(2L, 3L)).thenReturn(null);
        when(gsm.getLocalMetastore()).thenReturn(lm);
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            target.replay(other); // must not throw
        }
        // Base fields should still be copied even when the table is missing.
        assertEquals(7L, target.getTransactionId().orElse(-1L));
    }

    @Test
    public void testReplay_DatabaseMissingIsNoOp() throws Exception {
        LakeTableAddIndexJob target = newJob();
        LakeTableAddIndexJob other = makeReplayDriver(AlterJobV2.JobState.PENDING);
        runReplay(target, other, null, null);
        // No table call → no setState happened on a non-null table; basics still replicated.
        assertEquals(AlterJobV2.JobState.PENDING, target.getJobState());
    }

    @Test
    public void testReplay_CopiesBaseFields() throws Exception {
        LakeTableAddIndexJob target = newJob();
        LakeTableAddIndexJob other = makeReplayDriver(AlterJobV2.JobState.WAITING_TXN);
        Map<Long, List<Long>> p2t = new HashMap<>();
        p2t.put(100L, Collections.singletonList(200L));
        Map<Long, Long> t2i = new HashMap<>();
        t2i.put(200L, 300L);
        Map<Long, Long> commit = new HashMap<>();
        commit.put(100L, 7L);
        setField(other, "partitionToTablets", p2t);
        setField(other, "tabletToIndexMetaId", t2i);
        setField(other, "commitVersionMap", commit);
        setField(other, "errMsg", "ohno");
        setField(other, "finishedTimeMs", 999L);

        runReplay(target, other, null, null);

        assertEquals(7L, target.getTransactionId().orElse(-1L));
        assertEquals(p2t, getField(target, "partitionToTablets"));
        assertEquals(t2i, getField(target, "tabletToIndexMetaId"));
        assertEquals(commit, getField(target, "commitVersionMap"));
        assertEquals("ohno", getField(target, "errMsg"));
    }

    private static Object getField(Object o, String name) throws Exception {
        Field f = findField(o.getClass(), name);
        f.setAccessible(true);
        return f.get(o);
    }

    /**
     * Returns a mock EditLog whose logAlterJob immediately invokes the supplied
     * WALApplier so persistStateChange's in-memory state flip happens.
     */
    private static EditLog mockEditLog() {
        EditLog edit = mock(EditLog.class);
        Mockito.doAnswer(inv -> {
            WALApplier applier = inv.getArgument(1);
            applier.apply(null);
            return null;
        }).when(edit).logAlterJob(any(), any(WALApplier.class));
        return edit;
    }

    // -------- helpers for lifecycle tests --------

    private static Object invokePrivate(Object target, String name) throws Exception {
        Method m = LakeTableIndexFastPathJobBase.class.getDeclaredMethod(name);
        m.setAccessible(true);
        try {
            return m.invoke(target);
        } catch (InvocationTargetException e) {
            if (e.getCause() instanceof Exception) {
                throw (Exception) e.getCause();
            }
            throw e;
        }
    }

    private static PhysicalPartition configureRunningDispatch(LakeTableAddIndexJob job, OlapTable table,
                                                              long... tabletIds) throws Exception {
        Map<Long, List<Long>> partitionToTablets = new HashMap<>();
        List<Long> tablets = new ArrayList<>();
        Map<Long, Long> tabletToIndexMetaId = new HashMap<>();
        for (long tabletId : tabletIds) {
            tablets.add(tabletId);
            tabletToIndexMetaId.put(tabletId, 50L);
        }
        partitionToTablets.put(100L, tablets);
        setField(job, "partitionToTablets", partitionToTablets);
        setField(job, "tabletToIndexMetaId", tabletToIndexMetaId);

        PhysicalPartition pp = mock(PhysicalPartition.class);
        when(pp.getVisibleVersion()).thenReturn(3L);
        when(table.getPhysicalPartition(100L)).thenReturn(pp);
        MaterializedIndexMeta indexMeta = mock(MaterializedIndexMeta.class);
        when(table.getIndexMetaByMetaId(50L)).thenReturn(indexMeta);
        MaterializedIndex latestIndex = mock(MaterializedIndex.class);
        when(latestIndex.getId()).thenReturn(70L);
        when(latestIndex.getTablet(anyLong())).thenReturn(mock(Tablet.class));
        when(pp.getLatestIndex(50L)).thenReturn(latestIndex);
        return pp;
    }

    private static void assertFailedDispatchLeavesRunning(LakeTableAddIndexJob job, PhysicalPartition pp,
                                                          GlobalStateMgr gsm) throws Exception {
        assertNull(getField(job, "batchTask"));
        assertTrue(((Map<?, ?>) getField(job, "commitVersionMap")).isEmpty());
        assertEquals(AlterJobV2.JobState.RUNNING, job.getJobState());
        verify(pp, never()).getNextVersion();
        verify(pp, never()).setNextVersion(anyLong());
        verify(gsm.getEditLog(), never()).logAlterJob(any(), any(WALApplier.class));
    }

    private static GlobalTransactionMgr mockTxnMgrYielding(long nextTxnId) {
        GlobalTransactionMgr txnMgr = mock(GlobalTransactionMgr.class);
        TransactionIdGenerator gen = mock(TransactionIdGenerator.class);
        when(gen.getNextTransactionId()).thenReturn(nextTxnId);
        when(txnMgr.getTransactionIDGenerator()).thenReturn(gen);
        return txnMgr;
    }

    // -------- runPendingJob --------

    @Test
    @SuppressWarnings("unchecked")
    public void testRunPendingJob_DispatchedTabletsCollected() throws Exception {
        LakeTableAddIndexJob job = newJob();
        Database db = new Database(2L, "db");
        OlapTable table = mock(OlapTable.class);
        PhysicalPartition pp = mock(PhysicalPartition.class);
        when(pp.getId()).thenReturn(100L);
        MaterializedIndex idx = mock(MaterializedIndex.class);
        when(idx.getId()).thenReturn(50L);
        when(idx.getMetaId()).thenReturn(50L);
        Tablet tablet = mock(Tablet.class);
        when(tablet.getId()).thenReturn(1L);
        when(idx.getTablets()).thenReturn(Collections.singletonList(tablet));
        when(pp.getLatestMaterializedIndices(any())).thenReturn(Collections.singletonList(idx));
        when(table.getAllPhysicalPartitions()).thenReturn(Collections.singletonList(pp));

        GlobalStateMgr gsm = buildLockableGsm(db, table);
        GlobalTransactionMgr txnMgr1 = mockTxnMgrYielding(7777L);
        when(gsm.getGlobalTransactionMgr()).thenReturn(txnMgr1);

        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            invokePrivate(job, "runPendingJob");
        }
        assertEquals(7777L, getField(job, "watershedTxnId"));
        assertEquals(AlterJobV2.JobState.WAITING_TXN, job.getJobState());
        Map<Long, List<Long>> p2t = (Map<Long, List<Long>>) getField(job, "partitionToTablets");
        assertEquals(Collections.singletonList(1L), p2t.get(100L));
        Map<Long, Long> t2i = (Map<Long, Long>) getField(job, "tabletToIndexMetaId");
        assertEquals(Long.valueOf(50L), t2i.get(1L));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testRunPendingJob_UsesLatestGenerationAndStableMetaId() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "partitionToTablets", new HashMap<>(Map.of(999L, List.of(99L))));
        setField(job, "tabletToIndexMetaId", new HashMap<>(Map.of(99L, 999L)));
        Database db = new Database(2L, "db");
        OlapTable table = mock(OlapTable.class);
        PhysicalPartition pp = mock(PhysicalPartition.class);
        when(pp.getId()).thenReturn(100L);

        MaterializedIndex oldIndex = mock(MaterializedIndex.class);
        when(oldIndex.getId()).thenReturn(50L);
        when(oldIndex.getMetaId()).thenReturn(50L);
        Tablet oldTablet = mock(Tablet.class);
        when(oldTablet.getId()).thenReturn(1L);
        when(oldIndex.getTablets()).thenReturn(List.of(oldTablet));

        MaterializedIndex latestIndex = mock(MaterializedIndex.class);
        when(latestIndex.getId()).thenReturn(70L);
        when(latestIndex.getMetaId()).thenReturn(50L);
        Tablet latestTablet = mock(Tablet.class);
        when(latestTablet.getId()).thenReturn(2L);
        when(latestIndex.getTablets()).thenReturn(List.of(latestTablet));

        when(pp.getAllMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE))
                .thenReturn(List.of(oldIndex, latestIndex));
        when(pp.getLatestMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE))
                .thenReturn(List.of(latestIndex));
        when(table.getAllPhysicalPartitions()).thenReturn(List.of(pp));

        GlobalStateMgr gsm = buildLockableGsm(db, table);
        GlobalTransactionMgr txnMgr = mockTxnMgrYielding(7777L);
        when(gsm.getGlobalTransactionMgr()).thenReturn(txnMgr);

        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            invokePrivate(job, "runPendingJob");
        }

        Map<Long, List<Long>> p2t = (Map<Long, List<Long>>) getField(job, "partitionToTablets");
        Map<Long, Long> t2i = (Map<Long, Long>) getField(job, "tabletToIndexMetaId");
        assertEquals(Map.of(100L, List.of(2L)), p2t);
        assertFalse(p2t.get(100L).contains(1L));
        assertFalse(p2t.containsKey(999L));
        assertEquals(Map.of(2L, 50L), t2i);
        assertFalse(t2i.containsKey(99L));
    }

    @Test
    public void testRunPendingJob_DbMissingThrows() {
        LakeTableAddIndexJob job = newJob();
        GlobalStateMgr gsm = buildLockableGsm(null, null);
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            assertThrows(AlterCancelException.class, () -> invokePrivate(job, "runPendingJob"));
        }
    }

    @Test
    public void testRunPendingJob_TableMissingThrows() {
        LakeTableAddIndexJob job = newJob();
        Database db = new Database(2L, "db");
        GlobalStateMgr gsm = buildLockableGsm(db, null);
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            assertThrows(AlterCancelException.class, () -> invokePrivate(job, "runPendingJob"));
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testRunPendingJob_NoTabletsSkipsPartition() throws Exception {
        LakeTableAddIndexJob job = newJob();
        Database db = new Database(2L, "db");
        OlapTable table = mock(OlapTable.class);
        PhysicalPartition pp = mock(PhysicalPartition.class);
        when(pp.getId()).thenReturn(100L);
        when(pp.getLatestMaterializedIndices(any())).thenReturn(new ArrayList<>());
        when(table.getAllPhysicalPartitions()).thenReturn(Collections.singletonList(pp));

        GlobalStateMgr gsm = buildLockableGsm(db, table);
        GlobalTransactionMgr txnMgr2 = mockTxnMgrYielding(42L);
        when(gsm.getGlobalTransactionMgr()).thenReturn(txnMgr2);

        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            invokePrivate(job, "runPendingJob");
        }
        Map<Long, List<Long>> p2t = (Map<Long, List<Long>>) getField(job, "partitionToTablets");
        assertTrue(p2t.isEmpty());
        assertEquals(AlterJobV2.JobState.WAITING_TXN, job.getJobState());
    }

    // -------- runWaitingTxnJob --------

    @Test
    public void testRunWaitingTxnJob_DoesNotCancelWhenLastBlockerFinishes() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.WAITING_TXN);
        setField(job, "watershedTxnId", 5L);

        OlapTable table = mock(OlapTable.class);
        when(table.getId()).thenReturn(3L);
        when(table.getState()).thenReturn(OlapTable.OlapTableState.SCHEMA_CHANGE);
        when(table.getAllPhysicalPartitions()).thenReturn(List.of(new PhysicalPartition(11L, 11L)));
        GlobalStateMgr gsm = buildLockableGsm(new Database(2L, "db"), table);
        GlobalTransactionMgr txnMgr = mock(GlobalTransactionMgr.class);
        when(txnMgr.isPreviousTransactionsFinished(eq(5L), eq(2L), any())).thenReturn(false, true);
        when(gsm.getGlobalTransactionMgr()).thenReturn(txnMgr);
        CompactionMgr compactionMgr = new CompactionMgr();
        compactionMgr.handleLoadingFinished(new PartitionIdentifier(2L, 3L, 11L), 2,
                System.currentTimeMillis(), new Quantiles(1.0, 1.0, 101.0));
        when(gsm.getCompactionMgr()).thenReturn(compactionMgr);

        boolean oldSlowdown = Config.lake_enable_ingest_slowdown;
        long oldUpperBound = Config.lake_compaction_score_upper_bound;
        Config.lake_enable_ingest_slowdown = true;
        Config.lake_compaction_score_upper_bound = 100;
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            // The last transaction was running at the first check and became visible before the guard checked again.
            invokePrivate(job, "runWaitingTxnJob");
            verify(txnMgr).getOldestPreviousRunningTransaction(5L, 2L, List.of(3L));
            assertEquals(AlterJobV2.JobState.WAITING_TXN, job.getJobState());
            invokePrivate(job, "runWaitingTxnJob");
            assertEquals(AlterJobV2.JobState.RUNNING, job.getJobState());
        } finally {
            Config.lake_enable_ingest_slowdown = oldSlowdown;
            Config.lake_compaction_score_upper_bound = oldUpperBound;
        }
    }

    /**
     * StarRocksTest#12647: the table does not compact while the job waits. Once a partition's compaction score is
     * above lake_compaction_score_upper_bound, every commit into it is rejected, the commit of the transaction the job
     * waits for included, so the job is cancelled, naming that transaction, instead of keeping the table read-only.
     */
    @Test
    public void testRunWaitingTxnJob_CancelsOnceCommitsAreRejected() throws Exception {
        LakeTableAddIndexJob job = Mockito.spy(newJob());
        Mockito.doNothing().when(job).createConnectContextIfNeeded();
        setField(job, "jobState", AlterJobV2.JobState.WAITING_TXN);
        setField(job, "watershedTxnId", 5L);

        CompactionMgr compactionMgr = new CompactionMgr();
        // The table has partition 11. Partition 12 was dropped, but the scheduler has not cleaned up its statistics.
        OlapTable table = mock(OlapTable.class);
        when(table.getId()).thenReturn(3L);
        when(table.getState()).thenReturn(OlapTable.OlapTableState.SCHEMA_CHANGE);
        when(table.getAllPhysicalPartitions()).thenReturn(List.of(new PhysicalPartition(11L, 11L)));
        GlobalStateMgr gsm = buildLockableGsm(new Database(2L, "db"), table);
        WarehouseManager warehouseManager = mock(WarehouseManager.class);
        when(warehouseManager.acquireComputeResource(any(CRAcquireContext.class)))
                .thenThrow(new IllegalStateException("compute resource unavailable"));
        when(gsm.getWarehouseMgr()).thenReturn(warehouseManager);
        GlobalTransactionMgr txnMgr = mock(GlobalTransactionMgr.class);
        when(txnMgr.isPreviousTransactionsFinished(eq(5L), eq(2L), any())).thenReturn(false);
        TransactionState prepared = mock(TransactionState.class);
        when(prepared.getTransactionId()).thenReturn(4L);
        when(prepared.getLabel()).thenReturn("prepared_load");
        when(prepared.getTransactionStatus()).thenReturn(TransactionStatus.PREPARED);
        // A load into the table, so the cancel message gives its label.
        when(prepared.getTableIdList()).thenReturn(List.of(3L));
        when(txnMgr.getOldestPreviousRunningTransaction(eq(5L), eq(2L), any())).thenReturn(prepared);
        when(gsm.getGlobalTransactionMgr()).thenReturn(txnMgr);
        when(gsm.getCompactionMgr()).thenReturn(compactionMgr);
        PartitionIdentifier partition = new PartitionIdentifier(2L, 3L, 11L);
        PartitionIdentifier droppedPartition = new PartitionIdentifier(2L, 3L, 12L);
        boolean oldSlowdown = Config.lake_enable_ingest_slowdown;
        long oldUpperBound = Config.lake_compaction_score_upper_bound;
        Config.lake_enable_ingest_slowdown = true;
        Config.lake_compaction_score_upper_bound = 100;
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            // At the bound commits still go through, and the job keeps waiting.
            compactionMgr.handleLoadingFinished(partition, 2, System.currentTimeMillis(), new Quantiles(1.0, 1.0, 100.0));
            invokePrivate(job, "runWaitingTxnJob");
            assertEquals(AlterJobV2.JobState.WAITING_TXN, job.getJobState());
            // A score left behind by the dropped partition rejects no commit, so it does not cancel the job either.
            compactionMgr.handleLoadingFinished(droppedPartition, 2, System.currentTimeMillis(),
                    new Quantiles(1.0, 1.0, 500.0));
            invokePrivate(job, "runWaitingTxnJob");
            assertEquals(AlterJobV2.JobState.WAITING_TXN, job.getJobState());

            // Above the bound commits are rejected, and the job can cancel without acquiring a compute resource.
            compactionMgr.handleLoadingFinished(partition, 3, System.currentTimeMillis(), new Quantiles(1.0, 1.0, 101.0));
            job.run();
            assertEquals(AlterJobV2.JobState.CANCELLED, job.getJobState());
            assertTrue(job.errMsg.contains("transaction 4 (label prepared_load, PREPARED)"), job.errMsg);
            assertTrue(job.errMsg.contains("partition 11"), job.errMsg);
            assertTrue(job.errMsg.contains("lake_compaction_score_upper_bound 100"), job.errMsg);
            verify(table).setState(OlapTable.OlapTableState.NORMAL);
        } finally {
            Config.lake_enable_ingest_slowdown = oldSlowdown;
            Config.lake_compaction_score_upper_bound = oldUpperBound;
        }
    }

    /**
     * After a leader change the job comes back in PENDING with its watershed recorded: the fast path journals the
     * watershed while PENDING and enters WAITING_TXN only in memory. A round without a compute resource still cancels
     * it once commits into its table are rejected, since it waits for the same transactions.
     */
    @Test
    public void testReplayedPendingJobIsCancelledWithoutComputeResourceOnceCommitsAreRejected() throws Exception {
        LakeTableAddIndexJob job = Mockito.spy(newJob());
        Mockito.doNothing().when(job).createConnectContextIfNeeded();
        setField(job, "jobState", AlterJobV2.JobState.PENDING);
        setField(job, "watershedTxnId", 5L);

        CompactionMgr compactionMgr = new CompactionMgr();
        OlapTable table = mock(OlapTable.class);
        when(table.getId()).thenReturn(3L);
        when(table.getState()).thenReturn(OlapTable.OlapTableState.SCHEMA_CHANGE);
        when(table.getAllPhysicalPartitions()).thenReturn(List.of(new PhysicalPartition(11L, 11L)));
        GlobalStateMgr gsm = buildLockableGsm(new Database(2L, "db"), table);
        WarehouseManager warehouseManager = mock(WarehouseManager.class);
        when(warehouseManager.acquireComputeResource(any(CRAcquireContext.class)))
                .thenThrow(new IllegalStateException("compute resource unavailable"));
        when(gsm.getWarehouseMgr()).thenReturn(warehouseManager);
        GlobalTransactionMgr txnMgr = mock(GlobalTransactionMgr.class);
        TransactionState prepared = mock(TransactionState.class);
        when(prepared.getTransactionId()).thenReturn(4L);
        when(prepared.getLabel()).thenReturn("prepared_load");
        when(prepared.getTransactionStatus()).thenReturn(TransactionStatus.PREPARED);
        // A load into the table, so the cancel message gives its label.
        when(prepared.getTableIdList()).thenReturn(List.of(3L));
        when(txnMgr.getOldestPreviousRunningTransaction(eq(5L), eq(2L), any())).thenReturn(prepared);
        when(gsm.getGlobalTransactionMgr()).thenReturn(txnMgr);
        when(gsm.getCompactionMgr()).thenReturn(compactionMgr);
        PartitionIdentifier partition = new PartitionIdentifier(2L, 3L, 11L);
        boolean oldSlowdown = Config.lake_enable_ingest_slowdown;
        long oldUpperBound = Config.lake_compaction_score_upper_bound;
        Config.lake_enable_ingest_slowdown = true;
        Config.lake_compaction_score_upper_bound = 100;
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            // At the bound commits still go through: the job stays PENDING until it gets a compute resource.
            compactionMgr.handleLoadingFinished(partition, 2, System.currentTimeMillis(), new Quantiles(1.0, 1.0, 100.0));
            job.run();
            assertEquals(AlterJobV2.JobState.PENDING, job.getJobState());

            // Above the bound commits are rejected, and the job is cancelled without a compute resource.
            compactionMgr.handleLoadingFinished(partition, 3, System.currentTimeMillis(), new Quantiles(1.0, 1.0, 101.0));
            job.run();
            assertEquals(AlterJobV2.JobState.CANCELLED, job.getJobState());
            assertTrue(job.errMsg.contains("transaction 4 (label prepared_load, PREPARED)"), job.errMsg);
            assertTrue(job.errMsg.contains("partition 11"), job.errMsg);
            verify(table).setState(OlapTable.OlapTableState.NORMAL);
        } finally {
            Config.lake_enable_ingest_slowdown = oldSlowdown;
            Config.lake_compaction_score_upper_bound = oldUpperBound;
        }
    }

    @Test
    public void testRunWaitingTxnJob_PreviousTxnsFinishedTransitionsToRunning() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.WAITING_TXN);
        setField(job, "watershedTxnId", 5L);

        GlobalStateMgr gsm = mock(GlobalStateMgr.class);
        GlobalTransactionMgr txnMgr = mock(GlobalTransactionMgr.class);
        when(txnMgr.isPreviousTransactionsFinished(eq(5L), eq(2L), any())).thenReturn(true);
        when(gsm.getGlobalTransactionMgr()).thenReturn(txnMgr);

        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            invokePrivate(job, "runWaitingTxnJob");
        }
        assertEquals(AlterJobV2.JobState.RUNNING, job.getJobState());
    }

    @Test
    public void testRunWaitingTxnJob_TxnMgrThrowsWrappedAsAlterCancel() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.WAITING_TXN);
        setField(job, "watershedTxnId", 5L);

        GlobalStateMgr gsm = mock(GlobalStateMgr.class);
        GlobalTransactionMgr txnMgr = mock(GlobalTransactionMgr.class);
        when(txnMgr.isPreviousTransactionsFinished(anyLong(), anyLong(), any()))
                .thenThrow(new RuntimeException("boom"));
        when(gsm.getGlobalTransactionMgr()).thenReturn(txnMgr);

        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            assertThrows(AlterCancelException.class, () -> invokePrivate(job, "runWaitingTxnJob"));
        }
    }

    // -------- runRunningJob --------

    /** AgentTask whose isFinished() returns the given flag. */
    private static AgentTask mockTaskFinished(boolean finished, long backendId, long sig) {
        AgentTask t = mock(AgentTask.class);
        when(t.isFinished()).thenReturn(finished);
        when(t.getBackendId()).thenReturn(backendId);
        when(t.getSignature()).thenReturn(sig);
        return t;
    }

    @Test
    public void testRunRunningJob_BatchTaskInFlightReturns() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.RUNNING);
        AgentBatchTask batch = new AgentBatchTask();
        batch.addTask(mockTaskFinished(false, 1L, 1L));
        setField(job, "batchTask", batch);

        // The in-flight round also checks the nodes the tasks went to.
        GlobalStateMgr gsm = buildLockableGsm(new Database(2L, "db"), mock(OlapTable.class));
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            invokePrivate(job, "runRunningJob");
        }
        assertEquals(AlterJobV2.JobState.RUNNING, job.getJobState());
    }

    /** A dropped node reports no tasks any more, so nothing resends the ones it had not finished. */
    @Test
    public void testRunRunningJob_CancelsWhenDispatchedNodeIsDropped() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.RUNNING);
        AgentBatchTask batch = new AgentBatchTask();
        batch.addTask(mockTaskFinished(true, 12L, 1L));
        AgentTask lostTask = mockTaskFinished(false, 11L, 2L);
        when(lostTask.getTaskType()).thenReturn(TTaskType.ALTER);
        batch.addTask(lostTask);
        setField(job, "batchTask", batch);
        GlobalStateMgr gsm = buildLockableGsm(new Database(2L, "db"), mock(OlapTable.class));
        SystemInfoService clusterInfo = gsm.getNodeMgr().getClusterInfo();
        when(clusterInfo.getBackendOrComputeNode(12L)).thenReturn(null);

        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            // Node 12 is gone too, but it finished its task first.
            invokePrivate(job, "runRunningJob");
            assertEquals(AlterJobV2.JobState.RUNNING, job.getJobState());

            assertTrue(AgentTaskQueue.addTask(lostTask));
            when(clusterInfo.getBackendOrComputeNode(11L)).thenReturn(null);
            AlterCancelException thrown = assertThrows(AlterCancelException.class,
                    () -> invokePrivate(job, "runRunningJob"));
            assertTrue(thrown.getMessage().contains("node 11 was dropped"), thrown.getMessage());
        } finally {
            AgentTaskQueue.removeTask(11L, TTaskType.ALTER, 2L);
        }
    }

    /**
     * A node restarted on an older binary loses the tasks it was sent, and the task report does not resend them to a
     * node without the fast path (AlterReplicaTask#shouldResend). The job waits while the node is uncertified and
     * cancels once its heartbeat shows the fast path is gone, instead of holding the table until the alter timeout.
     */
    @Test
    public void testRunRunningJob_CancelsWhenDispatchedNodeLosesFastPath() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.RUNNING);
        AgentBatchTask batch = new AgentBatchTask();
        batch.addTask(mockTaskFinished(true, 12L, 1L));
        batch.addTask(mockTaskFinished(false, 11L, 2L));
        setField(job, "batchTask", batch);
        GlobalStateMgr gsm = buildLockableGsm(new Database(2L, "db"), mock(OlapTable.class));
        ComputeNode node = mock(ComputeNode.class);
        when(node.getId()).thenReturn(11L);
        when(gsm.getNodeMgr().getClusterInfo().getBackendOrComputeNode(11L)).thenReturn(node);

        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            when(node.isSupportLakeIndexFastPath()).thenReturn(false);
            invokePrivate(job, "runRunningJob");
            assertEquals(AlterJobV2.JobState.RUNNING, job.getJobState());

            when(node.hasLakeIndexFastPathHeartbeat(TEST_LEADER_LEASE)).thenReturn(true);
            AlterCancelException thrown = assertThrows(AlterCancelException.class,
                    () -> invokePrivate(job, "runRunningJob"));
            assertTrue(thrown.getMessage().contains("compute node 11"), thrown.getMessage());
        }
    }

    /**
     * The job acquires a CN group of its warehouse at every scheduling round, not necessarily the default one, so
     * admission must see a node without the fast path in any group.
     */
    @Test
    public void testComputeNodesWithoutFastPathCoversEveryCnGroup() {
        long warehouseId = WarehouseManager.DEFAULT_WAREHOUSE_ID;
        GlobalStateMgr gsm = buildLockableGsm(new Database(2L, "db"), mock(OlapTable.class));
        WarehouseManager wm = mock(WarehouseManager.class);
        ComputeResourceProvider provider = mock(ComputeResourceProvider.class);
        Warehouse warehouse = mock(Warehouse.class);
        when(gsm.getWarehouseMgr()).thenReturn(wm);
        when(wm.getComputeResourceProvider()).thenReturn(provider);
        when(wm.getWarehouse(warehouseId)).thenReturn(warehouse);
        when(warehouse.getWorkerGroupIds()).thenReturn(List.of(0L, 7L));
        ComputeResource defaultGroup = mock(ComputeResource.class);
        ComputeResource otherGroup = mock(ComputeResource.class);
        when(provider.ofComputeResource(warehouseId, 0L)).thenReturn(defaultGroup);
        when(provider.ofComputeResource(warehouseId, 7L)).thenReturn(otherGroup);
        when(wm.getAllComputeNodeIds(defaultGroup)).thenReturn(List.of(11L));
        when(wm.getAllComputeNodeIds(otherGroup)).thenReturn(List.of(12L));
        ComputeNode upgraded = mock(ComputeNode.class);
        when(upgraded.isSupportLakeIndexFastPath()).thenReturn(true);
        when(gsm.getNodeMgr().getClusterInfo().getBackendOrComputeNode(11L)).thenReturn(upgraded);
        when(gsm.getNodeMgr().getClusterInfo().getBackendOrComputeNode(12L)).thenReturn(mock(ComputeNode.class));

        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            assertEquals(List.of(12L), LakeTableIndexFastPathJobBase.computeNodesWithoutFastPath(warehouseId));
        }
    }

    @Test
    public void testRunRunningJob_BatchTaskTimeoutThrows() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.RUNNING);
        // Force the timeout window closed.
        setField(job, "createTimeMs", 0L);
        setField(job, "timeoutMs", 1L);
        AgentBatchTask batch = new AgentBatchTask();
        batch.addTask(mockTaskFinished(false, 1L, 1L));
        setField(job, "batchTask", batch);

        GlobalStateMgr gsm = buildLockableGsm(new Database(2L, "db"), mock(OlapTable.class));
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            AlterCancelException thrown = assertThrows(AlterCancelException.class,
                    () -> invokePrivate(job, "runRunningJob"));
            assertTrue(thrown.getMessage().contains("timeout"), thrown.getMessage());
        }
    }

    @Test
    public void testRunRunningJob_PartialFailureThrows() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.RUNNING);
        AgentBatchTask batch = new AgentBatchTask();
        batch.addTask(mockTaskFinished(true, 1L, 1L));
        // Force getFinishedTaskNum() < getTaskNum() to simulate the
        // inconsistency the production check guards against. Use
        // doReturn().when() because spy + when() invokes the real method.
        AgentBatchTask spied = Mockito.spy(batch);
        Mockito.doReturn(true).when(spied).isFinished();
        Mockito.doReturn(0).when(spied).getFinishedTaskNum();
        Mockito.doReturn(1).when(spied).getTaskNum();
        setField(job, "batchTask", spied);

        assertThrows(AlterCancelException.class, () -> invokePrivate(job, "runRunningJob"));
    }

    @Test
    public void testRunRunningJob_HappyPathPersistsFinishedRewriting() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.RUNNING);
        Map<Long, List<Long>> p2t = new HashMap<>();
        p2t.put(100L, Collections.singletonList(1L));
        setField(job, "partitionToTablets", p2t);
        Map<Long, Long> t2i = new HashMap<>();
        t2i.put(1L, 50L);
        setField(job, "tabletToIndexMetaId", t2i);

        AgentBatchTask batch = new AgentBatchTask();
        batch.addTask(mockTaskFinished(true, 1L, 1L));
        setField(job, "batchTask", batch);

        Database db = new Database(2L, "db");
        OlapTable table = mock(OlapTable.class);
        PhysicalPartition pp = mock(PhysicalPartition.class);
        when(pp.getNextVersion()).thenReturn(5L);
        when(table.getPhysicalPartition(100L)).thenReturn(pp);

        GlobalStateMgr gsm = buildLockableGsm(db, table);
        GtidGenerator gtidGenerator = mock(GtidGenerator.class);
        when(gtidGenerator.nextGtid()).thenReturn(42L);
        when(gsm.getGtidGenerator()).thenReturn(gtidGenerator);
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            invokePrivate(job, "runRunningJob");
        }
        @SuppressWarnings("unchecked")
        Map<Long, Long> commitMap = (Map<Long, Long>) getField(job, "commitVersionMap");
        assertEquals(Long.valueOf(5L), commitMap.get(100L));
        // The commit versions carry the gtid drawn when they were reserved.
        assertEquals(42L, getField(job, "commitGtid"));
        assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job.getJobState());
        // updateNextVersion runnable should have flipped the next version on the partition.
        verify(pp).setNextVersion(6L);
    }

    @Test
    public void testRunRunningJob_DbMissingThrows() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.RUNNING);
        AgentBatchTask batch = new AgentBatchTask();
        batch.addTask(mockTaskFinished(true, 1L, 1L));
        setField(job, "batchTask", batch);

        GlobalStateMgr gsm = buildLockableGsm(null, null);
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            assertThrows(AlterCancelException.class, () -> invokePrivate(job, "runRunningJob"));
        }
    }

    @Test
    public void testRunRunningJob_ConvertsConstructionRuntimeException() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.RUNNING);
        OlapTable table = mock(OlapTable.class);
        PhysicalPartition pp = configureRunningDispatch(job, table, 1L);
        GlobalStateMgr gsm = buildLockableGsm(new Database(2L, "db"), table);
        WarehouseManager wm = mock(WarehouseManager.class);
        ComputeNode cn = mock(ComputeNode.class);
        when(cn.isSupportLakeIndexFastPath()).thenReturn(true);
        when(cn.hasLakeIndexFastPathHeartbeat(TEST_LEADER_LEASE)).thenReturn(true);
        when(cn.getId()).thenReturn(11L);
        when(wm.getComputeNodeAssignedToTablet(any(), anyLong())).thenReturn(cn);
        when(gsm.getWarehouseMgr()).thenReturn(wm);

        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
                MockedStatic<SchemaInfo> schemaStatic = Mockito.mockStatic(SchemaInfo.class);
                MockedStatic<AgentTaskQueue> queueStatic = Mockito.mockStatic(AgentTaskQueue.class);
                MockedStatic<AgentTaskExecutor> executorStatic = Mockito.mockStatic(AgentTaskExecutor.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            schemaStatic.when(() -> SchemaInfo.fromMaterializedIndex(eq(table), eq(50L), any()))
                    .thenThrow(new RuntimeException("schema boom"));

            AlterCancelException thrown = assertThrows(AlterCancelException.class,
                    () -> invokePrivate(job, "runRunningJob"));
            assertTrue(thrown.getMessage().contains("1"));
            assertTrue(thrown.getMessage().contains("schema boom"));
            assertFailedDispatchLeavesRunning(job, pp, gsm);
            queueStatic.verify(() -> AgentTaskQueue.addBatchTask(any()), never());
            executorStatic.verify(() -> AgentTaskExecutor.submit(any()), never());
        }
    }

    @Test
    public void testRunRunningJob_PreservesAlterCancelException() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.RUNNING);
        OlapTable table = mock(OlapTable.class);
        PhysicalPartition pp = configureRunningDispatch(job, table, 1L);
        GlobalStateMgr gsm = buildLockableGsm(new Database(2L, "db"), table);
        WarehouseManager wm = mock(WarehouseManager.class);
        when(wm.getComputeNodeAssignedToTablet(any(), anyLong())).thenReturn(null);
        when(gsm.getWarehouseMgr()).thenReturn(wm);

        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);

            AlterCancelException thrown = assertThrows(AlterCancelException.class,
                    () -> invokePrivate(job, "runRunningJob"));
            assertEquals("no alive backend for tablet 1", thrown.getMessage());
            assertFailedDispatchLeavesRunning(job, pp, gsm);
        }
    }

    /**
     * Dispatch trusts a node's fast-path flag only once the node has answered a heartbeat of this leader session:
     * before that the flag may be stale either way (an image older than the field, a downgrade during a leader
     * change, a restart since a failed heartbeat). An uncertified node defers the dispatch, and a certified node that
     * lacks the fast path cancels the job; neither sends anything.
     */
    @Test
    public void testRunRunningJob_DispatchTrustsOnlyACertifiedFlag() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.RUNNING);
        OlapTable table = mock(OlapTable.class);
        PhysicalPartition pp = configureRunningDispatch(job, table, 1L);
        GlobalStateMgr gsm = buildLockableGsm(new Database(2L, "db"), table);
        WarehouseManager wm = mock(WarehouseManager.class);
        ComputeNode node = mock(ComputeNode.class);
        when(node.getId()).thenReturn(11L);
        when(wm.getComputeNodeAssignedToTablet(any(), anyLong())).thenReturn(node);
        when(gsm.getWarehouseMgr()).thenReturn(wm);

        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
                MockedStatic<AgentTaskQueue> queueStatic = Mockito.mockStatic(AgentTaskQueue.class);
                MockedStatic<AgentTaskExecutor> executorStatic = Mockito.mockStatic(AgentTaskExecutor.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);

            when(node.isSupportLakeIndexFastPath()).thenReturn(true);
            when(node.hasLakeIndexFastPathHeartbeat(TEST_LEADER_LEASE)).thenReturn(false);
            invokePrivate(job, "runRunningJob");
            assertFailedDispatchLeavesRunning(job, pp, gsm);

            when(node.isSupportLakeIndexFastPath()).thenReturn(false);
            when(node.hasLakeIndexFastPathHeartbeat(TEST_LEADER_LEASE)).thenReturn(true);
            AlterCancelException thrown = assertThrows(AlterCancelException.class,
                    () -> invokePrivate(job, "runRunningJob"));
            assertTrue(thrown.getMessage().contains("compute node 11"), thrown.getMessage());
            assertFailedDispatchLeavesRunning(job, pp, gsm);
            queueStatic.verify(() -> AgentTaskQueue.addTask(any()), never());
            executorStatic.verify(() -> AgentTaskExecutor.submit(any()), never());
        }
    }

    @Test
    public void testRunRunningJob_CleansOnlyOwnedTasksOnRegistrationRefusal() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.RUNNING);
        OlapTable table = mock(OlapTable.class);
        PhysicalPartition pp = configureRunningDispatch(job, table, 1L, 2L);
        GlobalStateMgr gsm = buildLockableGsm(new Database(2L, "db"), table);
        WarehouseManager wm = mock(WarehouseManager.class);
        ComputeNode cn = mock(ComputeNode.class);
        when(cn.isSupportLakeIndexFastPath()).thenReturn(true);
        when(cn.hasLakeIndexFastPathHeartbeat(TEST_LEADER_LEASE)).thenReturn(true);
        when(cn.getId()).thenReturn(11L);
        when(wm.getComputeNodeAssignedToTablet(any(), anyLong())).thenReturn(cn);
        when(gsm.getWarehouseMgr()).thenReturn(wm);
        SchemaInfo schemaInfo = mock(SchemaInfo.class);
        when(schemaInfo.toTabletSchema()).thenReturn(new TTabletSchema());
        ArgumentCaptor<AgentTask> registeredCaptor = ArgumentCaptor.forClass(AgentTask.class);

        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
                MockedStatic<SchemaInfo> schemaStatic = Mockito.mockStatic(SchemaInfo.class);
                MockedStatic<AgentTaskQueue> queueStatic = Mockito.mockStatic(AgentTaskQueue.class);
                MockedStatic<AgentTaskExecutor> executorStatic = Mockito.mockStatic(AgentTaskExecutor.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            schemaStatic.when(() -> SchemaInfo.fromMaterializedIndex(eq(table), eq(50L), any()))
                    .thenReturn(schemaInfo);
            queueStatic.when(() -> AgentTaskQueue.addTask(any())).thenReturn(true, false);

            assertThrows(AlterCancelException.class, () -> invokePrivate(job, "runRunningJob"));
            queueStatic.verify(() -> AgentTaskQueue.addTask(registeredCaptor.capture()), times(2));
            List<AgentTask> attemptedTasks = registeredCaptor.getAllValues();
            AgentTask ownedTask = attemptedTasks.get(0);
            AgentTask refusedTask = attemptedTasks.get(1);
            queueStatic.verify(() -> AgentTaskQueue.removeTask(ownedTask.getBackendId(), TTaskType.ALTER,
                    ownedTask.getSignature()), times(1));
            queueStatic.verify(() -> AgentTaskQueue.removeTask(refusedTask.getBackendId(), TTaskType.ALTER,
                    refusedTask.getSignature()), never());
            queueStatic.verify(() -> AgentTaskQueue.addBatchTask(any()), never());
            executorStatic.verify(() -> AgentTaskExecutor.submit(any()), never());
            assertFailedDispatchLeavesRunning(job, pp, gsm);
        }
    }

    @Test
    public void testRunRunningJob_CleansOwnedTasksOnExecutorRejection() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.RUNNING);
        OlapTable table = mock(OlapTable.class);
        PhysicalPartition pp = configureRunningDispatch(job, table, 1L, 2L);
        GlobalStateMgr gsm = buildLockableGsm(new Database(2L, "db"), table);
        WarehouseManager wm = mock(WarehouseManager.class);
        ComputeNode cn = mock(ComputeNode.class);
        when(cn.isSupportLakeIndexFastPath()).thenReturn(true);
        when(cn.hasLakeIndexFastPathHeartbeat(TEST_LEADER_LEASE)).thenReturn(true);
        when(cn.getId()).thenReturn(11L);
        when(wm.getComputeNodeAssignedToTablet(any(), anyLong())).thenReturn(cn);
        when(gsm.getWarehouseMgr()).thenReturn(wm);
        SchemaInfo schemaInfo = mock(SchemaInfo.class);
        when(schemaInfo.toTabletSchema()).thenReturn(new TTabletSchema());
        ArgumentCaptor<AgentTask> registeredCaptor = ArgumentCaptor.forClass(AgentTask.class);

        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
                MockedStatic<SchemaInfo> schemaStatic = Mockito.mockStatic(SchemaInfo.class);
                MockedStatic<AgentTaskQueue> queueStatic = Mockito.mockStatic(AgentTaskQueue.class);
                MockedStatic<AgentTaskExecutor> executorStatic = Mockito.mockStatic(AgentTaskExecutor.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            schemaStatic.when(() -> SchemaInfo.fromMaterializedIndex(eq(table), eq(50L), any()))
                    .thenReturn(schemaInfo);
            queueStatic.when(() -> AgentTaskQueue.addTask(any())).thenReturn(true);
            executorStatic.when(() -> AgentTaskExecutor.submit(any())).thenThrow(new RuntimeException("executor boom"));

            AlterCancelException thrown = assertThrows(AlterCancelException.class,
                    () -> invokePrivate(job, "runRunningJob"));
            assertTrue(thrown.getMessage().contains("1"));
            assertTrue(thrown.getMessage().contains("executor boom"));
            queueStatic.verify(() -> AgentTaskQueue.addTask(registeredCaptor.capture()), times(2));
            for (AgentTask task : registeredCaptor.getAllValues()) {
                queueStatic.verify(() -> AgentTaskQueue.removeTask(task.getBackendId(), TTaskType.ALTER,
                        task.getSignature()), times(1));
            }
            queueStatic.verify(() -> AgentTaskQueue.addBatchTask(any()), never());
            assertFailedDispatchLeavesRunning(job, pp, gsm);
        }
    }

    // -------- runFinishedRewritingJob / lakePublishVersion --------

    /** Pre-populate publishVersionFuture with a completed Boolean future to skip the executor. */
    private static void setPublishFuture(LakeTableAddIndexJob job, boolean value) throws Exception {
        CompletableFuture<Boolean> f = new CompletableFuture<>();
        f.complete(value);
        setField(job, "publishVersionFuture", f);
    }

    /**
     * A table whose physical partition 100 is at {@code visibleVersion}, for a job with commit version 5 on it.
     */
    private GlobalStateMgr buildGsmWithPartition(LakeTableAddIndexJob job, PhysicalPartition pp, long visibleVersion)
            throws Exception {
        setField(job, "commitVersionMap", new HashMap<>(Map.of(100L, 5L)));
        OlapTable table = mock(OlapTable.class);
        when(table.getIndexes()).thenReturn(new ArrayList<>());
        when(table.getPhysicalPartition(100L)).thenReturn(pp);
        when(pp.getVisibleVersion()).thenReturn(visibleVersion);
        return buildLockableGsm(new Database(2L, "db"), table);
    }

    @Test
    public void testRunFinishedRewritingJob_PublishVersionPendingReturns() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.FINISHED_REWRITING);
        // Future not yet done -> publishVersion() returns false; method returns early.
        CompletableFuture<Boolean> pending = new CompletableFuture<>();
        setField(job, "publishVersionFuture", pending);
        PhysicalPartition pp = mock(PhysicalPartition.class);
        GlobalStateMgr gsm = buildGsmWithPartition(job, pp, 4L);

        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            invokePrivate(job, "runFinishedRewritingJob");
        }
        assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job.getJobState());
        verify(pp, never()).setVisibleVersion(anyLong(), anyLong());
    }

    @Test
    public void testRunFinishedRewritingJob_PublishPendingTimeoutThrows() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.FINISHED_REWRITING);
        setField(job, "createTimeMs", 0L);
        setField(job, "timeoutMs", 1L);
        CompletableFuture<Boolean> pending = new CompletableFuture<>();
        setField(job, "publishVersionFuture", pending);
        GlobalStateMgr gsm = buildGsmWithPartition(job, mock(PhysicalPartition.class), 4L);

        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            AlterCancelException e = assertThrows(AlterCancelException.class,
                    () -> invokePrivate(job, "runFinishedRewritingJob"));
            assertTrue(e.getMessage().contains("publish timeout"), e.getMessage());
        }
    }

    /**
     * A load that committed after the watershed holds version 4, below the job's commit version 5, and is not
     * visible yet. The job must neither publish on top of version 4 nor make version 5 visible: the load could
     * then never finish.
     */
    @Test
    public void testRunFinishedRewritingJob_WaitsForVersionBelowCommitVersion() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.FINISHED_REWRITING);
        PhysicalPartition pp = mock(PhysicalPartition.class);
        GlobalStateMgr gsm = buildGsmWithPartition(job, pp, 3L);

        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            invokePrivate(job, "runFinishedRewritingJob");
        }
        assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job.getJobState());
        assertNull(getField(job, "publishVersionFuture"));
        verify(pp, never()).setVisibleVersion(anyLong(), anyLong());
    }

    /**
     * An earlier attempt of the finish step made the commit version visible and later loads moved the partition
     * on before the job reached FINISHED. Finishing now must not move the visible version back.
     */
    @Test
    public void testRunFinishedRewritingJob_DoesNotMoveVisibleVersionBack() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.FINISHED_REWRITING);
        setPublishFuture(job, true);
        PhysicalPartition pp = mock(PhysicalPartition.class);
        GlobalStateMgr gsm = buildGsmWithPartition(job, pp, 7L);

        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            invokePrivate(job, "runFinishedRewritingJob");
        }
        assertEquals(AlterJobV2.JobState.FINISHED, job.getJobState());
        verify(pp, never()).setVisibleVersion(anyLong(), anyLong());
    }

    @Test
    public void testRunFinishedRewritingJob_HappyPath() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.FINISHED_REWRITING);
        Map<Long, Long> commit = new HashMap<>();
        commit.put(100L, 5L);
        setField(job, "commitVersionMap", commit);
        setPublishFuture(job, true);

        Database db = new Database(2L, "db");
        OlapTable table = mock(OlapTable.class);
        when(table.getIndexes()).thenReturn(new ArrayList<>());
        PhysicalPartition pp = mock(PhysicalPartition.class);
        when(pp.getVisibleVersion()).thenReturn(4L);
        when(table.getPhysicalPartition(100L)).thenReturn(pp);

        GlobalStateMgr gsm = buildLockableGsm(db, table);
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            invokePrivate(job, "runFinishedRewritingJob");
        }
        verify(pp).setVisibleVersion(eq(5L), anyLong());
        verify(table).setState(OlapTable.OlapTableState.NORMAL);
        assertEquals(AlterJobV2.JobState.FINISHED, job.getJobState());
    }

    /**
     * Regression test for the "schema for load not found which should not happen" publish wedge
     * (StarRocksTest#12167): the bloom-filter / ADD INDEX fast path re-stamps each affected index meta
     * with a NEW schema id in place, retiring the previous id from the catalog. A load already bound to
     * the retired id and published after the flip must still be able to resolve its schema, so the flip
     * has to record it as history.
     */
    @Test
    public void testRunFinishedRewritingJob_RecordsRetiredSchemaAsHistory() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.FINISHED_REWRITING);
        Map<Long, Long> commit = new HashMap<>();
        commit.put(100L, 5L);
        setField(job, "commitVersionMap", commit);
        setPublishFuture(job, true);
        // The meta this flip re-stamps, i.e. the one whose current schema id is about to be retired.
        job.putNewSchema(7L, 4242L, 2L);

        Database db = new Database(2L, "db");
        OlapTable table = mock(OlapTable.class);
        when(table.getIndexes()).thenReturn(new ArrayList<>());
        PhysicalPartition pp = mock(PhysicalPartition.class);
        when(pp.getVisibleVersion()).thenReturn(4L);
        when(table.getPhysicalPartition(100L)).thenReturn(pp);
        MaterializedIndexMeta retiredMeta = mock(MaterializedIndexMeta.class);
        when(retiredMeta.getSchemaId()).thenReturn(999L);
        when(retiredMeta.getSchemaVersion()).thenReturn(1);
        when(retiredMeta.getKeysType()).thenReturn(KeysType.DUP_KEYS);
        when(retiredMeta.getShortKeyColumnCount()).thenReturn((short) 1);
        when(retiredMeta.getSchema()).thenReturn(List.of(new Column("c0", com.starrocks.type.IntegerType.INT)));
        when(retiredMeta.shallowCopy()).thenReturn(retiredMeta);
        when(table.getIndexMetaByMetaId(7L)).thenReturn(retiredMeta);
        when(table.getStorageType()).thenReturn(TStorageType.COLUMN);
        when(table.getCopiedIndexes()).thenReturn(new ArrayList<>());
        when(table.getBaseIndexMetaId()).thenReturn(7L);
        when(table.getIndexMetaIdToMeta()).thenReturn(new HashMap<>());

        GlobalStateMgr gsm = buildLockableGsm(db, table);
        GlobalTransactionMgr txnMgr = mock(GlobalTransactionMgr.class);
        TransactionIdGenerator idGenerator = mock(TransactionIdGenerator.class);
        when(idGenerator.getNextTransactionId()).thenReturn(555L);
        when(txnMgr.getTransactionIDGenerator()).thenReturn(idGenerator);
        when(gsm.getGlobalTransactionMgr()).thenReturn(txnMgr);

        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            invokePrivate(job, "runFinishedRewritingJob");
        }

        assertEquals(AlterJobV2.JobState.FINISHED, job.getJobState());
        OlapTableHistorySchema history = job.getHistorySchema().orElse(null);
        assertNotNull(history, "the flip must record the schema it retired");
        assertEquals(555L, history.getHistoryTxnIdThreshold());
        assertFalse(history.isExpired());
    }

    @Test
    public void testRunFinishedRewritingJob_DbMissingThrows() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.FINISHED_REWRITING);
        setPublishFuture(job, true);

        GlobalStateMgr gsm = buildLockableGsm(null, null);
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            assertThrows(AlterCancelException.class, () -> invokePrivate(job, "runFinishedRewritingJob"));
        }
    }

    // -------- lakePublishVersion --------

    @Test
    public void testLakePublishVersion_DbMissingReturnsFalse() {
        LakeTableAddIndexJob job = newJob();
        GlobalStateMgr gsm = mock(GlobalStateMgr.class);
        LocalMetastore lm = mock(LocalMetastore.class);
        when(lm.getDb(anyLong())).thenReturn(null);
        when(gsm.getLocalMetastore()).thenReturn(lm);
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            assertFalse(job.lakePublishVersion());
        }
    }

    @Test
    public void testLakePublishVersion_TableMissingReturnsFalse() {
        LakeTableAddIndexJob job = newJob();
        Database db = new Database(2L, "db");
        GlobalStateMgr gsm = mock(GlobalStateMgr.class);
        LocalMetastore lm = mock(LocalMetastore.class);
        when(lm.getDb(anyLong())).thenReturn(db);
        when(lm.getTable(anyLong(), anyLong())).thenReturn(null);
        when(gsm.getLocalMetastore()).thenReturn(lm);
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            assertFalse(job.lakePublishVersion());
        }
    }

    @Test
    public void testLakePublishVersion_PartitionDisappearedReturnsFalse() throws Exception {
        LakeTableAddIndexJob job = newJob();
        Map<Long, Long> commit = new HashMap<>();
        commit.put(100L, 5L);
        setField(job, "commitVersionMap", commit);

        Database db = new Database(2L, "db");
        OlapTable table = mock(OlapTable.class);
        // Stub isFileBundling so lakePublishVersion reaches the partition lookup
        // rather than unboxing a null and returning false from the catch.
        when(table.isFileBundling()).thenReturn(false);
        when(table.getPhysicalPartition(100L)).thenReturn(null);

        GlobalStateMgr gsm = mock(GlobalStateMgr.class);
        LocalMetastore lm = mock(LocalMetastore.class);
        when(lm.getDb(anyLong())).thenReturn(db);
        when(lm.getTable(anyLong(), anyLong())).thenReturn(table);
        when(gsm.getLocalMetastore()).thenReturn(lm);
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            assertFalse(job.lakePublishVersion());
            // Confirm we returned false via the partition-disappeared branch, not the catch.
            verify(table).getPhysicalPartition(100L);
        }
    }

    @Test
    public void testLakePublishVersion_HappyPath() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "watershedTxnId", 7L);
        Map<Long, Long> commit = new HashMap<>();
        commit.put(100L, 5L);
        setField(job, "commitVersionMap", commit);

        Database db = new Database(2L, "db");
        OlapTable table = mock(OlapTable.class);
        // Non-file-bundling table: the per-tablet publish path (useAggregatePublish=false)
        // must be used, unchanged. isFileBundling() returns a boxed Boolean, so it must be
        // stubbed or the new unbox would NPE into lakePublishVersion's catch and return false.
        when(table.isFileBundling()).thenReturn(false);
        PhysicalPartition pp = mock(PhysicalPartition.class);
        MaterializedIndex idx = mock(MaterializedIndex.class);
        when(idx.getTablets()).thenReturn(new ArrayList<>());
        // lakePublishVersion iterates every latest visible logical index on
        // the partition to publish base + rollup/sync-MV tablets together.
        when(pp.getLatestMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE))
                .thenReturn(Collections.singletonList(idx));
        when(table.getPhysicalPartition(100L)).thenReturn(pp);

        GlobalStateMgr gsm = mock(GlobalStateMgr.class);
        LocalMetastore lm = mock(LocalMetastore.class);
        when(lm.getDb(anyLong())).thenReturn(db);
        when(lm.getTable(anyLong(), anyLong())).thenReturn(table);
        when(gsm.getLocalMetastore()).thenReturn(lm);
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
                MockedStatic<Utils> utilsStatic = Mockito.mockStatic(Utils.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            // Utils.publishVersion is a no-op overload accepting
            // (List, TxnInfoPB, long, long, ComputeResource, boolean useAggregatePublish, boolean isRetryPublish).
            utilsStatic.when(() -> Utils.publishVersion(any(), any(), anyLong(), anyLong(), any(), anyBoolean(),
                    anyBoolean()))
                    .thenAnswer(inv -> null);
            assertTrue(job.lakePublishVersion());
            // Per-tablet publish (useAggregatePublish=false); the aggregate path is NOT used.
            utilsStatic.verify(() -> Utils.publishVersion(any(), any(), eq(4L), eq(5L), any(), eq(false), anyBoolean()),
                    times(1));
            utilsStatic.verify(() -> Utils.publishVersion(any(), any(), anyLong(), anyLong(), any(), eq(true),
                    anyBoolean()),
                    never());
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testLakePublishVersion_NonBundledExcludesRetainedGenerations() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "watershedTxnId", 7L);
        setField(job, "commitVersionMap", Map.of(100L, 5L));

        Database db = new Database(2L, "db");
        OlapTable table = mock(OlapTable.class);
        when(table.isFileBundling()).thenReturn(false);
        PhysicalPartition pp = mock(PhysicalPartition.class);
        Tablet oldTablet = new LakeTablet(101L);
        MaterializedIndex oldIndex = mock(MaterializedIndex.class);
        when(oldIndex.getTablets()).thenReturn(List.of(oldTablet));
        Tablet latestBaseTablet = new LakeTablet(201L);
        MaterializedIndex latestBaseIndex = mock(MaterializedIndex.class);
        when(latestBaseIndex.getTablets()).thenReturn(List.of(latestBaseTablet));
        Tablet latestRollupTablet = new LakeTablet(202L);
        MaterializedIndex latestRollupIndex = mock(MaterializedIndex.class);
        when(latestRollupIndex.getTablets()).thenReturn(List.of(latestRollupTablet));
        when(pp.getAllMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE))
                .thenReturn(List.of(oldIndex, latestBaseIndex, latestRollupIndex));
        when(pp.getLatestMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE))
                .thenReturn(List.of(latestBaseIndex, latestRollupIndex));
        when(table.getPhysicalPartition(100L)).thenReturn(pp);

        GlobalStateMgr gsm = mock(GlobalStateMgr.class);
        LocalMetastore lm = mock(LocalMetastore.class);
        when(lm.getDb(anyLong())).thenReturn(db);
        when(lm.getTable(anyLong(), anyLong())).thenReturn(table);
        when(gsm.getLocalMetastore()).thenReturn(lm);
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
                MockedStatic<Utils> utilsStatic = Mockito.mockStatic(Utils.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            utilsStatic.when(() -> Utils.publishVersion(any(), any(), anyLong(), anyLong(), any(), anyBoolean(),
                    anyBoolean()))
                    .thenAnswer(invocation -> null);

            assertTrue(job.lakePublishVersion());

            ArgumentCaptor<List<Tablet>> tabletsCaptor = ArgumentCaptor.forClass(List.class);
            utilsStatic.verify(() -> Utils.publishVersion(tabletsCaptor.capture(), any(), eq(4L), eq(5L), any(),
                    eq(false), anyBoolean()), times(2));
            List<List<Tablet>> published = tabletsCaptor.getAllValues();
            assertEquals(List.of(List.of(latestBaseTablet), List.of(latestRollupTablet)), published);
            assertEquals(201L, published.get(0).get(0).getId());
            assertEquals(202L, published.get(1).get(0).getId());
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testLakePublishVersion_FileBundlingUsesLatestGenerationPerLogicalIndex() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "commitVersionMap", Map.of(100L, 5L));

        Database db = new Database(2L, "db");
        OlapTable table = mock(OlapTable.class);
        when(table.isFileBundling()).thenReturn(true);
        PhysicalPartition pp = mock(PhysicalPartition.class);
        Tablet oldTablet = new LakeTablet(101L);
        MaterializedIndex oldIndex = mock(MaterializedIndex.class);
        when(oldIndex.getTablets()).thenReturn(List.of(oldTablet));
        Tablet latestBaseTablet = new LakeTablet(201L);
        MaterializedIndex latestBaseIndex = mock(MaterializedIndex.class);
        when(latestBaseIndex.getTablets()).thenReturn(List.of(latestBaseTablet));
        Tablet latestRollupTablet = new LakeTablet(202L);
        MaterializedIndex latestRollupIndex = mock(MaterializedIndex.class);
        when(latestRollupIndex.getTablets()).thenReturn(List.of(latestRollupTablet));
        when(pp.getAllMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE))
                .thenReturn(List.of(oldIndex, latestBaseIndex, latestRollupIndex));
        when(pp.getLatestMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE))
                .thenReturn(List.of(latestBaseIndex, latestRollupIndex));
        when(table.getPhysicalPartition(100L)).thenReturn(pp);

        GlobalStateMgr gsm = mock(GlobalStateMgr.class);
        LocalMetastore lm = mock(LocalMetastore.class);
        when(lm.getDb(anyLong())).thenReturn(db);
        when(lm.getTable(anyLong(), anyLong())).thenReturn(table);
        when(gsm.getLocalMetastore()).thenReturn(lm);
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
                MockedStatic<Utils> utilsStatic = Mockito.mockStatic(Utils.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            utilsStatic.when(() -> Utils.publishVersion(any(), any(), anyLong(), anyLong(), any(), anyBoolean(),
                    anyBoolean()))
                    .thenAnswer(invocation -> null);

            assertTrue(job.lakePublishVersion());

            ArgumentCaptor<List<Tablet>> tabletsCaptor = ArgumentCaptor.forClass(List.class);
            utilsStatic.verify(() -> Utils.publishVersion(tabletsCaptor.capture(), any(), eq(4L), eq(5L), any(),
                    eq(true), anyBoolean()), times(1));
            List<Tablet> published = tabletsCaptor.getValue();
            assertEquals(List.of(latestBaseTablet, latestRollupTablet), published);
            assertEquals(201L, published.get(0).getId());
            assertEquals(202L, published.get(1).getId());
            utilsStatic.verify(() -> Utils.publishVersion(any(), any(), anyLong(), anyLong(), any(), eq(false),
                    anyBoolean()),
                    never());
        }
    }

    @Test
    public void testLakePublishVersion_UtilsThrowsReturnsFalse() throws Exception {
        LakeTableAddIndexJob job = newJob();
        Map<Long, Long> commit = new HashMap<>();
        commit.put(100L, 5L);
        setField(job, "commitVersionMap", commit);

        Database db = new Database(2L, "db");
        OlapTable table = mock(OlapTable.class);
        when(table.isFileBundling()).thenReturn(false);
        PhysicalPartition pp = mock(PhysicalPartition.class);
        MaterializedIndex idx = mock(MaterializedIndex.class);
        when(idx.getTablets()).thenReturn(new ArrayList<>());
        when(pp.getLatestMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE))
                .thenReturn(Collections.singletonList(idx));
        when(table.getPhysicalPartition(100L)).thenReturn(pp);

        GlobalStateMgr gsm = mock(GlobalStateMgr.class);
        LocalMetastore lm = mock(LocalMetastore.class);
        when(lm.getDb(anyLong())).thenReturn(db);
        when(lm.getTable(anyLong(), anyLong())).thenReturn(table);
        when(gsm.getLocalMetastore()).thenReturn(lm);
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
                MockedStatic<Utils> utilsStatic = Mockito.mockStatic(Utils.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            utilsStatic.when(() -> Utils.publishVersion(any(), any(), anyLong(), anyLong(), any(), anyBoolean(),
                    anyBoolean()))
                    .thenThrow(new RuntimeException("rpc fail"));
            assertFalse(job.lakePublishVersion());
        }
    }

    @Test
    public void testLakePublishVersion_FileBundlingUsesAggregateForAllTablets() throws Exception {
        // A file-bundling table stores every version as a single bundle
        // {0}_{version}.meta written by the aggregate publish path. The index
        // fast path must publish that way too (like loads and meta-alters), or
        // it writes per-tablet {tablet}_{version}.meta files that the bundling
        // metadata vacuum never reclaims. All of the partition's tablets (across
        // every visible index) must go into ONE aggregate publish, because BE
        // truncate-overwrites the bundle -- a per-index aggregate call would drop
        // earlier indexes' tablets.
        LakeTableAddIndexJob job = newJob();
        Map<Long, Long> commit = new HashMap<>();
        commit.put(100L, 5L);
        setField(job, "commitVersionMap", commit);

        Database db = new Database(2L, "db");
        OlapTable table = mock(OlapTable.class);
        when(table.isFileBundling()).thenReturn(true);
        PhysicalPartition pp = mock(PhysicalPartition.class);
        // Two latest visible logical indexes, each with a distinct tablet.
        Tablet t1 = mock(Tablet.class);
        Tablet t2 = mock(Tablet.class);
        MaterializedIndex idx1 = mock(MaterializedIndex.class);
        when(idx1.getTablets()).thenReturn(Collections.singletonList(t1));
        MaterializedIndex idx2 = mock(MaterializedIndex.class);
        when(idx2.getTablets()).thenReturn(Collections.singletonList(t2));
        List<MaterializedIndex> indices = new ArrayList<>();
        indices.add(idx1);
        indices.add(idx2);
        when(pp.getLatestMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE)).thenReturn(indices);
        when(table.getPhysicalPartition(100L)).thenReturn(pp);

        GlobalStateMgr gsm = mock(GlobalStateMgr.class);
        LocalMetastore lm = mock(LocalMetastore.class);
        when(lm.getDb(anyLong())).thenReturn(db);
        when(lm.getTable(anyLong(), anyLong())).thenReturn(table);
        when(gsm.getLocalMetastore()).thenReturn(lm);
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
                MockedStatic<Utils> utilsStatic = Mockito.mockStatic(Utils.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            utilsStatic.when(() -> Utils.publishVersion(any(), any(), anyLong(), anyLong(), any(), anyBoolean(),
                    anyBoolean()))
                    .thenAnswer(inv -> null);

            assertTrue(job.lakePublishVersion());

            // Exactly one aggregate publish (useAggregatePublish=true) for the partition,
            // carrying every tablet from both indexes; the per-tablet path is NOT used.
            @SuppressWarnings("unchecked")
            ArgumentCaptor<List<Tablet>> tabletsCaptor = ArgumentCaptor.forClass(List.class);
            utilsStatic.verify(() -> Utils.publishVersion(tabletsCaptor.capture(), any(), eq(4L), eq(5L),
                    any(), eq(true), anyBoolean()), times(1));
            utilsStatic.verify(() -> Utils.publishVersion(any(), any(), anyLong(), anyLong(), any(), eq(false),
                    anyBoolean()),
                    never());
            List<Tablet> published = tabletsCaptor.getValue();
            assertEquals(2, published.size());
            assertTrue(published.contains(t1));
            assertTrue(published.contains(t2));
        }
    }

    @Test
    public void testLakePublishVersion_FileBundlingIsolatesPartitions() throws Exception {
        // Each physical partition writes its own bundle at its own commit version;
        // the per-partition tablet list must reset so one partition's tablets never
        // leak into another's aggregate publish.
        LakeTableAddIndexJob job = new LakeTableAddIndexJob(1L, 2L, 3L, "t", 60_000L,
                new ArrayList<>(), new ArrayList<>());
        Map<Long, Long> commit = new HashMap<>();
        commit.put(100L, 5L);
        commit.put(101L, 8L);
        setField(job, "commitVersionMap", commit);

        Database db = new Database(2L, "db");
        OlapTable table = mock(OlapTable.class);
        when(table.isFileBundling()).thenReturn(true);

        Tablet tA = mock(Tablet.class);
        MaterializedIndex idxA = mock(MaterializedIndex.class);
        when(idxA.getTablets()).thenReturn(Collections.singletonList(tA));
        PhysicalPartition ppA = mock(PhysicalPartition.class);
        when(ppA.getLatestMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE))
                .thenReturn(Collections.singletonList(idxA));
        when(table.getPhysicalPartition(100L)).thenReturn(ppA);

        Tablet tB = mock(Tablet.class);
        MaterializedIndex idxB = mock(MaterializedIndex.class);
        when(idxB.getTablets()).thenReturn(Collections.singletonList(tB));
        PhysicalPartition ppB = mock(PhysicalPartition.class);
        when(ppB.getLatestMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE))
                .thenReturn(Collections.singletonList(idxB));
        when(table.getPhysicalPartition(101L)).thenReturn(ppB);

        GlobalStateMgr gsm = mock(GlobalStateMgr.class);
        LocalMetastore lm = mock(LocalMetastore.class);
        when(lm.getDb(anyLong())).thenReturn(db);
        when(lm.getTable(anyLong(), anyLong())).thenReturn(table);
        when(gsm.getLocalMetastore()).thenReturn(lm);
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
                MockedStatic<Utils> utilsStatic = Mockito.mockStatic(Utils.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            utilsStatic.when(() -> Utils.publishVersion(any(), any(), anyLong(), anyLong(), any(), anyBoolean(),
                    anyBoolean()))
                    .thenAnswer(inv -> null);

            assertTrue(job.lakePublishVersion());

            // Exactly one aggregate publish per partition, each carrying only its own
            // tablet at its own base->commit version; no cross-partition mixing.
            utilsStatic.verify(() -> Utils.publishVersion(
                    argThat(l -> l.size() == 1 && l.contains(tA)), any(), eq(4L), eq(5L), any(), eq(true),
                    anyBoolean()), times(1));
            utilsStatic.verify(() -> Utils.publishVersion(
                    argThat(l -> l.size() == 1 && l.contains(tB)), any(), eq(7L), eq(8L), any(), eq(true),
                    anyBoolean()), times(1));
            utilsStatic.verify(() -> Utils.publishVersion(any(), any(), anyLong(), anyLong(), any(), eq(true),
                    anyBoolean()),
                    times(2));
            utilsStatic.verify(() -> Utils.publishVersion(any(), any(), anyLong(), anyLong(), any(), eq(false),
                    anyBoolean()),
                    never());
        }
    }

    @Test
    public void testLakePublishVersion_FileBundlingAggregateThrowsReturnsFalse() throws Exception {
        LakeTableAddIndexJob job = newJob();
        Map<Long, Long> commit = new HashMap<>();
        commit.put(100L, 5L);
        setField(job, "commitVersionMap", commit);

        Database db = new Database(2L, "db");
        OlapTable table = mock(OlapTable.class);
        when(table.isFileBundling()).thenReturn(true);
        PhysicalPartition pp = mock(PhysicalPartition.class);
        Tablet t1 = mock(Tablet.class);
        MaterializedIndex idx = mock(MaterializedIndex.class);
        when(idx.getTablets()).thenReturn(Collections.singletonList(t1));
        when(pp.getLatestMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE))
                .thenReturn(Collections.singletonList(idx));
        when(table.getPhysicalPartition(100L)).thenReturn(pp);

        GlobalStateMgr gsm = mock(GlobalStateMgr.class);
        LocalMetastore lm = mock(LocalMetastore.class);
        when(lm.getDb(anyLong())).thenReturn(db);
        when(lm.getTable(anyLong(), anyLong())).thenReturn(table);
        when(gsm.getLocalMetastore()).thenReturn(lm);
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
                MockedStatic<Utils> utilsStatic = Mockito.mockStatic(Utils.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            utilsStatic.when(() -> Utils.publishVersion(any(), any(), anyLong(), anyLong(), any(), eq(true),
                    anyBoolean()))
                    .thenThrow(new RuntimeException("rpc fail"));
            assertFalse(job.lakePublishVersion());
        }
    }

    @Test
    public void testLakePublishVersion_RetryIsPerPartition() throws Exception {
        // Partition 100 fails on the first attempt, so partition 101 is never sent. On the next attempt only
        // partition 100 is a retry; partition 101 is still a first attempt.
        LakeTableAddIndexJob job = new LakeTableAddIndexJob(1L, 2L, 3L, "t", 60_000L,
                new ArrayList<>(), new ArrayList<>());
        Map<Long, Long> commit = new LinkedHashMap<>();
        commit.put(100L, 5L);
        commit.put(101L, 8L);
        setField(job, "commitVersionMap", commit);

        Database db = new Database(2L, "db");
        OlapTable table = mock(OlapTable.class);
        when(table.isFileBundling()).thenReturn(false);
        for (long partitionId : commit.keySet()) {
            MaterializedIndex idx = mock(MaterializedIndex.class);
            when(idx.getTablets()).thenReturn(Collections.singletonList(mock(Tablet.class)));
            PhysicalPartition pp = mock(PhysicalPartition.class);
            when(pp.getLatestMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE))
                    .thenReturn(Collections.singletonList(idx));
            when(table.getPhysicalPartition(partitionId)).thenReturn(pp);
        }

        GlobalStateMgr gsm = mock(GlobalStateMgr.class);
        LocalMetastore lm = mock(LocalMetastore.class);
        when(lm.getDb(anyLong())).thenReturn(db);
        when(lm.getTable(anyLong(), anyLong())).thenReturn(table);
        when(gsm.getLocalMetastore()).thenReturn(lm);
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
                MockedStatic<Utils> utilsStatic = Mockito.mockStatic(Utils.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            utilsStatic.when(() -> Utils.publishVersion(any(), any(), eq(4L), eq(5L), any(), anyBoolean(),
                    eq(false))).thenThrow(new RuntimeException("rpc fail"));
            assertFalse(job.lakePublishVersion());
            utilsStatic.verify(() -> Utils.publishVersion(any(), any(), eq(7L), eq(8L), any(), anyBoolean(),
                    anyBoolean()), never());

            assertTrue(job.lakePublishVersion());
            utilsStatic.verify(() -> Utils.publishVersion(any(), any(), eq(4L), eq(5L), any(), eq(false),
                    eq(true)), times(1));
            utilsStatic.verify(() -> Utils.publishVersion(any(), any(), eq(7L), eq(8L), any(), eq(false),
                    eq(false)), times(1));
            utilsStatic.verify(() -> Utils.publishVersion(any(), any(), eq(7L), eq(8L), any(), anyBoolean(),
                    eq(true)), never());
        }
    }

    @Test
    public void testLakePublishVersion_DropIndexFileBundlingUsesAggregate() throws Exception {
        // The bundling-aware publish lives in the shared base, so DROP INDEX
        // inherits it too.
        LakeTableDropIndexJob job = new LakeTableDropIndexJob(1L, 2L, 3L, "t", 60_000L,
                new ArrayList<>(), new ArrayList<>(), new ArrayList<>());
        Map<Long, Long> commit = new HashMap<>();
        commit.put(100L, 5L);
        setField(job, "commitVersionMap", commit);

        Database db = new Database(2L, "db");
        OlapTable table = mock(OlapTable.class);
        when(table.isFileBundling()).thenReturn(true);
        PhysicalPartition pp = mock(PhysicalPartition.class);
        Tablet t1 = mock(Tablet.class);
        MaterializedIndex idx = mock(MaterializedIndex.class);
        when(idx.getTablets()).thenReturn(Collections.singletonList(t1));
        when(pp.getLatestMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE))
                .thenReturn(Collections.singletonList(idx));
        when(table.getPhysicalPartition(100L)).thenReturn(pp);

        GlobalStateMgr gsm = mock(GlobalStateMgr.class);
        LocalMetastore lm = mock(LocalMetastore.class);
        when(lm.getDb(anyLong())).thenReturn(db);
        when(lm.getTable(anyLong(), anyLong())).thenReturn(table);
        when(gsm.getLocalMetastore()).thenReturn(lm);
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
                MockedStatic<Utils> utilsStatic = Mockito.mockStatic(Utils.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            utilsStatic.when(() -> Utils.publishVersion(any(), any(), anyLong(), anyLong(), any(), anyBoolean(),
                    anyBoolean()))
                    .thenAnswer(inv -> null);
            assertTrue(job.lakePublishVersion());
            utilsStatic.verify(() -> Utils.publishVersion(any(), any(), eq(4L), eq(5L), any(), eq(true), anyBoolean()),
                    times(1));
        }
    }

    // -------- dispatchAllTasks / updateNextVersion --------

    @Test
    public void testDispatchAllTasks_HappyPath() throws Exception {
        LakeTableAddIndexJob job = newJob();
        Map<Long, List<Long>> p2t = new HashMap<>();
        p2t.put(100L, Collections.singletonList(1L));
        setField(job, "partitionToTablets", p2t);
        Map<Long, Long> t2i = new HashMap<>();
        t2i.put(1L, 50L);
        setField(job, "tabletToIndexMetaId", t2i);

        Database db = new Database(2L, "db");
        OlapTable table = mock(OlapTable.class);
        PhysicalPartition pp = mock(PhysicalPartition.class);
        when(pp.getVisibleVersion()).thenReturn(3L);
        when(table.getPhysicalPartition(100L)).thenReturn(pp);
        MaterializedIndexMeta indexMeta = mock(MaterializedIndexMeta.class);
        when(table.getIndexMetaByMetaId(50L)).thenReturn(indexMeta);
        MaterializedIndex latestIndex = mock(MaterializedIndex.class);
        when(latestIndex.getId()).thenReturn(50L);
        Tablet tablet = mock(Tablet.class);
        when(latestIndex.getTablet(1L)).thenReturn(tablet);
        when(pp.getLatestIndex(50L)).thenReturn(latestIndex);

        GlobalStateMgr gsm = buildLockableGsm(db, table);
        WarehouseManager wm = mock(WarehouseManager.class);
        ComputeNode cn = mock(ComputeNode.class);
        when(cn.isSupportLakeIndexFastPath()).thenReturn(true);
        when(cn.hasLakeIndexFastPathHeartbeat(TEST_LEADER_LEASE)).thenReturn(true);
        when(cn.getId()).thenReturn(11L);
        when(wm.getComputeNodeAssignedToTablet(any(), eq(1L))).thenReturn(cn);
        when(gsm.getWarehouseMgr()).thenReturn(wm);

        SchemaInfo schemaInfo = mock(SchemaInfo.class);
        when(schemaInfo.toTabletSchema()).thenReturn(new TTabletSchema());

        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
                MockedStatic<SchemaInfo> siStatic = Mockito.mockStatic(SchemaInfo.class);
                MockedStatic<AgentTaskQueue> queueStatic = Mockito.mockStatic(AgentTaskQueue.class);
                MockedStatic<AgentTaskExecutor> execStatic = Mockito.mockStatic(AgentTaskExecutor.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            siStatic.when(() -> SchemaInfo.fromMaterializedIndex(eq(table), eq(50L), any()))
                    .thenReturn(schemaInfo);
            queueStatic.when(() -> AgentTaskQueue.addTask(any())).thenReturn(true);
            AgentBatchTask batch = (AgentBatchTask) invokePrivate(job, "dispatchAllTasks");
            queueStatic.verify(() -> AgentTaskQueue.addTask(any()), times(1));
            queueStatic.verify(() -> AgentTaskQueue.addBatchTask(any()), never());
            execStatic.verify(() -> AgentTaskExecutor.submit(batch), times(1));
            assertEquals(1, batch.getTaskNum());
        }
    }

    @Test
    public void testDispatchAllTasks_UsesPhysicalIndexIdForFinishCallback() throws Exception {
        LakeTableAddIndexJob job = newJob();
        job.putNewSchema(50L, 900L, 12L);
        setField(job, "partitionToTablets", Map.of(100L, List.of(1L)));
        setField(job, "tabletToIndexMetaId", Map.of(1L, 50L));

        Database db = new Database(2L, "db");
        OlapTable table = mock(OlapTable.class);
        when(table.getId()).thenReturn(3L);
        when(table.isCloudNativeTableOrMaterializedView()).thenReturn(true);
        PhysicalPartition pp = mock(PhysicalPartition.class);
        when(pp.getVisibleVersion()).thenReturn(3L);
        when(table.getPhysicalPartition(100L)).thenReturn(pp);
        MaterializedIndexMeta indexMeta = mock(MaterializedIndexMeta.class);
        when(table.getIndexMetaByMetaId(50L)).thenReturn(indexMeta);
        MaterializedIndex latestIndex = mock(MaterializedIndex.class);
        when(latestIndex.getId()).thenReturn(70L);
        Tablet tablet = mock(Tablet.class);
        when(latestIndex.getTablet(1L)).thenReturn(tablet);
        when(pp.getLatestIndex(50L)).thenReturn(latestIndex);
        when(pp.getIndex(70L)).thenReturn(latestIndex);

        GlobalStateMgr gsm = buildLockableGsm(db, table);
        WarehouseManager wm = mock(WarehouseManager.class);
        ComputeNode cn = mock(ComputeNode.class);
        when(cn.isSupportLakeIndexFastPath()).thenReturn(true);
        when(cn.hasLakeIndexFastPathHeartbeat(TEST_LEADER_LEASE)).thenReturn(true);
        when(cn.getId()).thenReturn(11L);
        when(wm.getComputeNodeAssignedToTablet(any(), eq(1L))).thenReturn(cn);
        when(gsm.getWarehouseMgr()).thenReturn(wm);
        SchemaInfo schemaInfo = mock(SchemaInfo.class);
        when(schemaInfo.toTabletSchema()).thenReturn(new TTabletSchema());

        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
                MockedStatic<SchemaInfo> siStatic = Mockito.mockStatic(SchemaInfo.class);
                MockedStatic<AgentTaskQueue> queueStatic = Mockito.mockStatic(AgentTaskQueue.class);
                MockedStatic<AgentTaskExecutor> execStatic = Mockito.mockStatic(AgentTaskExecutor.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            siStatic.when(() -> SchemaInfo.fromMaterializedIndex(table, 50L, indexMeta)).thenReturn(schemaInfo);
            queueStatic.when(() -> AgentTaskQueue.addTask(any())).thenReturn(true);
            AgentBatchTask batch = (AgentBatchTask) invokePrivate(job, "dispatchAllTasks");

            AlterReplicaTask task = (AlterReplicaTask) batch.getAllTasks().get(0);
            queueStatic.verify(() -> AgentTaskQueue.addTask(any()), times(1));
            queueStatic.verify(() -> AgentTaskQueue.addBatchTask(any()), never());
            execStatic.verify(() -> AgentTaskExecutor.submit(batch), times(1));
            siStatic.verify(() -> SchemaInfo.fromMaterializedIndex(table, 50L, indexMeta), times(1));
            assertEquals(70L, task.getIndexId());
            TAlterTabletReqV2 request = task.toThrift();
            assertEquals(900L, request.getNew_index_schema_id());
            assertEquals(12L, request.getNew_index_schema_version());
            task.handleFinishAlterTask();
            assertTrue(task.isFinished());
        }
    }

    @Test
    public void testDispatchAllTasks_DbMissingThrows() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "batchTask", new AgentBatchTask());
        GlobalStateMgr gsm = buildLockableGsm(null, null);
        when(gsm.getWarehouseMgr()).thenReturn(mock(WarehouseManager.class));
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            assertThrows(AlterCancelException.class, () -> invokePrivate(job, "dispatchAllTasks"));
        }
    }

    @Test
    public void testDispatchAllTasks_TableMissingThrows() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "batchTask", new AgentBatchTask());
        Database db = new Database(2L, "db");
        GlobalStateMgr gsm = buildLockableGsm(db, null);
        when(gsm.getWarehouseMgr()).thenReturn(mock(WarehouseManager.class));
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            assertThrows(AlterCancelException.class, () -> invokePrivate(job, "dispatchAllTasks"));
        }
    }

    @Test
    public void testDispatchAllTasks_PartitionDisappearedThrows() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "batchTask", new AgentBatchTask());
        Map<Long, List<Long>> p2t = new HashMap<>();
        p2t.put(100L, Collections.singletonList(1L));
        setField(job, "partitionToTablets", p2t);

        Database db = new Database(2L, "db");
        OlapTable table = mock(OlapTable.class);
        when(table.getPhysicalPartition(100L)).thenReturn(null);
        GlobalStateMgr gsm = buildLockableGsm(db, table);
        when(gsm.getWarehouseMgr()).thenReturn(mock(WarehouseManager.class));

        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            assertThrows(AlterCancelException.class, () -> invokePrivate(job, "dispatchAllTasks"));
        }
    }

    @Test
    public void testDispatchAllTasks_NoComputeNodeThrows() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "batchTask", new AgentBatchTask());
        Map<Long, List<Long>> p2t = new HashMap<>();
        p2t.put(100L, Collections.singletonList(1L));
        setField(job, "partitionToTablets", p2t);
        Map<Long, Long> t2i = new HashMap<>();
        t2i.put(1L, 50L);
        setField(job, "tabletToIndexMetaId", t2i);

        Database db = new Database(2L, "db");
        OlapTable table = mock(OlapTable.class);
        PhysicalPartition pp = mock(PhysicalPartition.class);
        when(pp.getVisibleVersion()).thenReturn(3L);
        when(table.getPhysicalPartition(100L)).thenReturn(pp);

        GlobalStateMgr gsm = buildLockableGsm(db, table);
        WarehouseManager wm = mock(WarehouseManager.class);
        when(wm.getComputeNodeAssignedToTablet(any(), eq(1L))).thenReturn(null);
        when(gsm.getWarehouseMgr()).thenReturn(wm);

        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            assertThrows(AlterCancelException.class, () -> invokePrivate(job, "dispatchAllTasks"));
        }
    }

    @Test
    public void testUpdateNextVersion_BumpsAllPartitions() throws Exception {
        LakeTableAddIndexJob job = newJob();
        Map<Long, Long> commit = new HashMap<>();
        commit.put(100L, 5L);
        commit.put(101L, 7L);
        setField(job, "commitVersionMap", commit);

        OlapTable table = mock(OlapTable.class);
        PhysicalPartition pp1 = mock(PhysicalPartition.class);
        PhysicalPartition pp2 = mock(PhysicalPartition.class);
        when(table.getPhysicalPartition(100L)).thenReturn(pp1);
        when(table.getPhysicalPartition(101L)).thenReturn(pp2);

        Method m = LakeTableIndexFastPathJobBase.class.getDeclaredMethod("updateNextVersion", OlapTable.class);
        m.setAccessible(true);
        m.invoke(job, table);

        verify(pp1).setNextVersion(6L);
        verify(pp2).setNextVersion(8L);
    }

    @Test
    public void testUpdateNextVersion_SkipsMissingPartition() throws Exception {
        LakeTableAddIndexJob job = newJob();
        Map<Long, Long> commit = new HashMap<>();
        commit.put(100L, 5L);
        setField(job, "commitVersionMap", commit);

        OlapTable table = mock(OlapTable.class);
        when(table.getPhysicalPartition(100L)).thenReturn(null);

        Method m = LakeTableIndexFastPathJobBase.class.getDeclaredMethod("updateNextVersion", OlapTable.class);
        m.setAccessible(true);
        m.invoke(job, table); // must not NPE
        // Nothing further to verify; the no-op must not throw.
        assertNotNull(table);
    }

    // -------- existing tests below --------

    @Test
    public void testCopyConstructorPreservesFields() throws Exception {
        LakeTableAddIndexJob original = newJob();
        setField(original, "watershedTxnId", 42L);
        Map<Long, List<Long>> p2t = new HashMap<>();
        p2t.put(1L, Collections.singletonList(2L));
        Map<Long, Long> t2i = new HashMap<>();
        t2i.put(2L, 3L);
        Map<Long, Long> commit = new HashMap<>();
        commit.put(1L, 5L);
        setField(original, "partitionToTablets", p2t);
        setField(original, "tabletToIndexMetaId", t2i);
        setField(original, "commitVersionMap", commit);

        LakeTableAddIndexJob copy = new LakeTableAddIndexJob(original);
        assertEquals(Optional.of(42L), copy.getTransactionId());
        assertEquals(p2t, getField(copy, "partitionToTablets"));
        assertEquals(t2i, getField(copy, "tabletToIndexMetaId"));
        assertEquals(commit, getField(copy, "commitVersionMap"));
        // Distinct map instances.
        assertNotSame(p2t, getField(copy, "partitionToTablets"));
        assertNotSame(t2i, getField(copy, "tabletToIndexMetaId"));
        assertNotSame(commit, getField(copy, "commitVersionMap"));
    }

    @Test
    public void testReplay_FinishedIgnoresPartitionOutsideCommitVersionMap() throws Exception {
        // Concurrent ADD PARTITION (now allowed while this job runs) can add a partition that is
        // NOT in the job's commitVersionMap. Replay of FINISHED must only touch the owned
        // (commitVersionMap) partitions and never look up / version-bump the concurrently-added one.
        LakeTableAddIndexJob target = newJob();
        LakeTableAddIndexJob other = makeReplayDriver(AlterJobV2.JobState.FINISHED);
        Map<Long, Long> commitMap = new HashMap<>();
        commitMap.put(100L, 5L);
        setField(other, "commitVersionMap", commitMap);
        setField(other, "finishedTimeMs", 12345L);

        OlapTable table = mock(OlapTable.class);
        when(table.getIndexes()).thenReturn(new ArrayList<>());
        PhysicalPartition owned = mock(PhysicalPartition.class);
        when(owned.getNextVersion()).thenReturn(5L);
        when(owned.getVisibleVersion()).thenReturn(4L);
        when(table.getPhysicalPartition(100L)).thenReturn(owned);

        runReplay(target, other, new Database(2L, "db"), table);

        verify(table).setState(OlapTable.OlapTableState.NORMAL);
        verify(owned).setVisibleVersion(5L, 12345L);
        // The concurrently-added partition (200) is outside commitVersionMap: replay must never touch it.
        verify(table, never()).getPhysicalPartition(200L);
    }

    @Test
    public void testReplay_FinishedToleratesMissingOwnedPartition() throws Exception {
        // A commitVersionMap partition that was dropped resolves to null; replay's pp != null
        // guards must keep journal apply from crashing.
        LakeTableAddIndexJob target = newJob();
        LakeTableAddIndexJob other = makeReplayDriver(AlterJobV2.JobState.FINISHED);
        Map<Long, Long> commitMap = new HashMap<>();
        commitMap.put(100L, 5L);
        setField(other, "commitVersionMap", commitMap);
        setField(other, "finishedTimeMs", 12345L);

        OlapTable table = mock(OlapTable.class);
        when(table.getIndexes()).thenReturn(new ArrayList<>());
        when(table.getPhysicalPartition(100L)).thenReturn(null);

        // Must not throw despite the missing partition.
        runReplay(target, other, new Database(2L, "db"), table);
        verify(table).setState(OlapTable.OlapTableState.NORMAL);
    }

    // -------- vacuum pin of the dispatch version --------

    private static PhysicalPartition mockDispatchablePartition(OlapTable table, long ppId, long visibleVersion) {
        PhysicalPartition pp = mock(PhysicalPartition.class);
        when(pp.getVisibleVersion()).thenReturn(visibleVersion);
        when(table.getPhysicalPartition(ppId)).thenReturn(pp);
        MaterializedIndex latestIndex = mock(MaterializedIndex.class);
        when(latestIndex.getId()).thenReturn(70L);
        when(latestIndex.getTablet(anyLong())).thenReturn(mock(Tablet.class));
        when(pp.getLatestIndex(50L)).thenReturn(latestIndex);
        return pp;
    }

    private static WarehouseManager warehouseWithComputeNode() {
        WarehouseManager wm = mock(WarehouseManager.class);
        ComputeNode cn = mock(ComputeNode.class);
        when(cn.getId()).thenReturn(11L);
        when(cn.isSupportLakeIndexFastPath()).thenReturn(true);
        when(cn.hasLakeIndexFastPathHeartbeat(TEST_LEADER_LEASE)).thenReturn(true);
        when(wm.getComputeNodeAssignedToTablet(any(), anyLong())).thenReturn(cn);
        when(wm.acquireComputeResource(any(CRAcquireContext.class))).thenReturn(mock(ComputeResource.class));
        return wm;
    }

    /**
     * Runs {@code action} with the catalog, the agent task queue and the executor mocked so that every task of a
     * dispatch registers and submits cleanly.
     */
    private void withDispatchMocks(OlapTable table, WarehouseManager wm, ThrowingRunnable action) throws Exception {
        GlobalStateMgr gsm = buildLockableGsm(new Database(2L, "db"), table);
        when(gsm.getWarehouseMgr()).thenReturn(wm);
        // runRunningJob draws the gtid of the commit versions once the tasks have finished.
        GtidGenerator gtidGenerator = mock(GtidGenerator.class);
        when(gtidGenerator.nextGtid()).thenReturn(42L);
        when(gsm.getGtidGenerator()).thenReturn(gtidGenerator);
        SchemaInfo schemaInfo = mock(SchemaInfo.class);
        when(schemaInfo.toTabletSchema()).thenReturn(new TTabletSchema());
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
                MockedStatic<SchemaInfo> schemaStatic = Mockito.mockStatic(SchemaInfo.class);
                MockedStatic<AgentTaskQueue> queueStatic = Mockito.mockStatic(AgentTaskQueue.class);
                MockedStatic<AgentTaskExecutor> executorStatic = Mockito.mockStatic(AgentTaskExecutor.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            schemaStatic.when(() -> SchemaInfo.fromMaterializedIndex(eq(table), eq(50L), any()))
                    .thenReturn(schemaInfo);
            queueStatic.when(() -> AgentTaskQueue.addTask(any())).thenReturn(true);
            action.run();
        }
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    private void dispatch(LakeTableAddIndexJob job, OlapTable table) throws Exception {
        withDispatchMocks(table, warehouseWithComputeNode(), () -> invokePrivate(job, "runRunningJob"));
    }

    private void cancel(LakeTableAddIndexJob job, OlapTable table) {
        GlobalStateMgr gsm = buildLockableGsm(new Database(2L, "db"), table);
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            assertTrue(job.cancelImpl("cancelled by test"));
        }
    }

    @Test
    public void testDispatchPinsTheVersionItsTasksRead() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.RUNNING);
        OlapTable table = mock(OlapTable.class);
        PhysicalPartition pp = configureRunningDispatch(job, table, 1L, 2L);

        dispatch(job, table);

        assertEquals(AlterJobV2.JobState.RUNNING, job.getJobState());
        verify(pp).setMinRetainVersion(3L);
        verify(pp, never()).releaseMinRetainVersion(anyLong());
        AgentBatchTask batch = (AgentBatchTask) getField(job, "batchTask");
        assertEquals(2, batch.getTaskNum());
        for (AgentTask task : batch.getAllTasks()) {
            assertEquals(3L, ((AlterReplicaTask) task).getVersion());
        }
    }

    @Test
    public void testFinishedRewritingReleasesThePin() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.RUNNING);
        OlapTable table = mock(OlapTable.class);
        PhysicalPartition pp = configureRunningDispatch(job, table, 1L);
        dispatch(job, table);
        AgentBatchTask batch = (AgentBatchTask) getField(job, "batchTask");
        for (AgentTask task : batch.getAllTasks()) {
            task.setFinished(true);
        }
        when(pp.getNextVersion()).thenReturn(5L);

        withDispatchMocks(table, warehouseWithComputeNode(), () -> invokePrivate(job, "runRunningJob"));

        assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job.getJobState());
        verify(pp).releaseMinRetainVersion(3L);
    }

    @Test
    public void testCancelReleasesThePin() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.RUNNING);
        OlapTable table = mock(OlapTable.class);
        when(table.getState()).thenReturn(OlapTable.OlapTableState.SCHEMA_CHANGE);
        PhysicalPartition pp = configureRunningDispatch(job, table, 1L);
        dispatch(job, table);

        cancel(job, table);

        assertEquals(AlterJobV2.JobState.CANCELLED, job.getJobState());
        verify(pp).releaseMinRetainVersion(3L);
    }

    @Test
    public void testCancelReleasesThePinOfATableThatLeftTheCatalog() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.RUNNING);
        OlapTable table = mock(OlapTable.class);
        PhysicalPartition pp = configureRunningDispatch(job, table, 1L);
        dispatch(job, table);

        // DROP TABLE without FORCE moves the table to the recycle bin; the catalog no longer finds it.
        cancel(job, null);

        assertEquals(AlterJobV2.JobState.CANCELLED, job.getJobState());
        verify(pp).releaseMinRetainVersion(3L);
    }

    @Test
    public void testFailedDispatchReleasesEveryPinItTook() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.RUNNING);
        OlapTable table = mock(OlapTable.class);
        when(table.getIndexMetaByMetaId(50L)).thenReturn(mock(MaterializedIndexMeta.class));
        Map<Long, List<Long>> partitionToTablets = new LinkedHashMap<>();
        partitionToTablets.put(100L, Collections.singletonList(1L));
        partitionToTablets.put(200L, Collections.singletonList(2L));
        setField(job, "partitionToTablets", partitionToTablets);
        Map<Long, Long> tabletToIndexMetaId = new HashMap<>();
        tabletToIndexMetaId.put(1L, 50L);
        tabletToIndexMetaId.put(2L, 50L);
        setField(job, "tabletToIndexMetaId", tabletToIndexMetaId);
        PhysicalPartition pp1 = mockDispatchablePartition(table, 100L, 3L);
        PhysicalPartition pp2 = mockDispatchablePartition(table, 200L, 4L);
        WarehouseManager wm = warehouseWithComputeNode();
        // Partition 200 is pinned before its tablet turns out to have no compute node.
        when(wm.getComputeNodeAssignedToTablet(any(), eq(2L))).thenReturn(null);

        withDispatchMocks(table, wm,
                () -> assertThrows(AlterCancelException.class, () -> invokePrivate(job, "runRunningJob")));
        verify(pp1).setMinRetainVersion(3L);
        verify(pp2).setMinRetainVersion(4L);

        cancel(job, table);

        verify(pp1).releaseMinRetainVersion(3L);
        verify(pp2).releaseMinRetainVersion(4L);
    }

    @Test
    public void testFailedDispatchReleasesOnlyThePinsItTook() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.RUNNING);
        OlapTable table = mock(OlapTable.class);
        when(table.getIndexMetaByMetaId(50L)).thenReturn(mock(MaterializedIndexMeta.class));
        Map<Long, List<Long>> partitionToTablets = new LinkedHashMap<>();
        partitionToTablets.put(100L, Collections.singletonList(1L));
        partitionToTablets.put(200L, Collections.singletonList(2L));
        setField(job, "partitionToTablets", partitionToTablets);
        Map<Long, Long> tabletToIndexMetaId = new HashMap<>();
        tabletToIndexMetaId.put(1L, 50L);
        tabletToIndexMetaId.put(2L, 50L);
        setField(job, "tabletToIndexMetaId", tabletToIndexMetaId);
        PhysicalPartition pp1 = mockDispatchablePartition(table, 100L, 3L);
        // Partition 200 is gone, so dispatch fails before pinning it.
        when(table.getPhysicalPartition(200L)).thenReturn(null);

        withDispatchMocks(table, warehouseWithComputeNode(),
                () -> assertThrows(AlterCancelException.class, () -> invokePrivate(job, "runRunningJob")));
        verify(pp1).setMinRetainVersion(3L);

        cancel(job, table);

        verify(pp1).releaseMinRetainVersion(3L);
        verify(pp1, times(1)).releaseMinRetainVersion(anyLong());
    }

    @Test
    public void testDemotionReleasesThePinAndRedispatchPinsTheNewVersion() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.RUNNING);
        OlapTable table = mock(OlapTable.class);
        PhysicalPartition pp = configureRunningDispatch(job, table, 1L);
        dispatch(job, table);

        job.resetToLastDurableState();

        assertEquals(AlterJobV2.JobState.PENDING, job.getJobState());
        verify(pp).releaseMinRetainVersion(3L);

        // Elected again: the job dispatches at the version visible by then.
        setField(job, "jobState", AlterJobV2.JobState.RUNNING);
        when(pp.getVisibleVersion()).thenReturn(6L);
        dispatch(job, table);

        verify(pp).setMinRetainVersion(6L);
        verify(pp, never()).releaseMinRetainVersion(6L);
    }

    @Test
    public void testDispatchFailureInRunCancelsAndReleasesThePin() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.RUNNING);
        OlapTable table = mock(OlapTable.class);
        when(table.getState()).thenReturn(OlapTable.OlapTableState.SCHEMA_CHANGE);
        PhysicalPartition pp = configureRunningDispatch(job, table, 1L);
        GlobalStateMgr gsm = buildLockableGsm(new Database(2L, "db"), table);
        WarehouseManager wm = warehouseWithComputeNode();
        when(gsm.getWarehouseMgr()).thenReturn(wm);
        // run() builds an internal ConnectContext, which takes a fresh session variable.
        VariableMgr vm = mock(VariableMgr.class);
        when(vm.newSessionVariable()).thenReturn(new SessionVariable());
        when(gsm.getVariableMgr()).thenReturn(vm);
        SchemaInfo schemaInfo = mock(SchemaInfo.class);
        when(schemaInfo.toTabletSchema()).thenReturn(new TTabletSchema());

        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
                MockedStatic<SchemaInfo> schemaStatic = Mockito.mockStatic(SchemaInfo.class);
                MockedStatic<AgentTaskQueue> queueStatic = Mockito.mockStatic(AgentTaskQueue.class);
                MockedStatic<AgentTaskExecutor> executorStatic = Mockito.mockStatic(AgentTaskExecutor.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            schemaStatic.when(() -> SchemaInfo.fromMaterializedIndex(eq(table), eq(50L), any()))
                    .thenReturn(schemaInfo);
            // The queue refuses the task, so the dispatch fails after pinning.
            queueStatic.when(() -> AgentTaskQueue.addTask(any())).thenReturn(false);
            job.run();
        } finally {
            ConnectContext.remove();
        }

        assertEquals(AlterJobV2.JobState.CANCELLED, job.getJobState());
        verify(pp).setMinRetainVersion(3L);
        verify(pp).releaseMinRetainVersion(3L);
    }

    @Test
    public void testCancelBeforeDispatchLeavesThePartitionPinAlone() throws Exception {
        LakeTableAddIndexJob job = newJob();
        setField(job, "jobState", AlterJobV2.JobState.WAITING_TXN);
        OlapTable table = mock(OlapTable.class);
        when(table.getState()).thenReturn(OlapTable.OlapTableState.SCHEMA_CHANGE);
        // The tablet snapshot is taken at PENDING, but nothing has been dispatched or pinned yet: a pin on the
        // partition, e.g. a running compaction's, belongs to someone else.
        PhysicalPartition pp = configureRunningDispatch(job, table, 1L);

        cancel(job, table);

        verify(pp, never()).setMinRetainVersion(anyLong());
        verify(pp, never()).releaseMinRetainVersion(anyLong());
    }
}
