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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/test/java/org/apache/doris/alter/RollupJobV2Test.java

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

package com.starrocks.alter;

import com.google.common.collect.Lists;
import com.starrocks.backup.BackupJobInfo;
import com.starrocks.backup.RestoreJob;
import com.starrocks.catalog.CatalogRecycleBin;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.GlobalStateMgrTestUtil;
import com.starrocks.catalog.LocalTablet;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.OlapTable.OlapTableState;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.Replica;
import com.starrocks.common.Config;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.util.ThreadUtil;
import com.starrocks.persist.CreateTableInfo;
import com.starrocks.persist.OperationType;
import com.starrocks.persist.OriginStatementInfo;
import com.starrocks.persist.RecoverInfo;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.persist.metablock.SRMetaBlockReader;
import com.starrocks.persist.metablock.SRMetaBlockReaderV2;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LocalMetastore;
import com.starrocks.sql.analyzer.AlterTableClauseAnalyzer;
import com.starrocks.sql.analyzer.DDLTestBase;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.AddRollupClause;
import com.starrocks.sql.ast.AlterClause;
import com.starrocks.sql.ast.AlterTableStmt;
import com.starrocks.sql.ast.CreateSyncMVStmt;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprToSql;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.optimizer.function.MetaFunctions;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.task.AgentTask;
import com.starrocks.task.AgentTaskQueue;
import com.starrocks.task.AlterReplicaTask;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class RollupJobV2Test extends DDLTestBase {
    private static AddRollupClause clause;
    private static AddRollupClause clause2;

    private static final Logger LOG = LogManager.getLogger(SchemaChangeJobV2Test.class);

    @BeforeAll
    public static void beforeAll() {
        new MockUp<MaterializedViewHandler>() {
            @Mock
            protected void runAfterLeaseValid() {
                // do nothing
            }
        };

        DDLTestBase.beforeAll();
        UtFrameUtils.setUpForPersistTest();
    }

    @BeforeEach
    public void setUp() throws Exception {
        super.setUp();
        clause = new AddRollupClause(GlobalStateMgrTestUtil.testRollupIndex2, Lists.newArrayList("v1"), null,
                    GlobalStateMgrTestUtil.testTable1, null);
        AlterTableClauseAnalyzer analyzer = new AlterTableClauseAnalyzer(null);
        analyzer.analyze(null, clause);

        clause2 = new AddRollupClause(GlobalStateMgrTestUtil.testRollupIndex3, Lists.newArrayList("v1", "v2"), null,
                    GlobalStateMgrTestUtil.testTable1, null);
        analyzer.analyze(null, clause2);

        AgentTaskQueue.clearAllTasks();
    }

    @AfterEach
    public void tearDown() {
        GlobalStateMgr.getCurrentState().getRollupHandler().clearJobs();
    }

    @Test
    public void testRunAlterJobV2CleansUpCompletedJobAfterRunThrows() {
        long dbId = Long.MAX_VALUE;
        long tableId = Long.MAX_VALUE - 1;
        long jobId = 1L;
        AtomicBoolean done = new AtomicBoolean(false);
        AlterJobV2 job = mock(AlterJobV2.class);
        when(job.getDbId()).thenReturn(dbId);
        when(job.getTableId()).thenReturn(tableId);
        when(job.getJobId()).thenReturn(jobId);
        when(job.getType()).thenReturn(AlterJobV2.JobType.ROLLUP);
        when(job.getJobState()).thenReturn(AlterJobV2.JobState.RUNNING);
        when(job.isDone()).thenAnswer(invocation -> done.get());
        when(job.isTimeout()).thenReturn(false);
        doAnswer(invocation -> {
            done.set(true);
            throw new RuntimeException("NORMAL");
        }).when(job).run();

        MaterializedViewHandler handler = new MaterializedViewHandler();
        handler.getAlterJobsV2().put(jobId, job);
        handler.getTableRunningJobMap().computeIfAbsent(tableId, key -> new HashSet<>()).add(jobId);
        Map<Long, Set<Long>> tableNotFinalStateJobMap =
                Deencapsulation.getField(handler, "tableNotFinalStateJobMap");
        tableNotFinalStateJobMap.computeIfAbsent(tableId, key -> new HashSet<>()).add(jobId);

        assertDoesNotThrow(() -> Deencapsulation.invoke(handler, "runAlterJobV2"));
        assertFalse(handler.getTableRunningJobMap().getOrDefault(tableId, Set.of()).contains(jobId));
        assertFalse(tableNotFinalStateJobMap.getOrDefault(tableId, Set.of()).contains(jobId));
    }

    @Test
    public void testRunRollupJobConcurrentLimit() throws StarRocksException {
        MaterializedViewHandler materializedViewHandler = GlobalStateMgr.getCurrentState().getRollupHandler();
        ArrayList<AlterClause> alterClauses = new ArrayList<>();
        alterClauses.add(clause);
        alterClauses.add(clause2);
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(GlobalStateMgrTestUtil.testDb1);
        OlapTable olapTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable(db.getFullName(), GlobalStateMgrTestUtil.testTable1);
        materializedViewHandler.process(alterClauses, db, olapTable);
        Map<Long, AlterJobV2> alterJobsV2 = materializedViewHandler.getAlterJobsV2();

        Deencapsulation.invoke(materializedViewHandler, "runAlterJobV2");

        assertEquals(Config.max_running_rollup_job_num_per_table,
                    materializedViewHandler.getTableRunningJobMap().get(olapTable.getId()).size());
        assertEquals(2, alterJobsV2.size());
        assertEquals(OlapTableState.ROLLUP, olapTable.getState());
    }

    @Test
    public void testAddSchemaChange() throws StarRocksException {
        MaterializedViewHandler materializedViewHandler = GlobalStateMgr.getCurrentState().getRollupHandler();
        ArrayList<AlterClause> alterClauses = new ArrayList<>();
        alterClauses.add(clause);
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(GlobalStateMgrTestUtil.testDb1);
        OlapTable olapTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable(db.getFullName(), GlobalStateMgrTestUtil.testTable1);
        materializedViewHandler.process(alterClauses, db, olapTable);
        Map<Long, AlterJobV2> alterJobsV2 = materializedViewHandler.getAlterJobsV2();
        assertEquals(1, alterJobsV2.size());
        assertEquals(OlapTableState.ROLLUP, olapTable.getState());
    }

    // start a schema change, then finished
    @Test
    public void testSchemaChange1() throws Exception {
        MaterializedViewHandler materializedViewHandler = GlobalStateMgr.getCurrentState().getRollupHandler();

        // add a rollup job
        ArrayList<AlterClause> alterClauses = new ArrayList<>();
        alterClauses.add(clause);
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(GlobalStateMgrTestUtil.testDb1);
        OlapTable olapTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable(db.getFullName(), GlobalStateMgrTestUtil.testTable1);
        Partition testPartition = olapTable.getPartition(GlobalStateMgrTestUtil.testTable1);
        materializedViewHandler.process(alterClauses, db, olapTable);
        Map<Long, AlterJobV2> alterJobsV2 = materializedViewHandler.getAlterJobsV2();
        assertEquals(1, alterJobsV2.size());
        RollupJobV2 rollupJob = (RollupJobV2) alterJobsV2.values().stream().findAny().get();
        materializedViewHandler.clearJobs(); // Disable the execution of job in background thread

        // runPendingJob
        rollupJob.runPendingJob();
        assertEquals(AlterJobV2.JobState.WAITING_TXN, rollupJob.getJobState());
        assertEquals(2, testPartition.getDefaultPhysicalPartition()
                .getLatestMaterializedIndices(MaterializedIndex.IndexExtState.ALL).size());
        assertEquals(1, testPartition.getDefaultPhysicalPartition()
                .getLatestMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE).size());
        assertEquals(1, testPartition.getDefaultPhysicalPartition()
                .getLatestMaterializedIndices(MaterializedIndex.IndexExtState.SHADOW).size());

        // runWaitingTxnJob
        rollupJob.runWaitingTxnJob();
        assertEquals(AlterJobV2.JobState.RUNNING, rollupJob.getJobState());

        int retryCount = 0;
        while (!rollupJob.getJobState().isFinalState()) {
            ThreadUtil.sleepAtLeastIgnoreInterrupts(2000L);
            rollupJob.runRunningJob();
            if (rollupJob.getJobState() == AlterJobV2.JobState.FINISHED) {
                break;
            }
            retryCount++;
            LOG.info("rollupJob is waiting for JobState retryCount:" + retryCount);
        }

        // finish alter tasks
        assertEquals(AlterJobV2.JobState.FINISHED, rollupJob.getJobState());
    }

    @Test
    public void testSchemaChangeWhileTabletNotStable() throws Exception {
        MaterializedViewHandler materializedViewHandler = GlobalStateMgr.getCurrentState().getRollupHandler();

        // add a rollup job
        ArrayList<AlterClause> alterClauses = new ArrayList<>();
        alterClauses.add(clause);

        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(GlobalStateMgrTestUtil.testDb1);
        OlapTable olapTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable(db.getFullName(), GlobalStateMgrTestUtil.testTable1);
        Partition testPartition = olapTable.getPartition(GlobalStateMgrTestUtil.testTable1);

        materializedViewHandler.process(alterClauses, db, olapTable);
        Map<Long, AlterJobV2> alterJobsV2 = materializedViewHandler.getAlterJobsV2();
        assertEquals(1, alterJobsV2.size());
        RollupJobV2 rollupJob = (RollupJobV2) alterJobsV2.values().stream().findAny().get();

        MaterializedIndex baseIndex = testPartition.getDefaultPhysicalPartition().getLatestBaseIndex();
        assertEquals(MaterializedIndex.IndexState.NORMAL, baseIndex.getState());
        assertEquals(Partition.PartitionState.NORMAL, testPartition.getState());
        assertEquals(OlapTableState.ROLLUP, olapTable.getState());

        LocalTablet baseTablet = (LocalTablet) baseIndex.getTablets().get(0);
        List<Replica> replicas = baseTablet.getImmutableReplicas();
        Replica replica1 = replicas.get(0);

        assertEquals(1, replica1.getVersion());
        assertEquals(-1, replica1.getLastFailedVersion());
        assertEquals(1, replica1.getLastSuccessVersion());

        // runPendingJob
        replica1.setState(Replica.ReplicaState.DECOMMISSION);
        rollupJob.runPendingJob();
        assertEquals(AlterJobV2.JobState.PENDING, rollupJob.getJobState());

        // table is stable, runPendingJob again
        replica1.setState(Replica.ReplicaState.NORMAL);
        rollupJob.runPendingJob();
        assertEquals(AlterJobV2.JobState.WAITING_TXN, rollupJob.getJobState());
        assertEquals(2, testPartition.getDefaultPhysicalPartition()
                .getLatestMaterializedIndices(MaterializedIndex.IndexExtState.ALL).size());
        assertEquals(1, testPartition.getDefaultPhysicalPartition()
                .getLatestMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE).size());
        assertEquals(1, testPartition.getDefaultPhysicalPartition()
                .getLatestMaterializedIndices(MaterializedIndex.IndexExtState.SHADOW).size());

        // runWaitingTxnJob
        rollupJob.runWaitingTxnJob();
        assertEquals(AlterJobV2.JobState.RUNNING, rollupJob.getJobState());

        int retryCount = 0;
        int maxRetry = 5;
        while (retryCount < maxRetry) {
            ThreadUtil.sleepAtLeastIgnoreInterrupts(2000L);
            if (rollupJob.getJobState() == AlterJobV2.JobState.FINISHED) {
                break;
            }
            rollupJob.runRunningJob();
            retryCount++;
            LOG.info("rollupJob is waiting for JobState retryCount:" + retryCount);
        }
    }

    @Test
    public void testReplayPendingRollupJob() throws Exception {
        MaterializedViewHandler materializedViewHandler = GlobalStateMgr.getCurrentState().getRollupHandler();
        ArrayList<AlterClause> alterClauses = new ArrayList<>();
        alterClauses.add(clause);
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(GlobalStateMgrTestUtil.testDb1);
        OlapTable olapTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable(db.getFullName(), GlobalStateMgrTestUtil.testTable1);
        materializedViewHandler.process(alterClauses, db, olapTable);
        Map<Long, AlterJobV2> alterJobsV2 = materializedViewHandler.getAlterJobsV2();
        assertEquals(1, alterJobsV2.size());

        RollupJobV2 rollupJob = (RollupJobV2) alterJobsV2.values().stream().findAny().get();
        rollupJob.replay(rollupJob);
    }

    @Test
    public void testCancelPendingJobWithFlag() throws Exception {
        // Use a standalone handler whose daemon thread is not started, so the job can never
        // be picked up by the background alter scheduler. Using the global rollup handler is
        // racy: its daemon may run the job to WAITING_TXN between process() and the explicit
        // runPendingJob() call below, even if clearJobs() is called right after process().
        MaterializedViewHandler materializedViewHandler = new MaterializedViewHandler();

        // add a rollup job
        ArrayList<AlterClause> alterClauses = new ArrayList<>();
        alterClauses.add(clause);
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(GlobalStateMgrTestUtil.testDb1);
        OlapTable olapTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable(db.getFullName(), GlobalStateMgrTestUtil.testTable1);
        materializedViewHandler.process(alterClauses, db, olapTable);
        Map<Long, AlterJobV2> alterJobsV2 = materializedViewHandler.getAlterJobsV2();
        assertEquals(1, alterJobsV2.size());
        RollupJobV2 rollupJob = (RollupJobV2) alterJobsV2.values().stream().findAny().get();

        rollupJob.setIsCancelling(true);
        rollupJob.runPendingJob();
        rollupJob.setIsCancelling(false);

        rollupJob.setWaitingCreatingReplica(true);
        rollupJob.cancel("");
        rollupJob.setWaitingCreatingReplica(false);
    }

    @Test
    public void testCancelSkipsReplicaLatchAlreadyDropped() throws Exception {
        OlapTable table = createTable("t_rollup_cancel_no_latch");
        RollupJobV2 job = addRollup(new MaterializedViewHandler(), table, "r_cancel_no_latch");
        // A cancel can see the replica wait in progress and then find no latch: the wait has ended since.
        job.setWaitingCreatingReplica(true);

        assertTrue(job.cancel("cancel"));

        assertEquals(AlterJobV2.JobState.CANCELLED, job.getJobState());
    }

    @Test
    public void testLeaderPrunesFinishedJob() throws Exception {
        OlapTable table = createTable("t_rollup_prune_finished");
        UtFrameUtils.PseudoJournalReplayer.resetFollowerJournalQueue();
        RollupJobV2 job = addRollup(new MaterializedViewHandler(), table, "r_prune_finished");
        assertFalse(job.getPartitionIdToRollupIndex().isEmpty());

        // The handler is never started, so only run() can prune the job.
        runToFinished(job);

        assertPruned(job);
        assertRollupIndexVisible(table, "r_prune_finished");
        List<RollupJobV2> entries = readJournaledEntries(job.getJobId());
        for (RollupJobV2 entry : entries) {
            assertFalse(entry.getPartitionIdToRollupIndex().isEmpty());
        }
        RollupJobV2 finishedEntry = entries.get(entries.size() - 1);
        assertEquals(AlterJobV2.JobState.FINISHED, finishedEntry.getJobState());
        List<List<Comparable>> rowBefore = new ArrayList<>();
        finishedEntry.getInfo(rowBefore);
        finishedEntry.pruneMeta();
        assertPruned(finishedEntry);
        List<List<Comparable>> rowAfter = new ArrayList<>();
        finishedEntry.getInfo(rowAfter);
        assertEquals(rowBefore, rowAfter);
    }

    @Test
    public void testLeaderPrunesCancelledJob() throws Exception {
        OlapTable table = createTable("t_rollup_prune_cancelled");
        UtFrameUtils.PseudoJournalReplayer.resetFollowerJournalQueue();
        RollupJobV2 job = addRollup(new MaterializedViewHandler(), table, "r_prune_cancelled");
        job.runPendingJob();
        job.runWaitingTxnJob();
        assertEquals(AlterJobV2.JobState.RUNNING, job.getJobState());
        assertTrue(job.rollupBatchTask.getTaskNum() > 0);
        assertNotNull(Deencapsulation.getField(job, "createReplicaLatch"));

        assertTrue(job.cancel("cancel"));

        assertEquals(AlterJobV2.JobState.CANCELLED, job.getJobState());
        assertPruned(job);
        assertFalse(table.hasMaterializedIndex("r_prune_cancelled"));
        List<RollupJobV2> entries = readJournaledEntries(job.getJobId());
        assertEquals(AlterJobV2.JobState.CANCELLED, entries.get(entries.size() - 1).getJobState());
        for (RollupJobV2 entry : entries) {
            assertFalse(entry.getPartitionIdToRollupIndex().isEmpty());
        }
    }

    @Test
    public void testFollowerReplayPrunesFinishedJob() throws Exception {
        OlapTable table = createTable("t_rollup_prune_follower");
        // The follower starts from the catalog as it was before the rollup.
        UtFrameUtils.PseudoJournalReplayer.resetFollowerJournalQueue();
        UtFrameUtils.PseudoImage initialImage = new UtFrameUtils.PseudoImage();
        GlobalStateMgr.getCurrentState().getLocalMetastore().save(initialImage.getImageWriter());

        RollupJobV2 job = addRollup(new MaterializedViewHandler(), table, "r_prune_follower");
        runToFinished(job);
        List<RollupJobV2> entries = readJournaledEntries(job.getJobId());

        LocalMetastore followerMetastore = new LocalMetastore(GlobalStateMgr.getCurrentState(), null, null);
        SRMetaBlockReader blockReader = new SRMetaBlockReaderV2(initialImage.getJsonReader());
        followerMetastore.load(blockReader);
        blockReader.close();
        MaterializedViewHandler followerHandler = new MaterializedViewHandler();
        LocalMetastore leaderMetastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        try {
            GlobalStateMgr.getCurrentState().setLocalMetastore(followerMetastore);
            for (RollupJobV2 entry : entries) {
                followerHandler.replayAlterJobV2(entry);
            }
        } finally {
            GlobalStateMgr.getCurrentState().setLocalMetastore(leaderMetastore);
        }

        // The handler keeps the first replayed entry and applies the later ones to it.
        RollupJobV2 retained = entries.get(0);
        assertSame(retained, followerHandler.getAlterJobsV2().get(job.getJobId()));
        assertEquals(AlterJobV2.JobState.FINISHED, retained.getJobState());
        assertPruned(retained);
        for (RollupJobV2 entry : entries.subList(1, entries.size())) {
            assertFalse(entry.getPartitionIdToRollupIndex().isEmpty());
        }
        Database followerDb = followerMetastore.getDb(GlobalStateMgrTestUtil.testDb1);
        OlapTable followerTable = (OlapTable) followerMetastore.getTable(followerDb.getFullName(), table.getName());
        assertEquals(OlapTableState.NORMAL, followerTable.getState());
        assertRollupIndexVisible(followerTable, "r_prune_follower");
    }

    @Test
    public void testFinishInvalidatesPlansBeforeExposingTheRollup() throws Exception {
        OlapTable table = createTable("t_rollup_invalidate_before_finish");
        RollupJobV2 job = addRollup(new MaterializedViewHandler(), table, "r_invalidate_before_finish");
        job.runPendingJob();
        assertEquals(AlterJobV2.JobState.WAITING_TXN, job.getJobState());
        job.runWaitingTxnJob();
        assertEquals(AlterJobV2.JobState.RUNNING, job.getJobState());

        // A lock-free plan reads the versions its table copy recorded and the layout later: the invalidation has to be
        // in place when each rollup index is exposed, not only once the job has finished.
        long beforeFinish = table.lastSchemaUpdateTime.get();
        List<Long> invalidationAtExposure = new CopyOnWriteArrayList<>();
        new MockUp<PhysicalPartition>() {
            @Mock
            public boolean visualiseShadowIndex(Invocation invocation, long shadowIndexId, boolean isBaseIndex) {
                PhysicalPartition exposed = invocation.getInvokedInstance();
                if (table.getPhysicalPartition(exposed.getId()) == exposed) {
                    invalidationAtExposure.add(table.lastSchemaUpdateTime.get());
                }
                return invocation.proceed(shadowIndexId, isBaseIndex);
            }
        };
        runToFinished(job);

        assertFalse(invalidationAtExposure.isEmpty(), "the job exposed no rollup index");
        assertTrue(invalidationAtExposure.stream().allMatch(time -> time > beforeFinish),
                "plans must be invalidated before the rollup index is exposed (before=" + beforeFinish
                        + ", at exposure=" + invalidationAtExposure + ")");
    }

    @Test
    public void testWaitingTxnFromImageKeepsWhere() throws Exception {
        OlapTable table = createTable("t_waiting_where");
        RollupJobV2 job = createSyncMv(table, "mv_waiting_where",
                "SELECT k1, v1 + 1 AS x FROM t_waiting_where WHERE v2 > 0");
        job.runPendingJob();
        assertEquals(AlterJobV2.JobState.WAITING_TXN, job.getJobState());
        String image = GsonUtils.GSON.toJson(job.copyForPersist());
        OlapTable reloaded = reloadTable(table);

        for (int i = 0; i < 2; i++) {
            RollupJobV2 resumed = (RollupJobV2) GsonUtils.GSON.fromJson(image, AlterJobV2.class);
            resumed.runWaitingTxnJob();
            assertEquals(AlterJobV2.JobState.RUNNING, resumed.getJobState());
            AlterReplicaTask.RollupJobV2Params params = rollupParams(resumed);
            assertNotNull(params.getWhereExpr());
            assertNotNull(params.getDefineExprs().get("mv_x"));
        }
        // Each job analyzes copies: the registered definition stays unbound to any job's slots.
        MaterializedIndexMeta registered = reloaded.getIndexMetaByMetaId(reloaded.getIndexMetaIdByName("mv_waiting_where"));
        assertEquals(MaterializedIndexMeta.SyncMvState.NORMAL, registered.getSyncMvStatus().state());
        List<SlotRef> slots = new ArrayList<>();
        registered.getSchema().stream().filter(column -> column.getDefineExpr() != null)
                .forEach(column -> column.getDefineExpr().collect(SlotRef.class, slots));
        registered.getWhereClause().collect(SlotRef.class, slots);
        assertEquals(2, slots.size());
        assertTrue(slots.stream().allMatch(slot -> slot.getDesc() == null), slots.toString());
    }

    @Test
    public void testWaitingTxnFromImageUnresolvableCancels() throws Exception {
        OlapTable table = createTable("t_waiting_unresolvable");
        RollupJobV2 job = createSyncMv(table, "mv_waiting_unresolvable",
                "SELECT k1, v1 + 1 AS x FROM t_waiting_unresolvable WHERE v2 > 0");
        job.runPendingJob();
        MaterializedIndexMeta meta = table.getIndexMetaByMetaId(table.getIndexMetaIdByName("mv_waiting_unresolvable"));
        meta.setSyncMvRecord(null);
        meta.setViewDefineSql(null);
        meta.setDefineStmt(new OriginStatementInfo("CREATE MATERIALIZED VIEW mv_waiting_unresolvable AS "
                + "SELECT k1, missing + 1 AS x FROM t_waiting_unresolvable WHERE v2 > 0", 0));
        String image = GsonUtils.GSON.toJson(job.copyForPersist());
        OlapTable reloaded = reloadTable(table);
        assertEquals(MaterializedIndexMeta.SyncMvState.UNRESOLVABLE, reloaded.getIndexMetaByMetaId(
                reloaded.getIndexMetaIdByName("mv_waiting_unresolvable")).getSyncMvStatus().state());

        RollupJobV2 resumed = (RollupJobV2) GsonUtils.GSON.fromJson(image, AlterJobV2.class);
        AlterCancelException failure = assertThrows(AlterCancelException.class, resumed::runWaitingTxnJob);
        assertTrue(failure.getMessage().contains("mv_waiting_unresolvable"), failure.getMessage());
        assertEquals(0, resumed.rollupBatchTask.getTaskNum());
        assertEquals(AlterJobV2.JobState.WAITING_TXN, resumed.getJobState());
    }

    @Test
    public void testPendingFromImageRegistersResolvedMeta() throws Exception {
        OlapTable table = createTable("t_pending_image");
        RollupJobV2 job = createSyncMv(table, "mv_pending_image",
                "SELECT k1, v1 + 1 AS x FROM t_pending_image WHERE v2 > 0");
        assertEquals(AlterJobV2.JobState.PENDING, job.getJobState());
        String image = GsonUtils.GSON.toJson(job.copyForPersist());
        OlapTable reloaded = reloadTable(table);

        RollupJobV2 resumed = (RollupJobV2) GsonUtils.GSON.fromJson(image, AlterJobV2.class);
        resumed.runPendingJob();

        assertEquals(AlterJobV2.JobState.WAITING_TXN, resumed.getJobState());
        MaterializedIndexMeta registered = reloaded.getIndexMetaByMetaId(reloaded.getIndexMetaIdByName("mv_pending_image"));
        assertEquals(MaterializedIndexMeta.SyncMvState.NORMAL, registered.getSyncMvStatus().state());
        assertNotNull(registered.getWhereClause());
        assertTrue(registered.getSchema().stream().anyMatch(column -> column.getDefineExpr() != null));
    }

    @Test
    public void testStructBackfill() throws Exception {
        starRocksAssert.withTable("CREATE TABLE t_struct_backfill (k1 INT, st STRUCT<a INT, b INT>, v1 INT) "
                + "DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        OlapTable table = (OlapTable) starRocksAssert.getTable(GlobalStateMgrTestUtil.testDb1, "t_struct_backfill");
        RollupJobV2 job = createSyncMv(table, "mv_struct_backfill",
                "SELECT k1, st.a + 1 AS x FROM t_struct_backfill WHERE st.a > 0");
        job.runPendingJob();
        job.runWaitingTxnJob();
        AlterReplicaTask.RollupJobV2Params params = rollupParams(job);
        assertEquals(List.of("st"), slotColumnNames(params.getDefineExprs().get("mv_x")));
        assertEquals(List.of("st"), slotColumnNames(params.getWhereExpr()));

        starRocksAssert.withTable("CREATE TABLE t_dotted_backfill (k1 INT, `st.a` INT, v1 INT) "
                + "DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        OlapTable dotted = (OlapTable) starRocksAssert.getTable(GlobalStateMgrTestUtil.testDb1, "t_dotted_backfill");
        RollupJobV2 dottedJob = createSyncMv(dotted, "mv_dotted_backfill",
                "SELECT k1, `st.a` + 1 AS x FROM t_dotted_backfill WHERE `st.a` > 0");
        dottedJob.runPendingJob();
        dottedJob.runWaitingTxnJob();
        AlterReplicaTask.RollupJobV2Params dottedParams = rollupParams(dottedJob);
        assertEquals(List.of("st.a"), slotColumnNames(dottedParams.getDefineExprs().get("mv_x")));
        assertEquals(List.of("st.a"), slotColumnNames(dottedParams.getWhereExpr()));
    }

    @Test
    public void testBackfillIgnoresSessionVariables() throws Exception {
        starRocksAssert.withTable("CREATE TABLE t_backfill_session (k1 INT, d DECIMAL(18,4)) DUPLICATE KEY(k1) "
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        OlapTable table = (OlapTable) starRocksAssert.getTable(GlobalStateMgrTestUtil.testDb1, "t_backfill_session");
        RollupJobV2 job = createSyncMv(table, "mv_backfill_session",
                "SELECT k1, d * d * d * d AS x FROM t_backfill_session WHERE d * d * d * d > 1");
        job.runPendingJob();
        SessionVariable variables = ctx.getSessionVariable();
        boolean decimalOverflowToDouble = variables.isDecimalOverflowToDouble();
        try (var guard = ctx.bindScope()) {
            variables.setDecimalOverflowToDouble(true);
            job.runWaitingTxnJob();
        } finally {
            variables.setDecimalOverflowToDouble(decimalOverflowToDouble);
        }
        AlterReplicaTask.RollupJobV2Params params = rollupParams(job);
        Expr x = params.getDefineExprs().get("mv_x");
        assertFalse(containsDouble(x), ExprToSql.toSql(x));
        assertFalse(containsDouble(params.getWhereExpr()), ExprToSql.toSql(params.getWhereExpr()));
    }

    @Test
    public void testBackfillResolvesFunctionsInMvDatabase() throws Exception {
        boolean udfEnabled = Config.enable_udf;
        Config.enable_udf = true;
        try {
            starRocksAssert.ddl("CREATE FUNCTION f_backfill_db(x INT) RETURNS x + 1");
            OlapTable table = createTable("t_backfill_db");
            RollupJobV2 job = createSyncMv(table, "mv_backfill_db",
                    "SELECT k1, f_backfill_db(v1) AS fv FROM t_backfill_db");
            job.runPendingJob();
            // The alter daemon has no current database.
            try (var guard = ConnectContext.buildInner().bindScope()) {
                job.runWaitingTxnJob();
            }
            assertEquals(AlterJobV2.JobState.RUNNING, job.getJobState());
            assertNotNull(rollupParams(job).getDefineExprs().get("mv_fv"));
        } finally {
            Config.enable_udf = udfEnabled;
        }
    }

    @Test
    public void testReplacedUdfBodyCheckedUnderRoot() throws Exception {
        boolean udfEnabled = Config.enable_udf;
        Config.enable_udf = true;
        AtomicInteger metaFunctionCalls = new AtomicInteger();
        new MockUp<MetaFunctions>() {
            @Mock
            public ConstantOperator inspectTablePartitionInfo(Invocation invocation, ConstantOperator input) {
                metaFunctionCalls.incrementAndGet();
                return invocation.proceed(input);
            }
        };
        try {
            starRocksAssert.ddl("CREATE FUNCTION f_replaced(x INT) RETURNS x + 1");
            OlapTable table = createTable("t_replaced_udf");
            RollupJobV2 job = createSyncMv(table, "mv_replaced_udf",
                    "SELECT k1, f_replaced(v1) AS fv FROM t_replaced_udf");
            job.runPendingJob();
            long metaId = table.getIndexMetaIdByName("mv_replaced_udf");
            MaterializedIndexMeta registered = table.getIndexMetaByMetaId(metaId);
            assertEquals(MaterializedIndexMeta.SyncMvState.NORMAL, registered.getSyncMvStatus().state());

            starRocksAssert.ddl("CREATE OR REPLACE FUNCTION f_replaced(x INT) RETURNS "
                    + "x + length(inspect_table_partition_info('" + GlobalStateMgrTestUtil.testDb1 + ".t_replaced_udf'))");
            assertEquals(MaterializedIndexMeta.SyncMvState.UNRESOLVABLE,
                    table.resolveSyncMvDefinition(metaId).getSyncMvStatus().state());
            // The backfill analyzes as ROOT: the replaced body is rejected before anything is folded.
            assertThrows(SemanticException.class, () -> RollupJobV2.analyzeRegisteredRollupIndex(table, registered,
                    GlobalStateMgrTestUtil.testDb1));
            assertEquals(0, metaFunctionCalls.get());
        } finally {
            Config.enable_udf = udfEnabled;
        }
    }

    private static boolean containsDouble(Expr expr) {
        return expr.getType().isDouble() || expr.getChildren().stream().anyMatch(RollupJobV2Test::containsDouble);
    }

    private static RollupJobV2 createSyncMv(OlapTable table, String mvName, String query) throws Exception {
        CreateSyncMVStmt stmt = (CreateSyncMVStmt) UtFrameUtils.parseStmtWithNewParser(
                "CREATE MATERIALIZED VIEW " + mvName + " AS " + query, starRocksAssert.getCtx());
        MaterializedViewHandler handler = new MaterializedViewHandler();
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(GlobalStateMgrTestUtil.testDb1);
        handler.processCreateMaterializedView(stmt, db, table);
        return (RollupJobV2) handler.getAlterJobsV2().values().iterator().next();
    }

    // The table as an image holds it, registered in place of the original and reloaded.
    private static OlapTable reloadTable(OlapTable table) {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(GlobalStateMgrTestUtil.testDb1);
        OlapTable reloaded = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(table), OlapTable.class);
        db.dropTable(table.getId());
        assertTrue(db.registerTableUnlocked(reloaded));
        reloaded.onReload();
        return reloaded;
    }

    private static AlterReplicaTask.RollupJobV2Params rollupParams(RollupJobV2 job) {
        List<AgentTask> tasks = job.rollupBatchTask.getAllTasks();
        assertFalse(tasks.isEmpty());
        return Deencapsulation.getField(tasks.get(0), "rollupJobV2Params");
    }

    private static List<String> slotColumnNames(Expr expr) {
        List<SlotRef> slots = new ArrayList<>();
        expr.collect(SlotRef.class, slots);
        return slots.stream().map(SlotRef::getColumnName).distinct().collect(Collectors.toList());
    }

    @ParameterizedTest
    @CsvSource(value = {
            "add; id, id + 1 v;",
            "length; id, length(txt) v;",
            "bitmap; id, bitmap_union(to_bitmap(x)) v; GROUP BY id",
            "hll; id, hll_union(hll_hash(x)) v; GROUP BY id",
            "slot; id, x;",
            "predicate; id, txt; WHERE txt || 'x' = 'ax'",
            "pending; id, length(txt) v;",
            "recover_table; id, length(txt) v;",
            "recover_table_live; id, length(txt) v;",
            "recover_db; id, length(txt) v;"
    }, delimiter = ';')
    public void testJournalReplayAnalyzesSyncMv(String name, String projection, String groupBy) throws Exception {
        long sqlMode = ctx.getSessionVariable().getSqlMode();
        assertSyncMvReplay(starRocksAssert, name, projection, groupBy);
        assertEquals(sqlMode, ctx.getSessionVariable().getSqlMode());
    }

    public static void assertSyncMvReplay(StarRocksAssert fixture, String name, String select, String groupBy) throws Exception {
        ConnectContext ctx = fixture.getCtx();
        long sqlMode = ctx.getSessionVariable().getSqlMode();
        try {
            if (name.equals("predicate")) {
                ctx.getSessionVariable().setSqlMode(sqlMode | SqlModeHelper.MODE_PIPES_AS_CONCAT);
            }
            String dbName = ctx.getDatabase();
            boolean restore = name.startsWith("restore");
            String tableName = "t_sync_replay_" + name;
            UtFrameUtils.PseudoJournalReplayer.resetFollowerJournalQueue();
            fixture.withTable("CREATE TABLE " + tableName + "(id INT, txt VARCHAR(20), x BIGINT) " +
                    "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
            OlapTable table = (OlapTable) fixture.getTable(dbName, tableName);
            LocalMetastore leader = GlobalStateMgr.getCurrentState().getLocalMetastore();
            Database leaderDb = leader.getDb(dbName);
            MaterializedViewHandler handler = new MaterializedViewHandler();
            String query = "SELECT " + select + " FROM " + tableName + (groupBy == null ? "" : " " + groupBy);
            CreateSyncMVStmt stmt = (CreateSyncMVStmt) UtFrameUtils.parseStmtWithNewParser(
                    "CREATE MATERIALIZED VIEW mv_" + name + " AS " + query, ctx);
            handler.processCreateMaterializedView(stmt, leader.getDb(dbName), table);
            AlterJobV2 job = handler.getAlterJobsV2().values().iterator().next();
            Expr predicate = Deencapsulation.getField(job, "whereClause");
            String predicateSql = predicate == null ? null : ExprToSql.toSql(predicate);
            runToFinished(job);
            table.setState(OlapTable.OlapTableState.NORMAL);
            if (predicate != null) {
                assertEquals(predicateSql, ExprToSql.toSql(table.getIndexMetaByMetaId(
                        table.getIndexMetaIdByName("mv_" + name)).getWhereClause()));
            }
            GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(job), AlterJobV2.class);
            assertSyncMvInsertPlans(ctx, tableName);
            table.resolveSyncMvDefinitions();
            assertSyncMvInsertPlans(ctx, tableName);
            if (name.equals("predicate")) {
<<<<<<< HEAD
                assertSame(predicate, table.getIndexMetaByMetaId(table.getIndexMetaIdByName("mv_" + name)).getWhereClause());
=======
                Expr analyzed = table.getIndexMetaByMetaId(table.getIndexMetaIdByName("mv_" + name)).getWhereClause();
                // Resolution derives the predicate again from the statement under the sql_mode CREATE recorded.
                assertTrue(ExprToSql.toSql(analyzed).contains("concat("), ExprToSql.toSql(analyzed));
                assertEquals(predicateSql, ExprToSql.toSql(analyzed));
>>>>>>> bc4f09122e8... [BugFix][RB-2565] Restore sync MV definitions from the CREATE statement (#74098)
                assertTrue(UtFrameUtils.getPlanThriftString(ctx, "SELECT 'a'||'x'='ax'").contains("TBoolLiteral(value:true)"));
                assertTrue(UtFrameUtils.getPlanThriftString(ctx, "SELECT 'b'||'x'='ax'").contains("TBoolLiteral(value:false)"));
                assertTrue(UtFrameUtils.getFragmentPlan(ctx, query).contains("rollup: mv_predicate"));
                return;
            }
            RestoreJob restoreEntry = null;
            if (restore) {
                RestoreJob restoreJob = new RestoreJob();
                Deencapsulation.setField(restoreJob, "dbId", leader.getDb(dbName).getId());
                Deencapsulation.setField(restoreJob, "jobInfo", new BackupJobInfo());
                Deencapsulation.setField(restoreJob, "restoredTbls", List.of(table));
                Deencapsulation.setField(restoreJob, "state", RestoreJob.RestoreJobState.DOWNLOAD);
                GlobalStateMgr.getCurrentState().getEditLog().logRestoreJob(restoreJob, wal -> { });
                restoreEntry = (RestoreJob) UtFrameUtils.PseudoJournalReplayer
                        .replayNextJournal(OperationType.OP_RESTORE_JOB_V2);
                // Read from the journal, the definition is resolved only once the table is registered again.
                assertNotResolved(Deencapsulation.<List<OlapTable>>getField(restoreEntry, "restoredTbls").get(0));
            }
            CatalogRecycleBin recoveredBin = null;
            if (name.startsWith("recover")) {
                Database db = leader.getDb(dbName);
                CatalogRecycleBin bin = new CatalogRecycleBin();
                bin.recycleTable(db.getId(), table, true);
                if (name.startsWith("recover_db")) {
                    bin.recycleDatabase(new Database(db.getId(), db.getFullName()), Set.of(tableName), true);
                }
                UtFrameUtils.PseudoImage image = new UtFrameUtils.PseudoImage();
                bin.save(image.getImageWriter());
                recoveredBin = new CatalogRecycleBin();
                SRMetaBlockReader reader = new SRMetaBlockReaderV2(image.getJsonReader());
                recoveredBin.load(reader);
                reader.close();
                assertNotResolved((OlapTable) recoveredBin.getTable(db.getId(), table.getId()));
            }
            leader.replayCreateDb(new Database(leader.getDb(dbName).getId(), dbName));
            MaterializedViewHandler followerHandler = new MaterializedViewHandler();
            try {
                ConnectContext.remove();
                if (restore || name.startsWith("recover")) {
                    Database db = leader.getDb(dbName);
                    if (restore) {
                        restoreEntry.setGlobalStateMgr(GlobalStateMgr.getCurrentState());
                        if (name.equals("restore_live")) {
                            Deencapsulation.invoke(restoreEntry, "addRestorePartitionsAndTables", db);
                            Deencapsulation.invoke(restoreEntry, "resolveRestoredSyncMvDefinitions", db);
                        } else {
                            restoreEntry.replayRun();
                        }
                    } else if (name.startsWith("recover_db")) {
                        CatalogRecycleBin leaderBin = Deencapsulation.getField(leader, "recycleBin");
                        Deencapsulation.setField(leader, "recycleBin", recoveredBin);
                        try {
                            leader.replayRecoverDatabase(new RecoverInfo(db.getId(), -1, -1));
                        } finally {
                            Deencapsulation.setField(leader, "recycleBin", leaderBin);
                        }
                    } else if (name.endsWith("live")) {
                        recoveredBin.recoverTable(db, tableName);
                    } else {
                        recoveredBin.replayRecoverTable(db, table.getId());
                    }
                    assertNull(ConnectContext.get());
                } else {
                    leader.replayCreateTable((CreateTableInfo) UtFrameUtils.PseudoJournalReplayer
                            .replayNextJournal(OperationType.OP_CREATE_TABLE_V2));
                    AlterJobV2 replayed;
                    do {
                        replayed = (AlterJobV2) UtFrameUtils.PseudoJournalReplayer
                            .replayNextJournal(OperationType.OP_ALTER_JOB_V2);
                        assertEquals(job.getJobId(), replayed.getJobId());
                        followerHandler.replayAlterJobV2(replayed);
                        if (name.equals("pending")) {
                            AlterJobV2 resumed = followerHandler.getAlterJobsV2().get(job.getJobId());
                            Deencapsulation.invoke(resumed, "runPendingJob");
                            assertEquals(AlterJobV2.JobState.WAITING_TXN, resumed.getJobState());
                        }
                        assertNull(ConnectContext.get());
                    } while (!name.equals("pending") && !replayed.isDone());
                }
                ctx.setThreadLocalInfo();
                if (!name.equals("legacy")) {
                    assertSyncMvInsertPlans(ctx, tableName);
                }
                assertTrue(!restore || syncMvExpression((OlapTable) leader.getTable(dbName, tableName)).getType().isValid());
            } finally {
                ctx.setThreadLocalInfo();
                leader.replayCreateDb(leaderDb);
            }
        } finally {
            ctx.getSessionVariable().setSqlMode(sqlMode);
        }
    }

    private static void assertNotResolved(OlapTable table) {
        assertTrue(table.getIndexMetaIdToMeta().values().stream().allMatch(meta -> meta.getSyncMvStatus() == null
                && meta.getSchema().stream().allMatch(column -> column.getDefineExpr() == null)));
    }

    private static Expr syncMvExpression(OlapTable table) {
        return table.getIndexMetaIdToMeta().values().stream().flatMap(meta -> meta.getSchema().stream())
                .map(column -> column.getDefineExpr()).filter(expr -> expr != null).findFirst().orElseThrow();
    }

    private static void assertSyncMvInsertPlans(ConnectContext ctx, String tableName) {
        String sql = "INSERT INTO " + tableName + " (id, txt, x) ";
        assertAll(
                () -> assertFalse(UtFrameUtils.getPlanThriftString(ctx, sql + "VALUES (1,'abc',1), (NULL,NULL,NULL)").isEmpty()),
                () -> assertFalse(UtFrameUtils.getPlanThriftString(ctx, sql + "SELECT id, txt, x FROM " + tableName).isEmpty()));
    }

    private static OlapTable createTable(String tableName) throws Exception {
        starRocksAssert.withTable("CREATE TABLE " + tableName + "(k1 INT, v1 INT, v2 INT) DUPLICATE KEY(k1) " +
                "DISTRIBUTED BY HASH(k1) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        return (OlapTable) starRocksAssert.getTable(GlobalStateMgrTestUtil.testDb1, tableName);
    }

    /**
     * Submits ADD ROLLUP through a handler whose daemon is never started, so only the test runs the job.
     */
    private static RollupJobV2 addRollup(MaterializedViewHandler handler, OlapTable table, String rollupName)
            throws Exception {
        AlterTableStmt stmt = (AlterTableStmt) UtFrameUtils.parseStmtWithNewParser(
                "ALTER TABLE " + table.getName() + " ADD ROLLUP " + rollupName + "(k1, v1)", starRocksAssert.getCtx());
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(GlobalStateMgrTestUtil.testDb1);
        handler.process(stmt.getAlterClauseList(), db, table);
        assertEquals(1, handler.getAlterJobsV2().size());
        return (RollupJobV2) handler.getAlterJobsV2().values().iterator().next();
    }

    private static void runToFinished(AlterJobV2 job) throws Exception {
        long deadlineMs = System.currentTimeMillis() + 60_000L;
        while (!job.isDone()) {
            assertTrue(System.currentTimeMillis() < deadlineMs, "job is still " + job.getJobState());
            job.run();
            Thread.sleep(100);
        }
        assertEquals(AlterJobV2.JobState.FINISHED, job.getJobState(), job.errMsg);
    }

    /**
     * Reads the journal entries of the job, from the one that submitted it to the one of its final state.
     */
    private static List<RollupJobV2> readJournaledEntries(long jobId) throws Exception {
        List<RollupJobV2> entries = new ArrayList<>();
        BatchAlterJobPersistInfo submitted = (BatchAlterJobPersistInfo) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_BATCH_ADD_ROLLUP_V2);
        assertEquals(1, submitted.getAlterJobV2List().size());
        AlterJobV2 entry = submitted.getAlterJobV2List().get(0);
        while (true) {
            assertEquals(jobId, entry.getJobId());
            entries.add((RollupJobV2) entry);
            if (entry.isDone()) {
                return entries;
            }
            entry = (AlterJobV2) UtFrameUtils.PseudoJournalReplayer.replayNextJournal(OperationType.OP_ALTER_JOB_V2);
        }
    }

    private static void assertPruned(RollupJobV2 job) {
        assertTrue(job.getPartitionIdToRollupIndex().isEmpty());
        Map<Long, Map<Long, Long>> baseTabletIds =
                Deencapsulation.getField(job, "physicalPartitionIdToBaseRollupTabletIdMap");
        assertTrue(baseTabletIds.isEmpty());
        assertEquals(0, job.rollupBatchTask.getTaskNum());
        assertNull(Deencapsulation.getField(job, "createReplicaLatch"));
    }

    private static void assertRollupIndexVisible(OlapTable table, String rollupName) {
        long rollupIndexMetaId = table.getIndexMetaIdByName(rollupName);
        for (PhysicalPartition physicalPartition : table.getAllPhysicalPartitions()) {
            MaterializedIndex rollupIndex = physicalPartition.getLatestIndex(rollupIndexMetaId);
            assertNotNull(rollupIndex);
            assertEquals(MaterializedIndex.IndexState.NORMAL, rollupIndex.getState());
        }
    }
}
