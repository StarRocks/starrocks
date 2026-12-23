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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/test/java/org/apache/doris/load/loadv2/BrokerLoadJobTest.java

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

package com.starrocks.load.loadv2;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.starrocks.alter.reshard.presplit.PreSplitProfile;
import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.FakeEditLog;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TabletInvertedIndex;
import com.starrocks.catalog.TabletMeta;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.LabelAlreadyUsedException;
import com.starrocks.common.LoadException;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.load.BrokerFileGroup;
import com.starrocks.load.BrokerFileGroupAggInfo;
import com.starrocks.load.BrokerFileGroupAggInfo.FileGroupAggKey;
import com.starrocks.load.EtlJobType;
import com.starrocks.load.EtlStatus;
import com.starrocks.load.FailMsg;
import com.starrocks.metric.MetricRepo;
import com.starrocks.persist.EditLog;
import com.starrocks.persist.NextIdLog;
import com.starrocks.persist.WALApplier;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LeaderLease;
import com.starrocks.server.LocalMetastore;
import com.starrocks.sql.ast.AlterLoadStmt;
import com.starrocks.sql.ast.BrokerDesc;
import com.starrocks.sql.ast.DataDescription;
import com.starrocks.sql.ast.LabelName;
import com.starrocks.sql.ast.LoadStmt;
import com.starrocks.task.LeaderTask;
import com.starrocks.task.LeaderTaskExecutor;
import com.starrocks.task.PriorityLeaderTask;
import com.starrocks.task.PriorityLeaderTaskExecutor;
import com.starrocks.thrift.TStorageMedium;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.transaction.CommitRateExceededException;
import com.starrocks.transaction.GlobalTransactionMgr;
import com.starrocks.transaction.TabletCommitInfo;
import com.starrocks.transaction.TabletFailInfo;
import com.starrocks.transaction.TransactionState;
import com.starrocks.transaction.TxnCommitAttachment;
import com.starrocks.transaction.TxnStateChangeCallback;
import com.starrocks.transaction.VisibleStateWaiter;
import com.starrocks.warehouse.cngroup.ComputeResource;
import mockit.Delegate;
import mockit.Expectations;
import mockit.Injectable;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import mockit.Verifications;
import org.apache.spark.sql.AnalysisException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BooleanSupplier;

public class BrokerLoadJobTest {

    private static boolean savedEnableMetricCalculator;

    @BeforeAll
    public static void start() {
        // MetricRepo.init() otherwise schedules MetricCalculator, which calls the @Mocked GlobalStateMgr
        // on a background thread. A call that cascades a new mocked type (e.g. getRoutineLoadMgr()) registers
        // it in JMockit's shared state while the test thread iterates that state, and the test fails with a
        // ConcurrentModificationException.
        savedEnableMetricCalculator = Config.enable_metric_calculator;
        Config.enable_metric_calculator = false;
        MetricRepo.init();
    }

    @AfterAll
    public static void tearDown() {
        Config.enable_metric_calculator = savedEnableMetricCalculator;
    }

    @Test
    public void testFromLoadStmt(@Injectable LoadStmt loadStmt,
                                 @Injectable LabelName labelName,
                                 @Injectable DataDescription dataDescription,
                                 @Mocked GlobalStateMgr globalStateMgr,
                                 @Injectable Database database) {
        List<DataDescription> dataDescriptionList = Lists.newArrayList();
        dataDescriptionList.add(dataDescription);

        String tableName = "table";
        String databaseName = "database";
        new Expectations() {
            {
                loadStmt.getLabel();
                minTimes = 0;
                result = labelName;

                labelName.getDbName();
                minTimes = 0;
                result = databaseName;

                loadStmt.getDataDescriptions();
                minTimes = 0;
                result = dataDescriptionList;
                dataDescription.getTableName();
                minTimes = 0;
                result = tableName;
            }
        };

        try {
            BulkLoadJob.fromLoadStmt(loadStmt, null);
            Assertions.fail();
        } catch (DdlException e) {
            System.out.println("could not find table named " + tableName);
        }

    }

    @Test
    public void testFromLoadStmt2(@Injectable LoadStmt loadStmt,
                                  @Injectable DataDescription dataDescription,
                                  @Injectable LabelName labelName,
                                  @Injectable Database database,
                                  @Injectable OlapTable olapTable,
                                  @Mocked GlobalStateMgr globalStateMgr) {

        String label = "label";
        long dbId = System.currentTimeMillis();
        String tableName = "table";
        String databaseName = "database";
        List<DataDescription> dataDescriptionList = Lists.newArrayList();
        dataDescriptionList.add(dataDescription);
        BrokerDesc brokerDesc = new BrokerDesc("broker0", Maps.newHashMap());

        new Expectations() {
            {
                loadStmt.getLabel();
                minTimes = 0;
                result = labelName;
                labelName.getDbName();
                minTimes = 0;
                result = databaseName;
                labelName.getLabelName();
                minTimes = 0;
                result = label;
                globalStateMgr.getLocalMetastore().getDb(databaseName);
                minTimes = 0;
                result = database;
                loadStmt.getDataDescriptions();
                minTimes = 0;
                result = dataDescriptionList;
                dataDescription.getTableName();
                minTimes = 0;
                result = tableName;
                GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(database.getFullName(), tableName);
                minTimes = 0;
                result = olapTable;
                dataDescription.getPartitionNames();
                minTimes = 0;
                result = null;
                database.getId();
                minTimes = 0;
                result = dbId;
                loadStmt.getBrokerDesc();
                minTimes = 0;
                result = brokerDesc;
                loadStmt.getEtlJobType();
                minTimes = 0;
                result = EtlJobType.BROKER;
            }
        };

        try {
            BrokerLoadJob brokerLoadJob = (BrokerLoadJob) BulkLoadJob.fromLoadStmt(loadStmt, null);
            Assertions.assertEquals(Long.valueOf(dbId), Deencapsulation.getField(brokerLoadJob, "dbId"));
            Assertions.assertEquals(label, Deencapsulation.getField(brokerLoadJob, "label"));
            Assertions.assertEquals(JobState.PENDING, Deencapsulation.getField(brokerLoadJob, "state"));
            Assertions.assertEquals(EtlJobType.BROKER, Deencapsulation.getField(brokerLoadJob, "jobType"));
        } catch (DdlException e) {
            Assertions.fail(e.getMessage());
        }

    }

    @Test
    public void testAlterLoad(@Injectable LoadStmt loadStmt,
                              @Injectable AlterLoadStmt alterLoadStmt,
                              @Injectable DataDescription dataDescription,
                              @Injectable LabelName labelName,
                              @Injectable Database database,
                              @Injectable OlapTable olapTable,
                              @Mocked GlobalStateMgr globalStateMgr) {

        String label = "label";
        long dbId = System.currentTimeMillis();
        String tableName = "table";
        String databaseName = "database";
        List<DataDescription> dataDescriptionList = Lists.newArrayList();
        dataDescriptionList.add(dataDescription);
        BrokerDesc brokerDesc = new BrokerDesc("broker0", Maps.newHashMap());
        Map<String, String> properties = new HashMap<>();
        properties.put(LoadStmt.PRIORITY, "HIGH");

        new Expectations() {
            {
                loadStmt.getLabel();
                minTimes = 0;
                result = labelName;
                labelName.getDbName();
                minTimes = 0;
                result = databaseName;
                labelName.getLabelName();
                minTimes = 0;
                result = label;
                globalStateMgr.getLocalMetastore().getDb(databaseName);
                minTimes = 0;
                result = database;
                loadStmt.getDataDescriptions();
                minTimes = 0;
                result = dataDescriptionList;
                dataDescription.getTableName();
                minTimes = 0;
                result = tableName;
                GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(database.getFullName(), tableName);
                minTimes = 0;
                result = olapTable;
                dataDescription.getPartitionNames();
                minTimes = 0;
                result = null;
                database.getId();
                minTimes = 0;
                result = dbId;
                loadStmt.getBrokerDesc();
                minTimes = 0;
                result = brokerDesc;
                loadStmt.getEtlJobType();
                minTimes = 0;
                result = EtlJobType.BROKER;
                alterLoadStmt.getAnalyzedJobProperties();
                minTimes = 0;
                result = properties;
            }
        };

        try {
            BrokerLoadJob brokerLoadJob = (BrokerLoadJob) BulkLoadJob.fromLoadStmt(loadStmt, null);
            Assertions.assertEquals(Long.valueOf(dbId), Deencapsulation.getField(brokerLoadJob, "dbId"));
            Assertions.assertEquals(label, Deencapsulation.getField(brokerLoadJob, "label"));
            Assertions.assertEquals(JobState.PENDING, Deencapsulation.getField(brokerLoadJob, "state"));
            Assertions.assertEquals(EtlJobType.BROKER, Deencapsulation.getField(brokerLoadJob, "jobType"));
            brokerLoadJob.alterJob(alterLoadStmt);
        } catch (DdlException e) {
            Assertions.fail(e.getMessage());
        }

    }

    @Test
    public void testGetTableNames(@Injectable BrokerFileGroupAggInfo fileGroupAggInfo,
                                  @Injectable BrokerFileGroup brokerFileGroup,
                                  @Mocked GlobalStateMgr globalStateMgr,
                                  @Injectable Database database,
                                  @Injectable Table table) throws MetaNotFoundException {
        List<BrokerFileGroup> brokerFileGroups = Lists.newArrayList();
        brokerFileGroups.add(brokerFileGroup);
        Map<FileGroupAggKey, List<BrokerFileGroup>> aggKeyToFileGroups = Maps.newHashMap();
        FileGroupAggKey aggKey = new FileGroupAggKey(1L, null);
        aggKeyToFileGroups.put(aggKey, brokerFileGroups);
        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        Deencapsulation.setField(brokerLoadJob, "fileGroupAggInfo", fileGroupAggInfo);
        String tableName = "table";
        new Expectations() {
            {
                fileGroupAggInfo.getAggKeyToFileGroups();
                minTimes = 0;
                result = aggKeyToFileGroups;
                fileGroupAggInfo.getAllTableIds();
                minTimes = 0;
                result = Sets.newHashSet(1L);
                globalStateMgr.getLocalMetastore().getDb(anyLong);
                minTimes = 0;
                result = database;
                GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(database.getId(), 1L);
                minTimes = 0;
                result = table;
                table.getName();
                minTimes = 0;
                result = tableName;
            }
        };

        Assertions.assertEquals(1, brokerLoadJob.getTableNamesForShow().size());
        Assertions.assertEquals(true, brokerLoadJob.getTableNamesForShow().contains(tableName));
    }

    @Test
    public void testExecuteJob(@Mocked LeaderTaskExecutor leaderTaskExecutor) throws LoadException {
        new Expectations() {
            {
                leaderTaskExecutor.submit((LeaderTask) any);
                minTimes = 0;
                result = true;
            }
        };

        GlobalStateMgr.getCurrentState().setEditLog(new EditLog(new ArrayBlockingQueue<>(100)));
        new MockUp<EditLog>() {
            @Mock
            public void logSaveNextId(long nextId, WALApplier walApplier) {
                walApplier.apply(new NextIdLog(nextId));
            }
        };

        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        brokerLoadJob.unprotectedExecuteJob();

        Map<Long, LoadTask> idToTasks = Deencapsulation.getField(brokerLoadJob, "idToTasks");
        Assertions.assertEquals(1, idToTasks.size());
    }

    @Test
    public void testRetryJobAfterAborted(@Injectable TransactionState txnState,
                                         @Injectable boolean txnOperated,
                                         @Injectable String txnStatusChangeReason,
                                         @Mocked LeaderTaskExecutor leaderTaskExecutor,
                                         @Mocked GlobalTransactionMgr globalTransactionMgr) throws LoadException,
            StarRocksException {
        // BrokerLoadJob defers beginTxn from LoadJob.unprotectedExecute() into
        // createLoadingTask (which only runs once the broker pending task resolves
        // file statuses) so the pre-split hook can sync-await without deadlocking
        // the reshard daemon. unprotectedExecuteJob() alone — the retry path —
        // therefore no longer touches GlobalTransactionMgr.beginTransaction; this
        // test actively guards that contract with times = 0 (calling
        // beginTransaction on the retry-submit path would be a regression).
        new Expectations() {
            {
                globalTransactionMgr.beginTransaction(anyLong, Lists.newArrayList(), anyString, (TUniqueId) any,
                        (TransactionState.TxnCoordinator) any,
                        (TransactionState.LoadJobSourceType) any, anyLong, anyLong, (ComputeResource) any);
                times = 0;
                leaderTaskExecutor.submit((LeaderTask) any);
                minTimes = 0;
                result = true;
            }
        };

        GlobalStateMgr.getCurrentState().setEditLog(new EditLog(new ArrayBlockingQueue<>(100)));
        new MockUp<EditLog>() {
            @Mock
            public void logSaveNextId(long nextId, WALApplier walApplier) {
                walApplier.apply(new NextIdLog(nextId));
            }

            @Mock
            public void logEndLoadJob(LoadJobFinalOperation loadJobFinalOperation) {

            }
        };

        new MockUp<LoadJob>() {
            @Mock
            public void unprotectUpdateLoadingStatus(TransactionState txnState) {

            }
        };

        // test when retry limit has reached
        BrokerLoadJob brokerLoadJob1 = new BrokerLoadJob();
        brokerLoadJob1.retryTime = 0;
        brokerLoadJob1.unprotectedExecuteJob();
        txnOperated = true;
        txnStatusChangeReason = "broker load job timeout";
        brokerLoadJob1.afterAborted(txnState, txnStatusChangeReason);
        Map<Long, LoadTask> idToTasks = Deencapsulation.getField(brokerLoadJob1, "idToTasks");
        Assertions.assertEquals(0, idToTasks.size());

        // test normal retry after timeout
        BrokerLoadJob brokerLoadJob2 = new BrokerLoadJob();
        brokerLoadJob2.retryTime = 1;
        brokerLoadJob2.unprotectedExecuteJob();
        txnOperated = true;
        txnStatusChangeReason = "broker load job timeout";
        ConnectContext context = new ConnectContext();
        context.setStartTime();
        brokerLoadJob2.setConnectContext(context);
        long createTimestamp = context.getStartTime() - 1;
        brokerLoadJob2.createTimestamp = createTimestamp;
        brokerLoadJob2.timeoutSecond = 0;
        brokerLoadJob2.failInfos = Lists.newArrayList(new TabletFailInfo(1L, 2L));
        brokerLoadJob2.afterAborted(txnState, txnStatusChangeReason);
        idToTasks = Deencapsulation.getField(brokerLoadJob2, "idToTasks");
        Assertions.assertEquals(1, idToTasks.size());
        Assertions.assertTrue(brokerLoadJob2.createTimestamp > createTimestamp);
        Assertions.assertEquals(brokerLoadJob2.createTimestamp, context.getStartTime());
        Assertions.assertTrue(brokerLoadJob2.failInfos.isEmpty());

        // test when txnOperated is false
        BrokerLoadJob brokerLoadJob3 = new BrokerLoadJob();
        brokerLoadJob3.retryTime = 1;
        brokerLoadJob3.unprotectedExecuteJob();
        txnOperated = false;
        txnStatusChangeReason = "broker load job timeout";
        brokerLoadJob3.afterAborted(txnState, txnStatusChangeReason);
        idToTasks = Deencapsulation.getField(brokerLoadJob3, "idToTasks");
        Assertions.assertEquals(1, idToTasks.size());

        // test when txn is finished
        BrokerLoadJob brokerLoadJob4 = new BrokerLoadJob();
        brokerLoadJob4.retryTime = 1;
        brokerLoadJob4.unprotectedExecuteJob();
        txnOperated = true;
        txnStatusChangeReason = "broker load job timeout";
        Deencapsulation.setField(brokerLoadJob4, "state", JobState.FINISHED);
        brokerLoadJob4.afterAborted(txnState, txnStatusChangeReason);
        idToTasks = Deencapsulation.getField(brokerLoadJob4, "idToTasks");
        Assertions.assertEquals(1, idToTasks.size());

        // test that timeout happens in loading task before the job timeout
        BrokerLoadJob brokerLoadJob5 = new BrokerLoadJob();
        new Expectations() {
            {
                brokerLoadJob5.isTimeout();
                result = false;
            }
        };
        brokerLoadJob5.retryTime = 1;
        brokerLoadJob5.unprotectedExecuteJob();
        txnOperated = true;
        txnStatusChangeReason = LoadErrorUtils.BACKEND_BRPC_TIMEOUT.keywords;
        brokerLoadJob5.afterAborted(txnState, txnStatusChangeReason);
        idToTasks = Deencapsulation.getField(brokerLoadJob5, "idToTasks");
        Assertions.assertEquals(1, idToTasks.size());

        // test parse error, should not retry
        BrokerLoadJob brokerLoadJob6 = new BrokerLoadJob();
        brokerLoadJob6.retryTime = 1;
        brokerLoadJob6.unprotectedExecuteJob();
        txnOperated = true;
        txnStatusChangeReason = "parse error, task failed";
        brokerLoadJob6.afterAborted(txnState, txnStatusChangeReason);
        Assertions.assertEquals(JobState.CANCELLED, brokerLoadJob6.getState());
        idToTasks = Deencapsulation.getField(brokerLoadJob6, "idToTasks");
        Assertions.assertEquals(0, idToTasks.size());
    }

    @Test
    public void testPendingTaskOnTaskFailedRetriesWhenRetryTimeRemains(
            @Injectable FailMsg failMsg, @Mocked LeaderTaskExecutor leaderTaskExecutor) throws LoadException {
        // BrokerLoad defaults retryTime to 3. A retryable failure of the
        // CURRENT broker pending task in the no-txn window drives
        // retryWithoutTransaction, which resubmits the pending task —
        // idToTasks therefore holds the freshly submitted pending task and
        // state stays PENDING. Sets up the precondition by calling
        // unprotectedExecuteJob() first so a real pending task with a known
        // signature is tracked in idToTasks.
        GlobalStateMgr.getCurrentState().setEditLog(new EditLog(new ArrayBlockingQueue<>(100)));
        new MockUp<EditLog>() {
            @Mock
            public void logEndLoadJob(LoadJobFinalOperation loadJobFinalOperation) {
            }
        };
        new Expectations() {
            {
                leaderTaskExecutor.submit((LeaderTask) any);
                minTimes = 0;
                result = true;
            }
        };

        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        brokerLoadJob.unprotectedExecuteJob();
        Map<Long, LoadTask> idToTasksBefore = Deencapsulation.getField(brokerLoadJob, "idToTasks");
        Assertions.assertEquals(1, idToTasksBefore.size(),
                "test precondition: a pending task must be submitted before the failure");
        long pendingTaskId = idToTasksBefore.keySet().iterator().next();

        failMsg = new FailMsg(FailMsg.CancelType.LOAD_RUN_FAIL, "load_run_fail");
        brokerLoadJob.onTaskFailed(pendingTaskId, failMsg, null);

        Map<Long, LoadTask> idToTasksAfter = Deencapsulation.getField(brokerLoadJob, "idToTasks");
        Assertions.assertEquals(1, idToTasksAfter.size(),
                "retry must resubmit a fresh BrokerLoadPendingTask");
        Assertions.assertEquals(JobState.PENDING, brokerLoadJob.getState());
    }

    @Test
    public void testPendingTaskOnTaskFailedIgnoresStaleCallback(
            @Injectable FailMsg failMsg, @Mocked LeaderTaskExecutor leaderTaskExecutor) throws LoadException {
        // A failure callback whose taskId is NOT in idToTasks (left over from a
        // prior cancelled attempt, or simply unknown) must not trigger a retry.
        // The guard rejects it before the resubmit path runs.
        new Expectations() {
            {
                leaderTaskExecutor.submit((LeaderTask) any);
                minTimes = 0;
                result = true;
            }
        };
        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        brokerLoadJob.unprotectedExecuteJob();
        Map<Long, LoadTask> idToTasksBefore = Deencapsulation.getField(brokerLoadJob, "idToTasks");
        long pendingTaskId = idToTasksBefore.keySet().iterator().next();
        long staleTaskId = pendingTaskId + 1L;  // an id not in idToTasks

        failMsg = new FailMsg(FailMsg.CancelType.LOAD_RUN_FAIL, "load_run_fail");
        brokerLoadJob.onTaskFailed(staleTaskId, failMsg, null);

        Map<Long, LoadTask> idToTasksAfter = Deencapsulation.getField(brokerLoadJob, "idToTasks");
        Assertions.assertEquals(1, idToTasksAfter.size(),
                "stale callback must not affect idToTasks");
        Assertions.assertEquals(pendingTaskId, idToTasksAfter.keySet().iterator().next(),
                "the original pending task must still be tracked");
        Assertions.assertEquals(JobState.PENDING, brokerLoadJob.getState());
    }

    @Test
    public void testPendingTaskOnTaskFailedSkipsRetryWhenJobAlreadyDone(
            @Injectable FailMsg failMsg, @Mocked LeaderTaskExecutor leaderTaskExecutor) throws LoadException {
        // Guard (a) inside retryWithoutTransaction: if the job already reached a
        // terminal state (CANCELLED / FINISHED / COMMITTED / UNKNOWN) between
        // onTaskFailed releasing its writeLock and retryWithoutTransaction taking
        // it, isTxnDone must short-circuit the retry. We exercise this by
        // pre-flipping state to CANCELLED via Deencapsulation and asserting
        // no retry submit happens (the outer onTaskFailed pre-check fires
        // on the same condition — both must agree the state stays terminal).
        GlobalStateMgr.getCurrentState().setEditLog(new EditLog(new ArrayBlockingQueue<>(100)));
        new MockUp<EditLog>() {
            @Mock
            public void logSaveNextId(long nextId, WALApplier walApplier) {
            }
        };
        new Expectations() {
            {
                leaderTaskExecutor.submit((LeaderTask) any);
                minTimes = 0;
                result = true;
            }
        };
        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        brokerLoadJob.unprotectedExecuteJob();
        Map<Long, LoadTask> idToTasksBefore = Deencapsulation.getField(brokerLoadJob, "idToTasks");
        long pendingTaskId = idToTasksBefore.keySet().iterator().next();
        Deencapsulation.setField(brokerLoadJob, "state", JobState.CANCELLED);

        failMsg = new FailMsg(FailMsg.CancelType.LOAD_RUN_FAIL, "load_run_fail");
        brokerLoadJob.onTaskFailed(pendingTaskId, failMsg, null);

        Assertions.assertEquals(JobState.CANCELLED, brokerLoadJob.getState(),
                "terminal state must not be reverted by the retry path");
    }

    @Test
    public void testPendingTaskOnTaskFailedSkipsRetryWhenTaskAlreadyFinished(
            @Injectable FailMsg failMsg, @Mocked LeaderTaskExecutor leaderTaskExecutor) throws LoadException {
        // Guard (b) inside retryWithoutTransaction: a duplicate failure
        // callback for a pending task that already succeeded (taskId in
        // finishedTaskIds) must not trigger a retry. Seed finishedTaskIds
        // with the current pending task's id and assert no resubmit happens.
        new Expectations() {
            {
                leaderTaskExecutor.submit((LeaderTask) any);
                minTimes = 0;
                result = true;
            }
        };
        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        brokerLoadJob.unprotectedExecuteJob();
        Map<Long, LoadTask> idToTasks = Deencapsulation.getField(brokerLoadJob, "idToTasks");
        long pendingTaskId = idToTasks.keySet().iterator().next();
        Set<Long> finishedTaskIds = Deencapsulation.getField(brokerLoadJob, "finishedTaskIds");
        finishedTaskIds.add(pendingTaskId);

        failMsg = new FailMsg(FailMsg.CancelType.LOAD_RUN_FAIL, "load_run_fail");
        brokerLoadJob.onTaskFailed(pendingTaskId, failMsg, null);

        Assertions.assertEquals(1, idToTasks.size(),
                "duplicate-failure callback must not resubmit a fresh pending task");
        Assertions.assertEquals(pendingTaskId, idToTasks.keySet().iterator().next(),
                "the original pending task must still be tracked");
        Assertions.assertEquals(JobState.PENDING, brokerLoadJob.getState());
    }

    @Test
    public void testPendingTaskOnTaskFailedSkipsRetryWhenTransactionConcurrentlyBegun(
            @Mocked LeaderTaskExecutor leaderTaskExecutor) throws LoadException {
        // Guard (d) inside retryWithoutTransaction: if beginTxn ran in the
        // window between releasing the outer onTaskFailed write lock and
        // acquiring this one, the normal abort path now handles failures —
        // no-txn retry must skip rather than double-drive the retry.
        //
        // Exercise the guard precisely: keep transactionId == 0 going into
        // onTaskFailed (so the OUTER hasBegunTransaction check at the top of
        // BulkLoadJob.onTaskFailed dispatches to retryWithoutTransaction),
        // then MockUp LoadJob.writeLock to flip transactionId non-zero
        // exactly when retryWithoutTransaction acquires the lock — i.e. the
        // race window. The guard inside the locked region must observe the
        // begun transaction and return without resubmitting.
        // Exactly one submit is expected: the initial pending-task submit from
        // unprotectedExecuteJob below. If guard 4 fails to fire, the retry path
        // would resubmit a second pending task, breaking this expectation.
        new Expectations() {
            {
                leaderTaskExecutor.submit((LeaderTask) any);
                times = 1;
                result = true;
            }
        };
        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        brokerLoadJob.unprotectedExecuteJob();
        Map<Long, LoadTask> idToTasks = Deencapsulation.getField(brokerLoadJob, "idToTasks");
        long pendingTaskId = idToTasks.keySet().iterator().next();

        // The outer onTaskFailed in BulkLoadJob acquires writeLock first; that
        // call must not flip the field (transactionId stays 0 so the OUTER
        // hasBegunTransaction check routes to retryWithoutTransaction). The
        // SECOND writeLock acquisition (inside retryWithoutTransaction) is the
        // race-window: flip transactionId there so the guard fires.
        AtomicInteger writeLockCalls = new AtomicInteger(0);
        new MockUp<LoadJob>() {
            @Mock
            public void writeLock(Invocation invocation) {
                if (writeLockCalls.incrementAndGet() == 2) {
                    Deencapsulation.setField(brokerLoadJob, "transactionId", 9876L);
                }
                invocation.proceed();
            }
        };

        FailMsg failMsg = new FailMsg(FailMsg.CancelType.LOAD_RUN_FAIL, "load_run_fail");
        brokerLoadJob.onTaskFailed(pendingTaskId, failMsg, null);

        Assertions.assertEquals(2, writeLockCalls.get(),
                "guard 4 lives inside retryWithoutTransaction's writeLock — the test must "
                        + "drive both the outer onTaskFailed lock and the inner retryWithoutTransaction lock");
        Assertions.assertEquals(9876L, (long) Deencapsulation.getField(brokerLoadJob, "transactionId"),
                "MockUp must have flipped transactionId on the second writeLock — otherwise guard 4 "
                        + "would observe transactionId == 0 and incorrectly proceed with the no-txn retry");
        Assertions.assertTrue(brokerLoadJob.hasBegunTransaction(),
                "with transactionId == 9876L, hasBegunTransaction() must return true so guard 4 fires");
        Assertions.assertEquals(1, idToTasks.size(),
                "no-txn retry must NOT fire when transaction was concurrently begun");
        Assertions.assertEquals(pendingTaskId, idToTasks.keySet().iterator().next());
        Assertions.assertEquals(JobState.PENDING, brokerLoadJob.getState(),
                "guard 4 returns without changing state — abort flow handles it from here");
    }

    @Test
    public void testBeginTransactionSkipsBeginTxnWhenStateNoLongerPending(
            @Mocked GlobalTransactionMgr globalTransactionMgr) throws Exception {
        // Race-guard inside beginTransaction(): if state moved out of PENDING
        // while the caller was running the pre-split hook (e.g. concurrent
        // processTimeout / user cancel set state to CANCELLED), the helper
        // must NOT open a transaction — opening one at that point would leak
        // it because the GTM callback was already deregistered. Verify by
        // pre-flipping state to CANCELLED via Deencapsulation; assert
        // beginTransaction returns 0 AND GTM.beginTransaction was never
        // called.
        new Expectations() {
            {
                globalTransactionMgr.beginTransaction(anyLong, (List<Long>) any, anyString, (TUniqueId) any,
                        (TransactionState.TxnCoordinator) any,
                        (TransactionState.LoadJobSourceType) any, anyLong, anyLong, (ComputeResource) any);
                times = 0;
            }
        };
        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        Deencapsulation.setField(brokerLoadJob, "state", JobState.CANCELLED);

        long txnId = Deencapsulation.invoke(brokerLoadJob, "beginTransaction", 1L);
        Assertions.assertEquals(0L, txnId, "non-PENDING state must short-circuit beginTransaction");
        Assertions.assertEquals(JobState.CANCELLED, brokerLoadJob.getState(),
                "the helper must not flip state when it short-circuits");
        Assertions.assertFalse(brokerLoadJob.hasBegunTransaction(),
                "the helper must not allocate T_load when it short-circuits");
    }

    @Test
    public void testBeginTransactionCancelsJobWhenBeginTxnThrows(
            @Mocked GlobalTransactionMgr globalTransactionMgr, @Injectable LoadTask pendingTask) throws Exception {
        // Failure path: beginTxn delegates to GTM.beginTransaction. When the
        // GTM rejects the load (label collision / quota / etc.) the helper
        // must cancel the job via unprotectedExecuteCancel and return 0.
        // Verify by stubbing GTM to throw and asserting state moves to
        // CANCELLED.
        GlobalStateMgr.getCurrentState().setEditLog(new EditLog(new ArrayBlockingQueue<>(100)));
        new MockUp<EditLog>() {
            @Mock
            public void logEndLoadJob(LoadJobFinalOperation loadJobFinalOperation, WALApplier walApplier) {
                walApplier.apply(loadJobFinalOperation);
            }
        };
        new Expectations() {
            {
                globalTransactionMgr.beginTransaction(anyLong, (List<Long>) any, anyString, (TUniqueId) any,
                        (TransactionState.TxnCoordinator) any,
                        (TransactionState.LoadJobSourceType) any, anyLong, anyLong, (ComputeResource) any);
                result = new LabelAlreadyUsedException("synthetic label collision");
            }
        };
        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        Map<Long, LoadTask> idToTasks = Deencapsulation.getField(brokerLoadJob, "idToTasks");
        idToTasks.put(1L, pendingTask);
        // State stays PENDING and pending task 1 is registered — the helper reaches beginTxn and the throw routes
        // to the catch.
        long txnId = Deencapsulation.invoke(brokerLoadJob, "beginTransaction", 1L);
        Assertions.assertEquals(0L, txnId, "GTM-rejected beginTxn must return 0");
        Assertions.assertEquals(JobState.CANCELLED, brokerLoadJob.getState(),
                "GTM-rejected beginTxn must cancel the job via unprotectedExecuteCancel");
    }

    @Test
    public void testCreateLoadingTaskCarriesProfileThroughEmptyInput(
            @Mocked GlobalTransactionMgr globalTransactionMgr,
            @Mocked Locker locker,
            @Injectable Database db,
            @Injectable BrokerPendingTaskAttachment attachment,
            @Injectable LoadTask pendingTask) throws Exception {
        new Expectations() {
            {
                db.getId();
                result = 100L;
                minTimes = 0;
                attachment.getTaskId();
                result = 1L;
                minTimes = 0;
                globalTransactionMgr.beginTransaction(anyLong, (List<Long>) any, anyString, (TUniqueId) any,
                        (TransactionState.TxnCoordinator) any,
                        (TransactionState.LoadJobSourceType) any, anyLong, anyLong, (ComputeResource) any);
                result = 200L;
            }
        };

        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        brokerLoadJob.setConnectContext(Mockito.mock(ConnectContext.class));
        Deencapsulation.setField(brokerLoadJob, "dbId", 100L);
        Deencapsulation.setField(brokerLoadJob, "label", "profile-carry-through");
        Map<Long, LoadTask> idToTasks = Deencapsulation.getField(brokerLoadJob, "idToTasks");
        idToTasks.put(1L, pendingTask);
        holdLeaderLease(() -> true);

        Deencapsulation.invoke(brokerLoadJob, "createLoadingTask", db, attachment);

        Assertions.assertEquals(JobState.LOADING, brokerLoadJob.getState());
        Assertions.assertNotNull(Deencapsulation.getField(brokerLoadJob, "preSplitProfile"));
        List<LoadLoadingTask> loadingTasks = Deencapsulation.getField(brokerLoadJob, "newLoadingTasks");
        Assertions.assertTrue(loadingTasks.isEmpty());
    }

    @Test
    public void testEnsureConnectContextRebuildsFromPersistedSessionVarsOnFailover(
            @Mocked ConnectContext mockContext) throws Exception {
        // FE-failover happy path: context is null and sessionVariables carries the
        // persisted qualifiedUser + userIdentity. ensureConnectContext must rebuild a
        // ConnectContext wired with db / user / identity / roleIds AND the load's
        // persisted warehouse + compute resource. The warehouse restore is the Codex
        // P2 fix: the multi-partition pre-split path's submitForPartitionsCombined →
        // addPartitions reads ctx.getCurrentComputeResource(), so a non-default
        // warehouse must survive the rebuild or partitions get pre-created on the
        // default warehouse. @Mocked ConnectContext lets us verify the setters
        // without standing up a WarehouseMgr (setCurrentWarehouseId resolves a real
        // warehouse otherwise).
        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        Deencapsulation.setField(brokerLoadJob, "context", null);
        Deencapsulation.setField(brokerLoadJob, "warehouseId", 9999L);
        ComputeResource persistedResource = Mockito.mock(ComputeResource.class);
        Deencapsulation.setField(brokerLoadJob, "computeResource", persistedResource);
        Map<String, String> sessionVariables = Deencapsulation.getField(brokerLoadJob, "sessionVariables");
        sessionVariables.put(BulkLoadJob.CURRENT_QUALIFIED_USER_KEY, "test_user");
        sessionVariables.put(BulkLoadJob.CURRENT_USER_IDENT_KEY, "'test_user'@'%'");
        Database db = Mockito.mock(Database.class);
        Mockito.when(db.getFullName()).thenReturn("test_db");

        Deencapsulation.invoke(brokerLoadJob, "ensureConnectContext", db);

        Assertions.assertNotNull(Deencapsulation.getField(brokerLoadJob, "context"),
                "ensureConnectContext must instantiate a new ConnectContext");
        new Verifications() {
            {
                mockContext.setQualifiedUser("test_user");
                times = 1;
                // Codex P2: the load's persisted warehouse + compute resource are
                // restored so the pre-split hook acts on the load's warehouse.
                mockContext.setCurrentWarehouseId(9999L);
                times = 1;
                mockContext.setCurrentComputeResource(persistedResource);
                times = 1;
            }
        };
    }

    @Test
    public void testEnsureConnectContextThrowsWhenUserMissing() throws Exception {
        // ensureConnectContext rebuilds the ConnectContext from persisted
        // sessionVariables on FE-failover. When CURRENT_QUALIFIED_USER_KEY is
        // missing, it must throw DdlException rather than silently producing a
        // context with no auth. The error branch returns before touching the
        // Database argument's accessors — a bare unstubbed mock is sufficient.
        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        Map<String, String> sessionVariables = Deencapsulation.getField(brokerLoadJob, "sessionVariables");
        sessionVariables.remove(BulkLoadJob.CURRENT_QUALIFIED_USER_KEY);

        DdlException thrown = Assertions.assertThrows(DdlException.class,
                () -> Deencapsulation.invoke(brokerLoadJob, "ensureConnectContext",
                        Mockito.mock(Database.class)));
        Assertions.assertTrue(thrown.getMessage().contains("user is null"),
                "ensureConnectContext must error explicitly when user is missing");
    }

    @Test
    public void testPendingTaskOnTaskFailedCancelsWhenRetryExhausted(
            @Injectable long taskId, @Injectable FailMsg failMsg, @Injectable LoadTask task) {
        // retryTime == 0 makes isRetryable false → non-retryable → cancel.
        // No tasks remain after the cancel-and-clear path. This branch fires
        // before the no-txn staleness check, so the test doesn't need to set
        // up a tracked pending task.
        GlobalStateMgr.getCurrentState().setEditLog(new EditLog(new ArrayBlockingQueue<>(100)));
        new MockUp<EditLog>() {
            @Mock
            public void logEndLoadJob(LoadJobFinalOperation loadJobFinalOperation, WALApplier walApplier) {
                walApplier.apply(loadJobFinalOperation);
            }
        };

        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        brokerLoadJob.retryTime = 0;
        registerTask(brokerLoadJob, taskId, task);
        failMsg = new FailMsg(FailMsg.CancelType.LOAD_RUN_FAIL, "load_run_fail");
        brokerLoadJob.onTaskFailed(taskId, failMsg, null);

        Map<Long, LoadTask> idToTasks = Deencapsulation.getField(brokerLoadJob, "idToTasks");
        Assertions.assertEquals(0, idToTasks.size());
        Assertions.assertEquals(JobState.CANCELLED, brokerLoadJob.getState());
    }

    @Test
    public void testTaskFailedUserCancelType(@Injectable long taskId, @Injectable FailMsg failMsg,
                                             @Injectable LoadTask task) {
        GlobalStateMgr.getCurrentState().setEditLog(new EditLog(new ArrayBlockingQueue<>(100)));
        new MockUp<EditLog>() {
            @Mock
            public void logEndLoadJob(LoadJobFinalOperation loadJobFinalOperation, WALApplier walApplier) {
                walApplier.apply(loadJobFinalOperation);
            }
        };

        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        registerTask(brokerLoadJob, taskId, task);
        failMsg = new FailMsg(FailMsg.CancelType.USER_CANCEL, "Failed to allocate resource to query: pending timeout");
        brokerLoadJob.onTaskFailed(taskId, failMsg, null);

        Map<Long, LoadTask> idToTasks = Deencapsulation.getField(brokerLoadJob, "idToTasks");
        Assertions.assertEquals(0, idToTasks.size());
    }

    @Test
    public void testTaskAbortTransactionOnTimeoutFailure(@Mocked GlobalTransactionMgr globalTransactionMgr,
            @Injectable long taskId, @Injectable FailMsg failMsg, @Injectable LoadTask task) throws StarRocksException {
        // BulkLoadJob.onTaskFailed now guards abortTransaction with transactionId != 0
        // because BrokerLoadJob defers beginTxn until after the pre-split hook
        // returns. With a non-zero transactionId set, the abort path is exercised
        // as before.
        List<TabletFailInfo> failInfos = Lists.newArrayList(new TabletFailInfo(1L, 2L));
        new Expectations() {
            {
                globalTransactionMgr.abortTransaction(anyLong, anyLong, anyString, failInfos);
                times = 1;
            }
        };

        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        Deencapsulation.setField(brokerLoadJob, "transactionId", 9001L);
        registerTask(brokerLoadJob, taskId, task);
        failMsg = new FailMsg(FailMsg.CancelType.UNKNOWN, "[E1008]Reached timeout=7200000ms @127.0.0.1:8060");
        brokerLoadJob.onTaskFailed(taskId, failMsg, new BrokerLoadingTaskAttachment(brokerLoadJob.getId(), failInfos));

        new Expectations() {
            {
                globalTransactionMgr.abortTransaction(anyLong, anyLong, anyString, Lists.newArrayList());
                times = 1;
                result = new StarRocksException("Artificial exception");
            }
        };

        try {
            BrokerLoadJob brokerLoadJob1 = new BrokerLoadJob();
            Deencapsulation.setField(brokerLoadJob1, "transactionId", 9002L);
            registerTask(brokerLoadJob1, taskId, task);
            failMsg = new FailMsg(FailMsg.CancelType.UNKNOWN, "[E1008]Reached timeout=7200000ms @127.0.0.1:8060");
            brokerLoadJob1.onTaskFailed(taskId, failMsg, null);
        } catch (Exception e) {
            Assertions.fail("should not throw exception");
        }
    }

    @Test
    public void testTaskAbortTransactionSkippedWhenTxnNotBegun(@Mocked GlobalTransactionMgr globalTransactionMgr,
            @Injectable long taskId, @Injectable FailMsg failMsg, @Injectable LoadTask task) throws StarRocksException {
        // After the BrokerLoadJob lifecycle reorder, the broker pending task can
        // fail BEFORE BrokerLoadJob begins its load transaction (the pre-split hook
        // runs between the two). BulkLoadJob.onTaskFailed must NOT call
        // abortTransaction with transactionId == 0 — there is no GTM record to abort
        // and the no-op-with-exception that GTM used to throw is just noise.
        List<TabletFailInfo> failInfos = Lists.newArrayList(new TabletFailInfo(1L, 2L));
        new Expectations() {
            {
                globalTransactionMgr.abortTransaction(anyLong, anyLong, anyString, (List<TabletFailInfo>) any);
                times = 0;
            }
        };

        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        registerTask(brokerLoadJob, taskId, task);
        // transactionId is 0 by default — the load was cancelled before beginTxn.
        FailMsg msg = new FailMsg(FailMsg.CancelType.UNKNOWN, "broker pending task failed before transaction was begun");
        Assertions.assertDoesNotThrow(() -> brokerLoadJob.onTaskFailed(
                taskId, msg, new BrokerLoadingTaskAttachment(brokerLoadJob.getId(), failInfos)));
    }

    @Test
    public void testPendingTaskOnFinishedWithJobCancelled(@Injectable BrokerPendingTaskAttachment attachment) {
        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        Deencapsulation.setField(brokerLoadJob, "state", JobState.CANCELLED);
        brokerLoadJob.onTaskFinished(attachment);

        Set<Long> finishedTaskIds = Deencapsulation.getField(brokerLoadJob, "finishedTaskIds");
        Assertions.assertEquals(0, finishedTaskIds.size());
    }

    @Test
    public void testPendingTaskOnFinishedWithDuplicated(@Injectable BrokerPendingTaskAttachment attachment) {
        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        Deencapsulation.setField(brokerLoadJob, "state", JobState.LOADING);
        Set<Long> finishedTaskIds = Sets.newHashSet();
        long taskId = 1L;
        finishedTaskIds.add(taskId);
        Deencapsulation.setField(brokerLoadJob, "finishedTaskIds", finishedTaskIds);
        new Expectations() {
            {
                attachment.getTaskId();
                minTimes = 0;
                result = taskId;
            }
        };

        brokerLoadJob.onTaskFinished(attachment);
        Map<Long, LoadTask> idToTasks = Deencapsulation.getField(brokerLoadJob, "idToTasks");
        Assertions.assertEquals(0, idToTasks.size());
    }

    @Test
    public void testLoadingTaskOnFinishedWithUnfinishedTask(@Injectable BrokerLoadingTaskAttachment attachment,
                                                            @Injectable LoadTask loadTask1,
                                                            @Injectable LoadTask loadTask2) {
        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        Deencapsulation.setField(brokerLoadJob, "state", JobState.LOADING);
        Map<Long, LoadTask> idToTasks = Maps.newHashMap();
        idToTasks.put(1L, loadTask1);
        idToTasks.put(2L, loadTask2);
        Deencapsulation.setField(brokerLoadJob, "idToTasks", idToTasks);
        new Expectations() {
            {
                attachment.getCounter(BrokerLoadJob.DPP_NORMAL_ALL);
                minTimes = 0;
                result = 10;
                attachment.getCounter(BrokerLoadJob.DPP_ABNORMAL_ALL);
                minTimes = 0;
                result = 1;
                attachment.getTaskId();
                minTimes = 0;
                result = 1L;
            }
        };

        brokerLoadJob.onTaskFinished(attachment);
        Set<Long> finishedTaskIds = Deencapsulation.getField(brokerLoadJob, "finishedTaskIds");
        Assertions.assertEquals(1, finishedTaskIds.size());
        EtlStatus loadingStatus = Deencapsulation.getField(brokerLoadJob, "loadingStatus");
        Assertions.assertEquals("10", loadingStatus.getCounters().get(BrokerLoadJob.DPP_NORMAL_ALL));
        Assertions.assertEquals("1", loadingStatus.getCounters().get(BrokerLoadJob.DPP_ABNORMAL_ALL));
        int progress = Deencapsulation.getField(brokerLoadJob, "progress");
        Assertions.assertEquals(50, progress);
    }

    @Test
    public void testLoadingTaskOnFinishedIgnoresTaskOfPreviousAttempt(
            @Injectable BrokerLoadingTaskAttachment staleAttachment,
            @Injectable LoadTask pendingTask,
            @Injectable LoadTask loadingTask,
            @Mocked GlobalTransactionMgr globalTransactionMgr) throws StarRocksException {
        // The retried attempt has finished its pending task (1) and still waits for its loading task (2).
        // A loading task of the aborted attempt (99) reports afterwards with the old transaction's commit
        // infos. It must not count toward the retried attempt, or the job commits before task 2 writes.
        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        Deencapsulation.setField(brokerLoadJob, "state", JobState.LOADING);
        Map<Long, LoadTask> idToTasks = Maps.newHashMap();
        idToTasks.put(1L, pendingTask);
        idToTasks.put(2L, loadingTask);
        Deencapsulation.setField(brokerLoadJob, "idToTasks", idToTasks);
        Set<Long> finishedTaskIds = Sets.newHashSet(1L);
        Deencapsulation.setField(brokerLoadJob, "finishedTaskIds", finishedTaskIds);
        new Expectations() {
            {
                staleAttachment.getTaskId();
                minTimes = 0;
                result = 99L;
                staleAttachment.getCounter(BrokerLoadJob.DPP_NORMAL_ALL);
                minTimes = 0;
                result = 10;
                staleAttachment.getCommitInfoList();
                minTimes = 0;
                result = Lists.newArrayList(new TabletCommitInfo(10L, 20L));
            }
        };

        brokerLoadJob.onTaskFinished(staleAttachment);

        Assertions.assertEquals(Sets.newHashSet(1L), finishedTaskIds);
        List<TabletCommitInfo> commitInfos = Deencapsulation.getField(brokerLoadJob, "commitInfos");
        Assertions.assertTrue(commitInfos.isEmpty());
        EtlStatus loadingStatus = Deencapsulation.getField(brokerLoadJob, "loadingStatus");
        Assertions.assertNull(loadingStatus.getCounters().get(BrokerLoadJob.DPP_NORMAL_ALL));
        Assertions.assertEquals(JobState.LOADING, Deencapsulation.getField(brokerLoadJob, "state"));
        new Verifications() {
            {
                globalTransactionMgr.commitTransaction(anyLong, anyLong, (List<TabletCommitInfo>) any,
                        (List<TabletFailInfo>) any, (TxnCommitAttachment) any);
                times = 0;
            }
        };
    }

    @Test
    public void testLoadingTaskOnFinishedWithErrorNum(@Injectable BrokerLoadingTaskAttachment attachment1,
                                                      @Injectable BrokerLoadingTaskAttachment attachment2,
                                                      @Injectable LoadTask loadTask1,
                                                      @Injectable LoadTask loadTask2,
                                                      @Mocked EditLog editLog,
                                                      @Mocked GlobalStateMgr globalStateMgr) {
        new FakeEditLog();
        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        Deencapsulation.setField(brokerLoadJob, "state", JobState.LOADING);
        Map<Long, LoadTask> idToTasks = Maps.newHashMap();
        idToTasks.put(1L, loadTask1);
        idToTasks.put(2L, loadTask2);
        Deencapsulation.setField(brokerLoadJob, "idToTasks", idToTasks);
        new Expectations() {
            {
                globalStateMgr.getEditLog();
                minTimes = 0;
                result = editLog;
                attachment1.getCounter(BrokerLoadJob.DPP_NORMAL_ALL);
                minTimes = 0;
                result = 10;
                attachment2.getCounter(BrokerLoadJob.DPP_NORMAL_ALL);
                minTimes = 0;
                result = 20;
                attachment1.getCounter(BrokerLoadJob.DPP_ABNORMAL_ALL);
                minTimes = 0;
                result = 1;
                attachment2.getCounter(BrokerLoadJob.DPP_ABNORMAL_ALL);
                minTimes = 0;
                result = 2;
                attachment1.getTaskId();
                minTimes = 0;
                result = 1L;
                attachment2.getTaskId();
                minTimes = 0;
                result = 2L;
            }
        };

        brokerLoadJob.onTaskFinished(attachment1);
        brokerLoadJob.onTaskFinished(attachment2);
        Set<Long> finishedTaskIds = Deencapsulation.getField(brokerLoadJob, "finishedTaskIds");
        Assertions.assertEquals(2, finishedTaskIds.size());
        EtlStatus loadingStatus = Deencapsulation.getField(brokerLoadJob, "loadingStatus");
        Assertions.assertEquals("30", loadingStatus.getCounters().get(BrokerLoadJob.DPP_NORMAL_ALL));
        Assertions.assertEquals("3", loadingStatus.getCounters().get(BrokerLoadJob.DPP_ABNORMAL_ALL));
        int progress = Deencapsulation.getField(brokerLoadJob, "progress");
        Assertions.assertEquals(99, progress);
        Assertions.assertEquals(JobState.CANCELLED, Deencapsulation.getField(brokerLoadJob, "state"));
    }

    @Test
    public void testLoadingTaskOnFinished(@Injectable BrokerLoadingTaskAttachment attachment1,
                                          @Injectable LoadTask loadTask1,
                                          @Mocked GlobalStateMgr globalStateMgr,
                                          @Injectable Database database) {
        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        Deencapsulation.setField(brokerLoadJob, "state", JobState.LOADING);
        Map<Long, LoadTask> idToTasks = Maps.newHashMap();
        idToTasks.put(1L, loadTask1);
        Deencapsulation.setField(brokerLoadJob, "idToTasks", idToTasks);
        new Expectations() {
            {
                attachment1.getCounter(BrokerLoadJob.DPP_NORMAL_ALL);
                minTimes = 0;
                result = 10;
                attachment1.getCounter(BrokerLoadJob.DPP_ABNORMAL_ALL);
                minTimes = 0;
                result = 0;
                attachment1.getTaskId();
                minTimes = 0;
                result = 1L;
                globalStateMgr.getLocalMetastore().getDb(anyLong);
                minTimes = 0;
                result = database;
            }
        };

        brokerLoadJob.onTaskFinished(attachment1);
        Set<Long> finishedTaskIds = Deencapsulation.getField(brokerLoadJob, "finishedTaskIds");
        Assertions.assertEquals(1, finishedTaskIds.size());
        EtlStatus loadingStatus = Deencapsulation.getField(brokerLoadJob, "loadingStatus");
        Assertions.assertEquals("10", loadingStatus.getCounters().get(BrokerLoadJob.DPP_NORMAL_ALL));
        Assertions.assertEquals("0", loadingStatus.getCounters().get(BrokerLoadJob.DPP_ABNORMAL_ALL));
        int progress = Deencapsulation.getField(brokerLoadJob, "progress");
        Assertions.assertEquals(99, progress);
    }

    @Test
    public void testLoadingTaskOnFinishedPartialUpdate(@Injectable BrokerPendingTaskAttachment attachment1,
                                          @Injectable LoadTask loadTask1,
                                          @Mocked GlobalStateMgr globalStateMgr,
                                          @Injectable Database database) throws DdlException {
        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        Map<String, String> properties = Maps.newHashMap();
        properties.put(LoadStmt.PARTIAL_UPDATE_MODE, "column");
        properties.put(LoadStmt.MERGE_CONDITION, "v1");
        brokerLoadJob.setJobProperties(properties);
        registerTask(brokerLoadJob, attachment1.getTaskId(), loadTask1);
        brokerLoadJob.onTaskFinished(attachment1);
    }

    @Test
    public void testExecuteReplayOnAborted(@Injectable TransactionState txnState,
                                           @Injectable LoadJobFinalOperation attachment,
                                           @Injectable EtlStatus etlStatus) {
        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        new Expectations() {
            {
                txnState.getTxnCommitAttachment();
                minTimes = 0;
                result = attachment;
                attachment.getLoadingStatus();
                minTimes = 0;
                result = etlStatus;
                attachment.getProgress();
                minTimes = 0;
                result = 99;
                attachment.getFinishTimestamp();
                minTimes = 0;
                result = 1;
                attachment.getJobState();
                minTimes = 0;
                result = JobState.CANCELLED;
            }
        };
        brokerLoadJob.replayTxnAttachment(txnState);
        Assertions.assertEquals(99, (int) Deencapsulation.getField(brokerLoadJob, "progress"));
        Assertions.assertEquals(1, brokerLoadJob.getFinishTimestamp());
        Assertions.assertEquals(JobState.CANCELLED, brokerLoadJob.getState());
    }

    @Test
    public void testReplayOnAbortedAfterFailure(@Injectable TransactionState txnState,
                                                @Injectable LoadJobFinalOperation attachment,
                                                @Injectable FailMsg failMsg) {
        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        brokerLoadJob.setId(1);
        GlobalTransactionMgr globalTxnMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
        globalTxnMgr.getCallbackFactory().addCallback(brokerLoadJob);

        // 1. The job will be keep when the failure is timeout
        new Expectations() {
            {
                txnState.getTxnCommitAttachment();
                minTimes = 0;
                result = attachment;
                txnState.getReason();
                minTimes = 0;
                result = "load timeout";
            }
        };

        brokerLoadJob.replayOnAborted(txnState);
        TxnStateChangeCallback callback = globalTxnMgr.getCallbackFactory().getCallback(1);
        Assertions.assertNotNull(callback);

        // 2. The job will be discard when parse error
        new Expectations() {
            {
                txnState.getTxnCommitAttachment();
                minTimes = 0;
                result = attachment;
                txnState.getReason();
                minTimes = 0;
                result = "parse error";
            }
        };
        brokerLoadJob.replayOnAborted(txnState);
        callback = globalTxnMgr.getCallbackFactory().getCallback(1);
        Assertions.assertNull(callback);
    }

    @Test
    public void testExecuteReplayOnVisible(@Injectable TransactionState txnState,
                                           @Injectable LoadJobFinalOperation attachment,
                                           @Injectable EtlStatus etlStatus) {
        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        new Expectations() {
            {
                txnState.getTxnCommitAttachment();
                minTimes = 0;
                result = attachment;
                attachment.getLoadingStatus();
                minTimes = 0;
                result = etlStatus;
                attachment.getProgress();
                minTimes = 0;
                result = 99;
                attachment.getFinishTimestamp();
                minTimes = 0;
                result = 1;
                attachment.getJobState();
                minTimes = 0;
                result = JobState.LOADING;
            }
        };
        brokerLoadJob.replayTxnAttachment(txnState);
        Assertions.assertEquals(99, (int) Deencapsulation.getField(brokerLoadJob, "progress"));
        Assertions.assertEquals(1, brokerLoadJob.getFinishTimestamp());
        Assertions.assertEquals(JobState.LOADING, brokerLoadJob.getState());
    }

    /**
     * Move {@code job} to the next attempt as a retry does while an earlier commit call waits: transaction 200 with
     * loading tasks 4 and 5, of which only task 4 has finished.
     */
    private static void startNextAttempt(BrokerLoadJob job, LoadTask pendingTask, LoadLoadingTask task4,
                                         LoadLoadingTask task5) {
        Deencapsulation.setField(job, "transactionId", 200L);
        Map<Long, LoadTask> next = Maps.newHashMap();
        next.put(3L, pendingTask);
        next.put(4L, task4);
        next.put(5L, task5);
        Deencapsulation.setField(job, "idToTasks", next);
        Deencapsulation.setField(job, "finishedTaskIds", Sets.newHashSet(3L, 4L));
        List<TabletCommitInfo> commitInfos = Deencapsulation.getField(job, "commitInfos");
        commitInfos.clear();
        commitInfos.add(new TabletCommitInfo(40L, 1L));
    }

    @Test
    public void testThrottledCommitDoesNotCommitTheNextAttempt(@Injectable BrokerLoadingTaskAttachment attachment,
                                                               @Injectable LoadTask pendingTask,
                                                               @Injectable LoadLoadingTask loadingTask,
                                                               @Injectable LoadTask nextPendingTask,
                                                               @Injectable LoadLoadingTask nextTask4,
                                                               @Injectable LoadLoadingTask nextTask5,
                                                               @Mocked GlobalStateMgr globalStateMgr,
                                                               @Injectable Database database,
                                                               @Mocked GlobalTransactionMgr transactionMgr)
            throws StarRocksException {
        // The last loading task of transaction 100 finishes and its commit is throttled. While it waits, the
        // transaction is aborted and the job retries with transaction 200, which has finished only one of its two
        // loading tasks. The waiting callback must not commit transaction 200 with that one task's commit infos.
        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        Deencapsulation.setField(brokerLoadJob, "state", JobState.LOADING);
        Deencapsulation.setField(brokerLoadJob, "transactionId", 100L);
        Map<Long, LoadTask> idToTasks = Maps.newHashMap();
        idToTasks.put(1L, pendingTask);
        idToTasks.put(2L, loadingTask);
        Deencapsulation.setField(brokerLoadJob, "idToTasks", idToTasks);
        Deencapsulation.setField(brokerLoadJob, "finishedTaskIds", Sets.newHashSet(1L));
        List<Long> committedTxnIds = Lists.newArrayList();
        new Expectations() {
            {
                attachment.getTaskId();
                minTimes = 0;
                result = 2L;
                attachment.getCommitInfoList();
                minTimes = 0;
                result = Lists.newArrayList(new TabletCommitInfo(20L, 1L));
                attachment.getCounter(BrokerLoadJob.DPP_NORMAL_ALL);
                minTimes = 0;
                result = 10;
                attachment.getCounter(BrokerLoadJob.DPP_ABNORMAL_ALL);
                minTimes = 0;
                result = 0;
                globalStateMgr.getLocalMetastore().getDb(anyLong);
                minTimes = 0;
                result = database;
                globalStateMgr.getCurrentState().getGlobalTransactionMgr();
                minTimes = 0;
                result = transactionMgr;
                transactionMgr.commitTransaction(anyLong, anyLong, (List<TabletCommitInfo>) any,
                        (List<TabletFailInfo>) any, (TxnCommitAttachment) any);
                minTimes = 0;
                result = new Delegate<VisibleStateWaiter>() {
                    VisibleStateWaiter commitTransaction(long dbId, long txnId, List<TabletCommitInfo> infos,
                                                         List<TabletFailInfo> fails, TxnCommitAttachment txnAttachment)
                            throws StarRocksException {
                        committedTxnIds.add(txnId);
                        if (committedTxnIds.size() == 1) {
                            startNextAttempt(brokerLoadJob, nextPendingTask, nextTask4, nextTask5);
                            throw new CommitRateExceededException(txnId, System.currentTimeMillis());
                        }
                        return null;
                    }
                };
            }
        };

        brokerLoadJob.onTaskFinished(attachment);

        Assertions.assertEquals(Lists.newArrayList(100L), committedTxnIds,
                "the throttled callback of transaction 100 committed another transaction after the retry");
        Assertions.assertEquals(JobState.LOADING, Deencapsulation.getField(brokerLoadJob, "state"));
    }

    @Test
    public void testCommitFailureOfPreviousAttemptDoesNotCancelJob(@Injectable BrokerLoadingTaskAttachment attachment,
                                                                   @Injectable LoadTask pendingTask,
                                                                   @Injectable LoadLoadingTask loadingTask,
                                                                   @Injectable LoadTask nextPendingTask,
                                                                   @Injectable LoadLoadingTask nextTask4,
                                                                   @Injectable LoadLoadingTask nextTask5,
                                                                   @Mocked GlobalStateMgr globalStateMgr,
                                                                   @Injectable Database database,
                                                                   @Mocked GlobalTransactionMgr transactionMgr)
            throws StarRocksException {
        // Same as above, but the commit of transaction 100 fails after the job moved on to transaction 200.
        // The failure belongs to the aborted attempt and must not cancel the job that is running transaction 200.
        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        Deencapsulation.setField(brokerLoadJob, "state", JobState.LOADING);
        Deencapsulation.setField(brokerLoadJob, "transactionId", 100L);
        Map<Long, LoadTask> idToTasks = Maps.newHashMap();
        idToTasks.put(1L, pendingTask);
        idToTasks.put(2L, loadingTask);
        Deencapsulation.setField(brokerLoadJob, "idToTasks", idToTasks);
        Deencapsulation.setField(brokerLoadJob, "finishedTaskIds", Sets.newHashSet(1L));
        new Expectations() {
            {
                attachment.getTaskId();
                minTimes = 0;
                result = 2L;
                attachment.getCounter(BrokerLoadJob.DPP_NORMAL_ALL);
                minTimes = 0;
                result = 10;
                attachment.getCounter(BrokerLoadJob.DPP_ABNORMAL_ALL);
                minTimes = 0;
                result = 0;
                globalStateMgr.getLocalMetastore().getDb(anyLong);
                minTimes = 0;
                result = database;
                globalStateMgr.getCurrentState().getGlobalTransactionMgr();
                minTimes = 0;
                result = transactionMgr;
                transactionMgr.commitTransaction(anyLong, anyLong, (List<TabletCommitInfo>) any,
                        (List<TabletFailInfo>) any, (TxnCommitAttachment) any);
                minTimes = 0;
                result = new Delegate<VisibleStateWaiter>() {
                    VisibleStateWaiter commitTransaction(long dbId, long txnId, List<TabletCommitInfo> infos,
                                                         List<TabletFailInfo> fails, TxnCommitAttachment txnAttachment)
                            throws StarRocksException {
                        startNextAttempt(brokerLoadJob, nextPendingTask, nextTask4, nextTask5);
                        throw new StarRocksException("transaction 100 is already aborted");
                    }
                };
            }
        };

        brokerLoadJob.onTaskFinished(attachment);

        Assertions.assertEquals(JobState.LOADING, Deencapsulation.getField(brokerLoadJob, "state"),
                "a commit failure of the aborted transaction 100 cancelled the job running transaction 200");
        long currentTxnId = Deencapsulation.getField(brokerLoadJob, "transactionId");
        Assertions.assertEquals(200L, currentTxnId);
        // A cancel clears idToTasks even where the CANCELLED state is only set by replaying the edit log.
        Map<Long, LoadTask> currentTasks = Deencapsulation.getField(brokerLoadJob, "idToTasks");
        Assertions.assertEquals(3, currentTasks.size(),
                "a commit failure of the aborted transaction 100 cancelled the tasks of transaction 200");
    }

    @Test
    public void testDataQualityIsCheckedUnderTheJobLock(@Injectable BrokerLoadingTaskAttachment attachment,
                                                        @Injectable LoadTask loadTask,
                                                        @Mocked GlobalStateMgr globalStateMgr,
                                                        @Injectable Database database,
                                                        @Mocked GlobalTransactionMgr transactionMgr)
            throws StarRocksException {
        // A retry resets the loading counters. The last callback of an attempt must judge that attempt's data
        // quality while it still holds the job lock, not after a retry may have reset the counters.
        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        Deencapsulation.setField(brokerLoadJob, "state", JobState.LOADING);
        Deencapsulation.setField(brokerLoadJob, "transactionId", 100L);
        Map<Long, LoadTask> idToTasks = Maps.newHashMap();
        idToTasks.put(1L, loadTask);
        Deencapsulation.setField(brokerLoadJob, "idToTasks", idToTasks);
        ReentrantReadWriteLock jobLock = Deencapsulation.getField(brokerLoadJob, "lock");
        List<Boolean> lockedOnCheck = Lists.newArrayList();
        new MockUp<LoadJob>() {
            @Mock
            public boolean checkDataQuality() {
                lockedOnCheck.add(jobLock.isWriteLockedByCurrentThread());
                return true;
            }
        };
        new Expectations() {
            {
                attachment.getTaskId();
                minTimes = 0;
                result = 1L;
                attachment.getCounter(BrokerLoadJob.DPP_NORMAL_ALL);
                minTimes = 0;
                result = 10;
                attachment.getCounter(BrokerLoadJob.DPP_ABNORMAL_ALL);
                minTimes = 0;
                result = 0;
                globalStateMgr.getLocalMetastore().getDb(anyLong);
                minTimes = 0;
                result = database;
                globalStateMgr.getCurrentState().getGlobalTransactionMgr();
                minTimes = 0;
                result = transactionMgr;
            }
        };

        brokerLoadJob.onTaskFinished(attachment);

        Assertions.assertEquals(Lists.newArrayList(true), lockedOnCheck,
                "the data quality of the attempt was checked without the job lock");
    }

    @Test
    public void testCommitRateExceeded(@Injectable BrokerLoadingTaskAttachment attachment1,
                                       @Injectable LoadTask loadTask1,
                                       @Mocked GlobalStateMgr globalStateMgr,
                                       @Injectable Database database,
                                       @Mocked GlobalTransactionMgr transactionMgr) throws StarRocksException {
        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        Deencapsulation.setField(brokerLoadJob, "state", JobState.LOADING);
        Map<Long, LoadTask> idToTasks = Maps.newHashMap();
        idToTasks.put(1L, loadTask1);
        Deencapsulation.setField(brokerLoadJob, "idToTasks", idToTasks);
        new Expectations() {
            {
                attachment1.getCounter(BrokerLoadJob.DPP_NORMAL_ALL);
                minTimes = 0;
                result = 10;
                attachment1.getCounter(BrokerLoadJob.DPP_ABNORMAL_ALL);
                minTimes = 0;
                result = 0;
                attachment1.getTaskId();
                minTimes = 0;
                result = 1L;
                globalStateMgr.getLocalMetastore().getDb(anyLong);
                minTimes = 0;
                result = database;
                globalStateMgr.getCurrentState().getGlobalTransactionMgr();
                result = transactionMgr;
                transactionMgr.commitTransaction(anyLong, anyLong, (List<TabletCommitInfo>) any,
                        (List<TabletFailInfo>) any, (TxnCommitAttachment) any);
                result = new CommitRateExceededException(100, System.currentTimeMillis() + 10);
                result = null;
            }
        };

        brokerLoadJob.onTaskFinished(attachment1);
        Set<Long> finishedTaskIds = Deencapsulation.getField(brokerLoadJob, "finishedTaskIds");
        Assertions.assertEquals(1, finishedTaskIds.size());
        EtlStatus loadingStatus = Deencapsulation.getField(brokerLoadJob, "loadingStatus");
        Assertions.assertEquals("10", loadingStatus.getCounters().get(BrokerLoadJob.DPP_NORMAL_ALL));
        Assertions.assertEquals("0", loadingStatus.getCounters().get(BrokerLoadJob.DPP_ABNORMAL_ALL));
        int progress = Deencapsulation.getField(brokerLoadJob, "progress");
        Assertions.assertEquals(99, progress);
    }

    // Two file groups of one table that load different partitions become two loading tasks, and the job commits
    // their tablet reports together. A partial update group that leaves c1 out reports nothing for it, so the other
    // group's valid report must not vouch for it.
    @Test
    public void testATableLoadedByTwoTasksReportsNoValidDictColumns(@Injectable LoadTask loadTask1,
                                                                    @Injectable LoadTask loadTask2,
                                                                    @Injectable LoadTask loadTask3,
                                                                    @Mocked GlobalStateMgr globalStateMgr,
                                                                    @Injectable Database database,
                                                                    @Mocked GlobalTransactionMgr transactionMgr)
            throws StarRocksException {
        long tableA = 40302L;
        long tableB = 40303L;
        TabletInvertedIndex invertedIndex = new TabletInvertedIndex();
        invertedIndex.addTablet(40311L, new TabletMeta(40301L, tableA, 40401L, 0, TStorageMedium.HDD, true));
        invertedIndex.addTablet(40312L, new TabletMeta(40301L, tableA, 40402L, 0, TStorageMedium.HDD, true));
        invertedIndex.addTablet(40313L, new TabletMeta(40301L, tableB, 40403L, 0, TStorageMedium.HDD, true));
        ColumnId c1 = ColumnId.create("c1");
        ColumnId c2 = ColumnId.create("c2");
        // Group 1 writes (k, v) into p1. Group 2 writes (k, v, c1, c2) into p2, checked against c1's dict, and finds
        // a value missing from c2's. Table B is loaded by one task.
        TabletCommitInfo group1 = new TabletCommitInfo(40311L, 1L, Lists.newArrayList(), Lists.newArrayList(),
                Lists.newArrayList());
        TabletCommitInfo group2 = new TabletCommitInfo(40312L, 1L, Lists.newArrayList(c2), Lists.newArrayList(c1),
                Lists.newArrayList(1000L));
        TabletCommitInfo otherTable = new TabletCommitInfo(40313L, 1L, Lists.newArrayList(), Lists.newArrayList(c1),
                Lists.newArrayList(1000L));

        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        Deencapsulation.setField(brokerLoadJob, "state", JobState.LOADING);
        Map<Long, LoadTask> idToTasks = Maps.newHashMap();
        idToTasks.put(1L, loadTask1);
        idToTasks.put(2L, loadTask2);
        idToTasks.put(3L, loadTask3);
        Deencapsulation.setField(brokerLoadJob, "idToTasks", idToTasks);
        new Expectations() {
            {
                globalStateMgr.getTabletInvertedIndex();
                minTimes = 0;
                result = invertedIndex;
                globalStateMgr.getLocalMetastore().getDb(anyLong);
                minTimes = 0;
                result = database;
                globalStateMgr.getCurrentState().getGlobalTransactionMgr();
                minTimes = 0;
                result = transactionMgr;
            }
        };

        brokerLoadJob.onTaskFinished(loadingTaskResult(1L, group1));
        brokerLoadJob.onTaskFinished(loadingTaskResult(2L, group2));
        brokerLoadJob.onTaskFinished(loadingTaskResult(3L, otherTable));

        new Verifications() {
            {
                List<TabletCommitInfo> committed;
                transactionMgr.commitTransaction(anyLong, anyLong, committed = withCapture(),
                        (List<TabletFailInfo>) any, (TxnCommitAttachment) any);
                times = 1;
                Assertions.assertEquals(List.of(group1, group2, otherTable), committed);
            }
        };
        Assertions.assertTrue(group2.getValidDictCacheColumns().isEmpty());
        Assertions.assertTrue(group2.getValidDictCollectedVersions().isEmpty());
        Assertions.assertEquals(List.of(c2), group2.getInvalidDictCacheColumns());
        Assertions.assertEquals(List.of(c1), otherTable.getValidDictCacheColumns());
        Assertions.assertEquals(List.of(1000L), otherTable.getValidDictCollectedVersions());
    }

    private static BrokerLoadingTaskAttachment loadingTaskResult(long taskId, TabletCommitInfo... commitInfos) {
        Map<String, String> counters = Maps.newHashMap();
        counters.put(BrokerLoadJob.DPP_NORMAL_ALL, "10");
        counters.put(BrokerLoadJob.DPP_ABNORMAL_ALL, "0");
        counters.put(BrokerLoadJob.UNSELECTED_ROWS, "0");
        return new BrokerLoadingTaskAttachment(taskId, counters, null, Lists.newArrayList(commitInfos),
                Lists.newArrayList(), Lists.newArrayList(), 0L);
    }

    @Test
    public void testSetProperties(@Injectable BrokerPendingTaskAttachment attachment1,
                                                       @Injectable LoadTask loadTask1,
                                                       @Mocked GlobalStateMgr globalStateMgr,
                                  @Injectable Database database) throws AnalysisException, DdlException {

        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        Map<String, String> properties = Maps.newHashMap();
        properties.put(LoadStmt.JSONPATHS, "[\"$.key2\"");
        properties.put(LoadStmt.STRIP_OUTER_ARRAY, "true");
        properties.put(LoadStmt.JSONROOT, "$.key1");
        brokerLoadJob.setJobProperties(properties);

        LoadJob.JSONOptions options = Deencapsulation.getField(brokerLoadJob, "jsonOptions");

        Assertions.assertEquals("[\"$.key2\"", options.jsonPaths);
        Assertions.assertTrue(options.stripOuterArray);
        Assertions.assertEquals("$.key1", options.jsonRoot);
    }

    @Test
    public void testBuildLoadingTasksThrowsWhenTargetTableDroppedDuringAwait(
            @Mocked GlobalStateMgr globalStateMgr, @Mocked Locker locker,
            @Injectable Database db, @Injectable OlapTable snapshotTable,
            @Injectable BrokerDesc brokerDesc) {
        // M1: the OlapTable captured in snapshotPerTableInputsUnderReadLock can go
        // stale across the up-to-300s pre-split await. buildLoadingTasksUnderReadLock
        // re-resolves the table by id under the fresh DB READ lock; if it was dropped
        // (getTable -> null) the load must fail cleanly with MetaNotFoundException
        // rather than plan against the stale reference.
        new Expectations() {
            {
                db.getId();
                result = 100L;
                minTimes = 0;
                snapshotTable.getId();
                result = 2001L;
                GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(anyLong, anyLong);
                result = null;
            }
        };
        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        List<BrokerLoadJob.PreSplitHookInput> perTableInputs = List.of(
                new BrokerLoadJob.PreSplitHookInput(snapshotTable, List.of(), List.of()));

        Throwable thrown = Assertions.assertThrows(Throwable.class, () ->
                Deencapsulation.invoke(brokerLoadJob, "buildLoadingTasksUnderReadLock", db, perTableInputs, brokerDesc,
                        new PreSplitProfile(), 100L));
        assertStaleTableMetaNotFound(thrown, 2001L);
    }

    @Test
    public void testBuildLoadingTasksThrowsWhenTargetTableReplacedDuringAwait(
            @Mocked GlobalStateMgr globalStateMgr, @Mocked Locker locker,
            @Injectable Database db, @Injectable OlapTable snapshotTable,
            @Injectable OlapTable replacementTable, @Injectable BrokerDesc brokerDesc) {
        // M1 (replace case): a DROP + CREATE round-trip during the await yields a
        // different OlapTable instance under the same id. The identity comparison
        // (currentTable != snapshotTable) must reject it, not silently plan against
        // the new table.
        new Expectations() {
            {
                db.getId();
                result = 100L;
                minTimes = 0;
                snapshotTable.getId();
                result = 2001L;
                GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(anyLong, anyLong);
                result = replacementTable;
            }
        };
        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        List<BrokerLoadJob.PreSplitHookInput> perTableInputs = List.of(
                new BrokerLoadJob.PreSplitHookInput(snapshotTable, List.of(), List.of()));

        Throwable thrown = Assertions.assertThrows(Throwable.class, () ->
                Deencapsulation.invoke(brokerLoadJob, "buildLoadingTasksUnderReadLock", db, perTableInputs, brokerDesc,
                        new PreSplitProfile(), 100L));
        assertStaleTableMetaNotFound(thrown, 2001L);
    }

    /** Walk the cause chain for the M1 stale-table MetaNotFoundException. */
    private static void assertStaleTableMetaNotFound(Throwable thrown, long tableId) {
        for (Throwable cursor = thrown; cursor != null; cursor = cursor.getCause()) {
            if (cursor instanceof MetaNotFoundException) {
                Assertions.assertTrue(cursor.getMessage().contains("was dropped or replaced"),
                        "expected stale-table message, got: " + cursor.getMessage());
                Assertions.assertTrue(cursor.getMessage().contains(String.valueOf(tableId)),
                        "message must name the table id, got: " + cursor.getMessage());
                return;
            }
        }
        Assertions.fail("expected MetaNotFoundException in the cause chain, got: " + thrown);
    }

    /** Register {@code task} as a task of the attempt the job is running now. */
    private static void registerTask(BrokerLoadJob job, long taskId, LoadTask task) {
        Map<Long, LoadTask> idToTasks = Deencapsulation.getField(job, "idToTasks");
        idToTasks.put(taskId, task);
    }

    /** Retry the job as afterAborted does: under the job lock, replace the current attempt with a new pending one. */
    private static void retry(BrokerLoadJob job) {
        job.writeLock();
        try {
            Deencapsulation.invoke(job, "unprotectedRetryFromPending",
                    new FailMsg(FailMsg.CancelType.LOAD_RUN_FAIL, "synthetic abort"), "synthetic retry");
        } finally {
            job.writeUnlock();
        }
    }

    private static long currentPendingTaskId(BrokerLoadJob job) {
        Map<Long, LoadTask> idToTasks = Deencapsulation.getField(job, "idToTasks");
        return idToTasks.entrySet().stream()
                .filter(entry -> entry.getValue() instanceof BrokerLoadPendingTask)
                .map(Map.Entry::getKey)
                .findFirst()
                .orElseThrow();
    }

    private static final long ATTEMPT_DB_ID = 100L;
    private static final long ATTEMPT_TABLE_ID = 2001L;
    private static final long ATTEMPT_TXN_ID = 200L;

    private static FileGroupAggKey attemptAggKey() {
        return new FileGroupAggKey(ATTEMPT_TABLE_ID, Lists.newArrayList());
    }

    /** What the pending task of {@code pendingTaskId} reports when it finishes: the files of the one table. */
    private static BrokerPendingTaskAttachment pendingTaskResult(long pendingTaskId) {
        BrokerPendingTaskAttachment attachment = new BrokerPendingTaskAttachment(pendingTaskId);
        attachment.addFileStatus(attemptAggKey(), Lists.newArrayList());
        return attachment;
    }

    private interface AttemptStep {
        void run() throws StarRocksException;
    }

    /** Points in an attempt at which a test can step in, for example to retry the job there. */
    private static final class AttemptHooks {
        // This FE leads under ATTEMPT_LEASE until a test revokes it.
        boolean leaderLeaseValid = true;
        Runnable onPreSplit = () -> { };
        AttemptStep onPrepareLoadingTask = () -> { };
        Runnable onSubmitLoadingTask = () -> { };
        final List<Long> submittedLoadingTaskIds = Lists.newArrayList();
    }

    /**
     * A broker load job of one table whose pending task has been submitted. The rest of an attempt runs on stubs:
     * transaction ATTEMPT_TXN_ID begins, and the loading task is prepared and submitted but does not run.
     */
    private static BrokerLoadJob newJobOfOneTable(GlobalTransactionMgr globalTransactionMgr, Database db,
                                                  OlapTable table, AttemptHooks hooks) throws Exception {
        GlobalStateMgr.getCurrentState().setEditLog(new EditLog(new ArrayBlockingQueue<>(100)));
        holdLeaderLease(() -> hooks.leaderLeaseValid);
        new MockUp<EditLog>() {
            @Mock
            public void logSaveNextId(long nextId, WALApplier walApplier) {
                walApplier.apply(new NextIdLog(nextId));
            }

            @Mock
            public void logEndLoadJob(LoadJobFinalOperation loadJobFinalOperation, WALApplier walApplier) {
                walApplier.apply(loadJobFinalOperation);
            }
        };
        new MockUp<LoadJob>() {
            @Mock
            public Database getDb() {
                return db;
            }
        };
        new MockUp<LocalMetastore>() {
            @Mock
            public Table getTable(Long dbId, Long tableId) {
                return table;
            }
        };
        new MockUp<BrokerLoadJob>() {
            @Mock
            void firePreSplitHooks(ConnectContext context, Database db, BrokerDesc brokerDesc,
                                   ComputeResource computeResource, List<BrokerLoadJob.PreSplitHookInput> inputs,
                                   Map<String, String> sessionVariables, BooleanSupplier shouldAbort,
                                   PreSplitProfile preSplitProfile, boolean partialUpdate) {
                hooks.onPreSplit.run();
            }
        };
        new MockUp<LoadLoadingTask>() {
            @Mock
            public void prepare() throws StarRocksException {
                hooks.onPrepareLoadingTask.run();
            }
        };
        new MockUp<LeaderTaskExecutor>() {
            @Mock
            public boolean submit(PriorityLeaderTask task) {
                return true;
            }
        };
        new MockUp<PriorityLeaderTaskExecutor>() {
            @Mock
            public boolean submit(PriorityLeaderTask task) {
                hooks.submittedLoadingTaskIds.add(task.getSignature());
                hooks.onSubmitLoadingTask.run();
                return true;
            }
        };
        new Expectations() {
            {
                db.getId();
                result = ATTEMPT_DB_ID;
                minTimes = 0;
                table.getId();
                result = ATTEMPT_TABLE_ID;
                minTimes = 0;
                globalTransactionMgr.beginTransaction(anyLong, (List<Long>) any, anyString, (TUniqueId) any,
                        (TransactionState.TxnCoordinator) any,
                        (TransactionState.LoadJobSourceType) any, anyLong, anyLong, (ComputeResource) any);
                result = ATTEMPT_TXN_ID;
                minTimes = 0;
            }
        };

        BrokerLoadJob job = new BrokerLoadJob();
        job.setConnectContext(Mockito.mock(ConnectContext.class));
        Deencapsulation.setField(job, "dbId", ATTEMPT_DB_ID);
        Deencapsulation.setField(job, "label", "attempt-test");
        BrokerFileGroupAggInfo fileGroupAggInfo = Deencapsulation.getField(job, "fileGroupAggInfo");
        fileGroupAggInfo.getAggKeyToFileGroups().put(attemptAggKey(), Lists.newArrayList());
        job.unprotectedExecuteJob();
        return job;
    }

    private static final LeaderLease ATTEMPT_LEASE = new LeaderLease(1L, 1L);

    /** This FE holds the leader lease ATTEMPT_LEASE while {@code valid} answers true. */
    private static void holdLeaderLease(BooleanSupplier valid) {
        new MockUp<GlobalStateMgr>() {
            @Mock
            public LeaderLease captureLeaderLease() {
                return valid.getAsBoolean() ? ATTEMPT_LEASE : LeaderLease.INVALID;
            }

            @Mock
            public boolean isLeaderLeaseValid(LeaderLease lease) {
                return valid.getAsBoolean() && ATTEMPT_LEASE.equals(lease);
            }
        };
    }

    /** The job runs a new attempt that has only its pending task: nothing of a replaced attempt leaked into it. */
    private static void assertOnlyNewPendingAttempt(BrokerLoadJob job, long replacedPendingTaskId) {
        Assertions.assertEquals(JobState.PENDING, job.getState());
        Assertions.assertFalse(job.hasBegunTransaction(), "a replaced attempt began the new attempt's transaction");
        Map<Long, LoadTask> idToTasks = Deencapsulation.getField(job, "idToTasks");
        Assertions.assertEquals(1, idToTasks.size(), "a replaced attempt registered tasks in the new one: " + idToTasks);
        Assertions.assertNotEquals(replacedPendingTaskId, currentPendingTaskId(job));
        Set<Long> finishedTaskIds = Deencapsulation.getField(job, "finishedTaskIds");
        Assertions.assertTrue(finishedTaskIds.isEmpty(), "a replaced attempt finished tasks in the new one");
        List<LoadTask> newLoadingTasks = Deencapsulation.getField(job, "newLoadingTasks");
        Assertions.assertTrue(newLoadingTasks.isEmpty());
    }

    @Test
    public void testPendingTaskOfReplacedAttemptIsIgnored(@Mocked GlobalTransactionMgr globalTransactionMgr,
                                                          @Mocked Locker locker,
                                                          @Injectable Database db,
                                                          @Injectable OlapTable table) throws Exception {
        // The pending task of an attempt finishes after a retry replaced that attempt. It must not count toward
        // the new attempt, nor begin its transaction and build its loading tasks.
        AttemptHooks hooks = new AttemptHooks();
        BrokerLoadJob job = newJobOfOneTable(globalTransactionMgr, db, table, hooks);
        long replacedPendingTaskId = currentPendingTaskId(job);
        retry(job);

        job.onTaskFinished(pendingTaskResult(replacedPendingTaskId));

        assertOnlyNewPendingAttempt(job, replacedPendingTaskId);
        Assertions.assertTrue(hooks.submittedLoadingTaskIds.isEmpty());
    }

    @Test
    public void testRetryDuringPreSplitStopsTheReplacedAttempt(@Mocked GlobalTransactionMgr globalTransactionMgr,
                                                               @Mocked Locker locker,
                                                               @Injectable Database db,
                                                               @Injectable OlapTable table) throws Exception {
        // A retry replaces the attempt while its pending task callback runs the pre-split hook. The job is
        // PENDING again, but for the new attempt: the callback must not begin a transaction for it.
        AttemptHooks hooks = new AttemptHooks();
        BrokerLoadJob job = newJobOfOneTable(globalTransactionMgr, db, table, hooks);
        long replacedPendingTaskId = currentPendingTaskId(job);
        hooks.onPreSplit = () -> retry(job);

        job.onTaskFinished(pendingTaskResult(replacedPendingTaskId));

        assertOnlyNewPendingAttempt(job, replacedPendingTaskId);
        Assertions.assertTrue(hooks.submittedLoadingTaskIds.isEmpty());
    }

    @Test
    public void testLeaderLeaseLostDuringPreSplitBeginsNoTransaction(@Mocked GlobalTransactionMgr globalTransactionMgr,
                                                                    @Mocked Locker locker,
                                                                    @Injectable Database db,
                                                                    @Injectable OlapTable table) throws Exception {
        // This FE loses its leader lease while the pre-split hook waits, and the wait returns at once. The
        // attempt must stop there: it may neither begin a transaction nor send loading tasks to the compute nodes.
        // The job stays PENDING, the state the next leader runs again.
        AttemptHooks hooks = new AttemptHooks();
        BrokerLoadJob job = newJobOfOneTable(globalTransactionMgr, db, table, hooks);
        hooks.onPreSplit = () -> hooks.leaderLeaseValid = false;

        job.onTaskFinished(pendingTaskResult(currentPendingTaskId(job)));

        Assertions.assertEquals(JobState.PENDING, job.getState());
        Assertions.assertFalse(job.hasBegunTransaction());
        Assertions.assertTrue(hooks.submittedLoadingTaskIds.isEmpty());
        new Verifications() {
            {
                globalTransactionMgr.beginTransaction(anyLong, (List<Long>) any, anyString, (TUniqueId) any,
                        (TransactionState.TxnCoordinator) any,
                        (TransactionState.LoadJobSourceType) any, anyLong, anyLong, (ComputeResource) any);
                times = 0;
            }
        };
    }

    @Test
    public void testRetryWhileBuildingLoadingTasksDiscardsThem(@Mocked GlobalTransactionMgr globalTransactionMgr,
                                                               @Mocked Locker locker,
                                                               @Injectable Database db,
                                                               @Injectable OlapTable table) throws Exception {
        // The attempt began its transaction and builds its loading tasks without the job lock. A retry replaces
        // it meanwhile. The tasks built for the replaced transaction must be neither registered in the new
        // attempt, where they would count toward its completion, nor submitted.
        AttemptHooks hooks = new AttemptHooks();
        BrokerLoadJob job = newJobOfOneTable(globalTransactionMgr, db, table, hooks);
        long replacedPendingTaskId = currentPendingTaskId(job);
        hooks.onPrepareLoadingTask = () -> retry(job);

        job.onTaskFinished(pendingTaskResult(replacedPendingTaskId));

        assertOnlyNewPendingAttempt(job, replacedPendingTaskId);
        Assertions.assertTrue(hooks.submittedLoadingTaskIds.isEmpty(),
                "the loading tasks of the replaced transaction were submitted");
    }

    @Test
    public void testRetryWhileSubmittingLoadingTasksKeepsTheJob(@Mocked GlobalTransactionMgr globalTransactionMgr,
                                                               @Mocked Locker locker,
                                                               @Injectable Database db,
                                                               @Injectable OlapTable table) throws Exception {
        // A retry replaces the attempt while it submits its loading tasks. The retry clears the job's task lists;
        // the submitting callback must not iterate one of them, or it fails and cancels the job.
        AttemptHooks hooks = new AttemptHooks();
        BrokerLoadJob job = newJobOfOneTable(globalTransactionMgr, db, table, hooks);
        long replacedPendingTaskId = currentPendingTaskId(job);
        hooks.onSubmitLoadingTask = () -> {
            if (hooks.submittedLoadingTaskIds.size() == 1) {
                retry(job);
            }
        };

        job.onTaskFinished(pendingTaskResult(replacedPendingTaskId));

        Assertions.assertEquals(1, hooks.submittedLoadingTaskIds.size());
        assertOnlyNewPendingAttempt(job, replacedPendingTaskId);
    }

    @Test
    public void testRetryWhileSubmittingStopsSubmittingTheReplacedAttempt(
            @Mocked GlobalTransactionMgr globalTransactionMgr,
            @Mocked Locker locker,
            @Injectable Database db,
            @Injectable OlapTable table) throws Exception {
        // The attempt loads two tables, and a retry replaces it while it submits the first loading task. The
        // second task belongs to the aborted transaction: it must not be submitted, since the retry that cancels
        // the registered tasks can no longer reach it.
        AttemptHooks hooks = new AttemptHooks();
        BrokerLoadJob job = newJobOfOneTable(globalTransactionMgr, db, table, hooks);
        FileGroupAggKey secondTable = new FileGroupAggKey(ATTEMPT_TABLE_ID + 1, Lists.newArrayList());
        BrokerFileGroupAggInfo fileGroupAggInfo = Deencapsulation.getField(job, "fileGroupAggInfo");
        fileGroupAggInfo.getAggKeyToFileGroups().put(secondTable, Lists.newArrayList());
        long replacedPendingTaskId = currentPendingTaskId(job);
        BrokerPendingTaskAttachment result = pendingTaskResult(replacedPendingTaskId);
        result.addFileStatus(secondTable, Lists.newArrayList());
        hooks.onSubmitLoadingTask = () -> {
            if (hooks.submittedLoadingTaskIds.size() == 1) {
                retry(job);
            }
        };

        job.onTaskFinished(result);

        Assertions.assertEquals(1, hooks.submittedLoadingTaskIds.size(),
                "a loading task of the replaced attempt was submitted after the retry");
        assertOnlyNewPendingAttempt(job, replacedPendingTaskId);
    }

    @Test
    public void testFailureOfReplacedAttemptWhileBuildingDoesNotCancelTheJob(
            @Mocked GlobalTransactionMgr globalTransactionMgr,
            @Mocked Locker locker,
            @Injectable Database db,
            @Injectable OlapTable table) throws Exception {
        // A retry replaces the attempt while it builds its loading tasks, and then building fails. The failure
        // belongs to the replaced attempt and must not cancel the job, which now runs the new attempt.
        AttemptHooks hooks = new AttemptHooks();
        BrokerLoadJob job = newJobOfOneTable(globalTransactionMgr, db, table, hooks);
        long replacedPendingTaskId = currentPendingTaskId(job);
        hooks.onPrepareLoadingTask = () -> {
            retry(job);
            throw new LoadException("synthetic plan failure of the replaced attempt");
        };

        job.onTaskFinished(pendingTaskResult(replacedPendingTaskId));

        assertOnlyNewPendingAttempt(job, replacedPendingTaskId);
    }

    @Test
    public void testFailureOfCurrentAttemptWhileBuildingCancelsTheJob(
            @Mocked GlobalTransactionMgr globalTransactionMgr,
            @Mocked Locker locker,
            @Injectable Database db,
            @Injectable OlapTable table) throws Exception {
        // Control for the test above: without a retry, a failure to build the loading tasks still cancels the job.
        AttemptHooks hooks = new AttemptHooks();
        BrokerLoadJob job = newJobOfOneTable(globalTransactionMgr, db, table, hooks);
        hooks.onPrepareLoadingTask = () -> {
            throw new LoadException("synthetic plan failure");
        };

        job.onTaskFinished(pendingTaskResult(currentPendingTaskId(job)));

        Assertions.assertEquals(JobState.CANCELLED, job.getState());
        Assertions.assertTrue(hooks.submittedLoadingTaskIds.isEmpty());
    }

    @Test
    public void testAttemptRegistersAndSubmitsItsLoadingTasks(@Mocked GlobalTransactionMgr globalTransactionMgr,
                                                             @Mocked Locker locker,
                                                             @Injectable Database db,
                                                             @Injectable OlapTable table) throws Exception {
        // Control for the tests above: without a retry, the attempt begins its transaction, then registers and
        // submits its loading task.
        AttemptHooks hooks = new AttemptHooks();
        BrokerLoadJob job = newJobOfOneTable(globalTransactionMgr, db, table, hooks);
        long pendingTaskId = currentPendingTaskId(job);

        job.onTaskFinished(pendingTaskResult(pendingTaskId));

        Assertions.assertEquals(JobState.LOADING, job.getState());
        Assertions.assertEquals(ATTEMPT_TXN_ID, job.getTransactionId());
        Map<Long, LoadTask> idToTasks = Deencapsulation.getField(job, "idToTasks");
        Assertions.assertEquals(2, idToTasks.size());
        Assertions.assertEquals(1, hooks.submittedLoadingTaskIds.size());
        long loadingTaskId = hooks.submittedLoadingTaskIds.get(0);
        Assertions.assertTrue(idToTasks.get(loadingTaskId) instanceof LoadLoadingTask);
        Assertions.assertEquals(Sets.newHashSet(pendingTaskId),
                Deencapsulation.<Set<Long>>getField(job, "finishedTaskIds"));
    }

    @Test
    public void testFailureOfReplacedAttemptDoesNotAbortTheCurrentTransaction(
            @Mocked GlobalTransactionMgr globalTransactionMgr,
            @Injectable LoadTask pendingTask,
            @Injectable LoadLoadingTask loadingTask) throws StarRocksException {
        // The job runs transaction 200 with pending task 3 and loading task 4. A task of a replaced attempt (99)
        // reports a failure afterwards. It must not abort transaction 200: that would waste a retry, and cancel
        // the job once retries run out.
        GlobalStateMgr.getCurrentState().setEditLog(new EditLog(new ArrayBlockingQueue<>(100)));
        new MockUp<EditLog>() {
            @Mock
            public void logEndLoadJob(LoadJobFinalOperation loadJobFinalOperation, WALApplier walApplier) {
                walApplier.apply(loadJobFinalOperation);
            }
        };
        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        Deencapsulation.setField(brokerLoadJob, "state", JobState.LOADING);
        Deencapsulation.setField(brokerLoadJob, "transactionId", 200L);
        registerTask(brokerLoadJob, 3L, pendingTask);
        registerTask(brokerLoadJob, 4L, loadingTask);
        FailMsg failMsg = new FailMsg(FailMsg.CancelType.LOAD_RUN_FAIL, "[E1008]Reached timeout=7200000ms");

        brokerLoadJob.retryTime = 1;
        brokerLoadJob.onTaskFailed(99L, failMsg, null);
        Assertions.assertEquals(1, brokerLoadJob.retryTime);

        // Retries have run out: a failure of the current attempt would cancel the job, one of a replaced attempt
        // must not.
        brokerLoadJob.retryTime = 0;
        brokerLoadJob.onTaskFailed(99L, failMsg, null);

        Assertions.assertEquals(JobState.LOADING, brokerLoadJob.getState());
        Assertions.assertEquals(200L, brokerLoadJob.getTransactionId());
        Map<Long, LoadTask> idToTasks = Deencapsulation.getField(brokerLoadJob, "idToTasks");
        Assertions.assertEquals(2, idToTasks.size());
        new Verifications() {
            {
                globalTransactionMgr.abortTransaction(anyLong, anyLong, anyString, (List<TabletFailInfo>) any);
                times = 0;
            }
        };
    }

    @Test
    public void testFailureAbortsTheTransactionOfItsOwnAttempt(@Mocked GlobalTransactionMgr globalTransactionMgr,
                                                               @Injectable LoadTask pendingTask,
                                                               @Injectable LoadLoadingTask loadingTask,
                                                               @Injectable LoadTask nextPendingTask,
                                                               @Injectable LoadLoadingTask nextTask4,
                                                               @Injectable LoadLoadingTask nextTask5)
            throws StarRocksException {
        // Loading task 2 of transaction 100 fails. The abort runs after the job lock is released, and by then
        // another failure of transaction 100 may have aborted it and the job moved on to transaction 200. The
        // callback must abort transaction 100, the one of its own attempt, not transaction 200.
        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        Deencapsulation.setField(brokerLoadJob, "state", JobState.LOADING);
        Deencapsulation.setField(brokerLoadJob, "transactionId", 100L);
        registerTask(brokerLoadJob, 1L, pendingTask);
        registerTask(brokerLoadJob, 2L, loadingTask);
        AtomicInteger writeUnlockCalls = new AtomicInteger(0);
        new MockUp<LoadJob>() {
            @Mock
            public void writeUnlock(Invocation invocation) {
                invocation.proceed();
                if (writeUnlockCalls.incrementAndGet() == 1) {
                    startNextAttempt(brokerLoadJob, nextPendingTask, nextTask4, nextTask5);
                }
            }
        };
        List<Long> abortedTxnIds = Lists.newArrayList();
        new Expectations() {
            {
                globalTransactionMgr.abortTransaction(anyLong, anyLong, anyString, (List<TabletFailInfo>) any);
                minTimes = 0;
                result = new Delegate<Void>() {
                    void abortTransaction(long dbId, long txnId, String reason, List<TabletFailInfo> failInfos) {
                        abortedTxnIds.add(txnId);
                    }
                };
            }
        };

        brokerLoadJob.onTaskFailed(2L, new FailMsg(FailMsg.CancelType.LOAD_RUN_FAIL, "[E1008]Reached timeout"), null);

        Assertions.assertEquals(Lists.newArrayList(100L), abortedTxnIds);
    }
}
