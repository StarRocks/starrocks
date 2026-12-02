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
import com.starrocks.analysis.BrokerDesc;
import com.starrocks.analysis.LabelName;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Table;
import com.starrocks.common.DdlException;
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
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LocalMetastore;
import com.starrocks.sql.ast.AlterLoadStmt;
import com.starrocks.sql.ast.DataDescription;
import com.starrocks.sql.ast.LoadStmt;
import com.starrocks.task.LeaderTask;
import com.starrocks.task.LeaderTaskExecutor;
import com.starrocks.task.PriorityLeaderTask;
import com.starrocks.task.PriorityLeaderTaskExecutor;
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

public class BrokerLoadJobTest {

    @BeforeAll
    public static void start() {
        MetricRepo.init();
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
            public void logSaveNextId(long nextId) {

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
        new Expectations() {
            {
                globalTransactionMgr.beginTransaction(anyLong, Lists.newArrayList(), anyString, (TUniqueId) any,
                        (TransactionState.TxnCoordinator) any,
                        (TransactionState.LoadJobSourceType) any, anyLong, anyLong, (ComputeResource) any);
                leaderTaskExecutor.submit((LeaderTask) any);
                minTimes = 0;
                result = true;
            }
        };

        GlobalStateMgr.getCurrentState().setEditLog(new EditLog(new ArrayBlockingQueue<>(100)));
        new MockUp<EditLog>() {
            @Mock
            public void logSaveNextId(long nextId) {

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
        brokerLoadJob1.afterAborted(txnState, txnOperated, txnStatusChangeReason);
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
        brokerLoadJob2.afterAborted(txnState, txnOperated, txnStatusChangeReason);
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
        brokerLoadJob3.afterAborted(txnState, txnOperated, txnStatusChangeReason);
        idToTasks = Deencapsulation.getField(brokerLoadJob3, "idToTasks");
        Assertions.assertEquals(1, idToTasks.size());

        // test when txn is finished
        BrokerLoadJob brokerLoadJob4 = new BrokerLoadJob();
        brokerLoadJob4.retryTime = 1;
        brokerLoadJob4.unprotectedExecuteJob();
        txnOperated = true;
        txnStatusChangeReason = "broker load job timeout";
        Deencapsulation.setField(brokerLoadJob4, "state", JobState.FINISHED);
        brokerLoadJob4.afterAborted(txnState, txnOperated, txnStatusChangeReason);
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
        brokerLoadJob5.afterAborted(txnState, txnOperated, txnStatusChangeReason);
        idToTasks = Deencapsulation.getField(brokerLoadJob5, "idToTasks");
        Assertions.assertEquals(1, idToTasks.size());

        // test parse error, should not retry
        BrokerLoadJob brokerLoadJob6 = new BrokerLoadJob();
        brokerLoadJob6.retryTime = 1;
        brokerLoadJob6.unprotectedExecuteJob();
        txnOperated = true;
        txnStatusChangeReason = "parse error, task failed";
        brokerLoadJob6.afterAborted(txnState, txnOperated, txnStatusChangeReason);
        Assertions.assertEquals(JobState.CANCELLED, brokerLoadJob6.getState());
        idToTasks = Deencapsulation.getField(brokerLoadJob6, "idToTasks");
        Assertions.assertEquals(0, idToTasks.size());
    }

    @Test
    public void testPendingTaskOnTaskFailed(@Injectable long taskId, @Injectable FailMsg failMsg,
                                           @Injectable LoadTask task) {
        GlobalStateMgr.getCurrentState().setEditLog(new EditLog(new ArrayBlockingQueue<>(100)));
        new MockUp<EditLog>() {
            @Mock
            public void logEndLoadJob(LoadJobFinalOperation loadJobFinalOperation) {

            }
        };

        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        registerTask(brokerLoadJob, taskId, task);
        failMsg = new FailMsg(FailMsg.CancelType.LOAD_RUN_FAIL, "load_run_fail");
        brokerLoadJob.onTaskFailed(taskId, failMsg, null);

        // A retryable failure only aborts the transaction; the retry starts from afterAborted, so the job keeps
        // its tasks until then.
        Map<Long, LoadTask> idToTasks = Deencapsulation.getField(brokerLoadJob, "idToTasks");
        Assertions.assertEquals(1, idToTasks.size());
        Assertions.assertEquals(JobState.PENDING, brokerLoadJob.getState());
    }

    @Test
    public void testTaskFailedUserCancelType(@Injectable long taskId, @Injectable FailMsg failMsg,
                                             @Injectable LoadTask task) {
        GlobalStateMgr.getCurrentState().setEditLog(new EditLog(new ArrayBlockingQueue<>(100)));
        new MockUp<EditLog>() {
            @Mock
            public void logEndLoadJob(LoadJobFinalOperation loadJobFinalOperation) {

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
        List<TabletFailInfo> failInfos = Lists.newArrayList(new TabletFailInfo(1L, 2L));
        new Expectations() {
            {
                globalTransactionMgr.abortTransaction(anyLong, anyLong, anyString, failInfos);
                times = 1;
            }
        };

        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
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
            registerTask(brokerLoadJob1, taskId, task);
            failMsg = new FailMsg(FailMsg.CancelType.UNKNOWN, "[E1008]Reached timeout=7200000ms @127.0.0.1:8060");
            brokerLoadJob1.onTaskFailed(taskId, failMsg, null);
        } catch (Exception e) {
            Assertions.fail("should not throw exception");
        }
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
                                                      @Mocked GlobalStateMgr globalStateMgr) {
        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        Deencapsulation.setField(brokerLoadJob, "state", JobState.LOADING);
        Map<Long, LoadTask> idToTasks = Maps.newHashMap();
        idToTasks.put(1L, loadTask1);
        idToTasks.put(2L, loadTask2);
        Deencapsulation.setField(brokerLoadJob, "idToTasks", idToTasks);
        new Expectations() {
            {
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

    /** Register {@code task} as a task of the attempt the job is running now. */
    private static void registerTask(BrokerLoadJob job, long taskId, LoadTask task) {
        Map<Long, LoadTask> idToTasks = Deencapsulation.getField(job, "idToTasks");
        idToTasks.put(taskId, task);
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
    private static final long FIRST_TXN_ID = 200L;
    private static final long NEXT_TXN_ID = 300L;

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
        AttemptStep onPrepareLoadingTask = () -> { };
        Runnable onSubmitLoadingTask = () -> { };
        final List<Long> submittedLoadingTaskIds = Lists.newArrayList();
    }

    /**
     * A broker load job of one table running its first attempt: transaction FIRST_TXN_ID has begun and the pending
     * task has been submitted. The rest of an attempt runs on stubs: a retry begins NEXT_TXN_ID, and loading tasks
     * are prepared and submitted but do not run.
     */
    private static BrokerLoadJob newJobOfOneTable(GlobalTransactionMgr globalTransactionMgr, TransactionState txnState,
                                                  Database db, OlapTable table, AttemptHooks hooks) throws Exception {
        GlobalStateMgr.getCurrentState().setEditLog(new EditLog(new ArrayBlockingQueue<>(100)));
        new MockUp<EditLog>() {
            @Mock
            public void logSaveNextId(long nextId) {
            }

            @Mock
            public void logEndLoadJob(LoadJobFinalOperation loadJobFinalOperation) {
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
                returns(FIRST_TXN_ID, NEXT_TXN_ID);
                minTimes = 0;
                globalTransactionMgr.getTransactionState(anyLong, anyLong);
                result = txnState;
                minTimes = 0;
            }
        };

        BrokerLoadJob job = new BrokerLoadJob();
        job.setConnectContext(Mockito.mock(ConnectContext.class));
        Deencapsulation.setField(job, "dbId", ATTEMPT_DB_ID);
        Deencapsulation.setField(job, "label", "attempt-test");
        BrokerFileGroupAggInfo fileGroupAggInfo = Deencapsulation.getField(job, "fileGroupAggInfo");
        fileGroupAggInfo.getAggKeyToFileGroups().put(attemptAggKey(), Lists.newArrayList());
        job.execute();
        Assertions.assertEquals(FIRST_TXN_ID, job.getTransactionId());
        return job;
    }

    /** Retry the job as the GTM does after aborting its transaction: the next attempt begins NEXT_TXN_ID. */
    private static void retry(BrokerLoadJob job, TransactionState txnState) {
        job.afterAborted(txnState, true, "synthetic abort");
    }

    /** The job runs a new attempt that has only its pending task: nothing of a replaced attempt leaked into it. */
    private static void assertOnlyNewPendingAttempt(BrokerLoadJob job, long replacedPendingTaskId) {
        Assertions.assertEquals(JobState.LOADING, job.getState());
        Assertions.assertEquals(NEXT_TXN_ID, job.getTransactionId());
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
                                                          @Injectable TransactionState txnState,
                                                          @Mocked Locker locker,
                                                          @Injectable Database db,
                                                          @Injectable OlapTable table) throws Exception {
        // The pending task of an attempt finishes after a retry replaced that attempt and began the next
        // transaction. It must neither count toward the new attempt nor build loading tasks for its transaction:
        // those would load the same files a second time, next to the new attempt's own loading tasks.
        AttemptHooks hooks = new AttemptHooks();
        BrokerLoadJob job = newJobOfOneTable(globalTransactionMgr, txnState, db, table, hooks);
        long replacedPendingTaskId = currentPendingTaskId(job);
        retry(job, txnState);

        job.onTaskFinished(pendingTaskResult(replacedPendingTaskId));

        assertOnlyNewPendingAttempt(job, replacedPendingTaskId);
        Assertions.assertTrue(hooks.submittedLoadingTaskIds.isEmpty());
    }

    @Test
    public void testRetryWhileBuildingLoadingTasksDiscardsThem(@Mocked GlobalTransactionMgr globalTransactionMgr,
                                                               @Injectable TransactionState txnState,
                                                               @Mocked Locker locker,
                                                               @Injectable Database db,
                                                               @Injectable OlapTable table) throws Exception {
        // The attempt builds its loading tasks without the job lock, and a retry replaces it meanwhile. The tasks
        // built for the replaced transaction must be neither registered in the new attempt nor submitted.
        AttemptHooks hooks = new AttemptHooks();
        BrokerLoadJob job = newJobOfOneTable(globalTransactionMgr, txnState, db, table, hooks);
        long replacedPendingTaskId = currentPendingTaskId(job);
        hooks.onPrepareLoadingTask = () -> retry(job, txnState);

        job.onTaskFinished(pendingTaskResult(replacedPendingTaskId));

        assertOnlyNewPendingAttempt(job, replacedPendingTaskId);
        Assertions.assertTrue(hooks.submittedLoadingTaskIds.isEmpty(),
                "the loading tasks of the replaced transaction were submitted");
    }

    @Test
    public void testRetryWhileSubmittingLoadingTasksKeepsTheJob(@Mocked GlobalTransactionMgr globalTransactionMgr,
                                                               @Injectable TransactionState txnState,
                                                               @Mocked Locker locker,
                                                               @Injectable Database db,
                                                               @Injectable OlapTable table) throws Exception {
        // A retry replaces the attempt while it submits its loading tasks. The retry clears the job's task lists;
        // the submitting callback must not iterate one of them, or it fails and cancels the job.
        AttemptHooks hooks = new AttemptHooks();
        BrokerLoadJob job = newJobOfOneTable(globalTransactionMgr, txnState, db, table, hooks);
        long replacedPendingTaskId = currentPendingTaskId(job);
        hooks.onSubmitLoadingTask = () -> {
            if (hooks.submittedLoadingTaskIds.size() == 1) {
                retry(job, txnState);
            }
        };

        job.onTaskFinished(pendingTaskResult(replacedPendingTaskId));

        Assertions.assertEquals(1, hooks.submittedLoadingTaskIds.size());
        assertOnlyNewPendingAttempt(job, replacedPendingTaskId);
    }

    @Test
    public void testRetryWhileSubmittingStopsSubmittingTheReplacedAttempt(
            @Mocked GlobalTransactionMgr globalTransactionMgr,
            @Injectable TransactionState txnState,
            @Mocked Locker locker,
            @Injectable Database db,
            @Injectable OlapTable table) throws Exception {
        // The attempt loads two tables, and a retry replaces it while it submits the first loading task. The
        // second task belongs to the aborted transaction: it must not be submitted, since the retry that cancels
        // the registered tasks can no longer reach it.
        AttemptHooks hooks = new AttemptHooks();
        BrokerLoadJob job = newJobOfOneTable(globalTransactionMgr, txnState, db, table, hooks);
        FileGroupAggKey secondTable = new FileGroupAggKey(ATTEMPT_TABLE_ID + 1, Lists.newArrayList());
        BrokerFileGroupAggInfo fileGroupAggInfo = Deencapsulation.getField(job, "fileGroupAggInfo");
        fileGroupAggInfo.getAggKeyToFileGroups().put(secondTable, Lists.newArrayList());
        long replacedPendingTaskId = currentPendingTaskId(job);
        BrokerPendingTaskAttachment result = pendingTaskResult(replacedPendingTaskId);
        result.addFileStatus(secondTable, Lists.newArrayList());
        hooks.onSubmitLoadingTask = () -> {
            if (hooks.submittedLoadingTaskIds.size() == 1) {
                retry(job, txnState);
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
            @Injectable TransactionState txnState,
            @Mocked Locker locker,
            @Injectable Database db,
            @Injectable OlapTable table) throws Exception {
        // A retry replaces the attempt while it builds its loading tasks, and then building fails. The failure
        // belongs to the replaced attempt and must not cancel the job, which now runs the new attempt.
        AttemptHooks hooks = new AttemptHooks();
        BrokerLoadJob job = newJobOfOneTable(globalTransactionMgr, txnState, db, table, hooks);
        long replacedPendingTaskId = currentPendingTaskId(job);
        hooks.onPrepareLoadingTask = () -> {
            retry(job, txnState);
            throw new LoadException("synthetic plan failure of the replaced attempt");
        };

        job.onTaskFinished(pendingTaskResult(replacedPendingTaskId));

        assertOnlyNewPendingAttempt(job, replacedPendingTaskId);
    }

    @Test
    public void testFailureOfCurrentAttemptWhileBuildingCancelsTheJob(
            @Mocked GlobalTransactionMgr globalTransactionMgr,
            @Injectable TransactionState txnState,
            @Mocked Locker locker,
            @Injectable Database db,
            @Injectable OlapTable table) throws Exception {
        // Control for the test above: without a retry, a failure to build the loading tasks still cancels the job.
        AttemptHooks hooks = new AttemptHooks();
        BrokerLoadJob job = newJobOfOneTable(globalTransactionMgr, txnState, db, table, hooks);
        hooks.onPrepareLoadingTask = () -> {
            throw new LoadException("synthetic plan failure");
        };

        job.onTaskFinished(pendingTaskResult(currentPendingTaskId(job)));

        Assertions.assertEquals(JobState.CANCELLED, job.getState());
        Assertions.assertTrue(hooks.submittedLoadingTaskIds.isEmpty());
    }

    @Test
    public void testAttemptRegistersAndSubmitsItsLoadingTasks(@Mocked GlobalTransactionMgr globalTransactionMgr,
                                                             @Injectable TransactionState txnState,
                                                             @Mocked Locker locker,
                                                             @Injectable Database db,
                                                             @Injectable OlapTable table) throws Exception {
        // Control for the tests above: without a retry, the attempt registers and submits its loading task.
        AttemptHooks hooks = new AttemptHooks();
        BrokerLoadJob job = newJobOfOneTable(globalTransactionMgr, txnState, db, table, hooks);
        long pendingTaskId = currentPendingTaskId(job);

        job.onTaskFinished(pendingTaskResult(pendingTaskId));

        Assertions.assertEquals(JobState.LOADING, job.getState());
        Assertions.assertEquals(FIRST_TXN_ID, job.getTransactionId());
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
            public void logEndLoadJob(LoadJobFinalOperation loadJobFinalOperation) {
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
