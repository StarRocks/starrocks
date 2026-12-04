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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/load/loadv2/BrokerLoadJob.java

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

import com.google.common.base.Joiner;
import com.google.common.collect.Lists;
import com.starrocks.analysis.BrokerDesc;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Table;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.DataQualityException;
import com.starrocks.common.DdlException;
import com.starrocks.common.DuplicatedRequestException;
import com.starrocks.common.LabelAlreadyUsedException;
import com.starrocks.common.LoadException;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.common.util.LoadPriority;
import com.starrocks.common.util.LogBuilder;
import com.starrocks.common.util.LogKey;
import com.starrocks.common.util.ThreadUtil;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.load.BrokerFileGroup;
import com.starrocks.load.BrokerFileGroupAggInfo.FileGroupAggKey;
import com.starrocks.load.EtlJobType;
import com.starrocks.load.FailMsg;
import com.starrocks.metric.MetricRepo;
import com.starrocks.metric.TableMetricsEntity;
import com.starrocks.metric.TableMetricsRegistry;
import com.starrocks.persist.AlterLoadJobOperationLog;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.QeProcessorImpl;
import com.starrocks.qe.scheduler.Coordinator;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.service.FrontendOptions;
import com.starrocks.sql.ast.AlterLoadStmt;
import com.starrocks.sql.ast.LoadStmt;
import com.starrocks.sql.ast.UserIdentity;
import com.starrocks.task.PriorityLeaderTask;
import com.starrocks.thrift.TLoadJobType;
import com.starrocks.thrift.TPartialUpdateMode;
import com.starrocks.thrift.TReportExecStatusParams;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.transaction.CommitRateExceededException;
import com.starrocks.transaction.GlobalTransactionMgr;
import com.starrocks.transaction.RunningTxnExceedException;
import com.starrocks.transaction.TabletCommitInfo;
import com.starrocks.transaction.TabletFailInfo;
import com.starrocks.transaction.TransactionState;
import com.starrocks.transaction.TransactionState.TxnCoordinator;
import com.starrocks.transaction.TransactionState.TxnSourceType;
import com.starrocks.warehouse.WarehouseIdleChecker;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.List;
import java.util.Map;

/**
 * There are 3 steps in BrokerLoadJob: BrokerPendingTask, LoadLoadingTask, CommitAndPublishTxn.
 * Step1: BrokerPendingTask will be created on method of unprotectedExecuteJob.
 * Step2: LoadLoadingTasks will be created by the method of onTaskFinished when BrokerPendingTask is finished.
 * Step3: CommitAndPublicTxn will be called by the method of onTaskFinished when all of LoadLoadingTasks are finished.
 */
public class BrokerLoadJob extends BulkLoadJob {

    private static final Logger LOG = LogManager.getLogger(BrokerLoadJob.class);
    private ConnectContext context;
    private List<LoadLoadingTask> newLoadingTasks = Lists.newArrayList();
    private long writeDurationMs = 0;
    private LoadStmt stmt;

    // only for log replay
    public BrokerLoadJob() {
        super();
        this.jobType = EtlJobType.BROKER;
    }

    // for ut
    public void setConnectContext(ConnectContext context) {
        this.context = context;
    }

    public BrokerLoadJob(long dbId, String label, BrokerDesc brokerDesc, LoadStmt stmt, ConnectContext context)
            throws MetaNotFoundException {
        super(dbId, label, stmt != null ? stmt.getOrigStmt() : null);
        this.timeoutSecond = Config.broker_load_default_timeout_second;
        this.brokerDesc = brokerDesc;
        this.jobType = EtlJobType.BROKER;
        this.context = context;
        this.stmt = stmt;
        if (context != null) {
            this.warehouseId = context.getCurrentWarehouseId();
        }
    }

    @Override
    public void beginTxn()
            throws LabelAlreadyUsedException, RunningTxnExceedException, AnalysisException, DuplicatedRequestException {
        MetricRepo.COUNTER_LOAD_ADD.increase(1L);
        transactionId = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                .beginTransaction(dbId, Lists.newArrayList(fileGroupAggInfo.getAllTableIds()), label, null,
                        new TxnCoordinator(TxnSourceType.FE, FrontendOptions.getLocalHostAddress()),
                        TransactionState.LoadJobSourceType.BATCH_LOAD_JOB, id,
                        timeoutSecond, computeResource);
    }

    @Override
    public void alterJob(AlterLoadStmt stmt) throws DdlException {
        writeLock();

        try {
            if (stmt.getAnalyzedJobProperties().containsKey(LoadStmt.PRIORITY)) {
                priority = LoadPriority.priorityByName(stmt.getAnalyzedJobProperties().get(LoadStmt.PRIORITY));
                AlterLoadJobOperationLog log = new AlterLoadJobOperationLog(id,
                        stmt.getAnalyzedJobProperties());
                GlobalStateMgr.getCurrentState().getEditLog().logAlterLoadJob(log);

                for (LoadTask loadTask : newLoadingTasks) {
                    GlobalStateMgr.getCurrentState().getLoadingLoadTaskScheduler().updatePriority(
                            loadTask.getSignature(),
                            priority);
                }
            }

        } finally {
            writeUnlock();
        }

    }

    @Override
    public void replayAlterJob(AlterLoadJobOperationLog log) {
        if (log.getJobProperties().containsKey(LoadStmt.PRIORITY)) {
            priority = LoadPriority.priorityByName(log.getJobProperties().get(LoadStmt.PRIORITY));
        }
    }

    @Override
    protected void unprotectedExecuteJob() throws LoadException {
        LoadTask task = new BrokerLoadPendingTask(this, fileGroupAggInfo.getAggKeyToFileGroups(), brokerDesc);
        idToTasks.put(task.getSignature(), task);
        submitTask(GlobalStateMgr.getCurrentState().getPendingLoadTaskScheduler(), task);
    }

    /**
     * Situation1: When attachment is instance of BrokerPendingTaskAttachment, this method is called by broker pending task.
     * LoadLoadingTask will be created after BrokerPendingTask is finished.
     * Situation2: When attachment is instance of BrokerLoadingTaskAttachment, this method is called by LoadLoadingTask.
     * CommitTxn will be called after all of LoadingTasks are finished.
     *
     * @param attachment
     */
    @Override
    public void onTaskFinished(TaskAttachment attachment) {
        if (attachment instanceof BrokerPendingTaskAttachment) {
            onPendingTaskFinished((BrokerPendingTaskAttachment) attachment);
        } else if (attachment instanceof BrokerLoadingTaskAttachment) {
            onLoadingTaskFinished((BrokerLoadingTaskAttachment) attachment);
        }
    }

    /**
     * step1: divide job into loading task
     * step2: init the plan of task
     * step3: submit tasks into loadingTaskExecutor
     *
     * @param attachment BrokerPendingTaskAttachment
     */
    private void onPendingTaskFinished(BrokerPendingTaskAttachment attachment) {
        long attemptTxnId;
        writeLock();
        try {
            // check if job has been cancelled
            if (isTxnDone()) {
                LOG.warn(new LogBuilder(LogKey.LOAD_JOB, id)
                        .add("state", state)
                        .add("error_msg", "this task will be ignored when job is: " + state)
                        .build());
                return;
            }

            if (finishedTaskIds.contains(attachment.getTaskId())) {
                LOG.warn(new LogBuilder(LogKey.LOAD_JOB, id)
                        .add("task_id", attachment.getTaskId())
                        .add("error_msg", "this is a duplicated callback of pending task "
                                + "when broker already has loading task")
                        .build());
                return;
            }

            // A retry clears idToTasks, begins a new transaction and registers a new pending task. A pending task of
            // the replaced attempt that finishes afterwards must neither count toward the new attempt nor build
            // loading tasks for its transaction.
            if (!idToTasks.containsKey(attachment.getTaskId())) {
                LOG.warn(new LogBuilder(LogKey.LOAD_JOB, id)
                        .add("task_id", attachment.getTaskId())
                        .add("error_msg", "ignore the pending task of a previous attempt")
                        .build());
                return;
            }

            // add task id into finishedTaskIds
            finishedTaskIds.add(attachment.getTaskId());
            attemptTxnId = transactionId;
        } finally {
            writeUnlock();
        }

        try {
            Database db = getDb();
            createLoadingTask(db, attachment, attemptTxnId);
        } catch (Exception e) {
            LOG.warn(new LogBuilder(LogKey.LOAD_JOB, id)
                    .add("database_id", dbId)
                    .add("error_msg", "Failed to divide job into loading task.")
                    .build(), e);
            cancelAttemptOfPendingTask(attachment.getTaskId(),
                    new FailMsg(FailMsg.CancelType.ETL_RUN_FAIL, e.getMessage()));
        }
    }

    /**
     * Cancel the job for a failure of the attempt that pending task {@code pendingTaskId} started. A retry replaces
     * the pending task, so if it is no longer registered, the failure belongs to a replaced attempt and says nothing
     * about the current one: it is only logged.
     */
    private void cancelAttemptOfPendingTask(long pendingTaskId, FailMsg failMsg) {
        writeLock();
        try {
            if (isTxnDone() || !idToTasks.containsKey(pendingTaskId)) {
                LOG.warn(new LogBuilder(LogKey.LOAD_JOB, id)
                        .add("task_id", pendingTaskId)
                        .add("state", state)
                        .add("error_msg", "ignore the failure of a previous attempt: " + failMsg.getMsg())
                        .build());
                return;
            }
            unprotectedExecuteCancel(failMsg, true);
            logFinalOperation();
        } finally {
            writeUnlock();
        }
    }

    /**
     * Build the loading tasks of the attempt of transaction {@code attemptTxnId}, register them, and submit them.
     * Building runs without the job lock and a retry can replace the attempt meanwhile, so the tasks are built into
     * a local list and registered all at once by {@link #registerLoadingTasks}, only if the attempt is still current.
     */
    private void createLoadingTask(Database db, BrokerPendingTaskAttachment attachment, long attemptTxnId)
            throws StarRocksException {
        List<LoadLoadingTask> attemptTasks = Lists.newArrayList();
        // divide job into broker loading task by table
        Locker locker = new Locker();
        locker.lockDatabase(db.getId(), LockType.READ);
        try {
            for (Map.Entry<FileGroupAggKey, List<BrokerFileGroup>> entry : fileGroupAggInfo.getAggKeyToFileGroups()
                    .entrySet()) {
                FileGroupAggKey aggKey = entry.getKey();
                List<BrokerFileGroup> brokerFileGroups = entry.getValue();
                long tableId = aggKey.getTableId();
                OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tableId);
                if (table == null) {
                    LOG.warn(new LogBuilder(LogKey.LOAD_JOB, id)
                            .add("database_id", dbId)
                            .add("table_id", tableId)
                            .add("error_msg", "Failed to divide job into loading task when table not found")
                            .build());
                    throw new MetaNotFoundException("Failed to divide job into loading task when table "
                            + tableId + " not found");
                }

                if (context == null) {
                    context = new ConnectContext();
                    context.setDatabase(db.getFullName());
                    if (sessionVariables.get(CURRENT_QUALIFIED_USER_KEY) != null) {
                        context.setQualifiedUser(sessionVariables.get(CURRENT_QUALIFIED_USER_KEY));
                        context.setCurrentUserIdentity(UserIdentity.fromString(sessionVariables.get(CURRENT_USER_IDENT_KEY)));
                        context.setCurrentRoleIds(UserIdentity.fromString(sessionVariables.get(CURRENT_USER_IDENT_KEY)));
                    } else {
                        throw new DdlException("Failed to divide job into loading task when user is null");
                    }
                }

                TPartialUpdateMode mode = TPartialUpdateMode.UNKNOWN_MODE;
                if (partialUpdateMode.equals("column")) {
                    mode = TPartialUpdateMode.COLUMN_UPSERT_MODE;
                } else if (partialUpdateMode.equals("auto")) {
                    mode = TPartialUpdateMode.AUTO_MODE;
                } else if (partialUpdateMode.equals("row")) {
                    mode = TPartialUpdateMode.ROW_MODE;
                }
                TUniqueId loadId = UUIDUtil.genTUniqueId();

                LoadLoadingTask task = new LoadLoadingTask.Builder()
                        .setDb(db)
                        .setTable(table)
                        .setBrokerDesc(brokerDesc)
                        .setFileGroups(brokerFileGroups)
                        .setJobDeadlineMs(getDeadlineMs())
                        .setExecMemLimit(loadMemLimit)
                        .setStrictMode(strictMode)
                        .setTxnId(attemptTxnId)
                        .setCallback(this)
                        .setTimezone(timezone).setTimeoutS(timeoutSecond)
                        .setCreateTimestamp(createTimestamp)
                        .setPartialUpdate(partialUpdate)
                        .setMergeConditionStr(mergeCondition)
                        .setSessionVariables(sessionVariables)
                        .setContext(context)
                        .setLoadJobType(TLoadJobType.BROKER)
                        .setPriority(priority)
                        .setOriginStmt(originStmt)
                        .setLoadStmt(stmt)
                        .setPartialUpdateMode(mode)
                        .setFileStatusList(attachment.getFileStatusByTable(aggKey))
                        .setFileNum(attachment.getFileNumByTable(aggKey))
                        .setLoadId(loadId)
                        .setJSONOptions(jsonOptions)
                        .setComputeResource(computeResource)
                        .build();

                task.prepare();
                attemptTasks.add(task);

                // save all related tables and rollups in transaction state
                TransactionState txnState =
                        GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getTransactionState(dbId, attemptTxnId);
                if (txnState == null) {
                    throw new StarRocksException("txn does not exist: " + attemptTxnId);
                }
                txnState.addTableIndexes(table);
            }

        } finally {
            locker.unLockDatabase(db.getId(), LockType.READ);
        }

        if (!registerLoadingTasks(attemptTxnId, attemptTasks)) {
            return;
        }
        // Submit task outside the database lock, cause it may take a while if task queue is full. Submit this
        // attempt's own tasks: newLoadingTasks is shared with any retry that replaces this attempt meanwhile.
        for (LoadTask loadTask : attemptTasks) {
            // A retry can replace this attempt while submit() blocks. Its remaining tasks would run against the
            // aborted transaction, and the retry, which cancels the registered tasks, can no longer reach them.
            if (!isCurrentAttempt(attemptTxnId)) {
                LOG.warn(new LogBuilder(LogKey.LOAD_JOB, id)
                        .add("txn_id", attemptTxnId)
                        .add("error_msg", "stop submitting the loading tasks of a previous attempt")
                        .build());
                return;
            }
            submitTask(GlobalStateMgr.getCurrentState().getLoadingLoadTaskScheduler(), loadTask);
        }
    }

    /**
     * Register the loading tasks built for transaction {@code attemptTxnId}, all at once under the job write lock,
     * if the job is still loading in that transaction. Registering a task of a replaced attempt would let it count
     * toward the next attempt, and registering one task at a time would let the first of them finish, and complete
     * the attempt, before the rest are registered. Returns {@code false} when the attempt was replaced; its tasks
     * must not be submitted.
     */
    private boolean registerLoadingTasks(long attemptTxnId, List<LoadLoadingTask> tasks) {
        writeLock();
        try {
            if (transactionId != attemptTxnId || state != JobState.LOADING) {
                LOG.warn(new LogBuilder(LogKey.LOAD_JOB, id)
                        .add("txn_id", attemptTxnId)
                        .add("state", state)
                        .add("error_msg", "discard the loading tasks of a previous attempt")
                        .build());
                return false;
            }
            for (LoadLoadingTask task : tasks) {
                idToTasks.put(task.getSignature(), task);
                loadIds.add(DebugUtil.printId(task.getLoadId()));
                newLoadingTasks.add(task);
            }
            return true;
        } finally {
            writeUnlock();
        }
    }

    /**
     * A retry clears idToTasks and registers the next attempt's tasks, both under the job write lock, so a task
     * that is not registered belongs to an attempt that a retry has replaced. A cancel clears idToTasks as well.
     */
    @Override
    public boolean isTaskOfCurrentAttempt(long taskId) {
        return idToTasks.containsKey(taskId);
    }

    @Override
    public void afterAborted(TransactionState txnState, boolean txnOperated, String txnStatusChangeReason) {
        if (!txnOperated) {
            return;
        }
        writeLock();
        try {
            // check if job has been completed
            if (isTxnDone()) {
                LOG.warn(new LogBuilder(LogKey.LOAD_JOB, id)
                        .add("state", state)
                        .add("error_msg", "this task will be ignored when job is: " + state)
                        .build());
                WarehouseIdleChecker.updateJobLastFinishTime(warehouseId,
                        "BrokerLoad: jobId[" + id + "] label[" + label + "]");
                return;
            }

            FailMsg failMsg = new FailMsg(FailMsg.CancelType.LOAD_RUN_FAIL, txnStatusChangeReason);
            boolean needRetry = isRetryable(failMsg);
            if (!needRetry) {
                // record attachment in load job
                unprotectUpdateLoadingStatus(txnState);
                // cancel load job
                unprotectedExecuteCancel(failMsg, true);
                return;
            }

            failMsg.setMsg(txnStatusChangeReason + ". Retry again");
            LOG.warn("broker load job {} with txn id {} failed. start retry, remaining retry time: {}",
                    id, txnState.getTransactionId(), retryTime);
            retryTime--;
            unprotectedClearTasksBeforeRetry(failMsg);
            try {
                state = JobState.PENDING;
                unprotectedExecute();
            } catch (Exception e) {
                cancelJobWithoutCheck(new FailMsg(FailMsg.CancelType.ETL_RUN_FAIL, e.getMessage()), true, true);
            }
        } finally {
            writeUnlock();
        }
    }

    @Override
    public void afterVisible(TransactionState txnState, boolean txnOperated) {
        super.afterVisible(txnState, txnOperated);
        WarehouseIdleChecker.updateJobLastFinishTime(warehouseId, "BrokerLoad: jobId[" + id + "] label[" + label + "]");
    }

    /**
     * This method is used to replay the cancelled state of load job
     *
     * @param txnState
     */
    @Override
    public void replayOnAborted(TransactionState txnState) {
        writeLock();
        try {
            replayTxnAttachment(txnState);
            failMsg = new FailMsg(FailMsg.CancelType.LOAD_RUN_FAIL, txnState.getReason());
            finishTimestamp = txnState.getFinishTime();
            state = JobState.CANCELLED;
            if (!isRetryable(failMsg)) {
                GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getCallbackFactory().removeCallback(id);
                return;
            }
            retryTime--;
        } finally {
            writeUnlock();
        }
    }

    @Override
    protected void reset() {
        super.reset();
        if (context != null) {
            context.setStartTime();
            createTimestamp = context.getStartTime();
        }
    }

    protected void unprotectedClearTasksBeforeRetry(FailMsg failMsg) {
        // get load ids of all loading tasks, we will cancel their coordinator process later
        List<TUniqueId> loadIds = Lists.newArrayList();
        for (PriorityLeaderTask loadTask : idToTasks.values()) {
            if (loadTask instanceof LoadLoadingTask) {
                loadIds.add(((LoadLoadingTask) loadTask).getLoadId());
            }
        }
        newLoadingTasks.clear();
        reset();

        this.failMsg = null; // when retry, user should not see previous fail msg
        this.progress = 0; // reset progress
        // cancel all running coordinators, so that the scheduler's worker thread will be released
        for (TUniqueId loadId : loadIds) {
            Coordinator coordinator = QeProcessorImpl.INSTANCE.getCoordinator(loadId);
            if (coordinator != null) {
                coordinator.cancel(failMsg.getMsg());
            }
        }
    }

    private void onLoadingTaskFinished(BrokerLoadingTaskAttachment attachment) {
        // The commit below runs after the job lock is released and may sleep on commit throttling. A retry can
        // replace this attempt meanwhile, so commit with the transaction, commit infos and data quality of the
        // attempt that made the decision, never with whatever the job holds when the commit runs.
        long attemptTxnId;
        List<TabletCommitInfo> attemptCommitInfos;
        List<TabletFailInfo> attemptFailInfos;
        boolean attemptDataQualified;
        writeLock();
        try {
            // check if job has been cancelled
            if (isTxnDone()) {
                LOG.warn(new LogBuilder(LogKey.LOAD_JOB, id)
                        .add("state", state)
                        .add("error_msg", "this task will be ignored when job is: " + state)
                        .build());
                return;
            }

            // check if task has been finished
            if (finishedTaskIds.contains(attachment.getTaskId())) {
                LOG.warn(new LogBuilder(LogKey.LOAD_JOB, id)
                        .add("task_id", attachment.getTaskId())
                        .add("error_msg", "this is a duplicated callback of loading task").build());
                return;
            }

            // A retry clears idToTasks, but cancelling the previous attempt's coordinators does not
            // stop a loading task that is about to finish, so it can still report here. Its commit
            // infos belong to the aborted transaction. Counting it would commit the current
            // transaction before the current attempt's own loading tasks finish, and publish would
            // then fail with "rowset not found" on every replica.
            if (!idToTasks.containsKey(attachment.getTaskId())) {
                LOG.warn(new LogBuilder(LogKey.LOAD_JOB, id)
                        .add("task_id", attachment.getTaskId())
                        .add("txn_id", transactionId)
                        .add("error_msg", "ignore the loading task of a previous attempt").build());
                return;
            }

            // update loading status
            finishedTaskIds.add(attachment.getTaskId());
            updateLoadingStatus(attachment);

            // begin commit txn when all of loading tasks have been finished
            if (finishedTaskIds.size() != idToTasks.size()) {
                return;
            }
            attemptTxnId = transactionId;
            attemptCommitInfos = Lists.newArrayList(commitInfos);
            attemptFailInfos = Lists.newArrayList(failInfos);
            // A retry resets the loading counters, so read them under the lock as well.
            attemptDataQualified = checkDataQuality();
        } finally {
            writeUnlock();
        }

        if (LOG.isDebugEnabled()) {
            LOG.debug(new LogBuilder(LogKey.LOAD_JOB, id)
                    .add("commit_infos", Joiner.on(",").join(attemptCommitInfos))
                    .build());
        }

        // check data quality
        if (!attemptDataQualified) {
            cancelAttempt(attemptTxnId,
                    new FailMsg(FailMsg.CancelType.ETL_QUALITY_UNSATISFIED,
                            DataQualityException.QUALITY_FAIL_MSG +
                                    ". You can find detailed error message from running `TrackingSQL`."));
            return;
        }
        Database db = null;
        try {
            db = getDb();
        } catch (MetaNotFoundException e) {
            LOG.warn(new LogBuilder(LogKey.LOAD_JOB, id)
                    .add("database_id", dbId)
                    .add("error_msg", "db has been deleted when job is loading")
                    .build(), e);
            cancelAttempt(attemptTxnId, new FailMsg(FailMsg.CancelType.LOAD_RUN_FAIL, e.getMessage()));
            return;
        }
        while (true) {
            if (!isCurrentAttempt(attemptTxnId)) {
                LOG.warn(new LogBuilder(LogKey.LOAD_JOB, id)
                        .add("txn_id", attemptTxnId)
                        .add("error_msg", "skip committing the transaction of a previous attempt")
                        .build());
                return;
            }
            try {
                commitTransactionUnderDatabaseLock(db, attemptTxnId, attemptCommitInfos, attemptFailInfos);
                break;
            } catch (CommitRateExceededException e) {
                // Sleep and retry.
                ThreadUtil.sleepAtLeastIgnoreInterrupts(Math.max(e.getAllowCommitTime() - System.currentTimeMillis(), 0));
            } catch (StarRocksException e) {
                cancelAttempt(attemptTxnId, new FailMsg(FailMsg.CancelType.LOAD_RUN_FAIL, e.getMessage()));
                break;
            }
        }
    }

    private boolean isCurrentAttempt(long attemptTxnId) {
        readLock();
        try {
            return transactionId == attemptTxnId && !isTxnDone();
        } finally {
            readUnlock();
        }
    }

    /**
     * Cancel the job for a failure that belongs to the attempt of transaction {@code attemptTxnId}. If a retry has
     * already replaced that attempt, the failure says nothing about the current attempt and is only logged.
     */
    private void cancelAttempt(long attemptTxnId, FailMsg failMsg) {
        writeLock();
        try {
            if (transactionId != attemptTxnId || isTxnDone()) {
                LOG.warn(new LogBuilder(LogKey.LOAD_JOB, id)
                        .add("txn_id", attemptTxnId)
                        .add("error_msg", "ignore the failure of a previous attempt: " + failMsg.getMsg())
                        .build());
                return;
            }
            unprotectedExecuteCancel(failMsg, true);
            logFinalOperation();
        } finally {
            writeUnlock();
        }
    }

    private void commitTransactionUnderDatabaseLock(Database db, long txnId, List<TabletCommitInfo> txnCommitInfos,
                                                    List<TabletFailInfo> txnFailInfos) throws StarRocksException {
        LOG.info(new LogBuilder(LogKey.LOAD_JOB, id)
                .add("txn_id", txnId)
                .add("msg", "Load job try to commit txn")
                .build());
        // Update the write duration before committing the transaction.
        GlobalTransactionMgr transactionMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
        TransactionState transactionState = transactionMgr.getTransactionState(dbId, txnId);
        if (transactionState != null) {
            transactionState.setWriteDurationMs(writeDurationMs);
        }

        List<Long> tableIdList = transactionState.getTableIdList();
        Locker locker = new Locker();
        locker.lockTablesWithIntensiveDbLock(db.getId(), tableIdList, LockType.WRITE);
        try {
            transactionMgr.commitTransaction(dbId, txnId, txnCommitInfos, txnFailInfos,
                    new LoadJobFinalOperation(id, loadingStatus, progress, loadStartTimestamp, finishTimestamp, state,
                            failMsg));

            MetricRepo.COUNTER_LOAD_FINISHED.increase(1L);
            // collect table-level metrics
            loadingStatus.travelTableCounters(kv -> {
                TableMetricsEntity entity = TableMetricsRegistry.getInstance().getMetricsEntity(kv.getKey());
                if (kv.getValue().containsKey(TableMetricsEntity.TABLE_LOAD_BYTES)) {
                    entity.counterBrokerLoadBytesTotal
                            .increase(kv.getValue().get(TableMetricsEntity.TABLE_LOAD_BYTES));
                }
                if (kv.getValue().containsKey(TableMetricsEntity.TABLE_LOAD_ROWS)) {
                    entity.counterBrokerLoadRowsTotal
                            .increase(kv.getValue().get(TableMetricsEntity.TABLE_LOAD_ROWS));
                }
                if (kv.getValue().containsKey(TableMetricsEntity.TABLE_LOAD_FINISHED)) {
                    entity.counterBrokerLoadFinishedTotal
                            .increase(kv.getValue().get(TableMetricsEntity.TABLE_LOAD_FINISHED));
                }
            });
        } finally {
            locker.unLockTablesWithIntensiveDbLock(db.getId(), tableIdList, LockType.WRITE);
        }
    }

    private void updateLoadingStatus(BrokerLoadingTaskAttachment attachment) {
        loadingStatus.replaceCounter(DPP_ABNORMAL_ALL,
                increaseCounter(DPP_ABNORMAL_ALL, attachment.getCounter(DPP_ABNORMAL_ALL)));
        loadingStatus.replaceCounter(DPP_NORMAL_ALL,
                increaseCounter(DPP_NORMAL_ALL, attachment.getCounter(DPP_NORMAL_ALL)));
        loadingStatus.replaceCounter(UNSELECTED_ROWS,
                increaseCounter(UNSELECTED_ROWS, attachment.getCounter(UNSELECTED_ROWS)));
        if (attachment.getTrackingUrl() != null) {
            loadingStatus.setTrackingUrl(attachment.getTrackingUrl());
        }
        if (!attachment.getRejectedRecordPaths().isEmpty()) {
            loadingStatus.setRejectedRecordPaths(attachment.getRejectedRecordPaths());
        }
        writeDurationMs += attachment.getWriteDurationMs();
        commitInfos.addAll(attachment.getCommitInfoList());
        failInfos.addAll(attachment.getFailInfoList());
        progress = (int) ((double) finishedTaskIds.size() / idToTasks.size() * 100);
        if (progress == 100) {
            loadingStatus.getLoadStatistic().setLoadFinish();
            progress = 99;
        }
        // collect table-level metrics
        LoadTask task = idToTasks.get(attachment.getTaskId());
        if (!(task instanceof LoadLoadingTask)) {
            return;
        }
        Table table = ((LoadLoadingTask) task).getTargetTable();
        if (null == table) {
            return;
        }
        long tableId = table.getId();
        if (attachment.getCounters().containsKey(DPP_NORMAL_ALL)) {
            loadingStatus.increaseTableCounter(tableId, TableMetricsEntity.TABLE_LOAD_ROWS,
                    Long.parseLong(attachment.getCounter(DPP_NORMAL_ALL)));
        }
        if (attachment.getCounters().containsKey(LOADED_BYTES)) {
            loadingStatus.increaseTableCounter(tableId, TableMetricsEntity.TABLE_LOAD_BYTES,
                    Long.parseLong(attachment.getCounter(LOADED_BYTES)));
        }
        loadingStatus.increaseTableCounter(tableId, TableMetricsEntity.TABLE_LOAD_FINISHED, 1L);
    }

    @Override
    public void updateProgress(TReportExecStatusParams params) {
        writeLock();
        try {
            super.updateProgress(params);
            if (!loadingStatus.getLoadStatistic().getLoadFinish()) {
                if (jobType == EtlJobType.BROKER) {
                    progress = (int) ((double) loadingStatus.getLoadStatistic().sourceScanBytes() /
                            loadingStatus.getLoadStatistic().totalFileSize() * 100);
                } else {
                    progress = (int) ((double) loadingStatus.getLoadStatistic().totalSourceLoadBytes() /
                            loadingStatus.getLoadStatistic().totalFileSize() * 100);
                }
                if (progress >= 100) {
                    progress = 99;
                }
            }
        } finally {
            writeUnlock();
        }
    }

    private String increaseCounter(String key, String deltaValue) {
        long value = 0;
        if (loadingStatus.getCounters().containsKey(key)) {
            value = Long.valueOf(loadingStatus.getCounters().get(key));
        }
        if (deltaValue != null) {
            value += Long.valueOf(deltaValue);
        }
        return String.valueOf(value);
    }

    @Override
    protected void updateTabletFailInfos(TaskAttachment attachment) {
        if (attachment instanceof BrokerLoadingTaskAttachment) {
            failInfos.addAll(((BrokerLoadingTaskAttachment) attachment).getFailInfoList());
        }
    }
}
