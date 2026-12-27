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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/load/routineload/RoutineLoadTaskInfo.java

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

package com.starrocks.load.routineload;

import com.google.common.base.Joiner;
import com.google.common.base.Objects;
import com.google.common.collect.Lists;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.load.streamload.StreamLoadTask;
import com.starrocks.metric.MetricRepo;
import com.starrocks.qe.scheduler.Coordinator;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.service.FrontendOptions;
import com.starrocks.thrift.TRoutineLoadTask;
import com.starrocks.transaction.TransactionState;
import com.starrocks.transaction.TransactionState.TxnCoordinator;
import com.starrocks.transaction.TransactionState.TxnSourceType;
import com.starrocks.transaction.TransactionStatus;
import com.starrocks.warehouse.Warehouse;
import com.starrocks.warehouse.cngroup.ComputeResource;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * Routine load task info is the task info include the only id (signature).
 * For the kafka type of task info, it also include partitions which will be obtained data in this task.
 * The routine load task info and routine load task are the same thing logically.
 * Differently, routine load task is a agent task include backendId which will execute this task.
 */
public abstract class RoutineLoadTaskInfo {
    private static final Logger LOG = LogManager.getLogger(RoutineLoadTaskInfo.class);

    public static final long INVALID_BE_ID = -1L;

    private RoutineLoadMgr routineLoadManager = GlobalStateMgr.getCurrentState().getRoutineLoadMgr();

    protected UUID id;
    protected long txnId = -1L;
    protected RoutineLoadJob job;

    private final long createTimeMs;
    // The time when the task is actually executed
    private long executeStartTimeMs = -1L;

    // The time when the task should be submitted to executed, this is advise time,
    // The actual execution time may be later than this time. A coordinated round may become due earlier, see
    // advanceTimeToExecute.
    private volatile long timeToExecuteMs;

    // the be id of previous task
    protected long previousBeId = INVALID_BE_ID;
    // the be id of this task
    protected long beId = INVALID_BE_ID;

    // last time this task being scheduled by RoutineLoadTaskScheduler
    protected long lastScheduledTime = -1;

    protected long taskScheduleIntervalMs;
    protected long timeoutMs;

    // this status will be set when corresponding transaction's status is changed.
    // so that user or other logic can know the status of the corresponding txn.
    protected TransactionStatus txnStatus = TransactionStatus.UNKNOWN;

    // record task schedule info
    protected String msg;

    protected String label;

    protected StreamLoadTask streamLoadTask = null;

    protected ComputeResource computeResource = WarehouseManager.DEFAULT_RESOURCE;

    // How the round of this task is executed, set when it is scheduled. A coordinated job's round may run in the
    // classic way when its nodes cannot run it coordinated.
    private volatile RoutineLoadExecutionMode executionPath;
    // a round executed in the coordinated way: the nodes of its instances, and its coordinator while it runs
    private volatile List<Long> instanceNodeIds = Collections.emptyList();
    private volatile Coordinator coordinator;
    // Whether the consumption of a coordinated round ended with every partition at its end. False when it stopped at
    // its consume time or size limit with data left, and the next round then starts at once.
    private volatile boolean roundReachedEnd = true;
    // Whether the job was behind its source when this coordinated round was created: the round then runs as soon as
    // it is scheduled, even if the source shows no new message at that instant (see readyToSchedule).
    private volatile boolean behindSource = false;
    // Whether the job had caught up with its source once this coordinated round finished consuming: what the source
    // held beyond it would take the round's own rate only a moment to consume. The parallelism follows it; null when
    // the round did not tell.
    private volatile Boolean caughtUpAfterRound;
    // whether the source held more beyond the round than the round consumed, and the rows and bytes per second the round
    // consumed, which tell how many instances the job needs
    private volatile boolean farBehindAfterRound;
    private volatile double roundRowsPerSecond;
    private volatile double roundBytesPerSecond;
    // a coordinated round: when its instances started, and how long they consume at most
    private volatile long roundStartMs = -1L;
    private volatile long roundConsumeMs = -1L;
    // whether the round consumed only about as long as a window's data takes, the job being caught up
    private volatile boolean roundDrainSized = false;
    // whether the round failed for running out of time, which backs off less, see CoordinatedRoundState.onRoundFailed
    private volatile boolean roundTimedOut = false;
    // The rounds of a coordinated job form a chain: a round starts from where the one before it stopped as soon as
    // that one's data is written, and consumes while that one waits to commit. A round commits only after the one
    // before it did, and is aborted with it. A round keeps only the commit outcome of the round before it, not that
    // round: a healthy job links its rounds for as long as it runs, and a link back to each round would keep every round
    // since the job was scheduled reachable.
    private volatile CompletableFuture<Boolean> previousRoundCommitted;
    private volatile RoutineLoadTaskInfo nextRound;
    // completes with true when the transaction of the round commits, and with false when it aborts
    private final CompletableFuture<Boolean> roundCommitted = new CompletableFuture<>();
    // set when the round before it aborted: the round then cannot commit
    private volatile boolean roundDoomed = false;
    // Set when an earlier abort took over recovery for this round and every round that depends on it:
    // the abort of this round then does not start the job over, see RoutineLoadJob.executeTaskOnTxnStatusChanged.
    private volatile boolean roundSuperseded = false;

    public RoutineLoadTaskInfo(UUID id, RoutineLoadJob job, long taskScheduleIntervalMs,
                               long timeToExecuteMs, long taskTimeoutMs) {
        this.id = id;
        this.job = job;
        this.createTimeMs = System.currentTimeMillis();
        this.taskScheduleIntervalMs = taskScheduleIntervalMs;
        this.timeoutMs = taskTimeoutMs;
        this.timeToExecuteMs = timeToExecuteMs;
    }

    public RoutineLoadTaskInfo(UUID id, RoutineLoadJob job, long taskSchedulerIntervalMs,
                               long timeToExecuteMs, long previousBeId, long taskTimeoutMs) {
        this(id, job, taskSchedulerIntervalMs, timeToExecuteMs, taskTimeoutMs);
        this.previousBeId = previousBeId;
    }

    public UUID getId() {
        return id;
    }

    public RoutineLoadJob getJob() {
        return job;
    }

    public long getJobId() {
        return job.getId();
    }

    public void setExecuteStartTimeMs(long executeStartTimeMs) {
        this.executeStartTimeMs = executeStartTimeMs;
    }

    public long getPreviousBeId() {
        return previousBeId;
    }

    public void setBeId(long beId) {
        this.beId = beId;
    }

    public long getBeId() {
        return beId;
    }

    public long getTxnId() {
        return txnId;
    }

    public String getLabel() {
        return label;
    }

    public boolean isRunning() {
        return executeStartTimeMs > 0;
    }

    public long getLastScheduledTime() {
        return lastScheduledTime;
    }

    public void setLastScheduledTime(long lastScheduledTime) {
        this.lastScheduledTime = lastScheduledTime;
    }

    public long getTaskScheduleIntervalMs() {
        return taskScheduleIntervalMs;
    }

    public long getTimeoutMs() {
        return timeoutMs;
    }

    public void setTxnStatus(TransactionStatus txnStatus) {
        this.txnStatus = txnStatus;
    }

    public TransactionStatus getTxnStatus() {
        return txnStatus;
    }

    public long getTimeToExecuteMs() {
        return timeToExecuteMs;
    }

    // makes a task due later due at nowMs; the scheduler checks a coordinated round that is not due yet again soon
    void advanceTimeToExecute(long nowMs) {
        if (timeToExecuteMs > nowMs) {
            timeToExecuteMs = nowMs;
        }
    }

    public void setMsg(String msg, boolean isError) {
        this.msg = msg;
        if (isError) {
            job.setOtherMsg(String.format("[task id: %s] [txn id: %s] %s", DebugUtil.printId(id), txnId, msg));
        }
    }

    public void setComputeResource(ComputeResource computeResource) {
        this.computeResource = computeResource;
    }

    public ComputeResource getComputeResource() {
        return computeResource;
    }

    public long getWarehouseId() {
        return computeResource.getWarehouseId();
    }

    // whether the job of this task runs in the coordinated execution mode
    public boolean isCoordinated() {
        return false;
    }

    public RoutineLoadExecutionMode getExecutionPath() {
        return executionPath;
    }

    public void setExecutionPath(RoutineLoadExecutionMode executionPath) {
        this.executionPath = executionPath;
    }

    // whether this task's round is executed by FE in the coordinated way, which owns its slots and its timeout
    public boolean isExecutedCoordinated() {
        return executionPath == RoutineLoadExecutionMode.COORDINATED;
    }

    public List<Long> getInstanceNodeIds() {
        return instanceNodeIds;
    }

    public void setInstanceNodeIds(List<Long> instanceNodeIds) {
        this.instanceNodeIds = instanceNodeIds;
    }

    public boolean isRoundReachedEnd() {
        return roundReachedEnd;
    }

    public void setRoundReachedEnd(boolean roundReachedEnd) {
        this.roundReachedEnd = roundReachedEnd;
    }

    public boolean isBehindSource() {
        return behindSource;
    }

    public void setBehindSource(boolean behindSource) {
        this.behindSource = behindSource;
    }

    public Boolean getCaughtUpAfterRound() {
        return caughtUpAfterRound;
    }

    public void setCaughtUpAfterRound(Boolean caughtUpAfterRound) {
        this.caughtUpAfterRound = caughtUpAfterRound;
    }

    public boolean isFarBehindAfterRound() {
        return farBehindAfterRound;
    }

    public void setFarBehindAfterRound(boolean farBehindAfterRound) {
        this.farBehindAfterRound = farBehindAfterRound;
    }

    public double getRoundRowsPerSecond() {
        return roundRowsPerSecond;
    }

    public double getRoundBytesPerSecond() {
        return roundBytesPerSecond;
    }

    public void setRoundRates(double rowsPerSecond, double bytesPerSecond) {
        this.roundRowsPerSecond = rowsPerSecond;
        this.roundBytesPerSecond = bytesPerSecond;
    }

    public long getRoundStartMs() {
        return roundStartMs;
    }

    public void setRoundStartMs(long roundStartMs) {
        this.roundStartMs = roundStartMs;
    }

    public long getRoundConsumeMs() {
        return roundConsumeMs;
    }

    public void setRoundConsumeMs(long roundConsumeMs) {
        this.roundConsumeMs = roundConsumeMs;
    }

    public boolean isRoundDrainSized() {
        return roundDrainSized;
    }

    public void setRoundDrainSized(boolean roundDrainSized) {
        this.roundDrainSized = roundDrainSized;
    }

    public boolean isRoundTimedOut() {
        return roundTimedOut;
    }

    public void setRoundTimedOut(boolean roundTimedOut) {
        this.roundTimedOut = roundTimedOut;
    }

    // completes with true when the round this one starts from commits, and with false when it aborts; null when this
    // round does not start from another one
    public CompletableFuture<Boolean> getPreviousRoundCommitted() {
        return previousRoundCommitted;
    }

    public RoutineLoadTaskInfo getNextRound() {
        return nextRound;
    }

    // links a coordinated round to the round that starts from where it stopped
    void linkNextRound(RoutineLoadTaskInfo next) {
        this.nextRound = next;
        next.previousRoundCommitted = this.roundCommitted;
    }

    public CompletableFuture<Boolean> getRoundCommitted() {
        return roundCommitted;
    }

    // whether the round cannot commit: a round it starts from aborted
    public boolean isRoundDoomed() {
        CompletableFuture<Boolean> previous = previousRoundCommitted;
        return roundDoomed || (previous != null && Boolean.FALSE.equals(previous.getNow(null)));
    }

    /**
     * Marks the round as one that must not commit, because a round it starts from aborted, and stops its instances
     * if they run: what they consumed follows offsets that will not be committed.
     */
    void doomRound(String reason) {
        roundDoomed = true;
        roundCommitted.complete(false);
        Coordinator running = coordinator;
        if (running != null) {
            try {
                running.cancel(reason);
            } catch (Exception e) {
                LOG.warn("failed to cancel the doomed routine load round {}", DebugUtil.printId(id), e);
            }
        }
    }

    public boolean isRoundSuperseded() {
        return roundSuperseded;
    }

    // marks the round as one whose abort only cleans up: an earlier abort already took over recovery
    void supersedeRound() {
        roundSuperseded = true;
    }

    public Coordinator getCoordinator() {
        return coordinator;
    }

    public void setCoordinator(Coordinator coordinator) {
        this.coordinator = coordinator;
    }

    public boolean isRunningTimeout() {
        if (txnStatus == TransactionStatus.COMMITTED || txnStatus == TransactionStatus.VISIBLE) {
            // the corresponding txn is already finished, this task can not be treated as timeout.
            return false;
        }

        if (isRunning() && System.currentTimeMillis() - executeStartTimeMs > timeoutMs) {
            LOG.info("task {} is timeout. start: {}, timeout: {}", DebugUtil.printId(id),
                    executeStartTimeMs, timeoutMs);
            return true;
        }
        return false;
    }

    abstract TRoutineLoadTask createRoutineLoadTask() throws StarRocksException;

    abstract boolean readyToExecute() throws StarRocksException;

    // Whether the scheduler runs the task now: the source has new data, or the job was behind its source when this
    // round was created. Under a continuous stream the next messages may just not have arrived at the instant the
    // round is scheduled, and waiting for the load interval then would delay every round. readyToExecute runs either
    // way, for the offsets it refreshes and the invalid offsets it reports.
    boolean readyToSchedule() throws StarRocksException {
        return readyToExecute() || behindSource;
    }

    public abstract boolean isProgressKeepUp(RoutineLoadProgress progress);

    // begin the txn of this task
    // throw exception if unrecoverable errors happen.
    public void beginTxn() throws Exception {
        // begin a txn for task
        MetricRepo.COUNTER_LOAD_ADD.increase(1L);

        //  label = job_name+job_id+task_id
        label = Joiner.on("-").join(job.getName(), job.getId(), DebugUtil.printId(id));

        txnId = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().beginTransaction(
                job.getDbId(), Lists.newArrayList(job.getTableId()), label, null,
                new TxnCoordinator(TxnSourceType.FE, FrontendOptions.getLocalHostAddress()),
                TransactionState.LoadJobSourceType.ROUTINE_LOAD_TASK, job.getId(),
                timeoutMs / 1000, computeResource);
    }

    public void afterCommitted(TransactionState txnState) throws StarRocksException {
        // StreamLoadTask is null, if not specify session variable `enable_profile = true`
        if (streamLoadTask != null) {
            streamLoadTask.afterCommitted(txnState);
        }
    }

    public void afterVisible(TransactionState txnState) throws StarRocksException {
        // StreamLoadTask is null, if not specify session variable `enable_profile = true`
        if (streamLoadTask != null) {
            streamLoadTask.afterVisible(txnState);
        }
    }

    public void afterAborted(TransactionState txnState, String txnStatusChangeReason) throws
            StarRocksException {
        // StreamLoadTask is null, if not specify session variable `enable_profile = true`
        if (streamLoadTask != null) {
            streamLoadTask.afterAborted(txnState, txnStatusChangeReason);
        }
    }

    public void setStreamLoadTask(StreamLoadTask streamLoadTask) {
        this.streamLoadTask = streamLoadTask;
    }

    public List<String> getTaskShowInfo() {
        List<String> row = Lists.newArrayList();
        row.add(DebugUtil.printId(id));
        row.add(String.valueOf(txnId));
        row.add(txnStatus.name());
        row.add(String.valueOf(job.getId()));
        row.add(TimeUtils.longToTimeString(createTimeMs));
        if (lastScheduledTime != -1L) {
            row.add(TimeUtils.longToTimeString(lastScheduledTime));
        } else {
            row.add("NULL");
        }
        if (executeStartTimeMs != -1L) {
            row.add(TimeUtils.longToTimeString(executeStartTimeMs));
        } else {
            row.add("NULL");
        }
        row.add(String.valueOf(timeoutMs / 1000));
        // a round executed in the coordinated way runs on several nodes; DataSourceProperties lists them all
        List<Long> nodeIds = instanceNodeIds;
        row.add(String.valueOf(isExecutedCoordinated() && !nodeIds.isEmpty() ? nodeIds.get(0) : beId));
        row.add(getTaskDataSourceProperties());
        if (msg == null) {
            row.add("NULL");
        } else {
            row.add(msg);
        }

        if (RunMode.getCurrentRunMode() == RunMode.SHARED_DATA) {
            // add warehouse in task info
            Warehouse warehouse = GlobalStateMgr.getCurrentState().getWarehouseMgr().getWarehouseAllowNull(getWarehouseId());
            if (warehouse == null) {
                row.add("NULL");
            } else {
                row.add(warehouse.getName());
            }
        }

        return row;
    }

    abstract String getTaskDataSourceProperties();

    abstract String dataSourceType();

    @Override
    public int hashCode() {
        return Objects.hashCode(id);
    }

    @Override
    public boolean equals(Object obj) {
        if (obj instanceof RoutineLoadTaskInfo) {
            RoutineLoadTaskInfo routineLoadTaskInfo = (RoutineLoadTaskInfo) obj;
            return this.id.toString().equals(routineLoadTaskInfo.getId().toString());
        } else {
            return false;
        }
    }
}
