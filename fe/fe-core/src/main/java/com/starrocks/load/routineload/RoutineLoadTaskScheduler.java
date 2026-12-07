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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/load/routineload/RoutineLoadTaskScheduler.java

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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Lists;
import com.google.common.collect.Queues;
import com.starrocks.common.Config;
import com.starrocks.common.InternalErrorCode;
import com.starrocks.common.LoadException;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.common.util.LeaderDaemon;
import com.starrocks.common.util.LogBuilder;
import com.starrocks.common.util.LogKey;
import com.starrocks.load.routineload.RoutineLoadJob.JobState;
import com.starrocks.rpc.ThriftConnectionPool;
import com.starrocks.rpc.ThriftRPCRequestExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.system.ComputeNode;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TRoutineLoadTask;
import com.starrocks.thrift.TStatus;
import com.starrocks.thrift.TStatusCode;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Routine load task scheduler is a function which allocate task to be.
 * Step1: update backend slot if interval more than BACKEND_SLOT_UPDATE_INTERVAL_MS
 * Step2: submit beIdToBatchTask when queue is empty
 * Step3: take a task from queue and schedule this task
 * <p>
 * The scheduler will be blocked in step3 till the queue receive a new task
 */
public class RoutineLoadTaskScheduler extends LeaderDaemon {

    private static final Logger LOG = LogManager.getLogger(RoutineLoadTaskScheduler.class);

    private static final long BACKEND_SLOT_UPDATE_INTERVAL_MS = 10000; // 10s
    private static final long SLOT_FULL_SLEEP_MS = 10000; // 10s
    private static final long POLL_TIMEOUT_SEC = 10; // 10s
    // a classic task that is not due yet is checked again every second
    private static final long CLASSIC_REQUEUE_DELAY_MS = 1000;
    // a coordinated task is put back when it is due, since its interval can be sub-second
    private static final long MIN_REQUEUE_DELAY_MS = 10;
    // a coordinated round that is not due yet is checked again after at most this long, as it may become due earlier
    @VisibleForTesting
    static final long COORDINATED_DUE_CHECK_MS = 500;

    private final RoutineLoadMgr routineLoadManager;
    private final LinkedBlockingQueue<RoutineLoadTaskInfo> needScheduleTasksQueue = Queues.newLinkedBlockingQueue();
    // wakes the scheduler that waits for a free task slot; counts the wake-ups so that none is missed
    private final Object slotsFreed = new Object();
    private long slotsFreedCount = 0;
    private volatile long lastSlotFullLogMs = 0;
    // Not final: shutdownNow() in onStopped() interrupts the delay-scheduler / dispatch pool
    // so their worker threads exit promptly on demotion; both are rebuilt by start() on
    // re-election.
    private volatile ScheduledExecutorService scheduledExecutorService = Executors.newSingleThreadScheduledExecutor();
    private volatile ExecutorService threadPool = Executors.newCachedThreadPool();

    private long lastBackendSlotUpdateTime = -1;

    @VisibleForTesting
    public RoutineLoadTaskScheduler() {
        super("routine-load-task-scheduler", 0);
        this.routineLoadManager = GlobalStateMgr.getCurrentState().getRoutineLoadMgr();
    }

    public RoutineLoadTaskScheduler(RoutineLoadMgr routineLoadManager) {
        super("routine-load-task-scheduler", 0);
        this.routineLoadManager = routineLoadManager;
    }

    @Override
    public synchronized void start() {
        // The re-activation cleanliness gate verifies both pools terminated before start() runs (onStopped
        // awaits their termination and only then clears isRunning), so there is no restart guard here -
        // just rebuild any pool a previous demotion shut down.
        if (scheduledExecutorService.isShutdown()) {
            scheduledExecutorService = Executors.newSingleThreadScheduledExecutor();
        }
        if (threadPool.isShutdown()) {
            threadPool = Executors.newCachedThreadPool();
        }
        super.start();
    }

    @Override
    protected void runAfterLeaseValid() throws InterruptedException {
        try {
            process();
        } catch (InterruptedException e) {
            // Rethrow so the LeaderDaemon loop's interrupt handling breaks promptly on stop; the
            // catch(Throwable) below would otherwise swallow it and dead-letter process()'s rethrow.
            throw e;
        } catch (Throwable e) {
            LOG.warn("Failed to process one round of RoutineLoadTaskScheduler", e);
        }
    }

    @Override
    protected void onStopped() {
        // Shut down both dispatch pools and wait until they actually terminate, so this worker does not
        // clear isRunning (at the tail of loop()) until they are quiescent - the re-activation gate reads
        // isRunning as the single quiescence signal. Only after both terminate do we clear the
        // leader-session bookkeeping: a delay-runnable could otherwise re-put to needScheduleTasksQueue
        // after a premature clear, and BE slot counts must be reset from a clean state (clearBeTaskSlot).
        shutdownNowAndAwaitTermination("RoutineLoadTaskScheduler.scheduledExecutorService", scheduledExecutorService);
        shutdownNowAndAwaitTermination("RoutineLoadTaskScheduler.threadPool", threadPool);
        // The task queue holds RoutineLoadTaskInfo refs that are leader-session bookkeeping. Dropping
        // them is safe because RoutineLoadScheduler.onStopped() restores every RUNNING job to its
        // durable NEED_SCHEDULE state, so the next leader re-divides those jobs into fresh tasks
        // (only NEED_SCHEDULE jobs are divided - a job left RUNNING would never regain its tasks).
        // The slot watermark is reset so the next leader re-queries BE slot capacity.
        needScheduleTasksQueue.clear();
        lastBackendSlotUpdateTime = -1;
        // Reset BE task-slot accounting from a clean state (updateBeTaskSlot() never resets an
        // already-known node's count, so a slot taken but not released across a demote/re-elect cycle
        // would otherwise leak as "no available be slot").
        routineLoadManager.clearBeTaskSlot();
    }

    // Package-private so same-package tests can verify interrupt propagation without reflection.
    void process() throws InterruptedException {
        updateBackendSlotIfNecessary();

        long freedBefore;
        synchronized (slotsFreed) {
            freedBefore = slotsFreedCount;
        }
        int idleSlotNum = routineLoadManager.getClusterIdleSlotNum();
        // scheduler will be blocked when there is no slot for task in cluster
        if (idleSlotNum <= 0) {
<<<<<<< HEAD
            LOG.warn("no available be slot to scheduler tasks, wait for {} seconds to scheduler again, " +
                            "you can set max_routine_load_task_num_per_be bigger in fe.conf, current value is {}",
                    SLOT_FULL_SLEEP_MS / 1000, Config.max_routine_load_task_num_per_be);
            Thread.sleep(SLOT_FULL_SLEEP_MS);
=======
            if (MetricRepo.hasInit) {
                MetricRepo.COUNTER_ROUTINE_LOAD_SLOT_FULL_ROUNDS.increase(1L);
            }
            long now = System.currentTimeMillis();
            if (now - lastSlotFullLogMs >= SLOT_FULL_SLEEP_MS) {
                lastSlotFullLogMs = now;
                LOG.warn("no available be slot to scheduler tasks, wait for {} seconds to scheduler again, " +
                                "you can set max_routine_load_task_num_per_be bigger in fe.conf, current value is {}",
                        SLOT_FULL_SLEEP_MS / 1000, Config.max_routine_load_task_num_per_be);
            }
            // A coordinated round gives its slots back as soon as its instances finish, and wakes the scheduler then;
            // the rounds that wait for slots take them at once rather than when the wait ends.
            synchronized (slotsFreed) {
                if (slotsFreedCount == freedBefore) {
                    slotsFreed.wait(SLOT_FULL_SLEEP_MS);
                }
            }
>>>>>>> 8212793950a... [Enhancement][RB-787] Add the coordinated execution mode for Kafka routine load (#67025)
            return;
        }

        try {
            // This step will be blocked until timeout when queue is empty
            RoutineLoadTaskInfo routineLoadTaskInfo = needScheduleTasksQueue.poll(POLL_TIMEOUT_SEC, TimeUnit.SECONDS);
            if (routineLoadTaskInfo == null) {
                return;
            }

            long now = System.currentTimeMillis();
            if (routineLoadTaskInfo.getTimeToExecuteMs() > now) {
                // delay adding to queue to avoid endless loop
                long dueInMs = routineLoadTaskInfo.getTimeToExecuteMs() - now;
                delayPutToQueue(routineLoadTaskInfo, null, routineLoadTaskInfo.isCoordinated()
                        ? Math.min(dueInMs, COORDINATED_DUE_CHECK_MS) : dueInMs);
                return;
            }

            // try to delay scheduling this task for scheduleInterval, to void too many failure
            long sinceLastScheduledMs = now - routineLoadTaskInfo.getLastScheduledTime();
            if (sinceLastScheduledMs < routineLoadTaskInfo.getTaskScheduleIntervalMs()) {
                // delay adding to queue to avoid endless loop
                delayPutToQueue(routineLoadTaskInfo, null,
                        routineLoadTaskInfo.getTaskScheduleIntervalMs() - sinceLastScheduledMs);
                return;
            }

            submitToSchedule(routineLoadTaskInfo);
        } catch (InterruptedException e) {
            // Propagate so the LeaderDaemon loop breaks promptly when the scheduler is being
            // stopped (e.g. on leader demotion) instead of swallowing the cancel and re-polling.
            throw e;
        } catch (Exception e) {
            LOG.warn("Failed to take/schedule routine load task from queue", e);
            return;
        }
    }

    /**
     * Runs {@code call} on the threads that run the routine load tasks and coordinated rounds; the future fails when the
     * scheduler is stopped.
     */
    <T> CompletableFuture<T> supplyAsync(Supplier<T> call) {
        try {
            return CompletableFuture.supplyAsync(call, threadPool);
        } catch (RejectedExecutionException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    /**
     * Runs {@code task} on the threads that run the routine load tasks and coordinated rounds; returns false when the
     * scheduler is stopped.
     */
    boolean tryExecute(Runnable task) {
        try {
            threadPool.execute(task);
            return true;
        } catch (RejectedExecutionException e) {
            return false;
        }
    }

    /**
     * Called when a coordinated round gave its task slots back: a scheduler waiting for a free slot schedules again
     * now.
     */
    public void onSlotsFreed() {
        synchronized (slotsFreed) {
            slotsFreedCount++;
            slotsFreed.notifyAll();
        }
    }

    private void delayPutToQueue(RoutineLoadTaskInfo routineLoadTaskInfo, String msg) {
        delayPutToQueue(routineLoadTaskInfo, msg, routineLoadTaskInfo.getTaskScheduleIntervalMs());
    }

    private synchronized void delayPutToQueue(RoutineLoadTaskInfo routineLoadTaskInfo, String msg, long dueInMs) {
        long delayMs = routineLoadTaskInfo.isCoordinated()
                ? Math.max(dueInMs, MIN_REQUEUE_DELAY_MS) : CLASSIC_REQUEUE_DELAY_MS;
        if (msg != null) {
            routineLoadTaskInfo.setMsg(msg, true);
        }
        if (isStopRequested() || scheduledExecutorService.isShutdown()) {
            LOG.info("RoutineLoadTaskScheduler is stopped, skip delayPutToQueue for task {}",
                    routineLoadTaskInfo.getId());
            return;
        }
        try {
            scheduledExecutorService.schedule(() -> {
                try {
                    needScheduleTasksQueue.put(routineLoadTaskInfo);
                } catch (InterruptedException exception) {
                    Thread.currentThread().interrupt();
                    LOG.warn("put task to queue failed", exception);
                }
            }, delayMs, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException e) {
            // Race with onStopped(): scheduler was shut down between the guard above and
            // schedule(). Safe to drop - RoutineLoadScheduler.onStopped() restores the job to
            // NEED_SCHEDULE, so the next leader re-divides it into fresh tasks.
            LOG.info("RoutineLoadTaskScheduler scheduler shut down, drop delayPutToQueue for task {}",
                    routineLoadTaskInfo.getId());
        }
    }

    private void submitToSchedule(RoutineLoadTaskInfo routineLoadTaskInfo) {
        if (isStopRequested() || threadPool.isShutdown()) {
            LOG.info("RoutineLoadTaskScheduler is stopped, skip submitToSchedule for task {}",
                    routineLoadTaskInfo.getId());
            return;
        }
        try {
            threadPool.submit(() -> {
                try {
                    scheduleOneTask(routineLoadTaskInfo);
                } catch (Exception e) {
                    LOG.warn("schedule routine load task failed", e);
                }
            });
        } catch (RejectedExecutionException e) {
            // Race with onStopped(): pool was shut down between the guard above and submit().
            LOG.info("RoutineLoadTaskScheduler threadPool shut down, drop submitToSchedule for task {}",
                    routineLoadTaskInfo.getId());
        }
    }

    void scheduleOneTask(RoutineLoadTaskInfo routineLoadTaskInfo) throws Exception {
        routineLoadTaskInfo.setLastScheduledTime(System.currentTimeMillis());
        // check if task has been abandoned
        if (!routineLoadManager.checkTaskInJob(routineLoadTaskInfo.getJobId(), routineLoadTaskInfo.getId())) {
            // task has been abandoned while renew task has been added in queue
            // or database has been deleted
            LOG.warn(new LogBuilder(LogKey.ROUTINE_LOAD_TASK, routineLoadTaskInfo.getId())
                    .add("error_msg", "task has been abandoned when scheduling task")
                    .build());
            return;
        }

        try {
<<<<<<< HEAD
            // for kafka/pulsar routine load, readyToExecute means there is new data in kafka/pulsar stream
            if (!routineLoadTaskInfo.readyToExecute()) {
                String msg = String.format("there is no new data in %s, wait for %d seconds to schedule again",
                        routineLoadTaskInfo.dataSourceType(), routineLoadTaskInfo.getTaskScheduleIntervalMs() / 1000);
=======
            // for kafka/pulsar routine load, readyToSchedule means there is new data in kafka/pulsar stream, or that
            // the job was behind when this coordinated round was created
            if (!routineLoadTaskInfo.readyToSchedule()) {
                String msg = routineLoadTaskInfo.isCoordinated()
                        ? String.format("there is no new data in %s, wait for %d ms to check again",
                                routineLoadTaskInfo.dataSourceType(), routineLoadTaskInfo.getTaskScheduleIntervalMs())
                        : String.format("there is no new data in %s, wait for %d seconds to schedule again",
                                routineLoadTaskInfo.dataSourceType(),
                                routineLoadTaskInfo.getTaskScheduleIntervalMs() / 1000);
                // The task has nothing to run, so it is no longer waiting for a slot.
                routineLoadTaskInfo.clearSlotWait();
>>>>>>> 8212793950a... [Enhancement][RB-787] Add the coordinated execution mode for Kafka routine load (#67025)
                // The job keeps up with source.
                routineLoadManager.getJob(routineLoadTaskInfo.getJobId()).updateSubstateStable();
                delayPutToQueue(routineLoadTaskInfo, msg);
                return;
            }
            // Update the job state is the job is too slow.
            routineLoadManager.getJob(routineLoadTaskInfo.getJobId()).updateSubstate();

        } catch (RoutineLoadPauseException e) {
            String msg = "FE aborts the task with reason: failed to check task ready to execute, err: " + e.getMessage();
            routineLoadManager.getJob(routineLoadTaskInfo.getJobId()).updateState(
                    JobState.PAUSED, new ErrorReason(InternalErrorCode.TASKS_ABORT_ERR, msg));
            LOG.warn(new LogBuilder(LogKey.ROUTINE_LOAD_TASK, routineLoadTaskInfo.getId())
                    .add("error_msg", msg)
                    .build());
            return;
        } catch (Exception e) {
            LOG.warn("failed to check task ready to execute", e);
            delayPutToQueue(routineLoadTaskInfo, "failed to check task ready to execute, err: " + e.getMessage());
            return;
        }

        // A round that began its txn but could not plan its coordinated execution runs in the classic way with that txn.
        // It comes back here only when it waited for the round before it to commit, see mayRunClassic.
        if (routineLoadTaskInfo.isCoordinated() && routineLoadTaskInfo.getTxnId() == -1L) {
            CoordinatedRoundExecutor round =
                    new CoordinatedRoundExecutor((KafkaTaskInfo) routineLoadTaskInfo, routineLoadManager);
            if (round.canRunCoordinated()) {
                // like a classic task, take the slots before the txn begins
                if (!round.allocateInstances()) {
                    routineLoadTaskInfo.markSlotWait(System.currentTimeMillis());
                    if (MetricRepo.hasInit) {
                        MetricRepo.COUNTER_ROUTINE_LOAD_SLOT_ALLOC_FAILED.increase(1L);
                    }
                    delayPutToQueue(routineLoadTaskInfo, String.format("failed to allocate be slot, wait for %d ms "
                                    + "to schedule again, you can set max_routine_load_task_num_per_be bigger in "
                                    + "fe.conf, current value is %d",
                            routineLoadTaskInfo.getTaskScheduleIntervalMs(), Config.max_routine_load_task_num_per_be));
                    return;
                }
                routineLoadTaskInfo.clearSlotWait();
                beginTxn(routineLoadTaskInfo, round::releaseInstances);
                if (round.plan()) {
                    routineLoadTaskInfo.setExecutionPath(RoutineLoadExecutionMode.COORDINATED);
                    routineLoadTaskInfo.getJob().getCoordinatedRoundState()
                            .onRoundScheduled(RoutineLoadExecutionMode.COORDINATED, round.getInstanceNum());
                    round.execute();
                    return;
                }
                // the round runs in the classic way with the txn that has begun
                round.releaseInstances();
                routineLoadTaskInfo.setInstanceNodeIds(Collections.emptyList());
            }
        }
        if (!mayRunClassic(routineLoadTaskInfo)) {
            return;
        }

        // allocate BE slot for this task.
        // this should be done before txn begin, or the txn may be begun successfully but failed to be allocated.
        long beId = allocateTaskToBe(routineLoadTaskInfo);
        if (beId == RoutineLoadTaskInfo.INVALID_BE_ID) {
<<<<<<< HEAD
=======
            routineLoadTaskInfo.markSlotWait(System.currentTimeMillis());
            if (MetricRepo.hasInit) {
                MetricRepo.COUNTER_ROUTINE_LOAD_SLOT_ALLOC_FAILED.increase(1L);
            }
            String msg = String.format("failed to allocate be slot, wait for %s second to schedule again, " +
                            "you can set max_routine_load_task_num_per_be bigger in fe.conf, " +
                            "current value is %d",
                    routineLoadTaskInfo.getTaskScheduleIntervalMs() / 1000,
                    Config.max_routine_load_task_num_per_be);
            if (routineLoadTaskInfo.getTxnId() != -1L) {
                // a coordinated round whose plan failed already began its txn; the abort retries it later
                GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().abortTransaction(
                        routineLoadTaskInfo.getJob().getDbId(), routineLoadTaskInfo.getTxnId(), msg);
                return;
            }
>>>>>>> 8212793950a... [Enhancement][RB-787] Add the coordinated execution mode for Kafka routine load (#67025)
            // allocate failed, push it back to the queue to wait next scheduling
            delayPutToQueue(routineLoadTaskInfo, msg);
            return;
        }
        // Hand the slot to the task only if the task is still in its job: a PAUSE, STOP or reschedule while the task
        // was being scheduled dropped it from the job, which released only the slots its tasks held then, so this
        // slot would never be released.
        if (!routineLoadTaskInfo.getJob().runIfTaskInJob(routineLoadTaskInfo, () -> routineLoadTaskInfo.setBeId(beId))) {
            routineLoadManager.releaseBeTaskSlot(routineLoadTaskInfo.getWarehouseId(), routineLoadTaskInfo.getJobId(), beId);
            LOG.warn(new LogBuilder(LogKey.ROUTINE_LOAD_TASK, routineLoadTaskInfo.getId())
                    .add("job_id", routineLoadTaskInfo.getJobId())
                    .add("be_id", beId)
                    .add("error_msg", "task has been abandoned when allocating be slot, release the slot")
                    .build());
            return;
        }

        if (routineLoadTaskInfo.getTxnId() == -1L) {
            beginTxn(routineLoadTaskInfo, () -> releaseBeSlot(routineLoadTaskInfo));
        }

        // create thrift object
        TRoutineLoadTask tRoutineLoadTask = null;
        try {
            long startTime = System.currentTimeMillis();
            tRoutineLoadTask = routineLoadTaskInfo.createRoutineLoadTask();
            LOG.debug("create routine load task cost(ms): {}, job id: {}",
                    (System.currentTimeMillis() - startTime), routineLoadTaskInfo.getJobId());
        } catch (MetaNotFoundException e) {
            releaseBeSlot(routineLoadTaskInfo);
            // this means database or table has been dropped, just stop this routine load job.
            routineLoadManager.getJob(routineLoadTaskInfo.getJobId())
                    .updateState(JobState.CANCELLED,
                            new ErrorReason(InternalErrorCode.META_NOT_FOUND_ERR, "meta not found: " + e.getMessage()));
            throw e;
        } catch (StarRocksException e) {
            releaseBeSlot(routineLoadTaskInfo);
            routineLoadManager.getJob(routineLoadTaskInfo.getJobId())
                    .updateState(JobState.PAUSED,
                            new ErrorReason(e.getInternalErrorCode(), "failed to create task: " + e.getMessage()));
            throw e;
        }

        // Counted once it runs, as a coordinated round is once planned: a task that found no free slot goes back to the
        // queue and comes here again.
        routineLoadTaskInfo.setExecutionPath(RoutineLoadExecutionMode.CLASSIC);
        routineLoadTaskInfo.getJob().getCoordinatedRoundState().onRoundScheduled(RoutineLoadExecutionMode.CLASSIC, 1);

        try {
            long startTime = System.currentTimeMillis();
            submitTask(routineLoadTaskInfo.getBeId(), tRoutineLoadTask);
            LOG.debug("send routine load task cost(ms): {}, job id: {}",
                    (System.currentTimeMillis() - startTime), routineLoadTaskInfo.getJobId());
            if (tRoutineLoadTask.isSetKafka_load_info()) {
                LOG.debug("send kafka routine load task {} with partition offset: {}, job: {}",
                        tRoutineLoadTask.label, tRoutineLoadTask.kafka_load_info.partition_begin_offset,
                        tRoutineLoadTask.getJob_id());
            } else if (tRoutineLoadTask.isSetPulsar_load_info()) {
                LOG.debug("send pulsar routine load task {} with partitions: {}, job: {}",
                        tRoutineLoadTask.label, tRoutineLoadTask.pulsar_load_info.partitions,
                        tRoutineLoadTask.getJob_id());
            }
        } catch (LoadException e) {
            // submit task failed (such as TOO_MANY_TASKS error), but txn has already begun.
            // Here we will still set the ExecuteStartTime of this task, which means
            // we "assume" that this task has been successfully submitted.
            // And this task will then be aborted because of a timeout.
            // In this way, we can prevent the entire job from being paused due to submit errors,
            // and we can also relieve the pressure on BE by waiting for the timeout period.
            LOG.warn("failed to submit routine load task {} to BE: {}",
                    DebugUtil.printId(routineLoadTaskInfo.getId()),
                    routineLoadTaskInfo.getBeId());
            routineLoadManager.getJob(routineLoadTaskInfo.getJobId()).setOtherMsg(e.getMessage());
            // fall through to set ExecuteStartTime
        }

        // set the executeStartTimeMs of task
        routineLoadTaskInfo.setExecuteStartTimeMs(System.currentTimeMillis());
        routineLoadTaskInfo.setMsg("task submitted to execute", false);
    }

    /**
     * Whether the round may run in the classic way now. A coordinated job's round can start from where the round before
     * it stopped before that round commits. Its coordinated execution waits for that commit, but in the classic way its
     * BE commits the txn on its own: committing first would move the progress past the round before it, whose data
     * would be lost if that round then aborted. So such a round runs in the classic way only once the round before it
     * committed, and waits in the queue until then, keeping the txn it may have begun. If the round before it aborted,
     * the round cannot run: it aborts the txn it began, which starts the job over from the committed progress, and
     * without a txn it was dropped from the job already.
     */
    private boolean mayRunClassic(RoutineLoadTaskInfo routineLoadTaskInfo) throws StarRocksException {
        CompletableFuture<Boolean> previous = routineLoadTaskInfo.getPreviousRoundCommitted();
        if (previous == null || Boolean.TRUE.equals(previous.getNow(null))) {
            return true;
        }
        if (routineLoadTaskInfo.isRoundDoomed()) {
            if (routineLoadTaskInfo.getTxnId() != -1L) {
                GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().abortTransaction(
                        routineLoadTaskInfo.getJob().getDbId(), routineLoadTaskInfo.getTxnId(),
                        CoordinatedRoundExecutor.PREVIOUS_ROUND_ABORTED);
            }
            return false;
        }
        // the round waits for the round before it, not for a slot
        routineLoadTaskInfo.clearSlotWait();
        delayPutToQueue(routineLoadTaskInfo, "wait for the round before it to commit", COORDINATED_DUE_CHECK_MS);
        return false;
    }

    // Begins the txn of the task. On failure, releases the task's slots, pauses the job and rethrows.
    private void beginTxn(RoutineLoadTaskInfo routineLoadTaskInfo, Runnable releaseSlots) throws Exception {
        try {
            routineLoadTaskInfo.beginTxn();
        } catch (Exception e) {
            releaseSlots.run();
            // exception happens, PAUSE the job
            routineLoadManager.getJob(routineLoadTaskInfo.getJobId()).updateState(JobState.PAUSED,
                    new ErrorReason(InternalErrorCode.CREATE_TASKS_ERR,
                            "failed to begin txn for task :" + e.getMessage()));
            LOG.warn(new LogBuilder(LogKey.ROUTINE_LOAD_TASK, routineLoadTaskInfo.getId()).add("error_msg",
                    "begin task txn encounter exception: " + e.getMessage()).build());
            throw e;
        }
    }

    private void releaseBeSlot(RoutineLoadTaskInfo routineLoadTaskInfo) {
        // Release the BE slot only if the task is still in its job. A job that dropped the task meanwhile (PAUSE,
        // STOP, reschedule or a renew) released the slot then, and releasing it again would count the BE as running
        // fewer tasks than it does.
        boolean released = routineLoadTaskInfo.getJob().runIfTaskInJob(routineLoadTaskInfo, () -> {
            routineLoadManager.releaseBeTaskSlot(
                    routineLoadTaskInfo.getWarehouseId(), routineLoadTaskInfo.getJobId(), routineLoadTaskInfo.getBeId());
            // set beId to INVALID_BE_ID to avoid release slot repeatedly,
            // when job set to paused/cancelled, the slot will be release again if beId is not INVALID_BE_ID
            routineLoadTaskInfo.setBeId(RoutineLoadTaskInfo.INVALID_BE_ID);
        });
        if (!released) {
            LOG.info(new LogBuilder(LogKey.ROUTINE_LOAD_TASK, routineLoadTaskInfo.getId())
                    .add("job_id", routineLoadTaskInfo.getJobId())
                    .add("be_id", routineLoadTaskInfo.getBeId())
                    .add("msg", "task has left the job, which released its be slot")
                    .build());
        }
    }

    private void updateBackendSlotIfNecessary() {
        long currentTime = System.currentTimeMillis();
        if (lastBackendSlotUpdateTime == -1
                || (currentTime - lastBackendSlotUpdateTime > BACKEND_SLOT_UPDATE_INTERVAL_MS)) {
            routineLoadManager.updateBeTaskSlot();
            lastBackendSlotUpdateTime = currentTime;
            LOG.debug("update backend max slot for routine load task scheduling. current task num per BE: {}",
                    Config.max_routine_load_task_num_per_be);
        }
    }

    public void addTaskInQueue(RoutineLoadTaskInfo routineLoadTaskInfo) {
        needScheduleTasksQueue.add(routineLoadTaskInfo);
        LOG.debug("total tasks num in routine load task queue: {}", needScheduleTasksQueue.size());
    }

    public void addTasksInQueue(List<RoutineLoadTaskInfo> routineLoadTaskInfoList) {
        needScheduleTasksQueue.addAll(routineLoadTaskInfoList);
        LOG.debug("total tasks num in routine load task queue: {}", needScheduleTasksQueue.size());
    }

    private void submitTask(long beId, TRoutineLoadTask tTask) throws LoadException {
        // TODO: need to refactor after be split into cn + dn
        ComputeNode node = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackendOrComputeNode(beId);
        if (node == null) {
            throw new LoadException("failed to send tasks to backend " + beId + " because not exist");
        }

        TNetworkAddress address = new TNetworkAddress(node.getHost(), node.getBePort());
        try {
            TStatus tStatus = ThriftRPCRequestExecutor.callNoRetry(
                    ThriftConnectionPool.backendPool,
                    address,
                    client -> client.submit_routine_load_task(Lists.newArrayList(tTask)));

            if (tStatus.getStatus_code() != TStatusCode.OK) {
                throw new LoadException("failed to submit task. error code: " + tStatus.getStatus_code()
                        + ", msg: " + (tStatus.getError_msgsSize() > 0 ? tStatus.getError_msgs().get(0) : "NaN"));
            }
            LOG.debug("send routine load task {} to BE: {}", DebugUtil.printId(tTask.id), beId);
        } catch (Exception e) {
            throw new LoadException("failed to send task: " + e.getMessage(), e);
        }
    }

    // try to allocate a task to BE which has idle slot.
    // 1. First is to check if the previous allocated BE is available. If yes, allocate task to previous BE.
    // 2. If not, try to find a better one with most idle slots.
    // return the id of the BE whose slot was taken, or INVALID_BE_ID if no BE has an idle slot.
    // the caller hands the slot to the task.
    private long allocateTaskToBe(RoutineLoadTaskInfo routineLoadTaskInfo) {
        if (routineLoadTaskInfo.getPreviousBeId() != -1L) {
            if (routineLoadManager.takeNodeById(routineLoadTaskInfo.getWarehouseId(),
                    routineLoadTaskInfo.getJobId(), routineLoadTaskInfo.getPreviousBeId()) != -1L) {
                if (LOG.isDebugEnabled()) {
                    LOG.debug(new LogBuilder(LogKey.ROUTINE_LOAD_TASK, routineLoadTaskInfo.getId())
                            .add("job_id", routineLoadTaskInfo.getJobId())
                            .add("previous_be_id", routineLoadTaskInfo.getPreviousBeId())
                            .add("msg", "task use the previous be id")
                            .build());
                }
                return routineLoadTaskInfo.getPreviousBeId();
            }
        }

        // the previous BE is not available, try to find a better one
        long beId = routineLoadManager.takeBeTaskSlot(routineLoadTaskInfo.getWarehouseId(), routineLoadTaskInfo.getJobId());
        if (beId < 0) {
            return RoutineLoadTaskInfo.INVALID_BE_ID;
        }

        if (LOG.isDebugEnabled()) {
            LOG.debug(new LogBuilder(LogKey.ROUTINE_LOAD_TASK, routineLoadTaskInfo.getId())
                    .add("job_id", routineLoadTaskInfo.getJobId())
                    .add("be_id", beId)
                    .add("msg", "task has been allocated to be")
                    .build());
        }
        return beId;
    }
}
