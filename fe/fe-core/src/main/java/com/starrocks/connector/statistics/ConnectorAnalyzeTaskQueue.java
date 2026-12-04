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

package com.starrocks.connector.statistics;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Maps;
import com.starrocks.common.Config;
import com.starrocks.common.ThreadPoolManager;
<<<<<<< HEAD
=======
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.statistic.AnalyzeStatus;
import com.starrocks.statistic.StatsConstants;
>>>>>>> 09f20e8 ([BugFix] Start the next triggered analyze when one finishes (#85813))
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class ConnectorAnalyzeTaskQueue {
    private static final Logger LOG = LogManager.getLogger(ConnectorAnalyzeTaskQueue.class);
    // rwLock is used to protect pendingTasks
    private final ReentrantReadWriteLock rwLock = new ReentrantReadWriteLock();
    private final ReentrantReadWriteLock.WriteLock wLock = rwLock.writeLock();
    private final ReentrantReadWriteLock.ReadLock rLock = rwLock.readLock();

    // use LinkedHashMap to keep the order of pending tasks
    private final Map<String, ConnectorAnalyzeTask> pendingTasks = Maps.newLinkedHashMap();
    private final Map<String, ConnectorAnalyzeTask> runningTasks = Maps.newConcurrentMap();

    // Use abort policy instead of the blocked policy, submitting is done with wLock held and must not block.
    // A rejected task is kept in pendingTasks and retried in the next schedule round.
    private final Executor taskRunPool;

    public ConnectorAnalyzeTaskQueue() {
        this(ThreadPoolManager.newDaemonThreadPool(
                Math.max(Config.connector_table_query_trigger_analyze_max_running_task_num, 1),
                Math.max(Config.connector_table_query_trigger_analyze_max_running_task_num, 1),
                60L, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(Math.max(Config.connector_table_query_trigger_analyze_max_running_task_num, 1)),
                new ThreadPoolExecutor.AbortPolicy(), "connector-trigger-analyze-pool", true));
    }

    @VisibleForTesting
    ConnectorAnalyzeTaskQueue(Executor taskRunPool) {
        this.taskRunPool = taskRunPool;
    }

    public boolean addPendingTask(String tableUUID, ConnectorAnalyzeTask task) {
        if (task == null) {
            return false;
        }

        wLock.lock();
        try {
            // the limit counts tables, merging columns into a table that is already pending does not grow the queue
            if (!pendingTasks.containsKey(tableUUID) &&
                    pendingTasks.size() >= Config.connector_table_query_trigger_analyze_max_pending_task_num) {
                LOG.warn("Connector Analyze TaskQueue pending task num reach limit: {}, current: {}",
                        Config.connector_table_query_trigger_analyze_max_pending_task_num, pendingTasks.size());
                return false;
            }

            ConnectorAnalyzeTask runningTask = runningTasks.get(tableUUID);
            if (runningTask != null) {
                // there is a running task for this table, remove columns which are already in running task
                task.removeColumns(runningTask.getColumns());
                if (task.getColumns().isEmpty()) {
                    LOG.info("Table {} has a running task, skip this task", tableUUID);
                    return true;
                }
            }

            if (!pendingTasks.containsKey(tableUUID)) {
                pendingTasks.put(tableUUID, task);
            } else {
                pendingTasks.get(tableUUID).mergeTask(task);
            }
        } finally {
            wLock.unlock();
        }

        return true;
    }

    public int getPendingTaskSize() {
        rLock.lock();
        try {
            return pendingTasks.size();
        } finally {
            rLock.unlock();
        }
    }

    @VisibleForTesting
    int getRunningTaskSize() {
        return runningTasks.size();
    }

    public boolean isMaxRunningConcurrencyReached() {
        return runningTasks.size() >= Config.connector_table_query_trigger_analyze_max_running_task_num;
    }

    // The pool is sized from connector_table_query_trigger_analyze_max_running_task_num at construction, but the
    // config is mutable and the scheduler admits tasks by its live value. Follow it here, otherwise a raised limit
    // only turns the extra tasks into pool rejections until FE restarts.
    @VisibleForTesting
    void resizeTaskRunPoolIfNeeded() {
        if (!(taskRunPool instanceof ThreadPoolExecutor pool)) {
            return;
        }
        int target = Math.max(Config.connector_table_query_trigger_analyze_max_running_task_num, 1);
        int current = pool.getMaximumPoolSize();
        if (current == target && pool.getCorePoolSize() == target) {
            return;
        }
        // core must never exceed maximum: grow maximum first, shrink core first
        if (target > current) {
            pool.setMaximumPoolSize(target);
            pool.setCorePoolSize(target);
        } else {
            pool.setCorePoolSize(target);
            pool.setMaximumPoolSize(target);
        }
        LOG.info("[ExternalStats] pool resize | from={} to={}", current, target);
    }

    public void schedulePendingTask() {
        resizeTaskRunPoolIfNeeded();
        // do not dispatch task if max running concurrency reached or no pending task
        if (isMaxRunningConcurrencyReached()) {
            LOG.info("Connector Analyze TaskQueue running task num reach limit: {}, current: {}",
                    Config.connector_table_query_trigger_analyze_max_running_task_num, runningTasks.size());
            return;
        }

        wLock.lock();
        try {
            if (pendingTasks.isEmpty()) {
                return;
            }
            Iterator<Map.Entry<String, ConnectorAnalyzeTask>> iterator = pendingTasks.entrySet().iterator();
            while (iterator.hasNext() && !isMaxRunningConcurrencyReached()) {
                Map.Entry<String, ConnectorAnalyzeTask> entry = iterator.next();
                String tableUUID = entry.getKey();
                ConnectorAnalyzeTask task = entry.getValue();
                if (runningTasks.containsKey(tableUUID)) {
                    // keep the task pending until the running task of the same table finishes,
                    // otherwise the running entry would be overwritten and removed by the running task
                    continue;
                }
                // register before submitting, so that a fast finished task can not remove the entry before it is added
                runningTasks.put(tableUUID, task);
                try {
                    CompletableFuture.supplyAsync(task::run, taskRunPool).whenComplete((result, e) -> {
                        if (e != null) {
                            LOG.warn("[ExternalStats] trigger fail | table_uuid={} error={}", tableUUID, e.getMessage(), e);
                        }
                        runningTasks.remove(tableUUID, task);
                        // Start the next pending task as soon as a slot frees up. The periodic schedule runs every
                        // connector_table_query_trigger_task_schedule_interval seconds; waiting for it left the
                        // slots idle for the rest of the tick after a collection that took far less than that, so
                        // the queue drained at max_running tasks per tick however fast the collections were.
                        scheduleNextPendingTask();
                    });
                } catch (RejectedExecutionException e) {
                    // keep the task pending and retry in the next round
                    runningTasks.remove(tableUUID, task);
                    LOG.warn("[ExternalStats] trigger delay | table_uuid={} reason=pool_rejected running={}",
                            tableUUID, runningTasks.size());
                    break;
                }
                iterator.remove();
            }
        } finally {
            wLock.unlock();
        }

    }
<<<<<<< HEAD
=======

    // Dispatch from a finishing task: any failure here is retried by the periodic schedule. A task that completes
    // inline (the pool runs it on the submitting thread) must not re-enter the schedule loop that is still holding
    // the lock and iterating pendingTasks; that loop itself dispatches the next task once the slot is free.
    private void scheduleNextPendingTask() {
        if (wLock.isHeldByCurrentThread()) {
            return;
        }
        // A collection that finishes after this FE was demoted must not start the remaining pending tasks. The
        // periodic path in ConnectorTableTriggerAnalyzeMgr dispatches only on the leader; here a follower would
        // consume each trigger with a journal write that the closed WAL rejects, and record a failure backoff.
        // Leave the tasks pending, so the leader (this FE again after re-election) picks them up on its next tick.
        if (!GlobalStateMgr.getCurrentState().isLeader()) {
            return;
        }
        try {
            schedulePendingTask();
        } catch (Exception e) {
            LOG.warn("[ExternalStats] schedule next pending task failed", e);
        }
    }

    // How long this table is still barred from being re-triggered, <= 0 when it is free to run.
    @VisibleForTesting
    long cooldownRemainingMs(String tableUUID) {
        if (Config.connector_table_query_trigger_analyze_failure_backoff_max_second <= 0) {
            return 0;
        }
        FailureBackoff backoff = failureBackoffs.get(tableUUID);
        return backoff == null ? 0 : backoff.retryAfterMs - System.currentTimeMillis();
    }

    // Lengthens this table's cooldown after a failed attempt, or clears it after one that worked. An
    // attempt that decided there was nothing to do (empty result, e.g. another analyze already running)
    // is neither: it says nothing about whether collection works.
    @VisibleForTesting
    void recordOutcome(String tableUUID, Optional<AnalyzeStatus> result, Throwable thrown) {
        boolean failed = thrown != null
                || (result != null && result.isPresent()
                    && result.get().getStatus() == StatsConstants.ScheduleStatus.FAILED);
        if (failed) {
            FailureBackoff backoff = failureBackoffs.computeIfAbsent(tableUUID, k -> new FailureBackoff());
            backoff.recordFailure();
            LOG.warn("[ExternalStats] trigger backoff | table_uuid={} consecutive_failures={} next_attempt_in_ms={}",
                    tableUUID, backoff.consecutiveFailures, backoff.retryAfterMs - System.currentTimeMillis());
        } else if (result != null && result.isPresent()) {
            failureBackoffs.remove(tableUUID);
        }
    }

    // How long a table's check is used instead of a new one: the shorter analyze interval, so no column is
    // held longer than its own interval would allow. <= 0 disables the hold.
    private static long upToDateHoldMs() {
        return Math.min(Config.connector_table_query_trigger_analyze_small_table_interval,
                Config.connector_table_query_trigger_analyze_large_table_interval) * 1000L;
    }

    @VisibleForTesting
    void recordCheck(String tableUUID, ConnectorAnalyzeTask task) {
        if (task.getCheckedTableUpdateTime() == null || upToDateHoldMs() <= 0) {
            return;
        }
        lastChecks.put(tableUUID, new TableCheck(task.getCheckedAtMs(), task.getCheckedTableUpdateTime()));
    }

    // Drops from the task the columns the table's last check already shows to be up to date.
    @VisibleForTesting
    void holdOffUpToDateColumns(String tableUUID, ConnectorAnalyzeTask task) {
        TableCheck check = lastChecks.getIfPresent(tableUUID);
        if (check == null) {
            return;
        }
        long holdMs = upToDateHoldMs();
        if (holdMs <= 0 || System.currentTimeMillis() - check.checkedAtMs >= holdMs) {
            lastChecks.asMap().remove(tableUUID, check);
            return;
        }
        task.getColumns().removeIf(column -> task.isColumnUpToDate(column, check.tableUpdateTime));
    }

    private record TableCheck(long checkedAtMs, LocalDateTime tableUpdateTime) {
    }

    /** One table's consecutive-failure count and the instant it may be tried again. */
    private static final class FailureBackoff {
        private static final long BASE_DELAY_MS = 60_000L;

        private int consecutiveFailures;
        private long retryAfterMs;

        private void recordFailure() {
            consecutiveFailures++;
            // Doubling from a minute, capped: long enough that a cluster-wide problem is not hammered,
            // short enough that a table which failed once is collected again within the hour. Shifting is
            // bounded at 20 so the doubling cannot overflow however long the failures go on.
            long capMs = Config.connector_table_query_trigger_analyze_failure_backoff_max_second * 1000L;
            long delayMs = Math.min(capMs, BASE_DELAY_MS << Math.min(consecutiveFailures - 1, 20));
            retryAfterMs = System.currentTimeMillis() + delayMs;
        }
    }
>>>>>>> 09f20e8 ([BugFix] Start the next triggered analyze when one finishes (#85813))
}