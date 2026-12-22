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
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.statistic.AnalyzeStatus;
import com.starrocks.statistic.StatsConstants;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Iterator;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;

/**
 * The leader's queue of query-triggered histogram collections, one task per table. Kept apart from the column
 * statistics queue ({@link ConnectorAnalyzeTaskQueue}) so a histogram, which reads more of the table, never takes a
 * slot the missing column statistics of another table wait for.
 *
 * <p>Pending tasks merge per table; a table runs at most one task at a time; a table whose collection failed is left
 * alone for a while, doubling while the failures go on, like the column statistics queue.
 */
public class ConnectorHistogramTaskQueue {
    private static final Logger LOG = LogManager.getLogger(ConnectorHistogramTaskQueue.class);
    private static final long BASE_BACKOFF_MS = 60_000L;

    private final Map<String, ConnectorHistogramTask> pendingTasks = Maps.newLinkedHashMap();
    private final Map<String, ConnectorHistogramTask> runningTasks = Maps.newConcurrentMap();
    private final Map<String, Backoff> backoffs = Maps.newConcurrentMap();
    private final Executor taskRunPool;

    public ConnectorHistogramTaskQueue() {
        this(ThreadPoolManager.newDaemonFixedThreadPoolWithAbortPolicy(
                Math.max(Config.connector_query_trigger_histogram_max_running_task_num, 1),
                Math.max(Config.connector_query_trigger_histogram_max_running_task_num, 1),
                "connector-trigger-histogram-pool", true));
    }

    @VisibleForTesting
    ConnectorHistogramTaskQueue(Executor taskRunPool) {
        this.taskRunPool = taskRunPool;
    }

    public synchronized boolean addPendingTask(String tableUUID, ConnectorHistogramTask task) {
        if (task == null || task.getColumns().isEmpty()) {
            return false;
        }
        if (inBackoff(tableUUID)) {
            LOG.debug("[ExternalStats] trigger histogram skip | table_uuid={} reason=failure_backoff", tableUUID);
            return false;
        }
        ConnectorHistogramTask running = runningTasks.get(tableUUID);
        if (running != null) {
            task.removeColumns(running.getColumns());
            if (task.getColumns().isEmpty()) {
                return true;
            }
        }
        ConnectorHistogramTask pending = pendingTasks.get(tableUUID);
        if (pending != null) {
            pending.mergeTask(task);
            return true;
        }
        if (pendingTasks.size() >= Config.connector_query_trigger_histogram_max_pending_task_num) {
            LOG.warn("[ExternalStats] trigger histogram drop | table_uuid={} reason=pending_queue_full queue_size={}",
                    tableUUID, pendingTasks.size());
            return false;
        }
        pendingTasks.put(tableUUID, task);
        return true;
    }

    public synchronized void schedulePendingTask() {
        resizeTaskRunPoolIfNeeded();
        Iterator<Map.Entry<String, ConnectorHistogramTask>> iterator = pendingTasks.entrySet().iterator();
        while (iterator.hasNext()
                && runningTasks.size() < Config.connector_query_trigger_histogram_max_running_task_num) {
            Map.Entry<String, ConnectorHistogramTask> entry = iterator.next();
            String tableUUID = entry.getKey();
            ConnectorHistogramTask task = entry.getValue();
            // A table whose task failed while this one waited is held back with the rest of its backoff.
            if (runningTasks.containsKey(tableUUID) || inBackoff(tableUUID)) {
                continue;
            }
            runningTasks.put(tableUUID, task);
            try {
                CompletableFuture.supplyAsync(task::run, taskRunPool).whenComplete((result, e) -> {
                    if (e != null) {
                        LOG.warn("[ExternalStats] trigger histogram fail | table_uuid={} error={}", tableUUID,
                                e.getMessage(), e);
                    }
                    recordOutcome(tableUUID, result, e);
                    runningTasks.remove(tableUUID, task);
                    scheduleNextPendingTask();
                });
            } catch (RejectedExecutionException e) {
                runningTasks.remove(tableUUID, task);
                LOG.warn("[ExternalStats] trigger histogram delay | table_uuid={} reason=pool_rejected", tableUUID);
                break;
            }
            iterator.remove();
        }
    }

    // A task completing inline (on the submitting thread) already holds the monitor and is inside the loop, which
    // dispatches the next task itself. Only the leader dispatches; a demoted FE leaves its tasks pending.
    private void scheduleNextPendingTask() {
        if (Thread.holdsLock(this) || !GlobalStateMgr.getCurrentState().isLeader()) {
            return;
        }
        try {
            schedulePendingTask();
        } catch (Exception e) {
            LOG.warn("[ExternalStats] trigger histogram schedule next failed", e);
        }
    }

    @VisibleForTesting
    void recordOutcome(String tableUUID, Optional<AnalyzeStatus> result, Throwable thrown) {
        boolean failed = thrown != null || (result != null && result.isPresent()
                && result.get().getStatus() == StatsConstants.ScheduleStatus.FAILED);
        if (failed) {
            Backoff backoff = backoffs.computeIfAbsent(tableUUID, k -> new Backoff());
            backoff.recordFailure();
            LOG.warn("[ExternalStats] trigger histogram backoff | table_uuid={} consecutive_failures={}",
                    tableUUID, backoff.consecutiveFailures);
            return;
        }
        backoffs.remove(tableUUID);
    }

    private boolean inBackoff(String tableUUID) {
        Backoff backoff = backoffs.get(tableUUID);
        return backoff != null && backoff.retryAfterMs > System.currentTimeMillis();
    }

    // The pool follows the mutable running limit, as the column statistics queue's does.
    @VisibleForTesting
    void resizeTaskRunPoolIfNeeded() {
        if (!(taskRunPool instanceof ThreadPoolExecutor pool)) {
            return;
        }
        int target = Math.max(Config.connector_query_trigger_histogram_max_running_task_num, 1);
        int current = pool.getMaximumPoolSize();
        if (current == target && pool.getCorePoolSize() == target) {
            return;
        }
        if (target > current) {
            pool.setMaximumPoolSize(target);
            pool.setCorePoolSize(target);
        } else {
            pool.setCorePoolSize(target);
            pool.setMaximumPoolSize(target);
        }
    }

    @VisibleForTesting
    synchronized int getPendingTaskSize() {
        return pendingTasks.size();
    }

    @VisibleForTesting
    int getRunningTaskSize() {
        return runningTasks.size();
    }

    @VisibleForTesting
    synchronized ConnectorHistogramTask getPendingTask(String tableUUID) {
        return pendingTasks.get(tableUUID);
    }

    private static final class Backoff {
        private volatile int consecutiveFailures;
        private volatile long retryAfterMs;

        private void recordFailure() {
            consecutiveFailures++;
            long capMs = Math.max(Config.connector_table_query_trigger_analyze_failure_backoff_max_second, 0) * 1000L;
            long delayMs = Math.min(capMs, BASE_BACKOFF_MS << Math.min(consecutiveFailures - 1, 20));
            retryAfterMs = System.currentTimeMillis() + delayMs;
        }
    }
}
