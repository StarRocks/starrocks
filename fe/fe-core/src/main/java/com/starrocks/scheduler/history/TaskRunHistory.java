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

package com.starrocks.scheduler.history;

import com.google.common.base.Stopwatch;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.starrocks.common.Config;
import com.starrocks.common.FeConstants;
import com.starrocks.scheduler.persist.ArchiveTaskRunsLog;
import com.starrocks.scheduler.persist.TaskRunStatus;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.thrift.TGetTasksParams;
import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.collections4.ListUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Collectors;

public class TaskRunHistory {
    private static final Logger LOG = LogManager.getLogger(TaskRunHistory.class);

    private final ReentrantReadWriteLock rwLock = new ReentrantReadWriteLock();

    // Thread-Safe history map:
    // QueryId -> TaskRunStatus
    // The same task-id may contain multi history task run status, so use query_id instead.
    private final Map<String, TaskRunStatus> historyTaskRunMap = Maps.newLinkedHashMap();
    // Secondary index: normalizeIgnoreCaseKey(QueryId) -> (QueryId -> TaskRunStatus) in insertion order.
    private final Map<String, Map<String, TaskRunStatus>> lowerQueryIdMap = Maps.newHashMap();
    // TaskName -> TaskRunStatus
    private final Map<String, TaskRunStatus> taskName2Status = Maps.newLinkedHashMap();
    // Secondary index: normalizeIgnoreCaseKey(TaskName) -> (QueryId -> TaskRunStatus) in insertion order
    private final Map<String, Map<String, TaskRunStatus>> taskNameToHistoryMap = Maps.newHashMap();

    private final TaskRunHistoryTable historyTable = new TaskRunHistoryTable();

    public static String normalizeIgnoreCaseKey(String value) {
        if (value == null) {
            return null;
        }
        int len = value.length();
        for (int i = 0; i < len; i++) {
            if (value.charAt(i) >= 128) {
                char[] chars = new char[len];
                for (int j = 0; j < len; j++) {
                    chars[j] = Character.toLowerCase(Character.toUpperCase(value.charAt(j)));
                }
                return new String(chars);
            }
        }
        return value.toLowerCase(Locale.ROOT);
    }

    public void addHistory(TaskRunStatus status) {
        if (status == null) {
            return;
        }
        String queryId = status.getQueryId();
        rwLock.writeLock().lock();
        try {
            if (historyTaskRunMap.containsKey(queryId)) {
                removeTaskByQueryIdLocked(queryId, null);
            }
            historyTaskRunMap.put(queryId, status);
            if (queryId != null) {
                lowerQueryIdMap
                        .computeIfAbsent(normalizeIgnoreCaseKey(queryId), k -> Maps.newLinkedHashMap())
                        .put(queryId, status);
            }
            taskName2Status.put(status.getTaskName(), status);
            taskNameToHistoryMap
                    .computeIfAbsent(normalizeIgnoreCaseKey(status.getTaskName()), k -> Maps.newLinkedHashMap())
                    .put(queryId, status);
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    public TaskRunStatus getTaskByName(String taskName) {
        rwLock.readLock().lock();
        try {
            return taskName2Status.get(taskName);
        } finally {
            rwLock.readLock().unlock();
        }
    }

    public TaskRunStatus getTask(String queryId) {
        if (queryId == null) {
            return null;
        }
        rwLock.readLock().lock();
        try {
            return historyTaskRunMap.get(queryId);
        } finally {
            rwLock.readLock().unlock();
        }
    }

    public void removeTaskByQueryId(String queryId) {
        if (queryId == null) {
            return;
        }
        rwLock.writeLock().lock();
        try {
            removeTaskByQueryIdLocked(queryId, null);
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    private void removeTasksByQueryIdsLocked(List<String> queryIds) {
        Set<String> dirtyTaskNames = Sets.newHashSet();
        for (String queryId : queryIds) {
            removeTaskByQueryIdLocked(queryId, dirtyTaskNames);
        }
        for (String taskName : dirtyTaskNames) {
            refreshLatestTaskStatusLocked(taskName);
        }
    }

    private void removeTaskByQueryIdLocked(String queryId, Set<String> dirtyTaskNames) {
        TaskRunStatus task = historyTaskRunMap.remove(queryId);
        if (task != null) {
            if (queryId != null) {
                String lowerQid = normalizeIgnoreCaseKey(queryId);
                Map<String, TaskRunStatus> queryRuns = lowerQueryIdMap.get(lowerQid);
                if (queryRuns != null) {
                    queryRuns.remove(queryId);
                    if (queryRuns.isEmpty()) {
                        lowerQueryIdMap.remove(lowerQid);
                    }
                }
            }
            String taskName = task.getTaskName();
            String lowerTaskName = normalizeIgnoreCaseKey(taskName);
            Map<String, TaskRunStatus> taskRuns = taskNameToHistoryMap.get(lowerTaskName);
            if (taskRuns != null) {
                taskRuns.remove(queryId);
                if (taskRuns.isEmpty()) {
                    taskNameToHistoryMap.remove(lowerTaskName);
                }
            }
            // Only removing the latest entry triggers recomputation.
            if (taskName2Status.get(taskName) == task) {
                if (dirtyTaskNames != null) {
                    dirtyTaskNames.add(taskName);
                } else {
                    refreshLatestTaskStatusLocked(taskName);
                }
            }
        }
    }

    private void refreshLatestTaskStatusLocked(String taskName) {
        Map<String, TaskRunStatus> taskRuns = taskNameToHistoryMap.get(normalizeIgnoreCaseKey(taskName));
        if (taskRuns == null || taskRuns.isEmpty()) {
            taskName2Status.remove(taskName);
            return;
        }
        TaskRunStatus latest = null;
        for (TaskRunStatus s : taskRuns.values()) {
            if (Objects.equals(s.getTaskName(), taskName)) {
                latest = s;
            }
        }
        if (latest == null) {
            taskName2Status.remove(taskName);
        } else {
            taskName2Status.put(taskName, latest);
        }
    }

    // Reserve historyTaskRunMap values to keep the last insert at the first.
    public List<TaskRunStatus> getInMemoryHistory() {
        rwLock.readLock().lock();
        try {
            List<TaskRunStatus> historyRunStatus = new ArrayList<>(historyTaskRunMap.values());
            Collections.reverse(historyRunStatus);
            return historyRunStatus;
        } finally {
            rwLock.readLock().unlock();
        }
    }

    public long getTaskRunCount() {
        rwLock.readLock().lock();
        try {
            return historyTaskRunMap.size();
        } finally {
            rwLock.readLock().unlock();
        }
    }

    private List<TaskRunStatus> lookupInMemoryByTaskNames(String dbName, Set<String> taskNames) {
        if (CollectionUtils.isEmpty(taskNames)) {
            return getInMemoryHistory().stream()
                    .filter(x -> x.matchByTaskName(dbName, taskNames))
                    .collect(Collectors.toList());
        }
        List<TaskRunStatus> result = Lists.newArrayList();
        Set<String> seenKeys = Sets.newHashSetWithExpectedSize(taskNames.size());
        rwLock.readLock().lock();
        try {
            for (String taskName : taskNames) {
                String lowerTaskName = normalizeIgnoreCaseKey(taskName);
                if (!seenKeys.add(lowerTaskName)) {
                    continue;
                }
                Map<String, TaskRunStatus> taskRuns = taskNameToHistoryMap.get(lowerTaskName);
                if (taskRuns == null || taskRuns.isEmpty()) {
                    continue;
                }
                List<TaskRunStatus> matched = Lists.newArrayListWithCapacity(taskRuns.size());
                for (TaskRunStatus status : taskRuns.values()) {
                    if (status.matchByTaskName(dbName, taskNames)) {
                        matched.add(status);
                    }
                }
                Collections.reverse(matched);
                result.addAll(matched);
            }
        } finally {
            rwLock.readLock().unlock();
        }
        return result;
    }

    public List<TaskRunStatus> lookupHistoryByTaskNames(String dbName, Set<String> taskNames) {
        List<TaskRunStatus> result = lookupInMemoryByTaskNames(dbName, taskNames);
        if (isEnableArchiveHistory()) {
            result.addAll(historyTable.lookupByTaskNames(dbName, taskNames));
        }
        return result;
    }

    /**
     * Return the list of task runs belong to the LAST JOB:
     * Each task run has a `startTaskRunId` as JobId, a job may have multiple task runs.
     */
    public List<TaskRunStatus> lookupLastJobOfTasks(String dbName, Set<String> taskNames) {
        List<TaskRunStatus> result = lookupInMemoryByTaskNames(dbName, taskNames);
        if (isEnableArchiveHistory()) {
            result.addAll(historyTable.lookupLastJobOfTasks(dbName, taskNames));
        }
        return result;
    }

    public List<TaskRunStatus> lookupHistory(TGetTasksParams params) {
        List<TaskRunStatus> result;
        rwLock.readLock().lock();
        try {
            if (params != null && params.isSetQuery_id() && params.getQuery_id() != null) {
                Map<String, TaskRunStatus> queryRuns =
                        lowerQueryIdMap.get(normalizeIgnoreCaseKey(params.getQuery_id()));
                if (queryRuns != null && !queryRuns.isEmpty()) {
                    result = Lists.newArrayListWithCapacity(queryRuns.size());
                    for (TaskRunStatus status : queryRuns.values()) {
                        if (status.match(params)) {
                            result.add(status);
                        }
                    }
                    Collections.reverse(result);
                } else {
                    result = Lists.newArrayList();
                }
            } else if (params != null && params.isSetTask_name() && params.getTask_name() != null) {
                Map<String, TaskRunStatus> taskRuns =
                        taskNameToHistoryMap.get(normalizeIgnoreCaseKey(params.getTask_name()));
                if (taskRuns != null && !taskRuns.isEmpty()) {
                    result = Lists.newArrayListWithCapacity(taskRuns.size());
                    for (TaskRunStatus status : taskRuns.values()) {
                        if (status.match(params)) {
                            result.add(status);
                        }
                    }
                    Collections.reverse(result);
                } else {
                    result = Lists.newArrayList();
                }
            } else {
                result = Lists.newArrayList();
                for (TaskRunStatus status : historyTaskRunMap.values()) {
                    if (params == null || status.match(params)) {
                        result.add(status);
                    }
                }
                Collections.reverse(result);
            }
        } finally {
            rwLock.readLock().unlock();
        }
        if (isEnableArchiveHistory()) {
            result.addAll(historyTable.lookup(params));
        }
        return result;
    }

    /**
     * Remove expired task runs, would be called in regular daemon thread, and also in checkpoint.
     *
     * @param archiveHistory Controls historical task run archiving behavior.
     *         - When `false`: Performs cleanup of expired task runs and garbage collection only.
     *         - When `true`: Also persists historical task runs, but must only be executed on the FE leader.
     */
    public void vacuum(boolean archiveHistory) {
        removeExpiredRuns();

        // trigger to force gc to avoid too many history task runs.
        forceGC();

        // archive histories
        if (archiveHistory && !GlobalStateMgr.isCheckpointThread()) {
            archiveHistory();
        }
    }

    public void replay(ArchiveTaskRunsLog log) {
        List<String> queryIds = ListUtils.emptyIfNull(log.getTaskRuns()).stream()
                .filter(Objects::nonNull)
                .collect(Collectors.toList());
        if (queryIds.isEmpty()) {
            return;
        }
        rwLock.writeLock().lock();
        try {
            removeTasksByQueryIdsLocked(queryIds);
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    private boolean isEnableArchiveHistory() {
        return Config.enable_task_history_archive && !FeConstants.runningUnitTest;
    }

    /**
     * Remove expired history records, which is controlled by {@link Config.task_runs_ttl_second}
     */
    private void removeExpiredRuns() {
        if (isEnableArchiveHistory()) {
            return;
        }

        long currentTimeMs = System.currentTimeMillis();
        List<String> historyToDelete = Lists.newArrayList();
        rwLock.readLock().lock();
        try {
            // only SUCCESS and FAILED in historyTaskRunMap
            for (TaskRunStatus taskRunStatus : historyTaskRunMap.values()) {
                if (currentTimeMs > taskRunStatus.getExpireTime()) {
                    historyToDelete.add(taskRunStatus.getQueryId());
                }
            }
        } finally {
            rwLock.readLock().unlock();
        }
        List<String> verifiedToDelete = Lists.newArrayList();
        if (!historyToDelete.isEmpty()) {
            rwLock.writeLock().lock();
            try {
                for (String queryId : historyToDelete) {
                    TaskRunStatus current = historyTaskRunMap.get(queryId);
                    if (current != null && currentTimeMs > current.getExpireTime()) {
                        verifiedToDelete.add(queryId);
                    }
                }
                if (!verifiedToDelete.isEmpty()) {
                    removeTasksByQueryIdsLocked(verifiedToDelete);
                }
            } finally {
                rwLock.writeLock().unlock();
            }
        }
        LOG.info("remove expired run history:{}", verifiedToDelete);
    }

    protected void archiveHistory() {
        if (!isEnableArchiveHistory()) {
            return;
        }

        List<TaskRunStatus> runs = getInMemoryHistory();
        runs.removeIf(x -> !x.getState().isFinishState());
        if (CollectionUtils.isEmpty(runs)) {
            return;
        }

        try {
            // 1. Persist into table
            Stopwatch watch = Stopwatch.createStarted();
            historyTable.addHistories(runs);

            // 2. Write EditLog
            List<String> queryIdList = runs.stream().map(TaskRunStatus::getQueryId).collect(Collectors.toList());
            ArchiveTaskRunsLog log = new ArchiveTaskRunsLog(queryIdList);
            GlobalStateMgr.getCurrentState().getEditLog().logArchiveTaskRuns(log,
                    wal -> replay((ArchiveTaskRunsLog) wal));
            LOG.info("archive task-run history, {} records took {}ms",
                    runs.size(), watch.elapsed(TimeUnit.MILLISECONDS));
        } catch (Throwable e) {
            LOG.warn("archive task-run history failed: ", e);
        }
    }

    /**
     * Keep only limited task runs to save memory usage
     */
    public void forceGC() {
        if (isEnableArchiveHistory()) {
            return;
        }

        int maxHistory = Config.task_runs_max_history_number;
        int beforeSize;
        rwLock.readLock().lock();
        try {
            beforeSize = historyTaskRunMap.size();
            if (beforeSize <= maxHistory) {
                return;
            }
        } finally {
            rwLock.readLock().unlock();
        }
        LOG.info("try to trigger force gc, size before GC:{}, task_runs_max_history_number:{}.",
                beforeSize, maxHistory);

        List<String> idsToRemove = Lists.newArrayList();
        int afterSize;
        rwLock.writeLock().lock();
        try {
            beforeSize = historyTaskRunMap.size();
            if (beforeSize <= maxHistory) {
                return;
            }
            int numToRemove = beforeSize - maxHistory;
            Iterator<TaskRunStatus> it = historyTaskRunMap.values().iterator();
            while (it.hasNext() && idsToRemove.size() < numToRemove) {
                idsToRemove.add(it.next().getQueryId());
            }
            removeTasksByQueryIdsLocked(idsToRemove);
            afterSize = historyTaskRunMap.size();
        } finally {
            rwLock.writeLock().unlock();
        }
        LOG.warn("Too much task metadata triggers forced task_run GC, " +
                "size before GC:{}, size after GC:{}.", beforeSize, afterSize);
    }
}
