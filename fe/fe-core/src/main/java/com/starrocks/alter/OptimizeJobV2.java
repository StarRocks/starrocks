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

import com.google.common.base.Joiner;
import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.gson.annotations.SerializedName;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.DistributionInfo;
import com.starrocks.catalog.DistributionInfoBuilder;
import com.starrocks.catalog.HashDistributionInfo;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.MaterializedIndex.IndexExtState;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.OlapTable.OlapTableState;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PartitionInfo;
import com.starrocks.catalog.PartitionType;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.SinglePartitionInfo;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.Tablet;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.util.ParseUtil;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.common.util.concurrent.lock.AutoCloseableLock;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.load.PartitionUtils;
import com.starrocks.persist.ReplacePartitionOperationLog;
import com.starrocks.persist.gson.GsonPostProcessable;
import com.starrocks.qe.SessionVariable;
import com.starrocks.scheduler.Constants;
import com.starrocks.scheduler.SubmitResult;
import com.starrocks.scheduler.TaskBuilder;
import com.starrocks.scheduler.TaskManager;
import com.starrocks.scheduler.TaskRun;
import com.starrocks.scheduler.TaskRunManager;
import com.starrocks.scheduler.TaskRunScheduler;
import com.starrocks.scheduler.persist.TaskRunStatus;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.DistributionDescAnalyzer;
import com.starrocks.sql.ast.DistributionDesc;
import com.starrocks.sql.ast.HashDistributionDesc;
import com.starrocks.sql.ast.OptimizeClause;
import com.starrocks.sql.common.MetaUtils;
import io.opentelemetry.api.trace.StatusCode;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.StringJoiner;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.stream.Collectors;

public class OptimizeJobV2 extends AlterJobV2 implements GsonPostProcessable {
    private static final Logger LOG = LogManager.getLogger(OptimizeJobV2.class);

    // The optimize job will wait all transactions before this txn id finished, then send the optimize tasks.
    @SerializedName(value = "watershedTxnId")
    protected long watershedTxnId = -1;

    private String postfix;

    @SerializedName(value = "tmpPartitionIds")
    private List<Long> tmpPartitionIds = Lists.newArrayList();

    private OptimizeClause optimizeClause;

    private String dbName = "";
    private Map<String, String> properties = Maps.newHashMap();

    @SerializedName(value = "rewriteTasks")
    // Package-private so same-package tests can verify the leader-handoff reset without reflection.
    List<OptimizeTask> rewriteTasks = Lists.newArrayList();
    private int progress = 0;

    @SerializedName(value = "sourcePartitionNames")
    private List<String> sourcePartitionNames = Lists.newArrayList();

    @SerializedName(value = "tmpPartitionNames")
    private List<String> tmpPartitionNames = Lists.newArrayList();

    @SerializedName(value = "allPartitionOptimized")
    private Boolean updateDefaultDistribution = false;

    @SerializedName(value = "distributionInfo")
    private DistributionInfo distributionInfo;

    @SerializedName(value = "optimizeOperation")
    private String optimizeOperation = "";

    // In-memory state for an asynchronous rewrite cancellation in progress. Guarded by this monitor.
    private transient CompletableFuture<Boolean> rewriteCancelFuture;
    private transient String pendingCancelErrMsg;

    // for deserialization
    public OptimizeJobV2() {
        super(JobType.OPTIMIZE);
    }

    public OptimizeJobV2(long jobId, long dbId, long tableId, String tableName, long timeoutMs,
                         OptimizeClause optimizeClause) {
        this(jobId, dbId, tableId, tableName, timeoutMs);

        this.optimizeClause = optimizeClause;
    }

    public OptimizeJobV2(long jobId, long dbId, long tableId, String tableName, long timeoutMs) {
        super(jobId, JobType.OPTIMIZE, dbId, tableId, tableName, timeoutMs);

        this.postfix = "_" + jobId;
    }

    protected OptimizeJobV2(OptimizeJobV2 job) {
        super(job);
        this.watershedTxnId = job.watershedTxnId;
        this.tmpPartitionIds = job.tmpPartitionIds == null ? null : Lists.newArrayList(job.tmpPartitionIds);
        this.rewriteTasks = job.rewriteTasks == null ? null : Lists.newArrayList(job.rewriteTasks);
        this.sourcePartitionNames = job.sourcePartitionNames == null ? null : Lists.newArrayList(job.sourcePartitionNames);
        this.tmpPartitionNames = job.tmpPartitionNames == null ? null : Lists.newArrayList(job.tmpPartitionNames);
        this.updateDefaultDistribution = job.updateDefaultDistribution;
        this.distributionInfo = job.distributionInfo;
        this.optimizeOperation = job.optimizeOperation;
    }

    @Override
    protected void resetTransientState() {
        // WAITING_TXN -> RUNNING is deliberately not journaled; map it back so the re-elected
        // leader re-enters runWaitingTxnJob (rebuild + re-register the rewrite tasks).
        if (jobState == JobState.RUNNING) {
            jobState = JobState.WAITING_TXN;
        }
        // Restore serialized-but-diverged fields to their durable WAITING_TXN snapshot: the
        // journal copy was written before any rewrite task or finish bookkeeping existed, and
        // runWaitingTxnJob APPENDS to rewriteTasks (a stale list would double the tasks).
        rewriteTasks.clear();
        sourcePartitionNames.clear();
        tmpPartitionNames.clear();
        updateDefaultDistribution = false;
        distributionInfo = null;
        progress = 0;
        rewriteCancelFuture = null;
        pendingCancelErrMsg = null;
        if (jobState == JobState.PENDING) {
            // Undo a partially executed runPendingJob: a fenced attempt may have appended tmp
            // partition ids that the durable PENDING image does not have; re-running with the
            // stale list would pair 2N tmp partitions against N sources.
            tmpPartitionIds.clear();
            watershedTxnId = -1;
        }
        // optimizeClause is deliberately KEPT: a real reload nulls it and self-cancels the
        // job; keeping it is safe (every derived value is recomputed on re-run) and strictly
        // better. A mid-RUNNING handoff still ends in a clean cancel via the TaskManager task
        // name collision - identical to genuine-restart behavior.
    }

    public List<Long> getTmpPartitionIds() {
        return tmpPartitionIds;
    }

    public void setTmpPartitionIds(List<Long> tmpPartitionIds) {
        this.tmpPartitionIds = tmpPartitionIds;
    }

    public String getName() {
        return "optimize-" + this.postfix;
    }

    public Map<String, String> getProperties() {
        return properties;
    }

    public List<OptimizeTask> getOptimizeTasks() {
        return rewriteTasks;
    }

    private OlapTable checkAndGetTable(Database db, long tableId) throws AlterCancelException {
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tableId);
        if (table == null) {
            throw new AlterCancelException("table: " + tableId + " does not exist in database: " + db.getFullName());
        }
        Preconditions.checkState(table instanceof OlapTable);
        return (OlapTable) table;
    }

    // Until the table is stable (OlapTableState.WAITING_STABLE) the job has created nothing on it, and it rewrites only
    // the partitions it was created for: loads may create partitions meanwhile, as they may once it runs
    // (OlapTableState.OPTIMIZE). The wait lasts as long as a replica repair, and would fail every such load.
    @Override
    public boolean allowConcurrentPartitionCreation() {
        return jobState == JobState.PENDING;
    }

    /**
     * runPendingJob():
     * 1. Create all temp partitions and wait them finished.
     * 2. Get a new transaction id, then set job's state to WAITING_TXN
     */
    @Override
    protected void runPendingJob() throws AlterCancelException {
        Preconditions.checkState(jobState == JobState.PENDING, jobState);

        LOG.info("begin to send create temp partitions. job: {}", jobId);
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null) {
            throw new AlterCancelException("Database " + dbId + " does not exist");
        }

        if (!checkTableStable(db)) {
            return;
        }

        if (optimizeClause == null) {
            throw new AlterCancelException("optimize clause is null since FE restart, job: " + jobId);
        }

        // 1. create temp partitions
        for (int i = 0; i < optimizeClause.getSourcePartitionIds().size(); ++i) {
            tmpPartitionIds.add(GlobalStateMgr.getCurrentState().getNextId());
        }

        long createPartitionStartTimestamp = System.currentTimeMillis();
        OlapTable targetTable = checkAndGetTable(db, tableId);
        try {
            PartitionUtils.createAndAddTempPartitionsForTable(db, targetTable, postfix,
                    optimizeClause.getSourcePartitionIds(), getTmpPartitionIds(), optimizeClause.getDistributionDesc(),
                    computeResource);
            LOG.debug("create temp partitions {} success. job: {}", getTmpPartitionIds(), jobId);
        } catch (Exception e) {
            LOG.warn("create temp partitions failed", e);
            throw new AlterCancelException("create temp partitions failed " + e);
        }
        long createPartitionElapse = System.currentTimeMillis() - createPartitionStartTimestamp;

        // wait previous transactions finished
        this.watershedTxnId =
                GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getTransactionIDGenerator().getNextTransactionId();
        this.optimizeOperation = optimizeClause.toString();
        span.setAttribute("createPartitionElapse", createPartitionElapse);
        span.setAttribute("watershedTxnId", this.watershedTxnId);
        span.addEvent("setWaitingTxn");

        // write edit log
        // createAndAddTempPartitionsForTable will write edit log for creating temp partitions, so do not need to apply here.
        persistStateChange(this, JobState.WAITING_TXN);
        LOG.info("transfer optimize job {} state to {}, watershed txn_id: {}", jobId, this.jobState, watershedTxnId);
    }

    /**
     * runWaitingTxnJob():
     * 1. Wait the transactions before the watershedTxnId to be finished.
     * 2. If all previous transactions finished, start insert into data to temp partitions.
     * 3. Change job state to RUNNING.
     */
    @Override
    protected void runWaitingTxnJob() throws AlterCancelException {
        Preconditions.checkState(jobState == JobState.WAITING_TXN, jobState);

        if (optimizeClause == null) {
            throw new AlterCancelException("optimize clause is null since FE restart, job: " + jobId);
        }

        try {
            if (!isPreviousLoadFinished()) {
                LOG.info("wait transactions before {} to be finished, optimize job: {}", watershedTxnId, jobId);
                return;
            }
        } catch (AnalysisException e) {
            throw new AlterCancelException(e.getMessage());
        }

        LOG.info("previous transactions are all finished, begin to optimize table. job: {}", jobId);

        List<String> tmpPartitionNames;
        List<String> partitionNames = Lists.newArrayList();
        List<Long> partitionLastVersion = Lists.newArrayList();
        List<String> tableColumnNames = Lists.newArrayList();

        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null) {
            throw new AlterCancelException("database id: " + dbId + " does not exist");
        }
        Locker locker = new Locker();
        if (!locker.lockDatabaseAndCheckExist(db, LockType.READ)) {
            throw new AlterCancelException("insert overwrite commit failed because locking db: " + dbId + " failed");
        }

        try {
            dbName = db.getFullName();
            OlapTable targetTable = checkAndGetTable(db, tableId);
            if (getTmpPartitionIds().stream().anyMatch(id -> targetTable.getPartition(id) == null)) {
                throw new AlterCancelException("partitions changed during insert");
            }
            tmpPartitionNames = getTmpPartitionIds().stream()
                    .map(partitionId -> targetTable.getPartition(partitionId).getName())
                    .collect(Collectors.toList());
            optimizeClause.getSourcePartitionIds().stream()
                    .map(partitionId -> targetTable.getPartition(partitionId)).forEach(
                        partition -> {
                            partitionNames.add(partition.getName());
                            partitionLastVersion.add(partition.getSubPartitions().stream()
                                    .mapToLong(PhysicalPartition::getVisibleVersion).sum());
                        }
            );
            tableColumnNames = targetTable.getBaseSchema().stream().filter(column -> !column.isGeneratedColumn())
                    .map(col -> ParseUtil.backquote(col.getName())).collect(Collectors.toList());
        } finally {
            locker.unLockDatabase(db.getId(), LockType.READ);
        }

        // start insert job
        for (int i = 0; i < tmpPartitionNames.size(); ++i) {
            String tmpPartitionName = tmpPartitionNames.get(i);
            String partitionName = partitionNames.get(i);
            String rewriteSql = "insert into " + ParseUtil.backquote(tableName) + " TEMPORARY PARTITION ("
                    + ParseUtil.backquote(tmpPartitionName) + ") (" + Joiner.on(", ").join(tableColumnNames)
                    + ") select " + Joiner.on(", ").join(tableColumnNames)
                    + " from " + ParseUtil.backquote(tableName) + " partition (" + ParseUtil.backquote(partitionName) + ")";
            String taskName = getName() + "_" + tmpPartitionName;
            OptimizeTask rewriteTask = TaskBuilder.buildOptimizeTask(taskName, properties, rewriteSql, dbName, warehouseId);
            rewriteTask.setPartitionName(partitionName);
            rewriteTask.setTempPartitionName(tmpPartitionName);
            rewriteTask.setLastVersion(partitionLastVersion.get(i));
            // use half of the alter timeout as rewrite task timeout
            rewriteTask.getProperties().put(SessionVariable.INSERT_TIMEOUT, String.valueOf(timeoutMs / 2000));
            // A re-run of this job after a leader change cancels itself on the task name collision, so the task must
            // stay registered while the job can still run. It expires no earlier than one task TTL after the job
            // deadline, and TaskManager removes it then.
            rewriteTask.setExpireTime(rewriteTask.getCreateTime() + timeoutMs + Config.task_ttl_second * 1000L);
            rewriteTasks.add(rewriteTask);
        }

        TaskManager taskManager = GlobalStateMgr.getCurrentState().getTaskManager();
        for (OptimizeTask rewriteTask : rewriteTasks) {
            try {
                taskManager.createTask(rewriteTask);
                SubmitResult r = taskManager.executeTask(rewriteTask.getName());
                if (r.getStatus() == SubmitResult.SubmitStatus.SUBMITTED) {
                    rewriteTask.setOptimizeTaskState(Constants.TaskRunState.RUNNING);
                } else if (r.getStatus() == SubmitResult.SubmitStatus.FAILED) {
                    rewriteTask.setOptimizeTaskState(Constants.TaskRunState.FAILED);
                }
                LOG.debug("create rewrite task {}", rewriteTask.toString());
            } catch (DdlException e) {
                rewriteTask.setOptimizeTaskState(Constants.TaskRunState.FAILED);
                LOG.warn("create rewrite task failed", e);
            }
        }

        this.jobState = JobState.RUNNING;
        span.addEvent("setRunning");

        // DO NOT write edit log here, tasks will be send again if FE restart or master changed.
        LOG.info("transfer optimize job {} state to {}", jobId, this.jobState);
    }

    @Override
    protected void onComputeResourceUnavailable() {
        if (rewriteCancelFuture != null && rewriteCancelFuture.isDone()) {
            cancelInternal(pendingCancelErrMsg);
        }
    }

    /**
     * runRunningJob()
     * 1. Wait insert into tasks to be finished.
     * 2. Replace partitions with temp partitions.
     * 3. Set job'state as FINISHED.
     */
    @Override
    protected void runRunningJob() throws AlterCancelException {
        Preconditions.checkState(jobState == JobState.RUNNING, jobState);

        // Resume asynchronous rewrite cancellation without blocking the serial ALTER scheduler or
        // advancing the job while coordinator notifications are still in flight.
        if (rewriteCancelFuture != null) {
            if (rewriteCancelFuture.isDone()) {
                cancelInternal(pendingCancelErrMsg);
            }
            return;
        }

        // AlterJobV2.run falls through when timeout cancellation cannot take the task run lock.
        // Retry cancellation next round, even if the rewrites have finished in the meantime.
        if (isTimeout()) {
            return;
        }

        // must check if db or table still exist first.
        // or if table is dropped, the tasks will never be finished,
        // and the job will be in RUNNING state forever.
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null) {
            throw new AlterCancelException("Databasee " + dbId + " does not exist");
        }

        OlapTable tbl = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tableId);
        if (tbl == null) {
            throw new AlterCancelException("Table " + tableId + " does not exist");
        }

        // wait insert tasks finished
        boolean allFinished = true;
        // Use double to avoid integer division precision loss when task count > 100
        double progressAcc = 0.0;
        int taskCount = Math.max(1, rewriteTasks.size());
        TaskRunManager taskRunManager = GlobalStateMgr.getCurrentState().getTaskManager().getTaskRunManager();
        TaskRunScheduler taskRunScheduler = taskRunManager.getTaskRunScheduler();
        TaskManager taskManager = GlobalStateMgr.getCurrentState().getTaskManager(); // add: define taskManager

        // prepare for the history task info
        Set<String> taskNames = Sets.newHashSet();
        for (OptimizeTask rewriteTask : rewriteTasks) {
            taskNames.add(rewriteTask.getName());
        }
        List<TaskRunStatus> resStatus = GlobalStateMgr.getCurrentState().getTaskManager()
                .getTaskRunManager().getTaskRunHistory().lookupHistoryByTaskNames(dbName, taskNames);

        for (OptimizeTask rewriteTask : rewriteTasks) {
            if (rewriteTask.getOptimizeTaskState() == Constants.TaskRunState.PENDING) {
                SubmitResult r = taskManager.executeTask(rewriteTask.getName());
                if (r.getStatus() == SubmitResult.SubmitStatus.SUBMITTED) {
                    rewriteTask.setOptimizeTaskState(Constants.TaskRunState.RUNNING);
                } else if (r.getStatus() == SubmitResult.SubmitStatus.FAILED) {
                    rewriteTask.setOptimizeTaskState(Constants.TaskRunState.FAILED);
                }
            }
            if (rewriteTask.getOptimizeTaskState() == Constants.TaskRunState.FAILED
                    || rewriteTask.getOptimizeTaskState() == Constants.TaskRunState.SUCCESS) {
                progressAcc += 100.0 / taskCount;
                continue;
            }

            TaskRun taskRun = taskRunScheduler.getRunnableTaskRun(rewriteTask.getId());
            if (taskRun != null) {
                if (taskRun.getStatus() != null) {
                    progressAcc += (double) taskRun.getStatus().getProgress() / taskCount;
                }
                allFinished = false;
                continue;
            }

            if (resStatus == null || resStatus.isEmpty()) {
                allFinished = false;
                continue;
            }
            List<TaskRunStatus> filteredTask = resStatus.stream()
                    .filter(x -> rewriteTask.getName().equals(x.getTaskName())).collect(Collectors.toList());
            if (filteredTask.isEmpty()) {
                allFinished = false;
                continue;
            }
            Preconditions.checkState(filteredTask.size() == 1);
            TaskRunStatus status = filteredTask.get(0);

            if (status.getState() == Constants.TaskRunState.FAILED) {
                LOG.warn("optimize task {} failed", rewriteTask.getName());
                rewriteTask.setOptimizeTaskState(Constants.TaskRunState.FAILED);
            } else if (status.getState() == Constants.TaskRunState.SUCCESS) {
                rewriteTask.setOptimizeTaskState(Constants.TaskRunState.SUCCESS);
            }
            progressAcc += 100.0 / taskCount;
        }

        if (!allFinished) {
            LOG.debug("wait insert tasks to be finished, optimize job: {}", jobId);
            // Cap at 99 until all tasks are fully finished to keep previous semantics
            this.progress = Math.min(99, (int) Math.floor(progressAcc));
            return;
        }

        this.progress = 99;

        LOG.debug("all insert overwrite tasks finished, optimize job: {}", jobId);

        // A rewrite can be committed without being published yet. Swapping such a temp partition in would
        // expose a partition whose rows are not visible, but the rewrite itself already succeeded, so wait
        // for it rather than throwing the work away. The job timeout bounds this wait, see AlterJobV2#run.
        List<String> pendingTempPartitionNames = Lists.newArrayList();
        try (AutoCloseableLock ignore =
                     new AutoCloseableLock(new Locker(), db.getId(), Lists.newArrayList(tbl.getId()), LockType.READ)) {
            List<Partition> rewrittenTempPartitions = Lists.newArrayList();
            for (OptimizeTask rewriteTask : rewriteTasks) {
                if (rewriteTask.getOptimizeTaskState() != Constants.TaskRunState.SUCCESS) {
                    continue;
                }
                Partition tmpPartition = tbl.getPartition(rewriteTask.getTempPartitionName(), true);
                if (tmpPartition != null) {
                    rewrittenTempPartitions.add(tmpPartition);
                }
            }
            Set<Long> notVisibleTempPartitionIds = getNotVisibleTempPartitionIds(rewrittenTempPartitions);
            for (Partition tmpPartition : rewrittenTempPartitions) {
                if (notVisibleTempPartitionIds.contains(tmpPartition.getId())) {
                    pendingTempPartitionNames.add(tmpPartition.getName());
                }
            }
        }
        if (!pendingTempPartitionNames.isEmpty()) {
            LOG.info("optimize job {} waits rewritten data of temp partitions {} to be visible",
                    jobId, pendingTempPartitionNames);
            return;
        }

        try (AutoCloseableLock ignore =
                     new AutoCloseableLock(new Locker(), db.getId(), Lists.newArrayList(tbl.getId()), LockType.WRITE)) {
            onFinished(db, tbl);
            this.progress = 100;
            this.finishedTimeMs = System.currentTimeMillis();

            // onFinished journals the partition swap. Commit the default distribution and the job result together.
            persistStateChange(this, JobState.FINISHED, () -> {
                if (updateDefaultDistribution) {
                    tbl.setDefaultDistributionInfo(distributionInfo);
                }
                tbl.setState(OlapTableState.NORMAL);
            });
        }
        LOG.info("optimize job finished: {}", jobId);
        this.span.end();
    }

    @Override
    protected void runFinishedRewritingJob() {
        // nothing to do
    }

    /**
     * Find, for each of the given partitions, the transactions that may still write to it, see
     * {@link PartitionUtils#getConflictingIngestionTxnIds(long, long, Collection)}.
     * Must be called while holding the table write lock. Overridable for testability.
     */
    protected Map<Long, List<Long>> getConflictingTxnIds(Collection<Partition> partitions) {
        return PartitionUtils.getConflictingIngestionTxnIds(dbId, tableId, partitions);
    }

    /**
     * Of the given temp partitions, the ones whose rewritten data is committed but not published yet, all looked
     * up at once, see {@link PartitionUtils#getPartitionsWithCommittedNotVisibleTxn(long, long, Collection)}.
     * Overridable for testability.
     *
     * @return ids of those temp partitions
     */
    protected Set<Long> getNotVisibleTempPartitionIds(Collection<Partition> tempPartitions) {
        return PartitionUtils.getPartitionsWithCommittedNotVisibleTxn(dbId, tableId, tempPartitions);
    }

    private void onFinished(Database db, OlapTable targetTable) throws AlterCancelException {
        try {
            tmpPartitionNames = getTmpPartitionIds().stream()
                    .map(partitionId -> targetTable.getPartition(partitionId).getName())
                    .collect(Collectors.toList());

            // Detect ingestion that is concurrent with this optimize job, per source partition. A source
            // partition is only replaced when no transaction can still write to it, otherwise its rows
            // would be dropped together with the force deleted tablets while the load reports success.
            // The three signals below cover the three states such a transaction can be in, and the table
            // write lock held here keeps them conclusive:
            //   - already published: the visible version of the source partition moved
            //   - committed but not published yet, and in flight: reported as a conflicting transaction
            Map<String, Long> partitionLastVersion = Maps.newHashMap();
            Map<String, List<Long>> partitionConflictingTxnIds = Maps.newHashMap();
            // sourcePartitionNames is persisted with the job, so rebuild it from scratch rather than
            // appending: entries left over from a previous pass would no longer line up one to one with
            // tmpPartitionNames, and the removals below only drop a single occurrence each.
            sourcePartitionNames.clear();
            List<Partition> allSourcePartitions = optimizeClause.getSourcePartitionIds().stream()
                    .map(partitionId -> targetTable.getPartition(partitionId)).collect(Collectors.toList());
            // all the source partitions at once, a load can target every partition of the table
            Map<Long, List<Long>> conflictingTxnIdsByPartition = getConflictingTxnIds(allSourcePartitions);
            allSourcePartitions.forEach(
                        partition -> {
                            sourcePartitionNames.add(partition.getName());
                            partitionLastVersion.put(partition.getName(), partition.getSubPartitions().stream()
                                    .mapToLong(PhysicalPartition::getVisibleVersion).sum());
                            partitionConflictingTxnIds.put(partition.getName(),
                                    conflictingTxnIdsByPartition.getOrDefault(partition.getId(), Lists.newArrayList()));
                        }
            );

            // the rewritten data of all the temp partitions at once, this runs under the table write lock
            List<Partition> rewrittenTempPartitions = Lists.newArrayList();
            for (OptimizeTask rewriteTask : rewriteTasks) {
                Partition tmpPartition = targetTable.getPartition(rewriteTask.getTempPartitionName(), true);
                if (rewriteTask.getOptimizeTaskState() != Constants.TaskRunState.FAILED && tmpPartition != null) {
                    rewrittenTempPartitions.add(tmpPartition);
                }
            }
            Set<Long> notVisibleTempPartitionIds = getNotVisibleTempPartitionIds(rewrittenTempPartitions);

            StringJoiner skippedPartitions = new StringJoiner(", ");
            for (OptimizeTask rewriteTask : rewriteTasks) {
                String partitionName = rewriteTask.getPartitionName();
                List<Long> conflictingTxnIds =
                        partitionConflictingTxnIds.getOrDefault(partitionName, Lists.newArrayList());
                boolean versionChanged = partitionLastVersion.get(partitionName) != rewriteTask.getLastVersion();
                boolean hasIngestion = versionChanged || !conflictingTxnIds.isEmpty();

                // The rewritten data must be fully visible before the temp partition can take over,
                // otherwise the replacement would publish a partition that is still missing rows.
                boolean rewriteNotVisible = false;
                if (rewriteTask.getOptimizeTaskState() != Constants.TaskRunState.FAILED && !hasIngestion) {
                    Partition tmpPartition = targetTable.getPartition(rewriteTask.getTempPartitionName(), true);
                    if (tmpPartition == null) {
                        LOG.warn("optimize job {} temp partition {} not found for task {}",
                                jobId, rewriteTask.getTempPartitionName(), rewriteTask.getName());
                        rewriteTask.setOptimizeTaskState(Constants.TaskRunState.FAILED);
                    } else if (notVisibleTempPartitionIds.contains(tmpPartition.getId())) {
                        LOG.warn("optimize job {} rewritten data of task {} is not visible yet, temp partition {}",
                                jobId, rewriteTask.getName(), rewriteTask.getTempPartitionName());
                        rewriteNotVisible = true;
                    }
                }

                if (rewriteTask.getOptimizeTaskState() == Constants.TaskRunState.FAILED
                        || hasIngestion || rewriteNotVisible) {
                    LOG.info("optimize job {} rewrite task {} state {} failed or partition {} version {} change to {}"
                                    + ", conflicting txns {}",
                            jobId, rewriteTask.getName(), rewriteTask.getOptimizeTaskState(), partitionName,
                            rewriteTask.getLastVersion(), partitionLastVersion.get(partitionName), conflictingTxnIds);
                    sourcePartitionNames.remove(partitionName);
                    tmpPartitionNames.remove(rewriteTask.getTempPartitionName());
                    targetTable.dropTempPartition(rewriteTask.getTempPartitionName(), true);
                    if (hasIngestion) {
                        skippedPartitions.add(partitionName + " has ingestion during optimize"
                                + PartitionUtils.formatConflictingTxnIds(conflictingTxnIds));
                    } else if (rewriteNotVisible) {
                        skippedPartitions.add(partitionName + " rewritten data is not visible yet");
                    } else {
                        skippedPartitions.add(partitionName + " rewrite task execute failed");
                    }
                }
            }

            String skippedPartitionsMessage = skippedPartitions.toString();
            boolean hasFailedTask = !skippedPartitionsMessage.isEmpty();
            String failureDetails = hasFailedTask ? skippedPartitionsMessage + ", " : "";
            if (sourcePartitionNames.isEmpty()) {
                throw new AlterCancelException("all partitions rewrite failed [" + failureDetails + "]");
            }

            if (hasFailedTask && (optimizeClause.getKeysDesc() != null || optimizeClause.getSortKeys() != null)) {
                rewriteTasks.forEach(
                        rewriteTask -> targetTable.dropTempPartition(rewriteTask.getTempPartitionName(), true));
                throw new AlterCancelException(
                        "optimize keysType or sort keys failed since some partitions rewrite failed ["
                                + failureDetails + "]");
            }

            DistributionInfo newDefaultDistribution =
                    prepareDefaultDistribution(targetTable, hasFailedTask, failureDetails);

            Set<Tablet> sourceTablets = Sets.newHashSet();
            sourcePartitionNames.forEach(name -> {
                Partition partition = targetTable.getPartition(name);
                for (MaterializedIndex index
                        : partition.getDefaultPhysicalPartition().getAllMaterializedIndices(IndexExtState.ALL)) {
                    sourceTablets.addAll(index.getTablets());
                }
            });

            PartitionInfo partitionInfo = targetTable.getPartitionInfo();
            if (partitionInfo.isRangePartition() || partitionInfo.getType() == PartitionType.LIST) {
                targetTable.checkReplaceTempPartitions(sourcePartitionNames, tmpPartitionNames, true);
            } else if (partitionInfo instanceof SinglePartitionInfo) {
                Preconditions.checkState(sourcePartitionNames.size() == 1 && tmpPartitionNames.size() == 1);
            } else {
                throw new AlterCancelException("partition type " + partitionInfo.getType() + " is not supported");
            }
            // write log
            ReplacePartitionOperationLog info = new ReplacePartitionOperationLog(db.getId(), targetTable.getId(),
                    sourcePartitionNames, tmpPartitionNames, true, false, partitionInfo instanceof SinglePartitionInfo);
            GlobalStateMgr.getCurrentState().getEditLog().logReplaceTempPartition(info, wal -> {
                if (partitionInfo.isRangePartition() || partitionInfo.getType() == PartitionType.LIST) {
                    targetTable.replaceTempPartitionsWithoutCheck(
                            db.getId(), sourcePartitionNames, tmpPartitionNames, false);
                } else {
                    targetTable.replacePartition(db.getId(), sourcePartitionNames.get(0), tmpPartitionNames.get(0));
                }
            });
            // mark all source tablet ids force delete to drop it directly on BE,
            // not to move it to trash
            sourceTablets.forEach(GlobalStateMgr.getCurrentState().getTabletInvertedIndex()::markTabletForceDelete);

            try {
                GlobalStateMgr.getCurrentState().getColocateTableIndex().updateLakeTableColocationInfo(targetTable,
                        true /* isJoin */, null /* expectGroupId */);
            } catch (DdlException e) {
                // log an error if update colocation info failed, insert overwrite already succeeded
                LOG.error("table {} update colocation info failed after insert overwrite, {}.", tableId, e.getMessage());
            }
            targetTable.lastSchemaUpdateTime.set(System.nanoTime());

            this.distributionInfo = newDefaultDistribution;
            this.updateDefaultDistribution = newDefaultDistribution != null;
            this.errMsg = skippedPartitionsMessage;

            LOG.info("optimize job {} finish replace partitions dbId:{}, tableId:{},"
                            + "source partitions:{}, tmp partitions:{}, updateDefaultDistribution:{}",
                    jobId, dbId, tableId, sourcePartitionNames, tmpPartitionNames, updateDefaultDistribution);
        } catch (Exception e) {
            LOG.warn("optimize table failed dbId:{}, tableId:{} exception: {}", dbId, tableId, e);
            throw new AlterCancelException("optimize table failed " + e.getMessage());
        }
    }

    private DistributionInfo prepareDefaultDistribution(OlapTable table, boolean hasFailedTask, String failureDetails)
            throws AlterCancelException, DdlException {
        DistributionDesc requestedDistribution = optimizeClause.getDistributionDesc();
        boolean wholeTable = optimizeClause.isTableOptimize();
        if (requestedDistribution == null || (!wholeTable && !hasFailedTask)) {
            return null;
        }

        DistributionInfo currentDistribution = table.getDefaultDistributionInfo();
        boolean changesType =
                DistributionDescAnalyzer.isDifferentDistributionType(requestedDistribution, currentDistribution);
        boolean partial = hasFailedTask;
        if (hasFailedTask) {
            if (changesType) {
                throw new AlterCancelException("can not change distribution type of target table" +
                        " since some partitions rewrite failed [" + failureDetails + "]");
            }
            if (changesDistributionColumns(optimizeClause, table)) {
                HashDistributionDesc currentHash =
                        (HashDistributionDesc) currentDistribution.toDistributionDesc(table.getIdToColumn());
                HashDistributionDesc requestedHash = (HashDistributionDesc) requestedDistribution;
                throw new AlterCancelException("can not change distribution column of target table" +
                        " from " + currentHash.getDistributionColumnNames() + " to " +
                        requestedHash.getDistributionColumnNames() +
                        " since some partitions rewrite failed [" + failureDetails + "]");
            }
        } else {
            // A partition created during the job can still have the old distribution.
            Set<String> notOptimized = table.getPartitionNames();
            int partitionCount = notOptimized.size();
            if (partitionCount <= sourcePartitionNames.size()) {
                // HashSet.removeAll would scan the source list for each current partition.
                Set<String> optimized = Sets.newHashSet(sourcePartitionNames);
                notOptimized.removeIf(optimized::contains);
            } else {
                notOptimized.removeAll(sourcePartitionNames);
            }
            partial = !notOptimized.isEmpty() || partitionCount != sourcePartitionNames.size();
            if (partial && changesType) {
                throw new AlterCancelException("can not change distribution type of target table" +
                        " since partial partitions are not optimized [" + failureDetails + "]");
            }
            if (partial && changesDistributionColumns(optimizeClause, table)) {
                throw new AlterCancelException("can not change distribution columns of target table since"
                        + " partitions " + notOptimized + " are not optimized [" + failureDetails + "]");
            }
        }

        if (!wholeTable) {
            return null;
        }
        // The checks above require every remaining partition to use the same ordered hash columns.
        if (partial && currentDistribution instanceof HashDistributionInfo currentHash
                && requestedDistribution instanceof HashDistributionDesc requestedHash
                && requestedHash.getBuckets() > 0) {
            HashDistributionInfo updatedDistribution = currentHash.copy();
            updatedDistribution.setBucketNum(requestedHash.getBuckets());
            return updatedDistribution;
        }
        return hasFailedTask ? null : DistributionInfoBuilder.build(requestedDistribution, table.getColumns());
    }

    /**
     * Whether the optimize keeps a hash distribution but on other columns. All the partitions of a table keep the
     * same distribution columns: a load writes all the partitions it targets with one set of them.
     */
    static boolean changesDistributionColumns(OptimizeClause optimizeClause, OlapTable table) {
        if (!(optimizeClause.getDistributionDesc() instanceof HashDistributionDesc hashDistributionDesc)
                || !(table.getDefaultDistributionInfo() instanceof HashDistributionInfo hashDistributionInfo)) {
            return false;
        }
        List<String> columns = MetaUtils.getColumnNamesByColumnIds(table.getIdToColumn(),
                hashDistributionInfo.getDistributionColumns());
        List<String> newColumns = hashDistributionDesc.getDistributionColumnNames();
        if (columns.size() != newColumns.size()) {
            return true;
        }
        for (int i = 0; i < columns.size(); i++) {
            if (!columns.get(i).equalsIgnoreCase(newColumns.get(i))) {
                return true;
            }
        }
        return false;
    }

    @Override
    public boolean cancel(String errMsg, boolean force) {
        CompletableFuture<Boolean> cancelFuture;
        synchronized (this) {
            if (jobState.isFinalState()) {
                return false;
            }
            if (cancelImpl(errMsg, force)) {
                cancelHook(true);
                return true;
            }
            cancelFuture = rewriteCancelFuture;
            if (cancelFuture == null) {
                cancelHook(false);
                return false;
            }
        }
        // Wait for coordinator notifications outside the job monitor so the serial
        // SchemaChangeHandler daemon can inspect this job and advance unrelated ALTER jobs.
        try {
            cancelFuture.join();
        } catch (CompletionException e) {
            LOG.warn("async rewrite cancellation for optimize job {} ended exceptionally", jobId, e);
        }
        synchronized (this) {
            if (jobState == JobState.CANCELLED) {
                return true;
            }
            if (jobState.isFinalState() || rewriteCancelFuture != cancelFuture) {
                cancelHook(false);
                return false;
            }
            boolean cancelled = cancelImpl(errMsg, force);
            cancelHook(cancelled);
            return cancelled;
        }
    }

    private static boolean isCancellationSucceeded(CompletableFuture<Boolean> future) {
        try {
            return Boolean.TRUE.equals(future.join());
        } catch (CompletionException e) {
            LOG.warn("async rewrite cancellation ended exceptionally", e);
            return false;
        }
    }

    /**
     * cancelImpl() can be called any time any place.
     * We need to clean any possible residual of this job.
     */
    @Override
    protected synchronized boolean cancelImpl(String errMsg) {
        if (jobState.isFinalState()) {
            return false;
        }

        if (rewriteCancelFuture != null) {
            if (!rewriteCancelFuture.isDone()) {
                return false;
            }
            if (!isCancellationSucceeded(rewriteCancelFuture)) {
                rewriteCancelFuture = null;
            }
        }

        if (rewriteCancelFuture == null) {
            // A submitted rewrite may still be queued. Cancel by the assigned task id, never by a name
            // that may have collided during registration. Replay only applies the recorded state changes.
            List<Long> taskIds = rewriteTasks.stream()
                    .filter(task -> task.getOptimizeTaskState() == Constants.TaskRunState.RUNNING)
                    .map(OptimizeTask::getId)
                    .collect(Collectors.toList());
            if (!taskIds.isEmpty()) {
                CompletableFuture<Boolean> future = GlobalStateMgr.getCurrentState().getTaskManager()
                        .cancelTaskRunsAsync(taskIds, "Cancelled by OPTIMIZE job " + jobId);
                if (future == null) {
                    LOG.warn("Could not acquire the task run lock to cancel rewrites for optimize job {}", jobId);
                    return false;
                }
                rewriteCancelFuture = future;
                String prevErrMsg = pendingCancelErrMsg;
                if (pendingCancelErrMsg == null) {
                    pendingCancelErrMsg = errMsg;
                }
                if (!future.isDone()) {
                    return false;
                }
                if (!isCancellationSucceeded(future)) {
                    rewriteCancelFuture = null;
                    pendingCancelErrMsg = prevErrMsg;
                    return false;
                }
            }
        }

        String effectiveErrMsg = pendingCancelErrMsg != null ? pendingCancelErrMsg : errMsg;
        this.errMsg = effectiveErrMsg;
        this.finishedTimeMs = System.currentTimeMillis();
        persistStateChange(this, JobState.CANCELLED, this::cancelInternal);
        rewriteCancelFuture = null;
        pendingCancelErrMsg = null;

        LOG.info("cancel {} job {}, err: {}", this.type, jobId, effectiveErrMsg);
        span.setStatus(StatusCode.ERROR, effectiveErrMsg);
        span.end();
        return true;
    }

    @Override
    public AlterJobV2 copyForPersist() {
        return new OptimizeJobV2(this);
    }

    private void cancelInternal() {
        // remove temp partitions, and set state to NORMAL
        Database db = null;
        Locker locker = new Locker();
        try {
            db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
            if (db == null) {
                throw new AlterCancelException("database id:" + dbId + " does not exist");
            }

            if (!locker.lockDatabaseAndCheckExist(db, LockType.WRITE)) {
                throw new AlterCancelException("insert overwrite commit failed because locking db:" + dbId + " failed");
            }

        } catch (Exception e) {
            LOG.warn("get and write lock database failed when cancel job: {}", jobId, e);
            return;
        }

        try {
            Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tableId);
            if (table == null) {
                throw new AlterCancelException("table:" + tableId + " does not exist in database:" + db.getFullName());
            }
            Preconditions.checkState(table instanceof OlapTable);
            OlapTable targetTable = (OlapTable) table;
            Set<Tablet> sourceTablets = Sets.newHashSet();
            if (getTmpPartitionIds() != null) {
                for (long pid : getTmpPartitionIds()) {
                    // A temp partition that was already swapped in keeps its id and is live now, so leave it alone.
                    if (!targetTable.isTempPartition(pid)) {
                        continue;
                    }
                    LOG.info("optimize job {} drop temp partition:{}", jobId, pid);

                    Partition partition = targetTable.getPartition(pid);
                    if (partition != null) {
                        for (MaterializedIndex index : partition.getDefaultPhysicalPartition()
                                .getAllMaterializedIndices(MaterializedIndex.IndexExtState.ALL)) {
                            // hash set is able to deduplicate the elements
                            sourceTablets.addAll(index.getTablets());
                        }
                        targetTable.dropTempPartition(partition.getName(), true);
                    } else {
                        LOG.warn("partition {} is null", pid);
                    }
                }
            }
            // mark all source tablet ids force delete to drop it directly on BE,
            // not to move it to trash
            sourceTablets.forEach(GlobalStateMgr.getCurrentState().getTabletInvertedIndex()::markTabletForceDelete);

            // Fallback cleanup: if tmpPartitionIds is empty (e.g., job cancelled after FE restart
            // where WAITING_TXN log was not persisted), orphan temp partitions may remain.
            // Drop all remaining temp partitions to prevent blocking future schema changes.
            if (targetTable.existTempPartitions()) {
                LOG.warn("optimize job {} found remaining temp partitions after cleanup, dropping all", jobId);
                targetTable.dropAllTempPartitions();
            }

            targetTable.setState(OlapTableState.NORMAL);
        } catch (Exception e) {
            LOG.warn("exception when cancel optimize job.", e);
        } finally {
            locker.unLockDatabase(db.getId(), LockType.WRITE);
        }
    }

    // Check whether transactions of the given database which txnId is less than 'watershedTxnId' are finished.
    protected boolean isPreviousLoadFinished() throws AnalysisException {
        return GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                .isPreviousTransactionsFinished(watershedTxnId, dbId, Lists.newArrayList(tableId));
    }

    /**
     * Replay job in PENDING state.
     * Should replay all changes before this job's state transfer to PENDING.
     */
    private void replayPending(OptimizeJobV2 replayedJob) {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null) {
            // database may be dropped before replaying this log. just return
            return;
        }
        OlapTable tbl = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tableId);
        if (tbl == null) {
            // table may be dropped before replaying this log. just return
            return;
        }
        try (AutoCloseableLock ignore =
                     new AutoCloseableLock(new Locker(), db.getId(), Lists.newArrayList(tbl.getId()), LockType.WRITE)) {
            // set table state
            tbl.setState(OlapTableState.OPTIMIZE);
        }

        this.jobState = JobState.PENDING;
        this.watershedTxnId = replayedJob.watershedTxnId;
        this.optimizeOperation = replayedJob.optimizeOperation;

        LOG.info("replay pending optimize job: {}", jobId);
    }

    /**
     * Replay job in WAITING_TXN state.
     * Should replay all changes in runPendingJob()
     */
    private void replayWaitingTxn(OptimizeJobV2 replayedJob) {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null) {
            // database may be dropped before replaying this log. just return
            return;
        }
        OlapTable tbl = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tableId);
        if (tbl == null) {
            // table may be dropped before replaying this log. just return
            return;
        }

        for (long id : replayedJob.getTmpPartitionIds()) {
            tmpPartitionIds.add(id);
        }

        // should still be in WAITING_TXN state, so that the alter tasks will be resend again
        this.jobState = JobState.WAITING_TXN;
        this.watershedTxnId = replayedJob.watershedTxnId;
        this.optimizeOperation = replayedJob.optimizeOperation;

        LOG.info("replay waiting txn optimize job: {}", jobId);
    }

    private void onReplayFinished(OptimizeJobV2 replayedJob, OlapTable targetTable) {
        this.sourcePartitionNames = replayedJob.sourcePartitionNames;
        this.tmpPartitionNames = replayedJob.tmpPartitionNames;
        this.updateDefaultDistribution = replayedJob.updateDefaultDistribution;
        this.optimizeOperation = replayedJob.optimizeOperation;

        Set<Tablet> sourceTablets = Sets.newHashSet();
        for (long id : replayedJob.getTmpPartitionIds()) {
            // The swap was replayed before this entry and kept the temp partition id, which is live now.
            if (!targetTable.isTempPartition(id)) {
                continue;
            }
            Partition partition = targetTable.getPartition(id);
            if (partition != null) {
                for (MaterializedIndex index
                        : partition.getDefaultPhysicalPartition().getAllMaterializedIndices(IndexExtState.ALL)) {
                    sourceTablets.addAll(index.getTablets());
                }
                targetTable.dropTempPartition(partition.getName(), true);
            }
        }
        sourceTablets.forEach(GlobalStateMgr.getCurrentState().getTabletInvertedIndex()::markTabletForceDelete);

        if (Boolean.TRUE.equals(updateDefaultDistribution) && replayedJob.distributionInfo != null) {
            this.distributionInfo = replayedJob.distributionInfo;
            LOG.debug("set distribution info to table: {}", distributionInfo);
            targetTable.setDefaultDistributionInfo(distributionInfo);
        }
        targetTable.setState(OlapTableState.NORMAL);

        LOG.info("finish replay optimize job {} dbId:{}, tableId:{},"
                        + "source partitions:{}, tmp partitions:{}, updateDefaultDistribution:{}",
                jobId, dbId, tableId, sourcePartitionNames, tmpPartitionNames, updateDefaultDistribution);
    }

    /**
     * Replay job in FINISHED state.
     * Should replay all changes in runRuningJob()
     */
    private void replayFinished(OptimizeJobV2 replayedJob) {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db != null) {
            OlapTable tbl = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tableId);
            if (tbl != null) {
                try (AutoCloseableLock ignore =
                             new AutoCloseableLock(new Locker(), db.getId(), Lists.newArrayList(tbl.getId()), LockType.WRITE)) {
                    onReplayFinished(replayedJob, tbl);
                }
            }
        }

        this.errMsg = replayedJob.errMsg;
        this.finishedTimeMs = replayedJob.finishedTimeMs;
        this.jobState = JobState.FINISHED;

        LOG.info("replay finished optimize job: {}", jobId);
    }

    /**
     * Replay job in CANCELLED state.
     */
    private void replayCancelled(OptimizeJobV2 replayedJob) {
        cancelInternal();
        this.jobState = JobState.CANCELLED;
        this.finishedTimeMs = replayedJob.finishedTimeMs;
        this.errMsg = replayedJob.errMsg;
        LOG.info("replay cancelled optimize job: {}", jobId);
    }

    @Override
    public void replay(AlterJobV2 replayedJob) {
        OptimizeJobV2 replayedOptimizeJob = (OptimizeJobV2) replayedJob;
        switch (replayedJob.jobState) {
            case PENDING:
                replayPending(replayedOptimizeJob);
                break;
            case WAITING_TXN:
                replayWaitingTxn(replayedOptimizeJob);
                break;
            case FINISHED:
                replayFinished(replayedOptimizeJob);
                break;
            case CANCELLED:
                replayCancelled(replayedOptimizeJob);
                break;
            default:
                break;
        }
    }

    /**
     * Drops the per-partition data of a done job, which stays in memory only for SHOW ALTER: the rewrite tasks, the
     * temp and source partition lists and the optimize clause. getInfo reads none of them, and a done job never runs
     * again (the leader handoff reset skips it too), so nothing reads the clause either. The lists are replaced, not
     * cleared: replay shares them with the journal entry it came from.
     */
    @Override
    public void pruneMeta() {
        rewriteTasks = Lists.newArrayList();
        tmpPartitionIds = Lists.newArrayList();
        sourcePartitionNames = Lists.newArrayList();
        tmpPartitionNames = Lists.newArrayList();
        optimizeClause = null;
    }

    @Override
    protected void getInfo(List<List<Comparable>> infos) {
        List<Comparable> info = Lists.newArrayList();
        info.add(jobId);
        info.add(tableName);
        info.add(TimeUtils.longToTimeString(createTimeMs));
        info.add(TimeUtils.longToTimeString(finishedTimeMs));
        info.add(optimizeOperation != null ? optimizeOperation : "");
        info.add(watershedTxnId);
        info.add(jobState.name());
        info.add(errMsg);
        // progress
        info.add(progress);
        info.add(timeoutMs / 1000);
        infos.add(info);
    }

    public void setJobState(JobState jobState) {
        this.jobState = jobState;
    }


    @Override
    public void gsonPostProcess() throws IOException {
        this.postfix = "_" + jobId;
    }

    @Override
    public Optional<Long> getTransactionId() {
        return watershedTxnId < 0 ? Optional.empty() : Optional.of(watershedTxnId);
    }
}
