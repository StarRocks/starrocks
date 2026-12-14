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

package com.starrocks.lake.compaction;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Lists;
import com.starrocks.alter.reshard.TabletReshardUtils;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.Tablet;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.DuplicatedRequestException;
import com.starrocks.common.ErrorReportException;
import com.starrocks.common.FeConstants;
import com.starrocks.common.LabelAlreadyUsedException;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.NoAliveBackendException;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.Daemon;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.lake.CommitRateLimiter;
import com.starrocks.lake.LakeAggregator;
import com.starrocks.metric.MetricRepo;
import com.starrocks.proto.AggregateCompactRequest;
import com.starrocks.proto.CompactRequest;
import com.starrocks.proto.ComputeNodePB;
import com.starrocks.rpc.BrpcProxy;
import com.starrocks.rpc.LakeService;
import com.starrocks.rpc.RpcException;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.WarehouseManager;
import com.starrocks.service.FrontendOptions;
import com.starrocks.sql.common.MetaUtils;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.SystemInfoService;
import com.starrocks.transaction.GlobalTransactionMgr;
import com.starrocks.transaction.RunningTxnExceedException;
import com.starrocks.transaction.TabletCommitInfo;
import com.starrocks.transaction.TransactionState;
import com.starrocks.transaction.VisibleStateWaiter;
import com.starrocks.warehouse.Warehouse;
import com.starrocks.warehouse.cngroup.ComputeResource;
import org.apache.commons.collections4.queue.CircularFifoQueue;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import javax.validation.constraints.NotNull;

public class CompactionScheduler extends Daemon {
    private static final Logger LOG = LogManager.getLogger(CompactionScheduler.class);
    private static final String HOST_NAME = FrontendOptions.getLocalHostAddress();
    private static final long LOOP_INTERVAL_MS = 1000L;
    public static long PARTITION_CLEAN_INTERVAL_SECOND = 30;
    private final CompactionMgr compactionManager;
    private final SystemInfoService systemInfoService;
    private final GlobalTransactionMgr transactionMgr;
    private final GlobalStateMgr stateMgr;
    private final ConcurrentHashMap<PartitionIdentifier, CompactionJob> runningCompactions;
    private final SynchronizedCircularQueue<CompactionRecord> history;
    private long lastPartitionCleanTime;
    // Publish copy-on-write snapshots containing table or partition IDs.
    private final AtomicReference<Set<Long>> disabledIds = new AtomicReference<>(Collections.emptySet());
    // null means NORMAL; an empty set allows no tables. Publish mode and IDs together on config refresh.
    private final AtomicReference<Set<Long>> allowedTableIds = new AtomicReference<>(Collections.emptySet());

    CompactionScheduler(@NotNull CompactionMgr compactionManager, @NotNull SystemInfoService systemInfoService,
                        @NotNull GlobalTransactionMgr transactionMgr, @NotNull GlobalStateMgr stateMgr,
                        @NotNull String disableIdsStr) {
        super("compaction-dispatch", LOOP_INTERVAL_MS);
        this.compactionManager = compactionManager;
        this.systemInfoService = systemInfoService;
        this.transactionMgr = transactionMgr;
        this.stateMgr = stateMgr;
        this.runningCompactions = new ConcurrentHashMap<>();
        this.lastPartitionCleanTime = System.currentTimeMillis();
        this.history = new SynchronizedCircularQueue<>(Config.lake_compaction_history_size);
        disableTableOrPartitionId(disableIdsStr);
        updateCompactionAllowlist(Config.lake_compaction_admission_mode, Config.lake_compaction_allow_table_ids);
    }

    @Override
    protected void runOneCycle() {
        if (FeConstants.runningUnitTest)  {
            return;
        }

        List<PartitionIdentifier> deletedPartitionIdentifiers = cleanPhysicalPartition();

        // Schedule compaction tasks only when this is a leader FE and all edit logs have finished replay.
        if (stateMgr.isLeader() && stateMgr.isReady()) {
            abortStaleCompaction(deletedPartitionIdentifiers);
            scheduleNewCompaction();
            if (Config.enable_lake_autonomous_compaction) {
                // File-bundling is checked per-table inside schedulePartitionPublish
                // (Level 1: bundled tables are skipped; Level 2 will route them to
                // an aggregate-based autonomous publish path).
                schedulePartitionPublish();
            }
            history.changeMaxSize(Config.lake_compaction_history_size);
        }
    }

    /**
     * Pure decision function for the autonomous publish trigger. Extracted so unit tests
     * can exercise every branch without spinning up FE state.
     *
     * @param versionDelta      versions the partition gained since the last collect
     * @param currentScore      the partition's current max compaction score
     * @param lastPublishTimeMs when the last collect finished; 0 if the clock has not started yet
     * @return null if no trigger fires; otherwise a short reason string for logging.
     */
    static String evaluatePublishTrigger(long versionDelta, double currentScore, long lastPublishTimeMs, long nowMs) {
        if (versionDelta > 0) {
            if (versionDelta >= Config.lake_compaction_version_delta_threshold) {
                return "version_delta>=" + Config.lake_compaction_version_delta_threshold;
            }
            if (currentScore > Config.lake_compaction_high_score_threshold &&
                    versionDelta >= Config.lake_compaction_min_version_delta_for_high_score) {
                return "high_score(" + currentScore + ")&&version_delta>="
                        + Config.lake_compaction_min_version_delta_for_high_score;
            }
        }
        // Safety net. A CN can finish a compaction after the last collect of a partition that then
        // stops loading: no new version announces that result, but the partition keeps the high
        // score of the rowsets the result has not replaced yet. Without the score check an idle
        // partition would keep its last results unpublished until its next load.
        boolean hasWork = versionDelta > 0 || currentScore >= Config.lake_compaction_score_selector_min_score;
        if (hasWork && lastPublishTimeMs > 0 && (nowMs - lastPublishTimeMs) > Config.lake_compaction_max_interval_ms) {
            return "max_interval_ms exceeded";
        }
        return null;
    }

    /**
     * For each partition not currently busy with another compaction job, evaluate the
     * autonomous-compaction publish triggers. If any matches, build and dispatch a PUBLISH_ONLY
     * job that asks every owning CN to merge its local CompactionResultPB files for this
     * partition into one txn log per tablet; the job then force-commits and publishes it.
     */
    private void schedulePartitionPublish() {
        // Respect the SAME per-warehouse concurrency limit as scheduleNewCompaction.
        // Without this, the moment the feature is enabled every eligible partition
        // (version_delta >= threshold) would open a transaction in a single tick,
        // i.e. a txn / RPC storm proportional to the number of partitions. We seed
        // the running counts from jobs already in flight (legacy + PUBLISH_ONLY) and
        // increment as we start new ones, so the two schedulers share one budget.
        long now = System.currentTimeMillis();
        Map<ComputeResource, Integer> runningTaskInfo = getRunningTaskInfo();
        Map<ComputeResource, Integer> limitCache = new HashMap<>();
        // Like choosePartitionsToCompact, leave alone a table whose compaction txn began under the previous
        // leader: it may still be publishing, and a collect now could merge results over its inputs.
        Set<Long> tablesWithStartupCompaction =
                new HashSet<>(compactionManager.getRemainedActiveCompactionTxnWhenStart().values());
        for (PartitionIdentifier partition : compactionManager.getAllPartitions()) {
            if (runningCompactions.containsKey(partition)) {
                continue; // partition is busy with COMPACT_AND_PUBLISH or an earlier PUBLISH_ONLY
            }
            if (!isCompactionAllowed(partition) || tablesWithStartupCompaction.contains(partition.getTableId())) {
                continue;
            }
            PartitionStatistics stats = compactionManager.getStatistics(partition);
            // nextCompactionTime holds back a partition whose last collect failed or found nothing, and one
            // whose table is under an alter.
            if (stats == null || stats.getNextCompactionTime() > now) {
                continue;
            }
            if (stats.getLastPublishTimeMs() <= 0) {
                // Start the max-interval clock the first time this leader sees the partition, so enabling the
                // feature does not fire every partition at once and an idle partition is still collected later.
                stats.setLastPublishTimeMs(now);
            }
            long currentVersion = stats.getCurrentVersion() == null ? 0L : stats.getCurrentVersion().getVersion();
            long versionDelta = currentVersion - stats.getLastPublishVisibleVersion();
            Quantiles score = stats.getCompactionScore();
            String reason = evaluatePublishTrigger(versionDelta, score == null ? 0.0 : score.getMax(),
                    stats.getLastPublishTimeMs(), now);
            if (reason == null) {
                continue;
            }

            // Enforce the concurrency budget before opening a transaction.
            ComputeResource computeResource;
            try {
                computeResource = GlobalStateMgr.getCurrentState().getWarehouseMgr()
                        .getCompactionComputeResource(partition.getTableId());
            } catch (ErrorReportException e) {
                LOG.debug("Resolve warehouse for autonomous publish budget check failed partition={} err={}",
                        partition, e.getMessage());
                continue;
            }
            int limit = limitCache.computeIfAbsent(computeResource, this::compactionTaskLimit);
            int running = runningTaskInfo.getOrDefault(computeResource, 0);
            if (running >= limit) {
                continue; // warehouse saturated this tick; retry on a later tick
            }

            CompactionJob job = startPublishOnly(partition, reason);
            if (job != null) {
                // NOTE: lastPublish* markers are intentionally NOT updated here. Updating
                // before the txn becomes VISIBLE leaves stale state if commit/publish
                // fails: version_delta would compute as 0 and the partition would never
                // be retried until a new visible version appears. The completion handler
                // in scheduleNewCompaction updates these once the job finishes.
                runningCompactions.put(partition, job);
                runningTaskInfo.put(computeResource, running + Math.max(1, job.getNumTabletCompactionTasks()));
            }
        }
    }

    /**
     * Bring up a PUBLISH_ONLY {@link CompactionJob}: open a transaction, build per-BE
     * CompactRequest in COLLECT_AND_PUBLISH mode, dispatch them. Returns null on failure;
     * caller must NOT register a null result.
     */
    private CompactionJob startPublishOnly(PartitionIdentifier partitionIdentifier, String reason) {
        // Recheck because the policy may have changed since the trigger was evaluated.
        if (!isCompactionAllowed(partitionIdentifier)) {
            return null;
        }
        Database db = stateMgr.getLocalMetastore().getDb(partitionIdentifier.getDbId());
        if (db == null) {
            compactionManager.removePartition(partitionIdentifier);
            return null;
        }
        long txnId;
        long visibleVersion;
        OlapTable table;
        PhysicalPartition partition;
        Map<Long, List<Long>> beToTablets;
        ComputeResource computeResource;
        Warehouse warehouse;
        try {
            computeResource = GlobalStateMgr.getCurrentState().getWarehouseMgr()
                    .getCompactionComputeResource(partitionIdentifier.getTableId());
            warehouse = GlobalStateMgr.getCurrentState().getWarehouseMgr().getWarehouse(computeResource.getWarehouseId());
        } catch (ErrorReportException e) {
            LOG.debug("Resolve warehouse for autonomous publish failed partition={} err={}",
                    partitionIdentifier, e.getMessage());
            return null;
        }

        // Intensive path, as in startCompaction: IS on DB + READ on this one table.
        Locker locker = new Locker();
        long tableId = partitionIdentifier.getTableId();
        locker.lockTableWithIntensiveDbLock(db.getId(), tableId, LockType.READ);
        try {
            table = (OlapTable) stateMgr.getLocalMetastore().getTable(db.getId(), tableId);
            // Same deferral as startCompaction: results collected during SCHEMA_CHANGE are discarded with the old
            // tablets, and a compaction version during ROLLUP has no rollup txn vlog, which fails the rollup
            // publish on every retry (RB-320).
            if (table != null && (table.getState() == OlapTable.OlapTableState.SCHEMA_CHANGE
                    || table.getState() == OlapTable.OlapTableState.ROLLUP)) {
                compactionManager.deferCompactionForAlter(partitionIdentifier,
                        Config.lake_compaction_interval_ms_on_failure);
                return null;
            }
            partition = (table != null) ? table.getPhysicalPartition(partitionIdentifier.getPartitionId()) : null;
            if (partition == null) {
                compactionManager.removePartition(partitionIdentifier);
                return null;
            }
            // A split replaces the tablets of a resharding partition; results of the old tablets are dropped.
            if (table.getState() == OlapTable.OlapTableState.TABLET_RESHARD
                    && stateMgr.getTabletReshardJobMgr().isPhysicalPartitionReshardingLocked(table, partition.getId())) {
                compactionManager.enableCompactionAfter(partitionIdentifier,
                        Config.lake_compaction_interval_ms_on_failure);
                return null;
            }
            // The CNs drop a local result whose input rowsets are no longer in this version, so it has to be the
            // partition's real visible version: no other compaction of the partition runs until this job is done.
            visibleVersion = partition.getVisibleVersion();
            beToTablets = collectPartitionTablets(partition, computeResource);
            if (beToTablets.isEmpty()) {
                compactionManager.enableCompactionAfter(partitionIdentifier,
                        Config.lake_compaction_interval_ms_on_failure);
                return null;
            }
            txnId = beginTransaction(partitionIdentifier, partition, computeResource);
            partition.setMinRetainVersion(visibleVersion);
        } catch (RunningTxnExceedException | AnalysisException | LabelAlreadyUsedException
                | DuplicatedRequestException e) {
            compactionManager.enableCompactionAfter(partitionIdentifier, Config.lake_compaction_interval_ms_on_failure);
            LOG.warn("Fail to begin txn for autonomous publish partition={} reason={} err={}",
                    partitionIdentifier, reason, e.getMessage());
            return null;
        } catch (Throwable e) {
            LOG.warn("Unexpected error in autonomous publish setup partition={} err={}", partitionIdentifier,
                    e.getMessage());
            return null;
        } finally {
            locker.unLockTableWithIntensiveDbLock(db.getId(), tableId, LockType.READ);
        }
        // The FE transaction manager assigns the actual commit version; the CNs only check that it is set.
        long newVersion = visibleVersion + 1;

        // A publish-only job carries no compaction score of its own: the score is tracked by the BE-side
        // autonomous compaction that produced the local results being published.
        CompactionJob job = new CompactionJob(db, table, partition, txnId, /*allowPartialSuccess=*/true,
                computeResource, warehouse.getName(), /*scoreBefore=*/null);
        job.setJobType(CompactionJob.JobType.PUBLISH_ONLY);
        job.setPublishBaseVersion(visibleVersion);
        try {
            // File-bundling tables publish from one CombinedTxnLogPB per partition. For those,
            // pick an aggregator BE that owns one of the partition's tablets and
            // submit a single AggregateCompactRequest whose sub-requests carry
            // mode=COLLECT_AND_PUBLISH + skip_write_txnlog=true. The aggregator
            // BE forwards the sub-requests to each owning BE, receives the merged
            // per-tablet TxnLogs in responses, and writes the combined log.
            if (Boolean.TRUE.equals(table.isFileBundling())) {
                CompactionTask aggregateTask = createAggregatePublishOnlyTask(
                        visibleVersion, newVersion, beToTablets, txnId,
                        computeResource, partitionIdentifier.getPartitionId());
                aggregateTask.sendRequest();
                job.setAggregateTask(aggregateTask);
            } else {
                List<CompactionTask> tasks = createPublishOnlyTasks(
                        visibleVersion, newVersion, beToTablets, txnId);
                for (CompactionTask t : tasks) {
                    t.sendRequest();
                }
                job.setTasks(tasks);
            }
            LOG.debug("Started PUBLISH_ONLY job partition={} reason={} visible={} txn={} bundling={}",
                    partitionIdentifier, reason, visibleVersion, txnId, Boolean.TRUE.equals(table.isFileBundling()));
            return job;
        } catch (Exception e) {
            LOG.warn("Fail to dispatch PUBLISH_ONLY tasks partition={} err={}", partitionIdentifier, e.getMessage());
            // The setup block already pinned minRetainVersion to visibleVersion. This job is
            // never registered in runningCompactions (we return null), so the success/failure
            // reset in scheduleNewCompaction will never run for it. Reset here, otherwise the
            // partition's version GC/vacuum stays pinned at visibleVersion indefinitely.
            partition.setMinRetainVersion(0);
            abortTransactionIgnoreError(job, e.getMessage());
            job.finish();
            history.offer(CompactionRecord.build(job, e.getMessage()));
            compactionManager.enableCompactionAfter(partitionIdentifier, Config.lake_compaction_interval_ms_on_failure);
            return null;
        }
    }

    // A PUBLISH_ONLY job that merged no local result has nothing to publish: committing it would only bump the
    // version of every tablet. A CN reports each tablet it merged results for in compact_stats. Older CNs fail an
    // aggregate request without logs with "empty CombinedTxnLogPB".
    private static boolean isEmptyPublishOnly(CompactionJob job, CompactionTask.TaskResult taskResult) {
        if (taskResult == CompactionTask.TaskResult.NONE_SUCCESS) {
            String failMsg = job.getFailMessage();
            return failMsg != null && failMsg.contains("empty CombinedTxnLogPB");
        }
        return !job.hasCollectedResults();
    }

    // Record the outcome of a PUBLISH_ONLY job that is done: the next trigger counts new versions from the version
    // it checked or published, and the max interval from now.
    private static void recordPublishOnlyDone(PartitionStatistics statistics, long publishedVersion) {
        if (statistics == null) {
            return;
        }
        statistics.setLastPublishVisibleVersion(publishedVersion);
        statistics.setLastPublishTimeMs(System.currentTimeMillis());
        Quantiles score = statistics.getCompactionScore();
        if (score != null) {
            statistics.setLastPublishScore(score.getMax());
        }
    }

    private void scheduleNewCompaction() {
        // Check whether there are completed compaction jobs.
        for (Iterator<Map.Entry<PartitionIdentifier, CompactionJob>> iterator = runningCompactions.entrySet().iterator();
                iterator.hasNext(); ) {
            Map.Entry<PartitionIdentifier, CompactionJob> entry = iterator.next();
            PartitionIdentifier partition = entry.getKey();

            // Make sure all running compactions' priority is reset
            PartitionStatistics statistics = compactionManager.getStatistics(partition);
            if (statistics != null && statistics.getPriority() != PartitionStatistics.CompactionPriority.DEFAULT) {
                statistics.resetPriority();
            }

            CompactionJob job = entry.getValue();
            if (!job.transactionHasCommitted()) {
                String errorMsg = null;

                CompactionTask.TaskResult taskResult = job.getResult();
                if (job.getJobType() == CompactionJob.JobType.PUBLISH_ONLY
                        && taskResult != CompactionTask.TaskResult.NOT_FINISHED
                        && isEmptyPublishOnly(job, taskResult)) {
                    // Nothing to publish this round. FE's version_delta trigger can run ahead of the CNs, which
                    // only compact a tablet once its own score is high enough. Drop the txn instead of committing
                    // a version bump of every tablet, and retry once versions accumulate again or, on an idle
                    // partition, at the max interval.
                    job.getPartition().setMinRetainVersion(0);
                    iterator.remove();
                    job.finish();
                    abortTransactionIgnoreException(job, "autonomous publish: nothing to publish this round");
                    recordPublishOnlyDone(statistics, job.getPublishBaseVersion());
                    compactionManager.enableCompactionAfter(partition, Config.lake_compaction_interval_ms_on_success);
                    if (LOG.isDebugEnabled()) {
                        LOG.debug("PUBLISH_ONLY no-op (nothing to publish) partition={}", partition);
                    }
                    continue;
                }
                if (taskResult == CompactionTask.TaskResult.ALL_SUCCESS ||
                        (Config.lake_compaction_allow_partial_success &&
                        job.getAllowPartialSuccess() &&
                        taskResult == CompactionTask.TaskResult.PARTIAL_SUCCESS)) {
                    job.getPartition().setMinRetainVersion(0);
                    try {
                        // PUBLISH_ONLY jobs always need force_publish=true:
                        // tablets without local results have no TxnLog and rely on the
                        // ignore_txn_log + observe_empty_compaction path on the BE to
                        // bump version uniformly with the rest of the partition.
                        boolean forceCommit = (taskResult == CompactionTask.TaskResult.PARTIAL_SUCCESS) ||
                                (job.getJobType() == CompactionJob.JobType.PUBLISH_ONLY);
                        commitCompaction(partition, job, forceCommit);
                        if (!job.transactionHasCommitted()) { // should not happen
                            errorMsg = String.format("Fail to commit transaction %s", job.getDebugString());
                            LOG.error(errorMsg);
                        }
                    } catch (Exception e) {
                        LOG.error("Fail to commit compaction, {} error={}", job.getDebugString(), e.getMessage());
                        errorMsg = "Fail to commit transaction: " + e.getMessage();
                    }
                } else if (taskResult == CompactionTask.TaskResult.PARTIAL_SUCCESS ||
                           taskResult == CompactionTask.TaskResult.NONE_SUCCESS) {
                    job.getPartition().setMinRetainVersion(0);
                    errorMsg = Objects.requireNonNull(job.getFailMessage(), "getFailMessage() is null");
                    LOG.error("Compaction job {} failed: {}", job.getDebugString(), errorMsg);
                    job.abort(); // Abort any executing task, if present.
                } else if (taskResult == CompactionTask.TaskResult.NOT_FINISHED && job.isAborted()
                        && job.getResult() == CompactionTask.TaskResult.NOT_FINISHED) {
                    // The job was aborted (e.g. by tablet-reshard cleaning) but its compaction task has not
                    // finished — the best-effort abort RPC may have been lost. Abort the transaction here so a
                    // waiter does not block on the still-running compaction. getResult() is re-read after the
                    // isAborted() check because the task may have finished since taskResult was first sampled;
                    // if so this branch is skipped and the next cycle commits/fails it normally (an
                    // ALL_SUCCESS aborted job must still commit and cross-publish, not be discarded). This
                    // abort runs on the scheduler thread — the same thread that commits compaction txns — so
                    // it adds no new commit-vs-abort interleaving. The BE/CN task output is orphaned and
                    // reclaimed by vacuum.
                    job.getPartition().setMinRetainVersion(0);
                    errorMsg = "compaction cancelled";
                    LOG.info("Aborting transaction of cancelled compaction job {}", job.getDebugString());
                } else if (taskResult != CompactionTask.TaskResult.NOT_FINISHED) {
                    errorMsg = String.format("Unexpected compaction result: %s, %s", taskResult.name(), job.getDebugString());
                    LOG.error(errorMsg);
                }

                if (errorMsg != null) {
                    iterator.remove();
                    job.finish();
                    history.offer(CompactionRecord.build(job, errorMsg));
                    compactionManager.enableCompactionAfter(partition, Config.lake_compaction_interval_ms_on_failure);
                    abortTransactionIgnoreException(job, errorMsg);
                    if (MetricRepo.hasInit) {
                        MetricRepo.COUNTER_LAKE_COMPACTION_FAILED.increase(1L);
                    }
                    continue;
                }
            }
            if (job.transactionHasCommitted() && job.waitTransactionVisible(50, TimeUnit.MILLISECONDS)) {
                // For PUBLISH_ONLY jobs, record the lastPublish markers ONLY now that
                // the txn has reached VISIBLE. If we updated them at dispatch time and
                // the publish later failed, version_delta would compute as 0 and the
                // partition would never be retried until a new version appeared.
                // Count from the version the CNs collected at: versions committed while
                // the job ran may carry rowsets that no collected result covers yet.
                if (job.getJobType() == CompactionJob.JobType.PUBLISH_ONLY) {
                    recordPublishOnlyDone(statistics, job.getPublishBaseVersion());
                }
                iterator.remove();
                job.finish();
                history.offer(CompactionRecord.build(job));
                long cost = job.getFinishTs() - job.getStartTs();
                if (cost >= /*60 minutes=*/3600000) {
                    LOG.info("Removed published compaction. {} cost={}s running={}", job.getDebugString(),
                            cost / 1000, runningCompactions.size());
                } else if (LOG.isDebugEnabled()) {
                    LOG.debug("Removed published compaction. {} cost={}s running={}", job.getDebugString(),
                            cost / 1000, runningCompactions.size());
                }
                if (MetricRepo.hasInit) {
                    // Mutually exclusive status counters: a partial-success commit lands
                    // only in PARTIAL_SUCCESS, not also in SUCCESS, so dashboards can sum
                    // success + partial + failed without double-counting.
                    if (job.isPartialSuccess()) {
                        MetricRepo.COUNTER_LAKE_COMPACTION_PARTIAL_SUCCESS.increase(1L);
                    } else {
                        MetricRepo.COUNTER_LAKE_COMPACTION_SUCCESS.increase(1L);
                    }
                }
                int factor = (statistics != null) ? statistics.getPunishFactor() : 1;
                compactionManager.enableCompactionAfter(partition, Config.lake_compaction_interval_ms_on_success * factor);
            }
        }

        List<PartitionStatisticsSnapshot> partitions = compactionManager.choosePartitionsToCompact(
                runningCompactions.keySet(), disabledIds.get());
        // When autonomous compaction is enabled, the CNs compact on their own and FE only
        // publishes their results via schedulePartitionPublish(). Score-driven legacy jobs
        // would redo the same work and leave the pending local results stale. An explicit
        // request still runs here: ALTER TABLE COMPACT (MANUAL_COMPACT) and the UNSHARE
        // compaction a tablet split waits for. So does a partition whose score reaches the
        // ingestion slowdown threshold: autonomous compaction is not keeping up with it, e.g.
        // its CN has the BE switch off (a runtime setting is lost on restart). A partition never
        // runs both kinds at once (runningCompactions), and a collect drops the results whose
        // inputs a legacy job replaced.
        if (Config.enable_lake_autonomous_compaction) {
            double fallbackScore = Math.max(Config.lake_ingest_slowdown_threshold,
                    Config.lake_compaction_score_selector_min_score);
            partitions = partitions.stream()
                    .filter(p -> p.getPriority() != PartitionStatistics.CompactionPriority.DEFAULT
                            || p.getCompactionScore().getMax() >= fallbackScore)
                    .collect(Collectors.toList());
        }

        WarehouseManager warehouseManager = GlobalStateMgr.getCurrentState().getWarehouseMgr();
        int limitReachCnt = 0;
        int workerGroupCnt = warehouseManager.getAllWorkerGroupCount();
        Map<ComputeResource, Integer /* Running */> runningTaskInfo = getRunningTaskInfo();
        Map<ComputeResource, CompactionWarehouseInfo> warehouseTaskInfo = new HashMap<>();
        int index = 0;
        while (limitReachCnt < workerGroupCnt && index < partitions.size()) {
            PartitionStatisticsSnapshot partitionStatisticsSnapshot = partitions.get(index++);
            if (!isCompactionAllowed(partitionStatisticsSnapshot.getPartition())) {
                continue;
            }
            CompactionWarehouseInfo info = null;
            try {
                ComputeResource computeResource =
                        warehouseManager.getCompactionComputeResource(partitionStatisticsSnapshot.getPartition().getTableId());
                Warehouse warehouse = warehouseManager.getWarehouse(computeResource.getWarehouseId());
                info = warehouseTaskInfo.get(computeResource);
                if (info == null) {
                    int running = runningTaskInfo.getOrDefault(computeResource, 0);
                    int limit = compactionTaskLimit(computeResource);
                    info = new CompactionWarehouseInfo(warehouse.getName(), computeResource, limit, running);
                    warehouseTaskInfo.put(computeResource, info);
                }
            } catch (ErrorReportException e) { // warehouse not exist or no alive nodes
                // TODO: if warehouse not exist, we will use `lake_compaction_warehouse` next round
                //       if no alive nodes, it might be this warehouse is undergoing a reboot,
                //       do not fall back to `lake_compaction_warehouse` for now
                LOG.debug("get compaction warehouse info for partition {} error, {}",
                        partitionStatisticsSnapshot.getPartition(), e);
                continue;
            }
            if (info.taskRunning >= info.taskLimit) {
                if (!info.limitReached) {
                    limitReachCnt++;
                }
                info.limitReached = true;
                continue;
            }
            CompactionJob job = startCompaction(partitionStatisticsSnapshot, info);
            if (job == null) {
                continue;
            }
            info.taskRunning += job.getNumTabletCompactionTasks();
            runningCompactions.put(partitionStatisticsSnapshot.getPartition(), job);
            if (MetricRepo.hasInit) {
                // Feed the partition's MAX tablet score because the trigger logic itself selects
                // partitions by max score, so this metric reflects the same criterion. Rounded to
                // the nearest integer for the long-valued gauge; sub-integer precision is not needed.
                Quantiles scoreBefore = job.getScoreBefore();
                if (scoreBefore != null) {
                    MetricRepo.recordCompactionScoreAtTrigger(Math.round(scoreBefore.getMax()));
                }
            }
            LOG.debug("Started compaction, {}", job.getDebugString());
        }
    }

    private void abortStaleCompaction(List<PartitionIdentifier> deletedCompactionIdentifiers) {
        if (deletedCompactionIdentifiers == null || deletedCompactionIdentifiers.isEmpty()) {
            return;
        }

        for (PartitionIdentifier partitionIdentifier : deletedCompactionIdentifiers) {
            CompactionJob job = runningCompactions.get(partitionIdentifier);
            if (job != null) {
                job.abort();
            }
        }
    }

    private void abortTransactionIgnoreException(CompactionJob job, String reason) {
        try {
            List<TabletCommitInfo> finishedTablets = job.buildTabletCommitInfo();
            transactionMgr.abortTransaction(job.getDb().getId(), job.getTxnId(), reason, finishedTablets,
                    Collections.emptyList(), null);
        } catch (StarRocksException ex) {
            LOG.error("Fail to abort txn " + job.getTxnId(), ex);
        }
    }

    @VisibleForTesting
    protected int compactionTaskLimit(ComputeResource computeResource) {
        if (Config.lake_compaction_max_tasks >= 0) {
            return Config.lake_compaction_max_tasks;
        }
        List<ComputeNode> aliveComputeNodes =
                GlobalStateMgr.getCurrentState().getWarehouseMgr().getAliveComputeNodes(computeResource);
        return aliveComputeNodes.size() * 16;
    }

    // return deleted partition
    private List<PartitionIdentifier> cleanPhysicalPartition() {
        long now = System.currentTimeMillis();
        if (now - lastPartitionCleanTime >= PARTITION_CLEAN_INTERVAL_SECOND * 1000L) {
            List<PartitionIdentifier> deletedPartitionIdentifiers = compactionManager.getAllPartitions()
                    .stream()
                    .filter(p -> !MetaUtils.isPhysicalPartitionExist(stateMgr, p.getDbId(), p.getTableId(), p.getPartitionId()))
                    .collect(Collectors.toList());

            // ignore those partitions in runningCompactions
            deletedPartitionIdentifiers
                    .stream()
                    .filter(p -> !runningCompactions.containsKey(p)).forEach(compactionManager::removePartition);
            lastPartitionCleanTime = now;
            return deletedPartitionIdentifiers;
        }
        return null;
    }

    protected CompactionJob startCompaction(PartitionStatisticsSnapshot partitionStatisticsSnapshot,
            CompactionWarehouseInfo info) {
        PartitionIdentifier partitionIdentifier = partitionStatisticsSnapshot.getPartition();
        // Recheck because the policy may have changed since candidate selection. Existing jobs are not cancelled.
        if (!isCompactionAllowed(partitionIdentifier)) {
            return null;
        }
        boolean unshare = partitionStatisticsSnapshot.getPriority() == PartitionStatistics.CompactionPriority.UNSHARE;
        Database db = stateMgr.getLocalMetastore().getDb(partitionIdentifier.getDbId());
        if (db == null) {
            compactionManager.removePartition(partitionIdentifier);
            return null;
        }

        long txnId;
        long currentVersion;
        OlapTable table;
        PhysicalPartition partition;
        Map<Long, List<Long>> beToTablets;
        boolean manualCompaction;

        // Intensive path: IS on DB + READ on this one table. The critical section
        // only reads / mutates state of one known table (partition lookup,
        // collectPartitionTablets, beginTransaction, setMinRetainVersion). Concurrent
        // schema change on this table takes IX + table-WRITE which still conflicts
        // with our table-READ, preserving the "no shadow index appears before
        // beginTransaction" invariant the original comment below relies on.
        Locker locker = new Locker();
        long tableId = partitionIdentifier.getTableId();
        locker.lockTableWithIntensiveDbLock(db.getId(), tableId, LockType.READ);

        try {
            // lake table or lake materialized view
            table = (OlapTable) stateMgr.getLocalMetastore()
                        .getTable(db.getId(), tableId);

            // Skip compaction while the table is under an alter that makes it wasteful or unsafe:
            //   - SCHEMA_CHANGE: the compacted data would be discarded once the schema change finishes.
            //   - ROLLUP: both lake rollup paths (LakeRollupJob for hash tables and sync MVs, LakeRangeRollupJob
            //     for range-distribution tables) publish the new index by replaying the rollup tablets' per-version
            //     txn vlogs over [alter_version + 1, commit_version). A compaction only writes the visible (base)
            //     index tablets, so a compaction version inside that range has no rollup vlog and the rollup
            //     publish fails on every retry, wedging the job forever (RB-320).
            // An alter that still waits for earlier transactions when a partition starts rejecting commits is
            // cancelled (LakeAlterWaitGuard), allowing compaction to resume when the table returns to NORMAL.
            if (table != null && (table.getState() == OlapTable.OlapTableState.SCHEMA_CHANGE
                    || table.getState() == OlapTable.OlapTableState.ROLLUP)) {
                long retryAfterMs = Config.lake_compaction_interval_ms_on_failure;
                compactionManager.deferCompactionForAlter(partitionIdentifier, retryAfterMs);
                logCompactionSkippedByAlter(db, table, partitionStatisticsSnapshot, retryAfterMs);
                return null;
            }
            partition = (table != null) ? table.getPhysicalPartition(partitionIdentifier.getPartitionId()) : null;
            if (partition == null) {
                compactionManager.removePartition(partitionIdentifier);
                return null;
            }
            // A full UNSHARE rewrite needs to be the only compaction on its occupied partition.
            // Other physical partitions keep compacting while this table retains its aggregate barrier.
            boolean isPartitionResharding = table.getState() == OlapTable.OlapTableState.TABLET_RESHARD
                    && stateMgr.getTabletReshardJobMgr().isPhysicalPartitionReshardingLocked(table, partition.getId());
            if (!unshare && isPartitionResharding && TabletReshardUtils.splitRewritesEveryShard(table)) {
                compactionManager.enableCompactionAfter(partitionIdentifier,
                        Config.lake_compaction_interval_ms_on_failure);
                return null;
            }
            // An UNSHARE is served when a reshard asks for it on a partition its split left unsharing, or when
            // ALTER TABLE COMPACT asks for it on a table whose COMPACT unshares. The latter also runs through a
            // reshard like any compaction (aborted by reshard cleanup while uncommitted, cross-published to the
            // split children once committed): holding it back would stop the partition from compacting for the
            // whole reshard. It is served in every table state that reaches this point, as the ordinary
            // compaction that COMPACT asks for on any other table is.
            boolean reshardUnshare = isPartitionResharding && partition.isUnsharing() && table.isFileBundling();
            boolean compactUnshare = TabletReshardUtils.compactUnsharesSharedFiles(table);
            if (unshare && !reshardUnshare && !compactUnshare) {
                // Clear the marker before dropping the request. Priority is otherwise only reset for
                // partitions that made it into runningCompactions, and this one never will -- while
                // the retained priority would route every retry back here as UNSHARE, so the partition
                // would be refused on each retry and its ordinary compaction would never resume.
                // Reachable across a leader switch: a new leader can retrigger
                // UNSHARE while the committed transaction is still becoming visible, and the cutover
                // returns the table to NORMAL before this request is served.
                compactionManager.resetPriority(partitionIdentifier);
                compactionManager.enableCompactionAfter(partitionIdentifier,
                        Config.lake_compaction_interval_ms_on_failure);
                LOG.warn("Ignore stale UNSHARE compaction request for partition {}", partitionIdentifier);
                return null;
            }
            manualCompaction = isManualCompaction(partitionStatisticsSnapshot.getPriority(), reshardUnshare);

            currentVersion = partition.getVisibleVersion();

            beToTablets = collectPartitionTablets(partition, info.computeResource);
            if (beToTablets.isEmpty()) {
                compactionManager.enableCompactionAfter(partitionIdentifier, Config.lake_compaction_interval_ms_on_failure);
                return null;
            }

            // Note: call `beginTransaction()` while holding the per-table READ lock (intensive path) to make sure
            // no shadow index will be added to this table (i.e., no schema change) before calling `beginTransaction()`.
            txnId = beginTransaction(partitionIdentifier, partition, info.computeResource);

            partition.setMinRetainVersion(currentVersion);

        } catch (RunningTxnExceedException | AnalysisException | LabelAlreadyUsedException | DuplicatedRequestException e) {
            compactionManager.enableCompactionAfter(partitionIdentifier, Config.lake_compaction_interval_ms_on_failure);
            LOG.error("Fail to create transaction for compaction job. {}", e.getMessage());
            return null;
        } catch (Throwable e) {
            LOG.error("Unknown error: {}", e.getMessage());
            return null;
        } finally {
            locker.unLockTableWithIntensiveDbLock(db.getId(), tableId, LockType.READ);
        }

        long nextCompactionInterval = Config.lake_compaction_interval_ms_on_success;
        boolean allowPartialSuccess = !unshare && Config.lake_compaction_allow_partial_success;
        CompactionJob job = new CompactionJob(db, table, partition, txnId, allowPartialSuccess,
                                              info.computeResource, info.warehouseName,
                                              partitionStatisticsSnapshot.getCompactionScore(), unshare);
        try {
            if (table.isFileBundling()) {
                CompactionTask task = createAggregateCompactionTask(currentVersion, beToTablets, txnId,
                        partitionStatisticsSnapshot.getPriority(), manualCompaction, info.computeResource,
                        partition.getId(), table);
                task.sendRequest();
                job.setAggregateTask(task);
            } else {
                List<CompactionTask> tasks = createCompactionTasks(currentVersion, beToTablets, txnId,
                        job.getAllowPartialSuccess(), partitionStatisticsSnapshot.getPriority(), manualCompaction, table);
                for (CompactionTask task : tasks) {
                    task.sendRequest();
                }
                job.setTasks(tasks);
            }
            return job;
        } catch (Exception e) {
            LOG.error(e.getMessage(), e);
            partition.setMinRetainVersion(0);
            nextCompactionInterval = Config.lake_compaction_interval_ms_on_failure;
            abortTransactionIgnoreError(job, e.getMessage());
            job.finish();
            history.offer(CompactionRecord.build(job, e.getMessage()));
            if (MetricRepo.hasInit) {
                MetricRepo.COUNTER_LAKE_COMPACTION_FAILED.increase(1L);
            }
            return null;
        } finally {
            compactionManager.enableCompactionAfter(partitionIdentifier, nextCompactionInterval);
        }
    }

    // While an alter pauses compaction, the partition's compaction score keeps climbing under ingestion, and
    // loads get delayed or rejected with a hint to raise compaction concurrency, which cannot help. Log each
    // skip so an operator can tie the score to the running alter job. The partition id and score match
    // PARTITION_ID and MAX_CS in information_schema.partitions_meta. A skipped partition is retried at most
    // once per retryAfterMs, so log at INFO only while its score already delays or rejects commits into it, and
    // at DEBUG otherwise to keep a wide table from flooding fe.log.
    private static void logCompactionSkippedByAlter(Database db, OlapTable table, PartitionStatisticsSnapshot snapshot,
                                                    long retryAfterMs) {
        double score = snapshot.getCompactionScore().getMax();
        Level level = CommitRateLimiter.throttlesIngestion(score) ? Level.INFO : Level.DEBUG;
        LOG.log(level, "Skip compaction of partition {} of table {}.{} while the table is in {} state, compaction "
                        + "score: {}. Compaction resumes after the alter job finishes; next check in {}ms",
                snapshot.getPartition().getPartitionId(), db.getFullName(), table.getName(), table.getState(), score,
                retryAfterMs);
    }

    // ALTER TABLE COMPACT asks for a manual compaction: MANUAL_COMPACT, or UNSHARE on a table whose COMPACT unshares,
    // where a tablet with nothing to unshare runs the manual compaction instead. A split's own UNSHARE is not manual.
    @VisibleForTesting
    static boolean isManualCompaction(PartitionStatistics.CompactionPriority priority, boolean reshardUnshare) {
        return priority == PartitionStatistics.CompactionPriority.MANUAL_COMPACT
                || (priority == PartitionStatistics.CompactionPriority.UNSHARE && !reshardUnshare);
    }

    private static boolean allowBaseCompaction(OlapTable table, boolean manualCompaction) {
        // An explicit manual request is an operator override. The forbidden
        // ranges only limit automatic base compaction.
        return manualCompaction ||
                !CompactionControlScheduler.isBaseCompactionForbidden(
                        table.getBaseCompactionForbiddenTimeRanges(), new Date());
    }

    @NotNull
    private List<CompactionTask> createCompactionTasks(long currentVersion, Map<Long, List<Long>> beToTablets, long txnId,
            boolean allowPartialSuccess, PartitionStatistics.CompactionPriority priority, boolean manualCompaction,
            OlapTable table) throws StarRocksException, RpcException {
        List<CompactionTask> tasks = new ArrayList<>();

        // Get parallel compaction configuration from table property
        // maxParallel > 0 means parallel compaction is enabled
        int maxParallel = table.getTableProperty().getLakeCompactionMaxParallel();
        boolean allowBaseCompaction = allowBaseCompaction(table, manualCompaction);

        for (Map.Entry<Long, List<Long>> entry : beToTablets.entrySet()) {
            ComputeNode node = systemInfoService.getBackendOrComputeNode(entry.getKey());
            if (node == null) {
                throw new StarRocksException("Node " + entry.getKey() + " has been dropped");
            }

            LakeService service = BrpcProxy.getLakeService(node.getHost(), node.getBrpcPort());

            CompactRequest request = new CompactRequest();
            request.tabletIds = entry.getValue();
            request.txnId = txnId;
            request.version = currentVersion;
            request.timeoutMs = LakeService.TIMEOUT_COMPACT;
            request.allowPartialSuccess = allowPartialSuccess;
            request.encryptionMeta = GlobalStateMgr.getCurrentState().getKeyMgr().getCurrentKEKAsEncryptionMeta();
            request.forceBaseCompaction = manualCompaction;
            request.allowBaseCompaction = allowBaseCompaction;
            request.enableTabletWriteLog = table.enableTabletWriteLog();
            request.unshareSegments = priority == PartitionStatistics.CompactionPriority.UNSHARE;

            // Set parallel compaction configuration if enabled via table property
            // maxParallel > 0 means parallel compaction is enabled
            if (maxParallel > 0) {
                com.starrocks.proto.TabletParallelConfig parallelConfig = new com.starrocks.proto.TabletParallelConfig();
                parallelConfig.enableParallel = true;
                parallelConfig.maxParallelPerTablet = maxParallel;
                // maxBytesPerSubtask is controlled by BE config lake_compaction_max_bytes_per_subtask
                // Set to 0 to let BE use its own config
                parallelConfig.maxBytesPerSubtask = 0L;
                request.parallelConfig = parallelConfig;
            }

            // NOTE: do NOT set writeToLocalResult here. Legacy COMPACT_AND_PUBLISH jobs
            // must keep writing TxnLog to remote storage so the existing publish flow
            // can pick them up. Autonomous EXECUTE-side compactions that should write
            // local results are dispatched by Phase 4's BE-side LakeCompactionManager,
            // not by this FE-driven path.
            CompactionTask task = new CompactionTask(node.getId(), service, request);
            tasks.add(task);
        }
        return tasks;
    }

    /**
     * Build PUBLISH_ONLY tasks: one CompactRequest per BE that owns tablets in this partition,
     * with mode=COLLECT_AND_PUBLISH. BE will gather locally-cached CompactionResultPB files
     * (filtered by visible_version) into OpParallelCompaction and publish_version with
     * force_publish=true so all tablets reach new_version uniformly.
     */
    @NotNull
    private List<CompactionTask> createPublishOnlyTasks(long visibleVersion, long newVersion,
            Map<Long, List<Long>> beToTablets, long txnId) throws StarRocksException, RpcException {
        List<CompactionTask> tasks = new ArrayList<>();
        for (Map.Entry<Long, List<Long>> entry : beToTablets.entrySet()) {
            ComputeNode node = systemInfoService.getBackendOrComputeNode(entry.getKey());
            if (node == null) {
                throw new StarRocksException("Node " + entry.getKey() + " has been dropped");
            }
            LakeService service = BrpcProxy.getLakeService(node.getHost(), node.getBrpcPort());

            CompactRequest request = new CompactRequest();
            request.tabletIds = entry.getValue();
            request.txnId = txnId;
            // mode requires both visible_version and new_version
            request.mode = com.starrocks.proto.CompactionMode.COLLECT_AND_PUBLISH;
            request.visibleVersion = visibleVersion;
            request.newVersion = newVersion;
            // version field is unused by BE in COLLECT_AND_PUBLISH path but the proto needs it set
            // to keep older validation happy; we use visibleVersion.
            request.version = visibleVersion;
            request.timeoutMs = Config.lake_compaction_publish_timeout_seconds * 1000L;
            request.allowPartialSuccess = true;
            request.encryptionMeta = GlobalStateMgr.getCurrentState().getKeyMgr().getCurrentKEKAsEncryptionMeta();

            CompactionTask task = new CompactionTask(node.getId(), service, request);
            tasks.add(task);
        }
        return tasks;
    }

    /**
     * Build the aggregate-based PUBLISH_ONLY task used for file-bundling tables.
     * Picks one aggregator BE among those owning tablets in the partition, then
     * packages one sub-CompactRequest per owning BE. Each sub-request has:
     *   - mode = COLLECT_AND_PUBLISH (BE loads local CompactionResultPB)
     *   - skip_write_txnlog = true   (per-BE handler returns the merged TxnLog
     *     in response.txn_logs instead of writing per-tablet TxnLog to remote)
     *   - visible_version / new_version propagated for force_publish semantics
     *
     * The aggregator BE collects the per-tablet TxnLogs from every sub-response
     * and writes a single CombinedTxnLogPB via put_combined_txn_log; FE then
     * commits the txn and PublishVersionDaemon dispatches aggregate_publish_version
     * which is the only publish RPC that understands the combined log layout.
     */
    @NotNull
    private CompactionTask createAggregatePublishOnlyTask(long visibleVersion, long newVersion,
            Map<Long, List<Long>> beToTablets, long txnId, ComputeResource computeResource, long partitionId)
            throws StarRocksException, RpcException {
        AggregateCompactRequest aggRequest = new AggregateCompactRequest();
        aggRequest.requests = Lists.newArrayList();
        aggRequest.computeNodes = Lists.newArrayList();
        aggRequest.partitionId = partitionId;

        List<ComputeNode> candidateAggregatorNodes = Lists.newArrayList();
        for (Map.Entry<Long, List<Long>> entry : beToTablets.entrySet()) {
            ComputeNode node = systemInfoService.getBackendOrComputeNode(entry.getKey());
            if (node == null) {
                throw new StarRocksException("Node " + entry.getKey() + " has been dropped");
            }
            candidateAggregatorNodes.add(node);

            ComputeNodePB nodePB = new ComputeNodePB();
            // Resolved IP, as in createAggregateCompactionTask: the aggregator looks it up in its stub cache.
            nodePB.setHost(node.getIP());
            nodePB.setBrpcPort(node.getBrpcPort());
            nodePB.setId(entry.getKey());

            CompactRequest sub = new CompactRequest();
            sub.tabletIds = entry.getValue();
            sub.txnId = txnId;
            sub.mode = com.starrocks.proto.CompactionMode.COLLECT_AND_PUBLISH;
            sub.visibleVersion = visibleVersion;
            sub.newVersion = newVersion;
            // version proto field kept set for older validation paths.
            sub.version = visibleVersion;
            sub.timeoutMs = Config.lake_compaction_publish_timeout_seconds * 1000L;
            sub.allowPartialSuccess = true;
            sub.skipWriteTxnlog = true;
            sub.encryptionMeta = GlobalStateMgr.getCurrentState().getKeyMgr().getCurrentKEKAsEncryptionMeta();

            aggRequest.requests.add(sub);
            aggRequest.computeNodes.add(nodePB);
        }

        ComputeNode aggregatorNode = LakeAggregator.chooseAggregatorNode(computeResource, candidateAggregatorNodes);
        if (aggregatorNode == null) {
            throw new NoAliveBackendException("No alive compute node available for aggregate autonomous publish");
        }
        LakeService service = BrpcProxy.getLakeService(aggregatorNode.getHost(), aggregatorNode.getBrpcPort());
        return new AggregateCompactionTask(aggregatorNode.getId(), service, aggRequest);
    }

    @NotNull
    private CompactionTask createAggregateCompactionTask(long currentVersion, Map<Long, List<Long>> beToTablets, long txnId,
            PartitionStatistics.CompactionPriority priority, boolean manualCompaction, ComputeResource computeResource,
            long partitionId, OlapTable table) throws StarRocksException, RpcException {
        // 1. build AggregateCompactRequest
        AggregateCompactRequest aggRequest = new AggregateCompactRequest();
        aggRequest.requests = Lists.newArrayList();
        aggRequest.computeNodes = Lists.newArrayList();
        aggRequest.partitionId = partitionId;

        // Get parallel compaction configuration from table property
        // maxParallel > 0 means parallel compaction is enabled
        int maxParallel = table.getTableProperty().getLakeCompactionMaxParallel();

        // Track the candidate aggregator nodes (those that actually own tablets in the
        // batch). We prefer one of them as aggregator so the BE side can resolve the
        // first tablet id locally through the staros worker cache when deriving the
        // combined_txn_log / bundle_tablet_metadata file path.
        List<ComputeNode> candidateAggregatorNodes = Lists.newArrayList();

        for (Map.Entry<Long, List<Long>> entry : beToTablets.entrySet()) {
            ComputeNode node = systemInfoService.getBackendOrComputeNode(entry.getKey());
            if (node == null) {
                throw new StarRocksException("Node " + entry.getKey() + " has been dropped");
            }
            candidateAggregatorNodes.add(node);
            ComputeNodePB nodePB = new ComputeNodePB();
            // Resolved IP rather than hostname, for the same reason as the aggregate publish path:
            // the aggregator feeds this straight into LakeServiceBrpcStubCache::get_stub(), which
            // must resolve before it can even look up its cache. See Utils#createSubRequestForAggregatePublish.
            nodePB.setHost(node.getIP());
            nodePB.setBrpcPort(node.getBrpcPort());
            nodePB.setId(entry.getKey());

            CompactRequest request = new CompactRequest();
            request.tabletIds = entry.getValue();
            request.txnId = txnId;
            request.version = currentVersion;
            request.timeoutMs = LakeService.TIMEOUT_COMPACT;
            request.allowPartialSuccess = false;
            request.encryptionMeta = GlobalStateMgr.getCurrentState().getKeyMgr().getCurrentKEKAsEncryptionMeta();
            request.forceBaseCompaction = manualCompaction;
            request.allowBaseCompaction = allowBaseCompaction(table, manualCompaction);
            request.enableTabletWriteLog = table.enableTabletWriteLog();
            request.skipWriteTxnlog = true;
            request.unshareSegments = priority == PartitionStatistics.CompactionPriority.UNSHARE;

            // Set parallel compaction configuration if enabled via table property
            // maxParallel > 0 means parallel compaction is enabled
            if (maxParallel > 0) {
                com.starrocks.proto.TabletParallelConfig parallelConfig = new com.starrocks.proto.TabletParallelConfig();
                parallelConfig.enableParallel = true;
                parallelConfig.maxParallelPerTablet = maxParallel;
                // maxBytesPerSubtask is controlled by BE config lake_compaction_max_bytes_per_subtask
                // Set to 0 to let BE use its own config
                parallelConfig.maxBytesPerSubtask = 0L;
                request.parallelConfig = parallelConfig;
            }

            aggRequest.requests.add(request);
            aggRequest.computeNodes.add(nodePB);
        }

        // 2. pick aggregator node and build lake service
        ComputeNode aggregatorNode = LakeAggregator.chooseAggregatorNode(computeResource, candidateAggregatorNodes);
        if (aggregatorNode == null) {
            throw new NoAliveBackendException("No alive compute node available for aggregate compaction");
        }
        LakeService service = BrpcProxy.getLakeService(aggregatorNode.getHost(), aggregatorNode.getBrpcPort());

        // 3. build AggregateCompactionTask
        return new AggregateCompactionTask(aggregatorNode.getId(), service, aggRequest);
    }

    @NotNull
    protected Map<Long, List<Long>> collectPartitionTablets(PhysicalPartition partition, ComputeResource computeResource) {
        List<MaterializedIndex> visibleIndexes =
                partition.getLatestMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE);
        Map<Long, List<Long>> beToTablets = new HashMap<>();

        final WarehouseManager warehouseManager = GlobalStateMgr.getCurrentState().getWarehouseMgr();
        for (MaterializedIndex index : visibleIndexes) {
            for (Tablet tablet : index.getTablets()) {
                ComputeNode computeNode = warehouseManager.getComputeNodeAssignedToTablet(computeResource, tablet.getId());
                if (computeNode == null) {
                    beToTablets.clear();
                    return beToTablets;
                }

                beToTablets.computeIfAbsent(computeNode.getId(), k -> Lists.newArrayList()).add(tablet.getId());
            }
        }
        return beToTablets;
    }

    // REQUIRE: has acquired the read lock of Database.
    protected long beginTransaction(PartitionIdentifier partition, PhysicalPartition physicalPartition,
            ComputeResource computeResource)
            throws RunningTxnExceedException, AnalysisException, LabelAlreadyUsedException, DuplicatedRequestException {
        long dbId = partition.getDbId();
        long tableId = partition.getTableId();
        long partitionId = partition.getPartitionId();
        long currentTs = System.currentTimeMillis();
        TransactionState.LoadJobSourceType loadJobSourceType = TransactionState.LoadJobSourceType.LAKE_COMPACTION;
        TransactionState.TxnSourceType txnSourceType = TransactionState.TxnSourceType.FE;
        TransactionState.TxnCoordinator coordinator = new TransactionState.TxnCoordinator(txnSourceType, HOST_NAME);
        String label = String.format("COMPACTION_%d-%d-%d-%d", dbId, tableId, partitionId, currentTs);

        long txnId = transactionMgr.beginTransaction(dbId, Lists.newArrayList(tableId), label, coordinator,
                loadJobSourceType, Config.lake_compaction_default_timeout_second, computeResource);

        // Register loaded indexes so prePrepared() validates the same indexes that were collected,
        // not the latest (which may change due to tablet split).
        TransactionState txnState = transactionMgr.getTransactionState(dbId, txnId);
        if (txnState != null) {
            List<Long> indexIds = physicalPartition.getLatestMaterializedIndices(
                    MaterializedIndex.IndexExtState.VISIBLE)
                    .stream().map(MaterializedIndex::getId)
                    .collect(Collectors.toList());
            txnState.addPartitionLoadedIndexes(tableId, physicalPartition.getId(), indexIds);
        }

        return txnId;
    }

    private void commitCompaction(PartitionIdentifier partition, CompactionJob job, boolean forceCommit)
            throws StarRocksException {
        List<TabletCommitInfo> commitInfoList = job.buildTabletCommitInfo();

        Database db = stateMgr.getLocalMetastore().getDb(partition.getDbId());
        if (db == null) {
            throw new MetaNotFoundException("database not exist");
        }

        VisibleStateWaiter waiter;

        TransactionState transactionState = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                .getTransactionState(db.getId(), job.getTxnId());
        List<Long> tableIdList = transactionState.getTableIdList();
        Locker locker = new Locker();
        locker.lockTablesWithIntensiveDbLock(db.getId(), tableIdList, LockType.WRITE);
        try {
            CompactionTxnCommitAttachment attachment = null;
            if (forceCommit || job.isUnshare()) {
                attachment = new CompactionTxnCommitAttachment(forceCommit, job.isUnshare());
            }
            waiter = transactionMgr.commitTransaction(db.getId(), job.getTxnId(), commitInfoList,
                    Collections.emptyList(), attachment);
            job.getPartition().incExtraFileSize(job.getSuccessCompactInputFileSize());
        } finally {
            locker.unLockTablesWithIntensiveDbLock(db.getId(), tableIdList, LockType.WRITE);
        }
        if (waiter != null) {
            job.setVisibleStateWaiter(waiter);
            job.setCommitTs(System.currentTimeMillis());
        }
    }

    private void abortTransactionIgnoreError(CompactionJob job, String reason) {
        try {
            List<TabletCommitInfo> finishedTablets = job.buildTabletCommitInfo();
            transactionMgr.abortTransaction(job.getDb().getId(), job.getTxnId(), reason, finishedTablets,
                    Collections.emptyList(), null);
        } catch (StarRocksException ex) {
            LOG.error(ex);
        }
    }

    // get running compaction and history compaction, sorted by descending start time
    @NotNull
    List<CompactionRecord> getHistory() {
        List<CompactionRecord> list = new ArrayList<>();
        history.forEach(list::add);
        for (CompactionJob job : getRunningCompactions().values()) {
            list.add(CompactionRecord.build(job));
        }
        Collections.sort(list, new Comparator<CompactionRecord>() {
            @Override
            public int compare(CompactionRecord l, CompactionRecord r) {
                return l.getStartTs() > r.getStartTs() ? 1 : (l.getStartTs() < r.getStartTs()) ? -1 : 0;
            }
        });
        return list;
    }

    @NotNull
    public void cancelCompaction(long txnId) {
        for (Iterator<Map.Entry<PartitionIdentifier, CompactionJob>> iterator = runningCompactions.entrySet().iterator();
                iterator.hasNext(); ) {
            Map.Entry<PartitionIdentifier, CompactionJob> entry = iterator.next();
            CompactionJob job = entry.getValue();

            if (job.getTxnId() == txnId) {
                // just abort compaction task here, the background thread can abort transaction automatically
                job.abort();
                break;
            }
        }
    }

    /**
     * Handle the previous (txn id no greater than {@code endTransactionId}) in-flight compactions on
     * the given table for a tablet-reshard CLEANING phase, so it does not have to wait for slow
     * compaction before cleaning up.
     *
     * <p>For a compaction on a physical partition in {@code abortPartitionIds} (a subset of
     * {@code includePartitionIds}, e.g. the partitions where a split job really split a tablet), an
     * uncommitted pre-reshard compaction is aborted (it is dropped when it is cross-published to the
     * child tablets anyway, so aborting loses nothing). An already-committed compaction has taken a
     * partition version and must still publish so its version cross-publishes onto the child tablets,
     * hence it is left running for the previous-transactions wait to drain.
     *
     * <p>A compaction on a partition in {@code includePartitionIds} but NOT in {@code abortPartitionIds}
     * is left running and its txn id is not returned, so the previous-transactions wait drains it. A
     * caller leaves out a partition whose compaction stays valid through the reshard, such as one where
     * every tablet was kept as an identical tablet: the compaction commits against the indexes it
     * registered when it began and publishes onto the identical tablets.
     *
     * <p>A compaction on a partition NOT in {@code includePartitionIds} is unaffected by the reshard: it
     * is neither cancelled nor needs to be waited on. Its txn id is returned so the caller can exclude
     * it from the previous-transactions wait.
     *
     * <p>An UNSHARE on a partition that is unsharing is the one the current reshard job started, and it is
     * never cancelled. Its transaction can equal {@code endTransactionId} because the reshard job records
     * the next transaction id before triggering UNSHARE; cancelling that equality case would make a
     * successful UNSHARE appear as a failed compaction in history. It remains part of the
     * previous-transactions wait until it publishes.
     *
     * <p>For any other uncommitted compaction this only requests the abort of the compaction task. The
     * compaction scheduler thread then aborts the transaction: {@link #scheduleNewCompaction} aborts an
     * aborted job's transaction even if its task has not finished (e.g. because the best-effort abort RPC
     * was lost), so the previous-transactions wait drains without blocking on the original long-running
     * compaction. Doing the transaction abort there keeps it on the same thread that commits compaction
     * transactions, so it adds no new commit-vs-abort interleaving. It is safe to re-issue every cleaning
     * retry — {@link CompactionJob#abort} is idempotent once the abort has been requested.
     *
     * @return the txn ids of compactions on partitions not in {@code includePartitionIds}.
     */
    public Set<Long> cancelPreviousCompactions(long endTransactionId, long dbId, long tableId,
                                               Set<Long> includePartitionIds, Set<Long> abortPartitionIds) {
        Set<Long> ignoredTxnIds = new HashSet<>();
        for (Map.Entry<PartitionIdentifier, CompactionJob> entry : runningCompactions.entrySet()) {
            PartitionIdentifier partition = entry.getKey();
            CompactionJob job = entry.getValue();
            if (partition.getDbId() != dbId || partition.getTableId() != tableId
                    || job.getTxnId() > endTransactionId) {
                continue;
            }
            if (!includePartitionIds.contains(partition.getPartitionId())) {
                ignoredTxnIds.add(job.getTxnId());
                continue;
            }
            if (!abortPartitionIds.contains(partition.getPartitionId())) {
                continue;
            }
            boolean reshardOwnUnshare = job.isUnshare() && job.getPartition().isUnsharing();
            if (!reshardOwnUnshare && !job.transactionHasCommitted()) {
                job.abort();
            }
        }
        return ignoredTxnIds;
    }

    protected ConcurrentHashMap<PartitionIdentifier, CompactionJob> getRunningCompactions() {
        return runningCompactions;
    }

    // Total number of tablets currently being compacted across all running jobs. This is the
    // same unit the scheduler caps with Config.lake_compaction_max_tasks (see the per-warehouse
    // taskRunning accounting and getRunningTaskInfo()), i.e. one running compaction "task" == one
    // tablet still awaiting its BE/CN response. getNumTabletCompactionTasks() counts only
    // not-yet-done tasks, so a job in its commit/visibility phase (all responses in, not yet
    // removed from runningCompactions) contributes 0; this count can therefore be either above
    // or below the running-job count. Weakly-consistent read over the ConcurrentHashMap; no
    // locking needed.
    public int getRunningTabletCompactionTaskCount() {
        return getRunningCompactions().values().stream().mapToInt(CompactionJob::getNumTabletCompactionTasks).sum();
    }

    public void setScoreAfter(PartitionIdentifier partition, Quantiles scoreAfter) {
        CompactionJob job = runningCompactions.get(partition);
        if (job != null) {
            job.setScoreAfter(scoreAfter);
        }
    }

    public boolean existCompaction(long txnId) {
        for (Iterator<Map.Entry<PartitionIdentifier, CompactionJob>> iterator = getRunningCompactions().entrySet().iterator();
                iterator.hasNext(); ) {
            Map.Entry<PartitionIdentifier, CompactionJob> entry = iterator.next();
            CompactionJob job = entry.getValue();
            if (job.getTxnId() == txnId) {
                return true;
            }
        }
        return false;
    }

    private static class SynchronizedCircularQueue<E> {
        private CircularFifoQueue<E> q;

        SynchronizedCircularQueue(int size) {
            q = new CircularFifoQueue<>(size);
        }

        synchronized void changeMaxSize(int newMaxSize) {
            if (newMaxSize == q.maxSize()) {
                return;
            }
            CircularFifoQueue<E> newQ = new CircularFifoQueue<>(newMaxSize);
            for (E e : q) {
                newQ.offer(e);
            }
            q = newQ;
        }

        synchronized void offer(E e) {
            q.offer(e);
        }

        synchronized void forEach(Consumer<? super E> consumer) {
            q.forEach(consumer);
        }
    }

    public boolean isTableDisabled(Long tableId) {
        return disabledIds.get().contains(tableId);
    }

    boolean isCompactionAllowed(PartitionIdentifier partition) {
        Set<Long> allowed = allowedTableIds.get();
        Set<Long> disabled = disabledIds.get();
        return !disabled.contains(partition.getTableId()) && !disabled.contains(partition.getPartitionId())
                && (allowed == null || allowed.contains(partition.getTableId()));
    }

    void updateCompactionAllowlist(String mode, String tableIds) {
        Set<Long> newAllowedIds = new HashSet<>();
        if ("NORMAL".equals(mode.trim())) {
            allowedTableIds.set(null);
        } else {
            try {
                if (!"ALLOWLIST".equals(mode.trim())) {
                    throw new IllegalArgumentException("Mode must be NORMAL or ALLOWLIST");
                }
                String value = tableIds.trim();
                if (!value.isEmpty()) {
                    for (String id : value.split(";", -1)) {
                        long parsedId = Long.parseLong(id.trim());
                        if (parsedId <= 0) {
                            throw new NumberFormatException("IDs must be positive");
                        }
                        newAllowedIds.add(parsedId);
                    }
                }
                allowedTableIds.set(Collections.unmodifiableSet(newAllowedIds));
            } catch (IllegalArgumentException e) {
                // Fail closed, including at startup: a typo must not enable compaction on migrating tables.
                allowedTableIds.set(Collections.emptySet());
                LOG.warn("Invalid compaction mode '{}' or table allowlist '{}'; no new compactions will be scheduled. " +
                        "Use NORMAL or ALLOWLIST and positive table IDs separated by semicolons", mode, tableIds);
            }
        }
    }

    public boolean isPartitionDisabled(Long partitionId) {
        return disabledIds.get().contains(partitionId);
    }

    public void disableTableOrPartitionId(String disableIdsStr) {
        Set<Long> newDisabledIds = new HashSet<>();
        if (!disableIdsStr.isEmpty()) {
            String[] arr = disableIdsStr.split(";");
            for (String a : arr) {
                try {
                    long l = Long.parseLong(a);
                    newDisabledIds.add(l);
                } catch (NumberFormatException e) {
                    LOG.warn("Bad format of disable string: {}, now is {}, should be like \"Id1;Id2\"",
                            e, disableIdsStr);
                    return;
                }
            }
        }
        disabledIds.set(Collections.unmodifiableSet(newDisabledIds));
    }

    private Map<ComputeResource, Integer> getRunningTaskInfo() {
        Map<ComputeResource, Integer> runningTaskInfo = new HashMap<>();
        runningCompactions.values().stream().forEach((job) -> {
            ComputeResource computeResource = job.getComputeResource();
            int running = runningTaskInfo.getOrDefault(computeResource, 0);
            runningTaskInfo.put(computeResource, running + job.getNumTabletCompactionTasks());
        });
        return runningTaskInfo;
    }
}
