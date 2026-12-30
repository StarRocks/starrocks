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

package com.starrocks.alter.reshard;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.gson.annotations.SerializedName;
import com.staros.proto.FileCacheInfo;
import com.starrocks.alter.reshard.ReshardingPhysicalPartition.PublishResult;
import com.starrocks.alter.reshard.ReshardingPhysicalPartition.PublishState;
import com.starrocks.catalog.ColocateRange;
import com.starrocks.catalog.ColocateRangeUtils;
import com.starrocks.catalog.ColocateTableIndex;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.MaterializedIndex.IndexExtState;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.Tablet;
import com.starrocks.catalog.TabletInvertedIndex;
import com.starrocks.catalog.TabletMeta;
import com.starrocks.catalog.TabletRange;
import com.starrocks.catalog.Tuple;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Range;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.lake.LakeTablet;
import com.starrocks.lake.Utils;
import com.starrocks.lake.vector.VectorIndexBuildScheduler;
import com.starrocks.proto.TxnInfoPB;
import com.starrocks.proto.TxnTypePB;
import com.starrocks.proto.VectorIndexBuildInfoPB;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LeaderLease;
import com.starrocks.sql.common.MetaUtils;
import com.starrocks.thrift.TStorageMedium;
import com.starrocks.thrift.TTabletReshardJobsItem;
import com.starrocks.transaction.TransactionIdGenerator;
import com.starrocks.warehouse.cngroup.ComputeResource;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import javax.annotation.Nullable;

/*
 * MergeTabletJob is for tablet merging.
 */
public class MergeTabletJob extends TabletReshardJob {
    private static final Logger LOG = LogManager.getLogger(MergeTabletJob.class);

    @SerializedName(value = "dbId")
    protected final long dbId;

    @SerializedName(value = "tableId")
    protected final long tableId;

    @SerializedName(value = "reshardingPhysicalPartitions")
    protected final Map<Long, ReshardingPhysicalPartition> reshardingPhysicalPartitions;

    @SerializedName(value = "transactionId")
    protected long transactionId;

    @SerializedName(value = "gtid")
    protected long gtid;

    @SerializedName(value = "endTransactionId")
    protected long endTransactionId;

    public MergeTabletJob(long jobId, long dbId, long tableId,
            Map<Long, ReshardingPhysicalPartition> reshardingPhysicalPartitions) {
        super(jobId, JobType.MERGE_TABLET);
        this.dbId = dbId;
        this.tableId = tableId;
        this.reshardingPhysicalPartitions = reshardingPhysicalPartitions;
    }

    @Override
    public long getDbId() {
        return dbId;
    }

    @Override
    public long getTableId() {
        return tableId;
    }

    @Override
    public Map<Long, ReshardingPhysicalPartition> getReshardingPhysicalPartitions() {
        return reshardingPhysicalPartitions;
    }

    @Override
    public long getEndTransactionId() {
        return endTransactionId;
    }

    @Override
    public long getTransactionId() {
        return transactionId;
    }

    @Override
    public long getParallelTablets() {
        long parallelTablets = 0;
        for (ReshardingPhysicalPartition reshardingPhysicalPartition : reshardingPhysicalPartitions.values()) {
            parallelTablets += reshardingPhysicalPartition.getParallelTablets();
        }
        return parallelTablets;
    }

    @Override
    public void init() throws StarRocksException {
        try (LockedObject<OlapTable> lockedTable = getLockedTable(LockType.WRITE)) {
            initLocked(lockedTable.get());
        } catch (TabletReshardException e) {
            // Surface admission rejection (table in another alter state / dropped, or a merge source regained
            // shared data files) as a checked exception so callers' StarRocksException handling
            // (e.g. TabletPreSplitCoordinator) takes effect.
            throw new StarRocksException(e.getMessage(), e);
        }
    }

    @Override
    protected void initLocked(OlapTable table) throws StarRocksException {
        rejectIfSourceRegainedSharedFiles(table);
        reserveTableForReshard(dbId, table, reshardingPhysicalPartitions);
    }

    /**
     * Re-checks every merge source under this reservation's own WRITE lock. MergeTabletJobFactory
     * proves each source tablet free of merge-blocking shared data files while holding only a READ
     * lock, and releases that lock before this WRITE lock is taken to flip the table to
     * TABLET_RESHARD; this re-read closes the window between that selection and this reservation
     * for whatever might set a source's shared-file flag in between. Because this merge's
     * transaction is already committed by publish time, admitting a tablet that still co-owns a
     * file has no fallback -- it wedges the partition.
     *
     * <p>Other disjoint partitions may be resharding concurrently; re-read only these sources.
     * A stale clean reading that landed before this check remains a separate shared-file proof concern.
     *
     * <p>Runs before changing the aggregate table state, so rejection preserves other active jobs.
     */
    private void rejectIfSourceRegainedSharedFiles(OlapTable olapTable) {
        for (ReshardingPhysicalPartition reshardingPhysicalPartition : reshardingPhysicalPartitions.values()) {
            PhysicalPartition physicalPartition =
                    olapTable.getPhysicalPartition(reshardingPhysicalPartition.getPhysicalPartitionId());
            if (physicalPartition == null) {
                // Dropped in the same gap; reserveTableForReshard's own index re-check already
                // tolerates this, so follow the same precedent here rather than rejecting.
                continue;
            }
            for (ReshardingMaterializedIndex reshardingIndex :
                    reshardingPhysicalPartition.getReshardingIndexes().values()) {
                MaterializedIndex liveIndex =
                        physicalPartition.getLatestIndex(reshardingIndex.getMaterializedIndex().getMetaId());
                if (liveIndex == null) {
                    continue;
                }
                for (ReshardingTablet reshardingTablet : reshardingIndex.getReshardingTablets()) {
                    MergingTablet mergingTablet = reshardingTablet.getMergingTablet();
                    if (mergingTablet == null) {
                        continue;
                    }
                    for (Long oldTabletId : mergingTablet.getOldTabletIds()) {
                        Tablet tablet = liveIndex.getTablet(oldTabletId);
                        if (tablet != null && ((LakeTablet) tablet).hasSharedFiles()) {
                            throw new TabletReshardException("Tablet " + oldTabletId
                                    + " has gained merge-blocking shared data files since this merge"
                                    + " job's tablets were selected and cannot be merged");
                        }
                    }
                }
            }
        }
    }

    /*
     * The table was already moved to TABLET_RESHARD by init() at admission time.
     * 1. Create new shards on StarOS
     * 2. Begin transaction (allocate transaction id)
     * 3. Commit transaction (update next version)
     * 4. Add new tablets to inverted index
     * 5. Register resharding tablets
     * 6. Set job state to PREPARING
     * Job cannot be cancelled after this step
     */
    @Override
    protected void runPendingJob() {
        // 1. Create new shards on StarOS — the last "abortable" step before the no-abort
        //    boundary below. The request runs on the lake alter publish pool, so the job stays
        //    PENDING and comes back here on the next rounds until the shards exist.
        //    TABLET_RESHARD does not block every DDL: partitions can be added,
        //    dropped or replaced and the table renamed or swapped meanwhile, so the table and the
        //    job's partitions are resolved under the table READ lock; the StarOS RPCs then run
        //    without it. If the creation fails, the round that finds it throws, run() catches,
        //    abort() fires (state still PENDING), runAbortingJob unwinds the FE-side mutations,
        //    and any orphan staros shards from a partial RPC are reaped by StarMgrMetaSyncer's
        //    diff-and-purge cycle.
        if (!pollShardCreation(this::createShardsOnStarOS)) {
            return;
        }

        // 2. Begin transaction (allocate transaction id)
        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        TransactionIdGenerator transactionIdGenerator = globalStateMgr.getGlobalTransactionMgr().getTransactionIDGenerator();
        // Holding the generator's lock until the id is recorded keeps a vacuum from computing a watermark above the id
        // while the job does not show it yet: the merge writes a file named by the id that nothing references at first.
        synchronized (transactionIdGenerator) {
            transactionId = transactionIdGenerator.getNextTransactionId();
        }

        // 3. Commit transaction (update next version)
        // NOTE: After updateNextVersions(), the table's next version is advanced.
        // From this point the job must not abort or throw, because the run() wrapper would attempt to abort.
        // Steps 4-6 stay under the same lock, so the reservation is journaled (step 6) before a load can commit
        // above it. A load journaled first would leave a new leader with the load but not the reservation, and
        // the reserved version would never be published.
        try (LockedObject<OlapTable> lockedTable = getLockedTable(LockType.WRITE)) {
            // Same lock as the version reservation, so the gtid falls between those of commits before and after.
            // Drawn first, so a failure here leaves no version reserved.
            gtid = globalStateMgr.getGtidGenerator().nextGtid();
            updateNextVersions(lockedTable.get());

            // 4. Add new tablets to inverted index
            addTabletsToInvertedIndex();

            // 5. Register resharding tablets
            registerReshardingTablets();

            // 6. Set job state to PREPARING
            setJobState(JobState.PREPARING);
        }
    }

    /*
     * 1. Wait for previous versions published
     * 2. Set job state to RUNNING
     */
    @Override
    protected void runPreparingJob() {
        try (LockedObject<OlapTable> lockedTable = getLockedTable(LockType.READ)) {
            OlapTable olapTable = lockedTable.get();
            for (ReshardingPhysicalPartition reshardingPhysicalPartition : reshardingPhysicalPartitions.values()) {
                PhysicalPartition physicalPartition = olapTable
                        .getPhysicalPartition(reshardingPhysicalPartition.getPhysicalPartitionId());
                if (physicalPartition == null) {
                    continue;
                }
                long commitVersion = reshardingPhysicalPartition.getCommitVersion();
                long visibleVersion = physicalPartition.getVisibleVersion();
                if (commitVersion != visibleVersion + 1) {
                    Preconditions.checkState(visibleVersion < commitVersion,
                            "partition=" + physicalPartition.getId() + " visibleVersion="
                                    + visibleVersion + " commitVersion=" + commitVersion);
                    return;
                }
            }
        }

        setJobState(JobState.RUNNING);
    }

    /*
     * 1. Publish the merge transaction, update new tablet ranges
     * 2. Re-arm the colocate checker if any new tablet crosses a ColocateRange boundary
     * 3. Get end transaction id
     * 4. Set job state to CLEANING
     * 5. Add the new versions of materialized index to catalog
     */
    @Override
    protected void runRunningJob() {
        // 1. Publish the merge transaction, update new tablet ranges
        boolean allPartitionFinished = true;
        ThreadPoolExecutor publishThreadPool = GlobalStateMgr.getCurrentState().getPublishVersionDaemon()
                .getTaskExecutor();

        try (LockedObject<OlapTable> lockedTable = getLockedTable(LockType.READ)) {
            OlapTable olapTable = lockedTable.get();
            boolean useAggregatePublish = olapTable.isFileBundling();
            ComputeResource computeResource = resolveComputeResource(tableId);
            for (ReshardingPhysicalPartition reshardingPhysicalPartition : reshardingPhysicalPartitions.values()) {
                PhysicalPartition physicalPartition = olapTable
                        .getPhysicalPartition(reshardingPhysicalPartition.getPhysicalPartitionId());
                if (physicalPartition == null) {
                    // The partition was dropped mid-job (DROP PARTITION / TRUNCATE are permitted while
                    // the table is in TABLET_RESHARD). Its publish will never be retried again, so drop
                    // any failure reason it left behind instead of reporting a failure that can no
                    // longer recover -- note this skip also leaves allPartitionFinished alone, so the
                    // job goes on to finish.
                    reshardingPhysicalPartition.setPublishFailureReason(null);
                    continue;
                }

                long commitVersion = reshardingPhysicalPartition.getCommitVersion();
                long visibleVersion = physicalPartition.getVisibleVersion();
                Preconditions.checkState(commitVersion == visibleVersion + 1,
                        "partition=" + physicalPartition.getId() + " visibleVersion="
                                + visibleVersion + " commitVersion=" + commitVersion);

                PublishResult publishResult = reshardingPhysicalPartition.getPublishResult();
                if (publishResult.publishState() == PublishState.NOT_STARTED
                        || publishResult.publishState() == PublishState.FAILED) {
                    // Publish not started or publish failed
                    allPartitionFinished = false;
                    // Remember why THIS partition's publish failed so a job stuck retrying can
                    // explain itself; without it ERROR_MESSAGE is empty and the cause lives only in
                    // fe.log. Kept until this partition publishes (an IN_PROGRESS retry must not
                    // blank it) and scoped per partition so recovery here is not masked by a
                    // sibling partition that is still retrying.
                    if (publishResult.publishState() == PublishState.FAILED) {
                        reshardingPhysicalPartition.setPublishFailureReason(publishResult.failureReason());
                        // A failed publish is retried until it succeeds, but only once its backoff has
                        // elapsed: resubmitting the same doomed publish on every tick of the reshard
                        // daemon is what turned one stuck publish into a hot loop.
                        if (!reshardingPhysicalPartition.isPublishRetryDue()) {
                            continue;
                        }
                    }
                    // Start publish asynchronously
                    List<Tablet> tablets = new ArrayList<>();
                    for (MaterializedIndex index : physicalPartition.getLatestMaterializedIndices(IndexExtState.ALL)) {
                        tablets.addAll(index.getTablets());
                    }
                    // The old tablets are read at commitVersion - 1, which for a partition resharded before its
                    // first load is version 1. A file_bundling partition keeps that metadata only in the
                    // partition-shared object, so tell the BE where to look, exactly as a normal load does.
                    boolean preferSharedInitialMetadata =
                            Utils.preferSharedInitialMetadata(olapTable, physicalPartition, commitVersion - 1);
                    // Checked inside the future so a rejected result fails this publish attempt: it is
                    // then retried with backoff and reported like any failed publish, and nothing of it
                    // is installed.
                    List<ExpectedMerge> expectedMerges = collectExpectedMerges(physicalPartition,
                            reshardingPhysicalPartition);
                    Future<Map<Long, TabletRange>> future = publishThreadPool.submit(() -> {
                        Map<Long, TabletRange> tabletRanges = publishVersion(tablets, commitVersion,
                                useAggregatePublish, computeResource, preferSharedInitialMetadata);
                        checkMergeTabletRanges(expectedMerges, tabletRanges);
                        return tabletRanges;
                    });
                    reshardingPhysicalPartition.setPublishFuture(future);
                } else if (publishResult.publishState() == PublishState.IN_PROGRESS) {
                    // Publish is in progress
                    allPartitionFinished = false;
                } else if (publishResult.publishState() == PublishState.SUCCESS) {
                    // This partition published: its earlier failure (if any) has recovered.
                    reshardingPhysicalPartition.setPublishFailureReason(null);
                    // Publish success, update new tablet ranges
                    Map<Long, TabletRange> tabletRanges = publishResult.tabletRanges();
                    for (ReshardingMaterializedIndex reshardingIndex : reshardingPhysicalPartition
                            .getReshardingIndexes().values()) {
                        MaterializedIndex newIndex = reshardingIndex.getMaterializedIndex();
                        for (ReshardingTablet reshardingTablet : reshardingIndex.getReshardingTablets()) {
                            MergingTablet mergingTablet = reshardingTablet.getMergingTablet();
                            if (mergingTablet != null) {
                                long newTabletId = mergingTablet.getNewTabletId();
                                TabletRange tabletRange = tabletRanges.get(newTabletId);
                                Preconditions.checkNotNull(tabletRange, "Range of tablet " + newTabletId + " not found");
                                Tablet newTablet = newIndex.getTablet(newTabletId);
                                Preconditions.checkNotNull(newTablet, "Not found tablet " + newTabletId);
                                newTablet.setRange(tabletRange);
                            }
                        }
                        // Share adjacent tablet range bounds to reduce memory usage
                        newIndex.shareAdjacentTabletRangeBounds();
                    }
                } else {
                    LOG.error("Unknown publish state {} in {}", publishResult.publishState(), this);
                    throw new TabletReshardException("Unknown publish state " + publishResult.publishState());
                }
            }
        }

        if (!allPartitionFinished) {
            return;
        }

        // 2. Re-arm the colocate checker if this merge left any tablet spanning a ColocateRange
        //    boundary (a peer split spliced a boundary under us, or the index carried a
        //    pre-existing spanning tablet through as an identical replacement).
        applyColocateRangeMergeResult();

        // 3-5. Under one table WRITE lock, journaling CLEANING before the new indexes make the commit version visible
        // (see journalCleaningThenInstall for why the order matters).
        MergeTabletJob cleaningRecord = (MergeTabletJob) newCleaningRecord();
        try (LockedObject<OlapTable> lockedTable = getLockedTable(LockType.WRITE)) {
            OlapTable olapTable = lockedTable.get();
            checkNewIndexesInstallable(olapTable, reshardingPhysicalPartitions);
            // Taken under this lock, before the install: a writer gets its transaction id before it resolves the
            // tablets to write under the table READ lock, so a writer whose id is at or above this one sees the new
            // layout.
            cleaningRecord.endTransactionId = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                    .getTransactionIDGenerator().peekNextTransactionId();
            journalCleaningThenInstall(cleaningRecord, () -> {
                endTransactionId = cleaningRecord.endTransactionId;
                addNewMaterializedIndexes(olapTable);
            });
        }

        // Now that the merged tablets are visible, proactively enqueue them for async
        // vector-index build (leader-only path; no-op for non-async-vector-index tables).
        VectorIndexBuildScheduler.onReshardComplete(dbId, tableId, reshardingPhysicalPartitions.keySet());
    }

    /*
     * 1. Abort in-flight lake compactions, then wait for the remaining previous transactions finished
     * 2. Remove old versions of materialized index
     * 3. Unregister resharding tablets
     * 4. Release the merged shards' creation-time placement pin
     * 5. Durably publish FINISHED and update aggregate table state and metrics
     */
    @Override
    protected void runCleaningJob() {
        // 1. Cancel previous in-flight compactions on the resharded partitions so cleaning does not wait
        //    for slow compaction, then wait for the rest. Compactions on partitions this job does not
        //    reshard are neither cancelled nor waited on (see CompactionScheduler#cancelPreviousCompactions).
        Set<Long> ignoredCompactionTxnIds = GlobalStateMgr.getCurrentState().getCompactionMgr()
                .cancelPreviousCompactions(endTransactionId, dbId, tableId, reshardingPhysicalPartitions.keySet());
        try {
            if (!GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().isPreviousTransactionsFinishedForReshard(
                    endTransactionId, dbId, List.of(tableId), ignoredCompactionTxnIds)) {
                return;
            }
        } catch (AnalysisException e) { // Db is dropped, ignore exception
            LOG.warn("Ignore exception when waiting previous transactions finished. " + this, e);
        }

        // 2. Remove old versions of materialized index
        removeOldMaterializedIndexes();

        // 3. Unregister resharding tablets
        unregisterReshardingTablets();

        // 4. Release the merged shards' creation-time placement pin so the balancer can spread them
        //    now, instead of when the source shards are finally reclaimed tens of minutes later.
        clearPlacementPreference(reshardingPhysicalPartitions);

        // 5. Durably publish FINISHED
        setJobState(JobState.FINISHED);
    }

    @Override
    protected void runFinishedJob() {
        LOG.info("Merge tablet job is finished. {}", this);
    }

    /*
     * 1. Unregister resharding tablets
     * 2. Remove new tablets from inverted index
     * 3. Durably publish ABORTED and update aggregate table state and metrics
     */
    @Override
    protected void runAbortingJob() {
        try {
            // 1. Unregister resharding tablets
            unregisterReshardingTablets();

            // 2. Remove new tablets from inverted index
            removeTabletsFromInvertedIndex();
        } catch (Exception e) {
            LOG.warn("Ignore exception when aborting tablet reshard job. {}. ", this, e);
        }

        // 3. Durably publish ABORTED
        setJobState(JobState.ABORTED);
    }

    @Override
    protected void runAbortedJob() {
        LOG.info("Merge tablet job is aborted. {}", this);
    }

    // Can abort only when job state is PENDING
    @Override
    protected boolean canAbort() {
        return jobState == JobState.PENDING;
    }

    // Correspond to init() at admission time
    @Override
    protected void replayPendingJob() {
        setTableState(OlapTable.OlapTableState.NORMAL, OlapTable.OlapTableState.TABLET_RESHARD);
        LOG.info("Merge tablet job replayed pending job. {}", this);
    }

    // Correspond to runPendingJob()
    @Override
    protected void replayPreparingJob() {
        updateNextVersions();
        addTabletsToInvertedIndex();
        registerReshardingTablets();
        LOG.info("Merge tablet job replayed preparing job. {}", this);
    }

    // Correspond to runPreparingJob()
    @Override
    protected void replayRunningJob() {
        LOG.info("Merge tablet job replayed running job. {}", this);
    }

    // Correspond to runRunningJob()
    @Override
    protected void replayCleaningJob() {
        addNewMaterializedIndexes();
        LOG.info("Merge tablet job replayed cleaning job. {}", this);
    }

    // Correspond to runCleaningJob()
    @Override
    protected void replayFinishedJob() {
        removeOldMaterializedIndexes();
        unregisterReshardingTablets();
        setTableState(OlapTable.OlapTableState.TABLET_RESHARD, OlapTable.OlapTableState.NORMAL);
        LOG.info("Merge tablet job replayed finished job. {}", this);
    }

    // Correspond to job abort
    @Override
    protected void replayAbortingJob() {
        LOG.info("Merge tablet job replayed aborting job. {}", this);
    }

    // Correspond to runAbortingJob()
    @Override
    protected void replayAbortedJob() {
        unregisterReshardingTablets();
        removeTabletsFromInvertedIndex();
        setTableState(null, OlapTable.OlapTableState.NORMAL);
        LOG.info("Merge tablet job replayed aborted job. {}", this);
    }

    @Override
    protected void registerReshardingTabletsOnRestart() {
        if (!jobState.redirectsPublish()) {
            return;
        }

        registerReshardingTablets();
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder("MergeTabletJob: {");
        sb.append("job_id: ").append(jobId);
        sb.append(", job_type: ").append(jobType);
        sb.append(", job_state: ").append(jobState);
        sb.append(", db_id: ").append(dbId);
        sb.append(", table_id: ").append(tableId);
        sb.append(", created_time: ").append(TimeUtils.longToTimeString(createdTimeMs));
        if (finishedTimeMs > 0) {
            sb.append(", finished_time:").append(TimeUtils.longToTimeString(finishedTimeMs));
        } else {
            sb.append(", state_started_time: ").append(TimeUtils.longToTimeString(stateStartedTimeMs));
        }
        if (errorMessage != null) {
            sb.append(", error_message: ").append(errorMessage);
        }
        if (transactionId > 0) {
            sb.append(", txn_id: ").append(transactionId);
        }
        if (endTransactionId > 0) {
            sb.append(", end_txn_id: ").append(endTransactionId);
        }
        sb.append(", parallel_partitions: ").append(reshardingPhysicalPartitions.size());
        sb.append("}");
        return sb.toString();
    }

    // First partition currently retrying a failed publish, or null when none is. Read live from the
    // per-partition state so a partition that recovers drops out without any job-level bookkeeping.
    @Override
    protected String anyPublishFailureReason() {
        for (ReshardingPhysicalPartition reshardingPhysicalPartition : reshardingPhysicalPartitions.values()) {
            String reason = reshardingPhysicalPartition.getPublishFailureReason();
            if (reason != null) {
                return reason;
            }
        }
        return null;
    }

    @Override
    public TTabletReshardJobsItem getInfo() {
        TTabletReshardJobsItem item = new TTabletReshardJobsItem();
        item.setJob_id(jobId);
        item.setDb_id(dbId);
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null) {
            item.setDb_name("");
        } else {
            item.setDb_name(db.getFullName());
        }

        item.setTable_id(tableId);
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(dbId, tableId);
        if (table == null) {
            item.setTable_name("");
        } else {
            item.setTable_name(table.getName());
        }
        item.setJob_type(jobType.name());
        item.setJob_state(jobState.name());
        item.setTransaction_id(transactionId);
        item.setParallel_partitions(reshardingPhysicalPartitions.size());
        item.setParallel_tablets(getParallelTablets());
        item.setCreated_time(createdTimeMs / 1000);
        item.setFinished_time(finishedTimeMs / 1000);
        item.setError_message(reportedErrorMessage());
        return item;
    }

    private void setTableState(OlapTable.OlapTableState expectedState, OlapTable.OlapTableState newState) {
        try (LockedObject<OlapTable> lockedTable = getLockedTable(LockType.WRITE)) {
            OlapTable olapTable = lockedTable.get();
            if (newState == OlapTable.OlapTableState.NORMAL) {
                GlobalStateMgr.getCurrentState().getTabletReshardJobMgr().refreshTableStateLocked(olapTable, jobId);
                return;
            }
            if (expectedState != null && olapTable.getState() != expectedState
                    && olapTable.getState() != OlapTable.OlapTableState.TABLET_RESHARD) {
                throw new TabletReshardException(
                        "Unexpected table state " + olapTable.getState() + " in table " + olapTable.getName());
            }
            olapTable.setState(newState);
        }
    }

    private void updateNextVersions() {
        try (LockedObject<OlapTable> lockedTable = getLockedTable(LockType.WRITE)) {
            updateNextVersions(lockedTable.get());
        }
    }

    // Caller holds the table WRITE lock, including through the PREPARING journal entry on the leader.
    private void updateNextVersions(OlapTable olapTable) {
        for (ReshardingPhysicalPartition reshardingPhysicalPartition : reshardingPhysicalPartitions.values()) {
            PhysicalPartition physicalPartition = olapTable
                    .getPhysicalPartition(reshardingPhysicalPartition.getPhysicalPartitionId());
            if (physicalPartition == null) {
                continue;
            }

            long commitVersion = reshardingPhysicalPartition.getCommitVersion();
            if (commitVersion <= 0) {
                commitVersion = physicalPartition.getNextVersion();
                reshardingPhysicalPartition.setCommitVersion(commitVersion);
            }

            // Never move nextVersion backwards. runPendingJob journals the reservation before it
            // releases the table lock, but a journal written by an FE without that ordering can
            // still carry a load that committed between the reservation and its PREPARING entry.
            // A replaying FE applies that load first, so the load has already carried nextVersion
            // past the version reserved here, and assigning commitVersion + 1 unconditionally
            // would drag it back, handing the same version out twice.
            if (physicalPartition.getNextVersion() < commitVersion + 1) {
                physicalPartition.setNextVersion(commitVersion + 1);
            }
        }
    }

    /**
     * What FE knows about one merge when its publish is submitted: the merged tablet's id, the ids of the
     * tablets it merges in key order, and the FE ranges of the first and the last of them.
     */
    record ExpectedMerge(long newTabletId, List<Long> oldTabletIds, TabletRange firstOldRange,
                         TabletRange lastOldRange) {
    }

    /**
     * Rejects a merge publish result that disagrees with FE. The merged tablet's range must run from the first
     * old tablet's lower bound to the last old tablet's upper bound on FE. Anything else means the compute node's
     * tablet metadata does not match FE, and installing it would corrupt FE's ranges, so the result is rejected
     * instead.
     */
    static void checkMergeTabletRanges(List<ExpectedMerge> expectedMerges, Map<Long, TabletRange> tabletRanges) {
        for (ExpectedMerge expected : expectedMerges) {
            TabletRange merged = tabletRanges.get(expected.newTabletId());
            if (merged == null) {
                throw new TabletReshardException(String.format(
                        "Merge result rejected: the compute node returned no range for tablet %d merged from tablets "
                                + "%s. The result is not installed.",
                        expected.newTabletId(), expected.oldTabletIds()));
            }
            if (!TabletReshardUtils.sameLowerBound(merged.getRange(), expected.firstOldRange().getRange())
                    || !TabletReshardUtils.sameUpperBound(merged.getRange(), expected.lastOldRange().getRange())) {
                throw new TabletReshardException(String.format(
                        "Merge result rejected: tablets %s were merged into tablet %d with range %s on the compute "
                                + "node, but on FE they run from %s to %s. The compute node's tablet metadata does not "
                                + "match FE; the result is not installed.",
                        expected.oldTabletIds(), expected.newTabletId(), merged, expected.firstOldRange(),
                        expected.lastOldRange()));
            }
        }
    }

    // The old tablets' ranges are read from the old index because that is FE's own record of them, and it stays
    // installed until the job finishes. Only merging tablets are checked, and a merge whose first or last old
    // tablet has no FE range has nothing to compare against.
    private static List<ExpectedMerge> collectExpectedMerges(PhysicalPartition physicalPartition,
                                                             ReshardingPhysicalPartition reshardingPhysicalPartition) {
        List<ExpectedMerge> expectedMerges = new ArrayList<>();
        for (ReshardingMaterializedIndex reshardingIndex : reshardingPhysicalPartition.getReshardingIndexes().values()) {
            MaterializedIndex oldIndex = physicalPartition.getIndex(reshardingIndex.getMaterializedIndexId());
            if (oldIndex == null) {
                continue;
            }
            for (ReshardingTablet reshardingTablet : reshardingIndex.getReshardingTablets()) {
                MergingTablet mergingTablet = reshardingTablet.getMergingTablet();
                if (mergingTablet == null) {
                    continue;
                }
                List<Long> oldTabletIds = mergingTablet.getOldTabletIds();
                Tablet first = oldIndex.getTablet(oldTabletIds.get(0));
                Tablet last = oldIndex.getTablet(oldTabletIds.get(oldTabletIds.size() - 1));
                if (first == null || last == null || first.getRange() == null || last.getRange() == null) {
                    continue;
                }
                expectedMerges.add(new ExpectedMerge(mergingTablet.getNewTabletId(), List.copyOf(oldTabletIds),
                        first.getRange(), last.getRange()));
            }
        }
        return expectedMerges;
    }

    private Map<Long, TabletRange> publishVersion(List<Tablet> tablets, long commitVersion,
            boolean useAggregatePublish, ComputeResource computeResource, boolean preferSharedInitialMetadata) {
        try {
            TxnInfoPB txnInfo = new TxnInfoPB();
            txnInfo.txnId = transactionId;
            txnInfo.combinedTxnLog = false;
            txnInfo.commitTime = stateStartedTimeMs / 1000;
            txnInfo.txnType = TxnTypePB.TXN_TABLET_RESHARD;
            txnInfo.gtid = gtid;

            Map<Long, TabletRange> tabletRange = new HashMap<>();
            // vectorIndexBuildInfos is required by the publishVersion signature but intentionally
            // ignored here: reshard output tablets are enqueued for async vector-index build AFTER
            // they become visible (see VectorIndexBuildScheduler.onReshardComplete in runRunningJob),
            // not from this pre-visibility publish callback.
            List<VectorIndexBuildInfoPB> vectorIndexBuildInfos = new ArrayList<>();
            Utils.publishVersion(tablets, txnInfo, commitVersion - 1, commitVersion, null, tabletRange,
                    computeResource, null, useAggregatePublish, vectorIndexBuildInfos, preferSharedInitialMetadata);

            return tabletRange;
        } catch (Exception e) {
            LOG.warn("Failed to publish version for tablet reshard job {}. ", this, e);
            throw new TabletReshardException("Failed to publish version: " + e.getMessage(), e);
        }
    }

    // Replays the install of a CLEANING record. Checks everything first, so a layout that cannot be installed is not
    // installed halfway.
    private void addNewMaterializedIndexes() {
        try (LockedObject<OlapTable> lockedTable = getLockedTable(LockType.WRITE)) {
            OlapTable olapTable = lockedTable.get();
            checkNewIndexesInstallable(olapTable, reshardingPhysicalPartitions);
            addNewMaterializedIndexes(olapTable);
        }
    }

    // The caller holds the table WRITE lock and has run checkNewIndexesInstallable under it.
    private void addNewMaterializedIndexes(OlapTable olapTable) {
        // Installing the new materialized indexes changes both the writable and queryable tablet
        // layouts. A query that captured the old layout during planning (OlapScanNode fills
        // scanTabletIds from getQueryableIndex(), then mapTabletsToPartitions() re-reads it) would
        // otherwise hard-fail
        // at plan build ("Invalid tablet id ... may have been dropped") or hand a CN a stale
        // tablet/version whose metadata object no longer exists. Bump the table's optimistic
        // version so StatementPlanner's retry loop (OptimisticVersion.validateTableUpdate) detects
        // the change and re-plans against the new layout. Mirrors SplitTabletJob's bump at the
        // same commit point. This runs on both the leader (runRunningJob) and the replay path
        // (replayCleaningJob), so followers re-plan too. Before the install: a lock-free plan resolves the
        // layout after it recorded the versions, and must not pair the merged tablets with an older one.
        olapTable.lastSchemaUpdateTime.set(System.nanoTime());
        for (ReshardingPhysicalPartition reshardingPhysicalPartition : reshardingPhysicalPartitions.values()) {
            PhysicalPartition physicalPartition = olapTable
                    .getPhysicalPartition(reshardingPhysicalPartition.getPhysicalPartitionId());
            if (physicalPartition == null) {
                continue;
            }

            long commitVersion = reshardingPhysicalPartition.getCommitVersion();
            physicalPartition.setVisibleVersion(commitVersion, stateStartedTimeMs);

            for (ReshardingMaterializedIndex reshardingIndex : reshardingPhysicalPartition
                    .getReshardingIndexes().values()) {
                MaterializedIndex newIndex = reshardingIndex.getMaterializedIndex();
                newIndex.setTakeoverVersion(commitVersion);
                physicalPartition.addMaterializedIndex(newIndex,
                        newIndex.getMetaId() == olapTable.getBaseIndexMetaId());
            }
        }
    }

    private void removeOldMaterializedIndexes() {
        try (LockedObject<OlapTable> lockedTable = getLockedTable(LockType.WRITE)) {
            recycleOldMaterializedIndexes(dbId, lockedTable.get(), reshardingPhysicalPartitions);
        }
    }

    @Override
    protected void addTabletsToInvertedIndex() {
        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        for (ReshardingPhysicalPartition reshardingPhysicalPartition : reshardingPhysicalPartitions.values()) {
            for (ReshardingMaterializedIndex reshardingIndex : reshardingPhysicalPartition
                    .getReshardingIndexes().values()) {
                MaterializedIndex index = reshardingIndex.getMaterializedIndex();
                // Use HDD in shared-data mode
                TabletMeta tabletMeta = new TabletMeta(dbId, tableId,
                        reshardingPhysicalPartition.getPhysicalPartitionId(),
                        index.getId(), TStorageMedium.HDD, true);
                for (Tablet tablet : index.getTablets()) {
                    invertedIndex.addTablet(tablet.getId(), tabletMeta);
                }
            }
        }
    }

    private void removeTabletsFromInvertedIndex() {
        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        for (ReshardingPhysicalPartition reshardingPhysicalPartition : reshardingPhysicalPartitions.values()) {
            for (ReshardingMaterializedIndex reshardingIndex : reshardingPhysicalPartition
                    .getReshardingIndexes().values()) {
                MaterializedIndex index = reshardingIndex.getMaterializedIndex();
                for (Tablet tablet : index.getTablets()) {
                    invertedIndex.deleteTablet(tablet.getId());
                }
            }
        }
    }

    LockedObject<OlapTable> getLockedTable(LockType lockType) {
        return new LockedObject<>(dbId, List.of(tableId), lockType, this::getOlapTable);
    }

    private OlapTable getOlapTable() {
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(dbId, tableId);
        if (table == null) { // Table is dropped
            // Only force ABORTING when the job is past the abortable PENDING window. At admission
            // (PENDING, not yet queued) and during runPendingJob (still PENDING), the run()
            // wrapper's abort() can handle the transition cleanly — avoiding a journal entry for
            // a job that may never be queued (admission-time table-dropped race). The errorMessage
            // assignment is paired with setJobState here so it only fires when it is actually
            // preserved in the journaled ABORTING state; in the PENDING path abort() overwrites it.
            //
            // Leader-only, because setJobState journals: replay reaches this method too, on a
            // follower, on the leader's activation catch-up (which runs before feType becomes
            // LEADER), and on the checkpoint worker (a separate GlobalStateMgr whose EditLog has no
            // journal queue). Writing from any of those either throws at the closed WAL gate or
            // NPEs, and replay() swallows it, leaving the record half-applied and silent.
            if (GlobalStateMgr.getCurrentState().isLeader() && !canAbort()) {
                errorMessage = "Table not found";
                setJobState(JobState.ABORTING);
            }
            throw new TabletReshardException("Table not found. " + this);
        }
        return (OlapTable) table;
    }

    private void registerReshardingTablets() {
        TabletReshardJobMgr tabletReshardJobMgr = GlobalStateMgr.getCurrentState().getTabletReshardJobMgr();
        for (ReshardingPhysicalPartition reshardingPhysicalPartition : reshardingPhysicalPartitions.values()) {
            long visibleVersion = reshardingPhysicalPartition.getCommitVersion();
            for (ReshardingMaterializedIndex reshardingIndex : reshardingPhysicalPartition
                    .getReshardingIndexes().values()) {
                for (ReshardingTablet reshardingTablet : reshardingIndex.getReshardingTablets()) {
                    for (long tabletId : reshardingTablet.getOldTabletIds()) {
                        tabletReshardJobMgr.registerReshardingTablet(tabletId, reshardingTablet,
                                visibleVersion);
                    }
                }
            }
        }
    }

    protected void unregisterReshardingTablets() {
        TabletReshardJobMgr tabletReshardJobMgr = GlobalStateMgr.getCurrentState().getTabletReshardJobMgr();
        for (ReshardingPhysicalPartition reshardingPhysicalPartition : reshardingPhysicalPartitions.values()) {
            for (ReshardingMaterializedIndex reshardingIndex : reshardingPhysicalPartition
                    .getReshardingIndexes().values()) {
                for (ReshardingTablet reshardingTablet : reshardingIndex.getReshardingTablets()) {
                    for (long tabletId : reshardingTablet.getOldTabletIds()) {
                        tabletReshardJobMgr.unregisterReshardingTablet(tabletId);
                    }
                }
            }
        }
    }

    /**
     * Create StarOS shards for this merge job and return the number of shards sent to StarOS.
     *
     * <p>Runs on the lake alter publish pool: {@link #runPendingJob} submits it through
     * {@link #pollShardCreation} as the last "abortable" step, before {@code updateNextVersions}
     * (the no-abort boundary), and polls it on later rounds while the job stays PENDING. A
     * failure surfaces as a {@link TabletReshardException} that the poll finding it rethrows on
     * the scheduler thread, where {@code run()} catches it and abort()s;
     * {@link #runAbortingJob} unwinds the FE-side mutations and any orphan staros
     * shards from a partial RPC are reaped by {@code StarMgrMetaSyncer}'s
     * diff-and-purge cycle.
     *
     * <p>The lease is checked before each (partition, index) batch starts. Once the leader session
     * of {@code lease} ends, no further batch is started: the call throws
     * {@link ShardCreationSessionEndedException}, which does not abort the job. A batch already
     * started may finish, including StarOSAgent's transport retry of the same request.
     */
    int createShardsOnStarOS(LeaderLease lease) {
        OlapTable table;
        // Present partitions only, with the cache settings read while the lock is held.
        Map<Long, FileCacheInfo> cacheInfos = new HashMap<>();
        // This runs on a pool thread and may run after this FE lost and regained leadership and after the job
        // left PENDING, so a missing table must not take getOlapTable()'s path that journals ABORTING.
        try (LockedObject<OlapTable> lockedTable =
                new LockedObject<>(dbId, List.of(tableId), LockType.READ, this::findOlapTable)) {
            table = lockedTable.get();
            for (long physicalPartitionId : reshardingPhysicalPartitions.keySet()) {
                if (table.getPhysicalPartition(physicalPartitionId) != null) {
                    cacheInfos.put(physicalPartitionId, table.getPartitionFileCacheInfo(physicalPartitionId));
                }
            }
        }
        // Snapshot the colocate ranges once: the createShard RPCs in the inner loop cannot change
        // them, and every shard of this job must be placed against the same topology.
        ColocateTableIndex colocateTableIndex = GlobalStateMgr.getCurrentState().getColocateTableIndex();
        ColocateTableIndex.GroupId colocateGroupId = colocateTableIndex.getRangeColocateGroupId(tableId);
        // Null means the table has no range-colocate group. An EMPTY list is different and must not
        // be flattened into it: the group is registered but its ranges have not been replayed yet, and
        // creating SPREAD-only shards there would strand them -- ColocateChecker only visits UNSTABLE
        // groups, and a merge that never marked one leaves no trace. resolveShardGroupIds fails closed
        // on that list instead, which aborts a still-PENDING job. Mirrors SplitTabletJob.
        List<ColocateRange> colocateRanges = colocateGroupId == null ? null
                : colocateTableIndex.getColocateRanges(colocateGroupId.grpId);
        int colocateColumnCount = colocateRanges == null ? 0
                : colocateTableIndex.getGroupSchema(colocateGroupId).getColocateColumnCount();
        int shardCount = 0;
        try {
            for (ReshardingPhysicalPartition reshardingPhysicalPartition : reshardingPhysicalPartitions.values()) {
                long physicalPartitionId = reshardingPhysicalPartition.getPhysicalPartitionId();
                if (!cacheInfos.containsKey(physicalPartitionId)) {
                    continue;
                }
                for (ReshardingMaterializedIndex reshardingIndex : reshardingPhysicalPartition
                        .getReshardingIndexes().values()) {
                    checkShardCreationLease(lease);
                    MaterializedIndex newIndex = reshardingIndex.getMaterializedIndex();
                    // LinkedHashMap so the CreateShardInfo list within each (partition, index)
                    // RPC payload follows the ReshardingTablet iteration order; the same batch
                    // produced by a leader-switch re-run emits a byte-equivalent payload.
                    Map<Long, List<Long>> newToOldTabletIds = new LinkedHashMap<>();
                    Map<Long, List<Long>> newTabletIdToGroupIds = new LinkedHashMap<>();
                    for (ReshardingTablet reshardingTablet : reshardingIndex.getReshardingTablets()) {
                        List<Long> oldTabletIds = reshardingTablet.getOldTabletIds();
                        for (long newTabletId : reshardingTablet.getNewTabletIds()) {
                            newToOldTabletIds.put(newTabletId, oldTabletIds);
                            newTabletIdToGroupIds.put(newTabletId, resolveShardGroupIds(newIndex, newTabletId,
                                    colocateRanges, colocateColumnCount));
                        }
                    }

                    Map<String, String> properties = new HashMap<>();
                    properties.put(LakeTablet.PROPERTY_KEY_TABLE_ID, Long.toString(table.getId()));
                    properties.put(LakeTablet.PROPERTY_KEY_PARTITION_ID, Long.toString(physicalPartitionId));
                    properties.put(LakeTablet.PROPERTY_KEY_INDEX_ID, Long.toString(newIndex.getId()));

                    GlobalStateMgr.getCurrentState().getStarOSAgent().createShardsForMerge(
                            newToOldTabletIds,
                            newTabletIdToGroupIds,
                            table.getPartitionFilePathInfo(physicalPartitionId),
                            cacheInfos.get(physicalPartitionId),
                            properties, resolveComputeResource(tableId));
                    shardCount += newToOldTabletIds.size();
                }
            }
        } catch (StarRocksException e) {
            throw new TabletReshardException(
                    "Failed to create new shards on StarOS: " + e.getMessage(), e);
        }
        return shardCount;
    }

    @VisibleForTesting
    int createShardsOnStarOS() {
        return createShardsOnStarOS(GlobalStateMgr.getCurrentState().captureLeaderLease());
    }

    /**
     * The index SPREAD group, plus the PACK shard group of the colocate range this new tablet
     * belongs to when the table is range-colocate.
     *
     * <p>The PACK group is knowable here, before publish, because {@code MergeTabletJobFactory}
     * confines every merge group to one {@link ColocateRange}: the merged tablet's union range
     * therefore has the same colocate prefix as its first source tablet, which is the range
     * {@code createMaterializedIndex} already seeded the new tablet with. An identical (unmerged)
     * replacement carries its source tablet's range unchanged.
     */
    private static List<Long> resolveShardGroupIds(MaterializedIndex newIndex, long newTabletId,
            @Nullable List<ColocateRange> colocateRanges, int colocateColumnCount) {
        if (colocateRanges == null) {
            return List.of(newIndex.getShardGroupId());
        }
        Tablet newTablet = newIndex.getTablet(newTabletId);
        Preconditions.checkState(newTablet != null && newTablet.getRange() != null,
                "Tablet %s in range-colocate group has no TabletRange", newTabletId);
        long packShardGroupId = ColocateRangeUtils.lookupPackShardGroupId(
                newTablet.getRange().getRange(), colocateRanges, colocateColumnCount);
        Preconditions.checkState(packShardGroupId != PhysicalPartition.INVALID_SHARD_GROUP_ID,
                "Tablet %s has no covering ColocateRange", newTabletId);
        return List.of(newIndex.getShardGroupId(), packShardGroupId);
    }

    /**
     * Re-arm the colocate checker when this merge leaves the table misaligned. Runs after BE publish
     * and before {@code addNewMaterializedIndexes}, mirroring
     * {@link SplitTabletJob#applyColocateRangeSplitResult}.
     *
     * <p>Inspects EVERY tablet of each new index, not only the merged ones: the factory deliberately
     * skips a tablet that already spans a boundary, so such a tablet reaches the new index as an
     * unmerged identical replacement. A merged-only check would never see it and the group would stay
     * wrongly stable. The other case this catches is a peer table's split splicing a new boundary
     * after this job planned — the merge was correct against the topology it saw, and crossing
     * against the one that now exists.
     *
     * <p>Like the split counterpart, the offending tablet is found under the table read lock but the
     * journal write happens after the lock is released.
     */
    private void applyColocateRangeMergeResult() {
        ColocateTableIndex colocateTableIndex = GlobalStateMgr.getCurrentState().getColocateTableIndex();
        ColocateTableIndex.GroupId groupId = colocateTableIndex.getRangeColocateGroupId(tableId);
        if (groupId == null) {
            return;
        }
        long grpId = groupId.grpId;
        List<ColocateRange> colocateRanges = colocateTableIndex.getColocateRanges(grpId);
        if (colocateRanges.isEmpty()) {
            return;
        }
        int colocateColumnCount = colocateTableIndex.getGroupSchema(groupId).getColocateColumnCount();

        long crossingTabletId = -1;
        Range<Tuple> crossingRange = null;
        // One Classifier per index meta, not per (partition, index): the expansion depends on nothing
        // else, and this scan walks every partition of the job under the table READ lock.
        Map<Long, ColocateRangeUtils.Classifier> classifiers = new HashMap<>();
        try (LockedObject<OlapTable> lockedTable = getLockedTable(LockType.READ)) {
            OlapTable olapTable = lockedTable.get();
            scan:
            for (ReshardingPhysicalPartition reshardingPhysicalPartition : reshardingPhysicalPartitions.values()) {
                // A partition dropped mid-job never published, so its tablets still carry the seeded
                // pre-publish range; re-arming the checker over it would be pure noise. Mirrors the
                // same skip in SplitTabletJob#applyColocateRangeSplitResult.
                if (olapTable.getPhysicalPartition(
                        reshardingPhysicalPartition.getPhysicalPartitionId()) == null) {
                    continue;
                }
                for (ReshardingMaterializedIndex reshardingIndex : reshardingPhysicalPartition
                        .getReshardingIndexes().values()) {
                    MaterializedIndex newIndex = reshardingIndex.getMaterializedIndex();
                    // Bound per index: a rollup / MV can have a shorter sort key than the base index,
                    // and classifying its tablets against the base arity would compare bounds of
                    // different widths.
                    ColocateRangeUtils.Classifier classifier = classifiers.computeIfAbsent(
                            newIndex.getMetaId(), metaId -> ColocateRangeUtils.Classifier.of(colocateRanges,
                                    MetaUtils.getRangeDistributionColumns(olapTable, metaId),
                                    colocateColumnCount));
                    // indexOf reports an unclassifiable range as -1 rather than throwing, which
                    // matters most here: this runs after updateNextVersions crossed the no-abort
                    // boundary, so an escaping exception would leave the scheduler re-entering
                    // runRunningJob every cycle -- pinning the table in TABLET_RESHARD and blocking
                    // all DDL on it.
                    for (Tablet tablet : newIndex.getTablets()) {
                        if (classifier.indexOf(tablet) < 0) {
                            crossingTabletId = tablet.getId();
                            crossingRange = tablet.getRange() == null ? null : tablet.getRange().getRange();
                            break scan;
                        }
                    }
                }
            }
        }

        if (crossingTabletId >= 0) {
            LOG.warn("Tablet {} range {} is not contained in a single ColocateRange of colocate group {} "
                    + "after merging table {}; marking the group unstable so the colocate checker "
                    + "re-aligns it.", crossingTabletId, crossingRange, grpId, tableId);
            colocateTableIndex.markAllGroupsWithSameColocateGroupIdUnstable(grpId, true);
        }
    }
}
