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
import com.staros.proto.PlacementPolicy;
import com.starrocks.alter.reshard.ReshardingPhysicalPartition.PublishResult;
import com.starrocks.alter.reshard.ReshardingPhysicalPartition.PublishState;
import com.starrocks.catalog.ColocateRange;
import com.starrocks.catalog.ColocateRangeMgr;
import com.starrocks.catalog.ColocateRangeUtils;
import com.starrocks.catalog.ColocateTableIndex;
import com.starrocks.catalog.Column;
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
import com.starrocks.common.DdlException;
import com.starrocks.common.Range;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.common.util.concurrent.lock.AutoCloseableLock;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.lake.CommitRateLimiter;
import com.starrocks.lake.LakeTablet;
import com.starrocks.lake.Utils;
import com.starrocks.lake.compaction.CompactionMgr;
import com.starrocks.lake.compaction.PartitionIdentifier;
import com.starrocks.lake.compaction.PartitionStatistics;
import com.starrocks.lake.compaction.Quantiles;
import com.starrocks.lake.vector.VectorIndexBuildScheduler;
import com.starrocks.proto.ParentTabletPublishInfoPB;
import com.starrocks.proto.TxnInfoPB;
import com.starrocks.proto.TxnTypePB;
import com.starrocks.proto.VectorIndexBuildInfoPB;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LeaderLease;
import com.starrocks.sql.common.MetaUtils;
import com.starrocks.thrift.TStorageMedium;
import com.starrocks.thrift.TTabletReshardJobsItem;
import com.starrocks.warehouse.cngroup.ComputeResource;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.function.IntSupplier;
import java.util.stream.Collectors;

/*
 * SplitTabletJob is for tablet splitting.
 */
public class SplitTabletJob extends TabletReshardJob {
    private static final Logger LOG = LogManager.getLogger(SplitTabletJob.class);

    // How long the compactions that cleaning keeps may hold the split once nothing else does.
    @VisibleForTesting
    static final long MAX_KEPT_COMPACTION_WAIT_MS = 10 * 60 * 1000L;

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

    // When the kept compactions became the only thing cleaning waits for, or 0 before that. Not persisted: the
    // transaction of a compaction is journaled only when it is committed or aborted, so a new leader does not see, and
    // does not wait for, a compaction that the old one had not committed.
    @VisibleForTesting
    long keptCompactionWaitStartMs = 0;

    public SplitTabletJob(long jobId, long dbId, long tableId,
            Map<Long, ReshardingPhysicalPartition> reshardingPhysicalPartitions) {
        super(jobId, JobType.SPLIT_TABLET);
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

    /**
     * Returns complete parent/child families whose query layout is still pinned to the parent.
     * The caller supplies the tablets in one aggregate-publish batch; incomplete families are
     * deliberately omitted because synthesizing a parent from only some siblings would lose rows.
     */
    public List<ParentTabletPublishInfoPB> collectParentPublishInfos(Set<Long> publishedTabletIds) {
        List<ParentTabletPublishInfoPB> parentInfos = new ArrayList<>();
        // Answered from the job's own final field, before touching the table at all. hasLiveSplitJob()
        // is table-agnostic, so while any table has a live split every aggregate publish in the cluster
        // walks every live split job -- and a publish for one table must not read, or lock, another
        // table's metadata to be told the batch has nothing to do with it.
        if (jobState.isFinalState() || !ownsAnyOf(publishedTabletIds)) {
            return parentInfos;
        }
        // Under the table read lock: PublishVersionDaemon released it before calling
        // Utils#createSubRequestForAggregatePublish, and reaching the pin map goes through
        // OlapTable.idToPartition / physicalPartitionIdToPartitionId, which are plain HashMaps that
        // ADD / DROP / TRUNCATE PARTITION mutates in place under the write lock -- getPhysicalPartition
        // even iterates them on a miss. Making the pin map concurrent covered the field this ends at;
        // it did not cover getting there.
        try (AutoCloseableLock ignored = new AutoCloseableLock(dbId, tableId, LockType.READ)) {
            Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(dbId, tableId);
            if (!(table instanceof OlapTable olapTable)) {
                return parentInfos;
            }
            for (ReshardingPhysicalPartition reshardingPartition : reshardingPhysicalPartitions.values()) {
                PhysicalPartition physicalPartition =
                        olapTable.getPhysicalPartition(reshardingPartition.getPhysicalPartitionId());
                if (physicalPartition == null) {
                    continue;
                }
                for (ReshardingMaterializedIndex reshardingIndex :
                        reshardingPartition.getReshardingIndexes().values()) {
                    long indexMetaId = reshardingIndex.getMaterializedIndex().getMetaId();
                    if (!physicalPartition.isQueryableIndexPinned(indexMetaId)) {
                        continue;
                    }
                    for (ReshardingTablet reshardingTablet : reshardingIndex.getReshardingTablets()) {
                        // A SplitTabletJob contains one-old-to-many-new split families and one-old-to-one-new
                        // IdenticalTablet siblings. Both belong to the pinned old index and therefore both
                        // need a query-parent metadata page at every ordinary publish version.
                        if (reshardingTablet.getOldTabletIds().size() == 1
                                && publishedTabletIds.containsAll(reshardingTablet.getNewTabletIds())) {
                            ParentTabletPublishInfoPB parentInfo = new ParentTabletPublishInfoPB();
                            parentInfo.parentTabletId = reshardingTablet.getFirstOldTabletId();
                            parentInfo.childTabletIds = new ArrayList<>(reshardingTablet.getNewTabletIds());
                            parentInfos.add(parentInfo);
                        }
                    }
                }
            }
        }
        return parentInfos;
    }

    /**
     * Whether any replacement tablet of this job is in the batch. Deliberately looser than the
     * complete-family test below -- it only has to be exact enough to skip a job the batch cannot
     * concern, and it reads nothing but {@code reshardingPhysicalPartitions}, which is final and
     * filled at construction.
     */
    private boolean ownsAnyOf(Set<Long> publishedTabletIds) {
        for (ReshardingPhysicalPartition reshardingPartition : reshardingPhysicalPartitions.values()) {
            for (ReshardingMaterializedIndex reshardingIndex : reshardingPartition.getReshardingIndexes().values()) {
                for (ReshardingTablet reshardingTablet : reshardingIndex.getReshardingTablets()) {
                    for (Long newTabletId : reshardingTablet.getNewTabletIds()) {
                        if (publishedTabletIds.contains(newTabletId)) {
                            return true;
                        }
                    }
                }
            }
        }
        return false;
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
            // Surface admission rejection (table in another alter state / dropped) as a checked exception so
            // callers' StarRocksException handling (e.g. TabletPreSplitCoordinator) takes effect.
            throw new StarRocksException(e.getMessage(), e);
        }
    }

    @Override
    protected void initLocked(OlapTable table) throws StarRocksException {
        reserveTableForReshard(dbId, table, reshardingPhysicalPartitions);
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
        transactionId = globalStateMgr.getGlobalTransactionMgr().getTransactionIDGenerator().getNextTransactionId();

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
     * 1. Publish the split transaction, update new tablet ranges
     * 2. Get end transaction id
     * 3. Set job state to CLEANING
     * 4. Add the new versions of materialized index to catalog
     */
    @Override
    protected void runRunningJob() {
        // 1. Publish the split transaction, update new tablet ranges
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
                    List<ExpectedSplit> expectedSplits = collectExpectedSplits(physicalPartition,
                            reshardingPhysicalPartition);
                    Future<Map<Long, TabletRange>> future = publishThreadPool.submit(() -> {
                        Map<Long, TabletRange> tabletRanges = publishVersion(tablets, commitVersion,
                                useAggregatePublish, computeResource, preferSharedInitialMetadata);
                        checkSplitTabletRanges(expectedSplits, tabletRanges);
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
                    // Note this will be executed repeatedly when retry job, it should be idempotent
                    Map<Long, TabletRange> tabletRanges = publishResult.tabletRanges();
                    for (ReshardingMaterializedIndex reshardingIndex : reshardingPhysicalPartition
                            .getReshardingIndexes().values()) {
                        MaterializedIndex newIndex = reshardingIndex.getMaterializedIndex();
                        for (ReshardingTablet reshardingTablet : reshardingIndex.getReshardingTablets()) {
                            SplittingTablet splittingTablet = reshardingTablet.getSplittingTablet();
                            if (splittingTablet != null) {
                                List<Long> newTabletIds = splittingTablet.getNewTabletIds();
                                for (Long tabletId : newTabletIds) {
                                    TabletRange tabletRange = tabletRanges.get(tabletId);
                                    if (tabletRange != null) {
                                        Tablet newTablet = newIndex.getTablet(tabletId);
                                        Preconditions.checkNotNull(newTablet, "Not found tablet " + tabletId);
                                        newTablet.setRange(tabletRange);
                                    } else {
                                        // If splitting tablet failed, will fallback to identical tablet,
                                        // in this case, BE will only return the range of the first tablet
                                        List<Long> toRemoveTabletIds = newTabletIds.subList(1, newTabletIds.size());
                                        Preconditions.checkState(tabletId == toRemoveTabletIds.get(0),
                                                "Range of tablet " + tabletId + " not found");
                                        for (long toRemoveTabletId : toRemoveTabletIds) {
                                            newIndex.removeTablet(toRemoveTabletId);
                                        }
                                        LOG.warn("Tablet {} was not split, inheriting it into tablet {} and "
                                                + "dropping {}. {}", splittingTablet.getOldTabletId(),
                                                newTabletIds.get(0), toRemoveTabletIds, this);
                                        splittingTablet.fallbackToIdenticalTablet();
                                        break;
                                    }
                                }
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

        // Splice any canonical colocate-boundary new tablets into ColocateRangeMgr and mark
        // the group unstable. Legacy / buggy BE outputs that straddle an existing boundary
        // log a warning and still mark unstable so the scan-time alignment guard catches
        // transient mis-alignment.
        applyColocateRangeSplitResult();

        // 2-4. Under one table WRITE lock, journaling CLEANING before the new indexes make the commit version visible
        // (see journalCleaningThenInstall for why the order matters).
        SplitTabletJob cleaningRecord = (SplitTabletJob) newCleaningRecord();
        try (LockedObject<OlapTable> lockedTable = getLockedTable(LockType.WRITE)) {
            OlapTable olapTable = lockedTable.get();
            checkNewLayoutInstallable(olapTable);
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

        // Now that the reshard output tablets are visible, proactively enqueue them for async
        // vector-index build (leader-only path; no-op for non-async-vector-index tables).
        VectorIndexBuildScheduler.onReshardComplete(dbId, tableId, reshardingPhysicalPartitions.keySet());

        // Said here, once per job, rather than in cleaning, which reruns every few milliseconds while it waits.
        Set<Long> keptPartitionIds = new HashSet<>(reshardingPhysicalPartitions.keySet());
        keptPartitionIds.removeAll(getPartitionsWithRealSplit());
        if (!keptPartitionIds.isEmpty()) {
            LOG.info("No tablet was split in physical partitions {}, so cleaning leaves their in-flight compactions "
                    + "to finish and waits for them. {}", keptPartitionIds, this);
        }
    }

    /*
     * 1. Abort in-flight lake compactions on the partitions where a tablet was really split, unless they are worth
     *    keeping (getPartitionsKeepingCompaction), then wait for the remaining previous transactions finished
     * 2. Unregister resharding tablets
     * 3. Release the new shards' creation-time placement pin
     * 4. Durably publish FINISHED, then recycle the old versions of materialized index and release any query pin
     *    left on them (applyFinishedLocked), and update aggregate table state and metrics
     */
    @Override
    protected void runCleaningJob() {
        // 1. Cancel previous in-flight compactions on the partitions where a tablet was really split so
        //    cleaning does not wait for slow compaction, then wait for the rest. In a partition where every
        //    split fell back to an identical tablet the compactions stay valid, so they are left to finish
        //    and waited on; aborting them would keep a retried split from ever seeing the compaction that
        //    could make the tablet splittable. Compactions on partitions this job does not reshard are
        //    neither cancelled nor waited on (see CompactionScheduler#cancelPreviousCompactions).
        CompactionMgr compactionMgr = GlobalStateMgr.getCurrentState().getCompactionMgr();
        Set<Long> keptPartitionIds = getPartitionsKeepingCompaction();
        Set<Long> abortPartitionIds = getPartitionsWithRealSplit();
        abortPartitionIds.removeAll(keptPartitionIds);
        Set<Long> ignoredTransactionIds = new HashSet<>(getCleanupExcludedTransactionIds());
        ignoredTransactionIds.addAll(compactionMgr.cancelPreviousCompactions(
                endTransactionId, dbId, tableId, reshardingPhysicalPartitions.keySet(), abortPartitionIds));
        if (!arePreviousTransactionsFinished(ignoredTransactionIds)) {
            startKeptCompactionWait(keptPartitionIds, ignoredTransactionIds);
            return;
        }

        // ORDER BY != PK children inherit complete shared rowsets. Keep queries on the parent layout
        // until one partition-wide, non-partial UNSHARE transaction has rewritten every sibling. An empty
        // INSERT OVERWRITE temporary partition to which nothing has committed since the split inherited
        // nothing, and nothing can still be cross-published into its children: a publish only exists for a
        // committed transaction, and the resharding tablets are unregistered below under the same table
        // lock, which keeps every commit out. It needs no UNSHARE; applyFinishedLocked releases its pin.
        try (LockedObject<OlapTable> lockedTable = getLockedTable(LockType.READ)) {
            OlapTable olapTable = lockedTable.get();
            boolean waitingForUnshare = false;
            for (ReshardingPhysicalPartition reshardingPhysicalPartition : reshardingPhysicalPartitions.values()) {
                long physicalPartitionId = reshardingPhysicalPartition.getPhysicalPartitionId();
                PhysicalPartition physicalPartition = olapTable.getPhysicalPartition(physicalPartitionId);
                if (physicalPartition == null || !physicalPartition.isUnsharing()
                        || inheritsNothingFromParent(olapTable, reshardingPhysicalPartition, physicalPartition)) {
                    continue;
                }
                waitingForUnshare = true;
                PartitionIdentifier identifier = new PartitionIdentifier(dbId, tableId, physicalPartitionId);
                if (!compactionMgr.isPartitionCompacting(identifier)) {
                    compactionMgr.triggerUnshareCompaction(identifier);
                }
            }
            if (waitingForUnshare) {
                return;
            }

            // 2. Unregister resharding tablets
            unregisterReshardingTablets();
        }

        // 3. Release the child shards' creation-time placement pin so the balancer can spread them
        //    now, instead of when the parent shards are finally reclaimed tens of minutes later.
        clearPlacementPreference(reshardingPhysicalPartitions);

        // 4. Durably publish FINISHED
        setJobState(JobState.FINISHED);
    }

    // Whether the split left this partition's children nothing of the parent's: the split read version 1, so the
    // parent had no file to share, and no transaction has committed to the partition since, so no load can have
    // brought one in either. Committed, not visible: a writer that resolved the old layout but took its transaction
    // id after the end transaction id (a bypass write, which registers the index of the tablets it wrote, or a
    // replication job, which caches its indexes) is not waited on above, and its publish may already be on its way
    // to the children while the version is unchanged.
    //
    // Only a temporary partition that a running static INSERT OVERWRITE (a materialized view refresh included) created
    // for its own write and has not swapped in yet: no other writer targets one. Elsewhere, including a temporary
    // partition a user added, such a writer could still commit after the unregister below: its publish would reach
    // the parent only, and since the parent and child indexes share a meta id, the file bundle of that version would
    // carry no metadata for the children.
    private boolean inheritsNothingFromParent(OlapTable olapTable,
                                              ReshardingPhysicalPartition reshardingPhysicalPartition,
                                              PhysicalPartition physicalPartition) {
        long partitionId = physicalPartition.getParentId();
        long commitVersion = reshardingPhysicalPartition.getCommitVersion();
        return olapTable.isTempPartition(partitionId)
                && GlobalStateMgr.getCurrentState().getInsertOverwriteJobMgr()
                        .isTmpPartitionOfRunningStaticJob(tableId, partitionId)
                && commitVersion == PhysicalPartition.PARTITION_INIT_VERSION + 1
                && physicalPartition.getNextVersion() == commitVersion + 1;
    }

    // Also what replayFinishedJob applies. Not done before the FINISHED record is durable: an old index recycled
    // earlier could be erased, and a partition still pinned to it unpinned, ahead of the record, and a publish in
    // between would then skip the parent pages that a replaying FE still serves queries from.
    @Override
    protected void applyFinishedLocked(OlapTable olapTable) {
        recycleOldMaterializedIndexes(dbId, olapTable, reshardingPhysicalPartitions);
        releaseQueryPins(olapTable);
    }

    // A partition still pinned here is one CLEANING found needing no UNSHARE; a partition that needed one was
    // unpinned when its UNSHARE became visible.
    private void releaseQueryPins(OlapTable olapTable) {
        List<Long> releasedPartitionIds = new ArrayList<>();
        for (Long physicalPartitionId : reshardingPhysicalPartitions.keySet()) {
            PhysicalPartition physicalPartition = olapTable.getPhysicalPartition(physicalPartitionId);
            if (physicalPartition == null || !physicalPartition.isUnsharing()) {
                continue;
            }
            // As for the cutover an UNSHARE makes: a plan that recorded the version before and resolves the layout
            // after must fail validation.
            olapTable.lastSchemaUpdateTime.set(System.nanoTime());
            physicalPartition.finishUnshare();
            releasedPartitionIds.add(physicalPartitionId);
        }
        if (!releasedPartitionIds.isEmpty()) {
            // Not "this": on the leader the job is not FINISHED yet while its FINISHED record is applied.
            LOG.info("Released the query pin of physical partitions {} when the split finished; their split children "
                    + "inherited nothing from the parent, so no UNSHARE compaction was needed. job_id: {}, table_id: {}",
                    releasedPartitionIds, jobId, tableId);
        }
    }

    // The physical partitions of this job where a tablet was really split. An index has one resharding tablet per
    // old tablet, and a split that fell back to an identical tablet keeps only its first new tablet in the new index
    // (runRunningJob drops the others), so the new index holds more tablets than the old one exactly when one of
    // them was really split.
    private Set<Long> getPartitionsWithRealSplit() {
        Set<Long> partitionIds = new HashSet<>();
        for (Map.Entry<Long, ReshardingPhysicalPartition> entry : reshardingPhysicalPartitions.entrySet()) {
            for (ReshardingMaterializedIndex reshardingIndex : entry.getValue().getReshardingIndexes().values()) {
                if (reshardingIndex.getMaterializedIndex().getTablets().size()
                        > reshardingIndex.getReshardingTablets().size()) {
                    partitionIds.add(entry.getKey());
                    break;
                }
            }
        }
        return partitionIds;
    }

    // The really split partitions whose in-flight compaction cleaning lets finish instead of aborting it. The
    // cross-publish drops the compaction for a split tablet but keeps it for one left in place, and aborting it throws
    // that part away too. With a backlog that is costly: a compaction then takes long, and splits that follow each
    // other can keep any from finishing. The wait for it is also mostly not an extra one, since above the ingestion
    // slowdown threshold cleaning already waits for earlier loads whose commits are delayed. Without a backlog there is
    // little to lose, and aborting lets the split finish sooner.
    private Set<Long> getPartitionsKeepingCompaction() {
        if (keptCompactionWaitStartMs > 0
                && System.currentTimeMillis() - keptCompactionWaitStartMs >= MAX_KEPT_COMPACTION_WAIT_MS) {
            return Set.of();
        }
        CompactionMgr compactionMgr = GlobalStateMgr.getCurrentState().getCompactionMgr();
        Set<Long> partitionIds = getPartitionsWithRealSplit();
        partitionIds.removeIf(partitionId -> {
            boolean hasTabletLeftInPlace = reshardingPhysicalPartitions.get(partitionId).getReshardingIndexes().values()
                    .stream().flatMap(index -> index.getReshardingTablets().stream())
                    .anyMatch(tablet -> tablet.getIdenticalTablet() != null);
            PartitionStatistics statistics =
                    compactionMgr.getStatistics(new PartitionIdentifier(dbId, tableId, partitionId));
            Quantiles score = statistics == null ? null : statistics.getCompactionScore();
            return !hasTabletLeftInPlace || score == null || score.getMax() <= CommitRateLimiter.slowdownThreshold();
        });
        return partitionIds;
    }

    // Starts the clock of MAX_KEPT_COMPACTION_WAIT_MS once only the kept compactions are left to wait for.
    private void startKeptCompactionWait(Set<Long> keptPartitionIds, Set<Long> ignoredTransactionIds) {
        if (keptCompactionWaitStartMs > 0) {
            return;
        }
        CompactionMgr compactionMgr = GlobalStateMgr.getCurrentState().getCompactionMgr();
        Set<Long> keptTransactionIds = keptPartitionIds.stream()
                .map(partitionId -> compactionMgr.getRunningCompactionTxnId(
                        new PartitionIdentifier(dbId, tableId, partitionId)))
                .filter(Objects::nonNull)
                .collect(Collectors.toSet());
        if (keptTransactionIds.isEmpty()) {
            return;
        }
        Set<Long> excludedTransactionIds = new HashSet<>(ignoredTransactionIds);
        excludedTransactionIds.addAll(keptTransactionIds);
        if (arePreviousTransactionsFinished(excludedTransactionIds)) {
            keptCompactionWaitStartMs = System.currentTimeMillis();
            LOG.info("Cleaning waits only for the compactions {} it kept for the tablets left in place, and aborts them "
                    + "if they are not finished in {} ms. {}", keptTransactionIds, MAX_KEPT_COMPACTION_WAIT_MS, this);
        }
    }

    private boolean arePreviousTransactionsFinished(Set<Long> excludedTransactionIds) {
        try {
            return GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().isPreviousTransactionsFinishedForReshard(
                    endTransactionId, dbId, List.of(tableId), excludedTransactionIds);
        } catch (AnalysisException e) { // Db is dropped, ignore exception
            LOG.warn("Ignore exception when waiting previous transactions finished. " + this, e);
            return true;
        }
    }

    @Override
    protected void runFinishedJob() {
        LOG.info("Split tablet job is finished. {}", this);
    }

    /*
     * 1. Unregister resharding tablets
     * 2. Remove new tablets from inverted index
     * 3. Durably publish ABORTED and update aggregate table state and metrics
     *
     * Any orphan staros shards from a partial createShardsOnStarOS in runPendingJob are
     * reaped by StarMgrMetaSyncer's diff-and-purge cycle; no explicit deleteShards here.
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
        LOG.info("Split tablet job is aborted. {}", this);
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
        LOG.info("Split tablet job replayed pending job. {}", this);
    }

    // Correspond to runPendingJob()
    @Override
    protected void replayPreparingJob() {
        updateNextVersions();
        addTabletsToInvertedIndex();
        registerReshardingTablets();
        LOG.info("Split tablet job replayed preparing job. {}", this);
    }

    // Correspond to runPreparingJob()
    @Override
    protected void replayRunningJob() {
        LOG.info("Split tablet job replayed running job. {}", this);
    }

    // Correspond to runRunningJob()
    @Override
    protected void replayCleaningJob() {
        removeDroppedNewTabletsFromInvertedIndex();
        addNewMaterializedIndexes();
        LOG.info("Split tablet job replayed cleaning job. {}", this);
    }

    // Correspond to runCleaningJob()
    @Override
    protected void replayFinishedJob() {
        try (LockedObject<OlapTable> lockedTable = getLockedTable(LockType.WRITE)) {
            applyFinishedLocked(lockedTable.get());
        }
        unregisterReshardingTablets();
        setTableState(OlapTable.OlapTableState.TABLET_RESHARD, OlapTable.OlapTableState.NORMAL);
        LOG.info("Split tablet job replayed finished job. {}", this);
    }

    // Correspond to job abort
    @Override
    protected void replayAbortingJob() {
        LOG.info("Split tablet job replayed aborting job. {}", this);
    }

    // Correspond to runAbortingJob()
    @Override
    protected void replayAbortedJob() {
        unregisterReshardingTablets();
        removeTabletsFromInvertedIndex();
        setTableState(null, OlapTable.OlapTableState.NORMAL);
        LOG.info("Split tablet job replayed aborted job. {}", this);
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
        StringBuilder sb = new StringBuilder("SplitTabletJob: {");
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

    private Map<Long, TabletRange> publishVersion(List<Tablet> tablets, long commitVersion,
            boolean useAggregatePublish, ComputeResource computeResource, boolean preferSharedInitialMetadata) {
        try {
            TxnInfoPB txnInfo = new TxnInfoPB();
            txnInfo.txnId = transactionId;
            txnInfo.combinedTxnLog = false;
            txnInfo.commitTime = stateStartedTimeMs / 1000;
            txnInfo.txnType = TxnTypePB.TXN_TABLET_RESHARD;
            txnInfo.gtid = gtid;
            // Carry the table's colocate column count once at the txn level (single split job =
            // single txn). 0 = non-colocate range table, BE keeps pre-P3 splitter behavior.
            ColocateTableIndex idx = GlobalStateMgr.getCurrentState().getColocateTableIndex();
            ColocateTableIndex.GroupId rangeGroupId = idx.getRangeColocateGroupId(tableId);
            txnInfo.colocateColumnCount = rangeGroupId == null
                    ? 0 : idx.getGroupSchema(rangeGroupId).getColocateColumnCount();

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

    /**
     * What FE knows about one splitting tablet when its publish is submitted: the new tablet ids it asked
     * for, in order, and the old tablet's range on FE.
     */
    record ExpectedSplit(long oldTabletId, List<Long> newTabletIds, TabletRange oldRange) {
    }

    /**
     * Rejects a split publish result that disagrees with FE. The compute node returns either the range of
     * every new tablet, which must exactly cover the old tablet's FE range in new-tablet-id order, or only
     * the first new tablet's range when it fell back to an identical copy of the old tablet, which must
     * then equal the old tablet's FE range. Anything else means the compute node's tablet metadata does
     * not match FE, and installing it would corrupt FE's ranges, so the result is rejected instead.
     */
    static void checkSplitTabletRanges(List<ExpectedSplit> expectedSplits, Map<Long, TabletRange> tabletRanges) {
        for (ExpectedSplit expected : expectedSplits) {
            List<Long> newTabletIds = expected.newTabletIds();
            Long first = newTabletIds.get(0);
            long returnedCount = newTabletIds.stream().filter(tabletRanges::containsKey).count();
            Range<Tuple> parent = expected.oldRange().getRange();
            if (returnedCount == newTabletIds.size()) {
                List<TabletRange> returned = newTabletIds.stream().map(tabletRanges::get).collect(Collectors.toList());
                String gap = coverageGap(newTabletIds, returned, parent);
                if (gap != null) {
                    throw new TabletReshardException(String.format(
                            "Split result rejected: tablet %d (range %s on FE) was split into %d tablets whose ranges "
                                    + "do not exactly cover it: %s. The compute node's tablet metadata does not "
                                    + "match FE; the result is not installed.",
                            expected.oldTabletId(), expected.oldRange(), newTabletIds.size(), gap));
                }
            } else if (returnedCount == 1 && tabletRanges.containsKey(first)) {
                TabletRange child = tabletRanges.get(first);
                if (!TabletReshardUtils.sameLowerBound(child.getRange(), parent)
                        || !TabletReshardUtils.sameUpperBound(child.getRange(), parent)) {
                    throw new TabletReshardException(String.format(
                            "Split result rejected: tablet %d fell back to identical tablet %d, whose range %s on "
                                    + "the compute node differs from its range %s on FE. The compute node's tablet "
                                    + "metadata does not match FE; the result is not installed.",
                            expected.oldTabletId(), first, child, expected.oldRange()));
                }
            } else {
                long missing = newTabletIds.stream().filter(id -> !tabletRanges.containsKey(id)).findFirst().get();
                throw new TabletReshardException(String.format(
                        "Split result rejected: the compute node returned ranges for %d of the %d new tablets of "
                                + "tablet %d; new tablet %d has none. Expected all of them, or only the first after "
                                + "an identical fallback. The result is not installed.",
                        returnedCount, newTabletIds.size(), expected.oldTabletId(), missing));
            }
        }
    }

    // The old tablet's range is read from the old index because that is FE's own record of it, and it stays
    // installed until the job finishes. Only tablets still being split are checked, and a tablet with no FE
    // range has nothing to compare against.
    private static List<ExpectedSplit> collectExpectedSplits(PhysicalPartition physicalPartition,
                                                             ReshardingPhysicalPartition reshardingPhysicalPartition) {
        List<ExpectedSplit> expectedSplits = new ArrayList<>();
        for (ReshardingMaterializedIndex reshardingIndex : reshardingPhysicalPartition.getReshardingIndexes().values()) {
            MaterializedIndex oldIndex = physicalPartition.getIndex(reshardingIndex.getMaterializedIndexId());
            if (oldIndex == null) {
                continue;
            }
            for (ReshardingTablet reshardingTablet : reshardingIndex.getReshardingTablets()) {
                SplittingTablet splittingTablet = reshardingTablet.getSplittingTablet();
                if (splittingTablet == null) {
                    continue;
                }
                Tablet oldTablet = oldIndex.getTablet(splittingTablet.getOldTabletId());
                if (oldTablet == null || oldTablet.getRange() == null) {
                    continue;
                }
                expectedSplits.add(new ExpectedSplit(splittingTablet.getOldTabletId(),
                        List.copyOf(splittingTablet.getNewTabletIds()), oldTablet.getRange()));
            }
        }
        return expectedSplits;
    }

    // Returns why the children do not exactly cover the parent (the first failure only), or null when they do.
    private static String coverageGap(List<Long> newTabletIds, List<TabletRange> children, Range<Tuple> parent) {
        // Every child must be a proper interval; matching ends and adjacent edges alone would accept a reversed
        // child such as [250, 150) between [100, 250) and [150, 300).
        for (int i = 0; i < children.size(); i++) {
            Range<Tuple> range = children.get(i).getRange();
            if (range.isMinimum() || range.isMaximum()) {
                continue;
            }
            int cmp = range.getLowerBound().compareTo(range.getUpperBound());
            // [x, x] holds a single key; any other range whose lower bound is not below its upper is empty.
            if (cmp > 0 || (cmp == 0 && !(range.isLowerBoundIncluded() && range.isUpperBoundIncluded()))) {
                return String.format("new tablet %d has range %s, which is empty", newTabletIds.get(i), children.get(i));
            }
        }
        if (!TabletReshardUtils.sameLowerBound(children.get(0).getRange(), parent)) {
            return String.format("new tablet %d starts at range %s, not at the parent's lower bound",
                    newTabletIds.get(0), children.get(0));
        }
        int last = children.size() - 1;
        if (!TabletReshardUtils.sameUpperBound(children.get(last).getRange(), parent)) {
            return String.format("new tablet %d ends at range %s, not at the parent's upper bound",
                    newTabletIds.get(last), children.get(last));
        }
        for (int i = 1; i < children.size(); i++) {
            Range<Tuple> prev = children.get(i - 1).getRange();
            Range<Tuple> next = children.get(i).getRange();
            if (prev.isMaximum() || next.isMinimum()
                    || prev.getUpperBound().compareTo(next.getLowerBound()) != 0
                    || prev.isUpperBoundIncluded() == next.isLowerBoundIncluded()) {
                return String.format("new tablets %d and %d are not adjacent: %s then %s",
                        newTabletIds.get(i - 1), newTabletIds.get(i), children.get(i - 1), children.get(i));
            }
        }
        return null;
    }

    /**
     * Splice any canonical colocate-boundary new tablets produced by this split into
     * {@link ColocateRangeMgr} and mark the group unstable. Skipped for non-range-colocate
     * tables.
     *
     * <p>Three distinct triggers fire applyRangeSplitResult:
     * <ul>
     * <li><b>New canonical boundary</b>: a new tablet's lower bound has the canonical
     *     {@code (k, NULL...)} shape AND that prefix is not yet a boundary in
     *     {@link ColocateRangeMgr}. Splice + mark unstable.</li>
     * <li><b>Old tablet straddles an existing boundary</b>: indicates retry-after-partial-commit
     *     (boundary was already journaled but mark-unstable was lost). The splice is idempotent;
     *     the mark-unstable record is re-emitted.</li>
     * <li><b>Non-canonical crossing</b>: a buggy / colocate-unaware BE produced a child whose
     *     range straddles an existing boundary without canonicalizing. Log a warning, mark
     *     unstable so the scan-time alignment guard fails closed.</li>
     * </ul>
     *
     * <p>Every split index is classified with its own sort key: the tablet ranges of an index, and the canonical
     * {@code (k, NULL...)} shape of its bounds, are in that index's sort-key space, which starts with the colocate
     * columns but can be shorter or longer than the base index's.
     */
    private void applyColocateRangeSplitResult() {
        ColocateTableIndex colocateTableIndex = GlobalStateMgr.getCurrentState().getColocateTableIndex();
        ColocateTableIndex.GroupId groupId = colocateTableIndex.getRangeColocateGroupId(tableId);
        if (groupId == null) {
            return;
        }
        long grpId = groupId.grpId;
        int colocateColumnCount = colocateTableIndex.getGroupSchema(groupId).getColocateColumnCount();
        List<ColocateRange> currentRanges = colocateTableIndex.getColocateRanges(grpId);

        Set<Tuple> canonicalLowers = new LinkedHashSet<>();
        boolean oldStradlesBoundary = false;
        boolean nonCanonicalCrossing = false;
        // True if any source index of this split was empty (rowCount == 0), i.e. a pre-split — whose new
        // shards were created in the SPREAD group only. Recomputed here from the catalog (not threaded
        // from the PENDING phase) so it is replay-safe; used to arm the backstop for a boundary-less
        // pre-split below.
        boolean anySpreadPreSplit = false;
        // New child ranges captured during the walk below, with the sort key of each child's index, reused after
        // the splice for the best-effort immediate PACK reassignment. The sort keys are resolved inside the lock
        // and kept for that reassign (they are immutable schema).
        Map<Long, Range<Tuple>> newChildRanges = new HashMap<>();
        Map<Long, List<Column>> newChildSortKeyColumns = new HashMap<>();
        // One sort key per index meta, not per (partition, index): it depends on nothing else.
        Map<Long, List<Column>> sortKeyColumnsByMetaId = new HashMap<>();

        try (LockedObject<OlapTable> lockedTable = getLockedTable(LockType.READ)) {
            OlapTable olapTable = lockedTable.get();

            for (ReshardingPhysicalPartition reshardingPhysicalPartition : reshardingPhysicalPartitions.values()) {
                PhysicalPartition physicalPartition = olapTable
                        .getPhysicalPartition(reshardingPhysicalPartition.getPhysicalPartitionId());
                if (physicalPartition == null) {
                    continue;
                }
                for (ReshardingMaterializedIndex reshardingIndex : reshardingPhysicalPartition
                        .getReshardingIndexes().values()) {
                    MaterializedIndex newIndex = reshardingIndex.getMaterializedIndex();
                    MaterializedIndex oldIndex = physicalPartition.getIndex(reshardingIndex.getMaterializedIndexId());
                    anySpreadPreSplit |= oldIndex != null && oldIndex.getRowCount() == 0;
                    List<Column> sortKeyColumns = sortKeyColumnsByMetaId.computeIfAbsent(newIndex.getMetaId(),
                            metaId -> MetaUtils.getRangeDistributionColumns(olapTable, metaId));
                    for (ReshardingTablet reshardingTablet : reshardingIndex.getReshardingTablets()) {
                        SplittingTablet splittingTablet = reshardingTablet.getSplittingTablet();
                        // getSplittingTablet() returns null for a fallback-to-identical replacement (BE
                        // returned only the first child range -> fallbackToIdenticalTablet) and for merges,
                        // so use the ReshardingTablet interface accessors below to still process an identical
                        // replacement: a pre-split creates even that replacement in the SPREAD group only, so
                        // its range must be collected for the reconcile or it is stranded SPREAD-only and
                        // loses its colocate placement. An identical replacement introduces no boundary, so
                        // skip the boundary/straddle logic for it.
                        boolean identical = reshardingTablet.getIdenticalTablet() != null;
                        if (splittingTablet == null && !identical) {
                            continue;
                        }
                        Tablet oldTablet = oldIndex == null ? null
                                : oldIndex.getTablet(reshardingTablet.getFirstOldTabletId());
                        if (!identical && oldTablet != null && oldTablet.getRange() != null
                                && !ColocateRangeUtils.isContainedInOwningColocateRange(
                                        oldTablet.getRange().getRange(),
                                        currentRanges, sortKeyColumns, colocateColumnCount)) {
                            oldStradlesBoundary = true;
                        }
                        for (Long newTabletId : reshardingTablet.getNewTabletIds()) {
                            Tablet newTablet = newIndex.getTablet(newTabletId);
                            if (newTablet == null || newTablet.getRange() == null) {
                                continue;
                            }
                            Range<Tuple> newRange = newTablet.getRange().getRange();
                            newChildRanges.put(newTabletId, newRange);
                            newChildSortKeyColumns.put(newTabletId, sortKeyColumns);
                            if (identical) {
                                continue;
                            }
                            boolean canonicalLow = ColocateRangeUtils.hasCanonicalLowerBound(
                                    newRange, sortKeyColumns, colocateColumnCount);
                            if (canonicalLow) {
                                canonicalLowers.add(newRange.getLowerBound());
                            } else if (!ColocateRangeUtils.isContainedInOwningColocateRange(
                                    newRange, currentRanges, sortKeyColumns, colocateColumnCount)) {
                                LOG.warn("New tablet {} range {} crosses an existing ColocateRange boundary "
                                        + "in colocate group {}; marking group unstable. Verify FE↔BE versions.",
                                        newTabletId, newRange, grpId);
                                nonCanonicalCrossing = true;
                            }
                        }
                    }
                }
            }
        }

        boolean hasNewCanonical = canonicalLowers.stream().anyMatch(lower ->
                !ColocateRangeMgr.hasBoundaryAt(currentRanges,
                        new Tuple(lower.getValues().subList(0, colocateColumnCount))));
        // Splice a new colocate boundary + mark the group unstable ONLY when this split actually
        // introduced or crossed one. A within-prefix (Level-2) split introduces no boundary, so this
        // block is skipped and the group stays stable — but the PACK reconcile below still runs.
        if (hasNewCanonical || oldStradlesBoundary || nonCanonicalCrossing) {
            try {
                colocateTableIndex.applyRangeSplitResult(grpId, canonicalLowers, colocateColumnCount,
                        () -> GlobalStateMgr.getCurrentState().getStarOSAgent().createShardGroup(
                                dbId, tableId, 0L, 0L, PlacementPolicy.PACK));
            } catch (DdlException e) {
                throw new TabletReshardException(
                        "Failed to apply range split result for grpId " + grpId + ": " + e.getMessage(), e);
            }
        } else if (anySpreadPreSplit && !newChildRanges.isEmpty()) {
            // Boundary-less (Level-2) pre-split: nothing was spliced above, so the group would otherwise
            // stay stable and the periodic ColocateChecker backstop would never revisit it. But the new
            // shards were created SPREAD-only, so mark the group unstable to arm that backstop as a safety
            // net should the immediate best-effort reconcile below fail — otherwise their PACK placement
            // could be lost. The backstop re-stabilizes the group once the children are placed (ranges are
            // unchanged, so its alignment step is a no-op).
            colocateTableIndex.markAllGroupsWithSameColocateGroupIdUnstable(grpId, true);
        }

        // Place each new child into its owning ColocateRange's PACK shard group. This MUST run for every
        // range-colocate split, not only when a boundary was spliced above: a pre-split creates its new
        // shards in the SPREAD group ONLY (so StarOS spreads them across CNs at creation), so even a
        // within-prefix (Level-2) split — whose boundary is not spliced, leaving the group stable so the
        // periodic ColocateChecker backstop never revisits it — still needs its children reconciled into
        // the existing owning PACK group, or their colocate placement is lost permanently.
        // reconcileTabletPackPlacement is idempotent: for an online split (children already carry the
        // right PACK group) it is a no-op; for a SPREAD-only pre-split child it adds the owning PACK group
        // (removing none). Best-effort: a failure here must never abort the already-published split — for
        // a boundary-splicing split the group is left unstable so the backstop still converges it; a
        // within-prefix split relies on this immediate pass, so the shared helper logs and retries on the
        // expected StarOS checked failures but is intentionally not blanket-wrapped.
        try {
            List<ColocateRange> updatedRanges = colocateTableIndex.getColocateRanges(grpId);
            // Only reconcile children that map cleanly into exactly one post-split ColocateRange. A child
            // whose range straddles a boundary (legacy/mismatched BE, or a multi-way split with a
            // non-canonical crossing) has no single well-defined PACK group; leave it to the backstop.
            Map<Long, Range<Tuple>> containedChildRanges = new HashMap<>();
            for (Map.Entry<Long, Range<Tuple>> entry : newChildRanges.entrySet()) {
                if (ColocateRangeUtils.isContainedInOwningColocateRange(entry.getValue(), updatedRanges,
                        newChildSortKeyColumns.get(entry.getKey()), colocateColumnCount)) {
                    containedChildRanges.put(entry.getKey(), entry.getValue());
                }
            }
            ColocateChecker.reconcileTabletPackPlacement(containedChildRanges, updatedRanges,
                    colocateColumnCount, "split of table " + tableId);
        } catch (Exception e) {
            LOG.warn("best-effort immediate PACK reassignment after split of table {} failed; "
                    + "leaving convergence to the colocate checker: {}", tableId, e.getMessage());
        }
    }

    // Replays the install of a CLEANING record. Checks everything first, so a layout that cannot be installed is not
    // installed halfway.
    private void addNewMaterializedIndexes() {
        try (LockedObject<OlapTable> lockedTable = getLockedTable(LockType.WRITE)) {
            OlapTable olapTable = lockedTable.get();
            checkNewLayoutInstallable(olapTable);
            addNewMaterializedIndexes(olapTable);
        }
    }

    // The caller holds the table WRITE lock and has run checkNewLayoutInstallable under it.
    private void addNewMaterializedIndexes(OlapTable olapTable) {
        // Installing the new materialized indexes changes the writable layout immediately. For an
        // ordinary split the queryable layout changes too; ORDER BY != PK instead keeps it pinned
        // until UNSHARE finishes. Bump the table's optimistic version so any plan racing either
        // catalog transition is retried against a self-consistent layout. Mirrors
        // MergePartitionJob's bump at its partition-replace commit point. This runs on both the
        // leader (runRunningJob) and replay path (replayCleaningJob), so followers re-plan too.
        // Before the install: a lock-free plan resolves the layout after it recorded the versions.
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
                if (MetaUtils.hasSeparateSortKey(olapTable, newIndex.getMetaId())) {
                    physicalPartition.pinQueryableIndex(
                            newIndex.getMetaId(), reshardingIndex.getMaterializedIndexId());
                }
                newIndex.setTakeoverVersion(commitVersion);
                physicalPartition.addMaterializedIndex(newIndex,
                        newIndex.getMetaId() == olapTable.getBaseIndexMetaId());
            }
        }
    }

    // The caller holds the table WRITE lock. What addNewMaterializedIndexes(OlapTable) requires: on top of what every
    // reshard install needs, an ORDER BY != PK split keeps queries on the predecessor index, which must still be there.
    private void checkNewLayoutInstallable(OlapTable olapTable) {
        checkNewIndexesInstallable(olapTable, reshardingPhysicalPartitions);
        for (ReshardingPhysicalPartition reshardingPhysicalPartition : reshardingPhysicalPartitions.values()) {
            PhysicalPartition physicalPartition = olapTable
                    .getPhysicalPartition(reshardingPhysicalPartition.getPhysicalPartitionId());
            if (physicalPartition == null) {
                continue;
            }
            for (ReshardingMaterializedIndex reshardingIndex : reshardingPhysicalPartition
                    .getReshardingIndexes().values()) {
                long metaId = reshardingIndex.getMaterializedIndex().getMetaId();
                if (MetaUtils.hasSeparateSortKey(olapTable, metaId)) {
                    physicalPartition.checkQueryableIndexPinnable(metaId, reshardingIndex.getMaterializedIndexId());
                }
            }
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

    /**
     * Take back the new tablets the leader's identical fallback dropped from a split family.
     * replayPreparingJob put every preallocated id into the inverted index; the ones the fallback
     * discarded never reach a materialized index, so they would otherwise stay there belonging to
     * nothing and keep resolving by tablet id to an index that does not hold them.
     *
     * <p>What was dropped is read from the resharding-tablet registry, which still holds the family
     * as of the previous journal entry, because TabletReshardJobMgr refreshes it only after
     * replay() returns. Deriving it that way rather than from persisted state also covers a
     * CLEANING record journaled by an FE that never recorded the fallback, and makes this a no-op
     * on an FE that came up from an image already at CLEANING -- that one registered the shrunken
     * family and never put the dropped ids into its inverted index in the first place. Likewise a
     * no-op on the leader, which never replays and removed them from the inverted index itself.
     */
    private void removeDroppedNewTabletsFromInvertedIndex() {
        TabletReshardJobMgr tabletReshardJobMgr = GlobalStateMgr.getCurrentState().getTabletReshardJobMgr();
        List<Long> droppedTabletIds = new ArrayList<>();
        for (ReshardingPhysicalPartition reshardingPhysicalPartition : reshardingPhysicalPartitions.values()) {
            long commitVersion = reshardingPhysicalPartition.getCommitVersion();
            for (ReshardingMaterializedIndex reshardingIndex : reshardingPhysicalPartition
                    .getReshardingIndexes().values()) {
                for (ReshardingTablet reshardingTablet : reshardingIndex.getReshardingTablets()) {
                    ReshardingTablet registered = tabletReshardJobMgr
                            .getReshardingTablet(reshardingTablet.getFirstOldTabletId(), commitVersion);
                    if (registered == null) {
                        continue;
                    }
                    // Hoisted: an identical tablet builds a fresh singleton on every call.
                    List<Long> keptNewTabletIds = reshardingTablet.getNewTabletIds();
                    for (long tabletId : registered.getNewTabletIds()) {
                        if (!keptNewTabletIds.contains(tabletId)) {
                            droppedTabletIds.add(tabletId);
                        }
                    }
                }
            }
        }
        // Batched: deleteTablet() takes the inverted index's global mutation lock on every call, and
        // that lock is held in long batches by BE tablet reports. deleteTablets() no-ops on an empty
        // list, so a job where nothing fell back still takes the lock zero times.
        GlobalStateMgr.getCurrentState().getTabletInvertedIndex().deleteTablets(droppedTabletIds);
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
     * Create StarOS shards for this split job and return the number of shards sent to StarOS.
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
        Map<Long, PhysicalPartition> physicalPartitions = new HashMap<>();
        Map<Long, FileCacheInfo> cacheInfos = new HashMap<>();
        // This runs on a pool thread and may run after this FE lost and regained leadership and after the job
        // left PENDING, so a missing table must not take getOlapTable()'s path that journals ABORTING.
        try (LockedObject<OlapTable> lockedTable =
                new LockedObject<>(dbId, List.of(tableId), LockType.READ, this::findOlapTable)) {
            table = lockedTable.get();
            for (long physicalPartitionId : reshardingPhysicalPartitions.keySet()) {
                PhysicalPartition physicalPartition = table.getPhysicalPartition(physicalPartitionId);
                if (physicalPartition != null) {
                    physicalPartitions.put(physicalPartitionId, physicalPartition);
                    cacheInfos.put(physicalPartitionId, table.getPartitionFileCacheInfo(physicalPartitionId));
                }
            }
        }
        ColocateTableIndex colocateTableIndex = GlobalStateMgr.getCurrentState().getColocateTableIndex();
        ColocateTableIndex.GroupId rangeColocateGroupId =
                colocateTableIndex.getRangeColocateGroupId(table.getId());
        // Snapshot colocate ranges once: the createShard RPCs in the inner loop only ever
        // read the same grpId, and the ranges list is stable for the duration of this DDL.
        List<ColocateRange> colocateRanges = rangeColocateGroupId == null ? null
                : colocateTableIndex.getColocateRanges(rangeColocateGroupId.grpId);
        int colocateColumnCount = rangeColocateGroupId == null ? 0
                : colocateTableIndex.getGroupSchema(rangeColocateGroupId).getColocateColumnCount();

        int shardCount = 0;
        try {
            for (ReshardingPhysicalPartition reshardingPhysicalPartition : reshardingPhysicalPartitions.values()) {
                PhysicalPartition physicalPartition =
                        physicalPartitions.get(reshardingPhysicalPartition.getPhysicalPartitionId());
                if (physicalPartition == null) {
                    continue;
                }
                for (ReshardingMaterializedIndex reshardingIndex :
                        reshardingPhysicalPartition.getReshardingIndexes().values()) {
                    checkShardCreationLease(lease);
                    shardCount += createShardsForOneIndex(table, physicalPartition,
                            cacheInfos.get(physicalPartition.getId()),
                            reshardingIndex,
                            colocateRanges, colocateColumnCount);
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

    // Returns the number of shards sent to StarOS, 0 when the index has none to create.
    private int createShardsForOneIndex(OlapTable table,
                                        PhysicalPartition physicalPartition,
                                        FileCacheInfo cacheInfo,
                                        ReshardingMaterializedIndex reshardingIndex,
                                        List<ColocateRange> colocateRanges,
                                        int colocateColumnCount) throws StarRocksException {
        MaterializedIndex newIndex = reshardingIndex.getMaterializedIndex();
        MaterializedIndex oldIndex = physicalPartition.getIndex(reshardingIndex.getMaterializedIndexId());
        if (colocateRanges != null) {
            // Range-colocate invariant (P1): the old MaterializedIndex must exist so we can
            // derive each tablet's TabletRange for the PACK lookup.
            Preconditions.checkState(oldIndex != null,
                    "Missing old MaterializedIndex for range-colocate split");
        }

        // Pre-split (empty source, rowCount == 0) is the case whose following load wants to fan out.
        // Its new shards must NOT be created into a PACK colocate group here: at PENDING the group's
        // ColocateRanges are still the OLD/parent ones (the per-bucket ranges are only spliced in
        // post-publish), so every new shard would resolve to the single parent PACK group. PACK
        // affinity (+10000) dwarfs the SPREAD penalty (-100), so a batch sharing one PACK group herds
        // onto a single CN (StarOS #1275) and the following load opens ChannelNum=1. Hoisted above the
        // loop so addShardPlacementsForTablet can drop the PACK group for pre-split; the correct
        // per-bucket PACK groups + alignment are still established by the post-publish
        // applyColocateRangeSplitResult()/reconcile backstop (unchanged). Online split (non-empty)
        // keeps its PACK grouping (and the WITH_SHARD pin below).
        boolean spreadNewShards = oldIndex != null && oldIndex.getRowCount() == 0;

        // Schedule the new shards to the triggering load's warehouse when one was set (pre-split),
        // otherwise the background warehouse (online split) -- unified with the publish path.
        ComputeResource computeResource = resolveComputeResource(table.getId());

        boolean unpinPlacement = shouldUnpinPlacement(table, oldIndex, newIndex,
                () -> TabletReshardUtils.computeNodeCount(computeResource));

        // LinkedHashMap so the CreateShardInfo list within each (partition, index) RPC
        // payload follows the ReshardingTablet iteration order; the same batch produced
        // by a leader-switch re-run emits a byte-equivalent payload.
        Map<Long, Long> newToOldShardId = new LinkedHashMap<>();
        Map<Long, List<Long>> newShardIdToGroupIds = new LinkedHashMap<>();
        for (ReshardingTablet reshardingTablet : reshardingIndex.getReshardingTablets()) {
            addShardPlacementsForTablet(reshardingTablet, oldIndex, newIndex,
                    colocateRanges, colocateColumnCount, spreadNewShards,
                    newToOldShardId, newShardIdToGroupIds);
        }
        if (newToOldShardId.isEmpty()) {
            return 0;
        }

        long physicalPartitionId = physicalPartition.getId();
        Map<String, String> shardProperties = new HashMap<>();
        shardProperties.put(LakeTablet.PROPERTY_KEY_TABLE_ID, Long.toString(table.getId()));
        shardProperties.put(LakeTablet.PROPERTY_KEY_PARTITION_ID, Long.toString(physicalPartitionId));
        shardProperties.put(LakeTablet.PROPERTY_KEY_INDEX_ID, Long.toString(newIndex.getId()));

        // unpinPlacement (computed above) drops the WITH_SHARD pin: pre-split splits a freshly
        // created EMPTY tablet, so there is no warm cache to preserve, and an ORDER BY != PK online
        // split is about to rewrite every new shard anyway. Any other online split keeps the pin to
        // reuse the source worker's warm cache. Note this is deliberately NOT spreadNewShards: the
        // PACK grouping above is orthogonal and stays on for every online split.
        GlobalStateMgr.getCurrentState().getStarOSAgent().createShardsForSplit(
                newToOldShardId,
                newShardIdToGroupIds,
                table.getPartitionFilePathInfo(physicalPartitionId),
                cacheInfo,
                shardProperties, computeResource,
                unpinPlacement);
        return newToOldShardId.size();
    }

    /**
     * Whether this split's new shards should drop the {@code WITH_SHARD} pin to the source worker.
     *
     * <p>The pin exists to reuse the source worker's warm cache, which is the right trade for an
     * ordinary online split: the children start out sharing the parent's segments and read them
     * locally. Two cases have no warm cache worth keeping.
     *
     * <p>Pre-split (empty source) is the established one. The other is an ORDER BY != PK split: the
     * children cannot range-filter the shared segments cheaply, so the split drags a full UNSHARE
     * rewrite behind it, and pinning lands that whole rewrite on the source worker -- one node's
     * compaction concurrency while the rest of the cluster idles. Worse, it is self-sustaining: each
     * generation re-pins to its parent, so a range index that begins life as a single tablet stays on
     * one node no matter how many tablets it grows to.
     *
     * <p>Unpin only while the index is still too small to spread on its own. Once it holds at least
     * two shards per compute node, inheriting the parent's worker already spreads the children, and
     * the pin earns its keep on the (by then much larger) rewrite.
     */
    @VisibleForTesting
    static boolean shouldUnpinPlacement(OlapTable table, MaterializedIndex oldIndex,
                                        MaterializedIndex newIndex, IntSupplier computeNodeCount) {
        if (oldIndex == null) {
            return false;
        }
        if (oldIndex.getRowCount() == 0) {
            return true;
        }
        // Resolved last and only if the two schema tests pass. TabletReshardUtils#computeNodeCount
        // throws when the warehouse cannot be resolved, and an ordinary split must not be aborted by a
        // placement heuristic it never consults.
        return MetaUtils.hasSeparateSortKey(table, newIndex.getMetaId())
                && table.isFileBundling()
                && oldIndex.getTablets().size() < 2 * computeNodeCount.getAsInt();
    }

    @VisibleForTesting
    static void addShardPlacementsForTablet(ReshardingTablet reshardingTablet,
                                                    MaterializedIndex oldIndex,
                                                    MaterializedIndex newIndex,
                                                    List<ColocateRange> colocateRanges,
                                                    int colocateColumnCount,
                                                    boolean spreadNewShards,
                                                    Map<Long, Long> newToOldShardId,
                                                    Map<Long, List<Long>> newShardIdToGroupIds) {
        long oldTabletId = reshardingTablet.getFirstOldTabletId();
        List<Long> newTabletIds = reshardingTablet.getNewTabletIds();
        SplittingTablet splittingTablet = reshardingTablet.getSplittingTablet();
        List<TabletRange> perNewTabletRanges = splittingTablet != null
                ? splittingTablet.getNewTabletRanges()
                : List.of();

        Tablet oldTablet = null;
        if (colocateRanges != null) {
            oldTablet = oldIndex.getTablet(oldTabletId);
            // Range-colocate invariant (P1): every tablet of a range-colocate table has a
            // TabletRange. Fail fast rather than fall back to prefix=null, which would
            // silently route new shards into the first ColocateRange's PACK group — wrong
            // once the group has multiple ranges.
            Preconditions.checkState(oldTablet != null && oldTablet.getRange() != null,
                    "Old tablet %s in range-colocate group has no TabletRange", oldTabletId);
        }

        for (int i = 0; i < newTabletIds.size(); i++) {
            long newTabletId = newTabletIds.get(i);
            List<Long> groupIds = new ArrayList<>(2);
            groupIds.add(newIndex.getShardGroupId()); // SPREAD group is unchanged
            // Pre-split (spreadNewShards): deliberately omit the PACK colocate group. At this point the
            // group's registered ColocateRanges are still the OLD/parent ones (the per-bucket ranges are
            // spliced only post-publish), so every new shard would resolve to the single parent PACK
            // group and StarOS would herd the whole batch onto one CN (PACK +10000 ≫ SPREAD -100). With
            // only the SPREAD group the fresh shards spread at creation; the post-publish
            // applyColocateRangeSplitResult()/reconcile backstop then assigns each shard its correct
            // per-bucket PACK group. Online split keeps its PACK grouping (its ranges are already final).
            if (colocateRanges != null && !spreadNewShards) {
                Range<Tuple> rangeForPackLookup = i < perNewTabletRanges.size()
                        ? perNewTabletRanges.get(i).getRange()
                        : oldTablet.getRange().getRange();
                groupIds.add(lookupPackGroupId(colocateRanges, colocateColumnCount,
                        rangeForPackLookup, newTabletId));
            }
            newToOldShardId.put(newTabletId, oldTabletId);
            newShardIdToGroupIds.put(newTabletId, groupIds);
        }
    }

    private static long lookupPackGroupId(List<ColocateRange> colocateRanges, int colocateColumnCount,
                                          Range<Tuple> range, long newTabletId) {
        long packShardGroupId = ColocateRangeUtils.lookupPackShardGroupId(
                range, colocateRanges, colocateColumnCount);
        Preconditions.checkState(packShardGroupId != PhysicalPartition.INVALID_SHARD_GROUP_ID,
                "Tablet %s has no covering ColocateRange", newTabletId);
        return packShardGroupId;
    }
}
