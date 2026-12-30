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

import com.google.common.base.Preconditions;
import com.google.gson.annotations.SerializedName;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.RecycleMaterializedIndexInfo;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.io.Writable;
import com.starrocks.metric.MetricRepo;
import com.starrocks.persist.EditLog;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LeaderLease;
import com.starrocks.server.WarehouseManager;
import com.starrocks.thrift.TTabletReshardJobsItem;
import com.starrocks.warehouse.cngroup.ComputeResource;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.ToIntFunction;

/*
 * TabletReshardJob is for tablet splitting and merging.
 */
public abstract class TabletReshardJob implements Writable {
    private static final Logger LOG = LogManager.getLogger(TabletReshardJob.class);

    public enum JobState {
        PENDING, // Job is created
        PREPARING, // Creating new tablets
        RUNNING, // Do tablet splitting or merging
        CLEANING, // Clean old tablets
        FINISHED, // Job is finished
        ABORTING, // Job is aborting
        ABORTED; // Job is aborted

        public boolean isFinalState() {
            return this == JobState.FINISHED || this == JobState.ABORTED;
        }

        /**
         * Whether recovery -- journal replay or an image load -- should register a job in this state
         * in TabletReshardJobMgr's resharding-tablet registry. It answers what to register, not what
         * may already be there: replaying ABORTING removes nothing, because both replayAbortingJob()
         * implementations are no-ops, so an entry registered earlier survives until abort cleanup or
         * the ABORTED replay unregisters it.
         *
         * <p>PENDING is excluded because it has not reserved a commit version yet, so registering
         * would use the default zero, and getReshardingTablet() reads zero as "redirect every
         * version". ABORTING and the final states are excluded because they are giving the new
         * tablets up, however they were reached. The two combine into the case that matters:
         * abort() only accepts PENDING, so an aborted job journals ABORTING while its version is
         * still zero, and registering that would redirect every publish on the old tablets into
         * tablets no publish will ever write.
         */
        public boolean redirectsPublish() {
            return this == JobState.PREPARING || this == JobState.RUNNING || this == JobState.CLEANING;
        }
    }

    public enum JobType {
        SPLIT_TABLET,
        MERGE_TABLET
    }

    @SerializedName(value = "jobId")
    protected final long jobId;

    @SerializedName(value = "jobType")
    protected final JobType jobType;

    @SerializedName(value = "jobState")
    protected volatile JobState jobState = JobState.PENDING;

    @SerializedName(value = "createdTimeMs")
    protected final long createdTimeMs = System.currentTimeMillis();
    @SerializedName(value = "finishedTimeMs")
    protected long finishedTimeMs;
    @SerializedName(value = "stateStartedTimeMs")
    protected long stateStartedTimeMs = createdTimeMs;

    @SerializedName(value = "errorMessage")
    protected String errorMessage;

    // Reason of a publish failure the job is currently retrying, or null while every partition's
    // publish is healthy. The state lives per partition (see
    // ReshardingPhysicalPartition#publishFailureReason) rather than on the job, so a partition that
    // recovers stops reporting even while a sibling is still retrying, and it is never journaled --
    // a publish failure is always retried and never terminal. Surfaced through getInfo() so
    // information_schema.tablet_reshard_jobs explains a job stuck retrying a publish instead of
    // showing an empty ERROR_MESSAGE.
    protected abstract String anyPublishFailureReason();

    // ERROR_MESSAGE for information_schema.tablet_reshard_jobs: a terminal error always wins, and
    // otherwise the reason of a publish the job is still retrying.
    //
    // Only RUNNING retries a publish, so the reason is reported only in that state. That gate is what
    // keeps a reason from outliving the retry it describes: a partition can be dropped mid-job (DROP
    // PARTITION / TRUNCATE are permitted while the table is in TABLET_RESHARD), after which the
    // publish loop skips it and no publish result can clear its reason. runRunningJob() clears it on
    // that skip, but the gate also covers any future early-return added to the loop -- otherwise a
    // finished job would keep advertising a failure that already stopped being retried.
    protected String reportedErrorMessage() {
        if (errorMessage != null) {
            return errorMessage;
        }
        if (jobState != JobState.RUNNING) {
            return "";
        }
        String publishFailureReason = anyPublishFailureReason();
        return publishFailureReason == null ? "" : "publish version failed (retrying): " + publishFailureReason;
    }

    // The warehouse this job should run its compute work (shard creation + publish) in. Set by the
    // pre-split caller to the triggering load's warehouse; null for an online split / merge (and for a
    // job journaled before this field existed), which then fall back to the background warehouse.
    // Nullable so a missing field on replay deserializes to null (background), not 0 (a real warehouse).
    // Persisted so a leader-switch re-run targets the same warehouse.
    @SerializedName(value = "warehouseId")
    protected Long warehouseId;

    // Transactions that were opened only to reserve identifiers/metadata for the operation that is
    // synchronously waiting for this job, and that provably have not started writing yet. Excluding
    // them from the CLEANING watermark wait breaks the wait cycle where CLEANING waits for the
    // caller's transaction while the caller waits for this job.
    //
    // Deliberately NOT persisted, and cleared as soon as the caller stops waiting
    // (clearCleanupExcludedTransactionIds): the exclusion is only sound while the transaction is
    // known not to be writing. Once the caller proceeds -- or the leader changes and the caller is
    // gone -- CLEANING must go back to waiting for that transaction, otherwise it could unregister
    // the resharding tablets while the transaction is still writing to the old ones.
    // volatile + concurrent set: written by the submitting session thread, read by the reshard daemon.
    protected volatile Set<Long> cleanupExcludedTransactionIds;

    // Only registered, durable PENDING jobs may be scheduled. Recovery initializes this explicitly.
    private transient volatile boolean admissionReady;
    private transient LeaderLease admissionLease;
    // Published only after the installed replacement layout's CLEANING record is durable.
    private transient volatile boolean layoutReady;

    // The PENDING step's StarOS shard creation: leader-session state, never journaled. StarMgr can take its whole
    // scheduling budget (30 s) to answer, while one thread runs every reshard job in the cluster, so the request
    // runs on the lake alter publish pool and later rounds poll it, as AlterJobV2#publishVersion does.
    // createShardsFuture is the request in flight, createShardsLease the leader lease it was submitted under,
    // createShardsSubmittedMs the time it was submitted, and createShardsRejectedNanos the System.nanoTime() at which
    // the pool rejected the last submission, or null when it was not rejected. A rejected submission is retried
    // once SHARD_CREATION_RESUBMIT_DELAY_MS has passed on that monotonic clock, so a wall-clock jump neither
    // stalls nor hastens the retry.
    private transient Future<Integer> createShardsFuture;
    private transient LeaderLease createShardsLease;
    private transient long createShardsSubmittedMs;
    transient Long createShardsRejectedNanos;

    static final long SHARD_CREATION_RESUBMIT_DELAY_MS = 1000L;

    // Thrown by a shard creation worker that stopped because the leader session that submitted it has ended. The
    // poll that finds it resubmits the request under the current lease instead of aborting the job.
    static class ShardCreationSessionEndedException extends TabletReshardException {
        public ShardCreationSessionEndedException(String message) {
            super(message);
        }
    }

    public boolean isLayoutReady() {
        return layoutReady && (jobState == JobState.CLEANING || jobState == JobState.FINISHED);
    }

    public boolean isAdmissionReady() {
        return admissionReady;
    }

    void markAdmissionReady() {
        admissionReady = true;
    }

    void initializeAfterRecovery() {
        admissionReady = true;
        layoutReady = jobState == JobState.CLEANING || jobState == JobState.FINISHED;
    }

    public LeaderLease getAdmissionLease() {
        return admissionLease;
    }

    void captureAdmissionLease(LeaderLease lease) {
        if (admissionLease != null) {
            throw new IllegalStateException("Reshard job already captured its admission lease");
        }
        admissionLease = lease;
    }

    public TabletReshardJob(long jobId, JobType jobType) {
        this.jobId = jobId;
        this.jobType = jobType;
    }

    public long getJobId() {
        return jobId;
    }

    public JobType getJobType() {
        return jobType;
    }

    public Long getWarehouseId() {
        return warehouseId;
    }

    /**
     * Set the warehouse this job runs its compute work in. Called by the pre-split caller (before the
     * job is journaled) with the triggering load's warehouse, so shard creation and publish run there
     * rather than the background warehouse.
     */
    public void setWarehouseId(long warehouseId) {
        this.warehouseId = warehouseId;
    }

    /**
     * Exclude a known-not-yet-writing transaction from this job's cleanup watermark wait, for as
     * long as its owner is synchronously waiting for this job. Callers must set this before the job
     * is admitted, and must call {@link #clearCleanupExcludedTransactionIds()} the moment they stop
     * waiting -- see the field comment for why the exclusion cannot outlive that window.
     */
    public void addCleanupExcludedTransactionId(long transactionId) {
        if (cleanupExcludedTransactionIds == null) {
            cleanupExcludedTransactionIds = ConcurrentHashMap.newKeySet();
        }
        cleanupExcludedTransactionIds.add(transactionId);
    }

    /**
     * Drop every cleanup-wait exclusion, so CLEANING waits for those transactions again. Called
     * once the waiting caller is about to proceed (its transaction may start writing at any moment)
     * or has given up on this job.
     */
    public void clearCleanupExcludedTransactionIds() {
        if (cleanupExcludedTransactionIds != null) {
            cleanupExcludedTransactionIds.clear();
        }
    }

    protected Set<Long> getCleanupExcludedTransactionIds() {
        return cleanupExcludedTransactionIds == null ? Set.of() : cleanupExcludedTransactionIds;
    }

    /**
     * Resolve the compute resource for this job's compute work: the explicitly-set warehouse when one
     * was provided (pre-split → the load's warehouse), otherwise the background warehouse (online
     * split / merge, or a job journaled before warehouseId existed).
     */
    protected ComputeResource resolveComputeResource(long tableId) {
        WarehouseManager warehouseMgr = GlobalStateMgr.getCurrentState().getWarehouseMgr();
        return warehouseId == null
                ? warehouseMgr.getBackgroundComputeResource(tableId)
                : warehouseMgr.acquireComputeResource(warehouseId);
    }

    public JobState getJobState() {
        return jobState;
    }

    protected void setJobState(JobState jobState) {
        if (jobState.isFinalState()) {
            publishFinalState(jobState);
            return;
        }
        if (jobState == JobState.CLEANING) {
            // A job with no layout to install; split and merge install theirs through journalCleaningThenInstall.
            journalCleaningThenInstall(newCleaningRecord(), () -> {
            });
            return;
        }
        long currentTimeMs = System.currentTimeMillis();
        this.jobState = jobState;

        this.stateStartedTimeMs = currentTimeMs;

        GlobalStateMgr.getCurrentState().getEditLog().logUpdateTabletReshardJob(this);

        LOG.info("Tablet reshard job set job state. {}", this);
    }

    /**
     * Moves the job to CLEANING, the state in which its new layout -- the replacement indexes, and the commit version
     * they make visible -- is in place. The CLEANING record is journaled first; only once it is durable does the
     * record's applier install the layout and change the state. The caller holds the table WRITE lock across the call
     * and has checked that the layout can be installed.
     *
     * <p>The order matters because a load committed at the version right above the job's finishes, and journals its
     * VISIBLE record, as soon as it sees the job's version visible, and replaying that record needs the job's version
     * to be visible already. A load checks the version under the table READ lock and journals VISIBLE under the WRITE
     * lock, so with the caller holding the WRITE lock, no load can do either before the CLEANING record is in the
     * journal and the layout is installed.
     *
     * <p>If the record cannot be journaled, which short of a programming error happens only while this FE is giving up
     * leadership (a failed commit on a serving leader exits the process), nothing has changed: the job is still
     * RUNNING on the old layout, and whichever leader runs it next repeats the RUNNING step. The caller changes the
     * job only from installNewLayout, which runs once the record is durable.
     * The install cannot fail once the record is durable, because the caller checked it under the same lock: an
     * install stopping halfway would leave this FE's catalog different from the one every replay of the record builds,
     * and nothing would ever reconcile them.
     *
     * @param record the job's CLEANING record, from {@link #newCleaningRecord}
     */
    protected void journalCleaningThenInstall(TabletReshardJob record, Runnable installNewLayout) {
        record.stateStartedTimeMs = System.currentTimeMillis();
        GlobalStateMgr.getCurrentState().getEditLog().logUpdateTabletReshardJob(record, wal -> {
            // Set before the install, which stamps the visible version with it, as the replay of the record does.
            stateStartedTimeMs = record.stateStartedTimeMs;
            installNewLayout.run();
            jobState = JobState.CLEANING;
            layoutReady = true;
        });
        LOG.info("Tablet reshard job set job state. {}", this);
    }

    /**
     * A copy of the job as its CLEANING record, for {@link #journalCleaningThenInstall}. The copy carries every new
     * tablet, so the caller takes it before the table lock it journals under, and adds under that lock only what is
     * decided there.
     */
    protected TabletReshardJob newCleaningRecord() {
        TabletReshardJob record = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(this), getClass());
        record.jobState = JobState.CLEANING;
        return record;
    }

    private void publishFinalState(JobState desiredState) {
        if (isDone()) {
            return;
        }
        EditLog editLog = GlobalStateMgr.getCurrentState().getEditLog();
        try (EditLog.WalScope ignored = editLog.openWalScope()) {
            // Use the existing type adapter without ever exposing an uncommitted terminal enum.
            TabletReshardJob snapshot = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(this), getClass());
            snapshot.jobState = desiredState;
            snapshot.finishedTimeMs = System.currentTimeMillis();
            snapshot.stateStartedTimeMs = snapshot.finishedTimeMs;
            editLog.logUpdateTabletReshardJob(snapshot, wal ->
                    ReshardTableFinalizer.withTableWrite(getDbId(), getTableId(), table -> {
                        if (isDone()) {
                            return;
                        }
                        if (desiredState == JobState.FINISHED && table != null) {
                            applyFinishedLocked(table);
                        }
                        finishedTimeMs = snapshot.finishedTimeMs;
                        stateStartedTimeMs = snapshot.stateStartedTimeMs;
                        jobState = desiredState;
                        GlobalStateMgr.getCurrentState().getTabletReshardJobMgr()
                                .refreshTableStateLocked(table, jobId);
                        recordTerminalMetrics(desiredState);
                    }));
        }
        LOG.info("Tablet reshard job set job state. {}", this);
    }

    /**
     * Applies, on the leader, what the FINISHED record changes in the catalog beyond the job itself. Runs under the
     * table WRITE lock once the record is durable, so nothing it changes can be seen before the record that makes
     * every replaying FE change it too.
     */
    protected void applyFinishedLocked(OlapTable table) {
    }

    private void recordTerminalMetrics(JobState state) {
        if (!MetricRepo.hasInit) {
            return;
        }
        if (state == JobState.FINISHED) {
            if (jobType == JobType.SPLIT_TABLET) {
                MetricRepo.COUNTER_TABLET_RESHARD_SPLIT_JOB_FINISHED.increase(1L);
            } else if (jobType == JobType.MERGE_TABLET) {
                MetricRepo.COUNTER_TABLET_RESHARD_MERGE_JOB_FINISHED.increase(1L);
            }
            MetricRepo.HISTO_TABLET_RESHARD_JOB_DURATION.update(finishedTimeMs - createdTimeMs);
        } else if (jobType == JobType.SPLIT_TABLET) {
            MetricRepo.COUNTER_TABLET_RESHARD_SPLIT_JOB_ABORTED.increase(1L);
        } else if (jobType == JobType.MERGE_TABLET) {
            MetricRepo.COUNTER_TABLET_RESHARD_MERGE_JOB_ABORTED.increase(1L);
        }
    }

    public long getCreatedTimeMs() {
        return createdTimeMs;
    }

    public long getFinishedTimeMs() {
        return finishedTimeMs;
    }

    // A done job is also kept while vacuum may still have to wait for it (see TabletReshardJobMgr#getVacuumHoldVersion)
    public boolean isExpired() {
        long keepMs = Math.max(Config.tablet_reshard_history_job_keep_max_ms,
                Math.max(Config.lake_autovacuum_grace_period_minutes * 60 * 1000L,
                        Config.lake_fullvacuum_meta_expired_seconds * 1000L));
        return isDone() && (System.currentTimeMillis() - finishedTimeMs) > keepMs;
    }

    public boolean isDone() {
        return jobState.isFinalState();
    }

    public boolean isAborted() {
        return jobState == JobState.ABORTED;
    }

    protected boolean abort(String reason) {
        if (!canAbort()) {
            LOG.warn("Tablet reshard job cannot abort. {}", this);
            return false;
        }

        errorMessage = reason;
        setJobState(JobState.ABORTING);
        return true;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    /**
     * Polls the PENDING step's StarOS shard creation, submitting it to the lake alter publish pool when none is in
     * flight. Returns true once the shards exist; until then the job stays PENDING and the next round polls again.
     *
     * <p>The request belongs to the leader session it was submitted under. Once that session ends, its outcome is
     * dropped unread (the request is not cancelled; a worker still running starts no further (partition, index)
     * batch, though a batch already started may finish, see {@link #checkShardCreationLease}), and a new request is
     * submitted only under a valid lease. A worker that stopped because its session ended never aborts the job: the
     * next round submits again.
     *
     * <p>A submission the pool rejects is retried no sooner than {@link #SHARD_CREATION_RESUBMIT_DELAY_MS} later,
     * and the job is not aborted. A failed creation is rethrown here, on the scheduler thread, so {@code run()}
     * aborts the still-PENDING job exactly as it did when the scheduler thread made the call itself.
     *
     * @param createShards creates the new shards on StarOS under the given lease and returns how many it sent;
     *                     runs on a pool thread
     */
    protected boolean pollShardCreation(ToIntFunction<LeaderLease> createShards) {
        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        if (createShardsFuture != null) {
            // isDone() is read before the lease is checked, so a request is consumed only if its session was still
            // current after it finished: a worker that stopped on seeing its session end is never taken for one
            // that ran under a valid lease.
            boolean done = createShardsFuture.isDone();
            if (!globalStateMgr.isLeaderLeaseValid(createShardsLease)) {
                LOG.info("Dropped the shard creation of tablet reshard job {} submitted under {}: "
                        + "that leader session has ended", jobId, createShardsLease);
                createShardsFuture = null;
                createShardsLease = null;
            } else if (!done) {
                return false;
            }
        }
        if (createShardsFuture == null) {
            if (createShardsRejectedNanos != null && nowNanos() - createShardsRejectedNanos
                    < TimeUnit.MILLISECONDS.toNanos(SHARD_CREATION_RESUBMIT_DELAY_MS)) {
                return false;
            }
            LeaderLease lease = globalStateMgr.captureLeaderLease();
            if (!globalStateMgr.isLeaderLeaseValid(lease)) {
                return false;
            }
            ThreadPoolExecutor executor = globalStateMgr.getLakeAlterPublishExecutor();
            long submittedMs = System.currentTimeMillis();
            try {
                createShardsFuture = executor.submit(() -> createShards.applyAsInt(lease));
            } catch (RejectedExecutionException e) {
                createShardsRejectedNanos = nowNanos();
                LOG.warn("Failed to submit the shard creation of tablet reshard job {}, retrying in {} ms: "
                                + "activeCount={}, poolSize={}, maximumPoolSize={}",
                        jobId, SHARD_CREATION_RESUBMIT_DELAY_MS, executor.getActiveCount(), executor.getPoolSize(),
                        executor.getMaximumPoolSize());
                return false;
            }
            createShardsRejectedNanos = null;
            createShardsLease = lease;
            createShardsSubmittedMs = submittedMs;
            // Also checked right after submitting, in the same order as above, so a request that has already
            // finished is consumed in this round.
            if (!createShardsFuture.isDone() || !globalStateMgr.isLeaderLeaseValid(lease)) {
                return false;
            }
        }
        int shardCount;
        try {
            shardCount = createShardsFuture.get();
        } catch (InterruptedException e) {
            // Not reachable once isDone() holds; keep the future for the next round.
            Thread.currentThread().interrupt();
            return false;
        } catch (ExecutionException e) {
            createShardsFuture = null;
            createShardsLease = null;
            Throwable cause = e.getCause();
            if (cause instanceof ShardCreationSessionEndedException) {
                // A worker stops this way only after its lease has ended, which the lease check above already
                // catches (isDone() is read before the lease), so this branch is defensive. If it is ever seen
                // under a valid lease, submit again on the next round; never abort for it.
                LOG.info("Shard creation of tablet reshard job {} stopped, submitting it again: {}",
                        jobId, cause.getMessage());
                return false;
            }
            if (cause instanceof RuntimeException runtimeException) {
                throw runtimeException;
            }
            if (cause instanceof Error error) {
                throw error;
            }
            throw new TabletReshardException("Failed to create new shards on StarOS: " + cause.getMessage(), cause);
        }
        createShardsFuture = null;
        createShardsLease = null;
        LOG.info("Created {} new shards on StarOS for tablet reshard job in {} ms. {}",
                shardCount, System.currentTimeMillis() - createShardsSubmittedMs, this);
        return true;
    }

    /**
     * Called by a shard creation worker before it starts each (partition, index) batch: once the leader session that
     * submitted it has ended, the worker starts no further batch. A batch already started may finish, including
     * StarOSAgent's transport retry of the same request.
     */
    static void checkShardCreationLease(LeaderLease lease) {
        if (!GlobalStateMgr.getCurrentState().isLeaderLeaseValid(lease)) {
            throw new ShardCreationSessionEndedException(
                    "Stopped creating new shards on StarOS: the leader session that started it has ended");
        }
    }

    // The monotonic clock the resubmit delay is measured on; a method so tests can drive it.
    long nowNanos() {
        return System.nanoTime();
    }

    // Resolves the job's table for shard creation. Unlike the jobs' getOlapTable(), never changes the job when the
    // table is gone: shard creation runs on a pool thread and may run after this FE lost and regained leadership and
    // after the job left PENDING.
    protected OlapTable findOlapTable() {
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(getDbId(), getTableId());
        if (table == null) {
            throw new TabletReshardException("Table not found. " + this);
        }
        return (OlapTable) table;
    }

    // Forgets the shard creation of a leader session that has ended: the request in flight, if any, is dropped (not
    // cancelled) and the next leader session submits its own.
    void resetShardCreation() {
        createShardsFuture = null;
        createShardsLease = null;
        createShardsSubmittedMs = 0;
        createShardsRejectedNanos = null;
    }

    public void run() {
        try {
            JobState prevState = null;
            do {
                prevState = jobState;
                switch (prevState) {
                    case PENDING:
                        runPendingJob();
                        break;
                    case PREPARING:
                        runPreparingJob();
                        break;
                    case RUNNING:
                        runRunningJob();
                        break;
                    case CLEANING:
                        runCleaningJob();
                        break;
                    case FINISHED:
                        runFinishedJob();
                        break;
                    case ABORTING:
                        runAbortingJob();
                        break;
                    case ABORTED:
                        runAbortedJob();
                        break;
                    default:
                        LOG.warn("Invalid state in tablet reshard job, try to abort. {}", this);
                        abort("Invalid state: " + jobState);
                        break;
                }
            } while (jobState != prevState);
        } catch (Exception e) {
            LOG.warn("Failed to run tablet reshard job, try to abort. {}. Exception: ",
                    this, e);
            abort(e.getMessage());
        }
    }

    public void replay() {
        try {
            switch (jobState) {
                case PENDING:
                    replayPendingJob();
                    break;
                case PREPARING:
                    replayPreparingJob();
                    break;
                case RUNNING:
                    replayRunningJob();
                    break;
                case CLEANING:
                    replayCleaningJob();
                    break;
                case FINISHED:
                    replayFinishedJob();
                    break;
                case ABORTING:
                    replayAbortingJob();
                    break;
                case ABORTED:
                    replayAbortedJob();
                    break;
                default:
                    LOG.warn("Invalid state in tablet reshard job. {}", this);
                    break;
            }
        } catch (Exception e) {
            LOG.warn("Caught exception when replay tablet reshard job. {}. ", this, e);
        }
    }

    public abstract long getParallelTablets();

    public abstract long getTableId();

    public abstract long getDbId();

    // 0 until the job has drawn its transaction id
    public abstract long getTransactionId();

    public abstract Map<Long, ReshardingPhysicalPartition> getReshardingPhysicalPartitions();

    // 0 until the CLEANING record installs the new layout; never reset afterwards, so a job that installed its layout
    // keeps a positive value whatever state it ends in
    public abstract long getEndTransactionId();

    protected abstract void initLocked(OlapTable table) throws StarRocksException;

    /*
     * Standalone initialization wrapper retained for focused callers. The manager invokes initLocked
     * under the same WRITE lock as conflict checking and provisional registration.
     */
    public abstract void init() throws StarRocksException;

    protected abstract void runPendingJob();

    protected abstract void runPreparingJob();

    protected abstract void runRunningJob();

    protected abstract void runCleaningJob();

    protected abstract void runFinishedJob();

    protected abstract void runAbortingJob();

    protected abstract void runAbortedJob();

    protected abstract boolean canAbort();

    protected abstract void replayPendingJob();

    protected abstract void replayPreparingJob();

    protected abstract void replayRunningJob();

    protected abstract void replayCleaningJob();

    protected abstract void replayFinishedJob();

    protected abstract void replayAbortingJob();

    protected abstract void replayAbortedJob();

    protected abstract void registerReshardingTabletsOnRestart();

    // Puts the job's new tablets into the tablet inverted index when the job reserves its version, or replays that record.
    protected abstract void addTabletsToInvertedIndex();

    // On image load only. Image load rebuilds the inverted index from the indexes installed on partitions, and the new index is
    // installed only at CLEANING. Without this, an FE started from an image of a PREPARING or RUNNING job installs it at CLEANING
    // with tablets that loads write into but commits cannot resolve. From CLEANING on, the rebuild covers the installed index.
    void addTabletsToInvertedIndexOnRestart() {
        if (jobState == JobState.PREPARING || jobState == JobState.RUNNING) {
            addTabletsToInvertedIndex();
        }
    }

    public abstract TTabletReshardJobsItem getInfo();

    /** Validates the source layout and reserves the aggregate table state under the caller's WRITE lock. */
    protected static void reserveTableForReshard(long dbId, OlapTable olapTable,
            Map<Long, ReshardingPhysicalPartition> reshardingPhysicalPartitions) throws StarRocksException {
        if (olapTable.getState() != OlapTable.OlapTableState.NORMAL
                && olapTable.getState() != OlapTable.OlapTableState.TABLET_RESHARD) {
            throw new TabletReshardException(
                    "Unexpected table state " + olapTable.getState() + " in table " + olapTable.getName());
        }
        checkReshardingIndexesStillLatest(dbId, olapTable, reshardingPhysicalPartitions);
        olapTable.setState(OlapTable.OlapTableState.TABLET_RESHARD);
    }

    private static void checkReshardingIndexesStillLatest(long dbId, OlapTable olapTable,
            Map<Long, ReshardingPhysicalPartition> reshardingPhysicalPartitions) throws StarRocksException {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        String dbName = db == null ? "" : db.getFullName();
        for (ReshardingPhysicalPartition reshardingPhysicalPartition : reshardingPhysicalPartitions.values()) {
            PhysicalPartition physicalPartition = olapTable
                    .getPhysicalPartition(reshardingPhysicalPartition.getPhysicalPartitionId());
            if (physicalPartition == null) {
                // Dropped in the same gap (DROP PARTITION / TRUNCATE are permitted alongside a reshard).
                // Every later step of the job already skips a partition that is missing, so this is not
                // a reason to reject the job.
                continue;
            }
            for (ReshardingMaterializedIndex reshardingIndex : reshardingPhysicalPartition
                    .getReshardingIndexes().values()) {
                // The new index the job will install carries the source index's meta id, so the meta id
                // is still available even when the source index itself is already gone.
                TabletReshardUtils.checkIndexStillLatest(physicalPartition,
                        reshardingIndex.getMaterializedIndexId(),
                        reshardingIndex.getMaterializedIndex().getMetaId(),
                        dbName, olapTable.getName());
            }
        }
    }

    /**
     * Checks, under the caller's table WRITE lock, what installing the replacement indexes requires, so that a layout
     * that cannot be installed is found before anything of it is journaled or changed: every partition still there is
     * at the version right below the job's, and every replacement index can be added to its partition.
     */
    protected static void checkNewIndexesInstallable(OlapTable olapTable,
            Map<Long, ReshardingPhysicalPartition> reshardingPhysicalPartitions) {
        for (ReshardingPhysicalPartition reshardingPhysicalPartition : reshardingPhysicalPartitions.values()) {
            PhysicalPartition physicalPartition = olapTable
                    .getPhysicalPartition(reshardingPhysicalPartition.getPhysicalPartitionId());
            if (physicalPartition == null) {
                continue;
            }
            long commitVersion = reshardingPhysicalPartition.getCommitVersion();
            Preconditions.checkState(commitVersion == physicalPartition.getVisibleVersion() + 1,
                    "partition: " + physicalPartition.getId() + ", commit version: " + commitVersion
                            + ", visible version: " + physicalPartition.getVisibleVersion());
            for (ReshardingMaterializedIndex reshardingIndex : reshardingPhysicalPartition
                    .getReshardingIndexes().values()) {
                MaterializedIndex newIndex = reshardingIndex.getMaterializedIndex();
                physicalPartition.checkMaterializedIndexAddable(newIndex,
                        newIndex.getMetaId() == olapTable.getBaseIndexMetaId());
            }
        }
    }

    /**
     * Shared reshard-cleanup step for split and merge: for every superseded (old) materialized index,
     * schedule its removal in the {@code CatalogRecycleBin} at index granularity, so an in-flight query
     * planned against it can keep reading until the retention (partition_recycle_retention_period_secs)
     * expires (issue #75993).
     *
     * <p>Crucially, the old index is <b>left installed</b> on its live partition; only a retention
     * record is parked. A split reuses the parent's shard group for the child, so the group is never
     * orphaned; keeping the old index installed is what protects its shards, because
     * {@code StarMgrMetaSyncer.syncTableMetaInternal} reaps a group's shards per-shard by subtracting
     * the tablets of every index still on the partition. New writes resolve through the writable APIs
     * and use only the child layout. Queries resolve through the queryable APIs: an ORDER BY != PK split
     * deliberately pins them to the old parent until UNSHARE finishes, while other reshard operations
     * switch immediately. On erase, the recycle bin detaches the old index and drops its tablets, and
     * {@code StarMgrMetaSyncer} then reclaims the now-unreferenced shards per-shard --
     * never a partition-directory delete, which for a split would destroy the live child tablets that
     * share the parent's object-storage directory.
     *
     * <p>Runs on both the leader (a merge from runCleaningJob, a split from applyFinishedLocked) and the replay
     * path (replayFinishedJob); it is deterministic (the index keeps its own id, no id allocation) and
     * {@code recycleMaterializedIndex} is idempotent, so a re-run is safe. The caller holds the table
     * WRITE lock and passes the locked table.
     */
    protected static void recycleOldMaterializedIndexes(long dbId, OlapTable olapTable,
            Map<Long, ReshardingPhysicalPartition> reshardingPhysicalPartitions) {
        for (ReshardingPhysicalPartition reshardingPhysicalPartition : reshardingPhysicalPartitions.values()) {
            long physicalPartitionId = reshardingPhysicalPartition.getPhysicalPartitionId();
            PhysicalPartition physicalPartition = olapTable.getPhysicalPartition(physicalPartitionId);
            if (physicalPartition == null) {
                continue;
            }
            for (ReshardingMaterializedIndex reshardingIndex : reshardingPhysicalPartition
                    .getReshardingIndexes().values()) {
                long oldIndexId = reshardingIndex.getMaterializedIndexId();
                // Idempotency guard: if the old index has already been erased (detached by a prior
                // retention cycle), there is nothing to schedule.
                if (physicalPartition.getIndex(oldIndexId) == null) {
                    continue;
                }
                GlobalStateMgr.getCurrentState().getRecycleBin().recycleMaterializedIndex(
                        new RecycleMaterializedIndexInfo(dbId, olapTable.getId(), physicalPartitionId, oldIndexId));
            }
        }
    }

    /**
     * Shared reshard-completion step for split and merge: drop the creation-time placement pin on
     * every new shard, so the background balancer can spread them right away. StarOS only drops the
     * pin on its own once the superseded (old / source) shards are reclaimed, which happens a
     * recycle-bin retention plus a {@code StarMgrMetaSyncer} cycle later -- and for the whole of
     * that window the new shards cannot be moved off the source worker at all.
     *
     * <p>Best-effort by design: a failure only degrades to that old behavior, so it must never
     * interrupt the job. The caller is the leader-only cleaning path; replay paths do not call this.
     */
    protected void clearPlacementPreference(
            Map<Long, ReshardingPhysicalPartition> reshardingPhysicalPartitions) {
        // Name the members of each preference group rather than just the new shards: StarOS needs to
        // know which preference is meant, since a new shard here becomes the pin target of the next
        // reshard on the same tablet. Every (superseded, new) combination of a resharding tablet is
        // exactly one preference, which reproduces what createShardsForSplit/ForMerge established --
        // a split pins each child to its one parent, a merge pins the one output to each source.
        List<List<Long>> preferenceMembers = new ArrayList<>();
        for (ReshardingPhysicalPartition partition : reshardingPhysicalPartitions.values()) {
            for (ReshardingMaterializedIndex index : partition.getReshardingIndexes().values()) {
                for (ReshardingTablet tablet : index.getReshardingTablets()) {
                    for (long oldTabletId : tablet.getOldTabletIds()) {
                        for (long newTabletId : tablet.getNewTabletIds()) {
                            preferenceMembers.add(List.of(oldTabletId, newTabletId));
                        }
                    }
                }
            }
        }
        if (preferenceMembers.isEmpty()) {
            return;
        }
        try {
            GlobalStateMgr.getCurrentState().getStarOSAgent().clearPlacementPreference(preferenceMembers);
        } catch (Exception e) {
            // Log the throwable, not just its message: this catch is broad enough to swallow a
            // programming error (an NPE would otherwise be recorded as a bare "null"), and the job
            // goes on to FINISHED either way, so the stack trace is the only trace left.
            LOG.warn("Failed to clear placement preference for reshard job {}", jobId, e);
        }
    }
}
