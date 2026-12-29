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

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.gson.annotations.SerializedName;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.SchemaInfo;
import com.starrocks.catalog.Tablet;
import com.starrocks.common.FeConstants;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.lake.TxnInfoHelper;
import com.starrocks.lake.Utils;
import com.starrocks.proto.TxnInfoPB;
import com.starrocks.proto.TxnTypePB;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LeaderLease;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.ast.IndexDef;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.SystemInfoService;
import com.starrocks.task.AgentBatchTask;
import com.starrocks.task.AgentTask;
import com.starrocks.task.AgentTaskExecutor;
import com.starrocks.task.AgentTaskQueue;
import com.starrocks.task.AlterReplicaTask;
import com.starrocks.thrift.TIndexType;
import com.starrocks.thrift.TTabletSchema;
import com.starrocks.thrift.TTaskType;
import com.starrocks.warehouse.Warehouse;
import com.starrocks.warehouse.cngroup.ComputeResource;
import com.starrocks.warehouse.cngroup.ComputeResourceProvider;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Base class for the lake-only ADD INDEX / DROP INDEX fast-path jobs.
 *
 * <p>These jobs skip shadow-index creation entirely: they dispatch an
 * {@link AlterReplicaTask} per live tablet carrying a fast-path flag
 * (only_add_index / only_drop_index) that BE's
 * {@code SchemaChangeHandler::do_process_add_index_only} /
 * {@code do_process_drop_index_only} consume. Once all replicas finish, the
 * job publishes a new tablet metadata version via the standard lake
 * publish path and flips the FE catalog state (index list + bloom-filter
 * column flags) in a single write lock.
 *
 * <p>Subclasses plug in two concrete pieces via the hook methods
 * {@link #populateAlterRequest(AlterReplicaTask, long, MaterializedIndexMeta, OlapTable)} and
 * {@link #applyCatalogMutation(OlapTable)}. Everything else — txn watershed,
 * replica task dispatch, timeout, publish, persist/replay — is shared.
 *
 * <p><b>Mixed-version invariant:</b> the dispatch shape uses
 * {@code base_tablet_id == new_tablet_id} together with new optional Thrift
 * flags {@code only_add_index} / {@code only_drop_index} that an old CN/BE
 * (one not carrying this fast-path) will silently ignore. Such a BE would
 * fall into the legacy rewrite path with {@code base==new} and end up
 * duplicating rowsets on the tablet. Nodes that handle the fast path say so
 * in their heartbeat ({@code TBackendInfo.support_lake_index_fast_path}):
 * SchemaChangeHandler takes the fast path only when every node of the
 * warehouse reports it (see {@link #computeNodesWithoutFastPath}). Dispatch
 * trusts the flag only once the node has answered a heartbeat of the current
 * leader: until then it waits, and after that it cancels the job rather than
 * send the request to a node that does not report the fast path. The task
 * report resends a lost task under the same rule ({@link #canSendFastPathRequest}),
 * and the job cancels when a node it sent tasks to stops reporting it.
 */
public abstract class LakeTableIndexFastPathJobBase extends AlterJobV2 {

    private static final Logger LOG = LogManager.getLogger(LakeTableIndexFastPathJobBase.class);

    /**
     * Txn id watershed used for {@code runWaitingTxnJob}: loads with a
     * smaller txn id must complete before the index change is visible.
     */
    @SerializedName(value = "watershedTxnId")
    protected long watershedTxnId = -1;

    /**
     * Tablet IDs grouped by physicalPartitionId. Populated at runPendingJob
     * and consumed at runRunningJob so the dispatch is driven by a stable
     * snapshot even if the table is concurrently modified.
     */
    @SerializedName(value = "partitionToTablets")
    protected Map<Long, List<Long>> partitionToTablets = new HashMap<>();

    /**
     * indexMetaId (materialized index) per tablet id. Needed when building
     * {@link AlterReplicaTask#alterLakeTablet(long, long, long, long, long,
     * long, long, long, long, long,
     * com.starrocks.thrift.TAlterTabletMaterializedColumnReq,
     * com.starrocks.thrift.TTabletSchema)}.
     */
    @SerializedName(value = "tabletToIndexMetaId")
    protected Map<Long, Long> tabletToIndexMetaId = new HashMap<>();

    /**
     * Commit version per physical partition; populated at the transition to
     * FINISHED_REWRITING and consumed by lakePublishVersion.
     */
    @SerializedName(value = "commitVersionMap")
    protected Map<Long, Long> commitVersionMap = new HashMap<>();

    /** Gtid of the versions the job publishes; 0 if they were reserved on an FE that drew none. */
    @SerializedName(value = "commitGtid")
    protected long commitGtid = 0;

    /**
     * The schemas this job retires from the catalog at its FINISHED flip: applyCatalogMutation stamps a
     * NEW schema id onto every affected index meta in place, so the previous id disappears from the
     * catalog. Journaled with the FINISHED entry and kept resolvable, so a load that was already bound
     * to one of them can still resolve its schema at publish time instead of failing forever. Released
     * once no transaction bound to them can still be running.
     */
    @SerializedName(value = "historySchema")
    protected OlapTableHistorySchema historySchema;

    /** AgentBatchTask holding all in-flight AlterReplicaTasks. */
    protected transient AgentBatchTask batchTask;

    // Versions this job pinned against vacuum (PhysicalPartition#setMinRetainVersion) for its dispatched tasks, by
    // physical partition id. Leader-session state, never persisted: released at FINISHED_REWRITING, on cancel and on
    // leader demotion. Holds the partition object so a pin can be released after its table left the catalog.
    private final transient Map<Long, RetainPin> retainPins = new ConcurrentHashMap<>();

    // Set once cancelImpl has accepted the cancel, before it removes the tasks from AgentTaskQueue. Volatile: finish
    // reports read it on FE request threads without the job's monitor (handleFinishReportOfRemovedTask).
    private transient volatile boolean cancelStarted = false;

    private record RetainPin(PhysicalPartition partition, long version) {
    }

    /**
     * The index metas whose schema id {@link #applyCatalogMutation} replaces. Empty by default; a
     * subclass that re-stamps schema ids overrides it with the metas it is about to bump.
     */
    protected Collection<Long> retiredIndexMetaIdsAtFlip() {
        return List.of();
    }

    @Override
    public Optional<OlapTableHistorySchema> getHistorySchema() {
        return Optional.ofNullable(historySchema);
    }

    @Override
    public boolean isExpire() {
        boolean expiredByTime = super.isExpire();
        boolean expiredByHistorySchema = expireHistorySchema(historySchema);
        return expiredByTime && expiredByHistorySchema;
    }

    protected LakeTableIndexFastPathJobBase(JobType type) {
        super(type);
    }

    @Override
    protected void resetTransientState() {
        // BOTH WAITING_TXN and RUNNING are in-memory only for this job family; PENDING is the
        // only durable predecessor (its same-state re-log carries the watershed and the
        // tablet snapshot, and the watershedTxnId != -1 guard makes the re-run idempotent).
        if (jobState == JobState.WAITING_TXN || jobState == JobState.RUNNING) {
            jobState = JobState.PENDING;
        }
        // runRunningJob dispatches ONLY behind a null guard - a stale batch would silently
        // suppress the re-send and wedge the job until timeout. Null the field so the re-run
        // re-dispatches. No AgentTaskQueue cleanup needed: the demotion drain
        // (abandonInFlightAgentTasks) already emptied the queue before this hook runs.
        batchTask = null;
        // The next leader dispatches again and pins the version it dispatches at; keep no stale pin here.
        releaseRetainPins();
        // A cancel that did not get into the journal leaves the job running here.
        cancelStarted = false;
    }

    protected LakeTableIndexFastPathJobBase(long jobId, JobType jobType, long dbId, long tableId, String tableName,
                                            long timeoutMs) {
        super(jobId, jobType, dbId, tableId, tableName, timeoutMs);
    }

    protected LakeTableIndexFastPathJobBase(LakeTableIndexFastPathJobBase other) {
        super(other);
        this.watershedTxnId = other.watershedTxnId;
        this.partitionToTablets = other.partitionToTablets == null ? null : new HashMap<>(other.partitionToTablets);
        this.tabletToIndexMetaId = other.tabletToIndexMetaId == null ? null : new HashMap<>(other.tabletToIndexMetaId);
        this.commitVersionMap = other.commitVersionMap == null ? null : new HashMap<>(other.commitVersionMap);
        this.commitGtid = other.commitGtid;
    }

    // ---------------------------------------------------------------------
    // Hooks for subclasses
    // ---------------------------------------------------------------------

    /**
     * Resolve the index payload every AlterReplicaTask of this dispatch carries, from the catalog-level definitions
     * the job persists and the table's current schema. Called once per dispatch, under the table lock, before any
     * {@link #populateAlterRequest}. The payload itself is never persisted: the journal and image only keep what
     * Gson can serialize, and a Thrift struct is not that, so an FE that loaded the job (a new leader, a restarted FE)
     * must rebuild it here exactly as the FE that created the job did. An FE from before this rebuild would send BE
     * empty requests for a job it took over, so the fast path is only chosen once every electable FE rebuilds
     * ({@link SchemaChangeIndexFastPathClassifier#electableFrontendsRebuildPayload}).
     *
     * @throws AlterCancelException when the definitions no longer resolve against the table, so the job is cancelled
     *                              instead of sending BE an empty or partial payload
     */
    protected abstract void prepareAlterRequests(OlapTable table) throws AlterCancelException;

    /**
     * Flag the task with the appropriate fast-path payload. Called once per
     * AlterReplicaTask before the task is added to the batch.
     */
    protected abstract void populateAlterRequest(AlterReplicaTask task, long indexMetaId,
                                                 MaterializedIndexMeta indexMeta, OlapTable table);

    /**
     * Mutate the FE catalog to reflect the applied index change. Runs
     * under the table write lock at the FINISHED_REWRITING transition.
     */
    protected abstract void applyCatalogMutation(OlapTable table);

    /**
     * Copy any subclass-specific fields into {@code copy}. Invoked from
     * {@link #copyForPersist()} after the base fields are copied.
     */
    protected abstract void copySubclassFields(LakeTableIndexFastPathJobBase copy);

    /**
     * The nodes of warehouse {@code warehouseId} that have not reported they
     * handle the fast path, including any that has not sent a heartbeat yet.
     * Every CN group of the warehouse counts: the job acquires one of them at
     * every scheduling round ({@link AlterJobV2#run}), so any of them may serve
     * its dispatch. The fast path may be chosen only when this is empty.
     */
    static List<Long> computeNodesWithoutFastPath(long warehouseId) {
        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        WarehouseManager warehouseMgr = globalStateMgr.getWarehouseMgr();
        ComputeResourceProvider resourceProvider = warehouseMgr.getComputeResourceProvider();
        SystemInfoService clusterInfo = globalStateMgr.getNodeMgr().getClusterInfo();
        List<Long> unsupported = new ArrayList<>();
        for (Long workerGroupId : warehouseMgr.getWarehouse(warehouseId).getWorkerGroupIds()) {
            ComputeResource cnGroup = resourceProvider.ofComputeResource(warehouseId, workerGroupId);
            for (Long nodeId : warehouseMgr.getAllComputeNodeIds(cnGroup)) {
                ComputeNode node = clusterInfo.getBackendOrComputeNode(nodeId);
                if (node == null || !node.isSupportLakeIndexFastPath()) {
                    unsupported.add(nodeId);
                }
            }
        }
        return unsupported;
    }

    /**
     * Whether a fast-path request may be sent to node {@code nodeId} now: this FE is the active leader, and the
     * node answered a heartbeat of this leader session after its last failed one, reporting the fast path. Used by
     * the task report's resend ({@link AlterReplicaTask#shouldResend}), the one send outside the job's dispatch.
     */
    public static boolean canSendFastPathRequest(long nodeId) {
        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        LeaderLease leaderLease = globalStateMgr.captureLeaderLease();
        if (!globalStateMgr.isLeaderLeaseValid(leaderLease)) {
            return false;
        }
        ComputeNode node = globalStateMgr.getNodeMgr().getClusterInfo().getBackendOrComputeNode(nodeId);
        return node != null && node.hasLakeIndexFastPathHeartbeat(leaderLease) && node.isSupportLakeIndexFastPath();
    }

    // ---------------------------------------------------------------------
    // AlterJobV2 lifecycle
    // ---------------------------------------------------------------------

    @Override
    protected void runPendingJob() throws AlterCancelException {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null) {
            throw new AlterCancelException("database does not exist, dbId: " + dbId);
        }

        Locker locker = new Locker();
        locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(tableId), LockType.READ);
        try {
            OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable(db.getId(), tableId);
            if (table == null) {
                throw new AlterCancelException("table does not exist, tableId: " + tableId);
            }
            // Collect every latest visible tablet under every physical partition.
            // Snapshot is immutable for the remainder of the job.
            partitionToTablets.clear();
            tabletToIndexMetaId.clear();
            for (PhysicalPartition pp : table.getAllPhysicalPartitions()) {
                List<Long> tabletIds = new ArrayList<>();
                for (MaterializedIndex idx : pp.getLatestMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE)) {
                    long indexMetaId = idx.getMetaId();
                    for (Tablet tablet : idx.getTablets()) {
                        tabletIds.add(tablet.getId());
                        tabletToIndexMetaId.put(tablet.getId(), indexMetaId);
                    }
                }
                if (!tabletIds.isEmpty()) {
                    partitionToTablets.put(pp.getId(), tabletIds);
                }
            }
        } finally {
            locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(tableId), LockType.READ);
        }

        // Allocate a watershed txn id so we only start dispatching after all
        // earlier in-flight loads against this table have finished. Reusing
        // the standard allocator keeps us consistent with
        // LakeTableAlterMetaJobBase's semantics.
        if (this.watershedTxnId == -1) {
            this.watershedTxnId = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                    .getTransactionIDGenerator().getNextTransactionId();
            persistStateChange(this, this.jobState);
        }
        this.jobState = JobState.WAITING_TXN;
        LOG.info("index fast-path job {} moved to WAITING_TXN, watershed={}", jobId, watershedTxnId);
    }

    @Override
    protected void onComputeResourceUnavailable() {
        LakeAlterWaitGuard.checkWithoutComputeResource(this);
        cancelIfTaskNodeDropped(batchTask);
    }

    @Override
    protected void runWaitingTxnJob() throws AlterCancelException {
        // Poll the txn manager: all txn ids <= watershed must be closed
        // before we flip tablet state. Same guarantee as
        // LakeTableSchemaChangeJob uses before dispatching tasks.
        boolean previousTxnsFinished;
        try {
            previousTxnsFinished = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                    .isPreviousTransactionsFinished(watershedTxnId, dbId, Lists.newArrayList(tableId));
        } catch (Exception e) {
            throw new AlterCancelException(e.getMessage());
        }
        if (!previousTxnsFinished) {
            LakeAlterWaitGuard.cancelIfCommitsRejected(this, watershedTxnId);
            return;
        }
        this.jobState = JobState.RUNNING;
        LOG.info("index fast-path job {} moved to RUNNING", jobId);
    }

    @Override
    protected void runRunningJob() throws AlterCancelException {
        if (batchTask == null) {
            batchTask = dispatchAllTasks();
            if (batchTask == null) {
                // A serving node has not answered a heartbeat of this leader since this FE became leader or since
                // its last failed heartbeat (see buildAllTasks). Dispatch on a later round; the job timeout still
                // bounds the wait.
                return;
            }
        }
        if (!batchTask.isFinished()) {
            // Cancel promptly when BE reports a permanent failure for any
            // sub-task: waiting for batchTask.isFinished() would otherwise
            // hold the table in RUNNING until the global alter timeout.
            // Mirrors LakeTableSchemaChangeJob's cancel-after-three-retries
            // policy.
            List<AgentTask> unfinished = batchTask.getUnfinishedTasks(2000);
            AgentTask failed = unfinished.stream()
                    .filter(t -> t.isFailed() || t.getFailedTimes() >= 3)
                    .findAny()
                    .orElse(null);
            if (failed != null) {
                throw new AlterCancelException(
                        "fast-path index alter task failed after retries: " + failed.getErrorMsg());
            }
            checkTaskNodesNotDropped(batchTask);
            checkDispatchedNodesKeepFastPath();
            if (isTimeout()) {
                throw new AlterCancelException("alter timeout after "
                        + timeoutMs + " ms, still " + batchTask.getTaskNum() + " task(s) in flight");
            }
            return;
        }
        // All tasks finished. Check for failures.
        if (batchTask.getFinishedTaskNum() != batchTask.getTaskNum()) {
            throw new AlterCancelException(
                    "some tablets failed the fast-path index alter; see BE logs for details");
        }
        // Compute commit versions for every physical partition; persist the
        // state transition so replay picks up after a crash.
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null) {
            throw new AlterCancelException("database does not exist, dbId: " + dbId);
        }
        Locker locker = new Locker();
        locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(tableId), LockType.WRITE);
        try {
            OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable(db.getId(), tableId);
            if (table == null) {
                throw new AlterCancelException("table does not exist, tableId: " + tableId);
            }
            // Same lock as the version reservation, so the gtid falls between those of commits before and after.
            commitGtid = GlobalStateMgr.getCurrentState().getGtidGenerator().nextGtid();
            commitVersionMap.clear();
            for (Long ppId : partitionToTablets.keySet()) {
                PhysicalPartition pp = table.getPhysicalPartition(ppId);
                Preconditions.checkNotNull(pp, ppId);
                long commitVersion = pp.getNextVersion();
                commitVersionMap.put(ppId, commitVersion);
            }
            // The tasks are done; the publish reads only the visible version, which vacuum always keeps.
            releaseRetainPins();
            this.finishedTimeMs = System.currentTimeMillis();
            persistStateChange(this, JobState.FINISHED_REWRITING, () -> updateNextVersion(table));
        } finally {
            locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(tableId), LockType.WRITE);
        }
    }

    @Override
    protected void runFinishedRewritingJob() throws AlterCancelException {
        // Publish the new tablet metadata version per partition (lake
        // semantics) then mutate the FE catalog.
        // If the table or database has been dropped, readyToPublishVersion()
        // throws AlterCancelException and the job is cancelled.
        if (!readyToPublishVersion()) {
            return;
        }
        if (!publishVersion()) {
            // publishVersion() returns false while the async task hasn't
            // completed yet; come back on the next scheduler tick.
            if (isTimeout()) {
                throw new AlterCancelException("publish timeout after " + timeoutMs + " ms");
            }
            return;
        }
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null) {
            throw new AlterCancelException("database does not exist, dbId: " + dbId);
        }
        Locker locker = new Locker();
        locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(tableId), LockType.WRITE);
        try {
            OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable(db.getId(), tableId);
            if (table == null) {
                throw new AlterCancelException("table does not exist, tableId: " + tableId);
            }
            // Advance each partition's visibleVersion to the commit version
            // that publishVersion() just committed. Without this, a subsequent
            // alter on the same table captures a stale visibleVersion when
            // building its AlterReplicaTask, sends it as request.alter_version
            // to BE, and when BE falls back to the legacy schema-change path
            // (e.g. on a checksum retry) its op_schema_change carries that
            // stale alter_version — the publish-time replay loop in
            // lake/transactions.cpp then tries to read a now-vacuumed
            // {tablet}_{v}.vlog and fails with 404. LakeTableSchemaChangeJob
            // does this setVisibleVersion update for the same reason.
            // readyToPublishVersion() saw commitVersion - 1 visible and no
            // other transaction holds commitVersion, so advance from there
            // only. A partition already at or past commitVersion was advanced
            // by an earlier attempt of this step and must not move back.
            this.finishedTimeMs = System.currentTimeMillis();
            for (Map.Entry<Long, Long> e : commitVersionMap.entrySet()) {
                PhysicalPartition pp = table.getPhysicalPartition(e.getKey());
                if (pp != null && pp.getVisibleVersion() == e.getValue() - 1) {
                    pp.setVisibleVersion(e.getValue(), finishedTimeMs);
                }
            }
            // Snapshot the schemas applyCatalogMutation is about to retire, BEFORE it re-stamps the
            // index metas and before persistStateChange copies the job for the journal. Rebuilt on
            // every attempt rather than reused: the threshold must be allocated under the same WRITE
            // lock as the flip it guards, so a stale one from an earlier attempt cannot leave a newer
            // bound transaction above it.
            Collection<Long> retiredIndexMetaIds = retiredIndexMetaIdsAtFlip();
            if (!retiredIndexMetaIds.isEmpty()) {
                this.historySchema = buildHistorySchema(table, retiredIndexMetaIds);
            }
            applyCatalogMutation(table);
            table.setState(OlapTable.OlapTableState.NORMAL);
            persistStateChange(this, JobState.FINISHED);
            LOG.info("index fast-path job {} finished", jobId);
        } finally {
            locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(tableId), LockType.WRITE);
        }
    }

    /**
     * Ready once every partition has made the version just below its commit version visible. The watershed only
     * covers loads that began before the job, so a later load can commit while the tablets are being altered and
     * take a version below the commit version reserved at FINISHED_REWRITING. A transaction finishes only while
     * its version is the partition's next one: publishing before that load is visible and then making the commit
     * version visible would leave the load, and every later transaction on the table, COMMITTED forever. Same
     * check as {@link LakeTableSchemaChangeJob#readyToPublishVersion}.
     *
     * <p>Throws AlterCancelException iff the database or the table has been dropped.
     */
    private boolean readyToPublishVersion() throws AlterCancelException {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null) {
            throw new AlterCancelException("database does not exist, dbId: " + dbId);
        }
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(db.getId(), tableId);
        if (table == null) {
            throw new AlterCancelException("table does not exist, tableId: " + tableId);
        }
        Locker locker = new Locker();
        locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(tableId), LockType.READ);
        try {
            for (Map.Entry<Long, Long> e : commitVersionMap.entrySet()) {
                PhysicalPartition pp = table.getPhysicalPartition(e.getKey());
                // At or past commitVersion - 1 is ready: an earlier attempt of
                // the finish step may already have made commitVersion visible.
                if (pp != null && pp.getVisibleVersion() < e.getValue() - 1) {
                    return false;
                }
            }
        } finally {
            locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(tableId), LockType.READ);
        }
        return true;
    }

    @Override
    protected boolean lakePublishVersion() {
        try {
            Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
            if (db == null) {
                return false;
            }
            OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable(db.getId(), tableId);
            if (table == null) {
                return false;
            }
            // Publish each physical partition at its commit version. Utils
            // publishVersion handles the per-tablet PublishVersionTask fan-out
            // and collects results; a single boolean return drives the
            // AlterJobV2 state machine.
            TxnInfoPB txnInfo = TxnInfoHelper.forJobPublish(watershedTxnId, TxnTypePB.TXN_NORMAL,
                    System.currentTimeMillis(), commitGtid);
            // A file-bundling table stores each version's tablet metadata in a
            // single bundle file ({0}_{version}.meta) written by the aggregate
            // publish path -- exactly like loads and metadata-alter jobs. The
            // metadata vacuum for such a table only reclaims bundle-named files,
            // so this fast path must publish the same way; publishing per-tablet
            // ({tablet}_{version}.meta) instead leaves metadata the bundling
            // vacuum never cleans up. Keyed on the table's current format,
            // matching this class's cancel path (lakePublishVersionWithSkip).
            boolean useAggregatePublish = table.isFileBundling();
            for (Map.Entry<Long, Long> e : commitVersionMap.entrySet()) {
                PhysicalPartition pp = table.getPhysicalPartition(e.getKey());
                if (pp == null) {
                    LOG.warn("partition {} disappeared during publish; job {}", e.getKey(), jobId);
                    return false;
                }
                long commitVersion = e.getValue();
                // A retry lets the tablets an earlier attempt already published answer from storage.
                boolean isRetryPublish = getAndMarkLakePublishSent(e.getKey());
                // Task dispatch and publish both iterate every latest visible
                // logical index, so base + rollup + sync-MV tablets advance
                // together without republishing retained physical generations.
                // For a file-bundling table all latest index tablets in the
                // partition must land in ONE aggregate publish: BE
                // truncate-overwrites the bundle, so a per-index aggregate call
                // would drop earlier indexes' tablets.
                List<Tablet> tablets = new ArrayList<>();
                for (MaterializedIndex idx : pp.getLatestMaterializedIndices(
                        MaterializedIndex.IndexExtState.VISIBLE)) {
                    if (useAggregatePublish) {
                        tablets.addAll(idx.getTablets());
                    } else {
                        Utils.publishVersion(idx.getTablets(), txnInfo, commitVersion - 1,
                                commitVersion, computeResource, false, isRetryPublish);
                    }
                }
                if (useAggregatePublish) {
                    Utils.publishVersion(tablets, txnInfo, commitVersion - 1,
                            commitVersion, computeResource, true, isRetryPublish);
                }
            }
            return true;
        } catch (Exception e) {
            LOG.warn("publish failed for index fast-path job {}: {}", jobId, e.getMessage(), e);
            return false;
        }
    }

    @Override
    protected boolean cancelImpl(String errMsg) {
        return cancelImpl(errMsg, false);
    }

    @Override
    protected boolean cancelImpl(String errMsg, boolean force) {
        if (jobState.isFinalState()) {
            return false;
        }

        // A job sitting in FINISHED_REWRITING has already reserved a commit
        // version V per partition and bumped nextVersion to V+1 (see
        // updateNextVersion at the FINISHED_REWRITING transition), but has NOT
        // yet published V to BE. Cancelling here without healing the version
        // chain leaves a hole at V: the table flips back to NORMAL, the next
        // load commits at V+1, its publish base is V, and BE can never
        // materialize tablet_metadata_<V> for the discarded alter — so
        // subsequent loads hang on publish forever. Mirror the sibling lake
        // alter jobs (LakeTableAlterMetaJobBase, LakeTableSchemaChangeJob):
        //   - a non-force cancel in FINISHED_REWRITING is REFUSED; the operator
        //     must opt in via ADMIN SKIP COMMITTED TRANSACTION (force=true);
        //   - a force cancel performs a no-op publish that writes V (V-1
        //     content tagged as V) on BE, then advances FE's VisibleVersion to
        //     V before releasing the table back to NORMAL.
        // commitVersionMap is populated at the RUNNING -> FINISHED_REWRITING
        // transition, so a live FINISHED_REWRITING job always has it. Guard
        // defensively anyway: a job deserialized via the copy ctor / replay may
        // carry a null (or empty) map, and with no reserved version there is no
        // version-chain hole to heal — so skip the special handling entirely
        // (refuse nothing, publish nothing) rather than NPE in
        // lakePublishVersionWithSkip's commitVersionMap.keySet().
        boolean hasReservedVersion = commitVersionMap != null && !commitVersionMap.isEmpty();
        boolean tableStillExists = tableExists();
        if (jobState == JobState.FINISHED_REWRITING && tableStillExists && hasReservedVersion && !force) {
            return false;
        }

        boolean advanceVersionForForce =
                force && jobState == JobState.FINISHED_REWRITING && tableStillExists && hasReservedVersion;
        if (advanceVersionForForce) {
            // Refuse (operator retries) while an earlier load is not yet visible:
            // see AlterJobV2#readyToForceSkipPublish.
            if (!readyToForceSkipPublish(commitVersionMap)) {
                return false;
            }
            markLakeNoOpPublishSent();
            if (!lakePublishVersionWithSkip(errMsg)) {
                // The no-op publish RPC failed; leave the job in
                // FINISHED_REWRITING so the operator can retry
                // CANCEL ALTER ... FORCE once whatever made the RPC fail
                // (network, BE down, ...) is resolved.
                return false;
            }
            // Mark force-skipped ONLY now that the no-op publish has actually
            // advanced the partition version on BE. Set BEFORE the
            // persistStateChange below so copyForPersist snapshots it into the
            // edit log and replay re-applies the matching VisibleVersion bump.
            // A force-cancel that never reached FINISHED_REWRITING does not get
            // here, so the marker stays false and replay won't bump versions.
            forceSkippedAtCommitted = true;
        }

        // From here on a report that finds its task removed waits for this cancel to finish
        // (handleFinishReportOfRemovedTask).
        cancelStarted = true;
        try {
            if (batchTask != null) {
                for (AgentTask task : batchTask.getAllTasks()) {
                    AgentTaskQueue.removeTask(task.getBackendId(), TTaskType.ALTER, task.getSignature());
                }
            }
            this.errMsg = errMsg == null ? "" : errMsg;
            this.finishedTimeMs = System.currentTimeMillis();
            // Reset table state so subsequent alters are not blocked, and — for a
            // force-cancel out of FINISHED_REWRITING — advance VisibleVersion to
            // match the no-op publish. Both mutations are journaled atomically with
            // the CANCELLED state (inside persistStateChange) so a replayed FE
            // reproduces them identically via the CANCELLED replay branch.
            Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
            if (db != null) {
                Locker locker = new Locker();
                locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(tableId), LockType.WRITE);
                try {
                    OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                            .getTable(db.getId(), tableId);
                    // Release before the table goes back to NORMAL: from then on compaction may pin these partitions.
                    releaseRetainPins();
                    persistStateChange(this, JobState.CANCELLED, () -> {
                        if (table != null) {
                            if (advanceVersionForForce) {
                                advanceVisibleVersionForForceSkip(table, commitVersionMap);
                            }
                            if (table.getState() == OlapTable.OlapTableState.SCHEMA_CHANGE) {
                                table.setState(OlapTable.OlapTableState.NORMAL);
                                GlobalStateMgr.getCurrentState().getCompactionMgr().resumeCompactionAfterAlter(dbId, table);
                            }
                        }
                    });
                } finally {
                    locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(tableId), LockType.WRITE);
                }
            } else {
                releaseRetainPins();
                persistStateChange(this, JobState.CANCELLED);
            }
        } catch (RuntimeException | Error e) {
            // The cancel did not happen and the job goes on: reports of its tasks need not wait for its monitor.
            cancelStarted = false;
            throw e;
        }
        // CANCELLED is in the journal now, so no leader will publish this txn. A task still running or queued on a
        // node writes its txn log after this abort looked for it; its finish report aborts that tablet again
        // (handleFinishReportOfRemovedTask).
        if (txnAbortAllowed()) {
            abortTxnOnTablets(allTabletIds(), dispatchedNodeOfTablet());
        }
        LOG.info("index fast-path job {} cancelled (force={}): {}", jobId, force, errMsg);
        return true;
    }

    /**
     * Handles the finish report that node {@code backendId} sent for one of this job's AlterReplicaTasks after the task
     * left AgentTaskQueue. A cancel removes every task from the queue, but a node may still be running or queueing
     * some of them: such a node writes the task's txn log and files after the abort sent at the cancel looked for
     * them, so the report is when they can be reclaimed. The abort goes to the node that sent the report, which needs
     * no lookup and has just shown it is up, whatever its heartbeat state says. If that node has been dropped, the
     * abort goes to the node the tablet is assigned to now.
     */
    public void handleFinishReportOfRemovedTask(long tabletId, long backendId) {
        // Most of these reports belong to a job that is not cancelled: after a leader change, every task the previous
        // leader sent reports to a job that no longer has it queued. Return for them without the monitor, which run()
        // holds through a whole dispatch. A cancel on this FE sets the volatile cancelStarted before it removes the
        // tasks, so a report of a task it removed waits for it to finish; a job loaded already cancelled reads
        // CANCELLED from jobState.
        if (!cancelStarted && jobState != JobState.CANCELLED) {
            return;
        }
        TxnInfoPB txnInfo;
        // Decide under the monitor that run() and cancel() hold while they write the state the decision reads.
        synchronized (this) {
            if (!txnAbortAllowed()) {
                return;
            }
            txnInfo = abortTxnInfo();
        }
        try {
            ComputeNode node = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo()
                    .getBackendOrComputeNode(backendId);
            if (node == null) {
                LOG.info("index fast-path job {} aborts txn {} on tablet {} reported by a dropped node", jobId,
                        watershedTxnId, tabletId);
                Utils.abortTxnWithCleanup(List.of(tabletId), Map.of(), txnInfo, computeResource);
                return;
            }
            LOG.info("index fast-path job {} aborts txn {} on tablet {} reported by node {}", jobId, watershedTxnId,
                    tabletId, backendId);
            Utils.sendAbortTxnWithCleanup(node, List.of(tabletId), txnInfo);
        } catch (Exception e) {
            LOG.warn("index fast-path job {} fails to abort txn {} on tablet {}", jobId, watershedTxnId, tabletId, e);
        }
    }

    /**
     * Whether this job's txn may be aborted with cleanup, which deletes the txn log the tablet's AlterReplicaTask
     * wrote under {@link #watershedTxnId} and the files it references, the .idx files of an ADD INDEX, which nothing
     * else reclaims once the job is cancelled. Only for a cancelled job that never reserved its commit versions: a
     * publish is sent only after they are reserved at the RUNNING -> FINISHED_REWRITING transition, and a job forced
     * out of FINISHED_REWRITING may already have published on some tablets, whose files the cleanup would delete
     * from under the published metadata.
     */
    private boolean txnAbortAllowed() {
        boolean hasReservedVersion = commitVersionMap != null && !commitVersionMap.isEmpty();
        return jobState == JobState.CANCELLED && !hasReservedVersion && watershedTxnId != -1;
    }

    /** The txn info this job's publish sends, so BE reads the same txn log a publish would. */
    private TxnInfoPB abortTxnInfo() {
        return TxnInfoHelper.forJobPublish(watershedTxnId, TxnTypePB.TXN_NORMAL, System.currentTimeMillis(),
                commitGtid);
    }

    /**
     * Aborts this job's txn on {@code tabletIds}, once {@link #txnAbortAllowed()} holds. {@code nodeOfTablet} names
     * the node already known to have handled a tablet, so it needs no lookup.
     */
    private void abortTxnOnTablets(Collection<Long> tabletIds, Map<Long, Long> nodeOfTablet) {
        if (tabletIds.isEmpty()) {
            return;
        }
        LOG.info("index fast-path job {} aborts txn {} on {} tablet(s)", jobId, watershedTxnId, tabletIds.size());
        try {
            Utils.abortTxnWithCleanup(tabletIds, nodeOfTablet, abortTxnInfo(), computeResource);
        } catch (Exception e) {
            // Best effort: the cancel is already in the journal, and what is not deleted stays as before this cleanup.
            LOG.warn("index fast-path job {} fails to abort txn {}", jobId, watershedTxnId, e);
        }
    }

    private List<Long> allTabletIds() {
        List<Long> tabletIds = new ArrayList<>();
        if (partitionToTablets != null) {
            partitionToTablets.values().forEach(tabletIds::addAll);
        }
        return tabletIds;
    }

    /** The node each task of this leader's dispatch went to, by tablet; empty when this leader dispatched none. */
    private Map<Long, Long> dispatchedNodeOfTablet() {
        Map<Long, Long> nodeOfTablet = new HashMap<>();
        if (batchTask != null) {
            for (AgentTask task : batchTask.getAllTasks()) {
                nodeOfTablet.put(task.getTabletId(), task.getBackendId());
            }
        }
        return nodeOfTablet;
    }

    /** True iff this job's database and table both still exist in the catalog. */
    private boolean tableExists() {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null) {
            return false;
        }
        return GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tableId) != null;
    }

    /**
     * No-op publish for the CANCEL ALTER TABLE ... FORCE escape hatch. Sends a
     * publish_version RPC with {@code TxnInfoPB.no_op_publish=true} at the
     * alter's reserved commitVersion for every latest logical index tablet in
     * {@code commitVersionMap}. BE short-circuits the txn-log apply path and
     * writes V-1 content tagged as version V, so the partition version chain
     * advances past the cancelled alter without including any of its changes.
     *
     * <p>The index fast path has no shadow tablets and no rowsets to roll back,
     * so it publishes its own dirty (visible) indices directly. Dispatch is
     * keyed on the table's CURRENT file-bundling format (read fresh here, NOT a
     * cached field) so V is written in the format subsequent loads expect —
     * mirroring {@link LakeTableAlterMetaJobBase#lakePublishVersionWithSkip} and
     * {@link LakeTableSchemaChangeJob#lakePublishVersionWithSkip}.
     *
     * <p>Returns false if any RPC fails or throws; the caller then leaves the
     * job at FINISHED_REWRITING so the operator can retry CANCEL ... FORCE.
     */
    protected boolean lakePublishVersionWithSkip(String reason) {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null) {
            // db gone: nothing to advance.
            return true;
        }
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(db.getId(), tableId);
        if (table == null) {
            // table gone: nothing to advance.
            return true;
        }
        boolean useAggregatePublish = table.isFileBundling();
        Map<Long, List<Tablet>> tabletsByPartition = new HashMap<>();
        Locker locker = new Locker();
        locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(tableId), LockType.READ);
        try {
            for (Long ppId : commitVersionMap.keySet()) {
                PhysicalPartition pp = table.getPhysicalPartition(ppId);
                if (pp == null) {
                    // partition gone (concurrent drop); nothing to advance, skip.
                    continue;
                }
                List<Tablet> tablets = new ArrayList<>();
                for (MaterializedIndex idx : pp.getLatestMaterializedIndices(
                        MaterializedIndex.IndexExtState.VISIBLE)) {
                    tablets.addAll(idx.getTablets());
                }
                tabletsByPartition.put(ppId, tablets);
            }
        } finally {
            locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(tableId), LockType.READ);
        }
        return Utils.noOpPublishForForceSkip(jobId, reason, watershedTxnId, commitGtid,
                commitVersionMap, tabletsByPartition, computeResource, useAggregatePublish);
    }

    @Override
    protected void getInfo(List<List<Comparable>> infos) {
        // Column layout must match SchemaChangeProcDir.TITLE_NAMES. There is
        // no shadow index in this fast path, so IndexId / OriginIndexId are
        // emitted as -1 and the schema-version placeholder is "0:0".
        List<Comparable> info = Lists.newArrayList();
        info.add(jobId);
        info.add(tableName);
        info.add(TimeUtils.longToTimeString(createTimeMs));
        info.add(TimeUtils.longToTimeString(finishedTimeMs));
        info.add(""); // IndexName
        info.add(-1L); // IndexId (no shadow index)
        info.add(-1L); // OriginIndexId
        info.add("0:0"); // SchemaVersion
        info.add(watershedTxnId);
        info.add(jobState.name());
        info.add(errMsg);
        info.add(FeConstants.NULL_STRING); // Progress
        info.add(timeoutMs / 1000);
        if (RunMode.getCurrentRunMode() == RunMode.SHARED_DATA) {
            Warehouse warehouse = GlobalStateMgr.getCurrentState().getWarehouseMgr()
                    .getWarehouseAllowNull(warehouseId);
            info.add(warehouse == null ? "null" : warehouse.getName());
        }
        infos.add(info);
    }

    @Override
    public Optional<Long> getTransactionId() {
        return watershedTxnId == -1 ? Optional.empty() : Optional.of(watershedTxnId);
    }

    /**
     * Drops the per-tablet data of a done job, which stays in memory only for SHOW ALTER. getInfo reads none of it.
     * The maps are replaced, not cleared: copyForPersist and replay share them with the journal entry. The task
     * batch is read only while the job runs or is cancelled, so it goes back to null as on a new job.
     */
    @Override
    public void pruneMeta() {
        partitionToTablets = new HashMap<>();
        tabletToIndexMetaId = new HashMap<>();
        batchTask = null;
    }

    /**
     * The lake ADD/DROP INDEX fast path is safe against concurrent partition creation:
     * runPendingJob snapshots the owned partition/tablet set for task dispatch, and the
     * FINISHED_REWRITING transition derives {@link #commitVersionMap} from those partition IDs.
     * Normal and force publish resolve the latest logical indexes only inside that fixed partition
     * set. No table-level shadow metadata is registered before FINISHED, and the catalog flip at
     * FINISHED is an idempotent table-level change. A partition created after the snapshot is
     * therefore outside the job's task, version, publish, and cancellation scope.
     */
    @Override
    public boolean allowConcurrentPartitionCreation() {
        return true;
    }

    @Override
    public void replay(AlterJobV2 replayedJob) {
        LakeTableIndexFastPathJobBase other = (LakeTableIndexFastPathJobBase) replayedJob;
        this.jobState = other.jobState;
        this.watershedTxnId = other.watershedTxnId;
        this.partitionToTablets = other.partitionToTablets;
        this.tabletToIndexMetaId = other.tabletToIndexMetaId;
        this.commitVersionMap = other.commitVersionMap;
        this.commitGtid = other.commitGtid;
        this.errMsg = other.errMsg;
        this.finishedTimeMs = other.finishedTimeMs;
        // FORCE-cancel audit marker. Must be copied here so the CANCELLED branch
        // below (which reads this.forceSkippedAtCommitted) sees the persisted
        // value when replaying onto an in-memory job loaded from a pre-cancel
        // image. Without this copy the VisibleVersion bump is silently skipped
        // on recovery — defeating the force-cancel version-chain repair.
        this.forceSkippedAtCommitted = other.forceSkippedAtCommitted;
        // Journaled with the FINISHED entry; a follower/restarted leader must serve the same
        // retired schemas to publishing loads as the leader that flipped the catalog.
        this.historySchema = other.historySchema;

        // Edit-log entries persist AlterJobV2 state but NOT the OlapTable's
        // state. After a cold start, the table's state must be re-derived
        // from the job's state or it can fall out of sync with the image.
        // Mirror LakeTableSchemaChangeJob.replay():
        //   - in-progress states  -> SCHEMA_CHANGE (block concurrent DDL)
        //   - FINISHED / CANCELLED -> NORMAL       (release the table)
        // Without this, a checkpoint taken while the table was in
        // SCHEMA_CHANGE could leave the table permanently stuck on FINISHED
        // replay, and drop_partition (which only checks the live state)
        // could run against a partition mid-alter on PENDING/RUNNING replay.
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        OlapTable table = null;
        if (db != null) {
            table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable(db.getId(), tableId);
        }
        if (table == null) {
            return;
        }
        // Replay runs on followers/observers that serve reads concurrently
        // with journal apply (and off the image on a cold-started or
        // leader-switched FE). The per-partition version writes
        // (replayUpdateNextVersion / setVisibleVersion) and the index-list
        // mutation (applyCatalogMutation) touch shared OlapTable state, so
        // they must be done under the table WRITE lock -- exactly as the live
        // path (runRunningJob / runFinishedRewritingJob) and the sibling
        // LakeTableAlterMetaJobBase.replay() already do. Acquire the lock
        // before the try so a failed lock() does not run unLock() in finally.
        Locker locker = new Locker();
        locker.lockTableWithIntensiveDbLock(db.getId(), tableId, LockType.WRITE);
        try {
            if (jobState == JobState.PENDING || jobState == JobState.WAITING_TXN
                    || jobState == JobState.RUNNING) {
                table.setState(OlapTable.OlapTableState.SCHEMA_CHANGE);
            } else if (jobState == JobState.FINISHED_REWRITING) {
                table.setState(OlapTable.OlapTableState.SCHEMA_CHANGE);
                // The live runRunningJob bumped each partition's nextVersion to
                // commitVersion+1 at the FINISHED_REWRITING transition (see
                // updateNextVersion). The edit log persists the job's state but
                // NOT that in-memory catalog bump, so a cold-started or
                // leader-switched FE must redo it here. Without this the
                // partition's nextVersion stays one behind the version reserved
                // here, and the next operation that asserts
                // nextVersion == its own reserved commitVersion -- e.g. a
                // following LakeTableSchemaChangeJob.replay() -> updateNextVersion
                // -- fails its Preconditions.checkState and aborts journal replay,
                // leaving the FE unable to start.
                replayUpdateNextVersion(table);
            } else if (jobState == JobState.FINISHED) {
                // Reapply catalog mutation at replay so a cold-started FE sees
                // the post-alter table state. The mutation is idempotent by
                // design (add checks presence, drop is no-op on missing).
                //
                // Also re-bump each partition's nextVersion and visibleVersion:
                // the live FE captured both in memory only, and the next image may
                // have been taken before the bump landed (or before the
                // FINISHED_REWRITING journal that carries the nextVersion bump).
                // Both bumps are idempotent: skip a partition that already
                // advanced past the target (replay-after-checkpoint, or a later
                // op that moved the version on).
                replayUpdateNextVersion(table);
                for (Map.Entry<Long, Long> e : commitVersionMap.entrySet()) {
                    PhysicalPartition pp = table.getPhysicalPartition(e.getKey());
                    if (pp != null && pp.getVisibleVersion() < e.getValue()) {
                        pp.setVisibleVersion(e.getValue(), finishedTimeMs);
                    }
                }
                applyCatalogMutation(table);
                table.setState(OlapTable.OlapTableState.NORMAL);
            } else if (jobState == JobState.CANCELLED) {
                // A job force-cancelled out of FINISHED_REWRITING has already
                // reserved a commitVersion and bumped nextVersion on the live FE;
                // reproduce that bump on replay too (no-op when the job was
                // cancelled before reserving, since commitVersionMap is empty).
                replayUpdateNextVersion(table);
                // If the live force-cancel performed the no-op publish that wrote
                // tablet_metadata at commitVersion on BE (forceSkippedAtCommitted),
                // the live path also advanced partition.VisibleVersion to match.
                // Replay must do the SAME bump via the SAME shared helper, otherwise
                // an FE recovering from a pre-cancel image keeps
                // VisibleVersion=commitVersion-1 and the next load's publish computes
                // its base from the wrong version. No-op when the marker is false
                // (a cancel that never reached FINISHED_REWRITING never published).
                if (forceSkippedAtCommitted) {
                    advanceVisibleVersionForForceSkip(table, commitVersionMap);
                }
                table.setState(OlapTable.OlapTableState.NORMAL);
                GlobalStateMgr.getCurrentState().getCompactionMgr().resumeCompactionAfterAlter(dbId, table);
            }
        } finally {
            locker.unLockTableWithIntensiveDbLock(db.getId(), tableId, LockType.WRITE);
        }
    }

    // Reproduce, idempotently, the nextVersion bump that the live
    // runRunningJob applied via updateNextVersion at the FINISHED_REWRITING
    // transition. Never regress a partition whose nextVersion already covers
    // commitVersion+1 (e.g. when the checkpoint image was taken after the bump
    // landed, or after a later operation advanced the version).
    private void replayUpdateNextVersion(OlapTable table) {
        if (commitVersionMap == null) {
            return;
        }
        for (Map.Entry<Long, Long> e : commitVersionMap.entrySet()) {
            PhysicalPartition pp = table.getPhysicalPartition(e.getKey());
            if (pp != null && pp.getNextVersion() < e.getValue() + 1) {
                pp.setNextVersion(e.getValue() + 1);
            }
        }
    }

    // ---------------------------------------------------------------------
    // Internals
    // ---------------------------------------------------------------------

    /** Returns null, having sent nothing, when the dispatch must wait for a heartbeat (see buildAllTasks). */
    private AgentBatchTask dispatchAllTasks() throws AlterCancelException {
        List<AgentTask> registeredTasks = new ArrayList<>();
        try {
            AgentBatchTask newBatchTask = buildAllTasks();
            if (newBatchTask == null) {
                return null;
            }
            for (AgentTask task : newBatchTask.getAllTasks()) {
                if (!AgentTaskQueue.addTask(task)) {
                    throw new AlterCancelException("failed to register alter task for tablet " + task.getTabletId());
                }
                registeredTasks.add(task);
            }
            AgentTaskExecutor.submit(newBatchTask);
            LOG.info("index fast-path job {} dispatched {} AlterReplicaTasks", jobId, newBatchTask.getTaskNum());
            return newBatchTask;
        } catch (AlterCancelException e) {
            removeRegisteredTasks(registeredTasks);
            throw e;
        } catch (RuntimeException e) {
            removeRegisteredTasks(registeredTasks);
            throw new AlterCancelException("failed to dispatch index fast-path job " + jobId + ": " + e.getMessage());
        }
    }

    /**
     * Returns null when a node serving a tablet has not answered a heartbeat of this leader since this FE became
     * leader or since the node's last failed heartbeat.
     */
    private AgentBatchTask buildAllTasks() throws AlterCancelException {
        AgentBatchTask newBatchTask = new AgentBatchTask();
        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        LeaderLease leaderLease = globalStateMgr.captureLeaderLease();
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null) {
            throw new AlterCancelException("database does not exist, dbId: " + dbId);
        }
        WarehouseManager wm = GlobalStateMgr.getCurrentState().getWarehouseMgr();
        Locker locker = new Locker();
        locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(tableId), LockType.READ);
        try {
            OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable(db.getId(), tableId);
            if (table == null) {
                throw new AlterCancelException("table does not exist, tableId: " + tableId);
            }
            prepareAlterRequests(table);
            // Cache one TTabletSchema per index meta id; alterLakeTablet's
            // constructor checkNotNull-s it, and recomputing per tablet would
            // churn protobuf serialization for no reason.
            Map<Long, TTabletSchema> schemaCache = new HashMap<>();
            for (Map.Entry<Long, List<Long>> e : partitionToTablets.entrySet()) {
                long ppId = e.getKey();
                PhysicalPartition pp = table.getPhysicalPartition(ppId);
                if (pp == null) {
                    throw new AlterCancelException("partition disappeared: " + ppId);
                }
                long visibleVersion = pp.getVisibleVersion();
                // The tasks read the tablet metadata at visibleVersion and can wait long in the CN's alter queue.
                // Keep vacuum from deleting that version until they are done, as LakeTableSchemaChangeJob does.
                pinRetainVersion(ppId, pp, visibleVersion);
                for (Long tabletId : e.getValue()) {
                    ComputeNode cn = wm.getComputeNodeAssignedToTablet(computeResource, tabletId);
                    if (cn == null) {
                        throw new AlterCancelException("no alive backend for tablet " + tabletId);
                    }
                    // A replayed heartbeat's wall clock can be ahead of this FE's clock, even within the allowed
                    // clock skew. Trust only a live response from this leader session, published after its flag.
                    if (!globalStateMgr.isLeaderLeaseValid(leaderLease)
                            || !cn.hasLakeIndexFastPathHeartbeat(leaderLease)) {
                        // The node has not answered a heartbeat of this leader since this FE became leader or since
                        // its last failed heartbeat, so its flag may be stale in either direction. After a leader
                        // change it comes from an image or journal entry: false for a node that supports the fast
                        // path when the entry predates the FE version that keeps the flag, true for a node
                        // downgraded during the change. After a failed heartbeat it is the previous binary's, and
                        // the node may be restarting on an older one. Send nothing until its next heartbeat.
                        LOG.info("index fast-path job {} defers dispatch: compute node {} serving tablet {} "
                                + "has not answered a heartbeat of this leader since this FE became leader or "
                                + "since its last failed heartbeat", jobId, cn.getId(), tabletId);
                        return null;
                    }
                    if (!cn.isSupportLakeIndexFastPath()) {
                        // Admission saw every node support the fast path, but this one no longer reports it (it
                        // joined, or restarted on an older binary, since). It would rewrite the tablet into itself.
                        throw new AlterCancelException("compute node " + cn.getId() + " serving tablet " + tabletId
                                + " does not support the lake index fast path; run the ALTER TABLE again to use "
                                + "the regular schema change");
                    }
                    Long indexMetaId = tabletToIndexMetaId.get(tabletId);
                    Preconditions.checkNotNull(indexMetaId, tabletId);
                    MaterializedIndexMeta indexMeta = table.getIndexMetaByMetaId(indexMetaId);
                    MaterializedIndex latestIndex = pp.getLatestIndex(indexMetaId);
                    if (indexMeta == null || latestIndex == null || latestIndex.getTablet(tabletId) == null) {
                        throw new AlterCancelException("latest index metadata not found for tablet " + tabletId);
                    }
                    TTabletSchema readSchema = schemaCache.computeIfAbsent(indexMetaId, id ->
                            SchemaInfo.fromMaterializedIndex(table, id, indexMeta)
                                    .toTabletSchema());
                    // For the fast path, shadow tablet == origin tablet and
                    // shadow index == origin index (no shadow created).
                    AlterReplicaTask task = AlterReplicaTask.alterLakeTablet(cn.getId(), dbId, tableId, ppId,
                            latestIndex.getId(), tabletId, tabletId, visibleVersion, jobId, watershedTxnId,
                            /*generatedColumnReq=*/ null, readSchema);
                    populateAlterRequest(task, indexMetaId, indexMeta, table);
                    newBatchTask.addTask(task);
                }
            }
        } finally {
            locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(tableId), LockType.READ);
        }
        return newBatchTask;
    }

    /**
     * A node can be restarted on an older binary after it was sent its tasks. Its next task report shows them lost,
     * but {@link AlterReplicaTask#shouldResend} does not resend them to a node without the fast path, so cancel once
     * its heartbeat to this leader says so instead of waiting for the alter timeout.
     */
    private void checkDispatchedNodesKeepFastPath() throws AlterCancelException {
        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        LeaderLease leaderLease = globalStateMgr.captureLeaderLease();
        if (!globalStateMgr.isLeaderLeaseValid(leaderLease)) {
            return;
        }
        SystemInfoService clusterInfo = globalStateMgr.getNodeMgr().getClusterInfo();
        Set<Long> checkedNodeIds = new HashSet<>();
        for (AgentTask task : batchTask.getAllTasks()) {
            if (task.isFinished() || !checkedNodeIds.add(task.getBackendId())) {
                continue;
            }
            ComputeNode node = clusterInfo.getBackendOrComputeNode(task.getBackendId());
            if (node != null && node.hasLakeIndexFastPathHeartbeat(leaderLease)
                    && !node.isSupportLakeIndexFastPath()) {
                throw new AlterCancelException("compute node " + node.getId() + " serving tablet "
                        + task.getTabletId() + " no longer supports the lake index fast path; run the ALTER TABLE "
                        + "again to use the regular schema change");
            }
        }
    }

    private static void removeRegisteredTasks(List<AgentTask> registeredTasks) {
        for (AgentTask task : registeredTasks) {
            AgentTaskQueue.removeTask(task.getBackendId(), TTaskType.ALTER, task.getSignature());
        }
    }

    private void pinRetainVersion(long physicalPartitionId, PhysicalPartition partition, long version) {
        RetainPin previous = retainPins.put(physicalPartitionId, new RetainPin(partition, version));
        if (previous != null) {
            previous.partition().releaseMinRetainVersion(previous.version());
        }
        partition.setMinRetainVersion(version);
    }

    // Releases only the pins this job set, and only while they still hold the version it pinned.
    private void releaseRetainPins() {
        for (RetainPin pin : retainPins.values()) {
            pin.partition().releaseMinRetainVersion(pin.version());
        }
        retainPins.clear();
    }

    private void updateNextVersion(OlapTable table) {
        for (Map.Entry<Long, Long> e : commitVersionMap.entrySet()) {
            PhysicalPartition pp = table.getPhysicalPartition(e.getKey());
            if (pp != null) {
                pp.setNextVersion(e.getValue() + 1);
            }
        }
    }

    protected static TIndexType toThriftIndexType(IndexDef.IndexType t) {
        switch (t) {
            case BITMAP:
                return TIndexType.BITMAP;
            case GIN:
                return TIndexType.GIN;
            case NGRAMBF:
                return TIndexType.NGRAMBF;
            case VECTOR:
                return TIndexType.VECTOR;
            default:
                throw new IllegalArgumentException("unsupported index type: " + t);
        }
    }

    // Per-column is_bf_column is no longer a first-class Column attribute;
    // bloom-filter columns are tracked at the OlapTable level via bfColumns,
    // so add/drop subclasses do not need a shared helper here today.
}
