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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.google.gson.annotations.SerializedName;
import com.starrocks.alter.reshard.presplit.InternalPartitionScanContext;
import com.starrocks.alter.reshard.presplit.ReservoirSampler;
import com.starrocks.alter.reshard.presplit.SampleRequest;
import com.starrocks.alter.reshard.presplit.SampleSet;
import com.starrocks.alter.reshard.presplit.Sampler;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.SyncMvDefinitionRecord;
import com.starrocks.catalog.Tablet;
import com.starrocks.catalog.TabletInvertedIndex;
import com.starrocks.catalog.TabletMeta;
import com.starrocks.catalog.Tuple;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.FeConstants;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.ParseUtil;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.common.util.concurrent.lock.AutoCloseableLock;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.persist.OriginStatementInfo;
import com.starrocks.persist.gson.GsonPostProcessable;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.AstToSQLBuilder;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.OriginStatement;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.thrift.TStorageMedium;
import com.starrocks.thrift.TStorageType;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import javax.validation.constraints.NotNull;

/**
 * Additive-index (rollup) job for shared-data (lake) range-distribution OLAP tables.
 *
 * <p>This is the additive sibling of {@link LakeRangeRewriteSchemaChangeJob} (which replaces the
 * base index). This job adds a new rollup index as a column subset of the base, building a K-tablet
 * shadow index presplit by the rollup sort key and materialising it via an internal INSERT.
 *
 * <p>The generic online-rewrite state machine, the watershed allocation, the resumable per-partition
 * rewrite, and the reserve/publish/flip chain all live in {@link LakeOnlineRewriteJobBase}. This
 * subclass supplies the rollup specifics: the rollup column subset and sort key, the additive flip
 * (promotes the shadow index to NORMAL without dropping the base), and the abstract hooks for
 * shadow-layout planning, index-meta registration, and catalog flip (implemented in Tasks 3-4).
 */
public class LakeRangeRollupJob extends LakeOnlineRewriteJobBase implements GsonPostProcessable {
    private static final Logger LOG = LogManager.getLogger(LakeRangeRollupJob.class);

    // The rollup column subset and key configuration applied when the shadow is registered and flipped.
    @SerializedName(value = "rollupSchema")
    private List<Column> rollupSchema;
    @SerializedName(value = "rollupKeysType")
    private KeysType rollupKeysType;
    @SerializedName(value = "rollupSortKeyIdxes")
    private List<Integer> rollupSortKeyIdxes;
    @SerializedName(value = "rollupSortKeyUniqueIds")
    private List<Integer> rollupSortKeyUniqueIds;
    @SerializedName(value = "rollupSortKeyColumns")
    private List<Column> rollupSortKeyColumns;
    @SerializedName(value = "shadowShortKeyColumnCount")
    private short shadowShortKeyColumnCount;

    @SerializedName("syncMvOriginStatement")
    private OriginStatementInfo syncMvOriginStatement;
    @SerializedName("viewDefineSql")
    private String viewDefineSql;
    @SerializedName("syncMvRecord")
    private SyncMvDefinitionRecord syncMvRecord;

    // Sampling seam. Production samples a partition's base by the rollup sort key; tests inject a stub.
    // Not serialized.
    private transient Sampler sampler;
    // A synchronous MV's definition resolved against the base schema before the shadow index is built, which the
    // sampler projects the sort key with. Not serialized: a job resumed past that point resolves it again.
    private transient MaterializedIndexMeta syncMvCandidate;

    // for deserialization
    public LakeRangeRollupJob() {
        super(JobType.ROLLUP);
    }

    public LakeRangeRollupJob(long jobId, long dbId, long tableId, String tableName, long timeoutMs) {
        super(jobId, JobType.ROLLUP, dbId, tableId, tableName, timeoutMs);
    }

    // Deep-copy constructor used by copyForPersist(): the WAL must record a snapshot, not a live
    // reference. Chains through super(other) for the base + watershed + shadow-identity + partitionStates
    // fields and deep-copies this job's own collections. The transient sampler is intentionally NOT copied.
    protected LakeRangeRollupJob(LakeRangeRollupJob other) {
        super(other);
        this.rollupSchema = other.rollupSchema == null ? null
                : other.rollupSchema.stream().map(column -> {
                    Column copy = new Column(column);
                    if (column.getDefineExpr() != null) {
                        copy.setDefineExpr(column.getDefineExpr().clone());
                    }
                    return copy;
                }).collect(Collectors.toList());
        this.rollupKeysType = other.rollupKeysType;
        this.rollupSortKeyIdxes = other.rollupSortKeyIdxes == null ? null : new ArrayList<>(other.rollupSortKeyIdxes);
        this.rollupSortKeyUniqueIds =
                other.rollupSortKeyUniqueIds == null ? null : new ArrayList<>(other.rollupSortKeyUniqueIds);
        this.rollupSortKeyColumns =
                other.rollupSortKeyColumns == null ? null : new ArrayList<>(other.rollupSortKeyColumns);
        this.shadowShortKeyColumnCount = other.shadowShortKeyColumnCount;
        this.syncMvOriginStatement = other.syncMvOriginStatement;
        this.viewDefineSql = other.viewDefineSql;
        this.syncMvRecord = other.syncMvRecord;
        resolveSortKeyColumns();
    }

    public void setSyncMaterializedView(OriginStatement statement, String viewDefineSql) {
        this.syncMvOriginStatement = new OriginStatementInfo(statement.getOrigStmt(), statement.getIdx());
        this.viewDefineSql = viewDefineSql;
    }

    public SyncMvDefinitionRecord getSyncMvRecord() {
        return syncMvRecord;
    }

    public void setSyncMvRecord(SyncMvDefinitionRecord syncMvRecord) {
        this.syncMvRecord = syncMvRecord;
    }

    public boolean isSyncMaterializedView() {
        return syncMvOriginStatement != null;
    }

    private void resolveSortKeyColumns() {
        if (rollupSchema != null && rollupSortKeyIdxes != null) {
            rollupSortKeyColumns = rollupSortKeyIdxes.stream().map(rollupSchema::get).collect(Collectors.toList());
        }
    }

    @Override
    public void gsonPostProcess() {
        resolveSortKeyColumns();
    }

    // Resolves the synchronous MV's definition against the base schema into a meta the table does not hold, and
    // cancels the job unless the definition is usable.
    private MaterializedIndexMeta resolveSyncMvCandidate(OlapTable table) throws AlterCancelException {
        MaterializedIndexMeta meta = new MaterializedIndexMeta(shadowIndexMetaId, rollupSchema, 0, 0,
                shadowShortKeyColumnCount, TStorageType.COLUMN, rollupKeysType, syncMvOriginStatement,
                rollupSortKeyIdxes, rollupSortKeyUniqueIds);
        meta.setDbId(dbId);
        meta.setViewDefineSql(viewDefineSql);
        meta.setSyncMvRecord(syncMvRecord);
        MaterializedIndexMeta candidate = table.resolveDetachedSyncMvDefinition(meta, shadowIndexName);
        RollupJobV2.checkRollupIndexUsable(candidate, shadowIndexName);
        return candidate;
    }

    @Override
    protected void beforeShadowBuild() throws AlterCancelException {
        try (AutoCloseableLock ignore = new AutoCloseableLock(dbId, List.of(tableId), LockType.WRITE)) {
            OlapTable table = getTable();
            if (table == null) {
                throw new AlterCancelException("table " + tableId + " does not exist");
            }
            for (com.starrocks.catalog.Partition partition : table.getPartitions()) {
                validateRewritePartitionShape(partition);
            }
            if (isSyncMaterializedView()) {
                syncMvCandidate = resolveSyncMvCandidate(table);
            }
        }
    }

    public void setRollupSchema(List<Column> rollupSchema) {
        this.rollupSchema = rollupSchema;
    }

    public void setRollupKeysType(KeysType rollupKeysType) {
        this.rollupKeysType = rollupKeysType;
    }

    public void setRollupSortKeyIdxes(List<Integer> v) {
        this.rollupSortKeyIdxes = v;
    }

    public void setRollupSortKeyUniqueIds(List<Integer> v) {
        this.rollupSortKeyUniqueIds = v;
    }

    public void setRollupSortKeyColumns(List<Column> v) {
        this.rollupSortKeyColumns = v;
    }

    // originIndexMetaId here is the BASE index the rollup derives its data from (NOT an index to drop).
    public void setShadowIndex(long shadowIndexMetaId, long baseIndexMetaId, String rollupIndexName,
                               short shadowShortKeyColumnCount) {
        this.shadowIndexMetaId = shadowIndexMetaId;
        this.originIndexMetaId = baseIndexMetaId;
        this.shadowIndexName = rollupIndexName;
        this.shadowShortKeyColumnCount = shadowShortKeyColumnCount;
    }

    /**
     * Inject the sampler used by {@link #planPartitionShadow}. Tests use this to bypass the real SQL
     * sample sub-query (which needs a backend); production leaves it null so {@link #getSampler}
     * lazily builds the real internal-partition sampler.
     */
    @VisibleForTesting
    public void setSampler(Sampler sampler) {
        this.sampler = sampler;
    }

    private Sampler getSampler() {
        if (sampler == null) {
            sampler = ReservoirSampler.forInternalPartition();
        }
        return sampler;
    }

    /** The rollup's user-facing name. Used by CANCEL ALTER TABLE ROLLUP and force-drop matching. */
    public String getRollupIndexName() {
        return shadowIndexName;
    }

    @Override
    protected OlapTable.OlapTableState jobTableState() {
        return OlapTable.OlapTableState.ROLLUP;
    }

    @Override
    protected void validateRewriteConfig() throws AlterCancelException {
        // Fail loudly before registering bad index metadata if construction/replay left the config
        // incomplete. The job depends on ALL of these.
        Preconditions.checkState(rollupSchema != null && !rollupSchema.isEmpty(), "rollup schema is not set");
        Preconditions.checkNotNull(rollupKeysType, "rollup keys type is not set");
        Preconditions.checkState(rollupSortKeyColumns != null && !rollupSortKeyColumns.isEmpty(),
                "rollup sort key columns are not set");
        Preconditions.checkState(rollupSortKeyIdxes != null && !rollupSortKeyIdxes.isEmpty(),
                "rollup sort key indexes are not set");
        Preconditions.checkState(rollupSortKeyUniqueIds != null
                        && rollupSortKeyUniqueIds.size() == rollupSortKeyIdxes.size(),
                "rollup sort key unique ids are not set / size mismatch");
        Preconditions.checkState(shadowShortKeyColumnCount > 0, "rollup short key column count is not set");
        Preconditions.checkState(shadowIndexMetaId != -1, "rollup shadow index meta id is not set");
        Preconditions.checkState(originIndexMetaId != -1, "rollup base index meta id is not set");
        Preconditions.checkNotNull(shadowIndexName, "rollup index name is not set");
    }

    /**
     * The INSERT...SELECT projection from the watershed-pinned base into the rollup: the rollup's
     * (non-generated) column subset, backquoted for SQL. The AGG value columns pass through by their
     * aggregate-state type; the sink's aggregate-on-write merges them by the rollup key.
     */
    @Override
    protected List<String> rewriteSelectColumnNames(@NotNull OlapTable table) {
        return (isSyncMaterializedView() ? table.getBaseSchema() : rollupSchema).stream()
                .filter(column -> !column.isGeneratedColumn())
                .map(column -> ParseUtil.backquote(column.getName()))
                .collect(Collectors.toList());
    }

    /**
     * The rewrite writes a COLUMN SUBSET (the rollup schema), so the INSERT needs an explicit target
     * column list or InsertAnalyzer's source/target count check fails (defaults to full base schema).
     */
    @Override
    protected List<String> rewriteTargetColumnNames(@NotNull OlapTable table) {
        return (isSyncMaterializedView() ? table.getBaseSchema() : rollupSchema).stream()
                .filter(column -> !column.isGeneratedColumn())
                .map(Column::getName)
                .collect(Collectors.toList());
    }

    /**
     * Additive flip: nothing existing changes, so no dependent MV is invalidated.
     */
    @Override
    protected Set<String> affectedColumnsForMvInactivation(@NotNull OlapTable table) {
        return Sets.newHashSet();
    }

    /**
     * Additive flip: promotes the rollup index from SHADOW to NORMAL in every physical partition. The
     * flip counts as already applied only when every partition exposes the rollup as a NORMAL (visible)
     * index. A partition where it is still SHADOW -- or, on an inconsistent recovered image, missing
     * entirely -- means the flip has not (fully) run, so return true. Unlike the replace-flavored job
     * (whose guard checks the origin index meta, deleted at flip), a rollup keeps its own meta on both
     * sides of the flip, so the per-partition visibility state is the only signal. Treating a missing
     * shadow as "not yet applied" lets visualiseShadowIndex re-run and fail loudly via
     * Preconditions.checkNotNull rather than silently dropping the rollup.
     */
    @Override
    protected boolean flipNotYetApplied(@NotNull OlapTable table) {
        for (PhysicalPartition physicalPartition : table.getPhysicalPartitions()) {
            MaterializedIndex idx = physicalPartition.getLatestIndex(shadowIndexMetaId);
            if (idx == null || idx.getState() != MaterializedIndex.IndexState.NORMAL) {
                return true;
            }
        }
        return false;
    }

    // Entry point of the sampling tests: plans the boundaries of one partition without a table.
    @VisibleForTesting
    List<Tuple> planBoundaries(String dbName, String tableName, String partitionName, long physicalPartitionId,
                               long partitionDataSize, int requestedTabletCount) {
        PendingPartitionPlan plan = new PendingPartitionPlan(physicalPartitionId, null, 0L, partitionName,
                partitionDataSize, tableName, null);
        return planBoundaries(null, dbName, plan, requestedTabletCount);
    }

    private SampleSet sampleByRollupSortKey(String dbName, String tableName, String partitionName,
                                             long partitionDataSize) throws StarRocksException {
        List<String> sortKeySourceColumnNames;
        if (isSyncMaterializedView()) {
            List<Column> schema = syncMvCandidate().getSchema();
            sortKeySourceColumnNames = rollupSortKeyIdxes.stream()
                    .map(idx -> sortKeyProjection(schema.get(idx))).collect(Collectors.toList());
        } else {
            sortKeySourceColumnNames = rollupSortKeyColumns.stream().map(Column::getName).collect(Collectors.toList());
        }
        // The sample sub-query addresses the logical partition by name; physical partitions are not
        // directly addressable in SQL. Boundaries only need to be representative, so sampling the
        // parent partition is sufficient.
        InternalPartitionScanContext scanContext = new InternalPartitionScanContext(
                dbName,
                tableName,
                partitionName,
                sortKeySourceColumnNames,
                List.of(),
                partitionDataSize,
                computeResource, isSyncMaterializedView());
        SampleRequest request = new SampleRequest(
                scanContext, rollupSortKeyColumns, Config.tablet_pre_split_sample_byte_limit, jobId);
        return getSampler().sample(request);
    }

    // The definition beforeShadowBuild resolved. A running job always samples after it; resolving here serves the
    // planBoundaries test entry, which samples without running the job.
    private MaterializedIndexMeta syncMvCandidate() throws AlterCancelException {
        if (syncMvCandidate == null) {
            try (AutoCloseableLock ignore = new AutoCloseableLock(dbId, List.of(tableId), LockType.READ)) {
                syncMvCandidate = resolveSyncMvCandidate(getTableOrThrow());
            }
        }
        return syncMvCandidate;
    }

    // Projects a sort key column of a synchronous MV from the base table: a derived column by its expression without
    // table qualifiers, a source column by its name.
    private static String sortKeyProjection(Column column) {
        Expr expr = column.getDefineExpr();
        if (expr == null) {
            return ParseUtil.backquote(Column.removeNamePrefix(column.getName()));
        }
        Expr projection = expr.clone();
        List<SlotRef> slots = new ArrayList<>();
        projection.collect(SlotRef.class, slots);
        slots.forEach(slot -> slot.setTblName(null));
        return AstToSQLBuilder.toSQL(projection);
    }

    @Override
    protected List<Column> getShadowSchema() {
        return rollupSchema;
    }

    @Override
    protected KeysType getShadowKeysType() {
        return rollupKeysType;
    }

    @Override
    protected List<Integer> getShadowSortKeyIdxes() {
        return rollupSortKeyIdxes;
    }

    @Override
    protected List<Integer> getShadowSortKeyUniqueIds() {
        return rollupSortKeyUniqueIds;
    }

    @Override
    protected short getShadowShortKeyColumnCount() {
        return shadowShortKeyColumnCount;
    }

    @Override
    protected String shadowKindLabel() {
        return "rollup";
    }

    @Override
    protected String rangeJobLogPrefix() {
        return "range-rollup job";
    }

    @Override
    protected String shadowIndexNoun() {
        return "rollup shadow index";
    }

    @Override
    protected List<Column> getShadowRangeColumns() {
        return rollupSortKeyColumns;
    }

    @Override
    protected SampleSet sampleShadowSortKey(OlapTable table, String dbName, PendingPartitionPlan plan)
            throws StarRocksException {
        return sampleByRollupSortKey(dbName, plan.tableName, plan.partitionName, plan.partitionDataSize);
    }

    @Override
    protected void checkShadowColocatePrefix(OlapTable table) throws AlterCancelException {
        try {
            MaterializedViewHandler.checkRangeColocateRollupPrefix(table, shadowIndexName, isSyncMaterializedView(),
                    SchemaChangeHandler.newRangeRoutingColumns(rollupSchema, rollupKeysType, rollupSortKeyIdxes));
        } catch (DdlException e) {
            throw new AlterCancelException(e.getMessage());
        }
    }

    /**
     * Register the rollup's own {@link com.starrocks.catalog.MaterializedIndexMeta} under its own
     * (real) name. Unlike the replace-flavored schema-change job, we do NOT call
     * {@code rebuildMaterializedIndexMeta}: that copies the origin index's view/define/colocate into
     * the shadow, which is wrong for an additive rollup that has its own independent definition.
     * The caller holds the database write lock.
     */
    @Override
    protected void registerShadowIndexMeta(@NotNull OlapTable table) {
        table.setIndexMeta(shadowIndexMetaId, shadowIndexName, rollupSchema, 0, 0, shadowShortKeyColumnCount,
                TStorageType.COLUMN, rollupKeysType, null, rollupSortKeyIdxes, rollupSortKeyUniqueIds);
        MaterializedIndexMeta meta = Preconditions.checkNotNull(table.getIndexMetaByMetaId(shadowIndexMetaId));
        if (isSyncMaterializedView()) {
            meta.setDefineStmt(syncMvOriginStatement);
            meta.setDbId(dbId);
            meta.setViewDefineSql(viewDefineSql);
            meta.setSyncMvRecord(syncMvRecord);
            // A definition that does not resolve leaves the view unusable; the live job cancels before it backfills.
            table.resolveSyncMvDefinition(shadowIndexMetaId);
        }
    }

    /**
     * The backfill computes the rows of a synchronous MV with its registered definition, so the job cancels unless
     * that definition is usable.
     */
    @Override
    protected void runRunningJob() throws AlterCancelException {
        if (isSyncMaterializedView()) {
            try (AutoCloseableLock ignore = new AutoCloseableLock(dbId, List.of(tableId), LockType.READ)) {
                RollupJobV2.checkRollupIndexUsable(getTableOrThrow().getIndexMetaByMetaId(shadowIndexMetaId),
                        shadowIndexName);
            }
        }
        super.runRunningJob();
    }

    /**
     * Promote the shadow rollup index to NORMAL as an additional (not replacing) index. The base index,
     * {@code baseIndexMetaId}, and all sibling indexes are untouched; only the rollup shadow is promoted.
     * Derived from {@link LakeRangeRewriteSchemaChangeJob#visualiseShadowIndex} with the origin-delete and
     * base-repoint steps omitted.
     */
    @Override
    protected void visualiseShadowIndex(@NotNull OlapTable table) {
        // Invalidate lock-free plans first: they read the versions their copies recorded and resolve the layout later,
        // so a plan that finds the new index has to fail validation and be planned again.
        table.lastSchemaUpdateTime.set(System.nanoTime());
        if (isSyncMaterializedView()) {
            Preconditions.checkState(watershedTxnId > 0, "synchronous MV watershed is not set");
            table.getIndexMetaByMetaId(shadowIndexMetaId).setSyncMvRequiredTxnId(watershedTxnId);
        }
        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();

        for (PhysicalPartition physicalPartition : table.getPhysicalPartitions()) {
            PartitionRewriteState partitionState = partitionStates.get(physicalPartition.getId());
            Preconditions.checkState(partitionState != null && partitionState.commitVersion != null,
                    physicalPartition.getId());
            long commitVersion = partitionState.commitVersion;

            Preconditions.checkState(commitVersion == physicalPartition.getVisibleVersion() + 1,
                    commitVersion + " vs " + physicalPartition.getVisibleVersion());
            physicalPartition.setVisibleVersion(commitVersion, finishedTimeMs);

            TStorageMedium medium =
                    table.getPartitionInfo().getDataProperty(physicalPartition.getParentId()).getStorageMedium();

            MaterializedIndex shadowIndex = physicalPartition.getLatestIndex(shadowIndexMetaId);
            Preconditions.checkNotNull(shadowIndex, shadowIndexMetaId);

            TabletMeta shadowTabletMeta =
                    new TabletMeta(dbId, tableId, physicalPartition.getId(), shadowIndex.getId(), medium, true);
            for (Tablet tablet : shadowIndex.getTablets()) {
                invertedIndex.addTablet(tablet.getId(), shadowTabletMeta);
            }

            // Additive: promote the rollup shadow to NORMAL but do NOT repoint the base index meta.
            physicalPartition.visualiseShadowIndex(shadowIndex.getId(), /* isBaseIndex = */ false);
        }

        // Strip any shadow column-name prefix and rebuild the union schema to include the new rollup.
        table.renameColumnNamePrefix(shadowIndexMetaId);
        table.rebuildFullSchema();
        table.setState(OlapTable.OlapTableState.NORMAL);
    }

    /**
     * Emit the rollup-shaped row for SHOW ALTER TABLE ROLLUP (12 columns per {@link
     * com.starrocks.common.proc.RollupProcDir#TITLE_NAMES}):
     * JobId, TableName, CreateTime, FinishedTime, BaseIndexName, RollupIndexName, RollupId,
     * TransactionId, State, Msg, Progress, Timeout.
     */
    @Override
    protected void getInfo(List<List<Comparable>> infos) {
        // Resolve the base index name from the live catalog when available.
        String baseIndexName = "";
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db != null) {
            OlapTable olapTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable(db.getId(), tableId);
            if (olapTable != null) {
                String resolved = olapTable.getIndexNameByMetaId(originIndexMetaId);
                if (resolved != null) {
                    baseIndexName = resolved;
                }
            }
        }
        // rollup index name: the new index being built.
        String rollupName = shadowIndexName != null ? shadowIndexName : "";

        List<Comparable> info = Lists.newArrayList();
        info.add(jobId);
        info.add(tableName);
        info.add(TimeUtils.longToTimeString(createTimeMs));
        info.add(TimeUtils.longToTimeString(finishedTimeMs));
        info.add(baseIndexName);
        info.add(rollupName);
        info.add(shadowIndexMetaId);
        info.add(getTransactionId().orElse(-1L));
        info.add(jobState.name());
        info.add(errMsg);
        info.add(FeConstants.NULL_STRING);
        info.add(timeoutMs / 1000);
        infos.add(info);
    }

    @Override
    public void replay(AlterJobV2 replayedJob) {
        // Copy the subclass-specific journaled fields first so the base's catalog reconstruction hooks
        // (registerShadowIndexMeta / visualiseShadowIndex) see this job's rollup config.
        if (this != replayedJob) {
            LakeRangeRollupJob other = (LakeRangeRollupJob) replayedJob;
            this.rollupSchema = other.rollupSchema;
            this.rollupKeysType = other.rollupKeysType;
            this.rollupSortKeyIdxes = other.rollupSortKeyIdxes;
            this.rollupSortKeyUniqueIds = other.rollupSortKeyUniqueIds;
            this.rollupSortKeyColumns = other.rollupSortKeyColumns;
            this.shadowShortKeyColumnCount = other.shadowShortKeyColumnCount;
            this.syncMvOriginStatement = other.syncMvOriginStatement;
            this.viewDefineSql = other.viewDefineSql;
            this.syncMvRecord = other.syncMvRecord;
            resolveSortKeyColumns();
        }
        super.replay(replayedJob);
    }

    @Override
    public AlterJobV2 copyForPersist() {
        // The WAL records a deep snapshot (not a live reference) so journaling never mutates the
        // running job.
        return new LakeRangeRollupJob(this);
    }
}
