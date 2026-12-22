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

package com.starrocks.scheduler.mv.pct;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Maps;
import com.starrocks.alter.AlterJobMgr;
import com.starrocks.alter.AlterMVJobExecutor;
import com.starrocks.catalog.BaseTableInfo;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.PartitionInfo;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.system.SystemTable;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.MaterializedViewExceptions;
import com.starrocks.common.profile.Timer;
import com.starrocks.common.profile.Tracers;
import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.common.util.LogUtil;
import com.starrocks.common.util.PropertyAnalyzer;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.common.util.concurrent.lock.LockTimeoutException;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.metric.IMaterializedViewMetricsEntity;
import com.starrocks.persist.AlterMaterializedViewBaseTableInfosLog;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.QueryDetail;
import com.starrocks.scheduler.Constants;
import com.starrocks.scheduler.ExecuteOption;
import com.starrocks.scheduler.MvTaskRunContext;
import com.starrocks.scheduler.SubmitResult;
import com.starrocks.scheduler.TaskBuilder;
import com.starrocks.scheduler.TaskManager;
import com.starrocks.scheduler.TaskRun;
import com.starrocks.scheduler.TaskRunBuilder;
import com.starrocks.scheduler.TaskRunContext;
import com.starrocks.scheduler.mv.BaseTableSnapshotInfo;
import com.starrocks.scheduler.mv.MVRefreshExecutor;
import com.starrocks.scheduler.mv.MVRefreshPinState;
import com.starrocks.scheduler.mv.MVRefreshProcessor;
import com.starrocks.scheduler.mv.MVVersionManager;
import com.starrocks.scheduler.persist.MVTaskRunExtraMessage;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.StatementPlanner;
import com.starrocks.sql.analyzer.Analyzer;
import com.starrocks.sql.analyzer.AstToSQLBuilder;
import com.starrocks.sql.analyzer.MaterializedViewAnalyzer;
import com.starrocks.sql.analyzer.PlannerMetaLocker;
import com.starrocks.sql.analyzer.QueryAnalyzer;
import com.starrocks.sql.analyzer.mv.IvmRefreshDefinition;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.common.DmlException;
import com.starrocks.sql.common.PCellSortedSet;
import com.starrocks.sql.common.QueryDebugOptions;
import com.starrocks.sql.optimizer.rule.transformation.materialization.MvUtils;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.sql.plan.ExecPlan;
import org.apache.parquet.Strings;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.starrocks.scheduler.TaskRun.MV_ID;
import static com.starrocks.scheduler.TaskRun.MV_UNCOPYABLE_PROPERTIES;

/**
 * PCT(Partition Change Tracking) based materialized view refresh processor which is designed to refresh materialized views
 * based on partition changes in the base tables.
 * MVPCTBasedRefreshProcessor is not thread safe for concurrent runs of the same materialized view
 */
public final class MVPCTRefreshProcessor extends MVRefreshProcessor {

    // True when this is a subsequent pinned batch whose job no longer owns the pinning state: a newer
    // job overwrote the owner, or took over and released it when done. Run unpinned, the batch would
    // write past the baseline that job left behind.
    //
    // Gate on PINNED_REFRESH_JOB_ID to confirm the current run is actually a pinned batch.
    // Without this, an unrelated partial refresh running while a prior pinning job's owner
    // state has been left behind (e.g. failure/abort before final cleanup) would be falsely
    // SKIPPED and its requested partitions would never refresh.
    private boolean isStalePinnedBatch() {
        if (mvRefreshParams.isCompleteRefresh()) {
            return false;
        }
        if (mvContext.getProperties().get(TaskRun.PINNED_REFRESH_JOB_ID) == null) {
            return false;
        }
        String startTaskRunId = getStartTaskRunId();
        if (!pinState().isPinnedBy(startTaskRunId)) {
            logger.warn("Skip stale pinned batch: pinning owner={}, startTaskRunId={}",
                    pinState().getOwner(), startTaskRunId);
            return true;
        }
        return false;
    }

    public MVPCTRefreshProcessor(Database db, MaterializedView mv,
                                 MvTaskRunContext mvContext,
                                 IMaterializedViewMetricsEntity mvEntity,
                                 MaterializedView.RefreshMode refreshMode) {
        super(db, mv, mvContext, mvEntity, refreshMode, MVPCTRefreshProcessor.class);
    }

    @FunctionalInterface
    public interface PartitionAlignHook {
        void run() throws LockTimeoutException;
    }

    private PartitionAlignHook beforePartitionAlignHook;

    public void setBeforePartitionAlignHook(PartitionAlignHook beforePartitionAlignHook) {
        this.beforePartitionAlignHook = beforePartitionAlignHook;
    }

    /**
     * Clear-before-run, so the sync loop's retries fire the hook exactly once and every retry reuses
     * the same frozen snapshot.
     */
    @Override
    public void freezeSnapshotBeforePartitionAlign() throws LockTimeoutException {
        final PartitionAlignHook hook = this.beforePartitionAlignHook;
        this.beforePartitionAlignHook = null;
        if (hook != null) {
            hook.run();
        }
        setupPinnedRangesIfNeeded();
    }

    @Override
    public int getRetryTimes(ConnectContext connectContext) {
        int maxRefreshMaterializedViewRetryNum = 1;
        if (connectContext != null && connectContext.getSessionVariable() != null) {
            maxRefreshMaterializedViewRetryNum =
                    connectContext.getSessionVariable().getQueryDebugOptions().getMaxRefreshMaterializedViewRetryNum();
            if (maxRefreshMaterializedViewRetryNum <= 0) {
                maxRefreshMaterializedViewRetryNum = 1;
            }
        }
        maxRefreshMaterializedViewRetryNum = Math.max(Config.max_mv_refresh_failure_retry_times,
                maxRefreshMaterializedViewRetryNum);
        return maxRefreshMaterializedViewRetryNum;
    }

    @Override
    public ProcessExecPlan getProcessExecPlan(TaskRunContext taskRunContext) throws Exception {
        if (isStalePinnedBatch()) {
            return ProcessExecPlan.skipped(ProcessExecPlan.SkipReason.STALE_PINNED_BATCH);
        }

        // before anything reads the base tables, so that this run snapshots, plans and records the current ones
        try (Timer ignored = Tracers.watchScope("MVRefreshSyncBaseTableInfos")) {
            syncBaseTableInfosWithDefinedQuery();
        }

        // Also freezes TVR and hydrates the pinned ranges, before it aligns partitions against them.
        mvPctRefreshSynchronizer.syncAndCheckPCTPartitions();

        // check to refresh partitions of mv and base tables
        try (Timer ignored = Tracers.watchScope("MVRefreshCheckMVToRefreshPartitions")) {
            mvPctRefreshSynchronizer.updatePCTToRefreshMetas(false);
            PCTRefreshScope refreshScope = mvContext.getRefreshScope();
            if (refreshScope == null || refreshScope.isEmpty()) {
                // An empty refresh scope means base tables were checked and the MV is already fresh.
                confirmFreshness();
                // A partition-scoped request only proves its own range is fresh -- the same rule
                // MVVersionManager applies before advancing LAST_FRESHNESS_CONFIRMED_AT.
                return ProcessExecPlan.skipped(mvRefreshParams.isCompleteRefresh()
                        ? ProcessExecPlan.SkipReason.MV_UP_TO_DATE
                        : ProcessExecPlan.SkipReason.SCOPE_UP_TO_DATE);
            }
        }

        // execute the ExecPlan of insert stmt
        InsertStmt insertStmt = null;
        try (Timer ignored = Tracers.watchScope("MVRefreshPrepareRefreshPlan")) {
            PCTRefreshScope refreshScope = mvContext.getRefreshScope();
            insertStmt = prepareRefreshPlan(refreshScope.getMvPartitionsToRefresh(),
                    toTableKeyedRefreshPartitions(refreshScope.getRefTableRefreshPartitions()));
        }
        return ProcessExecPlan.success(mvContext.getExecPlan(), insertStmt);
    }

    @Override
    public Constants.TaskRunState execProcessExecPlan(TaskRunContext context,
                                                      ProcessExecPlan processExecPlan,
                                                      MVRefreshExecutor executor) throws Exception {
        ExecPlan mvExecPlan = processExecPlan.execPlan();
        clearTvrBaselineBeforeWrite();
        try (Timer ignored = Tracers.watchScope("MVRefreshMaterializedView")) {
            InsertStmt insertStmt = processExecPlan.insertStmt();
            executor.executePlan(mvExecPlan, insertStmt);
        }
        // insert execute successfully, update the meta of mv according to ExecPlan
        try (Timer ignored = Tracers.watchScope("MVRefreshUpdateMeta")) {
            updateVersionMeta(mvExecPlan, pctMVToRefreshedPartitions, pctRefTableRefreshPartitions);
        }
        return Constants.TaskRunState.SUCCESS;
    }

    /**
     * A batch's write moves the MV past the IVM baseline, so the baseline has to leave the journal before it.
     * Not on the switch to PCT: a run that then fails to plan, or skips, writes nothing and keeps its baseline.
     */
    private void clearTvrBaselineBeforeWrite() {
        if (mv.getRefreshScheme().getAsyncRefreshContext().getBaseTableInfoTvrVersionRangeMap().isEmpty()) {
            return;
        }
        Locker locker = new Locker();
        if (!locker.tryLockTableWithIntensiveDbLock(db.getId(), mv.getId(), LockType.WRITE,
                Config.mv_refresh_try_lock_timeout_ms, TimeUnit.MILLISECONDS)) {
            throw new DmlException("refresh of materialized view %s.%s failed before it wrote: failed to acquire " +
                            "write lock on database %s within %d ms to clear its incremental baseline",
                    db.getFullName(), mv.getName(), db.getFullName(), Config.mv_refresh_try_lock_timeout_ms);
        }
        try {
            if (GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), mv.getId()) == null) {
                throw new DmlException("refresh failed: materialized view %s.%s does not exist, " +
                        "it may have been dropped during refresh", db.getFullName(), mv.getName());
            }
            new MVVersionManager(mv, mvContext).clearTvrBaseline(isPinnedMode());
        } finally {
            locker.unLockTableWithIntensiveDbLock(db.getId(), mv.getId(), LockType.WRITE);
        }
    }

    /**
     * Re-resolve the base tables of an mv defined on a connector view. The external catalog can redefine such a view
     * without StarRocks noticing, so this refresh would read other tables than the ones the mv tracks versions,
     * relations and dependencies for.
     * <p>
     * The defined query is resolved before the mv lock is taken, since resolving it goes through the connector.
     */
    private void syncBaseTableInfosWithDefinedQuery() throws LockTimeoutException {
        if (mv.getBaseTableInfos().stream().noneMatch(MvUtils::isConnectorView)) {
            return;
        }
        ConnectContext ctx = mvContext.getCtx();
        Set<BaseTableInfo> resolvedBaseTableInfos;
        try (ConnectContext.ScopeGuard guard = ctx.bindScope()) {
            QueryStatement queryStmt =
                    (QueryStatement) SqlParser.parse(mv.getViewDefineSql(), ctx.getSessionVariable()).get(0);
            Analyzer.analyze(queryStmt, ctx);
            resolvedBaseTableInfos = MaterializedViewAnalyzer.getBaseTableInfos(queryStmt);
        } catch (Exception e) {
            // Fail the run instead of keeping the current base tables: the refresh analyzes the defined query again,
            // and once a transient connector failure is gone it would read the tables the view moved to, while the
            // mv still tracks versions, relations and its cached plan for the old ones. A later run retries.
            logger.warn("failed to resolve base tables of mv's defined query: {}", DebugUtil.getRootStackTrace(e));
            throw new DmlException("failed to resolve base tables of materialized view %s.%s: %s", e,
                    db.getFullName(), mv.getName(), e.getMessage());
        }

        if (MvUtils.isSameBaseTables(mv.getBaseTableInfos(), resolvedBaseTableInfos)) {
            return;
        }
        // keep the current infos of base tables still read, so only the tables the view moved to are new
        Map<String, BaseTableInfo> currentByName = mv.getBaseTableInfos().stream()
                .collect(Collectors.toMap(MvUtils::getBaseTableQualifiedName, x -> x, (x, y) -> x));
        List<BaseTableInfo> newBaseTableInfos = resolvedBaseTableInfos.stream()
                .map(info -> currentByName.getOrDefault(MvUtils.getBaseTableQualifiedName(info), info))
                .collect(Collectors.toList());

        Locker locker = new Locker();
        if (!locker.tryLockTableWithIntensiveDbLock(db.getId(), mv.getId(), LockType.WRITE,
                Config.mv_refresh_try_lock_timeout_ms, TimeUnit.MILLISECONDS)) {
            logger.warn("failed to lock database: {} in syncBaseTableInfosWithDefinedQuery", db.getFullName());
            throw new LockTimeoutException("Failed to lock database: " + db.getFullName() +
                    " in syncBaseTableInfosWithDefinedQuery");
        }
        String inactiveReason = null;
        // see AlterJobMgr#frontendsNotAdoptingRedefinedMvBaseTables
        List<String> olderFrontends = AlterJobMgr.frontendsNotAdoptingRedefinedMvBaseTables();
        try {
            if (GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), mv.getId()) == null) {
                throw new DmlException("refresh failed: materialized view %s.%s does not exist, " +
                        "it may have been dropped during refresh", db.getFullName(), mv.getName());
            }
            if (mv.getPartitionInfo().isUnPartitioned() && !olderFrontends.isEmpty()) {
                // An older FE would replay the adoption keeping the versions of the old base tables, so keep those
                // and stop using the mv on every FE, without the versions the old definition was refreshed with. The
                // activation of a later run adopts the new base tables once every FE is upgraded.
                inactiveReason = MaterializedViewExceptions.inactiveReasonForMvBaseTablesRedefinedOnOlderFrontends(
                        MvUtils.formatBaseTableInfos(mv.getBaseTableInfos()),
                        MvUtils.formatBaseTableInfos(newBaseTableInfos), olderFrontends);
                // a retry of this refresh finds the mv inactive already
                if (mv.isActive()) {
                    AlterMVJobExecutor.inactiveMvFromRefreshLocked(mv, inactiveReason);
                }
            } else if (mv.getPartitionInfo().isUnPartitioned()) {
                // NOTE: fixRelationship in replaceBaseTableInfos resolves the new base tables under the mv lock,
                // as the replay of this entry does.
                GlobalStateMgr.getCurrentState().getEditLog().logAlterMvBaseTableInfos(
                        AlterMaterializedViewBaseTableInfosLog.ofRedefinedBaseTables(db.getId(), mv.getId(),
                                newBaseTableInfos),
                        wal -> mv.replaceBaseTableInfos(newBaseTableInfos));
                // This run has read nothing yet and plans against the new base tables, so the reset of the version
                // map is not one it has to fence itself from, see MVVersionManager#persistRefreshScheme.
                mvContext.setVersionMapResetEpoch(mv.getVersionMapResetEpoch());
            } else {
                // The partition expressions stay bound to the current base tables, so keep those and stop using the
                // mv until its defined query reads them again, see AlterJobMgr#resolveActivate.
                inactiveReason = MaterializedViewExceptions.inactiveReasonForPartitionedMvBaseTablesRedefined(
                        MvUtils.formatBaseTableInfos(mv.getBaseTableInfos()),
                        MvUtils.formatBaseTableInfos(newBaseTableInfos));
                // a retry of this refresh finds the mv inactive already
                if (mv.isActive()) {
                    AlterMVJobExecutor.inactiveMvAndLog(mv, inactiveReason);
                }
            }
        } finally {
            locker.unLockTableWithIntensiveDbLock(db.getId(), mv.getId(), LockType.WRITE);
        }
        if (inactiveReason != null) {
            throw new DmlException(inactiveReason);
        }
    }

    private static Map<Table, PCellSortedSet> toTableKeyedRefreshPartitions(
            Map<BaseTableSnapshotInfo, PCellSortedSet> snapshotKeyed) {
        Map<Table, PCellSortedSet> result = Maps.newLinkedHashMap();
        snapshotKeyed.forEach((snapshotInfo, partitions) -> {
            Table table = snapshotInfo.getBaseTable();
            if (table != null) {
                result.put(table, partitions);
            }
        });
        return result;
    }

    /**
     * Prepare the statement and plan for mv refreshing, considering the partitions of ref table
     */
    private InsertStmt prepareRefreshPlan(PCellSortedSet mvToRefreshedPartitions,
                                          Map<Table, PCellSortedSet> refTableRefreshPartitions)
            throws AnalysisException, LockTimeoutException {
        // Prepare refresh connect context
        ConnectContext ctx = mvContext.getCtx();
        ctx.getAuditEventBuilder().reset();
        ctx.getAuditEventBuilder()
                .setTimestamp(System.currentTimeMillis())
                .setClientIp(mvContext.getRemoteIp())
                .setUser(ctx.getQualifiedUser())
                .setDb(ctx.getDatabase())
                .setWarehouse(ctx.getCurrentWarehouseName())
                .setQuerySource(QueryDetail.QuerySource.MV.name())
                .setCNGroup(ctx.getCurrentComputeResourceName());

        // Prepare refresh variables
        final Set<Table> baseTables = snapshotBaseTables.values()
                .stream()
                .map(BaseTableSnapshotInfo::getBaseTable)
                .collect(Collectors.toSet());
        changeDefaultConnectContextIfNeeded(ctx, baseTables);

        // Generate AST of insert statement
        InsertStmt insertStmt = null;
        try (Timer ignored = Tracers.watchScope("MVRefreshParser")) {
            insertStmt = generateInsertAst(ctx, mvToRefreshedPartitions, mv.getTaskDefinition());
        }

        PlannerMetaLocker locker = new PlannerMetaLocker(ctx, insertStmt);
        // The locker covers only internal tables, so resolving an external base table under it buys a connector
        // round trip (e.g. a JDBC getDb) with the lock held and no protection. Pre-resolve those relations here,
        // as StatementPlanner does; the locked analyzer reuses a pre-resolved external relation. The IVM branch
        // below regenerates the AST under the lock and so resolves its external tables there, as before.
        // The task run reuses this context across retries and batches, while only StatementPlanner#plan clears
        // what a pre-pass captured. Drop anything a previous attempt left (a lock timeout throws before the
        // locked analyzer consumed it), or its view bodies -- with external tables resolved back then -- would
        // be expanded here in place of the current ones.
        ctx.getPreResolvedState().clear();
        if (Config.enable_experimental_external_table_preparse) {
            try (Timer ignored = Tracers.watchScope("MVRefreshPreResolveExternalTables")) {
                new QueryAnalyzer(ctx).analyzeExternalTablesOnly(insertStmt);
            }
        }
        ExecPlan execPlan = null;
        // Planning may let go of the lock and take it back (the optimistic INSERT path); hold that to the same bound.
        locker.setAcquireTimeoutMs(Config.mv_refresh_try_lock_timeout_ms);
        if (!locker.tryLock(Config.mv_refresh_try_lock_timeout_ms, TimeUnit.MILLISECONDS)) {
            throw new LockTimeoutException(String.format("Materialized view %s.%s refresh failed: " +
                    "failed to acquire planner meta lock within %d ms when preparing refresh plan",
                    db.getFullName(), mv.getName(), Config.mv_refresh_try_lock_timeout_ms));
        }

        PCTPredicateBuilder predicateBuilder = new PCTPredicateBuilder(mvPctRefreshPartitioner);
        MVPCTRefreshPlanBuilder planBuilder = new MVPCTRefreshPlanBuilder(db, mv, mvContext, predicateBuilder);
        try {
            // An IVM MV's full rebuild must INSERT the rewritten query (hidden __ROW_ID__/__AGG_STATE
            // columns), re-derived inside the lock. Require BOTH an IVM mode AND the __ROW_ID__ schema:
            // mode alone misfires on a non-IVM AUTO MV, __ROW_ID__ alone on a PCT MV that merely outputs a
            // column named __ROW_ID__. Either misfire fails this terminal PCT refresh.
            if (mv.getCurrentRefreshMode().isIncrementalOrAuto() && mv.getRowIdStrategy() != null) {
                insertStmt = generateInsertAst(ctx, mvToRefreshedPartitions,
                        mv.getTaskDefinition(IvmRefreshDefinition.derive(ctx, mv)));
            }
            // Analyze and prepare a partition & Rebuild insert statement by
            // considering to-refresh partitions of ref tables/ mv
            try (Timer ignored = Tracers.watchScope("MVRefreshAnalyzer")) {
                insertStmt = planBuilder.analyzeAndBuildInsertPlan(insertStmt,
                        mvToRefreshedPartitions, refTableRefreshPartitions, ctx);
                // Must set execution id before StatementPlanner.plan
                ctx.setExecutionId(UUIDUtil.toTUniqueId(ctx.getQueryId()));
            }

            // Generate insert stmt's exec plan, make thread local ctx existed
            try (ConnectContext.ScopeGuard guard = ctx.bindScope(); Timer ignored = Tracers.watchScope("MVRefreshPlanner")) {
                ctx.getSessionVariable().setEnableInsertSelectExternalAutoRefresh(false); //already refreshed before
                execPlan = StatementPlanner.planInsertStmt(locker, insertStmt, ctx);
            } catch (PlannerMetaLocker.AcquireTimeoutException e) {
                // Same as the first acquisition timing out: the task run retries it as a lock failure.
                throw new LockTimeoutException(String.format("Materialized view %s.%s refresh failed: %s " +
                        "when planning the refresh", db.getFullName(), mv.getName(), e.getMessage()));
            }
        } finally {
            locker.unlock();
            // The IVM branch regenerates the AST, so the bodies captured above may never have been taken.
            ctx.getPreResolvedState().clear();
        }

        final InsertStmt finalInsertStmt = insertStmt;
        updateTaskRunStatus(status -> {
            MVTaskRunExtraMessage message = status.getMvTaskRunExtraMessage();
            if (message == null) {
                return;
            }

            // update plan builder message
            Map<String, String> planBuildMessage = planBuilder.getPlanBuilderMessage();
            if (planBuildMessage != null) {
                logger.info("MV Refresh PlanBuilderMessage: {}", planBuildMessage);
                message.setPlanBuilderMessage(planBuildMessage);
                // record the plan builder message
                Tracers.record("MVRefreshPlanBuilderInfo", planBuildMessage.toString());
            }

            final String refreshedSql = finalInsertStmt != null ? AstToSQLBuilder.buildSimple(finalInsertStmt) : "";
            // update mv refresh definition
            if (!Strings.isNullOrEmpty(refreshedSql)) {
                // Remove line separator and shrink to MAX_FIELD_VARCHAR_LENGTH-1 which is defined in the TaskRunsSystemTable.java
                String query = LogUtil.removeLineSeparator(refreshedSql);
                status.setDefinition(MvUtils.shrinkToSize(query, SystemTable.MAX_FIELD_VARCHAR_LENGTH - 1));
            }
        });

        QueryDebugOptions debugOptions = ctx.getSessionVariable().getQueryDebugOptions();
        // log the final mv refresh plan for each refresh for better trace and debug
        if (logger.isDebugEnabled() || debugOptions.isEnableQueryTraceLog()) {
            logger.info("MV Refresh Final Plan\nMV PartitionsToRefresh: {}\nBase PartitionsToScan: {}\n" +
                            "Insert Plan:\n{}",
                    mvToRefreshedPartitions, refTableRefreshPartitions,
                    execPlan != null ? execPlan.getExplainString(StatementBase.ExplainLevel.VERBOSE) : "");
        } else {
            logger.info("MV Refresh Final Plan, MV PartitionsToRefresh: {}, Base PartitionsToScan: {}",
                    mvToRefreshedPartitions, refTableRefreshPartitions);
        }

        mvContext.setExecPlan(execPlan);
        return insertStmt;
    }

    @Override
    public boolean generateNextTaskRunIfNeeded() {
        if (!mvContext.hasNextBatchPartition() || mvContext.getTaskRun().isKilled()) {
            return false;
        }

        TaskManager taskManager = GlobalStateMgr.getCurrentState().getTaskManager();
        Map<String, String> properties = mvContext.getProperties();
        long mvId = Long.parseLong(properties.get(MV_ID));
        String taskName = TaskBuilder.getMvTaskName(mvId);
        Map<String, String> newProperties = Maps.newHashMap();
        for (Map.Entry<String, String> proEntry : properties.entrySet()) {
            // skip uncopyable properties: partition_values/... which only can be set specifically.
            if (proEntry.getKey() == null || proEntry.getValue() == null
                    || MV_UNCOPYABLE_PROPERTIES.contains(proEntry.getKey())) {
                continue;
            }
            newProperties.put(proEntry.getKey(), proEntry.getValue());
        }
        PartitionInfo partitionInfo = mv.getPartitionInfo();
        if (partitionInfo.isListPartition()) {
            //TODO: partition values may be too long, need to be optimized later.
            newProperties.put(TaskRun.PARTITION_VALUES, mvContext.getNextPartitionValues());
        } else {
            newProperties.put(TaskRun.PARTITION_START, mvContext.getNextPartitionStart());
            newProperties.put(TaskRun.PARTITION_END, mvContext.getNextPartitionEnd());
        }
        String startTaskRunId = getStartTaskRunId();
        if (startTaskRunId != null) {
            newProperties.put(TaskRun.START_TASK_RUN_ID, startTaskRunId);
            // Propagate pinned-job identity so the next batch runs in pinned mode and is not merged
            // with other jobs' batches by TaskRunManager. Omitted for pure PCT to preserve merging.
            if (isPinnedMode()) {
                newProperties.put(TaskRun.PINNED_REFRESH_JOB_ID, startTaskRunId);
            }
        }
        // Seed the batch's first-run start on the leader's spawn; later runs already carry it via the property copy above.
        // A partial-request leader seeds 0 so no run in its chain confirms whole-MV freshness.
        if (!newProperties.containsKey(TaskRun.MV_FRESHNESS_BASELINE_TIME) && mvContext.getStatus() != null) {
            long processStartTime = mvContext.getStatus().getProcessStartTime();
            newProperties.put(TaskRun.MV_FRESHNESS_BASELINE_TIME,
                    mvRefreshParams.isCompleteRefresh() && processStartTime > 0
                            && !mvContext.isPartitionLimitExcludedPartitions()
                            ? String.valueOf(processStartTime) : "0");
        }
        TaskRun.seedVersionMapResetEpoch(newProperties, mvContext.getVersionMapResetEpoch());
        // Seeded by the first run only, later runs carry it via the property copy above.
        if (!newProperties.containsKey(TaskRun.MV_NON_REF_TABLE_FINGERPRINT)) {
            Set<Long> refBaseTableIds = mv.getRefBaseTablePartitionColumns().keySet().stream()
                    .map(Table::getId)
                    .collect(Collectors.toSet());
            String fingerprint = MVVersionManager.nonRefTableFingerprint(snapshotBaseTables, refBaseTableIds);
            if (fingerprint != null) {
                newProperties.put(TaskRun.MV_NON_REF_TABLE_FINGERPRINT, fingerprint);
            }
        }
        TaskRun.seedRefreshJobProcessStartTime(newProperties, mvContext.getStatus());
        // warehouse
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_WAREHOUSE)) {
            newProperties.put(PropertyAnalyzer.PROPERTIES_WAREHOUSE, properties.get(PropertyAnalyzer.PROPERTIES_WAREHOUSE));
        }
        updateTaskRunStatus(status -> {
            MVTaskRunExtraMessage extraMessage = status.getMvTaskRunExtraMessage();
            extraMessage.setNextPartitionStart(mvContext.getNextPartitionStart());
            extraMessage.setNextPartitionEnd(mvContext.getNextPartitionEnd());
            extraMessage.setNextPartitionValues(mvContext.getNextPartitionValues());
        });

        // Partition refreshing task run should have the HIGHER priority, and be scheduled before other tasks
        // Otherwise this round of partition refreshing would be staved and never got finished
        ExecuteOption executeOption = mvContext.getExecuteOption();
        int priority = executeOption.getPriority() > Constants.TaskRunPriority.LOWEST.value() ?
                executeOption.getPriority() : Constants.TaskRunPriority.HIGHER.value();
        ExecuteOption option = new ExecuteOption(priority, true, newProperties);
        if (mvContext.getStatus() != null) {
            option.setSubmitUser(mvContext.getStatus().getSubmitUser());
        }
        logger.info("[MV] Generate a task to refresh next batches of partitions for MV {}-{}, start={}, end={}, " +
                        "priority={}, properties={}", mv.getName(), mv.getId(),
                mvContext.getNextPartitionStart(), mvContext.getNextPartitionEnd(), priority, newProperties);

        if (properties.containsKey(TaskRun.IS_TEST) && properties.get(TaskRun.IS_TEST).equalsIgnoreCase("true")) {
            // for testing
            TaskRun taskRun = TaskRunBuilder
                    .newBuilder(taskManager.getTask(taskName))
                    .properties(option.getTaskRunProperties())
                    .setExecuteOption(option)
                    .build();
            nextTaskRun = taskRun;
            return true;
        }
        // Report the job as continued only if the successor run was accepted; a rejected submit (e.g. queue
        // full) means no successor runs, so the current run stays the job's terminal run.
        return taskManager.executeTask(taskName, option).getStatus() == SubmitResult.SubmitStatus.SUBMITTED;
    }

    @Override
    public boolean hasNextBatchRun() {
        return mvContext.hasNextBatchPartition();
    }

    @VisibleForTesting
    public Map<Long, BaseTableSnapshotInfo> getSnapshotBaseTables() {
        return snapshotBaseTables;
    }

    @Override
    public BaseTableSnapshotInfo buildBaseTableSnapshotInfo(BaseTableInfo baseTableInfo, Table table) {
        return new PCTTableSnapshotInfo(baseTableInfo, table);
    }

    public MVPCTRefreshPartitioner getMvPctRefreshPartitioner() {
        return mvPctRefreshPartitioner;
    }

    @Override
    public void updateVersionMeta(ExecPlan execPlan,
                                  PCellSortedSet mvRefreshedPartitions,
                                  Map<BaseTableSnapshotInfo, PCellSortedSet> refTableAndPartitionNames) {
        final String startTaskRunId = getStartTaskRunId();
        final boolean isLastBatch = !mvContext.hasNextBatchPartition();

        // Promote TVR only on the last batch, and only when we still own the pending state — a
        // newer job that overwrote the owner must not have its delta replaced by ours.
        Map<BaseTableInfo, TvrVersionRange> tvrMap = Maps.newHashMap();
        if (isLastBatch) {
            MaterializedView.AsyncRefreshContext ctxBefore = mv.getRefreshScheme().getAsyncRefreshContext();
            if (ownsPinningState(ctxBefore, startTaskRunId)) {
                tvrMap = ctxBefore.getTempBaseTableInfoTvrDeltaMap();
            } else {
                logger.warn("Skip TVR promotion: pinning owner={}, startTaskRunId={}",
                        ctxBefore.getTempTvrOwnerStartTaskRunId(), startTaskRunId);
            }
        }
        // updatePCTMeta swaps the refresh scheme on the MV via copy-on-write + editlog replay,
        // so re-read AsyncRefreshContext after this call — the previous reference is detached.
        updatePCTMeta(execPlan, pctMVToRefreshedPartitions, pctRefTableRefreshPartitions, tvrMap);

        // Clear only if we still own it (defence-in-depth behind the early-SKIP in
        // getProcessExecPlan); otherwise a stale batch would wipe a newer job's pending state.
        if (isLastBatch) {
            try {
                MVRefreshPinState.updateTempTvrState(mv, ctxAfter -> {
                    if (ownsPinningState(ctxAfter, startTaskRunId)) {
                        ctxAfter.clearTempBaseTableInfoTvrDeltaState();
                    } else {
                        logger.warn("Skip clearTempBaseTableInfoTvrDeltaState: pinning owner={}, startTaskRunId={}",
                                ctxAfter.getTempTvrOwnerStartTaskRunId(), startTaskRunId);
                    }
                });
            } catch (LockTimeoutException e) {
                // The write is committed; a slot left owned is what a run that fails after its write leaves too.
                logger.warn("Skip clearTempBaseTableInfoTvrDeltaState: {}", e.getMessage());
            }
        }
    }

    // True when the pinning slot is either unowned or owned by the current job — safe to mutate.
    private static boolean ownsPinningState(MaterializedView.AsyncRefreshContext ctx, String startTaskRunId) {
        String owner = ctx.getTempTvrOwnerStartTaskRunId();
        return owner == null || owner.equals(startTaskRunId);
    }
}
