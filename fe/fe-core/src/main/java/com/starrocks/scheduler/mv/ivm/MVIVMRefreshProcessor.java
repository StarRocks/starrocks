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
// limitations under the License

package com.starrocks.scheduler.mv.ivm;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Joiner;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import com.google.common.collect.Multimap;
import com.starrocks.catalog.BaseTableInfo;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.MaterializedViewExceptions;
import com.starrocks.common.profile.Timer;
import com.starrocks.common.profile.Tracers;
import com.starrocks.common.tvr.TvrTableDelta;
import com.starrocks.common.tvr.TvrTableDeltaTrait;
import com.starrocks.common.tvr.TvrTableSnapshot;
import com.starrocks.common.tvr.TvrVersion;
import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.common.util.PropertyAnalyzer;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.common.util.concurrent.lock.LockTimeoutException;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.exception.TvrAncestryBrokenException;
import com.starrocks.metric.IMaterializedViewMetricsEntity;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.QueryDetail;
import com.starrocks.qe.SessionVariable;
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
import com.starrocks.scheduler.mv.pct.PCTPredicateBuilder;
import com.starrocks.scheduler.persist.MVTaskRunExtraMessage;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.MetadataMgr;
import com.starrocks.sql.StatementPlanner;
import com.starrocks.sql.analyzer.Analyzer;
import com.starrocks.sql.analyzer.AnalyzerUtils;
import com.starrocks.sql.analyzer.PlannerMetaLocker;
import com.starrocks.sql.analyzer.QueryAnalyzer;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.analyzer.mv.IVMAnalyzer;
import com.starrocks.sql.analyzer.mv.IvmRefreshDefinition;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.SelectList;
import com.starrocks.sql.ast.SelectListItem;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.SubqueryRelation;
import com.starrocks.sql.ast.TableRelation;
import com.starrocks.sql.ast.expression.CompoundPredicate;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.IsNullPredicate;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.common.PCellSortedSet;
import com.starrocks.sql.common.PCellUtils;
import com.starrocks.sql.optimizer.rule.transformation.materialization.MvUtils;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.transaction.GlobalTransactionMgr;
import com.starrocks.transaction.TransactionState;
import com.starrocks.transaction.TransactionStatus;
import org.apache.commons.collections4.CollectionUtils;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.starrocks.scheduler.TaskRun.MV_ID;
import static com.starrocks.scheduler.TaskRun.MV_UNCOPYABLE_PROPERTIES;

/**
 * Incremental View Materialization (IVM) based MV refresh processor:
 * - Collect base table changed snapshot infos.
 * - Build an incremental refresh plan based on the changed version ranges of base tables.
 * - Execute the refresh plan to update the materialized view.
 */
public final class MVIVMRefreshProcessor extends MVRefreshProcessor {
    // Per-call buffer: stores TVR deltas computed in getProcessExecPlan(), consumed in execProcessExecPlan().
    // NOT the editlog-persisted temp map (that is AsyncRefreshContext.tempBaseTableInfoTvrDeltaMap).
    private final Map<BaseTableInfo, TvrVersionRange> stagedTvrDeltaMap = Maps.newConcurrentMap();
    // whether the next task run is needed
    private boolean hasNextTaskRun = false;
    // Whether this run's write became visible in time: only then does the run record its versions and freshness.
    private boolean writeVisible = true;

    public MVIVMRefreshProcessor(Database db, MaterializedView mv,
                                 MvTaskRunContext mvContext,
                                 IMaterializedViewMetricsEntity mvEntity,
                                 MaterializedView.RefreshMode refreshMode) {
        super(db, mv, mvContext, mvEntity, refreshMode, MVIVMRefreshProcessor.class);
    }

    @Override
    public ProcessExecPlan getProcessExecPlan(TaskRunContext taskRunContext) throws Exception {
        if (!mvRefreshParams.isCompleteRefresh()) {
            throw new SemanticException("IVM based refresh only supports complete refresh, but got partial refresh");
        }
        // Reset per-call buffer to prevent accumulation across retries within the same task run
        // (processor instance is reused by retryProcessTaskRun).
        this.stagedTvrDeltaMap.clear();
        this.writeVisible = true;
        waitForCommittedMvTransactionsVisible();
        mvPctRefreshSynchronizer.syncAndCheckPCTPartitions();

        // collect change snapshots
        try (Timer ignored = Tracers.watchScope("MVRefreshCheckChangedVersionRanges")) {
            final Map<BaseTableInfo, TvrVersionRange> mvTvrVersionRangeMap =
                    mv.getRefreshScheme().getAsyncRefreshContext().getBaseTableInfoTvrVersionRangeMap();
            for (BaseTableSnapshotInfo snapshotInfo : snapshotBaseTables.values()) {
                TvrVersionRange changedVersionRange =
                        getBaseTableChangedVersionRange(snapshotInfo, mvTvrVersionRangeMap, currentRefreshMode);
                logger.info("Base table: {}, changed version range: {}",
                        snapshotInfo.getBaseTableInfo().getTableName(), changedVersionRange);
                // collect changed version range
                TvrTableSnapshotInfo tvrTableSnapshotInfo = (TvrTableSnapshotInfo) snapshotInfo;

                stagedTvrDeltaMap.put(snapshotInfo.getBaseTableInfo(), changedVersionRange);
                // update the snapshot info with the changed version range
                tvrTableSnapshotInfo.setTvrSnapshot(changedVersionRange);
            }
        }
        boolean isTaskRunSkipped = snapshotBaseTables.values().stream()
                .map(snapshotInfo -> (TvrTableSnapshotInfo) snapshotInfo)
                .map(TvrTableSnapshotInfo::getTvrSnapshot)
                .allMatch(TvrVersionRange::isEmpty);
        if (isTaskRunSkipped) {
            logger.info("No base table has changed, skip the refresh for materialized view: {}", mv.getName());
            if (!mvContext.isExplain()) {
                recordVersionsLeftUnrecorded();
            }
            // No base-table change means the MV is confirmed fresh as of this run's start.
            confirmFreshness();
            // Every delta here is a point range (from == to): the window records that the
            // bookmark had caught up with the base table head.
            recordImvSourceRangesOnTaskRun();
            // IVM rejects partial refresh above, so the whole MV is fresh, not just a range.
            return ProcessExecPlan.skipped(ProcessExecPlan.SkipReason.MV_UP_TO_DATE);
        }

        try (Timer ignored = Tracers.watchScope("MVRefreshCheckMVToRefreshPartitions")) {
            try {
                // IVM refreshes all changed partitions via TVR delta (not limited by partition_refresh_number),
                // so pass skipBatchFilter=true to record complete PCT metadata without truncation.
                mvPctRefreshSynchronizer.updatePCTToRefreshMetas(/* skipBatchFilter */ true);
            } catch (Exception e) {
                // if the check failed, we should not throw exception here
                // because this check only affects pct-based refresh rather than ivm-based mv refresh.
                logger.warn("Failed to collect PCT metadata for materialized view: {}, error: {}",
                        mv.getName(), e.getMessage(), e);
            }
        }

        InsertStmt insertStmt = null;
        try (Timer ignored = Tracers.watchScope("MVRefreshPrepareRefreshPlan")) {
            insertStmt = prepareRefreshPlan();
        }
        recordImvSourceRangesOnTaskRun();
        return ProcessExecPlan.success(mvContext.getExecPlan(), insertStmt);
    }

    /**
     * A refresh insert may return once committed, before it is visible, and its window is recorded at commit. Planning
     * before it is visible reads the view without it, so a merge with the view's stored state drops that window.
     */
    private void waitForCommittedMvTransactionsVisible() {
        GlobalTransactionMgr txnMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
        if (!txnMgr.existCommittedTxns(db.getId(), mv.getId(), null)) {
            return;
        }
        long timeoutMs = Config.mv_incremental_refresh_wait_visible_timeout_ms;
        long startMs = System.currentTimeMillis();
        try (Timer ignored = Tracers.watchScope("MVRefreshWaitCommittedTxnsVisible")) {
            do {
                if (mvContext.getTaskRun() != null && mvContext.getTaskRun().isKilled()) {
                    throw new MvPublishPendingException(String.format("Refresh of materialized view %s was " +
                            "cancelled while waiting for its committed transactions to become visible", mv.getName()));
                }
                long remainingMs = startMs + timeoutMs - System.currentTimeMillis();
                if (remainingMs <= 0) {
                    throw new MvPublishPendingException(String.format("Materialized view %s still has committed " +
                            "transactions that are not visible after %d ms, see %s; the next refresh tries again",
                            mv.getName(), timeoutMs, "mv_incremental_refresh_wait_visible_timeout_ms"));
                }
                try {
                    Thread.sleep(Math.min(remainingMs, 100));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new MvPublishPendingException(String.format("Refresh of materialized view %s was " +
                            "interrupted while waiting for its committed transactions to become visible", mv.getName()));
                }
            } while (txnMgr.existCommittedTxns(db.getId(), mv.getId(), null));
        }
        logger.info("Waited {} ms for the committed transactions of materialized view {} to become visible",
                System.currentTimeMillis() - startMs, mv.getName());
    }

    /**
     * The insert may return once its write is committed, before it is visible. Queries take an MV partition as fresh
     * when the version map records the base versions it was refreshed to, so the run records them, and the view's
     * freshness, only once the write is visible. A run that waits in vain leaves them to a later refresh.
     */
    private boolean waitForWriteVisible(long txnId) {
        TransactionState txn = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                .getTransactionState(db.getId(), txnId);
        if (txn == null || (txn.getTransactionStatus() != TransactionStatus.COMMITTED
                && txn.getTransactionStatus() != TransactionStatus.VISIBLE)) {
            return true;
        }
        long timeoutMs = Config.mv_incremental_refresh_wait_visible_timeout_ms;
        long startMs = System.currentTimeMillis();
        try (Timer ignored = Tracers.watchScope("MVRefreshWaitWriteVisible")) {
            // The latch is released once the publish has updated the partitions, not when the status turns VISIBLE.
            while (!txn.waitTransactionVisible(100, TimeUnit.MILLISECONDS)) {
                boolean killed = mvContext.getTaskRun() != null && mvContext.getTaskRun().isKilled();
                if (killed || System.currentTimeMillis() - startMs >= timeoutMs) {
                    logger.warn("The write of materialized view {} in transaction {} is not visible after {} ms, see " +
                                    "mv_incremental_refresh_wait_visible_timeout_ms; its versions are left to a later " +
                                    "refresh, and queries take the partitions it wrote as stale until then",
                            mv.getName(), txnId, System.currentTimeMillis() - startMs);
                    return false;
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
        return true;
    }

    /**
     * A run whose write was not visible in time left its versions unrecorded, and a run that reads no change has no
     * write to record them with. No base table changed since the view's last write, which is visible by now (waited
     * for above), so the partitions the version map still takes as changed hold the base tables as they are.
     */
    private void recordVersionsLeftUnrecorded() {
        try (Timer ignored = Tracers.watchScope("MVRefreshRecordVersionsLeftUnrecorded")) {
            mvPctRefreshSynchronizer.updatePCTToRefreshMetas(/* skipBatchFilter */ true);
            if (PCellUtils.isNotEmpty(pctMVToRefreshedPartitions)) {
                updatePCTMeta(null, pctMVToRefreshedPartitions, pctRefTableRefreshPartitions, Maps.newHashMap());
            }
        } catch (Exception e) {
            logger.warn("Failed to record the versions left unrecorded for materialized view: {}, error: {}",
                    mv.getName(), e.getMessage(), e);
        }
    }

    @Override
    public void confirmFreshness() {
        if (writeVisible) {
            super.confirmFreshness();
        }
    }

    /**
     * Record the staged TVR version range and snapshot commit times per base table on the task
     * run's extra message, surfaced via information_schema.task_runs.EXTRA_MESSAGE.
     * Only call this where IVM planning can no longer fail: a planning failure makes the hybrid
     * processor fall back to PCT, and a range recorded before that point is left behind stale. So
     * either after prepareRefreshPlan(), or on the skip path, which returns without planning.
     */
    private void recordImvSourceRangesOnTaskRun() {
        updateTaskRunStatus(status -> {
            Map<String, Map<String, String>> versionRanges = Maps.newHashMap();
            Map<String, Map<String, String>> timestampRanges = Maps.newHashMap();
            for (BaseTableSnapshotInfo snapshotInfo : snapshotBaseTables.values()) {
                TvrVersionRange delta = ((TvrTableSnapshotInfo) snapshotInfo).getTvrSnapshot();
                if (delta == null) {
                    continue;
                }
                BaseTableInfo baseTableInfo = snapshotInfo.getBaseTableInfo();
                String tableFullName = baseTableInfo.getReadableString();
                // TvrVersion.toString() renders the MIN/MAX sentinels as "MIN"/"MAX"
                versionRanges.put(tableFullName, ImmutableMap.of(
                        "start", delta.from().toString(),
                        "end", delta.to().toString()));
                timestampRanges.put(tableFullName,
                        resolveCommitTimeRange(baseTableInfo.getDbName(), snapshotInfo.getBaseTable(), delta));
            }
            MVTaskRunExtraMessage extraMessage = status.getMvTaskRunExtraMessage();
            extraMessage.setImvSourceVersionRange(versionRanges);
            extraMessage.setImvSourceTimestampRange(timestampRanges);
        });
    }

    private static Map<String, String> resolveCommitTimeRange(String dbName, Table table, TvrVersionRange delta) {
        Map<String, String> commitTimes = Maps.newLinkedHashMap();
        MetadataMgr metadataMgr = GlobalStateMgr.getCurrentState().getMetadataMgr();
        delta.start().flatMap(version -> metadataMgr.getVersionCommitTimeMillis(dbName, table, version))
                .ifPresent(time -> commitTimes.put("start", String.valueOf(time)));
        delta.end().flatMap(version -> metadataMgr.getVersionCommitTimeMillis(dbName, table, version))
                .ifPresent(time -> commitTimes.put("end", String.valueOf(time)));
        return commitTimes;
    }

    @Override
    public Constants.TaskRunState execProcessExecPlan(TaskRunContext taskRunContext,
                                                      ProcessExecPlan processExecPlan,
                                                      MVRefreshExecutor executor) throws Exception {
        final InsertStmt insertStmt = processExecPlan.insertStmt();
        final ExecPlan execPlan = processExecPlan.execPlan();
        final ConnectContext ctx = mvContext.getCtx();

        // Scope enable_ivm_refresh around executor.executePlan so
        // InsertLoadTxnCallbackFactory registers the TVR-persistence callback.
        boolean prevIvmEnabled = ctx.getSessionVariable().isEnableIVMRefresh();
        String prevTvrTargetMvId = ctx.getSessionVariable().getTvrTargetMvId();
        String prevTvrStagingOwner = ctx.getTvrStagingOwner();
        String owner = mvContext.getStatus().getStartTaskRunId();
        ctx.getSessionVariable().setEnableIVMRefresh(true);
        ctx.getSessionVariable().setTvrTargetMvid(GsonUtils.GSON.toJson(mv.getMvId()));
        ctx.setTvrStagingOwner(owner);
        try {
            try (Timer ignored = Tracers.watchScope("MVRefreshMaterializedView")) {
                logger.info("staged tvr delta map: {}", stagedTvrDeltaMap);
                MVRefreshPinState.updateTempTvrState(mv, mvRefreshContext ->
                        mvRefreshContext.replaceTempBaseTableInfoTvrDeltaMap(owner, stagedTvrDeltaMap));
                executor.executePlan(execPlan, insertStmt);
            }

            writeVisible = waitForWriteVisible(insertStmt.getTxnId());
            if (writeVisible) {
                try (Timer ignored = Tracers.watchScope("MVRefreshUpdateMeta")) {
                    updatePCTMeta(execPlan, pctMVToRefreshedPartitions, pctRefTableRefreshPartitions,
                            Maps.newHashMap());
                }
            }

            return Constants.TaskRunState.SUCCESS;
        } finally {
            ctx.getSessionVariable().setEnableIVMRefresh(prevIvmEnabled);
            ctx.getSessionVariable().setTvrTargetMvid(prevTvrTargetMvId);
            ctx.setTvrStagingOwner(prevTvrStagingOwner);
        }
    }

    @Override
    public void updateVersionMeta(ExecPlan execPlan,
                                  PCellSortedSet mvRefreshedPartitions,
                                  Map<BaseTableSnapshotInfo, PCellSortedSet> refTableAndPartitionNames) {
        // ivm's meta has already been commited in the transaction of executing the plan,
        // update the meta for pct-based refresh
        try {
            updatePCTMeta(execPlan, pctMVToRefreshedPartitions, pctRefTableRefreshPartitions, Maps.newHashMap());
        } catch (Exception e) {
            // if the update meta failed, we should not throw exception here
            // because this meta-update only affects pct-based refresh rather than ivm-based mv refresh, which means only
            // affect mv rewrite only.
            logger.warn("Failed to update meta for materialized view: {}, error: {}",
                    mv.getName(), e.getMessage(), e);
        }
    }

    public TvrTableDelta getBaseTableChangedVersionRange(BaseTableSnapshotInfo snapshotInfo,
                                                         Map<BaseTableInfo, TvrVersionRange> mvTvrVersionRangeMap,
                                                         MaterializedView.RefreshMode refreshMode) {
        final BaseTableInfo baseTableInfo = snapshotInfo.getBaseTableInfo();
        final Table snapshotTable = snapshotInfo.getBaseTable();
        final TvrTableDelta maxTvrDelta = getBaseTableMaxChangedDelta(snapshotInfo, mvTvrVersionRangeMap);
        // if no change, return empty
        if (maxTvrDelta.isEmpty()) {
            return maxTvrDelta;
        }

        if (maxTvrDelta.start().isEmpty() && mv.getCurrentRefreshMode().isIncrementalOrAuto()) {
            // No TVR baseline. The hybrid processor catches this and falls back to PCT to
            // rebuild the baseline; on the pure IVM path it propagates as a hard failure.
            throw new SemanticException("No checkpoint found for base table: %s.%s during IVM planning",
                    baseTableInfo.getDbName(), baseTableInfo.getTableName());
        }

        // check the delta traits between the max delta
        List<TvrTableDeltaTrait> tableDeltaTraits;
        try {
            tableDeltaTraits = GlobalStateMgr.getCurrentState().getMetadataMgr()
                    .listTableDeltaTraits(baseTableInfo.getDbName(), snapshotTable,
                            maxTvrDelta.fromSnapshot(), maxTvrDelta.toSnapshot());
        } catch (StarRocksConnectorException e) {
            if (isAncestryBrokenError(e)) {
                throw new SemanticException(formatNonAppendOnlyBreakingError(
                        String.format("snapshot ancestry broken for base table %s.%s (%s)",
                                baseTableInfo.getDbName(), baseTableInfo.getTableName(), e.getMessage())),
                        e);
            }
            throw e;
        }
        if (CollectionUtils.isEmpty(tableDeltaTraits)) {
            logger.warn("No tvr delta traits found for base table: {}, db: {}", baseTableInfo.getTableName(),
                    baseTableInfo.getDbName());
            throw new SemanticException(formatNonAppendOnlyBreakingError(
                    String.format("no tvr delta traits found for base table %s.%s",
                            baseTableInfo.getDbName(), baseTableInfo.getTableName())));
        }
        // check whether the last delta trait is equal to the max delta
        TvrTableDeltaTrait lastTvrDeltaTrait = tableDeltaTraits.get(tableDeltaTraits.size() - 1);
        TvrTableSnapshot lastTvrDeltaSnapshot = lastTvrDeltaTrait.getTvrDelta().toSnapshot();
        if (!lastTvrDeltaSnapshot.equals(maxTvrDelta.toSnapshot())) {
            logger.warn("The last tvr delta snapshot: {} is not equal to the max tvr delta snapshot: {}",
                    lastTvrDeltaSnapshot, maxTvrDelta.toSnapshot());
            throw new SemanticException(formatNonAppendOnlyBreakingError(
                    String.format("tvr delta lineage inconsistent for base table %s.%s "
                                    + "(last delta snapshot %s != max delta snapshot %s)",
                            baseTableInfo.getDbName(), baseTableInfo.getTableName(),
                            lastTvrDeltaSnapshot, maxTvrDelta.toSnapshot())));
        }
        for (TvrTableDeltaTrait deltaTrait : tableDeltaTraits) {
            if (!deltaTrait.isAppendOnly()) {
                if (refreshMode.isIncremental()) {
                    throw new SemanticException(formatNonAppendOnlyBreakingError(
                            String.format("non-append-only change on base table %s.%s (delta: %s)",
                                    baseTableInfo.getDbName(), baseTableInfo.getTableName(), deltaTrait)));
                } else {
                    logger.info("TvrTableDeltaTrait is not append-only for base table: {}, db: {}, delta:{}, " +
                                    "use the max tvr delta instead", baseTableInfo.getTableName(),
                            baseTableInfo.getDbName(), deltaTrait);
                }
            }
        }
        if (isGenerateNextTaskRun()) {
            return getBaseTableChangedDeltaAdaptive(baseTableInfo, tableDeltaTraits, maxTvrDelta);
        } else {
            logger.info("Base table: {}, db: {}, use the max tvr delta: {} for sync refresh",
                    baseTableInfo.getTableName(), baseTableInfo.getDbName(), maxTvrDelta);
            return maxTvrDelta;
        }
    }

    private static boolean isAncestryBrokenError(StarRocksConnectorException e) {
        if (e instanceof TvrAncestryBrokenException) {
            return true;
        }
        // Older connectors (like Iceberg) send this as plain text, not the typed error above.
        // TODO(IVM): move them to TvrAncestryBrokenException, then delete this text check.
        String message = e.getMessage();
        return message != null && message.contains("is not a parent ancestor");
    }

    private String formatNonAppendOnlyBreakingError(String reasonFragment) {
        return String.format(
                "Cannot incrementally refresh materialized view %s: %s. "
                        + "INCREMENTAL materialized views %s "
                        + "(DELETE / OVERWRITE / DROP PARTITION / snapshot expiration / table replacement). %s",
                mv.getName(), reasonFragment, MaterializedViewExceptions.FE_NON_APPEND_ONLY_MARKER,
                MaterializedViewExceptions.recoverByRebuildHint(db.getFullName(), mv.getName()));
    }

    public TvrTableDelta getBaseTableMaxChangedDelta(BaseTableSnapshotInfo snapshotInfo,
                                                     Map<BaseTableInfo, TvrVersionRange> mvTvrVersionRangeMap) {
        Table snapshotTable = snapshotInfo.getBaseTable();
        BaseTableInfo baseTableInfo = snapshotInfo.getBaseTableInfo();
        Optional<Table> optTable = MvUtils.getTableWithIdentifier(baseTableInfo);
        if (optTable.isEmpty()) {
            throw new SemanticException("Base table %s.%s does not exist",
                    baseTableInfo.getDbName(), baseTableInfo.getTableName());
        }
        if (!IVMAnalyzer.isTableTypeIVMSupported(snapshotTable.getType())) {
            throw new SemanticException(String.format("Only support %s tables for MVIVMBasedRefreshProcessor, " +
                            "but got: %s", Joiner.on(",").join(IVMAnalyzer.SUPPORTED_TABLE_TYPES),
                    snapshotTable.getType()));
        }
        // For now, we always refresh the latest snapshot from the last refresh.
        // current tvr snapshot
        TvrVersionRange currentTvrSnapshot = pinState().acquireSnapshot(baseTableInfo, snapshotTable);
        if (currentTvrSnapshot == null || !(currentTvrSnapshot instanceof TvrTableSnapshot)) {
            logger.warn("Current tvr snapshot is null for base table: {}, db: {}",
                    baseTableInfo.getTableName(), baseTableInfo.getDbName());
            throw new SemanticException("Current tvr snapshot is null for base table: %s.%s",
                    baseTableInfo.getDbName(), baseTableInfo.getTableName());
        }
        if (currentTvrSnapshot.to.isMax()) {
            throw new SemanticException("Current tvr snapshot is max for base table: %s.%s, "
                            + "this means the table is empty or not ready for refresh",
                    baseTableInfo.getDbName(), baseTableInfo.getTableName());
        }
        TvrVersion currentVersion = currentTvrSnapshot.to;
        if (!mvTvrVersionRangeMap.containsKey(baseTableInfo)) {
            // mv has not refreshed yet, so we need to refresh it
            logger.info("Materialized view {} does not have a tvr version range for base table: {}, "
                            + "current tvr snapshot: {}, so we need to refresh it",
                    mv.getName(), baseTableInfo.getTableName(), currentTvrSnapshot);
            return TvrTableDelta.of(TvrVersion.MIN, currentVersion);
        }

        TvrVersionRange beforeTvrVersionRange = mvTvrVersionRangeMap.get(baseTableInfo);
        logger.info("Base table: {}, before tvr version range: {}, current tvr snapshot: {}",
                baseTableInfo.getTableName(), beforeTvrVersionRange, currentTvrSnapshot);
        if (beforeTvrVersionRange == null || !(beforeTvrVersionRange instanceof TvrTableSnapshot)) {
            throw new SemanticException("Materialized view " + mv.getName()
                    + " does not have a valid tvr version range for base table: " + baseTableInfo.getTableName());
        }
        TvrVersion beforeVersion = beforeTvrVersionRange.to;
        if (beforeVersion.equals(currentVersion)) {
            // no change, so we can skip the refresh
            logger.info("Base table {} has not changed, skip to refresh", baseTableInfo.getTableName());
            return TvrTableDelta.of(beforeVersion, currentVersion);
        }
        return TvrTableDelta.of(beforeVersion, currentVersion);
    }

    public boolean isGenerateNextTaskRun() {
        if (Config.mv_max_rows_per_refresh <= 0) {
            return false;
        }
        // for sync refresh, we always use the max changed delta
        ExecuteOption executeOption = mvContext.getExecuteOption();
        boolean isSyncRefresh = executeOption != null && executeOption.getIsSync();
        return !isSyncRefresh;
    }

    // TODO: We may introduce a smarter way to determine which incremental snapshot to refresh later.
    private TvrTableDelta getBaseTableChangedDeltaAdaptive(BaseTableInfo baseTableInfo,
                                                           List<TvrTableDeltaTrait> tableDeltaTraits,
                                                           TvrTableDelta maxTvrDelta) {
        AdaptiveDelta adaptive = computeAdaptiveDelta(baseTableInfo, tableDeltaTraits, maxTvrDelta,
                Config.mv_max_rows_per_refresh, Config.mv_max_bytes_per_refresh);
        hasNextTaskRun |= adaptive.hasNext;
        logger.info("Base table: {}, db: {}, max tvr delta: {}, adaptive tvr delta: {}, hasNextTaskRun: {}",
                baseTableInfo.getTableName(), baseTableInfo.getDbName(), maxTvrDelta, adaptive.delta, hasNextTaskRun);
        return adaptive.delta;
    }

    @VisibleForTesting
    static AdaptiveDelta computeAdaptiveDelta(BaseTableInfo baseTableInfo,
                                              List<TvrTableDeltaTrait> tableDeltaTraits,
                                              TvrTableDelta maxTvrDelta, long maxRows, long maxBytes) {
        TvrTableSnapshot fromSnapshot = maxTvrDelta.fromSnapshot();
        TvrTableSnapshot toSnapshot = maxTvrDelta.toSnapshot();
        long addedRows = 0;
        long addedFileSize = 0;
        boolean consumedAny = false;
        boolean reachedCap = false;
        for (TvrTableDeltaTrait deltaTrait : tableDeltaTraits) {
            // TODO: We may need to handle the case where the deltaTrait is not append-only.
            if (!deltaTrait.isAppendOnly()) {
                throw new SemanticException("TvrTableDeltaTrait is not append-only for base table: %s.%s",
                        baseTableInfo.getDbName(), baseTableInfo.getTableName());
            }
            addedRows += deltaTrait.getTvrDeltaStats().getAddedRows();
            addedFileSize += deltaTrait.getTvrDeltaStats().getAddedFileSize();
            if (addedRows >= maxRows || addedFileSize >= maxBytes) {
                reachedCap = true;
                // A single delta that already meets the cap must still advance one step; otherwise
                // toSnapshot stays at the range end and the whole backlog refreshes in one run.
                if (!consumedAny) {
                    toSnapshot = deltaTrait.getTvrDelta().toSnapshot();
                }
                break;
            }
            toSnapshot = deltaTrait.getTvrDelta().toSnapshot();
            consumedAny = true;
        }
        TvrTableDelta result = TvrTableDelta.of(fromSnapshot.to, toSnapshot.to);
        boolean hasNext = reachedCap
                && !toSnapshot.equals(maxTvrDelta.toSnapshot())
                && !toSnapshot.to.isMax();
        return new AdaptiveDelta(result, hasNext);
    }

    @VisibleForTesting
    static final class AdaptiveDelta {
        final TvrTableDelta delta;
        final boolean hasNext;

        AdaptiveDelta(TvrTableDelta delta, boolean hasNext) {
            this.delta = delta;
            this.hasNext = hasNext;
        }
    }

    @Override
    public boolean generateNextTaskRunIfNeeded() {
        if (!hasNextTaskRun || mvContext.getTaskRun().isKilled()) {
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

        if (mvContext.getStatus() != null) {
            newProperties.put(TaskRun.START_TASK_RUN_ID, mvContext.getStatus().getStartTaskRunId());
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
        TaskRun.seedRefreshJobProcessStartTime(newProperties, mvContext.getStatus());
        // warehouse
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_WAREHOUSE)) {
            newProperties.put(PropertyAnalyzer.PROPERTIES_WAREHOUSE, properties.get(PropertyAnalyzer.PROPERTIES_WAREHOUSE));
        }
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
        return hasNextTaskRun;
    }

    @Override
    protected InsertStmt generateInsertAst(ConnectContext ctx, PCellSortedSet mvTargetPartitionNames,
                                           String definition) throws AnalysisException {
        // Parse a fixed plan-only level: bare EXPLAIN can inherit ANALYZE from query_explain_level.
        // Even outer EXPLAIN ANALYZE / TRACE REFRESH only plans this INSERT.
        String planSql = mvContext.isExplain() ? "EXPLAIN LOGICAL " + definition : definition;
        return super.generateInsertAst(ctx, mvTargetPartitionNames, planSql);
    }

    private InsertStmt prepareRefreshPlan() throws AnalysisException, LockTimeoutException {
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

        // Scope these variables to this method so they don't leak into the Hybrid
        // -> PCT fallback (#73004) or the caller's session after EXPLAIN REFRESH.
        boolean prevIvmEnabled = ctx.getSessionVariable().isEnableIVMRefresh();
        String prevTvrTargetMvId = ctx.getSessionVariable().getTvrTargetMvId();
        boolean prevAdaptiveLoadSpillMerge = ctx.getSessionVariable().isEnableAdaptiveLoadSpillMerge();
        ctx.getSessionVariable().setEnableIVMRefresh(true);
        ctx.getSessionVariable().setTvrTargetMvid(GsonUtils.GSON.toJson(mv.getMvId()));
        if (!isMVPropertyContains(SessionVariable.ENABLE_ADAPTIVE_LOAD_SPILL_MERGE)) {
            ctx.getSessionVariable().setEnableAdaptiveLoadSpillMerge(true);
        }
        try {
            final Set<Table> baseTables = snapshotBaseTables.values()
                    .stream()
                    .map(BaseTableSnapshotInfo::getBaseTable)
                    .collect(Collectors.toSet());
            changeDefaultConnectContextIfNeeded(ctx, baseTables);

            // Lock skeleton from the original query: parsed (not analyzed) only to collect the target MV +
            // base-table locks. Re-derive inside the lock since its analyze must hold the lock.
            InsertStmt lockSkeleton;
            try (Timer ignored = Tracers.watchScope("MVRefreshParser")) {
                lockSkeleton = generateInsertAst(ctx, PCellSortedSet.of(), mv.getIVMTaskDefinition(mv.getViewDefineSql()));
            }

            PlannerMetaLocker locker = new PlannerMetaLocker(ctx, lockSkeleton);
            if (!locker.tryLock(Config.mv_refresh_try_lock_timeout_ms, TimeUnit.MILLISECONDS)) {
                throw new LockTimeoutException("Failed to lock database in prepareRefreshPlan");
            }
            InsertStmt insertStmt;
            try (ConnectContext.ScopeGuard guard = ctx.bindScope()) {
                try (Timer ignored = Tracers.watchScope("MVRefreshAnalyzer")) {
                    String derivedSelectSql = IvmRefreshDefinition.derive(ctx, mv);
                    insertStmt = generateInsertAst(ctx, PCellSortedSet.of(), mv.getIVMTaskDefinition(derivedSelectSql));
                    analyzeInsertStmt(insertStmt);
                    insertStmt = boundDeltaToRetainedPartitions(insertStmt);
                    insertStmt = buildInsertPlan(insertStmt);
                    ctx.setExecutionId(UUIDUtil.toTUniqueId(ctx.getQueryId()));
                }
            } finally {
                locker.unlock();
            }

            try (Timer ignored = Tracers.watchScope("MVRefreshPlanner")) {
                ctx.getSessionVariable().setEnableInsertSelectExternalAutoRefresh(false); //already refreshed before
                ExecPlan execPlan = StatementPlanner.plan(insertStmt, ctx);
                mvContext.setExecPlan(execPlan);
            }
            return insertStmt;
        } finally {
            ctx.getSessionVariable().setEnableIVMRefresh(prevIvmEnabled);
            ctx.getSessionVariable().setTvrTargetMvid(prevTvrTargetMvId);
            ctx.getSessionVariable().setEnableAdaptiveLoadSpillMerge(prevAdaptiveLoadSpillMerge);
        }
    }

    /**
     * Drop delta rows for partitions retention refused to create, the way pct bounds its insert. Anything the
     * sync did not refuse -- a partition created after it ran, say -- is deliberately left alone: that still
     * fails loudly and heals next round, where filtering it would lose the rows silently.
     */
    private InsertStmt boundDeltaToRetainedPartitions(InsertStmt insertStmt) throws AnalysisException {
        // Only ever drop rows for a partition that is not there. Retention can refuse a cell whose partition an
        // earlier round created and the ttl scheduler has not collected yet; those rows still have a home.
        PCellSortedSet refused = PCellSortedSet.of(mvContext.getRetentionRefusedMvCells());
        mv.getVisiblePartitionNames().forEach(refused::removeByName);
        if (refused.isEmpty()) {
            return insertStmt;
        }
        TableName mvName = new TableName(db.getFullName(), mv.getName());
        Expr inRefused = new PCTPredicateBuilder(getMvPctRefreshPartitioner())
                .buildMVPartitionPredicate(mvName, refused);
        // A literal reads the same for every row, so it cannot bound a partition set -- and keeping a row
        // unless it is refused turns a literal TRUE into a filter that drops the whole delta.
        if (inRefused == null || inRefused instanceof LiteralExpr) {
            logger.warn("Cannot bound the incremental delta to the retained partitions, refusing to filter: {}",
                    refused.getPartitionNames());
            return insertStmt;
        }

        wrapQueryWithFilter(insertStmt, mvName, keepUnlessRefused(inRefused));
        logger.info("Incremental refresh keeps the delta out of retention-refused mv partitions: {}",
                refused.getPartitionNames());
        return insertStmt;
    }

    /**
     * Keep a row unless it provably belongs to a refused partition. Membership reads UNKNOWN for a null
     * partition key only while no refused cell claims nulls -- buildMVPartitionPredicate folds IS NULL into the
     * ones that do -- so the escape has to test the predicate, not the column it reads.
     */
    @VisibleForTesting
    static Expr keepUnlessRefused(Expr inRefused) {
        Expr notInRefused = new CompoundPredicate(CompoundPredicate.Operator.NOT, inRefused, null);
        Expr membershipUnknown = new IsNullPredicate(inRefused.clone(), false);
        return new CompoundPredicate(CompoundPredicate.Operator.OR, notInRefused, membershipUnknown);
    }

    private void wrapQueryWithFilter(InsertStmt insertStmt, TableName alias, Expr keep) {
        QueryStatement queryStatement = insertStmt.getQueryStatement();
        SubqueryRelation inner = new SubqueryRelation(queryStatement);
        inner.setAlias(alias);
        List<SelectListItem> items = queryStatement.getQueryRelation().getColumnOutputNames().stream()
                .map(name -> new SelectListItem(new SlotRef(alias, name), null))
                .collect(Collectors.toList());
        QueryStatement filtered =
                new QueryStatement(new SelectRelation(new SelectList(items, false), inner, keep, null, null));
        insertStmt.setQueryStatement(filtered);
        new QueryAnalyzer(mvContext.getCtx()).analyze(filtered);
    }

    private void analyzeInsertStmt(InsertStmt insertStmt) throws AnalysisException {
        ConnectContext ctx = mvContext.getCtx();
        Analyzer.analyze(insertStmt, ctx);
    }

    private InsertStmt buildInsertPlan(InsertStmt insertStmt) throws AnalysisException {
        QueryStatement queryStatement = insertStmt.getQueryStatement();
        Multimap<String, TableRelation> tableRelations = AnalyzerUtils.collectAllTableRelation(queryStatement);
        bindBaseTableTvrVersionRanges(snapshotBaseTables.values(), tableRelations);
        return insertStmt;
    }

    @VisibleForTesting
    static void bindBaseTableTvrVersionRanges(Collection<BaseTableSnapshotInfo> snapshotInfos,
                                              Multimap<String, TableRelation> tableRelations) {
        // Key by the base-table object, not its unqualified name: two same-named tables from different
        // databases have distinct table identity, while a self-join collapses to one entry.
        Map<Table, TvrVersionRange> tvrRangeByTable = Maps.newHashMap();
        for (BaseTableSnapshotInfo snapshotInfo : snapshotInfos) {
            TvrTableSnapshotInfo tvrInfo = (TvrTableSnapshotInfo) snapshotInfo;
            TvrVersionRange tvrVersionRange = tvrInfo.getTvrSnapshot();
            if (tvrVersionRange == null) {
                BaseTableInfo baseTableInfo = tvrInfo.getBaseTableInfo();
                throw new SemanticException("Base table %s.%s does not have a valid tvr version range",
                        baseTableInfo.getDbName(), baseTableInfo.getTableName());
            }
            tvrRangeByTable.put(tvrInfo.getBaseTable(), tvrVersionRange);
        }
        for (Map.Entry<String, TableRelation> entry : tableRelations.entries()) {
            TableRelation tableRelation = entry.getValue();
            Table table = tableRelation.getTable();
            TvrVersionRange tvrVersionRange = tvrRangeByTable.get(table);
            if (tvrVersionRange == null) {
                throw new SemanticException("Base table %s.%s is not found in the changed version ranges",
                        tableRelation.getName().getDb(), tableRelation.getName().getTbl());
            }
            tableRelation.setTvrVersionRange(tvrVersionRange);
        }
    }

    @Override
    public BaseTableSnapshotInfo buildBaseTableSnapshotInfo(BaseTableInfo baseTableInfo, Table table) {
        return new TvrTableSnapshotInfo(baseTableInfo, table);
    }
}
