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
package com.starrocks.scheduler.mv;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.common.hash.Hashing;
import com.starrocks.catalog.BaseTableInfo;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.MvRefreshArbiter;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.common.tvr.TvrTableSnapshot;
import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.common.util.concurrent.lock.LockTimeoutException;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.connector.PartitionUtil;
import com.starrocks.connector.partitiontraits.DeltaLakePartitionTraits;
import com.starrocks.persist.ChangeMaterializedViewRefreshSchemeLog;
import com.starrocks.scheduler.MvTaskRunContext;
import com.starrocks.scheduler.TaskRun;
import com.starrocks.scheduler.mv.pct.PCTPartitionTopology;
import com.starrocks.scheduler.mv.pct.PCTTableSnapshotInfo;
import com.starrocks.scheduler.persist.TaskRunStatus;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.common.PCellSortedSet;
import com.starrocks.sql.common.PCellWithName;
import com.starrocks.sql.optimizer.rule.transformation.materialization.MvUtils;
import org.apache.logging.log4j.Logger;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * MVVersionManager is used to update materialized view version info when base table partition changes after mv refresh finished.
 */
public class MVVersionManager {
    private final Logger logger;
    private final MaterializedView mv;
    private final MvTaskRunContext mvTaskRunContext;

    public MVVersionManager(MaterializedView mv,
                            MvTaskRunContext mvTaskRunContext) {
        this.mv = mv;
        this.mvTaskRunContext = mvTaskRunContext;
        this.logger = MVTraceUtils.getLogger(mv, MVVersionManager.class);
    }

    /**
     * Update materialized view version info when base table partition changes after mv refresh finished.
     * @param snapshotBaseTables base tables snapshot info that has been refreshed
     * @param mvRefreshedPartitions mv refreshed partitions
     * @param refBaseTableIds  mv's ref base table ids
     * @param refTableAndPartitionNames mv's ref base table and partition names
     * @param tvrDeltaToPromote TVR version ranges to promote into the persistent baseTableInfoTvrVersionRangeMap
     * @param externalTablePartitionNames the external base tables whose meta this run updates, mapped to their
     *                                    partition names; produced by {@link #collectExternalTablePartitionNames}
     *                                    outside the mv lock
     * @param isFinalBatchRun whether this run is the batch's final task run (only then is freshness confirmed)
     */
    public void updateMVVersionInfo(Map<Long, BaseTableSnapshotInfo> snapshotBaseTables,
                                    PCellSortedSet mvRefreshedPartitions,
                                    Set<Long> refBaseTableIds,
                                    Map<BaseTableSnapshotInfo, PCellSortedSet> refTableAndPartitionNames,
                                    Map<BaseTableInfo, TvrVersionRange> tvrDeltaToPromote,
                                    Map<PCTTableSnapshotInfo, List<String>> externalTablePartitionNames,
                                    boolean isFinalBatchRun) {
        MaterializedView.MvRefreshScheme copiedScheme = mv.getRefreshScheme().copy(); // copy on write
        MaterializedView.AsyncRefreshContext refreshContext = copiedScheme.getAsyncRefreshContext();
        // update materialized view partition to ref base table partition names meta
        updateAssociatedPartitionMeta(refreshContext, mvRefreshedPartitions, refTableAndPartitionNames);
        // Update meta information for OLAP tables and external tables
        Map<Boolean, List<BaseTableSnapshotInfo>> snapshotInfoSplits = snapshotBaseTables.values()
                .stream()
                .collect(Collectors.partitioningBy(s -> s.getBaseTable().isNativeTableOrMaterializedView()));
        List<BaseTableSnapshotInfo> olapTables = snapshotInfoSplits.getOrDefault(true, List.of());
        List<BaseTableSnapshotInfo> externalTables = snapshotInfoSplits.getOrDefault(false, List.of());
        Set<String> refreshedMvPartitions = mvRefreshedPartitions.getPartitionNames();
        boolean isOlapTableRefreshed =
                updateMetaForOlapTable(refreshContext, olapTables, refBaseTableIds, refreshedMvPartitions);
        updateMetaForExternalTable(refreshContext, externalTablePartitionNames, refBaseTableIds, refreshedMvPartitions);
        // Unchanged semantics: having any external base table at all counts as "meta changed", even when every
        // one of them is deferred to the batch's final run.
        boolean isExternalTableRefreshed = !externalTables.isEmpty();

        if (!isOlapTableRefreshed && !isExternalTableRefreshed) {
            return;
        }
        if (tvrDeltaToPromote != null) {
            // update the tvr version range map in mv context
            final Map<BaseTableInfo, TvrVersionRange> mvTvrVersionRangeMap =
                    refreshContext.getBaseTableInfoTvrVersionRangeMap();
            for (Map.Entry<BaseTableInfo, TvrVersionRange> entry : tvrDeltaToPromote.entrySet()) {
                TvrVersionRange versionRange = entry.getValue();
                if (versionRange == null || versionRange.isEmpty()) {
                    continue;
                }
                mvTvrVersionRangeMap.put(entry.getKey(), TvrTableSnapshot.of(versionRange.to()));
            }
            // The promotion ends the pinned job: journal its slot as released, or a replay revives the finished owner.
            if (!tvrDeltaToPromote.isEmpty()) {
                refreshContext.clearTempBaseTableInfoTvrDeltaState();
            }
        }

        long maxChangedTableRefreshTime = 0L;
        for (BaseTableSnapshotInfo snapshot : snapshotBaseTables.values()) {
            if (snapshot instanceof PCTTableSnapshotInfo) {
                Map<String, MaterializedView.BasePartitionInfo> partitionInfos =
                        ((PCTTableSnapshotInfo) snapshot).getRefreshedPartitionInfos();
                long refreshTime = MvUtils.getMaxTablePartitionInfoRefreshTime(partitionInfos);
                if (refreshTime > maxChangedTableRefreshTime) {
                    maxChangedTableRefreshTime = refreshTime;
                }
            }
        }
        // A run that touches a base table without refreshing any of its partitions yields 0 here; keep the
        // previous data timestamp rather than reporting the MV as never refreshed.
        if (maxChangedTableRefreshTime > 0) {
            copiedScheme.setLastRefreshTime(maxChangedTableRefreshTime);
        }
        // Freshness is confirmed as of the batch's first-run start (the pinned-snapshot moment), and only once
        // the batch's final run completes. Monotonic (>) so it can never move backwards.
        long freshnessBaseline = freshnessBaselineTime();
        if (isFinalBatchRun && freshnessBaseline > copiedScheme.getLastFreshnessConfirmedAt()) {
            copiedScheme.setLastFreshnessConfirmedAt(freshnessBaseline);
        }
        logger.info("Update materialized view {} refresh scheme, " +
                        "last refresh time: {}, version meta changed",
                mv.getName(), copiedScheme.getLastRefreshTime());
        persistRefreshScheme(copiedScheme);

        // trigger timeless info event since mv version changed
        GlobalStateMgr.getCurrentState().getMaterializedViewMgr().triggerTimelessInfoEvent(mv,
                MVTimelinessMgr.MVChangeEvent.MV_REFRESHED);
    }

    /**
     * Persist that the mv's freshness state no longer describes the partitions about to be replaced,
     * because this refresh will drop populated partitions for replacements whose rows only exist once
     * its insert commits.
     *
     * <p>Only the per-table affected base partitions are invalidated so untouched partitions (e.g. recent
     * daily partitions when only a historical month was merged) are not forced to re-refresh:
     * <ul>
     *   <li>{@code baseTableVisibleVersionMap} (OLAP ref base tables) and
     *       {@code baseTableInfoVisibleVersionMap} (external ref base tables) copy-on-write clone only
     *       the affected inner maps and remove only each table's own affected base partition names;</li>
     *   <li>{@code mvPartitionNameRefBaseTablePartitionMap} is left intact for the subsequent drop path
     *       so external-table {@code dropBaseVersionMeta} does not mistake missing entries for legacy
     *       incomplete metadata and wipe the entire table's version map;</li>
     *   <li>{@code lastFreshnessConfirmedAt} is reset to 0 so {@code MaterializedView#isStalenessSatisfied()}
     *       cannot skip per-partition change detection inside {@code mv_rewrite_staleness_second}.</li>
     * </ul>
     *
     * <p>The journaled write is unconditional and performed under the mv write lock before the first
     * drop: a failure between the drop and the insert must be visible to subsequent refreshes and to
     * followers after failover (replaying a partition drop does not run leader-only
     * {@code dropBaseVersionMeta}, and a force refresh clears the leader's version map in memory
     * without journaling it).
     */
    public void invalidateFreshnessForPendingReplacement(Map<Long, Set<String>> affectedOlapBasePartitions,
                                                         Map<BaseTableInfo, Set<String>> affectedExternalBasePartitions)
            throws LockTimeoutException {
        Locker locker = new Locker();
        if (!locker.tryLockTableWithIntensiveDbLock(mv.getDbId(), mv.getId(), LockType.WRITE,
                Config.mv_refresh_try_lock_timeout_ms, TimeUnit.MILLISECONDS)) {
            // Proceeding would either drop partitions with a marker that a concurrent publisher can overwrite,
            // or leave no journaled recovery state at all. Fail the refresh before it reshapes anything.
            throw new LockTimeoutException(String.format("Failed to acquire the write lock of materialized view "
                    + "%s to invalidate its freshness before reshaping partitions, retry the refresh", mv.getName()));
        }
        try {
            if (!mv.isInCatalog()) {
                return;
            }
            logger.info("invalidate the freshness of materialized view {} for pending replacement "
                            + "(affectedOlapBasePartitions={}, affectedExternalBasePartitions={})",
                    mv.getName(), affectedOlapBasePartitions, affectedExternalBasePartitions);
            MaterializedView.MvRefreshScheme copiedScheme = mv.getRefreshScheme().copy();
            MaterializedView.AsyncRefreshContext refreshContext = copiedScheme.getAsyncRefreshContext();

            // AsyncRefreshContext#copy() shallow-copies the outer version maps; clone each touched inner map
            // before mutating so the live MV state is never modified before the edit log commits and
            // concurrent readers never observe ConcurrentModificationException.
            if (affectedOlapBasePartitions != null && !affectedOlapBasePartitions.isEmpty()) {
                Map<Long, Map<String, MaterializedView.BasePartitionInfo>> olapVersionMap =
                        refreshContext.getBaseTableVisibleVersionMap();
                for (Map.Entry<Long, Set<String>> entry : affectedOlapBasePartitions.entrySet()) {
                    Set<String> affected = entry.getValue();
                    if (affected == null || affected.isEmpty()) {
                        continue;
                    }
                    Map<String, MaterializedView.BasePartitionInfo> currentInner = olapVersionMap.get(entry.getKey());
                    if (currentInner == null || currentInner.isEmpty()) {
                        continue;
                    }
                    Map<String, MaterializedView.BasePartitionInfo> clonedInner = Maps.newConcurrentMap();
                    clonedInner.putAll(currentInner);
                    clonedInner.keySet().removeAll(affected);
                    olapVersionMap.put(entry.getKey(), clonedInner);
                }
            }

            if (affectedExternalBasePartitions != null && !affectedExternalBasePartitions.isEmpty()) {
                Map<BaseTableInfo, Map<String, MaterializedView.BasePartitionInfo>> externalVersionMap =
                        refreshContext.getBaseTableInfoVisibleVersionMap();
                for (Map.Entry<BaseTableInfo, Set<String>> entry : affectedExternalBasePartitions.entrySet()) {
                    Set<String> affected = entry.getValue();
                    if (affected == null || affected.isEmpty()) {
                        continue;
                    }
                    Map<String, MaterializedView.BasePartitionInfo> currentInner = externalVersionMap.get(entry.getKey());
                    if (currentInner == null || currentInner.isEmpty()) {
                        continue;
                    }
                    Map<String, MaterializedView.BasePartitionInfo> clonedInner = Maps.newConcurrentMap();
                    clonedInner.putAll(currentInner);
                    clonedInner.keySet().removeAll(affected);
                    externalVersionMap.put(entry.getKey(), clonedInner);
                }
            }

            copiedScheme.setLastFreshnessConfirmedAt(0);
            persistRefreshScheme(copiedScheme);
        } finally {
            locker.unLockTableWithIntensiveDbLock(mv.getDbId(), mv.getId(), LockType.WRITE);
        }
    }

    // Persist freshness for a successful refresh that changed no version. Idempotent: a no-op when the version-change
    // log already recorded this run's freshness, so the main path writes no extra edit-log entry.
    public void confirmFreshness() {
        long confirmTime = freshnessBaselineTime();
        if (confirmTime <= 0
                || mv.getRefreshScheme().getLastFreshnessConfirmedAt() >= confirmTime) {
            return;
        }
        Locker locker = new Locker();
        if (!locker.tryLockTableWithIntensiveDbLock(mv.getDbId(), mv.getId(), LockType.WRITE,
                Config.mv_refresh_try_lock_timeout_ms, TimeUnit.MILLISECONDS)) {
            logger.warn("skip freshness confirm, failed to lock mv: {}", mv.getName());
            return;
        }
        try {
            // A DROP that ran before the lock was taken leaves nothing to confirm; logging for it would only
            // journal an entry no follower can apply.
            if (!mv.isInCatalog()) {
                logger.info("skip freshness confirm, mv {} is no longer in the catalog", mv.getName());
                return;
            }
            MaterializedView.MvRefreshScheme copiedScheme = mv.getRefreshScheme().copy();
            if (copiedScheme.getLastFreshnessConfirmedAt() >= confirmTime) {
                return;
            }
            copiedScheme.setLastFreshnessConfirmedAt(confirmTime);
            persistRefreshScheme(copiedScheme);
        } finally {
            locker.unLockTableWithIntensiveDbLock(mv.getDbId(), mv.getId(), LockType.WRITE);
        }
    }

    public void clearTvrBaseline(boolean ownsFrozenSnapshot) {
        MaterializedView.MvRefreshScheme copiedScheme = mv.getRefreshScheme().copy();
        MaterializedView.AsyncRefreshContext refreshContext = copiedScheme.getAsyncRefreshContext();
        Map<BaseTableInfo, TvrVersionRange> baseline = refreshContext.getBaseTableInfoTvrVersionRangeMap();
        Map<BaseTableInfo, TvrVersionRange> frozen = refreshContext.getTempBaseTableInfoTvrDeltaMap();
        // A table the frozen snapshot does not move is read at its baseline, and the last batch promotes only the
        // tables that moved, so its entry has to stay.
        Set<BaseTableInfo> readPastBaseline = baseline.keySet().stream()
                .filter(table -> !ownsFrozenSnapshot || frozen.get(table) == null || !frozen.get(table).isEmpty())
                .collect(Collectors.toSet());
        if (readPastBaseline.isEmpty()) {
            return;
        }
        logger.info("Clear the incremental baseline of {} for materialized view {} before a pct write, " +
                "pinning owner: {}", readPastBaseline, mv.getName(), refreshContext.getTempTvrOwnerStartTaskRunId());
        baseline.keySet().removeAll(readPastBaseline);
        persistRefreshScheme(copiedScheme);
    }

    // Every refresh scheme this run publishes goes through here.
    // MaterializedView#resetVisibleVersionMap runs without the MV lock this method is called under. A reset since
    // this run started means its version entries and freshness may describe data computed from a definition
    // that no longer holds, and the caller's copy may predate the reset: publish neither then. A reset racing the
    // publish below cleared only the scheme this one replaces, so check again after it and journal the clear.
    // A run that started while a reset was in flight (odd epoch) may have read the maps before the clear.
    private void persistRefreshScheme(MaterializedView.MvRefreshScheme copiedScheme) {
        long runEpoch = mvTaskRunContext == null ? -1 : mvTaskRunContext.getVersionMapResetEpoch();
        boolean resetBeforePublish = runEpoch >= 0
                && (runEpoch % 2 != 0 || mv.getVersionMapResetEpoch() != runEpoch);
        if (resetBeforePublish) {
            logger.warn("The version map of materialized view {} was reset during this refresh, " +
                    "publishing no version entries", mv.getName());
            copiedScheme.clearVersionState();
        }
        logRefreshScheme(copiedScheme);
        if (!resetBeforePublish && runEpoch >= 0 && mv.getVersionMapResetEpoch() != runEpoch) {
            logger.warn("The version map of materialized view {} was reset while this refresh published it, " +
                    "clearing it again", mv.getName());
            MaterializedView.MvRefreshScheme clearedScheme = mv.getRefreshScheme().copy();
            clearedScheme.clearVersionState();
            logRefreshScheme(clearedScheme);
        }
    }

    private void logRefreshScheme(MaterializedView.MvRefreshScheme scheme) {
        ChangeMaterializedViewRefreshSchemeLog changeRefreshSchemeLog =
                new ChangeMaterializedViewRefreshSchemeLog(mv, scheme);
        GlobalStateMgr.getCurrentState().getEditLog().logMvChangeRefreshScheme(changeRefreshSchemeLog,
                wal -> mv.setRefreshScheme(scheme));
    }

    // The batch's first-run start time, propagated across batch runs via MV_FRESHNESS_BASELINE_TIME. A single-run
    // refresh has no such property and falls back to this run's own start, which is also the batch start.
    private long freshnessBaselineTime() {
        // A complete refresh that excluded older partitions via auto_refresh_partitions_limit does not
        // cover the whole MV, so it must not confirm whole-MV freshness (handles a single-run batch that
        // is both complete and final).
        if (mvTaskRunContext.isPartitionLimitExcludedPartitions()) {
            return 0;
        }
        Map<String, String> properties = mvTaskRunContext.getProperties();
        if (properties != null) {
            String baseline = properties.get(TaskRun.MV_FRESHNESS_BASELINE_TIME);
            if (baseline != null) {
                try {
                    return Long.parseLong(baseline);
                } catch (NumberFormatException e) {
                    // fall through to this run's own start time
                }
            }
        }
        TaskRunStatus status = mvTaskRunContext.getStatus();
        if (status == null) {
            return 0;
        }
        // A user-scoped partial refresh only covers the requested range, so it cannot confirm whole-MV freshness.
        if (properties != null && !new MVRefreshParams(mv, properties).isCompleteRefresh()) {
            return 0;
        }
        return status.getProcessStartTime();
    }

    private boolean updateMetaForOlapTable(MaterializedView.AsyncRefreshContext refreshContext,
                                           List<BaseTableSnapshotInfo> changedTablePartitionInfos,
                                           Set<Long> refBaseTableIds,
                                           Set<String> refreshedMvPartitions) {
        if (changedTablePartitionInfos.isEmpty()) {
            return false;
        }
        logger.info("Update meta for mv {} with olap tables:{}, refBaseTableIds:{}", mv.getName(),
                changedTablePartitionInfos, refBaseTableIds);
        Map<Long, Map<String, MaterializedView.BasePartitionInfo>> currentVersionMap =
                refreshContext.getBaseTableVisibleVersionMap();
        boolean hasNextPartitionToRefresh = mvTaskRunContext.hasNextBatchPartition();
        // update version map of materialized view
        boolean isOlapTableRefreshed = false;
        for (BaseTableSnapshotInfo snapshotInfo : changedTablePartitionInfos) {
            if (!(snapshotInfo instanceof PCTTableSnapshotInfo)) {
                logger.warn("Skip update meta for base table {}, because it is not a PCTTableSnapshotInfo",
                        snapshotInfo.getBaseTable().getName());
                continue;
            }
            PCTTableSnapshotInfo pctTableSnapshotInfo = (PCTTableSnapshotInfo) snapshotInfo;
            Table snapshotTable = snapshotInfo.getBaseTable();
            // Non-ref-base-tables should be update meta at the last refresh, otherwise it may
            // cause wrong results for rewrite or refresh.
            // eg:
            // tblA : partition table, has partitions: p0, p1, p2
            // tblB : non-partition table
            // MV: tblA a join tblB b on a.dt=b.dt
            // case: tblB has been updated,
            // run1: tblA(p0) + tblB, (X)
            // run2: tblA(p1) + tblB, (X)
            // run3: tblA(p2) + tblB, (Y)
            // In the run1/run2 should only update the tblA's partition info, but tblB's partition
            // info meta should be updated at the last refresh.
            if (hasNextPartitionToRefresh && !refBaseTableIds.contains(snapshotTable.getId())) {
                logger.info("Skip update meta for olap base table {} with partitions info: {}, " +
                                "because it is not a ref base table of materialized view {}",
                        snapshotTable.getName(), pctTableSnapshotInfo.getRefreshedPartitionInfos(), mv.getName());
                continue;
            }
            if (!refBaseTableIds.contains(snapshotTable.getId())
                    && !isReadByEveryBatch(snapshotTable.getId(), pctTableSnapshotInfo)) {
                logger.info("Skip update meta for olap base table {} of materialized view {}, because it changed " +
                                "while the batches of this refresh ran, so the earlier batches read an older state",
                        snapshotTable.getName(), mv.getName());
                continue;
            }
            Long tableId = snapshotTable.getId();
            Map<String, MaterializedView.BasePartitionInfo> currentTablePartitionInfo =
                    currentVersionMap.computeIfAbsent(tableId, (v) -> Maps.newConcurrentMap());
            Map<String, MaterializedView.BasePartitionInfo> partitionInfoMap = pctTableSnapshotInfo.getRefreshedPartitionInfos();
            logger.debug("Update materialized view {} meta for base table {} with partitions info: {}, old partition infos:{}",
                    mv.getName(), snapshotTable.getName(), partitionInfoMap, currentTablePartitionInfo);
            currentTablePartitionInfo.putAll(partitionInfoMap);

            // remove partition info of not-exist partition for snapshot table from version map
            if (snapshotTable.isOlapOrCloudNativeTable()) {
                OlapTable snapshotOlapTable = (OlapTable) snapshotTable;
                pruneDroppedPartitions(currentTablePartitionInfo, snapshotOlapTable.getVisiblePartitionNames(),
                        snapshotTable, refBaseTableIds.contains(tableId), refreshedMvPartitions);
            }
            isOlapTableRefreshed = true;
        }
        return isOlapTableRefreshed;
    }

    /**
     * Whether this run read the same state of a non-ref olap base table as the job's first run, which recorded it in
     * {@link TaskRun#MV_NON_REF_TABLE_FINGERPRINT}. Batches after the first one read the table again, and the MV is
     * only as fresh as the oldest state any batch read. A run without the property is the job's only run.
     */
    private boolean isReadByEveryBatch(long tableId, PCTTableSnapshotInfo snapshotInfo) {
        Map<String, String> properties = mvTaskRunContext.getProperties();
        String recorded = properties == null ? null : properties.get(TaskRun.MV_NON_REF_TABLE_FINGERPRINT);
        if (recorded == null) {
            return true;
        }
        String expected = null;
        for (String entry : recorded.split(",")) {
            String[] idAndHash = entry.split(":", 2);
            if (idAndHash.length == 2 && idAndHash[0].equals(String.valueOf(tableId))) {
                expected = idAndHash[1];
            }
        }
        return fingerprint(snapshotInfo.getRefreshedPartitionInfos()).equals(expected);
    }

    /**
     * The value of {@link TaskRun#MV_NON_REF_TABLE_FINGERPRINT} for a run: {@code tableId:hash,...} over the non-ref
     * olap base tables, hashing the version entries the last run would record. Null if there are none.
     */
    public static String nonRefTableFingerprint(Map<Long, BaseTableSnapshotInfo> snapshotBaseTables,
                                                Set<Long> refBaseTableIds) {
        List<String> entries = Lists.newArrayList();
        for (BaseTableSnapshotInfo snapshotInfo : snapshotBaseTables.values()) {
            Table table = snapshotInfo.getBaseTable();
            if (snapshotInfo instanceof PCTTableSnapshotInfo pctInfo && table.isNativeTableOrMaterializedView()
                    && !refBaseTableIds.contains(table.getId())) {
                entries.add(table.getId() + ":" + fingerprint(pctInfo.getRefreshedPartitionInfos()));
            }
        }
        return entries.isEmpty() ? null : String.join(",", entries);
    }

    // The version time counts too: ADMIN SET PARTITION VERSION can bring a partition back to an earlier version.
    private static String fingerprint(Map<String, MaterializedView.BasePartitionInfo> partitionInfos) {
        StringBuilder sb = new StringBuilder();
        new TreeMap<>(partitionInfos).forEach((name, info) -> sb.append(name).append('/').append(info.getId())
                .append('/').append(info.getVersion()).append('/').append(info.getLastRefreshTime()).append(';'));
        return Hashing.murmur3_128().hashString(sb, StandardCharsets.UTF_8).toString();
    }

    /**
     * Decide which external base tables this run must update the version map for, and resolve the live partition
     * names each one will be pruned against. This is the single place that filter lives:
     * {@link #updateMetaForExternalTable} updates exactly what is returned here, so the two can never disagree.
     * <p>
     * {@link PartitionUtil#getPartitionNames} is a remote metadata call, which is why this runs before the caller
     * takes the mv's write lock rather than inside the critical section.
     */
    public Map<PCTTableSnapshotInfo, List<String>> collectExternalTablePartitionNames(
            Map<Long, BaseTableSnapshotInfo> snapshotBaseTables, Set<Long> refBaseTableIds) {
        Map<PCTTableSnapshotInfo, List<String>> partitionNames = Maps.newLinkedHashMap();
        boolean hasNextBatchPartition = mvTaskRunContext.hasNextBatchPartition();
        for (BaseTableSnapshotInfo snapshotInfo : snapshotBaseTables.values()) {
            Table snapshotTable = snapshotInfo.getBaseTable();
            if (snapshotTable.isNativeTableOrMaterializedView()) {
                continue;
            }
            if (!(snapshotInfo instanceof PCTTableSnapshotInfo)) {
                logger.warn("Skip update meta for base table {}, because it is not a PCTTableSnapshotInfo",
                        snapshotTable.getName());
                continue;
            }
            PCTTableSnapshotInfo pctTableSnapshotInfo = (PCTTableSnapshotInfo) snapshotInfo;
            // Non-ref-base-tables should be update meta at the last refresh, otherwise it may
            // cause wrong results for rewrite or refresh.
            // eg:
            // tblA : partition table, has partitions: p0, p1, p2
            // tblB : non-partition table
            // MV: tblA a join tblB b on a.dt=b.dt
            // case: tblB has been updated,
            // run1: tblA(p0) + tblB, (X)
            // run2: tblA(p1) + tblB, (X)
            // run3: tblA(p2) + tblB, (Y)
            // In the run1/run2 should only update the tblA's partition info, but tblB's partition
            // info meta should be updated at the last refresh.
            if (hasNextBatchPartition && !refBaseTableIds.contains(snapshotTable.getId())) {
                logger.info("Skip update meta for external base table {} with partitions info: {}, " +
                                "because it is not a ref base table of materialized view {}",
                        snapshotTable.getName(), pctTableSnapshotInfo.getRefreshedPartitionInfos(), mv.getName());
                continue;
            }
            partitionNames.put(pctTableSnapshotInfo, getLivePartitionNames(snapshotTable));
        }
        return partitionNames;
    }

    private static List<String> getLivePartitionNames(Table table) {
        // a tracked Delta table keeps its version under the table name, which no partition listing returns
        if (DeltaLakePartitionTraits.isTableVersionTracked(table)) {
            return DeltaLakePartitionTraits.versionTrackingPartitionNames(table);
        }
        return PartitionUtil.getPartitionNames(table);
    }

    private void updateMetaForExternalTable(MaterializedView.AsyncRefreshContext refreshContext,
                                            Map<PCTTableSnapshotInfo, List<String>> externalTablePartitionNames,
                                            Set<Long> refBaseTableIds,
                                            Set<String> refreshedMvPartitions) {
        if (externalTablePartitionNames.isEmpty()) {
            return;
        }
        logger.info("Update meta for mv {} with external tables:{}", mv.getName(),
                externalTablePartitionNames.keySet());
        Map<BaseTableInfo, Map<String, MaterializedView.BasePartitionInfo>> currentVersionMap =
                refreshContext.getBaseTableInfoVisibleVersionMap();
        // update version map of materialized view
        for (Map.Entry<PCTTableSnapshotInfo, List<String>> entry : externalTablePartitionNames.entrySet()) {
            PCTTableSnapshotInfo pctTableSnapshotInfo = entry.getKey();
            List<String> partitionNamesList = entry.getValue();
            BaseTableInfo baseTableInfo = pctTableSnapshotInfo.getBaseTableInfo();
            Table snapshotTable = pctTableSnapshotInfo.getBaseTable();

            // Use computeIfAbsent to avoid unnecessary map creation
            Map<String, MaterializedView.BasePartitionInfo> currentTablePartitionInfo =
                    currentVersionMap.computeIfAbsent(baseTableInfo, v -> Maps.newConcurrentMap());
            Map<String, MaterializedView.BasePartitionInfo> partitionInfoMap = pctTableSnapshotInfo.getRefreshedPartitionInfos();
            logger.debug("Update materialized view {} meta for external base table {} with partitions info: {}, " +
                            "old partition infos:{}", mv.getName(), snapshotTable.getName(),
                    partitionInfoMap, currentTablePartitionInfo);
            // overwrite old partition names
            currentTablePartitionInfo.putAll(partitionInfoMap);

            // Remove partition info for partitions that no longer exist in the snapshot table.
            pruneDroppedPartitions(currentTablePartitionInfo, Sets.newHashSet(partitionNamesList), snapshotTable,
                    refBaseTableIds.contains(snapshotTable.getId()), refreshedMvPartitions);
        }
    }

    // Dropped entries are the only evidence that the mv partitions holding their rows are stale, so they stay until no
    // mv partition outside this run is affected. The mapping behind "affected" cannot tell several ref base tables'
    // partitions apart, and a recomputed partition could then look affected forever, so only a sole ref table keeps them.
    private void pruneDroppedPartitions(Map<String, MaterializedView.BasePartitionInfo> trackedPartitions,
                                        Set<String> livePartitions, Table baseTable, boolean isRefBaseTable,
                                        Set<String> refreshedMvPartitions) {
        Set<String> dropped = trackedPartitions.keySet().stream()
                .filter(name -> !livePartitions.contains(name))
                .collect(Collectors.toSet());
        if (isRefBaseTable && mv.getRefBaseTableCount() == 1 && !refreshedMvPartitions.containsAll(
                MvRefreshArbiter.getMvPartitionsAffectedByDrops(mv, baseTable, dropped))) {
            logger.info("Keep dropped partitions {} of base table {} tracked until the mv partitions holding " +
                    "their rows are refreshed", dropped, baseTable.getName());
            return;
        }
        trackedPartitions.keySet().removeAll(dropped);
    }

    /**
     * Update materialized view partition to ref base table partition names meta, this is used in base table's partition
     * changes.
     * eg:
     * base table has dropped one partitioned, we can only drop the vesion map of associated materialized view's
     * partitions rather than the whole table.
     */
    private void updateAssociatedPartitionMeta(MaterializedView.AsyncRefreshContext refreshContext,
                                               PCellSortedSet mvRefreshedPartitions,
                                               Map<BaseTableSnapshotInfo, PCellSortedSet> refTableAndPartitionNames) {
        PCTPartitionTopology partitionTopology = mvTaskRunContext.getPartitionTopology();
        Map<String, Map<Table, PCellSortedSet>> mvToBaseNameRefs =
                partitionTopology == null ? null : partitionTopology.getMvRefBaseTableIntersectedPartitions();
        if (Objects.isNull(mvToBaseNameRefs) || Objects.isNull(refTableAndPartitionNames) ||
                refTableAndPartitionNames.isEmpty()) {
            return;
        }

        try {
            Map<String, Set<String>> mvPartitionNameRefBaseTablePartitionMap =
                    refreshContext.getMvPartitionNameRefBaseTablePartitionMap();
            for (PCellWithName mvPCellWithName : mvRefreshedPartitions.getPartitions()) {
                String mvRefreshedPartition = mvPCellWithName.name();
                Map<Table, PCellSortedSet> mvToBaseNameRef = mvToBaseNameRefs.get(mvRefreshedPartition);
                for (BaseTableSnapshotInfo snapshotInfo : refTableAndPartitionNames.keySet()) {
                    Table refBaseTable = snapshotInfo.getBaseTable();
                    if (!mvToBaseNameRef.containsKey(refBaseTable)) {
                        continue;
                    }
                    Set<String> realBaseTableAssociatedPartitions = Sets.newHashSet();
                    for (PCellWithName basePCellWithName : mvToBaseNameRef.get(refBaseTable).getPartitions()) {
                        String refBaseTableAssociatedPartition = basePCellWithName.name();
                        realBaseTableAssociatedPartitions.addAll(
                                mvTaskRunContext.getExternalTableRealPartitionName(refBaseTable,
                                        refBaseTableAssociatedPartition));
                    }
                    mvPartitionNameRefBaseTablePartitionMap
                            .put(mvRefreshedPartition, realBaseTableAssociatedPartitions);
                }
            }
        } catch (Exception e) {
            logger.warn("Update materialized view {} with the associated ref base table partitions failed: ",
                    mv.getName(), e);
        }
    }

}
