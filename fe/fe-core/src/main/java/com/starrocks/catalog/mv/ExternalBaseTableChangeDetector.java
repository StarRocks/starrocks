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

package com.starrocks.catalog.mv;

import com.google.common.base.Stopwatch;
import com.starrocks.alter.AlterMVJobExecutor;
import com.starrocks.catalog.BaseTableInfo;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.MvId;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.common.MaterializedViewExceptions;
import com.starrocks.common.util.concurrent.lock.AutoCloseableLock;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.metric.MetricRepo;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * Detects when an external Delta Lake table read by a materialized view has changed its column schema upstream, or has
 * been recreated, and inactivates the materialized view so that query rewrite stops serving results built on the old
 * table.
 *
 * <p>Each materialized view keeps, per external base table, an {@link ExternalBaseSnapshot} (a baseline) of the
 * schema it was built against. Baselines are captured when the view is created or activated, and filled in by a
 * refresh for a base table that has none yet; each of these journals them, so every FE holds the same ones.
 *
 * <p>On the leader, loading an external table through {@code MetadataMgr} only enqueues the views that read it
 * ({@link #onExternalBaseLoad}). {@code MVActiveChecker} drains the queue in {@link #processPending}: it compares
 * each view's baselines with its current base tables without holding any lock, since that can call the connector, and
 * inactivates a view that drifted only if its status did not change meanwhile. Independently, any FE skips rewriting a
 * query with a drifted view before the leader has inactivated it, see {@link #hasStaleExternalBase}.
 *
 * @see com.starrocks.scheduler.MVActiveChecker
 */
public final class ExternalBaseTableChangeDetector {

    private static final Logger LOG = LogManager.getLogger(ExternalBaseTableChangeDetector.class);

    private static final Set<MvId> PENDING_INACTIVATION_CANDIDATES = ConcurrentHashMap.newKeySet();

    private ExternalBaseTableChangeDetector() {
    }

    /**
     * Called whenever {@code MetadataMgr} loads an external table: enqueues the materialized views that read it for
     * {@link #processPending}. Takes no lock and calls no connector, since it runs on the metadata load path.
     */
    public static void onExternalBaseLoad(Table loadedTable) {
        if (!isEnabled() || !isLeader() || !ExternalBaseSnapshot.supports(loadedTable)) {
            return;
        }
        Set<MvId> relatedMvIds = loadedTable.getRelatedMaterializedViews();
        if (CollectionUtils.isEmpty(relatedMvIds)) {
            return;
        }
        PENDING_INACTIVATION_CANDIDATES.addAll(relatedMvIds);
    }

    /**
     * Replaces the baselines of {@code mv} with ones of the external base tables among {@code baseTableInfos}, as
     * they are now. The tables are resolved through {@code MetadataMgr#getTable(ConnectContext, BaseTableInfo)}, so a
     * {@link PreResolvedBaseTables} scope open on this thread answers them without a connector call. A base table that
     * cannot be resolved gets no baseline, and so is never reported as drifted.
     */
    public static void captureBaselines(MaterializedView mv, Collection<BaseTableInfo> baseTableInfos) {
        if (!isEnabled()) {
            return;
        }
        Map<String, ExternalBaseSnapshot> baselines = new HashMap<>();
        for (BaseTableInfo baseTableInfo : CollectionUtils.emptyIfNull(baseTableInfos)) {
            if (baseTableInfo == null || baseTableInfo.isInternalCatalog()) {
                continue;
            }
            Optional<Table> table;
            try {
                table = GlobalStateMgr.getCurrentState().getMetadataMgr().getTable(new ConnectContext(), baseTableInfo);
            } catch (Exception e) {
                LOG.warn("Failed to resolve external base table {} of materialized view {} to capture its baseline",
                        baseTableInfo.getReadableString(), mv.getName(), e);
                continue;
            }
            table.flatMap(ExternalBaseSnapshot::of)
                    .ifPresent(snapshot -> baselines.put(baseTableInfo.getTableIdentifier(), snapshot));
        }
        mv.setExternalBaselines(baselines);
    }

    /**
     * The baselines {@code mv} should have after a successful refresh built from {@code refreshedBaseTables}, or empty
     * if they stay as they are. A baseline is added for every external base table that has none yet, such as one of
     * an mv created before this detection existed, and those of tables the mv no longer reads are dropped. Existing
     * baselines are kept: an incremental refresh leaves partitions built on the old schema, so it cannot vouch for a
     * new one. Computes from the given tables only, without calling the connector.
     */
    public static Optional<Map<String, ExternalBaseSnapshot>> baselinesAfterRefresh(
            MaterializedView mv, Map<BaseTableInfo, Table> refreshedBaseTables) {
        if (!isEnabled()) {
            return Optional.empty();
        }
        Map<String, ExternalBaseSnapshot> baselines = mv.getExternalBaselines();
        Set<String> readIdentifiers = CollectionUtils.emptyIfNull(mv.getBaseTableInfos()).stream()
                .map(BaseTableInfo::getTableIdentifier)
                .collect(Collectors.toSet());
        boolean changed = baselines.keySet().retainAll(readIdentifiers);
        for (Map.Entry<BaseTableInfo, Table> refreshed : refreshedBaseTables.entrySet()) {
            String identifier = refreshed.getKey().getTableIdentifier();
            Table table = refreshed.getValue();
            // A recreated table no longer has the identifier the mv records: leave it to the drift check.
            if (!ExternalBaseSnapshot.supports(table) || baselines.containsKey(identifier)
                    || !readIdentifiers.contains(identifier) || !identifier.equals(table.getTableIdentifier())) {
                continue;
            }
            Optional<ExternalBaseSnapshot> snapshot = ExternalBaseSnapshot.of(table);
            if (snapshot.isPresent()) {
                baselines.put(identifier, snapshot.get());
                changed = true;
            }
        }
        return changed ? Optional.of(baselines) : Optional.empty();
    }

    /**
     * Checks every materialized view enqueued by {@link #onExternalBaseLoad} and inactivates those whose external base
     * tables drifted from their baselines. Run serially by the leader's {@code MVActiveChecker}.
     */
    public static void processPending() {
        Iterator<MvId> it = PENDING_INACTIVATION_CANDIDATES.iterator();
        while (it.hasNext()) {
            MvId mvId = it.next();
            it.remove();
            try {
                inactivateIfChanged(mvId);
            } catch (Exception e) {
                LOG.warn("Failed to inactivate materialized view {} after an external base table change", mvId, e);
            }
        }
    }

    private static void inactivateIfChanged(MvId mvId) {
        if (!isEnabled() || !isLeader()) {
            return;
        }
        MaterializedView mv = GlobalStateMgr.getCurrentState().getLocalMetastore().getMaterializedView(mvId);
        if (mv == null) {
            return;
        }
        // Read before the check, which can call the connector and so runs without the mv lock: an activation or
        // inactivation landing meanwhile bumps the epoch, and its baselines are then not the ones checked.
        MaterializedView.StatusSnapshot seen = mv.getStatusSnapshot();
        if (!seen.active()) {
            return;
        }
        Optional<BaseTableInfo> drifted = findDriftedBaseTable(mv);
        if (drifted.isEmpty()) {
            return;
        }
        String reason = MaterializedViewExceptions.inactiveReasonForExternalBaseTableChanged(
                drifted.get().getReadableString());
        try (AutoCloseableLock ignored = new AutoCloseableLock(mv.getDbId(), mv.getId(), LockType.WRITE)) {
            MaterializedView.StatusSnapshot current = mv.getStatusSnapshot();
            if (!current.active() || current.epoch() != seen.epoch() || !mv.isInCatalog()) {
                LOG.info("Skip inactivating materialized view {}: its status changed while its external base tables "
                        + "were checked", mv.getName());
                return;
            }
            AlterMVJobExecutor.inactiveMaterializedViewForExternalBaseChange(mv, reason);
        }
    }

    /**
     * Read-only staleness check usable on any FE: whether an external base table of {@code mv} no longer matches the
     * baseline the mv was built against. The optimizer uses it to skip rewriting with a drifted mv for the current
     * query, even before the leader has inactivated it. Can call the connector.
     */
    public static boolean hasStaleExternalBase(MaterializedView mv) {
        if (!isEnabled()) {
            return false;
        }
        Stopwatch stopwatch = Stopwatch.createStarted();
        try {
            return findDriftedBaseTable(mv).isPresent();
        } finally {
            MetricRepo.HISTO_MV_EXTERNAL_STALENESS_CHECK_LATENCY_US.update(stopwatch.elapsed(TimeUnit.MICROSECONDS));
        }
    }

    private static Optional<BaseTableInfo> findDriftedBaseTable(MaterializedView mv) {
        for (BaseTableInfo baseTableInfo : CollectionUtils.emptyIfNull(mv.getBaseTableInfos())) {
            ExternalBaseSnapshot baseline = mv.getExternalBaseline(baseTableInfo.getTableIdentifier());
            if (baseline == null || baseTableInfo.isInternalCatalog()) {
                continue;
            }
            Optional<Table> table = getExternalTableWithoutLoadHook(baseTableInfo).filter(ExternalBaseSnapshot::supports);
            if (table.isPresent() && (!baseTableInfo.getTableIdentifier().equals(table.get().getTableIdentifier())
                    || !baseline.matches(table.get()))) {
                return Optional.of(baseTableInfo);
            }
        }
        return Optional.empty();
    }

    /**
     * Reads the table straight from its catalog's connector. Not through {@code MetadataMgr#getTable}, since that
     * calls {@link #onExternalBaseLoad}, which would put the mvs being checked back into the pending set.
     */
    private static Optional<Table> getExternalTableWithoutLoadHook(BaseTableInfo baseTableInfo) {
        try {
            return GlobalStateMgr.getCurrentState().getMetadataMgr()
                    .getOptionalMetadata(baseTableInfo.getCatalogName())
                    .map(metadata -> metadata.getTable(new ConnectContext(), baseTableInfo.getDbName(),
                            baseTableInfo.getTableName()));
        } catch (Exception e) {
            // a dropped table surfaces as NoSuchObjectException for some catalogs, see MvUtils#getTable
            if (e.getMessage() != null && e.getMessage().contains("NoSuchObjectException")) {
                return Optional.empty();
            }
            throw e;
        }
    }

    private static boolean isEnabled() {
        return Config.enable_mv_inactive_by_external_base_table_change
                && Config.enable_mv_automatic_inactive_by_base_table_changes;
    }

    private static boolean isLeader() {
        return GlobalStateMgr.getCurrentState().isLeader();
    }
}
