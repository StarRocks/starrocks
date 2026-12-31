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

package com.starrocks.sql.optimizer.statistics;

import com.github.benmanes.caffeine.cache.AsyncCacheLoader;
import com.github.benmanes.caffeine.cache.AsyncLoadingCache;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Weigher;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.common.Pair;
import com.starrocks.common.Status;
import com.starrocks.common.ThreadPoolManager;
import com.starrocks.common.util.concurrent.lock.AutoCloseableLock;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.memory.MemoryTrackable;
import com.starrocks.memory.estimate.Estimator;
import com.starrocks.metric.MetricRepo;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.common.MetaUtils;
import com.starrocks.sql.optimizer.base.ColumnIdentifier;
import com.starrocks.sql.optimizer.rule.tree.prunesubfield.SubfieldAccessPathNormalizer;
import com.starrocks.thrift.TGlobalDict;
import com.starrocks.thrift.TStatisticData;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.checkerframework.checker.nullness.qual.NonNull;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;

import static com.starrocks.statistic.StatisticExecutor.queryDictSync;

/**
 * CacheDictManager manages global dictionary caching for low cardinality string columns.
 * <p>
 * Global Dictionary Maintenance:
 * <p>
 * 1. Dictionary Collection:
 * - Dictionaries are collected from BE (Backend) nodes via queryDictSync()
 * - Only columns with cardinality <= LOW_CARDINALITY_THRESHOLD are considered
 * - Dictionary data size must be <= 1MB to ensure BE can generate dictionary pages after compaction
 * <p>
 * 2. Cache Management:
 * - Uses Caffeine AsyncLoadingCache bounded by total dictionary bytes (Config.low_cardinality_dict_cache_max_bytes)
 * - Cache entries are keyed by ColumnIdentifier (tableId + columnName)
 * - Cache automatically loads dictionaries asynchronously when accessed
 * <p>
 * 3. Version Control:
 * - Each dictionary has a version timestamp for consistency checking
 * - Dictionaries are invalidated when versions become outdated
 * - Version mismatches trigger dictionary removal and re-collection
 * <p>
 * 4. Data Update Handling:
 * - When data is updated (INSERT/UPDATE/DELETE), the dictionary version becomes stale
 * - hasGlobalDict() checks version timestamps and invalidates outdated dictionaries
 * - updateGlobalDict() updates version timestamps when new data is collected
 * - Version mismatches between collectVersion and dictCollectVersion trigger removal
 * - During data updates, queries may fall back to non-dictionary optimization temporarily
 * - New dictionaries are automatically collected when cache is accessed after invalidation
 */
public class CacheDictManager implements IDictManager, MemoryTrackable {
    private static final Logger LOG = LogManager.getLogger(CacheDictManager.class);
    private static final Set<ColumnIdentifier> NO_DICT_STRING_COLUMNS = Sets.newConcurrentHashSet();
    private static final Set<Long> FORBIDDEN_DICT_TABLE_IDS = Sets.newConcurrentHashSet();

    // Global dicts seeded from a query dump during ReplayFromDump. On replay there is no BE to load a dict
    // from, so hasGlobalDict/getGlobalDict below short-circuit to a seeded dict when present -- reproducing the
    // dict-encoding optimization the dump captured. Keyed by the REPLAYED (newly assigned) tableId + column.
    // Empty outside replay, so it is inert in production.
    @VisibleForTesting
    private static final Map<ColumnIdentifier, ColumnDict> REPLAY_DICTS = Maps.newConcurrentMap();

    @VisibleForTesting
    public static void replayPut(long tableId, ColumnId columnName, ColumnDict dict) {
        REPLAY_DICTS.put(new ColumnIdentifier(tableId, columnName), dict);
    }

    @VisibleForTesting
    public static void clearReplayDicts() {
        REPLAY_DICTS.clear();
    }
    // Thrash guard: per-column history of recent dictionary invalidation timestamps (millis). Used to
    // detect "rolling low-cardinality" columns whose dictionary keeps being invalidated and re-collected;
    // such columns are forbidden (added to NO_DICT_STRING_COLUMNS) so they stop wasting MetaScans.
    // Bounded so idle / rarely-thrashing columns cannot accumulate forever. maximumSize caps the entry
    // count and Caffeine LRU-evicts the least-recently-touched columns; a column that keeps thrashing is
    // touched on every invalidation and is therefore never evicted while it still matters.
    // Fixed-window invalidation counter per column -- far lighter than a Deque of boxed timestamps: one
    // small object (window start + count), O(1) per invalidation, no boxing, no queue scanning. A fixed
    // window (reset every window_sec) is enough to detect a persistently thrashing column, which
    // invalidates far more often than the threshold; the only imprecision is that a burst straddling a
    // window boundary may take one extra window to trip -- irrelevant for sustained thrash.
    private static final class InvalidationWindow {
        long windowStartMs;
        int count;
    }

    private static final Cache<ColumnIdentifier, InvalidationWindow> DICT_INVALIDATION_HISTORY =
            Caffeine.newBuilder()
                    .maximumSize(Config.statistic_dict_columns)
                    .build();

    public static final Integer LOW_CARDINALITY_THRESHOLD = Config.low_cardinality_threshold;

    // Estimated overhead for node + key + future, rounded up
    public static final int ENTRY_OVERHEAD_BYTES = 256;

    public CacheDictManager() {
    }

    private static final CacheDictManager INSTANCE = new CacheDictManager();

    public static CacheDictManager getInstance() {
        return INSTANCE;
    }

    private final AsyncCacheLoader<ColumnIdentifier, Optional<ColumnDict>> dictLoader =
            new AsyncCacheLoader<ColumnIdentifier, Optional<ColumnDict>>() {
                @Override
                public @NonNull
                CompletableFuture<Optional<ColumnDict>> asyncLoad(
                        @NonNull ColumnIdentifier columnIdentifier,
                        @NonNull Executor executor) {
                    CompletableFuture<Optional<ColumnDict>> future = CompletableFuture.supplyAsync(() -> {
                        long startNanos = System.nanoTime();
                        String collectResult = COLLECT_FAILED;
                        try {
                            long tableId = columnIdentifier.getTableId();
                            ColumnId columnName = columnIdentifier.getColumnName();
                            if (exceedsTabletLimit(columnIdentifier)) {
                                // Not added to NO_DICT_STRING_COLUMNS: a later lookup drops this empty and
                                // checks again, so a raised limit or a smaller table takes effect. Nothing was
                                // collected, so it is not counted as a collection, failed or otherwise.
                                collectResult = null;
                                return Optional.empty();
                            }
                            Pair<List<TStatisticData>, Status> result = queryDictSync(columnIdentifier.getDbId(),
                                    tableId, columnName);
                            if (result.second.isGlobalDictError()) {
                                LOG.debug("{}-{} isn't low cardinality string column", tableId, columnName);
                                NO_DICT_STRING_COLUMNS.add(columnIdentifier);
                                collectResult = COLLECT_NO_DICT;
                                return Optional.empty();
                            } else if (!result.second.ok()) {
                                // A timeout, cancellation or execution error comes back as a status, not an
                                // exception: it stays counted as failed.
                                return Optional.empty();
                            } else {
                                // check TStatisticData is not empty, There may be no such column Statistics in BE
                                if (!result.first.isEmpty()) {
                                    Optional<ColumnDict> dict = deserializeColumnDict(tableId, columnName,
                                            result.first.get(0));
                                    // deserializeColumnDict marks a column that cannot have a dict; a dict with
                                    // no values (for example, an empty table) is not marked and is tried again.
                                    collectResult = dict.isPresent() ? COLLECT_COLLECTED
                                            : NO_DICT_STRING_COLUMNS.contains(columnIdentifier) ? COLLECT_NO_DICT
                                            : COLLECT_EMPTY;
                                    return dict;
                                } else {
                                    collectResult = COLLECT_EMPTY;
                                    return Optional.empty();
                                }
                            }

                        } catch (RuntimeException e) {
                            throw e;
                        } catch (Exception e) {
                            throw new CompletionException(e);
                        } finally {
                            if (collectResult != null) {
                                recordCollect(collectResult, startNanos);
                            }
                        }
                    }, executor);
                    // Rejected columns are also in NO_DICT_STRING_COLUMNS (which short-circuits lookups),
                    // so their cached empty is redundant and never invalidated -- drop it so empties can't
                    // pile up under the byte cap. Async so it runs after Caffeine stores the entry.
                    future.whenCompleteAsync((result, throwable) -> {
                        if (throwable == null && result != null && !result.isPresent()
                                && NO_DICT_STRING_COLUMNS.contains(columnIdentifier)) {
                            dictStatistics.synchronous().invalidate(columnIdentifier);
                        }
                    }, executor);
                    return future;
                }

                @Override
                public CompletableFuture<Optional<ColumnDict>> asyncReload(
                        @NonNull ColumnIdentifier key, @NonNull Optional<ColumnDict> oldValue,
                        @NonNull Executor executor) {
                    return asyncLoad(key, executor);
                }
            };

    // Bounded by total dict bytes, not entry count. Empty Optional (non-low-card column) weighs 1.
    private final AsyncLoadingCache<ColumnIdentifier, Optional<ColumnDict>> dictStatistics = Caffeine.newBuilder()
            .maximumWeight(Config.low_cardinality_dict_cache_max_bytes)
            .weigher((Weigher<ColumnIdentifier, Optional<ColumnDict>>) (key, value) ->
                    ENTRY_OVERHEAD_BYTES + value.map(ColumnDict::getByteSize).orElse(0))
            .executor(ThreadPoolManager.getStatsCacheThread())
            .buildAsync(dictLoader);

    // Whether the table has more tablets than dict_collect_max_tablets (<= 0 disables the limit).
    private static boolean exceedsTabletLimit(ColumnIdentifier columnIdentifier) {
        int tabletLimit = Config.dict_collect_max_tablets;
        if (tabletLimit <= 0) {
            return false;
        }
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(columnIdentifier.getDbId(), columnIdentifier.getTableId());
        if (!(table instanceof OlapTable olapTable)) {
            return false;
        }
        long tabletNum;
        // A schema change removes the base index before it promotes the new one, so do not count in between.
        try (AutoCloseableLock ignore = new AutoCloseableLock(columnIdentifier.getDbId(), table.getId(), LockType.READ)) {
            tabletNum = ColumnMinMaxMgr.countMetaScanTablets(olapTable);
        }
        if (tabletNum <= tabletLimit) {
            return false;
        }
        LOG.info("skip collecting dictionary table:{} column:{}, it has {} tablets, more than " +
                "dict_collect_max_tablets: {}", table.getId(), columnIdentifier.getColumnName(), tabletNum, tabletLimit);
        return true;
    }

    // Label values of low_cardinality_dict_collect_total: a usable dict; a column that cannot have one (not a
    // low-cardinality string column, too many values or too many bytes); no statistics row or no values from the
    // BE; an error.
    @VisibleForTesting
    static final String COLLECT_COLLECTED = "collected";
    @VisibleForTesting
    static final String COLLECT_NO_DICT = "no_dict";
    @VisibleForTesting
    static final String COLLECT_EMPTY = "empty";
    @VisibleForTesting
    static final String COLLECT_FAILED = "failed";
    // Label values of low_cardinality_dict_invalidate_total: the planner found the dict older than the table's dict
    // version (a load, a new loaded partition); or removeGlobalDict dropped it (a load that added values, schema
    // change, partition replacement, invalidate_global_dict). Only "removed" counts toward the thrash guard.
    @VisibleForTesting
    static final String INVALIDATE_OUT_OF_DATE = "out_of_date";
    @VisibleForTesting
    static final String INVALIDATE_REMOVED = "removed";
    // A load became visible that was not checked against the dict (removeGlobalDictsNotValidatedBy); a collection
    // was running when a load became visible, and its result is discarded. Neither counts toward the thrash guard.
    @VisibleForTesting
    static final String INVALIDATE_NOT_CHECKED_BY_LOAD = "not_checked_by_load";
    @VisibleForTesting
    static final String INVALIDATE_COLLECTION_DISCARDED = "collection_discarded";
    // Every load into a table drops the dicts of its JSON columns' subfields (removeGlobalDictForJson).
    @VisibleForTesting
    static final String INVALIDATE_JSON_SUBFIELD = "json_subfield";

    private static void recordCollect(String result, long startNanos) {
        if (MetricRepo.hasInit) {
            MetricRepo.HISTO_LOW_CARDINALITY_DICT_COLLECT_LATENCY_MS.update(
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos));
            MetricRepo.COUNTER_LOW_CARDINALITY_DICT_COLLECT.getMetric(result).increase(1L);
        }
    }

    private static void recordInvalidate(String reason) {
        if (MetricRepo.hasInit) {
            MetricRepo.COUNTER_LOW_CARDINALITY_DICT_INVALIDATE.getMetric(reason).increase(1L);
        }
    }

    private Optional<ColumnDict> deserializeColumnDict(long tableId, ColumnId columnName, TStatisticData statisticData) {
        if (statisticData.dict == null) {
            throw new RuntimeException("Collect dict error in BE");
        }
        TGlobalDict tGlobalDict = statisticData.dict;
        ImmutableMap.Builder<ByteBuffer, Integer> dicts = ImmutableMap.builder();
        if (!tGlobalDict.isSetIds()) {
            return Optional.empty();
        }
        int dictSize = tGlobalDict.getIdsSize();
        ColumnIdentifier columnIdentifier = new ColumnIdentifier(tableId, columnName);
        if (dictSize > LOW_CARDINALITY_THRESHOLD) {
            NO_DICT_STRING_COLUMNS.add(columnIdentifier);
            return Optional.empty();
        } else {
            int dictDataSize = 0;
            for (int i = 0; i < dictSize; i++) {
                // a UTF-8 code may take up to 3 bytes
                ByteBuffer buf = tGlobalDict.strings.get(i);
                dictDataSize += buf.limit() - buf.position();
                // string offsets
                dictDataSize += 4;
            }
            // 1M
            final int DICT_PAGE_MAX_SIZE = 1024 * 1024;
            // If the dictionary data size exceeds 1M,
            // we won't use the global dictionary optimization.
            // In this case BE cannot guarantee that the dictionary page
            // will be generated after the compaction.
            // Additional 32 bytes reserved for security.
            if (dictDataSize > DICT_PAGE_MAX_SIZE - 32) {
                NO_DICT_STRING_COLUMNS.add(columnIdentifier);
                return Optional.empty();
            }
        }
        for (int i = 0; i < dictSize; ++i) {
            dicts.put(tGlobalDict.strings.get(i), tGlobalDict.ids.get(i));
        }
        LOG.info("collected dictionary table:{} column:{}, version:{} size:{}",
                tableId, columnName, statisticData.meta_version, dictSize);
        return Optional.of(new ColumnDict(dicts.build(), statisticData.meta_version));
    }

    @Override
    public boolean hasGlobalDict(OlapTable scanTable, ColumnId columnName, long versionTime) {
        long tableId = scanTable.getId();
        ColumnIdentifier columnIdentifier = new ColumnIdentifier(tableId, columnName);
        // A dump-seeded dict is authoritative for replay; deliberately ignore versionTime (the recreated
        // replay table has a fresh, larger version that would otherwise fail the version gate below).
        // REPLAY_DICTS is empty outside ReplayFromDump, so the isEmpty() guard makes this a no-op in production.
        if (!REPLAY_DICTS.isEmpty() && REPLAY_DICTS.containsKey(columnIdentifier)) {
            return true;
        }
        if (NO_DICT_STRING_COLUMNS.contains(columnIdentifier)) {
            LOG.debug("{}-{} isn't low cardinality string column", tableId, columnName);
            return false;
        }

        if (FORBIDDEN_DICT_TABLE_IDS.contains(tableId)) {
            LOG.debug("table {} forbid low cardinality global dict", tableId);
            return false;
        }

        long dbId = resolveDbId(scanTable);
        Table table = dbId == -1 ? null : GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(dbId, tableId);
        if (table == null) {
            LOG.debug("{} couldn't find db id", columnName);
            return false;
        }
        columnIdentifier.setDbId(dbId);

        // Column-level persisted forbid (survives FE restart / leader failover): the dictionary thrash
        // guard records such columns as a table property, checked here so they stop being collected.
        if (table instanceof OlapTable olapTable && olapTable.isNoDictColumn(columnName.getId())) {
            LOG.debug("table {} column {} is a persisted no-dict column", tableId, columnName);
            return false;
        }

        CompletableFuture<Optional<ColumnDict>> result = dictStatistics.get(columnIdentifier);
        if (result.isDone()) {
            Optional<ColumnDict> realResult;
            try {
                realResult = result.get();
            } catch (Exception e) {
                LOG.warn(String.format("get dict cache for %d: %s failed", tableId, columnName), e);
                return false;
            }
            if (!realResult.isPresent()) {
                LOG.debug("Invalidate column {} dict cache because don't present", columnName);
                dictStatistics.synchronous().invalidate(columnIdentifier);
            } else if (realResult.get().getVersion() < versionTime) {
                // INFO, like "remove dict" below: this is the other way a dict is dropped, and the thrash guard
                // does not see it.
                // Conditional on the entry seen here, so that planners racing on the same stale dict count and
                // log it once, and an entry another thread replaced meanwhile is kept.
                if (dictStatistics.asMap().remove(columnIdentifier, result)) {
                    LOG.info("invalidate dict for table:{} column:{} because it is out of date: dict version {} < {}",
                            tableId, columnName, realResult.get().getVersion(), versionTime);
                    recordInvalidate(INVALIDATE_OUT_OF_DATE);
                }
            } else {
                return true;
            }
        }
        LOG.debug("{} first get column dict", columnName);
        return false;
    }

    // The analyzer records the database on every OLAP table it resolves, including a view's base tables. The
    // statement's database set cannot stand in for it: it holds only the databases the user wrote, so a table
    // read through a view in another database would never get its dict. A materialized view picked by a rewrite
    // was not resolved by the analyzer, but knows its database itself; fall back to that set for anything else.
    private static long resolveDbId(OlapTable table) {
        if (table instanceof MaterializedView mv) {
            return mv.getDbId();
        }
        Optional<Long> dbId = table.mayGetDatabaseId();
        if (dbId.isPresent()) {
            return dbId.get();
        }
        for (Long id : ConnectContext.get().getCurrentSqlDbIds()) {
            Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(id);
            if (db != null && GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(id, table.getId()) != null) {
                return id;
            }
        }
        return -1;
    }

    @Override
    public boolean hasGlobalDict(long tableId, ColumnId columnName) {
        ColumnIdentifier columnIdentifier = new ColumnIdentifier(tableId, columnName);
        if (!REPLAY_DICTS.isEmpty() && REPLAY_DICTS.containsKey(columnIdentifier)) {
            return true;
        }
        if (NO_DICT_STRING_COLUMNS.contains(columnIdentifier)) {
            LOG.debug("{} isn't low cardinality string column", columnName);
            return false;
        }

        if (FORBIDDEN_DICT_TABLE_IDS.contains(tableId)) {
            LOG.debug("table {} forbid low cardinality global dict", tableId);
            return false;
        }

        return dictStatistics.asMap().containsKey(columnIdentifier);
    }

    @Override
    public void removeGlobalDict(OlapTable table, ColumnId columnName) {
        long tableId = table.getId();
        ColumnIdentifier columnIdentifier = new ColumnIdentifier(tableId, columnName);

        // skip dictionary operator in checkpoint thread
        if (GlobalStateMgr.isCheckpointThread()) {
            return;
        }

        if (!dictStatistics.asMap().containsKey(columnIdentifier)) {
            return;
        }

        LOG.info("remove dict for table:{} column:{}", tableId, columnName);
        dictStatistics.synchronous().invalidate(columnIdentifier);
        recordInvalidate(INVALIDATE_REMOVED);

        // A real present->invalidated transition just happened (the containsKey guard above skips the
        // no-op case where the dictionary is already absent). Record it and, if this column keeps
        // thrashing, forbid it so it stops being collected.
        recordInvalidationAndMaybeForbid(table, columnName, columnIdentifier);

        // Remove all subfields' dicts if the column is a JSON type
        try {
            List<String> parts = SubfieldAccessPathNormalizer.parseSimpleJsonPath(columnName.getId());
            if (parts.size() > 1) {
                String rootColumn = parts.get(0);
                columnIdentifier = new ColumnIdentifier(tableId, ColumnId.create(rootColumn));

                // Set dbId for the columnIdentifier to enable MetaUtils.getColumnByColumnId lookup
                long dbId = MetaUtils.lookupDbIdByTable(table);
                if (dbId != -1) {
                    columnIdentifier.setDbId(dbId);
                    Column column = MetaUtils.getColumnByColumnId(columnIdentifier);
                    if (column.getType().isJsonType()) {
                        removeGlobalDictForJson(tableId, column.getColumnId());
                    }
                } else {
                    LOG.debug("Could not find db id for table {}, skipping JSON subfield cleanup", tableId);
                }
            }
        } catch (Exception ignored) {
        }
    }

    // Track one dictionary invalidation for a column and, when a column is invalidated too frequently,
    // forbid collecting its dictionary. Frequent invalidation signals a column unsuited to the global
    // dictionary: a rolling low-cardinality column whose values keep turning over, and/or the
    // high-concurrency version race it triggers (each re-collection bumps the collected version, so
    // in-flight loads that carry the older version invalidate it again on commit). Both funnel through
    // removeGlobalDict and are counted here; either way the remedy is the same -- stop collecting it.
    // Forbidding only disables an optimization, so it is always correctness-safe. The in-memory entry
    // takes effect immediately; the forbid is also persisted (asynchronously) as a table property so it
    // survives FE restart / leader failover.
    private void recordInvalidationAndMaybeForbid(OlapTable table, ColumnId columnName,
                                                  ColumnIdentifier columnIdentifier) {
        if (recordInvalidationAndCheckThreshold(columnIdentifier)) {
            NO_DICT_STRING_COLUMNS.add(columnIdentifier);
            DICT_INVALIDATION_HISTORY.invalidate(columnIdentifier);
            LOG.info("forbid global dict for table:{} column:{} due to dictionary thrashing " +
                            "(>= {} invalidations within {}s); it will stop being collected",
                    columnIdentifier.getTableId(), columnName,
                    Config.dict_thrash_guard_threshold, Config.dict_thrash_guard_window_sec);
            persistNoDictColumnAsync(table, columnName);
        }
    }

    // Record one invalidation of this column and return true once it has been invalidated at least
    // dict_thrash_guard_threshold times within dict_thrash_guard_window_sec (the thrash condition).
    private boolean recordInvalidationAndCheckThreshold(ColumnIdentifier columnIdentifier) {
        if (!Config.enable_dict_thrash_guard || Config.dict_thrash_guard_threshold <= 0) {
            return false;
        }
        long now = System.currentTimeMillis();
        long windowMs = Math.max(1, Config.dict_thrash_guard_window_sec) * 1000L;
        InvalidationWindow w = DICT_INVALIDATION_HISTORY.get(columnIdentifier, k -> new InvalidationWindow());
        int count;
        synchronized (w) {
            if (w.count == 0 || now - w.windowStartMs > windowMs) {
                w.windowStartMs = now;
                w.count = 1;
            } else {
                w.count++;
            }
            count = w.count;
        }
        return count >= Config.dict_thrash_guard_threshold;
    }

    // Persist the column-level forbid so it survives restart. MUST run off the caller's thread:
    // removeGlobalDict is invoked from the transaction-apply path, which may hold db/txn locks, while
    // the persist takes a table WRITE lock and writes an edit log -- doing that inline risks a deadlock
    // or lock-order violation. Running it on a separate thread (with no other locks held) is safe, and
    // leader-only because only the leader writes edit logs (followers get it via replay).
    private void persistNoDictColumnAsync(OlapTable table, ColumnId columnName) {
        if (table == null || !GlobalStateMgr.getCurrentState().isLeader()) {
            return;
        }
        long dbId = MetaUtils.lookupDbIdByTable(table);
        if (dbId == -1) {
            return;
        }
        long tableId = table.getId();
        String col = columnName.getId();
        try {
            ThreadPoolManager.getStatsCacheThread().execute(() -> {
                try {
                    GlobalStateMgr.getCurrentState().getLocalMetastore()
                            .disableGlobalDictForColumn(dbId, tableId, col);
                } catch (Exception e) {
                    LOG.warn("failed to persist no-dict column table:{} column:{}", tableId, col, e);
                }
            });
        } catch (Exception e) {
            LOG.warn("failed to submit no-dict persist task table:{} column:{}", tableId, col, e);
        }
    }

    @Override
    public void disableGlobalDict(long tableId) {
        LOG.debug("disable dict optimize for table {}", tableId);
        FORBIDDEN_DICT_TABLE_IDS.add(tableId);
    }

    @Override
    public void enableGlobalDict(long tableId) {
        FORBIDDEN_DICT_TABLE_IDS.remove(tableId);
        // Give this table a clean slate: drop any of its columns that the thrash guard (or the
        // cardinality check) previously forbade, so collection can be retried after an explicit enable.
        NO_DICT_STRING_COLUMNS.removeIf(columnIdentifier -> columnIdentifier.getTableId() == tableId);
        DICT_INVALIDATION_HISTORY.asMap().keySet().removeIf(columnIdentifier -> columnIdentifier.getTableId() == tableId);
    }

    // Clear the in-memory forbid state for specific columns. Called from ALTER TABLE ... ENABLE DICTIONARY
    // (and its edit-log replay) so an explicit ENABLE takes effect on every FE immediately, without waiting
    // for a restart. hasGlobalDict() checks NO_DICT_STRING_COLUMNS before the persisted noDictColumns, so
    // clearing the persisted property alone is not enough. Only the named columns are cleared, so a
    // cardinality-based forbid on some other column is untouched; if one of these columns was actually
    // high-cardinality it is simply re-derived on the next collection (correctness-safe).
    @Override
    public void clearForbiddenColumns(long tableId, Set<String> columnNames) {
        if (columnNames == null || columnNames.isEmpty()) {
            return;
        }
        NO_DICT_STRING_COLUMNS.removeIf(ci -> ci.getTableId() == tableId
                && columnNames.contains(ci.getColumnName().getId()));
        DICT_INVALIDATION_HISTORY.asMap().keySet().removeIf(ci -> ci.getTableId() == tableId
                && columnNames.contains(ci.getColumnName().getId()));
    }

    @Override
    public boolean isColumnForbidden(long tableId, String columnName) {
        return NO_DICT_STRING_COLUMNS.stream()
                .anyMatch(ci -> ci.getTableId() == tableId && ci.getColumnName().getId().equals(columnName));
    }

    @Override
    public void updateGlobalDict(OlapTable table, ColumnId columnName, long collectedVersion,
                                 long versionTime, Long contentIdentity) {
        // skip dictionary operator in checkpoint thread
        if (GlobalStateMgr.isCheckpointThread()) {
            return;
        }

        long tableId = table.getId();
        ColumnIdentifier columnIdentifier = new ColumnIdentifier(tableId, columnName);
        if (!dictStatistics.asMap().containsKey(columnIdentifier)) {
            return;
        }

        CompletableFuture<Optional<ColumnDict>> future = dictStatistics.getIfPresent(columnIdentifier);

        if (future != null && future.isDone()) {
            try {
                Optional<ColumnDict> columnOptional = future.get();
                if (columnOptional.isPresent()) {
                    ColumnDict columnDict = columnOptional.get();
                    long lastVersion = columnDict.getVersion();
                    long dictCollectVersion = columnDict.getCollectedVersion();
                    if (collectedVersion != dictCollectVersion) {
                        LOG.info("remove dict by unmatched version {}:{}", collectedVersion, dictCollectVersion);
                        removeGlobalDict(table, columnName);
                        return;
                    }
                    if (contentIdentity != null && contentIdentity != columnDict.getContentIdentity()) {
                        LOG.info("remove dict by unmatched content identity for table:{} column:{} received:{} expected:{}",
                                tableId, columnName, contentIdentity, columnDict.getContentIdentity());
                        removeGlobalDict(table, columnName);
                        return;
                    }
                    // A load that became visible out of commit order must not move the version back.
                    long newVersion = Math.max(lastVersion, versionTime);
                    columnDict.updateVersion(newVersion);
                    LOG.info("update dict for table {} column {} from version {} to {}", tableId, columnName,
                            lastVersion, newVersion);
                }
            } catch (Exception e) {
                LOG.warn(String.format("update dict cache for %d: %s failed", tableId, columnName), e);
            }
        }
    }

    @Override
    public Optional<ColumnDict> getGlobalDict(long tableId, ColumnId columnName) {
        ColumnIdentifier columnIdentifier = new ColumnIdentifier(tableId, columnName);
        if (!REPLAY_DICTS.isEmpty()) {
            ColumnDict replayDict = REPLAY_DICTS.get(columnIdentifier);
            if (replayDict != null) {
                return Optional.of(replayDict);
            }
        }
        CompletableFuture<Optional<ColumnDict>> columnFuture = dictStatistics.get(columnIdentifier);
        if (columnFuture.isDone()) {
            try {
                return columnFuture.get();
            } catch (Exception e) {
                LOG.warn(String.format("get dict cache for %d: %s failed", tableId, columnName), e);
            }
        }
        return Optional.empty();
    }

    public Optional<ColumnDict> getGlobalDictSync(OlapTable table, ColumnId columnName) {
        long tableId = table.getId();
        ColumnIdentifier columnIdentifier = new ColumnIdentifier(tableId, columnName);

        // NOTE: it's used to patch the dbId, because asyncLoad requires the dbId
        long dbId = MetaUtils.lookupDbIdByTable(table);
        if (dbId == -1) {
            throw new RuntimeException("table not found " + tableId);
        }
        columnIdentifier.setDbId(dbId);

        CompletableFuture<Optional<ColumnDict>> columnFuture = dictStatistics.get(columnIdentifier);
        try {
            return columnFuture.get();
        } catch (Exception e) {
            LOG.warn(String.format("get dict cache for %d: %s failed", tableId, columnName), e);
        }
        return Optional.empty();
    }

    // The entry of a collection whose result removeGlobalDictsNotValidatedBy discarded: it completes empty when the
    // collection finishes.
    private static final class DiscardedCollection extends CompletableFuture<Optional<ColumnDict>> {
    }

    // TODO(murphy) support an efficient dict cache for JSON subfields
    @Override
    public boolean hasGlobalDictForJson(long tableId, ColumnId columnName) {
        // TODO(murphy) optimizer performance
        return dictStatistics.asMap().keySet().stream().anyMatch(column -> {
            if (column.getTableId() != tableId) {
                return false;
            }
            List<String> parts = SubfieldAccessPathNormalizer.parseSimpleJsonPath(column.getColumnName().getId());
            if (parts.size() > 1 && parts.get(0).equalsIgnoreCase(columnName.getId())) {
                return true;
            }
            return false;
        });
    }

    // TODO(murphy) support an efficient dict cache for JSON subfields
    @Override
    public List<ColumnDict> getGlobalDictForJson(long tableId, ColumnId columnName) {
        // TODO(murphy) optimizer performance
        return dictStatistics.synchronous().asMap().entrySet().stream().filter(kv -> {
            ColumnIdentifier column = kv.getKey();
            if (column.getTableId() != tableId) {
                return false;
            }
            List<String> parts = SubfieldAccessPathNormalizer.parseSimpleJsonPath(column.getColumnName().getId());
            if (parts.size() > 1 && parts.get(0).equalsIgnoreCase(columnName.getId())) {
                return true;
            }
            return false;
        }).flatMap(x -> x.getValue().stream()).toList();
    }

    // Called once a load's partitions are visible: after the dicts it reported invalid are removed, before the ones
    // it reported valid take its version. A dict is safe only while every load that became visible since it was
    // collected was checked against it, which a load reports through ValidDictCacheColumns. So every dict of the
    // table the load did not report valid is dropped. A string column the load wrote without a dict is reported
    // invalid and already dropped, so the ones left are the columns the load reported nothing for: a primary key
    // partial update that leaves the column out (its new rows take the column's default), and ARRAY<VARCHAR>
    // columns, which loads never report. When loads become visible in version order the planner's version check
    // would refuse these dicts at its next lookup anyway. Dropping them here also covers what that check misses: a
    // load that becomes visible out of commit order (shared-nothing, where the version time is the commit time) and
    // leaves the table's version time where it was, and a load that reported nothing followed by a checked one
    // whose version updateGlobalDict would then give the dict. Not counted toward the thrash guard: a load that was
    // not checked against a dict says nothing about the column.
    //
    // A collection still running may or may not have read the load. It is left to finish, so that a column has one
    // collection at a time as before, but its result is not used: the entry completes empty, hasGlobalDict drops it
    // at its next lookup, and the lookup after that collects again, as it would after refusing an out-of-date dict.
    @Override
    public void removeGlobalDictsNotValidatedBy(OlapTable table, Collection<ColumnId> validColumns) {
        if (GlobalStateMgr.isCheckpointThread()) {
            return;
        }
        long tableId = table.getId();
        // Looked up by the table's own columns, so a publish costs O(columns) whatever else the cache holds. JSON
        // subfield dicts are not looked up. No load reports them valid, so updateGlobalDict never advances them and
        // the planner's version check refuses them after any later load. That leaves out-of-order visibility, and
        // there every shared-nothing load drops them anyway (removeGlobalDictForJson).
        for (Column column : table.getFullSchema()) {
            ColumnIdentifier columnIdentifier = new ColumnIdentifier(tableId, column.getColumnId());
            CompletableFuture<Optional<ColumnDict>> future = dictStatistics.getIfPresent(columnIdentifier);
            if (future == null) {
                continue;
            }
            // Conditional on the entry seen here, so that an entry a planner replaced meanwhile is left alone.
            if (future instanceof DiscardedCollection) {
                // An earlier load already discarded this collection's result.
                continue;
            }
            if (!future.isDone()) {
                DiscardedCollection discarded = new DiscardedCollection();
                future.whenComplete((dict, error) -> discarded.complete(Optional.empty()));
                if (dictStatistics.asMap().replace(columnIdentifier, future, discarded)) {
                    LOG.info("discard the running dict collection for table:{} column:{} because a load became " +
                            "visible while it ran", tableId, column.getColumnId());
                    recordInvalidate(INVALIDATE_COLLECTION_DISCARDED);
                }
            } else if (!future.isCompletedExceptionally() && future.join().isPresent()
                    && !validColumns.contains(column.getColumnId())) {
                // An empty entry is not used for planning, and hasGlobalDict drops it at the next lookup.
                if (dictStatistics.asMap().remove(columnIdentifier, future)) {
                    LOG.info("remove dict for table:{} column:{} because a load that was not checked against it " +
                            "became visible", tableId, column.getColumnId());
                    recordInvalidate(INVALIDATE_NOT_CHECKED_BY_LOAD);
                }
            }
        }
    }

    // TODO(murphy) support an efficient dict cache for JSON subfields
    @Override
    public void removeGlobalDictForJson(long tableId, ColumnId columnName) {
        if (GlobalStateMgr.isCheckpointThread()) {
            return;
        }
        // TODO(murphy) optimizer performance
        // Remove all global dict entries for JSON subfields of the given column in the given table.
        // This is used to invalidate all dicts for subfields of a JSON column (e.g., c2.f1, c2.f2, etc.)
        List<ColumnIdentifier> toRemove = new ArrayList<>();
        for (ColumnIdentifier column : dictStatistics.asMap().keySet()) {
            if (column.getTableId() != tableId) {
                continue;
            }
            List<String> parts = SubfieldAccessPathNormalizer.parseSimpleJsonPath(column.getColumnName().getId());
            if (parts.size() > 1 && parts.get(0).equalsIgnoreCase(columnName.getId())) {
                toRemove.add(column);
            }
        }
        for (ColumnIdentifier column : toRemove) {
            // Counted only if this call dropped it: a concurrent load may have dropped it first.
            if (dictStatistics.asMap().remove(column) != null) {
                recordInvalidate(INVALIDATE_JSON_SUBFIELD);
            }
        }
    }


    @Override
    public Map<String, Long> estimateCount() {
        return ImmutableMap.of("ColumnDict", (long) dictStatistics.asMap().size());
    }

    @Override
    public long estimateSize() {
        return Estimator.estimate(dictStatistics.asMap(), 20);
    }

    // Exact total dict bytes, maintained by Caffeine (O(1)). Serialized size, a lower bound on heap.
    public long getCacheWeightedBytes() {
        return dictStatistics.synchronous().policy().eviction()
                .map(eviction -> eviction.weightedSize().orElse(0L))
                .orElse(0L);
    }

    // Apply low_cardinality_dict_cache_max_bytes changes to the live cache. Called once, after GlobalStateMgr is up.
    public void registerConfigRefreshListener() {
        GlobalStateMgr.getCurrentState().getConfigRefreshDaemon().registerListener(this::refreshCacheMaximum);
    }

    private void refreshCacheMaximum() {
        dictStatistics.synchronous().policy().eviction().ifPresent(eviction -> {
            long oldMax = eviction.getMaximum();
            long newMax = Config.low_cardinality_dict_cache_max_bytes;
            if (oldMax != newMax) {
                eviction.setMaximum(newMax);
                LOG.info("update dict cache max bytes from {} to {}", oldMax, newMax);
            }
        });
    }
}
