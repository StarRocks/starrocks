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

package com.starrocks.statistic.columns;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.common.Config;
import com.starrocks.common.FeConstants;
import com.starrocks.common.util.FrontendDaemon;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.CatalogMgr;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.operator.logical.LogicalProjectOperator;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.operator.scalar.SubfieldOperator;
import com.starrocks.statistic.StatisticUtils;
import org.apache.commons.collections4.ListUtils;
import org.apache.commons.collections4.SetUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.stream.Collectors;

public class PredicateColumnsMgr {

    private static final Logger LOG = LogManager.getLogger(PredicateColumnsMgr.class);
    private static final PredicateColumnsMgr INSTANCE = new PredicateColumnsMgr();

    // Why Map? To update the usage
    private final Map<ColumnUsage, ColumnUsage> id2columnUsage = Maps.newConcurrentMap();
    private final Map<ExternalColumnUsage, ExternalColumnUsage> externalId2columnUsage = Maps.newConcurrentMap();

    // Keyed by hashed table_uuid; negative results (empty list, e.g. a table never queried) are
    // cached too, since a wide external table with no predicate columns yet would otherwise hit
    // the storage table on every auto-analyze cycle.
    private final Cache<String, List<ExternalColumnUsage>> externalQueryCache = Caffeine.newBuilder()
            .expireAfterWrite(Config.statistic_external_predicate_columns_cache_ttl_sec, TimeUnit.SECONDS)
            .maximumSize(10000)
            .<String, List<ExternalColumnUsage>>build();

    // how many projections a column ref is followed through to the subfield path it stands for
    private static final int MAX_PROJECTED_SUBFIELD_DEPTH = 4;

    public static PredicateColumnsMgr getInstance() {
        return INSTANCE;
    }

    // ============================ Record predicate columns from query ========================= //
    public void recordScanColumns(Map<ColumnRefOperator, Column> scanColumns, Table table, OptExpression optExpr) {
        if (!Config.enable_predicate_columns_collection) {
            return;
        }
        for (Column column : scanColumns.values()) {
            addOrUpdateColumnUsage(table, column, ColumnUsage.UseCase.NORMAL);
        }
    }

    public void recordPredicateColumns(ScalarOperator predicate, ColumnRefFactory factory, OptExpression optExpr) {
        if (!Config.enable_predicate_columns_collection) {
            return;
        }
        if (predicate == null) {
            return;
        }
        List<ColumnRefOperator> refs = Utils.collect(predicate, ColumnRefOperator.class);
        addOrUpdateColumnUsage(refs, factory, ColumnUsage.UseCase.PREDICATE, optExpr);
        addOrUpdateSubfieldUsage(predicate, factory, ColumnUsage.UseCase.PREDICATE, optExpr);
    }

    public void recordJoinPredicate(List<BinaryPredicateOperator> onPredicates, ColumnRefFactory factory,
                                    OptExpression optExpr) {
        if (!Config.enable_predicate_columns_collection) {
            return;
        }
        for (BinaryPredicateOperator op : onPredicates) {
            List<ColumnRefOperator> refs = Utils.collect(op, ColumnRefOperator.class);
            addOrUpdateColumnUsage(refs, factory, ColumnUsage.UseCase.JOIN, optExpr);
            addOrUpdateSubfieldUsage(op, factory, ColumnUsage.UseCase.JOIN, optExpr);
        }
    }

    public void recordGroupByColumns(Map<ColumnRefOperator, CallOperator> aggregations,
                                     List<ColumnRefOperator> groupBys,
                                     ColumnRefFactory factory, OptExpression optExpr) {
        if (!Config.enable_predicate_columns_collection) {
            return;
        }
        for (var entry : aggregations.entrySet()) {
            if (entry.getValue().isDistinct()) {
                List<ColumnRefOperator> refs = Utils.collect(entry.getValue(), ColumnRefOperator.class);
                addOrUpdateColumnUsage(refs, factory, ColumnUsage.UseCase.DISTINCT, optExpr);
            }
        }

        addOrUpdateColumnUsage(groupBys, factory, ColumnUsage.UseCase.GROUP_BY, optExpr);
    }

    public void recordWindowPartitionBy(List<ScalarOperator> partitionByList, ColumnRefFactory factory,
                                        OptExpression optExpr) {
        if (!Config.enable_predicate_columns_collection) {
            return;
        }
        for (var partitionBy : ListUtils.emptyIfNull(partitionByList)) {
            List<ColumnRefOperator> refs = Utils.collect(partitionBy, ColumnRefOperator.class);
            addOrUpdateColumnUsage(refs, factory, ColumnUsage.UseCase.GROUP_BY, optExpr);
        }
    }

    private void addOrUpdateColumnUsage(List<ColumnRefOperator> refs, ColumnRefFactory factory,
                                        ColumnUsage.UseCase useCase, OptExpression optExpr) {
        for (ColumnRefOperator ref : ListUtils.emptyIfNull(refs)) {
            try {
                var tables = Utils.resolveColumnRefRecursive(ref, factory, optExpr);
                for (var column : ListUtils.emptyIfNull(tables)) {
                    addOrUpdateColumnUsage(column.first, column.second, useCase);
                }
            } catch (Exception e) {
                LOG.warn("failed to resolve column ref {} from expr {}", ref, optExpr);
            }
        }
    }

    // An external table also records the STRUCT subfield path an expression reads (s.a), besides its column (s), so
    // that ANALYZE ... PREDICATE COLUMNS can collect the path. Native tables keep usage by column id, which cannot
    // name a path.
    private void addOrUpdateSubfieldUsage(ScalarOperator expr, ColumnRefFactory factory, ColumnUsage.UseCase useCase,
                                          OptExpression optExpr) {
        addOrUpdateSubfieldUsage(expr, factory, useCase, optExpr, 0);
    }

    private void addOrUpdateSubfieldUsage(ScalarOperator expr, ColumnRefFactory factory, ColumnUsage.UseCase useCase,
                                          OptExpression optExpr, int depth) {
        if (!Config.enable_external_predicate_columns_collection
                || !Config.enable_external_subfield_statistics_auto_collection) {
            return;
        }
        for (SubfieldOperator subfield : Utils.collect(expr, SubfieldOperator.class)) {
            if (!(subfield.getChild(0) instanceof ColumnRefOperator ref)) {
                continue;
            }
            try {
                for (var column : ListUtils.emptyIfNull(Utils.resolveColumnRefRecursive(ref, factory, optExpr))) {
                    if (!column.first.isNativeTableOrMaterializedView()) {
                        String path = column.second.getName() + "." + String.join(".", subfield.getFieldNames());
                        addOrUpdateExternalColumnUsage(column.first, path, useCase);
                    }
                }
            } catch (Exception e) {
                LOG.warn("failed to resolve subfield {} from expr {}", subfield, optExpr);
            }
        }
        if (depth >= MAX_PROJECTED_SUBFIELD_DEPTH) {
            return;
        }
        // A rewrite can move the path into a projection below and leave a column ref in its place (a join's
        // `ON s.a = t.b` becomes `ON x = t.b` over a Project `x: s.a`): follow the ref to the path it stands for.
        for (ColumnRefOperator ref : Utils.collect(expr, ColumnRefOperator.class)) {
            ScalarOperator projected = projectedExpression(ref, optExpr);
            if (projected != null && !Utils.collect(projected, SubfieldOperator.class).isEmpty()) {
                addOrUpdateSubfieldUsage(projected, factory, useCase, optExpr, depth + 1);
            }
        }
    }

    // The expression a projection under `optExpr` (a Project, or an operator's projection) computes `ref` with; null
    // when `ref` is not computed by one, or is just renamed.
    private static ScalarOperator projectedExpression(ColumnRefOperator ref, OptExpression optExpr) {
        if (optExpr == null) {
            return null;
        }
        Map<ColumnRefOperator, ScalarOperator> map = null;
        if (optExpr.getOp() instanceof LogicalProjectOperator project) {
            map = project.getColumnRefMap();
        } else if (optExpr.getOp().getProjection() != null) {
            map = optExpr.getOp().getProjection().getColumnRefMap();
        }
        ScalarOperator impl = map == null ? null : map.get(ref);
        if (impl != null && !impl.equals(ref)) {
            return impl;
        }
        for (OptExpression child : optExpr.getInputs()) {
            ScalarOperator found = projectedExpression(ref, child);
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    private void addOrUpdateColumnUsage(Table table, Column column, ColumnUsage.UseCase useCase) {
        if (table.isNativeTableOrMaterializedView()) {
            addOrUpdateNativeColumnUsage(table, column, useCase);
        } else {
            addOrUpdateExternalColumnUsage(table, column, useCase);
        }
    }

    private void addOrUpdateNativeColumnUsage(Table table, Column column, ColumnUsage.UseCase useCase) {
        Optional<ColumnUsage> mayUsage = ColumnUsage.build(column, table, useCase);
        if (mayUsage.isEmpty()) {
            return;
        }
        if (Database.isSystemOrInternalDatabase(mayUsage.get().getTableName().getDb())) {
            return;
        }
        ColumnUsage usage = mayUsage.get();
        ColumnUsage oldValue = id2columnUsage.computeIfAbsent(usage, k -> usage);
        oldValue.useNow(useCase);
    }

    private void addOrUpdateExternalColumnUsage(Table table, Column column, ColumnUsage.UseCase useCase) {
        addOrUpdateExternalColumnUsage(table, column.getName(), useCase);
    }

    private void addOrUpdateExternalColumnUsage(Table table, String columnName, ColumnUsage.UseCase useCase) {
        if (!Config.enable_external_predicate_columns_collection) {
            return;
        }
        if (!CatalogMgr.isExternalCatalog(table.getCatalogName()) || table.isTemporaryTable()) {
            return;
        }
        // The collection's own SQL groups by and filters on the columns it collects (and on pseudo columns such as
        // _file): recording it would keep a column no query uses any more from ever expiring.
        ConnectContext context = ConnectContext.get();
        if (context != null && context.isStatisticsContext()) {
            return;
        }
        ExternalColumnUsage usage = ExternalColumnUsage.build(columnName, table, useCase);
        ExternalColumnUsage oldValue = externalId2columnUsage.computeIfAbsent(usage, k -> usage);
        oldValue.useNow(useCase);
    }

    //==================================== Query ============================================ //
    public List<ColumnUsage> query(TableName tableName) {
        return queryByUseCase(tableName, ColumnUsage.UseCase.all());
    }

    public List<ColumnUsage> queryPredicateColumns(TableName tableName) {
        return queryByUseCase(tableName, ColumnUsage.UseCase.getPredicateColumnUseCase());
    }

    private List<ColumnUsage> queryByUseCase(TableName tableName, EnumSet<ColumnUsage.UseCase> useCases) {
        TableNamePredicate predicate = new TableNamePredicate(tableName);
        Predicate<ColumnUsage> useCasePredicate = (c) -> !SetUtils.intersection(c.getUseCases(), useCases).isEmpty();
        Predicate<ColumnUsage> pred = useCasePredicate.and(x -> predicate.test(x.getTableName()));
        if (FeConstants.runningUnitTest) {
            return id2columnUsage.values().stream().filter(pred).collect(Collectors.toList());
        } else {
            return getStorage().queryGlobalState(tableName, useCases).stream().filter(pred)
                    .collect(Collectors.toList());
        }
    }

    public List<ExternalColumnUsage> queryExternalPredicateColumns(Table table) {
        EnumSet<ColumnUsage.UseCase> useCases = ColumnUsage.UseCase.getPredicateColumnUseCase();
        String tableUuidHash = StatisticUtils.hashTableUuidForPkStorage(table.getUUID());
        Predicate<ExternalColumnUsage> pred = c -> !SetUtils.intersection(c.getUseCases(), useCases).isEmpty();
        List<ExternalColumnUsage> local = externalId2columnUsage.values().stream()
                .filter(x -> x.getTableUuidHash().equals(tableUuidHash))
                .filter(pred)
                .collect(Collectors.toList());
        if (FeConstants.runningUnitTest) {
            return local;
        }
        // The storage table is written every statistic_predicate_columns_persist_interval_sec and read through a
        // cache, so a column this FE recorded a moment ago is not in it yet: add what this FE holds in memory.
        List<ExternalColumnUsage> stored =
                externalQueryCache.get(tableUuidHash, key -> getExternalStorage().queryGlobalState(key, useCases));
        if (local.isEmpty()) {
            return stored;
        }
        Set<ExternalColumnUsage> merged = new LinkedHashSet<>(stored);
        merged.addAll(local);
        return new ArrayList<>(merged);
    }

    //==================================== Maintenance ============================================ //
    public void persist() {
        getStorage().persist(id2columnUsage.values());
    }

    public void persistExternal() {
        getExternalStorage().persist(externalId2columnUsage.values());
    }

    public void vacuum() {
        long ttlHour = Config.statistic_predicate_columns_ttl_hours;
        if (ttlHour < 0) {
            return;
        }
        LocalDateTime ttlTime = TimeUtils.getSystemNow().minusHours(ttlHour);
        Predicate<ColumnUsage> outdated = x -> x.getLastUsed().isBefore(ttlTime);

        long before = id2columnUsage.size();
        if (before > 0 && id2columnUsage.values().removeIf(outdated)) {
            long after = id2columnUsage.size();
            LOG.info("removed {} objects from predicate columns because of ttl {}", before - after,
                    Config.statistic_predicate_columns_ttl_hours);
        }

        // If the process crashed before vacuum the storage, the storage may be different from in-memory state,
        // but it doesn't matter. Because we will remove them finally.
        getStorage().vacuum(ttlTime);
    }

    public void vacuumExternal() {
        long ttlHour = Config.statistic_external_predicate_columns_ttl_hours;
        if (ttlHour < 0) {
            return;
        }
        LocalDateTime ttlTime = TimeUtils.getSystemNow().minusHours(ttlHour);
        Predicate<ExternalColumnUsage> outdated = x -> x.getLastUsed().isBefore(ttlTime);

        long before = externalId2columnUsage.size();
        if (before > 0 && externalId2columnUsage.values().removeIf(outdated)) {
            long after = externalId2columnUsage.size();
            LOG.info("removed {} objects from external predicate columns because of ttl {}", before - after,
                    Config.statistic_external_predicate_columns_ttl_hours);
        }

        getExternalStorage().vacuum(ttlTime);
    }

    public void restore() {
        List<ColumnUsage> state = getStorage().restore();
        for (ColumnUsage usage : ListUtils.emptyIfNull(state)) {
            id2columnUsage.merge(usage, usage, ColumnUsage::merge);
        }
    }

    public void restoreExternal() {
        List<ExternalColumnUsage> state = getExternalStorage().restore();
        for (ExternalColumnUsage usage : ListUtils.emptyIfNull(state)) {
            externalId2columnUsage.merge(usage, usage, ExternalColumnUsage::merge);
        }
    }

    private PredicateColumnsStorage getStorage() {
        return PredicateColumnsStorage.getInstance();
    }

    private ExternalPredicateColumnsStorage getExternalStorage() {
        return ExternalPredicateColumnsStorage.getInstance();
    }

    @VisibleForTesting
    public void reset() {
        id2columnUsage.clear();
        externalId2columnUsage.clear();
        externalQueryCache.invalidateAll();
    }

    @VisibleForTesting
    public void recordColumnUsageForTest(Table table, Column column, ColumnUsage.UseCase useCase) {
        addOrUpdateColumnUsage(table, column, useCase);
    }

    public void startDaemon() {
        DaemonThread.getInstance().start();
    }

    static class DaemonThread extends FrontendDaemon {

        private static final DaemonThread INSTANCE = new DaemonThread();

        public DaemonThread() {
            super("predicate-columns-daemon-thread", Config.statistic_predicate_columns_persist_interval_sec * 1000L);
        }

        public static DaemonThread getInstance() {
            return INSTANCE;
        }

        @Override
        protected void runAfterCatalogReady() {
            setInterval(Config.statistic_predicate_columns_persist_interval_sec * 1000L);

            PredicateColumnsMgr mgr = PredicateColumnsMgr.getInstance();

            // Native and external tables are tracked in separate in-memory maps and separate storage
            // tables, each with its own restore-gating sentinel; drive them independently so one
            // being un-restored (e.g. right after FE start) never blocks the other from persisting.
            PredicateColumnsStorage storage = PredicateColumnsStorage.getInstance();
            if (!storage.isSystemTableReady()) {
                LOG.warn("system table of predicate_columns is still not ready");
            } else if (!storage.isRestored()) {
                mgr.restore();
                storage.finishRestore();
            } else {
                mgr.vacuum();
                mgr.persist();
            }

            ExternalPredicateColumnsStorage externalStorage = ExternalPredicateColumnsStorage.getInstance();
            if (!externalStorage.isSystemTableReady()) {
                LOG.warn("system table of external_predicate_columns is still not ready");
            } else if (!externalStorage.isRestored()) {
                mgr.restoreExternal();
                externalStorage.finishRestore();
            } else {
                mgr.vacuumExternal();
                mgr.persistExternal();
            }
        }
    }

}
