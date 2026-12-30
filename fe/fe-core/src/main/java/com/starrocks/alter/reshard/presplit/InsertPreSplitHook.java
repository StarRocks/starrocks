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

package com.starrocks.alter.reshard.presplit;

import com.starrocks.authorization.AccessDeniedException;
import com.starrocks.authorization.PrivilegeType;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.common.Config;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.CatalogMgr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.analyzer.AnalyzerUtils;
import com.starrocks.sql.analyzer.Authorizer;
import com.starrocks.sql.ast.DmlStmt;
import com.starrocks.sql.ast.FileTableFunctionRelation;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.QueryRelation;
import com.starrocks.sql.ast.Relation;
import com.starrocks.sql.ast.SelectList;
import com.starrocks.sql.ast.SelectListItem;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.SetOperationRelation;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.StatementBase.ExplainLevel;
import com.starrocks.sql.ast.SubqueryRelation;
import com.starrocks.sql.ast.TableRef;
import com.starrocks.sql.ast.TableRelation;
import com.starrocks.sql.ast.ValuesRelation;
import com.starrocks.sql.common.MetaUtils;
import com.starrocks.warehouse.Warehouse;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Supplier;

/**
 * Single {@code StmtExecutor} &rarr; {@link PreSplitFlow} bridge for Sample-Based
 * Tablet Pre-Split on the {@code INSERT ... SELECT} paths (FILES, internal OLAP,
 * and external Iceberg sources). The hook runs pre-plan, outside the planner's
 * {@code PlannerMetaLocker}-scoped read lock, so it cannot deadlock with the
 * reshard daemon's write lock on the same target table.
 *
 * <p>The hook owns the parts of the flow that are common to both source kinds:
 * the statement-shape pre-filters, {@link SelectRelation} extraction, the
 * mutually-exclusive strategy selection, the per-path config gate, the
 * per-session opt-out, and target resolve + authorization. The conservative-skip
 * statement gates live alongside them: the statement-shape gates in
 * {@link #passesCommonPreFilters}, and the materialized-view gate in
 * {@link #resolveEligibleTable}, which admits a view only as its own system
 * refresh's static overwrite, and only a view without a row id (incremental
 * views go to the derived tier instead). Each {@link InsertPreSplitSource}
 * supplies the source-specific detection + resolve, and the submit flow (plus
 * the automatic-partition gate) lives in {@link PreSplitFlow}.
 *
 * <p>The entry point is fail-safe: any throw is swallowed and the load proceeds
 * without pre-split, because the hook runs before the planner and must never
 * abort an INSERT that would otherwise plan and run correctly.
 */
public final class InsertPreSplitHook {

    private static final Logger LOG = LogManager.getLogger(InsertPreSplitHook.class);

    /** Order matters only for reporting; matches() is mutually exclusive. */
    private static final List<InsertPreSplitSource> SOURCES =
            List.of(new FilesPreSplitSource(), new TablePreSplitSource());

    private InsertPreSplitHook() {
    }

    public static void maybeRunPreSplit(StatementBase parsedStmt, ConnectContext context) {
        try {
            tryRunPreSplit(parsedStmt, context);
        } catch (Throwable unexpected) {
            PreSplitProfile.recordOutcome("FAILED_FALLBACK");
            LOG.warn("Sample-Based Tablet Pre-Split (INSERT) hook failed; proceeding without pre-split", unexpected);
        }
    }

    /**
     * Runs the dynamic-overwrite variant after its transaction has been opened but before the
     * load is replanned and starts writing. Fail-safe like {@link #maybeRunPreSplit}: any failure
     * leaves the runtime auto-partition path to create or reuse the temporary partitions.
     */
    public static void maybeRunDynamicOverwritePreSplit(
            InsertStmt insertStmt, ConnectContext context, long overwriteTransactionId) {
        try {
            if (!passesDynamicOverwritePreFilters(insertStmt, context, overwriteTransactionId)) {
                return;
            }
            tryRunEligibleInsert(insertStmt, context, overwriteTransactionId,
                    PreSplitPartitionScope.unrestricted(), false, () -> lookUpInternalTarget(insertStmt, context));
        } catch (Throwable unexpected) {
            PreSplitProfile.recordOutcome("FAILED_FALLBACK");
            LOG.warn("Sample-Based Tablet Pre-Split (dynamic INSERT OVERWRITE) hook failed; "
                    + "proceeding without pre-split", unexpected);
        }
    }

    /**
     * Runs after a static overwrite job has cloned its source partitions to temporary partitions
     * and before the INSERT is replanned to write those temporary partitions.
     *
     * @param estimates the statement's estimated output, taken from the plan the optimizer already
     *                  built. Only the derived materialized-view route below reads it; the sampled
     *                  routes learn their input size from the sample itself.
     */
    public static void maybeRunStaticOverwritePreSplit(
            InsertStmt insertStmt, ConnectContext context,
            List<String> sourcePartitionNames, List<String> temporaryPartitionNames, Estimates estimates) {
        try {
            if (!passesStaticOverwritePreFilters(insertStmt, context)
                    || sourcePartitionNames == null || sourcePartitionNames.isEmpty()
                    || temporaryPartitionNames == null || temporaryPartitionNames.isEmpty()) {
                return;
            }
            PreSplitPartitionScope partitionScope =
                    PreSplitPartitionScope.staticOverwrite(sourcePartitionNames, temporaryPartitionNames);
            // Classify the target BEFORE tryRunEligibleInsert, which does not route a set-operation or
            // CTE query shape any further (it records at most an unsupported-shape skip). If this ran
            // after it, an incremental view refreshed by one of those shapes would never reach the
            // derived tier, which does not care what the refresh query looks like.
            ResolvedTable resolvedTable = resolveTarget(insertStmt, context);
            // An incremental view goes to the derived tier; a view without a row id falls through to the
            // sampled route, where resolveEligibleTable decides (see there for why only the system
            // static overwrite admits a view).
            if (resolvedTable != null && resolvedTable.olapTable() instanceof MaterializedView materializedView) {
                if (materializedView.getRowIdStrategy() != null) {
                    // Decided before the feature flag gets a say, so an incremental view this tier cannot
                    // key is not counted against this feature's own config gate.
                    if (!MaterializedViewRowIdBoundaries.isDerivable(materializedView)) {
                        PreSplitMetrics.recordEligibilitySkip(SkipReason.MATERIALIZED_VIEW_TARGET);
                        return;
                    }
                    // A multi-partition refresh of an auto-increment view is declined before the flag gets a
                    // say: turning the flag on would not make it eligible, so charging it to the config gate
                    // would misreport it. One counter serves the whole view, so each partition's ids sit in
                    // one band of the id space. Fingerprints are uniform in every partition, so a fingerprint
                    // view goes on to the flow, which carves all of them with the same cuts.
                    if (partitionScope.catalogPartitionNames().size() != 1
                            && !MaterializedViewRowIdBoundaries.isFingerprintRowId(materializedView)) {
                        PreSplitMetrics.recordEligibilitySkip(SkipReason.MULTIPLE_TEMPORARY_PARTITIONS);
                        return;
                    }
                    runStaticOverwriteMaterializedViewPreSplit(resolvedTable, context, partitionScope, estimates);
                    return;
                }
            }
            tryRunEligibleInsert(insertStmt, context, -1L, partitionScope, true, () -> resolvedTable);
        } catch (Throwable unexpected) {
            PreSplitProfile.recordOutcome("FAILED_FALLBACK");
            LOG.warn("Sample-Based Tablet Pre-Split (static INSERT OVERWRITE) hook failed; "
                    + "proceeding without pre-split", unexpected);
        }
    }

    /**
     * Derived-tier route for a static overwrite whose target is an incremental materialized view. The
     * sampled sources cannot serve one (see {@link #resolveEligibleTable}), but its hidden row-id sort
     * key needs no sample at all.
     *
     * <p>Deliberately does NOT run {@link #authorizeTargetSideEffects}. That re-check guards the
     * sampled paths because they read source data through an internal ROOT context, so it verifies the
     * invoking user could have read it and could have written the target. The derived tier reads
     * nothing whatsoever, which removes the first half; and the only way to reach this code is a
     * refresh of this view, which already required privileges on the view, which covers the second.
     * Adding the re-check anyway would be worse than redundant: an {@link AccessDeniedException} here
     * is swallowed by the caller's catch-all, so a context the authorizer happens to reject would turn
     * the feature into a silent no-op instead of an error anyone can see.
     */
    private static void runStaticOverwriteMaterializedViewPreSplit(
            ResolvedTable resolvedTable, ConnectContext context,
            PreSplitPartitionScope partitionScope, Estimates estimates) {
        // Both gates are checked here rather than left to TabletPreSplitCoordinator#maybeAct, which
        // checks them again: the flow below resolves its target and its boundary source first, and
        // each of those records its own skip reason, so reaching maybeAct with the flag off would
        // report a second, unrelated reason alongside DISABLED_BY_CONFIG. Returning here keeps it to
        // one recorded reason per statement, matching the sampled path.
        if (!Config.enable_tablet_pre_split_for_mv_refresh) {
            PreSplitMetrics.recordEligibilitySkip(SkipReason.DISABLED_BY_CONFIG);
            return;
        }
        if (PreSplitMetrics.shortCircuitOnSessionOptOut(context.getSessionVariable())) {
            return;
        }
        try (PreSplitProfile.Scope ignored = PreSplitProfile.startAttempt(context, LoadKind.MV_REFRESH)) {
            PreSplitProfile.recordTable(resolvedTable.olapTable().getName());
            PreSplitFlow.runStaticOverwriteMaterializedViewFlow(
                    resolvedTable.database(), resolvedTable.olapTable(), partitionScope, estimates,
                    context.getCurrentComputeResource(), context::isStatementCancelled);
        }
    }

    private static void tryRunPreSplit(StatementBase parsedStmt, ConnectContext context)
            throws AccessDeniedException {
        if (!(parsedStmt instanceof InsertStmt insertStmt)) {
            return;
        }
        if (!passesCommonPreFilters(insertStmt, context)) {
            return;
        }
        tryRunEligibleInsert(insertStmt, context, -1L,
                PreSplitPartitionScope.fromInsert(insertStmt), false, () -> lookUpInternalTarget(insertStmt, context));
    }

    /**
     * @param unsupportedShapeTarget supplies the target for the unsupported-shape record only; the static
     *                               overwrite route passes the result of its own lookup, null included, so
     *                               the target is never looked up twice
     */
    private static void tryRunEligibleInsert(
            InsertStmt insertStmt, ConnectContext context, long overwriteTransactionId,
            PreSplitPartitionScope partitionScope, boolean staticOverwrite,
            Supplier<ResolvedTable> unsupportedShapeTarget)
            throws AccessDeniedException {
        boolean admitPctView = staticOverwrite && insertStmt.isSystem();
        SelectRelation selectRelation = extractSelectRelation(insertStmt);
        if (selectRelation == null) {
            recordUnsupportedSourceShape(insertStmt, context, overwriteTransactionId, partitionScope, staticOverwrite,
                    admitPctView, unsupportedShapeTarget);
            return;
        }
        InsertPreSplitSource source = selectSource(insertStmt, selectRelation);
        if (source == null) {
            recordUnsupportedSourceShape(insertStmt, context, overwriteTransactionId, partitionScope, staticOverwrite,
                    admitPctView, unsupportedShapeTarget);
            return;
        }
        // Config gate AFTER candidate identification: only a real candidate whose path flag is off
        // records DISABLED_BY_CONFIG (no per-statement inflation, no double-count across sources).
        if (!source.configEnabled()) {
            PreSplitMetrics.recordEligibilitySkip(SkipReason.DISABLED_BY_CONFIG);
            return;
        }
        if (PreSplitMetrics.shortCircuitOnSessionOptOut(context.getSessionVariable())) {
            return;
        }
        try (PreSplitProfile.Scope ignored = PreSplitProfile.startAttempt(context, source.loadKind())) {
            ResolvedTable resolvedTable = resolveEligibleTable(insertStmt, context, admitPctView);
            if (resolvedTable == null) {
                PreSplitProfile.recordOutcome("SKIPPED: TARGET_NOT_ELIGIBLE");
                return;
            }
            PreSplitProfile.recordTable(resolvedTable.olapTable().getName());
            List<Column> sortKeyColumns = MetaUtils.getRangeDistributionColumns(resolvedTable.olapTable());
            if (!targetColumnListIsPreSplitSafe(insertStmt, resolvedTable.olapTable(), sortKeyColumns)) {
                PreSplitProfile.recordOutcome("SKIPPED: UNSUPPORTED_TARGET_COLUMN_LIST");
                return;
            }
            // A view gets here only as its own refresh (admitPctView), so the target re-check is skipped
            // for the reason runStaticOverwriteMaterializedViewPreSplit skips it: the refresh already
            // required privileges on the view, the INSERT check never applies to a view, and a denial
            // thrown here would be swallowed into a silent no-op. Its USAGE check on a non-default
            // warehouse is skipped with it, which widens nothing: the sampler runs on the compute
            // resource the refresh itself writes with. The SELECT re-check on the source, which the
            // ROOT sampler reads, still runs in prepare.
            if (!(resolvedTable.olapTable() instanceof MaterializedView)) {
                authorizeTargetSideEffects(resolvedTable, context);
            }

            PreSplitFlow.Prepared prepared = source.prepare(
                    insertStmt, selectRelation, resolvedTable.olapTable(), resolvedTable.database(), context);
            if (prepared == null) {
                PreSplitProfile.recordOutcome("SKIPPED: SOURCE_NOT_ELIGIBLE");
                return;
            }
            if (overwriteTransactionId > 0) {
                PreSplitFlow.runDynamicOverwriteFlow(resolvedTable.database(), resolvedTable.olapTable(),
                        prepared, source.loadKind(), context::isStatementCancelled, context, overwriteTransactionId);
            } else if (staticOverwrite) {
                PreSplitFlow.runStaticOverwriteFlow(resolvedTable.database(), resolvedTable.olapTable(),
                        prepared, source.loadKind(), context::isStatementCancelled, context, partitionScope);
            } else {
                PreSplitFlow.dispatch(resolvedTable.database(), resolvedTable.olapTable(),
                        prepared, source.loadKind(), context::isStatementCancelled, context, partitionScope);
            }
        }
    }

    /**
     * Cheap statement-shape gates, all of them about WHERE the load writes.
     *
     * <p>Deliberately no {@code PROPERTIES(...)} gate. There used to be one, declining any statement
     * written with a properties clause, and it was removed because it could not name a property it
     * was protecting against:
     *
     * <ul>
     *   <li>Most of {@code LoadStmt.PROPERTIES_SET} is shared load vocabulary that an INSERT ignores
     *       outright -- {@code partial_update}, {@code timezone}, {@code priority},
     *       {@code load_mem_limit}, the JSON options, {@code warehouse} -- read only by
     *       {@code LoadJob#setJobProperties}, which for an INSERT runs after {@code InsertPlanner}
     *       built the plan and the coordinator is already executing, and consumed from there only by
     *       {@code BrokerLoadJob}. On this path they are SHOW LOAD bookkeeping.</li>
     *   <li>The ones that ARE live only remove rows: {@code strict_mode} filters at the scan,
     *       {@code max_filter_ratio} decides commit-or-abort, {@code merge_condition} turns the
     *       upsert conditional. None of them can move a row to a different tablet, so none can make
     *       a boundary invalid -- the worst case is tablets sized below target, and pre-split is a
     *       sizing optimization.</li>
     *   <li>{@code enable_push_down_schema} makes the load read the FILES() columns at the target's
     *       types while the sampler reads them as BE inferred them. That divergence is NOT specific
     *       to the property: {@code Config.files_enable_insert_push_down_column_type} defaults to
     *       true and {@code QueryAnalyzer#resolveTableRef} applies the push-down to the table this
     *       hook pre-resolved, so every pre-split INSERT-from-FILES already samples raw types and
     *       loads pushed-down ones, properties or not.</li>
     * </ul>
     *
     * <p>The gate's other stated purpose -- never reshard for a statement that is about to fail
     * property validation -- was arbitrary in the same way. This hook runs pre-analysis, so it
     * cannot tell whether the statement will fail on an unknown column, a type mismatch or a source
     * privilege either; a reshard is data-preserving, so an unused split costs tablet metadata
     * churn, not correctness. Guarding one narrow slice of "may fail analysis" while ignoring the
     * rest bought nothing.
     */
    private static boolean passesCommonPreFilters(InsertStmt insertStmt, ConnectContext context) {
        // An explicit target column list is validated after target resolution:
        // the source-agnostic targetColumnListIsPreSplitSafe gate plus each
        // source's own column/source alignment in prepare(). The sort-key columns
        // and table schema are not available this early.
        if (insertStmt.isExplain() && !ExplainLevel.ANALYZE.equals(insertStmt.getExplainLevel())) {
            return false;
        }
        // Every overwrite variant is handled by InsertOverwriteJobRunner after its target temporary
        // partitions (and, for dynamic overwrite, transaction) exist. Splitting the normal partition
        // here would optimize the wrong write target.
        if (insertStmt.isOverwrite()) {
            return false;
        }
        if (context.getTxnId() != 0 || insertStmt.getTxnId() != DmlStmt.INVALID_TXN_ID) {
            return false;
        }
        // The online range rewrite copies a partition onto itself while its job owns the target's tablets, so there is
        // nothing to split and nothing to record.
        if (insertStmt.isShadowRewrite()) {
            return false;
        }
        return !insertStmt.isStaticKeyPartitionInsert();
    }

    private static boolean passesDynamicOverwritePreFilters(
            InsertStmt insertStmt, ConnectContext context, long overwriteTransactionId) {
        if (!insertStmt.isDynamicOverwrite() || !insertStmt.hasOverwriteJob() || overwriteTransactionId <= 0) {
            return false;
        }
        if (insertStmt.isExplain() && !ExplainLevel.ANALYZE.equals(insertStmt.getExplainLevel())) {
            return false;
        }
        if (context.getTxnId() != 0 || insertStmt.getTxnId() != DmlStmt.INVALID_TXN_ID) {
            return false;
        }
        return !insertStmt.isSpecifyPartitionNames() && !insertStmt.isStaticKeyPartitionInsert();
    }

    private static boolean passesStaticOverwritePreFilters(InsertStmt insertStmt, ConnectContext context) {
        if (!insertStmt.isOverwrite() || insertStmt.isDynamicOverwrite() || !insertStmt.hasOverwriteJob()) {
            return false;
        }
        if (insertStmt.isExplain() && !ExplainLevel.ANALYZE.equals(insertStmt.getExplainLevel())) {
            return false;
        }
        return context.getTxnId() == 0 && insertStmt.getTxnId() == DmlStmt.INVALID_TXN_ID
                && !insertStmt.isStaticKeyPartitionInsert();
    }

    /**
     * Whether an explicit target column list is safe to pre-split on. Returns true
     * for a bare INSERT (null/empty list). For an explicit list every check below
     * must hold, otherwise pre-split is skipped so it never mutates tablet metadata
     * for a statement the analyzer would reject or that would split degenerately:
     *
     * <ul>
     *   <li>no duplicate names, and every listed name is a real base
     *       (non-generated) column — rejects the unknown/duplicate/generated lists
     *       that {@code InsertAnalyzer} fails later;</li>
     *   <li>every base column omitted from the list is fillable without an explicit
     *       value (has a default, is nullable, auto-increment, or generated) —
     *       mirrors InsertAnalyzer's "must be explicitly mentioned" rule, so a list
     *       missing a required column is skipped rather than resharded;</li>
     *   <li>every non-generated range-distribution (sort) key column of EVERY visible index (base
     *       plus any rollup) is present -- an omitted key is defaulted for every row,
     *       collapsing the data on that key and making split boundaries degenerate
     *       for whichever index the omitted column belongs to.</li>
     * </ul>
     *
     * <p>Source-specific column/source alignment is still checked later in each
     * {@link InsertPreSplitSource#prepare}.
     *
     * <p>Package-private (not private) so the unit test can drive it directly
     * without mocking the full eligibility chain that precedes it.
     */
    static boolean targetColumnListIsPreSplitSafe(
            InsertStmt insertStmt, OlapTable target, List<Column> sortKeyColumns) {
        List<String> targetColumnNames = insertStmt.getTargetColumnNames();
        if (targetColumnNames == null || targetColumnNames.isEmpty()) {
            return true;
        }
        Set<String> listed = new HashSet<>();
        for (String name : targetColumnNames) {
            if (!listed.add(name.toLowerCase())) {
                return false;   // duplicate target column
            }
        }
        Set<String> baseNonGenerated = new HashSet<>();
        for (Column column : target.getBaseSchemaWithoutGeneratedColumn()) {
            baseNonGenerated.add(column.getName().toLowerCase());
        }
        if (!baseNonGenerated.containsAll(listed)) {
            return false;   // unknown column, or a generated column, named in the list
        }
        // Mirror InsertAnalyzer: a column must be mentioned when it has no default,
        // is not nullable, and is neither auto-increment nor generated.
        for (Column column : target.getBaseSchema()) {
            if (column.getDefaultValueType() == Column.DefaultValueType.NULL
                    && !column.isAllowNull()
                    && !column.isAutoIncrement()
                    && !column.isGeneratedColumn()
                    && !listed.contains(column.getName().toLowerCase())) {
                return false;   // a required column is missing from the list
            }
        }
        for (Column sortKey : unionOfVisibleIndexSortKeyColumns(target, sortKeyColumns)) {
            // A generated sort-key column can never be listed; the sources compute it from the columns it
            // reads, and decline with the reason when the list omits one of them.
            if (!sortKey.isGeneratedColumn() && !listed.contains(sortKey.getName().toLowerCase())) {
                return false;   // a sort-key column is missing -> degenerate split
            }
        }
        return true;
    }

    /**
     * Union of {@code baseSortKeyColumns} with every OTHER visible index's (rollup)
     * sort-key columns. A target column list must cover every visible index's sort
     * key, not just the base one -- an omitted rollup key still collapses that
     * index's data on split, even when the base split is fine.
     */
    private static List<Column> unionOfVisibleIndexSortKeyColumns(
            OlapTable target, List<Column> baseSortKeyColumns) {
        List<Column> union = new ArrayList<>(baseSortKeyColumns);
        for (MaterializedIndexMeta meta : target.getVisibleIndexMetas()) {
            if (meta.getIndexMetaId() == target.getBaseIndexMetaId()) {
                continue;
            }
            union.addAll(MetaUtils.getRangeDistributionColumns(target, meta.getIndexMetaId()));
        }
        return union;
    }

    /**
     * Whether the SELECT's projection shape is one every source can reproduce in its own sampling
     * sub-query: a bare {@code SELECT *} (single star, no qualifier / EXCLUDE / alias) or an
     * explicit list without stars, with no DISTINCT and no GROUP BY / HAVING / ORDER BY / LIMIT.
     *
     * <p>A WHERE clause is allowed here and gated separately by each source
     * ({@link SamplingPredicateGate}), because a predicate the sampler can copy verbatim keeps the
     * sampled row set equal to the loaded one. The rejected clauses are the ones that genuinely
     * change that row set: DISTINCT collapses duplicates, GROUP BY / HAVING aggregate, and
     * ORDER BY pairs with LIMIT to keep a deterministic prefix.
     *
     * <p>Expressions in an explicit list are checked later by {@link InsertSelectSourceColumns}:
     * only the target columns needed for partitioning and range distribution must be direct
     * source-column refs, and an expression may reference nothing beyond the resolved source
     * relation.
     *
     * <p>Shared by both {@link InsertPreSplitSource} implementations, and package-private so the
     * unit tests can drive it directly.
     */
    static boolean hasSupportedProjectionShape(SelectRelation selectRelation) {
        SelectList selectList = selectRelation.getSelectList();
        if (selectList == null || selectList.isDistinct()) {
            return false;
        }
        List<SelectListItem> items = selectList.getItems();
        if (items.isEmpty()) {
            return false;
        }
        SelectListItem first = items.get(0);
        if (items.size() == 1 && first.isStar()) {
            if (first.getTblName() != null || !first.getExcludedColumns().isEmpty() || first.getAlias() != null) {
                return false;
            }
        } else {
            for (SelectListItem item : items) {
                if (item.isStar()) {
                    return false;
                }
            }
        }
        return !selectRelation.hasGroupByClause()
                && !selectRelation.hasHavingClause()
                && !selectRelation.hasOrderByClause()
                && !selectRelation.hasLimit();
    }

    private static SelectRelation extractSelectRelation(InsertStmt insertStmt) {
        if (insertStmt.getQueryStatement() == null) {
            return null;
        }
        QueryRelation queryRelation = insertStmt.getQueryStatement().getQueryRelation();
        if (queryRelation == null || !queryRelation.getCteRelations().isEmpty()) {
            return null;
        }
        return queryRelation instanceof SelectRelation selectRelation ? selectRelation : null;
    }

    /**
     * Records {@link SkipReason#UNSUPPORTED_SOURCE_SHAPE} for an INSERT whose query no source matched,
     * but only when the target is one the sampled routes would otherwise accept, so statements that were
     * never candidates (other tables, disabled features, session opt-out, a target column list
     * {@link #targetColumnListIsPreSplitSafe} declines) add nothing. Cheapest gates first; the target is
     * never looked up in an external catalog. The partition checks the statement's
     * flow makes before sampling run last, and one that fails records that flow's reason instead, so a
     * repeated load into a table that already holds rows is not reported as a query worth rewriting.
     */
    private static void recordUnsupportedSourceShape(
            InsertStmt insertStmt, ConnectContext context, long overwriteTransactionId,
            PreSplitPartitionScope partitionScope, boolean staticOverwrite, boolean admitPctView,
            Supplier<ResolvedTable> target) {
        if (SOURCES.stream().noneMatch(InsertPreSplitSource::configEnabled)) {
            return;
        }
        if (!context.getSessionVariable().isEnableTabletPreSplit()) {
            return;
        }
        QueryRelation queryRelation =
                insertStmt.getQueryStatement() == null ? null : insertStmt.getQueryStatement().getQueryRelation();
        if (queryRelation == null || readsNoSource(queryRelation)) {
            return;
        }
        ResolvedTable resolvedTable = target.get();
        if (resolvedTable == null || isDeclinedView(resolvedTable.olapTable(), admitPctView)
                || PreSplitTargets.findEligibleTable(resolvedTable.database(), resolvedTable.olapTable()) != null
                || !targetColumnListIsPreSplitSafe(insertStmt, resolvedTable.olapTable(),
                        MetaUtils.getRangeDistributionColumns(resolvedTable.olapTable()))
                || !passesPartitionChecks(resolvedTable, overwriteTransactionId, partitionScope, staticOverwrite)) {
            return;
        }
        PreSplitMetrics.recordEligibilitySkip(SkipReason.UNSUPPORTED_SOURCE_SHAPE);
        if (LOG.isDebugEnabled()) {
            LOG.debug("Sample-Based Tablet Pre-Split (INSERT): skipping table {}.{}: the sampler cannot read a {} query",
                    resolvedTable.database().getFullName(), resolvedTable.olapTable().getName(),
                    describeSourceShape(queryRelation));
        }
    }

    /**
     * Whether the flow {@link #tryRunEligibleInsert} picks for this statement would go on to sample the target,
     * judged by the partition checks that flow makes before sampling. A failing check records the reason the
     * flow records for it, if the flow records one. The flow itself is not called: it would go on to sample.
     * The checks are best-effort reads of metadata that can change concurrently: a reshard that starts between
     * the resolver and the emptiness re-read can be counted under the source shape.
     */
    private static boolean passesPartitionChecks(ResolvedTable resolvedTable, long overwriteTransactionId,
                                                 PreSplitPartitionScope partitionScope, boolean staticOverwrite) {
        Database database = resolvedTable.database();
        OlapTable table = resolvedTable.olapTable();
        boolean partitioned = table.getPartitionInfo().isPartitioned();
        boolean automatic = Boolean.TRUE.equals(table.supportedAutomaticPartition());
        // Rows of an automatic-partition target can land in partitions created at run time, so no existing
        // partition decides whether one gets pre-split.
        if (overwriteTransactionId > 0) {
            // PreSplitFlow#runDynamicOverwriteFlow
            return partitioned && automatic;
        }
        if (staticOverwrite) {
            // PreSplitFlow#runStaticOverwriteFlow; the scope always names the temporary partitions written.
            if (partitioned) {
                return automatic || PartitionSampleGrouper.isManualRangePartitioned(table);
            }
            List<String> temporaryPartitionNames = partitionScope.catalogPartitionNames();
            return temporaryPartitionNames.size() == 1 && passesSinglePartitionChecks(
                    PreSplitTargets.findEligibleTemporaryTarget(database, table, temporaryPartitionNames.get(0)));
        }
        // PreSplitFlow#dispatch
        if (partitioned) {
            if (automatic) {
                return true;
            }
            if (!PartitionSampleGrouper.isManualRangePartitioned(table)) {
                return false;
            }
            if (!PartitionSampleGrouper.hasEmptySingleTabletPartition(database.getId(), table, partitionScope)) {
                PreSplitMetrics.recordEligibilitySkip(SkipReason.PARTITION_NOT_EMPTY);
                return false;
            }
            return true;
        }
        return !partitionScope.isSpecified()
                && passesSinglePartitionChecks(PreSplitTargets.findEligibleTarget(database, table));
    }

    /**
     * The single-partition flow's checks once its resolver ran (a resolver that returns null has recorded its
     * reason): the coordinator's gate then requires the partition to be empty.
     */
    private static boolean passesSinglePartitionChecks(PreSplitTargets.EligibleTarget target) {
        if (target == null) {
            return false;
        }
        SkipReason notEmptyReason = PreSplitTargets.checkStillEmpty(target);
        if (notEmptyReason != null) {
            PreSplitMetrics.recordEligibilitySkip(notEmptyReason);
            return false;
        }
        return true;
    }

    /** The INSERT's target, never looked up in an external catalog. */
    private static ResolvedTable lookUpInternalTarget(InsertStmt insertStmt, ConnectContext context) {
        TableRef normalizedTableRef = normalizeTableRefOrNull(insertStmt, context);
        if (normalizedTableRef == null || !CatalogMgr.isInternalCatalog(normalizedTableRef.getCatalogName())) {
            return null;
        }
        return resolveTargetFrom(normalizedTableRef, context);
    }

    /**
     * Whether every row is written in the statement itself, so there is nothing to sample:
     * {@code INSERT ... VALUES}, a {@code SELECT} without FROM, or a set operation of such queries. A
     * branch without a FROM source yields at most one row even when its select list holds a scalar
     * subquery. Parentheses are unwrapped ({@code INSERT INTO t (SELECT 1)} parses to a root
     * {@link SubqueryRelation}). CTE references are not followed, so a query that reads a CTE in FROM
     * is counted even when the CTE's rows are inline.
     */
    private static boolean readsNoSource(QueryRelation queryRelation) {
        queryRelation = unwrapParentheses(queryRelation);
        if (isInlineRows(queryRelation)) {
            return true;
        }
        if (queryRelation instanceof SetOperationRelation setOperation) {
            return setOperation.getRelations().stream().allMatch(InsertPreSplitHook::readsNoSource);
        }
        if (queryRelation instanceof SelectRelation selectRelation) {
            Relation from = selectRelation.getRelation();
            if (from instanceof SubqueryRelation subquery) {
                return readsNoSource(subquery.getQueryStatement().getQueryRelation());
            }
            return isInlineRows(from);
        }
        return false;
    }

    /**
     * SQL {@code VALUES} or the dual row of a SELECT without FROM. The overwrite pass sees the analyzed
     * query, where a {@code FILES()} listing ({@code list_files_only}) has become a {@link ValuesRelation}
     * too; only that one carries explicit column types, and its rows come from storage, not the statement.
     */
    private static boolean isInlineRows(Relation relation) {
        return relation instanceof ValuesRelation values && values.getOutputColumnTypes().isEmpty();
    }

    private static QueryRelation unwrapParentheses(QueryRelation queryRelation) {
        while (queryRelation instanceof SubqueryRelation subquery) {
            queryRelation = subquery.getQueryStatement().getQueryRelation();
        }
        return queryRelation;
    }

    private static String describeSourceShape(QueryRelation root) {
        QueryRelation queryRelation = unwrapParentheses(root);
        if (!queryRelation.getCteRelations().isEmpty()) {
            return queryRelation.getClass().getSimpleName() + " with CTE";
        }
        if (queryRelation instanceof SelectRelation selectRelation) {
            Relation from = selectRelation.getRelation();
            if (from instanceof TableRelation || from instanceof FileTableFunctionRelation) {
                // Root parentheses alone block the sampler, so a plain SELECT is not blamed on its projection.
                return queryRelation == root
                        ? "SELECT over " + from.getClass().getSimpleName()
                                + " with an unsupported projection or table modifier"
                        : "query wrapped in parentheses";
            }
            return wrapped(root, queryRelation, "SelectRelation over " + from.getClass().getSimpleName());
        }
        return wrapped(root, queryRelation, queryRelation.getClass().getSimpleName());
    }

    private static String wrapped(QueryRelation root, QueryRelation unwrapped, String description) {
        return root == unwrapped ? description : "query wrapped in parentheses (" + description + ")";
    }

    private static InsertPreSplitSource selectSource(InsertStmt insertStmt, SelectRelation selectRelation) {
        for (InsertPreSplitSource source : SOURCES) {
            if (source.matches(insertStmt, selectRelation)) {
                return source;
            }
        }
        return null;
    }

    /**
     * Resolves the statement's target through the session's catalog, applying no eligibility gate.
     * {@link #resolveEligibleTable} layers the gates on top; the static-overwrite entry needs the bare
     * target so it can route a materialized view to the derived tier, which those gates reject.
     */
    private static ResolvedTable resolveTarget(InsertStmt insertStmt, ConnectContext context) {
        TableRef normalizedTableRef = normalizeTableRefOrNull(insertStmt, context);
        if (normalizedTableRef == null) {
            return null;
        }
        return resolveTargetFrom(normalizedTableRef, context);
    }

    private static ResolvedTable resolveTargetFrom(TableRef normalizedTableRef, ConnectContext context) {
        Database database = resolveDatabase(normalizedTableRef, context);
        if (database == null) {
            return null;
        }
        OlapTable olapTable = resolveOlapTarget(normalizedTableRef, database, context);
        return olapTable == null ? null : new ResolvedTable(database, olapTable);
    }

    private static ResolvedTable resolveEligibleTable(
            InsertStmt insertStmt, ConnectContext context, boolean admitPctView) {
        ResolvedTable resolvedTable = resolveTarget(insertStmt, context);
        if (resolvedTable == null) {
            return null;
        }
        OlapTable olapTable = resolvedTable.olapTable();
        // A declined view records its reason rather than returning silently, so an operator can tell it
        // apart from the statement never having been a pre-split candidate.
        //
        // User DML into a view reaches the generic routes -- the pre-analysis hook runs before
        // InsertAnalyzer rejects it -- so those routes keep declining every view. An INCREMENTAL view
        // is keyed by its hidden row-id column, which no sampled source can map back to a column of
        // the refresh query; an eligible one is served by the derived tier, which reaches its target
        // without going through this resolver. A PCT view refreshed by the system (admitPctView: the
        // static-overwrite route of a system statement) is keyed by ordinary columns and is sampled
        // like a table.
        if (isDeclinedView(olapTable, admitPctView)) {
            PreSplitMetrics.recordEligibilitySkip(SkipReason.MATERIALIZED_VIEW_TARGET);
            return null;
        }
        SkipReason tableLevelSkip = PreSplitTargets.findEligibleTable(resolvedTable.database(), olapTable);
        if (tableLevelSkip != null) {
            PreSplitMetrics.recordEligibilitySkip(tableLevelSkip);
            return null;
        }
        return resolvedTable;
    }

    private static boolean isDeclinedView(OlapTable olapTable, boolean admitPctView) {
        return olapTable instanceof MaterializedView materializedView
                && !(admitPctView && materializedView.getRowIdStrategy() == null);
    }

    private static void authorizeTargetSideEffects(ResolvedTable resolvedTable, ConnectContext context)
            throws AccessDeniedException {
        if (context.isBypassAuthorizerCheck()) {
            return;
        }
        Authorizer.checkTableAction(context, resolvedTable.database().getFullName(),
                resolvedTable.olapTable().getName(), PrivilegeType.INSERT);
        Warehouse currentWarehouse = GlobalStateMgr.getCurrentState().getWarehouseMgr()
                .getWarehouse(context.getCurrentComputeResource().getWarehouseId());
        if (currentWarehouse.getId() != WarehouseManager.DEFAULT_WAREHOUSE_ID) {
            Authorizer.checkWarehouseAction(context, currentWarehouse.getName(), PrivilegeType.USAGE);
        }
    }

    private record ResolvedTable(Database database, OlapTable olapTable) {
    }

    /**
     * Normalizes the InsertStmt's tableRef so the catalog/db/table parts are
     * fully qualified — {@code TableRef.getDbName()} returns null for
     * unqualified {@code INSERT INTO t} until the session's current
     * catalog/db is resolved. Returns {@code null} on any failure; the hook
     * then no-ops.
     */
    private static TableRef normalizeTableRefOrNull(InsertStmt insertStmt, ConnectContext context) {
        if (insertStmt.getTableRef() == null) {
            return null;
        }
        try {
            return AnalyzerUtils.normalizedTableRef(insertStmt.getTableRef(), context);
        } catch (Throwable failure) {
            LOG.info("Sample-Based Tablet Pre-Split (INSERT): tableRef normalization failed for {}; skipping: {}",
                    targetNameForLog(insertStmt), failure.getMessage());
            return null;
        }
    }

    private static Database resolveDatabase(TableRef normalizedTableRef, ConnectContext context) {
        String catalogName = normalizedTableRef.getCatalogName();
        String databaseName = normalizedTableRef.getDbName();
        if (catalogName == null || databaseName == null) {
            return null;
        }
        return GlobalStateMgr.getCurrentState().getMetadataMgr().getDb(context, catalogName, databaseName);
    }

    private static OlapTable resolveOlapTarget(
            TableRef normalizedTableRef, Database database, ConnectContext context) {
        TableName qualifiedTableName = TableName.fromTableRef(normalizedTableRef);
        Table table = MetaUtils.getSessionAwareTable(context, database, qualifiedTableName);
        return table instanceof OlapTable olapTable ? olapTable : null;
    }

    private static String targetNameForLog(InsertStmt insertStmt) {
        TableRef tableRef = insertStmt.getTableRef();
        return tableRef == null ? "<unknown>" : tableRef.getTableName();
    }
}
