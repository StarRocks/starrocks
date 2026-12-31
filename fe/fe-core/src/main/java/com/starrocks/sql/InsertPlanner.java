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

package com.starrocks.sql;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.base.Stopwatch;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.starrocks.alter.SchemaChangeHandler;
import com.starrocks.alter.reshard.presplit.PreSplitEstimates;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.HiveTable;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.MysqlTable;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PaimonTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableFunctionTable;
import com.starrocks.catalog.TableName;
import com.starrocks.catalog.TableWriteTrait;
import com.starrocks.common.Config;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReport;
import com.starrocks.common.Pair;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.profile.Timer;
import com.starrocks.common.profile.Tracers;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.iceberg.IcebergApiConverter;
import com.starrocks.connector.iceberg.IcebergRowLineageUtils;
import com.starrocks.connector.paimon.PaimonSinkExtra;
import com.starrocks.connector.paimon.PaimonUtils;
import com.starrocks.load.Load;
import com.starrocks.planner.BlackHoleTableSink;
import com.starrocks.planner.DataSink;
import com.starrocks.planner.DescriptorTable;
import com.starrocks.planner.HiveTableSink;
import com.starrocks.planner.IcebergTableSink;
import com.starrocks.planner.MysqlTableSink;
import com.starrocks.planner.OlapTableSink;
import com.starrocks.planner.PaimonTableSink;
import com.starrocks.planner.PlanFragment;
import com.starrocks.planner.SlotDescriptor;
import com.starrocks.planner.TableFunctionTableSink;
import com.starrocks.planner.TupleDescriptor;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.AnalyzeState;
import com.starrocks.sql.analyzer.CreateSyncMVStmtAnalyzer;
import com.starrocks.sql.analyzer.ExpressionAnalyzer;
import com.starrocks.sql.analyzer.Field;
import com.starrocks.sql.analyzer.IndexAnalyzer;
import com.starrocks.sql.analyzer.PlannerMetaLocker;
import com.starrocks.sql.analyzer.RelationFields;
import com.starrocks.sql.analyzer.RelationId;
import com.starrocks.sql.analyzer.Scope;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.QueryRelation;
import com.starrocks.sql.ast.SelectListItem;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.TableRef;
import com.starrocks.sql.ast.ValuesRelation;
import com.starrocks.sql.ast.expression.CastExpr;
import com.starrocks.sql.ast.expression.DefaultValueExpr;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.NullLiteral;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.common.ErrorType;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.common.WriteAssignment;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.Optimizer;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.OptimizerFactory;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.base.ConnectorSinkShuffleSpec;
import com.starrocks.sql.optimizer.base.DistributionProperty;
import com.starrocks.sql.optimizer.base.DistributionSpec;
import com.starrocks.sql.optimizer.base.EmptyDistributionProperty;
import com.starrocks.sql.optimizer.base.GatherDistributionSpec;
import com.starrocks.sql.optimizer.base.HashDistributionDesc;
import com.starrocks.sql.optimizer.base.PhysicalPropertySet;
import com.starrocks.sql.optimizer.base.RoundRobinDistributionSpec;
import com.starrocks.sql.optimizer.base.SortProperty;
import com.starrocks.sql.optimizer.operator.logical.LogicalProjectOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.ScalarOperatorRewriter;
import com.starrocks.sql.optimizer.rewrite.scalar.FoldConstantsRule;
import com.starrocks.sql.optimizer.rewrite.scalar.ScalarOperatorRewriteRule;
import com.starrocks.sql.optimizer.statistics.ColumnDict;
import com.starrocks.sql.optimizer.statistics.IDictManager;
import com.starrocks.sql.optimizer.transformer.ExpressionMapping;
import com.starrocks.sql.optimizer.transformer.LogicalPlan;
import com.starrocks.sql.optimizer.transformer.OptExprBuilder;
import com.starrocks.sql.optimizer.transformer.RelationTransformer;
import com.starrocks.sql.optimizer.transformer.SqlToScalarOperatorTranslator;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.sql.plan.PlanFragmentBuilder;
import com.starrocks.sql.plan.PlanningVersionRecheck;
import com.starrocks.thrift.TPaimonOverwriteMode;
import com.starrocks.thrift.TPartialUpdateMode;
import com.starrocks.thrift.TResultSinkType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.NullType;
import com.starrocks.type.Type;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.iceberg.PartitionSpec;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.starrocks.catalog.DefaultExpr.isValidDefaultFunction;
import static com.starrocks.sql.StatementPlanner.collectSourceTablesCount;
import static com.starrocks.sql.optimizer.rule.mv.MVUtils.MATERIALIZED_VIEW_NAME_PREFIX;

public class InsertPlanner {
    // Only for unit test
    public static boolean enableSingleReplicationShuffle = false;
    private boolean shuffleServiceEnable = false;
    private boolean forceReplicatedStorage = false;
    private boolean useOptimisticLock;
    private PlannerMetaLocker plannerMetaLocker;
    /**
     * Non-null on the optimistic path: the live tables the statement's copies were made from, revalidated
     * after planning. Handed in by {@link StatementPlanner} when it took the snapshot under the lock it was
     * already holding; otherwise taken at the top of {@link #plan}.
     */
    private Set<OlapTable> originalOlapTables;
    /**
     * The target table as the statement carried it in, so planning can hand the statement back unchanged.
     * See {@link #plan} for why that matters.
     */
    private Table originalInsertTarget;
    /**
     * The version every attempt's copies are validated against. Taken from the snapshot when
     * {@link StatementPlanner} made one, because it has to predate those copies -- between the snapshot and
     * here the lock is already released and the authorization check has run.
     */
    private Long planStartTime;

    private List<Column> outputBaseSchema;
    private List<Column> outputFullSchema;

    private static final Logger LOG = LogManager.getLogger(InsertPlanner.class);

    public InsertPlanner() {
        this.useOptimisticLock = false;
    }

    public InsertPlanner(PlannerMetaLocker plannerMetaLocker, boolean optimisticLock) {
        this(plannerMetaLocker, optimisticLock, null);
    }

    public InsertPlanner(PlannerMetaLocker plannerMetaLocker, boolean optimisticLock,
                         StatementPlanner.PlanningSnapshot snapshot) {
        this.useOptimisticLock = optimisticLock;
        this.plannerMetaLocker = plannerMetaLocker;
        this.originalOlapTables = snapshot == null ? null : snapshot.originalOlapTables();
        this.originalInsertTarget = snapshot == null ? null : snapshot.originalWriteTarget();
        this.planStartTime = snapshot == null ? null : snapshot.planStartTime();
    }

    private enum GenColumnDependency {
        NO_DEPENDENCY,
        NONE_DEPEND_ON_TARGET_COLUMNS,
        ALL_DEPEND_ON_TARGET_COLUMNS,
        PARTIALLY_DEPEND_ON_TARGET_COLUMNS
    }

    private static GenColumnDependency getDependencyType(Column column,
                                                         Set<String> targetColumns,
                                                         Map<ColumnId, Column> allColumns) {
        List<SlotRef> slots = column.getGeneratedColumnRef(allColumns);
        if (slots.isEmpty()) {
            return GenColumnDependency.NO_DEPENDENCY;
        }
        boolean allDependOnTargetColumns = true;
        boolean noneDependOnTargetColumns = true;
        for (SlotRef slot : slots) {
            String originName = slot.getColumnName().toLowerCase();
            if (targetColumns.contains(originName)) {
                noneDependOnTargetColumns = false;
            } else {
                allDependOnTargetColumns = false;
            }
        }
        if (allDependOnTargetColumns) {
            return GenColumnDependency.ALL_DEPEND_ON_TARGET_COLUMNS;
        }
        if (noneDependOnTargetColumns) {
            return GenColumnDependency.NONE_DEPEND_ON_TARGET_COLUMNS;
        }
        return GenColumnDependency.PARTIALLY_DEPEND_ON_TARGET_COLUMNS;
    }

    // A column-subset INSERT into a primary key table only needs the partial update machinery when
    // its rows may land on existing rows. If no transaction has ever committed to any target
    // partition there are no existing rows, so the INSERT can be a plain insert that fills the
    // missing columns with their defaults and skips the publish-time segment rewrite. "Never
    // committed" is read off the partition's nextVersion, which only advances when a transaction is
    // assigned its version at commit. The value read here is an optimistic snapshot: the commit
    // re-checks it under the transaction manager lock (see DatabaseTransactionMgr), so a writer that
    // got in between cannot have its columns overwritten by the filled defaults.
    private static boolean canPlanAsPlainInsertOnEmptyPartitions(InsertStmt insertStmt, OlapTable olapTable,
                                                                 ConnectContext session) {
        // INSERT OVERWRITE keeps the partial update, both as parsed and after InsertOverwriteJobRunner has
        // rewritten it onto its temporary partitions (overwrite cleared, isFromOverwrite set) for the
        // plan that actually runs.
        if (insertStmt.isOverwrite() || insertStmt.isFromOverwrite() || insertStmt.isShadowRewrite()
                || insertStmt.getTargetColumnNames() == null) {
            return false;
        }
        // Inside an explicit transaction (BEGIN ... COMMIT) an earlier statement of the same
        // transaction may already have written rows to these partitions. Those rows are not
        // committed, so nextVersion cannot show them, and the commit re-check could not catch the
        // overwrite either; the explicit-transaction path also builds its own commit attachment.
        // Keep the partial update there: ExplicitTxnStatementValidator already governs it.
        if (session.getTxnId() != 0) {
            return false;
        }
        Set<String> mentionedColumns = insertStmt.getTargetColumnNames().stream()
                .map(String::toLowerCase).collect(Collectors.toSet());
        for (Column column : olapTable.getBaseSchema()) {
            if (mentionedColumns.contains(column.getName().toLowerCase()) || column.isGeneratedColumn()) {
                continue;
            }
            // The plain insert path must be able to fill the column itself. An auto increment column
            // is left to the partial update path, which has its own handling for it; a NOT NULL
            // column without a default cannot be filled at all.
            if (column.isAutoIncrement()) {
                return false;
            }
            if (column.getDefaultValueType() == Column.DefaultValueType.NULL && !column.isAllowNull()) {
                return false;
            }
        }
        // An automatic-partition table may have no partition yet: the ones this load creates start at
        // the initial version, and the commit check covers whatever it actually wrote to.
        for (Long partitionId : insertStmt.getTargetPartitionIds()) {
            Partition partition = olapTable.getPartition(partitionId);
            if (partition == null) {
                return false;
            }
            for (PhysicalPartition physicalPartition : partition.getSubPartitions()) {
                if (physicalPartition.getNextVersion() != PhysicalPartition.PARTITION_INIT_VERSION + 1) {
                    return false;
                }
            }
        }
        return true;
    }

    private static boolean checkIfUseColumnUpsertMode(ConnectContext session,
                                                      InsertStmt insertStmt,
                                                      OlapTable olapTable) {
        String sessionPartialUpdateMode = session.getSessionVariable().getPartialUpdateMode();
        List<String> targetColumnNames = insertStmt.getTargetColumnNames();
        int insertColumnCount = targetColumnNames != null ? targetColumnNames.size() :
                olapTable.getBaseSchemaWithoutGeneratedColumn().size();
        int totalColumnCount = olapTable.getBaseSchemaWithoutGeneratedColumn().size();
        // use COLUMN_UPSERT_MODE when explicitly set to column mode
        if (sessionPartialUpdateMode.equalsIgnoreCase("column")) {
            return true;
        } else if (sessionPartialUpdateMode.equalsIgnoreCase("auto")) {
            // @see com.starrocks.sql.analyzer.UpdateAnalyzer#checkIfUsePartialUpdate
            return insertColumnCount <= 3 && insertColumnCount < totalColumnCount * 0.3;
        }
        return false;
    }

    private void inferOutputSchemaForPartialUpdate(InsertStmt insertStmt) {
        outputBaseSchema = new ArrayList<>();
        outputFullSchema = new ArrayList<>();
        Set<String> legalGeneratedColumnDependencies = new HashSet<>();
        Set<String> outputColumnNames = insertStmt.getTargetColumnNames().stream()
                .map(String::toLowerCase)
                .collect(Collectors.toSet());
        Set<String> baseSchemaNames = insertStmt.getTargetTable().getBaseSchema().stream()
                .map(Column::getName)
                .map(String::toLowerCase)
                .collect(Collectors.toSet());
        OlapTable targetTable = (OlapTable) insertStmt.getTargetTable();
        for (Column column : targetTable.getFullSchema()) {
            String columnName = column.getName().toLowerCase();
            if (outputColumnNames.contains(columnName) || column.isKey()) {
                if (baseSchemaNames.contains(columnName)) {
                    outputBaseSchema.add(column);
                }
                outputFullSchema.add(column);
                legalGeneratedColumnDependencies.add(columnName);
                continue;
            }
            if (column.isAutoIncrement() || column.getDefaultExpr() != null) {
                if (baseSchemaNames.contains(columnName)) {
                    outputBaseSchema.add(column);
                }
                outputFullSchema.add(column);
                continue;
            }
            if (column.isGeneratedColumn()) {
                // check if the generated column only depends on the columns in the output schema
                // if so, add it to the output schema
                // if is not related to target columns at all, skip it (TODO in future)
                // else raise error
                switch (getDependencyType(column, legalGeneratedColumnDependencies, targetTable.getIdToColumn())) {
                    case NO_DEPENDENCY:
                        // should not happen, just skip
                        continue;
                    case ALL_DEPEND_ON_TARGET_COLUMNS:
                        if (baseSchemaNames.contains(columnName)) {
                            outputBaseSchema.add(column);
                        }
                        outputFullSchema.add(column);
                        continue;
                    case NONE_DEPEND_ON_TARGET_COLUMNS: // TODO: handle this case
                    case PARTIALLY_DEPEND_ON_TARGET_COLUMNS:
                        ErrorReport.reportSemanticException(ErrorCode.ERR_MISSING_DEPENDENCY_FOR_GENERATED_COLUMN,
                                column.getName());
                }
            }
            if (column.isNameWithPrefix(SchemaChangeHandler.SHADOW_NAME_PREFIX)) {
                String originName = Column.removeNamePrefix(column.getName());
                if (outputColumnNames.contains(originName.toLowerCase())) {
                    if (baseSchemaNames.contains(column.getName())) {
                        outputBaseSchema.add(column);
                    }
                    outputFullSchema.add(column);
                }
                continue;
            }
        }
    }

    /**
     * On the optimistic path the statement is planned off private copies, and taking them replaces the
     * target table on the statement itself ({@code OlapTableCollector.visitInsertStatement}). That copy must
     * not outlive this call: a statement can be planned more than once -- {@code InsertOverwriteJobRunner}
     * re-plans after creating the temporary partitions it will swap in -- and re-analysis does not resolve
     * the target again, it reuses whatever the statement carries ({@code InsertAnalyzer}). Leaving a copy
     * behind makes the second analysis look for those partitions in a table object that predates them.
     */
    public ExecPlan plan(InsertStmt insertStmt, ConnectContext session) {
        if (!useOptimisticLock) {
            return doPlan(insertStmt, session);
        }
        if (originalInsertTarget == null) {
            originalInsertTarget = insertStmt.getTargetTable();
        }
        if (planStartTime == null) {
            // Only when no snapshot was handed in; the lock is still held here, so this is the same
            // "generated before the copy" ordering StatementPlanner uses.
            planStartTime = OptimisticVersion.generate();
        }
        if (originalOlapTables == null) {
            // Snapshot before anything below reads the target's schema or transforms the query: on this path
            // the optimizer runs with the meta lock released, so every table the plan reaches has to be a
            // private copy. Collecting it inside buildExecPlanWithRetry -- where it used to live -- was too
            // late, because the logical plan built here would still point at the live objects.
            originalOlapTables = StatementPlanner.collectOriginalOlapTables(session, insertStmt, plannerMetaLocker);
        }
        try {
            return planWithRetry(insertStmt, session);
        } finally {
            insertStmt.setTargetTable(originalInsertTarget);
        }
    }

    /**
     * Plan with the meta lock released, then re-acquire it and check that nothing the plan was built on has
     * changed underneath. An attempt is one whole pass of {@link #doPlan}: the output schema, the logical
     * plan and the sink are all derived from the table objects of that attempt, so a retry that reused them
     * would re-validate fresh copies while returning a plan built for the schema that was just rejected.
     *
     * <p>{@code planStartTime} is always generated <em>before</em> the copies it will be compared against,
     * never after: a version that is too early only costs a spurious retry, while one that is too late makes
     * a racing schema change sort before it and be accepted.
     */
    private ExecPlan planWithRetry(InsertStmt insertStmt, ConnectContext session) {
        Set<OlapTable> olapTables = originalOlapTables;
        Stopwatch watch = Stopwatch.createStarted();

        for (int i = 0; i < Config.max_query_retry_time; i++) {
            if (i > 0) {
                planStartTime = OptimisticVersion.generate();
                // Re-analysis reuses the target the statement carries instead of resolving it again, so put
                // the live table back first: the copy from the previous attempt is the stale schema that
                // sent us here.
                insertStmt.setTargetTable(originalInsertTarget);
                olapTables = StatementPlanner.reAnalyzeStmt(insertStmt, session, plannerMetaLocker);
            }

            // Release the lock during planning, and reacquire it before validating. A no-op when the caller
            // already released it (StatementPlanner does, so that the authorization check runs off the lock
            // too); either way the finally below leaves it held, as the caller expects.
            plannerMetaLocker.unlock();
            ExecPlan plan;
            Throwable planFailure = null;
            // A re-read of the planning versions takes table locks too, within the bound of the re-acquire below.
            try (PlanningVersionRecheck.LockWaitBound ignored =
                    PlanningVersionRecheck.boundLockWaits(plannerMetaLocker.getAcquireTimeoutMs())) {
                plan = doPlan(insertStmt, session);
            } catch (Throwable t) {
                planFailure = t;
                throw t;
            } finally {
                try (Timer ignore = Tracers.watchScope("Lock")) {
                    StatementPlanner.lock(plannerMetaLocker);
                } catch (PlannerMetaLocker.AcquireTimeoutException e) {
                    // A bounded re-acquire that ran out must not hide why planning failed: report that failure,
                    // as the caller would have seen it had the lock come back.
                    if (planFailure == null) {
                        throw e;
                    }
                    planFailure.addSuppressed(e);
                }
            }
            long validateAgainst = planStartTime;
            if (olapTables.stream().allMatch(t -> OptimisticVersion.validateTableUpdate(t, validateAgainst))) {
                return plan;
            }
        }
        throw new StarRocksPlannerException(String.format("failed to generate plan for the statement after %dms",
                watch.elapsed(TimeUnit.MILLISECONDS)), ErrorType.INTERNAL_ERROR);
    }

<<<<<<< HEAD
=======
    /**
     * Takes the planner's lock back after an attempt planned off it. A bounded re-acquire that runs out must not hide
     * why planning failed: that failure is thrown, as the caller would have seen it had the lock come back, with the
     * timeout attached. One that is not a {@link RuntimeException} is left to the caller to rethrow.
     */
    private void lockAfterPlanning(Throwable planFailure) {
        try (Timer ignore = Tracers.watchScope("Lock")) {
            StatementPlanner.lock(plannerMetaLocker);
        } catch (PlannerMetaLocker.AcquireTimeoutException e) {
            if (planFailure == null) {
                throw e;
            }
            planFailure.addSuppressed(e);
            if (planFailure instanceof RuntimeException runtimeFailure) {
                throw runtimeFailure;
            }
        }
    }

    /**
     * Whether the INSERT, as analyzed now, reads and writes internal tables only: native tables, MVs and views over
     * them. Not an external table, a table whose data lives elsewhere, a system table, files read by FILES(), or a
     * context table function resolved to a connector scan.
     */
    @VisibleForTesting
    static boolean readsAndWritesInternalTablesOnly(InsertStmt insertStmt) {
        if (!isInternalTable(insertStmt.getTargetTable())) {
            return false;
        }
        NonInternalReadFinder finder = new NonInternalReadFinder();
        finder.visit(insertStmt.getQueryStatement());
        return !finder.found;
    }

    private static boolean isInternalTable(Table table) {
        return table != null && (table.isNativeTableOrMaterializedView() || table.isOlapView());
    }

    private static final class NonInternalReadFinder extends AstTraverser<Void, Void> {
        private boolean found;

        @Override
        protected int maxWalksPerCteBody() {
            return 1;
        }

        @Override
        public Void visitTable(TableRelation node, Void context) {
            found |= !isInternalTable(node.getTable());
            return null;
        }

        @Override
        public Void visitFileTableFunction(FileTableFunctionRelation node, Void context) {
            found = true;
            return null;
        }

        /** A lateral table function, or a context table function and the scan it resolved to: both sides read. */
        @Override
        public Void visitNormalizedTableFunction(NormalizedTableFunctionRelation node, Void context) {
            return visitJoin(node, context);
        }
    }

    /**
     * Whether what the sink of this attempt took from its copy of the target still holds for the published target,
     * checked under the re-acquired lock. Two things change without moving the schema version
     * {@link OptimisticVersion} checks, and planning under the lock kept both out of its window:
     * <ul>
     *   <li><b>The indexes the load writes.</b> An ALTER publishes the shadow index of a schema change, or the index
     *   of a rollup, when it starts. The sink describes the indexes of the copy but routes to those of the live
     *   partitions it shares with it, and BE refuses a load whose two lists differ. An index published and dropped
     *   again while the sink was built, as by a rollup cancelled right after it started, leaves the table with the
     *   indexes it had, but not the sink: its partitions list the index and its schema does not.</li>
     *   <li><b>The partitions the load writes.</b> A TRUNCATE replaces one and a DROP removes it. Rows routed to it
     *   land on tablets the commit no longer knows, and the commit skips them.</li>
     * </ul>
     */
    private boolean writeTargetStillMatches(InsertStmt insertStmt) {
        if (!(insertStmt.getTargetTable() instanceof OlapTable copy)
                || !(originalInsertTarget instanceof OlapTable live) || copy == live) {
            return true;
        }
        if (!copy.getIndexMetaIdToMeta().keySet().equals(live.getIndexMetaIdToMeta().keySet())) {
            return false;
        }
        if (olapTableSinkOfAttempt != null && !olapTableSinkOfAttempt.listsTheIndexesOfItsSchema()) {
            return false;
        }
        List<Long> partitionIds = insertStmt.getTargetPartitionIds();
        return partitionIds == null || partitionIds.stream().allMatch(id -> live.getPartition(id) != null);
    }

    /**
     * Fails the INSERT when the name it writes no longer names the table its transaction was opened on, as after a
     * SWAP, RENAME or DROP of the target while it planned off the lock. Re-analysis keeps that table as the target but
     * resolves the sources by name again: after a SWAP of the target with a source, the source would name the target's
     * table, and the INSERT would read the table it writes, which neither order of the two statements does. Runs under
     * the lock re-analysis takes, which keeps the names from moving until it is done.
     */
    private void checkTheTargetIsStillNamed(InsertStmt insertStmt, ConnectContext session) {
        if (!(originalInsertTarget instanceof OlapTable target) || target.isOlapExternalTable()) {
            return;
        }
        TableName tableName = TableName.fromTableRef(insertStmt.getTableRef());
        tableName.normalization(session);
        Database db = GlobalStateMgr.getCurrentState().getMetadataMgr()
                .getDb(session, tableName.getCatalog(), tableName.getDb());
        Table named;
        try {
            named = db == null ? null : MetaUtils.getSessionAwareTable(session, db, tableName);
        } catch (SemanticException e) {
            // The name names no table any more.
            named = null;
        }
        if (named == null || named.getId() != target.getId()) {
            throw new StarRocksPlannerException(String.format("Table %s was dropped, renamed or swapped while the "
                    + "INSERT was being planned, please retry", tableName.getTbl()), ErrorType.INTERNAL_ERROR);
        }
    }

>>>>>>> 529c66c8cc4 ([BugFix][RB-2134] Walk each CTE body a bounded number of times when collecting what a statement reads (#74861))
    private ExecPlan doPlan(InsertStmt insertStmt, ConnectContext session) {
        QueryRelation queryRelation = insertStmt.getQueryStatement().getQueryRelation();
        List<ColumnRefOperator> outputColumns = new ArrayList<>();
        Table targetTable = insertStmt.getTargetTable();
        if (targetTable instanceof PaimonTable paimonTable) {
            PaimonUtils.validateWriteTarget(insertStmt, paimonTable);
        }

        // Decided per planning attempt and recorded on this attempt's ExecPlan, never on the statement:
        // planWithRetry re-analyzes and re-plans the same InsertStmt, and a decision left over from an
        // earlier attempt could flag a plan that is in fact a partial update.
        final boolean plainInsertOnEmptyPartitions = insertStmt.usePartialUpdate() &&
                targetTable instanceof OlapTable &&
                canPlanAsPlainInsertOnEmptyPartitions(insertStmt, (OlapTable) targetTable, session);
        final boolean partialUpdate = insertStmt.usePartialUpdate() && !plainInsertOnEmptyPartitions;

        if (partialUpdate) {
            inferOutputSchemaForPartialUpdate(insertStmt);
            // Checked against the sink schema, so columns the sink fills itself (DEFAULT expressions) count as written.
            IndexAnalyzer.findPartialUpdateVectorIndexError((OlapTable) targetTable,
                            outputFullSchema.stream().map(Column::getName).collect(Collectors.toList()))
                    .ifPresent(error -> {
                        throw new SemanticException(error);
                    });
        } else {
            outputBaseSchema = targetTable.getBaseSchema();
            // Online OPTIMIZE rewrites a temporary partition and does not perform a schema change.
            // Exclude stale schema-change shadow columns from the sink while retaining derived columns
            // of normal synchronous materialized views, which are also kept in fullSchema. A completed
            // OPTIMIZE may also leave same-named generated-column entries in fullSchema, so only emit one
            // occurrence of each logical column and prefer the committed base-schema definition.
            outputFullSchema = session.isOptimizeRewrite()
                    ? getOptimizeOutputFullSchema(targetTable)
                    : targetTable.getFullSchema();
        }

        if (targetTable.isIcebergTable()) {
            boolean preserveRowLineage = targetTable instanceof IcebergTable
                    && IcebergRowLineageUtils.shouldWriteRowLineageColumns(insertStmt, (IcebergTable) targetTable);
            Set<String> columnsToFilter = preserveRowLineage
                    ? IcebergTable.ICEBERG_META_COLUMNS.stream()
                    .filter(col -> !col.equals(IcebergTable.ROW_ID)
                            && !col.equals(IcebergTable.LAST_UPDATED_SEQUENCE_NUMBER))
                    .collect(Collectors.toSet())
                    : IcebergTable.ICEBERG_META_COLUMNS;
            outputBaseSchema = outputBaseSchema.stream().filter(col ->
                    !columnsToFilter.contains(col.getName())).toList();
            outputFullSchema = outputFullSchema.stream().filter(col ->
                    !columnsToFilter.contains(col.getName())).toList();
        }

        //1. Process the literal value of the insert values type and cast it into the type of the target table
        if (queryRelation instanceof ValuesRelation) {
            castLiteralToTargetColumnsType(insertStmt, session);
        }

        //2. Build Logical plan
        ColumnRefFactory columnRefFactory = new ColumnRefFactory();
        LogicalPlan logicalPlan;
        try (Timer ignore = Tracers.watchScope("Transform")) {
            logicalPlan = new RelationTransformer(columnRefFactory, session).transform(queryRelation);
        }

        //3. Fill in the default value and NULL
        OptExprBuilder optExprBuilder =
                fillDefaultValue(logicalPlan, columnRefFactory, insertStmt, outputColumns, session);

        //4. Fill key partition columns constant value for data lake format tables.
        if (targetTable.isPaimonTable() && insertStmt.isStaticKeyPartitionInsert()) {
            optExprBuilder = fillPaimonStaticPartitionColumns(columnRefFactory, insertStmt, outputColumns, optExprBuilder);
        } else if (insertStmt.isSpecifyKeyPartition()) {
            optExprBuilder = fillKeyPartitionsColumn(columnRefFactory, insertStmt, outputColumns, optExprBuilder);
        }

        //5. Fill in the generated columns
        optExprBuilder = fillGeneratedColumns(columnRefFactory, insertStmt, outputColumns, optExprBuilder, session);

        //6. Fill in the shadow column
        optExprBuilder = fillShadowColumns(columnRefFactory, insertStmt, outputColumns, optExprBuilder, session);

        checkExternalWriteTypes(targetTable, outputFullSchema, outputColumns);

        //7. Cast output columns type to target type
        optExprBuilder =
                castOutputColumnsTypeToTargetColumns(columnRefFactory, insertStmt, outputColumns, optExprBuilder);

        //8. Optimize logical plan and build physical plan
        logicalPlan = new LogicalPlan(optExprBuilder, outputColumns, logicalPlan.getCorrelation());

        // TODO: remove forceDisablePipeline when all the operators support pipeline engine.
        SessionVariable currentVariable = (SessionVariable) session.getSessionVariable().clone();
        session.setSessionVariable(currentVariable);
        boolean isEnablePipeline = session.getSessionVariable().isEnablePipelineEngine();
        boolean canUsePipeline = isEnablePipeline
                && DataSink.canTableSinkUsePipeline(targetTable);
        if (targetTable.isPaimonTable() && !canUsePipeline) {
            throw new SemanticException("Paimon writes require the pipeline engine");
        }
        boolean forceDisablePipeline = isEnablePipeline && !canUsePipeline;
        boolean enableMVRewrite = currentVariable.isEnableMaterializedViewRewriteForInsert() &&
                currentVariable.isEnableMaterializedViewRewrite();
        try (Timer ignore = Tracers.watchScope("InsertPlanner")) {
            if (forceDisablePipeline) {
                session.getSessionVariable().setEnablePipelineEngine(false);
            }
            // Non-query must use the strategy assign scan ranges per driver sequence, which local shuffle agg cannot use.
            session.getSessionVariable().setEnableLocalShuffleAgg(false);
            session.getSessionVariable().setEnableMaterializedViewRewrite(enableMVRewrite);
            // Enable spill for connector sinks before planning, so the optimizer and the fragments see spill on.
            if (currentVariable.isEnableConnectorSinkSpill()
                    && targetTable.getWriteTraits().contains(TableWriteTrait.DATA_FILE_SINK)) {
                currentVariable.setEnableSpill(true);
                if (currentVariable.getConnectorSinkSpillMemLimitThreshold() < currentVariable.getSpillMemLimitThreshold()) {
                    currentVariable.setSpillMemLimitThreshold(currentVariable.getConnectorSinkSpillMemLimitThreshold());
                }
            }

            ExecPlan execPlan = buildExecPlan(insertStmt, session, outputColumns, logicalPlan, columnRefFactory,
                    queryRelation, targetTable);
            execPlan.setPlainInsertOnEmptyPartitions(plainInsertOnEmptyPartitions);

            DescriptorTable descriptorTable = execPlan.getDescTbl();
            TupleDescriptor tupleDesc = descriptorTable.createTupleDescriptor();

            List<Pair<Integer, ColumnDict>> globalDicts = Lists.newArrayList();
            long tableId = targetTable.getId();
            // A shadow-rewrite INSERT (the internal online rewrite that materializes a range rollup or a
            // schema-change shadow index) writes ONLY the target write index. Base columns outside that
            // index's column set are carried in the tuple solely to satisfy the sink's base
            // distribution/partition plumbing (BE validates their presence); they are never persisted nor
            // used for range routing (per-index distribution exprs route by the target index's key). Relax
            // their slot nullability so an omitted NOT-NULL base column that is default-filled with NULL is
            // not rejected by the BE non-nullable data validation.
            boolean shadowRewriteSubsetWrite =
                    insertStmt.isShadowRewrite() && insertStmt.getTargetWriteIndexId() != null;
            Set<String> shadowRewriteTargetIndexColumns = Collections.emptySet();
            if (shadowRewriteSubsetWrite) {
                MaterializedIndexMeta targetIndexMeta =
                        ((OlapTable) targetTable).getIndexMetaByMetaId(insertStmt.getTargetWriteIndexId());
                Preconditions.checkState(targetIndexMeta != null && !targetIndexMeta.getSchema().isEmpty(),
                        "shadow-rewrite target write index %s not found", insertStmt.getTargetWriteIndexId());
                shadowRewriteTargetIndexColumns = targetIndexMeta.getSchema().stream()
                        .map(c -> c.getName().toLowerCase(Locale.ROOT)).collect(Collectors.toSet());
            }
            for (Column column : outputFullSchema) {
                SlotDescriptor slotDescriptor = descriptorTable.addSlotDescriptor(tupleDesc);
                slotDescriptor.setIsMaterialized(true);
                slotDescriptor.setType(column.getType());
                slotDescriptor.setColumn(column);
                boolean nullable = column.isAllowNull() || (shadowRewriteSubsetWrite
                        && !shadowRewriteTargetIndexColumns.contains(column.getName().toLowerCase(Locale.ROOT)));
                if (targetTable instanceof PaimonTable paimonTable) {
                    nullable = PaimonUtils.isWriteColumnNullable(paimonTable, column.getName());
                }
                slotDescriptor.setIsNullable(nullable);
                if (column.getType().isVarchar() &&
                        IDictManager.getInstance().hasGlobalDict(tableId, column.getColumnId())) {
                    Optional<ColumnDict> dict = IDictManager.getInstance().getGlobalDict(tableId, column.getColumnId());
                    dict.ifPresent(
                            columnDict -> globalDicts.add(new Pair<>(slotDescriptor.getId().asInt(), columnDict)));
                }
                // TODO: attach the dict for JSON
            }
            tupleDesc.computeMemLayout();

            DataSink dataSink;
            if (targetTable instanceof OlapTable) {
                OlapTable olapTable = (OlapTable) targetTable;
                boolean enableAutomaticPartition;
                List<Long> targetPartitionIds = insertStmt.getTargetPartitionIds();
                if (insertStmt.isSystem() && insertStmt.isPartitionNotSpecifiedInOverwrite()) {
                    Preconditions.checkState(!CollectionUtils.isEmpty(targetPartitionIds));
                    enableAutomaticPartition = olapTable.supportedAutomaticPartition();
                } else if (insertStmt.isDynamicOverwrite()) {
                    Preconditions.checkState(CollectionUtils.isEmpty(targetPartitionIds));
                    enableAutomaticPartition = olapTable.supportedAutomaticPartition();
                } else if (insertStmt.isSpecifyPartitionNames()) {
                    Preconditions.checkState(!CollectionUtils.isEmpty(targetPartitionIds));
                    enableAutomaticPartition = false;
                } else if (insertStmt.isStaticKeyPartitionInsert()) {
                    enableAutomaticPartition = false;
                } else {
                    Preconditions.checkState(!CollectionUtils.isEmpty(targetPartitionIds));
                    enableAutomaticPartition = olapTable.supportedAutomaticPartition();
                }
                boolean nullExprInAutoIncrement = false;
                // In INSERT INTO SELECT, if AUTO_INCREMENT column
                // is specified, the column values must not be NULL
                if (!(queryRelation instanceof ValuesRelation) &&
                        !(targetTable instanceof MaterializedView)) {
                    boolean specifyAutoIncrementColumn = false;
                    if (insertStmt.getTargetColumnNames() != null) {
                        for (String colName : insertStmt.getTargetColumnNames()) {
                            for (Column col : olapTable.getBaseSchema()) {
                                if (col.isAutoIncrement() && col.getName().equals(colName)) {
                                    specifyAutoIncrementColumn = true;
                                    break;
                                }
                            }
                        }
                    }
                    if (insertStmt.getTargetColumnNames() == null || specifyAutoIncrementColumn) {
                        nullExprInAutoIncrement = true;
                    }

                }
                dataSink = new OlapTableSink(olapTable, tupleDesc, targetPartitionIds,
                        olapTable.writeQuorum(),
                        forceReplicatedStorage ? true : olapTable.enableReplicatedStorage(),
                        nullExprInAutoIncrement, enableAutomaticPartition, session.getCurrentComputeResource());
                if (partialUpdate) {
                    TPartialUpdateMode partialUpdateMode = TPartialUpdateMode.AUTO_MODE;
                    if (checkIfUseColumnUpsertMode(session, insertStmt, olapTable)) {
                        partialUpdateMode = TPartialUpdateMode.COLUMN_UPSERT_MODE;
                    }
                    ((OlapTableSink) dataSink).setPartialUpdateMode(partialUpdateMode);
                    if (insertStmt.autoIncrementPartialUpdate()) {
                        ((OlapTableSink) dataSink).setMissAutoIncrementColumn();
                    }
                }
                if (olapTable.getAutomaticBucketSize() > 0) {
                    ((OlapTableSink) dataSink).setAutomaticBucketSize(olapTable.getAutomaticBucketSize());
                }
                if (insertStmt.isDynamicOverwrite()) {
                    ((OlapTableSink) dataSink).setDynamicOverwrite(true);
                }
                if (insertStmt.isFromOverwrite()) {
                    ((OlapTableSink) dataSink).setIsFromOverwrite(true);
                }
                if (session.getTxnId() != 0) {
                    ((OlapTableSink) dataSink).setIsMultiStatementsTxn(true);
                }
                if (session.getSessionVariable().isEnableAdaptiveLoadSpillMerge()) {
                    ((OlapTableSink) dataSink).setAdaptiveLoadSpillMerge(
                            session.getSessionVariable().getAdaptiveLoadSpillMergeMinBytes(),
                            session.getSessionVariable().getAdaptiveLoadSpillMergeTasks());
                }
                if (insertStmt.getTargetWriteIndexId() != null) {
                    ((OlapTableSink) dataSink).setTargetWriteIndexId(insertStmt.getTargetWriteIndexId());
                }

                // if sink is OlapTableSink Assigned to Be execute this sql [cn execute OlapTableSink will crash]
                session.getSessionVariable().setPreferComputeNode(false);
                session.getSessionVariable().setUseComputeNodes(0);
                OlapTableSink olapTableSink = (OlapTableSink) dataSink;
                TableRef tableRef = insertStmt.getTableRef();
                TableName catalogDbTable = TableName.fromTableRef(tableRef);
                Database db = GlobalStateMgr.getCurrentState().getMetadataMgr().getDb(session, catalogDbTable.getCatalog(),
                        catalogDbTable.getDb());
                try {
                    Load.checkMergeCondition(insertStmt.getMergingCondition(), olapTable, outputFullSchema,
                            ((OlapTableSink) dataSink).missAutoIncrementColumn());
                    olapTableSink.init(session.getExecutionId(), insertStmt.getTxnId(), db.getId(), session.getExecTimeout());
                    // Same estimate pre-split sizes its tablet count from, reused to size the local-first
                    // write set. Reading it here rather than inside the sink keeps the sink free of the
                    // exec plan; complete() below is what consumes it.
                    olapTableSink.setEstimatedWriteBytes(PreSplitEstimates.fromExecPlan(execPlan).totalBytes());
                    olapTableSink.complete(insertStmt.getMergingCondition());
                } catch (StarRocksException e) {
                    throw new SemanticException(e.getMessage());
                }
            } else if (insertStmt.getTargetTable() instanceof MysqlTable) {
                dataSink = new MysqlTableSink((MysqlTable) targetTable);
            } else if (targetTable instanceof IcebergTable) {
                descriptorTable.addReferencedTable(targetTable);
                IcebergTableSink icebergTableSink = new IcebergTableSink((IcebergTable) targetTable, tupleDesc,
                        isKeyPartitionStaticInsert(insertStmt, queryRelation), session.getSessionVariable(),
                        insertStmt.getTargetBranch());
                if (!WriteAssignment.of(insertStmt).isChecked()) {
                    icebergTableSink.skipValueCheck();
                }
                dataSink = icebergTableSink;
            } else if (targetTable instanceof HiveTable) {
                dataSink = new HiveTableSink((HiveTable) targetTable, tupleDesc,
                        isKeyPartitionStaticInsert(insertStmt, queryRelation), session.getSessionVariable());
            } else if (targetTable instanceof PaimonTable paimonTable) {
                try {
                    TPaimonOverwriteMode overwriteMode = paimonOverwriteMode(insertStmt, paimonTable,
                            session.getSessionVariable());
                    PaimonSinkExtra extra = PaimonSinkExtra.from(paimonTable, overwriteMode,
                            PaimonUtils.getStaticPartitionValues(insertStmt, paimonTable),
                            PaimonUtils.getWriteOperationId(session), session.getSessionVariable().getTimeZone());
                    dataSink = new PaimonTableSink(paimonTable, tupleDesc, extra);
                } catch (StarRocksConnectorException e) {
                    throw new SemanticException(e.getMessage());
                }
            } else if (targetTable instanceof TableFunctionTable) {
                dataSink = new TableFunctionTableSink((TableFunctionTable) targetTable);
            } else if (targetTable.isBlackHoleTable()) {
                dataSink = new BlackHoleTableSink();
            } else {
                throw new SemanticException("Unknown table type " + insertStmt.getTargetTable().getType());
            }

            ConnectorSinkShuffleSpec.forTable(targetTable).ifPresent(spec -> spec.applyToExecPlan(execPlan, dataSink));
            PlanFragment sinkFragment = execPlan.getFragments().get(0);
            if (canUsePipeline && targetTable.getWriteTraits().contains(TableWriteTrait.TABLE_SINK_FRAGMENT)) {
                if (shuffleServiceEnable) {
                    // For shuffle insert into, we only support tablet sink dop = 1
                    // because for tablet sink dop > 1, local passthourgh exchange will influence the order of sending,
                    // which may lead to inconsisten replica for primary key.
                    // If you want to set tablet sink dop > 1, please enable single tablet loading and disable shuffle service
                    sinkFragment.setPipelineDop(1);
                } else {
                    SessionVariable sv = session.getSessionVariable();
                    if (sv.getEnableAdaptiveSinkDop()) {
                        long warehouseId = session.getCurrentComputeResource().getWarehouseId();
                        sinkFragment.setPipelineDop(sv.getSinkDegreeOfParallelism(warehouseId));
                    } else {
                        sinkFragment.setPipelineDop(sv.getParallelExecInstanceNum());
                    }
                }

                if (targetTable instanceof OlapTable) {
                    sinkFragment.setHasOlapTableSink();
                    sinkFragment.setForceAssignScanRangesPerDriverSeq();
                } else if (targetTable.isHiveTable()) {
                    sinkFragment.setHasHiveTableSink();
                } else if (targetTable.isIcebergTable()) {
                    sinkFragment.setHasIcebergTableSink();
                } else if (targetTable.isPaimonTable()) {
                    sinkFragment.setHasPaimonTableSink();
                } else if (targetTable.isTableFunctionTable()) {
                    sinkFragment.setHasTableFunctionTableSink();
                }

                sinkFragment.disableRuntimeAdaptiveDop();
                sinkFragment.setForceSetTableSinkDop();
            }
            sinkFragment.setSink(dataSink);
            sinkFragment.setLoadGlobalDicts(globalDicts);
            return execPlan;
        }
    }

    private List<Column> getOptimizeOutputFullSchema(Table targetTable) {
        List<Column> outputSchema = new ArrayList<>(targetTable.getBaseSchema());
        Set<String> outputColumnNames = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
        targetTable.getBaseSchema().stream().map(Column::getName).forEach(outputColumnNames::add);
        for (Column column : targetTable.getFullSchema()) {
            if (!column.isShadowColumn() && outputColumnNames.add(column.getName())) {
                outputSchema.add(column);
            }
        }
        return outputSchema;
    }

    private ExecPlan buildExecPlan(InsertStmt insertStmt, ConnectContext session, List<ColumnRefOperator> outputColumns,
                                   LogicalPlan logicalPlan, ColumnRefFactory columnRefFactory,
                                   QueryRelation queryRelation, Table targetTable) {
        // Retractable IVM: pre-place the sink __op control column as a fixed trailing output before optimize,
        // so it flows into the sink tuple by position; IvmRewriter binds its value to __ACTION__.
        boolean ivmOpPreplaced = preplaceIvmLoadOpColumn(session, targetTable, outputColumns, columnRefFactory);
        PreOptimizePlanContext preOptimizePlanContext = preparePreOptimizePlanContext(
                insertStmt, session.getSessionVariable(), targetTable, outputColumns, columnRefFactory, logicalPlan);

        PhysicalPropertySet requiredPropertySet = createPhysicalPropertySet(insertStmt, outputColumns,
                session.getSessionVariable(), preOptimizePlanContext.partitionColumnIDs);
        OptExpression optimizedPlan;

        int sourceTablesCount = collectSourceTablesCount(session, insertStmt);

        try (Timer ignore2 = Tracers.watchScope("Optimizer")) {
            OptimizerContext optimizerContext = OptimizerFactory.initContext(session, columnRefFactory);
            optimizerContext.setSourceTablesCount(sourceTablesCount);
            optimizerContext.setMaterializedViewRefresh(targetTable.isMaterializedView() && insertStmt.isSystem());
            if (session.getSessionVariable().isEnableIVMRefresh()) {
                // Position i of outputColumns writes targetTable fullSchema[i]; IvmRewriter relies on
                // this pairing to bind aggregates to MV state columns (bindMvColumnsForAggregate).
                optimizerContext.getTvrOptContext().setIvmInsertOutputColumns(outputColumns);
            }
            Optimizer optimizer = OptimizerFactory.create(optimizerContext);
            optimizedPlan = optimizer.optimize(
                    preOptimizePlanContext.root,
                    requiredPropertySet,
                    preOptimizePlanContext.requiredColumns);
        }

        //8. Build fragment exec plan
        boolean hasOutputFragment = ((queryRelation instanceof SelectRelation && queryRelation.hasLimit())
                || targetTable instanceof MysqlTable);
        List<String> sinkColNames = queryRelation.getColumnOutputNames();
        if (ivmOpPreplaced) {
            sinkColNames = new ArrayList<>(sinkColNames);
            sinkColNames.add(Load.LOAD_OP_COLUMN);
        }
        ExecPlan execPlan;
        try (Timer ignore3 = Tracers.watchScope("PlanBuilder")) {
            execPlan = PlanFragmentBuilder.createPhysicalPlan(
                    optimizedPlan, session, logicalPlan.getOutputColumn(), columnRefFactory,
                    sinkColNames, TResultSinkType.MYSQL_PROTOCAL, hasOutputFragment);
        }
        return execPlan;
    }

    // Pre-place the sink __op control column (Load.LOAD_OP_COLUMN) as a fixed trailing output for a
    // retractable PRIMARY KEY IVM refresh: append it to outputColumns and outputFullSchema (last) so it
    // gets a trailing tuple slot and OUTPUT expr; IvmRewriter binds its value to __ACTION__.
    private boolean preplaceIvmLoadOpColumn(ConnectContext session, Table targetTable,
                                            List<ColumnRefOperator> outputColumns, ColumnRefFactory columnRefFactory) {
        if (!session.getSessionVariable().isEnableIVMRefresh()
                || !(targetTable instanceof OlapTable olapTable)
                || olapTable.getKeysType() != KeysType.PRIMARY_KEYS) {
            return false;
        }
        // Idempotent across optimistic-lock retries (buildExecPlanWithRetry runs this per attempt):
        // strip a prior attempt's __op before re-appending, or the columns accumulate a duplicate.
        outputColumns.removeIf(col -> Load.LOAD_OP_COLUMN.equalsIgnoreCase(col.getName()));
        outputColumns.add(columnRefFactory.create(Load.LOAD_OP_COLUMN, IntegerType.TINYINT, false));
        Column opColumn = new Column(Load.LOAD_OP_COLUMN, IntegerType.TINYINT);
        opColumn.setIsAllowNull(false);
        List<Column> extendedSchema = new ArrayList<>(outputFullSchema);
        extendedSchema.removeIf(col -> Load.LOAD_OP_COLUMN.equalsIgnoreCase(col.getName()));
        extendedSchema.add(opColumn);
        outputFullSchema = extendedSchema;
        return true;
    }

    private PreOptimizePlanContext preparePreOptimizePlanContext(InsertStmt insertStmt,
                                                                 SessionVariable sessionVariable,
                                                                 Table targetTable,
                                                                 List<ColumnRefOperator> outputColumns,
                                                                 ColumnRefFactory columnRefFactory,
                                                                 LogicalPlan logicalPlan) {
        OptExpression root = logicalPlan.getRoot();
        ColumnRefSet requiredColumns = new ColumnRefSet(logicalPlan.getOutputColumn());
        Optional<ConnectorSinkShuffleSpec> spec = ConnectorSinkShuffleSpec.forTable(targetTable);
        if (spec.isEmpty() || !spec.get().shouldShuffle(insertStmt, sessionVariable)) {
            return new PreOptimizePlanContext(root, requiredColumns, null);
        }
        ConnectorSinkShuffleSpec.PreOptimizeResult r = spec.get()
                .prepare(insertStmt, outputColumns, columnRefFactory, root, requiredColumns);
        return new PreOptimizePlanContext(r.root, r.requiredColumns, r.partitionColumnIDs);
    }



    private void castLiteralToTargetColumnsType(InsertStmt insertStatement, ConnectContext session) {
        Preconditions.checkState(insertStatement.getQueryStatement().getQueryRelation() instanceof ValuesRelation,
                "must values");
        ValuesRelation values = (ValuesRelation) insertStatement.getQueryStatement().getQueryRelation();
        RelationFields fields = insertStatement.getQueryStatement().getQueryRelation().getRelationFields();
        Table targetTable = insertStatement.getTargetTable();
        List<String> targetColumnNames = insertStatement.getTargetColumnNames();
        WriteAssignment assignment = WriteAssignment.of(insertStatement);

        // The values rows do not contain the columns skipped by needToSkip() (e.g. partition columns of
        // a static partition insert, which may be at any position for Iceberg tables) nor generated
        // columns, so the source rows are indexed separately from the target schema.
        int sourceIdx = 0;
        for (int columnIdx = 0; columnIdx < outputBaseSchema.size(); ++columnIdx) {
            if (needToSkip(insertStatement, columnIdx)) {
                continue;
            }

            Column targetColumn = outputBaseSchema.get(columnIdx);
            if (targetColumn.isGeneratedColumn()) {
                continue;
            }
            int valueIdx = targetColumnNames == null ? sourceIdx++
                    : targetColumnNames.indexOf(targetColumn.getName().toLowerCase());
            if (valueIdx == -1) {
                continue;
            }

            boolean isAutoIncrement = targetColumn.isAutoIncrement();
            for (List<Expr> row : values.getRows()) {
                Expr value = row.get(valueIdx);
                if (isAutoIncrement && value.getType() == NullType.NULL) {
                    throw new SemanticException(" `NULL` value is not supported for an AUTO_INCREMENT column: " +
                            targetColumn.getName() + " You can use `default` for an AUTO INCREMENT column");
                }
                if (value instanceof DefaultValueExpr) {
                    if (isAutoIncrement) {
                        value = new NullLiteral();
                    } else if (targetTable.isNativeTable() &&
                            targetColumn.getDefaultValueType() == Column.DefaultValueType.NULL) {
                        value = NullLiteral.create(targetColumn.getType());
                    } else {
                        value = new StringLiteral(
                                IcebergApiConverter.resolveInsertDefaultValue(targetTable, targetColumn, session));
                    }
                }
                row.set(valueIdx, assignment.cast(value, targetColumn.getType()));
            }
            fields.getFieldByIndex(valueIdx).setType(targetColumn.getType());
        }
    }

    private OptExprBuilder fillDefaultValue(LogicalPlan logicalPlan, ColumnRefFactory columnRefFactory,
                                            InsertStmt insertStatement, List<ColumnRefOperator> outputColumns,
                                            ConnectContext session) {
        Map<ColumnRefOperator, ScalarOperator> columnRefMap = new HashMap<>();

        // Same as castLiteralToTargetColumnsType(): the query output does not contain skipped
        // partition columns nor generated columns, so it is indexed separately.
        int sourceIdx = 0;
        for (int columnIdx = 0; columnIdx < outputBaseSchema.size(); ++columnIdx) {
            if (needToSkip(insertStatement, columnIdx)) {
                continue;
            }

            Column targetColumn = outputBaseSchema.get(columnIdx);
            if (targetColumn.isGeneratedColumn()) {
                continue;
            }
            int outputIdx = sourceIdx++;
            if (insertStatement.getTargetColumnNames() == null) {
                outputColumns.add(logicalPlan.getOutputColumn().get(outputIdx));
                columnRefMap.put(logicalPlan.getOutputColumn().get(outputIdx),
                        logicalPlan.getOutputColumn().get(outputIdx));
            } else {
                int idx = insertStatement.getTargetColumnNames().indexOf(targetColumn.getName().toLowerCase());
                if (idx == -1) {
                    ScalarOperator scalarOperator;
                    Column.DefaultValueType defaultValueType = targetColumn.getDefaultValueType();
                    if (defaultValueType == Column.DefaultValueType.NULL || targetColumn.isAutoIncrement()) {
                        scalarOperator = ConstantOperator.createNull(targetColumn.getType());
                    } else if (defaultValueType == Column.DefaultValueType.CONST) {
                        if (targetColumn.getDefaultExpr() != null && targetColumn.getDefaultExpr().getExprObject() != null) {
                            Expr expr = targetColumn.getDefaultExpr().obtainExpr();
                            if (!expr.getType().equals(targetColumn.getType())) {
                                expr = new CastExpr(targetColumn.getType(), expr);
                            }
                            scalarOperator = SqlToScalarOperatorTranslator.translate(expr);
                        } else {
                            scalarOperator = ConstantOperator.createVarchar(
                                    IcebergApiConverter.resolveInsertDefaultValue(
                                            insertStatement.getTargetTable(), targetColumn, session));
                        }
                    } else if (defaultValueType == Column.DefaultValueType.VARY) {
                        if (isValidDefaultFunction(targetColumn.getDefaultExpr().getExpr())) {
                            scalarOperator = SqlToScalarOperatorTranslator.
                                    translate(targetColumn.getDefaultExpr().obtainExpr());
                        } else {
                            throw new SemanticException(
                                    "Column:" + targetColumn.getName() + " has unsupported default value:"
                                            + targetColumn.getDefaultExpr().getExpr());
                        }
                    } else {
                        throw new SemanticException("Unknown default value type:%s", defaultValueType.toString());
                    }
                    ColumnRefOperator col = columnRefFactory
                            .create(scalarOperator, scalarOperator.getType(), scalarOperator.isNullable());

                    outputColumns.add(col);
                    columnRefMap.put(col, scalarOperator);
                } else {
                    outputColumns.add(logicalPlan.getOutputColumn().get(idx));
                    columnRefMap.put(logicalPlan.getOutputColumn().get(idx), logicalPlan.getOutputColumn().get(idx));
                }
            }
        }
        return logicalPlan.getRootBuilder().withNewRoot(new LogicalProjectOperator(new HashMap<>(columnRefMap)));
    }

    private OptExprBuilder fillGeneratedColumns(ColumnRefFactory columnRefFactory, InsertStmt insertStatement,
                                                List<ColumnRefOperator> outputColumns, OptExprBuilder root,
                                                ConnectContext session) {
        Set<Column> baseSchema = Sets.newHashSet(outputBaseSchema);
        Map<ColumnRefOperator, ScalarOperator> columnRefMap = new HashMap<>();

        for (int columnIdx = 0; columnIdx < outputFullSchema.size(); ++columnIdx) {
            Column targetColumn = outputFullSchema.get(columnIdx);

            if (targetColumn.isGeneratedColumn()) {
                // If fe restart and Insert INTO is executed, the re-analyze is needed.
                Expr expr = targetColumn.getGeneratedColumnExpr(insertStatement.getTargetTable().getIdToColumn());
                ExpressionAnalyzer.analyzeExpression(expr,
                        new AnalyzeState(), new Scope(RelationId.anonymous(), new RelationFields(
                                insertStatement.getTargetTable().getBaseSchema().stream()
                                        .map(col -> {
                                            TableRef tableRef = insertStatement.getTableRef();
                                            TableName tableName = TableName.fromTableRef(tableRef);
                                            return new Field(col.getName(), col.getType(), tableName, null);
                                        })
                                        .collect(Collectors.toList()))), session);

                List<SlotRef> slots = new ArrayList<>();
                expr.collect(SlotRef.class, slots);

                ExpressionMapping expressionMapping =
                        new ExpressionMapping(new Scope(RelationId.anonymous(), new RelationFields()),
                                Lists.newArrayList());

                for (SlotRef slot : slots) {
                    String originName = slot.getColumnName();

                    Optional<Column> optOriginColumn = outputFullSchema.stream()
                            .filter(c -> c.nameEquals(originName, false)).findFirst();
                    Column originColumn = optOriginColumn.get();
                    ColumnRefOperator originColRefOp = outputColumns.get(outputFullSchema.indexOf(originColumn));

                    expressionMapping.put(slot, originColRefOp);
                }

                ScalarOperator scalarOperator =
                        SqlToScalarOperatorTranslator.translate(expr, expressionMapping, columnRefFactory);

                ColumnRefOperator columnRefOperator =
                        columnRefFactory.create(scalarOperator, scalarOperator.getType(), scalarOperator.isNullable());
                outputColumns.add(columnRefOperator);
                columnRefMap.put(columnRefOperator, scalarOperator);
            } else if (baseSchema.contains(outputFullSchema.get(columnIdx))) {
                ColumnRefOperator columnRefOperator = outputColumns.get(columnIdx);
                columnRefMap.put(columnRefOperator, columnRefOperator);
            }
        }

        return root.withNewRoot(new LogicalProjectOperator(new HashMap<>(columnRefMap)));
    }

    private OptExprBuilder fillShadowColumns(ColumnRefFactory columnRefFactory, InsertStmt insertStatement,
                                             List<ColumnRefOperator> outputColumns, OptExprBuilder root,
                                             ConnectContext session) {
        Set<Column> baseSchema = Sets.newHashSet(outputBaseSchema);
        Map<ColumnRefOperator, ScalarOperator> columnRefMap = new HashMap<>();
        // The fixed context of each synchronized materialized view, by index meta id, built once for its columns.
        Map<Long, ConnectContext> definitionContexts = new HashMap<>();
        for (int columnIdx = 0; columnIdx < outputFullSchema.size(); ++columnIdx) {
            Column targetColumn = outputFullSchema.get(columnIdx);

            if (targetColumn.isNameWithPrefix(SchemaChangeHandler.SHADOW_NAME_PREFIX)) {
                if (targetColumn.isGeneratedColumn()) {
                    continue;
                }

                String originName = Column.removeNamePrefix(targetColumn.getName());
                Optional<Column> optOriginColumn = outputFullSchema.stream()
                        .filter(c -> c.nameEquals(originName, false)).findFirst();
                if (optOriginColumn.isPresent()) {
                    Column originColumn = optOriginColumn.get();
                    ColumnRefOperator originColRefOp = outputColumns.get(outputFullSchema.indexOf(originColumn));

                    ColumnRefOperator columnRefOperator = columnRefFactory.create(
                            targetColumn.getName(), targetColumn.getType(), targetColumn.isAllowNull());

                    outputColumns.add(columnRefOperator);
                    columnRefMap.put(columnRefOperator, new CastOperator(targetColumn.getType(), originColRefOp, true));
                } else {
                    // No same-named origin in the output schema. This is legitimate ONLY for a genuinely
                    // new added column (e.g. a range ADD-key column); a MODIFY-COLUMN shadow always retains
                    // its origin and takes the branch above. Preserve the invariant the original code
                    // asserted (optOriginColumn.isPresent()) by materializing a default only when no
                    // committed base column has this name -- otherwise a MODIFY shadow that lost its origin
                    // would silently emit a wrong DEFAULT instead of failing fast.
                    boolean genuinelyNewColumn =
                            outputBaseSchema.stream().noneMatch(c -> c.nameEquals(originName, false));
                    Preconditions.checkState(genuinelyNewColumn,
                            "shadow column %s has no same-named origin but exists in the base schema",
                            targetColumn.getName());
                    // Materialize its CONST/NULL default instead of the origin-cast above.
                    materializeShadowColumnDefault(columnRefFactory, outputColumns, columnRefMap, targetColumn);
                }
                continue;
            }

            // A column of a synchronized materialized view is computed from its define expression, whatever its
            // name. Target column which starts with "mv" should not be treated as materialized view column when this
            // column exists in base schema, this could be created by user.
            if ((targetColumn.getDefineExpr() != null || targetColumn.isNameWithPrefix(MATERIALIZED_VIEW_NAME_PREFIX))
                    && !baseSchema.contains(targetColumn)) {
                // Only olap table can have the synchronized materialized view.
                OlapTable targetOlapTable = (OlapTable) insertStatement.getTargetTable();
                MaterializedIndexMeta targetIndexMeta = targetOlapTable.getIndexMetaOfColumn(targetColumn.getName());
                if (targetColumn.getDefineExpr() == null) {
                    // An unresolvable view leaves its columns without expressions: name the view and its state.
                    targetOlapTable.checkSyncMvsWritable();
                    String targetIndexMetaName = targetIndexMeta == null ? "" :
                            targetOlapTable.getIndexNameByMetaId(targetIndexMeta.getIndexMetaId());
                    throw new SemanticException(
                            "The define expr of shadow column " + targetColumn.getName() + " is null, " +
                                    "please check the associated materialized view " + targetIndexMetaName
                                    + " of target table:" + insertStatement.getTargetTable().getName());
                }
                ExpressionMapping expressionMapping =
                        new ExpressionMapping(new Scope(RelationId.anonymous(), new RelationFields()),
                                Lists.newArrayList());

                Expr definition = ExprUtils.rewriteStructFieldSlotRefs(targetColumn.getDefineExpr());
                List<SlotRef> slots = Lists.newArrayList();
                definition.collect(SlotRef.class, slots);
                for (SlotRef slot : slots) {
                    String originName = slot.getColumnName();
                    Optional<Column> optOriginColumn = outputFullSchema.stream()
                            .filter(c -> c.nameEquals(originName, false)).findFirst();
                    Preconditions.checkState(optOriginColumn.isPresent());
                    Column originColumn = optOriginColumn.get();
                    ColumnRefOperator originColRefOp = outputColumns.get(outputFullSchema.indexOf(originColumn));
                    expressionMapping.put(slot, originColRefOp);
                }

                // Translated in the fixed context of the view, as the writing user.
                ScalarOperator scalarOperator;
                ConnectContext definitionContext = definitionContexts.computeIfAbsent(targetIndexMeta.getIndexMetaId(),
                        id -> CreateSyncMVStmtAnalyzer.buildDefinitionContext(targetIndexMeta, session));
                try (var guard = definitionContext.bindScope()) {
                    scalarOperator = SqlToScalarOperatorTranslator.translate(definition, expressionMapping,
                            columnRefFactory);
                }

                ColumnRefOperator columnRefOperator =
                        columnRefFactory.create(scalarOperator, scalarOperator.getType(), scalarOperator.isNullable());
                outputColumns.add(columnRefOperator);
                columnRefMap.put(columnRefOperator, scalarOperator);
                continue;
            }

            // columnIdx >= outputColumns.size() mean this is a new add schema change column
            if (columnIdx >= outputColumns.size()) {
                materializeShadowColumnDefault(columnRefFactory, outputColumns, columnRefMap, targetColumn);
            } else {
                columnRefMap.put(outputColumns.get(columnIdx), outputColumns.get(columnIdx));
            }
        }
        return root.withNewRoot(new LogicalProjectOperator(new HashMap<>(columnRefMap)));
    }

    /**
     * Materialize {@code targetColumn}'s CONST/NULL default as a fresh {@link ColumnRefOperator}, appended to
     * {@code outputColumns} and mapped in {@code columnRefMap}. Used by {@link #fillShadowColumns} both for a
     * plain new-add schema-change column and for a {@code __starrocks_shadow_}-prefixed column with no
     * same-named origin (a genuinely new added column, e.g. a range ADD-key column).
     */
    private void materializeShadowColumnDefault(ColumnRefFactory columnRefFactory, List<ColumnRefOperator> outputColumns,
                                                Map<ColumnRefOperator, ScalarOperator> columnRefMap, Column targetColumn) {
        ScalarOperator scalarOperator;
        Column.DefaultValueType defaultValueType = targetColumn.getDefaultValueType();
        if (defaultValueType == Column.DefaultValueType.NULL) {
            scalarOperator = ConstantOperator.createNull(targetColumn.getType());
        } else if (defaultValueType == Column.DefaultValueType.CONST) {
            // calculatedDefaultValue() evaluates a time-function default (e.g. CURRENT_TIMESTAMP) to the
            // transaction time and returns a scalar literal's string, but it returns null for a complex
            // expr-object default (ARRAY/MAP/STRUCT literal); getDefaultValue() renders that via toSql().
            // Take whichever is non-null so a bundled non-key value column with a complex constant default
            // is materialized as a VARCHAR constant (cast to the column type downstream) rather than NPEing.
            String defaultValueStr = targetColumn.calculatedDefaultValue();
            if (defaultValueStr == null) {
                defaultValueStr = targetColumn.getDefaultValue();
            }
            scalarOperator = ConstantOperator.createVarchar(defaultValueStr);
        } else {
            // VARY (variable expr, e.g. uuid()) -- not materializable as a constant for the shadow rewrite.
            throw new SemanticException("Column:" + targetColumn.getName() + " has unsupported default value:"
                    + targetColumn.getDefaultExpr().getExpr());
        }
        ColumnRefOperator col = columnRefFactory
                .create(scalarOperator, scalarOperator.getType(), scalarOperator.isNullable());
        outputColumns.add(col);
        columnRefMap.put(col, scalarOperator);
    }

    private OptExprBuilder castOutputColumnsTypeToTargetColumns(ColumnRefFactory columnRefFactory,
                                                                InsertStmt insertStatement,
                                                                List<ColumnRefOperator> outputColumns,
                                                                OptExprBuilder root) {
        Map<ColumnRefOperator, ScalarOperator> columnRefMap = new HashMap<>();
        ScalarOperatorRewriter rewriter = new ScalarOperatorRewriter();
        List<ScalarOperatorRewriteRule> rewriteRules = Arrays.asList(new FoldConstantsRule());
        WriteAssignment assignment = WriteAssignment.of(insertStatement);
        for (int columnIdx = 0; columnIdx < outputFullSchema.size(); ++columnIdx) {
            checkGeoAssignment(outputColumns.get(columnIdx).getType(), outputFullSchema.get(columnIdx));
            if (!outputFullSchema.get(columnIdx).getType().matchesType(outputColumns.get(columnIdx).getType())) {
                Column c = outputFullSchema.get(columnIdx);
                ColumnRefOperator k = columnRefFactory.create(c.getName(), c.getType(), c.isAllowNull());
                ScalarOperator castOperator = assignment.cast(outputColumns.get(columnIdx), c.getType());
                columnRefMap.put(k, rewriter.rewrite(castOperator, rewriteRules));
                outputColumns.set(columnIdx, k);
            } else {
                columnRefMap.put(outputColumns.get(columnIdx), outputColumns.get(columnIdx));
            }
        }
        return root.withNewRoot(new LogicalProjectOperator(new HashMap<>(columnRefMap)));
    }


    @VisibleForTesting
    static void checkGeoAssignment(Type sourceType, Column targetColumn) {
        Type targetType = targetColumn.getType();
        if (sourceType.isNull() && targetType.isGeoType() && targetColumn.isAllowNull()) {
            // The insert projection folds the cast to a NULL of the target type.
            return;
        }
        if (!sourceType.equals(targetType) &&
                (sourceType.isGeoType() || sourceType.hasNestedGeoType() ||
                        targetType.isGeoType() || targetType.hasNestedGeoType())) {
            throw new SemanticException("Cannot assign %s to column '%s' of type %s in INSERT: " +
                    "native geo assignments require identical types (including geo descriptors). " +
                    "Use ST_AsText/ST_AsBinary for VARCHAR/VARBINARY targets",
                    sourceType.toSql(), targetColumn.getName(), targetType.toSql());
        }
    }


    private static final class PreOptimizePlanContext {
        private final OptExpression root;
        private final ColumnRefSet requiredColumns;
        private final List<Integer> partitionColumnIDs;

        private PreOptimizePlanContext(OptExpression root, ColumnRefSet requiredColumns,
                                       List<Integer> partitionColumnIDs) {
            this.root = root;
            this.requiredColumns = requiredColumns;
            this.partitionColumnIDs = partitionColumnIDs;
        }
    }

    /**
     * OlapTableSink may be executed in multiply fragment instances of different machines
     * For non-duplicate key types, we must guarantee that the orders of the same key are
     * exactly the same. In order to achieve this goal, we can perform shuffle before TableSink
     * so that the same key will be sent to the same fragment instance
     */
    private PhysicalPropertySet createPhysicalPropertySet(InsertStmt insertStmt,
                                                          List<ColumnRefOperator> outputColumns,
                                                          SessionVariable session,
                                                          List<Integer> preComputedPartitionColumnIDs) {
        QueryRelation queryRelation = insertStmt.getQueryStatement().getQueryRelation();
        if ((queryRelation instanceof SelectRelation && queryRelation.hasLimit())) {
            DistributionProperty distributionProperty = DistributionProperty
                    .createProperty(new GatherDistributionSpec());
            return new PhysicalPropertySet(distributionProperty);
        }

        Table targetTable = insertStmt.getTargetTable();
        Optional<ConnectorSinkShuffleSpec> connectorSpec = ConnectorSinkShuffleSpec.forTable(targetTable);
        if (connectorSpec.isPresent()) {
            // preComputedPartitionColumnIDs is non-null iff the spec decided to shuffle
            // (set in preparePreOptimizePlanContext). When non-empty, create the hash
            // distribution; otherwise leave the property set distribution-less.
            DistributionProperty distributionProperty =
                    (preComputedPartitionColumnIDs != null && !preComputedPartitionColumnIDs.isEmpty())
                            ? createDistributionPropertyFromPartitions(preComputedPartitionColumnIDs)
                            : EmptyDistributionProperty.INSTANCE;
            SortProperty sortProperty = connectorSpec.get().computeSortProperty(session, outputColumns);
            return new PhysicalPropertySet(distributionProperty, sortProperty);
        }

        if (targetTable instanceof TableFunctionTable) {
            TableFunctionTable table = (TableFunctionTable) targetTable;
            if (table.isWriteSingleFile()) {
                return new PhysicalPropertySet(DistributionProperty
                        .createProperty(new GatherDistributionSpec()));
            }

            if (session.isEnableConnectorSinkGlobalShuffle()) {
                // use random shuffle for unpartitioned table
                if (table.getPartitionColumnNames().isEmpty()) {
                    return new PhysicalPropertySet(DistributionProperty
                            .createProperty(new RoundRobinDistributionSpec()));
                } else { // use hash shuffle for partitioned table
                    List<Integer> partitionColumnIDs = table.getPartitionColumnIDs().stream()
                            .map(x -> outputColumns.get(x).getId()).collect(Collectors.toList());
                    return new PhysicalPropertySet(createDistributionPropertyFromPartitions(partitionColumnIDs));
                }
            }

            // no global shuffle
            return PhysicalPropertySet.EMPTY;
        }

        if (!(targetTable instanceof OlapTable)) {
            return new PhysicalPropertySet();
        }

        OlapTable table = (OlapTable) targetTable;

        if (KeysType.DUP_KEYS.equals(table.getKeysType())) {
            return new PhysicalPropertySet();
        }

        // No extra distribution property is needed if replication num is 1
        if (!enableSingleReplicationShuffle && table.getDefaultReplicationNum() <= 1) {
            return new PhysicalPropertySet();
        }

        if (table.enableReplicatedStorage()) {
            return new PhysicalPropertySet();
        }

        List<Column> columns = outputFullSchema;
        Preconditions.checkState(columns.size() == outputColumns.size(),
                "outputColumn's size must equal with table's column size");

        List<Column> keyColumns = table.getKeyColumnsByIndexMetaId(table.getBaseIndexMetaId());
        List<Integer> keyColumnIds = Lists.newArrayList();
        keyColumns.forEach(column -> {
            int index = columns.indexOf(column);
            Preconditions.checkState(index >= 0);
            keyColumnIds.add(outputColumns.get(index).getId());
        });

        HashDistributionDesc desc =
                new HashDistributionDesc(keyColumnIds, HashDistributionDesc.SourceType.SHUFFLE_AGG);
        DistributionSpec spec = DistributionSpec.createHashDistributionSpec(desc);
        DistributionProperty property = DistributionProperty.createProperty(spec);

        if (Config.eliminate_shuffle_load_by_replicated_storage) {
            forceReplicatedStorage = true;
            return new PhysicalPropertySet();
        }

        shuffleServiceEnable = true;

        return new PhysicalPropertySet(property);
    }

    private DistributionProperty createDistributionPropertyFromPartitions(List<Integer> partitionColumnIDs) {
        HashDistributionDesc desc = new HashDistributionDesc(partitionColumnIDs, HashDistributionDesc.SourceType.SHUFFLE_AGG);
        DistributionSpec spec = DistributionSpec.createHashDistributionSpec(desc);
        return DistributionProperty.createProperty(spec);
    }

    private OptExprBuilder fillPaimonStaticPartitionColumns(ColumnRefFactory columnRefFactory, InsertStmt insertStmt,
                                                            List<ColumnRefOperator> outputColumns, OptExprBuilder root) {
        Map<ColumnRefOperator, ScalarOperator> projection = new HashMap<>(
                ((LogicalProjectOperator) root.getRoot().getOp()).getColumnRefMap());
        Map<String, LiteralExpr> partitionValues = new java.util.TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        List<String> names = insertStmt.getTargetPartitionNames().getPartitionColNames();
        List<Expr> values = insertStmt.getTargetPartitionNames().getPartitionColValues();
        for (int i = 0; i < names.size(); ++i) {
            partitionValues.put(names.get(i), (LiteralExpr) values.get(i));
        }
        List<ColumnRefOperator> dataColumns = new ArrayList<>(outputColumns);
        outputColumns.clear();
        int dataColumnIndex = 0;
        for (Column column : outputBaseSchema) {
            LiteralExpr partitionValue = partitionValues.get(column.getName());
            if (partitionValue == null) {
                outputColumns.add(dataColumns.get(dataColumnIndex++));
            } else {
                ScalarOperator value = partitionValue.isConstantNull()
                        ? ConstantOperator.createNull(column.getType())
                        : SqlToScalarOperatorTranslator.translate(partitionValue);
                ColumnRefOperator output = columnRefFactory.create(column.getName(), value.getType(), value.isNullable());
                outputColumns.add(output);
                projection.put(output, value);
            }
        }
        Preconditions.checkState(dataColumnIndex == dataColumns.size(), "Paimon static partition output mismatch");
        return root.withNewRoot(new LogicalProjectOperator(projection));
    }

    private static TPaimonOverwriteMode paimonOverwriteMode(InsertStmt insertStmt, PaimonTable table,
                                                          SessionVariable sessionVariable) {
        if (!insertStmt.isOverwrite()) {
            return TPaimonOverwriteMode.APPEND;
        }
        if (insertStmt.isStaticKeyPartitionInsert()) {
            return TPaimonOverwriteMode.STATIC;
        }
        return !table.isUnPartitioned() && sessionVariable.isDynamicOverwrite()
                ? TPaimonOverwriteMode.DYNAMIC : TPaimonOverwriteMode.FULL;
    }

    private OptExprBuilder fillKeyPartitionsColumn(ColumnRefFactory columnRefFactory,
                                                   InsertStmt insertStatement, List<ColumnRefOperator> outputColumns,
                                                   OptExprBuilder root) {
        Table targetTable = insertStatement.getTargetTable();
        LogicalProjectOperator projectOperator = (LogicalProjectOperator) root.getRoot().getOp();
        Map<ColumnRefOperator, ScalarOperator> columnRefMap = projectOperator.getColumnRefMap();
        List<String> partitionColNames = insertStatement.getTargetPartitionNames().getPartitionColNames();
        List<Expr> partitionColValues = insertStatement.getTargetPartitionNames().getPartitionColValues();
        List<String> tablePartitionColumnNames = targetTable.getPartitionColumnNames();

        for (int columnIdx = 0; columnIdx < outputFullSchema.size(); ++columnIdx) {
            Column column = outputFullSchema.get(columnIdx);
            String columnName = column.getName();
            if (tablePartitionColumnNames.contains(columnName)) {
                int index = partitionColNames.indexOf(columnName);
                LiteralExpr expr = (LiteralExpr) partitionColValues.get(index);
                Type type = expr.isConstantNull() ? NullType.NULL : column.getType();
                ScalarOperator scalarOperator =
                        ConstantOperator.createObject(expr.getRealObjectValue(), type);
                ColumnRefOperator col = columnRefFactory
                        .create(scalarOperator, scalarOperator.getType(), scalarOperator.isNullable());
                outputColumns.add(columnIdx, col);
                columnRefMap.put(col, scalarOperator);
            }
        }
        return root.withNewRoot(new LogicalProjectOperator(new HashMap<>(columnRefMap)));
    }

    @VisibleForTesting
    static void checkExternalWriteTypes(Table table, List<Column> columns, List<ColumnRefOperator> outputColumns) {
        Preconditions.checkState(columns.size() == outputColumns.size(),
                "columns size %s must equal outputColumns size %s", columns.size(), outputColumns.size());
        if (!table.getWriteTraits().contains(TableWriteTrait.DATA_FILE_SINK)) {
            return;
        }
        for (int i = 0; i < columns.size(); i++) {
            Type targetType = columns.get(i).getType();
            Type outputType = outputColumns.get(i).getType();
            if (targetType.isGeoType() || targetType.hasNestedGeoType()
                    || outputType.isGeoType() || outputType.hasNestedGeoType()) {
                throw new SemanticException("Cannot write native geo values to external table column '%s' " +
                        "(target type %s, output type %s). " +
                        "Use ST_AsText/ST_AsBinary to serialize geo values before writing",
                        columns.get(i).getName(), targetType.toSql(), outputType.toSql());
            }
        }
    }

    private boolean needToSkip(InsertStmt stmt, int columnIdx) {
        Table targetTable = stmt.getTargetTable();
        boolean skip = false;
        if (targetTable.isPaimonTable() && stmt.isStaticKeyPartitionInsert()) {
            return targetTable.getPartitionColumnNames().stream()
                    .anyMatch(name -> name.equalsIgnoreCase(outputBaseSchema.get(columnIdx).getName()));
        }
        if (stmt.isSpecifyKeyPartition()) {
            if (targetTable.isIcebergTable()) {
                return ((IcebergTable) targetTable).partitionColumnIndexes().contains(columnIdx);
            } else if (targetTable.isHiveTable()) {
                return columnIdx >= targetTable.getFullSchema().size() - targetTable.getPartitionColumnNames().size();
            }
        }

        return skip;
    }

    private boolean checkPartitionInsertValid(Table targetTable) {
        if (targetTable instanceof IcebergTable) {
            IcebergTable icebergTable = (IcebergTable) targetTable;
            if (icebergTable.isPartitioned()) {
                PartitionSpec partitionSpec = icebergTable.getNativeTable().spec();
                boolean isInvalid = partitionSpec.fields().stream().anyMatch(field -> !field.transform().isIdentity());
                if (isInvalid) {
                    throw new SemanticException("Static partition insert into Iceberg table %s is not supported" +
                            " because it has a non-identity partition transform", icebergTable.getName());
                }
            }
        }

        return true;
    }

    private boolean isKeyPartitionStaticInsert(InsertStmt insertStmt, QueryRelation queryRelation) {
        Table targetTable = insertStmt.getTargetTable();

        if (!targetTable.getWriteTraits().contains(TableWriteTrait.HIVE_STYLE_STATIC_PARTITION)) {
            return false;
        }

        if (targetTable.isUnPartitioned()) {
            return false;
        }

        if (insertStmt.isSpecifyKeyPartition()) {
            checkPartitionInsertValid(targetTable);
            return true;
        }

        if (!(queryRelation instanceof SelectRelation)) {
            return false;
        }

        SelectRelation selectRelation = (SelectRelation) queryRelation;
        List<SelectListItem> listItems = selectRelation.getSelectList().getItems();

        for (SelectListItem item : listItems) {
            if (item.isStar()) {
                return false;
            }
        }

        List<String> targetColumnNames;
        if (insertStmt.getTargetColumnNames() == null) {
            targetColumnNames = targetTable.getFullSchema().stream()
                    .map(Column::getName).collect(Collectors.toList());
        } else {
            targetColumnNames = Lists.newArrayList(insertStmt.getTargetColumnNames());
        }

        for (int i = 0; i < targetColumnNames.size(); i++) {
            String columnName = targetColumnNames.get(i);
            if (targetTable.getPartitionColumnNames().contains(columnName)) {
                Expr expr = listItems.get(i).getExpr();
                if (!expr.isConstant()) {
                    return false;
                }
            }
        }
        // constant partition values make a static insert only under identity transforms; otherwise the insert stays
        // dynamic, and the sink computes the transformed partition values
        return !hasNonIdentityPartitionTransform(targetTable);
    }

    private static boolean hasNonIdentityPartitionTransform(Table targetTable) {
        return targetTable instanceof IcebergTable icebergTable && icebergTable.isPartitioned() &&
                icebergTable.getNativeTable().spec().fields().stream().anyMatch(field -> !field.transform().isIdentity());
    }


}
