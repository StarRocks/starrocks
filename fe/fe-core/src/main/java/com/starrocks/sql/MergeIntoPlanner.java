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

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.Table;
import com.starrocks.connector.iceberg.IcebergMetadata;
import com.starrocks.connector.iceberg.ScalarOperatorToIcebergExpr;
import com.starrocks.planner.DescriptorTable;
import com.starrocks.planner.EnforceUniqueRowLocatorNode;
import com.starrocks.planner.HashJoinNode;
import com.starrocks.planner.IcebergRowDeltaSink;
import com.starrocks.planner.IcebergScanNode;
import com.starrocks.planner.JoinNode;
import com.starrocks.planner.NestLoopJoinNode;
import com.starrocks.planner.PlanFragment;
import com.starrocks.planner.PlanNode;
import com.starrocks.planner.PlanNodeId;
import com.starrocks.planner.ScanNode;
import com.starrocks.planner.SlotDescriptor;
import com.starrocks.planner.SlotId;
import com.starrocks.planner.TupleDescriptor;
import com.starrocks.planner.UnionNode;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.analyzer.AnalyzerUtils;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.JoinOperator;
import com.starrocks.sql.ast.MergeIntoStmt;
import com.starrocks.sql.ast.MergeWhenClause;
import com.starrocks.sql.ast.QueryRelation;
import com.starrocks.sql.ast.Relation;
import com.starrocks.sql.ast.SelectList;
import com.starrocks.sql.ast.SelectListItem;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.SubqueryRelation;
import com.starrocks.sql.ast.TableRelation;
import com.starrocks.sql.ast.expression.BinaryPredicate;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.Subquery;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.Optimizer;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.OptimizerFactory;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.base.PhysicalPropertySet;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.rule.transformation.MergeBroadcastSourceRule;
import com.starrocks.sql.optimizer.transformer.LogicalPlan;
import com.starrocks.sql.optimizer.transformer.RelationTransformer;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.sql.plan.PlanFragmentBuilder;
import com.starrocks.thrift.TIcebergWriteMode;
import com.starrocks.thrift.TResultSinkType;
import org.apache.iceberg.expressions.Expression;

import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Queue;
import java.util.Set;
import java.util.TreeSet;

public class MergeIntoPlanner {

    static final String OP_CODE_COLUMN_NAME = "op_code";

    /**
     * Append the analyzer-prepared routing Expr to the SELECT list as a sink-private
     * column. After this, the SELECT carries [_file, _pos, data_cols..., op_code] and
     * the rest of the planner (transformer, optimizer, fragment builder) handles op_code
     * exactly like any other output column. Since op_code's ColumnRefOperator is part of
     * the optimizer's required-output set, column pruning cannot remove it; the BE
     * row-delta sink later validates the trailing TINYINT slot via write_mode = ROW_DELTA_MIXED.
     */
    private static void injectOpCodeRoutingColumn(MergeIntoStmt stmt, QueryRelation query) {
        Expr routingExpr = stmt.getRoutingExpr();
        Preconditions.checkState(routingExpr != null,
                "analyzer must produce a routing expression for MERGE INTO");
        Preconditions.checkState(query instanceof SelectRelation,
                "MERGE INTO query relation must be a SelectRelation");
        SelectRelation selectRelation = (SelectRelation) query;
        SelectList selectList = selectRelation.getSelectList();
        // Runs exactly once per statement: analyze + plan are not re-run on the same
        // MergeIntoStmt (DML retries re-parse to a fresh AST, and the analyzer already
        // mutates this AST upstream), so no double-injection guard is needed here.
        selectList.addItem(new SelectListItem(routingExpr, OP_CODE_COLUMN_NAME));
        List<Expr> extendedOutput = Lists.newArrayList(selectRelation.getOutputExpression());
        extendedOutput.add(routingExpr);
        selectRelation.setOutputExpr(extendedOutput);
    }

    public ExecPlan plan(MergeIntoStmt mergeIntoStmt, ConnectContext session) {
        // The BE EnforceUniqueRowLocatorNode is pipeline-engine-only (its non-pipeline entry
        // points return NotSupported), so fail fast with a clear message instead of
        // letting the BE error out at runtime.
        if (!session.getSessionVariable().isEnablePipelineEngine()) {
            throw new SemanticException("MERGE INTO requires the pipeline engine; " +
                    "set enable_pipeline_engine=true");
        }
        QueryRelation query = mergeIntoStmt.getQueryStatement().getQueryRelation();
        // Inject the op_code routing column as a sink-private projection. The analyzer
        // hands us a routing Expr (resolved against the join scope) and a clean SELECT;
        // we add op_code here, just before transformation, so it (a) goes through the
        // standard Expr → ScalarOperator pipeline together with the data columns and
        // (b) ends up in the optimizer's required-output set so column pruning cannot
        // drop it. The user-visible columnOutputNames on the stmt remain data-only;
        // BE consumes the trailing op_code slot via ROW_DELTA_MIXED.
        injectOpCodeRoutingColumn(mergeIntoStmt, query);
        ColumnRefFactory columnRefFactory = new ColumnRefFactory();
        LogicalPlan logicalPlan = new RelationTransformer(columnRefFactory, session).transform(query);

        List<ColumnRefOperator> outputColumns = logicalPlan.getOutputColumn();
        Table targetTable = mergeIntoStmt.getTable();

        if (!(targetTable instanceof IcebergTable)) {
            throw new SemanticException("MERGE INTO is only supported for Iceberg tables");
        }

        IcebergTable icebergTable = (IcebergTable) targetTable;
        // Build the sink-tuple column-name list: analyzer-supplied user columns + the
        // trailing routing column the planner just added.
        List<String> colNames = Lists.newArrayList(mergeIntoStmt.getOutputColumnNames());
        colNames.add(OP_CODE_COLUMN_NAME);

        // The required property only serves Iceberg WRITE CLUSTERING (partitioned
        // targets shuffle by partition columns so each sink instance writes few
        // partitions); it plays no role in duplicate-match correctness. The check is a
        // LOCAL operation in the fragment of the merge join, whose distribution (see
        // validateMergeJoinKeepsTargetUnreplicated) already co-locates all matches
        // of one target row. (The 3-arg overload matches partition columns by the
        // saved output names — MERGE wraps data columns in CASE exprs, so
        // ColumnRefOperator names degrade to "case".)
        // A target with salt buckets instead shuffles by data file.
        if (IcebergPlannerUtils.hasFileShuffleKey(icebergTable, colNames)) {
            // The LEFT JOIN emits a source row no clause matches with NULL _file; without NOT MATCHED it is a no-op
            IcebergPlannerUtils.NullFileRows nullFileRows =
                    mergeIntoStmt.getWhenClauses().stream().anyMatch(clause -> !clause.isMatched())
                            ? IcebergPlannerUtils.NullFileRows.INSERT : IcebergPlannerUtils.NullFileRows.NO_OP;
            IcebergPlannerUtils.FileShufflePlan fileShuffle = IcebergPlannerUtils.prepareFileShuffle(icebergTable,
                    logicalPlan.getRootBuilder().getRoot(), outputColumns, colNames, nullFileRows, columnRefFactory,
                    query, session);
            return createMergePlan(mergeIntoStmt, session, fileShuffle.root(), columnRefFactory,
                    fileShuffle.sinkColumns(), fileShuffle.sinkColumnNames(), fileShuffle.fileShuffleColumnCount(),
                    fileShuffle.partitionSpread(), fileShuffle.requiredColumns(), icebergTable,
                    fileShuffle.requiredProperty());
        }
        PhysicalPropertySet requiredProperty =
                IcebergPlannerUtils.createShuffleProperty(icebergTable, outputColumns, colNames);

        return createMergePlan(mergeIntoStmt, session, logicalPlan.getRootBuilder().getRoot(),
                columnRefFactory, outputColumns, colNames, 0, false, new ColumnRefSet(outputColumns), icebergTable,
                requiredProperty);
    }

    private ExecPlan createMergePlan(MergeIntoStmt mergeIntoStmt, ConnectContext session,
                                     OptExpression logicalRoot, ColumnRefFactory columnRefFactory,
                                     List<ColumnRefOperator> outputColumns, List<String> colNames,
                                     int fileShuffleColumnCount, boolean partitionSpread, ColumnRefSet requiredColumns,
                                     IcebergTable icebergTable, PhysicalPropertySet requiredProperty) {
        // Before planning, so the optimizer and the fragments see spill on.
        IcebergPlannerUtils.enableConnectorSinkSpill(session);
        boolean prevIsEnableLocalShuffleAgg = session.getSessionVariable().isEnableLocalShuffleAgg();
        boolean prevSkewJoinOptimizeV1 = session.getSessionVariable().isEnableOptimizerSkewJoinOptimizeV1();
        boolean prevSkewJoinOptimizeV2 = session.getSessionVariable().isEnableOptimizerSkewJoinOptimizeV2();
        try {
            session.getSessionVariable().setEnableLocalShuffleAgg(false);
            // Disable BOTH skew-join rewrites for the MERGE plan. The broadcast rewrite (V2) replicates
            // the target side, and the query-rewrite rewrite (V1) salts skewed keys with a random value;
            // either one scatters the source rows matching one target row across drivers and breaks the
            // per-driver co-location EnforceUniqueRowLocatorNode relies on. The single-flag setters each
            // flip the other on, so disable both explicitly here.
            session.getSessionVariable().disableSkewJoinOptimize();

            // Optimize
            OptimizerContext optimizerContext = OptimizerFactory.initContext(session, columnRefFactory);
            // CboTablePruneRule could remove the inner join, and with it the duplicate-match check.
            if (mayUseInnerJoin(mergeIntoStmt) && !session.getSessionVariable().isEnableCboTablePrune()) {
                optimizerContext.getRuleSet().getTransformRules()
                        .add(new MergeBroadcastSourceRule(outputColumns.get(0)));
            }
            Optimizer optimizer = OptimizerFactory.create(optimizerContext);
            OptExpression optimizedPlan = optimizer.optimize(logicalRoot, requiredProperty, requiredColumns);

            // Build physical plan
            ExecPlan execPlan = PlanFragmentBuilder.createPhysicalPlan(optimizedPlan, session,
                    outputColumns, columnRefFactory, colNames, TResultSinkType.MYSQL_PROTOCAL, false);

            // Setup Iceberg sink and configure pipeline. plan() already rejected
            // non-pipeline sessions, so the sink always runs on the pipeline engine.
            setupIcebergMergeSink(execPlan, mergeIntoStmt, colNames, fileShuffleColumnCount, partitionSpread, icebergTable,
                    session);
            IcebergPlannerUtils.configureRowDeltaSinkPipeline(execPlan, session, true, fileShuffleColumnCount,
                    partitionSpread);

            return execPlan;
        } finally {
            session.getSessionVariable().setEnableLocalShuffleAgg(prevIsEnableLocalShuffleAgg);
            // Restore the previous skew mode; the single-flag setters flip the other off, so picking
            // by the previous mode is enough to recover the normal states (V2 default / V1 / both off).
            if (prevSkewJoinOptimizeV2) {
                session.getSessionVariable().setEnableOptimizerSkewJoinOptimizeV2(true);
            } else if (prevSkewJoinOptimizeV1) {
                session.getSessionVariable().setEnableOptimizerSkewJoinOptimizeV1(true);
            }
        }
    }

    private void setupIcebergMergeSink(ExecPlan execPlan, MergeIntoStmt mergeIntoStmt, List<String> colNames,
                                       int fileShuffleColumnCount, boolean partitionSpread, IcebergTable icebergTable,
                                       ConnectContext session) {
        DescriptorTable descriptorTable = execPlan.getDescTbl();
        TupleDescriptor rowDeltaTuple = descriptorTable.createTupleDescriptor();

        List<Expr> outputExprs = execPlan.getOutputExprs();
        Preconditions.checkArgument(colNames.size() == outputExprs.size(),
                "output column size mismatch");
        for (int index = 0; index < colNames.size(); ++index) {
            SlotDescriptor slot = descriptorTable.addSlotDescriptor(rowDeltaTuple);
            slot.setIsMaterialized(true);
            slot.setType(outputExprs.get(index).getType());
            slot.setColumn(new Column(colNames.get(index), outputExprs.get(index).getType()));
            slot.setIsNullable(outputExprs.get(index).isNullable());
        }
        rowDeltaTuple.computeMemLayout();

        descriptorTable.addReferencedTable(icebergTable);
        IcebergRowDeltaSink dataSink = new IcebergRowDeltaSink(
                icebergTable, rowDeltaTuple, session.getSessionVariable(), TIcebergWriteMode.ROW_DELTA_MIXED);
        dataSink.init();
        dataSink.setTargetBranch(mergeIntoStmt.getTargetBranch());
        dataSink.setFileShuffleColumnCount(fileShuffleColumnCount);
        dataSink.setPartitionSpread(partitionSpread);

        IcebergMetadata.IcebergSinkExtra icebergSinkExtra = new IcebergMetadata.IcebergSinkExtra();
        // The BE partitions the output by the spec of the table descriptor built now.
        icebergSinkExtra.setWriteSpecId(icebergTable.getReadSpec().specId());
        icebergSinkExtra.setOperationType(IcebergMetadata.IcebergSinkExtra.OperationType.MERGE);
        // For MERGE, the plan has source LEFT JOIN target, or target RIGHT JOIN source once
        // the optimizer swaps the sides, or target INNER JOIN source (see
        // MergeBroadcastSourceRule) — there may be multiple IcebergScanNodes (e.g.,
        // self-merge or USING another Iceberg table).
        // Keep the target scan and merge join bound together so sink validation and
        // duplicate checking never fall back to scans/joins from the source subtree.
        MergeTargetContext mergeTargetContext =
                findMergeTargetContext(execPlan, icebergTable, mayUseInnerJoin(mergeIntoStmt));
        if (mergeTargetContext != null) {
            // Reject join shapes the BE cannot execute (there is no MERGE_JOIN_NODE executor).
            validateMergeJoinIsExecutableByBackend(mergeTargetContext.mergeJoin);
        }
        Expression filterExpr = mergeTargetContext == null
                ? null
                : buildTargetIcebergFilterExpr(mergeTargetContext.targetScan);
        if (filterExpr != null) {
            icebergSinkExtra.setConflictDetectionFilter(filterExpr);
        }
        // Freeze the validation starting point at the same target scan used for the
        // conflict filter. A self-merge source may also scan the target table and
        // project _file/_pos, so table id plus usedForDelete is not enough to
        // identify the scan being modified.
        if (mergeTargetContext != null && mergeTargetContext.targetScan != null) {
            icebergSinkExtra.setBaseSnapshotId(mergeTargetContext.targetScan.getBaseSnapshotId().orElse(null));
        }
        dataSink.setSinkExtraInfo(icebergSinkExtra);

        execPlan.getFragments().get(0).setSink(dataSink);

        // Insert EnforceUniqueRowLocatorNode to check that each target row is matched at most once.
        // Key columns are _file and _pos, identified by SLOT ID — the BE resolves the
        // chunk columns through the chunk's slot-id map.
        // Elide the check when source uniqueness over the ON keys already guarantees
        // at-most-one match (see canElideEnforceUnique).
        if (!canElideEnforceUnique(mergeIntoStmt)) {
            insertEnforceUniqueRowLocatorNode(execPlan, mergeTargetContext);
        }
    }

    /**
     * MERGE requires at most one source row to match each target row. If the source
     * relation is known to be unique on key set U, and every column in U is covered
     * by an equality predicate between target and source in the ON clause, then any
     * fixed target row can match at most one source row: two matching source rows
     * would have identical U values, contradicting source uniqueness. In that case
     * the runtime EnforceUniqueRowLocatorNode is redundant and can be safely omitted.
     */
    private boolean canElideEnforceUnique(MergeIntoStmt mergeIntoStmt) {
        Set<String> sourceUniqueKeyColumns = extractSourceUniqueKeyColumns(mergeIntoStmt.getSourceRelation());
        if (sourceUniqueKeyColumns.isEmpty()) {
            return false;
        }

        Set<String> sourceJoinKeyColumns = collectSourceJoinKeyColumns(mergeIntoStmt);
        return sourceJoinKeyColumns.containsAll(sourceUniqueKeyColumns);
    }

    private static Set<String> extractSourceUniqueKeyColumns(Relation sourceRelation) {
        SelectRelation selectRelation = unwrapSelectRelation(sourceRelation);
        if (selectRelation == null) {
            return newCaseInsensitiveSet();
        }

        if (selectRelation.isDistinct()) {
            return collectUnambiguousOutputNames(selectRelation.getColumnOutputNames());
        }

        List<Expr> groupBy = selectRelation.getGroupBy();
        if (groupBy == null || groupBy.isEmpty()
                || (selectRelation.getGroupingSetsList() != null && !selectRelation.getGroupingSetsList().isEmpty())
                || (selectRelation.getGroupingFunctionCallExprs() != null
                && !selectRelation.getGroupingFunctionCallExprs().isEmpty())) {
            return newCaseInsensitiveSet();
        }

        Set<String> uniqueKeyColumns = newCaseInsensitiveSet();
        List<Expr> outputExprs = selectRelation.getOutputExpression();
        List<String> outputNames = selectRelation.getColumnOutputNames();
        for (Expr groupByExpr : groupBy) {
            String outputName = findOutputNameForExpression(groupByExpr, outputExprs, outputNames);
            if (outputName == null || !uniqueKeyColumns.add(outputName)) {
                return newCaseInsensitiveSet();
            }
        }
        return uniqueKeyColumns;
    }

    private static SelectRelation unwrapSelectRelation(Relation relation) {
        if (relation instanceof SubqueryRelation subqueryRelation) {
            QueryRelation queryRelation = subqueryRelation.getQueryStatement().getQueryRelation();
            return queryRelation instanceof SelectRelation selectRelation ? selectRelation : null;
        }
        return relation instanceof SelectRelation selectRelation ? selectRelation : null;
    }

    private static Set<String> collectUnambiguousOutputNames(List<String> outputNames) {
        Set<String> uniqueNames = newCaseInsensitiveSet();
        if (outputNames == null || outputNames.isEmpty()) {
            return uniqueNames;
        }
        for (String outputName : outputNames) {
            if (outputName == null || !uniqueNames.add(outputName)) {
                return newCaseInsensitiveSet();
            }
        }
        return uniqueNames;
    }

    private static String findOutputNameForExpression(Expr expr, List<Expr> outputExprs, List<String> outputNames) {
        if (outputExprs == null || outputNames == null || outputExprs.size() != outputNames.size()) {
            return null;
        }

        // Relate a GROUP BY key to an output column only when it is a plain SlotRef, matched by column
        // name (aggregation may reassign slot ids). A non-SlotRef key (e.g. GROUP BY f(x)) is not
        // matched: a toSql() string compare can collide for distinct exprs and wrongly elide the check.
        // Returning null just keeps EnforceUnique (conservative and always safe).
        if (!(expr instanceof SlotRef groupBySlot) || groupBySlot.getColumnName() == null) {
            return null;
        }
        for (int i = 0; i < outputExprs.size(); i++) {
            if (outputExprs.get(i) instanceof SlotRef outputSlot
                    && groupBySlot.getColumnName().equalsIgnoreCase(outputSlot.getColumnName())) {
                return outputNames.get(i);
            }
        }
        return null;
    }

    private static Set<String> collectSourceJoinKeyColumns(MergeIntoStmt mergeIntoStmt) {
        Set<String> sourceJoinKeyColumns = newCaseInsensitiveSet();
        String sourceName = resolveSourceName(mergeIntoStmt.getSourceRelation(), mergeIntoStmt.getSourceAlias());
        String targetName = mergeIntoStmt.getTargetAlias() == null
                ? mergeIntoStmt.getTable().getName()
                : mergeIntoStmt.getTargetAlias();
        if (sourceName == null || targetName == null) {
            return sourceJoinKeyColumns;
        }
        // If source and target share one identifier (e.g. a USING subquery aliased to the target's
        // bare name), isSlotFromRelation cannot tell their slots apart, so a target-only ON key
        // (target.k = target.k) would be miscounted as covering the source key and wrongly elide the
        // check. Credit nothing and keep the runtime EnforceUnique check.
        if (sourceName.equalsIgnoreCase(targetName)) {
            return sourceJoinKeyColumns;
        }

        for (Expr conjunct : AnalyzerUtils.extractConjuncts(mergeIntoStmt.getMergeCondition())) {
            if (!(conjunct instanceof BinaryPredicate binaryPredicate)
                    || binaryPredicate.getOp() != BinaryType.EQ) {
                continue;
            }

            Expr left = binaryPredicate.getChild(0);
            Expr right = binaryPredicate.getChild(1);
            if (left instanceof SlotRef leftSlot && right instanceof SlotRef rightSlot) {
                addSourceJoinKeyColumn(sourceJoinKeyColumns, leftSlot, rightSlot, sourceName, targetName);
                addSourceJoinKeyColumn(sourceJoinKeyColumns, rightSlot, leftSlot, sourceName, targetName);
            }
        }
        return sourceJoinKeyColumns;
    }

    private static void addSourceJoinKeyColumn(Set<String> sourceJoinKeyColumns, SlotRef sourceSlot,
                                               SlotRef targetSlot, String sourceName, String targetName) {
        if (!isSlotFromRelation(sourceSlot, sourceName) || !isSlotFromRelation(targetSlot, targetName)
                || sourceSlot.getColumnName() == null) {
            return;
        }
        // Cover this ON key only when both sides are type-equivalent. The AST keeps bare SlotRefs
        // across an implicit cast (added later on the ScalarOperator), so a VARCHAR-vs-INT key still
        // reads as SlotRef = SlotRef here; that coercion is non-injective (distinct '1','01' match one
        // target row), so source uniqueness over the raw column does not imply an at-most-one match.
        if (sourceSlot.getType() == null || targetSlot.getType() == null
                || !sourceSlot.getType().matchesType(targetSlot.getType())) {
            return;
        }
        sourceJoinKeyColumns.add(sourceSlot.getColumnName());
    }

    private static String resolveSourceName(Relation sourceRelation, String sourceAlias) {
        if (sourceAlias != null) {
            return sourceAlias;
        }
        if (sourceRelation.getResolveTableName() != null) {
            return sourceRelation.getResolveTableName().getTbl();
        }
        if (sourceRelation instanceof TableRelation tableRelation) {
            return tableRelation.getName().getTbl();
        }
        return null;
    }

    private static boolean isSlotFromRelation(SlotRef slotRef, String relationName) {
        return slotRef.getTblName() != null
                && slotRef.getTblName().getTbl() != null
                && slotRef.getTblName().getTbl().equalsIgnoreCase(relationName);
    }

    private static Set<String> newCaseInsensitiveSet() {
        return new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
    }

    /**
     * Place the duplicate-match check DIRECTLY ABOVE the merge join, in the join's
     * fragment, before any write-distribution exchange. Correctness of the local
     * per-driver check rests on the join, not on the sink distribution:
     * <ul>
     *   <li>cross-BE: the join is a shuffle join (hint set by MergeIntoAnalyzer,
     *       validated below), so each target row is owned by exactly one instance and
     *       all source rows matching it meet there, or it broadcasts the source, so each
     *       target row is probed by the one instance that scans it;</li>
     *   <li>within a BE: with the target on the build side, the hash join's probe side
     *       is locally shuffled by join key across drivers, so all matches of one target
     *       row land on one driver; with the target on the probe side, all matches of one
     *       target row are produced while probing that row, on one driver.</li>
     * </ul>
     * The MERGE join disables post-join passthrough so this local key distribution is
     * still intact when rows reach the check.
     * Everything above the check (e.g. the partition-column shuffle for partitioned
     * targets) is free to redistribute rows arbitrarily.
     */
    private void insertEnforceUniqueRowLocatorNode(ExecPlan execPlan, MergeTargetContext mergeTargetContext) {
        if (mergeTargetContext == null) {
            // Row-locator outputs are NULL projections because the target side of
            // the MERGE join was eliminated (for example, an empty source or a
            // constant-false ON predicate). With no matched target rows, the
            // duplicate-match check is unnecessary. Do not fall back to joins inside
            // the USING subquery.
            return;
        }
        JoinNode joinNode = mergeTargetContext.mergeJoin;
        validateMergeJoinKeepsTargetUnreplicated(joinNode, mergeTargetContext.targetChildIndex);
        // Keep the join's local key distribution intact for the duplicate check.
        // This gate only suppresses the post-join passthrough exchange; the join
        // input-side local shuffle is still controlled by the BE hash-join builder.
        joinNode.setCanLocalShuffle(false);

        PlanFragment joinFragment = joinNode.getFragment();
        PlanNode currentRoot = joinFragment.getPlanRoot();
        PlanNodeId nodeId = execPlan.getNextNodeId();
        EnforceUniqueRowLocatorNode enforceNode = new EnforceUniqueRowLocatorNode(
                nodeId, currentRoot, Arrays.asList(
                        mergeTargetContext.rowLocatorSlotIds.fileSlotId.asInt(),
                        mergeTargetContext.rowLocatorSlotIds.posSlotId.asInt()));
        joinFragment.setPlanRoot(enforceNode);
    }

    /**
     * Locate the physical MERGE join from the row-locator slots. The analyzer emits
     * source LEFT JOIN target and the optimizer may swap it to target RIGHT JOIN source,
     * so the MERGE target lives on the side the outer join does not preserve: child 1 of
     * a LEFT JOIN, child 0 of a RIGHT JOIN. If mayUseInnerJoin, it can also be child 0 of an
     * INNER JOIN. Follow the row-locator slots down from the
     * sink: joins planned above the MERGE join for subqueries in WHEN, SET or INSERT
     * VALUES pass them up from the side that holds the MERGE join, and the MERGE join is
     * the last join of its shape on the way to the target scan. Source
     * subqueries and clause subqueries can contain their own joins and can even scan the
     * target table, a source even with _file/_pos projected; their scans never produce
     * the target row-locator slots, so their joins cannot be mistaken for the MERGE join.
     */
    private static MergeTargetContext findMergeTargetContext(ExecPlan execPlan, IcebergTable targetTable,
                                                             boolean mayUseInnerJoin) {
        RowLocatorSlotIds rowLocatorSlotIds = tryExtractRowLocatorSlotIds(execPlan);
        if (rowLocatorSlotIds == null) {
            return null;
        }

        DescriptorTable descTbl = execPlan.getDescTbl();
        PlanNode node = execPlan.getFragments().get(0).getPlanRoot();
        JoinNode mergeJoin = null;
        int targetChildIndex = -1;
        PlanNode rowLocatorChild;
        while ((rowLocatorChild = findRowLocatorChild(node, rowLocatorSlotIds, descTbl)) != null) {
            // MergeIntoAnalyzer constructs source LEFT JOIN target, and the optimizer
            // may only swap its sides or apply MergeBroadcastSourceRule. If that contract
            // changes, this MERGE-join locator must be updated too.
            int childIndex = node.getChildren().indexOf(rowLocatorChild);
            if (node instanceof JoinNode joinNode
                    && isMergeJoin(joinNode.getJoinOp(), childIndex, mayUseInnerJoin)) {
                mergeJoin = joinNode;
                targetChildIndex = childIndex;
            }
            node = rowLocatorChild;
        }
        if (mergeJoin != null) {
            // Bind the check to the target side rather than to a global scan list,
            // where source self-scans are indistinguishable.
            IcebergScanNode targetScan = findTargetScan(mergeJoin.getChild(targetChildIndex), targetTable);
            if (targetScan == null) {
                // Defensive invariant, not a user error: the target side emits the
                // target row-locator slots, so a target scan must exist below the join
                // (findTargetScan walks through exchanges to reach a shuffled-away scan).
                // Not finding it means an inconsistent physical plan; fail loud rather
                // than commit a row delta without a frozen base snapshot.
                throw new IllegalStateException("MERGE INTO physical plan emits target "
                        + "row-locator slots but the target scan could not be located");
            }
            return new MergeTargetContext(mergeJoin, targetChildIndex, targetScan, rowLocatorSlotIds);
        }
        // node produces the row-locator slots itself.
        if (node instanceof ScanNode || node instanceof UnionNode) {
            // The slots come from the target scan, or from the UNION an equality-delete read of
            // the target is planned as, without passing the target side of a MERGE join, so the
            // duplicate-match check cannot be bound to a join. Fail loud rather than commit a
            // row delta without the check.
            throw new IllegalStateException("MERGE INTO physical plan reads the target row-locator "
                    + "slots without a MERGE join to bind the duplicate-match check to");
        }
        // The optimizer eliminated the target side of the MERGE join (for example, an empty
        // source or a constant-false ON predicate): the slots are NULL projections, so no
        // target row is matched.
        return null;
    }

    // Whether a join that takes the target row-locator slots from this child has the shape of the MERGE join.
    private static boolean isMergeJoin(JoinOperator joinOp, int targetChildIndex, boolean mayUseInnerJoin) {
        if (targetChildIndex == 1) {
            return joinOp.isAnyLeftOuterJoin();
        }
        return joinOp.isRightOuterJoin() || (mayUseInnerJoin && joinOp.isInnerJoin());
    }

    // Whether the MERGE join may drop the source rows without a match. WHEN NOT MATCHED needs them, and so do window
    // functions in the clauses, which are computed over the output of the MERGE join. A subquery in ON becomes a join
    // between the MERGE join and the target scan, which could not be told from an inner MERGE join.
    private static boolean mayUseInnerJoin(MergeIntoStmt stmt) {
        SelectRelation mergeQuery = (SelectRelation) stmt.getQueryStatement().getQueryRelation();
        return stmt.getWhenClauses().stream().allMatch(MergeWhenClause::isMatched)
                && mergeQuery.getOutputAnalytic().isEmpty()
                && !stmt.getMergeCondition().contains(Subquery.class);
    }

    private static boolean producesRowLocatorSlots(PlanNode root, RowLocatorSlotIds rowLocatorSlotIds,
                                                   DescriptorTable descTbl) {
        var slotIds = root.getSlotIds(descTbl);
        return slotIds.contains(rowLocatorSlotIds.fileSlotId.asInt())
                && slotIds.contains(rowLocatorSlotIds.posSlotId.asInt());
    }

    // The child of node that passes the row-locator slots up to it; null when node produces them itself.
    private static PlanNode findRowLocatorChild(PlanNode node, RowLocatorSlotIds rowLocatorSlotIds,
                                                DescriptorTable descTbl) {
        for (PlanNode child : node.getChildren()) {
            if (producesRowLocatorSlots(child, rowLocatorSlotIds, descTbl)) {
                return child;
            }
        }
        return null;
    }

    private static IcebergScanNode findTargetScan(PlanNode root, IcebergTable targetTable) {
        Queue<PlanNode> queue = new ArrayDeque<>();
        queue.add(root);
        while (!queue.isEmpty()) {
            PlanNode node = queue.poll();
            if (node instanceof IcebergScanNode scanNode
                    && isTargetScan(scanNode, targetTable)) {
                return scanNode;
            }
            queue.addAll(node.getChildren());
        }
        return null;
    }

    private static boolean isTargetScan(IcebergScanNode scanNode, IcebergTable targetTable) {
        // The row-locator SlotRefs can be carried by Exchange/Project nodes above the scan,
        // and IcebergScanNode may not be marked usedForDelete at this point. External
        // Iceberg tables can be represented by different FE table objects, so compare
        // their catalog/db/table identity instead of the transient Table id.
        return scanNode.getIcebergTable().equals(targetTable);
    }

    /**
     * Fail-loud guard: the local per-driver duplicate-match check is sound only when
     * no target row can be matched by two source rows that end up on different drivers.
     * Three plan shapes satisfy that:
     * <ul>
     *   <li>a shuffle/bucket/colocate hash join — the join key owns each target row
     *       on exactly one instance AND all source rows matching one target row land on
     *       one driver there, whichever side the target is on (see
     *       insertEnforceUniqueRowLocatorNode; the analyzer's shuffle hint pins this);</li>
     *   <li>an inner hash join with the target as the left child, which a hash join never
     *       replicates — each target row finds all its matches in the one driver that
     *       probes it, also when the source is broadcast;</li>
     *   <li>a nestloop join whose source side is a constant relation yielding
     *       AT MOST ONE ROW (no scans, cardinality &le; 1): one source row cannot
     *       match any target row twice, so no duplicate is possible regardless of how
     *       the broadcast target is replicated across drivers. This shape appears when
     *       constant folding rewrites the ON equality against a single-row literal
     *       source (e.g. {@code USING (SELECT 1 AS id) s ON t.id = s.id} becomes a
     *       pushed-down {@code t.id = 1}).</li>
     * </ul>
     * A nestloop probing a MULTI-row source is rejected: with no source-target
     * equality the broadcast target is replicated and the multi-row probe is split
     * across drivers under pipeline_dop &gt; 1, so two source rows matching the same
     * target row would hit different per-driver seen-sets and the duplicate would be
     * missed silently. Cardinality is only trusted for no-scan (constant) sources,
     * where it is exact; a scanned source is always rejected.
     */
    private static void validateMergeJoinKeepsTargetUnreplicated(PlanNode joinNode, int targetChildIndex) {
        // Reject join shapes the BE cannot execute (also enforced unconditionally in
        // setupIcebergMergeSink; redundant here but keeps this method self-contained).
        validateMergeJoinIsExecutableByBackend(joinNode);
        if (joinNode instanceof HashJoinNode) {
            JoinNode.DistributionMode mode = ((HashJoinNode) joinNode).getDistrMode();
            boolean innerJoinProbedByTarget =
                    ((HashJoinNode) joinNode).getJoinOp().isInnerJoin() && targetChildIndex == 0;
            Preconditions.checkState(innerJoinProbedByTarget
                            || mode == JoinNode.DistributionMode.PARTITIONED
                            || mode == JoinNode.DistributionMode.SHUFFLE_HASH_BUCKET
                            || mode == JoinNode.DistributionMode.COLOCATE,
                    "MERGE join must not broadcast/replicate the target side (shuffle hint should have "
                            + "prevented this), got distribution mode %s", mode);
            return;
        }
        // NestLoopJoinNode: executability is already validated above. A constant single-row source
        // (no scans, cardinality <= 1) cannot match any target row twice, so the per-driver dedup
        // stays sound even though the broadcast target is replicated. A multi-row probe is rejected.
        PlanNode source = joinNode.getChild(1 - targetChildIndex);
        long sourceCardinality = source.getCardinality();
        if (!subtreeHasScanNode(source) && sourceCardinality >= 0 && sourceCardinality <= 1) {
            return;
        }
        throw new SemanticException(
                "MERGE INTO requires the target-source join to run as a hash join (built from an "
                        + "equality predicate in the ON clause); got an unsupported join shape: "
                        + joinNode.getClass().getSimpleName());
    }

    /**
     * Reject join shapes the BE cannot execute. {@code exec_factory.cpp} builds an operator only for
     * HASH_JOIN_NODE and CROSS_JOIN_NODE/NESTLOOP_JOIN_NODE — there is no MERGE_JOIN_NODE executor, so a
     * sort-merge join (e.g. {@code join_implementation_mode=merge}) must fail fast at the FE. This is a
     * backend-capability invariant independent of the duplicate check, so it holds even when elided.
     */
    private static void validateMergeJoinIsExecutableByBackend(PlanNode joinNode) {
        if (!(joinNode instanceof HashJoinNode) && !(joinNode instanceof NestLoopJoinNode)) {
            throw new SemanticException(
                    "MERGE INTO requires the target-source join to run as a hash join (built from an "
                            + "equality predicate in the ON clause); got an unsupported join shape: "
                            + joinNode.getClass().getSimpleName());
        }
    }

    private static boolean subtreeHasScanNode(PlanNode root) {
        Queue<PlanNode> queue = new ArrayDeque<>();
        queue.add(root);
        while (!queue.isEmpty()) {
            PlanNode node = queue.poll();
            if (node instanceof ScanNode) {
                return true;
            }
            queue.addAll(node.getChildren());
        }
        return false;
    }

    /**
     * Extract the target row-locator slots from the MERGE output. MergeIntoAnalyzer
     * emits _file at output-position 0 and _pos at position 1. When the optimizer
     * eliminates the target side, these outputs can become NULL projections that
     * still use slot refs, in which case there is no target row to check.
     */
    private static RowLocatorSlotIds tryExtractRowLocatorSlotIds(ExecPlan execPlan) {
        List<Expr> outputExprs = execPlan.getOutputExprs();
        if (outputExprs == null || outputExprs.size() < 2) {
            return null;
        }
        SlotId fileSlotId = IcebergPlannerUtils.tryExtractSlotId(outputExprs.get(0));
        SlotId posSlotId = IcebergPlannerUtils.tryExtractSlotId(outputExprs.get(1));
        if (fileSlotId == null || posSlotId == null) {
            return null;
        }
        return new RowLocatorSlotIds(fileSlotId, posSlotId);
    }

    /**
     * Build conflict detection filter from the scan proven to be the MERGE target
     * side. Do not search the global scan list here: source scans may share the same
     * table id and usedForDelete flag in metadata self-merges.
     */
    private static Expression buildTargetIcebergFilterExpr(IcebergScanNode targetScan) {
        if (targetScan == null) {
            return null;
        }

        var predicate = targetScan.getIcebergJobPlanningPredicate();
        var nativeSchema = targetScan.getIcebergTable().getNativeTable().schema();
        if (predicate == null || nativeSchema == null) {
            return null;
        }
        var icebergContext = new ScalarOperatorToIcebergExpr.IcebergContext(nativeSchema.asStruct());
        return new ScalarOperatorToIcebergExpr()
                .convert(Collections.singletonList(predicate), icebergContext);
    }

    private static class MergeTargetContext {
        private final JoinNode mergeJoin;
        // Child index of the target side of mergeJoin: 1 for source LEFT JOIN target, 0 for target RIGHT JOIN source.
        private final int targetChildIndex;
        private final IcebergScanNode targetScan;
        private final RowLocatorSlotIds rowLocatorSlotIds;

        private MergeTargetContext(JoinNode mergeJoin, int targetChildIndex, IcebergScanNode targetScan,
                                   RowLocatorSlotIds rowLocatorSlotIds) {
            this.mergeJoin = mergeJoin;
            this.targetChildIndex = targetChildIndex;
            this.targetScan = targetScan;
            this.rowLocatorSlotIds = rowLocatorSlotIds;
        }
    }

    private static class RowLocatorSlotIds {
        private final SlotId fileSlotId;
        private final SlotId posSlotId;

        private RowLocatorSlotIds(SlotId fileSlotId, SlotId posSlotId) {
            this.fileSlotId = fileSlotId;
            this.posSlotId = posSlotId;
        }
    }

}
