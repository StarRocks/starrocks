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
import com.starrocks.catalog.Database;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PaimonTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.catalog.system.SystemTable;
import com.starrocks.common.Pair;
import com.starrocks.common.StarRocksException;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.iceberg.IcebergMetadata;
import com.starrocks.connector.paimon.PaimonSinkExtra;
import com.starrocks.connector.paimon.PaimonUtils;
import com.starrocks.planner.DataSink;
import com.starrocks.planner.DescriptorTable;
import com.starrocks.planner.IcebergRowDeltaSink;
import com.starrocks.planner.OlapTableSink;
import com.starrocks.planner.PaimonTableSink;
import com.starrocks.planner.PlanFragment;
import com.starrocks.planner.SchemaTableSink;
import com.starrocks.planner.SlotDescriptor;
import com.starrocks.planner.TupleDescriptor;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.QueryRelation;
import com.starrocks.sql.ast.TableRef;
import com.starrocks.sql.ast.UpdateStmt;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.common.ErrorType;
import com.starrocks.sql.common.MetaUtils;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.common.TypeManager;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.Optimizer;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.OptimizerFactory;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.base.ConnectorSinkShuffleSpec;
import com.starrocks.sql.optimizer.base.PhysicalPropertySet;
import com.starrocks.sql.optimizer.operator.logical.LogicalProjectOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.ScalarOperatorRewriter;
import com.starrocks.sql.optimizer.rewrite.scalar.FoldConstantsRule;
import com.starrocks.sql.optimizer.rewrite.scalar.ScalarOperatorRewriteRule;
import com.starrocks.sql.optimizer.statistics.ColumnDict;
import com.starrocks.sql.optimizer.statistics.IDictManager;
import com.starrocks.sql.optimizer.transformer.LogicalPlan;
import com.starrocks.sql.optimizer.transformer.OptExprBuilder;
import com.starrocks.sql.optimizer.transformer.RelationTransformer;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.sql.plan.PlanFragmentBuilder;
import com.starrocks.thrift.TIcebergWriteMode;
import com.starrocks.thrift.TPaimonDmlType;
import com.starrocks.thrift.TPaimonOverwriteMode;
import com.starrocks.thrift.TPartialUpdateMode;
import com.starrocks.thrift.TResultSinkType;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;

public class UpdatePlanner {

    public ExecPlan plan(UpdateStmt updateStmt, ConnectContext session) {
        QueryRelation query = updateStmt.getQueryStatement().getQueryRelation();
        List<String> colNames = query.getColumnOutputNames();
        ColumnRefFactory columnRefFactory = new ColumnRefFactory();
        LogicalPlan logicalPlan = new RelationTransformer(columnRefFactory, session).transform(query);

        List<ColumnRefOperator> outputColumns = logicalPlan.getOutputColumn();
        Table targetTable = updateStmt.getTable();

        // Determine required physical property and prepare the optimizer root
        OptExprBuilder optExprBuilder = logicalPlan.getRootBuilder();
        PhysicalPropertySet requiredProperty;

        if (targetTable instanceof IcebergTable icebergTable) {
            requiredProperty = IcebergPlannerUtils.createShuffleProperty(icebergTable, outputColumns);
        } else if (targetTable instanceof PaimonTable paimonTable) {
            PaimonUtils.validateWriteTarget(paimonTable);
            requiredProperty = new PhysicalPropertySet();
        } else {
            // OLAP/System: cast output column types to target schema types
            optExprBuilder = castOutputColumnsTypeToTargetColumns(columnRefFactory, targetTable,
                    colNames, outputColumns, optExprBuilder);
            requiredProperty = new PhysicalPropertySet();
        }

        return createUpdatePlan(updateStmt, session, optExprBuilder.getRoot(), columnRefFactory,
                outputColumns, colNames, targetTable, requiredProperty);
    }

    /**
     * Shared planning core: pipeline guard → optimize → build physical plan → setup sink.
     */
    private ExecPlan createUpdatePlan(UpdateStmt updateStmt, ConnectContext session,
                                      OptExpression logicalRoot, ColumnRefFactory columnRefFactory,
                                      List<ColumnRefOperator> outputColumns, List<String> colNames,
                                      Table targetTable, PhysicalPropertySet requiredProperty) {
        boolean isEnablePipeline = session.getSessionVariable().isEnablePipelineEngine();
        boolean canUsePipeline = isEnablePipeline && DataSink.canTableSinkUsePipeline(targetTable);
        if (targetTable instanceof PaimonTable && !canUsePipeline) {
            throw new SemanticException("Paimon writes require the pipeline engine");
        }
        boolean forceDisablePipeline = isEnablePipeline && !canUsePipeline;
        if (targetTable instanceof IcebergTable && canUsePipeline) {
            // Before planning, so the optimizer and the fragments see spill on.
            IcebergPlannerUtils.enableConnectorSinkSpill(session);
        }
        boolean prevIsEnableLocalShuffleAgg = session.getSessionVariable().isEnableLocalShuffleAgg();
        try {
            if (forceDisablePipeline) {
                session.getSessionVariable().setEnablePipelineEngine(false);
            }
            session.getSessionVariable().setEnableLocalShuffleAgg(false);

            // Optimize
            OptimizerContext optimizerContext = OptimizerFactory.initContext(session, columnRefFactory);
            if (targetTable instanceof OlapTable) {
                optimizerContext.setUpdateTableId(targetTable.getId());
            }
            Optimizer optimizer = OptimizerFactory.create(optimizerContext);
            OptExpression optimizedPlan = optimizer.optimize(
                    logicalRoot, requiredProperty, new ColumnRefSet(outputColumns));

            // Build physical plan
            ExecPlan execPlan = PlanFragmentBuilder.createPhysicalPlan(optimizedPlan, session,
                    outputColumns, columnRefFactory, colNames, TResultSinkType.MYSQL_PROTOCAL, false);

            // Setup sink and configure pipeline based on table type
            if (targetTable instanceof IcebergTable icebergTable) {
                setupIcebergRowDeltaSink(execPlan, colNames, icebergTable, updateStmt.getTargetBranch(), session);
                IcebergPlannerUtils.configureIcebergSinkPipeline(execPlan, session, canUsePipeline);
            } else if (targetTable instanceof PaimonTable paimonTable) {
                setupPaimonUpdateSink(execPlan, paimonTable, session);
                configurePaimonTableSinkPipeline(execPlan, session, canUsePipeline);
            } else if (targetTable instanceof OlapTable) {
                setupOlapTableSink(execPlan, updateStmt, session, targetTable, canUsePipeline, colNames);
            } else if (targetTable instanceof SystemTable) {
                DataSink dataSink = new SchemaTableSink((SystemTable) targetTable,
                        ConnectContext.get().getCurrentComputeResource());
                execPlan.getFragments().get(0).setSink(dataSink);
                configureSinkPipelineDop(execPlan, session, canUsePipeline, false);
            } else {
                throw new SemanticException("Unsupported table type: " + targetTable.getClass().getName());
            }
            return execPlan;
        } finally {
            session.getSessionVariable().setEnableLocalShuffleAgg(prevIsEnableLocalShuffleAgg);
            if (forceDisablePipeline) {
                session.getSessionVariable().setEnablePipelineEngine(true);
            }
        }
    }

    // |colNames| are the columns the query of |updateStmt| outputs, in base schema order.
    private void setupOlapTableSink(ExecPlan execPlan, UpdateStmt updateStmt,
                                     ConnectContext session, Table targetTable,
                                     boolean canUsePipeline, List<String> colNames) {
        DescriptorTable descriptorTable = execPlan.getDescTbl();
        TupleDescriptor olapTuple = descriptorTable.createTupleDescriptor();
        long tableId = targetTable.getId();
        OlapTable olapTable = (OlapTable) targetTable;

        List<Pair<Integer, ColumnDict>> globalDicts = Lists.newArrayList();
        // UpdateAnalyzer builds the output expressions from baseSchema. Only a real schema change
        // needs fullSchema so concurrent writes can target its shadow indexes. Online OPTIMIZE can
        // leave duplicate generated-column entries in fullSchema, including entries without the
        // shadow-name prefix, so filtering by Column.isShadowColumn() is not sufficient here.
        List<Column> outputSchema = olapTable.getState() == OlapTable.OlapTableState.SCHEMA_CHANGE
                ? targetTable.getFullSchema()
                : targetTable.getBaseSchema();
        boolean autoModeWithWhere = updateStmt.getWherePredicate() != null
                && session.getSessionVariable().getPartialUpdateMode().equalsIgnoreCase("auto");
        // The row mode partial update of an auto-mode UPDATE with a WHERE clause writes the columns that
        // UpdateAnalyzer#columnsWrittenByRow chose, which are the columns its query outputs. Other partial updates
        // write the keys, the set columns and the generated columns.
        Set<String> rowModeColumns = null;
        if (updateStmt.usePartialUpdate() && autoModeWithWhere) {
            // UpdateAnalyzer chose them for a NORMAL table. Planning off a copy that StatementPlanner took after it
            // released the lock and took it again can find a schema change started in between, whose shadow indexes
            // the analyzed query does not write: fail the statement, to be analyzed again, which writes whole rows.
            if (olapTable.getState() != OlapTable.OlapTableState.NORMAL) {
                throw new StarRocksPlannerException(String.format("Table %s went into state %s while the UPDATE was "
                        + "being planned, please retry", olapTable.getName(), olapTable.getState()),
                        ErrorType.INTERNAL_ERROR);
            }
            rowModeColumns = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
            rowModeColumns.addAll(colNames);
        }
        for (Column column : outputSchema) {
            if (updateStmt.usePartialUpdate()) {
                boolean written = rowModeColumns != null
                        ? rowModeColumns.contains(column.getName())
                        : column.isGeneratedColumn() || updateStmt.isAssignmentColumn(column.getName())
                                || column.isKey();
                if (!written) {
                    continue;
                }
            }
            SlotDescriptor slotDescriptor = descriptorTable.addSlotDescriptor(olapTuple);
            slotDescriptor.setIsMaterialized(true);
            slotDescriptor.setType(column.getType());
            slotDescriptor.setColumn(column);
            slotDescriptor.setIsNullable(column.isAllowNull());
            if (column.getType().isVarchar() &&
                    IDictManager.getInstance().hasGlobalDict(tableId, column.getColumnId())) {
                Optional<ColumnDict> dict = IDictManager.getInstance().getGlobalDict(tableId, column.getColumnId());
                dict.ifPresent(
                        columnDict -> globalDicts.add(new Pair<>(slotDescriptor.getId().asInt(), columnDict)));
            }
        }
        olapTuple.computeMemLayout();

        List<Long> partitionIds = Lists.newArrayList();
        for (Partition partition : olapTable.getPartitions()) {
            partitionIds.add(partition.getId());
        }
        DataSink dataSink = new OlapTableSink(olapTable, olapTuple, partitionIds, olapTable.writeQuorum(),
                olapTable.enableReplicatedStorage(), false,
                olapTable.supportedAutomaticPartition(), session.getCurrentComputeResource());
        if (updateStmt.usePartialUpdate()) {
            // Row mode for an auto-mode UPDATE with a WHERE clause, which UpdateAnalyzer makes a partial update only
            // where a row mode partial update fits (UpdateAnalyzer#columnsWrittenByRow), and for a range-distributed
            // primary-key table whose ORDER BY differs from its primary key: its column-mode DCG would be dropped by
            // the UNSHARE rewrite a split drags behind it, so OlapTableSink refuses that mode. Refusing here instead
            // would leave an auto-mode UPDATE without a WHERE clause no way to run at all -- dropping partial update
            // is what makes a WHERE mandatory. Row mode rewrites whole rows, survives the split, and needs no WHERE.
            TPartialUpdateMode mode = autoModeWithWhere
                    || MetaUtils.hasSeparateSortKey(olapTable, olapTable.getBaseIndexMetaId())
                    ? TPartialUpdateMode.ROW_MODE
                    : TPartialUpdateMode.COLUMN_UPDATE_MODE;
            ((OlapTableSink) dataSink).setPartialUpdateMode(mode);
        }
        if (session.getTxnId() != 0) {
            ((OlapTableSink) dataSink).setIsMultiStatementsTxn(true);
        }

        execPlan.getFragments().get(0).setSink(dataSink);
        execPlan.getFragments().get(0).setLoadGlobalDicts(globalDicts);

        // if sink is OlapTableSink Assigned to Be execute this sql [cn execute OlapTableSink will crash]
        session.getSessionVariable().setPreferComputeNode(false);
        session.getSessionVariable().setUseComputeNodes(0);
        OlapTableSink olapTableSink = (OlapTableSink) dataSink;
        TableRef tableRef = updateStmt.getTableRef();
        TableName catalogDbTable = TableName.fromTableRef(tableRef);
        Database db = GlobalStateMgr.getCurrentState().getMetadataMgr().getDb(session, catalogDbTable.getCatalog(),
                catalogDbTable.getDb());
        try {
            olapTableSink.init(session.getExecutionId(), updateStmt.getTxnId(), db.getId(), session.getExecTimeout());
            olapTableSink.setEstimatedWriteBytes(DmlWriteEstimates.fromExecPlan(execPlan));
            olapTableSink.complete();
        } catch (StarRocksException e) {
            throw new SemanticException(e.getMessage());
        }

        configureSinkPipelineDop(execPlan, session, canUsePipeline, true);
    }

    private void setupIcebergRowDeltaSink(ExecPlan execPlan, List<String> colNames,
                                          IcebergTable icebergTable, String targetBranch, ConnectContext session) {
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
                icebergTable, rowDeltaTuple, session.getSessionVariable(), TIcebergWriteMode.ROW_DELTA_UPDATE);
        dataSink.init();
        dataSink.setTargetBranch(targetBranch);

        IcebergMetadata.IcebergSinkExtra icebergSinkExtra = new IcebergMetadata.IcebergSinkExtra();
        // The BE partitions the output by the spec of the table descriptor built now.
        icebergSinkExtra.setWriteSpecId(icebergTable.getReadSpec().specId());
        org.apache.iceberg.expressions.Expression filterExpr =
                IcebergPlannerUtils.buildIcebergFilterExpr(execPlan, icebergTable);
        if (filterExpr != null) {
            icebergSinkExtra.setConflictDetectionFilter(filterExpr);
        }
        icebergSinkExtra.setBaseSnapshotId(IcebergPlannerUtils.extractBaseSnapshotId(execPlan, icebergTable));
        dataSink.setSinkExtraInfo(icebergSinkExtra);

        execPlan.getFragments().get(0).setSink(dataSink);
    }

    private void setupPaimonUpdateSink(ExecPlan execPlan, PaimonTable paimonTable, ConnectContext session) {
        DescriptorTable descriptorTable = execPlan.getDescTbl();
        TupleDescriptor tupleDesc = descriptorTable.createTupleDescriptor();
        for (Column column : paimonTable.getFullSchema()) {
            SlotDescriptor slotDescriptor = descriptorTable.addSlotDescriptor(tupleDesc);
            slotDescriptor.setIsMaterialized(true);
            slotDescriptor.setType(column.getType());
            slotDescriptor.setColumn(column);
            slotDescriptor.setIsNullable(PaimonUtils.isWriteColumnNullable(paimonTable, column.getName()));
        }
        tupleDesc.computeMemLayout();

        DataSink dataSink;
        try {
            PaimonSinkExtra extra = PaimonSinkExtra.from(paimonTable, TPaimonOverwriteMode.APPEND,
                    TPaimonDmlType.UPDATE, Collections.emptyMap(), PaimonUtils.getWriteOperationId(session),
                    session.getSessionVariable().getTimeZone());
            dataSink = new PaimonTableSink(paimonTable, tupleDesc, extra);
        } catch (StarRocksConnectorException e) {
            throw new SemanticException(e.getMessage());
        }
        ConnectorSinkShuffleSpec.forTable(paimonTable).ifPresent(spec -> spec.applyToExecPlan(execPlan, dataSink));
        execPlan.getFragments().get(0).setSink(dataSink);
    }

    private void configurePaimonTableSinkPipeline(ExecPlan execPlan, ConnectContext session, boolean canUsePipeline) {
        if (!canUsePipeline) {
            execPlan.getFragments().get(0).setPipelineDop(1);
            return;
        }
        PlanFragment sinkFragment = execPlan.getFragments().get(0);
        SessionVariable sv = session.getSessionVariable();
        if (sv.getEnableAdaptiveSinkDop()) {
            long warehouseId = session.getCurrentComputeResource().getWarehouseId();
            sinkFragment.setPipelineDop(sv.getSinkDegreeOfParallelism(warehouseId));
        } else {
            sinkFragment.setPipelineDop(sv.getParallelExecInstanceNum());
        }
        sinkFragment.setHasPaimonTableSink();
        sinkFragment.disableRuntimeAdaptiveDop();
        sinkFragment.setForceSetTableSinkDop();
    }

    /**
     * Configures pipeline DOP for OLAP table sink.
     */
    private void configureSinkPipelineDop(ExecPlan execPlan, ConnectContext session,
                                           boolean canUsePipeline, boolean isOlapSink) {
        if (!canUsePipeline) {
            execPlan.getFragments().get(0).setPipelineDop(1);
            return;
        }
        PlanFragment sinkFragment = execPlan.getFragments().get(0);
        SessionVariable sv = session.getSessionVariable();
        if (sv.getEnableAdaptiveSinkDop()) {
            long warehouseId = session.getCurrentComputeResource().getWarehouseId();
            sinkFragment.setPipelineDop(sv.getSinkDegreeOfParallelism(warehouseId));
        } else {
            sinkFragment.setPipelineDop(sv.getParallelExecInstanceNum());
        }
        if (isOlapSink) {
            sinkFragment.setHasOlapTableSink();
        }
        sinkFragment.setForceSetTableSinkDop();
        sinkFragment.setForceAssignScanRangesPerDriverSeq();
        sinkFragment.disableRuntimeAdaptiveDop();
    }

    private static OptExprBuilder castOutputColumnsTypeToTargetColumns(ColumnRefFactory columnRefFactory,
                                                                       Table targetTable,
                                                                       List<String> colNames,
                                                                       List<ColumnRefOperator> outputColumns,
                                                                       OptExprBuilder root) {
        Map<ColumnRefOperator, ScalarOperator> columnRefMap = new HashMap<>();
        ScalarOperatorRewriter rewriter = new ScalarOperatorRewriter();
        List<ScalarOperatorRewriteRule> rewriteRules = Arrays.asList(new FoldConstantsRule());
        Preconditions.checkState(colNames.size() == outputColumns.size(), "Column name's size %s should be equal " +
                "to output column refs' size %s", colNames.size(), outputColumns.size());

        for (int columnIdx = 0; columnIdx < outputColumns.size(); ++columnIdx) {
            ColumnRefOperator outputColumn = outputColumns.get(columnIdx);
            String colName = colNames.get(columnIdx);
            Column column = targetTable.getColumn(colName);
            Preconditions.checkState(column != null, "Column %s not found in table %s", colName,
                    targetTable.getName());
            if (!column.getType().matchesType(outputColumn.getType())) {
                if (!TypeManager.canCastTo(outputColumn.getType(), column.getType())) {
                    throw new SemanticException(String.format("Output column type %s is not compatible table column type: %s",
                            outputColumn.getType(), column.getType()));
                }
                ColumnRefOperator k = columnRefFactory.create(column.getName(), column.getType(), column.isAllowNull());
                ScalarOperator castOperator = new CastOperator(column.getType(), outputColumn, true);
                columnRefMap.put(k, rewriter.rewrite(castOperator, rewriteRules));
                outputColumns.set(columnIdx, k);
            } else {
                columnRefMap.put(outputColumn, outputColumn);
            }
        }
        return root.withNewRoot(new LogicalProjectOperator(new HashMap<>(columnRefMap)));
    }
}
