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
import com.starrocks.catalog.TableName;
import com.starrocks.common.FeConstants;
import com.starrocks.common.StarRocksException;
import com.starrocks.connector.ConnectorMetadata;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.iceberg.IcebergMetadata;
import com.starrocks.connector.paimon.PaimonSinkExtra;
import com.starrocks.connector.paimon.PaimonUtils;
import com.starrocks.load.Load;
import com.starrocks.planner.DataPartition;
import com.starrocks.planner.DataSink;
import com.starrocks.planner.DescriptorTable;
import com.starrocks.planner.IcebergDeleteSink;
import com.starrocks.planner.IcebergMetadataDeleteNode;
import com.starrocks.planner.OlapTableSink;
import com.starrocks.planner.PaimonMetadataDeleteNode;
import com.starrocks.planner.PaimonTableSink;
import com.starrocks.planner.PlanFragment;
import com.starrocks.planner.PlanFragmentId;
import com.starrocks.planner.PlanNodeId;
import com.starrocks.planner.SlotDescriptor;
import com.starrocks.planner.TupleDescriptor;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.DeleteStmt;
import com.starrocks.sql.ast.QueryRelation;
import com.starrocks.sql.ast.TableRef;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.Optimizer;
import com.starrocks.sql.optimizer.OptimizerFactory;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.base.ConnectorSinkShuffleSpec;
import com.starrocks.sql.optimizer.base.PhysicalPropertySet;
import com.starrocks.sql.optimizer.operator.Operator;
import com.starrocks.sql.optimizer.operator.logical.LogicalFilterOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalIcebergScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalPaimonScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalProjectOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.transformer.LogicalPlan;
import com.starrocks.sql.optimizer.transformer.RelationTransformer;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.sql.plan.PlanFragmentBuilder;
import com.starrocks.thrift.TPaimonDmlType;
import com.starrocks.thrift.TPaimonOverwriteMode;
import com.starrocks.thrift.TResultSinkType;
import com.starrocks.type.IntegerType;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;

public class DeletePlanner {
    private static final Logger LOG = LogManager.getLogger(DeletePlanner.class);

    public ExecPlan plan(DeleteStmt deleteStatement, ConnectContext session) {
        if (deleteStatement.shouldHandledByDeleteHandler()) {
            // executor will use DeleteHandler to handle delete statement
            // so just return empty plan here
            return null;
        }
        return planDelete(deleteStatement, session);
    }

    /**
     * Main method to plan delete operations for different table types
     */
    private ExecPlan planDelete(DeleteStmt deleteStatement, ConnectContext session) {
        com.starrocks.catalog.Table table = deleteStatement.getTable();
        // Transform logical plan
        QueryRelation query = deleteStatement.getQueryStatement().getQueryRelation();
        List<String> colNames = query.getColumnOutputNames();
        ColumnRefFactory columnRefFactory = new ColumnRefFactory();
        LogicalPlan logicalPlan = new RelationTransformer(columnRefFactory, session).transform(query);

        // Determine physical properties based on table type
        PhysicalPropertySet requiredProperty;

        // Check if we can use metadata-level delete optimization for Iceberg
        if (table instanceof IcebergTable icebergTable) {
            Optional<ConnectorMetadata> connectorMetadata = GlobalStateMgr.getCurrentState()
                    .getMetadataMgr().getOptionalMetadata(table.getCatalogName());
            // Extract predicate from logical plan. A metadata delete commits to the main branch. The first filter is
            // the predicate on the target only when the target is the only relation: with USING or WITH it can be a
            // join condition or a filter inside a CTE.
            boolean singleRelation = deleteStatement.getUsingRelations() == null
                    && deleteStatement.getCommonTableExpressions() == null;
            ScalarOperator predicate = singleRelation && deleteStatement.getTargetBranch() == null
                    ? extractPredicateFromOptExpression(logicalPlan.getRoot()) : null;
            if (predicate != null && connectorMetadata.isPresent()) {
                ConnectorMetadata metadata = connectorMetadata.get();
                if (metadata.canDeleteUsingMetadata(icebergTable, predicate)) {
                    // Return a plan with IcebergMetadataDeleteNode
                    return createMetadataDeletePlan(icebergTable, predicate);
                }
            }

            // Format version 1 has no delete files. Metadata deletes above write no files and remain supported.
            if (icebergTable.getFormatVersion() < 2) {
                throw new SemanticException(
                        "DELETE on Iceberg format version 1 table %s can only remove whole partitions or data files. " +
                                "Row-level deletes require format version 2 or later.",
                        icebergTable.getName());
            }

            // Anything that is not a metadata delete writes Parquet position delete files, which Iceberg
            // rejects at commit on format version 3+ (it requires deletion vectors there). Refuse now, before
            // the BE writes files the commit would throw away. Encrypted tables are always v3.
            if (icebergTable.getFormatVersion() >= 3) {
                throw new SemanticException(
                        "DELETE on Iceberg format version %d table %s can only remove whole partitions or data " +
                                "files. Deleting individual rows needs deletion vectors, which StarRocks does not " +
                                "write yet.",
                        icebergTable.getFormatVersion(), icebergTable.getName());
            }

            // For Iceberg, create shuffled property based on partitioning
            List<ColumnRefOperator> outputColumns = logicalPlan.getOutputColumn();
            requiredProperty = IcebergPlannerUtils.createShuffleProperty(icebergTable, outputColumns);
        } else if (table instanceof PaimonTable paimonTable) {
            PaimonUtils.validateWriteTarget(paimonTable);
            Optional<ConnectorMetadata> connectorMetadata = GlobalStateMgr.getCurrentState()
                    .getMetadataMgr().getOptionalMetadata(paimonTable.getCatalogName());
            boolean singleRelation = deleteStatement.getUsingRelations() == null
                    && deleteStatement.getCommonTableExpressions() == null
                    && deleteStatement.getTargetBranch() == null;
            if (singleRelation && connectorMetadata.isPresent()) {
                ConnectorMetadata metadata = connectorMetadata.get();
                if (deleteStatement.getWherePredicate() == null) {
                    if (metadata.canDeleteUsingMetadata(paimonTable, null)) {
                        return createPaimonMetadataDeletePlan(paimonTable, null, session);
                    }
                } else {
                    ScalarOperator predicate = extractPredicateFromOptExpression(
                            logicalPlan.getRoot(), LogicalPaimonScanOperator.class);
                    if (predicate != null && metadata.canDeleteUsingMetadata(paimonTable, predicate)) {
                        return createPaimonMetadataDeletePlan(paimonTable, predicate, session);
                    }
                }
            }
            requiredProperty = new PhysicalPropertySet();
        } else {
            // For other tables, use default empty property
            requiredProperty = new PhysicalPropertySet();
        }

        // Optimize logical plan, create physical plan, setup sink and configure pipeline
        return createDeletePlan(
                deleteStatement,
                logicalPlan,
                columnRefFactory,
                session,
                requiredProperty,
                colNames,
                table
        );
    }

    /**
     * Extract the delete predicate for a metadata delete, or null when the plan does not prove it is the whole
     * delete condition. A metadata delete drops the target rows that satisfy the predicate, so the filter must be
     * the only operator between the target scan and the sink that can change rows. A project without predicate or
     * limit keeps every row; any other operator (e.g. the apply of a subquery in WHERE) may drop or add rows, so the
     * delete falls back to row-level.
     */
    private ScalarOperator extractPredicateFromOptExpression(OptExpression expr) {
        return extractPredicateFromOptExpression(expr, LogicalIcebergScanOperator.class);
    }

    private ScalarOperator extractPredicateFromOptExpression(OptExpression expr,
                                                             Class<? extends Operator> scanOperatorClass) {
        ScalarOperator predicate = null;
        while (!scanOperatorClass.isInstance(expr.getOp())) {
            Operator op = expr.getOp();
            if (expr.getInputs().size() != 1 || op.hasLimit()) {
                return null;
            }
            if (op instanceof LogicalFilterOperator && predicate == null) {
                predicate = op.getPredicate();
            } else if (!(op instanceof LogicalProjectOperator) || op.getPredicate() != null) {
                return null;
            }
            expr = expr.inputAt(0);
        }
        Operator scan = expr.getOp();
        return scan.getPredicate() == null && !scan.hasLimit() ? predicate : null;
    }

    /**
     * Creates complete delete plan including optimization, sink setup and pipeline configuration
     */
    private ExecPlan createDeletePlan(
            DeleteStmt deleteStatement,
            LogicalPlan logicalPlan,
            ColumnRefFactory columnRefFactory,
            ConnectContext session,
            PhysicalPropertySet requiredProperty,
            List<String> colNames,
            com.starrocks.catalog.Table table) {

        // TODO: remove forceDisablePipeline when all the operators support pipeline engine.
        boolean isEnablePipeline = session.getSessionVariable().isEnablePipelineEngine();
        boolean canUsePipeline = isEnablePipeline && DataSink.canTableSinkUsePipeline(table);
        if (table instanceof PaimonTable && !canUsePipeline) {
            throw new SemanticException("Paimon writes require the pipeline engine");
        }
        boolean forceDisablePipeline = isEnablePipeline && !canUsePipeline;
        if (table instanceof IcebergTable && canUsePipeline) {
            // Before planning, so the optimizer and the fragments see spill on.
            IcebergPlannerUtils.enableConnectorSinkSpill(session);
        }
        boolean prevIsEnableLocalShuffleAgg = session.getSessionVariable().isEnableLocalShuffleAgg();
        try {
            if (forceDisablePipeline) {
                session.getSessionVariable().setEnablePipelineEngine(false);
            }
            // Non-query must use the strategy assign scan ranges per driver sequence, which local shuffle agg cannot use.
            session.getSessionVariable().setEnableLocalShuffleAgg(false);

            Optimizer optimizer = OptimizerFactory.create(OptimizerFactory.initContext(session, columnRefFactory));
            OptExpression optimizedPlan = optimizer.optimize(
                    logicalPlan.getRoot(),
                    requiredProperty,
                    new ColumnRefSet(logicalPlan.getOutputColumn()));
            ExecPlan execPlan = PlanFragmentBuilder.createPhysicalPlan(optimizedPlan, session,
                    logicalPlan.getOutputColumn(), columnRefFactory,
                    colNames, TResultSinkType.MYSQL_PROTOCAL, false);

            // Create sink based on table type
            if (table instanceof IcebergTable) {
                setupIcebergDeleteSink(execPlan, colNames, (IcebergTable) table, deleteStatement.getTargetBranch(),
                        session);
                configureIcebergTableSinkPipeline(execPlan, session, canUsePipeline);
            } else if (table instanceof PaimonTable paimonTable) {
                setupPaimonDeleteSink(execPlan, paimonTable, session);
                configurePaimonTableSinkPipeline(execPlan, session, canUsePipeline);
            } else if (table instanceof OlapTable) {
                setupOlapTableSink(execPlan, deleteStatement, session);
                configureOlapTableSinkPipeline(execPlan, session, canUsePipeline);
            } else {
                throw new SemanticException("Unsupported table type for delete: " + table.getType());
            }

            return execPlan;
        } finally {
            session.getSessionVariable().setEnableLocalShuffleAgg(prevIsEnableLocalShuffleAgg);
            if (forceDisablePipeline) {
                session.getSessionVariable().setEnablePipelineEngine(true);
            }
        }
    }

    /**
     * Creates a metadata delete plan for Iceberg tables.
     * This plan contains a single IcebergMetadataDeleteNode for EXPLAIN output.
     */
    private ExecPlan createMetadataDeletePlan(IcebergTable table, ScalarOperator predicate) {
        ExecPlan plan = new ExecPlan();

        // Create the metadata delete node
        IcebergMetadataDeleteNode node = new IcebergMetadataDeleteNode(
                new PlanNodeId(0), table, predicate);

        // Create a fragment with the node
        PlanFragment fragment = new PlanFragment(
                new PlanFragmentId(0),
                node,
                DataPartition.UNPARTITIONED
        );

        plan.getFragments().add(fragment);
        return plan;
    }

    private ExecPlan createPaimonMetadataDeletePlan(PaimonTable table, ScalarOperator predicate,
                                                    ConnectContext session) {
        PaimonMetadataDeleteNode node = new PaimonMetadataDeleteNode(new PlanNodeId(0), table, predicate);
        PlanFragment fragment = new PlanFragment(new PlanFragmentId(0), node, DataPartition.UNPARTITIONED);
        if (session != null) {
            return new ExecPlan(session, Collections.singletonList(fragment));
        }
        ExecPlan plan = new ExecPlan();
        plan.getFragments().add(fragment);
        return plan;
    }

    /**
     * Sets up OLAP table sink for delete operations
     */
    private void setupOlapTableSink(ExecPlan execPlan, DeleteStmt deleteStatement, ConnectContext session) {
        DescriptorTable descriptorTable = execPlan.getDescTbl();
        TupleDescriptor olapTuple = descriptorTable.createTupleDescriptor();

        OlapTable table = (OlapTable) deleteStatement.getTable();
        for (Column column : table.getBaseSchema()) {
            if (column.isKey() || column.isNameWithPrefix(FeConstants.GENERATED_PARTITION_COLUMN_PREFIX)) {
                SlotDescriptor slotDescriptor = descriptorTable.addSlotDescriptor(olapTuple);
                slotDescriptor.setIsMaterialized(true);
                slotDescriptor.setType(column.getType());
                slotDescriptor.setColumn(column);
                slotDescriptor.setIsNullable(column.isAllowNull());
            }
        }
        SlotDescriptor slotDescriptor = descriptorTable.addSlotDescriptor(olapTuple);
        slotDescriptor.setIsMaterialized(true);
        slotDescriptor.setType(IntegerType.TINYINT);
        slotDescriptor.setColumn(new Column(Load.LOAD_OP_COLUMN, IntegerType.TINYINT));
        slotDescriptor.setIsNullable(false);
        olapTuple.computeMemLayout();

        List<Long> partitionIds = Lists.newArrayList();
        for (Partition partition : table.getPartitions()) {
            partitionIds.add(partition.getId());
        }
        DataSink dataSink = new OlapTableSink(table, olapTuple, partitionIds, table.writeQuorum(),
                table.enableReplicatedStorage(), false, false,
                session.getCurrentComputeResource());
        execPlan.getFragments().get(0).setSink(dataSink);
        if (session.getTxnId() != 0) {
            ((OlapTableSink) dataSink).setIsMultiStatementsTxn(true);
        }

        // if sink is OlapTableSink Assigned to Be execute this sql [cn execute OlapTableSink will crash]
        session.getSessionVariable().setPreferComputeNode(false);
        session.getSessionVariable().setUseComputeNodes(0);
        OlapTableSink olapTableSink = (OlapTableSink) dataSink;
        TableRef tableRef = deleteStatement.getTableRef();
        TableName catalogDbTable = TableName.fromTableRef(tableRef);
        Database db = GlobalStateMgr.getCurrentState().getMetadataMgr()
                .getDb(session, catalogDbTable.getCatalog(), catalogDbTable.getDb());
        try {
            olapTableSink.init(session.getExecutionId(), deleteStatement.getTxnId(), db.getId(), session.getExecTimeout());
            olapTableSink.setEstimatedWriteBytes(DmlWriteEstimates.fromExecPlan(execPlan));
            olapTableSink.complete();
        } catch (StarRocksException e) {
            throw new SemanticException(e.getMessage());
        }
    }

    /**
     * Sets up Iceberg delete sink for delete operations
     */
    private void setupIcebergDeleteSink(ExecPlan execPlan, List<String> colNames,
                                        IcebergTable icebergTable, String targetBranch, ConnectContext session) {
        DescriptorTable descriptorTable = execPlan.getDescTbl();
        TupleDescriptor deleteTuple = descriptorTable.createTupleDescriptor();

        List<Expr> outputExprs = execPlan.getOutputExprs();
        Preconditions.checkArgument(colNames.size() == outputExprs.size(),
                "output column size mismatch");
        for (int index = 0; index < colNames.size(); ++index) {
            SlotDescriptor slot = descriptorTable.addSlotDescriptor(deleteTuple);
            slot.setIsMaterialized(true);
            slot.setType(outputExprs.get(index).getType());
            slot.setColumn(new Column(colNames.get(index), outputExprs.get(index).getType()));
            slot.setIsNullable(outputExprs.get(index).isNullable());
        }
        deleteTuple.computeMemLayout();

        // Initialize IcebergDeleteSink
        descriptorTable.addReferencedTable(icebergTable);
        IcebergDeleteSink dataSink = new IcebergDeleteSink(
                icebergTable,
                deleteTuple,
                session.getSessionVariable()
        );
        dataSink.init();
        dataSink.setTargetBranch(targetBranch);
        // Create IcebergSinkExtra for DELETE operations
        IcebergMetadata.IcebergSinkExtra icebergSinkExtra = new IcebergMetadata.IcebergSinkExtra();
        // The BE partitions the output by the spec of the table descriptor built now.
        icebergSinkExtra.setWriteSpecId(icebergTable.getReadSpec().specId());
        // Build Iceberg filter expression from scan node for conflict detection.
        // Both helpers filter by the target table so subqueries over other Iceberg tables
        // don't leak their scan's predicate / snapshot id into the target's commit.
        org.apache.iceberg.expressions.Expression filterExpr =
                IcebergPlannerUtils.buildIcebergFilterExpr(execPlan, icebergTable);
        if (filterExpr != null) {
            icebergSinkExtra.setConflictDetectionFilter(filterExpr);
        }
        icebergSinkExtra.setBaseSnapshotId(IcebergPlannerUtils.extractBaseSnapshotId(execPlan, icebergTable));
        // Set the sink extra info to be used during commit
        dataSink.setSinkExtraInfo(icebergSinkExtra);

        execPlan.getFragments().get(0).setSink(dataSink);
    }

    private void setupPaimonDeleteSink(ExecPlan execPlan, PaimonTable paimonTable, ConnectContext session) {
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
                    TPaimonDmlType.DELETE, Collections.emptyMap(), PaimonUtils.getWriteOperationId(session),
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
        configureCommonSinkPipeline(sinkFragment, session, PlanFragment::setHasPaimonTableSink);
    }

    /**
     * Configures pipeline for Olap Table sink fragment
     */
    private void configureOlapTableSinkPipeline(ExecPlan execPlan, ConnectContext session,
                                                boolean canUsePipeline) {
        if (!canUsePipeline) {
            execPlan.getFragments().get(0).setPipelineDop(1);
            return;
        }

        PlanFragment sinkFragment = execPlan.getFragments().get(0);
        configureCommonSinkPipeline(sinkFragment, session, PlanFragment::setHasOlapTableSink);
        sinkFragment.setForceAssignScanRangesPerDriverSeq();
    }

    /**
     * Configures pipeline for Iceberg Table sink fragment
     */
    private void configureIcebergTableSinkPipeline(ExecPlan execPlan, ConnectContext session, boolean canUsePipeline) {
        if (!canUsePipeline) {
            execPlan.getFragments().get(0).setPipelineDop(1);
            return;
        }

        PlanFragment sinkFragment = execPlan.getFragments().get(0);
        configureCommonSinkPipeline(sinkFragment, session, PlanFragment::setHasIcebergTableSink);
    }

    /**
     * Common pipeline configuration logic for both OLAP and Iceberg sinks.
     * Extracts the shared configuration patterns to reduce duplication.
     *
     * @param sinkFragment    The sink fragment to configure
     * @param session         The connect context
     * @param setSinkTypeFlag Consumer to set the sink type flag on the fragment
     */
    private void configureCommonSinkPipeline(
            PlanFragment sinkFragment,
            ConnectContext session,
            Consumer<PlanFragment> setSinkTypeFlag) {
        SessionVariable sv = session.getSessionVariable();

        // Set pipeline dop based on adaptive sink configuration
        if (sv.getEnableAdaptiveSinkDop()) {
            long warehouseId = session.getCurrentComputeResource().getWarehouseId();
            sinkFragment.setPipelineDop(sv.getSinkDegreeOfParallelism(warehouseId));
        } else {
            sinkFragment.setPipelineDop(sv.getParallelExecInstanceNum());
        }
        setSinkTypeFlag.accept(sinkFragment);

        // Common pipeline settings for sink operations
        sinkFragment.disableRuntimeAdaptiveDop();
        sinkFragment.setForceSetTableSinkDop();
    }


}
