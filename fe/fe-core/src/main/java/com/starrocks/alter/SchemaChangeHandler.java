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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/alter/SchemaChangeHandler.java

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.alter;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Joiner;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.starrocks.binlog.BinlogConfig;
import com.starrocks.catalog.ColocateGroupSchema;
import com.starrocks.catalog.ColocateTableIndex;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.ColumnBuilder;
import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.DistributionInfo;
import com.starrocks.catalog.FlatJsonConfig;
import com.starrocks.catalog.HashDistributionInfo;
import com.starrocks.catalog.Index;
import com.starrocks.catalog.LocalTablet;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.MaterializedIndex.IndexExtState;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.OlapTable.OlapTableState;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.Replica;
import com.starrocks.catalog.SchemaChangeTypeCompatibility;
import com.starrocks.catalog.SchemaInfo;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableProperty;
import com.starrocks.catalog.Tablet;
import com.starrocks.catalog.TabletInvertedIndex;
import com.starrocks.catalog.TabletMeta;
import com.starrocks.catalog.TabletRange;
import com.starrocks.catalog.constraint.ForeignKeyConstraint;
import com.starrocks.catalog.constraint.UniqueConstraint;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.CaseSensibility;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReport;
import com.starrocks.common.FeConstants;
import com.starrocks.common.InvalidOlapTableStateException;
import com.starrocks.common.MaterializedViewExceptions;
import com.starrocks.common.NotImplementedException;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.ColocatePropertyInfo;
import com.starrocks.common.util.ListComparator;
import com.starrocks.common.util.PropertyAnalyzer;
import com.starrocks.common.util.WriteQuorum;
import com.starrocks.common.util.concurrent.MarkedCountDownLatch;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.lake.LakeMaterializedView;
import com.starrocks.lake.LakeTable;
import com.starrocks.lake.LakeTablet;
import com.starrocks.persist.ModifyColumnCommentLog;
import com.starrocks.persist.ReleaseAlterJobHistorySchemaLog;
import com.starrocks.persist.TableColumnAlterInfo;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.ShowResultSet;
import com.starrocks.scheduler.Constants;
import com.starrocks.scheduler.Task;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.analyzer.ColumnDefAnalyzer;
import com.starrocks.sql.analyzer.FeNameFormat;
import com.starrocks.sql.analyzer.IndexAnalyzer;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.AddColumnClause;
import com.starrocks.sql.ast.AddColumnsClause;
import com.starrocks.sql.ast.AddFieldClause;
import com.starrocks.sql.ast.AggregateType;
import com.starrocks.sql.ast.AlterClause;
import com.starrocks.sql.ast.AlterTableColumnClause;
import com.starrocks.sql.ast.CancelAlterTableStmt;
import com.starrocks.sql.ast.CancelStmt;
import com.starrocks.sql.ast.ColumnDef;
import com.starrocks.sql.ast.ColumnPosition;
import com.starrocks.sql.ast.CreateIndexClause;
import com.starrocks.sql.ast.DistributionDesc;
import com.starrocks.sql.ast.DropColumnClause;
import com.starrocks.sql.ast.DropFieldClause;
import com.starrocks.sql.ast.DropIndexClause;
import com.starrocks.sql.ast.DropPersistentIndexClause;
import com.starrocks.sql.ast.HashDistributionDesc;
import com.starrocks.sql.ast.IndexDef;
import com.starrocks.sql.ast.IndexDef.IndexType;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.ModifyColumnClause;
import com.starrocks.sql.ast.ModifyColumnCommentClause;
import com.starrocks.sql.ast.ModifyTablePropertiesClause;
import com.starrocks.sql.ast.OptimizeClause;
import com.starrocks.sql.ast.ReorderColumnsClause;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.common.MetaUtils;
import com.starrocks.sql.optimizer.statistics.IDictManager;
import com.starrocks.task.AgentBatchTask;
import com.starrocks.task.AgentTaskExecutor;
import com.starrocks.task.AgentTaskQueue;
import com.starrocks.task.TabletMetadataUpdateAgentTask;
import com.starrocks.task.TabletMetadataUpdateAgentTaskFactory;
import com.starrocks.thrift.TPersistentIndexType;
import com.starrocks.thrift.TTabletMetaType;
import com.starrocks.thrift.TTaskType;
import com.starrocks.thrift.TWriteQuorumType;
import com.starrocks.type.ArrayType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.StructField;
import com.starrocks.type.StructType;
import com.starrocks.type.Type;
import com.starrocks.warehouse.cngroup.ComputeResource;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.AbstractMap.SimpleEntry;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.IntSupplier;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import javax.validation.constraints.NotNull;

import static com.starrocks.sql.parser.ErrorMsgProxy.PARSER_ERROR_MSG;

public class SchemaChangeHandler extends AlterHandler {

    private static final Logger LOG = LogManager.getLogger(SchemaChangeHandler.class);

    // all shadow indexes should have this prefix in name
    public static final String SHADOW_NAME_PREFIX = "__starrocks_shadow_";

    // The table keys page sizes by ColumnId, which is the column's ORIGINAL name and stops
    // following it through RENAME COLUMN, while the property always names columns as they are
    // called now. Re-key to the current names so the two sides are comparable at all; comparing
    // them raw reports a change for a restatement that changed nothing.
    private static Map<String, Integer> currentNamePageSizes(OlapTable olapTable) {
        Map<String, Integer> normalized = Maps.newTreeMap(String.CASE_INSENSITIVE_ORDER);
        Map<ColumnId, Integer> pageSizes = olapTable.getZstdCompressionPageSizes();
        if (pageSizes == null) {
            return normalized;
        }
        for (Map.Entry<ColumnId, Integer> entry : pageSizes.entrySet()) {
            if (entry.getValue() == null || entry.getValue() <= 0) {
                continue;
            }
            Column column = olapTable.getColumn(entry.getKey());
            normalized.put(column == null ? entry.getKey().toString() : column.getName(), entry.getValue());
        }
        return normalized;
    }

    /** The name a column will carry once the job finishes, i.e. without the in-flight shadow prefix. */
    private static String unshadowedName(String columnName) {
        return columnName.startsWith(SHADOW_NAME_PREFIX) ? columnName.substring(SHADOW_NAME_PREFIX.length())
                : columnName;
    }

    /**
     * Rejects a schema this ALTER is about to install in which a column the property still names is
     * no longer eligible -- its type or its keyness changed underneath it. Such a table emits a SHOW
     * CREATE TABLE that CREATE TABLE would reject. Called from finalAnalyze and from the routed
     * keyness flip, which returns before finalAnalyze ever runs.
     */
    private static void checkZstdCompressionColumnsStillEligible(Set<ColumnId> zstdCompressionColumnIds,
                                                                 List<Column> newBaseSchema) throws DdlException {
        checkZstdCompressionColumnsStillEligible(zstdCompressionColumnIds, newBaseSchema, null);
    }

    /**
     * As above, and additionally rejects a schema in which a nominated column's rendered
     * "&lt;name&gt;:&lt;bytes&gt;" form has become another column's name -- which a plain ADD COLUMN can do
     * without ever restating the property. {@code pageSizes} may be null when the caller has none.
     */
    private static void checkZstdCompressionColumnsStillEligible(Set<ColumnId> zstdCompressionColumnIds,
                                                                 List<Column> newBaseSchema,
                                                                 Map<ColumnId, Integer> pageSizes)
            throws DdlException {
        if (zstdCompressionColumnIds == null || newBaseSchema == null) {
            return;
        }
        for (Column column : newBaseSchema) {
            if (!zstdCompressionColumnIds.contains(column.getColumnId())) {
                continue;
            }
            String rejection = PropertyAnalyzer.zstdCompressionColumnRejection(column);
            if (rejection != null) {
                throw new DdlException("Column " + column.getName() + " can no longer be a zstd compression "
                        + "column: " + rejection + ". Remove it from "
                        + PropertyAnalyzer.PROPERTIES_ZSTD_COMPRESSION_COLUMNS + " first.");
            }
            Integer pageSize = pageSizes == null ? null : pageSizes.get(column.getColumnId());
            if (pageSize == null) {
                continue;
            }
            // A column this same statement modifies is carried here under a shadow name
            // (processModifyColumn renames it to __starrocks_shadow_<name>), and the prefix is
            // stripped again when the job finishes -- without anything revalidating. Compare the
            // names the table will actually end up with, on both sides, or MODIFY COLUMN v ... plus
            // ADD COLUMN `v:<bytes>` slips through: the rendered form would be looked up as
            // "__starrocks_shadow_v:<bytes>" and never match the column just added.
            String finalName = unshadowedName(column.getName());
            List<String> finalNames = new ArrayList<>(newBaseSchema.size());
            for (Column candidate : newBaseSchema) {
                finalNames.add(unshadowedName(candidate.getName()));
            }
            String collision = PropertyAnalyzer.zstdCompressionRenderCollision(finalNames, finalName, pageSize);
            if (collision != null) {
                throw new DdlException("Column " + finalName + " can no longer be a zstd compression "
                        + "column: " + collision);
            }
        }
    }

    // Page sizes keyed by lower-cased column name, with "no size" and "the default"
    // both erased, so two spellings of the same request compare equal.
    private static Map<String, Integer> normalizedPageSizes(Map<String, Integer> pageSizes) {
        Map<String, Integer> normalized = Maps.newTreeMap(String.CASE_INSENSITIVE_ORDER);
        if (pageSizes != null) {
            for (Map.Entry<?, Integer> entry : pageSizes.entrySet()) {
                if (entry.getValue() != null && entry.getValue() > 0) {
                    normalized.put(entry.getKey().toString(), entry.getValue());
                }
            }
        }
        return normalized;
    }

    public SchemaChangeHandler() {
        super("schema change");
    }

    private AlterJobV2 createOptimizeTableJob(
            OptimizeClause optimizeClause, Database db, OlapTable olapTable, Map<String, String> propertyMap)
            throws StarRocksException {
        if (olapTable.isRangeDistribution()) {
            throw new DdlException(
                    "OPTIMIZE is not supported on tables with range distribution.");
        }
        if (olapTable.getState() != OlapTableState.NORMAL) {
            throw new DdlException("Table[" + olapTable.getName() + "]'s is not in NORMAL state");
        }

        // Bucket-only optimize changes the physical layout without changing the MV-visible semantics,
        // so we skip inactivating related MVs in that case.
        if (shouldInactiveRelatedMaterializedViewsForOptimize(optimizeClause, olapTable)) {
            AlterMVJobExecutor.inactiveRelatedMaterializedViewsRecursive(olapTable,
                    MaterializedViewExceptions.inactiveReasonForBaseTableOptimized(olapTable.getName()));
        }

        long timeoutSecond = PropertyAnalyzer.analyzeTimeout(propertyMap, Config.alter_table_timeout_second);

        // create job
        OptimizeJobV2Builder jobBuilder = olapTable.optimizeTable();
        jobBuilder.withOptimizeClause(optimizeClause)
                .withJobId(GlobalStateMgr.getCurrentState().getNextId())
                .withDbId(db.getId())
                .withTimeoutSeconds(timeoutSecond)
                .withComputeResource(ConnectContext.get().getCurrentComputeResource());

        return jobBuilder.build();
    }

    private boolean shouldInactiveRelatedMaterializedViewsForOptimize(OptimizeClause optimizeClause, OlapTable olapTable) {
        return !isBucketCountOnlyOptimize(optimizeClause, olapTable);
    }

    private boolean isBucketCountOnlyOptimize(OptimizeClause optimizeClause, OlapTable olapTable) {
        if (optimizeClause.getKeysDesc() != null
                || optimizeClause.getPartitionDesc() != null
                || optimizeClause.getSortKeys() != null
                || optimizeClause.getRange() != null) {
            return false;
        }

        DistributionDesc distributionDesc = optimizeClause.getDistributionDesc();
        DistributionInfo defaultDistributionInfo = olapTable.getDefaultDistributionInfo();
        if (!(distributionDesc instanceof HashDistributionDesc)
                || !(defaultDistributionInfo instanceof HashDistributionInfo)) {
            return false;
        }

        HashDistributionDesc hashDistributionDesc = (HashDistributionDesc) distributionDesc;
        if (hashDistributionDesc.getBuckets() <= 0 || optimizeClause.getSourcePartitionIds().isEmpty()) {
            return false;
        }

        boolean hasBucketCountChange = false;
        for (long partitionId : optimizeClause.getSourcePartitionIds()) {
            Partition partition = olapTable.getPartition(partitionId);
            if (partition == null || !(partition.getDistributionInfo() instanceof HashDistributionInfo)) {
                return false;
            }

            HashDistributionInfo hashDistributionInfo = (HashDistributionInfo) partition.getDistributionInfo();
            List<String> originalDistributionColumns = MetaUtils.getColumnNamesByColumnIds(
                    olapTable.getIdToColumn(), hashDistributionInfo.getDistributionColumns());
            if (!originalDistributionColumns.equals(hashDistributionDesc.getDistributionColumnNames())) {
                return false;
            }
            hasBucketCountChange |= hashDistributionDesc.getBuckets() != hashDistributionInfo.getBucketNum();
        }
        return hasBucketCountChange;
    }

    // Called while holding the table WRITE lock. Use the pending schema so an earlier clause in the
    // same ALTER is visible, and recheck here rather than relying on the analyzer's metadata snapshot.
    private AlterClause skipExistingAddColumns(AlterClause clause, OlapTable table,
                                               Map<Long, LinkedList<Column>> indexMetaIdToSchema) throws DdlException {
        boolean ifNotExists;
        String rollupName;
        ColumnPosition columnPos;
        List<ColumnDef> columnDefs;
        if (clause instanceof AddColumnClause) {
            AddColumnClause add = (AddColumnClause) clause;
            ifNotExists = add.isIfNotExists();
            rollupName = add.getRollupName();
            columnPos = add.getColPos();
            columnDefs = List.of(add.getColumnDef());
        } else if (clause instanceof AddColumnsClause) {
            AddColumnsClause add = (AddColumnsClause) clause;
            ifNotExists = add.isIfNotExists();
            rollupName = add.getRollupName();
            columnPos = add.getGeneratedColumnPos();
            columnDefs = add.getColumnDefs();
        } else {
            return clause;
        }
        if (!ifNotExists) {
            return clause;
        }

        // IF NOT EXISTS only suppresses a duplicate column, not an invalid target or position.
        checkIndexExists(table, rollupName);
        checkAssignedTargetIndexName(table.getName(), rollupName);
        long targetIndexMetaId = rollupName == null ? table.getBaseIndexMetaId() : table.getIndexMetaIdByName(rollupName);
        List<Column> targetSchema = indexMetaIdToSchema.get(targetIndexMetaId);
        if (columnPos != null && !columnPos.isFirst()) {
            Column positionColumn = targetSchema.stream()
                    .filter(column -> column.getName().equalsIgnoreCase(columnPos.getLastCol())).findFirst().orElse(null);
            if (positionColumn == null) {
                throw new DdlException("Column[" + columnPos.getLastCol() + "] does not found");
            }
            if (positionColumn.isGeneratedColumn()) {
                throw new DdlException("Can not add column after Generated Column");
            }
        }

        Set<String> columnNames = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        targetSchema.forEach(column -> columnNames.add(column.getName()));
        List<ColumnDef> columnsToAdd = new ArrayList<>();
        for (ColumnDef columnDef : columnDefs) {
            if (columnNames.add(columnDef.getName())) {
                columnsToAdd.add(columnDef);
            } else {
                Column column = buildColumnForAdd(columnDef, table);
                prepareAddColumnDefinition(table, column, rollupName == null ? -1L : targetIndexMetaId);
                checkAddColumnType(table, column);
            }
        }
        if (columnsToAdd.isEmpty()) {
            return null;
        }
        if (columnsToAdd.size() == columnDefs.size()) {
            return clause;
        }
        AddColumnsClause add = (AddColumnsClause) clause;
        AddColumnsClause filtered = new AddColumnsClause(columnsToAdd, rollupName, add.getProperties(), add.getPos());
        filtered.setGeneratedColumnPos(add.getGeneratedColumnPos());
        return filtered;
    }

    private Column buildColumnForAdd(ColumnDef columnDef, OlapTable table) throws DdlException {
        Column column = buildColumnInternal(columnDef, table);
        if (!column.isGeneratedColumn() && !column.isAllowNull()
                && column.getDefaultValue() == null && column.getDefaultExpr() == null) {
            throw new DdlException(PARSER_ERROR_MSG.withOutDefaultVal(column.getName()));
        }
        return column;
    }

    private List<Column> buildColumnsForAdd(AddColumnsClause clause, OlapTable table) throws DdlException {
        List<Column> columns = new ArrayList<>();
        for (ColumnDef columnDef : clause.getColumnDefs()) {
            columns.add(buildColumnForAdd(columnDef, table));
        }
        return columns;
    }

    private Column buildColumnForModify(ColumnDef columnDef, OlapTable table) {
        return buildColumnInternal(columnDef, table);
    }

    private static Column buildColumnInternal(ColumnDef columnDef, Table table) {
        if (columnDef.isGeneratedColumn()) {
            return ColumnBuilder.buildGeneratedColumn(table, columnDef);
        }
        return ColumnBuilder.buildColumn(columnDef);
    }

    /**
     * @param alterClause
     * @param olapTable
     * @param indexMetaIdToSchema
     * @param colUniqueIdSupplier for multi add columns clause, we need stash middle state of maxColUniqueId
     * @return true: can light schema change, false: cannot light schema change
     * @throws DdlException
     */
    private boolean processAddColumn(AddColumnClause alterClause, OlapTable olapTable,
                                     Map<Long, LinkedList<Column>> indexMetaIdToSchema,
                                     IntSupplier colUniqueIdSupplier) throws DdlException {
        Column column = buildColumnForAdd(alterClause.getColumnDef(), olapTable);
        ColumnPosition columnPos = alterClause.getColPos();
        String targetIndexName = alterClause.getRollupName();
        checkIndexExists(olapTable, targetIndexName);

        String baseIndexName = olapTable.getName();
        checkAssignedTargetIndexName(baseIndexName, targetIndexName);

        long baseIndexMetaId = olapTable.getBaseIndexMetaId();
        long targetIndexMetaId = -1L;
        if (targetIndexName != null) {
            targetIndexMetaId = olapTable.getIndexMetaIdByName(targetIndexName);
        }

        Set<String> newColNameSet = Sets.newHashSet(column.getName());
        // only new table generate ColUniqueId, exist table do not.
        if (olapTable.getMaxColUniqueId() > Column.COLUMN_UNIQUE_ID_INIT_VALUE) {
            column.setUniqueId(colUniqueIdSupplier.getAsInt());
        }

        boolean isRoutedRangeRewrite = needsRangeRewriteSchemaChange(olapTable, alterClause);
        return addColumnInternal(olapTable, column, columnPos, targetIndexMetaId, baseIndexMetaId, indexMetaIdToSchema,
                newColNameSet, isRoutedRangeRewrite);

    }

    /**
     * @param alterClause
     * @param olapTable
     * @param indexMetaIdToSchema
     * @param colUniqueIdSupplier for multi add columns clause, we need stash middle state of maxColUniqueId
     * @return true: can light schema change, false: cannot light schema change
     * @throws DdlException
     */
    private boolean processAddColumns(AddColumnsClause alterClause, OlapTable olapTable,
                                      Map<Long, LinkedList<Column>> indexMetaIdToSchema,
                                      IntSupplier colUniqueIdSupplier) throws DdlException {
        List<Column> columns = buildColumnsForAdd(alterClause, olapTable);
        String targetIndexName = alterClause.getRollupName();
        checkIndexExists(olapTable, targetIndexName);

        Set<String> newColNameSet = Sets.newHashSet();
        for (Column column : columns) {
            newColNameSet.add(column.getName());
        }

        String baseIndexName = olapTable.getName();
        checkAssignedTargetIndexName(baseIndexName, targetIndexName);

        long baseIndexMetaId = olapTable.getBaseIndexMetaId();
        long targetIndexMetaId = -1L;
        if (targetIndexName != null) {
            targetIndexMetaId = olapTable.getIndexMetaIdByName(targetIndexName);
        }

        //for new table calculate column unique id
        if (olapTable.getMaxColUniqueId() > Column.COLUMN_UNIQUE_ID_INIT_VALUE) {
            for (Column column : columns) {
                column.setUniqueId(colUniqueIdSupplier.getAsInt());
            }
        }

        boolean isRoutedRangeRewrite = needsRangeRewriteSchemaChange(olapTable, alterClause);
        boolean ligthSchemaChange = olapTable.getUseFastSchemaEvolution();
        if (alterClause.getGeneratedColumnPos() == null) {
            for (Column column : columns) {
                ligthSchemaChange &= addColumnInternal(olapTable, column, null, targetIndexMetaId, baseIndexMetaId,
                        indexMetaIdToSchema, newColNameSet, isRoutedRangeRewrite);
            }
        } else {
            for (int i = columns.size() - 1; i >= 0; --i) {
                Column column = columns.get(i);
                addColumnInternal(olapTable, column, alterClause.getGeneratedColumnPos(),
                        targetIndexMetaId, baseIndexMetaId, indexMetaIdToSchema, newColNameSet, isRoutedRangeRewrite);
                // add a generated column need to rewrite data, can not use light schema change
                ligthSchemaChange = false;
            }
        }
        return ligthSchemaChange;
    }

    /**
     * @param alterClause
     * @param olapTable
     * @param indexMetaIdToSchema
     * @param indexes
     * @return true: can light schema change, false: cannot
     * @throws DdlException
     */
    private boolean processDropColumn(DropColumnClause alterClause, OlapTable olapTable,
                                      Map<Long, LinkedList<Column>> indexMetaIdToSchema, List<Index> indexes)
            throws DdlException {
        boolean fastSchemaEvolution = olapTable.getUseFastSchemaEvolution();
        String dropColName = alterClause.getColName();
        String targetIndexName = alterClause.getRollupName();
        checkIndexExists(olapTable, targetIndexName);

        String baseIndexName = olapTable.getName();
        checkAssignedTargetIndexName(baseIndexName, targetIndexName);

        /*
         * PRIMARY:
         *      Can not drop any key/sort column.
         * UNIQUE:
         *      Can not drop any key column.
         * AGGREGATION:
         *      Can not drop any key column is has value with REPLACE method
         */
        long baseIndexMetaId = olapTable.getBaseIndexMetaId();
        // A routed range-rewrite re-sorts/re-routes all data into a freshly sampled K-tablet shadow
        // index, so the stored boundary values do not need to stay valid -- skip the sort-key touch
        // reject for it (mirrors the MODIFY COLUMN keyness-flip guard above).
        boolean isRoutedRangeRewrite = needsRangeRewriteSchemaChange(olapTable, alterClause);
        if (!isRoutedRangeRewrite) {
            rejectIfTouchesRangeSortKey(olapTable, baseIndexMetaId,
                    "DROP COLUMN", dropColName);
            if (olapTable.isRangeDistribution()) {
                // The column also leaves every other index that has it, or only the named rollup.
                List<Long> rollupMetaIds = targetIndexName == null
                        ? olapTable.getIndexMetaIdListExceptBaseIndex()
                        : List.of(olapTable.getIndexMetaIdByName(targetIndexName));
                for (long indexMetaId : rollupMetaIds) {
                    if (isRangeKeyGuarded(olapTable, indexMetaId)) {
                        rejectIfTouchesRangeSortKey(olapTable, indexMetaId, "DROP COLUMN", dropColName);
                    }
                }
            }
        }
        if (KeysType.PRIMARY_KEYS == olapTable.getKeysType()) {
            List<Column> baseSchema = indexMetaIdToSchema.get(baseIndexMetaId);
            boolean isKey = baseSchema.stream().anyMatch(c -> c.isKey() && c.getName().equalsIgnoreCase(dropColName));
            if (isKey) {
                throw new DdlException("Can not drop key column in primary data model table");
            }
            fastSchemaEvolution &= !isKey;
            MaterializedIndexMeta indexMeta = olapTable.getIndexMetaByMetaId(baseIndexMetaId);
            if (indexMeta.getSortKeyIdxes() != null) {
                for (Integer sortKeyIdx : indexMeta.getSortKeyIdxes()) {
                    if (indexMeta.getSchema().get(sortKeyIdx).getName().equalsIgnoreCase(dropColName)) {
                        throw new DdlException("Can not drop sort column in primary data model table");
                    }
                }
            }
        } else if (KeysType.UNIQUE_KEYS == olapTable.getKeysType()) {
            List<Column> baseSchema = indexMetaIdToSchema.get(baseIndexMetaId);
            boolean isKey = baseSchema.stream().anyMatch(c -> c.isKey() && c.getName().equalsIgnoreCase(dropColName));
            fastSchemaEvolution &= !isKey;
            if (isKey) {
                throw new DdlException("Can not drop key column in Unique data model table");
            }
        } else if (KeysType.AGG_KEYS == olapTable.getKeysType()) {
            if (null == targetIndexName) {
                // drop column in base table
                List<Column> baseSchema = indexMetaIdToSchema.get(baseIndexMetaId);
                boolean isKey = baseSchema.stream().anyMatch(c -> c.isKey() && c.getName().equalsIgnoreCase(dropColName));
                fastSchemaEvolution &= !isKey;
                boolean hasReplaceColumn = baseSchema.stream().map(Column::getAggregationType)
                        .anyMatch(agg -> agg == AggregateType.REPLACE || agg == AggregateType.REPLACE_IF_NOT_NULL);
                if (isKey && hasReplaceColumn) {
                    throw new DdlException("Can not drop key column when table has value column with REPLACE aggregation method");
                }
            } else {
                // drop column in rollup and base index
                long targetIndexMetaId = olapTable.getIndexMetaIdByName(targetIndexName);
                List<Column> targetIndexSchema = indexMetaIdToSchema.get(targetIndexMetaId);
                boolean isKey = targetIndexSchema.stream().anyMatch(c -> c.isKey() && c.getName().equalsIgnoreCase(dropColName));
                fastSchemaEvolution &= !isKey;
                boolean hasReplaceColumn = targetIndexSchema.stream().map(Column::getAggregationType)
                        .anyMatch(agg -> agg == AggregateType.REPLACE || agg == AggregateType.REPLACE_IF_NOT_NULL);
                if (isKey && hasReplaceColumn) {
                    throw new DdlException(
                            "Can not drop key column when rollup has value column with REPLACE aggregation method");
                }
            }
        } else if (KeysType.DUP_KEYS == olapTable.getKeysType()) {
            List<Column> baseSchema = indexMetaIdToSchema.get(baseIndexMetaId);
            for (Column column : baseSchema) {
                if (column.isKey() && column.getName().equalsIgnoreCase(dropColName)) {
                    fastSchemaEvolution = false;
                    break;
                }
            }
        }

        Column droppedColumn = olapTable.getColumn(dropColName);
        // Remove all Index that contains a column with the name dropColName.
        if (droppedColumn != null) {
            indexes.removeIf(index -> index.getColumns()
                    .stream()
                    .anyMatch(c -> c.equalsIgnoreCase(droppedColumn.getColumnId())));
        }

        if (targetIndexName == null) {
            // if not specify rollup index, column should be dropped from both base and rollup indexes.
            LinkedList<Column> columns = indexMetaIdToSchema.get(baseIndexMetaId);
            Iterator<Column> columnIterator = columns.iterator();
            boolean removed = false;
            while (columnIterator.hasNext()) {
                Column column = columnIterator.next();
                if (column.getName().equalsIgnoreCase(dropColName)) {
                    columnIterator.remove();
                    removed = true;
                    if (column.isKey()) {
                        fastSchemaEvolution = false;
                    }
                }
            }

            if (!removed) {
                throw new DdlException("Column does not exists: " + dropColName);
            }

            for (Long indexMetaId : olapTable.getIndexMetaIdListExceptBaseIndex()) {
                columns = indexMetaIdToSchema.get(indexMetaId);
                columnIterator = columns.iterator();
                while (columnIterator.hasNext()) {
                    Column column = columnIterator.next();
                    if (column.getName().equalsIgnoreCase(dropColName)) {
                        columnIterator.remove();
                        if (column.isKey()) {
                            fastSchemaEvolution = false;
                        }
                    }
                }
            }
        } else {
            // if specify rollup index, only drop column from specified rollup index
            long targetIndexMetaId = olapTable.getIndexMetaIdByName(targetIndexName);
            LinkedList<Column> columns = indexMetaIdToSchema.get(targetIndexMetaId);
            Iterator<Column> columnIterator = columns.iterator();
            boolean removed = false;
            while (columnIterator.hasNext()) {
                Column column = columnIterator.next();
                if (column.getName().equalsIgnoreCase(dropColName)) {
                    columnIterator.remove();
                    removed = true;
                    if (column.isKey()) {
                        fastSchemaEvolution = false;
                    }
                }
            }

            if (!removed) {
                throw new DdlException("Column does not exists: " + dropColName);
            }
        }
        return fastSchemaEvolution;
    }

    // Get specified type of modfyColumn according to nestFieldName
    // Only support Struct column right now. If the column is array column, the element type must be struct and
    // we will use '[*]' to represent all elements in the array
    // The nestedFieldName stores field names hierarchically. When searching, follow the nestedFieldName step by step.
    // e.g.
    //   column: Struct<c1 int, c2 Struct<c3 int, c4 Array<Struct<c5 int, c6 int>>>>
    //   1. nestedFieldName: {c1}
    //            Find `c1` and return Type INT
    //   2. nestedFieldName: {c2, c3}
    //            Find `c3` and return Type INT
    //   3. nestedFieldName: {c2, c4, [*]}
    //            Find element in `c4` and return Type Struct<INT, INT>
    //   3. nestedFieldName: {c2, c4, [*], c6}
    //            Find `c6` and return Type INT
    private Type getModifiedType(Column modifyColumn, List<String> nestedFieldName) throws DdlException {
        Type modifyFieldType = modifyColumn.getType();
        String modifyFieldName = modifyColumn.getName();

        if (nestedFieldName != null && !nestedFieldName.isEmpty()) {
            Function<Map.Entry<Type, String>, Type> getFieldType = entry -> {
                Type fieldType = entry.getKey();
                String name = entry.getValue();
                if (fieldType.isStructType()) {
                    StructField field = ((StructType) fieldType).getField(name);
                    if (field == null) {
                        return null;
                    } else {
                        return field.getType();
                    }
                } else {
                    return ((ArrayType) fieldType).getItemType();
                }
            };

            modifyFieldType = modifyColumn.getType();
            for (int i = 0; i < nestedFieldName.size(); i++) {
                Map.Entry<Type, String> entry = new SimpleEntry<>(modifyFieldType, nestedFieldName.get(i));
                modifyFieldType = getFieldType.apply(entry);
                if (modifyFieldType == null) {
                    throw new DdlException("Field[" + nestedFieldName.get(i) + "] not exist in Field[" + modifyFieldName + "]");
                }
                modifyFieldName = nestedFieldName.get(i);
                if (!modifyFieldType.isStructType() && !modifyFieldType.isArrayType()) {
                    throw new DdlException("Field " + modifyFieldName + " is invalid, add/drop field only support for Struct");
                }
            }
        }

        return modifyFieldType;
    }

    /**
     * @param alterClause
     * @param olapTable
     * @param indexMetaIdToSchema
     * @param id
     * @return void
     * @throws DdlException
     */
    private void processAddField(AddFieldClause alterClause, OlapTable olapTable,
                                 Map<Long, LinkedList<Column>> indexMetaIdToSchema,
                                 int id, List<Index> indexes) throws DdlException {
        String modifyColumnName = alterClause.getColName();

        // Struct column can not be key column or sort key column right now. 
        long baseIndexMetaId = olapTable.getBaseIndexMetaId();
        List<Column> baseSchema = indexMetaIdToSchema.get(baseIndexMetaId);
        Optional<Column> col = baseSchema.stream().filter(c -> c.getName().equalsIgnoreCase(modifyColumnName)).findFirst();
        if (!col.isPresent()) {
            throw new DdlException("Column[" + modifyColumnName + "] not exists");
        }
        // we will modify the field type of col, so we deep copy a new modifyColumn to prevent corrupt memory
        Column modifyColumn = col.get().deepCopy();
        if (!modifyColumn.getType().isStructType() && !modifyColumn.getType().isArrayType()) {
            throw new DdlException("Column[" + modifyColumnName + "] type is invalid, add field only support Struct");
        }

        List<String> nestedParentFieldNames = alterClause.getNestedParentFieldNames();
        Type modifyFieldType = getModifiedType(modifyColumn, nestedParentFieldNames);
        String modifyFieldName = null;
        // If nestedParentFieldNames is empty, this means we add a new field directly to this column. 
        // Otherwise, it means adding a new field to the specified field within the column.
        // But the specified field type must be Struct.
        if (nestedParentFieldNames == null || nestedParentFieldNames.isEmpty()) {
            modifyFieldName = modifyColumn.getName();
        } else {
            modifyFieldName = nestedParentFieldNames.get(nestedParentFieldNames.size() - 1);
        }
        if (!modifyFieldType.isStructType()) {
            throw new DdlException("Field " + modifyFieldName + " is invalid, add field only support for Struct");
        }

        // Remove all Index that contains a column with the name modifyColumnName
        indexes.removeIf(index -> index.getColumns().stream().anyMatch(c -> c.equalsIgnoreCase(col.get().getColumnId())));
        // Add new field into the pecified field. If no `fieldPos`, the new field will be added to the end.
        StructType oriFieldType = ((StructType) modifyFieldType);
        String fieldName = alterClause.getFieldName();
        Type fieldType = alterClause.getType();
        StructField addField = new StructField(fieldName, id, fieldType, null);
        ColumnPosition fieldPos = alterClause.getFieldPos();
        ArrayList<StructField> oriFields = oriFieldType.getFields();
        int posIndex = -1;
        if (fieldPos != null) {
            if (fieldPos.isFirst()) {
                posIndex = 0;
            } else {
                if (oriFieldType.getField(fieldPos.getLastCol()) == null) {
                    throw new DdlException("Field[" + fieldPos.getLastCol() + "] is not exist in Field[" + modifyFieldName + "]");
                }
                posIndex = oriFieldType.getFieldPos(fieldPos.getLastCol()) + 1;
            }
        } else {
            posIndex = oriFields.size();
        }

        // update the modifyColumn int index schema.
        ArrayList<StructField> fields = new ArrayList<>();
        for (StructField field : oriFieldType.getFields()) {
            fields.add(field);
        }
        fields.add(posIndex, addField);
        oriFieldType.updateFields(fields);
        for (Map.Entry<Long, LinkedList<Column>> entry : indexMetaIdToSchema.entrySet()) {
            List<Column> modIndexSchema = entry.getValue();
            Optional<Column> oneCol = modIndexSchema.stream().filter(c -> c.nameEquals(modifyColumnName, true)).findFirst();
            if (!oneCol.isPresent()) {
                continue;
            } else {
                int idx = modIndexSchema.indexOf(oneCol.get());
                modIndexSchema.set(idx, modifyColumn);
            }
        }
    }

    /**
     * @param alterClause
     * @param olapTable
     * @param indexMetaIdToSchema
     * @return void
     * @throws DdlException
     */
    private void processDropField(DropFieldClause alterClause, OlapTable olapTable,
                                  Map<Long, LinkedList<Column>> indexMetaIdToSchema,
                                  List<Index> indexes) throws DdlException {
        String modifyColumnName = alterClause.getColName();

        // Struct column can not be key column or sort key column right now. 
        long baseIndexMetaId = olapTable.getBaseIndexMetaId();
        List<Column> baseSchema = indexMetaIdToSchema.get(baseIndexMetaId);
        Optional<Column> col = baseSchema.stream().filter(c -> c.getName().equalsIgnoreCase(modifyColumnName)).findFirst();
        if (!col.isPresent()) {
            throw new DdlException("Column[" + modifyColumnName + "] not exists");
        }
        // we will modify the field type of col, so we deep copy a new modifyColumn to prevent corrupt memory
        Column modifyColumn = col.get().deepCopy();
        if (!modifyColumn.getType().isStructType() && !modifyColumn.getType().isArrayType()) {
            throw new DdlException("Column[" + modifyColumnName + "] type is invalid, drop field only support Struct");
        }

        // If nestedFieldName is empty, this means we drop a field directly from this column. 
        // Otherwise, it means dropping a field from the specified field within the column.
        // But the specified field type must be Struct.
        List<String> nestedFieldName = alterClause.getNestedParentFieldNames();
        Type modifyFieldType = getModifiedType(modifyColumn, nestedFieldName);
        String modifyFieldName = null;
        if (nestedFieldName == null || nestedFieldName.isEmpty()) {
            modifyFieldName = modifyColumn.getName();
        } else {
            modifyFieldName = nestedFieldName.get(nestedFieldName.size() - 1);
        }
        if (!modifyFieldType.isStructType()) {
            throw new DdlException("Field " + modifyFieldName + " is invalid, drop field only support for Struct");
        }

        StructType oriFieldType = ((StructType) modifyFieldType);
        String dropFieldName = alterClause.getFieldName();
        if (oriFieldType.getField(dropFieldName) == null) {
            throw new DdlException("Field[" + dropFieldName + "] is not exist in Field[" + modifyFieldName + "]");
        }

        // Remove all Index that contains a column with the name modifyColumnName
        indexes.removeIf(index -> index.getColumns().stream().anyMatch(c -> c.equalsIgnoreCase(col.get().getColumnId())));
        // remove the dropped field from fields and update StructFields
        ArrayList<StructField> fields = new ArrayList<>();
        for (StructField field : oriFieldType.getFields()) {
            if (field.getName().equalsIgnoreCase(dropFieldName)) {
                continue;
            }
            fields.add(field);
        }
        if (fields.isEmpty()) {
            throw new DdlException("Field[" + dropFieldName + "] is the last field of column[" + modifyColumnName +
                    "], can not drop any more.");
        }
        oriFieldType.updateFields(fields);

        // update the modifyColumn int index schema.
        for (Map.Entry<Long, LinkedList<Column>> entry : indexMetaIdToSchema.entrySet()) {
            List<Column> modIndexSchema = entry.getValue();
            Optional<Column> oneCol = modIndexSchema.stream().filter(c -> c.nameEquals(modifyColumnName, true)).findFirst();
            if (!oneCol.isPresent()) {
                continue;
            } else {
                int idx = modIndexSchema.indexOf(oneCol.get());
                modIndexSchema.set(idx, modifyColumn);
            }
        }
    }

    private void fillKeyAndAggregationTypeForModColumn(OlapTable olapTable, Column modColumn) {
        if (KeysType.PRIMARY_KEYS == olapTable.getKeysType()) {
            Column baseColumn = olapTable.getBaseColumn(modColumn.getName());
            if (baseColumn != null) {
                if (baseColumn.isKey()) {
                    // backward compatibility: if user does not specify key attribute in modify column clause for pk table,
                    // we will keep it as a key column which is the same as before.
                    modColumn.setIsKey(baseColumn.isKey());
                }
                modColumn.setAggregationType(baseColumn.getAggregationType(), baseColumn.isAggregationTypeImplicit());
            }
        } else if (KeysType.AGG_KEYS == olapTable.getKeysType()) {
            if (null == modColumn.getAggregationType()) {
                // in aggregate key table, no aggregation method indicate key column
                modColumn.setIsKey(true);
            }
        } else if (KeysType.UNIQUE_KEYS == olapTable.getKeysType()) {
            if (!modColumn.isKey() && null == modColumn.getAggregationType()) {
                modColumn.setAggregationType(AggregateType.REPLACE, true);
            }
        } else {
            if (!modColumn.isKey() && null == modColumn.getAggregationType()) {
                modColumn.setAggregationType(AggregateType.NONE, true);
            }
        }
    }

    // Returns true when the MODIFY COLUMN clause changes nothing but the column comment, so it can take the
    // lightweight ModifyColumnComment path instead of spawning a schema change job.
    private boolean isCommentOnlyModification(ModifyColumnClause alterClause, OlapTable olapTable) {
        // Repositioning the column, targeting a rollup, or carrying column properties is a real change.
        if (alterClause.getColPos() != null || alterClause.getRollupName() != null
                || (alterClause.getProperties() != null && !alterClause.getProperties().isEmpty())) {
            return false;
        }
        Column modColumn = buildColumnForModify(alterClause.getColumnDef(), olapTable);
        Column oriColumn = olapTable.getBaseColumn(modColumn.getName());
        if (oriColumn == null) {
            // Leave the "column does not exist" error to processModifyColumn.
            return false;
        }
        fillKeyAndAggregationTypeForModColumn(olapTable, modColumn);
        return oriColumn.equalsIgnoreComment(modColumn) && !Objects.equals(oriColumn.getComment(), modColumn.getComment());
    }

    // User can modify column type and column position
    private boolean processModifyColumn(ModifyColumnClause alterClause, OlapTable olapTable,
                                        Map<Long, LinkedList<Column>> indexMetaIdToSchema,
                                        Map<Long, Set<String>> alterIndexMetaIdToIncrVarcharLenColNames)
            throws DdlException {
        // The fast schema evolution mechanism is only supported for modified columns in shared data mode.
        // But fast schema evolution for widening varchar length can be performed in both shared data and share nothing.
        boolean fastSchemaEvolution = RunMode.isSharedDataMode() && olapTable.getUseFastSchemaEvolution();
        Column modColumn = buildColumnForModify(alterClause.getColumnDef(), olapTable);
        if (KeysType.PRIMARY_KEYS == olapTable.getKeysType()) {
            Column baseColumn = olapTable.getBaseColumn(modColumn.getName());
            if (baseColumn != null && baseColumn.isKey()) {
                if (!isVarcharLengthIncrease(baseColumn, modColumn)) {
                    throw new DdlException(
                        "Can not modify key column: " + modColumn.getName() +
                            " for primary key table except for increasing varchar length");
                }
                if (modColumn.isAllowNull()) {
                    throw new DdlException("primary key column[" + modColumn.getName() + "] cannot be nullable");
                }
            }

            MaterializedIndexMeta indexMeta = olapTable.getIndexMetaByMetaId(olapTable.getBaseIndexMetaId());
            if (indexMeta.getSortKeyIdxes() != null) {
                for (Integer sortKeyIdx : indexMeta.getSortKeyIdxes()) {
                    if (indexMeta.getSchema().get(sortKeyIdx).getName().equalsIgnoreCase(modColumn.getName())) {
                        if (!isVarcharLengthIncrease(indexMeta.getSchema().get(sortKeyIdx), modColumn)) {
                            throw new DdlException(
                                "Can not modify sort column in primary data model table except for increasing varchar length");
                        }
                    }
                }
            }
        } else if (KeysType.AGG_KEYS == olapTable.getKeysType()) {
            if (modColumn.isKey() && null != modColumn.getAggregationType()) {
                throw new DdlException("Can not assign aggregation method on key column: " + modColumn.getName());
            } else if (null == modColumn.getAggregationType()) {
                Preconditions.checkArgument(modColumn.getType().isScalarType());
            }
        } else if (KeysType.UNIQUE_KEYS == olapTable.getKeysType()) {
            if (null != modColumn.getAggregationType()) {
                throw new DdlException("Can not assign aggregation method on column in Unique data model table: " +
                        modColumn.getName());
            }
        } else {
            if (null != modColumn.getAggregationType()) {
                throw new DdlException("Can not assign aggregation method on column in Duplicate data model table: " +
                        modColumn.getName());
            }
        }
        fillKeyAndAggregationTypeForModColumn(olapTable, modColumn);

        if (!modColumn.isGeneratedColumn() && olapTable.hasGeneratedColumn()) {
            for (Column column : olapTable.getFullSchema()) {
                if (!column.isGeneratedColumn()) {
                    continue;
                }
                List<SlotRef> slots = column.getGeneratedColumnRef(olapTable.getIdToColumn());
                for (SlotRef slot : slots) {
                    if (slot.getColumnName().equals(modColumn.getName())) {
                        throw new DdlException("Do not support modify column: " + modColumn.getName() +
                                ", because it associates with the generated column");
                    }
                }
            }
        }

        ColumnPosition columnPos = alterClause.getColPos();
        String targetIndexName = alterClause.getRollupName();
        checkIndexExists(olapTable, targetIndexName);

        String baseIndexName = olapTable.getName();
        checkAssignedTargetIndexName(baseIndexName, targetIndexName);

        if (targetIndexName != null && columnPos == null) {
            throw new DdlException("Do not need to specify index name when just modifying column type");
        }

        String indexNameForFindingColumn = targetIndexName;
        if (indexNameForFindingColumn == null) {
            indexNameForFindingColumn = baseIndexName;
        }

        long indexMetaIdForFindingColumn = olapTable.getIndexMetaIdByName(indexNameForFindingColumn);

        // find modified column
        List<Column> schemaForFinding = indexMetaIdToSchema.get(indexMetaIdForFindingColumn);
        String newColName = modColumn.getName();
        boolean hasColPos = (columnPos != null && !columnPos.isFirst());
        boolean found = false;
        boolean typeChanged = false;
        int modColIndex = -1;
        int lastColIndex = -1;
        for (int i = 0; i < schemaForFinding.size(); i++) {
            Column col = schemaForFinding.get(i);
            if (col.getName().equalsIgnoreCase(newColName)) {
                modColIndex = i;
                found = true;
                if (!col.equals(modColumn)) {
                    typeChanged = true;
                }
            }
            if (hasColPos) {
                if (col.getName().equalsIgnoreCase(columnPos.getLastCol())) {
                    lastColIndex = i;
                }
            } else {
                // save the last Key position
                if (col.isKey()) {
                    lastColIndex = i;
                }
            }
        }
        // mod col not find
        if (!found) {
            throw new DdlException("Column[" + newColName + "] does not exists");
        }

        // last col not find
        if (hasColPos && lastColIndex == -1) {
            throw new DdlException("Column[" + columnPos.getLastCol() + "] does not exists");
        }

        // check if add to first
        if (columnPos != null && columnPos.isFirst()) {
            lastColIndex = -1;
            hasColPos = true;
        }

        Column oriColumn = schemaForFinding.get(modColIndex);

        for (Index index : olapTable.getIndexes()) {
            if (index.getIndexType() == IndexDef.IndexType.GIN) {
                if (index.getColumns().contains(oriColumn.getColumnId()) &&
                        !modColumn.getType().isStringType()) {
                    throw new DdlException("Cannot modify a column with GIN into non-string type");
                }
            } else if (index.getIndexType() == IndexType.VECTOR) {
                if (index.getColumns().contains(oriColumn.getColumnId()) && modColumn.getType() != oriColumn.getType()) {
                    throw new DdlException("Cannot modify a column with VECTOR index");
                }
            }
        }

        if (oriColumn.isAutoIncrement()) {
            throw new DdlException("Can't not modify a AUTO_INCREMENT column");
        }

        // retain old column name
        modColumn.setName(oriColumn.getName());
        modColumn.setColumnId(oriColumn.getColumnId());
        modColumn.setUniqueId(oriColumn.getUniqueId());

        if (!oriColumn.isGeneratedColumn() && modColumn.isGeneratedColumn()) {
            throw new DdlException("Can not modify a non-generated column to a generated column");
        }

        if (oriColumn.isGeneratedColumn() && !modColumn.isGeneratedColumn()) {
            throw new DdlException("Can not modify a generated column to a non-generated column");
        }

        // handle the move operation in 'indexForFindingColumn' if has
        if (hasColPos) {
            // move col
            if (lastColIndex > modColIndex) {
                schemaForFinding.add(lastColIndex + 1, modColumn);
                schemaForFinding.remove(modColIndex);
            } else if (lastColIndex < modColIndex) {
                schemaForFinding.remove(modColIndex);
                schemaForFinding.add(lastColIndex + 1, modColumn);
            } else {
                throw new DdlException("Column[" + columnPos.getLastCol() + "] modify position is invalid");
            }
        } else {
            schemaForFinding.set(modColIndex, modColumn);
        }

        List<Column> otherIndexModifiedColumn = new ArrayList<>();
        // check if column being mod
        List<Long> otherIndexMetaIds = new ArrayList<>();
        if (!modColumn.equals(oriColumn)) {
            // column is mod. we have to mod this column in all indices

            // handle other indices
            // 1 find other indices which contain this column
            for (Map.Entry<Long, List<Column>> entry : olapTable.getIndexMetaIdToSchema().entrySet()) {
                if (entry.getKey() == indexMetaIdForFindingColumn) {
                    // skip the index we used to find column. it has been handled before
                    continue;
                }
                List<Column> schema = entry.getValue();
                for (Column column : schema) {
                    if (column.getName().equalsIgnoreCase(modColumn.getName())) {
                        otherIndexMetaIds.add(entry.getKey());
                        break;
                    }
                }
            }

            String originalModColumnName = modColumn.getName();
            if (typeChanged) {
                /*
                 * In new alter table process (AlterJobV2), any modified columns are treated as new columns.
                 * But the modified columns' name does not changed. So in order to distinguish this, we will add
                 * a prefix in the name of these modified columns.
                 * This prefix only exist during the schema change process. Once the schema change is finished,
                 * it will be removed.
                 *
                 * After adding this prefix, modify a column is just same as 'add' a column.
                 *
                 * And if the column type is not changed, the same column name is still to the same column type,
                 * so no need to add prefix.
                 */
                modColumn.setName(SHADOW_NAME_PREFIX + originalModColumnName);
            }

            if (KeysType.AGG_KEYS == olapTable.getKeysType() || KeysType.UNIQUE_KEYS == olapTable.getKeysType() ||
                    KeysType.PRIMARY_KEYS == olapTable.getKeysType()) {
                for (Long otherIndexMetaId : otherIndexMetaIds) {
                    List<Column> otherIndexSchema = indexMetaIdToSchema.get(otherIndexMetaId);
                    modColIndex = -1;
                    for (int i = 0; i < otherIndexSchema.size(); i++) {
                        if (otherIndexSchema.get(i).getName().equalsIgnoreCase(originalModColumnName)) {
                            modColIndex = i;
                            break;
                        }
                    }
                    Preconditions.checkState(modColIndex != -1);
                    // replace the old column
                    otherIndexSchema.set(modColIndex, modColumn);
                } //  end for other indices
            } else {
                // DUPLICATE data model has a little
                for (Long otherIndexMetaId : otherIndexMetaIds) {
                    List<Column> otherIndexSchema = indexMetaIdToSchema.get(otherIndexMetaId);
                    modColIndex = -1;
                    for (int i = 0; i < otherIndexSchema.size(); i++) {
                        if (otherIndexSchema.get(i).getName().equalsIgnoreCase(originalModColumnName)) {
                            modColIndex = i;
                            break;
                        }
                    }

                    Preconditions.checkState(modColIndex != -1);
                    // replace the old column
                    Column oldCol = otherIndexSchema.get(modColIndex);
                    Column otherCol = new Column(modColumn);
                    otherCol.setIsKey(oldCol.isKey());
                    if (null != oldCol.getAggregationType()) {
                        otherCol.setAggregationType(oldCol.getAggregationType(), oldCol.isAggregationTypeImplicit());
                    } else {
                        otherCol.setAggregationType(null, oldCol.isAggregationTypeImplicit());
                    }
                    otherIndexModifiedColumn.add(otherCol);
                    otherIndexSchema.set(modColIndex, otherCol);
                }
            }
        } // end for handling other indices

        boolean isVarcharLengthIncrease = isVarcharLengthIncrease(oriColumn, modColumn);
        boolean isOnlyDifferentFromColumnType = hasOnlyTypeChangeForVarcharLengthFastPath(oriColumn, modColumn);

        boolean keyOrderChanged = false;
        if (modColumn.isKey() && oriColumn.isKey()) {
            List<String> oldKeyColumns =
                    olapTable.getBaseSchema().stream().
                        filter(Column::isKey).map(Column::getName).collect(Collectors.toList());
            List<String> newKeyColumns =
                    schemaForFinding.stream().filter(Column::isKey).
                        map(c -> Column.removeNamePrefix(c.getName())).collect(Collectors.toList());
            keyOrderChanged = !oldKeyColumns.equals(newKeyColumns);
        } // sort key need not be considered here, because modify column can not change the order of sort key

        // The fast-schema-evolution path is available when FSE is enabled for this
        // run mode and the modify does not reorder the key columns.
        boolean fastSchemaEvolutionEligible =
                (fastSchemaEvolution || (!RunMode.isSharedDataMode() && olapTable.getUseFastSchemaEvolution()))
                        && !keyOrderChanged;

        // Range-distribution per-tablet boundaries are stored as tuples in sort-key
        // space, so a modify that changes the bytes a sort-key column was recorded
        // under (type change, shrink, reposition, key reorder) invalidates them.
        // A VARCHAR widen is the exception: it keeps those bytes identical, so it is
        // range-safe whichever job runs it -- the sync/async fast-schema-evolution
        // job, or even the heavy createJob shadow-mirror, which copies ranges verbatim.
        // The fast-schema-evolution conditions below therefore only scope the bypass to
        // a fast-schema-evolution table (and keep it cheap); they are not a correctness
        // requirement -- only !keyOrderChanged is, since a key reorder shifts the sort key.
        if (olapTable.isRangeDistribution()) {
            // A keyness flip (value <-> key) changes the key column set, which shifts
            // the key-derived range sort key on AGG/UNIQUE tables and on tables without
            // an explicit ORDER BY, even when the column itself is not in the sort key.
            // On shared-data tables an eligible keyness flip that shifts the range sort key is
            // routed to LakeRangeRewriteSchemaChangeJob (handled in analyzeAndCreateJob); the
            // throw is kept for every other case.
            boolean isRoutedRangeRewrite = needsRangeRewriteSchemaChange(olapTable, alterClause);
            if (oriColumn.isKey() != modColumn.isKey() && !isRoutedRangeRewrite) {
                throw new DdlException("MODIFY COLUMN that changes keyness is not supported on tables with " +
                        "range distribution, because adding to or removing from the key column set shifts the " +
                        "range sort key on AGG/UNIQUE tables and on tables without explicit ORDER BY. Column: " +
                        newColName);
            }
            boolean fastPathVarcharWiden = columnPos == null
                    && isOnlyDifferentFromColumnType && isVarcharLengthIncrease
                    && fastSchemaEvolutionEligible;
            // A routed range-rewrite re-sorts/re-routes all data into a freshly sampled K-tablet
            // shadow index, so the stored boundary values do not need to stay valid -- skip the
            // sort-key touch reject for it.
            if (!fastPathVarcharWiden && !isRoutedRangeRewrite) {
                if (isRangeKeyGuarded(olapTable, indexMetaIdForFindingColumn)) {
                    rejectIfTouchesRangeSortKey(olapTable, indexMetaIdForFindingColumn, "MODIFY COLUMN", newColName);
                }
                // The change also reaches every other index that has the column.
                for (long otherIndexMetaId : otherIndexMetaIds) {
                    if (isRangeKeyGuarded(olapTable, otherIndexMetaId)) {
                        rejectIfTouchesRangeSortKey(olapTable, otherIndexMetaId, "MODIFY COLUMN", newColName);
                    }
                }
            }
        }

        alterIndexMetaIdToIncrVarcharLenColNames.putIfAbsent(indexMetaIdForFindingColumn, Sets.newHashSet());
        for (long otherIndexMetaId : otherIndexMetaIds) {
            alterIndexMetaIdToIncrVarcharLenColNames.putIfAbsent(otherIndexMetaId, Sets.newHashSet());
        }
        if (isOnlyDifferentFromColumnType && isVarcharLengthIncrease) {
            alterIndexMetaIdToIncrVarcharLenColNames.get(indexMetaIdForFindingColumn).add(
                    Column.removeNamePrefix(modColumn.getName()));
            for (long otherIndexMetaId : otherIndexMetaIds) {
                alterIndexMetaIdToIncrVarcharLenColNames.get(otherIndexMetaId).add(
                        Column.removeNamePrefix(modColumn.getName()));
            }
            // This specified modify column can be perform by fast path for share nothing mode
            if (fastSchemaEvolutionEligible) {
                // In this special case, we can use fast schema evolution bypassing the key and index check.
                return true;
            }
        } else {
            alterIndexMetaIdToIncrVarcharLenColNames.get(indexMetaIdForFindingColumn).remove(
                    Column.removeNamePrefix(modColumn.getName()));
            for (long otherIndexMetaId : otherIndexMetaIds) {
                alterIndexMetaIdToIncrVarcharLenColNames.get(otherIndexMetaId).remove(
                        Column.removeNamePrefix(modColumn.getName()));
            }
        }

        if (keyOrderChanged && KeysType.PRIMARY_KEYS == olapTable.getKeysType()) {
            // exception for pk order change
            throw new DdlException("Can not reorder pk keys by modify column");
        } // non pk key order change will be charged by other rule, not throw exception here
        // which is meet the previous behavior

        // fast schema evolution supports the conversion of scalar types to decimal types, but does not support the conversion
        // of decimal types to other scale types, due to the fact that the precision and scale of the decimal are not recorded
        // in the segment file
        if (modColumn.isKey() || !modColumn.getType().isScalarType()
                || oriColumn.isKey()
                || !oriColumn.getType().isScalarType()
                || oriColumn.getType().isDecimalOfAnyVersion()
                || oriColumn.isGeneratedColumn()) {
            return false;
        }
        for (Column column : otherIndexModifiedColumn) {
            if (column.isKey()) {
                return false;
            }
        }

        // JSON has no zonemap, so canReuseZonemapIndex() below trivially returns true for it and would let
        // JSON -> CHAR/VARCHAR take the fast path. That conversion must not skip the rewrite: the stored JSON
        // text can be longer than the target string length, and only the rewrite path validates it. Taking the
        // fast path leaves oversized values behind an undersized schema, which later breaks compaction with
        // "string length(N) > limit(M)" forever. Fall back to the rewrite path so the length check can run.
        if (oriColumn.getType().isJsonType() && modColumn.getType().getPrimitiveType().isCharFamily()) {
            return false;
        }

        // Not need for widen varchar length
        if (!SchemaChangeTypeCompatibility.canReuseZonemapIndex(oriColumn.getType(), modColumn.getType())) {
            return false;
        }

        // Check whether manually created indexes support fast schema evolution. The rules are as follows:
        // 1. The index can be reused after type conversion, and BE has made necessary changes,
        //    such as casting new type values to old type values before querying the index.
        // 2. The index cannot be reused, and BE has made changes to skip it during queries.
        // 3. Not need for widen varchar length
        // Currently, BLOOMFILTER and NGRAMBF indexes use rule 2 to support fast schema evolution. BE-side changes
        // for other indexes are not yet ready, so fast schema change is temporarily disabled for them. This feature
        // will be gradually enabled for these indexes once BE support is in place.
        List<Index> existedIndexes = olapTable.getIndexes();
        for (Index index : existedIndexes) {
            if (index.getColumns().contains(oriColumn.getColumnId())) {
                if (index.getIndexType() != IndexDef.IndexType.NGRAMBF) {
                    return false;
                }
            }
        }

        return fastSchemaEvolution;
    }

    protected void processModifyColumnComment(ModifyColumnCommentClause alterClause, Database db, OlapTable olapTable,
                                        Map<Long, LinkedList<Column>> indexMetaIdToSchema) throws DdlException {
        String modifyColumnName = alterClause.getColumnName();
        String comment = alterClause.getComment();
        if (comment == null) {
            throw new DdlException("Comment is null");
        }
        // find modified column
        long baseIndexMetaId = olapTable.getBaseIndexMetaId();
        List<Column> modIndexSchema = indexMetaIdToSchema.get(baseIndexMetaId);
        // update column comment from schemaForFinding
        Optional<Column> oneCol = modIndexSchema.stream().filter(c -> c.nameEquals(modifyColumnName, true)).findFirst();
        if (!oneCol.isPresent()) {
            throw new DdlException("Column[" + modifyColumnName + "] does not exists");
        } else {
            ModifyColumnCommentLog log = new ModifyColumnCommentLog(db.getId(), olapTable.getId(), modifyColumnName, comment);
            GlobalStateMgr.getCurrentState().getEditLog().logModifyColumnComment(log, wal -> {
                oneCol.get().setComment(comment);
            });
        }
    }


    // Because modifying the sort key columns and reordering table schema use the same syntax(Alter table xxx ORDER BY(...))
    // And reordering table schema need to provide all columns, so we use the number of columns in the alterClause to determine
    // whether it's modifying the sorting columns or reordering the table schema
    private boolean changeSortKeyColumn(ReorderColumnsClause alterClause, OlapTable table) throws DdlException {
        List<String> orderedColumns = alterClause.getColumnsByPos();
        List<Column> baseSchema = table.getBaseSchema();
        return (orderedColumns.size() != baseSchema.size());
    }

    private void processReorderColumn(ReorderColumnsClause alterClause, OlapTable olapTable,
                                      Map<Long, LinkedList<Column>> indexMetaIdToSchema) throws DdlException {
        if (olapTable.getKeysType() == KeysType.PRIMARY_KEYS) {
            throw new DdlException("Primary key table do not support reorder table schema. Please confirm if you want to " +
                    "modify the sorting columns.");
        }
        List<String> orderedColNames = alterClause.getColumnsByPos();
        String targetIndexName = alterClause.getRollupName();
        checkIndexExists(olapTable, targetIndexName);

        String baseIndexName = olapTable.getName();
        checkAssignedTargetIndexName(baseIndexName, targetIndexName);

        if (targetIndexName == null) {
            targetIndexName = baseIndexName;
        }

        long targetIndexMetaId = olapTable.getIndexMetaIdByName(targetIndexName);

        LinkedList<Column> newSchema = new LinkedList<>();
        LinkedList<Column> targetIndexSchema = indexMetaIdToSchema.get(targetIndexMetaId);

        // check and create new ordered column list
        Set<String> colNameSet = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
        for (String colName : orderedColNames) {
            Optional<Column> oneCol = targetIndexSchema.stream().filter(c -> c.getName().equalsIgnoreCase(colName)).findFirst();
            if (!oneCol.isPresent()) {
                throw new DdlException("Column[" + colName + "] not exists");
            }
            if (!colNameSet.add(colName)) {
                throw new DdlException("Duplicated column[" + colName + "]");
            }
            newSchema.add(oneCol.get());
        }
        if (newSchema.size() != targetIndexSchema.size()) {
            throw new DdlException("Reorder stmt should contains all columns");
        }
        // A range rollup's tablet ranges are cut on its own sort key, or on its key columns when it has none.
        // Keeping its own sort key would ignore the requested order, and changing either needs the rollup's
        // tablets to be rebuilt.
        if (olapTable.isRangeDistribution() && targetIndexMetaId != olapTable.getBaseIndexMetaId()) {
            MaterializedIndexMeta targetIndexMeta = olapTable.getIndexMetaByMetaId(targetIndexMetaId);
            if (hasOwnSortKey(targetIndexMeta)) {
                throw new DdlException("Reordering the columns of a rollup that has its own sort key is not "
                        + "supported on tables with range distribution. Index: " + targetIndexName);
            }
            List<String> newKeyColumns = newSchema.stream().filter(Column::isKey).map(Column::getName)
                    .collect(Collectors.toList());
            List<String> curKeyColumns = targetIndexSchema.stream().filter(Column::isKey).map(Column::getName)
                    .collect(Collectors.toList());
            if (targetIndexMeta.getSortKeyIdxes() == null && !newKeyColumns.equals(curKeyColumns)) {
                throw new DdlException("Reordering the key columns of a rollup is not supported on tables with "
                        + "range distribution, because they are the rollup's sort key. Index: " + targetIndexName);
            }
        }
        // A full-column ORDER BY on a cloud-native range-distribution table whose sort key is key-derived
        // (no explicit ORDER BY at creation, so getSortKeyIdxes() == null) reorders the schema and thus the
        // key-derived range sort key. But this plain schema-change job copies each shadow tablet's range
        // verbatim, so the stored boundary tuples stay in the OLD key-column space while the new sort key
        // is the new key order; RangeDistributionPruner (FE) and RangeRouter (BE) then compare new-order
        // key tuples against old-order boundaries -> silent wrong pruning / mis-routed loads. Reject a
        // reorder that permutes the key columns. Changing the sort key via a subset
        // "ALTER TABLE ... ORDER BY (<sort-key columns>)" routes through the range-rewrite path, which
        // re-samples the K-tablet boundaries and is safe.
        if (targetIndexMetaId == olapTable.getBaseIndexMetaId()
                && olapTable.isCloudNativeTable() && olapTable.isRangeDistribution()
                && olapTable.getIndexMetaByMetaId(olapTable.getBaseIndexMetaId()).getSortKeyIdxes() == null) {
            List<String> newKeyOrder = newSchema.stream().filter(Column::isKey)
                    .map(Column::getName).collect(Collectors.toList());
            List<String> curKeyOrder = targetIndexSchema.stream().filter(Column::isKey)
                    .map(Column::getName).collect(Collectors.toList());
            boolean keyOrderChanged = newKeyOrder.size() != curKeyOrder.size();
            for (int i = 0; !keyOrderChanged && i < newKeyOrder.size(); i++) {
                keyOrderChanged = !newKeyOrder.get(i).equalsIgnoreCase(curKeyOrder.get(i));
            }
            if (keyOrderChanged) {
                throw new DdlException("ALTER TABLE ORDER BY that reorders the key columns of a "
                        + "range-distribution table is not supported: it would leave stale tablet range "
                        + "boundaries. Change the sort key with ALTER TABLE ... ORDER BY (<sort-key "
                        + "columns>) instead, which re-samples the tablet layout. Table: " + olapTable.getName());
            }
        }
        // replace the old column list
        indexMetaIdToSchema.put(targetIndexMetaId, newSchema);
    }

    private void processModifySortKeyColumn(ReorderColumnsClause alterClause, OlapTable olapTable,
                                            Map<Long, LinkedList<Column>> indexMetaIdToSchema, List<Integer> sortKeyIdxes,
                                            List<Integer> sortKeyUniqueIds) throws DdlException {
        // On shared-data range tables a sort-key reorder is routed to LakeRangeRewriteSchemaChangeJob
        // (the caller builds the job); compute the new sort key here and skip the reject. Every other
        // range table keeps the existing rejection -- the sort key defines tablet boundaries.
        if (olapTable.isRangeDistribution() && !needsRangeRewriteSchemaChange(olapTable, alterClause)) {
            if (hasNonKeyAutoIncrementColumnOnPrimaryKey(olapTable)) {
                throw new DdlException(
                    "Modifying sort key (ALTER TABLE ... ORDER BY) is not supported on a range-distribution " +
                    "PRIMARY KEY table with a non-key AUTO_INCREMENT column, because a partial update during " +
                    "the rewrite could give a new row a different AUTO_INCREMENT value in the rewritten data.");
            }
            throw new DdlException(
                "Modifying sort key (ALTER TABLE ... ORDER BY) is not " +
                "supported on tables with range distribution, because the " +
                "sort key defines tablet boundaries.");
        }
        LinkedList<Column> targetIndexSchema = indexMetaIdToSchema.get(olapTable.getIndexMetaIdByName(olapTable.getName()));
        // check sort key column list
        Set<String> colNameSet = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);

        boolean useSortKeyUniqueId = true;
        for (String colName : alterClause.getColumnsByPos()) {
            Optional<Column> oneCol = targetIndexSchema.stream().filter(c -> c.getName().equalsIgnoreCase(colName)).findFirst();
            if (!oneCol.isPresent()) {
                throw new DdlException("Column[" + colName + "] not exists");
            }
            if (!colNameSet.add(colName)) {
                throw new DdlException("Duplicated column[" + colName + "]");
            }
            int sortKeyIdx = targetIndexSchema.indexOf(oneCol.get());
            sortKeyIdxes.add(sortKeyIdx);
            if (useSortKeyUniqueId && oneCol.get().getUniqueId() > Column.COLUMN_UNIQUE_ID_INIT_VALUE) {
                sortKeyUniqueIds.add(oneCol.get().getUniqueId());
            } else {
                useSortKeyUniqueId = false;
                sortKeyUniqueIds.clear();
            }
        }

        List<Integer> keyColumnIdxes = new ArrayList<>();
        int columnId = 0;
        for (Column column : targetIndexSchema) {
            if (column.isKey()) {
                keyColumnIdxes.add(columnId);
            }
            columnId++;
        }
        if (olapTable.getKeysType() == KeysType.DUP_KEYS) {
            // A duplicate table's sort key has no key-order limit, but each column is still short-key
            // encoded on the BE, so its type must have a key coder (JSON/complex/floating-point/
            // metric/variant/TIME do not) -- otherwise the BE crashes on rewrite.
            for (int sortKeyIdx : sortKeyIdxes) {
                Column col = targetIndexSchema.get(sortKeyIdx);
                if (!col.getType().canDistributedBy()) {
                    throw new DdlException("Sort key column[" + col.getName() + "] type not supported: "
                            + col.getType().toSql());
                }
            }
        } else if (olapTable.getKeysType() == KeysType.PRIMARY_KEYS) {
            // sort key column of primary key table has type limitation
            for (int sortKeyIdx : sortKeyIdxes) {
                Column col = targetIndexSchema.get(sortKeyIdx);
                Type t = col.getType();
                if (!(t.isBoolean() || t.isIntegerType() || t.isLargeint() || t.isVarchar() || t.isDate() ||
                        t.isDatetime())) {
                    throw new DdlException("Sort key column[" + col.getName() + "] type not supported: " + t +
                            " in PrimaryKey table");
                }
            }
        } else if (olapTable.getKeysType() == KeysType.AGG_KEYS || olapTable.getKeysType() == KeysType.UNIQUE_KEYS) {
            // sort key column must include all key columns and can not have any other columns
            boolean res = new HashSet<>(keyColumnIdxes).equals(new HashSet<>(sortKeyIdxes));
            if (!res) {
                throw new DdlException("The sort columns of " + olapTable.getKeysType().toSql() +
                        " table must be same with key columns");
            }
        } else {
            throw new DdlException("Table type:" + olapTable.getKeysType().toSql() + " does not support sort key column");
        }
    }

    // Validate the definition on a fresh Column before deciding whether its name may be skipped.
    // These checks also apply to IF NOT EXISTS; only checks requiring an actual schema change belong below.
    private boolean prepareAddColumnDefinition(OlapTable olapTable, Column newColumn, long targetIndexMetaId)
            throws DdlException {
        Column.DefaultValueType defaultValueType = newColumn.getDefaultValueType();
        if (defaultValueType != Column.DefaultValueType.CONST && defaultValueType != Column.DefaultValueType.NULL) {
            throw new DdlException("unsupported default expr:" + newColumn.getDefaultExpr().getExpr());
        }

        boolean fastSchemaEvolution = olapTable.getUseFastSchemaEvolution();
        // if column is generated column, need to rewrite table data, so we can not use light schema change
        if (newColumn.isAutoIncrement() || newColumn.isGeneratedColumn()) {
            fastSchemaEvolution = false;
        }

        if (newColumn.getDefaultExpr() != null && newColumn.getDefaultExpr().hasExprObject()) {
            if (!fastSchemaEvolution) {
                throw new DdlException(
                        "Complex type (ARRAY/MAP/STRUCT) default values require fast schema evolution. " +
                                "Table '" + olapTable.getName() + "' has fast_schema_evolution=false. " +
                                "This property can only be set during table creation and cannot be modified later.");
            }
        }

        if (newColumn.getDefaultValue() != null && newColumn.getDefaultExpr() != null
                && newColumn.getDefaultExpr().getExpr() != null) {
            fastSchemaEvolution = false;
        }
        if (newColumn.getDefaultExpr() != null && newColumn.getDefaultValueType() == Column.DefaultValueType.CONST) {
            // For current_timestamp/now() this freezes ALTER-time into defaultValue so BE can backfill pre-existing
            // rows. New rows still resolve through defaultExpr (calculatedDefaultValue checks the expr first), and
            // metadata display is handled in getMetaDefaultValue.
            long startTime = ConnectContext.get().getStartTime();
            newColumn.setDefaultValue(newColumn.calculatedDefaultValueWithTime(startTime));
        }

        String newColName = newColumn.getName();
        //make sure olapTable has locked
        LOG.debug("table: {}, newColumn: {}, uniqueId: {}", olapTable.getName(), newColumn.getName(),
                newColumn.getUniqueId());

        // check the validation of aggregation method on column.
        // also fill the default aggregation method if not specified.
        if (KeysType.PRIMARY_KEYS == olapTable.getKeysType()) {
            if (newColumn.isKey()) {
                throw new DdlException("Can not add key column: " + newColName + " for primary key table");
            }
            if (newColumn.getAggregationType() != null && newColumn.getAggregationType() != AggregateType.REPLACE) {
                throw new DdlException(
                        "Can not assign aggregation method on column in Primary data model table: " + newColName);
            }
            // check reserved column for PK table
            if (FeNameFormat.FORBIDDEN_COLUMN_NAMES.contains(newColName)) {
                throw new DdlException("Column name '" + newColName + "' is reserved for primary key table");
            }
            newColumn.setAggregationType(AggregateType.REPLACE, true);
        } else if (KeysType.AGG_KEYS == olapTable.getKeysType()) {
            if (newColumn.isKey() && newColumn.getAggregationType() != null) {
                throw new DdlException("Can not assign aggregation method on key column: " + newColName);
            } else if (null == newColumn.getAggregationType()) {
                Type type = newColumn.getType();
                if (!type.canDistributedBy()) {
                    // Reachable only for the ambiguous case below: an explicit KEY on a non-key-capable
                    // type is already rejected by ColumnDefAnalyzer. Keep this rejection ahead of the
                    // ambiguity check so the message never suggests KEY for a type that cannot be a key.
                    throw new DdlException(
                            "column without agg function would be treated as key column for aggregate table, " + type +
                                    " type can not be key column");
                }
                if (!newColumn.isKey() && !Config.allow_implicit_key_column_in_agg_add_column) {
                    // Neither an agg function nor KEY was written. Promoting such a column to a key
                    // column changes the table's aggregation key and rewrites existing data, so when
                    // this is switched off, require the user to say which one they meant.
                    throw new DdlException("Column '" + newColName + "' on aggregate table '" +
                            olapTable.getName() + "' must specify either an aggregate function, making it a " +
                            "value column, or the KEY keyword, making it a key column. Adding a key column " +
                            "changes the table's aggregation key and rewrites existing data. To allow such a " +
                            "column to be created as a key column instead, set FE config " +
                            "allow_implicit_key_column_in_agg_add_column to true.");
                }
                newColumn.setIsKey(true);
            } else if (newColumn.getAggregationType() == AggregateType.SUM
                    && newColumn.getDefaultValue() != null && !"0".equals(newColumn.getDefaultValue())) {
                throw new DdlException(
                        "The default value of '" + newColName + "' with SUM aggregation function must be zero");
            }
        } else if (KeysType.UNIQUE_KEYS == olapTable.getKeysType()) {
            if (newColumn.getAggregationType() != null) {
                throw new DdlException(
                        "Can not assign aggregation method on column in Unique data model table: " + newColName);
            }
            if (!newColumn.isKey()) {
                newColumn.setAggregationType(AggregateType.REPLACE, true);
            }
        } else {
            if (newColumn.getAggregationType() != null) {
                throw new DdlException(
                        "Can not assign aggregation method on column in Duplicate data model table: " + newColName);
            }
            if (!newColumn.isKey()) {
                if (targetIndexMetaId != -1L &&
                        olapTable.getIndexMetaByMetaId(targetIndexMetaId).getKeysType() == KeysType.AGG_KEYS) {
                    throw new DdlException("Please add non-key column on base table directly");
                }
                newColumn.setAggregationType(AggregateType.NONE, true);
            }
        }

        return fastSchemaEvolution;
    }

    private void checkAddColumnType(OlapTable olapTable, Column newColumn) throws DdlException {
        String newColName = newColumn.getName();
        // hll must be used in agg_keys
        if (newColumn.getType().isHllType() && KeysType.AGG_KEYS != olapTable.getKeysType()) {
            throw new DdlException("HLL type column can only be in Aggregation data model table: " + newColName);
        }

        if (newColumn.getAggregationType() == AggregateType.BITMAP_UNION && KeysType.AGG_KEYS != olapTable.getKeysType()) {
            throw new DdlException("BITMAP_UNION must be used in AGG_KEYS");
        }

        if (newColumn.getAggregationType() == AggregateType.PERCENTILE_UNION && KeysType.AGG_KEYS != olapTable.getKeysType()) {
            throw new DdlException("PERCENTILE_UNION must be used in AGG_KEYS");
        }
    }

    /**
     * @param olapTable
     * @param newColumn      Add 'newColumn' to specified index.
     * @param columnPos
     * @param targetIndexMetaId
     * @param baseIndexMetaId
     * @param indexMetaIdToSchema Modified schema will be saved in 'indexSchemaMap'
     * @param newColNameSet
     * @param isRoutedRangeRewrite whether {@link #needsRangeRewriteSchemaChange} has already decided to
     *                             route this add to the range-rewrite job; when true, the range-specific
     *                             key-add reject below is skipped (mirrors the DROP/MODIFY keyness-flip
     *                             routing gates elsewhere in this class)
     * @return true: can light schema change, false: cannot
     * @throws DdlException
     */
    private boolean addColumnInternal(OlapTable olapTable, Column newColumn, ColumnPosition columnPos,
                                      long targetIndexMetaId, long baseIndexMetaId,
                                      Map<Long, LinkedList<Column>> indexMetaIdToSchema,
                                      Set<String> newColNameSet, boolean isRoutedRangeRewrite) throws DdlException {

        boolean fastSchemaEvolution = prepareAddColumnDefinition(olapTable, newColumn, targetIndexMetaId);
        String newColName = newColumn.getName();

        // Range-distribution guard runs AFTER the keys-type block above,
        // which may promote a no-aggregate column to KEY on AGG tables
        // (line ~1276). Checking newColumn.isKey() here sees the final
        // post-promotion value. Skipped when needsRangeRewriteSchemaChange has already decided to
        // route this add to the range-rewrite job instead of rejecting it.
        if (!isRoutedRangeRewrite) {
            rejectAddingKeyColumnOnRangeDistribution(olapTable, ImmutableList.of(newColumn));
        }

        checkAddColumnType(olapTable, newColumn);

        // check if the new column already exist in base schema.
        // do not support adding new column which already exist in base schema.
        Optional<Column> foundColumn = olapTable.getBaseSchema().stream()
                .filter(c -> c.getName().equalsIgnoreCase(newColName)).findFirst();
        if (foundColumn.isPresent() && newColumn.equals(foundColumn.get())) {
            throw new DdlException(
                    "Can not add column which already exists in base table: " + newColName);
        }

        // TODO shared-nothing needs to modify codes on BE side, and will support fast schema evolution later
        if (newColumn.isKey() && RunMode.isSharedNothingMode()) {
            fastSchemaEvolution = false;
        }

        // check if the new column already exist in column id.
        // do not support adding new column which already exist in column id.
        foundColumn = olapTable.getBaseSchema().stream()
                .filter(c -> c.getColumnId().getId().equalsIgnoreCase(newColName)).findFirst();
        if (foundColumn.isPresent()) {
            throw new DdlException(
                    "Can not add column which already exists in column id: " + newColName
                            + ", you can remove " + foundColumn.get() + " and try again.");
        }

        /*
         * add new column to indexes.
         * PRIMARY:
         *      1. add the new column to base index
         * UNIQUE:
         *      1. If new column is key, it should be added to all indexes.
         *      2. Else, add the new column to base index and specified rollup index.
         * DUPLICATE:
         *      1. If not specify rollup index, just add it to base index.
         *      2. Else, first add it to specify rollup index. Then if the new column is key, add it to base
         *          index, at the end of all other existing key columns. If new new column is value, add it to
         *          base index by user specified position.
         * AGGREGATION:
         *      1. Add it to base index, as well as specified rollup index.
         */
        if (KeysType.PRIMARY_KEYS == olapTable.getKeysType()) {
            List<Column> modIndexSchema = indexMetaIdToSchema.get(baseIndexMetaId);
            checkAndAddColumn(modIndexSchema, newColumn, columnPos, newColNameSet, true);
            if (targetIndexMetaId != -1L) {
                throw new DdlException("Can not add column: " + newColName + " to rollup index");
            }
        } else if (KeysType.UNIQUE_KEYS == olapTable.getKeysType()) {
            List<Column> modIndexSchema;
            if (newColumn.isKey()) {
                // add key column to unique key table
                // add to all indexes including base and rollup
                for (Map.Entry<Long, LinkedList<Column>> entry : indexMetaIdToSchema.entrySet()) {
                    modIndexSchema = entry.getValue();
                    boolean isBaseIndex = entry.getKey() == baseIndexMetaId;
                    checkAndAddColumn(modIndexSchema, newColumn, columnPos, newColNameSet, isBaseIndex);
                }
            } else {
                // 1. add to base table
                modIndexSchema = indexMetaIdToSchema.get(baseIndexMetaId);
                checkAndAddColumn(modIndexSchema, newColumn, columnPos, newColNameSet, true);
                if (targetIndexMetaId == -1L) {
                    return fastSchemaEvolution;
                }
                // 2. add to rollup
                fastSchemaEvolution = false;
                modIndexSchema = indexMetaIdToSchema.get(targetIndexMetaId);
                checkAndAddColumn(modIndexSchema, newColumn, columnPos, newColNameSet, false);
            }
        } else if (KeysType.DUP_KEYS == olapTable.getKeysType()) {
            if (targetIndexMetaId == -1L) {
                // add to base index
                List<Column> modIndexSchema = indexMetaIdToSchema.get(baseIndexMetaId);
                checkAndAddColumn(modIndexSchema, newColumn, columnPos, newColNameSet, true);
                // no specified target index. return
                return fastSchemaEvolution;
            } else {
                // add to rollup index
                fastSchemaEvolution = false;
                List<Column> modIndexSchema = indexMetaIdToSchema.get(targetIndexMetaId);
                checkAndAddColumn(modIndexSchema, newColumn, columnPos, newColNameSet, false);

                if (newColumn.isKey()) {
                    /*
                     * if add column in rollup is key,
                     * then put the column in base table as the last key column
                     */
                    modIndexSchema = indexMetaIdToSchema.get(baseIndexMetaId);
                    checkAndAddColumn(modIndexSchema, newColumn, null, newColNameSet, true);
                } else {
                    modIndexSchema = indexMetaIdToSchema.get(baseIndexMetaId);
                    checkAndAddColumn(modIndexSchema, newColumn, columnPos, newColNameSet, true);
                }
            }
        } else {
            // check if has default value. this should be done in Analyze phase
            // 1. add to base index first
            List<Column> modIndexSchema = indexMetaIdToSchema.get(baseIndexMetaId);
            checkAndAddColumn(modIndexSchema, newColumn, columnPos, newColNameSet, true);

            if (targetIndexMetaId == -1L) {
                // no specified target index. return
                return fastSchemaEvolution;
            }

            fastSchemaEvolution = false;
            // 2. add to rollup index
            modIndexSchema = indexMetaIdToSchema.get(targetIndexMetaId);
            checkAndAddColumn(modIndexSchema, newColumn, columnPos, newColNameSet, false);
        }
        return fastSchemaEvolution;
    }

    /*
     * add new column to specified index schema('modIndexSchema').
     * if 'isBaseIndex' is true, which means 'modIndexSchema' is base index's schema.
     * so we will not check repeat adding of column.
     * For example, user want to add column k1 to both rollup1 and rollup2 in one alter stmt:
     *      ADD COLUMN k1 int to rollup1,
     *      ADD COLUMN k1 int to rollup2
     * So that k1 will be added to base index 'twice', and we just ignore this repeat adding.
     */
    private void checkAndAddColumn(List<Column> modIndexSchema, Column newColumn, ColumnPosition columnPos,
                                   Set<String> newColNameSet, boolean isBaseIndex) throws DdlException {
        int posIndex = -1;
        String newColName = newColumn.getName();
        boolean hasPos = (columnPos != null && !columnPos.isFirst());
        for (int i = 0; i < modIndexSchema.size(); i++) {
            Column col = modIndexSchema.get(i);
            if (col.getName().equalsIgnoreCase(newColName)) {
                if (!isBaseIndex || !newColNameSet.contains(newColName)) {
                    // if this is not a base index, we should check if user repeatedly add columns
                    throw new DdlException("Repeatedly add column: " + newColName);
                }
                // this is a base index, and the column we check here is added by previous 'add column clause'
                // in same ALTER stmt.
                // so here we will check if the 2 columns is exactly same. if not, throw exception
                if (!col.equals(newColumn)) {
                    throw new DdlException("Repeatedly add same column with different definition: " + newColName);
                }

                // column already exist, return
                return;
            }

            if (hasPos) {
                // after the field
                if (col.getName().equalsIgnoreCase(columnPos.getLastCol())) {
                    posIndex = i;
                }
            } else {
                // save the last Key position
                if (col.isKey()) {
                    posIndex = i;
                }
            }
        }

        // check if lastCol was found
        if (hasPos && posIndex == -1) {
            throw new DdlException("Column[" + columnPos.getLastCol() + "] does not found");
        }

        if (hasPos && modIndexSchema.get(posIndex) != null) {
            Column posColumn = modIndexSchema.get(posIndex);
            if (posColumn.isGeneratedColumn()) {
                throw new DdlException("Can not add column after Generated Column");
            }
        }

        // check if add to first
        if (columnPos != null && columnPos.isFirst()) {
            posIndex = -1;
            hasPos = true;
        }

        if (hasPos) {
            modIndexSchema.add(posIndex + 1, newColumn);
        } else {
            if (newColumn.isKey()) {
                // key
                modIndexSchema.add(posIndex + 1, newColumn);
            } else {
                // value
                modIndexSchema.add(newColumn);
            }
        }
    }

    private void checkIndexExists(OlapTable olapTable, String targetIndexName) throws DdlException {
        if (targetIndexName != null && !olapTable.hasMaterializedIndex(targetIndexName)) {
            throw new DdlException("Index[" + targetIndexName + "] does not exist in table[" + olapTable.getName()
                    + "]");
        }
    }

    private void checkAssignedTargetIndexName(String baseIndexName, String targetIndexName) throws DdlException {
        // user cannot assign base index to do schema change
        if (targetIndexName != null) {
            if (targetIndexName.equals(baseIndexName)) {
                throw new DdlException("Do not need to assign base index[" + baseIndexName + "] to do schema change");
            }
        }
    }

    private SchemaChangeData finalAnalyze(Database db, OlapTable olapTable,
                                          Map<Long, LinkedList<Column>> indexMetaIdToSchema,
                                          Map<String, String> propertyMap,
                                          List<Index> indexes,
                                          Set<String> modifyFieldColumns,
                                          Map<Long, Set<String>> alterIndexMetaIdToIncrVarcharLenColNames)
                throws StarRocksException {
        if (olapTable.getState() == OlapTableState.ROLLUP) {
            throw new DdlException("Table[" + olapTable.getName() + "]'s is doing ROLLUP job");
        }

        // for now table's state can only be NORMAL
        Preconditions.checkState(olapTable.getState() == OlapTableState.NORMAL, olapTable.getState().name());

        // process properties first
        // for now. properties has 3 options
        // property 1. to specify short key column count.
        // eg.
        //     "indexname1#short_key" = "3"
        //     "indexname2#short_key" = "4"
        Map<Long, Map<String, String>> indexIdToProperties = new HashMap<Long, Map<String, String>>();
        for (String key : propertyMap.keySet()) {
            if (key.endsWith(PropertyAnalyzer.PROPERTIES_SHORT_KEY)) {
                // short key
                String[] keyArray = key.split("#");
                if (keyArray.length != 2 || keyArray[0].isEmpty()
                        || !keyArray[1].equals(PropertyAnalyzer.PROPERTIES_SHORT_KEY)) {
                    throw new DdlException("Invalid alter table property: " + key);
                }

                HashMap<String, String> prop = new HashMap<String, String>();

                if (!olapTable.hasMaterializedIndex(keyArray[0])) {
                    throw new DdlException("Index[" + keyArray[0] + "] does not exist");
                }

                prop.put(PropertyAnalyzer.PROPERTIES_SHORT_KEY, propertyMap.get(key));
                indexIdToProperties.put(olapTable.getIndexMetaIdByName(keyArray[0]), prop);
            }
        } // end for property keys

        // for bitmapIndex
        boolean hasIndexChange = false;
        Set<Index> newSet = new HashSet<>(indexes);
        Set<Index> oriSet = new HashSet<>(olapTable.getIndexes());
        if (!newSet.equals(oriSet)) {
            hasIndexChange = true;
        }

        // check gin index
        // if there are gin index in table, set replicated_storage to false.
        boolean disableReplicatedStorageForGIN = false;
        for (Index index : indexes) {
            if (index.getIndexType() == IndexType.GIN && olapTable.enableReplicatedStorage()) {
                disableReplicatedStorageForGIN = true;
                break;
            }
        }

        // property 2. bloom filter
        // eg. "bloom_filter_columns" = "k1,k2", "bloom_filter_fpp" = "0.05"
        Set<String> bfColumns = null;
        double bfFpp = 0;
        try {
            bfColumns = PropertyAnalyzer
                    .analyzeBloomFilterColumns(propertyMap, indexMetaIdToSchema.get(olapTable.getBaseIndexMetaId()),
                            olapTable.getKeysType() == KeysType.PRIMARY_KEYS);
            bfFpp = PropertyAnalyzer.analyzeBloomFilterFpp(propertyMap);
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }

        // check bloom filter has change
        boolean hasBfChange = false;
        Set<String> oriBfColumns = olapTable.getBfColumnNames();
        double oriBfFpp = olapTable.getBfFpp();
        if (bfColumns != null) {
            if (bfFpp == 0) {
                // columns: yes, fpp: no
                if (bfColumns.equals(oriBfColumns)) {
                    throw new DdlException("Bloom filter index has no change");
                }

                if (oriBfColumns == null) {
                    bfFpp = FeConstants.DEFAULT_BLOOM_FILTER_FPP;
                } else {
                    bfFpp = oriBfFpp;
                }
            } else {
                // columns: yes, fpp: yes
                if (bfColumns.equals(oriBfColumns) && bfFpp == oriBfFpp) {
                    throw new DdlException("Bloom filter index has no change");
                }
            }

            hasBfChange = true;
        } else {
            if (bfFpp == 0) {
                // columns: no, fpp: no
                bfFpp = oriBfFpp;
            } else {
                // columns: no, fpp: yes
                if (bfFpp == oriBfFpp) {
                    throw new DdlException("Bloom filter index has no change");
                }
                if (oriBfColumns == null) {
                    throw new DdlException("Bloom filter index has no change");
                }

                hasBfChange = true;
            }

            bfColumns = oriBfColumns;
        }

        if (bfColumns != null && bfColumns.isEmpty()) {
            bfColumns = null;
        }
        if (bfColumns == null) {
            bfFpp = 0;
        }
        // Removing an absent filter is a no-op after empty-set normalization.
        if (bfColumns == null && (oriBfColumns == null || oriBfColumns.isEmpty())) {
            hasBfChange = false;
        }

        Set<ColumnId> bfColumnIds = null;
        if (bfColumns != null) {
            bfColumnIds = Sets.newTreeSet(ColumnId.CASE_INSENSITIVE_ORDER);
            for (String columnName : bfColumns) {
                Column column = olapTable.getColumn(columnName);
                if (column == null) {
                    throw new DdlException("can not find column by name: " + columnName);
                }
                bfColumnIds.add(column.getColumnId());
            }
        }

        IndexAnalyzer.analyseBfWithNgramBf(olapTable, newSet, bfColumnIds);

        // property 2.5: compression dict columns (compression dict)
        // eg. "zstd_compression_columns" = "v1,v2"
        Set<String> zstdCompressionColumns = null;
        Map<String, Integer> zstdCompressionPageSizeNames = null;
        try {
            zstdCompressionPageSizeNames = PropertyAnalyzer.analyzeZstdCompressionColumnPageSizes(propertyMap,
                    indexMetaIdToSchema.get(olapTable.getBaseIndexMetaId()));
            zstdCompressionColumns =
                    zstdCompressionPageSizeNames == null ? null : zstdCompressionPageSizeNames.keySet();
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }

        boolean hasZstdCompressionChange = false;
        Set<String> oriZstdCompressionColumns = olapTable.getZstdCompressionColumnNames();
        Map<String, Integer> oriZstdCompressionPageSizes = currentNamePageSizes(olapTable);
        Map<String, Integer> newZstdCompressionPageSizes = normalizedPageSizes(zstdCompressionPageSizeNames);
        if (zstdCompressionColumns != null) {
            // the property is specified in this ALTER statement. Comparing the column
            // names alone would miss "v:64k" -> "v:4m": the same column set, a
            // different page size, and no index marked for alteration -- the request
            // would be accepted and silently dropped.
            if (!zstdCompressionColumns.equals(oriZstdCompressionColumns)
                    || !newZstdCompressionPageSizes.equals(oriZstdCompressionPageSizes)) {
                hasZstdCompressionChange = true;
            }
        } else {
            // not specified, keep the existing set unchanged
            zstdCompressionColumns = oriZstdCompressionColumns;
        }

        if (zstdCompressionColumns != null && zstdCompressionColumns.isEmpty()) {
            zstdCompressionColumns = null;
        }

        Set<ColumnId> zstdCompressionColumnIds = null;
        if (zstdCompressionColumns != null) {
            zstdCompressionColumnIds = Sets.newTreeSet(ColumnId.CASE_INSENSITIVE_ORDER);
            for (String columnName : zstdCompressionColumns) {
                Column column = olapTable.getColumn(columnName);
                if (column == null) {
                    throw new DdlException("can not find column by name: " + columnName);
                }
                zstdCompressionColumnIds.add(column.getColumnId());
            }
        }

        // Page sizes travel with the column set: when the property is restated they
        // come from it, and when it is not restated the existing ones stay.
        Map<ColumnId, Integer> zstdCompressionPageSizeIds = null;
        if (zstdCompressionColumnIds != null) {
            if (zstdCompressionPageSizeNames != null) {
                zstdCompressionPageSizeIds = Maps.newHashMap();
                for (Map.Entry<String, Integer> entry : zstdCompressionPageSizeNames.entrySet()) {
                    if (entry.getValue() != null && entry.getValue() > 0) {
                        Column column = olapTable.getColumn(entry.getKey());
                        if (column != null) {
                            zstdCompressionPageSizeIds.put(column.getColumnId(), entry.getValue());
                        }
                    }
                }
                if (zstdCompressionPageSizeIds.isEmpty()) {
                    zstdCompressionPageSizeIds = null;
                }
            } else {
                zstdCompressionPageSizeIds = olapTable.getZstdCompressionPageSizes();
            }
        }

        // Two things this same statement can do to a column the property still names, without ever
        // restating the property: change its type or keyness so it is no longer eligible, and -- via a
        // plain ADD COLUMN -- introduce a column whose name is exactly how this entry renders, which
        // makes the emitted DDL ambiguous. Both are checked against the schema about to be installed.
        checkZstdCompressionColumnsStillEligible(zstdCompressionColumnIds,
                indexMetaIdToSchema.get(olapTable.getBaseIndexMetaId()), zstdCompressionPageSizeIds);

        // property 3: timeout
        long timeoutSecond = PropertyAnalyzer.analyzeTimeout(propertyMap, Config.alter_table_timeout_second);

        // create job
        SchemaChangeData.Builder dataBuilder = SchemaChangeData.newBuilder();
        dataBuilder.withDatabase(db)
                .withTable(olapTable)
                .withTimeoutInSeconds(timeoutSecond)
                .withAlterIndexInfo(hasIndexChange, indexes)
                .withBloomFilterColumns(bfColumnIds, bfFpp)
                .withBloomFilterColumnsChanged(hasBfChange)
                .withZstdCompressionColumns(zstdCompressionColumnIds)
                .withZstdCompressionPageSizes(zstdCompressionPageSizeIds)
                .withZstdCompressionColumnsChanged(hasZstdCompressionChange)
                .withDisableReplicatedStorageForGIN(disableReplicatedStorageForGIN);

        if (RunMode.isSharedDataMode()) {
            // check warehouse
            final WarehouseManager warehouseManager = GlobalStateMgr.getCurrentState().getWarehouseMgr();
            final ConnectContext connectContext = ConnectContext.get();
            final ComputeResource computeResource = connectContext.getCurrentComputeResource();
            if (!warehouseManager.isResourceAvailable(computeResource)) {
                throw new DdlException("no available compute nodes:" + computeResource);
            }
            dataBuilder.withComputeResource(computeResource);
        }

        Map<Integer, Column> columnUniqueIdToColumn = Maps.newHashMap();
        // begin checking each table
        // ATTN: DO NOT change any meta in this loop
        for (Long alterIndexMetaId : indexMetaIdToSchema.keySet()) {
            List<Column> originSchema = olapTable.getSchemaByIndexMetaId(alterIndexMetaId);
            List<Column> alterSchema = indexMetaIdToSchema.get(alterIndexMetaId);

            // 0. check if unchanged
            boolean hasColumnChange = !originSchema.equals(alterSchema);

            // if has column changed, alter it.
            // else:
            //     if no bf change, no alter
            //     if has bf change, should check
            boolean needAlter = false;
            if (hasColumnChange) {
                needAlter = true;
            } else if (hasBfChange) {
                for (Column alterColumn : alterSchema) {
                    String columnName = alterColumn.getName();

                    boolean isOldBfColumn = oriBfColumns != null && oriBfColumns.contains(columnName);

                    boolean isNewBfColumn = bfColumns != null && bfColumns.contains(columnName);

                    if (isOldBfColumn != isNewBfColumn) {
                        // bf column change
                        needAlter = true;
                    } else if (isOldBfColumn && isNewBfColumn && oriBfFpp != bfFpp) {
                        // bf fpp change
                        needAlter = true;
                    }

                    if (needAlter) {
                        break;
                    }
                }
            } else if (hasIndexChange) {
                needAlter = true;
            }

            // compression dict columns change should also trigger a schema change on this index
            if (!needAlter && hasZstdCompressionChange) {
                for (Column alterColumn : alterSchema) {
                    String columnName = alterColumn.getName();
                    boolean isOldZstdCompressionColumn = oriZstdCompressionColumns != null
                            && oriZstdCompressionColumns.contains(columnName);
                    boolean isNewZstdCompressionColumn = zstdCompressionColumns != null
                            && zstdCompressionColumns.contains(columnName);
                    if (isOldZstdCompressionColumn != isNewZstdCompressionColumn) {
                        needAlter = true;
                        break;
                    }
                    // the column set can stay the same while its page size changes ("v:64k" -> "v:1m").
                    // that still has to rewrite the index, otherwise the ALTER is accepted and dropped.
                    if (isOldZstdCompressionColumn && !Objects.equals(oriZstdCompressionPageSizes.get(columnName),
                            newZstdCompressionPageSizes.get(columnName))) {
                        needAlter = true;
                        break;
                    }
                }
            }

            if (!needAlter) {
                LOG.debug("index[{}] is not changed. ignore", alterIndexMetaId);
                continue;
            }

            LOG.debug("index[{}] is changed. start checking...", alterIndexMetaId);
            // 1. check order: a) has key; b) value after key
            boolean meetValue = false;
            boolean hasKey = false;
            for (Column column : alterSchema) {
                if (column.isKey() && meetValue) {
                    throw new DdlException("Invalid column order. value should be after key. index["
                            + olapTable.getIndexNameByMetaId(alterIndexMetaId) + "]");
                }
                if (!column.isKey()) {
                    meetValue = true;
                } else {
                    hasKey = true;
                }
            }
            if (!hasKey) {
                throw new DdlException("No key column left. index[" + olapTable.getIndexNameByMetaId(alterIndexMetaId) + "]");
            }

            // 2. check compatible
            Map<String, Column> originSchemaMap = buildSchemaMapFromList(originSchema, true,
                    CaseSensibility.COLUMN.getCaseSensibility());

            for (Column alterColumn : alterSchema) {
                if (modifyFieldColumns.contains(alterColumn.getName())) {
                    continue;
                }
                Column col = getColumnFromSchemaMap(originSchemaMap, alterColumn.getName(), true,
                        CaseSensibility.COLUMN.getCaseSensibility());
                checkSchemaChangeAllowed(col, alterColumn);
            }

            // 3. check partition key
            checkPartitionColumnChange(olapTable, alterSchema, alterIndexMetaId,
                                       alterIndexMetaIdToIncrVarcharLenColNames.get(alterIndexMetaId));

            // 4. check distribution key:
            checkDistributionColumnChange(olapTable, alterSchema, alterIndexMetaId,
                                          alterIndexMetaIdToIncrVarcharLenColNames.get(alterIndexMetaId));

            // 5. calc short key
            calculateShortKey(olapTable, alterIndexMetaId, alterSchema, indexIdToProperties.get(alterIndexMetaId), dataBuilder,
                              alterIndexMetaIdToIncrVarcharLenColNames.get(alterIndexMetaId));

            // 6. check the uniqueness of column unique id
            if (olapTable.getMaxColUniqueId() > Column.COLUMN_UNIQUE_ID_INIT_VALUE) {
                for (Column alterColumn : alterSchema) {
                    Column existedColumn = columnUniqueIdToColumn.putIfAbsent(alterColumn.getUniqueId(), alterColumn);
                    if (existedColumn != null && !existedColumn.getName().equals(alterColumn.getName())) {
                        LOG.warn(
                                "Table {} column {} has same unique id {} with column {}, table max column unique id: {}",
                                olapTable.getName(), alterColumn.getName(), alterColumn.getUniqueId(),
                                existedColumn.getName(), olapTable.getMaxColUniqueId());
                        throw new DdlException("Column " + alterColumn.getName() + " has same unique id "
                                + alterColumn.getUniqueId() + " with column " + existedColumn.getName());
                    }
                }
            }
        } // end for indices

        return dataBuilder.build();
    }

    private static void checkSchemaChangeAllowed(Column original, Column updated) throws DdlException {
        if (updated.getType().isGeoType() && !updated.isAllowNull()
                && (original == null || !original.getColumnId().equalsIgnoreCase(updated.getColumnId()))) {
            throw new DdlException(ColumnDefAnalyzer.ADDED_NATIVE_GEO_REQUIRES_NULLABLE);
        }
        if (original != null && !updated.equals(original)) {
            original.checkSchemaChangeAllowed(updated);
        }
    }

    private void calculateShortKey(OlapTable olapTable, long alterIndexMetaId, List<Column> alterSchema,
               Map<String, String> indexProperties, SchemaChangeData.Builder dataBuilder,
               Set<String> incrVarcharLenColNames) throws DdlException {
        List<Integer> sortKeyIdxes = new ArrayList<>();
        List<Integer> sortKeyUniqueIds = new ArrayList<>();
        MaterializedIndexMeta index = olapTable.getIndexMetaByMetaId(alterIndexMetaId);
        List<Column> originSchema = index.getSchema();
        // if sortKeyUniqueIds is empty, the table maybe create in old version and we should use sortKeyIdxes
        // to determine which columns are sort key columns
        boolean useSortKeyUniqueId = (index.getSortKeyUniqueIds() != null) &&
                (!index.getSortKeyUniqueIds().isEmpty());
        boolean isBaseIndex = olapTable.getBaseIndexMetaId() == alterIndexMetaId;
        // A range rollup's tablet ranges are cut on its own sort key and a schema change keeps them, so the
        // rollup keeps that sort key, and the short key taken from it, the same way the base index does.
        if (index.getSortKeyIdxes() != null
                && (isBaseIndex || (olapTable.isRangeDistribution() && hasOwnSortKey(index)))) {
            List<Integer> originSortKeyIdxes = index.getSortKeyIdxes();
            for (Integer colIdx : originSortKeyIdxes) {
                String columnName = originSchema.get(colIdx).getName();
                Optional<Column> oneCol =
                        alterSchema.stream().filter(c -> c.nameEquals(columnName, true)).findFirst();
                if (oneCol.isEmpty()) {
                    LOG.warn("Sort Key Column[" + columnName + "] not exists in new schema");
                    throw new DdlException("Sort Key Column[" + columnName + "] not exists in new schema");
                }
                int sortKeyIdx = alterSchema.indexOf(oneCol.get());
                sortKeyIdxes.add(sortKeyIdx);
                if (useSortKeyUniqueId) {
                    sortKeyUniqueIds.add(alterSchema.get(sortKeyIdx).getUniqueId());
                }
            }

            appendNewKeyColumnsToSortKey(olapTable.getKeysType(), alterSchema,
                    sortKeyIdxes, useSortKeyUniqueId ? sortKeyUniqueIds : null);
        }

        if (!sortKeyIdxes.isEmpty()) {
            short newShortKeyCount = GlobalStateMgr.calcShortKeyColumnCount(alterSchema,
                    indexProperties, sortKeyIdxes);
            LOG.debug("alter index[{}] short key column count: {}", alterIndexMetaId, newShortKeyCount);

            List<Integer> originSortKeyIdxes = index.getSortKeyIdxes();
            List<Column> originShortKeyColumns = new ArrayList<>();
            for (int i = 0; i < index.getShortKeyColumnCount(); i++) {
                originShortKeyColumns.add(originSchema.get(originSortKeyIdxes.get(i)));
            }
            List<Column> newShortKeyColumns = new ArrayList<>();
            for (int i = 0; i < newShortKeyCount; i++) {
                newShortKeyColumns.add(alterSchema.get(sortKeyIdxes.get(i)));
            }
            boolean isShortKeyChanged = isShortKeyChanged(originShortKeyColumns, newShortKeyColumns,
                                                          incrVarcharLenColNames);
            dataBuilder.withNewIndexMetaIdToShortKeyCount(alterIndexMetaId,
                    newShortKeyCount, isShortKeyChanged).withNewIndexMetaIdToSchema(alterIndexMetaId, alterSchema);
            if (isBaseIndex) {
                dataBuilder.withSortKeyIdxes(sortKeyIdxes);
                dataBuilder.withSortKeyUniqueIds(sortKeyUniqueIds);
            } else {
                dataBuilder.withIndexSortKey(alterIndexMetaId, sortKeyIdxes, sortKeyUniqueIds);
            }
        } else {
            short newShortKeyCount = GlobalStateMgr.calcShortKeyColumnCount(alterSchema, indexProperties);
            LOG.debug("alter index[{}] short key column count: {}", alterIndexMetaId, newShortKeyCount);
            
            List<Column> originShortKeyColumns = new ArrayList<>();
            for (int i = 0; i < index.getShortKeyColumnCount(); i++) {
                originShortKeyColumns.add(originSchema.get(i));
            }
            List<Column> newShortKeyColumns = new ArrayList<>();
            for (int i = 0; i < newShortKeyCount; i++) {
                newShortKeyColumns.add(alterSchema.get(i));
            }
            boolean isShortKeyChanged = isShortKeyChanged(originShortKeyColumns, newShortKeyColumns,
                                                          incrVarcharLenColNames);
            dataBuilder.withNewIndexMetaIdToShortKeyCount(alterIndexMetaId,
                    newShortKeyCount, isShortKeyChanged).withNewIndexMetaIdToSchema(alterIndexMetaId, alterSchema);
        }
    }

    // Fast schema evolution v1 used to hand a rollup the base index's sort-key positions, which are not its own.
    private static boolean hasOwnSortKey(MaterializedIndexMeta index) {
        List<Integer> sortKeyIdxes = index.getSortKeyIdxes();
        List<Column> schema = index.getSchema();
        if (sortKeyIdxes == null || sortKeyIdxes.size() < index.getShortKeyColumnCount()
                || sortKeyIdxes.stream().anyMatch(idx -> idx < 0 || idx >= schema.size())) {
            return false;
        }
        List<Integer> sortKeyUniqueIds = index.getSortKeyUniqueIds();
        if (sortKeyUniqueIds == null || sortKeyUniqueIds.isEmpty()) {
            return true;
        }
        if (sortKeyUniqueIds.size() != sortKeyIdxes.size()) {
            return false;
        }
        for (int i = 0; i < sortKeyIdxes.size(); i++) {
            if (schema.get(sortKeyIdxes.get(i)).getUniqueId() != sortKeyUniqueIds.get(i)) {
                return false;
            }
        }
        return true;
    }

    // The range sort-key guards check a non-base index by its range key: its own sort key, or its key columns
    // when it has no sort key. A sort key that is not its own is skipped, as before these guards.
    private static boolean isRangeKeyGuarded(OlapTable olapTable, long indexMetaId) {
        MaterializedIndexMeta index = olapTable.getIndexMetaByMetaId(indexMetaId);
        return indexMetaId == olapTable.getBaseIndexMetaId() || index.getSortKeyIdxes() == null
                || hasOwnSortKey(index);
    }

    /**
     * For AGG_KEYS/UNIQUE_KEYS tables, sort key must include all key columns.
     * This method appends newly added key columns to the end of the sort key lists,
     * regardless of where the column was inserted in the schema (e.g. AFTER / FIRST).
     *
     * @param sortKeyUniqueIds if non-null, newly appended columns' unique IDs are also added to this list
     */
    private static void appendNewKeyColumnsToSortKey(
            KeysType keysType, List<Column> schema,
            List<Integer> sortKeyIdxes, @Nullable List<Integer> sortKeyUniqueIds) {
        if (keysType != KeysType.AGG_KEYS && keysType != KeysType.UNIQUE_KEYS) {
            return;
        }
        Set<Integer> existing = new HashSet<>(sortKeyIdxes);
        for (int i = 0; i < schema.size(); i++) {
            Column col = schema.get(i);
            if (col.isKey() && !existing.contains(i)) {
                sortKeyIdxes.add(i);
                if (sortKeyUniqueIds != null) {
                    sortKeyUniqueIds.add(col.getUniqueId());
                }
            }
        }
    }

    private boolean isShortKeyChanged(List<Column> originShortKeyColumns, List<Column> newShortKeyColumns,
                                      Set<String> incrVarcharLenColNames) {
        if (originShortKeyColumns.size() != newShortKeyColumns.size()) {
            return true;
        }
        for (int i = 0; i < originShortKeyColumns.size(); i++) {
            Column originColumn = originShortKeyColumns.get(i);
            Column newColumn = newShortKeyColumns.get(i);
            if (originColumn.getName().equalsIgnoreCase(Column.removeNamePrefix(newColumn.getName())) &&
                    incrVarcharLenColNames != null && incrVarcharLenColNames.contains(
                        Column.removeNamePrefix(originColumn.getName()))) {
                continue;
            }
            if (!originColumn.getName().equalsIgnoreCase(newColumn.getName())
                    || (!originColumn.getType().equals(newColumn.getType()))) {
                return true;
            }
        }
        return false;
    }

    protected static Map<String, Column> buildSchemaMapFromList(List<Column> schema, boolean ignorePrefix,
                                                                boolean caseSensibility) {
        Map<String, Column> schemaMap = Maps.newHashMap();
        if (ignorePrefix) {
            if (caseSensibility) {
                schema.forEach(col -> schemaMap.put(Column.removeNamePrefix(col.getName()), col));
            } else {
                schema.forEach(col -> schemaMap.put(Column.removeNamePrefix(col.getName()).toLowerCase(), col));
            }
        } else {
            if (caseSensibility) {
                schema.forEach(col -> schemaMap.put(col.getName(), col));
            } else {
                schema.forEach(col -> schemaMap.put(col.getName().toLowerCase(), col));
            }
        }
        return schemaMap;
    }

    protected static Column getColumnFromSchemaMap(Map<String, Column> originSchemaMap, String col,
                                                   boolean ignorePrefix, boolean caseSensibility) {
        if (caseSensibility) {
            if (ignorePrefix) {
                return originSchemaMap.get(Column.removeNamePrefix(col));
            } else {
                return originSchemaMap.get(col);
            }
        } else {
            if (ignorePrefix) {
                return originSchemaMap.get(Column.removeNamePrefix(col).toLowerCase());
            } else {
                return originSchemaMap.get(col.toLowerCase());
            }
        }
    }

    private void checkPartitionColumnChange(OlapTable olapTable, List<Column> alterSchema, long alterIndexMetaId,
                                            Set<String> incrVarcharLenColNames)
            throws DdlException {
        // Since partition key and distribution key's schema change can only happen in base index,
        // only check it in base index.There may be some trivial changes between base index and other
        // indices(eg: AggregateType), so check it in base index.
        if (alterIndexMetaId != olapTable.getBaseIndexMetaId()) {
            return;
        }

        List<Column> partitionColumns = olapTable.getPartitionInfo().getPartitionColumns(olapTable.getIdToColumn());
        for (Column partitionCol : partitionColumns) {
            String colName = partitionCol.getName();
            String normalizedColName = Column.removeNamePrefix(colName);
            Optional<Column> col = alterSchema.stream().filter(c -> c.nameEquals(colName, true)).findFirst();
            // NOTE: partition column in partition info maybe changed(eg: str2date partition table), use original
            // table schema instead.
            Column refPartitionCol = olapTable.getColumn(partitionCol.getName());
            if (col.isPresent() && !col.get().equals(refPartitionCol)) {
                if (incrVarcharLenColNames != null && incrVarcharLenColNames.contains(normalizedColName)) {
                    continue;
                }
                throw new DdlException("Can not modify partition column[" + colName + "]. index["
                        + olapTable.getIndexNameByMetaId(alterIndexMetaId) + "]");
            }
            if (col.isEmpty() && alterIndexMetaId == olapTable.getBaseIndexMetaId()) {
                // 2.1 partition column cannot be deleted.
                throw new DdlException("Partition column[" + partitionCol.getName()
                        + "] cannot be dropped. index[" + olapTable.getIndexNameByMetaId(alterIndexMetaId) + "]");
                // ATTN. partition columns' order also need remaining unchanged.
                // for now, we only allow one partition column, so no need to check order.
            }
        } // end for partitionColumns
    }

    private void checkDistributionColumnChange(OlapTable olapTable, List<Column> alterSchema, long alterIndexMetaId,
                                               Set<String> incrVarcharLenColNames)
            throws DdlException {
        // Since partition key and distribution key's schema change can only happen in base index,
        // only check it in base index.There may be some trivial changes between base index and other
        // indices(eg: AggregateType), so check it in base index.
        if (alterIndexMetaId != olapTable.getBaseIndexMetaId()) {
            return;
        }

        ColocateTableIndex colocateTableIndex = GlobalStateMgr.getCurrentState().getColocateTableIndex();
        // Only a range table can be in a range colocate group; getRangeColocateGroupId is null for one that is not.
        ColocateTableIndex.GroupId groupId = olapTable.isRangeDistribution()
                ? colocateTableIndex.getRangeColocateGroupId(olapTable.getId()) : null;
        List<Column> distributionColumns;
        if (groupId != null) {
            // A range table has no distribution columns; its colocate group pins the types of the colocate columns,
            // the first getColocateColumnCount() sort-key columns.
            List<Column> sortKeyColumns = MetaUtils.getRangeDistributionColumns(olapTable);
            int colocateColumnCount = colocateTableIndex.getGroupSchema(groupId).getColocateColumnCount();
            distributionColumns = sortKeyColumns.subList(0, Math.min(colocateColumnCount, sortKeyColumns.size()));
        } else {
            distributionColumns = MetaUtils.getColumnsByColumnIds(
                    olapTable, olapTable.getDefaultDistributionInfo().getDistributionColumns());
        }
        String columnKind = groupId != null ? "colocate column" : "distribution column";
        for (Column distributionCol : distributionColumns) {
            String colName = distributionCol.getName();
            String normalizedColName = Column.removeNamePrefix(colName);
            Optional<Column> col = alterSchema.stream().filter(c -> c.nameEquals(colName, true)).findFirst();
            if (col.isPresent() && !col.get().equals(distributionCol)) {
                if (incrVarcharLenColNames != null && incrVarcharLenColNames.contains(normalizedColName)) {
                    if (olapTable.hasColocateGroup()) {
                        throw new DdlException("Can not modify " + columnKind + "[" + colName
                                + "] for colocate table. index["
                                + olapTable.getIndexNameByMetaId(alterIndexMetaId) + "]");
                    }
                    continue;
                }
                throw new DdlException("Can not modify " + columnKind + "[" + colName + "]. index["
                        + olapTable.getIndexNameByMetaId(alterIndexMetaId) + "]");
            }
            if (col.isEmpty() && alterIndexMetaId == olapTable.getBaseIndexMetaId()) {
                // 2.2 distribution column cannot be deleted.
                throw new DdlException((groupId != null ? "Colocate" : "Distribution") + " column["
                        + distributionCol.getName() + "] cannot be dropped. index["
                        + olapTable.getIndexNameByMetaId(alterIndexMetaId) + "]");
            }
        } // end for distributionCols
    }

    private AlterJobV2 createJobForProcessModifySortKeyColumn(long dbId, OlapTable olapTable,
                                                              List<Integer> sortKeyIdxes,
                                                              List<Integer> sortKeyUniqueIds) throws
            StarRocksException {
        if (olapTable.getState() == OlapTableState.ROLLUP) {
            throw new DdlException("Table[" + olapTable.getName() + "]'s is doing ROLLUP job");
        }

        // for now table's state can only be NORMAL
        Preconditions.checkState(olapTable.getState() == OlapTableState.NORMAL, olapTable.getState().name());

        final ConnectContext connectContext = ConnectContext.get();
        // create job
        AlterJobV2Builder jobBuilder = olapTable.alterTable();
        jobBuilder.withJobId(GlobalStateMgr.getCurrentState().getNextId())
                .withDbId(dbId)
                .withTimeoutSeconds(Config.alter_table_timeout_second)
                .withStartTime(connectContext.getStartTime())
                .withSortKeyIdxes(sortKeyIdxes)
                .withSortKeyUniqueIds(sortKeyUniqueIds)
                // This job rewrites every tablet, and the shadow tablets are created from the sets
                // handed to the builder rather than from the table, so the existing per-column ZSTD
                // setting has to travel with it or the rewritten data comes out with the table codec
                // while the property stays on the table. Not marked as changed: the property itself
                // is not being modified, so the job must not write it back at finish.
                .withZstdCompressionColumns(olapTable.getZstdCompressionColumnIds())
                .withZstdCompressionPageSizes(olapTable.getZstdCompressionPageSizes())
                .withAlterIndexInfo(false, olapTable.getCopiedIndexes());

        if (RunMode.isSharedDataMode()) {
            // check warehouse
            final ComputeResource computeResource = connectContext != null ?
                    connectContext.getCurrentComputeResource() : WarehouseManager.DEFAULT_RESOURCE;
            final WarehouseManager warehouseManager = GlobalStateMgr.getCurrentState().getWarehouseMgr();
            if (!warehouseManager.isResourceAvailable(computeResource)) {
                throw new DdlException("no available compute nodes:" + computeResource);
            }
            jobBuilder.withComputeResource(computeResource);
        }

        long tableId = olapTable.getId();
        Long alterIndexMetaId = olapTable.getBaseIndexMetaId();
        List<Column> originSchema = olapTable.getSchemaByIndexMetaId(alterIndexMetaId);
        short newShortKeyCount = 0;
        if (sortKeyIdxes != null) {
            newShortKeyCount = GlobalStateMgr.calcShortKeyColumnCount(originSchema, null, sortKeyIdxes);
        } else {
            newShortKeyCount = GlobalStateMgr.calcShortKeyColumnCount(originSchema, null);
        }

        LOG.debug("alter index[{}] short key column count: {}", alterIndexMetaId, newShortKeyCount);
        jobBuilder.withNewIndexMetaIdToShortKeyCount(alterIndexMetaId, newShortKeyCount)
                .withNewIndexMetaIdToSchema(alterIndexMetaId, originSchema);

        LOG.debug("schema change[{}-{}-{}] check pass.", dbId, tableId, alterIndexMetaId);

        return jobBuilder.build();
    }

    /**
     * Inactivates the materialized views that depend on {@code table}, as a routed range rewrite of the table does,
     * and returns {@code builtJob}. Callers pass the job already built: a build that is rejected (e.g. by the colocate
     * prefix rule) must leave the dependent materialized views active.
     */
    private static AlterJobV2 inactivatingDependentMvsAfter(OlapTable table, AlterJobV2 builtJob) {
        AlterMVJobExecutor.inactiveRelatedMaterializedViewsRecursive(table,
                MaterializedViewExceptions.inactiveReasonForBaseTableReorderColumns(table.getName()));
        return builtJob;
    }

    /**
     * Build a {@link LakeRangeRewriteSchemaChangeJob} for a sort-key reorder
     * ({@code ALTER TABLE ... ORDER BY (...)}) on a shared-data range table. The column set and
     * keysType are unchanged; only the sort key is permuted, so the new schema is the base schema and
     * the new sort key is given by {@code sortKeyIdxes}.
     */
    private AlterJobV2 createRangeRewriteJob(Database db, OlapTable olapTable, List<Integer> sortKeyIdxes,
                                             List<Integer> sortKeyUniqueIds) throws StarRocksException {
        long baseIndexMetaId = olapTable.getBaseIndexMetaId();
        List<Column> newSchema = olapTable.getSchemaByIndexMetaId(baseIndexMetaId);
        short shortKeyColumnCount = (sortKeyIdxes != null)
                ? GlobalStateMgr.calcShortKeyColumnCount(newSchema, null, sortKeyIdxes)
                : GlobalStateMgr.calcShortKeyColumnCount(newSchema, null);
        return buildRangeRewriteJob(db, olapTable, baseIndexMetaId, newSchema, olapTable.getKeysType(),
                sortKeyIdxes, sortKeyUniqueIds, shortKeyColumnCount);
    }

    /**
     * Build a {@link LakeRangeRewriteSchemaChangeJob} for a MODIFY COLUMN keyness flip on a
     * shared-data range table. The new base schema (with the flipped column already applied by
     * {@link #processModifyColumn}) is passed in; keysType is unchanged by a keyness flip, and the new
     * range sort key is key-derived (a routed keyness flip only occurs when no explicit sort key
     * pins the column positions), so {@code sortKeyIdxes} is left null and the job derives the sort
     * key from the new key columns.
     */
    private AlterJobV2 createRangeRewriteJob(Database db, OlapTable olapTable, List<Column> newSchema)
            throws StarRocksException {
        Preconditions.checkState(newSchema != null, "range-rewrite: missing new schema for base index");
        // processModifyColumn shadow-prefixes the modified column's name (__starrocks_shadow_*). The
        // range rewrite materializes the shadow index via an INSERT ... SELECT over the BASE column
        // names and routes by per-index distribution expressions resolved against those names, so the
        // shadow schema must use the un-prefixed names -- exactly as the sort-key reorder path does,
        // which passes the base schema. Strip the prefix here while preserving the flipped keyness;
        // otherwise the rewrite INSERT fails to resolve the prefixed routing column.
        List<Column> shadowIndexSchema = new ArrayList<>(newSchema.size());
        for (Column column : newSchema) {
            Column copy = column.deepCopy();
            copy.setName(Column.removeNamePrefix(column.getName()));
            shadowIndexSchema.add(copy);
        }
        short shortKeyColumnCount = GlobalStateMgr.calcShortKeyColumnCount(shadowIndexSchema, null);
        return buildRangeRewriteJob(db, olapTable, olapTable.getBaseIndexMetaId(), shadowIndexSchema,
                olapTable.getKeysType(), null, null, shortKeyColumnCount);
    }

    /**
     * Build a {@link LakeRangeRewriteSchemaChangeJob} for an ADD COLUMN of a range key column that
     * joins a key-derived range sort key (see {@link #needsRangeRewriteSchemaChange}) on a shared-data
     * range table. The shadow schema is the post-add base schema with every newly-added column (a name
     * not present in the live pre-add base index schema) renamed with {@link #SHADOW_NAME_PREFIX}, so
     * the added column stays out of the user namespace until flip (mirrors HASH ADD COLUMN;
     * {@code renameColumnNamePrefix} restores the real name at flip). {@code sortKeyIdxes} is left null
     * so the new sort key is derived from the shadow schema's key columns, which includes the prefixed
     * added key.
     */
    private AlterJobV2 buildRoutedAddKeyColumnJob(Database db, OlapTable olapTable,
                                                  Map<Long, LinkedList<Column>> indexMetaIdToSchema,
                                                  List<AlterClause> alterClauses) throws StarRocksException {
        long baseIndexMetaId = olapTable.getBaseIndexMetaId();
        List<Column> postAddSchema = indexMetaIdToSchema.get(baseIndexMetaId);
        if (!rangeRewriteKeySchemaIsValid(postAddSchema)) {
            // e.g. a key column added after a value column breaks the key prefix -- reject precisely,
            // do NOT fall through to the normal job.
            throw new DdlException("ADD COLUMN produced an invalid key schema (keys must be a contiguous "
                    + "prefix) on range-distribution table " + olapTable.getName());
        }
        if (alterClauses.size() > 1) {
            throw new DdlException("ADD COLUMN that changes the range sort key on a range-distribution table "
                    + "can not be combined with other alter operations");
        }
        // Detect the newly-added column(s): names not in the LIVE (pre-add) base index schema. Prefix
        // them in the shadow schema; keep every other column's real name.
        Set<String> baseNames = olapTable.getSchemaByIndexMetaId(baseIndexMetaId).stream()
                .map(Column::getName).collect(Collectors.toCollection(() -> Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER)));
        List<Column> shadowSchema = new ArrayList<>(postAddSchema.size());
        for (Column column : postAddSchema) {
            Column copy = column.deepCopy();
            if (!baseNames.contains(column.getName())) {
                // A routed added key column's default must be materializable by fillShadowColumns
                // (CONST/NULL scalar). Key columns are scalar (complex ARRAY/MAP/STRUCT are forbidden as
                // keys), so this holds, but guard explicitly rather than rely on it. Scope the guard to the
                // KEY column: a multi-column ADD may also bundle a non-key value column with a complex
                // (ARRAY/MAP/STRUCT) constant default. That value column is shadow-prefixed and materialized
                // by fillShadowColumns -> materializeShadowColumnDefault, which renders the constant default
                // as a VARCHAR constant (via calculatedDefaultValue(), falling back to getDefaultValue()'s
                // toSql() for a complex literal) and casts it to the column type -- so it needs no key-only
                // reject.
                if (copy.isKey() && copy.getDefaultExpr() != null && copy.getDefaultExpr().hasExprObject()) {
                    throw new DdlException("ADD COLUMN of a range key column requires a scalar constant "
                            + "default; complex/expression defaults are not supported. Column: " + column.getName());
                }
                copy.setName(SHADOW_NAME_PREFIX + column.getName()); // hide the in-flight added column until flip
            }
            shadowSchema.add(copy);
        }
        short shortKeyColumnCount = GlobalStateMgr.calcShortKeyColumnCount(shadowSchema, null);
        // No MV inactivation: an added base column breaks no dependent MV. No checkPartitionColumnChange:
        // ADD removes no column, so every partition column is still present (that check only rejects
        // drops). Call buildRangeRewriteJob DIRECTLY, NOT createRangeRewriteJob(List<Column>) -- the
        // latter strips the SHADOW_NAME_PREFIX, which would un-hide the added column and defeat the
        // prefixing above.
        return buildRangeRewriteJob(db, olapTable, baseIndexMetaId, shadowSchema,
                olapTable.getKeysType(), null, null, shortKeyColumnCount);
    }

    /**
     * Construct and populate a {@link LakeRangeRewriteSchemaChangeJob} with the new-schema information
     * it consumes before {@code runPendingJob}: the new full schema, the new sort key
     * ({@code sortKeyIdxes}/{@code sortKeyUniqueIds} and the projected sort-key {@link Column}s used to
     * sample the K-tablet boundaries), the (unchanged) keysType, and the shadow/origin index
     * identity. The shadow index id is freshly allocated; the shadow tablets are built later in the
     * job's PENDING phase.
     */
    private AlterJobV2 buildRangeRewriteJob(Database db, OlapTable olapTable, long originIndexMetaId,
                                            List<Column> newSchema, KeysType keysType, List<Integer> sortKeyIdxes,
                                            List<Integer> sortKeyUniqueIds, short shortKeyColumnCount)
            throws StarRocksException {
        if (olapTable.getState() == OlapTableState.ROLLUP) {
            throw new DdlException("Table[" + olapTable.getName() + "] is doing ROLLUP job");
        }
        Preconditions.checkState(olapTable.getState() == OlapTableState.NORMAL, olapTable.getState().name());
        List<Column> newRoutingColumns = newRangeRoutingColumns(newSchema, keysType, sortKeyIdxes);
        checkRangeColocatePrefix(olapTable, newRoutingColumns);

        final ComputeResource computeResource = resolveAndValidateComputeResource();

        long jobId = GlobalStateMgr.getCurrentState().getNextId();
        long shadowIndexMetaId = GlobalStateMgr.getCurrentState().getNextId();
        String shadowIndexName = SHADOW_NAME_PREFIX + olapTable.getIndexNameByMetaId(originIndexMetaId);

        LakeRangeRewriteSchemaChangeJob job = new LakeRangeRewriteSchemaChangeJob(
                jobId, db.getId(), olapTable.getId(), olapTable.getName(), Config.alter_table_timeout_second * 1000L);
        populateRangeRewriteJob(job, newSchema, keysType, sortKeyIdxes, sortKeyUniqueIds,
                shadowIndexMetaId, originIndexMetaId, shadowIndexName, shortKeyColumnCount, computeResource);
        job.setPinnedColocateWith(pinnedColocateWith(olapTable, newRoutingColumns));
        return job;
    }

    /**
     * The columns a range rewrite's new base index routes by: the key columns for a PRIMARY KEY table, which
     * never routes by a separate ORDER BY (see {@link MetaUtils#getRangeDistributionColumns}), otherwise the
     * new sort key.
     */
    static List<Column> newRangeRoutingColumns(List<Column> newSchema, KeysType keysType,
                                               List<Integer> sortKeyIdxes) {
        if (keysType == KeysType.PRIMARY_KEYS) {
            return newSchema.stream().filter(Column::isKey).collect(Collectors.toList());
        }
        return resolveSortKeyColumns(newSchema, sortKeyIdxes);
    }

    /**
     * Rejects a new range routing key that does not start with the colocate columns of the table's range
     * colocate group: the same columns, in the same order, with the types the group stores. Every member of
     * the group is aligned on these leading columns. The colocate columns are the table's current first N
     * routing columns, N being the group's colocate column count. Does nothing for a table that is not in a
     * range colocate group.
     */
    public static void checkRangeColocatePrefix(OlapTable table, List<Column> newRoutingColumns)
            throws DdlException {
        checkRangeColocatePrefix(table, newRoutingColumns,
                table.isMaterializedView() ? "a materialized view" : "a table", null);
    }

    /**
     * {@link #checkRangeColocatePrefix(OlapTable, List)} with the subject of the message given: the routing
     * key checked can be that of another index of the table, a rollup or a synchronous materialized view.
     * {@code hint}, when not null, is appended to the message. Does nothing for a table that is not in a
     * range colocate group.
     */
    public static void checkRangeColocatePrefix(OlapTable table, List<Column> routingColumns, String subject,
                                                @Nullable String hint) throws DdlException {
        ColocateTableIndex colocateTableIndex = GlobalStateMgr.getCurrentState().getColocateTableIndex();
        ColocateTableIndex.GroupId groupId = colocateTableIndex.getRangeColocateGroupId(table.getId());
        if (groupId == null) {
            return;
        }
        ColocateGroupSchema groupSchema = colocateTableIndex.getGroupSchema(groupId);
        List<Column> colocateColumns = MetaUtils.getRangeDistributionColumns(table)
                .subList(0, groupSchema.getColocateColumnCount());
        checkRangeColocatePrefix(colocateColumns, groupSchema.getDistributionColTypes(), routingColumns, subject, hint);
    }

    /**
     * Rejects a routing key that does not start with {@code colocateColumns}: the same columns in the same
     * order, and, when {@code colocateTypes} is given, with those types. Two columns are the same column when
     * their unique ids are equal, or, when either has no unique id, when their names are equal: a table
     * created before unique ids were assigned has the same unset id on every column. {@code subject} names
     * whose sort key it is in the message ("a table", "rollup r of a table"); {@code hint}, when not null, is
     * appended to the message.
     */
    public static void checkRangeColocatePrefix(List<Column> colocateColumns, @Nullable List<Type> colocateTypes,
                                                List<Column> routingColumns, String subject, @Nullable String hint)
            throws DdlException {
        int colocateColumnCount = colocateColumns.size();
        boolean matches = routingColumns.size() >= colocateColumnCount;
        for (int i = 0; matches && i < colocateColumnCount; i++) {
            Column routingColumn = routingColumns.get(i);
            matches = isSameColumn(routingColumn, colocateColumns.get(i))
                    && (colocateTypes == null || routingColumn.getType().equals(colocateTypes.get(i)));
        }
        if (!matches) {
            throw new DdlException("The sort key of " + subject + " in a range colocate group must start with its "
                    + "colocate columns " + unprefixedNames(colocateColumns) + " (same order and types). Got: "
                    + unprefixedNames(routingColumns) + (hint == null ? "" : " " + hint));
        }
    }

    /**
     * Whether the table's colocate_with is set while the table is in no range colocate group. A range table with
     * the property is normally a member of a range colocate group; this one is not, e.g. after a crash replayed its
     * CREATE TABLE without the colocate group membership (see {@link OlapTable#hasColocateGroup}). A change of its
     * range routing key stays rejected: the colocate prefix rule and the aligned layout need the group.
     */
    public static boolean hasColocateWithOutsideRangeColocateGroup(OlapTable table) {
        return table.hasColocateGroup()
                && GlobalStateMgr.getCurrentState().getColocateTableIndex().getRangeColocateGroupId(table.getId()) == null;
    }

    /**
     * The colocate_with value to set on the table when a change of its range routing key takes effect, or null to
     * leave the property as it is. A colocate_with that names no columns ({@code 'g'}) stands for the whole routing
     * key, so once the routing key is longer than the group's colocate column count N it no longer fits the group
     * wherever the columns are derived from the property again (CREATE TABLE LIKE, restore). Such a change gets the
     * explicit form {@code g:<current first N routing columns>}; the colocate prefix rule has made the new routing
     * key start with those columns. The change is rejected when the explicit form, parsed again, would not name the
     * same group and columns: the parser trims the group name and the column names of that form and splits the
     * columns at ',', so a group name with a leading or trailing space would resolve to another group.
     */
    static String pinnedColocateWith(OlapTable table, List<Column> newRoutingColumns) throws DdlException {
        ColocateTableIndex colocateTableIndex = GlobalStateMgr.getCurrentState().getColocateTableIndex();
        ColocateTableIndex.GroupId groupId = colocateTableIndex.getRangeColocateGroupId(table.getId());
        if (groupId == null) {
            return null;
        }
        ColocatePropertyInfo propertyInfo = ColocatePropertyInfo.of(table.getColocateGroup());
        if (propertyInfo == null || propertyInfo.getColocateColumnNames() != null) {
            return null;
        }
        int colocateColumnCount = colocateTableIndex.getGroupSchema(groupId).getColocateColumnCount();
        if (newRoutingColumns.size() <= colocateColumnCount) {
            return null;
        }
        List<String> colocateColumnNames = MetaUtils.getRangeDistributionColumns(table).subList(0, colocateColumnCount)
                .stream().map(Column::getName).collect(Collectors.toList());
        ColocatePropertyInfo pinnedInfo = new ColocatePropertyInfo(propertyInfo.getColocateGroupName(), colocateColumnNames);
        String pinned = pinnedInfo.toString();
        if (!pinnedInfo.equals(ColocatePropertyInfo.of(pinned))) {
            String kind = table.isMaterializedView() ? "materialized view" : "table";
            throw new DdlException("The colocate_with '" + table.getColocateGroup() + "' of " + kind + " "
                    + table.getName() + " names only its colocate group and can not be written with an explicit "
                    + "column list, so its sort key can not be made longer. Recreate the " + kind
                    + " with 'colocate_with' = '<group>:<columns>'");
        }
        return pinned;
    }

    /**
     * Sets the colocate_with that {@link #pinnedColocateWith} computed on the table as the routing key change takes
     * effect; does nothing when it is null. The property named no columns and so stood for the old routing key; the
     * pinned value names those columns instead. {@code logContext} names the job in the log.
     */
    static void applyPinnedColocateWith(OlapTable table, String pinnedColocateWith, String logContext) {
        if (pinnedColocateWith == null) {
            return;
        }
        table.setColocateGroup(pinnedColocateWith);
        LOG.info("{}: colocate_with of table {} is set to '{}'", logContext, table.getName(), pinnedColocateWith);
    }

    private static boolean isSameColumn(Column column, Column other) {
        if (column.getUniqueId() != Column.COLUMN_UNIQUE_ID_INIT_VALUE
                && other.getUniqueId() != Column.COLUMN_UNIQUE_ID_INIT_VALUE) {
            return column.getUniqueId() == other.getUniqueId();
        }
        return column.nameEquals(other.getName(), true);
    }

    private static List<String> unprefixedNames(List<Column> columns) {
        return columns.stream().map(column -> Column.removeNamePrefix(column.getName())).collect(Collectors.toList());
    }

    /**
     * Populate the new-schema / new-sort-key / shadow-identity fields shared by every
     * {@link LakeRangeRewriteSchemaChangeJob} (including its MV subclass {@link LakeMvSortKeyRewriteJob}):
     * the new full schema, the new sort key ({@code sortKeyIdxes}/{@code sortKeyUniqueIds} and the
     * projected sort-key {@link Column}s used to sample the K-tablet boundaries), the (possibly
     * unchanged) keysType, and the shadow/origin index identity. Package-visible so
     * {@link AlterMVJobExecutor} can populate a {@link LakeMvSortKeyRewriteJob} identically to
     * {@link #buildRangeRewriteJob}.
     */
    static void populateRangeRewriteJob(LakeRangeRewriteSchemaChangeJob job, List<Column> newSchema,
                                        KeysType keysType, List<Integer> sortKeyIdxes, List<Integer> sortKeyUniqueIds,
                                        long shadowIndexMetaId, long originIndexMetaId, String shadowIndexName,
                                        short shortKeyColumnCount, ComputeResource computeResource) {
        job.setNewSchema(newSchema);
        job.setNewKeysType(keysType);
        job.setNewSortKeyIdxes(sortKeyIdxes);
        job.setNewSortKeyUniqueIds(sortKeyUniqueIds);
        job.setNewSortKeyColumns(resolveSortKeyColumns(newSchema, sortKeyIdxes));
        job.setShadowIndex(shadowIndexMetaId, originIndexMetaId, shadowIndexName, shortKeyColumnCount);
        job.setComputeResource(computeResource);
    }

    /**
     * Resolve the current session's compute resource and verify it is available, for use by the
     * range-rewrite job builders ({@link #buildRangeRewriteJob} and {@link #submitMvSortKeyRewriteJob}).
     */
    private static ComputeResource resolveAndValidateComputeResource() throws DdlException {
        final ConnectContext connectContext = ConnectContext.get();
        final ComputeResource computeResource = connectContext != null
                ? connectContext.getCurrentComputeResource() : WarehouseManager.DEFAULT_RESOURCE;
        final WarehouseManager warehouseManager = GlobalStateMgr.getCurrentState().getWarehouseMgr();
        if (!warehouseManager.isResourceAvailable(computeResource)) {
            throw new DdlException("no available compute nodes:" + computeResource);
        }
        return computeResource;
    }

    /**
     * Submit a {@link LakeMvSortKeyRewriteJob} for {@code ALTER MATERIALIZED VIEW ... ORDER BY} on a
     * shared-data range-distribution materialized view. Model B: the MV's base schema (column set and
     * order) is UNCHANGED -- only the sort key ({@code sortKeyIdxes}/{@code sortKeyUniqueIds}) changes,
     * exactly the shipped {@code ALTER TABLE ... ORDER BY} reorder shape (see {@link #createRangeRewriteJob}).
     * Runs under the MV table WRITE lock already held by
     * {@code AlterJobExecutor.visitAlterMaterializedViewStatement} -- does NOT acquire a lock of its own.
     *
     * <p>Unlike {@link #buildRangeRewriteJob}, this does not re-run the AUTO_INCREMENT gate from
     * {@link #needsRangeRewriteSchemaChange}: an AUTO_INCREMENT row-id column implies a PRIMARY_KEYS MV,
     * which {@code AlterMVClauseAnalyzerVisitor#validateKeysTypeRule} already rejects. Nor does it check the colocate prefix
     * rule ({@link #checkRangeColocatePrefix}) itself: {@code AlterMVJobExecutor#visitReorderColumnsClause} runs every
     * analysis rule of the statement, that one included, again on this MV under the lock, because
     * {@code ALTER MATERIALIZED VIEW ... SWAP WITH} can have put a different MV under the analyzed name.
     */
    void submitMvSortKeyRewriteJob(Database db, MaterializedView mv, List<Integer> sortKeyIdxes,
                                   List<Integer> sortKeyUniqueIds) throws StarRocksException {
        long baseIndexMetaId = mv.getBaseIndexMetaId();
        List<Column> newSchema = mv.getSchemaByIndexMetaId(baseIndexMetaId);
        short shortKeyColumnCount = GlobalStateMgr.calcShortKeyColumnCount(newSchema, null, sortKeyIdxes);

        final ComputeResource computeResource = resolveAndValidateComputeResource();

        long jobId = GlobalStateMgr.getCurrentState().getNextId();
        long shadowIndexMetaId = GlobalStateMgr.getCurrentState().getNextId();
        String shadowIndexName = SHADOW_NAME_PREFIX + mv.getIndexNameByMetaId(baseIndexMetaId);

        LakeMvSortKeyRewriteJob job = new LakeMvSortKeyRewriteJob(
                jobId, db.getId(), mv.getId(), mv.getName(), Config.alter_table_timeout_second * 1000L);
        populateRangeRewriteJob(job, newSchema, mv.getKeysType(), sortKeyIdxes, sortKeyUniqueIds,
                shadowIndexMetaId, baseIndexMetaId, shadowIndexName, shortKeyColumnCount, computeResource);
        job.setPinnedColocateWith(
                pinnedColocateWith(mv, newRangeRoutingColumns(newSchema, mv.getKeysType(), sortKeyIdxes)));

        // Capture BEFORE any suspend: a user-paused refresh task (or an INACTIVE MV, whose task is
        // paused) must not be silently resumed on settle/replay.
        Task task = GlobalStateMgr.getCurrentState().getTaskManager().getTask(mv);
        job.setRefreshWasActiveAtSubmit(task != null && task.getState() != Constants.TaskState.PAUSE);

        // Register the job and flip the MV to SCHEMA_CHANGE atomically, mirroring #process(...) below.
        GlobalStateMgr.getCurrentState().getEditLog().logAlterJob(job, wal -> {
            mv.setState(OlapTableState.SCHEMA_CHANGE);
            addAlterJobV2(job);
        });
    }

    /**
     * Project the new sort-key {@link Column}s out of the new schema: the columns at
     * {@code sortKeyIdxes} when an explicit sort key is set, else the key columns. Mirrors
     * {@link MetaUtils#getRangeDistributionColumns(OlapTable, long)} on the new schema.
     */
    private static List<Column> resolveSortKeyColumns(List<Column> newSchema, List<Integer> sortKeyIdxes) {
        List<Column> sortKeyColumns = new ArrayList<>();
        if (sortKeyIdxes != null) {
            for (Integer idx : sortKeyIdxes) {
                sortKeyColumns.add(newSchema.get(idx));
            }
        } else {
            for (Column column : newSchema) {
                if (column.isKey()) {
                    sortKeyColumns.add(column);
                }
            }
        }
        return sortKeyColumns;
    }

    @Override
    protected void runAfterLeaseValid() {
        super.runAfterLeaseValid();
        runAlterJobV2();
    }

    private void runAlterJobV2() {
        runAlterJobV2(alterJobsV2.values());
    }

    @VisibleForTesting
    void runAlterJobV2(Iterable<AlterJobV2> jobs) {
        for (AlterJobV2 alterJob : jobs) {
            if (!alterJob.jobState.isFinalState()) {
                runAlterJobV2Safely(alterJob);
            }
        }
    }

    public List<List<Comparable>> getOptimizeJobInfosByDb(Database db) {
        List<List<Comparable>> optimizeJobInfos = new LinkedList<>();
        getAlterJobV2Infos(db, AlterJobV2.JobType.OPTIMIZE, optimizeJobInfos);

        // sort by "JobId", "PartitionName", "CreateTime", "FinishTime", "IndexName", "IndexState"
        ListComparator<List<Comparable>> comparator = new ListComparator<List<Comparable>>(0, 1, 2, 3, 4, 5);
        optimizeJobInfos.sort(comparator);
        return optimizeJobInfos;
    }

    @Override
    public List<List<Comparable>> getAlterJobInfosByDb(Database db) {
        List<List<Comparable>> schemaChangeJobInfos = new LinkedList<>();
        getAlterJobV2Infos(db, AlterJobV2.JobType.SCHEMA_CHANGE, schemaChangeJobInfos);

        // sort by "JobId", "PartitionName", "CreateTime", "FinishTime", "IndexName", "IndexState"
        ListComparator<List<Comparable>> comparator = new ListComparator<List<Comparable>>(0, 1, 2, 3, 4, 5);
        schemaChangeJobInfos.sort(comparator);
        return schemaChangeJobInfos;
    }

    private void getAlterJobV2Infos(Database db, AlterJobV2.JobType type, List<AlterJobV2> alterJobsV2,
                                    List<List<Comparable>> schemaChangeJobInfos) {
        for (AlterJobV2 alterJob : alterJobsV2) {
            if (alterJob.getDbId() != db.getId()) {
                continue;
            }
            if (alterJob.getType() != type) {
                continue;
            }
            alterJob.getInfo(schemaChangeJobInfos);
        }
    }

    private void getAlterJobV2Infos(Database db, AlterJobV2.JobType type, List<List<Comparable>> schemaChangeJobInfos) {
        getAlterJobV2Infos(db, type, ImmutableList.copyOf(alterJobsV2.values()), schemaChangeJobInfos);
    }

    @VisibleForTesting
    @Nullable
    public AlterJobV2 analyzeAndCreateJob(List<AlterClause> alterClauses, Database db, OlapTable olapTable) throws
            StarRocksException {
        //alterClauses can or cannot light schema change
        if (olapTable == null) {
            throw new DdlException("olapTable is null");
        }
        // Lake-only ADD/DROP INDEX fast path. The classifier filters the
        // alter set; on a match we short-circuit into the dedicated Job
        // (LakeTableAddIndexJob / LakeTableDropIndexJob) that builds IDG
        // payloads on BE without rewriting segment data. On any unexpected
        // construction error we fall through to the regular path to stay
        // safe.
        //
        // Admission guards, mirroring the legacy path's under-lock checks
        // (finalAnalyze's state re-check and the per-clause insert-overwrite /
        // temp-partition guards below): the entry-point state check in
        // AlterJobExecutor is lock-free, so a concurrent ALTER can pass it and
        // reach here after this table already entered SCHEMA_CHANGE. Skipping
        // the fast path here lets the legacy path raise its canonical error
        // instead of admitting a second live job on the same table.
        boolean fastPathAdmissible = isLakeIndexFastPathAdmissible(olapTable);
        if (!fastPathAdmissible) {
            LOG.info("lake index fast path not admissible for table {} (state={}); "
                    + "falling through to regular path", olapTable.getName(), olapTable.getState());
        } else if (SchemaChangeIndexFastPathClassifier.shouldUseAddIndexFastPath(olapTable, alterClauses)) {
            if (everyNodeHandlesLakeIndexFastPath(olapTable)) {
                AlterJobV2 fastPathJob = tryBuildLakeAddIndexJob(db, olapTable, alterClauses);
                if (fastPathJob != null) {
                    LOG.info("ADD INDEX fast path selected for table {}", olapTable.getName());
                    return fastPathJob;
                }
                LOG.info("ADD INDEX fast path eligible but build failed; falling through to regular path "
                        + "for table {}", olapTable.getName());
            }
        } else if (SchemaChangeIndexFastPathClassifier.shouldUseDropIndexFastPath(olapTable, alterClauses)) {
            if (everyNodeHandlesLakeIndexFastPath(olapTable)) {
                AlterJobV2 fastPathJob = tryBuildLakeDropIndexJob(db, olapTable, alterClauses);
                if (fastPathJob != null) {
                    LOG.info("DROP INDEX fast path selected for table {}", olapTable.getName());
                    return fastPathJob;
                }
                LOG.info("DROP INDEX fast path eligible but build failed; falling through to regular path "
                        + "for table {}", olapTable.getName());
            }
        } else {
            // Plain bloom filter fast path — triggered by ALTER TABLE SET
            // ("bloom_filter_columns" = ...). Only pure-add and pure-drop
            // cases are accepted; mixed / fpp-change cases fall through to
            // the legacy segment-rewrite SchemaChangeJobV2.
            SchemaChangeIndexFastPathClassifier.BloomFilterDelta bfDelta =
                    SchemaChangeIndexFastPathClassifier.classifyBloomFilterChange(olapTable, alterClauses);
            if (bfDelta != null && everyNodeHandlesLakeIndexFastPath(olapTable)) {
                AlterJobV2 fastPathJob = null;
                if (bfDelta.isPureAdd()) {
                    // A column may carry at most one of {plain bloom filter, ngram
                    // bloom filter}. The regular schema-change path enforces this
                    // via IndexAnalyzer.analyseBfWithNgramBf; the fast path must
                    // too, otherwise SET ("bloom_filter_columns"=...) on a column
                    // that already has an NGRAMBF index is silently accepted.
                    Set<ColumnId> addedBfColumnIds = Sets.newTreeSet(ColumnId.CASE_INSENSITIVE_ORDER);
                    for (String columnName : bfDelta.added) {
                        Column bfColumn = olapTable.getColumn(columnName);
                        if (bfColumn != null) {
                            addedBfColumnIds.add(bfColumn.getColumnId());
                        }
                    }
                    IndexAnalyzer.analyseBfWithNgramBf(olapTable, new HashSet<>(olapTable.getIndexes()),
                            addedBfColumnIds);
                    fastPathJob = tryBuildLakeAddBloomFilterJob(db, olapTable, bfDelta.added);
                } else if (bfDelta.isPureDrop()) {
                    fastPathJob = tryBuildLakeDropBloomFilterJob(db, olapTable, bfDelta.dropped);
                }
                if (fastPathJob != null) {
                    LOG.info("BF fast path selected for table {} (added={}, dropped={})",
                            olapTable.getName(), bfDelta.added, bfDelta.dropped);
                    return fastPathJob;
                }
                LOG.info("BF fast path eligible but build failed; falling through to regular path "
                        + "for table {}", olapTable.getName());
            }
        }
        boolean fastSchemaEvolution = olapTable.getUseFastSchemaEvolution();
        //for multi add colmuns clauses
        IntSupplier colUniqueIdSupplier = new IntSupplier() {
            private int pendingMaxColUniqueId = olapTable.getMaxColUniqueId();

            @Override
            public int getAsInt() {
                pendingMaxColUniqueId++;
                return pendingMaxColUniqueId;
            }
        };

        // index meta id -> index schema
        Map<Long, LinkedList<Column>> indexMetaIdToSchema = new HashMap<>();
        for (Map.Entry<Long, List<Column>> entry : olapTable.getIndexMetaIdToSchema().entrySet()) {
            indexMetaIdToSchema.put(entry.getKey(), new LinkedList<>(entry.getValue()));
        }
        List<Index> newIndexes = olapTable.getCopiedIndexes();
        Map<String, String> propertyMap = new HashMap<>();
        Set<String> modifyFieldColumns = new HashSet<>();
        Map<Long, Set<String>> alterIndexMetaIdToIncrVarcharLenColNames = new HashMap<>();
        // Set when an ADD COLUMN of a key column on a shared-data range table is routed
        // (needsRangeRewriteSchemaChange). Instead of early-returning the K-tablet rewrite job here,
        // clause processing continues through finalAnalyze so the resolved schema + short-key count are
        // available; the dispatch tail then classifies it as either a metadata-only trailing sort-key
        // add (async schema-evolution job) or the rewrite fallback.
        boolean rangeKeyAddPending = false;
        // Set when a MODIFY COLUMN that widens an integer range sort-key column on a shared-data range
        // table is routed (needsRangeRewriteSchemaChange + modifyColumnWidensRangeSortKeyIntType). Like
        // rangeKeyAddPending, clause processing continues through finalAnalyze (preserving its
        // compatibility / partition-column / short-key validation); the dispatch tail then builds the
        // K-tablet rewrite job with the widened schema and the preserved sort key.
        boolean rangeKeyWidenPending = false;
        List<AlterClause> effectiveAlterClauses = new ArrayList<>();
        // NOTE: be very careful with the order of processing alter clauses and early return!!!
        // It is in a for-loop!
        for (AlterClause alterClause : alterClauses) {
            if (alterClause instanceof AlterTableColumnClause) {
                if (!propertyMap.isEmpty()) {
                    throw new DdlException("reduplicated PROPERTIES");
                }
                propertyMap.putAll(((AlterTableColumnClause) alterClause).getProperties());
            } else if (alterClause instanceof ModifyTablePropertiesClause) {
                if (!propertyMap.isEmpty()) {
                    throw new DdlException("reduplicated PROPERTIES");
                }
                propertyMap.putAll(((ModifyTablePropertiesClause) alterClause).getProperties());
            }

            if (GlobalStateMgr.getCurrentState().getInsertOverwriteJobMgr().hasRunningOverwriteJob(olapTable.getId())) {
                // because insert overwrite will create tmp partitions
                throw new DdlException("Table[" + olapTable.getName() + "] is doing insert overwrite job, " +
                        "please start schema change after insert overwrite finished");
            }
            // the following operations can not be done when there are temp partitions exist.
            if (olapTable.existTempPartitions()) {
                throw new DdlException("Can not alter table when there are temp partitions in table");
            }

            alterClause = skipExistingAddColumns(alterClause, olapTable, indexMetaIdToSchema);
            if (alterClause == null) {
                continue;
            }
            effectiveAlterClauses.add(alterClause);

            if (alterClause instanceof AddColumnClause) {
                // add column
                fastSchemaEvolution &=
                        processAddColumn((AddColumnClause) alterClause, olapTable, indexMetaIdToSchema, colUniqueIdSupplier);
                AlterMetricRegistry.getInstance().updateAlterOperation(AlterMetricRegistry.AlterOperationType.ADD_COLUMN);
                if (needsRangeRewriteSchemaChange(olapTable, alterClause)) {
                    rangeKeyAddPending = true;
                }
            } else if (alterClause instanceof AddColumnsClause) {
                // add columns
                fastSchemaEvolution &=
                        processAddColumns((AddColumnsClause) alterClause, olapTable, indexMetaIdToSchema, colUniqueIdSupplier);
                AlterMetricRegistry.getInstance().updateAlterOperation(AlterMetricRegistry.AlterOperationType.ADD_COLUMN);
                if (needsRangeRewriteSchemaChange(olapTable, alterClause)) {
                    rangeKeyAddPending = true;
                }
            } else if (alterClause instanceof DropColumnClause) {
                DropColumnClause dropColumnClause = (DropColumnClause) alterClause;
                // check relative mvs with the modified column
                Set<String> modifiedColumns = Set.of(dropColumnClause.getColName());
                AlterMVJobExecutor.checkModifiedColumWithMaterializedViews(olapTable, modifiedColumns);

                // drop column and drop indexes on this column
                fastSchemaEvolution &=
                        processDropColumn((DropColumnClause) alterClause, olapTable, indexMetaIdToSchema,
                                newIndexes);
                AlterMetricRegistry.getInstance().updateAlterOperation(AlterMetricRegistry.AlterOperationType.DROP_COLUMN);

                List<Column> postDropBaseSchema = indexMetaIdToSchema.get(olapTable.getBaseIndexMetaId());
                if (needsRangeRewriteSchemaChange(olapTable, dropColumnClause)) {
                    // The routed early-return bypasses finalAnalyze, and the range-specific reject was
                    // already relaxed above, so the finalAnalyze validations that still apply must be
                    // re-run HERE and an invalid post-drop schema rejected with a precise error --
                    // never fall through to the normal (non-rewrite) job, which for a range sort-key
                    // change would produce invalid tablet boundaries.
                    // (a) Partition column cannot be dropped -- finalAnalyze's checkPartitionColumnChange
                    //     is bypassed by the early return. checkDistributionColumnChange checks nothing for a
                    //     non-colocate range table (RangeDistributionInfo.getDistributionColumns() ==
                    //     emptyList), and for a range colocate table the job builder applies the colocate
                    //     prefix rule instead, so it is intentionally not re-run: dropping a range sort-key
                    //     column IS the routed operation.
                    checkPartitionColumnChange(olapTable, postDropBaseSchema, olapTable.getBaseIndexMetaId(), null);
                    // (b) key-set invariants (>=1 key, keys form a prefix).
                    if (!rangeRewriteKeySchemaIsValid(postDropBaseSchema)) {
                        throw new DdlException("DROP COLUMN " + dropColumnClause.getColName()
                                + " would leave no key column on range-distribution table " + olapTable.getName());
                    }
                    // (c) processDropColumn() above already removed any secondary index (BITMAP/GIN/NGRAM)
                    //     on the dropped column from newIndexes -- a copy -- not from OlapTable.indexes
                    //     itself. The routed early return never commits newIndexes back onto the table
                    //     (that happens in finalAnalyze, which this path bypasses), so silently continuing
                    //     would leave OlapTable.indexes referencing a now-missing column. Reject instead.
                    Column droppedColumnForIndexCheck = olapTable.getColumn(dropColumnClause.getColName());
                    if (droppedColumnForIndexCheck != null && olapTable.getIndexes().stream()
                            .anyMatch(index -> index.getColumns().stream()
                                    .anyMatch(c -> c.equalsIgnoreCase(droppedColumnForIndexCheck.getColumnId())))) {
                        throw new DdlException("DROP COLUMN of a range sort-key column that has a secondary index "
                                + "(BITMAP/GIN/NGRAM) is not supported on range-distribution tables; drop the index "
                                + "first with DROP INDEX. Column: " + dropColumnClause.getColName());
                    }
                    // (c') A plain bloom filter is tracked on OlapTable.bfColumns, NOT in getIndexes(), so
                    //     the secondary-index check above misses it. The routed early return never re-writes
                    //     the bloom-filter set, so dropping a bloom-filter column would leave a dangling
                    //     ColumnId after the flip. Reject; the user must remove it from bloom_filter_columns
                    //     first.
                    Set<String> bfColumnNames = olapTable.getBfColumnNames();
                    if (bfColumnNames != null && bfColumnNames.stream()
                            .anyMatch(n -> n.equalsIgnoreCase(dropColumnClause.getColName()))) {
                        throw new DdlException("DROP COLUMN of a range sort-key column that has a bloom filter is "
                                + "not supported on range-distribution tables; remove it from "
                                + "bloom_filter_columns first. Column: " + dropColumnClause.getColName());
                    }
                    if (alterClauses.size() > 1) {
                        throw new DdlException("DROP COLUMN that changes the range sort key on a "
                                + "range-distribution table can not be combined with other alter operations");
                    }
                    // Compute the EXPLICIT post-drop range sort key = current range sort key minus the
                    // dropped column, remapped to post-drop positions, and build the job directly. Do NOT
                    // use createRangeRewriteJob(List<Column>) (it forces sortKeyIdxes=null ->
                    // resolveSortKeyColumns derives from isKey()): a DUP table whose explicit ORDER BY is a
                    // superset of KEY() (e.g. KEY(k1) ORDER BY(k1,k2,k3)) would silently lose its non-key
                    // sort-key columns.
                    List<String> oldSortKeyNames =
                            MetaUtils.getPhysicalSortKeyColumns(olapTable, olapTable.getBaseIndexMetaId())
                                    .stream().map(Column::getName).collect(Collectors.toList());
                    List<Integer> dropSortKeyIdxes = new ArrayList<>();
                    List<Integer> dropSortKeyUniqueIds = new ArrayList<>();
                    boolean useSortKeyUniqueId = true;
                    for (String skName : oldSortKeyNames) {
                        if (skName.equalsIgnoreCase(dropColumnClause.getColName())) {
                            continue;
                        }
                        for (int i = 0; i < postDropBaseSchema.size(); i++) {
                            if (postDropBaseSchema.get(i).getName().equalsIgnoreCase(skName)) {
                                dropSortKeyIdxes.add(i);
                                // Mirror processModifySortKeyColumn: only carry sort-key unique ids when
                                // every surviving sort-key column has one. A table whose columns predate
                                // unique-id assignment (uniqueId == COLUMN_UNIQUE_ID_INIT_VALUE) must fall
                                // back to positional idxes; otherwise the flipped index stores a bogus
                                // sentinel [-1, ...] that a later alter would mis-resolve by uniqueId.
                                if (useSortKeyUniqueId
                                        && postDropBaseSchema.get(i).getUniqueId() > Column.COLUMN_UNIQUE_ID_INIT_VALUE) {
                                    dropSortKeyUniqueIds.add(postDropBaseSchema.get(i).getUniqueId());
                                } else {
                                    useSortKeyUniqueId = false;
                                    dropSortKeyUniqueIds.clear();
                                }
                                break;
                            }
                        }
                    }
                    if (dropSortKeyIdxes.isEmpty()) {
                        // The dropped column was the entire explicit sort key (e.g. KEY(k1, k2)
                        // ORDER BY(k1)); fall back to the key-derived sort key (the remaining key
                        // columns), as a range table with no explicit ORDER BY resolves. Guaranteed
                        // non-empty by the rangeRewriteKeySchemaIsValid check above (>=1 key remains).
                        short fallbackShortKeyCount = GlobalStateMgr.calcShortKeyColumnCount(postDropBaseSchema, null);
                        return inactivatingDependentMvsAfter(olapTable, buildRangeRewriteJob(db, olapTable,
                                olapTable.getBaseIndexMetaId(), postDropBaseSchema, olapTable.getKeysType(), null, null,
                                fallbackShortKeyCount));
                    }
                    short dropShortKeyCount =
                            GlobalStateMgr.calcShortKeyColumnCount(postDropBaseSchema, null, dropSortKeyIdxes);
                    return inactivatingDependentMvsAfter(olapTable, buildRangeRewriteJob(db, olapTable,
                            olapTable.getBaseIndexMetaId(), postDropBaseSchema, olapTable.getKeysType(), dropSortKeyIdxes,
                            dropSortKeyUniqueIds, dropShortKeyCount));
                }
            } else if (alterClause instanceof ModifyColumnClause) {
                ModifyColumnClause modifyColumnClause = (ModifyColumnClause) alterClause;

                // A MODIFY COLUMN that only changes the comment does not need a schema change job; route it to
                // the lightweight ModifyColumnCommentClause path instead, mirroring the explicit
                // MODIFY COLUMN COMMENT syntax (including its restriction against batching). This is checked
                // before processModifyColumn so a comment-only change on a primary key column is not rejected
                // by the key-column validation there.
                if (isCommentOnlyModification(modifyColumnClause, olapTable)) {
                    // AlterTableStatementAnalyzer.checkAlterOpConflict() allows batch processing SCHEMA_CHANGE clauses.
                    if (alterClauses.size() > 1) {
                        throw new DdlException("MODIFY COLUMN COMMENT can not be combined with other alter operations");
                    }
                    ColumnDef columnDef = modifyColumnClause.getColumnDef();
                    ModifyColumnCommentClause commentClause = new ModifyColumnCommentClause(
                            columnDef.getName(), columnDef.getComment(), modifyColumnClause.getPos());
                    processModifyColumnComment(commentClause, db, olapTable, indexMetaIdToSchema);
                    return null;
                }

                // check relative mvs with the modified column
                Set<String> modifiedColumns = Set.of(modifyColumnClause.getColumnDef().getName());
                AlterMVJobExecutor.checkModifiedColumWithMaterializedViews(olapTable, modifiedColumns);

                // modify column
                fastSchemaEvolution &= processModifyColumn(modifyColumnClause, olapTable, indexMetaIdToSchema,
                                                           alterIndexMetaIdToIncrVarcharLenColNames);
                AlterMetricRegistry.getInstance().updateAlterOperation(AlterMetricRegistry.AlterOperationType.MODIFY_COLUMN);
                List<Column> postFlipBaseSchema = indexMetaIdToSchema.get(olapTable.getBaseIndexMetaId());
                boolean routedRangeRewrite = needsRangeRewriteSchemaChange(olapTable, modifyColumnClause);
                if (routedRangeRewrite && modifyColumnWidensRangeSortKeyIntType(olapTable, modifyColumnClause)) {
                    // An in-scope integer widen of a range sort-key column on a shared-data range table:
                    // route to the K-tablet data rewrite (data is recast to the wider type, boundaries
                    // re-sampled). Do NOT early-return -- continue through finalAnalyze (compatibility /
                    // partition-column / short-key validation), then build the job in the dispatch tail.
                    rangeKeyWidenPending = true;
                }
                if (routedRangeRewrite
                        && modifyColumnShiftsRangeSortKey(olapTable, modifyColumnClause)
                        && rangeRewriteKeySchemaIsValid(postFlipBaseSchema)) {
                    // A keyness flip on a shared-data range table whose flip shifts the range sort key:
                    // re-route/re-sort/re-aggregate all data into a freshly sampled K-tablet shadow
                    // index and flip. Routed here (early return), bypassing finalAnalyze, because a
                    // keyness flip changes the column's aggregation type -- which the generic
                    // compatibility check rejects -- but the rewrite re-aggregates under the new key.
                    // Only a post-flip schema that still satisfies finalAnalyze's key invariants (at least
                    // one key column, every value after every key) is routed; an invalid flip -- the
                    // last/only key demoted to a value, or a value column promoted ahead of a key -- falls
                    // through to finalAnalyze, which rejects it synchronously with the precise "No key
                    // column left" / "value should be after key" error instead of the rewrite job failing
                    // asynchronously later.
                    if (alterClauses.size() > 1) {
                        throw new DdlException("MODIFY COLUMN that changes keyness on a range-distribution table "
                                + "can not be combined with other alter operations");
                    }
                    // This return bypasses finalAnalyze, so two of its jobs have to be done here.
                    // First: a property attached to this same statement would be collected into
                    // propertyMap and then never consumed -- the rewrite job builds its shadow
                    // schema from the table's current set and nothing writes a new one back, so the
                    // flip would succeed while the compression request disappeared.
                    if (propertyMap.containsKey(PropertyAnalyzer.PROPERTIES_ZSTD_COMPRESSION_COLUMNS)) {
                        throw new DdlException(PropertyAnalyzer.PROPERTIES_ZSTD_COMPRESSION_COLUMNS
                                + " can not be changed by the same ALTER that changes the keyness of a column "
                                + "on a range-distribution table; run it as a separate ALTER TABLE ... SET");
                    }
                    // Second: the nominated columns must still be eligible under the post-flip schema.
                    // Promoting one of them to a key would otherwise leave the property naming a key
                    // column, which CREATE TABLE rejects when the emitted DDL is replayed.
                    checkZstdCompressionColumnsStillEligible(olapTable.getZstdCompressionColumnIds(),
                            postFlipBaseSchema);
                    return inactivatingDependentMvsAfter(olapTable,
                            createRangeRewriteJob(db, olapTable, postFlipBaseSchema));
                }
            } else if (alterClause instanceof ModifyColumnCommentClause) {
                // AlterTableStatementAnalyzer.checkAlterOpConflict() allows batch processing SCHEMA_CHANGE clauses.
                if (alterClauses.size() > 1) {
                    throw new DdlException("MODIFY COLUMN COMMENT can not be combined with other alter operations");
                }
                processModifyColumnComment((ModifyColumnCommentClause) alterClause, db, olapTable, indexMetaIdToSchema);
                return null;
            } else if (alterClause instanceof AddFieldClause) {
                if (RunMode.isSharedDataMode() && !Config.enable_alter_struct_column) {
                    throw new DdlException("Add field for struct column is disable in shared-data mode, " +
                            "please check `enable_alter_struct_column` in FE configure and `lake_enable_alter_struct` " +
                            "in all BE/CN configure");
                }
                if (!fastSchemaEvolution) {
                    throw new DdlException("Add field for struct column require table enable fast schema evolution");
                }
                AddFieldClause addFieldClause = (AddFieldClause) alterClause;
                modifyFieldColumns = Set.of(addFieldClause.getColName());
                AlterMVJobExecutor.checkModifiedColumWithMaterializedViews(olapTable, modifyFieldColumns);
                int id = colUniqueIdSupplier.getAsInt();
                processAddField((AddFieldClause) alterClause, olapTable, indexMetaIdToSchema, id, newIndexes);
            } else if (alterClause instanceof DropFieldClause) {
                if (RunMode.isSharedDataMode() && !Config.enable_alter_struct_column) {
                    throw new DdlException("Drop field for struct column is disable in shared-data mode, " +
                            "please check `enable_alter_struct_column` in FE configure and `lake_enable_alter_struct` " +
                            "in all BE/CN configure");
                }
                if (!fastSchemaEvolution) {
                    throw new DdlException("Drop field for struct column require table enable fast schema evolution");
                }
                DropFieldClause dropFieldClause = (DropFieldClause) alterClause;
                modifyFieldColumns = Set.of(dropFieldClause.getColName());
                AlterMVJobExecutor.checkModifiedColumWithMaterializedViews(olapTable, modifyFieldColumns);
                processDropField((DropFieldClause) alterClause, olapTable, indexMetaIdToSchema, newIndexes);
            } else if (alterClause instanceof ReorderColumnsClause) {
                // reorder column
                fastSchemaEvolution = false;
                if (changeSortKeyColumn((ReorderColumnsClause) alterClause, olapTable)) {
                    // AlterTableStatementAnalyzer.checkAlterOpConflict() allows batch processing SCHEMA_CHANGE clauses.
                    if (alterClauses.size() > 1) {
                        // This must be checked because it will do early return later.
                        throw new DdlException("MODIFY SORT KEY COLUMNS can not be combined with other alter operations");
                    }
                    // do modify sort key column
                    List<Integer> sortKeyIdxes = new ArrayList<>();
                    List<Integer> sortKeyUniqueIds = new ArrayList<>();
                    processModifySortKeyColumn((ReorderColumnsClause) alterClause, olapTable, indexMetaIdToSchema, sortKeyIdxes,
                            sortKeyUniqueIds);
                    if (needsRangeRewriteSchemaChange(olapTable, alterClause)) {
                        return inactivatingDependentMvsAfter(olapTable,
                                createRangeRewriteJob(db, olapTable, sortKeyIdxes, sortKeyUniqueIds));
                    }
                    // If optimized olap table contains related mvs, set those mv state to inactive.
                    AlterMVJobExecutor.inactiveRelatedMaterializedViewsRecursive(olapTable,
                            MaterializedViewExceptions.inactiveReasonForBaseTableReorderColumns(olapTable.getName()));
                    return createJobForProcessModifySortKeyColumn(db.getId(), olapTable, sortKeyIdxes, sortKeyUniqueIds);
                } else {
                    processReorderColumn((ReorderColumnsClause) alterClause, olapTable, indexMetaIdToSchema);
                    // If optimized olap table contains related mvs, set those mv state to inactive.
                    AlterMVJobExecutor.inactiveRelatedMaterializedViewsRecursive(olapTable,
                            MaterializedViewExceptions.inactiveReasonForBaseTableReorderColumns(olapTable.getName()));
                }
            } else if (alterClause instanceof ModifyTablePropertiesClause) {
                // modify table properties
                // do nothing, properties are already in propertyMap
                fastSchemaEvolution = false;
            } else if (alterClause instanceof CreateIndexClause) {
                fastSchemaEvolution = false;
                processAddIndex((CreateIndexClause) alterClause, olapTable, newIndexes);
            } else if (alterClause instanceof DropIndexClause) {
                fastSchemaEvolution = false;
                processDropIndex((DropIndexClause) alterClause, olapTable, newIndexes);
            } else if (alterClause instanceof OptimizeClause) {
                // AlterTableStatementAnalyzer.checkAlterOpConflict() ensures the OPTIMIZE clause is alone.
                Preconditions.checkState(alterClauses.size() == 1);
                return createOptimizeTableJob((OptimizeClause) alterClause, db, olapTable, propertyMap);
            } else {
                Preconditions.checkState(false);
            }
        } // end for alter clauses

        if (effectiveAlterClauses.isEmpty()) {
            // Every clause was an ADD COLUMN IF NOT EXISTS whose columns all exist. PROPERTIES belong to the
            // whole statement, so a statement that adds nothing applies none of them: it creates no job, and
            // a rerun does not fail with "Bloom filter index has no change".
            propertyMap.clear();
        }

        if (propertyMap.containsKey(PropertyAnalyzer.PROPERTIES_ZSTD_COMPRESSION_COLUMNS)) {
            // A column clause may carry table properties ("ADD COLUMN c STRING PROPERTIES (...)"),
            // and those keep the fast-schema-evolution path eligible. Both fast jobs finish by
            // rebuilding the schema and the indexes and never persist this table-level property,
            // so the change would reach the tablets and then be lost from FE metadata, leaving
            // SHOW CREATE TABLE and every later tablet on the old setting. A ModifyTableProperties
            // clause already leaves the fast path for the same reason.
            fastSchemaEvolution = false;
        }

        SchemaChangeData schemaChangeData = finalAnalyze(db, olapTable, indexMetaIdToSchema, propertyMap, newIndexes,
                modifyFieldColumns, alterIndexMetaIdToIncrVarcharLenColNames);
        if (schemaChangeData.isShortKeyChanged() || schemaChangeData.isBloomFilterColumnsChanged()) {
            fastSchemaEvolution = false;
        }

        // After finalAnalyze, so a statement it already rejects keeps its own message.
        checkBitmapIndexesForTypeChange(olapTable, newIndexes, indexMetaIdToSchema);
        checkBloomFilterColumnsForTypeChange(olapTable, schemaChangeData.getBloomFilterColumns(),
                indexMetaIdToSchema);

        if (schemaChangeData.getNewIndexMetaIdToSchema().isEmpty() && !schemaChangeData.isHasIndexChanged()) {
            // Nothing changed.
            return null;
        }

        AlterMVJobExecutor.checkMaterializedViewDefinitionsWithSchema(olapTable, indexMetaIdToSchema, "change schema");

        // Both routed branches below return before the fastSchemaEvolution flag set above is ever
        // read, and neither job carries this property: the async trailing-key job updates the tablet
        // schemas but its updateCatalogUnprotected never calls setZstdCompressionColumns, and the
        // K-tablet rewrite builds its shadow schema from the table's current (old) set. Accepting the
        // request here would report success and then lose it, so say no and let the caller issue it
        // on its own. (bloom_filter_columns has the same hole on these routes; it predates this.)
        if ((rangeKeyAddPending || rangeKeyWidenPending) && schemaChangeData.isZstdCompressionColumnsChanged()) {
            throw new DdlException(PropertyAnalyzer.PROPERTIES_ZSTD_COMPRESSION_COLUMNS
                    + " can not be changed by the same ALTER that adds or widens a key column of a "
                    + "range-distribution table; run it as a separate ALTER TABLE ... SET");
        }

        if (rangeKeyAddPending) {
            // A routed ADD of a key column on a shared-data range table: if the resolved change is a
            // metadata-only trailing sort-key add, run the async schema-evolution job that reprojects
            // tablet ranges in place; otherwise fall back to the K-tablet data-rewrite job. The
            // metadata-only route only applies to a single-clause ADD -- a multi-clause batch (e.g. ADD
            // + MODIFY) must fall through to buildRoutedAddKeyColumnJob, which rejects it precisely,
            // rather than shipping the other clause's change under the new schema with no data rewrite.
            if (effectiveAlterClauses.size() == 1) {
                AlterJobV2 metadataOnlyJob = tryCreateMetadataOnlyTrailingKeyAddJob(olapTable, schemaChangeData);
                if (metadataOnlyJob != null) {
                    return metadataOnlyJob;
                }
            }
            return buildRoutedAddKeyColumnJob(db, olapTable, indexMetaIdToSchema, effectiveAlterClauses);
        }

        if (rangeKeyWidenPending) {
            // A routed in-scope integer widen of a range sort-key column on a shared-data range table:
            // rewrite all data into the wider type via a freshly sampled K-tablet shadow index, keeping
            // the existing sort key. Single-clause only (mirrors the keyness-flip / ADD routing): a batch
            // must not ship another clause's change under the rewritten schema.
            if (effectiveAlterClauses.size() > 1) {
                throw new DdlException("MODIFY COLUMN that widens a range sort-key column on a "
                        + "range-distribution table can not be combined with other alter operations");
            }
            return inactivatingDependentMvsAfter(olapTable, createRangeRewriteJobForKeyWiden(db, olapTable,
                    indexMetaIdToSchema.get(olapTable.getBaseIndexMetaId())));
        }

        if (!fastSchemaEvolution) {
            return createJob(schemaChangeData);
        } else if (RunMode.isSharedNothingMode() ||
                (olapTable instanceof LakeTable && ((LakeTable) olapTable).isFastSchemaEvolutionV2()) ||
                (olapTable instanceof LakeMaterializedView && ((LakeMaterializedView) olapTable).isFastSchemaEvolutionV2())) {
            updateCatalogForFastSchemaEvolution(schemaChangeData);
            return null;
        } else {
            return createFastSchemaEvolutionJobInSharedDataMode(schemaChangeData);
        }
    }

    // A rewrite carries every BITMAP index on a column over to the column's new type, and the BE can only
    // write a bitmap dictionary for the types CREATE INDEX accepts. Check the statement's final index set
    // against the final types, so an index added or dropped in the same statement is accounted for. Every
    // materialized index is checked, not just the base one: an index may cover a column that only a rollup
    // (synchronous MV) carries. Only columns that are new to a staged schema or whose type changes there are
    // checked: a keyness change alone keeps the type, and an untouched column keeps whatever index it already has.
    private static void checkBitmapIndexesForTypeChange(OlapTable table, List<Index> indexes,
                                                        Map<Long, ? extends List<Column>> indexMetaIdToSchema)
            throws DdlException {
        for (Map.Entry<Long, ? extends List<Column>> entry : indexMetaIdToSchema.entrySet()) {
            Map<ColumnId, Column> oldColumns = MetaUtils.buildIdToColumn(table.getSchemaByIndexMetaId(entry.getKey()));
            Map<ColumnId, Column> newColumns = MetaUtils.buildIdToColumn(entry.getValue());
            for (Index index : indexes) {
                if (index.getIndexType() != IndexType.BITMAP) {
                    continue;
                }
                for (ColumnId columnId : index.getColumns()) {
                    Column oldColumn = oldColumns.get(columnId);
                    Column newColumn = newColumns.get(columnId);
                    if (newColumn == null || (oldColumn != null && newColumn.getType().equals(oldColumn.getType()))) {
                        continue;
                    }
                    String columnName = oldColumn != null ? oldColumn.getName()
                            : Column.removeNamePrefix(newColumn.getName());
                    try {
                        IndexAnalyzer.checkBitmapColumnType(columnName, newColumn.getPrimitiveType());
                    } catch (SemanticException e) {
                        throw new DdlException(e.getDetailMsg());
                    }
                }
            }
        }
    }

    // A cast can skip reading an old filter, but future writes still build one from the new schema.
    // Check only changed types: legacy metadata on an untouched column must not block other ALTERs.
    // DecimalV3 is writable by the BE for an inherited filter even though CREATE uses a stricter policy.
    private static void checkBloomFilterColumnsForTypeChange(OlapTable table, Set<ColumnId> bfColumns,
                                                             Map<Long, ? extends List<Column>> indexMetaIdToSchema)
            throws DdlException {
        if (bfColumns == null || bfColumns.isEmpty()) {
            return;
        }
        for (Map.Entry<Long, ? extends List<Column>> entry : indexMetaIdToSchema.entrySet()) {
            Map<ColumnId, Column> oldColumns = MetaUtils.buildIdToColumn(table.getSchemaByIndexMetaId(entry.getKey()));
            Map<ColumnId, Column> newColumns = MetaUtils.buildIdToColumn(entry.getValue());
            for (ColumnId columnId : bfColumns) {
                Column newColumn = newColumns.get(columnId);
                Column oldColumn = oldColumns.get(columnId);
                if (newColumn == null || (oldColumn != null && newColumn.getType().equals(oldColumn.getType()))) {
                    continue;
                }
                Type type = newColumn.getType();
                if ((type.isFixedPointType() && !type.isTinyint()) || type.isDecimalOfAnyVersion()
                        || type.isDateType() || type.isStringType()) {
                    continue;
                }
                String columnName = oldColumn != null ? oldColumn.getName()
                        : Column.removeNamePrefix(newColumn.getName());
                throw new DdlException("Invalid bloom filter column '" + columnName
                        + "': unsupported type " + newColumn.getPrimitiveType());
            }
        }
    }

    @Override
    public ShowResultSet process(List<AlterClause> alterClauses, Database db, OlapTable olapTable)
            throws StarRocksException {
        AlterJobV2 schemaChangeJob = analyzeAndCreateJob(alterClauses, db, olapTable);
        if (schemaChangeJob == null) {
            return null;
        }

        // 2. write edit log
        GlobalStateMgr.getCurrentState().getEditLog().logAlterJob(schemaChangeJob, wal -> {
            // set table state
            if (schemaChangeJob.getType() == AlterJobV2.JobType.OPTIMIZE) {
                olapTable.setState(OlapTableState.OPTIMIZE);
            } else {
                olapTable.setState(OlapTableState.SCHEMA_CHANGE);
            }
            addAlterJobV2(schemaChangeJob);
        });
        LOG.info("finished to create schema change job: {}", schemaChangeJob.getJobId());
        return null;
    }

    public AlterJobV2 createAlterMetaJob(AlterClause alterClause, Database db, OlapTable olapTable)
            throws StarRocksException {
        LakeTableAlterMetaJob alterMetaJob;
        if (alterClause instanceof ModifyTablePropertiesClause) {
            Map<String, String> properties = ((ModifyTablePropertiesClause) alterClause).getProperties();
            // update table meta
            // for now enable_persistent_index
            if (properties.size() > 1) {
                throw new DdlException("Only support alter one property in one stmt");
            }

            boolean enablePersistentIndex = false;
            String persistentIndexType = "";
            boolean enableFileBundling = false;
            TTabletMetaType metaType = TTabletMetaType.ENABLE_PERSISTENT_INDEX;
            String compactionStrategy = "";
            FlatJsonConfig flatJsonConfig = null;
            if (properties.containsKey(PropertyAnalyzer.PROPERTIES_ENABLE_PERSISTENT_INDEX)) {
                enablePersistentIndex = PropertyAnalyzer.analyzeBooleanProp(properties,
                        PropertyAnalyzer.PROPERTIES_ENABLE_PERSISTENT_INDEX, false);
                persistentIndexType = properties.getOrDefault(PropertyAnalyzer.PROPERTIES_PERSISTENT_INDEX_TYPE,
                        TableProperty.CLOUD_NATIVE_INDEX_TYPE);
                // Shared-data primary key tables only support the cloud-native persistent index.
                // The local-disk persistent index and the in-memory index are deprecated: disabling
                // the persistent index or switching to LOCAL is no longer allowed (migrating an
                // existing LOCAL table to CLOUD_NATIVE is still permitted). These restrictions only
                // apply to primary key tables; enable_persistent_index is a no-op for other key types.
                if (olapTable.getKeysType() == KeysType.PRIMARY_KEYS) {
                    if (!enablePersistentIndex) {
                        throw new DdlException("The persistent index can not be disabled for shared-data primary key " +
                                "tables, the in-memory index is no longer supported");
                    }
                    if (!TableProperty.CLOUD_NATIVE_INDEX_TYPE.equalsIgnoreCase(persistentIndexType)) {
                        throw new DdlException("Only cloud native persistent index (persistent_index_type = " +
                                "CLOUD_NATIVE) is supported for shared-data primary key tables, but got: " +
                                persistentIndexType);
                    }
                }
                boolean oldEnablePersistentIndex = olapTable.enablePersistentIndex();
                String oldPersistentIndexType = olapTable.getPersistentIndexType() == TPersistentIndexType.LOCAL ?
                        TableProperty.LOCAL_INDEX_TYPE : TableProperty.CLOUD_NATIVE_INDEX_TYPE;
                if (oldEnablePersistentIndex == enablePersistentIndex
                        && persistentIndexType == oldPersistentIndexType) {
                    LOG.info(String.format("table: %s enable_persistent_index is %s persistent_index_type is %s, "
                            + "nothing need to do", olapTable.getName(), enablePersistentIndex, persistentIndexType));
                    return null;
                }
            } else if (properties.containsKey(PropertyAnalyzer.PROPERTIES_PERSISTENT_INDEX_TYPE)) {
                // only support set persistent_index_type when enable_persistent_index is true
                enablePersistentIndex = olapTable.enablePersistentIndex();
                if (!enablePersistentIndex) {
                    throw new DdlException("enable_persistent_index is false, can not set persistent_index_type");
                }
                String oldPersistentIndexType = olapTable.getPersistentIndexType() == TPersistentIndexType.LOCAL ?
                        TableProperty.LOCAL_INDEX_TYPE : TableProperty.CLOUD_NATIVE_INDEX_TYPE;
                persistentIndexType = properties.getOrDefault(PropertyAnalyzer.PROPERTIES_PERSISTENT_INDEX_TYPE,
                        TableProperty.CLOUD_NATIVE_INDEX_TYPE);
                // Shared-data primary key tables only support the cloud-native persistent index; switching
                // to LOCAL is deprecated (migrating an existing LOCAL table to CLOUD_NATIVE is still allowed).
                if (olapTable.getKeysType() == KeysType.PRIMARY_KEYS
                        && !TableProperty.CLOUD_NATIVE_INDEX_TYPE.equalsIgnoreCase(persistentIndexType)) {
                    throw new DdlException("Only cloud native persistent index (persistent_index_type = " +
                            "CLOUD_NATIVE) is supported for shared-data primary key tables, but got: " +
                            persistentIndexType);
                }
                if (oldPersistentIndexType.equals(persistentIndexType)) {
                    LOG.info(String.format("table: %s persistent_index_type is %s, nothing need to do",
                            olapTable.getName(), persistentIndexType));
                    return null;
                }
            } else if (properties.containsKey(PropertyAnalyzer.PROPERTIES_FILE_BUNDLING)) {
                enableFileBundling = PropertyAnalyzer.analyzeBooleanProp(properties,
                            PropertyAnalyzer.PROPERTIES_FILE_BUNDLING, false);
                if (enableFileBundling == olapTable.isFileBundling()) {
                    LOG.info(String.format("table: %s file_bundling is %s, nothing need to do",
                            olapTable.getName(), enableFileBundling));
                    return null;
                }
                // Turning it off would strand this shape: CompactionScheduler drops an UNSHARE request
                // for a table that is not file-bundling, so a split already in flight would wait on a
                // rewrite that can never be scheduled -- the job never leaves CLEANING, the table never
                // leaves TABLET_RESHARD, and queries stay pinned to the parent index for good. A later
                // split would simply be refused by SplitTabletJobFactory. Refuse the property instead.
                if (!enableFileBundling && isSeparateSortKeyRangePrimaryKey(olapTable)) {
                    throw new DdlException("file_bundling cannot be disabled on a range-distributed primary key "
                            + "table whose ORDER BY key differs from the primary key");
                }
                metaType = TTabletMetaType.ENABLE_FILE_BUNDLING;
            } else if (properties.containsKey(PropertyAnalyzer.PROPERTIES_COMPACTION_STRATEGY)) {
                compactionStrategy = properties.getOrDefault(PropertyAnalyzer.PROPERTIES_COMPACTION_STRATEGY,
                        TableProperty.DEFAULT_COMPACTION_STRATEGY);
                metaType = TTabletMetaType.COMPACTION_STRATEGY;
            } else if (properties.containsKey(PropertyAnalyzer.PROPERTIES_LAKE_COMPACTION_MAX_PARALLEL)) {
                // lake_compaction_max_parallel is a pure FE property, only needs to update TableProperty
                // It will be read when FE sends compaction requests to BE
                String value = properties.get(PropertyAnalyzer.PROPERTIES_LAKE_COMPACTION_MAX_PARALLEL);
                int maxParallel = Integer.parseInt(value);
                int oldMaxParallel = olapTable.getLakeCompactionMaxParallel();
                if (maxParallel == oldMaxParallel) {
                    LOG.info("table: {} lake_compaction_max_parallel is {}, nothing need to do",
                            olapTable.getName(), maxParallel);
                    return null;
                }
                GlobalStateMgr.getCurrentState().getLocalMetastore().alterTableProperties(db, olapTable, properties);
                LOG.info("updated table: {} lake_compaction_max_parallel from {} to {}",
                        olapTable.getName(), oldMaxParallel, maxParallel);
                return null;
            } else if (properties.containsKey(PropertyAnalyzer.PROPERTIES_LIGHT_WEIGHT_TABLET_CREATION)) {
                // light_weight_tablet_creation is a pure FE property: it gates whether FE
                // dispatches CreateReplicaTask in CREATE TABLE / ADD PARTITION / schema change /
                // rollup paths. No CN-side state to flip. Use properties.get() (not
                // analyzeBooleanProp) so the key remains in the map for alterTableProperties
                // to dispatch on.
                boolean newValue = Boolean.parseBoolean(
                        properties.get(PropertyAnalyzer.PROPERTIES_LIGHT_WEIGHT_TABLET_CREATION));
                if (newValue == olapTable.isLightWeightTabletCreation()) {
                    LOG.info("table: {} light_weight_tablet_creation is {}, nothing need to do",
                            olapTable.getName(), newValue);
                    return null;
                }
                GlobalStateMgr.getCurrentState().getLocalMetastore().alterTableProperties(db, olapTable, properties);
                LOG.info("updated table: {} light_weight_tablet_creation to {}",
                        olapTable.getName(), newValue);
                return null;
            } else if (properties.containsKey(PropertyAnalyzer.PROPERTIES_CLOUD_NATIVE_FAST_SCHEMA_EVOLUTION_V2)) {
                return processAlterCloudNativeFastSchemaEvolutionV2Property(db, olapTable, properties).orElse(null);
            } else if (properties.containsKey(PropertyAnalyzer.PROPERTIES_FLAT_JSON_ENABLE)
                    || PropertyAnalyzer.containsFlatJsonTuningProperty(properties)) {
                FlatJsonConfig newConfig = olapTable.containsFlatJsonConfig()
                        ? new FlatJsonConfig(olapTable.getFlatJsonConfig())
                        : new FlatJsonConfig();
                newConfig.buildFromProperties(properties);
                // The analyzer's enabled-check ran without the table lock, so a concurrent ALTER
                // may have disabled flat_json since; re-validate against the locked state so a
                // factor change cannot land on a disabled config (mirrors updateFlatJsonConfigMeta).
                if (!newConfig.getFlatJsonEnable() && PropertyAnalyzer.containsFlatJsonTuningProperty(properties)) {
                    throw new DdlException("flat JSON configuration must be set after enabling flat JSON.");
                }
                newConfig.incVersion();
                metaType = TTabletMetaType.FLAT_JSON_CONFIG;
                flatJsonConfig = newConfig;
            } else {
                throw new DdlException("does not support alter " + properties.entrySet().iterator().next().getKey() +
                        " in shared_data mode");
            }

            long timeoutSecond = PropertyAnalyzer.analyzeTimeout(properties, Config.alter_table_timeout_second);
            if (metaType == TTabletMetaType.FLAT_JSON_CONFIG) {
                alterMetaJob = new LakeTableAlterMetaJob(GlobalStateMgr.getCurrentState().getNextId(),
                        db.getId(),
                        olapTable.getId(), olapTable.getName(), timeoutSecond * 1000 /* should be ms*/,
                        flatJsonConfig);
            } else {
                alterMetaJob = new LakeTableAlterMetaJob(GlobalStateMgr.getCurrentState().getNextId(),
                        db.getId(),
                        olapTable.getId(), olapTable.getName(), timeoutSecond * 1000 /* should be ms*/,
                        metaType, enablePersistentIndex, persistentIndexType, enableFileBundling, compactionStrategy);
            }
        } else {
            // shouldn't happen
            throw new DdlException("only support alter enable_persistent_index in shared_data mode");
        }
        return alterMetaJob;
    }

    public ShowResultSet processLakeTableAlterMeta(AlterClause alterClause, Database db, OlapTable olapTable)
            throws StarRocksException {
        if (olapTable.getState() != OlapTable.OlapTableState.NORMAL) {
            throw InvalidOlapTableStateException.of(olapTable.getState(), olapTable.getName());
        }
        AlterJobV2 alterMetaJob = createAlterMetaJob(alterClause, db, olapTable);
        if (alterMetaJob == null) {
            return null;
        }

        // 2. write edit log
        GlobalStateMgr.getCurrentState().getEditLog().logAlterJob(alterMetaJob, wal -> {
            // set table state
            olapTable.setState(OlapTableState.SCHEMA_CHANGE);
            addAlterJobV2(alterMetaJob);
        });
        LOG.info("finished to create alter meta job {} of cloud table: {}", alterMetaJob.getJobId(),
                olapTable.getName());
        return null;
    }

    public void processLakeTableDropPersistentIndex(AlterClause alterClause, Database db, OlapTable olapTable)
            throws StarRocksException {
        if (!olapTable.enablePersistentIndex() ||
                olapTable.getPersistentIndexType() != TPersistentIndexType.CLOUD_NATIVE) {
            LOG.warn(String.format("drop persistent index on table %s failed, it must be" +
                    " cloud_native persistent index", olapTable.getName()));
            throw new DdlException("drop persistent index only support cloud native index");
        }
        Set<Long> dropPindexTablets = ((DropPersistentIndexClause) alterClause).getTabletIds();
        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();

        for (Long tabletId : dropPindexTablets) {
            try {
                TabletMeta tabletMeta = invertedIndex.getTabletMeta(tabletId);
                if (tabletMeta == null) {
                    throw new DdlException(String.format("tablet %d is not exist", tabletId));
                }
                long partitionId = tabletMeta.getPhysicalPartitionId();
                PhysicalPartition partition = olapTable.getPhysicalPartition(partitionId);
                MaterializedIndex index = partition.getIndex(tabletMeta.getIndexId());
                Tablet tablet = index.getTablet(tabletId);
                LakeTablet lakeTablet = (LakeTablet) tablet;
                lakeTablet.setRebuildPindexVersion(partition.getVisibleVersion());
            } catch (Exception e) {
                LOG.warn(String.format("drop persistent index on tablet %d failed, error: %s",
                        tabletId, e.getMessage()));
                throw new DdlException(String.format("drop persistent index on tablet %d failed, error: %s",
                        tabletId, e.getMessage()));
            }
        }
    }

    public void updateTableMeta(Database db, String tableName, Map<String, String> properties,
                                TTabletMetaType metaType)
            throws DdlException {
        List<Partition> partitions = Lists.newArrayList();
        OlapTable olapTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(db.getFullName(), tableName);

        Locker locker = new Locker();
        locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.READ);
        try {
            partitions.addAll(olapTable.getPartitions());
        } finally {
            locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.READ);
        }

        boolean metaValue = false;
        if (metaType == TTabletMetaType.INMEMORY) {
            return;
        } else if (metaType == TTabletMetaType.ENABLE_PERSISTENT_INDEX) {
            metaValue = Boolean.parseBoolean(properties.get(PropertyAnalyzer.PROPERTIES_ENABLE_PERSISTENT_INDEX));
            if (metaValue == olapTable.enablePersistentIndex()) {
                return;
            }
        } else if (metaType == TTabletMetaType.WRITE_QUORUM) {
            TWriteQuorumType writeQuorum = WriteQuorum
                    .findTWriteQuorumByName(properties.get(PropertyAnalyzer.PROPERTIES_WRITE_QUORUM));
            if (writeQuorum == olapTable.writeQuorum()) {
                return;
            }
        } else if (metaType == TTabletMetaType.REPLICATED_STORAGE) {
            metaValue = Boolean.parseBoolean(properties.get(PropertyAnalyzer.PROPERTIES_REPLICATED_STORAGE));
            if (metaValue == olapTable.enableReplicatedStorage()) {
                return;
            }
        } else if (metaType == TTabletMetaType.BUCKET_SIZE) {
            long bucketSize = Long.parseLong(properties.get(PropertyAnalyzer.PROPERTIES_BUCKET_SIZE));
            if (!olapTable.allowBucketSizeSetting()) {
                throw new DdlException("Setting bucket size is not allowed: only supported for tables with RANDOM distribution " +
                        "and when 'enable_automatic_bucket' is enabled.");
            }
            if (bucketSize == olapTable.getAutomaticBucketSize()) {
                return;
            }
        } else if (metaType == TTabletMetaType.MUTABLE_BUCKET_NUM) {
            long mutableBucketNum = Long.parseLong(properties.get(PropertyAnalyzer.PROPERTIES_MUTABLE_BUCKET_NUM));
            if (mutableBucketNum == olapTable.getMutableBucketNum()) {
                return;
            }
        } else if (metaType == TTabletMetaType.ENABLE_LOAD_PROFILE) {
            boolean enableLoadProfile = Boolean.parseBoolean(properties.get(PropertyAnalyzer.PROPERTIES_ENABLE_LOAD_PROFILE));
            if (enableLoadProfile == olapTable.enableLoadProfile()) {
                return;
            }
        } else if (metaType == TTabletMetaType.BASE_COMPACTION_FORBIDDEN_TIME_RANGES) {
            String baseCompactionForbiddenTimeRanges = properties.get(
                    PropertyAnalyzer.PROPERTIES_BASE_COMPACTION_FORBIDDEN_TIME_RANGES);
            if (baseCompactionForbiddenTimeRanges.equals(olapTable.getBaseCompactionForbiddenTimeRanges())) {
                return;
            }
        } else if (metaType == TTabletMetaType.PRIMARY_INDEX_CACHE_EXPIRE_SEC) {
            int primaryIndexCacheExpireSec = Integer.parseInt(properties.get(
                    PropertyAnalyzer.PROPERTIES_PRIMARY_INDEX_CACHE_EXPIRE_SEC));
            if (primaryIndexCacheExpireSec == olapTable.primaryIndexCacheExpireSec()) {
                return;
            }
        } else {
            LOG.warn("meta type: {} does not support", metaType);
            return;
        }

        if (metaType == TTabletMetaType.INMEMORY || metaType == TTabletMetaType.ENABLE_PERSISTENT_INDEX) {
            for (Partition partition : partitions) {
                updatePartitionTabletMeta(db, olapTable.getName(), partition.getName(), metaValue, metaType);
            }
        }

        locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.WRITE);
        try {
            GlobalStateMgr.getCurrentState().getLocalMetastore().modifyTableMeta(db, olapTable, properties, metaType);
        } finally {
            locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.WRITE);
        }
    }

    public boolean updateFlatJsonConfigMeta(Database db, Long tableId, Map<String, String> properties,
                                            TTabletMetaType metaType) {
        FlatJsonConfig newFlatJsonConfig;
        boolean hasChanged = false;
        boolean isModifiedSuccess = true;
        OlapTable olapTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tableId);
        if (olapTable == null) {
            return false;
        }
        List<Partition> partitions = Lists.newArrayList();
        Locker locker = new Locker();
        locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.READ);
        try {
            if (!olapTable.containsFlatJsonConfig()) {
                newFlatJsonConfig = new FlatJsonConfig();
                hasChanged = true;
            } else {
                newFlatJsonConfig = new FlatJsonConfig(olapTable.getFlatJsonConfig());
            }
            partitions.addAll(olapTable.getPartitions());
        } finally {
            locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.READ);
        }
        // First check if flat_json.enable is being set to false
        boolean flatJsonEnabled = newFlatJsonConfig.getFlatJsonEnable();
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_FLAT_JSON_ENABLE)) {
            flatJsonEnabled = PropertyAnalyzer.analyzeFlatJsonEnabled(properties);
            if (flatJsonEnabled != newFlatJsonConfig.getFlatJsonEnable()) {
                newFlatJsonConfig.setFlatJsonEnable(flatJsonEnabled);
                hasChanged = true;
            }
        }
        
        // Check if other flat JSON properties are set when flat_json.enable is false
        if (!flatJsonEnabled && PropertyAnalyzer.containsFlatJsonTuningProperty(properties)) {
            throw new RuntimeException("flat JSON configuration must be set after enabling flat JSON.");
        }
        
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_FLAT_JSON_NULL_FACTOR)) {
            double flatJsonNullFactor = PropertyAnalyzer.analyzeFlatJsonNullFactor(properties);
            if (flatJsonNullFactor != newFlatJsonConfig.getFlatJsonNullFactor()) {
                newFlatJsonConfig.setFlatJsonNullFactor(flatJsonNullFactor);
                hasChanged = true;
            }
        }
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_FLAT_JSON_SPARSITY_FACTOR)) {
            double flatJsonSparsity = PropertyAnalyzer.analyzeFlatJsonSparsityFactor(properties);
            if (flatJsonSparsity != newFlatJsonConfig.getFlatJsonSparsityFactor()) {
                newFlatJsonConfig.setFlatJsonSparsityFactor(flatJsonSparsity);
                hasChanged = true;
            }
        }
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_FLAT_JSON_COLUMN_MAX)) {
            int flatJsonColumnMax = PropertyAnalyzer.analyzeFlatJsonColumnMax(properties);
            if (flatJsonColumnMax != newFlatJsonConfig.getFlatJsonColumnMax()) {
                newFlatJsonConfig.setFlatJsonColumnMax(flatJsonColumnMax);
                hasChanged = true;
            }
        }
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_FLAT_JSON_ZERO_NULL_SLOTS)) {
            boolean zeroNullSlots = PropertyAnalyzer.analyzeFlatJsonZeroNullSlots(properties);
            if (zeroNullSlots != newFlatJsonConfig.getZeroNullSlots()) {
                newFlatJsonConfig.setZeroNullSlots(zeroNullSlots);
                hasChanged = true;
            }
        }
        if (!hasChanged) {
            LOG.info("table {} flat json config is same as the previous config, so nothing need to do", olapTable.getName());
            return true;
        }

        locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.WRITE);
        try {
            // check for concurrent modifications by version
            if (olapTable.containsFlatJsonConfig()
                    && olapTable.getFlatJsonConfig().getVersion() != newFlatJsonConfig.getVersion()) {
                Map<String, String> newProperties = olapTable.getFlatJsonConfig().toProperties();
                newProperties.putAll(properties);
                newFlatJsonConfig.buildFromProperties(newProperties);
                newFlatJsonConfig.setVersion(olapTable.getFlatJsonConfig().getVersion());
                // Re-validate after rebasing onto the (possibly concurrently-modified) current
                // config: a factor change must not be silently merged onto a now-disabled config,
                // which would persist an invalid disabled-with-factor state (the factor is dropped
                // by toProperties() while disabled, diverging in-memory vs replay/failover).
                if (!newFlatJsonConfig.getFlatJsonEnable()
                        && PropertyAnalyzer.containsFlatJsonTuningProperty(properties)) {
                    throw new RuntimeException("flat JSON configuration must be set after enabling flat JSON.");
                }
            }
            newFlatJsonConfig.incVersion();
            GlobalStateMgr.getCurrentState().getLocalMetastore().modifyFlatJsonMeta(db, olapTable, newFlatJsonConfig);
        } catch (Exception e) {
            isModifiedSuccess = false;
        } finally {
            locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.WRITE);
        }

        if (isModifiedSuccess) {
            try {
                for (Partition partition : partitions) {
                    updateFlatJsonPartitionTabletMeta(db, olapTable.getName(), partition.getName(),
                            olapTable.getFlatJsonConfig());
                }
            } catch (DdlException e) {
                LOG.warn("Failed to execute updateFlatJsonPartitionTabletMeta", e);
            }
        }

        return isModifiedSuccess;
    }

    /**
     * Update one specified partition's flat_json_config by partition name of table
     */
    public void updateFlatJsonPartitionTabletMeta(Database db,
                                                  String tableName,
                                                  String partitionName,
                                                  FlatJsonConfig flatJsonConfig) throws DdlException {
        // be id -> Set<tablet id>
        Map<Long, Set<Long>> beIdToTabletId = Maps.newHashMap();
        OlapTable olapTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(db.getFullName(), tableName);
        if (olapTable == null) {
            throw new DdlException("Table[" + tableName + "] does not exist");
        }

        Locker locker = new Locker();
        locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.READ);
        try {
            Partition partition = olapTable.getPartition(partitionName);
            if (partition == null) {
                throw new DdlException(
                        "Partition[" + partitionName + "] does not exist in table[" + olapTable.getName() + "]");
            }

            for (PhysicalPartition physicalPartition : partition.getSubPartitions()) {
                MaterializedIndex baseIndex = physicalPartition.getLatestBaseIndex();
                for (Tablet tablet : baseIndex.getTablets()) {
                    for (Replica replica : ((LocalTablet) tablet).getImmutableReplicas()) {
                        Set<Long> tabletSet = beIdToTabletId.computeIfAbsent(replica.getBackendId(), k -> Sets.newHashSet());
                        tabletSet.add(tablet.getId());
                    }
                }
            }
        } finally {
            locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.READ);
        }

        int totalTaskNum = beIdToTabletId.keySet().size();
        if (totalTaskNum == 0) {
            return;
        }
        MarkedCountDownLatch<Long, Set<Long>> countDownLatch = new MarkedCountDownLatch<>(totalTaskNum);
        AgentBatchTask batchTask = new AgentBatchTask();
        for (Map.Entry<Long, Set<Long>> kv : beIdToTabletId.entrySet()) {
            countDownLatch.addMark(kv.getKey(), kv.getValue());
            TabletMetadataUpdateAgentTask task = TabletMetadataUpdateAgentTaskFactory
                    .createFlatJsonConfigUpdateTask(kv.getKey(), kv.getValue(), flatJsonConfig);
            task.setLatch(countDownLatch);
            batchTask.addTask(task);
        }
        if (!FeConstants.runningUnitTest) {
            AgentTaskQueue.addBatchTask(batchTask);
            AgentTaskExecutor.submit(batchTask);
            LOG.info("send update flat_json_config tablet meta task for table {}, partition {}, number: {}",
                    tableName, partitionName, batchTask.getTaskNum());
            waitForTabletMetaBatchTask(batchTask, countDownLatch, totalTaskNum,
                    "Failed to update partition[" + partitionName + "] flat_json_config tablet meta.");
        }
    }

    // Wait for a dispatched tablet-meta batch task and turn a timeout/error into a DdlException.
    private static void waitForTabletMetaBatchTask(AgentBatchTask batchTask,
                                                   MarkedCountDownLatch<Long, Set<Long>> countDownLatch,
                                                   int totalTaskNum, String errMsgPrefix) throws DdlException {
        long timeout = Config.tablet_create_timeout_second * 1000L * totalTaskNum;
        timeout = Math.min(timeout, Config.max_create_table_timeout_second * 1000L);
        boolean ok = false;
        try {
            ok = countDownLatch.await(timeout, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            LOG.warn("InterruptedException: ", e);
        }

        if (!ok || !countDownLatch.getStatus().ok()) {
            String errMsg = errMsgPrefix;
            AgentTaskQueue.removeBatchTask(batchTask, TTaskType.UPDATE_TABLET_META_INFO);
            if (!countDownLatch.getStatus().ok()) {
                errMsg += " Error: " + countDownLatch.getStatus().getErrorMsg();
            } else {
                List<Map.Entry<Long, Set<Long>>> unfinishedMarks = countDownLatch.getLeftMarks();
                List<Map.Entry<Long, Set<Long>>> subList =
                        unfinishedMarks.subList(0, Math.min(unfinishedMarks.size(), 3));
                if (!subList.isEmpty()) {
                    errMsg += " Unfinished mark: " + Joiner.on(", ").join(subList);
                }
            }
            errMsg += ". This operation maybe partial successfully, You should retry until success.";
            LOG.warn(errMsg);
            throw new DdlException(errMsg);
        }
    }

    // return true means that the modification of FEMeta is successful,
    // and as long as the modification of metadata is successful,
    // the final consistency will be achieved through the report handler
    public boolean updateBinlogConfigMeta(Database db, Long tableId, Map<String, String> properties,
                                          TTabletMetaType metaType) {
        List<Partition> partitions = Lists.newArrayList();
        BinlogConfig newBinlogConfig;
        boolean hasChanged = false;
        boolean isModifiedSuccess = true;

        OlapTable olapTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tableId);
        if (olapTable == null) {
            return false;
        }
        Locker locker = new Locker();
        locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.READ);
        try {
            partitions.addAll(olapTable.getPartitions());
            if (!olapTable.containsBinlogConfig()) {
                newBinlogConfig = new BinlogConfig();
                hasChanged = true;
            } else {
                newBinlogConfig = new BinlogConfig(olapTable.getCurBinlogConfig());
            }
        } finally {
            locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.READ);
        }

        // judge whether the attribute has changed
        // no exception will be thrown, for the analyzer has checked
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_BINLOG_ENABLE)) {
            boolean binlogEnable = Boolean.parseBoolean(properties.get(
                    PropertyAnalyzer.PROPERTIES_BINLOG_ENABLE));
            if (binlogEnable != newBinlogConfig.getBinlogEnable()) {
                newBinlogConfig.setBinlogEnable(binlogEnable);
                hasChanged = true;
            }
        }
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_BINLOG_TTL)) {
            long binlogTtl = Long.parseLong(properties.get(
                    PropertyAnalyzer.PROPERTIES_BINLOG_TTL));
            if (binlogTtl != newBinlogConfig.getBinlogTtlSecond()) {
                newBinlogConfig.setBinlogTtlSecond(binlogTtl);
                hasChanged = true;
            }
        }
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_BINLOG_MAX_SIZE)) {
            long binlogMaxSize = Long.parseLong(properties.get(
                    PropertyAnalyzer.PROPERTIES_BINLOG_MAX_SIZE));
            if (binlogMaxSize != newBinlogConfig.getBinlogMaxSize()) {
                newBinlogConfig.setBinlogMaxSize(binlogMaxSize);
                hasChanged = true;
            }
        }
        if (!hasChanged) {
            LOG.info("table {} binlog config is same as the previous version, so nothing need to do", olapTable.getName());
            return true;
        }

        locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.WRITE);
        try {
            // check for concurrent modifications by version
            if (olapTable.getBinlogVersion() != newBinlogConfig.getVersion()) {
                // binlog config has been modified,
                // no need to judge whether the binlog config is the same as previous one,
                // just modify even if they are the same
                Map<String, String> newProperties = olapTable.getCurBinlogConfig().toProperties();
                newProperties.putAll(properties);
                newBinlogConfig.buildFromProperties(newProperties);
            }
            newBinlogConfig.incVersion();

            BinlogConfig oldBinlogConfig = olapTable.getCurBinlogConfig();
            GlobalStateMgr.getCurrentState().getLocalMetastore().modifyBinlogMeta(db, olapTable, newBinlogConfig);
            if (oldBinlogConfig != null) {
                LOG.info("update binlog config of table {} successfully, the binlog config after modified is : {}, " +
                                "previous is {}",
                        olapTable.getName(),
                        olapTable.getCurBinlogConfig().toString(),
                        oldBinlogConfig.toString());
            } else {
                LOG.info("update binlog config of table {} successfully, the binlog config after modified is : {}, ",
                        olapTable.getName(), olapTable.getCurBinlogConfig().toString());
            }
        } catch (Exception e) {
            // defensive programming, it normally should not throw an exception,
            // here is just to ensure that a correct result can be returned
            LOG.warn("update binlog config of table {} failed", olapTable.getName());
            isModifiedSuccess = false;
        } finally {
            locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.WRITE);
        }

        // TODO optimize by asynchronous rpc
        if (metaType != TTabletMetaType.DISABLE_BINLOG) {
            try {
                for (Partition partition : partitions) {
                    updateBinlogPartitionTabletMeta(db, olapTable.getName(), partition.getName(), olapTable.getCurBinlogConfig(),
                            TTabletMetaType.BINLOG_CONFIG);
                }
            } catch (DdlException e) {
                LOG.warn("Failed to execute updateBinlogPartitionTabletMeta", e);
                return isModifiedSuccess;
            }

        }
        return isModifiedSuccess;
    }

    /**
     * Update one specified partition's binlog config by partition name of table
     * This operation may return partial successfully, with a exception to inform user to retry
     */
    public void updateBinlogPartitionTabletMeta(Database db,
                                                String tableName,
                                                String partitionName,
                                                BinlogConfig binlogConfig,
                                                TTabletMetaType metaType) throws DdlException {
        // be id -> Set<tablet id>
        Map<Long, Set<Long>> beIdToTabletId = Maps.newHashMap();
        OlapTable olapTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(db.getFullName(), tableName);

        Locker locker = new Locker();
        locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.READ);
        try {
            Partition partition = olapTable.getPartition(partitionName);
            if (partition == null) {
                throw new DdlException(
                        "Partition[" + partitionName + "] does not exist in table[" + olapTable.getName() + "]");
            }

            for (PhysicalPartition physicalPartition : partition.getSubPartitions()) {
                MaterializedIndex baseIndex = physicalPartition.getLatestBaseIndex();
                for (Tablet tablet : baseIndex.getTablets()) {
                    for (Replica replica : ((LocalTablet) tablet).getImmutableReplicas()) {
                        Set<Long> tabletSet = beIdToTabletId.computeIfAbsent(replica.getBackendId(), k -> Sets.newHashSet());
                        tabletSet.add(tablet.getId());
                    }
                }
            }

        } finally {
            locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.READ);
        }

        int totalTaskNum = beIdToTabletId.keySet().size();
        MarkedCountDownLatch<Long, Set<Long>> countDownLatch = new MarkedCountDownLatch<>(totalTaskNum);
        AgentBatchTask batchTask = new AgentBatchTask();
        for (Map.Entry<Long, Set<Long>> kv : beIdToTabletId.entrySet()) {
            countDownLatch.addMark(kv.getKey(), kv.getValue());
            TabletMetadataUpdateAgentTask task = TabletMetadataUpdateAgentTaskFactory.createBinlogConfigUpdateTask(
                    kv.getKey(), kv.getValue(), binlogConfig);
            task.setLatch(countDownLatch);
            batchTask.addTask(task);
        }
        if (!FeConstants.runningUnitTest) {
            // send all tasks and wait them finished
            AgentTaskQueue.addBatchTask(batchTask);
            AgentTaskExecutor.submit(batchTask);
            LOG.info("send update tablet meta task for table {}, partitions {}, number: {}",
                    tableName, partitionName, batchTask.getTaskNum());

            // estimate timeout
            long timeout = Config.tablet_create_timeout_second * 1000L * totalTaskNum;
            timeout = Math.min(timeout, Config.max_create_table_timeout_second * 1000L);
            boolean ok = false;
            try {
                ok = countDownLatch.await(timeout, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                LOG.warn("InterruptedException: ", e);
            }

            if (!ok || !countDownLatch.getStatus().ok()) {
                String errMsg = "Failed to update partition[" + partitionName + "]. tablet meta.";
                // clear tasks
                AgentTaskQueue.removeBatchTask(batchTask, TTaskType.UPDATE_TABLET_META_INFO);

                if (!countDownLatch.getStatus().ok()) {
                    errMsg += " Error: " + countDownLatch.getStatus().getErrorMsg();
                } else {
                    List<Map.Entry<Long, Set<Long>>> unfinishedMarks = countDownLatch.getLeftMarks();
                    // only show at most 3 results
                    List<Map.Entry<Long, Set<Long>>> subList =
                            unfinishedMarks.subList(0, Math.min(unfinishedMarks.size(), 3));
                    if (!subList.isEmpty()) {
                        errMsg += " Unfinished mark: " + Joiner.on(", ").join(subList);
                    }
                }
                errMsg += ". This operation maybe partial successfully, You should retry until success.";
                LOG.warn(errMsg);
                throw new DdlException(errMsg);
            }
        }
    }

    /**
     * Update one specified partition's in-memory property by partition name of table
     * This operation may return partial successfully, with a exception to inform user to retry
     */
    public void updatePartitionTabletMeta(Database db,
                                          String tableName,
                                          String partitionName,
                                          boolean metaValue,
                                          TTabletMetaType metaType) throws DdlException {
        // be id -> <tablet id>
        Map<Long, Set<Long>> beIdToTabletSet = Maps.newHashMap();
        OlapTable olapTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(db.getFullName(), tableName);

        Locker locker = new Locker();
        locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.READ);
        try {
            Partition partition = olapTable.getPartition(partitionName);
            if (partition == null) {
                throw new DdlException(
                        "Partition[" + partitionName + "] does not exist in table[" + olapTable.getName() + "]");
            }

            for (PhysicalPartition physicalPartition : partition.getSubPartitions()) {
                for (MaterializedIndex index : physicalPartition.getLatestMaterializedIndices(IndexExtState.VISIBLE)) {
                    for (Tablet tablet : index.getTablets()) {
                        for (Replica replica : ((LocalTablet) tablet).getImmutableReplicas()) {
                            Set<Long> tabletSet = beIdToTabletSet.computeIfAbsent(replica.getBackendId(), k -> Sets.newHashSet());
                            tabletSet.add(tablet.getId());
                        }
                    }
                }
            }
        } finally {
            locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.READ);
        }

        int totalTaskNum = beIdToTabletSet.keySet().size();
        MarkedCountDownLatch<Long, Set<Long>> countDownLatch = new MarkedCountDownLatch<>(totalTaskNum);
        AgentBatchTask batchTask = new AgentBatchTask();
        for (Map.Entry<Long, Set<Long>> kv : beIdToTabletSet.entrySet()) {
            countDownLatch.addMark(kv.getKey(), kv.getValue());
            long backendId = kv.getKey();
            Set<Long> tablets = kv.getValue();
            TabletMetadataUpdateAgentTask task = TabletMetadataUpdateAgentTaskFactory
                    .createGenericBooleanPropertyUpdateTask(backendId, tablets, metaValue, metaType);
            Preconditions.checkState(task != null, "task is null");
            task.setLatch(countDownLatch);
            batchTask.addTask(task);
        }
        if (!FeConstants.runningUnitTest) {
            // send all tasks and wait them finished
            AgentTaskQueue.addBatchTask(batchTask);
            AgentTaskExecutor.submit(batchTask);
            LOG.info("send update tablet meta task for table {}, partitions {}, number: {}",
                    tableName, partitionName, batchTask.getTaskNum());

            // estimate timeout
            long timeout = Config.tablet_create_timeout_second * 1000L * totalTaskNum;
            timeout = Math.min(timeout, Config.max_create_table_timeout_second * 1000L);
            boolean ok = false;
            try {
                ok = countDownLatch.await(timeout, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                LOG.warn("InterruptedException: ", e);
            }

            if (!ok || !countDownLatch.getStatus().ok()) {
                String errMsg = "Failed to update partition[" + partitionName + "]. tablet meta.";
                // clear tasks
                AgentTaskQueue.removeBatchTask(batchTask, TTaskType.UPDATE_TABLET_META_INFO);

                if (!countDownLatch.getStatus().ok()) {
                    errMsg += " Error: " + countDownLatch.getStatus().getErrorMsg();
                } else {
                    List<Map.Entry<Long, Set<Long>>> unfinishedMarks = countDownLatch.getLeftMarks();
                    // only show at most 3 results
                    List<Map.Entry<Long, Set<Long>>> subList =
                            unfinishedMarks.subList(0, Math.min(unfinishedMarks.size(), 3));
                    if (!subList.isEmpty()) {
                        errMsg += " Unfinished mark: " + Joiner.on(", ").join(subList);
                    }
                }
                errMsg += ". This operation maybe partial successfully, You should retry until success.";
                LOG.warn(errMsg);
                throw new DdlException(errMsg);
            }
        }
    }

    public void updateTableConstraint(Database db, String tableName, Map<String, String> properties)
            throws DdlException {
        if (db == null || !db.isExist()) {
            throw new DdlException(String.format("db:%s does not exists.", db.getFullName()));
        }
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), tableName);
        if (table == null) {
            throw new DdlException(String.format("table:%s does not exist", tableName));
        }
        OlapTable olapTable = (OlapTable) table;
        TableProperty tableProperty = olapTable.getTableProperty();

        boolean hasChanged = false;
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_UNIQUE_CONSTRAINT)) {
            try {
                List<UniqueConstraint> newUniqueConstraints
                        = PropertyAnalyzer.analyzeUniqueConstraint(properties, db, olapTable);
                List<UniqueConstraint> originalUniqueConstraints = tableProperty.getUniqueConstraints();
                if (originalUniqueConstraints == null
                        || !newUniqueConstraints.toString().equals(originalUniqueConstraints.toString())) {
                    hasChanged = true;
                    String newProperty = newUniqueConstraints
                            .stream().map(UniqueConstraint::toString).collect(Collectors.joining(";"));
                    properties.put(PropertyAnalyzer.PROPERTIES_UNIQUE_CONSTRAINT, newProperty);
                } else {
                    LOG.warn("unique constraint is the same as origin");
                }
            } catch (SemanticException e) {
                throw new DdlException(
                        String.format("analyze table unique constraint:%s failed, msg: %s",
                                properties.get(PropertyAnalyzer.PROPERTIES_UNIQUE_CONSTRAINT), e.getDetailMsg()), e);
            }
        }
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_FOREIGN_KEY_CONSTRAINT)) {
            try {
                List<ForeignKeyConstraint> newForeignKeyConstraints =
                        PropertyAnalyzer.analyzeForeignKeyConstraint(properties, db, olapTable);
                List<ForeignKeyConstraint> originalForeignKeyConstraints = tableProperty.getForeignKeyConstraints();
                if (originalForeignKeyConstraints == null
                        || !newForeignKeyConstraints.toString().equals(originalForeignKeyConstraints.toString())) {
                    hasChanged = true;
                    String newProperty = newForeignKeyConstraints
                            .stream().map(ForeignKeyConstraint::toString).collect(Collectors.joining(";"));
                    properties.put(PropertyAnalyzer.PROPERTIES_FOREIGN_KEY_CONSTRAINT, newProperty);
                } else {
                    LOG.warn("foreign constraint is the same as origin");
                }
            } catch (SemanticException e) {
                throw new DdlException(
                        String.format("analyze table foreign key constraint:%s failed, msg: %s",
                                properties.get(PropertyAnalyzer.PROPERTIES_FOREIGN_KEY_CONSTRAINT), e.getDetailMsg()), e);
            }
        }

        if (!hasChanged) {
            return;
        }

        Locker locker = new Locker();
        locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.WRITE);
        try {
            GlobalStateMgr.getCurrentState().getLocalMetastore().modifyTableConstraint(db, olapTable, properties);
        } finally {
            locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.WRITE);
        }
    }

    @Override
    public void cancel(CancelStmt stmt) throws DdlException {
        cancel(stmt, "user cancelled");
    }

    public void cancel(CancelStmt stmt, String reason) throws DdlException {
        CancelAlterTableStmt cancelAlterTableStmt = (CancelAlterTableStmt) stmt;

        String dbName = cancelAlterTableStmt.getDbName();
        String tableName = cancelAlterTableStmt.getTableName();
        Preconditions.checkState(!Strings.isNullOrEmpty(dbName));
        Preconditions.checkState(!Strings.isNullOrEmpty(tableName));

        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbName);
        if (db == null) {
            throw new DdlException("Database[" + dbName + "] does not exist");
        }

        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), tableName);
        if (table == null) {
            ErrorReport.reportDdlException(ErrorCode.ERR_BAD_TABLE_ERROR, tableName);
        }
        if (!(table instanceof OlapTable)) {
            ErrorReport.reportDdlException(ErrorCode.ERR_NOT_OLAP_TABLE, tableName);
        }

        AlterJobV2 schemaChangeJobV2 = null;
        Locker locker = new Locker();
        locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(table.getId()), LockType.WRITE);
        try {
            OlapTable olapTable = (OlapTable) table;
            if (olapTable.getState() != OlapTableState.SCHEMA_CHANGE
                    && olapTable.getState() != OlapTableState.OPTIMIZE
                    && olapTable.getState() != OlapTableState.WAITING_STABLE) {
                throw new DdlException("Table[" + tableName + "] is not under SCHEMA_CHANGE/WAITING_STABLE.");
            }

            // find from new alter jobs first
            List<AlterJobV2> schemaChangeJobV2List = getUnfinishedAlterJobV2ByTableId(olapTable.getId());
            // current schemaChangeJob job doesn't support batch operation,so just need to get one job
            schemaChangeJobV2 =
                    schemaChangeJobV2List.isEmpty() ? null : Iterables.getOnlyElement(schemaChangeJobV2List);
            if (schemaChangeJobV2 == null) {
                throw new DdlException(
                        "Table[" + tableName + "] is under SCHEMA_CHANGE but job does not exits.");
            }
        } finally {
            locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(table.getId()), LockType.WRITE);
        }

        // alter job v2's cancel must be called outside the database lock.
        // When `FORCE` is supplied on the SQL, lake alter jobs bypass their
        // FINISHED_REWRITING guard (publish-stuck escape hatch). For non-lake /
        // non-stuck jobs `force=true` is a no-op (cancelImpl(force) defaults
        // to delegating to the single-arg form).
        //
        // Dispatch carefully: SchemaChangeJobV2 (shared-nothing) and
        // RollupJobV2 only override `cancel(String)` and do pre-monitor work
        // there (isCancelling + createReplicaLatch release). They do NOT
        // override the two-arg form, so routing every cancel through
        // `cancel(reason, force)` would skip that pre-work and a non-force
        // cancel against a PENDING job could deadlock until task timeout.
        // Lake jobs need no such pre-work at all: their PENDING phase dispatches
        // the CreateReplicaTasks and polls the latch from later scheduler rounds
        // instead of waiting on it, so run() never holds the monitor for long.
        boolean force = cancelAlterTableStmt.isForce();
        if (force && !Config.enable_admin_skip_committed_txn) {
            throw new DdlException(
                    "CANCEL ALTER TABLE ... FORCE is disabled. "
                            + "Set FE config enable_admin_skip_committed_txn=true to enable it. "
                            + "This is an operator-only escape hatch for publish-stuck alter jobs; "
                            + "disable it again immediately after recovery.");
        }
        // FORCE is designed for lake (shared-data) publish-stuck recovery only.
        // Non-lake alter jobs don't have a stuck-publish failure mode, AND the
        // two-arg cancel(reason, true) path skips the SchemaChangeJobV2 /
        // RollupJobV2 one-arg cancel(String) override that releases
        // createReplicaLatch before entering the synchronized block — applying
        // it to a PENDING shared-nothing alter would hang until task timeout.
        // Reject up front rather than silently degrade.
        //
        // LakeTableIndexFastPathJobBase (lake ADD/DROP INDEX fast path) is the
        // third lake alter family with a FINISHED_REWRITING publish-stuck mode:
        // it reserves a commit version and bumps nextVersion at that transition,
        // so a stuck publish leaves the same version-chain hole the other two
        // heal on force-cancel. It extends AlterJobV2 directly (not the two bases
        // above) and has no createReplicaLatch pre-work, so routing it through
        // the two-arg cancel path is safe. Without it in this allowlist the
        // fast-path job's force-cancel heal path is unreachable from SQL.
        if (force && !(schemaChangeJobV2 instanceof LakeTableSchemaChangeJobBase
                || schemaChangeJobV2 instanceof LakeTableAlterMetaJobBase
                || schemaChangeJobV2 instanceof LakeTableIndexFastPathJobBase)) {
            throw new DdlException(
                    "CANCEL ALTER TABLE ... FORCE is only supported on shared-data (lake) tables. "
                            + "For shared-nothing tables, use the regular CANCEL ALTER TABLE syntax.");
        }
        boolean cancelled = force
                ? schemaChangeJobV2.cancel(reason, true)
                : schemaChangeJobV2.cancel(reason);
        if (!cancelled) {
            // A FORCE cancel of an unfinished job fails only when its no-op publish fails. The job then no longer
            // publishes on its own and waits for the FORCE cancel to be retried.
            throw new DdlException("Job can not be cancelled. State: " + schemaChangeJobV2.getJobState()
                    + (force ? " (the no-op publish failed; retry CANCEL ALTER TABLE ... FORCE)"
                            : " (consider retrying with CANCEL ALTER TABLE ... FORCE if the publish is stuck)"));
        }
    }

    /**
     * Admission guards for the lake index fast path, mirroring the legacy
     * path's under-lock checks (finalAnalyze's state re-check plus the
     * per-clause insert-overwrite / temp-partition guards). Must be evaluated
     * under the table write lock — the entry-point state check in
     * AlterJobExecutor is lock-free, so without this a racing ALTER could
     * admit a second live fast-path job on the same table.
     */
    static boolean isLakeIndexFastPathAdmissible(OlapTable olapTable) {
        return olapTable.getState() == OlapTable.OlapTableState.NORMAL
                && !GlobalStateMgr.getCurrentState().getInsertOverwriteJobMgr()
                        .hasRunningOverwriteJob(olapTable.getId())
                && !olapTable.existTempPartitions()
                // The fast path writes the index as an IDG sidecar keyed to the segment it annotates. A
                // split of an ORDER BY != PK range table hands its children the parent's segments and
                // then has UNSHARE compaction rewrite them wholesale, which does not carry sidecars
                // across -- the index would quietly stop covering its data. Declining here falls back to
                // the regular schema-change path, which rebuilds the index into the data itself, so
                // ADD INDEX still succeeds; it just does not take the sidecar shortcut.
                && !isSeparateSortKeyRangePrimaryKey(olapTable);
    }

    /**
     * Whether every node that may serve the fast-path job reports it handles
     * the fast path. A node that does not would take the request for a regular
     * schema change of the tablet into itself and duplicate its rows, so the
     * alter must use the regular path instead. Checks every CN group of the
     * warehouse the builders below assign to the job.
     */
    private static boolean everyNodeHandlesLakeIndexFastPath(OlapTable olapTable) {
        List<Long> unsupported = LakeTableIndexFastPathJobBase.computeNodesWithoutFastPath(
                WarehouseManager.DEFAULT_RESOURCE.getWarehouseId());
        if (unsupported.isEmpty()) {
            return true;
        }
        LOG.info("lake index fast path not taken for table {}: compute nodes {} do not report support for it; "
                + "falling through to regular path", olapTable.getName(), unsupported);
        return false;
    }

    /**
     * Build a {@link LakeTableAddIndexJob} from a CreateIndexClause-only alter.
     * Returns null on any unexpected failure so the caller can fall back to the
     * regular schema-change path (safer than throwing).
     */
    private AlterJobV2 tryBuildLakeAddIndexJob(Database db, OlapTable olapTable, List<AlterClause> alterClauses) {
        boolean stateSet = false;
        try {
            List<Index> newIndexes = new ArrayList<>(olapTable.getIndexes());
            List<com.starrocks.thrift.TOlapTableIndex> thriftIndexes = new ArrayList<>();
            for (AlterClause clause : alterClauses) {
                CreateIndexClause c = (CreateIndexClause) clause;
                // Reuse the existing processAddIndex to validate and
                // append to newIndexes list. This also assigns an
                // index_id on OlapTable so BE can key IDG entries.
                processAddIndex(c, olapTable, newIndexes);
                // The newly added Index is the last element.
                Index added = newIndexes.get(newIndexes.size() - 1);
                thriftIndexes.add(toThriftIndex(added, olapTable));
            }
            long jobId = GlobalStateMgr.getCurrentState().getNextId();
            long timeoutMs = TimeUnit.SECONDS.toMillis(Config.alter_table_timeout_second);
            LakeTableAddIndexJob job = new LakeTableAddIndexJob(jobId, db.getId(), olapTable.getId(),
                    olapTable.getName(), timeoutMs, newIndexes, thriftIndexes);
            // Allocate a fresh schema id/version per affected index meta (base +
            // any rollup / sync-MV index) so subsequent loads and compaction on
            // each index pick up its indexed schema (the fast path reuses the
            // schema_id but changes its content; every by-id schema cache would go
            // stale). Per-index keeps FE/BE schema ids aligned across all the
            // tablets the job dispatches to (dispatch covers every visible index).
            // Only metas that actually gain an index are bumped: a rollup /
            // sync-MV whose schema lacks the indexed column(s) receives a no-op
            // task (no index, no schema change), so its schema id must stay put.
            for (Long affectedIndexMetaId : olapTable.getIndexMetaIdToMeta().keySet()) {
                MaterializedIndexMeta affectedMeta = olapTable.getIndexMetaByMetaId(affectedIndexMetaId);
                if (LakeTableAddIndexJob.applicableIndexes(thriftIndexes, affectedMeta, olapTable).isEmpty()) {
                    continue;
                }
                job.putNewSchema(affectedIndexMetaId, GlobalStateMgr.getCurrentState().getNextId(),
                        affectedMeta.getSchemaVersion() + 1);
            }
            job.setComputeResource(WarehouseManager.DEFAULT_RESOURCE);
            // Move table to SCHEMA_CHANGE so concurrent alters are blocked.
            olapTable.setState(OlapTable.OlapTableState.SCHEMA_CHANGE);
            stateSet = true;
            return job;
        } catch (Exception e) {
            if (stateSet) {
                olapTable.setState(OlapTable.OlapTableState.NORMAL);
            }
            LOG.warn("failed to build LakeTableAddIndexJob for table {}: {}", olapTable.getName(), e.getMessage(), e);
            return null;
        }
    }

    /**
     * Build a {@link LakeTableDropIndexJob} from a DropIndexClause-only alter.
     * Returns null on any unexpected failure so the caller can fall back.
     */
    private AlterJobV2 tryBuildLakeDropIndexJob(Database db, OlapTable olapTable, List<AlterClause> alterClauses) {
        boolean stateSet = false;
        try {
            List<Long> dropIds = new ArrayList<>();
            List<String> dropNames = new ArrayList<>();
            List<com.starrocks.thrift.TDropIndexInfo> drops = new ArrayList<>();
            for (AlterClause clause : alterClauses) {
                DropIndexClause d = (DropIndexClause) clause;
                // Locate the index by name (analyzer guarantees existence).
                Index target = null;
                for (Index ix : olapTable.getIndexes()) {
                    if (ix.getIndexName().equalsIgnoreCase(d.getIndexName())) {
                        target = ix;
                        break;
                    }
                }
                if (target == null) {
                    LOG.warn("DROP INDEX fast path: index {} not found on table {}",
                            d.getIndexName(), olapTable.getName());
                    return null;
                }
                dropIds.add(target.getIndexId());
                dropNames.add(target.getIndexName());
                // Emit one TDropIndexInfo per (index_id, col_unique_id,
                // index_type). Multi-column indexes produce multiple
                // tombstones so BE's IDG tombstone projection matches per
                // (col_uid, type).
                if (target.getColumns() != null) {
                    for (com.starrocks.catalog.ColumnId colId : target.getColumns()) {
                        com.starrocks.catalog.Column col = olapTable.getColumn(colId);
                        if (col == null) {
                            continue;
                        }
                        com.starrocks.thrift.TDropIndexInfo info = new com.starrocks.thrift.TDropIndexInfo();
                        info.setIndex_id(target.getIndexId());
                        info.setCol_unique_id(col.getUniqueId());
                        info.setIndex_type(toThriftIndexType(target.getIndexType()));
                        drops.add(info);
                    }
                }
            }
            long jobId = GlobalStateMgr.getCurrentState().getNextId();
            long timeoutMs = TimeUnit.SECONDS.toMillis(Config.alter_table_timeout_second);
            LakeTableDropIndexJob job = new LakeTableDropIndexJob(jobId, db.getId(), olapTable.getId(),
                    olapTable.getName(), timeoutMs, dropIds, dropNames, drops);
            job.setComputeResource(WarehouseManager.DEFAULT_RESOURCE);
            olapTable.setState(OlapTable.OlapTableState.SCHEMA_CHANGE);
            stateSet = true;
            return job;
        } catch (Exception e) {
            if (stateSet) {
                olapTable.setState(OlapTable.OlapTableState.NORMAL);
            }
            LOG.warn("failed to build LakeTableDropIndexJob for table {}: {}",
                    olapTable.getName(), e.getMessage(), e);
            return null;
        }
    }

    /**
     * Build a {@link LakeTableAddIndexJob} whose payload is a batch of
     * "enable plain bloom filter on these columns" requests. Each added
     * column is encoded as a synthetic {@link com.starrocks.thrift.TOlapTableIndex}
     * with {@code index_type=BLOOM_FILTER}; BE's
     * {@code do_process_add_index_only} routes these through the IDG
     * builder the same way as NGRAMBF (use_ngram=false).
     *
     * <p>The catalog side ({@code applyCatalogMutation}) merges the column
     * names into {@code OlapTable.bfColumns}; no new {@link Index} object
     * is appended because plain BF is not an index entry.
     */
    private AlterJobV2 tryBuildLakeAddBloomFilterJob(Database db, OlapTable olapTable, Set<String> addedColumns) {
        boolean stateSet = false;
        try {
            List<com.starrocks.thrift.TOlapTableIndex> thriftIndexes = new ArrayList<>();
            List<String> addBfColumnNames = new ArrayList<>();
            for (String name : addedColumns) {
                Column col = olapTable.getColumn(name);
                if (col == null) {
                    LOG.warn("BF fast path ADD: column {} not found on table {}",
                            name, olapTable.getName());
                    return null;
                }
                com.starrocks.thrift.TOlapTableIndex t = new com.starrocks.thrift.TOlapTableIndex();
                t.setIndex_id(-1);
                t.setIndex_name("");
                t.setIndex_type(com.starrocks.thrift.TIndexType.BLOOM_FILTER);
                t.setColumns(com.google.common.collect.Lists.newArrayList(col.getName()));
                // Carry the fpp through index_properties so BE's
                // BloomFilterOptions picks up the right false-positive rate.
                java.util.Map<String, String> props = new java.util.HashMap<>();
                double fpp = olapTable.getBfFpp();
                if (fpp <= 0) {
                    fpp = com.starrocks.common.FeConstants.DEFAULT_BLOOM_FILTER_FPP;
                }
                props.put("bloom_filter_fpp", Double.toString(fpp));
                t.setIndex_properties(props);
                thriftIndexes.add(t);
                addBfColumnNames.add(col.getName());
            }
            long jobId = GlobalStateMgr.getCurrentState().getNextId();
            long timeoutMs = TimeUnit.SECONDS.toMillis(Config.alter_table_timeout_second);
            LakeTableAddIndexJob job = new LakeTableAddIndexJob(jobId, db.getId(), olapTable.getId(),
                    olapTable.getName(), timeoutMs, new ArrayList<>(), thriftIndexes, addBfColumnNames);
            // Allocate a fresh schema id/version per affected index meta so
            // subsequent loads and compaction pick up the schema with the new
            // bloom-filter column (see above). Per-index keeps FE/BE aligned across
            // every visible index the job dispatches to. Metas whose schema lacks
            // every bloom column receive a no-op task and keep their schema id.
            for (Long affectedIndexMetaId : olapTable.getIndexMetaIdToMeta().keySet()) {
                MaterializedIndexMeta affectedMeta = olapTable.getIndexMetaByMetaId(affectedIndexMetaId);
                if (LakeTableAddIndexJob.applicableIndexes(thriftIndexes, affectedMeta, olapTable).isEmpty()) {
                    continue;
                }
                job.putNewSchema(affectedIndexMetaId, GlobalStateMgr.getCurrentState().getNextId(),
                        affectedMeta.getSchemaVersion() + 1);
            }
            job.setComputeResource(WarehouseManager.DEFAULT_RESOURCE);
            olapTable.setState(OlapTable.OlapTableState.SCHEMA_CHANGE);
            stateSet = true;
            return job;
        } catch (Exception e) {
            if (stateSet) {
                olapTable.setState(OlapTable.OlapTableState.NORMAL);
            }
            LOG.warn("failed to build LakeTableAddIndexJob (BF) for table {}: {}",
                    olapTable.getName(), e.getMessage(), e);
            return null;
        }
    }

    /**
     * Build a {@link LakeTableDropIndexJob} whose payload is a batch of
     * "disable plain bloom filter on these columns" requests. Each dropped
     * column is encoded as a synthetic {@link com.starrocks.thrift.TDropIndexInfo}
     * with {@code index_type=BLOOM_FILTER}; BE's
     * {@code do_process_drop_index_only} writes a metadata-only tombstone
     * into IDG and the physical .idx payloads are reclaimed by compaction.
     */
    private AlterJobV2 tryBuildLakeDropBloomFilterJob(Database db, OlapTable olapTable, Set<String> droppedColumns) {
        boolean stateSet = false;
        try {
            List<com.starrocks.thrift.TDropIndexInfo> drops = new ArrayList<>();
            List<String> dropBfColumnNames = new ArrayList<>();
            for (String name : droppedColumns) {
                Column col = olapTable.getColumn(name);
                if (col == null) {
                    LOG.warn("BF fast path DROP: column {} not found on table {}",
                            name, olapTable.getName());
                    return null;
                }
                com.starrocks.thrift.TDropIndexInfo info = new com.starrocks.thrift.TDropIndexInfo();
                // No per-column index_id exists for plain BF; use -1 as a
                // "no Index object" sentinel. BE's apply_drop_index keys on
                // (col_unique_id, index_type) for BF flavors so this is OK.
                info.setIndex_id(-1);
                info.setCol_unique_id(col.getUniqueId());
                info.setIndex_type(com.starrocks.thrift.TIndexType.BLOOM_FILTER);
                drops.add(info);
                dropBfColumnNames.add(col.getName());
            }
            long jobId = GlobalStateMgr.getCurrentState().getNextId();
            long timeoutMs = TimeUnit.SECONDS.toMillis(Config.alter_table_timeout_second);
            // 4-list canonical constructor: ids, names, infos, bfColumns.
            // Plain bloom-filter drop has no per-column Index object, so the
            // names list stays empty; applyCatalogMutation falls through to
            // the dropBfColumns path which keys on column-id, not index-id.
            LakeTableDropIndexJob job = new LakeTableDropIndexJob(jobId, db.getId(), olapTable.getId(),
                    olapTable.getName(), timeoutMs, new ArrayList<>(), new ArrayList<>(), drops,
                    dropBfColumnNames);
            job.setComputeResource(WarehouseManager.DEFAULT_RESOURCE);
            olapTable.setState(OlapTable.OlapTableState.SCHEMA_CHANGE);
            stateSet = true;
            return job;
        } catch (Exception e) {
            if (stateSet) {
                olapTable.setState(OlapTable.OlapTableState.NORMAL);
            }
            LOG.warn("failed to build LakeTableDropIndexJob (BF) for table {}: {}",
                    olapTable.getName(), e.getMessage(), e);
            return null;
        }
    }

    /**
     * Build the persisted fast-path index definition. Keep column display names
     * for compatibility with existing journaled jobs; LakeTableAddIndexJob
     * converts a copy to stable ColumnIds before sending it to BE.
     */
    private static com.starrocks.thrift.TOlapTableIndex toThriftIndex(Index ix, OlapTable table) {
        com.starrocks.thrift.TOlapTableIndex t = new com.starrocks.thrift.TOlapTableIndex();
        t.setIndex_name(ix.getIndexName());
        t.setIndex_id(ix.getIndexId());
        t.setIndex_type(toThriftIndexType(ix.getIndexType()));
        if (ix.getColumns() != null) {
            List<String> names = new ArrayList<>();
            for (com.starrocks.catalog.ColumnId colId : ix.getColumns()) {
                com.starrocks.catalog.Column col = table.getColumn(colId);
                names.add(col == null ? colId.getId() : col.getName());
            }
            t.setColumns(names);
        }
        if (ix.getProperties() != null) {
            t.setIndex_properties(new java.util.HashMap<>(ix.getProperties()));
        }
        return t;
    }

    private static com.starrocks.thrift.TIndexType toThriftIndexType(IndexDef.IndexType t) {
        switch (t) {
            case BITMAP:
                return com.starrocks.thrift.TIndexType.BITMAP;
            case GIN:
                return com.starrocks.thrift.TIndexType.GIN;
            case NGRAMBF:
                return com.starrocks.thrift.TIndexType.NGRAMBF;
            case VECTOR:
                return com.starrocks.thrift.TIndexType.VECTOR;
            default:
                throw new IllegalArgumentException("unsupported index type: " + t);
        }
    }

    private void processAddIndex(CreateIndexClause alterClause, OlapTable olapTable, List<Index> newIndexes)
            throws StarRocksException {
        // Create Index object directly from IndexDef
        IndexDef indexDef = alterClause.getIndexDef();
        Index newIndex;
        // ADD INDEX only reaches here for OlapTable / cloud-native tables (gated earlier in the
        // ALTER analysis), so we no longer branch on table type: compatible index types (GIN, VECTOR)
        // require a valid index_id for both, while non-compatible types (BITMAP, NGRAMBF) use -1.
        if (IndexDef.IndexType.isCompatibleIndex(indexDef.getIndexType())) {
            long indexId = olapTable.incAndGetMaxIndexId();
            newIndex = new Index(indexId, indexDef.getIndexName(),
                    MetaUtils.getColumnIdsByColumnNames(olapTable, indexDef.getColumns()),
                    indexDef.getIndexType(), indexDef.getComment(), indexDef.getProperties());
        } else {
            newIndex = new Index(indexDef.getIndexName(),
                    MetaUtils.getColumnIdsByColumnNames(olapTable, indexDef.getColumns()),
                    indexDef.getIndexType(), indexDef.getComment(), indexDef.getProperties());
        }

        if (newIndex.getIndexType() == IndexType.GIN) {
            for (Column col : olapTable.getFullSchema()) {
                if (col.isAutoIncrement()) {
                    throw new DdlException("Table with AUTO_INCREMENT column can not add GIN Index");
                }
            }
        }

        if (newIndex.getIndexType() == IndexType.VECTOR) {
            Optional<Index> oldVectorIndex =
                    newIndexes.stream().filter(index -> index.getIndexType() == IndexType.VECTOR).findFirst();
            if (oldVectorIndex.isPresent()) {
                throw new SemanticException(
                        String.format("At most one vector index is allowed for a table, but there is already a vector index [%s]",
                                oldVectorIndex.get().getIndexName()));
            }
        }

        List<Index> existedIndexes = olapTable.getIndexes();
        Set<String> newColset = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
        newColset.addAll(indexDef.getColumns());
        for (Index existedIdx : existedIndexes) {
            // check the index id only if the index is CompatibleIndex(GIN)
            // Bitmap index/Ngram Bloom filter index's id is always be -1
            if (IndexDef.IndexType.isCompatibleIndex(existedIdx.getIndexType()) &&
                    IndexDef.IndexType.isCompatibleIndex(newIndex.getIndexType()) &&
                    existedIdx.getIndexId() >= newIndex.getIndexId()) {
                throw new IllegalStateException(
                        String.format("New index id %s should be lg than existed idx %s in OlapTable",
                                newIndex.getIndexId(), existedIdx.getIndexId()));
            }
            if (existedIdx.getIndexName().equalsIgnoreCase(indexDef.getIndexName())) {
                throw new DdlException("index `" + indexDef.getIndexName() + "` already exist.");
            }
            Set<String> existedIdxColSet = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
            existedIdxColSet.addAll(MetaUtils.getColumnNamesByColumnIds(olapTable, existedIdx.getColumns()));
            if (newColset.equals(existedIdxColSet)) {
                throw new DdlException(
                        "index for columns (" + String.join(",", indexDef.getColumns()) + " ) already exist.");
            }
        }

        for (String col : indexDef.getColumns()) {
            Column column = olapTable.getColumn(col);
            if (column != null) {
                // only throw DdlException
                try {
                    IndexAnalyzer.checkColumn(column, indexDef.getIndexType(), indexDef.getProperties(), olapTable.getKeysType());
                } catch (Exception e) {
                    throw new DdlException(e.getMessage());
                }
            } else {
                throw new DdlException(indexDef.getIndexName() + " column does not exist in table. invalid column: " + col);
            }
        }
        Preconditions.checkArgument(newIndex.isValidIndex(),
                "You should ensure that the indexId of the new type index was assigned when the table is OlapTable");
        newIndexes.add(newIndex);
    }

    private void processDropIndex(DropIndexClause alterClause, OlapTable olapTable, List<Index> indexes)
            throws DdlException {
        String indexName = alterClause.getIndexName();
        List<Index> existedIndexes = olapTable.getIndexes();
        Index found = null;
        for (Index existedIdx : existedIndexes) {
            if (existedIdx.getIndexName().equalsIgnoreCase(indexName)) {
                found = existedIdx;
                break;
            }
        }
        if (found == null) {
            throw new DdlException("index " + indexName + " does not exist");
        }

        Iterator<Index> itr = indexes.iterator();
        while (itr.hasNext()) {
            Index idx = itr.next();
            if (idx.getIndexName().equalsIgnoreCase(alterClause.getIndexName())) {
                itr.remove();
                break;
            }
        }
    }

    // the invoker should keep write lock
    // this function will update the table index meta according to the `indexSchemaMap` and the
    // `indexSchemaMap` keep the latest column set for each index.
    // This function is used for fast schema evolution scenarios where only FE metadata needs to be updated.
    // It supports the following operations:
    //   1. add/drop column with fast schema evolution (in shared-nothing mode, or shared-data mode with fast schema evolution v2 enabled)
    //   2. add/drop field for a struct column with fast schema evolution (modify column actually)
    //   3. modify column type with fast schema evolution (in shared-data mode with fast schema evolution v2 enabled)
    // e.g:
    //   origin table schema: {c1: int, c2: int, c3: Struct<v1 int, v2 int>}
    //       a. add a new column `c4 int` and the table schema will be set {c1: int, c2: int, c3: Struct<v1 int, v2 int>, c4: int}
    //       b. add a new field `v3 int` into `c3` column and the table schema will be set"
    //          {c1: int, c2: int, c3: Struct<v1 int, v2 int, v3 int>}
    //       c. modify column `c1` from INT to BIGINT (when fast schema evolution v2 is enabled in shared-data mode)
    public void applyFastSchemaEvolutionMetaChange(Database db, OlapTable olapTable,
                                     Map<Long, List<Column>> indexMetaIdToSchema,
                                     List<Index> indexes, long jobId,
                                     Map<Long, Long> indexMetaIdToNewSchemaId) throws DdlException {
        Locker locker = new Locker();
        locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.WRITE);
        try {
            checkFastSchemaEvolutionMetaChange(olapTable, indexMetaIdToSchema, indexMetaIdToNewSchemaId);
            long txnId = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                    .getTransactionIDGenerator().getNextTransactionId();
            TableColumnAlterInfo info = new TableColumnAlterInfo(db.getId(), olapTable.getId(),
                    indexMetaIdToSchema, indexes, jobId, txnId, indexMetaIdToNewSchemaId);
            LOG.debug("logModifyTableAddOrDrop info:{}", info);
            GlobalStateMgr.getCurrentState().getEditLog().logModifyTableAddOrDrop(info, wal -> {
                applyFastSchemaEvolutionMetaChangeInternal(db, olapTable, indexMetaIdToSchema, indexes, jobId,
                        indexMetaIdToNewSchemaId, txnId);
            });
        } finally {
            locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.WRITE);
        }
    }

    private void checkFastSchemaEvolutionMetaChange(OlapTable olapTable,
                                                    Map<Long, List<Column>> indexMetaIdToSchema,
                                                    Map<Long, Long> indexMetaIdToNewSchemaId) throws DdlException {
        if (olapTable.getState() == OlapTableState.ROLLUP) {
            throw new DdlException("Table[" + olapTable.getName() + "] is doing ROLLUP job");
        }

        // for now table's state can only be NORMAL
        Preconditions.checkState(olapTable.getState() == OlapTableState.NORMAL, olapTable.getState().name());
        for (Map.Entry<Long, List<Column>> entry : indexMetaIdToSchema.entrySet()) {
            Long idxMetaId = entry.getKey();
            List<Column> indexSchema = entry.getValue();
            MaterializedIndexMeta currentIndexMeta = olapTable.getIndexMetaByMetaId(idxMetaId);
            if (currentIndexMeta == null) {
                throw new DdlException("index meta " + idxMetaId + " does not exist");
            }
            if (indexMetaIdToNewSchemaId != null && !indexMetaIdToNewSchemaId.containsKey(idxMetaId)) {
                throw new DdlException("schema id for index meta " + idxMetaId + " does not exist");
            }
            List<Integer> sortKeyUniqueIds = currentIndexMeta.getSortKeyUniqueIds();
            if (sortKeyUniqueIds != null) {
                for (Integer uniqueId : sortKeyUniqueIds) {
                    boolean found = false;
                    for (Column column : indexSchema) {
                        if (column.getUniqueId() == uniqueId) {
                            found = true;
                            break;
                        }
                    }
                    if (!found) {
                        throw new DdlException("Sork key col with unique id: " + uniqueId + " not exists");
                    }
                }
            }
        }
    }

    private void applyFastSchemaEvolutionMetaChangeInternal(Database db, OlapTable olapTable,
                                                            Map<Long, List<Column>> indexMetaIdToSchema,
                                                            List<Index> indexes, long jobId,
                                                            Map<Long, Long> indexMetaIdToNewSchemaId, long txnId) {
        LOG.debug("indexSchemaMap:{}, indexes:{}", indexMetaIdToSchema, indexes);
        olapTable.setState(OlapTableState.UPDATING_META);
        try {
            SchemaChangeJobV2 schemaChangeJob = new SchemaChangeJobV2(jobId, db.getId(), olapTable.getId(),
                    olapTable.getName(), 1000);
            OlapTableHistorySchema.Builder historySchemaBuilder = OlapTableHistorySchema.newBuilder();
            // update base index schema
            Set<String> modifiedColumns = Sets.newHashSet();
            boolean hasMv = !olapTable.getRelatedMaterializedViews().isEmpty();
            for (Map.Entry<Long, List<Column>> entry : indexMetaIdToSchema.entrySet()) {
                Long idxMetaId = entry.getKey();
                List<Column> indexSchema = entry.getValue();
                // modify the copied indexMeta and put the update result in the indexIdToMeta
                MaterializedIndexMeta currentIndexMeta = olapTable.getIndexMetaByMetaId(idxMetaId).shallowCopy();
                List<Column> originSchema = currentIndexMeta.getSchema();
                SchemaInfo schemaInfo = SchemaInfo.fromMaterializedIndex(olapTable, idxMetaId, currentIndexMeta);
                historySchemaBuilder.addIndexSchema(
                        new IndexSchemaInfo(idxMetaId, olapTable.getIndexNameByMetaId(idxMetaId), schemaInfo));

                if (hasMv) {
                    modifiedColumns.addAll(AlterHelper.collectDroppedOrModifiedColumns(originSchema, indexSchema));
                }

                List<Integer> sortKeyUniqueIds = currentIndexMeta.getSortKeyUniqueIds();
                List<Integer> newSortKeyIdxes = new ArrayList<>();
                List<Integer> newSortKeyUniqueIds = new ArrayList<>();
                if (sortKeyUniqueIds != null) {
                    for (Integer uniqueId : sortKeyUniqueIds) {
                        Column col = indexSchema.stream()
                                .filter(c -> c.getUniqueId() == uniqueId)
                                .findFirst()
                                .get();
                        int sortKeyIdx = indexSchema.indexOf(col);
                        newSortKeyIdxes.add(sortKeyIdx);
                        newSortKeyUniqueIds.add(uniqueId);
                    }

                    appendNewKeyColumnsToSortKey(olapTable.getKeysType(), indexSchema,
                            newSortKeyIdxes, newSortKeyUniqueIds);
                }

                if (newSortKeyIdxes.isEmpty() && currentIndexMeta.getSortKeyIdxes() != null) {
                    // If the old table metadata does not contain sort key unique ids, fall back to sort key indexes.
                    // In this case, a schema-only reorder still needs to rebuild sort key indexes for the new schema.
                    List<Column> oldIndexSchema = currentIndexMeta.getSchema();
                    boolean useFallbackSortKeyUniqueId = true;
                    for (Integer oldSortKeyIdx : currentIndexMeta.getSortKeyIdxes()) {
                        Column oldSortKeyColumn = oldIndexSchema.get(oldSortKeyIdx);
                        Optional<Column> newSortKeyColumn = indexSchema.stream()
                                .filter(c -> c.nameEquals(oldSortKeyColumn.getName(), true))
                                .findFirst();
                        Preconditions.checkState(newSortKeyColumn.isPresent(),
                                "Sort key column %s not found in new schema", oldSortKeyColumn.getName());
                        Column col = newSortKeyColumn.get();
                        newSortKeyIdxes.add(indexSchema.indexOf(col));
                        if (useFallbackSortKeyUniqueId && col.getUniqueId() > Column.COLUMN_UNIQUE_ID_INIT_VALUE) {
                            newSortKeyUniqueIds.add(col.getUniqueId());
                        } else {
                            useFallbackSortKeyUniqueId = false;
                            newSortKeyUniqueIds = null;
                        }
                    }
                    appendNewKeyColumnsToSortKey(olapTable.getKeysType(), indexSchema,
                            newSortKeyIdxes, useFallbackSortKeyUniqueId ? newSortKeyUniqueIds : null);
                }

                currentIndexMeta.setSchema(indexSchema);
                if (!newSortKeyIdxes.isEmpty()) {
                    currentIndexMeta.setSortKeyIdxes(newSortKeyIdxes);
                    currentIndexMeta.setSortKeyUniqueIds(newSortKeyUniqueIds);
                }

                int currentSchemaVersion = currentIndexMeta.getSchemaVersion();
                int newSchemaVersion = currentSchemaVersion + 1;
                currentIndexMeta.setSchemaVersion(newSchemaVersion);
                // update the indexIdToMeta
                olapTable.getIndexMetaIdToMeta().put(idxMetaId, currentIndexMeta);
                // if FE upgrade from old version and replay journal, the indexToNewSchemaId maybe null
                if (indexMetaIdToNewSchemaId != null) {
                    currentIndexMeta.setSchemaId(indexMetaIdToNewSchemaId.get(idxMetaId));
                }
                olapTable.renameColumnNamePrefix(idxMetaId);

                schemaChangeJob.addIndexSchema(idxMetaId, idxMetaId, olapTable.getIndexNameByMetaId(idxMetaId),
                        newSchemaVersion, currentIndexMeta.getSchemaHash(), currentIndexMeta.getShortKeyColumnCount(),
                        indexSchema);
            }
            olapTable.setIndexes(indexes);
            // The new MV schemas carry no define expressions on a follower replaying the change.
            olapTable.resolveSyncMvDefinitions();

            // A schema change does not bump the partition visible version, which is what a global
            // dict's validity is checked against, so the collected dicts stay "valid" while the new
            // rowsets this change produces are encoded independently -- a query would then decode
            // them against a stale dict and fail with "Dict Decode failed". SchemaChangeJobV2#onFinished
            // invalidates every varchar column's dict for the same reason. Do it here, on the shared
            // catalog-update path while the table write lock is held, so BOTH the leader (WAL callback)
            // and a follower (replayFastSchemaEvolutionMetaChange, which calls this method directly and
            // never enters the leader wrapper) invalidate the dict -- otherwise a follower that replayed
            // the change keeps serving the stale dict and hits the same decode failure.
            for (Column column : olapTable.getColumns()) {
                if (column.getType().isVarchar()) {
                    IDictManager.getInstance().removeGlobalDict(olapTable, column.getColumnId());
                }
            }

            // If modified columns are already done, inactive related mv
            AlterMVJobExecutor.inactiveRelatedMaterializedViewsRecursive(olapTable, modifiedColumns);

            historySchemaBuilder.setHistoryTxnIdThreshold(txnId);
            schemaChangeJob.setHistorySchema(historySchemaBuilder.build());
            schemaChangeJob.setWatershedTxnId(txnId);
            schemaChangeJob.setJobState(AlterJobV2.JobState.FINISHED);
            schemaChangeJob.setFinishedTimeMs(System.currentTimeMillis());
            // This job is only a history record: SHOW ALTER reads none of the per-job schema maps,
            // and the history schema already keeps the pre-change schema.
            schemaChangeJob.pruneMeta();
            this.addAlterJobV2(schemaChangeJob);

            olapTable.lastSchemaUpdateTime.set(System.nanoTime());
            LOG.info("finished applying fast schema evolution meta change. table: {}", olapTable.getName());
        } finally {
            olapTable.setState(OlapTableState.NORMAL);
        }
    }

    public void replayFastSchemaEvolutionMetaChange(TableColumnAlterInfo info) {
        LOG.debug("info:{}", info);
        long dbId = info.getDbId();
        long tableId = info.getTableId();
        Map<Long, List<Column>> indexMetaIdToSchema = info.getIndexSchemaMap();
        Map<Long, Long> indexMetaIdToNewSchemaId = info.getIndexToNewSchemaId();
        List<Index> indexes = info.getIndexes();
        long jobId = info.getJobId();

        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tableId);
        Preconditions.checkArgument(table instanceof OlapTable,
                "Target of light schema change must be olap table");
        OlapTable olapTable = (OlapTable) table;
        Locker locker = new Locker();
        try {
            locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.WRITE);
            applyFastSchemaEvolutionMetaChangeInternal(db, olapTable, indexMetaIdToSchema, indexes, jobId,
                    indexMetaIdToNewSchemaId, info.getTxnId());
        } finally {
            locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.WRITE);
        }
    }

    /**
     * Updates catalog only for fast schema evolution without creating an async job.
     * This is used in shared-nothing mode or shared-data mode with fast schema evolution v2 enabled,
     * where the schema change can be completed immediately by only updating FE metadata.
     * 
     * @param schemaChangeData the schema change data containing the new schema information
     */
    private void updateCatalogForFastSchemaEvolution(SchemaChangeData schemaChangeData)
            throws DdlException, NotImplementedException {
        long startMs = System.currentTimeMillis();
        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        long jobId = globalStateMgr.getNextId();
        // for schema change add/drop value column optimize, direct modify table meta.
        // when modify this, please also pay attention to the OlapTable#copyOnlyForQuery() operation.
        // try to copy first before modifying, avoiding in-place changes.
        Map<Long, Long> indexMetaIdToNewSchemaId = new HashMap<Long, Long>();
        for (Long alterIndexMetaId : schemaChangeData.getNewIndexMetaIdToSchema().keySet()) {
            indexMetaIdToNewSchemaId.put(alterIndexMetaId, globalStateMgr.getNextId());
        }
        // for schema change add/drop value column optimize, direct modify table meta.
        // when modify this, please also pay attention to the OlapTable#copyOnlyForQuery() operation.
        // try to copy first before modifying, avoiding in-place changes.
        applyFastSchemaEvolutionMetaChange(schemaChangeData.getDatabase(), schemaChangeData.getTable(),
                schemaChangeData.getNewIndexMetaIdToSchema(),
                schemaChangeData.getIndexes(), jobId, indexMetaIdToNewSchemaId);
        AlterMetricRegistry.getInstance().updateAlterDuration(
                AlterMetricRegistry.AlterExecutionMode.FAST_SCHEMA_EVOLUTION,
                System.currentTimeMillis() - startMs);
    }

    private AlterJobV2 createFastSchemaEvolutionJobInSharedDataMode(SchemaChangeData schemaChangeData) {
        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        long jobId = globalStateMgr.getNextId();
        long dbId = schemaChangeData.getDatabase().getId();
        long tableId = schemaChangeData.getTable().getId();
        long timeoutMs = schemaChangeData.getTimeoutInSeconds() * 1000L;
        String tableName = schemaChangeData.getTable().getName();
        LakeTableAsyncFastSchemaChangeJob job = new LakeTableAsyncFastSchemaChangeJob(jobId, dbId, tableId, tableName, timeoutMs);
        for (Map.Entry<Long, List<Column>> entry : schemaChangeData.getNewIndexMetaIdToSchema().entrySet()) {
            long indexMetaId = entry.getKey();
            String indexName = schemaChangeData.getTable().getIndexNameByMetaId(indexMetaId);
            int schemaVersion = 1 + schemaChangeData.getTable().getIndexMetaByMetaId(indexMetaId).getSchemaVersion();
            List<Integer> sortKeyIdxes = schemaChangeData.getSortKeyIdxes();
            List<Integer> sortKeyUniqueIds = schemaChangeData.getSortKeyUniqueIds();
            if (schemaChangeData.getTable().isRangeDistribution()
                    && indexMetaId != schemaChangeData.getTable().getBaseIndexMetaId()) {
                // The base index's sort-key positions mean nothing in a rollup schema, so a range rollup takes
                // its own sort key or none.
                sortKeyIdxes = schemaChangeData.getIndexSortKeyIdxes().get(indexMetaId);
                sortKeyUniqueIds = schemaChangeData.getIndexSortKeyUniqueIds().get(indexMetaId);
            }
            SchemaInfo schemaInfo = SchemaInfo.newBuilder()
                    .setId(globalStateMgr.getNextId())
                    .setKeysType(schemaChangeData.getTable().getKeysType())
                    .setShortKeyColumnCount(schemaChangeData.getNewIndexMetaIdToShortKeyCount().get(indexMetaId))
                    .setStorageType(schemaChangeData.getTable().getStorageType())
                    .setVersion(schemaVersion)
                    .addColumns(entry.getValue())
                    .setBloomFilterColumnNames(schemaChangeData.getBloomFilterColumns())
                    .setBloomFilterFpp(schemaChangeData.getBloomFilterFpp())
                    .setZstdCompressionColumns(schemaChangeData.getZstdCompressionColumns(),
                            schemaChangeData.getZstdCompressionPageSizes())
                    .setSortKeyIndexes(sortKeyIdxes)
                    .setSortKeyUniqueIds(sortKeyUniqueIds)
                    .setIndexes(schemaChangeData.getIndexes())
                    .setCompressionType(schemaChangeData.getTable().getCompressionType())
                    .setCompressionLevel(schemaChangeData.getTable().getCompressionLevel())
                    .setPrimaryKeyEncodingType(schemaChangeData.getTable().getPrimaryKeyEncodingType())
                    .build();
            job.setIndexTabletSchema(indexMetaId, indexName, schemaInfo);
        }
        job.setComputeResource(schemaChangeData.getComputeResource());
        return job;
    }

    /**
     * If {@code schemaChangeData} describes a metadata-only trailing sort-key key-column ADD on a
     * shared-data range-distribution table (see {@link #isMetadataOnlyTrailingKeyAdd}), build the async
     * schema-evolution job carrying the per-tablet target range map -- each existing tablet boundary
     * reprojected with a trailing NULL sentinel for the new column. Returns null when the change is not
     * metadata-only or the async job could not be built, so the caller falls back to the K-tablet
     * data-rewrite job. Throws when the table's colocate_with can not be pinned
     * (see {@link #pinnedColocateWith}).
     */
    private AlterJobV2 tryCreateMetadataOnlyTrailingKeyAddJob(OlapTable olapTable, SchemaChangeData schemaChangeData)
            throws DdlException {
        if (!isMetadataOnlyTrailingKeyAdd(schemaChangeData)) {
            return null;
        }
        List<Column> newTrailingColumns = findNewTrailingKeyColumns(olapTable, schemaChangeData);
        if (newTrailingColumns.isEmpty()) {
            return null;
        }
        AlterJobV2 job = createFastSchemaEvolutionJobInSharedDataMode(schemaChangeData);
        if (!(job instanceof LakeTableAsyncFastSchemaChangeJob)) {
            return null;
        }
        LakeTableAsyncFastSchemaChangeJob asyncJob = (LakeTableAsyncFastSchemaChangeJob) job;
        asyncJob.setTargetRanges(computeTargetRanges(olapTable, newTrailingColumns));
        List<Column> newSchema = schemaChangeData.getNewIndexMetaIdToSchema().get(olapTable.getBaseIndexMetaId());
        asyncJob.setPinnedColocateWith(pinnedColocateWith(olapTable,
                newRangeRoutingColumns(newSchema, olapTable.getKeysType(), schemaChangeData.getSortKeyIdxes())));
        return asyncJob;
    }

    /**
     * The brand-new trailing key columns of a metadata-only trailing key-column ADD, in schema order:
     * the resolved base schema columns whose unique id is absent from the live pre-add base schema.
     * {@link #isMetadataOnlyTrailingKeyAdd} has already verified every such new column is a trailing
     * key column with a constant/NULL default.
     */
    private static List<Column> findNewTrailingKeyColumns(OlapTable olapTable, SchemaChangeData schemaChangeData) {
        long baseIndexMetaId = olapTable.getBaseIndexMetaId();
        List<Column> newSchema = schemaChangeData.getNewIndexMetaIdToSchema().get(baseIndexMetaId);
        if (newSchema == null) {
            return List.of();
        }
        Set<Integer> oldUniqueIds = new HashSet<>();
        for (Column column : olapTable.getSchemaByIndexMetaId(baseIndexMetaId)) {
            oldUniqueIds.add(column.getUniqueId());
        }
        List<Column> newKeyColumns = new ArrayList<>();
        for (Column column : newSchema) {
            if (column.isKey() && !oldUniqueIds.contains(column.getUniqueId())) {
                newKeyColumns.add(column);
            }
        }
        return newKeyColumns;
    }

    /**
     * Reproject every base-index tablet's current boundary with one trailing NULL sentinel per column
     * in {@code newTrailingColumns} (in order), keyed by tablet id, over every tablet of every visible
     * physical partition. Mirrors the job's in-place flip / coverage-validation iteration so the target
     * map covers exactly the live tablet set.
     */
    private static Map<Long, TabletRange> computeTargetRanges(OlapTable olapTable, List<Column> newTrailingColumns) {
        long baseIndexMetaId = olapTable.getBaseIndexMetaId();
        Map<Long, TabletRange> targetRanges = new HashMap<>();
        for (PhysicalPartition physicalPartition : olapTable.getPhysicalPartitions()) {
            MaterializedIndex index = physicalPartition.getLatestIndex(baseIndexMetaId);
            if (index == null) {
                continue;
            }
            for (Tablet tablet : index.getTablets()) {
                TabletRange tabletRange = tablet.getRange();
                Preconditions.checkState(tabletRange != null && tabletRange.getRange() != null,
                        "Tablet range is null, tabletId=" + tablet.getId());
                targetRanges.put(tablet.getId(), new TabletRange(
                        TrailingSortKeyRangeReprojection.appendTrailing(
                                tabletRange.getRange(), newTrailingColumns)));
            }
        }
        return targetRanges;
    }

    private AlterJobV2 createJob(@NotNull SchemaChangeData schemaChangeData) throws StarRocksException {
        AlterJobV2Builder jobBuilder = schemaChangeData.getTable().alterTable();
        return jobBuilder.withJobId(GlobalStateMgr.getCurrentState().getNextId())
                .withDbId(schemaChangeData.getDatabase().getId())
                .withTimeoutSeconds(schemaChangeData.getTimeoutInSeconds())
                .withAlterIndexInfo(schemaChangeData.isHasIndexChanged(), schemaChangeData.getIndexes())
                .withStartTime(ConnectContext.get().getStartTime())
                .withBloomFilterColumns(schemaChangeData.getBloomFilterColumns(), schemaChangeData.getBloomFilterFpp())
                .withBloomFilterColumnsChanged(schemaChangeData.isBloomFilterColumnsChanged())
                .withZstdCompressionColumns(schemaChangeData.getZstdCompressionColumns())
                .withZstdCompressionPageSizes(schemaChangeData.getZstdCompressionPageSizes())
                .withZstdCompressionColumnsChanged(schemaChangeData.isZstdCompressionColumnsChanged())
                .withNewIndexMetaIdToShortKeyCount(schemaChangeData.getNewIndexMetaIdToShortKeyCount())
                .withSortKeyIdxes(schemaChangeData.getSortKeyIdxes())
                .withSortKeyUniqueIds(schemaChangeData.getSortKeyUniqueIds())
                .withIndexSortKeys(schemaChangeData.getIndexSortKeyIdxes(), schemaChangeData.getIndexSortKeyUniqueIds())
                .withNewIndexMetaIdToSchema(schemaChangeData.getNewIndexMetaIdToSchema())
                .withComputeResource(schemaChangeData.getComputeResource())
                .withDisableReplicatedStorageForGIN(schemaChangeData.isDisableReplicatedStorageForGIN())
                .build();
    }

    /**
     * Processes the alteration of the 'cloud_native_fast_schema_evolution_v2' property for a table.
     *
     * <p>This method handles the logic for enabling or disabling the fast schema evolution v2 feature.
     * If the feature is being enabled, it modifies the table property directly. If it's being disabled,
     * it creates a new {@link LakeTableAsyncFastSchemaChangeJob} to synchronize the tablet metadata
     * with the latest schema.
     *
     * @param db The database containing the table.
     * @param olapTable The table to be altered.
     * @param properties The properties map from the ALTER TABLE statement.
     * @return An {@link Optional} containing the {@link AlterJobV2} if a job is created for disabling the feature,
     *         otherwise an empty Optional.
     * @throws DdlException if the property modification is invalid.
     */
    private Optional<AlterJobV2> processAlterCloudNativeFastSchemaEvolutionV2Property(
            Database db, OlapTable olapTable, Map<String, String> properties) throws DdlException {
        boolean enableFastSchemaEvolutionV2 = PropertyAnalyzer.analyzeCloudNativeFastSchemaEvolutionV2(
                olapTable.getType(), properties, false);
        AlterJobV2 alterJob = null;
        boolean isFastSchemaEvolutionV2 = olapTable instanceof LakeTable ?
                ((LakeTable) olapTable).isFastSchemaEvolutionV2() :
                ((LakeMaterializedView) olapTable).isFastSchemaEvolutionV2();
        if (enableFastSchemaEvolutionV2 == isFastSchemaEvolutionV2) {
            LOG.info("Property [{}] for table [{}] is already {}, and nothing needs to do",
                    PropertyAnalyzer.PROPERTIES_CLOUD_NATIVE_FAST_SCHEMA_EVOLUTION_V2,
                    olapTable.getName(), enableFastSchemaEvolutionV2);
        } else if (enableFastSchemaEvolutionV2) {
            // from false to true, just modify the property in traditional way
            GlobalStateMgr.getCurrentState().getLocalMetastore().alterTableProperties(db, olapTable, properties);
            LOG.info("Property [{}] for table [{}] is set to {}",
                    PropertyAnalyzer.PROPERTIES_CLOUD_NATIVE_FAST_SCHEMA_EVOLUTION_V2,
                    olapTable.getName(), enableFastSchemaEvolutionV2);
        } else {
            // from true to false, need to update tablet metas to the latest schema. Here we reuse
            // LakeTableAsyncFastSchemaChangeJob to do it
            alterJob = createJobToDisableCloudNativeFastSchemaEvolutionV2(db, olapTable);
            LOG.info("Create a schema change job to disable {}, job_id: {},  table: {}",
                    PropertyAnalyzer.PROPERTIES_CLOUD_NATIVE_FAST_SCHEMA_EVOLUTION_V2, alterJob.getJobId(), olapTable.getName());
        }
        return Optional.ofNullable(alterJob);
    }

    /**
     * Creates an {@link LakeTableAsyncFastSchemaChangeJob} to disable the 'cloud_native_fast_schema_evolution_v2' 
     * feature for a table.
     *
     * <p>When disabling this feature, it's necessary to ensure all tablet metadata is updated to the latest
     * schema version. This method creates a special {@link LakeTableAsyncFastSchemaChangeJob} that, instead of
     * performing a schema change, iterates through all tablets and updates their metadata.
     *
     * @param db The database containing the table.
     * @param table The table for which to disable the feature.
     * @return The created {@link AlterJobV2} to be executed.
     * @throws DdlException if there are no available compute nodes.
     */
    private LakeTableAsyncFastSchemaChangeJob createJobToDisableCloudNativeFastSchemaEvolutionV2(
            Database db, OlapTable table) throws DdlException {
        long jobId = GlobalStateMgr.getCurrentState().getNextId();
        LakeTableAsyncFastSchemaChangeJob job = new LakeTableAsyncFastSchemaChangeJob(
                jobId, db.getId(), table.getId(), table.getName(), Config.alter_table_timeout_second * 1000L);
        job.setDisableFastSchemaEvolutionV2();
        for (MaterializedIndexMeta indexMeta : table.getIndexMetaIdToMeta().values()) {
            long indexMetaId = indexMeta.getIndexMetaId();
            String indexName = table.getIndexNameByMetaId(indexMetaId);
            SchemaInfo schemaInfo = SchemaInfo.fromMaterializedIndex(table, indexMetaId, indexMeta);
            job.setIndexTabletSchema(indexMetaId, indexName, schemaInfo);
        }
        ConnectContext connectContext = ConnectContext.get();
        ComputeResource computeResource  = connectContext != null ?
                connectContext.getCurrentComputeResource() : WarehouseManager.DEFAULT_RESOURCE;
        if (!GlobalStateMgr.getCurrentState().getWarehouseMgr().isResourceAvailable(computeResource)) {
            throw new DdlException("no available compute nodes:" + computeResource);
        }
        job.setComputeResource(computeResource);
        return job;
    }

    /**
     * Replays the leader's release of a job's history schema. Idempotent, and skips a job that is gone or has no
     * history schema; never writes the journal.
     */
    public void replayReleaseHistorySchema(ReleaseAlterJobHistorySchemaLog log) {
        AlterJobV2 job = alterJobsV2.get(log.getJobId());
        Optional<OlapTableHistorySchema> historySchema = job == null ? Optional.empty() : job.getHistorySchema();
        if (historySchema.isEmpty()) {
            LOG.info("skip replaying the release of the history schema of alter job {}, db {}, table {}: "
                    + "the job or its history schema does not exist", log.getJobId(), log.getDbId(), log.getTableId());
            return;
        }
        historySchema.get().setExpire();
        LOG.info("replay releasing the history schema of alter job {}, db {}, table {}",
                log.getJobId(), log.getDbId(), log.getTableId());
    }

    /**
     * Retrieves a historical schema version for the specified table and schema ID.
     * <p>
     * Note: This method searches through all jobs to find a matching schema, which is acceptable when the
     * number of jobs is not excessive. A future optimization could maintain a table ID to alter job mapping 
     * for improved performance when dealing with many alter jobs.
     * </p>
     *
     * @param dbId the database ID
     * @param tableId the table ID
     * @param schemaId the schema ID to retrieve
     * @return an Optional containing the SchemaInfo if found, or empty if no matching
     *         historical schema exists
     */
    public Optional<SchemaInfo> getHistorySchema(long dbId, long tableId, long schemaId) {
        for (AlterJobV2 alterJob : alterJobsV2.values()) {
            if (alterJob.getDbId() != dbId || alterJob.getTableId() != tableId) {
                continue;
            }
            OlapTableHistorySchema historySchema = alterJob.getHistorySchema().orElse(null);
            if (historySchema != null) {
                Optional<SchemaInfo> schemaInfo = historySchema.getSchemaBySchemaId(schemaId);
                if (schemaInfo.isPresent()) {
                    return schemaInfo;
                }
            }
        }
        return Optional.empty();
    }

    private static boolean isVarcharLengthIncrease(Column oriColumn, Column modColumn) {
        return oriColumn.getPrimitiveType() == PrimitiveType.VARCHAR
                && modColumn.getPrimitiveType() == PrimitiveType.VARCHAR
                && modColumn.getStrLen() > oriColumn.getStrLen();
    }

    private static boolean hasOnlyTypeChangeForVarcharLengthFastPath(Column oriColumn, Column modColumn) {
        if (oriColumn.isGeneratedColumn() || modColumn.isGeneratedColumn()) {
            return false;
        }

        return oriColumn.nameEquals(modColumn.getName(), true)
                && oriColumn.getAggregationType() == modColumn.getAggregationType()
                && Objects.equals(oriColumn.getAggStateDesc(), modColumn.getAggStateDesc())
                && oriColumn.isAggregationTypeImplicit() == modColumn.isAggregationTypeImplicit()
                && oriColumn.isKey() == modColumn.isKey()
                && oriColumn.isAllowNull() == modColumn.isAllowNull()
                && oriColumn.isHidden() == modColumn.isHidden();
    }

    /**
     * Whether the given alter clause is an eligible range-distribution key change that must be
     * routed to {@link LakeRangeRewriteSchemaChangeJob} rather than rejected.
     *
     * <p>Eligible iff ALL of:
     * <ul>
     *   <li>the table is a shared-data (cloud-native) OLAP table — the rewrite job is lake-only, so a
     *       non-lake range table must never reach it. Materialized views are excluded (this gates on
     *       {@code isCloudNativeTable()}, not {@code isCloudNativeTableOrMaterializedView()}): a
     *       key/sort-key {@code ALTER TABLE} on an MV is already rejected by
     *       {@code AlterTableStatementAnalyzer}, and the rewrite's internal INSERT would be rejected
     *       by {@code InsertAnalyzer} on a non-system MV target;</li>
     *   <li>the table uses range distribution;</li>
     *   <li>the clause is either a sort-key reorder ({@code ALTER TABLE ... ORDER BY (...)}, which
     *       always shifts the range sort key), a {@link ModifyColumnClause} that flips a column's
     *       keyness AND that flip shifts the range sort key, a {@link DropColumnClause} whose
     *       column is in the range sort key, or an {@link AddColumnClause}/{@link AddColumnsClause}
     *       that adds a key column joining a key-derived range sort key.</li>
     * </ul>
     *
     * <p>A drop or add that shifts the range sort key is now routed here; keysType filtering
     * (PK/UNIQUE/AGG-REPLACE key drops, PK key adds) is left to the existing universal guards, which
     * run regardless of routing.
     */
    public static boolean needsRangeRewriteSchemaChange(OlapTable table, AlterClause clause) {
        if (!table.isCloudNativeTable() || !table.isRangeDistribution()) {
            return false;
        }
        // A table in a range colocate group is routed as well: the job builder rejects a new routing key
        // that does not start with the group's colocate columns (checkRangeColocatePrefix). A table whose
        // colocate_with is set but that is in no range colocate group is not routed, which keeps the
        // range-distribution rejection for it (hasColocateWithOutsideRangeColocateGroup).
        // AUTO_INCREMENT is rejected only for a PRIMARY KEY table whose AUTO_INCREMENT column is a non-key
        // column: a partial update that omits it allocates ids per tablet, so during the job a new key
        // would get one id in the base index and another in the shadow index, and the row's id would change
        // at the flip. Other AUTO_INCREMENT tables are safe: the sink fills the value once per row before
        // fan-out, and the rewrite copies existing values verbatim.
        if (hasColocateWithOutsideRangeColocateGroup(table) || hasNonKeyAutoIncrementColumnOnPrimaryKey(table)) {
            return false;
        }
        // Tables with user rollup / synchronous-MV indexes beyond the base index are not eligible:
        // createRangeRewriteJob / buildRangeRewriteJob rebuild ONLY the base index (baseIndexMetaId),
        // so rollup indexes would be left with stale key/sort-key metadata after the rewrite.
        if (table.getIndexMetaIdToMeta().size() > 1) {
            return false;
        }
        // NOTE: PRIMARY_KEYS range-distribution tables are intentionally NOT excluded. The rewrite is
        // designed to support them -- the op_write->op_schema_change@W conversion plus version-ordered
        // vlog replay gives PK/UNIQUE/AGG-REPLACE newer-wins (see the P1b design's "PK flip at
        // base_version = W" correctness obligation). A PK key column cannot be demoted
        // (resolveModifyColumnKeyness keeps it a key), but a value column CAN be promoted to one, so
        // the MODIFY COLUMN path can route a PK table too -- modifyColumnShiftsRangeSortKey turns that
        // down for an index whose ORDER BY differs from its primary key, which is the only PK shape
        // the rewrite cannot sample boundaries for.
        if (clause instanceof ReorderColumnsClause) {
            // A sort-key reorder (ALTER TABLE ... ORDER BY with fewer columns than the base schema)
            // always shifts the range sort key. A full-schema reorder is handled on a different path
            // and is not a range-rewrite.
            if (((ReorderColumnsClause) clause).getColumnsByPos().size() == table.getBaseSchema().size()) {
                return false;
            }
            // ... with one exception. A primary-key table routes by its primary key, never by its
            // ORDER BY -- see MetaUtils#getRangeDistributionColumns. The rewrite samples the new
            // boundaries over the NEW sort key, so a reorder that leaves the sort key differing from
            // the primary key would store ranges in sort-key space while every writer and pruner
            // resolves them in primary-key space, misrouting writes and pruning away live rows.
            // Fall through to the range-distribution rejection below instead. Reaching that shape means
            // creating the table that way, where CreateTableAnalyzer settles the sort key against a
            // freshly sampled layout; ALTER would instead reinterpret ranges already on disk.
            return !reorderSeparatesSortKeyFromPrimaryKey(table, (ReorderColumnsClause) clause);
        }
        if (clause instanceof ModifyColumnClause) {
            ModifyColumnClause modifyClause = (ModifyColumnClause) clause;
            return modifyColumnShiftsRangeSortKey(table, modifyClause)
                    || modifyColumnWidensRangeSortKeyIntType(table, modifyClause);
        }
        if (clause instanceof DropColumnClause) {
            String dropCol = ((DropColumnClause) clause).getColName();
            long baseIndexMetaId = table.getBaseIndexMetaId();
            return MetaUtils.getPhysicalSortKeyColumns(table, baseIndexMetaId).stream()
                    .anyMatch(c -> c.getName().equalsIgnoreCase(dropCol));
        }
        if (clause instanceof AddColumnClause) {
            return addTouchesKeyDerivedRangeSortKey(table, ((AddColumnClause) clause).getColumnDef());
        }
        if (clause instanceof AddColumnsClause) {
            return ((AddColumnsClause) clause).getColumnDefs().stream()
                    .anyMatch(columnDef -> addTouchesKeyDerivedRangeSortKey(table, columnDef));
        }
        return false;
    }

    /**
     * Whether this is a range-distributed primary-key table whose ORDER BY key differs from its primary
     * key. Both the range and the primary-key tests live inside {@link MetaUtils#hasSeparateSortKey},
     * so a HASH-distributed primary-key table with a separate ORDER BY -- long supported, unaffected by
     * any of this -- cannot be caught by re-deriving the condition slightly differently here.
     */
    private static boolean isSeparateSortKeyRangePrimaryKey(OlapTable olapTable) {
        return MetaUtils.hasSeparateSortKey(olapTable, olapTable.getBaseIndexMetaId());
    }

    /**
     * Whether this reorder would leave a primary-key table's sort key different from its primary key.
     *
     * <p>Non-primary-key tables always answer false: their tablet boundaries follow the sort key, so a
     * reorder is exactly what the rewrite is for. Only a primary-key table has two distinct key spaces
     * to disagree about.
     */
    private static boolean reorderSeparatesSortKeyFromPrimaryKey(OlapTable table, ReorderColumnsClause clause) {
        if (table.getKeysType() != KeysType.PRIMARY_KEYS) {
            return false;
        }
        List<Column> baseSchema = table.getBaseSchema();
        List<Integer> primaryKeyIdxes = new ArrayList<>();
        for (int i = 0; i < baseSchema.size(); ++i) {
            if (baseSchema.get(i).isKey()) {
                primaryKeyIdxes.add(i);
            }
        }
        // Mirrors MetaUtils#usesPrimaryKeyForRange, which compares the stored sort-key indexes against
        // the key columns in schema order. An unresolvable name is left out and so reads as different,
        // which keeps the rejecting answer -- processModifySortKeyColumn reports the bad name itself.
        List<Integer> newSortKeyIdxes = new ArrayList<>();
        for (String columnName : clause.getColumnsByPos()) {
            for (int i = 0; i < baseSchema.size(); ++i) {
                if (baseSchema.get(i).getName().equalsIgnoreCase(columnName)) {
                    newSortKeyIdxes.add(i);
                    break;
                }
            }
        }
        return !primaryKeyIdxes.equals(newSortKeyIdxes);
    }

    /**
     * Whether adding {@code columnDef} would join a key-derived range sort key: the added column
     * resolves to a KEY column (explicit {@code KEY}, or on AGG a no-aggregate column auto-promoted to
     * key -- mirrors {@link #resolveModifyColumnKeyness}), AND the base index's range sort key is
     * key-derived, i.e. {@link MetaUtils#getRangeDistributionColumns} equals the base key-column set.
     * This excludes a DUP table with a divergent explicit {@code ORDER BY}: the added key column does
     * not touch that sort key, so the add stays on its current (rejected) path.
     */
    private static boolean addTouchesKeyDerivedRangeSortKey(OlapTable table, ColumnDef columnDef) {
        long baseIndexMetaId = table.getBaseIndexMetaId();
        // Mirrors the implicit-key rule in addColumnInternal's AGG_KEYS branch. That branch now rejects
        // the no-agg-no-KEY shape unless allow_implicit_key_column_in_agg_add_column is set, and it
        // throws before this routing decision has any effect, so this predicate stays as-is. Keep the
        // two in sync if either changes.
        boolean addedIsKey = columnDef.isKey()
                || (table.getKeysType() == KeysType.AGG_KEYS && columnDef.getAggregateType() == null);
        if (!addedIsKey) {
            return false;
        }
        List<String> sortKeyNames = MetaUtils.getPhysicalSortKeyColumns(table, baseIndexMetaId).stream()
                .map(Column::getName).collect(Collectors.toList());
        List<String> keyColumnNames = table.getSchemaByIndexMetaId(baseIndexMetaId).stream()
                .filter(Column::isKey).map(Column::getName).collect(Collectors.toList());
        return sortKeyNames.equals(keyColumnNames);
    }

    /**
     * Whether a MODIFY COLUMN flips the named column's keyness AND that flip shifts the range sort
     * key of the base index. The "after" sort key is computed on a candidate base schema in which the
     * modified column's key bit is flipped, then compared with the current sort key (mirroring how
     * {@link MetaUtils#getRangeDistributionColumns(OlapTable, long)} resolves the sort key from the
     * index's {@code sortKeyIdxes}, or from the key columns when no explicit sort key is set).
     *
     * <p>Always false for an index whose ORDER BY differs from its primary key -- see the guard below.
     */
    private static boolean modifyColumnShiftsRangeSortKey(OlapTable table, ModifyColumnClause clause) {
        long baseIndexMetaId = table.getBaseIndexMetaId();
        MaterializedIndexMeta indexMeta = table.getIndexMetaByMetaId(baseIndexMetaId);
        if (indexMeta == null) {
            return false;
        }
        String columnName = clause.getColumnDef().getName();
        Column oriColumn = null;
        for (Column column : indexMeta.getSchema()) {
            if (column.getName().equalsIgnoreCase(columnName)) {
                oriColumn = column;
                break;
            }
        }
        if (oriColumn == null) {
            return false;
        }
        boolean newIsKey = resolveModifyColumnKeyness(table, clause.getColumnDef(), oriColumn);
        if (oriColumn.isKey() == newIsKey) {
            return false;
        }
        if (!isPureKeynessFlip(oriColumn, clause.getColumnDef(), table)) {
            // Only a *pure* keyness flip is routed to the range rewrite. If the MODIFY COLUMN also
            // changes the type/length, nullability, default value, aggregation, generated expression,
            // etc., it is not a pure flip: returning false here lets it fall through to finalAnalyze,
            // where the generic compatibility checks (e.g. "Cannot shorten string length") reject or
            // handle it exactly as they would without this routing. This keeps the routing from
            // bypassing those validations when a keyness flip is bundled with another change.
            return false;
        }
        if (MetaUtils.hasSeparateSortKey(table, baseIndexMetaId)) {
            // This index routes by its primary key while its ORDER BY says something else, so a
            // key-derived "after" sort key is not what routing would use, and the two sides below
            // would be comparing ORDER BY names against primary-key names -- never equal, i.e. every
            // pure keyness flip would look like a shift. Routing one here would be worse than the
            // false positive: createRangeRewriteJob(List<Column>) passes sortKeyIdxes = null on the
            // documented assumption that no explicit sort key pins the column positions, so the
            // rewrite would silently drop the table's ORDER BY. Say no, and the caller's explicit
            // "MODIFY COLUMN that changes keyness is not supported" reject stands -- the same answer
            // reorderSeparatesSortKeyFromPrimaryKey gives for the reorder path, for the same reason.
            return false;
        }
        // Past that guard the two resolvers agree, so this reads the same key space as the candidate.
        List<String> currentSortKeyNames = MetaUtils.getRangeDistributionColumns(table, baseIndexMetaId).stream()
                .map(Column::getName).collect(Collectors.toList());
        Map<String, Boolean> keynessOverride = Map.of(columnName, newIsKey);
        List<String> candidateSortKeyNames = MetaUtils.getRangeDistributionColumns(table, baseIndexMetaId,
                        keynessOverride).stream()
                .map(Column::getName).collect(Collectors.toList());
        return !currentSortKeyNames.equals(candidateSortKeyNames);
    }

    /**
     * Whether a MODIFY COLUMN widens an integer column that is in the base index's range sort key, with
     * everything else about the column unchanged -- an order-preserving type widen that keeps every key
     * value logically identical. Such a change is routed to {@link LakeRangeRewriteSchemaChangeJob},
     * which rewrites the data into the wider type (the on-disk short-key index / segment metadata / range
     * boundaries are re-derived at the wide type, so there is no mixed-width state to reconcile).
     *
     * <p>Eligible iff ALL of: the clause has no position move ({@code getColPos() == null}) and no rollup
     * target -- the rewrite builder preserves the existing positional {@code sortKeyIdxes}, so a move
     * would mis-map the sort key, and a {@link Column} comparison cannot observe position; the table is
     * not PRIMARY_KEYS; the modified column is in the range sort key; and the resolved modified column
     * differs from the original ONLY in the type ({@link Column#differsOnlyInType}, so keyness /
     * nullability / default / aggregation / generated status are all unchanged, and generated columns are
     * excluded on both sides), where the type change is an in-scope integer widen
     * ({@link #isInScopeIntegerWiden}). A bundled nullability relaxation or default change, a generated
     * column, or a position move therefore is NOT a pure widen and keeps its current (reject) behavior --
     * finalAnalyze does not reject those on its own.
     */
    private static boolean modifyColumnWidensRangeSortKeyIntType(OlapTable table, ModifyColumnClause clause) {
        // A position move, rollup target, or column properties are real changes beyond a pure type widen;
        // the rewrite builder consumes only the resolved schema + preserved sort key, so reject them here
        // (a Column comparison cannot observe them). Mirrors the guards in isCommentOnlyModification.
        if (clause.getColPos() != null || clause.getRollupName() != null
                || (clause.getProperties() != null && !clause.getProperties().isEmpty())) {
            return false;
        }
        if (table.getKeysType() == KeysType.PRIMARY_KEYS) {
            return false;
        }
        long baseIndexMetaId = table.getBaseIndexMetaId();
        MaterializedIndexMeta indexMeta = table.getIndexMetaByMetaId(baseIndexMetaId);
        if (indexMeta == null) {
            return false;
        }
        String columnName = clause.getColumnDef().getName();
        Column oriColumn = null;
        for (Column column : indexMeta.getSchema()) {
            if (column.getName().equalsIgnoreCase(columnName)) {
                oriColumn = column;
                break;
            }
        }
        if (oriColumn == null) {
            return false;
        }
        boolean inRangeSortKey = MetaUtils.getPhysicalSortKeyColumns(table, baseIndexMetaId).stream()
                .anyMatch(c -> c.getName().equalsIgnoreCase(columnName));
        if (!inRangeSortKey) {
            return false;
        }
        Column modColumn = buildColumnInternal(clause.getColumnDef(), table);
        if (oriColumn.isGeneratedColumn() || modColumn.isGeneratedColumn()) {
            return false;
        }
        // Resolve the modified column's keyness exactly as processModifyColumn does before comparing:
        // AGG_KEYS promotes a no-aggregation column to KEY, so `MODIFY COLUMN k BIGINT` (no KEY spelled)
        // on an AGG table is still a pure key-type widen. Without this, the raw ColumnDef keyness would
        // make differsOnlyInType spuriously reject it.
        modColumn.setIsKey(resolveModifyColumnKeyness(table, clause.getColumnDef(), oriColumn));
        return oriColumn.differsOnlyInType(modColumn)
                && isInScopeIntegerWiden(oriColumn.getPrimitiveType(), modColumn.getPrimitiveType());
    }

    /**
     * Whether {@code mod} is a strictly wider integer type than {@code ori}, within the in-scope integer
     * family TINYINT &lt; SMALLINT &lt; INT &lt; BIGINT. LARGEINT is intentionally excluded (it crosses the
     * FE {@code IntVariant} -&gt; {@code LargeIntVariant} boundary), as are all non-integer types.
     */
    private static boolean isInScopeIntegerWiden(PrimitiveType ori, PrimitiveType mod) {
        int a = integerWidenRank(ori);
        int b = integerWidenRank(mod);
        return a > 0 && b > 0 && b > a;
    }

    private static int integerWidenRank(PrimitiveType type) {
        if (type == null) {
            return -1;
        }
        switch (type) {
            case TINYINT:
                return 1;
            case SMALLINT:
                return 2;
            case INT:
                return 3;
            case BIGINT:
                return 4;
            default:
                return -1;
        }
    }

    /**
     * Build a {@link LakeRangeRewriteSchemaChangeJob} for an in-scope integer widen of a range sort-key
     * column (see {@link #modifyColumnWidensRangeSortKeyIntType}). Unlike the keyness-flip builder
     * {@link #createRangeRewriteJob(Database, OlapTable, List)}, this does NOT strip the shadow name
     * prefix (the widened column stays {@code __starrocks_shadow_}-prefixed so InsertPlanner materializes
     * it as {@code CAST(origin AS widetype)}) and does NOT re-derive the sort key from key columns:
     * a widen changes no key membership/order, so the table's EXISTING base-index sort key
     * ({@code sortKeyIdxes}/{@code sortKeyUniqueIds}) is preserved verbatim (unique-ids/positions survive
     * a MODIFY), including a divergent explicit {@code ORDER BY}. The short-key count is recomputed for
     * the widened schema (a wider trailing key can shrink the short-key budget).
     */
    private AlterJobV2 createRangeRewriteJobForKeyWiden(Database db, OlapTable olapTable, List<Column> newSchema)
            throws StarRocksException {
        Preconditions.checkState(newSchema != null, "range-rewrite widen: missing new schema for base index");
        long baseIndexMetaId = olapTable.getBaseIndexMetaId();
        MaterializedIndexMeta indexMeta = olapTable.getIndexMetaByMetaId(baseIndexMetaId);
        List<Integer> sortKeyIdxes = indexMeta.getSortKeyIdxes();
        List<Integer> sortKeyUniqueIds = indexMeta.getSortKeyUniqueIds();
        short shortKeyColumnCount = (sortKeyIdxes != null)
                ? GlobalStateMgr.calcShortKeyColumnCount(newSchema, null, sortKeyIdxes)
                : GlobalStateMgr.calcShortKeyColumnCount(newSchema, null);
        return buildRangeRewriteJob(db, olapTable, baseIndexMetaId, newSchema, olapTable.getKeysType(),
                sortKeyIdxes, sortKeyUniqueIds, shortKeyColumnCount);
    }

    /**
     * Whether {@code schema} still satisfies the key-set invariants that {@link #finalAnalyze} enforces:
     * at least one key column, and every value column positioned after every key column (the key columns
     * form a contiguous prefix). A routed keyness flip bypasses finalAnalyze, so the routing re-checks
     * these here and declines to route a flip that would violate them -- the last/only key demoted to a
     * value, or a value column promoted ahead of a key. Such a flip then falls through to finalAnalyze,
     * which rejects it synchronously with the precise error rather than letting the rewrite job fail later.
     */
    private static boolean rangeRewriteKeySchemaIsValid(List<Column> schema) {
        if (schema == null) {
            return false;
        }
        boolean meetValue = false;
        boolean hasKey = false;
        for (Column column : schema) {
            if (column.isKey() && meetValue) {
                return false; // a value column precedes a key column
            }
            if (column.isKey()) {
                hasKey = true;
            } else {
                meetValue = true;
            }
        }
        return hasKey;
    }

    /**
     * Whether a MODIFY COLUMN is a *pure* keyness flip: the column it would produce differs from the
     * existing column in {@link Column#isKey()} only (type, length/precision/scale, nullability,
     * default value, aggregation, generated expression, etc. all unchanged). Only such flips are
     * routed to the range rewrite; a keyness flip bundled with any other change must fall through to
     * finalAnalyze so its generic compatibility checks still run.
     *
     * <p>Consequence: an AGG value&harr;key flip inherently changes the column's aggregation state (a
     * value column carries an aggregation function, a key does not), so it is not a pure keyness flip
     * and is correctly not routed -- it falls through to the existing rejection. Pure keyness flips
     * are mainly DUP (and any case where only the key bit toggles).
     */
    private static boolean isPureKeynessFlip(Column oriColumn, ColumnDef columnDef, OlapTable table) {
        Column modColumn = buildColumnInternal(columnDef, table);
        return oriColumn.differsOnlyInKeyness(modColumn);
    }

    /**
     * Resolve the post-modify keyness of a column, mirroring the keys-type-driven key adjustments in
     * {@link #processModifyColumn} (AGG promotes a no-aggregate column to KEY; PK keeps an existing
     * key column a key; DUP/UNIQUE take the keyness from the clause).
     */
    private static boolean resolveModifyColumnKeyness(OlapTable table, ColumnDef columnDef, Column oriColumn) {
        KeysType keysType = table.getKeysType();
        if (keysType == KeysType.AGG_KEYS) {
            // In aggregate-key tables a column with no aggregation method is a key column.
            return columnDef.getAggregateType() == null || columnDef.isKey();
        }
        if (keysType == KeysType.PRIMARY_KEYS && oriColumn.isKey()) {
            // Backward compatibility: a PK key column stays a key column when not respecified.
            return true;
        }
        return columnDef.isKey();
    }

    private static boolean hasNonKeyAutoIncrementColumnOnPrimaryKey(OlapTable table) {
        return table.getKeysType() == KeysType.PRIMARY_KEYS
                && table.getBaseSchema().stream().anyMatch(c -> c.isAutoIncrement() && !c.isKey());
    }

    /**
     * Whether {@code resolved} -- the {@link SchemaChangeData} produced by {@link #finalAnalyze} --
     * describes a metadata-only trailing key-column add on a shared-data range-distribution table: the
     * new column's value is a constant/NULL sentinel appended after every existing range sort-key
     * column, so existing tablet range boundaries stay valid without a data rewrite. Self-contained:
     * computed entirely from the resolved schema, independent of {@link #needsRangeRewriteSchemaChange}
     * (which routes a broader set of key changes to the K-tablet rewrite job).
     *
     * <p>Eligible iff ALL of:
     * <ul>
     *   <li>the table is a shared-data (cloud-native) range-distribution table;</li>
     *   <li>the table has exactly one index meta (no rollup / synchronous MV);</li>
     *   <li>the table has no temp partitions (a table in a range colocate group is eligible: appending
     *       the same NULL sentinel to every tablet bound keeps each tablet inside its colocate range);</li>
     *   <li>the table's keysType is DUP_KEYS, AGG_KEYS, or UNIQUE_KEYS (not PRIMARY_KEYS);</li>
     *   <li>the base index's resolved schema adds one or more brand-new key columns (unique ids not
     *       present in the current live schema -- excludes promoting an existing value column to key),
     *       each whose default is constant or NULL (not auto-increment, not generated, not a variable
     *       expression default such as {@code uuid()});</li>
     *   <li>the base index's resolved schema's key columns form a contiguous leading prefix;</li>
     *   <li>the resolved (candidate) effective sort key -- resolved with {@link
     *       MetaUtils#resolveEffectiveSortKeyColumns} -- equals the current effective sort key plus
     *       those new columns trailing at the end, in add order.</li>
     * </ul>
     */
    @VisibleForTesting
    static boolean isMetadataOnlyTrailingKeyAdd(SchemaChangeData resolved) {
        OlapTable table = resolved.getTable();
        if (!table.isCloudNativeTable() || !table.isRangeDistribution()) {
            return false;
        }
        if (table.getIndexMetaIdToMeta().size() != 1) {
            return false;
        }
        if (table.existTempPartitions()) {
            return false;
        }
        KeysType keysType = table.getKeysType();
        if (keysType != KeysType.DUP_KEYS && keysType != KeysType.AGG_KEYS && keysType != KeysType.UNIQUE_KEYS) {
            return false;
        }

        long baseIndexMetaId = table.getBaseIndexMetaId();
        List<Column> newSchema = resolved.getNewIndexMetaIdToSchema().get(baseIndexMetaId);
        if (newSchema == null) {
            return false;
        }
        // Key columns must form a contiguous leading prefix; a metadata-only classification must not
        // bypass this invariant.
        boolean sawValue = false;
        for (Column column : newSchema) {
            if (column.isKey()) {
                if (sawValue) {
                    return false;
                }
            } else {
                sawValue = true;
            }
        }

        List<Column> oldSchema = table.getSchemaByIndexMetaId(baseIndexMetaId);
        Set<Integer> oldUniqueIds = new HashSet<>();
        for (Column column : oldSchema) {
            oldUniqueIds.add(column.getUniqueId());
        }
        // Collect the brand-new columns (unique id not in the live schema), in schema order.
        List<Column> newColumns = new ArrayList<>();
        for (Column column : newSchema) {
            if (!oldUniqueIds.contains(column.getUniqueId())) {
                newColumns.add(column);
            }
        }
        // The metadata-only route adds one or more columns, and EVERY added column must be a trailing
        // sort key with a constant/NULL default. A batch that co-adds a value column (needs
        // materialization) or a key column with an auto-increment / generated / variable default must
        // fall through to the data-rewrite path, which materializes them; classifying it as
        // metadata-only would install the new schema without materializing those values for existing
        // rows. Requiring newSchema.size() == oldSchema.size() + newColumns.size() also rejects any
        // concurrent column drop.
        if (newColumns.isEmpty() || newSchema.size() != oldSchema.size() + newColumns.size()) {
            return false;
        }
        for (Column column : newColumns) {
            if (!column.isKey() || column.isAutoIncrement() || column.isGeneratedColumn()
                    || column.getDefaultValueType() == Column.DefaultValueType.VARY) {
                return false;
            }
        }

        MaterializedIndexMeta oldIndexMeta = table.getIndexMetaByMetaId(baseIndexMetaId);
        List<Column> oldSortKey = MetaUtils.resolveEffectiveSortKeyColumns(oldSchema,
                oldIndexMeta.getSortKeyUniqueIds(), oldIndexMeta.getSortKeyIdxes());
        List<Column> newSortKey = MetaUtils.resolveEffectiveSortKeyColumns(newSchema,
                resolved.getSortKeyUniqueIds(), resolved.getSortKeyIdxes());
        // The new sort key must be the old sort key with exactly the new columns appended as a trailing
        // block, in add order.
        if (newSortKey.size() != oldSortKey.size() + newColumns.size()) {
            return false;
        }
        // Keep the metadata-only route within the arity the BE range channel supports (kMaxRangeSortKeyArity
        // = 128 in be/src/storage/lake/tablet_range_helper.cpp); a larger sort key must fall through to the
        // K-tablet rewrite instead of being rejected at BE apply.
        if (newSortKey.size() > 128) {
            return false;
        }
        for (int i = 0; i < oldSortKey.size(); i++) {
            if (oldSortKey.get(i).getUniqueId() != newSortKey.get(i).getUniqueId()) {
                return false;
            }
        }
        for (int j = 0; j < newColumns.size(); j++) {
            if (newSortKey.get(oldSortKey.size() + j).getUniqueId() != newColumns.get(j).getUniqueId()) {
                return false;
            }
        }
        return true;
    }

    /**
     * Reject the operation if the named column belongs to the range-
     * distribution sort-key column set of the given index.
     *
     * Range-distribution tablet boundaries are stored as 1:1 copies of the
     * base values, and any DROP/MODIFY that changes the column set or
     * type/semantics of those columns invalidates the stored boundary
     * interpretation — even if no row physically moves.
     */
    private static void rejectIfTouchesRangeSortKey(
            OlapTable olapTable, long indexMetaId,
            String operation, String columnName) throws DdlException {
        if (!olapTable.isRangeDistribution()) {
            return;
        }
        List<Column> rangeSortKeyColumns =
                MetaUtils.getRangeDistributionColumns(olapTable, indexMetaId);
        boolean isInRangeSortKey = rangeSortKeyColumns.stream()
                .anyMatch(column -> column.getName().equalsIgnoreCase(columnName));
        if (isInRangeSortKey) {
            String index = indexMetaId == olapTable.getBaseIndexMetaId() ? ""
                    : " Index: " + olapTable.getIndexNameByMetaId(indexMetaId);
            throw new DdlException(operation +
                " on a sort-key column is not supported on tables with " +
                "range distribution, because it would change the column set " +
                "or type/semantics that the existing range tablet boundary " +
                "values were recorded under. Column: " + columnName + index);
        }
    }

    /**
     * Reject ADD COLUMN that would introduce a new key column on a
     * range-distribution table.
     *
     * On AGG/UNIQUE tables new key columns are appended to the range sort
     * key, and on tables without an explicit ORDER BY the range sort key
     * is derived from the key columns. Either way, adding a key column
     * shifts the column set that the existing range tablet boundary
     * values were recorded under.
     *
     * Callers should invoke this AFTER the keys-type block in
     * addColumnInternal, because that block may promote a no-aggregate
     * column to KEY on AGG tables. Checking isKey() before promotion
     * would miss `ALTER TABLE agg_range ADD COLUMN c INT` (no KEY
     * keyword) and let it corrupt the range sort key.
     */
    private static void rejectAddingKeyColumnOnRangeDistribution(
            OlapTable olapTable, List<Column> columnsToAdd) throws DdlException {
        if (!olapTable.isRangeDistribution()) {
            return;
        }
        for (Column column : columnsToAdd) {
            if (column.isKey()) {
                throw new DdlException(
                    "ADD COLUMN of a key column is not supported on tables " +
                    "with range distribution, because new key columns are " +
                    "appended to the range sort key (AGG/UNIQUE) or derived " +
                    "sort key (no explicit ORDER BY), invalidating stored " +
                    "range tablet boundary values. Column: " + column.getName());
            }
        }
    }
}
