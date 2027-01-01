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

package com.starrocks.alter;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.MaterializedViewRefreshType;
import com.starrocks.catalog.MvId;
import com.starrocks.catalog.MvPlanContext;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.SyncMvDefinitionRecord;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.catalog.TableProperty;
import com.starrocks.catalog.constraint.ForeignKeyConstraint;
import com.starrocks.catalog.constraint.UniqueConstraint;
import com.starrocks.catalog.mv.PreResolvedBaseTables;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorReport;
import com.starrocks.common.FeConstants;
import com.starrocks.common.MaterializedViewExceptions;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.Pair;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.DynamicPartitionUtil;
import com.starrocks.common.util.LogUtil;
import com.starrocks.common.util.PropertyAnalyzer;
import com.starrocks.common.util.concurrent.lock.AutoCloseableLock;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.persist.AlterMaterializedViewBaseTableInfosLog;
import com.starrocks.persist.AlterMaterializedViewStatusLog;
import com.starrocks.persist.ChangeMaterializedViewRefreshSchemeLog;
import com.starrocks.persist.ModifyTablePropertyOperationLog;
import com.starrocks.persist.RenameMaterializedViewLog;
import com.starrocks.qe.ConnectContext;
import com.starrocks.scheduler.Constants;
import com.starrocks.scheduler.ExecuteOption;
import com.starrocks.scheduler.Task;
import com.starrocks.scheduler.TaskBuilder;
import com.starrocks.scheduler.TaskManager;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.sql.analyzer.AlterMVClauseAnalyzerVisitor;
import com.starrocks.sql.analyzer.Analyzer;
import com.starrocks.sql.analyzer.AnalyzerUtils;
import com.starrocks.sql.analyzer.CreateSyncMVStmtAnalyzer;
import com.starrocks.sql.analyzer.MaterializedViewAnalyzer;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.analyzer.SetStmtAnalyzer;
import com.starrocks.sql.analyzer.SyncMvResolution;
import com.starrocks.sql.ast.AddColumnsClause;
import com.starrocks.sql.ast.AddMVColumnClause;
import com.starrocks.sql.ast.AlterClause;
import com.starrocks.sql.ast.AlterMaterializedViewStatusClause;
import com.starrocks.sql.ast.AsyncRefreshSchemeDesc;
import com.starrocks.sql.ast.DropMVColumnClause;
import com.starrocks.sql.ast.GroupByClause;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.MVColumnItem;
import com.starrocks.sql.ast.ModifyTablePropertiesClause;
import com.starrocks.sql.ast.ParseNode;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.RefreshSchemeClause;
import com.starrocks.sql.ast.ReorderColumnsClause;
import com.starrocks.sql.ast.SelectList;
import com.starrocks.sql.ast.SelectListItem;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.SetListItem;
import com.starrocks.sql.ast.SetStmt;
import com.starrocks.sql.ast.SystemVariable;
import com.starrocks.sql.ast.TableRenameClause;
import com.starrocks.sql.ast.expression.CollectionElementExpr;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprToSql;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.IntervalLiteral;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.common.DmlException;
import com.starrocks.sql.formatter.AST2SQLVisitor;
import com.starrocks.sql.formatter.FormatOptions;
import com.starrocks.sql.optimizer.CachingMvPlanContextBuilder;
import com.starrocks.sql.optimizer.MvPlanContextBuilder;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rule.transformation.materialization.MvUtils;
import com.starrocks.type.StructField;
import com.starrocks.type.StructType;
import com.starrocks.type.Type;
import com.starrocks.warehouse.Warehouse;
import org.apache.commons.lang3.StringUtils;
import org.threeten.extra.PeriodDuration;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

import static com.starrocks.alter.AlterJobMgr.MANUAL_INACTIVE_MV_REASON;

public class AlterMVJobExecutor extends AlterJobExecutor {
    @Override
    public Void visitTableRenameClause(TableRenameClause clause, ConnectContext context) {
        String newMvName = clause.getNewTableName();
        String oldMvName = table.getName();

        if (GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), newMvName) != null) {
            throw new SemanticException("Materialized view [" + newMvName + "] is already used");
        }
        final RenameMaterializedViewLog renameMaterializedViewLog =
                new RenameMaterializedViewLog(table.getId(), db.getId(), newMvName);
        GlobalStateMgr.getCurrentState().getEditLog().logMvRename(renameMaterializedViewLog, wal -> {
            table.setName(newMvName);
            db.dropTable(oldMvName);
            db.registerTableUnlocked(table);
            updateTaskDefinition((MaterializedView) table);
        });
        inactiveRelatedMaterializedViewsForRename(table,
                MaterializedViewExceptions.inactiveReasonForBaseTableRenamed(oldMvName));
        LOG.info("rename materialized view[{}] to {}, id: {}", oldMvName, newMvName, table.getId());
        return null;
    }

    private void alterPartitionTTLNumber(Map<String, String> properties,
                                         MaterializedView materializedView,
                                         TableProperty tableProperty,
                                         List<Runnable> appliers) {
        int partitionTTL = PropertyAnalyzer.analyzePartitionTTLNumber(properties);
        if (materializedView.getTableProperty().getPartitionTTLNumber() != partitionTTL) {
            if (!materializedView.getPartitionInfo().isRangePartition()) {
                throw new SemanticException(
                        "partition_ttl_number is only supported for range partitioned materialized view");
            }
            appliers.add(() -> {
                tableProperty.modifyTableProperties(
                        PropertyAnalyzer.PROPERTIES_PARTITION_TTL_NUMBER, String.valueOf(partitionTTL));
                tableProperty.setPartitionTTLNumber(partitionTTL);
            });
        }
    }

    private void alterPartitionTTL(Map<String, String> properties,
                                   MaterializedView materializedView,
                                   TableProperty tableProperty,
                                   List<Runnable> appliers) {
        Pair<String, PeriodDuration> ttlDuration = PropertyAnalyzer.analyzePartitionTTL(properties, true);
        if (!materializedView.getTableProperty().getPartitionTTL().equals(ttlDuration.second)) {
            if (!materializedView.getPartitionInfo().isRangePartition()) {
                throw new SemanticException(
                        "partition_ttl is only supported for range partitioned materialized view");
            }
            appliers.add(() -> {
                tableProperty.modifyTableProperties(PropertyAnalyzer.PROPERTIES_PARTITION_TTL, ttlDuration.first);
                tableProperty.setPartitionTTL(ttlDuration.second);
            });
        }
    }

    private void alterPartitionRetentionCondition(Map<String, String> properties,
                                                  MaterializedView materializedView,
                                                  TableProperty tableProperty,
                                                  List<Runnable> appliers,
                                                  ConnectContext context) {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(materializedView.getDbId());
        TableName mvTableName = new TableName(db.getFullName(), materializedView.getName());
        Map<Expr, Expr> mvPartitionByExprToAdjustMap =
                MaterializedViewAnalyzer.getMVPartitionByExprToAdjustMap(mvTableName, materializedView);
        String ttlRetentionCondition = PropertyAnalyzer.analyzePartitionRetentionCondition(
                db, materializedView, properties, true, mvPartitionByExprToAdjustMap);
        if (ttlRetentionCondition != null
                && !ttlRetentionCondition.equalsIgnoreCase(tableProperty.getPartitionRetentionCondition())) {
            Pair<Optional<Expr>, Optional<ScalarOperator>> condition
                    = materializedView.analyzeMVRetentionCondition(context, ttlRetentionCondition);
            if (condition != null) {
                appliers.add(() -> {
                    tableProperty.modifyTableProperties(
                            PropertyAnalyzer.PROPERTIES_PARTITION_RETENTION_CONDITION, ttlRetentionCondition);
                    tableProperty.setPartitionRetentionCondition(ttlRetentionCondition);
                    materializedView.setMVRetentionCondition(condition.first, condition.second);
                });
            }
        }
    }

    private void alterTimeDriftConstraint(Map<String, String> properties,
                                          MaterializedView materializedView,
                                          TableProperty tableProperty,
                                          List<Runnable> appliers) {
        String spec = properties.get(PropertyAnalyzer.PROPERTIES_TIME_DRIFT_CONSTRAINT);
        PropertyAnalyzer.analyzeTimeDriftConstraint(spec, materializedView, properties);
        if (!spec.equalsIgnoreCase(tableProperty.getTimeDriftConstraintSpec())) {
            appliers.add(() -> {
                tableProperty.modifyTableProperties(PropertyAnalyzer.PROPERTIES_TIME_DRIFT_CONSTRAINT, spec);
                tableProperty.setTimeDriftConstraintSpec(spec);
            });
        }
    }

    private void alterPartitionRefreshNumber(Map<String, String> properties,
                                             TableProperty tableProperty,
                                             List<Runnable> appliers) {
        int partitionRefreshNumber = PropertyAnalyzer.analyzePartitionRefreshNumber(properties);
        if (tableProperty.getPartitionRefreshNumber() != partitionRefreshNumber) {
            appliers.add(() -> {
                tableProperty.modifyTableProperties(
                        PropertyAnalyzer.PROPERTIES_PARTITION_REFRESH_NUMBER, String.valueOf(partitionRefreshNumber));
                tableProperty.setPartitionRefreshNumber(partitionRefreshNumber);
            });
        }
    }

    private void alterPartitionRefreshStrategy(Map<String, String> properties,
                                             TableProperty tableProperty,
                                             List<Runnable> appliers) {
        String partitionRefreshStrategy = PropertyAnalyzer.analyzePartitionRefreshStrategy(properties);
        if (!tableProperty.getPartitionRefreshStrategy().equals(partitionRefreshStrategy)) {
            appliers.add(() -> {
                tableProperty.modifyTableProperties(
                        PropertyAnalyzer.PROPERTIES_PARTITION_REFRESH_STRATEGY, partitionRefreshStrategy);
                tableProperty.setPartitionRefreshStrategy(partitionRefreshStrategy);
            });
        }
    }

    private void alterMVRefreshMode(Map<String, String> properties,
                                    MaterializedView materializedView,
                                    TableProperty tableProperty,
                                    List<Runnable> appliers,
                                    ConnectContext context) {
        String mvRefreshMode = PropertyAnalyzer.analyzeRefreshMode(properties);
        MaterializedView.RefreshMode targetMode =
                MaterializedView.RefreshMode.valueOf(mvRefreshMode.toUpperCase(Locale.ROOT));
        MaterializedView.RefreshMode originalMode = materializedView.getCurrentRefreshMode();

        // Cross-mode ALTER is not supported. The recovery path for changing refresh_mode is
        // drop-and-recreate. Same-mode ALTER is allowed and behaves as a no-op (modulo the
        // applier below, which keeps the persisted property and the in-memory mode in sync).
        if (originalMode != targetMode) {
            throw new SemanticException(
                    "Altering refresh_mode from %s to %s is not supported. " +
                            "Please drop and re-create the materialized view if a mode change is required.",
                    originalMode, targetMode);
        }
        if (tableProperty.enableMvMirrorBasePartition() && targetMode != MaterializedView.RefreshMode.PCT) {
            throw new SemanticException("Property '%s' is only supported when refresh_mode is PCT.",
                    PropertyAnalyzer.PROPERTIES_ENABLE_MV_MIRROR_BASE_PARTITION);
        }

        // Trigger applier when either the persisted property or the in-memory current mode
        // would change. Comparing only the persisted string would miss cases where the two
        // are out of sync (e.g. mode promoted internally without rewriting the property).
        if (!tableProperty.getMvRefreshMode().equals(mvRefreshMode)
                || materializedView.getCurrentRefreshMode() != targetMode) {
            appliers.add(() -> {
                tableProperty.modifyTableProperties(PropertyAnalyzer.PROPERTIES_MV_REFRESH_MODE, mvRefreshMode);
                tableProperty.setMvRefreshMode(mvRefreshMode);
                materializedView.setCurrentRefreshMode(targetMode);
            });
        }
    }

    private void alterEnableMvMirrorBasePartition(Map<String, String> properties,
                                                  Map<String, String> propClone,
                                                  MaterializedView materializedView,
                                                  TableProperty tableProperty,
                                                  List<Runnable> appliers) {
        boolean enableMirror = PropertyAnalyzer.analyzeEnableMvMirrorBasePartition(properties, materializedView);
        if (tableProperty.enableMvMirrorBasePartition() && !enableMirror) {
            throw new SemanticException("Disabling '%s' is not supported once enabled; " +
                    "please recreate the materialized view if unrolled partitions are needed.",
                    PropertyAnalyzer.PROPERTIES_ENABLE_MV_MIRROR_BASE_PARTITION);
        }
        String normalizedValue = String.valueOf(enableMirror);
        propClone.put(PropertyAnalyzer.PROPERTIES_ENABLE_MV_MIRROR_BASE_PARTITION, normalizedValue);
        if (tableProperty.enableMvMirrorBasePartition() != enableMirror
                || !normalizedValue.equals(
                        tableProperty.getProperties().get(PropertyAnalyzer.PROPERTIES_ENABLE_MV_MIRROR_BASE_PARTITION))) {
            appliers.add(() -> {
                tableProperty.modifyTableProperties(
                        PropertyAnalyzer.PROPERTIES_ENABLE_MV_MIRROR_BASE_PARTITION, normalizedValue);
                tableProperty.setEnableMvMirrorBasePartition(enableMirror);
            });
        }
    }

    private void alterResourceGroup(Map<String, String> properties,
                                    TableProperty tableProperty,
                                    List<Runnable> appliers) {
        String resourceGroup = PropertyAnalyzer.analyzeResourceGroup(properties);
        properties.remove(PropertyAnalyzer.PROPERTIES_RESOURCE_GROUP);
        if (!StringUtils.equals(tableProperty.getResourceGroup(), resourceGroup)) {
            if (resourceGroup != null && !resourceGroup.isEmpty() &&
                    GlobalStateMgr.getCurrentState().getResourceGroupMgr().getResourceGroup(resourceGroup) ==
                            null) {
                throw new SemanticException(PropertyAnalyzer.PROPERTIES_RESOURCE_GROUP
                        + " " + resourceGroup + " does not exist.");
            }
            appliers.add(() -> {
                tableProperty.modifyTableProperties(PropertyAnalyzer.PROPERTIES_RESOURCE_GROUP, resourceGroup);
                tableProperty.setResourceGroup(resourceGroup);
            });
        }
    }

    private void alterAutoRefreshPartitionsLimit(Map<String, String> properties,
                                                 MaterializedView materializedView,
                                                 TableProperty tableProperty,
                                                 List<Runnable> appliers) {
        int autoRefreshPartitionsLimit = PropertyAnalyzer.analyzeAutoRefreshPartitionsLimit(properties, materializedView);
        if (tableProperty.getAutoRefreshPartitionsLimit() != autoRefreshPartitionsLimit) {
            appliers.add(() -> {
                tableProperty.modifyTableProperties(PropertyAnalyzer.PROPERTIES_AUTO_REFRESH_PARTITIONS_LIMIT,
                        String.valueOf(autoRefreshPartitionsLimit));
                tableProperty.setAutoRefreshPartitionsLimit(autoRefreshPartitionsLimit);
            });
        }
    }

    private void alterExcludedTriggerTables(Map<String, String> properties,
                                            MaterializedView materializedView,
                                            TableProperty tableProperty,
                                            List<Runnable> appliers) {
        String excludedTriggerTablesStr = properties.get(PropertyAnalyzer.PROPERTIES_EXCLUDED_TRIGGER_TABLES);
        List<TableName> excludedTriggerTables = PropertyAnalyzer.analyzeExcludedTables(properties,
                PropertyAnalyzer.PROPERTIES_EXCLUDED_TRIGGER_TABLES, materializedView);
        appliers.add(() -> {
            tableProperty.modifyTableProperties(
                    PropertyAnalyzer.PROPERTIES_EXCLUDED_TRIGGER_TABLES, excludedTriggerTablesStr);
            tableProperty.setExcludedTriggerTables(excludedTriggerTables);
        });
    }

    private void alterExcludedRefreshTables(Map<String, String> properties,
                                            MaterializedView materializedView,
                                            TableProperty tableProperty,
                                            List<Runnable> appliers) {
        String excludedRefreshTablesStr = properties.get(PropertyAnalyzer.PROPERTIES_EXCLUDED_REFRESH_TABLES);
        List<TableName> excludedRefreshBaseTables = PropertyAnalyzer.analyzeExcludedTables(properties,
                PropertyAnalyzer.PROPERTIES_EXCLUDED_REFRESH_TABLES, materializedView);
        appliers.add(() -> {
            tableProperty.modifyTableProperties(
                    PropertyAnalyzer.PROPERTIES_EXCLUDED_REFRESH_TABLES, excludedRefreshTablesStr);
            tableProperty.setExcludedRefreshTables(excludedRefreshBaseTables);
        });
    }

    private void alterMvRewriteStalenessSecond(Map<String, String> properties,
                                               MaterializedView materializedView,
                                               TableProperty tableProperty,
                                               List<Runnable> appliers) {
        String rawValue = properties.get(PropertyAnalyzer.PROPERTIES_MV_REWRITE_STALENESS_SECOND);
        int maxMVRewriteStaleness = PropertyAnalyzer.analyzeMVRewriteStaleness(properties);
        appliers.add(() -> {
            tableProperty.modifyTableProperties(
                    PropertyAnalyzer.PROPERTIES_MV_REWRITE_STALENESS_SECOND, rawValue);
            materializedView.setMaxMVRewriteStaleness(maxMVRewriteStaleness);
        });
    }

    private void alterUniqueConstraint(Map<String, String> properties,
                                       MaterializedView materializedView,
                                       List<Runnable> appliers) {
        List<UniqueConstraint> uniqueConstraints = PropertyAnalyzer.analyzeUniqueConstraint(properties, db, materializedView);
        appliers.add(() -> {
            materializedView.setUniqueConstraints(uniqueConstraints);
        });
    }

    private void alterForeignKeyConstraint(Map<String, String> properties,
                                           Map<String, String> propClone,
                                           MaterializedView materializedView,
                                           List<Runnable> appliers) {
        List<ForeignKeyConstraint> foreignKeyConstraints =
                PropertyAnalyzer.analyzeForeignKeyConstraint(properties, db, materializedView);
        // update properties using analyzed foreign key constraints
        // for external table, create time is added into FOREIGN_KEY_CONSTRAINT
        String newProperty = foreignKeyConstraints
                .stream().map(ForeignKeyConstraint::toString).collect(Collectors.joining(";"));
        propClone.put(PropertyAnalyzer.PROPERTIES_FOREIGN_KEY_CONSTRAINT, newProperty);
        appliers.add(() -> {
            materializedView.setForeignKeyConstraints(foreignKeyConstraints);
        });
    }

    private void alterForceExternalTableQueryRewrite(Map<String, String> properties,
                                                     TableProperty tableProperty,
                                                     List<Runnable> appliers) {
        String propertyValue = properties.get(PropertyAnalyzer.PROPERTIES_FORCE_EXTERNAL_TABLE_QUERY_REWRITE);
        TableProperty.QueryRewriteConsistencyMode mode = TableProperty.analyzeExternalTableQueryRewrite(propertyValue);
        properties.remove(PropertyAnalyzer.PROPERTIES_FORCE_EXTERNAL_TABLE_QUERY_REWRITE);
        appliers.add(() -> {
            tableProperty.modifyTableProperties(
                    PropertyAnalyzer.PROPERTIES_FORCE_EXTERNAL_TABLE_QUERY_REWRITE, String.valueOf(mode));
            tableProperty.setForceExternalTableQueryRewrite(mode);
        });
    }

    private void alterQueryRewriteConsistency(Map<String, String> properties,
                                              TableProperty tableProperty,
                                              List<Runnable> appliers) {
        String propertyValue = properties.get(PropertyAnalyzer.PROPERTIES_QUERY_REWRITE_CONSISTENCY);
        TableProperty.QueryRewriteConsistencyMode mode = TableProperty.analyzeQueryRewriteMode(propertyValue);
        properties.remove(PropertyAnalyzer.PROPERTIES_QUERY_REWRITE_CONSISTENCY);
        appliers.add(() -> {
            tableProperty.modifyTableProperties(
                    PropertyAnalyzer.PROPERTIES_QUERY_REWRITE_CONSISTENCY, String.valueOf(mode));
            tableProperty.setQueryRewriteConsistencyMode(mode);
        });
    }

    private void alterEnableQueryRewrite(Map<String, String> properties,
                                         MaterializedView materializedView,
                                         TableProperty tableProperty,
                                         List<Runnable> appliers) {
        String value = properties.get(PropertyAnalyzer.PROPERTY_MV_ENABLE_QUERY_REWRITE);
        TableProperty.MVQueryRewriteSwitch queryRewriteSwitch = TableProperty.analyzeQueryRewriteSwitch(value);
        properties.remove(PropertyAnalyzer.PROPERTY_MV_ENABLE_QUERY_REWRITE);
        appliers.add(() -> {
            tableProperty.modifyTableProperties(
                    PropertyAnalyzer.PROPERTY_MV_ENABLE_QUERY_REWRITE, String.valueOf(queryRewriteSwitch));
            tableProperty.setMvQueryRewriteSwitch(queryRewriteSwitch);
            if (!materializedView.isEnableRewrite()) {
                // invalidate caches for mv rewrite when disable mv rewrite. Eviction walks the cache
                // and contacts nothing, so it can stay in the critical section.
                CachingMvPlanContextBuilder.getInstance().evictMaterializedViewCache(materializedView);
            } else {
                // Caching re-analyzes the define query to build the ast key, which resolves every
                // base table -- deferred past the unlock, see AlterJobExecutor#postUnlockActions.
                postUnlockActions.add(
                        () -> CachingMvPlanContextBuilder.getInstance().cacheMaterializedView(materializedView));
            }
        });
    }

    private void alterTransparentMvRewriteMode(Map<String, String> properties,
                                               TableProperty tableProperty,
                                               List<Runnable> appliers) {
        String value = properties.get(PropertyAnalyzer.PROPERTY_TRANSPARENT_MV_REWRITE_MODE);
        TableProperty.MVTransparentRewriteMode mode = TableProperty.analyzeMVTransparentRewrite(value);
        properties.remove(PropertyAnalyzer.PROPERTY_TRANSPARENT_MV_REWRITE_MODE);
        appliers.add(() -> {
            tableProperty.modifyTableProperties(
                    PropertyAnalyzer.PROPERTY_TRANSPARENT_MV_REWRITE_MODE, String.valueOf(mode));
            tableProperty.setMvTransparentRewriteMode(mode);
        });
    }

    private void alterWarehouse(Map<String, String> properties,
                                MaterializedView materializedView,
                                List<Runnable> appliers) {
        String warehouseName = properties.remove(PropertyAnalyzer.PROPERTIES_WAREHOUSE);
        Warehouse warehouse = GlobalStateMgr.getCurrentState().getWarehouseMgr().getWarehouse(warehouseName);
        appliers.add(() -> {
            // Note: warehouse is stored as warehouseId and output in getMaterializedViewDdlStmt(),
            // so we don't need to add it to TableProperty.properties to avoid duplication.
            materializedView.setWarehouseId(warehouse.getId());
            // Also update the associated task's properties to remove stale warehouse
            updateTaskWarehouseProperty(materializedView);
        });
    }

    /**
     * Update the associated task's properties to remove stale warehouse property.
     * The warehouse will be fetched from MV dynamically during task execution.
     */
    private void updateTaskWarehouseProperty(MaterializedView materializedView) {
        try {
            TaskManager taskManager = GlobalStateMgr.getCurrentState().getTaskManager();
            String taskName = TaskBuilder.getMvTaskName(materializedView.getId());
            Task task = taskManager.getTask(taskName);
            if (task != null) {
                // Remove the warehouse property from task so it will be fetched from MV at runtime.
                // Use removeTaskProperty to ensure thread-safe modification under task lock.
                taskManager.removeTaskProperty(task, PropertyAnalyzer.PROPERTIES_WAREHOUSE);
            }
        } catch (Exception e) {
            LOG.warn("Failed to update task warehouse property for MV {}: {}",
                    materializedView.getName(), e.getMessage());
        }
    }

    private void alterLabelsLocation(Map<String, String> properties,
                                     MaterializedView materializedView,
                                     List<Runnable> appliers) {
        if (materializedView.isCloudNativeMaterializedView()) {
            throw new SemanticException(PropertyAnalyzer.PROPERTIES_LABELS_LOCATION
                    + " is not supported for cloud native materialized view.");
        }
        String location = PropertyAnalyzer.analyzeLocation(properties, true);
        appliers.add(() -> {
            materializedView.getTableProperty()
                    .modifyTableProperties(PropertyAnalyzer.PROPERTIES_LABELS_LOCATION, location);
            materializedView.setLocation(location);
        });
        properties.remove(PropertyAnalyzer.PROPERTIES_LABELS_LOCATION);
    }

    private void alterBFColumns(Map<String, String> properties,
                                MaterializedView materializedView,
                                List<Runnable> appliers) {
        List<Column> baseSchema = materializedView.getColumns();

        // analyze bloom filter columns
        Set<String> bfColumns;
        try {
            bfColumns = PropertyAnalyzer.analyzeBloomFilterColumns(properties, baseSchema,
                    materializedView.getKeysType() == KeysType.PRIMARY_KEYS);
        } catch (AnalysisException e) {
            throw new SemanticException("Failed to analyze bloom filter columns: " + e.getMessage());
        }
        if (bfColumns != null && bfColumns.isEmpty()) {
            bfColumns = null;
        }

        // analyze bloom filter fpp
        double bfFpp;
        try {
            bfFpp = PropertyAnalyzer.analyzeBloomFilterFpp(properties);
        } catch (AnalysisException e) {
            throw new SemanticException("Failed to analyze bloom filter fpp: " + e.getMessage());
        }
        if (bfColumns != null && bfFpp == 0) {
            bfFpp = FeConstants.DEFAULT_BLOOM_FILTER_FPP;
        } else if (bfColumns == null) {
            bfFpp = 0;
        }

        Set<ColumnId> bfColumnIds = null;
        if (bfColumns != null && !bfColumns.isEmpty()) {
            bfColumnIds = Sets.newTreeSet(ColumnId.CASE_INSENSITIVE_ORDER);
            for (String colName : bfColumns) {
                bfColumnIds.add(materializedView.getColumn(colName).getColumnId());
            }
        }
        Set<ColumnId> oldBfColumnIds = materializedView.getBfColumnIds();
        if (bfColumnIds != null && bfColumnIds.equals(oldBfColumnIds) && materializedView.getBfFpp() == bfFpp) {
            // do nothing
        } else {
            final Set<ColumnId> finalBfColumnIds = bfColumnIds;
            final double finalBfFpp = bfFpp;
            appliers.add(() -> {
                materializedView.setBloomFilterInfo(finalBfColumnIds, finalBfFpp);
            });
        }
        properties.remove(PropertyAnalyzer.PROPERTIES_BF_COLUMNS);
    }

    private void alterColocateWith(Map<String, String> properties,
                                   MaterializedView materializedView) {
        // TODO: when support shared-nothing mode, must check PROPERTIES_LABELS_LOCATION
        if (RunMode.isSharedNothingMode()) {
            throw new SemanticException("Modify failed because unsupported properties: " +
                    "colocate_with is not supported for materialized view in shared-nothing cluster.");
        }
        try {
            String colocateGroup = PropertyAnalyzer.analyzeColocate(properties);
            GlobalStateMgr.getCurrentState().getColocateTableIndex()
                    .modifyTableColocate(db, materializedView, colocateGroup, false, null);
        } catch (DdlException e) {
            throw new AlterJobException(e.getMessage(), e);
        }
    }

    private void alterSessionVariables(Map<String, String> properties,
                                       TableProperty tableProperty,
                                       List<Runnable> appliers) {
        // analyze properties
        List<SetListItem> setListItems = Lists.newArrayList();
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            if (!entry.getKey().startsWith(PropertyAnalyzer.PROPERTIES_MATERIALIZED_VIEW_SESSION_PREFIX)) {
                throw new SemanticException("Modify failed because unknown properties: " + properties +
                        ", please add `session.` prefix if you want add session variables for mv(" +
                        "eg, \"session.insert_timeout\"=\"30000000\").");
            }
            String varKey = entry.getKey().substring(PropertyAnalyzer.PROPERTIES_MATERIALIZED_VIEW_SESSION_PREFIX.length());
            SystemVariable variable = new SystemVariable(varKey, new StringLiteral(entry.getValue()));
            try {
                GlobalStateMgr.getCurrentState().getVariableMgr().checkSystemVariableExist(variable);
                PropertyAnalyzer.checkMVSessionVariableApplies(variable);
            } catch (DdlException | AnalysisException e) {
                throw new SemanticException(e.getMessage());
            }
            setListItems.add(variable);
        }
        SetStmtAnalyzer.analyze(new SetStmt(setListItems), null);
        appliers.add(() -> {
            // set properties if there are no exceptions
            for (Map.Entry<String, String> entry : properties.entrySet()) {
                tableProperty.modifyTableProperties(entry.getKey(), entry.getValue());
            }
        });
    }

    /**
     * SET PROPERTIES: the properties as written, cloned before the constraint analyzers consumed their keys; the
     * appliers those analyzers produced; what those analyses were resolved against, null without a constraint; and
     * the ref base tables of a retention condition, null without one.
     */
    private record PreResolvedProperties(Map<String, String> propClone, List<Runnable> appliers,
                                         ConstraintBasis constraintBasis,
                                         MaterializedView.PreResolvedRefBaseTables refBaseTables) {
    }

    /**
     * What a constraint analysis of this MV is resolved against: the names it qualifies the constraint's columns
     * with, and the columns themselves. Each can only change under the MV's write lock -- RENAME, a database rename,
     * ADD/DROP COLUMN -- which resolveBeforeLock does not hold; the analysis is only applied if all are unchanged.
     */
    private record ConstraintBasis(String dbName, String mvName, List<String> columnNames) {
        static ConstraintBasis of(Database db, MaterializedView mv) {
            return new ConstraintBasis(db.getFullName(), mv.getName(),
                    mv.getBaseSchema().stream().map(Column::getName).toList());
        }
    }

    /**
     * ADD/DROP COLUMN: the define-query AST, and the definition it was built from.
     */
    private record PreResolvedDefineQuery(String defineSql, ParseNode ast) {
    }

    /**
     * ACTIVE: the definition the analysis was made from, the status epoch it was made at, and either the analysis
     * with the base tables that the relationship rebuild resolves, or the failure the analysis ended with.
     */
    private record PreResolvedActivate(String defineSql, long statusEpoch,
                                       AlterJobMgr.AlterMaterializedViewStatusContext statusContext,
                                       PreResolvedBaseTables baseTables, RuntimeException failure) {
    }

    // Resolved by resolveBeforeLock, consumed by the clause visitors below. One statement has one clause, so at
    // most one of these is set; null when the clause is of another kind, or needs nothing resolved.
    private PreResolvedProperties preResolvedProperties;
    private Boolean preResolvedHasNonNativeBaseTable;
    private PreResolvedDefineQuery preResolvedDefineQuery;
    private PreResolvedActivate preResolvedActivate;

    /**
     * Everything ALTER MATERIALIZED VIEW used to resolve while holding the MV's write lock.
     *
     * <p>Each of these reaches MetadataMgr, and for a base table or a referenced table in an external
     * catalog that is a connector call: constraint analysis resolves every table the constraint
     * names, the ASYNC-without-interval check resolves every base table, and add/drop column
     * re-analyzes the define query. Resolving here costs nothing extra -- the work happens exactly
     * once either way -- it just happens before the lock rather than under it.
     *
     * <p>Reading the MV unlocked is what visitAlterTableStatement already does for the same
     * analysis; the checks that guard the mutation (db exists, MV state NORMAL) stay under the lock.
     */
    @Override
    protected void resolveBeforeLock(AlterClause alterClause, ConnectContext context) {
        MaterializedView mv = (MaterializedView) table;
        if (alterClause instanceof ModifyTablePropertiesClause) {
            Map<String, String> properties = ((ModifyTablePropertiesClause) alterClause).getProperties();
            // The clone has to be taken before the analyzers run, because they consume the keys they
            // handle -- whatever is left over at the end is treated as session variables -- while the
            // editlog has to carry the properties as written.
            Map<String, String> propClone = Maps.newHashMap(properties);
            List<Runnable> appliers = new ArrayList<>();
            ConstraintBasis constraintBasis = properties.containsKey(PropertyAnalyzer.PROPERTIES_UNIQUE_CONSTRAINT)
                    || properties.containsKey(PropertyAnalyzer.PROPERTIES_FOREIGN_KEY_CONSTRAINT)
                    ? ConstraintBasis.of(db, mv) : null;
            if (properties.containsKey(PropertyAnalyzer.PROPERTIES_UNIQUE_CONSTRAINT)) {
                alterUniqueConstraint(properties, mv, appliers);
            }
            if (properties.containsKey(PropertyAnalyzer.PROPERTIES_FOREIGN_KEY_CONSTRAINT)) {
                alterForeignKeyConstraint(properties, propClone, mv, appliers);
            }
            MaterializedView.PreResolvedRefBaseTables refBaseTables = null;
            if (properties.containsKey(PropertyAnalyzer.PROPERTIES_PARTITION_RETENTION_CONDITION)) {
                // Analyzing the condition re-gets the external ref base table (iceberg / delta lake) from its
                // connector, from several places (partition-expr adjust map, partition selector, the MV's
                // retention analysis). Only the lookups move here; the analysis itself stays under the lock.
                // No "still current" check is owed: the lock never covers external tables.
                refBaseTables = mv.preResolveRefBaseTables();
            }
            preResolvedProperties = new PreResolvedProperties(propClone, appliers, constraintBasis, refBaseTables);
        } else if (alterClause instanceof RefreshSchemeClause) {
            // Mirrors the condition in visitRefreshSchemeClause exactly. Resolving unconditionally
            // would change behaviour rather than just its timing: getTableChecked throws when a base
            // table is gone, so ALTER ... REFRESH MANUAL on an MV with a dropped base table would
            // start failing where it succeeds today.
            RefreshSchemeClause refreshSchemeDesc = (RefreshSchemeClause) alterClause;
            if (refreshSchemeDesc instanceof AsyncRefreshSchemeDesc
                    && ((AsyncRefreshSchemeDesc) refreshSchemeDesc).getIntervalLiteral() == null) {
                preResolvedHasNonNativeBaseTable = mv.getBaseTableInfos().stream().anyMatch(tableInfo ->
                        !MvUtils.getTableChecked(tableInfo).isNativeTableOrMaterializedView());
            }
        } else if (alterClause instanceof AddMVColumnClause || alterClause instanceof DropMVColumnClause) {
            // The definition the AST is built from is captured with it, so the visitor can tell under
            // the lock whether the AST is still current -- see takePreResolvedDefineQueryAst.
            String defineSql = mv.getOriginalViewDefineSql();
            preResolvedDefineQuery = new PreResolvedDefineQuery(defineSql, mv.initDefineQueryParseNode());
        } else if (alterClause instanceof AlterMaterializedViewStatusClause
                && AlterMaterializedViewStatusClause.ACTIVE.equalsIgnoreCase(
                        ((AlterMaterializedViewStatusClause) alterClause).getStatus())
                && !mv.isActive()) {
            // Re-analyzing the definition resolves every base table, and so does the relationship rebuild
            // that follows it under the lock; both are resolved here. A failure is kept, not thrown: the
            // visitor reports it under the lock, after the checks that come first today (MV state, whether
            // the MV is already active), and records on the MV what it has to record -- see
            // takePreResolvedActivate.
            LOG.info("process change materialized view {} status to {}, isReplay: false", mv.getName(),
                    AlterMaterializedViewStatusClause.ACTIVE);
            String defineSql = mv.getOriginalViewDefineSql();
            // Read before the analysis, so that an inactivation landing while it runs is seen under the lock.
            long statusEpoch = mv.getStatusSnapshot().epoch();
            try {
                AlterJobMgr.AlterMaterializedViewStatusContext statusContext = GlobalStateMgr.getCurrentState()
                        .getAlterJobMgr().resolveActivate(mv, "", false);
                preResolvedActivate = new PreResolvedActivate(defineSql, statusEpoch, statusContext,
                        PreResolvedBaseTables.resolveForActivation(statusContext.baseTableInfos()), null);
            } catch (RuntimeException e) {
                preResolvedActivate = new PreResolvedActivate(defineSql, statusEpoch, null, null, e);
            }
        }
    }

    /**
     * The analysis of an ACTIVE transition resolved before the lock, once it is known to still apply.
     *
     * <p>What it depends on that the MV lock covers is the MV's definition: the base tables are derived from
     * it, and the column-compatibility check compares it with the MV's schema, which only changes together
     * with the definition (ADD/DROP COLUMN). If the definition moved, or the MV was still active when the
     * statement resolved and has been inactivated since, the analysis does not describe this MV any more. Nor
     * does it when an inactive MV is inactivated again meanwhile: ALTER VIEW on a view the MV reads, or a schema
     * change of a base table, leaves the MV's own definition as it was, but the base tables resolved from it may
     * not be the ones the MV reads any more. Every inactivation bumps the status epoch, so that is compared too.
     * Redoing it here would put the connector calls back under the lock, so the statement is rejected; for
     * MVActiveChecker that is one failed round, and its next round resolves afresh.
     */
    private PreResolvedActivate takePreResolvedActivate(MaterializedView mv) {
        if (preResolvedActivate == null) {
            throw alteredConcurrently(mv);
        }
        checkDefinitionUnchanged(mv, preResolvedActivate.defineSql());
        if (mv.getStatusSnapshot().epoch() != preResolvedActivate.statusEpoch()) {
            throw alteredConcurrently(mv);
        }
        if (preResolvedActivate.failure() != null) {
            AlterJobMgr.applyActivateFailure(mv, preResolvedActivate.failure());
            throw preResolvedActivate.failure();
        }
        return preResolvedActivate;
    }

    /**
     * The define-query AST resolved before the lock, once it is known to still be current.
     *
     * <p>ADD/DROP COLUMN rewrites the AST in place and serializes it back into the MV's definition, so
     * the AST has to correspond to the definition being replaced. resolveBeforeLock runs before the MV
     * write lock is taken, which means two overlapping statements can both snapshot the definition
     * before either mutates it:
     *
     * <pre>
     *   T1: snapshot(def0) ──lock──► add x ──► write def0+x ──unlock──►
     *   T2: snapshot(def0) ─────────────────────────lock──► add y ──► write def0+y   ← x lost
     * </pre>
     *
     * The physical schema would then hold both columns while the definition names only the second, and
     * refresh and replay would disagree with the schema. The definition is rewritten under the lock, so
     * comparing it here catches exactly that case; rejecting is the right answer for a manual DDL, and
     * keeps the critical section free of the connector call that rebuilding the AST would make.
     */
    private ParseNode takePreResolvedDefineQueryAst(MaterializedView mv) {
        checkDefinitionUnchanged(mv, preResolvedDefineQuery == null ? null : preResolvedDefineQuery.defineSql());
        return preResolvedDefineQuery == null ? null : preResolvedDefineQuery.ast();
    }

    /**
     * Rejects the statement when what resolveBeforeLock resolved no longer describes the MV, because the
     * definition it was resolved from has been replaced since.
     */
    private static void checkDefinitionUnchanged(MaterializedView mv, String resolvedDefineSql) {
        if (!Objects.equals(resolvedDefineSql, mv.getOriginalViewDefineSql())) {
            throw alteredConcurrently(mv);
        }
    }

    private static AlterJobException alteredConcurrently(MaterializedView mv) {
        return new AlterJobException(String.format("Materialized view %s was altered concurrently, "
                + "please retry the statement", mv.getName()));
    }

    @Override
    public Void visitModifyTablePropertiesClause(ModifyTablePropertiesClause modifyTablePropertiesClause,
                                                 ConnectContext context) {
        MaterializedView materializedView = (MaterializedView) table;
        Map<String, String> properties = modifyTablePropertiesClause.getProperties();
        // file_bundling changes how every tablet's metadata is stored, so instead of being applied here it runs
        // as the same asynchronous alter job that ALTER TABLE uses
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_FILE_BUNDLING)) {
            try {
                GlobalStateMgr.getCurrentState().getSchemaChangeHandler()
                        .processLakeTableAlterMeta(modifyTablePropertiesClause, db, materializedView);
            } catch (StarRocksException e) {
                throw new AlterJobException(e.getMessage(), e);
            }
            return null;
        }
        // A constraint analyzed before the lock names the MV and its columns as they were then; applied after a
        // RENAME or a column change that got in between, it would persist names that no longer resolve.
        if (preResolvedProperties != null && preResolvedProperties.constraintBasis() != null
                && !preResolvedProperties.constraintBasis().equals(ConstraintBasis.of(db, materializedView))) {
            throw alteredConcurrently(materializedView);
        }
        // Both come from resolveBeforeLock: the clone was taken before the constraint analyzers
        // consumed their keys, and the appliers they produced are carried over. Constraint appliers
        // therefore run first rather than in property order, which is immaterial -- each applier
        // writes a different property.
        Map<String, String> propClone = preResolvedProperties != null
                ? preResolvedProperties.propClone() : Maps.newHashMap(properties);
        List<Runnable> appliers = preResolvedProperties != null
                ? new ArrayList<>(preResolvedProperties.appliers()) : new ArrayList<>();
        MaterializedView.PreResolvedRefBaseTables refBaseTables =
                preResolvedProperties != null ? preResolvedProperties.refBaseTables() : null;
        TableProperty tableProperty = materializedView.getTableProperty();
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_PARTITION_TTL_NUMBER)) {
            alterPartitionTTLNumber(properties, materializedView, tableProperty, appliers);
        }
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_PARTITION_TTL)) {
            alterPartitionTTL(properties, materializedView, tableProperty, appliers);
        }
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_PARTITION_RETENTION_CONDITION)) {
            try (MaterializedView.PreResolvedRefBaseTables.Scope ignored =
                         refBaseTables != null ? refBaseTables.enter() : null) {
                alterPartitionRetentionCondition(properties, materializedView, tableProperty, appliers, context);
            }
        }
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_TIME_DRIFT_CONSTRAINT)) {
            alterTimeDriftConstraint(properties, materializedView, tableProperty, appliers);
        }
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_PARTITION_REFRESH_NUMBER)) {
            alterPartitionRefreshNumber(properties, tableProperty, appliers);
        }
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_PARTITION_REFRESH_STRATEGY)) {
            alterPartitionRefreshStrategy(properties, tableProperty, appliers);
        }
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_MV_REFRESH_MODE)) {
            alterMVRefreshMode(properties, materializedView, tableProperty, appliers, context);
        }
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_ENABLE_MV_MIRROR_BASE_PARTITION)) {
            alterEnableMvMirrorBasePartition(properties, propClone, materializedView, tableProperty, appliers);
        }
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_RESOURCE_GROUP)) {
            alterResourceGroup(properties, tableProperty, appliers);
        }
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_AUTO_REFRESH_PARTITIONS_LIMIT)) {
            alterAutoRefreshPartitionsLimit(properties, materializedView, tableProperty, appliers);
        }
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_EXCLUDED_TRIGGER_TABLES)) {
            alterExcludedTriggerTables(properties, materializedView, tableProperty, appliers);
        }
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_EXCLUDED_REFRESH_TABLES)) {
            alterExcludedRefreshTables(properties, materializedView, tableProperty, appliers);
        }
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_MV_REWRITE_STALENESS_SECOND)) {
            alterMvRewriteStalenessSecond(properties, materializedView, tableProperty, appliers);
        }
        // The two constraint clauses are analyzed in resolveBeforeLock, above: they resolve the
        // tables the constraint names, which is a connector call for an external one.
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_FORCE_EXTERNAL_TABLE_QUERY_REWRITE)) {
            alterForceExternalTableQueryRewrite(properties, tableProperty, appliers);
        }
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_QUERY_REWRITE_CONSISTENCY)) {
            alterQueryRewriteConsistency(properties, tableProperty, appliers);
        }
        if (properties.containsKey(PropertyAnalyzer.PROPERTY_MV_ENABLE_QUERY_REWRITE)) {
            alterEnableQueryRewrite(properties, materializedView, tableProperty, appliers);
        }
        if (properties.containsKey(PropertyAnalyzer.PROPERTY_TRANSPARENT_MV_REWRITE_MODE)) {
            alterTransparentMvRewriteMode(properties, tableProperty, appliers);
        }
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_WAREHOUSE)) {
            alterWarehouse(properties, materializedView, appliers);
        }
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_LABELS_LOCATION)) {
            alterLabelsLocation(properties, materializedView, appliers);
        }
        if (propClone.containsKey(PropertyAnalyzer.PROPERTIES_BF_COLUMNS)) {
            alterBFColumns(properties, materializedView,  appliers);
        }
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_COLOCATE_WITH)) {
            alterColocateWith(properties, materializedView);
        }
        if (!properties.isEmpty()) {
            alterSessionVariables(properties, tableProperty, appliers);
        }

        if (!appliers.isEmpty()) {
            ModifyTablePropertyOperationLog log = new ModifyTablePropertyOperationLog(
                    materializedView.getDbId(), materializedView.getId(), propClone);
            GlobalStateMgr.getCurrentState().getEditLog().logAlterMaterializedViewProperties(log, wal -> {
                for (Runnable applier : appliers) {
                    applier.run();
                }
            });
            DynamicPartitionUtil.registerOrRemovePartitionTTLTable(materializedView.getDbId(), materializedView);
        }
        LOG.info("alter materialized view properties {}, id: {}", propClone, materializedView.getId());
        return null;
    }

    @Override
    public Void visitAddMVColumnClause(AddMVColumnClause clause, ConnectContext context) {
        MaterializedView mv = (MaterializedView) table;
        String columnName = clause.getColumnName();
        
        // Check if column already exists
        if (mv.getColumn(columnName) != null) {
            throw new SemanticException("Column '%s' already exists in materialized view", columnName);
        }
        List<Table> baseTables = mv.getBaseTables();
        if (baseTables.size() != 1) {
            throw new SemanticException("Add column to materialized view only supports single base table");
        }
        Table baseTable = baseTables.get(0);

        // Validate aggregate expression - it should contain aggregate functions.
        // Analyzed in resolveBeforeLock: initDefineQueryParseNode re-analyzes the define query and
        // so resolves every base table, which is a connector call for an external one.
        ParseNode astParseNode = takePreResolvedDefineQueryAst(mv);
        // check mv's parse node is a simple QueryStatement
        if (astParseNode == null || !(astParseNode instanceof QueryStatement)) {
            throw new SemanticException("Materialized view definition is invalid");
        }
        QueryStatement queryStatement = (QueryStatement) astParseNode;
        if (!(queryStatement.getQueryRelation() instanceof SelectRelation)) {
            throw new SemanticException("Materialized view definition is invalid, only support select statement");
        }
        SelectRelation selectRelation = (SelectRelation) queryStatement.getQueryRelation();

        // Determine the column type from the aggregate expression
        Expr addColumnExpr = clause.getAggregateExpression();
        boolean isAggregateFunction = false;
        if (addColumnExpr instanceof FunctionCallExpr) {
            FunctionCallExpr funcExpr = (FunctionCallExpr) addColumnExpr;
            String funcName = funcExpr.getFunctionName();
            isAggregateFunction = ExprUtils.isAggregateFunction(funcName);
        }
        GroupByClause groupByClause = selectRelation.getGroupByClause();
        if (isAggregateFunction &&
                ((groupByClause != null && groupByClause.isEmpty()) ||
                 (selectRelation.getGroupBy() != null && selectRelation.getGroupBy().isEmpty()))) {
            throw new SemanticException("Add new aggregate function column failed: Materialized view must contain group by " +
                    "columns.");
        }

        List<Expr> newOutputCols = Lists.newArrayList(selectRelation.getOutputExpression());
        // always add it into output column
        newOutputCols.add(addColumnExpr);
        // if the column is not a expr, it can be:
        // - group by column, if the query contains aggregate
        // - output column, if the query contains no aggregate
        if (isAggregateFunction) {
            if (selectRelation.getAggregate() != null) {
                selectRelation.getAggregate().add((FunctionCallExpr) addColumnExpr);
            }
        } else {
            if (selectRelation.getAggregate() != null && !selectRelation.getAggregate().isEmpty()) {
                groupByClause.getGroupingExprs().add(addColumnExpr);
                groupByClause.getOriGroupingExprs().add(addColumnExpr);
                List<Expr> groupByExprs = selectRelation.getGroupBy();
                groupByExprs.add(addColumnExpr);
            }
        }
        selectRelation.setOutputExpr(newOutputCols);
        SelectList selectList = selectRelation.getSelectList();
        List<SelectListItem> selectListItems = selectList.getItems();
        selectListItems.add(new SelectListItem(addColumnExpr, columnName));

        // analyze this ast
        ConnectContext connectContext = context == null ? ConnectContext.buildInner() : context;
        Analyzer.analyze(queryStatement, connectContext);
        MaterializedViewAnalyzer.validateGeoOutputColumn(addColumnExpr.getType(), columnName);

        List<SlotRef> slots = Lists.newArrayList();
        addColumnExpr.collect(SlotRef.class, slots);
        if (slots.size() != 1) {
            throw new SemanticException("Materialized view definition is invalid, " +
                    "the added column expression must be a simple column reference");
        }
        // find the base column from base table
        SlotRef slotRef = slots.get(0);
        String baseColumnName = slotRef.getColumnName();
        if (baseColumnName == null) {
            throw new SemanticException("Materialized view definition is invalid, " +
                    "the added column expression must be a simple column reference");
        }
        Column baseColumn = baseTable.getColumn(baseColumnName);
        if (baseColumn == null) {
            throw new SemanticException("Materialized view definition is invalid, " +
                    "the added column expression must be a simple column reference");
        }
        MaterializedView.AsyncRefreshContext mvAsyncRefreshContext = mv.getRefreshScheme().getAsyncRefreshContext();
        long baseColumnCreatedTime = baseColumn.getCreatedTime();
        Set<String> toRefreshPartitionNames = Sets.newHashSet();
        if (baseColumnCreatedTime == -1) {
            // If the new column's definition requires re-calculating historical data to maintain consistency,
            // FSE will throw an exception.
            if (!mv.isSupportFastSchemaEvolutionInDanger() && !isMvFastSchemaChangeForceMode()) {
                String reason = String.format("Cannot add column " +
                        "'%s' to materialized view '%s' because the base column '%s' created time is unknown and needs " +
                        "to refresh the whole base table.", columnName, mv.getName(), baseColumnName);
                throw new SemanticException(MaterializedViewExceptions.unSupportedReasonForMVFSE(reason));
            }
            // In force mode with clear partition enabled, invalidate all partitions since we don't know
            // which partitions are affected when base column timestamp is unknown.
            if (isMvFastSchemaChangeClearPartition() && baseTable.isNativeTable()) {
                Map<Long, Map<String, MaterializedView.BasePartitionInfo>> olapTableVisiblePartitionMap =
                        mvAsyncRefreshContext.getBaseTableVisibleVersionMap();
                if (olapTableVisiblePartitionMap.containsKey(baseTable.getId())) {
                    Map<String, MaterializedView.BasePartitionInfo> basePartitionInfoMap =
                            olapTableVisiblePartitionMap.get(baseTable.getId());
                    if (basePartitionInfoMap != null) {
                        toRefreshPartitionNames.addAll(basePartitionInfoMap.keySet());
                        LOG.info("Base column '{}' created time is unknown for materialized view {}, " +
                                        "invalidating all {} partitions in force mode",
                                baseColumnName, mv.getName(), toRefreshPartitionNames.size());
                    }
                }
            }
        } else {
            checkMVVisibleVersionAffectedBySchemaChange(mv, baseTable,
                    mvAsyncRefreshContext, columnName, baseColumnCreatedTime, toRefreshPartitionNames);
        }

        // correct new column type
        Type newColumnType = AnalyzerUtils.transformTableColumnType(addColumnExpr.getType(), false);
        AddColumnsClause addColumnsClause = clause.toAddColumnsClause(newColumnType);

        SchemaChangeHandler schemaChangeHandler = GlobalStateMgr.getCurrentState().getSchemaChangeHandler();
        try {
            schemaChangeHandler.process(Lists.newArrayList(addColumnsClause), db, mv);
        } catch (StarRocksException e) {
            throw new AlterJobException("Failed to add column to materialized view: " + e.getMessage(), e);
        }

        try {
            // Clear affected partition entries from the version map when enabled by config,
            // so that MV refresh will recompute data for those partitions.
            if (isMvFastSchemaChangeClearPartition() && !toRefreshPartitionNames.isEmpty()) {
                LOG.info("Clearing affected partition versions for materialized view {} after adding column: {}",
                        mv.getName(), toRefreshPartitionNames);
                Map<String, MaterializedView.BasePartitionInfo> basePartitionInfoMap =
                        mvAsyncRefreshContext.getBaseTableVisibleVersionMap().get(baseTable.getId());
                if (basePartitionInfoMap != null) {
                    for (String partitionName : toRefreshPartitionNames) {
                        basePartitionInfoMap.remove(partitionName);
                    }
                }
            }

            // renew materialized view's defined query
            String newDefinedSql = AST2SQLVisitor.withOptions(FormatOptions.allEnable()
                    .setEnableDigest(false)).visit(astParseNode);
            mv.setViewDefineSql(newDefinedSql);
            mv.setSimpleDefineSql(newDefinedSql);
            mv.setOriginalViewDefineSql(newDefinedSql);
            mv.resetDefinedQueryParseNode();
            // new query output index
            List<Integer> newQueryOutputIndices = Lists.newArrayList(mv.getQueryOutputIndices());
            if (!newQueryOutputIndices.isEmpty()) {
                newQueryOutputIndices.add(newQueryOutputIndices.size());
                mv.setQueryOutputIndices(newQueryOutputIndices);
            }
            // Deferred past the unlock: caching rebuilds the ast key from the define query, which
            // resolves every base table. See AlterJobExecutor#postUnlockActions.
            postUnlockActions.add(() -> CachingMvPlanContextBuilder.getInstance().cacheMaterializedView(mv));

            // to be compatible with old MV schema.
            mv.initUniqueId();

            // write edit log to persist schema change
            AlterMaterializedViewBaseTableInfosLog log = new AlterMaterializedViewBaseTableInfosLog(null, mv,
                            AlterMaterializedViewBaseTableInfosLog.AlterType.ADD_COLUMN);
            GlobalStateMgr.getCurrentState().getEditLog().logAlterMvBaseTableInfos(log);

            LOG.info("Logged schema change for materialized view '{}': added column '{}' with expression '{}'",
                    mv.getName(), columnName, addColumnExpr.toString());
            return null;
        } catch (DmlException e) {
            throw new AlterJobException("Failed to add column to materialized view: " + e.getMessage(), e);
        }
    }

    private void checkMVVisibleVersionAffectedBySchemaChange(MaterializedView mv, Table baseTable,
                                                             MaterializedView.AsyncRefreshContext mvAsyncRefreshContext,
                                                             String columnName,
                                                             long baseColumnCreatedTime,
                                                             Set<String> toRefreshPartitionNames) {
        if (baseTable.isNativeTable()) {
            Map<Long, Map<String, MaterializedView.BasePartitionInfo>> olapTableVisiblePartitionMap =
                    mvAsyncRefreshContext.getBaseTableVisibleVersionMap();
            if (!olapTableVisiblePartitionMap.containsKey(baseTable.getId())) {
                return;
            }
            OlapTable olapBaseTable = (OlapTable) baseTable;
            Map<String, MaterializedView.BasePartitionInfo> basePartitionInfoMap =
                    olapTableVisiblePartitionMap.get(baseTable.getId());
            if (basePartitionInfoMap == null || basePartitionInfoMap.isEmpty()) {
                return;
            }
            for (Map.Entry<String, MaterializedView.BasePartitionInfo> entry : basePartitionInfoMap.entrySet()) {
                Partition partition = olapBaseTable.getPartition(entry.getKey());
                // Skip if partition is null (may have been dropped while MV's version map still contains it)
                if (partition == null) {
                    LOG.warn("Partition {} not found in base table {} for materialized view {}, " +
                                    "it may have been dropped",
                            entry.getKey(), baseTable.getName(), mv.getName());
                    continue;
                }
                // if the partition's visible version time is greater than base column's created time which means
                // the base table has changed after the column is added, so we need to remove this partition info
                // to trigger a full refresh for this partition.
                PhysicalPartition latestPhysicalPartition = partition.getLatestPhysicalPartition();
                if (latestPhysicalPartition != null &&
                        latestPhysicalPartition.getVisibleVersionTime() > baseColumnCreatedTime) {
                    toRefreshPartitionNames.add(entry.getKey());
                }
            }
            // if toRefreshPartitionNames's not empty, throw exception when all partitions are affected
            if (!toRefreshPartitionNames.isEmpty()
                    && !mv.isSupportFastSchemaEvolutionInDanger()
                    && !isMvFastSchemaChangeForceMode()) {
                LOG.warn("After adding column to materialized view {}, to remove partition infos {} " +
                                "to trigger full refresh, base column created time: {}, " +
                                "partition visible version time: {}, to-refresh partitions: {}",
                        mv.getName(), toRefreshPartitionNames, baseColumnCreatedTime,
                        olapTableVisiblePartitionMap.get(baseTable.getId()), toRefreshPartitionNames);
                String reason = String.format("Cannot add column " +
                                "'%s' to materialized view '%s' because partitions in the base table '%s' are affected " +
                                "by this schema change and need to be refreshed: %s.",
                        columnName, mv.getName(), baseTable.getName(), toRefreshPartitionNames);
                throw new SemanticException(MaterializedViewExceptions.unSupportedReasonForMVFSE(reason));
            }
        } else {
            if (!mv.isSupportFastSchemaEvolutionInDanger() && !isMvFastSchemaChangeForceMode()) {
                String reason = String.format("Cannot add column " +
                        "'%s' to materialized view '%s' because the base table '%s' is not an olap table and " +
                        "we cannot determine which partitions are affected by this schema change.",
                        columnName, mv.getName(), baseTable.getName());
                throw new SemanticException(MaterializedViewExceptions.unSupportedReasonForMVFSE(reason));
            }
        }
    }

    private static boolean isMvFastSchemaChangeForceMode() {
        String mode = Config.mv_fast_schema_change_mode;
        return "force".equalsIgnoreCase(mode) || "force_no_clear".equalsIgnoreCase(mode);
    }

    private static boolean isMvFastSchemaChangeClearPartition() {
        // TODO: support clear partition entries in `strict` mode
        String mode = Config.mv_fast_schema_change_mode;
        return "force".equalsIgnoreCase(mode);
    }

    @Override
    public Void visitDropMVColumnClause(DropMVColumnClause clause, ConnectContext context) {
        MaterializedView mv = (MaterializedView) table;
        String columnName = clause.getColumnName();

        if (mv.getColumn(columnName) == null) {
            throw new SemanticException("Column '%s' does not exist in materialized view", columnName);
        }

        // Analyzed in resolveBeforeLock; see visitAddMVColumnClause.
        ParseNode astParseNode = takePreResolvedDefineQueryAst(mv);
        if (astParseNode == null || !(astParseNode instanceof QueryStatement)) {
            throw new SemanticException("Materialized view definition is invalid");
        }
        QueryStatement queryStatement = (QueryStatement) astParseNode;
        if (!(queryStatement.getQueryRelation() instanceof SelectRelation)) {
            throw new SemanticException("Materialized view definition is invalid, only support select statement");
        }
        SelectRelation selectRelation = (SelectRelation) queryStatement.getQueryRelation();
        List<Column> visibleSchema = mv.getFullVisibleSchema();
        int columnIndex = -1;
        for (int i = 0; i < visibleSchema.size(); i++) {
            if (visibleSchema.get(i).getName().equalsIgnoreCase(columnName)) {
                columnIndex = i;
                break;
            }
        }
        if (columnIndex < 0) {
            throw new SemanticException("Column '%s' does not exist in materialized view", columnName);
        }

        List<Expr> outputExpr = selectRelation.getOutputExpression();
        SelectList selectList = selectRelation.getSelectList();
        List<SelectListItem> selectListItems = selectList.getItems();
        if (outputExpr == null || columnIndex >= outputExpr.size() || columnIndex >= selectListItems.size()) {
            throw new SemanticException("Materialized view definition is invalid");
        }
        List<Expr> newOutputExpr = Lists.newArrayList(outputExpr);
        Expr removedExpr = newOutputExpr.remove(columnIndex);
        if (selectRelation.getGroupByClause() != null) {
            GroupByClause groupByClause = selectRelation.getGroupByClause();
            if (groupByClause.getGroupingExprs().stream()
                    .anyMatch(expr -> expr == removedExpr || expr.equals(removedExpr))) {
                throw new SemanticException("Cannot drop column '%s' because it is used in GROUP BY clause", columnName);
            }
            if (groupByClause.getOriGroupingExprs().stream()
                    .anyMatch(expr -> expr == removedExpr || expr.equals(removedExpr))) {
                throw new SemanticException("Cannot drop column '%s' because it is used in GROUP BY clause", columnName);
            }
            if (selectRelation.getGroupBy().stream()
                    .anyMatch(expr -> expr == removedExpr || expr.equals(removedExpr))) {
                throw new SemanticException("Cannot drop column '%s' because it is used in GROUP BY clause", columnName);
            }
        }

        selectRelation.setOutputExpr(newOutputExpr);
        selectListItems.remove(columnIndex);
        // if the removed expr is an aggregate function, remove it from aggregate list
        if (removedExpr instanceof FunctionCallExpr && selectRelation.getAggregate() != null) {
            selectRelation.getAggregate().removeIf(expr -> expr == removedExpr || expr.equals(removedExpr));
        }

        // Validate and adjust query output indices before schema change
        List<Integer> newQueryOutputIndices = Lists.newArrayList(mv.getQueryOutputIndices());
        if (!newQueryOutputIndices.isEmpty()) {
            if (columnIndex < 0 || columnIndex >= newQueryOutputIndices.size()) {
                throw new SemanticException(String.format("Materialized view with ordered output indices %s is invalid: " +
                        "cannot drop column '%s'", columnIndex, columnName));
            }
            // Remove the dropped column index and adjust remaining indices
            newQueryOutputIndices.remove(columnIndex);
            // Decrement all indices greater than the removed column index
            for (int i = 0; i < newQueryOutputIndices.size(); i++) {
                if (newQueryOutputIndices.get(i) > columnIndex) {
                    newQueryOutputIndices.set(i, newQueryOutputIndices.get(i) - 1);
                }
            }
        }

        ConnectContext connectContext = context == null ? ConnectContext.buildInner() : context;
        Analyzer.analyze(queryStatement, connectContext);

        // fast schema evolution
        SchemaChangeHandler schemaChangeHandler = GlobalStateMgr.getCurrentState().getSchemaChangeHandler();
        try {
            schemaChangeHandler.process(Lists.newArrayList(clause.toDropColumnClause()), db, mv);
            mv.lastSchemaUpdateTime.set(System.nanoTime());
        } catch (StarRocksException e) {
            throw new AlterJobException("Failed to drop column from materialized view: " + e.getMessage(), e);
        }

        try {
            String newDefinedSql = AST2SQLVisitor.withOptions(FormatOptions.allEnable()
                    .setEnableDigest(false)).visit(astParseNode);
            mv.setViewDefineSql(newDefinedSql);
            mv.setSimpleDefineSql(newDefinedSql);
            mv.setQueryOutputIndices(newQueryOutputIndices);
            mv.setOriginalViewDefineSql(newDefinedSql);
            mv.resetDefinedQueryParseNode();
            // Deferred past the unlock, as in visitAddMVColumnClause.
            postUnlockActions.add(() -> CachingMvPlanContextBuilder.getInstance().cacheMaterializedView(mv));
            // to be compatible with old MV schema.
            mv.initUniqueId();

            // write edit log to persist schema change
            AlterMaterializedViewBaseTableInfosLog log = new AlterMaterializedViewBaseTableInfosLog(null, mv,
                    AlterMaterializedViewBaseTableInfosLog.AlterType.DROP_COLUMN);
            GlobalStateMgr.getCurrentState().getEditLog().logAlterMvBaseTableInfos(log);

            // inactive related mvs
            inactiveRelatedMaterializedViewsRecursive(mv, Sets.newHashSet(columnName));

            LOG.info("Logged schema change for materialized view '{}': dropped column '{}'",
                    mv.getName(), columnName);
        } catch (DmlException e) {
            throw new AlterJobException("Failed to drop column from materialized view: " + e.getMessage(), e);
        }
        return null;
    }

    @Override
    public Void visitReorderColumnsClause(ReorderColumnsClause clause, ConnectContext context) {
        MaterializedView mv = (MaterializedView) table;
        // The statement was analyzed against the materialized view its name resolved to at the time, and ALTER
        // MATERIALIZED VIEW ... SWAP WITH can have given the name to another one since. The view was looked up by
        // name before the lock and its identity is re-checked under it; analyze again on the view this statement
        // locked, so that every analysis rule holds for the view this rewrites.
        new AlterMVClauseAnalyzerVisitor(mv).visitReorderColumnsClause(clause, context);
        SortKeyResolution sortKey = resolveSortKey(mv, clause.getColumnsByPos());
        List<Integer> sortKeyIdxes = sortKey.sortKeyIdxes();
        List<Integer> sortKeyUniqueIds = sortKey.sortKeyUniqueIds();
        // NOTE: this visitor already runs under the MV table WRITE lock taken by
        // AlterJobExecutor.visitAlterMaterializedViewStatement -- do NOT wrap another AutoCloseableLock/
        // Locker here (a second Locker instance is not reentrant and would self-deadlock).
        ErrorReport.wrapWithRuntimeException(() ->
                GlobalStateMgr.getCurrentState().getSchemaChangeHandler()
                        .submitMvSortKeyRewriteJob(db, mv, sortKeyIdxes, sortKeyUniqueIds));
        return null;
    }

    /**
     * Result of {@link #resolveSortKey}: the resolved sort-key column positions and (possibly empty)
     * unique ids.
     */
    private record SortKeyResolution(List<Integer> sortKeyIdxes, List<Integer> sortKeyUniqueIds) {
    }

    /**
     * Resolve ORDER BY column names to positions (and, if every resolved column carries a stable unique
     * id, their unique ids) in the MV's base schema, in a single pass. Mirrors the column-matching loop
     * and unique-id accumulation in {@code SchemaChangeHandler#processModifySortKeyColumn}; existence/
     * duplicate/keysType checks are already enforced by
     * {@code AlterMVClauseAnalyzerVisitor#visitReorderColumnsClause}. If any resolved column's unique id
     * is not stable, the returned unique ids are empty (the job then derives the sort key from
     * {@code sortKeyIdxes} alone).
     */
    private static SortKeyResolution resolveSortKey(MaterializedView mv, List<String> orderBy) {
        List<Column> baseSchema = mv.getSchemaByIndexMetaId(mv.getBaseIndexMetaId());
        List<Integer> sortKeyIdxes = Lists.newArrayList();
        List<Integer> sortKeyUniqueIds = Lists.newArrayList();
        boolean useSortKeyUniqueId = true;
        for (String colName : orderBy) {
            int sortKeyIdx = -1;
            for (int i = 0; i < baseSchema.size(); i++) {
                if (baseSchema.get(i).getName().equalsIgnoreCase(colName)) {
                    sortKeyIdx = i;
                    break;
                }
            }
            if (sortKeyIdx < 0) {
                throw new SemanticException("ORDER BY column '" + colName + "' does not exist "
                        + "in materialized view '" + mv.getName() + "'");
            }
            sortKeyIdxes.add(sortKeyIdx);
            int uniqueId = baseSchema.get(sortKeyIdx).getUniqueId();
            if (useSortKeyUniqueId && uniqueId > Column.COLUMN_UNIQUE_ID_INIT_VALUE) {
                sortKeyUniqueIds.add(uniqueId);
            } else {
                useSortKeyUniqueId = false;
                sortKeyUniqueIds.clear();
            }
        }
        return new SortKeyResolution(sortKeyIdxes, sortKeyUniqueIds);
    }

    @Override
    public Void visitRefreshSchemeClause(RefreshSchemeClause refreshSchemeDesc, ConnectContext context) {
        try {
            MaterializedView materializedView = (MaterializedView) table;
            String dbName = db.getFullName();

            MaterializedViewRefreshType newRefreshType = MaterializedViewRefreshType.getType(refreshSchemeDesc);
            MaterializedViewRefreshType oldRefreshType = materializedView.getRefreshScheme().getType();

            TaskManager taskManager = GlobalStateMgr.getCurrentState().getTaskManager();
            Task currentTask = taskManager.getTask(TaskBuilder.getMvTaskName(materializedView.getId()));
            Task task;
            if (currentTask == null) {
                task = TaskBuilder.buildMvTask(materializedView, dbName);
                TaskBuilder.updateTaskInfo(task, refreshSchemeDesc, materializedView);
                taskManager.createTask(task);
            } else {
                Task changedTask = TaskBuilder.rebuildMvTask(materializedView, dbName, currentTask.getProperties(),
                        currentTask);
                TaskBuilder.updateTaskInfo(changedTask, refreshSchemeDesc, materializedView);
                taskManager.alterTask(currentTask, changedTask);
                task = currentTask;
            }

            // for event triggered type, run task
            if (task.getType() == Constants.TaskType.EVENT_TRIGGERED) {
                taskManager.executeTask(task.getName(), ExecuteOption.makeMergeRedundantOption());
            }

            Locker locker = new Locker();
            if (!locker.lockTableAndCheckDbExist(db, materializedView.getId(), LockType.WRITE)) {
                throw new DmlException("update meta failed. database:" + db.getFullName() + " not exist");
            }
            try {
                // check
                Table mv = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), materializedView.getId());
                if (mv == null) {
                    throw new DmlException(
                            "update meta failed. materialized view:" + materializedView.getName() + " not exist");
                }
                MaterializedView.MvRefreshScheme copiedScheme = materializedView.getRefreshScheme().copy(); // copy on write
                copiedScheme.setType(newRefreshType);
                if (refreshSchemeDesc instanceof AsyncRefreshSchemeDesc) {
                    AsyncRefreshSchemeDesc asyncRefreshSchemeDesc = (AsyncRefreshSchemeDesc) refreshSchemeDesc;
                    IntervalLiteral intervalLiteral = asyncRefreshSchemeDesc.getIntervalLiteral();
                    // Resolved in resolveBeforeLock: getTableChecked goes to the connector for
                    // an external base table, and this runs under the MV's write lock.
                    if (intervalLiteral == null && Boolean.TRUE.equals(preResolvedHasNonNativeBaseTable)) {
                        throw new DdlException("Materialized view which type is ASYNC need to specify refresh interval for " +
                                "external table");
                    }
                    // Only the schedule changes: the version maps and the incremental baseline still describe the
                    // MV's data, and dropping them would make the next refresh recompute every partition.
                    final MaterializedView.AsyncRefreshContext asyncRefreshContext = copiedScheme.getAsyncRefreshContext();
                    asyncRefreshContext.setStartTime(Utils.getLongFromDateTime(asyncRefreshSchemeDesc.getStartTime()));
                    asyncRefreshContext.setDefineStartTime(asyncRefreshSchemeDesc.isDefineStartTime());
                    if (intervalLiteral != null) {
                        asyncRefreshContext.setStep(((IntLiteral) intervalLiteral.getValue()).getLongValue());
                        asyncRefreshContext.setTimeUnit(intervalLiteral.getUnitIdentifier().getDescription());
                    } else {
                        asyncRefreshContext.setStep(0);
                        asyncRefreshContext.setTimeUnit(null);
                    }
                }

                final ChangeMaterializedViewRefreshSchemeLog log =
                        new ChangeMaterializedViewRefreshSchemeLog(materializedView, copiedScheme);
                GlobalStateMgr.getCurrentState().getEditLog().logMvChangeRefreshScheme(log,
                        wal -> materializedView.setRefreshScheme(copiedScheme));
            } finally {
                locker.unLockTableWithIntensiveDbLock(db.getId(), materializedView.getId(), LockType.WRITE);
            }
            LOG.info("change materialized view refresh type {} to {}, id: {}", oldRefreshType,
                    newRefreshType, materializedView.getId());
            return null;
        } catch (DdlException e) {
            throw new AlterJobException(e.getMessage(), e);
        }
    }

    @Override
    public Void visitAlterMaterializedViewStatusClause(AlterMaterializedViewStatusClause clause, ConnectContext context) {
        String status = clause.getStatus();
        MaterializedView materializedView = (MaterializedView) table;
        String dbName = db.getFullName();

        try {
            if (AlterMaterializedViewStatusClause.ACTIVE.equalsIgnoreCase(status)) {
                // check if the materialized view can be activated without rebuilding relationships.
                if (materializedView.isActive()) {
                    return null;
                }

                AlterJobMgr alterJobMgr = GlobalStateMgr.getCurrentState().getAlterJobMgr();
                // Analyzed in resolveBeforeLock.
                PreResolvedActivate activate = takePreResolvedActivate(materializedView);
                AlterJobMgr.AlterMaterializedViewStatusContext statusContext = activate.statusContext();
                // Rebuild the relationship BEFORE journaling, and journal only once the MV is really
                // active. fixRelationship() swallows its own failure and just leaves the MV inactive, and
                // checkIsActiveOnLoadBlocking() reports a clean negative verdict without throwing at all,
                // so isActive() is the only criterion covering both. Journaling first would record an
                // activation that never happened -- the entry is durable and nothing revokes it, so a
                // permanently broken MV grew one bogus entry per MVActiveChecker round, without bound.
                // Captured before the rebuild so a failed journal write can restore exactly the state the
                // statement started from.
                String inactiveReasonBeforeActivate = materializedView.getInactiveReason();
                // The rebuild resolves every base table again, several times each; the external ones are
                // answered from what resolveBeforeLock resolved. It runs synchronously on this thread, inside
                // the scope.
                try (PreResolvedBaseTables.Scope ignored = activate.baseTables().enter()) {
                    alterJobMgr.rebuildRelationshipForActivate(materializedView, statusContext);
                }
                if (!materializedView.isActive()) {
                    throw new AlterJobException(String.format("Can not active materialized view [%s]: %s",
                            materializedView.getName(), materializedView.getInactiveReason()));
                }
                AlterMaterializedViewStatusLog log = new AlterMaterializedViewStatusLog(materializedView.getDbId(),
                        materializedView.getId(), status, "");
                // Journal the base tables the activation settled on, so replay can adopt them instead of
                // re-analyzing the define query under the MV lock, see replayAlterMaterializedViewStatus.
                log.setBaseTableInfos(Lists.newArrayList(statusContext.baseTableInfos()));
                try {
                    GlobalStateMgr.getCurrentState().getEditLog().logAlterMvStatus(log, wal ->
                            alterJobMgr.resumeTaskForActivate(statusContext, false));
                } catch (Throwable t) {
                    // The rebuild already ran setActive(), which republishes the MV to the query-rewrite
                    // cache. A journal write that never commits means the activation did not happen, so
                    // undo it: otherwise this leader would keep rewriting queries with an MV that is
                    // active in memory only, and whose refresh task was never resumed either -- so it
                    // would never be refreshed again. setInactiveAndReason evicts the rewrite cache.
                    materializedView.setInactiveAndReason(inactiveReasonBeforeActivate);
                    throw t;
                }
                // The rebuild relinked the base tables holding this MV's lock only. A DROP of a base table in
                // another database is not excluded by it, and if it ran before the link it found nothing to
                // inactivate: recheck once the lock is released, base table lock first, and journal the
                // inactivation the drop missed.
                long activatedAtEpoch = materializedView.getStatusSnapshot().epoch();
                postUnlockActions.add(() -> materializedView.inactivateIfBaseTableDroppedMeanwhile(activatedAtEpoch));
                // for manual refresh type, do not refresh
                if (materializedView.getRefreshScheme().getType() != MaterializedViewRefreshType.MANUAL) {
                    GlobalStateMgr.getCurrentState().getLocalMetastore()
                            .refreshMaterializedView(dbName, materializedView.getName(), false, null,
                                    Constants.TaskRunPriority.NORMAL.value(), true, false);
                }
            } else if (AlterMaterializedViewStatusClause.INACTIVE.equalsIgnoreCase(status)) {
                if (!materializedView.isActive()) {
                    return null;
                }
                LOG.warn("Setting the materialized view {}({}) to inactive because " +
                                "user use alter materialized view set status to inactive",
                        materializedView.getName(), materializedView.getId());
                Set<MvId> visited = Sets.newHashSet();
                // not clear version map for user manual inactive by default since mv's refreshed data has not been
                // broken from the current base tables.
                // this method will write edit log in it.
                doInactiveMaterializedViewRecursive(materializedView, MANUAL_INACTIVE_MV_REASON, false, visited, false);
            } else {
                throw new AlterJobException("Unsupported modification materialized view status:" + status);
            }
            return null;
        } catch (DdlException | MetaNotFoundException e) {
            throw new AlterJobException(e.getMessage(), e);
        }
    }

    private void updateTaskDefinition(MaterializedView materializedView) {
        Task currentTask = GlobalStateMgr.getCurrentState().getTaskManager().getTask(
                TaskBuilder.getMvTaskName(materializedView.getId()));
        if (currentTask != null) {
            currentTask.setDefinition(materializedView.getTaskDefinition());
        }
    }

    /**
     * Inactivates {@code mv} and the MVs above it. When {@code quiet}, a failure to inactivate {@code mv} is logged and
     * the MVs above it are inactivated all the same; the MVs above are always inactivated quietly, see
     * {@link #inactiveMaterializedViewRecursiveQuietly}.
     */
    private static void doInactiveMaterializedViewRecursive(MaterializedView mv, String reason,
                                                            boolean isClearVersionMap,
                                                            Set<MvId> visited, boolean quiet) {
        // Only check this in leader and not replay to avoid duplicate inactive
        if (mv == null || !GlobalStateMgr.getCurrentState().isLeader()) {
            return;
        }
        if (visited.contains(mv.getMvId())) {
            return;
        }
        // inactive this mv first
        try {
            doInactiveMaterializedViewOnly(mv, reason, isClearVersionMap);
        } catch (Exception e) {
            if (!quiet) {
                throw e;
            }
            LOG.error("Failed to inactivate materialized view {}/{} because {}, it may keep serving stale results "
                    + "until it is refreshed with FORCE", mv.getName(), mv.getId(), reason, e);
        }
        // add it into visited
        visited.add(mv.getMvId());

        // reset inactive reason
        reason = MaterializedViewExceptions.inactiveReasonForBaseTableInActive(mv.getName());
        // recursive inactive
        for (MvId mvId : mv.getRelatedMaterializedViews()) {
            if (visited.contains(mvId)) {
                continue;
            }
            Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(mvId.getDbId());
            if (db == null) {
                LOG.warn("Table {} inactive MaterializedView, viewId {} ,db {} not found",
                        mv.getName(), mvId.getId(), mvId.getDbId());
                continue;
            }
            MaterializedView relatedMV = (MaterializedView) db.getTable(mvId.getId());
            if (relatedMV == null) {
                LOG.info("Ignore materialized view {} does not exists", mvId);
                continue;
            }
            // do inactive this mvs
            inactiveMaterializedViewRecursiveQuietly(relatedMV, reason, isClearVersionMap, visited);
        }
    }

    /**
     * {@link #doInactiveMaterializedViewRecursive} for an MV inactivated because something it reads changed. The
     * change is journaled already, so a failure on one MV must neither keep the others, the MVs above it included,
     * from being inactivated, nor fail the caller, which may be the applier of that change's journal entry: it is
     * logged and skipped.
     */
    private static void inactiveMaterializedViewRecursiveQuietly(MaterializedView mv, String reason,
                                                                 boolean isClearVersionMap, Set<MvId> visited) {
        try {
            doInactiveMaterializedViewRecursive(mv, reason, isClearVersionMap, visited, true);
        } catch (Exception e) {
            // Only the walk itself can get here, such as a lookup of the MVs above.
            LOG.error("Failed to inactivate the materialized views above {}/{} because {}", mv.getName(), mv.getId(),
                    reason, e);
        }
    }

    /**
     * 1. This method will clear all visible version map of the MV since for all schema changes, the MV should be
     * refreshed.
     * 2. User's inactive-mv command should not call this which will reserve the visible version map.
     * @param mv target mv to inactive
     * @param reason inactive reason
     * @param isClearVersionMap whether to clear version map, if true the following mv refresh will refresh the whole data.
     */
    private static void doInactiveMaterializedViewOnly(MaterializedView mv, String reason,
                                                       boolean isClearVersionMap) {
        // Only check this in leader and not replay to avoid duplicate inactive
        if (mv == null || !GlobalStateMgr.getCurrentState().isLeader()) {
            return;
        }
        LOG.warn("Inactive MV {}/{} because {}", mv.getName(), mv.getId(), reason);
        // inactive mv by reason; an already inactive mv is journaled too when its version map has to be cleared
        if (mv.isActive() || isClearVersionMap) {
            // log edit log
            String status = AlterMaterializedViewStatusClause.INACTIVE;
            AlterJobMgr alterJobMgr = GlobalStateMgr.getCurrentState().getAlterJobMgr();
            // Only an active MV has a refresh to kill and a task to pause; an inactive one is journaled just for the
            // clear below, without the task run lock that preparing the transition takes (and may fail to take).
            AlterJobMgr.AlterMaterializedViewStatusContext statusContext = mv.isActive()
                    ? alterJobMgr.prepareAlterMaterializedViewStatus(mv, status, reason, false)
                    : new AlterJobMgr.AlterMaterializedViewStatusContext(status, reason, null, null);
            AlterMaterializedViewStatusLog log = new AlterMaterializedViewStatusLog(mv.getDbId(),
                    mv.getId(), status, reason);
            // The clear of the version map, which makes the next refresh recompute everything, travels with the
            // status so that a replay clears it too. The reset epoch is bumped before the journal write and again
            // once the clear is done, so that it is odd while the reset is in flight: see
            // MaterializedView#resetVisibleVersionMap.
            log.setClearVersionMap(isClearVersionMap);
            if (isClearVersionMap) {
                mv.markVersionMapReset();
            }
            try {
                GlobalStateMgr.getCurrentState().getEditLog().logAlterMvStatus(log, wal -> {
                    alterJobMgr.applyAlterMaterializedViewStatus(mv, statusContext, false);
                    if (isClearVersionMap) {
                        mv.getRefreshScheme().clearVersionState();
                    }
                });
            } finally {
                if (isClearVersionMap) {
                    mv.markVersionMapReset();
                }
            }
        } else {
            mv.setInactiveAndReason(reason);
        }
    }

    /**
     * Inactive related materialized views because of base table/view is changed or dropped in the leader background.
     * </p>
     * NOTE: This method will clear the related mvs' version map by default since the base table
     *  has broken from mv existed refreshed data.
     */
    public static void inactiveRelatedMaterializedViewsRecursive(Table olapTable, String reason) {
        if (olapTable == null) {
            return;
        }
        if (!Config.enable_mv_automatic_inactive_by_base_table_changes) {
            LOG.warn("Skip to inactive related materialized views because of automatic inactive is disabled, " +
                    "table:{}, reason:{}", olapTable.getName(), reason);
            return;
        }
        doInactiveRelatedMaterializedViewsRecursive(olapTable, reason);
    }

    /**
     * {@link #inactiveRelatedMaterializedViewsRecursive} for a rename or swap of {@code table}, regardless of
     * enable_mv_automatic_inactive_by_base_table_changes: the views track it by id but read it by name, and only
     * activation rebinds them to the table that has the name.
     */
    public static void inactiveRelatedMaterializedViewsForRename(Table table, String reason) {
        if (table == null) {
            return;
        }
        doInactiveRelatedMaterializedViewsRecursive(table, reason);
    }

    private static void doInactiveRelatedMaterializedViewsRecursive(Table olapTable, String reason) {
        // Only check this in leader to avoid duplicate inactive
        if (!GlobalStateMgr.getCurrentState().isLeader()) {
            LOG.warn("Skip to inactive related materialized views because of base table/view {} is " +
                            "changed or dropped in the leader backgroud,  reason:{}", olapTable.getName(), reason);
            return;
        }
        Set<MvId> inactiveMVIds = Sets.newHashSet();
        for (MvId mvId : olapTable.getRelatedMaterializedViews()) {
            MaterializedView mv = GlobalStateMgr.getCurrentState().getLocalMetastore().getMaterializedView(mvId);
            if (mv == null) {
                LOG.info("Ignore materialized view {} does not exists", mvId);
                continue;
            }
            inactiveMaterializedViewRecursiveQuietly(mv, reason, true, inactiveMVIds);
        }
    }

    /**
     * Inactive related mvs after modified columns have been done. Only inactive mvs after
     * modified columns have done because the modified process may be failed and in this situation
     * should not inactive mvs then.
     * </p>
     * NOTE: This method will clear the related mvs' version map by default since the base table
     *  has broken from mv existed refreshed data.
     */
    public static void inactiveRelatedMaterializedViewsRecursive(OlapTable olapTable, Set<String> modifiedColumns) {
        if (modifiedColumns == null || modifiedColumns.isEmpty()) {
            return;
        }
        if (!Config.enable_mv_automatic_inactive_by_base_table_changes) {
            LOG.warn("Skip to inactive related materialized views because of automatic inactive is disabled, " +
                    "table:{}, modifiedColumns:{}", olapTable.getName(), modifiedColumns);
            return;
        }
        // Only check this in leader and not replay to avoid duplicate inactive
        if (!GlobalStateMgr.getCurrentState().isLeader()) {
            return;
        }
        Set<MvId> visited = Sets.newHashSet();
        // inactive related asynchronous mvs
        for (MvId mvId : olapTable.getRelatedMaterializedViews()) {
            if (visited.contains(mvId)) {
                continue;
            }
            MaterializedView mv = GlobalStateMgr.getCurrentState().getLocalMetastore().getMaterializedView(mvId);
            if (mv == null) {
                LOG.warn("Ignore materialized view {} does not exists", mvId);
                continue;

            }
            // TODO: support more types for base table's schema change.
            String reason = MaterializedViewExceptions.inactiveReasonForColumnChanged(modifiedColumns);
            try {
                List<MvPlanContext> mvPlanContexts = MvPlanContextBuilder.getPlanContext(mv, true);
                for (MvPlanContext mvPlanContext : mvPlanContexts) {
                    if (mvPlanContext != null) {
                        OptExpression mvPlan = mvPlanContext.getLogicalPlan();
                        Set<ColumnRefOperator> usedColRefs = MvUtils.collectScanColumn(mvPlan, scan -> {
                            if (scan == null) {
                                return false;
                            }
                            Table table = scan.getTable();
                            return table.getId() == olapTable.getId();
                        });
                        Set<String> usedColNames = usedColRefs.stream()
                                .map(x -> x.getName())
                                .collect(Collectors.toCollection(() -> new TreeSet<>(String.CASE_INSENSITIVE_ORDER)));
                        if (modifiedColumns.stream().anyMatch(usedColNames::contains)) {
                            inactiveMaterializedViewRecursiveQuietly(mv, reason, true, visited);
                        }
                    }
                }
            } catch (SemanticException e) {
                LOG.warn("Get related materialized view {} failed:", mv.getName(), e);
                LOG.warn("Setting the materialized view {}({}) to invalid because " +
                                "the columns  of the table {} was modified.", mv.getName(), mv.getId(),
                        olapTable.getName());
                inactiveMaterializedViewRecursiveQuietly(mv, reason, true, visited);
            } catch (Exception e) {
                LOG.warn("Get related materialized view {} failed:", mv.getName(), e);
                // basic check: may lose some situations
                if (mv.getColumns().stream().anyMatch(x -> modifiedColumns.contains(x.getName()))) {
                    inactiveMaterializedViewRecursiveQuietly(mv, reason, true, visited);
                }
            }
        }
    }

    /**
     * Check related synchronous materialized views before modified columns, throw exceptions
     * if modified columns affect the related rollup/synchronous mvs.
     */
    public static void checkModifiedColumWithMaterializedViews(OlapTable olapTable,
                                                               Set<String> modifiedColumns) throws DdlException {
        checkColumnsWithMaterializedViews(olapTable, modifiedColumns, false);
    }

    /** Reject renaming {@code colName} to {@code newColName} when it would change what a synchronous MV reads. */
    public static void checkRenamedColumnWithMaterializedViews(OlapTable olapTable, String colName,
                                                              String newColName) throws DdlException {
        Set<String> renamedColumns = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
        renamedColumns.add(colName);
        checkColumnsWithMaterializedViews(olapTable, renamedColumns, true);
        List<Column> sources = olapTable.getBaseSchema().stream().map(column -> {
            if (!column.getName().equalsIgnoreCase(colName)) {
                return column;
            }
            Column renamed = new Column(column);
            renamed.setName(newColName);
            return renamed;
        }).collect(Collectors.toList());
        checkMaterializedViewDefinitionsWithSchema(olapTable, Map.of(olapTable.getBaseIndexMetaId(), sources),
                "rename column");
    }

    /**
     * Rejects a schema change, before any catalog or journal update, when it would change what a synchronous
     * materialized view of the table computes: every one is resolved against the proposed base and MV schemas and
     * compared with its current definition.
     */
    public static void checkMaterializedViewDefinitionsWithSchema(OlapTable table,
            Map<Long, ? extends List<Column>> schemas, String operation) throws DdlException {
        List<Column> sources = schemas.get(table.getBaseIndexMetaId());
        if (sources == null) {
            sources = table.getBaseSchema();
        }
        for (MaterializedIndexMeta meta : table.getIndexMetaIdToMeta().values()) {
            if (meta.getIndexMetaId() == table.getBaseIndexMetaId() || !meta.isSyncMaterializedView()) {
                continue;
            }
            List<Column> schema = schemas.get(meta.getIndexMetaId());
            checkSyncMvDefinitionWithSchema(table, meta, sources, schema == null ? meta.getSchema() : schema,
                    operation);
        }
    }

    private static void checkSyncMvDefinitionWithSchema(OlapTable table, MaterializedIndexMeta meta,
                                                        List<Column> sources, List<Column> schema, String operation)
            throws DdlException {
        String mvName = Column.removeNamePrefix(table.getIndexNameByMetaId(meta.getIndexMetaId()));
        MaterializedIndexMeta.SyncMvStatus status = meta.getSyncMvStatus();
        // Without a current definition there are no bindings to compare the proposed ones with.
        if (status == null || status.state() == MaterializedIndexMeta.SyncMvState.UNRESOLVABLE) {
            throw new DdlException(String.format("Can not %s: synchronous materialized view %s on table %s is not "
                    + "available. Drop the materialized view first.", operation, mvName, table.getName()));
        }
        // A definition-changed view already differs from its record or hides a column, so the comparisons below
        // would reject any schema change and name the wrong cause.
        if (status.state() == MaterializedIndexMeta.SyncMvState.DEFINITION_CHANGED) {
            throw new DdlException(String.format("Can not %s: synchronous materialized view %s on table %s no longer "
                    + "matches its definition (%s). Drop and re-create the materialized view before altering the "
                    + "table.", operation, mvName, table.getName(), status.reason()));
        }
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(meta.getDbId());
        SyncMvResolution resolution = CreateSyncMVStmtAnalyzer.resolve(meta.getDefineStmt(), meta.getViewDefineSql(),
                meta.getSyncMvRecord(), sources, schema, db == null ? null : db.getFullName());
        SyncMvResolution.Mapping mapping = resolution.isResolvable() ? resolution.mapTo(schema, sources) : null;
        if (mapping == null || !mapping.getMissingColumns().isEmpty()) {
            LOG.warn("Synchronous materialized view {} on table {} would no longer analyze after {}: {}", mvName,
                    table.getName(), operation, mapping == null ? LogUtil.desensitizeText(resolution.getError())
                            : "no definition for columns " + mapping.getMissingColumns());
            throw new DdlException(String.format("Can not %s: synchronous materialized view %s on table %s would no "
                    + "longer analyze. Drop the materialized view first.", operation, mvName, table.getName()));
        }

        // A proposed column changed by the schema change carries the shadow prefix; match and name columns without it.
        Map<String, Column> currentColumns = columnsByBaseName(meta.getSchema());
        Map<String, Column> sourceColumns = columnsByBaseName(sources);
        for (Column column : schema) {
            String name = Column.removeNamePrefix(column.getName());
            Column current = currentColumns.get(name);
            Column source = sourceColumns.get(name);
            boolean derived = (current != null && current.getDefineExpr() != null)
                    || mapping.getHiddenColumns().contains(column.getName());
            if (derived && source != null) {
                throw new DdlException(String.format("Can not %s: column %s would hide column %s of synchronous "
                                + "materialized view %s. Drop the materialized view first.", operation,
                        Column.removeNamePrefix(source.getName()), name, mvName));
            }
        }

        SyncMvDefinitionRecord record = meta.getSyncMvRecord();
        Map<String, MVColumnItem> items = Maps.newTreeMap(String.CASE_INSENSITIVE_ORDER);
        resolution.getItems().forEach(item -> items.put(item.getName(), item));
        for (Column column : schema) {
            Expr proposed = mapping.getExprs().get(column.getName());
            if (proposed == null) {
                continue;
            }
            String name = Column.removeNamePrefix(column.getName());
            Column current = currentColumns.get(name);
            Expr currentExpr = current == null ? null : current.getDefineExpr();
            String recorded = record != null ? record.getResultType(name)
                    : currentExpr == null ? null : SyncMvDefinitionRecord.recordedType(currentExpr.getType());
            String proposedType = SyncMvDefinitionRecord.recordedType(proposed.getType());
            if (recorded != null && !recorded.equals(proposedType)) {
                throw new DdlException(String.format("Can not %s: it changes the type of column %s of synchronous "
                                + "materialized view %s from %s to %s. Drop the materialized view first.", operation,
                        name, mvName, recorded, proposedType));
            }
            // The load writes the computed value into the stored column as it is.
            MVColumnItem item = items.get(name);
            if (item != null && item.getAggregationType() == null) {
                String stored = SyncMvDefinitionRecord.recordedType(column.getType());
                String computed = SyncMvDefinitionRecord.recordedType(item.getType());
                if (!stored.equals(computed)) {
                    throw new DdlException(String.format("Can not %s: column %s of synchronous materialized view %s "
                                    + "would store %s values as %s. Drop the materialized view first.", operation,
                            name, mvName, computed, stored));
                }
                if (!column.isAllowNull() && proposed.isNullable() && (currentExpr == null
                        || !currentExpr.isNullable())) {
                    throw new DdlException(String.format("Can not %s: column %s of synchronous materialized view %s "
                            + "is NOT NULL, but its expression could then be NULL. Drop the materialized view first.",
                            operation, name, mvName));
                }
            }
            if (!referencedColumns(currentExpr).equals(referencedColumns(proposed))) {
                throw changesReadColumns(operation, name, mvName);
            }
        }
        if (!referencedColumns(meta.getWhereClause()).equals(referencedColumns(resolution.getWhereClause()))) {
            throw changesReadColumns(operation, "WHERE", mvName);
        }
        // For example a view without a definition record whose column type the schema change itself changes.
        if (resolution.getDefinitionChange() != null) {
            throw new DdlException(String.format("Can not %s: synchronous materialized view %s on table %s would no "
                            + "longer match its definition (%s). Drop the materialized view first.", operation, mvName,
                    table.getName(), resolution.getDefinitionChange()));
        }
    }

    // Columns keyed case-insensitively by their name without the shadow prefix.
    private static Map<String, Column> columnsByBaseName(List<Column> columns) {
        Map<String, Column> byName = Maps.newTreeMap(String.CASE_INSENSITIVE_ORDER);
        columns.forEach(column -> byName.put(Column.removeNamePrefix(column.getName()), column));
        return byName;
    }

    private static DdlException changesReadColumns(String operation, String reader, String mvName) {
        return new DdlException(String.format("Can not %s: it changes the columns that %s of synchronous materialized "
                + "view %s reads. Drop the materialized view first.", operation, reader, mvName));
    }

    // The names of the source columns an analyzed definition expression reads, and, for each positional subscript in
    // turn, the struct field it reads: dropping or adding a field can move another one of the same type to a position.
    private static Set<String> referencedColumns(@Nullable Expr expr) {
        Set<String> names = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
        if (expr != null) {
            List<SlotRef> slots = new ArrayList<>();
            expr.collect(SlotRef.class, slots);
            slots.forEach(slot -> names.add(slot.getColumnName()));
            List<CollectionElementExpr> subscripts = new ArrayList<>();
            expr.<Expr, CollectionElementExpr>collectAll(e -> e instanceof CollectionElementExpr, subscripts);
            for (int i = 0; i < subscripts.size(); i++) {
                CollectionElementExpr subscript = subscripts.get(i);
                if (subscript.getChild(0).getType() instanceof StructType struct
                        && subscript.getChild(1) instanceof IntLiteral position) {
                    List<StructField> fields = struct.getFields();
                    long index = position.getValue();
                    StructField field = fields.get((int) (index > 0 ? index - 1 : fields.size() + index));
                    names.add("subscript " + i + ": " + ExprToSql.toSqlWithoutTbl(subscript.getChild(0)) + "."
                            + field.getName());
                }
            }
        }
        return names;
    }

    private static void checkColumnsWithMaterializedViews(OlapTable olapTable, Set<String> modifiedColumns,
                                                          boolean isRename) throws DdlException {
        if (modifiedColumns == null || modifiedColumns.isEmpty()) {
            return;
        }
        String operation = isRename ? "rename" : "drop/modify";

        // If there is synchronized materialized view referring the column, throw exception.
        if (olapTable.getIndexNameToMetaId().size() > 1) {
            Map<Long, MaterializedIndexMeta> metaMap = olapTable.getIndexMetaIdToMeta();
            for (Map.Entry<Long, MaterializedIndexMeta> entry : metaMap.entrySet()) {
                Long indexMetaId = entry.getKey();
                if (indexMetaId == olapTable.getBaseIndexMetaId()) {
                    continue;
                }
                MaterializedIndexMeta meta = entry.getValue();
                List<Column> schema = meta.getSchema();
                String indexName = olapTable.getIndexNameByMetaId(indexMetaId);
                // Renaming a column that any synchronous materialized view uses is rejected, and the error names it
                // as a materialized view; the other errors keep the rollup wording.
                boolean renameSyncMv = isRename && meta.isSyncMaterializedView();
                String usedIn = (renameSyncMv ? "the synchronous materialized view " : "the related rollup ") + indexName;
                String dropFirst = renameSyncMv ? "please drop the materialized view first."
                        : "please drop the rollup index first.";
                // ignore agg_keys type because it's like duplicated without agg functions
                boolean hasAggregateFunction = olapTable.getKeysType() != KeysType.AGG_KEYS &&
                        schema.stream().anyMatch(x -> x.isAggregated());
                if (hasAggregateFunction || renameSyncMv) {
                    for (Column rollupCol : schema) {
                        String colName = rollupCol.getName();
                        if (modifiedColumns.contains(colName)) {
                            throw new DdlException(String.format("Can not %s the column %s, " +
                                    "because the column is used in %s, %s", operation, colName, usedIn, dropFirst));
                        }
                        if (rollupCol.getRefColumns() != null) {
                            for (SlotRef refColumn : rollupCol.getRefColumns()) {
                                String refColName = refColumn.getColumnName();
                                if (modifiedColumns.contains(refColName)) {
                                    String defineExprSql = rollupCol.getDefineExpr() == null ? "" :
                                            ExprToSql.toSql(rollupCol.getDefineExpr());
                                    throw new DdlException(String.format("Can not %s the column %s, " +
                                                    "because the column is used in %s with the define expr:%s, %s",
                                            operation, refColName, usedIn, defineExprSql, dropFirst));
                                }
                            }
                        }
                    }
                }
                if (meta.getWhereClause() != null) {
                    Expr whereExpr = meta.getWhereClause();
                    List<SlotRef> whereSlots = new ArrayList<>();
                    whereExpr.collect(SlotRef.class, whereSlots);
                    for (SlotRef refColumn : whereSlots) {
                        String colName = refColumn.getColumnName();
                        if (modifiedColumns.contains(colName)) {
                            String whereExprSql = ExprToSql.toSql(whereExpr);
                            throw new DdlException(String.format("Can not %s the column %s, " +
                                            "because the column is used in %s with the where expr:%s, %s",
                                    operation, colName, usedIn, whereExprSql, dropFirst));
                        }
                    }
                }
            }
        }
    }

    /**
     * Inactive the materialized view because of its task is failed for consecutive times and write the edit log.
     */
    public static void inactiveForConsecutiveFailures(MaterializedView mv) {
        if (mv == null) {
            return;
        }
        inactiveMvAndLog(mv, MaterializedViewExceptions.inactiveReasonForConsecutiveFailures(mv.getName()));
    }

    /**
     * Inactivates an MV from inside the refresh that found a base table gone or changed, clearing its version map, and
     * journals it so that followers and the next leader do not keep the MV active. It leaves the task scheduled: such
     * a table is often dropped and created again by an ETL job, and the next refresh can activate the MV again.
     */
    public static void inactiveMvFromRefresh(MaterializedView mv, String inactiveReason) {
        try (AutoCloseableLock ignored = new AutoCloseableLock(mv.getDbId(), mv.getId(), LockType.WRITE)) {
            // A refresh can get here after its MV, or the MV's database, was dropped: the entry would then have
            // nothing to apply to on any FE.
            if (!mv.isInCatalog()) {
                LOG.info("Skip inactivating materialized view {}/{}, it was dropped: {}", mv.getName(), mv.getId(),
                        inactiveReason);
                return;
            }
            AlterMaterializedViewStatusLog log = new AlterMaterializedViewStatusLog(mv.getDbId(),
                    mv.getId(), AlterMaterializedViewStatusClause.INACTIVE, inactiveReason);
            log.setClearVersionMap(true);
            log.setKeepTaskScheduled(true);
            // See doInactiveMaterializedViewOnly for the reset epoch bumped on both sides of the clear.
            mv.markVersionMapReset();
            try {
                GlobalStateMgr.getCurrentState().getEditLog().logAlterMvStatus(log, wal -> {
                    mv.setInactiveAndReason(inactiveReason);
                    mv.getRefreshScheme().clearVersionState();
                });
            } finally {
                mv.markVersionMapReset();
            }
        }
    }

    /**
     * Inactivates an MV from inside the refresh that found it can no longer be refreshed, and stops scheduling it as
     * every other inactivation does. Both happen under the MV's write lock, which ALTER ... ACTIVE takes too: an
     * activation in between would be paused by the suspension, and leave an active MV that is never refreshed.
     */
    public static void inactiveMvAndSuspendTask(MaterializedView mv, String inactiveReason) {
        try (AutoCloseableLock ignored = new AutoCloseableLock(mv.getDbId(), mv.getId(), LockType.WRITE)) {
            inactiveMvAndSuspendTaskLocked(mv, inactiveReason);
        }
    }

    /** {@link #inactiveMvAndSuspendTask} for a caller that already holds the MV's write lock. */
    public static void inactiveMvAndSuspendTaskLocked(MaterializedView mv, String inactiveReason) {
        inactiveMvAndLog(mv, inactiveReason);
        TaskManager taskManager = GlobalStateMgr.getCurrentState().getTaskManager();
        taskManager.suspendTaskWithoutKilling(taskManager.getTask(TaskBuilder.getMvTaskName(mv.getId())));
    }

    // Mark the MV inactive and journal the transition, so the inactive state survives a leader restart
    // or failover instead of reverting to active until the next refresh re-detects the condition.
    public static void inactiveMvAndLog(MaterializedView mv, String inactiveReason) {
        AlterMaterializedViewStatusLog log = new AlterMaterializedViewStatusLog(mv.getDbId(),
                mv.getId(), AlterMaterializedViewStatusClause.INACTIVE, inactiveReason);
        GlobalStateMgr.getCurrentState().getEditLog().logAlterMvStatus(log,
                wal -> mv.setInactiveAndReason(inactiveReason));
    }
}
