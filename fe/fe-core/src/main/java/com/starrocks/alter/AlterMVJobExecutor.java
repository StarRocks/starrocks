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
import com.starrocks.analysis.Expr;
import com.starrocks.analysis.IntLiteral;
import com.starrocks.analysis.SlotRef;
import com.starrocks.analysis.StringLiteral;
import com.starrocks.analysis.TableName;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.KeysType;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.MvId;
import com.starrocks.catalog.MvPlanContext;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableProperty;
import com.starrocks.catalog.constraint.ForeignKeyConstraint;
import com.starrocks.catalog.constraint.UniqueConstraint;
import com.starrocks.catalog.mv.PreResolvedBaseTables;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.FeConstants;
import com.starrocks.common.MaterializedViewExceptions;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.Pair;
import com.starrocks.common.util.DynamicPartitionUtil;
import com.starrocks.common.util.PropertyAnalyzer;
import com.starrocks.common.util.concurrent.lock.AutoCloseableLock;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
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
import com.starrocks.sql.analyzer.MaterializedViewAnalyzer;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.analyzer.SetStmtAnalyzer;
import com.starrocks.sql.ast.AlterClause;
import com.starrocks.sql.ast.AlterMaterializedViewStatusClause;
import com.starrocks.sql.ast.AsyncRefreshSchemeDesc;
import com.starrocks.sql.ast.IntervalLiteral;
import com.starrocks.sql.ast.ModifyTablePropertiesClause;
import com.starrocks.sql.ast.RefreshSchemeClause;
import com.starrocks.sql.ast.SetListItem;
import com.starrocks.sql.ast.SetStmt;
import com.starrocks.sql.ast.SystemVariable;
import com.starrocks.sql.ast.TableRenameClause;
import com.starrocks.sql.common.DmlException;
import com.starrocks.sql.optimizer.CachingMvPlanContextBuilder;
import com.starrocks.sql.optimizer.MvPlanContextBuilder;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.rule.transformation.materialization.MvUtils;
import com.starrocks.warehouse.Warehouse;
import org.apache.commons.lang3.StringUtils;
import org.threeten.extra.PeriodDuration;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

import static com.starrocks.alter.AlterJobMgr.MANUAL_INACTIVE_MV_REASON;
import static com.starrocks.catalog.TableProperty.INVALID;

public class AlterMVJobExecutor extends AlterJobExecutor {
    @Override
    public Void visitTableRenameClause(TableRenameClause clause, ConnectContext context) {
        String newMvName = clause.getNewTableName();
        String oldMvName = table.getName();

        if (GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), newMvName) != null) {
            throw new SemanticException("Materialized view [" + newMvName + "] is already used");
        }
        table.setName(newMvName);
        db.dropTable(oldMvName);
        db.registerTableUnlocked(table);
        final RenameMaterializedViewLog renameMaterializedViewLog =
                new RenameMaterializedViewLog(table.getId(), db.getId(), newMvName);
        updateTaskDefinition((MaterializedView) table);
        GlobalStateMgr.getCurrentState().getEditLog().logMvRename(renameMaterializedViewLog);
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
            appliers.add(() -> {
                tableProperty.modifyTableProperties(
                        PropertyAnalyzer.PROPERTIES_PARTITION_RETENTION_CONDITION, ttlRetentionCondition);
                tableProperty.setPartitionRetentionCondition(ttlRetentionCondition);
                materializedView.analyzeMVRetentionCondition(context);
            });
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
                // invalidate caches for mv rewrite when disable mv rewrite.
                CachingMvPlanContextBuilder.getInstance().evictMaterializedViewCache(materializedView);
            } else {
                CachingMvPlanContextBuilder.getInstance().cacheMaterializedView(materializedView);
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
            } catch (DdlException e) {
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

    // Resolved by resolveBeforeLock, consumed by the clause visitors below. Null when the clause is
    // of another kind, or when this clause needs nothing resolved.
    private List<UniqueConstraint> preResolvedUniqueConstraints;
    private List<ForeignKeyConstraint> preResolvedForeignKeyConstraints;
    // What the SET PROPERTIES constraint analyses were resolved against, null without a constraint.
    private ConstraintBasis preResolvedConstraintBasis;
    private Boolean preResolvedHasNonNativeBaseTable;
    private MaterializedView.PreResolvedRefBaseTables preResolvedRefBaseTables;
    private String preResolvedDefineSql;
    private AlterJobMgr.AlterMaterializedViewStatusContext preResolvedActivateContext;
    private RuntimeException preResolvedActivateFailure;
    // ACTIVE: the MV's status epoch the analysis was made at.
    private long preResolvedActivateStatusEpoch;
    private PreResolvedBaseTables preResolvedBaseTables;

    /**
     * Everything ALTER MATERIALIZED VIEW used to resolve while holding the MV's write lock.
     *
     * <p>Each of these reaches MetadataMgr, and for a base table or a referenced table in an external
     * catalog that is a connector call: constraint analysis resolves every table the constraint
     * names, and the ASYNC-without-interval check resolves every base table. Resolving here costs
     * nothing extra -- the work happens exactly once either way -- it just happens before the lock
     * rather than under it. The checks that guard the mutation (db exists, MV state NORMAL) stay under
     * the lock.
     */
    @Override
    protected void resolveBeforeLock(AlterClause alterClause, ConnectContext context) {
        MaterializedView mv = (MaterializedView) table;
        if (alterClause instanceof ModifyTablePropertiesClause) {
            // Analyze a copy: the analyzers consume the keys they handle, and the visitor still has to see
            // them to build the editlog entry exactly as before.
            Map<String, String> properties = ((ModifyTablePropertiesClause) alterClause).getProperties();
            preResolvedConstraintBasis = properties.containsKey(PropertyAnalyzer.PROPERTIES_UNIQUE_CONSTRAINT)
                    || properties.containsKey(PropertyAnalyzer.PROPERTIES_FOREIGN_KEY_CONSTRAINT)
                    ? ConstraintBasis.of(db, mv) : null;
            if (properties.containsKey(PropertyAnalyzer.PROPERTIES_UNIQUE_CONSTRAINT)) {
                preResolvedUniqueConstraints =
                        PropertyAnalyzer.analyzeUniqueConstraint(Maps.newHashMap(properties), db, mv);
            }
            if (properties.containsKey(PropertyAnalyzer.PROPERTIES_FOREIGN_KEY_CONSTRAINT)) {
                preResolvedForeignKeyConstraints =
                        PropertyAnalyzer.analyzeForeignKeyConstraint(Maps.newHashMap(properties), db, mv);
            }
            if (properties.containsKey(PropertyAnalyzer.PROPERTIES_PARTITION_RETENTION_CONDITION)) {
                // Analyzing the condition re-gets the external ref base table (iceberg / delta lake) from its
                // connector, from several places (partition-expr adjust map, partition selector, the MV's
                // retention analysis). Only the lookups move here; the analysis itself stays under the lock.
                // No "still current" check is owed: the lock never covers external tables.
                preResolvedRefBaseTables = mv.preResolveRefBaseTables();
            }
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
            preResolvedDefineSql = mv.getOriginalViewDefineSql();
            // Read before the analysis, so that an inactivation landing while it runs is seen under the lock.
            preResolvedActivateStatusEpoch = mv.getStatusSnapshot().epoch();
            try {
                preResolvedActivateContext = GlobalStateMgr.getCurrentState().getAlterJobMgr()
                        .resolveActivate(mv, "", false);
                preResolvedBaseTables = PreResolvedBaseTables.resolveForActivation(
                        preResolvedActivateContext.baseTableInfos());
            } catch (RuntimeException e) {
                preResolvedActivateFailure = e;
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
    private AlterJobMgr.AlterMaterializedViewStatusContext takePreResolvedActivate(MaterializedView mv) {
        if ((preResolvedActivateContext == null && preResolvedActivateFailure == null)
                || !Objects.equals(preResolvedDefineSql, mv.getOriginalViewDefineSql())
                || mv.getStatusSnapshot().epoch() != preResolvedActivateStatusEpoch) {
            throw new AlterJobException(String.format("Materialized view %s was altered concurrently, "
                    + "please retry the statement", mv.getName()));
        }
        if (preResolvedActivateFailure != null) {
            AlterJobMgr.applyActivateFailure(mv, preResolvedActivateFailure);
            throw preResolvedActivateFailure;
        }
        return preResolvedActivateContext;
    }

    @Override
    public Void visitModifyTablePropertiesClause(ModifyTablePropertiesClause modifyTablePropertiesClause,
                                                 ConnectContext context) {
        MaterializedView materializedView = (MaterializedView) table;

        Map<String, String> properties = modifyTablePropertiesClause.getProperties();
        // A constraint analyzed before the lock names the MV and its columns as they were then; applied after a
        // RENAME or a column change that got in between, it would persist names that no longer resolve.
        if (preResolvedConstraintBasis != null
                && !preResolvedConstraintBasis.equals(ConstraintBasis.of(db, materializedView))) {
            throw new AlterJobException(String.format("Materialized view %s was altered concurrently, "
                    + "please retry the statement", materializedView.getName()));
        }
        Map<String, String> propClone = Maps.newHashMap();
        propClone.putAll(properties);
        int partitionTTL = INVALID;
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_PARTITION_TTL_NUMBER)) {
            partitionTTL = PropertyAnalyzer.analyzePartitionTTLNumber(properties);
        }
        Pair<String, PeriodDuration> ttlDuration = null;
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_PARTITION_TTL)) {
            ttlDuration = PropertyAnalyzer.analyzePartitionTTL(properties, true);
        }
        String ttlRetentionCondition = null;
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_PARTITION_RETENTION_CONDITION)) {
            // Lookups of the external ref base tables were done in resolveBeforeLock.
            try (MaterializedView.PreResolvedRefBaseTables.Scope ignored =
                         preResolvedRefBaseTables != null ? preResolvedRefBaseTables.enter() : null) {
                Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(materializedView.getDbId());
                TableName mvTableName = new TableName(db.getFullName(), materializedView.getName());
                Map<Expr, Expr> mvPartitionByExprToAdjustMap =
                        MaterializedViewAnalyzer.getMVPartitionByExprToAdjustMap(mvTableName, materializedView);
                ttlRetentionCondition = PropertyAnalyzer.analyzePartitionRetentionCondition(db,
                        materializedView, properties, true, mvPartitionByExprToAdjustMap);
            }
        }
        String timeDriftConstraintSpec = null;
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_TIME_DRIFT_CONSTRAINT)) {
            String spec = properties.get(PropertyAnalyzer.PROPERTIES_TIME_DRIFT_CONSTRAINT);
            PropertyAnalyzer.analyzeTimeDriftConstraint(spec, materializedView, properties);
            timeDriftConstraintSpec = spec;
        }
        int partitionRefreshNumber = INVALID;
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_PARTITION_REFRESH_NUMBER)) {
            partitionRefreshNumber = PropertyAnalyzer.analyzePartitionRefreshNumber(properties);
        }
        String partitionRefreshStrategy = null;
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_PARTITION_REFRESH_STRATEGY)) {
            partitionRefreshStrategy = PropertyAnalyzer.analyzePartitionRefreshStrategy(properties);
        }
        String resourceGroup = null;
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_RESOURCE_GROUP)) {
            resourceGroup = PropertyAnalyzer.analyzeResourceGroup(properties);
            properties.remove(PropertyAnalyzer.PROPERTIES_RESOURCE_GROUP);
        }
        int autoRefreshPartitionsLimit = INVALID;
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_AUTO_REFRESH_PARTITIONS_LIMIT)) {
            autoRefreshPartitionsLimit = PropertyAnalyzer.analyzeAutoRefreshPartitionsLimit(properties, materializedView);
        }
        List<TableName> excludedTriggerTables = Lists.newArrayList();
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_EXCLUDED_TRIGGER_TABLES)) {
            excludedTriggerTables = PropertyAnalyzer.analyzeExcludedTables(properties,
                    PropertyAnalyzer.PROPERTIES_EXCLUDED_TRIGGER_TABLES, materializedView);
        }
        List<TableName> excludedRefreshBaseTables = Lists.newArrayList();
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_EXCLUDED_REFRESH_TABLES)) {
            excludedRefreshBaseTables = PropertyAnalyzer.analyzeExcludedTables(properties,
                    PropertyAnalyzer.PROPERTIES_EXCLUDED_REFRESH_TABLES, materializedView);
        }
        int maxMVRewriteStaleness = INVALID;
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_MV_REWRITE_STALENESS_SECOND)) {
            maxMVRewriteStaleness = PropertyAnalyzer.analyzeMVRewriteStaleness(properties);
        }
        // The two constraint clauses are analyzed in resolveBeforeLock: they resolve the tables the constraint
        // names, which is a connector call for an external one.
        List<UniqueConstraint> uniqueConstraints = Lists.newArrayList();
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_UNIQUE_CONSTRAINT)) {
            uniqueConstraints = preResolvedUniqueConstraints != null ? preResolvedUniqueConstraints
                    : PropertyAnalyzer.analyzeUniqueConstraint(properties, db, materializedView);
            properties.remove(PropertyAnalyzer.PROPERTIES_UNIQUE_CONSTRAINT);
        }
        List<ForeignKeyConstraint> foreignKeyConstraints = Lists.newArrayList();
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_FOREIGN_KEY_CONSTRAINT)) {
            foreignKeyConstraints = preResolvedForeignKeyConstraints != null ? preResolvedForeignKeyConstraints
                    : PropertyAnalyzer.analyzeForeignKeyConstraint(properties, db, materializedView);
            properties.remove(PropertyAnalyzer.PROPERTIES_FOREIGN_KEY_CONSTRAINT);
        }

        TableProperty.QueryRewriteConsistencyMode oldExternalQueryRewriteConsistencyMode =
                materializedView.getTableProperty().getForceExternalTableQueryRewrite();
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_FORCE_EXTERNAL_TABLE_QUERY_REWRITE)) {
            String propertyValue = properties.get(PropertyAnalyzer.PROPERTIES_FORCE_EXTERNAL_TABLE_QUERY_REWRITE);
            oldExternalQueryRewriteConsistencyMode = TableProperty.analyzeExternalTableQueryRewrite(propertyValue);
            properties.remove(PropertyAnalyzer.PROPERTIES_FORCE_EXTERNAL_TABLE_QUERY_REWRITE);
        }
        TableProperty.QueryRewriteConsistencyMode oldQueryRewriteConsistencyMode =
                materializedView.getTableProperty().getQueryRewriteConsistencyMode();
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_QUERY_REWRITE_CONSISTENCY)) {
            String propertyValue = properties.get(PropertyAnalyzer.PROPERTIES_QUERY_REWRITE_CONSISTENCY);
            oldQueryRewriteConsistencyMode = TableProperty.analyzeQueryRewriteMode(propertyValue);
            properties.remove(PropertyAnalyzer.PROPERTIES_QUERY_REWRITE_CONSISTENCY);
        }
        TableProperty.MVQueryRewriteSwitch queryRewriteSwitch =
                materializedView.getTableProperty().getMvQueryRewriteSwitch();
        if (properties.containsKey(PropertyAnalyzer.PROPERTY_MV_ENABLE_QUERY_REWRITE)) {
            String value = properties.get(PropertyAnalyzer.PROPERTY_MV_ENABLE_QUERY_REWRITE);
            queryRewriteSwitch = TableProperty.analyzeQueryRewriteSwitch(value);
            properties.remove(PropertyAnalyzer.PROPERTY_MV_ENABLE_QUERY_REWRITE);
        }
        TableProperty.MVTransparentRewriteMode mvTransparentRewriteMode =
                materializedView.getTableProperty().getMvTransparentRewriteMode();
        if (properties.containsKey(PropertyAnalyzer.PROPERTY_TRANSPARENT_MV_REWRITE_MODE)) {
            String value = properties.get(PropertyAnalyzer.PROPERTY_TRANSPARENT_MV_REWRITE_MODE);
            mvTransparentRewriteMode = TableProperty.analyzeMVTransparentRewrite(value);
            properties.remove(PropertyAnalyzer.PROPERTY_TRANSPARENT_MV_REWRITE_MODE);
        }

        boolean isChanged = false;
        // warehouse
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_WAREHOUSE)) {
            String warehouseName = properties.remove(PropertyAnalyzer.PROPERTIES_WAREHOUSE);
            Warehouse warehouse = GlobalStateMgr.getCurrentState().getWarehouseMgr().getWarehouse(warehouseName);
            materializedView.setWarehouseId(warehouse.getId());
            isChanged = true;
        }

        // labels.location
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_LABELS_LOCATION)) {
            if (!materializedView.isCloudNativeMaterializedView()) {
                PropertyAnalyzer.analyzeLocation(materializedView, properties);
            }
            isChanged = true;
        }

        // bloom_filter_columns
        if (propClone.containsKey(PropertyAnalyzer.PROPERTIES_BF_COLUMNS)) {
            List<Column> baseSchema = materializedView.getColumns();

            // analyze bloom filter columns
            Set<String> bfColumns = null;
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
            double bfFpp = 0;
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
            if (bfColumnIds != null && oldBfColumnIds != null &&
                    bfColumnIds.equals(oldBfColumnIds) && materializedView.getBfFpp() == bfFpp) {
                // do nothing
            } else {
                isChanged = true;
                materializedView.setBloomFilterInfo(bfColumnIds, bfFpp);
            }
            properties.remove(PropertyAnalyzer.PROPERTIES_BF_COLUMNS);
        }

        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_COLOCATE_WITH)) {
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

        if (!properties.isEmpty()) {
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
                } catch (DdlException e) {
                    throw new SemanticException(e.getMessage());
                }
                setListItems.add(variable);
            }
            SetStmtAnalyzer.analyze(new SetStmt(setListItems), null);
        }

        // TODO(murphy) refactor the code
        Map<String, String> curProp = materializedView.getTableProperty().getProperties();
        if (propClone.containsKey(PropertyAnalyzer.PROPERTIES_PARTITION_TTL) && ttlDuration != null &&
                !materializedView.getTableProperty().getPartitionTTL().equals(ttlDuration.second)) {
            if (!materializedView.getPartitionInfo().isRangePartition()) {
                throw new SemanticException("partition_ttl is only supported for range partitioned materialized view");
            }
            curProp.put(PropertyAnalyzer.PROPERTIES_PARTITION_TTL, ttlDuration.first);
            materializedView.getTableProperty().setPartitionTTL(ttlDuration.second);
            isChanged = true;
        } else if (propClone.containsKey(PropertyAnalyzer.PROPERTIES_PARTITION_TTL_NUMBER) &&
                materializedView.getTableProperty().getPartitionTTLNumber() != partitionTTL) {
            if (!materializedView.getPartitionInfo().isRangePartition()) {
                throw new SemanticException("partition_ttl_number is only supported for range partitioned materialized view");
            }
            curProp.put(PropertyAnalyzer.PROPERTIES_PARTITION_TTL_NUMBER, String.valueOf(partitionTTL));
            materializedView.getTableProperty().setPartitionTTLNumber(partitionTTL);
            isChanged = true;
        } else if (propClone.containsKey(PropertyAnalyzer.PROPERTIES_PARTITION_RETENTION_CONDITION) &&
                ttlRetentionCondition != null &&
                !ttlRetentionCondition.equalsIgnoreCase(materializedView.getTableProperty().getPartitionRetentionCondition())) {
            curProp.put(PropertyAnalyzer.PROPERTIES_PARTITION_RETENTION_CONDITION, ttlRetentionCondition);
            materializedView.getTableProperty().setPartitionRetentionCondition(ttlRetentionCondition);
            // re-analyze mv retention condition
            try (MaterializedView.PreResolvedRefBaseTables.Scope ignored =
                         preResolvedRefBaseTables != null ? preResolvedRefBaseTables.enter() : null) {
                materializedView.analyzeMVRetentionCondition(context);
            }
            isChanged = true;
        } else if (propClone.containsKey(PropertyAnalyzer.PROPERTIES_TIME_DRIFT_CONSTRAINT) &&
                timeDriftConstraintSpec != null && !timeDriftConstraintSpec.equalsIgnoreCase(
                materializedView.getTableProperty().getTimeDriftConstraintSpec())) {
            curProp.put(PropertyAnalyzer.PROPERTIES_TIME_DRIFT_CONSTRAINT, timeDriftConstraintSpec);
            materializedView.getTableProperty().setTimeDriftConstraintSpec(timeDriftConstraintSpec);
            isChanged = true;
        } else if (propClone.containsKey(PropertyAnalyzer.PROPERTIES_PARTITION_REFRESH_NUMBER) &&
                materializedView.getTableProperty().getPartitionRefreshNumber() != partitionRefreshNumber) {
            curProp.put(PropertyAnalyzer.PROPERTIES_PARTITION_REFRESH_NUMBER, String.valueOf(partitionRefreshNumber));
            materializedView.getTableProperty().setPartitionRefreshNumber(partitionRefreshNumber);
            isChanged = true;
        } else if (propClone.containsKey(PropertyAnalyzer.PROPERTIES_PARTITION_REFRESH_STRATEGY) &&
                !materializedView.getTableProperty().getPartitionRefreshStrategy().equals(partitionRefreshStrategy)) {
            curProp.put(PropertyAnalyzer.PROPERTIES_PARTITION_REFRESH_STRATEGY, String.valueOf(partitionRefreshStrategy));
            materializedView.getTableProperty().setPartitionRefreshStrategy(partitionRefreshStrategy);
            isChanged = true;
        } else if (propClone.containsKey(PropertyAnalyzer.PROPERTIES_AUTO_REFRESH_PARTITIONS_LIMIT) &&
                materializedView.getTableProperty().getAutoRefreshPartitionsLimit() != autoRefreshPartitionsLimit) {
            curProp.put(PropertyAnalyzer.PROPERTIES_AUTO_REFRESH_PARTITIONS_LIMIT, String.valueOf(autoRefreshPartitionsLimit));
            materializedView.getTableProperty().setAutoRefreshPartitionsLimit(autoRefreshPartitionsLimit);
            isChanged = true;
        } else if (propClone.containsKey(PropertyAnalyzer.PROPERTIES_RESOURCE_GROUP) &&
                !StringUtils.equals(materializedView.getTableProperty().getResourceGroup(), resourceGroup)) {
            if (resourceGroup != null && !resourceGroup.isEmpty() &&
                    GlobalStateMgr.getCurrentState().getResourceGroupMgr().getResourceGroup(resourceGroup) == null) {
                throw new SemanticException(PropertyAnalyzer.PROPERTIES_RESOURCE_GROUP
                        + " " + resourceGroup + " does not exist.");
            }
            curProp.put(PropertyAnalyzer.PROPERTIES_RESOURCE_GROUP, resourceGroup);
            materializedView.getTableProperty().setResourceGroup(resourceGroup);
            isChanged = true;
        }
        if (propClone.containsKey(PropertyAnalyzer.PROPERTIES_EXCLUDED_TRIGGER_TABLES)) {
            curProp.put(PropertyAnalyzer.PROPERTIES_EXCLUDED_TRIGGER_TABLES,
                    propClone.get(PropertyAnalyzer.PROPERTIES_EXCLUDED_TRIGGER_TABLES));
            materializedView.getTableProperty().setExcludedTriggerTables(excludedTriggerTables);
            isChanged = true;
        }
        if (propClone.containsKey(PropertyAnalyzer.PROPERTIES_EXCLUDED_REFRESH_TABLES)) {
            curProp.put(PropertyAnalyzer.PROPERTIES_EXCLUDED_REFRESH_TABLES,
                    propClone.get(PropertyAnalyzer.PROPERTIES_EXCLUDED_REFRESH_TABLES));
            materializedView.getTableProperty().setExcludedRefreshTables(excludedRefreshBaseTables);
            isChanged = true;
        }
        if (propClone.containsKey(PropertyAnalyzer.PROPERTIES_UNIQUE_CONSTRAINT)) {
            materializedView.setUniqueConstraints(uniqueConstraints);
            isChanged = true;
        }
        if (propClone.containsKey(PropertyAnalyzer.PROPERTIES_FOREIGN_KEY_CONSTRAINT)) {
            materializedView.setForeignKeyConstraints(foreignKeyConstraints);
            // get the updated foreign key constraint from table property.
            // for external table, create time is added into FOREIGN_KEY_CONSTRAINT
            Map<String, String> mvProperties = materializedView.getTableProperty().getProperties();
            String foreignKeys = mvProperties.get(PropertyAnalyzer.PROPERTIES_FOREIGN_KEY_CONSTRAINT);
            propClone.put(PropertyAnalyzer.PROPERTIES_FOREIGN_KEY_CONSTRAINT, foreignKeys);
            isChanged = true;
        }
        if (propClone.containsKey(PropertyAnalyzer.PROPERTIES_MV_REWRITE_STALENESS_SECOND)) {
            curProp.put(PropertyAnalyzer.PROPERTIES_MV_REWRITE_STALENESS_SECOND,
                    propClone.get(PropertyAnalyzer.PROPERTIES_MV_REWRITE_STALENESS_SECOND));
            materializedView.setMaxMVRewriteStaleness(maxMVRewriteStaleness);
            isChanged = true;
        }
        if (propClone.containsKey(PropertyAnalyzer.PROPERTIES_FORCE_EXTERNAL_TABLE_QUERY_REWRITE)) {
            materializedView.getTableProperty().getProperties().
                    put(PropertyAnalyzer.PROPERTIES_FORCE_EXTERNAL_TABLE_QUERY_REWRITE,
                            String.valueOf(oldExternalQueryRewriteConsistencyMode));
            materializedView.getTableProperty().setForceExternalTableQueryRewrite(oldExternalQueryRewriteConsistencyMode);
            isChanged = true;
        }
        if (propClone.containsKey(PropertyAnalyzer.PROPERTIES_QUERY_REWRITE_CONSISTENCY)) {
            materializedView.getTableProperty().getProperties().
                    put(PropertyAnalyzer.PROPERTIES_QUERY_REWRITE_CONSISTENCY,
                            String.valueOf(oldQueryRewriteConsistencyMode));
            materializedView.getTableProperty().setQueryRewriteConsistencyMode(oldQueryRewriteConsistencyMode);
            isChanged = true;
        }
        // enable_query_rewrite
        if (propClone.containsKey(PropertyAnalyzer.PROPERTY_MV_ENABLE_QUERY_REWRITE)) {
            materializedView.getTableProperty().getProperties()
                    .put(PropertyAnalyzer.PROPERTY_MV_ENABLE_QUERY_REWRITE, String.valueOf(queryRewriteSwitch));
            materializedView.getTableProperty().setMvQueryRewriteSwitch(queryRewriteSwitch);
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
            isChanged = true;
        }
        // transparent_mv_rewrite_mode
        if (propClone.containsKey(PropertyAnalyzer.PROPERTY_TRANSPARENT_MV_REWRITE_MODE)) {
            materializedView.getTableProperty().getProperties()
                    .put(PropertyAnalyzer.PROPERTY_TRANSPARENT_MV_REWRITE_MODE, String.valueOf(mvTransparentRewriteMode));
            materializedView.getTableProperty().setMvTransparentRewriteMode(mvTransparentRewriteMode);
            isChanged = true;
        }
        DynamicPartitionUtil.registerOrRemovePartitionTTLTable(materializedView.getDbId(), materializedView);
        if (!properties.isEmpty()) {
            // set properties if there are no exceptions
            for (Map.Entry<String, String> entry : properties.entrySet()) {
                materializedView.getTableProperty().modifyTableProperties(entry.getKey(), entry.getValue());
            }
            isChanged = true;
        }

        if (isChanged) {
            ModifyTablePropertyOperationLog log = new ModifyTablePropertyOperationLog(materializedView.getDbId(),
                    materializedView.getId(), propClone);
            GlobalStateMgr.getCurrentState().getEditLog().logAlterMaterializedViewProperties(log);
        }
        LOG.info("alter materialized view properties {}, id: {}", propClone, materializedView.getId());
        return null;
    }

    @Override
    public Void visitRefreshSchemeClause(RefreshSchemeClause refreshSchemeDesc, ConnectContext context) {
        try {
            MaterializedView materializedView = (MaterializedView) table;
            String dbName = db.getFullName();

            MaterializedView.RefreshType newRefreshType = refreshSchemeDesc.getType();
            MaterializedView.RefreshType oldRefreshType = materializedView.getRefreshScheme().getType();

            TaskManager taskManager = GlobalStateMgr.getCurrentState().getTaskManager();
            Task currentTask = taskManager.getTask(TaskBuilder.getMvTaskName(materializedView.getId()));
            Task task;
            if (currentTask == null) {
                task = TaskBuilder.buildMvTask(materializedView, dbName);
                TaskBuilder.updateTaskInfo(task, refreshSchemeDesc, materializedView);
                taskManager.createTask(task, false);
            } else {
                Task changedTask = TaskBuilder.rebuildMvTask(materializedView, dbName, currentTask.getProperties(),
                        currentTask);
                TaskBuilder.updateTaskInfo(changedTask, refreshSchemeDesc, materializedView);
                taskManager.alterTask(currentTask, changedTask, false);
                task = currentTask;
            }

            // for event triggered type, run task
            if (task.getType() == Constants.TaskType.EVENT_TRIGGERED) {
                taskManager.executeTask(task.getName(), ExecuteOption.makeMergeRedundantOption());
            }

            final MaterializedView.MvRefreshScheme refreshScheme = materializedView.getRefreshScheme();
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
                refreshScheme.setType(newRefreshType);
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
<<<<<<< HEAD
                        final IntLiteral step = (IntLiteral) intervalLiteral.getValue();
                        final MaterializedView.AsyncRefreshContext asyncRefreshContext = refreshScheme.getAsyncRefreshContext();
                        asyncRefreshContext.setStartTime(
                                Utils.getLongFromDateTime(asyncRefreshSchemeDesc.getStartTime()));
                        asyncRefreshContext.setDefineStartTime(asyncRefreshSchemeDesc.isDefineStartTime());
                        asyncRefreshContext.setStep(step.getLongValue());
                        asyncRefreshContext.setTimeUnit(intervalLiteral.getUnitIdentifier().getDescription());
                    } else {
                        // Resolved in resolveBeforeLock: getTableChecked goes to the connector for
                        // an external base table, and this runs under the MV's write lock.
                        if (Boolean.TRUE.equals(preResolvedHasNonNativeBaseTable)) {
                            throw new DdlException("Materialized view which type is ASYNC need to specify refresh interval for " +
                                    "external table");
                        }
                        refreshScheme.setAsyncRefreshContext(new MaterializedView.AsyncRefreshContext());
=======
                        asyncRefreshContext.setStep(((IntLiteral) intervalLiteral.getValue()).getLongValue());
                        asyncRefreshContext.setTimeUnit(intervalLiteral.getUnitIdentifier().getDescription());
                    } else {
                        asyncRefreshContext.setStep(0);
                        asyncRefreshContext.setTimeUnit(null);
>>>>>>> 138076c ([BugFix][RB-880] Keep the version maps and the incremental baseline on ALTER ... REFRESH ON_CHANGE (#82045))
                    }
                }

                final ChangeMaterializedViewRefreshSchemeLog log = new ChangeMaterializedViewRefreshSchemeLog(materializedView);
                GlobalStateMgr.getCurrentState().getEditLog().logMvChangeRefreshScheme(log);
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
                AlterJobMgr.AlterMaterializedViewStatusContext statusContext = takePreResolvedActivate(materializedView);
                // Applying rebuilds the relationship, which resolves every base table again, several times
                // each; the external ones are answered from what resolveBeforeLock resolved. It runs
                // synchronously on this thread, inside the scope.
                try (PreResolvedBaseTables.Scope ignored = preResolvedBaseTables.enter()) {
                    alterJobMgr.applyAlterMaterializedViewStatus(materializedView, statusContext, false);
                }
                // for manual refresh type, do not refresh
                if (materializedView.getRefreshScheme().getType() != MaterializedView.RefreshType.MANUAL) {
                    GlobalStateMgr.getCurrentState().getLocalMetastore()
                            .refreshMaterializedView(dbName, materializedView.getName(), false, null,
                                    Constants.TaskRunPriority.NORMAL.value(), true, false);
                }
                AlterMaterializedViewStatusLog log = new AlterMaterializedViewStatusLog(materializedView.getDbId(),
                        materializedView.getId(), status, "");
                // Journal the base tables the activation settled on, so replay can adopt them instead of
                // re-analyzing the define query under the MV lock, see replayAlterMaterializedViewStatus.
                log.setBaseTableInfos(Lists.newArrayList(statusContext.baseTableInfos()));
                GlobalStateMgr.getCurrentState().getEditLog().logAlterMvStatus(log);
                // The rebuild relinked the base tables holding this MV's lock only. A DROP of a base table in
                // another database is not excluded by it, and if it ran before the link it found nothing to
                // inactivate: recheck once the lock is released, base table lock first, and journal the
                // inactivation the drop missed.
                long activatedAtEpoch = materializedView.getStatusSnapshot().epoch();
                postUnlockActions.add(() -> materializedView.inactivateIfBaseTableDroppedMeanwhile(activatedAtEpoch));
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
            // status so that a replay clears it too. The reset epoch is bumped before the clear and again once the
            // clear is journaled, so that it is odd while the reset is in flight: see
            // MaterializedView#resetVisibleVersionMap.
            log.setClearVersionMap(isClearVersionMap);
            if (isClearVersionMap) {
                mv.markVersionMapReset();
            }
            try {
                alterJobMgr.applyAlterMaterializedViewStatus(mv, statusContext, false);
                if (isClearVersionMap) {
                    mv.getRefreshScheme().clearVersionState();
                }
                GlobalStateMgr.getCurrentState().getEditLog().logAlterMvStatus(log);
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
    public static void inactiveRelatedMaterializedViewsRecursive(Table olapTable, String reason, boolean isReplay) {
        if (olapTable == null) {
            return;
        }
        if (!Config.enable_mv_automatic_inactive_by_base_table_changes) {
            LOG.warn("Skip to inactive related materialized views because of automatic inactive is disabled, " +
                    "table:{}, reason:{}", olapTable.getName(), reason);
            return;
        }
        // Only check this in leader and not replay to avoid duplicate inactive
        if (!GlobalStateMgr.getCurrentState().isLeader() || isReplay) {
            LOG.warn("Skip to inactive related materialized views because of base table/view {} is " +
                            "changed or dropped in the leader backgroud, isLeader: {}, isReplay, reason:{}",
                    olapTable.getName(), GlobalStateMgr.getCurrentState().isLeader(), isReplay, reason);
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
        if (modifiedColumns == null || modifiedColumns.isEmpty()) {
            return;
        }

        // If there is synchronized materialized view referring the column, throw exception.
        if (olapTable.getIndexNameToId().size() > 1) {
            Map<Long, MaterializedIndexMeta> metaMap = olapTable.getIndexIdToMeta();
            for (Map.Entry<Long, MaterializedIndexMeta> entry : metaMap.entrySet()) {
                Long id = entry.getKey();
                if (id == olapTable.getBaseIndexId()) {
                    continue;
                }
                MaterializedIndexMeta meta = entry.getValue();
                List<Column> schema = meta.getSchema();
                String indexName = olapTable.getIndexNameById(id);
                // ignore agg_keys type because it's like duplicated without agg functions
                boolean hasAggregateFunction = olapTable.getKeysType() != KeysType.AGG_KEYS &&
                        schema.stream().anyMatch(x -> x.isAggregated());
                if (hasAggregateFunction) {
                    for (Column rollupCol : schema) {
                        String colName = rollupCol.getName();
                        if (modifiedColumns.contains(colName)) {
                            throw new DdlException(String.format("Can not drop/modify the column %s, " +
                                    "because the column is used in the related rollup %s, " +
                                    "please drop the rollup index first.", colName, indexName));
                        }
                        if (rollupCol.getRefColumns() != null) {
                            for (SlotRef refColumn : rollupCol.getRefColumns()) {
                                String refColName = refColumn.getColumnName();
                                if (modifiedColumns.contains(refColName)) {
                                    String defineExprSql = rollupCol.getDefineExpr() == null ? "" :
                                            rollupCol.getDefineExpr().toSql();
                                    throw new DdlException(String.format("Can not drop/modify the column %s, " +
                                                    "because the column is used in the related rollup %s " +
                                                    "with the define expr:%s, please drop the rollup index first.",
                                            refColName, indexName, defineExprSql));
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
                            String whereExprSql = whereExpr.toSql();
                            throw new DdlException(String.format("Can not drop/modify the column %s, " +
                                            "because the column is used in the related rollup %s " +
                                            "with the where expr:%s, please drop the rollup index first.",
                                    colName, indexName, whereExprSql));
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
                mv.setInactiveAndReason(inactiveReason);
                mv.getRefreshScheme().clearVersionState();
                GlobalStateMgr.getCurrentState().getEditLog().logAlterMvStatus(log);
            } finally {
                mv.markVersionMapReset();
            }
        }
    }

    // Mark the MV inactive and journal the transition, so the inactive state survives a leader restart
    // or failover instead of reverting to active until the next refresh re-detects the condition.
    public static void inactiveMvAndLog(MaterializedView mv, String inactiveReason) {
        // inactive related mv
        mv.setInactiveAndReason(inactiveReason);
        // write edit log
        AlterMaterializedViewStatusLog log = new AlterMaterializedViewStatusLog(mv.getDbId(),
                mv.getId(), AlterMaterializedViewStatusClause.INACTIVE, inactiveReason);
        GlobalStateMgr.getCurrentState().getEditLog().logAlterMvStatus(log);
    }
}
