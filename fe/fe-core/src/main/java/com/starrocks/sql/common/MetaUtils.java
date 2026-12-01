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

package com.starrocks.sql.common;

import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Catalog;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.ExternalOlapTable;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.catalog.TableOperation;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReport;
import com.starrocks.common.FeConstants;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.external.starrocks.TableMetaSyncer;
import com.starrocks.persist.OriginStatementInfo;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.server.CatalogMgr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.CreateSyncMVStmtAnalyzer;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.CreateSyncMVStmt;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.optimizer.base.ColumnIdentifier;
import com.starrocks.sql.optimizer.rule.mv.MVUtils;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.thrift.TUniqueId;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

public class MetaUtils {

    private static final Logger LOG = LogManager.getLogger(MVUtils.class);

    public static void checkCatalogExistAndReport(String catalogName) {
        if (catalogName == null) {
            ErrorReport.reportSemanticException(ErrorCode.ERR_BAD_CATALOG_ERROR, "");
        }
        if (!GlobalStateMgr.getCurrentState().getCatalogMgr().catalogExists(catalogName)) {
            ErrorReport.reportSemanticException(ErrorCode.ERR_BAD_CATALOG_ERROR, catalogName);
        }
    }

    public static void checkDbNullAndReport(Database db, String name) {
        if (db == null) {
            ErrorReport.reportSemanticException(ErrorCode.ERR_BAD_DB_ERROR, name);
        }
    }

    public static void checkNotSupportCatalog(Table table, TableOperation operation) {
        checkNotSupportCatalog(table, operation, null);
    }

    /**
     * Check if the specified operation is supported on the given table.
     * Throws SemanticException if the operation is not supported by the table type.
     * For internal catalog tables, all operations are supported.
     *
     * @param table The table to check
     * @param operation The operation to check
     * @param catalogName The catalog name to check, defaults to table.getCatalogName() when null
     * @throws SemanticException if the operation is not supported
     */
    public static void checkNotSupportCatalog(Table table, TableOperation operation, String catalogName) {
        if (table == null) {
            throw new SemanticException("Table is null");
        }
        if (operation == null) {
            throw new SemanticException("Operation is null");
        }

        String targetCatalogName = table.getCatalogName() != null ? table.getCatalogName() : catalogName;
        if (targetCatalogName == null) {
            throw new SemanticException("Catalog is null");
        }
        // Internal catalog tables support all operations
        if (CatalogMgr.isInternalCatalog(targetCatalogName)) {
            return;
        }

        Catalog catalog = GlobalStateMgr.getCurrentState().getCatalogMgr().getCatalogByName(targetCatalogName);
        if (catalog == null) {
            throw new SemanticException("Catalog %s is not found", targetCatalogName);
        }

        if (!table.supportsOperation(operation)) {
            throw new SemanticException("Table of %s catalog doesn't support [%s]",
                    table.getType().name(), operation.name());
        }
    }

    // get table by tableName, unlike getTable, this interface is session aware,
    // which means if there is a temporary table with the same name,
    // use temporary table first, otherwise, treat it as a permanent table
    public static Table getSessionAwareTable(ConnectContext session, Database database, TableName tableName) {
        if (Strings.isNullOrEmpty(tableName.getCatalog())) {
            tableName.setCatalog(session.getCurrentCatalog());
        }
        if (database == null) {
            if (Strings.isNullOrEmpty(tableName.getCatalog())) {
                tableName.setCatalog(session.getCurrentCatalog());
            }
            database = GlobalStateMgr.getCurrentState().getMetadataMgr()
                    .getDb(session, tableName.getCatalog(), tableName.getDb());
            if (database == null) {
                throw new SemanticException("Database %s is not found", tableName.getCatalogAndDb());
            }
        }

        Table table = session.getGlobalStateMgr().getMetadataMgr().getTemporaryTable(
                session.getSessionId(), tableName.getCatalog(), database.getId(), tableName.getTbl());
        if (table != null) {
            return table;
        }
        table = session.getGlobalStateMgr().getMetadataMgr().getTable(
                session, tableName.getCatalog(), tableName.getDb(), tableName.getTbl());
        if (table == null) {
            throw new SemanticException("Table %s is not found", tableName.getTbl());
        }
        return table;
    }

    public static Map<String, Expr> parseColumnNameToDefineExpr(OriginStatementInfo originStmt) {
        CreateSyncMVStmt stmt;

        try {
            List<StatementBase> stmts = SqlParser.parse(originStmt.originStmt, SqlModeHelper.MODE_DEFAULT);
            stmt = (CreateSyncMVStmt) stmts.get(originStmt.idx);
            stmt.setIsReplay(true);
            return CreateSyncMVStmtAnalyzer.parseDefineExprWithoutAnalyze(stmt, originStmt.originStmt);
        } catch (Exception e) {
            LOG.warn("error happens when parsing create materialized view stmt [{}] use new parser",
                    originStmt, e);
        }

        // suggestion
        LOG.warn("The materialized view [{}] has encountered compatibility problems. " +
                        "It is best to delete the materialized view and rebuild it to maintain the best compatibility.",
                originStmt.originStmt);
        return Maps.newConcurrentMap();
    }

    public static String genInsertLabel(TUniqueId executionId) {
        return "insert_" + DebugUtil.printId(executionId);
    }

    public static String genDeleteLabel(TUniqueId executionId) {
        return "delete_" + DebugUtil.printId(executionId);
    }

    public static String genUpdateLabel(TUniqueId executionId) {
        return "update_" + DebugUtil.printId(executionId);
    }

    public static String genMergeLabel(TUniqueId executionId) {
        return "merge_" + DebugUtil.printId(executionId);
    }

    public static ExternalOlapTable syncOLAPExternalTableMeta(ExternalOlapTable externalOlapTable) {
        ExternalOlapTable copiedTable = new ExternalOlapTable();
        externalOlapTable.copyOnlyForQuery(copiedTable);
        new TableMetaSyncer().syncTable(copiedTable);
        return copiedTable;
    }

    public static boolean isPartitionExist(GlobalStateMgr stateMgr, long dbId, long tableId, long partitionId) {
        Database db = stateMgr.getLocalMetastore().getDb(dbId);
        if (db == null) {
            return false;
        }
        // lake table or lake materialized view
        OlapTable table = (OlapTable) stateMgr.getLocalMetastore().getTable(db.getId(), tableId);
        if (table == null) {
            return false;
        }
        Locker locker = new Locker();
        locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(table.getId()), LockType.READ);
        try {
            return table.getPartition(partitionId) != null;
        } finally {
            locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(table.getId()), LockType.READ);
        }
    }

    public static boolean isPhysicalPartitionExist(GlobalStateMgr stateMgr, long dbId, long tableId, long partitionId) {
        Database db = stateMgr.getLocalMetastore().getDb(dbId);
        if (db == null) {
            return false;
        }
        // lake table or lake materialized view
        OlapTable table = (OlapTable) stateMgr.getLocalMetastore().getTable(db.getId(), tableId);
        if (table == null) {
            return false;
        }
        Locker locker = new Locker();
        locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(table.getId()), LockType.READ);
        try {
            return table.getPhysicalPartition(partitionId) != null;
        } finally {
            locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(table.getId()), LockType.READ);
        }
    }

    public static long lookupDbIdByTable(OlapTable table) {
        Optional<Long> dbId = table.mayGetDatabaseId();
        if (dbId.isPresent()) {
            return dbId.get();
        }
        long tableId = table.getId();
        long res = -1;
        for (Long id : GlobalStateMgr.getCurrentState().getLocalMetastore().getDbIds()) {
            Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(id);
            // The ids of some system tables (SystemIdEPack) are in the range of user table ids, so a system database
            // can hold a system table with this id. Only an OlapTable matches: the table may be a query copy, so
            // it is not the object the database holds.
            if (db != null && GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable(db.getId(), tableId) instanceof OlapTable) {
                res = db.getId();
                table.maySetDatabaseId(res);
                break;
            }
        }
        return res;
    }

    public static List<Column> getColumnsByColumnIds(Table table, List<ColumnId> ids) {
        return getColumnsByColumnIds(table.getIdToColumn(), ids);
    }

    public static List<Column> getColumnsByColumnIds(Map<ColumnId, Column> idToColumn, List<ColumnId> ids) {
        List<Column> result = new ArrayList<>(ids.size());
        for (ColumnId columnId : ids) {
            Column column = idToColumn.get(columnId);
            if (column == null) {
                throw new SemanticException(String.format("can not find column by column id: %s", columnId));
            }
            result.add(column);
        }
        return result;
    }

    public static Map<ColumnId, Column> buildIdToColumn(List<Column> schema) {
        Map<ColumnId, Column> result = Maps.newTreeMap(ColumnId.CASE_INSENSITIVE_ORDER);
        for (Column column : schema) {
            result.put(column.getColumnId(), column);
        }
        return result;
    }

    public static List<Column> getRangeDistributionColumns(OlapTable olapTable) {
        return getRangeDistributionColumns(olapTable, olapTable.getBaseIndexMetaId());
    }

    /**
     * Per-index variant: returns the tablet-boundary columns of the materialized index identified by
     * {@code indexMetaId}. For a primary-key index with a separate sort key, tablet boundaries and
     * write routing stay in primary-key space. Rollups and materialized views can have an arity that differs
     * from the base index — the alignment math in
     * {@link com.starrocks.planner.RangeColocateScanDispatch} must use the index's own arity, or
     * range-colocate alignment iteration livelocks on the diverging MV (E1).
     *
     * <p>Callers operating on a {@link com.starrocks.catalog.MaterializedIndex} should pass
     * {@code index.getMetaId()} — the physical {@code getId()} changes after reshard while
     * {@code getMetaId()} is stable and matches the key in {@code OlapTable.indexMetaIdToMeta}.
     *
     * @throws IllegalArgumentException when {@code indexMetaId} has no corresponding
     *         {@link MaterializedIndexMeta} on {@code olapTable} (e.g. a stale id from a dropped
     *         rollup).
     */
    public static List<Column> getRangeDistributionColumns(OlapTable olapTable, long indexMetaId) {
        return getRangeDistributionColumns(olapTable, indexMetaId, null);
    }

    /**
     * Variant that applies a keyness override when computing the sort-key columns. Used to compute
     * the hypothetical sort key after a keyness flip without mutating the schema.
     *
     * @param keynessOverride a column-name → isKey map applied when {@code sortKeyIdxes} is absent;
     *                        null or empty means no override (identical to the 2-arg overload)
     */
    public static List<Column> getRangeDistributionColumns(OlapTable olapTable, long indexMetaId,
                                                            Map<String, Boolean> keynessOverride) {
        MaterializedIndexMeta indexMeta = olapTable.getIndexMetaByMetaId(indexMetaId);
        if (indexMeta == null) {
            throw new IllegalArgumentException(String.format(
                    "OlapTable %s has no MaterializedIndexMeta for indexMetaId %d",
                    olapTable.getName(), indexMetaId));
        }
        List<Column> schema = indexMeta.getSchema();
        List<Column> sortKeyColumns = new ArrayList<>();
        if (usesPrimaryKeyForRange(olapTable, indexMeta)) {
            for (Column column : schema) {
                boolean isKey = column.isKey();
                if (keynessOverride != null) {
                    for (Map.Entry<String, Boolean> e : keynessOverride.entrySet()) {
                        if (e.getKey().equalsIgnoreCase(column.getName())) {
                            isKey = e.getValue();
                            break;
                        }
                    }
                }
                if (isKey) {
                    sortKeyColumns.add(column);
                }
            }
        } else if (indexMeta.getSortKeyIdxes() != null) {
            for (Integer sortKeyColumnIndex : indexMeta.getSortKeyIdxes()) {
                sortKeyColumns.add(schema.get(sortKeyColumnIndex));
            }
        } else {
            for (Column column : schema) {
                boolean isKey = column.isKey();
                if (keynessOverride != null) {
                    for (Map.Entry<String, Boolean> e : keynessOverride.entrySet()) {
                        if (e.getKey().equalsIgnoreCase(column.getName())) {
                            isKey = e.getValue();
                            break;
                        }
                    }
                }
                if (isKey) {
                    sortKeyColumns.add(column);
                }
            }
        }
        return sortKeyColumns;
    }

    public static boolean hasSeparateSortKey(OlapTable olapTable, long indexMetaId) {
        MaterializedIndexMeta indexMeta = olapTable.getIndexMetaByMetaId(indexMetaId);
        if (indexMeta == null) {
            throw new IllegalArgumentException(String.format(
                    "OlapTable %s has no MaterializedIndexMeta for indexMetaId %d",
                    olapTable.getName(), indexMetaId));
        }
        return usesPrimaryKeyForRange(olapTable, indexMeta);
    }

    /**
     * Whether this index routes by its primary key rather than by its ORDER BY.
     *
     * <p>Range distribution is part of the test, and deliberately lives here rather than at the call
     * sites: a HASH-distributed primary-key table has always been allowed an ORDER BY that differs from
     * its primary key, and for that shape the sort key is still the answer. Leaving the test to callers
     * made it something each one could forget -- and every caller of
     * {@link #getRangeDistributionColumns(OlapTable, long)} that forgot it would silently be handed the
     * primary-key columns for a table whose routing has nothing to do with them.
     */
    private static boolean usesPrimaryKeyForRange(OlapTable olapTable, MaterializedIndexMeta indexMeta) {
        if (!olapTable.isRangeDistribution()) {
            return false;
        }
        if (indexMeta.getKeysType() != KeysType.PRIMARY_KEYS || indexMeta.getSortKeyIdxes() == null) {
            return false;
        }
        List<Integer> primaryKeyIdxes = new ArrayList<>();
        List<Column> schema = indexMeta.getSchema();
        for (int i = 0; i < schema.size(); ++i) {
            if (schema.get(i).isKey()) {
                primaryKeyIdxes.add(i);
            }
        }
        return !primaryKeyIdxes.equals(indexMeta.getSortKeyIdxes());
    }

    /** Returns the physical ORDER BY columns, independent of range-routing semantics. */
    public static List<Column> getPhysicalSortKeyColumns(OlapTable olapTable, long indexMetaId) {
        MaterializedIndexMeta indexMeta = olapTable.getIndexMetaByMetaId(indexMetaId);
        if (indexMeta == null) {
            throw new IllegalArgumentException(String.format(
                    "OlapTable %s has no MaterializedIndexMeta for indexMetaId %d",
                    olapTable.getName(), indexMetaId));
        }
        List<Column> schema = indexMeta.getSchema();
        if (indexMeta.getSortKeyIdxes() != null) {
            return indexMeta.getSortKeyIdxes().stream().map(schema::get).collect(Collectors.toList());
        }
        return schema.stream().filter(Column::isKey).collect(Collectors.toList());
    }

    /**
     * Resolves the colocate columns for a range distribution table.
     * Colocate columns must be a prefix of the range-routing columns. These are the primary-key
     * columns for a primary-key table with a separate physical sort key.
     *
     * @param olapTable the table
     * @param colocateColumnNames the explicitly specified colocate column names,
     *                            or null for default (all sort key columns)
     * @return the resolved colocate columns
     * @throws DdlException if colocateColumnNames is not a valid prefix of sort key
     */
    public static List<Column> getRangeColocateColumns(OlapTable olapTable,
                                                        List<String> colocateColumnNames) throws DdlException {
        List<Column> sortKeyColumns = getRangeDistributionColumns(olapTable);
        if (colocateColumnNames == null) {
            return sortKeyColumns;
        }
        List<Column> result = new ArrayList<>();
        for (int i = 0; i < colocateColumnNames.size(); i++) {
            if (i >= sortKeyColumns.size()
                    || !sortKeyColumns.get(i).getName()
                        .equalsIgnoreCase(colocateColumnNames.get(i))) {
                throw new DdlException(
                        "Colocate columns must be a prefix of sort key columns. Sort key: "
                        + sortKeyColumns.stream().map(Column::getName)
                            .collect(Collectors.joining(",")));
            }
            result.add(sortKeyColumns.get(i));
        }
        return result;
    }

    public static List<String> getRangeDistributionColumnNames(OlapTable olapTable) {
        return getRangeDistributionColumns(olapTable).stream().map(Column::getName).collect(Collectors.toList());
    }

    public static List<String> getRangeDistributionColumnIds(OlapTable olapTable) {
        return getRangeDistributionColumns(olapTable).stream().map(col -> col.getColumnId().getId()).collect(Collectors.toList());
    }

    public static List<String> getColumnNamesByColumnIds(Table table, List<ColumnId> columnIds) {
        return getColumnNamesByColumnIds(table.getIdToColumn(), columnIds);
    }

    public static List<String> getColumnNamesByColumnIds(Map<ColumnId, Column> idToColumn, List<ColumnId> columnIds) {
        List<String> names = new ArrayList<>(columnIds.size());
        for (ColumnId columnId : columnIds) {
            Column column = idToColumn.get(columnId);
            if (column == null) {
                throw new SemanticException(String.format("can not find column by column id: %s", columnId));
            }
            names.add(column.getName());
        }
        return names;
    }

    public static Column getColumnByColumnName(long dbId, long tableId, String columnName) {
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(dbId, tableId);
        if (table == null) {
            throw new SemanticException("Table %s is not found", tableId);
        }

        Column column = table.getColumn(columnName);
        if (column == null) {
            throw new SemanticException(String.format("can not find column by name: %s", columnName));
        }
        return column;
    }

    public static Map<String, Column> buildNameToColumn(List<Column> schema) {
        Map<String, Column> result = Maps.newTreeMap(String.CASE_INSENSITIVE_ORDER);
        for (Column column : schema) {
            result.put(column.getName(), column);
        }
        return result;
    }

    public static String getColumnNameByColumnId(long dbId, long tableId, ColumnId columnId) {
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(dbId, tableId);
        if (table == null) {
            throw new SemanticException("Table %s is not found", tableId);
        }
        Column column = table.getColumn(columnId);
        if (column == null) {
            throw new SemanticException(String.format("can not find column by column id: %s", columnId));
        }
        return column.getName();
    }

    public static Column getColumnByColumnId(ColumnIdentifier identifier) {
        return getColumnByColumnId(identifier.getDbId(), identifier.getTableId(), identifier.getColumnName());
    }

    public static Column getColumnByColumnId(long dbId, long tableId, ColumnId columnId) {
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(dbId, tableId);
        if (table == null) {
            throw new SemanticException("Table %s is not found", tableId);
        }
        Column column = table.getColumn(columnId);
        if (column == null) {
            throw new SemanticException(String.format("can not find column by column id: %s", columnId));
        }
        return column;
    }

    public static List<ColumnId> getColumnIdsByColumnNames(Table table, List<String> names) {
        List<ColumnId> columnIds = new ArrayList<>(names.size());
        for (String name : names) {
            Column column = table.getColumn(name);
            if (column == null) {
                throw new SemanticException(String.format("can not find column by name: %s, from table: %s",
                        name, table.getName()));
            }
            columnIds.add(column.getColumnId());
        }
        return columnIds;
    }

    /**
     * Convert partition column to SQL representation for SHOW CREATE TABLE etc.
     * Only internal expression partition columns (__generated_partition_column_*) are expanded to
     * their expression form; user-defined generated columns retain their column names to preserve
     * DDL round-trippability.
     */
    public static String getPartitionColumnToSql(Column column) {
        if (column.isGeneratedColumn()
                && column.isNameWithPrefix(FeConstants.GENERATED_PARTITION_COLUMN_PREFIX)) {
            return column.generatedColumnExprToString();
        } else {
            return "`" + column.getName() + "`";
        }
    }

    /**
     * Resolve the effective sort-key columns of {@code schema}, following the same precedence BE
     * applies when loading a {@code TabletSchemaPB} (see {@code tablet_schema.cpp}'s sort-key
     * resolution): a non-empty {@code sortKeyUniqueIds} locates sort-key columns by unique id;
     * otherwise a non-empty {@code sortKeyIdxes} locates them by schema position; otherwise the sort
     * key is the leading run of key columns ({@link Column#isKey()}). Both {@code null} and empty
     * lists fall through to the next precedence level. This differs from {@link
     * #getRangeDistributionColumns(OlapTable, long)}, which treats a non-null (but possibly
     * empty) {@code sortKeyIdxes} as an explicit sort key and never falls back to key columns.
     */
    public static List<Column> resolveEffectiveSortKeyColumns(List<Column> schema,
                                                              @Nullable List<Integer> sortKeyUniqueIds,
                                                              @Nullable List<Integer> sortKeyIdxes) {
        if (sortKeyUniqueIds != null && !sortKeyUniqueIds.isEmpty()) {
            Map<Integer, Column> uniqueIdToColumn = new HashMap<>();
            for (Column column : schema) {
                uniqueIdToColumn.put(column.getUniqueId(), column);
            }
            List<Column> sortKeyColumns = new ArrayList<>(sortKeyUniqueIds.size());
            for (Integer uniqueId : sortKeyUniqueIds) {
                Column column = uniqueIdToColumn.get(uniqueId);
                Preconditions.checkArgument(column != null, "no column with unique id %s in schema", uniqueId);
                sortKeyColumns.add(column);
            }
            return sortKeyColumns;
        }
        if (sortKeyIdxes != null && !sortKeyIdxes.isEmpty()) {
            List<Column> sortKeyColumns = new ArrayList<>(sortKeyIdxes.size());
            for (Integer idx : sortKeyIdxes) {
                sortKeyColumns.add(schema.get(idx));
            }
            return sortKeyColumns;
        }
        long keyColumnCount = schema.stream().filter(Column::isKey).count();
        return new ArrayList<>(schema.subList(0, (int) keyColumnCount));
    }
}
