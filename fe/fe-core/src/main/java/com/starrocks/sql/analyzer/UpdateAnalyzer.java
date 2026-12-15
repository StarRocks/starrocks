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

package com.starrocks.sql.analyzer;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Catalog;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.DefaultExpr;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PaimonTable;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.connector.ConnectorType;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.paimon.PaimonUtils;
import com.starrocks.connector.paimon.PaimonWriteCapabilities;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.CatalogMgr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.SelectAnalyzer.RewriteAliasVisitor;
import com.starrocks.sql.ast.ColumnAssignment;
import com.starrocks.sql.ast.JoinRelation;
import com.starrocks.sql.ast.LoadStmt;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.Relation;
import com.starrocks.sql.ast.SelectList;
import com.starrocks.sql.ast.SelectListItem;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.TableRef;
import com.starrocks.sql.ast.TableRelation;
import com.starrocks.sql.ast.UpdateStmt;
import com.starrocks.sql.ast.expression.DefaultValueExpr;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.NullLiteral;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.common.TypeManager;
import com.starrocks.type.NullType;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataField;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

import static com.starrocks.sql.common.UnsupportedException.unsupportedException;

public class UpdateAnalyzer {
    private static boolean checkIfUsePartialUpdate(int updateColumnCnt, int tableColumnCnt) {
        if (updateColumnCnt <= 3 && updateColumnCnt < tableColumnCnt * 0.3) {
            return true;
        } else {
            return false;
        }
    }

    // The columns that an auto-mode UPDATE with a WHERE clause writes as a row mode partial update, or null where it
    // writes whole rows as before. The partial update writes the keys, the set columns and the unset columns that must
    // go with them, which take the values the statement read, as `SET c = c` would; publish fills every other column
    // from the row as it is then, so what other transactions commit to those columns after the read stays. The unset
    // columns written with the set ones:
    //   - the sort key columns: a row mode partial update orders its rows by them, and BE refuses one without them;
    //   - each generated column that is a sort key column, reads a written non-key column or reads no non-key column,
    //     recomputed, and every column it reads: publish does not recompute a generated column, so it is written
    //     together with its inputs. One that reads only keys costs no other column, and for a key that no longer
    //     exists publish would leave it NULL. A generated column that reads a non-key column the statement does not
    //     write is filled from the row like that column;
    //   - the auto-increment columns, the columns whose default is a variable expression, such as uuid() or now(6), and
    //     the vector index columns without a valid default: for a key that no longer exists, publish writes the row
    //     with the default of each column it fills, which is 0 for an auto-increment column, the type's default
    //     instead of a generated value, and a vector that the vector index rejects.
    // It writes whole rows:
    //   - for a column_with_row table: once a column has been dropped, a shared-nothing row mode partial update takes
    //     column unique ids for positions when it rebuilds the row column;
    //   - for a table that is not NORMAL: during a schema change the sink also writes the shadow index, whose renamed
    //     columns and sort key a partial update of the base columns does not cover;
    //   - when it writes every column that is not generated: publish would have nothing to fill.
    private static Set<String> columnsWrittenByRow(OlapTable table, Set<String> setColumns) {
        if (table.hasRowStorageType() || table.getState() != OlapTable.OlapTableState.NORMAL) {
            return null;
        }
        Set<String> written = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        written.addAll(setColumns);
        List<Column> schema = table.getBaseSchema();
        for (Column column : schema) {
            if (column.isKey() || column.isAutoIncrement() || hasVariableDefault(column)) {
                written.add(column.getName());
            }
        }
        MaterializedIndexMeta baseIndexMeta = table.getIndexMetaByMetaId(table.getBaseIndexMetaId());
        if (baseIndexMeta != null && baseIndexMeta.getSortKeyIdxes() != null) {
            for (Integer sortKeyIdx : baseIndexMeta.getSortKeyIdxes()) {
                written.add(baseIndexMeta.getSchema().get(sortKeyIdx).getName());
            }
        }
        for (Column column : IndexAnalyzer.findVectorIndexColumnsWithoutValidDefault(table)) {
            written.add(column.getName());
        }
        Map<String, List<Column>> inputsByGeneratedColumn = new LinkedHashMap<>();
        for (Column column : schema) {
            if (!column.isGeneratedColumn()) {
                continue;
            }
            List<Column> inputs = new ArrayList<>();
            for (SlotRef ref : column.getGeneratedColumnRef(table.getIdToColumn())) {
                Column input = table.getColumn(ref.getColumnName());
                if (input != null) {
                    inputs.add(input);
                }
            }
            inputsByGeneratedColumn.put(column.getName(), inputs);
        }
        // A generated column cannot read another generated column, but the inputs that one brings in can make
        // another one read a written column: repeat until no column is added.
        boolean added = true;
        while (added) {
            added = false;
            for (Map.Entry<String, List<Column>> entry : inputsByGeneratedColumn.entrySet()) {
                List<Column> inputs = entry.getValue();
                if (written.contains(entry.getKey()) || inputs.stream().allMatch(Column::isKey)
                        || inputs.stream().anyMatch(input -> !input.isKey() && written.contains(input.getName()))) {
                    added |= written.add(entry.getKey());
                    for (Column input : inputs) {
                        added |= written.add(input.getName());
                    }
                }
            }
        }
        boolean fillsAnyColumn =
                schema.stream().anyMatch(column -> !column.isGeneratedColumn() && !written.contains(column.getName()));
        return fillsAnyColumn ? written : null;
    }

    // A time function default with a precision is a variable one however it is written. Go by its text: on the FE that
    // ran the DDL, DEFAULT now(6) and DEFAULT (current_timestamp(6)) are constant defaults until it reads the metadata
    // back, and the same UPDATE would write other columns after a restart.
    private static boolean hasVariableDefault(Column column) {
        return column.getDefaultValueType() == Column.DefaultValueType.VARY
                || (column.getDefaultExpr() != null
                        && DefaultExpr.isTimeFunctionWithArguments(column.getDefaultExpr().getExpr()));
    }

    private static void analyzeProperties(UpdateStmt updateStmt, ConnectContext session) {
        Map<String, String> properties = updateStmt.getProperties();
        properties.put(LoadStmt.MAX_FILTER_RATIO_PROPERTY,
                String.valueOf(session.getSessionVariable().getInsertMaxFilterRatio()));
        properties.put(LoadStmt.STRICT_MODE, String.valueOf(session.getSessionVariable().getEnableInsertStrict()));
        properties.put(LoadStmt.TIMEOUT_PROPERTY, String.valueOf(session.getSessionVariable().getInsertTimeoutS()));
    }

    /**
     * Analyze Iceberg table update statement.
     * For Iceberg update, we convert:
     *   UPDATE table SET col1=expr1, col2=expr2 WHERE condition
     * to:
     *   INSERT INTO iceberg_row_delta_sink
     *   SELECT _file, _pos, partition_col1, ..., new_col1, new_col2, ...
     *   FROM table WHERE condition
     */
    private static void analyzeIcebergTable(UpdateStmt updateStmt, IcebergTable icebergTable,
                                            ConnectContext session) {
        if (icebergTable.getFormatVersion() != 2) {
            throw new SemanticException(
                    "UPDATE is only supported for Iceberg V2 tables, but table format version is "
                            + icebergTable.getFormatVersion());
        }
        if (updateStmt.getWherePredicate() == null) {
            throw new SemanticException("Update must specify where clause to prevent full table update");
        }
        if (updateStmt.getFromRelations() != null) {
            throw new SemanticException("Update for Iceberg table do not support `from` clause, use MERGE INTO instead");
        }

        // Build assignment map
        List<ColumnAssignment> assignmentList = updateStmt.getAssignments();
        Map<String, ColumnAssignment> assignmentByColName = new HashMap<>();
        for (ColumnAssignment col : assignmentList) {
            assignmentByColName.put(col.getColumn().toLowerCase(), col);
        }

        // Reject partition column updates
        List<Column> partitionColumns = icebergTable.getPartitionColumns().stream()
                .filter(Objects::nonNull).toList();
        for (Column partitionCol : partitionColumns) {
            if (assignmentByColName.containsKey(partitionCol.getName().toLowerCase())) {
                throw new SemanticException("Update for Iceberg table do not support updating partition column: "
                        + partitionCol.getName());
            }
        }

        // Validate assignment columns exist and are writable
        TableName tableName = TableName.fromTableRef(updateStmt.getTableRef());
        for (String colName : assignmentByColName.keySet()) {
            Column col = icebergTable.getColumn(colName);
            if (col == null) {
                throw new SemanticException("table '%s' does not have column '%s'", tableName.getTbl(), colName);
            }
            if (col.isHidden()) {
                throw new SemanticException("Updating metadata column '%s' is not allowed", colName);
            }
        }

        // Build SELECT list: _file, _pos, partition_cols, full schema (with SET exprs)
        SelectList selectList = new SelectList();

        // Add _file column
        SlotRef filePathColumn = new SlotRef(tableName, IcebergTable.FILE_PATH);
        selectList.addItem(new SelectListItem(filePathColumn, IcebergTable.FILE_PATH));

        // Add _pos column
        SlotRef posColumn = new SlotRef(tableName, IcebergTable.ROW_POSITION);
        selectList.addItem(new SelectListItem(posColumn, IcebergTable.ROW_POSITION));

        // No separate partition prefix — partition columns are already part of the full
        // table schema in the data section below. Adding them here would create duplicate
        // SlotRefs that the optimizer merges, changing the column count and breaking
        // the BE layout assumptions.
        // Partition shuffle uses the partition columns from the data section.

        // Add full target-table schema: for assigned columns use the SET expression,
        // for unassigned columns use SlotRef to keep original value.
        // Skip hidden metadata columns (_file, _pos) — they are already in the prefix
        // and must not appear in the data section written to Parquet files.
        List<Column> dataColumns = icebergTable.getBaseSchema().stream()
                .filter(col -> !col.isHidden())
                .toList();
        for (Column col : dataColumns) {
            ColumnAssignment assign = assignmentByColName.get(col.getName().toLowerCase());
            if (assign != null) {
                Expr assignExpr = assign.getExpr();
                if (assignExpr instanceof DefaultValueExpr) {
                    // Iceberg V2 does not support column default values
                    // (initial-default / write-default are V3 features)
                    throw new SemanticException("DEFAULT value is not supported for Iceberg V2 tables");
                }
                selectList.addItem(new SelectListItem(assignExpr, col.getName()));
            } else {
                selectList.addItem(new SelectListItem(new SlotRef(tableName, col.getName()), col.getName()));
            }
        }

        // Create table relation with WHERE predicate
        TableRelation tableRelation = new TableRelation(tableName);
        AnalyzerUtils.setIcebergWriteBranch(tableRelation, icebergTable, updateStmt.getTargetBranch());
        SelectRelation selectRelation = new SelectRelation(
                selectList,
                tableRelation,
                updateStmt.getWherePredicate(),
                null,
                null
        );
        if (updateStmt.getCommonTableExpressions() != null) {
            updateStmt.getCommonTableExpressions().forEach(selectRelation::addCTERelation);
        }

        // Create query statement
        QueryStatement queryStatement = new QueryStatement(selectRelation);
        queryStatement.setIsExplain(updateStmt.isExplain(), updateStmt.getExplainLevel());

        // Analyze the query statement
        new QueryAnalyzer(session).analyze(queryStatement);

        // Cast data columns to target schema types.
        // Layout: [_file, _pos, data_cols...]
        // Only data_cols need casting — _file/_pos are fixed types.
        List<Expr> outputExprs = queryStatement.getQueryRelation().getOutputExpression();
        int dataColumnStart = 2;
        List<Expr> castOutputExprs = Lists.newArrayList(outputExprs);
        for (int i = 0; i < dataColumns.size(); i++) {
            int outputIdx = dataColumnStart + i;
            castOutputExprs.set(outputIdx,
                    TypeManager.addCastExpr(outputExprs.get(outputIdx), dataColumns.get(i).getType()));
        }
        ((SelectRelation) queryStatement.getQueryRelation()).setOutputExpr(castOutputExprs);

        // Pin the SELECT list aliases as the relation's explicit column names so the
        // planner reads them via the standard getColumnOutputNames() path. Without
        // this, QueryRelation falls back to scope-derived names which include hidden
        // metadata columns (_file, _pos) twice for Iceberg.
        ((SelectRelation) queryStatement.getQueryRelation()).setColumnOutputNames(
                selectList.getItems().stream()
                        .map(SelectListItem::getAlias)
                        .collect(Collectors.toList()));

        updateStmt.setTable(icebergTable);
        updateStmt.setQueryStatement(queryStatement);
    }

    private static void analyzePaimonTable(UpdateStmt updateStmt, PaimonTable paimonTable,
                                           ConnectContext session) {
        if (CatalogMgr.isInternalCatalog(paimonTable.getCatalogName())) {
            throw new SemanticException("Paimon writes require an external Paimon catalog");
        }
        Catalog catalog = GlobalStateMgr.getCurrentState().getCatalogMgr()
                .getCatalogByName(paimonTable.getCatalogName());
        if (catalog != null && !ConnectorType.PAIMON.getName().equalsIgnoreCase(catalog.getType())) {
            throw new SemanticException("Paimon UPDATE is not supported in %s catalog. Use a Paimon catalog instead",
                    catalog.getType());
        }
        if (session.getTxnId() != 0) {
            throw new SemanticException("Paimon writes are not supported in an explicit transaction");
        }
        if (updateStmt.getTargetBranch() != null) {
            throw new SemanticException("Only an Iceberg table can be written on a branch");
        }
        PaimonUtils.validateWriteTarget(paimonTable);
        if (paimonTable.getPrimaryKeyColumnNames().isEmpty()) {
            throw new SemanticException("Paimon UPDATE is only supported for primary-key tables");
        }
        try {
            PaimonWriteCapabilities.validateRowLevelUpdate(paimonTable.getNativeTable());
        } catch (StarRocksConnectorException e) {
            throw new SemanticException(e.getMessage(), e);
        }
        if (updateStmt.getWherePredicate() == null) {
            throw new SemanticException("Update must specify where clause to prevent full table update");
        }
        if (updateStmt.getFromRelations() != null) {
            throw new SemanticException("Update for Paimon table does not support `from` clause");
        }
        if (updateStmt.getCommonTableExpressions() != null) {
            throw new SemanticException("Update for Paimon table does not support `with` clause");
        }

        List<ColumnAssignment> assignmentList = updateStmt.getAssignments();
        Map<String, ColumnAssignment> assignmentByColName = new HashMap<>();
        for (ColumnAssignment assignment : assignmentList) {
            String key = assignment.getColumn().toLowerCase(Locale.ROOT);
            if (assignmentByColName.put(key, assignment) != null) {
                throw new SemanticException("Duplicate assignment to column '%s'", assignment.getColumn());
            }
        }

        TableName tableName = TableName.fromTableRef(updateStmt.getTableRef());
        List<String> primaryKeys = paimonTable.getPrimaryKeyColumnNames();
        List<String> partitionCols = paimonTable.getPartitionColumnNames();
        List<String> bucketKeys = ((FileStoreTable) paimonTable.getNativeTable()).schema().bucketKeys();
        List<String> sequenceFields = new CoreOptions(paimonTable.getNativeTable().options()).sequenceField();
        for (String colName : assignmentByColName.keySet()) {
            Column col = paimonTable.getColumn(colName);
            if (col == null) {
                throw new SemanticException("table '%s' does not have column '%s'", tableName.getTbl(), colName);
            }
            if (col.isHidden()) {
                throw new SemanticException("Updating metadata column '%s' is not allowed", colName);
            }
            if (primaryKeys.stream().anyMatch(pk -> pk.equalsIgnoreCase(col.getName()))) {
                throw new SemanticException("Update for Paimon table does not support updating primary key column: "
                        + col.getName());
            }
            if (partitionCols.stream().anyMatch(part -> part.equalsIgnoreCase(col.getName()))) {
                throw new SemanticException("Update for Paimon table does not support updating partition column: "
                        + col.getName());
            }
            if (bucketKeys.stream().anyMatch(bk -> bk.equalsIgnoreCase(col.getName()))) {
                throw new SemanticException("Update for Paimon table does not support updating bucket key column: "
                        + col.getName());
            }
            if (sequenceFields.stream().anyMatch(seq -> seq.equalsIgnoreCase(col.getName()))) {
                throw new SemanticException("Update for Paimon table does not support updating sequence.field column: "
                        + col.getName());
            }
        }

        PaimonTable writeTarget = paimonTable.hasNativeWriteIdentity() ? paimonTable : paimonTable.copyForWrite();
        List<Column> targetColumns = writeTarget.getFullSchema();
        List<DataField> nativeFields = writeTarget.getNativeTable().rowType().getFields();
        SelectList selectList = new SelectList();
        for (int i = 0; i < targetColumns.size(); i++) {
            Column col = targetColumns.get(i);
            DataField nativeField = nativeFields.get(i);
            ColumnAssignment assign = assignmentByColName.get(col.getName().toLowerCase(Locale.ROOT));
            if (assign != null) {
                Expr assignExpr = assign.getExpr();
                if (assignExpr instanceof DefaultValueExpr) {
                    if (nativeField.defaultValue() != null) {
                        throw new SemanticException("Paimon native default values are not supported for column '%s'; "
                                + "provide an explicit value", col.getName());
                    }
                    if (!nativeField.type().isNullable()) {
                        throw new SemanticException("Column has no default value, column=%s", col.getName());
                    }
                    assignExpr = TypeManager.addCastExpr(new NullLiteral(), col.getType());
                }
                selectList.addItem(new SelectListItem(assignExpr, col.getName()));
            } else {
                selectList.addItem(new SelectListItem(new SlotRef(tableName, col.getName()), col.getName()));
            }
        }

        TableRelation tableRelation = new TableRelation(tableName);
        tableRelation.setTable(writeTarget);
        SelectRelation selectRelation = new SelectRelation(
                selectList,
                tableRelation,
                updateStmt.getWherePredicate(),
                null,
                null
        );
        QueryStatement queryStatement = new QueryStatement(selectRelation);
        queryStatement.setIsExplain(updateStmt.isExplain(), updateStmt.getExplainLevel());
        new QueryAnalyzer(session).analyze(queryStatement);

        List<Expr> outputExprs = queryStatement.getQueryRelation().getOutputExpression();
        List<Expr> castOutputExprs = Lists.newArrayListWithCapacity(targetColumns.size());
        for (int i = 0; i < targetColumns.size(); i++) {
            Expr expr = outputExprs.get(i);
            Column col = targetColumns.get(i);
            if (!nativeFields.get(i).type().isNullable() && (expr instanceof NullLiteral || expr.getType().isNull())) {
                throw new SemanticException("Column '%s' does not allow NULL values", col.getName());
            }
            castOutputExprs.add(TypeManager.addCastExpr(expr, col.getType()));
        }
        ((SelectRelation) queryStatement.getQueryRelation()).setOutputExpr(castOutputExprs);
        ((SelectRelation) queryStatement.getQueryRelation()).setColumnOutputNames(
                targetColumns.stream().map(Column::getName).collect(Collectors.toList()));

        updateStmt.setTable(writeTarget);
        updateStmt.setQueryStatement(queryStatement);
    }

    public static void analyze(UpdateStmt updateStmt, ConnectContext session) {
        analyzeProperties(updateStmt, session);

        TableRef tableRef = AnalyzerUtils.normalizedTableRef(updateStmt.getTableRef(), session);
        updateStmt.setTableRef(tableRef);
        TableName tableName = TableName.fromTableRef(tableRef);
        Table table = AnalyzerUtils.resolveWriteTarget(session, tableName);

        if (table instanceof MaterializedView) {
            throw new SemanticException("The data of '%s' cannot be modified because '%s' is a materialized view,"
                    + "and the data of materialized view must be consistent with the base table.",
                    tableName.getTbl(), tableName.getTbl());
        }

        // Handle Iceberg table UPDATE separately (like DeleteAnalyzer does for DELETE)
        if (table instanceof IcebergTable) {
            analyzeIcebergTable(updateStmt, (IcebergTable) table, session);
            return;
        }

        // Handle Paimon table UPDATE separately
        if (table instanceof PaimonTable paimonTable) {
            analyzePaimonTable(updateStmt, paimonTable, session);
            return;
        }

        if (!table.supportsUpdate()) {
            throw unsupportedException("table " + table.getName() + " does not support update");
        }
        if (updateStmt.getTargetBranch() != null) {
            throw new SemanticException("Only an Iceberg table can be written on a branch");
        }

        List<ColumnAssignment> assignmentList = updateStmt.getAssignments();
        Map<String, ColumnAssignment> assignmentByColName = new HashMap<>();
        for (ColumnAssignment col : assignmentList) {
            assignmentByColName.put(col.getColumn().toLowerCase(), col);
        }
        for (String colName : assignmentByColName.keySet()) {
            if (table.getColumn(colName) == null) {
                throw new SemanticException("table '%s' does not have column '%s'", tableName.getTbl(), colName);
            }
        }

        // Decided again on every analysis: a plan retry analyzes the same statement against the metadata as it is then.
        updateStmt.setUsePartialUpdate(false);
        // The columns of a row mode partial update, for an auto-mode UPDATE with a WHERE clause that writes one.
        Set<String> rowModeColumns = null;
        if (table.isOlapTable() || table.isCloudNativeTable()) {
            if (session.getSessionVariable().getPartialUpdateMode().equalsIgnoreCase("column")) {
                // use partial update by column
                updateStmt.setUsePartialUpdate(true);
                if (((OlapTable) table).hasRowStorageType()) {
                    throw new SemanticException("column_with_row table do not support column mode update");
                }
            } else if (session.getSessionVariable().getPartialUpdateMode().equalsIgnoreCase("auto")) {
                // decide by default rules
                if (updateStmt.getWherePredicate() == null) {
                    if (checkIfUsePartialUpdate(assignmentList.size(), table.getBaseSchema().size())) {
                        if (!((OlapTable) table).hasRowStorageType()) {
                            // use partial update if:
                            // 1. Columns updated are less than 4
                            // 2. The proportion of columns updated is less than 30%
                            // 3. No where predicate in update stmt
                            updateStmt.setUsePartialUpdate(true);
                        }
                    }
                } else {
                    // A WHERE UPDATE that rewrites whole rows takes every column it does not set from its read
                    // snapshot, so its publish reverts what any transaction committed to those columns after the
                    // snapshot. A row mode partial update writes only the keys, the set columns and the columns
                    // that must go with them, and its publish takes the other columns from the rows as they are
                    // then. UpdatePlanner writes every partial update of an auto-mode UPDATE with a WHERE clause in
                    // row mode, with the columns of the query below.
                    rowModeColumns = columnsWrittenByRow((OlapTable) table, assignmentByColName.keySet());
                    updateStmt.setUsePartialUpdate(rowModeColumns != null);
                }
            }
        }
        if (!updateStmt.usePartialUpdate() && updateStmt.getWherePredicate() == null) {
            throw new SemanticException("must specify where clause to prevent full table update");
        }

        SelectList selectList = new SelectList();
        List<Column> assignColumnList = Lists.newArrayList();
        boolean nullExprInAutoIncrement = false;
        Column autoIncrementColumn = null;
        Map<Column, SelectListItem> mcToItem = Maps.newHashMap();
        for (Column col : table.getBaseSchema()) {
            SelectListItem item;
            ColumnAssignment assign = assignmentByColName.get(col.getName().toLowerCase());
            if (assign != null) {
                if (col.isKey()) {
                    throw new SemanticException("primary key column cannot be updated: " + col.getName());
                }

                if (col.isAutoIncrement()) {
                    autoIncrementColumn = col;
                }

                if (col.isAutoIncrement() && assign.getExpr().getType() == NullType.NULL) {
                    nullExprInAutoIncrement = true;
                    break;
                }

                if (col.isGeneratedColumn()) {
                    throw new SemanticException("generated column cannot be updated: " + col.getName());
                }

                if (assign.getExpr() instanceof DefaultValueExpr) {
                    if (!col.isAutoIncrement()) {
                        assign.setExpr(TypeManager.addCastExpr(new StringLiteral(col.calculatedDefaultValue()),
                                col.getType()));
                    } else {
                        assign.setExpr(TypeManager.addCastExpr(new NullLiteral(), col.getType()));
                    }
                }

                item = new SelectListItem(assign.getExpr(), col.getName());
                selectList.addItem(item);
                assignColumnList.add(col);
            } else if (col.isGeneratedColumn()) {
                if (rowModeColumns != null && !rowModeColumns.contains(col.getName())) {
                    // The statement writes none of its inputs: publish fills it from the row, as it does them.
                    continue;
                }
                Expr expr = col.getGeneratedColumnExpr(table.getIdToColumn());
                item = new SelectListItem(expr, col.getName());
                mcToItem.put(col, item);
                selectList.addItem(item);
                assignColumnList.add(col);
            } else if (!updateStmt.usePartialUpdate() || col.isKey()
                    || (rowModeColumns != null && rowModeColumns.contains(col.getName()))) {
                // A row mode partial update writes an unset column of rowModeColumns with the value it read.
                item = new SelectListItem(new SlotRef(tableName, col.getName()), col.getName());
                selectList.addItem(item);
                assignColumnList.add(col);
            }
        }

        if (autoIncrementColumn != null && nullExprInAutoIncrement) {
            throw new SemanticException(
                    "AUTO_INCREMENT column: " + autoIncrementColumn.getName() + " must not be NULL");
        }

        /*
         * The Substitution here is needed because the generated column
         * needed to be re-calculated by the 'new value' of the ref column,
         * which is the specified expression in UPDATE statment.
         */
        for (Column column : table.getBaseSchema()) {
            if (!column.isGeneratedColumn()) {
                continue;
            }

            SelectListItem item = mcToItem.get(column);
            if (item == null) {
                // A generated column that a row mode partial update does not write.
                continue;
            }
            Expr orginExpr = item.getExpr();

            ExpressionAnalyzer.analyzeExpression(orginExpr, new AnalyzeState(),
                    new Scope(RelationId.anonymous(),
                            new RelationFields(
                                    table.getBaseSchema()
                                            .stream()
                                            .map(col -> new Field(col.getName(), col.getType(), tableName, null))
                                            .collect(Collectors.toList()))),
                    session);

            // check if all the expression refers are sepecfied in
            // partial update mode
            if (updateStmt.usePartialUpdate()) {
                List<SlotRef> checkSlots = Lists.newArrayList();
                orginExpr.collect(SlotRef.class, checkSlots);
                int matchCount = 0;
                if (checkSlots.size() != 0) {
                    for (SlotRef slot : checkSlots) {
                        Column refColumn = table.getColumn(slot.getColumnName());
                        for (Column assignColumn : assignColumnList) {
                            if (assignColumn.equals(refColumn)) {
                                ++matchCount;
                                break;
                            }
                        }
                    }
                }

                if (matchCount != checkSlots.size()) {
                    throw new SemanticException("All ref Column must be sepecfied in partial update mode");
                }
            }

            List<Expr> outputExprs = Lists.newArrayList();
            for (Column col : table.getBaseSchema()) {
                if (assignmentByColName.get(col.getName()) == null) {
                    outputExprs.add(null);
                } else {
                    outputExprs.add(assignmentByColName.get(col.getName()).getExpr());
                }
            }

            // sourceScope must be set null tableName for its Field in RelationFields
            // because we hope slotRef can not be resolved in sourceScope but can be
            // resolved in outputScope to force to replace the node using outputExprs.
            Scope sourceScope = new Scope(RelationId.anonymous(),
                    new RelationFields(table.getBaseSchema()
                            .stream()
                            .map(col -> new Field(col.getName(), col.getType(), null, null))
                            .collect(Collectors.toList())));

            // outputScope should be resolved for the column with assign expr in update statement.
            List<Field> fields = Lists.newArrayList();
            for (Column col : table.getBaseSchema()) {
                if (assignmentByColName.get(col.getName()) == null) {
                    fields.add(new Field(col.getName(), col.getType(), null, null));
                } else {
                    fields.add(new Field(col.getName(), col.getType(), tableName, null));
                }
            }
            Scope outputScope = new Scope(RelationId.anonymous(), new RelationFields(fields));

            RewriteAliasVisitor visitor = new RewriteAliasVisitor(sourceScope, outputScope, outputExprs, session);

            Expr expr = orginExpr.accept(visitor, null);

            item.setExpr(expr);
        }

        Relation relation = new TableRelation(tableName);
        if (updateStmt.getFromRelations() != null) {
            for (Relation r : updateStmt.getFromRelations()) {
                relation = new JoinRelation(null, relation, r, null, false);
            }
        }
        SelectRelation selectRelation =
                new SelectRelation(selectList, relation, updateStmt.getWherePredicate(), null, null);
        if (updateStmt.getCommonTableExpressions() != null) {
            updateStmt.getCommonTableExpressions().forEach(selectRelation::addCTERelation);
        }
        QueryStatement queryStatement = new QueryStatement(selectRelation);
        queryStatement.setIsExplain(updateStmt.isExplain(), updateStmt.getExplainLevel());
        new QueryAnalyzer(session).analyze(queryStatement);

        updateStmt.setTable(table);
        updateStmt.setQueryStatement(queryStatement);

        List<Expr> outputExpression = queryStatement.getQueryRelation().getOutputExpression();
        Preconditions.checkState(outputExpression.size() == assignColumnList.size());
        if (!updateStmt.usePartialUpdate()) {
            Preconditions.checkState(table.getBaseSchema().size() == assignColumnList.size());
        }
        List<Expr> castOutputExpressions = Lists.newArrayList();
        for (int i = 0; i < assignColumnList.size(); ++i) {
            Expr e = outputExpression.get(i);
            Column c = assignColumnList.get(i);
            castOutputExpressions.add(TypeManager.addCastExpr(e, c.getType()));
        }
        ((SelectRelation) queryStatement.getQueryRelation()).setOutputExpr(castOutputExpressions);
    }
}
