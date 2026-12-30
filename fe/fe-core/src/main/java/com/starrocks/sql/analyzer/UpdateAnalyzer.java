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
import com.starrocks.catalog.Column;
import com.starrocks.catalog.DefaultExpr;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PaimonTable;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.paimon.PaimonUtils;
import com.starrocks.connector.paimon.PaimonWriteCapabilities;
import com.starrocks.qe.ConnectContext;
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
import com.starrocks.sql.common.WriteAssignment;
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
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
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
     * Build and validate the assignment map for external-table UPDATE statements (Iceberg, Paimon).
     */
    private static Map<String, ColumnAssignment> buildExternalUpdateAssignments(
            UpdateStmt updateStmt, Table table, TableName tableName, boolean rejectDuplicateAssignments) {
        if (updateStmt.getWherePredicate() == null) {
            throw new SemanticException("Update must specify where clause to prevent full table update");
        }
        Map<String, ColumnAssignment> assignmentByColName = new HashMap<>();
        for (ColumnAssignment assignment : updateStmt.getAssignments()) {
            String key = assignment.getColumn().toLowerCase(Locale.ROOT);
            ColumnAssignment previous = assignmentByColName.put(key, assignment);
            if (rejectDuplicateAssignments && previous != null) {
                throw new SemanticException("Duplicate assignment to column '%s'", assignment.getColumn());
            }
        }
        for (String colName : assignmentByColName.keySet()) {
            Column col = table.getColumn(colName);
            if (col == null) {
                throw new SemanticException("table '%s' does not have column '%s'", tableName.getTbl(), colName);
            }
            if (col.isHidden()) {
                throw new SemanticException("Updating metadata column '%s' is not allowed", colName);
            }
        }
        return assignmentByColName;
    }

    private static void appendExternalUpdateColumns(SelectList selectList, TableName tableName,
                                                    List<Column> dataColumns,
                                                    Map<String, ColumnAssignment> assignmentByColName,
                                                    BiFunction<Integer, Column, Expr> defaultExprResolver) {
        for (int i = 0; i < dataColumns.size(); i++) {
            Column col = dataColumns.get(i);
            ColumnAssignment assign = assignmentByColName.get(col.getName().toLowerCase(Locale.ROOT));
            if (assign != null) {
                Expr assignExpr = assign.getExpr();
                if (assignExpr instanceof DefaultValueExpr) {
                    assignExpr = defaultExprResolver.apply(i, col);
                }
                selectList.addItem(new SelectListItem(assignExpr, col.getName()));
            } else {
                selectList.addItem(new SelectListItem(new SlotRef(tableName, col.getName()), col.getName()));
            }
        }
    }

    /**
     * Shared query rewrite and analysis pipeline for external-table UPDATE statements (Iceberg, Paimon):
     * wraps the SELECT list + TableRelation + WHERE + optional WITH CTEs into a QueryStatement, analyzes it,
     * validates/casts the data columns, pins explicit output column names, and binds results onto UpdateStmt.
     */
    private static void analyzeExternalUpdateQuery(UpdateStmt updateStmt, Table writeTarget,
                                                   TableRelation tableRelation, SelectList selectList,
                                                   List<Column> dataColumns, int dataColumnStart,
                                                   BiConsumer<Integer, Expr> outputColumnValidator,
                                                   ConnectContext session) {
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

        QueryStatement queryStatement = new QueryStatement(selectRelation);
        queryStatement.setIsExplain(updateStmt.isExplain(), updateStmt.getExplainLevel());
        new QueryAnalyzer(session).analyze(queryStatement);

        List<Expr> outputExprs = queryStatement.getQueryRelation().getOutputExpression();
        List<Expr> castOutputExprs = Lists.newArrayList(outputExprs);
        WriteAssignment assignment = WriteAssignment.to(writeTarget);
        for (int i = 0; i < dataColumns.size(); i++) {
            int outputIdx = dataColumnStart + i;
            Expr expr = outputExprs.get(outputIdx);
            if (outputColumnValidator != null) {
                outputColumnValidator.accept(i, expr);
            }
            castOutputExprs.set(outputIdx, assignment.cast(expr, dataColumns.get(i).getType()));
        }
        ((SelectRelation) queryStatement.getQueryRelation()).setOutputExpr(castOutputExprs);

        // Pin SELECT list aliases as explicit output column names so the planner reads them via
        // getColumnOutputNames() instead of scope-derived names (which include hidden columns for Iceberg).
        ((SelectRelation) queryStatement.getQueryRelation()).setColumnOutputNames(
                selectList.getItems().stream()
                        .map(SelectListItem::getAlias)
                        .collect(Collectors.toList()));

        updateStmt.setTable(writeTarget);
        updateStmt.setQueryStatement(queryStatement);
    }

    /**
     * Analyze Iceberg table update statement.
     * For Iceberg update, we convert:
     *   UPDATE table SET col1=expr1, col2=expr2 WHERE condition
     * to:
     *   INSERT INTO iceberg_row_delta_sink
     *   SELECT _file, _pos, new_col1, new_col2, ...
     *   FROM table WHERE condition
     */
    private static void analyzeIcebergTable(UpdateStmt updateStmt, IcebergTable icebergTable,
                                            ConnectContext session) {
        if (icebergTable.getFormatVersion() != 2) {
            throw new SemanticException(
                    "UPDATE is only supported for Iceberg V2 tables, but table format version is "
                            + icebergTable.getFormatVersion());
        }
        if (updateStmt.getFromRelations() != null) {
            throw new SemanticException("Update for Iceberg table do not support `from` clause, use MERGE INTO instead");
        }

        TableName tableName = TableName.fromTableRef(updateStmt.getTableRef());
        Map<String, ColumnAssignment> assignmentByColName =
                buildExternalUpdateAssignments(updateStmt, icebergTable, tableName, false);

        // Reject partition column updates
        List<Column> partitionColumns = icebergTable.getPartitionColumns().stream()
                .filter(Objects::nonNull).toList();
        for (Column partitionCol : partitionColumns) {
            if (assignmentByColName.containsKey(partitionCol.getName().toLowerCase(Locale.ROOT))) {
                throw new SemanticException("Update for Iceberg table do not support updating partition column: "
                        + partitionCol.getName());
            }
        }

        // Build SELECT list: [_file, _pos, data_cols...]
        // Partition columns are already in data_cols and reused for partition shuffle; hidden metadata
        // columns (_file, _pos) stay only in the prefix and must not appear in the data section.
        SelectList selectList = new SelectList();
        selectList.addItem(new SelectListItem(new SlotRef(tableName, IcebergTable.FILE_PATH), IcebergTable.FILE_PATH));
        selectList.addItem(new SelectListItem(
                new SlotRef(tableName, IcebergTable.ROW_POSITION), IcebergTable.ROW_POSITION));

        List<Column> dataColumns = icebergTable.getBaseSchema().stream()
                .filter(col -> !col.isHidden())
                .toList();
        appendExternalUpdateColumns(selectList, tableName, dataColumns, assignmentByColName, (idx, col) -> {
            // Iceberg V2 does not support column default values (initial-default / write-default are V3 features)
            throw new SemanticException("DEFAULT value is not supported for Iceberg V2 tables");
        });

<<<<<<< HEAD
        TableRelation tableRelation = new TableRelation(tableName);
=======
        // V3 row lineage follows the data columns into the data file: an updated row keeps its _row_id, and a NULL
        // _last_updated_sequence_number makes it inherit the sequence number of this commit.
        if (v3RowDelta) {
            selectList.addItem(new SelectListItem(new SlotRef(tableName, IcebergTable.ROW_ID), IcebergTable.ROW_ID));
            selectList.addItem(new SelectListItem(NullLiteral.create(IntegerType.BIGINT),
                    IcebergTable.LAST_UPDATED_SEQUENCE_NUMBER));
        }

        // The planner shuffles on the file shuffle key and drops it before the sink
        List<Column> fileShuffleKeyColumns =
                IcebergFileShuffleKey.buildRowDeltaKeyColumns(icebergTable, session.getSessionVariable());
        for (Column keyColumn : fileShuffleKeyColumns) {
            selectList.addItem(new SelectListItem(new SlotRef(tableName, keyColumn.getName()), keyColumn.getName()));
        }

        TableRelation tableRelation = new TableRelation(tableName, fileShuffleKeyColumns);
>>>>>>> f6c998e35f7 ([Enhancement][RB-3341] Spread an Iceberg V2 UPDATE or MERGE INTO of few partitions over more sink drivers (#75929))
        AnalyzerUtils.setIcebergWriteBranch(tableRelation, icebergTable, updateStmt.getTargetBranch());
        analyzeExternalUpdateQuery(updateStmt, icebergTable, tableRelation, selectList, dataColumns, 2, null, session);
    }

    private static void analyzePaimonTable(UpdateStmt updateStmt, PaimonTable paimonTable,
                                           ConnectContext session) {
        PaimonTable writeTarget = PaimonUtils.prepareDmlWriteTarget(
                paimonTable, session, updateStmt.getTargetBranch(), "UPDATE");
        if (writeTarget.getPrimaryKeyColumnNames().isEmpty()) {
            throw new SemanticException("Paimon UPDATE is only supported for primary-key tables");
        }
        try {
            PaimonWriteCapabilities.validateRowLevelUpdate(writeTarget.getNativeTable());
        } catch (StarRocksConnectorException e) {
            throw new SemanticException(e.getMessage(), e);
        }
        if (updateStmt.getFromRelations() != null) {
            throw new SemanticException("Update for Paimon table does not support `from` clause");
        }

        TableName tableName = TableName.fromTableRef(updateStmt.getTableRef());
        Map<String, ColumnAssignment> assignmentByColName =
                buildExternalUpdateAssignments(updateStmt, writeTarget, tableName, true);

        List<String> primaryKeys = writeTarget.getPrimaryKeyColumnNames();
        List<String> partitionCols = writeTarget.getPartitionColumnNames();
        List<String> bucketKeys = ((FileStoreTable) writeTarget.getNativeTable()).schema().bucketKeys();
        List<String> sequenceFields = new CoreOptions(writeTarget.getNativeTable().options()).sequenceField();
        for (String colName : assignmentByColName.keySet()) {
            Column col = writeTarget.getColumn(colName);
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

        List<Column> targetColumns = writeTarget.getFullSchema();
        List<DataField> nativeFields = writeTarget.getNativeTable().rowType().getFields();
        SelectList selectList = new SelectList();
        appendExternalUpdateColumns(selectList, tableName, targetColumns, assignmentByColName, (idx, col) -> {
            DataField nativeField = nativeFields.get(idx);
            if (nativeField.defaultValue() != null) {
                throw new SemanticException("Paimon native default values are not supported for column '%s'; "
                        + "provide an explicit value", col.getName());
            }
            if (!nativeField.type().isNullable()) {
                throw new SemanticException("Column has no default value, column=%s", col.getName());
            }
            return TypeManager.addCastExpr(new NullLiteral(), col.getType());
        });

        TableRelation tableRelation = new TableRelation(tableName);
        tableRelation.setTable(writeTarget);
        analyzeExternalUpdateQuery(updateStmt, writeTarget, tableRelation, selectList, targetColumns, 0,
                (idx, expr) -> {
                    if (!nativeFields.get(idx).type().isNullable()
                            && (expr instanceof NullLiteral || expr.getType().isNull())) {
                        throw new SemanticException("Column '%s' does not allow NULL values",
                                targetColumns.get(idx).getName());
                    }
                },
                session);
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
            List<Relation> fromRelations = updateStmt.getFromRelations();
            for (int i = 0; i < fromRelations.size(); i++) {
                relation = new JoinRelation(null, relation, fromRelations.get(i), null,
                        updateStmt.isLateralFromRelation(i));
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
