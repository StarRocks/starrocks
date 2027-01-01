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

import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PaimonTable;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.catalog.TableOperation;
import com.starrocks.common.Config;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReport;
import com.starrocks.common.FeConstants;
import com.starrocks.connector.paimon.PaimonUtils;
import com.starrocks.load.Load;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.ast.DeleteStmt;
import com.starrocks.sql.ast.JoinRelation;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.LoadStmt;
import com.starrocks.sql.ast.PartitionRef;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.Relation;
import com.starrocks.sql.ast.SelectList;
import com.starrocks.sql.ast.SelectListItem;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.TableRef;
import com.starrocks.sql.ast.TableRelation;
import com.starrocks.sql.ast.expression.BinaryPredicate;
import com.starrocks.sql.ast.expression.CompoundPredicate;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.InPredicate;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.IsNullPredicate;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.NullLiteral;
import com.starrocks.sql.ast.expression.Parameter;
import com.starrocks.sql.ast.expression.Predicate;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.ast.expression.VariableExpr;
import com.starrocks.sql.common.MetaUtils;
import com.starrocks.sql.common.TypeManager;
import com.starrocks.type.IntegerType;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.paimon.CoreOptions;
import org.jetbrains.annotations.NotNull;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class DeleteAnalyzer {
    private static final Logger LOG = LogManager.getLogger(DeleteAnalyzer.class);

    public static List<Predicate> replaceParameterInExpr(List<Predicate> deleteConditions) {
        List<Predicate> result = Lists.newArrayList();
        for (Predicate exprOrig : deleteConditions) {
            Predicate expr = (Predicate) exprOrig.clone();
            result.add(expr);
            if (expr instanceof BinaryPredicate) {
                BinaryPredicate binaryPredicate = (BinaryPredicate) expr;
                Expr rightExpr = binaryPredicate.getChild(1);
                if (rightExpr instanceof Parameter) {
                    binaryPredicate.setChild(1, getLiteralFromParameter((Parameter) rightExpr));
                }
            } else if (expr instanceof InPredicate) {
                InPredicate inPredicate = (InPredicate) expr;
                int inElementNum = inPredicate.getInElementNum();
                for (int i = 1; i <= inElementNum; i++) {
                    Expr child = inPredicate.getChild(i);
                    if (child instanceof Parameter) {
                        inPredicate.setChild(i, getLiteralFromParameter((Parameter) child));
                    }
                }
            }
        }
        return result;
    }

    @NotNull
    private static Expr getLiteralFromParameter(Parameter p) {
        Expr e = p.getExpr();
        if (e == null) {
            throw new SemanticException("Parameter is not set", p.getPos());
        }
        if (e instanceof VariableExpr) {
            Object value = ((VariableExpr) e).getValue();
            e = value == null ? new NullLiteral() : new StringLiteral(value.toString());
        }
        return e;
    }

    private static void analyzePredicate(Expr predicate, List<Predicate> deleteConditions) {
        if (predicate instanceof BinaryPredicate) {
            BinaryPredicate binaryPredicate = (BinaryPredicate) predicate;
            Expr leftExpr = binaryPredicate.getChild(0);
            if (!(leftExpr instanceof SlotRef)) {
                throw new SemanticException("Left expr of binary predicate should be column name", leftExpr.getPos());
            }
            Expr rightExpr = binaryPredicate.getChild(1);
            if (!(rightExpr instanceof LiteralExpr || rightExpr instanceof Parameter)) {
                throw new SemanticException("Right expr of binary predicate should be value", rightExpr.getPos());
            }
            deleteConditions.add(binaryPredicate);
        } else if (predicate instanceof CompoundPredicate) {
            CompoundPredicate compoundPredicate = (CompoundPredicate) predicate;
            if (compoundPredicate.getOp() != CompoundPredicate.Operator.AND) {
                throw new SemanticException("Compound predicate's op should be AND", predicate.getPos());
            }

            analyzePredicate(compoundPredicate.getChild(0), deleteConditions);
            analyzePredicate(compoundPredicate.getChild(1), deleteConditions);
        } else if (predicate instanceof IsNullPredicate) {
            IsNullPredicate isNullPredicate = (IsNullPredicate) predicate;
            Expr leftExpr = isNullPredicate.getChild(0);
            if (!(leftExpr instanceof SlotRef)) {
                throw new SemanticException("Left expr of is_null predicate should be column name", leftExpr.getPos());
            }
            deleteConditions.add(isNullPredicate);
        } else if (predicate instanceof InPredicate) {
            InPredicate inPredicate = (InPredicate) predicate;
            Expr leftExpr = inPredicate.getChild(0);
            if (!(leftExpr instanceof SlotRef)) {
                throw new SemanticException("Left expr of binary predicate should be column name", leftExpr.getPos());
            }
            int inElementNum = inPredicate.getInElementNum();
            int maxAllowedInElementNumOfDelete = Config.max_allowed_in_element_num_of_delete;
            if (inElementNum > maxAllowedInElementNumOfDelete) {
                throw new SemanticException("Element num of predicate should not be more than " +
                        maxAllowedInElementNumOfDelete, inPredicate.getPos());
            }
            for (int i = 1; i <= inElementNum; i++) {
                Expr expr = inPredicate.getChild(i);
                if (!(expr instanceof LiteralExpr || expr instanceof Parameter)) {
                    throw new SemanticException("Child of in predicate should be value", expr.getPos());
                }
            }
            deleteConditions.add(inPredicate);
        } else {
            throw new SemanticException("Where clause only supports compound predicate, binary predicate, " +
                    "is_null predicate and in predicate", predicate.getPos());
        }
    }

    private static String buildNonPrimaryKeyDeleteInfo(OlapTable table) {
        String keysTypeName;
        switch (table.getKeysType()) {
            case DUP_KEYS:
                keysTypeName = "Duplicate Key";
                break;
            case AGG_KEYS:
                keysTypeName = "Aggregate Key";
                break;
            case UNIQUE_KEYS:
                keysTypeName = "Unique Key";
                break;
            default:
                keysTypeName = table.getKeysType().name();
                break;
        }
        return "DELETE on " + keysTypeName + " table '" + table.getName() + "' writes delete predicates; "
                + "rows remain physically present and every read pays a merge-on-read cost until base "
                + "compaction runs. For bulk removal of whole partitions, prefer "
                + "ALTER TABLE ... TRUNCATE PARTITION, which drops data immediately. "
                + "If your workload issues DELETE frequently, consider switching to a Primary Key table, "
                + "which supports row-level deletes without merge-on-read. "
                + "(Disable this notice with FE config enable_non_primary_key_delete_warning=false.)";
    }

    private static void analyzeNonPrimaryKey(DeleteStmt deleteStatement) {
        PartitionRef partitionNames = deleteStatement.getPartitionNames();
        if (partitionNames != null) {
            if (partitionNames.isTemp()) {
                throw new SemanticException("Do not support deleting temp partitions", partitionNames.getPos());
            }
            List<String> names = partitionNames.getPartitionNames();
            if (names.isEmpty()) {
                throw new SemanticException("No partition specifed in partition lists", partitionNames.getPos());
            }
            // check if partition name is not empty string
            if (names.stream().anyMatch(entity -> Strings.isNullOrEmpty(entity))) {
                throw new SemanticException("there are empty partition name", partitionNames.getPos());
            }
        }

        if (deleteStatement.getUsingRelations() != null) {
            throw new SemanticException("Do not support `using` clause in non-primary table");
        }

        if (deleteStatement.getWherePredicate() == null) {
            throw new SemanticException("Where clause is not set");
        }

        if (deleteStatement.getCommonTableExpressions() != null) {
            throw new SemanticException("Do not support `with` clause in non-primary table");
        }

        List<Predicate> deleteConditions = Lists.newLinkedList();
        analyzePredicate(deleteStatement.getWherePredicate(), deleteConditions);
        deleteStatement.setDeleteConditions(deleteConditions);
    }

    private static void analyzeProperties(DeleteStmt deleteStmt, ConnectContext session) {
        Map<String, String> properties = deleteStmt.getProperties();
        properties.put(LoadStmt.MAX_FILTER_RATIO_PROPERTY,
                String.valueOf(session.getSessionVariable().getInsertMaxFilterRatio()));
        properties.put(LoadStmt.STRICT_MODE, String.valueOf(session.getSessionVariable().getEnableInsertStrict()));
        properties.put(LoadStmt.TIMEOUT_PROPERTY, String.valueOf(session.getSessionVariable().getInsertTimeoutS()));
    }

    /**
     * Analyze Iceberg table delete statement.
     * For Iceberg delete, we convert:
     *   DELETE FROM table WHERE condition
     * to:
     *   INSERT INTO iceberg_delete_sink
     *   SELECT _file, _pos FROM table WHERE condition
     */
    private static void analyzeIcebergTable(DeleteStmt deleteStatement, Table table, ConnectContext session) {
        deleteStatement.setTable(table);

        if (deleteStatement.getWherePredicate() == null) {
            throw new SemanticException("Delete must specify where clause to prevent full table delete");
        }
        if (deleteStatement.getPartitionNames() != null) {
            throw new SemanticException("Delete for Iceberg table do not support specifying partitions",
                    deleteStatement.getPartitionNames().getPos());
        }

        TableName tableName = TableName.fromTableRef(deleteStatement.getTableRef());
        // Create select list: SELECT _file, _pos, partition_col1, partition_col2, ...
        SelectList selectList = new SelectList();
        // Add _file column
        SlotRef filePathColumn = new SlotRef(tableName, IcebergTable.FILE_PATH);
        selectList.addItem(new SelectListItem(filePathColumn, IcebergTable.FILE_PATH));

        // Add _pos column
        SlotRef posColumn = new SlotRef(tableName, IcebergTable.ROW_POSITION);
        selectList.addItem(new SelectListItem(posColumn, IcebergTable.ROW_POSITION));

        // Add partition columns for shuffle
        List<Column> partitionColumns = table.getPartitionColumns().stream().filter(java.util.Objects::nonNull).toList();
        for (Column partitionCol : partitionColumns) {
            SlotRef partitionColumnRef = new SlotRef(tableName, partitionCol.getName());
            selectList.addItem(new SelectListItem(partitionColumnRef, partitionCol.getName()));
        }

        // Create table relation with WHERE predicate
        TableRelation tableRelation = new TableRelation(tableName);
        AnalyzerUtils.setIcebergWriteBranch(tableRelation, table, deleteStatement.getTargetBranch());
        Relation relation = tableRelation;
        if (deleteStatement.getUsingRelations() != null) {
            List<Relation> usingRelations = deleteStatement.getUsingRelations();
            for (int i = 0; i < usingRelations.size(); i++) {
                relation = new JoinRelation(null, relation, usingRelations.get(i), null,
                        deleteStatement.isLateralUsingRelation(i));
            }
            // a row joined to several USING rows must be deleted once, or the delete file counts it twice
            selectList.setIsDistinct(true);
        }
        SelectRelation selectRelation = new SelectRelation(
                selectList,
                relation,
                deleteStatement.getWherePredicate(),
                null,
                null
        );
        if (deleteStatement.getCommonTableExpressions() != null) {
            deleteStatement.getCommonTableExpressions().forEach(selectRelation::addCTERelation);
        }

        // Create query statement
        QueryStatement queryStatement = new QueryStatement(selectRelation);
        queryStatement.setIsExplain(deleteStatement.isExplain(), deleteStatement.getExplainLevel());

        // Analyze the query statement
        new QueryAnalyzer(session).analyze(queryStatement);
        deleteStatement.setQueryStatement(queryStatement);
    }

<<<<<<< HEAD
=======
    // Whether the rows a DELETE sends to the sink of primary key table |table| carry |column|: the sink finds the row by
    // the key columns and its partition by the partition columns, which are key columns or generated ones.
    public static boolean isDeleteColumn(OlapTable table, Column column) {
        return column.isKey() || column.isNameWithPrefix(FeConstants.GENERATED_PARTITION_COLUMN_PREFIX)
                || (column.isGeneratedColumn() && table.getPartitionColumnNames().contains(column.getName()));
    }

    // Whether a DELETE on primary key table |table| runs as an optimistic DELETE, deleting the rows it reads by their
    // positions, as the session asks. One that the statement or the table rules out fails and says why: running as a
    // last-write-wins DELETE instead would also delete a key upserted after the DELETE read it. As it never falls
    // back, DeletePlanner reads the answer from the session variable alone.
    private static boolean runsAsOptimisticDelete(OlapTable table, DeleteStmt deleteStatement, ConnectContext session) {
        if (!session.getSessionVariable().isEnableOptimisticDelete()) {
            return false;
        }
        String reason = null;
        if (!table.isCloudNativeTable()) {
            reason = "the table is not a shared-data table";
        } else if (session.getTxnId() != 0) {
            reason = "it runs in an explicit transaction";
        } else if (deleteStatement.getUsingRelations() != null
                || deleteStatement.getWherePredicate().contains(Subquery.class)) {
            // USING and subqueries read tables in scans of their own, this table too, which DeletePlanner does not
            // tell apart from the scan of the rows to delete.
            reason = "it has a USING clause or a subquery";
        } else if (table.getState() != OlapTable.OlapTableState.NORMAL || table.getIndexMetaIdToMeta().size() != 1) {
            // The positions belong to the tablets of the base index, and every index the DELETE writes must get it.
            reason = "the table has a rollup or is being altered";
        } else if (!table.getDoubleWritePartitions().isEmpty()) {
            reason = "partitions of the table are being double written";
        } else if (!Config.enable_virtual_columns) {
            reason = "virtual columns are disabled by the FE config enable_virtual_columns";
        } else if (hasColumnNamedAsPosition(table)) {
            reason = "a column of the table is named _tablet_id_, _rss_id_ or _row_id_, or was before a rename";
        }
        if (reason != null) {
            throw cannotRunOptimisticDelete(table.getName(), reason);
        }
        return true;
    }

    // The error of a DELETE on table |tableName| that cannot run as an optimistic DELETE, for |reason|.
    public static SemanticException cannotRunOptimisticDelete(String tableName, String reason) {
        return new SemanticException("DELETE on table %s cannot run as an optimistic DELETE: %s. Set %s to false to run it"
                + " as a last-write-wins DELETE", tableName, reason, SessionVariable.ENABLE_OPTIMISTIC_DELETE);
    }

    // Whether a column of |table| has the name of a position column, as its name or as its id, which keeps the name the
    // column had before a rename. The tablets get the columns of the rows to delete by their ids, so such a column
    // would be a second one of that name there, taken for the position column.
    private static boolean hasColumnNamedAsPosition(OlapTable table) {
        List<Column> columns = table.getBaseSchema();
        for (Column column : columns) {
            for (String position : POSITION_COLUMNS) {
                if (column.getName().equalsIgnoreCase(position)
                        || column.getColumnId().getId().equalsIgnoreCase(position)) {
                    return true;
                }
            }
        }
        return false;
    }

>>>>>>> cf8936187be ([BugFix][RB-1512] Fix constant arguments in streaming pre-aggregation, OR bloom filter pruning, array_sum folding and other wrong results (#76184))
    private static void analyzePaimonTable(DeleteStmt deleteStatement, PaimonTable paimonTable,
                                           ConnectContext session) {
        PaimonTable writeTarget = PaimonUtils.prepareDmlWriteTarget(
                paimonTable, session, deleteStatement.getTargetBranch(), "DELETE");
        if (writeTarget.getPrimaryKeyColumnNames().isEmpty()) {
            throw new SemanticException("Paimon DELETE is only supported for primary-key tables");
        }
        if (new CoreOptions(writeTarget.getNativeTable().options()).ignoreDelete()) {
            throw new SemanticException("Paimon DELETE is not supported when table option 'ignore-delete' is true");
        }
        if (deleteStatement.getPartitionNames() != null) {
            throw new SemanticException("Delete for Paimon table does not support specifying partitions",
                    deleteStatement.getPartitionNames().getPos());
        }
        if (deleteStatement.getUsingRelations() != null) {
            throw new SemanticException("Delete for Paimon table does not support `using` clause");
        }
        if (deleteStatement.getCommonTableExpressions() != null) {
            throw new SemanticException("Delete for Paimon table does not support `with` clause");
        }

        TableName tableName = TableName.fromTableRef(deleteStatement.getTableRef());
        List<Column> targetColumns = writeTarget.getFullSchema();
        SelectList selectList = new SelectList();
        for (Column col : targetColumns) {
            selectList.addItem(new SelectListItem(new SlotRef(tableName, col.getName()), col.getName()));
        }

        TableRelation tableRelation = new TableRelation(tableName);
        tableRelation.setTable(writeTarget);
        SelectRelation selectRelation = new SelectRelation(
                selectList,
                tableRelation,
                deleteStatement.getWherePredicate(),
                null,
                null
        );
        QueryStatement queryStatement = new QueryStatement(selectRelation);
        queryStatement.setIsExplain(deleteStatement.isExplain(), deleteStatement.getExplainLevel());
        new QueryAnalyzer(session).analyze(queryStatement);

        List<Expr> outputExprs = queryStatement.getQueryRelation().getOutputExpression();
        List<Expr> castOutputExprs = Lists.newArrayListWithCapacity(targetColumns.size());
        for (int i = 0; i < targetColumns.size(); i++) {
            castOutputExprs.add(TypeManager.addCastExpr(outputExprs.get(i), targetColumns.get(i).getType()));
        }
        ((SelectRelation) queryStatement.getQueryRelation()).setOutputExpr(castOutputExprs);
        ((SelectRelation) queryStatement.getQueryRelation()).setColumnOutputNames(
                targetColumns.stream().map(Column::getName).collect(Collectors.toList()));

        deleteStatement.setTable(writeTarget);
        deleteStatement.setQueryStatement(queryStatement);
    }


    public static void analyze(DeleteStmt deleteStatement, ConnectContext session) {
        analyzeProperties(deleteStatement, session);

        TableRef tableRef = deleteStatement.getTableRef();
        TableName tableName = TableName.fromTableRef(tableRef);
        Table table = AnalyzerUtils.resolveWriteTarget(session, tableName);
        MetaUtils.checkNotSupportCatalog(table, TableOperation.DELETE);

        // Handle Iceberg table delete
        if (table instanceof IcebergTable) {
            analyzeIcebergTable(deleteStatement, table, session);
            return;
        }

        // Handle Paimon table delete
        if (table instanceof PaimonTable paimonTable) {
            analyzePaimonTable(deleteStatement, paimonTable, session);
            return;
        }

        if (deleteStatement.getTargetBranch() != null) {
            throw new SemanticException("Only an Iceberg table can be written on a branch");
        }

        if (table instanceof MaterializedView) {
            String msg = String.format("The data of '%s' cannot be deleted because it is a materialized view," +
                    "and the data of materialized view must be consistent with the base table.", tableName.getTbl());
            throw new SemanticException(msg, tableName.getPos());
        }

        if (!(table instanceof OlapTable && ((OlapTable) table).getKeysType() == KeysType.PRIMARY_KEYS)) {
            // Such a DELETE runs as a DeleteMgr job that begins and commits a transaction of its own. Inside an
            // explicit transaction it would take effect at once, and ROLLBACK could not undo it.
            if (session.getTxnId() != 0) {
                ErrorReport.reportSemanticException(
                        ErrorCode.ERR_EXPLICIT_TXN_DELETE_ON_NON_PRIMARY_KEY_TABLE, table.getName());
            }
            if (table instanceof OlapTable && Config.enable_non_primary_key_delete_warning) {
                deleteStatement.setOkInfoMessage(buildNonPrimaryKeyDeleteInfo((OlapTable) table));
            }
            analyzeNonPrimaryKey(deleteStatement);
            return;
        }

        deleteStatement.setTable(table);
        if (deleteStatement.getWherePredicate() == null) {
            throw new SemanticException("Delete must specify where clause to prevent full table delete");
        }
        if (deleteStatement.getPartitionNames() != null) {
            throw new SemanticException("Delete for primary key table do not support specifying partitions",
                    deleteStatement.getPartitionNames().getPos());
        }

        SelectList selectList = new SelectList();
        for (Column col : table.getBaseSchema()) {
            SelectListItem item;
            if (isDeleteColumn((OlapTable) table, col)) {
                item = new SelectListItem(new SlotRef(tableName, col.getName()), col.getName());
            } else {
                continue;
            }
            selectList.addItem(item);
        }
        try {
            selectList.addItem(new SelectListItem(new IntLiteral(1, IntegerType.TINYINT), Load.LOAD_OP_COLUMN));
        } catch (Exception e) {
            throw new SemanticException("analyze delete failed", e);
        }

        Relation relation = new TableRelation(tableName);
        if (deleteStatement.getUsingRelations() != null) {
            List<Relation> usingRelations = deleteStatement.getUsingRelations();
            for (int i = 0; i < usingRelations.size(); i++) {
                relation = new JoinRelation(null, relation, usingRelations.get(i), null,
                        deleteStatement.isLateralUsingRelation(i));
            }
        }
        SelectRelation selectRelation =
                new SelectRelation(selectList, relation, deleteStatement.getWherePredicate(), null, null);
        if (deleteStatement.getCommonTableExpressions() != null) {
            deleteStatement.getCommonTableExpressions().forEach(selectRelation::addCTERelation);
        }
        QueryStatement queryStatement = new QueryStatement(selectRelation);
        queryStatement.setIsExplain(deleteStatement.isExplain(), deleteStatement.getExplainLevel());
        new QueryAnalyzer(session).analyze(queryStatement);
        deleteStatement.setQueryStatement(queryStatement);
    }
}
