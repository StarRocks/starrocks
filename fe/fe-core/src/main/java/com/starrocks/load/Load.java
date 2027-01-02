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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/load/Load.java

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

package com.starrocks.load;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Predicate;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.starrocks.alter.AlterJobV2;
import com.starrocks.alter.LakeTableSchemaChangeJob;
import com.starrocks.alter.SchemaChangeHandler;
import com.starrocks.authentication.AuthenticationMgr;
import com.starrocks.authorization.PrivilegeBuiltinConstants;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.Index;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorReport;
import com.starrocks.common.Pair;
import com.starrocks.common.StarRocksException;
import com.starrocks.load.loadv2.JobState;
import com.starrocks.load.routineload.RoutineLoadMetadata;
import com.starrocks.planner.DescriptorTable;
import com.starrocks.planner.SlotDescriptor;
import com.starrocks.planner.TupleDescriptor;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.AnalyzeState;
import com.starrocks.sql.analyzer.AstToSQLBuilder;
import com.starrocks.sql.analyzer.CreateSyncMVStmtAnalyzer;
import com.starrocks.sql.analyzer.ExpressionAnalyzer;
import com.starrocks.sql.analyzer.Field;
import com.starrocks.sql.analyzer.IndexAnalyzer;
import com.starrocks.sql.analyzer.PlannerMetaLocker;
import com.starrocks.sql.analyzer.RelationFields;
import com.starrocks.sql.analyzer.RelationId;
import com.starrocks.sql.analyzer.ResolvedAIFunctionDetector;
import com.starrocks.sql.analyzer.Scope;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.DataDescription;
import com.starrocks.sql.ast.ImportColumnDesc;
import com.starrocks.sql.ast.ImportMetadataStmt;
import com.starrocks.sql.ast.IndexDef;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.expression.BinaryPredicate;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.ast.expression.CastExpr;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprCastFunction;
import com.starrocks.sql.ast.expression.ExprSubstitutionMap;
import com.starrocks.sql.ast.expression.ExprSubstitutionVisitor;
import com.starrocks.sql.ast.expression.ExprToSql;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.FunctionParams;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.IsNullPredicate;
import com.starrocks.sql.ast.expression.LambdaArgument;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.NullLiteral;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.thrift.TBrokerScanRangeParams;
import com.starrocks.thrift.TFileFormatType;
import com.starrocks.thrift.TOpType;
import com.starrocks.thrift.TRoutineLoadMetaColumn;
import com.starrocks.type.ArrayType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.MapType;
import com.starrocks.type.StructType;
import com.starrocks.type.Type;
import com.starrocks.type.VarcharType;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static com.starrocks.catalog.DefaultExpr.isValidDefaultFunction;
import static com.starrocks.common.ErrorCode.ERR_EXPR_REFERENCED_COLUMN_NOT_FOUND;
import static com.starrocks.common.ErrorCode.ERR_MAPPING_EXPR_INVALID;
import static com.starrocks.common.ErrorCode.ERR_MISSING_DEPENDENCY_FOR_GENERATED_COLUMN;
import static com.starrocks.sql.common.UnsupportedException.unsupportedException;

public class Load {
    private static final Logger LOG = LogManager.getLogger(Load.class);
    public static final String VERSION = "v1";

    public static final String LOAD_OP_COLUMN = "__op";
    // Flexible partial update: the hidden per-row column-set id. A SMALLINT whose value indexes the load's
    // column-set dictionary (RowsetTxnMetaPB.distinct_column_sets on the BE), so that each row updates only the
    // columns it declares. Placed immediately before "__op", which stays the last column. Present only in a
    // flexible plan.
    public static final String LOAD_CSET_COLUMN = "__cset__";

    // load job meta
    private LoadErrorHub.Param loadErrorHubParam = new LoadErrorHub.Param();

    public Load() {
    }

    /**
     * Check merge condition string:
     * 1. should be a valid column name
     * 2. should not be bitmap/hll/percentile/json/varchar column
     * 3. should not be primary key
     * 4. table should be primary key model
     *
     * @param mergeCondition
     * @param table
     * @return
     * @throws StarRocksException
     */
    public static void checkMergeCondition(String mergeCondition, OlapTable table, List<Column> columns,
                                           boolean missAutoIncrementColumn) throws DdlException {
        if (mergeCondition == null || mergeCondition.isEmpty()) {
            return;
        }

        if (table.getKeysType() != KeysType.PRIMARY_KEYS) {
            throw new DdlException("Conditional update only support primary key table " + table.getName());
        }

        Optional<Column> conditionCol = columns.stream().filter(c -> c.getName().equalsIgnoreCase(mergeCondition)).findFirst();
        if (!conditionCol.isPresent()) {
            throw new DdlException("Merge condition column " + mergeCondition +
                    " does not exist. If you are doing partial update with condition update, please check condition column" +
                    " is in the given update columns. Otherwise please check condition column is in table " + table.getName());
        } else {
            if (conditionCol.get().isKey()) {
                throw new DdlException("Merge condition column " + mergeCondition
                        + " should not be primary key!");
            }
            if (missAutoIncrementColumn && conditionCol.get().isAutoIncrement()) {
                throw new DdlException("Merge condition column can not be auto increment column in partial update");
            }
            switch (conditionCol.get().getPrimitiveType()) {
                case CHAR:
                case VARCHAR:
                case PERCENTILE:
                case BITMAP:
                case FUNCTION:
                case BINARY:
                case VARBINARY:
                case JSON:
                case HLL:
                case UNKNOWN_TYPE:
                case INVALID_TYPE:
                case NULL_TYPE:
                    throw new DdlException("Merge condition column has invalid type maybe" +
                            " bitmap/hll/percentile/json/varchar!");
                default:
                    return;
            }
        }
    }

    /**
     * When doing schema change, there may have some 'shadow' columns, with prefix '__starrocks_shadow_' in
     * their names. These columns are invisible to user, but we need to generate data for these columns.
     * So we add column mappings for these column.
     * eg1:
     * base schema is (A, B, C), and B is under schema change, so there will be a shadow column: '__starrocks_shadow_B'
     * So the final column mapping should looks like: (A, B, C, __starrocks_shadow_B = substitute(B));
     */
    public static List<ImportColumnDesc> getSchemaChangeShadowColumnDesc(Table tbl, Map<String, Expr> columnExprMap) {
        List<ImportColumnDesc> shadowColumnDescs = Lists.newArrayList();
        for (Column column : tbl.getFullSchema()) {
            if (!column.isNameWithPrefix(SchemaChangeHandler.SHADOW_NAME_PREFIX)) {
                continue;
            }

            if (column.isGeneratedColumn()) {
                continue;
            }

            String originCol = Column.removeNamePrefix(column.getName());
            if (columnExprMap.containsKey(originCol)) {
                Expr mappingExpr = columnExprMap.get(originCol);
                if (mappingExpr != null) {
                    /*
                     * eg:
                     * (A, C) SET (B = func(xx))
                     * ->
                     * (A, C) SET (B = func(xx), __starrocks_shadow_B = func(xx))
                     */
                    ImportColumnDesc importColumnDesc = new ImportColumnDesc(column.getName(), mappingExpr);
                    shadowColumnDescs.add(importColumnDesc);
                } else {
                    /*
                     * eg:
                     * (A, B, C)
                     * ->
                     * (A, B, C) SET (__starrocks_shadow_B = B)
                     */
                    ImportColumnDesc importColumnDesc = new ImportColumnDesc(column.getName(),
                            new SlotRef(null, originCol));
                    shadowColumnDescs.add(importColumnDesc);
                }
            } else {
                /*
                 * There is a case that if user does not specify the related origin column, eg:
                 * COLUMNS (A, C), and B is not specified, but B is been modified.
                 * So B is a shadow column '__starrocks_shadow_B'.
                 * We can not just add a mapping function "__starrocks_shadow_B = substitute(B)",
                 * because StarRocks can not find column B.
                 * In this case, __starrocks_shadow_B can use its default value, so no need to add it to column mapping
                 */
                // do nothing
            }
        }
        return shadowColumnDescs;
    }

    public static ConnectContext createLoadConnectContext(String dbName) {
        ConnectContext connectContext = new ConnectContext();
        connectContext.setDatabase(dbName);
        connectContext.setQualifiedUser(AuthenticationMgr.ROOT_USER);
        connectContext.setCurrentUserIdentity(UserIdentity.ROOT);
        connectContext.setCurrentRoleIds(Sets.newHashSet(PrivilegeBuiltinConstants.ROOT_ROLE_ID));
        return connectContext;
    }

    /**
     * READ-lock the tables planning a load into {@code table} reads; see {@link PlannerMetaLocker#forLoad}.
     *
     * @param timeoutMs bound on the wait for all the locks together, or negative for none
     * @return the locker holding the locks, which the caller unlocks, or null when the wait timed out
     */
    public static PlannerMetaLocker lockTablesToPlan(Database db, OlapTable table, List<ImportColumnDesc> columnDescs,
                                                     Expr whereExpr, long timeoutMs) throws StarRocksException {
        List<Expr> exprs = Lists.newArrayList();
        addExprs(exprs, columnDescs, whereExpr);
        return lockToPlan(() -> PlannerMetaLocker.forLoad(createLoadConnectContext(db.getFullName()), db, table, exprs),
                timeoutMs);
    }

    /**
     * READ-lock {@code db} as a whole, and the dictionary tables of other databases that planning a Broker Load of
     * {@code fileGroups} into {@code tables} of {@code db} reads; see
     * {@link PlannerMetaLocker#forLoadUnderDatabaseLock}.
     *
     * @return the locker holding the locks, which the caller unlocks
     */
    public static PlannerMetaLocker lockDatabaseToPlan(Database db, List<OlapTable> tables,
                                                       List<BrokerFileGroup> fileGroups) throws StarRocksException {
        List<Expr> exprs = Lists.newArrayList();
        for (BrokerFileGroup fileGroup : fileGroups) {
            addExprs(exprs, fileGroup.getColumnExprList(), fileGroup.getWhereExpr());
        }
        return lockToPlan(() -> PlannerMetaLocker.forLoadUnderDatabaseLock(
                createLoadConnectContext(db.getFullName()), db, tables, exprs), -1);
    }

    private static void addExprs(List<Expr> exprs, List<ImportColumnDesc> columnDescs, Expr whereExpr) {
        if (columnDescs != null) {
            columnDescs.stream().map(ImportColumnDesc::getExpr).filter(Objects::nonNull).forEach(exprs::add);
        }
        if (whereExpr != null) {
            exprs.add(whereExpr);
        }
    }

    private static PlannerMetaLocker lockToPlan(Supplier<PlannerMetaLocker> newLocker, long timeoutMs)
            throws StarRocksException {
        long deadlineNs = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        for (int attempt = 1; ; attempt++) {
            PlannerMetaLocker locker = newLocker.get();
            try {
                if (timeoutMs < 0) {
                    locker.lock();
                } else if (!locker.tryLockUntil(deadlineNs)) {
                    return null;
                }
                return locker;
            } catch (StarRocksPlannerException e) {
                // A dictionary table was dropped or recreated before it was locked: resolve the names again rather than
                // fail the load, which would pause a routine load job.
                if (attempt == 3) {
                    throw new StarRocksException(e.getMessage(), e);
                }
            }
        }
    }

    public static List<ImportColumnDesc> getMaterializedShadowColumnDesc(Table tbl, String dbName, boolean analyze) {
        List<ImportColumnDesc> shadowColumnDescs = Lists.newArrayList();
        for (Column column : tbl.getFullSchema()) {
            if (!column.isGeneratedColumn()) {
                continue;
            }

            TableName tableName = new TableName(dbName, tbl.getName());

            ConnectContext connectContext = createLoadConnectContext(dbName);

            // If fe restart and execute the streamload, this re-analyze is needed.
            Expr expr = column.getGeneratedColumnExpr(tbl.getIdToColumn());
            // In case of spark load, we should get the unanalyzed expression
            if (analyze) {
                ExpressionAnalyzer.analyzeExpression(expr, new AnalyzeState(),
                        new Scope(RelationId.anonymous(), new RelationFields(
                                tbl.getBaseSchema().stream().map(col -> new Field(col.getName(),
                                                col.getType(), tableName, null))
                                        .collect(Collectors.toList()))), connectContext);
            }

            ImportColumnDesc importColumnDesc = new ImportColumnDesc(column.getName(), expr);
            shadowColumnDescs.add(importColumnDesc);
        }
        return shadowColumnDescs;
    }

    public static boolean tableSupportOpColumn(Table tbl) {
        return tbl instanceof OlapTable && ((OlapTable) tbl).getKeysType() == KeysType.PRIMARY_KEYS;
    }

    /*
     * used for spark load job
     * not init slot desc and analyze exprs
     */
    public static void initColumns(Table tbl, List<ImportColumnDesc> columnExprs,
                                   Map<String, Pair<String, List<String>>> columnToHadoopFunction)
            throws StarRocksException {
        initColumns(tbl, columnExprs, columnToHadoopFunction, null, null,
                null, null, null, false, false, Lists.newArrayList(), false);
    }

    /*
     * This function should be used for broker load v2.
     * And it must be called in same db lock when planing.
     * This function will do followings:
     * 1. fill the column exprs if user does not specify any column or column mapping.
     * 2. For not specified columns, check if they have default value.
     * 3. Add any shadow columns if have.
     * 4. validate hadoop functions
     * 5. init slot descs and expr map for load plan
     */
    public static void initColumns(Table tbl, List<ImportColumnDesc> columnExprs,
                                   Map<String, Pair<String, List<String>>> columnToHadoopFunction,
                                   Map<String, Expr> exprsByName, DescriptorTable descriptorTable, TupleDescriptor srcTupleDesc,
                                   Map<String, SlotDescriptor> slotDescByName, TBrokerScanRangeParams params,
                                   boolean needInitSlotAndAnalyzeExprs, boolean useVectorizedLoad,
                                   List<String> columnsFromPath, boolean isLoadJson) throws StarRocksException {
        initColumns(tbl, columnExprs, columnToHadoopFunction, exprsByName, descriptorTable,
                srcTupleDesc, slotDescByName, params, needInitSlotAndAnalyzeExprs, useVectorizedLoad,
                columnsFromPath, isLoadJson, false, null, null);
    }

    public static void initColumns(Table tbl, List<ImportColumnDesc> columnExprs,
                                   Map<String, Pair<String, List<String>>> columnToHadoopFunction,
                                   Map<String, Expr> exprsByName, DescriptorTable descriptorTable, TupleDescriptor srcTupleDesc,
                                   Map<String, SlotDescriptor> slotDescByName, TBrokerScanRangeParams params,
                                   boolean needInitSlotAndAnalyzeExprs, boolean useVectorizedLoad,
                                   List<String> columnsFromPath, boolean isLoadJson,
                                   boolean partialUpdate, String routineLoadSourceType) throws StarRocksException {
        initColumns(tbl, columnExprs, columnToHadoopFunction, exprsByName, descriptorTable,
                srcTupleDesc, slotDescByName, params, needInitSlotAndAnalyzeExprs, useVectorizedLoad,
                columnsFromPath, isLoadJson, partialUpdate, routineLoadSourceType, null);
    }

    // `metadata` carries the routine-load INCLUDE METADATA clause; each alias is appended as a hidden
    // source column, typed from the metadata kind and filled by the BE scanner from the message.
    public static void initColumns(Table tbl, List<ImportColumnDesc> columnExprs,
                                   Map<String, Pair<String, List<String>>> columnToHadoopFunction,
                                   Map<String, Expr> exprsByName, DescriptorTable descriptorTable, TupleDescriptor srcTupleDesc,
                                   Map<String, SlotDescriptor> slotDescByName, TBrokerScanRangeParams params,
                                   boolean needInitSlotAndAnalyzeExprs, boolean useVectorizedLoad,
                                   List<String> columnsFromPath, boolean isLoadJson,
                                   boolean partialUpdate, String routineLoadSourceType,
                                   ImportMetadataStmt metadata) throws StarRocksException {
        initColumns(tbl, columnExprs, columnToHadoopFunction, exprsByName, descriptorTable,
                srcTupleDesc, slotDescByName, params, needInitSlotAndAnalyzeExprs, useVectorizedLoad,
                columnsFromPath, isLoadJson, partialUpdate, false, routineLoadSourceType, metadata);
    }

    // `flexible`: the load is a flexible partial update (see checkFlexiblePartialUpdate), so the source tuple
    // also carries the hidden per-row column-set id LOAD_CSET_COLUMN.
    public static void initColumns(Table tbl, List<ImportColumnDesc> columnExprs,
                                   Map<String, Pair<String, List<String>>> columnToHadoopFunction,
                                   Map<String, Expr> exprsByName, DescriptorTable descriptorTable, TupleDescriptor srcTupleDesc,
                                   Map<String, SlotDescriptor> slotDescByName, TBrokerScanRangeParams params,
                                   boolean needInitSlotAndAnalyzeExprs, boolean useVectorizedLoad,
                                   List<String> columnsFromPath, boolean isLoadJson,
                                   boolean partialUpdate, boolean flexible, String routineLoadSourceType,
                                   ImportMetadataStmt metadata) throws StarRocksException {
        // check mapping column exist in schema
        // !! all column mappings are in columnExprs !!
        Set<String> importColumnNames = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
        Set<String> mappingColumnNames = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
        Set<String> mappingColumnRef = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
        for (ImportColumnDesc importColumnDesc : columnExprs) {
            String columnName = importColumnDesc.getColumnName();

            if (tbl.getColumns().size() != 0 && tbl.getColumn(columnName) != null
                    && tbl.getColumn(columnName).isGeneratedColumn()) {
                throw new InvalidLoadColumnMappingException("generated column: " + columnName + " can not be specified");
            }

            if (importColumnDesc.isColumn()) {
                if (importColumnNames.contains(columnName)) {
                    throw new InvalidLoadColumnMappingException("Duplicate column: " + columnName);
                }
                importColumnNames.add(columnName);
                continue;
            } else {
                Expr expr = importColumnDesc.getExpr();
                List<SlotRef> slots = Lists.newArrayList();
                expr.collect(SlotRef.class, slots);
                for (SlotRef slot : slots) {
                    mappingColumnRef.add(slot.getColumnName());
                }
                // replace_value is rewritten to read the column it computes (transformHadoopFunctionExpr), which its
                // SlotRefs do not show. A flexible partial update keeps a mapped column a source field only when a
                // mapping reads it, so the column is counted as read.
                if (flexible && expr instanceof FunctionCallExpr
                        && ((FunctionCallExpr) expr).getFunctionName().equalsIgnoreCase(FunctionSet.REPLACE_VALUE)) {
                    mappingColumnRef.add(columnName);
                }
            }

            if (mappingColumnNames.contains(columnName)) {
                throw new InvalidLoadColumnMappingException("Duplicate column mapping: " + columnName);
            }

            if (tbl.getColumn(columnName) == null && !columnName.equals(Load.LOAD_OP_COLUMN)) {
                throw new InvalidLoadColumnMappingException("Mapping column is not in table. column: " + columnName);
            }
            mappingColumnNames.add(columnName);
        }

        for (String refName : mappingColumnRef) {
            Column refColumn = tbl.getColumn(refName);
            if (refColumn == null) {
                continue;
            }

            if (refColumn.isGeneratedColumn()) {
                throw new InvalidLoadColumnMappingException("Mapping column can not ref generated column: " + refName);
            }
        }

        // We make a copy of the columnExprs so that our subsequent changes
        // to the columnExprs will not affect the original columnExprs. Routine load mutates the mapping
        // list in place (appends metadata-alias columns, __op reset), so it needs a deep copy; otherwise
        // SHOW CREATE ROUTINE LOAD -- which renders the job's shared ImportColumnDesc/Expr objects --
        // would display the mutated list instead of the user's original COLUMNS text.
        List<ImportColumnDesc> copiedColumnExprs = routineLoadSourceType != null
                ? RoutineLoadMetadata.deepCopyColumnDescs(columnExprs) : Lists.newArrayList(columnExprs);

        // If user does not specify the file field names, generate it by using base schema of table.
        // So that the following process can be unified
        boolean specifyFileFieldNames = copiedColumnExprs.stream().anyMatch(p -> p.isColumn());
        // The columns of the table as a flexible partial update takes them: those of the base schema. getColumn also
        // finds a virtual column (_tablet_id_), and a field of such a name is a temporary source field, read only when
        // a mapping reads it.
        Map<String, Column> flexibleBaseColumns = Maps.newTreeMap(String.CASE_INSENSITIVE_ORDER);
        if (flexible) {
            // A flexible partial update takes every column of the table from the JSON key of its name, as the table
            // spells it, whatever the columns list names: the list only adds mappings and the source fields they read
            // that are not columns of the table. So a plain entry for a table column is dropped, and the column is read
            // under the table's name like the others. A column a mapping computes is a source field only when a mapping
            // reads it, so a key named after it alone is not read.
            tbl.getBaseSchema().forEach(column -> flexibleBaseColumns.put(column.getName(), column));
            copiedColumnExprs.removeIf(
                    desc -> desc.isColumn() && flexibleBaseColumns.containsKey(desc.getColumnName()));
            for (Column column : tbl.getBaseSchema()) {
                String name = column.getName();
                if (column.isGeneratedColumn() || column.isAutoIncrement()
                        || (mappingColumnNames.contains(name) && !mappingColumnRef.contains(name))) {
                    continue;
                }
                copiedColumnExprs.add(new ImportColumnDesc(name));
            }
        } else if (!specifyFileFieldNames) {
            List<Column> columns = tbl.getBaseSchema();
            for (Column column : columns) {
                if (!column.isGeneratedColumn() && !column.isAutoIncrement()) {
                    ImportColumnDesc columnDesc = new ImportColumnDesc(column.getName());
                    copiedColumnExprs.add(columnDesc);
                }
            }
        }

        if (tableSupportOpColumn(tbl)) {
            boolean found = false;
            for (ImportColumnDesc c : copiedColumnExprs) {
                if (c.getColumnName().equals(Load.LOAD_OP_COLUMN)) {
                    found = true;
                    // change string literal to tinyint enum
                    Expr expr = c.getExpr();
                    if (expr != null && expr instanceof LiteralExpr) {
                        if (expr instanceof StringLiteral) {
                            // convert string "upsert" & "delete" to tinyint enum value
                            StringLiteral opstr = (StringLiteral) c.getExpr();
                            String ops = opstr.getStringValue().toLowerCase();
                            int op = 0;
                            if (ops.equals("upsert")) {
                                op = TOpType.UPSERT.getValue();
                            } else if (ops.equals("delete")) {
                                op = TOpType.DELETE.getValue();
                            } else {
                                throw new AnalysisException("load op type string not supported: " + ops);
                            }
                            c.reset(Load.LOAD_OP_COLUMN, new IntLiteral(op));
                        } else if (!(expr instanceof IntLiteral)) {
                            throw new AnalysisException("const load op type column should only be upsert(0)/delete(1)");
                        }
                    }
                    LOG.info("load __op column expr: " + (expr != null ? ExprToSql.toSql(expr) : "null"));
                    break;
                }
            }
            if (!found) {
                // stream load and broker load will automatically check __op field in json object if:
                // 1. stream load and broker load using json
                // 2. __op is not specified
                copiedColumnExprs.add(new ImportColumnDesc(Load.LOAD_OP_COLUMN,
                        isLoadJson ? null : new IntLiteral(TOpType.UPSERT.getValue())));
            }
        }

        // Build the metadata bindings from the INCLUDE METADATA clause (routine load only): each alias is
        // a hidden bare source column the BE scanner fills from the message metadata, appended last so it
        // sits after the jsonpath-covered columns. metaByName keys by alias for the typing/emit below.
        List<RoutineLoadMetadata.StreamMetaBinding> metaBindings = Lists.newArrayList();
        Map<String, RoutineLoadMetadata.StreamMetaBinding> metaByName =
                Maps.newTreeMap(String.CASE_INSENSITIVE_ORDER);
        if (routineLoadSourceType != null && metadata != null) {
            metaBindings = RoutineLoadMetadata.bindingsFromMetadata(metadata, routineLoadSourceType);
            for (RoutineLoadMetadata.StreamMetaBinding b : metaBindings) {
                // An alias equal to a destination-table column would be typed from the table (not as
                // metadata) below; reject it here, where the table is available (CREATE/ALTER validation
                // runs without the table).
                if (tbl != null && tbl.getColumn(b.hiddenName) != null) {
                    throw new DdlException("INCLUDE METADATA alias '" + b.hiddenName
                            + "' collides with a column of table " + tbl.getName());
                }
                metaByName.put(b.hiddenName, b);
                copiedColumnExprs.add(new ImportColumnDesc(b.hiddenName));
            }
        }
        // Flexible partial update: declare the hidden per-row column-set id as a source field, like "__op".
        // The json scanner does not read it from the data; it fills it with the id of the set of columns
        // present in each row. The destination slot of the same name maps to it.
        if (flexible) {
            copiedColumnExprs.add(new ImportColumnDesc(Load.LOAD_CSET_COLUMN, null));
        }

        // generate a map for checking easily
        // columnExprMap should be case insensitive map, because column list in load sql is case insensitive.
        // for such case:
        //     columns(k1)
        //     set (K1 = k1 * 2)
        // the following 2 loops will make sure (K1 = k1 * 2) will replace (k1)
        Map<String, Expr> columnExprMap = Maps.newTreeMap(String.CASE_INSENSITIVE_ORDER);
        // first put all the columns in column list to columnExprMap
        for (ImportColumnDesc importColumnDesc : copiedColumnExprs) {
            if (importColumnDesc.isColumn()) {
                columnExprMap.put(importColumnDesc.getColumnName(), importColumnDesc.getExpr());
            }
        }
        // second put all the columns in set list to columnExprMap,
        // so that we can make sure the set expr will exist in columnExprMap, if the column appears in both set list and column list
        for (ImportColumnDesc importColumnDesc : copiedColumnExprs) {
            if (!importColumnDesc.isColumn()) {
                columnExprMap.put(importColumnDesc.getColumnName(), importColumnDesc.getExpr());
            }
        }

        // partial update do not check default value
        if (!partialUpdate) {
            // check default value
            for (Column column : tbl.getBaseSchema()) {
                String columnName = column.getName();
                if (columnExprMap.containsKey(columnName)) {
                    continue;
                }
                Column.DefaultValueType defaultValueType = column.getDefaultValueType();
                if (defaultValueType == Column.DefaultValueType.NULL && !column.isAllowNull() && !column.isAutoIncrement()
                        && !column.isGeneratedColumn()) {
                    throw new InvalidLoadColumnMappingException("Column has no default value. column: " + columnName);
                }
            }
        }

        String dbName = "";
        if (GlobalStateMgr.getCurrentState().getLocalMetastore().getIdToDb() != null) {
            for (Map.Entry<Long, Database> entry : GlobalStateMgr.getCurrentState().getLocalMetastore().getIdToDb().entrySet()) {
                Database db = entry.getValue();
                if (GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tbl.getId()) != null) {
                    dbName = db.getFullName();
                }
            }
        }

        copiedColumnExprs.addAll(getMaterializedShadowColumnDesc(tbl, dbName, true));
        // get shadow column desc when table schema change
        copiedColumnExprs.addAll(getSchemaChangeShadowColumnDesc(tbl, columnExprMap));

        // validate hadoop functions
        if (columnToHadoopFunction != null && !columnToHadoopFunction.isEmpty()) {
            Map<String, String> columnNameMap = Maps.newTreeMap(String.CASE_INSENSITIVE_ORDER);
            for (ImportColumnDesc importColumnDesc : copiedColumnExprs) {
                if (importColumnDesc.isColumn()) {
                    columnNameMap.put(importColumnDesc.getColumnName(), importColumnDesc.getColumnName());
                }
            }
            for (Entry<String, Pair<String, List<String>>> entry : columnToHadoopFunction.entrySet()) {
                String mappingColumnName = entry.getKey();
                Column mappingColumn = tbl.getColumn(mappingColumnName);
                Pair<String, List<String>> function = entry.getValue();
                try {
                    DataDescription.validateMappingFunction(function.first, function.second, columnNameMap,
                            mappingColumn, false);
                } catch (AnalysisException e) {
                    throw new DdlException(e.getMessage());
                }
            }
        }

        if (!needInitSlotAndAnalyzeExprs) {
            return;
        }

        // The following scenarios need to use varchar
        // 1. Column from path.
        //    The data from path is varchar type.
        // 2. Column exists in both schema and expr args.
        //    Can not determine whether to use the type in the schema or the type inferred from expr
        //    example: c1 is INT in schema, mapping expr is c1 = year(c1), c1's type in source file is DATETIME.
        //             c1 is VARCHAR, c0 is INT, mapping expr is c0 = c1 + 1, c1's type in source file is VARCHAR.
        // varcharColumns is columns that should be varchar type in those scenarios above when plan.
        Set<String> varcharColumns = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
        Set<String> pathColumns = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
        if (columnsFromPath != null) {
            pathColumns.addAll(columnsFromPath);
            varcharColumns.addAll(columnsFromPath);
        }
        Set<String> exprArgsColumns = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
        for (ImportColumnDesc importColumnDesc : copiedColumnExprs) {
            if (importColumnDesc.isColumn()) {
                continue;
            }

            List<SlotRef> slots = Lists.newArrayList();
            importColumnDesc.getExpr().collect(SlotRef.class, slots);
            for (SlotRef slot : slots) {
                String slotColumnName = slot.getColumnName();
                exprArgsColumns.add(slotColumnName);
            }
        }

        // Hidden source-metadata columns have a fixed type assigned below; exclude them from expr-driven
        // type inference (replaceSrcSlotDescType) so a MAP/INT/BIGINT metadata slot keeps its type.
        for (ImportColumnDesc importColumnDesc : copiedColumnExprs) {
            if (importColumnDesc.isColumn() && metaByName.containsKey(importColumnDesc.getColumnName())) {
                varcharColumns.add(importColumnDesc.getColumnName());
            }
        }

        Set<String> flexibleUnwritableColumns = flexible ? getFlexibleUnwritableColumns(tbl, columnExprs)
                : Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);

        // init slot desc add expr map, also transform hadoop functions
        // if use vectorized load, set src slot desc type with starrocks schema if source column is in starrocks table
        // else set varchar firstly, and try to set specific type later after expr analyzed.
        for (ImportColumnDesc importColumnDesc : copiedColumnExprs) {
            // make column name case match with real column name
            String columnName = importColumnDesc.getColumnName();
            Column tblColumn = flexible ? flexibleBaseColumns.get(columnName) : tbl.getColumn(columnName);
            String realColName = (tblColumn == null ? columnName : tblColumn.getName());
            if (importColumnDesc.getExpr() != null) {
                Expr expr = transformHadoopFunctionExpr(tbl, realColName, importColumnDesc.getExpr());
                exprsByName.put(realColName, expr);
            } else {
                SlotDescriptor slotDesc = descriptorTable.addSlotDescriptor(srcTupleDesc);
                if (useVectorizedLoad) {
                    if (tblColumn != null) {
                        if (pathColumns.contains(columnName) || exprArgsColumns.contains(columnName)
                                || flexibleUnwritableColumns.contains(columnName)) {
                            // columns from path or columns in expr args should be parsed as varchar type.
                            // So is a column a flexible partial update cannot write: no destination copies this
                            // slot, it only lets the json scanner see the key and reject the row that names it.
                            slotDesc.setType(VarcharType.VARCHAR);
                            slotDesc.setColumn(new Column(columnName, VarcharType.VARCHAR));
                            varcharColumns.add(columnName);
                        } else {
                            // in vectorized load:
                            // columns from files like orc files should be parsed as the type in table schema
                            slotDesc.setType(tblColumn.getType());
                            slotDesc.setColumn(new Column(columnName, tblColumn.getType()));
                        }
                        slotDesc.setIsMaterialized(importColumnDesc.isMaterialized());
                    } else if (columnName.equals(Load.LOAD_OP_COLUMN)) {
                        // to support auto mapping, the new grammer for compatible with existing load tool.
                        // columns:pk,col1,col2,__op equals to columns:srccol0,srccol1,srccol2,srccol3,pk=srccol0,col1=srccol1,col2=srccol2,__op=srccol3
                        // columns:pk,__op,col1,col2 equals to columns:srccol0,srccol1,srccol2,srccol3,pk=srccol0,__op=srccol1,col1=srccol2,col2=srccol3
                        // columns:__op,pk,col1,col2 equals to columns:srccol0,srccol1,srccol2,srccol3,__op=srccol0,pk=srccol1,col1=srccol2,col2=srccol3
                        slotDesc.setType(IntegerType.TINYINT);
                        slotDesc.setColumn(new Column(columnName, IntegerType.TINYINT));
                        slotDesc.setIsMaterialized(true);
                    } else if (metaByName.containsKey(columnName)) {
                        // Hidden source-metadata column (from the INCLUDE METADATA clause). Fix the type
                        // (INT/BIGINT/VARCHAR/MAP) here, before expression analysis, so element_at() over a
                        // HEADERS alias sees a MAP child.
                        Type metaType = metaByName.get(columnName).type;
                        slotDesc.setType(metaType);
                        slotDesc.setColumn(new Column(columnName, metaType));
                        slotDesc.setIsMaterialized(true);
                    } else if (flexible && columnName.equals(Load.LOAD_CSET_COLUMN)) {
                        // The hidden per-row column-set id of a flexible partial update, filled by the json
                        // scanner.
                        slotDesc.setType(IntegerType.SMALLINT);
                        slotDesc.setColumn(new Column(columnName, IntegerType.SMALLINT));
                        slotDesc.setIsMaterialized(true);
                    } else {
                        slotDesc.setType(VarcharType.VARCHAR);
                        slotDesc.setColumn(new Column(columnName, VarcharType.VARCHAR));
                        // Will check mapping expr has this slot or not later
                        slotDesc.setIsMaterialized(false);
                    }
                    // FileScanNode will set all slot nullable, it check null in OlapTableSink if
                    // dest table column is not null
                    slotDesc.setIsNullable(true);
                } else {
                    slotDesc.setType(VarcharType.VARCHAR);
                    slotDesc.setColumn(new Column(columnName, VarcharType.VARCHAR));
                    // ISSUE A: src slot should be nullable even if the column is not nullable.
                    // because src slot is what we read from file, not represent to real column value.
                    // If column is not nullable, error will be thrown when filling the dest slot,
                    // which is not nullable.
                    slotDesc.setIsNullable(true);
                    slotDesc.setIsMaterialized(true);
                }
                params.addToSrc_slot_ids(slotDesc.getId().asInt());
                slotDescByName.put(columnName, slotDesc);
            }
        }

        // Emit a TRoutineLoadMetaColumn for each hidden metadata slot so the BE scanner fills it from the
        // message metadata by slot id (never by name, so payload fields are not shadowed).
        for (RoutineLoadMetadata.StreamMetaBinding b : metaBindings) {
            SlotDescriptor metaSlot = slotDescByName.get(b.hiddenName);
            if (metaSlot == null) {
                continue;
            }
            TRoutineLoadMetaColumn metaDesc = new TRoutineLoadMetaColumn();
            metaDesc.setSlot_id(metaSlot.getId().asInt());
            metaDesc.setKind(RoutineLoadMetadata.toTStreamSourceMetaKind(b.kind));
            params.addToStream_source_meta_columns(metaDesc);
        }

        /*
         * The extension column of the materialized view is added to the expression evaluation of load
         * To avoid nested expressions. eg : column(a, tmp_c, c = expr(tmp_c)) ,
         * __starrocks_materialized_view_bitmap_union_c need be analyzed after exprsByName
         * So the columns of the materialized view are stored separately here
         */
        Map<String, Expr> mvDefineExpr = Maps.newHashMap();
        for (Column column : tbl.getFullSchema()) {
            if (column.getDefineExpr() != null) {
                mvDefineExpr.put(column.getName(), column.getDefineExpr());
            }
        }

        if (dbName != null && !dbName.isEmpty()) {
            ConnectContext.get().setDatabase(dbName);
        }

        LOG.debug("slotDescByName: {}, exprsByName: {}, mvDefineExpr: {}", slotDescByName, exprsByName, mvDefineExpr);

        // analyze all exprs
        // If use vectorized load, try analyze source column type that is not in starrocks table
        // 1. analyze all exprs using varchar type for source columns that are not in starrocks table.
        // 2. replace src slot desc with cast return type after expr analyzed.
        //    If more than one, choose last one except VARCHAR.
        // 3. reanalyze all exprs using new type, and be will transform data from orig data type directly.
        //
        // Column type rules:
        // 1. Column only exists in the schema, directly use the type in the schema.
        // 2. Column only exists in mapping expr args, use the type inferred from expr. If more than one, choose last one except VARCHAR.
        // 3. Column exists in both schema and expr args, use VARCHAR.
        // 4. Column from path, use VARCHAR.
        //
        // Example:
        // CREATE TABLE `expr_test` (
        //    `k1`   DATE,
        //    `k4`   INT,
        //    `k5`   INT,
        //    `k20`  CHAR(20),
        //    `k21`  INT,
        //    `k22`  VARCHAR(20)
        // );
        //
        // LOAD LABEL label0 (
        //    DATA INFILE("hdfs://host:port/path/k5=2021-03-01/file0")
        //    INTO TABLE expr_test
        //    FORMAT AS "orc"
        //    (k1,k2,k3,k4)
        //    COLUMNS FROM PATH AS (k5)
        //    SET (k21=year(k2), k20=k2, k22=substr(k3,1,3), k4=year(k4))
        // ) WITH BROKER broker0;
        //
        // k1: k1 is in expr_test table, uses DATE type. (Rule 1)
        // k2: after exprs are analyzed, k21=year(CAST k2 as DATETIME), k20=SlotRef(k2 as VARCHAR),
        //     k2 maybe DATETIME or VARCHAR type.
        //     If more than one, choose last one except VARCHAR, so replace k2 VARCHAR type with DATETIME. (Rule 2)
        // k3: after exprs are analyzed, k22=substr(SlotRef(k3 as VARCHAR),1,3)), so k3 uses VARCHAR type same as before. (Rule 2)
        // k4: exists in both schema and expr args, so type is VARCHAR. (Rule 3)
        // k5: The data from path is varchar type. so type is VARCHAR. (Rule 4)
        //
        // If use old load, analyze all exprs using varchar type.
        if (useVectorizedLoad) {
            // 1. analyze all exprs using varchar type
            Map<String, Expr> copiedExprsByName = Maps.newHashMap(exprsByName);
            Map<String, Expr> copiedMvDefineExpr = Maps.newHashMap(mvDefineExpr);
            analyzeMappingExprs(tbl, descriptorTable, srcTupleDesc, copiedExprsByName, copiedMvDefineExpr,
                    slotDescByName, useVectorizedLoad);

            // 2. replace src slot desc with cast return type after expr analyzed
            replaceSrcSlotDescType(tbl, copiedExprsByName, srcTupleDesc, varcharColumns);
        }

        // 3. reanalyze all exprs using new type in vectorized load or using varchar in old load
        analyzeMappingExprs(tbl, descriptorTable, srcTupleDesc, exprsByName, mvDefineExpr, slotDescByName, useVectorizedLoad);
        if (flexible) {
            settleFlexibleSourceSlots(params, slotDescByName, exprsByName, flexibleBaseColumns,
                    flexibleUnwritableColumns);
        }
        LOG.debug("after init column, exprMap: {}", exprsByName);
    }

    /**
     * Settles the source slots of a flexible partial update once the mappings are analyzed. The slots were chosen and
     * typed from the expressions as written, and the analysis may simplify a reference away (if(false, src, 7) to 7).
     * The JSON scanner matches a key against the exact name of a slot, and rejects a row that carries the key of a
     * materialized slot that no destination takes: that is how a row naming a column the load cannot write is refused.
     * So:
     * <ul>
     * <li>a temporary field, a field of the columns parameter that is no column of the table, keeps the name the
     * parameter declares it with. A mapping binds it case-insensitively, and replaceSrcSlotDescType renames the slot
     * after the reference when it adds a cast (SRC + 1 for the field src), after which the scanner would look for the
     * key SRC. It is materialized only when an analyzed expression still reads it;</li>
     * <li>the source of a column a mapping computes is materialized only when an analyzed expression still reads it
     * (c3=if(false, c3, 7)): nothing copies it into the column;</li>
     * <li>a column written from its key that no analyzed expression reads is read as the table types it, as a column
     * no mapping names. A reference had it read as text, which re-parses a JSON string as JSON.</li>
     * </ul>
     * A column the load cannot write keeps its slot, so that the scanner rejects a row that carries its key.
     */
    private static void settleFlexibleSourceSlots(TBrokerScanRangeParams params,
                                                  Map<String, SlotDescriptor> slotDescByName,
                                                  Map<String, Expr> exprsByName, Map<String, Column> baseColumns,
                                                  Set<String> unwritableColumns) {
        // The analysis rebuilds each SlotRef with the id of the slot it reads (ScalarOperatorToExpr).
        Set<Integer> readSlotIds = Sets.newHashSet();
        for (Expr expr : exprsByName.values()) {
            List<SlotRef> slotRefs = Lists.newArrayList();
            expr.collect(SlotRef.class, slotRefs);
            for (SlotRef slotRef : slotRefs) {
                if (slotRef.getDesc() != null) {
                    readSlotIds.add(slotRef.getSlotId().asInt());
                }
            }
        }
        Set<Integer> srcSlotIds = params.isSetSrc_slot_ids() ? Sets.newHashSet(params.getSrc_slot_ids())
                : Sets.newHashSet();
        for (Map.Entry<String, SlotDescriptor> entry : slotDescByName.entrySet()) {
            String name = entry.getKey();
            SlotDescriptor slot = entry.getValue();
            // Lambda arguments are no source slots of the scan; __op and __cset__ keep theirs.
            if (!srcSlotIds.contains(slot.getId().asInt())
                    || LOAD_OP_COLUMN.equalsIgnoreCase(name) || LOAD_CSET_COLUMN.equalsIgnoreCase(name)) {
                continue;
            }
            boolean read = readSlotIds.contains(slot.getId().asInt());
            Column column = baseColumns.get(name);
            if (column == null) {
                slot.setColumn(new Column(name, slot.getType()));
                if (!read) {
                    slot.setIsMaterialized(false);
                }
            } else if (!read && !unwritableColumns.contains(name)) {
                if (exprsByName.containsKey(column.getName())) {
                    slot.setIsMaterialized(false);
                } else if (!slot.getType().equals(column.getType())) {
                    slot.setType(column.getType());
                    slot.setColumn(new Column(name, column.getType()));
                }
            }
        }
    }

    /**
     * Reject a flexible partial update (each row updates only the columns present in it) that cannot be applied
     * correctly. A shape that slips through would not fail: the load would report success and leave some column
     * of some row silently unapplied, or overwritten with NULL. Rejects:
     * <ul>
     * <li>a table that is not a shared-data primary key table: only the shared-data primary key apply
     * understands the per-row column sets;</li>
     * <li>a range-distributed table: a split child applies a shared segment at an offset of its tablet range,
     * which the per-row column sets are not addressed by;</li>
     * <li>merge_condition: there is no flexible-aware conditional apply;</li>
     * <li>in `columns`, the name {@link #LOAD_CSET_COLUMN}, a mapping that writes or reads a column no flexible row
     * can write, and a mapping with a lambda argument named like a source field (see
     * {@link #checkFlexibleColumnsParameter});</li>
     * <li>`where`: the filter runs in the scanner, before the current values are read, so it sees the NULL
     * placeholder of a column the row omits and would drop the row's update;</li>
     * <li>a table with a generated column: a column computed from others is in no row's column set and would
     * never be applied;</li>
     * <li>a table with an auto-increment column;</li>
     * <li>a table that a schema change is rewriting a column of: the shadow column is filled through a mapping,
     * so it is in no row's column set;</li>
     * <li>a table that a schema change is adding a vector index to: see {@link #checkNoVectorIndexBeingAdded};</li>
     * <li>a table with a column named {@link #LOAD_CSET_COLUMN}, which the plan addresses by name;</li>
     * <li>a table with a vector index column that has no valid default vector, unless {@link #LOAD_OP_COLUMN} is
     * the constant delete: a row may omit it, and a new key would then get an empty vector, which the vector index
     * rejects at publish.</li>
     * </ul>
     * <p>A table whose sort key (ORDER BY) holds value columns is accepted. The BE orders the rows of a segment by
     * their sort key before the publish fills in the columns a row omits, so a row that omitted a sort key
     * column would be placed by its NULL placeholder and leave the segment out of order for its short key
     * index. The BE therefore fails the load when an upsert row omits a sort key column; a delete row needs
     * only the primary key.
     */
    public static void checkFlexiblePartialUpdate(Table tbl, String mergeCondition,
                                                  List<ImportColumnDesc> columnExprDescs, Expr whereExpr)
            throws DdlException {
        if (!tbl.isCloudNativeTableOrMaterializedView() || !(tbl instanceof OlapTable)
                || ((OlapTable) tbl).getKeysType() != KeysType.PRIMARY_KEYS) {
            throw new DdlException("Flexible partial update is only supported on shared-data primary key tables");
        }
        OlapTable olapTable = (OlapTable) tbl;
        if (olapTable.isRangeDistribution()) {
            throw new DdlException("Flexible partial update is not supported on range-distributed tables");
        }
        if (mergeCondition != null && !mergeCondition.isEmpty()) {
            throw new DdlException("Flexible partial update combined with merge_condition is not supported");
        }
        if (columnExprDescs != null) {
            checkFlexibleColumnsParameter(olapTable, columnExprDescs);
        }
        if (whereExpr != null) {
            throw new DdlException("Flexible partial update does not support the where parameter: it runs before"
                    + " the current values are read, so a row that omits a column it names would lose its update");
        }
        if (olapTable.hasGeneratedColumn()) {
            throw new DdlException("Flexible partial update is not supported on a table with a generated column");
        }
        // A schema change that rewrites a column installs a shadow column, which a load fills through a mapping from
        // the origin column, so no row's column set names it: the shadow index would keep the old value of a column
        // a row updates, and the update would be lost when the schema change finishes.
        for (Column col : olapTable.getFullSchema()) {
            if (col.isShadowColumn()) {
                throw new DdlException("Flexible partial update is not supported while a schema change is rewriting"
                        + " column '" + Column.removeNamePrefix(col.getName()) + "'. Retry after the schema change"
                        + " finishes");
            }
        }
        if (olapTable.getState() == OlapTable.OlapTableState.SCHEMA_CHANGE) {
            checkNoVectorIndexBeingAdded(olapTable, GlobalStateMgr.getCurrentState().getSchemaChangeHandler()
                    .getUnfinishedAlterJobV2ByTableId(olapTable.getId()));
        }
        // Scan the schema rather than calling getColumn(name): names are case-insensitive (Table.nameToColumn).
        for (Column col : olapTable.getBaseSchema()) {
            if (col.isAutoIncrement()) {
                throw new DdlException(
                        "Flexible partial update is not supported on a table with an auto-increment column");
            }
            if (LOAD_CSET_COLUMN.equalsIgnoreCase(col.getName())) {
                throw new DdlException("Flexible partial update is not supported on a table with a column named "
                        + LOAD_CSET_COLUMN + " (the name is used for the hidden per-row column-set column)");
            }
        }
        // getPartialUpateColumns runs this check on the columns header of a plain partial update. A flexible row
        // may omit any column but the keys, so here every row has to be taken as carrying only the keys. As there,
        // a load whose __op is the constant delete writes no rows, so it cannot leave a new key without a vector.
        if (columnExprDescs == null || !isConstantDeleteLoad(columnExprDescs)) {
            List<String> keyColumns = new ArrayList<>();
            for (Column col : olapTable.getBaseSchema()) {
                if (col.isKey()) {
                    keyColumns.add(col.getName());
                }
            }
            Optional<String> vectorIndexError =
                    IndexAnalyzer.findPartialUpdateVectorIndexError(olapTable, keyColumns);
            if (vectorIndexError.isPresent()) {
                throw new DdlException("Flexible partial update is not supported on a table with a vector index"
                        + " column that has no valid default vector, because any row may omit the column. Give the"
                        + " column a default vector the index accepts, or use a plain partial update whose columns"
                        + " include it. Detail: " + vectorIndexError.get());
            }
        }
    }

    /**
     * The `columns` parameter of a flexible partial update declares source fields and mappings. It does not limit the
     * columns a row updates: a column it does not name is still taken from the JSON key of its own name
     * ({@link #initColumns}), and a mapped column is updated by a row that carries every source field its expression
     * reads (see TBrokerScanRangeParams.flexible_dest_sid_to_src_sids). Rejects:
     * <ul>
     * <li>the name of the hidden per-row column-set column, declared or read by a mapping: no row carries it, so a
     * mapping that reads it would never be applied;</li>
     * <li>a mapping of a name that is neither a column of the base schema nor {@link #LOAD_OP_COLUMN}. initColumns
     * accepts any name getColumn finds, a virtual column (_tablet_id_) too, but no destination takes such a mapping,
     * and the fields it reads would only make the scan reject the rows that carry them;</li>
     * <li>a mapping that writes a column with a vector index, which a flexible row cannot write;</li>
     * <li>a mapping that reads a column a flexible row cannot write ({@link #getFlexibleUnwritableColumns}): the key
     * of such a column in a row names a column the load cannot write, so it is no source of a mapping either;</li>
     * <li>a mapping with a lambda argument named like a source field: a table column, a field of the parameter,
     * {@link #LOAD_OP_COLUMN} or {@link #LOAD_CSET_COLUMN}. Such an argument is given the slot of that field
     * (resolveSlotRef), so the mapped column would be taken for reading the field and updated only by the rows that
     * carry it.</li>
     * </ul>
     */
    private static void checkFlexibleColumnsParameter(OlapTable table, List<ImportColumnDesc> columnExprDescs)
            throws DdlException {
        Set<String> vectorIndexColumns = getVectorIndexColumns(table);
        Set<String> unwritableColumns = getFlexibleUnwritableColumns(table, columnExprDescs);
        Set<String> baseColumnNames = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
        table.getBaseSchema().forEach(column -> baseColumnNames.add(column.getName()));
        Set<String> sourceFieldNames = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
        sourceFieldNames.addAll(baseColumnNames);
        sourceFieldNames.add(LOAD_OP_COLUMN);
        sourceFieldNames.add(LOAD_CSET_COLUMN);
        for (ImportColumnDesc desc : columnExprDescs) {
            if (desc.isColumn()) {
                sourceFieldNames.add(desc.getColumnName());
            }
        }
        for (ImportColumnDesc desc : columnExprDescs) {
            String name = desc.getColumnName();
            if (LOAD_CSET_COLUMN.equalsIgnoreCase(name)) {
                throw new DdlException("Flexible partial update does not take " + LOAD_CSET_COLUMN + " in the columns"
                        + " parameter: the name is used for the hidden per-row column-set column");
            }
            if (desc.isColumn()) {
                continue;
            }
            if (!baseColumnNames.contains(name) && !LOAD_OP_COLUMN.equalsIgnoreCase(name)) {
                throw new DdlException("Flexible partial update cannot take the mapping of '" + name + "': it is not a"
                        + " column of the table");
            }
            if (vectorIndexColumns.contains(name)) {
                throw new DdlException("Flexible partial update cannot write column '" + name + "' through a columns"
                        + " mapping: a column with a vector index cannot be written by a flexible partial update");
            }
            List<LambdaArgument> lambdaArguments = Lists.newArrayList();
            desc.getExpr().collect(LambdaArgument.class, lambdaArguments);
            for (LambdaArgument argument : lambdaArguments) {
                if (sourceFieldNames.contains(argument.getName())) {
                    throw new DdlException("Flexible partial update cannot take the mapping of column '" + name
                            + "': its lambda parameter '" + argument.getName() + "' has the name of a table column or"
                            + " of a field in the columns parameter, so only the rows that carry that field would"
                            + " update the column. Rename the lambda parameter");
                }
            }
            List<SlotRef> slotRefs = Lists.newArrayList();
            desc.getExpr().collect(SlotRef.class, slotRefs);
            for (SlotRef slotRef : slotRefs) {
                String field = slotRef.getColumnName();
                if (field == null) {
                    continue;
                }
                if (LOAD_CSET_COLUMN.equalsIgnoreCase(field)) {
                    throw new DdlException("Flexible partial update does not take " + LOAD_CSET_COLUMN + " in the columns"
                            + " parameter: the name is used for the hidden per-row column-set column");
                }
                if (unwritableColumns.contains(field)) {
                    throw new DdlException("Flexible partial update cannot read column '" + field + "' in the mapping of"
                            + " column '" + name + "': a flexible row cannot write that column (a column with a vector"
                            + " index, or an HLL, BITMAP or PERCENTILE column that no mapping computes), so its key"
                            + " cannot be a source of a mapping either");
                }
            }
        }
    }

    /**
     * A schema change that adds a vector index puts it on the shadow tablets at once and on the table only when it
     * finishes. A load also writes to those tablets, which validate every vector, while its plan still takes the column
     * for a plain array: a row that omits the column would fail the load on its empty placeholder.
     */
    @VisibleForTesting
    static void checkNoVectorIndexBeingAdded(OlapTable table, List<AlterJobV2> unfinishedJobs) throws DdlException {
        Set<ColumnId> indexedColumns = table.getIndexes().stream()
                .filter(index -> index.getIndexType() == IndexDef.IndexType.VECTOR)
                .flatMap(index -> index.getColumns().stream())
                .collect(Collectors.toSet());
        for (AlterJobV2 job : unfinishedJobs) {
            if (!(job instanceof LakeTableSchemaChangeJob)) {
                continue;
            }
            List<Index> indexesAfterChange = ((LakeTableSchemaChangeJob) job).getIndexesAfterChange();
            if (indexesAfterChange == null) {
                continue;
            }
            for (Index index : indexesAfterChange) {
                if (index.getIndexType() == IndexDef.IndexType.VECTOR
                        && !indexedColumns.containsAll(index.getColumns())) {
                    throw new DdlException("Flexible partial update is not supported while vector index '"
                            + index.getIndexName() + "' is being added. Retry after the schema change finishes");
                }
            }
        }
    }

    /**
     * The columns a flexible partial update cannot write:
     * <ul>
     * <li>a column that holds HLL, BITMAP or PERCENTILE values, also inside an ARRAY, MAP or STRUCT, unless a
     * `columns` mapping computes it: such a value is built by a function of a mapping, and the scanner cannot cast a
     * JSON value to all of them;</li>
     * <li>a column with a vector index: the segment writer requires a valid vector in every row it writes, while a
     * row that omits the column carries an empty placeholder until the publish supplies its current value. A mapping
     * cannot write it either ({@link #checkFlexibleColumnsParameter}).</li>
     * </ul>
     * They stay out of the destination, so they keep their current value and a new key takes their default.
     * {@link #initColumns} still gives them a source slot, read as text, so that the json scanner rejects a row that
     * names one instead of ignoring the key and reporting success.
     */
    private static Set<String> getFlexibleUnwritableColumns(Table tbl, List<ImportColumnDesc> columnExprDescs) {
        Set<String> mapped = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
        if (columnExprDescs != null) {
            for (ImportColumnDesc desc : columnExprDescs) {
                if (!desc.isColumn()) {
                    mapped.add(desc.getColumnName());
                }
            }
        }
        Set<String> unwritable = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
        for (Column column : tbl.getBaseSchema()) {
            if (containsMetricType(column.getType()) && !mapped.contains(column.getName())) {
                unwritable.add(column.getName());
            }
        }
        unwritable.addAll(getVectorIndexColumns(tbl));
        return unwritable;
    }

    private static Set<String> getVectorIndexColumns(Table tbl) {
        Set<String> columns = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
        if (tbl instanceof OlapTable) {
            Map<ColumnId, Column> idToColumn = tbl.getIdToColumn();
            for (Index index : ((OlapTable) tbl).getIndexes()) {
                if (index.getIndexType() != IndexDef.IndexType.VECTOR) {
                    continue;
                }
                for (ColumnId columnId : index.getColumns()) {
                    Column column = idToColumn.get(columnId);
                    if (column != null) {
                        columns.add(column.getName());
                    }
                }
            }
        }
        return columns;
    }

    private static boolean containsMetricType(Type type) {
        if (type.isArrayType()) {
            return containsMetricType(((ArrayType) type).getItemType());
        }
        if (type.isMapType()) {
            MapType mapType = (MapType) type;
            return containsMetricType(mapType.getKeyType()) || containsMetricType(mapType.getValueType());
        }
        if (type.isStructType()) {
            return ((StructType) type).getFields().stream().anyMatch(field -> containsMetricType(field.getType()));
        }
        return type.isOnlyMetricType();
    }

    /**
     * The destination columns of a flexible partial update: every base column but those of
     * {@link #getFlexibleUnwritableColumns}, whatever the `columns` parameter lists. Which of them a row updates is
     * decided by the keys of that row.
     */
    public static List<Column> getFlexiblePartialUpdateColumns(Table tbl, List<ImportColumnDesc> columnExprDescs) {
        Set<String> unwritable = getFlexibleUnwritableColumns(tbl, columnExprDescs);
        return tbl.getBaseSchema().stream().filter(column -> !unwritable.contains(column.getName()))
                .collect(Collectors.toList());
    }

    public static List<Column> getFlexiblePartialUpdateColumns(Table tbl) {
        return getFlexiblePartialUpdateColumns(tbl, null);
    }

    /**
     * Decide whether a load that asks for a flexible partial update (partial_update_mode=flexible_row) is
     * planned as one. It either is, or the load fails: the flexible bit is never dropped
     * silently, because the same load planned as a plain partial update would overwrite the columns a row omits
     * with NULL. Requires {@code Config.enable_flexible_partial_update}.
     *
     * @return true when the plan must carry the hidden {@link #LOAD_CSET_COLUMN} column
     */
    public static boolean resolveFlexiblePartialUpdate(Table tbl, boolean flexibleRequested, String mergeCondition,
                                                       List<ImportColumnDesc> columnExprDescs, Expr whereExpr)
            throws DdlException {
        if (!flexibleRequested) {
            return false;
        }
        if (!Config.enable_flexible_partial_update) {
            throw new DdlException("Flexible partial update (partial_update_mode=flexible_row) requires "
                    + "enable_flexible_partial_update to be enabled on the FE and the BE");
        }
        checkFlexiblePartialUpdate(tbl, mergeCondition, columnExprDescs, whereExpr);
        return true;
    }

    private static boolean isConstantDeleteLoad(List<ImportColumnDesc> columnExprs) {
        for (ImportColumnDesc desc : columnExprs) {
            if (LOAD_OP_COLUMN.equalsIgnoreCase(desc.getColumnName())) {
                Expr expr = desc.getExpr();
                return (expr instanceof StringLiteral
                        && "delete".equalsIgnoreCase(((StringLiteral) expr).getStringValue()))
                        || (expr instanceof IntLiteral && ((IntLiteral) expr).getValue() == TOpType.DELETE.getValue());
            }
        }
        return false;
    }

    public static List<Column> getPartialUpateColumns(Table tbl, List<ImportColumnDesc> columnExprs,
                                                      List<Boolean> missAutoIncrementColumn) throws StarRocksException {
        Set<String> specified = columnExprs.stream()
                .map(desc -> desc.getColumnName())
                .collect(Collectors.toCollection(() -> Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER)));
        List<Column> ret = new ArrayList<>();
        for (Column col : tbl.getBaseSchema()) {
            if (specified.contains(col.getName())) {
                ret.add(col);
            } else if (col.isKey()) {
                throw new InvalidLoadColumnMappingException("key column " + col.getName() + " not in partial update columns");
            } else if (col.isAutoIncrement()) {
                if (missAutoIncrementColumn != null) {
                    missAutoIncrementColumn.add(Boolean.TRUE);
                }
                ret.add(col);
            } else if (col.isGeneratedColumn()) {
                ret.add(col);
            }
        }
        // partial update column must be specified if generated column need it.
        if (tbl instanceof OlapTable) {
            OlapTable olaptable = ((OlapTable) tbl);
            if (olaptable.hasGeneratedColumn()) {
                for (Column col : olaptable.getBaseSchema()) {
                    List<SlotRef> slots = col.getGeneratedColumnRef(tbl.getIdToColumn());
                    if (slots != null) {
                        for (SlotRef slot : slots) {
                            Column originColumn = olaptable.getColumn(slot.getColumnName());

                            if (!ret.contains(originColumn)) {
                                throw new DdlException("column " + originColumn.getName() + " needs to be " +
                                        "used for expression evaluation for materialized " +
                                        "column " + col.getName());
                            }
                        }
                    }
                }
            }
            // Every load planner (stream, broker, routine, merge commit) builds its partial update columns here.
            // A load whose __op is the constant delete writes no rows, so it cannot leave a new key without a vector.
            if (!isConstantDeleteLoad(columnExprs)) {
                Optional<String> vectorIndexError = IndexAnalyzer.findPartialUpdateVectorIndexError(olaptable,
                        ret.stream().map(Column::getName).collect(Collectors.toList()));
                if (vectorIndexError.isPresent()) {
                    throw new DdlException(vectorIndexError.get());
                }
            }
        }
        return ret;
    }

    /**
     * @param excludedColumns: columns that the type should not be inferred from expr.
     *                         Such as, the type of column from path is VARCHAR,
     *                         whether it is in expr args or not,
     *                         and column exists in both schema and expr args.
     */
    private static void replaceSrcSlotDescType(Table tbl, Map<String, Expr> exprsByName, TupleDescriptor srcTupleDesc,
                                               Set<String> excludedColumns) throws StarRocksException {
        for (Map.Entry<String, Expr> entry : exprsByName.entrySet()) {
            // if expr is a simple SlotRef such as set(k1=k)
            // we can use k1's type for k, no need to convert to varchar
            if (entry.getValue() instanceof SlotRef && !entry.getKey().equals(Load.LOAD_OP_COLUMN)) {
                SlotRef slotRef = (SlotRef) entry.getValue();
                String columnName = slotRef.getColumnName();
                if (!excludedColumns.contains(columnName)) {
                    Column col = tbl.getColumn(entry.getKey());
                    if (col != null) {
                        Type type = col.getType();
                        SlotDescriptor srcSlotDesc = srcTupleDesc.getColumnSlot(columnName);
                        if (type.isArrayType() && srcSlotDesc != null) {
                            srcSlotDesc.setType(type);
                            srcSlotDesc.setColumn(new Column(columnName, type));
                            continue;
                        }
                    }
                }
            }

            List<CastExpr> casts = Lists.newArrayList();
            entry.getValue().collect(ExprUtils.IS_VARCHAR_SLOT_REF_IMPLICIT_CAST, casts);
            if (casts.isEmpty()) {
                continue;
            }

            for (CastExpr cast : casts) {
                Expr child = cast.getChild(0);
                Type type = cast.getType();
                if (type.isVarchar()) {
                    continue;
                }

                SlotRef slotRef = (SlotRef) child;
                String columnName = slotRef.getColumnName();
                if (excludedColumns.contains(columnName)) {
                    continue;
                }

                // set src slot desc with cast return type
                int slotId = slotRef.getSlotId().asInt();
                SlotDescriptor srcSlotDesc = srcTupleDesc.getSlot(slotId);
                if (srcSlotDesc == null) {
                    throw new StarRocksException("Unknown source slot descriptor. id: " + slotId);
                }
                srcSlotDesc.setType(type);
                srcSlotDesc.setColumn(new Column(columnName, type));
            }
        }
    }

    static Expr buildLoadDefaultExpr(Column column) throws StarRocksException {
        Column.DefaultValueType defaultValueType = column.getDefaultValueType();
        if (defaultValueType == Column.DefaultValueType.CONST) {
            if (column.getDefaultExpr() != null && column.getDefaultExpr().hasExprObject()) {
                Expr expr = column.getDefaultExpr().obtainExpr();
                if (expr == null) {
                    throw new StarRocksException("Column(" + column + ") has invalid default expr object");
                }
                return expr;
            }
            return new StringLiteral(column.calculatedDefaultValue());
        } else if (defaultValueType == Column.DefaultValueType.VARY) {
            if (isValidDefaultFunction(column.getDefaultExpr().getExpr())) {
                return column.getDefaultExpr().obtainExpr();
            }
            throw new StarRocksException("Column(" + column + ") has unsupported default value:"
                    + column.getDefaultExpr().getExpr());
        } else if (defaultValueType == Column.DefaultValueType.NULL) {
            if (column.isAllowNull()) {
                return NullLiteral.create(column.getType());
            }
        }
        return null;
    }

    private static Expr resolveGeneratedColumnRefExpr(Table tbl, SlotRef slot, Map<String, Expr> exprsByName,
                                                      Map<String, SlotDescriptor> slotDescByName)
            throws StarRocksException {
        Expr replaceExpr = exprsByName.get(slot.getColumnName());
        if (replaceExpr != null) {
            return replaceExpr;
        }

        SlotDescriptor slotDesc = slotDescByName.get(slot.getColumnName());
        if (slotDesc != null) {
            SlotRef slotRef = new SlotRef(slotDesc);
            slotRef.setColumnName(slot.getColumnName());
            return slotRef;
        }

        Column refColumn = tbl.getColumn(slot.getColumnName());
        if (refColumn == null) {
            return null;
        }
        return buildLoadDefaultExpr(refColumn);
    }

    private static void analyzeMappingExprs(Table tbl, DescriptorTable descriptorTable, TupleDescriptor srcTupleDesc,
                                            Map<String, Expr> exprsByName, Map<String, Expr> mvDefineExpr,
                                            Map<String, SlotDescriptor> slotDescByName, boolean useVectorizedLoad)
            throws StarRocksException {
        for (Map.Entry<String, Expr> entry : exprsByName.entrySet()) {
            // only for normal column here
            if (tbl.getColumn(entry.getKey()) != null && tbl.getColumn(entry.getKey()).isGeneratedColumn()) {
                continue;
            }

            ExprSubstitutionMap smap = new ExprSubstitutionMap();
            List<SlotRef> slots = Lists.newArrayList();
            entry.getValue().collect(SlotRef.class, slots);
            // SlotRef for the lambda argument will be allocated SlotDescriptor when analyzing,
            // so skip to check the descriptor for lambda argument
            List<LambdaArgument> lambdaArguments = Lists.newArrayList();
            entry.getValue().collect(LambdaArgument.class, lambdaArguments);
            Set<String> lambdaArgumentNames = lambdaArguments.stream().map(LambdaArgument::getName).collect(Collectors.toSet());
            for (SlotRef slot : slots) {
                SlotDescriptor slotDesc = slotDescByName.get(slot.getColumnName());
                if (slotDesc == null) {
                    if (lambdaArgumentNames.contains(slot.getColumnName())) {
                        continue;
                    }
                    throw new MissingLoadSourceColumnException(
                            ErrorReport.reportCommon(null, ERR_EXPR_REFERENCED_COLUMN_NOT_FOUND, slot.getColumnName(),
                                    AstToSQLBuilder.toSQL(entry.getValue()), entry.getKey()));
                }
                if (useVectorizedLoad) {
                    slotDesc.setIsMaterialized(true);
                }
                SlotRef slotRef = new SlotRef(slotDesc);
                slotRef.setColumnName(slot.getColumnName());
                smap.put(slot, slotRef);
            }
            Expr expr = ExprSubstitutionVisitor.rewrite(entry.getValue(), smap);

            try {
                java.util.function.Function<SlotRef, ColumnRefOperator> resolveSlotFunc =
                        (slotRef) -> resolveSlotRef(descriptorTable, srcTupleDesc, slotDescByName, slotRef);
                expr = ExprUtils.analyzeLoadExpr(expr, resolveSlotFunc);
            } catch (SemanticException e) {
                ErrorReport.reportAnalysisException(ERR_MAPPING_EXPR_INVALID, AstToSQLBuilder.toSQL(entry.getValue()),
                        e.getDetailMsg(), entry.getKey());
            }

            rejectAIExpression(expr);

            // check if contain aggregation
            // collectAll (not collect): collect() stops at the first match and does not descend, so it
            // would miss a function nested inside another, e.g. an aggregate in from_unixtime(sum(x)).
            List<FunctionCallExpr> funcs = Lists.newArrayList();
            expr.collectAll((Predicate<Expr>) e -> e instanceof FunctionCallExpr, funcs);
            for (FunctionCallExpr fn : funcs) {
                if (fn.isAggregateFunction()) {
                    throw new StarRocksException("Don't support aggregation function in load expression");
                }
            }
            exprsByName.put(entry.getKey(), expr);
        }

        for (Map.Entry<String, Expr> entry : exprsByName.entrySet()) {
            // only for generated column here
            if (tbl.getColumn(entry.getKey()) == null || !tbl.getColumn(entry.getKey()).isGeneratedColumn()) {
                continue;
            }

            ExprSubstitutionMap smap = new ExprSubstitutionMap();
            List<SlotRef> slots = Lists.newArrayList();
            entry.getValue().collect(SlotRef.class, slots);
            for (SlotRef slot : slots) {
                // Generated columns should prefer the mapping expression when a referenced column
                // exists in both the input column list and the expression list.
                Expr replaceExpr = resolveGeneratedColumnRefExpr(tbl, slot, exprsByName, slotDescByName);
                if (replaceExpr == null) {
                    ErrorReport.reportAnalysisException(ERR_MISSING_DEPENDENCY_FOR_GENERATED_COLUMN, entry.getKey());
                }
                if (replaceExpr.getType().matchesType(VarcharType.VARCHAR) &&
                        !replaceExpr.getType().matchesType(slot.getType())) {
                    replaceExpr = ExprCastFunction.castTo(replaceExpr, slot.getType());
                }
                smap.put(slot, replaceExpr);
            }
            Expr expr = ExprSubstitutionVisitor.rewrite(entry.getValue(), smap);

            expr = ExprUtils.analyzeAndCastFold(expr);

            rejectAIExpression(expr);

            // check if contain aggregation
            // collectAll (not collect): collect() stops at the first match and does not descend, so it
            // would miss a function nested inside another, e.g. an aggregate in from_unixtime(sum(x)).
            List<FunctionCallExpr> funcs = Lists.newArrayList();
            expr.collectAll((Predicate<Expr>) e -> e instanceof FunctionCallExpr, funcs);
            for (FunctionCallExpr fn : funcs) {
                if (fn.isAggregateFunction()) {
                    throw new StarRocksException("Don't support aggregation function in load expression");
                }
            }
            exprsByName.put(entry.getKey(), expr);
        }

        // The fixed context of each synchronous materialized view, by index meta id, built once for its columns.
        Map<Long, ConnectContext> definitionContexts = Maps.newHashMap();
        for (Map.Entry<String, Expr> entry : mvDefineExpr.entrySet()) {
            Expr definition = ExprUtils.rewriteStructFieldSlotRefs(entry.getValue());
            ExprSubstitutionMap smap = new ExprSubstitutionMap();
            List<SlotRef> slots = Lists.newArrayList();
            definition.collect(SlotRef.class, slots);
            for (SlotRef slot : slots) {
                SlotDescriptor slotDesc = slotDescByName.get(slot.getColumnName());
                if (slotDesc != null) {
                    if (useVectorizedLoad) {
                        slotDesc.setIsMaterialized(true);
                    }
                    SlotRef slotRef = new SlotRef(slotDesc);
                    slotRef.setColumnName(slot.getColumnName());
                    smap.put(slot, new CastExpr(tbl.getColumn(slot.getColumnName()).getType(), slotRef));
                } else if (exprsByName.get(slot.getColumnName()) != null) {
                    smap.put(slot, new CastExpr(tbl.getColumn(slot.getColumnName()).getType(),
                            exprsByName.get(slot.getColumnName())));
                } else {
                    ErrorReport.reportAnalysisException(ERR_EXPR_REFERENCED_COLUMN_NOT_FOUND, slot.getColumnName(),
                            AstToSQLBuilder.toSQL(entry.getValue()), entry.getKey());
                }
            }
            Expr expr = ExprSubstitutionVisitor.rewrite(definition, smap);
            // Folded in the fixed context of the view that defines the column, as the loading user.
            MaterializedIndexMeta mvMeta = ((OlapTable) tbl).getIndexMetaOfColumn(entry.getKey());
            ConnectContext definitionContext = definitionContexts.computeIfAbsent(mvMeta.getIndexMetaId(),
                    id -> CreateSyncMVStmtAnalyzer.buildDefinitionContext(mvMeta, ConnectContext.get()));
            try (var guard = definitionContext.bindScope()) {
                expr = ExprUtils.analyzeAndCastFold(expr);
            }

            rejectAIExpression(expr);
            exprsByName.put(entry.getKey(), expr);
        }
    }

    public static void rejectAIExpression(Expr expression) throws StarRocksException {
        if (ResolvedAIFunctionDetector.contains(expression)) {
            throw new StarRocksException("AI functions are not supported in LOAD expressions");
        }
    }

    /**
     * Resolve {@code SlotRef} to {@code ColumnRefOperator} when analyzing
     *
     * @param srcTupleDescriptor The tuple descriptor used to create a slot descriptor for the new SlotRef
     * @param slotDescriptors    slot descriptors that have been created. mapping from column name to slot descriptor
     * @param node               the slot ref to resolve
     * @return The resolved column ref operator
     */
    private static ColumnRefOperator resolveSlotRef(DescriptorTable descriptorTable, TupleDescriptor srcTupleDescriptor,
                                                    Map<String, SlotDescriptor> slotDescriptors, SlotRef node) {
        if (!node.isFromLambda() && !node.isAnalyzed()) {
            // The SlotRef for non-lambda argument is analyzed manually before using Analyzer
            // TODO: delete old analyze in Load
            String errMsg = String.format("The SlotRef not from lambda is not analyzed, %s", ExprToSql.toSql(node));
            LOG.warn(errMsg);
            throw unsupportedException(errMsg);
        }
        if (node.isFromLambda()) {
            SlotDescriptor descriptor = slotDescriptors.get(node.getColumnName());
            if (descriptor == null) {
                descriptor = descriptorTable.addSlotDescriptor(srcTupleDescriptor);
                descriptor.setType(node.getType());
                descriptor.setLabel(node.getColumnName());
                descriptor.setIsNullable(node.isNullable());
                slotDescriptors.put(node.getColumnName(), descriptor);
            }
            return new ColumnRefOperator(descriptor.getId().asInt(),
                    node.getType(), node.getColumnName(), node.isNullable());
        } else {
            String columnName = node.getColumnName() == null ? node.getLabel() : node.getColumnName();
            return new ColumnRefOperator(node.getSlotId().asInt(),
                    node.getType(), columnName, node.isNullable());
        }
    }

    /**
     * This method is used to transform hadoop function.
     * The hadoop function includes: replace_value, strftime, time_format, alignment_timestamp, default_value, now.
     * It rewrites those function with real function name and param.
     * For the other function, the expr only go through this function and the origin expr is returned.
     *
     * @param columnName
     * @param originExpr
     * @return
     * @throws StarRocksException
     */
    private static Expr transformHadoopFunctionExpr(Table tbl, String columnName, Expr originExpr)
            throws StarRocksException {
        Column column = tbl.getColumn(columnName);
        if (column == null) {
            // the unknown column will be checked later.
            return originExpr;
        }

        // To compatible with older load version
        if (originExpr instanceof FunctionCallExpr) {
            FunctionCallExpr funcExpr = (FunctionCallExpr) originExpr;
            String funcName = funcExpr.getFunctionName();

            if (funcName.equalsIgnoreCase(FunctionSet.REPLACE_VALUE)) {
                List<Expr> exprs = Lists.newArrayList();
                SlotRef slotRef = new SlotRef(null, columnName);
                // We will convert this to IF(`col` != child0, `col`, child1),
                // because we need the if return type equal to `col`, we use NE

                /*
                 * We will convert this based on different cases:
                 * case 1: k1 = replace_value(null, anyval);
                 *     to: k1 = if (k1 is not null, k1, anyval);
                 *
                 * case 2: k1 = replace_value(anyval1, anyval2);
                 *     to: k1 = if (k1 is not null, if(k1 != anyval1, k1, anyval2), null);
                 */
                if (funcExpr.getChild(0) instanceof NullLiteral) {
                    // case 1
                    exprs.add(new IsNullPredicate(slotRef, true));
                    exprs.add(slotRef);
                    if (funcExpr.hasChild(1)) {
                        exprs.add(funcExpr.getChild(1));
                    } else {
                        Column.DefaultValueType defaultValueType = column.getDefaultValueType();
                        if (defaultValueType == Column.DefaultValueType.CONST) {
                            exprs.add(new StringLiteral(column.calculatedDefaultValue()));
                        } else if (defaultValueType == Column.DefaultValueType.VARY) {
                            if (isValidDefaultFunction(column.getDefaultExpr().getExpr())) {
                                exprs.add(column.getDefaultExpr().obtainExpr());
                            } else {
                                throw new StarRocksException("Column(" + columnName + ") has unsupported default value:"
                                        + column.getDefaultExpr().getExpr());
                            }
                        } else if (defaultValueType == Column.DefaultValueType.NULL) {
                            if (column.isAllowNull()) {
                                exprs.add(NullLiteral.create(VarcharType.VARCHAR));
                            } else {
                                throw new StarRocksException("Column(" + columnName + ") has no default value.");
                            }
                        }
                    }
                } else {
                    // case 2
                    exprs.add(new IsNullPredicate(slotRef, true));
                    List<Expr> innerIfExprs = Lists.newArrayList();
                    innerIfExprs.add(new BinaryPredicate(BinaryType.NE, slotRef, funcExpr.getChild(0)));
                    innerIfExprs.add(slotRef);
                    if (funcExpr.hasChild(1)) {
                        innerIfExprs.add(funcExpr.getChild(1));
                    } else {
                        Column.DefaultValueType defaultValueType = column.getDefaultValueType();
                        if (defaultValueType == Column.DefaultValueType.CONST) {
                            innerIfExprs.add(new StringLiteral(column.calculatedDefaultValue()));
                        } else if (defaultValueType == Column.DefaultValueType.VARY) {
                            if (isValidDefaultFunction(column.getDefaultExpr().getExpr())) {
                                innerIfExprs.add(column.getDefaultExpr().obtainExpr());
                            } else {
                                throw new StarRocksException("Column(" + columnName + ") has unsupported default value:"
                                        + column.getDefaultExpr().getExpr());
                            }
                        } else if (defaultValueType == Column.DefaultValueType.NULL) {
                            if (column.isAllowNull()) {
                                innerIfExprs.add(NullLiteral.create(VarcharType.VARCHAR));
                            } else {
                                throw new StarRocksException("Column(" + columnName + ") has no default value.");
                            }
                        }
                    }
                    FunctionCallExpr innerIfFn = new FunctionCallExpr("if", innerIfExprs);
                    exprs.add(innerIfFn);
                    exprs.add(NullLiteral.create(VarcharType.VARCHAR));
                }

                LOG.debug("replace_value expr: {}", exprs);
                FunctionCallExpr newFn = new FunctionCallExpr("if", exprs);
                return newFn;
            } else if (funcName.equalsIgnoreCase(FunctionSet.STRFTIME)) {
                // FROM_UNIXTIME(val)
                List<Expr> fromUnixArgs = Lists.newArrayList(funcExpr.getChild(1));
                FunctionCallExpr fromUnixFunc = new FunctionCallExpr(
                        FunctionSet.FROM_UNIXTIME, new FunctionParams(false, fromUnixArgs));

                return fromUnixFunc;
            } else if (funcName.equalsIgnoreCase(FunctionSet.TIME_FORMAT)) {
                // DATE_FORMAT(STR_TO_DATE(dt_str, dt_fmt))
                List<Expr> strToDateExprs = Lists.newArrayList(funcExpr.getChild(2), funcExpr.getChild(1));
                FunctionCallExpr strToDateFuncExpr = new FunctionCallExpr(
                        FunctionSet.STR_TO_DATE, new FunctionParams(false, strToDateExprs));

                List<Expr> dateFormatArgs = Lists.newArrayList(strToDateFuncExpr, funcExpr.getChild(0));
                FunctionCallExpr dateFormatFunc = new FunctionCallExpr(
                        FunctionSet.DATE_FORMAT, new FunctionParams(false, dateFormatArgs));

                return dateFormatFunc;
            } else if (funcName.equalsIgnoreCase(FunctionSet.ALIGNMENT_TIMESTAMP)) {
                /*
                 * change to:
                 * UNIX_TIMESTAMP(DATE_FORMAT(FROM_UNIXTIME(ts), "%Y-01-01 00:00:00"));
                 *
                 */
                // FROM_UNIXTIME
                List<Expr> fromUnixArgs = Lists.newArrayList(funcExpr.getChild(1));
                FunctionCallExpr fromUnixFunc = new FunctionCallExpr(
                        FunctionSet.FROM_UNIXTIME, new FunctionParams(false, fromUnixArgs));

                // DATE_FORMAT
                StringLiteral precision = (StringLiteral) funcExpr.getChild(0);
                StringLiteral format;
                if (precision.getStringValue().equalsIgnoreCase("year")) {
                    format = new StringLiteral("%Y-01-01 00:00:00");
                } else if (precision.getStringValue().equalsIgnoreCase("month")) {
                    format = new StringLiteral("%Y-%m-01 00:00:00");
                } else if (precision.getStringValue().equalsIgnoreCase("day")) {
                    format = new StringLiteral("%Y-%m-%d 00:00:00");
                } else if (precision.getStringValue().equalsIgnoreCase("hour")) {
                    format = new StringLiteral("%Y-%m-%d %H:00:00");
                } else {
                    throw new StarRocksException("Unknown precision(" + precision.getStringValue() + ")");
                }
                List<Expr> dateFormatArgs = Lists.newArrayList(fromUnixFunc, format);
                FunctionCallExpr dateFormatFunc = new FunctionCallExpr(
                        FunctionSet.DATE_FORMAT, new FunctionParams(false, dateFormatArgs));

                // UNIX_TIMESTAMP
                List<Expr> unixTimeArgs = Lists.newArrayList();
                unixTimeArgs.add(dateFormatFunc);
                FunctionCallExpr unixTimeFunc = new FunctionCallExpr(
                        FunctionSet.UNIX_TIMESTAMP, new FunctionParams(false, unixTimeArgs));

                return unixTimeFunc;
            } else if (funcName.equalsIgnoreCase(FunctionSet.DEFAULT_VALUE)) {
                return funcExpr.getChild(0);
            } else if (funcName.equalsIgnoreCase(FunctionSet.NOW)) {
                FunctionCallExpr newFunc = new FunctionCallExpr(FunctionSet.NOW, funcExpr.getParams());
                return newFunc;
            } else if (funcName.equalsIgnoreCase(FunctionSet.SUBSTITUTE)) {
                return funcExpr.getChild(0);
            } else if (funcName.equalsIgnoreCase(FunctionSet.GET_JSON_INT) ||
                    funcName.equalsIgnoreCase(FunctionSet.GET_JSON_STRING) ||
                    funcName.equalsIgnoreCase(FunctionSet.GET_JSON_DOUBLE)) {
                List<Expr> getJsonArgs = Lists.newArrayList(funcExpr.getChild(0), funcExpr.getChild(1));
                return new FunctionCallExpr(
                        funcName.toLowerCase(), new FunctionParams(false, getJsonArgs));
            }
        }
        return originExpr;
    }

    public void setLoadErrorHubInfo(LoadErrorHub.Param info) {
        this.loadErrorHubParam = info;
    }

    public static class JobInfo {
        public String dbName;
        public Set<String> tblNames = Sets.newHashSet();
        public String label;
        public JobState state;
        public String failMsg;
        public String trackingUrl;

        public JobInfo(String dbName, String label) {
            this.dbName = dbName;
            this.label = label;
        }
    }

    public static class CSVOptions {
        public String columnSeparator = "\t";
        public String rowDelimiter = "\n";
    }

    public static TFileFormatType getFormatType(String fileFormat, String path) {
        if (fileFormat != null) {
            if (fileFormat.toLowerCase().equals("parquet")) {
                return TFileFormatType.FORMAT_PARQUET;
            } else if (fileFormat.toLowerCase().equals("orc")) {
                return TFileFormatType.FORMAT_ORC;
            } else if (fileFormat.toLowerCase().equals("json")) {
                return TFileFormatType.FORMAT_JSON;
            } else if (fileFormat.toLowerCase().equals("avro")) {
                return TFileFormatType.FORMAT_AVRO;
            } else if (fileFormat.toLowerCase().equals("arrow")) {
                return TFileFormatType.FORMAT_ARROW;
            }
            // Attention: The compression type of csv format is from the suffix of filename.
        }

        String lowerCasePath = path.toLowerCase();
        if (lowerCasePath.endsWith(".parquet") || lowerCasePath.endsWith(".parq")) {
            return TFileFormatType.FORMAT_PARQUET;
        } else if (lowerCasePath.endsWith(".orc")) {
            return TFileFormatType.FORMAT_ORC;
        } else if (lowerCasePath.endsWith(".arrow") || lowerCasePath.endsWith(".ipc")) {
            return TFileFormatType.FORMAT_ARROW;
        } else if (lowerCasePath.endsWith(".gz")) {
            return TFileFormatType.FORMAT_CSV_GZ;
        } else if (lowerCasePath.endsWith(".bz2")) {
            return TFileFormatType.FORMAT_CSV_BZ2;
        } else if (lowerCasePath.endsWith(".lz4")) {
            return TFileFormatType.FORMAT_CSV_LZ4_FRAME;
        } else if (lowerCasePath.endsWith(".deflate")) {
            return TFileFormatType.FORMAT_CSV_DEFLATE;
        } else if (lowerCasePath.endsWith(".zst")) {
            return TFileFormatType.FORMAT_CSV_ZSTD;
        } else {
            return TFileFormatType.FORMAT_CSV_PLAIN;
        }
    }

}
