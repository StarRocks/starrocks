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

import com.google.common.collect.Lists;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.common.Config;
import com.starrocks.connector.ConnectorType;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.CatalogMgr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.AggregateType;
import com.starrocks.sql.ast.ColumnDef;
import com.starrocks.sql.ast.CreateTableAsSelectStmt;
import com.starrocks.sql.ast.CreateTableStmt;
import com.starrocks.sql.ast.ExpressionPartitionDesc;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.KeysDesc;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.ListPartitionDesc;
import com.starrocks.sql.ast.MultiRangePartitionDesc;
import com.starrocks.sql.ast.PartitionDesc;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.RangePartitionDesc;
import com.starrocks.sql.ast.TableRef;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.TypeDef;
import com.starrocks.sql.parser.ParsingException;
import com.starrocks.type.GeoType;
import com.starrocks.type.Type;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class CTASAnalyzer {
    public static void analyze(CreateTableAsSelectStmt createTableAsSelectStmt, ConnectContext session) {
        List<String> columnNames = createTableAsSelectStmt.getColumnNames();
        QueryStatement queryStatement = createTableAsSelectStmt.getQueryStatement();
        CreateTableStmt createTableStmt = createTableAsSelectStmt.getCreateTableStmt();

        if (createTableStmt.isExternal()) {
            throw new SemanticException("CTAS does not support create external table");
        }

        Analyzer.analyze(queryStatement, session);

        Map<TableName, Table> tables = AnalyzerUtils.collectAllTableWithAlias(queryStatement);
        Map<String, Table> tableRefToTable = new HashMap<>();
        for (Map.Entry<TableName, Table> t : tables.entrySet()) {
            tableRefToTable.put(t.getKey().getTbl(), t.getValue());
        }

        List<Field> allFields = queryStatement.getQueryRelation().getRelationFields().getAllFields();
        List<String> finalColumnNames = Lists.newArrayList();

        if (columnNames != null) {
            if (columnNames.size() != allFields.size()) {
                throw new SemanticException("Number of select columns [%d] don't equal query statement's columns [%d]",
                        columnNames.size(), allFields.size());
            }
            finalColumnNames.addAll(columnNames);
        } else {
            for (Field allField : allFields) {
                finalColumnNames.add(allField.getName());
            }
        }

        KeysDesc keysDesc = createTableStmt.getKeysDesc();
        if (keysDesc != null && keysDesc.getKeysType() != KeysType.PRIMARY_KEYS
                && keysDesc.getKeysType() != KeysType.DUP_KEYS) {
            throw new SemanticException("CTAS does not support %s table", keysDesc.getKeysType().toString());
        }

        TableRef tableRef = createTableStmt.getTableRef();
        if (tableRef == null) {
            throw new SemanticException("Table reference is null in CTAS statement");
        }
        TableRef normalizedTableRef = AnalyzerUtils.normalizedTableRef(tableRef, session);
        createTableStmt.setTableRef(normalizedTableRef);
        TableName tableNameObject = TableName.fromTableRef(normalizedTableRef);
        CreateTableAnalyzer.analyzeEngineName(createTableStmt, tableNameObject.getCatalog());
        if (Table.TableType.PAIMON.name().equalsIgnoreCase(createTableStmt.getEngineName())
                && ConnectorType.UNIFIED.getName().equalsIgnoreCase(
                        GlobalStateMgr.getCurrentState().getCatalogMgr().getCatalogType(tableNameObject.getCatalog()))) {
            throw new SemanticException("Paimon CTAS is not supported in Unified Catalog. Use a Paimon catalog instead");
        }

        // Recursive CTE execution rewrites and analyzes the same CTAS AST again. Preserve the columns
        // inferred from the original query instead of appending columns derived from the rewritten query.
        boolean reuseColumnDefs = !createTableStmt.getColumnDefs().isEmpty();
        if (!reuseColumnDefs) {
            for (int i = 0; i < allFields.size(); i++) {
                Field field = allFields.get(i);
                Type fieldType = field.getType();
                boolean nativeGeo = fieldType instanceof GeoType;
                if (fieldType.hasNestedGeoType()
                        || (fieldType.isGeoType() && (!nativeGeo || !Config.enable_experimental_geo_table))) {
                    throw new SemanticException("Unsupported data type: " + fieldType.toSql());
                }
                Type type = AnalyzerUtils.transformTableColumnType(fieldType,
                        createTableStmt.isOlapEngine(), /* preferStringForVarchar */ false);
                // GEO values must be nullable. Leave other nullable outputs implicit for primary keys.
                Boolean allowNull = nativeGeo || field.isNullable() ? null : Boolean.FALSE;
                ColumnDef columnDef = new ColumnDef(finalColumnNames.get(i), new TypeDef(type), false,
                        null, null, allowNull, ColumnDef.DefaultValueDef.NOT_SET, "");
                createTableStmt.addColumnDef(columnDef);
            }
        }

        CreateTableAnalyzer.applyCtasDefaultProperties(createTableStmt);

        PartitionDesc partitionDesc = createTableStmt.getPartitionDesc();
        List<ColumnDef> columnDefs = createTableStmt.getColumnDefs();

        if (createTableStmt.isOlapEngine() && partitionDesc instanceof ExpressionPartitionDesc expressionPartitionDesc) {
            FunctionCallExpr functionCallExpr = (FunctionCallExpr) expressionPartitionDesc.getExpr();
            AnalyzerUtils.checkAndExtractPartitionCol(functionCallExpr, columnDefs);
            String currentGranularity = null;
            RangePartitionDesc rangePartitionDesc = expressionPartitionDesc.getRangePartitionDesc();
            if (!rangePartitionDesc.getSingleRangePartitionDescs().isEmpty()) {
                throw new ParsingException("Automatic partition table creation only supports " +
                        "batch create partition syntax", rangePartitionDesc.getPos());
            }
            List<MultiRangePartitionDesc> multiRangePartitionDescs = rangePartitionDesc.getMultiRangePartitionDescs();
            for (MultiRangePartitionDesc multiRangePartitionDesc : multiRangePartitionDescs) {
                String descGranularity = multiRangePartitionDesc.getTimeUnit().toLowerCase();
                if (currentGranularity == null) {
                    currentGranularity = descGranularity;
                } else if (!currentGranularity.equals(descGranularity)) {
                    throw new ParsingException("The partition granularity of automatic partition table " +
                            "batch creation in advance should be consistent", rangePartitionDesc.getPos());
                }
            }
            AnalyzerUtils.checkAutoPartitionTableLimit(functionCallExpr, currentGranularity);
            rangePartitionDesc.setAutoPartitionTable(true);
        } else if (partitionDesc instanceof ListPartitionDesc && createTableStmt.isOlapEngine()) {
            // Only OLAP needs a non-nullable list partition column. External engines keep the
            // nullability the query derived: an Iceberg identity partition accepts NULL.
            for (ColumnDef columnDef : columnDefs) {
                for (String partitionColName : ((ListPartitionDesc) partitionDesc).getPartitionColNames()) {
                    if (columnDef.getName().equalsIgnoreCase(partitionColName)) {
                        columnDef.setAllowNull(false);
                    }
                }
            }
        }

        boolean resetInferredAggregation = reuseColumnDefs && createTableStmt.isOlapEngine()
                && CatalogMgr.isInternalCatalog(tableNameObject.getCatalog())
                && keysDesc != null && keysDesc.getKeysType() == KeysType.DUP_KEYS;
        analyzeCreateTable(createTableStmt, session, resetInferredAggregation);

        InsertStmt insertStmt = createTableAsSelectStmt.getInsertStmt();
        insertStmt.setQueryStatement(queryStatement);
    }

    private static void analyzeCreateTable(CreateTableStmt createTableStmt, ConnectContext session,
                                           boolean resetInferredAggregation) {
        List<ColumnDef> resetColumns = resetInferredAggregation
                ? clearInferredValueAggregation(createTableStmt.getColumnDefs()) : null;
        try {
            CreateTableAnalyzer.analyzeForCtas(createTableStmt, session);
        } catch (RuntimeException e) {
            if (resetColumns != null) {
                resetColumns.forEach(columnDef -> columnDef.setAggregateType(AggregateType.NONE));
            }
            throw e;
        }
    }

    private static List<ColumnDef> clearInferredValueAggregation(List<ColumnDef> columnDefs) {
        List<ColumnDef> resetColumns = null;
        for (ColumnDef columnDef : columnDefs) {
            if (!columnDef.isKey() && columnDef.getAggregateType() == AggregateType.NONE) {
                if (resetColumns == null) {
                    resetColumns = Lists.newArrayList();
                }
                resetColumns.add(columnDef);
                columnDef.setAggregateType(null);
            }
        }
        return resetColumns;
    }
}
