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
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.connector.ConnectorMetadataRequestContext;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.CatalogMgr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.AnalyzeHistogramDesc;
import com.starrocks.sql.ast.AnalyzeMultiColumnDesc;
import com.starrocks.sql.ast.AnalyzeStmt;
import com.starrocks.sql.ast.AnalyzeTypeDesc;
import com.starrocks.sql.ast.AstVisitorExtendInterface;
import com.starrocks.sql.ast.CreateAnalyzeJobStmt;
import com.starrocks.sql.ast.DropHistogramStmt;
import com.starrocks.sql.ast.DropStatsStmt;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.TableRef;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.SubfieldExpr;
import com.starrocks.sql.common.MetaUtils;
import com.starrocks.sql.optimizer.OptimizerFactory;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.statistic.ExternalFullStatisticsCollectJob;
import com.starrocks.statistic.StatisticUtils;
import com.starrocks.statistic.StatsConstants;
import com.starrocks.statistic.columns.ColumnUsage;
import com.starrocks.statistic.columns.ExternalColumnUsage;
import com.starrocks.statistic.columns.PredicateColumnsMgr;
import com.starrocks.type.Type;
import com.starrocks.type.VarcharType;
import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.collections4.ListUtils;
import org.apache.commons.lang3.NotImplementedException;
import org.apache.commons.lang3.math.NumberUtils;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import java.util.stream.Collectors;

import static com.starrocks.common.util.Util.normalizeName;
import static com.starrocks.connector.PartitionUtil.createPartitionKey;
import static com.starrocks.connector.PartitionUtil.toPartitionValues;

public class AnalyzeStmtAnalyzer {
    // ANALYZE ... PREDICATE COLUMNS collects at most this many STRUCT subfield paths of an external table
    static final int MAX_PREDICATE_SUBFIELD_PATHS = 16;

    // A recorded predicate column that is a STRUCT subfield path (s.a) of a table column ending at a field whose type
    // can have statistics.
    // The statistics name (v.a.b) of a path of a VARIANT column of an external table, typed VARCHAR as it is
    // collected, or null when the column is not one. A VARIANT path is not a STRUCT subfield, so the expression
    // analyzer cannot resolve it.
    static String variantPathColumnName(Table table, Expr column) {
        if (table.isNativeTableOrMaterializedView() || !(column instanceof SubfieldExpr subfield)
                || !(subfield.getChild(0) instanceof SlotRef slot)) {
            return null;
        }
        Column base = table.getColumn(slot.getColumnName());
        if (base == null || !base.getType().isVariantType()) {
            return null;
        }
        String name = base.getName() + "." + String.join(".", subfield.getFieldNames());
        if (!Config.enable_external_variant_path_statistics) {
            throw new SemanticException("Statistics of the VARIANT path '%s' are disabled: set the FE config " +
                    "enable_external_variant_path_statistics to true to collect them", name);
        }
        if (StatisticUtils.variantPathBase(table, name) == null) {
            throw new SemanticException("Unsupported VARIANT path '%s': a segment may only use letters, digits, " +
                    "'_' and '-'", name);
        }
        column.setType(VarcharType.VARCHAR);
        return name;
    }

    static boolean isCollectibleSubfieldPath(Table table, String name) {
        if (!name.contains(".")) {
            return false;
        }
        if (!Config.enable_external_variant_path_statistics && StatisticUtils.variantPathBase(table, name) != null) {
            return false;
        }
        Type type = StatisticUtils.resolveQueryStatisticsColumnType(table, name);
        return type != null && type.canStatistic();
    }

    public static void analyze(StatementBase statement, ConnectContext session) {
        new AnalyzeStatementAnalyzerVisitor().analyze(statement, session);
    }

    private static final List<String> VALID_PROPERTIES = Lists.newArrayList(
            StatsConstants.STATISTIC_AUTO_COLLECT_RATIO,
            StatsConstants.STATISTIC_AUTO_COLLECT_INTERVAL,
            StatsConstants.STATISTIC_SAMPLE_COLLECT_ROWS,
            StatsConstants.STATISTIC_EXCLUDE_PATTERN,

            StatsConstants.HIGH_WEIGHT_SAMPLE_RATIO,
            StatsConstants.MEDIUM_HIGH_WEIGHT_SAMPLE_RATIO,
            StatsConstants.MEDIUM_LOW_WEIGHT_SAMPLE_RATIO,
            StatsConstants.LOW_WEIGHT_SAMPLE_RATIO,

            StatsConstants.HISTOGRAM_BUCKET_NUM,
            StatsConstants.HISTOGRAM_MCV_SIZE,
            StatsConstants.HISTOGRAM_SAMPLE_RATIO,
            StatsConstants.HISTOGRAM_COLLECT_BUCKET_NDV_MODE,
            StatsConstants.INIT_SAMPLE_STATS_JOB,

            StatsConstants.EXTERNAL_ANALYZE_SCAN_BYTES_CAP,
            StatsConstants.EXTERNAL_ANALYZE_SCAN_FILES_CAP,
            StatsConstants.EXTERNAL_ANALYZE_SCAN_ROWS_CAP,
            StatsConstants.EXTERNAL_HISTOGRAM_WEIGHTED_SAMPLE,

            //Deprecated , just not throw exception
            StatsConstants.PRO_SAMPLE_RATIO,
            StatsConstants.PROP_UPDATE_INTERVAL_SEC_KEY,
            StatsConstants.PROP_COLLECT_INTERVAL_SEC_KEY
    );

    public static final List<String> NUMBER_PROP_KEY_LIST = ImmutableList.<String>builder().addAll(
            Lists.newArrayList(StatsConstants.STATISTIC_SAMPLE_COLLECT_ROWS,
                    StatsConstants.HISTOGRAM_BUCKET_NUM,
                    StatsConstants.HISTOGRAM_MCV_SIZE,
                    StatsConstants.HISTOGRAM_SAMPLE_RATIO)).build();

    // Properties that must parse as a long. Validated with the same parser the collector uses (Long.parseLong),
    // so accepted-but-unparseable inputs (e.g. "1e9", "1.0", an overflowing integer) are rejected here instead
    // of silently falling back to the global config default at collection time.
    private static final List<String> LONG_PROP_KEY_LIST = Lists.newArrayList(
            StatsConstants.EXTERNAL_ANALYZE_SCAN_BYTES_CAP,
            StatsConstants.EXTERNAL_ANALYZE_SCAN_FILES_CAP,
            StatsConstants.EXTERNAL_ANALYZE_SCAN_ROWS_CAP);

    // Properties that only take effect for external-table statistics collection. Setting them on an internal
    // (OLAP) table has no effect, so we reject them up front instead of silently ignoring the value.
    private static final List<String> EXTERNAL_ONLY_PROPERTIES = Lists.newArrayList(
            StatsConstants.EXTERNAL_ANALYZE_SCAN_BYTES_CAP,
            StatsConstants.EXTERNAL_ANALYZE_SCAN_FILES_CAP,
            StatsConstants.EXTERNAL_ANALYZE_SCAN_ROWS_CAP,
            StatsConstants.EXTERNAL_HISTOGRAM_WEIGHTED_SAMPLE);

    /**
     * Fills {@link StatsConstants#HISTOGRAM_SAMPLE_RATIO} for a histogram collection on {@code table}: the configured
     * (or user-supplied) ratio, raised so the sample holds at least {@link Config#statistic_sample_collect_rows} rows
     * and lowered so it holds at most {@link Config#histogram_max_sample_row_count}. Shared by ANALYZE ... UPDATE
     * HISTOGRAM and the query-triggered external histogram collection, so both sample the same way.
     */
    public static void resolveHistogramSampleRatio(ConnectContext session, TableName tableName, Table analyzeTable,
                                                   Map<String, String> properties) {
        double totalRows = 0;
        if (analyzeTable.isNativeTableOrMaterializedView()) {
            OlapTable analyzedOlapTable = (OlapTable) analyzeTable;
            totalRows = analyzedOlapTable.getRowCount();
        } else if (analyzeTable.metadataRowCountForSampling().isPresent()) {
            // The row count the table's metadata gives (0 when it cannot tell, which keeps the configured or
            // user-supplied ratio), no more than the rows cap lets the collection read.
            totalRows = cappedByScanRowsCap(analyzeTable.metadataRowCountForSampling().getAsDouble(), properties);
        } else {
            List<String> partitionNames = GlobalStateMgr.getCurrentState().getMetadataMgr()
                    .listPartitionNames(tableName.getCatalog(), tableName.getDb(),
                            tableName.getTbl(), ConnectorMetadataRequestContext.DEFAULT);
            List<PartitionKey> keys = new ArrayList<>();
            try {
                for (String partName : partitionNames) {
                    List<String> values = toPartitionValues(partName);
                    PartitionKey partitionKey = createPartitionKey(values, analyzeTable.getPartitionColumns(),
                            analyzeTable);
                    keys.add(partitionKey);
                }
            } catch (AnalysisException e) {
                throw new SemanticException("can not get partition keys for table : %s.%s.%s, %s",
                        tableName.getCatalog(), tableName.getDb(), tableName.getTbl(), e.getMessage());
            }

            Statistics tableStats = session.getGlobalStateMgr().getMetadataMgr().
                    getTableStatistics(OptimizerFactory.initContext(session, new ColumnRefFactory()),
                            tableName.getCatalog(), analyzeTable, Maps.newHashMap(), keys, null);
            // The rows cap already limits what the collection reads: a ratio sized on the whole table would shrink the
            // sample a second time.
            totalRows = cappedByScanRowsCap(tableStats.getOutputRowCount(), properties);
        }
        double sampleRows = totalRows *
                Double.parseDouble(properties.get(StatsConstants.HISTOGRAM_SAMPLE_RATIO));
        if (sampleRows < Config.statistic_sample_collect_rows && totalRows != 0) {
            if (Config.statistic_sample_collect_rows > totalRows) {
                properties.put(StatsConstants.HISTOGRAM_SAMPLE_RATIO, "1");
            } else {
                properties.put(StatsConstants.HISTOGRAM_SAMPLE_RATIO, String.valueOf(
                        BigDecimal.valueOf(
                                        (double) Config.statistic_sample_collect_rows / totalRows)
                                .setScale(8, RoundingMode.HALF_UP).doubleValue()));
            }
        } else if (sampleRows > Config.histogram_max_sample_row_count) {
            properties.put(StatsConstants.HISTOGRAM_SAMPLE_RATIO, String.valueOf(
                    BigDecimal.valueOf((double) Config.histogram_max_sample_row_count /
                                    (totalRows == 0L ? 1L : totalRows))
                            .setScale(8, RoundingMode.HALF_UP).doubleValue()));
        }
    }

    private static double cappedByScanRowsCap(double rows, Map<String, String> properties) {
        long rowsCap = ExternalFullStatisticsCollectJob.resolveScanCap(properties,
                StatsConstants.EXTERNAL_ANALYZE_SCAN_ROWS_CAP, Config.connector_table_analyze_scan_rows_cap, -1);
        return rowsCap > 0 ? Math.min(rows, rowsCap) : rows;
    }

    public static boolean isSupportedHistogramAnalyzeTableType(Table table) {
        return table.isNativeTableOrMaterializedView() || table.supportsHistogramStatistics();
    }

    static class AnalyzeStatementAnalyzerVisitor implements AstVisitorExtendInterface<Void, ConnectContext> {
        public void analyze(StatementBase statement, ConnectContext session) {
            visit(statement, session);
        }

        @Override
        public Void visitAnalyzeStatement(AnalyzeStmt statement, ConnectContext session) {
            TableRef tableRef = AnalyzerUtils.normalizedTableRef(statement.getTableRef(), session);
            statement.setTableRef(tableRef);
            TableName tableName = new TableName(tableRef.getCatalogName(), tableRef.getDbName(),
                    tableRef.getTableName(), tableRef.getPos());
            Table analyzeTable = MetaUtils.getSessionAwareTable(session, null, tableName);
            AnalyzeTypeDesc analyzeTypeDesc = statement.getAnalyzeTypeDesc();
            if (StatisticUtils.statisticDatabaseBlackListCheck(statement.getDbName())) {
                throw new SemanticException("Forbidden collect database: %s", statement.getDbName());
            }

            // ANALYZE TABLE xxx (col1, col2, ...)
            List<Expr> columns = statement.getColumns();

            if (analyzeTypeDesc instanceof AnalyzeMultiColumnDesc) {
                if (columns.size() <= 1) {
                    throw new SemanticException("must greater than 1 column on multi-column combined analyze statement");
                }

                if (columns.size() > Config.statistics_max_multi_column_combined_num) {
                    throw new SemanticException("column size " + columns.size() + " exceeded max size of " +
                            Config.statistics_max_multi_column_combined_num + " on multi-column combined analyze statement");
                }

                if (statement.getPartitionNames() != null) {
                    throw new SemanticException("not support specify partition names on multi-column analyze statement");
                }

                if (statement.isAsync()) {
                    throw new SemanticException("not support async analyze on multi-column analyze statement");
                }
            }

            if (CollectionUtils.isNotEmpty(columns)) {
                Set<String> mentionedColumns = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
                // The actual column name, avoiding case sensitivity issues
                List<String> realColumnNames = Lists.newArrayList();
                for (Expr column : columns) {
                    String colName = variantPathColumnName(analyzeTable, column);
                    if (colName == null) {
                        ExpressionAnalyzer.analyzeExpression(column, new AnalyzeState(), new Scope(
                                RelationId.anonymous(), new RelationFields(analyzeTable.getBaseSchema().stream()
                                        .map(col -> new Field(col.getName(), col.getType(), tableName, null))
                                        .collect(Collectors.toList()))), session);
                        colName = StatisticUtils.getColumnName(analyzeTable, column);
                    }
                    if (!mentionedColumns.add(colName)) {
                        throw new SemanticException("Column '%s' specified twice", colName);
                    }
                    realColumnNames.add(colName);
                }
                statement.setColumnNames(realColumnNames);
            }

            if (statement.getPartitionNames() != null) {
                if (!analyzeTable.isNativeTableOrMaterializedView()) {
                    throw new SemanticException("Analyze partition only support olap table");
                }
                List<Long> pidList = Lists.newArrayList();
                for (String partitionName : statement.getPartitionNames().getPartitionNames()) {
                    Partition p = analyzeTable.getPartition(partitionName);
                    if (p == null) {
                        throw new SemanticException("Partition '%s' not found", partitionName);
                    }
                    pidList.add(p.getId());
                }
                statement.setPartitionIds(pidList);
            }

            // ANALYZE TABLE xxx
            // ANALYZE TABLE xxx ALL COLUMNS
            if (statement.isAllColumns() && CollectionUtils.isEmpty(columns)) {
                List<String> collectibleColumns = StatisticUtils.getCollectibleColumns(analyzeTable);
                statement.setColumnNames(collectibleColumns);
            }

            // ANALYZE TABLE xxx PREDICATE COLUMNS
            if (statement.isUsePredicateColumns()) {
                // check if the table type is supported
                if (!analyzeTable.isNativeTableOrMaterializedView() && !analyzeTable.isAnalyzableExternalTable()) {
                    throw new SemanticException("Only analyzable table can support ANALYZE PREDICATE COLUMNS");
                }

                Set<String> collectibleColumns = Set.copyOf(StatisticUtils.getCollectibleColumns(analyzeTable));
                List<String> targetColumns = Lists.newArrayList();

                if (analyzeTable.isNativeTableOrMaterializedView()) {
                    TableName tableNameForPredicate = new TableName(tableRef.getCatalogName(), tableRef.getDbName(),
                            tableRef.getTableName(), tableRef.getPos());
                    List<ColumnUsage> predicateColumns =
                            PredicateColumnsMgr.getInstance().queryPredicateColumns(tableNameForPredicate);
                    for (ColumnUsage col : ListUtils.emptyIfNull(predicateColumns)) {
                        Column realColumn = analyzeTable.getColumnByUniqueId(col.getColumnFullId().getColumnUniqueId());
                        if (realColumn != null && collectibleColumns.contains(realColumn.getName())) {
                            targetColumns.add(realColumn.getName());
                        }
                    }
                } else {
                    List<String> subfieldPaths = Lists.newArrayList();
                    for (ExternalColumnUsage col : ListUtils.emptyIfNull(
                            PredicateColumnsMgr.getInstance().queryExternalPredicateColumns(analyzeTable))) {
                        Column realColumn = analyzeTable.getColumn(col.getColumnName());
                        if (realColumn != null) {
                            if (collectibleColumns.contains(realColumn.getName())) {
                                targetColumns.add(realColumn.getName());
                            }
                        } else if (Config.enable_external_subfield_statistics_auto_collection
                                && isCollectibleSubfieldPath(analyzeTable, col.getColumnName())) {
                            subfieldPaths.add(col.getColumnName());
                        }
                    }
                    // the STRUCT subfield paths the queries filter on (s.a), at most a few per table
                    subfieldPaths.stream().sorted().limit(MAX_PREDICATE_SUBFIELD_PATHS).forEach(targetColumns::add);
                    if (targetColumns.isEmpty()) {
                        throw new SemanticException("No predicate columns found for external table '%s'",
                                analyzeTable.getName());
                    }
                }

                statement.setColumnNames(targetColumns);
            }

            analyzeProperties(statement.getProperties(), analyzeTable);
            analyzeAnalyzeTypeDesc(session, statement, statement.getAnalyzeTypeDesc());

            if (CatalogMgr.isExternalCatalog(statement.getCatalogName())) {
                if (!analyzeTable.isAnalyzableExternalTable()) {
                    throw new SemanticException(
                            "Analyze external table only support hive, iceberg, deltalake, paimon and odps table",
                            tableName.toString());
                } else if (analyzeTypeDesc instanceof AnalyzeMultiColumnDesc) {
                    throw new SemanticException("Don't support analyze multi-columns combined statistics on external table");
                }

                statement.setExternal(true);
            } else if (CatalogMgr.ResourceMappingCatalog.isResourceMappingCatalog(analyzeTable.getCatalogName())) {
                throw new SemanticException("Don't support analyze external table created by resource mapping");
            }
            return null;
        }

        @Override
        public Void visitCreateAnalyzeJobStatement(CreateAnalyzeJobStmt statement, ConnectContext session) {
            TableRef tableRef = statement.getTableRef();
            // Resolved target table when the job targets a single table; stays null for database/catalog-wide
            // jobs. Used to validate table-scoped properties (see analyzeProperties).
            Table analyzeJobTable = null;
            if (tableRef != null) {
                tableRef = AnalyzerUtils.normalizedTableRef(tableRef, session);
                statement.setTableRef(tableRef);

                if ((Strings.isNullOrEmpty(tableRef.getCatalogName()) &&
                        CatalogMgr.isExternalCatalog(session.getCurrentCatalog())) ||
                        CatalogMgr.isExternalCatalog(tableRef.getCatalogName())) {
                    if (tableRef.getTableName() == null) {
                        throw new SemanticException("External catalog don't support analyze all tables, please give a" +
                                " specific table");
                    }
                    String catalogName = Strings.isNullOrEmpty(tableRef.getCatalogName()) ?
                            session.getCurrentCatalog() : tableRef.getCatalogName();
                    statement.setCatalogName(normalizeName(catalogName));
                    String dbName = tableRef.getDbName();
                    TableName tableName = new TableName(catalogName, dbName, tableRef.getTableName(), tableRef.getPos());
                    Table analyzeTable = MetaUtils.getSessionAwareTable(session, null, tableName);
                    analyzeJobTable = analyzeTable;
                    if (!analyzeTable.isAnalyzableExternalTable()) {
                        throw new SemanticException("Analyze external table only support hive, iceberg, deltalake, " +
                                "paimon and odps table", tableName.toString());
                    } else if (statement.getAnalyzeTypeDesc() instanceof AnalyzeMultiColumnDesc) {
                        throw new SemanticException(
                                "Don't support analyze multi-columns combined statistics on external table");
                    }
                } else if (CatalogMgr.ResourceMappingCatalog.isResourceMappingCatalog(tableRef.getCatalogName())) {
                    throw new SemanticException("Don't support analyze external table created by resource mapping");
                }
            }

            if (statement.getDbName() != null && statement.getTableName() == null) {
                if (statement.isNative() &&
                        StatisticUtils.statisticDatabaseBlackListCheck(statement.getDbName())) {
                    throw new SemanticException("Forbidden collect database: %s", statement.getDbName());
                }
                String catalogName = statement.getCatalogName();
                if (Strings.isNullOrEmpty(catalogName)) {
                    catalogName = session.getCurrentCatalog();
                    statement.setCatalogName(normalizeName(catalogName));
                }
                Database db = GlobalStateMgr.getCurrentState().getMetadataMgr()
                        .getDb(session, catalogName, statement.getDbName());
                if (db == null) {
                    String catalogPrefix = Strings.isNullOrEmpty(catalogName) ? "" : catalogName + ".";
                    throw new SemanticException("Database %s is not found", catalogPrefix + statement.getDbName());
                }

                statement.setDbId(db.getId());
            } else if (statement.getTableName() != null) {
                String catalogName = statement.getCatalogName();
                if (Strings.isNullOrEmpty(catalogName)) {
                    catalogName = session.getCurrentCatalog();
                    statement.setCatalogName(normalizeName(catalogName));
                }
                Database db = GlobalStateMgr.getCurrentState().getMetadataMgr()
                        .getDb(session, catalogName, statement.getDbName());
                if (db == null) {
                    String catalogPrefix = Strings.isNullOrEmpty(catalogName) ? "" : catalogName + ".";
                    throw new SemanticException("Database %s is not found", catalogPrefix + statement.getDbName());
                }
                NodePosition tablePos = tableRef == null ? NodePosition.ZERO : tableRef.getPos();
                TableName tableName = new TableName(statement.getCatalogName(), statement.getDbName(),
                        statement.getTableName(), tablePos);
                Table analyzeTable = MetaUtils.getSessionAwareTable(session, db, tableName);
                analyzeJobTable = analyzeTable;

                if (analyzeTable.isTemporaryTable()) {
                    throw new SemanticException("Don't support create analyze job for temporary table");
                }

                if (CatalogMgr.ResourceMappingCatalog.isResourceMappingCatalog(analyzeTable.getCatalogName())) {
                    throw new SemanticException("Don't support analyze external table created by resource mapping");
                }

                // Analyze columns mentioned in the statement.
                Set<String> mentionedColumns = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);

                List<Expr> columns = statement.getColumns();
                // The actual column name, avoiding case sensitivity issues
                List<String> realColumnNames = Lists.newArrayList();
                if (columns != null && !columns.isEmpty()) {
                    for (Expr column : columns) {
                        ExpressionAnalyzer.analyzeExpression(column, new AnalyzeState(), new Scope(RelationId.anonymous(),
                                new RelationFields(analyzeTable.getBaseSchema().stream().map(col -> new Field(col.getName(),
                                                col.getType(), tableName, null))
                                        .collect(Collectors.toList()))), session);
                        String colName = StatisticUtils.getColumnName(analyzeTable, column);
                        if (!mentionedColumns.add(colName)) {
                            throw new SemanticException("Column '%s' specified twice", colName);
                        }
                        realColumnNames.add(colName);
                    }
                    statement.setColumnNames(realColumnNames);
                }

                statement.setDbId(db.getId());
                statement.setTableId(analyzeTable.getId());
            } else {
                if (CatalogMgr.isExternalCatalog(session.getCurrentCatalog())) {
                    throw new SemanticException("External catalog %s don't support analyze all databases",
                            session.getCurrentCatalog());
                }
            }
            analyzeProperties(statement.getProperties(), analyzeJobTable);
            analyzeAnalyzeTypeDesc(session, statement, statement.getAnalyzeTypeDesc());
            return null;
        }

        private void analyzeProperties(Map<String, String> properties, Table analyzeTable) {
            for (String property : properties.keySet()) {
                if (!VALID_PROPERTIES.contains(property)) {
                    throw new SemanticException("Property '%s' is not valid", property);
                }
            }

            // Reject external-only properties on internal (OLAP) tables so an unsupported knob fails loudly
            // rather than being silently dropped. When analyzeTable is null (e.g. a database/catalog-wide
            // analyze job) there is no single table to validate against, so this check is skipped.
            if (analyzeTable != null && !analyzeTable.isAnalyzableExternalTable()) {
                for (String key : EXTERNAL_ONLY_PROPERTIES) {
                    if (properties.containsKey(key)) {
                        throw new SemanticException("Property '%s' is only supported for external tables", key);
                    }
                }
            }

            for (String key : NUMBER_PROP_KEY_LIST) {
                if (properties.containsKey(key) && !NumberUtils.isCreatable(properties.get(key))) {
                    throw new SemanticException("Property '%s' value must be numeric", key);
                }
            }

            for (String key : LONG_PROP_KEY_LIST) {
                if (properties.containsKey(key)) {
                    try {
                        Long.parseLong(properties.get(key).trim());
                    } catch (NumberFormatException e) {
                        throw new SemanticException("Property '%s' value must be an integer", key);
                    }
                }
            }

            if (properties.containsKey(StatsConstants.STATISTIC_EXCLUDE_PATTERN)) {
                String pattern = properties.get(StatsConstants.STATISTIC_EXCLUDE_PATTERN);
                // check regex
                try {
                    Pattern.compile(pattern);
                } catch (PatternSyntaxException e) {
                    throw new SemanticException("Property %s value is error, msg: %s",
                            StatsConstants.STATISTIC_EXCLUDE_PATTERN, e.getMessage());
                }
            }
        }

        private void analyzeAnalyzeTypeDesc(ConnectContext session, StatementBase statement,
                                            AnalyzeTypeDesc analyzeTypeDesc) {
            if (analyzeTypeDesc instanceof AnalyzeHistogramDesc) {
                List<Expr> columns;
                Map<String, String> properties;
                TableName tableName;
                if (statement instanceof AnalyzeStmt) {
                    AnalyzeStmt analyzeStmt = (AnalyzeStmt) statement;
                    columns = analyzeStmt.getColumns();
                    properties = analyzeStmt.getProperties();
                    TableRef tableRef = analyzeStmt.getTableRef();
                    tableName = new TableName(tableRef.getCatalogName(), tableRef.getDbName(),
                            tableRef.getTableName(), tableRef.getPos());
                } else if (statement instanceof CreateAnalyzeJobStmt) {
                    CreateAnalyzeJobStmt createAnalyzeJobStmt = (CreateAnalyzeJobStmt) statement;
                    columns = createAnalyzeJobStmt.getColumns();
                    properties = createAnalyzeJobStmt.getProperties();
                    TableRef tableRef = createAnalyzeJobStmt.getTableRef();
                    if (tableRef != null) {
                        tableName = new TableName(tableRef.getCatalogName(), tableRef.getDbName(),
                                tableRef.getTableName(), tableRef.getPos());
                    } else {
                        tableName = new TableName(createAnalyzeJobStmt.getCatalogName(),
                                createAnalyzeJobStmt.getDbName(), null, null);
                    }
                } else {
                    throw new NotImplementedException("unreachable");
                }

                Table analyzeTable = MetaUtils.getSessionAwareTable(session, null, tableName);
                if (!isSupportedHistogramAnalyzeTableType(analyzeTable)) {
                    throw new SemanticException("Can't create histogram statistics on table type is %s",
                            analyzeTable.getType().name());
                }
                if (statement instanceof CreateAnalyzeJobStmt && !analyzeTable.supportsScheduledHistogramJob()) {
                    throw new SemanticException("Can't create a scheduled histogram job on table type is %s, " +
                            "use ANALYZE TABLE ... UPDATE HISTOGRAM", analyzeTable.getType().name());
                }
                // Explicitly-listed columns: reject unsupported types outright.
                for (Expr column : columns) {
                    if (StatisticUtils.isUnsupportedHistogramColumnType(column.getType())) {
                        throw new SemanticException("Can't create histogram statistics on column type is %s",
                                column.getType().toSql());
                    }
                }

                // Filters out unsupported types from the list of columns to analyze, if no columns were explicitly listed.
                if (columns.isEmpty() && statement instanceof AnalyzeStmt) {
                    AnalyzeStmt analyzeStmt = (AnalyzeStmt) statement;
                    if (CollectionUtils.isNotEmpty(analyzeStmt.getColumnNames())) {
                        List<String> supported = analyzeStmt.getColumnNames().stream()
                                .filter(name -> {
                                    Column col = analyzeTable.getColumn(name);
                                    return col != null && !StatisticUtils.isUnsupportedHistogramColumnType(col.getType());
                                })
                                .collect(Collectors.toList());

                        analyzeStmt.setColumnNames(supported);
                    }
                }

                long bucket = ((AnalyzeHistogramDesc) analyzeTypeDesc).getBuckets();
                if (bucket <= 0) {
                    throw new SemanticException("Bucket number can't less than 1");
                }
                properties.put(StatsConstants.HISTOGRAM_BUCKET_NUM, String.valueOf(bucket));

                properties.computeIfAbsent(StatsConstants.HISTOGRAM_MCV_SIZE,
                        p -> String.valueOf(Config.histogram_mcv_size));
                properties.computeIfAbsent(StatsConstants.HISTOGRAM_SAMPLE_RATIO,
                        p -> String.valueOf(Config.histogram_sample_ratio));
                properties.computeIfAbsent(StatsConstants.HISTOGRAM_COLLECT_BUCKET_NDV_MODE,
                        p -> String.valueOf(Config.histogram_collect_bucket_ndv_mode));

                resolveHistogramSampleRatio(session, tableName, analyzeTable, properties);
            }
        }

        @Override
        public Void visitDropStatsStatement(DropStatsStmt statement, ConnectContext session) {
            TableRef tableRef = AnalyzerUtils.normalizedTableRef(statement.getTableRef(), session);
            statement.setTableRef(tableRef);
            if (CatalogMgr.isExternalCatalog(tableRef.getCatalogName())) {
                statement.setExternal(true);
            }
            return null;
        }

        @Override
        public Void visitDropHistogramStatement(DropHistogramStmt statement, ConnectContext session) {
            TableRef tableRef = AnalyzerUtils.normalizedTableRef(statement.getTableRef(), session);
            statement.setTableRef(tableRef);
            if (CatalogMgr.isExternalCatalog(tableRef.getCatalogName())) {
                statement.setExternal(true);
            }

            TableName tableName = new TableName(tableRef.getCatalogName(), tableRef.getDbName(),
                    tableRef.getTableName(), tableRef.getPos());
            Table analyzeTable = MetaUtils.getSessionAwareTable(session, null, tableName);
            List<Expr> columns = statement.getColumns();
            List<String> realColumnNames = Lists.newArrayList();
            for (Expr column : columns) {
                ExpressionAnalyzer.analyzeExpression(column, new AnalyzeState(), new Scope(RelationId.anonymous(),
                        new RelationFields(analyzeTable.getBaseSchema().stream().map(col -> new Field(col.getName(),
                                        col.getType(), tableName, null))
                                .collect(Collectors.toList()))), session);
                String colName = StatisticUtils.getColumnName(analyzeTable, column);
                realColumnNames.add(colName);
            }
            statement.setColumnNames(realColumnNames);
            return null;
        }
    }
}
