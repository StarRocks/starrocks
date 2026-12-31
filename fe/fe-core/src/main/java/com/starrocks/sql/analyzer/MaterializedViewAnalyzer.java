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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Joiner;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Multimap;
import com.google.common.collect.Sets;
import com.google.common.collect.Streams;
import com.starrocks.alter.AlterJobMgr;
import com.starrocks.catalog.BaseTableInfo;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.ColumnBuilder;
import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.ExpressionRangePartitionInfoV2;
import com.starrocks.catalog.ExternalOlapTable;
import com.starrocks.catalog.Function;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.Index;
import com.starrocks.catalog.JDBCTable;
import com.starrocks.catalog.ListPartitionInfo;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.MvId;
import com.starrocks.catalog.MysqlTable;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PaimonTable;
import com.starrocks.catalog.PartitionInfo;
import com.starrocks.catalog.PartitionType;
import com.starrocks.catalog.RangePartitionInfo;
import com.starrocks.catalog.SqlFunction;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReport;
import com.starrocks.common.FeConstants;
import com.starrocks.common.Pair;
import com.starrocks.common.util.DateUtils;
import com.starrocks.common.util.PropertyAnalyzer;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.connector.iceberg.IcebergApiConverter;
import com.starrocks.connector.iceberg.IcebergPartitionTransform;
import com.starrocks.mv.analyzer.MVPartitionSlotRefResolver;
import com.starrocks.planner.SlotDescriptor;
import com.starrocks.planner.SlotId;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.sql.analyzer.mv.IVMAnalyzer;
import com.starrocks.sql.analyzer.mv.RowIdStrategy;
import com.starrocks.sql.ast.AggregateType;
import com.starrocks.sql.ast.AlterMaterializedViewStmt;
import com.starrocks.sql.ast.AstTraverser;
import com.starrocks.sql.ast.AstVisitorExtendInterface;
import com.starrocks.sql.ast.CancelRefreshMaterializedViewStmt;
import com.starrocks.sql.ast.ColWithComment;
import com.starrocks.sql.ast.ColumnDef;
import com.starrocks.sql.ast.CreateMaterializedViewStatement;
import com.starrocks.sql.ast.DistributionDesc;
import com.starrocks.sql.ast.DropMaterializedViewStmt;
import com.starrocks.sql.ast.HashDistributionDesc;
import com.starrocks.sql.ast.IncrementalRefreshSchemeDesc;
import com.starrocks.sql.ast.IndexDef;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.OrderByElement;
import com.starrocks.sql.ast.PartitionRangeDesc;
import com.starrocks.sql.ast.QualifiedName;
import com.starrocks.sql.ast.QueryRelation;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.RandomDistributionDesc;
import com.starrocks.sql.ast.RangeDistributionDesc;
import com.starrocks.sql.ast.RefreshMaterializedViewStatement;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.SetOperationRelation;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.TableRef;
import com.starrocks.sql.ast.TableRelation;
import com.starrocks.sql.ast.ViewRelation;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprSubstitutionMap;
import com.starrocks.sql.ast.expression.ExprSubstitutionVisitor;
import com.starrocks.sql.ast.expression.ExprToSql;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.ast.expression.FieldReference;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.ast.expression.Subquery;
import com.starrocks.sql.ast.expression.TimestampArithmeticExpr;
import com.starrocks.sql.ast.expression.TypeDef;
import com.starrocks.sql.common.PListCell;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.Optimizer;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.OptimizerFactory;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.base.PhysicalPropertySet;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.ScalarOperatorRewriter;
import com.starrocks.sql.optimizer.rule.ivm.common.IvmOpUtils;
import com.starrocks.sql.optimizer.rule.transformation.materialization.MvUtils;
import com.starrocks.sql.optimizer.transformer.ExpressionMapping;
import com.starrocks.sql.optimizer.transformer.LogicalPlan;
import com.starrocks.sql.optimizer.transformer.OptExprBuilder;
import com.starrocks.sql.optimizer.transformer.RelationTransformer;
import com.starrocks.sql.optimizer.transformer.SqlToScalarOperatorTranslator;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.sql.parser.ParsingException;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.sql.plan.PlanFragmentBuilder;
import com.starrocks.type.IntegerType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.ScalarType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeFactory;
import org.apache.commons.collections.map.CaseInsensitiveMap;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.types.Types;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.jetbrains.annotations.NotNull;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.starrocks.catalog.InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME;
import static com.starrocks.server.CatalogMgr.ResourceMappingCatalog.isResourceMappingCatalog;
import static com.starrocks.server.CatalogMgr.isInternalCatalog;
import static com.starrocks.sql.optimizer.rewrite.ScalarOperatorRewriter.DEFAULT_TYPE_CAST_RULE;

public class MaterializedViewAnalyzer {
    private static final Logger LOG = LogManager.getLogger(MaterializedViewAnalyzer.class);
    private static final ThreadLocal<Boolean> REANALYZING_EXISTING_MV = ThreadLocal.withInitial(() -> false);

    private static final Set<JDBCTable.ProtocolType> SUPPORTED_JDBC_PARTITION_TYPE =
            ImmutableSet.of(JDBCTable.ProtocolType.MYSQL, JDBCTable.ProtocolType.MARIADB);

    private static final Set<Table.TableType> SUPPORTED_TABLE_TYPE =
            ImmutableSet.of(Table.TableType.OLAP,
                    Table.TableType.HIVE,
                    Table.TableType.HUDI,
                    Table.TableType.ICEBERG,
                    Table.TableType.JDBC,
                    Table.TableType.MYSQL,
                    Table.TableType.PAIMON,
                    Table.TableType.ODPS,
                    Table.TableType.KUDU,
                    Table.TableType.DELTALAKE,
                    Table.TableType.VIEW,
                    Table.TableType.HIVE_VIEW,
                    Table.TableType.PAIMON_VIEW);

    public static void analyze(StatementBase stmt, ConnectContext session) {
        new MaterializedViewAnalyzerVisitor().visit(stmt, session);
    }

    /** Runs {@code analysis} as the re-analysis of an existing mv's reconstructed DDL (ALTER ... ACTIVE). */
    public static void reanalyzeExistingMv(Runnable analysis) {
        boolean previous = REANALYZING_EXISTING_MV.get();
        REANALYZING_EXISTING_MV.set(true);
        try {
            analysis.run();
        } finally {
            REANALYZING_EXISTING_MV.set(previous);
        }
    }

    public static Set<BaseTableInfo> getBaseTableInfos(QueryStatement queryStatement) {
        return getBaseTableInfos(AnalyzerUtils.collectAllConnectorTableAndViewWithViewDefinition(queryStatement));
    }

    public static Set<BaseTableInfo> getBaseTableInfos(Map<TableName, Table> tableNameTableMap) {
        Set<BaseTableInfo> baseTableInfos = Sets.newHashSet();
        for (Map.Entry<TableName, Table> entry : tableNameTableMap.entrySet()) {
            TableName tableName = entry.getKey();
            Table table = entry.getValue();
            Preconditions.checkState(table != null, "Materialized view base table is null");
            if (isInternalCatalog(tableName.getCatalog())) {
                Database database = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(tableName.getDb());
                baseTableInfos.add(new BaseTableInfo(database.getId(), database.getFullName(),
                        table.getName(), table.getId()));
            } else {
                baseTableInfos.add(new BaseTableInfo(tableName.getCatalog(), tableName.getDb(),
                        table.getName(), table.getTableIdentifier()));
            }
        }
        return baseTableInfos;
    }

    private static boolean isSupportBasedOnTable(Table table) {
        return SUPPORTED_TABLE_TYPE.contains(table.getType()) || table instanceof OlapTable;
    }

    /**
     * Check if the table is external table from resource.
     */
    public static boolean isExternalTableFromResource(Table table) {
        // external olap table is not supported to use for creating materialized view.
        if (table instanceof ExternalOlapTable) {
            return true;
        }
        // olap table is not external table
        if (table instanceof OlapTable) {
            return false;
        }
        String catalog = table.getCatalogName();
        return Strings.isNullOrEmpty(catalog) || isResourceMappingCatalog(catalog);
    }

    /**
     * We can support some external tables for creating materialized view.
     * For more details see: https://github.com/StarRocks/starrocks/issues/19581
     *
     * @param table : table to check
     * @return true if the external table is supported for materialized view
     */
    public static boolean isSupportedExternalTables(Table table) {
        // if the table is not external table, return true directly
        if (!isExternalTableFromResource(table)) {
            return true;
        }
        // only jdbc external table can be used for creating mv
        if (table instanceof JDBCTable || table instanceof MysqlTable) {
            return true;
        }
        return false;
    }

    public static void checkBaseTables(Map<TableName, Table> tableNameTableMap, boolean allowIcebergPartitionEvolution) {
        for (Map.Entry<TableName, Table> entry : tableNameTableMap.entrySet()) {
            TableName tableName = entry.getKey();
            Table table = entry.getValue();
            Preconditions.checkState(table != null, "Materialized view base table is null");
            if (!isSupportBasedOnTable(table)) {
                throw new SemanticException("Create/Rebuild materialized view do not support the table type: " +
                        table.getType(), tableName.getPos());
            }
            if (table instanceof MaterializedView && !((MaterializedView) table).isActive()) {
                throw new SemanticException(
                        "Create/Rebuild materialized view from inactive materialized view: " + table.getName(),
                        tableName.getPos());
            }

            // The view itself is recorded as an MV dependency, but its underlying base tables
            // have already been expanded and will be checked separately.
            if (table.isView()) {
                continue;
            }

            if (!allowIcebergPartitionEvolution && table instanceof IcebergTable) {
                IcebergTable icebergTable = (IcebergTable) table;
                if (icebergTable.getNativeTable().specs().size() > 1) {
                    throw new SemanticException("Do not support create materialized view when base iceberg table " +
                            table.getName() + " has done partition evolution", tableName.getPos());
                }
            }
            if (!FeConstants.isReplayFromQueryDump && !isSupportedExternalTables(table)) {
                throw new SemanticException(
                        "Only supports creating materialized views based on the external table " +
                                "which created by catalog", tableName.getPos());
            }
        }
    }

    /** {@code pair.second} for schema columns not produced by any query expression (storage-filled). */
    private static final int NO_QUERY_OUTPUT = -1;

    @VisibleForTesting
    protected static List<Integer> getQueryOutputIndices(List<Pair<Column, Integer>> mvColumnPairs) {
        return Streams
                .mapWithIndex(mvColumnPairs.stream(), (pair, idx) -> Pair.create(pair.second, (int) idx))
                .filter(p -> p.first != NO_QUERY_OUTPUT)
                .sorted(Comparator.comparingInt(x -> x.first))
                .map(x -> x.second)
                .collect(Collectors.toList());
    }

    private static Column createAutoIncrementRowIdColumn() {
        Column col = new Column(IvmOpUtils.COLUMN_ROW_ID, IntegerType.BIGINT, false);
        col.setIsKey(true);
        col.setIsAllowNull(false);
        col.setIsHidden(true);
        col.setIsAutoIncrement(true);
        return col;
    }

    /**
     * How an mv's key columns relate to its sort key. A duplicate-key mv has no row identity of its own, so
     * its key columns ARE its sort key and both lists are equal; an incremental mv is keyed by
     * {@code __ROW_ID__}, so the two can differ.
     */
    private record MvKeyLayout(List<String> keyColumns, List<String> sortKeyColumns) {
        static MvKeyLayout merged(List<String> columns) {
            List<String> shared = columns == null ? Lists.newArrayList() : columns;
            return new MvKeyLayout(shared, shared);
        }

        boolean isSortKeyIndependent() {
            return !keyColumns.equals(sortKeyColumns);
        }
    }

    private static MvKeyLayout resolveMvKeyLayout(CreateMaterializedViewStatement statement,
                                                  ConnectContext context) {
        checkIvmSortKeySupported(statement, context);
        if (statement.getRowIdStrategy() == null) {
            // A duplicate-key mv's key columns ARE its sort key; an empty list is chosen from the columns
            // once they exist.
            return MvKeyLayout.merged(statement.getSortKeys());
        }
        // An incremental mv is keyed by __ROW_ID__ alone, whichever row-id strategy produced it. An ORDER BY
        // is then a sort key of its own; without one the mv sorts by that key column.
        List<String> rowIdKey = Lists.newArrayList(IvmOpUtils.COLUMN_ROW_ID);
        return CollectionUtils.isEmpty(statement.getOrderByElements())
                ? MvKeyLayout.merged(rowIdKey)
                : new MvKeyLayout(rowIdKey, statement.getSortKeys());
    }

    /**
     * A range-distributed table derives its tablet boundaries from its sort key, which the storage engine
     * requires to equal the primary key -- and an incremental mv's primary key is the derived
     * {@code __ROW_ID__}, a column the user cannot name. An {@code ORDER BY} there could therefore only be
     * reinterpreted, so it is rejected. A duplicate-key mv is exempt, as it is for CREATE TABLE.
     */
    private static void checkIvmSortKeySupported(CreateMaterializedViewStatement statement,
                                                ConnectContext context) {
        if (statement.getRowIdStrategy() == null || CollectionUtils.isEmpty(statement.getOrderByElements())) {
            return;
        }
        // Only for a range distribution this CREATE selects: RANGE has no SQL syntax, so an explicit desc
        // means a reconstructed DDL, and rejecting one would leave an existing mv unable to reactivate.
        boolean enableRangeDistribution = Config.enable_range_distribution
                || (context != null && context.getSessionVariable().isEnableRangeDistribution());
        if (statement.getDistributionDesc() == null && enableRangeDistribution) {
            throw new SemanticException("ORDER BY is not supported on a range-distributed incremental "
                    + "materialized view. Add DISTRIBUTED BY HASH(...) to sort by the ORDER BY columns, "
                    + "or remove ORDER BY.");
        }
    }

    static class MaterializedViewAnalyzerVisitor implements AstVisitorExtendInterface<Void, ConnectContext> {

        public enum RefreshTimeUnit {
            DAY,
            HOUR,
            MINUTE,
            SECOND
        }

        private static void rejectCurrentTimeFunction(CreateMaterializedViewStatement statement) {
            // Rejecting a re-analysis would leave an mv created before this check unable to reactivate.
            if (REANALYZING_EXISTING_MV.get()) {
                return;
            }
            Optional<FunctionCallExpr> timeFunction =
                    AnalyzerUtils.findCurrentTimeFunction(statement.getQueryStatement());
            if (timeFunction.isEmpty()) {
                return;
            }
            throw new SemanticException(String.format("Incremental refresh does not support %s in the materialized "
                    + "view definition: rows already in the materialized view are not re-evaluated as time passes. "
                    + "Use refresh_mode = 'pct', or keep a time window with the partition_retention_condition "
                    + "property", ExprToSql.toSql(timeFunction.get())), timeFunction.get().getPos());
        }

        @Override
        public Void visitCreateMaterializedViewStatement(CreateMaterializedViewStatement statement,
                                                         ConnectContext context) {
            String catalog = statement.getCatalogName();
            String dbName = statement.getDbName();
            String tableName = statement.getTblName();

            /*
             * Materialized view name is a little bit different from a normal table
             * 1. Use default catalog if not specified, actually it only support default catalog until now
             */
            if (Strings.isNullOrEmpty(catalog)) {
                catalog = DEFAULT_INTERNAL_CATALOG_NAME;
            }
            if (Strings.isNullOrEmpty(dbName)) {
                if (Strings.isNullOrEmpty(context.getDatabase())) {
                    throw new SemanticException("No database selected. " +
                            "You could set the database name through `<database>.<table>` or `use <database>` statement");
                }
                dbName = context.getDatabase();
            }

            if (Strings.isNullOrEmpty(tableName)) {
                throw new SemanticException("Table name cannot be empty");
            }

            QualifiedName normalizedName = QualifiedName.of(Lists.newArrayList(catalog, dbName, tableName));
            TableRef tableRef = statement.getTableRef();
            tableRef = new TableRef(normalizedName, tableRef.getPartitionRef(), tableRef.getAlias(), tableRef.getPos());
            statement.setTableRef(tableRef);

            FeNameFormat.checkTableName(tableName);
            QueryStatement queryStatement = statement.getQueryStatement();
            // check query relation is select relation
            if (!(queryStatement.getQueryRelation() instanceof SelectRelation) &&
                    !(queryStatement.getQueryRelation() instanceof SetOperationRelation)) {
                throw new SemanticException("Materialized view query statement only supports a single query block or " +
                        "multiple query blocks in set operations",
                        queryStatement.getQueryRelation().getPos());
            }

            // analyze query statement, can check whether tables and columns exist in catalog
            Analyzer.analyze(queryStatement, context);
            AnalyzerUtils.checkNondeterministicFunction(queryStatement);

            AnalyzerUtils.findTabletClause(queryStatement).ifPresent(clause -> {
                throw new SemanticException("Do not support create materialized view with %s: refresh and query rewrite "
                        + "do not keep to the tablets it names. Filter the rows with a WHERE clause instead, in the query "
                        + "or in the view that has the clause", clause);
            });

            boolean hasTemporaryTable = AnalyzerUtils.hasTemporaryTables(queryStatement);
            if (hasTemporaryTable) {
                throw new SemanticException("Materialized view can't base on temporary table");
            }

            // convert queryStatement to sql and set
            statement.setInlineViewDef(AstToSQLBuilder.toSQL(queryStatement));
            statement.setSimpleViewDef(AstToSQLBuilder.buildSimple(queryStatement));
            Preconditions.checkArgument(statement.getOrigStmt() != null, "MV's original statement is null");
            String originalViewDef = statement.getOrigStmt().originStmt;
            Preconditions.checkArgument(originalViewDef != null,
                    "MV's original view definition is null");
            statement.setOriginalViewDefineSql(originalViewDef.substring(statement.getQueryStartIndex(),
                    statement.getQueryStopIndex()));

            MaterializedView.RefreshMode refreshMode = IVMAnalyzer.getRefreshMode(statement);
            if (refreshMode.isIncremental()) {
                rejectCurrentTimeFunction(statement);
            }
            if (refreshMode.isIncrementalOrAuto()) {
                IVMAnalyzer ivmAnalyzer = new IVMAnalyzer(context, statement, statement.getQueryStatement());
                Optional<IVMAnalyzer.IVMAnalyzeResult> ivmAnalyzeResult = ivmAnalyzer.rewrite(refreshMode);
                if (ivmAnalyzeResult.isPresent()) {
                    IVMAnalyzer.IVMAnalyzeResult result = ivmAnalyzeResult.get();
                    queryStatement = result.queryStatement();
                    // re-analyze again
                    Analyzer.analyze(queryStatement, context);
                    statement.setQueryStatement(queryStatement);
                    // All incremental MVs are PK tables; the row-id strategy decides how __ROW_ID__ is sourced.
                    statement.setKeysType(KeysType.PRIMARY_KEYS);
                    statement.setRowIdStrategy(result.rowIdStrategy());
                    statement.setCurrentRefreshMode(result.currentRefreshMode());
                } else {
                    // AUTO mode swallows the IVM SemanticException and falls back to PCT, but the trial may
                    // have prepended __ROW_ID__ to the query in place before bailing. Re-parse the pre-trial
                    // SQL so the PCT MV is built from the original query, not the half-rewritten one.
                    queryStatement = (QueryStatement) SqlParser.parse(statement.getInlineViewDef(),
                            context.getSessionVariable()).get(0);
                    Analyzer.analyze(queryStatement, context);
                    statement.setQueryStatement(queryStatement);
                    statement.setCurrentRefreshMode(MaterializedView.RefreshMode.PCT);
                }
            } else {
                statement.setCurrentRefreshMode(refreshMode);
            }

            // collect table from query statement
            if (!DEFAULT_INTERNAL_CATALOG_NAME.equalsIgnoreCase(catalog)) {
                throw new SemanticException("Materialized view can only be created in default_catalog. " +
                        "You could either create it with default_catalog.<database>.<mv>, or switch to " +
                        "default_catalog through `set catalog <default_catalog>` statement",
                        statement.getTableRef().getPos());
            }
            Database db = context.getGlobalStateMgr().getLocalMetastore().getDb(dbName);
            if (db == null) {
                String errMsg = String.format("Can not find database:%s in %s", dbName, catalog);
                throw new SemanticException(errMsg, statement.getTableRef().getPos());
            }
            boolean allowIcebergPartitionEvolution = CollectionUtils.isEmpty(statement.getPartitionByExprs());
            Map<TableName, Table> tableNameTableMap =
                    AnalyzerUtils.collectAllConnectorTableAndViewWithViewDefinition(queryStatement);
            Set<BaseTableInfo> baseTableInfos = getBaseTableInfos(tableNameTableMap);
            checkBaseTables(tableNameTableMap, allowIcebergPartitionEvolution);
            // now do not support empty base tables
            // will be relaxed after test
            if (baseTableInfos.isEmpty()) {
                throw new SemanticException("Can not find base table in query statement");
            }
            statement.setBaseTableInfos(Lists.newArrayList(baseTableInfos));

            // set the sort keys into createMaterializedViewStatement
            List<String> sortKeys = genMaterializedViewSortKeys(statement);
            statement.setSortKeys(sortKeys);

            // set the columns into createMaterializedViewStatement
            List<ColWithComment> colWithComments = statement.getColWithComments();
            MvKeyLayout keyLayout = resolveMvKeyLayout(statement, context);
            List<Pair<Column, Integer>> mvColumnPairs = genMaterializedViewColumns(statement.getKeysType(),
                    statement.getRowIdStrategy(), queryStatement, colWithComments, keyLayout);
            List<Column> mvColumns = mvColumnPairs.stream().map(pair -> pair.first).collect(Collectors.toList());
            statement.setMvColumnItems(mvColumns);

            List<Integer> queryOutputIndices = getQueryOutputIndices(mvColumnPairs);
            // to avoid disturbing original codes, only set query output indices when column orders have changed.
            if (IntStream.range(0, queryOutputIndices.size()).anyMatch(i -> i != queryOutputIndices.get(i))) {
                statement.setQueryOutputIndices(queryOutputIndices);
            }

            // set the Indexes into createMaterializedViewStatement
            List<Index> mvIndexes = genMaterializedViewIndexes(statement);
            statement.setMvIndexes(mvIndexes);

            Map<TableName, Table> aliasTableMap = getNormalizedBaseTables(queryStatement, context);
            Map<Column, Expr> columnExprMap = Maps.newHashMap();

            // columns' order may be changed for sort keys' reorder, need to
            // change `queryStatement.getQueryRelation`'s outputs at the same time.
            List<Expr> outputExpressions = queryStatement.getQueryRelation().getOutputExpression();
            for (Pair<Column, Integer> pair : mvColumnPairs) {
                if (pair.second == NO_QUERY_OUTPUT) {
                    continue;   // AUTO_INCREMENT column: storage fills it, no query expr
                }
                Preconditions.checkState(pair.second < outputExpressions.size());
                columnExprMap.put(pair.first, outputExpressions.get(pair.second));
            }
            // some check if partition exp exists
            if (CollectionUtils.isNotEmpty(statement.getPartitionByExprs())) {
                // check partition expression all in column list and
                // write the expr into partitionExpDesc if partition expression exists
                checkExpInColumn(statement);
                // replace partition by expr with resolved partition by expr; outputColumnPositions gets the positions
                // of the partition columns that are generated partition columns of the ref base table by definition
                Set<Integer> outputColumnPositions = Sets.newHashSet();
                Map<Integer, Expr> changedPartitionByExprs = getBaseTableExprToGeneratedColumnMap(context,
                        aliasTableMap, statement, columnExprMap, outputColumnPositions);
                // check partition expression is supported
                checkPartitionColumnExprs(statement, columnExprMap, changedPartitionByExprs, outputColumnPositions,
                        aliasTableMap, context);
                // check whether partition expression functions are allowed if it exists
                checkPartitionExpPatterns(statement);
                // check window function can be used in partitioned mv; must run before the table names in
                // partition exprs are replaced with the base table's, which may differ in case from the query's
                checkWindowFunctions(statement);
                // check partition column must be base table's partition column
                checkPartitionColumnWithBaseTable(statement, changedPartitionByExprs, aliasTableMap);
                // determine mv partition 's type: list or range
                checkMVPartitionInfoType(statement, aliasTableMap);
                // deduce generate partition infos for list partition expressions
                checkMVGeneratedPartitionColumns(statement, changedPartitionByExprs, aliasTableMap);
                // check list partition expr is valid
                checkMVListPartitionExpr(statement, aliasTableMap);
            }
            // check and analyze distribution
            checkDistribution(context, statement, aliasTableMap);

            planMVQuery(statement, queryStatement, context);
            return null;
        }

        /**
         * Retrieve all the tables from the input query statement and do normalization: if the query statement
         * contains views, retrieve the contained tables in the view recursively.
         *
         * @param queryStatement : the input statement which need retrieve
         * @param context        : the session connect context
         * @return : Retrieve all the tables from the input query statement and do normalization.
         */
        private Map<TableName, Table> getNormalizedBaseTables(QueryStatement queryStatement, ConnectContext context) {
            Map<TableName, Table> aliasTableMap = getAllBaseTables(queryStatement, context);
            // do normalization if catalog is null
            Map<TableName, Table> result = new CaseInsensitiveMap();
            for (Map.Entry<TableName, Table> entry : aliasTableMap.entrySet()) {
                entry.getKey().normalization(context);
                result.put(entry.getKey(), entry.getValue());
            }
            return result;
        }

        /**
         * Retrieve all the tables from the input query statement :
         * - if the query statement contains views, retrieve the contained tables in the view recursively.
         *
         * @param queryStatement : the input statement which need retrieve
         * @param context        : the session connect context
         * @return
         */
        private Map<TableName, Table> getAllBaseTables(QueryStatement queryStatement, ConnectContext context) {
            Map<TableName, Table> aliasTableMap = AnalyzerUtils.collectAllTableAndView(queryStatement);
            List<ViewRelation> viewRelations = AnalyzerUtils.collectViewRelations(queryStatement);
            if (viewRelations.isEmpty()) {
                return aliasTableMap;
            }

            for (ViewRelation viewRelation : viewRelations) {
                Map<TableName, Table> viewTableMap = getAllBaseTables(viewRelation.getQueryStatement(), context);
                aliasTableMap.putAll(viewTableMap);
            }
            return aliasTableMap;
        }

        // TODO(murphy) implement
        // Plan the query statement and store in memory
        private void planMVQuery(CreateMaterializedViewStatement createStmt, QueryStatement query, ConnectContext ctx) {
            if (!ctx.getSessionVariable().isEnableIncrementalRefreshMV()) {
                return;
            }

            if (!(createStmt.getRefreshSchemeDesc() instanceof IncrementalRefreshSchemeDesc)) {
                return;
            }

            try {
                ctx.getSessionVariable().setMVPlanner(true);

                QueryRelation queryRelation = query.getQueryRelation();
                ColumnRefFactory columnRefFactory = new ColumnRefFactory();
                LogicalPlan logicalPlan = new RelationTransformer(columnRefFactory, ctx).transform(queryRelation);
                Map<ColumnRefOperator, ScalarOperator> columnRefMap = new HashMap<>();
                List<ColumnRefOperator> outputColumns = new ArrayList<>();
                for (int colIdx = 0; colIdx < logicalPlan.getOutputColumn().size(); colIdx++) {
                    ColumnRefOperator ref = logicalPlan.getOutputColumn().get(colIdx);
                    outputColumns.add(ref);
                    columnRefMap.put(ref, ref);
                }

                // Build logical plan for view query
                OptExprBuilder optExprBuilder = logicalPlan.getRootBuilder();
                logicalPlan = new LogicalPlan(optExprBuilder, outputColumns, logicalPlan.getCorrelation());
                OptimizerContext optimizerContext = OptimizerFactory.initContext(ctx, columnRefFactory);
                Optimizer optimizer = OptimizerFactory.create(optimizerContext);
                PhysicalPropertySet requiredPropertySet = PhysicalPropertySet.EMPTY;
                OptExpression optimizedPlan = optimizer.optimize(
                        logicalPlan.getRoot(),
                        requiredPropertySet,
                        new ColumnRefSet(logicalPlan.getOutputColumn()));
                optimizedPlan.deriveMVProperty();

                // TODO: refine rules for mv plan
                // TODO: infer state
                // TODO: store the plan in create-mv statement and persist it at executor
                ExecPlan execPlan =
                        PlanFragmentBuilder.createPhysicalPlanForMV(ctx, createStmt, optimizedPlan, logicalPlan,
                                queryRelation, columnRefFactory);
            } catch (DdlException ex) {
                throw new RuntimeException(ex);
            } finally {
                ctx.getSessionVariable().setMVPlanner(false);
            }
        }

        /**
         * when the materialized view's sort keys are not set by hand, choose the sort keys by iterating the columns
         * and find the satisfied columns as sort keys.
         */
        List<String> chooseSortKeysByDefault(List<Column> mvColumns) {
            List<String> keyCols = Lists.newArrayList();
            int theBeginIndexOfValue = 0;
            int keySizeByte = 0;

            // skip the firth nth columns which can not be used for keys.
            for (; theBeginIndexOfValue < mvColumns.size(); theBeginIndexOfValue++) {
                Column column = mvColumns.get(theBeginIndexOfValue);
                if (column.getType().canBeMVKey()) {
                    break;
                }
            }
            if (theBeginIndexOfValue == mvColumns.size()) {
                throw new SemanticException("All columns of materialized view cannot be used for keys");
            }

            int skip = theBeginIndexOfValue;
            for (; theBeginIndexOfValue < mvColumns.size(); theBeginIndexOfValue++) {
                Column column = mvColumns.get(theBeginIndexOfValue);
                keySizeByte += column.getType().getIndexSize();
                if (keySizeByte > FeConstants.SHORTKEY_MAXSIZE_BYTES) {
                    if (column.getType().getPrimitiveType().isCharFamily()) {
                        keyCols.add(column.getName());
                        theBeginIndexOfValue++;
                    }
                    break;
                }

                if (!column.getType().canBeMVKey()) {
                    continue;
                }

                if (column.getType().getPrimitiveType() == PrimitiveType.VARCHAR) {
                    keyCols.add(column.getName());
                    theBeginIndexOfValue++;
                    break;
                }

                keyCols.add(column.getName());
            }
            if (theBeginIndexOfValue == skip) {
                throw new SemanticException("Data type of {}th column cannot be " +
                        mvColumns.get(theBeginIndexOfValue).getType(), theBeginIndexOfValue);
            }
            return keyCols;
        }

        /**
         * NOTE: order or column names of the defined query may be changed when generating.
         *
         * @return : Generate materialized view's columns and corresponding output expression index pair
         * from creating materialized view statement.
         */
        private List<Pair<Column, Integer>> genMaterializedViewColumns(KeysType keysType,
                                                                       RowIdStrategy rowIdStrategy,
                                                                       QueryStatement queryStatement,
                                                                       List<ColWithComment> colWithComments,
                                                                       MvKeyLayout keyLayout) {
            // note: PRIMARY_KEYS uses REPLACE aggregate type for now
            AggregateType aggregateType = keysType == KeysType.DUP_KEYS ?
                    AggregateType.NONE : AggregateType.REPLACE;
            List<String> columnNames = queryStatement.getQueryRelation()
                    .getRelationFields().getAllFields().stream()
                    .map(Field::getName).collect(Collectors.toList());
            Scope queryScope = queryStatement.getQueryRelation().getScope();
            List<Field> relationFields = queryScope.getRelationFields().getAllFields();
            if (colWithComments != null) {
                if (colWithComments.size() != relationFields.size()) {
                    ErrorReport.reportSemanticException(ErrorCode.ERR_VIEW_WRONG_LIST);
                }
                for (int i = 0; i < colWithComments.size(); ++i) {
                    String colName = colWithComments.get(i).getColName();
                    // An IVM MV's column list includes the internal columns this analyzer generated
                    // (__ROW_ID__, __AGG_STATE_*), whose names may hold characters a user-typed name
                    // may not -- e.g. __AGG_STATE_count(*). Exempt only a name identical to the one
                    // generated for that position, so a user-authored name is still checked.
                    if (rowIdStrategy != null && IvmOpUtils.isIvmInternalColumn(colName)
                            && colName.equals(columnNames.get(i))) {
                        continue;
                    }
                    // An existing mv's DDL lists the names it was created with, including generated ones such as
                    // count(*) that the shared-nothing column name format rejects.
                    if (!REANALYZING_EXISTING_MV.get()) {
                        FeNameFormat.checkColumnName(colName);
                    }
                }
            }
            List<Column> mvColumns = Lists.newArrayList();
            for (int i = 0; i < relationFields.size(); ++i) {
                Type type = AnalyzerUtils.transformTableColumnType(relationFields.get(i).getType(), false);
                String colName = columnNames.get(i);
                boolean colNullable = relationFields.get(i).isNullable();
                if (colWithComments != null) {
                    colName = colWithComments.get(i).getColName();
                }
                Column column = new Column(colName, type, colNullable);
                if (IvmOpUtils.COLUMN_ROW_ID.equalsIgnoreCase(colName)) {
                    column.setIsKey(true);
                    column.setIsAllowNull(false);
                    column.setIsHidden(true);
                }
                if (colName.startsWith(IvmOpUtils.COLUMN_AGG_STATE_PREFIX)) {
                    column.setIsHidden(true);
                }
                if (colWithComments != null) {
                    column.setComment(colWithComments.get(i).getComment());
                }
                // set default aggregate type, look comments in class Column
                if (!column.isKey()) {
                    column.setAggregationType(aggregateType, true);
                }
                mvColumns.add(column);
            }

            // Append the storage-filled __ROW_ID__. Final position is decided by the reorder step below.
            // QUERY_COMPUTED MVs already have __ROW_ID__ from the loop above (IVMAnalyzer adds it).
            if (rowIdStrategy == RowIdStrategy.AUTO_INCREMENT) {
                mvColumns.add(createAutoIncrementRowIdColumn());
            }

            // set duplicate key, when sort key is set, it is dup key col.
            List<String> sortKeyColumns = keyLayout.sortKeyColumns();
            if (CollectionUtils.isEmpty(sortKeyColumns)) {
                sortKeyColumns = chooseSortKeysByDefault(mvColumns);
            }

            if (sortKeyColumns.isEmpty()) {
                throw new SemanticException("Sort key of materialized view is empty");
            }

            if (sortKeyColumns.size() > mvColumns.size()) {
                throw new SemanticException("The number of sort key should be less than the number of columns.");
            }

            // pair.second is the column's query-output position; appended AUTO_INCREMENT columns
            // use NO_QUERY_OUTPUT since they don't come from the query.
            Map<String, Pair<Column, Integer>> columnMap = new HashMap<>();
            for (int i = 0; i < mvColumns.size(); i++) {
                Column col = mvColumns.get(i);
                int queryOutputIdx = col.isAutoIncrement() ? NO_QUERY_OUTPUT : i;
                if (columnMap.putIfAbsent(col.getName(), Pair.create(col, queryOutputIdx)) != null) {
                    throw new SemanticException("Duplicate column name '" + col.getName() + "'");
                }
            }

            // Key columns must lead the schema, so an independent sort key is validated but keeps its query
            // position; the index meta refers to those columns by position instead.
            List<String> keyColumns = keyLayout.isSortKeyIndependent()
                    ? keyLayout.keyColumns() : sortKeyColumns;
            if (keyLayout.isSortKeyIndependent()) {
                Set<String> seenSortKeys = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
                for (String columnName : sortKeyColumns) {
                    checkSortKeyColumn(columnMap, columnName);
                    if (!seenSortKeys.add(columnName)) {
                        throw new SemanticException("Duplicate sort key column " + columnName
                                + " is not allowed.");
                    }
                }
            }

            List<Pair<Column, Integer>> reorderedColumns = new ArrayList<>();
            Set<String> usedColumns = new LinkedHashSet<>();
            for (String columnName : keyColumns) {
                Pair<Column, Integer> columnPair = checkSortKeyColumn(columnMap, columnName);
                Column keyColumn = columnPair.first;
                keyColumn.setIsKey(true);
                keyColumn.setAggregationType(null, true);

                reorderedColumns.add(columnPair);
                usedColumns.add(columnName);
            }
            for (Column col : mvColumns) {
                String colName = col.getName();
                if (!usedColumns.contains(colName)) {
                    Preconditions.checkState(columnMap.containsKey(colName));
                    reorderedColumns.add(columnMap.get(colName));
                }
            }
            return reorderedColumns;
        }

        private static Pair<Column, Integer> checkSortKeyColumn(Map<String, Pair<Column, Integer>> columnMap,
                                                               String columnName) {
            Pair<Column, Integer> columnPair = columnMap.get(columnName);
            if (columnPair == null || columnPair.first == null) {
                throw new SemanticException("Sort key not exists: " + columnName);
            }
            Type keyColType = columnPair.first.getType();
            if (!keyColType.canBeMVKey()) {
                throw new SemanticException("Type %s cannot be sort key: %s", keyColType, columnName);
            }
            return columnPair;
        }

        private List<Index> genMaterializedViewIndexes(CreateMaterializedViewStatement statement) {
            List<IndexDef> indexDefs = statement.getIndexDefs();
            List<Index> indexes = new ArrayList<>();
            List<Column> columns = statement.getMvColumnItems();

            if (CollectionUtils.isNotEmpty(indexDefs)) {
                Multimap<String, Integer> indexMultiMap = ArrayListMultimap.create();
                Multimap<String, Integer> colMultiMap = ArrayListMultimap.create();

                for (IndexDef indexDef : indexDefs) {
                    IndexAnalyzer.analyze(indexDef);
                    List<ColumnId> columnIds = new ArrayList<>(indexDef.getColumns().size());
                    for (String indexColName : indexDef.getColumns()) {
                        boolean found = false;
                        for (Column column : columns) {
                            if (column.getName().equalsIgnoreCase(indexColName)) {
                                IndexAnalyzer.checkColumn(column, indexDef.getIndexType(), indexDef.getProperties(),
                                        statement.getKeysType());
                                found = true;
                                columnIds.add(column.getColumnId());
                                break;
                            }
                        }
                        if (!found) {
                            throw new SemanticException("BITMAP column does not exist in table. invalid column: " + indexColName,
                                    indexDef.getPos());
                        }
                    }
                    indexes.add(new Index(indexDef.getIndexName(), columnIds, indexDef.getIndexType(),
                            indexDef.getComment(), indexDef.getProperties()));
                    indexMultiMap.put(indexDef.getIndexName().toLowerCase(), 1);
                    colMultiMap.put(String.join(",", indexDef.getColumns()), 1);
                }
                for (String indexName : indexMultiMap.asMap().keySet()) {
                    if (indexMultiMap.get(indexName).size() > 1) {
                        throw new SemanticException("Duplicate index name '%s'", indexName);
                    }
                }
                for (String colName : colMultiMap.asMap().keySet()) {
                    if (colMultiMap.get(colName).size() > 1) {
                        throw new SemanticException("Duplicate column name '%s' in index", colName);
                    }
                }
            }
            return indexes;
        }

        /**
         * @param statement : creating materialized view statement
         * @return : Generate materialized view's `sortKeys` based on the `orderByElements`
         * from creating materialized view statement.
         */
        private List<String> genMaterializedViewSortKeys(CreateMaterializedViewStatement statement) {
            List<OrderByElement> orderByElements = statement.getOrderByElements();
            if (orderByElements == null) {
                return null;
            }
            List<String> sortKeys = new ArrayList<>();
            for (OrderByElement orderByElement : orderByElements) {
                Expr expr = orderByElement.getExpr();
                String column = expr instanceof SlotRef ? ((SlotRef) expr).getColumnName() : null;
                if (column == null) {
                    throw new SemanticException("Unknown column '%s' in order by clause",
                            ExprToSql.toSql(orderByElement.getExpr()));
                }
                sortKeys.add(column);
            }
            return sortKeys;
        }

        private void checkExpInColumn(CreateMaterializedViewStatement statement) {
            List<Expr> partitionByExprs = statement.getPartitionByExprs();
            if (CollectionUtils.isEmpty(partitionByExprs)) {
                return;
            }
            List<Column> columns = statement.getMvColumnItems();
            List<Column> mvPartitionColumns = new ArrayList<>();
            for (Expr partitionByExpr : partitionByExprs) {
                // check partition expression's slot ref in column list
                SlotRef slotRef = getSlotRef(partitionByExpr);
                if (slotRef.getTblNameWithoutAnalyzed() != null) {
                    throw new SemanticException("Materialized view partition exp: "
                            + ExprToSql.toSql(slotRef) + " must related to column", partitionByExpr.getPos());
                }
                Column mvPartitionColumn = getPartitionColumn(columns, slotRef);
                mvPartitionColumns.add(mvPartitionColumn);
            }
            statement.setPartitionColumns(mvPartitionColumns);
        }

        private boolean isValidPartitionExpr(Expr partitionExpr) {
            if (partitionExpr instanceof FunctionCallExpr) {
                FunctionCallExpr partitionColumnExpr = (FunctionCallExpr) partitionExpr;
                String fnName = partitionColumnExpr.getFunctionName();
                if (fnName.equalsIgnoreCase(FunctionSet.TIME_SLICE) || fnName.equalsIgnoreCase(FunctionSet.STR2DATE)) {
                    return partitionColumnExpr.getChild(0) instanceof SlotRef;
                }
            }
            return partitionExpr instanceof SlotRef;
        }

        private void checkPartitionColumnExprs(CreateMaterializedViewStatement statement,
                                               Map<Column, Expr> columnExprMap,
                                               Map<Integer, Expr> changedPartitionByExprs,
                                               Set<Integer> outputColumnPositions,
                                               Map<TableName, Table> aliasTableMap,
                                               ConnectContext connectContext) throws SemanticException {
            List<Expr> partitionByExprs = statement.getPartitionByExprs();
            if (CollectionUtils.isEmpty(partitionByExprs)) {
                return;
            }
            List<Column> partitionColumns = statement.getPartitionColumns();
            if (partitionByExprs.size() != partitionColumns.size()) {
                throw new SemanticException(String.format("Materialized view partition column size %s is not equal to partition" +
                        " expr size %s", partitionColumns.size(), partitionByExprs.size()));
            }

            // partition column expr from input query
            List<Expr> refTablePartitionExprs = new ArrayList<>();
            List<Expr> newPartitionByExprs = new ArrayList<>();
            for (int i = 0; i < partitionByExprs.size(); i++) {
                // mv's defined partition by expr
                Expr mvPartitionByExpr = partitionByExprs.get(i);
                // for generated column partition expression, use generated column instead
                if (changedPartitionByExprs.containsKey(i)) {
                    newPartitionByExprs.add(changedPartitionByExprs.get(i));
                } else {
                    newPartitionByExprs.add(mvPartitionByExpr);
                }
                Column partitionColumn = partitionColumns.get(i);
                // mv's resolved partition by expr which can be used to check
                Expr partitionColumnExpr = columnExprMap.get(partitionColumn);
                try {
                    partitionColumnExpr = resolvePartitionExpr(partitionColumnExpr, connectContext,
                            statement.getQueryStatement(), aliasTableMap);
                } catch (Exception e) {
                    LOG.warn("resolve partition column failed", e);
                    throw new SemanticException("Resolve partition column failed:" + e.getMessage(),
                            mvPartitionByExpr.getPos());
                }

                // set partition-ref into statement
                if (mvPartitionByExpr instanceof FunctionCallExpr) {
                    // e.g. partition by date_trunc('month', dt)
                    FunctionCallExpr functionCallExpr = (FunctionCallExpr) mvPartitionByExpr;
                    String functionName = functionCallExpr.getFunctionName();
                    if (!PartitionFunctionChecker.FN_NAME_TO_PATTERN.containsKey(functionName)) {
                        throw new SemanticException("Materialized view partition function " +
                                functionCallExpr.getFunctionName() +
                                " is not supported yet.", functionCallExpr.getPos());
                    }

                    if (!isValidPartitionExpr(partitionColumnExpr)) {
                        throw new SemanticException("Materialized view partition function " +
                                functionCallExpr.getFunctionName() +
                                " must related with column", functionCallExpr.getPos());
                    }
                    // copy function and set it into partitionRefTableExpr
                    Expr partitionRefTableExpr = functionCallExpr.clone();
                    List<Expr> children = partitionRefTableExpr.getChildren();
                    for (int k = 0; k < children.size(); k++) {
                        if (children.get(k) instanceof SlotRef) {
                            partitionRefTableExpr.setChild(k, partitionColumnExpr);
                        }
                    }
                    refTablePartitionExprs.add(partitionRefTableExpr);
                } else {
                    if (outputColumnPositions.contains(i)) {
                        // e.g. partition by dt_hour with date_trunc('hour', dt) AS dt_hour, where the ref base table is
                        // partitioned by date_trunc('hour', dt): the output column is that generated partition column by
                        // its definition, so refer to the generated column directly, one to one and without any
                        // transform. A partition column replaced by a generated column by its name, e.g. k of k + 1 AS k
                        // with a generated column AS (k), is checked by its definition below.
                        refTablePartitionExprs.add(changedPartitionByExprs.get(i).clone());
                    } else if (partitionColumnExpr instanceof FunctionCallExpr || partitionColumnExpr instanceof SlotRef) {
                        // e.g. partition by date_trunc('day',ss) or time_slice(dt, interval 1 day) or partition by ss
                        refTablePartitionExprs.add(partitionColumnExpr);
                    } else {
                        throw new SemanticException("Materialized view partition function must related with column",
                                mvPartitionByExpr.getPos());
                    }
                }
            }
            statement.setPartitionRefTableExpr(refTablePartitionExprs);
            statement.setPartitionByExprs(newPartitionByExprs);
        }

        private Expr getResolvedPartitionByExpr(Expr partitionColumnExpr,
                                                QueryStatement queryStatement) {
            Expr expr = MVPartitionSlotRefResolver.resolveExpr(partitionColumnExpr, queryStatement);
            if (expr == null) {
                throw new SemanticException("Cannot resolve materialized view's partition expression:%s",
                        ExprToSql.toSql(partitionColumnExpr));
            }
            return expr;
        }

        private Table getPartitionByExprRefBaseTable(ConnectContext connectContext,
                                                     Map<TableName, Table> aliasTableMap,
                                                     SlotRef slot) {
            TableName tableName = slot.getTblNameWithoutAnalyzed();
            tableName.normalization(connectContext);
            Table table = aliasTableMap.get(tableName);
            if (table == null) {
                String catalog = tableName.getCatalog() == null ?
                        DEFAULT_INTERNAL_CATALOG_NAME : tableName.getCatalog();
                table = connectContext.getGlobalStateMgr()
                        .getMetadataMgr().getTable(connectContext, catalog, tableName.getDb(), tableName.getTbl());
            }
            return table;
        }

        /**
         * Resolve the materialized view's partition expr's slot ref.
         *
         * @param partitionColumnExpr : the materialized view's partition expr
         * @param connectContext      : connect context of the current session.
         * @param queryStatement      : the sub query statment that contains the partition column slot ref
         * @return : return the resolved partition expr.
         */
        private Expr resolvePartitionExpr(Expr partitionColumnExpr,
                                          ConnectContext connectContext,
                                          QueryStatement queryStatement,
                                          Map<TableName, Table> aliasTableMap) {
            Expr expr = getResolvedPartitionByExpr(partitionColumnExpr, queryStatement);
            List<SlotRef> slotRefs = ExprUtils.collectAllSlotRefs(expr);
            if (slotRefs.size() != 1) {
                throw new SemanticException("Materialized view partition expression %s must ref to one column",
                        ExprToSql.toSql(partitionColumnExpr));
            }
            SlotRef slotRef = slotRefs.get(0);
            Table table = getPartitionByExprRefBaseTable(connectContext, aliasTableMap, slotRef);
            if (table == null) {
                throw new SemanticException("Materialized view partition expression %s could only ref to base table",
                        ExprToSql.toSql(slotRef));
            }
            // TableName's catalog may be null, so normalization it
            slotRef.getTblNameWithoutAnalyzed().normalization(connectContext);
            slotRef.setType(table.getColumn(slotRef.getColumnName()).getType());
            return expr;
        }

        private void checkPartitionExpPatterns(CreateMaterializedViewStatement statement) {
            List<Expr> exprs = statement.getPartitionRefTableExpr();
            for (Expr expr : exprs) {
                if (expr instanceof FunctionCallExpr) {
                    FunctionCallExpr functionCallExpr = ((FunctionCallExpr) expr);
                    String functionName = functionCallExpr.getFunctionName();
                    PartitionFunctionChecker.CheckPartitionFunction checkPartitionFunction =
                            PartitionFunctionChecker.FN_NAME_TO_PATTERN.get(functionName);
                    if (checkPartitionFunction == null) {
                        throw new SemanticException("Materialized view partition function " +
                                functionName + " is not support: " + ExprToSql.toSqlWithoutTbl(expr), functionCallExpr.getPos());
                    }
                    if (!checkPartitionFunction.check(functionCallExpr)) {
                        throw new SemanticException("Materialized view partition function " +
                                functionName + " check failed: " + ExprToSql.toSqlWithoutTbl(expr), functionCallExpr.getPos());
                    }
                }
            }
        }

        /**
         * If the ref base table is partitioned by generated columns, e.g. PARTITION BY (id, date_trunc('hour', dt)),
         * returns the mv's partition exprs that refer to one of its generated partition columns, by their position:
         * - a partition function written over the base table's columns, e.g. date_trunc('hour', dt), is replaced
         *   by the generated column it is;
         * - an output column of the mv whose definition is the expression of a generated partition column, e.g.
         *   dt_hour of date_trunc('hour', dt) AS dt_hour, refers to that generated column one to one where the query
         *   allows it (see getOutputColumnMappings); its position is added to {@code outputColumnPositions}.
         * Any other partition expr is checked as before.
         */
        private Map<Integer, Expr> getBaseTableExprToGeneratedColumnMap(ConnectContext session,
                                                                        Map<TableName, Table> tableNameTableMap,
                                                                        CreateMaterializedViewStatement statement,
                                                                        Map<Column, Expr> columnExprMap,
                                                                        Set<Integer> outputColumnPositions) {
            Map<Integer, Expr> changedPartitionByExprs = new HashMap<>();
            List<Expr> partitionByExprs = statement.getPartitionByExprs();
            QueryStatement queryStatement = statement.getQueryStatement();
            if (CollectionUtils.isEmpty(partitionByExprs)) {
                return changedPartitionByExprs;
            }
            Expr partitionByExpr = partitionByExprs.get(0);
            Expr resolvedPartitionByExpr = getResolvedPartitionByExpr(partitionByExpr, queryStatement);
            List<SlotRef> slotRefs = ExprUtils.collectAllSlotRefs(resolvedPartitionByExpr);
            if (slotRefs.size() != 1) {
                throw new SemanticException("Materialized view partition expression %s must ref to one column",
                        ExprToSql.toSql(partitionByExpr));
            }
            SlotRef slotRef = slotRefs.get(0);
            Table table = getPartitionByExprRefBaseTable(session, tableNameTableMap, slotRef);
            if (table == null) {
                throw new SemanticException("Materialized view partition expression %s could only ref to base table",
                        ExprToSql.toSql(slotRef));
            }
            if (!table.isNativeTableOrMaterializedView()) {
                return changedPartitionByExprs;
            }
            // if expr is generated column expression, replace with generated column
            OlapTable refBaseTable = (OlapTable) table;
            if (!refBaseTable.getPartitionInfo().isListPartition() || !refBaseTable.hasGeneratedColumn()) {
                return changedPartitionByExprs;
            }
            TableName tableName = slotRef.getTblNameWithoutAnalyzed();
            Scope scope = new Scope(RelationId.anonymous(), new RelationFields(
                    refBaseTable.getBaseSchema().stream()
                            .map(col -> new Field(col.getName(), col.getType(), tableName, null))
                            .collect(Collectors.toList())));
            Map<Expr, Expr> generatedExprToColumnRef = new HashMap<>();
            for (Column column : refBaseTable.getBaseSchema()) {
                Expr generatedColumnExpression = column.getGeneratedColumnExpr(refBaseTable.getIdToColumn());
                if (generatedColumnExpression != null) {
                    SlotRef gcSlotRef = new SlotRef(null, column.getName());
                    ExpressionAnalyzer.analyzeExpression(generatedColumnExpression, new AnalyzeState(),
                            scope, session);
                    ExpressionAnalyzer.analyzeExpression(slotRef, new AnalyzeState(), scope, session);
                    generatedExprToColumnRef.put(generatedColumnExpression, gcSlotRef);
                }
            }
            // output columns of the mv that are generated partition columns by their definitions, by position
            Map<Integer, SlotRef> outputColumnMappings = getOutputColumnMappings(session, scope, tableNameTableMap,
                    statement, refBaseTable, columnExprMap);
            // the partition columns of the base table that the other partition exprs refer to
            Set<String> referredColumns = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
            boolean refersToOneColumnTwice = false;
            for (int i = 0; i < partitionByExprs.size(); i++) {
                if (!outputColumnMappings.containsKey(i)) {
                    refersToOneColumnTwice |= !substituteByGeneratedColumn(session, scope, partitionByExprs, i,
                            generatedExprToColumnRef, changedPartitionByExprs, referredColumns);
                }
            }
            // Two partition columns of one partition column of the base table get one partition value for two positions,
            // e.g. dt and date_trunc('hour', created_at) both of the generated column dt AS date_trunc('hour', created_at),
            // or two output columns of one definition. The output columns are mapped all or none: one of them left to
            // the substitution by name could be bound to another column of its name, e.g. b to a generated column AS (b).
            for (SlotRef generatedColumn : outputColumnMappings.values()) {
                refersToOneColumnTwice |= !referredColumns.add(generatedColumn.getColumnName());
            }
            for (Map.Entry<Integer, SlotRef> mapping : outputColumnMappings.entrySet()) {
                if (!refersToOneColumnTwice) {
                    changedPartitionByExprs.put(mapping.getKey(), mapping.getValue());
                    outputColumnPositions.add(mapping.getKey());
                } else {
                    substituteByGeneratedColumn(session, scope, partitionByExprs, mapping.getKey(),
                            generatedExprToColumnRef, changedPartitionByExprs, referredColumns);
                }
            }
            return changedPartitionByExprs;
        }

        /**
         * Replaces the ith partition expr by the generated column whose expression it is, if any, and records the
         * partition column of the base table that it refers to. Returns false if another partition expr has referred
         * to that column already.
         */
        private boolean substituteByGeneratedColumn(ConnectContext session,
                                                    Scope scope,
                                                    List<Expr> partitionByExprs,
                                                    int i,
                                                    Map<Expr, Expr> generatedExprToColumnRef,
                                                    Map<Integer, Expr> changedPartitionByExprs,
                                                    Set<String> referredColumns) {
            Expr expr = partitionByExprs.get(i);
            Expr newExpr;
            try {
                newExpr = substituteExprByGeneratedColumn(session, scope, expr, generatedExprToColumnRef);
            } catch (Exception e) {
                throw new SemanticException("Please check the partition expression %s, " +
                        "it should refer base table's partition column directly", ExprToSql.toSql(expr));
            }
            // record the ith partition expr and its resolved expr
            if (!expr.equals(newExpr)) {
                changedPartitionByExprs.put(i, newExpr);
            }
            return !(newExpr instanceof SlotRef) || referredColumns.add(((SlotRef) newExpr).getColumnName());
        }

        /**
         * Returns, by position, the generated partition columns of the ref base table that partition columns of the mv
         * are by their definitions. An output column, which may be an alias, is judged by its definition rather than by
         * its name, which need not be a column of the base table. Such an mv is refreshed partition by partition from
         * the ref base table, and the creation of the mv resolves its partition columns again by their names through
         * the query, so there are none unless:
         * - the query is one SELECT that reads the ref base table alone (see getRefBaseTableRelation);
         * - a column list, if any, keeps the query's names of the partition columns;
         * - the column of every other partition expr, a partition function such as date_trunc('day', dt) included,
         *   refers directly to the base column of its name, which is what the creation resolves it to; e.g. dt of
         *   created_at AS dt would be resolved to the base column dt. A column of a star counts as well (see
         *   refersToBaseColumnOfItsName).
         * A generated column that an output of the query is named like is not mapped either: the creation would
         * resolve it to that output. With no mapping, all partition columns are left to the existing checks.
         * The existing checks also require each partition expr to refer to one column, the first one to find the ref
         * base table and each one again in checkPartitionColumnExprs. So only a definition over one column of the
         * base table, e.g. date_trunc('hour', created_at) or mod(project_id, 16), gets an mv created; one over two
         * columns such as mod(k, divisor) is rejected even where it is a generated partition column.
         */
        private Map<Integer, SlotRef> getOutputColumnMappings(ConnectContext session,
                                                              Scope scope,
                                                              Map<TableName, Table> tableNameTableMap,
                                                              CreateMaterializedViewStatement statement,
                                                              OlapTable refBaseTable,
                                                              Map<Column, Expr> columnExprMap) {
            QueryStatement queryStatement = statement.getQueryStatement();
            TableRelation tableRelation = getRefBaseTableRelation(queryStatement, refBaseTable);
            if (tableRelation == null) {
                return Map.of();
            }
            List<Column> partitionColumns = statement.getPartitionColumns();
            List<String> outputNames = queryStatement.getQueryRelation().getColumnOutputNames();
            boolean hasColumnList = CollectionUtils.isNotEmpty(statement.getColWithComments());
            List<Expr> partitionByExprs = statement.getPartitionByExprs();
            Map<Integer, SlotRef> mappings = new TreeMap<>();
            for (int i = 0; i < partitionByExprs.size(); i++) {
                Column mvColumn = partitionColumns.get(i);
                Expr outputExpr = columnExprMap.get(mvColumn);
                if (hasColumnList && !keepsQueryOutputName(queryStatement, mvColumn, outputExpr)) {
                    return Map.of();
                }
                SlotRef generatedColumn = partitionByExprs.get(i) instanceof SlotRef
                        ? getGeneratedPartitionColumnOfOutput(session, scope, tableNameTableMap, refBaseTable, outputExpr,
                                tableRelation)
                        : null;
                if (generatedColumn != null
                        && outputNames.stream().noneMatch(generatedColumn.getColumnName()::equalsIgnoreCase)) {
                    mappings.put(i, generatedColumn);
                } else if (!refersToBaseColumnOfItsName(queryStatement, mvColumn, outputExpr)) {
                    return Map.of();
                }
            }
            return mappings;
        }

        /**
         * Whether an output of the query refers directly to the base column named like the mv column. A column that a
         * star expands to is a FieldReference to its position among the fields of the FROM relation, which the existing
         * checks of the partition columns resolve through the query, by that position among the outputs: another output
         * where the star follows others. It is resolved the same way here, so that it counts only where they take it
         * for the base column of its name too.
         */
        private static boolean refersToBaseColumnOfItsName(QueryStatement queryStatement, Column mvColumn,
                                                           Expr outputExpr) {
            Expr column = outputExpr;
            if (outputExpr instanceof FieldReference) {
                try {
                    column = MVPartitionSlotRefResolver.resolveExpr(outputExpr, queryStatement);
                } catch (Exception e) {
                    LOG.debug("Cannot resolve materialized view column {} to its base table", mvColumn.getName(), e);
                    return false;
                }
            }
            return column instanceof SlotRef && ((SlotRef) column).getColumnName().equalsIgnoreCase(mvColumn.getName());
        }

        private Expr substituteExprByGeneratedColumn(ConnectContext session,
                                                     Scope scope,
                                                     Expr expr,
                                                     Map<Expr, Expr> generatedExprToColumnRef) {
            ExpressionAnalyzer.analyzeExpression(expr, new AnalyzeState(), scope, session);
            return adjustWhereExprIfNeeded(generatedExprToColumnRef, expr, scope, session);
        }

        /**
         * Returns the generated partition column of {@code refBaseTable} whose expression is the definition of an
         * output column of the mv over the base table's columns, analyzed in {@code scope}, or null if there is none.
         */
        private SlotRef getGeneratedPartitionColumnOfOutput(ConnectContext session,
                                                            Scope scope,
                                                            Map<TableName, Table> tableNameTableMap,
                                                            OlapTable refBaseTable,
                                                            Expr outputExpr,
                                                            TableRelation tableRelation) {
            if (outputExpr == null) {
                return null;
            }
            Expr definition;
            try {
                // An output expression refers to the columns of its FROM relation; resolving it from the select
                // list would take a column named like an output alias for that alias.
                definition = MVPartitionSlotRefResolver.resolveExpr(outputExpr, tableRelation);
            } catch (Exception e) {
                LOG.debug("Cannot resolve materialized view output {} to its base tables",
                        ExprToSql.toSql(outputExpr), e);
                return null;
            }
            // a generated partition column is a function of the base table's columns
            if (!(definition instanceof FunctionCallExpr)) {
                return null;
            }
            List<SlotRef> slotRefs = ExprUtils.collectAllSlotRefs(definition);
            if (slotRefs.isEmpty()) {
                return null;
            }
            for (SlotRef slotRef : slotRefs) {
                if (slotRef.getTblNameWithoutAnalyzed() == null) {
                    return null;
                }
                Table table = getPartitionByExprRefBaseTable(session, tableNameTableMap, slotRef);
                if (table == null || table.getId() != refBaseTable.getId()) {
                    return null;
                }
                // the resolved expression is a copy: resolve its columns by name in the ref base table's scope
                slotRef.setTblName(null);
            }
            try {
                ExpressionAnalyzer.analyzeExpression(definition, new AnalyzeState(), scope, session);
                // The load that computes the generated column and the refresh that computes the output must get the
                // same value, so the value may depend on nothing but the row.
                if (!isSessionIndependent(definition)) {
                    return null;
                }
                for (Column column : refBaseTable.getPartitionColumns()) {
                    Expr generatedColumnExpr = column.getGeneratedColumnExpr(refBaseTable.getIdToColumn());
                    if (generatedColumnExpr == null) {
                        continue;
                    }
                    ExpressionAnalyzer.analyzeExpression(generatedColumnExpr, new AnalyzeState(), scope, session);
                    if (!generatedColumnExpr.equals(definition) || !hasSameLiterals(generatedColumnExpr, definition)) {
                        continue;
                    }
                    SlotRef generatedColumn = new SlotRef(null, column.getName());
                    ExpressionAnalyzer.analyzeExpression(generatedColumn, new AnalyzeState(), scope, session);
                    return generatedColumn;
                }
            } catch (Exception e) {
                LOG.debug("Cannot match materialized view output {} with the generated partition columns of {}",
                        ExprToSql.toSql(outputExpr), refBaseTable.getName(), e);
            }
            return null;
        }

        /**
         * Whether the mv column of an output keeps the query's name of that output, which no other output has.
         */
        private static boolean keepsQueryOutputName(QueryStatement queryStatement, Column mvColumn, Expr outputExpr) {
            QueryRelation queryRelation = queryStatement.getQueryRelation();
            List<Expr> outputExprs = queryRelation.getOutputExpression();
            List<String> outputNames = queryRelation.getColumnOutputNames();
            for (int i = 0; i < outputExprs.size() && i < outputNames.size(); i++) {
                if (outputExprs.get(i) == outputExpr) {
                    String name = outputNames.get(i);
                    return name.equalsIgnoreCase(mvColumn.getName())
                            && outputNames.stream().filter(name::equalsIgnoreCase).count() == 1;
                }
            }
            return false;
        }

        /**
         * Returns the FROM relation of the query if the query is one SELECT that reads the ref base table alone, with
         * no CTE, subquery, window function, grouping sets or LIMIT, where the rows that the mv gets from one partition
         * of the ref base table depend on no rows of the others; returns null for any other query. The table may name
         * no partitions, tablets or replicas either: the refresh by partition replaces them with its own partitions.
         */
        private static TableRelation getRefBaseTableRelation(QueryStatement queryStatement, OlapTable refBaseTable) {
            if (!(queryStatement.getQueryRelation() instanceof SelectRelation)) {
                return null;
            }
            SelectRelation selectRelation = (SelectRelation) queryStatement.getQueryRelation();
            if (!(selectRelation.getRelation() instanceof TableRelation)) {
                return null;
            }
            TableRelation tableRelation = (TableRelation) selectRelation.getRelation();
            Table table = tableRelation.getTable();
            if (table == null || table.getId() != refBaseTable.getId() || tableRelation.hasTableHints()
                    || selectRelation.hasWithClause() || selectRelation.hasAnalyticInfo() || selectRelation.hasLimit()
                    || CollectionUtils.isNotEmpty(selectRelation.getGroupingSetsList())) {
                return null;
            }
            boolean[] hasSubquery = {false};
            try {
                new AstTraverser<Void, Void>() {
                    @Override
                    public Void visitSubqueryExpr(Subquery node, Void context) {
                        hasSubquery[0] = true;
                        return null;
                    }
                }.visit(queryStatement, null);
            } catch (Exception e) {
                LOG.debug("Cannot check the query of the materialized view for subqueries", e);
                return null;
            }
            return hasSubquery[0] ? null : tableRelation;
        }

        /**
         * Whether the literals of two equal expressions are of one class and one value. Expr.equals compares an
         * IntLiteral with a LargeIntLiteral by the long value of the latter, which drops its high bits: it takes
         * mod(k, 18446744073709551632) for mod(k, 16).
         */
        private static boolean hasSameLiterals(Expr expr, Expr other) {
            if (expr instanceof LiteralExpr || other instanceof LiteralExpr) {
                return expr.getClass() == other.getClass()
                        && Objects.equals(((LiteralExpr) expr).getStringValue(), ((LiteralExpr) other).getStringValue());
            }
            if (expr.getChildren().size() != other.getChildren().size()) {
                return false;
            }
            for (int i = 0; i < expr.getChildren().size(); i++) {
                if (!hasSameLiterals(expr.getChild(i), other.getChild(i))) {
                    return false;
                }
            }
            return true;
        }

        /**
         * Whether the analyzed {@code expr} is made of columns, literals and calls of the built-in date_trunc and mod
         * only, whose values depend on nothing but the row. Other expressions may depend on the session or on the time
         * of the execution: from_unixtime on the time zone of the session, a CAST of a TIME to DATETIME on the current
         * date, and a user-defined function, which a call named date_trunc binds to when no built-in one takes its
         * arguments, on whatever its body does.
         */
        private static boolean isSessionIndependent(Expr expr) {
            if (expr instanceof FunctionCallExpr) {
                String functionName = ((FunctionCallExpr) expr).getFunctionName();
                Function function = ((FunctionCallExpr) expr).getFn();
                // a user-defined function is named with its database, a built-in one without
                if (function == null || function instanceof SqlFunction || function.getFunctionName().getDb() != null
                        || (!FunctionSet.DATE_TRUNC.equalsIgnoreCase(functionName)
                                && !FunctionSet.MOD.equalsIgnoreCase(functionName))) {
                    return false;
                }
            } else if (!(expr instanceof SlotRef) && !(expr instanceof LiteralExpr)) {
                return false;
            }
            return expr.getChildren().stream().allMatch(MaterializedViewAnalyzerVisitor::isSessionIndependent);
        }

        private void checkPartitionColumnWithBaseTable(CreateMaterializedViewStatement statement,
                                                       Map<Integer, Expr> changedPartitionByExprs,
                                                       Map<TableName, Table> tableNameTableMap) {
            List<Expr> partitionRefTableExprs = statement.getPartitionRefTableExpr();
            for (int i = 0; i < partitionRefTableExprs.size(); i++) {
                Expr expr = partitionRefTableExprs.get(i);
                SlotRef slotRef = getSlotRef(expr);
                TableName tableName = slotRef.getTblNameWithoutAnalyzed();
                Table table = tableNameTableMap.get(tableName);
                if (table == null) {
                    throw new SemanticException("Materialized view partition expression %s could only ref to base table",
                            ExprToSql.toSql(slotRef));
                }
                if (!FeConstants.isReplayFromQueryDump && isExternalTableFromResource(table)) {
                    throw new SemanticException("Materialized view partition expression %s could not ref to external table",
                            ExprToSql.toSql(slotRef));
                }
                if (table.isNativeTableOrMaterializedView()) {
                    OlapTable olapTable = (OlapTable) table;
                    if (changedPartitionByExprs.containsKey(i)) {
                        // if generated column has changed partition by expr, use the new partition by expr
                        Expr newPartitionByExpr = changedPartitionByExprs.get(i);
                        if (!(newPartitionByExpr instanceof SlotRef)) {
                            throw new SemanticException("Materialized view partition expression %s could only ref base table's " +
                                    "partition expression without any change", ExprToSql.toSql(slotRef));
                        }
                        slotRef = (SlotRef) newPartitionByExpr;
                    }
                    checkPartitionColumnWithBaseOlapTable(slotRef, olapTable);
                } else if (table.isHiveTable() || table.isHudiTable() || table.isOdpsTable()) {
                    checkPartitionColumnWithBaseHMSTable(slotRef, table);
                } else if (table.isIcebergTable()) {
                    checkPartitionColumnWithBaseIcebergTable(statement, expr, slotRef, (IcebergTable) table);
                } else if (table.isJDBCTable()) {
                    checkPartitionColumnWithBaseJDBCTable(slotRef, (JDBCTable) table);
                } else if (table.isPaimonTable()) {
                    checkPartitionColumnWithBasePaimonTable(slotRef, (PaimonTable) table);
                } else {
                    throw new SemanticException("Materialized view with partition does not support base table type : %s",
                            table.getType());
                }
                replaceTableAlias(slotRef, statement, tableNameTableMap);
            }
        }

        private void checkMVPartitionInfoType(CreateMaterializedViewStatement statement,
                                              Map<TableName, Table> tableNameTableMap) {
            List<Expr> mvPartitionByExprs = statement.getPartitionByExprs();
            if (CollectionUtils.isEmpty(mvPartitionByExprs)) {
                statement.setPartitionType(PartitionType.UNPARTITIONED);
                return;
            }
            List<Expr> partitionRefTableExprs = statement.getPartitionRefTableExpr();
            if (CollectionUtils.isEmpty(partitionRefTableExprs)) {
                statement.setPartitionType(PartitionType.UNPARTITIONED);
                return;
            }
            if (partitionRefTableExprs.size() > 1) {
                // check partition column must be base table's partition column
                for (Expr partitionRefTableExpr : partitionRefTableExprs) {
                    SlotRef slotRef = getSlotRef(partitionRefTableExpr);
                    Table refBaseTable = tableNameTableMap.get(slotRef.getTblNameWithoutAnalyzed());
                    if (refBaseTable == null) {
                        throw new SemanticException("Materialized view partition expression %s could only ref to base table",
                                ExprToSql.toSql(slotRef));
                    }
                }
                statement.setPartitionType(PartitionType.LIST);
                return;
            }

            Preconditions.checkArgument(partitionRefTableExprs.size() == 1);
            Expr partitionRefTableExpr = partitionRefTableExprs.get(0);
            SlotRef slotRef = getSlotRef(partitionRefTableExpr);
            Table refBaseTable = tableNameTableMap.get(slotRef.getTblNameWithoutAnalyzed());
            if (refBaseTable == null) {
                LOG.warn("Materialized view partition expression %s could only ref to base table",
                        ExprToSql.toSql(slotRef));
                statement.setPartitionType(PartitionType.UNPARTITIONED);
                return;
            }
            if (refBaseTable.isNativeTableOrMaterializedView()) {
                // To olap table, determine mv's partition by its ref base table's partition type.
                OlapTable refOlapTable = (OlapTable) refBaseTable;
                PartitionInfo refPartitionInfo = refOlapTable.getPartitionInfo();
                if (refPartitionInfo.isRangePartition() &&
                        mvPartitionByExprs.stream().anyMatch(t -> t.getType().isStringType())) {
                    // if mv's partition column is string type and ref base table is range partitioned, please use str2date.
                    throw new SemanticException(String.format("Materialized view is partitioned by string type " +
                            "column %s but ref base table %s is range partitioned, please use str2date " +
                            "partition expression", slotRef.getColumnName(), refOlapTable.getName()));
                }
                if (refPartitionInfo.isRangePartition()) {
                    statement.setPartitionType(PartitionType.RANGE);
                    checkRangePartitionColumnLimit(mvPartitionByExprs);
                } else if (refPartitionInfo.isListPartition()) {
                    statement.setPartitionType(PartitionType.LIST);
                }
            } else {
                List<Column> refPartitionCols = refBaseTable.getPartitionColumns();
                Optional<Column> refPartitionColOpt = refPartitionCols.stream()
                        .filter(col -> col.getName().equalsIgnoreCase(slotRef.getColumnName()))
                        .findFirst();
                if (refPartitionColOpt.isEmpty()) {
                    throw new SemanticException("Materialized view partition column in partition exp " +
                            "must be base table partition column", partitionRefTableExpr.getPos());
                }
                Column refPartitionCol = refPartitionColOpt.get();
                Type partitionExprType = refPartitionCol.getType();
                // To olap table, determine mv's partition by its ref base table's partition column type:
                // - if the partition column is string type && no use `str2date`, use list partition.
                // - otherwise use range partition as before.
                // To be compatible with old implementations, if the partition column is not a string type,
                // still use range partition.
                // NOTE: If enable_mv_list_partition_for_external_table is true, create list partition mv
                // for all external tables. Otherwise, use original range partition instead.
                if (Config.enable_mv_list_partition_for_external_table) {
                    statement.setPartitionType(PartitionType.LIST);
                } else {
                    if (shouldMVPartitionByListType(statement, mvPartitionByExprs,
                            partitionRefTableExpr, refPartitionCol)) {
                        statement.setPartitionType(PartitionType.LIST);
                    } else {
                        statement.setPartitionType(PartitionType.RANGE);
                        checkRangePartitionColumnLimit(mvPartitionByExprs);
                    }
                }
            }
        }

        private boolean shouldMVPartitionByListType(CreateMaterializedViewStatement statement,
                                                    List<Expr> mvPartitionByExprs,
                                                    Expr partitionRefTableExpr,
                                                    Column refPartitionCol) {
            // for iceberg table with transform, use list partition since it needs to handle the transform with timezone
            // original range partition mv cannot handle it correctly.
            if (statement.isRefBaseTablePartitionWithTransform()) {
                return true;
            }
            final Type partitionExprType = refPartitionCol.getType();
            if (partitionExprType.isStringType() &&
                    mvPartitionByExprs.stream().allMatch(t -> t instanceof SlotRef) &&
                    !(partitionRefTableExpr instanceof FunctionCallExpr)) {
                return true;
            }
            return false;
        }

        /**
         * List partitioned mv can only support 1:1 mapping with ref base table's partition column which means
         * mv's partition expression must exactly be the same with ref base table's partition expression,
         */
        private void checkMVListPartitionExpr(CreateMaterializedViewStatement statement,
                                              Map<TableName, Table> tableNameTableMap) {
            if (statement.getPartitionType() != PartitionType.LIST) {
                return;
            }
            // refPartitionByExprs means mv's specific partition column expr of ref base table's partition column
            List<Expr> refPartitionByExprs = statement.getPartitionRefTableExpr();
            Map<Integer, Column> generatedColsMap = statement.getGeneratedPartitionCols();
            for (int i = 0; i < refPartitionByExprs.size(); i++) {
                // if ref base table & mv's partition expression is the same, mv's partition expression will be a
                // generated column, so skip it.
                if (generatedColsMap.containsKey(i)) {
                    continue;
                }
                Expr mvPartitionByExpr = refPartitionByExprs.get(i);
                SlotRef slotRef = getSlotRef(mvPartitionByExpr);
                Table refBaseTable = tableNameTableMap.get(slotRef.getTblNameWithoutAnalyzed());
                if (refBaseTable == null) {
                    LOG.warn("Materialized view partition expression %s could only ref to base table",
                            ExprToSql.toSql(slotRef));
                    continue;
                }
                if (refBaseTable.isNativeTableOrMaterializedView()) {
                    if (!(mvPartitionByExpr instanceof SlotRef)) {
                        throw new SemanticException("List materialized view's partition expression can only " +
                                "refer ref-base-table's partition expression without transforms but contains: %s",
                                ExprToSql.toSql(mvPartitionByExpr));
                    }
                    OlapTable olapTable = (OlapTable) refBaseTable;
                    PartitionInfo refPartitionInfo = olapTable.getPartitionInfo();
                    if (!refPartitionInfo.isListPartition()) {
                        throw new SemanticException("List Materialized view's ref olap table " +
                                "must be list partitioned", refPartitionByExprs.get(i).getPos());
                    }
                    List<Column> refPartitionCols = refBaseTable.getPartitionColumns();
                    Optional<Column> refPartitionColOpt = refPartitionCols.stream()
                            .filter(col -> col.getName().equals(slotRef.getColumnName()))
                            .findFirst();
                    if (refPartitionColOpt.isEmpty()) {
                        throw new SemanticException("Materialized view partition column in partition exp " +
                                "must be base table partition column", mvPartitionByExpr.getPos());
                    }
                } else if (refBaseTable.isIcebergTable()) {
                    // mv based iceberg table's partition expression can be function call and will be checked in
                    // #checkPartitionColumnWithBaseIcebergTable.
                }
            }
        }

        private void checkMVGeneratedPartitionColumns(CreateMaterializedViewStatement statement,
                                                      Map<Integer, Expr> changedPartitionByExprs,
                                                      Map<TableName, Table> tableNameTableMap) {
            PartitionType partitionType = statement.getPartitionType();
            if (partitionType != PartitionType.LIST) {
                return;
            }
            // For list partition, deduce generated partition columns if its partition expression is a function call.
            int placeholder = 0;
            Map<Integer, Column> generatedPartitionColumns = statement.getGeneratedPartitionCols();
            TableName mvTableName = com.starrocks.catalog.TableName.fromTableRef(statement.getTableRef());
            List<Column> mvColumns = statement.getMvColumnItems();
            List<Expr> partitionRefTableExprs = statement.getPartitionRefTableExpr();
            Map<Expr, Expr> partitionByExprToAdjustExprMap = statement.getPartitionByExprToAdjustExprMap();
            for (int i = 0; i < partitionRefTableExprs.size(); i++) {
                Expr expr = partitionRefTableExprs.get(i);
                if (!(expr instanceof FunctionCallExpr)) {
                    continue;
                }
                FunctionCallExpr partitionByExpr = (FunctionCallExpr) expr;
                FunctionCallExpr cloned = (FunctionCallExpr) partitionByExpr.clone();
                Expr adjustedPartitionByExpr = getMVAdjustedPartitionByExpr(i, cloned, mvColumns,
                        mvTableName, tableNameTableMap, changedPartitionByExprs, partitionByExprToAdjustExprMap);
                // if partition by expr is not changed, skip
                if (adjustedPartitionByExpr == null || adjustedPartitionByExpr.equals(expr)) {
                    continue;
                }
                Column generatedCol = getGeneratedPartitionColumn(statement, adjustedPartitionByExpr, placeholder);
                if (generatedCol == null) {
                    throw new SemanticException("Create generated partition expression column failed:",
                            ExprToSql.toSql(partitionByExpr));
                }
                placeholder += 1;
                generatedPartitionColumns.put(i, generatedCol);
            }
        }

        private void checkRangePartitionColumnLimit(List<Expr> partitionByExprs) {
            if (partitionByExprs.size() > 1) {
                throw new SemanticException("Materialized view with range partition type " +
                        "only supports single column");
            }
        }

        private void checkPartitionColumnWithBaseOlapTable(SlotRef slotRef, OlapTable table) {
            PartitionInfo partitionInfo = table.getPartitionInfo();
            if (partitionInfo.isUnPartitioned()) {
                throw new SemanticException("Materialized view partition column in partition exp " +
                        "must be base table partition column");
            } else if (partitionInfo.isRangePartition()) {
                RangePartitionInfo rangePartitionInfo = (RangePartitionInfo) partitionInfo;
                List<Column> partitionColumns = rangePartitionInfo.getPartitionColumns(table.getIdToColumn());
                if (partitionColumns.size() != 1) {
                    throw new SemanticException("Materialized view related base table partition columns " +
                            "only supports single column");
                }
                String partitionColumn = partitionColumns.get(0).getName();
                if (!partitionColumn.equalsIgnoreCase(slotRef.getColumnName())) {
                    throw new SemanticException("Materialized view partition column in partition exp " +
                            "must be base table partition column");
                }
                partitionColumns.forEach(partitionColumn1 -> checkPartitionColumnType(partitionColumn1));
                // disable from_unix_time/cast for creating materialized view
                if (rangePartitionInfo instanceof ExpressionRangePartitionInfoV2) {
                    ExpressionRangePartitionInfoV2 rangePartitionInfoV2 = (ExpressionRangePartitionInfoV2) rangePartitionInfo;
                    if (rangePartitionInfoV2.getPartitionColumnIdExprs().size() != 1) {
                        throw new SemanticException("Materialized view related base table partition columns " +
                                "only supports single column");
                    }
                    Expr partitionColumnExpr = rangePartitionInfoV2.getPartitionColumnIdExprs().get(0).getExpr();
                    checkBaseTableSupportedPartitionFunc(partitionColumnExpr, table);
                }
            } else if (partitionInfo.isListPartition()) {
                ListPartitionInfo listPartitionInfo = (ListPartitionInfo) partitionInfo;
                Set<String> partitionColumns = listPartitionInfo.getPartitionColumns(table.getIdToColumn()).stream()
                        .map(col -> col.getName())
                        .collect(Collectors.toSet());
                // mv's partition columns should be a subset of the base table's partition columns
                if (!partitionColumns.contains(slotRef.getColumnName())) {
                    throw new SemanticException("Materialized view partition column in partition exp " +
                            "must be base table partition column");
                }
            } else {
                throw new SemanticException("Materialized view related base table partition type: " +
                        partitionInfo.getType().name() + " not supports");
            }
        }

        /**
         * Check if the partition function of base table is supported.
         *
         * @param partitionByExpr : base table's partition function
         * @param table           : base table
         */
        private void checkBaseTableSupportedPartitionFunc(Expr partitionByExpr,
                                                          OlapTable table) {
            if (partitionByExpr instanceof SlotRef) {
                // do nothing
            } else if (partitionByExpr instanceof FunctionCallExpr) {
                FunctionCallExpr functionCallExpr = (FunctionCallExpr) partitionByExpr;
                String functionName = functionCallExpr.getFunctionName();
                if (!PartitionFunctionChecker.FN_NAME_TO_PATTERN.containsKey(functionName)) {
                    throw new SemanticException(String.format("Materialized view partition function derived from " +
                            functionName + " of base table %s is not supported yet", table.getName()),
                            functionCallExpr.getPos());
                }
            } else {
                throw new SemanticException(String.format("Materialized view partition function derived from " +
                        ExprToSql.toSql(partitionByExpr) + " of base table %s is not supported yet", table.getName()),
                        partitionByExpr.getPos());
            }
        }

        private void checkPartitionColumnWithBaseTable(SlotRef slotRef, List<Column> partitionColumns, boolean unPartitioned) {
            if (unPartitioned) {
                throw new SemanticException("Materialized view partition column in partition exp " +
                        "must be base table partition column");
            } else {
                boolean found = false;
                for (Column partitionColumn : partitionColumns) {
                    if (partitionColumn.getName().equalsIgnoreCase(slotRef.getColumnName())) {
                        checkPartitionColumnType(partitionColumn);
                        found = true;
                        break;
                    }
                }
                if (!found) {
                    throw new SemanticException("Materialized view partition column in partition exp " +
                            "must be base table partition column");
                }
            }
        }

        private void checkPartitionColumnWithBaseHMSTable(SlotRef slotRef, Table table) {
            checkPartitionColumnWithBaseTable(slotRef, table.getPartitionColumns(), table.isUnPartitioned());
        }

        private void checkPartitionColumnWithBaseJDBCTable(SlotRef slotRef, JDBCTable table) {
            checkPartitionColumnWithBaseTable(slotRef, table.getPartitionColumns(), table.isUnPartitioned());
            if (!SUPPORTED_JDBC_PARTITION_TYPE.contains(table.getProtocolType())) {
                throw new SemanticException(String.format("Materialized view PARTITION BY for JDBC %s is not " +
                        "supported, you could remove the PARTITION BY clause", table.getProtocolType()));
            }
        }

        // if mv is partitioned, mv will be refreshed by partition.
        // if mv has window functions, it should also be partitioned by and the partition by columns
        // should contain the partition column of mv
        private void checkWindowFunctions(CreateMaterializedViewStatement statement) {
            List<Expr> refTablePartitionExprs = statement.getPartitionRefTableExpr();
            if (CollectionUtils.isEmpty(refTablePartitionExprs)) {
                return;
            }
            for (Expr refTablePartitionExpr : refTablePartitionExprs) {
                SlotRef partitionSlotRef = getSlotRef(refTablePartitionExpr);
                // should analyze the partition expr to get type info
                PartitionExprAnalyzer.analyzePartitionExpr(refTablePartitionExpr, partitionSlotRef);
            }
            MVPartitionSlotRefResolver.checkWindowFunction(statement, refTablePartitionExprs);
        }

        private void checkPartitionColumnWithBaseIcebergTable(CreateMaterializedViewStatement statement,
                                                              Expr partitionByExpr,
                                                              SlotRef slotRef,
                                                              IcebergTable table) {
            org.apache.iceberg.Table icebergTable = table.getNativeTable();
            PartitionSpec partitionSpec = icebergTable.spec();
            if (partitionSpec.isUnpartitioned()) {
                throw new SemanticException("Materialized view partition column in partition exp " +
                        "must be base table partition column");
            } else {
                if (icebergTable.specs().size() > 1) {
                    throw new SemanticException("Do not support create materialized view when " +
                            "base iceberg table has partition evolution");
                }
                // A partition name holds a value for every spec field, but the partition columns leave out a field nested in
                // a struct column, so the two would not line up when the MV maps base partitions to its own.
                for (PartitionField partitionField : partitionSpec.fields()) {
                    if (!IcebergApiConverter.hasTopLevelPartitionSource(icebergTable.schema(), partitionField)) {
                        throw new SemanticException("Do not support create materialized view when " +
                                "base iceberg table is partitioned by a nested field: " + partitionField.name());
                    }
                }
                boolean found = false;
                for (PartitionField partitionField : partitionSpec.fields()) {
                    IcebergPartitionTransform transform =
                            IcebergPartitionTransform.fromString(partitionField.transform().toString());
                    String partitionColumnName = icebergTable.schema().findColumnName(partitionField.sourceId());
                    if (partitionColumnName.equalsIgnoreCase(slotRef.getColumnName())) {
                        checkPartitionColumnType(table.getColumn(partitionColumnName));
                        found = true;
                        switch (transform) {
                            case YEAR:
                            case MONTH:
                            case DAY:
                            case HOUR:
                                if (!isDateTruncWithUnit(partitionByExpr, transform.name())) {
                                    throw new SemanticException("Materialized view partition expr %s " +
                                            "must be the same with base table partition transform %s, please use date_trunc" +
                                            "(<transform>, <partition_colum_name>) instead.", ExprToSql.toSql(partitionByExpr),
                                            transform.name());
                                }
                                // mark the statement with partition transform to use list partition mv later.
                                statement.setRefBaseTablePartitionWithTransform(true);
                                break;
                            case IDENTITY:
                                if (!(partitionByExpr instanceof SlotRef) && !MvUtils.isStr2Date(partitionByExpr) &&
                                        !MvUtils.isFuncCallExpr(partitionByExpr, FunctionSet.DATE_TRUNC)) {
                                    throw new SemanticException("Materialized view partition expr %s: " +
                                            "only support ref partition column for transform %s, please use " +
                                            "<partition_column_name> instead.",
                                            ExprToSql.toSql(partitionByExpr), transform.name());
                                }
                                break;
                            default:
                                throw new SemanticException("Do not support create materialized view when " +
                                        "base iceberg table partition transform is: " + transform.name());
                        }
                        break;
                    }
                }
                if (!found) {
                    throw new SemanticException("Materialized view partition column in partition exp " +
                            "must be base table partition column");
                }
            }
        }

        private boolean isDateTruncWithUnit(Expr partitionExpr, String timeUnit) {
            if (MvUtils.isFuncCallExpr(partitionExpr, FunctionSet.DATE_TRUNC)) {
                FunctionCallExpr functionCallExpr = (FunctionCallExpr) partitionExpr;
                if (!(functionCallExpr.getChild(0) instanceof StringLiteral)) {
                    return false;
                }
                StringLiteral stringLiteral = (StringLiteral) functionCallExpr.getChild(0);
                return stringLiteral.getStringValue().equalsIgnoreCase(timeUnit);
            }
            return false;
        }

        @VisibleForTesting
        public void checkPartitionColumnWithBasePaimonTable(SlotRef slotRef, PaimonTable table) {
            if (table.isUnPartitioned()) {
                throw new SemanticException("Materialized view partition column in partition exp " +
                        "must be base table partition column");
            } else {
                boolean found = false;
                for (String partitionColumnName : table.getPartitionColumnNames()) {
                    if (partitionColumnName.equalsIgnoreCase(slotRef.getColumnName())) {
                        checkPartitionColumnType(table.getColumn(partitionColumnName));
                        found = true;
                        break;
                    }
                }
                if (!found) {
                    throw new SemanticException("Materialized view partition column in partition exp " +
                            "must be base table partition column");
                }
            }
        }

        private SlotRef getSlotRef(Expr expr) {
            if (expr instanceof SlotRef) {
                return ((SlotRef) expr);
            } else {
                List<SlotRef> slotRefs = Lists.newArrayList();
                expr.collect(SlotRef.class, slotRefs);
                Preconditions.checkState(slotRefs.size() == 1);
                return slotRefs.get(0);
            }
        }

        private void replaceTableAlias(SlotRef slotRef,
                                       CreateMaterializedViewStatement statement,
                                       Map<TableName, Table> tableNameTableMap) {
            TableName tableName = slotRef.getTblNameWithoutAnalyzed();
            Table table = tableNameTableMap.get(tableName);
            List<BaseTableInfo> baseTableInfos = statement.getBaseTableInfos();
            for (BaseTableInfo baseTableInfo : baseTableInfos) {
                if (table.isNativeTableOrMaterializedView()) {
                    Optional<Table> tableOptional = MvUtils.getTableWithIdentifier(baseTableInfo);
                    if (tableOptional.isEmpty()) {
                        continue;
                    }
                    if (tableOptional.get().equals(table)) {
                        slotRef.setTblName(new TableName(baseTableInfo.getCatalogName(),
                                baseTableInfo.getDbName(), table.getName()));
                        break;
                    }
                } else if (table.isHiveTable() || table.isHudiTable()) {
                    if (table.getCatalogName().equals(baseTableInfo.getCatalogName()) &&
                            table.getCatalogDBName().equals(baseTableInfo.getDbName()) &&
                            table.getTableIdentifier().equals(baseTableInfo.getTableIdentifier())) {
                        slotRef.setTblName(new TableName(baseTableInfo.getCatalogName(),
                                baseTableInfo.getDbName(), table.getName()));
                        break;
                    }
                } else if (table.isIcebergTable()) {
                    IcebergTable icebergTable = (IcebergTable) table;
                    if (icebergTable.getCatalogName().equals(baseTableInfo.getCatalogName()) &&
                            icebergTable.getCatalogDBName().equals(baseTableInfo.getDbName()) &&
                            table.getTableIdentifier().equals(baseTableInfo.getTableIdentifier())) {
                        slotRef.setTblName(new TableName(baseTableInfo.getCatalogName(),
                                baseTableInfo.getDbName(), table.getName()));
                        break;
                    }
                } else if (table.isPaimonTable()) {
                    PaimonTable paimonTable = (PaimonTable) table;
                    if (paimonTable.getCatalogName().equals(baseTableInfo.getCatalogName()) &&
                            paimonTable.getCatalogDBName().equals(baseTableInfo.getDbName()) &&
                            paimonTable.getTableIdentifier().equals(baseTableInfo.getTableIdentifier())) {
                        slotRef.setTblName(new TableName(baseTableInfo.getCatalogName(),
                                baseTableInfo.getDbName(), paimonTable.getName()));
                        break;
                    }
                }
            }
        }

        private void checkPartitionColumnType(Column partitionColumn) {
            PrimitiveType type = partitionColumn.getPrimitiveType();
            if (!type.isFixedPointType() && !type.isDateType() && !type.isStringType()) {
                throw new SemanticException("Materialized view partition exp column:"
                        + partitionColumn.getName() + " with type " + type + " not supported");
            }
        }

        private void checkDistribution(ConnectContext connectContext,
                                       CreateMaterializedViewStatement statement,
                                       Map<TableName, Table> tableNameTableMap) {
            DistributionDesc distributionDesc = statement.getDistributionDesc();
            List<Column> mvColumnItems = statement.getMvColumnItems();
            Map<String, String> properties = statement.getProperties();
            if (properties == null) {
                properties = Maps.newHashMap();
                statement.setProperties(properties);
            }
            if (!properties.containsKey(PropertyAnalyzer.PROPERTIES_REPLICATION_NUM)) {
                properties.put(PropertyAnalyzer.PROPERTIES_REPLICATION_NUM,
                        autoInferReplicationNum(tableNameTableMap).toString());

            }

            boolean enableRangeDistribution = Config.enable_range_distribution;
            if (connectContext != null && connectContext.getSessionVariable().isEnableRangeDistribution()) {
                enableRangeDistribution = true;
            }

            if (enableRangeDistribution) {
                if (distributionDesc == null) {
                    // If no distribution specified, use range distribution
                    distributionDesc = new RangeDistributionDesc();
                    statement.setDistributionDesc(distributionDesc);
                }
            } else {
                // If the key type is primary key, the distribution must be hash distribution.
                if  (KeysType.PRIMARY_KEYS.equals(statement.getKeysType())) {
                    distributionDesc = checkDistributionForPrimaryKey(statement);
                } else {
                    // for non primary key tables, if user not specify distribution, we use hash distribution
                    if (distributionDesc == null) {
                        if (connectContext.getSessionVariable().isAllowDefaultPartition()) {
                            distributionDesc = new HashDistributionDesc(0,
                                    Lists.newArrayList(mvColumnItems.get(0).getName()));
                        } else {
                            distributionDesc = new RandomDistributionDesc();
                        }
                        statement.setDistributionDesc(distributionDesc);
                    }
                }
            }

            Set<String> columnSet = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
            for (Column columnDef : mvColumnItems) {
                if (!columnSet.add(columnDef.getName())) {
                    ErrorReport.reportSemanticException(ErrorCode.ERR_DUP_FIELDNAME, columnDef.getName());
                }
            }
            DistributionDescAnalyzer.analyze(distributionDesc, columnSet);
        }

        private DistributionDesc checkDistributionForPrimaryKey(CreateMaterializedViewStatement statement) {
            DistributionDesc distributionDesc = statement.getDistributionDesc();
            boolean isGeneratedByIncrementalMV = statement.getCurrentRefreshMode().isIncrementalOrAuto();
            if (!isGeneratedByIncrementalMV) {
                return distributionDesc;
            }
            // if the mv is primary key, we use hash distribution with all key columns.
            List<String> keyColNames = statement.getMvColumnItems()
                    .stream()
                    .filter(col -> col.isKey())
                    .map(Column::getName)
                    .collect(Collectors.toList());
            int numBuckets = 0;
            if (distributionDesc != null) {
                numBuckets = distributionDesc.getBuckets();
                if (distributionDesc instanceof RandomDistributionDesc) {
                    LOG.warn("Check distribution for primary key mv, ignore random distribution, " +
                            "use hash distribution with key columns: {}",
                            Joiner.on(",").join(keyColNames));
                } else if (distributionDesc instanceof HashDistributionDesc) {
                    HashDistributionDesc hashDistributionDesc = (HashDistributionDesc) distributionDesc;
                    List<String> distColumns = hashDistributionDesc.getDistributionColumnNames();
                    LOG.warn("Check distribution for primary key mv, ignore defined dist columns: {}, key columns: {}",
                            Joiner.on(",").join(distColumns), Joiner.on(",").join(keyColNames));
                }
            }
            HashDistributionDesc result = new HashDistributionDesc(numBuckets, keyColNames);
            statement.setDistributionDesc(result);
            return result;
        }

        private Short autoInferReplicationNum(Map<TableName, Table> tableNameTableMap) {
            // For replication_num, we select the maximum value of all tables replication_num
            Optional<Short> maxReplicationFromTable = Optional.empty();
            for (Table table : tableNameTableMap.values()) {
                if (table instanceof OlapTable) {
                    OlapTable olapTable = (OlapTable) table;
                    Short replicationNum = olapTable.getDefaultReplicationNum();
                    if (maxReplicationFromTable.isEmpty() || replicationNum > maxReplicationFromTable.get()) {
                        maxReplicationFromTable = Optional.of(replicationNum);
                    }
                }
            }
            return maxReplicationFromTable.orElseGet(RunMode::defaultReplicationNum);
        }

        @Override
        public Void visitDropMaterializedViewStatement(DropMaterializedViewStmt stmt, ConnectContext context) {
            TableRef tableRef = AnalyzerUtils.normalizedTableRef(stmt.getTableRef(), context);
            stmt.setTableRef(tableRef);
            Table mvTable = GlobalStateMgr.getCurrentState().getMetadataMgr().getTable(context, stmt.getCatalogName(),
                    stmt.getDbName(), stmt.getMvName());
            // Check mv dependency (skipped for FORCE drop: recovery path for stuck sync MV build)
            if (!stmt.isForceDrop() && context.getSessionVariable().isEnableDropTableCheckMvDependency()
                    && mvTable != null) {
                Set<MvId> relatedMvIds = mvTable.getRelatedMaterializedViews();
                if (!relatedMvIds.isEmpty()) {
                    Set<String> relatedMvNames = Sets.newHashSet();
                    for (MvId mvId : relatedMvIds) {
                        Database mvDb = GlobalStateMgr.getCurrentState().getLocalMetastore()
                                .getDb(mvId.getDbId());
                        Table mvTbl = GlobalStateMgr.getCurrentState().getLocalMetastore()
                                .getTable(mvId.getDbId(), mvId.getId());
                        relatedMvNames.add(mvDb.getOriginName() + "." + mvTbl.getName());
                    }
                    throw new SemanticException(mvTable.getName() + " exists mv dependencies: " +
                            relatedMvNames.toString() + ", drop is not allowed. " +
                            "See more detailed information in `sys.object_dependencies`, " +
                            "or `set global enable_drop_table_check_mv_dependency=false`");
                }
            }
            return null;
        }

        @Override
        public Void visitAlterMaterializedViewStatement(AlterMaterializedViewStmt statement, ConnectContext context) {
            TableRef mvTableRef = statement.getMvTableRef();
            if (mvTableRef != null) {
                TableName mvName = TableName.fromTableRef(mvTableRef);
                mvName.normalization(context);
                // Update the tableRef after normalization if needed
                if (!mvName.getCatalog().equals(mvTableRef.getCatalogName()) ||
                        !mvName.getDb().equals(mvTableRef.getDbName())) {
                    QualifiedName normalizedName = QualifiedName.of(
                            mvName.getCatalog() != null ? Arrays.asList(mvName.getCatalog(), mvName.getDb(), mvName.getTbl())
                                    : Arrays.asList(mvName.getDb(), mvName.getTbl()));
                    statement.setMvTableRef(new TableRef(normalizedName, mvTableRef.getPartitionRef(),
                            mvTableRef.getAlias(), mvTableRef.getPos()));
                }
            }
            Table table = GlobalStateMgr.getCurrentState().getMetadataMgr().getTable(context, statement.getCatalogName(),
                    statement.getDbName(), statement.getMvName());
            if (table == null) {
                throw new SemanticException("Materialized view %s is not found", statement.getMvName());
            }
            if (!(table instanceof MaterializedView)) {
                throw new SemanticException(statement.getMvName() + " is not async materialized view",
                        statement.getMvTableRef() != null ? statement.getMvTableRef().getPos() : NodePosition.ZERO);
            }

            AlterMVClauseAnalyzerVisitor alterTableClauseAnalyzerVisitor = new AlterMVClauseAnalyzerVisitor(table);
            alterTableClauseAnalyzerVisitor.analyze(context, statement.getAlterTableClause());
            return null;
        }

        @Override
        public Void visitRefreshMaterializedViewStatement(RefreshMaterializedViewStatement statement,
                                                          ConnectContext context) {
            TableRef tableRef = AnalyzerUtils.normalizedTableRef(statement.getTableRef(), context);
            statement.setTableRef(tableRef);
            Database db = context.getGlobalStateMgr().getLocalMetastore().getDb(statement.getDbName());
            if (db == null) {
                throw new SemanticException("Can not find database:" + statement.getDbName(), tableRef.getPos());
            }
            OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable(db.getFullName(), statement.getMvName());
            if (table == null) {
                throw new SemanticException("Can not find materialized view:" + statement.getMvName(), tableRef.getPos());
            }
            if (!(table instanceof MaterializedView)) {
                throw new SemanticException("Can not refresh non materialized view:" + table.getName(), tableRef.getPos());
            }
            MaterializedView mv = (MaterializedView) table;
            if (!mv.isActive() && AlterJobMgr.MANUAL_INACTIVE_MV_REASON.equalsIgnoreCase(mv.getInactiveReason())) {
                throw new SemanticException("Refresh materialized view failed because [" + mv.getName() +
                        "] is not active. You can try to active it with ALTER MATERIALIZED VIEW " + mv.getName()
                        + " ACTIVE; ", tableRef.getPos());
            }
            boolean hasSpecifiedPartitions = statement.getPartitionRangeDesc() != null
                    || statement.getPartitionListDesc() != null;
            MaterializedView.RefreshMode refreshMode = mv.getRefreshMode();
            if (hasSpecifiedPartitions && refreshMode.isIncrementalOrAuto()) {
                throw new SemanticException("Partition refresh is not supported for materialized views with " +
                        "refresh_mode=" + refreshMode.name() + ". Please refresh the whole materialized view instead.",
                        tableRef.getPos());
            }
            if (statement.isForceRefresh() && refreshMode.isIncrementalOrAuto()) {
                throw new SemanticException("FORCE refresh is not supported for materialized views with " +
                        "refresh_mode=" + refreshMode.name() +
                        ". Please drop and re-create the materialized view instead.",
                        tableRef.getPos());
            }
            PartitionInfo partitionInfo = mv.getPartitionInfo();
            if (statement.getPartitionRangeDesc() != null) {
                if (partitionInfo.isUnPartitioned()) {
                    throw new SemanticException("Not support refresh by partition for single partition mv",
                            tableRef.getPos());
                }
                if (!partitionInfo.isExprRangePartitioned()) {
                    throw new SemanticException("Not support refresh by partition for non range partitioned mv",
                            tableRef.getPos());
                }
                Column partitionColumn = partitionInfo.getPartitionColumns(table.getIdToColumn()).get(0);
                if (partitionColumn.getType().isDateType()) {
                    validateDateTypePartition(statement.getPartitionRangeDesc());
                } else if (partitionColumn.getType().isIntegerType()) {
                    validateNumberTypePartition(statement.getPartitionRangeDesc());
                } else {
                    throw new SemanticException(
                            "Unsupported batch partition build type:" + partitionColumn.getType());
                }
            } else if (statement.getPartitionListDesc() != null) {
                if (partitionInfo.isUnPartitioned()) {
                    throw new SemanticException("Not support refresh by partition for single partition mv",
                            tableRef.getPos());
                }
                if (!partitionInfo.isListPartition()) {
                    throw new SemanticException("Not support refresh by partition for non list partitioned mv",
                            tableRef.getPos());
                }
                Set<PListCell> listCells = statement.getPartitionListDesc();
                if (CollectionUtils.isEmpty(listCells)) {
                    throw new SemanticException("Refresh list partition values is empty");
                }
                // refresh partition value's size should be equal to partition column's size
                List<Column> partitionCols = mv.getPartitionColumns();
                for (PListCell cell : listCells) {
                    for (List<String> items : cell.getPartitionItems()) {
                        if (items.size() != partitionCols.size()) {
                            throw new SemanticException(String.format("Partition column size %s is not match with " +
                                    "input partition value's size %s: please use `REFRESH MATERIALIZED VIEW <name> " +
                                    "(('col1', 'col2'))` if the mv contains multi partition columns; otherwise use " +
                                    "`REFRESH MATERIALIZED VIEW <name> ('v1', " +
                                    "'v2')`", partitionCols.size(), items.size()), tableRef.getPos());
                        }
                    }
                }
            }
            return null;
        }

        private void validateNumberTypePartition(PartitionRangeDesc partitionRangeDesc)
                throws SemanticException {
            String start = partitionRangeDesc.getPartitionStart();
            String end = partitionRangeDesc.getPartitionEnd();
            long startNum;
            long endNum;
            try {
                startNum = Long.parseLong(start);
                endNum = Long.parseLong(end);
            } catch (NumberFormatException ex) {
                throw new SemanticException("Batch build partition EVERY is number type " +
                        "but START or END does not type match", partitionRangeDesc.getPos());
            }
            if (startNum >= endNum) {
                throw new SemanticException("Batch build partition start value should less then end value",
                        partitionRangeDesc.getPos());
            }
        }

        private void validateDateTypePartition(PartitionRangeDesc partitionRangeDesc)
                throws SemanticException {
            String start = partitionRangeDesc.getPartitionStart();
            String end = partitionRangeDesc.getPartitionEnd();
            LocalDateTime startTime;
            LocalDateTime endTime;
            DateTimeFormatter startDateTimeFormat;
            DateTimeFormatter endDateTimeFormat;
            try {
                startDateTimeFormat = DateUtils.probeFormat(start);
                endDateTimeFormat = DateUtils.probeFormat(end);
                startTime = DateUtils.parseStringWithDefaultHSM(start, startDateTimeFormat);
                endTime = DateUtils.parseStringWithDefaultHSM(end, endDateTimeFormat);
            } catch (Exception ex) {
                throw new SemanticException("Batch build partition EVERY is date type " +
                        "but START or END does not type match", partitionRangeDesc.getPos());
            }
            if (!startTime.isBefore(endTime)) {
                throw new SemanticException("Batch build partition start date should less than end date",
                        partitionRangeDesc.getPos());
            }
        }

        @Override
        public Void visitCancelRefreshMaterializedViewStatement(CancelRefreshMaterializedViewStmt statement,
                                                                ConnectContext context) {
            TableRef tableRef = AnalyzerUtils.normalizedTableRef(statement.getTableRef(), context);
            statement.setTableRef(tableRef);
            return null;
        }
    }

    private static @NotNull Column getPartitionColumn(List<Column> columns, SlotRef slotRef) {
        Column mvPartitionColumn = null;
        int columnId = 0;
        for (Column column : columns) {
            if (slotRef.getColumnName().equalsIgnoreCase(column.getName())) {
                mvPartitionColumn = column;
                break;
            }
            columnId++;
        }
        if (mvPartitionColumn == null) {
            throw new SemanticException("Materialized view partition exp column:"
                    + slotRef.getColumnName() + " is not found in query statement");
        }
        SlotDescriptor slotDescriptor = new SlotDescriptor(new SlotId(columnId), slotRef.getColumnName(),
                mvPartitionColumn.getType(), mvPartitionColumn.isAllowNull());
        slotRef.setDesc(slotDescriptor);
        slotRef.setType(mvPartitionColumn.getType());
        slotRef.setNullable(mvPartitionColumn.isAllowNull());
        slotRef.setType(mvPartitionColumn.getType());
        return mvPartitionColumn;
    }

    /**
     * For list partitioned mv and its partition expr is a function call, deduce generated partition columns.
     * For iceberg table with timestamp-with-zone type, we need to adjust partition expr timezone.
     * NOTE:
     * - Iceberg table's timestamp-with-zone's default timezone is UTC
     * - Starrocks table's timestamp type is no timezone and its time is converted to local timezone.
     */
    private static Column getGeneratedPartitionColumn(CreateMaterializedViewStatement statement,
                                                      Expr adjustedPartitionByExpr,
                                                      int placeHolderSlotId) {

        Type type = adjustedPartitionByExpr.getType();
        if (type.isScalarType()) {
            ScalarType scalarType = (ScalarType) type;
            if (scalarType.isWildcardChar()) {
                type = TypeFactory.createCharType(TypeFactory.getOlapMaxVarcharLength());
            } else if (scalarType.isWildcardVarchar()) {
                type = TypeFactory.createVarcharType(TypeFactory.getOlapMaxVarcharLength());
            }
        }
        String columnName = FeConstants.GENERATED_PARTITION_COLUMN_PREFIX + placeHolderSlotId;
        TypeDef typeDef = new TypeDef(type);
        try {
            TypeDefAnalyzer.analyze(typeDef);
        } catch (Exception e) {
            throw new ParsingException("Generate partition column " + columnName
                    + " for multi expression partition error: " + e.getMessage());
        }
        AggregateType aggregateType = statement.getKeysType() == KeysType.DUP_KEYS ?
                AggregateType.NONE : AggregateType.REPLACE;
        ColumnDef generatedPartitionColumn = new ColumnDef(
                columnName, typeDef, null, false, aggregateType, null, true,
                ColumnDef.DefaultValueDef.NOT_SET, null, adjustedPartitionByExpr, "");
        return ColumnBuilder.buildGeneratedColumn(null, generatedPartitionColumn);
    }

    /**
     * Support to adjust partition-by-expression if ref-base-table is an Iceberg Table or OlapTable
     * - Adjust partition expr timezone for iceberg table with timestamp-with-zone type.
     * - Adjust partition expr if olap table's with common partition expression.
     */
    public static Expr getMVAdjustedPartitionByExpr(Integer i,
                                                    Expr partitionByExpr,
                                                    List<Column> mvColumns,
                                                    TableName mvTableName,
                                                    Map<TableName, Table> refTableNameTableMap,
                                                    Map<Integer, Expr> changedPartitionByExprs,
                                                    Map<Expr, Expr> partitionByExprToAdjustExprMap) {
        // what if partitionByExpr is not slot ref, eg: date_trunc('day', dt)
        List<SlotRef> slotRefs = ExprUtils.collectAllSlotRefs(partitionByExpr);
        if (slotRefs.size() != 1) {
            throw new SemanticException("Partition expr only can ref one slot refs:",
                    ExprToSql.toSql(partitionByExpr));
        }
        SlotRef slotRef = slotRefs.get(0);
        TableName refTableName = slotRef.getTblNameWithoutAnalyzed();
        Table refBaseTable = refTableNameTableMap.get(refTableName);
        if (refBaseTable == null) {
            throw new SemanticException("Materialized view partition expression %s could only ref to base table",
                    ExprToSql.toSql(slotRef));
        }
        return getMVAdjustedPartitionByExpr(i, partitionByExpr, mvColumns, mvTableName, slotRef, refBaseTable,
                changedPartitionByExprs, partitionByExprToAdjustExprMap);
    }

    /**
     * Why need to maintain partitionByExprToAdjustExprMap?
     * If a mv has `partition_retention_condition` property, since the partition expr is changed, we need to
     * adjust the partition expr in `partition_retention_condition` to the new partition expr.
     */
    public static Expr getMVAdjustedPartitionByExpr(Integer i,
                                                    Expr partitionByExpr,
                                                    List<Column> mvColumns,
                                                    TableName mvTableName,
                                                    SlotRef slotRef,
                                                    Table refBaseTable,
                                                    Map<Integer, Expr> changedPartitionByExprs,
                                                    Map<Expr, Expr> partitionByExprToAdjustExprMap) {
        Expr originalPartitionByExpr = partitionByExpr.clone();
        // change timezone, date_trunc('day', dt) -> date_trunc('day', date_sub(dt, interval 8 hour))
        Expr adjustedPartitionByExpr;
        if (refBaseTable instanceof IcebergTable) {
            IcebergTable icebergTable = (IcebergTable) refBaseTable;
            adjustedPartitionByExpr = getAdjustedIcebergPartitionExpr(mvColumns, mvTableName, slotRef, icebergTable,
                    partitionByExpr);
        } else if (refBaseTable instanceof OlapTable) {
            adjustedPartitionByExpr = getAdjustedOlapTablePartitionExpr(changedPartitionByExprs, i, mvColumns, mvTableName,
                    slotRef, partitionByExpr);
        } else {
            return partitionByExpr;
        }
        if (adjustedPartitionByExpr == null) {
            return partitionByExpr;
        }
        ExpressionAnalyzer.analyzeExpression(adjustedPartitionByExpr, new AnalyzeState(), new Scope(RelationId.anonymous(),
                        new RelationFields(mvColumns.stream().map(col -> new Field(col.getName(),
                                col.getType(), null, null)).collect(Collectors.toList()))),
                ConnectContext.buildInner());
        // update partitionByExprToAdjustExprMap
        recordPartitionByExprToAdjustExprMap(mvColumns, mvTableName, originalPartitionByExpr, adjustedPartitionByExpr,
                partitionByExprToAdjustExprMap);
        return adjustedPartitionByExpr;
    }

    /**
     * Use mv's partition column to adjust original partition expr to new partition expr which is used for
     * `partition_retention_condition` property that partition expression refs to mv's partition column.
     */
    private static void recordPartitionByExprToAdjustExprMap(List<Column> mvColumns,
                                                             TableName mvTableName,
                                                             Expr originalPartitionByExpr,
                                                             Expr adjustedPartitionByExpr,
                                                             Map<Expr, Expr> partitionByExprToAdjustExprMap) {
        List<SlotRef> slotRefs = ExprUtils.collectAllSlotRefs(originalPartitionByExpr);
        if (slotRefs.size() != 1) {
            throw new SemanticException("Partition expr only can ref one slot refs:",
                    ExprToSql.toSql(originalPartitionByExpr));
        }
        SlotRef slotRef = slotRefs.get(0);
        tryToResolveRefToMVColumns(mvColumns, slotRef, mvTableName);
        partitionByExprToAdjustExprMap.put(originalPartitionByExpr, adjustedPartitionByExpr);
    }

    /**
     * For generated column, change its referred slot ref from original ref-base-table's output columns to
     * MV's output columns.
     */
    public static void tryToResolveRefToMVColumns(List<Column> columns, SlotRef slotRef, TableName mvTableName) {
        Column mvPartitionColumn = null;
        int columnId = 0;
        for (Column column : columns) {
            if (slotRef.getColumnName().equalsIgnoreCase(column.getName())) {
                mvPartitionColumn = column;
                break;
            }
            columnId++;
        }
        if (mvPartitionColumn == null) {
            LOG.warn("Materialized view partition exp column:" + slotRef.getColumnName() + " is not found in query statement");
            return;
        }
        SlotDescriptor slotDescriptor = new SlotDescriptor(new SlotId(columnId), slotRef.getColumnName(),
                mvPartitionColumn.getType(), mvPartitionColumn.isAllowNull());
        slotRef.setDesc(slotDescriptor);
        slotRef.setType(mvPartitionColumn.getType());
        slotRef.setNullable(mvPartitionColumn.isAllowNull());
        slotRef.setType(mvPartitionColumn.getType());
        slotRef.setColumnName(mvPartitionColumn.getName());
        // set it to null to avoid the slot ref referring to the original base table
        slotRef.setTblName(null);
    }

    public static Map<Expr, Expr> getMVPartitionByExprToAdjustMap(TableName mvTableName,
                                                                  MaterializedView mv) {
        PartitionInfo partitionInfo = mv.getPartitionInfo();
        if (!partitionInfo.isListPartition()) {
            return null;
        }

        Map<Table, List<Expr>> refBaseTablePartitionExprMap = mv.getRefBaseTablePartitionExprs();
        if (refBaseTablePartitionExprMap.size() != 1) {
            return null;
        }
        Map.Entry<Table, List<Expr>> entry = refBaseTablePartitionExprMap.entrySet().iterator().next();
        Table refBaseTable = entry.getKey();
        List<Expr> refBaseTablePartitionExprs = entry.getValue();
        Map<Expr, Expr> mvPartitionByExprToAdjustMap = Maps.newHashMap();
        for (int i = 0; i < refBaseTablePartitionExprs.size(); i++) {
            Expr expr = refBaseTablePartitionExprs.get(i);
            Expr cloned = expr.clone();
            List<SlotRef> slotRefs = ExprUtils.collectAllSlotRefs(cloned);
            if (slotRefs.size() != 1) {
                continue;
            }
            SlotRef slotRef = slotRefs.get(0);
            MaterializedViewAnalyzer.getMVAdjustedPartitionByExpr(i, cloned, mv.getColumns(),
                    mvTableName, slotRef, refBaseTable, Maps.newHashMap(), mvPartitionByExprToAdjustMap);
        }

        return mvPartitionByExprToAdjustMap;
    }

    /**
     * If partition by expression has changed (eg. timezone offset changed), adjust where expr to new partition expr.
     */
    public static Expr adjustWhereExprIfNeeded(Map<Expr, Expr> partitionByExprMap,
                                               Expr expr,
                                               Scope scope,
                                               ConnectContext context) {
        if (CollectionUtils.sizeIsEmpty(partitionByExprMap)) {
            return expr;
        }
        ExprSubstitutionMap exprSubstitutionMap = new ExprSubstitutionMap();
        partitionByExprMap.entrySet().forEach(e -> {
            Expr lExpr = e.getKey();
            Expr rExpr = e.getValue();
            ExpressionAnalyzer.analyzeExpression(lExpr, new AnalyzeState(), scope, context);
            ExpressionAnalyzer.analyzeExpression(rExpr, new AnalyzeState(), scope, context);
            exprSubstitutionMap.put(lExpr, rExpr);
        });
        return ExprSubstitutionVisitor.rewrite(expr, exprSubstitutionMap);
    }

    /**
     * IcebergTable partition column is timestamp with UTC time zone, adjust partition-by-expression's timezone to local timezone,
     * otherwise MV refresh cannot match target partition by referring specific Iceberg input partition.
     */
    public static int getIcebergPartitionColumnTimeZoneOffset(IcebergTable icebergTable,
                                                              SlotRef slotRef) {
        List<Column> refPartitionCols = icebergTable.getPartitionColumns();
        Optional<Column> refPartitionColOpt = refPartitionCols.stream()
                .filter(col -> col.getName().equals(slotRef.getColumnName()))
                .findFirst();
        if (refPartitionColOpt.isEmpty()) {
            throw new SemanticException("Materialized view partition column in partition exp " +
                    "must be base table partition column");
        }
        PartitionField partitionField = icebergTable.getPartitionField(refPartitionColOpt.get().getName());
        if (partitionField.transform().dedupName().equalsIgnoreCase("time")) {
            org.apache.iceberg.Schema icebegSchema = icebergTable.getNativeTable().schema();
            if (icebegSchema.findType(partitionField.sourceId()).equals(Types.TimestampType.withZone())) {
                ZoneId zoneId = TimeUtils.getTimeZone().toZoneId();
                return getZoneHourOffset(java.time.ZoneOffset.UTC, zoneId);
            } else {
                return 0;
            }
        }
        return 0;
    }

    private static int getZoneHourOffset(ZoneId zoneId1, ZoneId zoneId2) {
        ZonedDateTime nowInZone1 = ZonedDateTime.now(zoneId1);
        ZonedDateTime nowInZone2 = ZonedDateTime.now(zoneId2);
        ZoneOffset offset1 = nowInZone1.getOffset();
        ZoneOffset offset2 = nowInZone2.getOffset();
        return (offset2.getTotalSeconds() - offset1.getTotalSeconds()) / 3600;
    }

    /**
     * For mv's partition function experssion with timezone, adjust timezone to local timezone; otherwise MV refresh
     * cannot match target partition by referring specific Iceberg input partition.
     */
    public static Expr getIcebergAdjustPartitionExpr(Expr partitionByExpr,
                                                     SlotRef slotRef,
                                                     int zoneHourOffset) {
        if (zoneHourOffset == 0) {
            return null;
        }
        // date_trunc('day', dt) -> date_trunc('day', date_sub(dt, interval 8 hour))
        {
            IntLiteral interval = new IntLiteral(zoneHourOffset, IntegerType.INT);
            Type[] argTypes = {slotRef.getType(), interval.getType()};
            Function dateSubFn = ExprUtils.getBuiltinFunction(FunctionSet.DATE_SUB,
                    argTypes, Function.CompareMode.IS_IDENTICAL);
            Preconditions.checkNotNull(dateSubFn, "date_sub function is not found");
            TimestampArithmeticExpr newChild = new TimestampArithmeticExpr(FunctionSet.DATE_SUB, slotRef,
                    interval, "HOUR");
            newChild.setType(slotRef.getType());
            partitionByExpr.setChild(1, newChild);
        }

        // date_trunc('day', date_sub(dt, interval 8 hour)) -> date_add(date_trunc('day', date_sub(dt, interval 8 hour)), 8)
        {
            IntLiteral interval = new IntLiteral(zoneHourOffset, IntegerType.INT);
            Type[] argTypes = {slotRef.getType(), interval.getType()};
            Function dateAddFn = ExprUtils.getBuiltinFunction(FunctionSet.DATE_ADD,
                    argTypes, Function.CompareMode.IS_IDENTICAL);
            Preconditions.checkNotNull(dateAddFn, "date_add function is not found");
            TimestampArithmeticExpr dateAddFunc = new TimestampArithmeticExpr(FunctionSet.DATE_ADD, partitionByExpr,
                    interval, "HOUR");
            dateAddFunc.setType(slotRef.getType());

            return dateAddFunc;
        }
    }

    /**
     * If iceberg table partition column is timestamp with time zone, adjust timezone to local timezone.
     */
    public static Expr getAdjustedIcebergPartitionExpr(List<Column> mvColumns, TableName mvTableName,
                                                       SlotRef slotRef, IcebergTable icebergTable,
                                                       Expr partitionByExpr) {
        if (!MvUtils.isFuncCallExpr(partitionByExpr, FunctionSet.DATE_TRUNC)) {
            return null;
        }

        // why resolve slot ref to mv columns?
        // generated column should refer mv's defined column, but partitionByExpr is ref to base table's column,
        // so resolve slot ref to mv columns.
        tryToResolveRefToMVColumns(mvColumns, slotRef, mvTableName);

        int zoneHourOffset = getIcebergPartitionColumnTimeZoneOffset(icebergTable, slotRef);
        return getIcebergAdjustPartitionExpr(partitionByExpr, slotRef, zoneHourOffset);
    }

    /**
     * For MV with olap tables that contain common partition expressions which uses a generated column inner,
     * we need to adjust the partition expression to the associated generated column.
     */
    public static Expr getAdjustedOlapTablePartitionExpr(Map<Integer, Expr> changedPartitionByExprs,
                                                         Integer i,
                                                         List<Column> mvColumns, TableName mvTableName,
                                                         SlotRef slotRef,
                                                         Expr partitionByExpr) {
        if (changedPartitionByExprs.containsKey(i)) {
            // why resolve slot ref to mv columns?
            // generated column should refer mv's defined column, but partitionByExpr is ref to base table's column,
            // so resolve slot ref to mv columns.
            tryToResolveRefToMVColumns(mvColumns, slotRef, mvTableName);
            return partitionByExpr;
        }
        return null;
    }

    public static Optional<Expr> analyzeMVRetentionCondition(ConnectContext connectContext,
                                                             MaterializedView mv,
                                                             Table refBaseTable,
                                                             String retentionCondition) {
        Expr retentionCondtiionExpr = null;
        try {
            retentionCondtiionExpr = SqlParser.parseSqlToExpr(retentionCondition, SqlModeHelper.MODE_DEFAULT);
        } catch (Exception e) {
            throw new SemanticException("Failed to parse retention condition: " + retentionCondition);
        }
        if (retentionCondtiionExpr == null) {
            return Optional.empty();
        }
        List<Field> fields = new ArrayList<>();
        mv.getBaseSchema().forEach(col ->
                fields.add(new Field(col.getName(), col.getType(), null, null)));
        Scope scope = new Scope(RelationId.anonymous(), new RelationFields(fields));
        ExpressionAnalyzer.analyzeExpression(retentionCondtiionExpr, new AnalyzeState(), scope, connectContext);
        Map<Expr, Expr> partitionByExprMap = getMVPartitionByExprToAdjustMap(null, mv);
        retentionCondtiionExpr = MaterializedViewAnalyzer.adjustWhereExprIfNeeded(partitionByExprMap, retentionCondtiionExpr,
                scope, connectContext);
        return Optional.of(retentionCondtiionExpr);
    }

    public static Optional<ScalarOperator> analyzeMVRetentionConditionOperator(ConnectContext connectContext,
                                                                               MaterializedView mv,
                                                                               Table refBaseTable,
                                                                               Optional<Expr> exprOpt) {
        if (exprOpt.isEmpty()) {
            return Optional.empty();
        }
        Expr retentionCondtiionExpr = exprOpt.get();
        ColumnRefFactory columnRefFactory = new ColumnRefFactory();
        List<ColumnRefOperator> columnRefOperators = mv.getBaseSchema()
                .stream()
                .map(col -> columnRefFactory.create(col.getName(), col.getType(), col.isAllowNull()))
                .collect(Collectors.toList());
        TableName tableName = new TableName(null, refBaseTable.getName());
        Scope scope = new Scope(RelationId.anonymous(), new RelationFields(
                columnRefOperators.stream()
                        .map(col -> new Field(col.getName(), col.getType(), tableName, null))
                        .collect(Collectors.toList())));
        ExpressionMapping expressionMapping = new ExpressionMapping(scope, columnRefOperators);
        // substitute generated column expr if whereExpr is a mv which contains iceberg transform expr.
        // translate whereExpr to scalarOperator and replace whereExpr's generatedColumnExpr to partition slotRef.
        ScalarOperator scalarOperator =
                SqlToScalarOperatorTranslator.translate(retentionCondtiionExpr, expressionMapping, Lists.newArrayList(),
                        columnRefFactory, connectContext, null,
                        null, null, false);
        if (scalarOperator == null) {
            return Optional.empty();
        }
        ScalarOperatorRewriter scalarOpRewriter = new ScalarOperatorRewriter();
        scalarOperator = scalarOpRewriter.rewrite(scalarOperator, DEFAULT_TYPE_CAST_RULE);
        return Optional.of(scalarOperator);
    }
}
