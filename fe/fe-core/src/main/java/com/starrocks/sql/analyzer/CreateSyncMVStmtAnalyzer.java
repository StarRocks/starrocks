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
import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.starrocks.authentication.AuthenticationMgr;
import com.starrocks.authorization.PrivilegeBuiltinConstants;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.Function;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.InternalCatalog;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.SqlFunction;
import com.starrocks.catalog.SyncMvDefinitionRecord;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.catalog.View;
import com.starrocks.catalog.combinator.AggStateUnionCombinator;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReport;
import com.starrocks.common.FeConstants;
import com.starrocks.persist.OriginStatementInfo;
import com.starrocks.planner.OlapTableSink;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.SimpleExecutor;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.mvpattern.MVColumnBitmapAggPattern;
import com.starrocks.sql.analyzer.mvpattern.MVColumnBitmapUnionPattern;
import com.starrocks.sql.analyzer.mvpattern.MVColumnHLLUnionPattern;
import com.starrocks.sql.analyzer.mvpattern.MVColumnOneChildPattern;
import com.starrocks.sql.analyzer.mvpattern.MVColumnPattern;
import com.starrocks.sql.analyzer.mvpattern.MVColumnPercentileUnionPattern;
import com.starrocks.sql.ast.AggregateType;
import com.starrocks.sql.ast.CreateSyncMVStmt;
import com.starrocks.sql.ast.JoinRelation;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.MVColumnItem;
import com.starrocks.sql.ast.OrderByElement;
import com.starrocks.sql.ast.OriginStatement;
import com.starrocks.sql.ast.ParseNode;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.Relation;
import com.starrocks.sql.ast.SelectListItem;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.TableRelation;
import com.starrocks.sql.ast.expression.CaseExpr;
import com.starrocks.sql.ast.expression.CaseWhenClause;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprToSql;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.FunctionParams;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.IsNullPredicate;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.Subquery;
import com.starrocks.sql.ast.expression.UserVariableExpr;
import com.starrocks.sql.ast.expression.VariableExpr;
import com.starrocks.sql.optimizer.rule.mv.MVUtils;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.type.AggStateDesc;
import com.starrocks.type.BitmapType;
import com.starrocks.type.FloatType;
import com.starrocks.type.HLLType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.PercentileType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.Type;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.StringJoiner;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

import static com.starrocks.sql.optimizer.rule.mv.MVUtils.MATERIALIZED_VIEW_NAME_PREFIX;

/**
 * Analyzer for {@link CreateSyncMVStmt}.
 * Follows the same static-method pattern as {@link CreateTableAnalyzer}.
 */
public class CreateSyncMVStmtAnalyzer {

    private static final Logger LOG = LogManager.getLogger(CreateSyncMVStmtAnalyzer.class);

    public static final Map<String, MVColumnPattern> FN_NAME_TO_PATTERN;

    static {
        FN_NAME_TO_PATTERN = Maps.newHashMap();
        FN_NAME_TO_PATTERN.put(AggregateType.SUM.name().toLowerCase(),
                new MVColumnOneChildPattern(AggregateType.SUM.name().toLowerCase()));
        FN_NAME_TO_PATTERN.put(AggregateType.MIN.name().toLowerCase(),
                new MVColumnOneChildPattern(AggregateType.MIN.name().toLowerCase()));
        FN_NAME_TO_PATTERN.put(AggregateType.MAX.name().toLowerCase(),
                new MVColumnOneChildPattern(AggregateType.MAX.name().toLowerCase()));
        FN_NAME_TO_PATTERN.put(FunctionSet.COUNT, new MVColumnOneChildPattern(FunctionSet.COUNT));
        FN_NAME_TO_PATTERN.put(FunctionSet.BITMAP_UNION, new MVColumnBitmapUnionPattern());
        FN_NAME_TO_PATTERN.put(FunctionSet.BITMAP_AGG, new MVColumnBitmapAggPattern());
        FN_NAME_TO_PATTERN.put(FunctionSet.HLL_UNION, new MVColumnHLLUnionPattern());
        FN_NAME_TO_PATTERN.put(FunctionSet.PERCENTILE_UNION, new MVColumnPercentileUnionPattern());
    }

    /**
     * Analyzes the statement as its definition is analyzed whenever the MV is restored: with compile-time session
     * variable defaults (keeping the session catalog) and the sql_mode the statement was parsed with, and with the
     * table's database as the current database, so functions resolve where the table is. The definition derived
     * from the statement by {@link #resolveForCreate} must give the same columns; its expressions and WHERE are
     * the ones the MV keeps.
     */
    public static void analyze(CreateSyncMVStmt stmt, ConnectContext context) {
        QueryStatement queryStatement = stmt.getQueryStatement();
        boolean isLogicalSinkMv = stmt.getToTableRef() != null;
        if (!isLogicalSinkMv && queryStatement.getQueryRelation() instanceof SelectRelation selectRelation) {
            List<Expr> parsedExprs = selectRelation.getSelectList().getItems().stream().map(SelectListItem::getExpr)
                    .filter(Objects::nonNull).collect(Collectors.toList());
            if (selectRelation.hasWhereClause()) {
                parsedExprs.add(selectRelation.getWhereClause());
            }
            rejectUnsupportedForms(parsedExprs);
        }

        SessionVariable sessionVariable = context.getSessionVariable();
        String database = context.getDatabase();
        SessionVariable definitionVariable = new SessionVariable();
        definitionVariable.setCatalog(sessionVariable.getCatalog());
        definitionVariable.setSqlMode(stmt.getSqlMode());
        OlapTable table;
        try {
            context.setSessionVariable(definitionVariable);
            String tableDatabase = fromDatabase(queryStatement);
            if (!Strings.isNullOrEmpty(tableDatabase)) {
                context.setDatabase(tableDatabase);
            }
            table = analyzeStatement(stmt, context);
        } finally {
            context.setSessionVariable(sessionVariable);
            context.setDatabase(database);
        }
        if (isLogicalSinkMv) {
            // It has no columns of its own: its query is planned at insert time from the define SQL.
            return;
        }

        SyncMvResolution resolution = resolveForCreate(stmt.getOrigStmt(), stmt.getSqlMode(), table.getBaseSchema(),
                stmt.getDBName());
        if (!resolution.isResolvable()) {
            throw new SemanticException("The synchronous materialized view definition cannot be derived from its "
                    + "statement: " + resolution.getError());
        }
        List<MVColumnItem> items = stmt.getMVColumnItemList();
        List<MVColumnItem> resolvedItems = resolution.getItems();
        if (items.size() != resolvedItems.size()) {
            throw new SemanticException(String.format("The synchronous materialized view definition derived from "
                    + "its statement has %d columns instead of %d", resolvedItems.size(), items.size()));
        }
        for (int i = 0; i < items.size(); i++) {
            MVColumnItem item = items.get(i);
            MVColumnItem resolved = resolvedItems.get(i);
            String type = SyncMvDefinitionRecord.recordedType(item.getType());
            String resolvedType = SyncMvDefinitionRecord.recordedType(resolved.getType());
            if (!item.getName().equalsIgnoreCase(resolved.getName()) || !type.equals(resolvedType)
                    || item.isAllowNull() != resolved.isAllowNull()) {
                throw new SemanticException(String.format("Column %s %s%s of the synchronous materialized view "
                                + "is derived from its statement as %s %s%s", item.getName(), type,
                        item.isAllowNull() ? "" : " NOT NULL", resolved.getName(), resolvedType,
                        resolved.isAllowNull() ? "" : " NOT NULL"));
            }
            // The query rewrite reads the statement as analyzed here, where a name can also find a hidden column of
            // another view, and the load computes the derived expression.
            checkSameColumnsRead("Column " + item.getName(), item.getDefineExpr(), resolved.getDefineExpr());
            item.setDefineExpr(resolved.getDefineExpr());
        }
        checkSameColumnsRead("The WHERE clause",
                ((SelectRelation) stmt.getQueryStatement().getQueryRelation()).getPredicate(),
                resolution.getWhereClause());
        stmt.setWhereClause(resolution.getWhereClause());
    }

    private static void checkSameColumnsRead(String reader, @Nullable Expr analyzed, @Nullable Expr derived) {
        Set<String> analyzedColumns = columnsRead(analyzed);
        Set<String> derivedColumns = columnsRead(derived);
        if (!analyzedColumns.equals(derivedColumns)) {
            throw new SemanticException(String.format("%s of the synchronous materialized view reads columns %s, but "
                    + "its definition derived from the statement reads %s", reader, analyzedColumns, derivedColumns));
        }
    }

    // A struct field is named like a column whose name has a dot, such as the column of another view aliased `st.a`.
    private static Set<String> columnsRead(@Nullable Expr expr) {
        Set<String> names = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
        if (expr != null) {
            ExprUtils.collectAllSlotRefs(expr).forEach(slot -> names.add(ExprUtils.isStructFieldAccess(slot)
                    ? "struct field " + slot.getColumnName() : slot.getColumnName()));
        }
        return names;
    }

    // The database FROM names, if any, before the statement is analyzed.
    @Nullable
    private static String fromDatabase(QueryStatement queryStatement) {
        if (queryStatement.getQueryRelation() instanceof SelectRelation selectRelation
                && selectRelation.getRelation() instanceof TableRelation tableRelation) {
            return tableRelation.getName().getDb();
        }
        return null;
    }

    // Analyzes the statement in the context it is given and returns its base table.
    private static OlapTable analyzeStatement(CreateSyncMVStmt stmt, ConnectContext context) {
        QueryStatement queryStatement = stmt.getQueryStatement();
        Analyzer.analyze(queryStatement, context);
        verifyNoAIFunctions(queryStatement);
        // A synchronous materialized view is built from, and maintained for, all tablets of its base table.
        AnalyzerUtils.findTabletClause(queryStatement).ifPresent(clause -> {
            throw new SemanticException("Do not support create synchronous materialized view with %s", clause);
        });

        boolean hasTemporaryTable = AnalyzerUtils.hasTemporaryTables(queryStatement);
        if (hasTemporaryTable) {
            throw new SemanticException(("Materialized view can't base on temporary table"));
        }

        // forbid explain query
        if (queryStatement.isExplain()) {
            throw new IllegalArgumentException("Creating materialized view does not support explain query");
        }

        if (!(queryStatement.getQueryRelation() instanceof SelectRelation)) {
            throw new SemanticException("Materialized view query statement only supports a single query blocks");
        }

        Map<TableName, Table> tables = AnalyzerUtils.collectAllTableAndViewWithAlias(queryStatement);
        boolean isLogicalSinkMv = stmt.getToTableRef() != null;
        if (tables.size() != 1 && !isLogicalSinkMv) {
            throw new UnsupportedMVException("The materialized view only supports one table in from clause.");
        }
        // CK-compatible logical-sink (TO-table) MV may join dimension tables. Per ClickHouse semantics the
        // base (load-trigger) table is the LEFTMOST table in the FROM clause; every other joined table is a
        // read-only, insert-time dimension snapshot. Pick the base accordingly; single-table MVs (incl. all
        // rollup MVs) keep the sole table.
        Table table;
        TableName tableName;
        if (isLogicalSinkMv && tables.size() != 1) {
            Relation leftmost = ((SelectRelation) queryStatement.getQueryRelation()).getRelation();
            while (leftmost instanceof JoinRelation) {
                leftmost = ((JoinRelation) leftmost).getLeft();
            }
            if (!(leftmost instanceof TableRelation)) {
                throw new UnsupportedMVException("logical-sink MV: the leftmost FROM item must be a base table (got "
                        + leftmost.getClass().getSimpleName() + ")");
            }
            table = ((TableRelation) leftmost).getTable();
            tableName = ((TableRelation) leftmost).getName();
        } else {
            Map.Entry<TableName, Table> entry = tables.entrySet().iterator().next();
            table = entry.getValue();
            tableName = entry.getKey();
        }

        // SyncMV doesn't support mv's database is different from table's db.
        if (stmt.getMvTableRef() != null && !Strings.isNullOrEmpty(stmt.getMvTableRef().getDbName()) &&
                !stmt.getMvTableRef().getDbName().equalsIgnoreCase(tableName.getDb())) {
            throw new UnsupportedMVException(
                    String.format("Creating materialized view does not support: MV's db %s is different " +
                            "from table's db %s", stmt.getMvTableRef().getDbName(), tableName.getDb()));
        }

        if (table instanceof View) {
            // Only in order to make the error message keep compatibility
            throw new SemanticException("Do not support alter non-OLAP table[" + table.getName() + "]");
        } else if (!(table instanceof OlapTable)) {
            throw new UnsupportedMVException("The materialized view only support olap table.");
        }

        stmt.setBaseIndexName(table.getName());
        stmt.setDBName(tableName.getDb());

        // CK-compatible `... TO <target>` logical-sink MV: skip rollup-specific analysis (column items,
        // keys type, order by). The target is a pre-existing table validated at create time.
        if (stmt.getToTableRef() != null) {
            SelectRelation toSelectRelation = (SelectRelation) queryStatement.getQueryRelation();
            if (toSelectRelation.hasWhereClause()) {
                stmt.setWhereClause(toSelectRelation.getWhereClause());
            }
            stmt.setDefineSql(AstToSQLBuilder.toSQL(queryStatement));
            // Fail-fast: validate the MV SELECT against the target schema at CREATE time. A mismatch left for
            // insert time would otherwise fail every INSERT into the base table.
            String toDbName = Strings.isNullOrEmpty(stmt.getToTableRef().getDbName())
                    ? tableName.getDb() : stmt.getToTableRef().getDbName();
            Table toTable = GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable(toDbName, stmt.getToTableRef().getTableName());
            // Single-table transform MVs are fail-fast validated against the target schema here. JOIN MVs are
            // validated by the planner when the branch sub-plan is built (the sink-expr validator is single-table).
            if (toTable instanceof OlapTable && tables.size() == 1) {
                OlapTableSink.validateLogicalSinkTarget(stmt.getDefineSql(), (OlapTable) toTable,
                        context.getSessionVariable());
            }
            return (OlapTable) table;
        }

        SelectRelation selectRelation = ((SelectRelation) queryStatement.getQueryRelation());
        if (!(selectRelation.getRelation() instanceof TableRelation)) {
            throw new UnsupportedMVException("Materialized view query statement only support direct query from table.");
        }
        int beginIndexOfAggregation = genColumnAndSetIntoStmt(context, stmt, table, selectRelation);
        if (selectRelation.isDistinct() || selectRelation.hasAggregation()) {
            stmt.setMvKeysType(KeysType.AGG_KEYS);
        }
        if (selectRelation.hasHavingClause()) {
            throw new UnsupportedMVException("The having clause is not supported in add materialized view clause, expr:"
                    + ExprToSql.toSql(selectRelation.getHavingClause()));
        }
        analyzeOrderByClause(stmt, selectRelation, beginIndexOfAggregation);
        if (selectRelation.hasLimit()) {
            throw new UnsupportedMVException("The limit clause is not supported in add materialized view clause, expr:"
                    + " limit " + selectRelation.getLimit());
        }
        final String countPrefix = MATERIALIZED_VIEW_NAME_PREFIX + FunctionSet.COUNT + "_";
        for (MVColumnItem mvColumnItem : stmt.getMVColumnItemList()) {
            if (!stmt.isReplay() && mvColumnItem.isKey() && !mvColumnItem.getType().canBeMVKey()) {
                throw new UnsupportedMVException(
                        String.format("Invalid data type of materialized key column '%s': '%s'",
                                mvColumnItem.getName(), mvColumnItem.getType()));
            }
            if (mvColumnItem.getName().startsWith(countPrefix)
                    && ((OlapTable) table).getKeysType().isAggregationFamily()) {
                throw new UnsupportedMVException(
                        "Aggregate type table do not support count function in materialized view");
            }
        }
        return (OlapTable) table;
    }

    /** Rollup jobs evaluate scalar expressions without the AIProject operator required by AI functions. */
    private static void verifyNoAIFunctions(ParseNode node) {
        if (ResolvedAIFunctionDetector.contains(node)) {
            throw new SemanticException("Synchronous materialized view expressions cannot contain AI functions", node.getPos());
        }
    }

    /**
     * Builds the fixed context that analyzes synchronous materialized view definitions: compile-time session
     * variable defaults with {@code sqlMode}, materialized view rewrite off, {@code dbName} as the current database,
     * and the identity of {@code caller}, or ROOT where no user is involved. FE metadata functions and presigned
     * functions do not resolve in it.
     */
    public static ConnectContext buildDefinitionContext(long sqlMode, @Nullable String dbName,
                                                        @Nullable ConnectContext caller) {
        ConnectContext context = ConnectContext.buildInner();
        SessionVariable sessionVariable = new SessionVariable();
        sessionVariable.setSqlMode(sqlMode);
        sessionVariable.setEnableMaterializedViewRewrite(false);
        context.setSessionVariable(sessionVariable);
        if (caller != null) {
            SimpleExecutor.inheritIdentity(context, caller);
        } else {
            context.setQualifiedUser(AuthenticationMgr.ROOT_USER);
            context.setCurrentUserIdentity(UserIdentity.ROOT);
            context.setCurrentRoleIds(Sets.newHashSet(PrivilegeBuiltinConstants.ROOT_ROLE_ID));
        }
        if (dbName != null) {
            context.setDatabase(dbName);
        }
        context.setSyncMvDefinitionContext(true);
        return context;
    }

    /**
     * The context of {@link #buildDefinitionContext(long, String, ConnectContext)} for the synchronous materialized
     * view with index meta {@code meta}: its recorded sql_mode, or {@code MODE_DEFAULT} without a definition record,
     * and its database.
     */
    public static ConnectContext buildDefinitionContext(MaterializedIndexMeta meta, @Nullable ConnectContext caller) {
        SyncMvDefinitionRecord record = meta.getSyncMvRecord();
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(meta.getDbId());
        return buildDefinitionContext(record == null ? SqlModeHelper.MODE_DEFAULT : record.getSqlMode(),
                db == null ? null : db.getFullName(), caller);
    }

    /**
     * Derives the definition of a synchronous materialized view being restored (image load, journal replay,
     * recovery, restore jobs) from its CREATE statement, analyzed as ROOT against {@code sourceSchema} in the
     * context of {@link #buildDefinitionContext}. Binding never looks up the table, so renaming it does not matter.
     *
     * <p>With a definition record the statement is parsed with the recorded sql_mode. Without one (MVs created
     * before records existed), {@code viewDefineSql} is tried first and then the statement parsed with
     * {@code MODE_DEFAULT}, the latter only if no sql_mode flag that changes parsing changes its select items or
     * WHERE. Such a candidate stands for the MV only if it maps onto {@code mvSchema} with no missing column, and
     * matches it if it also gives each derived non-aggregate column the type it has. A matching {@code viewDefineSql}
     * is the definition. Otherwise the statement, if it matches, or else the first candidate that stands for the MV
     * is, marked as a changed definition: query rewrite reads {@code viewDefineSql}, and loads computed the view with
     * it after a restart, so neither can be trusted when it does not match.
     *
     * <p>A non-aggregate item that no longer analyzes, for example because its source column was dropped, is
     * skipped when {@code mvSchema} has no column for it. Never throws: a failure yields an unresolvable result.
     */
    public static SyncMvResolution resolve(OriginStatementInfo statement, @Nullable String viewDefineSql,
                                           @Nullable SyncMvDefinitionRecord record, List<Column> sourceSchema,
                                           List<Column> mvSchema, @Nullable String dbName) {
        try {
            if (record != null) {
                long sqlMode = record.getSqlMode();
                return resolveCandidate(() -> parseCreateStatement(statement.originStmt, statement.idx, sqlMode),
                        sqlMode, dbName, null, sourceSchema, mvSchema);
            }
            List<String> errors = Lists.newArrayList();
            SyncMvResolution fromViewDefineSql = null;
            if (!Strings.isNullOrEmpty(viewDefineSql)) {
                fromViewDefineSql = legacyCandidate("viewDefineSql", resolveCandidate(() -> new CreateSyncMVStmt(null,
                                (QueryStatement) SqlParser.parseSingleStatement(viewDefineSql, SqlModeHelper.MODE_DEFAULT),
                                null), SqlModeHelper.MODE_DEFAULT, dbName, null, sourceSchema, mvSchema),
                        sourceSchema, mvSchema, errors);
                if (fromViewDefineSql != null && fromViewDefineSql.getDefinitionChange() == null) {
                    return fromViewDefineSql;
                }
            }
            SyncMvResolution fromStatement = legacyCandidate("statement",
                    resolveCandidate(() -> parseUnambiguousStatement(statement), SqlModeHelper.MODE_DEFAULT, dbName,
                            null, sourceSchema, mvSchema), sourceSchema, mvSchema, errors);
            if (fromStatement != null && fromStatement.getDefinitionChange() == null) {
                return Strings.isNullOrEmpty(viewDefineSql) ? fromStatement : fromStatement.withDefinitionChange(
                        "the definition stored for query rewrite no longer matches it; rebuild the materialized view");
            }
            SyncMvResolution changed = fromViewDefineSql != null ? fromViewDefineSql : fromStatement;
            return changed != null ? changed : SyncMvResolution.unresolvable(String.join("; ", errors));
        } catch (Exception e) {
            return SyncMvResolution.unresolvable(messageOf(e));
        }
    }

    /**
     * Derives the definition of a synchronous materialized view being created from its statement, in the context of
     * {@link #buildDefinitionContext} with the identity of the creating session. Every item must analyze, and the
     * checks that only CREATE applies are run. Never throws: a failure yields an unresolvable result.
     */
    public static SyncMvResolution resolveForCreate(OriginStatement statement, long sqlMode,
                                                    List<Column> sourceSchema, String dbName) {
        return resolveCandidate(() -> parseCreateStatement(statement.originStmt, statement.idx, sqlMode), sqlMode,
                dbName, ConnectContext.get(), sourceSchema, null);
    }

    // Analyzes one candidate text in a fixed context; a restore when mvSchema is given.
    private static SyncMvResolution resolveCandidate(Supplier<CreateSyncMVStmt> parser, long sqlMode,
                                                     @Nullable String dbName, @Nullable ConnectContext caller,
                                                     List<Column> sourceSchema, @Nullable List<Column> mvSchema) {
        try {
            ConnectContext context = buildDefinitionContext(sqlMode, dbName, caller);
            // A dictionary is not refreshed yet when the image loads.
            context.setSkipDictionaryStateCheck(mvSchema != null);
            try (var guard = context.bindScope()) {
                return analyzeDefinition(context, parser.get(), dbName, sourceSchema, mvSchema);
            }
        } catch (Exception e) {
            return SyncMvResolution.unresolvable(messageOf(e));
        } catch (StackOverflowError e) {
            // For example a SQL function that was replaced by one calling itself.
            return SyncMvResolution.unresolvable("the definition nests too deeply to analyze");
        }
    }

    private static SyncMvResolution analyzeDefinition(ConnectContext context, CreateSyncMVStmt stmt,
                                                      @Nullable String dbName, List<Column> sourceSchema,
                                                      @Nullable List<Column> mvSchema) {
        boolean restore = mvSchema != null;
        if (!(stmt.getQueryStatement().getQueryRelation() instanceof SelectRelation selectRelation)
                || !(selectRelation.getRelation() instanceof TableRelation tableRelation)) {
            throw new UnsupportedMVException("Materialized view query statement only support direct query from table.");
        }
        List<SelectListItem> selectItems = selectRelation.getSelectList().getItems();
        List<Expr> parsedExprs = selectItems.stream().map(SelectListItem::getExpr).collect(Collectors.toList());
        if (selectRelation.hasWhereClause()) {
            parsedExprs.add(selectRelation.getWhereClause());
        }
        rejectUnsupportedForms(parsedExprs);

        // Bind columns to the source schema under the name the parsed FROM gives the table.
        TableName qualifier = tableRelation.getResolveTableName();
        if (qualifier.getCatalog() == null || qualifier.getDb() == null) {
            qualifier = new TableName(qualifier.getCatalog() == null ? InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME
                    : qualifier.getCatalog(), qualifier.getDb() == null ? dbName : qualifier.getDb(),
                    qualifier.getTbl(), qualifier.getPos());
        }
        Scope scope = sourceScope(qualifier, sourceSchema);
        selectRelation.accept(new QueryAnalyzer.RewriteAliasVisitor(scope, context), null);
        Iterator<SelectListItem> iterator = selectItems.iterator();
        while (iterator.hasNext()) {
            SelectListItem item = iterator.next();
            try {
                ExpressionAnalyzer.analyzeExpression(item.getExpr(), new AnalyzeState(), scope, context);
                SyncMvResolution.checkAllowedFunctions(item.getExpr());
            } catch (RuntimeException e) {
                if (!restore || !isDroppedItem(item, qualifier, mvSchema)) {
                    throw e;
                }
                iterator.remove();
            }
        }
        Expr predicate = null;
        if (selectRelation.hasWhereClause()) {
            AnalyzeState analyzeState = new AnalyzeState();
            new SelectAnalyzer(context).analyzeWhere(selectRelation.getWhereClause(), analyzeState, scope);
            predicate = analyzeState.getPredicate();
            SyncMvResolution.checkAllowedFunctions(predicate);
        }

        stmt.setIsReplay(restore);
        genColumnAndSetIntoStmt(context, stmt, null, selectRelation);
        List<MVColumnItem> items = stmt.getMVColumnItemList();
        analyzeExprWithTableAlias(context, qualifier, sourceSchema, items);
        for (MVColumnItem item : items) {
            AnalyzerUtils.verifyNoAggregateFunctions(item.getDefineExpr(), "Synchronous materialized view definition");
        }
        return SyncMvResolution.resolved(items, predicate);
    }

    private static CreateSyncMVStmt parseCreateStatement(String text, int idx, long sqlMode) {
        return (CreateSyncMVStmt) SqlParser.parse(text, sqlMode).get(idx);
    }

    // The statement of an MV without a definition record, parsed with MODE_DEFAULT, provided that the sql_mode
    // flags that change parsing do not change its select items or WHERE.
    private static CreateSyncMVStmt parseUnambiguousStatement(OriginStatementInfo statement) {
        CreateSyncMVStmt parsed = parseCreateStatement(statement.originStmt, statement.idx, SqlModeHelper.MODE_DEFAULT);
        CreateSyncMVStmt alternative = parseCreateStatement(statement.originStmt, statement.idx,
                SqlModeHelper.MODE_PIPES_AS_CONCAT | SqlModeHelper.MODE_DOUBLE_LITERAL);
        if (!shapeOf(parsed).equals(shapeOf(alternative))) {
            throw new SemanticException("The statement reads differently under other sql_mode values, "
                    + "and the sql_mode it was created with is not recorded");
        }
        return parsed;
    }

    // Node classes, and literal types, of the select items and WHERE, in pre-order.
    private static List<String> shapeOf(CreateSyncMVStmt stmt) {
        List<String> shape = Lists.newArrayList();
        if (stmt.getQueryStatement().getQueryRelation() instanceof SelectRelation selectRelation) {
            selectRelation.getSelectList().getItems().forEach(item -> addShape(item.getExpr(), shape));
            addShape(selectRelation.getWhereClause(), shape);
        }
        return shape;
    }

    private static List<String> shapeOf(Expr expr) {
        List<String> shape = Lists.newArrayList();
        addShape(expr, shape);
        return shape;
    }

    private static void addShape(@Nullable Expr expr, List<String> shape) {
        if (expr == null) {
            shape.add("null");
            return;
        }
        String node = expr.getClass().getSimpleName();
        shape.add(expr instanceof LiteralExpr literal ? node + ":" + expr.getType() + ":" + literal.getStringValue()
                : node);
        expr.getChildren().forEach(child -> addShape(child, shape));
        // The analyzed body of a SQL function is not a child, and reads its literals in the caller's sql_mode.
        if (expr instanceof FunctionCallExpr call && call.getFn() instanceof SqlFunction sqlFunction) {
            addShape(sqlFunction.getAnalyzeExpr(), shape);
        }
    }

    // A candidate of an MV without a definition record as it stands for the MV: marked as a changed definition with the
    // first type it changes, if any. Null, with the reason added to errors, if it cannot stand for the MV.
    @Nullable
    private static SyncMvResolution legacyCandidate(String label, SyncMvResolution resolution,
                                                    List<Column> sourceSchema, List<Column> mvSchema,
                                                    List<String> errors) {
        if (!resolution.isResolvable()) {
            errors.add(label + ": " + resolution.getError());
            return null;
        }
        SyncMvResolution.Mapping mapping = resolution.mapTo(mvSchema, sourceSchema);
        if (!mapping.getMissingColumns().isEmpty()) {
            errors.add(label + ": no definition for columns " + mapping.getMissingColumns());
            return null;
        }
        Map<String, MVColumnItem> itemsByName = Maps.newTreeMap(String.CASE_INSENSITIVE_ORDER);
        resolution.getItems().forEach(item -> itemsByName.put(item.getName(), item));
        for (Column column : mvSchema) {
            if (!mapping.getExprs().containsKey(column.getName())) {
                continue;
            }
            MVColumnItem item = itemsByName.get(Column.removeNamePrefix(column.getName()));
            if (item.getAggregationType() != null) {
                continue;
            }
            String columnType = SyncMvDefinitionRecord.recordedType(column.getType());
            String itemType = SyncMvDefinitionRecord.recordedType(item.getType());
            if (!columnType.equals(itemType)) {
                return resolution.withDefinitionChange(
                        SyncMvResolution.typeChangeReason(column.getName(), columnType, itemType));
            }
        }
        return resolution;
    }

    private static void rejectUnsupportedForms(List<Expr> exprs) {
        for (Expr expr : exprs) {
            if (expr.contains(Subquery.class)) {
                throw new SemanticException(
                        "Subqueries are not supported in a synchronous materialized view definition", expr.getPos());
            }
            if (expr.contains(UserVariableExpr.class) || expr.contains(VariableExpr.class)) {
                throw new SemanticException(
                        "Variables are not supported in a synchronous materialized view definition", expr.getPos());
            }
        }
    }

    // Whether an item that does not analyze at restore can be left out: it is not an aggregate and the MV has no
    // column for it (a bare column reference produces a column of that name, an aliased expression or struct field
    // mv_<alias>).
    private static boolean isDroppedItem(SelectListItem item, TableName table, List<Column> mvSchema) {
        String columnName;
        if (item.getExpr() instanceof SlotRef slotRef && !namesStructField(slotRef, table)) {
            columnName = slotRef.getColumnName();
        } else if (item.getAlias() != null && !isAggregateCall(item.getExpr())) {
            columnName = MVUtils.getMVColumnName(item.getAlias());
        } else {
            return false;
        }
        return mvSchema.stream().noneMatch(column -> Column.removeNamePrefix(column.getName())
                .equalsIgnoreCase(columnName));
    }

    // Decided by the parsed name, since the reference did not analyze: a qualifier other than the table names a struct
    // column.
    private static boolean namesStructField(SlotRef slotRef, TableName table) {
        if (slotRef.getQualifiedName() == null || slotRef.getQualifiedName().getParts().size() == 1) {
            return false;
        }
        TableName prefix = slotRef.getTblNameWithoutAnalyzed();
        return prefix == null || !prefix.getTbl().equalsIgnoreCase(table.getTbl());
    }

    // Decided by name, since the call did not analyze: a builtin aggregate or an aggregate state union.
    private static boolean isAggregateCall(Expr expr) {
        if (!(expr instanceof FunctionCallExpr call)) {
            return false;
        }
        String name = call.getFunctionName().toLowerCase();
        return ExprUtils.isAggregateFunction(name) || name.endsWith(FunctionSet.AGG_STATE_UNION_SUFFIX);
    }

    private static String messageOf(Exception e) {
        return e.getMessage() != null ? e.getMessage() : e.toString();
    }

    private static void analyzeExprWithTableAlias(ConnectContext context,
                                                  TableName qualifier,
                                                  List<Column> sourceSchema,
                                                  List<MVColumnItem> mvColumnItems) {
        // sourceScope must be set null tableName for its Field in RelationFields
        // because we hope slotRef can not be resolved in sourceScope but can be
        // resolved in outputScope to force to replace the node using outputExprs.
        Scope scope = sourceScope(qualifier, sourceSchema);
        SelectAnalyzer.SlotRefTableNameCleaner visitor = new SelectAnalyzer.SlotRefTableNameCleaner(scope, context);
        for (MVColumnItem mvColumnItem : mvColumnItems) {
            Expr expr = mvColumnItem.getDefineExpr();
            if (expr == null) {
                continue;
            }
            // to not disturb queryStatement, clone the expr
            Expr cloned = expr.clone();
            cloned.accept(visitor, null);
            ExpressionAnalyzer.analyzeExpression(cloned, new AnalyzeState(), scope, context);
            mvColumnItem.setDefineExpr(cloned);
        }
    }

    // One visible field per source column, named without the shadow prefix and with the column's nullability.
    private static Scope sourceScope(TableName qualifier, List<Column> sourceSchema) {
        return new Scope(RelationId.anonymous(), new RelationFields(sourceSchema.stream()
                .map(col -> new Field(Column.removeNamePrefix(col.getName()), col.getType(), qualifier, null, true,
                        col.isAllowNull()))
                .collect(Collectors.toList())));
    }

    // A null table skips the check against the table's full schema.
    private static int genColumnAndSetIntoStmt(ConnectContext context,
                                               CreateSyncMVStmt stmt,
                                               @Nullable Table table,
                                               SelectRelation selectRelation) {
        List<MVColumnItem> mvColumnItemList = Lists.newArrayList();

        boolean meetAggregate = false;
        // Column names are case-insensitive.
        Set<String> mvColumnNameSet = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
        int beginIndexOfAggregation = -1;
        StringJoiner joiner = new StringJoiner(", ", "[", "]");

        List<SelectListItem> selectListItems = selectRelation.getSelectList().getItems();
        // NOTE: To support complex expression in single table sync MV, convert the expression into:
        // - for aggregate function: mv_ + agg_function_name + base_expression
        // - for non-aggregate function: mv_ + base_expression
        // base_expression now uses Expr.toSQL() as its name.
        for (int i = 0; i < selectListItems.size(); ++i) {
            SelectListItem selectListItem = selectListItems.get(i);
            if (selectListItem.isStar()) {
                throw new UnsupportedMVException(
                        "The materialized view currently does not support * in select statement");
            }
            Expr selectListItemExpr = selectListItem.getExpr();
            Type outputType = selectListItemExpr.getType();
            if (outputType.isGeoType() || outputType.hasNestedGeoType()) {
                throw new SemanticException(
                        "GEOGRAPHY/GEOMETRY types are not supported as synchronous materialized view columns",
                        selectListItemExpr.getPos());
            }
            List<SlotRef> slots = Lists.newArrayList();
            selectListItemExpr.collect(SlotRef.class, slots);
            if (!stmt.isReplay()) {
                if (slots.size() == 0) {
                    throw new UnsupportedMVException(String.format("The materialized view currently does not support " +
                            "const expr in select " + "statement: {}", ExprToSql.toMySql(selectListItemExpr)));
                }
            }
            MVColumnItem mvColumnItem;
            if (selectListItemExpr instanceof FunctionCallExpr
                    && ((FunctionCallExpr) selectListItemExpr).isAggregateFunction()) {
                // Aggregate Function must match pattern.
                FunctionCallExpr functionCallExpr = (FunctionCallExpr) selectListItemExpr;
                String functionName = functionCallExpr.getFunctionName().toLowerCase();
                // current version not support count(distinct) function in creating materialized view
                if (!stmt.isReplay() && functionCallExpr.isDistinct()) {
                    throw new UnsupportedMVException(
                            "Materialized view does not support distinct function " + ExprToSql.toSql(functionCallExpr));
                }
                if (!FN_NAME_TO_PATTERN.containsKey(functionName)) {
                    // eg: avg_union(avg_state(xxx))
                } else {
                    MVColumnPattern mvColumnPattern = FN_NAME_TO_PATTERN.get(functionName);
                    if (mvColumnPattern == null) {
                        throw new UnsupportedMVException(
                                "Materialized view does not support function:%s, supported functions are: %s",
                                ExprToSql.toSql(functionCallExpr), FN_NAME_TO_PATTERN.keySet());
                    }
                    if (!mvColumnPattern.match(functionCallExpr)) {
                        throw new UnsupportedMVException(
                                "The function " + functionName + " must match pattern:" + mvColumnPattern);
                    }
                }
                if (beginIndexOfAggregation == -1) {
                    beginIndexOfAggregation = i;
                }
                meetAggregate = true;

                mvColumnItem = buildAggColumnItem(context, stmt.isReplay(), selectListItem, slots);
                if (!mvColumnNameSet.add(mvColumnItem.getName())) {
                    ErrorReport.reportSemanticException(ErrorCode.ERR_DUP_FIELDNAME, mvColumnItem.getName());
                }
                mvColumnItemList.add(mvColumnItem);
            } else {
                if (meetAggregate) {
                    throw new UnsupportedMVException("Any single column should be before agg column. " +
                            "Column %s at wrong location", ExprToSql.toMySql(selectListItemExpr));
                }
                // NOTE: If `selectListItemExpr` contains aggregate function, we can not support it.
                if (ExprUtils.containsAggregate(selectListItemExpr)) {
                    throw new UnsupportedMVException("Aggregate function with function expr is not supported yet",
                            ExprToSql.toMySql(selectListItemExpr));
                }

                mvColumnItem = buildNonAggColumnItem(selectListItem, slots);
                if (!mvColumnNameSet.add(mvColumnItem.getName())) {
                    ErrorReport.reportSemanticException(ErrorCode.ERR_DUP_FIELDNAME, mvColumnItem.getName());
                }

                mvColumnItemList.add(mvColumnItem);
                joiner.add(ExprToSql.toSql(selectListItemExpr));
            }
            if (table == null) {
                continue;
            }
            // MVs sharing a derived column name share one load expression, so the expressions must agree, literal
            // kinds and values included: the same text reads differently under another sql_mode, and the text is
            // compared without case.
            Column existed = table.getFullSchema().stream()
                    .filter(column -> column.getName().equalsIgnoreCase(mvColumnItem.getName()))
                    .findFirst().orElse(null);
            if (existed != null) {
                Expr existedDefinedExpr = existed.getDefineExpr();
                if (existedDefinedExpr == null && ((OlapTable) table).getBaseColumn(existed.getName()) == null) {
                    throw new UnsupportedMVException(String.format("The mv column %s has already existed in the "
                            + "table's full schema as a column of a synchronous materialized view that is not "
                            + "available", mvColumnItem.getName()));
                }
                if (existedDefinedExpr != null && (!ExprToSql.toSqlWithoutTbl(existedDefinedExpr)
                        .equalsIgnoreCase(ExprToSql.toSqlWithoutTbl(mvColumnItem.getDefineExpr()))
                        || !shapeOf(existedDefinedExpr).equals(shapeOf(mvColumnItem.getDefineExpr())))) {
                    throw new UnsupportedMVException(
                            String.format("The mv column %s has already existed in the table's full " +
                                            "schema, old expr: %s, new expr: %s", selectListItem.getAlias(),
                                    ExprToSql.toSqlWithoutTbl(existedDefinedExpr),
                                    ExprToSql.toSqlWithoutTbl(mvColumnItem.getDefineExpr())));
                }
                // The load writes the shared slot into every view as it is: by the exact name, and with one type.
                if (existedDefinedExpr != null && (!existed.getName().equals(mvColumnItem.getName())
                        || !SyncMvDefinitionRecord.recordedType(existed.getType())
                        .equals(SyncMvDefinitionRecord.recordedType(mvColumnItem.getType())))) {
                    throw new UnsupportedMVException(String.format("The mv column %s has already existed in the "
                                    + "table's full schema as %s %s; use another alias", mvColumnItem.getName(),
                            existed.getName(), SyncMvDefinitionRecord.recordedType(existed.getType())));
                }
            }
        }
        if (beginIndexOfAggregation == 0) {
            throw new UnsupportedMVException("Only %s found in the select list. " +
                    "Please add group by clause and at least one group by column in the select list", joiner);
        }
        stmt.setMvColumnItemList(mvColumnItemList);
        return beginIndexOfAggregation;
    }

    // Convert non-aggregate function to MVColumn
    // A reference to a source column itself. A struct field is read like any other expression: its column must not
    // take the name the field is read by, or that name would become ambiguous in queries on the base table.
    private static boolean isColumnReference(Expr expr) {
        return expr instanceof SlotRef slot && !ExprUtils.isStructFieldAccess(slot);
    }

    private static MVColumnItem buildNonAggColumnItem(SelectListItem selectListItem,
                                                      List<SlotRef> baseSlotRefs) throws SemanticException {
        Expr defineExpr = selectListItem.getExpr();
        Type type = defineExpr.getType();
        String columnName;
        boolean nullable = defineExpr.isNullable();
        if (isColumnReference(defineExpr)) {
            columnName = ((SlotRef) defineExpr).getColumnName();
        } else {
            if (Strings.isNullOrEmpty(selectListItem.getAlias())) {
                throw new SemanticException("Create materialized view non-slot ref expression should have an alias:" +
                        selectListItem);
            }
            columnName = MVUtils.getMVColumnName(selectListItem.getAlias());
            type = AnalyzerUtils.transformTableColumnType(type, false);
            // A struct field can be NULL even when the struct is not.
            nullable |= ExprUtils.collectAllSlotRefs(defineExpr).stream().anyMatch(ExprUtils::isStructFieldAccess);
        }
        Set<String> baseColumnNames = baseSlotRefs.stream().map(slot -> slot.getColumnName())
                .collect(Collectors.toSet());
        return new MVColumnItem(columnName, type, null, null, false, defineExpr, nullable, baseColumnNames);
    }

    // Convert the aggregate function to MVColumn.
    private static MVColumnItem buildAggColumnItem(ConnectContext context,
                                                   boolean isReplay,
                                                   SelectListItem selectListItem,
                                                   List<SlotRef> baseSlotRefs) {
        FunctionCallExpr node = (FunctionCallExpr) selectListItem.getExpr();
        String functionName = node.getFunctionName();
        Preconditions.checkState(node.getChildren().size() == 1, "Aggregate function only support one child");

        if (!FN_NAME_TO_PATTERN.containsKey(functionName)) {
            if (Strings.isNullOrEmpty(selectListItem.getAlias())) {
                throw new SemanticException("Create materialized view non-slot ref expression should have an alias:" +
                        selectListItem.getExpr());
            }

            Expr defineExpr = node.getChild(0);
            List<Type> argTypes = node.getChildren().stream().map(Expr::getType).collect(Collectors.toList());
            Type arg0Type = argTypes.get(0);
            if (arg0Type.getAggStateDesc() == null) {
                throw new UnsupportedMVException("Unsupported function:" + functionName +
                        ", cannot find agg state desc from arg0");
            }
            FunctionParams params = new FunctionParams(false, Lists.newArrayList());
            Type[] argumentTypes = argTypes.toArray(Type[]::new);
            Boolean[] isArgumentConstants = argTypes.stream().map(x -> false).toArray(Boolean[]::new);
            Function function = FunctionAnalyzer.getAnalyzedAggregateFunction(context, functionName,
                    params, argumentTypes, isArgumentConstants, NodePosition.ZERO);
            if (function == null || !(function instanceof AggStateUnionCombinator)) {
                throw new UnsupportedMVException("Unsupported function:" + functionName);
            }
            AggStateUnionCombinator aggFunction = (AggStateUnionCombinator) function;
            String mvColumnName = MVUtils.getMVColumnName(selectListItem.getAlias());
            AggStateDesc aggStateDesc = aggFunction.getAggStateDesc();
            Type type = aggFunction.getIntermediateTypeOrReturnType();
            if (type.isWildcardDecimal()) {
                throw new UnsupportedMVException("Unsupported wildcard decimal type in materialized view:" + type +
                        ", function:" + node);
            }
            if (aggStateDesc.getArgTypes().stream().anyMatch(t -> t.isWildcardDecimal())) {
                throw new UnsupportedMVException("Unsupported wildcard decimal type in materialized view:" + type +
                        ", function:" + node);
            }
            Set<String> baseColumnNames = baseSlotRefs.stream().map(slot -> slot.getColumnName())
                    .collect(Collectors.toSet());
            AggregateType mvAggregateType = AggregateType.AGG_STATE_UNION;
            Type finalType = AnalyzerUtils.transformTableColumnType(type, false);
            return new MVColumnItem(mvColumnName, finalType, mvAggregateType, aggStateDesc, false,
                    defineExpr, aggStateDesc.getResultNullable(), baseColumnNames);
        } else {
            return buildAggColumnItemWithPattern(isReplay, selectListItem, baseSlotRefs);
        }
    }

    // Convert the aggregate function to MVColumn.
    private static MVColumnItem buildAggColumnItemWithPattern(boolean isReplay,
                                                              SelectListItem selectListItem,
                                                              List<SlotRef> baseSlotRefs) {
        FunctionCallExpr functionCallExpr = (FunctionCallExpr) selectListItem.getExpr();
        String functionName = functionCallExpr.getFunctionName();
        Expr defineExpr = functionCallExpr.getChild(0);
        AggregateType mvAggregateType = null;
        Type baseType = defineExpr.getType();
        Type type;
        String mvColumnName = null;
        if (isColumnReference(defineExpr)) {
            String baseColumName = baseSlotRefs.get(0).getColumnName();
            if (functionName.equals(FunctionSet.BITMAP_AGG)) {
                mvColumnName = MVUtils.getMVAggColumnName(FunctionSet.BITMAP_UNION, baseColumName);
            } else {
                mvColumnName = MVUtils.getMVAggColumnName(functionName, baseColumName);
            }
        } else {
            if (defineExpr instanceof FunctionCallExpr) {
                FunctionCallExpr argFunc = (FunctionCallExpr) defineExpr;
                String argFuncName = argFunc.getFunctionName();
                switch (argFuncName) {
                    case FunctionSet.TO_BITMAP:
                    case FunctionSet.HLL_HASH:
                    case FunctionSet.PERCENTILE_HASH: {
                        if (isColumnReference(argFunc.getChild(0))) {
                            String baseColumName = baseSlotRefs.get(0).getColumnName();
                            mvColumnName = MVUtils.getMVAggColumnName(functionName, baseColumName);
                        }
                        break;
                    }
                    case FunctionSet.BITMAP_AGG:
                        if (isColumnReference(argFunc.getChild(0))) {
                            String baseColumName = baseSlotRefs.get(0).getColumnName();
                            mvColumnName = MVUtils.getMVAggColumnName(FunctionSet.BITMAP_UNION, baseColumName);
                        }
                        break;
                    default:
                }
            }
            if (Strings.isNullOrEmpty(mvColumnName)) {
                if (Strings.isNullOrEmpty(selectListItem.getAlias())) {
                    throw new SemanticException("Create materialized view non-slot ref expression should have an alias:" +
                            selectListItem.getExpr());
                }
                mvColumnName = MVUtils.getMVColumnName(selectListItem.getAlias());
            }
        }
        switch (functionName.toLowerCase()) {
            case "sum":
                PrimitiveType argPrimitiveType = baseType.getPrimitiveType();
                if (argPrimitiveType == PrimitiveType.TINYINT || argPrimitiveType == PrimitiveType.SMALLINT
                        || argPrimitiveType == PrimitiveType.INT) {
                    type = IntegerType.BIGINT;
                } else if (argPrimitiveType == PrimitiveType.FLOAT) {
                    type = FloatType.DOUBLE;
                } else {
                    type = baseType;
                }
                break;
            case "min":
            case "max":
                type = baseType;
                break;
            case FunctionSet.BITMAP_UNION:
                type = BitmapType.BITMAP;
                break;
            case FunctionSet.BITMAP_AGG:
                // Compatible aggregation models
                if (FunctionSet.BITMAP_AGG_TYPE.contains(baseType)) {
                    Function fn = ExprUtils.getBuiltinFunction(FunctionSet.TO_BITMAP, new Type[] {baseType},
                            Function.CompareMode.IS_IDENTICAL);
                    defineExpr = new FunctionCallExpr(FunctionSet.TO_BITMAP, Lists.newArrayList(defineExpr));
                    ((FunctionCallExpr) defineExpr).setFn(fn);
                    defineExpr.setType(BitmapType.BITMAP);
                } else if (isReplay) {
                    // The restored input has no bound type until the owning table analyzes it.
                    defineExpr = new FunctionCallExpr(FunctionSet.TO_BITMAP, Lists.newArrayList(defineExpr));
                } else {
                    throw new SemanticException("Unsupported bitmap_agg type:" + baseType);
                }
                functionName = FunctionSet.BITMAP_UNION;
                type = BitmapType.BITMAP;
                break;
            case FunctionSet.HLL_UNION:
                type = HLLType.HLL;
                break;
            case FunctionSet.PERCENTILE_UNION:
                type = PercentileType.PERCENTILE;
                break;
            case FunctionSet.COUNT:
                mvAggregateType = AggregateType.SUM;
                defineExpr = new CaseExpr(null, Lists.newArrayList(new CaseWhenClause(
                        new IsNullPredicate(defineExpr, false),
                        new IntLiteral(0, IntegerType.BIGINT))), new IntLiteral(1, IntegerType.BIGINT));
                type = IntegerType.BIGINT;
                break;
            default:
                throw new UnsupportedMVException("Unsupported function:" + functionName);
        }
        if (mvAggregateType == null) {
            mvAggregateType = AggregateType.valueOf(functionName.toUpperCase());
        }

        // If isReplay, don't check compatibility because materialized view maybe already created before.
        if (!isReplay && !AggregateTypeAnalyzer.checkCompatibility(mvAggregateType, type)) {
            throw new SemanticException(
                    String.format("Invalid aggregate function '%s' for '%s'", mvAggregateType, type));
        }
        Set<String> baseColumnNames = baseSlotRefs.stream().map(slot -> slot.getColumnName())
                .collect(Collectors.toSet());
        return new MVColumnItem(mvColumnName, type, mvAggregateType, null, false,
                defineExpr, functionCallExpr.isNullable(), baseColumnNames);
    }

    private static void analyzeOrderByClause(CreateSyncMVStmt stmt,
                                             SelectRelation selectRelation,
                                             int beginIndexOfAggregation) {
        if (!selectRelation.hasOrderByClause() ||
                selectRelation.getGroupBy().size() != selectRelation.getOrderBy().size()) {
            supplyOrderColumn(stmt);
            return;
        }

        List<OrderByElement> orderByElements = selectRelation.getOrderBy();
        List<MVColumnItem> mvColumnItemList = stmt.getMVColumnItemList();

        if (orderByElements.size() > mvColumnItemList.size()) {
            throw new UnsupportedMVException(
                    "The number of columns in order clause must be less then " + "the number of "
                            + "columns in select clause");
        }
        if (beginIndexOfAggregation != -1 && (orderByElements.size() != (beginIndexOfAggregation))) {
            throw new UnsupportedMVException("The order-by columns must be identical to the group-by columns");
        }
        for (int i = 0; i < orderByElements.size(); i++) {
            Expr orderByElement = orderByElements.get(i).getExpr();
            if (!isColumnReference(orderByElement)) {
                throw new UnsupportedMVException(
                        "The column in order clause must be original column without calculation. "
                                + "Error column: " + ExprToSql.toSql(orderByElement));
            }
            MVColumnItem mvColumnItem = mvColumnItemList.get(i);
            SlotRef slotRef = (SlotRef) orderByElement;
            if (!mvColumnItem.getName().equalsIgnoreCase(slotRef.getColumnName())) {
                throw new UnsupportedMVException("The order of columns in order by clause must be same as "
                        + "the order of columns in select list");
            }
            Preconditions.checkState(mvColumnItem.getAggregationType() == null);
            mvColumnItem.setIsKey(true);
        }

        // supplement none aggregate type
        for (MVColumnItem mvColumnItem : mvColumnItemList) {
            if (mvColumnItem.isKey()) {
                continue;
            }
            if (mvColumnItem.getAggregationType() != null) {
                break;
            }
            // NOTE: Change aggregate type of the column to none rather than null
            mvColumnItem.setAggregationType(AggregateType.NONE, true);
        }
    }

    /*
    This function is used to supply order by columns and calculate short key count
    */
    private static void supplyOrderColumn(CreateSyncMVStmt stmt) {
        List<MVColumnItem> mvColumnItemList = stmt.getMVColumnItemList();

        /*
         * The keys type of Materialized view is aggregation.
         * All of group by columns are keys of materialized view.
         */
        if (stmt.getMVKeysType() == KeysType.AGG_KEYS) {
            for (MVColumnItem mvColumnItem : stmt.getMVColumnItemList()) {
                if (mvColumnItem.getAggregationType() != null) {
                    break;
                }
                if (!mvColumnItem.getType().isScalarType()) {
                    throw new SemanticException("Key column must be scalar type: " + mvColumnItem.getName());
                }
                mvColumnItem.setIsKey(true);
            }
        } else if (stmt.getMVKeysType() == KeysType.DUP_KEYS) {
            /*
             * There is no aggregation function in materialized view.
             * Supplement key of MV columns
             * The key is same as the short key in duplicate table
             * For example: select k1, k2 ... kn from t1
             * The default key columns are first 36 bytes of the columns in define order.
             * If the number of columns in the first 36 is more than 3, the first 3 columns will be used.
             * column: k1, k2, k3. The key is true.
             * Supplement non-key of MV columns
             * column: k4... kn. The key is false, aggregation type is none, isAggregationTypeImplicit is true.
             */
            int theBeginIndexOfValue = 0;
            // supply key
            int keySizeByte = 0;
            for (; theBeginIndexOfValue < mvColumnItemList.size(); theBeginIndexOfValue++) {
                MVColumnItem column = mvColumnItemList.get(theBeginIndexOfValue);
                keySizeByte += column.getType().getIndexSize();
                if (theBeginIndexOfValue + 1 > FeConstants.SHORTKEY_MAX_COLUMN_COUNT ||
                        keySizeByte > FeConstants.SHORTKEY_MAXSIZE_BYTES) {
                    if (theBeginIndexOfValue == 0 && column.getType().getPrimitiveType().isCharFamily()) {
                        column.setIsKey(true);
                        theBeginIndexOfValue++;
                    }
                    break;
                }
                if (!column.getType().canBeMVKey()) {
                    break;
                }
                if (column.getType().getPrimitiveType() == PrimitiveType.VARCHAR) {
                    column.setIsKey(true);
                    theBeginIndexOfValue++;
                    break;
                }
                column.setIsKey(true);
            }
            if (mvColumnItemList.isEmpty()) {
                throw new SemanticException("Empty schema");
            }
            if (theBeginIndexOfValue == 0) {
                throw new SemanticException("Data type of first column cannot be " + mvColumnItemList.get(0).getType());
            }
            // supply value
            for (; theBeginIndexOfValue < mvColumnItemList.size(); theBeginIndexOfValue++) {
                MVColumnItem mvColumnItem = mvColumnItemList.get(theBeginIndexOfValue);
                // NOTE: Change aggregate type of the column to none rather than null
                mvColumnItem.setAggregationType(AggregateType.NONE, true);
            }
        }
    }
}
