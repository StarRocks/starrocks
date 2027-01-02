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

import com.google.common.base.Joiner;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.starrocks.authorization.SecurityPolicyRewriteRule;
import com.starrocks.catalog.Catalog;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.ConnectorView;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.Function;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.HiveTable;
import com.starrocks.catalog.JDBCTable;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PaimonTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.Resource;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableFunction;
import com.starrocks.catalog.TableFunctionTable;
import com.starrocks.catalog.TableName;
import com.starrocks.catalog.View;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReport;
import com.starrocks.common.FeConstants;
import com.starrocks.common.Pair;
import com.starrocks.common.profile.Timer;
import com.starrocks.common.profile.Tracers;
import com.starrocks.common.util.concurrent.lock.SnapshotCopyValidator;
import com.starrocks.connector.ConnectorMetadata;
import com.starrocks.connector.ConnectorType;
import com.starrocks.connector.metadata.MetadataTable;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.CatalogMgr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.MetadataMgr;
import com.starrocks.sql.ast.AstTraverser;
import com.starrocks.sql.ast.AstVisitorExtendInterface;
import com.starrocks.sql.ast.CTERelation;
import com.starrocks.sql.ast.CreateTableAsSelectStmt;
import com.starrocks.sql.ast.CreateTableStmt;
import com.starrocks.sql.ast.CreateTemporaryTableStmt;
import com.starrocks.sql.ast.DeleteStmt;
import com.starrocks.sql.ast.ExceptRelation;
import com.starrocks.sql.ast.FileTableFunctionRelation;
import com.starrocks.sql.ast.HintNode;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.IntersectRelation;
import com.starrocks.sql.ast.JoinOperator;
import com.starrocks.sql.ast.JoinRelation;
import com.starrocks.sql.ast.MergeIntoStmt;
import com.starrocks.sql.ast.MergeWhenClause;
import com.starrocks.sql.ast.MergeWhenMatchedUpdateClause;
import com.starrocks.sql.ast.MergeWhenNotMatchedInsertClause;
import com.starrocks.sql.ast.NormalizedTableFunctionRelation;
import com.starrocks.sql.ast.OrderByElement;
import com.starrocks.sql.ast.ParseNode;
import com.starrocks.sql.ast.PartitionRef;
import com.starrocks.sql.ast.PivotAggregation;
import com.starrocks.sql.ast.PivotRelation;
import com.starrocks.sql.ast.PivotValue;
import com.starrocks.sql.ast.QueryRelation;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.Relation;
import com.starrocks.sql.ast.SelectListItem;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.SetOperationRelation;
import com.starrocks.sql.ast.SetQualifier;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.SubqueryRelation;
import com.starrocks.sql.ast.TableFunctionRelation;
import com.starrocks.sql.ast.TableRef;
import com.starrocks.sql.ast.TableRelation;
import com.starrocks.sql.ast.UnionRelation;
import com.starrocks.sql.ast.UpdateStmt;
import com.starrocks.sql.ast.ValuesRelation;
import com.starrocks.sql.ast.ViewRelation;
import com.starrocks.sql.ast.expression.AnalyticExpr;
import com.starrocks.sql.ast.expression.BinaryPredicate;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.ast.expression.BoolLiteral;
import com.starrocks.sql.ast.expression.CaseExpr;
import com.starrocks.sql.ast.expression.CaseWhenClause;
import com.starrocks.sql.ast.expression.CastExpr;
import com.starrocks.sql.ast.expression.CompoundPredicate;
import com.starrocks.sql.ast.expression.DefaultValueExpr;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprToSql;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.ast.expression.FieldReference;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.FunctionParams;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.LimitElement;
import com.starrocks.sql.ast.expression.LiteralExprFactory;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.ast.expression.UserVariableExpr;
import com.starrocks.sql.common.MetaUtils;
import com.starrocks.sql.common.TypeManager;
import com.starrocks.sql.optimizer.dump.HiveMetaStoreTableDumpInfo;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.ScalarOperatorRewriter;
import com.starrocks.sql.optimizer.transformer.SqlToScalarOperatorTranslator;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.type.BooleanType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.NullType;
import com.starrocks.type.Type;
import org.apache.commons.collections.CollectionUtils;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static com.starrocks.sql.analyzer.AstToStringBuilder.getAliasName;
import static com.starrocks.sql.common.TypeManager.canCastTo;
import static com.starrocks.sql.common.UnsupportedException.unsupportedException;
import static com.starrocks.thrift.PlanNodesConstants.BINLOG_OP_COLUMN_NAME;
import static com.starrocks.thrift.PlanNodesConstants.BINLOG_SEQ_ID_COLUMN_NAME;
import static com.starrocks.thrift.PlanNodesConstants.BINLOG_TIMESTAMP_COLUMN_NAME;
import static com.starrocks.thrift.PlanNodesConstants.BINLOG_VERSION_COLUMN_NAME;
import static com.starrocks.thrift.PlanNodesConstants.CACHE_STATS_CACHED_BYTES_COLUMN_NAME;
import static com.starrocks.thrift.PlanNodesConstants.CACHE_STATS_TABLET_ID_COLUMN_NAME;
import static com.starrocks.thrift.PlanNodesConstants.CACHE_STATS_TOTAL_BYTES_COLUMN_NAME;

public class QueryAnalyzer {
    private static final String JDBC_QUERY_TABLE_FUNCTION_USAGE =
            "JDBC query table function only supports TABLE(<catalog>.native_query('<sql>'))";
    private final ConnectContext session;
    private final MetadataMgr metadataMgr;

    public QueryAnalyzer(ConnectContext session) {
        this.session = session;
        this.metadataMgr = GlobalStateMgr.getCurrentState().getMetadataMgr();
    }

    public void analyze(StatementBase node) {
        new Visitor().process(node, new Scope(RelationId.anonymous(), new RelationFields()));
    }

    /**
     * Analyze only files() table functions without touching normal table metadata.
     * This is used to infer files() schema (RPC to BE) without holding PlannerMetaLock,
     * while deferring normal table analysis to the locked phase.
     */
    public void analyzeFilesOnly(StatementBase node) {
        // The planner calls this when AnalyzerUtils#collectFileTableFunctionRelation finds a files() call; resolving
        // what that same walk finds leaves none of them to the analyzer, which runs under the planner lock.
        AnalyzerUtils.collectFileTableFunctionRelation(node).forEach(this::initializeFileTableIfAbsent);
    }

    private void initializeFileTableIfAbsent(FileTableFunctionRelation relation) {
        if (relation.getTable() instanceof TableFunctionTable) {
            return;
        }
        relation.setTable(resolveTableFunctionTable(relation.getProperties(), relation.getPushDownSchemaFunc()));
    }

    /**
     * Pre-resolve external (non-internal catalog) relations without touching internal table metadata.
     * This is used to avoid holding PlannerMetaLock while doing potentially slow connector metadata fetch
     * (e.g. JDBC external tables and JDBC native_query schema inference).
     */
    public void analyzeExternalTablesOnly(StatementBase node) {
        analyzeExternalTablesOnly(node, false);
    }

    /**
     * Pre-resolve external tables without touching internal table metadata.
     * When {@code refreshFilesystemExternalTables} is true, filesystem-backed external tables referenced from an
     * INSERT query are refreshed before lock acquisition so connector/filesystem metadata I/O stays out of the
     * internal meta-lock critical path.
     */
    public void analyzeExternalTablesOnly(StatementBase node, boolean refreshFilesystemExternalTables) {
        new ExternalTablesOnlyVisitor(refreshFilesystemExternalTables).process(node);
    }

    public void preResolvePaimonInsertTarget(InsertStmt statement) {
        new ExternalTablesOnlyVisitor(false).preResolveInsertTarget(statement, true);
    }

    public void preResolvePaimonWriteTarget(StatementBase statement) {
        if (statement instanceof InsertStmt insertStmt) {
            preResolvePaimonInsertTarget(insertStmt);
        } else if (statement instanceof UpdateStmt updateStmt) {
            new ExternalTablesOnlyVisitor(false).preResolveExternalWriteTarget(updateStmt.getTableRef(), true, true);
        } else if (statement instanceof DeleteStmt deleteStmt) {
            new ExternalTablesOnlyVisitor(false).preResolveExternalWriteTarget(deleteStmt.getTableRef(), true, true);
        }
    }

    public void analyze(StatementBase node, Scope parent) {
        new Visitor().process(node, parent);
    }

    private static class JdbcQueryTableFunctionName {
        private final String catalogName;

        private JdbcQueryTableFunctionName(String catalogName) {
            this.catalogName = catalogName;
        }
    }

    private static JdbcQueryTableFunctionName tryParseCanonicalJdbcQueryTableFunctionName(String functionName) {
        List<String> parts = Arrays.stream(functionName.split("\\."))
                .filter(part -> !part.isEmpty())
                .collect(Collectors.toList());
        if (parts.size() == 2 && parts.get(1).equalsIgnoreCase("native_query")) {
            return new JdbcQueryTableFunctionName(parts.get(0));
        }
        return null;
    }

    private static JdbcQueryTableFunctionName tryParseJdbcQueryTableFunctionName(String functionName) {
        List<String> parts = Arrays.stream(functionName.split("\\."))
                .filter(part -> !part.isEmpty())
                .collect(Collectors.toList());
        if (parts.isEmpty()) {
            return null;
        }

        String lastPart = parts.get(parts.size() - 1);
        if (lastPart.equalsIgnoreCase("native_query")) {
            if (parts.size() == 2) {
                return new JdbcQueryTableFunctionName(parts.get(0));
            }

            throw new SemanticException(JDBC_QUERY_TABLE_FUNCTION_USAGE);
        }

        if (lastPart.equalsIgnoreCase("query") && parts.size() == 3
                && parts.get(1).equalsIgnoreCase("system")) {
            throw new SemanticException(JDBC_QUERY_TABLE_FUNCTION_USAGE);
        }

        return null;
    }

    private JDBCTable resolveJdbcQueryTable(JdbcQueryTableFunctionName functionName, String passThroughQuery) {
        Optional<ConnectorMetadata> metadata = metadataMgr.getOptionalMetadata(functionName.catalogName);
        if (metadata.isEmpty()) {
            throw new SemanticException("Unknown catalog '%s'", functionName.catalogName);
        }

        String currentDb = null;
        if (functionName.catalogName.equalsIgnoreCase(session.getCurrentCatalog())) {
            currentDb = session.getDatabase();
        }

        Table table;
        try {
            table = metadata.get().getTableFromQuery(session, currentDb, passThroughQuery);
        } catch (RuntimeException e) {
            throw new SemanticException("Failed to resolve JDBC query table function: %s", e.getMessage());
        }

        if (!(table instanceof JDBCTable jdbcTable) || !jdbcTable.isQueryTable()) {
            throw new SemanticException("Catalog '%s' does not support JDBC query table function",
                    functionName.catalogName);
        }
        return jdbcTable;
    }

    private Scope buildJdbcQueryTableScope(TableFunctionRelation node, JDBCTable jdbcTable) {
        node.setQueryTable(jdbcTable);
        TableName relationName = node.getResolveTableName();
        ImmutableList.Builder<Field> fields = ImmutableList.builder();
        for (Column column : jdbcTable.getFullSchema()) {
            String columnName = column.getName();
            fields.add(new Field(columnName,
                    column.getType(),
                    relationName,
                    new SlotRef(relationName, columnName, columnName),
                    true,
                    column.isAllowNull()));
        }

        Scope outputScope = new Scope(RelationId.of(node), new RelationFields(fields.build()));
        node.setScope(outputScope);
        return outputScope;
    }

    private class GeneratedColumnExprMappingCollector implements AstVisitorExtendInterface<Void, Scope> {
        public GeneratedColumnExprMappingCollector() {
        }

        public Void process(ParseNode node, Scope scope) {
            if (session.getSessionVariable().isDisableGeneratedColumnRewrite()) {
                return null;
            }
            return node.accept(this, scope);
        }

        private void reAnalyzeExpressionBasedOnCurrentScope(SelectRelation childSelectRelation, Scope scope,
                                                            Map<Expr, SlotRef> resultGeneratedExprToColumnRef) {
            if (childSelectRelation.getGeneratedExprToColumnRef() == null ||
                    childSelectRelation.getGeneratedExprToColumnRef().isEmpty()) {
                return;
            }
            // 1. get all available generated column from child selectRelation
            // available means that:
            // a. generated column output from child selectRelation directly.
            // b. all reference column of generated column output from child selectRelation directly.
            List<SlotRef> outputSlotRef = childSelectRelation.getOutputExpression()
                                            .stream().filter(e -> e instanceof SlotRef)
                                            .map(e -> (SlotRef) e).collect(Collectors.toList());
            boolean hasStar = childSelectRelation.getSelectList()
                                        .getItems().stream().anyMatch(SelectListItem::isStar);
            Map<Expr, SlotRef> generatedExprToColumnRef = new HashMap<>();
            for (Map.Entry<Expr, SlotRef> entry : childSelectRelation.getGeneratedExprToColumnRef().entrySet()) {
                List<SlotRef> allRefColumns = Lists.newArrayList();
                entry.getKey().collect(SlotRef.class, allRefColumns);
                allRefColumns.add(entry.getValue());
                if (hasStar || outputSlotRef.containsAll(allRefColumns)) {
                    generatedExprToColumnRef.put(entry.getKey().clone(), (SlotRef) entry.getValue().clone());
                }
            }

            // 2. rewrite(rename slotRef) generated column expression(unAnalyzed) using alias in current scope
            Map<String, String> slotRefToAlias = new HashMap<>();
            for (SelectListItem item : childSelectRelation.getSelectList().getItems()) {
                if (item.isStar()) {
                    slotRefToAlias.clear();
                    break;
                }

                if (!(item.getExpr() instanceof SlotRef) || (item.getAlias() == null || item.getAlias().isEmpty())) {
                    continue;
                }

                slotRefToAlias.put(ExprToSql.toSql(item.getExpr()), item.getAlias());
            }
            List<SlotRef> allRefSlotRefs = new ArrayList<>();
            for (Map.Entry<Expr, SlotRef> entry : generatedExprToColumnRef.entrySet()) {
                List<SlotRef> refColumns = Lists.newArrayList();
                entry.getKey().collect(SlotRef.class, refColumns);

                allRefSlotRefs.addAll(refColumns);
                allRefSlotRefs.add(entry.getValue());
            }
            for (SlotRef slotRef : allRefSlotRefs) {
                if (!slotRefToAlias.isEmpty()) {
                    String alias = slotRefToAlias.get(ExprToSql.toSql(slotRef));
                    if (alias != null) {
                        slotRef.setColumnName(alias);
                    }
                }
                slotRef.setTblName(null);
            }

            // 3. analyze generated column expression based on current scope
            Map<Expr, SlotRef> analyzedGeneratedExprToColumnRef = new HashMap<>();
            for (Map.Entry<Expr, SlotRef> entry : generatedExprToColumnRef.entrySet()) {
                ExprUtils.reset(entry.getKey());
                ExprUtils.reset(entry.getValue());

                try {
                    ExpressionAnalyzer.analyzeExpression(entry.getKey(), new AnalyzeState(), scope, session);
                    ExpressionAnalyzer.analyzeExpression(entry.getValue(), new AnalyzeState(), scope, session);
                } catch (Exception ignore) {
                    // skip this generated column rewrite if hit any exception
                    // some exception is reasonable because some of illegal generated column
                    // rewrite will be rejected by ananlyzer exception.
                    continue;
                }
                analyzedGeneratedExprToColumnRef.put(entry.getKey(), entry.getValue());
            }
            resultGeneratedExprToColumnRef.putAll(analyzedGeneratedExprToColumnRef);
        }

        @Override
        public Void visitTable(TableRelation tableRelation, Scope scope) {
            Table table = tableRelation.getTable();
            Map<Expr, SlotRef> generatedExprToColumnRef = new HashMap<>();
            for (Column column : table.getBaseSchema()) {
                Expr generatedColumnExpression = column.getGeneratedColumnExpr(table.getIdToColumn());
                if (generatedColumnExpression != null) {
                    SlotRef slotRef = new SlotRef(null, column.getName());
                    ExpressionAnalyzer.analyzeExpression(generatedColumnExpression, new AnalyzeState(), scope, session);
                    ExpressionAnalyzer.analyzeExpression(slotRef, new AnalyzeState(), scope, session);
                    generatedExprToColumnRef.put(generatedColumnExpression, slotRef);
                }
            }
            tableRelation.setGeneratedExprToColumnRef(generatedExprToColumnRef);
            return null;
        }

        @Override
        public Void visitSelect(SelectRelation selectRelation, Scope scope) {
            selectRelation.setGeneratedExprToColumnRef(selectRelation.getRelation().getGeneratedExprToColumnRef());
            return null;
        }

        @Override
        public Void visitSubqueryRelation(SubqueryRelation subquery, Scope scope) {
            QueryRelation queryRelation = subquery.getQueryStatement().getQueryRelation();
            if (queryRelation instanceof SelectRelation) {
                SelectRelation childSelectRelation = (SelectRelation) queryRelation;
                reAnalyzeExpressionBasedOnCurrentScope(childSelectRelation, scope, subquery.getGeneratedExprToColumnRef());
            }
            return null;
        } 

        @Override
        public Void visitJoin(JoinRelation joinRelation, Scope scope) {
            Relation leftRelation = joinRelation.getLeft();
            Relation rightRelation = joinRelation.getRight();
            JoinOperator joinOp = joinRelation.getJoinOp();
            // the columns of the other side are not visible above a semi or anti join
            if (!joinOp.isRightSemiAntiJoin()) {
                boolean isNullExtended = joinOp.isRightOuterJoin() || joinOp.isFullOuterJoin();
                addGeneratedExprOfJoinChild(joinRelation, leftRelation, isNullExtended, isNullExtended);
            }
            if (!joinOp.isLeftSemiAntiJoin()) {
                addGeneratedExprOfJoinChild(joinRelation, rightRelation,
                        joinOp.isAnyLeftOuterJoin() || joinOp.isFullOuterJoin(),
                        !joinOp.isRightOuterJoin() && !joinOp.isRightSemiAntiJoin());
            }
            return null;
        }

        private void addGeneratedExprOfJoinChild(JoinRelation joinRelation, Relation child, boolean isNullExtended,
                                                 boolean isUsingColumnHidden) {
            List<String> hiddenColumns = isUsingColumnHidden && joinRelation.getUsingColNames() != null ?
                    joinRelation.getUsingColNames() : List.of();
            for (Map.Entry<Expr, SlotRef> entry : child.getGeneratedExprToColumnRef().entrySet()) {
                // USING outputs a column once: that of the right side for RIGHT JOIN, a new one for FULL JOIN, else that
                // of the left side
                if (usesAnyColumn(entry.getKey(), hiddenColumns) || usesAnyColumn(entry.getValue(), hiddenColumns)) {
                    continue;
                }
                // In a row that an outer join fills with NULL the generated column is NULL. Its expression can have
                // another value there, for example `coalesce(a, 0)` or `a is null`, so it can't be replaced.
                if (!isNullExtended || isNullOnNullColumns(entry.getKey())) {
                    joinRelation.getGeneratedExprToColumnRef().put(entry.getKey(), entry.getValue());
                }
            }
        }

        private boolean usesAnyColumn(Expr expr, List<String> columnNames) {
            List<SlotRef> slots = Lists.newArrayList();
            expr.collect(SlotRef.class, slots);
            return slots.stream().anyMatch(slot -> columnNames.stream()
                    .anyMatch(name -> name.equalsIgnoreCase(slot.getColumnName())));
        }

        private boolean isNullOnNullColumns(Expr expr) {
            try {
                ScalarOperator value = SqlToScalarOperatorTranslator.translateWithSlotRef(expr,
                        slot -> ConstantOperator.createNull(slot.getType()));
                value = new ScalarOperatorRewriter().rewrite(value, ScalarOperatorRewriter.DEFAULT_REWRITE_RULES);
                return value.isConstantNull();
            } catch (Exception e) {
                // unknown, so do not replace it
                return false;
            }
        }

        @Override
        public Void visitView(ViewRelation node, Scope scope) {
            QueryRelation queryRelation = node.getQueryStatement().getQueryRelation();
            if (queryRelation instanceof SubqueryRelation) {
                node.setGeneratedExprToColumnRef(queryRelation.getGeneratedExprToColumnRef());
            } else if (queryRelation instanceof SelectRelation) {
                SelectRelation childSelectRelation = (SelectRelation) queryRelation;
                reAnalyzeExpressionBasedOnCurrentScope(childSelectRelation, scope, node.getGeneratedExprToColumnRef());
            }
            return null;
        }

        @Override
        public Void visitCTE(CTERelation cteRelation, Scope scope) {
            QueryRelation queryRelation = cteRelation.getCteQueryStatement().getQueryRelation();
            if (queryRelation instanceof SubqueryRelation) {
                cteRelation.setGeneratedExprToColumnRef(queryRelation.getGeneratedExprToColumnRef());
            } else if (queryRelation instanceof SelectRelation) {
                SelectRelation childSelectRelation = (SelectRelation) queryRelation;
                reAnalyzeExpressionBasedOnCurrentScope(childSelectRelation, scope, cteRelation.getGeneratedExprToColumnRef());
            }
            return null;
        }
    }

    private class Visitor implements AstVisitorExtendInterface<Scope, Scope> {
        // The recursive CTEs whose recursive members are currently being analyzed, innermost on top. A
        // stack, not a single value: a recursive CTE nested inside another one must not overwrite the
        // outer one and then clear it, or a reference back to the outer CTE stops being recognized as
        // recursive and its definition gets expanded without end (StackOverflowError / hang in the table
        // collectors). It holds the CTE definitions, not their names, and is matched by identity: a
        // reference is recursive only if it resolves to the CTE being defined, not to a same-named CTE
        // that shadows it (e.g. one defined in a subquery of a member). CTERelation does not override equals.
        private final Deque<CTERelation> recursiveCteStack = new ArrayDeque<>();
        // Fallback for cyclic view detection when there is no session; the shared path lives on the
        // session (see viewExpansionStack()) so it survives the fresh QueryAnalyzer that each
        // scalar/IN/EXISTS subquery spawns.
        private final Set<String> localViewExpansionStack = new HashSet<>();
        // Fallback for the recursive-CTE analysis path when there is no session; see
        // recursiveCteAnalysisPath(). recursiveCteStack above is per-Visitor and cannot see a
        // recursive reference that a subquery resolves in its own fresh Visitor, so the shared path
        // on the session is what catches those.
        private final Set<CTERelation> localRecursiveCtePath = Sets.newIdentityHashSet();
        private final Deque<AnalyzeState> queryBlockAnalyzeStates = new ArrayDeque<>();

        public Visitor() {
        }

        // Stable keys of the views currently being expanded on the resolution path. Shared via the
        // session so a cycle routed through a subquery (which gets its own QueryAnalyzer/Visitor) is
        // still observed; only when session is null do we fall back to the per-Visitor set.
        private Set<String> viewExpansionStack() {
            return session != null ? session.getViewExpansionPath() : localViewExpansionStack;
        }

        // Names of the recursive CTEs currently being analyzed, shared via the session so a recursive
        // reference routed through a scalar/IN/EXISTS subquery (which gets its own QueryAnalyzer/Visitor,
        // hence an empty recursiveCteStack) is still observed; only when session is null do we fall back
        // to the per-Visitor set.
        private Set<CTERelation> recursiveCteAnalysisPath() {
            return session != null ? session.getRecursiveCteAnalysisPath() : localRecursiveCtePath;
        }

        public Scope process(ParseNode node, Scope scope) {
            return node.accept(this, scope);
        }

        @Override
        public Scope visitQueryStatement(QueryStatement node, Scope parent) {
            Scope scope = visitQueryRelation(node.getQueryRelation(), parent);
            if (node.hasOutFileClause()) {
                node.getOutFileClause().analyze(scope);
            }
            return scope;
        }

        @Override
        public Scope visitQueryRelation(QueryRelation node, Scope parent) {
            Scope scope = analyzeCTE(node, parent);
            return process(node, scope);
        }

        private Scope analyzeCTE(QueryRelation stmt, Scope scope) {
            Scope cteScope = new Scope(RelationId.anonymous(), new RelationFields());
            cteScope.setParent(scope);

            if (!stmt.hasWithClause()) {
                return cteScope;
            }
            Set<String> cteNames = Sets.newHashSet();
            for (CTERelation withQuery : stmt.getCteRelations()) {
                String cteName = withQuery.getName();
                if (cteNames.contains(cteName)) {
                    ErrorReport.reportSemanticException(ErrorCode.ERR_NONUNIQ_TABLE, cteName);
                }
                cteNames.add(cteName);
            }
            for (CTERelation withQuery : stmt.getCteRelations()) {
                boolean isRecursive = stmt.isHasRecursiveCTE();
                if (isRecursive) {
                    isRecursive = tryProcessRecursiveCte(withQuery, cteScope);
                }
                if (isRecursive
                        && withQuery.getMaterializationHint() != CTERelation.CTEMaterializationHint.NONE) {
                    throw new SemanticException(
                            "[materialized]/[not_materialized] hints are not allowed on recursive CTEs",
                            withQuery.getPos());
                }
                if (!isRecursive) {
                    processCteRelation(withQuery, cteScope);
                }
            }
            return cteScope;
        }

        private boolean tryProcessRecursiveCte(CTERelation withQuery, Scope cteScope) {
            String cteName = withQuery.getName();
            if (!(withQuery.getCteQueryStatement().getQueryRelation() instanceof UnionRelation unionRelation)) {
                return false;
            }
            QueryRelation anchor = unionRelation.getRelations().get(0);
            // The UNION's own WITH clause (WITH x AS (...) SELECT ... UNION ALL ...) is visible to every member,
            // as it is when the definition is analyzed as an ordinary CTE. Analyze it into a child scope first,
            // otherwise a member would resolve x to a same-named table (or fail) and the WITH body would stay
            // unanalyzed. The recursive CTE itself is registered on cteScope, which the child scope can see.
            Scope memberScope = analyzeCTE(unionRelation, cteScope);
            // process is like union operator
            // analyze cte anchor
            Scope anchorScope = process(anchor, memberScope);
            Type[] outputTypes = anchorScope.getRelationFields().getAllFields().stream().map(Field::getType).toArray(Type[]::new);

            if (withQuery.getColumnOutputNames() == null) {
                withQuery.setColumnOutputNames(Lists.newArrayList(anchor.getColumnOutputNames()));
            } else {
                if (withQuery.getColumnOutputNames().size() != anchor.getColumnOutputNames().size()) {
                    ErrorReport.reportSemanticException(ErrorCode.ERR_VIEW_WRONG_LIST);
                }
            }

            List<Field> cteOutputs = Lists.newArrayList();
            List<Field> unionOutputs = Lists.newArrayList();
            for (int fieldIdx = 0; fieldIdx < anchorScope.getRelationFields().size(); ++fieldIdx) {
                Field anchorField = anchorScope.getRelationFields().getFieldByIndex(fieldIdx);
                String name = withQuery.getColumnOutputNames().get(fieldIdx);
                String database = anchorField.getRelationAlias() == null ?
                        session.getDatabase() : anchorField.getRelationAlias().getDb();
                cteOutputs.add(new Field(name, outputTypes[fieldIdx], new TableName(database, cteName),
                        anchorField.getOriginExpression(), true, true));
                unionOutputs.add(new Field(anchorField.getName(), outputTypes[fieldIdx],
                        anchorField.getRelationAlias(), anchorField.getOriginExpression()));
            }

            unionRelation.setScope(new Scope(RelationId.of(unionRelation), new RelationFields(unionOutputs)));
            withQuery.setScope(new Scope(RelationId.of(withQuery), new RelationFields(cteOutputs)));
            cteScope.addCteQueries(cteName, withQuery);
            int outputSize = anchorScope.getRelationFields().size();
            this.recursiveCteStack.push(withQuery);
            // Also mark it on the session-shared path so a reference resolved inside a subquery's own
            // Visitor can still tell this CTE is mid-analysis. addedToPath guards the same definition
            // being analyzed again inside itself so only the outermost occurrence clears the entry.
            boolean addedToPath = recursiveCteAnalysisPath().add(withQuery);
            try {
                for (int i = 1; i < unionRelation.getRelations().size(); ++i) {
                    Scope relation = process(unionRelation.getRelations().get(i), memberScope);
                    if (relation.getRelationFields().size() != outputSize) {
                        throw new SemanticException("Operands have unequal number of columns");
                    }
                    for (int fieldIdx = 0; fieldIdx < relation.getRelationFields().size(); ++fieldIdx) {
                        Field field = relation.getRelationFields().getAllFields().get(fieldIdx);
                        Type fieldType = field.getType();
                        if (fieldType.isOnlyMetricType() && !unionRelation.getQualifier().equals(SetQualifier.ALL)) {
                            throw new SemanticException("%s not support set operation", fieldType);
                        }
                        Type childRelationType = relation.getRelationFields().getFieldByIndex(fieldIdx).getType();
                        if (!childRelationType.matchesType(outputTypes[fieldIdx])
                                && !TypeManager.canCastTo(childRelationType, outputTypes[fieldIdx])) {
                            throw new SemanticException(
                                    String.format("Unequality return types '%s' and '%s' in recursive cte",
                                            outputTypes[fieldIdx], childRelationType));
                        }
                    }
                }
            } finally {
                this.recursiveCteStack.pop();
                if (addedToPath) {
                    recursiveCteAnalysisPath().remove(withQuery);
                }
            }
            if (!withQuery.isRecursive()) {
                return false;
            }
            if (withQuery.isRecursive() && (unionRelation.hasOrderByClause() || unionRelation.hasLimit())) {
                throw new SemanticException(String.format("ORDER BY is not allowed in recursive CTE '%s'", cteName));
            }
            return true;
        }

        private void processCteRelation(CTERelation withQuery, Scope cteScope) {
            QueryRelation query = withQuery.getCteQueryStatement().getQueryRelation();
            String cteName = withQuery.getName();
            process(withQuery.getCteQueryStatement(), cteScope);
            if (withQuery.getColumnOutputNames() == null) {
                withQuery.setColumnOutputNames(new ArrayList<>(query.getColumnOutputNames()));
            } else {
                if (withQuery.getColumnOutputNames().size() != query.getColumnOutputNames().size()) {
                    ErrorReport.reportSemanticException(ErrorCode.ERR_VIEW_WRONG_LIST);
                }
            }

            /*
             * use cte column name as output scope of subquery relation fields
             */
            ImmutableList.Builder<Field> outputFields = ImmutableList.builder();
            for (int fieldIdx = 0; fieldIdx < query.getRelationFields().getAllFields().size(); ++fieldIdx) {
                Field originField = query.getRelationFields().getFieldByIndex(fieldIdx);

                String database =
                        originField.getRelationAlias() == null ? session.getDatabase() : originField.getRelationAlias().getDb();
                TableName tableName = new TableName(database, cteName);
                outputFields.add(new Field(withQuery.getColumnOutputNames().get(fieldIdx), originField.getType(), tableName,
                        originField.getOriginExpression(), true, originField.isNullable()));
            }

            /*
             *  Because the analysis of CTE is sensitive to order
             *  the later CTE can call the previous resolved CTE,
             *  and the previous CTE can rewrite the existing table name.
             *  So here will save an increasing AnalyzeState to add cte scope
             */
            withQuery.setScope(new Scope(RelationId.of(withQuery), new RelationFields(outputFields.build())));
            cteScope.addCteQueries(cteName, withQuery);
        }

        @Override
        public Scope visitSelect(SelectRelation selectRelation, Scope scope) {
            AnalyzeState analyzeState = new AnalyzeState();
            queryBlockAnalyzeStates.push(analyzeState);
            try {
                return analyzeSelectRelation(selectRelation, scope, analyzeState);
            } finally {
                queryBlockAnalyzeStates.pop();
            }
        }

        private Scope analyzeSelectRelation(SelectRelation selectRelation, Scope scope,
                                            AnalyzeState analyzeState) {
            //Record aliases at this level to prevent alias conflicts
            Set<TableName> aliasSet = new HashSet<>();
            Relation resolvedRelation = resolveTableRef(selectRelation.getRelation(), scope, aliasSet);
            if (resolvedRelation instanceof TableFunctionRelation) {
                throw unsupportedException("Table function must be used with lateral join");
            }
            selectRelation.setRelation(resolvedRelation);
            //for avoid init column meta, try to prune unused columns
            pruneScanColumns(selectRelation, resolvedRelation);
            Scope sourceScope = process(resolvedRelation, scope);
            sourceScope.setParent(scope);

            selectRelation.accept(new RewriteAliasVisitor(sourceScope, session), null);

            // Tableau issues queries on `information_schema.tables` that reference SELECT aliases
            // in the HAVING clause, which is not supported in StarRocks by default
            // (when `enable_groupby_use_output_alias` is false).
            // This logic detects whether the SELECT is querying `information_schema.tables`.
            // If so, the session variable `enable_groupby_use_output_alias` is temporarily enabled
            // to support Tableau's query syntax and avoid semantic errors.
            boolean isInformationSchemaTables = isInformationSchemaTables(resolvedRelation);
            boolean originalGroupbyUseOutputAlias = session.getSessionVariable().getEnableGroupbyUseOutputAlias();
            if (isInformationSchemaTables) {
                session.getSessionVariable().setEnableGroupbyUseOutputAlias(true);
            }

            try {
                SelectAnalyzer selectAnalyzer = new SelectAnalyzer(session);
                selectAnalyzer.analyze(
                        analyzeState,
                        selectRelation.getSelectList(),
                        selectRelation.getRelation(),
                        sourceScope,
                        selectRelation.getGroupByClause(),
                        selectRelation.getHavingClause(),
                        selectRelation.getWhereClause(),
                        selectRelation.getOrderBy(),
                        selectRelation.getLimit());

                selectRelation.fillResolvedAST(analyzeState);
                GeneratedColumnExprMappingCollector collector = new GeneratedColumnExprMappingCollector();
                collector.process(selectRelation, sourceScope);
                return analyzeState.getOutputScope();
            } finally {
                // Restore the original session variable value to avoid side effects
                // on subsequent queries.
                if (isInformationSchemaTables) {
                    session.getSessionVariable().setEnableGroupbyUseOutputAlias(originalGroupbyUseOutputAlias);
                }
            }
        }

        /**
         * Determines whether the given Relation is querying `information_schema.tables`.
         * This method recursively checks TableRelation, SubqueryRelation, and JoinRelation.
         * Used to decide whether to temporarily enable `enable_groupby_use_output_alias`.
         */
        private boolean isInformationSchemaTables(Relation relation) {
            if (relation instanceof TableRelation) {
                TableName tableName = ((TableRelation) relation).getName();
                return tableName != null
                        && "information_schema".equalsIgnoreCase(tableName.getDb())
                        && "tables".equalsIgnoreCase(tableName.getTbl());
            } else if (relation instanceof SubqueryRelation) {
                QueryRelation subQuery = ((SubqueryRelation) relation).getQueryStatement().getQueryRelation();
                return isInformationSchemaTablesFromQueryRelation(subQuery);
            } else if (relation instanceof JoinRelation) {
                return isInformationSchemaTables(((JoinRelation) relation).getLeft())
                        || isInformationSchemaTables(((JoinRelation) relation).getRight());
            }
            return false;
        }

        /**
         * Determines whether the given QueryRelation (SelectRelation, SetOperationRelation, etc.)
         * references `information_schema.tables`.
         * This method is used to support nested queries and set operations (e.g., UNION).
         */
        private boolean isInformationSchemaTablesFromQueryRelation(QueryRelation queryRelation) {
            if (queryRelation instanceof SelectRelation) {
                return isInformationSchemaTables(((SelectRelation) queryRelation).getRelation());
            } else if (queryRelation instanceof SetOperationRelation) {
                for (QueryRelation child : ((SetOperationRelation) queryRelation).getRelations()) {
                    if (isInformationSchemaTablesFromQueryRelation(child)) {
                        return true;
                    }
                }
            }
            return false;
        }

        // for reduce meta initialization, only support simple query relation, like: select x1, x2 from t;
        private void pruneScanColumns(SelectRelation selectRelation, Relation fromRelation) {
            if (!session.getSessionVariable().isEnableAnalyzePhasePruneColumns() ||
                    !(fromRelation instanceof TableRelation) ||
                    !Objects.isNull(selectRelation.getGroupByClause()) ||
                    !Objects.isNull(selectRelation.getHavingClause()) ||
                    !Objects.isNull(selectRelation.getWhereClause()) ||
                    (!Objects.isNull(selectRelation.getOrderBy()) && !selectRelation.getOrderBy().isEmpty())) {
                return;
            }

            List<String> scanColumns = new ArrayList<>();
            for (SelectListItem item : selectRelation.getSelectList().getItems()) {
                if (item.isStar() || !(item.getExpr() instanceof SlotRef)) {
                    return;
                }

                if (((SlotRef) item.getExpr()).getTblNameWithoutAnalyzed() != null) {
                    // avoid struct column pruned
                    return;
                }
                scanColumns.add(((SlotRef) item.getExpr()).getColumnName().toLowerCase());
            }
            ((TableRelation) fromRelation).setPruneScanColumns(scanColumns);
        }

        private boolean hasTemporalClause(TableRelation tableRelation) {
            return tableRelation.getQueryPeriod() != null || tableRelation.getQueryPeriodString() != null;
        }

        private void checkNoTemporalClauseOnNonTableRelation(TableRelation tableRelation, String relationType) {
            if (hasTemporalClause(tableRelation)) {
                throw unsupportedException("Unsupported relation type for temporal clauses, relation type: " + relationType);
            }
        }

        private Relation resolveTableRef(Relation relation, Scope scope, Set<TableName> aliasSet) {
            if (relation instanceof JoinRelation) {
                JoinRelation join = (JoinRelation) relation;
                join.setLeft(resolveTableRef(join.getLeft(), scope, aliasSet));
                Relation rightRelation = resolveTableRef(join.getRight(), scope, aliasSet);
                join.setRight(rightRelation);
                if (rightRelation instanceof TableFunctionRelation) {
                    join.setLateral(true);
                }
                return join;
            } else if (relation instanceof PivotRelation) {
                PivotRelation pivotRelation = (PivotRelation) relation;
                pivotRelation.setQuery(resolveTableRef(pivotRelation.getQuery(), scope, aliasSet));
                return pivotRelation;
            } else if (relation instanceof FileTableFunctionRelation) {
                FileTableFunctionRelation tableFunctionRelation = (FileTableFunctionRelation) relation;
                // If files() was pre-resolved in an unlock phase, reuse it to avoid RPC under lock
                if (tableFunctionRelation.getTable() instanceof TableFunctionTable) {
                    TableFunctionTable preResolved = (TableFunctionTable) tableFunctionRelation.getTable();
                    Consumer<TableFunctionTable> pushDown = tableFunctionRelation.getPushDownSchemaFunc();
                    if (pushDown != null && !preResolved.isListFilesOnly()) {
                        pushDown.accept(preResolved);
                        tableFunctionRelation.setTable(preResolved);
                    }
                    if (preResolved.isListFilesOnly()) {
                        return convertFileTableFunctionRelation(preResolved);
                    }
                    return relation;
                }

                Table table = resolveTableFunctionTable(
                        tableFunctionRelation.getProperties(), tableFunctionRelation.getPushDownSchemaFunc());
                TableFunctionTable tableFunctionTable = (TableFunctionTable) table;
                if (tableFunctionTable.isListFilesOnly()) {
                    return convertFileTableFunctionRelation(tableFunctionTable);
                } else {
                    tableFunctionRelation.setTable(table);
                    return relation;
                }
            } else if (relation instanceof TableRelation) {
                TableRelation tableRelation = (TableRelation) relation;
                TableName tableName = tableRelation.getName();
                if (tableName != null && Strings.isNullOrEmpty(tableName.getDb())) {
                    Optional<CTERelation> withQuery = scope.getCteQueries(tableName.getTbl());
                    if (withQuery.isPresent()) {
                        checkNoTemporalClauseOnNonTableRelation(tableRelation, "CTE");

                        CTERelation withRelation = withQuery.get();
                        withRelation.addTableRef();
                        RelationFields withRelationFields = withQuery.get().getRelationFields();
                        ImmutableList.Builder<Field> outputFields = ImmutableList.builder();

                        for (int fieldIdx = 0; fieldIdx < withRelationFields.getAllFields().size(); ++fieldIdx) {
                            Field originField = withRelationFields.getAllFields().get(fieldIdx);
                            outputFields.add(new Field(
                                    originField.getName(), originField.getType(), tableRelation.getResolveTableName(),
                                    originField.getOriginExpression(), true, originField.isNullable()));
                        }

                        // The CTERelation stored in the Scope is not used directly here, but a new Relation is copied.
                        // It is because we hope to obtain a new RelationId to distinguish multiple cte reuses.
                        // Because the reused cte should not be considered the same relation.
                        // eg: with w as (select * from t0) select v1,sum(v2) from w group by v1 " +
                        //                "having v1 in (select v3 from w where v2 = 2)
                        // cte used in outer query and sub-query can't use same relation-id and field
                        CTERelation newCteRelation = new CTERelation(withRelation.getCteMouldId(), tableName.getTbl(),
                                withRelation.getColumnOutputNames(), withRelation.getCteQueryStatement(),
                                withRelation.isRecursive(), false, NodePosition.ZERO,
                                withRelation.getMaterializationHint());
                        newCteRelation.setAlias(tableRelation.getAlias());
                        newCteRelation.setResolvedInFromClause(true);
                        newCteRelation.setScope(
                                new Scope(RelationId.of(newCteRelation), new RelationFields(outputFields.build())));
                        // Match the CTE the name resolved to, not the name: a same-named CTE that shadows the
                        // recursive one (e.g. defined in a subquery of a member) is an ordinary reference.
                        if (!recursiveCteStack.isEmpty() && recursiveCteStack.contains(withRelation)) {
                            if (withRelation == recursiveCteStack.peek()) {
                                // Direct self-reference in the recursive member of the CTE being analyzed.
                                newCteRelation.setRecursive(true);
                                withRelation.setRecursive(true);
                            } else {
                                // Reference to an OUTER recursive CTE from inside a nested CTE/subquery. This
                                // cross-scope recursive reference is not supported (and left the analyzer to
                                // expand it forever); reject it instead of hanging. Use the same message as
                                // RecursiveCTEAstCheck (the enable_recursive_cte=true path) so multi-level
                                // recursive CTEs are rejected consistently however they reach the analyzer.
                                throw new SemanticException("Doesn't support multi-level recursive CTE",
                                        tableRelation.getPos());
                            }
                        } else if (recursiveCteAnalysisPath().contains(withRelation)) {
                            // The name is a recursive CTE whose recursive member is still being analyzed in
                            // an enclosing scope, yet this reference is resolved by a nested QueryAnalyzer
                            // whose own recursiveCteStack does not contain it -- i.e. the reference sits
                            // inside a scalar/IN/EXISTS subquery of the recursive member. A recursive
                            // reference is only legal in the recursive member's FROM clause; inside a
                            // subquery it previously slipped past the guard and expanded forever
                            // (StackOverflowError / "Unknown error"). Reject it with the same message.
                            throw new SemanticException("Doesn't support multi-level recursive CTE",
                                    tableRelation.getPos());
                        }
                        return newCteRelation;
                    }
                }

                TableName resolveTableName = relation.getResolveTableName();
                resolveTableName.normalization(session);
                if (aliasSet.contains(resolveTableName)) {
                    ErrorReport.reportSemanticException(ErrorCode.ERR_NONUNIQ_TABLE,
                            relation.getResolveTableName().getTbl());
                } else {
                    aliasSet.add(new TableName(resolveTableName.getCatalog(),
                            resolveTableName.getDb(),
                            resolveTableName.getTbl()));
                }

                Table table = tableRelation.getTable();
                String catalogName = resolveTableName.getCatalog();
                // External connector table has been pre-resolved in the unlocked phase.
                if (table == null || catalogName == null || CatalogMgr.isInternalCatalog(catalogName)) {
                    table = resolveTable(tableRelation);
                } else {
                    // resolveTable qualifies the relation's name in place, and the policy lookup below goes by that
                    // name: a pre-resolved table skips it, so qualify it here, or an unqualified name in the
                    // current external catalog reaches the lookup without its catalog and database.
                    tableName.normalization(session);
                }
                // Taken before time travel binds, which reads the native table too.
                if (table != null) {
                    table = table.forQueryPlanning();
                }
                table = QueryPeriodResolver.resolveAndBindTable(tableRelation, table, session, metadataMgr);

                Relation r;
                if (table instanceof View) {
                    checkNoTemporalClauseOnNonTableRelation(tableRelation, table.getType().name());

                    View view = (View) table;
                    QueryStatement queryStatement = takePreResolvedViewBody(view);
                    if (queryStatement == null) {
                        queryStatement = view.getQueryStatement();
                    }
                    ViewRelation viewRelation = new ViewRelation(tableName, view, queryStatement);

                    inheritPolicyRewriteFlag(tableRelation, viewRelation, queryStatement);
                    viewRelation.setAlias(tableRelation.getAlias());

                    r = viewRelation;
                } else if (table instanceof ConnectorView) {
                    checkNoTemporalClauseOnNonTableRelation(tableRelation, table.getType().name());

                    ConnectorView connectorView = (ConnectorView) table;
                    View view = new View(connectorView.getId(), connectorView.getName(), connectorView.getFullSchema(),
                            connectorView.getType());
                    view.setInlineViewDefWithSqlMode(connectorView.getInlineViewDef(), 0);
                    QueryStatement queryStatement = takePreResolvedViewBody(view);
                    if (queryStatement == null) {
                        queryStatement = connectorView.getQueryStatement();
                    }
                    ViewRelation viewRelation = new ViewRelation(tableName, view, queryStatement);
                    inheritPolicyRewriteFlag(tableRelation, viewRelation, queryStatement);
                    viewRelation.setAlias(tableRelation.getAlias());

                    r = viewRelation;
                } else {
                    if (hasTemporalClause(tableRelation) && !table.isTemporal()) {
                        throw unsupportedException("Unsupported table type for temporal clauses, table type: " +
                                table.getType());
                    }

                    if (table.isSupported()) {
                        tableRelation.setTable(table);
                        r = tableRelation;
                    } else {
                        throw unsupportedException("Unsupported scan table type: " + table.getType());
                    }
                }

                if (!r.isNeedRewrittenByPolicy()) {
                    return r;
                }
                assert tableName != null;
                QueryStatement policyRewriteQuery = SecurityPolicyRewriteRule.buildView(session, r, tableName);
                if (policyRewriteQuery == null) {
                    return r;
                } else {
                    r.setNeedRewrittenByPolicy(false);
                    SubqueryRelation subqueryRelation = new SubqueryRelation(policyRewriteQuery);

                    // If an alias exists, rewrite the alias into subquery to ensure
                    // that the original expression can be resolved correctly.
                    // `select v1 from tbl t` is rewritten as `select t.v1 from (select tbl.v1 from tbl) t`
                    subqueryRelation.setAlias(resolveTableName);
                    return subqueryRelation;
                }
            } else {
                if (relation.getResolveTableName() != null) {
                    if (aliasSet.contains(relation.getResolveTableName())) {
                        ErrorReport.reportSemanticException(ErrorCode.ERR_NONUNIQ_TABLE,
                                relation.getResolveTableName().getTbl());
                    } else {
                        aliasSet.add(relation.getResolveTableName());
                    }
                }
                return relation;
            }
        }

        // If tableRelation is an object that needs to be rewritten by policy,
        // then when it is changed to ViewRelation, both the view and the table
        // after the view is parsed also need to inherit this rewriting logic.
        private void inheritPolicyRewriteFlag(TableRelation tableRelation, ViewRelation viewRelation,
                                              QueryStatement queryStatement) {
            if (!tableRelation.isNeedRewrittenByPolicy()) {
                return;
            }

            viewRelation.setNeedRewrittenByPolicy(true);
            new AstTraverser<Void, Void>() {
                @Override
                public Void visitRelation(Relation relation, Void context) {
                    relation.setNeedRewrittenByPolicy(true);
                    return null;
                }
            }.visit(queryStatement);
        }

        // convert FileTableFunctionRelation to ValuesRelation if only list files
        private ValuesRelation convertFileTableFunctionRelation(TableFunctionTable table) {
            List<Column> columns = table.getFullSchema();
            List<String> columnNames = columns.stream().map(Column::getName).collect(Collectors.toList());
            List<Type> outputColumnTypes = columns.stream().map(Column::getType).collect(Collectors.toList());
            List<List<Expr>> rows = Lists.newArrayList();
            for (List<String> fileInfo : table.listFilesAndDirs()) {
                Preconditions.checkState(columns.size() == fileInfo.size());
                List<Expr> row = Lists.newArrayList();
                for (int i = 0; i < columns.size(); ++i) {
                    try {
                        row.add(LiteralExprFactory.create(fileInfo.get(i), columns.get(i).getType()));
                    } catch (AnalysisException e) {
                        throw new SemanticException(e.getMessage());
                    }
                }
                rows.add(row);
            }
            return new ValuesRelation(rows, columnNames, outputColumnTypes);
        }

        @Override
        public Scope visitTable(TableRelation node, Scope outerScope) {
            TableName tableName = node.getResolveTableName();
            Table table = node.getTable();
            if (table instanceof MetadataTable metadata
                    && metadata.isInternalOnly() && !session.isMetadataContext()) {
                throw new SemanticException("This metadata relation is only available to internal collection queries");
            }

            ImmutableList.Builder<Field> fields = ImmutableList.builder();
            ImmutableMap.Builder<Field, Column> columns = ImmutableMap.builder();

            if (node.isSyncMVQuery()) {
                OlapTable olapTable = (OlapTable) table;
                List<Column> mvSchema = olapTable.getSchemaByIndexMetaId(olapTable.getBaseIndexMetaId());
                for (Column column : mvSchema) {
                    Field field = new Field(column.getName(), column.getType(), tableName,
                            new SlotRef(tableName, column.getName(), column.getName()), true, column.isAllowNull());
                    columns.put(field, column);
                    fields.add(field);
                }
                // Add virtual columns for sync MV queries as well
                for (Column column : getVirtualColumns(table)) {
                    SlotRef slot = new SlotRef(tableName, column.getName(), column.getName());
                    Field field = new Field(column.getName(), column.getType(), tableName, slot, false,
                            column.isAllowNull());
                    columns.put(field, column);
                    fields.add(field);
                }
            } else if (node.isCacheStatsQuery()) {
                if (!table.isCloudNativeTableOrMaterializedView()) {
                    throw new SemanticException("_CACHE_STATS_ hint is only supported for Lake Table");
                }

                for (Column column : getCacheStatsColumns()) {
                    SlotRef slot = new SlotRef(tableName, column.getName(), column.getName());
                    Field field = new Field(column.getName(), column.getType(), tableName, slot, true,
                            column.isAllowNull());
                    columns.put(field, column);
                    fields.add(field);
                }
            } else {
                List<Column> fullSchema = table.getFullSchema();
                Set<Column> baseSchema = new HashSet<>(table.getBaseSchema());

                List<String> pruneScanColumns = node.getPruneScanColumns();
                boolean needPruneScanColumns = pruneScanColumns != null && !pruneScanColumns.isEmpty();
                if (needPruneScanColumns) {
                    Set<String> fullColumnNames = new HashSet<>(fullSchema.size());
                    for (Column column : fullSchema) {
                        if (column.isGeneratedColumn()) {
                            needPruneScanColumns = false;
                            break;
                        }
                        fullColumnNames.add(column.getName().toLowerCase());
                    }
                    needPruneScanColumns &= fullColumnNames.containsAll(pruneScanColumns);
                }

                Set<String> bucketColumns = table.getDistributionColumnNames();
                List<String> partitionColumns = table.getPartitionColumnNames();
                for (Column column : fullSchema) {
                    // TODO: avoid analyze visible or not each time, cache it in schema
                    if (needPruneScanColumns && !column.isKey() &&
                            bucketColumns.stream().noneMatch(column.getName()::equalsIgnoreCase) &&
                            partitionColumns.stream().noneMatch(column.getName()::equalsIgnoreCase) &&
                            pruneScanColumns.stream().noneMatch(column.getName()::equalsIgnoreCase)) {
                        // reduce unnecessary columns init, but must init key columns/bucket columns/partition columns
                        continue;
                    }
                    // only output visible columns
                    boolean visible = column.isVisible() && baseSchema.contains(column);
                    SlotRef slot = new SlotRef(tableName, column.getName(), column.getName());
                    Field field = new Field(column.getName(), column.getType(), tableName, slot, visible,
                            column.isAllowNull());
                    columns.put(field, column);
                    fields.add(field);
                }

                if (node.isBinlogQuery()) {
                    throw new SemanticException("Legacy _BINLOG_ queries are no longer supported");
                }

                // Add virtual columns for OLAP tables
                for (Column column : getVirtualColumns(table)) {
                    SlotRef slot = new SlotRef(tableName, column.getName(), column.getName());
                    // Virtual columns are not visible in SELECT * but can be explicitly referenced
                    Field field = new Field(column.getName(), column.getType(), tableName, slot, false,
                            column.isAllowNull());
                    columns.put(field, column);
                    fields.add(field);
                }

                // Columns a DML analyzer added to this reference only, such as the Iceberg file shuffle key
                for (Column column : node.getExtraHiddenColumns()) {
                    SlotRef slot = new SlotRef(tableName, column.getName(), column.getName());
                    Field field = new Field(column.getName(), column.getType(), tableName, slot, false,
                            column.isAllowNull());
                    columns.put(field, column);
                    fields.add(field);
                }
            }

            node.setColumns(columns.build());
            String dbName = node.getName().getDb();
            if (session.getDumpInfo() != null) {
                session.getDumpInfo().addTable(dbName, table);

                if (table.isHiveTable()) {
                    HiveTable hiveTable = (HiveTable) table;
                    session.getDumpInfo().addHMSTable(hiveTable.getResourceName(), hiveTable.getCatalogDBName(),
                            hiveTable.getCatalogTableName());
                    HiveMetaStoreTableDumpInfo hiveMetaStoreTableDumpInfo = session.getDumpInfo().getHMSTable(
                            hiveTable.getResourceName(), hiveTable.getCatalogDBName(), hiveTable.getCatalogTableName());
                    hiveMetaStoreTableDumpInfo.setPartColumnNames(hiveTable.getPartitionColumnNames());
                    hiveMetaStoreTableDumpInfo.setDataColumnNames(hiveTable.getDataColumnNames());
                    Resource resource = GlobalStateMgr.getCurrentState().getResourceMgr().
                            getResource(hiveTable.getResourceName());
                    if (resource != null) {
                        session.getDumpInfo().addResource(resource);
                    }
                }
            }

            Scope scope = new Scope(RelationId.of(node), new RelationFields(fields.build()));
            node.setScope(scope);

            GeneratedColumnExprMappingCollector collector = new GeneratedColumnExprMappingCollector();
            collector.process(node, scope);

            return scope;
        }

        private List<Column> getBinlogMetaColumns() {
            List<Column> columns = new ArrayList<>();
            columns.add(new Column(BINLOG_OP_COLUMN_NAME, IntegerType.TINYINT));
            columns.add(new Column(BINLOG_VERSION_COLUMN_NAME, IntegerType.BIGINT));
            columns.add(new Column(BINLOG_SEQ_ID_COLUMN_NAME, IntegerType.BIGINT));
            columns.add(new Column(BINLOG_TIMESTAMP_COLUMN_NAME, IntegerType.BIGINT));
            return columns;
        }

        private List<Column> getVirtualColumns(Table table) {
            List<Column> columns = new ArrayList<>();
            // Add _tablet_id_ virtual column for OLAP tables
            if (table.isNativeTableOrMaterializedView() && Config.enable_virtual_columns) {
                OlapTable olapTable = (OlapTable) table;
                columns.addAll(olapTable.getVirtualColumns());
            }
            return columns;
        }

        private List<Column> getCacheStatsColumns() {
            List<Column> columns = new ArrayList<>();
            columns.add(new Column(CACHE_STATS_TABLET_ID_COLUMN_NAME, IntegerType.BIGINT));
            columns.add(new Column(CACHE_STATS_CACHED_BYTES_COLUMN_NAME, IntegerType.BIGINT));
            columns.add(new Column(CACHE_STATS_TOTAL_BYTES_COLUMN_NAME, IntegerType.BIGINT));
            return columns;
        }

        @Override
        public Scope visitFileTableFunction(FileTableFunctionRelation node, Scope outerScope) {
            TableName tableName = node.getResolveTableName();
            Table table = node.getTable();

            ImmutableList.Builder<Field> fields = ImmutableList.builder();
            ImmutableMap.Builder<Field, Column> columns = ImmutableMap.builder();

            List<Column> fullSchema = table.getFullSchema();
            for (Column column : fullSchema) {
                Field field = new Field(column.getName(), column.getType(), tableName,
                        new SlotRef(tableName, column.getName(), column.getName()), true);
                columns.put(field, column);
                fields.add(field);
            }

            node.setColumns(columns.build());
            Scope scope = new Scope(RelationId.of(node), new RelationFields(fields.build()));
            node.setScope(scope);
            return scope;
        }

        @Override
        public Scope visitCTE(CTERelation cteRelation, Scope context) {
            QueryRelation query = cteRelation.getCteQueryStatement().getQueryRelation();

            ImmutableList.Builder<Field> outputFields = ImmutableList.builder();
            for (int fieldIdx = 0; fieldIdx < query.getRelationFields().getAllFields().size(); ++fieldIdx) {
                Field originField = query.getRelationFields().getFieldByIndex(fieldIdx);
                outputFields.add(new Field(cteRelation.getColumnOutputNames() == null ?
                        originField.getName() : cteRelation.getColumnOutputNames().get(fieldIdx),
                        originField.getType(),
                        cteRelation.getResolveTableName(),
                        originField.getOriginExpression(), true, originField.isNullable()));
            }
            Scope scope = new Scope(RelationId.of(cteRelation), new RelationFields(outputFields.build()));
            cteRelation.setScope(scope);

            GeneratedColumnExprMappingCollector collector = new GeneratedColumnExprMappingCollector();
            collector.process(cteRelation, scope);

            return scope;
        }

        @Override
        public Scope visitJoin(JoinRelation join, Scope parentScope) {
            if (join.getLeft() instanceof TableFunctionRelation) {
                throw unsupportedException("Table function cannot appear on the left side of a join. " +
                        "Place it on the right side (optionally with LATERAL) or wrap it with TABLE(...).");
            }

            Scope leftScope = process(join.getLeft(), parentScope);
            Scope rightScope;
            if (join.getRight() instanceof TableFunctionRelation || join.isLateral()) {
                if (join.getJoinOp().isAsofJoin()) {
                    throw new SemanticException("ASOF join is not supported with lateral join");
                }
                if (!(join.getRight() instanceof TableFunctionRelation)) {
                    throw new SemanticException("Only support lateral join with UDTF");
                } else if (!join.getJoinOp().isInnerJoin() && !join.getJoinOp().isCrossJoin() &&
                        !((TableFunctionRelation) join.getRight()).getFunctionName().getFunction().
                                equalsIgnoreCase("unnest")) {
                    // not inner join && not cross join && not unnest
                    throw new SemanticException("Not support lateral join except inner or cross");
                } else if (!join.getJoinOp().isInnerJoin() && !join.getJoinOp().isCrossJoin()) {
                    // must be unnest and not inner join and not corss join
                    if (join.getJoinOp().isLeftOuterJoin()) {
                        if (join.getOnPredicate() instanceof BoolLiteral &&
                                ((BoolLiteral) join.getOnPredicate()).getValue()) {
                            // left join on true
                            ((TableFunctionRelation) join.getRight()).setIsLeftJoin(true);
                        } else {
                            throw new SemanticException("left join unnest only support on true");
                        }
                    } else {
                        throw new SemanticException("unnest support inner join, cross join and left join on true");
                    }
                }
                rightScope = process(join.getRight(), leftScope);
            } else {
                rightScope = process(join.getRight(), parentScope);
            }

            Expr joinEqual = join.getOnPredicate();
            
            boolean isFullOuterJoinUsing = join.getJoinOp().isFullOuterJoin() &&
                    CollectionUtils.isNotEmpty(join.getUsingColNames());
            
            if (join.getUsingColNames() != null) {
                if (isFullOuterJoinUsing) {
                    for (String colName : join.getUsingColNames()) {
                        ResolvedField leftField = leftScope.resolveField(new SlotRef(null, colName));
                        ResolvedField rightField = rightScope.resolveField(new SlotRef(null, colName));
                        
                        Type leftType = leftField.getField().getType();
                        Type rightType = rightField.getField().getType();
                        
                        if (!leftType.canJoinOn() || !rightType.canJoinOn()) {
                            throw new SemanticException(Type.NOT_SUPPORT_JOIN_ERROR_MSG);
                        }
                        
                        // USING is an equi-join, so ask for the equality compatible type, as the merged output
                        // column does below; the range one has no common type for MAP or STRUCT.
                        Type compatibleType = TypeManager.getCompatibleTypeForBinary(false, leftType, rightType);
                        if (!canCastTo(leftType, compatibleType) || !canCastTo(rightType, compatibleType)) {
                            throw new SemanticException(
                                    "USING column '%s' has incompatible types: %s and %s",
                                    colName, leftType.toSql(), rightType.toSql());
                        }
                    }
                } else {
                    Expr resolvedUsing = analyzeJoinUsing(join.getUsingColNames(), leftScope, rightScope);
                    if (joinEqual == null) {
                        joinEqual = resolvedUsing;
                    } else {
                        joinEqual = new CompoundPredicate(CompoundPredicate.Operator.AND, joinEqual, resolvedUsing);
                    }
                    join.setOnPredicate(joinEqual);
                }
            }

            if (!join.getJoinHint().isEmpty()) {
                analyzeJoinHints(join, leftScope, rightScope);
            }

            if (joinEqual != null) {
                /*
                 * sourceRelation.getRelationFields() is used to represent the column information of output.
                 * To ensure the OnPredicate in semi/anti is correct, the relation needs to be re-assembled here
                 * with left child and right child relationFields
                 */
                Scope joinScope = new Scope(RelationId.of(join),
                        leftScope.getRelationFields().joinWith(rightScope.getRelationFields()));
                joinScope.setParent(parentScope);
                AnalyzeState joinAnalyzeState = new AnalyzeState();
                analyzeExpression(joinEqual, joinAnalyzeState, joinScope);

                if (!join.getJoinOp().isInnerJoin() && !join.getJoinOp().isCrossJoin()) {
                    try {
                        AIFunctionUsageAnalyzer.verifyNoAIFunctions(
                                joinEqual, AIFunctionUsageAnalyzer.PlacementContext.JOIN_ON_CLAUSE);
                    } catch (SemanticException exception) {
                        throw new SemanticException(exception.getDetailMsg()
                                + "; AI functions are supported only for INNER/CROSS joins", joinEqual.getPos());
                    }
                }
                if (!queryBlockAnalyzeStates.isEmpty()) {
                    AnalyzeState queryBlockAnalyzeState = queryBlockAnalyzeStates.peek();
                    queryBlockAnalyzeState.mergeOuterColumnReference(joinAnalyzeState.hasOuterColumnReference());
                    queryBlockAnalyzeState.addJoinOnPredicate(joinEqual);
                }
                AnalyzerUtils.verifyNoAggregateFunctions(joinEqual, "JOIN");
                AnalyzerUtils.verifyNoWindowFunctions(joinEqual, "JOIN");
                AnalyzerUtils.verifyNoGroupingFunctions(joinEqual, "JOIN");

                if (!joinEqual.getType().matchesType(BooleanType.BOOLEAN)
                        && !joinEqual.getType().matchesType(NullType.NULL)) {
                    throw new SemanticException("WHERE clause must evaluate to a boolean: actual type %s",
                            joinEqual.getType());
                }

                // Validate ASOF JOIN conditions
                if (join.getJoinOp().isAsofJoin()) {
                    validateAsofJoinConditions(joinEqual, leftScope, rightScope);
                }

                // check the join on predicate, example:
                // we have col_json, we can't join on table_a.col_json = table_b.col_json,
                // but we can join on cast(table_a.col_json->"a" as int) = cast(table_b.col_json->"a" as int)
                // similarly, we can join on table_a.col_map['a'] = table_b.col_map['a'],
                // and table_a.col_struct.a = table_b.col_struct.a
                checkJoinEqual(joinEqual);

                if (HintNode.HINT_JOIN_SKEW.equals(join.getJoinHint()) &&
                        session.getSessionVariable().isEnableOptimizerSkewJoinOptimizeV1()) {
                    checkSkewColumnInJoinEquality(join, joinEqual, joinScope);
                }
            } else {
                if (!isFullOuterJoinUsing) {
                    if (join.getJoinOp().isOuterJoin() || join.getJoinOp().isSemiAntiJoin() || join.getJoinOp().isAsofJoin()) {
                        throw new SemanticException(join.getJoinOp() + " requires an ON or USING clause.");
                    }
                }
            }

            /*
             * New Scope needs to be constructed for select in semi/anti join
             */
            Scope scope;
            if (join.getJoinOp().isLeftSemiAntiJoin()) {
                scope = new Scope(RelationId.of(join), leftScope.getRelationFields());
            } else if (join.getJoinOp().isRightSemiAntiJoin()) {
                scope = new Scope(RelationId.of(join), rightScope.getRelationFields());
            } else if (join.getJoinOp().isAnyLeftOuterJoin()) {
                List<Field> rightFields = getFieldsWithNullable(rightScope);
                RelationFields joinedFields = leftScope.getRelationFields().joinWith(new RelationFields(rightFields));
                scope = new Scope(RelationId.of(join), createJoinRelationFields(joinedFields, join, leftScope, rightScope));
            } else if (join.getJoinOp().isRightOuterJoin()) {
                List<Field> leftFields = getFieldsWithNullable(leftScope);
                RelationFields joinedFields = new RelationFields(leftFields).joinWith(rightScope.getRelationFields());
                scope = new Scope(RelationId.of(join), createJoinRelationFields(joinedFields, join, leftScope, rightScope));
            } else if (join.getJoinOp().isFullOuterJoin()) {
                List<Field> rightFields = getFieldsWithNullable(rightScope);
                List<Field> leftFields = getFieldsWithNullable(leftScope);
                if (CollectionUtils.isNotEmpty(join.getUsingColNames())) {
                    Scope nullableLeftScope = new Scope(leftScope.getRelationId(), new RelationFields(leftFields));
                    Scope nullableRightScope = new Scope(rightScope.getRelationId(), new RelationFields(rightFields));
                    RelationFields joinedFields = nullableLeftScope.getRelationFields()
                            .joinWith(nullableRightScope.getRelationFields());
                    scope = new Scope(RelationId.of(join), 
                            createJoinRelationFields(joinedFields, join, nullableLeftScope, nullableRightScope));
                } else {
                    RelationFields joinedFields = new RelationFields(leftFields).joinWith(new RelationFields(rightFields));
                    scope = new Scope(RelationId.of(join), joinedFields);
                }
            } else {
                RelationFields joinedFields = leftScope.getRelationFields().joinWith(rightScope.getRelationFields());
                scope = new Scope(RelationId.of(join), createJoinRelationFields(joinedFields, join, leftScope, rightScope));
            }
            if (join.getRight() instanceof TableFunctionRelation tableFunctionRelation
                    && tableFunctionRelation.getIsArrayJoin()) {
                scope = shadowArrayJoinedColumns(join, scope, leftScope, rightScope);
            }
            scope.setParent(parentScope);
            join.setScope(scope);

            GeneratedColumnExprMappingCollector collector = new GeneratedColumnExprMappingCollector();
            collector.process(join, scope);

            return scope;
        }

        // In ClickHouse, `SELECT arr FROM t ARRAY JOIN arr` (or `ARRAY JOIN arr AS arr`) reads the expanded
        // element: an ARRAY JOIN output hides the left-side column of the same name from unqualified references
        // and from an unqualified *. The join scope lists the left fields first, then the ARRAY JOIN outputs.
        // The hidden fields are copies, so the left relation's own scope is left as it was.
        private Scope shadowArrayJoinedColumns(JoinRelation join, Scope scope, Scope leftScope, Scope rightScope) {
            Set<String> outputNames = rightScope.getRelationFields().getAllFields().stream()
                    .map(field -> field.getName().toLowerCase())
                    .collect(Collectors.toSet());
            List<Field> fields = scope.getRelationFields().getAllFields();
            int leftFieldCount = leftScope.getRelationFields().size();
            Preconditions.checkState(fields.size() == leftFieldCount + rightScope.getRelationFields().size());
            List<Field> shadowed = new ArrayList<>(fields.size());
            for (int i = 0; i < fields.size(); i++) {
                Field field = fields.get(i);
                boolean hidden = i < leftFieldCount && outputNames.contains(field.getName().toLowerCase());
                shadowed.add(hidden ? field.shadowedByArrayJoin() : field);
            }
            return new Scope(RelationId.of(join), new RelationFields(shadowed));
        }

        private List<Field> getFieldsWithNullable(Scope scope) {
            List<Field> newFields = new ArrayList<>();
            for (Field field : scope.getRelationFields().getAllFields()) {
                Field newField = new Field(field);
                newField.setNullable(true);
                newFields.add(newField);
            }
            return newFields;
        }

        private void validateAsofJoinConditions(Expr joinPredicate, Scope leftScope, Scope rightScope) {
            if (joinPredicate == null) {
                throw new SemanticException("ASOF JOIN requires ON clause with join conditions");
            }

            AsofJoinConditionValidator validator = new AsofJoinConditionValidator(leftScope, rightScope);
            validator.validate(joinPredicate);
        }

        private Expr analyzeJoinUsing(List<String> usingColNames, Scope left, Scope right) {
            Expr joinEqual = null;
            for (String colName : usingColNames) {
                TableName leftTableName =
                        left.resolveField(new SlotRef(null, colName)).getField().getRelationAlias();
                TableName rightTableName =
                        right.resolveField(new SlotRef(null, colName)).getField().getRelationAlias();

                // create predicate "<left>.colName = <right>.colName"
                BinaryPredicate resolvedUsing = new BinaryPredicate(BinaryType.EQ,
                        new SlotRef(leftTableName, colName), new SlotRef(rightTableName, colName));

                if (joinEqual == null) {
                    joinEqual = resolvedUsing;
                } else {
                    joinEqual = new CompoundPredicate(CompoundPredicate.Operator.AND, joinEqual, resolvedUsing);
                }
            }
            return joinEqual;
        }

        /**
         * Creates the final RelationFields for a JOIN operation, handling both JOIN ON and JOIN USING.
         * 
         * For JOIN ON (no USING clause):
         * - Returns the joinedFields as-is, containing all columns from both sides
         * 
         * For JOIN USING:
         * - Deduplicates USING columns according to SQL standard (appear only once in result schema)
         * - Column selection strategy differs by JOIN type:
         *   * FULL OUTER JOIN: Create unqualified field with common compatible type
         *     Note: The actual COALESCE expression is generated later in RelationTransformer
         *     (e.g., if left.id is INT and right.id is BIGINT, creates "id BIGINT" field here,
         *      and RelationTransformer generates "COALESCE(CAST(left.id AS BIGINT), right.id)")
         *   * RIGHT OUTER JOIN: Use right-side field (preserves right table metadata)
         *   * LEFT OUTER JOIN/INNER JOIN: Use left-side field (preserves left table metadata)
         * 
         * Output Column Order for JOIN USING (SQL standard):
         * 1. USING columns (deduplicated, appear once)
         * 2. Non-USING columns from left table
         * 3. Non-USING columns from right table
         * 
         * Example:
         * <pre>
         * t1(id INT, name, val1) JOIN t2(id BIGINT, name, val2) USING(id, name)
         * 
         * Result schema at this stage:
         * - FULL OUTER: [id BIGINT (unqualified), name (unqualified), val1, val2]
         * - LEFT/INNER: [id INT (from t1), name (from t1), val1, val2]
         * - RIGHT OUTER: [id BIGINT (from t2), name (from t2), val1, val2]
         * 
         * For FULL OUTER JOIN, RelationTransformer will later add a ProjectNode:
         * - id → COALESCE(CAST(t1.id AS BIGINT), t2.id)
         * - name → COALESCE(t1.name, t2.name)
         * </pre>
         * 
         * Special Handling for FULL OUTER JOIN USING:
         * Sets {@code fromFullOuterJoinUsing} flag to true, which affects downstream resolution:
         * - Prevents ambiguity errors when unqualified USING columns are referenced in subsequent joins
         * - The flag is propagated through join chains (e.g., t1 FULL JOIN t2 ... LEFT JOIN t3)
         * 
         * @param joinedFields Combined fields from left.joinWith(right), containing potential duplicates for USING columns
         * @param join The JOIN relation, may or may not have USING clause
         * @param leftScope Left side scope (for finding USING column fields)
         * @param rightScope Right side scope (for finding USING column fields)
         * @return Final RelationFields - deduplicated if USING clause present, original joinedFields otherwise
         *
         * @see com.starrocks.sql.optimizer.transformer.RelationTransformer#buildFullOuterJoinUsingPlan(
         * JoinRelation, OptExprBuilder, LogicalPlan, LogicalPlan)
         */
        private RelationFields createJoinRelationFields(RelationFields joinedFields, JoinRelation join,
                                                        Scope leftScope, Scope rightScope) {
            if (CollectionUtils.isEmpty(join.getUsingColNames())) {
                return joinedFields;
            }
            
            List<Field> outputFields = Lists.newArrayList();
            Set<String> usingColSet = join.getUsingColNames().stream()
                    .map(String::toLowerCase)
                    .collect(Collectors.toSet());
            
            JoinOperator joinOp = join.getJoinOp();
            List<Field> leftAllFields = leftScope.getRelationFields().getAllFields();
            List<Field> rightAllFields = rightScope.getRelationFields().getAllFields();
            
            for (String colName : join.getUsingColNames()) {
                String lowerColName = colName.toLowerCase();
                List<Field> leftFields = leftAllFields.stream()
                        .filter(f -> f.getName() != null && f.getName().toLowerCase().equals(lowerColName))
                        .collect(Collectors.toList());
                List<Field> rightFields = rightAllFields.stream()
                        .filter(f -> f.getName() != null && f.getName().toLowerCase().equals(lowerColName))
                        .collect(Collectors.toList());
                
                if (leftFields.isEmpty() || rightFields.isEmpty()) {
                    throw new SemanticException("USING column '%s' not found in both tables", colName);
                }
                
                Field usingField;
                if (joinOp.isFullOuterJoin()) {
                    // For FULL OUTER JOIN, create unqualified field with common type
                    Type leftType = computeCompatibleType(leftFields);
                    Type rightType = computeCompatibleType(rightFields);
                    Type commonType = leftType.matchesType(rightType) ? leftType :
                            TypeManager.getCompatibleTypeForBinary(false, leftType, rightType);

                    Expr leftExpr = leftFields.get(0).getOriginExpression() != null 
                            ? leftFields.get(0).getOriginExpression() 
                            : new SlotRef(leftFields.get(0).getRelationAlias(), colName);
                    Expr rightExpr = rightFields.get(0).getOriginExpression() != null 
                            ? rightFields.get(0).getOriginExpression() 
                            : new SlotRef(rightFields.get(0).getRelationAlias(), colName);
                    
                    FunctionCallExpr coalesceExpr = new FunctionCallExpr(FunctionSet.COALESCE,
                            Lists.newArrayList(leftExpr, rightExpr));
                    coalesceExpr.setType(commonType);
                    
                    usingField = new Field(colName, commonType, null, coalesceExpr, true);
                } else if (joinOp.isRightOuterJoin()) {
                    // For RIGHT OUTER JOIN, keep right-side field
                    usingField = rightFields.get(0);
                } else {
                    // For LEFT OUTER JOIN and INNER JOIN, keep left-side field
                    usingField = leftFields.get(0);
                }
                
                outputFields.add(usingField);
            }
            
            for (Field field : joinedFields.getAllFields()) {
                if (field.getName() == null || !usingColSet.contains(field.getName().toLowerCase())) {
                    outputFields.add(field);
                }
            }
            
            // Mark FULL OUTER JOIN USING to handle ambiguity in subsequent joins
            boolean markFromFullOuterJoinUsing = joinOp.isFullOuterJoin()
                    || leftScope.getRelationFields().isFromFullOuterJoinUsing();
            return new RelationFields(outputFields, markFromFullOuterJoinUsing);
        }

        private Type computeCompatibleType(List<Field> fields) {
            Type resultType = fields.get(0).getType();
            for (int i = 1; i < fields.size(); i++) {
                Type nextType = fields.get(i).getType();
                if (!resultType.matchesType(nextType)) {
                    resultType = TypeManager.getCompatibleTypeForBinary(false, resultType, nextType);
                }
            }
            return resultType;
        }

        /**
         * The salting skew join rewrite (enable_optimize_skew_join_v1) salts the join on the ON equality whose one
         * side is the skew column, and fails in the optimizer when there is none. Check here that there is such an
         * equality (a cast around the column is allowed), so that an unusable hint is reported the same way
         * whatever the optimizer later does to the join. The broadcast-based skew join
         * (enable_optimize_skew_join_v2) is not checked: it plans a plain shuffle join when the hint cannot be used.
         */
        private void checkSkewColumnInJoinEquality(JoinRelation join, Expr onPredicate, Scope joinScope) {
            SlotRef skewColumn = (SlotRef) join.getSkewColumn();
            for (Expr conjunct : AnalyzerUtils.extractConjuncts(onPredicate)) {
                if (!(conjunct instanceof BinaryPredicate predicate) || !predicate.getOp().isEquivalence()) {
                    continue;
                }
                for (Expr side : predicate.getChildren()) {
                    while (side instanceof CastExpr) {
                        side = side.getChild(0);
                    }
                    if (side instanceof SlotRef slot && isSameColumn(slot, skewColumn, joinScope)) {
                        return;
                    }
                }
            }
            // name the column as written: the analyzed form is qualified with the database
            String columnName = skewColumn.getQualifiedName() != null ?
                    skewColumn.getQualifiedName().toString() : skewColumn.getColumnName();
            throw new SemanticException(String.format("Skew join column %s must be one side of an equality in the " +
                    "ON clause: the skew join is salted on that equality", columnName), skewColumn.getPos());
        }

        private boolean isSameColumn(SlotRef slot, SlotRef column, Scope scope) {
            return scope.resolveField(slot).getField() == scope.resolveField(column).getField() &&
                    Objects.equals(slot.getUsedStructFieldPos(), column.getUsedStructFieldPos());
        }

        private void analyzeJoinHints(JoinRelation join, Scope leftScope, Scope rightScope) {
            if (HintNode.HINT_JOIN_BROADCAST.equals(join.getJoinHint())) {
                if (join.getJoinOp() == JoinOperator.RIGHT_OUTER_JOIN
                        || join.getJoinOp() == JoinOperator.FULL_OUTER_JOIN
                        || join.getJoinOp() == JoinOperator.RIGHT_SEMI_JOIN
                        || join.getJoinOp() == JoinOperator.RIGHT_ANTI_JOIN) {
                    throw new SemanticException(join.getJoinOp().toString() + " does not support BROADCAST.");
                }
            } else if (HintNode.isShuffleJoinHint(join.getJoinHint())) {
                if (join.getJoinOp() == JoinOperator.CROSS_JOIN ||
                        (join.getJoinOp() == JoinOperator.INNER_JOIN && join.getOnPredicate() == null)) {
                    throw new SemanticException("CROSS JOIN does not support " + join.getJoinHint() + ".");
                }
            } else if (HintNode.HINT_JOIN_BUCKET.equals(join.getJoinHint()) ||
                    HintNode.HINT_JOIN_COLOCATE.equals(join.getJoinHint())) {
                if (join.getJoinOp() == JoinOperator.CROSS_JOIN) {
                    throw new SemanticException("CROSS JOIN does not support " + join.getJoinHint() + ".");
                }
            } else if (HintNode.HINT_JOIN_SKEW.equals(join.getJoinHint())) {
                if (join.getJoinOp().isRightJoin()) {
                    throw new SemanticException("RIGHT JOIN does not support SKEW JOIN optimize");
                }
                if (join.getSkewColumn() != null) {
                    if (!(join.getSkewColumn() instanceof SlotRef)) {
                        throw new SemanticException("Skew join column must be a column reference");
                    }
                    Scope joinScope = new Scope(RelationId.of(join),
                            leftScope.getRelationFields().joinWith(rightScope.getRelationFields()));
                    analyzeExpression(join.getSkewColumn(), new AnalyzeState(), joinScope);
                } else {
                    throw new SemanticException("Skew join column must be specified");
                }
                if (join.getSkewValues() != null) {
                    if (join.getSkewValues().stream().anyMatch(expr -> !expr.isConstant())) {
                        throw new SemanticException("skew join values must be constant");
                    }
                    List<Expr> newSkewValues = new ArrayList<>();
                    for (Expr expr : join.getSkewValues()) {
                        newSkewValues.add(TypeManager.addCastExpr(expr, join.getSkewColumn().getType()));
                    }
                    join.setSkewValues(newSkewValues);
                } else {
                    throw new SemanticException("Skew join values must be specified");
                }
            } else if (!HintNode.HINT_JOIN_UNREORDER.equals(join.getJoinHint())) {
                throw new SemanticException("JOIN hint not recognized: " + join.getJoinHint());
            }
        }

        @Override
        public Scope visitSubqueryRelation(SubqueryRelation subquery, Scope context) {
            if (subquery.getResolveTableName() != null && subquery.getResolveTableName().getTbl() == null) {
                ErrorReport.reportSemanticException(ErrorCode.ERR_DERIVED_MUST_HAVE_ALIAS);
            }

            Scope queryOutputScope = process(subquery.getQueryStatement(), context);
            // An ORDER BY without LIMIT does not change what a derived table returns, so it is dropped -- after the
            // query has been analyzed with it, so that an ORDER BY on an unknown column is still an error
            QueryRelation subqueryRelation = subquery.getQueryStatement().getQueryRelation();
            if (!subqueryRelation.hasLimit() && subqueryRelation.hasOrderByClause()) {
                subqueryRelation.setOrderBy(new ArrayList<>());
            }

            ImmutableList.Builder<Field> outputFields = ImmutableList.builder();

            if (subquery.getExplicitColumnNames() != null) {
                if (queryOutputScope.getRelationFields().getAllVisibleFields().size()
                        != subquery.getExplicitColumnNames().size()) {
                    throw new SemanticException("In definition of view, derived table or common table expression, " +
                            "SELECT list and column names list have different column counts");
                }
            }

            int explicitColumnNameIdx = 0;
            for (Field field : queryOutputScope.getRelationFields().getAllFields()) {
                String fieldResolveName;
                if (subquery.getExplicitColumnNames() != null && field.isVisible()) {
                    fieldResolveName = subquery.getExplicitColumnNames().get(explicitColumnNameIdx);
                    explicitColumnNameIdx++;
                } else {
                    fieldResolveName = field.getName();
                }

                outputFields.add(new Field(fieldResolveName, field.getType(), subquery.getResolveTableName(),
                        field.getOriginExpression(), true, field.isNullable()));

            }
            Scope scope = new Scope(RelationId.of(subquery), new RelationFields(outputFields.build()));

            analyzeOrderByClause(subquery, scope);
            analyzeLimitClause(subquery);
            subquery.setScope(scope);

            GeneratedColumnExprMappingCollector collector = new GeneratedColumnExprMappingCollector();
            collector.process(subquery, scope);

            return scope;
        }

        private void analyzeOrderByClause(QueryRelation query, Scope scope) {
            if (!query.hasOrderByClause()) {
                return;
            }
            List<Expr> outputExpressions = query.getOutputExpression();
            List<OrderByElement> orderByElements = query.getOrderBy();
            if (orderByElements.stream().anyMatch(OrderByElement::isOrderByAll)) {
                // ORDER BY ALL is ORDER BY 1, ..., n over the output columns, as SelectAnalyzer expands it for a SELECT
                if (orderByElements.size() > 1) {
                    throw new SemanticException("ORDER BY ALL cannot be used with other ORDER BY elements",
                            orderByElements.get(0).getPos());
                }
                OrderByElement all = orderByElements.get(0);
                orderByElements = new ArrayList<>();
                for (int i = 1; i <= outputExpressions.size(); i++) {
                    orderByElements.add(new OrderByElement(new IntLiteral(i, all.getPos()), all.getIsAsc(),
                            all.getNullsFirstParam(), all.getPos()));
                }
                query.setOrderBy(orderByElements);
            }
            for (OrderByElement orderByElement : orderByElements) {
                Expr expression = orderByElement.getExpr();
                AnalyzerUtils.verifyNoGroupingFunctions(expression, "ORDER BY");
                // like the ORDER BY of a SELECT: this ORDER BY is translated without a plan to attach a subquery to
                AnalyzerUtils.verifyNoSubQuery(expression, "ORDER BY");

                if (expression instanceof IntLiteral) {
                    long ordinal = ((IntLiteral) expression).getLongValue();
                    if (ordinal < 1 || ordinal > outputExpressions.size()) {
                        throw new SemanticException("ORDER BY position %s is not in select list", ordinal);
                    }
                    expression = new FieldReference((int) ordinal - 1, null);
                }

                analyzeExpression(expression, new AnalyzeState(), scope);

                // This ORDER BY sorts the rows the set operation / parenthesized query already produced; nothing
                // aggregates them or computes a window over them here, so neither can be evaluated.
                AnalyzerUtils.verifyNoWindowFunctions(expression, "ORDER BY");
                List<Expr> aggregations = Lists.newArrayList();
                expression.collectAll(e -> ExprUtils.isAggregate(e), aggregations);
                if (!aggregations.isEmpty()) {
                    throw new SemanticException("ORDER BY clause cannot contain aggregations", expression.getPos());
                }

                if (!expression.getType().canOrderBy()) {
                    throw new SemanticException(Type.NOT_SUPPORT_ORDER_ERROR_MSG);
                }

                orderByElement.setExpr(expression);
            }
        }

        // The LIMIT / OFFSET of a set operation or a parenthesized query belongs to that relation, and SelectAnalyzer
        // only analyzes the LIMIT of a SELECT. A user variable there (LIMIT @v) has to be analyzed here, which fills
        // in the value LimitElement.getLimit() / getOffset() read, and checked to be an integer, as
        // SelectAnalyzer.analyzeLimit does.
        private void analyzeLimitClause(QueryRelation query) {
            LimitElement limitElement = query.getLimit();
            if (limitElement == null) {
                return;
            }
            analyzeLimitUserVariable(limitElement.getLimitExpr(), "LIMIT");
            analyzeLimitUserVariable(limitElement.getOffsetExpr(), "OFFSET");
        }

        private void analyzeLimitUserVariable(Expr expr, String clause) {
            if (!(expr instanceof UserVariableExpr)) {
                return;
            }
            ExpressionAnalyzer.analyzeExpressionIgnoreSlot(expr, session);
            if (!(((UserVariableExpr) expr).getValue() instanceof IntLiteral)) {
                throw new SemanticException("%s clause %s must be number", clause, ExprToSql.toMySql(expr));
            }
        }

        @Override
        public Scope visitView(ViewRelation node, Scope scope) {
            // Views have no CREATE-time cycle check (ALTER VIEW can close a cycle), so guard
            // here to avoid unbounded recursion -> StackOverflowError during analysis.
            String viewKey = viewExpansionKey(node);
            Set<String> viewExpansionStack = viewExpansionStack();
            if (!viewExpansionStack.add(viewKey)) {
                throw new CyclicViewException(
                        "View " + node.getName() + " contains a cycle in its definition");
            }
            ConnectContext aliasContext = ConnectContext.get();
            boolean isRelationAliasCaseInSensitive = false;
            Boolean aliasModeOutsideConnectorView = null;
            if (aliasContext != null) {
                isRelationAliasCaseInSensitive = aliasContext.isRelationAliasCaseInsensitive();
                aliasModeOutsideConnectorView = aliasContext.getRelationAliasCaseInsensitiveOutsideConnectorView();
                if (node.getView().isConnectorView()) {
                    // Views defined by external engines (Hive, Spark, Trino) resolve relation aliases
                    // case-insensitively
                    if (aliasModeOutsideConnectorView == null) {
                        aliasContext.setRelationAliasCaseInsensitiveOutsideConnectorView(
                                isRelationAliasCaseInSensitive);
                    }
                    aliasContext.setRelationAliasCaseInSensitive(true);
                } else if (aliasModeOutsideConnectorView != null) {
                    // A native view keeps the alias rule of the query that references the connector view
                    aliasContext.setRelationAliasCaseInSensitive(aliasModeOutsideConnectorView);
                }
            }
            Scope queryOutputScope;
            try {
                queryOutputScope = process(node.getQueryStatement(), scope);
            } catch (CyclicViewException e) {
                // Let the cycle error surface as-is; re-wrapping it at every enclosing view would
                // bury the real reason behind a misleading "references invalid table(s)" prefix.
                throw e;
            } catch (SemanticException e) {
                throw new SemanticException("View " + node.getName() + " references invalid table(s) or column(s) or " +
                        "function(s) or definer/invoker of view lack rights to use them: " + e.getMessage(), e);
            } finally {
                viewExpansionStack.remove(viewKey);
                if (aliasContext != null) {
                    aliasContext.setRelationAliasCaseInSensitive(isRelationAliasCaseInSensitive);
                    aliasContext.setRelationAliasCaseInsensitiveOutsideConnectorView(aliasModeOutsideConnectorView);
                }
            }

            View view = node.getView();
            List<Field> fields = Lists.newArrayList();
            for (int i = 0; i < view.getBaseSchema().size(); ++i) {
                Column column = view.getBaseSchema().get(i);
                Field originField = queryOutputScope.getRelationFields().getFieldByIndex(i);
                // A view can specify its column names optionally, if column names are absent,
                // the output names of the queryRelation is used as the names of the view schema,
                // so column names in view's schema are always correct. Using originField.getName
                // here will gives wrong names when user-specified view column names are different
                // from output names of the queryRelation.
                //
                // view created in previous use originField.getOriginExpression().type as column
                // types in its schema, it is incorrect, so use originField.type instead.
                Field field = new Field(column.getName(), originField.getType(), node.getResolveTableName(),
                        originField.getOriginExpression(), true, originField.isNullable());
                fields.add(field);
            }

            if (session.getDumpInfo() != null) {
                String dbName = node.getName().getDb();
                session.getDumpInfo().addView(dbName, view);
            }

            Scope viewScope = new Scope(RelationId.of(node), new RelationFields(fields));
            node.setScope(viewScope);

            GeneratedColumnExprMappingCollector collector = new GeneratedColumnExprMappingCollector();
            collector.process(node, viewScope);

            return viewScope;
        }

        // Returns a key that is stable across re-resolutions of the same logical view, for cycle
        // detection. Internal (olap) views carry a persistent catalog id, so the id is used.
        // Connector views (hive/iceberg/paimon) are rebuilt with a freshly generated id on every
        // metadata lookup (see IcebergApiConverter.toView), so their id changes on each expansion
        // and cannot detect re-entry; their fully-qualified name is stable instead, because
        // connector view bodies qualify their table references (ConnectorView.formatRelations).
        private String viewExpansionKey(ViewRelation node) {
            View view = node.getView();
            if (view.isOlapView()) {
                return "id:" + view.getId();
            }
            TableName name = node.getName();
            return "name:" + (name == null ? view.getName() : name.toString());
        }

        @Override
        public Scope visitUnion(UnionRelation node, Scope context) {
            return analyzeSetOperation(node, context);
        }

        @Override
        public Scope visitExcept(ExceptRelation node, Scope context) {
            if (node.getQualifier().equals(SetQualifier.ALL)) {
                throw new SemanticException("EXCEPT does not support ALL qualifier");
            }
            return analyzeSetOperation(node, context);
        }

        @Override
        public Scope visitIntersect(IntersectRelation node, Scope context) {
            if (node.getQualifier().equals(SetQualifier.ALL)) {
                throw new SemanticException("INTERSECT does not support ALL qualifier");
            }
            return analyzeSetOperation(node, context);
        }

        private Scope analyzeSetOperation(SetOperationRelation node, Scope context) {
            List<QueryRelation> setOpRelations = node.getRelations();

            Scope leftChildScope = process(setOpRelations.get(0), context);
            Type[] outputTypes = leftChildScope.getRelationFields().getAllFields()
                    .stream().map(Field::getType).toArray(Type[]::new);
            List<Boolean> nullables = leftChildScope.getRelationFields().getAllFields()
                    .stream().map(Field::isNullable).collect(Collectors.toList());
            int outputSize = leftChildScope.getRelationFields().size();

            for (int i = 1; i < setOpRelations.size(); ++i) {
                Scope relation = process(setOpRelations.get(i), context);
                if (relation.getRelationFields().size() != outputSize) {
                    throw new SemanticException("Operands have unequal number of columns");
                }
                for (int fieldIdx = 0; fieldIdx < relation.getRelationFields().size(); ++fieldIdx) {
                    Field field = relation.getRelationFields().getAllFields().get(fieldIdx);
                    Type fieldType = field.getType();
                    if (fieldType.isOnlyMetricType() &&
                            !((node instanceof UnionRelation) &&
                                    (node.getQualifier().equals(SetQualifier.ALL)))) {
                        throw new SemanticException("%s not support set operation", fieldType);
                    }

                    Type commonType = TypeManager.getCommonSuperType(outputTypes[fieldIdx],
                            relation.getRelationFields().getFieldByIndex(fieldIdx).getType());
                    if (!commonType.isValid()) {
                        throw new SemanticException(String.format("Incompatible return types '%s' and '%s'",
                                outputTypes[fieldIdx],
                                relation.getRelationFields().getFieldByIndex(fieldIdx).getType()));
                    }
                    outputTypes[fieldIdx] = commonType;
                    nullables.set(fieldIdx, nullables.get(fieldIdx) | field.isNullable());
                }
            }

            ArrayList<Field> fields = new ArrayList<>();
            for (int fieldIdx = 0; fieldIdx < outputSize; ++fieldIdx) {
                Field oldField = leftChildScope.getRelationFields().getFieldByIndex(fieldIdx);
                if ((outputTypes[fieldIdx].isGeoType() || outputTypes[fieldIdx].hasNestedGeoType()) &&
                        !(node instanceof UnionRelation && node.getQualifier().equals(SetQualifier.ALL))) {
                    throw new SemanticException("%s not support set operation", outputTypes[fieldIdx]);
                }
                fields.add(new Field(oldField.getName(), outputTypes[fieldIdx], oldField.getRelationAlias(),
                        oldField.getOriginExpression(), true, nullables.get(fieldIdx)));
            }

            Scope setOpOutputScope = new Scope(RelationId.of(node), new RelationFields(fields));

            analyzeOrderByClause(node, setOpOutputScope);
            analyzeLimitClause(node);
            node.setScope(setOpOutputScope);
            return setOpOutputScope;
        }

        @Override
        public Scope visitValues(ValuesRelation node, Scope scope) {
            Type[] outputTypes;
            boolean[] nullableColumns;
            List<List<Expr>> rows = node.getRows();
            List<Type> outputColumnTypes = node.getOutputColumnTypes();
            if (!outputColumnTypes.isEmpty()) {
                outputTypes = outputColumnTypes.toArray(new Type[0]);
                nullableColumns = new boolean[outputTypes.length];
                // Pretyped VALUES may have no rows from which to infer nullability.
                Arrays.fill(nullableColumns, true);
            } else {
                Preconditions.checkState(!rows.isEmpty());
                AnalyzeState analyzeState = new AnalyzeState();

                List<Expr> firstRow = node.getRow(0);
                firstRow.forEach(e -> analyzeExpression(e, analyzeState, scope));
                outputTypes = new Type[firstRow.size()];
                for (int fieldIdx = 0; fieldIdx < firstRow.size(); ++fieldIdx) {
                    Expr value = firstRow.get(fieldIdx);
                    if (!(value instanceof DefaultValueExpr)) {
                        outputTypes[fieldIdx] = value.getType();
                    }
                }
                nullableColumns = new boolean[outputTypes.length];
                for (List<Expr> row : rows) {
                    if (row.size() != firstRow.size()) {
                        throw new SemanticException("Values have unequal number of columns");
                    }
                    for (int fieldIdx = 0; fieldIdx < row.size(); ++fieldIdx) {
                        Expr value = row.get(fieldIdx);
                        analyzeExpression(value, analyzeState, scope);
                        nullableColumns[fieldIdx] |= value.isNullable();
                        if (value instanceof DefaultValueExpr) {
                            continue;
                        }
                        Type valueType = value.getType();
                        Type previousType = outputTypes[fieldIdx];
                        Type commonType = previousType == null ? valueType
                                : TypeManager.getCommonSuperType(previousType, valueType);
                        if (!commonType.isValid()) {
                            throw new SemanticException(String.format("Incompatible return types '%s' and '%s'",
                                    outputTypes[fieldIdx], value.getType()));
                        }
                        outputTypes[fieldIdx] = commonType;
                    }
                }
            }

            List<String> columnNames = node.getColumnOutputNames();
            if (columnNames.size() != outputTypes.length) {
                throw new SemanticException("In definition of view, derived table or common table expression, " +
                        "VALUES list and column names list have different column counts", node.getPos());
            }

            List<Field> fields = new ArrayList<>();
            for (int fieldIdx = 0; fieldIdx < outputTypes.length; ++fieldIdx) {
                Expr firstValue = rows.isEmpty() ? null : rows.get(0).get(fieldIdx);
                // A column containing only DEFAULT keeps the placeholder's analyzed type until INSERT planning.
                Type outputType = outputTypes[fieldIdx] == null ? firstValue.getType() : outputTypes[fieldIdx];
                fields.add(new Field(columnNames.get(fieldIdx), outputType,
                        node.getResolveTableName(), firstValue,
                        true, nullableColumns[fieldIdx]));
            }

            Scope valuesScope = new Scope(RelationId.of(node), new RelationFields(fields));
            node.setScope(valuesScope);
            return valuesScope;
        }

        @Override
        public Scope visitPivotRelation(PivotRelation node, Scope context) {
            AnalyzeState analyzeState = new AnalyzeState();
            Scope queryScope = process(node.getQuery(), context);

            List<Pair<String, Expr>> aggAliasExprs = new ArrayList<>();
            for (PivotAggregation pivotAggregation : node.getAggregateFunctions()) {
                analyzeExpression(pivotAggregation.getFunctionCallExpr(), analyzeState, queryScope);
                if (!pivotAggregation.getFunctionCallExpr().isAggregateFunction()) {
                    throw new SemanticException("Measure expression in PIVOT must use aggregate function");
                }
                String alias = pivotAggregation.getAlias() == null
                        ? getAliasName(pivotAggregation.getFunctionCallExpr(), false, false)
                        : pivotAggregation.getAlias();
                aggAliasExprs.add(new Pair<>(alias, pivotAggregation.getFunctionCallExpr()));
            }

            for (SlotRef column : node.getPivotColumns()) {
                analyzeExpression(column, analyzeState, queryScope);
            }
            List<Type> types = node.getPivotColumns().stream()
                    .map(SlotRef::getType)
                    .collect(Collectors.toList());

            List<String> valueAliases = new ArrayList<>();
            for (PivotValue pivotValue : node.getPivotValues()) {
                for (int i = 0; i < pivotValue.getExprs().size(); i++) {
                    Expr expr = pivotValue.getExprs().get(i);
                    analyzeExpression(expr, analyzeState, queryScope);
                    if (!canCastTo(expr.getType(), types.get(i))) {
                        throw new SemanticException("Pivot value type %s is not compatible with pivot column type %s",
                                expr.getType(), types.get(i));
                    }
                }
                String alias = pivotValue.getAlias();
                if (alias == null) {
                    if (pivotValue.getExprs().size() == 1) {
                        alias = getAliasName(pivotValue.getExprs().get(0), false, false);
                    } else {
                        alias = "{" + Joiner.on(",")
                                .join(pivotValue.getExprs().stream()
                                        .map(e -> getAliasName(e, false, false))
                                        .collect(Collectors.toList())) + "}";
                    }
                }
                valueAliases.add(alias);

                // construct agg(case when)
                for (int i = 0; i < node.getAggregateFunctions().size(); i++) {
                    PivotAggregation pivotAggregation = node.getAggregateFunctions().get(i);
                    List<Expr> predicates = new ArrayList<>();
                    for (int j = 0; j < node.getPivotColumns().size(); j++) {
                        predicates.add(new BinaryPredicate(
                                BinaryType.EQ,
                                node.getPivotColumns().get(j),
                                pivotValue.getExprs().get(j)));
                    }

                    Expr whenExpr;
                    if (predicates.size() > 1) {
                        whenExpr = new CompoundPredicate(
                                CompoundPredicate.Operator.AND, predicates.get(0), predicates.get(1));
                        for (int j = 2; j < predicates.size(); j++) {
                            whenExpr = new CompoundPredicate(
                                    CompoundPredicate.Operator.AND, whenExpr, predicates.get(j));
                        }
                    } else {
                        whenExpr = predicates.get(0);
                    }

                    // special case: count(), count(*)
                    Expr thenExpr = pivotAggregation.getFunctionCallExpr().getChild(0) == null
                            ? new IntLiteral(1) : pivotAggregation.getFunctionCallExpr().getChild(0);
                    CaseWhenClause caseWhenClause =
                            new CaseWhenClause(whenExpr, thenExpr);
                    List<CaseWhenClause> clauses = Lists.newArrayList(caseWhenClause);

                    CaseExpr caseWhen = new CaseExpr(null, clauses, null);
                    // Keep DISTINCT and the constant arguments after the first, as in count(DISTINCT x) or
                    // percentile_approx(x, 0.5); they were dropped, so count(DISTINCT x) counted every row.
                    // Only the first argument is limited to the rows of the pivot value, so a later argument that
                    // reads a column, as in max_by(x, y), would see every row: reject it.
                    // The ORDER BY of the measure (array_agg(x ORDER BY y)) is kept: it only orders the rows, so
                    // reading every row there does not change the result.
                    FunctionCallExpr measure = pivotAggregation.getFunctionCallExpr();
                    FunctionParams measureParams = measure.getParams();
                    List<Expr> args = Lists.newArrayList(caseWhen);
                    if (measureParams.exprs() != null) {
                        // the ORDER BY keys of the measure follow its arguments
                        int argCount = measureParams.exprs().size() - measureParams.getOrderByElemNum();
                        for (int j = 1; j < argCount; j++) {
                            Expr arg = measure.getChild(j);
                            if (!arg.isConstant()) {
                                throw new SemanticException("PIVOT aggregate function %s supports a column only in " +
                                        "its first argument, got %s", measure.getFnName(), ExprToSql.toSql(arg));
                            }
                            args.add(arg);
                        }
                        args.addAll(measureParams.exprs().subList(argCount, measureParams.exprs().size()));
                    }
                    FunctionCallExpr functionCallExpr = new FunctionCallExpr(measure.getFnName().toString(),
                            new FunctionParams(measure.isDistinct(), args, measureParams.getOrderByElements()));
                    analyzeExpression(functionCallExpr, analyzeState, queryScope);
                    node.addRewrittenAggFunction(functionCallExpr);
                }
            }

            List<Field> queryFields = queryScope.getRelationFields().getAllFields();
            Set<String> usedColumns = node.getUsedColumns().keySet();
            ImmutableList.Builder<Field> outputFields = ImmutableList.builder();
            for (Field field : queryFields) {
                // Only the columns SELECT * expands to are the input's columns. Hidden ones, such as the virtual
                // _row_id_, the columns of a synchronous MV or the generated column of an expression partition, would
                // split the rows into extra groups, and an MV column does not exist in the base index the scan reads
                // (RB-1425).
                if (field.isVisible() && !field.getName().startsWith(FeConstants.GENERATED_PARTITION_COLUMN_PREFIX) &&
                        !usedColumns.contains(field.getName())) {
                    outputFields.add(field);
                    Expr expr = new SlotRef(field.getRelationAlias(), field.getName());
                    analyzeExpression(expr, analyzeState, queryScope);
                    node.addGroupByKey(expr);
                }
            }

            for (String valueAlias : valueAliases) {
                for (Pair<String, Expr> pair : aggAliasExprs) {
                    Expr aggExpr = pair.second;
                    String name = aggAliasExprs.size() == 1 ? valueAlias : valueAlias + "_" + pair.first;
                    outputFields.add(new Field(name, aggExpr.getType(), null, aggExpr, true, aggExpr.isNullable()));
                }
            }

            Scope scope = new Scope(RelationId.of(node), new RelationFields(outputFields.build()));
            scope.setParent(queryScope);
            node.setScope(scope);
            return scope;
        }

        @Override
        public Scope visitTableFunction(TableFunctionRelation node, Scope scope) {
            AnalyzeState analyzeState = new AnalyzeState();
            List<Expr> args = node.getFunctionParams().exprs();
            Type[] argTypes = new Type[args.size()];
            for (int i = 0; i < args.size(); ++i) {
                analyzeExpression(args.get(i), analyzeState, scope);
                AIFunctionUsageAnalyzer.verifyNoAIFunctions(
                        args.get(i), AIFunctionUsageAnalyzer.PlacementContext.TABLE_FUNCTION_ARGUMENT);
                argTypes[i] = args.get(i).getType();

                AnalyzerUtils.verifyNoAggregateFunctions(args.get(i), "Table Function");
                AnalyzerUtils.verifyNoWindowFunctions(args.get(i), "Table Function");
                AnalyzerUtils.verifyNoGroupingFunctions(args.get(i), "Table Function");
            }
            List<String> names = node.getFunctionParams().getExprsNames();
            Scope queryTableScope = tryResolveJdbcQueryTableFunction(node, names);
            if (queryTableScope != null) {
                return queryTableScope;
            }

            String[] namesArray = null;
            if (names != null && !names.isEmpty()) {
                // A repeated name (start => 1, start => 2) matches no signature, so report it as the scalar
                // function path does instead of as an unknown table function
                Set<String> seenNames = new HashSet<>();
                for (String name : names) {
                    if (!seenNames.add(name)) {
                        throw new SemanticException(String.format("%s() duplicate parameter '%s'",
                                node.getFunctionName().getFunction(), name));
                    }
                }
                namesArray = names.toArray(String[]::new);
            }
            Function fn = ExprUtils.getBuiltinFunction(node.getFunctionName().getFunction(), argTypes, namesArray,
                    Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF);

            if (fn == null) {
                fn = AnalyzerUtils.getUdfFunction(session, node.getFunctionName(), argTypes);
            }

            if (fn == null) {
                if (namesArray == null) {
                    throw new SemanticException("Unknown table function '%s(%s)'", node.getFunctionName().getFunction(),
                            Arrays.stream(argTypes).map(Object::toString).collect(Collectors.joining(",")));
                } else {
                    throw new SemanticException("Unknown table function '%s(%s)', the function doesn't support named " +
                            "arguments or has invalid arguments",
                            node.getFunctionName().getFunction(), ExprToSql.getNamedArgStr(
                                    node.getFunctionParams().getExprsNames(), node.getFunctionParams().exprs()));
                }
            }

            List<Expr> childExpressions;
            if (namesArray != null) {
                Preconditions.checkState(fn.hasNamedArg());
                childExpressions = reorderNamedArgAndAppendDefaults(node.getFunctionParams(), fn);
            } else if (node.getFunctionParams().exprs().size() < fn.getNumArgs()) {
                childExpressions = appendPositionalDefaultArgExprs(node.getFunctionParams(), fn);
            } else {
                childExpressions = node.getFunctionParams().exprs();
            }
            Preconditions.checkState(childExpressions.size() == fn.getNumArgs());

            if (!(fn instanceof TableFunction)) {
                throw new SemanticException("'%s(%s)' is not table function", node.getFunctionName().getFunction(),
                        Arrays.stream(argTypes).map(Object::toString).collect(Collectors.joining(",")));
            }

            TableFunction tableFunction = (TableFunction) fn.copy();
            tableFunction.setIsLeftJoin(node.getIsLeftJoin());
            tableFunction.setIsArrayJoin(node.getIsArrayJoin());
            node.setTableFunction(tableFunction);
            node.setChildExpressions(childExpressions);

            if (node.getColumnOutputNames() == null) {
                if (tableFunction.getFunctionName().getFunction().equals("unnest")) {
                    // If the unnest variadic function does not explicitly specify column name,
                    // all column names are `unnest`. This refers to the return column name of postgresql.
                    List<String> columnNames = new ArrayList<>();
                    for (int i = 0; i < tableFunction.getTableFnReturnTypes().size(); ++i) {
                        columnNames.add("unnest");
                    }
                    node.setColumnOutputNames(columnNames);
                } else {
                    node.setColumnOutputNames(new ArrayList<>(tableFunction.getDefaultColumnNames()));
                }
            } else {
                if (node.getColumnOutputNames().size() != tableFunction.getTableFnReturnTypes().size()) {
                    throw new SemanticException("table %s has %s columns available but %s columns specified",
                            node.getAlias().getTbl(),
                            tableFunction.getTableFnReturnTypes().size(),
                            node.getColumnOutputNames().size());
                }
            }

            ImmutableList.Builder<Field> fields = ImmutableList.builder();
            for (int i = 0; i < tableFunction.getTableFnReturnTypes().size(); ++i) {
                String colName = node.getColumnOutputNames().get(i);

                Field field = new Field(colName,
                        tableFunction.getTableFnReturnTypes().get(i),
                        node.getResolveTableName(),
                        new SlotRef(node.getResolveTableName(), colName, colName));
                fields.add(field);
            }

            Scope outputScope = new Scope(RelationId.of(node), new RelationFields(fields.build()));
            node.setScope(outputScope);
            return outputScope;
        }

        @Override
        public Scope visitNormalizedTableFunction(NormalizedTableFunctionRelation node, Scope scope) {
            visitJoin(node, scope);
            // Only the scope of the table function is visible outside.
            node.setScope(node.getRight().getScope());
            return node.getScope();
        }

        private Scope tryResolveJdbcQueryTableFunction(TableFunctionRelation node, List<String> argNames) {
            JdbcQueryTableFunctionName functionName = tryParseJdbcQueryTableFunctionName(
                    node.getFunctionName().getFunction());
            if (functionName == null) {
                return null;
            }

            if (node.getColumnOutputNames() != null) {
                throw new SemanticException("column aliases are not supported for JDBC query table function");
            }

            List<Expr> args = node.getFunctionParams().exprs();
            if (args.size() != 1) {
                throw new SemanticException("JDBC query table function requires exactly one query argument");
            }
            if (argNames != null && !argNames.isEmpty()) {
                throw new SemanticException(JDBC_QUERY_TABLE_FUNCTION_USAGE);
            }

            Expr queryExpr = args.get(0);
            if (!(queryExpr instanceof StringLiteral)) {
                throw new SemanticException("JDBC query table function argument must be a string literal");
            }
            String passThroughQuery;
            try {
                passThroughQuery = JDBCTable.normalizePassThroughQuery(((StringLiteral) queryExpr).getStringValue());
            } catch (IllegalArgumentException e) {
                throw new SemanticException(e.getMessage());
            }

            node.setChildExpressions(args);

            JDBCTable jdbcTable = node.getQueryTable();
            if (jdbcTable == null) {
                jdbcTable = resolveJdbcQueryTable(functionName, passThroughQuery);
            }
            return buildJdbcQueryTableScope(node, jdbcTable);
        }

        private List<Expr> appendPositionalDefaultArgExprs(FunctionParams functionParams, Function fn) {
            List<Expr> result = Lists.newArrayList(functionParams.exprs());
            List<Expr> lastDefaults = fn.getLastDefaultsFromN(functionParams.exprs().size());
            if (lastDefaults != null) {
                result.addAll(lastDefaults);
            }
            return result;
        }

        private List<Expr> reorderNamedArgAndAppendDefaults(FunctionParams functionParams, Function fn) {
            String[] names = fn.getArgNames();
            List<String> exprNames = functionParams.getExprsNames();
            Preconditions.checkState(names != null && exprNames != null && names.length >= exprNames.size());

            Map<String, Expr> nameToExpr = new HashMap<>();
            for (int i = 0; i < exprNames.size(); i++) {
                nameToExpr.put(exprNames.get(i), functionParams.exprs().get(i));
            }

            List<Expr> result = Lists.newArrayListWithExpectedSize(names.length);
            int defaultNum = 0;
            for (String name : names) {
                Expr expr = nameToExpr.get(name);
                if (expr != null) {
                    result.add(expr);
                    continue;
                }

                Expr defaultExpr = fn.getDefaultNamedExpr(name);
                Preconditions.checkState(defaultExpr != null);
                result.add(defaultExpr);
                defaultNum++;
            }
            Preconditions.checkState(defaultNum + exprNames.size() == names.length);
            return result;
        }

    }

    /**
     * How deep the pre-pass follows nested views. A bound rather than a cycle check: a view that references
     * itself cannot be created, but a definition can still be rewritten into a cycle, and the pre-pass must
     * never be the thing that hangs or overflows. Whatever it stops short of is simply expanded under the
     * lock, the way all of it was before.
     */
    private static final int MAX_PRE_RESOLVED_VIEW_DEPTH = 16;

    /**
     * A lightweight visitor that pre-resolves external (non-internal catalog) relations,
     * so connector metadata fetch is done without holding PlannerMetaLock.
     * Similar to TableCollector but inverts the logic: skips internal tables, pre-resolves external
     * TableRelation and JDBC native_query table functions.
     */
    private class ExternalTablesOnlyVisitor extends AstTraverser<Void, Void> {
        private final Deque<Set<String>> cteNameStack = new ArrayDeque<>();
        // Whether the with clause whose CTEs are being walked is WITH RECURSIVE; see visitCTE.
        private boolean inRecursiveWithClause = false;
        private final boolean refreshFilesystemExternalTables;
        private int viewExpansionDepth;

        private ExternalTablesOnlyVisitor(boolean refreshFilesystemExternalTables) {
            this.refreshFilesystemExternalTables = refreshFilesystemExternalTables;
        }

        public void process(StatementBase node) {
            visit(node);
        }

        @Override
        public Void visitSelect(SelectRelation node, Void context) {
            inWithClauseOf(node, () -> super.visitSelect(node, context));
            return null;
        }

        @Override
        public Void visitSetOp(SetOperationRelation node, Void context) {
            inWithClauseOf(node, () -> super.visitSetOp(node, context));
            return null;
        }

        /**
         * In {@code WITH x AS (...) (SELECT ...)} the parser puts the with clause on the parenthesized query, a
         * subquery, and the analyzer reads it there as on any query. {@link AstTraverser} walks only the subquery's
         * query, so walk its CTEs here: an external table they read is fetched whether or not the query uses them,
         * and a name the query reads that they define is a CTE, not a table to look up in the current catalog.
         */
        @Override
        public Void visitSubqueryRelation(SubqueryRelation node, Void context) {
            inWithClauseOf(node, () -> {
                node.getCteRelations().forEach(cte -> visit(cte, context));
                super.visitSubqueryRelation(node, context);
            });
            return null;
        }

        /** Run {@code body} in the scope of the with clause of {@code node}, which {@link #visitCTE} fills. */
        private void inWithClauseOf(QueryRelation node, Runnable body) {
            boolean scoped = node.hasWithClause();
            boolean enclosingRecursive = inRecursiveWithClause;
            if (scoped) {
                cteNameStack.push(new HashSet<>());
            }
            inRecursiveWithClause = node.isHasRecursiveCTE();
            try {
                body.run();
            } finally {
                inRecursiveWithClause = enclosingRecursive;
                if (scoped) {
                    cteNameStack.pop();
                }
            }
        }

        /**
         * A CTE's name comes into scope where the analyzer brings it in: after its own definition, so in
         * {@code WITH t0 AS (SELECT * FROM t0)} the inner {@code t0} is the table, but before the recursive members
         * of a recursive one, where a self-reference is the CTE. Taking the first for the CTE would leave an
         * external table of that name to the locked analyzer; taking the second for a table would look it up in the
         * current catalog, a connector round trip for a table that is not there.
         */
        @Override
        public Void visitCTE(CTERelation node, Void context) {
            if (node.isRecursive() && !node.isAnchor()) {
                // A reference to a recursive CTE, in an analyzed statement: it shares the definition's query, which
                // contains it. AstTraverser#visitCTE stops here too; walking on would go round the cycle for good.
                return null;
            }
            UnionRelation union = AnalyzerUtils.recursiveCteUnion(node, inRecursiveWithClause);
            if (union == null) {
                super.visitCTE(node, context);
                declareCte(node);
                return null;
            }
            // The union's own with clause is in scope for all its operands, as the analyzer has it, so a name an
            // operand reads that the clause defines is that CTE: looking it up in the current catalog would be a
            // connector round trip for a table the statement does not read. The recursive CTE's own name belongs to
            // the enclosing with clause, which has to keep it once the union's scope is left.
            Set<String> enclosingScope = cteNameStack.peek();
            List<QueryRelation> operands = union.getRelations();
            inWithClauseOf(union, () -> {
                union.getCteRelations().forEach(cte -> visit(cte, context));
                // The anchor, the first operand, comes before the name; the recursive members after it.
                visit(operands.get(0), context);
                declareCte(enclosingScope, node);
                for (QueryRelation member : operands.subList(1, operands.size())) {
                    visit(member, context);
                }
            });
            return null;
        }

        /** Bring the name of {@code cte} into scope in the with clause being walked. */
        private void declareCte(CTERelation cte) {
            declareCte(cteNameStack.peek(), cte);
        }

        /** Bring the name of {@code cte} into {@code scope}, a with clause's scope; none when null. */
        private void declareCte(Set<String> scope, CTERelation cte) {
            if (scope != null && cte.getName() != null) {
                scope.add(cte.getName());
            }
        }

        /**
         * A DML's query statement is built by its own analyzer, so at this point -- before the lock is taken
         * -- there is nothing for the inherited traversal to walk: {@link AstTraverser} reaches an UPDATE /
         * DELETE / MERGE INTO's tables only through {@code getQueryStatement()}. Walk the raw clauses
         * instead, so an external table one of them reads is pre-resolved exactly like one a SELECT reads.
         * Without this the locked analyzer resolves it, and that connector round trip happens with the meta
         * lock held -- the tail of the same problem
         * {@code StatementPlanner#planDmlOffSnapshots} takes the optimizer off that lock for.
         *
         * <p>The write target is not visited as a relation, but it is pre-resolved when it lives in an
         * external catalog -- see {@link #preResolveExternalWriteTarget}. An internal target stays with the
         * locked analyzer, since that is the object the lock protects.
         */
        @Override
        public Void visitUpdateStatement(UpdateStmt node, Void context) {
            preResolveExternalWriteTarget(node.getTableRef(), true, false);
            if (node.getQueryStatement() != null) {
                return super.visitUpdateStatement(node, context);
            }
            withCteScope(node.getCommonTableExpressions(), () -> {
                visitAll(node.getFromRelations());
                visitIfPresent(node.getWherePredicate());
                if (node.getAssignments() != null) {
                    node.getAssignments().forEach(assignment -> visitIfPresent(assignment.getExpr()));
                }
            });
            return null;
        }

        @Override
        public Void visitDeleteStatement(DeleteStmt node, Void context) {
            preResolveExternalWriteTarget(node.getTableRef(), true, false);
            if (node.getQueryStatement() != null) {
                return super.visitDeleteStatement(node, context);
            }
            withCteScope(node.getCommonTableExpressions(), () -> {
                visitAll(node.getUsingRelations());
                visitIfPresent(node.getWherePredicate());
            });
            return null;
        }

        @Override
        public Void visitMergeIntoStatement(MergeIntoStmt node, Void context) {
            preResolveExternalWriteTarget(node.getTableRef());
            if (node.getQueryStatement() != null) {
                return super.visitMergeIntoStatement(node, context);
            }
            visitIfPresent(node.getSourceRelation());
            visitIfPresent(node.getMergeCondition());
            if (node.getWhenClauses() != null) {
                for (MergeWhenClause whenClause : node.getWhenClauses()) {
                    visitIfPresent(whenClause.getOptionalCondition());
                    if (whenClause instanceof MergeWhenMatchedUpdateClause updateClause) {
                        updateClause.getAssignments().forEach(assignment -> visitIfPresent(assignment.getExpr()));
                    } else if (whenClause instanceof MergeWhenNotMatchedInsertClause insertClause
                            && insertClause.getValues() != null) {
                        insertClause.getValues().forEach(this::visitIfPresent);
                    }
                }
            }
            return null;
        }

        /**
         * A CTAS writing into an external catalog holds the lock only for the internal tables its SELECT
         * reads, yet {@code CreateTableAnalyzer} asks the target catalog, with that lock held, whether the
         * database exists and whether the table already does. Ask here instead; the same rules as
         * {@link #preResolveExternalWriteTarget} apply.
         */
        private void preResolveExternalCreateTarget(CreateTableStmt createTableStmt) {
            // A temporary table lives in the internal catalog, and its analyzer does not ask tableExists.
            if (createTableStmt == null || createTableStmt instanceof CreateTemporaryTableStmt
                    || createTableStmt.getTableRef() == null) {
                return;
            }
            TableName tableName;
            try {
                TableRef tableRef = createTableStmt.getTableRef();
                tableName = new TableName(tableRef.getCatalogName(), tableRef.getDbName(),
                        tableRef.getTableName(), tableRef.getPos());
                tableName.normalization(session);
            } catch (RuntimeException e) {
                return;
            }
            if (Strings.isNullOrEmpty(tableName.getCatalog()) || Strings.isNullOrEmpty(tableName.getDb())
                    || CatalogMgr.isInternalCatalog(tableName.getCatalog())
                    || !GlobalStateMgr.getCurrentState().getCatalogMgr().catalogExists(tableName.getCatalog())) {
                return;
            }
            try (Timer ignored = Tracers.watchScope("AnalyzeTable")) {
                Database db = metadataMgr.getDb(session, tableName.getCatalog(), tableName.getDb());
                if (db == null) {
                    return;
                }
                boolean exists = metadataMgr.tableExists(session, tableName.getCatalog(), tableName.getDb(),
                        tableName.getTbl());
                session.getPreResolvedState().put(PreResolvedState.CREATE_TARGET, tableName,
                        new PreResolvedState.CreateTarget(db, exists));
            } catch (RuntimeException e) {
                // left to the locked analyzer, which reports it the way it always has
            }
        }

        /**
         * Resolve a DML's write target here, without the lock, when it lives in an external catalog.
         *
         * <p>An internal target is left alone: it is the object the lock is taken for, and the locked
         * analyzer is where it belongs. An external one is the opposite -- {@code PlannerMetaLocker} never
         * put it in the lock set, so the lock makes nothing about it stable, and resolving it under the lock
         * only binds the lock's hold time to that catalog's latency. The four DML analyzers pick the answer
         * up through {@link PreResolvedState#WRITE_TARGET}.
         *
         * <p>Nothing here may change what the statement does. A name that does not normalize, a catalog that
         * is not registered, a table that is not there, a connector that refuses -- all of them leave the
         * stash empty and the analyzer resolves the target exactly as it did before, reporting the same
         * error at the same place.
         */
        private void preResolveExternalWriteTarget(TableRef tableRef) {
            preResolveExternalWriteTarget(tableRef, false, false);
        }

        private void preResolveInsertTarget(InsertStmt statement, boolean paimonOnly) {
            if (!statement.useTableFunctionAsTargetTable() && !statement.useBlackHoleTableAsTargetTable()) {
                // The CTAS write is planned after CREATE TABLE. Resolve its Paimon UUID before locking.
                preResolveExternalWriteTarget(statement.getTableRef(), true, paimonOnly || statement.isForCTAS());
            }
        }

        private void preResolveExternalWriteTarget(TableRef tableRef, boolean paimonWriteTarget, boolean paimonOnly) {
            if (tableRef == null) {
                return;
            }
            TableName tableName;
            try {
                tableName = new TableName(tableRef.getCatalogName(), tableRef.getDbName(),
                        tableRef.getTableName(), tableRef.getPos());
                tableName.normalization(session);
            } catch (RuntimeException e) {
                return;
            }
            if (Strings.isNullOrEmpty(tableName.getCatalog()) || Strings.isNullOrEmpty(tableName.getDb())
                    || CatalogMgr.isInternalCatalog(tableName.getCatalog())) {
                return;
            }
            if (paimonOnly) {
                Catalog catalog = GlobalStateMgr.getCurrentState().getCatalogMgr().getCatalogByName(tableName.getCatalog());
                if (catalog == null || !ConnectorType.PAIMON.getName().equalsIgnoreCase(catalog.getType())) {
                    return;
                }
            }
            try (Timer ignored = Tracers.watchScope("AnalyzeTable")) {
                Table table;
                try {
                    table = metadataMgr.getTable(session, tableName.getCatalog(), tableName.getDb(), tableName.getTbl());
                } catch (RuntimeException e) {
                    // Leave lookup errors to the analyzer so it can report them in the usual way.
                    return;
                }
                if (paimonWriteTarget && table instanceof PaimonTable paimonTable && paimonTable.supportInsert()) {
                    // Capture the schema and identity from one native table before entering the metadata lock.
                    table = paimonTable.copyForWrite();
                }
                if (table != null) {
                    session.getPreResolvedState().put(PreResolvedState.WRITE_TARGET, tableName, table);
                    Authorizer.preResolvePolicyTarget(session,
                            new TableName(tableName.getCatalog(), tableName.getDb(), tableName.getTbl()), table);
                }
            }
        }

        /**
         * Run {@code body} with these CTEs in scope, the way {@link #visitSelect} does for a with clause: a
         * name that resolves to a CTE must not be pre-resolved as a table. {@link #visitCTE} brings each name
         * into scope once its definition has been walked.
         */
        private void withCteScope(List<CTERelation> cteRelations, Runnable body) {
            boolean scoped = cteRelations != null && !cteRelations.isEmpty();
            boolean enclosingRecursive = inRecursiveWithClause;
            if (scoped) {
                cteNameStack.push(new HashSet<>());
            }
            // A DML's with clause is not WITH RECURSIVE.
            inRecursiveWithClause = false;
            try {
                if (scoped) {
                    cteRelations.forEach(this::visit);
                }
                body.run();
            } finally {
                inRecursiveWithClause = enclosingRecursive;
                if (scoped) {
                    cteNameStack.pop();
                }
            }
        }

        private void visitAll(List<Relation> relations) {
            if (relations != null) {
                relations.forEach(this::visitIfPresent);
            }
        }

        private void visitIfPresent(ParseNode node) {
            if (node != null) {
                visit(node);
            }
        }

        @Override
        public Void visitTable(TableRelation tableRelation, Void context) {
            if (tableRelation.getTable() != null) {
                return null;
            }
            TableName tableName = tableRelation.getName();
            if (tableName == null) {
                return null;
            }

            if (Strings.isNullOrEmpty(tableName.getDb()) && Strings.isNullOrEmpty(tableName.getCatalog())
                    && isCteName(tableName.getTbl())) {
                return null;
            }

            // Use session to fill in catalog/db (same approach as TableCollector.resolveTable)
            String catalogName = tableName.getCatalog();
            String dbName = tableName.getDb();

            if (Strings.isNullOrEmpty(catalogName)) {
                catalogName = session.getCurrentCatalog();
            }
            if (Strings.isNullOrEmpty(dbName)) {
                dbName = session.getDatabase();
            }

            if (catalogName == null || dbName == null) {
                return null;
            }

            // Only pre-resolve external tables (non-internal catalog). An internal object still gets one
            // look, because a view is an internal object whose body may read through a connector.
            if (CatalogMgr.isInternalCatalog(catalogName)) {
                preResolveViewBody(catalogName, dbName, tableName.getTbl());
                return null;
            }

            // Pre-resolve external table using metadataMgr.getTable (returns null if not found)
            // This approach:
            // 1. Simplifies error handling (no try-catch needed)
            // 2. Handles CTEs correctly (getTable returns null, main visitor handles them)
            // 3. Pre-resolves real external tables (avoiding lock during RPC)
            // Similar to TableCollector.resolveTable but inverts the logic (handles external tables only)
            try (Timer ignored = Tracers.watchScope("AnalyzeTable")) {
                Table table = metadataMgr.getTable(session, catalogName, dbName, tableName.getTbl());
                if (table != null) {
                    if (refreshFilesystemExternalTables && table.isExternalTableWithFileSystem()) {
                        table = refreshFilesystemExternalTable(catalogName, dbName, tableName, table);
                    }
                    // Validate constraints similar to resolveTable
                    PartitionRef partitionNamesObject = tableRelation.getPartitionNames();
                    if (table.isExternalTableWithFileSystem() && partitionNamesObject != null) {
                        throw unsupportedException("Unsupported table type for partition clause, type: " + table.getType());
                    }
                    tableRelation.setTable(table);
                    // The masking / row-access policy lookup of this table runs under the lock, and would ask
                    // the catalog for the database and the table again to build their TableUID.
                    Authorizer.preResolvePolicyTarget(session,
                            new TableName(catalogName, dbName, tableName.getTbl()), table);
                    if (table instanceof ConnectorView connectorView) {
                        // A view in an external catalog: same story as an internal one, its body is opaque
                        // until expansion. Capture it under the View the expansion will build for it.
                        preResolveConnectorViewBody(connectorView);
                    }
                }
                // If table == null (CTE or non-existent table), leave it unresolved.
                // The main visitor will handle it correctly.
            }
            return null;
        }

        /**
         * Parse the body of the view this name refers to, if it is one, and pre-resolve the external tables
         * inside it. Nothing here is allowed to change what the statement does: a name that turns out not to
         * be a view, a view that no longer exists, or a body that will not parse is left entirely to the
         * locked analyzer, which reports it the way it always has.
         *
         * <p>The lookup reads internal catalog metadata without the lock. It only reads -- and only the
         * definition text, which {@code PreResolvedViewBodies} re-checks against the live view once the lock
         * is held -- so a view redefined in between costs a re-parse, not a wrong answer.
         */
        private void preResolveViewBody(String catalogName, String dbName, String tableName) {
            if (viewExpansionDepth >= MAX_PRE_RESOLVED_VIEW_DEPTH) {
                return;
            }
            Table table;
            try {
                table = metadataMgr.getTable(session, catalogName, dbName, tableName);
            } catch (RuntimeException e) {
                return;
            }
            if (!(table instanceof View view)) {
                return;
            }
            QueryStatement body;
            try {
                body = view.getQueryStatement();
            } catch (RuntimeException e) {
                return;
            }
            captureViewBody(view, body);
        }

        /**
         * Same as above for a view in an external catalog. Its body has to come from
         * {@link ConnectorView#getQueryStatement()} -- that one applies the SQL dialect and qualifies the
         * relations inside -- while the key has to be the throwaway {@link View} expansion will look it up
         * with.
         */
        private void preResolveConnectorViewBody(ConnectorView connectorView) {
            if (viewExpansionDepth >= MAX_PRE_RESOLVED_VIEW_DEPTH) {
                return;
            }
            QueryStatement body;
            try {
                body = connectorView.getQueryStatement();
            } catch (RuntimeException e) {
                return;
            }
            captureViewBody(asViewForPreResolve(connectorView), body);
        }

        private void captureViewBody(View view, QueryStatement body) {
            // A view body is its own name scope: a CTE declared by the enclosing statement must not shadow a
            // table named inside it. Walk the body with the enclosing scopes set aside.
            Deque<Set<String>> enclosingCtes = new ArrayDeque<>(cteNameStack);
            cteNameStack.clear();
            viewExpansionDepth++;
            try {
                // Nested views are reached by recursion: the body's own relations run through visitTable.
                visit(body);
            } catch (RuntimeException e) {
                // Pre-resolution is an optimization. Whatever this was, the locked analyzer will meet it
                // again and is the one that gets to report it.
                return;
            } finally {
                viewExpansionDepth--;
                cteNameStack.clear();
                cteNameStack.addAll(enclosingCtes);
            }
            session.getPreResolvedState().viewBodies().put(view, body);
        }

        /**
         * The throwaway {@link View} that {@code resolveTableRef} mints for a connector view, rebuilt here so
         * the body is filed under the same identity and definition text the expansion will look it up with.
         */
        private View asViewForPreResolve(ConnectorView connectorView) {
            View view = new View(connectorView.getId(), connectorView.getName(), connectorView.getFullSchema(),
                    connectorView.getType());
            view.setInlineViewDefWithSqlMode(connectorView.getInlineViewDef(), 0);
            return view;
        }

        private Table refreshFilesystemExternalTable(String catalogName, String dbName,
                                                     TableName tableName, Table resolvedTable) {
            // Read twice -- directly and through a view, say -- it is refreshed once and bound to one object.
            Table refreshedTable = InsertSourceRefresher.refreshedTable(session, resolvedTable);
            if (refreshedTable == null) {
                refreshedTable = InsertSourceRefresher.refreshAndReload(session, catalogName, dbName,
                        tableName.getTbl(), resolvedTable);
            }
            // A table gone by now is left to the refresh after analysis, which fails the statement for it.
            return refreshedTable != null ? refreshedTable : resolvedTable;
        }

        @Override
        public Void visitInsertStatement(InsertStmt statement, Void context) {
            // An internal target's metadata is deliberately not touched here -- that is the object the lock
            // is taken for. An external one is pre-resolved, because the lock covers nothing about it and
            // resolving it under the lock only binds the hold time to that catalog. Not for the targets
            // that are built from the statement, such as files() and blackhole.
            preResolveInsertTarget(statement, false);
            if (statement.getQueryStatement() != null) {
                visit(statement.getQueryStatement());
            }
            return null;
        }

        @Override
        public Void visitCreateTableAsSelectStatement(CreateTableAsSelectStmt statement, Void context) {
            // The target table does not exist yet, so it is not resolved as a table; for an external target,
            // what CreateTableAnalyzer asks its catalog is, see preResolveExternalCreateTarget. The query part
            // is walked like any other; the INSERT the CTAS carries is not, since its target is that same table.
            preResolveExternalCreateTarget(statement.getCreateTableStmt());
            if (statement.getQueryStatement() != null) {
                visit(statement.getQueryStatement());
            }
            return null;
        }

        @Override
        public Void visitNormalizedTableFunction(NormalizedTableFunctionRelation node, Void context) {
            if (node.getRight() != null) {
                visit(node.getRight(), context);
            }
            return null;
        }

        @Override
        public Void visitTableFunction(TableFunctionRelation node, Void context) {
            if (node.getQueryTable() != null) {
                return null;
            }

            JdbcQueryTableFunctionName functionName =
                    tryParseCanonicalJdbcQueryTableFunctionName(node.getFunctionName().getFunction());
            if (functionName == null) {
                return null;
            }

            if (node.getColumnOutputNames() != null) {
                return null;
            }

            List<Expr> args = node.getFunctionParams().exprs();
            List<String> argNames = node.getFunctionParams().getExprsNames();
            if (args.size() != 1 || (argNames != null && !argNames.isEmpty())) {
                return null;
            }

            Expr queryExpr = args.get(0);
            if (!(queryExpr instanceof StringLiteral)) {
                return null;
            }

            String passThroughQuery;
            try {
                passThroughQuery = JDBCTable.normalizePassThroughQuery(((StringLiteral) queryExpr).getStringValue());
            } catch (IllegalArgumentException e) {
                return null;
            }

            Optional<ConnectorMetadata> metadata = metadataMgr.getOptionalMetadata(functionName.catalogName);
            if (metadata.isEmpty()) {
                return null;
            }

            JDBCTable jdbcTable;
            try (Timer ignored = Tracers.watchScope("AnalyzeTable")) {
                jdbcTable = resolveJdbcQueryTable(functionName, passThroughQuery);
            }
            node.setQueryTable(jdbcTable);
            return null;
        }

        private boolean isCteName(String name) {
            if (cteNameStack.isEmpty()) {
                return false;
            }
            for (Set<String> names : cteNameStack) {
                if (names.contains(name)) {
                    return true;
                }
            }
            return false;
        }
    }

    /**
     * The body the unlocked pre-pass already parsed and resolved the external tables of, when it got to this
     * view and the view has not been redefined since. Null means expand it here, as before.
     */
    private QueryStatement takePreResolvedViewBody(View view) {
        return session.getPreResolvedState().viewBodies().take(view);
    }

    public Table resolveTable(TableRelation tableRelation) {
        TableName tableName = tableRelation.getName();
        try {
            tableName.normalization(session);
            String catalogName = tableName.getCatalog();
            String dbName = tableName.getDb();
            String tbName = tableName.getTbl();
            if (Strings.isNullOrEmpty(dbName)) {
                ErrorReport.reportAnalysisException(ErrorCode.ERR_NO_DB_ERROR);
            }

            if (!GlobalStateMgr.getCurrentState().getCatalogMgr().catalogExists(catalogName)) {
                ErrorReport.reportAnalysisException(ErrorCode.ERR_BAD_CATALOG_ERROR, catalogName);
            }

            Database db;
            try (Timer ignored = Tracers.watchScope("AnalyzeDatabase")) {
                db = metadataMgr.getDb(session, catalogName, dbName);
            }

            MetaUtils.checkDbNullAndReport(db, dbName);

            Table table = null;
            if (tableRelation.isSyncMVQuery()) {
                try (Timer ignored = Tracers.watchScope("AnalyzeSyncMV")) {
                    // [_SYNC_MV_] gives a materialized index name where a table name goes.
                    String indexName = tbName;
                    List<Pair<Table, MaterializedIndexMeta>> materializedIndexes =
                            GlobalStateMgr.getCurrentState().getLocalMetastore().getMaterializedViewIndexes(dbName,
                                    indexName, session.getSessionId());
                    if (materializedIndexes.size() > 1) {
                        // A rollup's name is unique only in its table. Which of them a read would get is up to the
                        // order of a hash map, and can change as tables come and go: refuse to pick one.
                        throw new SemanticException("Duplicate rollup name '%s': more than one table has a rollup "
                                + "of that name", indexName);
                    }
                    Pair<Table, MaterializedIndexMeta> materializedIndex =
                            materializedIndexes.isEmpty() ? null : materializedIndexes.get(0);
                    if (materializedIndex != null) {
                        if (!materializedIndex.second.isSyncMvUsable()) {
                            // No reason here: analysis runs before authorization. SHOW MATERIALIZED VIEWS has it.
                            throw new SemanticException("Synchronous materialized view %s is not available; "
                                    + "see SHOW MATERIALIZED VIEWS", indexName);
                        }
                        Table mvTable = materializedIndex.first;
                        Preconditions.checkState(mvTable != null);
                        Preconditions.checkState(mvTable instanceof OlapTable);
                        OlapTable mvOlapTable = new OlapTable(mvTable.getType());
                        // Known: when a statement is planned, PlannerMetaLocker collects the base table of a
                        // [_SYNC_MV_] relation by its index name, so this copy is taken under its READ lock. But not
                        // every analysis runs under the planner lock -- CREATE VIEW analyzes its query holding none --
                        // and the copy is taken all the same. Tracked as 2-g in the FE lock todo: the analyzer is to
                        // stop copying, leaving the copy to the planner.
                        try (SnapshotCopyValidator.KnownViolation known = SnapshotCopyValidator.exemptKnownViolation(
                                "[_SYNC_MV_] base table copied by analysis outside the planner lock (2-g)")) {
                            ((OlapTable) mvTable).copyOnlyForQuery(mvOlapTable);
                        }
                        // Copy the necessary olap table meta to avoid changing original meta;
                        mvOlapTable.setBaseIndexMetaId(materializedIndex.second.getIndexMetaId());
                        // The selected index can give same-named columns different key or aggregate properties.
                        // Update only the query copy; catalog schema rebuilding also invalidates shared statistics.
                        List<Column> querySchema = new ArrayList<>(materializedIndex.second.getSchema());
                        Set<String> addedColumnNames = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
                        querySchema.forEach(column -> addedColumnNames.add(column.getName()));
                        for (Column column : mvOlapTable.getFullSchema()) {
                            if (addedColumnNames.add(column.getName())) {
                                querySchema.add(column);
                            }
                        }
                        mvOlapTable.setNewFullSchema(querySchema);
                        table = mvOlapTable;
                    }
                }
            } else {
                // treat it as a temporary table first
                try (Timer ignored = Tracers.watchScope("AnalyzeTemporaryTable")) {
                    table = metadataMgr.getTemporaryTable(session.getSessionId(), catalogName, db.getId(), tbName);
                }
                if (table == null) {
                    try (Timer ignored = Tracers.watchScope("AnalyzeTable")) {
                        table = metadataMgr.getTable(session, catalogName, dbName, tbName);
                    }
                }
            }

            if (table == null) {
                ErrorReport.reportAnalysisException(ErrorCode.ERR_BAD_TABLE_ERROR, dbName + "." + tbName);
            }

            if (table.isNativeTableOrMaterializedView() &&
                    (((OlapTable) table).getState() == OlapTable.OlapTableState.RESTORE
                            || ((OlapTable) table).getState() == OlapTable.OlapTableState.RESTORE_WITH_LOAD)) {
                ErrorReport.reportAnalysisException(ErrorCode.ERR_BAD_TABLE_STATE, "RESTORING");
            }

            PartitionRef partitionNamesObject = tableRelation.getPartitionNames();
            if (table.isExternalTableWithFileSystem() && partitionNamesObject != null) {
                throw unsupportedException("Unsupported table type for partition clause, type: " + table.getType());
            }
            // PARTITION (col = value) keeps the value apart from the partition names, and no read path resolves it,
            // so it would read no partition of a partitioned table and every row of an unpartitioned one.
            if (partitionNamesObject != null && partitionNamesObject.isKeyPartitionNames()) {
                throw unsupportedException(String.format("PARTITION (column = value) is not supported when reading "
                        + "table '%s'; specify partition names, as in PARTITION (p1), or filter the rows with WHERE",
                        table.getName()));
            }

            if (partitionNamesObject != null && table.isNativeTable()) {
                List<String> partitionNames = partitionNamesObject.getPartitionNames();
                if (partitionNames != null) {
                    boolean isTemp = partitionNamesObject.isTemp();
                    for (String partitionName : partitionNames) {
                        Partition partition = table.getPartition(partitionName, isTemp);
                        if (partition == null) {
                            throw new SemanticException("Unknown partition '%s' in table '%s'", partitionName,
                                    table.getName());
                        }
                    }
                }
            }

            if (table instanceof OlapTable) {
                ((OlapTable) table).maySetDatabaseId(db.getId());
            }

            return table;
        } catch (AnalysisException e) {
            throw new SemanticException(e.getMessage());
        }
    }

    private Table resolveTableFunctionTable(Map<String, String> properties, Consumer<TableFunctionTable> pushDownSchemaFunc) {
        try {
            return new TableFunctionTable(properties, pushDownSchemaFunc);
        } catch (DdlException e) {
            throw new StorageAccessException(e);
        }
    }

    private void analyzeExpression(Expr expr, AnalyzeState analyzeState, Scope scope) {
        ExpressionAnalyzer.analyzeExpression(expr, analyzeState, scope, session);
    }

    public static void checkJoinEqual(Expr expr) {
        if (expr instanceof BinaryPredicate) {
            for (Expr child : expr.getChildren()) {
                if (!child.getType().canJoinOn()) {
                    throw new SemanticException(Type.NOT_SUPPORT_JOIN_ERROR_MSG);
                }
            }
        } else {
            for (Expr child : expr.getChildren()) {
                checkJoinEqual(child);
            }
        }
    }

    // Support alias referring to select item
    // eg: select trim(c1) as a, trim(c2) as b, concat(a,',', b) from t1
    // Note: alias in where clause is not handled now
    // eg: select trim(c1) as a, trim(c2) as b, concat(a,',', b) from t1 where a != 'x'
    static class RewriteAliasVisitor implements AstVisitorExtendInterface<Expr, Void> {
        private final Map<String, Expr> aliases = new HashMap<>();
        private final Set<String> aliasesMaybeAmbiguous = new HashSet<>();
        private final Map<String, Expr> resolvedAliases = new HashMap<>();
        private final LinkedList<String> resolvingAlias = new LinkedList<>();
        private final Scope sourceScope;
        private final ConnectContext session;
        // Track whether we're currently inside a FunctionCallExpr or AnalyticExpr to detect nested aggregation/analytic
        private boolean insideAggregateOrAnalyticFunction = false;

        public RewriteAliasVisitor(Scope sourceScope, ConnectContext session) {
            this.sourceScope = sourceScope;
            this.session = session;
        }

        @Override
        public Expr visitExpression(Expr expr, Void context) {
            for (int i = 0; i < expr.getChildren().size(); ++i) {
                expr.setChild(i, visit(expr.getChild(i)));
            }
            return expr;
        }

        @Override
        public Expr visitFunctionCall(FunctionCallExpr funcCall, Void context) {
            // Track that we're inside a function call
            insideAggregateOrAnalyticFunction |= ExprUtils.isAggregateFunction(funcCall.getFunctionName());
            // Visit children
            for (int i = 0; i < funcCall.getChildren().size(); ++i) {
                funcCall.setChild(i, visit(funcCall.getChild(i)));
            }
            return funcCall;
        }

        @Override
        public Expr visitAnalyticExpr(AnalyticExpr analyticExpr, Void context) {
            // Track that we're inside an analytic expression
            insideAggregateOrAnalyticFunction = true;
            // Visit children
            for (int i = 0; i < analyticExpr.getChildren().size(); ++i) {
                analyticExpr.setChild(i, visit(analyticExpr.getChild(i)));
            }
            return analyticExpr;
        }

        @Override
        public Expr visitSlot(SlotRef slotRef, Void context) {
            // We treat it as column name rather than alias when table name is specified
            if (slotRef.getTblNameWithoutAnalyzed() != null) {
                return slotRef;
            }
            // Alias is case-insensitive
            String ref = slotRef.getColumnName().toLowerCase();
            Expr e = aliases.get(ref);
            // Ignore slot rewrite if the `slotRef` is not in alias map
            if (e == null) {
                return slotRef;
            }
            // If alias is same with table column name where this alias is defined, we directly use table column name.
            // eg: DATE(pt) as pt
            if (ref.equals(resolvingAlias.peekLast())) {
                return slotRef;
            }
            // If alias is same with table column name, we directly use table column name.
            // Otherwise, we treat it as alias.
            // It behaves the same as that in `SelectAnalyzer.RewriteAliasVisitor`
            // eg: select trim(t1a) as t1c, concat(t1c,','),t1c from test_all_type
            if (sourceScope.tryResolveField(slotRef).isPresent() &&
                    !session.getSessionVariable().getEnableGroupbyUseOutputAlias()) {
                return slotRef;
            }
            // If the alias matches the source column name and the alias expression is an aggregation/analytic function,
            // and we're inside another function call or analytic expression, use the source column
            // directly instead of the aggregation/analytic expression to avoid nested aggregation/analytic.
            // For example: sum(input_count) as input_count, then sum(case when ... then input_count else 0 end)
            // should use the source column input_count, not sum(input_count)
            // Similarly: sum(input_count) over() as input_count, then sum(case when ... then input_count else 0 end) over()
            // should use the source column input_count, not sum(input_count) over()
            if (sourceScope.tryResolveField(slotRef).isPresent() && (insideAggregateOrAnalyticFunction)) {
                // Check if alias expression is an AnalyticExpr
                if (e instanceof AnalyticExpr) {
                    return slotRef;
                }
                // Check if alias expression is a FunctionCallExpr that is aggregate or analytic
                if (e instanceof FunctionCallExpr) {
                    FunctionCallExpr funcCall = (FunctionCallExpr) e;
                    if (ExprUtils.isAggregateFunction(funcCall.getFunctionName())) {
                        return slotRef;
                    }
                }
            }
            // Referring to a duplicated alias is ambiguous
            if (aliasesMaybeAmbiguous.contains(ref)) {
                throw new SemanticException("Column " + ref + " is ambiguous", slotRef.getPos());
            }
            // Use short circuit to avoid duplicated resolving of same alias
            if (resolvedAliases.containsKey(ref)) {
                return resolvedAliases.get(ref);
            }
            if (resolvingAlias.contains(ref)) {
                throw new SemanticException("Cyclic aliases: " + ref, slotRef.getPos());
            }

            // Use resolvingAliases to detect cyclic aliases
            resolvingAlias.add(ref);
            e = visit(e);
            resolvedAliases.put(ref, e);
            resolvingAlias.removeLast();
            return e;
        }

        @Override
        public Expr visitSelect(SelectRelation selectRelation, Void context) {
            // Collect alias in select relation
            for (SelectListItem item : selectRelation.getSelectList().getItems()) {
                String alias = item.getAlias();
                if (item.getAlias() == null) {
                    continue;
                }

                // Alias is case-insensitive
                Expr lastAssociatedExpr = aliases.putIfAbsent(alias.toLowerCase(), item.getExpr());
                if (lastAssociatedExpr != null) {
                    // Duplicate alias is allowed, eg: select a.v1 as v, a.v2 as v from t0 a,
                    // But it should be ambiguous when the alias is used in the order by expr,
                    // eg: select a.v1 as v, a.v2 as v from t0 a order by v
                    aliasesMaybeAmbiguous.add(alias.toLowerCase());
                }
            }
            if (aliases.isEmpty()) {
                return null;
            }
            for (SelectListItem item : selectRelation.getSelectList().getItems()) {
                insideAggregateOrAnalyticFunction = false;
                if (item.getExpr() == null) {
                    continue;
                }
                if (item.getAlias() == null) {
                    item.setExpr(visit(item.getExpr()));
                    continue;
                }
                // Alias is case-insensitive
                String alias = item.getAlias().toLowerCase();
                resolvingAlias.add(alias);
                // Can't use computeIfAbsent here due to resolvedAliases is also modified in `visitSlot`,
                // otherwise `ConcurrentModificationException` will be thrown
                Expr rewrittenExpr = resolvedAliases.containsKey(alias) && !aliasesMaybeAmbiguous.contains(alias)
                        ? resolvedAliases.get(alias) : visit(item.getExpr());
                resolvedAliases.putIfAbsent(alias, rewrittenExpr);
                item.setExpr(rewrittenExpr);
                resolvingAlias.removeLast();
            }
            return null;
        }
    }

    private static class AsofJoinConditionValidator {
        // Which side of the join an operand of the temporal condition reads its columns from.
        private enum OperandSide {
            LEFT,
            RIGHT,
            BOTH,
            // Reads neither child: a constant, or a column of an enclosing query.
            NONE
        }

        private final Scope leftScope;
        private final Scope rightScope;
        private int equalityPredicateCount = 0;
        private int inequalityPredicateCount = 0;
        private boolean containsOrOperator = false;

        AsofJoinConditionValidator(Scope leftScope, Scope rightScope) {
            this.leftScope = leftScope;
            this.rightScope = rightScope;
        }

        public void validate(Expr joinPredicate) {
            visit(joinPredicate);

            if (equalityPredicateCount == 0) {
                throw new SemanticException("ASOF JOIN requires at least one equality condition in join ON clause");
            }

            if (inequalityPredicateCount == 0) {
                throw new SemanticException("ASOF JOIN requires exactly one temporal inequality condition in join ON clause");
            }

            if (inequalityPredicateCount > 1) {
                throw new SemanticException("ASOF JOIN supports only one inequality condition in join ON clause, found: " +
                        inequalityPredicateCount);
            }
        }

        private void visit(Expr expr) {
            if (expr instanceof CompoundPredicate compound) {
                if (compound.getOp() == CompoundPredicate.Operator.OR) {
                    containsOrOperator = true;
                }
                visit(compound.getChild(0));
                visit(compound.getChild(1));
            } else if (expr instanceof BinaryPredicate binary) {
                if (binary.getOp() == BinaryType.EQ) {
                    equalityPredicateCount++;
                } else if (binary.getOp().isRange()) {
                    inequalityPredicateCount++;
                    validateTemporalConditionTypes(binary);
                    validateTemporalConditionSides(binary);
                } else {
                    throw new SemanticException("ASOF JOIN does not support '" + binary.getOp() + "' operator " +
                            "in join ON clause");
                }
            }

            if (containsOrOperator) {
                throw new SemanticException("ASOF JOIN conditions do not support OR operators in join ON clause");
            }
        }

        private void validateTemporalConditionTypes(BinaryPredicate predicate) {
            Type leftType = predicate.getChild(0).getType();
            Type rightType = predicate.getChild(1).getType();

            if (!isTemporalOrderingType(leftType) || !isTemporalOrderingType(rightType)) {
                throw new SemanticException(
                        "ASOF JOIN temporal condition supports only BIGINT, DATE, or DATETIME types in join ON clause, found: " +
                                leftType.toSql() + " and " + rightType.toSql() + ". predicate: " + ExprToSql.toMySql(predicate)
                );
            }
        }

        private boolean isTemporalOrderingType(Type type) {
            return type.isBigint() || type.isDate() || type.isDatetime();
        }

        // The temporal condition is what the ASOF match is computed on: the BE reads one operand from
        // the probe chunk and the other from the build chunk. If both operands read the same side there
        // is no temporal relation between the two tables at all, and the BE ends up asking the build
        // chunk for a column that only the probe side carries.
        private void validateTemporalConditionSides(BinaryPredicate predicate) {
            OperandSide leftOperandSide = operandSide(predicate.getChild(0));
            OperandSide rightOperandSide = operandSide(predicate.getChild(1));

            // Exactly one operand per side, in either order. Anything else - both operands on one side, an
            // operand mixing the two, or an operand that reads neither child (a constant, an outer
            // reference) - leaves the join without a temporal column on one of its sides.
            boolean relatesTheTwoSides =
                    (leftOperandSide == OperandSide.LEFT && rightOperandSide == OperandSide.RIGHT) ||
                            (leftOperandSide == OperandSide.RIGHT && rightOperandSide == OperandSide.LEFT);

            if (!relatesTheTwoSides) {
                throw new SemanticException(
                        "ASOF JOIN temporal condition must compare a column from the left side of the join "
                                + "with a column from the right side, found: " + ExprToSql.toMySql(predicate),
                        predicate.getPos());
            }
        }

        private OperandSide operandSide(Expr operand) {
            List<SlotRef> slotRefs = Lists.newArrayList();
            operand.collect(SlotRef.class, slotRefs);

            boolean readsLeft = false;
            boolean readsRight = false;
            for (SlotRef slotRef : slotRefs) {
                if (readsScope(leftScope, slotRef)) {
                    readsLeft = true;
                } else if (readsScope(rightScope, slotRef)) {
                    readsRight = true;
                }
            }

            if (readsLeft && readsRight) {
                return OperandSide.BOTH;
            } else if (readsLeft) {
                return OperandSide.LEFT;
            } else if (readsRight) {
                return OperandSide.RIGHT;
            }
            return OperandSide.NONE;
        }

        // Only this scope's own fields count. `Scope.tryResolveField` walks up to the parent scope, which
        // resolves an outer query's column here: with a chained join whose left child is itself a join (that
        // scope does have a parent), a right-side column that shares its name with an outer relation would be
        // charged to the left side and a perfectly valid join rejected.
        private boolean readsScope(Scope scope, SlotRef slotRef) {
            return !scope.getRelationFields().resolveFields(slotRef).isEmpty();
        }
    }
}
