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

package com.starrocks.sql.formatter;

import com.google.common.base.Joiner;
import com.starrocks.catalog.TableName;
import com.starrocks.common.util.ParseUtil;
import com.starrocks.sql.analyzer.AnalyzerUtils;
import com.starrocks.sql.analyzer.Field;
import com.starrocks.sql.ast.CTERelation;
import com.starrocks.sql.ast.JoinRelation;
import com.starrocks.sql.ast.NormalizedTableFunctionRelation;
import com.starrocks.sql.ast.OrderByElement;
import com.starrocks.sql.ast.ParseNode;
import com.starrocks.sql.ast.QueryPeriod;
import com.starrocks.sql.ast.SelectList;
import com.starrocks.sql.ast.SelectListItem;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.SubqueryRelation;
import com.starrocks.sql.ast.TableFunctionRelation;
import com.starrocks.sql.ast.TableRelation;
import com.starrocks.sql.ast.TableSampleClause;
import com.starrocks.sql.ast.ValuesRelation;
import com.starrocks.sql.ast.ViewRelation;
import com.starrocks.sql.ast.expression.ArrayExpr;
import com.starrocks.sql.ast.expression.CaseExpr;
import com.starrocks.sql.ast.expression.CompoundPredicate;
import com.starrocks.sql.ast.expression.DateLiteral;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprToSql;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.ast.expression.FieldReference;
import com.starrocks.sql.ast.expression.InPredicate;
import com.starrocks.sql.ast.expression.LargeInPredicate;
import com.starrocks.sql.ast.expression.LimitElement;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.MapExpr;
import com.starrocks.sql.ast.expression.Parameter;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.type.MapType;
import com.starrocks.type.Type;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

import static java.util.stream.Collectors.toList;

public class AST2SQLVisitor extends AST2StringVisitor {
    private static final int MASSIVE_COMPOUND_LIMIT = 16;

    // use options:
    //   columnSimplifyTableName;
    //   columnWithTableName;
    //   enableDigest;
    //   enableNewLine;
    //   enableMassiveExpr;
    //   printActualSelectItem;
    //   enableHints;
    public static AST2SQLVisitor withOptions(FormatOptions options) {
        AST2SQLVisitor visitor = new AST2SQLVisitor();
        visitor.options = options;
        return visitor;
    }

    /**
     * Whether the text keeps its historical form. Persisted SQL digest blacklists and SPM baselines depend on it, and
     * SPM keeps it while serializing concrete plan bindings with literals, so it is separate from the literal
     * placeholders that {@code options.isEnableDigest()} controls.
     */
    protected boolean useLegacyDigestText() {
        return options.isEnableDigest();
    }

    /**
     * Always writes the NULL ordering. Which ordering a bare ASC / DESC means depends on the sql_mode the text is
     * parsed under (SORT_NULLS_LAST), and a view definition is parsed again under the sql_mode it was created with,
     * so leaving out the "default" would change the ordering for a mode where it is not the default. The digest
     * text keeps its historical form, which leaves the default out.
     */
    @Override
    protected String renderOrderByElement(OrderByElement node, String renderedExpr) {
        if (useLegacyDigestText() || node.getNullsFirstParam() == null) {
            return super.renderOrderByElement(node, renderedExpr);
        }
        return renderedExpr + (node.getIsAsc() ? " ASC" : " DESC") +
                (node.getNullsFirstParam() ? " NULLS FIRST" : " NULLS LAST");
    }

    // --------------------------------------- Statement -------------------------------------------------
    private String buildColumnName(TableName tableName, String fieldName, String columnName) {
        String res = "";
        if (tableName != null && options.isColumnWithTableName()) {
            if (!options.isColumnSimplifyTableName()) {
                res = tableName.toSql();
            } else {
                res = "`" + tableName.getTbl() + "`";
            }
            res += ".";
        }

        res += '`' + fieldName + '`';
        if (columnName != null && !fieldName.equalsIgnoreCase(columnName)) {
            res += " AS `" + columnName + "`";
        }
        return res;
    }

    private String buildStructColumnName(TableName tableName, String fieldName, String columnName) {
        String res = "";
        if (tableName != null) {
            if (!options.isColumnSimplifyTableName()) {
                res = tableName.toSql();
            } else {
                res = "`" + tableName.getTbl() + "`";
            }
            res += ".";
        }

        fieldName = handleColumnName(fieldName);
        res += fieldName;

        if (columnName != null) {
            columnName = handleColumnName(columnName);
            if (!fieldName.equalsIgnoreCase(columnName)) {
                res += " AS " + columnName;
            }
        }
        return res;
    }

    // Consider struct, like fieldName = a.b.c, columnName = a.b.c
    private String handleColumnName(String name) {
        String[] fields = name.split("\\.");
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < fields.length; i++) {
            sb.append("`");
            sb.append(fields[i]);
            sb.append("`");
            if (i < fields.length - 1) {
                sb.append(".");
            }
        }
        return sb.toString();
    }

    @Override
    public String visitNode(ParseNode node, Void context) {
        return "";
    }

    @Override
    public String visitSelect(SelectRelation stmt, Void context) {
        StringBuilder sqlBuilder = new StringBuilder();
        SelectList selectList = stmt.getSelectList();
        sqlBuilder.append("SELECT ");

        // add hint
        if (options.isEnableHints() && selectList.getHintNodes() != null) {
            sqlBuilder.append(extractHintStr(selectList.getHintNodes()));
        }

        if (selectList.isDistinct()) {
            sqlBuilder.append("DISTINCT ");
        }

        if (options.isEnablePrettyFormat()) {
            // Pretty format: each column on a new line with proper indentation
            // Increase indent BEFORE visiting items so nested expressions get correct indent
            options.increaseIndent();
            try {
                List<String> selectItems = visitSelectItemList(stmt);
                if (!selectItems.isEmpty()) {
                    for (int i = 0; i < selectItems.size(); i++) {
                        if (i > 0) {
                            sqlBuilder.append(",");
                        }
                        sqlBuilder.append(options.indent());
                        sqlBuilder.append(selectItems.get(i));
                    }
                }
            } finally {
                options.decreaseIndent();
            }
        } else {
            // Default format: comma-separated on same line
            List<String> selectItems = visitSelectItemList(stmt);
            sqlBuilder.append(Joiner.on(", ").join(selectItems));
        }

        String fromClause = visit(stmt.getRelation());
        if (fromClause != null) {
            sqlBuilder.append(options.newLine()).append("FROM ");
            sqlBuilder.append(fromClause);
        }

        if (stmt.hasWhereClause()) {
            sqlBuilder.append(options.newLine()).append("WHERE ");
            sqlBuilder.append(visit(stmt.getWhereClause()));
        }

        if (stmt.hasGroupByClause()) {
            sqlBuilder.append(options.newLine()).append("GROUP BY ");
            sqlBuilder.append(visit(stmt.getGroupByClause()));
        }

        if (stmt.hasHavingClause()) {
            sqlBuilder.append(options.newLine()).append("HAVING ");
            sqlBuilder.append(visit(stmt.getHavingClause()));
        }

        return sqlBuilder.toString();
    }

    protected List<String> visitSelectItemList(SelectRelation stmt) {
        if (options.isPrintActualSelectItem() && CollectionUtils.isNotEmpty(stmt.getOutputExpression())) {
            List<String> selectListString = new ArrayList<>();
            List<String> columnNameList = stmt.getColumnOutputNames();
            for (int i = 0; i < stmt.getOutputExpression().size(); ++i) {
                Expr expr = stmt.getOutputExpression().get(i);
                String columnName = columnNameList.get(i);

                if (expr instanceof FieldReference) {
                    Field field = stmt.getScope().getRelationFields().getFieldByIndex(i);
                    selectListString.add(buildColumnName(field.getRelationAlias(), field.getName(), columnName));
                } else if (expr instanceof SlotRef slot) {
                    if (slot.getOriginType().isStructType()) {
                        selectListString.add(buildStructColumnName(slot.getTblNameWithoutAnalyzed(),
                                slot.getColumnName(), columnName));
                    } else {
                        selectListString.add(buildColumnName(slot.getTblNameWithoutAnalyzed(), slot.getColumnName(),
                                columnName));
                    }
                } else if (columnName != null) {
                    selectListString.add(visit(expr) + " AS " + ParseUtil.backquote(columnName));
                } else {
                    selectListString.add(visit(expr));
                }
            }
            return selectListString;
        } else {
            List<String> selectListString = new ArrayList<>();
            for (SelectListItem item : stmt.getSelectList().getItems()) {
                if (item.isStar()) {
                    String tmp = "";
                    if (item.getTblName() != null) {
                        tmp = item.getTblName() + ".*";
                    } else {
                        tmp = "*";
                    }
                    if (!item.getExcludedColumns().isEmpty()) {
                        tmp += " EXCLUDE ( ";
                        tmp += item.getExcludedColumns().stream()
                                .map(ParseUtil::backquote)
                                .collect(Collectors.joining(","));
                        tmp += " ) ";
                    }
                    selectListString.add(tmp);
                } else if (item.getExpr() != null) {
                    Expr expr = item.getExpr();
                    String str = visit(expr);
                    if (StringUtils.isNotEmpty(item.getAlias())) {
                        str += " AS " + ParseUtil.backquote(item.getAlias());
                    }
                    selectListString.add(str);
                }
            }
            return selectListString;
        }
    }

    @Override
    public String visitJoin(JoinRelation relation, Void context) {
        String join;
        if (options.isEnableHints()) {
            join = super.visitJoin(relation, context);
        } else {
            String hints = relation.getJoinHint();
            relation.setJoinHint(null);
            join = super.visitJoin(relation, context);
            relation.setJoinHint(hints);
        }
        return join;
    }

    @Override
    public String visitCTE(CTERelation relation, Void context) {
        StringBuilder sqlBuilder = new StringBuilder();
        sqlBuilder.append("`" + relation.getName() + "`");

        if (relation.isResolvedInFromClause()) {
            if (relation.getAlias() != null) {
                sqlBuilder.append(" AS ").append(relation.getAlias().getTbl());
            }
            return sqlBuilder.toString();
        }

        if (relation.getColumnOutputNames() != null && !options.isHideCteColumnNames()) {
            sqlBuilder.append(" (")
                    .append(Joiner.on(", ").join(
                            relation.getColumnOutputNames().stream().map(c -> "`" + c + "`").collect(toList())))
                    .append(")");
        }
        
        sqlBuilder.append(" AS (");

        if (options.isEnablePrettyFormat()) {
            options.increaseIndent();
            try {
                sqlBuilder.append(options.indent());
                sqlBuilder.append(visit(relation.getCteQueryStatement()));
            } finally {
                options.decreaseIndent();
            }
            sqlBuilder.append(options.indent()).append(")");
        } else {
            sqlBuilder.append(visit(relation.getCteQueryStatement()));
            sqlBuilder.append(") ");
        }
        if (relation.getMaterializationHint() == CTERelation.CTEMaterializationHint.MATERIALIZED) {
            sqlBuilder.append("[materialized] ");
        } else if (relation.getMaterializationHint() == CTERelation.CTEMaterializationHint.NOT_MATERIALIZED) {
            sqlBuilder.append("[not_materialized] ");
        }

        return sqlBuilder.toString();
    }

    @Override
    public String visitQueryStatement(com.starrocks.sql.ast.QueryStatement stmt, Void context) {
        // Only override if pretty format is enabled
        if (!options.isEnablePrettyFormat()) {
            return super.visitQueryStatement(stmt, context);
        }
        
        // Pretty format implementation
        StringBuilder sqlBuilder = new StringBuilder();
        com.starrocks.sql.ast.QueryRelation queryRelation = stmt.getQueryRelation();

        // Format WITH clause with proper line breaks
        if (queryRelation.hasWithClause()) {
            sqlBuilder.append("WITH ");
            java.util.List<CTERelation> cteRelations = queryRelation.getCteRelations();
            
            for (int i = 0; i < cteRelations.size(); i++) {
                if (i > 0) {
                    sqlBuilder.append(",");
                    sqlBuilder.append(options.newLine());
                }
                sqlBuilder.append(visit(cteRelations.get(i)));
            }
            sqlBuilder.append(options.newLine());
        }

        // Main query
        sqlBuilder.append(visit(queryRelation));

        // ORDER BY clause
        if (queryRelation.hasOrderByClause()) {
            sqlBuilder.append(" ORDER BY ").append(visitOrderByClause(queryRelation)).append(" ");
        }

        // LIMIT clause
        if (queryRelation.getLimit() != null) {
            sqlBuilder.append(visit(queryRelation.getLimit()));
        }
        
        return sqlBuilder.toString();
    }

<<<<<<< HEAD
=======
    /**
     * A DELETE with its hints, table, PARTITION, TABLET and WHERE, in the order its grammar takes them. The audit log,
     * the query history and the profile record this SQL for a DELETE sent along with other statements, and its digest
     * form for any DELETE once SQL is desensitized in logs; the SQL digest is computed from that form too. PARTITION is
     * written as for a table in a FROM clause. Tablet ids stay in the digest form, as partition names do: they name
     * what the DELETE deletes from. USING, WITH and an Iceberg branch (FOR VERSION AS OF) are not written.
     */
    @Override
    public String visitDeleteStatement(DeleteStmt delete, Void context) {
        StringBuilder sb = new StringBuilder("DELETE ");
        if (options.isEnableHints() && delete.getHintNodes() != null) {
            sb.append(extractHintStr(delete.getHintNodes()));
        }
        sb.append("FROM ").append(TableName.fromTableRef(delete.getTableRef()).toSql());
        sb.append(partitionClause(delete.getPartitionNames()));
        sb.append(idListClause("TABLET", delete.getTabletIds()));
        if (delete.getWherePredicate() != null) {
            sb.append(" WHERE ").append(visit(delete.getWherePredicate()));
        }
        return sb.toString();
    }

>>>>>>> 328fa4599b3 ([BugFix][RB-2998] Keep the TABLET and REPLICA clauses in view definitions (#75305))
    @Override
    public String visitSubqueryRelation(SubqueryRelation node, Void context) {
        StringBuilder sqlBuilder = new StringBuilder("(" + visit(node.getQueryStatement()) + ")");

        if (node.getAlias() != null) {
            sqlBuilder.append(" ").append(ParseUtil.backquote(node.getAlias().getTbl()));

            if (node.getExplicitColumnNames() != null) {
                List<String> explicitColNames = new ArrayList<>();
                node.getExplicitColumnNames().forEach(e -> explicitColNames.add(ParseUtil.backquote(e)));
                sqlBuilder.append("(");
                sqlBuilder.append(Joiner.on(",").join(explicitColNames));
                sqlBuilder.append(")");
            }
        }
        return sqlBuilder.toString();
    }

    @Override
    public String visitView(ViewRelation node, Void context) {
        StringBuilder sqlBuilder = new StringBuilder();
        sqlBuilder.append(node.getName().toSql());

        if (node.getAlias() != null) {
            sqlBuilder.append(" AS ");
            sqlBuilder.append("`").append(node.getAlias().getTbl()).append("`");
        }
        return sqlBuilder.toString();
    }

    // "AS OF <expr>" is the only typed form that exists: QueryPeriod's constructor always takes an end and
    // never a start, and the StarRocks parser records the BETWEEN/FROM..TO/ALL forms as raw text instead of
    // building a period. Fail loudly rather than emit SQL that has quietly lost the clause.
    private String buildQueryPeriod(QueryPeriod queryPeriod) {
        Expr end = queryPeriod.getEnd().orElseThrow(
                () -> new IllegalStateException("Cannot render a query period without an end bound"));
        return "FOR " + queryPeriod.getPeriodType().name() + " AS OF " + visit(end);
    }

    @Override
    public String visitTable(TableRelation node, Void outerScope) {
        StringBuilder sqlBuilder = new StringBuilder();
        sqlBuilder.append(node.getName().toSql());

        if (StringUtils.isNotEmpty(node.getQueryPeriodString())) {
            sqlBuilder.append(" ");
            sqlBuilder.append(StringUtils.trim(node.getQueryPeriodString()));
        } else if (node.getQueryPeriod() != null) {
            // The raw clause text is only recorded by the StarRocks parser (it is also what gets pushed
            // down to MySQL external tables). Other producers - the Trino dialect - build the typed period
            // alone, so render that here: without it a serialize/reparse round trip would drop the time
            // travel clause and silently read the latest snapshot.
            sqlBuilder.append(" ").append(buildQueryPeriod(node.getQueryPeriod()));
        }

<<<<<<< HEAD
        if (node.getPartitionNames() != null) {
            List<String> partitionNames = node.getPartitionNames().getPartitionNames();
            if (partitionNames != null && !partitionNames.isEmpty()) {
                // Temporary and formal partitions are separate namespaces, so dropping the qualifier
                // does not merely lose formatting: it names a different partition.
                if (node.getPartitionNames().isTemp()) {
                    sqlBuilder.append(" TEMPORARY");
                }
                sqlBuilder.append(" PARTITION (");
                sqlBuilder.append(partitionNames.stream().map(c -> "`" + c + "`")
                        .collect(Collectors.joining(", ")));
                sqlBuilder.append(")");
            }
        }
=======
        sqlBuilder.append(partitionClause(node.getPartitionNames()));
        // Without these, a view would store a definition that reads the whole table.
        sqlBuilder.append(idListClause("TABLET", node.getTabletIds()));
        sqlBuilder.append(idListClause("REPLICA", node.getReplicaIds()));
>>>>>>> 328fa4599b3 ([BugFix][RB-2998] Keep the TABLET and REPLICA clauses in view definitions (#75305))

        for (TableRelation.TableHint hint : CollectionUtils.emptyIfNull(node.getTableHints())) {
            sqlBuilder.append(" [");
            sqlBuilder.append(hint.name());
            sqlBuilder.append("] ");
        }

        if (node.getSampleClause() != null) {
            TableSampleClause sample = node.getSampleClause();
            sqlBuilder.append(" ").append(sample.toSql());
        }

        if (node.getAlias() != null) {
            sqlBuilder.append(" AS ");
            sqlBuilder.append("`").append(node.getAlias().getTbl()).append("`");
        }
        return sqlBuilder.toString();
    }

<<<<<<< HEAD
=======
    private static String idListClause(String keyword, List<Long> ids) {
        if (CollectionUtils.isEmpty(ids)) {
            return "";
        }
        return " " + keyword + " (" + ids.stream().map(String::valueOf).collect(Collectors.joining(", ")) + ")";
    }

    /**
     * The PARTITION clause of a table in a FROM clause or of a DELETE, led by a space, or "" without one. Temporary and
     * formal partitions are separate namespaces, so dropping the qualifier does not merely lose formatting: it names a
     * different partition.
     */
    private static String partitionClause(PartitionRef partitionRef) {
        if (partitionRef == null || CollectionUtils.isEmpty(partitionRef.getPartitionNames())) {
            return "";
        }
        return (partitionRef.isTemp() ? " TEMPORARY" : "") + " PARTITION ("
                + partitionRef.getPartitionNames().stream().map(AST2SQLVisitor::quote).collect(Collectors.joining(", "))
                + ")";
    }

    /** {@code <Type>} as written after a relation name, or "" for a relation written without one. */
    public static String formatTypeSuffix(String typeSuffix) {
        return typeSuffix == null ? "" : "<" + ParseUtil.backquote(typeSuffix) + ">";
    }

    /** An object of a contextbase written in full: its catalog, contextbase and name, and its Type if it has one. */
    public static String formatContextObject(TableRelation object) {
        return formatTableName(object.getName(), true) + formatTypeSuffix(object.getTypeSuffix());
    }

    /** The name a relation is written with; a subclass may rename it without rewriting its alias or modifiers. */
    protected String renderTableName(TableRelation relation) {
        return relation.getName().toSql();
    }

    /** The qualifier of a qualified star; a subclass may rename the relation it refers to. */
    protected String renderStarQualifier(TableName name) {
        return name.toString();
    }

    @Override
    protected String renderPivotIdentifier(String identifier) {
        return renderIdentifier(identifier);
    }

    @Override
    protected String renderPivotAggregationExpression(PivotAggregation aggregation) {
        return legacyExprToSqlOr(aggregation.getFunctionCallExpr(), () -> visit(aggregation.getFunctionCallExpr()));
    }

    /** The normalized table-function name; a subclass may write the name as parsed instead. */
    protected String renderTableFunctionName(TableFunctionRelation relation) {
        return relation.getFunctionName().toString();
    }

>>>>>>> 328fa4599b3 ([BugFix][RB-2998] Keep the TABLET and REPLICA clauses in view definitions (#75305))
    @Override
    public String visitTableFunction(TableFunctionRelation node, Void scope) {
        StringBuilder sqlBuilder = new StringBuilder();

        sqlBuilder.append(node.getFunctionName());
        sqlBuilder.append("(");

        List<String> childSql = Optional.ofNullable(node.getChildExpressions())
                .orElse(node.getFunctionParams().exprs()).stream().map(this::visit).collect(toList());
        sqlBuilder.append(Joiner.on(",").join(childSql));

        sqlBuilder.append(")");
        if (node.getAlias() != null) {
            sqlBuilder.append(" ").append(node.getAlias().getTbl());

            if (node.getColumnOutputNames() != null) {
                sqlBuilder.append("(");
                String names = node.getColumnOutputNames().stream().map(c -> "`" + c + "`")
                        .collect(Collectors.joining(","));
                sqlBuilder.append(names);
                sqlBuilder.append(")");
            }
        }

        return sqlBuilder.toString();
    }

    @Override
    public String visitNormalizedTableFunction(NormalizedTableFunctionRelation node, Void scope) {
        StringBuilder sqlBuilder = new StringBuilder();
        sqlBuilder.append("TABLE(");

        TableFunctionRelation tableFunction = (TableFunctionRelation) node.getRight();
        sqlBuilder.append(tableFunction.getFunctionName());
        sqlBuilder.append("(");
        sqlBuilder.append(
                Optional.ofNullable(tableFunction.getChildExpressions())
                        .orElse(tableFunction.getFunctionParams().exprs()).stream().map(this::visit)
                        .collect(Collectors.joining(",")));
        sqlBuilder.append(")");
        sqlBuilder.append(")"); // TABLE(

        if (tableFunction.getAlias() != null) {
            sqlBuilder.append(" ").append(tableFunction.getAlias().getTbl());
            if (tableFunction.getColumnOutputNames() != null) {
                sqlBuilder.append("(");
                String names = tableFunction.getColumnOutputNames().stream().map(c -> "`" + c + "`")
                        .collect(Collectors.joining(","));
                sqlBuilder.append(names);
                sqlBuilder.append(")");
            }
        }

        return sqlBuilder.toString();
    }

    @Override
    public String visitSlot(SlotRef expr, Void context) {
        if (expr.getOriginType().isStructType()) {
            return buildStructColumnName(expr.getTblNameWithoutAnalyzed(),
                    expr.getColumnName(), expr.getColumnName());
        } else {
            return buildColumnName(expr.getTblNameWithoutAnalyzed(),
                    expr.getColumnName(), expr.getColumnName());
        }
    }

    @Override
    public String visitArrayExpr(ArrayExpr node, Void context) {
        StringBuilder sb = new StringBuilder();
        Type nodeType = node.getType();
        // An unanalyzed [...] has no type yet (the parser leaves it null), e.g. a generated column expression
        // rendered by SHOW CREATE TABLE. Print the bare literal and let analysis infer the type on the way back in.
        // The type prefix exists to preserve an element type the literal alone would not reproduce, as in
        // ARRAY<DATE>['2020-01-01']. When the element type still contains NULL the literal never carried a type
        // of its own -- it was inferred from context -- and NULL has no SQL spelling: printing a BOOLEAN stand-in
        // would freeze a type the original did not have, which changes function overload resolution on the way
        // back in.
        if (nodeType != null && !AnalyzerUtils.containsNullType(nodeType)) {
            sb.append(nodeType.toString());
        }
        sb.append('[');
        sb.append(node.getChildren().stream().map(this::visit).collect(Collectors.joining(", ")));
        sb.append(']');
        return sb.toString();
    }

    @Override
    public String visitMapExpr(MapExpr node, Void context) {
        StringBuilder sb = new StringBuilder();
        Type nodeType = node.getType();
        // An unanalyzed map{...} / map(k, v) only carries the ANY_MAP placeholder from the parser, whose
        // toString() is not valid SQL. A map whose type still contains NULL, such as an untyped map{}, took
        // that type from the context, and NULL has no SQL spelling: printing a BOOLEAN stand-in would freeze a
        // type the original did not have (the same reason visitArrayExpr omits it). In both cases print the
        // untyped MAP{...} constructor (uppercase, like the other keywords and type names printed here) and let
        // analysis infer the type.
        Type keyType = null;
        Type valueType = null;
        if (nodeType != null && nodeType.isMapType() && !AnalyzerUtils.containsNullType(nodeType)) {
            sb.append(nodeType.toString());
        } else {
            sb.append("MAP");
            // Without the prefix, a key or value takes the type its own text implies, which can be narrower than
            // the type analysis gave it: in map{1:NULL,1.1:NULL} the keys are DECIMAL32(4,1) because 1 is a
            // TINYINT, but 1 is printed as the decimal 1E0, and 1E0 and 1.1 read back as DECIMAL32(2,1). Cast
            // every key (or value) to its analyzed type when that type has no NULL in it. The digest leaves the
            // cast out: it never reads back, and the literal types are not part of a fingerprint.
            if (nodeType != null && nodeType.isMapType() && !options.isEnableDigest()) {
                MapType mapType = (MapType) nodeType;
                keyType = AnalyzerUtils.containsNullType(mapType.getKeyType()) ? null : mapType.getKeyType();
                valueType = AnalyzerUtils.containsNullType(mapType.getValueType()) ? null : mapType.getValueType();
            }
        }
        sb.append("{");
        for (int i = 0; i < node.getChildren().size(); i = i + 2) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(castMapItem(node.getChild(i), keyType)).append(':')
                    .append(castMapItem(node.getChild(i + 1), valueType));
        }
        sb.append("}");
        return sb.toString();
    }

    private String castMapItem(Expr item, Type type) {
        return type == null ? visit(item) : "CAST(" + printWithParentheses(item) + " AS " + type + ")";
    }

    @Override
    public String visitInPredicate(InPredicate node, Void context) {
        if (!options.isEnableDigest()) {
            return super.visitInPredicate(node, context);
        }
        if (!node.isConstantValues()) {
            return super.visitInPredicate(node, context);
        }

        StringBuilder strBuilder = new StringBuilder();
        String notStr = (node.isNotIn()) ? "NOT " : "";
        strBuilder.append(printWithParentheses(node.getChild(0))).append(" ").append(notStr).append("IN ");
        if (options.isEnableMassiveExpr()) {
            strBuilder.append("(?)");
        } else {
            strBuilder.append("(");
            strBuilder.append(StringUtils.repeat("?", ", ", node.getChildren().size() - 1));
            strBuilder.append(")");
        }
        return strBuilder.toString();
    }

    @Override
    public String visitLargeInPredicate(LargeInPredicate node, Void context) {
        if (!options.isEnableDigest()) {
            return super.visitLargeInPredicate(node, context);
        }

        StringBuilder strBuilder = new StringBuilder();
        String notStr = (node.isNotIn()) ? "NOT " : "";
        strBuilder.append(printWithParentheses(node.getCompareExpr())).append(" ").append(notStr).append("IN ");
        if (options.isEnableMassiveExpr()) {
            strBuilder.append("(?)");
        } else {
            strBuilder.append("(");
            strBuilder.append(StringUtils.repeat("?", ", ", node.getConstantCount()));
            strBuilder.append(")");
        }
        return strBuilder.toString();
    }

    @Override
    public String visitCompoundPredicate(CompoundPredicate node, Void context) {
        if (!options.isEnableDigest()) {
            return super.visitCompoundPredicate(node, context);
        }
        List<Expr> flatten = AnalyzerUtils.flattenPredicate(node);
        if (flatten.size() >= MASSIVE_COMPOUND_LIMIT && options.isEnableMassiveExpr()) {
            // Only record de-duplicated slots if there are too many compounds
            List<SlotRef> exprs = ExprUtils.collectAllSlotRefs(node, true);
            String sortedSlots = exprs.stream()
                    .filter(SlotRef::isColumnRef)
                    .map(ExprToSql::toSql)
                    .sorted()
                    .collect(Collectors.joining(","));
            return "$massive_compounds[" + sortedSlots + "]$";
        } else {
            // TODO: it will introduce a little bit overhead in top-down visiting, in which the
            //  flattenPredicate is duplicated revoked. it's better to eliminate this overhead
            return super.visitCompoundPredicate(node, context);
        }
    }

    @Override
    protected String visitValueRows(ValuesRelation node) {
        if (!options.isEnableDigest()) {
            return super.visitValueRows(node);
        }

        if (node.isNullValues()) {
            return "VALUES(NULL)";
        }
        StringBuilder sqlBuilder = new StringBuilder("VALUES");
        if (!node.getRows().isEmpty()) {
            StringBuilder rowBuilder = new StringBuilder();
            rowBuilder.append("(");
            List<String> rowStrings =
                    node.getRows().get(0).stream().map(this::visit).collect(Collectors.toList());
            rowBuilder.append(Joiner.on(", ").join(rowStrings));
            rowBuilder.append(")");
            sqlBuilder.append(rowBuilder);
        }
        return sqlBuilder.toString();
    }

    @Override
    public String visitValues(ValuesRelation node, Void scope) {
        if (!options.isEnableDigest()) {
            return super.visitValues(node, scope);
        }
        // The digest form is deliberately unparenthesized and keeps only the first row.
        return visitValueRows(node);
    }

    @Override
    protected void visitInsertLabel(String label, StringBuilder sb) {
        if (!options.isEnableDigest()) {
            super.visitInsertLabel(label, sb);
            return;
        }
        if (StringUtils.isNotEmpty(label)) {
            sb.append("WITH LABEL ? ");
        }
    }

    @Override
    public String visitLiteral(LiteralExpr expr, Void context) {
        if (!options.isEnableDigest()) {
            return super.visitLiteral(expr, context);
        }
        return "?";
    }

    /**
     * Writes the DATE / DATETIME keyword in front of a date literal. Without it the text reads back as a string
     * literal, so a view selecting {@code DATE '2020-02-02'} would turn the column into a VARCHAR once its definition
     * is parsed again. The digest text keeps its historical form, which leaves the keyword out.
     */
    @Override
    public String visitDateLiteral(DateLiteral node, Void context) {
        String sql = visitLiteral(node, context);
        if (useLegacyDigestText()) {
            return sql;
        }
        return (node.getType().isDatetime() ? "DATETIME " : "DATE ") + sql;
    }

    @Override
    public String visitLimitElement(LimitElement node, Void context) {
        if (!options.isEnableDigest()) {
            return super.visitLimitElement(node, context);
        }
        if (node.getLimit() == -1) {
            return "";
        }
        StringBuilder sb = new StringBuilder(" LIMIT ");
        if (node.getOffset() != 0) {
            sb.append(" ?, ");
        }
        sb.append(" ? ");
        return sb.toString();
    }


    @Override
    public String visitCaseWhenExpr(CaseExpr node, Void context) {
        // Only override if pretty format is enabled  
        if (!options.isEnablePrettyFormat()) {
            return super.visitCaseWhenExpr(node, context);
        }
        
        // Pretty format implementation
        boolean hasCaseExpr = node.hasCaseExpr();
        boolean hasElseExpr = node.hasElseExpr();
        StringBuilder output = new StringBuilder("CASE");
        
        int childIdx = 0;
        if (hasCaseExpr) {
            output.append(" ").append(printWithParentheses(node.getChild(childIdx++)));
        }
        
        options.increaseIndent();
        try {
            while (childIdx + 2 <= node.getChildren().size()) {
                output.append(options.indent()).append("WHEN ");
                output.append(printWithParentheses(node.getChild(childIdx++)));
                output.append(" THEN ");
                output.append(printWithParentheses(node.getChild(childIdx++)));
            }
            
            if (hasElseExpr) {
                output.append(options.indent()).append("ELSE ");
                output.append(printWithParentheses(node.getChild(node.getChildren().size() - 1)));
            }
        } finally {
            options.decreaseIndent();
        }
        output.append(options.indent()).append("END");
        
        return output.toString();
    }

    @Override
    public String visitParameterExpr(Parameter node, Void context) {
        if (node.getExpr() == null) {
            return super.visitParameterExpr(node, context);
        }
        return visit(node.getExpr(), context);
    }
}
