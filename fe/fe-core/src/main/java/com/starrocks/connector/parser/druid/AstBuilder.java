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

package com.starrocks.connector.parser.druid;

import com.google.common.base.Joiner;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.starrocks.catalog.FunctionName;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.TableName;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReport;
import com.starrocks.common.util.DateUtils;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.sql.analyzer.RelationId;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.CTERelation;
import com.starrocks.sql.ast.ColWithComment;
import com.starrocks.sql.ast.ExceptRelation;
import com.starrocks.sql.ast.GroupByClause;
import com.starrocks.sql.ast.Identifier;
import com.starrocks.sql.ast.IntersectRelation;
import com.starrocks.sql.ast.JoinOperator;
import com.starrocks.sql.ast.JoinRelation;
import com.starrocks.sql.ast.NormalizedTableFunctionRelation;
import com.starrocks.sql.ast.OrderByElement;
import com.starrocks.sql.ast.OutFileClause;
import com.starrocks.sql.ast.ParseNode;
import com.starrocks.sql.ast.PartitionRef;
import com.starrocks.sql.ast.Property;
import com.starrocks.sql.ast.QualifiedName;
import com.starrocks.sql.ast.QueryRelation;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.Relation;
import com.starrocks.sql.ast.SelectList;
import com.starrocks.sql.ast.SelectListItem;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.SetQualifier;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.SubqueryRelation;
import com.starrocks.sql.ast.TableFunctionRelation;
import com.starrocks.sql.ast.TableRelation;
import com.starrocks.sql.ast.UnionRelation;
import com.starrocks.sql.ast.UnitIdentifier;
import com.starrocks.sql.ast.UserRef;
import com.starrocks.sql.ast.ValueList;
import com.starrocks.sql.ast.ValuesRelation;
import com.starrocks.sql.ast.expression.AnalyticExpr;
import com.starrocks.sql.ast.expression.AnalyticWindow;
import com.starrocks.sql.ast.expression.AnalyticWindowBoundary;
import com.starrocks.sql.ast.expression.ArithmeticExpr;
import com.starrocks.sql.ast.expression.ArrayExpr;
import com.starrocks.sql.ast.expression.ArrowExpr;
import com.starrocks.sql.ast.expression.BetweenPredicate;
import com.starrocks.sql.ast.expression.BinaryPredicate;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.ast.expression.BoolLiteral;
import com.starrocks.sql.ast.expression.CaseExpr;
import com.starrocks.sql.ast.expression.CaseWhenClause;
import com.starrocks.sql.ast.expression.CastExpr;
import com.starrocks.sql.ast.expression.CollectionElementExpr;
import com.starrocks.sql.ast.expression.CompoundPredicate;
import com.starrocks.sql.ast.expression.DateLiteral;
import com.starrocks.sql.ast.expression.DecimalLiteral;
import com.starrocks.sql.ast.expression.DefaultValueExpr;
import com.starrocks.sql.ast.expression.ExistsPredicate;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.FloatLiteral;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.FunctionParams;
import com.starrocks.sql.ast.expression.GroupingFunctionCallExpr;
import com.starrocks.sql.ast.expression.InPredicate;
import com.starrocks.sql.ast.expression.InformationFunction;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.IntervalLiteral;
import com.starrocks.sql.ast.expression.IsNullPredicate;
import com.starrocks.sql.ast.expression.LargeIntLiteral;
import com.starrocks.sql.ast.expression.LikePredicate;
import com.starrocks.sql.ast.expression.LimitElement;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.NullLiteral;
import com.starrocks.sql.ast.expression.OdbcScalarFunctionCall;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.ast.expression.Subquery;
import com.starrocks.sql.ast.expression.TimestampArithmeticExpr;
import com.starrocks.sql.ast.expression.TypeDef;
import com.starrocks.sql.common.ErrorType;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.sql.parser.ParsingException;
import com.starrocks.type.ArrayType;
import com.starrocks.type.BitmapType;
import com.starrocks.type.BooleanType;
import com.starrocks.type.DateType;
import com.starrocks.type.DecimalType;
import com.starrocks.type.FloatType;
import com.starrocks.type.HLLType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.JsonType;
import com.starrocks.type.NullType;
import com.starrocks.type.PercentileType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.ScalarType;
import com.starrocks.type.StringType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeFactory;
import org.antlr.v4.runtime.ParserRuleContext;
import org.antlr.v4.runtime.Token;
import org.antlr.v4.runtime.tree.ParseTree;
import org.antlr.v4.runtime.tree.TerminalNode;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.StringWriter;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static java.util.stream.Collectors.toList;

public class AstBuilder extends DruidBaseVisitor<ParseNode> {
    private static final Logger LOG = LogManager.getLogger(AstBuilder.class);

    private final long sqlMode;
    private final String sqlTimeZone;
    private final String targetFormat;
    private boolean hasSubquery = false;

    public AstBuilder(long sqlMode, String sqlTimeZone) {
        Preconditions.checkNotNull(sqlTimeZone);
        this.sqlMode = sqlMode;
        this.sqlTimeZone = sqlTimeZone;
        this.targetFormat = "%Y-%m-%dT%H:%i:%s.000" + sqlTimeZone;
    }

    @Override
    public ParseNode visitSingleStatement(DruidParser.SingleStatementContext context) {
        return visit(context.statement());
    }

    // ------------------------------------------- Query Statement -----------------------------------------------------

    @Override
    public ParseNode visitQueryStatement(DruidParser.QueryStatementContext context) {
        QueryRelation queryRelation = (QueryRelation) visit(context.queryRelation());
        QueryStatement queryStatement = new QueryStatement(queryRelation);
        if (context.outfile() != null) {
            queryStatement.setOutFileClause((OutFileClause) visit(context.outfile()));
        }

        if (context.explainDesc() != null) {
            queryStatement.setIsExplain(true, getExplainType(context.explainDesc()));
        }

        return queryStatement;
    }

    @Override
    public ParseNode visitQueryRelation(DruidParser.QueryRelationContext context) {
        QueryRelation queryRelation = (QueryRelation) visit(context.queryNoWith());

        List<CTERelation> withQuery = new ArrayList<>();
        if (context.withClause() != null) {
            withQuery = visit(context.withClause().commonTableExpression(), CTERelation.class);
        }
        withQuery.forEach(queryRelation::addCTERelation);

        return queryRelation;
    }

    @Override
    public ParseNode visitCommonTableExpression(DruidParser.CommonTableExpressionContext context) {
        List<Identifier> columns = null;
        if (context.columnAliases() != null) {
            columns = visit(context.columnAliases().identifier(), Identifier.class);
        }

        List<String> columnNames = null;
        if (columns != null) {
            columnNames = columns.stream().map(Identifier::getValue).collect(toList());
        }

        QueryRelation queryRelation = (QueryRelation) visit(context.queryRelation());
        return new CTERelation(RelationId.of(queryRelation).hashCode(),
                ((Identifier) visit(context.name)).getValue(),
                columnNames, new QueryStatement(queryRelation), false, false);
    }

    @Override
    public ParseNode visitQueryNoWith(DruidParser.QueryNoWithContext context) {
        List<OrderByElement> orderByElements = new ArrayList<>();
        QueryRelation queryRelation = (QueryRelation) visit(context.queryPrimary());
        if (context.ORDER() != null) {
            orderByElements.addAll(visit(context.sortItem(), OrderByElement.class));
        } else if (queryRelation instanceof SelectRelation
                && ((SelectRelation) queryRelation).getGroupByClause() != null) {
            List<Expr> groupingExprs = ((SelectRelation) queryRelation).getGroupByClause().getGroupingExprs();
            for (Expr groupingExpr : groupingExprs) {
                orderByElements.add(new OrderByElement(groupingExpr, true, true));
            }
        } else if (queryRelation instanceof SelectRelation & hasSubquery && isFirstQueryNoWith(context)) {
            SelectList selectList = ((SelectRelation) queryRelation).getSelectList();
            OrderByElement orderByElement = getOrderByElement(selectList);
            if (orderByElement != null) {
                orderByElements.add(orderByElement);
            }
        }

        LimitElement limitElement = null;
        if (context.limitElement() != null) {
            limitElement = (LimitElement) visit(context.limitElement());
        }

        queryRelation.setOrderBy(orderByElements);
        queryRelation.setLimit(limitElement);
        return queryRelation;
    }

    private boolean isFirstQueryNoWith(DruidParser.QueryNoWithContext context) {
        try {
            return context.getParent().getParent() instanceof DruidParser.QueryStatementContext;
        } catch (Exception ex) {
            LOG.warn("isFirstQueryNoWith error", ex);
        }
        return false;
    }

    private OrderByElement getOrderByElement(SelectList selectList) {
        for (SelectListItem item : selectList.getItems()) {
            Expr expr = item.getExpr();
            if (expr instanceof SlotRef) {
                SlotRef slotRef = (SlotRef) expr;
                String columnName = slotRef.getColumnName();
                if (StringUtils.equals(columnName, "__time") || StringUtils.equals(columnName, "`__time`")) {
                    return new OrderByElement(new SlotRef(null, columnName, columnName),
                            true, true);
                }
            }
        }
        return null;
    }

    @Override
    public ParseNode visitQuerySpecification(DruidParser.QuerySpecificationContext context) {
        boolean isSubquery = false;
        Relation from = null;
        List<SelectListItem> selectItems = visit(context.selectItem(), SelectListItem.class);

        if (context.fromClause() instanceof DruidParser.DualContext) {
            if (selectItems.stream().anyMatch(SelectListItem::isStar)) {
                ErrorReport.reportSemanticException(ErrorCode.ERR_NO_TABLES_USED);
            }
        } else {
            DruidParser.FromContext fromContext = (DruidParser.FromContext) context.fromClause();
            if (fromContext.relations() != null) {
                if (StringUtils.startsWith(fromContext.relations().getText(), "(")) {
                    isSubquery = true;
                    hasSubquery = true;
                }
                List<Relation> relations = visit(fromContext.relations().relation(), Relation.class);
                Iterator<Relation> iterator = relations.iterator();
                Relation relation = iterator.next();
                while (iterator.hasNext()) {
                    relation = new JoinRelation(null, relation, iterator.next(), null, false);
                }
                from = relation;
            }
        }

        /*
          from == null means a statement without from or from dual, add a single row of null values here,
          so that the semantics are the same, and the processing of subsequent query logic can be simplified,
          such as select sum(1) or select sum(1) from dual, will be converted to select sum(1) from (values(null)) t.
          This can share the same logic as select sum(1) from table
         */
        if (from == null) {
            ArrayList<Expr> row = new ArrayList<>();
            List<String> columnNames = new ArrayList<>();
            row.add(NullLiteral.create(NullType.NULL));
            columnNames.add("");
            List<List<Expr>> rows = new ArrayList<>();
            rows.add(row);
            ValuesRelation valuesRelation = new ValuesRelation(rows, columnNames);
            valuesRelation.setNullValues(true);
            from = valuesRelation;
        }

        setAliasIfAbsent(selectItems);
        if (!isSubquery) {
            dateFormatTime(selectItems);
        }

        boolean isDistinct = context.setQuantifier() != null && context.setQuantifier().DISTINCT() != null;
        SelectList selectList = new SelectList(selectItems, isDistinct);
        Expr predicate = (Expr) visitIfPresent(context.where);
        GroupByClause groupByClause = (GroupByClause) visitIfPresent(context.groupingElement());
        Expr having = (Expr) visitIfPresent(context.having);
        return new SelectRelation(selectList, from, predicate, groupByClause, having);
    }

    private void dateFormatTime(List<SelectListItem> selectItems) {
        for (int i = 0; i < selectItems.size(); i++) {
            SelectListItem item = selectItems.get(i);
            if (item.getExpr() instanceof FunctionCallExpr) {
                FunctionCallExpr expr = (FunctionCallExpr) item.getExpr();
                if (expr.getFnName().toString().equalsIgnoreCase("convert_tz")) {
                    item.setExpr(new FunctionCallExpr("date_format",
                            new FunctionParams(Lists.newArrayList(item.getExpr(), new StringLiteral(targetFormat)))));
                }
            } else if (item.getExpr() instanceof SlotRef) {
                SlotRef expr = (SlotRef) item.getExpr();
                String columnName = expr.getColumnName();
                if (columnName.equals("__time") || columnName.equals("`__time`")) {
                    item.setExpr(new FunctionCallExpr("date_format",
                            new FunctionParams(Lists.newArrayList(item.getExpr(), new StringLiteral(targetFormat)))));
                    item.setAlias("__time");
                }
            }
        }
    }

    private void setAliasIfAbsent(List<SelectListItem> selectItems) {
        for (int i = 0; i < selectItems.size(); i++) {
            SelectListItem item = selectItems.get(i);
            if (!item.isStar()
                    && !(item.getExpr() instanceof SlotRef)
                    && item.getAlias() == null) {
                item.setAlias(DruidAstBuilderConstants.ALIAS_PREFIX + i);
            }
        }
    }

    @Override
    public ParseNode visitSetOperation(DruidParser.SetOperationContext context) {
        QueryRelation left = (QueryRelation) visit(context.left);
        QueryRelation right = (QueryRelation) visit(context.right);

        boolean distinct = true;
        if (context.setQuantifier() != null) {
            if (context.setQuantifier().DISTINCT() != null) {
                distinct = true;
            } else if (context.setQuantifier().ALL() != null) {
                distinct = false;
            }
        }

        SetQualifier setQualifier = distinct ? SetQualifier.DISTINCT : SetQualifier.ALL;
        switch (context.operator.getType()) {
            case DruidLexer.UNION:
                if (left instanceof UnionRelation && ((UnionRelation) left).getQualifier().equals(setQualifier)) {
                    ((UnionRelation) left).addRelation(right);
                    return left;
                } else {
                    return new UnionRelation(Lists.newArrayList(left, right), setQualifier);
                }
            case DruidLexer.INTERSECT:
                if (left instanceof IntersectRelation &&
                        ((IntersectRelation) left).getQualifier().equals(setQualifier)) {
                    ((IntersectRelation) left).addRelation(right);
                    return left;
                } else {
                    return new IntersectRelation(Lists.newArrayList(left, right), setQualifier);
                }
            case DruidLexer.EXCEPT:
            case DruidLexer.MINUS:
                if (left instanceof ExceptRelation && ((ExceptRelation) left).getQualifier().equals(setQualifier)) {
                    ((ExceptRelation) left).addRelation(right);
                    return left;
                } else {
                    return new ExceptRelation(Lists.newArrayList(left, right), setQualifier);
                }
        }
        throw new IllegalArgumentException("Unsupported set operation: " + context.operator.getText());
    }

    @Override
    public ParseNode visitSelectSingle(DruidParser.SelectSingleContext context) {
        String alias = null;
        if (context.identifier() != null) {
            String value = context.identifier().getText();
            if (value.contains("\"")) {
                alias = value.replaceAll("\"", "`");
            } else if (value.contains("\'")) {
                alias = value.replaceAll("\'", "");
            } else {
                alias = ((Identifier) visit(context.identifier())).getValue();
            }
        } else if (context.string() != null) {
            alias = ((StringLiteral) visit(context.string())).getStringValue();
        }

        return new SelectListItem((Expr) visit(context.expression()), alias);
    }

    @Override
    public ParseNode visitSelectAll(DruidParser.SelectAllContext context) {
        if (context.qualifiedName() != null) {
            QualifiedName qualifiedName = getQualifiedName(context.qualifiedName());
            return new SelectListItem(qualifiedNameToTableName(qualifiedName));
        }
        return new SelectListItem(null);
    }

    @Override
    public ParseNode visitSingleGroupingSet(DruidParser.SingleGroupingSetContext context) {
        return new GroupByClause(new ArrayList<>(visit(context.expression(), Expr.class)),
                GroupByClause.GroupingType.GROUP_BY);
    }

    @Override
    public ParseNode visitRollup(DruidParser.RollupContext context) {
        List<Expr> groupingExprs = visit(context.expression(), Expr.class);
        return new GroupByClause(new ArrayList<>(groupingExprs), GroupByClause.GroupingType.ROLLUP);
    }

    @Override
    public ParseNode visitCube(DruidParser.CubeContext context) {
        List<Expr> groupingExprs = visit(context.expression(), Expr.class);
        return new GroupByClause(new ArrayList<>(groupingExprs), GroupByClause.GroupingType.CUBE);
    }

    @Override
    public ParseNode visitMultipleGroupingSets(DruidParser.MultipleGroupingSetsContext context) {
        List<ArrayList<Expr>> groupingSets = new ArrayList<>();
        for (DruidParser.GroupingSetContext groupingSetContext : context.groupingSet()) {
            List<Expr> l = visit(groupingSetContext.expression(), Expr.class);
            groupingSets.add(new ArrayList<>(l));
        }

        return new GroupByClause(groupingSets, GroupByClause.GroupingType.GROUPING_SETS);
    }

    @Override
    public ParseNode visitGroupingOperation(DruidParser.GroupingOperationContext context) {
        List<Expr> arguments = visit(context.expression(), Expr.class);
        return new GroupingFunctionCallExpr("grouping", arguments);
    }

    @Override
    public ParseNode visitWindowFrame(DruidParser.WindowFrameContext context) {
        if (context.end != null) {
            return new AnalyticWindow(getFrameType(context.frameType),
                    (AnalyticWindowBoundary) visit(context.start),
                    (AnalyticWindowBoundary) visit(context.end));
        } else {
            return new AnalyticWindow(getFrameType(context.frameType),
                    (AnalyticWindowBoundary) visit(context.start));
        }
    }

    private static AnalyticWindow.Type getFrameType(Token type) {
        switch (type.getType()) {
            case DruidLexer.RANGE:
                return AnalyticWindow.Type.RANGE;
            case DruidLexer.ROWS:
                return AnalyticWindow.Type.ROWS;
        }

        throw new IllegalArgumentException("Unsupported frame type: " + type.getText());
    }

    @Override
    public ParseNode visitUnboundedFrame(DruidParser.UnboundedFrameContext context) {
        return new AnalyticWindowBoundary(getUnboundedFrameBoundType(context.boundType), null);
    }

    @Override
    public ParseNode visitBoundedFrame(DruidParser.BoundedFrameContext context) {
        return new AnalyticWindowBoundary(getBoundedFrameBoundType(context.boundType),
                (Expr) visit(context.expression()));
    }

    @Override
    public ParseNode visitCurrentRowBound(DruidParser.CurrentRowBoundContext context) {
        return new AnalyticWindowBoundary(AnalyticWindowBoundary.BoundaryType.CURRENT_ROW, null);
    }

    private static AnalyticWindowBoundary.BoundaryType getBoundedFrameBoundType(Token token) {
        switch (token.getType()) {
            case DruidLexer.PRECEDING:
                return AnalyticWindowBoundary.BoundaryType.PRECEDING;
            case DruidLexer.FOLLOWING:
                return AnalyticWindowBoundary.BoundaryType.FOLLOWING;
        }

        throw new IllegalArgumentException("Unsupported bound type: " + token.getText());
    }

    private static AnalyticWindowBoundary.BoundaryType getUnboundedFrameBoundType(Token token) {
        switch (token.getType()) {
            case DruidLexer.PRECEDING:
                return AnalyticWindowBoundary.BoundaryType.UNBOUNDED_PRECEDING;
            case DruidLexer.FOLLOWING:
                return AnalyticWindowBoundary.BoundaryType.UNBOUNDED_FOLLOWING;
        }

        throw new IllegalArgumentException("Unsupported bound type: " + token.getText());
    }

    @Override
    public ParseNode visitSortItem(DruidParser.SortItemContext context) {
        return new OrderByElement((Expr) visit(context.expression()),
                getOrderingType(context.ordering),
                getNullOrderingType(getOrderingType(context.ordering), context.nullOrdering));
    }

    private boolean getNullOrderingType(boolean isAsc, Token token) {
        if (token == null) {
            return (!SqlModeHelper.check(sqlMode, SqlModeHelper.MODE_SORT_NULLS_LAST)) == isAsc;
        }
        switch (token.getType()) {
            case DruidLexer.FIRST:
                return true;
            case DruidLexer.LAST:
                return false;
        }

        throw new IllegalArgumentException("Unsupported ordering: " + token.getText());
    }

    private static boolean getOrderingType(Token token) {
        if (token == null) {
            return true;
        }
        switch (token.getType()) {
            case DruidLexer.ASC:
                return true;
            case DruidLexer.DESC:
                return false;
        }

        throw new IllegalArgumentException("Unsupported ordering: " + token.getText());
    }

    @Override
    public ParseNode visitLimitElement(DruidParser.LimitElementContext context) {
        long limit = Long.parseLong(context.limit.getText());
        long offset = 0;
        if (context.offset != null) {
            offset = Long.parseLong(context.offset.getText());
        }
        return new LimitElement(offset, limit);
    }

    @Override
    public ParseNode visitRelation(DruidParser.RelationContext context) {
        Relation relation = (Relation) visit(context.relationPrimary());
        List<JoinRelation> joinRelations = visit(context.joinRelation(), JoinRelation.class);

        Relation leftChildRelation = relation;
        for (JoinRelation joinRelation : joinRelations) {
            joinRelation.setLeft(leftChildRelation);
            leftChildRelation = joinRelation;
        }
        return leftChildRelation;
    }

    @Override
    public ParseNode visitParenthesizedRelation(DruidParser.ParenthesizedRelationContext context) {
        if (context.relations().relation().size() == 1) {
            return visit(context.relations().relation().get(0));
        } else {
            List<Relation> relations = visit(context.relations().relation(), Relation.class);
            Iterator<Relation> iterator = relations.iterator();
            Relation relation = iterator.next();
            while (iterator.hasNext()) {
                relation = new JoinRelation(null, relation, iterator.next(), null, false);
            }
            return relation;
        }
    }

    @Override
    public ParseNode visitTableAtom(DruidParser.TableAtomContext context) {
        QualifiedName qualifiedName = getQualifiedName(context.qualifiedName());
        TableName tableName = qualifiedNameToTableName(qualifiedName);
        PartitionRef partitionNames = null;
        if (context.partitionNames() != null) {
            partitionNames = (PartitionRef) visit(context.partitionNames());
        }

        List<Long> tabletIds = Lists.newArrayList();
        if (context.tabletList() != null) {
            tabletIds = context.tabletList().INTEGER_VALUE().stream().map(ParseTree::getText)
                    .map(Long::parseLong).collect(toList());
        }
        TableRelation tableRelation =
                new TableRelation(tableName, partitionNames, tabletIds, Lists.newArrayList());
        if (context.bracketHint() != null) {
            for (Identifier identifier : visit(context.bracketHint().identifier(), Identifier.class)) {
                tableRelation.addTableHint(identifier.getValue());
            }
        }

        if (context.alias != null) {
            if (visit(context.alias) instanceof StringLiteral) {
                StringLiteral identifier = (StringLiteral) visit(context.alias);
                tableRelation.setAlias(new TableName(null, identifier.getValue()));
            }
            if (visit(context.alias) instanceof Identifier) {
                Identifier identifier = (Identifier) visit(context.alias);
                tableRelation.setAlias(new TableName(null, identifier.getValue()));
            }
        }
        return tableRelation;
    }

    @Override
    public ParseNode visitJoinRelation(DruidParser.JoinRelationContext context) {
        // Because left recursion is required to parse the leftmost atom table first.
        // Therefore, the parsed result does not contain the information of the left table,
        // which is temporarily assigned to Null,
        // and the information of the left table will be filled in visitRelation
        Relation left = null;
        Relation right = (Relation) visit(context.rightRelation);

        JoinOperator joinType = JoinOperator.INNER_JOIN;
        if (context.crossOrInnerJoinType() != null) {
            if (context.crossOrInnerJoinType().CROSS() != null) {
                joinType = JoinOperator.CROSS_JOIN;
            } else {
                joinType = JoinOperator.INNER_JOIN;
            }
        } else if (context.outerAndSemiJoinType().LEFT() != null) {
            if (context.outerAndSemiJoinType().OUTER() != null) {
                joinType = JoinOperator.LEFT_OUTER_JOIN;
            } else if (context.outerAndSemiJoinType().SEMI() != null) {
                joinType = JoinOperator.LEFT_SEMI_JOIN;
            } else if (context.outerAndSemiJoinType().ANTI() != null) {
                joinType = JoinOperator.LEFT_ANTI_JOIN;
            } else {
                joinType = JoinOperator.LEFT_OUTER_JOIN;
            }
        } else if (context.outerAndSemiJoinType().RIGHT() != null) {
            if (context.outerAndSemiJoinType().OUTER() != null) {
                joinType = JoinOperator.RIGHT_OUTER_JOIN;
            } else if (context.outerAndSemiJoinType().SEMI() != null) {
                joinType = JoinOperator.RIGHT_SEMI_JOIN;
            } else if (context.outerAndSemiJoinType().ANTI() != null) {
                joinType = JoinOperator.RIGHT_ANTI_JOIN;
            } else {
                joinType = JoinOperator.RIGHT_OUTER_JOIN;
            }
        } else if (context.outerAndSemiJoinType().FULL() != null) {
            joinType = JoinOperator.FULL_OUTER_JOIN;
        }

        Expr predicate = null;
        List<String> usingColNames = null;
        if (context.joinCriteria() != null) {
            if (context.joinCriteria().ON() != null) {
                predicate = (Expr) visit(context.joinCriteria().expression());
            } else if (context.joinCriteria().USING() != null) {
                List<Identifier> criteria = visit(context.joinCriteria().identifier(), Identifier.class);
                usingColNames = criteria.stream().map(Identifier::getValue).collect(Collectors.toList());
            } else {
                throw new IllegalArgumentException("Unsupported join criteria");
            }
        }

        JoinRelation joinRelation = new JoinRelation(joinType, left, right, predicate, context.LATERAL() != null);
        joinRelation.setUsingColNames(usingColNames);
        if (context.bracketHint() != null) {
            joinRelation.setJoinHint(((Identifier) visit(context.bracketHint().identifier().get(0))).getValue());
        }

        return joinRelation;
    }

    @Override
    public ParseNode visitInlineTable(DruidParser.InlineTableContext context) {
        List<ValueList> rowValues = visit(context.rowConstructor(), ValueList.class);
        List<List<Expr>> rows = rowValues.stream().map(ValueList::getRow).collect(toList());

        List<String> colNames = new ArrayList<>();
        for (int i = 0; i < rows.get(0).size(); ++i) {
            colNames.add("column_" + i);
        }

        return new ValuesRelation(rows, colNames);
    }

    @Override
    public ParseNode visitTableFunction(DruidParser.TableFunctionContext context) {
        TableFunctionRelation tableFunctionRelation = new TableFunctionRelation(
                getQualifiedName(context.qualifiedName()).toString(),
                new FunctionParams(false, visit(context.expression(), Expr.class)), NodePosition.ZERO);

        if (context.alias != null) {
            Identifier identifier = (Identifier) visit(context.alias);
            tableFunctionRelation.setAlias(new TableName(null, identifier.getValue()));
        }
        return tableFunctionRelation;
    }

    @Override
    public ParseNode visitNormalizedTableFunction(DruidParser.NormalizedTableFunctionContext ctx) {
        QualifiedName functionName = getQualifiedName(ctx.qualifiedName());
        DruidParser.ArgumentListContext argumentListContext = ctx.argumentList();
        DruidParser.ExpressionListContext expressionListContext = argumentListContext.expressionList();
        DruidParser.NamedArgumentListContext namedArgumentListContext = argumentListContext.namedArgumentList();
        List<Expr> parameters;
        if (expressionListContext != null) {
            parameters = visit(expressionListContext.expression(), Expr.class);
        } else {
            parameters = visit(namedArgumentListContext.namedArgument(), Expr.class);
        }
        List<Expr> exprs = Lists.newArrayList(parameters);
        FunctionParams functionParams = new FunctionParams(exprs);
        TableFunctionRelation relation = new TableFunctionRelation(functionName.toString(), functionParams, NodePosition.ZERO);
        if (ctx.alias != null) {
            Identifier identifier = (Identifier) visit(ctx.alias);
            relation.setAlias(new TableName(null, identifier.getValue()));
        }
        relation.setColumnOutputNames(getColumnNames(ctx.columnAliases()));
        return new NormalizedTableFunctionRelation(relation);
    }

    public List<String> getColumnNames(DruidParser.ColumnAliasesContext context) {
        if (context == null) {
            return null;
        }
        List<Identifier> targetColumnNamesIdentifiers = visitIfPresent(context.identifier(), Identifier.class);
        if (targetColumnNamesIdentifiers != null) {
            return targetColumnNamesIdentifiers.stream()
                    .map(Identifier::getValue).map(String::toLowerCase).collect(toList());
        } else {
            return null;
        }
    }

    @Override
    public ParseNode visitRowConstructor(DruidParser.RowConstructorContext context) {
        ArrayList<Expr> row = new ArrayList<>(visit(context.expression(), Expr.class));
        return new ValueList(row);
    }

    @Override
    public ParseNode visitPartitionNames(DruidParser.PartitionNamesContext context) {
        List<Identifier> identifierList = visit(context.identifier(), Identifier.class);
        return new PartitionRef(identifierList.stream().map(Identifier::getValue).collect(toList()),
                context.TEMPORARY() != null, NodePosition.ZERO);
    }

    @Override
    public ParseNode visitSubquery(DruidParser.SubqueryContext context) {
        return new SubqueryRelation(new QueryStatement((QueryRelation) visit(context.queryRelation())));
    }

    @Override
    public ParseNode visitSubqueryExpression(DruidParser.SubqueryExpressionContext context) {
        SubqueryRelation subqueryRelation = (SubqueryRelation) visit(context.subquery());
        return new Subquery(subqueryRelation.getQueryStatement());
    }

    @Override
    public ParseNode visitSubqueryWithAlias(DruidParser.SubqueryWithAliasContext context) {
        SubqueryRelation subqueryRelation = (SubqueryRelation) visit(context.subquery());
        if (context.alias != null) {
            Identifier identifier = (Identifier) visit(context.alias);
            subqueryRelation.setAlias(new TableName(null, identifier.getValue()));
        } else {
            String aliasName = "alias_" + System.currentTimeMillis();
            subqueryRelation.setAlias(new TableName(null, aliasName));
        }
        return subqueryRelation;
    }

    @Override
    public ParseNode visitInSubquery(DruidParser.InSubqueryContext context) {
        boolean isNotIn = context.NOT() != null;
        QueryRelation query = (QueryRelation) visit(context.queryRelation());

        return new InPredicate((Expr) visit(context.value), new Subquery(new QueryStatement(query)), isNotIn);
    }

    @Override
    public ParseNode visitExists(DruidParser.ExistsContext context) {
        QueryRelation query = (QueryRelation) visit(context.queryRelation());
        return new ExistsPredicate(new Subquery(new QueryStatement(query)), false);
    }

    @Override
    public ParseNode visitScalarSubquery(DruidParser.ScalarSubqueryContext context) {
        BinaryType op = getComparisonOperator(((TerminalNode) context.comparisonOperator().getChild(0))
                .getSymbol());
        Subquery subquery = new Subquery(new QueryStatement((QueryRelation) visit(context.queryRelation())));
        return new BinaryPredicate(op, (Expr) visit(context.booleanExpression()), subquery);
    }

    // ------------------------------------------- Expression ----------------------------------------------------------

    @Override
    public ParseNode visitExpressionOrDefault(DruidParser.ExpressionOrDefaultContext context) {
        if (context.DEFAULT() != null) {
            return new DefaultValueExpr(NodePosition.ZERO);
        } else {
            return visit(context.expression());
        }
    }

    @Override
    public ParseNode visitExpressionsWithDefault(DruidParser.ExpressionsWithDefaultContext context) {
        ArrayList<Expr> row = Lists.newArrayList();
        for (int i = 0; i < context.expressionOrDefault().size(); ++i) {
            row.add((Expr) visit(context.expressionOrDefault(i)));
        }
        return new ValueList(row);
    }

    @Override
    public ParseNode visitLogicalNot(DruidParser.LogicalNotContext context) {
        return new CompoundPredicate(CompoundPredicate.Operator.NOT, (Expr) visit(context.expression()), null);
    }

    @Override
    public ParseNode visitLogicalBinary(DruidParser.LogicalBinaryContext context) {
        Expr left = (Expr) visit(context.left);
        Expr right = (Expr) visit(context.right);

        if (context.operator.getType() == DruidLexer.LOGICAL_OR) {
            return new CompoundPredicate(CompoundPredicate.Operator.OR, left, right);
        } else {
            return new CompoundPredicate(getLogicalBinaryOperator(context.operator), left, right);
        }
    }

    private static CompoundPredicate.Operator getLogicalBinaryOperator(Token token) {
        switch (token.getType()) {
            case DruidLexer.AND:
                return CompoundPredicate.Operator.AND;
            case DruidLexer.OR:
                return CompoundPredicate.Operator.OR;
        }

        throw new IllegalArgumentException("Unsupported operator: " + token.getText());
    }

    @Override
    public ParseNode visitPredicate(DruidParser.PredicateContext context) {
        if (context.predicateOperations() != null) {
            return visit(context.predicateOperations());
        } else {
            return visit(context.valueExpression());
        }
    }

    @Override
    public ParseNode visitIsNull(DruidParser.IsNullContext context) {
        Expr child = (Expr) visit(context.booleanExpression());

        if (context.NOT() == null) {
            return new IsNullPredicate(child, false);
        } else {
            return new IsNullPredicate(child, true);
        }
    }

    @Override
    public ParseNode visitComparison(DruidParser.ComparisonContext context) {
        BinaryType op = getComparisonOperator(((TerminalNode) context.comparisonOperator().getChild(0))
                .getSymbol());
        return new BinaryPredicate(op, (Expr) visit(context.left), (Expr) visit(context.right));
    }

    private static BinaryType getComparisonOperator(Token symbol) {
        switch (symbol.getType()) {
            case DruidParser.EQ:
                return BinaryType.EQ;
            case DruidParser.NEQ:
                return BinaryType.NE;
            case DruidParser.LT:
                return BinaryType.LT;
            case DruidParser.LTE:
                return BinaryType.LE;
            case DruidParser.GT:
                return BinaryType.GT;
            case DruidParser.GTE:
                return BinaryType.GE;
            case DruidParser.EQ_FOR_NULL:
                return BinaryType.EQ_FOR_NULL;
        }

        throw new IllegalArgumentException("Unsupported operator: " + symbol.getText());
    }

    @Override
    public ParseNode visitInList(DruidParser.InListContext context) {
        boolean isNotIn = context.NOT() != null;
        return new InPredicate((Expr) visit(context.value),
                visit(context.expression(), Expr.class), isNotIn);
    }

    @Override
    public ParseNode visitBetween(DruidParser.BetweenContext context) {
        boolean isNotBetween = context.NOT() != null;

        return new BetweenPredicate(
                (Expr) visit(context.value),
                (Expr) visit(context.lower),
                (Expr) visit(context.upper),
                isNotBetween);
    }

    @Override
    public ParseNode visitLike(DruidParser.LikeContext context) {
        LikePredicate likePredicate;
        if (context.REGEXP() != null || context.RLIKE() != null) {
            likePredicate = new LikePredicate(LikePredicate.Operator.REGEXP,
                    (Expr) visit(context.value),
                    (Expr) visit(context.pattern));
        } else {
            likePredicate = new LikePredicate(LikePredicate.Operator.LIKE,
                    (Expr) visit(context.value),
                    (Expr) visit(context.pattern));
        }
        if (context.NOT() != null) {
            return new CompoundPredicate(CompoundPredicate.Operator.NOT, likePredicate, null);
        } else {
            return likePredicate;
        }
    }

    @Override
    public ParseNode visitSimpleCase(DruidParser.SimpleCaseContext context) {
        return new CaseExpr(
                (Expr) visit(context.caseExpr),
                visit(context.whenClause(), CaseWhenClause.class),
                (Expr) visitIfPresent(context.elseExpression));
    }

    @Override
    public ParseNode visitSearchedCase(DruidParser.SearchedCaseContext context) {
        return new CaseExpr(
                null,
                visit(context.whenClause(), CaseWhenClause.class),
                (Expr) visitIfPresent(context.elseExpression));
    }

    @Override
    public ParseNode visitWhenClause(DruidParser.WhenClauseContext context) {
        return new CaseWhenClause((Expr) visit(context.condition), (Expr) visit(context.result));
    }

    @Override
    public ParseNode visitArithmeticUnary(DruidParser.ArithmeticUnaryContext context) {
        Expr child = (Expr) visit(context.primaryExpression());
        switch (context.operator.getType()) {
            case DruidLexer.MINUS_SYMBOL:
                if (child instanceof LiteralExpr && child.getType().isNumericType()) {
                    ((LiteralExpr) child).swapSign();
                    return child;
                } else {
                    return new ArithmeticExpr(ArithmeticExpr.Operator.MULTIPLY, new IntLiteral(-1), child);
                }
            case DruidLexer.PLUS_SYMBOL:
                return child;
            case DruidLexer.BITNOT:
                return new ArithmeticExpr(ArithmeticExpr.Operator.BITNOT, child, null);
            case DruidLexer.LOGICAL_NOT:
                return new CompoundPredicate(CompoundPredicate.Operator.NOT, child, null);
            default:
                throw new UnsupportedOperationException("Unsupported sign: " + context.operator.getText());
        }
    }

    @Override
    public ParseNode visitArithmeticBinary(DruidParser.ArithmeticBinaryContext context) {
        Expr left = (Expr) visit(context.left);
        Expr right = (Expr) visit(context.right);
        if (left instanceof IntervalLiteral) {
            return new TimestampArithmeticExpr(getArithmeticBinaryOperator(context.operator), right,
                    ((IntervalLiteral) left).getValue(),
                    ((IntervalLiteral) left).getUnitIdentifier().getDescription(), true);
        }

        if (right instanceof IntervalLiteral) {
            return new TimestampArithmeticExpr(getArithmeticBinaryOperator(context.operator), left,
                    ((IntervalLiteral) right).getValue(),
                    ((IntervalLiteral) right).getUnitIdentifier().getDescription(), false);
        }

        return new ArithmeticExpr(getArithmeticBinaryOperator(context.operator), left, right);
    }

    private static ArithmeticExpr.Operator getArithmeticBinaryOperator(Token operator) {
        switch (operator.getType()) {
            case DruidLexer.PLUS_SYMBOL:
                return ArithmeticExpr.Operator.ADD;
            case DruidLexer.MINUS_SYMBOL:
                return ArithmeticExpr.Operator.SUBTRACT;
            case DruidLexer.ASTERISK_SYMBOL:
                return ArithmeticExpr.Operator.MULTIPLY;
            case DruidLexer.SLASH_SYMBOL:
                return ArithmeticExpr.Operator.DIVIDE;
            case DruidLexer.PERCENT_SYMBOL:
                return ArithmeticExpr.Operator.MOD;
            case DruidLexer.INT_DIV:
                return ArithmeticExpr.Operator.INT_DIVIDE;
            case DruidLexer.BITAND:
                return ArithmeticExpr.Operator.BITAND;
            case DruidLexer.BITOR:
                return ArithmeticExpr.Operator.BITOR;
            case DruidLexer.BITXOR:
                return ArithmeticExpr.Operator.BITXOR;
        }

        throw new UnsupportedOperationException("Unsupported operator: " + operator.getText());
    }

    @Override
    public ParseNode visitOdbcFunctionCallExpression(DruidParser.OdbcFunctionCallExpressionContext context) {
        FunctionCallExpr functionCallExpr = (FunctionCallExpr) visit(context.functionCall());
        OdbcScalarFunctionCall odbcScalarFunctionCall = new OdbcScalarFunctionCall(functionCallExpr);
        return odbcScalarFunctionCall.mappingFunction();
    }

    @Override
    public ParseNode visitSimpleFunctionCall(DruidParser.SimpleFunctionCallContext context) {
        String functionName = getQualifiedName(context.qualifiedName()).toString().toLowerCase();

        if (DruidAstBuilderConstants.DATE_FUNCTIONS.contains(functionName)) {
            if (context.expression().size() != 2) {
                throw new ParsingException(
                        functionName + " must as format " + functionName + "(date,INTERVAL expr unit)");
            }

            Expr e1 = (Expr) visit(context.expression(0));
            Expr e2 = (Expr) visit(context.expression(1));
            if (!(e2 instanceof IntervalLiteral)) {
                e2 = new IntervalLiteral(e2, new UnitIdentifier("DAY"));
            }
            IntervalLiteral intervalLiteral = (IntervalLiteral) e2;

            return new TimestampArithmeticExpr(functionName, e1, intervalLiteral.getValue(),
                    intervalLiteral.getUnitIdentifier().getDescription());
        } else if (functionName.equals(FunctionSet.ISNULL)) {
            List<Expr> params = visit(context.expression(), Expr.class);
            if (params.size() != 1) {
                throw new SemanticException("No matching function with signature: %s(%s).", functionName,
                        Joiner.on(", ").join(params.stream().map(p -> p.getType().toSql()).collect(toList())));
            }
            return new IsNullPredicate(params.get(0), false);
        } else if (functionName.equals("time_extract")) {
            if (context.expression().size() == 3) {
                throw new SemanticException("time_extract function does not support timezone");
            }
            Expr e1 = (Expr) visit(context.expression(0));
            String druidUnit = context.expression(1).getText().toUpperCase().replace("'", "");
            if (druidUnit.equals("EPOCH")) {
                FunctionName fnName = FunctionName.createFnName(FunctionSet.UNIX_TIMESTAMP);
                List<Expr> exprs = Lists.newArrayList(e1);
                FunctionParams params = new FunctionParams(exprs);
                return new FunctionCallExpr(fnName.getFunction(), params);
            } else {
                String srUnit = DruidAstBuilderConstants.TIME_EXTRACT_UNIT_MAP.get(druidUnit);
                if (StringUtils.isBlank(srUnit)) {
                    throw new SemanticException("time_extract function does not support unit: " + druidUnit);
                }
                FunctionName fnName = FunctionName.createFnName(FunctionSet.DATE_FORMAT);
                List<Expr> functionParams = Lists.newArrayList(e1, new StringLiteral(srUnit));
                FunctionParams params = new FunctionParams(functionParams);
                return new FunctionCallExpr(fnName.getFunction(), params);
            }
        } else if (functionName.equals("time_parse")) {
            return visit(context.expression(0));
        } else {
            if (functionName.equals(FunctionSet.INSTR)) {
                functionName = FunctionSet.INSTR;
            }

            List<Expr> functionParams = visit(context.expression(), Expr.class);

            FunctionName fnName = FunctionName.createFnName(functionName);
            FunctionCallExpr functionCallExpr =
                    new FunctionCallExpr(fnName.getFunction(), new FunctionParams(false, functionParams));

            if (context.over() != null) {
                return buildOverClause(functionCallExpr, context.over());
            }
            return functionCallExpr;
        }
    }

    @Override
    public ParseNode visitAggregationFunctionCall(DruidParser.AggregationFunctionCallContext context) {
        boolean isDistinct = context.aggregationFunction().DISTINCT() != null;
        String functionName;
        if (context.aggregationFunction().COUNT() != null) {
            functionName = FunctionSet.COUNT;
            if (context.aggregationFunction().FILTER() != null) {
                return filterTransformAggregation(context, functionName, isDistinct);
            }
        } else if (context.aggregationFunction().APPROX_COUNT_DISTINCT() != null) {
            functionName = FunctionSet.APPROX_COUNT_DISTINCT;
            if (context.aggregationFunction().FILTER() != null) {
                return filterTransformAggregation(context, functionName,
                        context.aggregationFunction().DISTINCT() != null);
            }
        } else if (context.aggregationFunction().ACCURATE_CARDINALITY() != null) {
            functionName = FunctionSet.COUNT;
            if (context.aggregationFunction().FILTER() != null) {
                return filterTransformAggregation(context, functionName, true);
            }
            return new FunctionCallExpr(functionName, new FunctionParams(true,
                    visit(context.aggregationFunction().expression(), Expr.class)));
        } else if (context.aggregationFunction().AVG() != null) {
            functionName = FunctionSet.AVG;
            if (context.aggregationFunction().FILTER() != null) {
                return filterTransformAggregation(context, functionName,
                        context.aggregationFunction().DISTINCT() != null);
            }
        } else if (context.aggregationFunction().SUM() != null) {
            functionName = FunctionSet.SUM;
            if (context.aggregationFunction().FILTER() != null) {
                return filterTransformAggregation(context, functionName,
                        context.aggregationFunction().DISTINCT() != null);
            }
        } else if (context.aggregationFunction().MIN() != null) {
            functionName = FunctionSet.MIN;
            if (context.aggregationFunction().FILTER() != null) {
                return filterTransformAggregation(context, functionName,
                        context.aggregationFunction().DISTINCT() != null);
            }
        } else if (context.aggregationFunction().MAX() != null) {
            functionName = FunctionSet.MAX;
            if (context.aggregationFunction().FILTER() != null) {
                return filterTransformAggregation(context, functionName,
                        context.aggregationFunction().DISTINCT() != null);
            }
        } else if (context.aggregationFunction().APPROX_QUANTILE() != null) {
            functionName = FunctionSet.PERCENTILE_APPROX;
            if (context.aggregationFunction().FILTER() != null) {
                return filterTransformAggregation(context, functionName,
                        context.aggregationFunction().DISTINCT() != null);
            }
        } else {
            throw new StarRocksPlannerException("Aggregate functions are not being parsed correctly",
                    ErrorType.INTERNAL_ERROR);
        }
        FunctionCallExpr functionCallExpr = new FunctionCallExpr(functionName,
                context.aggregationFunction().ASTERISK_SYMBOL() == null ?
                        new FunctionParams(isDistinct, visit(context.aggregationFunction().expression(), Expr.class)) :
                        FunctionParams.createStarParam());

        if (context.over() != null) {
            return buildOverClause(functionCallExpr, context.over());
        }
        return functionCallExpr;
    }

    @Override
    public ParseNode visitWindowFunctionCall(DruidParser.WindowFunctionCallContext context) {
        FunctionCallExpr functionCallExpr = (FunctionCallExpr) visit(context.windowFunction());
        return buildOverClause(functionCallExpr, context.over());
    }

    public static final ImmutableSet<String> WINDOW_FUNCTION_SET = ImmutableSet.of(
            FunctionSet.ROW_NUMBER, FunctionSet.RANK, FunctionSet.DENSE_RANK, FunctionSet.NTILE, FunctionSet.LEAD,
            FunctionSet.LAG, FunctionSet.FIRST_VALUE, FunctionSet.LAST_VALUE);

    @Override
    public ParseNode visitWindowFunction(DruidParser.WindowFunctionContext context) {
        if (WINDOW_FUNCTION_SET.contains(context.name.getText().toLowerCase())) {
            return new FunctionCallExpr(context.name.getText().toLowerCase(),
                    new FunctionParams(false, visit(context.expression(), Expr.class)));
        }
        throw new ParsingException("Unknown window function " + context.name.getText());
    }

    private AnalyticExpr buildOverClause(FunctionCallExpr functionCallExpr, DruidParser.OverContext context) {
        functionCallExpr.setIsAnalyticFnCall(true);
        List<OrderByElement> orderByElements = new ArrayList<>();
        if (context.ORDER() != null) {
            orderByElements = visit(context.sortItem(), OrderByElement.class);
        }
        List<Expr> partitionExprs = visit(context.partition, Expr.class);

        return new AnalyticExpr(functionCallExpr, partitionExprs, orderByElements,
                (AnalyticWindow) visitIfPresent(context.windowFrame()), Lists.newArrayList());
    }

    @Override
    public ParseNode visitExtract(DruidParser.ExtractContext context) {
        String fieldString = context.identifier().getText();
        return new FunctionCallExpr(fieldString,
                new FunctionParams(Lists.newArrayList((Expr) visit(context.valueExpression()))));
    }

    @Override
    public ParseNode visitCast(DruidParser.CastContext context) {
        return new CastExpr(new TypeDef(getType(context.type())), (Expr) visit(context.expression()));
    }

    @Override
    public ParseNode visitInformationFunctionExpression(DruidParser.InformationFunctionExpressionContext context) {
        if (context.name.getText().equalsIgnoreCase("database")
                || context.name.getText().equalsIgnoreCase("schema")
                || context.name.getText().equalsIgnoreCase("user")
                || context.name.getText().equalsIgnoreCase("current_user")
                || context.name.getText().equalsIgnoreCase("connection_id")) {
            return new InformationFunction(context.name.getText().toUpperCase());
        }
        throw new ParsingException("Unknown special function " + context.name.getText());
    }

    @Override
    public ParseNode visitSpecialFunctionExpression(DruidParser.SpecialFunctionExpressionContext context) {
        if (context.CHAR() != null) {
            return new FunctionCallExpr("char", visit(context.expression(), Expr.class));
        } else if (context.CURRENT_TIMESTAMP() != null) {
            return new FunctionCallExpr("current_timestamp", Lists.newArrayList());
        } else if (context.CURRENT_DATE() != null) {
            return new FunctionCallExpr("current_date", Lists.newArrayList());
        } else if (context.FLOOR() != null) {
            List<Expr> sumParams = visit(context.expression(), Expr.class);
            List<Expr> exprArrayList = new ArrayList<>();
            exprArrayList.add(sumParams.get(0));
            if (sumParams.size() == 1) {
                return new FunctionCallExpr("floor", exprArrayList);
            }
            IntervalLiteral interval;
            try {
                interval = parseTimeIdentifier(context.expression(1).getText().toUpperCase().replace("'", ""));
            } catch (AnalysisException ex) {
                LOG.error("parseTimeIdentifier error timeIdentifier={}, ", sumParams.get(1), ex);
                throw new RuntimeException("parseTimeIdentifier error: " + sumParams.get(1));
            }
            if (interval == null) {
                throw new RuntimeException("support this granularity: " + sumParams.get(1));
            }
            // time_slice(expr, INTERVAL n UNIT, boundary) is the canonical AST shape in FE:
            // four children [expr, n, unit, boundary]; the SQL printer and the analyzer both rely on it.
            IntLiteral sliceValue = (IntLiteral) interval.getValue();
            String unit = interval.getUnitIdentifier().getDescription();
            List<Expr> sliceArgs = new ArrayList<>();
            sliceArgs.add(sumParams.get(0));
            sliceArgs.add(sliceValue);
            sliceArgs.add(new StringLiteral(unit.toLowerCase()));
            sliceArgs.add(new StringLiteral("floor"));
            FunctionCallExpr timeSlice = new FunctionCallExpr("time_slice", sliceArgs);

            return new FunctionCallExpr("date_format",
                    new FunctionParams(Lists.newArrayList(timeSlice, new StringLiteral(targetFormat))));

        } else if (context.DAY() != null) {
            return new FunctionCallExpr("day", visit(context.expression(), Expr.class));
        } else if (context.HOUR() != null) {
            return new FunctionCallExpr("hour", visit(context.expression(), Expr.class));
        } else if (context.IF() != null) {
            return new FunctionCallExpr("if", visit(context.expression(), Expr.class));
        } else if (context.LEFT() != null) {
            return new FunctionCallExpr("left", visit(context.expression(), Expr.class));
        } else if (context.LIKE() != null) {
            return new FunctionCallExpr("like", visit(context.expression(), Expr.class));
        } else if (context.MINUTE() != null) {
            return new FunctionCallExpr("minute", visit(context.expression(), Expr.class));
        } else if (context.MOD() != null) {
            return new FunctionCallExpr("mod", visit(context.expression(), Expr.class));
        } else if (context.MONTH() != null) {
            return new FunctionCallExpr("month", visit(context.expression(), Expr.class));
        } else if (context.QUARTER() != null) {
            return new FunctionCallExpr("quarter", visit(context.expression(), Expr.class));
        } else if (context.REGEXP() != null) {
            return new FunctionCallExpr("regexp", visit(context.expression(), Expr.class));
        } else if (context.REPLACE() != null) {
            return new FunctionCallExpr("replace", visit(context.expression(), Expr.class));
        } else if (context.RIGHT() != null) {
            return new FunctionCallExpr("right", visit(context.expression(), Expr.class));
        } else if (context.RLIKE() != null) {
            return new FunctionCallExpr("regexp", visit(context.expression(), Expr.class));
        } else if (context.SECOND() != null) {
            return new FunctionCallExpr("second", visit(context.expression(), Expr.class));
        } else if (context.YEAR() != null) {
            return new FunctionCallExpr("year", visit(context.expression(), Expr.class));
        } else if (context.TIMESTAMPDIFF() != null) {
            String functionName = "TIMESTAMPDIFF";
            UnitIdentifier e1 = (UnitIdentifier) visit(context.unitIdentifier());
            Expr e2 = (Expr) visit(context.expression(0));
            if (e2 instanceof FunctionCallExpr) {
                FunctionCallExpr expr = (FunctionCallExpr) e2;
                if (expr.getFnName().toString().equalsIgnoreCase("time_parse")) {
                    e2 = expr.getParams().exprs().get(0);
                }
            }
            Expr e3 = (Expr) visit(context.expression(1));
            if (e3 instanceof FunctionCallExpr) {
                FunctionCallExpr expr = (FunctionCallExpr) e3;
                if (expr.getFnName().toString().equalsIgnoreCase("time_parse")) {
                    e3 = expr.getParams().exprs().get(0);
                }
            }
            return new TimestampArithmeticExpr(functionName, e3, e2, e1.getDescription());
        } else if (context.TIMESTAMPADD() != null) {
            String functionName = "TIMESTAMPADD";
            UnitIdentifier e1 = (UnitIdentifier) visit(context.unitIdentifier());
            Expr e2 = (Expr) visit(context.expression(0));
            Expr e3 = (Expr) visit(context.expression(1));

            return new TimestampArithmeticExpr(functionName, e3, e2, e1.getDescription());
        }

        throw new ParsingException("No matching function with signature: %s(%s).", context.getText(),
                visit(context.expression(), Expr.class));
    }

    @Override
    public ParseNode visitConcat(DruidParser.ConcatContext context) {
        Expr left = (Expr) visit(context.left);
        Expr right = (Expr) visit(context.right);
        return new FunctionCallExpr("concat", new FunctionParams(Lists.newArrayList(left, right)));
    }

    @Override
    public ParseNode visitNullLiteral(DruidParser.NullLiteralContext context) {
        return new NullLiteral();
    }

    @Override
    public ParseNode visitBooleanLiteral(DruidParser.BooleanLiteralContext context) {
        return new BoolLiteral(context.getText());
    }

    @Override
    public ParseNode visitNumericLiteral(DruidParser.NumericLiteralContext context) {
        return visit(context.number());
    }

    @Override
    public ParseNode visitIntegerValue(DruidParser.IntegerValueContext context) {
        try {
            BigInteger intLiteral = new BigInteger(context.getText());
            // Note: val is positive, because we do not recognize minus character in 'IntegerLiteral'
            // -2^63 will be recognized as large int(__int128)
            if (intLiteral.compareTo(DruidAstBuilderConstants.LONG_MAX) <= 0) {
                return new IntLiteral(intLiteral.longValue());
            } else if (intLiteral.compareTo(DruidAstBuilderConstants.LARGEINT_MAX_ABS) <= 0) {
                return new LargeIntLiteral(intLiteral.toString());
            } else {
                throw new ParsingException("Numeric overflow " + intLiteral);
            }
        } catch (NumberFormatException e) {
            throw new ParsingException("Invalid numeric literal: " + context.getText());
        }
    }

    @Override
    public ParseNode visitDoubleValue(DruidParser.DoubleValueContext context) {
        try {
            if (SqlModeHelper.check(sqlMode, SqlModeHelper.MODE_DOUBLE_LITERAL)) {
                return new FloatLiteral(context.getText());
            } else {
                BigDecimal decimal = new BigDecimal(context.getText());
                int precision = DecimalLiteral.getRealPrecision(decimal);
                int scale = DecimalLiteral.getRealScale(decimal);
                int integerPartWidth = precision - scale;
                if (integerPartWidth > 38) {
                    return new FloatLiteral(context.getText());
                }
                return new DecimalLiteral(decimal);
            }
        } catch (NumberFormatException e) {
            throw new ParsingException(e.getMessage());
        }
    }

    @Override
    public ParseNode visitDecimalValue(DruidParser.DecimalValueContext context) {
        try {
            if (SqlModeHelper.check(sqlMode, SqlModeHelper.MODE_DOUBLE_LITERAL)) {
                return new FloatLiteral(context.getText());
            } else {
                return new DecimalLiteral(context.getText());
            }
        } catch (RuntimeException e) {
            throw new ParsingException(e.getMessage());
        }
    }

    @Override
    public ParseNode visitDateLiteral(DruidParser.DateLiteralContext context) {
        String value = ((StringLiteral) visit(context.string())).getValue();
        try {
            LocalDateTime dateTime = DateUtils.parseStrictDateTime(value);
            if (context.DATE() != null) {
                return new DateLiteral(dateTime, DateType.DATE);
            }
            if (context.DATETIME() != null || context.TIMESTAMP() != null) {
                return new DateLiteral(dateTime, DateType.DATETIME);
            }
        } catch (RuntimeException e) {
            throw new ParsingException(e.getMessage());
        }
        throw new ParsingException("Parse Error : unknown type " + context.getText());
    }

    @Override
    public ParseNode visitString(DruidParser.StringContext context) {
        String quotedString;
        if (context.SINGLE_QUOTED_TEXT() != null) {
            quotedString = context.SINGLE_QUOTED_TEXT().getText();
            return new StringLiteral(escapeBackSlash(quotedString.substring(1, quotedString.length() - 1)));
        } else {
            quotedString = context.DOUBLE_QUOTED_TEXT().getText();
            // For support mysql embedded quotation
            // In a double-quoted string, two double-quotes are combined into one double-quote
            return new StringLiteral(escapeBackSlash(quotedString.substring(1, quotedString.length() - 1))
                    .replace("\"\"", "\""));
        }
    }

    private static String escapeBackSlash(String str) {
        StringWriter writer = new StringWriter();
        int strLen = str.length();
        for (int i = 0; i < strLen; ++i) {
            char c = str.charAt(i);
            if (c == '\\' && (i + 1) < strLen) {
                switch (str.charAt(i + 1)) {
                    case 'n':
                        writer.append('\n');
                        break;
                    case 't':
                        writer.append('\t');
                        break;
                    case 'r':
                        writer.append('\r');
                        break;
                    case 'b':
                        writer.append('\b');
                        break;
                    case '0':
                        writer.append('\0'); // Ascii null
                        break;
                    case 'Z': // ^Z must be escaped on Win32
                        writer.append('\032');
                        break;
                    case '_':
                    case '%':
                        writer.append('\\'); // remember prefix for wildcard
                        /* Fall through */
                    default:
                        writer.append(str.charAt(i + 1));
                        break;
                }
                i++;
            } else {
                writer.append(c);
            }
        }

        return writer.toString();
    }

    @Override
    public ParseNode visitArrayConstructor(DruidParser.ArrayConstructorContext context) {
        if (context.arrayType() != null) {
            return new ArrayExpr(new ArrayType(getType(context.arrayType().type())),
                    visit(context.expression(), Expr.class));
        }

        return new ArrayExpr(null, visit(context.expression(), Expr.class));
    }

    @Override
    public ParseNode visitArraySubscript(DruidParser.ArraySubscriptContext context) {
        Expr value = (Expr) visit(context.value);
        Expr index = (Expr) visit(context.index);
        return new CollectionElementExpr(value, index, true);
    }

    @Override
    public ParseNode visitInterval(DruidParser.IntervalContext context) {
        return new IntervalLiteral((Expr) visit(context.value), (UnitIdentifier) visit(context.from));
    }

    @Override
    public ParseNode visitUnitIdentifier(DruidParser.UnitIdentifierContext context) {
        return new UnitIdentifier(context.getText());
    }

    @Override
    public ParseNode visitColumnReference(DruidParser.ColumnReferenceContext context) {
        if (context.identifier() != null) {
            String value = context.identifier().getText();
            // A single-quoted value reaching a column reference is a string literal, not a column.
            if (value.length() >= 2 && value.startsWith("'") && value.endsWith("'")) {
                return new StringLiteral(value.substring(1, value.length() - 1).replace("''", "'"));
            }
            // Identifiers must be plain here: the SQL printer adds backquotes itself.
            if (value.length() >= 2 && value.startsWith("\"") && value.endsWith("\"")) {
                value = value.substring(1, value.length() - 1).replace("\"\"", "\"");
            }
            String valueLowerCase = value.toLowerCase();
            Identifier identifier = new Identifier(value);

            if ((valueLowerCase.equals("\"__time\"") || valueLowerCase.equals("__time"))
                    && !sqlTimeZone.equals(DruidAstBuilderConstants.DEFAULT_SQL_TIME_ZONE)) {
                identifier = new Identifier("__time");
                List<Expr> params = new ArrayList<>();
                params.add(new SlotRef(null, identifier.getValue(), identifier.getValue()));
                params.add(new StringLiteral(DruidAstBuilderConstants.DEFAULT_SQL_TIME_ZONE));
                params.add(new StringLiteral(sqlTimeZone));
                return new FunctionCallExpr(FunctionSet.CONVERT_TZ, params);
            }

            return new SlotRef(null, identifier.getValue(), identifier.getValue());
        } else {
            QualifiedName qualifiedName = getQualifiedName(context.qualifiedName());
            List<String> parts = qualifiedName.getParts();
            TableName tableName;
            if (parts.size() == 4) {
                tableName = new TableName(qualifiedName.getParts().get(0),
                        qualifiedName.getParts().get(1), qualifiedName.getParts().get(2));
                return new SlotRef(tableName, parts.get(3), parts.get(3));
            } else if (parts.size() == 3) {
                tableName = new TableName(qualifiedName.getParts().get(0), qualifiedName.getParts().get(1));
                return new SlotRef(tableName, parts.get(2), parts.get(2));
            } else if (parts.size() == 2) {
                tableName = new TableName(null, qualifiedName.getParts().get(0));
                return new SlotRef(tableName, parts.get(1), parts.get(1));
            } else {
                throw new ParsingException("Unqualified column reference " + qualifiedName);
            }
        }
    }

    @Override
    public ParseNode visitArrowExpression(DruidParser.ArrowExpressionContext context) {
        Expr expr = (Expr) visit(context.primaryExpression());
        StringLiteral stringLiteral = (StringLiteral) visit(context.string());

        return new ArrowExpr(expr, stringLiteral);
    }

    @Override
    public ParseNode visitCollate(DruidParser.CollateContext context) {
        return visit(context.primaryExpression());
    }

    @Override
    public ParseNode visitParenthesizedExpression(DruidParser.ParenthesizedExpressionContext context) {
        return visit(context.expression());
    }

    @Override
    public ParseNode visitUnquotedIdentifier(DruidParser.UnquotedIdentifierContext context) {
        return new Identifier(context.getText());
    }

    @Override
    public ParseNode visitBackQuotedIdentifier(DruidParser.BackQuotedIdentifierContext context) {
        return new Identifier(context.getText().replace("`", ""));
    }

    @Override
    public ParseNode visitDigitIdentifier(DruidParser.DigitIdentifierContext context) {
        return new Identifier(context.getText());
    }

    // ------------------------------------------- COMMON AST --------------------------------------------------------------

    private static StatementBase.ExplainLevel getExplainType(DruidParser.ExplainDescContext context) {
        StatementBase.ExplainLevel explainLevel = StatementBase.ExplainLevel.NORMAL;
        if (context.LOGICAL() != null) {
            explainLevel = StatementBase.ExplainLevel.LOGICAL;
        } else if (context.VERBOSE() != null) {
            explainLevel = StatementBase.ExplainLevel.VERBOSE;
        } else if (context.COSTS() != null) {
            explainLevel = StatementBase.ExplainLevel.COSTS;
        }
        return explainLevel;
    }

    @Override
    public ParseNode visitProperty(DruidParser.PropertyContext context) {
        return new Property(((StringLiteral) visit(context.key)).getStringValue(),
                ((StringLiteral) visit(context.value)).getStringValue());
    }

    @Override
    public ParseNode visitOutfile(DruidParser.OutfileContext context) {
        Map<String, String> properties = new HashMap<>();
        if (context.properties() != null) {
            List<Property> propertyList = visit(context.properties().property(), Property.class);
            for (Property property : propertyList) {
                properties.put(property.getKey(), property.getValue());
            }
        }

        String format = null;
        if (context.fileFormat() != null) {
            if (context.fileFormat().identifier() != null) {
                format = ((Identifier) visit(context.fileFormat().identifier())).getValue();
            } else if (context.fileFormat().string() != null) {
                format = ((StringLiteral) visit(context.fileFormat().string())).getStringValue();
            }
        }

        return new OutFileClause(((StringLiteral) visit(context.file)).getStringValue(), format, properties);
    }

    @Override
    public ParseNode visitColumnNameWithComment(DruidParser.ColumnNameWithCommentContext context) {
        String comment = null;
        if (context.comment() != null) {
            comment = ((StringLiteral) visit(context.comment())).getStringValue();
        }

        return new ColWithComment(((Identifier) visit(context.identifier())).getValue(), comment, NodePosition.ZERO);
    }

    @Override
    public ParseNode visitIdentifierOrString(DruidParser.IdentifierOrStringContext context) {
        String s = null;
        if (context.identifier() != null) {
            s = ((Identifier) visit(context.identifier())).getValue();
        } else if (context.string() != null) {
            s = ((StringLiteral) visit(context.string())).getStringValue();
        }
        return new Identifier(s);
    }

    @Override
    public ParseNode visitUserWithHostAndBlanket(DruidParser.UserWithHostAndBlanketContext context) {
        Identifier user = (Identifier) visit(context.identifierOrString(0));
        Identifier host = (Identifier) visit(context.identifierOrString(1));
        return new UserRef(user.getValue(), host.getValue(), true);
    }

    @Override
    public ParseNode visitUserWithHost(DruidParser.UserWithHostContext context) {
        Identifier user = (Identifier) visit(context.identifierOrString(0));
        Identifier host = (Identifier) visit(context.identifierOrString(1));
        return new UserRef(user.getValue(), host.getValue(), false);
    }

    @Override
    public ParseNode visitUserWithoutHost(DruidParser.UserWithoutHostContext context) {
        Identifier user = (Identifier) visit(context.identifierOrString());
        return new UserRef(user.getValue(), "%", false);
    }

    // ------------------------------------------- Util Functions -------------------------------------------

    private <T> List<T> visit(List<? extends ParserRuleContext> contexts, Class<T> clazz) {
        return contexts.stream()
                .map(this::visit)
                .map(clazz::cast)
                .collect(toList());
    }

    private <T> List<T> visitIfPresent(List<? extends ParserRuleContext> contexts, Class<T> clazz) {
        if (contexts != null && contexts.size() != 0) {
            return contexts.stream()
                    .map(this::visit)
                    .map(clazz::cast)
                    .collect(toList());
        } else {
            return null;
        }
    }

    private ParseNode visitIfPresent(ParserRuleContext context) {
        if (context != null) {
            return visit(context);
        } else {
            return null;
        }
    }

    private QualifiedName getQualifiedName(DruidParser.QualifiedNameContext context) {
        List<String> parts;
        if (context.getText().contains("\"") || context.getText().contains("\'")) {
            parts = visit(context.identifier(), StringLiteral.class).stream()
                    .map(StringLiteral::getValue)
                    .collect(Collectors.toList());
        } else {
            parts = visit(context.identifier(), Identifier.class).stream()
                    .map(Identifier::getValue)
                    .collect(Collectors.toList());
        }

        return QualifiedName.of(parts);
    }

    private TableName qualifiedNameToTableName(QualifiedName qualifiedName) {
        // Hierarchy: catalog.database.table
        List<String> parts = qualifiedName.getParts();
        TableName tableName;
        if (parts.size() == 3) {
            tableName = new TableName(parts.get(0), parts.get(1), parts.get(2));
        } else if (parts.size() == 2) {
            tableName = new TableName(null, qualifiedName.getParts().get(0), qualifiedName.getParts().get(1));
        } else if (parts.size() == 1) {
            tableName = new TableName(null, null, parts.get(0));
        } else {
            throw new ParsingException("error table name ");
        }
        return tableName;
    }

    public Type getType(DruidParser.TypeContext context) {
        if (context.baseType() != null) {
            return getBaseType(context.baseType());
        } else if (context.decimalType() != null) {
            return getDecimalType(context.decimalType());
        } else if (context.arrayType() != null) {
            return getArrayType(context.arrayType());
        }
        throw new IllegalArgumentException("Unsupported type specification: " + context.getText());
    }

    private Type getBaseType(DruidParser.BaseTypeContext context) {
        int length = -1;
        if (context.typeParameter() != null) {
            length = Integer.parseInt(context.typeParameter().INTEGER_VALUE().toString());
        }
        switch (context.getChild(0).getText().toUpperCase()) {
            case "STRING":
                return TypeFactory.createVarcharType(StringType.DEFAULT_STRING_LENGTH);
            case "VARCHAR":
                return TypeFactory.createVarcharType(length);
            case "CHAR":
                return TypeFactory.createCharType(length);
            default:
                break;
        }
        if (context.SIGNED() != null || context.UNSIGNED() != null) {
            return IntegerType.INT;
        }
        if (context.HLL() != null) {
            return HLLType.HLL;
        }
        return getTypeByName(context.getChild(0).getText());
    }

    public ScalarType getDecimalType(DruidParser.DecimalTypeContext context) {
        Integer precision = null;
        Integer scale = null;
        if (context.precision != null) {
            precision = Integer.parseInt(context.precision.getText());
            if (context.scale != null) {
                scale = Integer.parseInt(context.scale.getText());
            }
        }
        if (context.DECIMAL() != null || context.NUMERIC() != null) {
            if (precision != null) {
                if (scale != null) {
                    return TypeFactory.createUnifiedDecimalType(precision, scale);
                }
                return TypeFactory.createUnifiedDecimalType(precision);
            }
            return TypeFactory.createUnifiedDecimalType(10, 0);
        } else if (context.DECIMAL32() != null || context.DECIMAL64() != null || context.DECIMAL128() != null) {
            final PrimitiveType primitiveType =
                    PrimitiveType.valueOf(context.children.get(0).getText().toUpperCase());
            if (precision != null) {
                if (scale != null) {
                    return TypeFactory.createDecimalV3Type(primitiveType, precision, scale);
                }
                return TypeFactory.createDecimalV3Type(primitiveType, precision);
            }
            return TypeFactory.createDecimalV3Type(primitiveType);
        } else if (context.DECIMALV2() != null) {
            if (precision != null) {
                if (scale != null) {
                    return TypeFactory.createDecimalV2Type(precision, scale);
                }
                return TypeFactory.createDecimalV2Type(precision);
            }
            return DecimalType.DEFAULT_DECIMALV2;
        } else {
            throw new IllegalArgumentException("Unsupported type " + context.getText());
        }
    }

    public ArrayType getArrayType(DruidParser.ArrayTypeContext context) {
        return new ArrayType(getType(context.type()));
    }

    private static ScalarType getTypeByName(String typeName) {
        if (typeName == null) {
            return null;
        }
        switch (typeName.toUpperCase()) {
            case "BOOLEAN":
                return BooleanType.BOOLEAN;
            case "TINYINT":
                return IntegerType.TINYINT;
            case "SMALLINT":
                return IntegerType.SMALLINT;
            case "INT":
            case "INTEGER":
                return IntegerType.INT;
            case "BIGINT":
                return IntegerType.BIGINT;
            case "LARGEINT":
                return IntegerType.LARGEINT;
            case "FLOAT":
                return FloatType.FLOAT;
            case "DOUBLE":
                return FloatType.DOUBLE;
            case "DATE":
                return DateType.DATE;
            case "DATETIME":
                return DateType.DATETIME;
            case "TIME":
                return DateType.TIME;
            case "BITMAP":
                return BitmapType.BITMAP;
            case "PERCENTILE":
                return PercentileType.PERCENTILE;
            case "JSON":
                return JsonType.JSON;
            case "HLL":
                return HLLType.HLL;
            default:
                throw new ParsingException("Unsupported type: " + typeName);
        }
    }

    public IntervalLiteral parseTimeIdentifier(String timeIdentifier) throws AnalysisException {
        switch (timeIdentifier) {
            case "SECOND":
                return new IntervalLiteral(new IntLiteral(1), new UnitIdentifier("SECOND"));
            case "TWO_SECOND":
                return new IntervalLiteral(new IntLiteral(2), new UnitIdentifier("SECOND"));
            case "THREE_SECOND":
                return new IntervalLiteral(new IntLiteral(3), new UnitIdentifier("SECOND"));
            case "FOUR_SECOND":
                return new IntervalLiteral(new IntLiteral(4), new UnitIdentifier("SECOND"));
            case "FIVE_SECOND":
                return new IntervalLiteral(new IntLiteral(5), new UnitIdentifier("SECOND"));
            case "SIX_SECOND":
                return new IntervalLiteral(new IntLiteral(6), new UnitIdentifier("SECOND"));
            case "SEVEN_SECOND":
                return new IntervalLiteral(new IntLiteral(7), new UnitIdentifier("SECOND"));
            case "EIGHT_SECOND":
                return new IntervalLiteral(new IntLiteral(8), new UnitIdentifier("SECOND"));
            case "NINE_SECOND":
                return new IntervalLiteral(new IntLiteral(9), new UnitIdentifier("SECOND"));
            case "TEN_SECOND":
                return new IntervalLiteral(new IntLiteral(10), new UnitIdentifier("SECOND"));
            case "ELEVEN_SECOND":
                return new IntervalLiteral(new IntLiteral(11), new UnitIdentifier("SECOND"));
            case "TWELVE_SECOND":
                return new IntervalLiteral(new IntLiteral(12), new UnitIdentifier("SECOND"));
            case "THIRTEEN_SECOND":
                return new IntervalLiteral(new IntLiteral(13), new UnitIdentifier("SECOND"));
            case "FOURTEEN_SECOND":
                return new IntervalLiteral(new IntLiteral(14), new UnitIdentifier("SECOND"));
            case "FIFTEEN_SECOND":
                return new IntervalLiteral(new IntLiteral(15), new UnitIdentifier("SECOND"));
            case "SIXTEEN_SECOND":
                return new IntervalLiteral(new IntLiteral(16), new UnitIdentifier("SECOND"));
            case "SEVENTEEN_SECOND":
                return new IntervalLiteral(new IntLiteral(17), new UnitIdentifier("SECOND"));
            case "EIGHTEEN_SECOND":
                return new IntervalLiteral(new IntLiteral(18), new UnitIdentifier("SECOND"));
            case "NINETEEN_SECOND":
                return new IntervalLiteral(new IntLiteral(19), new UnitIdentifier("SECOND"));
            case "TWENTY_SECOND":
                return new IntervalLiteral(new IntLiteral(20), new UnitIdentifier("SECOND"));
            case "TWENTY_ONE_SECOND":
                return new IntervalLiteral(new IntLiteral(21), new UnitIdentifier("SECOND"));
            case "TWENTY_TWO_SECOND":
                return new IntervalLiteral(new IntLiteral(22), new UnitIdentifier("SECOND"));
            case "TWENTY_THREE_SECOND":
                return new IntervalLiteral(new IntLiteral(23), new UnitIdentifier("SECOND"));
            case "TWENTY_FOUR_SECOND":
                return new IntervalLiteral(new IntLiteral(24), new UnitIdentifier("SECOND"));
            case "TWENTY_FIVE_SECOND":
                return new IntervalLiteral(new IntLiteral(25), new UnitIdentifier("SECOND"));
            case "TWENTY_SIX_SECOND":
                return new IntervalLiteral(new IntLiteral(26), new UnitIdentifier("SECOND"));
            case "TWENTY_SEVEN_SECOND":
                return new IntervalLiteral(new IntLiteral(27), new UnitIdentifier("SECOND"));
            case "TWENTY_EIGHT_SECOND":
                return new IntervalLiteral(new IntLiteral(28), new UnitIdentifier("SECOND"));
            case "TWENTY_NINE_SECOND":
                return new IntervalLiteral(new IntLiteral(29), new UnitIdentifier("SECOND"));
            case "THIRTY_SECOND":
                return new IntervalLiteral(new IntLiteral(30), new UnitIdentifier("SECOND"));
            case "THIRTY_ONE_SECOND":
                return new IntervalLiteral(new IntLiteral(31), new UnitIdentifier("SECOND"));
            case "THIRTY_TWO_SECOND":
                return new IntervalLiteral(new IntLiteral(32), new UnitIdentifier("SECOND"));
            case "THIRTY_THREE_SECOND":
                return new IntervalLiteral(new IntLiteral(33), new UnitIdentifier("SECOND"));
            case "THIRTY_FOUR_SECOND":
                return new IntervalLiteral(new IntLiteral(34), new UnitIdentifier("SECOND"));
            case "THIRTY_FIVE_SECOND":
                return new IntervalLiteral(new IntLiteral(35), new UnitIdentifier("SECOND"));
            case "THIRTY_SIX_SECOND":
                return new IntervalLiteral(new IntLiteral(36), new UnitIdentifier("SECOND"));
            case "THIRTY_SEVEN_SECOND":
                return new IntervalLiteral(new IntLiteral(37), new UnitIdentifier("SECOND"));
            case "THIRTY_EIGHT_SECOND":
                return new IntervalLiteral(new IntLiteral(38), new UnitIdentifier("SECOND"));
            case "THIRTY_NINE_SECOND":
                return new IntervalLiteral(new IntLiteral(39), new UnitIdentifier("SECOND"));
            case "FORTY_SECOND":
                return new IntervalLiteral(new IntLiteral(40), new UnitIdentifier("SECOND"));
            case "FORTY_ONE_SECOND":
                return new IntervalLiteral(new IntLiteral(41), new UnitIdentifier("SECOND"));
            case "FORTY_TWO_SECOND":
                return new IntervalLiteral(new IntLiteral(42), new UnitIdentifier("SECOND"));
            case "FORTY_THREE_SECOND":
                return new IntervalLiteral(new IntLiteral(43), new UnitIdentifier("SECOND"));
            case "FORTY_FOUR_SECOND":
                return new IntervalLiteral(new IntLiteral(44), new UnitIdentifier("SECOND"));
            case "FORTY_FIVE_SECOND":
                return new IntervalLiteral(new IntLiteral(45), new UnitIdentifier("SECOND"));
            case "FORTY_SIX_SECOND":
                return new IntervalLiteral(new IntLiteral(46), new UnitIdentifier("SECOND"));
            case "FORTY_SEVEN_SECOND":
                return new IntervalLiteral(new IntLiteral(47), new UnitIdentifier("SECOND"));
            case "FORTY_EIGHT_SECOND":
                return new IntervalLiteral(new IntLiteral(48), new UnitIdentifier("SECOND"));
            case "FORTY_NINE_SECOND":
                return new IntervalLiteral(new IntLiteral(49), new UnitIdentifier("SECOND"));
            case "FIFTY_SECOND":
                return new IntervalLiteral(new IntLiteral(50), new UnitIdentifier("SECOND"));
            case "FIFTY_ONE_SECOND":
                return new IntervalLiteral(new IntLiteral(51), new UnitIdentifier("SECOND"));
            case "FIFTY_TWO_SECOND":
                return new IntervalLiteral(new IntLiteral(52), new UnitIdentifier("SECOND"));
            case "FIFTY_THREE_SECOND":
                return new IntervalLiteral(new IntLiteral(53), new UnitIdentifier("SECOND"));
            case "FIFTY_FOUR_SECOND":
                return new IntervalLiteral(new IntLiteral(54), new UnitIdentifier("SECOND"));
            case "FIFTY_FIVE_SECOND":
                return new IntervalLiteral(new IntLiteral(55), new UnitIdentifier("SECOND"));
            case "FIFTY_SIX_SECOND":
                return new IntervalLiteral(new IntLiteral(56), new UnitIdentifier("SECOND"));
            case "FIFTY_SEVEN_SECOND":
                return new IntervalLiteral(new IntLiteral(57), new UnitIdentifier("SECOND"));
            case "FIFTY_EIGHT_SECOND":
                return new IntervalLiteral(new IntLiteral(58), new UnitIdentifier("SECOND"));
            case "FIFTY_NINE_SECOND":
                return new IntervalLiteral(new IntLiteral(59), new UnitIdentifier("SECOND"));
            case "MINUTE":
                return new IntervalLiteral(new IntLiteral(1), new UnitIdentifier("MINUTE"));
            case "FIVE_MINUTE":
                return new IntervalLiteral(new IntLiteral(5), new UnitIdentifier("MINUTE"));
            case "TEN_MINUTE":
                return new IntervalLiteral(new IntLiteral(10), new UnitIdentifier("MINUTE"));
            case "FIFTEEN_MINUTE":
                return new IntervalLiteral(new IntLiteral(15), new UnitIdentifier("MINUTE"));
            case "THIRTY_MINUTE":
                return new IntervalLiteral(new IntLiteral(30), new UnitIdentifier("MINUTE"));
            case "HOUR":
                return new IntervalLiteral(new IntLiteral(1), new UnitIdentifier("HOUR"));
            case "SIX_HOUR":
                return new IntervalLiteral(new IntLiteral(6), new UnitIdentifier("HOUR"));
            case "DAY":
                return new IntervalLiteral(new IntLiteral(1), new UnitIdentifier("DAY"));
            case "WEEK":
                return new IntervalLiteral(new IntLiteral(1), new UnitIdentifier("WEEK"));
            case "MONTH":
                return new IntervalLiteral(new IntLiteral(1), new UnitIdentifier("MONTH"));
            case "YEAR":
                return new IntervalLiteral(new IntLiteral(1), new UnitIdentifier("YEAR"));
        }
        return null;
    }

    public ParseNode filterTransformAggregation(DruidParser.AggregationFunctionCallContext context,
                                                String functionName,
                                                Boolean isDistinct) {
        List<Expr> aggregationParams = visit(context.aggregationFunction().expression(), Expr.class);
        Expr condition = (Expr) visit(context.aggregationFunction().where);
        List<CaseWhenClause> thenExpr = new ArrayList<>();
        thenExpr.add(new CaseWhenClause(condition, aggregationParams.get(0)));
        CaseExpr elseCaseExpr;
        if (StringUtils.equals(FunctionSet.SUM, functionName)) {
            elseCaseExpr = new CaseExpr(null, thenExpr, new IntLiteral(0));
        } else {
            elseCaseExpr = new CaseExpr(null, thenExpr, new NullLiteral());
        }
        List<Expr> functionParams = new ArrayList<>();
        functionParams.add(elseCaseExpr);
        if (StringUtils.equals(functionName, FunctionSet.PERCENTILE_APPROX)) {
            functionParams.add(aggregationParams.get(1));
            if (aggregationParams.size() == 4) {
                functionParams.add(aggregationParams.get(2));
            }
        }
        FunctionCallExpr functionCallExpr =
                new FunctionCallExpr(functionName, new FunctionParams(isDistinct, functionParams));
        if (context.over() != null) {
            return buildOverClause(functionCallExpr, context.over());
        }
        return functionCallExpr;
    }
}
