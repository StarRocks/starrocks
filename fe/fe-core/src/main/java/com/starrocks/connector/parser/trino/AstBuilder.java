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

package com.starrocks.connector.parser.trino;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.TableName;
import com.starrocks.common.util.DateUtils;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.sql.analyzer.RelationId;
import com.starrocks.sql.ast.CTERelation;
import com.starrocks.sql.ast.CreateTableAsSelectStmt;
import com.starrocks.sql.ast.CreateTableStmt;
import com.starrocks.sql.ast.DropTableStmt;
import com.starrocks.sql.ast.ExceptRelation;
import com.starrocks.sql.ast.GroupByClause;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.IntersectRelation;
import com.starrocks.sql.ast.JoinOperator;
import com.starrocks.sql.ast.JoinRelation;
import com.starrocks.sql.ast.NormalizedTableFunctionRelation;
import com.starrocks.sql.ast.OrderByElement;
import com.starrocks.sql.ast.ParseNode;
import com.starrocks.sql.ast.QualifiedName;
import com.starrocks.sql.ast.QueryPeriod;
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
import com.starrocks.sql.ast.TableRef;
import com.starrocks.sql.ast.TableRelation;
import com.starrocks.sql.ast.UnionRelation;
import com.starrocks.sql.ast.UnitIdentifier;
import com.starrocks.sql.ast.ValueList;
import com.starrocks.sql.ast.ValuesRelation;
import com.starrocks.sql.ast.expression.AnalyticExpr;
import com.starrocks.sql.ast.expression.AnalyticWindow;
import com.starrocks.sql.ast.expression.AnalyticWindowBoundary;
import com.starrocks.sql.ast.expression.ArithmeticExpr;
import com.starrocks.sql.ast.expression.ArrayExpr;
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
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.FloatLiteral;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.FunctionParams;
import com.starrocks.sql.ast.expression.GroupingFunctionCallExpr;
import com.starrocks.sql.ast.expression.InformationFunction;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.LambdaArgument;
import com.starrocks.sql.ast.expression.LambdaFunctionExpr;
import com.starrocks.sql.ast.expression.LargeIntLiteral;
import com.starrocks.sql.ast.expression.LimitElement;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.NullLiteral;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.SubfieldExpr;
import com.starrocks.sql.ast.expression.Subquery;
import com.starrocks.sql.ast.expression.TimestampArithmeticExpr;
import com.starrocks.sql.ast.expression.TypeDef;
import com.starrocks.sql.ast.expression.VarBinaryLiteral;
import com.starrocks.sql.ast.expression.VariableExpr;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.sql.parser.ParsingException;
import com.starrocks.type.ArrayType;
import com.starrocks.type.BitmapType;
import com.starrocks.type.BooleanType;
import com.starrocks.type.CharType;
import com.starrocks.type.DateType;
import com.starrocks.type.DecimalType;
import com.starrocks.type.FloatType;
import com.starrocks.type.FunctionType;
import com.starrocks.type.HLLType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.JsonType;
import com.starrocks.type.MapType;
import com.starrocks.type.NullType;
import com.starrocks.type.PercentileType;
import com.starrocks.type.ScalarType;
import com.starrocks.type.StringType;
import com.starrocks.type.StructField;
import com.starrocks.type.StructType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeFactory;
import com.starrocks.type.UnknownType;
import com.starrocks.type.VarbinaryType;
import com.starrocks.type.VarcharType;
import com.starrocks.type.VariantType;
import io.trino.sql.tree.AliasedRelation;
import io.trino.sql.tree.AllColumns;
import io.trino.sql.tree.ArithmeticBinaryExpression;
import io.trino.sql.tree.ArithmeticUnaryExpression;
import io.trino.sql.tree.ArrayConstructor;
import io.trino.sql.tree.AstVisitor;
import io.trino.sql.tree.AtTimeZone;
import io.trino.sql.tree.BetweenPredicate;
import io.trino.sql.tree.BinaryLiteral;
import io.trino.sql.tree.BooleanLiteral;
import io.trino.sql.tree.Cast;
import io.trino.sql.tree.CoalesceExpression;
import io.trino.sql.tree.ComparisonExpression;
import io.trino.sql.tree.CreateTableAsSelect;
import io.trino.sql.tree.Cube;
import io.trino.sql.tree.CurrentCatalog;
import io.trino.sql.tree.CurrentSchema;
import io.trino.sql.tree.CurrentTime;
import io.trino.sql.tree.CurrentUser;
import io.trino.sql.tree.DataType;
import io.trino.sql.tree.DataTypeParameter;
import io.trino.sql.tree.DateTimeDataType;
import io.trino.sql.tree.DereferenceExpression;
import io.trino.sql.tree.DoubleLiteral;
import io.trino.sql.tree.DropTable;
import io.trino.sql.tree.Except;
import io.trino.sql.tree.ExistsPredicate;
import io.trino.sql.tree.Explain;
import io.trino.sql.tree.ExplainAnalyze;
import io.trino.sql.tree.ExplainType;
import io.trino.sql.tree.Expression;
import io.trino.sql.tree.Extract;
import io.trino.sql.tree.FrameBound;
import io.trino.sql.tree.FunctionCall;
import io.trino.sql.tree.GenericDataType;
import io.trino.sql.tree.GenericLiteral;
import io.trino.sql.tree.GroupBy;
import io.trino.sql.tree.GroupingElement;
import io.trino.sql.tree.GroupingOperation;
import io.trino.sql.tree.GroupingSets;
import io.trino.sql.tree.Identifier;
import io.trino.sql.tree.IfExpression;
import io.trino.sql.tree.InListExpression;
import io.trino.sql.tree.InPredicate;
import io.trino.sql.tree.Insert;
import io.trino.sql.tree.Intersect;
import io.trino.sql.tree.IntervalLiteral;
import io.trino.sql.tree.IsNotNullPredicate;
import io.trino.sql.tree.IsNullPredicate;
import io.trino.sql.tree.Join;
import io.trino.sql.tree.JoinCriteria;
import io.trino.sql.tree.JoinOn;
import io.trino.sql.tree.JoinUsing;
import io.trino.sql.tree.JsonArray;
import io.trino.sql.tree.JsonArrayElement;
import io.trino.sql.tree.JsonQuery;
import io.trino.sql.tree.LambdaArgumentDeclaration;
import io.trino.sql.tree.LambdaExpression;
import io.trino.sql.tree.LikePredicate;
import io.trino.sql.tree.Limit;
import io.trino.sql.tree.LogicalExpression;
import io.trino.sql.tree.LongLiteral;
import io.trino.sql.tree.Node;
import io.trino.sql.tree.NotExpression;
import io.trino.sql.tree.NullIfExpression;
import io.trino.sql.tree.NumericParameter;
import io.trino.sql.tree.Offset;
import io.trino.sql.tree.Property;
import io.trino.sql.tree.Query;
import io.trino.sql.tree.QuerySpecification;
import io.trino.sql.tree.Rollup;
import io.trino.sql.tree.Row;
import io.trino.sql.tree.RowDataType;
import io.trino.sql.tree.SearchedCaseExpression;
import io.trino.sql.tree.SelectItem;
import io.trino.sql.tree.SetOperation;
import io.trino.sql.tree.SimpleCaseExpression;
import io.trino.sql.tree.SimpleGroupBy;
import io.trino.sql.tree.SingleColumn;
import io.trino.sql.tree.SortItem;
import io.trino.sql.tree.StringLiteral;
import io.trino.sql.tree.SubqueryExpression;
import io.trino.sql.tree.SubscriptExpression;
import io.trino.sql.tree.Table;
import io.trino.sql.tree.TableSubquery;
import io.trino.sql.tree.TimestampLiteral;
import io.trino.sql.tree.Trim;
import io.trino.sql.tree.TryExpression;
import io.trino.sql.tree.TypeParameter;
import io.trino.sql.tree.Union;
import io.trino.sql.tree.Unnest;
import io.trino.sql.tree.Values;
import io.trino.sql.tree.WhenClause;
import io.trino.sql.tree.Window;
import io.trino.sql.tree.WindowFrame;
import io.trino.sql.tree.WindowSpecification;
import io.trino.sql.tree.WithQuery;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.DateTimeException;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static com.starrocks.catalog.FunctionSet.ARRAY_AGG_DISTINCT;
import static com.starrocks.common.util.TimeUtils.parseLocalDateTimeFromString;
import static com.starrocks.common.util.TimeUtils.parseTimeZoneFromString;
import static com.starrocks.connector.parser.trino.TrinoParserUtils.alignWithInputDatetimeType;
import static com.starrocks.connector.trino.TrinoParserUnsupportedException.trinoParserUnsupportedException;
import static com.starrocks.sql.ast.expression.AnalyticWindowBoundary.BoundaryType.CURRENT_ROW;
import static com.starrocks.sql.ast.expression.AnalyticWindowBoundary.BoundaryType.FOLLOWING;
import static com.starrocks.sql.ast.expression.AnalyticWindowBoundary.BoundaryType.PRECEDING;
import static com.starrocks.sql.ast.expression.AnalyticWindowBoundary.BoundaryType.UNBOUNDED_FOLLOWING;
import static com.starrocks.sql.ast.expression.AnalyticWindowBoundary.BoundaryType.UNBOUNDED_PRECEDING;
import static com.starrocks.sql.common.UnsupportedException.unsupportedException;
import static com.starrocks.sql.parser.ErrorMsgProxy.PARSER_ERROR_MSG;
import static com.starrocks.type.DateType.DATETIME;
import static com.starrocks.type.DateType.TIME;
import static com.starrocks.type.FloatType.FLOAT;
import static java.util.stream.Collectors.toList;

public class AstBuilder extends AstVisitor<ParseNode, ParseTreeContext> {
    private static final String WITH_TIMEZONE = "with_timezone";
    private static final String AT_TIMEZONE = "at_timezone";
    // A date or timestamp string in the plain form Trino and StarRocks both take, with its fractional seconds
    private static final Pattern PLAIN_TIMESTAMP = Pattern.compile(
            "\\s*(\\d{4})-\\d{1,2}-\\d{1,2}(?:\\s+\\d{1,2}:\\d{1,2}(?::\\d{1,2}(?:\\.(\\d+))?)?)?\\s*");
    private static final Set<String> MILLISECOND_PARSE_FUNCTIONS = Set.of("date_parse", "parse_datetime",
            "from_iso8601_timestamp");
    // Trino functions that read only the wall-clock fields of their first argument and return a value without a zone
    private static final Set<String> WALL_CLOCK_FUNCTIONS = Set.of("date", "year", "quarter", "month", "week",
            "week_of_year", "day", "day_of_month", "day_of_week", "dow", "day_of_year", "doy", "year_of_week", "yow",
            "hour", "minute", "second", "last_day_of_month");

    private final long sqlMode;
    // Expressions that their consumer reads only as a wall-clock time; Trino expressions compare by value, so by identity
    private final Set<Expression> wallClockArguments = Collections.newSetFromMap(new IdentityHashMap<>());
    // with_timezone values whose consumer formats them, which in Trino rounds the instant to milliseconds; by identity
    private final Set<Expression> formattedArguments = Collections.newSetFromMap(new IdentityHashMap<>());
    // Whether the statement has a date_format or format_datetime call that may print other than Trino. Its argument
    // can be a with_timezone value through a cast, a derived table or a CTE, which isn't tracked, so every
    // with_timezone in such a statement is rejected
    private final boolean hasFormatUnlikeTrino;
    // Expressions that their consumer reads by value or that the statement returns: comparison, BETWEEN, IN and
    // IS NULL operands, sort and grouping keys, and the outermost query's columns; by identity
    private final Set<Expression> valueArguments = Collections.newSetFromMap(new IdentityHashMap<>());
    // Whether the statement calls with_timezone. Then every TIMESTAMP(p) cast in it rounds as in Trino, because a
    // derived table or a CTE can hand the cast's value to with_timezone or compare it with a with_timezone value
    private final boolean hasWithTimezone;
    // Whether the statement calls date_parse, which returns TIMESTAMP(3) in Trino and drops the digits that StarRocks
    // keeps. Rounding a with_timezone value of it would round those digits, and that isn't tracked through
    // Whether the statement calls a parse that returns TIMESTAMP(3) in Trino and drops the digits that StarRocks keeps
    // (date_parse, parse_datetime, from_iso8601_timestamp). Rounding a with_timezone value of it would round those
    // digits, and that isn't tracked through casts or projections, so every with_timezone in such a statement is
    // rejected
    private final boolean hasMillisecondParse;

    public AstBuilder(long sqlMode, Node statement) {
        this.sqlMode = sqlMode;
        this.hasFormatUnlikeTrino = containsFormatCallUnlikeTrino(statement);
        this.hasWithTimezone = containsCall(statement, Set.of(WITH_TIMEZONE));
        this.hasMillisecondParse = containsCall(statement, MILLISECOND_PARSE_FUNCTIONS);
        addValueArguments(statement);
        addOutputColumns(statement);
    }

    private void addValueArguments(Node node) {
        if (node instanceof ComparisonExpression) {
            valueArguments.add(((ComparisonExpression) node).getLeft());
            valueArguments.add(((ComparisonExpression) node).getRight());
        } else if (node instanceof BetweenPredicate) {
            valueArguments.addAll(List.of(((BetweenPredicate) node).getValue(), ((BetweenPredicate) node).getMin(),
                    ((BetweenPredicate) node).getMax()));
        } else if (node instanceof InPredicate) {
            valueArguments.add(((InPredicate) node).getValue());
            if (((InPredicate) node).getValueList() instanceof InListExpression) {
                valueArguments.addAll(((InListExpression) ((InPredicate) node).getValueList()).getValues());
            }
        } else if (node instanceof IsNullPredicate) {
            valueArguments.add(((IsNullPredicate) node).getValue());
        } else if (node instanceof IsNotNullPredicate) {
            valueArguments.add(((IsNotNullPredicate) node).getValue());
        } else if (node instanceof SortItem) {
            valueArguments.add(((SortItem) node).getSortKey());
        } else if (node instanceof SimpleGroupBy) {
            valueArguments.addAll(((SimpleGroupBy) node).getExpressions());
        }
        node.getChildren().forEach(this::addValueArguments);
    }

    private void addOutputColumns(Node node) {
        if (node instanceof Explain) {
            addOutputColumns(((Explain) node).getStatement());
        } else if (node instanceof Query) {
            addOutputColumns(((Query) node).getQueryBody());
        } else if (node instanceof SetOperation) {
            ((SetOperation) node).getRelations().forEach(this::addOutputColumns);
        } else if (node instanceof QuerySpecification) {
            for (SelectItem item : ((QuerySpecification) node).getSelect().getSelectItems()) {
                if (item instanceof SingleColumn) {
                    valueArguments.add(((SingleColumn) item).getExpression());
                }
            }
        }
    }

    private static final ImmutableMap<Join.Type, JoinOperator> JOIN_TYPE_MAP =
            ImmutableMap.<Join.Type, JoinOperator>builder().
                    put(Join.Type.LEFT, JoinOperator.LEFT_OUTER_JOIN)
                    .put(Join.Type.RIGHT, JoinOperator.RIGHT_OUTER_JOIN)
                    .put(Join.Type.FULL, JoinOperator.FULL_OUTER_JOIN)
                    .put(Join.Type.INNER, JoinOperator.INNER_JOIN)
                    .put(Join.Type.CROSS, JoinOperator.CROSS_JOIN)
                    .put(Join.Type.IMPLICIT, JoinOperator.INNER_JOIN)
                    .build();

    private static final ImmutableMap<ComparisonExpression.Operator, BinaryType> COMPARISON_OPERATOR_MAP =
            ImmutableMap.<ComparisonExpression.Operator, BinaryType>builder().
                    put(ComparisonExpression.Operator.EQUAL, BinaryType.EQ)
                    .put(ComparisonExpression.Operator.LESS_THAN, BinaryType.LT)
                    .put(ComparisonExpression.Operator.LESS_THAN_OR_EQUAL, BinaryType.LE)
                    .put(ComparisonExpression.Operator.GREATER_THAN, BinaryType.GT)
                    .put(ComparisonExpression.Operator.GREATER_THAN_OR_EQUAL, BinaryType.GE)
                    .put(ComparisonExpression.Operator.NOT_EQUAL, BinaryType.NE)
                    .put(ComparisonExpression.Operator.IS_DISTINCT_FROM, BinaryType.EQ_FOR_NULL)
                    .build();

    private static final ImmutableMap<ArithmeticBinaryExpression.Operator, ArithmeticExpr.Operator> BINARY_OPERATOR_MAP =
            ImmutableMap.of(ArithmeticBinaryExpression.Operator.ADD, ArithmeticExpr.Operator.ADD,
                    ArithmeticBinaryExpression.Operator.SUBTRACT, ArithmeticExpr.Operator.SUBTRACT,
                    ArithmeticBinaryExpression.Operator.MULTIPLY, ArithmeticExpr.Operator.MULTIPLY,
                    ArithmeticBinaryExpression.Operator.DIVIDE, ArithmeticExpr.Operator.DIVIDE,
                    ArithmeticBinaryExpression.Operator.MODULUS, ArithmeticExpr.Operator.MOD);

    private static final ImmutableSet<String> AGGREGATION_FUNCTION_SET =
            ImmutableSet.<String>builder()
                    .add(FunctionSet.AVG)
                    .add(FunctionSet.COUNT)
                    .add(FunctionSet.SUM)
                    .add(FunctionSet.MIN)
                    .add(FunctionSet.ARRAY_AGG)
                    .add(FunctionSet.MAX)
                    .build();

    private ParseNode visit(Node node, ParseTreeContext context) {
        return this.process(node, context);
    }

    private <T> List<T> visit(Node node, ParseTreeContext context, Class<T> clazz) {
        return node.getChildren().stream().map(child -> this.process(child, context)).
                map(clazz::cast).collect(Collectors.toList());
    }

    private <T> List<T> visit(List<? extends Node> nodes, ParseTreeContext context, Class<T> clazz) {
        return nodes.stream().map(child -> this.process(child, context)).map(clazz::cast).collect(Collectors.toList());
    }

    private ParseNode processOptional(Optional<? extends Node> node, ParseTreeContext context) {
        return node.map(value -> process(value, context)).orElse(null);
    }

    @Override
    protected ParseNode visitNode(Node node, ParseTreeContext context) {
        if (node instanceof JsonArrayElement) {
            return visit(((JsonArrayElement) node).getValue(), context);
        } else {
            throw trinoParserUnsupportedException(String.format("Unsupported node [%s]", node.toString()));
        }
    }

    @Override
    protected ParseNode visitRelation(io.trino.sql.tree.Relation node, ParseTreeContext context) {
        throw trinoParserUnsupportedException(String.format("Unsupported relation [%s]", node.toString()));
    }

    @Override
    protected ParseNode visitExpression(Expression node, ParseTreeContext context) {
        throw trinoParserUnsupportedException(String.format("Unsupported expression [%s]", node.toString()));
    }

    @Override
    protected ParseNode visitExplain(Explain node, ParseTreeContext context) {
        Optional<ExplainType> explainType = node.getOptions().stream().filter(option -> option instanceof ExplainType).
                map(type -> (ExplainType) type).findFirst();
        StatementBase.ExplainLevel explainLevel = StatementBase.ExplainLevel.NORMAL;
        if (explainType.isPresent()) {
            ExplainType.Type type = explainType.get().getType();
            if (type == ExplainType.Type.LOGICAL) {
                explainLevel = StatementBase.ExplainLevel.LOGICAL;
            } else if (type == ExplainType.Type.DISTRIBUTED) {
                explainLevel = StatementBase.ExplainLevel.VERBOSE;
            } else if (type == ExplainType.Type.IO) {
                explainLevel = StatementBase.ExplainLevel.COSTS;
            }
        }
        return applyExplain((StatementBase) visit(node.getStatement(), context), explainLevel);
    }

    @Override
    protected ParseNode visitExplainAnalyze(ExplainAnalyze node, ParseTreeContext context) {
        return applyExplain((StatementBase) visit(node.getStatement(), context), StatementBase.ExplainLevel.ANALYZE);
    }

    private StatementBase applyExplain(StatementBase statement, StatementBase.ExplainLevel explainLevel) {
        if (statement instanceof QueryStatement) {
            statement.setIsExplain(true, explainLevel);
            return statement;
        }
        if (statement instanceof InsertStmt) {
            ((InsertStmt) statement).getQueryStatement().setIsExplain(true, explainLevel);
            return statement;
        }
        throw trinoParserUnsupportedException(String.format("Unsupported statement [%s] for EXPLAIN",
                statement.getClass().getSimpleName()));
    }

    @Override
    protected ParseNode visitQuery(Query node, ParseTreeContext context) {
        QueryRelation queryRelation = (QueryRelation) visit(node.getQueryBody(), context);
        // When trino have a simple query specification followed by order by, offset, limit or fetch,
        // it fold the order by, limit, offset or fetch clauses into the query specification,
        // no need to do anything else here.
        if (!(node.getQueryBody() instanceof QuerySpecification)) {
            if (node.getOrderBy().isPresent()) {
                queryRelation.setOrderBy(visit(node.getOrderBy().get(), context, OrderByElement.class));
            } else {
                queryRelation.setOrderBy(new ArrayList<>());
            }
            queryRelation.setLimit((LimitElement) processOptional(node.getLimit(), context));
        }

        // fetch
        // offset
        // with
        List<CTERelation> withQuery = new ArrayList<>();
        if (node.getWith().isPresent()) {
            withQuery = visit(node.getWith().get().getQueries(), context, CTERelation.class);
        }
        withQuery.forEach(queryRelation::addCTERelation);

        return new QueryStatement(queryRelation);
    }

    @Override
    protected ParseNode visitWithQuery(WithQuery node, ParseTreeContext context) {
        QueryStatement queryStatement = (QueryStatement) visit(node.getQuery(), context);

        return new CTERelation(
                RelationId.of(queryStatement.getQueryRelation()).hashCode(),
                node.getName().getValue().toLowerCase(),
                getColumnNames(node.getColumnNames()),
                queryStatement,
                false,
                true);
    }

    public List<String> getColumnNames(Optional<List<Identifier>> columnNames) {
        if (!columnNames.isPresent() || columnNames.get().isEmpty()) {
            return null;
        }

        // StarRocks tables are not case-sensitive, so targetColumnNames are converted
        // to lowercase characters to facilitate subsequent matching.
        return columnNames.get().stream().map(Identifier::getValue).map(String::toLowerCase).collect(toList());
    }

    @Override
    protected ParseNode visitQuerySpecification(QuerySpecification node, ParseTreeContext context) {
        List<SelectListItem> selectListItems = node.getSelect().getSelectItems().stream().map(
                        selectItem -> visit(selectItem, context)).map(selectItem -> (SelectListItem) selectItem).
                collect(Collectors.toList());
        boolean isDistinct = node.getSelect().isDistinct();
        SelectList selectList = new SelectList(selectListItems, isDistinct);
        Relation from = normalizeStandaloneUnnest((Relation) processOptional(node.getFrom(), context));

        // from == null means a statement without from or from dual, add a single row of null values here
        if (from == null) {
            from = ValuesRelation.newDualRelation();
        }

        SelectRelation resultSelectRelation = new SelectRelation(
                selectList,
                from,
                (Expr) processOptional(node.getWhere(), context),
                (GroupByClause) processOptional(node.getGroupBy(), context),
                (Expr) processOptional(node.getHaving(), context));

        if (node.getOrderBy().isPresent()) {
            resultSelectRelation.setOrderBy(visit(node.getOrderBy().get(), context, OrderByElement.class));
        } else {
            resultSelectRelation.setOrderBy(new ArrayList<>());
        }

        LimitElement limitElement = (LimitElement) processOptional(node.getLimit(), context);
        if (node.getOffset().isPresent()) {
            if (limitElement == null) {
                throw unsupportedException("Trino Parser on StarRocks does not support OFFSET without LIMIT now");
            }
            LimitElement offsetElement = (LimitElement) processOptional(node.getOffset(), context);
            limitElement = new LimitElement(offsetElement.getOffset(), limitElement.getLimit());
        }
        resultSelectRelation.setLimit(limitElement);
        return resultSelectRelation;
    }

    @Override
    protected ParseNode visitAliasedRelation(AliasedRelation node, ParseTreeContext context) {
        Relation relation = (Relation) visit(node.getRelation(), context);
        relation.setAlias(new TableName(null, node.getAlias().getValue()));
        List<String> columnNames = getColumnNames(Optional.ofNullable(node.getColumnNames()));
        if (columnNames != null && !columnNames.isEmpty()) {
            relation.setColumnOutputNames(columnNames);

            if (relation instanceof SubqueryRelation) {
                // set value relation alias name here, otherwise sr optimizer will lose the alias name
                SubqueryRelation subqueryRelation = (SubqueryRelation) relation;
                if (subqueryRelation.getQueryStatement().getQueryRelation() instanceof ValuesRelation) {
                    ValuesRelation valuesRelation = (ValuesRelation) subqueryRelation.getQueryStatement().getQueryRelation();
                    valuesRelation.setColumnOutputNames(columnNames);
                }
            }
        }
        return relation;
    }

    @Override
    protected ParseNode visitValues(Values node, ParseTreeContext context) {
        if (node.getRows().isEmpty()) {
            return null;
        } else {
            List<Expr> rows = visit(node.getRows(), context, Expr.class);
            List<ValueList> valueLists = Lists.newArrayList();

            if (node.getRows().get(0) instanceof Row) {
                // (values (1,2),(3,4),(5,6)), has three rows, each row is row function call
                for (Expr rowFnCall : rows) {
                    valueLists.add(new ValueList(rowFnCall.getChildren()));
                }
            } else {
                // (values 1,2,3,4,5,6), has six rows, each row has one int value
                for (Expr value : rows) {
                    valueLists.add(new ValueList(Lists.newArrayList(value)));
                }
            }
            List<List<Expr>> records = valueLists.stream().map(ValueList::getRow).collect(toList());

            List<String> colNames = Lists.newArrayList();
            for (int i = 0; i < records.get(0).size(); ++i) {
                colNames.add("column_" + i);
            }

            return new ValuesRelation(records, colNames);
        }
    }

    @Override
    protected ParseNode visitUnnest(Unnest node, ParseTreeContext context) {
        if (node.isWithOrdinality()) {
            throw unsupportedException("Trino Parser on StarRocks does not support UNNEST WITH ORDINALITY now");
        }
        List<Expr> arguments = visit(node.getExpressions(), context, Expr.class);
        List<Expr> expressions = new ArrayList<>();

        for (Expr arg : arguments) {
            if (arg instanceof ArrayExpr) {
                if (!arg.getChildren().isEmpty()) {
                    // need to covert array[row(1,2), row(3,4))] to array[1,3], array[2,4], so SR could unnest it
                    Expr firstArrayElement = arg.getChildren().get(0);
                    if (firstArrayElement instanceof FunctionCallExpr && ((FunctionCallExpr) firstArrayElement).getFunctionName().
                            equalsIgnoreCase("row")) {
                        List<List<Expr>> items = new ArrayList<>();
                        for (Expr row : arg.getChildren()) {
                            int rowIndex = 0;
                            for (Expr literal : row.getChildren()) {
                                if (items.size() <= rowIndex) {
                                    items.add(new ArrayList<>());
                                    items.get(rowIndex).add(literal);
                                } else {
                                    items.get(rowIndex).add(literal);
                                }
                                ++rowIndex;
                            }
                        }

                        for (List<Expr> item : items) {
                            Expr arrayExpr = new ArrayExpr(null, item);
                            expressions.add(arrayExpr);
                        }
                        continue;
                    }
                }
            }
            expressions.add(arg);
        }

        FunctionCallExpr functionCallExpr = new FunctionCallExpr("unnest", expressions);
        TableFunctionRelation tableFunctionRelation = new TableFunctionRelation(functionCallExpr);
        return tableFunctionRelation;
    }

    // Trino accepts UNNEST anywhere a relation can appear, but StarRocks only accepts a bare table function on
    // the right side of a lateral join. A standalone UNNEST, or one on the left side of a join, has no left input
    // to correlate with, so normalize it the same way as TABLE(unnest(...)): a lateral join with a one-row
    // relation that exposes only the UNNEST columns. An UNNEST on the right side of a join stays attached to its
    // left input and can still reference that input's columns.
    private static Relation normalizeStandaloneUnnest(Relation relation) {
        if (relation instanceof TableFunctionRelation) {
            NormalizedTableFunctionRelation normalized =
                    new NormalizedTableFunctionRelation((TableFunctionRelation) relation);
            // Expose the UNNEST alias on the wrapper too, so a subquery in a JOIN ON clause can resolve it.
            normalized.setAlias(relation.getResolveTableName());
            return normalized;
        }
        return relation;
    }

    @Override
    protected ParseNode visitTable(Table node, ParseTreeContext context) {
        TableName tableName = qualifiedNameToTableName(convertQualifiedName(node.getName()));
        TableRelation tableRelation = new TableRelation(tableName);
        // Trino carries time travel (FOR VERSION/TIMESTAMP AS OF) on the table itself; without
        // forwarding it the clause would be silently dropped and the query would read the latest snapshot.
        node.getQueryPeriod().ifPresent(queryPeriod -> tableRelation.setQueryPeriod(toQueryPeriod(queryPeriod, context)));
        return tableRelation;
    }

    // FOR TIMESTAMP/VERSION AS OF <expr>, mapped onto the same QueryPeriod the StarRocks parser builds
    // in visitTableAtom, so analysis and planning of time travel stay dialect-independent.
    private QueryPeriod toQueryPeriod(io.trino.sql.tree.QueryPeriod node, ParseTreeContext context) {
        QueryPeriod.PeriodType periodType;
        switch (node.getRangeType()) {
            case TIMESTAMP:
                periodType = QueryPeriod.PeriodType.TIMESTAMP;
                break;
            case VERSION:
                periodType = QueryPeriod.PeriodType.VERSION;
                break;
            default:
                throw trinoParserUnsupportedException("Unsupported query period type [" + node.getRangeType() + "]");
        }
        // Trino only builds an "AS OF" period today; anything else must not be dropped silently.
        if (node.getEnd().isEmpty()) {
            throw trinoParserUnsupportedException("Unsupported query period [" + node + "]");
        }
        return new QueryPeriod(periodType, (Expr) visit(node.getEnd().get(), context));
    }

    @Override
    protected ParseNode visitGroupBy(GroupBy node, ParseTreeContext context) {
        if (node.getGroupingElements().isEmpty()) {
            return null;
        }

        if (node.getGroupingElements().stream().map(g -> g.getClass().getName()).distinct().count() > 1) {
            throw unsupportedException("Trino Parser on StarRocks does not support Combining multiple grouping " +
                    "expressions now");
        }

        GroupingElement groupingElement = node.getGroupingElements().get(0);
        if (groupingElement instanceof SimpleGroupBy) {
            List<Expr> groupByExpressions = visit(node.getGroupingElements(), context, Expr.class);
            return new GroupByClause(new ArrayList<>(groupByExpressions), GroupByClause.GroupingType.GROUP_BY);
        } else {
            // RollUp/Cube/GroupingSet
            return visit(node.getGroupingElements().get(0), context);
        }
    }

    @Override
    protected ParseNode visitSimpleGroupBy(SimpleGroupBy node, ParseTreeContext context) {
        Preconditions.checkArgument(node.getExpressions().size() == 1,
                "SimpleGroupBy should have only one element in the expression.");
        return visit(node.getExpressions().get(0), context);
    }

    @Override
    protected ParseNode visitRollup(Rollup node, ParseTreeContext context) {
        return new GroupByClause((ArrayList<Expr>) visit(node.getExpressions(), context, Expr.class),
                GroupByClause.GroupingType.ROLLUP);
    }

    @Override
    protected ParseNode visitCube(Cube node, ParseTreeContext context) {
        return new GroupByClause((ArrayList<Expr>) visit(node.getExpressions(), context, Expr.class),
                GroupByClause.GroupingType.CUBE);
    }

    @Override
    protected ParseNode visitGroupingSets(GroupingSets node, ParseTreeContext context) {
        List<ArrayList<Expr>> groupingSets = new ArrayList<>();
        for (List<Expression> groupingSet : node.getSets()) {
            List<Expr> exprList = visit(groupingSet, context, Expr.class);
            groupingSets.add(new ArrayList<>(exprList));
        }

        return new GroupByClause(groupingSets, GroupByClause.GroupingType.GROUPING_SETS);
    }

    @Override
    protected ParseNode visitGroupingOperation(GroupingOperation node, ParseTreeContext context) {
        List<Expr> arguments = visit(node.getGroupingColumns(), context, Expr.class);
        return new GroupingFunctionCallExpr("grouping", arguments);
    }

    @Override
    protected ParseNode visitSortItem(SortItem node, ParseTreeContext context) {
        boolean isAsc = node.getOrdering() == SortItem.Ordering.ASCENDING;
        return new OrderByElement((Expr) visit(node.getSortKey(), context), isAsc,
                getNullOrderingType(isAsc, node.getNullOrdering()));
    }

    @Override
    protected ParseNode visitOffset(Offset node, ParseTreeContext context) {
        long offset = ((LiteralExpr) visit(node.getRowCount(), context)).getLongValue();
        return new LimitElement(offset, LimitElement.NO_LIMIT.getLimit());
    }

    @Override
    protected ParseNode visitLimit(Limit node, ParseTreeContext context) {
        long limit = ((LiteralExpr) visit(node.getRowCount(), context)).getLongValue();
        return new LimitElement(0, limit);
    }

    private boolean getNullOrderingType(boolean isAsc, SortItem.NullOrdering nullOrdering) {
        if (nullOrdering == SortItem.NullOrdering.UNDEFINED) {
            return (!SqlModeHelper.check(sqlMode, SqlModeHelper.MODE_SORT_NULLS_LAST)) == isAsc;
        }

        return nullOrdering == SortItem.NullOrdering.FIRST;
    }

    private QualifiedName convertQualifiedName(io.trino.sql.tree.QualifiedName qualifiedName) {
        return QualifiedName.of(qualifiedName.getParts());
    }

    private TableName qualifiedNameToTableName(QualifiedName qualifiedName) {
        // Hierarchy: catalog.database.table
        List<String> parts = qualifiedName.getParts();
        if (parts.size() == 3) {
            return new TableName(parts.get(0), parts.get(1), parts.get(2));
        } else if (parts.size() == 2) {
            return new TableName(null, qualifiedName.getParts().get(0), qualifiedName.getParts().get(1));
        } else if (parts.size() == 1) {
            return new TableName(null, null, qualifiedName.getParts().get(0));
        } else {
            throw new ParsingException(String.format("error table name: %s", qualifiedName));
        }
    }

    @Override
    protected ParseNode visitJoin(Join node, ParseTreeContext context) {
        Relation left = normalizeStandaloneUnnest((Relation) visit(node.getLeft(), context));
        Relation right = (Relation) visit(node.getRight(), context);
        JoinOperator joinType = JOIN_TYPE_MAP.get(node.getType());
        if (joinType == null) {
            throw new ParsingException("Join Type %s is illegal", node.getType());
        }

        Expr predicate = null;
        List<String> usingColNames = null;
        if (node.getCriteria().isPresent()) {
            JoinCriteria joinCriteria = node.getCriteria().get();
            if (joinCriteria instanceof JoinOn) {
                predicate = (Expr) visit(((JoinOn) joinCriteria).getExpression(), context);
            } else if (joinCriteria instanceof JoinUsing) {
                usingColNames = ((JoinUsing) joinCriteria).getColumns().stream().map(Identifier::getValue).
                        collect(Collectors.toList());
            }
        }
        JoinRelation joinRelation = new JoinRelation(joinType, left, right, predicate, false);
        joinRelation.setUsingColNames(usingColNames);

        return joinRelation;
    }

    @Override
    protected ParseNode visitTableSubquery(TableSubquery node, ParseTreeContext context) {
        QueryStatement queryStatement = (QueryStatement) visit(node.getQuery(), context);
        return new SubqueryRelation(queryStatement);
    }

    protected ParseNode visitSetOperation(SetOperation node, ParseTreeContext context) {
        QueryRelation left = (QueryRelation) visit(node.getRelations().get(0), context);
        QueryRelation right = (QueryRelation) visit(node.getRelations().get(1), context);
        SetQualifier setQualifier = node.isDistinct() ? SetQualifier.DISTINCT : SetQualifier.ALL;

        if (node instanceof Union) {
            if (left instanceof UnionRelation && ((UnionRelation) left).getQualifier().equals(setQualifier)) {
                ((UnionRelation) left).addRelation(right);
                return left;
            } else {
                return new UnionRelation(Lists.newArrayList(left, right), setQualifier);
            }
        } else if (node instanceof Intersect) {
            if (left instanceof IntersectRelation && ((IntersectRelation) left).getQualifier().equals(setQualifier)) {
                ((IntersectRelation) left).addRelation(right);
                return left;
            } else {
                return new IntersectRelation(Lists.newArrayList(left, right), setQualifier);
            }
        } else if (node instanceof Except) {
            if (left instanceof ExceptRelation && ((ExceptRelation) left).getQualifier().equals(setQualifier)) {
                ((ExceptRelation) left).addRelation(right);
                return left;
            } else {
                return new ExceptRelation(Lists.newArrayList(left, right), setQualifier);
            }
        } else {
            throw new ParsingException("Unsupported set operation: " + node);
        }
    }

    @Override
    protected ParseNode visitUnion(Union node, ParseTreeContext context) {
        return visitSetOperation(node, context);
    }

    @Override
    protected ParseNode visitIntersect(Intersect node, ParseTreeContext context) {
        return visitSetOperation(node, context);
    }

    @Override
    protected ParseNode visitExcept(Except node, ParseTreeContext context) {
        return visitSetOperation(node, context);
    }

    @Override
    protected ParseNode visitSingleColumn(SingleColumn node, ParseTreeContext context) {
        String alias = null;
        if (node.getAlias().isPresent()) {
            alias = node.getAlias().get().getValue();
        }

        Expr expression = (Expr) visit(node.getExpression(), context);
        return new SelectListItem(expression, alias);
    }

    @Override
    protected ParseNode visitAllColumns(AllColumns node, ParseTreeContext context) {
        if (node.getTarget().isPresent()) {
            SlotRef target = (SlotRef) visit(node.getTarget().get(), context);
            return new SelectListItem(qualifiedNameToTableName(target.getQualifiedName()));
        }
        return new SelectListItem(null);
    }

    @Override
    protected ParseNode visitRow(Row node, ParseTreeContext context) {
        List<Expr> items = visit(node.getItems(), context, Expr.class);
        return new FunctionCallExpr("row", items);
    }

    @Override
    protected ParseNode visitArrayConstructor(ArrayConstructor node, ParseTreeContext context) {
        List<Expr> exprs;
        if (node.getValues() != null) {
            exprs = visit(node.getValues(), context, Expr.class);
        } else {
            exprs = Collections.emptyList();
        }
        return new ArrayExpr(null, exprs);
    }

    @Override
    protected ParseNode visitSubscriptExpression(SubscriptExpression node, ParseTreeContext context) {
        Expr value = (Expr) visit(node.getBase(), context);
        Expr index = (Expr) visit(node.getIndex(), context);
        return new CollectionElementExpr(value, index, true);
    }

    @Override
    protected ParseNode visitFunctionCall(FunctionCall node, ParseTreeContext context) {
        if (isAtTimezoneOfWithTimezone(node)) {
            return convertWithTimezone(node, (FunctionCall) node.getArguments().get(0), node.getArguments().get(1),
                    context);
        }
        if (isWithTimezone(node)) {
            return convertWithTimezone(node, node, null, context);
        }
        if (node.getName().toString().equalsIgnoreCase(WITH_TIMEZONE)) {
            throw unsupportedWithTimezone(node);
        }
        addWallClockArguments(node);
        List<Expr> arguments = visit(node.getArguments(), context, Expr.class);
        // A format rounds a TIMESTAMP cast of a with_timezone value to milliseconds too
        if (!node.getArguments().isEmpty() && node.getArguments().get(0) instanceof Cast
                && formattedArguments.contains(node.getArguments().get(0))
                && isWithTimezoneTimestamp(node.getArguments().get(0))) {
            arguments.set(0, roundHalfUp(arguments.get(0), 3));
        }

        Expr callExpr;
        String functionName = node.getName().toString();
        Expr convertedFunctionCall = Trino2SRFunctionCallTransformer.convert(node.getName().toString(), arguments);
        if (convertedFunctionCall != null) {
            callExpr = convertedFunctionCall;
        } else if (FunctionSet.INFORMATION_FUNCTIONS.contains(functionName)) {
            callExpr = new InformationFunction(node.getName().toString().toUpperCase());
        } else if (AGGREGATION_FUNCTION_SET.contains(functionName)) {
            boolean isDistinct = node.isDistinct();
            boolean isStar = node.getArguments().isEmpty();
            List<OrderByElement> orderByElements = new ArrayList<>();
            if (node.getOrderBy().isPresent()) {
                orderByElements = visit(node.getOrderBy().get(), context, OrderByElement.class);
                orderByElements.forEach(e -> arguments.add(e.getExpr()));
            }
            Optional<Expression> filterExpr = node.getFilter();
            if (filterExpr.isPresent()) {
                // convert agg filter to agg_if
                boolean isCountFunc = functionName.equalsIgnoreCase(FunctionSet.COUNT);
                if (isCountFunc && isDistinct) {
                    throw new ParsingException("Aggregation filter does not support COUNT DISTINCT");
                }
                Expr booleanExpr = (Expr) visit(filterExpr.get(), context);
                arguments.add(booleanExpr);
                functionName = functionName + FunctionSet.AGG_STATE_IF_SUFFIX;

                if (isCountFunc && isStar) {
                    callExpr =
                            new FunctionCallExpr(functionName, new FunctionParams(false, arguments, null, isDistinct, null));
                } else if (functionName.startsWith(FunctionSet.ARRAY_AGG) && isDistinct) {
                    functionName = ARRAY_AGG_DISTINCT + FunctionSet.AGG_STATE_IF_SUFFIX;
                    callExpr = new FunctionCallExpr(functionName, new FunctionParams(false, arguments, orderByElements));
                } else {
                    callExpr = new FunctionCallExpr(functionName,
                            isStar ? FunctionParams.createStarParam() :
                                    new FunctionParams(isDistinct, arguments, orderByElements));
                }
            } else {
                callExpr = new FunctionCallExpr(functionName,
                        isStar ? FunctionParams.createStarParam() :
                                new FunctionParams(isDistinct, arguments, orderByElements));
            }
        } else {
            callExpr = new FunctionCallExpr(functionName, arguments);
        }
        if (functionName.equalsIgnoreCase("date_trunc") && node.getArguments().size() == 2
                && wallClockArguments.contains(node.getArguments().get(1))) {
            callExpr = resolveSkippedTruncation(callExpr, node.getArguments().get(1));
        }
        if (node.getWindow().isPresent()) {
            return visitWindow((FunctionCallExpr) callExpr, node.getWindow().get(), context);
        }
        return callExpr;

    }

    private static AnalyticWindow.Type getFrameType(WindowFrame.Type type) {
        switch (type) {
            case RANGE:
                return AnalyticWindow.Type.RANGE;
            case ROWS:
                return AnalyticWindow.Type.ROWS;
        }

        throw new ParsingException("Unsupported window frame type: " + type);
    }

    @Override
    protected ParseNode visitFrameBound(FrameBound node, ParseTreeContext context) {
        switch (node.getType()) {
            case UNBOUNDED_PRECEDING:
                return new AnalyticWindowBoundary(UNBOUNDED_PRECEDING, null);
            case UNBOUNDED_FOLLOWING:
                return new AnalyticWindowBoundary(UNBOUNDED_FOLLOWING, null);
            case CURRENT_ROW:
                return new AnalyticWindowBoundary(CURRENT_ROW, null);
            case PRECEDING:
                return new AnalyticWindowBoundary(PRECEDING, (Expr) visit(node.getValue().get(), context));
            case FOLLOWING:
                return new AnalyticWindowBoundary(FOLLOWING, (Expr) visit(node.getValue().get(), context));
        }

        throw new ParsingException("Unsupported frame bound type: " + node.getType());
    }

    @Override
    protected ParseNode visitWindowFrame(WindowFrame node, ParseTreeContext context) {
        if (node.getEnd().isPresent()) {
            return new AnalyticWindow(
                    getFrameType(node.getType()),
                    (AnalyticWindowBoundary) visit(node.getStart(), context),
                    (AnalyticWindowBoundary) visit(node.getEnd().get(), context));
        } else {
            return new AnalyticWindow(
                    getFrameType(node.getType()),
                    (AnalyticWindowBoundary) visit(node.getStart(), context));
        }
    }

    protected AnalyticExpr visitWindowSpecification(FunctionCallExpr functionCallExpr, WindowSpecification node,
                                                    ParseTreeContext context) {
        functionCallExpr.setIsAnalyticFnCall(true);
        List<OrderByElement> orderByElements = new ArrayList<>();
        if (node.getOrderBy().isPresent()) {
            orderByElements = visit(node.getOrderBy().get(), context, OrderByElement.class);
        }
        List<Expr> partitionExprs = visit(node.getPartitionBy(), context, Expr.class);

        return new AnalyticExpr(functionCallExpr, partitionExprs, orderByElements,
                (AnalyticWindow) processOptional(node.getFrame(), context), null);
    }

    private ParseNode visitWindow(FunctionCallExpr functionCallExpr, Window windowSpec, ParseTreeContext context) {
        if (windowSpec instanceof WindowSpecification) {
            return visitWindowSpecification(functionCallExpr, (WindowSpecification) windowSpec, context);
        } else {
            throw unsupportedException("Trino Parser on StarRocks does not support Window clause now");
        }
    }

    @Override
    protected ParseNode visitSubqueryExpression(SubqueryExpression node, ParseTreeContext context) {
        return new Subquery((QueryStatement) visit(node.getQuery(), context));
    }

    @Override
    protected ParseNode visitIdentifier(Identifier node, ParseTreeContext context) {
        List<String> parts = new ArrayList<>();
        parts.add(node.getValue());
        QualifiedName qualifiedName = QualifiedName.of(parts);
        return new SlotRef(qualifiedName);
    }

    @Override
    protected ParseNode visitDereferenceExpression(DereferenceExpression node, ParseTreeContext context) {
        Expr base = (Expr) visit(node.getBase(), context);

        String fieldName = "";
        if (node.getField().isPresent()) {
            fieldName = node.getField().get().getValue();
        }
        if (base instanceof SlotRef) {
            SlotRef slotRef = (SlotRef) base;
            List<String> parts = new ArrayList<>(slotRef.getQualifiedName().getParts());
            parts.add(fieldName);
            return new SlotRef(QualifiedName.of(parts));
        } else if (base instanceof SubfieldExpr) {
            // Merge multi-level subfield access
            SubfieldExpr subfieldExpr = (SubfieldExpr) base;
            ImmutableList.Builder<String> builder = new ImmutableList.Builder<>();
            for (String tmpFieldName : subfieldExpr.getFieldNames()) {
                builder.add(tmpFieldName);
            }
            builder.add(fieldName);
            return new SubfieldExpr(subfieldExpr.getChild(0), builder.build());
        } else {
            return new SubfieldExpr(base, ImmutableList.of(fieldName));
        }
    }

    @Override
    protected ParseNode visitTryExpression(TryExpression node, ParseTreeContext context) {
        ParseNode expression = visit(node.getInnerExpression(), context);
        if (node.getInnerExpression() instanceof FunctionCall call
                && call.getName().toString().equalsIgnoreCase("url_decode")
                && expression instanceof FunctionCallExpr function
                && function.getChildren().size() == 1) {
            // Preserve decoding failures as NULL without changing the error contract of bare url_decode.
            return new FunctionCallExpr("try_url_decode", function.getParams());
        }
        return expression;
    }

    @Override
    protected ParseNode visitJsonQuery(JsonQuery jsonQuery, ParseTreeContext context) {
        Expr inputExpr = (Expr) visit(jsonQuery.getJsonPathInvocation().getInputExpression(), context);
        String jsonPath = jsonQuery.getJsonPathInvocation().getJsonPath().getValue();
        com.starrocks.sql.ast.expression.StringLiteral jsonPathLiteral =
                new com.starrocks.sql.ast.expression.StringLiteral(jsonPath.substring(jsonPath.indexOf('$')));
        return new FunctionCallExpr("json_query", ImmutableList.of(inputExpr, jsonPathLiteral));
    }

    @Override
    protected ParseNode visitJsonArray(JsonArray jsonArray, ParseTreeContext context) {
        List<Expr> children = visit(jsonArray.getElements(), context, Expr.class);
        return new FunctionCallExpr("json_array", children);
    }

    private static final BigInteger LONG_MAX = new BigInteger("9223372036854775807");

    private static final BigInteger LARGEINT_MAX_ABS =
            new BigInteger("170141183460469231731687303715884105728"); // 2^127

    @Override
    protected ParseNode visitLongLiteral(LongLiteral node, ParseTreeContext context) {
        try {
            BigInteger intLiteral = new BigInteger(String.valueOf(node.getValue()));
            // Note: val is positive, because we do not recognize minus character in 'IntegerLiteral'
            // -2^63 will be recognized as large int(__int128)
            if (intLiteral.compareTo(LONG_MAX) <= 0) {
                return new IntLiteral(intLiteral.longValue());
            } else if (intLiteral.compareTo(LARGEINT_MAX_ABS) <= 0) {
                return new LargeIntLiteral(intLiteral.toString());
            } else {
                throw new ParsingException("Numeric overflow " + intLiteral);
            }
        } catch (NumberFormatException | ParsingException e) {
            throw new ParsingException("Invalid numeric literal: " + node);
        }
    }

    @Override
    protected ParseNode visitDoubleLiteral(DoubleLiteral node, ParseTreeContext context) {
        try {
            if (SqlModeHelper.check(sqlMode, SqlModeHelper.MODE_DOUBLE_LITERAL)) {
                return new FloatLiteral(node.getValue());
            } else if (Double.isInfinite(node.getValue())) {
                throw new ParsingException("Numeric overflow " + node.getValue());
            } else {
                BigDecimal decimal = BigDecimal.valueOf(node.getValue());
                int precision = DecimalLiteral.getRealPrecision(decimal);
                int scale = DecimalLiteral.getRealScale(decimal);
                int integerPartWidth = precision - scale;
                if (integerPartWidth > 38) {
                    return new FloatLiteral(node.getValue());
                }
                return new DecimalLiteral(decimal);
            }

        } catch (ParsingException | NumberFormatException e) {
            throw new ParsingException(e.getMessage());
        }
    }

    @Override
    protected ParseNode visitDecimalLiteral(io.trino.sql.tree.DecimalLiteral node, ParseTreeContext context) {
        try {
            if (SqlModeHelper.check(sqlMode, SqlModeHelper.MODE_DOUBLE_LITERAL)) {
                return new FloatLiteral(node.getValue());
            } else {
                return new DecimalLiteral(node.getValue());
            }
        } catch (ParsingException e) {
            throw new ParsingException(e.getMessage());
        }
    }

    @Override
    protected ParseNode visitGenericLiteral(GenericLiteral node, ParseTreeContext context) {
        if (node.getType().equalsIgnoreCase("date")) {
            try {
                LocalDateTime dateTime = DateUtils.parseStrictDateTime(node.getValue());
                return new DateLiteral(dateTime, DateType.DATE);
            } catch (RuntimeException e) {
                throw new ParsingException(e.getMessage());
            }
        } else if (node.getType().equalsIgnoreCase("json")) {
            return new com.starrocks.sql.ast.expression.StringLiteral(node.getValue());
        } else if (node.getType().equalsIgnoreCase("real")) {
            try {
                return new FloatLiteral(node.getValue());
            } catch (ParsingException e) {
                throw new RuntimeException(e);
            }
        }
        throw new ParsingException("Parse Error : unknown type " + node.getType());
    }

    @Override
    protected ParseNode visitBinaryLiteral(BinaryLiteral node, ParseTreeContext context) {
        return new VarBinaryLiteral(node.getValue());
    }

    @Override
    protected ParseNode visitStringLiteral(StringLiteral node, ParseTreeContext context) {
        return new com.starrocks.sql.ast.expression.StringLiteral(node.getValue());
    }

    @Override
    protected ParseNode visitNullLiteral(io.trino.sql.tree.NullLiteral node, ParseTreeContext context) {
        return new NullLiteral();
    }

    @Override
    protected ParseNode visitBooleanLiteral(BooleanLiteral node, ParseTreeContext context) {
        return new BoolLiteral(node.getValue());
    }

    @Override
    protected ParseNode visitIntervalLiteral(IntervalLiteral node, ParseTreeContext context) {
        // StarRocks intervals have a single unit, so translating DAY TO SECOND as DAY would change the value.
        // A same-unit qualifier such as DAY TO DAY is a plain DAY interval.
        if (node.getEndField().isPresent() && node.getEndField().get() != node.getStartField()) {
            throw unsupportedException(String.format("Trino parser on StarRocks does not support the interval " +
                    "qualifier %s TO %s now", node.getStartField(), node.getEndField().get()));
        }
        // Trino keeps the sign of INTERVAL -'1' DAY apart from its value. Apply it to the value, so that -'1' is
        // -1 day and -'-1' is 1 day.
        String value = node.getValue().trim();
        if (node.getSign() == IntervalLiteral.Sign.NEGATIVE) {
            if (value.startsWith("-")) {
                value = value.substring(1);
            } else {
                value = "-" + (value.startsWith("+") ? value.substring(1) : value);
            }
        }
        return new com.starrocks.sql.ast.expression.IntervalLiteral(
                new com.starrocks.sql.ast.expression.StringLiteral(value),
                new UnitIdentifier(node.getStartField().toString()));
    }

    @Override
    protected ParseNode visitTimestampLiteral(TimestampLiteral node, ParseTreeContext context) {
        try {
            String value = node.getValue();
            ZoneId zoneId = parseTimeZoneFromString(value);
            LocalDateTime dateTime = parseLocalDateTimeFromString(value);
            if (zoneId == null) {
                return new DateLiteral(dateTime, DateType.DATETIME);
            } else {
                // The literal is an instant given as a wall clock in `zoneId`. StarRocks has no
                // TIMESTAMP WITH TIME ZONE, so represent it as the session-time-zone wall clock of
                // that instant, the same way timestamptz columns are read.
                // Resolve the offset here like Trino does: a wall clock skipped by a DST transition is
                // invalid, and an ambiguous one takes the earlier offset. convert_tz then only converts from
                // a fixed offset, which FE folding and BE evaluate the same way.
                List<ZoneOffset> offsets = zoneId.getRules().getValidOffsets(dateTime);
                if (offsets.isEmpty()) {
                    throw new IllegalArgumentException("Invalid TIMESTAMP due to daylight savings transition");
                }
                return new FunctionCallExpr("convert_tz", List.of(
                        new DateLiteral(dateTime, DateType.DATETIME),
                        new com.starrocks.sql.ast.expression.StringLiteral(toConvertTzZone(zoneId, offsets.get(0))),
                        new VariableExpr("time_zone")
                ));
            }
        } catch (IllegalArgumentException | DateTimeException e) {
            throw unsupportedException(PARSER_ERROR_MSG.invalidDateFormat(node.getValue()));
        }
    }

    // BE convert_tz takes `UTC` and `+hh:mm` from -12:59 to +14:59, but not ids such as `Z` or `UT`. Offsets it
    // cannot parse (local mean time before ~1900, e.g. -14:21 or +05:41:16) keep the zone id, which has no DST
    // ambiguity at those dates.
    private static String toConvertTzZone(ZoneId zoneId, ZoneOffset offset) {
        int seconds = offset.getTotalSeconds();
        int hours = Math.abs(seconds) / 3600;
        if (seconds % 60 != 0 || (seconds < 0 && hours > 12) || hours > 14) {
            return zoneId.getId();
        }
        return offset.equals(ZoneOffset.UTC) ? "UTC" : offset.getId();
    }

    @Override
    protected ParseNode visitAtTimeZone(AtTimeZone node, ParseTreeContext context) {
        if (isWithTimezone(node.getValue())) {
            return convertWithTimezone(node, (FunctionCall) node.getValue(), node.getTimeZone(), context);
        }
        Expr dt = (Expr) visit(node.getValue(), context);
        Expr tz = (Expr) visit(node.getTimeZone(), context);
        return new FunctionCallExpr("convert_tz", List.of(dt, new VariableExpr("time_zone"), tz));
    }

    /*
     * StarRocks has no TIMESTAMP WITH TIME ZONE, so with_timezone is supported only where the result is exact without
     * one: when a consumer reads the zoned value only as a wall-clock time (a CAST to TIMESTAMP or DATE, date(), field
     * functions, EXTRACT, date_format or format_datetime without a zone pattern, or date_trunc directly under one of
     * these). Then with_timezone(ts, z1) AT TIME ZONE z2 and at_timezone(with_timezone(ts, z1), z2) are
     * convert_tz(ts, z1, z2), and with_timezone(ts, z1) itself is ts.
     *
     * Both are exact only when attaching z1 is: z1 has a fixed offset, or ts is a TIMESTAMP literal that z1 neither
     * skips nor repeats, so its offset is resolved here. Trino and convert_tz resolve a skipped or repeated time in z1
     * differently, which is why a column with a DST zone is rejected. Converting the instant to z2 is exact in any
     * zone. Zones must be literals spelled as the BE resolves them: UTC, +HH:MM or a region ID. Every other use is
     * rejected with an UnsupportedException, which skips the StarRocks-dialect fallback.
     */
    private Expr convertWithTimezone(Expression node, FunctionCall withTimezone, Expression toZone,
                                     ParseTreeContext context) {
        Expression timestamp = withTimezone.getArguments().get(0);
        Optional<ZoneId> fromZone = backendZone(withTimezone.getArguments().get(1));
        Optional<ZoneId> to = toZone == null ? fromZone : backendZone(toZone);
        Optional<String> from = fromZone.flatMap(zone -> attachedOffset(timestamp, zone));
        if (hasFormatUnlikeTrino || hasMillisecondParse || !isPlainSource(timestamp)
                || !wallClockArguments.contains(node) || from.isEmpty() || to.isEmpty()) {
            throw unsupportedWithTimezone(node);
        }
        // Trino promotes a DATE argument to TIMESTAMP. A format rounds the instant to milliseconds, which is rounding ts
        // in the fixed offset attached to it, before the value is read in its zone
        boolean formatted = formattedArguments.contains(node);
        Expr value = roundHalfUp(new CastExpr(new TypeDef(DATETIME), (Expr) visit(timestamp, context)),
                formatted ? 3 : 6);
        if (toZone == null && (fromZone.get().getRules().isFixedOffset() || !formatted)) {
            return value;
        }
        // The rounding can cross a DST transition of the zone the value is read in
        return new FunctionCallExpr("convert_tz", List.of(value,
                new com.starrocks.sql.ast.expression.StringLiteral(from.get()),
                new com.starrocks.sql.ast.expression.StringLiteral(to.get().getId())));
    }

    // A column, a plain TIMESTAMP or DATE literal, or a cast of one or of a plain string. Trino's with_timezone takes
    // only a TIMESTAMP without a zone, which StarRocks has no type to check, and a function that computes the
    // timestamp may differ between the dialects on its own (e.g. from_unixtime of a negative epoch is NULL in
    // StarRocks), so any other source is rejected. A column isn't traced back through a derived table or a CTE: it
    // carries whatever its expression gives in the Trino dialect, as it does for every other consumer
    private static boolean isPlainSource(Expression expression) {
        if (expression instanceof Cast) {
            Expression operand = ((Cast) expression).getExpression();
            if (isTimestampText(operand)) {
                return isPlainTimestamp(timestampText(operand), 6);
            }
            // A column may hold text, whose digits past microseconds Trino rounds and StarRocks drops. Below
            // microseconds rounding the dropped digits gives the same result, so only those casts take a column
            return isPlainSource(operand) && (!isColumn(operand) || castsBelowMicroseconds((Cast) expression));
        }
        if (isTimestampText(expression)) {
            return !(expression instanceof StringLiteral) && isPlainTimestamp(timestampText(expression), 6);
        }
        return isColumn(expression);
    }

    private static boolean isColumn(Expression expression) {
        return expression instanceof Identifier || expression instanceof DereferenceExpression;
    }

    // A cast to DATE, TIMESTAMP or TIMESTAMP(0) to TIMESTAMP(5)
    private static boolean castsBelowMicroseconds(Cast cast) {
        if (!(cast.getType() instanceof DateTimeDataType)) {
            return isWallClockType(cast.getType());
        }
        Optional<DataTypeParameter> precision = ((DateTimeDataType) cast.getType()).getPrecision();
        return precision.isEmpty() || (precision.get() instanceof NumericParameter
                && Integer.parseInt(((NumericParameter) precision.get()).getValue()) < 6);
    }

    private static RuntimeException unsupportedWithTimezone(Expression node) {
        return unsupportedException(String.format("Trino parser on StarRocks does not support %s here: "
                + "with_timezone is supported only as a plain call read as a wall-clock time (CAST to TIMESTAMP or "
                + "DATE, date and field functions, EXTRACT, date_format or format_datetime without a zone pattern, or "
                + "date_trunc under one of these), with literal zones (UTC, +HH:MM or a region ID), and with a "
                + "fixed-offset zone or a TIMESTAMP literal that isn't in a DST transition of that zone", node));
    }

    // The zone to attach to timestamp as convert_tz takes it, if attaching it is exact: a fixed offset, or the single
    // offset of a TIMESTAMP literal in zone
    private static Optional<String> attachedOffset(Expression timestamp, ZoneId zone) {
        if (!(timestamp instanceof TimestampLiteral)) {
            return zone.getRules().isFixedOffset() ? Optional.of(zone.getId()) : Optional.empty();
        }
        String value = ((TimestampLiteral) timestamp).getValue();
        String formattedValue = value.length() <= 10 ? value + " 00:00:00" : value;
        try {
            // with_timezone takes a timestamp without a zone
            if (TimeUtils.parseTimeZoneFromString(formattedValue) != null) {
                return Optional.empty();
            }
            LocalDateTime dateTime = DateUtils.parseStrictDateTime(TimeUtils.parseDateTimeFromString(formattedValue));
            List<ZoneOffset> offsets = zone.getRules().getValidOffsets(dateTime);
            if (offsets.size() != 1 || !isBackendOffset(offsets.get(0))) {
                return Optional.empty();
            }
            return Optional.of(offsets.get(0).equals(ZoneOffset.UTC) ? "UTC" : offsets.get(0).getId());
        } catch (ParsingException | DateTimeException e) {
            return Optional.empty();
        }
    }

    // A literal zone in a spelling that Trino and the BE resolve to the same zone: UTC, +HH:MM within the offsets the
    // BE takes, or a region ID as written. The returned ID is how the BE takes it
    private static Optional<ZoneId> backendZone(Expression zone) {
        if (!(zone instanceof StringLiteral)) {
            return Optional.empty();
        }
        String id = ((StringLiteral) zone).getValue();
        try {
            if (id.equals("UTC")) {
                return Optional.of(ZoneId.of(id));
            }
            if (id.matches("[+-]\\d{2}:\\d{2}")) {
                ZoneOffset offset = ZoneOffset.of(id);
                if (!isBackendOffset(offset)) {
                    return Optional.empty();
                }
                return Optional.of(offset.getTotalSeconds() == 0 ? ZoneId.of("UTC") : offset);
            }
            if (id.contains("/") && ZoneId.getAvailableZoneIds().contains(id)) {
                return Optional.of(ZoneId.of(id));
            }
        } catch (DateTimeException e) {
            return Optional.empty();
        }
        return Optional.empty();
    }

    // convert_tz in the BE takes offsets in whole minutes from -12:59 to +14:59, and Trino up to +14:00
    private static boolean isBackendOffset(ZoneOffset offset) {
        int seconds = offset.getTotalSeconds();
        return seconds % 60 == 0 && seconds >= -(12 * 3600 + 59 * 60) && seconds <= 14 * 3600;
    }

    // with_timezone(ts, zone) as a plain call; Trino rejects a window, FILTER, DISTINCT or ORDER BY on it
    private static boolean isWithTimezone(Expression expression) {
        return expression instanceof FunctionCall && isPlainCall((FunctionCall) expression, WITH_TIMEZONE);
    }

    // at_timezone(with_timezone(ts, from), to) as a plain call
    private static boolean isAtTimezoneOfWithTimezone(FunctionCall call) {
        return isPlainCall(call, AT_TIMEZONE) && isWithTimezone(call.getArguments().get(0));
    }

    private static boolean isPlainCall(FunctionCall call, String name) {
        return call.getName().toString().equalsIgnoreCase(name) && call.getArguments().size() == 2
                && call.getWindow().isEmpty() && call.getFilter().isEmpty() && !call.isDistinct()
                && call.getOrderBy().isEmpty();
    }

    // Marks the arguments of node that it reads only as a wall-clock time. date_trunc keeps the zone in Trino, so it
    // passes its consumer's reading on only to a with_timezone value it truncates directly
    private void addWallClockArguments(FunctionCall node) {
        String name = node.getName().toString().toLowerCase();
        List<Expression> arguments = node.getArguments();
        if (WALL_CLOCK_FUNCTIONS.contains(name) && arguments.size() == 1) {
            wallClockArguments.add(arguments.get(0));
        } else if ((name.equals("date_format") || name.equals("format_datetime")) && !isFormatCallUnlikeTrino(node)) {
            wallClockArguments.add(arguments.get(0));
            formattedArguments.add(arguments.get(0));
        } else if (name.equals("date_trunc") && arguments.size() == 2 && wallClockArguments.contains(node)
                && isTruncationExact(arguments.get(0), arguments.get(1))) {
            wallClockArguments.add(arguments.get(1));
        }
    }

    private static boolean containsCall(Node node, Set<String> names) {
        if (node instanceof FunctionCall && names.contains(((FunctionCall) node).getName().toString().toLowerCase())) {
            return true;
        }
        return node.getChildren().stream().anyMatch(child -> containsCall(child, names));
    }

    private static boolean containsFormatCallUnlikeTrino(Node node) {
        if (node instanceof FunctionCall && isFormatCallUnlikeTrino((FunctionCall) node)) {
            return true;
        }
        return node.getChildren().stream().anyMatch(AstBuilder::containsFormatCallUnlikeTrino);
    }

    // A date_format or format_datetime call whose format isn't a literal, or may not print what Trino prints
    private static boolean isFormatCallUnlikeTrino(FunctionCall node) {
        String name = node.getName().toString().toLowerCase();
        if (!name.equals("date_format") && !name.equals("format_datetime")) {
            return false;
        }
        List<Expression> arguments = node.getArguments();
        return arguments.size() != 2 || !(arguments.get(1) instanceof StringLiteral)
                || isFormatUnlikeTrino(name, ((StringLiteral) arguments.get(1)).getValue());
    }

    // Whether a date_format (MySQL-style) or format_datetime (Joda) format may not print what Trino prints. Only the
    // directives and Joda fields that Trino and the BE format alike are supported, and the BE formatters return NULL
    // when a field would reach the 127th byte of their output, so a format must fit in 126 bytes at its longest
    private static boolean isFormatUnlikeTrino(String function, String format) {
        OptionalInt length = function.equals("date_format") ? mysqlFormatMaxBytes(format) : jodaFormatMaxBytes(format);
        return length.isEmpty() || length.getAsInt() > 126;
    }

    // The longest output of each MySQL-style directive that Trino's date_format and the BE format alike
    private static final Map<Character, Integer> MYSQL_DIRECTIVE_BYTES = ImmutableMap.<Character, Integer>builder()
            .put('Y', 4).put('y', 2).put('m', 2).put('c', 2).put('M', 9).put('b', 3).put('d', 2).put('e', 2)
            .put('j', 3).put('W', 9).put('a', 3).put('H', 2).put('k', 2).put('h', 2).put('I', 2).put('l', 2)
            .put('i', 2).put('s', 2).put('S', 2).put('f', 6).put('p', 2).put('r', 11).put('T', 8).put('%', 1)
            .build();

    // Without a supported directive, StarRocks may read the format as a Java-style mask (e.g. yyyy-MM-dd), which
    // Trino prints as written; an unpaired trailing % is dropped by Trino and printed by the BE
    private static OptionalInt mysqlFormatMaxBytes(String format) {
        int bytes = 0;
        boolean directive = false;
        for (int i = 0; i < format.length(); i++) {
            char c = format.charAt(i);
            if (c != '%') {
                bytes += utf8Bytes(c);
                continue;
            }
            Integer width = i + 1 < format.length() ? MYSQL_DIRECTIVE_BYTES.get(format.charAt(i + 1)) : null;
            if (width == null) {
                return OptionalInt.empty();
            }
            bytes += width;
            directive = true;
            i++;
        }
        return directive && !format.startsWith("yyyy") ? OptionalInt.of(bytes) : OptionalInt.empty();
    }

    // UTF-8 bytes of a UTF-16 char; each half of a surrogate pair counts two of the pair's four bytes
    private static int utf8Bytes(char c) {
        return c < 0x80 ? 1 : (c < 0x800 || Character.isSurrogate(c) ? 2 : 3);
    }

    // Joda fields that the BE formats as Joda does, outside quotes: y, M, d, H, h, m, s, a, E and up to six S. The BE
    // drops an escaped quote ('') that Joda prints
    private static OptionalInt jodaFormatMaxBytes(String format) {
        if (format.contains("''")) {
            return OptionalInt.empty();
        }
        int bytes = 0;
        boolean quoted = false;
        for (int i = 0; i < format.length(); i++) {
            char c = format.charAt(i);
            if (c == '\'') {
                quoted = !quoted;
                continue;
            }
            if (quoted || !Character.isLetter(c)) {
                bytes += utf8Bytes(c);
                continue;
            }
            int run = 1;
            while (i + 1 < format.length() && format.charAt(i + 1) == c) {
                run++;
                i++;
            }
            int width;
            switch (c) {
                case 'y':
                    width = run == 2 ? 2 : Math.max(run, 4);
                    break;
                case 'M':
                    width = run >= 4 ? 9 : (run == 3 ? 3 : Math.max(run, 2));
                    break;
                case 'E':
                    width = run >= 4 ? 9 : 3;
                    break;
                case 'a':
                    width = 2;
                    break;
                case 'd':
                case 'H':
                case 'h':
                case 'm':
                case 's':
                    width = Math.max(run, 2);
                    break;
                case 'S':
                    if (run > 6) {
                        return OptionalInt.empty();
                    }
                    width = run;
                    break;
                default:
                    return OptionalInt.empty();
            }
            bytes += width;
        }
        return OptionalInt.of(bytes);
    }

    // The zone whose wall-clock time a with_timezone value is: z2 of a conversion, or z1
    private static Optional<ZoneId> resultZone(Expression expression) {
        if (expression instanceof AtTimeZone && isWithTimezone(((AtTimeZone) expression).getValue())) {
            return backendZone(((AtTimeZone) expression).getTimeZone());
        }
        if (isWithTimezone(expression)
                || (expression instanceof FunctionCall && isAtTimezoneOfWithTimezone((FunctionCall) expression))) {
            return backendZone(((FunctionCall) expression).getArguments().get(1));
        }
        return Optional.empty();
    }

    // Whether truncating a with_timezone value to its wall-clock unit matches Trino. Below a day, Trino truncates in
    // the value's offset, which differs from the round trip below when the truncation lands in a gap of a zone whose
    // DST shift isn't a whole hour (e.g. Australia/Lord_Howe), so those units need a fixed-offset zone
    private static boolean isTruncationExact(Expression unit, Expression value) {
        Optional<ZoneId> zone = resultZone(value);
        if (zone.isEmpty() || !(unit instanceof StringLiteral)) {
            return false;
        }
        return zone.get().getRules().isFixedOffset() || Set.of("day", "week", "month", "quarter", "year")
                .contains(((StringLiteral) unit).getValue().toLowerCase());
    }

    // date_trunc of a with_timezone value truncates its wall-clock time, which can land on a time its zone skips (e.g.
    // midnight on a DST change at 00:00). Trino moves such a result to the end of the gap; a round trip through the
    // zone does the same in FE folding and the BE, and leaves every other time as it is
    private Expr resolveSkippedTruncation(Expr truncated, Expression argument) {
        ZoneId zoneId = resultZone(argument).orElseThrow();
        if (zoneId.getRules().isFixedOffset()) {
            return truncated;
        }
        Expr name = new com.starrocks.sql.ast.expression.StringLiteral(zoneId.getId());
        Expr utc = new com.starrocks.sql.ast.expression.StringLiteral("UTC");
        return new FunctionCallExpr("convert_tz", List.of(
                new FunctionCallExpr("convert_tz", List.of(truncated, name, utc)), utc, name));
    }

    // TIMESTAMP without a time zone, or DATE: a cast to these keeps the wall-clock time and drops the zone
    private static boolean isWallClockType(DataType dataType) {
        if (dataType instanceof DateTimeDataType) {
            DateTimeDataType dateTimeType = (DateTimeDataType) dataType;
            return dateTimeType.getType() == DateTimeDataType.Type.TIMESTAMP && !dateTimeType.isWithTimeZone();
        }
        return dataType instanceof GenericDataType
                && ((GenericDataType) dataType).getName().getValue().equalsIgnoreCase("date");
    }

    @Override
    protected ParseNode visitCoalesceExpression(CoalesceExpression node, ParseTreeContext context) {
        List<Expr> children = visit(node, context, Expr.class);
        return new FunctionCallExpr("coalesce", new FunctionParams(false, children));
    }

    @Override
    protected ParseNode visitExtract(Extract node, ParseTreeContext context) {
        if (!node.getField().name().startsWith("TIMEZONE")) {
            wallClockArguments.add(node.getExpression());
        }
        String fieldString = node.getField().toString().toLowerCase();
        Expr expr = Trino2SRFunctionCallTransformer.convert(fieldString,
                Lists.newArrayList((Expr) visit(node.getExpression(), context)));
        return Objects.requireNonNullElseGet(expr, () -> new FunctionCallExpr(fieldString,
                new FunctionParams(Lists.newArrayList((Expr) visit(node.getExpression(), context)))));
    }

    @Override
    protected ParseNode visitArithmeticUnary(ArithmeticUnaryExpression node, ParseTreeContext context) {
        Expr child = (Expr) visit(node.getValue(), context);
        if (node.getSign() == ArithmeticUnaryExpression.Sign.MINUS) {
            return new ArithmeticExpr(ArithmeticExpr.Operator.MULTIPLY, new IntLiteral(-1), child);
        } else {
            return child;
        }
    }

    @Override
    protected ParseNode visitArithmeticBinary(ArithmeticBinaryExpression node, ParseTreeContext context) {
        Expr left = (Expr) visit(node.getLeft(), context);
        Expr right = (Expr) visit(node.getRight(), context);
        ArithmeticExpr.Operator operator = BINARY_OPERATOR_MAP.get(node.getOperator());

        if (left instanceof com.starrocks.sql.ast.expression.IntervalLiteral) {
            com.starrocks.sql.ast.expression.IntervalLiteral interval = (com.starrocks.sql.ast.expression.IntervalLiteral) left;
            if (operator.isMultiplyOrDivide()) {
                Expr value = interval.getValue();
                ArithmeticExpr arithmetic = new ArithmeticExpr(operator, value, right);
                return new com.starrocks.sql.ast.expression.IntervalLiteral(arithmetic, interval.getUnitIdentifier());
            }
            return alignWithInputDatetimeType(new TimestampArithmeticExpr(operator, right,
                    ((com.starrocks.sql.ast.expression.IntervalLiteral) left).getValue(),
                    ((com.starrocks.sql.ast.expression.IntervalLiteral) left).getUnitIdentifier().getDescription(),
                    true));
        }

        if (right instanceof com.starrocks.sql.ast.expression.IntervalLiteral) {
            com.starrocks.sql.ast.expression.IntervalLiteral interval = (com.starrocks.sql.ast.expression.IntervalLiteral) right;
            if (operator.isMultiplyOrDivide()) {
                if (operator == ArithmeticExpr.Operator.DIVIDE) {
                    throw new ParsingException("Do not support expr divide IntervalLiteral syntax");
                }
                Expr value = interval.getValue();
                ArithmeticExpr arithmetic = new ArithmeticExpr(operator, left, value);
                return new com.starrocks.sql.ast.expression.IntervalLiteral(arithmetic, interval.getUnitIdentifier());
            }
            return alignWithInputDatetimeType(new TimestampArithmeticExpr(operator, left,
                    ((com.starrocks.sql.ast.expression.IntervalLiteral) right).getValue(),
                    ((com.starrocks.sql.ast.expression.IntervalLiteral) right).getUnitIdentifier().getDescription(),
                    false));
        }

        return new ArithmeticExpr(operator, left, right);
    }

    @Override
    protected ParseNode visitComparisonExpression(ComparisonExpression node, ParseTreeContext context) {
        BinaryType binaryOp = COMPARISON_OPERATOR_MAP.get(node.getOperator());
        if (binaryOp == null) {
            throw unsupportedException(String.format("Trino parser on StarRocks does not support the comparison type %s",
                    node.getOperator()));
        }
        if (node.getOperator() == ComparisonExpression.Operator.IS_DISTINCT_FROM) {
            return new CompoundPredicate(CompoundPredicate.Operator.NOT, new BinaryPredicate(binaryOp,
                    (Expr) visit(node.getLeft(), context), (Expr) visit(node.getRight(), context)), null);
        }
        return new BinaryPredicate(binaryOp, (Expr) visit(node.getLeft(), context), (Expr) visit(node.getRight(),
                context));
    }

    @Override
    protected ParseNode visitNotExpression(NotExpression node, ParseTreeContext context) {
        List<Expr> children = visit(node, context, Expr.class);
        Preconditions.checkState(children.size() == 1);
        return new CompoundPredicate(CompoundPredicate.Operator.NOT, children.get(0), null);
    }

    @Override
    protected ParseNode visitBetweenPredicate(BetweenPredicate node, ParseTreeContext context) {
        return new com.starrocks.sql.ast.expression.BetweenPredicate(
                (Expr) visit(node.getValue(), context),
                (Expr) visit(node.getMin(), context),
                (Expr) visit(node.getMax(), context),
                false);
    }

    @Override
    protected ParseNode visitLikePredicate(LikePredicate node, ParseTreeContext context) {
        return new com.starrocks.sql.ast.expression.LikePredicate(
                com.starrocks.sql.ast.expression.LikePredicate.Operator.LIKE,
                (Expr) visit(node.getValue(), context),
                (Expr) visit(node.getPattern(), context), NodePosition.ZERO, node.getEscape().isPresent());
    }

    @Override
    protected ParseNode visitInPredicate(InPredicate node, ParseTreeContext context) {
        if (node.getValueList() instanceof InListExpression) {
            return new com.starrocks.sql.ast.expression.InPredicate(
                    (Expr) visit(node.getValue(), context),
                    visit(node.getValueList(), context, Expr.class), false);
        } else {
            // SubqueryExpression
            return new com.starrocks.sql.ast.expression.InPredicate(
                    (Expr) visit(node.getValue(), context),
                    (Expr) visit(node.getValueList(), context), false);
        }
    }

    @Override
    protected ParseNode visitIsNullPredicate(IsNullPredicate node, ParseTreeContext context) {
        Expr value = (Expr) visit(node.getValue(), context);
        return new com.starrocks.sql.ast.expression.IsNullPredicate(value, false);
    }

    @Override
    protected ParseNode visitIsNotNullPredicate(IsNotNullPredicate node, ParseTreeContext context) {
        Expr value = (Expr) visit(node.getValue(), context);
        return new com.starrocks.sql.ast.expression.IsNullPredicate(value, true);
    }

    @Override
    protected ParseNode visitExists(ExistsPredicate node, ParseTreeContext context) {
        return new com.starrocks.sql.ast.expression.ExistsPredicate((Subquery) visit(node.getSubquery(), context), false);
    }

    @Override
    protected ParseNode visitLogicalExpression(LogicalExpression node, ParseTreeContext context) {
        CompoundPredicate compoundPredicate = null;
        List<Expr> children = visit(node, context, Expr.class);
        Preconditions.checkState(children.size() >= 2);

        Iterator<Expr> iterator = children.iterator();
        Expr left = iterator.next();
        Expr right = iterator.next();
        if (node.getOperator().equals(LogicalExpression.Operator.AND)) {
            compoundPredicate = new CompoundPredicate(CompoundPredicate.Operator.AND, left, right);
            while (iterator.hasNext()) {
                compoundPredicate = new CompoundPredicate(CompoundPredicate.Operator.AND, compoundPredicate,
                        iterator.next());
            }
        } else {
            compoundPredicate = new CompoundPredicate(CompoundPredicate.Operator.OR, left, right);
            while (iterator.hasNext()) {
                compoundPredicate = new CompoundPredicate(CompoundPredicate.Operator.OR, compoundPredicate,
                        iterator.next());
            }
        }

        return compoundPredicate;
    }

    @Override
    protected ParseNode visitCurrentUser(CurrentUser node, ParseTreeContext context) {
        return new InformationFunction(FunctionSet.CURRENT_USER.toUpperCase());
    }

    @Override
    protected ParseNode visitCurrentTime(CurrentTime node, ParseTreeContext context) {
        return new FunctionCallExpr(node.getFunction().getName(), new ArrayList<>());
    }

    @Override
    protected ParseNode visitCurrentCatalog(CurrentCatalog node, ParseTreeContext context) {
        return new InformationFunction(FunctionSet.CATALOG.toUpperCase());
    }

    @Override
    protected ParseNode visitCurrentSchema(CurrentSchema node, ParseTreeContext context) {
        return new InformationFunction(FunctionSet.SCHEMA.toUpperCase());
    }

    @Override
    protected ParseNode visitSearchedCaseExpression(SearchedCaseExpression node, ParseTreeContext context) {
        return new CaseExpr(null, visit(node.getWhenClauses(), context, CaseWhenClause.class),
                (Expr) processOptional(node.getDefaultValue(), context));
    }

    @Override
    protected ParseNode visitSimpleCaseExpression(SimpleCaseExpression node, ParseTreeContext context) {
        return new CaseExpr((Expr) visit(node.getOperand(), context),
                visit(node.getWhenClauses(), context, CaseWhenClause.class),
                (Expr) processOptional(node.getDefaultValue(), context));
    }

    @Override
    protected ParseNode visitNullIfExpression(NullIfExpression node, ParseTreeContext context) {
        List<Expr> arguments = visit(ImmutableList.of(node.getFirst(), node.getSecond()), context, Expr.class);
        return new FunctionCallExpr("nullif", arguments);
    }

    @Override
    protected ParseNode visitIfExpression(IfExpression node, ParseTreeContext context) {
        List<Node> children = Lists.newArrayList();
        children.add(node.getCondition());
        children.add(node.getTrueValue());
        if (node.getFalseValue().isPresent()) {
            children.add(node.getFalseValue().get());
        } else {
            children.add(new io.trino.sql.tree.NullLiteral());
        }
        List<Expr> arguments = visit(children, context, Expr.class);
        return new FunctionCallExpr("if", arguments);
    }

    @Override
    protected ParseNode visitLambdaExpression(LambdaExpression node, ParseTreeContext context) {
        List<String> names = Lists.newArrayList();
        for (LambdaArgumentDeclaration argumentDeclaration : node.getArguments()) {
            names.add(argumentDeclaration.getName().getValue());
        }

        List<Expr> arguments = Lists.newArrayList();
        Expr expr = null;
        if (node.getBody() != null) {
            expr = (Expr) visit(node.getBody(), context);
        }
        // put lambda body to the first argument
        arguments.add(expr);
        for (String name : names) {
            arguments.add(new LambdaArgument(name));
        }
        return new LambdaFunctionExpr(arguments);
    }

    @Override
    protected ParseNode visitTrim(Trim node, ParseTreeContext context) {
        Expr trimSource = (Expr) visit(node.getTrimSource(), context);
        Expr trimCharacter = (Expr) processOptional(node.getTrimCharacter(), context);
        List<Expr> arguments = Lists.newArrayList();
        arguments.add(trimSource);
        if (trimCharacter != null) {
            arguments.add(trimCharacter);
        }
        return new FunctionCallExpr(node.getSpecification().getFunctionName(), arguments);
    }

    @Override
    protected ParseNode visitWhenClause(WhenClause node, ParseTreeContext context) {
        return new CaseWhenClause((Expr) visit(node.getOperand(), context), (Expr) visit(node.getResult(), context));
    }

    @Override
    protected ParseNode visitCast(Cast node, ParseTreeContext context) {
        if (isWallClockType(node.getType())) {
            wallClockArguments.add(node.getExpression());
        }
        Expr cast = new CastExpr(new TypeDef(getType(node.getType())), (Expr) visit(node.getExpression(), context));
        // A cast to TIMESTAMP(p) rounds the wall-clock time in the value's zone, even onto a time the zone skips.
        // A cast of a TIMESTAMP cast to TIME or TIMESTAMP WITH TIME ZONE would need other rounding, so it is rejected
        if (isWithTimezoneTimestamp(node.getExpression()) && node.getType() instanceof DateTimeDataType) {
            if (!isWallClockType(node.getType())) {
                throw unsupportedWithTimezone(node);
            }
            // Trino rounds the value again where a later cast or format reads it. That is only tracked within an
            // expression, so a value with fractional seconds must be read here or returned by the statement, not
            // passed through a derived table, a CTE or another function
            int precision = castPrecision((DateTimeDataType) node.getType(), node);
            if (precision > 0 && !wallClockArguments.contains(node) && !valueArguments.contains(node)) {
                throw unsupportedWithTimezone(node);
            }
            return roundHalfUp(cast, precision);
        }
        // Trino rounds every cast to TIMESTAMP(p), where a DATETIME cast keeps the digits. A literal that already fits
        // is left as it is, so that it stays a constant for partition pruning
        if (hasWithTimezone && node.getType() instanceof DateTimeDataType && isWallClockType(node.getType())) {
            int precision = castPrecision((DateTimeDataType) node.getType(), node);
            // Trino rounds a literal's digits past microseconds, which StarRocks drops, and the dialects may read a
            // literal in another form differently, so those are rejected
            if (isTimestampText(node.getExpression()) && !isPlainTimestamp(timestampText(node.getExpression()), 6)) {
                throw unsupportedWithTimezone(node);
            }
            // Other operands may be text with digits past microseconds too. Below microseconds rounding the dropped
            // digits gives the same result, so a cast to TIMESTAMP(6) or above takes only a literal or NULL
            if (precision >= 6 && !isTimestampText(node.getExpression())
                    && !(node.getExpression() instanceof io.trino.sql.tree.NullLiteral)) {
                throw unsupportedWithTimezone(node);
            }
            return fitsPrecision(node.getExpression(), precision) ? cast : roundHalfUp(cast, precision);
        }
        return cast;
    }

    // A NULL, a DATE literal, or a TIMESTAMP or string literal in the plain form with at most `precision` fractional
    // digits. Any other literal is rounded, which is exact wherever Trino takes it
    private static boolean fitsPrecision(Expression expression, int precision) {
        if (expression instanceof io.trino.sql.tree.NullLiteral) {
            return true;
        }
        return isTimestampText(expression) && isPlainTimestamp(timestampText(expression), precision);
    }

    // A TIMESTAMP, DATE or string literal
    private static boolean isTimestampText(Expression expression) {
        return expression instanceof TimestampLiteral || expression instanceof StringLiteral
                || (expression instanceof GenericLiteral
                && ((GenericLiteral) expression).getType().equalsIgnoreCase("date"));
    }

    private static String timestampText(Expression expression) {
        if (expression instanceof TimestampLiteral) {
            return ((TimestampLiteral) expression).getValue();
        }
        return expression instanceof StringLiteral ? ((StringLiteral) expression).getValue()
                : ((GenericLiteral) expression).getValue();
    }

    // Whether text is a date or timestamp in the plain form with at most maxDigits fractional digits, from year 1
    // on, where time_slice and date_trunc round it
    private static boolean isPlainTimestamp(String text, int maxDigits) {
        Matcher timestamp = PLAIN_TIMESTAMP.matcher(text);
        return timestamp.matches() && Integer.parseInt(timestamp.group(1)) > 0
                && (timestamp.group(2) == null || timestamp.group(2).length() <= maxDigits);
    }

    // A with_timezone value, or a cast of one to TIMESTAMP(p), which Trino rounds again in a cast to a lower precision
    // and in a format
    private static boolean isWithTimezoneTimestamp(Expression expression) {
        if (expression instanceof Cast && ((Cast) expression).getType() instanceof DateTimeDataType
                && isWallClockType(((Cast) expression).getType())) {
            return isWithTimezoneTimestamp(((Cast) expression).getExpression());
        }
        return resultZone(expression).isPresent();
    }

    // A cast to TIMESTAMP(p) keeps p fractional digits, and TIMESTAMP is TIMESTAMP(3). Only the precisions that
    // roundHalfUp handles, and those that keep every DATETIME digit, are supported
    private int castPrecision(DateTimeDataType type, Cast node) {
        int precision = 3;
        if (type.getPrecision().isPresent() && type.getPrecision().get() instanceof NumericParameter) {
            precision = Integer.parseInt(((NumericParameter) type.getPrecision().get()).getValue());
        } else if (type.getPrecision().isPresent()) {
            precision = -1;
        }
        if (precision != 0 && precision != 3 && precision < 6) {
            throw unsupportedException(String.format("Trino parser on StarRocks does not support %s: with_timezone "
                    + "is supported only in a CAST to TIMESTAMP, TIMESTAMP(0), TIMESTAMP(3) or TIMESTAMP(6) and above",
                    node));
        }
        return precision;
    }

    // Trino rounds half up to `precision` fractional digits when casting a zoned value to TIMESTAMP(precision), and
    // to milliseconds when formatting it; a DATETIME keeps microseconds. time_slice, unlike date_trunc, takes
    // milliseconds in the FE analyzer
    private static Expr roundHalfUp(Expr value, int precision) {
        if (precision >= 6) {
            return value;
        }
        Expr shifted = new FunctionCallExpr(FunctionSet.MICROSECONDS_ADD,
                List.of(value, new IntLiteral(precision == 0 ? 500_000 : 500, IntegerType.INT)));
        if (precision == 0) {
            return new FunctionCallExpr("date_trunc",
                    List.of(new com.starrocks.sql.ast.expression.StringLiteral("second"), shifted));
        }
        // The BE takes the interval of time_slice only as an INT
        return new FunctionCallExpr(FunctionSet.TIME_SLICE, List.of(shifted, new IntLiteral(1, IntegerType.INT),
                new com.starrocks.sql.ast.expression.StringLiteral("millisecond"),
                new com.starrocks.sql.ast.expression.StringLiteral("floor")));
    }

    @Override
    protected ParseNode visitInsert(Insert node, ParseTreeContext context) {
        List<String> parts = node.getTarget().getParts();
        String tableName = parts.get(parts.size() - 1);
        List<String> columnAliases = node.getColumns().isPresent() ? node.getColumns().get().stream().
                map(Identifier::getValue).collect(Collectors.toList()) : null;
        QualifiedName qualifiedName = convertQualifiedName(node.getTarget());
        TableRef tableRef = new TableRef(qualifiedName, null, NodePosition.ZERO);
        return new InsertStmt(tableRef, null,
                tableName.concat(UUID.randomUUID().toString()), columnAliases,
                (QueryStatement) visit(node.getQuery(), context), false, new HashMap<>(0), NodePosition.ZERO);
    }

    @Override
    protected ParseNode visitProperty(Property node, ParseTreeContext context) {
        String key = node.getName().getValue();
        if (node.isSetToDefault()) {
            // StarRocks' property map has no representation for "unset/use default"
            // distinct from the empty string. Reject explicitly so callers don't get
            // silently coerced to "" and bypass connector defaults.
            throw trinoParserUnsupportedException(String.format(
                    "SET DEFAULT is not supported for property [%s]; omit the property to use the default",
                    key));
        }
        Expression valueExpr = node.getNonDefaultValue();
        String value;
        if (valueExpr instanceof StringLiteral) {
            value = ((StringLiteral) valueExpr).getValue();
        } else if (valueExpr instanceof Identifier) {
            value = ((Identifier) valueExpr).getValue();
        } else if (valueExpr instanceof LongLiteral) {
            value = Long.toString(((LongLiteral) valueExpr).getValue());
        } else if (valueExpr instanceof BooleanLiteral) {
            value = Boolean.toString(((BooleanLiteral) valueExpr).getValue());
        } else if (valueExpr instanceof DoubleLiteral) {
            value = Double.toString(((DoubleLiteral) valueExpr).getValue());
        } else {
            throw trinoParserUnsupportedException(String.format(
                    "Unsupported property value expression [%s] for property [%s]", valueExpr, key));
        }
        return new com.starrocks.sql.ast.Property(key, value);
    }

    @Override
    protected ParseNode visitCreateTableAsSelect(CreateTableAsSelect node, ParseTreeContext context) {
        Map<String, String> properties = new HashMap<>();
        if (node.getProperties() != null) {
            List<com.starrocks.sql.ast.Property> propertyList =
                    visit(node.getProperties(), context, com.starrocks.sql.ast.Property.class);
            for (com.starrocks.sql.ast.Property property : propertyList) {
                properties.put(property.getKey(), property.getValue());
            }
        }

        QualifiedName qualifiedName = convertQualifiedName(node.getName());
        TableRef tableRef = new TableRef(qualifiedName, null, NodePosition.ZERO);
        CreateTableStmt createTableStmt = new CreateTableStmt(node.isNotExists(),
                false,
                tableRef,
                null,
                "",
                null,
                null,
                null,
                properties,
                null,
                node.getComment().isPresent() ? node.getComment().get() : null);

        return new CreateTableAsSelectStmt(
                createTableStmt,
                null,
                (QueryStatement) visit(node.getQuery(), context));
    }

    @Override
    protected ParseNode visitDropTable(DropTable node, ParseTreeContext context) {
        boolean ifExists = node.isExists();
        QualifiedName qualifiedName = convertQualifiedName(node.getTableName());
        TableRef tableRef = new TableRef(qualifiedName, null, NodePosition.ZERO);
        return new DropTableStmt(ifExists, tableRef, false, true);
    }

    public Type getType(DataType dataType) {
        if (dataType instanceof GenericDataType) {
            GenericDataType genericDataType = (GenericDataType) dataType;
            return getGenericDataType(genericDataType);
        } else if (dataType instanceof DateTimeDataType) {
            DateTimeDataType dateTimeType = (DateTimeDataType) dataType;
            if (dateTimeType.getType() == DateTimeDataType.Type.TIME) {
                return TIME;
            } else {
                return DATETIME;
            }
        } else if (dataType instanceof RowDataType) {
            RowDataType rowDataType = (RowDataType) dataType;
            ArrayList<StructField> fields = new ArrayList<>(rowDataType.getFields().size());
            for (int i = 0; i < rowDataType.getFields().size(); i++) {
                final int finalIdx = i;
                RowDataType.Field trinoField = rowDataType.getFields().get(i);
                String name = trinoField.getName().map(Identifier::getCanonicalValue).orElseGet(() -> "col_" + finalIdx);
                StructField field = new StructField(name, getType(trinoField.getType()));
                fields.add(field);
            }
            return new StructType(fields);
        } else {
            throw trinoParserUnsupportedException(String.format("Trino parser on StarRocks does not support the " +
                    "type %s now", dataType));
        }
    }

    private Type getGenericDataType(GenericDataType dataType) {
        int length = -1;
        int precision = -1;
        int scale = -1;
        String typeName = dataType.getName().getValue().toLowerCase();
        if (!dataType.getArguments().isEmpty() && dataType.getArguments().get(0) instanceof NumericParameter) {
            length = Integer.parseInt(((NumericParameter) dataType.getArguments().get(0)).getValue());
            precision = length;
            if (dataType.getArguments().size() > 1 && dataType.getArguments().get(1) instanceof NumericParameter) {
                scale = Integer.parseInt(((NumericParameter) dataType.getArguments().get(1)).getValue());
            }
        }
        if (typeName.equals("varchar")) {
            ScalarType type = TypeFactory.createVarcharType(length);
            return type;
        } else if (typeName.equals("char")) {
            ScalarType type = TypeFactory.createCharType(length);
            return type;
        } else if (typeName.equals("decimal")) {
            if (precision != -1) {
                if (scale != -1) {
                    return TypeFactory.createUnifiedDecimalType(precision, scale);
                }
                return TypeFactory.createUnifiedDecimalType(precision, 0);
            }
            return TypeFactory.createUnifiedDecimalType(38, 0);
        } else if (typeName.contains("decimal")) {
            throw new ParsingException("Unknown type: %s", typeName);
        } else if (typeName.equals("real")) {
            return FLOAT;
        } else if (typeName.equals("array")) {
            TypeParameter typeParam = (TypeParameter) dataType.getArguments().get(0);
            return new ArrayType(getType(typeParam.getValue()));
        } else if (typeName.equals("map")) {
            if (dataType.getArguments().size() != 2
                    || !(dataType.getArguments().get(0) instanceof TypeParameter)
                    || !(dataType.getArguments().get(1) instanceof TypeParameter)) {
                // unsupportedException skips SqlParser's StarRocks-dialect fallback, which can't parse map(...) either
                throw unsupportedException(String.format("Trino parser on StarRocks does not support the type %s now",
                        dataType));
            }
            TypeParameter keyParam = (TypeParameter) dataType.getArguments().get(0);
            TypeParameter valueParam = (TypeParameter) dataType.getArguments().get(1);
            return new MapType(getType(keyParam.getValue()), getType(valueParam.getValue()));
        } else {
            // this contains datetime/date/numeric type
            return getTypeByName(typeName);
        }
    }

    private ScalarType getTypeByName(String typeName) {
        if (typeName == null) {
            return null;
        }

        String upperTypeName = typeName.toUpperCase();
        switch (upperTypeName) {
            // Null type
            case "NULL_TYPE":
                return NullType.NULL;

            // Boolean type
            case "BOOLEAN":
                return BooleanType.BOOLEAN;

            // Integer types
            case "TINYINT":
                return IntegerType.TINYINT;
            case "SMALLINT":
                return IntegerType.SMALLINT;
            case "INTEGER":
            case "UNSIGNED":
            case "INT":
                return IntegerType.INT;
            case "BIGINT":
                return IntegerType.BIGINT;
            case "LARGEINT":
                return IntegerType.LARGEINT;

            // Float types
            case "FLOAT":
                return FloatType.FLOAT;
            case "DOUBLE":
                return FloatType.DOUBLE;

            // Decimal types
            case "DECIMAL":
            case "DECIMALV2":
                return DecimalType.DEFAULT_DECIMALV2;
            case "DECIMAL32":
                return DecimalType.DECIMAL32;
            case "DECIMAL64":
                return DecimalType.DECIMAL64;
            case "DECIMAL128":
                return DecimalType.DECIMAL128;
            case "DECIMAL256":
                return DecimalType.DECIMAL256;

            // String types
            case "STRING":
                return StringType.DEFAULT_STRING;
            case "CHAR":
                return CharType.CHAR;
            case "VARCHAR":
                return VarcharType.VARCHAR;

            // Date/Time types
            case "DATE":
                return DateType.DATE;
            case "DATETIME":
                return DateType.DATETIME;
            case "TIME":
                return DateType.TIME;

            // Binary types
            case "VARBINARY":
                return VarbinaryType.VARBINARY;

            // Special types
            case "HLL":
                return HLLType.HLL;
            case "BITMAP":
                return BitmapType.BITMAP;
            case "PERCENTILE":
                return PercentileType.PERCENTILE;
            case "JSON":
                return JsonType.JSON;
            case "VARIANT":
                return VariantType.VARIANT;
            case "FUNCTION":
                return FunctionType.FUNCTION;
            case "UNKNOWN_TYPE":
                return UnknownType.UNKNOWN_TYPE;

            default:
                return null;
        }
    }
}
