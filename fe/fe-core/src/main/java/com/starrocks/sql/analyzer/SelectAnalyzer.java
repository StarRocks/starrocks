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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.google.common.collect.Streams;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.TableName;
import com.starrocks.common.FeConstants;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.ast.AstVisitorExtendInterface;
import com.starrocks.sql.ast.GroupByClause;
import com.starrocks.sql.ast.JoinRelation;
import com.starrocks.sql.ast.OrderByElement;
import com.starrocks.sql.ast.ParseNode;
import com.starrocks.sql.ast.Relation;
import com.starrocks.sql.ast.SelectList;
import com.starrocks.sql.ast.SelectListItem;
import com.starrocks.sql.ast.TreeNode;
import com.starrocks.sql.ast.expression.AnalyticExpr;
import com.starrocks.sql.ast.expression.CastExpr;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprToSql;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.ast.expression.FieldReference;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.GroupingFunctionCallExpr;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.LimitElement;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.UserVariableExpr;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.common.TypeManager;
import com.starrocks.type.BooleanType;
import com.starrocks.type.NullType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.Type;
import org.apache.commons.collections4.CollectionUtils;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.starrocks.sql.ast.expression.ExprUtils.pushNegationToOperands;
import static com.starrocks.sql.common.ErrorType.INTERNAL_ERROR;

public class SelectAnalyzer {
    private final ConnectContext session;

    public SelectAnalyzer(ConnectContext session) {
        this.session = session;
    }

    public void analyze(AnalyzeState analyzeState,
                        SelectList selectList,
                        Relation fromRelation,
                        Scope sourceScope,
                        GroupByClause groupByClause,
                        Expr havingClause,
                        Expr whereClause,
                        List<OrderByElement> sortClause,
                        LimitElement limitElement) {
        analyzeWhere(whereClause, analyzeState, sourceScope);

        UserVariableAssignments userVariableAssignments = UserVariableAssignments.of(selectList, fromRelation, session);
        if (userVariableAssignments != null) {
            analyzeState.setUserVariableAssignments(userVariableAssignments);
            userVariableAssignments.inferTypes(selectList, analyzeState, sourceScope);
        }

        List<Expr> outputExpressions =
                analyzeSelect(selectList, fromRelation, analyzeState, sourceScope, groupByClause != null
                        && groupByClause.getGroupingType() == GroupByClause.GroupingType.GROUP_BY_ALL);
        Scope outputScope = analyzeState.getOutputScope();

        List<Expr> groupByExpressions = new ArrayList<>(
                analyzeGroupBy(groupByClause, analyzeState, sourceScope, outputScope, outputExpressions));
        groupByExpressions.forEach(expression -> AIFunctionUsageAnalyzer.verifyNoAIFunctions(
                expression, AIFunctionUsageAnalyzer.PlacementContext.GROUP_BY));
        widenGroupingKeyNullability(groupByClause, outputScope, outputExpressions, groupByExpressions);

        boolean distinctWithoutGroupBy = selectList.isDistinct() && groupByExpressions.isEmpty();
        if (selectList.isDistinct()) {
            outputExpressions.forEach(expression -> AIFunctionUsageAnalyzer.verifyNoAIFunctions(
                    expression, AIFunctionUsageAnalyzer.PlacementContext.SELECT_DISTINCT));
            if (!groupByExpressions.isEmpty()) {
                new AggregationAnalyzer(session, analyzeState, groupByExpressions, sourceScope, null)
                        .verify(outputExpressions);
            } else {
                groupByExpressions.addAll(outputExpressions);
            }
        }

        analyzeHaving(havingClause, analyzeState, sourceScope, outputScope, outputExpressions);

        // Construct sourceAndOutputScope with sourceScope and outputScope
        Scope sourceAndOutputScope = computeAndAssignOrderScope(analyzeState, sourceScope, outputScope,
                selectList.isDistinct());

        List<OrderByElement> orderByElements =
                analyzeOrderBy(sortClause, analyzeState, sourceAndOutputScope, outputExpressions, selectList.isDistinct());
        List<Expr> orderByExpressions =
                orderByElements.stream().map(OrderByElement::getExpr).collect(Collectors.toList());

        AIFunctionUsageAnalyzer.verifyNoCorrelatedAIFunctionsInQueryBlock(analyzeState);

        analyzeGroupingOperations(analyzeState, groupByClause, outputExpressions);

        List<Expr> sourceExpressions = new ArrayList<>(outputExpressions);
        if (havingClause != null) {
            sourceExpressions.add(analyzeState.getHaving());
        }

        List<FunctionCallExpr> aggregates = analyzeAggregations(analyzeState, sourceScope,
                Stream.concat(sourceExpressions.stream(), orderByExpressions.stream()).collect(Collectors.toList()));
        aggregates.forEach(aggregate -> aggregate.getChildren().forEach(argument ->
                AIFunctionUsageAnalyzer.verifyNoAIFunctions(
                        argument, AIFunctionUsageAnalyzer.PlacementContext.AGGREGATE_ARGUMENTS)));
        boolean isGroupByAll = groupByClause != null
                && groupByClause.getGroupingType().equals(GroupByClause.GroupingType.GROUP_BY_ALL);
        boolean isAggregationQuery = AnalyzerUtils.isAggregate(aggregates, groupByExpressions) ||
                (isGroupByAll && !analyzeState.getGroupingFunctionCallExprs().isEmpty());
        if (isAggregationQuery) {
            if (!groupByExpressions.isEmpty() &&
                    selectList.getItems().stream().anyMatch(SelectListItem::isStar) &&
                    !selectList.isDistinct() &&
                    !isGroupByAll) {
                throw new SemanticException("cannot combine '*' in select list with GROUP BY: *");
            }

            if (distinctWithoutGroupBy && !aggregates.isEmpty()) {
                throw new SemanticException("cannot combine SELECT DISTINCT with aggregate functions without GROUP BY");
            }

            new AggregationAnalyzer(session, analyzeState, groupByExpressions, sourceScope, null)
                    .verify(sourceExpressions);

            if (!orderByElements.isEmpty()) {
                new AggregationAnalyzer(session, analyzeState, groupByExpressions, sourceScope, sourceAndOutputScope)
                        .verify(orderByExpressions);
                if (selectList.isDistinct()) {
                    verifyDistinctOrderBy(orderByExpressions, outputExpressions, analyzeState, sourceAndOutputScope);
                }
            }
        }

        // If columnNotInGroupBy is not empty, it means that the case where
        // MODE_ONLY_FULL_GROUP_BY is false needs to be handled.
        // Change the columns that are not in group by to any_value aggregate function
        if (!analyzeState.getColumnNotInGroupBy().isEmpty()) {
            Map<Expr, Expr> notInGroupByMap = new HashMap<>();

            for (Expr g : analyzeState.getColumnNotInGroupBy()) {
                FunctionCallExpr anyValue = new FunctionCallExpr(FunctionSet.ANY_VALUE, Lists.newArrayList(g));
                ExpressionAnalyzer.analyzeExpression(anyValue, analyzeState, sourceScope, session);
                analyzeState.getAggregate().add(anyValue);
                notInGroupByMap.put(g, anyValue);
            }

            analyzeState.setOutputExpression(outputExpressions.stream()
                    .map(e -> e.accept(new NotFullGroupByRewriter(notInGroupByMap), null))
                    .collect(Collectors.toList()));
            orderByElements.forEach(orderByElement -> orderByElement.setExpr(
                    orderByElement.getExpr().accept(new NotFullGroupByRewriter(notInGroupByMap), null)));
            orderByExpressions =
                    orderByElements.stream().map(OrderByElement::getExpr).collect(Collectors.toList());
            if (havingClause != null) {
                analyzeState.setHaving(analyzeState.getHaving().accept(new NotFullGroupByRewriter(notInGroupByMap), null));
            }
        }

        analyzeWindowFunctions(analyzeState, outputExpressions, orderByExpressions);

        if (isAggregationQuery &&
                (sortClause != null || havingClause != null)) {
            /*
             * Create scope for order by when aggregation is present.
             * This is because transformer requires scope in order to resolve names against fields.
             * Original ORDER BY see source scope. However, if aggregation is present,
             * ORDER BY  expressions should only be resolvable against output scope,
             * group by expressions and aggregation expressions.
             */
            List<FunctionCallExpr> aggregationsInOrderBy = AggregateCollector.collect(orderByExpressions);

            /*
             * Prohibit the use of aggregate sorting for non-aggregated query,
             * To prevent the generation of incorrect data during non-scalar aggregation (at least 1 row in no-scalar agg)
             * eg. select 1 from t0 order by sum(v)
             */
            List<FunctionCallExpr> aggregationsInOutput = AggregateCollector.collect(sourceExpressions);
            if (!AnalyzerUtils.isAggregate(aggregationsInOutput, groupByExpressions) &&
                    !aggregationsInOrderBy.isEmpty()) {
                throw new SemanticException(
                        "ORDER BY contains aggregate function and applies to the result of a non-aggregated query");
            }

            List<Expr> orderSourceExpressions = Streams.concat(
                    aggregationsInOrderBy.stream(), groupByExpressions.stream()).collect(Collectors.toList());

            List<Field> sourceForOrderFields = orderSourceExpressions.stream()
                    .map(expression ->
                            new Field("anonymous", expression.getType(), null, expression))
                    .collect(Collectors.toList());

            Scope sourceScopeForOrder = new Scope(RelationId.anonymous(), new RelationFields(sourceForOrderFields));
            computeAndAssignOrderScope(analyzeState, sourceScopeForOrder, outputScope, selectList.isDistinct());
            analyzeState.setOrderSourceExpressions(orderSourceExpressions);
        }

        if (userVariableAssignments != null) {
            userVariableAssignments.verify(analyzeState, whereClause, orderByElements, isAggregationQuery);
        }

        analyzeState.setLimit(analyzeLimit(limitElement, analyzeState, sourceScope));
    }

    private List<Expr> analyzeSelect(SelectList selectList, Relation fromRelation, AnalyzeState analyzeState, Scope scope,
                                     boolean groupByAll) {
        ImmutableList.Builder<Expr> outputExpressionBuilder = ImmutableList.builder();
        ImmutableList.Builder<Field> outputFields = ImmutableList.builder();
        List<Integer> outputExprInOrderByScope = new ArrayList<>();

        for (SelectListItem item : selectList.getItems()) {
            if (item.isStar()) {
                List<Field> fields;

                if (getJoinRelationWithUsing(fromRelation) != null) {
                    fields = getFieldsForJoinUsingStar(fromRelation, scope, item.getTblName());
                } else {
                    // An unqualified * reads an ARRAY JOIN output in place of the column it shadows; t.* keeps it.
                    fields = (item.getTblName() == null
                            ? scope.getRelationFields().getAllFields().stream()
                                    .filter(field -> !field.isShadowedByArrayJoin()).collect(Collectors.toList())
                            : scope.getRelationFields().resolveFieldsWithPrefix(item.getTblName()));
                }

                fields = fields.stream().filter(Field::isVisible)
                        .filter(field -> !field.getName().startsWith(FeConstants.GENERATED_PARTITION_COLUMN_PREFIX))
                        .collect(Collectors.toList());
                List<String> unknownTypeFields = fields.stream()
                        .filter(field -> field.getType().getPrimitiveType().equals(PrimitiveType.UNKNOWN_TYPE))
                        .map(Field::getName).toList();
                if (!unknownTypeFields.isEmpty()) {
                    throw new SemanticException("Datatype of external table column " + unknownTypeFields
                            + " is not supported!");
                }
                if (fields.isEmpty()) {
                    if (item.getTblName() != null) {
                        throw new SemanticException("Unknown table '%s'", item.getTblName());
                    }
                    if (fromRelation == null) {
                        throw new SemanticException("SELECT * not allowed in queries without FROM clause");
                    }
                    throw new StarRocksPlannerException("SELECT * not allowed from relation that has no columns",
                            INTERNAL_ERROR);
                }

                List<String> excludedColumns = item.getExcludedColumns();
                if (excludedColumns != null && CollectionUtils.isNotEmpty(excludedColumns)) {
                    Set<String> existingColumnsLower = fields.stream()
                            .map(field -> field.getName().toLowerCase())
                            .collect(Collectors.toSet());
                    Set<String> excludedLower = excludedColumns.stream()
                            .map(String::toLowerCase)
                            .collect(Collectors.toSet());
                    List<String> missingColumns = excludedColumns.stream()
                            .filter(col -> !existingColumnsLower.contains(col.toLowerCase()))
                            .collect(Collectors.toList());

                    if (!missingColumns.isEmpty()) {
                        String tableDesc = item.getTblName() != null ?
                                "table '" + item.getTblName() + "'" : "current scope";
                        throw new SemanticException("Column(s) %s do not exist in %s",
                                missingColumns, tableDesc);
                    }

                    fields = fields.stream()
                            .filter(field -> !excludedLower.contains(field.getName().toLowerCase()))
                            .collect(Collectors.toList());
                    if (fields.isEmpty()) {
                        String tableDesc = item.getTblName() != null ?
                                "table '" + item.getTblName() + "'" : "query scope";
                        throw new SemanticException("EXCLUDE clause removes all columns from %s", tableDesc);
                    }
                }
                for (Field field : fields) {
                    int fieldIndex = scope.getRelationFields().indexOf(field);
                    // Under GROUP BY ALL the star columns become the grouping keys, and HAVING / ORDER BY name
                    // them as SlotRefs. Give them that form here, so that they are grouped, filtered and sorted on
                    // exactly as when the columns are listed one by one.
                    SlotRef column = groupByAll ? starColumnAsSlotRef(field, fieldIndex, scope) : null;
                    if (column != null) {
                        analyzeExpression(column, analyzeState, scope);
                        outputExpressionBuilder.add(column);
                        outputFields.add(field);
                        outputExprInOrderByScope.add(outputFields.build().size() - 1);
                        continue;
                    }
                    /*
                     * Generate a special "SlotRef" as FieldReference,
                     * which represents a reference to the expression in the source scope.
                     * Because the real expression cannot be obtained in star
                     * eg: "select * from (select count(*) from table) t"
                     */
                    FieldReference fieldReference =
                            new FieldReference(fieldIndex, item.getTblName() == null ? null : item.getTblName().toString());
                    analyzeExpression(fieldReference, analyzeState, scope);
                    outputExpressionBuilder.add(fieldReference);
                    outputFields.add(field);
                }

            } else {
                String name;
                if (item.getExpr() instanceof SlotRef) {
                    name = item.getAlias() == null ? ((SlotRef) item.getExpr()).getColumnName() : item.getAlias();
                } else {
                    name = item.getAlias() == null ?
                            AstToStringBuilder.getAliasName(item.getExpr(), false, false) : item.getAlias();
                }

                analyzeExpression(item.getExpr(), analyzeState, scope);
                outputExpressionBuilder.add(item.getExpr());

                if (item.getExpr() instanceof SlotRef) {
                    outputFields.add(new Field(name, item.getExpr().getType(),
                            ((SlotRef) item.getExpr()).getTblNameWithoutAnalyzed(), item.getExpr(),
                            true, item.getExpr().isNullable()));
                } else {
                    outputFields.add(new Field(name, item.getExpr().getType(), null, item.getExpr(),
                            true, item.getExpr().isNullable()));
                }

                // outputExprInOrderByScope is used to record which expressions in outputExpression are to be
                // recorded in the first level of OrderByScope (order by expressions can refer to columns in output)
                // Which columns satisfy the condition?
                // 1. An expression of type SlotRef.
                //    When both tables t0 and t1 contain the v1 column, select t0.v1 from t0, t1 order by v1 will
                //    refer to v1 in outputExpr instead of reporting an error.
                // 2. There is an aliased output expression

                // Why can't use all output expression?
                // Because output expression and outputScope do not correspond one-to-one,
                // you can refer to computeAndAssignOrderScope.
                // Therefore, the first level Scope in orderByScope must be able to be resolved according to
                // Expr in the projectForOrder function. If all Expr in outputExpression are used,
                // FieldReference will fail to resolve.
                // For example, "select *, v1 from t0 order by v2". star will be parsed into multiple FieldReferences.
                // FieldReference cannot directly resolve the corresponding position in Scope according to resolve
                // in Scope. Because Field records the location of sourceScope, and in projectForOrder,
                // it needs to be resolved in orderScope.
                // Summary: The output expression that can be resolved with a resolve name is meaningful
                // for the analysis of the order by position, because this is an external legal Scope.
                // And because in Transform, it is also necessary to parse the name according to the Scope
                // to correspond to the corresponding ColumnRefOperator, so only the parsed Expr can find
                // the corresponding fieldMappings in the Scope position according to the analysis.
                if (item.getAlias() != null || item.getExpr() instanceof SlotRef) {
                    outputExprInOrderByScope.add(outputFields.build().size() - 1);
                }
            }

            if (selectList.isDistinct()) {
                outputExpressionBuilder.build().forEach(expr -> {
                    if (!expr.getType().canDistinct()) {
                        throw new SemanticException("DISTINCT can only be applied to comparable types : %s",
                                expr.getType());
                    }
                });

                analyzeState.setIsDistinct(true);
            }
        }

        List<Expr> outputExpressions = outputExpressionBuilder.build();
        analyzeState.setOutputExpression(outputExpressions);
        analyzeState.setOutputExprInOrderByScope(outputExprInOrderByScope);
        analyzeState.setOutputScope(new Scope(RelationId.anonymous(), new RelationFields(outputFields.build())));
        return outputExpressions;
    }

    /**
     * SELECT DISTINCT is evaluated on top of the aggregation, and it only emits the select-list
     * expressions. An ORDER BY may therefore only reference those; a GROUP BY key that is not
     * selected is no longer available once DISTINCT has been applied, and picking one of the rows
     * that DISTINCT collapsed would be arbitrary anyway. MySQL and PostgreSQL both reject such
     * queries. Without this check the transformer still builds a plan whose projection above the
     * DISTINCT aggregation reads a column that aggregation does not output, which fails much later
     * with an opaque "missing statistic of col" planner error.
     * <p>
     * The equivalent check for {@code SELECT DISTINCT} without GROUP BY is already covered by
     * {@link AggregationAnalyzer}, but only when the ONLY_FULL_GROUP_BY sql mode is set, so this
     * check is deliberately independent of the sql mode.
     */
    private void verifyDistinctOrderBy(List<Expr> orderByExpressions, List<Expr> outputExpressions,
                                       AnalyzeState analyzeState, Scope orderByScope) {
        // The fields the select list reads. An ORDER BY slot bound to one of them refers to the same
        // column even when the two SlotRefs disagree on qualification, as in
        // "select distinct t.a as b from t order by a".
        Set<FieldId> outputFields = outputExpressions.stream()
                .map(analyzeState.getColumnReferences()::get)
                .filter(Objects::nonNull)
                .collect(Collectors.toSet());
        for (Expr orderByExpression : orderByExpressions) {
            Expr uncovered = findExprNotEmittedByDistinct(orderByExpression, outputExpressions, outputFields,
                    analyzeState, orderByScope);
            if (uncovered != null) {
                throw new SemanticException("for SELECT DISTINCT, ORDER BY expressions must appear in select list",
                        uncovered.getPos());
            }
        }
    }

    /**
     * Returns the first sub-expression of {@code expr} that the DISTINCT output cannot provide, or
     * null when the whole expression can be computed from it.
     */
    private Expr findExprNotEmittedByDistinct(Expr expr, List<Expr> outputExpressions, Set<FieldId> outputFields,
                                              AnalyzeState analyzeState, Scope orderByScope) {
        if (outputExpressions.stream().anyMatch(expr::equals)) {
            return null;
        }
        if (expr instanceof SlotRef) {
            SlotRef slotRef = (SlotRef) expr;
            if (slotRef.isFromLambda()) {
                return null;
            }
            FieldId fieldId = analyzeState.getColumnReferences().get(expr);
            if (fieldId == null) {
                return null;
            }
            // Slots bound to the order-by scope itself resolve to a select-list item, e.g. an alias.
            if (Objects.equals(fieldId.getRelationId(), orderByScope.getRelationId())) {
                return null;
            }
            return outputFields.contains(fieldId) ? null : expr;
        }
        // Only a column reference can make an expression un-computable from the DISTINCT output;
        // everything else (literals, functions, casts, ...) is fine as long as its children are.
        for (Expr child : expr.getChildren()) {
            Expr uncovered = findExprNotEmittedByDistinct(child, outputExpressions, outputFields, analyzeState,
                    orderByScope);
            if (uncovered != null) {
                return uncovered;
            }
        }
        return null;
    }

    // ORDER BY ALL stands for ORDER BY 1, 2, ..., n over the select list, so it is expanded to those positions and
    // resolved like them: to the output expressions themselves, not to copies that would be checked again as ORDER
    // BY expressions (and rejected when they hold a subquery, or an aggregate under SELECT DISTINCT).
    private List<OrderByElement> expandOrderByAll(OrderByElement orderByElement,
                                                  List<Expr> outputExpressions) {
        List<OrderByElement> newOrderByElements = new ArrayList<>();
        for (int i = 1; i <= outputExpressions.size(); i++) {
            OrderByElement newElement = new OrderByElement(new IntLiteral(i, orderByElement.getPos()),
                    orderByElement.getIsAsc(),
                    orderByElement.getNullsFirstParam(),
                    orderByElement.getPos());
            newOrderByElements.add(newElement);
        }
        return newOrderByElements;
    }

    private List<OrderByElement> analyzeOrderBy(List<OrderByElement> orderByElements, AnalyzeState analyzeState,
                                                Scope orderByScope,
                                                List<Expr> outputExpressions,
                                                boolean isDistinct) {
        if (orderByElements == null) {
            analyzeState.setOrderBy(Collections.emptyList());
            return Collections.emptyList();
        }

        // Expand ORDER BY ALL to individual columns
        if (orderByElements.size() == 1 && orderByElements.get(0).isOrderByAll()) {
            orderByElements = expandOrderByAll(orderByElements.get(0), outputExpressions);
        }
        if (orderByElements.size() > 1 && orderByElements.stream().anyMatch(OrderByElement::isOrderByAll)) {
            throw new SemanticException("ORDER BY ALL cannot be used with other ORDER BY elements",
                    orderByElements.stream()
                            .filter(OrderByElement::isOrderByAll)
                            .findFirst()
                            .get()
                            .getPos());
        }

        for (OrderByElement orderByElement : orderByElements) {
            Expr expression = orderByElement.getExpr();
            AnalyzerUtils.verifyNoGroupingFunctions(expression, "ORDER BY");
            AnalyzerUtils.verifyNoSubQuery(expression, "ORDER BY");

            if (expression instanceof IntLiteral) {
                long ordinal = ((IntLiteral) expression).getLongValue();
                if (ordinal < 1 || ordinal > outputExpressions.size()) {
                    throw new SemanticException("ORDER BY position %s is not in select list", ordinal);
                }
                // index can ensure no ambiguous, we don't need to re-analyze this output expression
                expression = outputExpressions.get((int) ordinal - 1);
            } else if (expression instanceof FieldReference) {
                // If the expression of order by is a FieldReference, and it's not a distinct select,
                // it means that the type of sql is
                // "select * from t order by 1", then this FieldReference cannot be parsed in OrderByScope,
                // but should be parsed in sourceScope
                if (isDistinct) {
                    analyzeExpression(expression, analyzeState, orderByScope);
                } else {
                    analyzeExpression(expression, analyzeState, orderByScope.getParent());
                }
            } else {
                ExpressionAnalyzer expressionAnalyzer = new ExpressionAnalyzer(session);
                expressionAnalyzer.analyzeWithoutUpdateState(expression, analyzeState, orderByScope);
                List<Expr> aggregations = Lists.newArrayList();
                expression.collectAll(e -> ExprUtils.isAggregate(e), aggregations);
                // an aggregate in the select list is a DISTINCT output column, so ordering by it is fine
                if (isDistinct && !aggregations.isEmpty() && outputExpressions.stream().noneMatch(expression::equals)) {
                    throw new SemanticException("for SELECT DISTINCT, ORDER BY expressions must appear in select list",
                            expression.getPos());
                }

                if (!aggregations.isEmpty()) {
                    aggregations.forEach(e -> analyzeExpression(e, analyzeState, orderByScope.getParent()));
                }
                analyzeExpression(expression, analyzeState, orderByScope);
            }

            if (!expression.getType().canOrderBy()) {
                throw new SemanticException(Type.NOT_SUPPORT_ORDER_ERROR_MSG);
            }

            orderByElement.setExpr(expression);
        }

        analyzeState.setOrderBy(orderByElements);
        return orderByElements;
    }

    // The column of SELECT * at fieldIndex as a SlotRef, or null when no qualified name resolves to that same field
    // (an unnamed or ambiguous column), in which case the column stays a FieldReference.
    private SlotRef starColumnAsSlotRef(Field field, int fieldIndex, Scope scope) {
        if (field.getName() == null || field.getRelationAlias() == null) {
            return null;
        }
        SlotRef slotRef = new SlotRef(field.getRelationAlias(), field.getName());
        try {
            Optional<ResolvedField> resolved = scope.tryResolveField(slotRef);
            if (resolved.isPresent() && resolved.get().getScope() == scope
                    && resolved.get().getRelationFieldIndex() == fieldIndex) {
                return slotRef;
            }
        } catch (SemanticException e) {
            // an ambiguous name
        }
        return null;
    }

    private void analyzeWindowFunctions(AnalyzeState analyzeState, List<Expr> outputExpressions,
                                        List<Expr> orderByExpressions) {
        List<AnalyticExpr> outputWindowFunctions = new ArrayList<>();
        for (Expr expression : outputExpressions) {
            List<AnalyticExpr> window = Lists.newArrayList();
            expression.collect(AnalyticExpr.class, window);
            if (window.stream()
                    .anyMatch((e -> TreeNode.contains(e.getChildren(), AnalyticExpr.class)))) {
                throw new SemanticException("Nesting of analytic expressions is not allowed: " + ExprToSql.toSql(expression));
            }
            outputWindowFunctions.addAll(window);
        }
        analyzeState.setOutputAnalytic(outputWindowFunctions);
        outputWindowFunctions.forEach(expression ->
                AIFunctionUsageAnalyzer.verifyNoAIFunctions(
                        expression, AIFunctionUsageAnalyzer.PlacementContext.WINDOW_FUNCTION));

        List<AnalyticExpr> orderByWindowFunctions = new ArrayList<>();
        for (Expr expression : orderByExpressions) {
            List<AnalyticExpr> window = Lists.newArrayList();
            expression.collect(AnalyticExpr.class, window);
            if (window.stream()
                    .anyMatch((e -> TreeNode.contains(e.getChildren(), AnalyticExpr.class)))) {
                throw new SemanticException("Nesting of analytic expressions is not allowed: " + ExprToSql.toSql(expression));
            }
            orderByWindowFunctions.addAll(window);
        }
        analyzeState.setOrderByAnalytic(orderByWindowFunctions);
        orderByWindowFunctions.forEach(expression ->
                AIFunctionUsageAnalyzer.verifyNoAIFunctions(
                        expression, AIFunctionUsageAnalyzer.PlacementContext.WINDOW_FUNCTION));
    }

    void analyzeWhere(Expr whereClause, AnalyzeState analyzeState, Scope scope) {
        if (whereClause == null) {
            return;
        }

        Expr predicate = pushNegationToOperands(whereClause);
        analyzeExpression(predicate, analyzeState, scope);

        AnalyzerUtils.verifyNoAggregateFunctions(predicate, "WHERE");
        AnalyzerUtils.verifyNoWindowFunctions(predicate, "WHERE");
        AnalyzerUtils.verifyNoGroupingFunctions(predicate, "WHERE");

        if (predicate.getType().isBoolean() || predicate.getType().isNull()) {
            // do nothing
        } else if (!session.getSessionVariable().isEnableStrictType()
                && TypeManager.canCastTo(predicate.getType(), BooleanType.BOOLEAN)) {
            predicate = new CastExpr(BooleanType.BOOLEAN, predicate);
        } else {
            throw new SemanticException("WHERE clause %s can not be converted to boolean type", ExprToSql.toSql(predicate));
        }

        analyzeState.setPredicate(predicate);
    }

    private void analyzeGroupingOperations(AnalyzeState analyzeState, GroupByClause groupByClause,
                                           List<Expr> outputExpressions) {
        List<Expr> groupingFunctionCallExprs = Lists.newArrayList();

        TreeNode.collect(outputExpressions, expr -> expr instanceof GroupingFunctionCallExpr,
                groupingFunctionCallExprs);

        if (!groupingFunctionCallExprs.isEmpty() &&
                (groupByClause == null ||
                        groupByClause.getGroupingType().equals(GroupByClause.GroupingType.GROUP_BY))) {
            throw new SemanticException("cannot use GROUPING functions without [grouping sets|rollup|cube] clause");
        }

        analyzeState.setGroupingFunctionCallExprs(groupingFunctionCallExprs);
    }

    private List<FunctionCallExpr> analyzeAggregations(AnalyzeState analyzeState, Scope sourceScope,
                                                       List<Expr> outputAndOrderByExpressions) {
        List<FunctionCallExpr> aggregations = AggregateCollector.collect(outputAndOrderByExpressions);
        aggregations.forEach(e -> analyzeExpression(e, analyzeState, sourceScope));

        for (FunctionCallExpr agg : aggregations) {
            if (agg.isDistinct() && agg.getChildren().size() > 0) {
                Type[] args = agg.getChildren().stream().map(Expr::getType).toArray(Type[]::new);
                if (Arrays.stream(args).anyMatch(t -> (t.isJsonType() || t.isComplexType()) && !t.canGroupBy())) {
                    throw new SemanticException(ExprToSql.toSql(agg) + " can't rewrite distinct to group by on (" +
                            Arrays.stream(args).map(Type::toSql).collect(Collectors.joining(",")) + ")");
                }
            }
        }

        analyzeState.setAggregate(aggregations);

        return aggregations;
    }

    private List<Expr> analyzeGroupBy(GroupByClause groupByClause, AnalyzeState analyzeState, Scope sourceScope,
                                      Scope outputScope, List<Expr> outputExpressions) {
        List<Expr> groupByExpressions = new ArrayList<>();
        if (groupByClause != null) {
            if (groupByClause.getGroupingType() == GroupByClause.GroupingType.GROUP_BY) {
                List<Expr> groupingExprs = groupByClause.getGroupingExprs();
                for (Expr groupingExpr : groupingExprs) {
                    if (groupingExpr instanceof IntLiteral) {
                        long ordinal = ((IntLiteral) groupingExpr).getLongValue();
                        if (ordinal < 1 || ordinal > outputExpressions.size()) {
                            throw new SemanticException("Group by position %s is not in select list", ordinal);
                        }
                        groupingExpr = outputExpressions.get((int) ordinal - 1);
                    } else {
                        RewriteAliasVisitor visitor =
                                new RewriteAliasVisitor(sourceScope, outputScope, outputExpressions, session);
                        groupingExpr = groupingExpr.accept(visitor, null);
                        analyzeExpression(groupingExpr, analyzeState, sourceScope);
                    }

                    if (!groupingExpr.getType().canGroupBy()) {
                        throw new SemanticException(Type.NOT_SUPPORT_GROUP_BY_ERROR_MSG);
                    }

                    if (analyzeState.getColumnReferences().get(groupingExpr) == null) {
                        AnalyzerUtils.verifyNoAggregateFunctions(groupingExpr, "GROUP BY");
                        AnalyzerUtils.verifyNoWindowFunctions(groupingExpr, "GROUP BY");
                        AnalyzerUtils.verifyNoGroupingFunctions(groupingExpr, "GROUP BY");
                    }

                    groupByExpressions.add(groupingExpr);
                }
            } else {
                if (groupByClause.getGroupingType().equals(GroupByClause.GroupingType.GROUPING_SETS)) {
                    List<List<Expr>> groupingSets = new ArrayList<>();
                    ArrayList<Expr> groupByList = Lists.newArrayList();
                    for (ArrayList<Expr> g : groupByClause.getGroupingSetList()) {
                        List<Expr> rewriteGrouping = rewriteGroupByAlias(g, analyzeState,
                                sourceScope, outputScope, outputExpressions);
                        rewriteGrouping.forEach(e -> {
                            if (!groupByList.contains(e)) {
                                groupByList.add(e);
                            }
                        });
                        groupingSets.add(rewriteGrouping);
                    }

                    groupByExpressions.addAll(groupByList);
                    analyzeState.setGroupingSetsList(groupingSets);
                } else if (groupByClause.getGroupingType().equals(GroupByClause.GroupingType.CUBE)) {
                    groupByExpressions.addAll(rewriteGroupByAlias(groupByClause.getGroupingExprs(), analyzeState,
                            sourceScope, outputScope, outputExpressions));
                    List<Expr> rewriteOriGrouping =
                            rewriteGroupByAlias(groupByClause.getOriGroupingExprs(), analyzeState,
                                    sourceScope, outputScope, outputExpressions);

                    List<List<Expr>> groupingSets =
                            Sets.powerSet(IntStream.range(0, rewriteOriGrouping.size())
                                            .boxed().collect(Collectors.toSet())).stream()
                                    .map(l -> l.stream().map(rewriteOriGrouping::get).collect(Collectors.toList()))
                                    .collect(Collectors.toList());

                    analyzeState.setGroupingSetsList(groupingSets);
                } else if (groupByClause.getGroupingType().equals(GroupByClause.GroupingType.ROLLUP)) {
                    groupByExpressions.addAll(rewriteGroupByAlias(groupByClause.getGroupingExprs(), analyzeState,
                            sourceScope, outputScope, outputExpressions));
                    List<Expr> rewriteOriGrouping =
                            rewriteGroupByAlias(groupByClause.getOriGroupingExprs(), analyzeState, sourceScope,
                                    outputScope, outputExpressions);

                    List<List<Expr>> groupingSets = IntStream.rangeClosed(0, rewriteOriGrouping.size())
                            .mapToObj(i -> rewriteOriGrouping.subList(0, i)).collect(Collectors.toList());

                    analyzeState.setGroupingSetsList(groupingSets);
                } else if (groupByClause.getGroupingType().equals(GroupByClause.GroupingType.GROUP_BY_ALL)) {
                    // Collect implicit grouping keys from non-aggregate output expressions.
                    // GROUPING(expr...) itself is not a grouping key, but its arguments must participate in grouping.
                    for (Expr outputExpr : outputExpressions) {
                        if (ExprUtils.containsAggregate(outputExpr)) {
                            continue;
                        }

                        if (outputExpr instanceof GroupingFunctionCallExpr groupingExpr) {
                            for (Expr argument : groupingExpr.getChildren()) {
                                addGroupByAllExpression(argument, groupByExpressions, analyzeState, sourceScope);
                            }
                        } else {
                            addGroupByAllKeys(outputExpr, groupByExpressions, analyzeState, sourceScope);
                        }
                    }
                } else {
                    throw new StarRocksPlannerException("unknown grouping type", INTERNAL_ERROR);
                }
            }
        }
        analyzeState.setGroupBy(groupByExpressions);
        return groupByExpressions;
    }

    /**
     * ROLLUP/CUBE/GROUPING SETS produce super-aggregate rows where grouping-key columns are NULL,
     * regardless of whether the underlying column is declared NOT NULL. The Repeat operator already
     * accounts for this widening at plan/fragment-build time, but analysis-time nullability is
     * otherwise derived solely from the grouping expression itself, so it must be widened here too.
     *
     * <p>Two analysis-time signals need widening: the output {@link Field} on the scope (consumed by
     * materialized-view schema building and, via QueryAnalyzer.visitView, by view queries), and the
     * output {@link Expr} itself (consumed directly by the Arrow Flight prepared-statement schema,
     * which reads getOutputExpression().isNullable()). Without the latter, a direct
     * {@code GROUP BY ROLLUP} query that is not wrapped in a view still reports the grouping key as
     * NOT NULL while the executed result delivers NULLs.
     */
    private void widenGroupingKeyNullability(GroupByClause groupByClause, Scope outputScope,
                                             List<Expr> outputExpressions, List<Expr> groupByExpressions) {
        if (groupByClause == null || groupByExpressions.isEmpty()) {
            return;
        }
        GroupByClause.GroupingType groupingType = groupByClause.getGroupingType();
        if (groupingType != GroupByClause.GroupingType.ROLLUP
                && groupingType != GroupByClause.GroupingType.CUBE
                && groupingType != GroupByClause.GroupingType.GROUPING_SETS) {
            return;
        }
        List<Field> outputFields = outputScope.getRelationFields().getAllFields();
        for (int i = 0; i < outputExpressions.size() && i < outputFields.size(); i++) {
            Expr outputExpr = outputExpressions.get(i);
            if (groupByExpressions.stream().anyMatch(outputExpr::equals)) {
                outputFields.get(i).setNullable(true);
                if (outputExpr instanceof SlotRef) {
                    ((SlotRef) outputExpr).setNullable(true);
                }
            }
        }
    }

    // A window function is evaluated after the grouping, so it is not a grouping key of GROUP BY ALL itself; what it
    // reads is: its arguments, PARTITION BY and ORDER BY, as for "SELECT row_number() OVER (ORDER BY a) ... GROUP BY a".
    private void addGroupByAllKeys(Expr expression, List<Expr> groupByExpressions,
                                   AnalyzeState analyzeState, Scope sourceScope) {
        if (!expression.contains(AnalyticExpr.class)) {
            addGroupByAllExpression(expression, groupByExpressions, analyzeState, sourceScope);
            return;
        }
        List<Expr> inputs = new ArrayList<>();
        if (expression instanceof AnalyticExpr analyticExpr) {
            inputs.addAll(analyticExpr.getFnCall().getChildren());
            inputs.addAll(analyticExpr.getPartitionExprs());
            analyticExpr.getOrderByElements().forEach(e -> inputs.add(e.getExpr()));
        } else {
            inputs.addAll(expression.getChildren());
        }
        for (Expr input : inputs) {
            addGroupByAllKeys(input, groupByExpressions, analyzeState, sourceScope);
        }
    }

    private void addGroupByAllExpression(Expr expression, List<Expr> groupByExpressions,
                                         AnalyzeState analyzeState, Scope sourceScope) {
        if (groupByExpressions.contains(expression)) {
            return;
        }
        analyzeExpression(expression, analyzeState, sourceScope);
        if (!expression.getType().canGroupBy()) {
            throw new SemanticException(Type.NOT_SUPPORT_GROUP_BY_ERROR_MSG);
        }
        AnalyzerUtils.verifyNoAggregateFunctions(expression, "GROUP BY");
        AnalyzerUtils.verifyNoWindowFunctions(expression, "GROUP BY");
        AnalyzerUtils.verifyNoGroupingFunctions(expression, "GROUP BY");
        groupByExpressions.add(expression);
    }

    private List<Expr> rewriteGroupByAlias(List<Expr> groupingExprs, AnalyzeState analyzeState, Scope sourceScope,
                                           Scope outputScope, List<Expr> outputExpressions) {
        return groupingExprs.stream().map(e -> {
            RewriteAliasVisitor visitor =
                    new RewriteAliasVisitor(sourceScope, outputScope, outputExpressions, session);
            Expr rewrite = e.accept(visitor, null);
            analyzeExpression(rewrite, analyzeState, sourceScope);
            // Same checks as a plain GROUP BY key; without them an aggregate inside ROLLUP/CUBE/GROUPING SETS
            // reaches the planner and fails with an internal error instead of a semantic one.
            if (analyzeState.getColumnReferences().get(rewrite) == null) {
                AnalyzerUtils.verifyNoAggregateFunctions(rewrite, "GROUP BY");
                AnalyzerUtils.verifyNoWindowFunctions(rewrite, "GROUP BY");
                AnalyzerUtils.verifyNoGroupingFunctions(rewrite, "GROUP BY");
            }
            return rewrite;
        }).collect(Collectors.toList());
    }

    private void analyzeHaving(Expr havingClause, AnalyzeState analyzeState, Scope sourceScope,
                               Scope outputScope, List<Expr> outputExprs) {
        if (havingClause != null) {
            Expr predicate = pushNegationToOperands(havingClause);

            RewriteAliasVisitor visitor = new RewriteAliasVisitor(sourceScope, outputScope, outputExprs, session);
            predicate = predicate.accept(visitor, null);

            AnalyzerUtils.verifyNoWindowFunctions(predicate, "HAVING");
            AnalyzerUtils.verifyNoGroupingFunctions(predicate, "HAVING");
            analyzeExpression(predicate, analyzeState, sourceScope);

            if (!predicate.getType().matchesType(BooleanType.BOOLEAN) && !predicate.getType().matchesType(NullType.NULL)) {
                throw new SemanticException("HAVING clause must evaluate to a boolean: actual type %s",
                        predicate.getType());
            }

            analyzeState.setHaving(predicate);
        }
    }

    private LimitElement analyzeLimit(LimitElement limitElement, AnalyzeState analyzeState, Scope scope) {
        if (limitElement == null) {
            return null;
        }

        Expr limitExpr = limitElement.getLimitExpr();
        Expr offsetExpr = limitElement.getOffsetExpr();
        long limit;
        long offset;
        analyzeExpression(limitExpr, analyzeState, scope);
        analyzeExpression(offsetExpr, analyzeState, scope);
        if (ExprUtils.isLiteral(limitExpr)) {
            limit = limitElement.getLimit();
        } else if (limitExpr instanceof UserVariableExpr &&
                ((UserVariableExpr) limitExpr).getValue() instanceof IntLiteral) {
            limit = ((IntLiteral) ((UserVariableExpr) limitExpr).getValue()).getLongValue();
        } else {
            throw new SemanticException("LIMIT clause %s must be number", ExprToSql.toMySql(limitExpr));
        }
        if (limit == -1) {
            return null;
        }

        if (ExprUtils.isLiteral(offsetExpr)) {
            offset = limitElement.getOffset();
        } else if (offsetExpr instanceof UserVariableExpr &&
                ((UserVariableExpr) offsetExpr).getValue() instanceof IntLiteral) {
            offset = ((IntLiteral) ((UserVariableExpr) offsetExpr).getValue()).getLongValue();
        } else {
            throw new SemanticException("OFFSET clause %s must be number", ExprToSql.toMySql(offsetExpr));
        }
        return new LimitElement(offset, limit, limitElement.getPos());
    }

    // If alias is same with table column name, we directly use table name.
    // otherwise, we use output expression according to the alias
    public static class RewriteAliasVisitor implements AstVisitorExtendInterface<Expr, Void> {
        private final Scope sourceScope;
        private final Scope outputScope;
        private final List<Expr> outputExprs;
        private final ConnectContext session;

        public RewriteAliasVisitor(Scope sourceScope, Scope outputScope, List<Expr> outputExprs,
                                   ConnectContext session) {
            this.sourceScope = sourceScope;
            this.outputScope = outputScope;
            this.outputExprs = outputExprs;
            this.session = session;
        }

        @Override
        public Expr visit(ParseNode expr) {
            return visit(expr, null);
        }

        @Override
        public Expr visitExpression(Expr expr, Void context) {
            for (int i = 0; i < expr.getChildren().size(); ++i) {
                expr.setChild(i, visit(expr.getChild(i)));
            }
            return expr;
        }

        @Override
        public Expr visitSlot(SlotRef slotRef, Void context) {
            if (sourceScope.tryResolveField(slotRef).isPresent() &&
                    !session.getSessionVariable().getEnableGroupbyUseOutputAlias()) {
                return slotRef;
            }

            Optional<ResolvedField> resolvedField = outputScope.tryResolveField(slotRef);
            if (resolvedField.isPresent()) {
                Expr outputExpr = outputExprs.get(resolvedField.get().getRelationFieldIndex());
                // If the alias matches the source column name and the output expression is an aggregation/analytic function,
                // use the source column directly instead of the aggregation/analytic expression to avoid nested aggregation/analytic.
                // For example: sum(input_count) as input_count, then sum(case when ... then input_count else 0 end)
                // should use the source column input_count, not sum(input_count)
                // Similarly: sum(input_count) over() as input_count, then sum(case when ... then input_count else 0 end) over()
                // should use the source column input_count, not sum(input_count) over()
                if (sourceScope.tryResolveField(slotRef).isPresent()) {
                    // Check if output expression is an AnalyticExpr
                    if (outputExpr instanceof AnalyticExpr) {
                        return slotRef;
                    }
                    // Check if output expression is a FunctionCallExpr that is aggregate or analytic
                    if (outputExpr instanceof FunctionCallExpr) {
                        FunctionCallExpr funcCall = (FunctionCallExpr) outputExpr;
                        // Check if it's an aggregate or analytic function (fn must be set and analyzed)
                        if (funcCall.getFn() != null &&
                                (funcCall.isAggregateFunction() || funcCall.isAnalyticFnCall())) {
                            return slotRef;
                        }
                    }
                }
                return outputExpr;
            }
            return slotRef;
        }
    }

    /**
     * SlotRefTableNameCleaner is used to clean the table name of SlotRef which may be introduced by relation
     * alias.In some scenes(eg: synchronized materialized view), the source scope is always defined(the single table),
     * it's safe to remove the alias table name to avoid ambiguous semantics in the analyzer stage.
     * Note: This cleaner will change the input expr directly instead of cloning a new expr.
     */
    public static class SlotRefTableNameCleaner implements AstVisitorExtendInterface<Expr, Void> {
        private final Scope sourceScope;
        private final ConnectContext session;

        public SlotRefTableNameCleaner(Scope sourceScope, ConnectContext session) {
            this.sourceScope = sourceScope;
            this.session = session;
        }

        @Override
        public Expr visit(ParseNode expr) {
            return visit(expr, null);
        }

        @Override
        public Expr visitExpression(Expr expr, Void context) {
            for (int i = 0; i < expr.getChildren().size(); ++i) {
                expr.setChild(i, visit(expr.getChild(i)));
            }
            return expr;
        }

        @Override
        public Expr visitSlot(SlotRef slotRef, Void context) {
            if (sourceScope.tryResolveField(slotRef).isPresent() &&
                    !session.getSessionVariable().getEnableGroupbyUseOutputAlias()) {
                return slotRef;
            }
            slotRef.setTblName(null);
            return slotRef;
        }
    }

    private static class NotFullGroupByRewriter implements AstVisitorExtendInterface<Expr, Void> {
        private final Map<Expr, Expr> columnsNotInGroupBy;

        public NotFullGroupByRewriter(Map<Expr, Expr> columnsNotInGroupBy) {
            this.columnsNotInGroupBy = columnsNotInGroupBy;
        }

        @Override
        public Expr visit(ParseNode expr) {
            return visit(expr, null);
        }

        @Override
        public Expr visitExpression(Expr expr, Void context) {
            for (int i = 0; i < expr.getChildren().size(); ++i) {
                expr.setChild(i, visit(expr.getChild(i)));
            }
            return expr;
        }

        @Override
        public Expr visitFunctionCall(FunctionCallExpr expr, Void context) {
            if (!expr.isAggregateFunction()) {
                return visitExpression(expr, context);
            } else {
                // Columns inside aggregates are not rewritten
                return expr;
            }
        }

        @Override
        public Expr visitAnalyticExpr(AnalyticExpr expr, Void context) {
            for (int i = 0; i < expr.getFnCall().getChildren().size(); ++i) {
                expr.getFnCall().setChild(i, visit(expr.getChild(i)));
            }

            List<OrderByElement> orderByElements = expr.getOrderByElements();
            orderByElements.forEach(orderByElement -> orderByElement.setExpr(visit(orderByElement.getExpr())));

            for (int i = 0; i < expr.getPartitionExprs().size(); ++i) {
                expr.getPartitionExprs().set(i, visit(expr.getPartitionExprs().get(i)));
            }
            return expr;
        }

        @Override
        public Expr visitSlot(SlotRef slotRef, Void context) {
            if (columnsNotInGroupBy.containsKey(slotRef)) {
                return columnsNotInGroupBy.get(slotRef);
            }
            return slotRef;
        }
    }

    private Scope computeAndAssignOrderScope(AnalyzeState analyzeState, Scope sourceScope, Scope outputScope,
                                             boolean isDistinct) {

        List<Field> allFields = Lists.newArrayList();
        if (isDistinct) {
            allFields = removeDuplicateField(outputScope.getRelationFields().getAllFields());
            Scope orderScope = new Scope(outputScope.getRelationId(), new RelationFields(allFields));
            orderScope.setParent(sourceScope);
            analyzeState.setOrderScope(orderScope);
            return orderScope;
        }

        for (int i = 0; i < analyzeState.getOutputExprInOrderByScope().size(); ++i) {
            Field field = outputScope.getRelationFields()
                    .getFieldByIndex(analyzeState.getOutputExprInOrderByScope().get(i));
            allFields.add(field);
        }
        allFields = removeDuplicateField(allFields);

        Scope orderScope = new Scope(outputScope.getRelationId(), new RelationFields(allFields));

        /*
         * ORDER BY or HAVING should "see" both output and FROM fields
         * Because output scope and source scope may contain the same columns,
         * so they cannot be in the same level of scope to avoid ambiguous semantics
         */
        orderScope.setParent(sourceScope);
        analyzeState.setOrderScope(orderScope);
        return orderScope;
    }

    private void analyzeExpression(Expr expr, AnalyzeState analyzeState, Scope scope) {
        ExpressionAnalyzer.analyzeExpression(expr, analyzeState, scope, session);
    }

    // Use a HashSet to store unique pairs of (name, originExpression)
    // Use a custom key class or a string representation for the pair
    private static class NameExprKey {
        private final String name;
        private final Expr originExpr;

        NameExprKey(String name, Expr originExpr) {
            this.name = name;
            this.originExpr = originExpr;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            NameExprKey that = (NameExprKey) o;
            return Objects.equals(name, that.name) &&
                    Objects.equals(originExpr, that.originExpr);
        }

        @Override
        public int hashCode() {
            return Objects.hash(name, originExpr);
        }
    }

    // The Scope used by order by allows parsing of the same column,
    // such as 'select v1 as v, v1 as v from t0 order by v'
    // but normal parsing does not allow it. So add a de-duplication operation here.
    public List<Field> removeDuplicateField(List<Field> originalFields) {
        List<Field> allFields = Lists.newArrayList();
        if (session.getSessionVariable().isEnableStrictOrderBy()) {
            Set<NameExprKey> visited = new HashSet<>();
            for (Field field : originalFields) {
                if (field.getName() != null && field.getOriginExpression() != null) {
                    NameExprKey key = new NameExprKey(field.getName(), field.getOriginExpression());
                    if (visited.contains(key)) {
                        continue;
                    }
                    visited.add(key);
                }
                allFields.add(field);
            }
        } else {
            // Use a HashSet to store unique field names
            Set<String> visited = new HashSet<>();
            for (Field field : originalFields) {
                if (field.getName() != null) {
                    if (visited.contains(field.getName())) {
                        continue;
                    }
                    visited.add(field.getName());
                }
                allFields.add(field);
            }
        }
        return allFields;
    }

    private JoinRelation getJoinRelationWithUsing(Relation relation) {
        if (relation instanceof JoinRelation joinRelation) {
            if (CollectionUtils.isNotEmpty(joinRelation.getUsingColNames())) {
                return joinRelation;
            }
        }
        return null;
    }

    /**
     * Constructs field list for SELECT * in JOIN USING context per SQL standard.
     * <p>
     * SQL standard specifies that JOIN USING columns should appear only once in SELECT *,
     * unlike JOIN ON where both L.col and R.col would appear.
     * <p>
     * SQL Standard column order for all JOIN types:
     * - [USING columns (in declaration order), left non-USING, right non-USING]
     * <p>
     * This method performs deduplication and reordering to ensure correctness:
     * 1. Extract USING columns in declaration order (take first occurrence of each)
     * 2. Append non-USING columns in their original order (left table first, then right table)
     * <p>
     * USING column selection by JOIN type (handled by QueryAnalyzer):
     * - FULL OUTER JOIN: Unqualified field with common type (will be converted to COALESCE in optimizer)
     * - RIGHT OUTER JOIN: Field from right table (right table is preserved)
     * - LEFT OUTER/INNER JOIN: Field from left table (left table is preserved)
     * <p>
     * Examples:
     * - SELECT * FROM t1(a,b,c) JOIN t2(a,d) USING(a)
     * Result: [a, b, c, d]  (a is from t1)
     * <p>
     * - SELECT * FROM t1(a,b,c) RIGHT JOIN t2(a,d) USING(a)
     * Result: [a, b, c, d]  (a is from t2, same order but different source)
     * <p>
     * - SELECT * FROM t1(a INT, b, c) FULL OUTER JOIN t2(a BIGINT, d) USING(a)
     * Result: [a BIGINT, b, c, d]  (a is unqualified with common type BIGINT)
     *
     * @param fromRelation The JOIN relation containing USING clause
     * @param scope        Current scope with fields from QueryAnalyzer (may have duplicates or wrong order)
     * @param tblName      Optional table qualifier (e.g., t1.* vs *), if specified returns only that table's fields
     * @return Field list with USING columns deduplicated and in SQL standard order
     */
    private List<Field> getFieldsForJoinUsingStar(Relation fromRelation, Scope scope, TableName tblName) {
        if (tblName != null) {
            // Qualified SELECT (e.g., SELECT t1.* FROM t1 JOIN t2 USING(id))
            // Return only fields from specified table, no special USING handling needed
            return scope.getRelationFields().resolveFieldsWithPrefix(tblName);
        }

        JoinRelation joinRelation = getJoinRelationWithUsing(fromRelation);
        List<String> usingColNames = joinRelation.getUsingColNames();
        Set<String> usingColSet = usingColNames.stream()
                .map(String::toLowerCase)
                .collect(Collectors.toSet());

        List<Field> allFields = scope.getRelationFields().getAllFields();
        List<Field> result = new ArrayList<>();

        // Step 1: Add USING columns in order (deduplicated)
        // For each USING column, find the first matching field and add it once
        for (String usingCol : usingColNames) {
            String lowerUsingCol = usingCol.toLowerCase();
            for (Field field : allFields) {
                if (field.getName() != null && field.getName().toLowerCase().equals(lowerUsingCol)) {
                    // Add first occurrence only
                    result.add(field);
                    break;
                }
            }
        }

        // Step 2: Add non-USING columns in order (left first, then right)
        for (Field field : allFields) {
            if (field.getName() == null || !usingColSet.contains(field.getName().toLowerCase())) {
                result.add(field);
            }
        }

        return result;
    }
}
