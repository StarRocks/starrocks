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

package com.starrocks.sql.optimizer.transformer;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.TableName;
import com.starrocks.common.Pair;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.analyzer.RelationFields;
import com.starrocks.sql.analyzer.RelationId;
import com.starrocks.sql.analyzer.Scope;
import com.starrocks.sql.analyzer.UserVariableAssignments;
import com.starrocks.sql.ast.OrderByElement;
import com.starrocks.sql.ast.Relation;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.TreeNode;
import com.starrocks.sql.ast.expression.AnalyticExpr;
import com.starrocks.sql.ast.expression.CloneExpr;
import com.starrocks.sql.ast.expression.ExistsPredicate;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.InPredicate;
import com.starrocks.sql.ast.expression.LimitElement;
import com.starrocks.sql.ast.expression.MultiInPredicate;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.Subquery;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.optimizer.SubqueryUtils;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.base.Ordering;
import com.starrocks.sql.optimizer.operator.AggType;
import com.starrocks.sql.optimizer.operator.logical.LogicalAggregationOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalFilterOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalLimitOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalProjectOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalRepeatOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalTopNOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalWindowOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.operator.scalar.SubqueryOperator;
import com.starrocks.type.IntegerType;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static com.starrocks.sql.common.ErrorType.INTERNAL_ERROR;
import static com.starrocks.sql.common.UnsupportedException.unsupportedException;
import static com.starrocks.sql.optimizer.transformer.SqlToScalarOperatorTranslator.findOrCreateColumnRefForExpr;

public class QueryTransformer {
    private final ColumnRefFactory columnRefFactory;
    private final ConnectContext session;
    private final List<ColumnRefOperator> correlation = new ArrayList<>();
    private final CTETransformerContext cteContext;
    private final MVTransformerContext mvTransformerContext;
    public static final String GROUPING_ID = "GROUPING_ID";
    public static final String GROUPING = "GROUPING";

    public QueryTransformer(ColumnRefFactory columnRefFactory, ConnectContext session,
                            CTETransformerContext cteContext,
                            MVTransformerContext mvTransformerContext) {
        this.columnRefFactory = columnRefFactory;
        this.session = session;
        this.cteContext = cteContext;
        this.mvTransformerContext = mvTransformerContext;
    }

    public LogicalPlan plan(SelectRelation queryBlock, ExpressionMapping outer) {
        OptExprBuilder builder = planFrom(queryBlock.getRelation(), cteContext);
        builder.setExpressionMapping(new ExpressionMapping(builder.getScope(), builder.getFieldMappings(), outer,
                builder.getColumnRefToConstOperators()));

        Map<Expr, SlotRef> generatedExprToColumnRef = queryBlock.getGeneratedExprToColumnRef();
        Map<ScalarOperator, ColumnRefOperator> generatedColumnExprOpToColumnRef = new HashMap<>();
        for (Map.Entry<Expr, SlotRef> m : generatedExprToColumnRef.entrySet()) {
            ScalarOperator scalarOperator = SqlToScalarOperatorTranslator.translate(m.getKey(),
                    builder.getExpressionMapping(), columnRefFactory);
            ColumnRefOperator columnRefOp = (ColumnRefOperator) SqlToScalarOperatorTranslator.translate(m.getValue(),
                    builder.getExpressionMapping(), columnRefFactory);
            generatedColumnExprOpToColumnRef.put(scalarOperator, columnRefOp);
        }
        builder.getExpressionMapping().addGeneratedColumnExprOpToColumnRef(generatedColumnExprOpToColumnRef);

        builder = filter(builder, queryBlock.getPredicate());

        List<Expr> outputExpressions = queryBlock.getOutputExpression();
        UserVariableAssignments userVariableAssignments = queryBlock.getUserVariableAssignments();
        if (userVariableAssignments != null && userVariableAssignments.isPerRow()) {
            UserVariableAssignPlanner planner = new UserVariableAssignPlanner(this, session, queryBlock);
            outputExpressions = planner.plan(builder);
            builder = planner.getBuilder();
        }

        builder = aggregate(builder, queryBlock.getGroupBy(), queryBlock.getAggregate(),
                queryBlock.getGroupingSetsList(), queryBlock.getGroupingFunctionCallExprs());
        builder = filter(builder, queryBlock.getHaving());

        List<AnalyticExpr> analyticExprList = new ArrayList<>(queryBlock.getOutputAnalytic());
        analyticExprList.addAll(queryBlock.getOrderByAnalytic());
        builder = window(builder, analyticExprList);

        if (queryBlock.hasOrderByClause()) {
            if (!queryBlock.getGroupBy().isEmpty() || !queryBlock.getAggregate().isEmpty()) {
                // requires output fields, groups and translated aggregations to be visible for queries with aggregation
                List<String> outputNames = new ArrayList<>(queryBlock.getColumnOutputNames());
                for (int i = 0; i < queryBlock.getOrderSourceExpressions().size(); ++i) {
                    outputNames.add(queryBlock.getOrderSourceExpressions().get(i).toString());
                }

                builder = projectForOrder(builder,
                        Iterables.concat(outputExpressions,
                                queryBlock.getOrderSourceExpressions(),
                                queryBlock.getOrderByAnalytic()),
                        queryBlock,
                        outputNames,
                        builder.getFieldMappings(),
                        true);

            } else {
                // requires both output and source fields to be visible if there is no aggregation or distinct
                // if there is a distinct, we still no need to project the orderSourceExpressions because it must
                // in the outputExpression.
                builder = projectForOrder(builder,
                        Iterables.concat(outputExpressions, queryBlock.getOrderByAnalytic()),
                        queryBlock,
                        queryBlock.getColumnOutputNames(),
                        builder.getFieldMappings(),
                        queryBlock.isDistinct());
            }
        }

        builder = distinct(builder, queryBlock, queryBlock.isDistinct(), outputExpressions);
        // add project to express order by expression
        builder = project(builder, Iterables.concat(queryBlock.getOrderByExpressions(), outputExpressions));
        List<ColumnRefOperator> orderByColumns = Lists.newArrayList();
        builder = sort(builder, queryBlock.getOrderBy(), orderByColumns);
        builder = limit(builder, queryBlock.getLimit());

        List<ColumnRefOperator> outputColumns = computeOutputs(builder, outputExpressions, columnRefFactory);

        // Add project operator to prune order by columns
        if (!orderByColumns.isEmpty() && !outputColumns.containsAll(orderByColumns)) {
            long limit = queryBlock.hasLimit() ? queryBlock.getLimit().getLimit() : -1;
            builder = project(builder, outputExpressions, limit);
        }

        return new LogicalPlan(builder, outputColumns, correlation);
    }

    private static List<ColumnRefOperator> computeOutputs(OptExprBuilder builder, List<Expr> outputExpressions,
                                                          ColumnRefFactory columnRefFactory) {
        List<ColumnRefOperator> outputs = new ArrayList<>();
        for (Expr expression : outputExpressions) {
            ColumnRefOperator outputColumn = builder.getExpressionMapping().get(expression);
            if (outputColumn != null) {
                outputs.add(outputColumn);
                continue;
            }

            ScalarOperator scalarOperator = SqlToScalarOperatorTranslator
                    .translate(expression, builder.getExpressionMapping(), columnRefFactory);
            if (!scalarOperator.isColumnRef()) {
                throw new StarRocksPlannerException("output expression not translate to column reference",
                        INTERNAL_ERROR);
            }
            outputs.add((ColumnRefOperator) scalarOperator);
        }
        return outputs;
    }

    private OptExprBuilder planFrom(Relation node, CTETransformerContext cteContext) {
        TransformerContext transformerContext = new TransformerContext(
                columnRefFactory, session, new ExpressionMapping(new Scope(RelationId.anonymous(), new RelationFields())),
                cteContext, mvTransformerContext);
        return new RelationTransformer(transformerContext).visit(node).getRootBuilder();
    }

    private OptExprBuilder projectForOrder(OptExprBuilder subOpt,
                                           Iterable<Expr> outputExpression,
                                           SelectRelation queryBlock,
                                           List<String> outputNames,
                                           List<ColumnRefOperator> sourceExpression,
                                           boolean withAggregation) {
        List<Integer> outputExprInOrderByScope = queryBlock.getOutputExprInOrderByScope();
        Scope scope = queryBlock.getOrderScope();
        ExpressionMapping outputTranslations = new ExpressionMapping(scope);
        keepOuterScope(subOpt, outputTranslations);
        Map<ColumnRefOperator, ScalarOperator> projections = Maps.newHashMap();
        Map<Expr, ColumnRefOperator> currentExpressionMappings = Maps.newHashMap();
        Map<ColumnRefOperator, ScalarOperator> currentConstOperators = Maps.newHashMap();
        Map<ScalarOperator, ColumnRefOperator> expressionColumns = Maps.newHashMap();
        List<Expr> outputExprList = Lists.newArrayList(outputExpression);

        int outputExprIdx = 0;
        for (Expr expression : outputExprList) {
            Map<ScalarOperator, SubqueryOperator> subqueryPlaceholders = Maps.newHashMap();
            ScalarOperator scalarOperator = SqlToScalarOperatorTranslator.translate(expression,
                    subOpt.getExpressionMapping(), columnRefFactory,
                    session, cteContext, subOpt, subqueryPlaceholders, false);
            Pair<ScalarOperator, OptExprBuilder> pair =
                    SubqueryUtils.rewriteScalarOperator(scalarOperator, subOpt, subqueryPlaceholders);
            scalarOperator = pair.first;
            subOpt = pair.second;
            ColumnRefOperator columnRefOperator =
                    getOrCreateColumnRefOperator(expression, scalarOperator, expressionColumns);
            projections.put(columnRefOperator, scalarOperator);

            if (outputExprInOrderByScope.contains(outputExprIdx)) {
                outputTranslations.put(expression, columnRefOperator);
                currentExpressionMappings.put(expression, columnRefOperator);
                TableName resolveTableName = queryBlock.getResolveTableName();
                if (expression instanceof SlotRef) {
                    resolveTableName = queryBlock.getRelation().getResolveTableName();
                }
                SlotRef alias = new SlotRef(resolveTableName, outputNames.get(outputExprIdx));
                // order by expr may reference the alias. We need put the alias into the fieldMappings or the
                // expressionToColumns.
                // if the alias not be used in the order by expr like:
                // select v1 cc, v2 cc from tbl order by v3. We just add the slotRef(cc) to columnRefOperator in the
                // expressionToColumns to ensure this projection can output v1 with alias cc, v2 with alias cc and v3.
                // We don't need to ensure the uniqueness of the alias in the fieldMappings.
                // if the alias used in the order by expr like:
                // select v1 v3, v2 cc from (select abs(v1) v1, abs(v2) v2, v3 from t0) t1 order by t1.v3.
                // order by expr t1.v3 referenced the v1 with alias v3, we need set the fieldMappings to ensure order by
                // expr can be resolved.
                if (scope.getRelationFields().resolveFields(alias).size() > 1) {
                    outputTranslations.getExpressionToColumns()
                            .put(new SlotRef(resolveTableName, outputNames.get(outputExprIdx)), columnRefOperator);
                    currentExpressionMappings.put(new SlotRef(resolveTableName, outputNames.get(outputExprIdx)),
                            columnRefOperator);
                } else {
                    outputTranslations.put(alias, columnRefOperator);
                    currentExpressionMappings.put(alias, columnRefOperator);
                }

            } else {
                outputTranslations.put(expression, columnRefOperator);
                currentExpressionMappings.put(expression, columnRefOperator);
            }
            if (scalarOperator.isConstant()) {
                currentConstOperators.put(columnRefOperator, scalarOperator);
            }
            outputExprIdx++;
        }

        //1. If there is no aggregation, there are two namespaces in orderByScope.
        //   The first layer is outputScope and the second layer is sourceScope.
        //   Here, directly set the parsed sourceExpression to the corresponding offset position
        //
        //2. If there is aggregation, other expressions (agg in orderBy and grouping key not in output)
        //   will be put into orderSourceExpressions, and they will be used as outputExpression for parsing processing.

        if (!withAggregation) {
            List<ColumnRefOperator> fieldMappings = new ArrayList<>(outputTranslations.getFieldMappings());
            for (int i = 0; i < sourceExpression.size(); ++i) {
                ColumnRefOperator columnRefOperator = sourceExpression.get(i);
                projections.put(columnRefOperator, columnRefOperator);
                // Why not use outputExprIdx, but scope.getRelationFields().size()?
                // Because the length of outputExpression and the first layer of orderByScope are not equal.
                // The specific logic is in computeAndAssignOrderScope
                fieldMappings.set(scope.getRelationFields().size() + i, columnRefOperator);
            }

            outputTranslations.setFieldMappings(fieldMappings);
        }

        outputTranslations.addExpressionToColumns(subOpt.getExpressionMapping().getExpressionToColumns());
        outputTranslations.addColumnRefToConstOperators(subOpt.getColumnRefToConstOperators());
        outputTranslations.addGeneratedColumnExprOpToColumnRef(subOpt.getGeneratedColumnExprOpToColumnRef());
        outputTranslations.addExpressionToColumns(currentExpressionMappings);
        outputTranslations.addColumnRefToConstOperators(currentConstOperators);

        LogicalProjectOperator projectOperator = new LogicalProjectOperator(projections);
        return new OptExprBuilder(projectOperator, Lists.newArrayList(subOpt), outputTranslations);
    }

    OptExprBuilder project(OptExprBuilder subOpt, Iterable<Expr> expressions) {
        return project(subOpt, expressions, -1);
    }

    /**
     * A mapping rebuilt over subOpt's scope still reaches the outer query through the scope's parents. Keep the outer
     * scope id with it, so that a later clause (such as the ORDER BY of a subquery) reports an outer column as
     * correlation instead of planning it inside the subquery.
     */
    private static void keepOuterScope(OptExprBuilder subOpt, ExpressionMapping rebuilt) {
        rebuilt.setOuterScopeRelationId(subOpt.getExpressionMapping().getOuterScopeRelationId());
    }

    private OptExprBuilder project(OptExprBuilder subOpt, Iterable<Expr> expressions, long limit) {
        ExpressionMapping outputTranslations = new ExpressionMapping(subOpt.getScope(), subOpt.getFieldMappings(),
                subOpt.getColumnRefToConstOperators());
        keepOuterScope(subOpt, outputTranslations);

        Map<ColumnRefOperator, ScalarOperator> projections = Maps.newHashMap();
        Map<Expr, ColumnRefOperator> currentExpressionMappings = Maps.newHashMap();
        Map<ColumnRefOperator, ScalarOperator> currentConstOperators = Maps.newHashMap();
        Map<ScalarOperator, ColumnRefOperator> expressionColumns = Maps.newHashMap();
        for (Expr expression : expressions) {
            Map<ScalarOperator, SubqueryOperator> subqueryPlaceholders = Maps.newHashMap();
            ScalarOperator scalarOperator = SqlToScalarOperatorTranslator.translate(expression,
                    subOpt.getExpressionMapping(), columnRefFactory,
                    session, cteContext, subOpt, subqueryPlaceholders, false);
            Pair<ScalarOperator, OptExprBuilder> pair =
                    SubqueryUtils.rewriteScalarOperator(scalarOperator, subOpt, subqueryPlaceholders);
            scalarOperator = pair.first;
            subOpt = pair.second;
            ColumnRefOperator columnRefOperator =
                    getOrCreateColumnRefOperator(expression, scalarOperator, expressionColumns);
            projections.put(columnRefOperator, scalarOperator);
            outputTranslations.put(expression, columnRefOperator);
            currentExpressionMappings.put(expression, columnRefOperator);
            if (scalarOperator.isConstant()) {
                currentConstOperators.put(columnRefOperator, scalarOperator);
            }
        }

        outputTranslations.addExpressionToColumns(subOpt.getExpressionMapping().getExpressionToColumns());
        outputTranslations.addColumnRefToConstOperators(subOpt.getColumnRefToConstOperators());
        outputTranslations.addGeneratedColumnExprOpToColumnRef(subOpt.getGeneratedColumnExprOpToColumnRef());
        outputTranslations.addExpressionToColumns(currentExpressionMappings);
        outputTranslations.addColumnRefToConstOperators(currentConstOperators);

        LogicalProjectOperator projectOperator = new LogicalProjectOperator(projections, limit);
        return new OptExprBuilder(projectOperator, Lists.newArrayList(subOpt), outputTranslations);
    }

    private OptExprBuilder filter(OptExprBuilder subOpt, Expr predicate) {
        if (predicate == null) {
            return subOpt;
        }

        Map<ScalarOperator, SubqueryOperator> subqueryPlaceholders = Maps.newHashMap();
        ScalarOperator scalarPredicate = SqlToScalarOperatorTranslator.translate(predicate,
                subOpt.getExpressionMapping(), correlation, columnRefFactory,
                session, cteContext, subOpt, subqueryPlaceholders, true);

        Pair<ScalarOperator, OptExprBuilder> pair =
                SubqueryUtils.rewriteScalarOperator(scalarPredicate, subOpt, subqueryPlaceholders);
        scalarPredicate = pair.first;
        subOpt = pair.second;

        if (scalarPredicate == null) {
            return subOpt;
        }

        LogicalFilterOperator filterOperator = new LogicalFilterOperator(scalarPredicate);
        return subOpt.withNewRoot(filterOperator);
    }

    OptExprBuilder window(OptExprBuilder subOpt, List<AnalyticExpr> window) {
        if (window.isEmpty()) {
            return subOpt;
        }

        /*
         * Build ProjectOperator of partition expression and order by expression in window function.
         */
        List<Expr> projectExpressions = new ArrayList<>();
        for (AnalyticExpr analyticExpr : window) {
            projectExpressions.addAll(analyticExpr.getPartitionExprs());
            projectExpressions.addAll(analyticExpr.getOrderByElements()
                    .stream().map(OrderByElement::getExpr).collect(Collectors.toList()));
        }

        // PARTITION BY/ORDER BY of a window may contain subqueries. They have to be turned into Apply
        // operators before the expressions below are translated, because that translation has no
        // OptExprBuilder to plan them with: a scalar subquery would become a SubqueryOperator which no rule
        // ever eliminates (and the FE would end up serializing a TExprNode without a node_type), and an
        // IN/EXISTS subquery would dereference the null builder.
        subOpt = windowSubquery(subOpt, projectExpressions);
        rejectOuterColumns(window, projectExpressions, subOpt.getExpressionMapping());

        final ExpressionMapping expressionMapping = subOpt.getExpressionMapping();
        boolean allColumnRef = true;
        Map<Expr, ColumnRefOperator> tempMapping = new HashMap<>();
        for (Expr expression : projectExpressions) {
            // A window key of a subquery that reads an outer-query column would be planned as a column the window
            // input never produces; like the SELECT list, only the WHERE clause of a subquery may be correlated.
            List<ColumnRefOperator> correlation = new ArrayList<>();
            ScalarOperator operator = SqlToScalarOperatorTranslator.translate(expression, expressionMapping,
                    correlation, columnRefFactory);
            if (!correlation.isEmpty()) {
                throw unsupportedException("Only support use correlated columns in the where clause of subqueries");
            }
            if (!operator.isColumnRef()) {
                allColumnRef = false;
            } else {
                tempMapping.put(expression, (ColumnRefOperator) operator);
            }
        }
        if (allColumnRef) {
            expressionMapping.getExpressionToColumns().putAll(tempMapping);
        }

        /*
         * If there is no expression calculate in partition and order by,
         * there is no need to add ProjectOperator here
         */
        if (!allColumnRef) {
            ExpressionMapping outputTranslations = new ExpressionMapping(subOpt.getScope());
            keepOuterScope(subOpt, outputTranslations);
            List<ColumnRefOperator> fieldMappings = new ArrayList<>();
            Map<ColumnRefOperator, ScalarOperator> projections = Maps.newHashMap();

            for (ColumnRefOperator expression : subOpt.getFieldMappings()) {
                ColumnRefOperator variable =
                        columnRefFactory.create(expression, expression.getType(), expression.isNullable());
                projections.put(variable, expression);
                fieldMappings.add(variable);
            }
            outputTranslations.setFieldMappings(fieldMappings);

            // child output expressions
            for (Expr expression : subOpt.getExpressionMapping().getAllExpressions()) {
                ColumnRefOperator columnRef = findOrCreateColumnRefForExpr(expression,
                        subOpt.getExpressionMapping(), projections, columnRefFactory);
                outputTranslations.put(expression, columnRef);
            }

            for (Expr expression : projectExpressions) {
                ColumnRefOperator columnRef = findOrCreateColumnRefForExpr(expression,
                        subOpt.getExpressionMapping(), projections, columnRefFactory);
                outputTranslations.put(expression, columnRef);
            }

            LogicalProjectOperator projectOperator = new LogicalProjectOperator(projections);
            subOpt.setExpressionMapping(outputTranslations);
            subOpt = subOpt.withNewRoot(projectOperator);
        }

        /*
         * If necessary, rewrites the analytic function, window, and/or order-by elements
         * into a standard format for the purpose of simpler backend execution
         */
        List<WindowTransformer.WindowOperator> windowOperators = new ArrayList<>();
        for (AnalyticExpr analyticExpr : window) {
            WindowTransformer.WindowOperator rewriteOperator = WindowTransformer.standardize(analyticExpr);
            if (windowOperators.contains(rewriteOperator)) {
                WindowTransformer.WindowOperator windowOperator =
                        windowOperators.get(windowOperators.indexOf(rewriteOperator));
                if (rewriteOperator.isSkewed()) {
                    windowOperator.setSkewed();
                }
                if (rewriteOperator.getSkewColumn() != null) {
                    windowOperator.setSkewColumn(rewriteOperator.getSkewColumn());
                    windowOperator.setSkewValues(rewriteOperator.getSkewValues());
                }
                if (rewriteOperator.isForceMergeSort()) {
                    windowOperator.setForceMergeSort();
                }
                windowOperator.addFunction(analyticExpr, rewriteOperator);
            } else {
                windowOperators.add(rewriteOperator);
            }
        }

        List<LogicalWindowOperator> logicalWindowOperators =
                WindowTransformer.reorderWindowOperator(windowOperators, columnRefFactory, subOpt);
        for (LogicalWindowOperator logicalWindowOperator : logicalWindowOperators) {
            subOpt = subOpt.withNewRoot(logicalWindowOperator);
        }

        return subOpt;
    }

    /**
     * An outer column in a window function (its arguments, PARTITION BY or ORDER BY) is correlation, which a
     * subquery supports only in its WHERE clause. The window translations do not collect correlation and would
     * plan such a column inside the subquery, which never produces it, so reject it here.
     */
    private void rejectOuterColumns(List<AnalyticExpr> window, List<Expr> partitionAndOrderExpressions,
                                    ExpressionMapping expressionMapping) {
        List<ColumnRefOperator> correlation = new ArrayList<>();
        for (Expr expression : Iterables.concat(window, partitionAndOrderExpressions)) {
            SqlToScalarOperatorTranslator.translate(expression, expressionMapping, correlation, columnRefFactory);
        }
        if (!correlation.isEmpty()) {
            throw unsupportedException("Only support use correlated columns in the where clause of subqueries");
        }
    }

    /**
     * Plan every subquery used by a window's PARTITION BY/ORDER BY expressions into an Apply operator on top of
     * subOpt, and record the resulting column reference in the expression mapping so that any later translation of
     * the enclosing expression resolves it to that column instead of building a new SubqueryOperator.
     */
    private OptExprBuilder windowSubquery(OptExprBuilder subOpt, List<Expr> projectExpressions) {
        for (Expr expression : projectExpressions) {
            subOpt = windowSubquery(subOpt, expression);
        }
        return subOpt;
    }

    private OptExprBuilder windowSubquery(OptExprBuilder subOpt, Expr expression) {
        if (subOpt.getExpressionMapping().get(expression) != null) {
            return subOpt;
        }

        // Only the expression that consumes a subquery as a whole can be planned: a quantified/existential
        // predicate becomes the Apply itself, so translating its Subquery child on its own would both lose the
        // predicate and turn a multi-row subquery into a scalar one. Anything else is descended into, so that a
        // subquery buried in e.g. abs((select ...)) still gets planned.
        if (!ownsSubquery(expression)) {
            for (Expr child : expression.getChildren()) {
                subOpt = windowSubquery(subOpt, child);
            }
            return subOpt;
        }

        Map<ScalarOperator, SubqueryOperator> subqueryPlaceholders = Maps.newHashMap();
        ScalarOperator scalarOperator = SqlToScalarOperatorTranslator.translate(expression,
                subOpt.getExpressionMapping(), columnRefFactory, session, cteContext, subOpt,
                subqueryPlaceholders, false);
        Pair<ScalarOperator, OptExprBuilder> pair =
                SubqueryUtils.rewriteScalarOperator(scalarOperator, subOpt, subqueryPlaceholders);
        subOpt = pair.second;
        if (!pair.first.isColumnRef()) {
            throw new StarRocksPlannerException(
                    "subquery in window partition by/order by is not supported", INTERNAL_ERROR);
        }
        subOpt.getExpressionMapping().put(expression, (ColumnRefOperator) pair.first);
        return subOpt;
    }

    /**
     * Whether the expression is the one SqlToScalarOperatorTranslator turns into an Apply, i.e. the ones whose
     * visitor needs a non-null OptExprBuilder. Everything else treats a subquery as an ordinary child.
     */
    private static boolean ownsSubquery(Expr expression) {
        if (expression instanceof Subquery) {
            return true;
        } else if (expression instanceof ExistsPredicate) {
            return expression.getChild(0) instanceof Subquery;
        } else if (expression instanceof MultiInPredicate) {
            MultiInPredicate predicate = (MultiInPredicate) expression;
            return predicate.getChild(predicate.getNumberOfColumns()) instanceof Subquery;
        } else if (expression instanceof InPredicate) {
            return expression.getChild(1) instanceof Subquery;
        }
        return false;
    }

    private OptExprBuilder limit(OptExprBuilder subOpt, LimitElement limit) {
        if (limit == null) {
            return subOpt;
        }
        LogicalLimitOperator limitOperator = LogicalLimitOperator.init(limit.getLimit(), limit.getOffset());
        return subOpt.withNewRoot(limitOperator);
    }

    public OptExprBuilder aggregate(OptExprBuilder subOpt,
                                     List<Expr> groupByExpressions, List<FunctionCallExpr> aggregates,
                                     List<List<Expr>> groupingSetsList, List<Expr> groupingFunctionCallExprs) {
        if (aggregates.isEmpty() && groupByExpressions.isEmpty() && groupingFunctionCallExprs.isEmpty()) {
            return subOpt;
        }

        // handle aggregate function use grouping set columns, use clone column replace original column
        // e.g:
        // before: select sum(a) from xx group by rollup(a);
        // after: select sum(clone(a)) from xx group by rollup(a);
        List<FunctionCallExpr> copyAggregates;
        if (groupingSetsList != null) {
            copyAggregates = aggregates.stream().map(e -> (FunctionCallExpr) e.clone())
                    .collect(Collectors.toList());
            for (Expr groupBy : groupByExpressions) {
                copyAggregates.replaceAll(
                        root -> (FunctionCallExpr) replaceExprBottomUp(root, groupBy, new CloneExpr(groupBy)));
            }
        } else {
            copyAggregates = aggregates;
        }

        ImmutableList.Builder<Expr> arguments = ImmutableList.builder();
        copyAggregates.stream().filter(f -> !f.getParams().isStar())
                .map(TreeNode::getChildren).flatMap(List::stream)
                .filter(e -> !(e.isConstant())).forEach(arguments::add);

        Iterable<Expr> inputs = Iterables.concat(groupByExpressions, arguments.build());

        if (!Iterables.isEmpty(inputs)) {
            subOpt = project(subOpt, inputs);
        }
        ExpressionMapping groupingTranslations =
                new ExpressionMapping(subOpt.getScope(), subOpt.getFieldMappings(),
                        subOpt.getColumnRefToConstOperators());
        keepOuterScope(subOpt, groupingTranslations);

        List<ColumnRefOperator> groupByColumnRefs = new ArrayList<>();

        boolean groupAllConst = groupByExpressions.stream().allMatch(Expr::isConstant);

        for (Expr groupingItem : groupByExpressions) {
            //Grouping columns save one least
            //Grouping set type aggregation cannot delete constant aggregation columns
            if (groupingItem.isConstant() && !(groupAllConst && groupByColumnRefs.isEmpty()) &&
                    groupingSetsList == null) {
                continue;
            }

            ScalarOperator groupingKey =
                    SqlToScalarOperatorTranslator.translate(groupingItem, subOpt.getExpressionMapping(),
                            columnRefFactory);
            ColumnRefOperator colRef = (ColumnRefOperator) groupingKey;

            //remove repeated grouping expr, such as group by v1, v1
            if (!groupByColumnRefs.contains(colRef)) {
                groupByColumnRefs.add(colRef);
            }

            groupingTranslations.put(groupingItem, colRef);
        }

        Map<ColumnRefOperator, CallOperator> aggregationsMap = Maps.newHashMap();
        for (int i = 0; i < aggregates.size(); i++) {
            FunctionCallExpr copyAggregate = copyAggregates.get(i);
            ScalarOperator aggCallOperator =
                    SqlToScalarOperatorTranslator.translate(copyAggregate, subOpt.getExpressionMapping(), columnRefFactory);
            CallOperator aggOperator = (CallOperator) aggCallOperator;

            ColumnRefOperator colRef =
                    columnRefFactory.create(aggOperator.getFnName(), copyAggregate.getType(), copyAggregate.isNullable());
            aggregationsMap.put(colRef, aggOperator);

            // the output key -> value pair must use the original aggregate expr as key, because
            // the top node may ref the original aggregate expr
            groupingTranslations.put(aggregates.get(i), colRef);

            // For any_value() wrapping a non-GROUP-BY column (generated when ONLY_FULL_GROUP_BY is off),
            // also map the underlying column's field to the any_value output. This allows correlated
            // subqueries to resolve outer non-GROUP-BY column references through the aggregate.
            if (FunctionSet.ANY_VALUE.equals(aggOperator.getFnName())
                    && aggregates.get(i).getChildren().size() == 1
                    && aggregates.get(i).getChild(0) instanceof SlotRef) {
                SlotRef childSlot = (SlotRef) aggregates.get(i).getChild(0);
                ScalarOperator childOp = SqlToScalarOperatorTranslator.translate(
                        childSlot, subOpt.getExpressionMapping(), columnRefFactory);
                if (childOp instanceof ColumnRefOperator && !groupByColumnRefs.contains(childOp)) {
                    groupingTranslations.put(childSlot, colRef);
                }
            }
        }

        if (groupingSetsList == null) {
            for (Expr groupingFunction : groupingFunctionCallExprs) {
                ColumnRefOperator grouping = columnRefFactory.create(GROUPING, IntegerType.BIGINT, false);
                groupingTranslations.put(groupingFunction, grouping);
                groupingTranslations.putConstOperator(grouping, ConstantOperator.createBigint(0));
            }

            if (!groupingFunctionCallExprs.isEmpty() && groupByColumnRefs.isEmpty() && aggregationsMap.isEmpty()) {
                CallOperator countRows = SubqueryUtils.createCountRowsOperator();
                ColumnRefOperator countRowsRef =
                        columnRefFactory.create(countRows.getFnName(), countRows.getType(), countRows.isNullable());
                aggregationsMap.put(countRowsRef, countRows);
            }
        }

        //Add repeatOperator to support grouping sets
        if (groupingSetsList != null) {
            /*
             * repeatOutput is used to record the output column of repeatOperator,
             * this output column only represents the generated grouping_id column
             */
            List<ColumnRefOperator> repeatOutput = new ArrayList<>();

            /*
             * groupingIdsBitSets is used to record the complete grouping_id,
             * which contains all the group by columns.
             * groupingIds is converted by groupingIdsBitSets
             */
            ArrayList<BitSet> groupingIdsBitSets = new ArrayList<>();
            List<List<Long>> groupingIds = new ArrayList<>();

            /*
             * repeatColumnRefList is used to record the column reference
             * that needs to be repeatedly calculated.
             * This column reference is come from the child of repeat operator
             */
            List<List<ColumnRefOperator>> repeatColumnRefList = new ArrayList<>();

            for (List<Expr> grouping : groupingSetsList) {
                List<ColumnRefOperator> repeatColumnRef = new ArrayList<>();
                BitSet groupingIdBitSet = new BitSet(groupByColumnRefs.size());
                groupingIdBitSet.set(0, groupByExpressions.size(), true);

                for (Expr groupingField : grouping) {
                    ColumnRefOperator groupingKey = (ColumnRefOperator) SqlToScalarOperatorTranslator.translate(
                            groupingField, subOpt.getExpressionMapping(), columnRefFactory);
                    // A grouping set may name the same column more than once, e.g. ROLLUP(a, b, a) expands
                    // to the set (a, b, a), which groups exactly like (a, b). Record each key once: the
                    // grouping-sets-to-union-all rewrite turns this list into an aggregation's group-by keys,
                    // and a duplicated key there makes the FE emit one output slot fewer than group-by
                    // expressions, which the BE then dereferences out of bounds.
                    if (!repeatColumnRef.contains(groupingKey)) {
                        repeatColumnRef.add(groupingKey);
                    }
                    if (groupByColumnRefs.contains(groupingKey)) {
                        groupingIdBitSet.set(groupByColumnRefs.indexOf(groupingKey), false);
                    }
                }

                groupingIdsBitSets.add(groupingIdBitSet);
                repeatColumnRefList.add(repeatColumnRef);
            }

            //Build grouping_id(all grouping columns)
            ColumnRefOperator grouping = columnRefFactory.create(GROUPING_ID, IntegerType.BIGINT, false);
            List<Long> groupingID = new ArrayList<>();
            for (BitSet bitSet : groupingIdsBitSets) {
                long gid = Utils.convertBitSetToLong(bitSet, groupByColumnRefs.size());

                // Under normal circumstances, grouping_id is unlikely to be duplicated,
                // but if there are duplicate columns in grouping sets, the grouping_id of the two columns may be the same,
                // eg: grouping sets((v1), (v1))
                // causing the data to be aggregated in advance.
                // So add pow here to ensure that the grouping_id is not repeated, to ensure that the data will not be aggregated in advance
                while (groupingID.contains(gid)) {
                    gid += (1L << groupByColumnRefs.size());
                }
                groupingID.add(gid);
            }
            groupingIds.add(groupingID);
            groupByColumnRefs.add(grouping);
            repeatOutput.add(grouping);

            //Build grouping function in select item
            Map<ColumnRefOperator, List<ColumnRefOperator>> groupingFnArgs = Maps.newHashMap();
            for (Expr groupingFunction : groupingFunctionCallExprs) {
                grouping = columnRefFactory.create(GROUPING, IntegerType.BIGINT, false);
                List<ColumnRefOperator> fnArgs = Lists.newArrayList();

                ArrayList<BitSet> tempGroupingIdsBitSets = new ArrayList<>();
                for (int i = 0; i < repeatColumnRefList.size(); ++i) {
                    tempGroupingIdsBitSets.add(new BitSet(groupingFunction.getChildren().size()));
                }

                for (int childIdx = 0; childIdx < groupingFunction.getChildren().size(); ++childIdx) {
                    Expr expr = groupingFunction.getChild(childIdx);

                    ColumnRefOperator groupingKey = (ColumnRefOperator) SqlToScalarOperatorTranslator
                            .translate(expr, subOpt.getExpressionMapping(), columnRefFactory);
                    fnArgs.add(groupingKey);
                    for (List<ColumnRefOperator> repeatColumns : repeatColumnRefList) {
                        if (repeatColumns.contains(groupingKey)) {
                            for (int repeatColIdx = 0; repeatColIdx < repeatColumnRefList.size(); ++repeatColIdx) {
                                tempGroupingIdsBitSets.get(repeatColIdx).set(childIdx,
                                        groupingIdsBitSets.get(repeatColIdx)
                                                .get(groupByColumnRefs.indexOf(groupingKey)));
                            }
                        }
                    }
                }
                groupingTranslations.put(groupingFunction, grouping);

                groupingIds.add(tempGroupingIdsBitSets.stream().map(bitset ->
                                Utils.convertBitSetToLong(bitset, groupingFunction.getChildren().size()))
                        .collect(Collectors.toList()));
                groupByColumnRefs.add(grouping);
                repeatOutput.add(grouping);
                groupingFnArgs.put(grouping, fnArgs);
            }

            LogicalRepeatOperator repeatOperator =
                    new LogicalRepeatOperator(repeatOutput, repeatColumnRefList, groupingIds, groupingFnArgs);

            // constant group-by column in grouping-set should not propagate upwards, since repeat operator
            // would output NULL values for this constant group-by column and projection operator upon
            // aggregate operator would substitute this values with constant values mistakenly, so NULL values
            // is eliminated.
            groupByColumnRefs.forEach(groupByCol ->
                    groupingTranslations.getColumnRefToConstOperators().remove(groupByCol));
            subOpt = new OptExprBuilder(repeatOperator, Lists.newArrayList(subOpt), groupingTranslations);
        }

        return new OptExprBuilder(
                new LogicalAggregationOperator(AggType.GLOBAL, groupByColumnRefs, aggregationsMap),
                Lists.newArrayList(subOpt), groupingTranslations);
    }

    private Expr replaceExprBottomUp(Expr root, Expr pattern, Expr replace) {
        if (root.getChildren().size() > 0) {
            for (int i = 0; i < root.getChildren().size(); i++) {
                Expr result = replaceExprBottomUp(root.getChild(i), pattern, replace);
                root.setChild(i, result);
            }
        }

        if (root.equals(pattern)) {
            return replace;
        }
        return root;
    }

    private OptExprBuilder sort(OptExprBuilder subOpt, List<OrderByElement> orderByExpressions,
                                List<ColumnRefOperator> orderByColumns) {
        if (orderByExpressions.isEmpty()) {
            return subOpt;
        }

        List<Ordering> orderings = new ArrayList<>();
        for (OrderByElement item : orderByExpressions) {
            if (ExprUtils.isLiteral(item.getExpr())) {
                continue;
            }
            ColumnRefOperator column =
                    (ColumnRefOperator) SqlToScalarOperatorTranslator.translate(item.getExpr(),
                            subOpt.getExpressionMapping(), columnRefFactory);
            Ordering ordering = new Ordering(column, item.getIsAsc(),
                    OrderByElement.nullsFirst(item.getNullsFirstParam()));
            if (!orderByColumns.contains(column)) {
                orderings.add(ordering);
                orderByColumns.add(column);
            }
        }

        if (orderByColumns.isEmpty()) {
            return subOpt;
        }

        LogicalTopNOperator sortOperator = new LogicalTopNOperator(orderings);

        return subOpt.withNewRoot(sortOperator);
    }

    private OptExprBuilder distinct(OptExprBuilder subOpt, SelectRelation queryBlock,
                                    boolean isDistinct, List<Expr> outputExpressions) {
        if (isDistinct) {
            // Add project before DISTINCT to express select item
            subOpt = project(subOpt, outputExpressions);

            // For duplicated output expressions under DISTINCT, bind their aliases to a single canonical column
            // to keep ORDER BY keys consistent with DISTINCT output.
            List<String> outputNames = queryBlock.getColumnOutputNames();
            Map<Expr, Integer> outputExprCounts = Maps.newHashMap();
            for (Expr expr : outputExpressions) {
                outputExprCounts.put(expr, outputExprCounts.getOrDefault(expr, 0) + 1);
            }
            for (int i = 0; i < outputExpressions.size() && i < outputNames.size(); i++) {
                Expr expr = outputExpressions.get(i);
                if (outputExprCounts.getOrDefault(expr, 0) <= 1) {
                    continue;
                }
                ColumnRefOperator canonicalColumn = (ColumnRefOperator) SqlToScalarOperatorTranslator
                        .translate(expr, subOpt.getExpressionMapping(), columnRefFactory);

                TableName resolveTableName = queryBlock.getResolveTableName();
                if (expr instanceof SlotRef) {
                    resolveTableName = queryBlock.getRelation().getResolveTableName();
                }
                SlotRef qualifiedAlias = new SlotRef(resolveTableName, outputNames.get(i));
                SlotRef unqualifiedAlias = new SlotRef(null, outputNames.get(i));
                subOpt.getExpressionMapping().getExpressionToColumns().put(unqualifiedAlias, canonicalColumn);
                subOpt.getExpressionMapping().getExpressionToColumns().put(qualifiedAlias, canonicalColumn);
            }

            List<ColumnRefOperator> groupByColumns = Lists.newArrayList();
            for (Expr expr : outputExpressions) {
                ColumnRefOperator column = (ColumnRefOperator) SqlToScalarOperatorTranslator
                        .translate(expr, subOpt.getExpressionMapping(), columnRefFactory);
                if (!groupByColumns.contains(column)) {
                    groupByColumns.add(column);
                }
            }
            return subOpt.withNewRoot(
                    new LogicalAggregationOperator(AggType.GLOBAL, groupByColumns, new HashMap<>()));
        } else {
            return subOpt;
        }
    }

    // A variable expression that repeats in a projection reuses the column of its first occurrence.
    // |expressionColumns| maps each variable expression of the projection so far to its column; finding the
    // column by hash keeps a projection of N expressions linear, where scanning the projection's expressions for
    // each one made it quadratic (5,000 JSON path functions spent about 1.6 s here).
    private ColumnRefOperator getOrCreateColumnRefOperator(Expr expression, ScalarOperator scalarOperator,
                                                           Map<ScalarOperator, ColumnRefOperator> expressionColumns) {
        if (scalarOperator.isColumnRef()) {
            return (ColumnRefOperator) scalarOperator;
        }
        if (!scalarOperator.isVariable()) {
            return columnRefFactory.create(expression, expression.getType(), scalarOperator.isNullable());
        }
        return expressionColumns.computeIfAbsent(scalarOperator,
                op -> columnRefFactory.create(expression, expression.getType(), op.isNullable()));
    }
}
