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

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Streams;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.DistributionInfo;
import com.starrocks.catalog.DistributionInfo.DistributionInfoType;
import com.starrocks.catalog.EsTable;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.HashDistributionInfo;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.JDBCTable;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PartitionNames;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableFunction;
import com.starrocks.catalog.View;
import com.starrocks.common.Pair;
import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.connector.ConnectorTableVersion;
import com.starrocks.connector.metadata.MetadataTable;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.AnalyzerUtils;
import com.starrocks.sql.analyzer.Field;
import com.starrocks.sql.analyzer.FieldId;
import com.starrocks.sql.analyzer.QueryPeriodResolver;
import com.starrocks.sql.analyzer.RelationFields;
import com.starrocks.sql.analyzer.RelationId;
import com.starrocks.sql.analyzer.Scope;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.AstVisitorExtendInterface;
import com.starrocks.sql.ast.CTERelation;
import com.starrocks.sql.ast.ExceptRelation;
import com.starrocks.sql.ast.FileTableFunctionRelation;
import com.starrocks.sql.ast.IntersectRelation;
import com.starrocks.sql.ast.JoinOperator;
import com.starrocks.sql.ast.JoinRelation;
import com.starrocks.sql.ast.NormalizedTableFunctionRelation;
import com.starrocks.sql.ast.OrderByElement;
import com.starrocks.sql.ast.PivotAggregation;
import com.starrocks.sql.ast.PivotRelation;
import com.starrocks.sql.ast.QueryPeriod;
import com.starrocks.sql.ast.QueryRelation;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.Relation;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.SetOperationRelation;
import com.starrocks.sql.ast.SetQualifier;
import com.starrocks.sql.ast.SubqueryRelation;
import com.starrocks.sql.ast.TableFunctionRelation;
import com.starrocks.sql.ast.TableRelation;
import com.starrocks.sql.ast.UnionRelation;
import com.starrocks.sql.ast.ValuesRelation;
import com.starrocks.sql.ast.ViewRelation;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprToSql;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.InPredicate;
import com.starrocks.sql.ast.expression.LimitElement;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.Subquery;
import com.starrocks.sql.common.ErrorType;
import com.starrocks.sql.common.MetaUtils;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.common.TypeManager;
import com.starrocks.sql.optimizer.JoinHelper;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.SubqueryUtils;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.base.DistributionCol;
import com.starrocks.sql.optimizer.base.DistributionSpec;
import com.starrocks.sql.optimizer.base.DistributionSpecHelper;
import com.starrocks.sql.optimizer.base.EquivalentDescriptor;
import com.starrocks.sql.optimizer.base.HashDistributionDesc;
import com.starrocks.sql.optimizer.base.Ordering;
import com.starrocks.sql.optimizer.base.QueryGroupDistributionSpec;
import com.starrocks.sql.optimizer.base.RangeDistributionSpec;
import com.starrocks.sql.optimizer.operator.AggType;
import com.starrocks.sql.optimizer.operator.Operator;
import com.starrocks.sql.optimizer.operator.Projection;
import com.starrocks.sql.optimizer.operator.logical.LogicalAggregationOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalApplyOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalAssertOneRowOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalBenchmarkScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalCTEAnchorOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalCTEConsumeOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalCTEProduceOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalCacheStatsScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalDeltaLakeScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalEsScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalExceptOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalFileScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalFilterOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalFlussScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalHiveScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalHudiScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalIcebergScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalIntersectOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalJDBCScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalJoinOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalKuduScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalLanceScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalLimitOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalMetaScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalMetadataScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalMysqlScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalOdpsScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalOlapScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalPaimonScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalProjectOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalSchemaScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalTableFunctionOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalTableFunctionTableScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalTopNOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalUnionOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalValuesOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalViewScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.operator.scalar.SubqueryOperator;
import com.starrocks.sql.optimizer.rewrite.ScalarOperatorRewriter;
import com.starrocks.sql.optimizer.rewrite.scalar.ReduceCastRule;
import com.starrocks.sql.optimizer.rule.transformation.materialization.rule.TextMatchBasedRewriteRule;
import com.starrocks.type.Type;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.tuple.Triple;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import static com.starrocks.server.CatalogMgr.ResourceMappingCatalog.isResourceMappingCatalog;
import static com.starrocks.sql.ast.CTERelation.CTEMaterializationHint.MATERIALIZED;
import static com.starrocks.sql.common.ErrorType.INTERNAL_ERROR;
import static com.starrocks.sql.common.UnsupportedException.unsupportedException;
import static com.starrocks.sql.parser.ErrorMsgProxy.PARSER_ERROR_MSG;

public class RelationTransformer implements AstVisitorExtendInterface<LogicalPlan, ExpressionMapping> {
    private static final Logger LOG = LogManager.getLogger(RelationTransformer.class);

    private final ColumnRefFactory columnRefFactory;
    private final ConnectContext session;

    private final ExpressionMapping outer;
    private final CTETransformerContext cteContext;
    private final List<ColumnRefOperator> correlation = new ArrayList<>();
    private final MVTransformerContext mvTransformerContext;

    public RelationTransformer(ColumnRefFactory columnRefFactory, ConnectContext session) {
        this(columnRefFactory, session,
                new ExpressionMapping(new Scope(RelationId.anonymous(), new RelationFields())),
                new CTETransformerContext(session.getSessionVariable().getCboCTEMaxLimit()),
                new MVTransformerContext(session, true));
    }

    public RelationTransformer(ColumnRefFactory columnRefFactory, ConnectContext session, ExpressionMapping outer,
                               CTETransformerContext cteContext, MVTransformerContext mvTransformerContext) {
        this(new TransformerContext(columnRefFactory, session, outer, cteContext, mvTransformerContext));
    }

    public RelationTransformer(TransformerContext context) {
        this.columnRefFactory = context.getColumnRefFactory();
        this.session = context.getSession();
        this.outer = context.getOuter();
        this.cteContext = context.getCteContext();
        this.mvTransformerContext = context.getMVTransformerContext();
    }

    // transform relation to plan with session variable sql_select_limit
    // only top relation need set limit, transform method used by CTE/Subquery/Insert
    public LogicalPlan transformWithSelectLimit(Relation relation) {
        LogicalPlan plan = transform(relation);
        OptExprBuilder root = plan.getRootBuilder();
        // Set limit if user set sql_select_limit.
        long selectLimit = ConnectContext.get().getSessionVariable().getSqlSelectLimit();
        if (!root.getRoot().getOp().hasLimit() && selectLimit != SessionVariable.DEFAULT_SELECT_LIMIT) {
            LogicalLimitOperator limitOperator = LogicalLimitOperator.init(selectLimit);
            root = root.withNewRoot(limitOperator);
            return new LogicalPlan(root, plan.getOutputColumn(), plan.getCorrelation());
        }

        return plan;
    }

    // transform relation without considering the sql_select_limit
    public LogicalPlan transform(Relation relation) {
        if (relation instanceof QueryRelation && !((QueryRelation) relation).getCteRelations().isEmpty()) {
            QueryRelation queryRelation = (QueryRelation) relation;
            if (queryRelation.getCteRelations().stream().noneMatch(c -> c.getRefs() > 1
                    || c.getMaterializationHint() == MATERIALIZED)) {
                return visit(relation);
            }

            OptExprBuilder optExprBuilder;
            Pair<OptExprBuilder, OptExprBuilder> cteRootAndMostDeepAnchor = buildCTEAnchorAndProducer(queryRelation);
            if (cteRootAndMostDeepAnchor.first == null || cteRootAndMostDeepAnchor.second == null) {
                return visit(relation);
            }
            optExprBuilder = cteRootAndMostDeepAnchor.first;
            LogicalPlan logicalPlan = visit(relation);
            cteRootAndMostDeepAnchor.second.addChild(logicalPlan.getRootBuilder());
            return new LogicalPlan(optExprBuilder, logicalPlan.getOutputColumn(), logicalPlan.getCorrelation());
        } else {
            return visit(relation);
        }
    }

    Pair<OptExprBuilder, OptExprBuilder> buildCTEAnchorAndProducer(QueryRelation node) {
        OptExprBuilder root = null;
        OptExprBuilder anchorOptBuilder = null;
        for (CTERelation cteRelation : node.getCteRelations()) {
            boolean shouldInline = switch (cteRelation.getMaterializationHint()) {
                case NOT_MATERIALIZED -> true;
                case MATERIALIZED -> false;
                // isForceInline() flips once the number of distinct reused CTE moulds exceeds the
                // limit, and it stays true because the mould map only grows. A CTE that was already
                // registered (decided to be reused) must keep being re-anchored in every duplicated
                // copy of an enclosing CTE's definition; otherwise later copies would emit consumes
                // referencing its id with no matching anchor in that copy (orphan consume ->
                // "no executable plan"). Only brand-new moulds encountered past the limit are inlined.
                case NONE -> cteRelation.getRefs() <= 1
                        || (cteContext.isForceInline() && !cteContext.hasRegisteredCte(cteRelation.getCteMouldId()));
            };
            if (shouldInline) {
                continue;
            }

            int cteId = cteContext.registerCte(cteRelation.getCteMouldId());
            if (cteRelation.getMaterializationHint() == MATERIALIZED) {
                cteContext.addForceCTE(cteId);
            }
            LogicalCTEAnchorOperator anchorOperator = new LogicalCTEAnchorOperator(cteId);
            LogicalCTEProduceOperator produceOperator = new LogicalCTEProduceOperator(cteId);
            LogicalPlan producerPlan =
                    new RelationTransformer(columnRefFactory, session,
                            new ExpressionMapping(new Scope(RelationId.anonymous(), new RelationFields())),
                            cteContext, mvTransformerContext).transform(cteRelation.getCteQueryStatement().getQueryRelation());
            registerTextMatchCandidate(producerPlan.getRoot().getOp(), cteRelation.getCteQueryStatement());
            OptExprBuilder produceOptBuilder =
                    new OptExprBuilder(produceOperator, Lists.newArrayList(producerPlan.getRootBuilder()),
                            producerPlan.getRootBuilder().getExpressionMapping());

            List<LogicalCTEAnchorOperator> childCteList = Lists.newArrayList();
            Utils.extractOperator(produceOptBuilder.getRoot(), childCteList, op -> op instanceof LogicalCTEAnchorOperator);
            int producerNodeCount = 0;
            boolean noNestedCTE = childCteList.isEmpty();
            if (noNestedCTE) {
                producerNodeCount = Utils.countOptExpressionNodes(produceOptBuilder.getRoot());
            }

            cteContext.recordCteNodeCount(cteId, producerNodeCount);

            OptExprBuilder newAnchorOptBuilder = new OptExprBuilder(anchorOperator,
                    Lists.newArrayList(produceOptBuilder), null);

            if (anchorOptBuilder != null) {
                anchorOptBuilder.addChild(newAnchorOptBuilder);
            } else {
                root = newAnchorOptBuilder;
            }
            anchorOptBuilder = newAnchorOptBuilder;

            cteContext.getCteExpressions().put(cteId, new ExpressionMapping(
                    new Scope(RelationId.of(
                            cteRelation.getCteQueryStatement().getQueryRelation()),
                            cteRelation.getRelationFields()),
                    producerPlan.getOutputColumn()));
        }

        return new Pair<>(root, anchorOptBuilder);
    }

    @Override
    public LogicalPlan visitQueryStatement(QueryStatement node, ExpressionMapping context) {
        return visit(node.getQueryRelation());
    }

    @Override
    public LogicalPlan visitSelect(SelectRelation node, ExpressionMapping context) {
        QueryTransformer queryTransformer = new QueryTransformer(columnRefFactory, session, cteContext,
                mvTransformerContext);
        LogicalPlan logicalPlan = queryTransformer.plan(node, outer);
        return logicalPlan;
    }

    @Override
    public LogicalPlan visitUnion(UnionRelation node, ExpressionMapping context) {
        return processSetOperation(node);
    }

    @Override
    public LogicalPlan visitExcept(ExceptRelation node, ExpressionMapping context) {
        return processSetOperation(node);
    }

    @Override
    public LogicalPlan visitIntersect(IntersectRelation node, ExpressionMapping context) {
        return processSetOperation(node);
    }

    // When transform SetOperationRelation into setOperation LogicalOperator, child exprs of the LogicalOperator
    // are not processed by ReduceCastRule, that leads cast(string as string) is generated and propagated to BE
    // unexpectedly.
    public ScalarOperator foldCast(ScalarOperator operator) {
        return new ScalarOperatorRewriter().rewrite(operator, Lists.newArrayList(new ReduceCastRule()));
    }

    private LogicalPlan processSetOperation(SetOperationRelation setOperationRelation) {
        List<OptExprBuilder> childPlan = new ArrayList<>();
        /*
         * setColumns records the columns of all children,
         * which are used for column prune.
         * If only the first child is recorded, it may cause the
         * columns used in other children to be pruned
         */
        List<List<ColumnRefOperator>> childOutputColumnList = new ArrayList<>();
        for (QueryRelation relation : setOperationRelation.getRelations()) {
            LogicalPlan setPlan = visit(relation);
            // The set operation drops the correlation of its branches, so an Apply above it would be planned as
            // uncorrelated with outer columns left inside the branch (RB-1433). Decorrelating through a set
            // operation is not supported.
            if (!setPlan.getCorrelation().isEmpty()) {
                throw new SemanticException("Correlated subquery with UNION, INTERSECT or EXCEPT is not supported: " +
                        setPlan.getCorrelation().stream().map(ColumnRefOperator::getName).distinct()
                                .collect(Collectors.joining(", ")) +
                        " refers to the outer query");
            }
            OptExprBuilder optExprBuilder = setPlan.getRootBuilder();
            List<ColumnRefOperator> childOutputColumn = setPlan.getOutputColumn();

            if (optExprBuilder.getRoot().getOp() instanceof LogicalValuesOperator) {
                LogicalValuesOperator valuesOperator = (LogicalValuesOperator) optExprBuilder.getRoot().getOp();
                List<ScalarOperator> row = valuesOperator.getRows().get(0);
                for (int i = 0; i < setOperationRelation.getRelationFields().getAllFields().size(); ++i) {
                    Type outputType = setOperationRelation.getRelationFields().getFieldByIndex(i).getType();
                    Type relationType = relation.getRelationFields().getFieldByIndex(i).getType();
                    if (!outputType.equals(relationType)) {
                        if (relationType.isNull()) {
                            row.get(i).setType(outputType);
                        } else {
                            Optional<ConstantOperator> expr = ((ConstantOperator) row.get(i)).castTo(outputType);
                            if (!expr.isPresent()) {
                                throw new SemanticException("can not cast value " + row.get(i) + "to type " + outputType);
                            }
                            row.set(i, expr.get());
                        }
                        valuesOperator.getColumnRefSet().get(i).setType(outputType);
                    }
                }
                // Note: must copy here
                childOutputColumnList.add(Lists.newArrayList(childOutputColumn));
            } else {
                Map<ColumnRefOperator, ScalarOperator> projections = Maps.newHashMap();
                List<ColumnRefOperator> newChildOutputs = new ArrayList<>();
                for (int i = 0; i < setOperationRelation.getRelationFields().getAllFields().size(); ++i) {
                    Type outputType = setOperationRelation.getRelationFields().getFieldByIndex(i).getType();
                    if (!outputType.equals(relation.getRelationFields().getFieldByIndex(i).getType())) {
                        ColumnRefOperator c = columnRefFactory.create("cast", outputType, true);
                        ScalarOperator expr = foldCast(new CastOperator(outputType, childOutputColumn.get(i), true));
                        projections.put(c, expr);
                        newChildOutputs.add(c);
                    } else {
                        projections.put(childOutputColumn.get(i), childOutputColumn.get(i));
                        newChildOutputs.add(childOutputColumn.get(i));
                    }
                }
                LogicalProjectOperator projectOperator = new LogicalProjectOperator(projections);
                optExprBuilder = optExprBuilder.withNewRoot(projectOperator);
                childOutputColumnList.add(newChildOutputs);
            }
            childPlan.add(optExprBuilder);
        }

        List<ColumnRefOperator> outputColumns = childOutputColumnList.get(0).stream()
                .map(c -> columnRefFactory.create(c, c.getType(), c.isNullable())).collect(Collectors.toList());
        for (int childIdx = 1; childIdx < childOutputColumnList.size(); ++childIdx) {
            List<ColumnRefOperator> childOutputColumn = childOutputColumnList.get(childIdx);
            for (int i = 0; i < childOutputColumn.size(); ++i) {
                if (!outputColumns.get(i).isNullable() && childOutputColumn.get(i).isNullable()) {
                    outputColumns.get(i).setNullable(true);
                }
            }
        }
        Map<ColumnRefOperator, ScalarOperator> constMap = new HashMap<>();

        childPlan.stream().map(x -> x.getColumnRefToConstOperators()).filter(Objects::nonNull)
                .forEach(constMap::putAll);

        Scope outputScope = setOperationRelation.getRelations().get(0).getScope();
        ExpressionMapping expressionMapping = new ExpressionMapping(outputScope, outputColumns, constMap);

        OptExprBuilder root;
        if (setOperationRelation instanceof UnionRelation) {
            root = new OptExprBuilder(new LogicalUnionOperator.Builder()
                    .setOutputColumnRefOp(outputColumns)
                    .setChildOutputColumns(childOutputColumnList)
                    .isUnionAll(!SetQualifier.DISTINCT.equals(setOperationRelation.getQualifier()))
                    .build(),
                    childPlan, expressionMapping);

            if (setOperationRelation.getQualifier().equals(SetQualifier.DISTINCT)) {
                root = root.withNewRoot(
                        new LogicalAggregationOperator(AggType.GLOBAL, outputColumns, Maps.newHashMap()));
            }
        } else if (setOperationRelation instanceof ExceptRelation) {
            root = new OptExprBuilder(new LogicalExceptOperator.Builder()
                    .setOutputColumnRefOp(outputColumns)
                    .setChildOutputColumns(childOutputColumnList).build(),
                    childPlan, expressionMapping);

        } else if (setOperationRelation instanceof IntersectRelation) {
            root = new OptExprBuilder(new LogicalIntersectOperator.Builder()
                    .setOutputColumnRefOp(outputColumns)
                    .setChildOutputColumns(childOutputColumnList).build(),
                    childPlan, expressionMapping);
        } else {
            throw unsupportedException("New Planner only support Query Statement");
        }

        root = addProject(root, outputColumns, setOperationRelation);
        root = addOrderByLimit(root, setOperationRelation);
        return new LogicalPlan(root, outputColumns, List.of());
    }

    /**
     * A VALUES row and the arguments of a table function are translated without a plan builder, so a subquery in
     * them is never turned into an Apply: a scalar subquery reached the backend as an unplanned subquery ("Subquery
     * needs to be rewritten before it can be sent to the backend"), or as a cast to an invalid type once it was
     * compared with something; an IN / EXISTS subquery dereferenced the missing builder. The error is the one the
     * analyzer gives for a subquery in the ORDER BY of a set operation or a SELECT.
     * The check is here rather than in the analyzer so that privilege checks still see the tables such a subquery
     * reads (ReadRelationPrivilegeTest analyzes these statements).
     */
    private static void checkNoSubquery(Expr expr, String clause) {
        AnalyzerUtils.verifyNoSubQuery(expr, clause);
    }

    private OptExprBuilder addProject(OptExprBuilder root, List<ColumnRefOperator> outputColumns,
                                      SetOperationRelation setRelation) {

        // add projection if order by no-column ref
        final boolean needNotAddProject =
                !setRelation.hasOrderByClause() || setRelation.getOrderBy().stream().map(OrderByElement::getExpr)
                .allMatch(e -> (e instanceof SlotRef) || ExprUtils.isLiteral(e));
        if (needNotAddProject) {
            return root;
        }

        ExpressionMapping outputTranslations = new ExpressionMapping(root.getScope(), root.getFieldMappings(),
                root.getColumnRefToConstOperators());
        Map<ColumnRefOperator, ScalarOperator> projections = Maps.newHashMap();

        for (ColumnRefOperator outputColumn : outputColumns) {
            projections.put(outputColumn, outputColumn);
        }

        final List<Expr> orderByExpressions = setRelation.getOrderByExpressions();
        for (Expr expression : orderByExpressions) {
            final ScalarOperator scalarOperator = SqlToScalarOperatorTranslator.translate(expression,
                    root.getExpressionMapping(), columnRefFactory);

            ColumnRefOperator columnRefOperator = null;
            if (scalarOperator.isColumnRef()) {
                columnRefOperator = (ColumnRefOperator) scalarOperator;
            } else if (scalarOperator.isVariable() && projections.containsValue(scalarOperator)) {
                for (Map.Entry<ColumnRefOperator, ScalarOperator> entry : projections.entrySet()) {
                    if (entry.getValue().equals(scalarOperator)) {
                        columnRefOperator = entry.getKey();
                        break;
                    }
                }
            } else {
                columnRefOperator =
                        columnRefFactory.create(expression, expression.getType(), scalarOperator.isNullable());
            }
            projections.put(columnRefOperator, scalarOperator);
            outputTranslations.put(expression, columnRefOperator);
            if (scalarOperator.isConstant()) {
                outputTranslations.putConstOperator(columnRefOperator, scalarOperator);
            }
        }

        final LogicalProjectOperator projectOperator = new LogicalProjectOperator(projections);
        root = new OptExprBuilder(projectOperator, Lists.newArrayList(root), outputTranslations);
        return root;
    }

    private OptExprBuilder addOrderByLimit(OptExprBuilder root, QueryRelation relation) {
        List<OrderByElement> orderBy = relation.getOrderBy();
        if (relation.hasOrderByClause()) {
            List<Ordering> orderings = new ArrayList<>();
            List<ColumnRefOperator> orderByColumns = Lists.newArrayList();
            for (OrderByElement item : orderBy) {
                if (ExprUtils.isLiteral(item.getExpr())) {
                    continue;
                }
                ColumnRefOperator column = (ColumnRefOperator) SqlToScalarOperatorTranslator.translate(item.getExpr(),
                        root.getExpressionMapping(), columnRefFactory);
                Ordering ordering = new Ordering(column, item.getIsAsc(),
                        OrderByElement.nullsFirst(item.getNullsFirstParam()));
                if (!orderByColumns.contains(column)) {
                    orderByColumns.add(column);
                    orderings.add(ordering);
                }
            }
            if (!orderings.isEmpty()) {
                root = root.withNewRoot(new LogicalTopNOperator(orderings));
            }
        }

        LimitElement limit = relation.getLimit();
        if (limit != null) {
            LogicalLimitOperator limitOperator = LogicalLimitOperator.init(limit.getLimit(), limit.getOffset());
            root = root.withNewRoot(limitOperator);
        }
        return root;
    }

    @Override
    public LogicalPlan visitValues(ValuesRelation node, ExpressionMapping context) {
        List<ColumnRefOperator> valuesOutputColumns = Lists.newArrayList();
        for (int fieldIdx = 0; fieldIdx < node.getRelationFields().size(); ++fieldIdx) {
            valuesOutputColumns.add(columnRefFactory.create(node.getColumnOutputNames().get(fieldIdx),
                    node.getRelationFields().getFieldByIndex(fieldIdx).getType(), false));
        }

        List<List<ScalarOperator>> values = new ArrayList<>();
        for (List<Expr> row : node.getRows()) {
            List<ScalarOperator> valuesRow = new ArrayList<>();
            for (int fieldIdx = 0; fieldIdx < row.size(); ++fieldIdx) {
                Expr rowField = row.get(fieldIdx);
                Type outputType = node.getRelationFields().getFieldByIndex(fieldIdx).getType();
                Type fieldType = rowField.getType();
                if (!outputType.equals(fieldType)) {
                    if (fieldType.isNull()) {
                        rowField.setType(outputType);
                    } else {
                        row.set(fieldIdx, TypeManager.addCastExpr(rowField, outputType));
                    }
                }

                checkNoSubquery(row.get(fieldIdx), "VALUES");
                ScalarOperator constant = SqlToScalarOperatorTranslator.translate(row.get(fieldIdx),
                        new ExpressionMapping(new Scope(RelationId.anonymous(), new RelationFields())),
                        columnRefFactory);
                valuesRow.add(constant);

                if (constant.isNullable()) {
                    valuesOutputColumns.get(fieldIdx).setNullable(true);
                }
            }
            values.add(valuesRow);
        }
        OptExprBuilder valuesOpt = new OptExprBuilder(new LogicalValuesOperator(valuesOutputColumns, values),
                Collections.emptyList(),
                new ExpressionMapping(new Scope(RelationId.of(node), node.getRelationFields()), valuesOutputColumns));
        return new LogicalPlan(valuesOpt, valuesOutputColumns, List.of());
    }

    private DistributionSpec getTableDistributionSpec(TableRelation node,
                                                      Map<Column, ColumnRefOperator> columnMetaToColRefMap) {
        DistributionSpec distributionSpec = null;
        OlapTable olapTable = ((OlapTable) node.getTable());
        DistributionInfo distributionInfo = olapTable.getDefaultDistributionInfo();

        if (distributionInfo.getType() == DistributionInfoType.HASH) {
            List<Integer> hashDistributeColumns = new ArrayList<>();
            HashDistributionInfo hashDistributionInfo = (HashDistributionInfo) distributionInfo;
            List<Column> distributedColumns = MetaUtils.getColumnsByColumnIds(olapTable,
                    hashDistributionInfo.getDistributionColumns());

            // NOTE: sync mv & cache stats output columns may not contain the distribution columns,
            // set it as random distribution.
            if ((node.isSyncMVQuery() || node.isCacheStatsQuery()) &&
                    distributedColumns.stream().anyMatch(x -> !columnMetaToColRefMap.containsKey(x))) {
                return DistributionSpec.createAnyDistributionSpec();
            }

            for (Column distributedColumn : distributedColumns) {
                Preconditions.checkState(columnMetaToColRefMap.containsKey(distributedColumn));
                hashDistributeColumns.add(columnMetaToColRefMap.get(distributedColumn).getId());
            }
            HashDistributionDesc hashDistributionDesc =
                    new HashDistributionDesc(hashDistributeColumns, HashDistributionDesc.SourceType.LOCAL);
            distributionSpec = DistributionSpec.createHashDistributionSpec(hashDistributionDesc);
        } else if (distributionInfo.getType() == DistributionInfoType.RANDOM) {
            distributionSpec = DistributionSpec.createAnyDistributionSpec();
        } else if (distributionInfo.getType() == DistributionInfoType.RANGE) {
            RangeDistributionSpec rangeSpec = DistributionSpecHelper
                    .buildRangeDistributionSpecSkeleton(olapTable, columnMetaToColRefMap);
            distributionSpec = rangeSpec != null
                    ? rangeSpec
                    : DistributionSpec.createAnyDistributionSpec();
        } else {
            throw new IllegalStateException("Unknown distribution type: " + distributionInfo.getType());
        }
        return distributionSpec;
    }

    @Override
    public LogicalPlan visitFileTableFunction(FileTableFunctionRelation node, ExpressionMapping context) {
        return visitTable(node, context);
    }

    @Override
    public LogicalPlan visitTable(TableRelation node, ExpressionMapping context) {
        int size = node.getColumns().size();
        ImmutableMap.Builder<ColumnRefOperator, Column> colRefToColumnMetaMapBuilder =
                ImmutableMap.builderWithExpectedSize(size);
        ImmutableMap.Builder<Column, ColumnRefOperator> columnMetaToColRefMapBuilder =
                ImmutableMap.builderWithExpectedSize(size);
        ImmutableList.Builder<ColumnRefOperator> outputVariablesBuilder =
                ImmutableList.builderWithExpectedSize(size);

        int relationId = columnRefFactory.getNextRelationId();
        for (Map.Entry<Field, Column> column : node.getColumns().entrySet()) {
            ColumnRefOperator columnRef = columnRefFactory.create(column.getKey().getName(),
                    column.getKey().getType(),
                    column.getValue().isAllowNull());
            columnRefFactory.updateColumnToRelationIds(columnRef.getId(), relationId);
            columnRefFactory.updateColumnRefToColumns(columnRef, column.getValue(), node.getTable());
            outputVariablesBuilder.add(columnRef);
            colRefToColumnMetaMapBuilder.put(columnRef, column.getValue());
            columnMetaToColRefMapBuilder.put(column.getValue(), columnRef);
        }

        Map<Column, ColumnRefOperator> columnMetaToColRefMap = columnMetaToColRefMapBuilder.build();
        List<ColumnRefOperator> outputVariables = outputVariablesBuilder.build();

        ScalarOperator partitionPredicate = null;
        if (node.getPartitionPredicate() != null) {
            partitionPredicate = SqlToScalarOperatorTranslator.translate(node.getPartitionPredicate(),
                    new ExpressionMapping(node.getScope(), outputVariables), columnRefFactory);
        }

        TvrVersionRange tableVersionRange;
        if (node.getTvrVersionRange() != null) {
            tableVersionRange = node.getTvrVersionRange();
        } else {
            QueryPeriod queryPeriod = node.getQueryPeriod();
            Optional<ConnectorTableVersion> startVersion = Optional.empty();
            Optional<ConnectorTableVersion> endVersion = Optional.empty();
            if (queryPeriod != null) {
                QueryPeriod.PeriodType periodType = queryPeriod.getPeriodType();
                startVersion = resolveQueryPeriod(queryPeriod.getStart(), periodType);
                endVersion = resolveQueryPeriod(queryPeriod.getEnd(), periodType);
            }
            tableVersionRange = GlobalStateMgr.getCurrentState().getMetadataMgr()
                    .getTableVersionRange(node.getName().getDb(), node.getTable(), startVersion, endVersion);
        }

        LogicalScanOperator scanOperator;
        if (node.getTable().isNativeTableOrMaterializedView()) {
            boolean parallelRangeScan = session.getSessionVariable().isParallelRangeScan();
            boolean groupedRangeScan = session.getSessionVariable().isGroupedRangeScan();
            DistributionSpec distributionSpec = (parallelRangeScan || groupedRangeScan)
                    ? DistributionSpec.createAnyDistributionSpec() : getTableDistributionSpec(node, columnMetaToColRefMap);
            List<Integer> physicalCIds = List.of();
            if (groupedRangeScan) {
                OlapTable table = (OlapTable) node.getTable();
                List<Column> keys = MetaUtils.getRangeDistributionColumns(table);
                physicalCIds = keys.stream().map(Column::getUniqueId).toList();
                List<DistributionCol> columns = keys.stream()
                        .map(column -> new DistributionCol(
                                columnMetaToColRefMap.get(column).getId(), true)).toList();
                EquivalentDescriptor descriptor = new EquivalentDescriptor(table.getId(), List.of());
                descriptor.initDistributionUnionFind(columns);
                distributionSpec = new QueryGroupDistributionSpec(table.getId(), columns, physicalCIds, descriptor);
            }
            if (node.isMetaQuery()) {
                scanOperator = LogicalMetaScanOperator.builder().setTable(node.getTable())
                        .setColRefToColumnMetaMap(colRefToColumnMetaMapBuilder.build())
                        .setSelectPartitionNames(node.getPartitionNames() == null ? Collections.emptyList() :
                                node.getPartitionNames().getPartitionNames())
                        .setSelectedIndexId(((OlapTable) node.getTable()).getBaseIndexMetaId())
                        .setHintsTabletIds(node.getTabletIds())
                        .build();
            } else if (node.isCacheStatsQuery()) {
                if (!node.getTable().isCloudNativeTableOrMaterializedView()) {
                    throw new SemanticException("_CACHE_STATS_ hint is only supported for Lake Table");
                }
                scanOperator = LogicalCacheStatsScanOperator.builder()
                        .setTable(node.getTable())
                        .setColRefToColumnMetaMap(colRefToColumnMetaMapBuilder.build())
                        .setSelectPartitionNames(node.getPartitionNames() == null ? Collections.emptyList() :
                                node.getPartitionNames().getPartitionNames())
                        .setSelectedTabletIds(node.getTabletIds())
                        .build();
            } else {
                // A named tablet whose partition pruning drops is left out, so the scan reads nothing from it.
                List<Long> tabletIds = new ArrayList<>(
                        TabletClause.resolve((OlapTable) node.getTable(), node.getPartitionNames(),
                                node.getTabletIds()).keySet());
                scanOperator = LogicalOlapScanOperator.builder()
                        .setParallelRangeScan(parallelRangeScan)
                        .setGroupedRangeScan(groupedRangeScan)
                        .setOrderedPhysicalCUniqueIds(physicalCIds)
                        .setTable(node.getTable())
                        .setColRefToColumnMetaMap(colRefToColumnMetaMapBuilder.build())
                        .setColumnMetaToColRefMap(columnMetaToColRefMap)
                        .setDistributionSpec(distributionSpec)
                        .setSelectedIndexId(((OlapTable) node.getTable()).getBaseIndexMetaId())
                        .setGtid(node.getGtid())
                        .setPartitionNames(node.getPartitionNames() == null ? null
                                : new PartitionNames(node.getPartitionNames().isTemp(),
                                node.getPartitionNames().getPartitionNames(), node.getPartitionNames().getPos()))
                        .setSelectedTabletId(Lists.newArrayList())
                        .setHintsTabletIds(tabletIds)
                        .setHintsReplicaIds(node.getReplicaIds())
                        .setHasTableHints(node.hasTableHints())
                        .setUsePkIndex(node.isUsePkIndex())
                        .setSample(node.getSampleClause())
                        .build();
            }
        } else if (Table.TableType.HIVE.equals(node.getTable().getType())) {
            scanOperator = new LogicalHiveScanOperator(node.getTable(), colRefToColumnMetaMapBuilder.build(),
                    columnMetaToColRefMap, Operator.DEFAULT_LIMIT, partitionPredicate);
        } else if (Table.TableType.FILE.equals(node.getTable().getType())) {
            scanOperator = new LogicalFileScanOperator(node.getTable(), colRefToColumnMetaMapBuilder.build(),
                    columnMetaToColRefMap, Operator.DEFAULT_LIMIT, null);
        } else if (Table.TableType.ICEBERG.equals(node.getTable().getType())) {
            String catalogName = ((IcebergTable) node.getTable()).getCatalogName();
            if (isResourceMappingCatalog(catalogName)) {
                String dbName = node.getName().getDb();
                GlobalStateMgr.getCurrentState().getMetadataMgr().refreshTable(
                        catalogName, dbName, node.getTable(), Lists.newArrayList(), true);
            }
            scanOperator = new LogicalIcebergScanOperator(node.getTable(), colRefToColumnMetaMapBuilder.build(),
                    columnMetaToColRefMap, Operator.DEFAULT_LIMIT, partitionPredicate, tableVersionRange);
        } else if (Table.TableType.HUDI.equals(node.getTable().getType())) {
            scanOperator = new LogicalHudiScanOperator(node.getTable(), colRefToColumnMetaMapBuilder.build(),
                    columnMetaToColRefMap, Operator.DEFAULT_LIMIT, partitionPredicate);
        } else if (Table.TableType.DELTALAKE.equals(node.getTable().getType())) {
            scanOperator = new LogicalDeltaLakeScanOperator(node.getTable(), colRefToColumnMetaMapBuilder.build(),
                    columnMetaToColRefMap, Operator.DEFAULT_LIMIT, null);
        } else if (Table.TableType.PAIMON.equals(node.getTable().getType())) {
            scanOperator = new LogicalPaimonScanOperator(node.getTable(), colRefToColumnMetaMapBuilder.build(),
                    columnMetaToColRefMap, Operator.DEFAULT_LIMIT, partitionPredicate, tableVersionRange);
        } else if (Table.TableType.ODPS.equals(node.getTable().getType())) {
            scanOperator = new LogicalOdpsScanOperator(node.getTable(), colRefToColumnMetaMapBuilder.build(),
                    columnMetaToColRefMap, Operator.DEFAULT_LIMIT, null);
        } else if (Table.TableType.METADATA.equals(node.getTable().getType())) {
            MetadataTable metadataTable = (MetadataTable) node.getTable();
            if (metadataTable.supportBuildPlan()) {
                scanOperator = new LogicalMetadataScanOperator(node.getTable(), colRefToColumnMetaMapBuilder.build(),
                        columnMetaToColRefMap, Operator.DEFAULT_LIMIT, null, tableVersionRange);
            } else {
                throw new StarRocksPlannerException("Not support metadata table type: " + metadataTable.getMetadataTableType(),
                        ErrorType.UNSUPPORTED);
            }
        } else if (Table.TableType.KUDU.equals(node.getTable().getType())) {
            scanOperator = new LogicalKuduScanOperator(node.getTable(), colRefToColumnMetaMapBuilder.build(),
                columnMetaToColRefMap, Operator.DEFAULT_LIMIT, null);
        } else if (Table.TableType.FLUSS.equals(node.getTable().getType())) {
            scanOperator = new LogicalFlussScanOperator(node.getTable(), colRefToColumnMetaMapBuilder.build(),
                    columnMetaToColRefMap, Operator.DEFAULT_LIMIT, null);
        } else if (Table.TableType.LANCE.equals(node.getTable().getType())) {
            scanOperator = new LogicalLanceScanOperator(node.getTable(), colRefToColumnMetaMapBuilder.build(),
                columnMetaToColRefMap, Operator.DEFAULT_LIMIT, null);
        } else if (Table.TableType.SCHEMA.equals(node.getTable().getType())) {
            scanOperator =
                    new LogicalSchemaScanOperator(node.getTable(),
                            colRefToColumnMetaMapBuilder.build(),
                            columnMetaToColRefMap, Operator.DEFAULT_LIMIT,
                            null, null);
        } else if (Table.TableType.MYSQL.equals(node.getTable().getType())) {
            scanOperator =
                    new LogicalMysqlScanOperator(node.getTable(), colRefToColumnMetaMapBuilder.build(),
                            columnMetaToColRefMap, Operator.DEFAULT_LIMIT,
                            null, null);
            if (node.getQueryPeriodString() != null) {
                ((LogicalMysqlScanOperator) scanOperator).setTemporalClause(node.getQueryPeriodString());
            }
        } else if (Table.TableType.ELASTICSEARCH.equals(node.getTable().getType())) {
            scanOperator =
                    new LogicalEsScanOperator(node.getTable(), colRefToColumnMetaMapBuilder.build(),
                            columnMetaToColRefMap, Operator.DEFAULT_LIMIT,
                            null, null);
            EsTable.MetaSnapshot metaSnapshot = ((LogicalEsScanOperator) scanOperator).getMetaSnapshot();
            EsTable table = (EsTable) scanOperator.getTable();
            if (metaSnapshot.getPartitions() == null) {
                if (metaSnapshot.getSyncException() != null) {
                    throw new StarRocksPlannerException("fetch es table [" + table.getName() + "] metadata failure: " +
                            metaSnapshot.getSyncException().getLocalizedMessage(), ErrorType.USER_ERROR);
                }
                throw new StarRocksPlannerException("EsTable metadata has not been synced, Try it later",
                        ErrorType.USER_ERROR);
            }
        } else if (Table.TableType.JDBC.equals(node.getTable().getType())) {
            scanOperator =
                    new LogicalJDBCScanOperator(node.getTable(), colRefToColumnMetaMapBuilder.build(),
                            columnMetaToColRefMap, Operator.DEFAULT_LIMIT,
                            null, null);
        } else if (Table.TableType.BENCHMARK.equals(node.getTable().getType())) {
            scanOperator =
                    new LogicalBenchmarkScanOperator(node.getTable(), colRefToColumnMetaMapBuilder.build(),
                            columnMetaToColRefMap, Operator.DEFAULT_LIMIT,
                            null, null);
        } else if (Table.TableType.TABLE_FUNCTION.equals(node.getTable().getType())) {
            scanOperator = new LogicalTableFunctionTableScanOperator(node.getTable(), colRefToColumnMetaMapBuilder.build(),
                    columnMetaToColRefMap, Operator.DEFAULT_LIMIT, null);
        } else {
            throw new StarRocksPlannerException("Not support table type: " + node.getTable().getType(),
                    ErrorType.UNSUPPORTED);
        }
        if (tableVersionRange != null) {
            scanOperator.setTvrVersionRange(tableVersionRange);
        }
        OptExprBuilder scanBuilder = new OptExprBuilder(scanOperator, Collections.emptyList(),
                new ExpressionMapping(node.getScope(), outputVariables));
        if (isAddExtraFilterOperator(session.getSessionVariable(), node)) {
            LogicalFilterOperator filterOperator = new LogicalFilterOperator(partitionPredicate);
            scanBuilder = scanBuilder.withNewRoot(filterOperator);
        }
        LogicalProjectOperator projectOperator =
                new LogicalProjectOperator(outputVariables.stream().distinct()
                        .collect(Collectors.toMap(Function.identity(), Function.identity())));

        return new LogicalPlan(scanBuilder.withNewRoot(projectOperator), outputVariables, List.of());
    }

    /**
     * Whether to generate extra filter operators for table relation which it's only used in mv refresh insert stmt.
     */
    private boolean isAddExtraFilterOperator(SessionVariable sessionVariable, TableRelation node) {
        if (!sessionVariable.isEnableMaterializedViewRewriteForInsert()) {
            return false;
        }
        if (node.getPartitionNames() != null && !CollectionUtils.isEmpty(node.getPartitionNames().getPartitionNames())) {
            return false;
        }
        if (node.getPartitionPredicate() == null) {
            return false;
        }
        return true;
    }

    private Optional<ConnectorTableVersion> resolveQueryPeriod(Optional<Expr> version, QueryPeriod.PeriodType type) {
        return QueryPeriodResolver.resolve(version, type, session);
    }

    @Override
    public LogicalPlan visitCTE(CTERelation node, ExpressionMapping context) {
        if (node.isRecursive()) {
            throw new SemanticException("Recursive CTE is not supported");
        }
        if (!cteContext.hasRegisteredCte(node.getCteMouldId())) {
            // doesn't register CTE, should inline directly
            LogicalPlan childPlan = transform(node.getCteQueryStatement().getQueryRelation());
            registerTextMatchCandidate(childPlan.getRoot().getOp(), node.getCteQueryStatement());
            OptExprBuilder builder = new OptExprBuilder(childPlan.getRoot().getOp(),
                    childPlan.getRootBuilder().getInputs(),
                    new ExpressionMapping(node.getScope(), childPlan.getOutputColumn(), childPlan.getRootBuilder()
                            .getColumnRefToConstOperators()));
            return new LogicalPlan(builder, childPlan.getOutputColumn(), childPlan.getCorrelation());
        }

        int cteId = cteContext.getCurrentCteRef(node.getCteMouldId());
        Integer producerNodeCount = Optional.ofNullable(cteContext.getCteNodeCount(cteId)).orElse(0);

        OptExprBuilder consumeBuilder;
        List<ColumnRefOperator> outputColumns = new ArrayList<>();
        int forceReuseThreshold = session.getSessionVariable().getCboCTEForceReuseNodeCount();

        if (cteContext.isForceCTE(cteId) || (forceReuseThreshold > 0 && producerNodeCount >= forceReuseThreshold)) {
            // Force materialization when
            // 1. the CTE is specified as MATERIALIZED in the query string, or
            // 2. the CTE has excessive nodes (to avoid long optimizer time)
            ExpressionMapping expressionMapping = cteContext.getCteExpressions().get(cteId);
            ImmutableMap.Builder<ColumnRefOperator, ColumnRefOperator> mapBuilder = ImmutableMap.builder();

            for (ColumnRefOperator col : expressionMapping.getFieldMappings()) {
                ColumnRefOperator newCol = columnRefFactory.create(col.getName(), col.getType(), col.isNullable());
                outputColumns.add(newCol);
                mapBuilder.put(newCol, col);
            }

            LogicalCTEConsumeOperator consume = new LogicalCTEConsumeOperator(cteId, mapBuilder.build());
            consumeBuilder = new OptExprBuilder(consume, List.of(), new ExpressionMapping(node.getScope(), outputColumns, null));
        } else {
            // Leave the optimizer to decide later whether to materialize or inline
            LogicalPlan childPlan = transform(node.getCteQueryStatement().getQueryRelation());
            registerTextMatchCandidate(childPlan.getRoot().getOp(), node.getCteQueryStatement());
            Map<ColumnRefOperator, ColumnRefOperator> cteOutputColumnRefMap = checkCtePlanOutput(cteId, childPlan, node);
            LogicalCTEConsumeOperator consume = new LogicalCTEConsumeOperator(cteId, cteOutputColumnRefMap);
            consumeBuilder = new OptExprBuilder(consume, Lists.newArrayList(childPlan.getRootBuilder()),
                    new ExpressionMapping(node.getScope(), childPlan.getOutputColumn(),
                            childPlan.getRootBuilder().getColumnRefToConstOperators()));
            outputColumns = childPlan.getOutputColumn();
        }

        return new LogicalPlan(consumeBuilder, outputColumns, List.of());
    }

    @Override
    public LogicalPlan visitSubqueryRelation(SubqueryRelation node, ExpressionMapping context) {
        LogicalPlan logicalPlan = transform(node.getQueryStatement().getQueryRelation());
        OptExpression subQueryOptExpression = logicalPlan.getRoot();

        OptExprBuilder builder = new OptExprBuilder(
                logicalPlan.getRoot().getOp(),
                logicalPlan.getRootBuilder().getInputs(),
                new ExpressionMapping(node.getScope(), logicalPlan.getOutputColumn(),
                        logicalPlan.getRootBuilder().getColumnRefToConstOperators()));

        builder = addOrderByLimit(builder, node);

        List<ColumnRefOperator> outputColumns = logicalPlan.getOutputColumn();
        if (node.isAssertRows()) {
            LogicalAssertOneRowOperator assertOneRowOperator = LogicalAssertOneRowOperator.createLessEqOne("");
            builder = builder.withNewRoot(assertOneRowOperator);

            // AssertOneRow fills a NULL row when its input is empty, so every column it outputs is nullable and none
            // of them is a known constant any more. Re-expose the non-nullable ones as new nullable columns, otherwise
            // an operator above (e.g. max) is planned for a non-nullable input and reads the NULL row as a value; the
            // new expression mapping also drops the constant mapping of the subquery.
            Map<ColumnRefOperator, ScalarOperator> projections = new HashMap<>();
            List<ColumnRefOperator> nullableOutputColumns = new ArrayList<>();
            boolean needsProjection = false;
            for (ColumnRefOperator column : outputColumns) {
                ColumnRefOperator nullableColumn = column;
                if (!column.isNullable()) {
                    nullableColumn = columnRefFactory.create(column.getName(), column.getType(), true);
                    needsProjection = true;
                }
                projections.put(nullableColumn, column);
                nullableOutputColumns.add(nullableColumn);
            }
            ExpressionMapping nullableMapping = new ExpressionMapping(node.getScope(), nullableOutputColumns);
            if (needsProjection) {
                builder = new OptExprBuilder(new LogicalProjectOperator(projections), Collections.singletonList(builder),
                        nullableMapping);
            } else {
                builder = new OptExprBuilder(assertOneRowOperator, builder.getInputs(), nullableMapping);
            }
            outputColumns = nullableOutputColumns;
        }
        registerTextMatchCandidate(subQueryOptExpression.getOp(), node.getQueryStatement());

        return new LogicalPlan(builder, outputColumns, logicalPlan.getCorrelation());
    }

    // store opt expression to ast map if sub-query's type is supported, so text based mv rewrite can match it.
    private void registerTextMatchCandidate(Operator op, QueryStatement ast) {
        if (this.mvTransformerContext != null
                && TextMatchBasedRewriteRule.SUPPORTED_REWRITE_OPERATOR_TYPES.contains(op.getOpType())) {
            this.mvTransformerContext.registerOpAST(op, ast);
        }
    }

    @Override
    public LogicalPlan visitView(ViewRelation node, ExpressionMapping context) {
        LogicalPlan logicalPlan;
        try {
            logicalPlan = transform(node.getQueryStatement().getQueryRelation());
        } catch (Exception e) {
            String viewName = node.getName() != null ? node.getName().toSql() : "unknown";
            String errorMsg = String.format("View '%s' has invalid SQL: %s",
                    viewName, e.getMessage() != null ? e.getMessage() : "syntax error");
            LOG.warn("View processing failed for '{}': {}", viewName, e.getMessage(), e);
            throw new StarRocksPlannerException(errorMsg, INTERNAL_ERROR, e);
        }

        boolean isInlineView = isInlineView();
        boolean isEnableViewBasedRewrite = isEnableViewBasedRewrite(node.getView());
        if (isInlineView) {
            // expand views in logical plan
            OptExprBuilder builder = new OptExprBuilder(
                    logicalPlan.getRoot().getOp(),
                    logicalPlan.getRootBuilder().getInputs(),
                    new ExpressionMapping(node.getScope(), logicalPlan.getOutputColumn(), logicalPlan.getRootBuilder()
                            .getColumnRefToConstOperators()));
            if (isEnableViewBasedRewrite) {
                List<ColumnRefOperator> newOutputColumns = Lists.newArrayList();
                try {
                    LogicalViewScanOperator viewScanOperator = buildViewScan(logicalPlan, node, newOutputColumns, true);
                    builder.getRoot().getOp().setEquivalentOp(viewScanOperator);
                } catch (StarRocksPlannerException e) {
                    throw e;
                } catch (Exception e) {
                    String viewName = node.getName() != null ? node.getName().toSql() : "unknown";
                    String errorMsg = String.format("View '%s' scan build failed: %s",
                            viewName, e.getMessage() != null ? e.getMessage() : "unknown error");
                    LOG.warn("View scan build failed: {}", errorMsg, e);
                    throw new StarRocksPlannerException(errorMsg, INTERNAL_ERROR, e);
                }
            }
            return new LogicalPlan(builder, logicalPlan.getOutputColumn(), logicalPlan.getCorrelation());
        } else {
            // do not expand views in logical plan
            List<ColumnRefOperator> newOutputColumns = Lists.newArrayList();
            LogicalViewScanOperator viewScanOperator;
            try {
                viewScanOperator = buildViewScan(logicalPlan, node, newOutputColumns, false);
            } catch (StarRocksPlannerException e) {
                throw e;
            } catch (Exception e) {
                String viewName = node.getName() != null ? node.getName().toSql() : "unknown";
                String errorMsg = String.format("View '%s' scan build failed: %s",
                        viewName, e.getMessage() != null ? e.getMessage() : "unknown error");
                LOG.warn("View scan build failed: {}", errorMsg, e);
                throw new StarRocksPlannerException(errorMsg, INTERNAL_ERROR, e);
            }
            OptExprBuilder scanBuilder = new OptExprBuilder(viewScanOperator, Collections.emptyList(),
                    new ExpressionMapping(node.getScope(), newOutputColumns));
            return new LogicalPlan(scanBuilder, newOutputColumns, List.of());
        }
    }

    private boolean isInlineView() {
        return mvTransformerContext != null ? mvTransformerContext.isInlineView() : true;
    }

    private boolean isEnableViewBasedRewrite(View view) {
        return mvTransformerContext != null ? mvTransformerContext.isEnableViewBasedMVRewrite(view) : false;
    }

    private LogicalViewScanOperator buildViewScan(LogicalPlan logicalPlan,
                                                  ViewRelation node,
                                                  List<ColumnRefOperator> outputVariables,
                                                  boolean isInlineView) {
        ImmutableMap.Builder<ColumnRefOperator, Column> colRefToColumnMetaMapBuilder = ImmutableMap.builder();
        ImmutableMap.Builder<Column, ColumnRefOperator> columnMetaToColRefMapBuilder = ImmutableMap.builder();

        List<ColumnRefOperator> outputColumns = logicalPlan.getOutputColumn();
        List<Column> viewSchema = node.getView().getBaseSchema();
        if (outputColumns.size() != viewSchema.size()) {
            String viewName = node.getName() != null ? node.getName().toSql() : "unknown";
            String errorMsg = String.format("View '%s' column count mismatch: query has %d columns, view expects %d. "
                            + "Check view definition for incomplete SQL (missing WHERE conditions, etc.)",
                    viewName, outputColumns.size(), viewSchema.size());
            LOG.warn("View column mismatch for '{}': query={}, view={}",
                    viewName, outputColumns.size(), viewSchema.size());
            throw new StarRocksPlannerException(errorMsg, INTERNAL_ERROR);
        }
        // should add a new relationid for view instead of using original outputColumns directly here,
        // because the original columns are related to the base tables(maybe olap table or others),
        // but the new column refs should be related with views,
        // which is important in generateRelationIdMap of MaterializedViewRewriter
        int relationId = columnRefFactory.getNextRelationId();
        Map<ColumnRefOperator, ScalarOperator> projectionMap = Maps.newHashMap();
        for (int i = 0; i < outputColumns.size(); i++) {
            ColumnRefOperator outputColumn = outputColumns.get(i);
            Column column = viewSchema.get(i);
            ColumnRefOperator columnRef =
                    columnRefFactory.create(column.getName(), outputColumn.getType(), outputColumn.isNullable());
            if (outputVariables != null) {
                outputVariables.add(columnRef);
            }
            columnRefFactory.updateColumnToRelationIds(columnRef.getId(), relationId);
            columnRefFactory.updateColumnRefToColumns(columnRef, column, node.getView());
            colRefToColumnMetaMapBuilder.put(columnRef, viewSchema.get(i));
            columnMetaToColRefMapBuilder.put(viewSchema.get(i), columnRef);
            projectionMap.put(outputColumns.get(i), columnRef);
        }

        Map<Column, ColumnRefOperator> columnMetaToColRefMap = columnMetaToColRefMapBuilder.build();
        ImmutableMap<ColumnRefOperator, Column> columnRefOperatorToColumn = colRefToColumnMetaMapBuilder.build();

        OptExprBuilder rootBuilder = logicalPlan.getRootBuilder();
        // there may be nested LogicalCTEAnchorOperator, like tpcds query31
        while (rootBuilder.getRoot().getOp() instanceof LogicalCTEAnchorOperator) {
            // for cte, use right child as new root builder
            rootBuilder = rootBuilder.getInputs().get(1);
        }
        ExpressionMapping expressionMapping = rootBuilder.getExpressionMapping();
        Map<Expr, ColumnRefOperator> exprMapping = expressionMapping.getExpressionToColumns();
        Map<Expr, ColumnRefOperator> newExprMapping = Maps.newHashMap();
        // construct a mapping from output expr to output columns of view
        for (Map.Entry<Expr, ColumnRefOperator> entry : exprMapping.entrySet()) {
            if (projectionMap.containsKey(entry.getValue())) {
                newExprMapping.put(entry.getKey(), projectionMap.get(entry.getValue()).cast());
            } else {
                newExprMapping.put(entry.getKey(), entry.getValue());
            }
        }

        LogicalViewScanOperator scanOperator = new LogicalViewScanOperator(relationId,
                node.getView(), columnRefOperatorToColumn, columnMetaToColRefMap,
                new ColumnRefSet(logicalPlan.getOutputColumn()), newExprMapping, projectionMap);
        if (isInlineView) {
            // add a projection to make sure output columns keep the same,
            // because LogicalViewScanOperator should be logically equivalent to logicalPlan
            Projection projection = new Projection(projectionMap);
            scanOperator.setProjection(projection);
        }
        return scanOperator;
    }

    @Override
    public LogicalPlan visitJoin(JoinRelation node, ExpressionMapping context) {
        if (node.isLateral() || node.getRight() instanceof TableFunctionRelation) {
            LogicalPlan leftPlan = visit(node.getLeft());
            LogicalPlan rightPlan = visit(node.getRight(), leftPlan.getRootBuilder().getExpressionMapping());

            List<ColumnRefOperator> leftFieldMappings = leftPlan.getRootBuilder().getFieldMappings();
            List<ColumnRefOperator> rightFieldMappings = rightPlan.getRootBuilder().getFieldMappings();

            // rightPlan won't genetate ColumnRefToConstOperators because there is no project
            Map<ColumnRefOperator, ScalarOperator> leftConstMap =
                    leftPlan.getRootBuilder().getColumnRefToConstOperators();

            ExpressionMapping expressionMapping = new ExpressionMapping(new Scope(RelationId.of(node),
                    node.getLeft().getRelationFields().joinWith(node.getRight().getRelationFields())),
                    Streams.concat(leftFieldMappings.stream(), rightFieldMappings.stream())
                            .collect(Collectors.toList()), leftConstMap);

            Operator root = LogicalApplyOperator.builder().setCorrelationColumnRefs(correlation)
                    .setNeedCheckMaxRows(false)
                    .setUseSemiAnti(false)
                    .setUnCorrelationSubqueryPredicateColumns(new ColumnRefSet())
                    .setNeedOutputRightChildColumns(true).build();
            return new LogicalPlan(
                    new OptExprBuilder(root, Lists.newArrayList(leftPlan.getRootBuilder(), rightPlan.getRootBuilder()),
                            expressionMapping), expressionMapping.getFieldMappings(), List.of());
        }

        LogicalPlan leftPlan = visit(node.getLeft());
        LogicalPlan rightPlan = visit(node.getRight());
        OptExprBuilder leftOpt = leftPlan.getRootBuilder();
        OptExprBuilder rightOpt = rightPlan.getRootBuilder();

        Map<ColumnRefOperator, ScalarOperator> leftConstMap =
                leftOpt.getColumnRefToConstOperators() == null ? new HashMap<>() :
                        leftOpt.getColumnRefToConstOperators();
        Map<ColumnRefOperator, ScalarOperator> rightConstMap =
                rightOpt.getColumnRefToConstOperators() == null ? new HashMap<>() :
                        rightOpt.getColumnRefToConstOperators();

        // The scope needs to be rebuilt here, because the scope of Semi/Anti Join
        // only has a child field. But on predicate needs to see the two child field
        Scope joinScope = new Scope(RelationId.of(node),
                node.getLeft().getRelationFields().joinWith(node.getRight().getRelationFields()));
        joinScope.setParent(node.getScope().getParent());
        ExpressionMapping expressionMapping = new ExpressionMapping(joinScope, Streams.concat(
                        leftOpt.getFieldMappings().stream(),
                        rightOpt.getFieldMappings().stream())
                .collect(Collectors.toList()), generateNewConstMap(leftConstMap, rightConstMap, node.getJoinOp()));

        ScalarOperator onPredicate = null;

        if (node.getJoinOp().isFullOuterJoin() && CollectionUtils.isNotEmpty(node.getUsingColNames())) {
            onPredicate = buildJoinUsingPredicate(node, leftPlan, rightPlan);

            if (onPredicate != null && !onPredicate.getType().isBoolean()) {
                throw new SemanticException("JOIN USING predicate must evaluate to a boolean");
            }
        } else if (node.getOnPredicate() != null) {
            Triple<ScalarOperator, OptExprBuilder, OptExprBuilder> triple = parseJoinOnPredicate(node,
                    leftOpt, rightOpt, leftPlan.getOutputColumn(), rightPlan.getOutputColumn(), expressionMapping);
            onPredicate = triple.getLeft();
            leftOpt = triple.getMiddle();
            rightOpt = triple.getRight();
        }

        // There are two cases where join on predicate is null
        // case 1: no join on predicate
        // case 2: one join on predicate containing existential/quantified subquery which will be removed after subquery rewrite procedure
        if (onPredicate == null) {
            OptExprBuilder joinOptExprBuilder = new OptExprBuilder(new LogicalJoinOperator.Builder()
                    .setJoinType(JoinOperator.CROSS_JOIN)
                    .setJoinHint(node.getJoinHint())
                    .build(), Lists.newArrayList(leftOpt, rightOpt),
                    expressionMapping);

            LogicalProjectOperator projectOperator =
                    new LogicalProjectOperator(expressionMapping.getFieldMappings().stream().distinct()
                            .collect(Collectors.toMap(Function.identity(), Function.identity())));
            return new LogicalPlan(joinOptExprBuilder.withNewRoot(projectOperator),
                    expressionMapping.getFieldMappings(), List.of());
        }

        ExpressionMapping outputExpressionMapping;
        if (node.getJoinOp().isLeftSemiAntiJoin()) {
            outputExpressionMapping = new ExpressionMapping(node.getScope(),
                    Lists.newArrayList(leftOpt.getFieldMappings()), leftConstMap);
        } else if (node.getJoinOp().isRightSemiAntiJoin()) {
            outputExpressionMapping = new ExpressionMapping(node.getScope(),
                    Lists.newArrayList(rightOpt.getFieldMappings()), rightConstMap);
        } else {
            List<ColumnRefOperator> outputColumns = Streams.concat(
                            leftOpt.getFieldMappings().stream(),
                            rightOpt.getFieldMappings().stream())
                    .collect(Collectors.toList());

            if (CollectionUtils.isNotEmpty(node.getUsingColNames())) {
                outputColumns = deduplicateUsingColumns(node, leftPlan.getOutputColumn(), rightPlan.getOutputColumn());
            }

            outputExpressionMapping = new ExpressionMapping(node.getScope(), outputColumns,
                    generateNewConstMap(leftConstMap, rightConstMap, node.getJoinOp()));
        }

        ScalarOperator skewColumn = null;
        if (node.getSkewColumn() != null) {
            skewColumn = SqlToScalarOperatorTranslator.translate(node.getSkewColumn(),
                    expressionMapping, columnRefFactory,
                    session, cteContext,
                    new OptExprBuilder(null, Lists.newArrayList(leftOpt, rightOpt), expressionMapping),
                    null, false);
        }

        List<ScalarOperator> skewValues = Lists.newArrayList();
        if (node.getSkewValues() != null) {
            skewValues = node.getSkewValues().stream().map(SqlToScalarOperatorTranslator::translate).
                    collect(Collectors.toList());
        }

        LogicalJoinOperator joinOperator = new LogicalJoinOperator.Builder()
                .setJoinType(node.getJoinOp())
                .setOnPredicate(onPredicate)
                .setJoinHint(node.getJoinHint())
                .setSkewColumn(skewColumn)
                .setSkewValues(skewValues)
                .build();

        OptExprBuilder joinOptExprBuilder =
                new OptExprBuilder(joinOperator,
                        Lists.newArrayList(leftOpt, rightOpt),
                        outputExpressionMapping);

        if (node.getJoinOp().isFullOuterJoin() &&
                node.getUsingColNames() != null && !node.getUsingColNames().isEmpty()) {
            return buildFullOuterJoinUsingPlan(node, joinOptExprBuilder, leftPlan, rightPlan);
        }

        LogicalProjectOperator projectOperator =
                new LogicalProjectOperator(outputExpressionMapping.getFieldMappings().stream().distinct()
                        .collect(Collectors.toMap(Function.identity(), Function.identity())));
        return new LogicalPlan(joinOptExprBuilder.withNewRoot(projectOperator),
                outputExpressionMapping.getFieldMappings(), List.of());
    }

    @Override
    public LogicalPlan visitTableFunction(TableFunctionRelation node, ExpressionMapping context) {
        if (node.getQueryTable() != null) {
            return buildJdbcQueryTablePlan(node);
        }

        List<ColumnRefOperator> outputColumns = new ArrayList<>();
        TableFunction tableFunction = node.getTableFunction();

        for (int i = 0; i < tableFunction.getTableFnReturnTypes().size(); ++i) {
            String colName;
            if (node.getColumnOutputNames() == null) {
                colName = tableFunction.getDefaultColumnNames().get(i);
            } else {
                colName = node.getColumnOutputNames().get(i);
            }

            outputColumns.add(columnRefFactory.create(colName, tableFunction.getTableFnReturnTypes().get(i), true));
        }

        node.getChildExpressions().forEach(e -> checkNoSubquery(e, "Table Function"));
        FunctionCallExpr expr = new FunctionCallExpr(tableFunction.getFunctionName().getFunction(), node.getChildExpressions());
        expr.setFn(tableFunction);
        ScalarOperator operator = SqlToScalarOperatorTranslator.translate(expr, context, columnRefFactory);

        if (operator.isConstantRef() && ((ConstantOperator) operator).isNull()) {
            throw new StarRocksPlannerException("table function not support null parameter", ErrorType.USER_ERROR);
        }

        List<Pair<ColumnRefOperator, ScalarOperator>> projectMap = new ArrayList<>();
        for (ScalarOperator scalarOperator : operator.getChildren()) {
            if (scalarOperator instanceof ColumnRefOperator) {
                projectMap.add(Pair.create((ColumnRefOperator) scalarOperator, scalarOperator));
            } else {
                ColumnRefOperator columnRefOperator =
                        columnRefFactory.create(scalarOperator, scalarOperator.getType(), scalarOperator.isNullable());
                projectMap.add(Pair.create(columnRefOperator, scalarOperator));
            }
        }

        Operator root = new LogicalTableFunctionOperator(outputColumns, node.getTableFunction(), projectMap);
        return new LogicalPlan(new OptExprBuilder(root, Collections.emptyList(),
                new ExpressionMapping(new Scope(RelationId.of(node), node.getRelationFields()), outputColumns)),
                null, List.of());
    }

    private LogicalPlan buildJdbcQueryTablePlan(TableFunctionRelation node) {
        JDBCTable table = node.getQueryTable();
        List<Field> relationFields = node.getRelationFields().getAllFields();
        List<Column> fullSchema = table.getFullSchema();
        Preconditions.checkState(relationFields.size() == fullSchema.size());

        ImmutableMap.Builder<ColumnRefOperator, Column> colRefToColumnMetaMapBuilder =
                ImmutableMap.builderWithExpectedSize(fullSchema.size());
        ImmutableMap.Builder<Column, ColumnRefOperator> columnMetaToColRefMapBuilder =
                ImmutableMap.builderWithExpectedSize(fullSchema.size());
        ImmutableList.Builder<ColumnRefOperator> outputVariablesBuilder =
                ImmutableList.builderWithExpectedSize(fullSchema.size());

        int relationId = columnRefFactory.getNextRelationId();
        for (int i = 0; i < fullSchema.size(); i++) {
            Column column = fullSchema.get(i);
            Field field = relationFields.get(i);
            ColumnRefOperator columnRef = columnRefFactory.create(field.getName(), field.getType(), column.isAllowNull());
            columnRefFactory.updateColumnToRelationIds(columnRef.getId(), relationId);
            columnRefFactory.updateColumnRefToColumns(columnRef, column, table);
            outputVariablesBuilder.add(columnRef);
            colRefToColumnMetaMapBuilder.put(columnRef, column);
            columnMetaToColRefMapBuilder.put(column, columnRef);
        }

        List<ColumnRefOperator> outputVariables = outputVariablesBuilder.build();
        LogicalScanOperator scanOperator = new LogicalJDBCScanOperator(table,
                colRefToColumnMetaMapBuilder.build(),
                columnMetaToColRefMapBuilder.build(),
                Operator.DEFAULT_LIMIT,
                null,
                null);
        return new LogicalPlan(new OptExprBuilder(scanOperator, Collections.emptyList(),
                new ExpressionMapping(new Scope(RelationId.of(node), node.getRelationFields()), outputVariables)),
                outputVariables, List.of());
    }

    @Override
    public LogicalPlan visitNormalizedTableFunction(NormalizedTableFunctionRelation node, ExpressionMapping context) {
        if (node.getRight() instanceof TableFunctionRelation
                && ((TableFunctionRelation) node.getRight()).getQueryTable() != null) {
            return visit(node.getRight(), context);
        }

        LogicalPlan plan = visitJoin(node, context);
        // Column prune, only the table function columns should be returned.
        OptExprBuilder rootBuilder = plan.getRootBuilder();
        rootBuilder.setExpressionMapping(rootBuilder.getInputs().get(1).getExpressionMapping());
        // The output columns must match the pruned mapping too: JOIN ... USING reads them by position.
        return new LogicalPlan(rootBuilder, rootBuilder.getFieldMappings(), plan.getCorrelation());
    }

    @Override
    public LogicalPlan visitPivotRelation(PivotRelation node, ExpressionMapping context) {
        LogicalPlan queryPlan = visit(node.getQuery());

        // aggregate
        List<Expr> groupKeys = node.getGroupByKeys();
        List<FunctionCallExpr> aggFunctions = node.getRewrittenAggFunctions();
        QueryTransformer queryTransformer = new QueryTransformer(columnRefFactory, session, cteContext,
                mvTransformerContext);
        OptExprBuilder input = queryPlan.getRootBuilder();

        // Every pivot value gets agg(CASE WHEN <pivot columns> = <value> THEN <argument> END) with the same argument of
        // the measure. When an argument contains a subquery, project it once below the aggregation, so that each CASE
        // reads that column instead of planning the subquery again for every pivot value: 20 NOT IN subqueries with 11
        // pivot values were planned 220 times, and concurrent EXPLAINs of such a PIVOT exhausted the FE heap (RB-1380).
        List<Expr> measureArguments = new ArrayList<>();
        for (PivotAggregation pivotAggregation : node.getAggregateFunctions()) {
            Expr argument = pivotAggregation.getFunctionCallExpr().getChild(0);
            if (argument != null && !argument.isConstant() && !measureArguments.contains(argument)) {
                measureArguments.add(argument);
            }
        }
        if (measureArguments.stream().anyMatch(argument -> argument.contains(Subquery.class))) {
            List<Expr> projected = new ArrayList<>(groupKeys);
            projected.addAll(node.getPivotColumns());
            projected.addAll(measureArguments);
            input = queryTransformer.project(input, projected);
        }

        OptExprBuilder builder = queryTransformer.aggregate(
                input, groupKeys, aggFunctions, null, ImmutableList.of());

        // output
        LogicalAggregationOperator aggregationOperator = (LogicalAggregationOperator) builder.getRoot().getOp();
        List<ColumnRefOperator> output = new ArrayList<>(aggregationOperator.getGroupingKeys());
        for (Expr agg : aggFunctions) {
            ColumnRefOperator ref = builder.getExpressionMapping().get(agg);
            output.add(ref);
        }

        ExpressionMapping mapping = new ExpressionMapping(node.getScope(), output);
        builder.setExpressionMapping(mapping);
        return new LogicalPlan(builder, output, List.of());
    }


    private ScalarOperator buildJoinUsingPredicate(JoinRelation node, LogicalPlan leftPlan, LogicalPlan rightPlan) {
        List<String> usingColumns = node.getUsingColNames();
        List<ScalarOperator> predicates = new ArrayList<>();

        List<Field> leftFields = node.getLeft().getRelationFields().getAllFields();
        List<Field> rightFields = node.getRight().getRelationFields().getAllFields();
        List<ColumnRefOperator> leftOutputColumns = leftPlan.getOutputColumn();
        List<ColumnRefOperator> rightOutputColumns = rightPlan.getOutputColumn();

        for (String usingColName : usingColumns) {
            ColumnRefOperator leftCol = findColumnByName(leftFields, leftOutputColumns, usingColName);
            ColumnRefOperator rightCol = findColumnByName(rightFields, rightOutputColumns, usingColName);

            if (leftCol != null && rightCol != null) {
                predicates.add(new BinaryPredicateOperator(BinaryType.EQ, leftCol, rightCol));
            }
        }

        ScalarOperator onPredicate = Utils.compoundAnd(predicates);
        return new ScalarOperatorRewriter().rewrite(onPredicate, ScalarOperatorRewriter.DEFAULT_REWRITE_RULES);
    }

    private ColumnRefOperator findColumnByName(List<Field> fields, List<ColumnRefOperator> columns, String name) {
        for (int i = 0; i < fields.size() && i < columns.size(); i++) {
            if (name.equalsIgnoreCase(fields.get(i).getName())) {
                return columns.get(i);
            }
        }
        return null;
    }

    /**
     * Build LogicalPlan for FULL OUTER JOIN USING by adding COALESCE projection.
     * For FULL OUTER JOIN USING, SQL standard requires USING columns to be merged using COALESCE.
     * Example:
     * <pre>
     * FULL OUTER JOIN t1(id INT) and t2(id BIGINT) USING(id)
     *
     * Generated plan:
     * Project: [COALESCE(CAST(t1.id AS BIGINT), t2.id) AS id, ...]
     *   └─ Join: CAST(t1.id AS BIGINT) = t2.id
     * </pre>
     *
     * @param node The JOIN relation with USING clause
     * @param joinBuilder The join OptExprBuilder to wrap
     * @param leftPlan Left side plan, for resolving each USING column on the left
     * @param rightPlan Right side plan, for resolving each USING column on the right
     * @return LogicalPlan with COALESCE projection for USING columns
     */
    public LogicalPlan buildFullOuterJoinUsingPlan(JoinRelation node, OptExprBuilder joinBuilder,
                                                  LogicalPlan leftPlan, LogicalPlan rightPlan) {
        List<String> usingColumns = node.getUsingColNames();
        List<Field> leftFields = node.getLeft().getRelationFields().getAllFields();
        List<Field> rightFields = node.getRight().getRelationFields().getAllFields();

        // The join's field mappings already line up with the scope produced by the analyzer:
        // the USING columns in usingColNames order, then each side's remaining columns. Only
        // the USING slots are rewritten, so the projection keeps one column per scope field.
        List<ColumnRefOperator> outputs = new ArrayList<>(joinBuilder.getExpressionMapping().getFieldMappings());
        Map<ColumnRefOperator, ScalarOperator> coalesceExprs = new HashMap<>();
        ScalarOperatorRewriter rewriter = new ScalarOperatorRewriter();

        for (int i = 0; i < usingColumns.size(); i++) {
            String colName = usingColumns.get(i);
            // Resolve through the relation fields, whose names are the USING names. A column
            // ref carries its own name, which an alias makes unrelated to the USING column.
            ColumnRefOperator leftCol = findColumnByName(leftFields, leftPlan.getOutputColumn(), colName);
            ColumnRefOperator rightCol = findColumnByName(rightFields, rightPlan.getOutputColumn(), colName);
            // deduplicateUsingColumns resolved the same names to build these slots, so a miss
            // here means the slots no longer line up with usingColumns.
            Preconditions.checkState(leftCol != null && rightCol != null,
                    "USING column %s is not resolvable on both sides of the join", colName);

            // Feed createCoalesceOperator the same rewritten pair buildJoinUsingPredicate builds for
            // this column, so the merged column's type is resolved exactly as before.
            ScalarOperator eq = rewriter.rewrite(
                    new BinaryPredicateOperator(BinaryType.EQ, leftCol, rightCol),
                    ScalarOperatorRewriter.DEFAULT_REWRITE_RULES);
            ScalarOperator coalesceExpr = createCoalesceOperator(eq.getChild(0), eq.getChild(1));
            ColumnRefOperator coalesceCol = columnRefFactory.create(colName, coalesceExpr.getType(), true);
            outputs.set(i, coalesceCol);
            coalesceExprs.put(coalesceCol, coalesceExpr);
        }

        Map<ColumnRefOperator, ScalarOperator> projections = new HashMap<>();
        for (ColumnRefOperator col : outputs) {
            projections.put(col, coalesceExprs.getOrDefault(col, col));
        }

        LogicalProjectOperator projectOperator = new LogicalProjectOperator(projections);
        OptExprBuilder projectBuilder = joinBuilder.withNewRoot(projectOperator);

        ExpressionMapping outputMapping = new ExpressionMapping(node.getScope(), outputs);
        for (int i = 0; i < usingColumns.size(); i++) {
            outputMapping.put(new SlotRef(null, usingColumns.get(i)), outputs.get(i));
        }

        projectBuilder.setExpressionMapping(outputMapping);
        return new LogicalPlan(projectBuilder, outputs, List.of());
    }

    // leftOp/rightOp are the join's own column refs, shared with its ON predicate. A string-to-string
    // cast evaluates to its input, and folding one away retypes that shared ref in place, so never
    // build one here.
    private ScalarOperator castToCommonType(ScalarOperator op, Type commonType) {
        Type type = op.getType();
        if (type.equals(commonType) || (type.isStringType() && commonType.isStringType())) {
            return op;
        }
        return foldCast(new CastOperator(commonType, op, true));
    }

    private ScalarOperator createCoalesceOperator(ScalarOperator leftOp, ScalarOperator rightOp) {
        Type leftType = leftOp.getType();
        Type rightType = rightOp.getType();
        Type commonType = TypeManager.getCommonType(leftType, rightType);
        if (!commonType.isValid()) {
            commonType = leftType;
        }

        ScalarOperator leftCasted = castToCommonType(leftOp, commonType);
        ScalarOperator rightCasted = castToCommonType(rightOp, commonType);

        Type[] argTypes = new Type[] {commonType, commonType};
        com.starrocks.catalog.Function coalesceFunction =
                com.starrocks.sql.ast.expression.ExprUtils.getBuiltinFunction(
                        FunctionSet.COALESCE, argTypes,
                        com.starrocks.catalog.Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF);

        return new CallOperator(FunctionSet.COALESCE, commonType,
                Lists.newArrayList(leftCasted, rightCasted), coalesceFunction);
    }

    /**
     * Deduplicate USING columns from the output column list to match the deduplicated scope.
     * For JOIN USING, QueryAnalyzer already deduplicated fields in the scope.
     * We need to match this by selecting the appropriate column from left or right side.
     *
     * - For RIGHT OUTER JOIN: Keep right-side USING columns
     * - Otherwise (including FULL OUTER JOIN): Keep left-side USING columns
     *
     * The USING columns come first, in usingColNames order.
     * {@link #buildFullOuterJoinUsingPlan} relies on that to rewrite them by index.
     */
    private List<ColumnRefOperator> deduplicateUsingColumns(JoinRelation node,
                                                            List<ColumnRefOperator> leftColumns,
                                                            List<ColumnRefOperator> rightColumns) {
        List<ColumnRefOperator> result = new ArrayList<>();
        Set<String> usingColSet = node.getUsingColNames().stream()
                .map(String::toLowerCase)
                .collect(Collectors.toSet());

        List<Field> leftFields = node.getLeft().getRelationFields().getAllFields();
        List<Field> rightFields = node.getRight().getRelationFields().getAllFields();

        boolean preferRight = node.getJoinOp().isRightOuterJoin();

        // Add USING columns (one from preferred side based on join type)
        List<Field> preferredFields = preferRight ? rightFields : leftFields;
        List<ColumnRefOperator> preferredColumns = preferRight ? rightColumns : leftColumns;

        for (String usingCol : node.getUsingColNames()) {
            ColumnRefOperator col = findColumnByName(preferredFields, preferredColumns, usingCol);
            if (col != null) {
                result.add(col);
            }
        }

        // Add non-USING columns from both sides (left first, then right)
        for (int i = 0; i < leftFields.size(); i++) {
            if (leftFields.get(i).getName() == null || !usingColSet.contains(leftFields.get(i).getName().toLowerCase())) {
                result.add(leftColumns.get(i));
            }
        }

        for (int i = 0; i < rightFields.size(); i++) {
            if (rightFields.get(i).getName() == null || !usingColSet.contains(rightFields.get(i).getName().toLowerCase())) {
                result.add(rightColumns.get(i));
            }
        }

        return result;
    }

    /**
     * The process is as follows:
     * Step1. Parse each conjunct of joinOnPredicate(Expr), and transforming to ScalarOperator.
     * Step2. Compound those conjuncts(ScalarOperator) together, and perform all the scalar rewritten rules, during which
     * some applyOperators may not necessary anymore.
     * Step3. Process each conjunct of output from step2, and perform subquery rewrite rule, attaching applyOperator to the
     * corresponding(left or right) logical plan
     * Step4. Compound those conjuncts from step3 together again as the final joinOnPredicate(ScalarOperator)
     */
    private Triple<ScalarOperator, OptExprBuilder, OptExprBuilder> parseJoinOnPredicate(
            JoinRelation node, OptExprBuilder leftOpt, OptExprBuilder rightOpt,
            List<ColumnRefOperator> leftOutputColumns, List<ColumnRefOperator> rightOutputColumns,
            ExpressionMapping expressionMapping) {
        // Step1
        List<Expr> exprConjuncts = AnalyzerUtils.extractConjuncts(node.getOnPredicate());

        List<ScalarOperator> scalarConjuncts = Lists.newArrayList();
        Map<ScalarOperator, SubqueryOperator> allSubqueryPlaceholders = Maps.newHashMap();
        // True means subquery related to join's left relation while false means right
        Map<ScalarOperator, Boolean> subqueryRelations = Maps.newHashMap();
        for (Expr exprConjunct : exprConjuncts) {
            ScalarOperator scalarConjunct;
            Map<ScalarOperator, SubqueryOperator> subqueryPlaceholders = Maps.newHashMap();
            if (isJoinLeftRelatedSubquery(node, exprConjunct)) {
                scalarConjunct = SqlToScalarOperatorTranslator.translate(exprConjunct,
                        expressionMapping, columnRefFactory,
                        session, cteContext, leftOpt, subqueryPlaceholders, true);
                allSubqueryPlaceholders.putAll(subqueryPlaceholders);
                subqueryPlaceholders.keySet().forEach(o -> subqueryRelations.put(o, true));
            } else {
                scalarConjunct = SqlToScalarOperatorTranslator.translate(exprConjunct,
                        expressionMapping, columnRefFactory,
                        session, cteContext, rightOpt, subqueryPlaceholders, true);
                allSubqueryPlaceholders.putAll(subqueryPlaceholders);
                subqueryPlaceholders.keySet().forEach(o -> subqueryRelations.put(o, false));
            }
            scalarConjuncts.add(scalarConjunct);
        }

        // Step2
        ScalarOperatorRewriter rewriter = new ScalarOperatorRewriter();
        ScalarOperator scalarOperator = rewriter.rewrite(
                Utils.compoundAnd(scalarConjuncts),
                ScalarOperatorRewriter.DEFAULT_REWRITE_RULES);
        //  If the on-predicate condition is rewrite to false.
        //  We need to extract the equivalence conditions to meet query analysis and
        //  avoid hash joins without equivalence conditions
        if (scalarOperator.isConstant() && scalarOperator.getType().isBoolean()
                && !node.getJoinOp().isCrossJoin() && !node.getJoinOp().isAnyInnerJoin()) {
            ScalarOperator scalarOperatorWithoutRewrite = Utils.compoundAnd(scalarConjuncts);
            List<BinaryPredicateOperator> eqPredicate = JoinHelper.getEqualsPredicate(
                    new ColumnRefSet(leftOutputColumns),
                    new ColumnRefSet(rightOutputColumns),
                    Utils.extractConjuncts(scalarOperatorWithoutRewrite));

            if (!eqPredicate.isEmpty()) {
                scalarOperator = Utils.compoundAnd(eqPredicate.get(0), scalarOperator);
            }
        }

        // Step3
        scalarConjuncts = Utils.extractConjuncts(scalarOperator);
        List<ScalarOperator> newScalarConjuncts = Lists.newArrayList();
        for (ScalarOperator scalarConjunct : scalarConjuncts) {
            boolean leftRelated = Utils.collect(scalarConjunct, ScalarOperator.class).stream()
                    .filter(subqueryRelations::containsKey)
                    .map(subqueryRelations::get)
                    .findAny()
                    .orElse(true);
            ScalarOperator newScalarConjunct;
            if (leftRelated) {
                Pair<ScalarOperator, OptExprBuilder> pair =
                        SubqueryUtils.rewriteScalarOperator(scalarConjunct, leftOpt, allSubqueryPlaceholders);
                newScalarConjunct = pair.first;
                leftOpt = pair.second;
            } else {
                Pair<ScalarOperator, OptExprBuilder> pair =
                        SubqueryUtils.rewriteScalarOperator(scalarConjunct, rightOpt, allSubqueryPlaceholders);
                newScalarConjunct = pair.first;
                rightOpt = pair.second;
            }
            newScalarConjuncts.add(newScalarConjunct);
        }

        // Step4
        return Triple.of(Utils.compoundAnd(newScalarConjuncts), leftOpt, rightOpt);
    }

    private boolean isJoinLeftRelatedSubquery(JoinRelation node, Expr joinOnConjunct) {
        List<Subquery> subqueries = Lists.newArrayList();

        List<Expr> elements = AnalyzerUtils.flattenPredicate(joinOnConjunct);
        List<Expr> predicateWithSubquery = Lists.newArrayList();
        for (Expr element : elements) {
            int oldSize = subqueries.size();
            element.collect(Subquery.class, subqueries);
            if (subqueries.size() > oldSize) {
                predicateWithSubquery.add(element);
            }
        }

        if (subqueries.size() > 1) {
            throw new SemanticException(PARSER_ERROR_MSG.unsupportedSubquery(ExprToSql.toSql(joinOnConjunct),
                    "contains more than one subquery"), joinOnConjunct.getPos());
        }

        if (subqueries.isEmpty()) {
            return true;
        }

        List<FieldId> correlatedFieldIds = collectCorrelatedFieldIds(extractSubqueryRelation(subqueries));

        /*
         * Apply comprises two children, R and E(r) respectively
         *         ApplyOperator
         *       /              \
         *   Outer:R        Inner: E(r)
         * Since join node has two relation, we should to determine which one(left or right or both)
         * is the outer relation of ApplyOperator for correlated subquery or expr in (un-correlated subquery),
         * usingLeftRelation = true, then the left relation of join will be the outer relation of apply
         * usingLeftRelation = false, then the right relation of join will be the outer relation of apply
         * TODO, both of the left and right relations should be taken into account, and it is not supported yet
         */
        final boolean usingLeftRelation;

        List<SlotRef> slotRefs = Lists.newArrayList();
        Expr predicate  = predicateWithSubquery.get(0);
        predicate.collect(SlotRef.class, slotRefs);
        RelationFields leftRelationFields = node.getLeft().getRelationFields();
        RelationFields rightRelationFields = node.getRight().getRelationFields();
        boolean refLeftNodeCols =
                slotRefs.stream().anyMatch(slotRef -> !leftRelationFields.resolveFields(slotRef).isEmpty());
        boolean refRightNodeCols =
                slotRefs.stream().anyMatch(slotRef -> !rightRelationFields.resolveFields(slotRef).isEmpty());

        boolean correlatedLeftNode = false;
        boolean correlatedRightNode = false;
        for (FieldId correlatedFieldId : correlatedFieldIds) {
            Field field = node.getRelationFields().getAllFields().get(correlatedFieldId.getFieldIndex());
            if (Objects.equals(node.getLeft().getResolveTableName(), field.getRelationAlias())) {
                correlatedLeftNode = true;
            } else if (Objects.equals(node.getRight().getResolveTableName(), field.getRelationAlias())) {
                correlatedRightNode = true;
            } else {
                Preconditions.checkState(false, "Cannot find field %s in outer scope", field);
            }
        }

        if (predicate instanceof InPredicate &&
                (refLeftNodeCols || correlatedLeftNode) && (refRightNodeCols || correlatedRightNode)) {
            throw new SemanticException(PARSER_ERROR_MSG.unsupportedSubquery(ExprToSql.toSql(predicate),
                    "referencing columns from more than one table"), predicate.getPos());
        }

        if (correlatedFieldIds.isEmpty()) {
            usingLeftRelation = refLeftNodeCols;
        } else if (correlatedLeftNode && correlatedRightNode) {
            throw new SemanticException(PARSER_ERROR_MSG.unsupportedSubquery(ExprToSql.toSql(predicate),
                    "referencing columns from more than one table"), predicate.getPos());
        } else {
            usingLeftRelation = correlatedLeftNode;
        }

        return usingLeftRelation;
    }

    private Map<ColumnRefOperator, ColumnRefOperator> checkCtePlanOutput(int cteId, LogicalPlan childPlan, CTERelation cte) {
        Map<ColumnRefOperator, ColumnRefOperator> cteOutputColumnRefMap = Maps.newHashMap();
        ExpressionMapping expressionMapping = cteContext.getCteExpressions().get(cteId);
        if (expressionMapping == null) {
            throw new StarRocksPlannerException(INTERNAL_ERROR, "CTE %s not found in cteExpressions", cte.getName());
        }

        if (childPlan.getOutputColumn().size() != expressionMapping.getFieldMappings().size()) {
            throw new StarRocksPlannerException(INTERNAL_ERROR,
                    "CTE %s output column size mismatch. plan output: %s, cte definition output: %s",
                    cte.getName(), childPlan.getOutputColumn(), expressionMapping.getFieldMappings());
        }

        for (int i = 0; i < expressionMapping.getFieldMappings().size(); i++) {
            ColumnRefOperator childColumn = childPlan.getOutputColumn().get(i);
            ColumnRefOperator produceColumn = expressionMapping.getFieldMappings().get(i);
            if (!childColumn.getType().equals(produceColumn.getType())) {
                throw new StarRocksPlannerException(INTERNAL_ERROR,
                        "CTE %s output column type mismatch. plan output: %s, cte definition output: %s",
                        cte.getName(), childColumn, produceColumn);
            }

            if (childColumn.isNullable() != produceColumn.isNullable()) {
                throw new StarRocksPlannerException(INTERNAL_ERROR,
                        "CTE %s output column nullable mismatch. plan output: %s, cte definition output: %s",
                        cte.getName(), childColumn, produceColumn);
            }
            cteOutputColumnRefMap.put(childColumn, produceColumn);
        }
        return cteOutputColumnRefMap;
    }

    private static QueryRelation extractSubqueryRelation(List<Subquery> subqueries) {
        Subquery subquery = subqueries.get(0);
        QueryStatement subqueryStmt = subquery.getQueryStatement();
        while ((subqueryStmt.getQueryRelation() instanceof SubqueryRelation) &&
                ((SubqueryRelation) subqueryStmt.getQueryRelation()).isAnonymous()) {
            // Eliminate anonymous subqueries, like a in (((( select... ))))
            subqueryStmt = ((SubqueryRelation) subqueryStmt.getQueryRelation()).getQueryStatement();
        }
        return subqueryStmt.getQueryRelation();
    }

    // The columns of the outer scope that a subquery references. A subquery is not always a SELECT: it can be a
    // UNION / INTERSECT / EXCEPT, whose branches are checked one by one, or e.g. a VALUES list.
    private static List<FieldId> collectCorrelatedFieldIds(QueryRelation relation) {
        if (relation instanceof SelectRelation) {
            SelectRelation selectRelation = (SelectRelation) relation;
            RelationId subqueryRelationId = selectRelation.getRelation().getScope().getRelationId();
            return selectRelation.getColumnReferences().values().stream()
                    .filter(field -> !Objects.equals(subqueryRelationId, field.getRelationId()))
                    .collect(Collectors.toList());
        } else if (relation instanceof SetOperationRelation) {
            List<FieldId> fieldIds = Lists.newArrayList();
            for (QueryRelation branch : ((SetOperationRelation) relation).getRelations()) {
                fieldIds.addAll(collectCorrelatedFieldIds(branch));
            }
            return fieldIds;
        } else if (relation instanceof SubqueryRelation) {
            return collectCorrelatedFieldIds(((SubqueryRelation) relation).getQueryStatement().getQueryRelation());
        }
        return Lists.newArrayList();
    }

    private Map<ColumnRefOperator, ScalarOperator> generateNewConstMap(
            Map<ColumnRefOperator, ScalarOperator> leftConstMap, Map<ColumnRefOperator, ScalarOperator> rightConstMap,
            JoinOperator joinOperator) {
        // outJoin may generate null values, so it may not safe to use const value
        if (joinOperator.isAnyLeftOuterJoin()) {
            rightConstMap = new HashMap<>();
        } else if (joinOperator.isRightJoin()) {
            leftConstMap = new HashMap<>();
        } else if (joinOperator.isFullOuterJoin()) {
            leftConstMap = new HashMap<>();
            rightConstMap = new HashMap<>();
        }

        return Streams.concat(
                        leftConstMap.entrySet().stream(),
                        rightConstMap.entrySet().stream())
                .collect(Collectors.toMap(
                        Map.Entry::getKey,
                        Map.Entry::getValue,
                        (existing, replacement) -> existing));
    }
}
