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
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Function;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.SqlFunction;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.common.Pair;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.ExpressionAnalyzer;
import com.starrocks.sql.analyzer.IntervalSeconds;
import com.starrocks.sql.analyzer.RelationFields;
import com.starrocks.sql.analyzer.RelationId;
import com.starrocks.sql.analyzer.ResolvedField;
import com.starrocks.sql.analyzer.Scope;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.AstVisitorExtendInterface;
import com.starrocks.sql.ast.ParseNode;
import com.starrocks.sql.ast.QueryRelation;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.expression.AnalyticExpr;
import com.starrocks.sql.ast.expression.ArithmeticExpr;
import com.starrocks.sql.ast.expression.ArrayExpr;
import com.starrocks.sql.ast.expression.ArraySliceExpr;
import com.starrocks.sql.ast.expression.ArrowExpr;
import com.starrocks.sql.ast.expression.BetweenPredicate;
import com.starrocks.sql.ast.expression.BinaryPredicate;
import com.starrocks.sql.ast.expression.CaseExpr;
import com.starrocks.sql.ast.expression.CastExpr;
import com.starrocks.sql.ast.expression.CloneExpr;
import com.starrocks.sql.ast.expression.CollectionElementExpr;
import com.starrocks.sql.ast.expression.CompoundPredicate;
import com.starrocks.sql.ast.expression.DictQueryExpr;
import com.starrocks.sql.ast.expression.DictionaryGetExpr;
import com.starrocks.sql.ast.expression.ExistsPredicate;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprToSql;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.ast.expression.FieldReference;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.GroupingFunctionCallExpr;
import com.starrocks.sql.ast.expression.InPredicate;
import com.starrocks.sql.ast.expression.InformationFunction;
import com.starrocks.sql.ast.expression.IsNullPredicate;
import com.starrocks.sql.ast.expression.LambdaArgument;
import com.starrocks.sql.ast.expression.LambdaFunctionExpr;
import com.starrocks.sql.ast.expression.LargeInPredicate;
import com.starrocks.sql.ast.expression.LikeEscapeExpr;
import com.starrocks.sql.ast.expression.LikePredicate;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.MapExpr;
import com.starrocks.sql.ast.expression.MatchExpr;
import com.starrocks.sql.ast.expression.MultiInPredicate;
import com.starrocks.sql.ast.expression.NullLiteral;
import com.starrocks.sql.ast.expression.Parameter;
import com.starrocks.sql.ast.expression.Predicate;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.SubfieldExpr;
import com.starrocks.sql.ast.expression.Subquery;
import com.starrocks.sql.ast.expression.TimestampArithmeticExpr;
import com.starrocks.sql.ast.expression.UserVariableAssignExpr;
import com.starrocks.sql.ast.expression.UserVariableExpr;
import com.starrocks.sql.ast.expression.VariableExpr;
import com.starrocks.sql.common.ErrorType;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.optimizer.SubqueryUtils;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.operator.logical.LogicalApplyOperator;
import com.starrocks.sql.optimizer.operator.scalar.ArrayOperator;
import com.starrocks.sql.optimizer.operator.scalar.ArraySliceOperator;
import com.starrocks.sql.optimizer.operator.scalar.BetweenPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CaseWhenOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.CloneOperator;
import com.starrocks.sql.optimizer.operator.scalar.CollectionElementOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.DictQueryOperator;
import com.starrocks.sql.optimizer.operator.scalar.DictionaryGetOperator;
import com.starrocks.sql.optimizer.operator.scalar.ExistsPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.LambdaFunctionOperator;
import com.starrocks.sql.optimizer.operator.scalar.LargeInPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.LikePredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.MapOperator;
import com.starrocks.sql.optimizer.operator.scalar.MatchExprOperator;
import com.starrocks.sql.optimizer.operator.scalar.MultiInPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.operator.scalar.SubfieldOperator;
import com.starrocks.sql.optimizer.operator.scalar.SubqueryOperator;
import com.starrocks.sql.optimizer.rewrite.ScalarOperatorRewriter;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.type.DateType;
import com.starrocks.type.FunctionType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.InvalidType;
import com.starrocks.type.JsonType;
import com.starrocks.type.Type;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static com.starrocks.sql.common.UnsupportedException.unsupportedException;
import static java.util.Objects.requireNonNull;

/**
 * Translator from Expr to ScalarOperator
 */
public final class SqlToScalarOperatorTranslator {
    private static final Logger LOG = LogManager.getLogger(SqlToScalarOperatorTranslator.class);

    private SqlToScalarOperatorTranslator() {
    }

    public static ColumnRefOperator findOrCreateColumnRefForExpr(Expr expression, ExpressionMapping expressionMapping,
                                                                 Map<ColumnRefOperator, ScalarOperator> projections,
                                                                 ColumnRefFactory columnRefFactory) {
        ColumnRefOperator columnRef;
        ScalarOperator scalarOperator =
                SqlToScalarOperatorTranslator.translate(expression, expressionMapping, columnRefFactory);
        if (scalarOperator.isColumnRef()) {
            columnRef = (ColumnRefOperator) scalarOperator;
        } else if (scalarOperator.isVariable() && projections.containsValue(scalarOperator)) {
            columnRef = projections.entrySet().stream().filter(e -> scalarOperator.equals(e.getValue())).findAny().map(
                    Map.Entry::getKey).orElse(null);
            Preconditions.checkNotNull(columnRef);
        } else {
            columnRef = columnRefFactory.create(expression, expression.getType(), scalarOperator.isNullable());
        }
        projections.put(columnRef, scalarOperator);
        return columnRef;
    }

    public static ScalarOperator translate(Expr expression, ExpressionMapping expressionMapping,
                                           ColumnRefFactory columnRefFactory) {
        return translate(expression, expressionMapping, null, columnRefFactory);
    }

    public static ScalarOperator translate(Expr expression, ExpressionMapping expressionMapping,
                                           List<ColumnRefOperator> correlation, ColumnRefFactory columnRefFactory) {
        return translate(expression, expressionMapping, correlation, columnRefFactory,
                null, null, null, null, false);
    }

    public static ScalarOperator translate(Expr expression, ExpressionMapping expressionMapping,
                                           ColumnRefFactory columnRefFactory,
                                           ConnectContext session, CTETransformerContext cteContext,
                                           OptExprBuilder builder,
                                           Map<ScalarOperator, SubqueryOperator> subqueryPlaceholders,
                                           boolean useSemiAnti) {
        List<ColumnRefOperator> correlation = Lists.newArrayList();
        ScalarOperator scalarOperator = translate(expression, expressionMapping, correlation, columnRefFactory,
                session, cteContext, builder, subqueryPlaceholders, useSemiAnti);
        if (!correlation.isEmpty()) {
            throw unsupportedException("Only support use correlated columns in the where clause of subqueries");
        }
        return scalarOperator;
    }

    public static ScalarOperator translate(Expr expression, ExpressionMapping expressionMapping,
                                           List<ColumnRefOperator> correlation, ColumnRefFactory columnRefFactory,
                                           ConnectContext session, CTETransformerContext cteContext,
                                           OptExprBuilder builder,
                                           Map<ScalarOperator, SubqueryOperator> subqueryPlaceholders,
                                           boolean useSemiAnti) {
        ColumnRefOperator columnRefOperator = expressionMapping.get(expression);
        if (columnRefOperator != null) {
            if (expression instanceof GroupingFunctionCallExpr) {
                ScalarOperator constOperator = expressionMapping.getConstOperator(columnRefOperator);
                return constOperator == null ? columnRefOperator : constOperator;
            }
            return columnRefOperator;
        }

        Visitor visitor = new Visitor(expressionMapping, columnRefFactory, correlation,
                session, cteContext, builder, subqueryPlaceholders);

        List<Subquery> subqueries = Lists.newArrayList();
        expression.collect(Subquery.class, subqueries);
        Context ctx = new Context(!subqueries.isEmpty(), useSemiAnti, Collections.emptyList());

        ScalarOperator result = visitor.visit(expression, ctx);

        ScalarOperatorRewriter scalarRewriter = new ScalarOperatorRewriter();
        result = scalarRewriter.rewrite(result, ScalarOperatorRewriter.DEFAULT_REWRITE_RULES);

        result = ScalarOperatorRewriter.replaceScalarOperatorByColumnRef(result,
                expressionMapping.getGeneratedColumnExprOpToColumnRef());

        requireNonNull(result, "translated expression is null");
        return result;
    }

    public static ScalarOperator translate(Expr expression) {
        IgnoreSlotVisitor visitor = new IgnoreSlotVisitor(expression);
        return visitor.visit(expression, new Context());
    }

    public static ScalarOperator translateWithSlotRef(Expr expr,
                                                      java.util.function.Function<SlotRef, ? extends ScalarOperator> resolver) {
        ResolveSlotVisitor visitor = new ResolveSlotVisitor(resolver);
        return visitor.visit(expr, new Context());
    }

    public static ScalarOperator translateLoadExpr(Expr expr,
                                                   java.util.function.Function<SlotRef, ColumnRefOperator> slotResolver) {
        LoadExprVisitor visitor = new LoadExprVisitor(slotResolver);
        return visitor.visit(expr, new Context());
    }

    private static final class Context {

        public final boolean hasSubquery;
        public final boolean useSemiAnti;

        // only for recording outer exprs to an un-correlate subquery in a predicate
        public final List<Expr> outerExprs;

        public Context() {
            this.hasSubquery = false;
            this.useSemiAnti = false;
            this.outerExprs = Collections.emptyList();
        }

        public Context(boolean hasSubquery, boolean useSemiAnti, List<Expr> outerExprs) {
            this.hasSubquery = hasSubquery;
            this.useSemiAnti = useSemiAnti;
            this.outerExprs = outerExprs;
        }

        public Context clone(Expr node) {
            if (!hasSubquery) {
                return this;
            }
            List<Expr> res = findOuterExprs(node);
            if (!this.useSemiAnti && outerExprs.isEmpty()) {
                return this;
            }
            return new Context(true, false, res);
        }

        private List<Expr> findOuterExprs(Expr node) {
            List<Expr> res = Lists.newArrayList();
            if (node instanceof Predicate && node.getChildren().stream().anyMatch(Subquery.class::isInstance)) {
                for (Expr child : node.getChildren()) {
                    if (collectSubqueryNum(child) == 0) {
                        res.add(child);
                    }
                }
            }
            return res;
        }

        private int collectSubqueryNum(Expr node) {
            int num = 0;
            for (Expr child : node.getChildren()) {
                if (num > 0) {
                    return num;
                }
                if (child instanceof Subquery) {
                    num++;
                } else {
                    num += collectSubqueryNum(child);
                }
            }
            return num;
        }
    }

    private static class Visitor implements AstVisitorExtendInterface<ScalarOperator, Context> {
        private ExpressionMapping expressionMapping;
        // protected so that nested subclasses (LoadExprVisitor) can reach the factory-scoped
        // lambda-arg cache. javac rejects inherited private access here even though both classes
        // are nestmates of the enclosing top-level class.
        protected final ColumnRefFactory columnRefFactory;
        private final List<ColumnRefOperator> correlation;
        private final ConnectContext session;
        private final CTETransformerContext cteContext;
        public final OptExprBuilder builder;
        public final Map<ScalarOperator, SubqueryOperator> subqueryPlaceholders;

        public Visitor(ExpressionMapping expressionMapping, ColumnRefFactory columnRefFactory,
                       List<ColumnRefOperator> correlation, ConnectContext session,
                       CTETransformerContext cteContext, OptExprBuilder builder,
                       Map<ScalarOperator, SubqueryOperator> subqueryPlaceholders) {
            this.expressionMapping = expressionMapping;
            this.columnRefFactory = columnRefFactory;
            if (correlation == null) {
                this.correlation = Lists.newArrayList();
            } else {
                this.correlation = correlation;
            }
            this.session = session;
            this.cteContext = cteContext;
            this.builder = builder;
            this.subqueryPlaceholders = subqueryPlaceholders;
        }

        protected boolean isInLambdaScope() {
            return expressionMapping.getScope().isLambdaScope();
        }

        @Override
        public ScalarOperator visit(ParseNode node, Context context) {
            Expr expr = (Expr) node;
            if (!expressionMapping.getExpressionToColumns().isEmpty() &&
                    !expr.isConstant()) {
                ScalarOperator res = Utils.getValueIfExists(expressionMapping.getExpressionToColumns(), expr);
                if (res != null) {
                    ScalarOperator constantOperator = expressionMapping.getColumnRefToConstOperators().get(res);
                    return constantOperator == null ? res : constantOperator;
                }
            }

            return node.accept(this, context);
        }

        @Override
        public ScalarOperator visitParameterExpr(Parameter node, Context context) {
            if (node.getExpr() == null) {
                throw new SemanticException("Unknown parameter");
            }
            return visit(node.getExpr());
        }

        @Override
        public ScalarOperator visitSlot(SlotRef node, Context context) {
            ResolvedField resolvedField =
                    expressionMapping.getScope().resolveField(node, expressionMapping.getOuterScopeRelationId());
            ColumnRefOperator columnRefOperator =
                    expressionMapping.getColumnRefWithIndex(resolvedField.getRelationFieldIndex());

            if (!expressionMapping.getScope().isLambdaScope() &&
                    resolvedField.getScope().getRelationId().equals(expressionMapping.getOuterScopeRelationId())) {
                correlation.add(columnRefOperator);
            }

            // If origin type is struct type, means that node contains subfield access
            if (node.getTrueOriginType().isStructType()) {
                Preconditions.checkArgument(node.getUsedStructFieldPos() != null, "StructType SlotRef must have" +
                        "an non-empty usedStructFiledPos!");
                Preconditions.checkArgument(node.getUsedStructFieldPos().size() > 0);
                return SubfieldOperator.build(columnRefOperator, node.getOriginType(), node.getUsedStructFieldPos());
            }

            ScalarOperator constOperator = expressionMapping.getConstOperator(columnRefOperator);
            if (constOperator != null) {
                // this columnRefOp is generated by project's const expr
                // instead of using project's output columnRef, we replace it with const expr
                // because project operator in BE will unpacking const column
                // if using columnRefOp instead of const expr, BE will lose some opportunities to optimize const expr
                return constOperator;
            }
            return columnRefOperator;
        }

        @Override
        public ScalarOperator visitSubfieldExpr(SubfieldExpr node, Context context) {
            Preconditions.checkArgument(node.getChildren().size() == 1);
            ScalarOperator child = visit(node.getChild(0), context);
            return new SubfieldOperator(child, node.getType(), node.getFieldNames());
        }

        @Override
        public ScalarOperator visitFieldReference(FieldReference node, Context context) {
            return expressionMapping.getColumnRefWithIndex(node.getFieldIndex());
        }

        @Override
        public ScalarOperator visitArrayExpr(ArrayExpr node, Context context) {
            List<ScalarOperator> arrayElements = new ArrayList<>();
            for (Expr expr : node.getChildren()) {
                arrayElements.add(visit(expr, context.clone(node)));
            }

            return new ArrayOperator(node.getType(), node.isNullable(), arrayElements);
        }

        @Override
        public ScalarOperator visitMapExpr(MapExpr node, Context context) {
            List<ScalarOperator> mapElements = new ArrayList<>();
            for (Expr expr : node.getChildren()) {
                mapElements.add(visit(expr, context.clone(node)));
            }
            return new MapOperator(node.getType(), mapElements);
        }

        @Override
        public ScalarOperator visitCollectionElementExpr(CollectionElementExpr node, Context context) {
            Preconditions.checkState(node.getChildren().size() == 2);
            ScalarOperator collectionOperator = visit(node.getChild(0), context.clone(node));
            ScalarOperator subscriptOperator = visit(node.getChild(1), context.clone(node));
            return new CollectionElementOperator(node.getType(), collectionOperator, subscriptOperator,
                    node.isCheckIsOutOfBounds());
        }

        @Override
        public ScalarOperator visitArraySliceExpr(ArraySliceExpr node, Context context) {
            ScalarOperator arrayOperator = visit(node.getChild(0), context.clone(node));
            ScalarOperator lowerBound = visit(node.getChild(1), context.clone(node));
            ScalarOperator upperBound = visit(node.getChild(2), context.clone(node));
            return new ArraySliceOperator(node.getType(), Lists.newArrayList(arrayOperator, lowerBound, upperBound));
        }

        @Override
        public ScalarOperator visitArrowExpr(ArrowExpr node, Context context) {
            Preconditions.checkArgument(node.getChildren().size() == 2);

            // TODO(mofei) make it more elegant
            Function func = GlobalStateMgr.getCurrentState().getFunction(FunctionSet.JSON_QUERY_FUNC,
                    Function.CompareMode.IS_IDENTICAL);
            Preconditions.checkNotNull(func, "json_query function not exists");

            List<ScalarOperator> arguments = node.getChildren()
                    .stream()
                    .map(child -> visit(child, context.clone(node)))
                    .collect(Collectors.toList());
            return new CallOperator(
                    FunctionSet.JSON_QUERY,
                    JsonType.JSON,
                    arguments,
                    func);
        }

        @Override
        public ScalarOperator visitLambdaFunctionExpr(LambdaFunctionExpr node,
                                                      Context context) {
            Preconditions.checkArgument(node.getChildren().size() >= 2);
            List<ColumnRefOperator> refs = Lists.newArrayList();
            List<LambdaArgument> args = Lists.newArrayList();
            for (int i = 1; i < node.getChildren().size(); ++i) {
                args.add((LambdaArgument) node.getChild(i));
                refs.add((ColumnRefOperator) visit(node.getChild(i), context.clone(node)));
            }
            Scope scope = new Scope(args, expressionMapping.getScope());
            ExpressionMapping old = expressionMapping;
            expressionMapping = new ExpressionMapping(scope, refs, expressionMapping, null);
            ScalarOperator lambda = visit(node.getChild(0), context.clone(node));
            expressionMapping = old; // recover it
            return new LambdaFunctionOperator(refs, lambda, FunctionType.FUNCTION);
        }

        @Override
        public ScalarOperator visitLambdaArguments(LambdaArgument node, Context context) {
            // Cache by AST identity on the factory so repeated visits within one plan share the same id,
            // while a re-plan (new factory) starts fresh.
            return columnRefFactory.computeLambdaArgRefIfAbsent(node,
                    n -> columnRefFactory.create(n.getName(), n.getType(), n.isNullable(), true));
        }

        @Override
        public ScalarOperator visitCompoundPredicate(CompoundPredicate node,
                                                     Context context) {
            switch (node.getOp()) {
                case AND:
                    return new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND,
                            visit(node.getChild(0), context), visit(node.getChild(1), context));
                case OR:
                    return new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR,
                            visit(node.getChild(0), context.clone(node)),
                            visit(node.getChild(1), context.clone(node)));
                case NOT:
                    return new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.NOT,
                            visit(node.getChild(0), context.clone(node)));
                default:
                    throw new UnsupportedOperationException("nonsupport compound predicate type");
            }
        }

        @Override
        public ScalarOperator visitBetweenPredicate(BetweenPredicate node, Context context)
                throws SemanticException {
            return new BetweenPredicateOperator(node.isNotBetween(),
                    visit(node.getChild(0), context.clone(node)),
                    visit(node.getChild(1), context.clone(node)),
                    visit(node.getChild(2), context.clone(node)));
        }

        @Override
        public ScalarOperator visitBinaryPredicate(BinaryPredicate node, Context context) {
            return new BinaryPredicateOperator(node.getOp(),
                    visit(node.getChild(0), context.clone(node)),
                    visit(node.getChild(1), context.clone(node)));
        }

        @Override
        public ScalarOperator visitExistsPredicate(ExistsPredicate node, Context context)
                throws SemanticException {
            if (!(node.getChild(0) instanceof Subquery)) {
                return new ExistsPredicateOperator(node.isNotExists(), node.getChildren()
                        .stream()
                        .map(child -> visit(child, context.clone(node)))
                        .toArray(ScalarOperator[]::new));
            }

            QueryStatement queryStatement = ((Subquery) node.getChild(0)).getQueryStatement();
            QueryRelation relation = queryStatement.getQueryRelation();
            LogicalPlan subqueryPlan = SubqueryUtils.getLogicalPlan(session, cteContext, columnRefFactory,
                    relation, builder.getExpressionMapping());

            List<ColumnRefOperator> rightColRefs = subqueryPlan.getOutputColumn();
            ColumnRefOperator rightColRef = rightColRefs.get(0);

            ExistsPredicateOperator existsPredicateOperator =
                    new ExistsPredicateOperator(node.isNotExists(), rightColRef);

            ColumnRefOperator outputPredicateRef = columnRefFactory.create(node, node.getType(), node.isNullable());
            LogicalApplyOperator applyOperator = LogicalApplyOperator.builder().setOutput(outputPredicateRef)
                    .setSubqueryOperator(existsPredicateOperator)
                    .setCorrelationColumnRefs(subqueryPlan.getCorrelation())
                    .setUseSemiAnti(context.useSemiAnti).build();

            SubqueryOperator subqueryOperator = new SubqueryOperator(rightColRef.getType(), queryStatement,
                    applyOperator, subqueryPlan.getRootBuilder());

            subqueryPlaceholders.put(outputPredicateRef, subqueryOperator);

            return outputPredicateRef;
        }

        @Override
        public ScalarOperator visitArithmeticExpr(ArithmeticExpr node, Context context) {
            Function arithmeticFn = ExpressionAnalyzer.getArithmeticFunction(node);
            if (node.getOp().getPos() == ArithmeticExpr.OperatorPosition.BINARY_INFIX) {
                ScalarOperator left = visit(node.getChild(0), context.clone(node));
                ScalarOperator right = visit(node.getChild(1), context.clone(node));

                return new CallOperator(node.getOp().getName(), node.getType(), Lists.newArrayList(left, right), arithmeticFn);
            } else if (node.getOp().getPos() == ArithmeticExpr.OperatorPosition.UNARY_PREFIX) {
                ScalarOperator child = visit(node.getChild(0), context.clone(node));
                return new CallOperator(node.getOp().getName(), node.getType(), Lists.newArrayList(child), arithmeticFn);
            } else if (node.getOp().getPos() == ArithmeticExpr.OperatorPosition.UNARY_POSTFIX) {
                throw unsupportedException("nonsupport arithmetic expr");
            } else {
                throw unsupportedException("nonsupport arithmetic expr");
            }
        }

        @Override
        public ScalarOperator visitTimestampArithmeticExpr(TimestampArithmeticExpr node,
                                                           Context context) {
            List<ScalarOperator> arguments = Lists.newArrayList();
            for (Expr argument : node.getChildren()) {
                arguments.add(visit(argument, context.clone(node)));
            }

            Function fn = ExprUtils.getTimestampArithmeticFunction(node);
            Preconditions.checkNotNull(fn, "TimestampArithmeticExpr must resolve to a function");
            String fnName = fn.getFunctionName().getFunction();
            ScalarOperator fractionalSeconds = splitFractionalSeconds(fnName, node.getType(), arguments, node.getPos());
            if (fractionalSeconds != null) {
                return fractionalSeconds;
            }
            return new CallOperator(fnName, node.getType(), arguments, fn);
        }

        // seconds_add and seconds_sub take the amount as an INT, so `ts + INTERVAL '0.5' SECOND` would add NULL and
        // `ts + INTERVAL 1.5 SECOND` one second. A constant amount that is a decimal, a floating point number or a
        // string is added as whole seconds and microseconds instead:
        // `ts + INTERVAL 1.5 SECOND` is `microseconds_add(seconds_add(ts, 1), 500000)`.
        // Returns null if the call is not such an interval, and then it is built as it is.
        private static ScalarOperator splitFractionalSeconds(String fnName, Type returnType,
                                                             List<ScalarOperator> arguments, NodePosition pos) {
            boolean add = FunctionSet.SECONDS_ADD.equals(fnName);
            if (!add && !FunctionSet.SECONDS_SUB.equals(fnName)) {
                return null;
            }
            ScalarOperator amount = arguments.get(1);
            if (!amount.isConstantRef() && amount.isConstant()) {
                // A constant expression, as in `TIMESTAMPADD(SECOND, 0.25 + 0.25, ts)`, is folded here. Later on the
                // amount is cast to INT before constants are folded, which would drop the fraction.
                ScalarOperatorRewriter rewriter = new ScalarOperatorRewriter();
                amount = rewriter.rewrite(rewriter.rewrite(amount, ScalarOperatorRewriter.DEFAULT_TYPE_CAST_RULE),
                        ScalarOperatorRewriter.FOLD_CONSTANT_RULES);
            }
            BigDecimal seconds = constantSeconds(amount);
            if (seconds == null) {
                return null;
            }
            int[] wholeSecondsAndMicroseconds = IntervalSeconds.split(seconds, pos);
            if (wholeSecondsAndMicroseconds == null) {
                return null;
            }
            int wholeSeconds = wholeSecondsAndMicroseconds[0];
            int wholeMicroseconds = wholeSecondsAndMicroseconds[1];

            String microsecondsFn = add ? FunctionSet.MICROSECONDS_ADD : FunctionSet.MICROSECONDS_SUB;
            Type[] argTypes = {DateType.DATETIME, IntegerType.INT};
            ScalarOperator result = arguments.get(0);
            if (wholeSeconds != 0 || wholeMicroseconds == 0) {
                result = new CallOperator(fnName, returnType,
                        Lists.newArrayList(result, ConstantOperator.createInt(wholeSeconds)),
                        ExprUtils.getBuiltinFunction(fnName, argTypes, Function.CompareMode.IS_IDENTICAL));
            }
            if (wholeMicroseconds != 0) {
                result = new CallOperator(microsecondsFn, returnType,
                        Lists.newArrayList(result, ConstantOperator.createInt(wholeMicroseconds)),
                        ExprUtils.getBuiltinFunction(microsecondsFn, argTypes, Function.CompareMode.IS_IDENTICAL));
            }
            return result;
        }

        // The value of a constant decimal, floating point or string amount, or null for any other amount (also for a
        // string that is not a number, which is left to the cast to INT of the function argument)
        private static BigDecimal constantSeconds(ScalarOperator amount) {
            if (!(amount instanceof ConstantOperator) || ((ConstantOperator) amount).isNull()) {
                return null;
            }
            ConstantOperator constant = (ConstantOperator) amount;
            Type type = constant.getType();
            try {
                if (type.isDecimalOfAnyVersion()) {
                    return constant.getDecimal();
                } else if (type.isStringType()) {
                    return new BigDecimal(constant.getVarchar().trim());
                } else if (type.isFloatingPointType()) {
                    return BigDecimal.valueOf(constant.getDouble());
                }
            } catch (NumberFormatException e) {
                return null;
            }
            return null;
        }

        private LogicalPlan getSubqueryPlan(QueryStatement queryStatement) {
            QueryRelation relation = queryStatement.getQueryRelation();
            LogicalPlan subqueryPlan = SubqueryUtils.getLogicalPlan(session, cteContext, columnRefFactory,
                    relation, builder.getExpressionMapping());

            if (relation instanceof SelectRelation &&
                    !subqueryPlan.getCorrelation().isEmpty() && ((SelectRelation) relation).hasAggregation()) {
                throw new SemanticException(
                        "Unsupported correlated in predicate subquery with grouping or aggregation");
            }
            return subqueryPlan;
        }

        @Override
        public ScalarOperator visitMultiInPredicate(MultiInPredicate node, Context context) throws SemanticException {
            if (!(node.getChild(node.getNumberOfColumns()) instanceof Subquery)) {
                throw new SemanticException("multi-column IN predicate is only supported for subquery expressions");

            }
            // like the single-column IN: a subquery on the left side would be translated without a plan builder
            // and failed with a NullPointerException
            List<Expr> lhsSubQueries = Lists.newArrayList();
            for (int i = 0; i < node.getNumberOfColumns(); ++i) {
                node.getChild(i).collect(Subquery.class, lhsSubQueries);
            }
            if (!lhsSubQueries.isEmpty()) {
                throw new SemanticException("Subquery in left-side child of in-predicate is not supported");
            }
            QueryStatement queryStatement = ((Subquery) node.getChild(node.getNumberOfColumns())).getQueryStatement();
            LogicalPlan subqueryPlan = getSubqueryPlan(queryStatement);
            List<ColumnRefOperator> leftCorrelationColumns = Lists.newArrayList();
            List<ScalarOperator> leftExprs = Lists.newArrayList();
            for (int i = 0; i < node.getNumberOfColumns(); ++i) {
                ScalarOperator leftColRef = SqlToScalarOperatorTranslator.translate(node.getChild(i),
                        builder.getExpressionMapping(), leftCorrelationColumns, columnRefFactory);
                if (leftCorrelationColumns.size() > 0) {
                    throw new SemanticException("Unsupported complex nested in-subquery");
                }
                leftExprs.add(leftColRef);
            }
            List<ColumnRefOperator> rightColRefs = subqueryPlan.getOutputColumn();
            if (rightColRefs.size() != leftExprs.size()) {
                throw new SemanticException(
                        "subquery must return the same number of columns as provided by the IN predicate");
            }
            ScalarOperator inPredicateOperator = new MultiInPredicateOperator(node.isNotIn(), leftExprs, rightColRefs);
            ColumnRefOperator outputPredicateRef = columnRefFactory.create(inPredicateOperator,
                    inPredicateOperator.getType(), inPredicateOperator.isNullable());
            ((Subquery) node.getChild(node.getNumberOfColumns())).setUseSemiAnti(context.useSemiAnti);

            LogicalApplyOperator applyOperator = LogicalApplyOperator.builder().setOutput(outputPredicateRef)
                    .setSubqueryOperator(inPredicateOperator)
                    .setCorrelationColumnRefs(subqueryPlan.getCorrelation())
                    .setUseSemiAnti(context.useSemiAnti).build();

            // Note that the subquery operator type is not accurate, but we should never use it: MultiInPredicate should
            // be replaced by a semi-join earlier in logical planning. In particular, ImplicitCast rule throws an unhandled
            // exception for this operator.
            SubqueryOperator subqueryOperator = new SubqueryOperator(rightColRefs.get(0).getType(), queryStatement,
                    applyOperator, subqueryPlan.getRootBuilder());

            subqueryPlaceholders.put(outputPredicateRef, subqueryOperator);
            return outputPredicateRef;
        }

        public ScalarOperator visitLargeInPredicate(LargeInPredicate node, Context context) {
            List<ScalarOperator> children = node.getChildren().stream()
                    .map(child -> visit(child, context))
                    .collect(Collectors.toList());

            return new LargeInPredicateOperator(
                    node.getRawText(),
                    node.getRawConstantList(),
                    node.getConstantCount(),
                    node.isNotIn(),
                    node.getConstantType(),
                    children);
        }

        @Override
        public ScalarOperator visitInPredicate(InPredicate node, Context context)
                throws SemanticException {
            if (!(node.getChild(1) instanceof Subquery)) {
                // a literal IN list: a scalar subquery on either side is planned like anywhere else
                return new InPredicateOperator(node.isNotIn(),
                        node.getChildren().stream()
                                .map(child -> visit(child, context))
                                .toArray(ScalarOperator[]::new));
            }

            List<Expr> lhsSubQueries = Lists.newArrayList();
            node.getChild(0).collect(Subquery.class, lhsSubQueries);
            if (!lhsSubQueries.isEmpty()) {
                throw new SemanticException("Subquery in left-side child of in-predicate is not supported");
            }

            QueryStatement queryStatement = ((Subquery) node.getChild(1)).getQueryStatement();
            LogicalPlan subqueryPlan = getSubqueryPlan(queryStatement);

            List<ColumnRefOperator> leftCorrelationColumns = Lists.newArrayList();
            ScalarOperator leftColRef = SqlToScalarOperatorTranslator.translate(node.getChild(0),
                    builder.getExpressionMapping(), leftCorrelationColumns, columnRefFactory);

            if (leftCorrelationColumns.size() > 0) {
                throw new SemanticException("Unsupported complex nested in-subquery");
            }

            List<ColumnRefOperator> rightColRefs = subqueryPlan.getOutputColumn();
            if (rightColRefs.size() > 1) {
                throw new SemanticException("subquery must return a single column when used in InPredicate");
            }
            ColumnRefOperator rightColRef = rightColRefs.get(0);

            ScalarOperatorRewriter rewriter = new ScalarOperatorRewriter();
            ScalarOperator inPredicateOperator =
                    rewriter.rewrite(new InPredicateOperator(node.isNotIn(), true, leftColRef, rightColRef),
                            ScalarOperatorRewriter.DEFAULT_TYPE_CAST_RULE);
            ColumnRefOperator outputPredicateRef = columnRefFactory.create(inPredicateOperator,
                    inPredicateOperator.getType(), inPredicateOperator.isNullable());
            ((Subquery) node.getChild(1)).setUseSemiAnti(context.useSemiAnti);

            LogicalApplyOperator applyOperator = LogicalApplyOperator.builder().setOutput(outputPredicateRef)
                    .setSubqueryOperator(inPredicateOperator)
                    .setCorrelationColumnRefs(subqueryPlan.getCorrelation())
                    .setUseSemiAnti(context.useSemiAnti).build();

            SubqueryOperator subqueryOperator = new SubqueryOperator(rightColRef.getType(), queryStatement,
                    applyOperator, subqueryPlan.getRootBuilder());

            subqueryPlaceholders.put(outputPredicateRef, subqueryOperator);

            return outputPredicateRef;
        }

        @Override
        public ScalarOperator visitIsNullPredicate(IsNullPredicate node, Context context)
                throws SemanticException {
            return new IsNullPredicateOperator(node.isNotNull(),
                    visit(node.getChild(0), context.clone(node)));
        }

        @Override
        public ScalarOperator visitLikePredicate(LikePredicate node, Context context)
                throws SemanticException {
            ScalarOperator[] children = node.getChildren()
                    .stream()
                    .map(child -> visit(child, context.clone(node)))
                    .toArray(ScalarOperator[]::new);

            if (LikePredicate.Operator.LIKE.equals(node.getOp())) {
                return new LikePredicateOperator(LikePredicateOperator.LikeType.LIKE, node.hasExplicitEscape(), children);
            } else {
                return new LikePredicateOperator(LikePredicateOperator.LikeType.REGEXP, children);
            }
        }

        @Override
        public ScalarOperator visitLikeEscapeExpr(LikeEscapeExpr node, Context context) {
            ScalarOperatorRewriter rewriter = new ScalarOperatorRewriter();
            ScalarOperator pattern = visit(node.getChild(0), context.clone(node));
            pattern = rewriter.rewrite(rewriter.rewrite(pattern, ScalarOperatorRewriter.DEFAULT_TYPE_CAST_RULE),
                    ScalarOperatorRewriter.FOLD_CONSTANT_RULES);
            if (!(pattern instanceof ConstantOperator constant)) {
                throw new SemanticException("The pattern of LIKE ... ESCAPE must be a constant", node.getPos());
            }
            return constant.isNull() ? constant
                    : ConstantOperator.createVarchar(escapeWithBackslash(constant.getVarchar(), node.getEscape()));
        }

        // Writes a LIKE pattern that has the given escape character, or none, with the backslash instead.
        private static String escapeWithBackslash(String pattern, String escape) {
            int[] chars = pattern.codePoints().toArray();
            StringBuilder result = new StringBuilder();
            for (int i = 0; i < chars.length; i++) {
                int c = chars[i];
                boolean isEscape = !escape.isEmpty() && c == escape.codePointAt(0);
                if (isEscape && i + 1 < chars.length) {
                    c = chars[++i];
                } else if (!isEscape && (c == '%' || c == '_')) {
                    result.appendCodePoint(c);
                    continue;
                }
                // c stands for itself: it was escaped, is an escape character that ends the pattern, or is ordinary.
                if (c == '%' || c == '_' || c == '\\') {
                    result.append('\\');
                }
                result.appendCodePoint(c);
            }
            return result.toString();
        }

        @Override
        public ScalarOperator visitMatchExpr(MatchExpr node, Context context)
                throws SemanticException {
            ScalarOperator[] children = node.getChildren()
                    .stream()
                    .map(child -> visit(child, context.clone(node)))
                    .toArray(ScalarOperator[]::new);
            MatchExpr.MatchOperator matchOperator = node.getMatchOperator();
            return new MatchExprOperator(matchOperator, resolveMatchGinProperties(matchOperator, children[0]),
                    children);
        }

        /**
         * Returns the properties of the GIN index on the base column a MATCH reads (MatchGinProperties.resolve).
         * Returns null when the operand is not traced to a base column (e.g. a CTE or UNION output); a MATCH
         * pushed down to a scan gets them there (MatchGinProperties.bindToScan).
         */
        private Map<String, String> resolveMatchGinProperties(MatchExpr.MatchOperator matchOperator,
                                                              ScalarOperator left) {
            if (!(left instanceof ColumnRefOperator) || columnRefFactory == null) {
                return null;
            }
            Pair<Table, Column> tableAndColumn = columnRefFactory.getTableAndColumn((ColumnRefOperator) left);
            if (tableAndColumn == null || tableAndColumn.first == null || tableAndColumn.second == null) {
                return null;
            }
            return MatchGinProperties.resolve(matchOperator, tableAndColumn.first, tableAndColumn.second);
        }

        @Override
        public ScalarOperator visitLiteral(LiteralExpr node, Context context) {
            if (node instanceof NullLiteral) {
                return ConstantOperator.createNull(node.getType());
            }

            return ConstantOperator.createObject(node.getRealObjectValue(), node.getType());
        }

        @Override
        public ScalarOperator visitFunctionCall(FunctionCallExpr node, Context context) {
            List<ScalarOperator> arguments = node.getChildren()
                    .stream()
                    .map(child -> visit(child, context.clone(node)))
                    .collect(Collectors.toList());

            // for nonDeterministicFunctions, we need add an argument as its unique id to distinguish
            // the reusing behavior in common exprs
            if (FunctionSet.nonDeterministicFunctions.contains(node.getFunctionName())) {
                arguments.add(ConstantOperator.createInt(columnRefFactory.getNextUniqueId()));
            }

            if (node.getFn() instanceof SqlFunction) {
                return visitSqlFunctionCall(node, arguments);
            }

            CallOperator callOperator = new CallOperator(
                    node.getFunctionName(),
                    node.getType(),
                    arguments,
                    node.getFn(),
                    node.getParams().isDistinct());
            callOperator.setHints(node.getHints());
            return callOperator;
        }

        public ScalarOperator visitSqlFunctionCall(FunctionCallExpr node, List<ScalarOperator> arguments) {
            SqlFunction sqlFunction = (SqlFunction) node.getFn();
            Expr expr = sqlFunction.getAnalyzeExpr();
            if (expr == null) {
                throw new StarRocksPlannerException("view function analyze expr is null",
                        ErrorType.INTERNAL_ERROR);
            }

            Map<String, ScalarOperator> argMap = Maps.newHashMap();
            for (int i = 0; i < sqlFunction.getArgNames().length; i++) {
                argMap.put(sqlFunction.getArgNames()[i], arguments.get(i));
            }

            return SqlToScalarOperatorTranslator.translateWithSlotRef(expr, slotRef -> {
                if (argMap.containsKey(slotRef.getColName())) {
                    return argMap.get(slotRef.getColName());
                }
                Preconditions.checkState(false, "cannot find function argument: " + slotRef.getColName());
                return null;
            });
        }

        @Override
        public ScalarOperator visitAnalyticExpr(AnalyticExpr node, Context context) {
            FunctionCallExpr functionCallExpr = node.getFnCall();

            List<ScalarOperator> arguments = functionCallExpr.getChildren()
                    .stream()
                    .map(child -> visit(child, context.clone(node)))
                    .collect(Collectors.toList());
            CallOperator callOperator =
                    new CallOperator(functionCallExpr.getFunctionName(), functionCallExpr.getType(), arguments,
                            functionCallExpr.getFn(), functionCallExpr.getParams().isDistinct());
            callOperator.setIgnoreNulls(functionCallExpr.getIgnoreNulls());
            return callOperator;
        }

        @Override
        public ScalarOperator visitCastExpr(CastExpr node, Context context) {
            return new CastOperator(node.getType(), visit(node.getChild(0), context.clone(node)),
                    node.isImplicit(), node.keepsDecimalOverflow());
        }

        @Override
        public ScalarOperator visitCaseWhenExpr(CaseExpr node, Context context) {
            ScalarOperator caseOperator = null;
            ScalarOperator elseOperator = null;
            int start = 0;
            int end = node.getChildren().size();

            if (node.hasCaseExpr()) {
                caseOperator = visit(node.getChild(0), context.clone(node));
                start++;
            }

            if (node.hasElseExpr()) {
                elseOperator = visit(node.getChild(end - 1), context.clone(node));
                end--;
            }

            List<ScalarOperator> when = Lists.newArrayList();
            for (int i = start; i < end; i++) {
                when.add(visit(node.getChild(i), context.clone(node)));
            }

            return new CaseWhenOperator(node.getType(), caseOperator, elseOperator, when);
        }

        @Override
        public ScalarOperator visitInformationFunction(InformationFunction node, Context context) {
            String funcType = node.getFuncType();
            if (funcType.equalsIgnoreCase(FunctionSet.CONNECTION_ID)) {
                return ConstantOperator.createBigint(node.getIntValue());
            } else {
                return ConstantOperator.createVarchar(node.getStrValue());
            }
        }

        @Override
        public ScalarOperator visitVariableExpr(VariableExpr node, Context context) {
            return new ConstantOperator(node.getValue(), node.getType());
        }

        @Override
        public ScalarOperator visitUserVariableExpr(UserVariableExpr node, Context context) {
            return visit(node.getValue(), context);
        }

        // Only reached for a SELECT without FROM, where the value was already computed during analysis.
        // Assignments that run once per row are replaced by UserVariableAssignPlanner before translation.
        @Override
        public ScalarOperator visitUserVariableAssignExpr(UserVariableAssignExpr node, Context context) {
            return visit(node.getValue(), context);
        }

        @Override
        public ScalarOperator visitGroupingFunctionCall(GroupingFunctionCallExpr node,
                                                        Context context) {
            ColumnRefOperator columnRef = expressionMapping.get(node);
            if (columnRef == null) {
                throw new StarRocksPlannerException("grouping function not translate to column reference",
                        ErrorType.INTERNAL_ERROR);
            }

            ScalarOperator constOperator = expressionMapping.getConstOperator(columnRef);
            return constOperator == null ? columnRef : constOperator;
        }

        @Override
        public ScalarOperator visitSubqueryExpr(Subquery node, Context context) {
            Preconditions.checkNotNull(context);
            QueryStatement queryStatement = node.getQueryStatement();
            QueryRelation queryRelation = queryStatement.getQueryRelation();

            // For case of set @var = (select v1 from test.t0)
            if (builder == null) {
                LogicalApplyOperator applyOperator = LogicalApplyOperator.builder()
                        .setUseSemiAnti(false)
                        .build();
                return new SubqueryOperator(InvalidType.INVALID, queryStatement, applyOperator, null);
            }

            LogicalPlan subqueryPlan = SubqueryUtils.getLogicalPlan(session, cteContext,
                    columnRefFactory, queryRelation, builder.getExpressionMapping());
            if (subqueryPlan.getOutputColumn().size() != 1) {
                throw new SemanticException("Scalar subquery should output one column");
            }

            ScalarOperator subqueryOutput = subqueryPlan.getOutputColumn().get(0);

            // un-correlation scalar query, set outer columns
            ColumnRefSet outerUsedColumns = new ColumnRefSet();
            if (subqueryPlan.getCorrelation().isEmpty()) {
                for (Expr outer : context.outerExprs) {
                    outerUsedColumns.union(
                            SqlToScalarOperatorTranslator.translate(outer, expressionMapping, columnRefFactory)
                                    .getUsedColumns());
                }
            }

            ColumnRefOperator outputPredicateRef =
                    columnRefFactory.create(subqueryOutput, subqueryOutput.getType(), subqueryOutput.isNullable());

            // The Apply's output column is the subquery's result
            LogicalApplyOperator applyOperator = LogicalApplyOperator.builder().setOutput(outputPredicateRef)
                    .setSubqueryOperator(subqueryOutput)
                    .setCorrelationColumnRefs(subqueryPlan.getCorrelation())
                    .setUseSemiAnti(context.useSemiAnti)
                    .setUnCorrelationSubqueryPredicateColumns(outerUsedColumns)
                    .setNeedCheckMaxRows(true).build();

            SubqueryOperator subqueryOperator = new SubqueryOperator(outputPredicateRef.getType(), queryStatement,
                    applyOperator, subqueryPlan.getRootBuilder());

            subqueryPlaceholders.put(outputPredicateRef, subqueryOperator);

            return outputPredicateRef;
        }

        @Override
        public ScalarOperator visitCloneExpr(CloneExpr node, Context context) {
            return new CloneOperator(visit(node.getChild(0), context.clone(node)));
        }

        @Override
        public ScalarOperator visitDictQueryExpr(DictQueryExpr node, Context context) {
            List<ScalarOperator> arguments = node.getChildren()
                    .stream()
                    .map(child -> visit(child, context.clone(node)))
                    .collect(Collectors.toList());
            return new DictQueryOperator(arguments, node.getDictQueryExpr(), node.getFn(), node.getType());
        }

        @Override
        public ScalarOperator visitDictionaryGetExpr(DictionaryGetExpr node, Context context) {
            List<ScalarOperator> arguments = node.getChildren()
                    .stream()
                    .map(child -> visit(child, context.clone(node)))
                    .collect(Collectors.toList());

            DictionaryGetOperator op = new DictionaryGetOperator(arguments, node.getType(), node.getDictionaryId(),
                    node.getDictionaryTxnId(), node.getKeySize(), node.getNullIfNotExist());
            return op;
        }
    }

    /**
     * Resolve the SlotRef
     */
    static class ResolveSlotVisitor extends Visitor {

        private final java.util.function.Function<SlotRef, ? extends ScalarOperator> resolver;

        public ResolveSlotVisitor(java.util.function.Function<SlotRef, ? extends ScalarOperator> resolver) {
            super(new ExpressionMapping(new Scope(RelationId.anonymous(), new RelationFields())),
                    new ColumnRefFactory(), Collections.emptyList(),
                    null, null, null, null);
            this.resolver = resolver;
        }

        @Override
        public ScalarOperator visitSlot(SlotRef node, Context context) {
            if (!node.isAnalyzed()) {
                ScalarOperator ref = resolver.apply(node);
                if (ref != null) {
                    return ref;
                }
            }
            throw unsupportedException("unknown slot: " + ExprToSql.toSql(node));
        }
    }

    static class IgnoreSlotVisitor extends Visitor {
        public IgnoreSlotVisitor(Expr expression) {
            super(new ExpressionMapping(new Scope(RelationId.anonymous(), new RelationFields())),
                    new ColumnRefFactory(), Collections.emptyList(),
                    null, null, null, null);
            // The analyzed slots keep their ids, so the column refs this translation creates, e.g. for lambda
            // arguments, must not take one of them: the BE evaluates a lambda in a chunk that holds both its
            // arguments and the slots its body reads.
            List<SlotRef> slots = Lists.newArrayList();
            expression.collect(SlotRef.class, slots);
            for (SlotRef slot : slots) {
                if (slot.getDesc() != null) {
                    columnRefFactory.reserveIdsUpTo(slot.getSlotId().asInt());
                }
            }
        }

        @Override
        public ScalarOperator visitSlot(SlotRef node, Context context) {
            if (!node.isAnalyzed() && isInLambdaScope()) {
                // a lambda argument read in its body
                return super.visitSlot(node, context);
            }
            if (!node.isAnalyzed()) {
                // IgnoreSlotVisitor is for compatibility with some old Analyze logic that has not been migrated.
                // So if you need to visit SlotRef here, it must be the case where the old version of analyzed is true
                // (currently mainly used by some Load logic).
                // TODO: delete old analyze in Load
                LOG.warn("Can't use IgnoreSlotVisitor with not analyzed slot ref: " + ExprToSql.toSql(node));
                throw unsupportedException("Can't use IgnoreSlotVisitor with not analyzed slot ref");
            }
            String columnName = node.getColumnName() == null ? node.getLabel() : node.getColumnName();
            return new ColumnRefOperator(node.getSlotId().asInt(),
                    node.getType(), columnName, node.isNullable());
        }
    }

    static class LoadExprVisitor extends Visitor {

        private final java.util.function.Function<SlotRef, ColumnRefOperator> slotResolver;

        public LoadExprVisitor(java.util.function.Function<SlotRef, ColumnRefOperator> slotResolver) {
            super(new ExpressionMapping(new Scope(RelationId.anonymous(), new RelationFields())),
                    new ColumnRefFactory(), Collections.emptyList(),
                    null, null, null, null);
            this.slotResolver = slotResolver;
        }

        @Override
        public ScalarOperator visitSlot(SlotRef node, Context context) {
            return slotResolver.apply(node);
        }

        @Override
        public ScalarOperator visitLambdaArguments(LambdaArgument node, Context context) {
            return columnRefFactory.computeLambdaArgRefIfAbsent(node, n -> {
                SlotRef slotRef = new SlotRef(
                        new TableName(TableName.LAMBDA_FUNC_TABLE, TableName.LAMBDA_FUNC_TABLE), n.getName());
                slotRef.setType(n.getType());
                slotRef.setNullable(n.isNullable());
                return slotResolver.apply(slotRef);
            });
        }
    }

}
