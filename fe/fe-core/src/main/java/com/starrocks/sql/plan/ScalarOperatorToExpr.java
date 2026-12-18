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

package com.starrocks.sql.plan;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.TableName;
import com.starrocks.common.FeConstants;
import com.starrocks.planner.SlotDescriptor;
import com.starrocks.planner.SlotId;
import com.starrocks.qe.GlobalVariable;
import com.starrocks.sql.analyzer.AnalyzerUtils;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.expression.ArithmeticExpr;
import com.starrocks.sql.ast.expression.ArrayExpr;
import com.starrocks.sql.ast.expression.ArraySliceExpr;
import com.starrocks.sql.ast.expression.BetweenPredicate;
import com.starrocks.sql.ast.expression.BinaryPredicate;
import com.starrocks.sql.ast.expression.BoolLiteral;
import com.starrocks.sql.ast.expression.CaseExpr;
import com.starrocks.sql.ast.expression.CaseWhenClause;
import com.starrocks.sql.ast.expression.CastExpr;
import com.starrocks.sql.ast.expression.CloneExpr;
import com.starrocks.sql.ast.expression.CollectionElementExpr;
import com.starrocks.sql.ast.expression.CompoundPredicate;
import com.starrocks.sql.ast.expression.DateLiteral;
import com.starrocks.sql.ast.expression.DecimalLiteral;
import com.starrocks.sql.ast.expression.DictMappingExpr;
import com.starrocks.sql.ast.expression.DictQueryExpr;
import com.starrocks.sql.ast.expression.DictionaryGetExpr;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprCastFunction;
import com.starrocks.sql.ast.expression.FloatLiteral;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.FunctionParams;
import com.starrocks.sql.ast.expression.InPredicate;
import com.starrocks.sql.ast.expression.InformationFunction;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.IsNullPredicate;
import com.starrocks.sql.ast.expression.LambdaFunctionExpr;
import com.starrocks.sql.ast.expression.LargeIntLiteral;
import com.starrocks.sql.ast.expression.LikePredicate;
import com.starrocks.sql.ast.expression.MapExpr;
import com.starrocks.sql.ast.expression.MatchExpr;
import com.starrocks.sql.ast.expression.NullLiteral;
import com.starrocks.sql.ast.expression.PlaceHolderExpr;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.ast.expression.SubfieldExpr;
import com.starrocks.sql.ast.expression.Subquery;
import com.starrocks.sql.ast.expression.VarBinaryLiteral;
import com.starrocks.sql.common.LargeInPredicateException;
import com.starrocks.sql.common.UnsupportedException;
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
import com.starrocks.sql.optimizer.operator.scalar.DictMappingOperator;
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
import com.starrocks.sql.optimizer.operator.scalar.PredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperatorVisitor;
import com.starrocks.sql.optimizer.operator.scalar.SubfieldOperator;
import com.starrocks.sql.optimizer.operator.scalar.SubqueryOperator;
import com.starrocks.sql.spm.SPMFunctions;
import com.starrocks.type.ArrayType;
import com.starrocks.type.BooleanType;
import com.starrocks.type.DateType;
import com.starrocks.type.FloatType;
import com.starrocks.type.FunctionType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.NullType;
import com.starrocks.type.Type;
import com.starrocks.type.VarcharType;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

public class ScalarOperatorToExpr {
    public static Expr buildExecExpression(ScalarOperator expression, FormatterContext descTbl) {
        return expression.accept(new Formatter(ScalarOperatorToExpr::buildExecExpression), descTbl);
    }

    public static Expr buildExprIgnoreSlot(ScalarOperator expression, FormatterContext descTbl) {
        return expression.accept(new IgnoreSlotFormatter(ScalarOperatorToExpr::buildExprIgnoreSlot), descTbl);
    }

    @FunctionalInterface
    interface BuildExpr {
        Expr build(ScalarOperator expression, FormatterContext descTbl);
    }

    public static class FormatterContext {
        private final Map<ColumnRefOperator, Expr> colRefToExpr;
        private final Map<ColumnRefOperator, ScalarOperator> projectOperatorMap;

        public FormatterContext(Map<ColumnRefOperator, Expr> variableToSlotRef) {
            this(variableToSlotRef, new HashMap<>());
        }

        public FormatterContext(Map<ColumnRefOperator, Expr> variableToSlotRef,
                                Map<ColumnRefOperator, ScalarOperator> projectOperatorMap) {
            this.colRefToExpr = variableToSlotRef;
            this.projectOperatorMap = projectOperatorMap;
        }
    }

    public static class Formatter extends ScalarOperatorVisitor<Expr, FormatterContext> {
        protected BuildExpr buildExpr;

        Formatter(BuildExpr buildExpr) {
            this.buildExpr = buildExpr;
        }

        /**
         * For now, backend cannot see the TYPE_NULL and other derived types, like array<null>
         * So we need to do some hack when transforming ScalarOperator to Expr.
         */
        private static void hackTypeNull(Expr expr) {
            // For primitive types, this can be any legitimate type, for simplicity, we pick boolean.
            Type previousType = expr.getType();
            Type type = AnalyzerUtils.replaceNullType2Boolean(previousType);
            // If actual type of expr is SlotRef, avoid change desc type if no hack happens.
            if (!Objects.equals(previousType, type)) {
                expr.setType(type);
            }
        }

        private static void syncVarcharExprType(Type rewrittenType, Expr expr) {
            expr.setType(rewrittenType);
            expr.setOriginType(rewrittenType.clone());
            if (expr instanceof SlotRef) {
                SlotDescriptor desc = ((SlotRef) expr).getSlotDescriptorWithoutCheck();
                if (desc != null) {
                    desc.setOriginType(rewrittenType.clone());
                }
            }
        }

        private static boolean needSyncVarcharExprType(ColumnRefOperator node, Expr expr) {
            if (!node.getType().isVarchar() || !expr.getType().isVarchar()) {
                return false;
            }
            if (node.getType().toSql().equalsIgnoreCase(expr.getType().toSql())) {
                return false;
            }
            return GlobalVariable.isEnableReduceCastVarcharExprSyncType();
        }
        @Override
        public Expr visit(ScalarOperator scalarOperator, FormatterContext context) {
            throw new UnsupportedOperationException(
                    "not yet implemented: visit scalar operator for " + scalarOperator.getClass().getName());
        }

        @Override
        public Expr visitVariableReference(ColumnRefOperator node, FormatterContext context) {
            Expr expr = context.colRefToExpr.get(node);
            if (context.projectOperatorMap.containsKey(node) && expr == null) {
                final ScalarOperator projected = context.projectOperatorMap.get(node);
                if (projected.equals(node)) {
                    throw new SemanticException("Cannot convert ColumnRefOperator to Expr, " +
                            "please check the input expression: " + node);
                }
                expr = buildExpr.build(projected, context);
                hackTypeNull(expr);
                context.colRefToExpr.put(node, expr);
                return expr;
            }
            if (expr == null) {
                throw new SemanticException("Cannot convert ColumnRefOperator to Expr, " +
                        "please check the input expression: " + node);
            }

            if (needSyncVarcharExprType(node, expr)) {
                syncVarcharExprType(node.getType().clone(), expr);
            }
            hackTypeNull(expr);
            return expr;
        }

        @Override
        public Expr visitSubfield(SubfieldOperator node, FormatterContext context) {
            SubfieldExpr expr = new SubfieldExpr(buildExpr.build(node.getChild(0), context), node.getType(),
                    node.getFieldNames());
            expr.setCopyFlag(node.getCopyFlag());
            hackTypeNull(expr);
            return expr;
        }

        @Override
        public Expr visitArray(ArrayOperator node, FormatterContext context) {
            ArrayExpr expr = new ArrayExpr(node.getType(),
                    node.getChildren().stream().map(e -> buildExpr.build(e, context)).collect(Collectors.toList()));
            hackTypeNull(expr);
            return expr;
        }

        @Override
        public Expr visitMap(MapOperator node, FormatterContext context) {
            MapExpr expr = new MapExpr(node.getType(),
                    node.getChildren().stream().map(e -> buildExpr.build(e, context)).collect(Collectors.toList()));
            hackTypeNull(expr);
            return expr;
        }

        @Override
        public Expr visitCollectionElement(CollectionElementOperator node, FormatterContext context) {
            CollectionElementExpr expr =
                    new CollectionElementExpr(node.getType(), buildExpr.build(node.getChild(0), context),
                            buildExpr.build(node.getChild(1), context), node.isCheckOutOfBounds());
            hackTypeNull(expr);
            return expr;
        }

        @Override
        public Expr visitArraySlice(ArraySliceOperator node, FormatterContext context) {
            ArraySliceExpr expr = new ArraySliceExpr(buildExpr.build(node.getChild(0), context),
                    buildExpr.build(node.getChild(1), context),
                    buildExpr.build(node.getChild(2), context));
            expr.setType(node.getType());
            hackTypeNull(expr);
            return expr;
        }

        @Override
        public Expr visitConstant(ConstantOperator literal, FormatterContext context) {
            try {
                Type type = literal.getType();
                if (literal.isNull()) {
                    NullLiteral nullLiteral = new NullLiteral();
                    nullLiteral.setType(literal.getType());
                    hackTypeNull(nullLiteral);
                    nullLiteral.setOriginType(NullType.NULL);
                    return nullLiteral;
                }

                if (type.isBoolean()) {
                    return new BoolLiteral(literal.getBoolean());
                } else if (type.isTinyint()) {
                    return new IntLiteral(literal.getTinyInt(), IntegerType.TINYINT);
                } else if (type.isSmallint()) {
                    return new IntLiteral(literal.getSmallint(), IntegerType.SMALLINT);
                } else if (type.isInt()) {
                    return new IntLiteral(literal.getInt(), IntegerType.INT);
                } else if (type.isBigint()) {
                    return new IntLiteral(literal.getBigint(), IntegerType.BIGINT);
                } else if (type.isLargeint()) {
                    return new LargeIntLiteral(literal.getLargeInt().toString());
                } else if (type.isFloat()) {
                    return new FloatLiteral(literal.getDouble(), FloatType.FLOAT);
                } else if (type.isDouble()) {
                    return new FloatLiteral(literal.getDouble(), FloatType.DOUBLE);
                } else if (type.isDate()) {
                    LocalDateTime ldt = literal.getDate();
                    return new DateLiteral(ldt.getYear(), ldt.getMonthValue(), ldt.getDayOfMonth());
                } else if (type.isDatetime()) {
                    LocalDateTime ldt = literal.getDatetime();
                    return new DateLiteral(ldt.getYear(), ldt.getMonthValue(), ldt.getDayOfMonth(), ldt.getHour(),
                            ldt.getMinute(), ldt.getSecond(), ldt.getNano() / 1000);
                } else if (type.isTime()) {
                    return new FloatLiteral(literal.getTime(), DateType.TIME);
                } else if (type.isDecimalOfAnyVersion()) {
                    DecimalLiteral d = new DecimalLiteral(literal.getDecimal());
                    ExprCastFunction.uncheckedCastTo(d, type);
                    return d;
                } else if (type.isVarchar() || type.isChar()) {
                    String str = literal.getVarchar();
                    return StringLiteral.create(str);
                } else if (type.isBinaryType()) {
                    return new VarBinaryLiteral(literal.getBinary());
                } else {
                    throw new UnsupportedOperationException("nonsupport constant type: " + type.toSql());
                }
            } catch (Exception ex) {
                throw new UnsupportedOperationException(ex.getMessage());
            }
        }

        @Override
        public Expr visitPredicate(PredicateOperator predicate, FormatterContext context) {
            return null;
        }

        @Override
        public Expr visitCompoundPredicate(CompoundPredicateOperator predicate, FormatterContext context) {
            Expr callExpr;
            if (CompoundPredicateOperator.CompoundType.AND.equals(predicate.getCompoundType())) {
                callExpr = new CompoundPredicate(CompoundPredicate.Operator.AND,
                        buildExpr.build(predicate.getChildren().get(0), context),
                        buildExpr.build(predicate.getChildren().get(1), context));
            } else if (CompoundPredicateOperator.CompoundType.OR.equals(predicate.getCompoundType())) {
                callExpr = new CompoundPredicate(CompoundPredicate.Operator.OR,
                        buildExpr.build(predicate.getChild(0), context),
                        buildExpr.build(predicate.getChild(1), context));
            } else {
                // Not
                callExpr = new CompoundPredicate(CompoundPredicate.Operator.NOT,
                        buildExpr.build(predicate.getChild(0), context), null);
            }
            callExpr.setType(BooleanType.BOOLEAN);
            callExpr.setIndexOnlyFilter(predicate.isIndexOnlyFilter());
            return callExpr;
        }

        public Expr visitBinaryPredicate(BinaryPredicateOperator predicate, FormatterContext context) {
            BinaryPredicate call = new BinaryPredicate(predicate.getBinaryType(),
                    buildExpr.build(predicate.getChildren().get(0), context),
                    buildExpr.build(predicate.getChildren().get(1), context));
            call.setType(BooleanType.BOOLEAN);
            call.setIndexOnlyFilter(predicate.isIndexOnlyFilter());
            return call;
        }

        @Override
        public Expr visitBetweenPredicate(BetweenPredicateOperator predicate, FormatterContext context) {
            BetweenPredicate call = new BetweenPredicate(buildExpr.build(predicate.getChild(0), context),
                    buildExpr.build(predicate.getChild(1), context),
                    buildExpr.build(predicate.getChild(2), context), predicate.isNotBetween());
            call.setType(BooleanType.BOOLEAN);
            return call;
        }

        @Override
        public Expr visitExistsPredicate(ExistsPredicateOperator predicate, FormatterContext context) {
            // @FIXME: support subquery
            return null;
        }

        @Override
        public Expr visitInPredicate(InPredicateOperator predicate, FormatterContext context) {
            List<Expr> args = Lists.newArrayList();
            for (int i = 1; i < predicate.getChildren().size(); ++i) {
                args.add(buildExpr.build(predicate.getChild(i), context));
            }

            // @FIXME: support subquery
            InPredicate expr =
                    new InPredicate(buildExpr.build(predicate.getChild(0), context), args, predicate.isNotIn());

            expr.setType(BooleanType.BOOLEAN);
            return expr;
        }

        /**
         * LargeInPredicate should have been transformed to a join by LargeInPredicateToJoinRule
         * during the optimization phase. If execution reaches here, it indicates that the
         * transformation was not applied, which can happen in certain unsupported scenarios:
         *
         * <p>Unsupported cases include:
         * <ul>
         *   <li>LargeInPredicate used within CASE WHEN expressions (e.g., CASE WHEN col IN (...))</li>
         *   <li>LargeInPredicate in complex nested expressions where join rewrite is not applicable</li>
         * </ul>
         *
         * <p>When this exception is thrown, the query will be automatically retried with
         * LargeInPredicate optimization disabled, falling back to the standard InPredicate evaluation.
         *
         * @throws LargeInPredicateException to trigger query retry with LargeInPredicate disabled
         */
        @Override
        public Expr visitLargeInPredicate(LargeInPredicateOperator predicate, FormatterContext context) {
            throw new LargeInPredicateException(
                    "LargeInPredicate was not transformed to join during optimization. " +
                            "This may occur in unsupported contexts such as CASE WHEN expressions. " +
                            "Retrying query with LargeInPredicate optimization disabled.");
        }

        @Override
        public Expr visitIsNullPredicate(IsNullPredicateOperator predicate, FormatterContext context) {
            IsNullPredicate expr = new IsNullPredicate(buildExpr.build(predicate.getChild(0), context), predicate.isNotNull());

            expr.setType(BooleanType.BOOLEAN);
            return expr;
        }

        @Override
        public Expr visitLikePredicateOperator(LikePredicateOperator predicate, FormatterContext context) {
            Expr child1 = buildExpr.build(predicate.getChild(0), context);
            Expr child2 = buildExpr.build(predicate.getChild(1), context);

            LikePredicate expr;
            if (predicate.isRegexp()) {
                expr = new LikePredicate(LikePredicate.Operator.REGEXP, child1, child2);
            } else {
                expr = new LikePredicate(LikePredicate.Operator.LIKE, child1, child2,
                        com.starrocks.sql.parser.NodePosition.ZERO, predicate.hasExplicitEscape());
            }

            expr.setType(BooleanType.BOOLEAN);
            return expr;
        }

        @Override
        public Expr visitMatchExprOperator(MatchExprOperator operator, FormatterContext context) {
            Expr child1 = buildExpr.build(operator.getChild(0), context);
            Expr child2 = buildExpr.build(operator.getChild(1), context);
            return new MatchExpr(operator.getMatchOperator(), child1, child2, operator.getGinProperties());
        }

        @Override
        public Expr visitCall(CallOperator call, FormatterContext context) {
            String fnName = call.getFnName();
            Expr callExpr;
            if (!FeConstants.runningUnitTest && SPMFunctions.isSPMFunctions(call)) {
                throw UnsupportedException.unsupportedException("spm function only used in create baseline stmt");
            }
<<<<<<< HEAD
=======
            // The builtin score() has no BE implementation; it must have been rewritten to the synthetic
            // __bm25_score column by RewriteToBM25PlanRule. Reaching expression translation still as a bare
            // score() means the query shape prevented that rewrite (e.g. a subquery/join in the block turned
            // TopN -> OlapScan into TopN -> ... -> Join -> Scan). Reject it here rather than ship an
            // unexecutable call to the BE. This is the last-line guard behind the analyzer's Bm25ScoreValidator.
            if (call.isBM25ScoreCall()) {
                throw new SemanticException("score() is only supported for full-text top-N ranking "
                        + "(SELECT ... WHERE <col> MATCH '<q>' ORDER BY score() [DESC] LIMIT <n>); "
                        + "it could not be applied to this query shape");
            }
            // trim/ltrim/rtrim(str, remove_str): the BE reads remove_str once when it prepares the function and
            // fails the query if it is not constant. Checked here rather than in the analyzer because a column of a
            // derived table or CTE that projects a constant is only replaced by that constant during planning.
            if ((fnName.equalsIgnoreCase(FunctionSet.TRIM) || fnName.equalsIgnoreCase(FunctionSet.LTRIM) ||
                    fnName.equalsIgnoreCase(FunctionSet.RTRIM)) && call.getChildren().size() == 2 &&
                    !call.getChild(1).isConstant()) {
                throw new SemanticException(String.format("The second parameter of %s must be a constant string",
                        fnName.toLowerCase()));
            }
>>>>>>> 9aea7dc9826... [BugFix][RB-1221] Reject a non-constant second argument of trim / ltrim / rtrim (#73231)
            switch (fnName.toLowerCase()) {
                /*
                 * Arithmetic
                 */
                case "add":
                    callExpr = new ArithmeticExpr(
                            ArithmeticExpr.Operator.ADD,
                            buildExpr.build(call.getChildren().get(0), context),
                            buildExpr.build(call.getChildren().get(1), context));
                    break;
                case "subtract":
                    callExpr = new ArithmeticExpr(
                            ArithmeticExpr.Operator.SUBTRACT,
                            buildExpr.build(call.getChildren().get(0), context),
                            buildExpr.build(call.getChildren().get(1), context));
                    break;
                case "multiply":
                    callExpr = new ArithmeticExpr(
                            ArithmeticExpr.Operator.MULTIPLY,
                            buildExpr.build(call.getChildren().get(0), context),
                            buildExpr.build(call.getChildren().get(1), context));
                    break;
                case "divide":
                    callExpr = new ArithmeticExpr(
                            ArithmeticExpr.Operator.DIVIDE,
                            buildExpr.build(call.getChildren().get(0), context),
                            buildExpr.build(call.getChildren().get(1), context));
                    break;
                case "int_divide":
                    callExpr = new ArithmeticExpr(
                            ArithmeticExpr.Operator.INT_DIVIDE,
                            buildExpr.build(call.getChildren().get(0), context),
                            buildExpr.build(call.getChildren().get(1), context));
                    break;
                case "mod":
                    callExpr = new ArithmeticExpr(
                            ArithmeticExpr.Operator.MOD,
                            buildExpr.build(call.getChildren().get(0), context),
                            buildExpr.build(call.getChildren().get(1), context));
                    break;
                case "bitand":
                    callExpr = new ArithmeticExpr(
                            ArithmeticExpr.Operator.BITAND,
                            buildExpr.build(call.getChildren().get(0), context),
                            buildExpr.build(call.getChildren().get(1), context));
                    break;
                case "bitor":
                    callExpr = new ArithmeticExpr(
                            ArithmeticExpr.Operator.BITOR,
                            buildExpr.build(call.getChildren().get(0), context),
                            buildExpr.build(call.getChildren().get(1), context));
                    break;
                case "bitxor":
                    callExpr = new ArithmeticExpr(
                            ArithmeticExpr.Operator.BITXOR,
                            buildExpr.build(call.getChildren().get(0), context),
                            buildExpr.build(call.getChildren().get(1), context));
                    break;
                case "bitnot":
                    callExpr = new ArithmeticExpr(
                            ArithmeticExpr.Operator.BITNOT,
                            buildExpr.build(call.getChildren().get(0), context), null);
                    break;
                case "bit_shift_left":
                    callExpr = new ArithmeticExpr(
                            ArithmeticExpr.Operator.BIT_SHIFT_LEFT,
                            buildExpr.build(call.getChildren().get(0), context),
                            buildExpr.build(call.getChildren().get(1), context));
                    break;
                case "bit_shift_right":
                    callExpr = new ArithmeticExpr(
                            ArithmeticExpr.Operator.BIT_SHIFT_RIGHT,
                            buildExpr.build(call.getChildren().get(0), context),
                            buildExpr.build(call.getChildren().get(1), context));
                    break;
                case "bit_shift_right_logical":
                    callExpr = new ArithmeticExpr(
                            ArithmeticExpr.Operator.BIT_SHIFT_RIGHT_LOGICAL,
                            buildExpr.build(call.getChildren().get(0), context),
                            buildExpr.build(call.getChildren().get(1), context));
                    break;
                // FixMe(kks): InformationFunction shouldn't be CallOperator
                case "catalog":
                case "database":
                case "schema":
                case "user":
                case "current_user":
                case "current_role":
                case "current_group":
                case "current_warehouse":
                case "session_id":
                    callExpr = new InformationFunction(fnName,
                            ((ConstantOperator) call.getChild(0)).getVarchar(),
                            0);
                    break;
                case "connection_id":
                    callExpr = new InformationFunction(fnName,
                            "",
                            ((ConstantOperator) call.getChild(0)).getBigint());
                    break;
                case "rand":
                case "random":
                case "uuid":
                case "sleep":
                    List<Expr> arguments = Lists.newArrayList();
                    if (call.getChildren().size() == 2) {
                        arguments.add(buildExpr.build(call.getChild(0), context));
                    }
                    callExpr = new FunctionCallExpr(call.getFnName(), new FunctionParams(false, arguments));
                    Preconditions.checkNotNull(call.getFunction());
                    ((FunctionCallExpr) callExpr).setFn(call.getFunction());
                    callExpr.setIgnoreNulls(call.getIgnoreNulls());
                    break;
                default:
                    Preconditions.checkNotNull(call.getFunction());
                    List<ScalarOperator> semanticChildren = call.getChildren();
                    if (call.getFunction().isAI()) {
                        Preconditions.checkState(!call.getFunction().hasVarArgs(),
                                "AI functions must have fixed semantic arity");
                        int semanticArity = call.getFunction().getNumArgs();
                        Preconditions.checkState(call.getChildren().size() == semanticArity + 1,
                                "AI call must contain exactly one optimizer-only occurrence child");
                        semanticChildren = call.getChildren().subList(0, semanticArity);
                    }
                    List<Expr> arg = semanticChildren.stream()
                            .map(expr -> buildExpr.build(expr, context))
                            .collect(Collectors.toList());
                    if (call.isCountStar()) {
                        callExpr = new FunctionCallExpr(call.getFnName(), FunctionParams.createStarParam());
                    } else {
                        callExpr = new FunctionCallExpr(call.getFnName(), new FunctionParams(call.isDistinct(), arg));
                    }
                    ((FunctionCallExpr) callExpr).setFn(call.getFunction());
                    callExpr.setIgnoreNulls(call.getIgnoreNulls());
                    break;
            }
            callExpr.setType(call.getType());
            hackTypeNull(callExpr);
            return callExpr;
        }

        @Override
        public Expr visitCastOperator(CastOperator operator, FormatterContext context) {
            CastExpr expr =
                    new CastExpr(operator.getType(), buildExpr.build(operator.getChild(0), context));
            expr.setImplicit(operator.isImplicit());
            hackTypeNull(expr);
            return expr;
        }

        @Override
        public Expr visitCaseWhenOperator(CaseWhenOperator operator, FormatterContext context) {
            Expr caseExpr = null;
            Expr elseExpr = null;

            if (operator.hasCase()) {
                caseExpr = buildExpr.build(operator.getCaseClause(), context);
            }

            if (operator.hasElse()) {
                elseExpr = buildExpr.build(operator.getElseClause(), context);
            }

            List<CaseWhenClause> list = Lists.newArrayList();
            for (int i = 0; i < operator.getWhenClauseSize(); i++) {
                list.add(new CaseWhenClause(
                        buildExpr.build(operator.getWhenClause(i), context),
                        buildExpr.build(operator.getThenClause(i), context)));
            }

            CaseExpr result = new CaseExpr(caseExpr, list, elseExpr);
            result.setType(operator.getType());
            hackTypeNull(result);
            return result;
        }

        @Override
        public Expr visitLambdaFunctionOperator(LambdaFunctionOperator operator, FormatterContext context) {
            // lambda arguments
            List<Expr> arguments = Lists.newArrayList();
            List<Expr> newArguments = Lists.newArrayList();
            for (ColumnRefOperator ref : operator.getRefColumns()) {
                SlotRef slot = new SlotRef(new SlotDescriptor(
                        new SlotId(ref.getId()), ref.getName(), ref.getType(), ref.isNullable()));
                slot.setTblName(new TableName(TableName.LAMBDA_FUNC_TABLE, TableName.LAMBDA_FUNC_TABLE));
                hackTypeNull(slot);
                context.colRefToExpr.put(ref, slot);
                arguments.add(slot);
            }
            // construct common sub operator map
            Map<SlotRef, Expr> commonSubOperatorMap =
                    Maps.newTreeMap(Comparator.comparing(ref -> ref.getSlotId().asInt()));

            for (Map.Entry<ColumnRefOperator, ScalarOperator> kv : operator.getColumnRefMap().entrySet()) {
                ColumnRefOperator ref = kv.getKey();
                SlotRef slot = new SlotRef(new SlotDescriptor(
                        new SlotId(ref.getId()), ref.getName(), ref.getType(), ref.isNullable()));
                hackTypeNull(slot);
                commonSubOperatorMap.put(slot, buildExpr.build(kv.getValue(), context));
                context.colRefToExpr.put(ref, slot);
            }
            // lambda expression and put it at the first
            final ScalarOperator lambdaOp = operator.getLambdaExpr();
            final Expr lambdaExpr = buildExpr.build(lambdaOp, context);
            newArguments.add(lambdaExpr);
            newArguments.addAll(arguments);

            List<Expr> children = new ArrayList<>(newArguments);
            if (!commonSubOperatorMap.isEmpty()) { // flatten commonSubOperatorMap's slot_id and sub_expr to children
                children.addAll(commonSubOperatorMap.keySet());
                children.addAll(commonSubOperatorMap.values());
            }

            LambdaFunctionExpr result = new LambdaFunctionExpr(children, commonSubOperatorMap.size());
            result.setType(FunctionType.FUNCTION);

            // 1 lambda expr, at least 1 lambda argument and common sub op's slotref + expr
            Preconditions.checkState(result.getChildren().size() >= 2 + 2 * result.getCommonSubOperatorNum(),
                    "lambda expr's children num " + result.getChildren().size() + " should >= " +
                            (2 + 2 * result.getCommonSubOperatorNum()));
            int realChildrenNum = result.getChildren().size() - 2 * result.getCommonSubOperatorNum();
            for (int i = 1; i < realChildrenNum; i++) {
                Preconditions.checkState(result.getChild(i) instanceof SlotRef,
                        i + "-th lambda argument should be type of SlotRef, but actually " + result.getChild(i));
            }

            return result;
        }

        @Override
        public Expr visitDictMappingOperator(DictMappingOperator operator, FormatterContext context) {
            // @todo: rewrite ScalarOperatorToExpr process when v1 is deprecated
            final ColumnRefOperator dictColumn = operator.getDictColumn();
            final SlotRef dictExpr = (SlotRef) dictColumn.accept(this, context);
            final ScalarOperator call = operator.getOriginScalaOperator();
            final ColumnRefOperator key = call.getColumnRefs().get(0);
            // Because we need to rewrite the string column to PlaceHolder when we build DictExpr,
            // the PlaceHolder and the original string column have the same id,
            // so we need to save the original string column first and restore it after we build the expression

            // 1. save the previous expr, it was null or string column
            final Expr old = context.colRefToExpr.get(key);
            // 2. use a placeholder instead of string column to build DictMapping
            if (key.getType().isArrayType()) {
                context.colRefToExpr.put(key, new PlaceHolderExpr(dictColumn.getId(), dictExpr.isNullable(),
                        ArrayType.ARRAY_VARCHAR));
            } else {
                context.colRefToExpr.put(key, new PlaceHolderExpr(dictColumn.getId(), dictExpr.isNullable(),
                        VarcharType.VARCHAR));
            }
            final Expr callExpr = buildExpr.build(call, context);
            // 3. recover the previous column
            if (old != null) {
                context.colRefToExpr.put(key, old);
            }
            Expr result;
            if (operator.getStringProvideOperator() != null) {
                final Expr stringExpr = buildExpr.build(operator.getStringProvideOperator(), context);
                result = new DictMappingExpr(dictExpr, callExpr, stringExpr);
            } else {
                result = new DictMappingExpr(dictExpr, callExpr);
            }
            result.setType(operator.getType());
            hackTypeNull(result);
            return result;
        }

        @Override
        public Expr visitCloneOperator(CloneOperator operator, FormatterContext context) {
            return new CloneExpr(buildExpr.build(operator.getChild(0), context));
        }

        @Override
        public Expr visitSubqueryOperator(SubqueryOperator operator, FormatterContext context) {
            Subquery subquery = new Subquery(operator.getQueryStatement());
            subquery.setUseSemiAnti(operator.getApplyOperator().isUseSemiAnti());
            return subquery;
        }

        @Override
        public Expr visitDictQueryOperator(DictQueryOperator operator, FormatterContext context) {
            List<Expr> arg = operator.getChildren().stream()
                    .map(expr -> buildExpr.build(expr, context))
                    .collect(Collectors.toList());
            return new DictQueryExpr(arg, operator.getDictQueryExpr(), operator.getFn());
        }

        @Override
        public Expr visitDictionaryGetOperator(DictionaryGetOperator operator, FormatterContext context) {
            List<Expr> arg = operator.getChildren().stream()
                    .map(expr -> buildExpr.build(expr, context))
                    .collect(Collectors.toList());
            DictionaryGetExpr dictionaryGetExpr = new DictionaryGetExpr(arg);
            dictionaryGetExpr.setType(operator.getType());
            dictionaryGetExpr.setDictionaryId(operator.getDictionaryId());
            dictionaryGetExpr.setDictionaryTxnId(operator.getDictionaryTxnId());
            dictionaryGetExpr.setKeySize(operator.getKeySize());
            dictionaryGetExpr.setNullIfNotExist(operator.getNullIfNotExist());
            return dictionaryGetExpr;
        }
    }

    static class IgnoreSlotFormatter extends Formatter {
        IgnoreSlotFormatter(BuildExpr buildExpr) {
            super(buildExpr);
        }

        @Override
        public Expr visitVariableReference(ColumnRefOperator node, FormatterContext context) {
            SlotDescriptor descriptor = new SlotDescriptor(new SlotId(node.getId()), node.getName(),
                    node.getType(), node.isNullable());
            return new SlotRef(descriptor);
        }
    }
}
