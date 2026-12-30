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


package com.starrocks.sql.optimizer.operator;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.analysis.BinaryType;
import com.starrocks.analysis.BoolLiteral;
import com.starrocks.analysis.CastExpr;
import com.starrocks.analysis.DateLiteral;
import com.starrocks.analysis.DecimalLiteral;
import com.starrocks.analysis.Expr;
import com.starrocks.analysis.FloatLiteral;
import com.starrocks.analysis.FunctionCallExpr;
import com.starrocks.analysis.IntLiteral;
import com.starrocks.analysis.LargeIntLiteral;
import com.starrocks.analysis.LiteralExpr;
import com.starrocks.analysis.NullLiteral;
import com.starrocks.analysis.SlotRef;
import com.starrocks.analysis.StringLiteral;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.ExpressionRangePartitionInfo;
import com.starrocks.catalog.ExpressionRangePartitionInfoV2;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PartitionInfo;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.Type;
import com.starrocks.common.AnalysisException;
import com.starrocks.connector.PartitionUtil;
import com.starrocks.planner.PartitionColumnFilter;
import com.starrocks.sql.analyzer.AnalyzerUtils;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.AstVisitor;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.LargeInPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperatorVisitor;
import com.starrocks.sql.optimizer.rewrite.ScalarOperatorEvaluator;
import com.starrocks.sql.optimizer.transformer.SqlToScalarOperatorTranslator;
import com.starrocks.sql.spm.SPMFunctions;
import org.apache.commons.collections.CollectionUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import static com.starrocks.sql.common.SyncPartitionUtils.getLowerDateTime;
import static com.starrocks.sql.common.SyncPartitionUtils.nextUpperDateTime;
import static com.starrocks.sql.common.TimeUnitUtils.TIME_MAP;

/**
 * Convert column predicate to partition column filter
 */
public class ColumnFilterConverter {
    private static final Logger LOG = LogManager.getLogger(ColumnFilterConverter.class);

    private static final ColumnFilterVisitor COLUMN_FILTER_VISITOR = new ColumnFilterVisitor();

    // replaces a field in an expression with a constant
    private static class ExprRewriter implements AstVisitor<Boolean, Void> {

        private final ColumnRefOperator columnRef;
        private final ConstantOperator constant;

        public ExprRewriter(ColumnRefOperator columnRef, ConstantOperator constant) {
            this.columnRef = columnRef;
            this.constant = constant;
        }

        @Override
        public Boolean visitCastExpr(CastExpr node, Void context) {
            ArrayList<Expr> children = node.getChildren();
            boolean success = false;
            for (Expr child : children) {
                if (visit(child)) {
                    success = true;
                }
            }
            return success;
        }

        @Override
        public Boolean visitFunctionCall(FunctionCallExpr node, Void context) {
            String functionName = node.getFnName().getFunction();
            if (FunctionSet.SUBSTRING.equalsIgnoreCase(functionName) ||
                    FunctionSet.SUBSTR.equalsIgnoreCase(functionName)) {
                Expr firstExpr = node.getChild(0);
                if (firstExpr instanceof SlotRef slotRef) {
                    if (columnRef.getName().equals(slotRef.getColumnName())) {
                        node.setChild(0, new StringLiteral(constant.getVarchar()));
                        return true;
                    }
                }
            } else if (FunctionSet.STR2DATE.equalsIgnoreCase(functionName)
                    || FunctionSet.STR_TO_DATE.equalsIgnoreCase(functionName)) {
                // str2date/str_to_date(partition_col, format) -> str2date/str_to_date(constant, format)
                // so that the partition expression can be evaluated to a date literal.
                Expr firstExpr = node.getChild(0);
                if (firstExpr instanceof SlotRef slotRef) {
                    if (columnRef.getName().equals(slotRef.getColumnName())) {
                        node.setChild(0, new StringLiteral(constant.getVarchar()));
                        return true;
                    }
                }
            } else if (FunctionSet.FROM_UNIXTIME.equalsIgnoreCase(functionName) ||
                    FunctionSet.FROM_UNIXTIME_MS.equalsIgnoreCase(functionName)) {
                Expr firstExpr = node.getChild(0);
                if (firstExpr instanceof SlotRef slotRef) {
                    if (columnRef.getName().equals(slotRef.getColumnName())) {
                        // FROM_UNIXTIME supports INT and BIGINT, FROM_UNIXTIME_MS supports only BIGINT
                        long value;
                        if (constant.getType().isInt()) {
                            value = constant.getInt();
                        } else if (constant.getType().isBigint()) {
                            value = constant.getBigint();
                        } else {
                            value = constant.getBigint();
                        }
                        node.setChild(0, new IntLiteral(value, constant.getType()));
                        return true;
                    }
                }
            }
            return false;
        }
    }

    public static boolean rewritePredicate(Expr expr, ColumnRefOperator columnRef, ConstantOperator constant) {
        Boolean success = new ExprRewriter(columnRef, constant).visit(expr);
        if (success == null) {
            return false;
        } else {
            return success;
        }
    }

    public static Map<String, PartitionColumnFilter> convertColumnFilter(List<ScalarOperator> predicates) {
        return convertColumnFilter(predicates, null);
    }

    public static Map<String, PartitionColumnFilter> convertColumnFilter(List<ScalarOperator> predicates, Table table) {
        Map<String, PartitionColumnFilter> result = Maps.newHashMap();
        for (ScalarOperator op : predicates) {
            convertColumnFilter(op, result, table);
        }

        return result;
    }

    public static void convertColumnFilterWithoutExpr(ScalarOperator predicate, Map<String,
            PartitionColumnFilter> result, Table table) {
        if (predicate == null) {
            return;
        }
        if (predicate.getChildren().size() <= 0) {
            return;
        }

        if (!checkColumnRefCanPartition(predicate.getChild(0), table)) {
            return;
        }

        if (predicate.getChildren().stream().skip(1).anyMatch(d -> !OperatorType.CONSTANT.equals(d.getOpType()))) {
            return;
        }

        predicate.accept(COLUMN_FILTER_VISITOR, result);
    }

    public static Optional<List<Expr>> getPartitionExprs(Table table) {
        if (!(table instanceof OlapTable)) {
            return Optional.empty();
        }
        PartitionInfo partitionInfo = ((OlapTable) table).getPartitionInfo();
        if (partitionInfo instanceof ExpressionRangePartitionInfoV2) {
            return Optional.ofNullable(
                    ((ExpressionRangePartitionInfoV2) partitionInfo).getPartitionExprs(table.getIdToColumn()));
        } else if (partitionInfo instanceof ExpressionRangePartitionInfo) {
            return Optional.ofNullable(
                    ((ExpressionRangePartitionInfo) partitionInfo).getPartitionExprs(table.getIdToColumn()));
        } else {
            return Optional.empty();
        }
    }
    public static void convertColumnFilter(ScalarOperator predicate, Map<String, PartitionColumnFilter> result,
                                           Table table) {
        // convert bool_col predicate to bool_col = true
        if (predicate instanceof ColumnRefOperator) {
            predicate = new BinaryPredicateOperator(BinaryType.EQ, predicate, ConstantOperator.TRUE);
        }

        if (CollectionUtils.isEmpty(predicate.getChildren())) {
            return;
        }

        Optional<List<Expr>> optPartitionExprs = getPartitionExprs(table);
        if (optPartitionExprs.isPresent()) {
<<<<<<< HEAD
            predicate = convertPredicate(predicate, optPartitionExprs.get());
=======
            ScalarOperator mapped = convertPredicate(predicate, optPartitionExprs.get());
            if (mapped == predicate && optPartitionExprs.get().size() == 1
                    && predicate instanceof BinaryPredicateOperator
                    && predicate.getChild(0) instanceof ColumnRefOperator columnRef
                    && changesDomain(optPartitionExprs.get().get(0), columnRef)) {
                // The partition expression did not map this bound, so it is still a value of the source column,
                // not a partition value. The pruner would convert it to the partition key's type on its own terms,
                // not through the expression: a string goes through a strict date parse that drops a time part, so
                // b < '2024-01-02 00:00:00' would become < 2024-01-02 on a str2date() partition and prune away the
                // partition of '2024-01-02', a smaller string. Next to a mapped bound on the same column, the two
                // literals would not even compare. Such a bound does not prune.
                return;
            }
            if (mapped != predicate && optPartitionExprs.get().size() == 1
                    && predicate.getChild(0) instanceof ColumnRefOperator columnRef
                    && predicate.getChild(1) instanceof ConstantOperator) {
                plateaus = plateausAt(optPartitionExprs.get().get(0), columnRef,
                        (ConstantOperator) predicate.getChild(1));
            }
            predicate = mapped;
>>>>>>> a8087d1 ([BugFix] Do not prune by a bound that a str2date partition expression does not parse (#88945))
        }

        if (!checkColumnRefCanPartition(predicate.getChild(0), table)) {
            return;
        }

        if (predicate.getChildren().stream().skip(1).anyMatch(SPMFunctions::isSPMFunctions)) {
            if (predicate.getChildren().stream().skip(1).noneMatch(SPMFunctions::canRevert2ScalarOperator)) {
                return;
            }
            ScalarOperator clone = predicate.clone();
            List<ScalarOperator> newChildren = Lists.newArrayList();
            for (ScalarOperator child : clone.getChildren()) {
                if (!SPMFunctions.isSPMFunctions(child)) {
                    newChildren.add(child);
                } else {
                    newChildren.addAll(SPMFunctions.revertSPMFunctions(child));
                }
            }
            clone.getChildren().clear();
            clone.getChildren().addAll(newChildren);
            predicate = clone;
        }

        if (predicate.getChildren().stream().skip(1).anyMatch(d -> !OperatorType.CONSTANT.equals(d.getOpType()))) {
            return;
        }

        // Fast path: build range for date_trunc(...) on expression-partitioned tables; if handled, return.
        if (predicate instanceof BinaryPredicateOperator
                && predicate.getChild(0) instanceof CallOperator
                && buildDateTruncRange((BinaryPredicateOperator) predicate, result, table)) {
            return;
        }

        predicate.accept(COLUMN_FILTER_VISITOR, result);
    }

    /**
     * Whether the partition expression takes {@code columnRef} into another domain, so that a value of the column
     * is not a partition value: str2date() or a cast turns a string into a date, from_unixtime() a number into a
     * DATETIME. date_trunc() keeps the column's own type and does not.
     */
    private static boolean changesDomain(Expr partitionExpr, ColumnRefOperator columnRef) {
        if (!PartitionUtil.isConvertToDate(partitionExpr.getType(), columnRef.getType())) {
            return false;
        }
        List<SlotRef> slots = new ArrayList<>();
        partitionExpr.collect(SlotRef.class, slots);
        return slots.stream().anyMatch(slot -> columnRef.getName().equalsIgnoreCase(slot.getColumnName()));
    }

    // Build a PartitionColumnFilter range for date_trunc predicates. Returns true if handled.
    private static boolean buildDateTruncRange(BinaryPredicateOperator predicate,
                                               Map<String, PartitionColumnFilter> result,
                                               Table table) {
        if (!(table instanceof OlapTable)) {
            return false;
        }
        if (!(predicate.getChild(0) instanceof CallOperator call) ||
                !(predicate.getChild(1) instanceof ConstantOperator rhsConst)) {
            return false;
        }
        if (!FunctionSet.DATE_TRUNC.equals(call.getFnName())) {
            return false;
        }
        PartitionInfo pinfo = ((OlapTable) table).getPartitionInfo();
        if (!(pinfo instanceof ExpressionRangePartitionInfo)) {
            return false;
        }
        ExpressionRangePartitionInfo exprInfo = (ExpressionRangePartitionInfo) pinfo;
        if (!checkPartitionExprsContainsOperator(exprInfo.getPartitionExprs(table.getIdToColumn()), call)) {
            return false;
        }

        try {
            // Partition column and RHS constant as literal
            ColumnRefOperator columnRef = Utils.extractColumnRef(predicate.getChild(0)).get(0);
            LiteralExpr rhsLiteral = convertLiteral(columnRef.getType(), rhsConst);
            if (!(rhsLiteral instanceof DateLiteral) || !(call.getChild(0) instanceof ConstantOperator)) {
                return false;
            }
            // Time unit and normalized endpoints
            String granularity = ((ConstantOperator) call.getChild(0)).getVarchar().toLowerCase();
            LocalDateTime rhsDateTime = ((DateLiteral) rhsLiteral).toLocalDateTime();
            LocalDateTime periodStart = getLowerDateTime(rhsDateTime, granularity);
            LocalDateTime nextPeriodStart = nextUpperDateTime(periodStart, granularity);

            DateLiteral startLit = new DateLiteral(periodStart, rhsLiteral.getType());
            DateLiteral nextStartLit = new DateLiteral(nextPeriodStart, rhsLiteral.getType());

            PartitionColumnFilter filter = result.getOrDefault(columnRef.getName(), new PartitionColumnFilter());
            boolean isAligned = rhsDateTime.equals(periodStart);
            switch (predicate.getBinaryType()) {
                case EQ: {
                    // If RHS constant is not aligned to the granularity, equality can never be true.
                    // Build an empty interval: [L, L)
                    if (!isAligned) {
                        filter.setLowerBound(startLit, true);
                        filter.setUpperBound(startLit, false);
                    } else {
                        filter.setLowerBound(startLit, true);
                        filter.setUpperBound(nextStartLit, false);
                    }
                    break;
                }
                case GE:
                    // If not aligned, minimal satisfying dt starts from next period start [U, +inf)
                    filter.setLowerBound(isAligned ? startLit : nextStartLit, true);
                    break;
                case GT:
                    filter.setLowerBound(nextStartLit, true);
                    break;
                case LE:
                    filter.setUpperBound(nextStartLit, false);
                    break;
                case LT:
                    // If not aligned, T(dt) < C allows dt < U; if aligned, dt < L
                    filter.setUpperBound(isAligned ? startLit : nextStartLit, false);
                    break;
                default:
                    return false;
            }
            filter.setFromFunctionCall();
            result.put(columnRef.getName(), filter);
            return true;
        } catch (Exception e) {
            LOG.warn("build date_trunc column filter failed", e);
            return false;
        }
    }

    public static ScalarOperator convertPredicate(ScalarOperator predicate,
                                                  ExpressionRangePartitionInfoV2 exprRangePartitionInfo,
                                                  Map<ColumnId, Column> idToColumn) {
        if (exprRangePartitionInfo.getPartitionExprsSize() != 1) {
            return predicate;
        }
        Expr firstPartitionExpr = exprRangePartitionInfo.getPartitionExprs(idToColumn).get(0);
        return convertPredicate(predicate, List.of(firstPartitionExpr));
    }
    // Replace the predicate of the query with the predicate of the partition expression and evaluate.
    // If the condition is not met, there will be no change to the predicate.
    public static ScalarOperator convertPredicate(ScalarOperator predicate, List<Expr> partitionExprs) {
        if (partitionExprs.size() != 1) {
            return predicate;
        }
        // Currently only one partition column is supported
        Expr firstPartitionExpr = partitionExprs.get(0);
        Expr predicateExpr = firstPartitionExpr.clone();

        // only support binary predicate
        if (predicate instanceof BinaryPredicateOperator
                && predicate.getChild(0) instanceof ColumnRefOperator
                && predicate.getChild(1) instanceof ConstantOperator) {
            List<ScalarOperator> argument = predicate.getChildren();
            ColumnRefOperator columnRef = (ColumnRefOperator) argument.get(0);
            ConstantOperator constant = (ConstantOperator) argument.get(1);
            boolean success = rewritePredicate(predicateExpr, columnRef, constant);
            if (!success) {
                return predicate;
            }
            ScalarOperator translate = SqlToScalarOperatorTranslator.translate(predicateExpr);
            CallOperator callOperator = AnalyzerUtils.getCallOperator(translate);
            if (callOperator == null) {
                return predicate;
            }
            ScalarOperator evaluation = ScalarOperatorEvaluator.INSTANCE.evaluation(callOperator);
            if (!(evaluation instanceof ConstantOperator result)) {
                return predicate;
            }
            predicate = predicate.clone();
            Optional<ConstantOperator> castResult = result.castTo(predicateExpr.getType());

            if (castResult.isEmpty()) {
                return predicate;
            }
            result = castResult.get();
            predicate.setChild(1, result);
        }
        return predicate;
    }

    private static boolean checkColumnRefCanPartition(ScalarOperator right, Table table) {
        if (OperatorType.VARIABLE.equals(right.getOpType())) {
            return true;
        }

        if (right instanceof CastOperator && OperatorType.VARIABLE.equals(right.getChild(0).getOpType())) {
            Type type = right.getType();
            Type columnType = right.getChild(0).getType();

            if (type.isFixedPointType() && columnType.isFixedPointType()) {
                // LargeIntLiteral getHashValue method is different with IntLiteral
                return type == columnType || (type != Type.LARGEINT && columnType != Type.LARGEINT);
            }

            return type.equals(columnType);
        }

        if (right instanceof CallOperator) {
            if (!(table instanceof OlapTable)) {
                return false;
            }
            PartitionInfo partitionInfo = ((OlapTable) table).getPartitionInfo();
            if (!(partitionInfo instanceof ExpressionRangePartitionInfo)) {
                return false;
            }
            ExpressionRangePartitionInfo expressionRangePartitionInfo = (ExpressionRangePartitionInfo) partitionInfo;
            return checkPartitionExprsContainsOperator(expressionRangePartitionInfo.getPartitionExprs(table.getIdToColumn()),
                    (CallOperator) right);
        }

        return false;
    }

    private static boolean checkPartitionExprsContainsOperator(List<Expr> exprList,
                                                               CallOperator callOperator) {
        // now expr can only support date_trunc,exprList.size() != 1 will remove in the future
        if (CollectionUtils.isEmpty(exprList) || exprList.size() != 1) {
            return false;
        }
        Expr expr = exprList.get(0);
        if (!(expr instanceof FunctionCallExpr)) {
            return false;
        }
        FunctionCallExpr functionCallExpr = (FunctionCallExpr) expr;
        return checkPartitionExprEqualsOperator(functionCallExpr, callOperator);
    }

    private static boolean checkPartitionExprEqualsOperator(FunctionCallExpr functionCallExpr,
                                                            CallOperator callOperator) {
        String fnName = functionCallExpr.getFnName().getFunction();
        if (!Objects.equals(fnName, callOperator.getFnName())) {
            return false;
        }
        if (Objects.equals(fnName, FunctionSet.DATE_TRUNC)) {
            return checkDateTruncEquals(functionCallExpr, callOperator);
        }

        return false;
    }

    private static boolean checkDateTruncEquals(FunctionCallExpr functionCallExpr, CallOperator callOperator) {
        if (callOperator.getChildren().size() != 2 || functionCallExpr.getChildren().size() != 2) {
            return false;
        }
        if (!(functionCallExpr.getChild(0) instanceof StringLiteral &&
                functionCallExpr.getChild(1) instanceof SlotRef)) {
            return false;
        }
        if (!(callOperator.getChild(0) instanceof ConstantOperator &&
                callOperator.getChild(1) instanceof ColumnRefOperator)) {
            return false;
        }

        String exprTimeArg = ((StringLiteral) (functionCallExpr.getChild(0))).getStringValue();
        String callTimeArg = callOperator.getChild(0).toString();
        String exprColumnNameArg = ((SlotRef) (functionCallExpr.getChild(1))).getColumnName();
        String callColumnNameArg = ((ColumnRefOperator) (callOperator.getChild(1))).getName();

        return Objects.equals(exprColumnNameArg, callColumnNameArg) &&
                (Objects.equals(exprTimeArg, callTimeArg) ||
                        (TIME_MAP.containsKey(exprTimeArg) && TIME_MAP.containsKey(callTimeArg) &&
                                TIME_MAP.get(exprTimeArg) > TIME_MAP.get(callTimeArg)));
    }

    private static class ColumnFilterVisitor
            extends ScalarOperatorVisitor<ScalarOperator, Map<String, PartitionColumnFilter>> {
        @Override
        public ScalarOperator visit(ScalarOperator scalarOperator, Map<String, PartitionColumnFilter> context) {
            return scalarOperator;
        }

        @Override
        public ScalarOperator visitBinaryPredicate(BinaryPredicateOperator predicate,
                                                   Map<String, PartitionColumnFilter> context) {
            if (BinaryType.NE == predicate.getBinaryType()
                    || BinaryType.EQ_FOR_NULL == predicate.getBinaryType()) {
                return predicate;
            }

            ColumnRefOperator column = Utils.extractColumnRef(predicate.getChild(0)).get(0);
            ConstantOperator child = (ConstantOperator) predicate.getChild(1);
            PartitionColumnFilter filter = context.getOrDefault(column.getName(), new PartitionColumnFilter());
            if (!predicate.getChild(0).isColumnRef()) {
                filter.setFromFunctionCall();
            }

            try {
                switch (predicate.getBinaryType()) {
                    case EQ:
                        filter.setLowerBound(convertLiteral(column.getType(), child), true);
                        filter.setUpperBound(convertLiteral(column.getType(), child), true);
                        break;
                    case LE:
                        filter.setUpperBound(convertLiteral(column.getType(), child), true);
                        filter.lowerBoundInclusive = true;
                        break;
                    case LT:
                        filter.setUpperBound(convertLiteral(column.getType(), child), false);
                        filter.lowerBoundInclusive = true;
                        break;
                    case GE:
                        filter.setLowerBound(convertLiteral(column.getType(), child), true);
                        break;
                    case GT:
                        filter.setLowerBound(convertLiteral(column.getType(), child), false);
                        break;
                    default:
                        break;
                }

                context.put(column.getName(), filter);
            } catch (SemanticException e) {
                LOG.warn("build column filter failed.", e);
            } catch (AnalysisException e) {
                LOG.warn("build column filter failed.", e);
            }
            return predicate;
        }

        @Override
        public ScalarOperator visitLargeInPredicate(LargeInPredicateOperator predicate,
                                                    Map<String, PartitionColumnFilter> context) {
            throw new UnsupportedOperationException("not support large in predicate in the ColumnFilterConverter");
        }

        @Override
        public ScalarOperator visitInPredicate(InPredicateOperator predicate,
                                               Map<String, PartitionColumnFilter> context) {
            if (predicate.isNotIn()) {
                return predicate;
            }

            ColumnRefOperator column = Utils.extractColumnRef(predicate.getChild(0)).get(0);
            List<LiteralExpr> list = Lists.newArrayList();
            try {
                for (int i = 1; i < predicate.getChildren().size(); i++) {
                    list.add(convertLiteral(column.getType(), (ConstantOperator) predicate.getChild(i)));
                }

                PartitionColumnFilter filter = context.getOrDefault(column.getName(), new PartitionColumnFilter());
                if (null != filter.getInPredicateLiterals()) {
                    filter.getInPredicateLiterals().addAll(list);
                } else {
                    filter.setInPredicateLiterals(list);
                }
                context.put(column.getName(), filter);
            } catch (AnalysisException e) {
                LOG.warn("build column filter failed.", e);
            }

            return predicate;
        }

        @Override
        public ScalarOperator visitIsNullPredicate(IsNullPredicateOperator predicate,
                                                   Map<String, PartitionColumnFilter> context) {
            if (predicate.isNotNull()) {
                return predicate;
            }

            // Consider that case "fn(x) is null", we can not deduce that bound is [NULL, NULL]
            // It's not safe because some values of x can be converted to null and some can not be
            // It's only safe when we are sure that iff. x is null -> fn(x) is null.
            // The simplest way to fix it is only apply this rule when "x is null"
            ScalarOperator root = predicate.getChild(0);
            if (!OperatorType.VARIABLE.equals(root.getOpType())) {
                return predicate;
            }

            ColumnRefOperator column = (ColumnRefOperator) root;

            PartitionColumnFilter filter = new PartitionColumnFilter();
            NullLiteral nullLiteral = new NullLiteral();
            filter.setLowerBound(nullLiteral, true);
            filter.setUpperBound(nullLiteral, true);
            context.put(column.getName(), filter);

            return predicate;
        }
    }

    public static LiteralExpr convertLiteral(ConstantOperator operator) throws AnalysisException {
        return convertLiteral(operator.getType(), operator);
    }

    public static LiteralExpr convertLiteral(Type definedType, ConstantOperator operator) throws AnalysisException {
        Preconditions.checkArgument(!operator.getType().isInvalid());

        if (operator.isNull()) {
            return new NullLiteral();
        }

        LiteralExpr literalExpr;
        switch (operator.getType().getPrimitiveType()) {
            case NULL_TYPE:
                literalExpr = new NullLiteral();
                break;
            case BOOLEAN:
                literalExpr = new BoolLiteral(operator.getBoolean());
                break;
            case TINYINT:
                literalExpr = new IntLiteral(operator.getTinyInt(), operator.getType());
                break;
            case SMALLINT:
                literalExpr = new IntLiteral(operator.getSmallint(), operator.getType());
                break;
            case INT:
                literalExpr = new IntLiteral(operator.getInt(), operator.getType());
                break;
            case BIGINT:
                literalExpr = new IntLiteral(operator.getBigint(), operator.getType());
                break;
            case LARGEINT:
                literalExpr = new LargeIntLiteral(operator.getLargeInt().toString());
                break;
            case FLOAT:
            case DOUBLE:
                literalExpr = new FloatLiteral(operator.getDouble());
                break;
            case DECIMALV2:
            case DECIMAL32:
            case DECIMAL64:
            case DECIMAL128:
            case DECIMAL256:
                literalExpr = new DecimalLiteral(operator.getDecimal());
                break;
            case CHAR:
            case VARCHAR:
            case HLL:
                boolean isConvertToDate = PartitionUtil.isConvertToDate(definedType, operator.getType());
                literalExpr = new StringLiteral(operator.getVarchar());
                if (isConvertToDate) {
                    literalExpr = PartitionUtil.convertToDateLiteral(literalExpr);
                }
                break;
            case DATE:
                LocalDateTime date = operator.getDate();
                literalExpr = new DateLiteral(date.getYear(), date.getMonthValue(), date.getDayOfMonth());
                break;
            case DATETIME:
                LocalDateTime datetime = operator.getDate();
                literalExpr = new DateLiteral(datetime.getYear(), datetime.getMonthValue(), datetime.getDayOfMonth(),
                        datetime.getHour(), datetime.getMinute(), datetime.getSecond(), datetime.getNano() / 1000);
                break;
            default:
                throw new AnalysisException("Type[" + operator.getType().toSql() + "] not supported.");
        }

        Preconditions.checkNotNull(literalExpr);
        return literalExpr;
    }

}
