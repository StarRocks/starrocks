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

package com.starrocks.sql.optimizer.statistics;

import com.google.common.base.Preconditions;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.common.Pair;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.common.TypeManager;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.LargeInPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperatorVisitor;
import com.starrocks.sql.optimizer.rewrite.scalar.FoldConstantsRule;
import com.starrocks.sql.spm.SPMFunctions;
import com.starrocks.type.BooleanType;
import com.starrocks.type.ScalarType;
import com.starrocks.type.Type;
import org.apache.commons.math3.util.Precision;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

import static com.starrocks.sql.optimizer.statistics.HistogramStatisticsUtils.estimateInPredicateWithHistogram;
import static com.starrocks.sql.optimizer.statistics.StatisticsEstimateUtils.computeCompoundStatsWithMultiColumnOptimize;

public class PredicateStatisticsCalculator {
    public static Statistics statisticsCalculate(ScalarOperator predicate, Statistics statistics) {
        if (predicate == null) {
            return statistics;
        }

        // The time-complexity of PredicateStatisticsCalculatingVisitor OR row-count is O(2^n), n is OR number
        if (countDisConsecutiveOr(predicate, 0, false) > StatisticsEstimateCoefficient.DEFAULT_OR_OPERATOR_LIMIT) {
            return predicate.accept(new LargeOrCalculatingVisitor(statistics), null);
        } else {
            return predicate.accept(new BaseCalculatingVisitor(statistics), null);
        }
    }

    private static long countDisConsecutiveOr(ScalarOperator root, long count, boolean isConsecutive) {
        boolean isOr = OperatorType.COMPOUND.equals(root.getOpType()) && ((CompoundPredicateOperator) root).isOr();
        if (isOr && !isConsecutive) {
            count = count + 1;
        }

        for (ScalarOperator child : root.getChildren()) {
            count = countDisConsecutiveOr(child, count, isOr);
        }

        return count;
    }

    private static class BaseCalculatingVisitor extends ScalarOperatorVisitor<Statistics, Void> {
        protected final Statistics statistics;

        public BaseCalculatingVisitor(Statistics statistics) {
            this.statistics = statistics;
        }

        protected boolean checkNeedEvalEstimate(ScalarOperator predicate) {
            if (predicate == null) {
                return false;
            }
            // check predicate need to eval
            if (predicate.isNotEvalEstimate()) {
                return false;
            }
            // extract range predicate scalar operator with unknown column statistics will not eval
            if (predicate.isFromPredicateRangeDerive()) {
                for (ColumnStatistic cs : statistics.getColumnStatistics().values()) {
                    if (cs.isUnknown()) {
                        return false;
                    }
                }
            }
            return true;
        }

        @Override
        public Statistics visit(ScalarOperator predicate, Void context) {
            if (!checkNeedEvalEstimate(predicate)) {
                return statistics;
            }
            double outputRowCount =
                    statistics.getOutputRowCount() * StatisticsEstimateCoefficient.PREDICATE_UNKNOWN_FILTER_COEFFICIENT;
            return StatisticsEstimateUtils.adjustStatisticsByRowCount(
                    statistics.withOutputRowCount(outputRowCount),
                    outputRowCount);
        }

        @Override
        public Statistics visitVariableReference(ColumnRefOperator variable, Void context) {
            if (!checkNeedEvalEstimate(variable)) {
                return statistics;
            }

            if (!variable.getType().isBoolean()) {
                return visit(variable, context);
            }

            try {
                BinaryPredicateOperator binaryPredicateOperator = new BinaryPredicateOperator(
                        BinaryType.EQ, variable, ConstantOperator.createBoolean(true));
                return visitBinaryPredicate(binaryPredicateOperator, context);
            } catch (Exception e) {
                return visit(variable, context);
            }
        }

        @Override
        public Statistics visitLargeInPredicate(LargeInPredicateOperator predicate, Void context) {
            throw new UnsupportedOperationException("not support large in predicate in the PredicateStatisticsCalculator");
        }

        @Override
        public Statistics visitInPredicate(InPredicateOperator predicate, Void context) {
            if (!checkNeedEvalEstimate(predicate)) {
                return statistics;
            }
            if (SPMFunctions.isSPMFunctions(predicate)) {
                if (SPMFunctions.canRevert2ScalarOperator(predicate)) {
                    predicate = (InPredicateOperator) SPMFunctions.revertSPMFunctions(predicate).get(0);
                } else {
                    return statistics;
                }
            }
            Statistics estimated = estimateInPredicate(predicate);
            return predicate.isNotIn() ? estimated : keepInputStatsUnderLossyCast(predicate.getChild(0), estimated);
        }

        private Statistics estimateInPredicate(InPredicateOperator predicate) {
            double selectivity;

            ScalarOperator firstChild = getChildForCastOperator(predicate.getChild(0));
            // 1. compute the inPredicate children column statistics
            ColumnStatistic inColumnStatistic = getExpressionStatistic(firstChild);

            List<ScalarOperator> otherChildrenList = predicate.getChildren().stream().skip(1).toList();
            otherChildrenList = otherChildrenList.stream().map(this::getChildForCastOperator).distinct().toList();
            boolean allConstants = otherChildrenList.stream().allMatch(op -> op instanceof ConstantOperator);

            if (!predicate.isSubquery() && firstChild.isColumnRef() && !inColumnStatistic.isUnknown() &&
                    inColumnStatistic.getHistogram() != null && allConstants) {
                return estimateInPredicateWithHistogram(
                        (ColumnRefOperator) firstChild,
                        inColumnStatistic,
                        otherChildrenList.stream()
                                .map(op -> (ConstantOperator) op)
                                .collect(Collectors.toList()),
                        predicate.isNotIn(),
                        statistics
                );
            }

            List<ColumnStatistic> otherChildrenColumnStatisticList =
                    otherChildrenList.stream().distinct().map(this::getExpressionStatistic).toList();

            // using ndv to estimate string col inPredicate
            if (!predicate.isNotIn() && firstChild.getType().getPrimitiveType().isCharFamily()
                    && firstChild.isColumnRef()
                    && !inColumnStatistic.isUnknown()) {
                selectivity = Math.min(otherChildrenList.size() / inColumnStatistic.getDistinctValuesCount(), 1);

                double rowCount = Math.max(1, statistics.getOutputRowCount() * selectivity);

                // only columnRefOperator could add column statistic to statistics.
                ColumnRefOperator childOpt = (ColumnRefOperator) firstChild;
                ColumnStatistic newInColumnStatistic =
                        ColumnStatistic.builder()
                                .setDistinctValuesCount(Math.min(inColumnStatistic.getDistinctValuesCount(),
                                        otherChildrenList.size()))
                                .setAverageRowSize(inColumnStatistic.getAverageRowSize())
                                .setNullsFraction(0)
                                .build();

                Statistics inStatistics = Statistics.buildFrom(statistics).setOutputRowCount(rowCount).
                        addColumnStatistic(childOpt, newInColumnStatistic).build();
                return StatisticsEstimateUtils.adjustStatisticsByRowCount(inStatistics, rowCount);
            }

            double columnMaxVal = inColumnStatistic.getMaxValue();
            double columnMinVal = inColumnStatistic.getMinValue();
            double columnDistinctValues = inColumnStatistic.getDistinctValuesCount();

            double otherChildrenMaxValue =
                    otherChildrenColumnStatisticList.stream().mapToDouble(ColumnStatistic::getMaxValue).max()
                            .orElse(Double.POSITIVE_INFINITY);
            double otherChildrenMinValue =
                    otherChildrenColumnStatisticList.stream().mapToDouble(ColumnStatistic::getMinValue).min()
                            .orElse(Double.NEGATIVE_INFINITY);
            double otherChildrenDistinctValues =
                    otherChildrenColumnStatisticList.stream().mapToDouble(ColumnStatistic::getDistinctValuesCount)
                            .sum();
            boolean hasOverlap =
                    Math.max(columnMinVal, otherChildrenMinValue) <= Math.min(columnMaxVal, otherChildrenMaxValue);

            // 2 .compute the in predicate selectivity
            if (inColumnStatistic.isUnknown() || inColumnStatistic.hasNaNValue() ||
                    otherChildrenColumnStatisticList.stream().anyMatch(
                            columnStatistic -> columnStatistic.hasNaNValue() || columnStatistic.isUnknown()) ||
                    !(firstChild.isColumnRef())) {
                // use default selectivity if column statistic is unknown or has NaN values.
                // can not get accurate column statistics if it is not ColumnRef operator
                selectivity = predicate.isNotIn() ?
                        1 - StatisticsEstimateCoefficient.IN_PREDICATE_DEFAULT_FILTER_COEFFICIENT :
                        StatisticsEstimateCoefficient.IN_PREDICATE_DEFAULT_FILTER_COEFFICIENT;
            } else {
                // children column statistics are not unknown.
                selectivity = hasOverlap ?
                        Math.min(1.0, otherChildrenDistinctValues / inColumnStatistic.getDistinctValuesCount()) : 0.0;
                selectivity = predicate.isNotIn() ? 1 - selectivity : selectivity;
            }
            // avoid not in predicate too small
            if (predicate.isNotIn() && Precision.equals(selectivity, 0.0, 0.000001d)) {
                selectivity = 1 - StatisticsEstimateCoefficient.IN_PREDICATE_DEFAULT_FILTER_COEFFICIENT;
            }

            double rowCount = Math.min(statistics.getOutputRowCount() * selectivity, statistics.getOutputRowCount());

            // 3. compute the inPredicate first child column statistics after in predicate
            if (otherChildrenColumnStatisticList.stream()
                    .noneMatch(columnStatistic -> columnStatistic.hasNaNValue() || columnStatistic.isUnknown()) &&
                    !predicate.isNotIn() && hasOverlap) {
                columnMaxVal = Math.min(columnMaxVal, otherChildrenMaxValue);
                columnMinVal = Math.max(columnMinVal, otherChildrenMinValue);
                columnDistinctValues = Math.min(columnDistinctValues, otherChildrenDistinctValues);
            }
            ColumnStatistic newInColumnStatistic =
                    ColumnStatistic.buildFrom(inColumnStatistic).setDistinctValuesCount(columnDistinctValues)
                            .setMinValue(columnMinVal)
                            .setMaxValue(columnMaxVal).build();

            // only columnRefOperator could add column statistic to statistics
            Optional<ColumnRefOperator> childOpt =
                    firstChild.isColumnRef() ? Optional.of((ColumnRefOperator) firstChild) : Optional.empty();

            Statistics inStatistics = childOpt.map(operator ->
                            Statistics.buildFrom(statistics).setOutputRowCount(rowCount).
                                    addColumnStatistic(operator, newInColumnStatistic).build()).
                    orElseGet(() -> statistics.withOutputRowCount(rowCount));
            return StatisticsEstimateUtils.adjustStatisticsByRowCount(inStatistics, rowCount);
        }

        @Override
        public Statistics visitIsNullPredicate(IsNullPredicateOperator predicate, Void context) {
            if (!checkNeedEvalEstimate(predicate)) {
                return statistics;
            }
            double selectivity = 1;
            List<ColumnRefOperator> children = Utils.extractColumnRef(predicate);
            if (children.size() != 1) {
                selectivity = predicate.isNotNull() ?
                        1 - StatisticsEstimateCoefficient.IS_NULL_PREDICATE_DEFAULT_FILTER_COEFFICIENT :
                        StatisticsEstimateCoefficient.IS_NULL_PREDICATE_DEFAULT_FILTER_COEFFICIENT;
                double rowCount = statistics.getOutputRowCount() * selectivity;
                return statistics.withOutputRowCount(rowCount);
            }
            ColumnStatistic isNullColumnStatistic = statistics.getColumnStatistic(children.get(0));
            if (isNullColumnStatistic.isUnknown()) {
                selectivity = predicate.isNotNull() ?
                        1 - StatisticsEstimateCoefficient.IS_NULL_PREDICATE_DEFAULT_FILTER_COEFFICIENT :
                        StatisticsEstimateCoefficient.IS_NULL_PREDICATE_DEFAULT_FILTER_COEFFICIENT;
            } else {
                selectivity = predicate.isNotNull() ? 1 - isNullColumnStatistic.getNullsFraction() :
                        isNullColumnStatistic.getNullsFraction();
            }
            // The null fraction above an outer join is itself an estimate: avoid a selectivity too small because of its
            // error. A scan reads it from its statistics, but 0 there may only mean that no null count was collected:
            // connectors fill in 0 until the ANALYZE statistics are loaded. And it is the fraction of the column: an
            // expression on it can add NULLs of its own (CAST(s AS INT) IS NULL).
            if (!predicate.getChild(0).isColumnRef() || isNullColumnStatistic.isUnknown()
                    || isNullColumnStatistic.getNullsFraction() == 0
                    || statistics.getStatsSource() == Statistics.StatsSource.NONE) {
                selectivity = Math.max(selectivity,
                        StatisticsEstimateCoefficient.IS_NULL_PREDICATE_DEFAULT_FILTER_COEFFICIENT);
            }
            double rowCount = statistics.getOutputRowCount() * selectivity;
            Statistics.Builder builder = Statistics.buildFrom(statistics).setOutputRowCount(rowCount);
            builder.addColumnStatistic(children.get(0), ColumnStatistic.buildFrom(isNullColumnStatistic)
                    .setNullsFraction(predicate.isNotNull() ? 0.0 : 1.0)
                    .build());
            return StatisticsEstimateUtils.adjustStatisticsByRowCount(builder.build(), rowCount);
        }

        // Most comparisons of two constants are folded before the estimate, but a rewrite can leave one behind, such as
        // `false = false`. The query is valid, so estimate it.
        private Statistics estimateConstantComparison(BinaryPredicateOperator predicate) {
            ScalarOperator left = predicate.getChild(0);
            ScalarOperator right = predicate.getChild(1);
            if (!left.isConstantNull() && !right.isConstantNull() && !left.getType().equals(right.getType())) {
                return visit(predicate, null);
            }
            ScalarOperator result = new FoldConstantsRule().visitBinaryPredicate(predicate, null);
            if (!result.isConstantRef()) {
                return visit(predicate, null);
            }
            return result.isConstantTrue() ? statistics : statistics.withOutputRowCount(0.0);
        }

        @Override
        public Statistics visitBinaryPredicate(BinaryPredicateOperator predicate, Void context) {
            if (!checkNeedEvalEstimate(predicate)) {
                return statistics;
            }
            ScalarOperator leftChild = predicate.getChild(0);
            ScalarOperator rightChild = predicate.getChild(1);
            if (leftChild.isConstantRef() && rightChild.isConstantRef()) {
                return estimateConstantComparison(predicate);
            }
            Preconditions.checkState(!(leftChild.isConstant() && rightChild.isVariable()),
                    "Constant-cmp-Column not supported here, %s should be deal earlier", predicate);
            // For CastOperator, we need use child as column statistics
            leftChild = getChildForCastOperator(leftChild);
            rightChild = getChildForCastOperator(rightChild);

            // For SPM functions, we try to revert to origin scalar operator
            // in actually, SPMFunction also support the correct statistics, but the implement of binary
            // predicate depend on ConstantOperator, not ConstantExpression, it's take SPM's plan is
            // different with origin plan.
            if (SPMFunctions.isSPMFunctions(leftChild) && SPMFunctions.canRevert2ScalarOperator(leftChild)) {
                leftChild = SPMFunctions.revertSPMFunctions(leftChild).get(0);
            }
            if (SPMFunctions.isSPMFunctions(rightChild) && SPMFunctions.canRevert2ScalarOperator(rightChild)) {
                rightChild = SPMFunctions.revertSPMFunctions(rightChild).get(0);
            }

            // compute left and right column statistics
            ColumnStatistic leftColumnStatistic = getExpressionStatistic(leftChild);
            ColumnStatistic rightColumnStatistic = getExpressionStatistic(rightChild);
            // do not use NaN to estimate predicate
            if (leftColumnStatistic.hasNaNValue()) {
                leftColumnStatistic =
                        ColumnStatistic.buildFrom(leftColumnStatistic).setMaxValue(Double.POSITIVE_INFINITY)
                                .setMinValue(Double.NEGATIVE_INFINITY).build();
            }
            if (rightColumnStatistic.hasNaNValue()) {
                rightColumnStatistic =
                        ColumnStatistic.buildFrom(rightColumnStatistic).setMaxValue(Double.POSITIVE_INFINITY)
                                .setMinValue(Double.NEGATIVE_INFINITY).build();
            }

            if (leftChild.isVariable()) {
                Optional<ColumnRefOperator> leftChildOpt;
                // only columnRefOperator could add column statistic to statistics
                leftChildOpt = leftChild.isColumnRef() ? Optional.of((ColumnRefOperator) leftChild) : Optional.empty();

                if (rightChild.isConstantRef()) {
                    Optional<ConstantOperator> constantOperator = Optional.of((ConstantOperator) rightChild);
                    Statistics binaryStats =
                            BinaryPredicateStatisticCalculator.estimateColumnToConstantComparison(leftChildOpt,
                                    leftColumnStatistic, predicate, constantOperator, statistics);
                    Statistics estimated = StatisticsEstimateUtils.adjustStatisticsByRowCount(binaryStats,
                            binaryStats.getOutputRowCount());
                    // `<=> NULL` keeps only the NULL rows, whatever the cast does to the other values
                    if (predicate.getBinaryType() == BinaryType.EQ_FOR_NULL && ((ConstantOperator) rightChild).isNull()) {
                        return estimated;
                    }
                    // a comparison through a lossy cast keeps every source value that maps into the kept range
                    boolean pointPredicate = predicate.getBinaryType() == BinaryType.EQ
                            || predicate.getBinaryType() == BinaryType.EQ_FOR_NULL;
                    return pointPredicate ? keepInputStatsUnderLossyCast(predicate.getChild(0), estimated)
                            : keepInputDistinctValuesUnderLossyCast(predicate.getChild(0), estimated);
                } else {
                    Statistics binaryStats = BinaryPredicateStatisticCalculator.estimateColumnToColumnComparison(
                            leftChild, leftColumnStatistic,
                            rightChild, rightColumnStatistic,
                            predicate, statistics);
                    return StatisticsEstimateUtils.adjustStatisticsByRowCount(binaryStats,
                            binaryStats.getOutputRowCount());
                }
            } else {
                // constant compare constant
                double outputRowCount = statistics.getOutputRowCount() *
                        StatisticsEstimateCoefficient.CONSTANT_TO_CONSTANT_PREDICATE_COEFFICIENT;
                return StatisticsEstimateUtils.adjustStatisticsByRowCount(
                        statistics.withOutputRowCount(outputRowCount), outputRowCount);
            }
        }

        @Override
        public Statistics visitCompoundPredicate(CompoundPredicateOperator predicate, Void context) {
            if (!checkNeedEvalEstimate(predicate)) {
                return statistics;
            }

            if (predicate.isAnd()) {
                Pair<Map<ColumnRefOperator, ConstantOperator>, List<ScalarOperator>> extracted =
                        Utils.separateEqualityPredicates(predicate);

                if (extracted.first.size() > 1) {
                    return computeCompoundStatsWithMultiColumnOptimize(predicate, statistics);
                }

                Statistics leftStatistics = predicate.getChild(0).accept(this, null);
                Statistics andStatistics =
                        predicate.getChild(1).accept(new BaseCalculatingVisitor(leftStatistics), null);
                return StatisticsEstimateUtils.adjustStatisticsByRowCount(andStatistics,
                        andStatistics.getOutputRowCount());
            } else if (predicate.isOr()) {
                List<ScalarOperator> disjunctive = Utils.extractDisjunctive(predicate);
                Statistics cumulativeStatistics = disjunctive.get(0).accept(this, null);
                double rowCount = cumulativeStatistics.getOutputRowCount();

                for (int i = 1; i < disjunctive.size(); ++i) {
                    Statistics orItemStatistics = disjunctive.get(i).accept(this, null);
                    Statistics andStatistics =
                            disjunctive.get(i).accept(new BaseCalculatingVisitor(cumulativeStatistics), null);
                    rowCount = cumulativeStatistics.getOutputRowCount() + orItemStatistics.getOutputRowCount() -
                            andStatistics.getOutputRowCount();
                    rowCount = Math.min(rowCount, statistics.getOutputRowCount());
                    cumulativeStatistics =
                            computeOrPredicateStatistics(cumulativeStatistics, orItemStatistics, andStatistics, rowCount);
                }

                return StatisticsEstimateUtils.adjustStatisticsByRowCount(cumulativeStatistics, rowCount);
            } else {
                Statistics inputStatistics = predicate.getChild(0).accept(this, null);
                double rowCount = Math.max(0, statistics.getOutputRowCount() - inputStatistics.getOutputRowCount());
                return StatisticsEstimateUtils.adjustStatisticsByRowCount(statistics.withOutputRowCount(rowCount), rowCount);
            }
        }

        protected Statistics computeOrPredicateStatistics(Statistics cumulativeStatistics, Statistics orItemStatistics,
                                                          Statistics andStatistics, double rowCount) {
            Statistics.Builder builder = Statistics.buildFrom(cumulativeStatistics);
            builder.setOutputRowCount(rowCount);

            cumulativeStatistics.getColumnStatistics().forEach((columnRefOperator, columnStatistic) -> {
                ColumnStatistic.Builder columnBuilder = ColumnStatistic.buildFrom(columnStatistic);
                ColumnStatistic rightColumnStatistic = orItemStatistics.getColumnStatistic(columnRefOperator);
                columnBuilder.setMinValue(Math.min(columnStatistic.getMinValue(), rightColumnStatistic.getMinValue()));
                columnBuilder.setMaxValue(Math.max(columnStatistic.getMaxValue(), rightColumnStatistic.getMaxValue()));
                double originalNdv = statistics.getColumnStatistic(columnRefOperator).getDistinctValuesCount();
                double accumulatedNdv = columnStatistic.getDistinctValuesCount() + rightColumnStatistic.getDistinctValuesCount();
                columnBuilder.setDistinctValuesCount(Math.min(originalNdv, accumulatedNdv));
                // an arm that narrowed the histogram (`col = const` keeps that value only) describes that arm only
                if (!Objects.equals(columnStatistic.getHistogram(), rightColumnStatistic.getHistogram())) {
                    columnBuilder.setHistogram(null);
                }
                double origNulls =
                        statistics.getColumnStatistic(columnRefOperator).getNullsFraction() * statistics.getOutputRowCount();
                double leftNulls = cumulativeStatistics.getOutputRowCount() * columnStatistic.getNullsFraction();
                double rightNulls = orItemStatistics.getOutputRowCount() * rightColumnStatistic.getNullsFraction();
                // Without counting intersection, overlapping null rows are counted twice and the propagated
                // null fraction is inflated.
                double intersectionNulls = andStatistics == null ? 0.0 : andStatistics.getOutputRowCount() *
                        andStatistics.getColumnStatistic(columnRefOperator).getNullsFraction();
                // The intersection can't hold more null rows than either arm
                double cappedIntersectionNulls = Math.min(intersectionNulls, Math.min(leftNulls, rightNulls));
                double unionNulls = Math.max(0.0, leftNulls + rightNulls - cappedIntersectionNulls);
                double cappedUnionNulls = Math.min(unionNulls, Math.min(origNulls, rowCount));
                double nullsFraction = rowCount > 0 ? Math.min(1.0, cappedUnionNulls / rowCount) : 0.0;
                columnBuilder.setNullsFraction(nullsFraction);

                builder.addColumnStatistic(columnRefOperator, columnBuilder.build());
            });
            return builder.build();
        }

        @Override
        public Statistics visitConstant(ConstantOperator constant, Void context) {
            if (constant.getBoolean()) {
                return statistics;
            } else {
                return statistics.withOutputRowCount(0.0);
            }
        }

        @Override
        public Statistics visitCall(CallOperator call, Void context) {
            if (call.getType() != BooleanType.BOOLEAN) {
                return visit(call, context);
            }

            if (call.getFnName().equalsIgnoreCase(FunctionSet.IF)) {
                return ifPredicate(call);
            }

            return visit(call, context);
        }

        // The statistics are computed by building the equivalent predicate using AND and OR, and computing its statistics.
        // example:
        //                       IF
        //               /       |        \
        //      condition   predicate1     predicate2
        //
        // equivalent predicate:
        //                            OR
        //                   /                   \
        //                AND                     AND
        //               /   \                   /   \
        //      condition     predicate1       OR     predicate2
        //                                    /  \
        //                   condition IS NULL    NOT ( condition )
        private Statistics ifPredicate(CallOperator predicate) {
            List<ScalarOperator> children = predicate.getChildren();
            ScalarOperator trueBranch = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND,
                    children.get(0), children.get(1));

            ScalarOperator isNullCondition = new IsNullPredicateOperator(false, children.get(0));
            ScalarOperator notCondition = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.NOT,
                    children.get(0));
            ScalarOperator falseBranchCondition = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR,
                    isNullCondition, notCondition);
            ScalarOperator falseBranch = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND,
                    falseBranchCondition, children.get(2));

            CompoundPredicateOperator equivalentCompoundPredicate =
                    new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR, trueBranch, falseBranch);

            return equivalentCompoundPredicate.accept(this, null);
        }

        private ScalarOperator getChildForCastOperator(ScalarOperator operator) {
            if (operator instanceof CastOperator) {
                operator = getChildForCastOperator(operator.getChild(0));
            }
            return operator;
        }

        /**
         * `CAST(c AS t) = const` (or `<=> const`) and `CAST(c AS t) IN (...)` are estimated from the statistics of
         * c. When the cast maps distinct values of c to one value (a string or DATETIME to an INT, a DOUBLE to an
         * INT, ...), the values it keeps are not those the estimate narrows c to: `CAST(c AS INT) = 1` keeps '1', '01' and '1.0'.
         * c then keeps its input NDV, capped by the estimated rows, and its input range. It loses its histogram,
         * which describes the unfiltered values, and keeps the null fraction the estimate gave it.
         */
        private Statistics keepInputStatsUnderLossyCast(ScalarOperator operand, Statistics estimated) {
            ColumnRefOperator column = lossyCastSourceColumn(operand);
            if (column == null) {
                return estimated;
            }
            ColumnStatistic input = statistics.getColumnStatistic(column);
            ColumnStatistic kept = ColumnStatistic.buildFrom(input)
                    .setDistinctValuesCount(keptDistinctValues(input, estimated))
                    .setNullsFraction(estimated.getColumnStatistics().containsKey(column)
                            ? estimated.getColumnStatistic(column).getNullsFraction() : input.getNullsFraction())
                    .setHistogram(null)
                    .build();
            return Statistics.buildFrom(estimated).addColumnStatistic(column, kept).build();
        }

        // Other comparisons through a lossy cast keep the estimate, but not an NDV narrowed by the range of the
        // target type: `CAST(d AS INT) <= 1` keeps every d in [1, 2).
        private Statistics keepInputDistinctValuesUnderLossyCast(ScalarOperator operand, Statistics estimated) {
            ColumnRefOperator column = lossyCastSourceColumn(operand);
            if (column == null || !estimated.getColumnStatistics().containsKey(column)) {
                return estimated;
            }
            ColumnStatistic kept = ColumnStatistic.buildFrom(estimated.getColumnStatistic(column))
                    .setDistinctValuesCount(keptDistinctValues(statistics.getColumnStatistic(column), estimated))
                    .build();
            return Statistics.buildFrom(estimated).addColumnStatistic(column, kept).build();
        }

        // the column under a cast that maps distinct values to one, if its statistics are known
        private ColumnRefOperator lossyCastSourceColumn(ScalarOperator operand) {
            ScalarOperator column = getChildForCastOperator(operand);
            if (!column.isColumnRef() || keepsDistinctValues(operand)
                    || !statistics.getColumnStatistics().containsKey((ColumnRefOperator) column)) {
                return null;
            }
            return (ColumnRefOperator) column;
        }

        // the input NDV, capped by the estimated rows
        private static double keptDistinctValues(ColumnStatistic input, Statistics estimated) {
            double distinctValues = input.getDistinctValuesCount();
            double rows = estimated.getOutputRowCount();
            if (Double.isFinite(distinctValues) && Double.isFinite(rows)) {
                distinctValues = Math.min(distinctValues, Math.max(1, rows));
            }
            return distinctValues;
        }

        // whether every cast down to the column keeps distinct values apart
        private static boolean keepsDistinctValues(ScalarOperator operator) {
            while (operator instanceof CastOperator cast) {
                if (!castKeepsDistinctValues(cast)) {
                    return false;
                }
                operator = cast.getChild(0);
            }
            return true;
        }

        private static boolean castKeepsDistinctValues(CastOperator cast) {
            Type from = cast.fromType();
            Type to = cast.getType();
            if (from.isStringType() && to.isStringType()) {
                return !cast.isTruncatingCharCast();
            }
            if (from.equals(to) || (from.isBoolean() && to.isNumericType())) {
                return true;
            }
            if ((from.isDate() && to.isDatetime()) || (from.isFloat() && to.isDouble())) {
                return true;
            }
            int fromBits = from.isFixedPointType() ? (from.getPrimitiveType().getSlotSize() << 3) - 1 : -1;
            if (fromBits > 0 && to.isFixedPointType()) {
                return to.getPrimitiveType().getSlotSize() >= from.getPrimitiveType().getSlotSize();
            }
            if (fromBits > 0 && to.isFloatingPointType()) {
                return fromBits <= (to.isFloat() ? 24 : 53);
            }
            if ((fromBits > 0 || from.isDecimalV3()) && to.isDecimalV3()) {
                return TypeManager.isAssignable2Decimal((ScalarType) to, (ScalarType) from);
            }
            return false;
        }

        private ColumnStatistic getExpressionStatistic(ScalarOperator operator) {
            return ExpressionStatisticCalculator.calculate(operator, statistics);
        }
    }

    private static class LargeOrCalculatingVisitor extends BaseCalculatingVisitor {
        public LargeOrCalculatingVisitor(Statistics statistics) {
            super(statistics);
        }

        @Override
        public Statistics visitCompoundPredicate(CompoundPredicateOperator predicate, Void context) {
            if (!checkNeedEvalEstimate(predicate)) {
                return statistics;
            }

            if (predicate.isAnd()) {
                Pair<Map<ColumnRefOperator, ConstantOperator>, List<ScalarOperator>> extracted =
                        Utils.separateEqualityPredicates(predicate);

                if (extracted.first.size() > 1) {
                    return computeCompoundStatsWithMultiColumnOptimize(predicate, statistics);
                }

                Statistics leftStatistics = predicate.getChild(0).accept(this, null);
                Statistics andStatistics = predicate.getChild(1)
                        .accept(new LargeOrCalculatingVisitor(leftStatistics), null);
                return StatisticsEstimateUtils.adjustStatisticsByRowCount(andStatistics,
                        andStatistics.getOutputRowCount());
            } else if (predicate.isOr()) {
                List<ScalarOperator> disjunctive = Utils.extractDisjunctive(predicate);
                Statistics baseStatistics = disjunctive.get(0).accept(this, null);
                double rowCount = baseStatistics.getOutputRowCount();

                for (int i = 1; i < disjunctive.size(); ++i) {
                    Statistics orStatistics = disjunctive.get(i).accept(this, null);
                    rowCount = (baseStatistics.getOutputRowCount() + orStatistics.getOutputRowCount()) / 2;
                    rowCount = Math.max(rowCount, baseStatistics.getOutputRowCount());
                    rowCount = Math.max(rowCount, orStatistics.getOutputRowCount());
                    rowCount = Math.min(rowCount, statistics.getOutputRowCount());
                    // This path uses an averaging heuristic and does not estimate the arms' intersection,
                    // so no inclusion/exclusion adjustment is applied here (andStatistics is null).
                    baseStatistics = computeOrPredicateStatistics(baseStatistics, orStatistics, null, rowCount);
                }

                return StatisticsEstimateUtils.adjustStatisticsByRowCount(baseStatistics, rowCount);
            } else {
                Statistics inputStatistics = predicate.getChild(0).accept(this, null);
                double rowCount = Math.max(0, statistics.getOutputRowCount() - inputStatistics.getOutputRowCount());
                return StatisticsEstimateUtils.adjustStatisticsByRowCount(statistics.withOutputRowCount(rowCount), rowCount);
            }
        }

        @Override
        protected Statistics computeOrPredicateStatistics(Statistics baseStatistics, Statistics orItemStatistics,
                                                          Statistics andStatistics, double rowCount) {
            // support simple avg statistics
            Statistics.Builder builder = Statistics.buildFrom(baseStatistics);
            builder.setOutputRowCount(rowCount);

            baseStatistics.getColumnStatistics().forEach((columnRefOperator, columnStatistic) -> {
                ColumnStatistic.Builder columnBuilder = ColumnStatistic.buildFrom(columnStatistic);
                ColumnStatistic rightColumnStatistic = orItemStatistics.getColumnStatistic(columnRefOperator);
                columnBuilder.setMinValue(Math.min(columnStatistic.getMinValue(), rightColumnStatistic.getMinValue()));
                columnBuilder.setMaxValue(Math.max(columnStatistic.getMaxValue(), rightColumnStatistic.getMaxValue()));
                double distinct = Math.max(1,
                        (columnStatistic.getDistinctValuesCount() + rightColumnStatistic.getDistinctValuesCount()) / 2);
                // nullsFraction is a ratio, not a count like distinct/NDV above it - cap at 1
                // instead of flooring at 1, which forced every merge to the constant 1.0.
                double nulls = Math.min(1.0,
                        (columnStatistic.getNullsFraction() + rightColumnStatistic.getNullsFraction()) / 2);
                columnBuilder.setDistinctValuesCount(distinct);
                columnBuilder.setNullsFraction(nulls);
                if (!Objects.equals(columnStatistic.getHistogram(), rightColumnStatistic.getHistogram())) {
                    columnBuilder.setHistogram(null);
                }
                builder.addColumnStatistic(columnRefOperator, columnBuilder.build());
            });
            return builder.build();
        }

    }
}
