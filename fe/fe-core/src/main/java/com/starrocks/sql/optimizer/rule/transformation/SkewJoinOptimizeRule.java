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

package com.starrocks.sql.optimizer.rule.transformation;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Function;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.TableFunction;
import com.starrocks.common.Pair;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.ast.HintNode;
import com.starrocks.sql.ast.JoinOperator;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.common.TypeManager;
import com.starrocks.sql.optimizer.JoinHelper;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.logical.LogicalJoinOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalProjectOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalTableFunctionOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalValuesOperator;
import com.starrocks.sql.optimizer.operator.pattern.Pattern;
import com.starrocks.sql.optimizer.operator.scalar.ArrayOperator;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CaseWhenOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.ReplaceColumnRefRewriter;
import com.starrocks.sql.optimizer.rewrite.ScalarOperatorRewriter;
import com.starrocks.sql.optimizer.rule.Rule;
import com.starrocks.sql.optimizer.rule.RuleType;
import com.starrocks.sql.optimizer.skew.DataSkew;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.type.ArrayType;
import com.starrocks.type.BooleanType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.NullType;
import com.starrocks.type.Type;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

/***
 *  SQL : select * from t0 join[skew|t0.v1(1,2,3)] t1 on t0.v1 = t1.v4;
 *
 *     Join[skew|t0.v1(skewValueList)](v1 = v4)              Join (v1 = v4 and rand_col1 = rand_cal2)
 *      /                         \            =>             /                                   \
 *     t0                         t1                    Project(v1, rand_col1)             Project(v4, rand_col2)
 *                                                          |                                       |
 *                                                       t0                              left join(v1 = unnest)
 *                                                                                       /               \
 *                                                                                     t1          generate_serials
 *                                                                                              (0~skewJoinRandRange)
 *                                                                                                       |
 *                                                                                          unnest(Array[skewValueList])
 *
 *
 *
 *  rand_col1 : case when v1 is NULL then round(rand() * skewJoinRandRange
 *              when v1 in (1,2,3) then round(rand() * skewJoinRandRange) else 0 end)
 *  rand_col2 : case when generate_serials is NOT NULL generate_serials else 0 end
 *  skewJoinRandRange is a session variable, default value is 1000
 *  skewValueList is a list of skew values, need to be set by user, e.g. (1,2,3) is a list of skew values
 */

public class SkewJoinOptimizeRule extends TransformationRule {

    private static final String RAND_COL = "rand_col";

    public SkewJoinOptimizeRule() {
        super(RuleType.TF_SKEW_JOIN_OPTIMIZE_RULE,
                Pattern.create(OperatorType.LOGICAL_JOIN, OperatorType.PATTERN_LEAF, OperatorType.PATTERN_LEAF));
    }

    @Override
    public List<Rule> successorRules() {
        // skew join generate new join and on predicate, need to push down join on expression to child project again
        return Lists.newArrayList(new PushDownJoinOnExpressionToChildProject());
    }

    /**
     * For a given equality predicate (e.g., a.x = b.x), resolves the left-side column
     * (the one belonging to leftOutputColumns).
     */
    private static Optional<ColumnRefOperator> getLeftSideColumn(BinaryPredicateOperator equalConj,
            ColumnRefSet leftOutputColumns) {
        if (!equalConj.getChild(0).isColumnRef() || !equalConj.getChild(1).isColumnRef()) {
            return Optional.empty();
        }
        final var leftCol = (ColumnRefOperator) equalConj.getChild(0);
        return Optional.of(leftOutputColumns.contains(leftCol.getId())
                ? leftCol : (ColumnRefOperator) equalConj.getChild(1));
    }

    /**
     * For a given equality predicate (e.g., a.x = b.x), resolves the left-side column and
     * computes its skew info.
     */
    private static Optional<DataSkew.SkewInfo> getSkewInfoForPredicate(BinaryPredicateOperator equalConj,
            ColumnRefSet leftOutputColumns, Statistics leftChildStats, DataSkew.Thresholds skewThresholds) {
        return getLeftSideColumn(equalConj, leftOutputColumns)
                .filter(col -> leftChildStats.getColumnStatistics().containsKey(col))
                .map(leftChildStats::getColumnStatistic)
                .map(colStats -> DataSkew.getColumnSkewInfo(leftChildStats, colStats, skewThresholds));
    }

    @Override
    public boolean check(OptExpression input, OptimizerContext context) {
        LogicalJoinOperator joinOperator = (LogicalJoinOperator) input.getOp();
        JoinOperator joinType = joinOperator.getJoinType();
        if (joinType != JoinOperator.INNER_JOIN && joinType != JoinOperator.LEFT_OUTER_JOIN) {
            // only support inner join and left join
            return false;
        }

        // respect the join hint
        if (((LogicalJoinOperator) input.getOp()).getJoinHint().equals(HintNode.HINT_JOIN_SKEW)) {
            return true;
        }

        if (!context.getSessionVariable().isEnableStatsToOptimizeSkewJoin()) {
            return false;
        }

        ColumnRefSet leftOutputColumns = input.inputAt(0).getOutputColumns();
        ColumnRefSet rightOutputColumns = input.inputAt(1).getOutputColumns();

        List<BinaryPredicateOperator> equalConjs = JoinHelper.
                getEqualsPredicate(leftOutputColumns, rightOutputColumns,
                        Utils.extractConjuncts(joinOperator.getOnPredicate()));
        if (equalConjs.isEmpty()) {
            return false;
        }
        Statistics leftChildStats = input.inputAt(0).getStatistics();
        if (leftChildStats == null) {
            return false;
        }
        final var mcvLimit = context.getSessionVariable().getSkewJoinOptimizeUseMCVCount();
        final var rowPercentageThreshold = context.getSessionVariable().getSkewJoinDataSkewThreshold();
        final var skewThresholds = new DataSkew.Thresholds(mcvLimit, rowPercentageThreshold);

        // If any predicate is not skewed, the composite hash key already distributes data well,
        // and we do not need to add salting.
        // Idea: the most frequent composite tuple (k_1, k_2, ..., k_n) is bounded by the most
        // frequent value of each individual key. If any key k_i is not skewed (no value exceeds
        // the threshold), then no composite tuple can exceed it either, so no partition is skewed.
        record PredicateSkewInfo(ColumnRefOperator column, ColumnRefOperator otherColumn, DataSkew.SkewInfo skewInfo) {
        }

        List<PredicateSkewInfo> skewedPredicates = new ArrayList<>();
        for (BinaryPredicateOperator equalConj : equalConjs) {
            var columnOpt = getLeftSideColumn(equalConj, leftOutputColumns);
            var skewInfoOpt = getSkewInfoForPredicate(equalConj, leftOutputColumns, leftChildStats, skewThresholds);
            if (columnOpt.isEmpty() || skewInfoOpt.isEmpty()) {
                continue;
            }
            if (!skewInfoOpt.get().isSkewed()) {
                return false;
            }
            if (isNullSafeEqual(equalConj)) {
                // A NULL key must match NULL on the other side of a null-safe join, but the salting gives NULL a
                // random salt on the skew side and 0 on the other side, so salting this key would lose NULL rows.
                continue;
            }
            final var leftCol = (ColumnRefOperator) equalConj.getChild(0);
            final var rightCol = (ColumnRefOperator) equalConj.getChild(1);
            final var otherColumn = columnOpt.get().equals(leftCol) ? rightCol : leftCol;
            skewedPredicates.add(new PredicateSkewInfo(columnOpt.get(), otherColumn, skewInfoOpt.get()));
        }

        for (final var skewPredicate : skewedPredicates) {
            final var skewJoinColumn = skewPredicate.column();
            final var skewInfo = skewPredicate.skewInfo();

            List<ScalarOperator> skewValues = Lists.newArrayList();
            if (skewInfo.hasNullSkew()) {
                // Add a special skew value for NULLs
                skewValues.add(ConstantOperator.createNull(skewJoinColumn.getType()));
            }
            // Add MCV-based skew values, if any
            skewInfo.maybeMcvs().stream()
                    .flatMap(Collection::stream)
                    .map(mcv -> ConstantOperator.createVarchar(mcv.first) //
                            .castTo(skewJoinColumn.getType())) //
                    .filter(Optional::isPresent) //
                    .map(Optional::get) //
                    .forEach(skewValues::add);
            if (skewValues.isEmpty()) {
                continue;
            }

            // Check how many rows on the other side would be affected by salting, as this can lead to a
            // cardinality blow up. We only check for MCVs since for NULLs this is not an issue as NULL does not join.
            final var skewInfoMcvs = skewInfo.getMcvs();
            if (skewInfo.hasMcvSkew()) {
                final var rightChildStats = input.inputAt(1).getStatistics();
                if (rightChildStats != null && rightChildStats.getColumnStatistics().containsKey(skewPredicate.otherColumn)) {
                    final var otherColumnStats = rightChildStats.getColumnStatistic(skewPredicate.otherColumn);
                    if (otherColumnStats != null && otherColumnStats.getHistogram() != null) {
                        final var maxOverlapRowCount = context.getSessionVariable().getSkewJoinMaxOtherSideOverlapRowCount();
                        final var overlapRows = DataSkew.getOverlappingMcvRowCount(otherColumnStats.getHistogram().getMCV(),
                                skewInfoMcvs.get());
                        if (overlapRows > maxOverlapRowCount) {
                            if (skewInfo.hasNullSkew()) {
                                skewValues = Lists.newArrayList(ConstantOperator.createNull(skewJoinColumn.getType()));
                            } else {
                                continue;
                            }
                        }
                    }
                }
            }

            if (context.getSessionVariable().isEnableSkewJoinBroadcastGuard() && hasSmallBroadcastBuildSide(input, context)) {
                return false;
            }
            joinOperator.setSkewColumn(skewJoinColumn);
            joinOperator.setSkewValues(skewValues);
            return true;
        }
        return false;
    }

    private static boolean hasSmallBroadcastBuildSide(OptExpression input, OptimizerContext context) {
        LogicalJoinOperator join = (LogicalJoinOperator) input.getOp();
        String hint = join.getJoinHint();
        if (HintNode.HINT_JOIN_SHUFFLE.equals(hint) || HintNode.HINT_JOIN_BUCKET.equals(hint) ||
                HintNode.HINT_JOIN_COLOCATE.equals(hint)) {
            return false;
        }
        SessionVariable sessionVariable = context.getSessionVariable();
        OptExpression build = input.inputAt(1);
        Statistics stats = build.getStatistics();
        if (sessionVariable.getBroadcastRowCountLimit() <= 0 || stats == null || stats.isTableRowCountMayInaccurate()) {
            return false;
        }
        double rows = stats.getOutputRowCount();
        double bytes = stats.getOutputSize(build.getOutputColumns());
        OptExpression probe = input.inputAt(0);
        if (probe.getStatistics().isTableRowCountMayInaccurate()) {
            return false;
        }
        double probeBytes = probe.getStatistics().getOutputSize(probe.getOutputColumns());
        var connectContext = context.getConnectContext();
        int nodeCount = Math.max(1, connectContext.getAliveBackendNumber() + connectContext.getAliveComputeNumber());
        double replicatedBytes = bytes * nodeCount;
        // Use the memory threshold as a total replicated-byte budget for this guard.
        // Require the probe to be substantially larger than the replicated build.
        // This is an eligibility heuristic; the optimizer can still choose shuffle.
        return bytes > 0 && rows <= sessionVariable.getBroadcastRowCountLimit() &&
                replicatedBytes <= sessionVariable.getBroadcastMemThreshold() &&
                probeBytes >= replicatedBytes * sessionVariable.getBroadcastRightTableScaleFactor();
    }

    @Override
    public List<OptExpression> transform(OptExpression input, OptimizerContext context) {
        LogicalJoinOperator oldJoinOperator = (LogicalJoinOperator) input.getOp();
        ColumnRefSet leftOutputColumns = input.inputAt(0).getOutputColumns();
        ColumnRefSet rightOutputColumns = input.inputAt(1).getOutputColumns();

        ScalarOperator skewColumn = oldJoinOperator.getSkewColumn();
        ScalarOperator otherSideSkewColumn = null;
        BinaryPredicateOperator skewConj = null;

        List<BinaryPredicateOperator> equalConjs = JoinHelper.
                getEqualsPredicate(leftOutputColumns, rightOutputColumns,
                        Utils.extractConjuncts(oldJoinOperator.getOnPredicate()));
        for (BinaryPredicateOperator equalConj : equalConjs) {
            ScalarOperator child0 = equalConj.getChild(0);
            ScalarOperator child1 = equalConj.getChild(1);
            // skew column may be left or right column of the equal predicate
            if (skewColumn.equals(child0)) {
                otherSideSkewColumn = child1;
                skewConj = equalConj;
                break;
            } else if (skewColumn.equals(child1)) {
                otherSideSkewColumn = child0;
                skewConj = equalConj;
                break;
            } else {
                // find the skew column in the left/right child project map
                for (int i = 0; i < 2; i++) {
                    if (input.inputAt(i).getOp() instanceof LogicalProjectOperator) {
                        Map<ColumnRefOperator, ScalarOperator> projectMap = ((LogicalProjectOperator) input.inputAt(i).
                                getOp()).getColumnRefMap();
                        ReplaceColumnRefRewriter rewriter = new ReplaceColumnRefRewriter(projectMap);
                        ScalarOperator rewriteChild0 = rewriter.rewrite(child0);
                        ScalarOperator rewriteChild1 = rewriter.rewrite(child1);
                        if (skewColumn.equals(rewriteChild0) ||
                                (rewriteChild0.isCast() && skewColumn.equals(rewriteChild0.getChild(0)))) {
                            skewColumn = child0;
                            otherSideSkewColumn = child1;
                            break;
                        } else if (skewColumn.equals(rewriteChild1) ||
                                (rewriteChild1.isCast() && skewColumn.equals(rewriteChild1.getChild(0)))) {
                            skewColumn = child1;
                            otherSideSkewColumn = child0;
                            break;
                        }
                    }
                }

                if (otherSideSkewColumn != null) {
                    skewConj = equalConj;
                    break;
                }
            }
        }
        if (skewConj != null && isNullSafeEqual(skewConj)) {
            // see check(): salting a null-safe key loses the rows whose key is NULL, so keep the join as it is
            return Lists.newArrayList();
        }
        // when use hint, we should check the skew column, and throw exception if not found
        if (otherSideSkewColumn == null && oldJoinOperator.getJoinHint().equals(HintNode.HINT_JOIN_SKEW)) {
            throw new StarRocksConnectorException("Can't find skew column");
        } else if (otherSideSkewColumn == null) {
            return Lists.newArrayList();
        }

        // 1. add salt for skew child and other child
        OptExpression newLeftChild;
        OptExpression newRightChild;
        boolean skewSideIsLeft = leftOutputColumns.containsAll(skewColumn.getUsedColumns());
        // addSaltForOtherChild replicates the non-skewed child once per salt value. For the
        // null-supplying side of an outer join that is harmless: a copy that matches nothing simply
        // drops out. For the PRESERVED side it is not -- each copy that matches nothing emits its own
        // null-padded row, so one input row comes back up to skew_join_rand_range + 1 times and the
        // count moves with rand() from run to run. Only a hint can ask for this orientation; the
        // stats-driven path always derives the skew column from the left child, which is the
        // preserved side, so it never lands here.
        if (!skewSideIsLeft && oldJoinOperator.getJoinType() == JoinOperator.LEFT_OUTER_JOIN) {
            return Lists.newArrayList();
        }
        if (skewSideIsLeft) {
            newLeftChild = addSaltForSkewChild(input.inputAt(0), skewColumn,
                    oldJoinOperator.getSkewValues(), context);
            newRightChild = addSaltForOtherChild(oldJoinOperator, input.inputAt(1), otherSideSkewColumn, context);
        } else {
            newRightChild = addSaltForSkewChild(input.inputAt(1), skewColumn,
                    oldJoinOperator.getSkewValues(), context);
            newLeftChild = addSaltForOtherChild(oldJoinOperator, input.inputAt(0), otherSideSkewColumn, context);
        }

        Map<ColumnRefOperator, ScalarOperator> leftProjectMap = ((LogicalProjectOperator) newLeftChild.getOp()).
                getColumnRefMap();
        ColumnRefOperator leftRandColumn = null;
        for (Map.Entry<ColumnRefOperator, ScalarOperator> entry : leftProjectMap.entrySet()) {
            if (entry.getKey().getName().equals(RAND_COL)) {
                leftRandColumn = entry.getKey();
                break;
            }
        }
        Map<ColumnRefOperator, ScalarOperator> rightProjectMap = ((LogicalProjectOperator) newRightChild.getOp()).
                getColumnRefMap();
        ColumnRefOperator rightRandColumn = null;
        for (Map.Entry<ColumnRefOperator, ScalarOperator> entry : rightProjectMap.entrySet()) {
            if (entry.getKey().getName().equals(RAND_COL)) {
                rightRandColumn = entry.getKey();
                break;
            }
        }

        ScalarOperator randColPredicate = BinaryPredicateOperator.eq(leftRandColumn, rightRandColumn);
        ScalarOperator oldJoinOnPredicate = oldJoinOperator.getOnPredicate();
        ScalarOperator andPredicateOperator = CompoundPredicateOperator.and(randColPredicate, oldJoinOnPredicate);

        ScalarOperatorRewriter scalarOperatorRewriter = new ScalarOperatorRewriter();
        andPredicateOperator = scalarOperatorRewriter.rewrite(andPredicateOperator,
                ScalarOperatorRewriter.DEFAULT_REWRITE_RULES);

        LogicalJoinOperator.Builder joinBuilder = LogicalJoinOperator.builder();
        LogicalJoinOperator newJoinOperator = joinBuilder.withOperator(oldJoinOperator)
                .setOnPredicate(andPredicateOperator)
                .setJoinHint(HintNode.HINT_JOIN_SKEW)
                .build();

        OptExpression joinExpression = OptExpression.create(newJoinOperator, newLeftChild, newRightChild);
        return Lists.newArrayList(joinExpression);
    }

    private static boolean isNullSafeEqual(BinaryPredicateOperator predicate) {
        return predicate.getBinaryType() == BinaryType.EQ_FOR_NULL;
    }

    private OptExpression addSaltForSkewChild(OptExpression input, ScalarOperator skewColumn,
                                              List<ScalarOperator> skewValues,
                                              OptimizerContext context) {
        ColumnRefSet columnRefSet = input.getOutputColumns();
        // case when skew is null then round(rand() * 100) when skew in (skew values) then round(rand() * 100) else 0 end
        Function randFn = ExprUtils.getBuiltinFunction(FunctionSet.RAND, new Type[] {},
                Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF);
        CallOperator randFnOperator = new CallOperator(FunctionSet.RAND, randFn.getReturnType(), Lists.newArrayList(),
                randFn);

        Function multiplyFn =
                ExprUtils.getBuiltinFunction(FunctionSet.MULTIPLY, new Type[] {randFn.getReturnType(), IntegerType.INT},
                        Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF);
        int randRange = context.getSessionVariable().getSkewJoinRandRange();
        CallOperator multiplyFnOperator = new CallOperator(FunctionSet.MULTIPLY, randFn.getReturnType(),
                Lists.newArrayList(randFnOperator, ConstantOperator.createDouble(randRange)), multiplyFn);

        Function roundFn = ExprUtils.getBuiltinFunction(FunctionSet.ROUND, new Type[] {multiplyFn.getReturnType()},
                Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF);
        CallOperator roundFnOperator = new CallOperator(FunctionSet.ROUND, roundFn.getReturnType(),
                Lists.newArrayList(multiplyFnOperator), roundFn);

        IsNullPredicateOperator isNullPredicateOperator = new IsNullPredicateOperator(skewColumn);

        List<ScalarOperator> inPredicateArgs = Lists.newArrayList();
        inPredicateArgs.add(skewColumn);
        // build a defensive copy and remove NULL from it
        List<ScalarOperator> nonNullSkewValues = Lists.newArrayList(skewValues);
        nonNullSkewValues.removeIf(ScalarOperator::isConstantNull);
        inPredicateArgs.addAll(nonNullSkewValues);
        InPredicateOperator inPredicateOperator = new InPredicateOperator(false, inPredicateArgs);

        List<ScalarOperator> when = Lists.newArrayList();
        when.add(isNullPredicateOperator);
        when.add(roundFnOperator);
        // only add IN branch when we indeed have non-null skew values
        if (!nonNullSkewValues.isEmpty()) {
            when.add(inPredicateOperator);
            when.add(roundFnOperator);
        }
        ScalarOperator caseWhenOperator = new CaseWhenOperator(roundFnOperator.getType(), null,
                ConstantOperator.createBigint(0), when);
        ScalarOperatorRewriter rewriter = new ScalarOperatorRewriter();
        caseWhenOperator = rewriter.rewrite(caseWhenOperator, ScalarOperatorRewriter.DEFAULT_TYPE_CAST_RULE);

        Map<ColumnRefOperator, ScalarOperator> projectMaps = columnRefSet.getStream()
                .map(columnRefId -> context.getColumnRefFactory().getColumnRef(columnRefId))
                .collect(Collectors.toMap(
                        java.util.function.Function.identity(), java.util.function.Function.identity()));
        projectMaps.put(context.getColumnRefFactory().create(RAND_COL, caseWhenOperator.getType(), true),
                caseWhenOperator);

        LogicalProjectOperator projectOperator = new LogicalProjectOperator(projectMaps);
        return OptExpression.create(projectOperator, input);
    }

    private OptExpression createSkewValueSaltTable(List<ScalarOperator> skewValues, OptimizerContext context) {
        ColumnRefFactory columnRefFactory = context.getColumnRefFactory();
        // create empty value node with project
        List<ColumnRefOperator> valuesOutputColumns = Lists.newArrayList();
        valuesOutputColumns.add(columnRefFactory.create("", NullType.NULL, true));
        List<List<ScalarOperator>> values = new ArrayList<>();
        List<ScalarOperator> valuesRow = Lists.newArrayList();
        valuesRow.add(ConstantOperator.createNull(NullType.NULL));
        values.add(valuesRow);

        LogicalValuesOperator valuesOperator = new LogicalValuesOperator(valuesOutputColumns, values);

        Map<ColumnRefOperator, ScalarOperator> valueProjectMap = Maps.newHashMap();
        // use skew value to generate array
        List<com.starrocks.type.Type> skewTypes =
                skewValues.stream().map(v -> v.getType()).collect(Collectors.toList());
        ArrayType arrayType = new ArrayType(TypeManager.getCommonType(
                skewTypes.toArray(new Type[0]), 0, skewTypes.size()));
        ArrayOperator arrayOperator = new ArrayOperator(arrayType, true, skewValues);

        valueProjectMap.put(
                columnRefFactory.create(arrayOperator, arrayOperator.getType(), true), arrayOperator);

        OptExpression skewValuesOpt = OptExpression.create(new LogicalProjectOperator(valueProjectMap),
                OptExpression.create(valuesOperator));

        // create table function node, unnest the skew value array
        TableFunction unnestFn = (TableFunction) ExprUtils.getBuiltinFunction("unnest", new Type[] {arrayType},
                Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF);
        List<ColumnRefOperator> unnestOutputColumns = Lists.newArrayList();
        ColumnRefOperator unnestColumnOperator = columnRefFactory.create("unnest",
                unnestFn.getTableFnReturnTypes().get(0), true);
        unnestOutputColumns.add(unnestColumnOperator);

        List<Pair<ColumnRefOperator, ScalarOperator>> unnestChildProjectMap = Lists.newArrayList();
        for (Map.Entry<ColumnRefOperator, ScalarOperator> entry : valueProjectMap.entrySet()) {
            unnestChildProjectMap.add(Pair.create(entry.getKey(), entry.getValue()));
        }
        LogicalTableFunctionOperator unnestOperator = new LogicalTableFunctionOperator(unnestOutputColumns,
                unnestFn, unnestChildProjectMap);
        OptExpression unnestOpt = OptExpression.create(unnestOperator, skewValuesOpt);

        Map<ColumnRefOperator, ScalarOperator> unnestProjectMap = unnestOperator.getOutputColRefs().stream().
                collect(Collectors.toMap(java.util.function.Function.identity(),
                        java.util.function.Function.identity()));
        int skewRandRange = context.getSessionVariable().getSkewJoinRandRange();

        // These two pairs are the argument list of `generate_series(start, stop)`, which takes its
        // arguments positionally. Collecting them out of a HashMap handed the BE (stop, start) instead:
        // `generate_series(skewRandRange, 0)` walks upwards from a start that is already past its stop and
        // emits nothing, so the salt table comes out empty. Every row on this side then keeps the default
        // salt of 0 while the other side still salts the skewed keys at random, no skewed key finds a
        // match, and its rows are dropped from the result without any error.
        ColumnRefOperator seriesStart = columnRefFactory.create("0", IntegerType.BIGINT, false);
        ColumnRefOperator seriesStop =
                columnRefFactory.create(String.valueOf(skewRandRange), IntegerType.BIGINT, false);
        List<Pair<ColumnRefOperator, ScalarOperator>> generateSeriesChildProjectPairs = Lists.newArrayList(
                Pair.create(seriesStart, (ScalarOperator) ConstantOperator.createBigint(0)),
                Pair.create(seriesStop, (ScalarOperator) ConstantOperator.createBigint(skewRandRange)));

        Map<ColumnRefOperator, ScalarOperator> generateSeriesChildProjectMap = Maps.newHashMap();
        for (Pair<ColumnRefOperator, ScalarOperator> pair : generateSeriesChildProjectPairs) {
            generateSeriesChildProjectMap.put(pair.first, pair.second);
        }
        unnestProjectMap.putAll(generateSeriesChildProjectMap);
        OptExpression unnestProjectOpt = OptExpression.create(new LogicalProjectOperator(unnestProjectMap),
                unnestOpt);

        // create table function, generate series using unnest output
        TableFunction generateSeriesFn = (TableFunction) ExprUtils.getBuiltinFunction("generate_series",
                new Type[] {IntegerType.BIGINT, IntegerType.BIGINT}, Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF);
        List<ColumnRefOperator> generateSeriesOutputColumns = Lists.newArrayList();
        generateSeriesOutputColumns.add(columnRefFactory.create("generate_serials", IntegerType.BIGINT, true));
        List<ColumnRefOperator> generateSeriesOuterColRefs = Lists.newArrayList();
        generateSeriesOuterColRefs.add(unnestColumnOperator);

        LogicalTableFunctionOperator generateSeriesOperator = new LogicalTableFunctionOperator(
                generateSeriesOutputColumns, generateSeriesFn, generateSeriesChildProjectPairs,
                generateSeriesOuterColRefs);
        OptExpression generateSeriesOpt = OptExpression.create(generateSeriesOperator, unnestProjectOpt);

        Map<ColumnRefOperator, ScalarOperator> generateSeriesProjectMap = generateSeriesOperator.getOutputColRefs().
                stream().collect(Collectors.toMap(
                        java.util.function.Function.identity(), java.util.function.Function.identity()));
        return OptExpression.create(new LogicalProjectOperator(generateSeriesProjectMap),
                generateSeriesOpt);
    }

    private OptExpression addSaltForOtherChild(LogicalJoinOperator oldJoinOperator, OptExpression input,
                                               ScalarOperator otherSideSkewColumn, OptimizerContext context) {
        List<ScalarOperator> skewValues = oldJoinOperator.getSkewValues();
        OptExpression skewValueSaltOpt = createSkewValueSaltTable(skewValues, context);
        Map<ColumnRefOperator, ScalarOperator> skewValueSaltProjects =
                ((LogicalProjectOperator) skewValueSaltOpt.getOp()).getColumnRefMap();
        ColumnRefOperator unnestColumn = null;
        ColumnRefOperator generateSeriesColumn = null;
        for (Map.Entry<ColumnRefOperator, ScalarOperator> entry : skewValueSaltProjects.entrySet()) {
            if (entry.getKey().getName().equals("unnest")) {
                unnestColumn = entry.getKey();
            } else if (entry.getKey().getName().equals("generate_serials")) {
                generateSeriesColumn = entry.getKey();
            }
        }

        // other table join with skew value salt table
        ScalarOperator onPredicate = BinaryPredicateOperator.eq(otherSideSkewColumn, unnestColumn);
        ScalarOperatorRewriter rewriter = new ScalarOperatorRewriter();
        onPredicate = rewriter.rewrite(onPredicate, ScalarOperatorRewriter.DEFAULT_REWRITE_RULES);

        LogicalJoinOperator.Builder joinBuilder = new LogicalJoinOperator.Builder();
        joinBuilder.setJoinType(JoinOperator.LEFT_OUTER_JOIN)
                .setOnPredicate(onPredicate)
                .setJoinHint(HintNode.HINT_JOIN_BROADCAST);
        LogicalJoinOperator joinOperator = joinBuilder.build();
        OptExpression joinOptExpression = OptExpression.create(joinOperator, input, skewValueSaltOpt);
        Map<ColumnRefOperator, ScalarOperator> joinProjectMap = input.getOutputColumns().getStream().
                map(columnRefId -> context.getColumnRefFactory().getColumnRef(columnRefId))
                .collect(Collectors.toMap(
                        java.util.function.Function.identity(), java.util.function.Function.identity()));

        Function ifFn = ExprUtils.getBuiltinFunction(FunctionSet.IF,
                new Type[] {BooleanType.BOOLEAN, generateSeriesColumn.getType(), IntegerType.BIGINT},
                Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF);

        List<ScalarOperator> args = Lists.newArrayList();
        args.add(new IsNullPredicateOperator(true, generateSeriesColumn));
        args.add(generateSeriesColumn);
        args.add(ConstantOperator.createBigint(0));

        joinProjectMap.put(context.getColumnRefFactory().create(RAND_COL, generateSeriesColumn.getType(),
                true), new CallOperator(FunctionSet.IF, generateSeriesColumn.getType(), args, ifFn));

        return OptExpression.create(new LogicalProjectOperator(joinProjectMap), joinOptExpression);
    }
}
