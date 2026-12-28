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

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.AggregateFunction;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Function;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.OlapTable;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.base.ColumnIdentifier;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.Projection;
import com.starrocks.sql.optimizer.operator.logical.LogicalAggregationOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalOlapScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalScanOperator;
import com.starrocks.sql.optimizer.operator.pattern.Pattern;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.OperatorFunctionChecker;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.ReplaceColumnRefRewriter;
import com.starrocks.sql.optimizer.rule.RuleType;
import com.starrocks.sql.optimizer.statistics.IMinMaxStatsMgr;
import com.starrocks.sql.optimizer.statistics.StatsVersion;
import com.starrocks.statistic.StatisticUtils;
import com.starrocks.type.Type;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.ZoneId;
import java.time.zone.ZoneOffsetTransition;
import java.time.zone.ZoneRules;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Rewrite MIN(f(col)) -> f(MIN(col)) and MAX(f(col)) -> f(MAX(col)) when f is monotonic and safe.
 * Correctness:
 * 1. Aggregation must be MIN or MAX.
 * 2. Function must be deterministic and monotonic.
 * 3. NULLs are handled consistently: both forms ignore NULL values.
 * 4. Domain must be valid: inputs must not produce overflow/invalid casts.
 *
 * Supported functions, listed in epochRendering():
 *  - to_datetime(BIGINT[, scale])
 *  - from_unixtime(BIGINT[, format[, time zone]])
 */
public class RewriteMinMaxByMonotonicFunctionRule extends TransformationRule {

    // DST zones switch twice a year, so this caps the walk at ~250 years of range.
    private static final int MAX_CHECKED_TRANSITIONS = 500;

    public RewriteMinMaxByMonotonicFunctionRule() {
        super(RuleType.TF_REWRITE_MINMAX_BY_MONOTONIC_FUNCTION,
                Pattern.create(OperatorType.LOGICAL_AGGR)
                        .addChildren(Pattern.create(OperatorType.LOGICAL_OLAP_SCAN)));
    }

    @Override
    public boolean check(OptExpression input, OptimizerContext context) {
        LogicalAggregationOperator agg = input.getOp().cast();
        LogicalScanOperator scanOperator = input.inputAt(0).getOp().cast();
        if (!context.getSessionVariable().isCboRewriteMonotonicMinMaxAggregation()) {
            return false;
        }
        // 1. No aggregation
        // 2. No projection
        // 3. HAVING
        if (agg.getAggregations().isEmpty() || agg.getPredicate() != null || scanOperator.getProjection() == null) {
            return false;
        }
        return agg.getAggregations().values().stream()
                .anyMatch(call -> rewritableFunction(call, scanOperator).isPresent());
    }

    @Override
    public List<OptExpression> transform(OptExpression input, OptimizerContext context) {
        LogicalAggregationOperator agg = (LogicalAggregationOperator) input.getOp();
        LogicalOlapScanOperator scan = input.inputAt(0).getOp().cast();
        ColumnRefFactory columnRefFactory = context.getColumnRefFactory();

        Map<ColumnRefOperator, ScalarOperator> oldPreProj = scan.getProjection().getColumnRefMap();
        Map<ColumnRefOperator, ScalarOperator> newPreProj = Maps.newHashMap(oldPreProj);
        Map<ColumnRefOperator, CallOperator> newAggs = Maps.newHashMap();
        // Collect rewritten outputs and their reapplied expressions first.
        Map<ColumnRefOperator, ScalarOperator> rewrittenPostProj = Maps.newHashMap();
        Map<ColumnRefOperator, ScalarOperator> postProj = Maps.newHashMap();
        // Pre-agg columns f(x) whose min/max got rewritten: the new aggregation may no longer read them.
        Set<ColumnRefOperator> rewrittenProjectedRefs = new HashSet<>();

        boolean rewroteAny = false;

        for (Map.Entry<ColumnRefOperator, CallOperator> entry : agg.getAggregations().entrySet()) {
            ColumnRefOperator outAggRef = entry.getKey();
            CallOperator outerAgg = entry.getValue();

            Optional<CallOperator> function = rewritableFunction(outerAgg, scan);
            if (function.isEmpty()) {
                newAggs.put(outAggRef, outerAgg);
                continue;
            }
            ColumnRefOperator projectedRef = (ColumnRefOperator) outerAgg.getArguments().get(0);
            CallOperator origCall = function.get();
            ColumnRefOperator innerColRef = (ColumnRefOperator) origCall.getChild(0);

            // Ensure inner column is projected pre-agg
            if (!newPreProj.containsKey(innerColRef)) {
                newPreProj.put(innerColRef, innerColRef);
            }

            // Build MIN/MAX over innerColRef
            String aggName = outerAgg.getFnName();
            Type innerType = innerColRef.getType();
            AggregateFunction aggFn = AggregateFunction.createBuiltin(aggName,
                    Lists.newArrayList(innerType), innerType, innerType, false, true, false);
            Function resolvedAggFn = GlobalStateMgr.getCurrentState().getFunction(aggFn, Function.CompareMode.IS_IDENTICAL);
            Preconditions.checkState(resolvedAggFn != null, "cannot find aggregate function %s(%s)", aggName, innerType);

            CallOperator newInnerAggCall = new CallOperator(aggName, innerType, List.of(innerColRef), resolvedAggFn);
            ColumnRefOperator newInnerAggRef = columnRefFactory.create(newInnerAggCall, newInnerAggCall.getType(), true);
            newAggs.put(newInnerAggRef, newInnerAggCall);

            // Post-agg: outAggRef := f(newInnerAggRef, <the other arguments of f>)
            List<ScalarOperator> reappliedArgs = new ArrayList<>(origCall.getArguments());
            reappliedArgs.set(0, newInnerAggRef);
            ScalarOperator reapplied =
                    new CallOperator(origCall.getFnName(), origCall.getType(), reappliedArgs, origCall.getFunction());
            rewrittenPostProj.put(outAggRef, reapplied);
            rewrittenProjectedRefs.add(projectedRef);
            rewroteAny = true;
        }

        if (!rewroteAny) {
            return Lists.newArrayList();
        }

        // Stop computing f(x) for every row when nothing reads it any more: the aggregation only reads its
        // grouping keys, partition columns and the arguments of its aggregate functions.
        ColumnRefSet aggInputs = new ColumnRefSet(agg.getGroupingKeys());
        if (agg.getPartitionByColumns() != null) {
            aggInputs.union(agg.getPartitionByColumns());
        }
        newAggs.values().forEach(call -> aggInputs.union(call.getUsedColumns()));
        rewrittenProjectedRefs.stream().filter(ref -> !aggInputs.contains(ref)).forEach(newPreProj::remove);

        // The rewritten outputs are no longer produced by the aggregation itself, only by its projection, and a
        // projection is evaluated over the output of the aggregation. So an existing projection keeps its outputs,
        // but every expression of it that reads a rewritten output must read f(new min/max) instead.
        if (agg.getProjection() != null) {
            ReplaceColumnRefRewriter rewriter = new ReplaceColumnRefRewriter(rewrittenPostProj);
            for (Map.Entry<ColumnRefOperator, ScalarOperator> e : agg.getProjection().getColumnRefMap().entrySet()) {
                postProj.put(e.getKey(), rewriter.rewrite(e.getValue()));
            }
        } else {
            // Without a projection the aggregation outputs its grouping keys and aggregations: keep exactly those.
            agg.getGroupingKeys().forEach(key -> postProj.put(key, key));
            agg.getAggregations().keySet().stream().filter(ref -> !rewrittenPostProj.containsKey(ref))
                    .forEach(ref -> postProj.put(ref, ref));
            postProj.putAll(rewrittenPostProj);
        }

        // Build the new expression
        LogicalOlapScanOperator newScan =
                new LogicalOlapScanOperator.Builder()
                        .withOperator(scan).setProjection(new Projection(newPreProj))
                        .build();
        LogicalAggregationOperator newAgg =
                new LogicalAggregationOperator.Builder()
                        .withOperator(agg)
                        .setAggregations(newAggs)
                        .setProjection(new Projection(postProj)).build();

        OptExpression newScanExpr =
                OptExpression.builder().with(input.inputAt(0)).setOp(newScan).build();
        OptExpression newAggOpt =
                OptExpression.builder().with(input).setOp(newAgg).setInputs(List.of(newScanExpr)).build();
        return Lists.newArrayList(newAggOpt);
    }

    private static boolean isMinOrMax(CallOperator call) {
        String name = call.getFnName();
        return Objects.equals(name, FunctionSet.MIN) || Objects.equals(name, FunctionSet.MAX);
    }

    /**
     * The monotonic f of MIN/MAX(f(col)) when that call can be answered by f(MIN/MAX(col)), or empty.
     */
    private static Optional<CallOperator> rewritableFunction(CallOperator aggCall, LogicalScanOperator scan) {
        if (!isMinOrMax(aggCall) || aggCall.getArguments().size() != 1 || !aggCall.getArguments().get(0).isColumnRef()) {
            return Optional.empty();
        }
        ScalarOperator projected = scan.getProjection().getColumnRefMap().get((ColumnRefOperator) aggCall.getChild(0));
        if (!(projected instanceof CallOperator function)) {
            return Optional.empty();
        }
        Optional<EpochRendering> rendering = epochRendering(function);
        if (rendering.isEmpty() || !isAllowedMonotonicFunction(function)) {
            return Optional.empty();
        }
        Column column = scan.getColRefToColumnMetaMap().get((ColumnRefOperator) function.getChild(0));
        if (column == null) {
            return Optional.empty();
        }
        OlapTable table = (OlapTable) scan.getTable();
        Optional<IMinMaxStatsMgr.ColumnMinMax> minMax = IMinMaxStatsMgr.internalInstance()
                .getStats(new ColumnIdentifier(table.getId(), column.getColumnId()),
                        new StatsVersion(-1, StatisticUtils.getTableLastUpdateTimestamp(table)));
        if (minMax.isEmpty() || !preservesOrderOverRange(rendering.get(), minMax.get())) {
            return Optional.empty();
        }
        return Optional.of(function);
    }

    private static boolean isAllowedMonotonicFunction(CallOperator call) {
        if (!OperatorFunctionChecker.onlyContainIncreasingFunctions(call).first) {
            return false;
        }
        // f(col, <constants>): the other arguments are re-applied after the aggregation, so they cannot read columns
        return !call.getChildren().isEmpty() && call.getChild(0).isColumnRef()
                && call.getChildren().stream().skip(1).allMatch(ScalarOperator::isConstantRef);
    }

    /**
     * The epoch unit f reads and the zone f renders in. Empty for any other function, or when f's other arguments
     * leave either unknown: a function is supported only once it has a case here.
     */
    private static Optional<EpochRendering> epochRendering(CallOperator function) {
        List<ScalarOperator> args = function.getArguments();
        ZoneId sessionZone = TimeUtils.getTimeZone().toZoneId();
        switch (function.getFnName().toLowerCase()) {
            case FunctionSet.TO_DATETIME: {
                if (args.size() == 1) {
                    return Optional.of(new EpochRendering(1, sessionZone));
                }
                if (!(args.get(1) instanceof ConstantOperator scale) || scale.isNull()) {
                    return Optional.empty();
                }
                return switch (scale.getInt()) {
                    case 0 -> Optional.of(new EpochRendering(1, sessionZone));
                    case 3 -> Optional.of(new EpochRendering(1_000, sessionZone));
                    case 6 -> Optional.of(new EpochRendering(1_000_000, sessionZone));
                    default -> Optional.empty();
                };
            }
            case FunctionSet.FROM_UNIXTIME: {
                if (args.size() < 3) {
                    return Optional.of(new EpochRendering(1, sessionZone));
                }
                if (!(args.get(2) instanceof ConstantOperator zoneName) || zoneName.isNull()) {
                    return Optional.empty();
                }
                try {
                    return Optional.of(new EpochRendering(1,
                            TimeUtils.getOrSystemTimeZone(zoneName.getVarchar()).toZoneId()));
                } catch (Exception e) {
                    return Optional.empty();
                }
            }
            default:
                return Optional.empty();
        }
    }

    /**
     * Whether every value in [min, max] renders to a valid local datetime and f never decreases over the range.
     */
    private static boolean preservesOrderOverRange(EpochRendering rendering, IMinMaxStatsMgr.ColumnMinMax minMax) {
        long minSeconds;
        long maxSeconds;
        try {
            minSeconds = Math.floorDiv(Long.parseLong(minMax.minValue()), rendering.unitsPerSecond());
            maxSeconds = Math.floorDiv(Long.parseLong(minMax.maxValue()), rendering.unitsPerSecond());
        } catch (NumberFormatException e) {
            return false;
        }
        if (minSeconds < 0 || maxSeconds > TimeUtils.MAX_UNIX_TIMESTAMP) {
            return false;
        }

        // Across a clock rollback a later epoch renders an EARLIER local datetime, and a filter may leave any
        // subset of the range to aggregate, so the whole range must stay clear of rollbacks.
        ZoneRules rules = rendering.zone().getRules();
        try {
            ZoneOffsetTransition transition = rules.nextTransition(Instant.ofEpochSecond(minSeconds));
            for (int checked = 0; transition != null && transition.toEpochSecond() <= maxSeconds; checked++) {
                if (transition.isOverlap() || checked >= MAX_CHECKED_TRANSITIONS) {
                    return false;
                }
                transition = rules.nextTransition(transition.getInstant());
            }
        } catch (DateTimeException | ArithmeticException e) {
            return false;
        }
        return true;
    }

    private record EpochRendering(long unitsPerSecond, ZoneId zone) {
    }
}
