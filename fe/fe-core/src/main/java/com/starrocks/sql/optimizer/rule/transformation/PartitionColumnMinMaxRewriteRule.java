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

import com.google.common.collect.BoundType;
import com.google.common.collect.Lists;
import com.google.common.collect.Range;
import com.starrocks.catalog.AggregateFunction;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.ExpressionRangePartitionInfo;
import com.starrocks.catalog.ExpressionRangePartitionInfoV2;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.ListPartitionInfo;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PartitionInfo;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.PartitionType;
import com.starrocks.catalog.RangePartitionInfo;
import com.starrocks.catalog.Table;
import com.starrocks.common.Pair;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.expression.DateLiteral;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.base.Ordering;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.logical.LogicalAggregationOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalOlapScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalTopNOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalValuesOperator;
import com.starrocks.sql.optimizer.operator.pattern.Pattern;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rule.RuleType;
import com.starrocks.sql.optimizer.transformer.SqlToScalarOperatorTranslator;
import com.starrocks.type.PrimitiveType;
import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.lang3.NotImplementedException;

import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.stream.Collectors;

/**
 * Optimization rule for MIN/MAX PARTITION_COLUMN:
 * 1. Partition Prune: only choose the largest partition for MAX(col)
 * 2. Partition Values: evaluate the MAX(col) in optimizer for LIST-PARTITION
 * 3. TopN: transform the MAX(col) into TopN query
 */
public class PartitionColumnMinMaxRewriteRule extends TransformationRule {

    public PartitionColumnMinMaxRewriteRule() {
        super(RuleType.TF_PARTITION_COLUMN_MINMAX, Pattern.create(OperatorType.LOGICAL_AGGR)
                .addChildren(Pattern.create(OperatorType.LOGICAL_PROJECT, OperatorType.LOGICAL_OLAP_SCAN)));
    }

    @Override
    public boolean check(OptExpression input, OptimizerContext context) {
        LogicalAggregationOperator aggregationOperator = input.getOp().cast();
        LogicalOlapScanOperator scanOperator = input.getInputs().get(0).getInputs().get(0).getOp().cast();
        Table table = scanOperator.getTable();
        return context.getSessionVariable().isEnableRewritePartitionColumnMinMax()
                && checkTableType(table)
                && checkSpecifiedLocation(scanOperator)
                && checkMinMaxAggregation(aggregationOperator, scanOperator, context);
    }

    private boolean checkTableType(Table table) {
        return table.isNativeTableOrMaterializedView()
                && ((OlapTable) table).isPartitionedTable()
                && ((OlapTable) table).getPartitionInfo().getPartitionColumnsSize() <= 1;
    }

    private boolean checkSpecifiedLocation(LogicalOlapScanOperator scanOperator) {
        return (scanOperator.getPartitionNames() == null ||
                CollectionUtils.isEmpty(scanOperator.getPartitionNames().getPartitionNames()))
                && CollectionUtils.isEmpty(scanOperator.getHintsTabletIds())
                && CollectionUtils.isEmpty(scanOperator.getHintsReplicaIds());
    }

    /**
     * Check simple aggregation functions like MIN/MAX
     * 1. No GROUP-BY
     * 2. No HAVING
     * 3. Only MAX or MAX
     * 4. MIN/MAX only refers partition-column
     */
    private boolean checkMinMaxAggregation(LogicalAggregationOperator aggregationOperator,
                                           LogicalScanOperator scanOperator,
                                           OptimizerContext context) {
        boolean simpleAgg = aggregationOperator.getAggregations().entrySet().stream().allMatch(
                entry -> {
                    CallOperator aggregator = entry.getValue();
                    AggregateFunction aggregateFunction = (AggregateFunction) aggregator.getFunction();
                    String functionName = aggregateFunction.functionName();
                    ColumnRefSet usedColumns = aggregator.getUsedColumns();
                    if (functionName.equals(FunctionSet.MAX) || functionName.equals(FunctionSet.MIN)) {
                        if (usedColumns.size() != 1) {
                            return false;
                        }
                        ColumnRefOperator usedColumn =
                                context.getColumnRefFactory().getColumnRef(usedColumns.getFirstId());
                        Column column = scanOperator.getColRefToColumnMetaMap().get(usedColumn);
                        if (column == null) {
                            // not a colum on table
                            return false;
                        }
                        OlapTable olapTable = (OlapTable) scanOperator.getTable();
                        if (!olapTable.getPartitionColumns().contains(column)) {
                            return false;
                        }
                        return true;
                    } else {
                        return false;
                    }
                }
        );
        if (!simpleAgg) {
            return false;
        }
        List<ColumnRefOperator> groupingKeys = aggregationOperator.getGroupingKeys();
        if (groupingKeys != null && !groupingKeys.isEmpty()) {
            return false;
        }
        if (aggregationOperator.getPredicate() != null) {
            return false;
        }
        if (scanOperator.getLimit() != -1) {
            return false;
        }
        return true;
    }

    @Override
    public List<OptExpression> transform(OptExpression input, OptimizerContext context) {
        LogicalAggregationOperator aggregationOperator = input.getOp().cast();
        LogicalOlapScanOperator scanOperator = input.getInputs().get(0).getInputs().get(0).getOp().cast();
        OlapTable table = (OlapTable) scanOperator.getTable();
        Pair<Boolean, Boolean> minMax = checkMinMax(aggregationOperator);

        try {
            OptExpression result = null;
            // Each form declines (null) when it cannot prove its answer, and the next, cheaper-to-prove
            // form is tried instead.
            if (checkRewritePartitionValues(aggregationOperator, scanOperator, table)) {
                result = optimizeWithListPartitionValues(aggregationOperator, table);
            } else if (checkRewriteDayRangePartition(aggregationOperator, scanOperator, table)) {
                result = optimizeWithPartitionValues(aggregationOperator, table,
                        Pair.create(this::getRangePartitionValue, this::getRangePartitionValue));
            }
            if (result == null && checkPartitionPrune(aggregationOperator, scanOperator, table)) {
                result = optimizeWithPartitionPrune(input, aggregationOperator, scanOperator, table, minMax);
            }
            if (result == null && checkRewriteTopN(aggregationOperator, scanOperator, table, minMax)) {
                result = optimizeWithTopN(input, aggregationOperator, scanOperator, table, minMax);
            }
            if (result != null) {
                return Lists.newArrayList(result);
            }
        } catch (NotImplementedException ignore) {
            // Some not-supported partition tables
        }
        return Lists.newArrayList();
    }

    private Pair<Boolean, Boolean> checkMinMax(LogicalAggregationOperator operator) {
        boolean hasMin = false;
        boolean hasMax = false;
        for (var function : operator.getAggregations().values()) {
            String name = function.getFunction().functionName();
            if (name.equalsIgnoreCase(FunctionSet.MIN)) {
                hasMin = true;
            }
            if (name.equalsIgnoreCase(FunctionSet.MAX)) {
                hasMax = true;
            }
        }
        return Pair.create(hasMin, hasMax);
    }

    /**
     * Apply this optimization if:
     * 1. query on DUPLICATE_KEY table
     * 2. no limit
     * 3. no deletion happens
     * 4. no filter
     */
    private boolean checkPartitionPrune(LogicalAggregationOperator aggregationOperator,
                                        LogicalScanOperator scanOperator,
                                        OlapTable table) {
        if (table.getKeysType() != KeysType.DUP_KEYS) {
            return false;
        }
        if (table.hasDelete()) {
            return false;
        }
        if (scanOperator.getLimit() != -1) {
            return false;
        }
        if (scanOperator.getPredicate() != null) {
            return false;
        }
        return true;
    }

    /**
     * For DUPLICATE table:
     * 1. choose MAX partition for max(ds) function
     * 2. choose MIN partition for min(ds) function
     */
    private OptExpression optimizeWithPartitionPrune(OptExpression optExpression,
                                                     LogicalAggregationOperator aggregationOperator,
                                                     LogicalOlapScanOperator scanOperator,
                                                     OlapTable table,
                                                     Pair<Boolean, Boolean> hasMinMax) {
        List<Partition> nonEmpty = table.getNonEmptyPartitions();
        Set<Long> nonEmptyPartitionIds = nonEmpty.stream().map(Partition::getId).collect(Collectors.toSet());
        PartitionInfo partitionInfo = table.getPartitionInfo();
        Set<Long> nullPartitions = partitionInfo.getNullValuePartitions();

        Set<Long> prunedSet = new LinkedHashSet<>();
        if (partitionInfo.isListPartition()) {
            ListPartitionInfo listInfo = (ListPartitionInfo) partitionInfo;
            if ((hasMinMax.first && !selectListPartitions(listInfo, nonEmptyPartitionIds, true, prunedSet))
                    || (hasMinMax.second && !selectListPartitions(listInfo, nonEmptyPartitionIds, false, prunedSet))) {
                return null;
            }
        } else if (hasMinMax.first) {
            List<Long> sorted = partitionInfo.getSortedPartitions(true);
            sorted.retainAll(nonEmptyPartitionIds);
            if (CollectionUtils.isEmpty(sorted)) {
                return null;
            }
            for (long partitionId : sorted) {
                prunedSet.add(partitionId);
                // at least reserve one non-null partition, null-partition might be useless
                if (!nullPartitions.contains(partitionId)) {
                    break;
                }
            }
        }

        if (!partitionInfo.isListPartition() && hasMinMax.second) {
            List<Long> sorted = partitionInfo.getSortedPartitions(false);
            sorted.retainAll(nonEmptyPartitionIds);
            if (CollectionUtils.isEmpty(sorted)) {
                return null;
            }
            for (long partitionId : sorted) {
                prunedSet.add(partitionId);
                // at least reserve one non-null partition, null-partition might be useless
                if (!nullPartitions.contains(partitionId)) {
                    break;
                }
            }
        }

        List<Long> pruned = new ArrayList<>(prunedSet);
        LogicalOlapScanOperator scan = new LogicalOlapScanOperator.Builder()
                .withOperator(scanOperator)
                .setSelectedPartitionId(pruned)
                .build();

        return OptExpression.create(aggregationOperator, OptExpression.create(scan));
    }

    /**
     * Apply this optimization if:
     * 1. LIST-PARTITIONED table
     * 2. DUPLICATED TABLE, no delete and no filter
     */
    private boolean checkRewritePartitionValues(LogicalAggregationOperator aggregationOperator,
                                                LogicalScanOperator scanOperator,
                                                OlapTable olapTable) {
        if (!checkPartitionPrune(aggregationOperator, scanOperator, olapTable)) {
            return false;
        }
        if (!olapTable.getPartitionInfo().isListPartition()) {
            return false;
        }
        ListPartitionInfo partitionInfo = (ListPartitionInfo) olapTable.getPartitionInfo();
        if (partitionInfo.getPartitionColumnsSize() > 1) {
            return false;
        }
        return true;
    }

    /**
     * For List Partition, we can evaluate the MAX(pt) based on the partition values
     */
    private OptExpression optimizeWithPartitionValues(LogicalAggregationOperator aggregationOperator,
                                                      OlapTable table,
                                                      Pair<BiFunction<Long, PartitionInfo, ScalarOperator>,
                                                              BiFunction<Long, PartitionInfo, ScalarOperator>>
                                                              minMaxFunction) {
        PartitionInfo partitionInfo = table.getPartitionInfo();
<<<<<<< HEAD
        List<Partition> nonEmpty = table.getNonEmptyPartitions();
        Set<Long> nonEmptyPartitionIds = nonEmpty.stream().map(Partition::getId).collect(Collectors.toSet());
=======
        Set<Long> candidates = table.getNonEmptyPartitions().stream().map(Partition::getId).collect(Collectors.toSet());
        // Rows with NULL are in the partition of the smallest value. An integer column is checked to be not nullable.
        Set<Long> nullPartitions = integerRange ? Set.of() : partitionInfo.getNullValuePartitions();
>>>>>>> 41eb9f5 ([BugFix] Do not take the bound of the NULL partition as MIN of a date partition column (#89158))

        List<ScalarOperator> valueRow = Lists.newArrayList();
        List<ColumnRefOperator> columns = Lists.newArrayList();
        for (var entry : aggregationOperator.getAggregations().entrySet()) {
            if (isMin(entry.getValue())) {
                List<Long> sorted = partitionInfo.getSortedPartitions(true);
                sorted.retainAll(nonEmptyPartitionIds);
                if (CollectionUtils.isEmpty(sorted)) {
                    return null;
                }
                valueRow.add(minMaxFunction.first.apply(sorted.get(0), partitionInfo));
                columns.add(entry.getKey());
            } else if (isMax(entry.getValue())) {
                List<Long> sorted = partitionInfo.getSortedPartitions(false);
                sorted.retainAll(nonEmptyPartitionIds);
                if (CollectionUtils.isEmpty(sorted)) {
                    return null;
                }
                valueRow.add(minMaxFunction.second.apply(sorted.get(0), partitionInfo));
                columns.add(entry.getKey());
            }
<<<<<<< HEAD
=======
            long extreme = sorted.get(0);
            if (nullPartitions.contains(extreme)) {
                return null;
            }
            if (integerRange && !hasProvenRow(table, table.getPartition(extreme))) {
                return null;
            }
            valueRow.add(getRangePartitionValue(extreme, partitionInfo));
            columns.add(entry.getKey());
>>>>>>> 41eb9f5 ([BugFix] Do not take the bound of the NULL partition as MIN of a date partition column (#89158))
        }
        LogicalValuesOperator values = new LogicalValuesOperator.Builder()
                .setRows(List.of(valueRow))
                .setColumnRefSet(columns)
                .build();
        return OptExpression.create(values);
    }

    /**
     * For LIST partitions, MIN/MAX(pt) is a partition's value only when that partition holds exactly one value. A
     * partition's definition says which values its rows may take, not which ones they do: with
     * {@code p VALUES IN ('5', '6')} holding only 5, MAX is 5, not 6. Returns null when the extreme partition is
     * not single-valued, so the caller falls back to scanning.
     */
    private OptExpression optimizeWithListPartitionValues(LogicalAggregationOperator aggregationOperator,
                                                          OlapTable table) {
        ListPartitionInfo partitionInfo = (ListPartitionInfo) table.getPartitionInfo();
        Set<Long> nonEmptyPartitionIds =
                table.getNonEmptyPartitions().stream().map(Partition::getId).collect(Collectors.toSet());

        List<ScalarOperator> valueRow = Lists.newArrayList();
        List<ColumnRefOperator> columns = Lists.newArrayList();
        for (var entry : aggregationOperator.getAggregations().entrySet()) {
            boolean min = isMin(entry.getValue());
            if (!min && !isMax(entry.getValue())) {
                continue;
            }
            Long extreme = null;
            LiteralExpr extremeValue = null;
            for (long partitionId : nonEmptyPartitionIds) {
                List<LiteralExpr> values = nonNullListValues(partitionInfo, partitionId);
                if (values == null) {
                    return null;
                }
                // A partition of NULL only never decides MIN or MAX.
                if (values.isEmpty()) {
                    continue;
                }
                LiteralExpr value = min ? Collections.min(values) : Collections.max(values);
                int order = extremeValue == null ? 0 : value.compareTo(extremeValue);
                if (extremeValue == null || (min ? order < 0 : order > 0)) {
                    extreme = partitionId;
                    extremeValue = value;
                }
            }
            // The partition must hold that one value and nothing else, NULL included: rows of only NULL in a
            // partition IN (NULL, '7') leave the answer to some other partition.
            if (extreme == null || partitionInfo.getLiteralExprValues().get(extreme).size() != 1) {
                return null;
            }
            valueRow.add(SqlToScalarOperatorTranslator.translate(extremeValue));
            columns.add(entry.getKey());
        }
        LogicalValuesOperator values = new LogicalValuesOperator.Builder()
                .setRows(List.of(valueRow))
                .setColumnRefSet(columns)
                .build();
        return OptExpression.create(values);
    }

    /**
     * The LIST partitions MIN (asc) or MAX (desc) of the partition column can come from, added to {@code selected}.
     *
     * <p>The partition with the most extreme value is not enough on its own: its rows may hold only its least
     * extreme value, and another partition's values can lie between, as with p1 IN ('1', '10') holding 1 and
     * p2 IN ('5', '6') holding 5. For MAX, a partition without NULL in its definition guarantees a row at or above
     * its smallest value, so every partition whose largest value is below the best such guarantee can be skipped.
     * MIN is the mirror image. Returns false when the values cannot be read, and nothing should be pruned.
     */
    private boolean selectListPartitions(ListPartitionInfo partitionInfo, Set<Long> nonEmptyPartitionIds,
                                         boolean min, Set<Long> selected) {
        List<Pair<Long, List<LiteralExpr>>> candidates = new ArrayList<>();
        for (long partitionId : nonEmptyPartitionIds) {
            List<LiteralExpr> values = nonNullListValues(partitionInfo, partitionId);
            if (values == null) {
                return false;
            }
            if (!values.isEmpty()) {
                candidates.add(Pair.create(partitionId, values));
            }
        }
        if (candidates.isEmpty()) {
            return false;
        }
        // Most extreme first: by smallest value for MIN, by largest value for MAX.
        candidates.sort((x, y) -> min
                ? Collections.min(x.second).compareTo(Collections.min(y.second))
                : Collections.max(y.second).compareTo(Collections.max(x.second)));

        LiteralExpr bound = null;
        for (Pair<Long, List<LiteralExpr>> candidate : candidates) {
            LiteralExpr reach = min ? Collections.min(candidate.second) : Collections.max(candidate.second);
            if (bound != null && (min ? reach.compareTo(bound) > 0 : reach.compareTo(bound) < 0)) {
                break;
            }
            selected.add(candidate.first);
            boolean mayHoldOnlyNull = partitionInfo.getLiteralExprValues().get(candidate.first).size()
                    != candidate.second.size();
            if (!mayHoldOnlyNull) {
                LiteralExpr guaranteed = min ? Collections.max(candidate.second) : Collections.min(candidate.second);
                if (bound == null || (min ? guaranteed.compareTo(bound) < 0 : guaranteed.compareTo(bound) > 0)) {
                    bound = guaranteed;
                }
            }
        }
        return true;
    }

    /** A single-column LIST partition's non-NULL values, or null when they are not available as literals. */
    private static List<LiteralExpr> nonNullListValues(ListPartitionInfo partitionInfo, long partitionId) {
        List<LiteralExpr> values = partitionInfo.getLiteralExprValues().get(partitionId);
        if (values == null) {
            return null;
        }
        return values.stream().filter(v -> !v.isConstantNull()).collect(Collectors.toList());
    }

    public ScalarOperator getRangePartitionValue(long partitionId, PartitionInfo partitionInfo) {
        LiteralExpr partitionValue =
                ((RangePartitionInfo) partitionInfo).getRange(partitionId).lowerEndpoint().getKeys().get(0);
        return SqlToScalarOperatorTranslator.translate(partitionValue);
    }

    private boolean isRangePartitionValues(LogicalAggregationOperator aggregationOperator,
                                           LogicalScanOperator scanOperator,
                                           OlapTable olapTable) {
        if (!checkPartitionPrune(aggregationOperator, scanOperator, olapTable)) {
            return false;
        }
        if (!olapTable.getPartitionInfo().isRangePartition()) {
            return false;
        }
        RangePartitionInfo partitionInfo = (RangePartitionInfo) olapTable.getPartitionInfo();
        if (partitionInfo.getPartitionColumnsSize() > 1) {
            return false;
        }
        return partitionInfo.isPartitionedBy(olapTable, PrimitiveType.DATE);
    }

    /**
     * Apply this optimization if:
     * 1. DUPLICATED TABLE, no delete and no filter
     * 2. RANGE-EXPRESSION-PARTITIONED table and Partition by date_trunc('day', column) and column is date type
     * 3. Or RANGE-PARTITIONED table and Partition by date column and the min/max partition range size is 86400s
     */
    public boolean checkRewriteDayRangePartition(LogicalAggregationOperator aggregationOperator,
                                                 LogicalScanOperator scanOperator,
                                                 OlapTable olapTable) {
        if (!isRangePartitionValues(aggregationOperator, scanOperator, olapTable)) {
            return false;
        }
        RangePartitionInfo partitionInfo = (RangePartitionInfo) olapTable.getPartitionInfo();
        if (partitionInfo.getType() != PartitionType.EXPR_RANGE &&
                partitionInfo.getType() != PartitionType.EXPR_RANGE_V2) {
            // check if day range partition
            return partitionInfo.getIdToRange(false).values().stream().allMatch(this::isDayRange);
        }

        List<Expr> partitionExprs;
        if (partitionInfo instanceof ExpressionRangePartitionInfoV2) {
            ExpressionRangePartitionInfoV2 rangePartitionInfoV2 = (ExpressionRangePartitionInfoV2) partitionInfo;
            partitionExprs = rangePartitionInfoV2.getPartitionExprs(olapTable.getIdToColumn());
        } else {
            ExpressionRangePartitionInfo rangePartitionInfo = (ExpressionRangePartitionInfo) partitionInfo;
            partitionExprs = rangePartitionInfo.getPartitionExprs(olapTable.getIdToColumn());
        }

        if (partitionExprs.size() != 1) {
            return false;
        }

        Expr partitionExpr = partitionExprs.get(0);

        // should be date_trunc('day', column)
        if (partitionExpr instanceof FunctionCallExpr) {
            FunctionCallExpr funcCall = (FunctionCallExpr) partitionExpr;
            if (FunctionSet.DATE_TRUNC.equalsIgnoreCase(funcCall.getFunctionName())) {
                List<Expr> args = funcCall.getChildren();
                if (args.size() == 2) {
                    Expr timeUnit = args.get(0);
                    Expr partitionColumn = args.get(1);

                    if (timeUnit instanceof StringLiteral) {
                        if ("day".equalsIgnoreCase(((StringLiteral) timeUnit).getValue())) {
                            if (!(partitionColumn instanceof SlotRef
                                    && partitionColumn.getType().getPrimitiveType() == PrimitiveType.DATE)) {
                                return false;
                            }
                            return partitionInfo.getIdToRange(false).values().stream()
                                    .allMatch(this::isDayRange);
                        }
                    }
                }
            }
        }

        return false;
    }

    private boolean isDayRange(Range<PartitionKey> range) {
        if (range.lowerBoundType() != BoundType.CLOSED
                || range.upperBoundType() != BoundType.OPEN) {
            return false;
        }

        PartitionKey lowerEndpoint = range.lowerEndpoint();
        PartitionKey upperEndpoint = range.upperEndpoint();

        if (lowerEndpoint.getKeys().size() != 1 || upperEndpoint.getKeys().size() != 1) {
            return false;
        }
        LiteralExpr lowerBound = lowerEndpoint.getKeys().get(0);
        LiteralExpr upperBound = upperEndpoint.getKeys().get(0);
        if (!(lowerBound instanceof DateLiteral lowerDate) || !(upperBound instanceof DateLiteral upperDate)) {
            return false;
        }
        // ignore shadow partition
        if (PartitionKey.isShadowDateLiteral(lowerDate)) {
            return true;
        }
        return upperDate.toLocalDateTime().toEpochSecond(ZoneOffset.UTC) ==
                lowerDate.toLocalDateTime().toEpochSecond(ZoneOffset.UTC) + 86400;
    }

    private static boolean isMax(CallOperator call) {
        return call.getFunction().functionName().equalsIgnoreCase(FunctionSet.MAX);
    }

    private static boolean isMin(CallOperator call) {
        return call.getFunction().functionName().equalsIgnoreCase(FunctionSet.MIN);
    }

    /**
     * Apply this optimization if:
     * 1. Any table type
     * 2. Either MIN or MAX
     * 3. The column has ZONEMAP index, which is translated into PRIMITIVE TYPE
     */
    private boolean checkRewriteTopN(LogicalAggregationOperator aggregationOperator,
                                     LogicalScanOperator scanOperator,
                                     OlapTable olapTable,
                                     Pair<Boolean, Boolean> minMax) {
        if (minMax.first && minMax.second) {
            return false;
        }
        boolean lackZoneMap = aggregationOperator.getAggregations().values().stream().anyMatch(x ->
                x.getType().isComplexType() || x.getType().isJsonType()
        );
        if (lackZoneMap) {
            return false;
        }
        return true;
    }

    /**
     * For PRIMARY-KEY Table and RANGE PARTITION, we cannot apply the PartitionPrune && PartitionValues, so transform
     * it into a TopN query
     */
    private OptExpression optimizeWithTopN(OptExpression optExpression,
                                           LogicalAggregationOperator aggregation,
                                           LogicalScanOperator scanOperator,
                                           OlapTable table,
                                           Pair<Boolean, Boolean> hasMinMax) {
        final long limit = 1;
        final long offset = 0;

        List<Map.Entry<ColumnRefOperator, CallOperator>> entries =
                Lists.newArrayList(aggregation.getAggregations().entrySet());
        CallOperator agg = entries.get(0).getValue();
        ColumnRefOperator columnRefOperator = agg.getColumnRefs().get(0);

        boolean asc = hasMinMax.first;
        List<Ordering> ordering = Lists.newArrayList(new Ordering(columnRefOperator, asc, false));
        LogicalTopNOperator topn = new LogicalTopNOperator(ordering, limit, offset);

        return OptExpression.create(aggregation,
                OptExpression.create(topn, optExpression.getInputs().get(0).getInputs()));
    }
}
