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


package com.starrocks.sql.optimizer.rewrite;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Range;
import com.google.common.collect.Sets;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.ExpressionRangePartitionInfo;
import com.starrocks.catalog.ExpressionRangePartitionInfoV2;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.ListPartitionInfo;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PartitionInfo;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.PartitionNames;
import com.starrocks.catalog.PartitionType;
import com.starrocks.catalog.RangePartitionInfo;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.planner.PartitionPruner;
import com.starrocks.planner.RangePartitionPruner;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.common.ErrorType;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.logical.LogicalOlapScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rule.transformation.ListPartitionPruner;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentNavigableMap;
import java.util.stream.Collectors;

import static com.starrocks.sql.optimizer.rule.transformation.ListPartitionPruner.collectOlapTablePartitionValuesMap;

public class OptOlapPartitionPruner {
    private static final Logger LOG = LogManager.getLogger(OptOlapPartitionPruner.class);

    /**
     * Computes the selected logical partition ids from the scan's partition-column predicates.
     * Typed against the base LogicalScanOperator because it reads only generic scan state (table,
     * predicate, column-ref map, column filters), nothing OLAP-scan specific. {@code partitionNames}
     * carries an explicit PARTITION hint, or null when the scan supplies none. Returns the surviving
     * logical partition ids (never null).
     */
    public static List<Long> computeSelectedPartitionIds(LogicalScanOperator scan, PartitionNames partitionNames) {
        return computeSelectedPartitionIds(scan, partitionNames, Lists.newArrayList());
    }

    // fullyAppliedConjuncts: receives the partition expression conjuncts the pruning applied exactly, see
    // LogicalOlapScanOperator#getFullyAppliedPartitionConjuncts
    private static List<Long> computeSelectedPartitionIds(LogicalScanOperator scan, PartitionNames partitionNames,
                                                          List<ScalarOperator> fullyAppliedConjuncts) {
        OlapTable table = (OlapTable) scan.getTable();
        PartitionInfo partitionInfo = table.getPartitionInfo();

        List<Long> selectedPartitionIds = null;
        if (partitionInfo.isRangePartition()) {
            selectedPartitionIds = rangePartitionPrune(table, (RangePartitionInfo) partitionInfo, scan, partitionNames);
        } else if (partitionInfo.getType() == PartitionType.LIST) {
            selectedPartitionIds = listPartitionPrune(table, (ListPartitionInfo) partitionInfo, scan, partitionNames,
                    fullyAppliedConjuncts);
        }

        if (selectedPartitionIds == null) {
            selectedPartitionIds =
                    table.getVisiblePartitions().stream().filter(Partition::hasData).map(Partition::getId).collect(
                            Collectors.toList());
            // some test cases need to perceive partitions pruned, so we can not filter empty partitions.
        } else {
            selectedPartitionIds = selectedPartitionIds.stream()
                    .filter(id -> table.getPartition(id).hasData()).collect(Collectors.toList());
        }

        // Do further partition prune if needed
        if (isNeedFurtherPrune(table, selectedPartitionIds, scan.getPredicate(), partitionInfo)) {
            selectedPartitionIds = doFurtherPartitionPrune(table, scan.getPredicate(),
                    scan.getColumnMetaToColRefMap(), selectedPartitionIds);
        }
        return selectedPartitionIds;
    }

    public static LogicalOlapScanOperator prunePartitions(LogicalOlapScanOperator logicalOlapScanOperator) {
        List<ScalarOperator> fullyAppliedConjuncts = Lists.newArrayList();
        List<Long> selectedPartitionIds = computeSelectedPartitionIds(logicalOlapScanOperator,
                logicalOlapScanOperator.getPartitionNames(), fullyAppliedConjuncts);

        try {
            checkScanPartitionLimit(selectedPartitionIds.size());
        } catch (StarRocksPlannerException e) {
            LOG.warn("{} queryId: {}", e.getMessage(), DebugUtil.printId(ConnectContext.get().getQueryId()));
            throw new StarRocksPlannerException(e.getMessage(), ErrorType.USER_ERROR);
        }

        final PartitionPredicateEliminator.Decision decision =
                PartitionPredicateEliminator.decide(logicalOlapScanOperator, selectedPartitionIds);

        final LogicalOlapScanOperator.Builder builder = new LogicalOlapScanOperator.Builder();
        builder.withOperator(logicalOlapScanOperator)
                .setSelectedPartitionId(selectedPartitionIds)
                .setFullyAppliedPartitionConjuncts(fullyAppliedConjuncts);

        if (decision != null) {
            builder.setPredicate(decision.remaining())
                    .setPrunedPartitionPredicates(decision.covered());
        }
        return builder.build();
    }

    /**
     * If the selected partition ids are not null, merge the selected partition ids and do further partition pruning.
     * @param olapScanOperator the olap scan operator
     * @return the new olap scan operator with merged partition ids and predicates
     */
    public static LogicalOlapScanOperator mergePartitionPrune(LogicalOlapScanOperator olapScanOperator) {
        // already pruned partitions
        List<Long> selectedPartitionIds = olapScanOperator.getSelectedPartitionId();
        // new pruned partitions
        LogicalOlapScanOperator newOlapScanOperator = OptOlapPartitionPruner.prunePartitions(olapScanOperator);
        List<Long> newSelectedPartitionIds = newOlapScanOperator.getSelectedPartitionId();
        // merge selected partition ids
        List<Long> ansPartitionIds = null;
        if (newSelectedPartitionIds != null && selectedPartitionIds != null) {
            ansPartitionIds = Lists.newArrayList(selectedPartitionIds);
            // use hash set to accelerate the intersection operation
            ansPartitionIds.retainAll(new HashSet<>(newSelectedPartitionIds));
        } else {
            ansPartitionIds = (selectedPartitionIds == null) ? newSelectedPartitionIds : selectedPartitionIds;
        }

        try {
            checkScanPartitionLimit(ansPartitionIds.size());
        } catch (StarRocksPlannerException e) {
            LOG.warn("{} queryId: {}", e.getMessage(), DebugUtil.printId(ConnectContext.get().getQueryId()));
            throw new StarRocksPlannerException(e.getMessage(), ErrorType.USER_ERROR);
        }

        final LogicalOlapScanOperator.Builder builder = new LogicalOlapScanOperator.Builder();
        builder.withOperator(newOlapScanOperator)
                .setSelectedPartitionId(ansPartitionIds)
                // new predicate should cover the old one
                .setPredicate(newOlapScanOperator.getPredicate())
                // use the new pruned partition predicates
                .setPrunedPartitionPredicates(newOlapScanOperator.getPrunedPartitionPredicates());
        return builder.build();
    }

    private static void checkScanPartitionLimit(int selectedPartitionNum) throws StarRocksPlannerException {
        int scanOlapPartitionNumLimit = 0;
        try {
            scanOlapPartitionNumLimit = ConnectContext.get().getSessionVariable().getScanOlapPartitionNumLimit();
        } catch (Exception e) {
            LOG.warn("fail to get variable scan_olap_partition_num_limit, set default value 0, msg: {}", e.getMessage());
        }
        if (scanOlapPartitionNumLimit > 0 && selectedPartitionNum > scanOlapPartitionNumLimit) {
            String msg = "Exceeded the limit of number of olap table partitions to be scanned. " +
                         "Number of partitions allowed: " + scanOlapPartitionNumLimit +
                         ", number of partitions to be scanned: " + selectedPartitionNum +
                         ". Please adjust the SQL or change the limit by set variable scan_olap_partition_num_limit.";
            throw new StarRocksPlannerException(msg, ErrorType.USER_ERROR);
        }
    }

    private static List<Long> listPartitionPrune(OlapTable olapTable, ListPartitionInfo listPartitionInfo,
                                                 LogicalScanOperator operator, PartitionNames partitionNames,
                                                 List<ScalarOperator> fullyAppliedConjuncts) {

        Map<ColumnRefOperator, ConcurrentNavigableMap<LiteralExpr, Set<Long>>> columnToPartitionValuesMap =
                Maps.newConcurrentMap();
        Map<ColumnRefOperator, Set<Long>> columnToNullPartitions = new HashMap<>();

        // Currently queries either specify a temporary partition, or do not. There is no situation
        // where two partitions are checked at the same time
        boolean isTemporaryPartitionPrune = false;
        List<Long> specifyPartitionIds = null;
        Set<Long> partitionIds = Sets.newHashSet();
        if (partitionNames != null) {
            for (String partName : partitionNames.getPartitionNames()) {
                boolean isTemp = partitionNames.isTemp();
                if (isTemp) {
                    isTemporaryPartitionPrune = true;
                }
                Partition part = olapTable.getPartition(partName, isTemp);
                if (part == null) {
                    continue;
                }
                partitionIds.add(part.getId());
            }
            specifyPartitionIds = Lists.newArrayList(partitionIds);
        } else {
            partitionIds = Sets.newHashSet(listPartitionInfo.getPartitionIds(false));
        }
        Map<Column, ColumnRefOperator> columnRefMap = operator.getColumnMetaToColRefMap();

        // collect partition values map
        collectOlapTablePartitionValuesMap(olapTable, partitionIds, columnRefMap,
                columnToPartitionValuesMap, columnToNullPartitions, false);

        List<ScalarOperator> scalarOperatorList = Utils.extractConjuncts(operator.getPredicate());
        ListPartitionPruner partitionPruner = new ListPartitionPruner(columnToPartitionValuesMap,
                columnToNullPartitions, scalarOperatorList, specifyPartitionIds, listPartitionInfo);
        partitionPruner.prepareDeduceExtraConjuncts(operator);
        if (ConnectContext.getSessionVariableOrDefault().isEnableListPartitionExpressionPruning()) {
            partitionPruner.enablePartitionExpressionPruning();
        }
        try {
            List<Long> prune = partitionPruner.prune();
            fullyAppliedConjuncts.addAll(partitionPruner.getFullyAppliedExpressionConjuncts());
            if (prune == null && isTemporaryPartitionPrune) {
                return Lists.newArrayList(partitionIds);
            } else {
                return prune;
            }
        } catch (AnalysisException e) {
            LOG.warn("PartitionPrune Failed. ", e);
        }
        return specifyPartitionIds;
    }

    private static List<Long> rangePartitionPrune(OlapTable olapTable, RangePartitionInfo partitionInfo,
                                                  LogicalScanOperator operator, PartitionNames partitionNames) {
        Map<Long, Range<PartitionKey>> keyRangeById;
        if (partitionNames != null && partitionNames.getPartitionNames() != null) {
            keyRangeById = Maps.newHashMap();
            for (String partName : partitionNames.getPartitionNames()) {
                Partition part = olapTable.getPartition(partName, partitionNames.isTemp());
                if (part == null) {
                    continue;
                }
                keyRangeById.put(part.getId(), partitionInfo.getRange(part.getId()));
            }
        } else {
            keyRangeById = partitionInfo.getIdToRange(false);
        }
        PartitionPruner partitionPruner = new RangePartitionPruner(keyRangeById,
                partitionInfo.getPartitionColumns(olapTable.getIdToColumn()),
                operator.getColumnFilters());
        try {
            return partitionPruner.prune();
        } catch (Exception e) {
            LOG.warn("PartitionPrune Failed. ", e);
        }
        return Lists.newArrayList(keyRangeById.keySet());
    }

    public static List<Long> doFurtherPartitionPrune(OlapTable table,
                                                     ScalarOperator predicate,
                                                     Map<Column, ColumnRefOperator> columnRefOperatorMap,
                                                     List<Long> selectedPartitionIds) {
        Preconditions.checkArgument(table.getPartitionInfo() instanceof RangePartitionInfo);
        RangePartitionInfo rangePartitionInfo = (RangePartitionInfo) table.getPartitionInfo();
        List<Range<PartitionKey>> candidateRanges = selectedPartitionIds.stream()
                .map(rangePartitionInfo::getRange)
                .collect(Collectors.toList());
        return doFurtherPartitionPrune(table, predicate, columnRefOperatorMap, selectedPartitionIds, candidateRanges);
    }

    /**
     * Use input candidateRanges to prune partitions rather than all table's partitions.
     */
    public static List<Long> doFurtherPartitionPrune(OlapTable table,
                                                     ScalarOperator predicate,
                                                     Map<Column, ColumnRefOperator> columnRefOperatorMap,
                                                     List<Long> selectedPartitionIds,
                                                     List<Range<PartitionKey>> candidateRanges) {
        List<Column> partitionColumns = table.getPartitionColumns();
        PartitionColPredicateExtractor extractor = new PartitionColPredicateExtractor(
                partitionColumns,
                columnRefOperatorMap);
        PartitionColPredicateEvaluator evaluator = new PartitionColPredicateEvaluator(
                partitionColumns, selectedPartitionIds, candidateRanges);
        return evaluator.prunePartitions(extractor, predicate);
    }

    public static boolean isNeedFurtherPrune(OlapTable olapTable,
                                             List<Long> candidatePartitions,
                                             ScalarOperator predicate,
                                             PartitionInfo partitionInfo) {
        if (candidatePartitions.isEmpty() || predicate == null) {
            return false;
        }
        if (partitionInfo == null || !(partitionInfo instanceof RangePartitionInfo)) {
            return false;
        }
        RangePartitionInfo rangePartitionInfo = (RangePartitionInfo) partitionInfo;
        return isNeedFurtherPrune(olapTable, candidatePartitions, predicate, rangePartitionInfo,
                rangePartitionInfo.getIdToRange(true));
    }

    /**
     * Use input idToRange to check whether to further prune partitions rather than all table's partitions.
     */
    public static boolean isNeedFurtherPrune(OlapTable olapTable,
                                             List<Long> candidatePartitions,
                                             ScalarOperator predicate,
                                             RangePartitionInfo rangePartitionInfo,
                                             Map<Long, Range<PartitionKey>> tmpIdToRange) {
        if (candidatePartitions.isEmpty() || predicate == null) {
            return false;
        }

        // only support RANGE and EXPR_RANGE
        // EXPR_RANGE_V2 type like partition by RANGE(cast(substring(col, 3)) as int)) is unsupported
        if (rangePartitionInfo instanceof ExpressionRangePartitionInfo) {
            ExpressionRangePartitionInfo exprPartitionInfo = (ExpressionRangePartitionInfo) rangePartitionInfo;
            List<Expr> partitionExpr = exprPartitionInfo.getPartitionExprs(olapTable.getIdToColumn());
            if (partitionExpr.size() == 1 && partitionExpr.get(0) instanceof FunctionCallExpr) {
                FunctionCallExpr functionCallExpr = (FunctionCallExpr) partitionExpr.get(0);
                String functionName = functionCallExpr.getFunctionName();
                return (FunctionSet.DATE_TRUNC.equalsIgnoreCase(functionName)
                        || FunctionSet.TIME_SLICE.equalsIgnoreCase(functionName))
                        && !tmpIdToRange.containsKey(candidatePartitions.get(0));
            } else if (partitionExpr.size() == 1 && partitionExpr.get(0) instanceof SlotRef) {
                return !tmpIdToRange.containsKey(candidatePartitions.get(0));
            }
        } else if (rangePartitionInfo instanceof ExpressionRangePartitionInfoV2) {
            return false;
        } else if (rangePartitionInfo instanceof RangePartitionInfo) {
            return rangePartitionInfo.getPartitionColumnsSize() == 1
                    && !tmpIdToRange.containsKey(candidatePartitions.get(0));
        }
        return false;
    }
}
