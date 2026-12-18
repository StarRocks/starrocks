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
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.Table;
import com.starrocks.common.Range;
import com.starrocks.planner.PartitionColumnFilter;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.NullLiteral;
import com.starrocks.sql.common.MetaUtils;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.Operator;
import com.starrocks.sql.optimizer.operator.logical.LogicalOlapScanOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalOlapScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.statistic.BasicStatsMeta;
import com.starrocks.statistic.StatisticUtils;
import com.starrocks.statistic.StatsConstants;
import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.jetbrains.annotations.Nullable;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

public class StatisticsCalcUtils {

    // Only relax the gate on an oversized tablet for a slice small enough to fit in one
    // default BE scan split (tablet_internal_parallel_max_splitted_scan_rows). Multi-million
    // row ranges can already benefit from parallel aggregation below the whole-tablet limit.
    private static final long MAX_SINGLE_TABLET_RANGE_ROWS = 1L << 20;

    private StatisticsCalcUtils() {

    }

    public static boolean isSmallSingleTabletRange(LogicalOlapScanOperator scan, long maxTabletRows) {
        // The current histogram cannot bound the rows visible at a historical GTID.
        if (maxTabletRows <= 0 || !(scan.getTable() instanceof OlapTable table) || !table.isRangeDistribution()
                || scan.getGtid() != 0 || scan.getColumnFilters().isEmpty()) {
            return false;
        }
        // Only the leading routing column bounds the scan independently. A residual filter,
        // a later key or a LIMIT can shrink the output without making the tenant small.
        List<Column> keys = MetaUtils.getRangeDistributionColumns(table, scan.getSelectedIndexMetaId());
        if (keys.isEmpty()) {
            return false;
        }
        Column key = keys.get(0);
        // A primary-key table can route by tenant but sort by a different column. Pruning
        // to one tablet then says nothing about how much of its physical scan can be skipped.
        List<Column> sortKeys = MetaUtils.getPhysicalSortKeyColumns(table, scan.getSelectedIndexMetaId());
        if (sortKeys.isEmpty() || !key.getColumnId().equals(sortKeys.get(0).getColumnId())) {
            return false;
        }
        PartitionColumnFilter filter = scan.getColumnFilters().get(key.getName());
        if (filter == null || filter.isFromFunctionCall() || filter.isMappedThroughPartitionExpr()
                || filter.getLowerBound() instanceof NullLiteral || filter.getUpperBound() instanceof NullLiteral
                || (filter.getLowerBound() == null && filter.getUpperBound() == null)) {
            return false;
        }
        // Histogram frequencies are table-wide row estimates. Applying their selectivity to
        // just this tablet would discount pruning twice. NDV alone hides skew between tenants.
        Histogram histogram = GlobalStateMgr.getCurrentState().getStatisticStorage()
                .getHistogramStatistics(table, List.of(key.getName())).get(key.getName());
        if (histogram == null) {
            return false;
        }
        long rows = estimateRangeRows(histogram, key, filter);
        return rows > 0 && rows <= Math.min(maxTabletRows, MAX_SINGLE_TABLET_RANGE_ROWS);
    }

    private static long estimateRangeRows(Histogram histogram, Column key, PartitionColumnFilter filter) {
        LiteralExpr lower = filter.getLowerBound();
        LiteralExpr upper = filter.getUpperBound();
        if (filter.isPoint()) {
            Long frequency = histogram.getMCV().get(lower.getStringValue());
            if (frequency != null) {
                return frequency;
            }
        }

        double low = lower == null ? Double.NEGATIVE_INFINITY :
                StatisticUtils.convertStatisticsToDouble(key.getType(), lower.getStringValue()).orElse(Double.NaN);
        double high = upper == null ? Double.POSITIVE_INFINITY :
                StatisticUtils.convertStatisticsToDouble(key.getType(), upper.getStringValue()).orElse(Double.NaN);
        if (Double.isNaN(low) || Double.isNaN(high) || low > high) {
            return 0;
        }
        // A value inside an open interval can round to its endpoint in the histogram.
        // Include ties at lossy boundaries for both MCVs and already-rounded buckets.
        Range<Double> range = Range.of(low, high,
                filter.lowerBoundInclusive || mayRoundHistogramBound(key, low),
                filter.upperBoundInclusive || mayRoundHistogramBound(key, high));
        // Charge every intersecting bucket in full. Interpolating across sparse keys could
        // turn a hot key into a one-row estimate. Bucket counts are cumulative, excluding MCVs.
        long rows = 0;
        long previous = 0;
        for (Bucket bucket : histogram.getBuckets()) {
            if (!Double.isFinite(bucket.getLower()) || !Double.isFinite(bucket.getUpper()) || bucket.getCount() < previous) {
                return 0;
            }
            if (!range.isGreaterThan(bucket.getUpper()) && !range.isLessThan(bucket.getLower())) {
                rows += bucket.getCount() - previous;
            }
            previous = bucket.getCount();
        }
        for (Map.Entry<String, Long> entry : histogram.getMCV().entrySet()) {
            double value = StatisticUtils.convertStatisticsToDouble(key.getType(), entry.getKey()).orElse(Double.NaN);
            if (!Double.isFinite(value)) {
                return 0;
            }
            if (range.contains(value)) {
                rows += entry.getValue();
            }
        }
        return rows;
    }

    private static boolean mayRoundHistogramBound(Column key, double bound) {
        // Doubles distinguish adjacent integers only below 2^53. Statistics also convert
        // decimals to doubles and timestamps to whole seconds.
        return Math.abs(bound) >= (1L << 53) || key.getType().isDecimalOfAnyVersion() || key.getType().isDatetime();
    }

    /**
     * A scan can also read synthetic columns, such as JSON paths introduced by cbo_json_v2_rewrite. They have
     * no collected statistics and must not enter the storage's batch load, which resolves table column types.
     */
    public static boolean hasCollectableStatistics(Table table, Column column) {
        return table.getColumn(column.getName()) != null;
    }

    public static Statistics.Builder estimateScanColumns(Table table,
                                                         Map<ColumnRefOperator, Column> colRefToColumnMetaMap) {
        return estimateScanColumns(table, colRefToColumnMetaMap, null);
    }

    public static Statistics.Builder estimateScanColumns(Table table,
                                                          Map<ColumnRefOperator, Column> colRefToColumnMetaMap,
                                                          OptimizerContext optimizerContext) {
        Statistics.Builder builder = Statistics.builder();
        List<ColumnRefOperator> requiredColumnRefs = new ArrayList<>(colRefToColumnMetaMap.keySet());
        List<String> columns = new ArrayList<>(colRefToColumnMetaMap.values())
                .stream().map(Column::getName).collect(Collectors.toList());
        List<String> tableColumns = colRefToColumnMetaMap.values().stream()
                .filter(column -> hasCollectableStatistics(table, column)).map(Column::getName).distinct()
                .collect(Collectors.toList());
        List<ColumnStatistic> tableColumnStatistics =
                GlobalStateMgr.getCurrentState().getStatisticStorage().getColumnStatistics(table, tableColumns);
        Map<String, ColumnStatistic> storedStatistics = new HashMap<>();
        for (int i = 0; i < tableColumns.size(); ++i) {
            storedStatistics.put(tableColumns.get(i), tableColumnStatistics.get(i));
        }

        Map<String, Histogram> histogramStatistics =
                GlobalStateMgr.getCurrentState().getStatisticStorage().getHistogramStatistics(table, tableColumns);

        for (int i = 0; i < requiredColumnRefs.size(); ++i) {
            ColumnStatistic storedStatistic = storedStatistics.getOrDefault(columns.get(i), ColumnStatistic.unknown());
            ColumnStatistic columnStatistic;
            if (histogramStatistics.containsKey(requiredColumnRefs.get(i).getName())) {
                columnStatistic = ColumnStatistic.buildFrom(storedStatistic).setHistogram(
                        histogramStatistics.get(requiredColumnRefs.get(i).getName())).build();
            } else {
                columnStatistic = storedStatistic;
            }
            builder.addColumnStatistic(requiredColumnRefs.get(i), columnStatistic);
            if (optimizerContext != null && optimizerContext.getDumpInfo() != null) {
                // Dump the histogram-merged statistic so it can be replayed. See QueryDumpSerializer.
                optimizerContext.getDumpInfo()
                        .addTableStatistics(table, requiredColumnRefs.get(i).getName(), columnStatistic);
            }
        }
        return builder;
    }

    public static Statistics.Builder estimateMultiColumnCombinedStats(Table table,
                                                                      Statistics.Builder builder,
                                                                      Map<ColumnRefOperator, Column> colRefToColumnMetaMap) {
        if (!table.isNativeTableOrMaterializedView()) {
            return builder;
        }

        MultiColumnCombinedStatistics cachedMcStats = GlobalStateMgr.getCurrentState().getStatisticStorage()
                .getMultiColumnCombinedStatistics(table.getId());
        if (cachedMcStats == null || cachedMcStats == MultiColumnCombinedStatistics.EMPTY) {
            return builder;
        }

        Map<String, ColumnRefOperator> columnNameToRefMap = colRefToColumnMetaMap.keySet().stream()
                .collect(Collectors.toMap(ColumnRefOperator::getName, Function.identity()));

        Map<Integer, String> uniqueIdToColumnNameMap = new HashMap<>(table.getBaseSchema().size());
        table.getBaseSchema().forEach(column ->
                uniqueIdToColumnNameMap.put(column.getUniqueId(), column.getName()));


        Map<Set<Integer>, Long> distinctCounts = cachedMcStats.getDistinctCounts();
        for (Map.Entry<Set<Integer>, Long> entry : distinctCounts.entrySet()) {
            Set<Integer> uniqueColumnIds = entry.getKey();
            Long ndv = entry.getValue();

            Set<ColumnRefOperator> mcRefOperators = new HashSet<>(uniqueColumnIds.size());
            boolean allColumnsFound = true;

            for (Integer uniqueColumnId : uniqueColumnIds) {
                String columnName = uniqueIdToColumnNameMap.get(uniqueColumnId);
                if (columnName == null) {
                    allColumnsFound = false;
                    break;
                }

                ColumnRefOperator columnRef = columnNameToRefMap.get(columnName);
                if (columnRef == null) {
                    allColumnsFound = false;
                    break;
                }

                mcRefOperators.add(columnRef);
            }

            // Add the multi-column statistic if all required columns are found
            if (allColumnsFound) {
                builder = builder.addMultiColumnStatistics(mcRefOperators, new MultiColumnCombinedStats(ndv));
            }
        }

        return builder;
    }

    /**
     * Return partition-level statistics if it exists.
     * Only return the statistics if all columns and all partitions have the required statistics, otherwise return null
     */
    public static Map<Long, Statistics> getPartitionStatistics(Operator node, OlapTable table,
                                                               Map<ColumnRefOperator, Column> columns,
                                                               Statistics.Builder statistics) {

        // 1. only FULL statistics has partition-level info
        BasicStatsMeta basicStatsMeta =
                GlobalStateMgr.getCurrentState().getAnalyzeMgr().getTableBasicStatsMeta(table.getId());
        StatsConstants.AnalyzeType analyzeType = basicStatsMeta == null ? null : basicStatsMeta.getType();
        if (analyzeType != StatsConstants.AnalyzeType.FULL) {
            return null;
        }
        List<Partition> selectedPartitions = getSelectedPartitions(node, table);
        if (CollectionUtils.isEmpty(selectedPartitions)) {
            return null;
        }
        List<Long> partitionIdList = selectedPartitions.stream().map(Partition::getId).collect(Collectors.toList());

        // column stats
        List<String> columnNames = columns.values().stream().filter(column -> hasCollectableStatistics(table, column))
                .map(Column::getName).collect(Collectors.toList());
        Map<Long, List<ColumnStatistic>> columnStatistics =
                GlobalStateMgr.getCurrentState().getStatisticStorage().getColumnStatisticsOfPartitionLevel(table,
                        partitionIdList, columnNames);
        if (MapUtils.isEmpty(columnStatistics)) {
            return null;
        }

        // partition rows
        Map<Long, Long> partitionRows = getPartitionRows(table, basicStatsMeta, selectedPartitions);

        Map<Long, Statistics> result = Maps.newHashMap();
        Map<String, ColumnRefOperator> columnNameMap =
                columns.entrySet().stream().collect(Collectors.toMap(x -> x.getValue().getName(), Map.Entry::getKey));
        for (var entry : columnStatistics.entrySet()) {
            Statistics.Builder builder = Statistics.builder();
            for (int i = 0; i < columnNames.size(); i++) {
                String columnName = columnNames.get(i);
                ColumnStatistic columnStatistic = entry.getValue().get(i);
                ColumnRefOperator ref = columnNameMap.get(columnName);
                if (ConnectContext.get().getSessionVariable().isCboUseHistogramEvaluateListPartition()) {
                    // fill histogram if exists
                    ColumnStatistic originColStats = statistics.getColumnStatistics(ref);
                    if (originColStats != null) {
                        Histogram histogram = originColStats.getHistogram();
                        if (histogram != null) {
                            columnStatistic = ColumnStatistic.buildFrom(columnStatistic).setHistogram(histogram).build();
                        }
                    }   
                }
                builder.addColumnStatistic(ref, columnStatistic);
            }
            // Synthetic columns retain their table-level fallback in each partition.
            columns.forEach((ref, column) -> {
                if (!hasCollectableStatistics(table, column)) {
                    ColumnStatistic tableLevel = statistics.getColumnStatistics(ref);
                    builder.addColumnStatistic(ref, tableLevel != null ? tableLevel : ColumnStatistic.unknown());
                }
            });
            long partitionRow = partitionRows.get(entry.getKey());
            if (partitionRow == 1) {
                builder.setTableRowCountMayInaccurate(true);
            }
            builder.setOutputRowCount(partitionRow);
            result.put(entry.getKey(), builder.build());
        }
        return result;
    }

    public static long getTableRowCount(Table table, Operator node) {
        return getTableRowCount(table, node, null);
    }

    private static Map<Long, Long> getPartitionRows(Table table, BasicStatsMeta basicStatsMeta,
                                                    Collection<Partition> selectedPartitions) {
        // The basicStatsMeta.getUpdateRows() interface can get the number of
        // loaded rows in the table since the last statistics update. But this number is at the table level.
        // So here we can count the number of partitions that have changed since the last statistics update,
        // and then evenly distribute the number of updated rows at the table level to the partition boundaries
        // The purpose of this is to make the statistics of the number of rows more accurate.
        // For example, a large amount of data LOAD may cause the number of rows to change greatly.
        // This leads to very inaccurate row counts.
        LocalDateTime lastWorkTimestamp = GlobalStateMgr.getCurrentState().getTabletStatMgr().getLastWorkTimestamp();
        LocalDateTime statsUpdateTime = basicStatsMeta.getUpdateTime();
        Map<Long, Optional<Long>> tableStatisticMap = GlobalStateMgr.getCurrentState().getStatisticStorage()
                .getTableStatistics(table.getId(), selectedPartitions);

        // Lazy evaluation of deltaRows: only compute when at least one partition needs it.
        // This avoids expensive iteration over all table partitions (e.g., 36000 partitions)
        // when statistics are up-to-date.
        Long deltaRows = null;

        Map<Long, Long> result = Maps.newHashMap();
        for (Partition partition : selectedPartitions) {
            long partitionRowCount;
            Optional<Long> tableStatistic =
                    tableStatisticMap.getOrDefault(partition.getId(), Optional.empty());
            LocalDateTime updateDatetime = StatisticUtils.getPartitionLastUpdateTime(partition);

            boolean needDelta;
            if (tableStatistic.isEmpty()) {
                partitionRowCount = partition.getRowCount();
                // tablet stats collection is async on both FE and BE.  Each BE and leader FE synchronize every 5 minutes by default.
                // That is, BE collects all tablet information in the BE node's cache every 5 minutes, and then FE accesses
                // all BE nodes every 5 minutes to obtain tablet information. There is a situation where FE sends a tablet stats
                // retrieval request before BE has collected tablet stats for its local node, resulting in tablet row count of 0.
                // To prevent the occasional occurrence of cardinality being 0 in tables after overwrite, an adaptation has been made here.
                needDelta = updateDatetime.isAfter(lastWorkTimestamp) || partitionRowCount == 0;
            } else {
                partitionRowCount = tableStatistic.get();
                needDelta = updateDatetime.isAfter(statsUpdateTime);
            }

            if (needDelta) {
                if (deltaRows == null) {
                    deltaRows = deltaRows(table, basicStatsMeta.getTotalRows());
                }
                partitionRowCount += deltaRows;
            }

            result.put(partition.getId(), partitionRowCount);
        }
        return result;
    }

    public static long getTableRowCount(Table table, Operator node, OptimizerContext optimizerContext) {
        if (table.isNativeTableOrMaterializedView()) {
            OlapTable olapTable = (OlapTable) table;
            Collection<Partition> selectedPartitions = getSelectedPartitions(node, olapTable);
            if (selectedPartitions == null) {
                return 1;
            }
            long rowCount = 0;

            BasicStatsMeta basicStatsMeta =
                    GlobalStateMgr.getCurrentState().getAnalyzeMgr().getTableBasicStatsMeta(table.getId());
            StatsConstants.AnalyzeType analyzeType = basicStatsMeta == null ? null : basicStatsMeta.getType();
            LocalDateTime lastWorkTimestamp = GlobalStateMgr.getCurrentState().getTabletStatMgr().getLastWorkTimestamp();
            if (StatsConstants.AnalyzeType.FULL == analyzeType) {
                Map<Long, Long> partitionRows =
                        getPartitionRows(table, basicStatsMeta, selectedPartitions);
                for (var partition : selectedPartitions) {
                    long partitionRowCount = partitionRows.get(partition.getId());
                    updateQueryDumpInfo(optimizerContext, table, partition.getName(), partitionRowCount);
                    rowCount += partitionRowCount;
                }
                return Math.max(rowCount, 1);
            }

            for (Partition partition : selectedPartitions) {
                rowCount += partition.getRowCount();
                updateQueryDumpInfo(optimizerContext, table, partition.getName(), partition.getRowCount());
            }

            // attempt use updateRows from basicStatsMeta to adjust estimated row counts
            if (StatsConstants.AnalyzeType.SAMPLE == analyzeType &&
                    (basicStatsMeta.getUpdateTime().isAfter(lastWorkTimestamp) || rowCount == 0)) {
                long statsRowCount = Math.max(basicStatsMeta.getTotalRows() / table.getPartitions().size(), 1)
                        * selectedPartitions.size();
                if (statsRowCount > rowCount) {
                    rowCount = statsRowCount;
                    for (Partition partition : selectedPartitions) {
                        updateQueryDumpInfo(optimizerContext, table, partition.getName(),
                                rowCount / selectedPartitions.size());
                    }
                }
            }
            // Currently, after FE just start, the row count of table is always 0.
            // Explicitly set table row count to 1 to make our cost estimate work.
            return Math.max(rowCount, 1);
        }

        return 1;
    }

    private static @Nullable List<Partition> getSelectedPartitions(Operator node, OlapTable olapTable) {
        List<Partition> selectedPartitions;
        if (node.isLogical()) {
            LogicalOlapScanOperator olapScanOperator = (LogicalOlapScanOperator) node;
            if (olapScanOperator.getSelectedPartitionId() == null) {
                selectedPartitions = Lists.newArrayList(olapScanOperator.getTable().getPartitions());
            } else {
                // filter out null partitions that may have been dropped concurrently
                selectedPartitions = olapScanOperator.getSelectedPartitionId().stream().map(
                        olapTable::getPartition).filter(Objects::nonNull).collect(Collectors.toList());
            }
        } else {
            PhysicalOlapScanOperator olapScanOperator = (PhysicalOlapScanOperator) node;
            if (olapScanOperator.getSelectedPartitionId() == null) {
                selectedPartitions = Lists.newArrayList(olapScanOperator.getTable().getPartitions());
            } else {
                // filter out null partitions that may have been dropped concurrently
                selectedPartitions = olapScanOperator.getSelectedPartitionId().stream().map(
                        olapTable::getPartition).filter(Objects::nonNull).collect(Collectors.toList());
            }
        }
        return selectedPartitions;
    }

    private static void updateQueryDumpInfo(OptimizerContext optimizerContext, Table table,
                                            String partitionName, long rowCount) {
        if (optimizerContext != null && optimizerContext.getDumpInfo() != null) {
            try {
                optimizerContext.getDumpInfo().addPartitionRowCount(table, partitionName, rowCount);
            } catch (Exception e) {
                optimizerContext.getDumpInfo().addException(e.getMessage());
            }
        }
    }

    private static long deltaRows(Table table, long totalRowCount) {
        long tblRowCount = 0L;
        Map<Long, Optional<Long>> tableStatisticMap = GlobalStateMgr.getCurrentState().getStatisticStorage()
                .getTableStatistics(table.getId(), table.getPartitions());

        for (Partition partition : table.getPartitions()) {
            long partitionRowCount;
            Optional<Long> statistic = tableStatisticMap.getOrDefault(partition.getId(), Optional.empty());
            partitionRowCount = statistic.orElseGet(partition::getRowCount);
            tblRowCount += partitionRowCount;
        }
        if (tblRowCount < totalRowCount) {
            return Math.max(1, (totalRowCount - tblRowCount) / table.getPartitions().size());
        } else {
            return 0;
        }
    }

    public static void ensureStatistics(OptExpression optExpression, OptimizerContext optimizerContext) {
        if (optExpression.getStatistics() == null) {
            Utils.calculateStatistics(optExpression, optimizerContext);
        }
        Preconditions.checkState(optExpression.getStatistics() != null,
                "Statistics is null after calculateStatistics");
    }

}
