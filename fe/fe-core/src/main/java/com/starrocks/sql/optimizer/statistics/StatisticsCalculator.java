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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Range;
import com.google.common.collect.Sets;
import com.starrocks.catalog.BenchmarkTable;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.FileTable;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.ListPartitionInfo;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PartitionInfo;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.RangePartitionInfo;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableFunctionTable;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.Pair;
import com.starrocks.common.tvr.TvrTableSnapshot;
import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.connector.PartitionUtil;
import com.starrocks.connector.RemoteFileDesc;
import com.starrocks.connector.benchmark.BenchmarkRowCountCalculator;
import com.starrocks.connector.benchmark.RowCountEstimate;
import com.starrocks.connector.hive.HiveStorageFormat;
import com.starrocks.connector.iceberg.IcebergMORParams;
import com.starrocks.connector.statistics.ConnectorTableColumnStats;
import com.starrocks.connector.statistics.RowCountEstimator;
import com.starrocks.connector.statistics.StatisticsUtils;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.JoinOperator;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.ast.expression.DateLiteral;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.MaxLiteral;
import com.starrocks.sql.common.ErrorType;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.optimizer.ExpressionContext;
import com.starrocks.sql.optimizer.Group;
import com.starrocks.sql.optimizer.JoinHelper;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.UKFKConstraintsCollector;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.operator.Operator;
import com.starrocks.sql.optimizer.operator.OperatorVisitor;
import com.starrocks.sql.optimizer.operator.Projection;
import com.starrocks.sql.optimizer.operator.ScanOperatorPredicates;
import com.starrocks.sql.optimizer.operator.UKFKConstraints;
import com.starrocks.sql.optimizer.operator.logical.LogicalAIProjectOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalAggregationOperator;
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
import com.starrocks.sql.optimizer.operator.logical.LogicalIcebergEqualityDeleteScanOperator;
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
import com.starrocks.sql.optimizer.operator.logical.LogicalOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalPaimonScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalProjectOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalRawValuesOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalRepeatOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalSchemaScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalTableFunctionOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalTableFunctionTableScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalTopNOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalUnionOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalValuesOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalViewScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalWindowOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalAIProjectOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalAssertOneRowOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalBenchmarkScanOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalCTEAnchorOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalCTEConsumeOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalCTEProduceOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalDeltaLakeScanOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalEsScanOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalExceptOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalFileScanOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalFilterOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalFlussScanOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalHashAggregateOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalHashJoinOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalHiveScanOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalHudiScanOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalIcebergEqualityDeleteScanOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalIcebergScanOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalIntersectOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalJDBCScanOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalKuduScanOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalLanceScanOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalLimitOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalMergeJoinOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalMetaScanOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalMetadataScanOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalMysqlScanOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalNestLoopJoinOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalNoCTEOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalOdpsScanOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalOlapScanOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalPaimonScanOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalProjectOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalRawValuesOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalRepeatOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalScanOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalSchemaScanOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalTableFunctionOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalTopNOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalUnionOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalValuesOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalWindowOperator;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.PredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.operator.scalar.SubfieldOperator;
import com.starrocks.sql.optimizer.rewrite.BaseScalarOperatorShuttle;
import com.starrocks.sql.optimizer.statistics.scan.ScanAppliedConjuncts;
import com.starrocks.sql.optimizer.statistics.scan.ScanPredicateStatistics;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatisticsPredicates;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsCombiner;
import com.starrocks.statistic.StatisticUtils;
import com.starrocks.statistic.columns.PredicateColumnsMgr;
import com.starrocks.thrift.TBrokerFileStatus;
import com.starrocks.type.DateType;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.Set;
import java.util.stream.Collectors;

import static com.starrocks.sql.optimizer.statistics.ColumnStatistic.buildFrom;
import static com.starrocks.sql.optimizer.statistics.StatisticsEstimateCoefficient.PREDICATE_UNKNOWN_FILTER_COEFFICIENT;
import static java.lang.Double.POSITIVE_INFINITY;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.pow;

/**
 * Estimate stats for the root group using a group expression's children's stats
 * The estimated column stats will store in {@link Group}
 */
public class StatisticsCalculator extends OperatorVisitor<Void, ExpressionContext> {
    private static final Logger LOG = LogManager.getLogger(StatisticsCalculator.class);

    private static final ThreadLocal<Integer> SKIP_PREDICATE_COLUMNS_COLLECTION_DEPTH =
            ThreadLocal.withInitial(() -> 0);

    public static final class SkipPredicateColumnsCollectionScope implements AutoCloseable {
        private SkipPredicateColumnsCollectionScope() {
        }

        @Override
        public void close() {
            int v = SKIP_PREDICATE_COLUMNS_COLLECTION_DEPTH.get() - 1;
            if (v <= 0) {
                SKIP_PREDICATE_COLUMNS_COLLECTION_DEPTH.remove();
            } else {
                SKIP_PREDICATE_COLUMNS_COLLECTION_DEPTH.set(v);
            }
        }
    }

    public static SkipPredicateColumnsCollectionScope skipPredicateColumnsCollectionScope() {
        SKIP_PREDICATE_COLUMNS_COLLECTION_DEPTH.set(SKIP_PREDICATE_COLUMNS_COLLECTION_DEPTH.get() + 1);
        return new SkipPredicateColumnsCollectionScope();
    }

    private static boolean shouldSkipPredicateColumnsCollection() {
        return SKIP_PREDICATE_COLUMNS_COLLECTION_DEPTH.get() > 0;
    }

    public static boolean isInSkipPredicateColumnsCollectionScope() {
        return shouldSkipPredicateColumnsCollection();
    }

    private final ExpressionContext expressionContext;
    private final ColumnRefFactory columnRefFactory;
    private final OptimizerContext optimizerContext;

    public StatisticsCalculator(ExpressionContext expressionContext,
                                ColumnRefFactory columnRefFactory,
                                OptimizerContext optimizerContext) {
        this.expressionContext = expressionContext;
        this.columnRefFactory = columnRefFactory;
        this.optimizerContext = optimizerContext;
    }

    @VisibleForTesting
    public StatisticsCalculator() {
        this.expressionContext = null;
        this.columnRefFactory = null;
        this.optimizerContext = null;
    }

    public void estimatorStats() {
        expressionContext.getOp().accept(this, expressionContext);
    }

    @Override
    public Void visitOperator(Operator node, ExpressionContext context) {
        return visitOperator(node, context, false);
    }

    // Whether the row count of the scan is that of the whole table, not of the partitions its predicate selects. The NDVs
    // are those of the whole table, or capped at the row count, so only then the two give the rows per key.
    private static boolean countsWholeTable(Operator scan, Statistics statistics) {
        if (scan instanceof LogicalOlapScanOperator olapScan) {
            return olapScan.getSelectedPartitionId() == null || olapScan.getSelectedPartitionId().size() ==
                    ((OlapTable) olapScan.getTable()).getPartitions().size();
        }
        return statistics.hasReportedAppliedConjuncts() ? statistics.getAppliedConjuncts().isEmpty() :
                statistics.getStatsSource() == Statistics.StatsSource.ANALYZE;
    }

    // predicateEstimated: the scan's row count already applied its whole predicate (the per-partition estimate of a
    // list partitioned table), so a predicate that is TRUE once the partition conjuncts are removed is not estimated
    // again. It is passed per call instead of marked on the shared ConstantOperator.TRUE.
    private Void visitOperator(Operator node, ExpressionContext context, boolean predicateEstimated) {
        ScalarOperator predicate = null;
        long limit = Operator.DEFAULT_LIMIT;

        if (node instanceof LogicalOperator) {
            LogicalOperator logical = (LogicalOperator) node;
            predicate = logical.getPredicate();
            limit = logical.getLimit();
        } else if (node instanceof PhysicalOperator) {
            PhysicalOperator physical = (PhysicalOperator) node;
            predicate = physical.getPredicate();
            limit = physical.getLimit();
        }

        PredicateColumnsMgr.getInstance().recordPredicateColumns(predicate, optimizerContext.getColumnRefFactory(),
                context.getOptExpression());

        // the statistics of an external scan estimate a function predicate by its preimage (ScanStatisticsPredicates)
        Table scanTable = node instanceof LogicalScanOperator logicalScan ? logicalScan.getTable()
                : node instanceof PhysicalScanOperator physicalScan ? physicalScan.getTable() : null;
        if (scanTable != null) {
            predicate = ScanStatisticsPredicates.estimated(scanTable, predicate);
        }
        Statistics inputStatistics = context.getStatistics();
        double inputRowCount = inputStatistics == null ? Double.NaN : inputStatistics.getOutputRowCount();
        ScalarOperator predicateForEstimate = predicate;
        List<ColumnRefOperator> subfieldRefs = List.of();
        if (scanTable != null && inputStatistics != null) {
            SubfieldPredicate subfieldPredicate =
                    withPredicateSubfieldStatistics(node, scanTable, predicate, inputStatistics);
            predicateForEstimate = subfieldPredicate.predicate();
            inputStatistics = subfieldPredicate.statistics();
            subfieldRefs = subfieldPredicate.refs();
        }
        // a scan's statistics may already include some conjuncts of its predicate (ScanPredicateStatistics)
        Statistics statistics = scanPredicateStatistics().estimate(predicateForEstimate, node, inputStatistics,
                predicateEstimated);
        if (!subfieldRefs.isEmpty()) {
            Statistics.Builder stripped = Statistics.buildFrom(statistics);
            subfieldRefs.forEach(stripped::removeColumnStatistic);
            statistics = stripped.build();
        }

        Statistics.Builder statisticsBuilder = Statistics.buildFrom(statistics);
        if (scanTable != null) {
            statisticsBuilder.setOutputRowCountBeforePredicate(inputRowCount);
            if (context.getStatistics() != null && countsWholeTable(node, context.getStatistics())) {
                statisticsBuilder.setColumnStatisticsBeforePredicate(context.getStatistics().getColumnStatistics());
            }
        }
        if (limit != Operator.DEFAULT_LIMIT && limit < statistics.getOutputRowCount()) {
            statisticsBuilder.setOutputRowCount(limit);
        }
        // connectors fill in the default row count for a table they have no row count of: it bounds nothing
        if (scanTable != null && inputStatistics != null && !inputStatistics.isTableRowCountMayInaccurate()
                && inputRowCount > Config.default_statistics_output_row_count) {
            statisticsBuilder.addScanOutputRows(
                    Map.of(statistics.getUsedColumns(), statisticsBuilder.getOutputRowCount()));
        }
        // CTE consumer has children but the children do not estimate the statistics, so here need to filter null
        if (context.getChildrenStatistics().stream().filter(Objects::nonNull)
                .anyMatch(Statistics::isTableRowCountMayInaccurate)) {
            statisticsBuilder.setTableRowCountMayInaccurate(true);
        }

        Projection projection = node.getProjection();
        if (projection != null) {
            Map<ColumnRefOperator, SubfieldOperator> subfieldColumns = Maps.newHashMap();
            Preconditions.checkState(projection.getCommonSubOperatorMap().isEmpty());
            for (Map.Entry<ColumnRefOperator, ScalarOperator> entry : projection.getColumnRefMap().entrySet()) {
                if (entry.getValue() instanceof SubfieldOperator subfieldOperator &&
                        (node instanceof LogicalScanOperator ||
                        node instanceof PhysicalScanOperator) &&
                        canUseSubfieldStatistics(subfieldOperator)) {
                    subfieldColumns.put(entry.getKey(), subfieldOperator);
                } else {
                    statisticsBuilder.addColumnStatistic(entry.getKey(),
                            ExpressionStatisticCalculator.calculate(entry.getValue(), statisticsBuilder.build()));
                }
            }
            // for subfield operator, we get the statistics from statistics storage
            if (!subfieldColumns.isEmpty()) {
                addSubFiledStatistics(node, subfieldColumns,
                        inputStatistics == null ? Double.NaN : inputStatistics.getOutputRowCount(), statisticsBuilder);
                if (inputStatistics != null) {
                    narrowProjectedSubfieldStatistics(predicate, subfieldColumns, inputStatistics.getOutputRowCount(),
                            statisticsBuilder);
                }
            }
        }
        context.setStatistics(statisticsBuilder.build());
        return null;
    }

    private static boolean canUseSubfieldStatistics(SubfieldOperator subfieldOperator) {
        // Persistent subfield statistics paths must be rooted directly at a table column. Expression roots such as
        // array_col[1] cannot be represented by a persistent STRUCT path.
        return subfieldOperator.getChild(0) instanceof ColumnRefOperator;
    }

    // The statistics path (column.a.b) of a subfield a scan reads, or null when it has none: the root must be a column
    // of the scan, not a lambda argument or another expression.
    private static String subfieldStatisticsPath(Operator scan, SubfieldOperator subfield) {
        if (!(subfield.getChild(0) instanceof ColumnRefOperator ref)) {
            return null;
        }
        Map<ColumnRefOperator, Column> columns = scan instanceof LogicalScanOperator logical
                ? logical.getColRefToColumnMetaMap()
                : scan instanceof PhysicalScanOperator physical ? physical.getColRefToColumnMetaMap() : Map.of();
        Column column = columns.get(ref);
        return column == null ? null : column.getName() + "." + String.join(".", subfield.getFieldNames());
    }

    // Whether the ANALYZE statistics of an external table, those of its latest data, describe what the scan reads:
    // a read of another version may hold other values. A metadata table (t$partitions) has no ANALYZE statistics, and
    // a unified catalog has no connector to ask about it.
    private static boolean analyzedStatisticsDescribeScan(Operator scan, Table table) {
        if (table.isNativeTableOrMaterializedView()) {
            return true;
        }
        if (table.isMetadataTable()) {
            return false;
        }
        TvrVersionRange version = scan instanceof LogicalScanOperator logical ? logical.getTvrVersionRange()
                : scan instanceof PhysicalScanOperator physical ? physical.getTvrVersionRange() : null;
        return GlobalStateMgr.getCurrentState().getMetadataMgr().getOptionalMetadata(table.getCatalogName())
                .map(metadata -> metadata.analyzedStatisticsDescribe(table, version)).orElse(true);
    }

    // A scan predicate on a subfield path of an external table (s.a = 1) is estimated with the statistics collected
    // for the path, read the same way as for a path the scan projects (addSubFiledStatistics). Each path with
    // statistics is bound to a temporary column ref for the estimate, so conjuncts on the path refine its statistic
    // one after another as they do for a table column, and IS NULL / IN lists use it too. Paths without statistics
    // stay unknown. The temporary refs are removed from the estimated statistics afterwards.
    private SubfieldPredicate withPredicateSubfieldStatistics(Operator scan, Table table, ScalarOperator predicate,
                                                               Statistics statistics) {
        if (predicate == null || table.isNativeTableOrMaterializedView()) {
            return new SubfieldPredicate(predicate, statistics, List.of());
        }
        Map<SubfieldOperator, String> paths = Maps.newLinkedHashMap();
        for (SubfieldOperator subfield : Utils.collect(predicate, SubfieldOperator.class)) {
            String path = subfieldStatisticsPath(scan, subfield);
            if (path != null) {
                paths.putIfAbsent(subfield, path);
            }
        }
        // ask the connector only about a scan that filters on a path: most scans do not
        if (paths.isEmpty() || !analyzedStatisticsDescribeScan(scan, table)) {
            return new SubfieldPredicate(predicate, statistics, List.of());
        }
        List<SubfieldOperator> subfields = new ArrayList<>(paths.keySet());
        // without auto collection, a path's statistics are read only if an explicit ANALYZE collected them
        List<ColumnStatistic> pathStatistics = loadSubfieldStatistics(table, new ArrayList<>(paths.values()),
                Config.enable_external_subfield_statistics_auto_collection, statistics.getOutputRowCount());
        Map<SubfieldOperator, ColumnStatistic> known = Maps.newHashMap();
        Map<SubfieldOperator, ColumnRefOperator> refs = Maps.newHashMap();
        Statistics.Builder withPaths = Statistics.buildFrom(statistics);
        for (int i = 0; i < subfields.size(); i++) {
            ColumnStatistic pathStatistic = pathStatistics.get(i);
            if (pathStatistic.isUnknown()) {
                continue;
            }
            SubfieldOperator subfield = subfields.get(i);
            ColumnRefOperator ref = new ColumnRefOperator(SUBFIELD_STATISTICS_REF_ID_BASE + refs.size(),
                    subfield.getType(), paths.get(subfield), subfield.isNullable());
            known.put(subfield, pathStatistic);
            refs.put(subfield, ref);
            withPaths.addColumnStatistic(ref, pathStatistic);
        }
        if (refs.isEmpty()) {
            return new SubfieldPredicate(predicate, statistics, List.of());
        }
        ScalarOperator rewritten = predicate.accept(new BaseScalarOperatorShuttle() {
            @Override
            public ScalarOperator visitSubfield(SubfieldOperator operator, Void context) {
                ColumnRefOperator ref = refs.get(operator);
                return ref != null ? ref : super.visitSubfield(operator, context);
            }
        }, null);
        return new SubfieldPredicate(rewritten, withPaths.setSubfieldStatistics(known).build(),
                new ArrayList<>(refs.values()));
    }

    // Column ref ids of the temporary refs a subfield path's statistic is bound to during a scan predicate estimate;
    // well above any id a query's column refs take.
    private static final int SUBFIELD_STATISTICS_REF_ID_BASE = 1 << 30;

    private record SubfieldPredicate(ScalarOperator predicate, Statistics statistics,
                                     List<ColumnRefOperator> refs) {
    }

    // A path the scan both filters on and projects (select s.a ... where s.a > 10) leaves the scan with the path's
    // table statistics; narrow them by the conjuncts on that path alone, as a filtered column is narrowed. The row
    // count is already estimated from the whole predicate and is not touched.
    private static void narrowProjectedSubfieldStatistics(ScalarOperator predicate,
                                                          Map<ColumnRefOperator, SubfieldOperator> subfieldColumns,
                                                          double inputRowCount, Statistics.Builder statisticsBuilder) {
        if (predicate == null) {
            return;
        }
        List<ScalarOperator> conjuncts = Utils.extractConjuncts(predicate);
        Statistics projected = statisticsBuilder.build();
        for (Map.Entry<ColumnRefOperator, SubfieldOperator> entry : subfieldColumns.entrySet()) {
            ColumnRefOperator ref = entry.getKey();
            ColumnStatistic pathStatistic = projected.getColumnStatistic(ref);
            if (pathStatistic == null || pathStatistic.isUnknown()) {
                continue;
            }
            SubfieldOperator subfield = entry.getValue();
            BaseScalarOperatorShuttle toRef = new BaseScalarOperatorShuttle() {
                @Override
                public ScalarOperator visitSubfield(SubfieldOperator operator, Void context) {
                    return operator.equals(subfield) ? ref : super.visitSubfield(operator, context);
                }
            };
            ColumnRefSet onlyRef = new ColumnRefSet(ref.getId());
            List<ScalarOperator> onPath = conjuncts.stream()
                    .map(conjunct -> conjunct.accept(toRef, null))
                    .filter(conjunct -> conjunct.getUsedColumns().equals(onlyRef))
                    .collect(Collectors.toList());
            if (onPath.isEmpty()) {
                continue;
            }
            Statistics alone = Statistics.builder().setOutputRowCount(inputRowCount)
                    .addColumnStatistic(ref, pathStatistic).build();
            ColumnStatistic narrowed = PredicateStatisticsCalculator
                    .statisticsCalculate(Utils.compoundAnd(onPath), alone).getColumnStatistic(ref);
            if (narrowed != null) {
                double finalRows = statisticsBuilder.getOutputRowCount();
                if (!Double.isNaN(finalRows) && !Double.isNaN(narrowed.getDistinctValuesCount())) {
                    // other conjuncts or a LIMIT may leave fewer rows than the path's own predicate would keep
                    narrowed = ColumnStatistic.buildFrom(narrowed)
                            .setDistinctValuesCount(Math.min(narrowed.getDistinctValuesCount(),
                                    Math.max(1, finalRows))).build();
                }
                statisticsBuilder.addColumnStatistic(ref, narrowed);
            }
        }
    }

    private void addSubFiledStatistics(Operator node, Map<ColumnRefOperator, SubfieldOperator> subfieldColumns,
                                       double scanRows, Statistics.Builder statisticsBuilder) {
        if (!(node instanceof LogicalScanOperator) && !(node instanceof PhysicalScanOperator)) {
            return;
        }

        Table table = node.isLogical() ? ((LogicalScanOperator) node).getTable() :
                ((PhysicalScanOperator) node).getTable();

        boolean describes = analyzedStatisticsDescribeScan(node, table);
        List<Pair<String, ColumnRefOperator>> columnRefPairs = new ArrayList<>();
        for (Map.Entry<ColumnRefOperator, SubfieldOperator> entry : subfieldColumns.entrySet()) {
            String path = describes ? subfieldStatisticsPath(node, entry.getValue()) : null;
            if (path == null) {
                statisticsBuilder.addColumnStatistic(entry.getKey(), ColumnStatistic.unknown());
            } else {
                columnRefPairs.add(Pair.create(path, entry.getKey()));
            }
        }
        if (columnRefPairs.isEmpty()) {
            return;
        }
        List<String> columnNames = columnRefPairs.stream().map(p -> p.first).collect(Collectors.toList());
        // an external path is collected by the query trigger only with the automatic collection of subfield paths
        List<ColumnStatistic> columnStatisticList = loadSubfieldStatistics(table, columnNames,
                Config.enable_external_subfield_statistics_auto_collection, scanRows);
        for (int i = 0; i < columnNames.size(); ++i) {
            statisticsBuilder.addColumnStatistic(columnRefPairs.get(i).second, columnStatisticList.get(i));
        }
    }

    // The statistics of subfield paths (s.a) of a table, with their histograms, in the order of the paths.
    // mayTriggerAnalyze: whether a path without statistics may be collected by the query trigger. scanRows: the rows of
    // the scan, to which an external histogram collected under a scan cap is scaled, as for a column (NaN: unscaled).
    private List<ColumnStatistic> loadSubfieldStatistics(Table table, List<String> columnNames,
                                                         boolean mayTriggerAnalyze, double scanRows) {
        List<ColumnStatistic> columnStatisticList;
        Map<String, Histogram> histogramStatistics;
        if (table.isNativeTableOrMaterializedView()) {
            columnStatisticList = GlobalStateMgr.getCurrentState().getStatisticStorage().getColumnStatistics(table,
                    columnNames);
            histogramStatistics = GlobalStateMgr.getCurrentState().getStatisticStorage().getHistogramStatistics(table,
                    columnNames);
        } else {
            columnStatisticList = GlobalStateMgr.getCurrentState().getStatisticStorage().getConnectorTableStatistics(table,
                    columnNames, mayTriggerAnalyze
                            && optimizerContext.getOptimizerOptions().isQueryTriggerAnalyzeEnabled()).stream()
                    .map(ConnectorTableColumnStats::getColumnStatistic).collect(Collectors.toList());
            histogramStatistics = GlobalStateMgr.getCurrentState().getStatisticStorage().
                    getConnectorHistogramStatistics(table, columnNames);
        }
        List<ColumnStatistic> result = new ArrayList<>(columnNames.size());
        for (int i = 0; i < columnNames.size(); ++i) {
            Histogram histogram = histogramStatistics.get(columnNames.get(i));
            ColumnStatistic statistic = columnStatisticList.get(i);
            if (histogram != null && !table.isNativeTableOrMaterializedView()) {
                histogram = ScanStatsCombiner.histogramForRows(histogram, scanRows,
                        statistic.isUnknown() ? 0 : statistic.getNullsFraction());
            }
            result.add(histogram == null ? statistic : ColumnStatistic.buildFrom(statistic).setHistogram(histogram).build());
        }
        return result;
    }

    @Override
    public Void visitLogicalOlapScan(LogicalOlapScanOperator node, ExpressionContext context) {
        return computeOlapScanNode(node, context, node.getTable(), node.getSelectedPartitionId(),
                node.getColRefToColumnMetaMap());
    }

    @Override
    public Void visitPhysicalOlapScan(PhysicalOlapScanOperator node, ExpressionContext context) {
        return computeOlapScanNode(node, context, node.getTable(), node.getSelectedPartitionId(),
                node.getColRefToColumnMetaMap());
    }

    @Override
    public Void visitLogicalViewScan(LogicalViewScanOperator node, ExpressionContext context) {
        Statistics.Builder builder = Statistics.builder();
        List<ColumnRefOperator> requiredColumnRefs = Lists.newArrayList(node.getColRefToColumnMetaMap().keySet());
        for (int i = 0; i < requiredColumnRefs.size(); ++i) {
            builder.addColumnStatistic(requiredColumnRefs.get(i), ColumnStatistic.unknown());
        }
        // set output row count to max to make optimizer skip this plan
        builder.setOutputRowCount(POSITIVE_INFINITY);
        builder.setTableRowCountMayInaccurate(true);
        context.setStatistics(builder.build());
        return visitOperator(node, context);
    }

    @Override
    public Void visitLogicalTableFunctionTableScan(LogicalTableFunctionTableScanOperator node, ExpressionContext context) {
        return computeTableFunctionScanNode(node, context, node.getColRefToColumnMetaMap(),
                (TableFunctionTable) node.getTable());
    }

    private Void computeOlapScanNode(Operator node, ExpressionContext context, Table table,
                                     Collection<Long> selectedPartitionIds,
                                     Map<ColumnRefOperator, Column> colRefToColumnMetaMap) {
        Preconditions.checkState(context.arity() == 0);

        PredicateColumnsMgr.getInstance().recordScanColumns(colRefToColumnMetaMap, table, context.getOptExpression());
        PredicateColumnsMgr.getInstance()
                .recordPredicateColumns(node.getPredicate(), optimizerContext.getColumnRefFactory(),
                        context.getOptExpression());

        // 1. get table row count
        long tableRowCount = StatisticsCalcUtils.getTableRowCount(table, node, optimizerContext);
        // 2. get required columns statistics
        Statistics.Builder builder = StatisticsCalcUtils.estimateScanColumns(table, colRefToColumnMetaMap, optimizerContext);
        builder.setStatsSource(Statistics.StatsSource.ANALYZE);
        if (tableRowCount <= 1) {
            builder.setTableRowCountMayInaccurate(true);
        }
        // 3. get multi-column combined statistics according to required columns
        builder = StatisticsCalcUtils.estimateMultiColumnCombinedStats(table, builder, colRefToColumnMetaMap);

        // 4. deal with column statistics for partition prune
        OlapTable olapTable = (OlapTable) table;
        adjustPartitionColsStatistic(selectedPartitionIds, olapTable, builder, colRefToColumnMetaMap);
        builder.setOutputRowCount(tableRowCount);

        // 5. deal with predicate cardinality for list partition table
        boolean predicateEstimated =
                adjustPredicateCardinality(olapTable, selectedPartitionIds, node, colRefToColumnMetaMap, builder);

        // 6. deal with OlapScan which is generated by MV
        if (isRewrittenMvGE(node, table, context)) {
            adjustNestedMvStatistics(context.getGroupExpression().getGroup(), (MaterializedView) olapTable, builder);
            if (node.getProjection() != null) {
                builder.setShadowColumns(node.getProjection().getOutputColumns());
            }
        }
        context.setStatistics(builder.build());

        return visitOperator(node, context, predicateEstimated);
    }

    /**
     * For LIST partition table, we cannot use the table_rows * predicate_selectivity to estimate the output rows of
     * ScanOperator, since the predicate selectivity is calculated with the table-level NDV, which may not be able
     * to represent partition-level NDV.
     * So here we use SUM(partition_rows * partition predicate_selectivity)  to estimate output rows of ScanOperator
     *
     * @return whether the output rows now reflect the scan's whole predicate
     */
    private boolean adjustPredicateCardinality(OlapTable table,
                                               Collection<Long> partitions,
                                               Operator node,
                                               Map<ColumnRefOperator, Column> columnMap,
                                               Statistics.Builder statistics) {
        if (optimizerContext != null &&
                !optimizerContext.getSessionVariable().isEnablePartitionLevelCardinalityEstimation()) {
            return false;
        }
        if (node.getPredicate() == null) {
            return false;
        }
        PartitionInfo partitionInfo = table.getPartitionInfo();
        if (!partitionInfo.isListPartition() || CollectionUtils.isEmpty(partitions)) {
            return false;
        }
        ListPartitionInfo listPartitionInfo = (ListPartitionInfo) partitionInfo;
        long totalPartitions = listPartitionInfo.getPartitionIds(false).size();
        double selectedRatio = 1.0 * partitions.size() / totalPartitions;
        if (selectedRatio > 0.3 || partitions.size() > 128) {
            // if select most partitions, usually the table-level statistics is good enough
            return false;
        }

        ScalarOperator predicate = node.getPredicate();
        Map<Long, Statistics> partitionStatistics =
                StatisticsCalcUtils.getPartitionStatistics(node, table, columnMap, statistics);
        if (MapUtils.isEmpty(partitionStatistics)) {
            return false;
        }
        long tableRows = 0;

        // This block is reentrant. This is the first cardinality estimation of the scan node.
        // we need to ensure that the state of each predicate is reset before each entry.
        Utils.extractConjuncts(predicate).forEach(op -> op.setNotEvalEstimate(false));
        predicate = removePartitionPredicate(predicate, node, null);
        for (var entry : partitionStatistics.entrySet()) {
            Statistics partitionStat = estimateStatistics(ImmutableList.of(predicate), entry.getValue());
            long partitionSelectedRows = (long) partitionStat.getOutputRowCount();
            if (partitionStat.isTableRowCountMayInaccurate()) {
                return false;
            }
            tableRows += partitionSelectedRows;
        }
        // For scan node, there is no need to evaluate the predicate later. A predicate left as the shared
        // ConstantOperator.TRUE is not marked: the mark would stay on the singleton for every later query.
        if (!predicate.isConstantTrue()) {
            Utils.extractConjuncts(predicate).forEach(op -> op.setNotEvalEstimate(true));
        }
        // adjust output rows
        statistics.setOutputRowCount(tableRows);

        // adjust output column statistics if possible
        // The basic theory is, if selected partitions have similar NDV, we would assume that they are in the same
        // domain, so it's reasonable to use the average NDV to represent all of them.
        // And also,
        for (ColumnRefOperator column : columnMap.keySet()) {
            List<ColumnStatistic> partitionStats = partitionStatistics.values().stream()
                    .map(x -> x.getColumnStatistic(column))
                    .collect(Collectors.toList());
            if (CollectionUtils.isEmpty(partitionStats) || partitionStats.stream().anyMatch(Objects::isNull)) {
                return true;
            }
            double avgDistinctCount = partitionStats.stream()
                    .mapToDouble(ColumnStatistic::getDistinctValuesCount)
                    .average().getAsDouble();
            boolean hasSimilarNDV = partitionStats.stream()
                    .allMatch(x -> withinDelta(x.getDistinctValuesCount(), avgDistinctCount, 0.1));
            if (hasSimilarNDV) {
                ColumnStatistic tableStats = statistics.getColumnStatistics(column);
                ColumnStatistic newStats = buildFrom(tableStats).setDistinctValuesCount(avgDistinctCount).build();
                statistics.addColumnStatistic(column, newStats);
            }
        }

        if (partitionStatistics.size() == 1) {
            Statistics partitionStats = partitionStatistics.values().iterator().next();
            columnMap.keySet().forEach(column ->
                    statistics.addColumnStatistic(column, partitionStats.getColumnStatistic(column)));
        }

        return true;
    }

    private boolean withinDelta(double a, double b, double ratio) {
        double delta = Math.abs(a - b);
        double actualRatio = Math.max(delta / a, delta / b);
        return actualRatio <= ratio;
    }

    private void adjustNestedMvStatistics(Group group, MaterializedView mv, Statistics.Builder builder) {
        for (Map.Entry<Long, List<Long>> entry : group.getRelatedMvs().entrySet()) {
            if (entry.getValue().contains(mv.getId())) {
                // mv is a nested mv based on entry.getKey
                Optional<Statistics> baseStatistics = group.getMvStatistics(entry.getKey());
                // for single table mv, nested mv's statistics will be more accurate
                if (baseStatistics.isPresent()
                        && mv.getBaseTableInfos() != null
                        && mv.getBaseTableInfos().size() == 1
                        && !builder.getTableRowCountMayInaccurate()) {
                    // update based mv output row count to nested mv
                    Statistics.Builder baseBuilder = Statistics.buildFrom(baseStatistics.get());
                    baseBuilder.setOutputRowCount(builder.getOutputRowCount());
                    group.setMvStatistics(entry.getKey(), baseBuilder.build());
                }
            }
        }
    }

    private boolean isRewrittenMvGE(Operator node, Table table, ExpressionContext context) {
        return table.isMaterializedView()
                && node instanceof LogicalOlapScanOperator
                && context.getGroupExpression() != null
                && context.getGroupExpression().hasAppliedMVRules();
    }

    @Override
    public Void visitLogicalIcebergScan(LogicalIcebergScanOperator node, ExpressionContext context) {
        return computeIcebergScanNode(node, context, node.getTable(), node.getColRefToColumnMetaMap());
    }

    @Override
    public Void visitPhysicalIcebergScan(PhysicalIcebergScanOperator node, ExpressionContext context) {
        return computeIcebergScanNode(node, context, node.getTable(), node.getColRefToColumnMetaMap());
    }

    @Override
    public Void visitLogicalIcebergEqualityDeleteScan(LogicalIcebergEqualityDeleteScanOperator node, ExpressionContext context) {
        return computeIcebergEqualityDeleteScanNode(node, context, node.getTable(), node.getColRefToColumnMetaMap());
    }

    @Override
    public Void visitPhysicalIcebergEqualityDeleteScan(PhysicalIcebergEqualityDeleteScanOperator node,
                                                       ExpressionContext context) {
        return computeIcebergEqualityDeleteScanNode(node, context, node.getTable(), node.getColRefToColumnMetaMap());
    }

    private Void computeIcebergEqualityDeleteScanNode(Operator node, ExpressionContext context, Table table,
                                                      Map<ColumnRefOperator, Column> colRefToColumnMetaMap) {
        context.setStatistics(StatisticsUtils.buildDefaultStatistics(colRefToColumnMetaMap.keySet()));
        return visitOperator(node, context);
    }

    private Void computeIcebergScanNode(Operator node, ExpressionContext context, Table table,
                                        Map<ColumnRefOperator, Column> colRefToColumnMetaMap) {
        String catalogName = table.getCatalogName();
        TvrVersionRange version;
        IcebergMORParams icebergMORParams;
        if (node.isLogical()) {
            version = ((LogicalIcebergScanOperator) node).getTvrVersionRange();
            icebergMORParams = ((LogicalIcebergScanOperator) node).getMORParam();
        } else {
            version = ((PhysicalIcebergScanOperator) node).getTvrVersionRange();
            icebergMORParams = ((PhysicalIcebergScanOperator) node).getMORParams();
        }

        Statistics statistics;
        if (icebergMORParams == IcebergMORParams.EMPTY || icebergMORParams == IcebergMORParams.DATA_FILE_WITHOUT_EQ_DELETE) {
            statistics = GlobalStateMgr.getCurrentState().getMetadataMgr().getTableStatistics(
                    optimizerContext, catalogName, table, colRefToColumnMetaMap, null,
                    ScanStatisticsPredicates.estimated(table, node.getPredicate()), node.getLimit(), version);
        } else {
            statistics = StatisticsUtils.buildDefaultStatistics(colRefToColumnMetaMap.keySet());
        }

        context.setStatistics(statistics);
        if (node.isLogical()) {
            boolean hasUnknownColumns = statistics.getColumnStatistics().values().stream()
                    .anyMatch(ColumnStatistic::isUnknown);
            ((LogicalIcebergScanOperator) node).setHasUnknownColumn(hasUnknownColumns);
        }

        return visitOperator(node, context);
    }

    @Override
    public Void visitLogicalDeltaLakeScan(LogicalDeltaLakeScanOperator node, ExpressionContext context) {
        return computeDeltaLakeScanNode(node, context, node.getTable(), node.getColRefToColumnMetaMap());
    }

    @Override
    public Void visitPhysicalDeltaLakeScan(PhysicalDeltaLakeScanOperator node, ExpressionContext context) {
        return computeDeltaLakeScanNode(node, context, node.getTable(), node.getColRefToColumnMetaMap());
    }

    private Void computeDeltaLakeScanNode(Operator node, ExpressionContext context, Table table,
                                          Map<ColumnRefOperator, Column> columnRefOperatorColumnMap) {
        String catalogName = table.getCatalogName();
        Statistics stats = GlobalStateMgr.getCurrentState().getMetadataMgr().getTableStatistics(
                optimizerContext, catalogName, table, columnRefOperatorColumnMap, null,
                ScanStatisticsPredicates.estimated(table, node.getPredicate()), node.getLimit(),
                TvrTableSnapshot.empty());
        context.setStatistics(stats);

        if (node.isLogical()) {
            boolean hasUnknownColumns = stats.getColumnStatistics().values().stream()
                    .anyMatch(ColumnStatistic::isUnknown);
            ((LogicalDeltaLakeScanOperator) node).setHasUnknownColumn(hasUnknownColumns);
        }

        return visitOperator(node, context);
    }

    @Override
    public Void visitLogicalMetadataScan(LogicalMetadataScanOperator node, ExpressionContext context) {
        return computeMetadataScanNode(node, context, node.getColRefToColumnMetaMap());
    }

    @Override
    public Void visitPhysicalMetadataScan(PhysicalMetadataScanOperator node, ExpressionContext context) {
        return computeMetadataScanNode(node, context, node.getColRefToColumnMetaMap());
    }

    private Void computeMetadataScanNode(Operator node, ExpressionContext context,
                                         Map<ColumnRefOperator, Column> columnRefOperatorColumnMap) {
        Statistics.Builder builder = Statistics.builder();
        for (ColumnRefOperator columnRefOperator : columnRefOperatorColumnMap.keySet()) {
            builder.addColumnStatistic(columnRefOperator, ColumnStatistic.unknown());
        }

        builder.setOutputRowCount(1);
        context.setStatistics(builder.build());

        return visitOperator(node, context);
    }

    @Override
    public Void visitLogicalFileScan(LogicalFileScanOperator node, ExpressionContext context) {
        return computeFileScanNode(node, context, node.getColRefToColumnMetaMap(), (FileTable) node.getTable());
    }

    @Override
    public Void visitPhysicalFileScan(PhysicalFileScanOperator node, ExpressionContext context) {
        return computeFileScanNode(node, context, node.getColRefToColumnMetaMap(), (FileTable) node.getTable());
    }

    private Void computeFileScanNode(Operator node, ExpressionContext context,
                                     Map<ColumnRefOperator, Column> columnRefOperatorColumnMap,
                                     FileTable fileTable) {
        Statistics.Builder builder = Statistics.builder();
        for (ColumnRefOperator columnRefOperator : columnRefOperatorColumnMap.keySet()) {
            builder.addColumnStatistic(columnRefOperator, ColumnStatistic.unknown());
        }
        builder.setOutputRowCount(estimateFileScanRowCount(fileTable));
        context.setStatistics(builder.build());

        return visitOperator(node, context);
    }

    private long estimateFileScanRowCount(FileTable fileTable) {
        try {
            // Use getFileDescsFromHdfs() — we only need file sizes, not text-format metadata.
            List<RemoteFileDesc> fileDescs = fileTable.getFileDescsFromHdfs();
            long totalBytes = fileDescs.stream().mapToLong(RemoteFileDesc::getLength).sum();
            return RowCountEstimator.estimate(totalBytes, fileTable.getBaseSchema(), fileTable.getFileFormat());
        } catch (Exception e) {
            LOG.warn("Failed to estimate row count for FileTable [{}], fallback to default", fileTable.getName(), e);
            return Config.default_statistics_output_row_count;
        }
    }

    private Void computeTableFunctionScanNode(Operator node, ExpressionContext context,
                                              Map<ColumnRefOperator, Column> columnRefOperatorColumnMap,
                                              TableFunctionTable table) {
        Statistics.Builder builder = Statistics.builder();
        for (ColumnRefOperator columnRefOperator : columnRefOperatorColumnMap.keySet()) {
            builder.addColumnStatistic(columnRefOperator, ColumnStatistic.unknown());
        }
        builder.setOutputRowCount(estimateTableFunctionScanRowCount(table));
        context.setStatistics(builder.build());
        return visitOperator(node, context);
    }

    private long estimateTableFunctionScanRowCount(TableFunctionTable table) {
        try {
            List<TBrokerFileStatus> fileStatuses = table.loadFileList();
            if (fileStatuses == null || fileStatuses.isEmpty()) {
                return Config.default_statistics_output_row_count;
            }
            long totalBytes = fileStatuses.stream().mapToLong(f -> f.size).sum();

            // When the user explicitly provides a "schema" property, the declared columns are
            // a user-chosen subset and may not reflect the full file layout — so the schema-based
            // row-size estimate would be too small and would wildly overestimate the row count.
            // Pass an empty column list so RowCountEstimator falls back to the config default bytes/row.
            if (table.getProperties().containsKey(TableFunctionTable.PROPERTY_SCHEMA)) {
                return RowCountEstimator.estimate(totalBytes, Collections.emptyList(), (HiveStorageFormat) null);
            }

            // CSV is stored as TEXTFILE in HiveStorageFormat; map it explicitly so the
            // row-format compression factor (1.5) is applied rather than falling back to
            // connector_row_size_estimate_bytes.
            String fmt = table.getFormat();
            HiveStorageFormat format = "csv".equalsIgnoreCase(fmt)
                    ? HiveStorageFormat.TEXTFILE : HiveStorageFormat.get(fmt);
            return RowCountEstimator.estimate(totalBytes, table.getBaseSchema(), format);
        } catch (Exception e) {
            LOG.warn("Failed to estimate row count for TableFunctionTable [{}], fallback to default",
                    table.getName(), e);
            return Config.default_statistics_output_row_count;
        }
    }

    @Override
    public Void visitLogicalPaimonScan(LogicalPaimonScanOperator node, ExpressionContext context) {
        return computePaimonScanNode(node, context, node.getTable(),
                node.getColRefToColumnMetaMap(), node.getTvrVersionRange());
    }

    @Override
    public Void visitPhysicalPaimonScan(PhysicalPaimonScanOperator node, ExpressionContext context) {
        return computePaimonScanNode(node, context, node.getTable(),
                node.getColRefToColumnMetaMap(), TvrTableSnapshot.empty());
    }

    private Void computePaimonScanNode(Operator node, ExpressionContext context, Table table,
                                       Map<ColumnRefOperator, Column> columnRefOperatorColumnMap,
                                       TvrVersionRange tvrVersionRange) {
        String catalogName = table.getCatalogName();
        // the statistics predicate (function predicates replaced by their preimages), the one the estimate of
        // the remaining conjuncts uses too
        Statistics stats = GlobalStateMgr.getCurrentState().getMetadataMgr().getTableStatistics(
                optimizerContext, catalogName, table, columnRefOperatorColumnMap, null,
                ScanStatisticsPredicates.estimated(table, node.getPredicate()), node.getLimit(), tvrVersionRange);
        context.setStatistics(stats);
        if (node.isLogical()) {
            boolean hasUnknownColumns = stats.getColumnStatistics().values().stream()
                    .anyMatch(ColumnStatistic::isUnknown);
            ((LogicalPaimonScanOperator) node).setHasUnknownColumn(hasUnknownColumns);
        }

        return visitOperator(node, context);
    }

    @Override
    public Void visitLogicalOdpsScan(LogicalOdpsScanOperator node, ExpressionContext context) {
        return computeOdpsScanNode(node, context, node.getTable(), node.getColRefToColumnMetaMap());
    }

    @Override
    public Void visitPhysicalOdpsScan(PhysicalOdpsScanOperator node, ExpressionContext context) {
        return computeOdpsScanNode(node, context, node.getTable(), node.getColRefToColumnMetaMap());
    }

    private Void computeOdpsScanNode(Operator node, ExpressionContext context, Table table,
                                     Map<ColumnRefOperator, Column> columnRefOperatorColumnMap) {
        String catalogName = table.getCatalogName();
        Statistics stats = GlobalStateMgr.getCurrentState().getMetadataMgr().getTableStatistics(
                optimizerContext, catalogName, table, columnRefOperatorColumnMap, null, node.getPredicate());
        context.setStatistics(stats);
        return visitOperator(node, context);
    }

    @Override
    public Void visitLogicalKuduScan(LogicalKuduScanOperator node, ExpressionContext context) {
        return computeKuduScanNode(node, context, node.getTable(), node.getColRefToColumnMetaMap());
    }

    @Override
    public Void visitPhysicalKuduScan(PhysicalKuduScanOperator node, ExpressionContext context) {
        return computeKuduScanNode(node, context, node.getTable(), node.getColRefToColumnMetaMap());
    }

    private Void computeKuduScanNode(Operator node, ExpressionContext context, Table table,
                                      Map<ColumnRefOperator, Column> columnRefOperatorColumnMap) {
        long rowCount = Config.default_statistics_output_row_count;
        Statistics.StatsSource source = Statistics.StatsSource.NONE;
        try {
            Statistics connectorStats = GlobalStateMgr.getCurrentState().getMetadataMgr().getTableStatistics(
                    optimizerContext, table.getCatalogName(), table, columnRefOperatorColumnMap,
                    Collections.emptyList(), null);
            if (connectorStats != null) {
                rowCount = (long) connectorStats.getOutputRowCount();
                source = connectorStats.getStatsSource();
            }
        } catch (Exception e) {
            LOG.warn("Failed to get Kudu table statistics for {}: {}", table.getName(), e.getMessage());
        }
        return computeNormalExternalTableScanNode(node, context, table, columnRefOperatorColumnMap, rowCount, source);
    }

    @Override
    public Void visitLogicalLanceScan(LogicalLanceScanOperator node, ExpressionContext context) {
        return computeLanceScanNode(node, context, node.getTable(), node.getColRefToColumnMetaMap());
    }

    @Override
    public Void visitPhysicalLanceScan(PhysicalLanceScanOperator node, ExpressionContext context) {
        return computeLanceScanNode(node, context, node.getTable(), node.getColRefToColumnMetaMap());
    }

    private Void computeLanceScanNode(Operator node, ExpressionContext context, Table table,
                                      Map<ColumnRefOperator, Column> columnRefOperatorColumnMap) {
        Statistics stats = GlobalStateMgr.getCurrentState().getMetadataMgr().getTableStatistics(
                optimizerContext, table.getCatalogName(), table, columnRefOperatorColumnMap, null,
                node.getPredicate(), -1, TvrTableSnapshot.empty());
        context.setStatistics(stats);

        return visitOperator(node, context);
    }

    @Override
    public Void visitLogicalFlussScan(LogicalFlussScanOperator node, ExpressionContext context) {
        return computeFlussScanNode(node, context, node.getTable(), node.getColRefToColumnMetaMap());
    }

    @Override
    public Void visitPhysicalFlussScan(PhysicalFlussScanOperator node, ExpressionContext context) {
        return computeFlussScanNode(node, context, node.getTable(), node.getColRefToColumnMetaMap());
    }

    private Void computeFlussScanNode(Operator node, ExpressionContext context, Table table,
                                      Map<ColumnRefOperator, Column> columnRefOperatorColumnMap) {
        String catalogName = table.getCatalogName();
        Statistics stats = GlobalStateMgr.getCurrentState().getMetadataMgr().getTableStatistics(
                optimizerContext, catalogName, table, columnRefOperatorColumnMap, null,
                node.getPredicate(), node.getLimit(), TvrTableSnapshot.empty());
        context.setStatistics(stats);
        if (node.isLogical()) {
            boolean hasUnknownColumns = stats.getColumnStatistics().values().stream()
                    .anyMatch(ColumnStatistic::isUnknown);
            ((LogicalFlussScanOperator) node).setHasUnknownColumn(hasUnknownColumns);
        }

        return visitOperator(node, context);
    }

    public Void visitLogicalHudiScan(LogicalHudiScanOperator node, ExpressionContext context) {
        return computeHMSTableScanNode(node, context, node.getTable(), node.getColRefToColumnMetaMap());
    }

    @Override
    public Void visitPhysicalHudiScan(PhysicalHudiScanOperator node, ExpressionContext context) {
        return computeHMSTableScanNode(node, context, node.getTable(), node.getColRefToColumnMetaMap());
    }

    @Override
    public Void visitLogicalHiveScan(LogicalHiveScanOperator node, ExpressionContext context) {
        return computeHMSTableScanNode(node, context, node.getTable(), node.getColRefToColumnMetaMap());
    }

    @Override
    public Void visitPhysicalHiveScan(PhysicalHiveScanOperator node, ExpressionContext context) {
        return computeHMSTableScanNode(node, context, node.getTable(), node.getColRefToColumnMetaMap());
    }

    public Void computeHMSTableScanNode(Operator node, ExpressionContext context, Table table,
                                        Map<ColumnRefOperator, Column> colRefToColumnMetaMap) {
        Preconditions.checkState(context.arity() == 0);

        ScanOperatorPredicates predicates;
        try {
            if (node.isLogical()) {
                predicates = ((LogicalScanOperator) node).getScanOperatorPredicates();
            } else {
                predicates = ((PhysicalScanOperator) node).getScanOperatorPredicates();
            }
            // The metadata statistics count the rows of the partitions whose keys they are given. A logical scan gives
            // them the partitions it keeps only when those are exactly the ones of the conjuncts it reports as applied
            // (ScanAppliedConjuncts#prunedPartitions). Otherwise it gives them no keys and they decline: counting every
            // partition instead could list and read the whole table while planning. The default statistics then apply
            // nothing, and the optimizer estimates the predicate. A physical scan keeps its legacy estimate over the
            // partitions it keeps.
            List<ScalarOperator> keptByApplied = node.isLogical() && predicates.hasPrunedPartition()
                    ? ScanAppliedConjuncts.prunedPartitions((LogicalScanOperator) node, node.getPredicate()) : List.of();
            boolean countKept = predicates.hasPrunedPartition() && keptByApplied != null;
            List<PartitionKey> partitionKeys = countKept ? predicates.getSelectedPartitionKeys()
                    : keptByApplied == null ? null : PartitionUtil.getPartitionKeys(table);
            // A logical scan requests its statistics with the predicate the optimizer estimates (with the ranges
            // derived only to prune left out), so a source does not count with a conjunct the optimizer estimates
            // again (ScanStatisticsPredicates#estimated).
            ScalarOperator statisticsPredicate = node.isLogical()
                    ? ScanStatisticsPredicates.estimated(table, node.getPredicate()) : node.getPredicate();

            String catalogName = (table).getCatalogName();
            // The predicate is applied by visitOperator below. The metadata statistics count the selected partitions
            // and ignore it; ANALYZE statistics apply its partition conjuncts from the per-partition rows when they
            // can, and leave them out of that selectivity (ScanAppliedConjuncts).
            Statistics statistics = GlobalStateMgr.getCurrentState().getMetadataMgr().getTableStatistics(
                    optimizerContext, catalogName, table, colRefToColumnMetaMap, partitionKeys, statisticsPredicate);
            // The metadata statistics count the rows of the partitions whose keys they were given: report the
            // conjuncts the pruner kept those partitions by, which their row count therefore includes.
            if (node.isLogical() && statistics.getStatsSource().isTableMetadataRowCount()
                    && !statistics.hasReportedAppliedConjuncts()) {
                statistics = Statistics.buildFrom(statistics)
                        .setAppliedConjuncts(countKept ? keptByApplied : List.of()).build();
            }
            context.setStatistics(statistics);

            if (node.isLogical()) {
                boolean hasUnknownColumns = statistics.getColumnStatistics().values().stream()
                        .anyMatch(ColumnStatistic::isUnknown);
                if (node instanceof LogicalHiveScanOperator) {
                    ((LogicalHiveScanOperator) node).setHasUnknownColumn(hasUnknownColumns);
                } else if (node instanceof LogicalHudiScanOperator) {
                    ((LogicalHudiScanOperator) node).setHasUnknownColumn(hasUnknownColumns);
                }
            }

            return visitOperator(node, context);
        } catch (AnalysisException e) {
            LOG.warn("compute hive table row count failed : " + e);
            throw new StarRocksPlannerException(e.getMessage(), ErrorType.INTERNAL_ERROR);
        }
    }

    private Void computeNormalExternalTableScanNode(Operator node, ExpressionContext context, Table table,
                                                    Map<ColumnRefOperator, Column> colRefToColumnMetaMap,
                                                    long outputRowCount) {
        return computeNormalExternalTableScanNode(node, context, table, colRefToColumnMetaMap, outputRowCount,
                Statistics.StatsSource.NONE);
    }

    private Void computeNormalExternalTableScanNode(Operator node, ExpressionContext context, Table table,
                                                    Map<ColumnRefOperator, Column> colRefToColumnMetaMap,
                                                    long outputRowCount, Statistics.StatsSource statsSource) {
        Statistics.Builder builder = StatisticsCalcUtils.estimateScanColumns(table, colRefToColumnMetaMap, optimizerContext);
        builder.setOutputRowCount(outputRowCount);
        builder.setStatsSource(statsSource);

        context.setStatistics(builder.build());
        return visitOperator(node, context);
    }

    private long estimateBenchmarkRowCount(Table table) {
        Preconditions.checkState(table instanceof BenchmarkTable, "Not a benchmark table: %s", table.getType());
        BenchmarkTable benchmarkTable = (BenchmarkTable) table;
        RowCountEstimate estimate =
                BenchmarkRowCountCalculator.estimateRowCount(benchmarkTable.getCatalogDBName(), benchmarkTable.getName(),
                        benchmarkTable.getScaleFactor());
        if (!estimate.isKnown()) {
            return Config.default_statistics_output_row_count;
        }
        return estimate.getRowCount();
    }

    @Override
    public Void visitLogicalMysqlScan(LogicalMysqlScanOperator node, ExpressionContext context) {
        return computeNormalExternalTableScanNode(node, context, node.getTable(), node.getColRefToColumnMetaMap(),
                Config.default_statistics_output_row_count);
    }

    @Override
    public Void visitPhysicalMysqlScan(PhysicalMysqlScanOperator node, ExpressionContext context) {
        return computeNormalExternalTableScanNode(node, context, node.getTable(), node.getColRefToColumnMetaMap(),
                Config.default_statistics_output_row_count);
    }

    @Override
    public Void visitLogicalBenchmarkScan(LogicalBenchmarkScanOperator node, ExpressionContext context) {
        return computeNormalExternalTableScanNode(node, context, node.getTable(), node.getColRefToColumnMetaMap(),
                estimateBenchmarkRowCount(node.getTable()));
    }

    @Override
    public Void visitPhysicalBenchmarkScan(PhysicalBenchmarkScanOperator node, ExpressionContext context) {
        return computeNormalExternalTableScanNode(node, context, node.getTable(), node.getColRefToColumnMetaMap(),
                estimateBenchmarkRowCount(node.getTable()));
    }

    @Override
    public Void visitLogicalEsScan(LogicalEsScanOperator node, ExpressionContext context) {
        return computeEsScanNode(node, context, node.getTable(), node.getColRefToColumnMetaMap());
    }

    @Override
    public Void visitPhysicalEsScan(PhysicalEsScanOperator node, ExpressionContext context) {
        return computeEsScanNode(node, context, node.getTable(), node.getColRefToColumnMetaMap());
    }

    private Void computeEsScanNode(Operator node, ExpressionContext context, Table table,
                                    Map<ColumnRefOperator, Column> colRefToColumnMetaMap) {
        long rowCount = Config.default_statistics_output_row_count;
        Statistics.StatsSource source = Statistics.StatsSource.NONE;
        try {
            Statistics connectorStats = GlobalStateMgr.getCurrentState().getMetadataMgr().getTableStatistics(
                    optimizerContext, table.getCatalogName(), table, colRefToColumnMetaMap,
                    Collections.emptyList(), null);
            if (connectorStats != null) {
                double cnt = connectorStats.getOutputRowCount();
                source = connectorStats.getStatsSource();
                if (!Double.isNaN(cnt) && cnt > 0) {
                    rowCount = (long) cnt;
                }
            }
        } catch (Exception e) {
            LOG.warn("Failed to get ES table statistics for {}: {}", table.getName(), e.getMessage());
        }
        return computeNormalExternalTableScanNode(node, context, table, colRefToColumnMetaMap, rowCount, source);
    }

    @Override
    public Void visitLogicalSchemaScan(LogicalSchemaScanOperator node, ExpressionContext context) {
        Table table = node.getTable();
        Statistics.Builder builder = StatisticsCalcUtils.estimateScanColumns(table,
                node.getColRefToColumnMetaMap(), optimizerContext);
        builder.setOutputRowCount(1);

        context.setStatistics(builder.build());
        return visitOperator(node, context);
    }

    @Override
    public Void visitPhysicalSchemaScan(PhysicalSchemaScanOperator node, ExpressionContext context) {
        Table table = node.getTable();
        Statistics.Builder builder = StatisticsCalcUtils.estimateScanColumns(table,
                node.getColRefToColumnMetaMap(), optimizerContext);
        builder.setOutputRowCount(1);

        context.setStatistics(builder.build());
        return visitOperator(node, context);
    }

    @Override
    public Void visitLogicalMetaScan(LogicalMetaScanOperator node, ExpressionContext context) {
        Statistics.Builder builder = StatisticsCalcUtils.estimateScanColumns(node.getTable(),
                node.getColRefToColumnMetaMap(), optimizerContext);
        builder.setOutputRowCount(node.getAggColumnIdToColumns().size());

        context.setStatistics(builder.build());
        return visitOperator(node, context);
    }

    @Override
    public Void visitPhysicalMetaScan(PhysicalMetaScanOperator node, ExpressionContext context) {
        Statistics.Builder builder = StatisticsCalcUtils.estimateScanColumns(node.getTable(),
                node.getColRefToColumnMetaMap(), optimizerContext);
        builder.setOutputRowCount(node.getAggColumnIdToColumns().size());

        context.setStatistics(builder.build());
        return visitOperator(node, context);
    }

    @Override
    public Void visitLogicalCacheStatsScan(LogicalCacheStatsScanOperator node, ExpressionContext context) {
        Statistics.Builder builder = Statistics.builder();
        for (ColumnRefOperator columnRefOperator : node.getColRefToColumnMetaMap().keySet()) {
            builder.addColumnStatistic(columnRefOperator, ColumnStatistic.unknown());
        }
        builder.setOutputRowCount(1);
        context.setStatistics(builder.build());
        return visitOperator(node, context);
    }

    @Override
    public Void visitLogicalJDBCScan(LogicalJDBCScanOperator node, ExpressionContext context) {
        return computeJDBCScanNode(node, context, node.getTable(), node.getColRefToColumnMetaMap());
    }

    @Override
    public Void visitPhysicalJDBCScan(PhysicalJDBCScanOperator node, ExpressionContext context) {
        return computeJDBCScanNode(node, context, node.getTable(), node.getColRefToColumnMetaMap());
    }

    private Void computeJDBCScanNode(Operator node, ExpressionContext context, Table table,
                                      Map<ColumnRefOperator, Column> colRefToColumnMetaMap) {
        long rowCount = Config.default_statistics_output_row_count;
        Statistics.StatsSource source = Statistics.StatsSource.NONE;
        try {
            String catalogName = table.getCatalogName();
            Statistics connectorStats = GlobalStateMgr.getCurrentState().getMetadataMgr().getTableStatistics(
                    optimizerContext, catalogName, table, colRefToColumnMetaMap, null, null);
            if (connectorStats != null) {
                rowCount = (long) connectorStats.getOutputRowCount();
                source = connectorStats.getStatsSource();
            }
        } catch (Exception e) {
            LOG.warn("Failed to get JDBC table statistics for {}: {}", table.getName(), e.getMessage());
        }
        return computeNormalExternalTableScanNode(node, context, table, colRefToColumnMetaMap, rowCount, source);
    }

    /**
     * At present, we only have table-level statistics. When partition prune occurs,
     * the statistics of the Partition column need to be adjusted to avoid subsequent estimation errors.
     * return new partition column statistics or else null
     */
    private void adjustPartitionColsStatistic(Collection<Long> selectedPartitionId, OlapTable olapTable,
                                              Statistics.Builder builder,
                                              Map<ColumnRefOperator, Column> colRefToColumnMetaMap) {
        if (CollectionUtils.isEmpty(selectedPartitionId)) {
            return;
        }

        Map<String, ColumnRefOperator> colNameMap = Maps.newHashMap();
        colRefToColumnMetaMap.entrySet().stream().forEach(e -> colNameMap.put(e.getValue().getName(), e.getKey()));
        // It might contain null value, if some partition columns are not referenced in the scan
        List<ColumnRefOperator> partitionCols =
                olapTable.getPartitionColumnNames().stream()
                        .map(colNameMap::get)
                        .collect(Collectors.toList());
        PartitionInfo partitionInfo = olapTable.getPartitionInfo();
        if (partitionInfo instanceof RangePartitionInfo) {
            if (partitionCols.size() != 1 || partitionCols.stream().anyMatch(Objects::isNull)) {
                return;
            }
            if (optimizerContext.getDumpInfo() != null) {
                optimizerContext.getDumpInfo().addTableStatistics(olapTable,
                        partitionCols.get(0).getName(),
                        builder.getColumnStatistics(partitionCols.get(0)));
            }
            RangePartitionInfo rangePartitionInfo = (RangePartitionInfo) partitionInfo;
            List<Map.Entry<Long, Range<PartitionKey>>> rangeList = null;
            try {
                rangeList = rangePartitionInfo.getSortedRangeMap(new HashSet<>(selectedPartitionId));
            } catch (AnalysisException e) {
                LOG.warn("get sorted range partition failed, msg : " + e.getMessage());
            }
            if (CollectionUtils.isEmpty(rangeList)) {
                return;
            }
            Map.Entry<Long, Range<PartitionKey>> firstKey = rangeList.get(0);
            Map.Entry<Long, Range<PartitionKey>> lastKey = rangeList.get(rangeList.size() - 1);

            LiteralExpr minLiteral = firstKey.getValue().lowerEndpoint().getKeys().get(0);
            LiteralExpr maxLiteral = lastKey.getValue().upperEndpoint().getKeys().get(0);
            double min;
            double max;
            if (minLiteral instanceof DateLiteral) {
                DateLiteral minDateLiteral = (DateLiteral) minLiteral;
                DateLiteral maxDateLiteral;
                maxDateLiteral = maxLiteral instanceof MaxLiteral ? new DateLiteral(DateType.DATE, true) :
                        (DateLiteral) maxLiteral;
                min = Utils.getLongFromDateTime(minDateLiteral.toLocalDateTime());
                max = Utils.getLongFromDateTime(maxDateLiteral.toLocalDateTime());
            } else {
                min = firstKey.getValue().lowerEndpoint().getKeys().get(0).getDoubleValue();
                max = lastKey.getValue().upperEndpoint().getKeys().get(0).getDoubleValue();
            }

            int selectedPartitionsSize = selectedPartitionId.size();
            int allNoEmptyPartitionsSize = (int) olapTable.getPartitions().stream().filter(Partition::hasData).count();
            double distinctValues =
                    builder.getColumnStatistics(partitionCols.get(0)).getDistinctValuesCount() * 1.0 * selectedPartitionsSize /
                            allNoEmptyPartitionsSize;
            ColumnStatistic columnStatistic = ColumnStatistic.buildFrom(builder.getColumnStatistics(partitionCols.get(0)))
                    .setMinValue(min).setMaxValue(max).setDistinctValuesCount(max(distinctValues, 1)).build();
            builder.addColumnStatistic(partitionCols.get(0), columnStatistic);
        } else if (partitionInfo instanceof ListPartitionInfo) {
            ListPartitionInfo listPartitionInfo = (ListPartitionInfo) partitionInfo;
            for (int i = 0; i < partitionCols.size(); i++) {
                ColumnRefOperator columnRef = partitionCols.get(i);
                // For multi-column list partition, pruning on any column should adjust the statistics
                if (columnRef == null) {
                    continue;
                }
                if (optimizerContext.getDumpInfo() != null) {
                    optimizerContext.getDumpInfo().addTableStatistics(olapTable,
                            partitionCols.get(i).getName(),
                            builder.getColumnStatistics(partitionCols.get(i)));
                }
                long ndv = extractDistinctPartitionValues(listPartitionInfo, selectedPartitionId, i);
                ColumnStatistic columnStatistic = ColumnStatistic.buildFrom(builder.getColumnStatistics(columnRef))
                        .setDistinctValuesCount(ndv).build();
                builder.addColumnStatistic(columnRef, columnStatistic);
            }
        }
    }

    @Override
    public Void visitLogicalProject(LogicalProjectOperator node, ExpressionContext context) {
        return computeProjectNode(context, Collections.emptyMap(), node.getColumnRefMap());
    }

    @Override
    public Void visitLogicalAIProject(LogicalAIProjectOperator node, ExpressionContext context) {
        return computeProjectNode(context, node.getCommonSubOperatorMap(), node.getColumnRefMap());
    }

    @Override
    public Void visitPhysicalProject(PhysicalProjectOperator node, ExpressionContext context) {
        return computeProjectNode(context, Collections.emptyMap(), node.getColumnRefMap());
    }

    @Override
    public Void visitPhysicalAIProject(PhysicalAIProjectOperator node, ExpressionContext context) {
        return computeProjectNode(context, node.getCommonSubOperatorMap(), node.getColumnRefMap());
    }

    private Void computeProjectNode(ExpressionContext context,
                                    Map<ColumnRefOperator, ScalarOperator> commonSubOperatorMap,
                                    Map<ColumnRefOperator, ScalarOperator> columnRefMap) {
        Preconditions.checkState(context.arity() == 1);

        Statistics.Builder builder = Statistics.builder();
        Statistics inputStatistics = context.getChildStatistics(0);
        builder.setOutputRowCount(inputStatistics.getOutputRowCount());

        Statistics.Builder allBuilder = Statistics.builder();
        allBuilder.setOutputRowCount(inputStatistics.getOutputRowCount());
        allBuilder.addColumnStatistics(inputStatistics.getColumnStatistics());

        for (Map.Entry<ColumnRefOperator, ScalarOperator> entry : commonSubOperatorMap.entrySet()) {
            ColumnStatistic commonStatistic =
                    ExpressionStatisticCalculator.calculate(entry.getValue(), allBuilder.build());
            allBuilder.addColumnStatistic(entry.getKey(), commonStatistic);
        }

        for (ColumnRefOperator requiredColumnRefOperator : columnRefMap.keySet()) {
            ScalarOperator mapOperator = columnRefMap.get(requiredColumnRefOperator);
            if (mapOperator instanceof SubfieldOperator subfieldOperator &&
                    canUseSubfieldStatistics(subfieldOperator) &&
                    context.getOptExpression() != null) {
                Operator child = context.getOptExpression().inputAt(0).getOp();
                if (child instanceof LogicalScanOperator || child instanceof PhysicalScanOperator) {
                    // the child's statistics already went through its predicate: narrow the path's by it, then scale
                    // the narrowed histogram to the child's rows
                    Map<ColumnRefOperator, SubfieldOperator> path = ImmutableMap.of(requiredColumnRefOperator,
                            subfieldOperator);
                    double rows = inputStatistics.getOutputRowCount();
                    double beforePredicateRows = inputStatistics.getOutputRowCountBeforePredicate();
                    addSubFiledStatistics(child, path, Double.NaN, builder);
                    narrowProjectedSubfieldStatistics(child.getPredicate(), path,
                            Double.isNaN(beforePredicateRows) ? rows : beforePredicateRows, builder);
                    ColumnStatistic projected = builder.build().getColumnStatistic(requiredColumnRefOperator);
                    if (projected != null && projected.getHistogram() != null
                            && !(child instanceof LogicalScanOperator logicalScan ? logicalScan.getTable()
                            : ((PhysicalScanOperator) child).getTable()).isNativeTableOrMaterializedView()) {
                        builder.addColumnStatistic(requiredColumnRefOperator, ColumnStatistic.buildFrom(projected)
                                .setHistogram(ScanStatsCombiner.histogramForRows(projected.getHistogram(), rows,
                                        projected.isUnknown() ? 0 : projected.getNullsFraction())).build());
                    }
                    continue;
                }
            }
            ColumnStatistic outputStatistic =
                    ExpressionStatisticCalculator.calculate(mapOperator, allBuilder.build());
            builder.addColumnStatistic(requiredColumnRefOperator, outputStatistic);
            allBuilder.addColumnStatistic(requiredColumnRefOperator, outputStatistic);
        }

        builder.addMultiColumnStatistics(inputStatistics.getMultiColumnCombinedStats());
        builder.addScanOutputRows(inputStatistics.getScanOutputRows());
        context.setStatistics(builder.build());
        return visitOperator(context.getOp(), context);
    }

    @Override
    public Void visitLogicalAggregation(LogicalAggregationOperator node, ExpressionContext context) {
        return computeAggregateNode(node, context, node.getGroupingKeys(), node.getAggregations());
    }

    @Override
    public Void visitPhysicalHashAggregate(PhysicalHashAggregateOperator node, ExpressionContext context) {
        return computeAggregateNode(node, context, node.getGroupBys(), node.getAggregations());
    }

    private Void computeAggregateNode(Operator node, ExpressionContext context, List<ColumnRefOperator> groupBys,
                                      Map<ColumnRefOperator, CallOperator> aggregations) {
        Preconditions.checkState(context.arity() == 1);
        Statistics.Builder builder = Statistics.builder();
        Statistics inputStatistics = context.getChildStatistics(0);

        //Update the statistics of the GroupBy column
        Map<ColumnRefOperator, ColumnStatistic> groupStatisticsMap = new HashMap<>();
        double rowCount = computeGroupByStatistics(groupBys, inputStatistics, groupStatisticsMap);
        PredicateColumnsMgr.getInstance()
                .recordGroupByColumns(aggregations, groupBys, optimizerContext.getColumnRefFactory(),
                        context.getOptExpression());

        //Update Node Statistics
        builder.addColumnStatistics(groupStatisticsMap);
        builder.addScanOutputRows(inputStatistics.getScanOutputRows());
        rowCount = min(inputStatistics.getOutputRowCount(), rowCount);
        builder.setOutputRowCount(rowCount);
        // use inputStatistics and aggregateNode cardinality to estimate aggregate call operator column statistics.
        // because of we need cardinality to estimate count function.
        double estimateCount = rowCount;
        aggregations.forEach((key, value) -> builder
                .addColumnStatistic(key,
                        ExpressionStatisticCalculator.calculate(value, inputStatistics, estimateCount)));

        context.setStatistics(builder.build());
        return visitOperator(node, context);
    }

    public static double computeGroupByStatistics(List<ColumnRefOperator> groupBys, Statistics inputStatistics,
                                                  Map<ColumnRefOperator, ColumnStatistic> groupStatisticsMap) {
        double rowCount = estimateGroupByRowCount(groupBys, inputStatistics, groupStatisticsMap);
        return Math.max(1, Math.min(rowCount, groupByRowCountUpperBound(groupBys, inputStatistics)));
    }

    // The most groups the GROUP BY columns can form: the columns of one scan take no more combinations than the scan
    // has rows (i_item_id, i_item_desc, i_category, ... of item), and combinations of different scans multiply.
    // Infinity when a column that is not of a scan below has unknown statistics.
    private static double groupByRowCountUpperBound(List<ColumnRefOperator> groupBys, Statistics inputStatistics) {
        ConnectContext connectContext = ConnectContext.get();
        if (groupBys.size() < 2 || inputStatistics.getScanOutputRows().isEmpty() || connectContext == null ||
                !connectContext.getSessionVariable().isUseScanRowsGroupByEstimate()) {
            return Double.POSITIVE_INFINITY;
        }
        double bound = 1;
        Set<ColumnRefOperator> remaining = new HashSet<>(groupBys);
        for (Map.Entry<ColumnRefSet, Double> scan : inputStatistics.getScanOutputRows().entrySet()) {
            Set<ColumnRefOperator> columns = remaining.stream().filter(scan.getKey()::contains).collect(Collectors.toSet());
            if (!columns.isEmpty()) {
                // one more for the row of NULLs an outer join adds
                bound *= Math.min(scan.getValue() + 1, distinctValuesProduct(columns, inputStatistics));
                remaining.removeAll(columns);
            }
        }
        return bound * distinctValuesProduct(remaining, inputStatistics);
    }

    private static double distinctValuesProduct(Set<ColumnRefOperator> columns, Statistics statistics) {
        double product = 1;
        for (ColumnRefOperator column : columns) {
            ColumnStatistic columnStatistic = statistics.getColumnStatistic(column);
            if (columnStatistic.isUnknown()) {
                return Double.POSITIVE_INFINITY;
            }
            product *= Math.max(1, columnStatistic.getDistinctValuesCount() +
                    (columnStatistic.getNullsFraction() == 0 ? 0 : 1));
        }
        return product;
    }

    private static double estimateGroupByRowCount(List<ColumnRefOperator> groupBys, Statistics inputStatistics,
                                                  Map<ColumnRefOperator, ColumnStatistic> groupStatisticsMap) {
        for (ColumnRefOperator groupByColumn : groupBys) {
            ColumnStatistic groupByColumnStatics = inputStatistics.getColumnStatistic(groupByColumn);
            ColumnStatistic.Builder statsBuilder = buildFrom(groupByColumnStatics);
            if (groupByColumnStatics.getNullsFraction() == 0) {
                statsBuilder.setNullsFraction(0);
            } else {
                statsBuilder.setNullsFraction(1 / (groupByColumnStatics.getDistinctValuesCount() + 1));
            }

            groupStatisticsMap.put(groupByColumn, statsBuilder.build());
        }

        // Use multi-column combined statistics for more accurate row count estimation
        double rowCount = 1;
        Set<ColumnRefOperator> columnsWithMultiColStats = new HashSet<>();
        // Try to get the largest subset with multi-column statistics
        Pair<Set<ColumnRefOperator>, MultiColumnCombinedStats> mcStats =
                inputStatistics.getLargestSubsetMCStats(groupStatisticsMap.keySet());

        if (mcStats != null) {
            Set<ColumnRefOperator> combinedMultiColumns = mcStats.first;
            long ndv = mcStats.second.getNdv();
            columnsWithMultiColStats.addAll(combinedMultiColumns);
            rowCount = ndv;

            // If all columns are covered by multi-column statistics, return the result directly
            if (columnsWithMultiColStats.size() == groupBys.size()) {
                return Math.min(Math.max(1, rowCount), inputStatistics.getOutputRowCount());
            }
        }

        // Process columns not covered by multi-column statistics
        boolean hasUnknownStats = false;
        List<ColumnRefOperator> columnsWithoutMultiColStats = new ArrayList<>();

        for (ColumnRefOperator column : groupBys) {
            if (columnsWithMultiColStats.contains(column)) {
                continue;
            }

            columnsWithoutMultiColStats.add(column);
            if (!hasUnknownStats && inputStatistics.getColumnStatistic(column).isUnknown()) {
                hasUnknownStats = true;
            }
        }

        // Choose different estimation strategies based on whether there are unknown statistics
        if (hasUnknownStats) {
            // Use default coefficients for estimation
            for (int i = 0; i < columnsWithoutMultiColStats.size(); i++) {
                if (i == 0) {
                    rowCount = inputStatistics.getOutputRowCount() *
                            StatisticsEstimateCoefficient.DEFAULT_GROUP_BY_CORRELATION_COEFFICIENT;
                } else {
                    rowCount *= StatisticsEstimateCoefficient.DEFAULT_GROUP_BY_EXPAND_COEFFICIENT;
                    if (rowCount > inputStatistics.getOutputRowCount()) {
                        rowCount = inputStatistics.getOutputRowCount();
                        break;
                    }
                }
            }
        } else {
            // Use column statistics for precise estimation
            for (int i = 0; i < columnsWithoutMultiColStats.size(); i++) {
                ColumnRefOperator column = columnsWithoutMultiColStats.get(i);
                ColumnStatistic columnStats = inputStatistics.getColumnStatistic(column);
                double cardinality = columnStats.getDistinctValuesCount() +
                        ((columnStats.getNullsFraction() == 0.0) ? 0 : 1);

                if (columnsWithMultiColStats.isEmpty() && i == 0) {
                    rowCount *= cardinality;
                } else {
                    // Adjust cardinality using correlation factor
                    double correlationFactor = Math.pow(
                            StatisticsEstimateCoefficient.UNKNOWN_GROUP_BY_CORRELATION_COEFFICIENT, i + 1D);
                    rowCount *= Math.max(1, cardinality * correlationFactor);

                    if (rowCount > inputStatistics.getOutputRowCount()) {
                        rowCount = inputStatistics.getOutputRowCount();
                        break;
                    }
                }
            }
        }

        return Math.min(Math.max(1, rowCount), inputStatistics.getOutputRowCount());
    }

    @Override
    public Void visitLogicalJoin(LogicalJoinOperator node, ExpressionContext context) {
        return computeJoinNode(context, node.getJoinType(), node.getOnPredicate());
    }

    @Override
    public Void visitPhysicalHashJoin(PhysicalHashJoinOperator node, ExpressionContext context) {
        return computeJoinNode(context, node.getJoinType(), node.getOnPredicate());
    }

    @Override
    public Void visitPhysicalMergeJoin(PhysicalMergeJoinOperator node, ExpressionContext context) {
        return computeJoinNode(context, node.getJoinType(), node.getOnPredicate());
    }

    @Override
    public Void visitPhysicalNestLoopJoin(PhysicalNestLoopJoinOperator node, ExpressionContext context) {
        return computeJoinNode(context, node.getJoinType(), node.getOnPredicate());
    }

    private Void computeJoinNode(ExpressionContext context, JoinOperator joinType, ScalarOperator joinOnPredicate) {
        Preconditions.checkState(context.arity() == 2);

        boolean preserveJoinHistogram = ConnectContext.get().getSessionVariable().isCboEnableHistogramJoinEstimation();

        List<ScalarOperator> allJoinPredicate = Utils.extractConjuncts(joinOnPredicate);
        Statistics leftStatistics = context.getChildStatistics(0);
        Statistics rightStatistics = context.getChildStatistics(1);
        // construct cross join statistics
        Statistics.Builder crossBuilder = Statistics.builder();
        addColumnStatisticsFromOtherStatisticByRefs(crossBuilder, leftStatistics, context.getChildOutputColumns(0),
                preserveJoinHistogram);
        addColumnStatisticsFromOtherStatisticByRefs(crossBuilder, rightStatistics, context.getChildOutputColumns(1),
                preserveJoinHistogram);
        // Add multi-column statistics from both sides (they are independent after cross join)
        crossBuilder.addMultiColumnStatistics(leftStatistics.getMultiColumnCombinedStats());
        crossBuilder.addMultiColumnStatistics(rightStatistics.getMultiColumnCombinedStats());
        crossBuilder.addScanOutputRows(leftStatistics.getScanOutputRows());
        crossBuilder.addScanOutputRows(rightStatistics.getScanOutputRows());

        double leftRowCount = leftStatistics.getOutputRowCount();
        double rightRowCount = rightStatistics.getOutputRowCount();
        double crossRowCount = StatisticUtils.multiplyRowCount(leftRowCount, rightRowCount);
        crossBuilder.setOutputRowCount(crossRowCount);

        List<BinaryPredicateOperator> eqOnPredicates = JoinHelper.getEqualsPredicate(leftStatistics.getUsedColumns(),
                rightStatistics.getUsedColumns(), allJoinPredicate);

        if (!shouldSkipPredicateColumnsCollection()) {
            PredicateColumnsMgr.getInstance().recordJoinPredicate(eqOnPredicates, optimizerContext.getColumnRefFactory(),
                    context.getOptExpression());
        }

        Statistics rawCrossJoinStats = crossBuilder.build();
        // Selectivity stays uncertain when any key had unknown statistics, even if the known side lent its own.
        boolean hasUncertainSelectivity = hasUnknownColumnStatistics(rawCrossJoinStats, eqOnPredicates);
        Statistics crossJoinStats = joinType.isAntiJoin() ? rawCrossJoinStats :
                borrowKnownSideStatistics(rawCrossJoinStats, eqOnPredicates,
                        optimizerContext == null ? Map.of() : optimizerContext.getJoinKeyNdvBounds());
        double innerRowCount = -1;
        // For unknown column Statistics
        boolean hasUnknownColumnStatistics = hasUnknownColumnStatistics(crossJoinStats, eqOnPredicates);
        // The row count used when a key has unknown statistics. When the known side lent its statistics, it is
        // kept as a floor: the unknown side's own row count may already be a guess (e.g. a default selectivity on
        // another unknown column), so borrowing may only raise this join's estimate, never lower it. The borrowed
        // statistics flow on to the joins above, which then see the column as known and get no floor of their own.
        double unknownStatsRowCount = -1;
        if (hasUncertainSelectivity) {
            // To avoid anti-join estimation of 0 rows, the rows of inner join
            // need to take a table with a small number of rows
            if (joinType.isAntiJoin()) {
                unknownStatsRowCount = Math.max(0, Math.min(leftRowCount, rightRowCount));
            } else {
                // if the large table is ten million times larger than the small table, we'd better multiply
                // a filter coefficient.
                double scaleFactor = Math.max(leftRowCount, rightRowCount) / Math.min(leftRowCount, rightRowCount);
                if (scaleFactor >= Math.pow(10, 7)) {
                    unknownStatsRowCount = Math.max(1, Math.max(leftRowCount, rightRowCount)
                            * pow(PREDICATE_UNKNOWN_FILTER_COEFFICIENT, eqOnPredicates.size()));
                } else {
                    unknownStatsRowCount = Math.max(1, Math.max(leftRowCount, rightRowCount));
                }

            }
        }
        if (hasUnknownColumnStatistics) {
            innerRowCount = unknownStatsRowCount;
        }

        Statistics innerJoinStats;
        if (innerRowCount == -1) {
            innerJoinStats = estimateInnerJoinStatistics(crossJoinStats, eqOnPredicates);

            OptExpression optExpression = context.getOptExpression();
            SessionVariable sessionVariable = ConnectContext.get().getSessionVariable();

            if (eqOnPredicates.size() > 1 && sessionVariable.isUseCorrelatedJoinEstimate() &&
                    sessionVariable.isUseCompositeNdvJoinEstimate()) {
                // Uses the children's own statistics, not the borrowed ones: a key unknown on either side gets no cap.
                double cap = estimateRowCountByCompositeNdv(leftStatistics, rightStatistics, eqOnPredicates);
                if (cap < innerJoinStats.getOutputRowCount()) {
                    innerJoinStats = innerJoinStats.withOutputRowCount(cap);
                }
            }

            if (optExpression != null && sessionVariable.isEnableUKFKOpt()) {
                UKFKConstraintsCollector.collectColumnConstraints(optExpression);
                UKFKConstraints constraints = optExpression.getConstraints();
                // Built from crossJoinStats, so the key statistics borrowed above also reach the joins above.
                Statistics ukfkJoinStat = buildStatisticsForUKFKJoin(joinType, constraints,
                        leftRowCount, rightRowCount, Statistics.buildFrom(crossJoinStats));
                if (ukfkJoinStat.getOutputRowCount() < innerJoinStats.getOutputRowCount()) {
                    innerJoinStats = ukfkJoinStat;
                }
            }
            if (innerJoinStats.getOutputRowCount() < unknownStatsRowCount) {
                innerJoinStats = innerJoinStats.withOutputRowCount(unknownStatsRowCount);
            }
            innerRowCount = innerJoinStats.getOutputRowCount();
        } else {
            innerJoinStats = crossJoinStats.withOutputRowCount(innerRowCount);
        }

        Statistics.Builder joinStatsBuilder;
        double outputRowCount;
        switch (joinType) {
            case CROSS_JOIN:
                joinStatsBuilder = Statistics.buildFrom(crossJoinStats);
                break;
            case INNER_JOIN:
            case ASOF_INNER_JOIN:
                if (eqOnPredicates.isEmpty()) {
                    joinStatsBuilder = Statistics.buildFrom(crossJoinStats);
                    break;
                }
                joinStatsBuilder = Statistics.buildFrom(innerJoinStats);
                break;
            case LEFT_OUTER_JOIN:
                joinStatsBuilder = Statistics.buildFrom(innerJoinStats);
                outputRowCount = max(innerRowCount, leftRowCount);
                joinStatsBuilder.setOutputRowCount(outputRowCount);
                computeNullFractionForOuterJoin(leftRowCount, innerRowCount, outputRowCount,
                        leftStatistics, rightStatistics, eqOnPredicates, hasUncertainSelectivity, joinStatsBuilder);
                break;
            case ASOF_LEFT_OUTER_JOIN:
                joinStatsBuilder = Statistics.buildFrom(innerJoinStats);
                joinStatsBuilder.setOutputRowCount(leftRowCount);
                computeNullFractionForOuterJoin(leftRowCount, innerRowCount, leftRowCount, leftStatistics, rightStatistics,
                        eqOnPredicates, hasUncertainSelectivity, joinStatsBuilder);
                break;
            case LEFT_SEMI_JOIN:
            case RIGHT_SEMI_JOIN:
                // A semi join emits the matched rows of its preserved side, never more than that side. Set the row
                // count here: adjustStatisticsByRowCount leaves the statistics as they are when one is unknown.
                outputRowCount = Math.min(joinType.isLeftSemiJoin() ? leftRowCount : rightRowCount, innerRowCount);
                joinStatsBuilder = Statistics.buildFrom(
                        StatisticsEstimateUtils.adjustStatisticsByRowCount(innerJoinStats, outputRowCount))
                        .setOutputRowCount(outputRowCount);
                break;
            case LEFT_ANTI_JOIN:
            case NULL_AWARE_LEFT_ANTI_JOIN:
                joinStatsBuilder = Statistics.buildFrom(innerJoinStats);
                joinStatsBuilder.setOutputRowCount(max(
                        leftRowCount * StatisticsEstimateCoefficient.DEFAULT_ANTI_JOIN_SELECTIVITY_COEFFICIENT,
                        leftRowCount - innerRowCount));
                break;
            case RIGHT_OUTER_JOIN:
                joinStatsBuilder = Statistics.buildFrom(innerJoinStats);
                outputRowCount = max(innerRowCount, rightRowCount);
                joinStatsBuilder.setOutputRowCount(outputRowCount);
                computeNullFractionForOuterJoin(rightRowCount, innerRowCount, outputRowCount,
                        rightStatistics, leftStatistics, eqOnPredicates, hasUncertainSelectivity, joinStatsBuilder);
                break;
            case RIGHT_ANTI_JOIN:
                joinStatsBuilder = Statistics.buildFrom(innerJoinStats);
                joinStatsBuilder.setOutputRowCount(max(
                        rightRowCount * StatisticsEstimateCoefficient.DEFAULT_ANTI_JOIN_SELECTIVITY_COEFFICIENT,
                        rightRowCount - innerRowCount));
                break;
            case FULL_OUTER_JOIN:
                joinStatsBuilder = Statistics.buildFrom(innerJoinStats);
                // A full outer join preserves all rows from both sides and includes all inner-join matches,
                // so its output must be at least as large as either input and the inner-join row count.
                outputRowCount =
                        max(leftRowCount, max(rightRowCount, max(innerRowCount, leftRowCount + rightRowCount - innerRowCount)));
                joinStatsBuilder.setOutputRowCount(outputRowCount);
                computeNullFractionForOuterJoin(leftRowCount, innerRowCount, outputRowCount,
                        leftStatistics, rightStatistics, eqOnPredicates, hasUncertainSelectivity, joinStatsBuilder);
                computeNullFractionForOuterJoin(rightRowCount, innerRowCount, outputRowCount,
                        rightStatistics, leftStatistics, eqOnPredicates, hasUncertainSelectivity, joinStatsBuilder);
                break;
            default:
                throw new StarRocksPlannerException("Not support join type : " + joinType,
                        ErrorType.INTERNAL_ERROR);
        }
        Statistics joinStats = joinStatsBuilder.build();
        ColumnRefSet preservedColumns = new ColumnRefSet();
        if (joinType.isOuterJoin()) {
            if (!joinType.isRightOuterJoin()) {
                preservedColumns.union(leftStatistics.getUsedColumns());
            }
            if (joinType.isRightOuterJoin() || joinType.isFullOuterJoin()) {
                preservedColumns.union(rightStatistics.getUsedColumns());
            }
            joinStats = restorePreservedKeys(joinStats, rawCrossJoinStats, eqOnPredicates, preservedColumns);
        }

        allJoinPredicate.removeAll(eqOnPredicates);
        Statistics estimateStatistics = estimateStatistics(allJoinPredicate, joinStats);
        if (joinType.isLeftOuterJoin()) {
            estimateStatistics = estimateStatistics.withOutputRowCount(
                    Math.max(estimateStatistics.getOutputRowCount(), leftRowCount));
        } else if (joinType.isRightOuterJoin()) {
            estimateStatistics = estimateStatistics.withOutputRowCount(
                    Math.max(estimateStatistics.getOutputRowCount(), rightRowCount));
        } else if (joinType.isFullOuterJoin()) {
            estimateStatistics = estimateStatistics.withOutputRowCount(
                    Math.max(estimateStatistics.getOutputRowCount(), joinStats.getOutputRowCount()));
        } else if (joinType.isAsofInnerJoin()) {
            estimateStatistics = estimateStatistics.withOutputRowCount(
                    Math.max(Math.min(estimateStatistics.getOutputRowCount(), leftRowCount), 1));
        } else if (joinType.isAsofLeftOuterJoin()) {
            estimateStatistics = estimateStatistics.withOutputRowCount(Math.max(1, leftRowCount));
        } else if (joinType.isLeftSemiJoin() || joinType.isRightSemiJoin()) {
            estimateStatistics = keepPreservedSide(estimateStatistics,
                    context.getChildOutputColumns(joinType.isLeftSemiJoin() ? 0 : 1));
        }
        // Restore stats for outer joins after the residual ON predicates are evaluated
        if (joinType.isOuterJoin()) {
            estimateStatistics = restorePreservedColumnsStats(estimateStatistics, rawCrossJoinStats,
                    preservedColumns);
        }

        context.setStatistics(estimateStatistics);
        return visitOperator(context.getOp(), context);
    }

    // A semi join outputs the columns of its preserved side only. Drop the other side's columns: they are no output,
    // and an unknown statistic among them would keep adjustStatisticsByRowCount from fitting the NDVs to the row
    // count, here and in every operator above.
    private static Statistics keepPreservedSide(Statistics statistics, ColumnRefSet preservedColumns) {
        Statistics.Builder builder = Statistics.builder()
                .setOutputRowCount(statistics.getOutputRowCount())
                .setTableRowCountMayInaccurate(statistics.isTableRowCountMayInaccurate())
                .setShadowColumns(statistics.getShadowColumns())
                .setStatsSource(statistics.getStatsSource())
                .addScanOutputRows(statistics.getScanOutputRows())
                .addColumnStatisticsFromOtherStatistic(statistics, preservedColumns, true);
        statistics.getMultiColumnCombinedStats().forEach((columns, stats) -> {
            if (columns.stream().allMatch(preservedColumns::contains)) {
                builder.addMultiColumnStatistics(columns, stats);
            }
        });
        Statistics preserved = builder.build();
        return StatisticsEstimateUtils.adjustStatisticsByRowCount(preserved, preserved.getOutputRowCount());
    }

    private void addColumnStatisticsFromOtherStatisticByRefs(Statistics.Builder builder, Statistics statistics,
                                                             ColumnRefSet hintRefs, boolean withHist) {
        if (statistics == null || hintRefs == null) {
            return;
        }
        Map<ColumnRefOperator, ColumnStatistic> src = statistics.getColumnStatistics();
        for (int id : hintRefs.getColumnIds()) {
            ColumnRefOperator col = columnRefFactory.getColumnRef(id);
            ColumnStatistic v = src.get(col);
            if (v == null) {
                continue;
            }
            if (withHist) {
                builder.addColumnStatistic(col, v);
            } else {
                builder.addColumnStatistic(col, v.getHistogram() == null ? v :
                        ColumnStatistic.buildFrom(v).setHistogram(null).build());
            }
        }
    }

    private Statistics buildStatisticsForUKFKJoin(JoinOperator joinType, UKFKConstraints constraints,
                                                  double leftRowCount, double rightRowCount,
                                                  Statistics.Builder builder) {
        UKFKConstraints.JoinProperty joinProperty = constraints.getJoinProperty();
        if (joinProperty == null) {
            return builder.build();
        }
        if (joinType.isInnerJoin()) {
            if (joinProperty.isLeftUK) {
                builder.setOutputRowCount(rightRowCount);
            } else {
                builder.setOutputRowCount(leftRowCount);
            }
        } else if (joinType.isLeftOuterJoin()) {
            if (!joinProperty.isLeftUK) {
                builder.setOutputRowCount(leftRowCount);
            }
        } else if (joinType.isRightOuterJoin()) {
            if (joinProperty.isLeftUK) {
                builder.setOutputRowCount(rightRowCount);
            }
        } else if (joinType.isLeftSemiJoin()) {
            if (joinProperty.isLeftUK) {
                builder.setOutputRowCount(leftRowCount);
            }
        } else if (joinType.isRightSemiJoin()) {
            if (!joinProperty.isLeftUK) {
                builder.setOutputRowCount(rightRowCount);
            }
        }

        return builder.build();
    }

    private Set<ColumnRefOperator> getEqForNullJoinKeyColumns(List<BinaryPredicateOperator> eqOnPredicates) {
        return eqOnPredicates.stream() //
                .filter(pred -> pred.getBinaryType() == BinaryType.EQ_FOR_NULL) //
                .flatMap(pred -> pred.getChildren().stream()) //
                .filter(ScalarOperator::isColumnRef) //
                .map(col -> (ColumnRefOperator) col) //
                .collect(Collectors.toSet());
    }

    // In an outer join, all rows from the outer (preserved) side are kept, including those with NULLs
    // in the join key. The inner join estimation sets the null fraction to 0 for eq-join columns,
    // which is correct for inner joins but not for the outer side of outer joins.
    // This method first restores the original null fractions for the outer side's eq-join columns
    // (the only columns whose null fractions are zeroed by the inner join estimation), then computes
    // the new null fractions for the inner (nullable) side's columns to account for additional null rows.
    private void computeNullFractionForOuterJoin(double outerSideRowCount, double innerRowCount,
                                                 double outputRowCount, Statistics outerSideStatistics,
                                                 Statistics innerSideStatistics, List<BinaryPredicateOperator> eqOnPredicates,
                                                 boolean hasUncertainSelectivity, Statistics.Builder builder) {
        // Collect the eq-join column refs that belong to the outer (preserved) side.
        // Only these columns had their null fractions zeroed during inner join estimation.
        final var outerColumns = outerSideStatistics.getUsedColumns();
        Set<ColumnRefOperator> outerEqJoinColumns = new HashSet<>();
        for (final var eqOnPredicate : eqOnPredicates) {
            for (final var child : eqOnPredicate.getChildren()) {
                if (child instanceof ColumnRefOperator colRef && outerColumns.contains(colRef.getId())) {
                    outerEqJoinColumns.add(colRef);
                }
            }
        }

        // Restore the original null fractions for the outer side's eq-join columns only.
        // When outerSideRowCount < outputRowCount (e.g. one-to-many matches), the output
        // has more rows than the original outer table, so scale proportionally.
        for (final var outerEqJoinColumn : outerEqJoinColumns) {
            final var originalStat = outerSideStatistics.getColumnStatistic(outerEqJoinColumn);
            final var currentStat = builder.getColumnStatistics(outerEqJoinColumn);
            if (currentStat != null) {
                double adjustedNullFraction = (outerSideRowCount < outputRowCount)
                        ? originalStat.getNullsFraction() * outerSideRowCount / Math.max(1, outputRowCount)
                        : originalStat.getNullsFraction();
                // In the case of a full outer join, we might already have set the value in the builder to a higher null
                // fraction. So we'll max the adjusted and the already set value.
                double maxNullFraction = Math.max(adjustedNullFraction, currentStat.getNullsFraction());
                builder.addColumnStatistic(outerEqJoinColumn, buildFrom(currentStat) //
                        .setNullsFraction(maxNullFraction) //
                        .build());
            }
        }

        // Compute new null fractions for the inner (nullable) side's columns.
        // Two sources of NULLs for inner-side columns after an outer join:
        // 1. Unmatched rows: outerSideRowCount - innerRowCount (row-count based, from selectivity)
        // 2. Null-key rows: outer-side rows whose join key is NULL can never match under normal =,
        //    so inner-side columns are NULL for those rows regardless of row-count estimates.
        //
        // Source (2) is only used as a fallback when the computed selectivity is uncertain, making the
        // selectivity-based estimate (1) unreliable.
        final double nullRowsFromSelectivity = Math.max(0, outerSideRowCount - innerRowCount);
        double effectiveNullRowCount = nullRowsFromSelectivity;
        if (hasUncertainSelectivity) {
            // For EQ_FOR_NULL (<=>) predicates, NULL keys can match, so we exclude those columns.
            final var eqForNullJoinKeyColumns = getEqForNullJoinKeyColumns(eqOnPredicates);
            final double maxOuterKeyNullFraction = outerEqJoinColumns.stream() //
                    .filter(col -> !eqForNullJoinKeyColumns.contains(col)) //
                    .map(outerSideStatistics::getColumnStatistic) //
                    .filter(Objects::nonNull) //
                    .filter(stat -> !stat.isUnknown()) //
                    .map(ColumnStatistic::getNullsFraction) //
                    .max(Double::compareTo) //
                    .orElse(0.0);
            final double nullRowsFromNullKey = maxOuterKeyNullFraction * outerSideRowCount;
            effectiveNullRowCount = Math.max(nullRowsFromSelectivity, nullRowsFromNullKey);
        }

        if (effectiveNullRowCount > 0 && outputRowCount > 0) {
            for (final var entry : innerSideStatistics.getColumnStatistics().entrySet()) {
                final var innerStat = entry.getValue();
                final double matchedRows = outputRowCount - effectiveNullRowCount;
                final double matchNullCount = innerStat.getNullsFraction() * Math.max(0, matchedRows);
                final double newNullFraction = Math.min(1.0, (matchNullCount + effectiveNullRowCount) / outputRowCount);
                builder.addColumnStatistic(entry.getKey(),
                        buildFrom(innerStat).setNullsFraction(newNullFraction).build());
            }
        }
    }

    @Override
    public Void visitLogicalUnion(LogicalUnionOperator node, ExpressionContext context) {
        return computeUnionNode(node, context, node.getOutputColumnRefOp(), node.getChildOutputColumns());
    }

    @Override
    public Void visitPhysicalUnion(PhysicalUnionOperator node, ExpressionContext context) {
        return computeUnionNode(node, context, node.getOutputColumnRefOp(), node.getChildOutputColumns());
    }

    private Void computeUnionNode(Operator node, ExpressionContext context, List<ColumnRefOperator> outputColumnRef,
                                  List<List<ColumnRefOperator>> childOutputColumns) {
        Statistics.Builder builder = Statistics.builder();
        if (context.arity() < 1) {
            context.setStatistics(builder.build());
            return visitOperator(node, context);
        }
        List<ColumnStatistic> estimateColumnStatistics = childOutputColumns.get(0).stream().map(columnRefOperator ->
                context.getChildStatistics(0).getColumnStatistic(columnRefOperator)).collect(Collectors.toList());

        boolean isFromIcebergEqualityDeleteRewrite;
        if (node.isLogical()) {
            isFromIcebergEqualityDeleteRewrite = ((LogicalUnionOperator) node).isFromIcebergEqualityDeleteRewrite();
        } else {
            isFromIcebergEqualityDeleteRewrite = ((PhysicalUnionOperator) node).isFromIcebergEqualityDeleteRewrite();
        }

        for (int outputIdx = 0; outputIdx < outputColumnRef.size(); ++outputIdx) {
            double estimateRowCount = context.getChildrenStatistics().get(0).getOutputRowCount();
            for (int childIdx = 1; childIdx < context.arity(); ++childIdx) {
                ColumnRefOperator childOutputColumn = childOutputColumns.get(childIdx).get(outputIdx);
                Statistics childStatistics = context.getChildStatistics(childIdx);
                ColumnStatistic estimateColumnStatistic;
                if (!isFromIcebergEqualityDeleteRewrite) {
                    estimateColumnStatistic = StatisticsEstimateUtils.unionColumnStatistic(
                            estimateColumnStatistics.get(outputIdx), estimateRowCount,
                            childStatistics.getColumnStatistic(childOutputColumn), childStatistics.getOutputRowCount());
                    // set new estimate column statistic
                    estimateColumnStatistics.set(outputIdx, estimateColumnStatistic);
                    estimateRowCount += childStatistics.getOutputRowCount();
                } else {
                    // For Iceberg equality delete rewrite, use only the first child's statistics
                    // The first child represents the whole table's cardinality (with predicates applied)
                    // The division between branches is runtime-dependent and doesn't affect overall estimates
                    estimateColumnStatistic = estimateColumnStatistics.get(outputIdx);
                    estimateColumnStatistics.set(outputIdx, estimateColumnStatistic);
                    // Don't add child row counts - keep the first child's row count as the union result
                }
            }
            builder.addColumnStatistic(outputColumnRef.get(outputIdx), estimateColumnStatistics.get(outputIdx));
            builder.setOutputRowCount(estimateRowCount);
        }

        context.setStatistics(builder.build());
        return visitOperator(node, context);
    }

    @Override
    public Void visitLogicalExcept(LogicalExceptOperator node, ExpressionContext context) {
        return computeExceptNode(node, context, node.getOutputColumnRefOp());
    }

    @Override
    public Void visitPhysicalExcept(PhysicalExceptOperator node, ExpressionContext context) {
        return computeExceptNode(node, context, node.getOutputColumnRefOp());
    }

    private Void computeExceptNode(Operator node, ExpressionContext context, List<ColumnRefOperator> outputColumnRef) {
        Statistics.Builder builder = Statistics.builder();

        builder.setOutputRowCount(context.getChildStatistics(0).getOutputRowCount());

        for (ColumnRefOperator columnRefOperator : outputColumnRef) {
            builder.addColumnStatistic(columnRefOperator, ColumnStatistic.unknown());
        }

        context.setStatistics(builder.build());
        return visitOperator(node, context);
    }

    @Override
    public Void visitLogicalIntersect(LogicalIntersectOperator node, ExpressionContext context) {
        return computeIntersectNode(node, context, node.getOutputColumnRefOp(), node.getChildOutputColumns());
    }

    @Override
    public Void visitPhysicalIntersect(PhysicalIntersectOperator node, ExpressionContext context) {
        return computeIntersectNode(node, context, node.getOutputColumnRefOp(), node.getChildOutputColumns());
    }

    private Void computeIntersectNode(Operator node, ExpressionContext context,
                                      List<ColumnRefOperator> outputColumnRef,
                                      List<List<ColumnRefOperator>> childOutputColumns) {
        Statistics.Builder builder = Statistics.builder();

        int minOutputIndex = 0;
        double minOutputRowCount = context.getChildStatistics(0).getOutputRowCount();
        for (int i = 1; i < context.arity(); ++i) {
            double childOutputRowCount = context.getChildStatistics(i).getOutputRowCount();
            if (childOutputRowCount < minOutputRowCount) {
                minOutputIndex = i;
                minOutputRowCount = childOutputRowCount;
            }
        }
        // use child column statistics which has min OutputRowCount
        Statistics minOutputChildStats = context.getChildStatistics(minOutputIndex);
        for (int i = 0; i < outputColumnRef.size(); ++i) {
            ColumnRefOperator columnRefOperator = childOutputColumns.get(minOutputIndex).get(i);
            builder.addColumnStatistic(outputColumnRef.get(i), minOutputChildStats.getColumnStatistics().
                    get(columnRefOperator));
        }
        // compute the children maximum output row count with distinct value
        double childMaxDistinctOutput = Double.MAX_VALUE;
        for (int childIndex = 0; childIndex < context.arity(); ++childIndex) {
            double childDistinctOutput = 1.0;
            for (ColumnRefOperator columnRefOperator : childOutputColumns.get(childIndex)) {
                childDistinctOutput *= context.getChildStatistics(childIndex).getColumnStatistics().
                        get(columnRefOperator).getDistinctValuesCount();
            }
            if (childDistinctOutput < childMaxDistinctOutput) {
                childMaxDistinctOutput = childDistinctOutput;
            }
        }
        double outputRowCount = Math.min(minOutputChildStats.getOutputRowCount(), childMaxDistinctOutput);
        builder.setOutputRowCount(outputRowCount);

        context.setStatistics(builder.build());
        return visitOperator(node, context);
    }

    @Override
    public Void visitLogicalRawValues(LogicalRawValuesOperator node, ExpressionContext context) {
        return computeRawValuesNode(context, node.getColumnRefSet(), node.getConstantCount());
    }

    @Override
    public Void visitPhysicalRawValues(PhysicalRawValuesOperator node, ExpressionContext context) {
        return computeRawValuesNode(context, node.getColumnRefSet(), node.getConstantCount());
    }

    private Void computeRawValuesNode(ExpressionContext context, List<ColumnRefOperator> columnRefs, int constantCount) {
        Statistics.Builder builder = Statistics.builder();
        for (ColumnRefOperator columnRef : columnRefs) {
            builder.addColumnStatistic(columnRef, ColumnStatistic.unknown());
        }
        builder.setOutputRowCount(constantCount);
        context.setStatistics(builder.build());
        return visitOperator(context.getOp(), context);
    }

    @Override
    public Void visitLogicalValues(LogicalValuesOperator node, ExpressionContext context) {
        return computeValuesNode(context, node.getColumnRefSet(), node.getRows());
    }

    @Override
    public Void visitPhysicalValues(PhysicalValuesOperator node, ExpressionContext context) {
        return computeValuesNode(context, node.getColumnRefSet(), node.getRows());
    }

    private Void computeValuesNode(ExpressionContext context, List<ColumnRefOperator> columnRefSet,
                                   List<List<ScalarOperator>> rows) {
        Statistics.Builder builder = Statistics.builder();
        for (ColumnRefOperator columnRef : columnRefSet) {
            builder.addColumnStatistic(columnRef, ColumnStatistic.unknown());
        }

        builder.setOutputRowCount(rows.size());

        context.setStatistics(builder.build());
        return visitOperator(context.getOp(), context);
    }

    @Override
    public Void visitLogicalRepeat(LogicalRepeatOperator node, ExpressionContext context) {
        return computeRepeatNode(context, node.getOutputGrouping(), node.getGroupingIds(), node.getRepeatColumnRef());
    }

    @Override
    public Void visitPhysicalRepeat(PhysicalRepeatOperator node, ExpressionContext context) {
        return computeRepeatNode(context, node.getOutputGrouping(), node.getGroupingIds(), node.getRepeatColumnRef());
    }

    private Void computeRepeatNode(ExpressionContext context, List<ColumnRefOperator> outputGrouping,
                                   List<List<Long>> groupingIds, List<List<ColumnRefOperator>> repeatColumnRef) {
        Preconditions.checkState(context.arity() == 1);
        Preconditions.checkState(outputGrouping.size() == groupingIds.size());
        Statistics.Builder builder = Statistics.builder();
        for (int index = 0; index < outputGrouping.size(); ++index) {
            // calculate the column statistics for grouping
            List<Long> groupingId = groupingIds.get(index);
            builder.addColumnStatistic(outputGrouping.get(index),
                    new ColumnStatistic(Collections.min(groupingId), Collections.max(groupingId), 0, 8,
                            groupingId.size()));
        }

        Statistics inputStatistics = context.getChildStatistics(0);
        builder.addColumnStatistics(inputStatistics.getColumnStatistics());
        // each grouping set replaces other columns with NULL, so a scan row can form one more combination per set
        inputStatistics.getScanOutputRows().forEach((columns, rows) ->
                builder.addScanOutputRows(Map.of(columns, rows * repeatColumnRef.size())));
        builder.setOutputRowCount(inputStatistics.getOutputRowCount() * repeatColumnRef.size());

        context.setStatistics(builder.build());
        return visitOperator(context.getOp(), context);
    }

    @Override
    public Void visitLogicalTableFunction(LogicalTableFunctionOperator node, ExpressionContext context) {
        return computeTableFunctionNode(context, node.getOutputColRefs(), node.getFn().functionName(),
                node.getFnParamColumnProject().stream().map(x -> x.first).collect(Collectors.toList()));
    }

    @Override
    public Void visitPhysicalTableFunction(PhysicalTableFunctionOperator node, ExpressionContext context) {
        return computeTableFunctionNode(context, node.getOutputColRefs(), node.getFn().functionName(),
                node.getFnParamColumnRefs());
    }

    private Void computeTableFunctionNode(ExpressionContext context, List<ColumnRefOperator> outputColumns,
                                          String funcName, List<ColumnRefOperator> fnParamColumnRefs) {
        Statistics.Builder builder = Statistics.builder();

        Statistics inputStatistics = context.getChildStatistics(0);
        double rowCount = inputStatistics.getOutputRowCount();
        Map<ColumnRefOperator, ColumnStatistic> columnStats = inputStatistics.getColumnStatistics();

        for (ColumnRefOperator col : outputColumns) {
            if (columnStats.containsKey(col)) {
                builder.addColumnStatistic(col, columnStats.get(col));
            } else {
                builder.addColumnStatistic(col, ColumnStatistic.unknown());
            }
        }

        if (funcName.equalsIgnoreCase("unnest")) {
            double maxRows = rowCount;
            for (ColumnRefOperator column : fnParamColumnRefs) {
                ColumnStatistic columnStatistic = inputStatistics.getColumnStatistic(column);
                if (columnStatistic != null) {
                    double collectionSize = columnStatistic.getCollectionSize();
                    if (collectionSize >= 1 && collectionSize * rowCount >= maxRows) {
                        maxRows = collectionSize * rowCount;
                    }
                }
            }
            rowCount = maxRows;
        }

        builder.setOutputRowCount(rowCount);

        context.setStatistics(builder.build());
        return visitOperator(context.getOp(), context);
    }

    private static boolean hasUnknownColumnStatistics(Statistics statistics,
                                                      List<BinaryPredicateOperator> eqOnPredicates) {
        return eqOnPredicates.stream().map(PredicateOperator::getChildren).flatMap(Collection::stream)
                .filter(ScalarOperator::isColumnRef)
                .map(column -> statistics.getColumnStatistic((ColumnRefOperator) column))
                .anyMatch(ColumnStatistic::isUnknown);
    }

    // Unmatched preserved rows retain their original key domain. Restore it after both null-padding passes of a
    // full outer join, which can otherwise put an input histogram back into the output. The inner-join histogram
    // does not describe the unmatched rows, and the input histogram does not describe repeated matches, so discard
    // it for known preserved keys. Statistics borrowed for an unknown key only price this join and remain unknown.
    private static Statistics restorePreservedKeys(Statistics joinStats, Statistics rawCrossJoinStats,
                                                   List<BinaryPredicateOperator> eqOnPredicates,
                                                   ColumnRefSet preservedColumns) {
        Statistics.Builder builder = null;
        for (BinaryPredicateOperator predicate : eqOnPredicates) {
            for (ScalarOperator child : predicate.getChildren()) {
                if (!(child instanceof ColumnRefOperator column) || !preservedColumns.contains(column)) {
                    continue;
                }
                ColumnStatistic raw = rawCrossJoinStats.getColumnStatistic(column);
                ColumnStatistic current = joinStats.getColumnStatistic(column);
                ColumnStatistic restored;
                if (raw.isUnknown()) {
                    if (current.isUnknown()) {
                        continue;
                    }
                    restored = raw;
                } else {
                    restored = buildFrom(current)
                            .setMinValue(raw.getMinValue())
                            .setMaxValue(raw.getMaxValue())
                            .setMinString(raw.getMinString())
                            .setMaxString(raw.getMaxString())
                            .setDistinctValuesCount(raw.getDistinctValuesCount())
                            .setHistogram(null)
                            .build();
                }
                if (builder == null) {
                    builder = Statistics.buildFrom(joinStats);
                }
                builder.addColumnStatistic(column, restored);
            }
        }
        return builder == null ? joinStats : builder.build();
    }

    // Restore the original NDV and range of the preserved columns for preserved sides of the outer join.
    // A histogram rebuilt by the join is kept if the restored NDV does not exceed the NDV it was built for.
    // Otherwise it is dropped since its frequencies describe only the matched rows, so they would be inconsistent with the
    // restored NDV.
    private static Statistics restorePreservedColumnsStats(Statistics joinStats, Statistics rawCrossJoinStats,
                                                           ColumnRefSet preservedColumns) {
        double outputRowCount = Math.max(1, joinStats.getOutputRowCount());
        Map<ColumnRefOperator, ColumnStatistic> restored = new HashMap<>();
        joinStats.getColumnStatistics().forEach((column, current) -> {
            if (!preservedColumns.contains(column) || current.isUnknown()) {
                return;
            }
            ColumnStatistic raw = rawCrossJoinStats.getColumnStatistics().get(column);
            if (raw == null || raw.isUnknown()) {
                return;
            }

            double joinedNdv = current.getDistinctValuesCount();
            double ndv = Math.max(joinedNdv, Math.min(raw.getDistinctValuesCount(), outputRowCount));
            // Keep a joined histogram only if the restored NDV and range are not larger than the ones it was built for
            Histogram histogram = null;
            if (current.getHistogram() == raw.getHistogram() || (ndv <= joinedNdv
                    && raw.getMinValue() >= current.getMinValue() && raw.getMaxValue() <= current.getMaxValue())) {
                histogram = current.getHistogram();
            }
            restored.put(column, ColumnStatistic.buildFrom(current)
                    .setMinValue(raw.getMinValue())
                    .setMaxValue(raw.getMaxValue())
                    .setDistinctValuesCount(ndv)
                    .setHistogram(histogram)
                    .build());
        });
        if (restored.isEmpty()) {
            return joinStats;
        }
        return Statistics.buildFrom(joinStats).addColumnStatistics(restored).build();
    }

    // For an equi-join key whose statistics are unknown on one side only, assume its values are contained in the
    // known side's domain and borrow the known side's statistics. The estimate L * R / ndv(known) is then never
    // below the one full statistics would give (L * R / max(ndvL, ndvR)), so a missing statistic cannot make a
    // many-to-many join look cheap. Keys unknown on both sides are left as they are. When one unknown column is
    // equated to several known columns, it borrows from the one with the fewest distinct values (the largest
    // estimate), the lowest column id among equals, so the result does not depend on the predicate order.
    // A key unknown on both sides gets the containment bound of its equated columns (JoinKeyContainmentBound) as its
    // number of distinct values, when there is one.
    private static Statistics borrowKnownSideStatistics(Statistics statistics,
                                                        List<BinaryPredicateOperator> eqOnPredicates,
                                                        Map<Integer, Double> ndvBounds) {
        Map<ColumnRefOperator, ColumnRefOperator> lenders = new HashMap<>();
        Map<ColumnRefOperator, Double> bounded = new HashMap<>();
        for (BinaryPredicateOperator predicate : eqOnPredicates) {
            if (!predicate.getChild(0).isColumnRef() || !predicate.getChild(1).isColumnRef()) {
                continue;
            }
            ColumnRefOperator left = (ColumnRefOperator) predicate.getChild(0);
            ColumnRefOperator right = (ColumnRefOperator) predicate.getChild(1);
            ColumnStatistic leftStat = statistics.getColumnStatistic(left);
            ColumnStatistic rightStat = statistics.getColumnStatistic(right);
            if (leftStat.isUnknown() && rightStat.isUnknown()) {
                Double leftBound = ndvBounds.get(left.getId());
                Double rightBound = ndvBounds.get(right.getId());
                if (leftBound != null && rightBound != null) {
                    double bound = Math.min(leftBound, rightBound);
                    bounded.merge(left, bound, Math::min);
                    bounded.merge(right, bound, Math::min);
                }
                continue;
            }
            if (!leftStat.isUnknown() && !rightStat.isUnknown()) {
                continue;
            }
            ColumnRefOperator unknownRef = leftStat.isUnknown() ? left : right;
            ColumnRefOperator knownRef = leftStat.isUnknown() ? right : left;
            lenders.merge(unknownRef, knownRef, (a, b) -> {
                int byNdv = Double.compare(statistics.getColumnStatistic(a).getDistinctValuesCount(),
                        statistics.getColumnStatistic(b).getDistinctValuesCount());
                return byNdv < 0 || (byNdv == 0 && a.getId() < b.getId()) ? a : b;
            });
        }
        if (lenders.isEmpty() && bounded.isEmpty()) {
            return statistics;
        }
        Statistics.Builder builder = Statistics.buildFrom(statistics);
        bounded.forEach((column, bound) -> builder.addColumnStatistic(column,
                ColumnStatistic.buildFrom(statistics.getColumnStatistic(column))
                        .setDistinctValuesCount(bound)
                        .setType(ColumnStatistic.StatisticType.ESTIMATE)
                        .build()));
        lenders.forEach((unknownRef, knownRef) -> builder.addColumnStatistic(unknownRef,
                ColumnStatistic.buildFrom(statistics.getColumnStatistic(knownRef))
                        .setNullsFraction(0)
                        .setHistogram(null)
                        .setType(ColumnStatistic.StatisticType.ESTIMATE)
                        .build()));
        return builder.build();
    }

    public Statistics estimateInnerJoinStatistics(Statistics statistics, List<BinaryPredicateOperator> eqOnPredicates) {
        if (eqOnPredicates.isEmpty()) {
            return statistics;
        }
        double mcRowCount = estimateInnerRowCountByMultiColumnNDV(statistics, eqOnPredicates);
        if (mcRowCount >= 0) {
            return statistics.withOutputRowCount(Math.max(1, mcRowCount));
        }
        if (ConnectContext.get().getSessionVariable().isUseCorrelatedJoinEstimate()) {
            return estimatedInnerJoinStatisticsAssumeCorrelated(statistics, eqOnPredicates);
        } else {
            return statistics.withOutputRowCount(estimateInnerRowCountMiddleGround(statistics, eqOnPredicates));
        }
    }

    // Estimate inner-join row count from the multi-column combined NDV of the join key:
    // |t1 join t2| ~= crossRows / max(ndv(leftKeyCols), ndv(rightKeyCols)), where ndv(cols) is the number of
    // distinct value-combinations across that side's key columns (the combined NDV of the column set, not a single
    // scalar key). The per-predicate heuristic instead derives the denominator from single-column NDV (the driving
    // predicate plus a fixed auxiliary coefficient, or sqrt damping), never from the number of distinct key
    // combinations, so it drifts on composite keys. Returns -1 when not applicable so the caller falls back to
    // that heuristic. Restricted to the safe case: every equi-predicate is a plain '=' column-to-column comparison
    // (null-safe '<=>' is left to the per-predicate path, which keeps NULL-matching rows), the key spans exactly two
    // relations, and each relation's full key is covered by a combined-NDV statistic, so max() needs no independence
    // guess.
    private double estimateInnerRowCountByMultiColumnNDV(Statistics statistics,
                                                         List<BinaryPredicateOperator> eqOnPredicates) {
        if (eqOnPredicates.size() < 2 || columnRefFactory == null) {
            return -1;
        }
        // Group join-key columns by their source relation rather than by predicate side: the equi-predicate
        // operands are not normalized to (left-table, right-table) order, so child(0) may come from either side.
        // A clean two-table composite key yields exactly two groups, each holding one table's key columns.
        Map<Integer, Set<ColumnRefOperator>> relationToKeyColumns = new HashMap<>();
        for (BinaryPredicateOperator predicate : eqOnPredicates) {
            // Only plain '=' is safe here. Null-safe '<=>' (EQ_FOR_NULL) matches NULL key values, so the NULL
            // discount applied below would drop those matches; leave it to the per-predicate estimator.
            if (predicate.getBinaryType() != BinaryType.EQ) {
                return -1;
            }
            for (ScalarOperator child : predicate.getChildren()) {
                if (!(child instanceof ColumnRefOperator)) {
                    return -1;
                }
                int relationId = columnRefFactory.getRelationId(((ColumnRefOperator) child).getId());
                if (relationId == -1) {
                    return -1;
                }
                relationToKeyColumns.computeIfAbsent(relationId, k -> new HashSet<>()).add((ColumnRefOperator) child);
            }
        }
        if (relationToKeyColumns.size() != 2) {
            return -1;
        }

        double ndv = 1.0;
        double nonNullFactor = 1.0;
        for (Set<ColumnRefOperator> keyColumns : relationToKeyColumns.values()) {
            Pair<Set<ColumnRefOperator>, MultiColumnCombinedStats> mc = statistics.getLargestSubsetMCStats(keyColumns);
            if (mc == null || mc.first.size() != keyColumns.size()) {
                // this relation's full key is not covered by a combined-NDV statistic
                return -1;
            }
            ndv = Math.max(ndv, mc.second.getNdv());
            // NULLs never satisfy an equi-join, so discount the most NULL-heavy key column on this side,
            // mirroring estimateColumnEqualToColumn's single-column (1 - nullsFraction) factor.
            nonNullFactor *= (1.0 - maxNullsFraction(statistics, keyColumns));
        }
        return statistics.getOutputRowCount() / ndv * nonNullFactor;
    }

    private static double maxNullsFraction(Statistics statistics, Set<ColumnRefOperator> columns) {
        return columns.stream()
                .map(statistics::getColumnStatistic)
                .mapToDouble(ColumnStatistic::getNullsFraction)
                .max()
                .orElse(0.0);
    }

    // The implementation here refers to Presto
    // Join equality clauses are usually correlated. Therefore we shouldn't treat each join equality
    // clause separately because stats estimates would be way off. Instead we choose so called
    // "driving predicate" which mostly reduces join output rows cardinality and apply UNKNOWN_FILTER_COEFFICIENT
    // for other (auxiliary) predicates.
    private Statistics estimatedInnerJoinStatisticsAssumeCorrelated(Statistics statistics,
                                                                    List<BinaryPredicateOperator> eqOnPredicates) {
        int predicateNum = eqOnPredicates.size();
        if (predicateNum == 1) {
            Statistics estimateStatistics = estimateStatistics(ImmutableList.of(eqOnPredicates.get(0)), statistics);
            return estimateStatistics.getOutputRowCount() < statistics.getOutputRowCount() ? estimateStatistics : statistics;
        }

        double auxiliaryCoeffPow = pow(StatisticsEstimateCoefficient.UNKNOWN_AUXILIARY_FILTER_COEFFICIENT, predicateNum - 1);

        double bestRowCount = statistics.getOutputRowCount();
        Statistics bestDrivingStats = null;
        for (BinaryPredicateOperator drivingPredicate : eqOnPredicates) {
            Statistics drivingStats = estimateStatistics(ImmutableList.of(drivingPredicate), statistics);
            double candidateRowCount = drivingStats.getOutputRowCount() * auxiliaryCoeffPow;
            if (candidateRowCount < bestRowCount) {
                bestRowCount = candidateRowCount;
                bestDrivingStats = drivingStats;
            }
        }

        if (bestDrivingStats == null) {
            return statistics;
        }
        return bestDrivingStats.withOutputRowCount(bestRowCount);
    }

    // Inner join rows when the equi-join keys of each side are taken as one composite key:
    //     L * R / max(ndv(left keys), ndv(right keys))
    // The composite NDV of a side is the product of its distinct key columns' NDVs, but never more than its rows, nor
    // than the combined NDV collected for exactly these columns (e.g. tenant id and store id, where the store alone
    // decides the tenant).
    // That limit is what keeps correlated keys (e.g. order id and item id) from being under-estimated by orders of
    // magnitude, as multiplying the selectivities of the keys would do. The driving predicate estimate above applies
    // only a constant factor per additional key, so it is far too high when no single key is selective.
    // Returns infinity (no cap) when a key is not a plain column or has unknown statistics on either side, or is
    // compared with <=>: rows with NULL keys match each other, which the NDVs do not tell.
    private static double estimateRowCountByCompositeNdv(Statistics left, Statistics right,
                                                         List<BinaryPredicateOperator> eqOnPredicates) {
        // A column may be equated to several columns of the other side: count it once.
        Set<ColumnRefOperator> leftKeys = new HashSet<>();
        Set<ColumnRefOperator> rightKeys = new HashSet<>();
        ColumnRefSet leftColumns = left.getUsedColumns();
        for (BinaryPredicateOperator predicate : eqOnPredicates) {
            if (predicate.getBinaryType() == BinaryType.EQ_FOR_NULL ||
                    !predicate.getChild(0).isColumnRef() || !predicate.getChild(1).isColumnRef()) {
                return Double.POSITIVE_INFINITY;
            }
            ColumnRefOperator first = (ColumnRefOperator) predicate.getChild(0);
            ColumnRefOperator second = (ColumnRefOperator) predicate.getChild(1);
            boolean firstIsLeft = leftColumns.contains(first);
            leftKeys.add(firstIsLeft ? first : second);
            rightKeys.add(firstIsLeft ? second : first);
        }
        double leftNdv = compositeNdv(left, leftKeys);
        double rightNdv = compositeNdv(right, rightKeys);
        if (Double.isNaN(leftNdv) || Double.isNaN(rightNdv)) {
            return Double.POSITIVE_INFINITY;
        }
        return Math.max(1, left.getOutputRowCount() * right.getOutputRowCount() / Math.max(leftNdv, rightNdv));
    }

    // NaN when a column has unknown statistics.
    private static double compositeNdv(Statistics statistics, Set<ColumnRefOperator> columns) {
        double ndv = 1;
        for (ColumnRefOperator column : columns) {
            ColumnStatistic columnStatistic = statistics.getColumnStatistic(column);
            if (columnStatistic.isUnknown()) {
                return Double.NaN;
            }
            ndv *= Math.max(1, columnStatistic.getDistinctValuesCount());
        }
        MultiColumnCombinedStats combinedStats = statistics.getMultiColumnCombinedStats().get(columns);
        if (combinedStats != null && combinedStats.getNdv() > 0) {
            ndv = Math.min(ndv, combinedStats.getNdv());
        }
        return Math.max(1, Math.min(ndv, statistics.getOutputRowCount()));
    }

    private double getPredicateSelectivity(PredicateOperator predicateOperator, Statistics statistics) {
        Statistics estimatedStatistics = estimateStatistics(Lists.newArrayList(predicateOperator), statistics);
        return estimatedStatistics.getOutputRowCount() / statistics.getOutputRowCount();
    }

    //  This estimate join row count method refers to ORCA.
    //  use a damping method to moderately decrease the impact of subsequent predicates to account for correlated columns.
    //  This damping only occurs on sorted predicates of the same table, otherwise we assume independence.
    //  complex predicate(such as t1.a + t2.b = t3.c) also assume independence.
    //  For example, given AND predicates (t1.a = t2.a AND t1.b = t2.b AND t2.b = t3.a) with the given selectivity(Represented
    //  as S for simple):
    //  t1.a = t2.a has selectivity(S1) 0.3
    //  t1.b = t2.b has selectivity(S2) 0.5
    //  t2.b = t3.a has selectivity(S3) 0.1
    //  S1 and S2 would use the sqrt algorithm, and S3 is independent. Additionally,
    //  S2 has a larger selectivity so it comes first.
    //  The cumulative selectivity would be as follows:
    //     S = ( S2 * sqrt(S1) ) * S3
    //   0.03 = 0.5 * sqrt(0.3) * 0.1
    //  Note: This will underestimate the cardinality of highly correlated columns and overestimate the
    //  cardinality of highly independent columns, but seems to be a good middle ground in the absence
    //  of correlated column statistics
    private double estimateInnerRowCountMiddleGround(Statistics statistics,
                                                     List<BinaryPredicateOperator> eqOnPredicates) {
        Map<Pair<Integer, Integer>, List<Pair<BinaryPredicateOperator, Double>>> tablePairToPredicateWithSelectivity =
                Maps.newHashMap();
        List<Double> complexEqOnPredicatesSelectivity = Lists.newArrayList();
        double cumulativeSelectivity = 1.0;
        computeJoinOnPredicateSelectivityMap(tablePairToPredicateWithSelectivity, complexEqOnPredicatesSelectivity,
                eqOnPredicates, statistics);

        for (Map.Entry<Pair<Integer, Integer>, List<Pair<BinaryPredicateOperator, Double>>> entry :
                tablePairToPredicateWithSelectivity.entrySet()) {
            entry.getValue().sort((o1, o2) -> Double.compare(o2.second, o1.second));
            for (int index = 0; index < entry.getValue().size(); ++index) {
                double selectivity = entry.getValue().get(index).second;
                double sqrtNum = pow(2, index);
                cumulativeSelectivity = cumulativeSelectivity * pow(selectivity, 1 / sqrtNum);
            }
        }
        for (double complexSelectivity : complexEqOnPredicatesSelectivity) {
            cumulativeSelectivity *= complexSelectivity;
        }
        return cumulativeSelectivity * statistics.getOutputRowCount();
    }

    private void computeJoinOnPredicateSelectivityMap(
            Map<Pair<Integer, Integer>, List<Pair<BinaryPredicateOperator, Double>>> tablePairToPredicateWithSelectivity,
            List<Double> complexEqOnPredicatesSelectivity, List<BinaryPredicateOperator> eqOnPredicates,
            Statistics statistics) {
        for (BinaryPredicateOperator predicateOperator : eqOnPredicates) {
            // calculate the selectivity of the predicate
            double selectivity = getPredicateSelectivity(predicateOperator, statistics);

            ColumnRefSet leftChildColumns = predicateOperator.getChild(0).getUsedColumns();
            ColumnRefSet rightChildColumns = predicateOperator.getChild(1).getUsedColumns();
            Set<Integer> leftChildRelationIds =
                    leftChildColumns.getStream().map(columnRefFactory::getRelationId).collect(Collectors.toSet());
            Set<Integer> rightChildRelationIds =
                    rightChildColumns.getStream().map(columnRefFactory::getRelationId)
                            .collect(Collectors.toSet());

            // Check that the predicate is complex, such as t1.a + t2.b = t3.c is complex predicate
            if (leftChildRelationIds.size() == 1 && rightChildRelationIds.size() == 1) {
                int leftChildRelationId = Lists.newArrayList(leftChildRelationIds).get(0);
                int rightChildRelationId = Lists.newArrayList(rightChildRelationIds).get(0);
                Pair<Integer, Integer> relationIdPair = new Pair<>(leftChildRelationId, rightChildRelationId);
                if (!tablePairToPredicateWithSelectivity.containsKey(relationIdPair)) {
                    tablePairToPredicateWithSelectivity.put(relationIdPair, Lists.newArrayList());
                }
                tablePairToPredicateWithSelectivity.get(relationIdPair).add(new Pair<>(predicateOperator, selectivity));
            } else {
                // this equal on predicate is complex
                complexEqOnPredicatesSelectivity.add(getPredicateSelectivity(predicateOperator, statistics));
            }
        }
    }

    @Override
    public Void visitLogicalTopN(LogicalTopNOperator node, ExpressionContext context) {
        return computeTopNNode(context, node);
    }

    @Override
    public Void visitPhysicalTopN(PhysicalTopNOperator node, ExpressionContext context) {
        return computeTopNNode(context, node);
    }

    private Void computeTopNNode(ExpressionContext context, Operator node) {
        Preconditions.checkState(context.arity() == 1);

        long partitionLimit = 0;
        long limit = Operator.DEFAULT_LIMIT;
        long offset = Operator.DEFAULT_OFFSET;
        List<ColumnRefOperator> partitions = Collections.emptyList();
        boolean isTopNPushDownAgg = false;
        if (node instanceof LogicalTopNOperator) {
            partitionLimit = ((LogicalTopNOperator) node).getPartitionLimit();
            partitions = ((LogicalTopNOperator) node).getPartitionByColumns();
            isTopNPushDownAgg = ((LogicalTopNOperator) node).isTopNPushDownAgg();
            limit = node.getLimit();
            offset = ((LogicalTopNOperator) node).getOffset();
        } else if (node instanceof PhysicalTopNOperator) {
            partitionLimit = ((PhysicalTopNOperator) node).getPartitionLimit();
            partitions = ((PhysicalTopNOperator) node).getPartitionByColumns();
            isTopNPushDownAgg = ((PhysicalTopNOperator) node).isTopNPushDownAgg();
            limit = node.getLimit();
            offset = ((PhysicalTopNOperator) node).getOffset();
        }

        Statistics.Builder builder = Statistics.builder();
        Statistics inputStatistics = context.getChildStatistics(0);
        builder.addColumnStatistics(inputStatistics.getColumnStatistics());
        builder.addScanOutputRows(inputStatistics.getScanOutputRows());
        builder.setOutputRowCount(inputStatistics.getOutputRowCount());

        Map<ColumnRefOperator, CallOperator> preAggFnCall = null;
        if (node instanceof PhysicalTopNOperator) {
            PhysicalTopNOperator physicalTopNOperator = (PhysicalTopNOperator) node;
            preAggFnCall = physicalTopNOperator.getPreAggCall();
        } else {
            LogicalTopNOperator logicalTopNOperator = (LogicalTopNOperator) node;
            preAggFnCall = logicalTopNOperator.getPartitionPreAggCall();
        }
        if (preAggFnCall != null) {
            preAggFnCall.forEach((key, value) -> builder
                    .addColumnStatistic(key,
                            ExpressionStatisticCalculator.calculate(value, inputStatistics,
                                    inputStatistics.getOutputRowCount())));
        }

        if (isTopNPushDownAgg) {
            double outputRowCount = inputStatistics.getOutputRowCount();
            if (limit != Operator.DEFAULT_LIMIT) {
                double effectiveLimit = Math.max(1D, (double) limit + (double) offset);
                outputRowCount = Math.min(outputRowCount, effectiveLimit);
            }
            builder.setOutputRowCount(outputRowCount);
        } else if (partitionLimit > 0 && !partitions.isEmpty()
                && partitions.stream().map(inputStatistics::getColumnStatistic).noneMatch(ColumnStatistic::isUnknown)) {
            double partitionNums = partitions.stream()
                    .map(inputStatistics::getColumnStatistic)
                    .map(ColumnStatistic::getDistinctValuesCount).reduce((a, b) -> a * b).orElse(1D);
            double rowCount = Math.min(inputStatistics.getOutputRowCount(), partitionLimit * partitionNums);
            builder.setOutputRowCount(rowCount);
        }

        context.setStatistics(builder.build());
        return visitOperator(node, context);
    }

    @Override
    public Void visitLogicalAssertOneRow(LogicalAssertOneRowOperator node, ExpressionContext context) {
        return computeAssertOneRowNode(context);
    }

    @Override
    public Void visitPhysicalAssertOneRow(PhysicalAssertOneRowOperator node, ExpressionContext context) {
        return computeAssertOneRowNode(context);
    }

    private Void computeAssertOneRowNode(ExpressionContext context) {
        Statistics inputStatistics = context.getChildStatistics(0);

        Statistics.Builder builder = Statistics.builder();
        builder.addColumnStatistics(inputStatistics.getColumnStatistics());
        builder.addScanOutputRows(inputStatistics.getScanOutputRows());
        builder.setOutputRowCount(1);

        context.setStatistics(builder.build());
        return visitOperator(context.getOp(), context);
    }

    @Override
    public Void visitLogicalFilter(LogicalFilterOperator node, ExpressionContext context) {
        return computeFilterNode(node, context);
    }

    @Override
    public Void visitPhysicalFilter(PhysicalFilterOperator node, ExpressionContext context) {
        return computeFilterNode(node, context);
    }

    private Void computeFilterNode(Operator node, ExpressionContext context) {
        Statistics inputStatistics = context.getChildStatistics(0);

        Statistics.Builder builder = Statistics.builder();
        builder.addColumnStatistics(inputStatistics.getColumnStatistics());
        builder.addScanOutputRows(inputStatistics.getScanOutputRows());
        builder.setOutputRowCount(inputStatistics.getOutputRowCount());

        context.setStatistics(builder.build());
        return visitOperator(node, context);
    }

    @Override
    public Void visitLogicalAnalytic(LogicalWindowOperator node, ExpressionContext context) {
        PredicateColumnsMgr.getInstance().recordWindowPartitionBy(node.getPartitionExpressions(),
                optimizerContext.getColumnRefFactory(), context.getOptExpression());
        return computeAnalyticNode(context, node.getPartitionExpressions(), node.getWindowCall());
    }

    @Override
    public Void visitPhysicalAnalytic(PhysicalWindowOperator node, ExpressionContext context) {
        PredicateColumnsMgr.getInstance().recordWindowPartitionBy(node.getPartitionExpressions(),
                optimizerContext.getColumnRefFactory(), context.getOptExpression());
        return computeAnalyticNode(context, node.getPartitionExpressions(), node.getAnalyticCall());
    }

    private Void computeAnalyticNode(ExpressionContext context, List<ScalarOperator> partitionExpressions,
                                     Map<ColumnRefOperator, CallOperator> analyticCall) {
        Preconditions.checkState(context.arity() == 1);

        Statistics.Builder builder = Statistics.builder();
        Statistics inputStatistics = context.getChildStatistics(0);
        builder.addColumnStatistics(inputStatistics.getColumnStatistics());
        builder.addScanOutputRows(inputStatistics.getScanOutputRows());

        analyticCall.forEach((key, value) -> builder.addColumnStatistic(
                key, estimateWindowCall(value, inputStatistics, partitionExpressions)));

        builder.setOutputRowCount(inputStatistics.getOutputRowCount());

        context.setStatistics(builder.build());
        return visitOperator(context.getOp(), context);
    }

    private static ColumnStatistic estimateWindowCall(CallOperator call, Statistics inputStatistics,
                                                      List<ScalarOperator> partitionExpressions) {
        if (!FunctionSet.ROW_NUMBER.equals(call.getFnName())) {
            return ExpressionStatisticCalculator.calculate(call, inputStatistics);
        }
        double rowCount = inputStatistics.getOutputRowCount();
        OptionalDouble rowsPerPartition = estimateRowsPerPartition(partitionExpressions, inputStatistics, rowCount);
        if (rowsPerPartition.isEmpty()) {
            return ColumnStatistic.unknown();
        }
        return ColumnStatistic.builder()
                .setMinValue(1)
                .setMaxValue(rowsPerPartition.getAsDouble())
                .setDistinctValuesCount(rowsPerPartition.getAsDouble())
                .setNullsFraction(0)
                .setAverageRowSize(call.getType().getTypeSize())
                .build();
    }

    // The window partitions are the groups a GROUP BY on the partition columns would produce, so the average
    // partition size follows from that group count. Assumes partitions are evenly sized.
    private static OptionalDouble estimateRowsPerPartition(List<ScalarOperator> partitionExpressions,
                                                           Statistics inputStatistics, double rowCount) {
        if (partitionExpressions.isEmpty()) {
            return OptionalDouble.of(rowCount);
        }
        if (!partitionExpressions.stream().allMatch(ScalarOperator::isColumnRef)) {
            // TODO: Estimate NDV for non-column partition expressions when expression statistics support it.
            return OptionalDouble.empty();
        }

        // Duplicate partition keys (e.g. PARTITION BY pk, pk) do not create extra partitions, so deduplicate
        // before estimating the group count to avoid multiplying the cardinality for the same column.
        List<ColumnRefOperator> partitionColumns = partitionExpressions.stream()
                .map(ScalarOperator::<ColumnRefOperator>cast)
                .distinct()
                .collect(Collectors.toList());

        // Without statistics on an uncovered partition column, computeGroupByStatistics falls back to default
        // group-by coefficients that would fabricate a confident, tight per-partition size (and range) from no
        // information. Combined NDV statistics can still cover unknown individual columns, so preserve them.
        Pair<Set<ColumnRefOperator>, MultiColumnCombinedStats> mcStats =
                inputStatistics.getLargestSubsetMCStats(new HashSet<>(partitionColumns));
        Set<ColumnRefOperator> columnsWithMultiColumnStats =
                mcStats == null ? Collections.emptySet() : mcStats.first;
        if (partitionColumns.stream().anyMatch(column ->
                !columnsWithMultiColumnStats.contains(column) &&
                        inputStatistics.getColumnStatistic(column).isUnknown())) {
            return OptionalDouble.empty();
        }

        double partitionCount = computeGroupByStatistics(partitionColumns, inputStatistics, new HashMap<>());
        return OptionalDouble.of(rowCount / Math.max(1, partitionCount));
    }

    public Statistics estimateStatistics(List<ScalarOperator> predicateList, Statistics statistics) {
        if (predicateList.isEmpty()) {
            return statistics;
        }

        // Chain the estimation so every predicate's selectivity is applied, not only the last one.
        Statistics result = statistics;
        for (ScalarOperator predicate : predicateList) {
            result = PredicateStatisticsCalculator.statisticsCalculate(predicate, result);
        }

        // avoid sample statistics filter all data, save one rows least
        if (statistics.getOutputRowCount() > 0 && result.getOutputRowCount() == 0) {
            return result.withOutputRowCount(1);
        }
        return result;
    }

    @Override
    public Void visitLogicalLimit(LogicalLimitOperator node, ExpressionContext context) {
        Statistics inputStatistics = context.getChildStatistics(0);

        Statistics.Builder builder = Statistics.builder();
        builder.addColumnStatistics(inputStatistics.getColumnStatistics());
        builder.addScanOutputRows(inputStatistics.getScanOutputRows());
        builder.setOutputRowCount(node.getLimit());

        context.setStatistics(builder.build());
        return visitOperator(node, context);
    }

    @Override
    public Void visitPhysicalLimit(PhysicalLimitOperator node, ExpressionContext context) {
        Statistics inputStatistics = context.getChildStatistics(0);

        Statistics.Builder builder = Statistics.builder();
        builder.addColumnStatistics(inputStatistics.getColumnStatistics());
        builder.addScanOutputRows(inputStatistics.getScanOutputRows());
        builder.setOutputRowCount(node.getLimit());

        context.setStatistics(builder.build());
        return visitOperator(node, context);
    }

    @Override
    public Void visitLogicalCTEAnchor(LogicalCTEAnchorOperator node, ExpressionContext context) {
        context.setStatistics(context.getChildStatistics(1));
        return visitOperator(node, context);
    }

    @Override
    public Void visitPhysicalCTEAnchor(PhysicalCTEAnchorOperator node, ExpressionContext context) {
        context.setStatistics(context.getChildStatistics(1));
        return visitOperator(node, context);
    }

    @Override
    public Void visitLogicalCTEConsume(LogicalCTEConsumeOperator node, ExpressionContext context) {
        return computeCTEConsume(node, context, node.getCteId(), node.getCteOutputColumnRefMap());
    }

    @Override
    public Void visitPhysicalCTEConsume(PhysicalCTEConsumeOperator node, ExpressionContext context) {
        return computeCTEConsume(node, context, node.getCteId(), node.getCteOutputColumnRefMap());
    }

    private Void computeCTEConsume(Operator node, ExpressionContext context, int cteId,
                                   Map<ColumnRefOperator, ColumnRefOperator> columnRefMap) {

        if (!context.getChildrenStatistics().isEmpty() && context.getChildStatistics(0) != null) {
            //  use the statistics of children first
            context.setStatistics(context.getChildStatistics(0));
            Projection projection = node.getProjection();
            if (projection != null) {
                Statistics.Builder statisticsBuilder = Statistics.buildFrom(context.getStatistics());
                for (ColumnRefOperator columnRefOperator : projection.getColumnRefMap().keySet()) {
                    ScalarOperator mapOperator = projection.getColumnRefMap().get(columnRefOperator);
                    statisticsBuilder.addColumnStatistic(columnRefOperator,
                            ExpressionStatisticCalculator.calculate(mapOperator, context.getStatistics()));
                }
                context.setStatistics(statisticsBuilder.build());
            }
            return null;
        }

        // None children, may force CTE, use the statistics of producer
        Optional<Statistics> produceStatisticsOp = optimizerContext.getCteContext().getCTEStatistics(cteId);
        Preconditions.checkState(produceStatisticsOp.isPresent(),
                "cannot obtain cte statistics for %s", node);
        Statistics produceStatistics = produceStatisticsOp.get();
        Statistics.Builder builder = Statistics.builder();
        for (ColumnRefOperator ref : columnRefMap.keySet()) {
            ColumnRefOperator produceRef = columnRefMap.get(ref);
            ColumnStatistic statistic = produceStatistics.getColumnStatistic(produceRef);
            builder.addColumnStatistic(ref, statistic);
        }

        builder.setOutputRowCount(produceStatistics.getOutputRowCount());
        context.setStatistics(builder.build());
        return visitOperator(node, context);
    }

    @Override
    public Void visitLogicalCTEProduce(LogicalCTEProduceOperator node, ExpressionContext context) {
        Statistics statistics = context.getChildStatistics(0);
        context.setStatistics(statistics);
        optimizerContext.getCteContext().addCTEStatistics(node.getCteId(), context.getChildStatistics(0));
        return visitOperator(node, context);
    }

    @Override
    public Void visitPhysicalCTEProduce(PhysicalCTEProduceOperator node, ExpressionContext context) {
        Statistics statistics = context.getChildStatistics(0);
        context.setStatistics(statistics);
        optimizerContext.getCteContext().addCTEStatistics(node.getCteId(), context.getChildStatistics(0));
        return visitOperator(node, context);
    }

    @Override
    public Void visitPhysicalNoCTE(PhysicalNoCTEOperator node, ExpressionContext context) {
        context.setStatistics(context.getChildStatistics(0));
        return visitOperator(node, context);
    }

    // The scan predicate without the conjuncts whose selectivity the scan's row count already includes
    // (ScanPredicateStatistics).
    @VisibleForTesting
    public ScalarOperator removePartitionPredicate(ScalarOperator predicate, Operator operator,
                                                   Statistics scanStatistics) {
        return scanPredicateStatistics().selectivityPredicate(predicate, operator, scanStatistics);
    }

    private ScanPredicateStatistics scanPredicateStatistics() {
        return new ScanPredicateStatistics(this::estimateStatistics,
                optimizerContext == null ? null : optimizerContext.getSessionVariable());
    }

    private long extractDistinctPartitionValues(ListPartitionInfo listPartitionInfo, Collection<Long> selectedPartitionId,
                                                int partitionColIdx) {
        Set<String> distinctValues = Sets.newHashSet();
        for (long partitionId : selectedPartitionId) {
            if (listPartitionInfo.getIdToMultiValues().containsKey(partitionId)) {
                List<List<String>> values = listPartitionInfo.getIdToMultiValues().get(partitionId);
                values.forEach(v -> distinctValues.add(v.get(partitionColIdx)));
            } else if (listPartitionInfo.getIdToValues().containsKey(partitionId)) {
                distinctValues.addAll(listPartitionInfo.getIdToValues().get(partitionId));
            }

        }
        return Math.max(1, distinctValues.size());
    }
}
