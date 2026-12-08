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
package com.starrocks.sql.optimizer.statistics.scan;

import com.starrocks.catalog.Column;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.common.Pair;
import com.starrocks.common.tvr.TvrTableSnapshot;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.OptimizerFactory;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.type.IntegerType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class HybridScanStatsPolicyTest {
    private static final ColumnRefOperator C1 = new ColumnRefOperator(1, IntegerType.INT, "c1", true);
    // the partition source column: the table is partitioned by day(ts) or identity(ts)
    private static final ColumnRefOperator TS = new ColumnRefOperator(2, IntegerType.INT, "ts", true);

    private long previousPartitionBudget;

    @BeforeEach
    public void enablePartitionSource() {
        previousPartitionBudget = Config.iceberg_partition_stats_max_manifest_entries;
        Config.iceberg_partition_stats_max_manifest_entries = 5_000_000;
    }

    @AfterEach
    public void restorePartitionBudget() {
        Config.iceberg_partition_stats_max_manifest_entries = previousPartitionBudget;
    }

    private static final class FakeSources implements ScanStatsSources {
        final Statistics metadata;
        int metadataCalls;
        boolean blocked;
        boolean hasAnalyze = true;
        PartitionStatsPlan partitionPlan;
        int partitionCollectCalls;

        @Override
        public PartitionStatsPlan partitionMetadata(ScanStatsRequest request) {
            return partitionPlan;
        }

        // what the per-partition ANALYZE rows estimate for the predicate, NaN when they cannot
        double partitionRows = Double.NaN;

        FakeSources(Statistics metadata) {
            this.metadata = metadata;
        }

        @Override
        public Statistics analyzed(ScanStatsRequest request) {
            if (!hasAnalyze) {
                return null;
            }
            return Statistics.builder().setOutputRowCount(100)
                    .addColumnStatistic(C1, ColumnStatistic.builder().setMinValue(0).setMaxValue(10)
                            .setDistinctValuesCount(10).setAverageRowSize(4).build())
                    .setStatsSource(Statistics.StatsSource.ANALYZE).build();
        }

        @Override
        public Statistics connectorMetadata(ScanStatsRequest request) {
            metadataCalls++;
            return metadata;
        }

        @Override
        public Map<String, Pair<Double, Double>> partitionSourceColumnRanges(ScanStatsRequest request) {
            return Map.of();
        }

        @Override
        public double analyzedPartitionRows(ScanStatsRequest request, Statistics analyzed,
                                            Supplier<Map<String, Pair<Double, Double>>> ranges) {
            return partitionRows;
        }

        @Override
        public boolean isMetadataStatisticsBlocked(ScanStatsRequest request) {
            return blocked;
        }
    }

    private static Statistics metadata(boolean fileGranular) {
        return metadata(fileGranular, null);
    }

    private static Statistics metadata(boolean fileGranular, List<ScalarOperator> applied) {
        return Statistics.builder().setOutputRowCount(5000)
                .addColumnStatistic(C1, ColumnStatistic.unknown())
                .setStatsSource(Statistics.StatsSource.TABLE_METADATA)
                .setFileGranularRowCount(fileGranular).setAppliedConjuncts(applied).build();
    }

    private static ScanStatsRequest request(boolean iceberg) {
        return request(iceberg, null);
    }

    private static ScanStatsRequest request(boolean iceberg, ScalarOperator predicate) {
        return request(iceberg, predicate, true);
    }

    // ts is an identity partition column, or a transformed one (day(ts))
    private static ScanStatsRequest request(boolean iceberg, ScalarOperator predicate, boolean identity) {
        Table table = Mockito.mock(Table.class);
        Mockito.when(table.getIdentityPartitionColumnNames()).thenReturn(identity ? Set.of("ts") : Set.of());
        Mockito.when(table.isIcebergTable()).thenReturn(iceberg);
        Mockito.when(table.getName()).thenReturn("t1");
        Mockito.when(table.getPartitionSourceColumnNames()).thenReturn(Set.of("ts"));
        OptimizerContext session = OptimizerFactory.mockContext(new ColumnRefFactory());
        // a two-table query: single-table queries keep the default without metadata
        session.getSessionVariable().setDisableTableStatsFromMetadataForSingleTable(false);
        return new ScanStatsRequest(session, "catalog", table, Map.of(C1, new Column("c1", IntegerType.INT),
                TS, new Column("ts", IntegerType.INT)), List.of(), predicate, -1, TvrTableSnapshot.of(Optional.of(1L)));
    }

    private static ScalarOperator in(ColumnRefOperator column, int... values) {
        List<ScalarOperator> children = new ArrayList<>();
        children.add(column);
        for (int value : values) {
            children.add(ConstantOperator.createInt(value));
        }
        return new InPredicateOperator(false, children);
    }

    @Test
    public void testSourcesWithoutPartitionStatisticsReportNone() {
        ScanStatsSources plain = new ScanStatsSources() {
            @Override
            public Statistics analyzed(ScanStatsRequest request) {
                return null;
            }

            @Override
            public Statistics connectorMetadata(ScanStatsRequest request) {
                return null;
            }

            @Override
            public Map<String, Pair<Double, Double>> partitionSourceColumnRanges(ScanStatsRequest request) {
                return Map.of();
            }

            @Override
            public double analyzedPartitionRows(ScanStatsRequest request, Statistics analyzed,
                                                Supplier<Map<String, Pair<Double, Double>>> r) {
                return Double.NaN;
            }

            @Override
            public boolean isMetadataStatisticsBlocked(ScanStatsRequest request) {
                return false;
            }
        };
        assertEquals(null, plain.partitionMetadata(request(true)));
    }

    @Test
    public void testPartitionPredicateOnlyPrunedByMetadataIsLeftToThePartitionRows() {
        // day(ts) partitions; ts IN (t1, t2) inside one day: the files kept already hold only those two values (200
        // rows), and the predicate is not absorbed exactly. The per-partition ANALYZE rows estimate it (200), not the
        // metadata rows times a whole-table NDV.
        ScalarOperator tsIn = in(TS, 1, 2);
        FakeSources sources = new FakeSources(metadata(true, List.of()));
        sources.partitionRows = 200;
        ScanStatsResult result = new HybridScanStatsPolicy().estimate(request(true, tsIn, false), sources);
        assertEquals(200, result.scanStatistics().getOutputRowCount(), 0.001);
        assertEquals(Statistics.StatsSource.ANALYZE_PARTITIONS, result.scanStatistics().getStatsSource());

        // ts IS NULL pruned to the NULL partition: the default estimate, not the metadata rows times the null fraction
        ScalarOperator tsIsNull = new IsNullPredicateOperator(false, TS);
        sources = new FakeSources(metadata(true, List.of()));
        result = new HybridScanStatsPolicy().estimate(request(true, tsIsNull, false), sources);
        assertEquals(Statistics.StatsSource.ANALYZE, result.scanStatistics().getStatsSource());

        // a range on day(ts) the metadata reports as applied (interpolated over whole days) is not exact either
        ScalarOperator tsGe = new BinaryPredicateOperator(BinaryType.GE, TS, ConstantOperator.createInt(10));
        sources = new FakeSources(metadata(true, List.of(tsGe)));
        sources.partitionRows = 25;
        result = new HybridScanStatsPolicy().estimate(request(true, tsGe, false), sources);
        assertEquals(25, result.scanStatistics().getOutputRowCount(), 0.001);
    }

    @Test
    public void testAbsorbedOrNonPartitionPredicatesKeepTheMetadataRowCount() {
        // an identity partition equality the planned files absorb exactly
        ScalarOperator tsEq = new BinaryPredicateOperator(BinaryType.EQ, TS, ConstantOperator.createInt(1));
        FakeSources sources = new FakeSources(metadata(true, List.of(tsEq)));
        assertEquals(5000, new HybridScanStatsPolicy().estimate(request(true, tsEq), sources)
                .scanStatistics().getOutputRowCount(), 0.001);
        // a predicate on another column only
        ScalarOperator c1Eq = new BinaryPredicateOperator(BinaryType.EQ, C1, ConstantOperator.createInt(1));
        sources = new FakeSources(metadata(true, List.of()));
        assertEquals(5000, new HybridScanStatsPolicy().estimate(request(true, c1Eq), sources)
                .scanStatistics().getOutputRowCount(), 0.001);
        // both: the absorbed partition equality and another column
        sources = new FakeSources(metadata(true, List.of(tsEq)));
        assertEquals(5000, new HybridScanStatsPolicy().estimate(request(true, Utils.compoundAnd(tsEq, c1Eq)),
                sources).scanStatistics().getOutputRowCount(), 0.001);
    }

    @Test
    public void testPerFileMetadataRowCountWithAnalyzedDistribution() {
        FakeSources sources = new FakeSources(metadata(true));
        ScanStatsResult result = new HybridScanStatsPolicy().estimate(request(true), sources);
        assertEquals(5000, result.scanStatistics().getOutputRowCount(), 0.001);
        assertEquals(Statistics.StatsSource.TABLE_METADATA, result.scanStatistics().getStatsSource());
        assertEquals(10, result.scanStatistics().getColumnStatistic(C1).getDistinctValuesCount(), 0.001);
    }

    @Test
    public void testManifestLevelMetadataKeepsTheDefault() {
        FakeSources sources = new FakeSources(metadata(false));
        ScanStatsResult result = new HybridScanStatsPolicy().estimate(request(true), sources);
        assertEquals(100, result.scanStatistics().getOutputRowCount(), 0.001);
        assertEquals(Statistics.StatsSource.ANALYZE, result.scanStatistics().getStatsSource());
    }

    @Test
    public void testOtherFormatsDoNotReadMetadataWhenAnalyzed() {
        FakeSources sources = new FakeSources(metadata(true));
        ScanStatsResult result = new HybridScanStatsPolicy().estimate(request(false), sources);
        assertEquals(0, sources.metadataCalls);
        assertEquals(100, result.scanStatistics().getOutputRowCount(), 0.001);
    }
    @Test
    public void testPartitionSourceBudgetAndAnalyzedDistribution() {
        ScalarOperator eq = new BinaryPredicateOperator(BinaryType.EQ, TS, ConstantOperator.createInt(1));
        FakeSources sources = new FakeSources(metadata(false));
        sources.partitionPlan = new PartitionStatsPlan(1, () -> {
            sources.partitionCollectCalls++;
            return Statistics.buildFrom(metadata(false, List.of(eq)))
                    .setRowCountGranularity(Statistics.RowCountGranularity.PARTITION).build();
        });
        ScanStatsResult result = new HybridScanStatsPolicy().estimate(request(true, eq), sources);
        assertEquals(5000, result.scanStatistics().getOutputRowCount());
        assertEquals(10, result.scanStatistics().getColumnStatistic(C1).getDistinctValuesCount());
        assertEquals(List.of(eq), result.scanStatistics().getAppliedConjuncts());
        assertEquals(0, sources.metadataCalls);
        assertEquals(1, sources.partitionCollectCalls);

        sources.partitionPlan = new PartitionStatsPlan(Long.MAX_VALUE, () -> {
            throw new AssertionError("An over-budget source must not be collected");
        });
        result = new HybridScanStatsPolicy().estimate(request(true, eq), sources);
        assertEquals(Statistics.StatsSource.ANALYZE, result.scanStatistics().getStatsSource());
    }

    @Test
    public void testZeroBudgetDoesNotPreparePartitionSource() {
        Config.iceberg_partition_stats_max_manifest_entries = 0;
        ScanStatsSources sources = Mockito.mock(ScanStatsSources.class);
        ScalarOperator eq = new BinaryPredicateOperator(BinaryType.EQ, TS, ConstantOperator.createInt(1));
        assertEquals(null, ScanStatsPolicy.partitionMetadata(request(true, eq), sources));
        Mockito.verifyNoInteractions(sources);
    }

    @Test
    public void testPartitionSourceNotCollectedForLimitOrWithoutPredicate() {
        FakeSources sources = new FakeSources(metadata(false));
        sources.partitionPlan = new PartitionStatsPlan(1, () -> {
            throw new AssertionError("Must retain lazy LIMIT planning");
        });
        ScanStatsRequest original = request(true,
                new BinaryPredicateOperator(BinaryType.EQ, TS, ConstantOperator.createInt(1)));
        ScanStatsRequest limited = new ScanStatsRequest(original.session(), original.catalogName(), original.table(),
                original.columns(), original.partitionKeys(), original.predicate(), 10, original.versionRange());
        assertEquals(null, ScanStatsPolicy.partitionMetadata(limited, sources));
        assertEquals(null, ScanStatsPolicy.partitionMetadata(request(true), sources));
    }

    @Test
    public void testPartitionSourceRespectsBlacklistAndSingleTableSwitch() {
        ScalarOperator eq = new BinaryPredicateOperator(BinaryType.EQ, TS, ConstantOperator.createInt(1));
        FakeSources sources = new FakeSources(metadata(false));
        sources.partitionPlan = new PartitionStatsPlan(1, () -> {
            throw new AssertionError("Metadata statistics are disabled");
        });
        sources.blocked = true;
        ScanStatsRequest request = request(true, eq);
        assertEquals(Statistics.StatsSource.ANALYZE,
                new HybridScanStatsPolicy().estimate(request, sources).scanStatistics().getStatsSource());
        sources.blocked = false;
        request.session().setSourceTablesCount(1);
        request.session().getSessionVariable().setDisableTableStatsFromMetadataForSingleTable(true);
        assertEquals(Statistics.StatsSource.ANALYZE,
                new HybridScanStatsPolicy().estimate(request, sources).scanStatistics().getStatsSource());
        assertEquals(0, sources.metadataCalls);
    }

    @Test
    public void testPartitionSourceWorksWithoutAnalyze() {
        ScalarOperator eq = new BinaryPredicateOperator(BinaryType.EQ, TS, ConstantOperator.createInt(1));
        FakeSources sources = new FakeSources(metadata(false));
        sources.hasAnalyze = false;
        sources.partitionPlan = new PartitionStatsPlan(1, () -> Statistics.buildFrom(metadata(false, List.of(eq)))
                .setRowCountGranularity(Statistics.RowCountGranularity.PARTITION).build());
        ScanStatsResult result = new HybridScanStatsPolicy().estimate(request(true, eq), sources);
        assertEquals(5000, result.scanStatistics().getOutputRowCount());
        assertEquals(List.of(eq), result.scanStatistics().getAppliedConjuncts());
        assertEquals(0, sources.metadataCalls);
    }

    @Test
    public void testUnabsorbablePartitionPredicateSkipsCollection() {
        // ts = 1 AND (ts = 2 OR c1 = 3): the source can count ts = 1, but the disjunction on ts stays unabsorbed, so
        // the hybrid policy would drop the count. It must not read the manifests for it.
        ScalarOperator eq = new BinaryPredicateOperator(BinaryType.EQ, TS, ConstantOperator.createInt(1));
        ScalarOperator mixed = com.starrocks.sql.optimizer.Utils.compoundOr(
                new BinaryPredicateOperator(BinaryType.EQ, TS, ConstantOperator.createInt(2)),
                new BinaryPredicateOperator(BinaryType.EQ, C1, ConstantOperator.createInt(3)));
        FakeSources sources = new FakeSources(metadata(false));
        sources.partitionPlan = new PartitionStatsPlan(1, 1, List.of(eq), () -> {
            throw new AssertionError("A count the policy would reject must not be collected");
        });
        ScanStatsRequest request = request(true, com.starrocks.sql.optimizer.Utils.compoundAnd(eq, mixed));
        assertEquals(Statistics.StatsSource.ANALYZE,
                new HybridScanStatsPolicy().estimate(request, sources).scanStatistics().getStatsSource());
        // The analyze policy uses any count the source can give, so it still collects.
        sources.partitionPlan = new PartitionStatsPlan(1, 1, List.of(eq), () -> null);
        assertEquals(null, ScanStatsPolicy.partitionMetadata(request, sources));
    }

    @Test
    public void testManyManifestsDeclineBeforeCollection() {
        // At the test budget of 5,000,000 entries the source may open 10,000 manifests.
        ScalarOperator eq = new BinaryPredicateOperator(BinaryType.EQ, TS, ConstantOperator.createInt(1));
        FakeSources sources = new FakeSources(metadata(false));
        sources.partitionPlan = new PartitionStatsPlan(10_001, 10_001, List.of(eq), () -> {
            throw new AssertionError("Too many manifest opens must not be collected");
        });
        assertEquals(null, ScanStatsPolicy.partitionMetadata(request(true, eq), sources));
        sources.partitionPlan = new PartitionStatsPlan(10_000, 10_000, List.of(eq), () -> null);
        assertEquals(null, ScanStatsPolicy.partitionMetadata(request(true, eq), sources));
    }
}
