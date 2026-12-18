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
import com.starrocks.connector.statistics.StatisticsUtils;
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
import com.starrocks.sql.optimizer.statistics.Bucket;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.Histogram;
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
import java.util.function.Function;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class HybridScanStatsPolicyTest {
    private static final ColumnRefOperator C1 = new ColumnRefOperator(1, IntegerType.INT, "c1", true);
    // the partition source column: the table is partitioned by day(ts) or identity(ts)
    private static final ColumnRefOperator TS = new ColumnRefOperator(2, IntegerType.INT, "ts", true);

    private long previousBudget;

    // 1 s for one scan
    @BeforeEach
    public void setBudget() {
        previousBudget = Config.external_scan_stats_planning_budget_ms;
        Config.external_scan_stats_planning_budget_ms = 1000;
    }

    @AfterEach
    public void restoreBudget() {
        Config.external_scan_stats_planning_budget_ms = previousBudget;
    }

    // A file-level plan reading `coldManifests` manifests and `entries` entries, not shared with other scans.
    private static ScanStatsPlan plan(long coldManifests, long entries, List<ScalarOperator> applied,
                                      Function<ScanStatsDeadline, Statistics> collect) {
        return new ScanStatsPlan(null, new ScanStatsWork(coldManifests, entries, false), applied, collect);
    }

    private static ScanStatsPlan plan(long entries, Supplier<Statistics> collect) {
        return plan(0, entries, null, deadline -> collect.get());
    }

    private static final class FakeSources implements ScanStatsSources {
        final Statistics metadata;
        int metadataCalls;
        boolean blocked;
        boolean hasAnalyze = true;
        // ANALYZE statistics with every column unknown, as a blacklisted table reads them
        boolean unknownAnalyze;
        // only a histogram (UPDATE HISTOGRAM without a column ANALYZE): no row count
        boolean histogramOnlyAnalyze;
        // the histogram of the ANALYZE statistics, with the counts of the rows its collection read
        Histogram histogram;
        ScanStatsPlan partitionPlan;
        int partitionCollectCalls;
        // how long planning the file-level source takes
        long planningMillis;
        // the request the file-level source was last asked with
        ScanStatsRequest fileRequest;

        @Override
        public ScanStatsPlan fileMetadata(ScanStatsRequest request) {
            fileRequest = request;
            if (planningMillis > 0) {
                try {
                    Thread.sleep(planningMillis);
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
            }
            return partitionPlan;
        }

        // what the per-partition ANALYZE rows estimate for the predicate, NaN when they cannot
        double partitionRows = Double.NaN;
        // the conjuncts the per-partition rows applied; null for every conjunct of the predicate
        List<ScalarOperator> partitionApplied;

        FakeSources(Statistics metadata) {
            this.metadata = metadata;
        }

        // run when the policy looks up the ANALYZE statistics
        Runnable onAnalyzed = () -> { };

        @Override
        public Statistics analyzed(ScanStatsRequest request) {
            onAnalyzed.run();
            if (!hasAnalyze) {
                return null;
            }
            if (unknownAnalyze || histogramOnlyAnalyze) {
                ColumnStatistic c1 = !histogramOnlyAnalyze ? ColumnStatistic.unknown()
                        : ColumnStatistic.buildFrom(ColumnStatistic.unknown()).setHistogram(
                                new Histogram(List.of(new Bucket(0, 10, 40L, 5L)), Map.of("3", 10L))).build();
                return Statistics.builder().addColumnStatistic(C1, c1)
                        .setStatsSource(Statistics.StatsSource.ANALYZE).build();
            }
            return Statistics.builder().setOutputRowCount(100)
                    .addColumnStatistic(C1, ColumnStatistic.builder().setMinValue(0).setMaxValue(10)
                            .setDistinctValuesCount(10).setAverageRowSize(4).setNullsFraction(0)
                            .setHistogram(histogram).build())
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
        public PartitionRowsEstimate analyzedPartitionRows(ScanStatsRequest request, Statistics analyzed,
                                                           Supplier<Map<String, Pair<Double, Double>>> ranges) {
            if (Double.isNaN(partitionRows)) {
                return null;
            }
            List<ScalarOperator> applied = partitionApplied != null ? partitionApplied
                    : Utils.extractConjuncts(request.predicate());
            return new PartitionRowsEstimate(partitionRows, applied, Set.of("ts"));
        }
    }

    // The hybrid policy with the fake statistics blacklist of the sources.
    private static ScanStatsResult estimate(ScanStatsRequest request, FakeSources sources) {
        return new HybridScanStatsPolicy().estimate(request, sources, sources.blocked);
    }

    // One file-level collection over the sources' own plan and budget, without the blacklist (not a switch it reads).
    private static Statistics collect(ScanStatsRequest request, ScanStatsSources sources) {
        return new FileStatsCollectionRunner(request, ScanStatsSwitches.read(request, false),
                sources.fileSourceBudgetMs(request)).collect(() -> sources.fileMetadata(request));
    }

    private static Statistics metadata(boolean partitionGranular) {
        return metadata(partitionGranular, null);
    }

    private static Statistics metadata(boolean partitionGranular, List<ScalarOperator> applied) {
        return Statistics.builder().setOutputRowCount(5000)
                .addColumnStatistic(C1, ColumnStatistic.unknown())
                .setStatsSource(Statistics.StatsSource.TABLE_METADATA)
                .setRowCountGranularity(partitionGranular ? Statistics.RowCountGranularity.PARTITION
                        : Statistics.RowCountGranularity.TABLE).setAppliedConjuncts(applied).build();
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
        Mockito.when(table.getPartitionColumnGranules()).thenReturn(Map.of("ts", identity ? 0.0 : 86400.0));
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
            public PartitionRowsEstimate analyzedPartitionRows(ScanStatsRequest request, Statistics analyzed,
                                                               Supplier<Map<String, Pair<Double, Double>>> r) {
                return null;
            }
        };
        assertEquals(null, plain.fileMetadata(request(true)));
    }

    @Test
    public void testMetadataWithoutStatisticsFallsBackToDefault() {
        // no ANALYZE statistics and a connector that declines: the default statistics, applying nothing
        FakeSources sources = new FakeSources(null);
        sources.hasAnalyze = false;
        ScanStatsResult result = new AnalyzeScanStatsPolicy().estimate(request(false), sources, false);
        assertEquals(1, sources.metadataCalls);
        assertEquals(StatisticsUtils.buildDefaultStatistics(Set.of(C1)).getOutputRowCount(),
                result.scanStatistics().getOutputRowCount(), 0.001);
        assertEquals(Statistics.StatsSource.NONE, result.scanStatistics().getStatsSource());
        assertTrue(result.decisions().contains("no table metadata: default statistics"), result.decisions().toString());
    }

    @Test
    public void testPartitionPredicateOnlyPrunedByMetadataIsLeftToThePartitionRows() {
        // day(ts) partitions; ts IN (t1, t2) inside one day: the files kept already hold only those two values (200
        // rows), and the predicate is not absorbed exactly. The per-partition ANALYZE rows estimate it (200), not the
        // metadata rows times a whole-table NDV.
        ScalarOperator tsIn = in(TS, 1, 2);
        FakeSources sources = new FakeSources(metadata(true, List.of()));
        sources.partitionRows = 200;
        ScanStatsResult result = estimate(request(true, tsIn, false), sources);
        assertEquals(200, result.scanStatistics().getOutputRowCount(), 0.001);
        assertEquals(Statistics.StatsSource.ANALYZE_PARTITIONS, result.scanStatistics().getStatsSource());

        // ts IS NULL pruned to the NULL partition: the default estimate, not the metadata rows times the null fraction
        ScalarOperator tsIsNull = new IsNullPredicateOperator(false, TS);
        sources = new FakeSources(metadata(true, List.of()));
        result = estimate(request(true, tsIsNull, false), sources);
        assertEquals(Statistics.StatsSource.ANALYZE, result.scanStatistics().getStatsSource());

        // a range on day(ts) the metadata reports as applied (interpolated over whole days) is not exact either
        ScalarOperator tsGe = new BinaryPredicateOperator(BinaryType.GE, TS, ConstantOperator.createInt(10));
        sources = new FakeSources(Statistics.buildFrom(metadata(true, List.of(tsGe)))
                .setEstimatedConjuncts(List.of(tsGe)).build());
        sources.partitionRows = 25;
        result = estimate(request(true, tsGe, false), sources);
        assertEquals(25, result.scanStatistics().getOutputRowCount(), 0.001);
    }

    @Test
    public void testAbsorbedOrNonPartitionPredicatesKeepTheMetadataRowCount() {
        // an identity partition equality the planned files absorb exactly
        ScalarOperator tsEq = new BinaryPredicateOperator(BinaryType.EQ, TS, ConstantOperator.createInt(1));
        FakeSources sources = new FakeSources(metadata(true, List.of(tsEq)));
        assertEquals(5000, estimate(request(true, tsEq), sources)
                .scanStatistics().getOutputRowCount(), 0.001);
        // a predicate on another column only
        ScalarOperator c1Eq = new BinaryPredicateOperator(BinaryType.EQ, C1, ConstantOperator.createInt(1));
        sources = new FakeSources(metadata(true, List.of()));
        assertEquals(5000, estimate(request(true, c1Eq), sources)
                .scanStatistics().getOutputRowCount(), 0.001);
        // both: the absorbed partition equality and another column
        sources = new FakeSources(metadata(true, List.of(tsEq)));
        assertEquals(5000, estimate(request(true, Utils.compoundAnd(tsEq, c1Eq)),
                sources).scanStatistics().getOutputRowCount(), 0.001);
    }

    @Test
    public void testPerFileMetadataRowCountWithAnalyzedDistribution() {
        FakeSources sources = new FakeSources(metadata(true));
        ScanStatsResult result = estimate(request(true), sources);
        assertEquals(5000, result.scanStatistics().getOutputRowCount(), 0.001);
        assertEquals(Statistics.StatsSource.TABLE_METADATA_WITH_ANALYZE, result.scanStatistics().getStatsSource());
        assertEquals(10, result.scanStatistics().getColumnStatistic(C1).getDistinctValuesCount(), 0.001);
    }

    @Test
    public void testManifestLevelMetadataCountsTheWholeSnapshot() {
        // without a predicate the manifest list counts the current snapshot, which the ANALYZE row count may predate
        FakeSources sources = new FakeSources(metadata(false));
        ScanStatsResult result = estimate(request(true), sources);
        assertEquals(5000, result.scanStatistics().getOutputRowCount(), 0.001);
        assertEquals(Statistics.StatsSource.TABLE_METADATA_WITH_ANALYZE, result.scanStatistics().getStatsSource());
        assertEquals(10, result.scanStatistics().getColumnStatistic(C1).getDistinctValuesCount(), 0.001);
        // with one, whole manifests cannot tell the partitions apart: the ANALYZE rows estimate it
        ScalarOperator eq = new BinaryPredicateOperator(BinaryType.EQ, TS, ConstantOperator.createInt(1));
        result = estimate(request(true, eq), sources);
        assertEquals(Statistics.StatsSource.ANALYZE, result.scanStatistics().getStatsSource());
    }

    @Test
    public void testOtherFormatsDoNotReadMetadataWhenAnalyzed() {
        FakeSources sources = new FakeSources(metadata(true));
        ScanStatsResult result = estimate(request(false), sources);
        assertEquals(0, sources.metadataCalls);
        assertEquals(100, result.scanStatistics().getOutputRowCount(), 0.001);
    }
    @Test
    public void testBudgetIsReadWhenTheFileSourceStarts() {
        // the budget is read when the collection starts, after the ANALYZE statistics are looked up
        ScalarOperator eq = new BinaryPredicateOperator(BinaryType.EQ, TS, ConstantOperator.createInt(1));
        FakeSources sources = new FakeSources(metadata(false));
        sources.partitionPlan = plan(1, () -> {
            sources.partitionCollectCalls++;
            return Statistics.buildFrom(metadata(false, List.of(eq)))
                    .setRowCountGranularity(Statistics.RowCountGranularity.PARTITION).build();
        });
        Config.external_scan_stats_planning_budget_ms = 0;
        sources.onAnalyzed = () -> Config.external_scan_stats_planning_budget_ms = 1000;
        estimate(request(true, eq), sources);
        assertEquals(1, sources.partitionCollectCalls);

        FakeSources off = new FakeSources(metadata(false));
        off.partitionPlan = plan(1, () -> {
            throw new AssertionError("the file-level source was turned off before it started");
        });
        Config.external_scan_stats_planning_budget_ms = 1000;
        off.onAnalyzed = () -> Config.external_scan_stats_planning_budget_ms = 0;
        estimate(request(true, eq), off);
        assertEquals(null, off.fileRequest);
    }

    @Test
    public void testFileSourceBudgetAndAnalyzedDistribution() {
        ScalarOperator eq = new BinaryPredicateOperator(BinaryType.EQ, TS, ConstantOperator.createInt(1));
        FakeSources sources = new FakeSources(metadata(false));
        sources.partitionPlan = plan(1, () -> {
            sources.partitionCollectCalls++;
            return Statistics.buildFrom(metadata(false, List.of(eq)))
                    .setRowCountGranularity(Statistics.RowCountGranularity.PARTITION).build();
        });
        ScanStatsResult result = estimate(request(true, eq), sources);
        assertEquals(5000, result.scanStatistics().getOutputRowCount());
        assertEquals(10, result.scanStatistics().getColumnStatistic(C1).getDistinctValuesCount());
        assertEquals(List.of(eq), result.scanStatistics().getAppliedConjuncts());
        assertEquals(0, sources.metadataCalls);
        assertEquals(1, sources.partitionCollectCalls);
        // paired with the ANALYZE distribution: the bounds of the other conjuncts' columns are asked for
        assertTrue(sources.fileRequest.predicateColumnBounds());

        // 1,000,000 entries at 20 us are 20 s: over the 1 s scan budget
        sources.partitionPlan = plan(1_000_000, () -> {
            throw new AssertionError("An over-budget source must not be collected");
        });
        result = estimate(request(true, eq), sources);
        assertEquals(Statistics.StatsSource.ANALYZE, result.scanStatistics().getStatsSource());
    }

    @Test
    public void testInterpolatedPartitionConjunctIsLeftToThePartitionRowsWhenTheyAnswer() {
        // a range on day(ts) that may keep a day in part. The exact collection declines at the partly kept day; the
        // estimating one interpolates it.
        ScalarOperator tsGe = new BinaryPredicateOperator(BinaryType.GE, TS, ConstantOperator.createInt(10));
        Statistics interpolated = Statistics.buildFrom(metadata(false, List.of(tsGe)))
                .setEstimatedConjuncts(List.of(tsGe))
                .setRowCountGranularity(Statistics.RowCountGranularity.PARTITION).build();
        int[] calls = new int[2];
        ScanStatsPlan plan = new ScanStatsPlan("key", new ScanStatsWork(0, 1, false), List.of(tsGe), List.of(tsGe),
                (deadline, interpolate) -> {
                    calls[interpolate ? 0 : 1]++;
                    return interpolate ? interpolated : null;
                });

        // the per-partition ANALYZE rows answer: only the exact count is asked for, and they estimate the range
        FakeSources sources = new FakeSources(metadata(false));
        sources.partitionRows = 25;
        sources.partitionPlan = plan;
        ScanStatsResult result = estimate(request(true, tsGe, false), sources);
        assertEquals(25, result.scanStatistics().getOutputRowCount(), 0.001);
        assertEquals(0, calls[0]);
        assertEquals(1, calls[1]);

        // they cannot answer (a bound they do not resolve): the interpolated count is absorbed
        sources = new FakeSources(metadata(false));
        sources.partitionPlan = plan;
        result = estimate(request(true, tsGe, false), sources);
        assertEquals(5000, result.scanStatistics().getOutputRowCount(), 0.001);
        assertEquals(Statistics.StatsSource.TABLE_METADATA_WITH_ANALYZE, result.scanStatistics().getStatsSource());
        assertEquals(1, calls[0]);

        // rows that apply only some of the partition conjuncts cannot estimate the partly kept partitions: the
        // interpolated count is absorbed
        sources = new FakeSources(metadata(false));
        sources.partitionRows = 25;
        sources.partitionApplied = List.of();
        sources.partitionPlan = plan;
        result = estimate(request(true, tsGe, false), sources);
        assertEquals(5000, result.scanStatistics().getOutputRowCount(), 0.001);
        assertEquals(Statistics.StatsSource.TABLE_METADATA_WITH_ANALYZE, result.scanStatistics().getStatsSource());

        // a count that is exact anyway stands either way
        sources = new FakeSources(metadata(false));
        sources.partitionRows = 25;
        sources.partitionPlan = plan(1, () -> Statistics.buildFrom(metadata(false, List.of(tsGe)))
                .setRowCountGranularity(Statistics.RowCountGranularity.PARTITION).build());
        result = estimate(request(true, tsGe, false), sources);
        assertEquals(5000, result.scanStatistics().getOutputRowCount(), 0.001);
    }

    @Test
    public void testZeroBudgetDoesNotPrepareFileSource() {
        Config.external_scan_stats_planning_budget_ms = 0;
        ScanStatsSources sources = Mockito.mock(ScanStatsSources.class);
        ScalarOperator eq = new BinaryPredicateOperator(BinaryType.EQ, TS, ConstantOperator.createInt(1));
        assertEquals(null, collect(request(true, eq), sources));
        // the budget is 0, so the file-level source is not prepared
        Mockito.verify(sources, Mockito.never()).fileMetadata(Mockito.any());
    }

    @Test
    public void testFileSourceNotCollectedForLimit() {
        FakeSources sources = new FakeSources(metadata(false));
        sources.partitionPlan = plan(1, () -> {
            throw new AssertionError("Must retain lazy LIMIT planning");
        });
        ScanStatsRequest original = request(true,
                new BinaryPredicateOperator(BinaryType.EQ, TS, ConstantOperator.createInt(1)));
        ScanStatsRequest limited = new ScanStatsRequest(original.session(), original.catalogName(), original.table(),
                original.columns(), original.partitionKeys(), original.predicate(), 10, original.versionRange());
        assertEquals(null, collect(limited, sources));
        // a scan without a predicate is counted as a whole
        Statistics whole = metadata(false);
        sources.partitionPlan = plan(1, () -> whole);
        assertEquals(whole, collect(request(true), sources));
    }

    // A statistics connection reads no statistics for its table: a NaN row count would make every plan cost NaN.
    @Test
    public void testBlacklistWithoutAnalyzeGetsDefaultRowCount() {
        FakeSources sources = new FakeSources(metadata(false));
        sources.blocked = true;
        sources.unknownAnalyze = true;
        assertEquals(1, estimate(request(true), sources).scanStatistics().getOutputRowCount());
        sources.unknownAnalyze = false;
        sources.histogramOnlyAnalyze = true;
        assertEquals(1, estimate(request(true), sources).scanStatistics().getOutputRowCount());
        sources.hasAnalyze = false;
        assertEquals(1, estimate(request(true), sources).scanStatistics().getOutputRowCount());
        assertEquals(0, sources.metadataCalls);
    }

    // A histogram collected over 1M rows next to column statistics of 100 rows: scaled once, to the chosen row count,
    // so the most common value keeps its 90% share instead of being rounded through the older row count first.
    @Test
    public void testHistogramScaledOnceToTheChosenRowCount() {
        FakeSources sources = new FakeSources(metadata(false));
        sources.histogram = new Histogram(List.of(new Bucket(0, 10, 100000L, 5000L)), Map.of("3", 900000L));
        // the metadata row count of an Iceberg table
        Histogram hybrid = estimate(request(true), sources).scanStatistics().getColumnStatistic(C1).getHistogram();
        assertEquals(4500L, hybrid.getMCV().get("3"));
        // the ANALYZE row count of a table without file-level metadata
        Histogram analyze = estimate(request(false), sources).scanStatistics().getColumnStatistic(C1).getHistogram();
        assertEquals(90L, analyze.getMCV().get("3"));
    }

    // A histogram alone has no row count: the metadata gives it, and the histogram is kept.
    @Test
    public void testHistogramWithoutColumnStatisticsUsesMetadataRowCount() {
        FakeSources sources = new FakeSources(metadata(false));
        sources.histogramOnlyAnalyze = true;
        Statistics statistics = estimate(request(true), sources).scanStatistics();
        assertEquals(5000, statistics.getOutputRowCount());
        assertNotNull(statistics.getColumnStatistic(C1).getHistogram());
    }

    @Test
    public void testFileSourceRespectsBlacklistAndSingleTableSwitch() {
        ScalarOperator eq = new BinaryPredicateOperator(BinaryType.EQ, TS, ConstantOperator.createInt(1));
        FakeSources sources = new FakeSources(metadata(false));
        sources.partitionPlan = plan(1, () -> {
            throw new AssertionError("Metadata statistics are disabled");
        });
        sources.blocked = true;
        ScanStatsRequest request = request(true, eq);
        assertEquals(Statistics.StatsSource.ANALYZE,
                estimate(request, sources).scanStatistics().getStatsSource());
        sources.blocked = false;
        request.session().setSourceTablesCount(1);
        request.session().getSessionVariable().setDisableTableStatsFromMetadataForSingleTable(true);
        assertEquals(Statistics.StatsSource.ANALYZE,
                estimate(request, sources).scanStatistics().getStatsSource());
        assertEquals(0, sources.metadataCalls);
    }

    @Test
    public void testFileSourceWorksWithoutAnalyze() {
        ScalarOperator eq = new BinaryPredicateOperator(BinaryType.EQ, TS, ConstantOperator.createInt(1));
        FakeSources sources = new FakeSources(metadata(false));
        sources.hasAnalyze = false;
        sources.partitionPlan = plan(1, () -> Statistics.buildFrom(metadata(false, List.of(eq)))
                .setRowCountGranularity(Statistics.RowCountGranularity.PARTITION).build());
        ScanStatsResult result = estimate(request(true, eq), sources);
        assertEquals(5000, result.scanStatistics().getOutputRowCount());
        assertEquals(List.of(eq), result.scanStatistics().getAppliedConjuncts());
        assertEquals(0, sources.metadataCalls);
        // the metadata statistics stand alone: nothing more than the switch asks for
        assertFalse(sources.fileRequest.predicateColumnBounds());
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
        sources.partitionPlan = plan(1, 1, List.of(eq), deadline -> {
            throw new AssertionError("A count the policy would reject must not be collected");
        });
        ScanStatsRequest request = request(true, com.starrocks.sql.optimizer.Utils.compoundAnd(eq, mixed));
        assertEquals(Statistics.StatsSource.ANALYZE,
                estimate(request, sources).scanStatistics().getStatsSource());
        // The analyze policy uses any count the source can give, so it still collects.
        sources.partitionPlan = plan(1, 1, List.of(eq), deadline -> null);
        assertEquals(null, collect(request, sources));
    }

    @Test
    public void testManifestOpensCountAgainstTheScanBudget() {
        // 50 cold manifests at 20 ms are the whole 1 s budget; one more is over it
        ScalarOperator eq = new BinaryPredicateOperator(BinaryType.EQ, TS, ConstantOperator.createInt(1));
        FakeSources sources = new FakeSources(metadata(false));
        sources.partitionPlan = plan(51, 51, List.of(eq), deadline -> {
            throw new AssertionError("Too many manifest opens must not be collected");
        });
        assertEquals(null, collect(request(true, eq), sources));
        sources.partitionPlan = plan(50, 0, List.of(eq), deadline -> null);
        assertEquals(null, collect(request(true, eq), sources));
    }

    @Test
    public void testCollectedStatisticsAreReusedWithinTheQuery() {
        ScalarOperator eq = new BinaryPredicateOperator(BinaryType.EQ, TS, ConstantOperator.createInt(1));
        ScanStatsRequest request = request(true, eq);
        Statistics collected = metadata(false);
        FakeSources sources = new FakeSources(collected);
        int[] calls = new int[1];
        sources.partitionPlan = new ScanStatsPlan("t1@1|ts=1", new ScanStatsWork(1, 10, false), null,
                deadline -> {
                    calls[0]++;
                    return collected;
                });
        assertEquals(collected, collect(request, sources));
        assertEquals(collected, collect(request, sources));
        assertEquals(1, calls[0]);
    }

    @Test
    public void testPlanningCountsAgainstTheDeadline() {
        ScalarOperator eq = new BinaryPredicateOperator(BinaryType.EQ, TS, ConstantOperator.createInt(1));
        Config.external_scan_stats_planning_budget_ms = 10;
        FakeSources sources = new FakeSources(metadata(false));
        // planning the source alone runs past the deadline (1.5 x 10 ms): nothing is collected
        sources.planningMillis = 50;
        sources.partitionPlan = plan(0, 1, null, deadline -> {
            throw new AssertionError("A scan past its deadline must not be collected");
        });
        assertEquals(null, collect(request(true, eq), sources));
    }

    @Test
    public void testTimedOutCollectionIsNotRetriedWithinTheQuery() {
        ScalarOperator eq = new BinaryPredicateOperator(BinaryType.EQ, TS, ConstantOperator.createInt(1));
        ScanStatsRequest request = request(true, eq);
        Statistics collected = metadata(false);
        FakeSources sources = new FakeSources(collected);
        Config.external_scan_stats_planning_budget_ms = 10;
        int[] calls = new int[1];
        // the collection finishes, but past its deadline: its result is dropped
        sources.partitionPlan = new ScanStatsPlan("t1@1|ts=1", new ScanStatsWork(0, 1, false), null,
                deadline -> {
                    calls[0]++;
                    while (!deadline.passed()) {
                        Thread.onSpinWait();
                    }
                    return collected;
                });
        assertEquals(null, collect(request, sources));
        // the same scan derived again in the query does not spend its budget again
        assertEquals(null, collect(request, sources));
        assertEquals(1, calls[0]);
        // under another budget it is tried again
        Config.external_scan_stats_planning_budget_ms = 20;
        assertEquals(null, collect(request, sources));
        assertEquals(2, calls[0]);
    }

    @Test
    public void testCollectionGetsTheDeadline() {
        ScalarOperator eq = new BinaryPredicateOperator(BinaryType.EQ, TS, ConstantOperator.createInt(1));
        FakeSources sources = new FakeSources(metadata(false));
        ScanStatsDeadline[] seen = new ScanStatsDeadline[1];
        sources.partitionPlan = plan(0, 10, null, deadline -> {
            seen[0] = deadline;
            return null;
        });
        assertEquals(null, collect(request(true, eq), sources));
        assertEquals(false, seen[0].passed());
        assertEquals(true, ScanStatsDeadline.afterMillis(-1).passed());
        assertEquals(false, ScanStatsDeadline.NONE.passed());
    }
}
