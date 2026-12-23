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

package com.starrocks.sql.optimizer.dump;

import com.starrocks.catalog.Column;
import com.starrocks.catalog.Table;
import com.starrocks.common.Pair;
import com.starrocks.common.tvr.TvrTableSnapshot;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.OptimizerFactory;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.optimizer.statistics.scan.AnalyzeScanStatsPolicy;
import com.starrocks.sql.optimizer.statistics.scan.HybridScanStatsPolicy;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsPlan;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsPolicy;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsRequest;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsResult;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsSources;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsWork;
import com.starrocks.type.IntegerType;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A scan estimated over recording sources, written into a dump and read back, is estimated alike over the replaying
 * sources on a replayed request whose column references and conjuncts are other objects; the replayed estimate never
 * asks the replay's own sources.
 */
public class ExternalScanStatsRecordTest {

    /** The column references and predicate of one scan; a replay builds its own (other ids, other objects). */
    private static final class Scan {
        final ColumnRefOperator c1;
        final ColumnRefOperator ts;
        final ScalarOperator eq;
        final ScalarOperator range;
        final ScanStatsRequest request;

        Scan(int firstId, int tsValue, long limit) {
            c1 = new ColumnRefOperator(firstId, IntegerType.INT, "c1", true);
            ts = new ColumnRefOperator(firstId + 1, IntegerType.INT, "ts", true);
            eq = new BinaryPredicateOperator(BinaryType.EQ, ts, ConstantOperator.createInt(tsValue));
            range = new BinaryPredicateOperator(BinaryType.GT, c1, ConstantOperator.createInt(5));
            Table table = Mockito.mock(Table.class);
            Mockito.when(table.getCatalogDBName()).thenReturn("db");
            Mockito.when(table.getName()).thenReturn("t1");
            Mockito.when(table.isIcebergTable()).thenReturn(true);
            Mockito.when(table.getIdentityPartitionColumnNames()).thenReturn(Set.of("ts"));
            Mockito.when(table.getPartitionSourceColumnNames()).thenReturn(Set.of("ts"));
            Mockito.when(table.getPartitionColumnGranules()).thenReturn(Map.of("ts", 0.0));
            OptimizerContext session = OptimizerFactory.mockContext(new ColumnRefFactory());
            session.getSessionVariable().setDisableTableStatsFromMetadataForSingleTable(false);
            request = new ScanStatsRequest(session, "catalog", table,
                    Map.of(c1, new Column("c1", IntegerType.INT), ts, new Column("ts", IntegerType.INT)), List.of(),
                    Utils.compoundAnd(eq, range), limit, TvrTableSnapshot.of(Optional.of(1L)));
        }

        Scan(int firstId) {
            this(firstId, 3, -1);
        }
    }

    /** Sources answering fixed statistics for one scan. */
    private static final class FakeSources implements ScanStatsSources {
        Statistics analyzed;
        Statistics connectorMetadata;
        Statistics count;
        ScanStatsPlan plan;
        long budgetMs = 1000;
        Map<String, Pair<Double, Double>> ranges = Map.of("ts", Pair.create(0.0, 10.0));
        double partitionRows = Double.NaN;
        Map<ColumnRefOperator, Long> analyzedAt = Map.of();

        @Override
        public Statistics analyzed(ScanStatsRequest request) {
            return analyzed;
        }

        @Override
        public Map<ColumnRefOperator, Long> analyzedAtMillis(ScanStatsRequest request) {
            return analyzedAt;
        }

        @Override
        public Statistics connectorMetadata(ScanStatsRequest request) {
            return connectorMetadata;
        }

        @Override
        public ScanStatsPlan fileMetadata(ScanStatsRequest request) {
            return plan;
        }

        @Override
        public Statistics metadataCount(ScanStatsRequest request) {
            return count;
        }

        @Override
        public long fileSourceBudgetMs(ScanStatsRequest request) {
            return budgetMs;
        }

        @Override
        public Map<String, Pair<Double, Double>> partitionSourceColumnRanges(ScanStatsRequest request) {
            return ranges;
        }

        @Override
        public double analyzedPartitionRows(ScanStatsRequest request, Statistics analyzed,
                                            Supplier<Map<String, Pair<Double, Double>>> ranges) {
            return partitionRows;
        }
    }

    private static ColumnStatistic column(double min, double max, double ndv) {
        return ColumnStatistic.builder().setMinValue(min).setMaxValue(max).setDistinctValuesCount(ndv)
                .setNullsFraction(0).setAverageRowSize(4).build();
    }

    private static Statistics analyzed(Scan scan) {
        return Statistics.builder().setOutputRowCount(10_000)
                .addColumnStatistic(scan.c1, column(0, 100, 100))
                .addColumnStatistic(scan.ts, column(0, 10, 10))
                .setStatsSource(Statistics.StatsSource.ANALYZE).build();
    }

    // Records the estimate of `scan` over `sources`, and returns the record as a dump reads it back.
    private static ExternalScanStatsRecord record(ScanStatsPolicy policy, Scan scan, ScanStatsSources sources,
                                                 ScanStatsResult[] live) {
        RecordingScanStatsSources recording = new RecordingScanStatsSources(sources, scan.request);
        live[0] = policy.estimate(scan.request, recording, false);
        String json = GsonUtils.GSON.toJson(recording.record());
        return GsonUtils.GSON.fromJson(json, ExternalScanStatsRecord.class);
    }

    // The replay's own sources: a replayed scan with a record must not ask them.
    private static ScanStatsSources unused() {
        return Mockito.mock(ScanStatsSources.class, invocation -> {
            throw new AssertionError("asked the replay's own sources: " + invocation.getMethod().getName());
        });
    }

    private static ReplayScanStatsSources replay(ExternalScanStatsRecord... records) {
        return new ReplayScanStatsSources(unused(), Map.of("DB.T1", List.of(records)));
    }

    private static void assertSameEstimate(ScanStatsResult live, Scan liveScan, ScanStatsResult replayed,
                                           Scan replayScan, List<ScalarOperator> expectedApplied) {
        Statistics a = live.scanStatistics();
        Statistics b = replayed.scanStatistics();
        assertEquals(a.getOutputRowCount(), b.getOutputRowCount(), 1e-6);
        assertEquals(a.getStatsSource(), b.getStatsSource());
        assertEquals(a.getRowCountGranularity(), b.getRowCountGranularity());
        assertEquals(live.decisions(), replayed.decisions());
        assertEquals(expectedApplied.size(), b.getAppliedConjuncts().size());
        for (int i = 0; i < expectedApplied.size(); i++) {
            // the replayed request's own conjunct object, not an equal copy
            assertSame(expectedApplied.get(i), b.getAppliedConjuncts().get(i));
        }
        assertEquals(a.getColumnStatistic(liveScan.c1).getDistinctValuesCount(),
                b.getColumnStatistic(replayScan.c1).getDistinctValuesCount(), 1e-6);
    }

    @Test
    public void testMetadataCountReplaysWithItsAppliedConjunct() {
        Scan scan = new Scan(1);
        FakeSources sources = new FakeSources();
        sources.analyzed = analyzed(scan);
        sources.count = Statistics.builder().setOutputRowCount(700)
                .addColumnStatistic(scan.c1, ColumnStatistic.unknown())
                .addColumnStatistic(scan.ts, ColumnStatistic.unknown())
                .setRowCountGranularity(Statistics.RowCountGranularity.PARTITION)
                .setStatsSource(Statistics.StatsSource.TABLE_METADATA)
                .setAppliedConjuncts(List.of(scan.eq))
                .setVersionDistinctValues(Map.of(scan.ts, Statistics.VersionNdv.exact(1)))
                .build();
        sources.analyzedAt = Map.of(scan.c1, 5L, scan.ts, 5L);
        ScanStatsResult[] live = new ScanStatsResult[1];
        ExternalScanStatsRecord record = record(new HybridScanStatsPolicy(), scan, sources, live);
        assertTrue(live[0].decisions().get(0).contains("table metadata count"), live[0].decisions().toString());

        Scan replayScan = new Scan(11);
        ScanStatsResult replayed = new HybridScanStatsPolicy().estimate(replayScan.request, replay(record), false);
        assertSameEstimate(live[0], scan, replayed, replayScan, List.of(replayScan.eq));
        assertEquals(700, replayed.scanStatistics().getOutputRowCount(), 1e-6);
    }

    @Test
    public void testFileLevelSourceReplaysCollectedAndDeclined() {
        Scan scan = new Scan(1);
        FakeSources sources = new FakeSources();
        Statistics collected = Statistics.builder().setOutputRowCount(321)
                .addColumnStatistic(scan.c1, column(6, 90, 40))
                .addColumnStatistic(scan.ts, column(3, 3, 1))
                .setRowCountGranularity(Statistics.RowCountGranularity.PARTITION)
                .setStatsSource(Statistics.StatsSource.TABLE_METADATA)
                .setAppliedConjuncts(List.of(scan.eq)).build();
        sources.plan = new ScanStatsPlan(null, new ScanStatsWork(1, 1, false), List.of(scan.eq),
                deadline -> collected);
        sources.connectorMetadata = Statistics.builder().setOutputRowCount(9_000)
                .addColumnStatistic(scan.c1, column(0, 100, 100))
                .addColumnStatistic(scan.ts, column(0, 10, 10))
                .setStatsSource(Statistics.StatsSource.TABLE_METADATA).build();
        ScanStatsResult[] live = new ScanStatsResult[1];
        ExternalScanStatsRecord record = record(new AnalyzeScanStatsPolicy(), scan, sources, live);
        assertEquals(321, live[0].scanStatistics().getOutputRowCount(), 1e-6);

        Scan replayScan = new Scan(11);
        ScanStatsResult replayed = new AnalyzeScanStatsPolicy().estimate(replayScan.request, replay(record), false);
        assertSameEstimate(live[0], scan, replayed, replayScan, List.of(replayScan.eq));

        // the collection declined on the cluster (out of budget): the replay declines too and falls to the table
        // metadata, though it would have no limit
        sources.plan = new ScanStatsPlan(null, new ScanStatsWork(1, 1, false), List.of(scan.eq), deadline -> null);
        record = record(new AnalyzeScanStatsPolicy(), scan, sources, live);
        assertNull(record.fileMetadata);
        replayed = new AnalyzeScanStatsPolicy().estimate(replayScan.request, replay(record), false);
        assertEquals(9_000, replayed.scanStatistics().getOutputRowCount(), 1e-6);
        assertEquals(live[0].scanStatistics().getOutputRowCount(), replayed.scanStatistics().getOutputRowCount(),
                1e-6);
    }

    @Test
    public void testPartitionRowsReplay() {
        Scan scan = new Scan(1);
        FakeSources sources = new FakeSources();
        sources.analyzed = analyzed(scan);
        sources.partitionRows = 1_234;
        ScanStatsResult[] live = new ScanStatsResult[1];
        ExternalScanStatsRecord record = record(new AnalyzeScanStatsPolicy(), scan, sources, live);
        assertEquals(Statistics.StatsSource.ANALYZE_PARTITIONS, live[0].scanStatistics().getStatsSource());

        Scan replayScan = new Scan(11);
        ScanStatsResult replayed = new AnalyzeScanStatsPolicy().estimate(replayScan.request, replay(record), false);
        Statistics liveStats = live[0].scanStatistics();
        Statistics replayedStats = replayed.scanStatistics();
        assertEquals(1_234, liveStats.getOutputRowCount(), 1e-6);
        assertEquals(liveStats.getOutputRowCount(), replayedStats.getOutputRowCount(), 1e-6);
        assertEquals(Statistics.StatsSource.ANALYZE_PARTITIONS, replayedStats.getStatsSource());
        assertEquals(liveStats.getRowCountGranularity(), replayedStats.getRowCountGranularity());
        assertEquals(live[0].decisions(), replayed.decisions());
        assertEquals(liveStats.getColumnStatistic(scan.c1).getDistinctValuesCount(),
                replayedStats.getColumnStatistic(replayScan.c1).getDistinctValuesCount(), 1e-6);
    }

    @Test
    public void testScansOfOneTableKeepTheirOwnRecords() {
        FakeSources sources = new FakeSources();
        ScanStatsResult[] live = new ScanStatsResult[1];
        Scan day3 = new Scan(1, 3, -1);
        sources.analyzed = analyzed(day3);
        sources.count = Statistics.builder().setOutputRowCount(300)
                .setRowCountGranularity(Statistics.RowCountGranularity.PARTITION)
                .setAppliedConjuncts(List.of(day3.eq)).build();
        ExternalScanStatsRecord first = record(new HybridScanStatsPolicy(), day3, sources, live);
        Scan day4 = new Scan(1, 4, -1);
        sources.count = Statistics.builder().setOutputRowCount(400)
                .setRowCountGranularity(Statistics.RowCountGranularity.PARTITION)
                .setAppliedConjuncts(List.of(day4.eq)).build();
        ExternalScanStatsRecord second = record(new HybridScanStatsPolicy(), day4, sources, live);
        assertNotEquals(first.scanKey(), second.scanKey());

        ReplayScanStatsSources replay = replay(first, second);
        assertEquals(300, new HybridScanStatsPolicy().estimate(new Scan(11, 3, -1).request, replay, false)
                .scanStatistics().getOutputRowCount(), 1e-6);
        assertEquals(400, new HybridScanStatsPolicy().estimate(new Scan(11, 4, -1).request, replay, false)
                .scanStatistics().getOutputRowCount(), 1e-6);
    }

    @Test
    public void testUnrecordedScanAsksTheReplaySources() {
        Scan scan = new Scan(1);
        FakeSources sources = new FakeSources();
        sources.analyzed = analyzed(scan);
        ScanStatsResult[] live = new ScanStatsResult[1];
        ExternalScanStatsRecord record = record(new AnalyzeScanStatsPolicy(), scan, sources, live);

        FakeSources own = new FakeSources();
        own.connectorMetadata = Statistics.builder().setOutputRowCount(42).build();
        // another limit: not the recorded scan
        Scan limited = new Scan(11, 3, 10);
        ReplayScanStatsSources replay = new ReplayScanStatsSources(own, Map.of("db.t1", List.of(record)));
        assertSame(own.connectorMetadata, replay.connectorMetadata(limited.request));
        // a record whose conjunct the replayed scan does not have is not used
        record.analyzed.applied = List.of("not a conjunct of the scan");
        Scan same = new Scan(11);
        assertNull(replay.analyzed(same.request));
    }

    @Test
    public void testDumpInfoKeepsOneRecordPerScan() {
        QueryDumpInfo dumpInfo = new QueryDumpInfo();
        ExternalScanStatsRecord a = ExternalScanStatsRecord.forRequest(new Scan(1, 3, -1).request);
        ExternalScanStatsRecord b = ExternalScanStatsRecord.forRequest(new Scan(1, 4, -1).request);
        ExternalScanStatsRecord again = ExternalScanStatsRecord.forRequest(new Scan(5, 3, -1).request);
        dumpInfo.addExternalScanStatistics("db.t1", a);
        dumpInfo.addExternalScanStatistics("db.t1", b);
        dumpInfo.addExternalScanStatistics("db.t1", again);
        assertEquals(List.of(b, again), dumpInfo.getExternalScanStatisticsMap().get("db.t1"));
    }
}
