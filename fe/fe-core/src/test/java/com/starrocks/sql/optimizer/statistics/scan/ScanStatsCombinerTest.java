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
import com.starrocks.common.Pair;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.statistics.Bucket;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.Histogram;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.statistic.StatisticUtils;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ScanStatsCombinerTest {
    private static final ColumnRefOperator C1 = new ColumnRefOperator(1, IntegerType.INT, "c1", true);
    private static final Map<ColumnRefOperator, Column> COLUMNS = Map.of(C1, new Column("c1", IntegerType.INT));

    // 100 rows: 40 in [0, 10) with 5 at 10, 10 more in [10, 20) with 2 at 20, and the value 7 fifty times
    private static Histogram histogram() {
        return new Histogram(List.of(new Bucket(0, 10, 40L, 5L, 8L), new Bucket(10, 20, 50L, 2L, 6L)),
                Map.of("7", 50L));
    }

    private static Statistics metadata(double rows, ColumnStatistic column) {
        return Statistics.builder().setOutputRowCount(rows).addColumnStatistic(C1, column)
                .setStatsSource(Statistics.StatsSource.TABLE_METADATA).build();
    }

    private static Statistics analyzed(ColumnStatistic column) {
        return Statistics.builder().setOutputRowCount(100).addColumnStatistic(C1, column)
                .setStatsSource(Statistics.StatsSource.ANALYZE).build();
    }

    @Test
    public void testNewerNdvWinsBetweenAnalyzeAndVersion() {
        ColumnStatistic fromAnalyze = ColumnStatistic.builder().setMinValue(0).setMaxValue(20).setNullsFraction(0.1)
                .setDistinctValuesCount(15).setAverageRowSize(4).setHistogram(histogram()).build();
        // the column statistics carry no NDV of their own (no bounds aggregated): the version NDV stands apart
        Statistics puffinAt2000 = Statistics.buildFrom(metadata(10000, ColumnStatistic.unknown()))
                .setVersionDistinctValues(Map.of(C1, new Statistics.VersionNdv(800, 2000))).build();

        // computed after ANALYZE: it corrects ANALYZE's NDV, the distribution stays ANALYZE's
        ColumnStatistic merged = ScanStatsCombiner.metadataWithAnalyzedDistribution(puffinAt2000,
                analyzed(fromAnalyze), COLUMNS, Map.of(), Map.of(C1, 1000L)).getColumnStatistic(C1);
        assertEquals(800, merged.getDistinctValuesCount(), 0.001);
        assertEquals(0.1, merged.getNullsFraction(), 0.001);
        assertEquals(0, merged.getMinValue(), 0.001);
        assertEquals(20, merged.getMaxValue(), 0.001);
        assertEquals(9000, merged.getHistogram().getTotalRows());

        // ANALYZE collected later: ANALYZE's
        assertEquals(15, ScanStatsCombiner.metadataWithAnalyzedDistribution(puffinAt2000, analyzed(fromAnalyze),
                COLUMNS, Map.of(), Map.of(C1, 3000L)).getColumnStatistic(C1).getDistinctValuesCount(), 0.001);
        // ANALYZE time not known: ANALYZE's
        assertEquals(15, ScanStatsCombiner.metadataWithAnalyzedDistribution(puffinAt2000, analyzed(fromAnalyze),
                COLUMNS, Map.of()).getColumnStatistic(C1).getDistinctValuesCount(), 0.001);
        // no version NDV: ANALYZE's
        assertEquals(15, ScanStatsCombiner.metadataWithAnalyzedDistribution(metadata(10000, ColumnStatistic.unknown()),
                analyzed(fromAnalyze), COLUMNS, Map.of(), Map.of(C1, 1000L)).getColumnStatistic(C1)
                .getDistinctValuesCount(), 0.001);

        // an exact count of the rows scanned always wins, capped at those rows
        Statistics exact = Statistics.buildFrom(metadata(300, ColumnStatistic.unknown()))
                .setVersionDistinctValues(Map.of(C1, Statistics.VersionNdv.exact(800))).build();
        assertEquals(300, ScanStatsCombiner.metadataWithAnalyzedDistribution(exact, analyzed(fromAnalyze),
                COLUMNS, Map.of()).getColumnStatistic(C1).getDistinctValuesCount(), 0.001);
    }

    // Without ANALYZE statistics the version NDV is set on its unknown column, capped at the rows; nothing else is.
    @Test
    public void testVersionNdvWithoutAnalyze() {
        Statistics puffin = Statistics.buildFrom(metadata(10000, ColumnStatistic.unknown()))
                .setVersionDistinctValues(Map.of(C1, new Statistics.VersionNdv(800, 2000))).build();
        ColumnStatistic column = ScanStatsCombiner.withVersionDistinctValues(puffin).getColumnStatistic(C1);
        assertFalse(column.isUnknown());
        assertEquals(800, column.getDistinctValuesCount(), 0.001);
        assertEquals(Double.NEGATIVE_INFINITY, column.getMinValue(), 0.001);
        assertEquals(Double.POSITIVE_INFINITY, column.getMaxValue(), 0.001);
        assertEquals(IntegerType.INT.getTypeSize(), column.getAverageRowSize(), 0.001);

        Statistics exact = Statistics.buildFrom(metadata(300, ColumnStatistic.unknown()))
                .setVersionDistinctValues(Map.of(C1, Statistics.VersionNdv.exact(800))).build();
        assertEquals(300, ScanStatsCombiner.withVersionDistinctValues(exact).getColumnStatistic(C1)
                .getDistinctValuesCount(), 0.001);
        // no version NDV: unchanged
        Statistics none = metadata(10000, ColumnStatistic.unknown());
        assertTrue(ScanStatsCombiner.withVersionDistinctValues(none).getColumnStatistic(C1).isUnknown());
    }

    @Test
    public void testHistogramCountsFollowTheMetadataRowCount() {
        // the table grew 100x with the same distribution and value range
        ColumnStatistic fromAnalyze = ColumnStatistic.builder().setMinValue(0).setMaxValue(20).setNullsFraction(0)
                .setDistinctValuesCount(15).setAverageRowSize(4).setHistogram(histogram()).build();
        ColumnStatistic fromMetadata = ColumnStatistic.builder().setMinValue(0).setMaxValue(20).setNullsFraction(0)
                .setDistinctValuesCount(10000).setAverageRowSize(4).build();
        Statistics combined = ScanStatsCombiner.metadataWithAnalyzedDistribution(metadata(10000, fromMetadata),
                analyzed(fromAnalyze), COLUMNS, Map.of());
        // the source names both: the row count from metadata, the distribution from ANALYZE
        assertEquals(Statistics.StatsSource.TABLE_METADATA_WITH_ANALYZE, combined.getStatsSource());
        assertEquals(Statistics.StatsSource.TABLE_METADATA_WITH_ANALYZE,
                ScanStatsCombiner.withAnalyzedHistograms(metadata(10000, fromMetadata), analyzed(fromAnalyze))
                        .getStatsSource());
        ColumnStatistic merged = combined.getColumnStatistic(C1);
        Histogram scaled = merged.getHistogram();
        assertEquals(10000, scaled.getTotalRows());
        assertEquals(5000L, scaled.getMCV().get("7"));
        assertEquals(4000L, scaled.getBuckets().get(0).getCount());
        assertEquals(500L, scaled.getBuckets().get(0).getUpperRepeats());
        assertEquals(5000L, scaled.getBuckets().get(1).getCount());
        assertEquals(15, merged.getDistinctValuesCount(), 0.001);
        // the histogram cached with the ANALYZE statistics is left alone
        assertEquals(100, fromAnalyze.getHistogram().getTotalRows());
    }

    @Test
    public void testHistogramScaledDownStaysConsistent() {
        Histogram scaled = ScanStatsCombiner.scaleHistogram(histogram(), 3);
        long previous = 0;
        for (Bucket bucket : scaled.getBuckets()) {
            assertTrue(bucket.getCount() >= previous);
            assertTrue(bucket.getUpperRepeats() <= bucket.getCount() - previous);
            assertTrue(bucket.getDistinctCount().get() >= 1);
            previous = bucket.getCount();
        }
        assertNull(ScanStatsCombiner.scaleHistogram(histogram(), 0));
        assertNull(ScanStatsCombiner.scaleHistogram(histogram(), Double.NaN));
    }

    @Test
    public void testNullFractionFromAnalyzeAndBoundsOnlyWhenMetadataHasThem() {
        // the files keep no null counts or bounds for the column: the format reports 0 nulls and no bounds
        ColumnStatistic fromAnalyze = ColumnStatistic.builder().setMinValue(1).setMaxValue(5).setNullsFraction(0.9)
                .setDistinctValuesCount(5).setAverageRowSize(4).setHistogram(histogram()).build();
        ColumnStatistic noBounds = ColumnStatistic.builder().setMinValue(Double.NEGATIVE_INFINITY)
                .setMaxValue(Double.POSITIVE_INFINITY).setNullsFraction(0).setDistinctValuesCount(1000).build();
        ColumnStatistic merged = ScanStatsCombiner.metadataWithAnalyzedDistribution(metadata(1000, noBounds),
                analyzed(fromAnalyze), COLUMNS, Map.of("c1", Pair.create(1.0, 8.0))).getColumnStatistic(C1);
        assertEquals(0.9, merged.getNullsFraction(), 0.001);
        assertEquals(1, merged.getMinValue(), 0.001);
        // widened to the range the version's partitions cover: the histogram has nothing on the new values
        assertEquals(8, merged.getMaxValue(), 0.001);
        assertNull(merged.getHistogram());

        // the files report bounds wider than ANALYZE saw (rows appended past them): the same
        ColumnStatistic wide = ColumnStatistic.builder().setMinValue(1).setMaxValue(9).setNullsFraction(0)
                .setDistinctValuesCount(1000).build();
        merged = ScanStatsCombiner.metadataWithAnalyzedDistribution(metadata(1000, wide),
                analyzed(fromAnalyze), COLUMNS, Map.of()).getColumnStatistic(C1);
        assertEquals(9, merged.getMaxValue(), 0.001);
        assertNull(merged.getHistogram());

        // the same bounds: the histogram, scaled to the non-null rows (10% of 1000)
        ColumnStatistic same = ColumnStatistic.builder().setMinValue(1).setMaxValue(5).setNullsFraction(0)
                .setDistinctValuesCount(1000).build();
        merged = ScanStatsCombiner.metadataWithAnalyzedDistribution(metadata(1000, same),
                analyzed(fromAnalyze), COLUMNS, Map.of()).getColumnStatistic(C1);
        assertEquals(100, merged.getHistogram().getTotalRows());

        // the files report bounds narrower than ANALYZE saw: metadata bounds, the histogram clipped to them
        ColumnStatistic narrow = ColumnStatistic.builder().setMinValue(2).setMaxValue(3).setNullsFraction(0)
                .setDistinctValuesCount(1000).build();
        merged = ScanStatsCombiner.metadataWithAnalyzedDistribution(metadata(1000, narrow),
                analyzed(fromAnalyze), COLUMNS, Map.of()).getColumnStatistic(C1);
        assertEquals(2, merged.getMinValue(), 0.001);
        assertEquals(3, merged.getMaxValue(), 0.001);
        assertEquals(0.9, merged.getNullsFraction(), 0.001);
        assertTrue(merged.getHistogram().getMCV().isEmpty());
        assertEquals(1, merged.getHistogram().getBuckets().size());
        assertEquals(100, merged.getHistogram().getTotalRows());
    }

    @Test
    public void testClipHistogramToNarrowedBounds() {
        // [5, 15]: half of each bucket's range; the first keeps its upper value 10, the second loses 20
        Histogram clipped = ScanStatsCombiner.clipHistogram(histogram(), 5, 15, IntegerType.INT);
        assertEquals(2, clipped.getBuckets().size());
        Bucket first = clipped.getBuckets().get(0);
        assertEquals(5, first.getLower(), 0.001);
        assertEquals(10, first.getUpper(), 0.001);
        assertEquals(23L, first.getCount()); // 35 below 10, half of them, and the 5 at 10
        assertEquals(5L, first.getUpperRepeats());
        assertEquals(5L, first.getDistinctCount().get());
        Bucket second = clipped.getBuckets().get(1);
        assertEquals(10, second.getLower(), 0.001);
        assertEquals(15, second.getUpper(), 0.001);
        assertEquals(28L, second.getCount()); // 6 of the 10 integer positions below 20 keep 5 of the 8 rows
        // the new upper value 15 takes its share of the kept rows (3 distinct values left)
        assertEquals(2L, second.getUpperRepeats());
        assertEquals(Map.of("7", 50L), clipped.getMCV());

        // a most common value outside the range goes with the buckets
        Histogram high = ScanStatsCombiner.clipHistogram(histogram(), 12, 20, IntegerType.INT);
        assertTrue(high.getMCV().isEmpty());
        assertEquals(1, high.getBuckets().size());
        assertEquals(8L, high.getBuckets().get(0).getCount()); // 8 * 0.8 rounded, and the 2 at 20
        // nothing left: null
        assertNull(ScanStatsCombiner.clipHistogram(new Histogram(List.of(new Bucket(0, 10, 40L, 5L)), Map.of("7", 1L)),
                30, 40, IntegerType.INT));
    }

    @Test
    public void testClippedIntegerBucketKeepsTheNewUpperValue() {
        // 100 rows over the integers [0, 100): one value of the range keeps one value's rows, read at the upper value
        Histogram wide = new Histogram(List.of(new Bucket(0, 100, 100L, 0L)), Map.of());
        Histogram single = ScanStatsCombiner.clipHistogram(wide, 50, 50, IntegerType.INT);
        assertEquals(1L, single.getBuckets().get(0).getCount());
        assertEquals(1L, single.getRowCountInBucket(50, 100, true).get());
        // [40, 50]: the new upper value is estimated like its neighbours
        Histogram range = ScanStatsCombiner.clipHistogram(wide, 40, 50, IntegerType.INT);
        assertEquals(11L, range.getBuckets().get(0).getCount());
        assertEquals(1L, range.getRowCountInBucket(50, 100, true).get());
        assertEquals(1L, range.getRowCountInBucket(49, 100, true).get());
    }

    @Test
    public void testClipComparesDatetimeBoundsOnWholeSeconds() {
        ColumnRefOperator ts = new ColumnRefOperator(2, DateType.DATETIME, "ts", true);
        double second = StatisticUtils.convertStatisticsToDouble(DateType.DATETIME, "2026-10-10 00:00:00").get();
        Histogram histogram = new Histogram(List.of(new Bucket(second - 100, second + 100, 100L, 0L)),
                Map.of("2026-10-10 00:00:00", 50L, "2026-10-10 00:00:50", 20L, "2026-10-10 00:00:51", 20L));
        ColumnStatistic fromAnalyze = ColumnStatistic.builder().setMinValue(second - 100).setMaxValue(second + 100)
                .setNullsFraction(0).setDistinctValuesCount(200).setAverageRowSize(8).setHistogram(histogram).build();
        // the files start half a second into the most common value's second
        ColumnStatistic narrow = ColumnStatistic.builder().setMinValue(second + 0.5).setMaxValue(second + 50.5)
                .setNullsFraction(0).setDistinctValuesCount(100).build();
        Statistics metadata = Statistics.builder().setOutputRowCount(100).addColumnStatistic(ts, narrow)
                .setStatsSource(Statistics.StatsSource.TABLE_METADATA).build();
        Statistics analyzed = Statistics.builder().setOutputRowCount(150).addColumnStatistic(ts, fromAnalyze)
                .setStatsSource(Statistics.StatsSource.ANALYZE).build();
        Histogram merged = ScanStatsCombiner.metadataWithAnalyzedDistribution(metadata, analyzed,
                Map.of(ts, new Column("ts", DateType.DATETIME)), Map.of()).getColumnStatistic(ts).getHistogram();
        assertTrue(merged.getMCV().containsKey("2026-10-10 00:00:00"));
        // and end half a second into the last second they hold
        assertTrue(merged.getMCV().containsKey("2026-10-10 00:00:50"));
        assertFalse(merged.getMCV().containsKey("2026-10-10 00:00:51"));
    }

    @Test
    public void testClipWithoutTheRowsBetweenMostCommonValuesDropsTheHistogram() {
        // [500, 501] keeps a fifth of a row of the bucket: only the most common value would be left
        Histogram histogram = new Histogram(List.of(new Bucket(0, 1000, 100L, 0L)), Map.of("500", 1L));
        assertNull(ScanStatsCombiner.clipHistogram(histogram, 500, 501, IntegerType.INT));
        // a range that keeps rows of the bucket keeps it
        assertNotNull(ScanStatsCombiner.clipHistogram(histogram, 400, 600, IntegerType.INT));
    }

    @Test
    public void testHistogramsScaledToTheChosenRowCount() {
        // two columns whose ANALYZE row counts differ: the histogram follows the row count of the scan
        ColumnRefOperator c2 = new ColumnRefOperator(2, IntegerType.INT, "c2", true);
        ColumnStatistic withHistogram = ColumnStatistic.builder().setMinValue(0).setMaxValue(20).setNullsFraction(0)
                .setDistinctValuesCount(15).setAverageRowSize(4).setHistogram(histogram()).build();
        ColumnStatistic other = ColumnStatistic.builder().setMinValue(0).setMaxValue(20).setNullsFraction(0)
                .setDistinctValuesCount(15).setAverageRowSize(4).build();
        Statistics statistics = Statistics.builder().setOutputRowCount(1000000).addColumnStatistic(C1, withHistogram)
                .addColumnStatistic(c2, other).setStatsSource(Statistics.StatsSource.ANALYZE).build();
        Statistics scaled = ScanStatsCombiner.withHistogramsScaledToRowCount(statistics);
        assertEquals(500000L, scaled.getColumnStatistic(C1).getHistogram().getMCV().get("7"));
        assertNull(scaled.getColumnStatistic(c2).getHistogram());
        // unknown row count: unchanged
        Statistics unknownRows = Statistics.builder().addColumnStatistic(C1, withHistogram).build();
        assertEquals(50L, ScanStatsCombiner.withHistogramsScaledToRowCount(unknownRows).getColumnStatistic(C1)
                .getHistogram().getMCV().get("7"));
    }

    @Test
    public void testClippedHistogramKeepsShareOfMostCommonValue() {
        // the scan keeps files covering [5, 15]: the value 7 holds 50 of the 78 rows left, not 50 of 100
        ColumnStatistic fromAnalyze = ColumnStatistic.builder().setMinValue(0).setMaxValue(20).setNullsFraction(0)
                .setDistinctValuesCount(15).setAverageRowSize(4).setHistogram(histogram()).build();
        ColumnStatistic narrow = ColumnStatistic.builder().setMinValue(5).setMaxValue(15).setNullsFraction(0)
                .setDistinctValuesCount(1000).build();
        Histogram merged = ScanStatsCombiner.metadataWithAnalyzedDistribution(metadata(156, narrow),
                analyzed(fromAnalyze), COLUMNS, Map.of()).getColumnStatistic(C1).getHistogram();
        assertEquals(156, merged.getTotalRows());
        assertEquals(100L, merged.getMCV().get("7"));
    }

    @Test
    public void testHistogramForRows() {
        // collected under a scan cap: the counts are those of the 100 rows read, the table has 10000 non-null rows
        Histogram scaled = ScanStatsCombiner.histogramForRows(histogram(), 20000, 0.5);
        assertEquals(10000, scaled.getTotalRows());
        assertEquals(5000L, scaled.getMCV().get("7"));
        // no row count to scale to: unchanged
        assertEquals(100, ScanStatsCombiner.histogramForRows(histogram(), Double.NaN, 0).getTotalRows());
        assertEquals(100, ScanStatsCombiner.histogramForRows(histogram(), 0, 0).getTotalRows());
        assertNull(ScanStatsCombiner.histogramForRows(null, 100, 0));

        // table metadata with an ANALYZE histogram and no ANALYZE column statistics: scaled to the metadata rows
        ColumnStatistic histogramOnly = ColumnStatistic.buildFrom(ColumnStatistic.unknown())
                .setHistogram(histogram()).build();
        ColumnStatistic fromMetadata = ColumnStatistic.builder().setMinValue(0).setMaxValue(20).setNullsFraction(0)
                .setDistinctValuesCount(15).setAverageRowSize(4).build();
        Histogram combined = ScanStatsCombiner.withAnalyzedHistograms(metadata(3000, fromMetadata),
                analyzed(histogramOnly)).getColumnStatistic(C1).getHistogram();
        assertEquals(3000, combined.getTotalRows());
        assertEquals(1500L, combined.getMCV().get("7"));
    }
}
