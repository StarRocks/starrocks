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
import com.starrocks.type.IntegerType;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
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

        // the files report bounds narrower than ANALYZE saw: metadata bounds, no whole-range histogram
        ColumnStatistic narrow = ColumnStatistic.builder().setMinValue(2).setMaxValue(3).setNullsFraction(0)
                .setDistinctValuesCount(1000).build();
        merged = ScanStatsCombiner.metadataWithAnalyzedDistribution(metadata(1000, narrow),
                analyzed(fromAnalyze), COLUMNS, Map.of()).getColumnStatistic(C1);
        assertEquals(2, merged.getMinValue(), 0.001);
        assertEquals(3, merged.getMaxValue(), 0.001);
        assertEquals(0.9, merged.getNullsFraction(), 0.001);
        assertNull(merged.getHistogram());
    }
}
