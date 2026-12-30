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

package com.starrocks.statistic;

import com.starrocks.statistic.ExternalFullStatisticsCollectJob.ScaledStats;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.StringType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

// Unit tests for bounded-cost sample -> full-partition extrapolation (design 2.5, up-front ratio approach).
public class ExternalStatsExtrapolateTest {

    @Test
    public void testTruncatedSampleScaledToFull() {
        // Scanned 100 of 1000 rows (10%): row_count becomes the exact total, null_count/data_size scale x10.
        ScaledStats s = ExternalFullStatisticsCollectJob.extrapolate(100, 5, 800, 1000L);
        Assertions.assertEquals(1000, s.rowCount);
        Assertions.assertEquals(50, s.nullCount);
        Assertions.assertEquals(8000, s.dataSize);
    }

    @Test
    public void testNotTruncatedIsNoOp() {
        // Sample already covers the whole partition (total == sample): stored as-is.
        ScaledStats s = ExternalFullStatisticsCollectJob.extrapolate(1000, 5, 800, 1000L);
        Assertions.assertEquals(1000, s.rowCount);
        Assertions.assertEquals(5, s.nullCount);
        Assertions.assertEquals(800, s.dataSize);
    }

    @Test
    public void testUnknownTotalIsNoOp() {
        // No metadata total available -> keep raw sample values.
        ScaledStats s = ExternalFullStatisticsCollectJob.extrapolate(100, 5, 800, null);
        Assertions.assertEquals(100, s.rowCount);
        Assertions.assertEquals(5, s.nullCount);
        Assertions.assertEquals(800, s.dataSize);
    }

    @Test
    public void testNullCountCappedAtTotal() {
        // Pathological: an all-null sample must not extrapolate to more nulls than rows.
        ScaledStats s = ExternalFullStatisticsCollectJob.extrapolate(100, 100, 800, 1000L);
        Assertions.assertEquals(1000, s.rowCount);
        Assertions.assertEquals(1000, s.nullCount);
    }

    @Test
    public void testZeroSampleRowsIsNoOp() {
        // Guard against divide-by-zero when nothing was scanned.
        ScaledStats s = ExternalFullStatisticsCollectJob.extrapolate(0, 0, 0, 1000L);
        Assertions.assertEquals(0, s.rowCount);
        Assertions.assertEquals(0, s.nullCount);
        Assertions.assertEquals(0, s.dataSize);
    }

    @Test
    public void testTotalSmallerThanSampleIsNoOp() {
        // Stale/drifted metadata total below the actual sample: never scale down, keep the sample.
        ScaledStats s = ExternalFullStatisticsCollectJob.extrapolate(100, 5, 800, 50L);
        Assertions.assertEquals(100, s.rowCount);
        Assertions.assertEquals(5, s.nullCount);
        Assertions.assertEquals(800, s.dataSize);
    }

    @Test
    public void testLiveRowLowerBoundWithManyDanglingDeletes() {
        // record_count 1000 with 600 position deletes gives a lower bound of 400, while most deletes are dangling
        // and 990 rows are actually live.
        long lowerBound = 1000 - 600;
        // Fully scanned: the sample (990) is above the bound and is kept as-is.
        ScaledStats full = ExternalFullStatisticsCollectJob.extrapolate(990, 10, 7920, lowerBound);
        Assertions.assertEquals(990, full.rowCount);
        Assertions.assertEquals(10, full.nullCount);
        Assertions.assertEquals(7920, full.dataSize);
        // Budget-truncated at 100 rows: scaled up to the bound, never above the real live total.
        ScaledStats truncated = ExternalFullStatisticsCollectJob.extrapolate(100, 5, 800, lowerBound);
        Assertions.assertEquals(400, truncated.rowCount);
        Assertions.assertEquals(20, truncated.nullCount);
        Assertions.assertEquals(3200, truncated.dataSize);
    }


    @Test
    public void testIntegerPartitionValueIsNotQuoted() {
        // Quoting it makes the comparison string-to-string, and where the implicit cast resolving that
        // lands decides whether the partition is pruned and whether the file min/max can be used - if it
        // lands on the column, the statistics query aggregates over rows it should never have read.
        Assertions.assertEquals("2452583",
                ExternalFullStatisticsCollectJob.partitionValueLiteral(IntegerType.INT, "2452583"));
        Assertions.assertEquals("-7",
                ExternalFullStatisticsCollectJob.partitionValueLiteral(IntegerType.BIGINT, "-7"));
    }

    @Test
    public void testNonIntegerPartitionValueStaysQuoted() {
        // Correct for strings, and a date literal folds cleanly into a DATE comparison.
        Assertions.assertEquals("'east'",
                ExternalFullStatisticsCollectJob.partitionValueLiteral(StringType.STRING, "east"));
        Assertions.assertEquals("'2024-01-01'",
                ExternalFullStatisticsCollectJob.partitionValueLiteral(DateType.DATE, "2024-01-01"));
        Assertions.assertEquals("'7'",
                ExternalFullStatisticsCollectJob.partitionValueLiteral(null, "7"));
    }

    @Test
    public void testAValueThatIsNotAnIntegerKeepsTheQuotedForm() {
        // A column declared integer whose partition value is not one - a null marker, or metadata that
        // does not match the schema - must not be pasted in raw, which would not parse.
        Assertions.assertEquals("'__HIVE_DEFAULT_PARTITION__'", ExternalFullStatisticsCollectJob
                .partitionValueLiteral(IntegerType.INT, "__HIVE_DEFAULT_PARTITION__"));
        Assertions.assertEquals("''", ExternalFullStatisticsCollectJob.partitionValueLiteral(IntegerType.INT, ""));
        Assertions.assertEquals("'1.5'", ExternalFullStatisticsCollectJob.partitionValueLiteral(IntegerType.INT, "1.5"));
    }

    @Test
    public void testQuotedPartitionValueIsEscaped() {
        // A partition value is data. Unescaped, a quote in one ends the literal early and the rest of it
        // is parsed as SQL.
        Assertions.assertEquals("'a''b'",
                ExternalFullStatisticsCollectJob.partitionValueLiteral(StringType.STRING, "a'b"));
    }

    @Test
    public void testScanCoverageProperties() {
        Assertions.assertTrue(ExternalFullStatisticsCollectJob.scanCoverageProperties(
                Map.of(), Map.of("p1", 1000L)).isEmpty());

        Map<String, String> props = ExternalFullStatisticsCollectJob.scanCoverageProperties(
                Map.of("p1", 100L, "p2", 50L), Map.of("p1", 1000L, "p2", 1000L));
        Assertions.assertEquals("2", props.get(StatsConstants.EXTERNAL_ANALYZE_SCAN_TRUNCATED_PARTITIONS));
        Assertions.assertEquals("150", props.get(StatsConstants.EXTERNAL_ANALYZE_SCANNED_ROWS));
        Assertions.assertEquals("2000", props.get(StatsConstants.EXTERNAL_ANALYZE_TRUNCATED_TOTAL_ROWS));
        Assertions.assertEquals("0.0750", props.get(StatsConstants.EXTERNAL_ANALYZE_SCAN_RATIO));
    }

    // One row of the sample NDV query: units (file hash buckets), third/two-thirds unit counts, then (merged,
    // third, two thirds, per-unit sum) per column. 9 units read, 0.38% of the rows.
    @Test
    public void testSampleNdvEstimatesFromRow() {
        com.google.gson.JsonArray row = com.google.gson.JsonParser.parseString(
                "[9, 3, 6, " +
                "3000000, 1000000, 2000000, 3000000, " +   // disjoint per file: grows with the table
                "300000, 299000, 300000, 2700000, " +      // same values in every file: saturated
                "null, null, null, null]").getAsJsonArray();
        Map<String, Double> est = ExternalFullStatisticsCollectJob.sampleNdvEstimatesFromRow(
                java.util.List.of("ticket", "item", "empty"), row, 10_000_000L, 2_600_000_000L);
        Assertions.assertEquals(3_000_000 * 260.0, est.get("ticket"), 3_000_000 * 260.0 * 0.01);
        Assertions.assertFalse(est.containsKey("item"));
        Assertions.assertFalse(est.containsKey("empty"));
        // Not truncated: nothing to estimate.
        Assertions.assertTrue(ExternalFullStatisticsCollectJob.sampleNdvEstimatesFromRow(
                java.util.List.of("ticket", "item", "empty"), row, 10L, 10L).isEmpty());
    }

    // The null-value partition compares above every date, so it used to be taken as the latest partition on
    // every run.
    @Test
    public void testLatestPartitionsSampleSkipsNullPartition() {
        java.util.List<String> partitions = new java.util.ArrayList<>();
        for (int i = 0; i < 10; i++) {
            partitions.add("d=" + (2450000 + i));
        }
        partitions.add("d=null");
        java.util.Set<String> nulls = java.util.Set.of("null");

        java.util.List<String> sample = StatisticUtils.getLatestPartitionsSample(partitions, 3, nulls);
        Assertions.assertEquals(3, sample.size());
        Assertions.assertEquals(java.util.List.of("d=2450009", "d=2450000"), sample.subList(0, 2));
        Assertions.assertFalse(sample.contains("d=null"));
        // Without the null values it is taken as the max, as before.
        Assertions.assertTrue(StatisticUtils.getLatestPartitionsSample(partitions, 3).contains("d=null"));
        // Only picked once every regular partition is.
        Assertions.assertTrue(StatisticUtils.getLatestPartitionsSample(partitions, 11, nulls).contains("d=null"));
        Assertions.assertEquals(10, StatisticUtils.getLatestPartitionsSample(partitions, 10, nulls).size());
        Assertions.assertFalse(StatisticUtils.getLatestPartitionsSample(partitions, 10, nulls).contains("d=null"));
    }

    // Beyond max and min, the sample is one hash pick per equal stretch of the range, not the latest partitions.
    @Test
    public void testLatestPartitionsSampleSpreadsOverTheRange() {
        java.util.List<String> partitions = new java.util.ArrayList<>();
        for (int i = 0; i < 1000; i++) {
            partitions.add("d=" + (2450000 + i));
        }
        java.util.List<String> sample = StatisticUtils.getLatestPartitionsSample(partitions, 102);
        Assertions.assertEquals(102, new java.util.HashSet<>(sample).size());
        Assertions.assertEquals("d=2450999", sample.get(0));
        Assertions.assertEquals("d=2450000", sample.get(1));
        // One pick per tenth of the range, evenly.
        for (int q = 0; q < 10; q++) {
            String lo = "d=" + (2450000 + q * 100);
            String hi = "d=" + (2450000 + (q + 1) * 100);
            long inTenth = sample.stream().filter(p -> p.compareTo(lo) >= 0 && p.compareTo(hi) < 0).count();
            Assertions.assertTrue(inTenth >= 9 && inTenth <= 12, "tenth " + q + ": " + inTenth);
        }
        // Repeatable, and a new partition leaves most picks in place.
        Assertions.assertEquals(sample, StatisticUtils.getLatestPartitionsSample(partitions, 102));
        java.util.List<String> grown = new java.util.ArrayList<>(partitions);
        grown.add("d=2451000");
        java.util.Set<String> after = new java.util.HashSet<>(StatisticUtils.getLatestPartitionsSample(grown, 102));
        long kept = sample.stream().filter(after::contains).count();
        Assertions.assertTrue(kept >= 90, "kept " + kept);
    }

    // Small partitions are packed until a cap would be crossed; oversized, empty and unknown ones go alone.
    @Test
    public void testPackPartitionsWithinCaps() {
        List<String> parts = List.of("p1", "p2", "p3", "big", "p4", "unknown", "p5");
        Map<String, Long> rows = Map.of("p1", 300L, "p2", 300L, "p3", 300L, "big", 600L, "p4", 100L,
                "p5", 100L);
        Map<String, long[]> sizes = Map.of("p1", new long[] {1, 10}, "p2", new long[] {1, 10},
                "p3", new long[] {1, 10}, "big", new long[] {1, 10}, "p4", new long[] {1, 10},
                "p5", new long[] {1, 10}, "unknown", new long[] {1, 10});
        // rows cap 1000: p1+p2+p3 = 900, p4 would make 1000 (fits), big alone (> cap / 2), unknown alone.
        Assertions.assertEquals(List.of(List.of("big"), List.of("p5"), List.of("unknown"),
                        List.of("p1", "p2", "p3", "p4")),
                sortBySize(ExternalFullStatisticsCollectJob.packPartitions(parts, rows, sizes, 64, 1000, 0, 0)));
        // files cap 4 bounds groups to 4 files; bytes cap 25 bounds them to 2 partitions.
        Assertions.assertEquals(4, ExternalFullStatisticsCollectJob.packPartitions(
                List.of("p1", "p2", "p3", "p4"), rows, sizes, 64, 100000, 4, 0).get(0).size());
        Assertions.assertEquals(2, ExternalFullStatisticsCollectJob.packPartitions(
                List.of("p1", "p2", "p3", "p4"), rows, sizes, 64, 100000, 0, 25).get(0).size());
        // At most maxPerQuery partitions per group.
        Assertions.assertEquals(List.of(List.of("p1", "p2"), List.of("p3", "p4")),
                ExternalFullStatisticsCollectJob.packPartitions(List.of("p1", "p2", "p3", "p4"), rows, sizes, 2,
                        100000, 0, 0));
        // Position deletes: live rows 300 each fit a 1000 cap together, but the scan counts the 450 pre-delete
        // rows of each file, so only two partitions go in one query.
        Map<String, long[]> deleted = Map.of("p1", new long[] {1, 10, 450}, "p2", new long[] {1, 10, 450},
                "p3", new long[] {1, 10, 450});
        Assertions.assertEquals(List.of(List.of("p1", "p2"), List.of("p3")),
                ExternalFullStatisticsCollectJob.packPartitions(List.of("p1", "p2", "p3"), rows, deleted, 64, 1000,
                        0, 0));
    }

    // Off: no rows cap, one partition per query allowed, or no metadata - every partition alone.
    @Test
    public void testPackPartitionsOff() {
        List<String> parts = List.of("p1", "p2");
        Map<String, Long> rows = Map.of("p1", 1L, "p2", 1L);
        Map<String, long[]> sizes = Map.of("p1", new long[] {1, 1}, "p2", new long[] {1, 1});
        List<List<String>> alone = List.of(List.of("p1"), List.of("p2"));
        Assertions.assertEquals(alone, ExternalFullStatisticsCollectJob.packPartitions(parts, rows, sizes, 1, 100, 0, 0));
        Assertions.assertEquals(alone, ExternalFullStatisticsCollectJob.packPartitions(parts, rows, sizes, 64, 0, 0, 0));
        Assertions.assertEquals(alone, ExternalFullStatisticsCollectJob.packPartitions(parts, Map.of(), sizes, 64, 100,
                0, 0));
        Assertions.assertEquals(alone, ExternalFullStatisticsCollectJob.packPartitions(parts, rows, Map.of(), 64, 100,
                0, 0));
    }

    @Test
    public void testNullPartitionStaysCandidateWhenStratified() {
        List<String> partitions = new java.util.ArrayList<>();
        java.util.Set<String> nullValues = new java.util.HashSet<>();
        for (int i = 10; i < 50; i++) {
            partitions.add("d=" + i);
        }
        // 20 partitions holding a null value, sorting after the regular ones.
        for (int i = 0; i < 20; i++) {
            partitions.add("d=N" + i);
            nullValues.add("N" + i);
        }
        // Unstratified, no null-value partition is picked.
        Assertions.assertTrue(StatisticUtils.getLatestPartitionsSample(partitions, 30, nullValues).stream()
                .noneMatch(p -> p.startsWith("d=N")));
        // Stratified, they are hash-stretch candidates (the last stretches hold only them), while the min/max
        // boundaries still come from the regular partitions.
        List<String> picked = StatisticUtils.getLatestPartitionsSample(partitions, 30, nullValues, true);
        Assertions.assertEquals(30, picked.size());
        Assertions.assertEquals(List.of("d=49", "d=10"), picked.subList(0, 2));
        Assertions.assertTrue(picked.stream().anyMatch(p -> p.startsWith("d=N")), picked.toString());
    }

    @Test
    public void testPickOutlierPartitions() {
        List<String> partitions = new java.util.ArrayList<>();
        Map<String, Long> sizes = new java.util.HashMap<>();
        for (int i = 0; i < 40; i++) {
            partitions.add("d=" + i);
            sizes.put("d=" + i, 100L);
        }
        partitions.add("d=NULLV");
        sizes.put("d=NULLV", 450L);
        partitions.add("d=big");
        sizes.put("d=big", 2000L);
        java.util.Set<String> nullValues = java.util.Set.of("NULLV");
        // Off: no outliers.
        Assertions.assertTrue(StatisticUtils.pickOutlierPartitions(partitions, 10, nullValues, sizes, 0, 0).isEmpty());
        // The null partition is taken whatever the budget; the 2000-row one does not fit 0.05 x 9 x 100.
        Assertions.assertEquals(List.of("d=NULLV"),
                StatisticUtils.pickOutlierPartitions(partitions, 10, nullValues, sizes, 0, 0.05));
        // Budget 8 x 100 for the large ones: 2000 rows do not fit.
        Assertions.assertEquals(List.of("d=NULLV"),
                StatisticUtils.pickOutlierPartitions(partitions, 10, nullValues, sizes, 0, 1.0));
        // A 400-row read cap lets the large one in after the null partition.
        Assertions.assertEquals(List.of("d=NULLV", "d=big"),
                StatisticUtils.pickOutlierPartitions(partitions, 10, nullValues, sizes, 400, 1.0));
        // No sizes: nothing to stratify on.
        Assertions.assertTrue(
                StatisticUtils.pickOutlierPartitions(partitions, 10, nullValues, Map.of(), 0, 1.0).isEmpty());
    }

    // {column, regRows, regNulls, regPartitions, regNdv, perPartitionNdvSum, thirdNdv, thirdCount,
    //  twoThirdsNdv, twoThirdsCount, outRows, outNulls, allNdv}
    private static com.google.gson.JsonArray strataRow(double regRows, double regNulls, int regPartitions,
                                                       double outRows, double outNulls) {
        return com.google.gson.JsonParser.parseString("[\"c1\", " + regRows + ", " + regNulls + ", " + regPartitions
                + ", 50, 60, 30, 1, 40, 1, " + outRows + ", " + outNulls + ", 60]").getAsJsonArray();
    }

    @Test
    public void testEstimateFromStrataRowByRows() {
        Map<String, Long> sizes = new java.util.HashMap<>();
        for (int i = 0; i < 10; i++) {
            sizes.put("r" + i, 100L);
        }
        sizes.put("o", 500L);
        ExternalSampleStatisticsCollectJob.PartitionSizes ps =
                new ExternalSampleStatisticsCollectJob.PartitionSizes(sizes, true);
        double[] est = ExternalSampleStatisticsCollectJob.estimateFromStrataRow(strataRow(200, 20, 2, 500, 100), ps,
                List.of("r0", "r1", "o"), List.of("o"), 11);
        // rows: metadata total; nulls: 10% of the regular 1000 rows plus the outlier's own 100.
        Assertions.assertEquals(1500, est[0], 1e-6);
        Assertions.assertEquals(200, est[1], 1e-6);
        Assertions.assertTrue(est[2] >= 60 && est[2] <= 1300, "ndv " + est[2]);
        // An empty regular stratum gives nothing to scale.
        Assertions.assertNull(ExternalSampleStatisticsCollectJob.estimateFromStrataRow(strataRow(0, 0, 0, 500, 100),
                ps, List.of("o"), List.of("o"), 11));
    }

    @Test
    public void testEstimateFromStrataRowByBytes() {
        Map<String, Long> sizes = new java.util.HashMap<>();
        for (int i = 0; i < 10; i++) {
            sizes.put("r" + i, 1000L);
        }
        sizes.put("o", 5000L);
        ExternalSampleStatisticsCollectJob.PartitionSizes ps =
                new ExternalSampleStatisticsCollectJob.PartitionSizes(sizes, false);
        // 200 rows in 2000 sampled regular bytes -> 1000 regular rows over 10000 bytes, plus the outlier's 500.
        double[] est = ExternalSampleStatisticsCollectJob.estimateFromStrataRow(strataRow(200, 20, 2, 500, 100), ps,
                List.of("r0", "r1", "o"), List.of("o"), 11);
        Assertions.assertEquals(1500, est[0], 1e-6);
        Assertions.assertEquals(200, est[1], 1e-6);
    }

    @Test
    public void testSampleNdvEstimatesFromFileUnits() {
        // {units, thirdUnits, twoThirdsUnits, mergedNdv, thirdNdv, twoThirdsNdv, perUnitNdvSum}
        Map<String, double[]> stats = Map.of(
                "distinct", new double[] {64, 21, 43, 6400, 2100, 4300, 6400},
                "repeated", new double[] {64, 21, 43, 100, 100, 100, 6400});
        Map<String, Double> est = ExternalFullStatisticsCollectJob.sampleNdvEstimatesFromFileUnits(
                List.of("distinct", "repeated"), stats, 1_000_000L, 10_000_000L);
        // Values unique to each unit grow with the table, up to the linear ceiling of 10x.
        Assertions.assertTrue(est.get("distinct") > 6400 * 5 && est.get("distinct") <= 64000, "" + est);
        // Every unit holds the same values: no growth, no estimate above the sample.
        Assertions.assertTrue(!est.containsKey("repeated") || est.get("repeated") < 110, "" + est);
        // Not truncated: nothing to extrapolate.
        Assertions.assertTrue(ExternalFullStatisticsCollectJob.sampleNdvEstimatesFromFileUnits(
                List.of("distinct"), stats, 1_000_000L, 1_000_000L).isEmpty());
    }

    private static List<List<String>> sortBySize(List<List<String>> batches) {
        List<List<String>> sorted = new java.util.ArrayList<>(batches);
        sorted.sort(java.util.Comparator.comparingInt((List<String> b) -> b.size()).thenComparing(b -> b.get(0)));
        return sorted;
    }
}
