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

package com.starrocks.connector.statistics;

import com.starrocks.common.Pair;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.scan.CollectedFreshnessRule;
import com.starrocks.sql.optimizer.statistics.scan.DeclineReason;
import com.starrocks.sql.optimizer.statistics.scan.PartitionRowsEstimate;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.VarcharType;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class PartitionAnalyzedRowsTest {
    private static final ColumnRefOperator TS = new ColumnRefOperator(1, DateType.DATETIME, "event_ts", true);
    private static final ColumnRefOperator TENANT = new ColumnRefOperator(2, IntegerType.BIGINT, "tenant_id", true);
    private static final ColumnRefOperator NAME = new ColumnRefOperator(3, VarcharType.VARCHAR, "name", true);
    private static final ColumnRefOperator DATE_KEY = new ColumnRefOperator(4, IntegerType.INT, "date_key", true);
    private static final Set<String> PARTITION_COLUMNS = Set.of("event_ts", "tenant_id", "name", "date_key");
    private static final double DAY = 86400;

    // Columns missing from ranges get the analyzed partitions' bounds: the table holds no partition ANALYZE missed.
    private static double est(List<ScalarOperator> conjuncts, Map<String, ConnectorTableColumnStats> stats,
                              Map<String, Pair<Double, Double>> ranges) {
        return rows(PartitionAnalyzedRows.estimate(conjuncts, PARTITION_COLUMNS, stats, current(stats, ranges),
                Map.of("event_ts", DAY), Double.NaN));
    }

    private static Map<String, Pair<Double, Double>> current(Map<String, ConnectorTableColumnStats> stats,
                                                             Map<String, Pair<Double, Double>> ranges) {
        Map<String, Pair<Double, Double>> current = new HashMap<>(ranges);
        stats.forEach((column, columnStats) -> {
            ConnectorPartitionSummary summary = columnStats.getPartitionSummary();
            if (summary == null || summary.isString() || current.containsKey(column)) {
                return;
            }
            double lo = Double.POSITIVE_INFINITY;
            double hi = Double.NEGATIVE_INFINITY;
            for (int i = 0; i < summary.size(); i++) {
                if (!Double.isNaN(summary.min(i))) {
                    lo = Math.min(lo, summary.min(i));
                    hi = Math.max(hi, summary.max(i));
                }
            }
            if (lo <= hi) {
                current.put(column, Pair.create(lo, hi));
            }
        });
        return current;
    }

    private static PartitionRowsEstimate estimate(List<ScalarOperator> conjuncts,
                                                  Map<String, ConnectorTableColumnStats> stats) {
        PartitionRowsEstimate estimate = PartitionAnalyzedRows.estimate(conjuncts, PARTITION_COLUMNS, stats,
                current(stats, Map.of()), Map.of("event_ts", DAY), Double.NaN);
        if (estimate != null) {
            assertContract(conjuncts, estimate);
        }
        return CollectedFreshnessRule.apply(estimate);
    }

    // the rows as the policies take them: after what was written since ANALYZE is accounted for
    private static double rows(PartitionRowsEstimate estimate) {
        PartitionRowsEstimate fresh = CollectedFreshnessRule.apply(estimate);
        return fresh == null ? Double.NaN : fresh.rows();
    }

    // What lets the optimizer skip exactly the applied conjuncts: each is a conjunct of the predicate (the same
    // object), one the estimate handles, on a partition column whose rows it used.
    private static void assertContract(List<ScalarOperator> conjuncts, PartitionRowsEstimate estimate) {
        for (ScalarOperator applied : estimate.appliedConjuncts()) {
            assertTrue(conjuncts.stream().anyMatch(conjunct -> conjunct == applied));
            assertTrue(PartitionAnalyzedRows.isHandled(applied, PARTITION_COLUMNS));
            assertTrue(estimate.coveredPartitionColumns().contains(
                    ((ColumnRefOperator) applied.getChild(0)).getName().toLowerCase()));
        }
    }

    private static double seconds(String dateTime) {
        return Utils.getLongFromDateTime(LocalDateTime.parse(dateTime));
    }

    private static ScalarOperator ge(ColumnRefOperator ref, String dateTime) {
        return new BinaryPredicateOperator(BinaryType.GE, ref, ConstantOperator.createDatetime(
                LocalDateTime.parse(dateTime)));
    }

    private static ScalarOperator lt(ColumnRefOperator ref, String dateTime) {
        return new BinaryPredicateOperator(BinaryType.LT, ref, ConstantOperator.createDatetime(
                LocalDateTime.parse(dateTime)));
    }

    private static ScalarOperator eq(ColumnRefOperator ref, long value) {
        return new BinaryPredicateOperator(BinaryType.EQ, ref, ConstantOperator.createBigint(value));
    }

    // one partition per day, day 0 = 2026-10-01; days[i] rows, each spread over the whole day
    private static ConnectorTableColumnStats dayStats(long... days) {
        int n = days.length;
        long[] rows = new long[n];
        long[] nulls = new long[n];
        double[] ndv = new double[n];
        double[] min = new double[n];
        double[] max = new double[n];
        long total = 0;
        for (int i = 0; i < n; i++) {
            rows[i] = days[i];
            ndv[i] = days[i];
            double start = seconds("2026-10-01T00:00:00") + i * DAY;
            min[i] = start;
            max[i] = start + DAY - 1;
            total += days[i];
        }
        return stats(new ConnectorPartitionSummary(rows, nulls, ndv, min, max, null, null, 7), total);
    }

    private static ConnectorTableColumnStats stats(ConnectorPartitionSummary summary, long rowCount) {
        return new ConnectorTableColumnStats(ColumnStatistic.unknown(), rowCount, "", 0, 0)
                .withPartitionSummary(summary);
    }

    private static Map<String, ConnectorTableColumnStats> byColumn(String name, ConnectorTableColumnStats stats) {
        Map<String, ConnectorTableColumnStats> map = new HashMap<>();
        map.put(name, stats);
        return map;
    }

    @Test
    public void testRangeOnUnevenPartitions() {
        // 3 big days then 7 small ones: the last 7 days hold 700 rows of 3300, not 7/10 of the table
        ConnectorTableColumnStats stats = dayStats(1000, 1000, 1000, 100, 100, 100, 100, 100, 100, 100);
        Map<String, Pair<Double, Double>> ranges = Map.of();
        assertEquals(700, est(
                List.of(ge(TS, "2026-10-04T00:00:00")), byColumn("event_ts", stats), ranges), 1.0);
        // a bound inside a day interpolates inside that partition: a quarter of the last day
        assertEquals(25, est(
                List.of(ge(TS, "2026-10-10T18:00:00")), byColumn("event_ts", stats), ranges), 1.0);
        // a one-day window
        assertEquals(1000, est(
                List.of(ge(TS, "2026-10-02T00:00:00"), lt(TS, "2026-10-03T00:00:00")),
                byColumn("event_ts", stats), ranges), 2.0);
    }

    @Test
    public void testRangePastAnalyzedPartitionsNeedsTableBounds() {
        // without the table's current bounds a partition added after ANALYZE could sit past the analyzed ones
        Map<String, ConnectorTableColumnStats> stats = byColumn("event_ts", dayStats(1000, 1000, 100));
        double inside = rows(PartitionAnalyzedRows.estimate(
                List.of(ge(TS, "2026-10-02T00:00:00"), lt(TS, "2026-10-03T00:00:00")), PARTITION_COLUMNS, stats,
                Map.of(), Map.of("event_ts", DAY), Double.NaN));
        assertEquals(1000, inside, 2.0);
        assertFalse(PartitionRowsEstimate.answers(CollectedFreshnessRule.apply(PartitionAnalyzedRows.estimate(
                List.of(ge(TS, "2026-10-03T00:00:00")), PARTITION_COLUMNS, stats, Map.of(), Map.of("event_ts", DAY),
                Double.NaN))));
    }

    @Test
    public void testRangeTouchingPartitionEnd() {
        // 1000 rows spread over ids 0..9 (10 distinct) and one row at 10: `id >= 9` keeps the rows of value 9
        ConnectorPartitionSummary summary = new ConnectorPartitionSummary(new long[] {1000, 1}, new long[2],
                new double[] {10, 1}, new double[] {0, 10}, new double[] {9, 10}, null, null, 9);
        Map<String, ConnectorTableColumnStats> stats = byColumn("tenant_id", stats(summary, 1001));
        ScalarOperator ge9 = new BinaryPredicateOperator(BinaryType.GE, TENANT, ConstantOperator.createBigint(9));
        assertEquals(101, est(List.of(ge9), stats, Map.of()), 1.0);
    }

    @Test
    public void testIdentityEquality() {
        // tenant 50 has two partitions, tenant 7 one; per-partition distinct count 1 for an identity column
        long[] rows = {300, 500, 40};
        double[] min = {50, 50, 7};
        double[] max = {50, 50, 7};
        ConnectorPartitionSummary summary = new ConnectorPartitionSummary(rows, new long[3],
                new double[] {1, 1, 1}, min, max, null, null, 9);
        Map<String, ConnectorTableColumnStats> stats = byColumn("tenant_id", stats(summary, 840));
        assertEquals(800, est(List.of(eq(TENANT, 50)), stats, Map.of()), 0.5);
        assertEquals(40, est(List.of(eq(TENANT, 7)), stats, Map.of()), 0.5);
        ScalarOperator in = new InPredicateOperator(false, TENANT, ConstantOperator.createBigint(7),
                ConstantOperator.createBigint(50));
        assertEquals(840, est(List.of(in), stats, Map.of()), 0.5);
        // no partition holds the value: the aggregate answers
        assertTrue(Double.isNaN(est(List.of(eq(TENANT, 8)), stats, Map.of())));
    }

    @Test
    public void testLongInListOverManyPartitions() {
        // one identity partition per tenant: 120,000 partitions, tenant t holds t % 7 + 1 rows
        int n = 120_000;
        long[] rows = new long[n];
        double[] ndv = new double[n];
        double[] bounds = new double[n];
        long total = 0;
        for (int t = 0; t < n; t++) {
            rows[t] = t % 7 + 1;
            ndv[t] = 1;
            bounds[t] = t;
            total += rows[t];
        }
        ConnectorPartitionSummary summary = new ConnectorPartitionSummary(rows, new long[n], ndv, bounds,
                bounds.clone(), null, null, 9);
        Map<String, ConnectorTableColumnStats> stats = byColumn("tenant_id", stats(summary, total));
        // 181 points in descending order: a point per partition compared with every partition would be over budget
        List<ScalarOperator> points = new ArrayList<>();
        points.add(TENANT);
        long expected = 0;
        for (int i = 180; i >= 0; i--) {
            long tenant = i * 613L;
            points.add(ConstantOperator.createBigint(tenant));
            expected += tenant % 7 + 1;
        }
        ScalarOperator in = new InPredicateOperator(false, points);
        assertEquals(expected, est(List.of(in), stats, Map.of()), 0.5);
    }

    @Test
    public void testSeveralPointsInOnePartition() {
        // partitions [0, 9] and [10, 19], 10 distinct values each
        ConnectorPartitionSummary summary = new ConnectorPartitionSummary(new long[] {100, 200}, new long[2],
                new double[] {10, 10}, new double[] {0, 10}, new double[] {9, 19}, null, null, 9);
        Map<String, ConnectorTableColumnStats> stats = byColumn("tenant_id", stats(summary, 300));
        ScalarOperator in = new InPredicateOperator(false, TENANT, ConstantOperator.createBigint(15),
                ConstantOperator.createBigint(3), ConstantOperator.createBigint(12), ConstantOperator.createBigint(9));
        // two of the first partition's 10 values, two of the second's
        assertEquals(100 * 0.2 + 200 * 0.2, est(List.of(in), stats, Map.of()), 0.5);
    }

    @Test
    public void testTwoPartitionColumns() {
        // [tenant_id, day]: tenant 50 on days 0 and 1, tenant 7 on day 1
        long[] rows = {300, 500, 40};
        double day0 = seconds("2026-10-01T00:00:00");
        double[] tsMin = {day0, day0 + DAY, day0 + DAY};
        double[] tsMax = {day0 + DAY - 1, day0 + 2 * DAY - 1, day0 + 2 * DAY - 1};
        ConnectorPartitionSummary ts = new ConnectorPartitionSummary(rows, new long[3],
                new double[] {300, 500, 40}, tsMin, tsMax, null, null, 9);
        ConnectorPartitionSummary tenant = new ConnectorPartitionSummary(rows, new long[3],
                new double[] {1, 1, 1}, new double[] {50, 50, 7}, new double[] {50, 50, 7}, null, null, 9);
        Map<String, ConnectorTableColumnStats> stats = new HashMap<>();
        stats.put("event_ts", stats(ts, 840));
        stats.put("tenant_id", stats(tenant, 840));
        assertEquals(500, est(
                List.of(eq(TENANT, 50), ge(TS, "2026-10-02T00:00:00")), stats, Map.of()), 0.5);
        // summaries of different partition sets do not line up: one column's rows answer for its own conjunct only,
        // the other conjunct is left to the optimizer
        long[] hashes = {1, 2, 3};
        stats.put("event_ts", stats(new ConnectorPartitionSummary(rows, new long[3], new double[] {300, 500, 40},
                tsMin, tsMax, null, null, 9, hashes), 840));
        stats.put("tenant_id", stats(new ConnectorPartitionSummary(rows, new long[3], new double[] {1, 1, 1},
                new double[] {50, 50, 7}, new double[] {50, 50, 7}, null, null, 10, hashes), 840));
        ScalarOperator tenant50 = eq(TENANT, 50);
        ScalarOperator fromDay1 = ge(TS, "2026-10-02T00:00:00");
        PartitionRowsEstimate estimate = estimate(List.of(tenant50, fromDay1), stats);
        assertEquals(540, estimate.rows(), 0.5);
        assertEquals(List.of(fromDay1), estimate.appliedConjuncts());
        assertEquals(Set.of("event_ts"), estimate.coveredPartitionColumns());
        // merged each on its own values, the summary that counts the tenant's rows is used: rows are skewed there,
        // while a time range is left to the table's spread
        stats.put("event_ts", stats(new ConnectorPartitionSummary(rows, new long[3], new double[] {300, 500, 40},
                tsMin, tsMax, null, null, 9), 840));
        stats.put("tenant_id", stats(new ConnectorPartitionSummary(rows, new long[3], new double[] {1, 1, 1},
                new double[] {50, 50, 7}, new double[] {50, 50, 7}, null, null, 10), 840));
        estimate = estimate(List.of(tenant50, fromDay1), stats);
        assertEquals(800, estimate.rows(), 0.5);
        assertEquals(List.of(tenant50), estimate.appliedConjuncts());
        // a range on the tenant selects its values as well (the table unchanged: the range spans unanalyzed values)
        estimate = CollectedFreshnessRule.apply(PartitionAnalyzedRows.estimate(List.of(cmp(BinaryType.GE, TENANT, 40),
                cmp(BinaryType.LE, TENANT, 50), fromDay1), PARTITION_COLUMNS, stats, current(stats, Map.of()),
                Map.of("event_ts", DAY), Double.NaN, columns -> TableChangesSince.UNCHANGED));
        assertEquals(800, estimate.rows(), 0.5);
        assertEquals(Set.of("tenant_id"), estimate.coveredPartitionColumns());
    }

    @Test
    public void testFullSummaryAnswersBesideASampledOne() {
        // an identity column collected from the partition metadata over every partition, a transformed column
        // sampled over two of them: the tenant's own rows answer for its equality, the day range is left to the
        // optimizer's selectivity
        double day0 = seconds("2026-10-01T00:00:00");
        ConnectorPartitionSummary tenant = new ConnectorPartitionSummary(new long[] {300, 500, 40}, new long[3],
                new double[] {1, 1, 1}, new double[] {50, 50, 7}, new double[] {50, 50, 7}, null, null, 9);
        double[] sampledMin = {day0, day0 + DAY};
        double[] sampledMax = {day0 + DAY - 1, day0 + 2 * DAY - 1};
        ConnectorPartitionSummary sampledTs = new ConnectorPartitionSummary(new long[] {300, 40}, new long[2],
                new double[] {300, 40}, sampledMin, sampledMax, null, null, 4);
        Map<String, ConnectorTableColumnStats> stats = new HashMap<>();
        stats.put("tenant_id", stats(tenant, 840));
        // a SAMPLE analysis scales the column's row count, so its summary does not add up to it
        stats.put("event_ts", stats(sampledTs, 840));
        ScalarOperator tenant50 = eq(TENANT, 50);
        ScalarOperator fromDay1 = ge(TS, "2026-10-02T00:00:00");
        PartitionRowsEstimate estimate = estimate(List.of(fromDay1, tenant50), stats);
        assertEquals(800, estimate.rows(), 0.5);
        assertEquals(List.of(tenant50), estimate.appliedConjuncts());
        assertSame(tenant50, estimate.appliedConjuncts().get(0));
        assertEquals(Set.of("tenant_id"), estimate.coveredPartitionColumns());
        // a column that agrees with more partitions wins a tie in the number of columns
        stats.put("event_ts", stats(sampledTs, 340));
        estimate = estimate(List.of(fromDay1, tenant50), stats);
        assertEquals(Set.of("tenant_id"), estimate.coveredPartitionColumns());
    }

    @Test
    public void testNullsNeverMatch() {
        long[] rows = {100, 100};
        ConnectorPartitionSummary summary = new ConnectorPartitionSummary(rows, new long[] {0, 100},
                new double[] {100, 0}, new double[] {10, Double.NaN}, new double[] {20, Double.NaN},
                null, null, 1);
        assertEquals(100, est(List.of(new BinaryPredicateOperator(
                BinaryType.GE, TENANT, ConstantOperator.createBigint(0))), byColumn("tenant_id", stats(summary, 200)),
                Map.of()), 0.5);
    }

    @Test
    public void testMissingBoundsOnNonNullPartitionDeclines() {
        // the second partition has values but no min / max: it cannot be told to match, so no estimate
        long[] rows = {100, 100};
        ConnectorPartitionSummary summary = new ConnectorPartitionSummary(rows, new long[2],
                new double[] {100, 100}, new double[] {10, Double.NaN}, new double[] {20, Double.NaN},
                null, null, 1);
        ScalarOperator predicate = new BinaryPredicateOperator(BinaryType.GE, TENANT, ConstantOperator.createBigint(0));
        assertTrue(Double.isNaN(est(List.of(predicate), byColumn("tenant_id", stats(summary, 200)), Map.of())));
        PartitionRowsEstimate estimate = PartitionAnalyzedRows.estimate(List.of(predicate), PARTITION_COLUMNS,
                byColumn("tenant_id", stats(summary, 200)), Map.of(), Map.of("event_ts", DAY), Double.NaN);
        assertEquals(DeclineReason.NO_PARTITION_SUMMARY, estimate.declinedReason());
    }

    @Test
    public void testFallbacks() {
        ConnectorTableColumnStats stats = dayStats(100, 100, 100);
        ScalarOperator predicate = ge(TS, "2026-10-02T00:00:00");
        // a SAMPLE analysis scales the row count, so the summary no longer adds up to it
        ConnectorTableColumnStats scaled = stats(stats.getPartitionSummary(), 3000);
        assertTrue(Double.isNaN(est(List.of(predicate),
                byColumn("event_ts", scaled), Map.of())));
        // no summary
        assertTrue(Double.isNaN(est(List.of(predicate), byColumn("event_ts",
                new ConnectorTableColumnStats(ColumnStatistic.unknown(), 300, "")), Map.of())));
        // nothing handled: a function of the column, a column outside the partition columns
        ScalarOperator other = new BinaryPredicateOperator(BinaryType.GE,
                new ColumnRefOperator(9, IntegerType.BIGINT, "lo_revenue", true), ConstantOperator.createBigint(1));
        assertTrue(Double.isNaN(est(List.of(other),
                byColumn("event_ts", stats), Map.of())));
        // the table grew past the analyzed values and the predicate reaches into the new partitions
        Map<String, Pair<Double, Double>> grown = Map.of("event_ts",
                Pair.create(seconds("2026-10-01T00:00:00"), seconds("2026-10-20T00:00:00")));
        assertTrue(Double.isNaN(est(List.of(ge(TS, "2026-10-15T00:00:00")),
                byColumn("event_ts", stats), grown)));
        // ... but a predicate inside the analyzed values is answered
        assertEquals(100, est(
                List.of(ge(TS, "2026-10-02T00:00:00"), lt(TS, "2026-10-03T00:00:00")),
                byColumn("event_ts", stats), grown), 1.0);
        // a window that ends in the day after the analyzed values reaches the new partition
        assertTrue(Double.isNaN(est(List.of(ge(TS, "2026-10-03T23:00:00"), lt(TS, "2026-10-04T06:00:00")),
                byColumn("event_ts", stats), grown)));
    }

    private static ScalarOperator bigint(BinaryType type, long value) {
        return new BinaryPredicateOperator(type, TENANT, ConstantOperator.createBigint(value));
    }

    @Test
    public void testPointAndRangeOnOneColumnAreOneCondition() {
        // a million rows, ids 0..999, 1000 distinct: the redundant range does not shrink the equality
        ConnectorPartitionSummary summary = new ConnectorPartitionSummary(new long[] {1000000}, new long[1],
                new double[] {1000}, new double[] {0}, new double[] {999}, null, null, 9);
        Map<String, ConnectorTableColumnStats> stats = byColumn("tenant_id", stats(summary, 1000000));
        assertEquals(1000, est(List.of(eq(TENANT, 998), bigint(BinaryType.GE, 998)), stats, Map.of()), 1.0);
        // the range keeps only the points inside it, and none inside means the aggregate answers
        assertTrue(Double.isNaN(est(List.of(eq(TENANT, 990), bigint(BinaryType.LT, 50)), stats, Map.of())));
    }

    @Test
    public void testPointInGapBetweenAnalyzedPartitionsFallsBack() {
        // tenants 1 and 3 were analyzed; tenant 2 may have been ingested since
        ConnectorPartitionSummary summary = new ConnectorPartitionSummary(new long[] {10, 1000000}, new long[2],
                new double[] {1, 1}, new double[] {1, 3}, new double[] {1, 3}, null, null, 9);
        Map<String, ConnectorTableColumnStats> stats = byColumn("tenant_id", stats(summary, 1000010));
        ScalarOperator in = new InPredicateOperator(false, TENANT, ConstantOperator.createBigint(1),
                ConstantOperator.createBigint(2));
        assertTrue(Double.isNaN(est(List.of(in), stats, Map.of())));
        assertEquals(10, est(List.of(eq(TENANT, 1)), stats, Map.of()), 0.5);
    }

    @Test
    public void testNextDayAtTheGranuleBoundaryIsDetected() {
        // the last analyzed day ends at 23:59:59, a day added since ends exactly one granule later
        ConnectorTableColumnStats stats = dayStats(100, 100, 100);
        Map<String, Pair<Double, Double>> grown = Map.of("event_ts",
                Pair.create(seconds("2026-10-01T00:00:00"), seconds("2026-10-04T23:59:59")));
        assertTrue(Double.isNaN(est(List.of(ge(TS, "2026-10-03T00:00:00")), byColumn("event_ts", stats), grown)));
        // the table as analyzed is answered
        Map<String, Pair<Double, Double>> same = Map.of("event_ts",
                Pair.create(seconds("2026-10-01T00:00:00"), seconds("2026-10-03T23:59:59")));
        assertEquals(100, est(List.of(ge(TS, "2026-10-03T00:00:00")), byColumn("event_ts", stats), same), 1.0);
    }

    @Test
    public void testRangeAcrossGapAndStaleSummaryFallBack() {
        // tenants 1 and 3 analyzed, tenant 2 may have been ingested since: a range over the gap cannot be answered
        ConnectorPartitionSummary summary = new ConnectorPartitionSummary(new long[] {10, 1000000}, new long[2],
                new double[] {1, 1}, new double[] {1, 3}, new double[] {1, 3}, null, null, 9);
        Map<String, ConnectorTableColumnStats> stats = byColumn("tenant_id", stats(summary, 1000010));
        assertTrue(Double.isNaN(est(List.of(bigint(BinaryType.GE, 1), bigint(BinaryType.LT, 3)), stats, Map.of())));
        // adjacent partitions leave no gap
        ConnectorPartitionSummary adjacent = new ConnectorPartitionSummary(new long[] {10, 20}, new long[2],
                new double[] {1, 1}, new double[] {1, 2}, new double[] {1, 2}, null, null, 9);
        assertEquals(30, est(List.of(bigint(BinaryType.GE, 1), bigint(BinaryType.LE, 2)),
                byColumn("tenant_id", stats(adjacent, 30)), Map.of()), 0.5);
        // the scan already knows more rows than the summary holds (a column analyzed later)
        assertEquals(DeclineReason.NO_PARTITION_SUMMARY, CollectedFreshnessRule.apply(PartitionAnalyzedRows.estimate(
                List.of(bigint(BinaryType.GE, 1), bigint(BinaryType.LE, 2)), PARTITION_COLUMNS,
                byColumn("tenant_id", stats(adjacent, 30)), Map.of(), Map.of(), 1000)).declinedReason());
    }

    @Test
    public void testPartitionsSpanWholeDays() {
        // two adjacent days, then a year-long hole before one late row; rows never start or end exactly at midnight
        double[] min = {seconds("2026-10-27T00:10:00"), seconds("2026-10-28T00:20:00"), seconds("2027-10-28T11:20:00")};
        double[] max = {seconds("2026-10-27T23:50:00"), seconds("2026-10-28T23:50:00"), seconds("2027-10-28T11:20:00")};
        ConnectorPartitionSummary summary = new ConnectorPartitionSummary(new long[] {300, 400, 1}, new long[3],
                new double[] {300, 400, 1}, min, max, null, null, 9);
        Map<String, ConnectorTableColumnStats> stats = byColumn("event_ts", stats(summary, 701));
        Map<String, Pair<Double, Double>> range = Map.of("event_ts",
                Pair.create(seconds("2026-10-27T00:00:00"), seconds("2027-10-28T23:59:59")));
        // a day ending at the next midnight stays inside the analyzed days
        assertEquals(400, est(List.of(ge(TS, "2026-10-28T00:00:00"), lt(TS, "2026-10-29T00:00:00")), stats, range),
                1.0);
        // a bound at midnight before the day's first row is inside that day
        assertEquals(700, est(List.of(ge(TS, "2026-10-27T00:00:00"), lt(TS, "2026-10-29T00:00:00")), stats, range),
                1.0);
        // an open range runs through the hole, where a day may have been written since
        assertTrue(Double.isNaN(est(List.of(ge(TS, "2026-10-28T00:00:00")), stats, range)));
    }

    private static double estSince(List<ScalarOperator> conjuncts, Map<String, ConnectorTableColumnStats> stats,
                                   Map<String, Pair<Double, Double>> ranges, Map<String, Double> granules,
                                   TableChangesSince changes) {
        return rows(PartitionAnalyzedRows.estimate(conjuncts, PARTITION_COLUMNS, stats, ranges, granules, Double.NaN,
                columns -> changes));
    }

    @Test
    public void testUnchangedTableAnswersThroughHolesAndPastAnalyzedPartitions() {
        // the late row a year later, as in testPartitionsSpanWholeDays: nothing was written since ANALYZE, so the hole
        // holds no partition and the open range is the second day plus the late row
        double[] min = {seconds("2026-10-27T00:10:00"), seconds("2026-10-28T00:20:00"), seconds("2027-10-28T11:20:00")};
        double[] max = {seconds("2026-10-27T23:50:00"), seconds("2026-10-28T23:50:00"), seconds("2027-10-28T11:20:00")};
        ConnectorPartitionSummary summary = new ConnectorPartitionSummary(new long[] {300, 400, 1}, new long[3],
                new double[] {300, 400, 1}, min, max, null, null, 9);
        Map<String, ConnectorTableColumnStats> stats = byColumn("event_ts", stats(summary, 701));
        Map<String, Pair<Double, Double>> range = Map.of("event_ts",
                Pair.create(seconds("2026-10-27T00:00:00"), seconds("2027-10-28T23:59:59")));
        Map<String, Double> granules = Map.of("event_ts", DAY);
        List<ScalarOperator> open = List.of(ge(TS, "2026-10-28T00:00:00"));
        assertEquals(401, estSince(open, stats, range, granules, TableChangesSince.UNCHANGED), 1.0);
        // without the format's word for it a partition may have been written into the hole since
        assertTrue(Double.isNaN(estSince(open, stats, range, granules, TableChangesSince.UNKNOWN)));
        // a window inside the hole: no analyzed partition matches, and nothing was written since
        List<ScalarOperator> hole = List.of(ge(TS, "2027-01-01T00:00:00"), lt(TS, "2027-02-01T00:00:00"));
        assertEquals(1, estSince(hole, stats, range, granules, TableChangesSince.UNCHANGED), 0.001);
        assertTrue(Double.isNaN(estSince(hole, stats, range, granules, TableChangesSince.UNKNOWN)));
    }

    @Test
    public void testRowsAppendedSinceAnalyzeCountWhereThePredicateMayReachThem() {
        // three analyzed days of 100 rows; 50 rows were appended since, into a day after them
        Map<String, ConnectorTableColumnStats> stats = byColumn("event_ts", dayStats(100, 100, 100));
        Map<String, Pair<Double, Double>> grown = Map.of("event_ts",
                Pair.create(seconds("2026-10-01T00:00:00"), seconds("2026-10-04T23:59:59")));
        Map<String, Double> granules = Map.of("event_ts", DAY);
        TableChangesSince appended = TableChangesSince.appended(50);
        // the last analyzed day and whatever was appended past it
        assertEquals(150, estSince(List.of(ge(TS, "2026-10-03T00:00:00")), stats, grown, granules, appended), 1.0);
        // only the new day: the analyzed partitions contribute nothing, the appended rows bound it
        assertEquals(50, estSince(List.of(ge(TS, "2026-10-04T00:00:00")), stats, grown, granules, appended), 1.0);
        // a window inside the analyzed days does not take the new rows
        assertEquals(100, estSince(List.of(ge(TS, "2026-10-02T00:00:00"), lt(TS, "2026-10-03T00:00:00")),
                stats, grown, granules, appended), 1.0);
        // the table's last value is still reached by a bound at it
        assertEquals(50, estSince(List.of(ge(TS, "2026-10-04T23:59:59")), stats, grown, granules, appended), 1.0);
        // past the table's current range nothing can be selected, appended or not: the aggregate answers
        assertTrue(Double.isNaN(estSince(List.of(ge(TS, "2026-12-01T00:00:00")), stats, grown, granules, appended)));
        assertTrue(Double.isNaN(estSince(List.of(new BinaryPredicateOperator(BinaryType.GT, TS,
                ConstantOperator.createDatetime(LocalDateTime.parse("2026-10-04T23:59:59")))), stats, grown, granules,
                appended)));
        // an overwrite, a delete or no history: no answer
        assertTrue(Double.isNaN(estSince(List.of(ge(TS, "2026-10-03T00:00:00")), stats, grown, granules,
                TableChangesSince.UNKNOWN)));
        // and the source declines it before counting anything
        assertEquals(DeclineReason.STALE_UNKNOWN, PartitionAnalyzedRows.estimate(List.of(ge(TS, "2026-10-03T00:00:00")),
                PARTITION_COLUMNS, stats, grown, granules, Double.NaN, columns -> TableChangesSince.UNKNOWN)
                .declinedReason());
        // the appended rows are not filtered by the applied conjuncts: the count as a whole is an estimate
        assertTrue(CollectedFreshnessRule.apply(PartitionAnalyzedRows.estimate(List.of(ge(TS, "2026-10-03T00:00:00")),
                PARTITION_COLUMNS, stats, grown, granules, Double.NaN, columns -> appended)).rowsEstimated());
        // the source itself never accounts for them
        assertFalse(PartitionAnalyzedRows.estimate(List.of(ge(TS, "2026-10-03T00:00:00")), PARTITION_COLUMNS, stats,
                grown, granules, Double.NaN, columns -> appended).rowsEstimated());
        assertFalse(CollectedFreshnessRule.apply(PartitionAnalyzedRows.estimate(List.of(ge(TS, "2026-10-02T00:00:00"),
                lt(TS, "2026-10-03T00:00:00")), PARTITION_COLUMNS, stats, grown, granules, Double.NaN,
                columns -> appended)).rowsEstimated());
    }

    @Test
    public void testSeveralPartitionColumnsNeedAnUnchangedTable() {
        // [tenant_id, day] as in testTwoPartitionColumns
        long[] rows = {300, 500, 40};
        double day0 = seconds("2026-10-01T00:00:00");
        double[] tsMin = {day0, day0 + DAY, day0 + DAY};
        double[] tsMax = {day0 + DAY - 1, day0 + 2 * DAY - 1, day0 + 2 * DAY - 1};
        Map<String, ConnectorTableColumnStats> stats = new HashMap<>();
        stats.put("event_ts", stats(new ConnectorPartitionSummary(rows, new long[3], new double[] {300, 500, 40},
                tsMin, tsMax, null, null, 9), 840));
        stats.put("tenant_id", stats(new ConnectorPartitionSummary(rows, new long[3], new double[] {1, 1, 1},
                new double[] {50, 50, 7}, new double[] {50, 50, 7}, null, null, 9), 840));
        Map<String, Double> granules = Map.of("event_ts", DAY, "tenant_id", 0.0);
        List<ScalarOperator> tenant50 = List.of(eq(TENANT, 50));
        assertEquals(800, estSince(tenant50, stats, Map.of(), granules, TableChangesSince.UNCHANGED), 0.5);
        assertEquals(500, estSince(List.of(eq(TENANT, 50), ge(TS, "2026-10-02T00:00:00")), stats, Map.of(), granules,
                TableChangesSince.UNCHANGED), 0.5);
        // a (tenant, day) appended since may lie inside both columns' analyzed values: no answer
        assertTrue(Double.isNaN(estSince(tenant50, stats, Map.of(), granules, TableChangesSince.appended(60))));
        // and the source does not count anything for a change the rule declines
        assertEquals(DeclineReason.STALE_PARTITIONS, PartitionAnalyzedRows.estimate(tenant50, PARTITION_COLUMNS, stats,
                Map.of(), granules, Double.NaN, columns -> TableChangesSince.appended(60)).declinedReason());
        // anything else written since: a (tenant, day) may have been added inside both columns' analyzed values
        assertTrue(Double.isNaN(estSince(tenant50, stats, Map.of(), granules, TableChangesSince.UNKNOWN)));
    }

    // Two summaries merged each on its own values cannot be combined: the tenant equality is preferred over an
    // equality on a DATETIME, though the time summary has more entries
    @Test
    public void testTenantPreferredOverDatetimeEquality() {
        double t0 = seconds("2026-10-01T00:00:00");
        double[] ts = {t0, t0 + 1, t0 + 2, t0 + 3};
        Map<String, ConnectorTableColumnStats> stats = new HashMap<>();
        stats.put("event_ts", stats(new ConnectorPartitionSummary(new long[] {900, 50, 25, 25}, new long[4],
                new double[] {1, 1, 1, 1}, ts, ts, null, null, 1), 1000));
        stats.put("tenant_id", stats(new ConnectorPartitionSummary(new long[] {950, 50}, new long[2],
                new double[] {1, 1}, new double[] {50, 7}, new double[] {50, 7}, null, null, 2), 1000));
        ScalarOperator tsEq = new BinaryPredicateOperator(BinaryType.EQ, TS, ConstantOperator.createDatetime(
                LocalDateTime.parse("2026-10-01T00:00:00")));
        assertEquals(950, est(List.of(eq(TENANT, 50), tsEq), stats, Map.of()), 0.5);
        assertEquals(950, est(List.of(tsEq, eq(TENANT, 50)), stats, Map.of()), 0.5);
    }

    // A date kept as an integer is no time column: between two merged summaries the tenant equality still goes ahead
    // of its range, though the date summary has more entries
    @Test
    public void testTenantEqualityPreferredOverIntegerDateRange() {
        Map<String, ConnectorTableColumnStats> stats = new HashMap<>();
        double[] days = {20261201, 20261202, 20261203, 20261204};
        stats.put("date_key", stats(new ConnectorPartitionSummary(new long[] {250, 250, 250, 250}, new long[4],
                new double[] {1, 1, 1, 1}, days, days, null, null, 1), 1000));
        stats.put("tenant_id", stats(new ConnectorPartitionSummary(new long[] {950, 50}, new long[2],
                new double[] {1, 1}, new double[] {7, 50}, new double[] {7, 50}, null, null, 2), 1000));
        ScalarOperator fromDay2 = cmp(BinaryType.GE, DATE_KEY, 20261202);
        for (List<ScalarOperator> conjuncts : List.of(List.of(eq(TENANT, 7), fromDay2), List.of(fromDay2, eq(TENANT, 7)))) {
            PartitionRowsEstimate estimate = CollectedFreshnessRule.apply(PartitionAnalyzedRows.estimate(conjuncts,
                    PARTITION_COLUMNS, stats, current(stats, Map.of()), Map.of("event_ts", DAY), Double.NaN,
                    columns -> TableChangesSince.UNCHANGED));
            assertEquals(950, estimate.rows(), 0.5);
            assertEquals(Set.of("tenant_id"), estimate.coveredPartitionColumns());
        }
    }

    // One sort key for every group: a group of partitions ranks with a time-only merged group. Met in name order
    // (event_ts, name, tenant_id), pairwise rules would let the merged name summary beat the time one and then lose to
    // the group of partitions on its entries; the merged summary an equality selects on is used instead
    @Test
    public void testMergedAndPartitionGroupsOrderedByOneKey() {
        Map<String, ConnectorTableColumnStats> stats = new HashMap<>();
        double t0 = seconds("2026-10-01T00:00:00");
        double[] ts = new double[10];
        long[] tsRows = new long[10];
        for (int i = 0; i < 10; i++) {
            ts[i] = t0 + i * DAY;
            tsRows[i] = 100;
        }
        stats.put("event_ts", stats(new ConnectorPartitionSummary(tsRows, new long[10], new double[10], ts, ts,
                null, null, 1), 1000));
        stats.put("name", stats(new ConnectorPartitionSummary(new long[] {950, 50}, new long[2], new double[] {1, 1},
                null, null, new String[] {"a", "b"}, new String[] {"a", "b"}, 2), 1000));
        double[] tenants = {1, 2, 3, 4, 5};
        stats.put("tenant_id", stats(new ConnectorPartitionSummary(new long[] {200, 200, 200, 200, 200}, new long[5],
                new double[] {1, 1, 1, 1, 1}, tenants, tenants, null, null, 3, new long[] {1, 2, 3, 4, 5}), 1000));
        ScalarOperator nameA = new BinaryPredicateOperator(BinaryType.EQ, NAME, ConstantOperator.createVarchar("a"));
        PartitionRowsEstimate estimate = CollectedFreshnessRule.apply(PartitionAnalyzedRows.estimate(
                List.of(nameA, eq(TENANT, 1), ge(TS, "2026-10-03T00:00:00")), PARTITION_COLUMNS, stats,
                current(stats, Map.of()), Map.of("event_ts", DAY), Double.NaN, columns -> TableChangesSince.UNCHANGED));
        assertEquals(Set.of("name"), estimate.coveredPartitionColumns());
        assertEquals(950, estimate.rows(), 0.5);
    }

    @Test
    public void testStringEquality() {
        long[] rows = {100, 50};
        ConnectorPartitionSummary summary = new ConnectorPartitionSummary(rows, new long[2], new double[] {1, 1},
                null, null, new String[] {"acme", "zed"}, new String[] {"acme", "zed"}, 3);
        Map<String, ConnectorTableColumnStats> stats = byColumn("name", stats(summary, 150));
        ScalarOperator acme = new BinaryPredicateOperator(BinaryType.EQ, NAME, ConstantOperator.createVarchar("acme"));
        assertEquals(100, est(List.of(acme), stats, Map.of()), 0.5);
    }

    // A long IN list over many merged string entries looks each point up once: it is estimated where comparing each
    // point with each entry would run past the planning budget, and gives the count the comparisons would.
    @Test
    public void testLongStringInOverMergedEntries() {
        int n = 20_000;
        long[] rows = new long[n];
        String[] values = new String[n];
        for (int i = 0; i < n; i++) {
            rows[i] = 10;
            values[i] = String.format("tenant-%05d", i);
        }
        // merged entries: the min and max of each are one string (ConnectorPartitionSummaryLoader#buildColumn)
        double[] ndv = new double[n];
        Arrays.fill(ndv, 1);
        ConnectorPartitionSummary merged = new ConnectorPartitionSummary(rows, new long[n], ndv, null, null, values,
                values.clone(), 3);
        List<ScalarOperator> points = new ArrayList<>();
        points.add(NAME);
        for (int i = 0; i < 1500; i++) {
            points.add(ConstantOperator.createVarchar(values[i * 10]));
        }
        ScalarOperator in = new InPredicateOperator(false, points);
        // an equality is compared with each entry as before: no index is built for it
        ScalarOperator one = new BinaryPredicateOperator(BinaryType.EQ, NAME, ConstantOperator.createVarchar(values[7]));
        assertEquals(10, est(List.of(one), byColumn("name", stats(merged, 10L * n)), Map.of()), 0.5);
        assertFalse(merged.pointIndexBuilt());
        assertEquals(1500 * 10, est(List.of(in), byColumn("name", stats(merged, 10L * n)), Map.of()), 0.5);
        assertTrue(merged.pointIndexBuilt());
        // the same bounds as two strings each: every point is compared with every entry, over the budget
        String[] maxs = new String[n];
        for (int i = 0; i < n; i++) {
            maxs[i] = new String(values[i]);
        }
        ConnectorPartitionSummary compared = new ConnectorPartitionSummary(rows, new long[n], ndv, null, null, values,
                maxs, 3);
        PartitionRowsEstimate estimate = PartitionAnalyzedRows.estimate(List.of(in), PARTITION_COLUMNS,
                byColumn("name", stats(compared, 10L * n)), Map.of(), Map.of("event_ts", DAY), Double.NaN);
        assertEquals(DeclineReason.OVER_BUDGET, estimate.declinedReason());
        // a point entry and an entry with a range answer together
        ConnectorPartitionSummary mixed = new ConnectorPartitionSummary(new long[] {10, 20, 30}, new long[3],
                new double[] {1, 2, 1}, null, null, new String[] {"a", "c", "x"},
                new String[] {"a", "e", "x"}, 3);
        ScalarOperator someIn = new InPredicateOperator(false, NAME, ConstantOperator.createVarchar("a"),
                ConstantOperator.createVarchar("d"));
        // "a": the whole first entry; "d": one of the two values of [c, e]; nothing of "x"
        assertEquals(10 + 10, est(List.of(someIn), byColumn("name", stats(mixed, 60)), Map.of()), 0.5);
    }

    @Test
    public void testHandledConjuncts() {
        assertTrue(PartitionAnalyzedRows.isHandled(ge(TS, "2026-10-02T00:00:00"), PARTITION_COLUMNS));
        assertTrue(PartitionAnalyzedRows.isHandled(eq(TENANT, 1), PARTITION_COLUMNS));
        assertFalse(PartitionAnalyzedRows.isHandled(new BinaryPredicateOperator(BinaryType.NE, TENANT,
                ConstantOperator.createBigint(1)), PARTITION_COLUMNS));
        assertFalse(PartitionAnalyzedRows.isHandled(eq(TENANT, 1), Set.of("event_ts")));
        // a string column is handled for equality only
        assertFalse(PartitionAnalyzedRows.isHandled(new BinaryPredicateOperator(BinaryType.GE, NAME,
                ConstantOperator.createVarchar("a")), PARTITION_COLUMNS));
        List<ScalarOperator> notIn = new ArrayList<>();
        notIn.add(new InPredicateOperator(true, TENANT, ConstantOperator.createBigint(1)));
        assertFalse(PartitionAnalyzedRows.isHandled(notIn.get(0), PARTITION_COLUMNS));
    }

    private static ScalarOperator cmp(BinaryType type, ColumnRefOperator ref, long value) {
        return new BinaryPredicateOperator(type, ref, ConstantOperator.createBigint(value));
    }

    // identity tenant partitions 1 and 2 holding 10 and 1,000,000 rows
    private static Map<String, ConnectorTableColumnStats> twoTenants() {
        ConnectorPartitionSummary summary = new ConnectorPartitionSummary(new long[] {10, 1000000}, new long[2],
                new double[] {1, 1}, new double[] {1, 2}, new double[] {1, 2}, null, null, 5);
        return byColumn("tenant_id", stats(summary, 1000010));
    }

    @Test
    public void testOpenAndClosedBounds() {
        Map<String, ConnectorTableColumnStats> stats = twoTenants();
        assertEquals(10, est(List.of(cmp(BinaryType.LT, TENANT, 2)), stats, Map.of()), 0.5);
        assertEquals(1000010, est(List.of(cmp(BinaryType.LE, TENANT, 2)), stats, Map.of()), 0.5);
        assertEquals(1000000, est(List.of(cmp(BinaryType.GT, TENANT, 1)), stats, Map.of()), 0.5);
        assertEquals(1000010, est(List.of(cmp(BinaryType.GE, TENANT, 1)), stats, Map.of()), 0.5);
        // the stricter of two bounds at one point wins
        assertEquals(10, est(List.of(cmp(BinaryType.LE, TENANT, 2), cmp(BinaryType.LT, TENANT, 2)), stats, Map.of()),
                0.5);
        // an empty interval matches nothing: the aggregate answers
        assertTrue(Double.isNaN(est(List.of(cmp(BinaryType.GT, TENANT, 2), cmp(BinaryType.LT, TENANT, 2)), stats,
                Map.of())));
    }

    @Test
    public void testConjunctOnColumnWithoutSummaryIsNotApplied() {
        // both are partition columns but only one has statistics: the other's conjunct is not in the applied ones,
        // so the optimizer still estimates its selectivity
        Map<String, ConnectorTableColumnStats> stats = byColumn("event_ts", dayStats(100, 100, 100));
        ScalarOperator fromDay1 = ge(TS, "2026-10-02T00:00:00");
        PartitionRowsEstimate estimate = estimate(List.of(fromDay1, eq(TENANT, 50)), stats);
        assertEquals(200, estimate.rows(), 1.0);
        assertEquals(List.of(fromDay1), estimate.appliedConjuncts());
    }

    @Test
    public void testLongStringBoundsFallBack() {
        long[] rows = {100, 5000};
        // the analyzed max of a character column is cut to a 200 character prefix
        ConnectorPartitionSummary summary = new ConnectorPartitionSummary(rows, new long[2], new double[] {1, 1},
                null, null, new String[] {"a", "b".repeat(200)}, new String[] {"a", "b".repeat(200)}, 3);
        Map<String, ConnectorTableColumnStats> stats = byColumn("name", stats(summary, 5100));
        ScalarOperator in = new InPredicateOperator(false, NAME, ConstantOperator.createVarchar("a"),
                ConstantOperator.createVarchar("b".repeat(300)));
        assertTrue(Double.isNaN(est(List.of(in), stats, Map.of())));
    }

    @Test
    public void testIntegersBeyondDoublePrecisionFallBack() {
        long big = 1L << 53;
        ConnectorPartitionSummary summary = new ConnectorPartitionSummary(new long[] {7, 9}, new long[2],
                new double[] {1, 1}, new double[] {big, big + 1}, new double[] {big, big + 1}, null, null, 5);
        Map<String, ConnectorTableColumnStats> stats = byColumn("tenant_id", stats(summary, 16));
        assertTrue(Double.isNaN(est(List.of(eq(TENANT, big)), stats, Map.of())));
    }

    @Test
    public void testPartitionRowCountsMustAgreeAcrossColumns() {
        // the same partitions and total, but the row counts moved between them
        double day0 = seconds("2026-10-01T00:00:00");
        double[] tsMin = {day0, day0 + DAY};
        double[] tsMax = {day0 + DAY - 1, day0 + 2 * DAY - 1};
        ConnectorPartitionSummary ts = new ConnectorPartitionSummary(new long[] {1000000, 1}, new long[2],
                new double[] {1000, 1}, tsMin, tsMax, null, null, 9);
        ConnectorPartitionSummary tenant = new ConnectorPartitionSummary(new long[] {1, 1000000}, new long[2],
                new double[] {1, 1}, new double[] {50, 50}, new double[] {50, 50}, null, null, 9);
        Map<String, ConnectorTableColumnStats> stats = new HashMap<>();
        stats.put("event_ts", stats(ts, 1000001));
        stats.put("tenant_id", stats(tenant, 1000001));
        // the two cannot be combined partition by partition: one column answers for its own conjunct only, whatever
        // the order of the conjuncts
        for (List<ScalarOperator> conjuncts : List.of(
                List.of(eq(TENANT, 50), ge(TS, "2026-10-01T00:00:00")),
                List.of(ge(TS, "2026-10-01T00:00:00"), eq(TENANT, 50)))) {
            PartitionRowsEstimate estimate = estimate(conjuncts, stats);
            assertEquals(1, estimate.coveredPartitionColumns().size());
            assertEquals(1, estimate.appliedConjuncts().size());
            assertEquals(1000001, estimate.rows(), 0.5);
        }
    }

    @Test
    public void testConjunctsOnOneColumnAreOneCondition() {
        Map<String, ConnectorTableColumnStats> stats = twoTenants();
        // the same equality twice, and a repeated IN value, count once
        assertEquals(1000000, est(List.of(eq(TENANT, 2), eq(TENANT, 2)), stats, Map.of()), 0.5);
        ScalarOperator in = new InPredicateOperator(false, TENANT, ConstantOperator.createBigint(2),
                ConstantOperator.createBigint(2), ConstantOperator.createBigint(1));
        assertEquals(1000010, est(List.of(in), stats, Map.of()), 0.5);
        // an IN list and an equality keep the values both allow
        assertEquals(1000000, est(List.of(in, eq(TENANT, 2)), stats, Map.of()), 0.5);
        // two different equalities match nothing: the aggregate answers
        assertTrue(Double.isNaN(est(List.of(eq(TENANT, 1), eq(TENANT, 2)), stats, Map.of())));
    }
}
