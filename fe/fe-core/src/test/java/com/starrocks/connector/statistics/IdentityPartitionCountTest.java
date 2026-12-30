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

import com.google.common.collect.Lists;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Function;
import com.starrocks.common.Config;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.OptimizerFactory;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsRequest;
import com.starrocks.type.BooleanType;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.Type;
import com.starrocks.type.VarcharType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

public class IdentityPartitionCountTest {
    private static final ColumnRefOperator DT = new ColumnRefOperator(1, DateType.DATE, "dt", true);
    private static final ColumnRefOperator REGION = new ColumnRefOperator(2, VarcharType.VARCHAR, "region", true);
    private static final ColumnRefOperator V = new ColumnRefOperator(3, IntegerType.INT, "v", true);
    private static final Map<ColumnRefOperator, Column> COLUMNS = Map.of(
            DT, new Column("dt", DateType.DATE), REGION, new Column("region", VarcharType.VARCHAR),
            V, new Column("v", IntegerType.INT));

    private final long savedMaxPartitions = Config.connector_metadata_summary_max_partitions_per_table;

    @AfterEach
    public void restore() {
        Config.connector_metadata_summary_max_partitions_per_table = savedMaxPartitions;
    }

    private static ConstantOperator date(int day) {
        return ConstantOperator.createDate(LocalDate.of(2026, 12, day).atStartOfDay());
    }

    private static ConstantOperator varchar(String value) {
        return ConstantOperator.createVarchar(value);
    }

    // dt 1..3 x region a/b, 10 * day rows each, plus a NULL dt partition of 7 rows and a NULL region one of 5
    private static IdentityPartitionSummary summary() {
        IdentityPartitionSummary.Builder builder = new IdentityPartitionSummary.Builder(1, List.of("DT", "Region"),
                null);
        for (int day = 1; day <= 3; day++) {
            builder.add(new ConstantOperator[] {date(day), varchar("a")}, 10L * day, 1);
            builder.add(new ConstantOperator[] {date(day), varchar("b")}, 10L * day, 2);
        }
        builder.add(new ConstantOperator[] {null, varchar("a")}, 7, 1);
        builder.add(new ConstantOperator[] {date(1), null}, 5, 1);
        // merged into an existing partition
        builder.add(new ConstantOperator[] {date(1), varchar("a")}, 1, 1);
        // dropped: no rows left
        builder.add(new ConstantOperator[] {date(9), varchar("z")}, 0, 1);
        return builder.build();
    }

    private static Statistics count(IdentityPartitionSummary summary, ScalarOperator... conjuncts) {
        ScalarOperator predicate = conjuncts.length == 0 ? null : Utils.compoundAnd(conjuncts);
        ScanStatsRequest request = new ScanStatsRequest(null, "catalog", null, COLUMNS, List.of(), predicate, -1,
                null);
        return IdentityPartitionCount.count(request, summary, -1, "test");
    }

    @Test
    public void testSummaryMergesAndDropsEmptyPartitions() {
        IdentityPartitionSummary summary = summary();
        Assertions.assertEquals(8, summary.partitionCount());
        Assertions.assertEquals(List.of("dt", "region"), summary.columns());
        Assertions.assertEquals(10 + 20 + 30 + 10 + 20 + 30 + 7 + 5 + 1, summary.totalRows());
    }

    @Test
    public void testNoPredicateCountsAll() {
        Statistics statistics = count(summary());
        Assertions.assertEquals(133, statistics.getOutputRowCount(), 0.1);
        Assertions.assertEquals(Statistics.RowCountGranularity.PARTITION, statistics.getRowCountGranularity());
        Assertions.assertTrue(statistics.getAppliedConjuncts().isEmpty());
    }

    @Test
    public void testEqualityAndRangeApplied() {
        ScalarOperator eq = BinaryPredicateOperator.eq(DT, date(2));
        Statistics statistics = count(summary(), eq);
        Assertions.assertEquals(40, statistics.getOutputRowCount(), 0.1);
        Assertions.assertEquals(List.of(eq), statistics.getAppliedConjuncts());
        Assertions.assertEquals(1, statistics.getVersionDistinctValues().get(DT).ndv(), 0.1);

        ScalarOperator range = BinaryPredicateOperator.ge(DT, date(2));
        statistics = count(summary(), range);
        Assertions.assertEquals(100, statistics.getOutputRowCount(), 0.1);
        Assertions.assertEquals(List.of(range), statistics.getAppliedConjuncts());
    }

    @Test
    public void testInAndNotIn() {
        ScalarOperator in = new InPredicateOperator(false, REGION, varchar("b"));
        Assertions.assertEquals(60, count(summary(), in).getOutputRowCount(), 0.1);
        // NOT IN keeps no NULL partition either
        ScalarOperator notIn = new InPredicateOperator(true, REGION, varchar("b"));
        Assertions.assertEquals(10 + 20 + 30 + 7 + 1, count(summary(), notIn).getOutputRowCount(), 0.1);
    }

    @Test
    public void testNullPartitions() {
        ScalarOperator isNull = new IsNullPredicateOperator(DT);
        Statistics statistics = count(summary(), isNull);
        Assertions.assertEquals(7, statistics.getOutputRowCount(), 0.1);
        Assertions.assertEquals(List.of(isNull), statistics.getAppliedConjuncts());
        ScalarOperator isNotNull = new IsNullPredicateOperator(true, REGION);
        Assertions.assertEquals(128, count(summary(), isNotNull).getOutputRowCount(), 0.1);
    }

    @Test
    public void testFoldedExpressionApplied() {
        // an OR is folded per partition
        ScalarOperator or = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR,
                BinaryPredicateOperator.eq(DT, date(1)), BinaryPredicateOperator.eq(DT, date(3)));
        Statistics statistics = count(summary(), or);
        // the NULL dt partition is UNKNOWN for both sides: dropped
        Assertions.assertEquals(List.of(or), statistics.getAppliedConjuncts());
        Assertions.assertEquals(11 + 10 + 5 + 30 + 30, statistics.getOutputRowCount(), 0.1);

        // NOT of UNKNOWN stays UNKNOWN: the NULL dt partition is dropped again
        ScalarOperator not = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.NOT,
                BinaryPredicateOperator.eq(DT, date(1)));
        statistics = count(summary(), not);
        Assertions.assertEquals(List.of(not), statistics.getAppliedConjuncts());
        Assertions.assertEquals(133 - 26 - 7, statistics.getOutputRowCount(), 0.1);

        IdentityPartitionSummary.Builder builder = new IdentityPartitionSummary.Builder(1, List.of("dt"), null);
        builder.add(new ConstantOperator[] {date(1)}, 10, 1);
        builder.add(new ConstantOperator[] {date(2)}, 20, 1);
        builder.add(new ConstantOperator[] {date(3)}, 30, 1);
        statistics = count(builder.build(), or);
        Assertions.assertEquals(List.of(or), statistics.getAppliedConjuncts());
        Assertions.assertEquals(40, statistics.getOutputRowCount(), 0.1);
    }

    @Test
    public void testDataColumnConjunctLeftToOptimizer() {
        ScalarOperator onData = BinaryPredicateOperator.eq(V, ConstantOperator.createInt(1));
        ScalarOperator mixed = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR,
                BinaryPredicateOperator.eq(DT, date(1)), onData);
        ScalarOperator eq = BinaryPredicateOperator.eq(REGION, varchar("a"));
        Statistics statistics = count(summary(), onData, mixed, eq);
        Assertions.assertEquals(List.of(eq), statistics.getAppliedConjuncts());
        Assertions.assertEquals(10 + 20 + 30 + 7 + 1, statistics.getOutputRowCount(), 0.1);
    }

    @Test
    public void testUnboundValueLeavesConjunct() {
        IdentityPartitionSummary.Builder builder = new IdentityPartitionSummary.Builder(1, List.of("dt"), null);
        builder.add(new ConstantOperator[] {date(1)}, 10, 1);
        builder.add(new ConstantOperator[] {IdentityPartitionSummary.UNBOUND}, 20, 1);
        ScalarOperator eq = BinaryPredicateOperator.eq(DT, date(1));
        Statistics statistics = count(builder.build(), eq);
        Assertions.assertTrue(statistics.getAppliedConjuncts().isEmpty());
        Assertions.assertEquals(30, statistics.getOutputRowCount(), 0.1);
        Assertions.assertFalse(statistics.getVersionDistinctValues().containsKey(DT));
    }

    @Test
    public void testCountOfAnotherScanOnItsOwnConjuncts() {
        IdentityPartitionSummary summary = summary();
        count(summary, BinaryPredicateOperator.eq(DT, date(2)));
        // another scan, its own references and conjunct printed alike
        ColumnRefOperator otherDt = new ColumnRefOperator(11, DateType.DATE, "dt", true);
        ScalarOperator eq = new BinaryPredicateOperator(BinaryType.EQ, otherDt, date(2));
        ScanStatsRequest request = new ScanStatsRequest(null, "catalog", null,
                Map.of(otherDt, new Column("dt", DateType.DATE)), List.of(), eq, -1, null);
        Statistics statistics = IdentityPartitionCount.count(request, summary, -1, "test");
        Assertions.assertEquals(List.of(eq), statistics.getAppliedConjuncts());
        Assertions.assertEquals(40, statistics.getOutputRowCount(), 0.1);
    }

    private static ConstantOperator day(int day) {
        return ConstantOperator.createDate(LocalDate.of(2020, 1, 1).plusDays(day).atStartOfDay());
    }

    // `days` days x region a/b of 10 rows each, added in an order that is not theirs and in two files each
    private static IdentityPartitionSummary largeTable(int days, long maxPartitions) {
        Config.connector_metadata_summary_max_partitions_per_table = maxPartitions;
        IdentityPartitionSummary.Builder builder = new IdentityPartitionSummary.Builder(1, List.of("dt", "region"),
                null);
        for (int file = 0; file < 2; file++) {
            for (int i = 0; i < days; i++) {
                int day = (int) (i * 7919L % days);
                builder.add(new ConstantOperator[] {day(day), varchar("a")}, 5, 1);
                builder.add(new ConstantOperator[] {day(day), varchar("b")}, 5, 1);
            }
        }
        return builder.build();
    }

    @Test
    public void testTooManyPartitionsAreFolded() {
        // 100 days fold into a range each
        IdentityPartitionSummary summary = largeTable(100, 20);
        Assertions.assertEquals(20, summary.partitionCount());
        Assertions.assertEquals(90, summary.folded.size());
        Assertions.assertEquals(2000, summary.totalRows());
        Statistics all = count(summary);
        Assertions.assertEquals(2000, all.getOutputRowCount(), 0.1);
        Assertions.assertTrue(all.getVersionDistinctValues().isEmpty());

        // the latest days alone: exact, on every column
        ScalarOperator latest = BinaryPredicateOperator.ge(DT, day(95));
        ScalarOperator region = BinaryPredicateOperator.eq(REGION, varchar("a"));
        Statistics statistics = count(summary, latest, region);
        Assertions.assertEquals(50, statistics.getOutputRowCount(), 0.1);
        Assertions.assertEquals(List.of(latest, region), statistics.getAppliedConjuncts());
        Assertions.assertTrue(statistics.getEstimatedConjuncts().isEmpty());
        Assertions.assertEquals(5, statistics.getVersionDistinctValues().get(DT).ndv(), 0.1);

        // folded days, a day a range: exact too, but their other values are not known
        statistics = count(summary, BinaryPredicateOperator.lt(DT, day(30)));
        Assertions.assertEquals(600, statistics.getOutputRowCount(), 0.1);
        Assertions.assertTrue(statistics.getEstimatedConjuncts().isEmpty());
        Assertions.assertTrue(statistics.getVersionDistinctValues().isEmpty());
        Assertions.assertNull(count(summary, BinaryPredicateOperator.lt(DT, day(30)), region));
        Assertions.assertNull(count(summary, region));
    }

    @Test
    public void testFoldedRangesOfSeveralValues() {
        IdentityPartitionSummary summary = largeTable(5000, 2000);
        Assertions.assertEquals(2000, summary.partitionCount());
        Assertions.assertTrue(summary.folded.size() <= FoldedPartitions.MAX_RANGES);
        Assertions.assertTrue(summary.folded.stream().anyMatch(range -> !range.isOneValue()));
        Assertions.assertEquals(100_000, summary.totalRows());

        Assertions.assertEquals(100, count(summary, BinaryPredicateOperator.ge(DT, day(4995))).getOutputRowCount(),
                0.1);
        // the ranges at the ends are kept in part
        for (int end = 1000; end < 1010; end++) {
            ScalarOperator before = BinaryPredicateOperator.lt(DT, day(end));
            Assertions.assertEquals(20 * end, count(summary, before).getOutputRowCount(), 400);
            Assertions.assertEquals(20 * (5000 - end),
                    count(summary, BinaryPredicateOperator.ge(DT, day(end))).getOutputRowCount(), 400);
        }
        FoldedPartitions.Range<ConstantOperator> range = summary.folded.stream()
                .filter(r -> !r.isOneValue()).findFirst().orElseThrow();
        ScalarOperator least = BinaryPredicateOperator.eq(DT, range.least());
        Statistics statistics = count(summary, least);
        Assertions.assertEquals((double) range.rows() / range.values(), statistics.getOutputRowCount(), 1);
        Assertions.assertEquals(List.of(least), statistics.getEstimatedConjuncts());
        Assertions.assertEquals(100_000 - statistics.getOutputRowCount(),
                count(summary, new InPredicateOperator(true, DT, range.least())).getOutputRowCount(), 1);
        Assertions.assertEquals(1, count(summary, new IsNullPredicateOperator(DT)).getOutputRowCount(), 0.1);
        Assertions.assertEquals(100_000, count(summary, new IsNullPredicateOperator(true, DT)).getOutputRowCount(), 1);
        // not a comparison of the column: open on a range
        ScalarOperator month = new CallOperator("month", IntegerType.TINYINT, Lists.newArrayList(DT),
                ExprUtils.getBuiltinFunction("month", new Type[] {DateType.DATE},
                        Function.CompareMode.IS_IDENTICAL));
        Assertions.assertNull(count(summary, BinaryPredicateOperator.eq(month, ConstantOperator.createTinyInt((byte) 3))));
    }

    @Test
    public void testEmptyPartitionsAreNotFolded() {
        Config.connector_metadata_summary_max_partitions_per_table = 100;
        IdentityPartitionSummary.Builder builder = new IdentityPartitionSummary.Builder(1, List.of("dt"), null);
        // every second one is empty
        for (int i = 0; i < 10_000; i++) {
            builder.add(new ConstantOperator[] {day(i)}, i % 2 == 0 ? 0 : 10, 1);
        }
        IdentityPartitionSummary summary = builder.build();
        Assertions.assertEquals(50_000, summary.totalRows());
        Assertions.assertTrue(summary.folded.stream().anyMatch(range -> !range.isOneValue()));
        for (FoldedPartitions.Range<ConstantOperator> range : summary.folded) {
            Assertions.assertEquals(10, range.rows() / range.values(), 1);
        }
    }

    @Test
    public void testFoldedNullAndUnboundValues() {
        Config.connector_metadata_summary_max_partitions_per_table = 1;
        IdentityPartitionSummary.Builder builder = new IdentityPartitionSummary.Builder(1, List.of("dt"), null);
        builder.add(new ConstantOperator[] {null}, 7, 1);
        builder.add(new ConstantOperator[] {date(1)}, 10, 1);
        builder.add(new ConstantOperator[] {date(2)}, 20, 1);
        builder.add(new ConstantOperator[] {null}, 1, 1);
        // empty: does not take the place of one with rows
        builder.add(new ConstantOperator[] {date(3)}, 0, 1);
        IdentityPartitionSummary summary = builder.build();
        Assertions.assertEquals(38, summary.totalRows());
        Assertions.assertEquals(8, count(summary, new IsNullPredicateOperator(DT)).getOutputRowCount(), 0.1);
        Assertions.assertEquals(30, count(summary, BinaryPredicateOperator.ge(DT, date(1))).getOutputRowCount(), 0.1);

        IdentityPartitionSummary.Builder unbound = new IdentityPartitionSummary.Builder(1, List.of("dt", "region"),
                null);
        unbound.add(new ConstantOperator[] {IdentityPartitionSummary.UNBOUND, varchar("a")}, 7, 1);
        unbound.add(new ConstantOperator[] {IdentityPartitionSummary.UNBOUND, varchar("b")}, 7, 1);
        Assertions.assertThrows(ConnectorMetadataSummary.TooLargeException.class, unbound::build);
    }

    @Test
    public void testKeyTellsStringConstantsApart() {
        // the second list's first value is "a', 'b": both print alike
        ScalarOperator three = new InPredicateOperator(false, REGION, varchar("a"), varchar("b"), varchar("c"));
        ScalarOperator two = new InPredicateOperator(false, REGION, varchar("a', 'b"), varchar("c"));
        Assertions.assertNotEquals(IdentityPartitionCount.key(three), IdentityPartitionCount.key(two));
        IdentityPartitionSummary summary = summary();
        Assertions.assertEquals(133 - 5, count(summary, three).getOutputRowCount(), 0.1);
        Statistics statistics = count(summary, two);
        Assertions.assertEquals(List.of(two), statistics.getAppliedConjuncts());
        Assertions.assertEquals(1, statistics.getOutputRowCount(), 0.1);
        // a NULL and the string 'null'
        ScalarOperator withNull = new InPredicateOperator(false, REGION, varchar("a"),
                ConstantOperator.createNull(VarcharType.VARCHAR));
        ScalarOperator withString = new InPredicateOperator(false, REGION, varchar("a"), varchar("null"));
        Assertions.assertNotEquals(IdentityPartitionCount.key(withNull), IdentityPartitionCount.key(withString));
    }

    private static CallOperator fn(String name, Type returnType, ScalarOperator... args) {
        Type[] argTypes = Arrays.stream(args).map(ScalarOperator::getType).toArray(Type[]::new);
        Function function = ExprUtils.getBuiltinFunction(name, argTypes, Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF);
        return new CallOperator(name, returnType, Lists.newArrayList(args), function);
    }

    @Test
    public void testFoldedNullIsUnknownUnderNot() {
        IdentityPartitionSummary.Builder builder = new IdentityPartitionSummary.Builder(1, List.of("v"), null);
        builder.add(new ConstantOperator[] {ConstantOperator.createInt(0)}, 10, 1);
        builder.add(new ConstantOperator[] {ConstantOperator.createInt(1)}, 20, 1);
        builder.add(new ConstantOperator[] {ConstantOperator.createInt(2)}, 30, 1);
        // NOT CAST(1 DIV v AS BOOLEAN): NULL for v = 0, which NOT keeps NULL
        ScalarOperator not = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.NOT,
                new CastOperator(BooleanType.BOOLEAN,
                        fn("int_divide", IntegerType.INT, ConstantOperator.createInt(1), V)));
        Statistics statistics = count(builder.build(), not);
        if (statistics.getAppliedConjuncts().isEmpty()) {
            // not folded here: left to the optimizer, counting all
            Assertions.assertEquals(60, statistics.getOutputRowCount(), 0.1);
        } else {
            Assertions.assertEquals(30, statistics.getOutputRowCount(), 0.1);
        }
    }

    @Test
    public void testCountPredictedOverTheBudgetNotStarted() {
        IdentityPartitionSummary.Builder builder = new IdentityPartitionSummary.Builder(1, List.of("v"), null);
        for (int v = 0; v < 20_000; v++) {
            builder.add(new ConstantOperator[] {ConstantOperator.createInt(v)}, 1, 1);
        }
        IdentityPartitionSummary summary = builder.build();
        ScanStatsRequest request = new ScanStatsRequest(null, "catalog", null, COLUMNS, List.of(),
                BinaryPredicateOperator.lt(V, ConstantOperator.createInt(10)), -1, null);
        // 2 passes x 20k partitions x 1 conjunct x 200 ns = 8 ms
        Assertions.assertNull(IdentityPartitionCount.count(request, summary, 1, "test"));
        // Verify the row count independently of how long the scan takes on the test runner.
        Statistics statistics = IdentityPartitionCount.count(request, summary, -1, "test");
        Assertions.assertNotNull(statistics);
        Assertions.assertEquals(10, statistics.getOutputRowCount(), 0.1);
    }

    @Test
    public void testEstimatedBytesCountStrings() {
        IdentityPartitionSummary.Builder shortValues = new IdentityPartitionSummary.Builder(1, List.of("region"), null);
        IdentityPartitionSummary.Builder longValues = new IdentityPartitionSummary.Builder(1, List.of("region"), null);
        for (int i = 0; i < 100; i++) {
            shortValues.add(new ConstantOperator[] {varchar("r" + i)}, 1, 1);
            longValues.add(new ConstantOperator[] {varchar("r" + i + "x".repeat(1000))}, 1, 1);
        }
        IdentityPartitionSummary small = shortValues.build();
        IdentityPartitionSummary large = longValues.build();
        Assertions.assertTrue(large.estimatedBytes() - small.estimatedBytes() >= 100 * 1000);
    }

    @Test
    public void testNotCountedAgainAfterATimeoutInTheQuery() {
        OptimizerContext session = OptimizerFactory.mockContext(new ColumnRefFactory());
        ScanStatsRequest request = new ScanStatsRequest(session, "catalog", null, COLUMNS, List.of(),
                BinaryPredicateOperator.eq(DT, date(2)), -1, null);
        IdentityPartitionSummary summary = summary();
        Assertions.assertNotNull(IdentityPartitionCount.count(request, summary, 100, "test"));
        session.getExternalScanStatsCache().rememberTimedOut("identityPartitionCount:test@1", 100);
        Assertions.assertNull(IdentityPartitionCount.count(request, summary, 100, "test"));
    }

    @Test
    public void testLargeInListPredictedByItsValues() {
        IdentityPartitionSummary.Builder builder = new IdentityPartitionSummary.Builder(1, List.of("v"), null);
        for (int v = 0; v < 1_000; v++) {
            builder.add(new ConstantOperator[] {ConstantOperator.createInt(v)}, 1, 1);
        }
        ScalarOperator[] in = new ScalarOperator[901];
        in[0] = V;
        for (int i = 1; i < in.length; i++) {
            in[i] = ConstantOperator.createInt(i - 1);
        }
        ScanStatsRequest request = new ScanStatsRequest(null, "catalog", null, COLUMNS, List.of(),
                new InPredicateOperator(false, in), -1, null);
        // 2 passes x 1000 partitions x 901 comparisons x 200 ns = 360 ms
        Assertions.assertNull(IdentityPartitionCount.count(request, builder.build(), 100, "test"));
        Assertions.assertEquals(900, IdentityPartitionCount.count(request, builder.build(), -1, "test")
                .getOutputRowCount(), 0.1);
    }

    @Test
    public void testCountOrRequest() throws Exception {
        ConnectorMetadataSummaryStore store = ConnectorMetadataSummaryStore.get();
        store.clear();
        try {
            ScanStatsRequest request = new ScanStatsRequest(null, "catalog", null, COLUMNS, List.of(), null, -1, null);
            // not built for this scan: no build is asked for
            Assertions.assertNull(IdentityPartitionCount.countOrRequest(request, source(1, "reason"), -1, "test"));
            store.awaitBuilds(10_000);
            Assertions.assertNull(store.kept("test:t"));
            // the first scan asks for the summary, the next counts over it
            Assertions.assertNull(IdentityPartitionCount.countOrRequest(request, source(1, null), -1, "test"));
            store.awaitBuilds(10_000);
            Assertions.assertEquals(133, IdentityPartitionCount.countOrRequest(request, source(1, null), -1, "test")
                    .getOutputRowCount(), 0.1);
            // a later version counts over the kept summary while its lineage allows it
            Assertions.assertEquals(133, IdentityPartitionCount.countOrRequest(request, source(3, "reason"), -1, "test")
                    .getOutputRowCount(), 0.1);
            Assertions.assertNull(IdentityPartitionCount.countOrRequest(request, source(4, "reason"), -1, "test"));
        } finally {
            store.awaitBuilds(10_000);
            store.clear();
        }
    }

    private static IdentityPartitionSource source(long version, String notBuiltFor) {
        return new IdentityPartitionSource("test:t", version, SummaryLineage.versionsBehind(2), "t", notBuiltFor,
                () -> previous -> summary());
    }
}
