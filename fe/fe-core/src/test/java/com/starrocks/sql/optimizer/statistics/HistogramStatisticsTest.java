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

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.type.BooleanType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.VarcharType;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public class HistogramStatisticsTest {
    @Test
    public void testColumnToConstant() {
        ColumnRefOperator columnRefOperator = new ColumnRefOperator(0, IntegerType.BIGINT, "v1", true);

        List<Bucket> bucketList = new ArrayList<>();
        bucketList.add(new Bucket(1D, 10D, 100L, 20L));
        bucketList.add(new Bucket(15D, 20D, 200L, 20L));
        bucketList.add(new Bucket(21D, 36D, 300L, 20L));
        bucketList.add(new Bucket(40D, 45D, 400L, 20L));
        bucketList.add(new Bucket(46D, 46D, 500L, 100L));
        bucketList.add(new Bucket(47D, 47D, 600L, 100L));
        bucketList.add(new Bucket(48D, 60D, 700L, 20L));
        bucketList.add(new Bucket(61D, 65D, 800L, 20L));
        bucketList.add(new Bucket(66D, 99D, 900L, 20L));
        bucketList.add(new Bucket(100D, 100D, 1000L, 100L));
        Histogram histogram = new Histogram(bucketList, Maps.newHashMap());

        Statistics.Builder builder = Statistics.builder();
        builder.setOutputRowCount(1000);
        builder.addColumnStatistic(columnRefOperator, ColumnStatistic.builder()
                .setMinValue(1)
                .setMaxValue(100)
                .setNullsFraction(0)
                .setAverageRowSize(20)
                .setDistinctValuesCount(20)
                .setHistogram(histogram)
                .build());
        Statistics statistics = builder.build();

        check(columnRefOperator, "GT", 0, statistics, 1000);
        check(columnRefOperator, "GT", 1, statistics, 1000);
        check(columnRefOperator, "GT", 10, statistics, 900);
        check(columnRefOperator, "GT", 12, statistics, 900);
        check(columnRefOperator, "GT", 15, statistics, 900);
        check(columnRefOperator, "GT", 20, statistics, 800);
        check(columnRefOperator, "GT", 25, statistics, 773);
        check(columnRefOperator, "GT", 37, statistics, 700);
        check(columnRefOperator, "GT", 48, statistics, 400);
        check(columnRefOperator, "GT", 49, statistics, 391);
        check(columnRefOperator, "GT", 99, statistics, 100);
        check(columnRefOperator, "GT", 100, statistics, 50);
        check(columnRefOperator, "GT", 105, statistics, 1);

        check(columnRefOperator, "GE", 0, statistics, 1000);
        check(columnRefOperator, "GE", 1, statistics, 1000);
        check(columnRefOperator, "GE", 10, statistics, 920);
        check(columnRefOperator, "GE", 12, statistics, 900);
        check(columnRefOperator, "GE", 15, statistics, 900);
        check(columnRefOperator, "GE", 20, statistics, 820);
        check(columnRefOperator, "GE", 25, statistics, 773);
        check(columnRefOperator, "GE", 37, statistics, 700);
        check(columnRefOperator, "GE", 48, statistics, 400);
        check(columnRefOperator, "GE", 49, statistics, 391);
        check(columnRefOperator, "GE", 99, statistics, 120);
        check(columnRefOperator, "GE", 100, statistics, 100);
        check(columnRefOperator, "GE", 105, statistics, 1);

        check(columnRefOperator, "LT", 0, statistics, 1);
        check(columnRefOperator, "LT", 1, statistics, 1);
        check(columnRefOperator, "LT", 10, statistics, 80);
        check(columnRefOperator, "LT", 12, statistics, 100);
        check(columnRefOperator, "LT", 15, statistics, 100);
        check(columnRefOperator, "LT", 20, statistics, 180);
        check(columnRefOperator, "LT", 25, statistics, 221);
        check(columnRefOperator, "LT", 37, statistics, 300);
        check(columnRefOperator, "LT", 46, statistics, 400);
        check(columnRefOperator, "LT", 48, statistics, 600);
        check(columnRefOperator, "LT", 49, statistics, 606);
        check(columnRefOperator, "LT", 99, statistics, 880);
        check(columnRefOperator, "LT", 100, statistics, 900);
        check(columnRefOperator, "LT", 105, statistics, 1000);

        check(columnRefOperator, "LE", 0, statistics, 1);
        check(columnRefOperator, "LE", 1, statistics, 1);
        check(columnRefOperator, "LE", 10, statistics, 100);
        check(columnRefOperator, "LE", 12, statistics, 100);
        check(columnRefOperator, "LE", 15, statistics, 100);
        check(columnRefOperator, "LE", 20, statistics, 200);
        check(columnRefOperator, "LE", 25, statistics, 221);
        check(columnRefOperator, "LE", 37, statistics, 300);
        check(columnRefOperator, "LE", 48, statistics, 600);
        check(columnRefOperator, "LE", 49, statistics, 606);
        check(columnRefOperator, "LE", 99, statistics, 900);
        check(columnRefOperator, "LE", 100, statistics, 1000);
        check(columnRefOperator, "LE", 105, statistics, 1000);

        between(columnRefOperator, "GT", 1, "LT", 10, statistics, 80);
        between(columnRefOperator, "GT", 1, "LT", 16, statistics, 116);
        between(columnRefOperator, "GT", 1, "LT", 36, statistics, 280);
        between(columnRefOperator, "GT", 1, "LT", 43, statistics, 348);
        between(columnRefOperator, "GT", 16, "LT", 47, statistics, 380);
        between(columnRefOperator, "GT", 16, "LT", 53, statistics, 513);
        between(columnRefOperator, "GT", 46, "LT", 47, statistics, 1);
        between(columnRefOperator, "GT", 60, "LT", 99, statistics, 180);
        between(columnRefOperator, "GT", 1, "LT", 100, statistics, 900);

        between(columnRefOperator, "GE", 1, "LE", 10, statistics, 100);
        between(columnRefOperator, "GE", 1, "LE", 16, statistics, 116);
        between(columnRefOperator, "GE", 1, "LE", 36, statistics, 300);
        between(columnRefOperator, "GE", 1, "LE", 43, statistics, 348);
        between(columnRefOperator, "GE", 16, "LE", 47, statistics, 480);
        between(columnRefOperator, "GE", 16, "LE", 53, statistics, 513);
        between(columnRefOperator, "GE", 46, "LE", 47, statistics, 200);
        between(columnRefOperator, "GE", 60, "LE", 99, statistics, 220);
        between(columnRefOperator, "GE", 1, "LE", 100, statistics, 1000);
        between(columnRefOperator, "GE", 1, "LE", 1000, statistics, 1000);
    }

    @Test
    public void testColumnToConstantExcludesNullFraction() {
        ColumnRefOperator columnRefOperator = new ColumnRefOperator(0, IntegerType.BIGINT, "v1", true);

        List<Bucket> bucketList = new ArrayList<>();
        bucketList.add(new Bucket(1D, 10D, 100L, 20L));
        bucketList.add(new Bucket(15D, 20D, 200L, 20L));
        bucketList.add(new Bucket(21D, 36D, 300L, 20L));
        bucketList.add(new Bucket(40D, 45D, 400L, 20L));
        bucketList.add(new Bucket(46D, 46D, 500L, 100L));
        bucketList.add(new Bucket(47D, 47D, 600L, 100L));
        bucketList.add(new Bucket(48D, 60D, 700L, 20L));
        bucketList.add(new Bucket(61D, 65D, 800L, 20L));
        bucketList.add(new Bucket(66D, 99D, 900L, 20L));
        bucketList.add(new Bucket(100D, 100D, 1000L, 100L));
        Histogram histogram = new Histogram(bucketList, Maps.newHashMap());

        double nullsFraction = 0.2;
        Statistics.Builder builder = Statistics.builder();
        builder.setOutputRowCount(1000);
        builder.addColumnStatistic(columnRefOperator, ColumnStatistic.builder()
                .setMinValue(1)
                .setMaxValue(100)
                .setNullsFraction(nullsFraction)
                .setAverageRowSize(20)
                .setDistinctValuesCount(20)
                .setHistogram(histogram)
                .build());
        Statistics statistics = builder.build();

        check(columnRefOperator, "GT", 10, statistics, 720);
        check(columnRefOperator, "GT", 20, statistics, 640);
        check(columnRefOperator, "GT", 99, statistics, 80);
        check(columnRefOperator, "GE", 10, statistics, 736);
        check(columnRefOperator, "LT", 10, statistics, 64);
        check(columnRefOperator, "LT", 20, statistics, 144);
        check(columnRefOperator, "LE", 10, statistics, 80);
        check(columnRefOperator, "LE", 20, statistics, 160);
    }

    void check(ColumnRefOperator columnRefOperator, String type, int constant, Statistics statistics, int rowCount) {
        BinaryPredicateOperator binaryPredicateOperator
                = new BinaryPredicateOperator(BinaryType.valueOf(type),
                columnRefOperator, ConstantOperator.createBigint(constant));
        Statistics estimated = PredicateStatisticsCalculator.statisticsCalculate(binaryPredicateOperator, statistics);
        Assertions.assertEquals(rowCount, estimated.getOutputRowCount(), 0.1);
    }

    void between(ColumnRefOperator columnRefOperator, String greaterType, int min, String lessType,
                 int max, Statistics statistics, int rowCount) {
        BinaryPredicateOperator binaryPredicateOperator = new BinaryPredicateOperator(
                BinaryType.valueOf(greaterType),
                columnRefOperator,
                ConstantOperator.createBigint(min));
        Statistics estimated = PredicateStatisticsCalculator.statisticsCalculate(binaryPredicateOperator, statistics);

        binaryPredicateOperator = new BinaryPredicateOperator(BinaryType.valueOf(lessType),
                columnRefOperator,
                ConstantOperator.createBigint(max));
        estimated = PredicateStatisticsCalculator.statisticsCalculate(binaryPredicateOperator, estimated);

        Assertions.assertEquals(rowCount, estimated.getOutputRowCount(), 0.1);
    }

    @Test
    public void testColumnToColumn() {
        ColumnRefOperator leftColumnRefOperator = new ColumnRefOperator(0, IntegerType.BIGINT, "v1", true);
        List<Bucket> leftBucketList = new ArrayList<>();
        leftBucketList.add(new Bucket(1D, 10D, 100L, 20L));
        leftBucketList.add(new Bucket(15D, 20D, 200L, 20L));
        leftBucketList.add(new Bucket(21D, 36D, 300L, 20L));
        leftBucketList.add(new Bucket(40D, 45D, 400L, 20L));
        leftBucketList.add(new Bucket(46D, 46D, 500L, 100L));
        leftBucketList.add(new Bucket(47D, 47D, 600L, 100L));
        leftBucketList.add(new Bucket(48D, 58D, 700L, 20L));
        leftBucketList.add(new Bucket(61D, 65D, 800L, 20L));
        leftBucketList.add(new Bucket(66D, 99D, 900L, 20L));
        leftBucketList.add(new Bucket(100D, 100D, 1000L, 100L));
        HashMap<String, Long> leftMcv = new HashMap<>();
        leftMcv.put("59", 500L);
        leftMcv.put("38", 300L);
        leftMcv.put("17", 200L);
        Histogram leftHistogram = new Histogram(leftBucketList, leftMcv);

        ColumnRefOperator rightColumnRefOperator = new ColumnRefOperator(1, IntegerType.BIGINT, "v2", true);
        List<Bucket> rightBucketList = new ArrayList<>();
        rightBucketList.add(new Bucket(1D, 15D, 200L, 20L));
        rightBucketList.add(new Bucket(18D, 38D, 300L, 20L));
        rightBucketList.add(new Bucket(41D, 55D, 400L, 20L));
        rightBucketList.add(new Bucket(56D, 56D, 500L, 100L));
        rightBucketList.add(new Bucket(57D, 57D, 600L, 100L));
        rightBucketList.add(new Bucket(58D, 67D, 700L, 20L));
        rightBucketList.add(new Bucket(70D, 98D, 900L, 20L));
        rightBucketList.add(new Bucket(100D, 100D, 1000L, 100L));
        HashMap<String, Long> rightMcv = new HashMap<>();
        rightMcv.put("99", 500L);
        rightMcv.put("16", 300L);
        rightMcv.put("17", 200L);
        Histogram rightHistogram = new Histogram(rightBucketList, rightMcv);

        Statistics.Builder builder = Statistics.builder();
        builder.setOutputRowCount(2000 * 2000);
        builder.addColumnStatistic(leftColumnRefOperator, ColumnStatistic.builder()
                .setMinValue(1)
                .setMaxValue(100)
                .setNullsFraction(0)
                .setAverageRowSize(20)
                .setDistinctValuesCount(20)
                .setHistogram(leftHistogram)
                .build());
        builder.addColumnStatistic(rightColumnRefOperator, ColumnStatistic.builder()
                .setMinValue(1)
                .setMaxValue(100)
                .setNullsFraction(0)
                .setAverageRowSize(20)
                .setDistinctValuesCount(20)
                .setHistogram(rightHistogram)
                .build());
        Statistics statistics = builder.build();
        BinaryPredicateOperator binaryPredicateOperator = new BinaryPredicateOperator(BinaryType.EQ,
                leftColumnRefOperator, rightColumnRefOperator);

        ConnectContext connectContext = UtFrameUtils.createDefaultCtx();
        connectContext.getSessionVariable().setCboEnableHistogramJoinEstimation(false);
        Statistics estimated = PredicateStatisticsCalculator.statisticsCalculate(binaryPredicateOperator, statistics);
        Assertions.assertEquals(2, estimated.getColumnStatistics().size());
        Assertions.assertEquals(estimated.getColumnStatistic(leftColumnRefOperator).getHistogram(), leftHistogram);
        Assertions.assertEquals(estimated.getColumnStatistic(rightColumnRefOperator).getHistogram(), rightHistogram);
        Assertions.assertEquals(200000, estimated.getOutputRowCount(), 0.1);

        connectContext.getSessionVariable().setCboEnableHistogramJoinEstimation(true);
        estimated = PredicateStatisticsCalculator.statisticsCalculate(binaryPredicateOperator, statistics);
        Assertions.assertEquals(2, estimated.getColumnStatistics().size());
        Assertions.assertEquals(5, estimated.getColumnStatistic(leftColumnRefOperator).getHistogram().getMCV().size());
        Assertions.assertEquals(15, estimated.getColumnStatistic(leftColumnRefOperator).getHistogram().getBuckets().size());
        Assertions.assertEquals(5, estimated.getColumnStatistic(rightColumnRefOperator).getHistogram().getMCV().size());
        Assertions.assertEquals(15, estimated.getColumnStatistic(rightColumnRefOperator).getHistogram().getBuckets().size());
        Assertions.assertNotEquals(estimated.getColumnStatistic(leftColumnRefOperator).getHistogram(), leftHistogram);
        Assertions.assertNotEquals(estimated.getColumnStatistic(rightColumnRefOperator).getHistogram(), rightHistogram);
        Assertions.assertEquals(83576, estimated.getOutputRowCount(), 0.1);

        // Histogram row counts exclude nulls, but the input cardinality still includes them.
        double leftNullFraction = 0.2;
        double rightNullFraction = 0.3;
        Statistics statisticsWithNulls = Statistics.buildFrom(statistics)
                .addColumnStatistic(leftColumnRefOperator,
                        ColumnStatistic.buildFrom(statistics.getColumnStatistic(leftColumnRefOperator))
                                .setNullsFraction(leftNullFraction)
                                .build())
                .addColumnStatistic(rightColumnRefOperator,
                        ColumnStatistic.buildFrom(statistics.getColumnStatistic(rightColumnRefOperator))
                                .setNullsFraction(rightNullFraction)
                                .build())
                .build();
        Statistics estimatedWithNulls = PredicateStatisticsCalculator.statisticsCalculate(
                binaryPredicateOperator, statisticsWithNulls);
        Assertions.assertEquals(83576 * (1 - leftNullFraction) * (1 - rightNullFraction),
                estimatedWithNulls.getOutputRowCount(), 0.1);
    }

    @Test
    public void testStringPlaceholderBucketJoinFallsBackToNdv() {
        ColumnRefOperator leftColumnRefOperator = new ColumnRefOperator(0, VarcharType.VARCHAR, "s1", true);
        List<Bucket> leftBucketList = new ArrayList<>();
        leftBucketList.add(new Bucket(Double.POSITIVE_INFINITY, Double.POSITIVE_INFINITY, 153L, 0L));
        HashMap<String, Long> leftMcv = new HashMap<>();
        leftMcv.put("a", 100L);
        leftMcv.put("b", 50L);
        Histogram leftHistogram = new Histogram(leftBucketList, leftMcv);

        ColumnRefOperator rightColumnRefOperator = new ColumnRefOperator(1, VarcharType.VARCHAR, "s2", true);
        List<Bucket> rightBucketList = new ArrayList<>();
        rightBucketList.add(new Bucket(Double.POSITIVE_INFINITY, Double.POSITIVE_INFINITY, 200L, 0L));
        HashMap<String, Long> rightMcv = new HashMap<>();
        rightMcv.put("x", 80L);
        rightMcv.put("y", 40L);
        Histogram rightHistogram = new Histogram(rightBucketList, rightMcv);

        Statistics.Builder builder = Statistics.builder();
        builder.setOutputRowCount(2000 * 2000);
        builder.addColumnStatistic(leftColumnRefOperator, ColumnStatistic.builder()
                .setNullsFraction(0)
                .setAverageRowSize(20)
                .setDistinctValuesCount(10)
                .setHistogram(leftHistogram)
                .build());
        builder.addColumnStatistic(rightColumnRefOperator, ColumnStatistic.builder()
                .setNullsFraction(0)
                .setAverageRowSize(20)
                .setDistinctValuesCount(20)
                .setHistogram(rightHistogram)
                .build());
        Statistics statistics = builder.build();
        BinaryPredicateOperator binaryPredicateOperator = new BinaryPredicateOperator(BinaryType.EQ,
                leftColumnRefOperator, rightColumnRefOperator);

        ConnectContext connectContext = UtFrameUtils.createDefaultCtx();
        connectContext.getSessionVariable().setCboEnableHistogramJoinEstimation(false);
        Statistics off = PredicateStatisticsCalculator.statisticsCalculate(binaryPredicateOperator, statistics);
        Assertions.assertEquals(200000, off.getOutputRowCount(), 0.1);

        connectContext.getSessionVariable().setCboEnableHistogramJoinEstimation(true);
        Statistics on = PredicateStatisticsCalculator.statisticsCalculate(binaryPredicateOperator, statistics);
        Assertions.assertEquals(200000, on.getOutputRowCount(), 0.1);

        // The bucket-based join estimator must decline for char-family placeholders.
        Optional<Histogram> joined = BinaryPredicateStatisticCalculator.updateHistWithJoin(
                builder.build().getColumnStatistic(leftColumnRefOperator), VarcharType.VARCHAR,
                builder.build().getColumnStatistic(rightColumnRefOperator), VarcharType.VARCHAR);
        Assertions.assertTrue(joined.isEmpty());
    }

    private static ColumnStatistic uniformInts(long rows) {
        // ids 0..99, equally frequent, plus the value 7 as an MCV holding a hundredth of the rows
        Histogram histogram = new Histogram(List.of(new Bucket(0, 99, rows - rows / 100, rows / 100)),
                new HashMap<>(Map.of("7", rows / 100)));
        return ColumnStatistic.builder().setMinValue(0).setMaxValue(99).setDistinctValuesCount(100)
                .setNullsFraction(0).setHistogram(histogram).build();
    }

    @Test
    public void testJoinHistogramDeclinesCountsWhoseProductOverflows() {
        // 4e9 x 4e9 rows: a product of counts would pass Long.MAX_VALUE and turn the selectivity negative
        Assertions.assertTrue(BinaryPredicateStatisticCalculator.updateHistWithJoin(uniformInts(4_000_000_000L),
                IntegerType.BIGINT, uniformInts(4_000_000_000L), IntegerType.BIGINT).isEmpty());
        // 1e8 x 1e8 rows stay within a long
        Assertions.assertTrue(BinaryPredicateStatisticCalculator.updateHistWithJoin(uniformInts(100_000_000L),
                IntegerType.BIGINT, uniformInts(100_000_000L), IntegerType.BIGINT).isPresent());
    }

    @Test
    public void testStringPlaceholderBucketJoinWithOverlappingMcvFallsBackToNdv() {
        ColumnRefOperator leftColumnRefOperator = new ColumnRefOperator(0, VarcharType.VARCHAR, "s1", true);
        List<Bucket> leftBucketList = new ArrayList<>();
        leftBucketList.add(new Bucket(Double.POSITIVE_INFINITY, Double.POSITIVE_INFINITY, 1_000_000L, 0L));
        HashMap<String, Long> leftMcv = new HashMap<>();
        leftMcv.put("a", 100L);
        leftMcv.put("b", 50L);
        Histogram leftHistogram = new Histogram(leftBucketList, leftMcv);

        ColumnRefOperator rightColumnRefOperator = new ColumnRefOperator(1, VarcharType.VARCHAR, "s2", true);
        List<Bucket> rightBucketList = new ArrayList<>();
        rightBucketList.add(new Bucket(Double.POSITIVE_INFINITY, Double.POSITIVE_INFINITY, 1_000_000L, 0L));
        HashMap<String, Long> rightMcv = new HashMap<>();
        rightMcv.put("a", 80L);
        rightMcv.put("y", 40L);
        Histogram rightHistogram = new Histogram(rightBucketList, rightMcv);

        Statistics.Builder builder = Statistics.builder();
        builder.setOutputRowCount(2000 * 2000);
        builder.addColumnStatistic(leftColumnRefOperator, ColumnStatistic.builder()
                .setNullsFraction(0)
                .setAverageRowSize(20)
                .setDistinctValuesCount(10)
                .setHistogram(leftHistogram)
                .build());
        builder.addColumnStatistic(rightColumnRefOperator, ColumnStatistic.builder()
                .setNullsFraction(0)
                .setAverageRowSize(20)
                .setDistinctValuesCount(20)
                .setHistogram(rightHistogram)
                .build());
        Statistics statistics = builder.build();
        BinaryPredicateOperator binaryPredicateOperator = new BinaryPredicateOperator(BinaryType.EQ,
                leftColumnRefOperator, rightColumnRefOperator);

        ConnectContext connectContext = UtFrameUtils.createDefaultCtx();
        connectContext.getSessionVariable().setCboEnableHistogramJoinEstimation(true);
        Statistics on = PredicateStatisticsCalculator.statisticsCalculate(binaryPredicateOperator, statistics);
        Assertions.assertEquals(200000, on.getOutputRowCount(), 0.1);

        Optional<Histogram> joined = BinaryPredicateStatisticCalculator.updateHistWithJoin(
                builder.build().getColumnStatistic(leftColumnRefOperator), VarcharType.VARCHAR,
                builder.build().getColumnStatistic(rightColumnRefOperator), VarcharType.VARCHAR);
        Assertions.assertTrue(joined.isEmpty());
    }

    @Test
    public void testNotHitBucketInHist() {
        List<Bucket> bucketList = new ArrayList<>();
        bucketList.add(new Bucket(1D, 10D, 100L, 20L));
        bucketList.add(new Bucket(15D, 20D, 200L, 20L));
        Histogram histogram = new Histogram(bucketList, Maps.newHashMap());

        // histogram doesn't contain the predicate range
        ColumnStatistic columnStatistic = new ColumnStatistic(1, 50, 0, 4, 500,
                histogram, ColumnStatistic.StatisticType.ESTIMATE);
        Optional<Histogram> notExist = BinaryPredicateStatisticCalculator.updateHistWithGreaterThan(columnStatistic,
                Optional.of(new ConstantOperator(400, IntegerType.BIGINT)), true);
        Assertions.assertFalse(notExist.isPresent());

        notExist = BinaryPredicateStatisticCalculator.updateHistWithLessThan(columnStatistic,
                Optional.of(new ConstantOperator(-1, IntegerType.BIGINT)), true);
        Assertions.assertFalse(notExist.isPresent());

        // only one bucket in histogram can cover the predicate range
        Optional<Histogram> exist = BinaryPredicateStatisticCalculator.updateHistWithGreaterThan(columnStatistic,
                Optional.of(new ConstantOperator(18, IntegerType.BIGINT)), true);
        Assertions.assertEquals(exist.get().getBuckets().size(), 1);
        exist = BinaryPredicateStatisticCalculator.updateHistWithLessThan(columnStatistic,
                Optional.of(new ConstantOperator(3, IntegerType.BIGINT)), true);
        Assertions.assertEquals(exist.get().getBuckets().size(), 1);

        // all the two bucket in histogram can cover the predicate range
        exist = BinaryPredicateStatisticCalculator.updateHistWithGreaterThan(columnStatistic,
                Optional.of(new ConstantOperator(3, IntegerType.BIGINT)), true);
        Assertions.assertEquals(exist.get().getBuckets().size(), 2);
        exist = BinaryPredicateStatisticCalculator.updateHistWithLessThan(columnStatistic,
                Optional.of(new ConstantOperator(18, IntegerType.BIGINT)), true);
        Assertions.assertEquals(exist.get().getBuckets().size(), 2);
    }

    @Test
    public void testUpdateHistWithEqual() {
        List<Bucket> bucketList = new ArrayList<>();
        bucketList.add(new Bucket(1D, 10D, 100L, 20L));
        bucketList.add(new Bucket(15D, 20D, 200L, 20L));
        Map<String, Long> mcv = new HashMap<>();
        mcv.put("22", 100L);
        Histogram histogram = new Histogram(bucketList, mcv);
        ColumnStatistic columnStatistic = new ColumnStatistic(1, 50, 0, 4, 500,
                histogram, ColumnStatistic.StatisticType.ESTIMATE);

        // histogram doesn't contain the constant
        Optional<Histogram> notExist = BinaryPredicateStatisticCalculator.updateHistWithEqual(columnStatistic,
                Optional.of(new ConstantOperator(12, IntegerType.BIGINT)));
        Assertions.assertFalse(notExist.isPresent());

        // histogram contains the constant in the mcv
        Optional<Histogram> exist = BinaryPredicateStatisticCalculator.updateHistWithEqual(columnStatistic,
                Optional.of(new ConstantOperator(22, IntegerType.BIGINT)));
        Assertions.assertTrue(exist.isPresent());
        Assertions.assertEquals(exist.get().getBuckets().size(), 0);
        Assertions.assertEquals(exist.get().getMCV(), mcv);

        // histogram contains the constant in a bucket
        exist = BinaryPredicateStatisticCalculator.updateHistWithEqual(columnStatistic,
                Optional.of(new ConstantOperator(2, IntegerType.BIGINT)));
        Assertions.assertTrue(exist.isPresent());
        Assertions.assertEquals(exist.get().getBuckets().size(), 0);
        Assertions.assertTrue(exist.get().getMCV().containsKey("2"));
    }

    @Test
    public void testHitBucketInHist() {
        List<Bucket> bucketList = new ArrayList<>();
        bucketList.add(new Bucket(1D, 10D, 100L, 20L));
        bucketList.add(new Bucket(15D, 20D, 200L, 20L));
        bucketList.add(new Bucket(25, 30, 300L, 20L));

        Map<String, Long> mcv = Maps.newHashMap();
        mcv.put("11", 500L);
        Histogram histogram = new Histogram(bucketList, mcv);
        ColumnRefOperator columnRefOperator = new ColumnRefOperator(0, IntegerType.BIGINT, "v1", true);
        ColumnStatistic columnStatistic = new ColumnStatistic(1, 50, 0, 4, 40,
                histogram, ColumnStatistic.StatisticType.ESTIMATE);
        BinaryPredicateOperator eq10 = new BinaryPredicateOperator(
                BinaryType.EQ,
                columnRefOperator,
                ConstantOperator.createBigint(10));
        Statistics.Builder builder = Statistics.builder();
        builder.setOutputRowCount(100000);
        builder.addColumnStatistic(columnRefOperator, columnStatistic);
        Statistics statistics = builder.build();

        // hit upper bound
        Statistics estimated = BinaryPredicateStatisticCalculator.estimateColumnToConstantComparison(
                Optional.of(columnRefOperator),
                columnStatistic, eq10, Optional.of(ConstantOperator.createBigint(10)), statistics);
        Assertions.assertEquals(20, estimated.getOutputRowCount(), 0.001);

        // in second bucket
        new BinaryPredicateOperator(
                BinaryType.EQ,
                columnRefOperator,
                ConstantOperator.createBigint(15));
        estimated = BinaryPredicateStatisticCalculator.estimateColumnToConstantComparison(Optional.of(columnRefOperator),
                columnStatistic, eq10, Optional.of(ConstantOperator.createBigint(15)), statistics);
        Assertions.assertEquals(16, estimated.getOutputRowCount(), 0.001);

        // not in bucket
        BinaryPredicateOperator eq35 = new BinaryPredicateOperator(
                BinaryType.EQ,
                columnRefOperator,
                ConstantOperator.createBigint(35));
        estimated = BinaryPredicateStatisticCalculator.estimateColumnToConstantComparison(Optional.of(columnRefOperator),
                columnStatistic, eq35, Optional.of(ConstantOperator.createBigint(35)), statistics);
        Assertions.assertEquals(961.53846, estimated.getOutputRowCount(), 0.001);
    }

    @Test
    public void testHitMCV() {
        Map<String, Long> mcv = Maps.newHashMap();
        mcv.put("0", 500L);
        Histogram histogram = new Histogram(new ArrayList<>(), mcv);
        ColumnRefOperator columnRefOperator = new ColumnRefOperator(0, BooleanType.BOOLEAN, "b1", true);
        ColumnStatistic columnStatistic = new ColumnStatistic(0, 1, 0, 4, 2, histogram, ColumnStatistic.StatisticType.ESTIMATE);
        BinaryPredicateOperator eq10 = new BinaryPredicateOperator(
                BinaryType.EQ,
                columnRefOperator,
                ConstantOperator.createBoolean(false));
        Statistics.Builder builder = Statistics.builder();
        builder.setOutputRowCount(100000);
        builder.addColumnStatistic(columnRefOperator, columnStatistic);
        Statistics statistics = builder.build();

        // hit upper bound
        Statistics estimated = BinaryPredicateStatisticCalculator.estimateColumnToConstantComparison(
                Optional.of(columnRefOperator),
                columnStatistic, eq10, Optional.of(ConstantOperator.createBoolean(false)), statistics);
        Assertions.assertEquals(500L, estimated.getOutputRowCount(), 0.001);


        mcv = Maps.newHashMap();
        mcv.put("0", 500L);
        mcv.put("1", 500L);
        histogram = new Histogram(new ArrayList<>(), mcv);
        columnRefOperator = new ColumnRefOperator(0, BooleanType.BOOLEAN, "b1", true);
        columnStatistic = new ColumnStatistic(0, 1, 0, 4, 2, histogram, ColumnStatistic.StatisticType.ESTIMATE);
        builder = Statistics.builder();
        builder.setOutputRowCount(100000);
        builder.addColumnStatistic(columnRefOperator, columnStatistic);
        statistics = builder.build();

        estimated = PredicateStatisticsCalculator.statisticsCalculate(columnRefOperator, statistics);
        Assertions.assertEquals(500L, estimated.getOutputRowCount(), 0.001);
    }

    @Test
    public void testColumnNotEqualToOutOfDomainConstantWithMcvOnlyHistogram() {
        Map<String, Long> mcv = Maps.newHashMap();
        mcv.put("0", 1L);
        mcv.put("1", 3L);
        Histogram histogram = new Histogram(new ArrayList<>(), mcv);
        ColumnRefOperator columnRefOperator = new ColumnRefOperator(0, BooleanType.BOOLEAN, "b1", true);
        ColumnStatistic columnStatistic = new ColumnStatistic(0, 1, 0, 4, 2,
                histogram, ColumnStatistic.StatisticType.ESTIMATE);

        Statistics.Builder builder = Statistics.builder();
        builder.setOutputRowCount(4);
        builder.addColumnStatistic(columnRefOperator, columnStatistic);
        Statistics statistics = builder.build();

        BinaryPredicateOperator neOutOfDomain = new BinaryPredicateOperator(
                BinaryType.NE,
                columnRefOperator,
                ConstantOperator.createBigint(2));
        Statistics estimated = BinaryPredicateStatisticCalculator.estimateColumnToConstantComparison(
                Optional.of(columnRefOperator),
                columnStatistic,
                neOutOfDomain,
                Optional.of(ConstantOperator.createBigint(2)),
                statistics);

        Assertions.assertFalse(Double.isNaN(estimated.getOutputRowCount()));
        Assertions.assertEquals(3L, estimated.getOutputRowCount(), 0.001);
    }

    @Test
    public void testColumnNotEqualToConstantExcludesNullRows() {
        Map<String, Long> mcv = Maps.newHashMap();
        mcv.put("10", 236L);
        Histogram histogram = new Histogram(new ArrayList<>(), mcv);
        ColumnRefOperator columnRefOperator = new ColumnRefOperator(0, IntegerType.BIGINT, "v1", true);
        ColumnStatistic columnStatistic = new ColumnStatistic(1, 1000, 0.2, 8, 62,
                histogram, ColumnStatistic.StatisticType.ESTIMATE);

        Statistics statistics = Statistics.builder()
                .setOutputRowCount(1000)
                .addColumnStatistic(columnRefOperator, columnStatistic)
                .build();

        BinaryPredicateOperator ne = new BinaryPredicateOperator(
                BinaryType.NE, columnRefOperator, ConstantOperator.createBigint(10));
        Statistics estimated = BinaryPredicateStatisticCalculator.estimateColumnToConstantComparison(
                Optional.of(columnRefOperator), columnStatistic, ne,
                Optional.of(ConstantOperator.createBigint(10)), statistics);

        Assertions.assertEquals(564L, estimated.getOutputRowCount(), 0.001);
        Assertions.assertEquals(0.0, estimated.getColumnStatistic(columnRefOperator).getNullsFraction(), 0.001);
    }

    private static final ColumnRefOperator STRING_COLUMN = new ColumnRefOperator(0, VarcharType.VARCHAR, "s", true);

    // A string column as stats collection stores it: the MCVs plus one [+inf, +inf] placeholder bucket that
    // holds the remaining rows. 1000 rows: 'hot' x 600, then 200 other values x 2 rows each.
    private static Statistics stringColumnWithPlaceholderBucket() {
        Map<String, Long> mcv = Maps.newHashMap();
        mcv.put("hot", 600L);
        List<Bucket> placeholderBucket = List.of(
                new Bucket(Double.POSITIVE_INFINITY, Double.POSITIVE_INFINITY, 400L, 0L));
        ColumnStatistic columnStatistic = new ColumnStatistic(Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY,
                0, 20, 201, new Histogram(placeholderBucket, mcv), ColumnStatistic.StatisticType.ESTIMATE);
        return Statistics.builder()
                .setOutputRowCount(1000)
                .addColumnStatistic(STRING_COLUMN, columnStatistic)
                .build();
    }

    private static Statistics estimateStringComparison(BinaryType binaryType, String value) {
        Statistics statistics = stringColumnWithPlaceholderBucket();
        ConstantOperator constant = ConstantOperator.createVarchar(value);
        return BinaryPredicateStatisticCalculator.estimateColumnToConstantComparison(Optional.of(STRING_COLUMN),
                statistics.getColumnStatistic(STRING_COLUMN), new BinaryPredicateOperator(binaryType, STRING_COLUMN,
                        constant), Optional.of(constant), statistics);
    }

    @Test
    public void testPlaceholderBucketEqualMcv() {
        // Given a string column whose histogram has MCV {'hot': 600} and only a [+inf, +inf] placeholder bucket
        // CASE WHEN s = 'hot'  correct row estimate is returned END

        String mcvValue = "hot";
        double expectedRowCount = 600;

        Statistics actual = estimateStringComparison(BinaryType.EQ, mcvValue);

        Assertions.assertEquals(expectedRowCount, actual.getOutputRowCount(), 0.001);
    }

    @Test
    public void testPlaceholderBucketNotEqualMcv() {
        // Given a string column whose histogram has MCV {'hot': 600} and only a [+inf, +inf] placeholder bucket
        // CASE WHEN s <> 'hot' then row count is 1000-600 = 400 rows END

        String mcvValue = "hot";
        double expectedRowCount = 400;

        Statistics actual = estimateStringComparison(BinaryType.NE, mcvValue);

        Assertions.assertEquals(expectedRowCount, actual.getOutputRowCount(), 0.001);
    }

    @Test
    public void testPlaceholderBucketEqualNonMcv() {
        // Given a string column whose histogram has MCV {'hot': 600} and only a [+inf, +inf] placeholder bucket
        // CASE WHEN s = 'cold' misses the MCV THEN 400 non-MCV rows / 200 non-MCV values = 2 rows END

        String nonMcvValue = "cold";
        double expectedRowCount = 2;

        Statistics actual = estimateStringComparison(BinaryType.EQ, nonMcvValue);

        Assertions.assertEquals(expectedRowCount, actual.getOutputRowCount(), 0.001);
    }


    @Test
    public void testCoalesceJoinOnBucketUpperBound() {
        // Given l.k holding 600 x 1, 300 x 2 and 100 NULL over 1000 rows, collected with one MCV as {1: 600}
        // plus a [2, 2] bucket, and r.k holding 1000 x 2, collected as the MCV {2: 1000}
        // CASE WHEN l JOIN r ON COALESCE(l.k, 0) = r.k is estimated THEN r.k's 2 lands on the upper bound of
        // the coalesce bucket, which spreads the 300 rows outside its MCVs {1: 600, 0: 100} over its one
        // remaining value, so 300 x 1000 = 300000 rows match END

        final double leftRowCount = 1000;
        final double rightRowCount = 1000;
        final double expectedRowCount = 300_000;

        final ColumnRefOperator leftKey = new ColumnRefOperator(0, IntegerType.INT, "l.k", true);
        final ColumnRefOperator rightKey = new ColumnRefOperator(1, IntegerType.INT, "r.k", true);
        final ColumnRefOperator coalescedKey = new ColumnRefOperator(2, IntegerType.INT, "coalesce", true);
        final ColumnStatistic leftKeyStatistic = new ColumnStatistic(1, 2, 0.1, 4, 2,
                new Histogram(List.of(new Bucket(2, 2, 300L, 300L)), Map.of("1", 600L)),
                ColumnStatistic.StatisticType.ESTIMATE);
        final ColumnStatistic rightKeyStatistic = new ColumnStatistic(2, 2, 0, 4, 1,
                new Histogram(Map.of("2", 1000L)), ColumnStatistic.StatisticType.ESTIMATE);

        final Statistics leftStatistics = Statistics.builder()
                .setOutputRowCount(leftRowCount)
                .addColumnStatistic(leftKey, leftKeyStatistic)
                .build();
        final CallOperator coalesce = new CallOperator(FunctionSet.COALESCE, IntegerType.INT,
                Lists.newArrayList(leftKey, ConstantOperator.createInt(0)));
        final Statistics crossJoinStatistics = Statistics.builder()
                .setOutputRowCount(leftRowCount * rightRowCount)
                .addColumnStatistic(coalescedKey, ExpressionStatisticCalculator.calculate(coalesce, leftStatistics))
                .addColumnStatistic(rightKey, rightKeyStatistic)
                .build();
        UtFrameUtils.createDefaultCtx().getSessionVariable().setCboEnableHistogramJoinEstimation(true);

        final Statistics actual = PredicateStatisticsCalculator.statisticsCalculate(
                new BinaryPredicateOperator(BinaryType.EQ, coalescedKey, rightKey), crossJoinStatistics);

        Assertions.assertEquals(expectedRowCount, actual.getOutputRowCount(), 0.001);
    }

    @Test
    public void testCoalesceJoinOnMcvUpperBound() {
        // Given l.k holding 600 x 2, 300 x 1 and 100 NULL over 1000 rows, collected with one MCV as {2: 600}
        // plus a [1, 1] bucket, and r.k holding 600 x 3 and 400 x 2, collected as the MCV {3: 600} plus a [2, 2]
        // bucket
        // CASE WHEN l JOIN r ON COALESCE(l.k, 0) = r.k is estimated THEN the upper bound 2 of the coalesce bucket
        // is an MCV, so only its MCV rows match: 600 x 400 = 240000 rows, not another 300 x 400 from the
        // bucket END

        final double leftRowCount = 1000;
        final double rightRowCount = 1000;
        final double expectedRowCount = 240_000;

        final ColumnRefOperator leftKey = new ColumnRefOperator(0, IntegerType.INT, "l.k", true);
        final ColumnRefOperator rightKey = new ColumnRefOperator(1, IntegerType.INT, "r.k", true);
        final ColumnRefOperator coalescedKey = new ColumnRefOperator(2, IntegerType.INT, "coalesce", true);
        final ColumnStatistic leftKeyStatistic = new ColumnStatistic(1, 2, 0.1, 4, 2,
                new Histogram(List.of(new Bucket(1, 1, 300L, 300L)), Map.of("2", 600L)),
                ColumnStatistic.StatisticType.ESTIMATE);
        final ColumnStatistic rightKeyStatistic = new ColumnStatistic(2, 3, 0, 4, 2,
                new Histogram(List.of(new Bucket(2, 2, 400L, 400L)), Map.of("3", 600L)),
                ColumnStatistic.StatisticType.ESTIMATE);

        final Statistics leftStatistics = Statistics.builder()
                .setOutputRowCount(leftRowCount)
                .addColumnStatistic(leftKey, leftKeyStatistic)
                .build();
        final CallOperator coalesce = new CallOperator(FunctionSet.COALESCE, IntegerType.INT,
                Lists.newArrayList(leftKey, ConstantOperator.createInt(0)));
        final Statistics crossJoinStatistics = Statistics.builder()
                .setOutputRowCount(leftRowCount * rightRowCount)
                .addColumnStatistic(coalescedKey, ExpressionStatisticCalculator.calculate(coalesce, leftStatistics))
                .addColumnStatistic(rightKey, rightKeyStatistic)
                .build();
        UtFrameUtils.createDefaultCtx().getSessionVariable().setCboEnableHistogramJoinEstimation(true);

        final Statistics actual = PredicateStatisticsCalculator.statisticsCalculate(
                new BinaryPredicateOperator(BinaryType.EQ, coalescedKey, rightKey), crossJoinStatistics);

        Assertions.assertEquals(expectedRowCount, actual.getOutputRowCount(), 0.001);
    }

    @Test
    public void testUpdateHistWithJoin() {
        // no intersection.
        List<Bucket> bucketListLeft = new ArrayList<>();
        bucketListLeft.add(new Bucket(1D, 4D, 100L, 20L));
        bucketListLeft.add(new Bucket(15D, 24D, 200L, 20L));
        Map<String, Long> mcvLeft = new HashMap<>();
        mcvLeft.put("12", 300L);
        mcvLeft.put("22", 100L);
        Histogram histogramLeft = new Histogram(bucketListLeft, mcvLeft);
        ColumnStatistic columnStatisticLeft = new ColumnStatistic(1, 50, 0, 4, 500,
                histogramLeft, ColumnStatistic.StatisticType.ESTIMATE);

        List<Bucket> bucketListRight = new ArrayList<>();
        bucketListRight.add(new Bucket(5D, 11D, 100L, 20L));
        bucketListRight.add(new Bucket(30D, 35D, 200L, 20L));
        Map<String, Long> mcvRight = new HashMap<>();
        mcvRight.put("25", 80L);
        mcvRight.put("9", 50L);
        Histogram histogramRight = new Histogram(bucketListRight, mcvRight);
        ColumnStatistic columnStatisticRight = new ColumnStatistic(1, 50, 0, 4, 500,
                histogramRight, ColumnStatistic.StatisticType.ESTIMATE);

        Optional<Histogram> notExist = BinaryPredicateStatisticCalculator.updateHistWithJoin(
                columnStatisticLeft, IntegerType.BIGINT, columnStatisticRight, IntegerType.BIGINT);
        Assertions.assertTrue(notExist.isEmpty());

        // MCV to MCV intersection.
        mcvLeft = new HashMap<>();
        mcvLeft.put("10", 300L);
        mcvLeft.put("22", 100L);
        histogramLeft = new Histogram(List.of(), mcvLeft);
        columnStatisticLeft = new ColumnStatistic(1, 50, 0, 4, 500,
                histogramLeft, ColumnStatistic.StatisticType.ESTIMATE);

        mcvRight = new HashMap<>();
        mcvRight.put("22", 80L);
        mcvRight.put("9", 50L);
        histogramRight = new Histogram(List.of(), mcvRight);
        columnStatisticRight = new ColumnStatistic(1, 50, 0, 4, 500,
                histogramRight, ColumnStatistic.StatisticType.ESTIMATE);

        Optional<Histogram> exist = BinaryPredicateStatisticCalculator.updateHistWithJoin(
                columnStatisticLeft, IntegerType.BIGINT, columnStatisticRight, IntegerType.BIGINT);
        Assertions.assertTrue(exist.isPresent());
        Assertions.assertTrue(exist.get().getBuckets().isEmpty());
        Assertions.assertEquals(exist.get().getMCV().size(), 1);
        Assertions.assertEquals(exist.get().getMCV().get("22").longValue(), 100 * 80);

        // MCV to bucket intersection (upper).
        bucketListLeft = new ArrayList<>();
        bucketListLeft.add(new Bucket(1D, 4D, 100L, 20L));
        bucketListLeft.add(new Bucket(15D, 23D, 200L, 20L));
        mcvLeft = new HashMap<>();
        mcvLeft.put("10", 300L);
        mcvLeft.put("22", 100L);
        histogramLeft = new Histogram(bucketListLeft, mcvLeft);
        columnStatisticLeft = new ColumnStatistic(1, 50, 0, 4, 500,
                histogramLeft, ColumnStatistic.StatisticType.ESTIMATE);

        bucketListRight = new ArrayList<>();
        bucketListRight.add(new Bucket(5D, 10D, 100L, 20L));
        bucketListRight.add(new Bucket(30D, 35D, 200L, 20L));
        mcvRight = new HashMap<>();
        mcvRight.put("23", 80L);
        mcvRight.put("9", 50L);
        histogramRight = new Histogram(bucketListRight, mcvRight);
        columnStatisticRight = new ColumnStatistic(1, 50, 0, 4, 500,
                histogramRight, ColumnStatistic.StatisticType.ESTIMATE);

        exist = BinaryPredicateStatisticCalculator.updateHistWithJoin(columnStatisticLeft, IntegerType.BIGINT,
                columnStatisticRight, IntegerType.BIGINT);
        Assertions.assertTrue(exist.isPresent());
        Assertions.assertTrue(exist.get().getBuckets().isEmpty());
        Assertions.assertEquals(exist.get().getMCV().size(), 2);
        Assertions.assertEquals(exist.get().getMCV().get("10").longValue(), 300 * 20);
        Assertions.assertEquals(exist.get().getMCV().get("23").longValue(), 80 * 20);

        // MCV to bucket intersection (not upper).
        bucketListLeft = new ArrayList<>();
        bucketListLeft.add(new Bucket(1D, 4D, 100L, 20L));
        bucketListLeft.add(new Bucket(15D, 24D, 200L, 20L));
        mcvLeft = new HashMap<>();
        mcvLeft.put("10", 300L);
        mcvLeft.put("22", 100L);
        histogramLeft = new Histogram(bucketListLeft, mcvLeft);
        columnStatisticLeft = new ColumnStatistic(1, 50, 0, 4, 500,
                histogramLeft, ColumnStatistic.StatisticType.ESTIMATE);

        bucketListRight = new ArrayList<>();
        bucketListRight.add(new Bucket(5D, 11D, 100L, 20L));
        bucketListRight.add(new Bucket(30D, 35D, 200L, 20L));
        mcvRight = new HashMap<>();
        mcvRight.put("23", 80L);
        mcvRight.put("9", 50L);
        histogramRight = new Histogram(bucketListRight, mcvRight);
        columnStatisticRight = new ColumnStatistic(1, 50, 0, 4, 500,
                histogramRight, ColumnStatistic.StatisticType.ESTIMATE);

        exist = BinaryPredicateStatisticCalculator.updateHistWithJoin(columnStatisticLeft, IntegerType.BIGINT,
                columnStatisticRight, IntegerType.BIGINT);
        Assertions.assertTrue(exist.isPresent());
        Assertions.assertTrue(exist.get().getBuckets().isEmpty());
        Assertions.assertEquals(exist.get().getMCV().size(), 2);
        Assertions.assertEquals(exist.get().getMCV().get("10").longValue(), 300 * 14);
        Assertions.assertEquals(exist.get().getMCV().get("23").longValue(), 80 * 9);

        // bucket to bucket intersection (upper).
        bucketListLeft = new ArrayList<>();
        bucketListLeft.add(new Bucket(1D, 5D, 100L, 20L));
        bucketListLeft.add(new Bucket(15D, 24D, 200L, 20L));
        histogramLeft = new Histogram(bucketListLeft, new HashMap<>());
        columnStatisticLeft = new ColumnStatistic(1, 50, 0, 4, 500,
                histogramLeft, ColumnStatistic.StatisticType.ESTIMATE);

        bucketListRight = new ArrayList<>();
        bucketListRight.add(new Bucket(5D, 11D, 100L, 20L));
        bucketListRight.add(new Bucket(30D, 35D, 200L, 20L));
        histogramRight = new Histogram(bucketListRight, new HashMap<>());
        columnStatisticRight = new ColumnStatistic(1, 50, 0, 4, 500,
                histogramRight, ColumnStatistic.StatisticType.ESTIMATE);

        exist = BinaryPredicateStatisticCalculator.updateHistWithJoin(columnStatisticLeft, IntegerType.BIGINT,
                columnStatisticRight, IntegerType.BIGINT);
        Assertions.assertTrue(exist.isPresent());
        Assertions.assertTrue(exist.get().getMCV().isEmpty());
        Assertions.assertEquals(exist.get().getBuckets().size(), 1);
        Bucket joinBucket = exist.get().getBuckets().get(0);
        Assertions.assertEquals(joinBucket.getLower(), 5D, 0.001);
        Assertions.assertEquals(joinBucket.getUpper(), 5D, 0.001);
        Assertions.assertEquals(joinBucket.getCount().longValue(), 20L * 14L);
        Assertions.assertEquals(joinBucket.getUpperRepeats().longValue(), 20L * 14L);

        // bucket to bucket intersection (not upper).
        bucketListLeft = new ArrayList<>();
        bucketListLeft.add(new Bucket(1D, 9D, 100L, 20L));
        bucketListLeft.add(new Bucket(15D, 24D, 200L, 20L));
        histogramLeft = new Histogram(bucketListLeft, new HashMap<>());
        columnStatisticLeft = new ColumnStatistic(1, 50, 0, 4, 500,
                histogramLeft, ColumnStatistic.StatisticType.ESTIMATE);

        bucketListRight = new ArrayList<>();
        bucketListRight.add(new Bucket(5D, 11D, 100L, 20L));
        bucketListRight.add(new Bucket(30D, 35D, 200L, 20L));
        histogramRight = new Histogram(bucketListRight, new HashMap<>());
        columnStatisticRight = new ColumnStatistic(1, 50, 0, 4, 500,
                histogramRight, ColumnStatistic.StatisticType.ESTIMATE);

        exist = BinaryPredicateStatisticCalculator.updateHistWithJoin(columnStatisticLeft, IntegerType.BIGINT,
                columnStatisticRight, IntegerType.BIGINT);
        Assertions.assertTrue(exist.isPresent());
        Assertions.assertTrue(exist.get().getMCV().isEmpty());
        Assertions.assertEquals(exist.get().getBuckets().size(), 1);
        joinBucket = exist.get().getBuckets().get(0);
        Assertions.assertEquals(joinBucket.getLower(), 5D, 0.001);
        Assertions.assertEquals(joinBucket.getUpper(), 9D, 0.001);
        Assertions.assertEquals(joinBucket.getCount().longValue(), 833);
        Assertions.assertEquals(joinBucket.getUpperRepeats().longValue(), 20L * 14L);
    }

    @Test
    public void testDefaultPlaceholderBucketRoundTripTotalRows() throws Exception {
        String histogramJson =
                "{\"buckets\":[[\"Infinity\",\"Infinity\",153,0]],\"mcv\":[[\"1\",\"100\"],[\"2\",\"50\"]]}";

        List<Bucket> buckets = HistogramUtils.convertBuckets(histogramJson, VarcharType.VARCHAR);
        Map<String, Long> mcv = HistogramUtils.convertMCV(histogramJson);
        Histogram histogram = new Histogram(buckets, mcv);

        Assertions.assertEquals(1, buckets.size());
        Assertions.assertEquals(153L, buckets.get(0).getCount().longValue());
        Assertions.assertEquals(Double.POSITIVE_INFINITY, buckets.get(0).getLower());
        Assertions.assertEquals(Double.POSITIVE_INFINITY, buckets.get(0).getUpper());
        Assertions.assertTrue(buckets.get(0).getRowCountInBucket(0D, 0L, 10D, false).isEmpty());
        Assertions.assertTrue(buckets.get(0).getRowCountInBucket(42D, 0L, 10D, false).isEmpty());
        Assertions.assertEquals(303L, histogram.getTotalRows());
    }
    // A skewed string column: 'whale' in the MCV with 6000 rows, 100 other values with 10 rows each behind the
    // string placeholder bucket.
    private static ColumnStatistic skewedStringColumn() {
        List<Bucket> buckets = new ArrayList<>();
        buckets.add(new Bucket(Double.POSITIVE_INFINITY, Double.POSITIVE_INFINITY, 1000L, 0L));
        Map<String, Long> mcv = new HashMap<>();
        mcv.put("whale", 6000L);
        return ColumnStatistic.builder()
                .setNullsFraction(0)
                .setAverageRowSize(8)
                .setDistinctValuesCount(101)
                .setHistogram(new Histogram(buckets, mcv))
                .build();
    }

    @Test
    public void testEqualToMcvValueLeavesOneDistinctValue() {
        ColumnRefOperator tenant = new ColumnRefOperator(0, VarcharType.VARCHAR, "tenant", true);
        ColumnStatistic columnStatistic = skewedStringColumn();
        Statistics statistics = Statistics.builder().setOutputRowCount(7000)
                .addColumnStatistic(tenant, columnStatistic).build();
        ConstantOperator whale = ConstantOperator.createVarchar("whale");
        Statistics filtered = BinaryPredicateStatisticCalculator.estimateColumnToConstantComparison(
                Optional.of(tenant), columnStatistic, new BinaryPredicateOperator(BinaryType.EQ, tenant, whale),
                Optional.of(whale), statistics);
        Assertions.assertEquals(6000, filtered.getOutputRowCount(), 0.001);
        ColumnStatistic filteredTenant = filtered.getColumnStatistic(tenant);
        Assertions.assertEquals(1, filteredTenant.getDistinctValuesCount(), 0.001);
        Assertions.assertEquals(Map.of("whale", 6000L), filteredTenant.getHistogram().getMCV());

        // joined to one dimension row of the same tenant: every filtered row matches
        ColumnRefOperator dimTenant = new ColumnRefOperator(1, VarcharType.VARCHAR, "dim_tenant", true);
        ColumnStatistic dimStatistic = ColumnStatistic.builder().setNullsFraction(0).setAverageRowSize(8)
                .setDistinctValuesCount(1).build();
        Statistics crossJoin = Statistics.buildFrom(filtered).setOutputRowCount(6000)
                .addColumnStatistic(dimTenant, dimStatistic).build();
        Statistics joined = BinaryPredicateStatisticCalculator.estimateColumnEqualToColumn(
                tenant, filteredTenant, dimTenant, dimStatistic, crossJoin, false);
        Assertions.assertEquals(6000, joined.getOutputRowCount(), 0.001);
    }

    @Test
    public void testEqualToValueOutsideHistogramKeepsOnlyThatValue() {
        ColumnRefOperator tenant = new ColumnRefOperator(0, VarcharType.VARCHAR, "tenant", true);
        ColumnStatistic columnStatistic = skewedStringColumn();
        Statistics statistics = Statistics.builder().setOutputRowCount(7000)
                .addColumnStatistic(tenant, columnStatistic).build();
        ConstantOperator other = ConstantOperator.createVarchar("t042");
        Statistics filtered = BinaryPredicateStatisticCalculator.estimateColumnToConstantComparison(
                Optional.of(tenant), columnStatistic, new BinaryPredicateOperator(BinaryType.EQ, tenant, other),
                Optional.of(other), statistics);
        // the rows outside the MCV shared by the values outside it
        Assertions.assertEquals(10, filtered.getOutputRowCount(), 0.001);
        ColumnStatistic filteredTenant = filtered.getColumnStatistic(tenant);
        Assertions.assertEquals(1, filteredTenant.getDistinctValuesCount(), 0.001);
        // the input MCV ('whale') no longer describes the column: only the constant is left
        Assertions.assertEquals(Map.of("t042", 10L), filteredTenant.getHistogram().getMCV());

        // another value on top of it finds nothing (an OR estimates its branches' overlap this way)
        ConstantOperator third = ConstantOperator.createVarchar("t043");
        Statistics overlap = BinaryPredicateStatisticCalculator.estimateColumnToConstantComparison(
                Optional.of(tenant), filteredTenant, new BinaryPredicateOperator(BinaryType.EQ, tenant, third),
                Optional.of(third), filtered);
        Assertions.assertTrue(overlap.getOutputRowCount() <= 1, overlap.getOutputRowCount() + "");
        // the same value keeps every row
        Statistics again = BinaryPredicateStatisticCalculator.estimateColumnToConstantComparison(
                Optional.of(tenant), filteredTenant, new BinaryPredicateOperator(BinaryType.EQ, tenant, other),
                Optional.of(other), filtered);
        Assertions.assertEquals(10, again.getOutputRowCount(), 0.001);
    }

    @Test
    public void testInStringValuesOutsideMcvShareNonMcvRows() {
        ColumnRefOperator tenant = new ColumnRefOperator(0, VarcharType.VARCHAR, "tenant", true);
        ColumnStatistic columnStatistic = skewedStringColumn();
        Statistics statistics = Statistics.builder().setOutputRowCount(7000)
                .addColumnStatistic(tenant, columnStatistic).build();
        Statistics filtered = HistogramStatisticsUtils.estimateInPredicateWithHistogram(tenant, columnStatistic,
                List.of(ConstantOperator.createVarchar("t001"), ConstantOperator.createVarchar("t002")),
                false, statistics);
        // 10 rows each, as col = 't001' estimates; 'whale' rows are not spread over the other values
        Assertions.assertEquals(20, filtered.getOutputRowCount(), 0.001);

        filtered = HistogramStatisticsUtils.estimateInPredicateWithHistogram(tenant, columnStatistic,
                List.of(ConstantOperator.createVarchar("whale"), ConstantOperator.createVarchar("t001")),
                false, statistics);
        Assertions.assertEquals(6010, filtered.getOutputRowCount(), 0.001);
    }

    @Test
    public void testInStringValuesOutsideMcvHoldAtMostNonMcvRows() {
        // 'whale' 6000 rows in the MCV and one more value with 1000 rows behind the placeholder bucket
        List<Bucket> buckets = new ArrayList<>();
        buckets.add(new Bucket(Double.POSITIVE_INFINITY, Double.POSITIVE_INFINITY, 1000L, 0L));
        ColumnStatistic columnStatistic = ColumnStatistic.builder().setNullsFraction(0).setAverageRowSize(8)
                .setDistinctValuesCount(2).setHistogram(new Histogram(buckets, Map.of("whale", 6000L))).build();
        ColumnRefOperator tenant = new ColumnRefOperator(0, VarcharType.VARCHAR, "tenant", true);
        Statistics statistics = Statistics.builder().setOutputRowCount(7000)
                .addColumnStatistic(tenant, columnStatistic).build();
        // each value outside the MCV alone gets the 1000 rows outside it, together they still hold only those
        Statistics filtered = HistogramStatisticsUtils.estimateInPredicateWithHistogram(tenant, columnStatistic,
                List.of(ConstantOperator.createVarchar("t1"), ConstantOperator.createVarchar("t2"),
                        ConstantOperator.createVarchar("t3")), false, statistics);
        Assertions.assertEquals(1000, filtered.getOutputRowCount(), 0.001);
        filtered = HistogramStatisticsUtils.estimateInPredicateWithHistogram(tenant, columnStatistic,
                List.of(ConstantOperator.createVarchar("whale"), ConstantOperator.createVarchar("t1"),
                        ConstantOperator.createVarchar("t2")), false, statistics);
        Assertions.assertEquals(7000, filtered.getOutputRowCount(), 0.001);
    }
}
