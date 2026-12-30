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
import com.starrocks.catalog.Column;
import com.starrocks.catalog.HiveTable;
import com.starrocks.catalog.PaimonTable;
import com.starrocks.connector.hive.HiveStorageFormat;
import com.starrocks.connector.paimon.PaimonMetadata;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.Operator;
import com.starrocks.sql.optimizer.operator.ScanOperatorPredicates;
import com.starrocks.sql.optimizer.operator.logical.LogicalHiveScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalPaimonScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.scan.ScanAppliedConjuncts;
import com.starrocks.sql.optimizer.statistics.scan.ScanPredicateStatistics;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatisticsPredicates;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.StringType;
import com.starrocks.type.VarcharType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

// Hive / Hudi and Paimon scans whose metadata row count already reflects partition pruning do not apply the
// pruned partition conjuncts a second time in the selectivity.
public class RemoveHmsPaimonPartitionPredicateTest {
    private static final Statistics ANALYZE =
            Statistics.builder().setStatsSource(Statistics.StatsSource.ANALYZE).build();
    private static final Statistics NONE = Statistics.builder().build();

    private final ColumnRefOperator id = new ColumnRefOperator(1, IntegerType.INT, "id", true);
    private final ColumnRefOperator dt = new ColumnRefOperator(2, StringType.STRING, "dt", true);

    private static ScalarOperator ge(ScalarOperator left, ScalarOperator right) {
        return new BinaryPredicateOperator(BinaryType.GE, left, right);
    }

    private static ScalarOperator eq(ScalarOperator left, ScalarOperator right) {
        return new BinaryPredicateOperator(BinaryType.EQ, left, right);
    }

    private Map<ColumnRefOperator, Column> refToColumn(List<Column> columns) {
        Map<ColumnRefOperator, Column> refToColumn = Maps.newHashMap();
        refToColumn.put(id, columns.get(0));
        refToColumn.put(dt, columns.get(1));
        return refToColumn;
    }

    private Map<Column, ColumnRefOperator> columnToRef(Map<ColumnRefOperator, Column> refToColumn) {
        Map<Column, ColumnRefOperator> columnToRef = Maps.newHashMap();
        refToColumn.forEach((ref, column) -> columnToRef.put(column, ref));
        return columnToRef;
    }

    private LogicalHiveScanOperator hiveScan(ScalarOperator predicate) {
        List<Column> columns = List.of(new Column("id", IntegerType.INT, true), new Column("dt", StringType.STRING, true));
        HiveTable table = HiveTable.builder()
                .setId(1L)
                .setTableName("t1")
                .setCatalogName("hive_catalog")
                .setHiveDbName("db")
                .setHiveTableName("t1")
                .setPartitionColumnNames(Lists.newArrayList("dt"))
                .setDataColumnNames(Lists.newArrayList("id"))
                .setFullSchema(columns)
                .setTableLocation("hdfs://tmp/t1")
                .setProperties(new HashMap<>())
                .setStorageFormat(HiveStorageFormat.PARQUET)
                .setCreateTime(System.currentTimeMillis())
                .build();
        Map<ColumnRefOperator, Column> refToColumn = refToColumn(columns);
        return new LogicalHiveScanOperator(table, refToColumn, columnToRef(refToColumn), Operator.DEFAULT_LIMIT,
                predicate);
    }

    // The metadata statistics of a Hive scan as the HMS path reports them: counted on the kept partitions, with the
    // conjuncts the pruner kept them by (StatisticsCalculator#computeHMSTableScanNode).
    private static Statistics hiveCounted(LogicalHiveScanOperator scan, ScalarOperator predicate) {
        return Statistics.builder().setStatsSource(Statistics.StatsSource.TABLE_METADATA)
                .setAppliedConjuncts(ScanAppliedConjuncts.prunedPartitions(scan, predicate)).build();
    }

    // The statistics of the Paimon splits counted with the conjuncts the connector accepts, which it reports (the
    // predicates here have no function predicate: their estimated predicate is themselves).
    private static Statistics paimonCounted(org.apache.paimon.table.Table nativeTable, ScalarOperator predicate) {
        return Statistics.builder().setStatsSource(Statistics.StatsSource.TABLE_METADATA)
                .setAppliedConjuncts(PaimonMetadata.acceptedConjuncts(nativeTable, Utils.extractConjuncts(predicate)))
                .build();
    }

    private Statistics paimonCounted(ScalarOperator predicate) {
        return paimonCounted(((PaimonTable) paimonScan(predicate).getTable()).getNativeTable(), predicate);
    }

    // What OptExternalPartitionPruner leaves on the scan: the partition conjuncts and those it could not evaluate.
    private static void prune(LogicalHiveScanOperator scan, List<ScalarOperator> partitionConjuncts,
                              List<ScalarOperator> noEvalConjuncts) {
        ScanOperatorPredicates predicates = scan.getScanOperatorPredicates();
        predicates.getPartitionConjuncts().addAll(partitionConjuncts);
        predicates.getNoEvalPartitionConjuncts().addAll(noEvalConjuncts);
        predicates.setSelectedPartitionIds(List.of(1L));
    }

    @Test
    public void testHivePrunedPartitionConjunctsAreRemoved() {
        StatisticsCalculator calculator = new StatisticsCalculator();
        // a string partition column: its min/max are unknown, so the range would cost another 0.5
        ScalarOperator dtRange = ge(dt, ConstantOperator.createVarchar("2026-11-01"));
        ScalarOperator castRange = ge(new CastOperator(DateType.DATE, dt),
                ConstantOperator.createDate(LocalDateTime.of(2026, 11, 1, 0, 0)));
        ScalarOperator idEq = eq(id, ConstantOperator.createInt(1));
        ScalarOperator predicate = Utils.compoundAnd(dtRange, castRange, idEq);

        LogicalHiveScanOperator scan = hiveScan(predicate);
        prune(scan, List.of(dtRange, castRange), List.of());
        Assertions.assertEquals(idEq, calculator.removePartitionPredicate(predicate, scan, hiveCounted(scan, predicate)));
    }

    @Test
    public void testHiveNoEvalOrUnprunedConjunctsAreKept() {
        StatisticsCalculator calculator = new StatisticsCalculator();
        ScalarOperator dtRange = ge(dt, ConstantOperator.createVarchar("2026-11-01"));
        ScalarOperator castRange = ge(new CastOperator(DateType.DATE, dt),
                ConstantOperator.createDate(LocalDateTime.of(2026, 11, 1, 0, 0)));
        ScalarOperator predicate = Utils.compoundAnd(dtRange, castRange);

        // the pruner could not evaluate the cast conjunct, so the row count still holds the rows it filters out
        LogicalHiveScanOperator scan = hiveScan(predicate);
        prune(scan, List.of(dtRange, castRange), List.of(castRange));
        Assertions.assertEquals(castRange, calculator.removePartitionPredicate(predicate, scan, hiveCounted(scan, predicate)));

        // not partition-pruned: the row count is the whole table's
        LogicalHiveScanOperator unpruned = hiveScan(predicate);
        unpruned.getScanOperatorPredicates().getPartitionConjuncts().addAll(List.of(dtRange, castRange));
        Assertions.assertEquals(predicate,
                calculator.removePartitionPredicate(predicate, unpruned, hiveCounted(unpruned, predicate)));

        // ANALYZE statistics and the default row count (column stats off) are not per selected partition
        LogicalHiveScanOperator pruned = hiveScan(predicate);
        prune(pruned, List.of(dtRange, castRange), List.of());
        Assertions.assertEquals(predicate, calculator.removePartitionPredicate(predicate, pruned, ANALYZE));
        Assertions.assertEquals(predicate, calculator.removePartitionPredicate(predicate, pruned, NONE));
    }

    @Test
    public void testHiveExactOrIsApplied() {
        StatisticsCalculator calculator = new StatisticsCalculator();
        // an OR whose branches the pruner both evaluated exactly keeps exactly its partitions
        ScalarOperator or = Utils.compoundOr(eq(dt, ConstantOperator.createVarchar("2026-11-01")),
                eq(dt, ConstantOperator.createVarchar("2026-11-02")));
        ScalarOperator idEq = eq(id, ConstantOperator.createInt(1));
        ScalarOperator predicate = Utils.compoundAnd(or, idEq);
        LogicalHiveScanOperator scan = hiveScan(predicate);
        prune(scan, List.of(or), List.of());
        Assertions.assertEquals(List.of(or), ScanAppliedConjuncts.prunedPartitions(scan, predicate));
        Assertions.assertEquals(idEq, calculator.removePartitionPredicate(predicate, scan, hiveCounted(scan, predicate)));
    }

    @Test
    public void testHiveInexactPruningCountsEveryPartition() {
        StatisticsCalculator calculator = new StatisticsCalculator();
        ScalarOperator dtRange = ge(dt, ConstantOperator.createVarchar("2026-11-01"));
        ScalarOperator castRange = ge(new CastOperator(DateType.DATE, dt),
                ConstantOperator.createDate(LocalDateTime.of(2026, 11, 1, 0, 0)));
        ScalarOperator predicate = Utils.compoundAnd(dtRange, castRange);

        // the cast conjunct narrowed the kept partitions but kept some whose value does not convert: they are not the
        // partitions of the exactly applied range alone, so the statistics count every partition and accept none
        LogicalHiveScanOperator scan = hiveScan(predicate);
        prune(scan, List.of(dtRange, castRange), List.of(castRange));
        scan.getScanOperatorPredicates().getInexactPruningPartitionConjuncts().add(castRange);
        Assertions.assertNull(ScanAppliedConjuncts.prunedPartitions(scan, predicate));
        Assertions.assertEquals(predicate,
                calculator.removePartitionPredicate(predicate, scan, hiveCounted(scan, predicate)));

        // when it removed no partition the exact range keeps, the kept partitions are those of the range
        LogicalHiveScanOperator redundant = hiveScan(predicate);
        prune(redundant, List.of(dtRange, castRange), List.of(castRange));
        redundant.getScanOperatorPredicates().getInexactPruningPartitionConjuncts().add(castRange);
        redundant.getScanOperatorPredicates().setPartitionsKeptByExactConjuncts(true);
        Assertions.assertEquals(List.of(dtRange), ScanAppliedConjuncts.prunedPartitions(redundant, predicate));
        Assertions.assertEquals(castRange,
                calculator.removePartitionPredicate(predicate, redundant, hiveCounted(redundant, predicate)));

        // the same for an exactly applied partition conjunct that is not in the predicate (deduced by the pruner)
        ScalarOperator deduced = eq(dt, ConstantOperator.createVarchar("2026-11-02"));
        LogicalHiveScanOperator deducedScan = hiveScan(dtRange);
        prune(deducedScan, List.of(dtRange, deduced), List.of());
        Assertions.assertNull(ScanAppliedConjuncts.prunedPartitions(deducedScan, dtRange));
    }

    @Test
    public void testHiveDerivedRangeIsNotApplied() {
        // a range derived only to prune is not accepted; when it narrowed the kept partitions they are not the
        // partitions of what is accepted, so the statistics count every partition
        ScalarOperator derived = new InPredicateOperator(false, dt, ConstantOperator.createVarchar("2026-11-01"),
                ConstantOperator.createVarchar("2026-11-02"));
        derived.setFromPredicateRangeDerive(true);
        ScalarOperator idEq = eq(id, ConstantOperator.createInt(1));
        ScalarOperator predicate = Utils.compoundAnd(derived, idEq);
        LogicalHiveScanOperator scan = hiveScan(predicate);
        prune(scan, List.of(derived), List.of());
        Assertions.assertNull(ScanAppliedConjuncts.prunedPartitions(scan, predicate));
        // nor is it in the predicate the statistics estimate
        Assertions.assertEquals(idEq, ScanStatisticsPredicates.estimated(scan.getTable(), predicate));

        // derived from an exact OR, it removed no partition the OR keeps: the kept partitions are those of the OR
        ScalarOperator or = Utils.compoundOr(eq(dt, ConstantOperator.createVarchar("2026-11-01")),
                eq(dt, ConstantOperator.createVarchar("2026-11-02")));
        ScalarOperator withOr = Utils.compoundAnd(or, derived, idEq);
        LogicalHiveScanOperator orScan = hiveScan(withOr);
        prune(orScan, List.of(or, derived), List.of());
        Assertions.assertNull(ScanAppliedConjuncts.prunedPartitions(orScan, withOr));
        orScan.getScanOperatorPredicates().setPartitionsKeptByExactConjuncts(true);
        Assertions.assertEquals(List.of(or), ScanAppliedConjuncts.prunedPartitions(orScan, withOr));
    }

    @Test
    public void testHiveFullyAppliedPartitionExpressionIsRemoved() {
        StatisticsCalculator calculator = new StatisticsCalculator();
        // a function on the partition column: the value maps cannot evaluate it, the expression pruning folds it
        ScalarOperator upperEq = eq(new CallOperator("upper", StringType.STRING, Lists.newArrayList(dt)),
                ConstantOperator.createVarchar("2026-11-01"));
        ScalarOperator idEq = eq(id, ConstantOperator.createInt(1));
        ScalarOperator predicate = Utils.compoundAnd(upperEq, idEq);

        // folded to a definite result on every partition: the kept partitions hold exactly its rows, though the
        // backend still evaluates it
        LogicalHiveScanOperator scan = hiveScan(predicate);
        prune(scan, List.of(upperEq), List.of(upperEq));
        scan.getScanOperatorPredicates().getFullyAppliedPartitionConjuncts().add(upperEq);
        Assertions.assertEquals(idEq, calculator.removePartitionPredicate(predicate, scan, hiveCounted(scan, predicate)));

        // a partition kept for an indeterminate result (e.g. a NULL value) leaves it in the estimate
        LogicalHiveScanOperator partial = hiveScan(predicate);
        prune(partial, List.of(upperEq), List.of(upperEq));
        Assertions.assertEquals(predicate,
                calculator.removePartitionPredicate(predicate, partial, hiveCounted(partial, predicate)));

        // ANALYZE statistics are not per selected partition
        Assertions.assertEquals(predicate, calculator.removePartitionPredicate(predicate, scan, ANALYZE));
    }

    @Test
    public void testHiveFullyAppliedPartitionExpressionRefinesNoColumn() {
        ScalarOperator upperEq = eq(new CallOperator("upper", StringType.STRING, Lists.newArrayList(dt)),
                ConstantOperator.createVarchar("2026-11-01"));
        ScalarOperator dtRange = ge(dt, ConstantOperator.createVarchar("2026-11-01"));
        ScalarOperator idEq = eq(id, ConstantOperator.createInt(1));
        List<ScalarOperator> estimated = new ArrayList<>();
        ScanPredicateStatistics statistics = new ScanPredicateStatistics((conjuncts, stats) -> {
            estimated.addAll(conjuncts);
            return stats;
        }, null);

        // only the exactly applied expression is removed: the rest is estimated once, and the expression is not
        // estimated again to refine its column
        ScalarOperator predicate = Utils.compoundAnd(upperEq, idEq);
        LogicalHiveScanOperator scan = hiveScan(predicate);
        prune(scan, List.of(upperEq), List.of(upperEq));
        scan.getScanOperatorPredicates().getFullyAppliedPartitionConjuncts().add(upperEq);
        statistics.estimate(predicate, scan, hiveCounted(scan, predicate));
        Assertions.assertEquals(List.of(idEq), estimated);

        // an ordinary pruned conjunct still refines its column, estimated without the expression
        estimated.clear();
        predicate = Utils.compoundAnd(upperEq, dtRange, idEq);
        scan = hiveScan(predicate);
        prune(scan, List.of(upperEq, dtRange), List.of(upperEq));
        scan.getScanOperatorPredicates().getFullyAppliedPartitionConjuncts().add(upperEq);
        statistics.estimate(predicate, scan, hiveCounted(scan, predicate));
        Assertions.assertEquals(List.of(idEq, Utils.compoundAnd(dtRange, idEq)), estimated);
    }

    // Statistics counted with `applied`, over a table of 1000 rows where id has 950 rows spread over [0, 100] and 50 rows
    // of 95: 145 rows are in id >= 90.
    private Statistics countedWithHistogram(double rows, double nullsFraction, ScalarOperator... applied) {
        Histogram histogram = new Histogram(List.of(new Bucket(0, 100, 950L, 0L)), Map.of("95", 50L));
        return Statistics.builder().setOutputRowCount(rows)
                .setStatsSource(Statistics.StatsSource.TABLE_METADATA_WITH_ANALYZE)
                .setAppliedConjuncts(List.of(applied))
                .addColumnStatistic(id, ColumnStatistic.builder().setMinValue(0).setMaxValue(100)
                        .setNullsFraction(nullsFraction).setAverageRowSize(4).setDistinctValuesCount(100)
                        .setHistogram(histogram).build())
                .build();
    }

    @Test
    public void testKeptConjunctIsEstimatedWithinTheAppliedRange() {
        ScanPredicateStatistics statistics =
                new ScanPredicateStatistics(new StatisticsCalculator()::estimateStatistics, null);
        ScalarOperator range = ge(id, ConstantOperator.createInt(90));
        ScalarOperator notIn = new InPredicateOperator(true, id, ConstantOperator.createInt(95));
        ScalarOperator predicate = Utils.compoundAnd(range, notIn);
        LogicalHiveScanOperator scan = hiveScan(predicate);

        // 50 of the 145 rows in the range hold 95; over the whole table it is 50 of 1000
        Statistics estimated = statistics.estimate(predicate, scan, countedWithHistogram(145, 0, range));
        Assertions.assertEquals(95, estimated.getOutputRowCount(), 1);

        // the range dropped the NULLs of the column: they are not taken out of the counted rows again
        estimated = statistics.estimate(predicate, scan, countedWithHistogram(145, 0.5, range));
        Assertions.assertEquals(95, estimated.getOutputRowCount(), 1);

        // the clipped histogram counts the rows of the scan: the 50 rows of 95 are among its 145
        ScalarOperator in = new InPredicateOperator(false, id, ConstantOperator.createInt(95));
        ScalarOperator inPredicate = Utils.compoundAnd(range, in);
        estimated = statistics.estimate(inPredicate, hiveScan(inPredicate), countedWithHistogram(145, 0, range));
        Assertions.assertEquals(50, estimated.getOutputRowCount(), 1);

        // nothing applied: the whole predicate is estimated over the table
        estimated = statistics.estimate(predicate, scan, countedWithHistogram(1000, 0));
        Assertions.assertEquals(95, estimated.getOutputRowCount(), 1);
    }

    @Test
    public void testAppliedRangeKeepsTheRepeatsOfABucketUpper() {
        // id has 5000 rows spread over [0, 99] and 95000 rows of 100, which no most common value holds
        Histogram histogram = new Histogram(List.of(new Bucket(0, 100, 100000L, 95000L)), Map.of());
        // 500 rows of [90, 99] and the 95000 of 100; without 99 and 100, 450 are left
        assertKeptNotIn(histogram, BinaryType.GE, 90, 95500, 450, 99, 100);
        // the 95000 rows of 100 are in the range when its end is closed, and not when it is open
        assertKeptNotIn(histogram, BinaryType.LE, 100, 100000, 4950, 99, 100);
        assertKeptNotIn(histogram, BinaryType.LT, 100, 5000, 4950, 99, 100);

        // 1000 rows of 50: they are the upper value of the first bucket
        histogram = new Histogram(List.of(new Bucket(0, 50, 1500L, 1000L), new Bucket(51, 100, 2000L, 10L)), Map.of());
        assertKeptNotIn(histogram, BinaryType.GE, 50, 1500, 500, 50, 0);
        assertKeptNotIn(histogram, BinaryType.GT, 50, 500, 490, 100, 50);

        // 100 rows of each of 97, 98, 99 and 100: an open end of an integer range is the integer next to it
        histogram = new Histogram(List.of(new Bucket(97, 100, 400L, 100L)), Map.of());
        assertKeptNotIn(histogram, BinaryType.LT, 100, 300, 100, 98, 99);
    }

    // The rows of `id op constant AND id NOT IN (notIn)` when `counted` rows were counted with the range.
    private void assertKeptNotIn(Histogram histogram, BinaryType op, int constant, double counted, double expected,
                                 int... notIn) {
        ScalarOperator range = new BinaryPredicateOperator(op, id, ConstantOperator.createInt(constant));
        ScalarOperator predicate = Utils.compoundAnd(range, new InPredicateOperator(true, id,
                ConstantOperator.createInt(notIn[0]), ConstantOperator.createInt(notIn[1])));
        Statistics scanStatistics = Statistics.builder().setOutputRowCount(counted)
                .setStatsSource(Statistics.StatsSource.TABLE_METADATA_WITH_ANALYZE)
                .setAppliedConjuncts(List.of(range))
                .addColumnStatistic(id, ColumnStatistic.builder().setMinValue(0).setMaxValue(100).setNullsFraction(0)
                        .setAverageRowSize(4).setDistinctValuesCount(101).setHistogram(histogram).build())
                .build();
        Statistics estimated = new ScanPredicateStatistics(new StatisticsCalculator()::estimateStatistics, null)
                .estimate(predicate, hiveScan(predicate), scanStatistics);
        Assertions.assertEquals(expected, estimated.getOutputRowCount(), expected * 0.05, predicate.toString());
    }

    private LogicalPaimonScanOperator paimonScan(ScalarOperator predicate) {
        org.apache.paimon.table.Table nativeTable = Mockito.mock(org.apache.paimon.table.Table.class);
        Mockito.when(nativeTable.rowType()).thenReturn(new RowType(List.of(
                new DataField(0, "id", DataTypes.INT()), new DataField(1, "dt", DataTypes.STRING()))));
        Mockito.when(nativeTable.partitionKeys()).thenReturn(List.of("dt"));
        List<Column> columns = List.of(new Column("id", IntegerType.INT, true), new Column("dt", StringType.STRING, true));
        PaimonTable table = new PaimonTable("paimon_catalog", "db", "t1", columns, nativeTable);
        Map<ColumnRefOperator, Column> refToColumn = refToColumn(columns);
        return new LogicalPaimonScanOperator(table, refToColumn, columnToRef(refToColumn), Operator.DEFAULT_LIMIT,
                predicate);
    }

    private static StatisticsCalculator calculator(boolean paimonColumnStatistics) {
        SessionVariable sessionVariable = new SessionVariable();
        sessionVariable.setEnablePaimonColumnStatistics(paimonColumnStatistics);
        OptimizerContext context = Mockito.mock(OptimizerContext.class);
        Mockito.when(context.getSessionVariable()).thenReturn(sessionVariable);
        return new StatisticsCalculator(null, null, context);
    }

    @Test
    public void testPaimonConvertedPartitionConjunctsAreRemoved() {
        ScalarOperator dtEq = eq(dt, ConstantOperator.createVarchar("2026-11-01"));
        ScalarOperator dtRange = ge(dt, ConstantOperator.createVarchar("2026-10-01"));
        ScalarOperator idEq = eq(id, ConstantOperator.createInt(1));
        // a cast column is not converted into the Paimon filter, so it does not prune
        ScalarOperator castRange = ge(new CastOperator(DateType.DATE, dt),
                ConstantOperator.createDate(LocalDateTime.of(2026, 11, 1, 0, 0)));
        ScalarOperator predicate = Utils.compoundAnd(dtEq, dtRange, idEq, castRange);

        Assertions.assertEquals(Utils.compoundAnd(idEq, castRange),
                calculator(false).removePartitionPredicate(predicate, paimonScan(predicate), paimonCounted(predicate)));
    }

    @Test
    public void testPaimonLocalZonedTimestampPartitionConjunctIsKept() {
        // Paimon prunes a TIMESTAMP WITH LOCAL TIME ZONE column with the session wall clock taken as the instant,
        // which is not the BE filter (zone offset, DST overlap or gap), while a TIMESTAMP column is wall clock on both
        ColumnRefOperator ltz = new ColumnRefOperator(3, DateType.DATETIME, "ltz", true);
        ColumnRefOperator ts = new ColumnRefOperator(4, DateType.DATETIME, "ts", true);
        org.apache.paimon.table.Table nativeTable = Mockito.mock(org.apache.paimon.table.Table.class);
        Mockito.when(nativeTable.rowType()).thenReturn(new RowType(List.of(
                new DataField(0, "ltz", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6)),
                new DataField(1, "ts", DataTypes.TIMESTAMP(6)))));
        Mockito.when(nativeTable.partitionKeys()).thenReturn(List.of("ltz", "ts"));
        List<Column> columns = List.of(new Column("ltz", DateType.DATETIME, true),
                new Column("ts", DateType.DATETIME, true));
        PaimonTable table = new PaimonTable("paimon_catalog", "db", "t2", columns, nativeTable);
        Map<ColumnRefOperator, Column> refToColumn = Maps.newHashMap();
        refToColumn.put(ltz, columns.get(0));
        refToColumn.put(ts, columns.get(1));

        // 2026-11-01 01:30 falls in a fall-back overlap in several zones
        ConstantOperator time = ConstantOperator.createDatetime(LocalDateTime.of(2026, 11, 1, 1, 30));
        ScalarOperator ltzRange = ge(ltz, time);
        ScalarOperator tsRange = ge(ts, time);
        ScalarOperator predicate = Utils.compoundAnd(ltzRange, tsRange);
        LogicalPaimonScanOperator scan = new LogicalPaimonScanOperator(table, refToColumn, columnToRef(refToColumn),
                Operator.DEFAULT_LIMIT, predicate);
        Assertions.assertEquals(ltzRange,
                calculator(false).removePartitionPredicate(predicate, scan, paimonCounted(nativeTable, predicate)));
    }

    @Test
    public void testPaimonWholeTableStatisticsKeepPredicate() {
        ScalarOperator dtRange = ge(dt, ConstantOperator.createVarchar("2026-10-01"));
        // with column statistics the row count is the whole table's merged record count
        Statistics wholeTable = Statistics.builder().setStatsSource(Statistics.StatsSource.TABLE_METADATA)
                .setAppliedConjuncts(List.of()).build();
        Assertions.assertEquals(dtRange,
                calculator(true).removePartitionPredicate(dtRange, paimonScan(dtRange), wholeTable));
        Assertions.assertEquals(dtRange,
                calculator(false).removePartitionPredicate(dtRange, paimonScan(dtRange), wholeTable));
        Assertions.assertEquals(dtRange,
                calculator(false).removePartitionPredicate(dtRange, paimonScan(dtRange), ANALYZE));
        Assertions.assertEquals(dtRange,
                calculator(false).removePartitionPredicate(dtRange, paimonScan(dtRange), NONE));
    }

    @Test
    public void testPaimonColumnStatisticsMissingRemovesPrunedConjuncts() {
        // column statistics asked for but missing in the table: the row count is counted from the splits the accepted
        // partition conjuncts keep, so they are not applied again
        ScalarOperator dtRange = ge(dt, ConstantOperator.createVarchar("2026-10-01"));
        ScalarOperator idEq = eq(id, ConstantOperator.createInt(1));
        ScalarOperator predicate = Utils.compoundAnd(dtRange, idEq);
        Assertions.assertEquals(idEq,
                calculator(true).removePartitionPredicate(predicate, paimonScan(predicate), paimonCounted(predicate)));
    }

    @Test
    public void testPaimonWholeOrIsRemovedPartialIsKept() {
        ScalarOperator either = CompoundPredicateOperator.or(eq(dt, ConstantOperator.createVarchar("2026-10-01")),
                eq(dt, ConstantOperator.createVarchar("2026-10-02")));
        // the converter keeps only dt = '2026-10-01' of the AND: the splits of that partition stay, beyond its rows
        ScalarOperator partial = CompoundPredicateOperator.or(
                CompoundPredicateOperator.and(eq(dt, ConstantOperator.createVarchar("2026-10-01")),
                        eq(new CallOperator("concat", VarcharType.VARCHAR, List.of(dt, dt)),
                                ConstantOperator.createVarchar("x"))),
                eq(dt, ConstantOperator.createVarchar("2026-10-02")));
        // on a data column: the splits are only skipped by their file statistics
        ScalarOperator idOr = CompoundPredicateOperator.or(eq(id, ConstantOperator.createInt(1)),
                eq(id, ConstantOperator.createInt(2)));
        ScalarOperator predicate = Utils.compoundAnd(either, partial, idOr);
        Assertions.assertEquals(List.of(either), PaimonMetadata.acceptedConjuncts(
                ((PaimonTable) paimonScan(predicate).getTable()).getNativeTable(), Utils.extractConjuncts(predicate)));
        Assertions.assertEquals(Utils.compoundAnd(partial, idOr),
                calculator(false).removePartitionPredicate(predicate, paimonScan(predicate), paimonCounted(predicate)));
    }
}
