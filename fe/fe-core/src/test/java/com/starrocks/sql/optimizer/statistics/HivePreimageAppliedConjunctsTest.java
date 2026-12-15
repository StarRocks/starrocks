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
import com.starrocks.catalog.Column;
import com.starrocks.catalog.HiveTable;
import com.starrocks.connector.hive.HiveStorageFormat;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.Operator;
import com.starrocks.sql.optimizer.operator.ScanOperatorPredicates;
import com.starrocks.sql.optimizer.operator.logical.LogicalHiveScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.ExternalScanPredicates;
import com.starrocks.sql.optimizer.rewrite.FunctionPreimage;
import com.starrocks.sql.optimizer.statistics.scan.ScanAppliedConjuncts;
import com.starrocks.sql.optimizer.statistics.scan.ScanPredicateStatistics;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

// A function conjunct on a Hive partition column whose preimage the pruner applied exactly (e.g.
// date_trunc('month', dt) IN (...), pruned by the OR of its month ranges on dt) is already in the row count of the
// kept partitions: its selectivity is not applied a second time.
public class HivePreimageAppliedConjunctsTest {
    private static final Statistics ANALYZE =
            Statistics.builder().setStatsSource(Statistics.StatsSource.ANALYZE).build();

    // id: INT data column, ts: DATETIME data column, dt: DATE partition column
    private final ColumnRefOperator id = new ColumnRefOperator(1, IntegerType.INT, "id", true);
    private final ColumnRefOperator ts = new ColumnRefOperator(2, DateType.DATETIME, "ts", true);
    private final ColumnRefOperator dt = new ColumnRefOperator(3, DateType.DATE, "dt", true);
    private final ScalarOperator idEq = new BinaryPredicateOperator(BinaryType.EQ, id, ConstantOperator.createInt(1));

    @BeforeEach
    public void setUp() {
        new ConnectContext().setThreadLocalInfo();
    }

    @AfterEach
    public void tearDown() {
        ConnectContext.remove();
    }

    private static ConstantOperator date(int year, int month, int day) {
        return ConstantOperator.createDate(LocalDateTime.of(year, month, day, 0, 0));
    }

    // date_trunc('month', dt) IN ('1992-01-01', '1993-03-01')
    private ScalarOperator truncIn() {
        return new InPredicateOperator(false,
                new CallOperator("date_trunc", DateType.DATE, List.of(ConstantOperator.createVarchar("month"), dt)),
                date(1992, 1, 1), date(1993, 3, 1));
    }

    // year(column) = 1992
    private static ScalarOperator yearEq(ColumnRefOperator column) {
        return new BinaryPredicateOperator(BinaryType.EQ,
                new CallOperator("year", IntegerType.SMALLINT, List.of(column)), ConstantOperator.createInt(1992));
    }

    private LogicalHiveScanOperator hiveScan(ScalarOperator predicate) {
        Column idColumn = new Column("id", IntegerType.INT, true);
        Column tsColumn = new Column("ts", DateType.DATETIME, true);
        Column dtColumn = new Column("dt", DateType.DATE, true);
        HiveTable table = HiveTable.builder()
                .setId(1L)
                .setTableName("t1")
                .setCatalogName("hive_catalog")
                .setHiveDbName("db")
                .setHiveTableName("t1")
                .setPartitionColumnNames(Lists.newArrayList("dt"))
                .setDataColumnNames(Lists.newArrayList("id", "ts"))
                .setFullSchema(List.of(idColumn, tsColumn, dtColumn))
                .setTableLocation("hdfs://tmp/t1")
                .setProperties(new HashMap<>())
                .setStorageFormat(HiveStorageFormat.PARQUET)
                .setCreateTime(System.currentTimeMillis())
                .build();
        Map<ColumnRefOperator, Column> refToColumn = Map.of(id, idColumn, ts, tsColumn, dt, dtColumn);
        Map<Column, ColumnRefOperator> columnToRef = new HashMap<>();
        refToColumn.forEach((ref, column) -> columnToRef.put(column, ref));
        return new LogicalHiveScanOperator(table, refToColumn, columnToRef, Operator.DEFAULT_LIMIT, predicate);
    }

    // What OptExternalPartitionPruner leaves on the scan: the conjuncts on the partition column with the preimages
    // classified next to them; the function conjuncts are not fold-safe, so only their preimages prune.
    private static void prune(LogicalHiveScanOperator scan, List<ScalarOperator> partitionConjuncts,
                              List<ScalarOperator> noEvalConjuncts) {
        ScanOperatorPredicates predicates = scan.getScanOperatorPredicates();
        predicates.getPartitionConjuncts().addAll(partitionConjuncts);
        predicates.getNoEvalPartitionConjuncts().addAll(noEvalConjuncts);
        predicates.setSelectedPartitionIds(List.of(1L));
    }

    // The metadata statistics of the scan as the HMS path reports them: counted on the kept partitions, with the
    // conjuncts the pruner kept them by (StatisticsCalculator#computeHMSTableScanNode).
    private static Statistics counted(LogicalHiveScanOperator scan, ScalarOperator predicate) {
        return Statistics.builder().setStatsSource(Statistics.StatsSource.TABLE_METADATA)
                .setAppliedConjuncts(ScanAppliedConjuncts.prunedPartitions(scan, predicate)).build();
    }

    private static List<ScalarOperator> concat(ScalarOperator first, List<ScalarOperator> rest) {
        List<ScalarOperator> result = new ArrayList<>();
        result.add(first);
        result.addAll(rest);
        return result;
    }

    @Test
    public void testInListPrunedByItsRangesIsApplied() {
        StatisticsCalculator calculator = new StatisticsCalculator();
        ScalarOperator truncIn = truncIn();
        ScalarOperator predicate = Utils.compoundAnd(truncIn, idEq);
        LogicalHiveScanOperator scan = hiveScan(predicate);

        // the IN list's preimage is one OR of the month ranges on dt
        List<ScalarOperator> pieces = ScanAppliedConjuncts.preimagePieces(scan, truncIn);
        Assertions.assertEquals(1, pieces.size(), pieces.toString());
        Assertions.assertTrue(FunctionPreimage.isDisjunction(pieces.get(0)), pieces.toString());

        prune(scan, concat(truncIn, pieces), List.of(truncIn));
        Assertions.assertEquals(idEq, calculator.removePartitionPredicate(predicate, scan, counted(scan, predicate)));

        // ANALYZE statistics are not counted on the kept partitions
        Assertions.assertEquals(predicate, calculator.removePartitionPredicate(predicate, scan, ANALYZE));
    }

    @Test
    public void testSingleRangeIsApplied() {
        StatisticsCalculator calculator = new StatisticsCalculator();
        ScalarOperator yearEq = yearEq(dt);
        ScalarOperator predicate = Utils.compoundAnd(yearEq, idEq);
        LogicalHiveScanOperator scan = hiveScan(predicate);

        List<ScalarOperator> pieces = ScanAppliedConjuncts.preimagePieces(scan, yearEq);
        Assertions.assertEquals(List.of("3: dt >= 1992-01-01", "3: dt < 1993-01-01"),
                pieces.stream().map(ScalarOperator::toString).collect(Collectors.toList()));
        prune(scan, concat(yearEq, pieces), List.of(yearEq));
        Assertions.assertEquals(idEq, calculator.removePartitionPredicate(predicate, scan, counted(scan, predicate)));
    }

    @Test
    public void testPreimageNotEvaluatedKeepsTheConjunct() {
        StatisticsCalculator calculator = new StatisticsCalculator();
        ScalarOperator truncIn = truncIn();
        ScalarOperator predicate = Utils.compoundAnd(truncIn, idEq);

        // the pruner could not evaluate the preimage: the row count still holds the rows it filters out
        LogicalHiveScanOperator scan = hiveScan(predicate);
        List<ScalarOperator> pieces = ScanAppliedConjuncts.preimagePieces(scan, truncIn);
        prune(scan, concat(truncIn, pieces), concat(truncIn, pieces));
        Assertions.assertEquals(predicate, calculator.removePartitionPredicate(predicate, scan, counted(scan, predicate)));

        // the pruner evaluated one piece of the preimage but not the other: the piece narrowed the kept partitions
        // though the function conjunct is not accepted, so the statistics count every partition
        ScalarOperator yearEq = yearEq(dt);
        ScalarOperator yearPredicate = Utils.compoundAnd(yearEq, idEq);
        LogicalHiveScanOperator half = hiveScan(yearPredicate);
        List<ScalarOperator> yearPieces = ScanAppliedConjuncts.preimagePieces(half, yearEq);
        prune(half, concat(yearEq, yearPieces), List.of(yearEq, yearPieces.get(1)));
        Assertions.assertNull(ScanAppliedConjuncts.prunedPartitions(half, yearPredicate));
        Assertions.assertEquals(yearPredicate,
                calculator.removePartitionPredicate(yearPredicate, half, counted(half, yearPredicate)));

        // the preimage was not classified (pruning by function predicates off when the scan was pruned)
        LogicalHiveScanOperator unclassified = hiveScan(predicate);
        prune(unclassified, List.of(truncIn), List.of(truncIn));
        Assertions.assertEquals(predicate,
                calculator.removePartitionPredicate(predicate, unclassified, counted(unclassified, predicate)));
    }

    @Test
    public void testSwitchOffDerivesNothing() {
        StatisticsCalculator calculator = new StatisticsCalculator();
        ScalarOperator yearEq = yearEq(dt);
        ScalarOperator predicate = Utils.compoundAnd(yearEq, idEq);
        LogicalHiveScanOperator scan = hiveScan(predicate);
        List<ScalarOperator> pieces = ScanAppliedConjuncts.preimagePieces(scan, yearEq);
        prune(scan, concat(yearEq, pieces), List.of(yearEq));

        ConnectContext.get().getSessionVariable().setEnableHiveFunctionPredicatePruning(false);
        Assertions.assertTrue(ScanAppliedConjuncts.preimagePieces(scan, yearEq).isEmpty());
        Assertions.assertEquals(predicate, calculator.removePartitionPredicate(predicate, scan, counted(scan, predicate)));
    }

    @Test
    public void testDataColumnOrNoPreimageKeepsTheConjunct() {
        StatisticsCalculator calculator = new StatisticsCalculator();
        // a function of a data column: its range prunes row groups, not partitions
        ScalarOperator tsYear = yearEq(ts);
        // month(dt) = 3 alone has no preimage
        ScalarOperator monthEq = new BinaryPredicateOperator(BinaryType.EQ,
                new CallOperator("month", IntegerType.TINYINT, List.of(dt)), ConstantOperator.createInt(3));
        ScalarOperator predicate = Utils.compoundAnd(tsYear, monthEq);
        LogicalHiveScanOperator scan = hiveScan(predicate);
        Assertions.assertTrue(ScanAppliedConjuncts.preimagePieces(scan, tsYear).isEmpty());
        Assertions.assertTrue(ScanAppliedConjuncts.preimagePieces(scan, monthEq).isEmpty());
        prune(scan, List.of(monthEq), List.of(monthEq));
        Assertions.assertEquals(predicate, calculator.removePartitionPredicate(predicate, scan, counted(scan, predicate)));
    }

    @Test
    public void testJointPreimageAcceptsItsConjunctsAsAGroup() {
        StatisticsCalculator calculator = new StatisticsCalculator();
        // year(dt) = 1992 and month(dt) = 3 prune by the March range together; month(dt) = 3 has no preimage alone
        ScalarOperator yearEq = yearEq(dt);
        ScalarOperator monthEq = new BinaryPredicateOperator(BinaryType.EQ,
                new CallOperator("month", IntegerType.TINYINT, List.of(dt)), ConstantOperator.createInt(3));
        ScalarOperator predicate = Utils.compoundAnd(yearEq, monthEq, idEq);
        LogicalHiveScanOperator scan = hiveScan(predicate);
        // what OptExternalPartitionPruner#conjunctsToClassify adds: the preimages of all the conjuncts together, the
        // year range and the March range
        List<ScalarOperator> pieces = ExternalScanPredicates.forPartitionPruning(ExternalScanPredicates.Connector.HIVE,
                List.of(yearEq, monthEq, idEq), ExternalScanPredicates.scanTemporalColumns(
                        scan.getColRefToColumnMetaMap()), Set.of(dt));
        Assertions.assertEquals(List.of("3: dt >= 1992-01-01", "3: dt < 1993-01-01", "3: dt >= 1992-03-01",
                "3: dt < 1992-04-01"), pieces.stream().map(ScalarOperator::toString).collect(Collectors.toList()));
        List<ScalarOperator> partitionConjuncts = new ArrayList<>(List.of(yearEq, monthEq));
        partitionConjuncts.addAll(pieces);
        prune(scan, partitionConjuncts, List.of(yearEq, monthEq));
        // the kept partitions are the March ones: both conjuncts are accepted, neither alone
        Assertions.assertEquals(List.of(yearEq, monthEq), ScanAppliedConjuncts.prunedPartitions(scan, predicate));
        Assertions.assertEquals(idEq, calculator.removePartitionPredicate(predicate, scan, counted(scan, predicate)));

        // the pruner could not evaluate the March range's upper bound (e.g. on a NULL partition value) while its lower
        // bound narrowed the kept partitions: the group is not accepted, and year(dt) = 1992 alone does not hold the
        // kept partitions, so the statistics count every partition
        LogicalHiveScanOperator half = hiveScan(predicate);
        prune(half, partitionConjuncts, List.of(yearEq, monthEq, pieces.get(3)));
        Assertions.assertNull(ScanAppliedConjuncts.prunedPartitions(half, predicate));
        Assertions.assertEquals(predicate, calculator.removePartitionPredicate(predicate, half, counted(half, predicate)));

        // without the year, month(dt) = 3 is not pruned by a range and is not accepted
        ScalarOperator monthPredicate = Utils.compoundAnd(monthEq, idEq);
        LogicalHiveScanOperator monthOnly = hiveScan(monthPredicate);
        prune(monthOnly, List.of(monthEq), List.of(monthEq));
        Assertions.assertEquals(List.of(), ScanAppliedConjuncts.prunedPartitions(monthOnly, monthPredicate));
    }

    @Test
    public void testJointPreimageRefinesItsColumnAsAGroup() {
        List<ScalarOperator> estimated = new ArrayList<>();
        ScanPredicateStatistics statistics = new ScanPredicateStatistics((conjuncts, stats) -> {
            estimated.addAll(conjuncts);
            return stats;
        }, null);
        // year(dt) = 1992 and quarter(dt) = 1, accepted as a group: dt is refined by the first quarter's range alone,
        // neither by the year range nor by quarter(dt) = 1, whose default selectivity would cap the NDV of dt again
        ScalarOperator yearEq = yearEq(dt);
        ScalarOperator quarterEq = new BinaryPredicateOperator(BinaryType.EQ,
                new CallOperator("quarter", IntegerType.INT, List.of(dt)), ConstantOperator.createInt(1));
        ScalarOperator predicate = Utils.compoundAnd(yearEq, quarterEq, idEq);
        LogicalHiveScanOperator scan = hiveScan(predicate);
        List<ScalarOperator> pieces = ExternalScanPredicates.forPartitionPruning(ExternalScanPredicates.Connector.HIVE,
                List.of(yearEq, quarterEq, idEq), ExternalScanPredicates.scanTemporalColumns(
                        scan.getColRefToColumnMetaMap()), Set.of(dt));
        List<ScalarOperator> partitionConjuncts = new ArrayList<>(List.of(yearEq, quarterEq));
        partitionConjuncts.addAll(pieces);
        prune(scan, partitionConjuncts, List.of(yearEq, quarterEq));
        Assertions.assertEquals(List.of(yearEq, quarterEq), ScanAppliedConjuncts.prunedPartitions(scan, predicate));

        statistics.estimate(predicate, scan, counted(scan, predicate));
        Assertions.assertEquals(2, estimated.size(), estimated.toString());
        Assertions.assertEquals(idEq, estimated.get(0));
        Assertions.assertEquals(List.of("3: dt >= 1992-01-01", "3: dt < 1992-04-01", "1: id = 1"),
                Utils.extractConjuncts(estimated.get(1)).stream().map(ScalarOperator::toString)
                        .collect(Collectors.toList()));
    }

    @Test
    public void testPreimageRefinesItsColumn() {
        List<ScalarOperator> estimated = new ArrayList<>();
        ScanPredicateStatistics statistics = new ScanPredicateStatistics((conjuncts, stats) -> {
            estimated.addAll(conjuncts);
            return stats;
        }, null);
        ScalarOperator yearEq = yearEq(dt);
        ScalarOperator predicate = Utils.compoundAnd(yearEq, idEq);
        LogicalHiveScanOperator scan = hiveScan(predicate);
        List<ScalarOperator> pieces = ScanAppliedConjuncts.preimagePieces(scan, yearEq);
        prune(scan, concat(yearEq, pieces), List.of(yearEq));

        // the rest is estimated once; dt is refined by the preimage's range, not by the function's default selectivity
        statistics.estimate(predicate, scan, counted(scan, predicate));
        Assertions.assertEquals(List.of(idEq, Utils.compoundAnd(pieces.get(0), pieces.get(1), idEq)), estimated);

        // an IN list's OR of ranges does not refine dt: only the rest is estimated
        estimated.clear();
        ScalarOperator truncIn = truncIn();
        predicate = Utils.compoundAnd(truncIn, idEq);
        scan = hiveScan(predicate);
        prune(scan, concat(truncIn, ScanAppliedConjuncts.preimagePieces(scan, truncIn)), List.of(truncIn));
        statistics.estimate(predicate, scan, counted(scan, predicate));
        Assertions.assertEquals(List.of(idEq), estimated);
    }
}
