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
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.scan.ScanPredicateStatistics;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.StringType;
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
    private static final Statistics TABLE_METADATA =
            Statistics.builder().setStatsSource(Statistics.StatsSource.TABLE_METADATA).build();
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
        Assertions.assertEquals(idEq, calculator.removePartitionPredicate(predicate, scan, TABLE_METADATA));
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
        Assertions.assertEquals(castRange, calculator.removePartitionPredicate(predicate, scan, TABLE_METADATA));

        // not partition-pruned: the row count is the whole table's
        LogicalHiveScanOperator unpruned = hiveScan(predicate);
        unpruned.getScanOperatorPredicates().getPartitionConjuncts().addAll(List.of(dtRange, castRange));
        Assertions.assertEquals(predicate, calculator.removePartitionPredicate(predicate, unpruned, TABLE_METADATA));

        // ANALYZE statistics and the default row count (column stats off) are not per selected partition
        LogicalHiveScanOperator pruned = hiveScan(predicate);
        prune(pruned, List.of(dtRange, castRange), List.of());
        Assertions.assertEquals(predicate, calculator.removePartitionPredicate(predicate, pruned, ANALYZE));
        Assertions.assertEquals(predicate, calculator.removePartitionPredicate(predicate, pruned, NONE));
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
        Assertions.assertEquals(idEq, calculator.removePartitionPredicate(predicate, scan, TABLE_METADATA));

        // a partition kept for an indeterminate result (e.g. a NULL value) leaves it in the estimate
        LogicalHiveScanOperator partial = hiveScan(predicate);
        prune(partial, List.of(upperEq), List.of(upperEq));
        Assertions.assertEquals(predicate, calculator.removePartitionPredicate(predicate, partial, TABLE_METADATA));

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
        statistics.estimate(predicate, scan, TABLE_METADATA);
        Assertions.assertEquals(List.of(idEq), estimated);

        // an ordinary pruned conjunct still refines its column, estimated without the expression
        estimated.clear();
        predicate = Utils.compoundAnd(upperEq, dtRange, idEq);
        scan = hiveScan(predicate);
        prune(scan, List.of(upperEq, dtRange), List.of(upperEq));
        scan.getScanOperatorPredicates().getFullyAppliedPartitionConjuncts().add(upperEq);
        statistics.estimate(predicate, scan, TABLE_METADATA);
        Assertions.assertEquals(List.of(idEq, Utils.compoundAnd(dtRange, idEq)), estimated);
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
                calculator(false).removePartitionPredicate(predicate, paimonScan(predicate), TABLE_METADATA));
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
        Assertions.assertEquals(ltzRange, calculator(false).removePartitionPredicate(predicate, scan, TABLE_METADATA));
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
        // column statistics asked for but missing in the table: the row count is planned from the splits the scan
        // predicate pruned, so its partition conjuncts are not applied again
        ScalarOperator dtRange = ge(dt, ConstantOperator.createVarchar("2026-10-01"));
        ScalarOperator idEq = eq(id, ConstantOperator.createInt(1));
        ScalarOperator predicate = Utils.compoundAnd(dtRange, idEq);
        Assertions.assertEquals(idEq,
                calculator(true).removePartitionPredicate(predicate, paimonScan(predicate), TABLE_METADATA));
    }
}
