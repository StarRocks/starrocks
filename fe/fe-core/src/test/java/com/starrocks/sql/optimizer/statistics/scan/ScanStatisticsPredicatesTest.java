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
import com.starrocks.catalog.PaimonTable;
import com.starrocks.catalog.StarRocksExternalTable;
import com.starrocks.connector.paimon.PaimonMetadata;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.FunctionPreimage;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.time.LocalDateTime;
import java.util.List;
import java.util.stream.Collectors;

public class ScanStatisticsPredicatesTest {
    // dt: DATE, ts9: TIMESTAMP(9), id: INT
    private final ColumnRefOperator dt = new ColumnRefOperator(1, DateType.DATE, "dt", true);
    private final ColumnRefOperator ts9 = new ColumnRefOperator(2, DateType.DATETIME, "ts9", true);
    private final ColumnRefOperator id = new ColumnRefOperator(3, IntegerType.INT, "id", true);
    private final ScalarOperator idEq = new BinaryPredicateOperator(BinaryType.EQ, id, ConstantOperator.createInt(1));

    @BeforeEach
    public void setUp() {
        new ConnectContext().setThreadLocalInfo();
    }

    @AfterEach
    public void tearDown() {
        ConnectContext.remove();
    }

    private static PaimonTable paimonTable() {
        org.apache.paimon.table.Table nativeTable = Mockito.mock(org.apache.paimon.table.Table.class);
        Mockito.when(nativeTable.rowType()).thenReturn(new RowType(List.of(new DataField(0, "dt", DataTypes.DATE()),
                new DataField(1, "ts9", DataTypes.TIMESTAMP(9)), new DataField(2, "id", DataTypes.INT()))));
        Mockito.when(nativeTable.partitionKeys()).thenReturn(List.of("dt"));
        return new PaimonTable("paimon_catalog", "db", "t1", List.of(new Column("dt", DateType.DATE),
                new Column("ts9", DateType.DATETIME), new Column("id", IntegerType.INT)), nativeTable);
    }

    private static ScalarOperator call(String function, ColumnRefOperator column) {
        return new CallOperator(function, function.equals("month") ? IntegerType.TINYINT
                : function.equals("year") ? IntegerType.SMALLINT : IntegerType.INT, List.of(column));
    }

    private static ScalarOperator eq(ScalarOperator left, int value) {
        return new BinaryPredicateOperator(BinaryType.EQ, left, ConstantOperator.createInt(value));
    }

    private static List<String> strings(ScalarOperator predicate) {
        return Utils.extractConjuncts(predicate).stream().map(ScalarOperator::toString).collect(Collectors.toList());
    }

    @Test
    public void testFunctionPredicateIsEstimatedByItsPreimage() {
        ScalarOperator yearEq = eq(call("year", dt), 2024);
        ScalarOperator predicate = Utils.compoundAnd(yearEq, idEq);
        // the function once, as its preimage: the source counts with it and the estimate takes it
        Assertions.assertEquals(List.of("1: dt >= 2024-01-01", "1: dt < 2025-01-01", "3: id = 1"),
                strings(ScanStatisticsPredicates.estimated(paimonTable(), predicate)));
    }

    @Test
    public void testInListIsEstimatedByTheOrOfItsRanges() {
        ScalarOperator truncIn = new InPredicateOperator(false,
                new CallOperator("date_trunc", DateType.DATE, List.of(ConstantOperator.createVarchar("month"), dt)),
                ConstantOperator.createDate(LocalDateTime.of(2024, 1, 1, 0, 0)),
                ConstantOperator.createDate(LocalDateTime.of(2024, 3, 1, 0, 0)));
        List<ScalarOperator> estimated =
                Utils.extractConjuncts(ScanStatisticsPredicates.estimated(paimonTable(), truncIn));
        Assertions.assertEquals(1, estimated.size(), estimated.toString());
        Assertions.assertTrue(FunctionPreimage.isDisjunction(estimated.get(0)), estimated.toString());
    }

    @Test
    public void testYearAndMonthAreEstimatedByTheirJointPreimage() {
        // month(dt) = 3 alone has no preimage; with year(dt) = 2024 the two derive the March range, which is exactly
        // the two of them: month(dt) = 3 is taken as that range
        ScalarOperator yearEq = eq(call("year", dt), 2024);
        ScalarOperator monthEq = eq(call("month", dt), 3);
        Assertions.assertEquals(List.of("1: dt >= 2024-01-01", "1: dt < 2025-01-01", "1: dt >= 2024-03-01",
                        "1: dt < 2024-04-01"),
                strings(ScanStatisticsPredicates.estimated(paimonTable(), Utils.compoundAnd(yearEq, monthEq))));
    }

    @Test
    public void testNotEvalEstimateConjunctIsNotReplaced() {
        // a conjunct not to be estimated is estimated specially: its preimage would be estimated as a new predicate,
        // so it is kept as it is
        ScalarOperator yearEq = eq(call("year", dt), 2024);
        yearEq.setNotEvalEstimate(true);
        ScalarOperator monthEq = eq(call("month", dt), 3);
        ScalarOperator predicate = Utils.compoundAnd(yearEq, monthEq, idEq);
        ScalarOperator estimated = ScanStatisticsPredicates.estimated(paimonTable(), predicate);
        Assertions.assertSame(yearEq, Utils.extractConjuncts(estimated).get(0));
        // nor does it derive, with month(dt) = 3, a range
        Assertions.assertEquals(List.of(yearEq.toString(), monthEq.toString(), "3: id = 1"), strings(estimated));
    }

    @Test
    public void testDerivedRangeIsLeftOut() {
        // a range derived from another predicate only to prune is not in the statistics predicate: the predicate it
        // comes from is estimated, so neither a source nor the optimizer applies it again
        ScalarOperator yearEq = eq(call("year", dt), 2024);
        yearEq.setFromPredicateRangeDerive(true);
        ScalarOperator monthEq = eq(call("month", dt), 3);
        Assertions.assertEquals(List.of(monthEq.toString(), "3: id = 1"),
                strings(ScanStatisticsPredicates.estimated(paimonTable(), Utils.compoundAnd(yearEq, monthEq, idEq))));
        // nothing left
        Assertions.assertNull(ScanStatisticsPredicates.estimated(paimonTable(), yearEq));

        // the same for a StarRocks external table, whose scan counts every partition and applies nothing
        StarRocksExternalTable external = new StarRocksExternalTable(1, "remote", "db1", "tbl1",
                List.of(new Column("id", IntegerType.INT, true)), 1, 2, List.of(), 0, () -> null);
        Assertions.assertEquals(List.of("3: id = 1"),
                strings(ScanStatisticsPredicates.estimated(external, Utils.compoundAnd(yearEq, idEq))));
    }

    @Test
    public void testNoPreimageWhereTheConnectorTakesNone() {
        // a TIMESTAMP(9) is read truncated to microseconds: Paimon takes no preimage on it
        ScalarOperator tsYear = eq(call("year", ts9), 2024);
        // a function the preimages do not know
        ScalarOperator idAbs = eq(call("abs", id), 1);
        ScalarOperator predicate = Utils.compoundAnd(tsYear, idAbs);
        Assertions.assertSame(predicate, ScanStatisticsPredicates.estimated(paimonTable(), predicate));

        // with function predicate pruning off, nothing is derived
        ScalarOperator yearEq = eq(call("year", dt), 2024);
        ConnectContext.get().getSessionVariable().setEnablePaimonFunctionPredicatePruning(false);
        Assertions.assertSame(yearEq, ScanStatisticsPredicates.estimated(paimonTable(), yearEq));
    }

    @Test
    public void testPaimonAcceptsThePreimagesOfTheEstimate() {
        // the split count accepts the preimages of the estimated predicate: what the estimate takes the function
        // predicates as
        PaimonTable table = paimonTable();
        ScalarOperator yearEq = eq(call("year", dt), 2024);
        ScalarOperator monthEq = eq(call("month", dt), 3);
        for (ScalarOperator predicate : List.of(yearEq, Utils.compoundAnd(yearEq, monthEq))) {
            List<ScalarOperator> estimated = Utils.extractConjuncts(ScanStatisticsPredicates.estimated(table, predicate));
            Assertions.assertEquals(estimated, PaimonMetadata.acceptedConjuncts(table.getNativeTable(), estimated));
        }
        // a data column is not accepted, nor is its function predicate
        ScalarOperator idAbs = eq(call("abs", id), 1);
        Assertions.assertEquals(List.of(), PaimonMetadata.acceptedConjuncts(table.getNativeTable(), List.of(idAbs)));
    }
}
