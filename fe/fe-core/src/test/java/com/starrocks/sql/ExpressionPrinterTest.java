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

package com.starrocks.sql;

import com.starrocks.catalog.FunctionSet;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.operator.Operator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalFilterOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalValuesOperator;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.type.IntegerType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Locale;

public class ExpressionPrinterTest {
    private static final ColumnRefOperator X = new ColumnRefOperator(1, IntegerType.BIGINT, "x", true);
    private static final ColumnRefOperator Y = new ColumnRefOperator(2, IntegerType.BIGINT, "y", true);

    private static ConstantOperator num(long value) {
        return ConstantOperator.createBigint(value);
    }

    private static CallOperator call(String fnName, ScalarOperator... args) {
        return new CallOperator(fnName, IntegerType.BIGINT, List.of(args));
    }

    private static String print(ScalarOperator operator) {
        return new ExpressionPrinter<Void>().print(operator);
    }

    // Plan SQL is parsed again, so a nested operand of a comparison or NOT has to keep its grouping:
    // a = 1 = b > 2 parses as ((a = 1) = b) > 2, and NOT a AND b as (NOT a) AND b.
    @Test
    public void testComparisonAndNotKeepGrouping() {
        Assertions.assertEquals("(1:x + 1) > 2",
                print(BinaryPredicateOperator.gt(call(FunctionSet.ADD, X, num(1)), num(2))));
        Assertions.assertEquals("(1:x = 5) = (2:y > 3)",
                print(BinaryPredicateOperator.eq(BinaryPredicateOperator.eq(X, num(5)),
                        BinaryPredicateOperator.gt(Y, num(3)))));
        Assertions.assertEquals("NOT (1:x = 1 AND 2:y = 2)",
                print(CompoundPredicateOperator.not(CompoundPredicateOperator.and(
                        BinaryPredicateOperator.eq(X, num(1)), BinaryPredicateOperator.eq(Y, num(2))))));
        Assertions.assertEquals("NOT (1:x > 1)",
                print(CompoundPredicateOperator.not(BinaryPredicateOperator.gt(X, num(1)))));
        Assertions.assertEquals("(1:x > 1) + 1",
                print(call(FunctionSet.ADD, BinaryPredicateOperator.gt(X, num(1)), num(1))));
    }

    // Operands that print as one unit, and the outermost operation, stay bare.
    @Test
    public void testSimpleOperandsStayBare() {
        Assertions.assertEquals("1:x > 1", print(BinaryPredicateOperator.gt(X, num(1))));
        Assertions.assertEquals("abs(1:x) > 1", print(BinaryPredicateOperator.gt(call("abs", X), num(1))));
        Assertions.assertEquals("1:x > 1 AND 2:y < 2", print(CompoundPredicateOperator.and(
                BinaryPredicateOperator.gt(X, num(1)), BinaryPredicateOperator.lt(Y, num(2)))));
        Assertions.assertEquals("NOT 1:x", print(CompoundPredicateOperator.not(X)));
    }

    // EXPLAIN LOGICAL prints a standalone filter through the same printer as every other line, so its predicate
    // keeps the grouping and the 1:x column format.
    @Test
    public void testExplainLogicalFilterPredicate() {
        ScalarOperator compare = BinaryPredicateOperator.eq(BinaryPredicateOperator.eq(X, num(5)),
                BinaryPredicateOperator.gt(Y, num(3)));
        ScalarOperator either = CompoundPredicateOperator.or(BinaryPredicateOperator.gt(X, num(1)),
                BinaryPredicateOperator.lt(Y, num(2)));
        ScalarOperator predicate = CompoundPredicateOperator.and(compare, either);
        OptExpression values = OptExpression.create(
                new PhysicalValuesOperator(List.of(X, Y), List.of(), Operator.DEFAULT_LIMIT, null, null));
        OptExpression filter = OptExpression.create(
                new PhysicalFilterOperator(predicate, Operator.DEFAULT_LIMIT, null), values);

        String plan = new Explain(false, false, "    ", "    ").print(filter, List.of(X, Y));
        Assertions.assertTrue(plan.contains("- PREDICATE [(1:x = 5) = (2:y > 3) AND (1:x > 1 OR 2:y < 2)]"), plan);
    }

    // Microseconds are zero-padded to six digits: .000001, not a space-padded ".     1".
    @Test
    public void testFractionalDatetime() {
        ConstantOperator micro = ConstantOperator.createDatetime(LocalDateTime.of(2024, 1, 1, 0, 0, 0, 1_000));
        ConstantOperator half = ConstantOperator.createDatetime(LocalDateTime.of(2024, 1, 1, 0, 0, 0, 500_000_000));
        ConstantOperator whole = ConstantOperator.createDatetime(LocalDateTime.of(2024, 1, 1, 0, 0, 0));

        Assertions.assertEquals("2024-01-01 00:00:00.000001", print(micro));
        Assertions.assertEquals("2024-01-01 00:00:00.500000", print(half));
        Assertions.assertEquals("2024-01-01 00:00:00", print(whole));
        Assertions.assertEquals("1:x > 2024-01-01 00:00:00.000001", print(BinaryPredicateOperator.gt(X, micro)));
        // Plan SQL quotes the same text, and it is parsed again.
        Assertions.assertEquals("'2024-01-01 00:00:00.000001'", new Expr2SQLPrinter<Void>().print(micro));
    }

    @Test
    public void testDateIsLocaleIndependent() {
        ConstantOperator date = ConstantOperator.createDate(LocalDateTime.of(2024, 1, 5, 0, 0, 0));
        ConstantOperator whole = ConstantOperator.createDatetime(LocalDateTime.of(2024, 1, 5, 3, 4, 5));
        ConstantOperator micro = ConstantOperator.createDatetime(LocalDateTime.of(2024, 1, 5, 3, 4, 5, 1_000));
        Locale previous = Locale.getDefault();
        try {
            Locale.setDefault(Locale.forLanguageTag("ar-SA-u-nu-arab"));
            Assertions.assertEquals("2024-01-05", print(date));
            Assertions.assertEquals("2024-01-05 03:04:05", print(whole));
            Assertions.assertEquals("2024-01-05 03:04:05.000001", print(micro));
        } finally {
            Locale.setDefault(previous);
        }
    }
}
