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

import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import static com.starrocks.type.VarcharType.VARCHAR;

public class ScanStatsReportKeyTest {
    private static final ColumnRefOperator C1 = new ColumnRefOperator(1, VARCHAR, "c1", true);

    @Test
    public void testStringConstantsWithQuotesDoNotCollide() {
        // c1 IN ('a', 'b') against c1 IN ('a'', ''b'): unescaped, both print c1 IN ('a', 'b').
        InPredicateOperator twoValues = new InPredicateOperator(false, C1,
                ConstantOperator.createVarchar("a"), ConstantOperator.createVarchar("b"));
        InPredicateOperator oneValue = new InPredicateOperator(false, C1,
                ConstantOperator.createVarchar("a', 'b"));
        Assertions.assertNotEquals(ScanStatsReportKey.print(twoValues), ScanStatsReportKey.print(oneValue));
    }

    @Test
    public void testNullStringDiffersFromTheStringNull() {
        BinaryPredicateOperator isNullLiteral = BinaryPredicateOperator.eq(C1, ConstantOperator.createNull(VARCHAR));
        BinaryPredicateOperator isNullString = BinaryPredicateOperator.eq(C1, ConstantOperator.createVarchar("null"));
        Assertions.assertNotEquals(ScanStatsReportKey.print(isNullLiteral), ScanStatsReportKey.print(isNullString));
    }

    @Test
    public void testSamePredicateStillMatches() {
        BinaryPredicateOperator first = BinaryPredicateOperator.eq(C1, ConstantOperator.createVarchar("x"));
        BinaryPredicateOperator second = BinaryPredicateOperator.eq(
                new ColumnRefOperator(7, VARCHAR, "c1", true), ConstantOperator.createVarchar("x"));
        Assertions.assertEquals(ScanStatsReportKey.print(first), ScanStatsReportKey.print(second));
    }
}
