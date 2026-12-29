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

package com.starrocks.sql.plan;

import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.expression.DateLiteral;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.common.TypeManager;
import com.starrocks.type.IntegerType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import static org.hamcrest.CoreMatchers.containsString;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * A DATETIME literal that cannot be converted as a literal to the target type used to fail with an exception
 * without a message, which the client saw as a bare "Getting analyzing error".
 */
public class SkewValueDatetimeCastTest extends PlanTestBase {

    @Test
    public void testDatetimeSkewValueOnIntColumn() {
        for (String value : new String[] {"DATETIME '2024-01-15 10:20:30'", "DATETIME '2024-01-15T10:20:30.123456'"}) {
            String sql = "select count(*) from test_all_type a join [skew|a.t1c(" + value + ")] test_all_type b " +
                    "on a.t1c = b.t1c";
            Throwable exception = assertThrows(StarRocksPlannerException.class, () -> getFragmentPlan(sql));
            assertThat(exception.getMessage(), containsString("Cannot cast '2024-01-15 10:20:30"));
            assertThat(exception.getMessage(), containsString("from DATETIME to INT"));
        }
    }

    @Test
    public void testIntSkewValueOnIntColumnStillWorks() throws Exception {
        String sql = "select count(*) from test_all_type a join [skew|a.t1c(1, 2)] test_all_type b " +
                "on a.t1c = b.t1c";
        assertContains(getFragmentPlan(sql), "join op: INNER JOIN");
    }

    @Test
    public void testAddCastExprOfDatetimeLiteral() throws Exception {
        DateLiteral datetime = new DateLiteral(2024, 1, 15, 10, 20, 30, 0);
        SemanticException e = assertThrows(SemanticException.class,
                () -> TypeManager.addCastExpr(datetime, IntegerType.INT));
        Assertions.assertEquals("Cannot cast '2024-01-15 10:20:30' from DATETIME to INT", e.getDetailMsg());
    }
}
