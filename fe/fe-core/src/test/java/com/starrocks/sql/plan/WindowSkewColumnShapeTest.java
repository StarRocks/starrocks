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

import com.starrocks.sql.common.StarRocksPlannerException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.hamcrest.CoreMatchers.containsString;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The window [skew | column (value)] hint takes a column reference, like the join skew hint. An expression
 * used to be visited only at its top node and reach the planner with un-analyzed children.
 */
public class WindowSkewColumnShapeTest extends PlanTestBase {

    @ParameterizedTest
    @ValueSource(strings = {
            "abs(v2)",                                   // abs(INVALID_TYPE)
            "array_length([v2])",                        // NPE on a null array type
            "array_map(x -> x + 1, [v2])",               // message-less NPE ("Unknown error")
            "!(-v2)",                                    // "-1 * v2 can not be converted to boolean type"
            "ARRAY<VARCHAR>[(NOT v3 = 1), (v2 <=> 2)]",  // "Cannot cast ... from INVALID_TYPE to VARCHAR"
            "~ ([v2, v2])",                              // "type is null"
            "MAP{(v2 + 1): (v3 IN (1, 2))}",
            "(v2 IN (SELECT v4 FROM t1))",               // "in predicate type INVALID_TYPE ..."
            "1",
    })
    public void testExpressionSkewColumnIsRejected(String skewColumn) {
        String sql = "select v1, sum(v1) over ([skew | " + skewColumn + " (1)] partition by v2) from t0";
        Throwable exception = assertThrows(StarRocksPlannerException.class, () -> getFragmentPlan(sql));
        assertThat(exception.getMessage(), containsString("Window skew column must be a column reference"));
    }

    @Test
    public void testColumnSkewColumnStillWorks() throws Exception {
        assertContains(getFragmentPlan("select v1, sum(v1) over ([skew | v2 (1)] partition by v2 order by v3) from t0"),
                "ANALYTIC");
        assertContains(getFragmentPlan("select v1, sum(v1) over ([skew | t0.v2 (NULL)] partition by v2) from t0"),
                "ANALYTIC");
    }
}
