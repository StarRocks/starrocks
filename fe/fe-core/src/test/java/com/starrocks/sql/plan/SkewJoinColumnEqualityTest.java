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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.hamcrest.CoreMatchers.containsString;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * A join skew hint names the column the join is salted on, which must be one side of an equality in ON. An
 * unusable hint used to be silently dropped (FULL OUTER JOIN) or fail in the optimizer with "Can't find skew
 * column" once the join reached the skew rewrite, e.g. after a WHERE turned a FULL OUTER JOIN into a LEFT JOIN.
 */
public class SkewJoinColumnEqualityTest extends PlanTestBase {

    @ParameterizedTest
    @ValueSource(strings = {
            // an equality on another column
            "select t0.v1 from t0 join [skew|t0.v1(1, 2)] t1 on t0.v2 = t1.v5",
            // a non-equi ON
            "select t0.v1 from t0 join [skew|t0.v1(1, 2)] t1 on t0.v1 < t1.v4",
            // an ON that only reads the left side
            "select t0.v1 from t0 left join [skew|t0.v1(1, 2)] t1 on t0.v1 is null",
            // the hinted column is not the join key
            "select t0.v1 from t0 left join [skew|t0.v2(1, 2)] t1 on t0.v1 = t1.v4",
            // the column is wrapped in a function
            "select t0.v1 from t0 join [skew|t0.v1(1, 2)] t1 on abs(t0.v1) = abs(t1.v4)",
            // used to be silently ignored
            "select t0.v1 from t0 full outer join [skew|t0.v1(1, 2)] t1 on t0.v2 < t1.v5",
            // used to fail with "Can't find skew column" after the WHERE turned it into a LEFT JOIN
            "select k from (select t0.v1 as k from t0 full outer join [skew|t0.v1(1, 2)] t1 on t0.v2 < t1.v5) x " +
                    "where k is not null",
    })
    public void testUnusableSkewColumnIsRejected(String sql) {
        Throwable exception = assertThrows(StarRocksPlannerException.class, () -> getFragmentPlan(sql));
        assertThat(exception.getMessage(), containsString("must be one side of an equality in the ON clause"));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "select t0.v2 from t0 join [skew|t0.v1(1, 2)] t1 on t0.v1 = t1.v4",
            "select t0.v2 from t0 join [skew|t0.v1(1, 2)] t1 on t1.v4 = t0.v1",
            "select t0.v2 from t0 left join [skew|t0.v1(1, 2)] t1 on t0.v1 = t1.v4 and t0.v2 = t1.v5",
            "select t0.v2 from t0 join [skew|t0.v1(1, 2)] t1 on t0.v1 = t1.v4 and t0.v2 < t1.v5",
    })
    public void testSkewColumnInEqualityIsSalted(String sql) throws Exception {
        assertContains(getFragmentPlan(sql), "rand_col");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // a cast around the hinted column is accepted
            "select t0.v2 from t0 join [skew|t0.v1(1, 2)] t1 on cast(t0.v1 as varchar) = cast(t1.v4 as varchar)",
            // without an ON clause the hint is still ignored, as before
            "select t0.v2 from t0 join [skew|t0.v1(1, 2)] t1",
    })
    public void testOtherShapesStillPlan(String sql) throws Exception {
        assertContains(getFragmentPlan(sql), "OUTPUT EXPRS");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // a lambda argument in another equality is not a join-scope column
            "select t0.v2 from t0 join [skew|t0.v1(1, 2)] t1 " +
                    "on array_sum(array_map(x -> x + t0.v2, [1])) = t1.v5 and t0.v1 = t1.v4",
            // a side reading only the skew column besides lambda arguments
            "select t0.v2 from t0 join [skew|t0.v1(1, 2)] t1 " +
                    "on array_sum(array_map(x -> x + t0.v1, [1])) = t1.v4",
    })
    public void testLambdaArgumentsInSkewJoinV2(String sql) throws Exception {
        connectContext.getSessionVariable().setEnableOptimizerSkewJoinOptimizeV2(true);
        try {
            assertContains(getFragmentPlan(sql), "OUTPUT EXPRS");
        } finally {
            connectContext.getSessionVariable().setEnableOptimizerSkewJoinOptimizeV2(false);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // only a lambda argument and another column: not an expression of the skew column
            "select t0.v2 from t0 join [skew|t0.v1(1, 2)] t1 " +
                    "on array_sum(array_map(x -> x + t0.v2, [1])) = t1.v5",
    })
    public void testLambdaWithoutSkewColumnIsRejectedInSkewJoinV2(String sql) {
        connectContext.getSessionVariable().setEnableOptimizerSkewJoinOptimizeV2(true);
        try {
            Throwable exception = assertThrows(StarRocksPlannerException.class, () -> getFragmentPlan(sql));
            assertThat(exception.getMessage(), containsString("must be one side of an equality in the ON clause"));
        } finally {
            connectContext.getSessionVariable().setEnableOptimizerSkewJoinOptimizeV2(false);
        }
    }
}
