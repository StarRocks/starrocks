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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.hamcrest.CoreMatchers.containsString;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * A window PARTITION BY / ORDER BY inside a subquery that reads an outer-query column used to be planned as if
 * the outer column were produced by the subquery, and only the final plan validator noticed.
 */
public class WindowKeyOuterColumnTest extends PlanTestBase {

    @ParameterizedTest
    @ValueSource(strings = {
            "select v1 from t0 where v1 in (select row_number() over (order by t0.v2) from t1)",
            "select v1, v1 in (select row_number() over (order by t0.v2) from t1) from t0",
            "select v1, (select max(v4) over (partition by t0.v2) from t1 order by v4 limit 1) from t0",
            "select v1, v1 in (select row_number() over (partition by t0.v2 order by t1.v5) from t1) from t0",
            "select v1 from t0 where (v1, v2) in (select distinct row_number() over (order by v2), 1)",
    })
    public void testOuterColumnInWindowKeyIsRejected(String sql) {
        Throwable exception = assertThrows(Exception.class, () -> getFragmentPlan(sql));
        assertThat(exception.getMessage(),
                containsString("Only support use correlated columns in the where clause of subqueries"));
    }

    @Test
    public void testLocalWindowKeyInSubqueryStillWorks() throws Exception {
        assertContains(getFragmentPlan(
                "select v1, v1 in (select row_number() over (order by t1.v5) from t1) from t0"), "ANALYTIC");
        assertContains(getFragmentPlan(
                "select v1 from t0 where v1 in (select row_number() over (partition by v4 order by v5 + 1) from t1)"),
                "ANALYTIC");
    }
}
