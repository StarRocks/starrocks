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
import com.starrocks.sql.parser.ParsingException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class EmptyParenthesesParseTest extends PlanTestBase {

    // GROUP BY CUBE () / ROLLUP () and an empty lambda body must give a parse error, not a NullPointerException
    @Test
    public void testEmptyParentheses() {
        String[][] cases = {
                {"select count(*) from t0 group by cube ()", "CUBE () needs at least one expression"},
                {"select count(*) from t0 group by rollup ()", "ROLLUP () needs at least one expression"},
                {"select (x) -> () from t0", "The body of a lambda function cannot be empty"},
                {"select array_map((x) -> (), [1, 2])", "The body of a lambda function cannot be empty"},
        };
        for (String[] c : cases) {
            ParsingException e = Assertions.assertThrows(ParsingException.class, () -> getFragmentPlan(c[0]), c[0]);
            assertContains(e.getMessage(), c[1]);
        }
        // mixed with other grouping items, rollup () is parsed as a function call and was already rejected clearly
        SemanticException e = Assertions.assertThrows(SemanticException.class,
                () -> getFragmentPlan("select count(*) from t0 group by v1, rollup ()"));
        assertContains(e.getMessage(), "No matching function with signature: rollup()");
    }

    @Test
    public void testNonEmptyStillWorks() throws Exception {
        assertContains(getFragmentPlan("select count(*) from t0 group by cube (v1)"), "REPEAT_NODE");
        assertContains(getFragmentPlan("select count(*) from t0 group by rollup (v1, v2)"), "REPEAT_NODE");
        assertContains(getFragmentPlan("select count(*) from t0 group by grouping sets (())"), "AGGREGATE");
        assertContains(getFragmentPlan("select array_map((x) -> (x + 1), [1, 2])"), "array_map");
    }
}
