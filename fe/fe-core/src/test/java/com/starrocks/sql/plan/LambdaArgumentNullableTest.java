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

import com.starrocks.sql.ast.expression.LambdaArgument;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class LambdaArgumentNullableTest extends PlanTestBase {

    @Test
    public void testCloneKeepsNullable() {
        LambdaArgument argument = new LambdaArgument("x");
        argument.setNullable(true);
        Assertions.assertTrue(argument.clone().isNullable());
        argument.setNullable(false);
        Assertions.assertFalse(argument.clone().isNullable());
    }

    // The aggregate functions of a query with GROUPING SETS are cloned. The lambda argument was not nullable in the
    // clone, and the BE failed with "[JIT] an expression comes out unexpected null values" for a NULL element.
    @Test
    public void testAggregateOfGroupingSets() throws Exception {
        String plan = getVerboseExplain("select v1, sum(array_sum(array_map(x -> x + v1, v3))) " +
                "from tarray group by rollup(v1)");
        assertContains(plan, "REPEAT_NODE");
        assertContains(plan, "array_map");
        Assertions.assertTrue(plan.matches("(?s).*array_map\\[\\(\\[\\d+, BIGINT, true\\] ->.*"), plan);
    }
}
