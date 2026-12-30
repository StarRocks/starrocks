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

/**
 * RB-1079: DIV with a DECIMAL256 operand had no int_divide signature and threw a NullPointerException in
 * ExpressionAnalyzer.getArithmeticFunction.
 */
public class DecimalIntDivideTest extends PlanTestBase {

    @Test
    public void testIntDivideDecimal256() throws Exception {
        String plan = getFragmentPlan("select v1 DIV cast(v2 as decimal(76, 12)) from t0");
        assertContains(plan, "CAST(1: v1 AS DECIMAL256(76,0)) DIV CAST(2: v2 AS DECIMAL256(76,12))");
        plan = getFragmentPlan("select cast(v1 as decimal(76, 12)) DIV cast(v2 as decimal(39, 0)) from t0");
        assertContains(plan, " DIV ");
        assertContains(plan, "DECIMAL256(76,12)");
        // the result is a BIGINT, like DIV over the other decimal types
        plan = getVerboseExplain("select cast(v1 as decimal(76, 12)) DIV 2 from t0");
        assertContains(plan, "BIGINT");
        // smaller decimals keep their DECIMAL128 signature
        plan = getFragmentPlan("select cast(v1 as decimal(20, 2)) DIV 2 from t0");
        assertContains(plan, "DECIMAL128(38,2)) DIV ");
    }
}
