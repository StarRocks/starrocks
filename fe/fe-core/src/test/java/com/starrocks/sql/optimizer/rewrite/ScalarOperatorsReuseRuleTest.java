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

package com.starrocks.sql.optimizer.rewrite;

import com.starrocks.sql.plan.PlanTestBase;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class ScalarOperatorsReuseRuleTest extends PlanTestBase {
    @Test
    public void testRandReuse() throws Exception {
        {
            String query = "select (rnd + 1) as rnd1, (rnd + 2) as rnd2 from (select rand() as rnd) sub";
            String plan = getFragmentPlan(query);
            PlanTestBase.assertContains(plan, "1:Project\n" +
                    "  |  <slot 3> : 5: rand + 1.0\n" +
                    "  |  <slot 4> : 5: rand + 2.0\n" +
                    "  |  common expressions:\n" +
                    "  |  <slot 5> : rand()");
        }

        {
            String query = "select rand() as rnd1, rand() as rnd2";
            String plan = getFragmentPlan(query);
            PlanTestBase.assertContains(plan, "1:Project\n" +
                    "  |  <slot 2> : rand()\n" +
                    "  |  <slot 3> : rand()");
        }
    }

    @Test
    public void testRandomReuse() throws Exception {
        {
            String query = "select (rnd + 1) as rnd1, (rnd + 2) as rnd2 from (select random() as rnd) sub";
            String plan = getFragmentPlan(query);
            PlanTestBase.assertContains(plan, "1:Project\n" +
                    "  |  <slot 3> : 5: random + 1.0\n" +
                    "  |  <slot 4> : 5: random + 2.0\n" +
                    "  |  common expressions:\n" +
                    "  |  <slot 5> : random()");
        }

        {
            String query = "select random() as rnd1, random() as rnd2";
            String plan = getFragmentPlan(query);
            PlanTestBase.assertContains(plan, "1:Project\n" +
                    "  |  <slot 2> : random()\n" +
                    "  |  <slot 3> : random()");
        }

        {
            String query = "select a, b, a + b from (select random() * 1000 a, random() * 1000 b from t0) t";
            String plan = getFragmentPlan(query);
            PlanTestBase.assertContains(plan, "1:Project\n" +
                    "  |  <slot 4> : 9: multiply\n" +
                    "  |  <slot 5> : 10: multiply\n" +
                    "  |  <slot 6> : 9: multiply + 10: multiply\n" +
                    "  |  common expressions:\n" +
                    "  |  <slot 7> : random()\n" +
                    "  |  <slot 8> : random()\n" +
                    "  |  <slot 9> : 7: random * 1000.0\n" +
                    "  |  <slot 10> : 8: random * 1000.0");
        }
    }

    @Test
    public void testUUIDReuse() throws Exception {
        {
            String query = "select lower(id) as id1, upper(id) as id2 from (select uuid() as id) sub";
            String plan = getFragmentPlan(query);
            PlanTestBase.assertContains(plan, "1:Project\n" +
                    "  |  <slot 3> : lower(5: uuid)\n" +
                    "  |  <slot 4> : upper(5: uuid)\n" +
                    "  |  common expressions:\n" +
                    "  |  <slot 5> : uuid()");
        }

        {
            String query = "select uuid() as id1, uuid() as id2";
            String plan = getFragmentPlan(query);
            PlanTestBase.assertContains(plan, "1:Project\n" +
                    "  |  <slot 2> : uuid()\n" +
                    "  |  <slot 3> : uuid()");
        }
    }

    @Test
    public void testPredicateExprReuse() throws Exception {
        {
            String query = "select * from (select rand() as rnd) t where t.rnd < 10 or t.rnd > 20";
            String plan = getFragmentPlan(query);
            assertContains(plan, "2:SELECT\n" +
                    "  |  predicates: (2: rand < 10.0) OR (2: rand > 20.0)\n" +
                    "  |  \n" +
                    "  1:Project\n" +
                    "  |  <slot 2> : rand()\n" +
                    "  |  \n" +
                    "  0:UNION");
        }
        {
            connectContext.getSessionVariable().setEnablePredicateExprReuse(false);
            String query = "select * from (select rand() as rnd) t where t.rnd < 10 or t.rnd > 20";
            String plan = getFragmentPlan(query);
            assertContains(plan, " 2:SELECT\n" +
                    "  |  predicates: (2: rand < 10.0) OR (2: rand > 20.0)\n" +
                    "  |  \n" +
                    "  1:Project\n" +
                    "  |  <slot 2> : rand()\n" +
                    "  |  \n" +
                    "  0:UNION");
            connectContext.getSessionVariable().setEnablePredicateExprReuse(true);
        }
    }

    @Test
    public void testNestedLambdaHoistingKeepsTransitiveArgumentDependency() throws Exception {
        String query = "select array_map(x -> array_map(y -> array_map(z -> abs(x) + abs(y) + z, v3), v3), v3)"
                + " from tarray";
        String plan = getFragmentPlan(query);
        PlanTestBase.assertContains(plan, "  1:Project\n" +
                "  |  <slot 7> : array_map(<slot 4> -> array_map(<slot 5> -> array_map(<slot 6> -> <slot 12> + " +
                "CAST(<slot 6> AS LARGEINT), 3: v3)\n" +
                "        lambda common expressions:{<slot 10> <-> abs(<slot 4>)}{<slot 11> <-> abs(<slot 5>)}" +
                "{<slot 12> <-> <slot 10> + <slot 11>}\n" +
                "        , 3: v3), 3: v3)\n" +
                "  |  ");
    }

    @Test
    public void testNestedInnerLambdaHoistsSurviveOuterRewrite() throws Exception {
        String query = "select array_map(x -> array_map(y -> array_map("
                + "z -> abs(x) + abs(x) + abs(y) + abs(y) + z, v3), v3), v3) from tarray";
        String plan = getFragmentPlan(query);
        PlanTestBase.assertContains(plan, "  1:Project\n" +
                "  |  <slot 7> : array_map(<slot 4> -> array_map(<slot 5> -> array_map(<slot 6> -> " +
                "(((<slot 9> + <slot 9>) + <slot 10>) + <slot 10>) + CAST(<slot 6> AS LARGEINT)\n" +
                "        lambda common expressions:{<slot 9> <-> abs(<slot 4>)}{<slot 10> <-> abs(<slot 5>)}\n" +
                "        , 3: v3), 3: v3), 3: v3)");
    }
    @Test
    public void testOuterCommonExprRewriteKeepsInnerLambdaHoists() throws Exception {
        String query = "select array_map(x -> array_slice(array_map(y -> abs(x) + abs(x) + y, v3), x * 2, x * 2),"
                + " v3) from tarray";
        String plan = getFragmentPlan(query);
        PlanTestBase.assertContains(plan, "  1:Project\n" +
                "  |  <slot 6> : array_map(<slot 4> -> array_slice(array_map(<slot 5> -> (<slot 8> + <slot 8>) + " +
                "CAST(<slot 5> AS LARGEINT)\n" +
                "        lambda common expressions:{<slot 8> <-> abs(<slot 4>)}\n" +
                "        , 3: v3), <slot 10>, <slot 10>)\n" +
                "        lambda common expressions:{<slot 10> <-> <slot 4> * 2}\n" +
                "        , 3: v3)");
    }

    // A join whose ON predicate cannot be reused must not stop the rewrite of the operators below it.
    @Test
    public void testReuseBelowOuterJoin() throws Exception {
        String query = "select t.a, t.b, t1.v5 from (select v1, r + 1 as a, r + 2 as b from " +
                "(select v1, rand() as r from t0) s) t left join t1 on t.v1 = t1.v4";
        String plan = getFragmentPlan(query);
        PlanTestBase.assertContains(plan, "common expressions:");
        PlanTestBase.assertContains(plan, "rand()");
        Assertions.assertEquals(plan.indexOf("rand()"), plan.lastIndexOf("rand()"), plan);
    }
}
