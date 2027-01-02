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

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

public class MultiColumnNotInTest extends PlanTestBase {

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        for (String table : new String[] {"nn_l", "nn_r"}) {
            starRocksAssert.withTable("create table " + table + " (k int not null, n int not null, a int, b int) " +
                    "duplicate key(k) distributed by hash(k) buckets 1 properties('replication_num' = '1')");
        }
    }

    @Test
    public void testNullableKeys() throws Exception {
        String plan = getFragmentPlan("select * from nn_l where (a, b) not in (select a, b from nn_r)");
        assertContains(plan, "join op: NULL AWARE LEFT ANTI JOIN");
        assertContains(plan, "equal join conjunct: 3: a = 7: a");
        assertContains(plan, "equal join conjunct: 4: b = 8: b");
        assertContains(plan, "other join predicates: (3: a = 7: a) OR (3: a = 7: a IS NULL), " +
                "(4: b = 8: b) OR (4: b = 8: b IS NULL)");
    }

    @Test
    public void testKeyThatCannotBeNullIsCheckedToo() throws Exception {
        String plan = getFragmentPlan("select * from nn_l where (k, b) not in (select k, b from nn_r)");
        assertContains(plan, "equal join conjunct: 1: k = 5: k");
        assertContains(plan, "equal join conjunct: 4: b = 8: b");
        assertContains(plan, "other join predicates: 1: k = 5: k, (4: b = 8: b) OR (4: b = 8: b IS NULL)");
    }

    @Test
    public void testCorrelated() throws Exception {
        String plan = getFragmentPlan("select * from nn_l where (k, b) not in " +
                "(select k, b from nn_r where nn_r.n = nn_l.n)");
        assertContains(plan, "other join predicates: 6: n = 2: n, 1: k = 5: k, (4: b = 8: b) OR (4: b = 8: b IS NULL)");
    }

    @Test
    public void testNoExtraCondition() throws Exception {
        // no key can be NULL
        String plan = getFragmentPlan("select * from nn_l where (k, n) not in (select k, n from nn_r)");
        assertContains(plan, "join op: NULL AWARE LEFT ANTI JOIN");
        assertNotContains(plan, "other join predicates");
        // a single key is handled by the join itself
        plan = getFragmentPlan("select * from nn_l where b not in (select b from nn_r)");
        assertContains(plan, "join op: NULL AWARE LEFT ANTI JOIN");
        assertNotContains(plan, "other join predicates");
        // IN is a semi join
        plan = getFragmentPlan("select * from nn_l where (a, b) in (select a, b from nn_r)");
        assertContains(plan, "join op: LEFT SEMI JOIN");
        assertNotContains(plan, "other join predicates");
    }

    @Test
    public void testOnlyNullAwareKeyConjuncts() throws Exception {
        String field = "only_null_aware_key_conjuncts:true";
        assertContains(getThriftPlan("select * from nn_l where (k, b) not in (select k, b from nn_r)"), field);
        // the correlated predicate is another condition
        assertNotContains(getThriftPlan("select * from nn_l where (k, b) not in " +
                "(select k, b from nn_r where nn_r.n = nn_l.n)"), field);
        assertNotContains(getThriftPlan("select * from nn_l where (k, n) not in (select k, n from nn_r)"), field);
        assertNotContains(getThriftPlan("select * from nn_l where b not in (select b from nn_r where nn_r.n = nn_l.n)"),
                field);
    }
}
