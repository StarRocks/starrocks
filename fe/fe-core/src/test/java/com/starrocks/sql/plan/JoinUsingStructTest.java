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

import com.starrocks.utframe.StarRocksAssert;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

public class JoinUsingStructTest extends PlanTestBase {

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        StarRocksAssert starRocksAssert = new StarRocksAssert(connectContext);
        for (String t : new String[] {"t_us1", "t_us2"}) {
            starRocksAssert.withTable("create table " + t + "(" +
                    "k_id INT NOT NULL, m_str_int MAP<VARCHAR(20),INT>, s_flat STRUCT<s_int INT, s_str VARCHAR(20)>) " +
                    "duplicate key(k_id) distributed by hash(k_id) buckets 1 " +
                    "properties('replication_num'='1');");
        }
    }

    // The t1.c = t2.c predicate of USING (c) resolved t1.c by column name only when c is a STRUCT, so it
    // matched both sides and failed with "Column 'c' is ambiguous".
    @Test
    public void testJoinUsingStructColumn() throws Exception {
        String[] joins = {"inner join", "join", "left outer join", "right outer join", "left semi join",
                "left anti join"};
        for (String join : joins) {
            String plan = getFragmentPlan("select count(*) from t_us1 " + join + " t_us2 using (s_flat)");
            assertContains(plan, "3: s_flat = 6: s_flat");
        }
        String plan = getFragmentPlan("select count(*) from t_us1 a join t_us2 b using (k_id, s_flat)");
        assertContains(plan, "1: k_id = 4: k_id");
        assertContains(plan, "3: s_flat = 6: s_flat");

        plan = getFragmentPlan("select count(*) from (select k_id, s_flat from t_us1) a " +
                "join (select k_id, s_flat from t_us2) b using (s_flat)");
        assertContains(plan, "3: s_flat = 6: s_flat");
    }

    @Test
    public void testJoinUsingStructColumnOutput() throws Exception {
        String plan = getFragmentPlan("select s_flat, s_flat.s_int, t_us1.s_flat.s_str " +
                "from t_us1 join t_us2 using (s_flat)");
        assertContains(plan, "3: s_flat = 6: s_flat");
        plan = getFragmentPlan("select * from t_us1 join t_us2 using (s_flat)");
        assertContains(plan, "3: s_flat = 6: s_flat");
    }
}
