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

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * FULL OUTER JOIN ... USING is an equi-join, so a MAP or STRUCT USING column must be accepted as it is with ON
 * t1.c = t2.c, instead of being reported as "incompatible" with an identical type.
 */
public class FullOuterJoinUsingComplexTypeTest extends PlanTestBase {

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        for (String t : new String[] {"t_fj_complex1", "t_fj_complex2"}) {
            starRocksAssert.withTable("CREATE TABLE " + t + " (k_id INT NOT NULL, a_int ARRAY<INT>, " +
                    "m_str_int MAP<VARCHAR(20), INT>, s_flat STRUCT<s_int INT, s_str VARCHAR(20)>) " +
                    "DUPLICATE KEY(k_id) DISTRIBUTED BY HASH(k_id) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        }
    }

    @AfterAll
    public static void afterClass() {
        try {
            starRocksAssert.dropTable("t_fj_complex1");
            starRocksAssert.dropTable("t_fj_complex2");
        } catch (Exception e) {
            // ignore
        }
        PlanTestBase.afterClass();
    }

    @Test
    public void testFullOuterJoinUsingMapAndStruct() throws Exception {
        String plan = getFragmentPlan("select count(*) from t_fj_complex1 full outer join t_fj_complex2 using (m_str_int)");
        assertContains(plan, "FULL OUTER JOIN");
        plan = getFragmentPlan("select count(*) from t_fj_complex1 full join t_fj_complex2 using (s_flat)");
        assertContains(plan, "FULL OUTER JOIN");
        plan = getFragmentPlan("select * from t_fj_complex1 full outer join t_fj_complex2 using (m_str_int, k_id)");
        assertContains(plan, "FULL OUTER JOIN");
        plan = getFragmentPlan("select m_str_int from t_fj_complex1 full outer join t_fj_complex2 using (m_str_int)");
        assertContains(plan, "FULL OUTER JOIN");
    }

    @Test
    public void testFullOuterJoinUsingStillChecksTypes() throws Exception {
        plan("select count(*) from t_fj_complex1 full outer join t_fj_complex2 using (a_int)");
        plan("select count(*) from t_fj_complex1 full outer join t_fj_complex2 using (k_id)");
        assertExceptionMsgContains("select count(*) from t_fj_complex1 a full outer join " +
                        "(select k_id as m_str_int from t_fj_complex2) b using (m_str_int)",
                "USING column 'm_str_int' has incompatible types");
    }

    private void plan(String sql) throws Exception {
        assertContains(getFragmentPlan(sql), "FULL OUTER JOIN");
    }
}
