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

public class JoinAssociativityProjectedColumnTest extends PlanTestBase {

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        starRocksAssert.withTable("CREATE TABLE t_assoc_e (k INT NOT NULL, d DATE, s VARCHAR(20)) " +
                "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 2 PROPERTIES ('replication_num' = '1')");
    }

    // JoinAssociativityRule moved a sub-expression of the new top ON predicate, CAST(expr AS VARCHAR), into the
    // projection of the new bottom join while expr itself (COUNT(1) > 0 of the first EXISTS) is defined in that same
    // projection: "missing statistic of col: expr" at planning, or "slot_id N not found" in the backend
    @Test
    public void testFilterOverTwoExistsWithAColumn() throws Exception {
        String[] sqls = {
                "select * from (select concat(s, exists (select 1 from t_assoc_e), " +
                        "exists (select 1 from t_assoc_e t3)) as c1 from t_assoc_e) t where c1 = '0'",
                "select concat(s, exists (select 1 from t_assoc_e), exists (select 1 from t_assoc_e t3)) " +
                        "from t_assoc_e where concat(s, exists (select 1 from t_assoc_e), " +
                        "exists (select 1 from t_assoc_e t3)) = '0'",
                "select * from (select s + exists (select 1 from t_assoc_e) + " +
                        "exists (select 1 from t_assoc_e t3) as c1 from t_assoc_e) t where c1 = 0",
        };
        for (String sql : sqls) {
            String plan = getFragmentPlan(sql);
            assertContains(plan, "NESTLOOP JOIN");
        }
        // the projection below the top join computes the cast from the COUNT(1) it reads, not from a sibling
        assertContains(getFragmentPlan(sqls[0]), "COUNT(1) > 0 AS VARCHAR)");
    }
}
