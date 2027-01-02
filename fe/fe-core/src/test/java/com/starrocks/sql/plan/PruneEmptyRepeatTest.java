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
 * GROUPING SETS over an input that is known to be empty: the repeat is replaced by an empty set, which must have the
 * columns that the aggregate functions use.
 */
public class PruneEmptyRepeatTest extends PlanTestBase {

    @Test
    public void testMultiColumnDistinct() throws Exception {
        String[] sqls = {
                "select v1, count(distinct v2), count(distinct v2, v3) from t0 where false group by rollup(v1)",
                "select v1, v2 + 1, count(distinct v2), count(distinct v2, v3) from t0 where false group by cube(v1, v2 + 1)",
                "select v1, count(distinct v2), count(distinct v2, v3) from (select * from t0 limit 0) t " +
                        "group by grouping sets((v1), ())",
        };
        for (String sql : sqls) {
            assertContains(getCostExplain(sql), "EMPTYSET");
        }
    }
}
