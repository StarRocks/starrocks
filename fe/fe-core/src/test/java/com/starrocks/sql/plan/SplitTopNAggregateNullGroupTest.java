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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verify that splitting a top-N aggregate preserves scan predicate semantics.
 */
public class SplitTopNAggregateNullGroupTest extends PlanTestBase {

    @BeforeAll
    public static void beforeAll() throws Exception {
        PlanTestBase.beforeClass();
        starRocksAssert.withTable("CREATE TABLE `stn_nullable` (\n"
                + "  `c0` bigint NULL,\n"
                + "  `c1` bigint NULL,\n"
                + "  `c2` bigint NULL\n"
                + ") ENGINE=OLAP DUPLICATE KEY(`c0`)\n"
                + "DISTRIBUTED BY HASH(`c0`) BUCKETS 48\n"
                + "PROPERTIES (\"replication_num\" = \"1\");");
    }

    @Test
    public void testNonDeterministicPredicateIsNotSplit() throws Exception {
        String sql = "select c0, count(c1) c, sum(c2) from stn_nullable where %s group by c0 order by c desc limit 10";
        assertTrue(getFragmentPlan(String.format(sql, "c1 > 5")).contains("equal join conjunct"));
        // the two scans would sample different rows
        String plan = getFragmentPlan(String.format(sql, "rand() < 0.5"));
        assertFalse(plan.contains("equal join conjunct"), plan);
    }
}
