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

import com.starrocks.catalog.OlapTable;
import com.starrocks.server.GlobalStateMgr;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * An ON condition like a.x + c.y = b.z is not a hash join key of (a JOIN b) JOIN c, but it is one of (a JOIN c) JOIN b.
 * A reorder to the latter has to project both operands into columns: several columns in an operand failed with "we do
 * not support equal on predicate have multi columns in left or right", and with CAST(b.z) the shuffle was by b.z, which
 * does not match the partitions of the other side.
 */
public class JoinReorderEqualityOperandTest extends PlanTestBase {
    private static final Pattern KEY = Pattern.compile("equal join conjunct: (.*)");
    private static final Pattern COLUMNS = Pattern.compile("\\d+: \\w+ (=|<=>) \\d+: \\w+");

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        for (String table : new String[] {"eq_a", "eq_b", "eq_c"}) {
            starRocksAssert.withTable("CREATE TABLE " + table + " (k INT NOT NULL, x INT, y INT) DUPLICATE KEY(k) " +
                    "DISTRIBUTED BY HASH(k) BUCKETS 3 PROPERTIES ('replication_num' = '1')");
        }
    }

    @AfterEach
    public void resetVariables() {
        connectContext.getSessionVariable().setCboJoinReorderWithUnknownStats(false);
        connectContext.getSessionVariable().setMaxTransformReorderJoins(4);
    }

    private void checkJoinKeys(String sql) throws Exception {
        String plan = getFragmentPlan(sql);
        Matcher matcher = KEY.matcher(plan);
        while (matcher.find()) {
            Assertions.assertTrue(COLUMNS.matcher(matcher.group(1).trim()).matches(), sql + "\n" + plan);
        }
    }

    private static final String[] CONDITIONS = {
            "a.x + c.x = b.x",
            "b.x = a.x + c.x",
            "a.x + c.x <=> b.x",
            "a.x + c.x = b.x + b.y",
            "case when a.x > 1 then a.y else c.x end = b.x",
            "if(a.x > 1, a.y, c.x) <=> b.x",
            "coalesce(a.x, c.x) = b.x",
            "(a.x + c.x > 3) = (b.x > 1)",
            "(a.x in (c.x, 5)) = (b.x is null)",
            "(a.x = c.x) = (b.x is null)",
            "a.x + c.x = b.x and a.y + c.y = b.y and a.x + c.x = b.y",
    };

    @Test
    public void testAssociativity() throws Exception {
        for (String condition : CONDITIONS) {
            checkJoinKeys("select count(*) from eq_a a join eq_b b on a.k = b.k join eq_c c on " + condition);
            checkJoinKeys("select count(*) from eq_a a cross join eq_b b join eq_c c on " + condition);
            checkJoinKeys("select a.k, b.y, c.y from (select k, x + 1 x, y from eq_a) a join " +
                    "(select k, x * 2 x, y from eq_b) b on a.k = b.k join eq_c c on " + condition);
        }
    }

    @Test
    public void testReorderOfManyTables() throws Exception {
        connectContext.getSessionVariable().setMaxTransformReorderJoins(1);
        connectContext.getSessionVariable().setCboJoinReorderWithUnknownStats(true);
        // a cross join of the two small tables is the cheapest start
        GlobalStateMgr state = GlobalStateMgr.getCurrentState();
        setTableStatistics((OlapTable) state.getLocalMetastore().getDb("test").getTable("eq_a"), 2);
        setTableStatistics((OlapTable) state.getLocalMetastore().getDb("test").getTable("eq_c"), 2);
        setTableStatistics((OlapTable) state.getLocalMetastore().getDb("test").getTable("eq_b"), 100000000);
        for (String condition : CONDITIONS) {
            checkJoinKeys("select count(*) from eq_a a join eq_b b on a.k = b.k join eq_c c on " + condition);
            checkJoinKeys("select a.k, b.y, c.y from (select k, x + 1 x, y from eq_a) a join " +
                    "(select k, x * 2 x, y from eq_b) b on a.k = b.k join eq_c c on " + condition +
                    " join eq_c d on d.k = a.k join eq_b e on e.k = b.x");
        }
    }

    @Test
    public void testBothOperandsAreProjected() throws Exception {
        String plan = getFragmentPlan("select /*+SET_VAR(broadcast_row_limit=0)*/ count(*) " +
                "from eq_a a cross join eq_b b join eq_c c on a.x + c.x = b.x");
        assertContains(plan, "CAST(5: x AS BIGINT)");
        assertNotContains(plan, "HASH_PARTITIONED: 5: x");
    }

    // the projection of an operand is added to the subquery, which must keep its limit
    @Test
    public void testLimitOfSubqueryIsKept() throws Exception {
        connectContext.getSessionVariable().setMaxTransformReorderJoins(1);
        connectContext.getSessionVariable().setCboJoinReorderWithUnknownStats(true);
        for (String condition : CONDITIONS) {
            String plan = getFragmentPlan("select count(*) from eq_a a join (select k, x, y from eq_b order by k " +
                    "limit 3, 5) b on a.k < b.y join eq_c c on " + condition);
            assertContains(plan, "offset: 3\n     limit: 5");
            assertContains(plan, "offset: 0\n  |  limit: 8");
        }
    }
}
