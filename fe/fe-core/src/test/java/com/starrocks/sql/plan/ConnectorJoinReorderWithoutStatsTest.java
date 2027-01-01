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

import com.starrocks.common.FeConstants;
import com.starrocks.qe.SessionVariable;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

// Join order of external tables without column statistics, which only have row counts.
public class ConnectorJoinReorderWithoutStatsTest extends ConnectorPlanTestBase {
    @TempDir
    public static File temp;

    @BeforeAll
    public static void beforeClass() throws Exception {
        ConnectorPlanTestBase.doInit(newFolder(temp, "junit").toURI().toString());
        connectContext.changeCatalogDb("hive0.tpch");
    }

    // The joins of TPC-DS q24: customer joins orders only on a column with few distinct values, and nation on a
    // second key, like customer_address joins customer and store in q24. Ranked by row count alone, the left-deep
    // order joins customer before nation, on the weak key alone, close to a cross product.
    private static final String CYCLIC_JOIN = "select c_name, s_name, sum(l_extendedprice) v\n" +
            "from lineitem, orders, part, supplier, nation, customer\n" +
            "where l_orderkey = o_orderkey and l_partkey = p_partkey and l_suppkey = s_suppkey\n" +
            "  and s_nationkey = n_nationkey\n" +
            "  and o_orderpriority = c_mktsegment and n_nationkey = c_nationkey\n" +
            "group by c_name, s_name";

    // q24 reads its joins through a CTE that the main query and the HAVING subquery both read, so it is reused.
    @Test
    public void testReusedCteKeepsSelectiveJoinWithoutColumnStats() throws Exception {
        String sql = "with x as (" + CYCLIC_JOIN + ")\n" +
                "select c_name, sum(v) from x where s_name = 'S1' group by c_name\n" +
                "having sum(v) > (select 0.05 * avg(v) from x)";
        String plan = planWithoutColumnStats(sql);
        assertContains(plan, "MultiCastDataSinks");
        assertCustomerJoinsOnBothKeys(plan);
    }

    @Test
    public void testKeepsSelectiveJoinWithoutColumnStats() throws Exception {
        assertCustomerJoinsOnBothKeys(planWithoutColumnStats(CYCLIC_JOIN));
    }

    // Without the memo's join reorder a kept written order would be the only one, with whatever build sides it has,
    // so the left-deep order stays.
    @Test
    public void testWithoutMemoJoinReorderKeepsLeftDeepOrder() throws Exception {
        connectContext.getSessionVariable().disableJoinReorder();
        try {
            String plan = planWithoutColumnStats(CYCLIC_JOIN);
            List<String> customerJoins = joins(plan).stream()
                    .filter(join -> join.contains("c_mktsegment"))
                    .collect(Collectors.toList());
            Assertions.assertFalse(customerJoins.isEmpty(), plan);
            for (String join : customerJoins) {
                Assertions.assertFalse(join.contains("c_nationkey"), plan);
            }
        } finally {
            connectContext.getSessionVariable().enableJoinReorder();
        }
    }

    // Without a cycle every order joins each table on the same conjuncts, so the written order is not kept and the
    // plan does not depend on it. Keeping it would let the memo pick an order that starts with the smallest tables.
    @Test
    public void testAcyclicJoinOrderWithoutColumnStatsIgnoresWrittenOrder() throws Exception {
        String select = "select r_name, sum(l_extendedprice) v\nfrom ";
        String where = "\nwhere r_regionkey = n_regionkey and n_nationkey = s_nationkey and s_suppkey = l_suppkey\n" +
                "  and l_orderkey = o_orderkey and o_custkey = c_custkey\n" +
                "  and o_orderdate >= date '1994-01-01' and o_orderdate < date '1994-02-01'\n" +
                "group by r_name";
        String smallFirst = planWithoutColumnStats(
                select + "region, nation, supplier, lineitem, orders, customer" + where);
        String largeFirst = planWithoutColumnStats(
                select + "lineitem, orders, customer, supplier, nation, region" + where);
        Assertions.assertEquals(joins(largeFirst), joins(smallFirst), smallFirst);
    }

    private String planWithoutColumnStats(String sql) throws Exception {
        SessionVariable sv = connectContext.getSessionVariable();
        boolean replay = FeConstants.isReplayFromQueryDump;
        boolean hiveColumnStats = sv.enableHiveColumnStats();
        int pushDownAggregateMode = sv.getCboPushDownAggregateMode();
        int maxTransformReorderJoins = sv.getMaxTransformReorderJoins();
        double cteReuseRatio = sv.getCboCTERuseRatio();
        try {
            // Plan like production does without column statistics (unit tests otherwise keep DP and greedy).
            FeConstants.isReplayFromQueryDump = true;
            sv.setEnableHiveColumnStats(false);
            // Production defaults, which PlanTestBase changes and which hide the problem.
            sv.setCboPushDownAggregateMode(0);
            sv.setMaxTransformReorderJoins(4);
            sv.setCboCTERuseRatio(0);
            return getFragmentPlan(sql);
        } finally {
            FeConstants.isReplayFromQueryDump = replay;
            sv.setEnableHiveColumnStats(hiveColumnStats);
            sv.setCboPushDownAggregateMode(pushDownAggregateMode);
            sv.setMaxTransformReorderJoins(maxTransformReorderJoins);
            sv.setCboCTERuseRatio(cteReuseRatio);
        }
    }

    private static void assertCustomerJoinsOnBothKeys(String plan) {
        List<String> customerJoins = joins(plan).stream()
                .filter(join -> join.contains("c_mktsegment"))
                .collect(Collectors.toList());
        Assertions.assertFalse(customerJoins.isEmpty(), plan);
        for (String join : customerJoins) {
            Assertions.assertTrue(join.contains("c_nationkey"), plan);
        }
    }

    // Each HASH JOIN of the plan: its join operator and equal join conjuncts, without column ids.
    private static List<String> joins(String plan) {
        return Arrays.stream(plan.split("HASH JOIN"))
                .skip(1)
                .map(join -> Arrays.stream(join.split("\n"))
                        .filter(line -> line.contains("join op:") || line.contains("equal join conjunct:"))
                        .map(line -> line.replaceAll("\\d+: ", "").trim())
                        .collect(Collectors.joining("; ")))
                .collect(Collectors.toList());
    }
}
