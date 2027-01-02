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

import com.google.common.collect.ImmutableSet;
import com.starrocks.catalog.OlapTable;
import com.starrocks.common.FeConstants;
import com.starrocks.server.GlobalStateMgr;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

public class RuntimeFilterTest extends PlanTestBase {
    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        FeConstants.runningUnitTest = true;
        connectContext.getSessionVariable().setGlobalRuntimeFilterProbeMinSize(0);
        starRocksAssert.withTable("CREATE TABLE `rf_sort_t` (\n"
                + "  `d` date,\n"
                + "  `k1` varchar(50),\n"
                + "  `k2` varchar(50),\n"
                + "  `p` varchar(50),\n"
                + "  `v` int\n"
                + ") ENGINE=OLAP\n"
                + "DUPLICATE KEY(`d`, `k1`, `k2`, `p`)\n"
                + "DISTRIBUTED BY HASH(`d`, `k1`, `k2`, `p`) BUCKETS 16\n"
                + "PROPERTIES (\"replication_num\" = \"1\");");
    }

    @Test
    public void testDeterministicBroadcastJoinForColocateJoin() throws Exception {
        String sql = "select * from \n" +
                "  t0 vt1 join [bucket] t0 vt2 on vt1.v1 = vt2.v1\n" +
                "  join [broadcast] t1 vt3 on vt1.v1 = vt3.v4\n" +
                "  join [colocate] t0 vt4 on vt1.v1 = vt4.v1";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "  6:HASH JOIN\n" +
                "  |  join op: INNER JOIN (BROADCAST)\n" +
                "  |  equal join conjunct: [1: v1, BIGINT, true] = [7: v4, BIGINT, true]\n" +
                "  |  build runtime filters:\n" +
                "  |  - filter_id = 1, build_expr = (7: v4), remote = true\n" +
                "  |  cardinality: 1\n" +
                "  |  \n" +
                "  |----5:EXCHANGE\n" +
                "  |       distribution type: BROADCAST\n" +
                "  |       cardinality: 1");

    }

    @Test
    public void testDeterministicBroadcastJoinForBroadcastJoin() throws Exception {
        String sql = "select * from \n" +
                "  t0 vt1 join [bucket] t0 vt2 on vt1.v1 = vt2.v1\n" +
                "  join [broadcast] t1 vt3 on vt1.v1 = vt3.v4\n" +
                "  join [broadcast] t0 vt4 on vt1.v1 = vt4.v1";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "  |----5:EXCHANGE\n" +
                "  |       distribution type: BROADCAST\n" +
                "  |       cardinality: 1\n" +
                "  |       probe runtime filters:\n" +
                "  |       - filter_id = 2, probe_expr = (7: v4)");
    }

    // A probe runtime filter parked on a node is only useful if that node's operator either
    // evaluates the global bloom filter (Operator::eval_runtime_bloom_filters) ...
    private static final Set<String> BLOOM_FILTER_EVALUATING_NODES = ImmutableSet.of(
            "EXCHANGE", "MERGING-EXCHANGE", "AGGREGATE", "ANALYTIC", "HASH");

    // ... or consumes a local runtime in-filter (Operator::eval_conjuncts_and_in_filters). The
    // placement seeds localRfWaitingSet, which is what tells the operator whose in-filter to wait
    // for -- so it matters even when the global filter itself is cleared before delivery.
    private static final Set<String> LOCAL_IN_FILTER_CONSUMING_NODES = ImmutableSet.of(
            "HASH", "NESTLOOP", "MERGE", "SELECT", "REPEAT_NODE");

    private static boolean runtimeFilterIsUsableOn(String nodeLabel) {
        // "ScanNode" covers every scan flavour: OlapScanNode, HdfsScanNode, IcebergScanNode, ...
        return nodeLabel.endsWith("ScanNode")
                || BLOOM_FILTER_EVALUATING_NODES.contains(nodeLabel)
                || LOCAL_IN_FILTER_CONSUMING_NODES.contains(nodeLabel);
    }

    private static final Pattern NODE_HEADER = Pattern.compile("^\\s*\\|?-*\\s*\\d+:([A-Za-z][\\w -]*)");

    private static void assertNoUselessRuntimeFilterPlacement(String verbosePlan) {
        String currentNode = "<none>";
        for (String line : verbosePlan.split("\n")) {
            Matcher m = NODE_HEADER.matcher(line);
            if (m.find()) {
                currentNode = m.group(1).trim();
            }
            if (line.contains("probe runtime filters")) {
                String label = currentNode.split("[ (]")[0];
                if (!runtimeFilterIsUsableOn(label)) {
                    fail("runtime filter parked on '" + currentNode + "', whose operator neither "
                            + "evaluates a bloom filter nor consumes a local in-filter:\n" + verbosePlan);
                }
            }
        }
    }

    /**
     * Mismatched integer widths across chained join keys make the planner materialise the implicit
     * widening CAST in a ProjectNode. The runtime filter probing that column must still reach the
     * scan; it used to stop on the projection, which evaluates no runtime filters at all.
     */
    @Test
    public void testRuntimeFilterDescendsPastWideningCast() throws Exception {
        String sql = "select count(*) from\n"
                + "  (select a.t1b as k from test_all_type a join [shuffle] test_all_type b on a.t1b = b.t1c) x\n"
                + "  join [shuffle] test_all_type c on x.k = c.t1d";
        String plan = getVerboseExplain(sql);
        assertNoUselessRuntimeFilterPlacement(plan);
        assertTrue(plan.contains("probe_expr = (CAST("),
                "expected a widening-CAST probe expr to be pushed down, plan was:\n" + plan);
    }

    /**
     * A partitioned global filter needs every partition-by column to route a row to its partition.
     * Here the shuffle join partitions by (v1, v8): v1 comes from t0 but v8 only appears once t2 is
     * joined in. The filter on v1 must therefore stay on the join with t2, not descend to t0 x t1,
     * whose output has no v8 and where the BE would skip it.
     */
    @Test
    public void testPartitionedRuntimeFilterStaysWherePartitionExprsAreBound() throws Exception {
        String sql = "select count(*) from t0 join [broadcast] t1 on v1 = v4"
                + " join [broadcast] t2 on v2 = v7"
                + " join [shuffle] t3 on v1 = v10 and v8 = v11";
        boolean prev = connectContext.getSessionVariable().isDisableJoinReorder();
        try {
            connectContext.getSessionVariable().disableJoinReorder();
            String plan = getVerboseExplain(sql);
            String joinT2 = probeFiltersOfNode(plan, "[7: v7, BIGINT, true]");
            assertTrue(joinT2.contains("probe_expr = (1: v1), partition_exprs = (1: v1,8: v8)"), plan);
            assertTrue(joinT2.contains("probe_expr = (8: v8), partition_exprs = (1: v1,8: v8)"), plan);
            String joinT1 = probeFiltersOfNode(plan, "[4: v4, BIGINT, true]");
            assertTrue(!joinT1.contains("partition_exprs = (1: v1,8: v8)"), plan);
        } finally {
            if (!prev) {
                connectContext.getSessionVariable().enableJoinReorder();
            }
        }
    }

    // Returns the lines of the plan node whose equal join conjunct mentions `joinKey`.
    private static String probeFiltersOfNode(String verbosePlan, String joinKey) {
        StringBuilder node = new StringBuilder();
        for (String line : verbosePlan.split("\n")) {
            if (NODE_HEADER.matcher(line).find()) {
                if (node.indexOf("equal join conjunct:") >= 0 && node.indexOf(joinKey) >= 0) {
                    return node.toString();
                }
                node.setLength(0);
            }
            node.append(line).append('\n');
        }
        fail("no join on " + joinKey + " in plan:\n" + verbosePlan);
        return "";
    }

    @Test
    public void testRuntimeFilterOnNonDeterministicProjection() throws Exception {
        String plan = getVerboseExplain("select * from (select v1, cast(rand() * 10 as bigint) as k from t0) x"
                + " join [broadcast] t1 on x.k = t1.v4");
        assertContains(plan, "<-> cast(rand[(");
        assertNotMatches(plan, "probe_expr = .*rand\\(");
        assertMatches(plan, "probe_expr = \\(\\d+: cast\\)");
        assertNoUselessRuntimeFilterPlacement(plan);

        plan = getVerboseExplain("select * from (select rand() as r, v1 + 1 as k from t0) x"
                + " join [broadcast] t1 on x.k = t1.v4");
        assertContains(plan, "probe_expr = (1: v1 + 1)");
    }

    @Test
    public void testTopNRuntimeFilterOnRandomOrder() throws Exception {
        String plan = getVerboseExplain("select v1 from t0 order by rand() limit 5");
        assertContains(plan, "rand[(");
        assertNotMatches(plan, "probe_expr = .*rand\\(");
    }

    @Test
    public void testNoRuntimeFilterParkedOnNonEvaluatingNode() throws Exception {
        String[] queries = new String[] {
                "select * from t0 vt1 join [bucket] t0 vt2 on vt1.v1 = vt2.v1"
                        + " join [broadcast] t1 vt3 on vt1.v1 = vt3.v4"
                        + " join [colocate] t0 vt4 on vt1.v1 = vt4.v1",
                "select count(*) from (select a.t1b as k, a.t1c as c from test_all_type a"
                        + " join [shuffle] test_all_type b on a.t1b = b.t1c) x"
                        + " join [shuffle] test_all_type c on x.k = c.t1d",
                "select count(*) from (select v1 from t0 union all select v4 from t1) x"
                        + " join [shuffle] t0 c on x.v1 = c.v1",
                "select count(*) from (select v1, sum(v2) s from t0 group by v1) x"
                        + " join [shuffle] t1 c on x.v1 = c.v4",
        };
        for (String sql : queries) {
            assertNoUselessRuntimeFilterPlacement(getVerboseExplain(sql));
        }
    }

    /**
     * A window whose PARTITION BY matches the join keys lets the filter descend past the ANALYTIC,
     * but the SORT feeding it evaluates no runtime filter. When the exchange below refuses to take
     * the filter -- here because multi-column global runtime filters are switched off -- the filter
     * must climb back to the ANALYTIC rather than sit on the SORT, where it would never be applied.
     */
    @Test
    public void testNoRuntimeFilterParkedOnSort() throws Exception {
        String sql = "select count(*) from"
                + " (select * from (select k1, k2, first_value(k1) over"
                + "   (partition by k1, k2 order by k2) as rz from rf_sort_t) t where rz = 'x') a"
                + " join [shuffle] (select * from (select k1, k2, first_value(k1) over"
                + "   (partition by k1, k2 order by k2) as rz from rf_sort_t) t where rz = 'x') b"
                + " on a.k1 = b.k1 and a.k2 = b.k2";
        boolean prev = connectContext.getSessionVariable().isEnableMultiColumnsOnGlobbalRuntimeFilter();
        try {
            connectContext.getSessionVariable().setEnableMultiColumnsOnGlobbalRuntimeFilter(false);
            assertNoUselessRuntimeFilterPlacement(getVerboseExplain(sql));
        } finally {
            connectContext.getSessionVariable().setEnableMultiColumnsOnGlobbalRuntimeFilter(prev);
        }
    }

    // Probe placements, one line each, of the filter that the join on `<=> [7: v7, ...]` builds.
    private static List<String> nullSafeFilterProbes(String verbosePlan) {
        Matcher build = Pattern.compile("filter_id = (\\d+), build_expr = \\(7: v7\\)").matcher(verbosePlan);
        assertTrue(build.find(), verbosePlan);
        String probe = "filter_id = " + build.group(1) + ", probe_expr = ";
        return Arrays.stream(verbosePlan.split("\n")).filter(line -> line.contains(probe)).collect(Collectors.toList());
    }

    /**
     * A null-safe filter passes null keys. On a preserved row of an outer join that finds no match, the column of the
     * null-supplying side is null, so the row passes a `<=>` filter built above the join; pushing that filter into the
     * join's inputs used to test the preserved row's own key (dropping it) or drop its partners instead.
     */
    @Test
    public void testNullSafeRuntimeFilterStaysOffNullSupplyingSideOfOuterJoin() throws Exception {
        String[][] cases = {
                // {query, probe slot of the null-supplying side}
                {"select x.v1, x.v4 from (select v1, v4 from t0 left join [shuffle] t1 on v4 = v1) x"
                        + " join [broadcast] t2 on x.v4 <=> t2.v7", "4: v4"},
                {"select x.v1, x.v4 from (select v1, v4 from t0 right join [shuffle] t1 on v4 = v1) x"
                        + " join [broadcast] t2 on x.v1 <=> t2.v7", "1: v1"},
                {"select x.v1, x.v4 from (select v1, v4 from t0 full join [shuffle] t1 on v4 = v1) x"
                        + " join [broadcast] t2 on x.v4 <=> t2.v7", "4: v4"},
        };
        for (String[] c : cases) {
            String plan = getVerboseExplain(c[0]);
            assertContains(plan, "<=> [7: v7, BIGINT, true]");
            // the filter stays on the outer join, which outputs the null-supplied column
            List<String> probes = nullSafeFilterProbes(plan);
            assertEquals(1, probes.size(), plan);
            String outerJoin = probeFiltersOfNode(plan, "[1: v1, BIGINT, true] = [4: v4, BIGINT, true]");
            assertTrue(outerJoin.contains(probes.get(0)), plan);
            assertTrue(probes.get(0).contains("probe_expr = (" + c[1] + ")"), plan);
            assertNoUselessRuntimeFilterPlacement(plan);
        }

        // a null-safe filter on the preserved side still reaches both inputs: the preserved column passes through
        // unchanged, and the partners it drops only match preserved rows the filter drops as well
        String plan = getVerboseExplain("select x.v1, x.v4 from (select v1, v4 from t0 left join [shuffle] t1"
                + " on v4 = v1) x join [broadcast] t2 on x.v1 <=> t2.v7");
        String probes = String.join("\n", nullSafeFilterProbes(plan));
        assertTrue(probes.contains("probe_expr = (1: v1)") && probes.contains("probe_expr = (4: v4)"), plan);
    }

    // the scan of the table, the last node of its fragment
    private static String scanOfTable(String verbosePlan, String table) {
        int start = verbosePlan.indexOf("table: " + table + ", rollup: ");
        assertTrue(start >= 0, verbosePlan);
        return verbosePlan.substring(start).split("PLAN FRAGMENT")[0];
    }

    /**
     * ASSERT NUMBER OF ROWS outputs a row of NULLs for an empty input. A null-safe filter below it used to drop the only
     * row of the scalar subquery and thereby turn the subquery into NULL, which `<=>` then matched.
     */
    @Test
    public void testNullSafeRuntimeFilterStaysAboveAssertNumRows() throws Exception {
        String sql = "select count(*) from t0 where (select v4 from t1) %s (select max(v7) from t2)";
        String plan = getVerboseExplain(String.format(sql, "<=>"));
        assertContains(plan, "ASSERT NUMBER OF ROWS", "] <=> [", "build runtime filters:");
        assertTrue(!scanOfTable(plan, "t1").contains("probe_expr"), plan);
        assertNoUselessRuntimeFilterPlacement(plan);

        // a filter that rejects NULL drops the made-up row again, so it still reaches the scan
        plan = getVerboseExplain(String.format(sql, "="));
        assertContains(plan, "ASSERT NUMBER OF ROWS", "] = [", "build runtime filters:");
        assertTrue(scanOfTable(plan, "t1").contains("probe_expr"), plan);
    }

    // Probe placements, one line each, of the TopN filter the aggregation builds on `column`; null when it builds none.
    private static List<String> aggTopNFilterProbes(String verbosePlan, String column) {
        Matcher build = Pattern.compile("filter_id = (\\d+), build_expr = \\(<slot \\d+> \\d+: " + column + "\\)")
                .matcher(verbosePlan);
        if (!build.find()) {
            return null;
        }
        String probe = "filter_id = " + build.group(1) + ", probe_expr = ";
        return Arrays.stream(verbosePlan.split("\n")).filter(line -> line.contains(probe)).collect(Collectors.toList());
    }

    private static boolean probesColumn(List<String> probes, String column) {
        String probe = ".*probe_expr = \\(\\d+: " + column + "\\).*";
        return probes != null && probes.stream().anyMatch(line -> line.matches(probe));
    }

    /**
     * A NULLS FIRST TopN puts the null group of an outer join's null-supplying column ahead of every value, so the TopN
     * filter the aggregation builds must not be pushed into the join's inputs: on the preserved side it drops the
     * unmatched rows that make up the null group, on the null-supplying side it turns matched rows into null ones.
     */
    @Test
    public void testNullsFirstTopNRuntimeFilterStaysOffNullSupplyingSideOfOuterJoin() throws Exception {
        starRocksAssert.withTable("CREATE TABLE topn_rf_o (id BIGINT NOT NULL) DUPLICATE KEY(id) "
                + "DISTRIBUTED BY HASH(id) BUCKETS 4 PROPERTIES('replication_num'='1')");
        starRocksAssert.withTable("CREATE TABLE topn_rf_i (p1 BIGINT) DUPLICATE KEY(p1) "
                + "DISTRIBUTED BY HASH(p1) BUCKETS 4 PROPERTIES('replication_num'='1')");
        for (String name : new String[] {"topn_rf_o", "topn_rf_i"}) {
            setTableStatistics((OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable("test", name),
                    100000);
        }
        boolean runningUnitTest = FeConstants.runningUnitTest;
        FeConstants.runningUnitTest = true;
        try {
            String join = "select p1, count(*) from topn_rf_o left join [broadcast] topn_rf_i on id = p1 group by p1 ";
            // the filter is built, and reaches the preserved side, when NULLS LAST keeps the null group behind the
            // values it lets through
            String plan = getVerboseExplain(join + "order by p1 nulls last limit 3");
            assertTrue(probesColumn(aggTopNFilterProbes(plan, "p1"), "id"), plan);

            for (String order : new String[] {"p1", "p1 asc nulls first", "p1 desc nulls first"}) {
                plan = getVerboseExplain(join + "order by " + order + " limit 3");
                List<String> probes = aggTopNFilterProbes(plan, "p1");
                assertTrue(probes == null || probes.isEmpty(), plan);
            }

            // a column of the preserved side is not changed by the join, so its filter is still pushed down
            plan = getVerboseExplain("select id, count(*) from topn_rf_o left join [broadcast] topn_rf_i on id = p1"
                    + " group by id order by id limit 3");
            assertTrue(probesColumn(aggTopNFilterProbes(plan, "id"), "id"), plan);
        } finally {
            FeConstants.runningUnitTest = runningUnitTest;
        }
    }
}
