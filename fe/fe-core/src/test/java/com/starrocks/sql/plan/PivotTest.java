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

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class PivotTest extends PlanTestBase {

    @Test
    public void testSubqueryPivot() throws Exception {
        String sql = "select * from (select t1b, t1c, t1d, t1g, t1a from test_all_type_not_null) t"
                + " pivot (sum(t1g) for t1a in ('a', 'b'))";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  2:AGGREGATE (update finalize)\n"
                + "  |  output: sum(11: case), sum(12: case)\n"
                + "  |  group by: 2: t1b, 3: t1c, 4: t1d");
    }

    @Test
    public void testSubqueryInMeasurePlannedOnce() throws Exception {
        // RB-1380: every pivot value gets agg(CASE WHEN ... THEN <measure argument> END). A subquery in the argument
        // must be planned once, not once per pivot value.
        String sql = "select * from (select v1, v2, v3 from t0) t pivot (" +
                "sum((v2 not in (select v4 from t1)) = (v3 not in (select v5 from t1))) " +
                "for v1 in (1, 2, 3, 4))";
        String plan = getFragmentPlan(sql);
        Assertions.assertEquals(2, plan.split("TABLE: t1", -1).length - 1, plan);
        Assertions.assertEquals(1, plan.split("TABLE: t0", -1).length - 1, plan);
        assertContains(plan, "output: sum(");
    }
<<<<<<< HEAD
=======

    @Test
    public void testPivotGroupsByVisibleColumnsOnly() throws Exception {
        // RB-1425: the implicit grouping columns of PIVOT included the hidden columns of the table: the virtual
        // _row_id_ & co. put every row into its own group, and the columns of a synchronous MV are not in the base
        // index the scan reads ("invalid field name: mv_sum_v").
        starRocksAssert.withTable("CREATE TABLE pivot_sync_mv (k int, g varchar(10), c varchar(10), v int) " +
                "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 3 PROPERTIES ('replication_num' = '1')");
        try {
            starRocksAssert.withMaterializedView(
                    "create materialized view pivot_sync_mv_sum as select g, sum(v) from pivot_sync_mv group by g");
            String plan = getFragmentPlan("select * from pivot_sync_mv pivot (sum(v) for c in ('a', 'b'))");
            assertContains(plan, "group by: 1: k, 2: g\n");
            assertNotContains(plan, "mv_sum");
        } finally {
            starRocksAssert.dropTable("pivot_sync_mv");
        }
    }

    @Test
    public void testPivotSkipsGeneratedPartitionColumn() throws Exception {
        // RB-1425: an expression partition adds a hidden __generated_partition_column_*, which SELECT * leaves out.
        // Grouping by it split the rows of different months although dt is the FOR column.
        starRocksAssert.withTable("CREATE TABLE pivot_expr_part (k int, dt date, c varchar(10), v int) " +
                "DUPLICATE KEY(k) PARTITION BY (k, date_trunc('month', dt)) DISTRIBUTED BY HASH(k) BUCKETS 3 " +
                "PROPERTIES ('replication_num' = '1')");
        try {
            String plan = getFragmentPlan("select * from pivot_expr_part pivot (sum(v) for dt in " +
                    "('2024-01-05', '2024-02-07'))");
            assertContains(plan, "group by: 1: k, 3: c\n");
            assertNotContains(plan, "__generated_partition_column");
        } finally {
            starRocksAssert.dropTable("pivot_expr_part");
        }
    }

    @Test
    public void testPivotKeepsDistinctAndOtherArguments() throws Exception {
        // The measure was rebuilt from its name and first argument only, so count(DISTINCT v1) became
        // count(v1) and the 0.5 of percentile_approx was lost
        String plan = getFragmentPlan("select * from (select v1, v2 from t0) t " +
                "pivot (count(distinct v1) for v2 in (1, 2))");
        assertContains(plan, "multi_distinct_count(if(2: v2 = 1, 1: v1, NULL))");
        plan = getFragmentPlan("select * from (select v1, v2 from t0) t pivot (sum(distinct v1) for v2 in (1, 2))");
        assertContains(plan, "multi_distinct_sum(if(2: v2 = 1, 1: v1, NULL))");
        plan = getFragmentPlan("select * from (select v1, v2 from t0) t pivot (count(v1) for v2 in (1, 2))");
        assertNotContains(plan, "distinct");
        plan = getFragmentPlan("select * from (select v1, v2 from t0) t " +
                "pivot (percentile_approx(v1, 0.9) for v2 in (1, 2))");
        assertContains(plan, "percentile_approx(");
        assertContains(plan, "0.9");
        // the ORDER BY keys of a measure are not arguments, and the ORDER BY is kept
        plan = getFragmentPlan("select * from (select v1, v2, v3 from t0) t " +
                "pivot (array_agg(v1 order by v3 desc) for v2 in (1, 2))");
        assertContains(plan, "array_agg(if(2: v2 = 1, 1: v1, NULL), 3: v3)");
        plan = getFragmentPlan("select * from (select v1, v2, v3 from t0) t " +
                "pivot (group_concat(v1 order by v3 separator '-') for v2 in (1, 2))");
        assertContains(plan, "group_concat(CAST(4: case AS VARCHAR), '-', 3: v3)");
        Exception e = Assertions.assertThrows(Exception.class, () -> getFragmentPlan(
                "select * from (select v1, v2, v3 from t0) t pivot (max_by(v1, v3) for v2 in (1, 2))"));
        assertContains(e.getMessage(), "supports a column only in its first argument");
    }
>>>>>>> 4beb6a5 ([BugFix] Keep DISTINCT and constant arguments of a PIVOT measure (#86502))
}
