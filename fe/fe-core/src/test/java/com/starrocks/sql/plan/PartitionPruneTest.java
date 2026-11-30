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

import com.starrocks.catalog.ExpressionRangePartitionInfo;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PartitionInfo;
import com.starrocks.common.FeConstants;
import com.starrocks.common.Pair;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.OptimizerFactory;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.operator.logical.LogicalScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.StatisticsCalculator;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertTrue;

public class PartitionPruneTest extends PlanTestBase {
    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        FeConstants.runningUnitTest = true;
        starRocksAssert.withTable("CREATE TABLE `ptest` (\n"
                + "  `k1` int(11) NOT NULL COMMENT \"\",\n"
                + "  `d2` date    NULL COMMENT \"\",\n"
                + "  `v1` int(11) NULL COMMENT \"\",\n"
                + "  `v2` int(11) NULL COMMENT \"\",\n"
                + "  `v3` int(11) NULL COMMENT \"\"\n"
                + ") ENGINE=OLAP\n"
                + "DUPLICATE KEY(`k1`, `d2`)\n"
                + "COMMENT \"OLAP\"\n"
                + "PARTITION BY RANGE(`d2`)\n"
                + "(PARTITION p202001 VALUES [('0000-01-01'), ('2020-01-01')),\n"
                + "PARTITION p202004 VALUES [('2020-01-01'), ('2020-04-01')),\n"
                + "PARTITION p202007 VALUES [('2020-04-01'), ('2020-07-01')),\n"
                + "PARTITION p202012 VALUES [('2020-07-01'), ('2020-12-01')))\n"
                + "DISTRIBUTED BY HASH(`k1`) BUCKETS 10\n"
                + "PROPERTIES (\n"
                + "\"replication_num\" = \"1\",\n"
                + "\"in_memory\" = \"false\"\n"
                + ");");

        starRocksAssert.withTable("CREATE TABLE `ptest_case` (\n"
                + "  `k1` int(11) NOT NULL COMMENT \"\",\n"
                + "  `d2` date    NULL COMMENT \"\",\n"
                + "  `v1` int(11) NULL COMMENT \"\"\n"
                + ") ENGINE=OLAP\n"
                + "DUPLICATE KEY(`k1`, `d2`)\n"
                + "COMMENT \"OLAP\"\n"
                + "PARTITION BY RANGE(`d2`)\n"
                + "(PARTITION P202001 VALUES [('0000-01-01'), ('2020-01-01')),\n"
                + "PARTITION P202004 VALUES [('2020-01-01'), ('2020-04-01')),\n"
                + "PARTITION P202007 VALUES [('2020-04-01'), ('2020-07-01')),\n"
                + "PARTITION P202012 VALUES [('2020-07-01'), ('2020-12-01')))\n"
                + "DISTRIBUTED BY HASH(`k1`) BUCKETS 10\n"
                + "PROPERTIES (\n"
                + "\"replication_num\" = \"1\",\n"
                + "\"in_memory\" = \"false\"\n"
                + ");");

        // date_trunc('month', c1)
        starRocksAssert.withTable("CREATE TABLE t_gen_col (" +
                " c1 datetime NOT NULL," +
                " c2 bigint," +
                " c3 DATETIME NULL AS date_trunc('month', c1) " +
                " ) " +
                " DUPLICATE KEY(c1) " +
                " PARTITION BY (c2, c3) " +
                " PROPERTIES('replication_num'='1')");
        starRocksAssert.ddl("ALTER TABLE t_gen_col ADD PARTITION p1_202401 VALUES IN (('1', '2024-01-01'))");
        starRocksAssert.ddl("ALTER TABLE t_gen_col ADD PARTITION p1_202402 VALUES IN (('1', '2024-02-01'))");
        starRocksAssert.ddl("ALTER TABLE t_gen_col ADD PARTITION p1_202403 VALUES IN (('1', '2024-03-01'))");
        starRocksAssert.ddl("ALTER TABLE t_gen_col ADD PARTITION p2_202401 VALUES IN (('2', '2024-01-01'))");
        starRocksAssert.ddl("ALTER TABLE t_gen_col ADD PARTITION p2_202402 VALUES IN (('2', '2024-02-01'))");
        starRocksAssert.ddl("ALTER TABLE t_gen_col ADD PARTITION p2_202403 VALUES IN (('2', '2024-03-01'))");

        // date_trunc('month', hours_add(date_trunc('day', hours_sub(c1, 8)), 8))
        starRocksAssert.withTable("CREATE TABLE t_gen_col2 (" +
                " c1 datetime NOT NULL," +
                " c2 bigint," +
                " c3 DATETIME NULL AS date_trunc('month', hours_add(date_trunc('day', hours_sub(c1, 8)), 8)) " +
                " ) " +
                " DUPLICATE KEY(c1) " +
                " PARTITION BY (c2, c3) " +
                " PROPERTIES('replication_num'='1')");
        starRocksAssert.ddl("ALTER TABLE t_gen_col2 ADD PARTITION p1_202401 VALUES IN (('1', '2024-01-01'))");
        starRocksAssert.ddl("ALTER TABLE t_gen_col2 ADD PARTITION p1_202402 VALUES IN (('1', '2024-02-01'))");
        starRocksAssert.ddl("ALTER TABLE t_gen_col2 ADD PARTITION p1_202403 VALUES IN (('1', '2024-03-01'))");
        starRocksAssert.ddl("ALTER TABLE t_gen_col2 ADD PARTITION p2_202401 VALUES IN (('2', '2024-01-01'))");
        starRocksAssert.ddl("ALTER TABLE t_gen_col2 ADD PARTITION p2_202402 VALUES IN (('2', '2024-02-01'))");
        starRocksAssert.ddl("ALTER TABLE t_gen_col2 ADD PARTITION p2_202403 VALUES IN (('2', '2024-03-01'))");

        starRocksAssert.withTable("CREATE TABLE t_bool_partition (" +
                " c1 datetime NOT NULL, " +
                " c2 boolean" +
                " ) " +
                " PARTITION BY (c1, c2) " +
                " PROPERTIES('replication_num'='1')");

        // year(c1)
        starRocksAssert.withTable("CREATE TABLE t_gen_col_1 (" +
                " c1 datetime NOT NULL," +
                " c2 bigint," +
                " c3 tinyint NULL AS month(c1) " +
                " ) " +
                " DUPLICATE KEY(c1) " +
                " PARTITION BY (c2, c3) " +
                " PROPERTIES('replication_num'='1')");
        starRocksAssert.ddl("ALTER TABLE t_gen_col_1 ADD PARTITION p1_01 VALUES IN (('1', '1'))");
        starRocksAssert.getCtx().getSessionVariable().setEnableRewriteSimpleAggToMetaScan(false);
    }

    @Test
    public void testPredicatePrune1() throws Exception {
        String sql = getFragmentPlan("select * from ptest where d2 >= '2020-01-01';");
        assertTrue(sql.contains("     TABLE: ptest\n"
                + "     PREAGGREGATION: ON\n"
                + "     partitions=3/4\n"
                + "     rollup: ptest"));
    }

    @Test
    public void testPredicatePrune2() throws Exception {
        String sql = getFragmentPlan("select * from ptest where d2 > '2020-01-01';");
        assertTrue(sql.contains("TABLE: ptest\n" +
                "     PREAGGREGATION: ON\n" +
                "     PREDICATES: 2: d2 > '2020-01-01'\n" +
                "     partitions=3/4\n" +
                "     rollup: ptest"));
    }

    @Test
    public void testPredicatePrune3() throws Exception {
        String sql = getFragmentPlan("select * from ptest where d2 >= '2020-01-01' and d2 <= '2020-07-01';");
        assertTrue(sql.contains("TABLE: ptest\n"
                + "     PREAGGREGATION: ON\n"
                + "     PREDICATES: 2: d2 <= '2020-07-01'\n"
                + "     partitions=3/4\n"
                + "     rollup: ptest"));
    }

    @Test
    public void testPredicatePrune4() throws Exception {
        String sql = getFragmentPlan("select * from ptest where d2 >= '2020-01-01' and d2 < '2020-07-01';");
        assertTrue(sql.contains("     TABLE: ptest\n"
                + "     PREAGGREGATION: ON\n"
                + "     partitions=2/4\n"
                + "     rollup: ptest"));
    }

    @Test
    public void testPredicatePrune5() throws Exception {
        String sql = getFragmentPlan("select * from ptest where d2 = '2020-08-01' and d2 < '2020-07-01';");
        assertTrue(sql.contains("  0:EMPTYSET\n"));
    }

    @Test
    public void testPredicatePrune6() throws Exception {
        String sql = getFragmentPlan("select * from ptest where d2 = '2020-08-01' and d2 = '2020-09-01';");
        assertTrue(sql.contains("  0:EMPTYSET\n"));
    }

    @Test
    public void testPredicateEqPrune() throws Exception {
        String sql = getFragmentPlan("select * from ptest where d2 = '2020-07-01'");
        assertTrue(sql.contains("  0:OlapScanNode\n" +
                "     TABLE: ptest\n" +
                "     PREAGGREGATION: ON\n" +
                "     PREDICATES: 2: d2 = '2020-07-01'\n" +
                "     partitions=1/4\n" +
                "     rollup: ptest"));
    }

    @Test
    public void testPruneNullPredicate() throws Exception {
        String sql = "select * from ptest where (cast(d2 as int) / null) is null";
        String plan = getFragmentPlan(sql);
        assertCContains(plan, "partitions=4/4");

        sql = "select * from ptest where (cast(d2 as int) * null) <=> null";
        plan = getFragmentPlan(sql);
        assertCContains(plan, "partitions=4/4");

        sql = "select * from ptest where d2 is null;";
        plan = getFragmentPlan(sql);
        assertCContains(plan, "partitions=1/4");
    }

    @Test
    public void testPruneIsNullOnLeadingColumnKeepsItsPartition() throws Exception {
        // A NULL sorts below every value of its own column, so (NULL, 100) lives in the partition
        // whose lower endpoint is the -infinity sentinel. Looking the key up as (MIN, 100) asks for
        // a partition above it instead -- here there is none, so the scan came back empty.
        starRocksAssert.withTable("CREATE TABLE `t_null_range_lead` (\n" +
                "  `id1` tinyint NULL,\n" +
                "  `id2` tinyint NOT NULL,\n" +
                "  `v` int NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`id1`)\n" +
                "PARTITION BY RANGE(`id1`, `id2`) (\n" +
                "  PARTITION p0 VALUES LESS THAN ('-128', '10'),\n" +
                "  PARTITION p1 VALUES LESS THAN ('-128', '20'))\n" +
                "DISTRIBUTED BY HASH(`v`) BUCKETS 2\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
        starRocksAssert.query("select * from t_null_range_lead where id1 is null and id2 = 100")
                .explainContains("partitions=1/2");
        starRocksAssert.query("select * from t_null_range_lead where id1 is null and id2 > 50")
                .explainContains("partitions=1/2");
        // Without a predicate on the second column nothing narrows it, which is the case that
        // already worked; it must keep working.
        starRocksAssert.query("select * from t_null_range_lead where id1 is null")
                .explainContains("partitions=1/2");
        starRocksAssert.dropTable("t_null_range_lead");
    }

    @Test
    public void testPruneIsNullOnTrailingColumnKeepsItsPartition() throws Exception {
        // Same defect one column in: (5, NULL) sits just below the boundary (5, MIN), so it belongs
        // to the partition that ends there, not to whatever starts there.
        starRocksAssert.withTable("CREATE TABLE `t_null_range_trail` (\n" +
                "  `a` tinyint NOT NULL,\n" +
                "  `b` tinyint NULL,\n" +
                "  `v` int NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`a`)\n" +
                "PARTITION BY RANGE(`a`, `b`) (\n" +
                "  PARTITION p0 VALUES LESS THAN ('5', '-128'))\n" +
                "DISTRIBUTED BY HASH(`v`) BUCKETS 2\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
        starRocksAssert.query("select * from t_null_range_trail where a = 5 and b is null")
                .explainContains("partitions=1/1");
        starRocksAssert.dropTable("t_null_range_trail");
    }

    @Test
    public void testPrunePrefixOnlyKeepsTrailingNullPartition() throws Exception {
        // Nothing constrains b, so (5, NULL) qualifies for `a = 5`. It sorts below (5, MIN) and lives
        // in p0, which ends on that key; the lookup started at (5, MIN) and only kept p1 and p2.
        starRocksAssert.withTable("CREATE TABLE `t_prefix_null_range` (\n" +
                "  `a` tinyint NOT NULL,\n" +
                "  `b` tinyint NULL,\n" +
                "  `v` int NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`a`)\n" +
                "PARTITION BY RANGE(`a`, `b`) (\n" +
                "  PARTITION p0 VALUES LESS THAN ('5', '-128'),\n" +
                "  PARTITION p1 VALUES LESS THAN ('5', '10'),\n" +
                "  PARTITION p2 VALUES LESS THAN ('50', '0'),\n" +
                "  PARTITION p3 VALUES LESS THAN ('60', '0'))\n" +
                "DISTRIBUTED BY HASH(`v`) BUCKETS 2\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
        starRocksAssert.query("select * from t_prefix_null_range where a = 5")
                .explainContains("partitions=3/4");
        starRocksAssert.query("select * from t_prefix_null_range where a in (5, 55)")
                .explainContains("partitions=4/4");
        // An inclusive lower bound fills b with MIN the same way.
        starRocksAssert.query("select * from t_prefix_null_range where a between 5 and 40")
                .explainContains("partitions=3/4");
        // A predicate on b already rules its NULLs out, so p0 stays pruned.
        starRocksAssert.query("select * from t_prefix_null_range where a = 5 and b < 3")
                .explainContains("partitions=1/4");
        starRocksAssert.dropTable("t_prefix_null_range");

        // With b NOT NULL there is nothing below (5, MIN) to keep.
        starRocksAssert.withTable("CREATE TABLE `t_prefix_not_null_range` (\n" +
                "  `a` tinyint NOT NULL,\n" +
                "  `b` tinyint NOT NULL,\n" +
                "  `v` int NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`a`)\n" +
                "PARTITION BY RANGE(`a`, `b`) (\n" +
                "  PARTITION p0 VALUES LESS THAN ('5', '-128'),\n" +
                "  PARTITION p1 VALUES LESS THAN ('5', '10'),\n" +
                "  PARTITION p2 VALUES LESS THAN ('50', '0'),\n" +
                "  PARTITION p3 VALUES LESS THAN ('60', '0'))\n" +
                "DISTRIBUTED BY HASH(`v`) BUCKETS 2\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
        starRocksAssert.query("select * from t_prefix_not_null_range where a = 5")
                .explainContains("partitions=2/4");
        starRocksAssert.dropTable("t_prefix_not_null_range");
    }

    @Test
    public void testInClauseCombineOr_1() throws Exception {
        String plan = getFragmentPlan("select * from ptest where (d2 > '1000-01-01') or (d2 in (null, '2020-01-01'));");
        assertTrue(plan.contains("  0:OlapScanNode\n" +
                "     TABLE: ptest\n" +
                "     PREAGGREGATION: ON\n" +
                "     PREDICATES: (2: d2 > '1000-01-01') OR (2: d2 IN (NULL, '2020-01-01')), 2: d2 > '1000-01-01'\n" +
                "     partitions=4/4\n" +
                "     rollup: ptest"));
    }

    @Test
    public void testInClauseCombineOr_2() throws Exception {
        String plan = getFragmentPlan("select * from ptest where (d2 > '1000-01-01') or (d2 in (null, null));");
        assertTrue(plan.contains("  0:OlapScanNode\n" +
                "     TABLE: ptest\n" +
                "     PREAGGREGATION: ON\n" +
                "     PREDICATES: (2: d2 > '1000-01-01') OR (2: d2 IN (NULL, NULL)), 2: d2 > '1000-01-01'\n" +
                "     partitions=4/4\n" +
                "     rollup: ptest"));
    }

    @Test
    public void testRightCastDatePrune() throws Exception {
        String sql = "select * from ptest where d2 <= '2020-05-01T13:45:57'";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "partitions=3/4");
    }

    @Test
    public void testCastStringWithWhitSpace() throws Exception {
        String sql = "select * from ptest where cast('  111  ' as bigint) = k1";
        String plan = getFragmentPlan(sql);
        assertCContains(plan, "tabletRatio=4/40", "PREDICATES: 1: k1 = 111");

        sql = "select * from ptest where cast('  -111.12  ' as double) = k1";
        plan = getFragmentPlan(sql);
        assertContains(plan, "PREDICATES: CAST(1: k1 AS DOUBLE) = -111.12");

        sql = "select * from ptest where cast('  -111 2  ' as int) = k1";
        plan = getFragmentPlan(sql);
        assertContains(plan, "PREDICATES: 1: k1 = CAST('  -111 2  ' AS INT)");
    }

    @Test
    public void testNullException() throws Exception {
        String sql = "select * from ptest partition(p202007) where d2 is null";
        String plan = getFragmentPlan(sql);
        assertCContains(plan, "partitions=0/4");
    }

    @Test
    public void testPartitionClauseCaseInsensitive() throws Exception {
        String sql = "select * from ptest_case partition(p202007)";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "partitions=1/4");
    }

    private static Pair<ScalarOperator, LogicalScanOperator> buildConjunctAndScan(String sql) throws Exception {
        Pair<String, ExecPlan> pair = UtFrameUtils.getPlanAndFragment(connectContext, sql);
        ExecPlan execPlan = pair.second;
        System.out.println(execPlan.getExplainString(TExplainLevel.NORMAL));
        LogicalScanOperator scanOperator =
                (LogicalScanOperator) execPlan.getLogicalPlan().getRoot().inputAt(0).inputAt(0).inputAt(0).getOp();
        ScalarOperator predicate = execPlan.getPhysicalPlan().getOp().getPredicate();
        return Pair.create(predicate, scanOperator);
    }

    private void testRemovePredicate(String sql, String expected) throws Exception {
        Pair<ScalarOperator, LogicalScanOperator> pair = buildConjunctAndScan(sql);
        StatisticsCalculator calculator = new StatisticsCalculator();
        OptimizerContext context = OptimizerFactory.mockContext(new ColumnRefFactory());
        ScalarOperator newPredicate = calculator.removePartitionPredicate(pair.first, pair.second, context);
        Assertions.assertEquals(expected, newPredicate.toString());
    }

    private void testAssertContains(String sql, String expected) throws Exception {
        Pair<String, ExecPlan> pair = UtFrameUtils.getPlanAndFragment(connectContext, sql);
        ExecPlan execPlan = pair.second;
        String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
        PlanTestBase.assertContains(plan, expected);
    }

    @Test
    public void testGeneratedColumnPrune_RemovePredicate() throws Exception {
        testRemovePredicate("select * from t_gen_col where c1 = '2024-01-01' and c2 > 100", "true");
        testRemovePredicate("select * from t_gen_col where c1 >= '2024-01-01'  and c1 <= '2024-01-03' " +
                "and c2 > 100", "true");
        testRemovePredicate("select * from t_gen_col where c2 in (1, 2,3)", "true");
        testRemovePredicate("select * from t_gen_col where c2 = cast('123' as int)", "true");

        // bool partition column
        testRemovePredicate("select * from t_bool_partition where c2=true", "2: c2");
        testRemovePredicate("select * from t_bool_partition where c2=false", "true");

        // can not be removed
        testRemovePredicate("select * from t_gen_col where c1 = random() and c2 > 100",
                "cast(1: c1 as double) = random(1)");
        testRemovePredicate("select * from t_gen_col where c2 + 100 > c1 + 1",
                "cast(add(2: c2, 100) as double) > add(cast(1: c1 as double), 1)");
    }

    @Test
    public void testGeneratedColumnPrune_RemovePredicate2() throws Exception {
        testAssertContains("select * from t_gen_col2 where c1 >= '2024-02-02' ", "partitions=4/6");
        testAssertContains("select * from t_gen_col2 where c1 = '2024-02-02' ", "partitions=2/6");
        testAssertContains("select * from t_gen_col2 where c1 = '2024-02-02' and c2 > 100", "partitions=0/6");
        testAssertContains("select * from t_gen_col2 where c1 >= '2024-02-02'  and c1 <= '2024-02-03' " +
                "and c2 > 100", "partitions=0/6");
        testAssertContains("select * from t_gen_col2 where c2 in (1, 2,3)", "partitions=6/6");
        testAssertContains("select * from t_gen_col2 where c2 = cast('123' as int)", "partitions=0/6");

        // can not be removed
        testAssertContains("select * from t_gen_col2 where c1 = random() and c2 > 100",
                "partitions=0/6");
        testAssertContains("select * from t_gen_col2 where c2 + 100 > c1 + 1",
                "partitions=6/6");
    }

    @Test
    public void testGeneratedColumnPrune() throws Exception {
        // c2
        starRocksAssert.query("select count(*) from t_gen_col where c2 = 1 ")
                .explainContains("partitions=3/6");

        // c1
        starRocksAssert.query("select count(*) from t_gen_col where c1 = '2024-01-01' ")
                .explainContains("partitions=2/6");
        starRocksAssert.query("select count(*) from t_gen_col where c1 = '2024-02-01' ")
                .explainContains("partitions=2/6");
        starRocksAssert.query("select count(*) from t_gen_col where c1 < '2024-02-01' ")
                .explainContains("partitions=4/6");
        starRocksAssert.query("select count(*) from t_gen_col where c1 <= '2024-02-01' ")
                .explainContains("partitions=4/6");
        starRocksAssert.query("select count(*) from t_gen_col where c1 > '2024-02-01' ")
                .explainContains("partitions=4/6");
        starRocksAssert.query("select count(*) from t_gen_col where c1 >= '2024-02-01' ")
                .explainContains("partitions=4/6");
        starRocksAssert.query("select count(*) from t_gen_col where c1 in ('2024-02-01') ")
                .explainContains("partitions=2/6");
        starRocksAssert.query("select count(*) from t_gen_col where c1 in ('2024-02-01', '2024-01-01') ")
                .explainContains("partitions=4/6");
        starRocksAssert.query("select count(*) from t_gen_col where c1 in ('2027-01-01') ")
                .explainContains("partitions=0/6");

        // c1 not supported
        starRocksAssert.query("select count(*) from t_gen_col where c1 != '2024-02-01' ")
                .explainContains("partitions=6/6");
        starRocksAssert.query("select count(*) from t_gen_col where c1 = c2 ")
                .explainContains("partitions=6/6");
        starRocksAssert.query("select count(*) from t_gen_col where date_trunc('year', c1) = '2024-02-01' ")
                .explainContains("partitions=6/6");
        starRocksAssert.query("select count(*) from t_gen_col where date_trunc('year', c1) = '2024-02-01' ")
                .explainContains("partitions=6/6");

        // compound
        starRocksAssert.query("select count(*) from t_gen_col where c1 >= '2024-02-01' and c1 <= '2024-03-01' ")
                .explainContains("partitions=4/6");
        starRocksAssert.query("select count(*) from t_gen_col where c1 >= '2024-02-01' and c1 = '2027-03-01' ")
                .explainContains("partitions=0/6");
        starRocksAssert.query("select count(*) from t_gen_col where c1 = '2024-02-01' or c1 = '2024-03-01' ")
                .explainContains("partitions=4/6");
        starRocksAssert.query("select count(*) from t_gen_col where c1 = '2024-02-01' or c1 = '2027-03-01' ")
                .explainContains("partitions=2/6");

        // c1 && c2
        starRocksAssert.query("select * from t_gen_col where c1 = '2024-01-01' and c2 = 1 ")
                .explainContains("partitions=1/6");

        // non-monotonic function
        starRocksAssert.query("select count(*) from t_gen_col_1 where c1 = '2024-01-01' ")
                .explainContains("partitions=1/1");
    }

    @Test
    public void testGeneratedColumnPruneKeepsNullPartition() throws Exception {
        // from_unixtime is not defined for every bigint: from_unixtime(-1) is NULL, so a row with c1 = -1
        // lands in the NULL partition while still satisfying a predicate such as c1 < 1700000000. The
        // predicate deduced on the generated column says nothing about that partition, so it must not
        // prune it away.
        starRocksAssert.withTable("CREATE TABLE t_gen_col_null (" +
                " c1 bigint NOT NULL," +
                " c2 bigint," +
                " c3 varchar(64) NULL AS from_unixtime(c1) " +
                " ) " +
                " DUPLICATE KEY(c1) " +
                " PARTITION BY (c3) " +
                " PROPERTIES('replication_num'='1')");
        starRocksAssert.ddl("ALTER TABLE t_gen_col_null ADD PARTITION p202401 VALUES IN ('2024-01-01 00:00:00')");
        starRocksAssert.ddl("ALTER TABLE t_gen_col_null ADD PARTITION p202402 VALUES IN ('2024-02-01 00:00:00')");
        starRocksAssert.ddl("ALTER TABLE t_gen_col_null ADD PARTITION pnull VALUES IN (NULL)");

        // the deduced predicate matches no partition value, the NULL partition is still kept
        starRocksAssert.query("select count(*) from t_gen_col_null where c1 > 1707000000 ")
                .explainContains("partitions=1/3");
        starRocksAssert.query("select count(*) from t_gen_col_null where c1 < 1700000000 ")
                .explainContains("partitions=1/3");
        starRocksAssert.query("select count(*) from t_gen_col_null where c1 in (1706000000) ")
                .explainContains("partitions=1/3");
        // the deduced predicate still prunes the partitions it does describe
        starRocksAssert.query("select count(*) from t_gen_col_null where c1 > 1706000000 ")
                .explainContains("partitions=2/3");

        // a predicate written on the partition column itself is not a deduction: NULL is not greater
        // than any value, so the NULL partition is pruned exactly as before
        starRocksAssert.query("select count(*) from t_gen_col_null where c3 > '2024-01-23 00:00:00' ")
                .explainContains("partitions=1/3");
        starRocksAssert.query("select count(*) from t_gen_col_null where c3 is null ")
                .explainContains("partitions=1/3");
    }

    @Test
    public void testUnpaddedDatetimeLiteralPrunesRange() throws Exception {
        starRocksAssert.withTable("CREATE TABLE `t_unpadded_dt` (\n" +
                "    `dt` datetime NOT NULL,\n" +
                "    `id` int(11) NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`dt`, `id`)\n" +
                "PARTITION BY RANGE(`dt`)(\n" +
                "    PARTITION p1 VALUES [('2026-09-26 00:00:00'), ('2026-09-27 00:00:00')),\n" +
                "    PARTITION p2 VALUES [('2026-09-27 00:00:00'), ('2026-09-28 00:00:00')),\n" +
                "    PARTITION p3 VALUES [('2026-09-28 00:00:00'), ('2026-09-29 00:00:00'))\n" +
                ")\n" +
                "DISTRIBUTED BY HASH(`id`) BUCKETS 1\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
        String plan = getFragmentPlan(
                "select id from t_unpadded_dt where dt >= '2026-9-27 0:0:0' and dt < '2026-9-27 23:59:59'");
        assertContains(plan, "partitions=1/3");
        Assertions.assertFalse(plan.contains("CAST('2026-9-27 0:0:0' AS DATETIME)"), plan);
    }

    @Test
<<<<<<< HEAD
=======
    public void testNanosecondDatetimeLiteralPrunesPartitions() throws Exception {
        for (String partitionExpr : new String[] {"RANGE(dt)", "date_trunc('hour', dt)"}) {
            String table = partitionExpr.startsWith("RANGE") ? "t_nano_range" : "t_nano_trunc";
            starRocksAssert.withTable("CREATE TABLE " + table + " (dt DATETIME NOT NULL, id INT) " +
                    "DUPLICATE KEY(dt, id) PARTITION BY " + partitionExpr + " (" +
                    "START ('2026-11-18 17:00:00') END ('2026-11-18 20:00:00') EVERY (INTERVAL 1 HOUR)) " +
                    "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
            for (String fraction : new String[] {"2638326", "26383261", "263832618", "263832000"}) {
                String literal = "'2026-11-18 18:17:00." + fraction + "'";
                String plan = getFragmentPlan("select max(dt) from " + table + " where dt >= " + literal);
                assertContains(plan, "partitions=2/3", "dt >= '2026-11-18 18:17:00.263832'");
                Assertions.assertFalse(plan.contains("CAST("), plan);
                starRocksAssert.query("select id from " + table + " where dt = " + literal)
                        .explainContains("partitions=1/3");
            }
            starRocksAssert.query("select id from " + table +
                            " where dt >= CAST('2026-11-18 18:17:00.263832618' AS DATETIME)")
                    .explainContains("partitions=2/3");
            starRocksAssert.query("select id from " + table +
                            " where dt between '2026-11-18 18:17:00.263832618' and '2026-11-18 18:50:00.999999999'")
                    .explainContains("partitions=1/3");
            starRocksAssert.query("select id from " + table + " where dt < '2026-11-18 18:00:00.000000999'")
                    .explainContains("partitions=1/3");
        }
    }

    @Test
    public void testDbgDstGuard() throws Exception {
        starRocksAssert.withTable("CREATE TABLE `dst_t` (\n" +
                "    `dt` bigint NOT NULL,\n" +
                "    `id` int(11) NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`dt`, `id`)\n" +
                "PARTITION BY RANGE(from_unixtime(dt))(\n" +
                " START (\"2021-01-01\") END (\"2021-01-10\") EVERY (INTERVAL 1 DAY)\n" +
                ")\n" +
                "DISTRIBUTED BY HASH(`id`) BUCKETS 1\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
        String saved = connectContext.getSessionVariable().getTimeZone();
        try {
            for (String tz : new String[] {"UTC", "Asia/Shanghai", "America/New_York", "Europe/London"}) {
                connectContext.getSessionVariable().setTimeZone(tz);
                String plan = getFragmentPlan("select id from dst_t where dt < 1609689600");
                String parts = "?";
                for (String line : plan.split("\n")) {
                    if (line.contains("partitions=")) {
                        parts = line.trim();
                    }
                }
                System.err.println("DSTG " + tz + " ==> " + parts);
            }
        } finally {
            connectContext.getSessionVariable().setTimeZone(saved);
        }
    }

    @Test
    public void testRangeExprPrunePinnedTimeZone() throws Exception {
        // from_unixtime(ts, format, time_zone) pins the rendering, so the partition values -- and the
        // order the mapping relies on -- no longer follow the session. A rollback in the SESSION zone
        // then costs nothing, because the expression never renders in it.
        starRocksAssert.withTable("CREATE TABLE `t_pinned_utc` (\n" +
                "    `dt` bigint NOT NULL,\n" +
                "    `id` int(11) NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`dt`, `id`)\n" +
                "PARTITION BY RANGE(from_unixtime(dt, '%Y-%m-%d', 'UTC'))(\n" +
                " START (\"2021-11-01\") END (\"2021-11-10\") EVERY (INTERVAL 1 DAY)\n" +
                ")\n" +
                "DISTRIBUTED BY HASH(`id`) BUCKETS 1\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
        // the same table with the zone left to the session, for contrast
        starRocksAssert.withTable("CREATE TABLE `t_session_tz` (\n" +
                "    `dt` bigint NOT NULL,\n" +
                "    `id` int(11) NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`dt`, `id`)\n" +
                "PARTITION BY RANGE(from_unixtime(dt))(\n" +
                " START (\"2021-11-01\") END (\"2021-11-10\") EVERY (INTERVAL 1 DAY)\n" +
                ")\n" +
                "DISTRIBUTED BY HASH(`id`) BUCKETS 1\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");

        String saved = connectContext.getSessionVariable().getTimeZone();
        try {
            connectContext.getSessionVariable().setTimeZone("America/New_York");
            // 1636264800 is inside New_York's rollback window. The session-zone table has to decline;
            // the pinned-UTC one is unaffected and prunes.
            starRocksAssert.query("select id from t_session_tz where dt < 1636264800")
                    .explainContains("partitions=9/9");
            starRocksAssert.query("select id from t_pinned_utc where dt < 1636264800")
                    .explainContains("partitions=7/9");
        } finally {
            connectContext.getSessionVariable().setTimeZone(saved);
        }

        // A zone pinned to one that rolls back is still checked against the window.
        starRocksAssert.withTable("CREATE TABLE `t_pinned_ny` (\n" +
                "    `dt` bigint NOT NULL,\n" +
                "    `id` int(11) NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`dt`, `id`)\n" +
                "PARTITION BY RANGE(from_unixtime(dt, '%Y-%m-%d', 'America/New_York'))(\n" +
                " START (\"2021-11-01\") END (\"2021-11-10\") EVERY (INTERVAL 1 DAY)\n" +
                ")\n" +
                "DISTRIBUTED BY HASH(`id`) BUCKETS 1\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
        starRocksAssert.query("select id from t_pinned_ny where dt < 1636264800")
                .explainContains("partitions=9/9");

        // A format that does not lay the fields out biggest-first is not monotonic whatever the zone
        // says -- the three-argument form used to skip that check entirely.
        starRocksAssert.withTable("CREATE TABLE `t_pinned_scrambled` (\n" +
                "    `dt` bigint NOT NULL,\n" +
                "    `id` int(11) NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`dt`, `id`)\n" +
                "PARTITION BY RANGE(from_unixtime(dt, '%m-%Y-%d', 'UTC'))(\n" +
                " START (\"2021-11-01\") END (\"2021-11-10\") EVERY (INTERVAL 1 DAY)\n" +
                ")\n" +
                "DISTRIBUTED BY HASH(`id`) BUCKETS 1\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
        starRocksAssert.query("select id from t_pinned_scrambled where dt < 1635811200")
                .explainContains("partitions=9/9");

        // The format and the zone have to be spelled out: a partition value must be computable at
        // load time, and the checks that license pruning can only read a literal.
        for (String bad : new String[] {
                "from_unixtime(dt, '')",
                "from_unixtime(dt, '%Y-%m-%d', '')",
                "from_unixtime(dt, concat('%Y', '-%m-%d'))"}) {
            Assertions.assertThrows(Exception.class, () -> starRocksAssert.withTable(
                    "CREATE TABLE `t_bad_" + Math.abs(bad.hashCode()) + "` (\n" +
                            "    `dt` bigint NOT NULL,\n" +
                            "    `id` int(11) NULL\n" +
                            ") ENGINE=OLAP\n" +
                            "DUPLICATE KEY(`dt`, `id`)\n" +
                            "PARTITION BY RANGE(" + bad + ")(\n" +
                            " START (\"2021-11-01\") END (\"2021-11-03\") EVERY (INTERVAL 1 DAY)\n" +
                            ")\n" +
                            "DISTRIBUTED BY HASH(`id`) BUCKETS 1\n" +
                            "PROPERTIES (\"replication_num\" = \"1\");"), bad);
        }
    }

    @Test
    public void testGeneratedColumnPruneSkipsReversedExpression() throws Exception {
        // A partition expression that runs *backwards* from its column (100 - c1, datediff(const, c1))
        // still passes isMonotonicFunction(), because that check only asks whether the function
        // preserves order -- not in which direction. Rewriting `c1 < 20` to `c2 < 80` then keeps the
        // wrong side of the partition list and silently drops rows, so those expressions must not be
        // rewritten at all.
        starRocksAssert.withTable("CREATE TABLE t_reversed (c1 int NOT NULL, c2 bigint NULL AS (100 - c1))"
                + " DUPLICATE KEY(c1) PARTITION BY (c2) PROPERTIES('replication_num'='1')");
        starRocksAssert.ddl("ALTER TABLE t_reversed ADD PARTITION z0 VALUES IN ('90')");
        starRocksAssert.ddl("ALTER TABLE t_reversed ADD PARTITION z1 VALUES IN ('80')");
        starRocksAssert.ddl("ALTER TABLE t_reversed ADD PARTITION z2 VALUES IN ('70')");

        starRocksAssert.withTable("CREATE TABLE t_days_until (c1 datetime NOT NULL,"
                + " c2 int NULL AS (datediff('2021-01-10', c1)))"
                + " DUPLICATE KEY(c1) PARTITION BY (c2) PROPERTIES('replication_num'='1')");
        starRocksAssert.ddl("ALTER TABLE t_days_until ADD PARTITION z0 VALUES IN ('9')");
        starRocksAssert.ddl("ALTER TABLE t_days_until ADD PARTITION z1 VALUES IN ('7')");
        starRocksAssert.ddl("ALTER TABLE t_days_until ADD PARTITION z2 VALUES IN ('5')");

        // The column sits in the leading argument, so the expression still grows with it: prunable.
        starRocksAssert.withTable("CREATE TABLE t_minus_const (c1 int NOT NULL, c2 bigint NULL AS (c1 - 7))"
                + " DUPLICATE KEY(c1) PARTITION BY (c2) PROPERTIES('replication_num'='1')");
        starRocksAssert.ddl("ALTER TABLE t_minus_const ADD PARTITION z0 VALUES IN ('3')");
        starRocksAssert.ddl("ALTER TABLE t_minus_const ADD PARTITION z1 VALUES IN ('13')");
        starRocksAssert.ddl("ALTER TABLE t_minus_const ADD PARTITION z2 VALUES IN ('23')");

        starRocksAssert.withTable("CREATE TABLE t_increasing (c1 int NOT NULL, c2 bigint NULL AS (c1 + 1))"
                + " DUPLICATE KEY(c1) PARTITION BY (c2) PROPERTIES('replication_num'='1')");
        starRocksAssert.ddl("ALTER TABLE t_increasing ADD PARTITION z0 VALUES IN ('11')");
        starRocksAssert.ddl("ALTER TABLE t_increasing ADD PARTITION z1 VALUES IN ('21')");
        starRocksAssert.ddl("ALTER TABLE t_increasing ADD PARTITION z2 VALUES IN ('31')");

        // c1 < 20 covers partitions 90 and 80; c1 > 20 covers 80 and 70. Deducing either way round
        // from a reversed expression would be wrong, so no range predicate may prune here.
        assertContains(getFragmentPlan("select c1 from t_reversed where c1 < 20"), "partitions=3/3");
        assertContains(getFragmentPlan("select c1 from t_reversed where c1 > 20"), "partitions=3/3");
        assertContains(getFragmentPlan("select c1 from t_reversed where c1 <= 20"), "partitions=3/3");
        assertContains(getFragmentPlan("select c1 from t_days_until where c1 < '2021-01-03 00:00:00'"),
                "partitions=3/3");

        // Equality is unaffected: 100 - 10 = 90 is exact whichever way the expression runs.
        assertContains(getFragmentPlan("select c1 from t_reversed where c1 = 10"), "partitions=1/3");

        // No collateral damage: expressions that do grow with the column still prune.
        assertContains(getFragmentPlan("select c1 from t_minus_const where c1 < 20"), "partitions=2/3");
        assertContains(getFragmentPlan("select c1 from t_increasing where c1 < 20"), "partitions=2/3");
    }

    @Test
    public void testGeneratedColumnPruneSkipsArgumentSensitiveExpression() throws Exception {
        // Running backwards is not the only way a monotonic function fails its callers. next_day()
        // is registered monotonic and is monotonic in its date, but its day-of-week argument orders
        // results arbitrarily: 'Friday' sorts before 'Monday' as a string while next_day() sends them
        // the other way. A rewrite that keeps the comparison operator is unsound over that argument
        // just as it is over a decreasing one.
        starRocksAssert.withTable("CREATE TABLE t_next_day (dow varchar(10) NOT NULL,"
                + " p date NULL AS (next_day('2024-01-01 00:00:00', dow)))"
                + " DUPLICATE KEY(dow) PARTITION BY (p) PROPERTIES('replication_num'='1')");
        starRocksAssert.ddl("ALTER TABLE t_next_day ADD PARTITION z0 VALUES IN ('2024-01-07')");
        starRocksAssert.ddl("ALTER TABLE t_next_day ADD PARTITION z1 VALUES IN ('2024-01-08')");
        starRocksAssert.ddl("ALTER TABLE t_next_day ADD PARTITION z2 VALUES IN ('2024-01-02')");
        // 'Monday' < 'Sunday' holds as a string, but next_day('2024-01-01','Monday') is 2024-01-08,
        // which sits ABOVE next_day('2024-01-01','Sunday') = 2024-01-07. Deducing p < '2024-01-07'
        // would drop the partition holding the matching row.
        assertContains(getFragmentPlan("select dow from t_next_day where dow < 'Sunday'"), "partitions=3/3");
        assertContains(getFragmentPlan("select dow from t_next_day where dow = 'Sunday'"), "partitions=1/3");

    }

    @Test
>>>>>>> c6ea578 ([BugFix] Fold nanosecond DATETIME literals for partition pruning (#84929))
    public void testMinMaxPrune_Check() throws Exception {
        starRocksAssert.withTable("create table t5_dup " +
                "(c1 datetime NOT NULL, c2 int) " +
                "duplicate key (c1) " +
                "partition by range(c1) ()" +
                "properties('replication_num'='1')");
        starRocksAssert.ddl("alter table t5_dup add partition p20240101 values less than('2024-01-01') ");
        starRocksAssert.ddl("alter table t5_dup add partition p20240102 values less than('2024-01-02') ");
        starRocksAssert.ddl("alter table t5_dup add partition p20240103 values less than('2024-01-03') ");
        starRocksAssert.ddl("alter table t5_dup add partition p20240104 values less than('2024-01-04') ");
        starRocksAssert.ddl("alter table t5_dup add partition p20240105 values less than('2024-01-05') ");

        // GROUP-BY
        starRocksAssert.query("select min(c1) from t5_dup group by c1 ")
                .explainContains("partitions=5/5");
        // HAVING
        starRocksAssert.query("select c1, min(c1) as m_c1 from t5_dup group by c1 having m_c1 > 1")
                .explainContains("partitions=5/5");
        // COUNT
        starRocksAssert.query("select count(c1) as m_c1 from t5_dup")
                .explainContains("partitions=5/5");
        // WHERE
        starRocksAssert.query("select min(c1) as m_c1 from t5_dup where c2 > 1")
                .explainContains("partitions=5/5");
        // SIMPLE AGG
        starRocksAssert.query("select min(c1-1)+1 from t5_dup")
                .explainContains("partitions=5/5");
        starRocksAssert.query("select min(c1 + c1) from t5_dup")
                .explainContains("partitions=5/5");
        starRocksAssert.query("select min(c1 + c2) from t5_dup")
                .explainContains("partitions=5/5");
        starRocksAssert.query("select min(c2) from t5_dup")
                .explainContains("partitions=5/5");
        starRocksAssert.query("select min(c1), min(c2) from t5_dup")
                .explainContains("partitions=5/5");
    }

    @Test
    public void testMinMaxPrune_NullValuePartition() throws Exception {
        // list partition
        starRocksAssert.withTable("create table t1_list " +
                "(c1 int, c2 int) " +
                "partition by (c1)" +
                "properties('replication_num'='1')");
        starRocksAssert.ddl("alter table t1_list add partition p4 values in ('4')");
        starRocksAssert.ddl("alter table t1_list add partition p3 values in ('3')");
        starRocksAssert.ddl("alter table t1_list add partition p2 values in ('2')");
        starRocksAssert.ddl("alter table t1_list add partition p1 values in ('1')");
        starRocksAssert.ddl("alter table t1_list add partition p0 values in (NULL)");
        {
            OlapTable t1 = (OlapTable) starRocksAssert.getTable("test", "t1_list");
            PartitionInfo partitionInfo = t1.getPartitionInfo();
            Set<Long> nullValuePartitions = partitionInfo.getNullValuePartitions();
            Assertions.assertEquals(1, nullValuePartitions.size());
        }

        // composite partition
        starRocksAssert.withTable("create table t3_composite " +
                "(c1 int, c2 int) " +
                "partition by (c1, c2)" +
                "properties('replication_num'='1')");
        starRocksAssert.ddl("alter table t3_composite add partition p1_1 values in (('1', '1'))");
        starRocksAssert.ddl("alter table t3_composite add partition p1_2 values in (('1', '2'))");
        starRocksAssert.ddl("alter table t3_composite add partition p2_1 values in (('5', '1'))");
        starRocksAssert.ddl("alter table t3_composite add partition p2_2 values in (('5', '2'))");
        {
            OlapTable t3 = (OlapTable) starRocksAssert.getTable("test", "t3_composite");
            PartitionInfo partitionInfo = t3.getPartitionInfo();

            Set<Long> nullValuePartitions = partitionInfo.getNullValuePartitions();
            Assertions.assertEquals(0, nullValuePartitions.size());

            starRocksAssert.ddl("alter table t3_composite add partition pnull values in ((NULL, NULL))");
            Assertions.assertEquals(1, partitionInfo.getNullValuePartitions().size());
        }

        // range
        starRocksAssert.withTable("create table t2_range " +
                "(c1 datetime, c2 int) " +
                "partition by range(c1) ()" +
                "properties('replication_num'='1')");
        starRocksAssert.ddl("alter table t2_range add partition p4 values less than ('2024-01-01')");
        starRocksAssert.ddl("alter table t2_range add partition p3 values less than ('2024-01-02')");
        starRocksAssert.ddl("alter table t2_range add partition p2 values less than ('2024-01-03')");
        starRocksAssert.ddl("alter table t2_range add partition p1 values less than ('2024-01-04')");
        {
            OlapTable t2 = (OlapTable) starRocksAssert.getTable("test", "t2_range");
            PartitionInfo partitionInfo = t2.getPartitionInfo();
            Set<Long> nullValuePartitions = partitionInfo.getNullValuePartitions();
            Assertions.assertEquals(1, nullValuePartitions.size());
        }

        starRocksAssert.dropTable("t1_list");
        starRocksAssert.dropTable("t2_range");
        starRocksAssert.dropTable("t3_composite");
    }

    @Test
    public void testMinMaxPrune_ListValues() throws Exception {
        UtFrameUtils.mockDML();
        // single-item list partition
        starRocksAssert.withTable("create table t1_list " +
                "(c1 int, c2 int) " +
                "partition by (c1)" +
                "properties('replication_num'='1')");
        starRocksAssert.ddl("alter table t1_list add partition p4 values in ('4')");
        starRocksAssert.ddl("alter table t1_list add partition p3 values in ('3')");
        starRocksAssert.ddl("alter table t1_list add partition p2 values in ('2')");
        starRocksAssert.ddl("alter table t1_list add partition p1 values in ('1')");
        starRocksAssert.getCtx().executeSql("insert into t1_list values(1, 1), (2, 2), (3, 3), (4, 4)");

        // LIST-PARTITION: MIN(partition_column)
        starRocksAssert.query("select max(c1) from t1_list")
                .explainContains("     constant exprs: \n         4\n");
        starRocksAssert.query("select min(c1) from t1_list")
                .explainContains("     constant exprs: \n         1\n");
        starRocksAssert.query("select min(c1), max(c1) from t1_list")
                .explainContains("     constant exprs: \n         1 | 4\n");
        starRocksAssert.query("select min(c1)+1, max(c1)-1 from t1_list")
                .explainContains("     constant exprs: \n         1 | 4\n");
        starRocksAssert.query("select min(c1-1)+1, max(c1-1)-1 from t1_list")
                .explainContains("OlapScanNode");

        // multi-values in a list
        starRocksAssert.withTable("create table t1_list_multi_values " +
                "(c1 int, c2 int) " +
                "partition by list(c1) (" +
                " partition p1 values in ('1', '10'), " +
                " partition p2 values in ('2', '9'), " +
                " partition p3 values in ('3', '8'), " +
                " partition p4 values in ('4', '5')" +
                ")" +
                "properties('replication_num'='1')");
        // A partition's values say what its rows may hold, not what they do: p1 may hold only 10, so MIN cannot be
        // read off the definitions. The value ranges interleave, so no partition can be skipped either.
        starRocksAssert.query("select min(c1) from t1_list_multi_values")
                .explainContains("partitions=4/4");
        starRocksAssert.query("select max(c1) from t1_list_multi_values")
                .explainContains("partitions=4/4");
        starRocksAssert.query("select min(c1), max(c1) from t1_list_multi_values")
                .explainContains("partitions=4/4");
        starRocksAssert.query("select min(c1-1)+1, max(c1-1)-1 from t1_list_multi_values")
                .explainContains("OlapScanNode");

        // multi-value partition doesn't support partition prune
        starRocksAssert.query("select * from t1_list_multi_values where c1 not in (10, 2, 8, 5)")
                .explainContains("partitions=4/4");

        starRocksAssert.query("select * from t1_list_multi_values where c1 != 10")
                .explainContains("partitions=4/4");

        // TODO: not supported
        // multi-item list partition
        starRocksAssert.withTable("create table t2_list " +
                "(c1 int, c2 int) " +
                "partition by (c1, c2)" +
                "properties('replication_num'='1')");
        starRocksAssert.ddl("alter table t2_list add partition p4 values in (('4', '4'))");
        starRocksAssert.ddl("alter table t2_list add partition p3 values in (('3', '3'))");
        starRocksAssert.ddl("alter table t2_list add partition p2 values in (('2', '2'))");
        starRocksAssert.ddl("alter table t2_list add partition p1 values in (('1', '2'))");
        starRocksAssert.query("select min(c1)+1, max(c1)-1 from t2_list")
                .explainContains("OlapScanNode");
    }

    @Test
    public void testMinMaxPrune_ListValuesNotAllPresent() throws Exception {
        UtFrameUtils.mockDML();
        // Each partition holds several values and its rows only one of them, so MAX is 5, not p3's 6. The ranges do
        // not interleave, so the extreme partition alone still decides it.
        starRocksAssert.withTable("create table t_list_partial " +
                "(c1 int, c2 int) " +
                "partition by list(c1) (" +
                " partition p1 values in ('1', '2'), " +
                " partition p2 values in ('3', '4'), " +
                " partition p3 values in ('5', '6')" +
                ")" +
                "properties('replication_num'='1')");
        starRocksAssert.getCtx().executeSql("insert into t_list_partial values(1, 1), (3, 3), (5, 5)");
        starRocksAssert.query("select max(c1) from t_list_partial").explainContains("partitions=1/3");
        starRocksAssert.query("select max(c1) from t_list_partial").explainWithout("constant exprs");
        starRocksAssert.query("select min(c1) from t_list_partial").explainContains("partitions=1/3");
        starRocksAssert.query("select min(c1) from t_list_partial").explainWithout("constant exprs");
        starRocksAssert.query("select min(c1), max(c1) from t_list_partial")
                .explainContains("partitions=2/3");

        // p1 reaches the highest value but may hold only 1; p2 can still hold the maximum.
        starRocksAssert.withTable("create table t_list_interleaved " +
                "(c1 int, c2 int) " +
                "partition by list(c1) (" +
                " partition p1 values in ('1', '10'), " +
                " partition p2 values in ('5', '6')" +
                ")" +
                "properties('replication_num'='1')");
        starRocksAssert.getCtx().executeSql("insert into t_list_interleaved values(1, 1), (5, 5)");
        starRocksAssert.query("select max(c1) from t_list_interleaved").explainContains("partitions=2/2");

        // A partition of NULL only never decides MIN or MAX; single-value partitions still fold to constants.
        starRocksAssert.withTable("create table t_list_null_only " +
                "(c1 int, c2 int) " +
                "partition by list(c1) (" +
                " partition pn values in (NULL), " +
                " partition p1 values in ('1'), " +
                " partition p2 values in ('2')" +
                ")" +
                "properties('replication_num'='1')");
        starRocksAssert.getCtx().executeSql("insert into t_list_null_only values(NULL, 0), (1, 1), (2, 2)");
        starRocksAssert.query("select min(c1), max(c1) from t_list_null_only")
                .explainContains("     constant exprs: \n         1 | 2\n");

        // p0 reaches 7 but may hold only NULL, so MAX cannot be 7 by definition and p1 must be read too.
        starRocksAssert.withTable("create table t_list_null_mixed " +
                "(c1 int, c2 int) " +
                "partition by list(c1) (" +
                " partition p0 values in (NULL, '7'), " +
                " partition p1 values in ('1')" +
                ")" +
                "properties('replication_num'='1')");
        starRocksAssert.getCtx().executeSql("insert into t_list_null_mixed values(NULL, 0), (1, 1)");
        starRocksAssert.query("select max(c1) from t_list_null_mixed").explainContains("partitions=2/2");
        starRocksAssert.query("select min(c1) from t_list_null_mixed")
                .explainContains("     constant exprs: \n         1\n");

        starRocksAssert.dropTable("t_list_partial");
        starRocksAssert.dropTable("t_list_interleaved");
        starRocksAssert.dropTable("t_list_null_only");
        starRocksAssert.dropTable("t_list_null_mixed");
    }

    @Test
    public void testMinMaxPrune_PartitionPrune() throws Exception {
        UtFrameUtils.mockDML();
        // single-item list partition
        starRocksAssert.withTable("create table t2_dup " +
                "(c1 datetime NOT NULL, c2 int) " +
                "duplicate key (c1) " +
                "partition by range(c1) ()" +
                "properties('replication_num'='1')");
        starRocksAssert.ddl("alter table t2_dup add partition p20240101 values less than('2024-01-01') ");
        starRocksAssert.ddl("alter table t2_dup add partition p20240102 values less than('2024-01-02') ");
        starRocksAssert.ddl("alter table t2_dup add partition p20240103 values less than('2024-01-03') ");
        starRocksAssert.ddl("alter table t2_dup add partition p20240104 values less than('2024-01-04') ");
        starRocksAssert.ddl("alter table t2_dup add partition p20240105 values less than('2024-01-05') ");

        starRocksAssert.query("select min(c1) from t2_dup").explainContains("partitions=2/5");
        starRocksAssert.query("select max(c1) from t2_dup").explainContains("partitions=1/5");
        starRocksAssert.query("select min(c1), max(c1) from t2_dup").explainContains("partitions=3/5");
        starRocksAssert.query("select min(c1)+1, max(c1)-1 from t2_dup").explainContains("partitions=3/5");
        starRocksAssert.query("select min(c1) from t2_dup limit 10").explainContains("partitions=2/5");

        // manually specify partition
        starRocksAssert.query("select min(c1) from t2_dup partition p20240101").explainContains("partitions=1/5");
        starRocksAssert.query("select max(c1) from t2_dup partition p20240101").explainContains("partitions=1/5");
        starRocksAssert.query("select min(c1) from t2_dup partition p20240105").explainContains("partitions=1/5");
        starRocksAssert.query("select max(c1) from t2_dup partition p20240105").explainContains("partitions=1/5");

        // NOT SUPPORTED for complicated MIN/MAX
        starRocksAssert.query("select min(c1-1)+1, max(c1+1)-1 from t2_dup").explainContains("partitions=5/5");

        // NOT SUPPORTED for filter
        starRocksAssert.query("select min(c1) from t2_dup where c2 > 1").explainContains("partitions=5/5");

        // NOT SUPPORTED for deletion
        starRocksAssert.getCtx().executeSql("delete from t2_dup where c1 = '2024-01-02' ");
        starRocksAssert.query("select min(c1) from t2_dup").explainContains("partitions=5/5");
    }

    @Test
    public void testMinMaxPrune_PrimaryKey() throws Exception {
        UtFrameUtils.mockDML();

        // single-item list partition
        starRocksAssert.withTable("create table t3_pri " +
                "(c1 datetime NOT NULL, c2 int) " +
                "primary key (c1) " +
                "partition by range(c1) ()" +
                "properties('replication_num'='1')");
        starRocksAssert.ddl("alter table t3_pri add partition p20240101 values less than('2024-01-01') ");
        starRocksAssert.ddl("alter table t3_pri add partition p20240102 values less than('2024-01-02') ");
        starRocksAssert.ddl("alter table t3_pri add partition p20240103 values less than('2024-01-03') ");
        starRocksAssert.ddl("alter table t3_pri add partition p20240104 values less than('2024-01-04') ");
        starRocksAssert.ddl("alter table t3_pri add partition p20240105 values less than('2024-01-05') ");

        starRocksAssert.query("select min(c1) from t3_pri")
                .explainContains("TOP-N", "order by: <slot 1> 1: c1", "AGGREGATE");
        starRocksAssert.query("select max(c1) from t3_pri")
                .explainContains("TOP-N", "order by: <slot 1> 1: c1 DESC", "AGGREGATE");
        starRocksAssert.query("select min(c1)+1 from t3_pri")
                .explainContains("TOP-N", "order by: <slot 1> 1: c1", "AGGREGATE");
        starRocksAssert.query("select max(c1)+1 from t3_pri")
                .explainContains("TOP-N", "order by: <slot 1> 1: c1 DESC", "AGGREGATE");

        // NOT SUPPORTED
        starRocksAssert.query("select max(c1-1)+1 from t3_pri").explainContains("OlapScanNode");
        starRocksAssert.query("select max(c1), min(c1) from t3_pri").explainContains("OlapScanNode");
    }

    @Test
    public void testMinMaxRangePartitionPruneWithEmptyPartition() throws Exception {
        UtFrameUtils.mockDML();
        starRocksAssert.withTable("CREATE TABLE `t4_range_minmax` (\n" +
                "    `dt` date NULL COMMENT \"\",\n" +
                "    `id` int(11) NULL COMMENT \"\",\n" +
                "    `name` varchar(65533) NULL COMMENT \"\"\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`dt`, `id`, `name`)\n" +
                "PARTITION BY RANGE(`dt`)\n" +
                "(\n" +
                "    PARTITION p20250428 VALUES [(\"2025-04-28\"), (\"2025-04-29\")),\n" +
                "    PARTITION p20250429 VALUES [(\"2025-04-29\"), (\"2025-04-30\"))\n" +
                ")\n" +
                "DISTRIBUTED BY HASH(`id`, `name`)\n" +
                "PROPERTIES (\n" +
                "    \"replication_num\" = \"1\"\n" +
                ");");
        starRocksAssert.getCtx().executeSql("insert into t4_range_minmax values('2025-04-29', 1, 'bar')");
        try {
            FeConstants.runningUnitTest = false;
            starRocksAssert.getTable("test", "t4_range_minmax")
                    .getPartition("p20250428").getDefaultPhysicalPartition().updateVisibleVersion(1);
            starRocksAssert.getTable("test", "t4_range_minmax")
                    .getPartition("p20250428").getDefaultPhysicalPartition().setDataVersion(1);
            starRocksAssert.query("select min(dt), max(dt) from t4_range_minmax").explainContains("partitions=1/2");
        } finally {
            FeConstants.runningUnitTest = true;
        }
    }

    @Test
    public void testMinMaxRangePartitionPruneWithDateTruncPartition() throws Exception {
        UtFrameUtils.mockDML();
        starRocksAssert.withTable("CREATE TABLE `t4_expr_range_minmax` (\n" +
                "    `dt` date NULL COMMENT \"\",\n" +
                "    `id` int(11) NULL COMMENT \"\",\n" +
                "    `name` varchar(65533) NULL COMMENT \"\"\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`dt`, `id`, `name`)\n" +
                "PARTITION BY date_trunc('day', `dt`)(\n" +
                " START (\"2025-04-28\") END (\"2025-04-30\") EVERY (INTERVAL 1 DAY)\n" +
                ")\n" +
                "DISTRIBUTED BY HASH(`id`, `name`)\n" +
                "PROPERTIES (\n" +
                "    \"replication_num\" = \"1\"\n" +
                ");");
        starRocksAssert.getCtx().executeSql("insert into t4_expr_range_minmax values('2025-04-29', 1, 'bar')");
        FeConstants.runningUnitTest = false;
        starRocksAssert.getTable("test", "t4_expr_range_minmax")
                .getPartition(ExpressionRangePartitionInfo.AUTOMATIC_SHADOW_PARTITION_NAME)
                .getDefaultPhysicalPartition()
                // after `alter table t4_expr_range_minmax modify column `id` varchar(11)`,
                // visible version of shadow partition will increase
                .updateVisibleVersion(2);
        // min(dt) should not be affected by shadow partition
        starRocksAssert.query("select min(dt) from t4_expr_range_minmax").explainContains("partitions=1/2");
        FeConstants.runningUnitTest = true;

    }
}
