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

import com.google.common.collect.Lists;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.common.FeConstants;
import com.starrocks.planner.AnalyticEvalNode;
import com.starrocks.planner.TableFunctionNode;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.physical.PhysicalHashAggregateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.utframe.StarRocksAssert;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

public class LowCardinalityArrayTest extends PlanTestBase {

    @Test
    public void testDistinctLoweringAfterDictionaryEncoding() throws Exception {
        String sql = "select /*+set_var(new_planner_agg_stage=1) */ array_agg(distinct S_COMMENT) from supplier_nullable";
        assertContains(getFragmentPlan(sql), "Decode");
        List<PhysicalHashAggregateOperator> aggregates = new ArrayList<>();
        Utils.extractOperator(getExecPlan(sql).getPhysicalPlan(), aggregates,
                op -> op instanceof PhysicalHashAggregateOperator);
        List<CallOperator> distinctArrays = aggregates.stream().flatMap(agg -> agg.getAggregations().values().stream())
                .filter(call -> call.getFnName().equals(FunctionSet.ARRAY_AGG_DISTINCT)).toList();
        Assertions.assertFalse(distinctArrays.isEmpty());
        distinctArrays.forEach(call -> {
            Assertions.assertFalse(call.isDistinct());
            Assertions.assertTrue(call.getChild(0).getType().isInt());
            Assertions.assertTrue(call.getFunction().getArgs()[0].isInt());
            Assertions.assertEquals(call.getFunction().getReturnType(), call.getType());
        });
    }

    @Test
    public void testSplitDistinctRequirementsWithDictionaryEncoding() throws Exception {
        String[] queries = {
                "select /*+set_var(new_planner_agg_stage=2) */ S_COMMENT, " +
                        "array_agg(distinct case when S_NAME = 'x' then cast(7 as decimal(18,2)) " +
                        "else cast(7 as decimal(18,2)) end) from supplier_nullable group by S_COMMENT",
                "select /*+set_var(new_planner_agg_stage=4) */ " +
                        "array_agg(distinct S_COMMENT order by S_NAME) from supplier_nullable"
        };
        for (String sql : queries) {
            assertContains(getFragmentPlan(sql), "Decode");
            List<PhysicalHashAggregateOperator> aggregates = new ArrayList<>();
            Utils.extractOperator(getExecPlan(sql).getPhysicalPlan(), aggregates,
                    op -> op instanceof PhysicalHashAggregateOperator);
            List<CallOperator> arrays = aggregates.stream().flatMap(agg -> agg.getAggregations().values().stream())
                    .filter(call -> call.getFnName().equals(FunctionSet.ARRAY_AGG)).toList();
            Assertions.assertFalse(arrays.isEmpty());
            arrays.forEach(call -> {
                Assertions.assertFalse(call.isDistinct());
                Assertions.assertTrue(call.getFunction().toThrift().getAggregate_fn().isIs_distinct());
            });
        }

        String sql = "select /*+set_var(new_planner_agg_stage=4) */ " +
                "group_concat(distinct S_COMMENT order by S_NAME) from supplier_nullable";
        List<PhysicalHashAggregateOperator> aggregates = new ArrayList<>();
        Utils.extractOperator(getExecPlan(sql).getPhysicalPlan(), aggregates,
                op -> op instanceof PhysicalHashAggregateOperator);
        aggregates.stream().flatMap(agg -> agg.getAggregations().values().stream())
                .filter(call -> call.getFnName().equals(FunctionSet.GROUP_CONCAT)).forEach(call -> {
                    Assertions.assertFalse(call.isDistinct());
                    Assertions.assertTrue(call.getFunction().getArgs()[0].isStringType());
                    Assertions.assertTrue(call.getFunction().toThrift().getAggregate_fn().isIs_distinct());
                });
    }

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        StarRocksAssert starRocksAssert = new StarRocksAssert(connectContext);
        starRocksAssert.withTable("CREATE TABLE supplier_nullable ( S_SUPPKEY     INTEGER NOT NULL,\n" +
                "                             S_NAME        CHAR(25) NOT NULL,\n" +
                "                             S_ADDRESS     ARRAY<VARCHAR(40)>, \n" +
                "                             S_NATIONKEY   INTEGER NOT NULL,\n" +
                "                             S_PHONE       ARRAY<CHAR(15)> NOT NULL,\n" +
                "                             S_ACCTBAL     double NOT NULL,\n" +
                "                             S_COMMENT     VARCHAR(101) NOT NULL,\n" +
                "                             PAD char(1) NOT NULL)\n" +
                "ENGINE=OLAP\n" +
                "DUPLICATE KEY(`s_suppkey`)\n" +
                "COMMENT \"OLAP\"\n" +
                "DISTRIBUTED BY HASH(`s_suppkey`) BUCKETS 1\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"in_memory\" = \"false\"\n" +
                ");");

        starRocksAssert.withTable("CREATE TABLE table_int (id_int INT, id_bigint BIGINT) " +
                "DUPLICATE KEY(`id_int`) " +
                "DISTRIBUTED BY HASH(`id_int`) BUCKETS 1 " +
                "PROPERTIES (\"replication_num\" = \"1\");");

        starRocksAssert.withTable("CREATE TABLE `s2` (    \n" +
                "  `v1` bigint(20) NULL COMMENT \"\",    \n" +
                "  `v2` int NULL,    \n" +
                "  `a1` array<varchar(65533)> NULL COMMENT \"\",    \n" +
                "  `a2` array<varchar(65533)> NULL COMMENT \"\"    \n" +
                ") ENGINE=OLAP    \n" +
                "DUPLICATE KEY(`v1`)    \n" +
                "COMMENT \"OLAP\"    \n" +
                "DISTRIBUTED BY HASH(`v1`) BUCKETS 10    \n" +
                "PROPERTIES (    \n" +
                "\"replication_num\" = \"1\",    \n" +
                "\"in_memory\" = \"false\",    \n" +
                "\"enable_persistent_index\" = \"true\",    \n" +
                "\"replicated_storage\" = \"false\",    \n" +
                "\"compression\" = \"LZ4\"    \n" +
                ");");

        starRocksAssert.withTable("CREATE TABLE `s1` (    \n" +
                "  `v1` bigint(20) NULL COMMENT \"\",    \n" +
                "  `v2` int(11) NULL COMMENT \"\",    \n" +
                "  `a1` array<varchar(65533)> NULL COMMENT \"\",    \n" +
                "  `a2` array<varchar(65533)> NULL COMMENT \"\"    \n" +
                ") ENGINE=OLAP    \n" +
                "DUPLICATE KEY(`v1`)    \n" +
                "COMMENT \"OLAP\"    \n" +
                "DISTRIBUTED BY HASH(`v1`) BUCKETS 10    \n" +
                "PROPERTIES (    \n" +
                "\"replication_num\" = \"1\",       \n" +
                "\"in_memory\" = \"false\",    \n" +
                "\"enable_persistent_index\" = \"true\",    \n" +
                "\"replicated_storage\" = \"false\",    \n" +
                "\"light_schema_change\" = \"true\",    \n" +
                "\"compression\" = \"LZ4\"    \n" +
                ");");

        starRocksAssert.withTable("CREATE TABLE `s3` (    \n" +
                "  `v1` bigint(20) NULL COMMENT \"\",    \n" +
                "  `v2` int(11) NULL COMMENT \"\",    \n" +
                "  `a1` array<varchar(65533)> NULL COMMENT \"\",    \n" +
                "  `a2` array<int> NULL COMMENT \"\",    \n" +
                "  `a3` array<varchar(65533)> NULL COMMENT \"\"    \n" +
                ") ENGINE=OLAP    \n" +
                "DUPLICATE KEY(`v1`)    \n" +
                "COMMENT \"OLAP\"    \n" +
                "DISTRIBUTED BY HASH(`v1`) BUCKETS 10    \n" +
                "PROPERTIES (    \n" +
                "\"replication_num\" = \"1\",       \n" +
                "\"in_memory\" = \"false\",    \n" +
                "\"enable_persistent_index\" = \"true\",    \n" +
                "\"replicated_storage\" = \"false\",    \n" +
                "\"light_schema_change\" = \"true\",    \n" +
                "\"compression\" = \"LZ4\"    \n" +
                ");");

        starRocksAssert.withTable("CREATE TABLE `s4` (    \n" +
                "  `v1` bigint(20) NOT NULL COMMENT \"\",    \n" +
                "  `v2` int NULL,    \n" +
                "  `a1` array<string> NULL COMMENT \"\",    \n" +
                "  `a2` array<string> NULL COMMENT \"\"    \n" +
                ") ENGINE=OLAP    \n" +
                "PRIMARY KEY(`v1`)    \n" +
                "COMMENT \"OLAP\"    \n" +
                "DISTRIBUTED BY HASH(`v1`) BUCKETS 10    \n" +
                "PROPERTIES (    \n" +
                "\"replication_num\" = \"1\",    \n" +
                "\"in_memory\" = \"false\",    \n" +
                "\"enable_persistent_index\" = \"true\",    \n" +
                "\"replicated_storage\" = \"false\",    \n" +
                "\"compression\" = \"LZ4\"    \n" +
                ");");

        starRocksAssert.withTable("CREATE TABLE `s5` (    \n" +
                "  `v1` bigint(20) NULL COMMENT \"\",    \n" +
                "  `v2` int MAX NULL,    \n" +
                "  `a1` array<string> REPLACE NULL COMMENT \"\",    \n" +
                "  `a2` array<string> REPLACE NULL COMMENT \"\"    \n" +
                ") ENGINE=OLAP    \n" +
                "AGGREGATE KEY(`v1`)    \n" +
                "COMMENT \"OLAP\"    \n" +
                "DISTRIBUTED BY HASH(`v1`) BUCKETS 10    \n" +
                "PROPERTIES (    \n" +
                "\"replication_num\" = \"1\",    \n" +
                "\"in_memory\" = \"false\",    \n" +
                "\"enable_persistent_index\" = \"true\",    \n" +
                "\"replicated_storage\" = \"false\",    \n" +
                "\"compression\" = \"LZ4\"    \n" +
                ");");

        FeConstants.USE_MOCK_DICT_MANAGER = true;
        connectContext.getSessionVariable().setSqlMode(2);
        connectContext.getSessionVariable().setEnableLowCardinalityOptimize(true);
        connectContext.getSessionVariable().setCboCteReuse(false);
    }

    @AfterAll
    public static void afterClass() {
        connectContext.getSessionVariable().setSqlMode(0);
        connectContext.getSessionVariable().setEnableLowCardinalityOptimize(false);
    }

    @Test
    public void testArrayPredicate() throws Exception {
        String sql = "select array_min(S_ADDRESS), S_ADDRESS from supplier_nullable where S_ADDRESS[0] = 'a'";
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("  0:OlapScanNode\n" +
                "     table: supplier_nullable, rollup: supplier_nullable\n" +
                "     preAggregation: on\n" +
                "     Predicates: DictDecode([10: S_ADDRESS, ARRAY<INT>, true], [<place-holder> = 'a'], "
                + "[10: S_ADDRESS, ARRAY<INT>, true][0])"), plan);
    }

    @Test
    public void testArrayPredicate2() throws Exception {
        String sql = "select array_min(S_ADDRESS), S_ADDRESS from supplier_nullable where S_ADDRESS = ['a', 'b']";
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains(" 0:OlapScanNode\n" +
                "     table: supplier_nullable, rollup: supplier_nullable\n" +
                "     preAggregation: on\n" +
                "     Predicates: DictDecode([10: S_ADDRESS, ARRAY<INT>, true], [<place-holder>]) = ['a','b']"), plan);
        Assertions.assertTrue(plan.contains("  |  output columns:\n"
                + "  |  9 <-> DictDecode([10: S_ADDRESS, ARRAY<INT>, true], [<place-holder>], array_min[([10: S_ADDRESS, "
                + "ARRAY<INT>, true]); args: INVALID_TYPE; result: INT; args nullable: true; result nullable: true])\n"
                + "  |  10 <-> [10: S_ADDRESS, ARRAY<INT>, true]"), plan);
    }

    @Test
    public void testWithCTE() throws Exception {
        connectContext.getSessionVariable().setCboCteReuse(true);
        connectContext.getSessionVariable().setCboCTERuseRatio(0);
        String sql = "with cte as (select * from supplier_nullable, unnest(S_ADDRESS)) " +
                "select * from cte union all select * from cte";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "42: DictDefine(39: S_ADDRESS, [<place-holder>])");
        connectContext.getSessionVariable().setCboCteReuse(false);
    }

    @Test
    public void testArrayPredicate3() throws Exception {
        String sql = "select S_ADDRESS from supplier_nullable where S_ADDRESS = ['a', 'b']";
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("  0:OlapScanNode\n" +
                "     table: supplier_nullable, rollup: supplier_nullable\n" +
                "     preAggregation: on\n" +
                "     Predicates: [3: S_ADDRESS, ARRAY<VARCHAR(40)>, true] = ['a','b']"), plan);
    }

    @Test
    public void testArrayPredicate4() throws Exception {
        String sql = "select array_min(S_ADDRESS), S_ADDRESS from supplier_nullable where S_ADDRESS[0] = 'a'";
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("  0:OlapScanNode\n"
                + "     table: supplier_nullable, rollup: supplier_nullable\n"
                + "     preAggregation: on\n"
                + "     Predicates: DictDecode([10: S_ADDRESS, ARRAY<INT>, true], [<place-holder> = 'a'], [10: S_ADDRESS, "
                + "ARRAY<INT>, true][0])\n"
                + "     dict_col=S_ADDRESS\n"
                + "     partitionsRatio=0/1, tabletsRatio=0/0\n"
                + "     tabletList=\n"
                + "     actualRows=0, avgRowSize=2.0\n"
                + "     Pruned type: 10 <-> [ARRAY<INT>]\n"
                + "     cardinality: 1\n"), plan);
    }

    @Test
    public void testArrayMultiPredicate() throws Exception {
        String sql = "select array_min(S_ADDRESS), S_ADDRESS from supplier_nullable " +
                "where S_ADDRESS[0] = 'a' and S_ADDRESS[1] = 'b'";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "Predicates: DictDecode([10: S_ADDRESS, ARRAY<INT>, true], [<place-holder> = 'a'], "
                + "[10: S_ADDRESS, ARRAY<INT>, true][0]), DictDecode([10: S_ADDRESS, ARRAY<INT>, true], "
                + "[<place-holder> = 'b'], [10: S_ADDRESS, ARRAY<INT>, true][1])");
    }

    @Test
    public void testArrayComplexPredicate() throws Exception {
        String sql = "select array_min(S_ADDRESS), S_ADDRESS from supplier_nullable " +
                "where ARRAY_DISTINCT(S_ADDRESS)[0] = 'a' and REVERSE(S_ADDRESS)[1] = 'b'";
        String plan = getFragmentPlan(sql);
        assertContains(plan,
                "DictDecode(10: S_ADDRESS, [<place-holder> = 'a'], array_distinct(10: S_ADDRESS)[0]), " +
                        "DictDecode(10: S_ADDRESS, [<place-holder> = 'b'], reverse(10: S_ADDRESS)[1])");

        sql = "select array_min(S_ADDRESS), S_ADDRESS from supplier_nullable " +
                "where ARRAY_SLICE(S_ADDRESS, 2, 4)[0] = 'a' and ARRAY_FILTER(S_ADDRESS, [TRUE,FALSE])[1] = 'b'";
        plan = getFragmentPlan(sql);
        assertContains(plan,
                "DictDecode(10: S_ADDRESS, [<place-holder> = 'a'], array_slice(10: S_ADDRESS, 2, 4)[0]), " +
                        "DictDecode(10: S_ADDRESS, [<place-holder> = 'b'], array_filter(10: S_ADDRESS, [TRUE,FALSE])" +
                        "[1])");

        sql = "select S_ADDRESS from supplier_nullable " +
                "where ARRAY_MIN(S_ADDRESS) = 'a' and ARRAY_MAX(S_ADDRESS) = 'b'";
        plan = getFragmentPlan(sql);
        assertContains(plan, "DictDecode(9: S_ADDRESS, [<place-holder> = 'a'], array_min(9: S_ADDRESS)), " +
                "DictDecode(9: S_ADDRESS, [<place-holder> = 'b'], array_max(9: S_ADDRESS))");

        sql = "select array_min(S_ADDRESS), S_ADDRESS from supplier_nullable " +
                "where ARRAY_DISTINCT(ARRAY_SLICE(S_ADDRESS, 2, 4))[0] = 'a'";
        plan = getFragmentPlan(sql);
        assertContains(plan, "DictDecode(10: S_ADDRESS, [<place-holder> = 'a'], " +
                "array_distinct(array_slice(10: S_ADDRESS, 2, 4))[0])");
    }

    @Test
    public void testArrayProject() throws Exception {
        String sql = "select array_min(S_ADDRESS), ARRAY_DISTINCT(ARRAY_SLICE(S_ADDRESS, 2, 4))[0], " +
                "array_max(S_ADDRESS), ARRAY_LENGTH(S_ADDRESS)" +
                "from supplier_nullable where S_ADDRESS[0] = 'a'";
        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  1:Project\n"
                + "  |  <slot 9> : DictDecode(13: S_ADDRESS, [<place-holder>], array_min(13: S_ADDRESS))\n"
                + "  |  <slot 10> : DictDecode(13: S_ADDRESS, [<place-holder>], "
                + "array_distinct(array_slice(13: S_ADDRESS, 2, 4))[0])\n"
                + "  |  <slot 11> : DictDecode(13: S_ADDRESS, [<place-holder>], array_max(13: S_ADDRESS))\n"
                + "  |  <slot 12> : array_length(13: S_ADDRESS)"), plan);
    }

    @Test
    public void testArrayProjectOrderLimit() throws Exception {
        String sql = "select array_length(a1), array_max(a2), array_min(a1), array_distinct(a1), array_sort(a2),\n" +
                "       reverse(a1), array_slice(a2, 2, 4), cardinality(a2)\n" +
                "from s2 where a1[1] = 'Jiangsu' and a2[2] = 'GD' order by v1 limit 2;";

        String plan = getFragmentPlan(sql);
        assertContains(plan, "  3:Project\n"
                + "  |  <slot 5> : array_length(17: a1)\n"
                + "  |  <slot 6> : DictDecode(18: a2, [<place-holder>], array_max(18: a2))\n"
                + "  |  <slot 7> : DictDecode(17: a1, [<place-holder>], array_min(17: a1))\n"
                + "  |  <slot 8> : DictDecode(17: a1, [<place-holder>], array_distinct(17: a1))\n"
                + "  |  <slot 9> : DictDecode(18: a2, [<place-holder>], array_sort(18: a2))\n"
                + "  |  <slot 10> : DictDecode(17: a1, [<place-holder>], reverse(17: a1))\n"
                + "  |  <slot 11> : DictDecode(18: a2, [<place-holder>], array_slice(18: a2, 2, 4))\n"
                + "  |  <slot 12> : cardinality(18: a2)\n"
                + "  |  limit: 2\n"
                + "  |  \n"
                + "  2:MERGING-EXCHANGE");
    }

    @Test
    public void testArrayProjectOrderLimit2() throws Exception {
        String sql = "explain verbose  select lower(upper(array_min(reverse(array_sort(a1)))))      \n" +
                "    from s2 where a2[2] = 'GD' order by v1 limit 2; ";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  4:Project\n"
                + "  |  <slot 5> : DictDecode(6: a1, [lower(upper(<place-holder>))], array_min(reverse(array_sort(6: a1))))\n"
                + "  |  limit: 2\n"
                + "  |  \n"
                + "  3:MERGING-EXCHANGE");
    }

    @Test
    public void testArrayShuffleProject() throws Exception {
        String sql = "select ARRAY_MIN(S_ADDRESS), " +
                "            ARRAY_DISTINCT(ARRAY_SLICE(S_ADDRESS, 2, 4))[0], " +
                "            ARRAY_MAX(S_ADDRESS), " +
                "            ARRAY_LENGTH(S_ADDRESS) " +
                "from supplier_nullable xx join[shuffle] table_int t on S_NATIONKEY = id_int " +
                "where S_ADDRESS[0] = 'a'";
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("Global Dict Exprs:\n"
                + "    20: DictDefine(19: S_ADDRESS, [<place-holder>])\n"
                + "    21: DictDefine(19: S_ADDRESS, [<place-holder>])\n"
                + "    22: DictDefine(19: S_ADDRESS, [<place-holder>])\n"
                + "\n"
                + "  1:Project\n"
                + "  |  output columns:\n"
                + "  |  4 <-> [4: S_NATIONKEY, INT, false]\n"
                + "  |  18 <-> array_length[([19: S_ADDRESS, ARRAY<INT>, true]); args: INVALID_TYPE; result: INT; args "
                + "nullable: true; result nullable: true]\n"
                + "  |  20 <-> array_distinct[(array_slice[([19: S_ADDRESS, ARRAY<INT>, true], 2, 4); args: INVALID_TYPE,"
                + "BIGINT,BIGINT; result: ARRAY<INT>; args nullable: true; result nullable: true]); args: INVALID_TYPE; result:"
                + " ARRAY<INT>; args nullable: true; result nullable: true][0]\n"
                + "  |  21 <-> array_max[([19: S_ADDRESS, ARRAY<INT>, true]); args: INVALID_TYPE; result: INT; args nullable: "
                + "true; result nullable: true]\n"
                + "  |  22 <-> array_min[([19: S_ADDRESS, ARRAY<INT>, true]); args: INVALID_TYPE; result: INT; args nullable: "
                + "true; result nullable: true]\n"
                + "  |  cardinality: 1"), plan);
    }

    @Test
    public void testArrayShuffleProject2() throws Exception {
        String sql = "select ARRAY_MIN(S_ADDRESS), " +
                "            ARRAY_DISTINCT(ARRAY_SLICE(S_ADDRESS, 2, 4))[0], " +
                "            HEX(ARRAY_SLICE(S_ADDRESS, 1, 2)[0]), " +
                "            UPPER(ARRAY_MAX(S_ADDRESS)), " +
                "            ARRAY_DISTINCT(ARRAY_FILTER(S_ADDRESS, [TRUE, FALSE])), " +
                "            REVERSE(ARRAY_DISTINCT(REVERSE(S_ADDRESS))), " +
                "            ARRAY_MAX(REVERSE(ARRAY_DISTINCT(REVERSE(S_ADDRESS)))), " +
                "            REVERSE(ARRAY_DISTINCT(REVERSE(S_ADDRESS)))[2] " +
                "from supplier_nullable xx join[shuffle] table_int t on S_NATIONKEY = id_int " +
                "where S_ADDRESS[0] = 'a'";
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("Global Dict Exprs:\n"
                + "    26: DictDefine(25: S_ADDRESS, [<place-holder>])\n"
                + "    27: DictDefine(25: S_ADDRESS, [<place-holder>])\n"
                + "    28: DictDefine(25: S_ADDRESS, [<place-holder>])\n"
                + "    29: DictDefine(25: S_ADDRESS, [<place-holder>])\n"
                + "    30: DictDefine(25: S_ADDRESS, [<place-holder>])\n"
                + "    31: DictDefine(25: S_ADDRESS, [<place-holder>])\n"
                + "\n"
                + "  1:Project\n"
                + "  |  output columns:\n"
                + "  |  4 <-> [4: S_NATIONKEY, INT, false]\n"
                + "  |  25 <-> [25: S_ADDRESS, ARRAY<INT>, true]\n"
                + "  |  26 <-> array_max[([34: reverse, ARRAY<INT>, true]); args: INVALID_TYPE; result: INT; args nullable: "
                + "true; result nullable: true]\n"
                + "  |  27 <-> [34: reverse, ARRAY<INT>, true][2]\n"
                + "  |  28 <-> array_min[([25: S_ADDRESS, ARRAY<INT>, true]); args: INVALID_TYPE; result: INT; args nullable: "
                + "true; result nullable: true]\n"
                + "  |  29 <-> array_distinct[(array_slice[([25: S_ADDRESS, ARRAY<INT>, true], 2, 4); args: INVALID_TYPE,"
                + "BIGINT,BIGINT; result: ARRAY<INT>; args nullable: true; result nullable: true]); args: INVALID_TYPE; result:"
                + " ARRAY<INT>; args nullable: true; result nullable: true][0]\n"
                + "  |  30 <-> array_slice[([25: S_ADDRESS, ARRAY<INT>, true], 1, 2); args: INVALID_TYPE,BIGINT,BIGINT; result:"
                + " ARRAY<INT>; args nullable: true; result nullable: true][0]\n"
                + "  |  31 <-> array_max[([25: S_ADDRESS, ARRAY<INT>, true]); args: INVALID_TYPE; result: INT; args nullable: "
                + "true; result nullable: true]\n"
                + "  |  common expressions:\n"
                + "  |  32 <-> reverse[([25: S_ADDRESS, ARRAY<INT>, true]); args: INVALID_TYPE; result: ARRAY<INT>; args "
                + "nullable: true; result nullable: true]\n"
                + "  |  33 <-> array_distinct[([32: reverse, ARRAY<INT>, true]); args: INVALID_TYPE; result: ARRAY<INT>; args "
                + "nullable: true; result nullable: true]\n"
                + "  |  34 <-> reverse[([33: array_distinct, ARRAY<INT>, true]); args: INVALID_TYPE; result: ARRAY<INT>; args "
                + "nullable: true; result nullable: true]\n"
                + "  |  cardinality: 1"), plan);

        assertContains(plan, "Global Dict Exprs:\n"
                + "    26: DictDefine(25: S_ADDRESS, [<place-holder>])\n"
                + "    27: DictDefine(25: S_ADDRESS, [<place-holder>])\n"
                + "    28: DictDefine(25: S_ADDRESS, [<place-holder>])\n"
                + "    29: DictDefine(25: S_ADDRESS, [<place-holder>])\n"
                + "    30: DictDefine(25: S_ADDRESS, [<place-holder>])\n"
                + "    31: DictDefine(25: S_ADDRESS, [<place-holder>])\n"
                + "\n"
                + "  6:Project\n"
                + "  |  output columns:\n"
                + "  |  11 <-> DictDecode([28: array_min, INT, true], [<place-holder>])\n"
                + "  |  12 <-> DictDecode([29: expr, INT, true], [<place-holder>])\n"
                + "  |  13 <-> DictDecode([30: expr, INT, true], [hex[(<place-holder>); args: VARCHAR; result: VARCHAR; args "
                + "nullable: true; result nullable: true]])\n"
                + "  |  14 <-> DictDecode([31: array_max, INT, true], [upper[(<place-holder>); args: VARCHAR; result: VARCHAR; "
                + "args nullable: true; result nullable: true]])\n"
                + "  |  15 <-> DictDecode([25: S_ADDRESS, ARRAY<INT>, true], [<place-holder>], array_distinct[(array_filter["
                + "([25: S_ADDRESS, ARRAY<INT>, true], [TRUE,FALSE]); args: INVALID_TYPE,INVALID_TYPE; result: ARRAY<INT>; args"
                + " nullable: true; result nullable: true]); args: INVALID_TYPE; result: ARRAY<INT>; args nullable: true; "
                + "result nullable: true])\n"
                + "  |  16 <-> DictDecode([25: S_ADDRESS, ARRAY<INT>, true], [<place-holder>], reverse[(array_distinct["
                + "(reverse[([25: S_ADDRESS, ARRAY<INT>, true]); args: INVALID_TYPE; result: ARRAY<INT>; args nullable: true; "
                + "result nullable: true]); args: INVALID_TYPE; result: ARRAY<INT>; args nullable: true; result nullable: "
                + "true]); args: INVALID_TYPE; result: ARRAY<INT>; args nullable: true; result nullable: true])\n"
                + "  |  17 <-> DictDecode([26: array_max, INT, true], [<place-holder>])\n"
                + "  |  18 <-> DictDecode([27: expr, INT, true], [<place-holder>])\n"
                + "  |  cardinality: 1");
    }

    @Test
    public void testArrayShuffleProjectStringCountDistinct() throws Exception {
        String sql = "SELECT count(distinct x1), " +
                "            count(distinct x2), " +
                "            count(distinct x3), " +
                "            count(distinct x4), " +
                "            MAX(x5), " +
                "            MIN(x6), " +
                "            COUNT(x7), " +
                "            APPROX_COUNT_DISTINCT(x8)  " +
                "FROM (select ARRAY_MIN(S_ADDRESS) x1, " +
                "            ARRAY_DISTINCT(ARRAY_SLICE(S_ADDRESS, 2, 4))[0] x2, " +
                "            ARRAY_SLICE(S_ADDRESS, 1, 2)[0] x3, " +
                "            ARRAY_MAX(S_ADDRESS) x4, " +
                "            ARRAY_DISTINCT(ARRAY_FILTER(S_ADDRESS, [TRUE, FALSE]))[3] x5, " +
                "            REVERSE(ARRAY_DISTINCT(REVERSE(S_ADDRESS)))[1] x6, " +
                "            ARRAY_MAX(REVERSE(ARRAY_DISTINCT(REVERSE(S_ADDRESS)))) x7, " +
                "            REVERSE(ARRAY_DISTINCT(REVERSE(S_ADDRESS)))[2] x8 " +
                "from supplier_nullable xx join[shuffle] table_int t on S_NATIONKEY = id_int " +
                "where S_ADDRESS[0] = 'a' ) as yyy";
        String plan = getVerboseExplain(sql);
        assertContains(plan, " Global Dict Exprs:\n" +
                "    48: DictDefine(35: S_ADDRESS, [<place-holder>])\n" +
                "    47: DictDefine(35: S_ADDRESS, [<place-holder>])\n" +
                "\n" +
                "  10:Decode\n" +
                "  |  <dict id 47> : <string id 23>\n" +
                "  |  <dict id 48> : <string id 24>\n" +
                "  |  cardinality: 1");
        Assertions.assertTrue(plan.contains(" Global Dict Exprs:\n" +
                "    36: DictDefine(35: S_ADDRESS, [<place-holder>])\n" +
                "    37: DictDefine(35: S_ADDRESS, [<place-holder>])\n" +
                "    38: DictDefine(35: S_ADDRESS, [<place-holder>])\n" +
                "    39: DictDefine(35: S_ADDRESS, [<place-holder>])\n" +
                "    40: DictDefine(35: S_ADDRESS, [<place-holder>])\n" +
                "    41: DictDefine(35: S_ADDRESS, [<place-holder>])\n" +
                "    42: DictDefine(35: S_ADDRESS, [<place-holder>])\n" +
                "    43: DictDefine(35: S_ADDRESS, [<place-holder>])\n" +
                "    44: DictDefine(35: S_ADDRESS, [<place-holder>])\n" +
                "    45: DictDefine(35: S_ADDRESS, [<place-holder>])\n" +
                "    46: DictDefine(35: S_ADDRESS, [<place-holder>])\n" +
                "    47: DictDefine(35: S_ADDRESS, [<place-holder>])\n" +
                "    48: DictDefine(35: S_ADDRESS, [<place-holder>])\n" +
                "    49: DictDefine(35: S_ADDRESS, [<place-holder>])\n" +
                "    50: DictDefine(35: S_ADDRESS, [<place-holder>])\n" +
                "    51: DictDefine(35: S_ADDRESS, [<place-holder>])\n" +
                "    52: DictDefine(35: S_ADDRESS, [<place-holder>])\n" +
                "    53: DictDefine(35: S_ADDRESS, [<place-holder>])"), plan);
        assertContains(plan, "  6:Project\n"
                + "  |  output columns:\n"
                + "  |  39 <-> DictDefine([51: array_min, INT, true], [<place-holder>])\n"
                + "  |  40 <-> DictDefine([52: expr, INT, true], [<place-holder>])\n"
                + "  |  41 <-> DictDefine([53: expr, INT, true], [<place-holder>])\n"
                + "  |  42 <-> DictDefine([36: array_max, INT, true], [<place-holder>])\n"
                + "  |  43 <-> DictDefine([37: expr, INT, true], [<place-holder>])\n"
                + "  |  44 <-> DictDefine([38: expr, INT, true], [<place-holder>])\n"
                + "  |  45 <-> DictDefine([49: array_max, INT, true], [<place-holder>])\n"
                + "  |  46 <-> DictDefine([50: expr, INT, true], [<place-holder>])\n"
                + "  |  cardinality: 1");
        assertContains(plan, " Global Dict Exprs:\n" +
                "    49: DictDefine(35: S_ADDRESS, [<place-holder>])\n" +
                "    50: DictDefine(35: S_ADDRESS, [<place-holder>])\n" +
                "    51: DictDefine(35: S_ADDRESS, [<place-holder>])\n" +
                "    52: DictDefine(35: S_ADDRESS, [<place-holder>])\n" +
                "    36: DictDefine(35: S_ADDRESS, [<place-holder>])\n" +
                "    53: DictDefine(35: S_ADDRESS, [<place-holder>])\n" +
                "    37: DictDefine(35: S_ADDRESS, [<place-holder>])\n" +
                "    38: DictDefine(35: S_ADDRESS, [<place-holder>])");
        assertContains(plan, "  1:Project\n"
                + "  |  output columns:\n"
                + "  |  4 <-> [4: S_NATIONKEY, INT, false]\n"
                + "  |  36 <-> array_max[([35: S_ADDRESS, ARRAY<INT>, true]); args: INVALID_TYPE; result: INT; args nullable: "
                + "true; result nullable: true]\n"
                + "  |  37 <-> array_distinct[(array_filter[([35: S_ADDRESS, ARRAY<INT>, true], [TRUE,FALSE]); args: "
                + "INVALID_TYPE,INVALID_TYPE; result: ARRAY<INT>; args nullable: true; result nullable: true]); args: "
                + "INVALID_TYPE; result: ARRAY<INT>; args nullable: true; result nullable: true][3]\n"
                + "  |  38 <-> [56: reverse, ARRAY<INT>, true][1]\n"
                + "  |  49 <-> array_max[([56: reverse, ARRAY<INT>, true]); args: INVALID_TYPE; result: INT; args nullable: "
                + "true; result nullable: true]\n"
                + "  |  50 <-> [56: reverse, ARRAY<INT>, true][2]\n"
                + "  |  51 <-> array_min[([35: S_ADDRESS, ARRAY<INT>, true]); args: INVALID_TYPE; result: INT; args nullable: "
                + "true; result nullable: true]\n"
                + "  |  52 <-> array_distinct[(array_slice[([35: S_ADDRESS, ARRAY<INT>, true], 2, 4); args: INVALID_TYPE,"
                + "BIGINT,BIGINT; result: ARRAY<INT>; args nullable: true; result nullable: true]); args: INVALID_TYPE; result:"
                + " ARRAY<INT>; args nullable: true; result nullable: true][0]\n"
                + "  |  53 <-> array_slice[([35: S_ADDRESS, ARRAY<INT>, true], 1, 2); args: INVALID_TYPE,BIGINT,BIGINT; result:"
                + " ARRAY<INT>; args nullable: true; result nullable: true][0]\n"
                + "  |  common expressions:\n"
                + "  |  54 <-> reverse[([35: S_ADDRESS, ARRAY<INT>, true]); args: INVALID_TYPE; result: ARRAY<INT>; args "
                + "nullable: true; result nullable: true]\n"
                + "  |  55 <-> array_distinct[([54: reverse, ARRAY<INT>, true]); args: INVALID_TYPE; result: ARRAY<INT>; args "
                + "nullable: true; result nullable: true]\n"
                + "  |  56 <-> reverse[([55: array_distinct, ARRAY<INT>, true]); args: INVALID_TYPE; result: ARRAY<INT>; args "
                + "nullable: true; result nullable: true]\n"
                + "  |  cardinality: 1");
        assertContains(plan, "  0:OlapScanNode\n"
                + "     table: supplier_nullable, rollup: supplier_nullable\n"
                + "     preAggregation: on\n"
                + "     Predicates: DictDecode([35: S_ADDRESS, ARRAY<INT>, true], [<place-holder> = 'a'], [35: S_ADDRESS, "
                + "ARRAY<INT>, true][0])");
    }

    @Test
    public void testArrayShuffleProjectStringProject() throws Exception {
        String sql = "SELECT upper(x1), " +
                "            LTRIM(x2), " +
                "            IF(x3, 'a', 'b'), " +
                "            LOWER(x4), " +
                "            CONCAT(x5) " +
                "FROM (select ARRAY_MIN(S_ADDRESS) x1, " +
                "            ARRAY_DISTINCT(ARRAY_SLICE(S_ADDRESS, 2, 4))[0] x2, " +
                "            ARRAY_SLICE(S_ADDRESS, 1, 2)[0] x3, " +
                "            ARRAY_MAX(S_ADDRESS) x4, " +
                "            ARRAY_DISTINCT(ARRAY_FILTER(S_ADDRESS, [TRUE, FALSE]))[3] x5 " +
                "from supplier_nullable xx join[shuffle] table_int t on S_NATIONKEY = id_int " +
                "where S_ADDRESS[0] = 'a' ) as yyy";
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains(" Global Dict Exprs:\n" +
                "    27: DictDefine(26: S_ADDRESS, [<place-holder>])\n" +
                "    28: DictDefine(26: S_ADDRESS, [<place-holder>])\n" +
                "    29: DictDefine(26: S_ADDRESS, [<place-holder>])\n" +
                "    30: DictDefine(26: S_ADDRESS, [<place-holder>])\n" +
                "    31: DictDefine(26: S_ADDRESS, [<place-holder>])"), plan);

        assertContains(plan, "  6:Project\n"
                + "  |  output columns:\n"
                + "  |  16 <-> DictDecode([31: array_min, INT, true], [upper[(<place-holder>); args: VARCHAR; result: VARCHAR; "
                + "args nullable: true; result nullable: true]])\n"
                + "  |  17 <-> DictDecode([27: expr, INT, true], [ltrim[(<place-holder>); args: VARCHAR; result: VARCHAR; args "
                + "nullable: true; result nullable: true]])\n"
                + "  |  18 <-> DictDecode([28: expr, INT, true], [if[(cast(<place-holder> as BOOLEAN), 'a', 'b'); args: "
                + "BOOLEAN,VARCHAR,VARCHAR; result: VARCHAR; args nullable: true; result nullable: true]])\n"
                + "  |  19 <-> DictDecode([29: array_max, INT, true], [lower[(<place-holder>); args: VARCHAR; result: VARCHAR; "
                + "args nullable: true; result nullable: true]])\n"
                + "  |  20 <-> DictDecode([30: expr, INT, true], [concat[(<place-holder>); args: VARCHAR; result: VARCHAR; args"
                + " nullable: true; result nullable: true]])\n");
    }

    @Test
    public void testArrayScanLimit() throws Exception {
        String sql = "select * from supplier_nullable limit 10";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "Decode");
    }

    @Test
    public void testArrayUnWorthScan() throws Exception {
        String sql = "select * from supplier_nullable";
        String plan = getVerboseExplain(sql);
        assertNotContains(plan, "Decode");
    }

    @Test
    public void testArrayMultiOrPredicate() throws Exception {
        String sql = "select array_min(S_ADDRESS), S_ADDRESS from supplier_nullable " +
                "where S_ADDRESS[0] = 'a' or S_ADDRESS[1] = 'b'";
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("0:OlapScanNode\n"
                + "     table: supplier_nullable, rollup: supplier_nullable\n"
                + "     preAggregation: on\n"
                + "     Predicates: (DictDecode([10: S_ADDRESS, ARRAY<INT>, true], [<place-holder> = 'a'], [10: S_ADDRESS, "
                + "ARRAY<INT>, true][0])) OR (DictDecode([10: S_ADDRESS, ARRAY<INT>, true], [<place-holder> = 'b'], [10: "
                + "S_ADDRESS, ARRAY<INT>, true][1]))\n"
                + "     dict_col=S_ADDRESS\n"
                + "     partitionsRatio=0/1, tabletsRatio=0/0\n"
                + "     tabletList=\n"
                + "     actualRows=0, avgRowSize=2.0\n"
                + "     Pruned type: 10 <-> [ARRAY<INT>]\n"
                + "     cardinality: 1"), plan);
    }

    @Test
    public void testCaseWhen() throws Exception {
        String sql = "select case when S_ADDRESS[1] = '5-LOW' " +
                "then 2 when S_ADDRESS[1] = '3-MEDIUM' then 1 else 0 end " +
                "from supplier_nullable";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "DictDecode(10: S_ADDRESS, [CASE WHEN <place-holder> = '5-LOW' THEN 2 " +
                "WHEN <place-holder> = '3-MEDIUM' THEN 1 ELSE 0 END], 10: S_ADDRESS[1])");

        sql = "select case when S_ADDRESS[1] = '5-LOW' " +
                "then 2 when S_ADDRESS[2] = '3-MEDIUM' then 1 else 0 end " +
                "from supplier_nullable";
        plan = getFragmentPlan(sql);
        assertContains(plan, "CASE " +
                "WHEN DictDecode(10: S_ADDRESS, [<place-holder> = '5-LOW'], 10: S_ADDRESS[1]) THEN 2 " +
                "WHEN DictDecode(10: S_ADDRESS, [<place-holder> = '3-MEDIUM'], 10: S_ADDRESS[2]) THEN 1 ELSE 0 END");
    }

    @Test
    public void testArrayToStringProject() throws Exception {
        String sql = "select MIN(x2), LOWER(x1) from (" +
                "   select HEX(ARRAY_SLICE(S_ADDRESS, 1, 2)[0]) as x1, " +
                "               UPPER(ARRAY_MAX(S_ADDRESS)) as x2 " +
                "   from supplier_nullable xx " +
                "   where S_ADDRESS[0] = 'a' " +
                ") yy " +
                "group by x1";
        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  1:Project\n" +
                "  |  <slot 14> : DictDefine(13: S_ADDRESS, [hex(<place-holder>)], " +
                "array_slice(13: S_ADDRESS, 1, 2)[0])\n" +
                "  |  <slot 15> : DictDefine(13: S_ADDRESS, [upper(<place-holder>)], array_max(13: S_ADDRESS))"), plan);
    }

    @Test
    public void testThriftDict() throws Exception {
        try {
            connectContext.getSessionVariable().setNewPlanerAggStage(2);
            String sql = "select lower(x1), upper(MIN(HEX(x2))) " +
                    "from (select a1[1] x1, array_max(a2) x2 from s1) y " +
                    "group by x1;";
            String plan = getThriftPlan(sql);
            assertContains(plan, "is_nullable:true, is_monotonic:true, is_index_only_filter:false)])]), " +
                    "query_global_dicts:[TGlobalDict(columnId:11, strings:[6D 6F 63 6B]");
            assertContains(plan, "(type:RANDOM, partition_exprs:[]), " +
                    "query_global_dicts:[TGlobalDict(columnId:11, strings:[6D 6F 63 6B]");
        } finally {
            connectContext.getSessionVariable().setNewPlanerAggStage(0);
        }
    }

    @Test
    public void testArrayIfNullArray() throws Exception {
        String sql = "select ifnull(a1, a2), a1, a2 from s2 order by v1";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "ifnull(DictDecode(6: a1, [<place-holder>]), " +
                "DictDecode(7: a2, [<place-holder>]))");
    }

    @Test
    public void testArrayIfNullString() throws Exception {
        String sql = "select ifnull(a1[1], a2[1]), a1, a2 from s2 order by v1";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "ifnull(DictDecode(8: a1, [<place-holder>], 8: a1[1]), " +
                "DictDecode(9: a2, [<place-holder>], 9: a2[1]))");
    }

    @Test
    public void testArrayCharOnScan() throws Exception {
        String sql = "select array_slice(S_PHONE,-1,2) from supplier_nullable where S_SUPPKEY = 1";
        String plan = getFragmentPlan(sql);
        assertNotContains(plan, "DictDecode");
        assertContains(plan, "<slot 9> : array_slice(5: S_PHONE, -1, 2)");
    }

    @Test
    public void testArrayPruneSubfield() throws Exception {
        String sql = "select S_NAME from supplier_nullable where array_length(S_ADDRESS) = 2";
        String plan = getVerboseExplain(sql);
        assertNotContains(plan, "dict_col=");
        assertContains(plan, "ColumnAccessPath: [/S_ADDRESS/OFFSET]");
    }

    @Test
    public void testUnnestArray() throws Exception {
        String sql = "select S_ADDRESS[2], col.unnest from supplier_nullable, unnest(S_ADDRESS) col;";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "  2:TableValueFunction\n" +
                "  |  tableFunctionName: unnest\n" +
                "  |  columns: [unnest]\n" +
                "  |  returnTypes: [INT]\n");
        assertContains(plan, "  3:Project\n"
                + "  |  output columns:\n"
                + "  |  10 <-> DictDecode([14: expr, INT, true], [<place-holder>])\n"
                + "  |  13 <-> [13: unnest, INT, true]\n"
                + "  |  cardinality: 1");

        sql = "select S_ADDRESS[2], lower(col.unnest) from supplier_nullable, unnest(S_ADDRESS) col;";
        plan = getVerboseExplain(sql);
        assertContains(plan, "  2:TableValueFunction\n" +
                "  |  tableFunctionName: unnest\n" +
                "  |  columns: [unnest]\n" +
                "  |  returnTypes: [INT]\n" +
                "  |  cardinality: 1");
        assertContains(plan, "  3:Project\n"
                + "  |  output columns:\n"
                + "  |  10 <-> DictDecode([15: expr, INT, true], [<place-holder>])\n"
                + "  |  11 <-> DictDecode([14: unnest, INT, true], [lower[(<place-holder>); args: VARCHAR; result: VARCHAR; "
                + "args nullable: true; result nullable: true]])\n"
                + "  |  cardinality: 1");
    }

    @Test
    public void testMultiUnnestArray() throws Exception {
        String sql = "select S_ADDRESS[2], unnest.a, unnest.b " +
                "from supplier_nullable, unnest(S_ADDRESS, S_PHONE) as unnest(a, b) ;";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "  2:TableValueFunction\n" +
                "  |  tableFunctionName: unnest\n" +
                "  |  columns: [unnest]\n" +
                "  |  returnTypes: [INT, CHAR(15)]\n" +
                "  |  cardinality: 1");
        assertContains(plan, "  3:Project\n"
                + "  |  output columns:\n"
                + "  |  10 <-> [10: b, CHAR(15), true]\n"
                + "  |  11 <-> DictDecode([15: expr, INT, true], [<place-holder>])\n"
                + "  |  14 <-> [14: a, INT, true]\n"
                + "  |  cardinality: 1");

        sql = "select *" +
                "from s3, unnest(a1, a2, a3) as unnest(a, b, c) ;";
        plan = getVerboseExplain(sql);
        assertContains(plan, "  1:TableValueFunction\n" +
                "  |  tableFunctionName: unnest\n" +
                "  |  columns: [unnest]\n" +
                "  |  returnTypes: [INT, INT, INT]");
        assertContains(plan, "  2:Decode\n" +
                "  |  <dict id 9> : <string id 3>\n" +
                "  |  <dict id 10> : <string id 5>\n" +
                "  |  <dict id 11> : <string id 6>\n" +
                "  |  <dict id 12> : <string id 8>\n" +
                "  |  cardinality: 1");
        assertContains(plan, "  Global Dict Exprs:\n" +
                "    11: DictDefine(9: a1, [<place-holder>])\n" +
                "    12: DictDefine(10: a3, [<place-holder>])");

        sql = "select *" +
                "from s3, unnest(a1, a2, array_map(x -> concat(x, 'abc'), a3)) as unnest(a, b, c) ;";
        plan = getVerboseExplain(sql);
        assertContains(plan, "  |  10 <-> array_map[([9, VARCHAR(65533), true] -> "
                + "concat[([9, VARCHAR(65533), true], 'abc'); args: VARCHAR; result: VARCHAR; args nullable: true; result "
                + "nullable: true], DictDecode([12: a3, ARRAY<INT>, true], [<place-holder>])); args: FUNCTION,INVALID_TYPE; "
                + "result: ARRAY<VARCHAR>; args nullable: true; result nullable: true]\n");
        assertContains(plan, "dict_col=a1,a3");
        assertContains(plan, "  2:TableValueFunction\n" +
                "  |  tableFunctionName: unnest\n" +
                "  |  columns: [unnest]\n" +
                "  |  returnTypes: [INT, INT, VARCHAR]");
    }

    @Test
    public void testAggreagateOrUnique() throws Exception {
        String sql = "select array_length(a1), array_max(a2), array_min(a1), array_distinct(a1), array_sort(a2),\n" +
                "       reverse(a1), array_slice(a2, 2, 4), cardinality(a2)\n" +
                "from s4 where a1[1] = 'Jiangsu' and a2[2] = 'GD' order by v1 limit 2;";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  3:Project\n"
                + "  |  <slot 5> : array_length(17: a1)\n"
                + "  |  <slot 6> : DictDecode(18: a2, [<place-holder>], array_max(18: a2))\n"
                + "  |  <slot 7> : DictDecode(17: a1, [<place-holder>], array_min(17: a1))\n"
                + "  |  <slot 8> : DictDecode(17: a1, [<place-holder>], array_distinct(17: a1))\n"
                + "  |  <slot 9> : DictDecode(18: a2, [<place-holder>], array_sort(18: a2))\n"
                + "  |  <slot 10> : DictDecode(17: a1, [<place-holder>], reverse(17: a1))\n"
                + "  |  <slot 11> : DictDecode(18: a2, [<place-holder>], array_slice(18: a2, 2, 4))\n"
                + "  |  <slot 12> : cardinality(18: a2)\n"
                + "  |  limit: 2\n"
                + "  |  \n"
                + "  2:MERGING-EXCHANGE");

        sql = "select array_length(a1), array_max(a2), array_min(a1), array_distinct(a1), array_sort(a2),\n" +
                "       reverse(a1), array_slice(a2, 2, 4), cardinality(a2)\n" +
                "from s5 where a1[1] = 'Jiangsu' and a2[2] = 'GD' order by v1 limit 2;";
        plan = getFragmentPlan(sql);
        assertContains(plan, "  3:Project\n"
                + "  |  <slot 5> : array_length(17: a1)\n"
                + "  |  <slot 6> : DictDecode(18: a2, [<place-holder>], array_max(18: a2))\n"
                + "  |  <slot 7> : DictDecode(17: a1, [<place-holder>], array_min(17: a1))\n"
                + "  |  <slot 8> : DictDecode(17: a1, [<place-holder>], array_distinct(17: a1))\n"
                + "  |  <slot 9> : DictDecode(18: a2, [<place-holder>], array_sort(18: a2))\n"
                + "  |  <slot 10> : DictDecode(17: a1, [<place-holder>], reverse(17: a1))\n"
                + "  |  <slot 11> : DictDecode(18: a2, [<place-holder>], array_slice(18: a2, 2, 4))\n"
                + "  |  <slot 12> : cardinality(18: a2)\n"
                + "  |  limit: 2\n"
                + "  |  \n"
                + "  2:MERGING-EXCHANGE");
    }

    @Test
    public void testCastStringToArray() throws Exception {
        String sql = "select cast( S_COMMENT as array<string>) from supplier_nullable";
        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("1:Project\n" +
                "  |  <slot 9> : CAST(7: S_COMMENT AS ARRAY<VARCHAR(65533)>)"), plan);

        sql = "select cast( S_COMMENT as array<string>) from supplier_nullable limit 1";
        plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("1:Project\n" +
                "  |  <slot 9> : CAST(7: S_COMMENT AS ARRAY<VARCHAR(65533)>)\n" +
                "  |  limit: 1"), plan);

        sql = "select cast( S_COMMENT as array<array<string>>) from supplier_nullable limit 1";
        plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("1:Project\n" +
                "  |  <slot 9> : CAST(7: S_COMMENT AS ARRAY<ARRAY<VARCHAR(65533)>>)\n" +
                "  |  limit: 1"), plan);
    }

    @Test
    public void testUnnestStringToArray() throws Exception {
        String sql = "select concat(t.a, 'xxx') as name from s2, unnest(s2.a1) as t(a) "
                + "union all "
                + "select concat(v1, 'yyy') as name from s1 as b;";
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("Global Dict Exprs:\n"
                + "    14: DictDefine(13: a1, [<place-holder>])\n"
                + "    15: DictDefine(13: a1, [concat(<place-holder>, 'xxx')])"), plan);
    }

    @Test
    public void testArrayLowCardinalityOptimizationOnLateralLeftJoin() throws Exception {
        String sql = "  select s1.v1, s1.v2, t.a1 a1, t.a2 a2\n" +
                "  from s1 left join unnest(s1.a1, s1.a2)t(a1,a2) on true";
        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  2:Decode\n" +
                "  |  <dict id 9> : <string id 5>\n" +
                "  |  <dict id 10> : <string id 6>\n" +
                "  |  \n" +
                "  1:TableValueFunction\n" +
                "  |  tableFunctionName: unnest\n" +
                "  |  columns: [unnest]\n" +
                "  |  returnTypes: [INT, INT]"), plan);
        ExecPlan execPlan = getExecPlan(sql);
        List<TableFunctionNode> tfNodes = Lists.newArrayList();
        execPlan.getTopFragment().getPlanRoot().collect(TableFunctionNode.class, tfNodes);
        Assertions.assertEquals(1, tfNodes.size());
        TableFunctionNode tableFunctionNode = tfNodes.get(0);
        Assertions.assertTrue(tableFunctionNode.getTableFunction().isLeftJoin());
    }
    @Test
    public void testWindowFunOptimizationInWindowAboveUnnest() throws Exception {
        String sql = "with cte as(\n" +
                "  select s1.v1, s1.v2, t.a1 a1\n" +
                "  from s1,unnest(s1.a1)t(a1) \n" +
                ")\n" +
                "select v1, v2, lead(a1) over(partition by v1 order by v2)\n" +
                "from cte;";
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("  6:Decode\n" +
                "  |  <dict id 9> : <string id 6>\n" +
                "  |  cardinality: 1\n" +
                "  |  \n" +
                "  5:Project\n" +
                "  |  output columns:\n" +
                "  |  1 <-> [1: v1, BIGINT, true]\n" +
                "  |  2 <-> [2: v2, INT, true]\n" +
                "  |  9 <-> [9: lead(5: a1, 1, null), INT, true]\n" +
                "  |  cardinality: 1\n" +
                "  |  \n" +
                "  4:ANALYTIC\n" +
                "  |  functions: [, lead[([8: a1, INT, true], 1, NULL); " +
                "args: INT; result: INT; args nullable: true; result nullable: true], ]\n" +
                "  |  partition by: [1: v1, BIGINT, true]\n" +
                "  |  order by: [2: v2, INT, true] ASC\n" +
                "  |  window: ROWS BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING\n" +
                "  |  cardinality: 1"), plan);
    }

    @Test
    public void testOrderByClauseOptimizationInWindowAboveUnnest() throws Exception {
        String sql = "with cte as(\n" +
                "  select s1.v1, s1.v2, t.a1 a1\n" +
                "  from s1,unnest(s1.a1)t(a1) \n" +
                ")\n" +
                "select v1, a1, lead(v2) over(partition by v1 order by a1)\n" +
                "from cte;";
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("  6:Decode\n" +
                "  |  <dict id 8> : <string id 5>\n" +
                "  |  cardinality: 1\n" +
                "  |  \n" +
                "  5:Project\n" +
                "  |  output columns:\n" +
                "  |  1 <-> [1: v1, BIGINT, true]\n" +
                "  |  6 <-> [6: lead(2: v2, 1, null), INT, true]\n" +
                "  |  8 <-> [8: a1, INT, true]\n" +
                "  |  cardinality: 1\n" +
                "  |  \n" +
                "  4:ANALYTIC\n" +
                "  |  functions: [, lead[([2: v2, INT, true], 1, NULL); " +
                "args: INT; result: INT; args nullable: true; result nullable: true], ]\n" +
                "  |  partition by: [1: v1, BIGINT, true]\n" +
                "  |  order by: [8: a1, INT, true] ASC\n" +
                "  |  window: ROWS BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING\n" +
                "  |  cardinality: 1"), plan);
    }

    @Test
    public void testSupportedWindowFunctions() throws Exception {
        String sqlFmt = "with cte as(\n" +
                "  select s1.v1, s1.v2, t.a1 a1\n" +
                "  from s1,unnest(s1.a1)t(a1) \n" +
                ")\n" +
                "select v1, a1, {WINDOW_FUN}(a1) over(partition by v1 order by a1)\n" +
                "from cte;";

        String[] windowFuncs = new String[] {
                FunctionSet.LEAD,
                FunctionSet.LAG,
                FunctionSet.FIRST_VALUE,
                FunctionSet.LAST_VALUE,
                FunctionSet.MAX,
                FunctionSet.MIN,
                FunctionSet.COUNT};

        for (String wf : windowFuncs) {
            String q = sqlFmt.replace("{WINDOW_FUN}", wf);
            String plan = getVerboseExplain(q);
            String[] lines = plan.split("\n");
            List<Integer> decodeNodeLines = IntStream.range(0, lines.length).boxed()
                    .filter(lineno -> lines[lineno]
                            .matches("^\\s*\\d+:Decode\\s*$"))
                    .collect(Collectors.toList());

            List<Integer> analyticNodeLines = IntStream.range(0, lines.length).boxed()
                    .filter(lineno -> lines[lineno]
                            .matches("^\\s*\\d+:ANALYTIC\\s*$"))
                    .collect(Collectors.toList());
            Assertions.assertEquals(1, decodeNodeLines.size(), plan);
            Assertions.assertEquals(1, analyticNodeLines.size(), plan);
            Assertions.assertTrue(decodeNodeLines.get(0) < analyticNodeLines.get(0), plan);
        }
    }

    @Test
    public void testNotSupportedWindowFunctions() throws Exception {
        String sqlFmt = "with cte as(\n" +
                "  select s1.v1, s1.v2, t.a1 a1\n" +
                "  from s1,unnest(s1.a1)t(a1) \n" +
                ")\n" +
                "select v1, a1, {WINDOW_FUN}(a1) over(partition by v1)\n" +
                "from cte;";

        String[] windowFuncs = new String[] {
                FunctionSet.SUM,
                FunctionSet.AVG,
        };

        for (String wf : windowFuncs) {
            String q = sqlFmt.replace("{WINDOW_FUN}", wf);
            String plan = getVerboseExplain(q);
            String[] lines = plan.split("\n");
            List<Integer> decodeNodeLines = IntStream.range(0, lines.length).boxed()
                    .filter(lineno -> lines[lineno]
                            .matches("^\\s*\\d+:Decode\\s*$"))
                    .collect(Collectors.toList());

            List<Integer> analyticNodeLines = IntStream.range(0, lines.length).boxed()
                    .filter(lineno -> lines[lineno]
                            .matches("^\\s*\\d+:ANALYTIC\\s*$"))
                    .collect(Collectors.toList());
            Assertions.assertEquals(1, decodeNodeLines.size(), plan);
            Assertions.assertEquals(1, analyticNodeLines.size(), plan);
            Assertions.assertTrue(decodeNodeLines.get(0) > analyticNodeLines.get(0), plan);
        }
    }

    @Test
    public void testWindowFunctionsIgnoreNulls() throws Exception {
        String sqlFmt = "with cte as(\n" +
                "  select s1.v1, s1.v2, t.a1 a1\n" +
                "  from s1,unnest(s1.a1)t(a1) \n" +
                ")\n" +
                "select v1, a1, {WINDOW_FUN}(a1 ignore nulls) over(partition by v1)\n" +
                "from cte;";

        String[] windowFuncs = new String[] {
                FunctionSet.LEAD,
                FunctionSet.LAG,
                FunctionSet.FIRST_VALUE,
                FunctionSet.LAST_VALUE
        };

        for (String wf : windowFuncs) {
            String q = sqlFmt.replace("{WINDOW_FUN}", wf);
            ExecPlan plan = getExecPlan(q);
            List<AnalyticEvalNode> analyticEvalNodes = Lists.newArrayList();
            plan.getTopFragment().getPlanRoot().collect(AnalyticEvalNode.class, analyticEvalNodes);
            Assertions.assertEquals(1, analyticEvalNodes.size());
            Assertions.assertEquals(1, analyticEvalNodes.get(0).getAnalyticFnCalls().size());
            FunctionCallExpr expr = (FunctionCallExpr) analyticEvalNodes.get(0).getAnalyticFnCalls().get(0);
            Assertions.assertTrue(expr.getIgnoreNulls());
        }
    }

    @Test
    public void testNotSupportedWindowFunctionLeadLagWithSpecifiedDefaultValue() throws Exception {
        String sqlFmt = "with cte as(\n" +
                "  select s1.v1, s1.v2, t.a1 a1\n" +
                "  from s1,unnest(s1.a1)t(a1) \n" +
                ")\n" +
                "select v1, a1, {WINDOW_FUN}(a1, 1, 'ABCD') over(partition by v1)\n" +
                "from cte;";

        String[] windowFuncs = new String[] {
                FunctionSet.LEAD,
                FunctionSet.LAG
        };

        for (String wf : windowFuncs) {
            String q = sqlFmt.replace("{WINDOW_FUN}", wf);
            String plan = getVerboseExplain(q);
            String[] lines = plan.split("\n");
            List<Integer> decodeNodeLines = IntStream.range(0, lines.length).boxed()
                    .filter(lineno -> lines[lineno]
                            .matches("^\\s*\\d+:Decode\\s*$"))
                    .collect(Collectors.toList());

            List<Integer> analyticNodeLines = IntStream.range(0, lines.length).boxed()
                    .filter(lineno -> lines[lineno]
                            .matches("^\\s*\\d+:ANALYTIC\\s*$"))
                    .collect(Collectors.toList());
            Assertions.assertEquals(1, decodeNodeLines.size(), plan);
            Assertions.assertEquals(1, analyticNodeLines.size(), plan);
            Assertions.assertTrue(decodeNodeLines.get(0) > analyticNodeLines.get(0), plan);
        }
    }
    @Test
    public void testdWindowFunctionCount() throws Exception {
        String sql1 = "with cte as(\n" +
                "  select s1.v1, s1.v2, t.a1 a1\n" +
                "  from s1,unnest(s1.a1)t(a1) \n" +
                ")\n" +
                "select v1, count(a1) over (partition by v1)\n" +
                "from cte;";

        String sql2 = "with cte as(\n" +
                "  select s1.v1, s1.v2, t.a1 a1\n" +
                "  from s1,unnest(s1.a1)t(a1) \n" +
                ")\n" +
                "select v1, count(a1) over (partition by v1)\n" +
                "from cte;";

        String plan1 = getVerboseExplain(sql1);
        Assertions.assertTrue(plan1.contains("  5:Project\n" +
                "  |  output columns:\n" +
                "  |  1 <-> [1: v1, BIGINT, true]\n" +
                "  |  6 <-> [6: count(5: a1), BIGINT, false]\n" +
                "  |  cardinality: 1\n" +
                "  |  \n" +
                "  4:ANALYTIC\n" +
                "  |  functions: [, count[([8: a1, INT, true]); args: INT; result: BIGINT;" +
                " args nullable: true; result nullable: false], ]\n" +
                "  |  partition by: [1: v1, BIGINT, true]\n" +
                "  |  cardinality: 1"), plan1);
        String plan2 = getVerboseExplain(sql2);
        Assertions.assertTrue(plan2.contains("  5:Project\n" +
                "  |  output columns:\n" +
                "  |  1 <-> [1: v1, BIGINT, true]\n" +
                "  |  6 <-> [6: count(5: a1), BIGINT, false]\n" +
                "  |  cardinality: 1\n" +
                "  |  \n" +
                "  4:ANALYTIC\n" +
                "  |  functions: [, count[([8: a1, INT, true]); args: INT; result: BIGINT;" +
                " args nullable: true; result nullable: false], ]\n" +
                "  |  partition by: [1: v1, BIGINT, true]\n" +
                "  |  cardinality: 1"), plan2);
    }

    @Test
    public void testPartitionByClauseOptimizationInWindowAboveUnnest() throws Exception {
        String sql = "with cte as(\n" +
                "  select s1.v1, s1.v2, t.a1 a1\n" +
                "  from s1,unnest(s1.a1)t(a1) \n" +
                ")\n" +
                "select v1, a1, lead(v2) over(partition by a1 order by v1)\n" +
                "from cte;";
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("  6:Decode\n" +
                "  |  <dict id 8> : <string id 5>\n" +
                "  |  cardinality: 1\n" +
                "  |  \n" +
                "  5:Project\n" +
                "  |  output columns:\n" +
                "  |  1 <-> [1: v1, BIGINT, true]\n" +
                "  |  6 <-> [6: lead(2: v2, 1, null), INT, true]\n" +
                "  |  8 <-> [8: a1, INT, true]\n" +
                "  |  cardinality: 1\n" +
                "  |  \n" +
                "  4:ANALYTIC\n" +
                "  |  functions: [, lead[([2: v2, INT, true], 1, NULL); args: INT; result: INT; " +
                "args nullable: true; result nullable: true], ]\n" +
                "  |  partition by: [8: a1, INT, true]\n" +
                "  |  order by: [1: v1, BIGINT, true] ASC\n" +
                "  |  window: ROWS BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING\n" +
                "  |  cardinality: 1"), plan);
    }

    @Test
    public void testOptimizationInWindowAboveUnnest() throws Exception {
        String sql = "with cte as(\n" +
                "  select s1.v1, s1.v2, t.a1 a1, t.a2 a2\n" +
                "  from s1,unnest(s1.a1, s1.a2)t(a1,a2) \n" +
                ")\n" +
                "select v1, v2, a1, a2, lead(a1) over(partition by a2 order by substr(a1, 1, 3))\n" +
                "from cte;";
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("  7:Decode\n" +
                "  |  <dict id 17> : <string id 9>\n" +
                "  |  <dict id 19> : <string id 12>\n" +
                "  |  <dict id 16> : <string id 6>\n" +
                "  |  cardinality: 1\n" +
                "  |  \n" +
                "  6:Project\n" +
                "  |  output columns:\n" +
                "  |  7 <-> [7: v1, BIGINT, true]\n" +
                "  |  8 <-> [8: v2, INT, true]\n" +
                "  |  16 <-> [16: a2, INT, true]\n" +
                "  |  17 <-> [17: a1, INT, true]\n" +
                "  |  19 <-> [19: lead(9: a1, 1, null), INT, true]\n" +
                "  |  cardinality: 1\n" +
                "  |  \n" +
                "  5:ANALYTIC\n" +
                "  |  functions: [, lead[([17: a1, INT, true], 1, NULL); args: INT; result: INT; " +
                "args nullable: true; result nullable: true], ]\n" +
                "  |  partition by: [16: a2, INT, true]\n" +
                "  |  order by: [18: substr, INT, true] ASC\n" +
                "  |  window: ROWS BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING\n" +
                "  |  cardinality: 1"), plan);
    }

    @Test
    public void testLeadLagUsingArrayAsParameterType() throws Exception {

        String sql = "select /*+SET_VAR(array_low_cardinality_optimize=true)*/ v1, v2," +
                " lead(a1) over(partition by v1 order by v2)\n" +
                "  from s1;";
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("  4:Decode\n" +
                "  |  <dict id 7> : <string id 5>\n" +
                "  |  cardinality: 1\n" +
                "  |  \n" +
                "  3:Project\n" +
                "  |  output columns:\n" +
                "  |  1 <-> [1: v1, BIGINT, true]\n" +
                "  |  2 <-> [2: v2, INT, true]\n" +
                "  |  7 <-> [7: lead(3: a1, 1, null), ARRAY<INT>, true]\n" +
                "  |  cardinality: 1\n" +
                "  |  \n" +
                "  2:ANALYTIC\n" +
                "  |  functions: [, lead[([6: a1, ARRAY<INT>, true], 1, NULL); " +
                "args: INVALID_TYPE; result: ARRAY<INT>; args nullable: true; result nullable: true], ]\n" +
                "  |  partition by: [1: v1, BIGINT, true]"));
    }

    // Regression for the LambdaArgument transformed-ref cache refactor (issue #72831 / PR #72832).
    // Two array_map calls reuse the same lambda argument name `x` on different array<varchar>
    // columns of the low-cardinality-eligible table s3. The two LambdaArgument AST nodes are
    // distinct instances; the factory-scoped IdentityHashMap cache must give each its own
    // ColumnRefOperator. A name-keyed cache (or any cache that conflates AST identity) would
    // collapse the two `x`s into one slot id, mixing the two lambda bodies' argument bindings.
    @Test
    public void testLambdaOverLowCardinalityArray() throws Exception {
        String sql = "select array_map(x -> upper(x), a1), array_map(x -> lower(x), a3) "
                + "from s3 where v1 > 0;";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "upper");
        assertContains(plan, "lower");
        // Exactly two array_map operators survived translation + optimization.
        Assertions.assertEquals(2, plan.split("array_map\\[", -1).length - 1,
                "expected two array_map operators, plan was:\n" + plan);
        // Core invariant: the two lambdas' argument slot ids must differ. The plan format is
        // `array_map[([<slot-id>, VARCHAR... -> ...`. If a future change collapses the cache
        // by name instead of identity, both would render with the same slot id and this fails.
        java.util.regex.Matcher m = java.util.regex.Pattern
                .compile("array_map\\[\\(\\[(\\d+),\\s*VARCHAR")
                .matcher(plan);
        Assertions.assertTrue(m.find(), "first array_map arg slot not found, plan was:\n" + plan);
        String firstSlot = m.group(1);
        Assertions.assertTrue(m.find(), "second array_map arg slot not found, plan was:\n" + plan);
        String secondSlot = m.group(1);
        Assertions.assertNotEquals(firstSlot, secondSlot,
                "two array_map calls reusing arg name `x` must get distinct slot ids, plan was:\n" + plan);
    }

    @Test
    public void testArrayFunctionsWithConstant() throws Exception {
        String sql = """
                SELECT  ARRAY_CONTAINS(S_ADDRESS, 'A'),
                        ARRAY_CONTAINS_ALL(S_ADDRESS, ['B', 'C']),
                        ARRAY_CONTAINS_SEQ(S_ADDRESS, ['A', 'C']),
                        ARRAY_INTERSECT(S_ADDRESS, ['B', 'C']),
                        ARRAY_POSITION(S_ADDRESS, 'D'),
                        ARRAY_REMOVE(S_ADDRESS, 'A')
                FROM supplier_nullable;
                """;

        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  1:Project\n" +
                "  |  <slot 9> : array_contains(15: S_ADDRESS, dict_encode('A', 15))\n" +
                "  |  <slot 10> : array_contains_all(15: S_ADDRESS, [dict_encode('B', 15),dict_encode('C', 15)])\n" +
                "  |  <slot 11> : array_contains_seq(15: S_ADDRESS, [dict_encode('A', 15),dict_encode('C', 15)])\n" +
                "  |  <slot 12> : DictDecode(15: S_ADDRESS, [<place-holder>], " +
                "array_intersect(15: S_ADDRESS, [dict_encode('B', 15),dict_encode('C', 15)]))\n" +
                "  |  <slot 13> : array_position(15: S_ADDRESS, dict_encode('D', 15))\n" +
                "  |  <slot 14> : DictDecode(15: S_ADDRESS, [<place-holder>], " +
                "array_remove(15: S_ADDRESS, dict_encode('A', 15)))"), plan);
    }

    // A function over constant arrays has no dict column. It must stay as it is in the dict expression around it, not
    // fold to its first argument, which has another type.
    @Test
    public void testConstantArrayFunctionInDictExpr() throws Exception {
        String sql = "select x, count(*) from (select case when S_COMMENT = 'q' then 'x' "
                + "when array_contains_seq([1,2],[3]) then 'y' "
                + "else ['a','b'][1] end x from supplier_nullable) t group by x";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "Global Dict Exprs:");
        String dictExprs = plan.substring(plan.indexOf("Global Dict Exprs:"));
        assertContains(dictExprs, "array_contains_seq");
        assertContains(dictExprs, "['a','b'][1]");
        assertNotContains(dictExprs, "WHEN [1,2] THEN");
    }

    @Test
    public void testArrayFunctionsWithConstantDerivedDict() throws Exception {
        String sql = """
                WITH CTE AS (
                    SELECT ARRAY_AGG(UPPER(S_COMMENT)) AS arr
                    FROM supplier_nullable
                )
                SELECT  ARRAY_CONTAINS(arr, 'A'),
                        ARRAY_CONTAINS_ALL(arr, ['B', 'C']),
                        ARRAY_CONTAINS_SEQ(arr, ['A', 'C']),
                        ARRAY_INTERSECT(arr, ['B', 'C']),
                        ARRAY_POSITION(arr, 'D'),
                        ARRAY_REMOVE(arr, 'A')
                FROM CTE;
                """;

        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("3:Project\n" +
                "  |  <slot 11> : array_contains(22: array_agg, dict_encode('A', 22))\n" +
                "  |  <slot 12> : array_contains_all(22: array_agg, [dict_encode('B', 22),dict_encode('C', 22)])\n" +
                "  |  <slot 13> : array_contains_seq(22: array_agg, [dict_encode('A', 22),dict_encode('C', 22)])\n" +
                "  |  <slot 14> : DictDecode(22: array_agg, [<place-holder>], " +
                "array_intersect(22: array_agg, [dict_encode('B', 22),dict_encode('C', 22)]))\n" +
                "  |  <slot 15> : array_position(22: array_agg, dict_encode('D', 22))\n" +
                "  |  <slot 16> : DictDecode(22: array_agg, [<place-holder>], " +
                "array_remove(22: array_agg, dict_encode('A', 22)))\n" +
                "  |  \n" +
                "  2:AGGREGATE (update finalize)\n" +
                "  |  output: array_agg(21: UPPER)\n" +
                "  |  group by: \n" +
                "  |  \n" +
                "  1:Project\n" +
                "  |  <slot 21> : DictDefine(20: S_COMMENT, [upper(<place-holder>)])\n" +
                "  |  "), plan);
    }

    @Test
    public void testArrayFunctionsWithConstantArray() throws Exception {
        String sql = """
                SELECT  ARRAY_CONTAINS(['A', 'B'], S_COMMENT)
                FROM supplier_nullable
                ORDER BY S_COMMENT;
                """;
        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  1:Project\n" +
                "  |  <slot 9> : array_contains(['A','B'], DictDecode(10: S_COMMENT, [<place-holder>]))\n" +
                "  |  <slot 10> : 10: S_COMMENT"), plan);
    }

    @Test
    public void testArrayFunctionsWithNonConstantInput() throws Exception {
        String sql = """
                SELECT  ARRAY_INTERSECT(S_ADDRESS, ARRAY_DISTINCT(S_ADDRESS))
                FROM supplier_nullable
                """;
        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("1:Project\n" +
                "  |  <slot 9> : DictDecode(10: S_ADDRESS, [<place-holder>], " +
                "array_intersect(10: S_ADDRESS, array_distinct(10: S_ADDRESS)))"), plan);
    }
}
