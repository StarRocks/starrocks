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
import com.starrocks.utframe.StarRocksAssert;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class ComplexTypePrunePlanTest extends PlanTestBase {

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        StarRocksAssert starRocksAssert = new StarRocksAssert(connectContext);
        FeConstants.runningUnitTest = true;
        starRocksAssert.withTable("create table test(c0 INT, " +
                "c1 struct<a int, b array<struct<a int, b int>>>," +
                "c2 struct<a int, b int>," +
                "c3 struct<a int, b int, c struct<a int, b int>, d array<int>>) " +
                "duplicate key(c0) distributed by hash(c0) buckets 1 " +
                "properties('replication_num'='1');");
        starRocksAssert.withTable("create table test1(c0 INT, " +
                "c1 struct<a int, b array<struct<a int, b int>>>," +
                "c2 struct<a int, b int>," +
                "c2_0 struct<a int, b varchar(10)>, " +
                "c3 struct<a int, b int, c struct<a int, b int>, d array<int>>) " +
                "duplicate key(c0) distributed by hash(c0) buckets 1 " +
                "properties('replication_num'='1');");
        starRocksAssert.withTable("create table array_struct_nest(c1 int, " +
                "c2 array<struct<c2_sub1 int, c2_sub2 int>>, " +
                "c3 struct<c3_sub1 array<struct<c3_sub1_sub1 int, c3_sub1_sub2 int>>, c3_sub2 int>) " +
                "duplicate key(c1) distributed by hash(c1) buckets 1 " +
                "properties('replication_num'='1');");
        starRocksAssert.withTable("create table index_struct_nest(c1 int,\n" +
                "index_struct array<struct<`index` bigint(20), char_col varchar(1048576)>>)\n" +
                "duplicate key(c1) distributed by hash(c1) buckets 1\n" +
                "properties('replication_num'='1')");
        FeConstants.runningUnitTest = false;
    }

    @BeforeEach
    public void setup() throws Exception {
        connectContext.getSessionVariable().setEnablePruneComplexTypes(true);
        connectContext.getSessionVariable().setEnablePruneComplexTypesInUnnest(true);
        connectContext.getSessionVariable().setCboPruneSubfield(true);
    }

    @Test
    public void testStruct() throws Exception {
        String sql = "select * from test1 union all select * from test1";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "0:UNION\n" +
                "  |  \n" +
                "  |----4:EXCHANGE\n" +
                "  |    \n" +
                "  2:EXCHANGE");
        sql = "select c2 from test1 union all select c2_0 from test1";
        plan = getFragmentPlan(sql);
        assertContains(plan, "CAST(3: c2 AS struct<a int(11), b varchar>)");

        sql = "select index_struct[1].`index` from index_struct_nest";
        plan = getFragmentPlan(sql);
        assertContains(plan, "1:Project\n" +
                "  |  <slot 3> : 2: index_struct[1].index[true]");
    }

    @Test
    public void testSubfield() throws Exception {
        String sql = "select c1.a from test";
        assertVerbosePlanContains(sql, "[/c1/a]");

        connectContext.getSessionVariable().setEnablePruneComplexTypes(false);
        assertVerbosePlanContains(sql, "Pruned type: 2 <-> [STRUCT<a int(11), b ARRAY<STRUCT<a int(11), b int(11)>>>]");
    }

    @Test
    public void testStructMultiSelect() throws Exception {
        String sql = "select c2.a, c2.b from test";
        assertVerbosePlanContains(sql, "Pruned type: 3 <-> [STRUCT<a int(11), b int(11)>]");
    }

    @Test
    public void testSubfieldWindow() throws Exception {
        String sql = "select c3.a, row_number() over (partition by c0 order by c2.a) from test";
        assertVerbosePlanContains(sql, "[/c2/a, /c3/a]");
    }

    @Test
    public void testSelectArrayStruct() throws Exception {
        String sql = "select c1.b[10].a from test";
        assertVerbosePlanContains(sql, "ColumnAccessPath: [/c1/b/INDEX/a]");
    }

    @Test
    public void testJoinOn() throws Exception {
        String sql = "select t1.c0 from test as t1 join test as t2 on t1.c2.a=t2.c2.a";
        assertVerbosePlanContains(sql, "[/c2/a]");
    }

    @Test
    public void testAggregate() throws Exception {
        String sql = "select sum(c2.a) as t from test";
        assertVerbosePlanContains(sql, "[/c2/a]");

        sql = "select sum(c2.b) as t from test group by c2.a";
        assertVerbosePlanContains(sql, "Pruned type: 3 <-> [STRUCT<a int(11), b int(11)>]");

        sql = "select count(c1.b[10].a) from test";
        assertVerbosePlanContains(sql, "[/c1/b/INDEX/a]");

        sql = "select count(c3.c.b) from test group by c1.a, c2.b";
        assertVerbosePlanContains(sql, "[/c1/a, /c2/b, /c3/c/b]");

        sql = "select sum(c3.c.b + c2.a) as t from test group by c1.a, c2.b";
        assertVerbosePlanContains(sql, "[/c1/a, /c2/a, /c2/b, /c3/c/b]");
    }

    @Test
    public void testSelectPredicate() throws Exception {
        String sql = "select c0 from test where (c0+c2.a)>5";
        assertVerbosePlanContains(sql, "[struct<a int(11), b int(11)>]");
    }

    @Test
    public void testSelectStar() throws Exception {
        FeConstants.runningUnitTest = true;
        String sql = "select *, c1.b[10].a from test";
        assertVerbosePlanContains(sql, "Pruned type: 2 <-> [STRUCT<a int(11), b ARRAY<STRUCT<a int(11), b int(11)>>>]");
        assertVerbosePlanContains(sql, "Pruned type: 3 <-> [STRUCT<a int(11), b int(11)>]");
        assertVerbosePlanContains(sql,
                "Pruned type: 4 <-> [STRUCT<a int(11), b int(11), c STRUCT<a int(11), b int(11)>, d ARRAY<int(11)>>]");
        sql = "select * from index_struct_nest where index_struct[1].`index` = 5";
        assertVerbosePlanContains(sql, "2 <-> [ARRAY<struct<index bigint(20), char_col varchar(1048576)>>]");
        sql = "select index_struct from index_struct_nest where index_struct[1].`index` = 5";
        assertVerbosePlanContains(sql, "2 <-> [ARRAY<struct<index bigint(20), char_col varchar(1048576)>>]");
        FeConstants.runningUnitTest = false;
    }

    @Test
    public void testCommonSubOperator() throws Exception {
        FeConstants.runningUnitTest = true;
        // test for CommonSubOperator
        String sql = "select abs(index_struct[1].`index`) + abs(index_struct[1].`index`) from index_struct_nest";
        assertVerbosePlanContains(sql, "Pruned type: 2 <-> [ARRAY<struct<index bigint(20)>>]");
        FeConstants.runningUnitTest = false;
    }

    @Test
    public void testSubQuery() throws Exception {
        String sql = "select c2.a from (select c1, c2 from test) t";
        assertVerbosePlanContains(sql, "[/c2/a]");
        sql = "select t1.a, rn from (select c3.c as t1, row_number() over" +
                " (partition by c0 order by c2.a) as rn from test) as t";
        assertVerbosePlanContains(sql, "[/c2/a, /c3/c/a]");
    }

    @Test
    public void testStructWithWindow() throws Exception {
        String sql = "select sum(c2.b) over(partition by c2.a order by c0) from test";
        assertPlanContains(sql, " 3:ANALYTIC\n" +
                "  |  functions: [, sum(7: c2.b[true]), ]\n" +
                "  |  partition by: 9: c2.a\n" +
                "  |  order by: 1: c0 ASC\n" +
                "  |  window: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW");

        sql = "select sum(c0) over(partition by c2.a order by c2.b) from test";
        assertPlanContains(sql, " 3:ANALYTIC\n" +
                "  |  functions: [, sum(5: c0), ]\n" +
                "  |  partition by: 9: c2.a\n" +
                "  |  order by: 10: c2.b ASC\n" +
                "  |  window: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW");

        sql = "select sum(c1.b[10].b) over(partition by c2.a order by c2.b) from test";
        assertPlanContains(sql, "3:ANALYTIC\n" +
                "  |  functions: [, sum(6: c1.b[true][10].b[true]), ]\n" +
                "  |  partition by: 9: c2.a\n" +
                "  |  order by: 10: c2.b ASC\n" +
                "  |  window: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW");
    }

    @Test
    public void testExcept() throws Exception {
        String sql = "select c2.a + 1 from test except select c3.a from test";
        assertVerbosePlanContains(sql, "[/c3/a]");
        assertVerbosePlanContains(sql, "[/c2/a]");
    }

    @Test
    public void testIntersect() throws Exception {
        String sql = "select c2.a + 1 from test intersect select c3.a from test";
        assertVerbosePlanContains(sql, "[/c3/a]");
        assertVerbosePlanContains(sql, "[/c2/a]");
    }

    @Test
    public void testLambda() throws Exception {
        String sql = "select array_map(x->x, [])";
        assertVerbosePlanContains(sql, "[]");
        sql = "select array_map(x->x+1, c3.d) from test";
        assertVerbosePlanContains(sql, "[/c3/d]");
        sql = "select array_sortby(x->x+1, c3.d) from test";
        assertVerbosePlanContains(sql, "[/c3/d]");
        sql = "select array_filter((x,y) -> x<y, c3.d, c3.d) from test";
        assertVerbosePlanContains(sql, "[/c3/d]");
        sql = "select map_values(col_map), map_keys(col_map) from (select map_from_arrays([],[]) as col_map)A";
        assertPlanContains(sql, "<slot 4> : map_keys(map_from_arrays(CAST([] AS ARRAY<BOOLEAN>), CAST([] AS ARRAY<BOOLEAN>)))");
    }

    @Test
    public void testCast() throws Exception {
        String sql = "select cast(row(null, null, null) as STRUCT<a int, b MAP<int, int>, c ARRAY<INT>>); ";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "cast(row[(NULL, NULL, NULL); args: BOOLEAN,BOOLEAN,BOOLEAN; " +
                "result: struct<col1 boolean, col2 boolean, col3 boolean>; args nullable: true; result nullable: true] " +
                "as struct<a int(11), b map<int(11),int(11)>, c array<int(11)>>)");
    }

    @Test
    public void testCastArrayIndex() throws Exception {
        String sql = "select c1.b[cast('  111   ' as bigint)] from test";
        String plan = getVerboseExplain(sql);
        assertCContains(plan, "1:Project\n" +
                "  |  output columns:\n" +
                "  |  5 <-> 2: c1.b[true][111]",
                "Pruned type: 2 <-> [struct<a int(11), b array<struct<a int(11), b int(11)>>>]");
    }

    @Test
    public void testNoProjectOnTF() throws Exception {
        FeConstants.runningUnitTest = true;
        // no project on input, and no project on tf, no prune
        String sql = "select c2_struct from array_struct_nest, unnest(c2) as t(c2_struct);";
        assertVerbosePlanContains(sql, "[ARRAY<struct<c2_sub1 int(11), c2_sub2 int(11)>>]");
        sql = "select c2 from array_struct_nest, unnest(c2) as t(c2_struct);";
        assertVerbosePlanContains(sql, "[ARRAY<struct<c2_sub1 int(11), c2_sub2 int(11)>>]");
        sql = "select c2, c2_struct from array_struct_nest, unnest(c2) as t(c2_struct);";
        assertVerbosePlanContains(sql, "[ARRAY<struct<c2_sub1 int(11), c2_sub2 int(11)>>]");
        // project on input, no project on tf, prune
        sql = "select c3_struct from array_struct_nest, unnest(c3.c3_sub1) as t(c3_struct);";
        assertVerbosePlanContains(sql, "[struct<c3_sub1 array<struct<c3_sub1_sub1 int(11), c3_sub1_sub2 int(11)>>>]");
        // output contains the complete column, no prune
        sql = "select c3 from array_struct_nest, unnest(c3.c3_sub1) as t(c3_struct);";
        assertVerbosePlanContains(sql, "[struct<c3_sub1 array<struct<c3_sub1_sub1 int(11), " +
                "c3_sub1_sub2 int(11)>>, c3_sub2 int(11)>]");
        sql = "select c3, c3_struct from array_struct_nest, unnest(c3.c3_sub1) as t(c3_struct);";
        assertVerbosePlanContains(sql, "[struct<c3_sub1 array<struct<c3_sub1_sub1 int(11), " +
                "c3_sub1_sub2 int(11)>>, c3_sub2 int(11)>]");
        FeConstants.runningUnitTest = false;
    }

    @Test
    public void testProjectOnTF() throws Exception {
        FeConstants.runningUnitTest = true;
        // UNNEST reads the whole c2 array, so no access path is pushed down and the element type
        // has to stay as wide as what BE materializes, even though only c2_sub1 is read
        String sql = "select c2_struct.c2_sub1 from array_struct_nest, unnest(c2) as t(c2_struct);";
        assertVerbosePlanContains(sql, "[ARRAY<struct<c2_sub1 int(11), c2_sub2 int(11)>>]");
        // no project on input, and project on tf all subfiled, no prune
        sql = "select c2_struct.c2_sub1, c2_struct.c2_sub2 from array_struct_nest, unnest(c2) as t(c2_struct);";
        assertVerbosePlanContains(sql, "[ARRAY<struct<c2_sub1 int(11), c2_sub2 int(11)>>]");
        sql = "select c2_struct, c2_struct.c2_sub2 from array_struct_nest, unnest(c2) as t(c2_struct);";
        assertVerbosePlanContains(sql, "[ARRAY<struct<c2_sub1 int(11), c2_sub2 int(11)>>]");
        // project on input, project on tf, prune
        sql = "select c3_struct.c3_sub1_sub1 from array_struct_nest, unnest(c3.c3_sub1) as t(c3_struct);";
        assertVerbosePlanContains(sql, "[struct<c3_sub1 array<struct<c3_sub1_sub1 int(11)>>>]");
        // project on input, project on tf but all subfiled, prune
        sql = "select c3_struct.c3_sub1_sub1, c3_struct.c3_sub1_sub2 from array_struct_nest, unnest(c3.c3_sub1) as t(c3_struct);";
        assertVerbosePlanContains(sql, "[struct<c3_sub1 array<struct<c3_sub1_sub1 int(11), c3_sub1_sub2 int(11)>>>]");
        sql = "select c3_struct.c3_sub1_sub1, c3_struct from array_struct_nest, unnest(c3.c3_sub1) as t(c3_struct);";
        assertVerbosePlanContains(sql, "[struct<c3_sub1 array<struct<c3_sub1_sub1 int(11), c3_sub1_sub2 int(11)>>>]");
        FeConstants.runningUnitTest = false;
    }

    @Test
    public void testNoOutputOnTF() throws Exception {
        FeConstants.runningUnitTest = true;
        String sql = "select c1 from array_struct_nest, unnest(c2) as t(c2_struct) where c2_struct.c2_sub1 > 0;";
        assertVerbosePlanContains(sql, "[ARRAY<struct<c2_sub1 int(11), c2_sub2 int(11)>>]");
        sql = "select c1 from array_struct_nest, unnest(c3.c3_sub1) as t(c3_struct) where c3_struct.c3_sub1_sub1 > 0;";
        assertVerbosePlanContains(sql, "[struct<c3_sub1 array<struct<c3_sub1_sub1 int(11)>>>]");
        FeConstants.runningUnitTest = false;
    }

    @Test
    public void testUnnestComplex() throws Exception {
        FeConstants.runningUnitTest = true;
        String sql = "select c3_struct.c3_sub1_sub1 from array_struct_nest, unnest(c2) as t(c_struct), " +
                "unnest(c3.c3_sub1) as tt(c3_struct) where c_struct.c2_sub1 > 10";
        assertVerbosePlanContains(sql, "[ARRAY<struct<c2_sub1 int(11), c2_sub2 int(11)>>]");
        assertVerbosePlanContains(sql, "[struct<c3_sub1 array<struct<c3_sub1_sub1 int(11)>>>]");
        FeConstants.runningUnitTest = false;
    }

    @Test
    public void testPruneBoundaryAfterColumnRename() throws Exception {
        // An access path is rooted at the column's storage id, and a rename does not change that id -
        // only the name. If the prune boundary were decided by the current name, a renamed column
        // would stop being recognised as backed by a path: FE would keep the declared type full while
        // BE still prunes the scan schema by the path, which is the same width disagreement as an
        // unbacked narrowing, only the other way round.
        FeConstants.runningUnitTest = true;
        starRocksAssert.withTable("create table array_struct_rename(c1 int, " +
                "c2 array<struct<c2_sub1 int, c2_sub2 int>>) " +
                "duplicate key(c1) distributed by hash(c1) buckets 1 " +
                "properties('replication_num'='1')");
        try {
            starRocksAssert.ddl("alter table array_struct_rename rename column c2 to c2_new");
            String sql = "select c2_new[1].c2_sub1 from array_struct_rename";
            String plan = getVerboseExplain(sql);
            // the path is still rooted at the original column id ...
            assertContains(plan, "ColumnAccessPath: [/c2/INDEX/c2_sub1]");
            // ... and the declared type narrows in lockstep with it
            assertContains(plan, "[ARRAY<struct<c2_sub1 int(11)>>]");
        } finally {
            starRocksAssert.dropTable("array_struct_rename");
            FeConstants.runningUnitTest = false;
        }
    }

    @Test
    public void testUnnestCrossJoin() throws Exception {
        FeConstants.runningUnitTest = true;
        String sql = "select c3_struct.c3_sub1_sub1 from array_struct_nest cross join " +
                "unnest(c3.c3_sub1) as t(c3_struct) where c1 > 0;";
        assertVerbosePlanContains(sql, "[struct<c3_sub1 array<struct<c3_sub1_sub1 int(11)>>>]");
        FeConstants.runningUnitTest = false;
    }

    // Reproduces SIGSEGV scenario where two UNNESTs share the same input array column.
    @Test
    public void testTwoUnnestsOnSameArrayColumn() throws Exception {
        FeConstants.runningUnitTest = true;
        String sql = "select count(c1), sum(case when t2.c2_sub2 is not null then 1 else 0 end) " +
                "from array_struct_nest, unnest(c2) as t(t1), unnest(c2) as tt(t2) " +
                "where t1.c2_sub1 = 5";
        String plan = getVerboseExplain(sql);
        // After fix: both c2_sub1 (used by t1.c2_sub1 in WHERE) and c2_sub2 (used by t2.c2_sub2) must
        // be retained in the pruned type, otherwise BE crashes when reading the missing field.
        assertVerbosePlanContains(sql, "[ARRAY<struct<c2_sub1 int(11), c2_sub2 int(11)>>]");
        FeConstants.runningUnitTest = false;
    }

    @Test
    public void testUnnestResultTypeMatchesInputWidth() throws Exception {
        FeConstants.runningUnitTest = true;
        // The unnest INPUT array element and the unnest OUTPUT (returnTypes) must always describe the
        // same width, otherwise the emitted struct differs from its input element and BE hits a
        // StructColumn::append field-count mismatch. UNNEST reads the whole c2 array, so no
        // ColumnAccessPath survives for it and BE materializes the full element from the tablet
        // schema - both stay full. For c3 the path /c3/c3_sub1 is pushed down, but it ends at the
        // array, so BE still materializes the full element and the output stays full too.
        String sql = "select c2_struct.c2_sub1 from array_struct_nest, unnest(c2) as t(c2_struct);";
        // input array element stays full - UNNEST gives c2 no access path ...
        assertVerbosePlanContains(sql, "[ARRAY<struct<c2_sub1 int(11), c2_sub2 int(11)>>]");
        // ... and the unnest result type describes exactly that same element
        assertVerbosePlanContains(sql, "returnTypes: [struct<c2_sub1 int(11), c2_sub2 int(11)>]");

        // Nested case: unnest over an array nested inside a struct.
        sql = "select c3_struct.c3_sub1_sub1 from array_struct_nest, unnest(c3.c3_sub1) as t(c3_struct);";
<<<<<<< HEAD
        assertVerbosePlanContains(sql, "[struct<c3_sub1 array<struct<c3_sub1_sub1 int(11)>>>]");
        assertVerbosePlanContains(sql, "returnTypes: [struct<c3_sub1_sub1 int(11)>]");
=======
        assertVerbosePlanContains(sql, "[struct<`c3_sub1` array<struct<`c3_sub1_sub1` int(11)>>>]");
        assertVerbosePlanContains(sql, "returnTypes: [struct<`c3_sub1_sub1` int(11), `c3_sub1_sub2` int(11)>]");
>>>>>>> dbea0bc ([BugFix] Fix wrong results and BE crash when UNNEST output type differs from its input array (#89023))

        // All subfields used: nothing to prune, output keeps full width (still consistent).
        sql = "select c2_struct.c2_sub1, c2_struct.c2_sub2 from array_struct_nest, unnest(c2) as t(c2_struct);";
        assertVerbosePlanContains(sql, "[ARRAY<struct<c2_sub1 int(11), c2_sub2 int(11)>>]");
        assertVerbosePlanContains(sql, "returnTypes: [struct<c2_sub1 int(11), c2_sub2 int(11)>]");
        FeConstants.runningUnitTest = false;
    }

    @Test
    public void testSubfieldNoCopy() throws Exception {
        String sql = "select c3.c.a, c3.c.b, c3.a, c3.b, c3.d, c2.a, c1.a, c1.b[1].a from test";
        assertVerbosePlanContains(sql, "c3.c.a[false]", "c3.c.b[false]", "c3.a[false]", "c3.b[false]",
                "c3.d[false]", "c2.a[false]", "c1.a[false]");
        // we don't support non-copy for this expr now
        assertVerbosePlanContains(sql, "c1.b[true][1].a[true]");
        // test common project expr: c1.a is evaluated once as a common expression, and nothing else
        // reads c1, so it does not need a copy
        sql = "select c1.a, c1.a + 1 as c1a, c1.a + 2 as c2a from test";
        assertVerbosePlanContains(sql, "8 <-> 2: c1.a[false]", "9 <-> cast([8: expr, INT, true] as BIGINT)",
                "6 <-> [9: cast, BIGINT, true] + 1", "7 <-> [9: cast, BIGINT, true] + 2");
    }

    @Test
    public void testSubfieldNeedCopyForOverlap() throws Exception {
        String sql = "select c3.c.a, c3.c from test";
        assertVerbosePlanContains(sql, "c3.c.a[true]", "c3.c[true]");
        // c1.b is evaluated once as a common expression; c1 itself is not output, so no copy
        sql = "select c1.b, c1.b[1] from test";
        assertVerbosePlanContains(sql, "7 <-> 2: c1.b[false]",
                "5 <-> [7: expr, ARRAY<struct<a int(11), b int(11)>>, true]", "6 <-> 7: expr[1]");
        sql = "select c1.b[1].a, c1.b from test";
        assertVerbosePlanContains(sql, "7 <-> 2: c1.b[false]", "7: expr[1].a[true]");
    }

    @Test
    public void testSemiTypeCountDistinct() throws Exception {
        String sql = "select count(distinct row(1, 2))";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  1:AGGREGATE (update finalize)\n" +
                "  |  output: any_value(CAST(row(1, 2) IS NOT NULL AS BIGINT))");

        sql = "select count(distinct [1,2,3])";
        plan = getFragmentPlan(sql);
        assertContains(plan, "output: any_value(CAST([1,2,3] IS NOT NULL AS BIGINT))");

        sql = "select count(distinct map{'a': 1})";
        plan = getFragmentPlan(sql);
        assertContains(plan, "output: any_value(CAST(map{'a':1} IS NOT NULL AS BIGINT))");
    }

    @Test
<<<<<<< HEAD
    public void testUnnestDerivedInputOutputWidthRegression() throws Exception {
        // Regression guard: for a derived UNNEST input c3.c3_sub1 (a synthesized ColumnRef, not a
        // scan ref) only c3_sub1_sub1 is used, so the scan is pruned to struct<c3_sub1_sub1>. The
        // UNNEST output type must EQUAL that pruned input element, not stay full struct<c3_sub1_sub1,
        // c3_sub1_sub2>. Before this fix canSafelyPruneUnnestOutput() treated every non-scan input as
        // unsafe and left the output wider than its input element, mismatching shuffle decode /
        // StructColumn::append on non-OLAP scans.
        FeConstants.runningUnitTest = true;
        String sql = "select c3_struct.c3_sub1_sub1 from array_struct_nest, unnest(c3.c3_sub1) as t(c3_struct);";
        String plan = getVerboseExplain(sql);
        // scan side is pruned to a single-field element:
        assertContains(plan, "[struct<c3_sub1 array<struct<c3_sub1_sub1 int(11)>>>]");
        // therefore the UNNEST output MUST also be the single-field element - not the full 2-field struct:
        assertContains(plan, "returnTypes: [struct<c3_sub1_sub1 int(11)>]");
        assertNotContains(plan, "returnTypes: [struct<c3_sub1_sub1 int(11), c3_sub1_sub2 int(11)>]");
        FeConstants.runningUnitTest = false;
=======
    public void testUnnestDerivedInputKeepsFullOutputOnOlapScan() throws Exception {
        // An OLAP scan is pruned by ColumnAccessPath only. UNNEST reads c3.c3_sub1 whole, so the path stops at
        // the array and BE materializes both element fields: the UNNEST output has to declare both as well.
        String fullOutput = "returnTypes: [struct<`c3_sub1_sub1` int(11), `c3_sub1_sub2` int(11)>]";
        String sql = "select c3_struct.c3_sub1_sub2 from array_struct_nest, unnest(c3.c3_sub1) as t(c3_struct) " +
                "order by c1 limit 1";
        assertVerbosePlanContains(sql, "ColumnAccessPath: [/c3/c3_sub1]", fullOutput);

        sql = "select c3_struct.c3_sub1_sub2, c3.c3_sub2 from array_struct_nest, unnest(c3.c3_sub1) as t(c3_struct) " +
                "order by c1 limit 1";
        assertVerbosePlanContains(sql, "ColumnAccessPath: [/c3/c3_sub1, /c3/c3_sub2]", fullOutput);
>>>>>>> dbea0bc ([BugFix] Fix wrong results and BE crash when UNNEST output type differs from its input array (#89023))
    }
}
