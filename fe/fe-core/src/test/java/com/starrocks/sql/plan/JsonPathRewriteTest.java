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
import com.starrocks.catalog.Table;
import com.starrocks.common.FeConstants;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.StatisticStorage;
import com.starrocks.type.TypeFactory;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static java.util.stream.Stream.of;

public class JsonPathRewriteTest extends PlanTestBase {
    private static final int MAX_LEN = TypeFactory.getOlapMaxVarcharLength();

    @BeforeAll
    public static void beforeAll() throws Exception {
        starRocksAssert.withTable("create table extend_predicate( c1 int, c2 json) properties('replication_num'='1')");
        starRocksAssert.withTable("create table extend_predicate2( c1 int, c2 json ) properties" +
                "('replication_num'='1')");
        starRocksAssert.withTable("create table extend_predicate3( c1 int, c2 string) " +
                "properties('replication_num'='1')");

        FeConstants.USE_MOCK_DICT_MANAGER = true;
        connectContext.getSessionVariable().setEnableLowCardinalityOptimize(true);
        connectContext.getSessionVariable().setUseLowCardinalityOptimizeV2(true);
    }

    @ParameterizedTest
    @MethodSource("jsonPathRewriteTestCases")
    public void testExtendPredicateParameterized(String sql, String expectedPlanFragment, String expectedColumnPath)
            throws Exception {
        connectContext.getSessionVariable().setEnableJSONV2DictOpt(false);
        connectContext.getSessionVariable().setUseLowCardinalityOptimizeV2(false);
        connectContext.getSessionVariable().setEnableLowCardinalityOptimize(false);
        connectContext.getSessionVariable().setQueryTimeoutS(10000);
        String plan = getFragmentPlan(sql);
        assertContains(plan, expectedPlanFragment);

        String verbosePlan = getVerboseExplain(sql);
        assertContains(verbosePlan, expectedColumnPath);
    }

    private static Stream<Arguments> jsonPathRewriteTestCases() {
        return of(
                // [1] Projection: JSON expression in SELECT list
                Arguments.of(
                        "select get_json_string(c2, 'f2') as f2_str from extend_predicate",
                        "  1:Project\n  |  <slot 3> : 4: c2.f2\n",
                        "ExtendedColumnAccessPath: [/c2(varchar(" + MAX_LEN + "))/f2(varchar(" + MAX_LEN + "))]"
                ),
                // [2]
                Arguments.of(
                        "select get_json_string(c2, '$.f2.f3') as f2_str from extend_predicate",
                        "  1:Project\n  |  <slot 3> : 4: c2.f2.f3\n",
                        "ExtendedColumnAccessPath: [/c2(varchar(" + MAX_LEN
                                + "))/f2(varchar(" + MAX_LEN + "))/f3(varchar(" + MAX_LEN + "))]"
                ),
                // [3]
                Arguments.of(
                        "select get_json_string(c2, 'f1.f2.f3') as f2_str from extend_predicate",
                        "  1:Project\n  |  <slot 3> : 4: c2.f1.f2.f3\n",
                        "ExtendedColumnAccessPath: [/c2(varchar(" + MAX_LEN + "))/f1(varchar(" + MAX_LEN + "))"
                                + "/f2(varchar(" + MAX_LEN + "))/f3(varchar(" + MAX_LEN + "))]"
                ),
                // [4]
                Arguments.of(
                        "select get_json_string(c2, 'f1[1]') as f2_str from extend_predicate",
                        "  |  <slot 3> : get_json_string(2: c2, 'f1[1]')\n",
                        ""
                ),
                // TODO: support this case
                // [5]
                Arguments.of(
                        "select get_json_string(c2, 'f1\".a\"') as f2_str from extend_predicate",
                        "  |  <slot 3> : get_json_string(2: c2, 'f1\".a\"')\n",
                        ""
                ),
                // [6] Filter: JSON expression in WHERE clause with different function
                Arguments.of(
                        "select * from extend_predicate where get_json_double(c2, 'f3') > 1.5",
                        "PREDICATES: 3: c2.f3 > 1.5",
                        ""
                ),
                // [7] Order By: JSON expression in ORDER BY
                Arguments.of(
                        "select * from extend_predicate order by get_json_string(c2, 'f4')",
                        "order by: <slot 3> 3: get_json_string ASC",
                        ""
                ),
                // [8] Aggregation: JSON expression in GROUP BY
                Arguments.of(
                        "select get_json_int(c2, 'f5'), count(*) from extend_predicate group by get_json_int(c2, 'f5')",
                        "  2:AGGREGATE (update finalize)\n" +
                                "  |  output: count(*)\n" +
                                "  |  group by: 3: get_json_int\n" +
                                "  |  \n" +
                                "  1:Project\n" +
                                "  |  <slot 3> : 5: c2.f5\n",
                        "ExtendedColumnAccessPath: [/c2(bigint(20))/f5(bigint(20))]"
                ),
                // [9] Aggregation: JSON expression in aggregation function
                Arguments.of(
                        "select sum(get_json_int(c2, 'f6')) from extend_predicate",
                        "  2:AGGREGATE (update finalize)\n" +
                                "  |  output: sum(3: get_json_int)\n" +
                                "  |  group by: \n" +
                                "  |  \n" +
                                "  1:Project\n" +
                                "  |  <slot 3> : 5: c2.f6\n",
                        "ExtendedColumnAccessPath: [/c2(bigint(20))/f6(bigint(20))]"
                ),
                // [10] Join: JSON expression in join condition
                Arguments.of(
                        "select * from extend_predicate t1 join extend_predicate2 t2 on get_json_int(t1.c2, 'f7') = " +
                                "get_json_int(t2.c2, 'f7')",
                        "  |  <slot 5> : 10: c2.f7\n",
                        ""
                ),
                // [11] Join: JSON expression in projection after join
                Arguments.of(
                        "select get_json_string(t1.c2, 'f8'), get_json_string(t2.c2, 'f8') from extend_predicate t1 " +
                                "join extend_predicate2 t2 on t1.c1 = t2.c1",
                        "  3:Project\n" +
                                "  |  <slot 3> : 3: c1\n" +
                                "  |  <slot 8> : 9: c2.f8\n",
                        "ExtendedColumnAccessPath: [/c2(varchar(" + MAX_LEN + "))/f8(varchar(" + MAX_LEN + "))]"
                ),
                // [12] Join: self-join with JSON predicate pushdown
                Arguments.of(
                        """
                                select t1.c2 
                                from extend_predicate t1 
                                join extend_predicate t2 on 
                                    get_json_int(t1.c1, 'f1') = get_json_int(t2.c1, 'f1') 
                                where get_json_int(t1.c2, 'f2') > 10
                                """,
                        "c2.f2",
                        "ExtendedColumnAccessPath: [/c2(bigint(20))/f2(bigint(20))]"
                ),
                // [13] Join: self-join with JSON projection pushdown
                Arguments.of(
                        """
                                select get_json_int(t1.c2 , 'f2'), get_json_int(t2.c2, 'f2')
                                from extend_predicate t1 
                                join extend_predicate t2 on 
                                    get_json_int(t1.c1, 'f1') = get_json_int(t2.c1, 'f1') 
                                """,
                        "c2.f2",
                        "ExtendedColumnAccessPath: [/c2(bigint(20))/f2(bigint(20))]"
                ),
                // [14] Join: self-join without JSON expression pushdown
                Arguments.of(
                        """
                                select t1.c2 
                                from extend_predicate t1 
                                join extend_predicate t2 on 
                                    get_json_int(t1.c1, 'f1') = get_json_int(t2.c1, 'f1') 
                                """,
                        "get_json_int",
                        "equal join conjunct: [5: get_json_int, BIGINT, true] = [6: get_json_int, BIGINT, true]"
                ),
                // [15] JSON expression in HAVING clause
                Arguments.of(
                        """
                                select get_json_int(c2, 'f9'), count(*) from extend_predicate 
                                group by get_json_int(c2, 'f9') 
                                having get_json_int(c2, 'f9') > 10
                                """,
                        "  1:Project\n  |  <slot 3> : 5: c2.f9\n",
                        "ExtendedColumnAccessPath: [/c2(bigint(20))/f9(bigint(20))]"
                ),
                // [16] JSON expression in complex filter (AND/OR)
                Arguments.of(
                        "select * from extend_predicate where get_json_int(c2, 'f10') = 1 or get_json_string(c2, " +
                                "'f11') = 'abc'",
                        "PREDICATES: (3: c2.f10 = 1) OR (4: c2.f11 = 'abc')",
                        " ExtendedColumnAccessPath: [/c2(bigint(20))/f10(bigint(20)), "
                                + "/c2(varchar(" + MAX_LEN + "))/f11(varchar(" + MAX_LEN + "))]"
                ),
                // [17] JSON expression in nested function
                Arguments.of(
                        "select abs(get_json_int(c2, 'f12')) from extend_predicate",
                        " <slot 3> : abs(4: c2.f12)",
                        "ExtendedColumnAccessPath: [/c2(bigint(20))/f12(bigint(20))]"
                ),
                // [18] JSON path exceeding depth limit should not be rewritten
                Arguments.of(
                        "select get_json_string(c2, 'f1.f2.f3.f4.f5.f6.f7.f8.f9.f10.f11.f12.f13.f14.f15.f16.f17.f18" +
                                ".f19.f20.f21') from extend_predicate",
                        "<slot 3> : 4: c2.f1.f2.f3.f4.f5.f6.f7.f8.f9.f10.f11.f12.f13.f14.f15.f16.f17.f18.f19.f20.f21\n",
                        ""
                ),
                // [19] JSON path with mixed data types should not be rewritten
                Arguments.of(
                        "select get_json_string(c2, 'f2'), get_json_int(c2, 'f2') from extend_predicate",
                        "get_json_string(2: c2, 'f2')",
                        ""
                ),
                // [20] MetaScan
                Arguments.of(
                        "select dict_merge(get_json_string(c2, 'f1'), 255) from extend_predicate [_META_]",
                        "0:MetaScan\n" +
                                "     Table: extend_predicate\n" +
                                "     <id 6> : dict_merge_c2.f1\n",
                        "     ExtendedColumnAccessPath: [/c2(varchar(" + MAX_LEN + "))/f1(varchar(" + MAX_LEN + "))]\n"
                ),
                // [21] Test parameter type validation - get_json_string(string, string) should not be rewritten
                Arguments.of(
                        "select get_json_string(c2, 'f1') from extend_predicate3",
                        "get_json_string(2: c2, 'f1')",
                        ""
                ),
                // [22] With lambda function
                Arguments.of(
                        "SELECT * FROM extend_predicate " +
                                "WHERE any_match(x -> get_json_double(x, '$.longitude') > 0, CAST(c2 AS ARRAY<JSON>)) ",
                        "get_json_double", "any_match"
                )
        );
    }

    @ParameterizedTest
    @MethodSource("globalDictRewriteCases")
    public void testGlobalDictRewrite(String sql, String expectedPlanFragment) throws Exception {
        connectContext.getSessionVariable().setEnableJSONV2DictOpt(true);
        connectContext.getSessionVariable().setUseLowCardinalityOptimizeV2(true);
        connectContext.getSessionVariable().setEnableLowCardinalityOptimize(true);
        String verbosePlan = getFragmentPlan(sql);
        assertContains(verbosePlan, expectedPlanFragment);
    }

    private static Stream<Arguments> globalDictRewriteCases() {
        return of(
                // 1. Predicate
                Arguments.of(
                        "select count(*) from extend_predicate2 where get_json_string(c2, 'f1') = 'value'",
                        "PREDICATES: DictDecode(7: c2.f1, [<place-holder> = 'value'])"
                ),
                // 2. Predicate with count on get_json_string
                Arguments.of(
                        "select count(get_json_string(c2, 'f1')) from extend_predicate2 where get_json_string(c2, " +
                                "'f1') = 'value'",
                        "PREDICATES: DictDecode(6: c2.f1, [<place-holder> = 'value'])"
                ),

                // 3. Aggregation with group by JSON path
                Arguments.of(
                        "select get_json_string(c2, 'f1') k1, count(*) from extend_predicate2 group by k1",
                        "<slot 7> : DictDefine(6: c2.f1, [<place-holder>])"
                ),
                // 4. Aggregation with min on JSON path
                Arguments.of(
                        "select min(get_json_string(c2, 'f1')) from extend_predicate2",
                        "<slot 7> : DictDefine(6: c2.f1, [<place-holder>])"
                ),

                // 5. Multiple JSON path accesses in select and where clause
                Arguments.of(
                        "select get_json_string(c2, 'f1'), get_json_string(c2, 'f2') from extend_predicate2 where " +
                                "get_json_string(c2, 'f1') = 'value' and get_json_string(c2, 'f2') = 'other'",
                        "PREDICATES: DictDecode(7: c2.f1, [<place-holder> = 'value']), DictDecode(8: c2.f2, " +
                                "[<place-holder> = 'other'])"
                ),
                // 6. Aggregation on JSON path
                Arguments.of(
                        "select get_json_string(c2, 'f3'), sum(c1) from extend_predicate2 group by get_json_string" +
                                "(c2, 'f3')",
                        "<slot 7> : DictDefine(6: c2.f3, [<place-holder>])"
                ),
                // 7. Nested function using JSON path
                Arguments.of(
                        "select upper(get_json_string(c2, 'f4')) from extend_predicate2",
                        "<slot 3> : DictDecode(5: c2.f4, [upper(<place-holder>)])"
                ),
                // 8. JSON path in having clause
                Arguments.of(
                        "select get_json_string(c2, 'f5'), count(*) from extend_predicate2 group by get_json_string" +
                                "(c2, 'f5') having get_json_string(c2, 'f5') = 'foo'",
                        "<slot 7> : DictDefine(6: c2.f5, [<place-holder>])"
                ),
                // 9. JSON path in order by
                Arguments.of(
                        "select get_json_string(c2, 'f6') from extend_predicate2 order by get_json_string(c2, 'f6')",
                        "<slot 6> : DictDefine(5: c2.f6, [<place-holder>])"
                ),
                // 10. JSON path in both select and where, different fields
                Arguments.of(
                        "select get_json_string(c2, 'f7') from extend_predicate2 where get_json_string(c2, 'f8') = " +
                                "'bar'",
                        "<slot 3> : DictDecode(6: c2.f7, [<place-holder>])"
                ),
                // 11. JSON path in a function argument
                Arguments.of(
                        "select length(get_json_string(c2, 'f9')) from extend_predicate2",
                        "<slot 3> : DictDecode(5: c2.f9, [length(<place-holder>)])"
                ),
                // 12. JSON path in a filter with OR
                Arguments.of(
                        "select count(*) from extend_predicate2 where get_json_string(c2, 'f10') = 'a' or " +
                                "get_json_string(c2, 'f11') = 'b'",
                        " PREDICATES: (DictDecode(8: c2.f10, [<place-holder> = 'a'])) OR (DictDecode(9: c2.f11, " +
                                "[<place-holder> = 'b']))"
                ),
                // 13. JSON path in a subquery
                Arguments.of(
                        "select * from extend_predicate2 where c1 in (select c1 from extend_predicate2 where " +
                                "get_json_string(c2, 'f12') = 'baz')",
                        "PREDICATES: 3: c1 IS NOT NULL, DictDecode(7: c2.f12, [<place-holder> = 'baz'])"
                ),
                // 14. JSON path in a case expression
                Arguments.of(
                        "select case when get_json_string(c2, 'f13') = 'x' then 1 else 0 end from extend_predicate2",
                        "<slot 3> : DictDecode(5: c2.f13, [if(<place-holder> = 'x', 1, 0)])"
                ),
                // 15. JSON with MinMaxStats optimization
                Arguments.of(
                        "select get_json_string(c2, 'f1') k1, count(*) from extend_predicate2 group by k1",
                        "<slot 7> : DictDefine(6: c2.f1, [<place-holder>])"
                )

        );
    }

    /*
     * CAST(c2->'$.k' AS CHAR) is normalized to a CHAR get_json_string, and the v2 rewrite replaces that by the
     * VARCHAR extended column, so a CHAR output column is assigned a VARCHAR column that has a global dict. The CHAR
     * output became a dict column, which DecodeContext does not handle: one that decodes VARCHAR dict columns only
     * failed the plan, and one that decodes any column ref rewrote an expression over the column onto its codes,
     * so upper() and concat() crashed the CN, a LIKE above a TopN dropped rows and max(upper()) failed the plan.
     * The CHAR output is decoded in the projection now, and the sub-column still reads through its dict.
     */
    @ParameterizedTest
    @MethodSource("charCastOfJsonPathCases")
    public void testCharCastOfJsonPathWithGlobalDict(String sql) throws Exception {
        connectContext.getSessionVariable().setEnableJSONV2Rewrite(true);
        connectContext.getSessionVariable().setEnableJSONV2DictOpt(true);
        connectContext.getSessionVariable().setUseLowCardinalityOptimizeV2(true);
        connectContext.getSessionVariable().setEnableLowCardinalityOptimize(true);
        String plan = getFragmentPlan(sql);
        assertContains(plan, "c2.f30", "DictDecode(");
        assertNotContains(plan, "DictDefine(");
    }

    private static Stream<Arguments> charCastOfJsonPathCases() {
        return of(
                Arguments.of("select cast(c2->'$.f30' as char) s from extend_predicate2 order by s"),
                Arguments.of("select cast(c2->'$.f30' as char) s, count(*) from extend_predicate2 group by s"),
                Arguments.of("select min(cast(c2->'$.f30' as char)), max(cast(c2->'$.f30' as char)) " +
                        "from extend_predicate2"),
                Arguments.of("select c1, cast(c2->'$.f30' as char) s from extend_predicate2 order by c1"),
                Arguments.of("select upper(s) from (select cast(c2->'$.f30' as char) s from extend_predicate2 " +
                        "group by s) x"),
                Arguments.of("select concat(s, '_x'), length(s) from (select cast(c2->'$.f30' as char) s " +
                        "from extend_predicate2 group by s) x"),
                Arguments.of("select s from (select cast(c2->'$.f30' as char) s from extend_predicate2 order by s " +
                        "limit 5) x where s like 'a%'"),
                Arguments.of("select s, case when s = 'x' then 1 else 0 end from (select cast(c2->'$.f30' as char) s " +
                        "from extend_predicate2 group by s) x"),
                Arguments.of("select max(upper(s)) from (select cast(c2->'$.f30' as char) s from extend_predicate2 " +
                        "group by s) x")
        );
    }

    /*
     * The same cast as a struct field: named_struct('k', CAST(c2->'$.k' AS CHAR)) gets the VARCHAR sub-column as the
     * argument of a CHAR field. The struct used to be encoded with that field as an INT code, and BE then wrote the
     * codes into the CHAR field when it rebuilt the struct. The argument is decoded before the struct is built now.
     */
    @ParameterizedTest
    @MethodSource("charCastOfJsonPathInStructCases")
    public void testCharCastOfJsonPathInStructWithGlobalDict(String sql, String encodedStructType) throws Exception {
        connectContext.getSessionVariable().setEnableJSONV2Rewrite(true);
        connectContext.getSessionVariable().setEnableJSONV2DictOpt(true);
        connectContext.getSessionVariable().setUseLowCardinalityOptimizeV2(true);
        connectContext.getSessionVariable().setEnableLowCardinalityOptimize(true);
        connectContext.getSessionVariable().setEnableStructLowCardinalityOptimize(true);
        String plan = getVerboseExplain(sql);
        assertContains(plan, "c2.f30", "DictDecode(");
        assertNotContains(plan, encodedStructType);
    }

    private static Stream<Arguments> charCastOfJsonPathInStructCases() {
        return of(
                Arguments.of("select named_struct('k', cast(c2->'$.f30' as char)) from extend_predicate2",
                        "struct<`k` int(11)>"),
                Arguments.of("select row(cast(c2->'$.f30' as char), c1) from extend_predicate2",
                        "struct<`col1` int(11)")
        );
    }

    /*
     * @see https://github.com/StarRocks/starrocks/issues/64124
     * Test case for issue: transparent_mv_rewrite_mode conflicts with cbo_json_v2_rewrite
     * This reproduces the bug where JsonPathRewriteRule creates extended columns based on
     * the wrong table (MV table) when the scan operator has been rewritten to base table scan
     */
    @Test
    public void testJsonPathRewriteWithTransparentMVRewrite() throws Exception {

        connectContext.getSessionVariable().setEnableJSONV2Rewrite(true);
        connectContext.getSessionVariable().setEnableLowCardinalityOptimize(false);

        starRocksAssert.withTable("CREATE TABLE test_json_mv_base (\n" +
                "  id INT,\n" +
                "  user_object JSON,\n" +
                "  ts DATETIME\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(id)\n" +
                "DISTRIBUTED BY HASH(id) BUCKETS 1\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");

        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW test_json_mv\n" +
                "DISTRIBUTED BY HASH(id) BUCKETS 1\n" +
                "REFRESH DEFERRED MANUAL\n" +
                "PROPERTIES (\n" +
                "  'transparent_mv_rewrite_mode' = 'true',\n" +
                "  'replication_num' = '1'\n" +
                ")\n" +
                "AS SELECT\n" +
                "  id,\n" +
                "  get_json_string(user_object, '$.custom.tier') AS user_object_custom_tier,\n" +
                "  get_json_string(user_object, '$.custom.service') AS user_object_custom_service,\n" +
                "  ts\n" +
                "FROM test_json_mv_base;");

        // Refresh MV to make it available for transparent rewrite
        starRocksAssert.refreshMV("REFRESH MATERIALIZED VIEW test_json_mv WITH SYNC MODE");

        // Query MV - this should trigger transparent rewrite, then JSON path rewrite
        // Without the fix, this will fail with NPE in DecodeCollector
        String sql = "SELECT * FROM test_json_mv LIMIT 10";
        String plan = getFragmentPlan(sql);

        // Verify the plan is generated successfully
        // The plan should use base table scan, not MV scan
        assertContains(plan, "test_json_mv_base");

        starRocksAssert.dropMaterializedView("test_json_mv");
        starRocksAssert.dropTable("test_json_mv_base");
    }

    /**
     * Verify that JsonPathRewriteRule uses ColumnId rather than the mutable column name
     * when constructing extended column access paths for JSON columns that have been renamed.
     */
    @Test
    public void testJsonPathRewriteWithRenamedJsonColumn() throws Exception {
        connectContext.getSessionVariable().setEnableJSONV2Rewrite(true);
        connectContext.getSessionVariable().setEnableLowCardinalityOptimize(false);
        connectContext.getSessionVariable().setUseLowCardinalityOptimizeV2(false);

        starRocksAssert.withTable(
                "create table json_rename (\n" +
                        "  id int,\n" +
                        "  j json\n" +
                        ") properties('replication_num'='1')");
        try {
            starRocksAssert.ddl("alter table json_rename rename column j to j_new");
            String sql = "select get_json_string(j_new, 'f1') from json_rename";
            String verbosePlan = getVerboseExplain(sql);
            // The ExtendedColumnAccessPath should still be rooted at the original ColumnId "j"
            assertContains(verbosePlan, "ExtendedColumnAccessPath: [/j(varchar(" + MAX_LEN + "))/f1(varchar(" + MAX_LEN + "))]");
        } finally {
            starRocksAssert.dropTable("json_rename");
        }
    }

    /**
     * JSON object keys are case-sensitive, so get_json_string(j,'Campaign') and
     * get_json_string(j,'campaign') address two distinct fields. But an extended column's name is the
     * subfield path, and Table.nameToColumn (plus every downstream name-keyed lookup) is
     * case-insensitive, so materializing both would collapse them -> a scan chunk with mismatched
     * column row counts (BE crash) or a wrong global-dict mapping ("Dict Decode failed"). When such a
     * case-collision is present, JsonPathRewriteRule must skip the pushdown for that scan and read the
     * JSON column whole. A non-colliding query in the same shape must still be pushed down.
     */
    @Test
    public void testCaseCollidingJsonSubfieldsFallBack() throws Exception {
        connectContext.getSessionVariable().setEnableJSONV2Rewrite(true);
        connectContext.getSessionVariable().setEnableLowCardinalityOptimize(false);
        connectContext.getSessionVariable().setUseLowCardinalityOptimizeV2(false);

        starRocksAssert.withTable(
                "create table json_case_collision (\n" +
                        "  id int,\n" +
                        "  j json\n" +
                        ") properties('replication_num'='1')");
        try {
            // Colliding pair 'Campaign' vs 'campaign' -> fall back: no ExtendedColumnAccessPath and the
            // get_json_string calls are left unrewritten (read the whole JSON column).
            String collidingSql =
                    "select get_json_string(j, 'Campaign') a, get_json_string(j, 'campaign') b from json_case_collision";
            String collidingPlan = getVerboseExplain(collidingSql);
            assertNotContains(collidingPlan, "ExtendedColumnAccessPath");
            assertContains(collidingPlan, "get_json_string");

            // Collision only among a subset still aborts the whole scan (a pushed-down subfield path
            // would prune the JSON column and starve the un-rewritten sibling).
            String mixedSql = "select get_json_string(j, 'Campaign') a, get_json_string(j, 'campaign') b, "
                    + "get_json_string(j, 'title') c from json_case_collision";
            assertNotContains(getVerboseExplain(mixedSql), "ExtendedColumnAccessPath");

            // Control: a non-colliding query in the same shape is still pushed down.
            String okSql =
                    "select get_json_string(j, 'Campaign') a, get_json_string(j, 'title') b from json_case_collision";
            String okPlan = getVerboseExplain(okSql);
            assertContains(okPlan, "ExtendedColumnAccessPath: [/j(varchar(" + MAX_LEN + "))/Campaign(varchar(" + MAX_LEN + ")), "
                    + "/j(varchar(" + MAX_LEN + "))/title(varchar(" + MAX_LEN + "))]");
        } finally {
            starRocksAssert.dropTable("json_case_collision");
        }
    }

    /**
     * The extended column synthesized for a JSON subfield is a per-query artifact: it only ever travels
     * through the scan's colRefToColumnMetaMap and the ColumnAccessPath list. It must not be registered on
     * the OlapTable, because statements whose source table is not copied (INSERT ... SELECT and MV refresh
     * both reuse the live catalog instance) would then mutate the shared table -- that is POST-1773.
     */
    @Test
    public void testExtendedColumnNotRegisteredOnTable() throws Exception {
        connectContext.getSessionVariable().setEnableJSONV2Rewrite(true);
        starRocksAssert.withTable(
                "create table json_no_pollute (k int, j json) properties('replication_num'='1')");
        try {
            OlapTable table = (OlapTable) starRocksAssert.getTable("test", "json_no_pollute");
            int schemaSizeBefore = table.getFullSchema().size();
            int maxColUniqueIdBefore = table.getMaxColUniqueId();

            // A plain SELECT plans against AnalyzerUtils.copyTable's copy, so it cannot show the leak.
            // DML does not copy its source table -- that is the path that mutates the live catalog object.
            String plan = getFragmentPlan(
                    "insert into json_no_pollute select k, j from json_no_pollute "
                            + "where get_json_int(j, '$.a') = 1");
            // the rewrite did happen ...
            assertContains(plan, "j.a");

            // ... and yet the shared catalog object is untouched.
            Assertions.assertEquals(schemaSizeBefore, table.getFullSchema().size(),
                    "json path rewrite must not grow the shared table schema");
            Assertions.assertNull(table.getColumn("j.a"),
                    "extended column must not be resolvable through the table");
            Assertions.assertEquals(maxColUniqueIdBefore, table.getMaxColUniqueId(),
                    "json path rewrite must not consume column unique ids (maxColUniqueId is persisted)");

            // Planning it again must not accumulate anything either.
            getFragmentPlan("insert into json_no_pollute select k, j from json_no_pollute "
                    + "where get_json_string(j, '$.b') = 'x'");
            Assertions.assertEquals(schemaSizeBefore, table.getFullSchema().size(),
                    "repeated planning must not accumulate extended columns");
            Assertions.assertEquals(maxColUniqueIdBefore, table.getMaxColUniqueId(),
                    "repeated planning must not consume column unique ids");
        } finally {
            starRocksAssert.dropTable("json_no_pollute");
        }
    }

    /**
     * POST-1773: `insert into t select ... from t where <json subfield predicate>` used to fail with
     * "number of exprs is not same with slots". InsertPlanner takes outputFullSchema from
     * targetTable.getFullSchema() (a live reference) before optimizing; the rewrite then grew that list
     * mid-flight, so the sink tuple got one more slot than there were output exprs. On the second attempt
     * the counts matched again -- at the cost of shipping a phantom always-NULL column on every load.
     */
    @Test
    public void testSelfReferencingInsertHasNoPhantomColumn() throws Exception {
        connectContext.getSessionVariable().setEnableJSONV2Rewrite(true);
        starRocksAssert.withTable(
                "create table json_self_insert (k int, j json) properties('replication_num'='1')");
        try {
            String sql = "insert into json_self_insert select k, j from json_self_insert "
                    + "where get_json_int(j, '$.a') = 1";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "OLAP TABLE SINK");
            // Two real columns in, two out -- no synthesized third slot.
            assertContains(plan, "OUTPUT EXPRS:1: k | 2: j\n");
            assertNotContains(plan, "3: expr");

            // Planning it twice must produce the very same sink shape; the old behaviour differed between
            // the first and the following runs because the first one left the extra column behind.
            Assertions.assertEquals(plan, getFragmentPlan(sql),
                    "the insert plan must be stable across repeated planning");
        } finally {
            starRocksAssert.dropTable("json_self_insert");
        }
    }

    /**
     * Two scans over the same table that read the same path with different types must each get their own
     * extended column. While the columns were registered on the shared table, the second scan reused the
     * first one's column and inherited its type, which pinned the slot to the wrong type and produced
     * wrong results (a self-join filtering on both int and string form of $.x returned 0 rows).
     */
    @Test
    public void testCrossScanSamePathDifferentTypes() throws Exception {
        connectContext.getSessionVariable().setEnableJSONV2Rewrite(true);
        connectContext.getSessionVariable().setEnableLowCardinalityOptimize(false);
        connectContext.getSessionVariable().setUseLowCardinalityOptimizeV2(false);
        starRocksAssert.withTable(
                "create table json_cross_scan (k int, j json) properties('replication_num'='1')");
        try {
            String plan = getVerboseExplain(
                    "select count(*) from json_cross_scan a join json_cross_scan b on a.k = b.k "
                            + "where get_json_int(a.j, '$.x') = 1 and get_json_string(b.j, '$.x') = '2'");
            // Each side keeps the type its own expression asked for.
            assertContains(plan, "ExtendedColumnAccessPath: [/j(bigint(20))/x(bigint(20))]");
            assertContains(plan, "ExtendedColumnAccessPath: [/j(varchar(" + MAX_LEN + "))/x(varchar(" + MAX_LEN + "))]");
        } finally {
            starRocksAssert.dropTable("json_cross_scan");
            connectContext.getSessionVariable().setEnableLowCardinalityOptimize(true);
            connectContext.getSessionVariable().setUseLowCardinalityOptimizeV2(true);
        }
    }

    /**
     * Same as above but reached through an inlined CTE, which is how it shows up in real workloads:
     * the two consumers become two scans of the same table.
     */
    @Test
    public void testInlinedCteSamePathDifferentTypes() throws Exception {
        connectContext.getSessionVariable().setEnableJSONV2Rewrite(true);
        connectContext.getSessionVariable().setEnableLowCardinalityOptimize(false);
        connectContext.getSessionVariable().setUseLowCardinalityOptimizeV2(false);
        boolean cteReuse = connectContext.getSessionVariable().isCboCteReuse();
        connectContext.getSessionVariable().setCboCteReuse(false);
        starRocksAssert.withTable(
                "create table json_cte_scan (k int, j json) properties('replication_num'='1')");
        try {
            String plan = getVerboseExplain(
                    "with c as (select k, j from json_cte_scan where k < 100) "
                            + "select count(*) from c c1 join c c2 on c1.k = c2.k "
                            + "where get_json_int(c1.j, '$.x') = 1 and get_json_string(c2.j, '$.x') = '2'");
            assertContains(plan, "ExtendedColumnAccessPath: [/j(bigint(20))/x(bigint(20))]");
            assertContains(plan, "ExtendedColumnAccessPath: [/j(varchar(" + MAX_LEN + "))/x(varchar(" + MAX_LEN + "))]");
        } finally {
            starRocksAssert.dropTable("json_cte_scan");
            connectContext.getSessionVariable().setCboCteReuse(cteReuse);
            connectContext.getSessionVariable().setEnableLowCardinalityOptimize(true);
            connectContext.getSessionVariable().setUseLowCardinalityOptimizeV2(true);
        }
    }

    /**
     * A table may legally own a column whose name is literally a JSON path -- a varchar `j.a` beside a
     * JSON column `j`. The rewrite synthesizes an extended column under exactly that name, so the two
     * would coexist with different types: a projection reading both fails with "Duplicate key j.a", and
     * one reading only the subfield gets them confused at the exchange, where the varchar payload is
     * deserialized as an int64 and the BE dies in FixedLengthColumnSerde<long>::deserialize.
     *
     * Until #61560 createExtendedColumn() resolved to the real column instead of minting one, which
     * answered with the varchar rather than the subfield -- wrong, but not a crash. Removing that
     * lookup (it was the same one that let two scans share an extended column) turned the wrong answer
     * into a crash. The rewrite is now skipped for such a scan, which is both crash-free and correct:
     * reading the JSON column whole is what cbo_json_v2_rewrite=false does, and that answers with the
     * subfield.
     */
    @Test
    public void testSkipRewriteWhenSubfieldNameCollidesWithRealColumn() throws Exception {
        connectContext.getSessionVariable().setEnableJSONV2Rewrite(true);
        connectContext.getSessionVariable().setEnableLowCardinalityOptimize(false);
        connectContext.getSessionVariable().setUseLowCardinalityOptimizeV2(false);
        starRocksAssert.withTable(
                "create table json_name_collision (k int, j json, `j.a` varchar(20)) "
                        + "properties('replication_num'='1')");
        try {
            String plan = getVerboseExplain("select k, get_json_int(j, '$.a') from json_name_collision");
            // No extended column is synthesized, so nothing claims the name the varchar already holds.
            Assertions.assertFalse(plan.contains("ExtendedColumnAccessPath"), plan);
            Assertions.assertFalse(plan.contains("/j(bigint(20))/a"), plan);

            // The predicate form takes the same route: this is the shape that reached the BE.
            String predPlan =
                    getVerboseExplain("select count(*) from json_name_collision where get_json_int(j, '$.a') = 1");
            Assertions.assertFalse(predPlan.contains("ExtendedColumnAccessPath"), predPlan);

            // A JSON column on the same table whose paths do not collide is still pushed down, so the
            // guard is scoped to the offending name rather than disabling the rewrite for the table.
            String okPlan = getVerboseExplain("select k, get_json_int(j, '$.b') from json_name_collision");
            assertContains(okPlan, "ExtendedColumnAccessPath: [/j(bigint(20))/b(bigint(20))]");
        } finally {
            starRocksAssert.dropTable("json_name_collision");
            connectContext.getSessionVariable().setEnableLowCardinalityOptimize(true);
            connectContext.getSessionVariable().setUseLowCardinalityOptimizeV2(true);
        }
    }


    /**
     * Same collision, reached through transparent MV rewrite: the query scans the MV, the rewrite
     * replaces that scan with the base table, and the colliding varchar lives on the base table only.
     *
     * This one is shape coverage, not a regression test for the target-table resolution the guard
     * shares with getOrCreateColumn(): #65597 made OptExpressionDuplicator re-register the duplicated
     * column refs against the scan's table, so ColumnRefFactory and the scan operator agree here and
     * the guard would find the collision either way. It is kept because the combination -- transparent
     * rewrite plus a colliding real column -- is the one that has to keep planning without synthesizing
     * a duplicate, and nothing else covers it.
     */
    @Test
    public void testSkipRewriteWhenCollidingColumnIsOnlyOnTheScanTable() throws Exception {
        connectContext.getSessionVariable().setEnableJSONV2Rewrite(true);
        connectContext.getSessionVariable().setEnableLowCardinalityOptimize(false);
        connectContext.getSessionVariable().setUseLowCardinalityOptimizeV2(false);
        starRocksAssert.withTable("CREATE TABLE json_mv_collision_base (\n" +
                "  id INT,\n" +
                "  user_object JSON,\n" +
                "  `user_object.tier` VARCHAR(20)\n" +
                ") ENGINE=OLAP DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW json_mv_collision\n" +
                "DISTRIBUTED BY HASH(id) BUCKETS 1 REFRESH DEFERRED MANUAL\n" +
                "PROPERTIES ('transparent_mv_rewrite_mode' = 'true', 'replication_num' = '1')\n" +
                "AS SELECT id, get_json_string(user_object, '$.tier') AS tier FROM json_mv_collision_base;");
        try {
            starRocksAssert.refreshMV("REFRESH MATERIALIZED VIEW json_mv_collision WITH SYNC MODE");
            String plan = getVerboseExplain("SELECT * FROM json_mv_collision");
            // Transparent rewrite really did switch to the base table -- otherwise this test proves nothing.
            assertContains(plan, "json_mv_collision_base");
            // And the guard found the collision there, so no extended column was synthesized.
            Assertions.assertFalse(plan.contains("ExtendedColumnAccessPath"), plan);
        } finally {
            starRocksAssert.dropMaterializedView("json_mv_collision");
            starRocksAssert.dropTable("json_mv_collision_base");
            connectContext.getSessionVariable().setEnableLowCardinalityOptimize(true);
            connectContext.getSessionVariable().setUseLowCardinalityOptimizeV2(true);
        }
    }



    /**
     * One JSON path read at two value types cannot be served by one extended column: the column's name
     * is the linear path and carries no type, so the second access claims the name the first one already
     * took. getOrCreateColumn() threw on that, and the throw was not recoverable -- the bottom-up scalar
     * rewriter splices each rewritten child into the live expression tree with setChild(), so by then the
     * first access had already been replaced, and transform()'s catch handed back a tree still carrying a
     * column ref that no scan produces. Planning then failed somewhere else entirely, as
     * "missing statistic of col: N: j.v" or as "Invalid plan".
     *
     * The conflict is now found by the side-effect-free pre-pass, before anything is created, and only
     * the offending path is dropped.
     */
    @Test
    public void testMixedTypeAccessDeclinesOnlyTheConflictingPath() throws Exception {
        connectContext.getSessionVariable().setEnableJSONV2Rewrite(true);
        connectContext.getSessionVariable().setEnableLowCardinalityOptimize(false);
        connectContext.getSessionVariable().setUseLowCardinalityOptimizeV2(false);
        starRocksAssert.withTable("CREATE TABLE json_mixed_type (k INT, j JSON) DUPLICATE KEY(k)"
                + " DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES (\"replication_num\" = \"1\");");
        try {
            // The query that used to fail outright. It must plan, and it must not synthesize an
            // extended column for the path it reads at two types.
            String plan = getVerboseExplain("select k, cast(j->'$.v' as int), cast(j->'$.v' as string)"
                    + " from json_mixed_type");
            Assertions.assertFalse(plan.contains("ExtendedColumnAccessPath"), plan);

            // Per-path, not per-scan: $.other is read at one type in the same query and keeps its
            // pushdown while $.v is left on the JSON column.
            plan = getVerboseExplain("select cast(j->'$.v' as int), cast(j->'$.v' as string),"
                    + " cast(j->'$.other' as int) from json_mixed_type");
            assertContains(plan, "ExtendedColumnAccessPath");
            assertContains(plan, "/other");
            Assertions.assertFalse(plan.contains("ExtendedColumnAccessPath: [/j(bigint(20))/v"), plan);

            // A path read at one type is untouched by any of this.
            plan = getVerboseExplain("select cast(j->'$.v' as int) from json_mixed_type");
            assertContains(plan, "ExtendedColumnAccessPath");
            assertContains(plan, "/v");

            // Three types collide on the same name just as two do.
            plan = getVerboseExplain("select cast(j->'$.v' as int), cast(j->'$.v' as string),"
                    + " cast(j->'$.v' as double) from json_mixed_type");
            Assertions.assertFalse(plan.contains("ExtendedColumnAccessPath"), plan);

            // The predicate side goes through the same pre-pass as the projection.
            plan = getVerboseExplain("select cast(j->'$.v' as string) from json_mixed_type"
                    + " where cast(j->'$.v' as int) = 1");
            Assertions.assertFalse(plan.contains("ExtendedColumnAccessPath"), plan);
        } finally {
            starRocksAssert.dropTable("json_mixed_type");
            connectContext.getSessionVariable().setEnableLowCardinalityOptimize(true);
            connectContext.getSessionVariable().setUseLowCardinalityOptimizeV2(true);
        }
    }

    /**
     * An extended column's identity is the flat string columnId + "." + field1 + "." + field2..., and it
     * is taken apart again by splitting on "." -- by pathFromColumn here, and independently on the
     * backend, which rebuilds the same string with ColumnAccessPath::linear_path(). A column name that
     * carries a "." does not survive that round trip: the root is cut in the wrong place, so for a JSON
     * column named `j.a` the access path becomes /j/a/b. If the table also has a column actually called
     * j, the query silently reads that column instead -- measured on a cluster, `j.a`->'$.b' returned
     * column j's $.a.b. Without such a sibling it fails with "unknown access path: j".
     *
     * Path segments cannot reach this, JSON_PATH_VALID_PATTERN keeps them to [a-zA-Z0-9_-], so the root
     * is the only way in. Declining the rewrite for such a column leaves the expression on the JSON
     * column, which answers correctly.
     */
    @Test
    public void testSkipRewriteWhenTheJsonColumnNameCannotSurviveTheLinearPath() throws Exception {
        starRocksAssert.withTable("create table json_dotted_name (k int, j json, `j.a` json)"
                + " duplicate key(k) distributed by hash(k) buckets 1 properties('replication_num'='1')");
        try {
            // The shape that silently read the wrong column: a sibling named exactly the mis-cut root.
            String plan = getVerboseExplain(
                    "select cast(`j.a`->'$.b' as bigint) from json_dotted_name");
            Assertions.assertFalse(plan.contains("ExtendedColumnAccessPath"), plan);

            // No sibling to hit, so this one used to fail on the backend instead of reading wrongly.
            plan = getVerboseExplain(
                    "select cast(`j.a`->'$.b' as bigint) from json_dotted_name where k = 1");
            Assertions.assertFalse(plan.contains("ExtendedColumnAccessPath"), plan);

            // A quote in the name is the same round trip hazard: StrTokenizer escapes a quote by
            // doubling it, so a name carrying one cannot be re-encoded by wrapping either.
            starRocksAssert.withTable("create table json_quoted_name (k int, `a\"b` json)"
                    + " duplicate key(k) distributed by hash(k) buckets 1 properties('replication_num'='1')");
            plan = getVerboseExplain("select cast(`a\"b`->'$.c' as bigint) from json_quoted_name");
            Assertions.assertFalse(plan.contains("ExtendedColumnAccessPath"), plan);
            starRocksAssert.dropTable("json_quoted_name");

            // The plain column on the same table still gets the rewrite, so this declines per column.
            plan = getVerboseExplain("select cast(j->'$.b' as bigint) from json_dotted_name");
            Assertions.assertTrue(plan.contains("ExtendedColumnAccessPath"), plan);
        } finally {
            starRocksAssert.dropTable("json_dotted_name");
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testScanColumnStatisticsSurviveJsonPath() throws Exception {
        // GIVEN
        // A statistics storage that, like the statistics cache, returns UNKNOWN for the whole batch when one of the
        // requested names is not a column of the table, and has statistics for c1.
        StatisticStorage original = connectContext.getGlobalStateMgr().getStatisticStorage();
        List<List<String>> requested = new ArrayList<>();
        StatisticStorage storage = (StatisticStorage) Proxy.newProxyInstance(StatisticStorage.class.getClassLoader(),
                new Class<?>[] {StatisticStorage.class}, (proxy, method, args) -> {
                    if (method.getName().equals("getColumnStatistics") && args != null && args.length == 2) {
                        Table table = (Table) args[0];
                        List<String> names = (List<String>) args[1];
                        requested.add(names);
                        boolean resolvable = names.stream().allMatch(name -> table.getColumn(name) != null);
                        return names.stream()
                                .map(name -> resolvable && name.equalsIgnoreCase("c1") ?
                                        new ColumnStatistic(1, 100, 0, 4, 50) : ColumnStatistic.unknown())
                                .collect(Collectors.toList());
                    }
                    return method.invoke(original, args);
                });
        connectContext.getGlobalStateMgr().setStatisticStorage(storage);
        try {
            // WHEN
            String plan = getCostExplain("select /*+ SET_VAR(cbo_json_v2_rewrite=true) */ c1 from extend_predicate " +
                    "where get_json_string(c2, 'f2') = 'x'");

            // THEN
            // The scan reads the JSON path as its own column, which is never asked for, so c1 keeps its statistics.
            assertContains(plan, "c2.f2");
            List<String> c1Statistics = Arrays.stream(plan.split("\n")).map(String::trim)
                    .filter(line -> line.startsWith("* c1-->")).collect(Collectors.toList());
            Assertions.assertFalse(c1Statistics.isEmpty(), plan);
            Assertions.assertTrue(c1Statistics.stream().allMatch(line -> line.endsWith("ESTIMATE")), plan);
            Assertions.assertTrue(requested.stream().noneMatch(names -> names.contains("c2.f2")), requested.toString());
        } finally {
            connectContext.getGlobalStateMgr().setStatisticStorage(original);
        }
    }

    @Test
    public void testDeclineRewriteForPathDeeperThanTheAccessPathLimit() throws Exception {
        // Must track MAX_EXTENDED_COLUMN_PATH_DEPTH in JsonPathRewriteRule.
        int limit = 32;

        String atLimit = jsonPathOfDepth(limit);
        String plan = getVerboseExplain("select cast(c2->'" + atLimit + "' as bigint) from extend_predicate");
        Assertions.assertTrue(plan.contains("ExtendedColumnAccessPath"), plan);

        String pastLimit = jsonPathOfDepth(limit + 1);
        plan = getVerboseExplain("select cast(c2->'" + pastLimit + "' as bigint) from extend_predicate");
        Assertions.assertFalse(plan.contains("ExtendedColumnAccessPath"), plan);

        // Declining leaves the expression on the JSON column, which answers correctly, and the
        // subfield pruning channel still prunes what it can.
        assertContains(plan, "get_json_int");
        assertContains(plan, "ColumnAccessPath");

        // The predicate side goes through the same rewrite.
        plan = getVerboseExplain("select c1 from extend_predicate where cast(c2->'" + pastLimit + "' as bigint) = 1");
        Assertions.assertFalse(plan.contains("ExtendedColumnAccessPath"), plan);
    }

    private static String jsonPathOfDepth(int depth) {
        StringBuilder path = new StringBuilder("$");
        for (int i = 0; i < depth; i++) {
            path.append(".f").append(i);
        }
        return path.toString();
    }

    /**
     * An AGG or UNIQUE table merges the rows of one key on read, one column at a time, and the
     * extended column is materialized per segment -- below that merge. The merge therefore runs the
     * extended column's own aggregation over the subfield alone.
     *
     * <p>Only REPLACE means the same thing there as on the JSON it was cut from. REPLACE_IF_NOT_NULL
     * does not: "the JSON is NULL" and "the JSON has no such key" reach the subcolumn as one NULL,
     * and the two have to merge differently. Measured on a cluster, both single-column aggregations
     * answer one of them wrong -- REPLACE returns NULL for a key whose older JSON should have
     * survived the merge, REPLACE_IF_NOT_NULL carries that older subfield onto the newer JSON. So no
     * extended column is built over such a root; the expression stays on the JSON column, which
     * merges first and reads the subfield afterwards.
     */
    @Test
    public void testDeclineRewriteWhenTheAggregationCannotRunOnTheSubcolumn() throws Exception {
        starRocksAssert.withTable("create table json_agg_replace_if_not_null (k int, j json replace_if_not_null)"
                + " aggregate key(k) distributed by hash(k) buckets 1 properties('replication_num'='1')");
        starRocksAssert.withTable("create table json_agg_replace (k int, j json replace)"
                + " aggregate key(k) distributed by hash(k) buckets 1 properties('replication_num'='1')");
        starRocksAssert.withTable("create table json_unique (k int, j json)"
                + " unique key(k) distributed by hash(k) buckets 1 properties('replication_num'='1')");
        try {
            String plan = getVerboseExplain("select get_json_string(j, '$.s') from json_agg_replace_if_not_null");
            Assertions.assertFalse(plan.contains("ExtendedColumnAccessPath"), plan);
            // Declining leaves the expression on the JSON column, which answers correctly, and the
            // subfield pruning channel still prunes the read.
            assertContains(plan, "get_json_string");
            assertContains(plan, "ColumnAccessPath");

            // The predicate side goes through the same rewrite.
            plan = getVerboseExplain(
                    "select k from json_agg_replace_if_not_null where get_json_string(j, '$.s') = 'x'");
            Assertions.assertFalse(plan.contains("ExtendedColumnAccessPath"), plan);

            // REPLACE is faithful on a subfield, so the pushdown stays.
            plan = getVerboseExplain("select get_json_string(j, '$.s') from json_agg_replace");
            Assertions.assertTrue(plan.contains("ExtendedColumnAccessPath"), plan);

            // Every UNIQUE value column is REPLACE.
            plan = getVerboseExplain("select get_json_string(j, '$.s') from json_unique");
            Assertions.assertTrue(plan.contains("ExtendedColumnAccessPath"), plan);

            // A DUPLICATE table's value columns carry no aggregation at all.
            plan = getVerboseExplain("select get_json_string(c2, '$.s') from extend_predicate");
            Assertions.assertTrue(plan.contains("ExtendedColumnAccessPath"), plan);
        } finally {
            starRocksAssert.dropTable("json_agg_replace_if_not_null");
            starRocksAssert.dropTable("json_agg_replace");
            starRocksAssert.dropTable("json_unique");
        }
    }


}
