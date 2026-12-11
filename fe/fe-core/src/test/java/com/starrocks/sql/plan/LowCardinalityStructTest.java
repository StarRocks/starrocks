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

import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.OlapTable;
import com.starrocks.common.FeConstants;
import com.starrocks.sql.optimizer.statistics.IDictManager;
import com.starrocks.utframe.StarRocksAssert;
import mockit.Expectations;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

public class LowCardinalityStructTest extends PlanTestBase {

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        StarRocksAssert starRocksAssert = new StarRocksAssert(connectContext);
        starRocksAssert.withTable("""
                CREATE TABLE T (
                    KEY_COL             INTEGER NOT NULL,
                    VARCHAR_COL         VARCHAR(25),
                    ARRAY_VARCHAR_COL   ARRAY<VARCHAR(40)>,
                    INTEGER_COL         INTEGER)
                ENGINE=OLAP
                DUPLICATE KEY(`KEY_COL`)
                COMMENT "OLAP"
                DISTRIBUTED by HASH(`KEY_COL`) BUCKETS 1
                PROPERTIES (
                    "replication_num" = "1",
                    "in_memory" = "false"
                );
                """);

        starRocksAssert.withTable("""
                CREATE TABLE T2 (
                    KEY_COL2            INTEGER NOT NULL,
                    VARCHAR_COL2        VARCHAR(25),
                    ARRAY_VARCHAR_COL2  ARRAY<VARCHAR(40)>,
                    INTEGER_COL2        INTEGER)
                ENGINE=OLAP
                DUPLICATE KEY(`KEY_COL2`)
                COMMENT "OLAP"
                DISTRIBUTED by HASH(`KEY_COL2`) BUCKETS 1
                PROPERTIES (
                    "replication_num" = "1",
                    "in_memory" = "false"
                );
                """);

        starRocksAssert.withTable("""
                CREATE TABLE T_WITH_STRUCT (
                    KEY_COL             INTEGER NOT NULL,
                    VARCHAR_COL         VARCHAR(25),
                    ARRAY_VARCHAR_COL   ARRAY<VARCHAR(40)>,
                    INTEGER_COL         INTEGER,
                    STRUCT_COL          STRUCT<VARCHAR_FIELD VARCHAR(50), INTEGER_FIELD INTEGER>)
                ENGINE=OLAP
                DUPLICATE KEY(`KEY_COL`)
                COMMENT "OLAP"
                DISTRIBUTED by HASH(`KEY_COL`) BUCKETS 1
                PROPERTIES (
                    "replication_num" = "1",
                    "in_memory" = "false"
                );
                """);

        FeConstants.USE_MOCK_DICT_MANAGER = true;
        connectContext.getSessionVariable().setSqlMode(2);
        connectContext.getSessionVariable().setEnableLowCardinalityOptimize(true);
        connectContext.getSessionVariable().setCboCteReuse(false);
        connectContext.getSessionVariable().setUseLowCardinalityOptimizeV2(true);
        connectContext.getSessionVariable().setEnableStructLowCardinalityOptimize(true);
        connectContext.getSessionVariable().setEnableArrayAggLowCardinalityOptimize(true);
    }

    @AfterAll
    public static void afterClass() {
        FeConstants.USE_MOCK_DICT_MANAGER = false;
        connectContext.getSessionVariable().setSqlMode(0);
        connectContext.getSessionVariable().setEnableLowCardinalityOptimize(false);
        connectContext.getSessionVariable().setUseLowCardinalityOptimizeV2(false);
        connectContext.getSessionVariable().setEnableStructLowCardinalityOptimize(false);
        connectContext.getSessionVariable().setEnableArrayAggLowCardinalityOptimize(false);
    }

    @Test
    public void testStructOfStringColumnNeedsNoAnchor() throws Exception {
        // RB-1168: a field of a struct built in place from a low-cardinality string column is planned as a string
        // expression on the dictionary values, not with an anchor that builds the struct from the dict codes. The
        // scan pushes the predicate down to the storage layer, which evaluates it on the dictionary's string values.
        String sql = """
                SELECT c1 FROM (SELECT ! ! (named_struct('a', VARCHAR_COL, 'b', VARCHAR_COL).b) FROM T) t(c1)
                WHERE c1 IS NULL
                UNION ALL
                SELECT c1 FROM (SELECT ! ! (named_struct('a', VARCHAR_COL, 'b', VARCHAR_COL).b) FROM T) t(c1)
                WHERE NOT (c1 IS NULL)
                """;
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("DictDecode("), plan);
        Assertions.assertFalse(plan.contains("struct<`a` int(11), `b` int(11)>"), plan);

        // The same holds when the struct also has a field built from a dict-encoded array column.
        sql = "SELECT INTEGER_COL FROM T WHERE upper(STRUCT(VARCHAR_COL, ARRAY_VARCHAR_COL, INTEGER_COL).col1) = 'X'";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("DictDecode("), plan);
        Assertions.assertFalse(plan.contains("struct<`col1` int(11)"), plan);
    }

    @Test
    public void testExpressionDictField() throws Exception {
        String sql = """
                SELECT UPPER(STRUCT(VARCHAR_COL, ARRAY_VARCHAR_COL, INTEGER_COL).col1)
                FROM T
                """;
        String plan = getVerboseExplain(sql);
        String expected = "5 <-> DictDecode([6: VARCHAR_COL, INT, true], [upper[(<place-holder>); args: VARCHAR; " +
                "result: VARCHAR; args nullable: true; result nullable: true]])";
        Assertions.assertTrue(plan.contains(expected), plan);
    }

    @Test
    public void testExpressionNonDictField() throws Exception {
        String sql = """
                SELECT STRUCT(VARCHAR_COL, INTEGER_COL).col2
                FROM T
                """;
        String plan = getVerboseExplain(sql);
        String expected = "5 <-> row[([2: VARCHAR_COL, VARCHAR, true], [4: INTEGER_COL, INT, true]); " +
                "args: VARCHAR,INT; result: struct<`col1` varchar(25), `col2` int(11)>; args nullable: true; " +
                "result nullable: true].col2[true";
        Assertions.assertTrue(plan.contains(expected), plan);
    }

    @Test
    public void testExpressionAllFields() throws Exception {
        String sql = """
                WITH T AS (
                    SELECT STRUCT(VARCHAR_COL, ARRAY_VARCHAR_COL, INTEGER_COL) AS S
                    FROM T
                )
                SELECT S.col1, S.col2, S.col3 FROM T
                """;
        String plan = getVerboseExplain(sql);
        String expected = "  |  11 <-> DictDecode([9: VARCHAR_COL, INT, true], [<place-holder>])\n" +
                "  |  12 <-> DictDecode([10: ARRAY_VARCHAR_COL, ARRAY<INT>, true], [<place-holder>])\n";
        Assertions.assertTrue(plan.contains(expected), plan);
    }

    @Test
    public void testStructArgument() throws Exception {
        String sql = """
                SELECT TO_JSON(STRUCT(VARCHAR_COL, INTEGER_COL, ARRAY_VARCHAR_COL))
                FROM T
                """;
        String plan = getVerboseExplain(sql);
        String expected = "5 <-> to_json[(row[([2: VARCHAR_COL, VARCHAR, true], [4: INTEGER_COL, INT, true], " +
                "[3: ARRAY_VARCHAR_COL, ARRAY<VARCHAR(40)>, true]); args: VARCHAR,INT,INVALID_TYPE; result: " +
                "struct<`col1` varchar(25), `col2` int(11), `col3` array<varchar(40)>>; args nullable: true; result " +
                "nullable: true]); args: INVALID_TYPE; result: JSON; args nullable: true; result nullable: true]";
        Assertions.assertTrue(plan.contains(expected), plan);
    }

    @Test
    public void testTopLevelStructNonProfitable() throws Exception {
        String sql = "SELECT STRUCT(VARCHAR_COL, ARRAY_VARCHAR_COL, INTEGER_COL) FROM T";
        String plan = getVerboseExplain(sql);
        String expected = "5 <-> row[([2: VARCHAR_COL, VARCHAR, true], [3: ARRAY_VARCHAR_COL, " +
                "ARRAY<VARCHAR(40)>, true], [4: INTEGER_COL, INT, true])";
        Assertions.assertTrue(plan.contains(expected), plan);
    }

    @Test
    public void testNamedStructTopLevel() throws Exception {
        String sql = """
                SELECT named_struct('c1', VARCHAR_COL, 'c2', ARRAY_VARCHAR_COL, 'c3', INTEGER_COL)
                FROM T
                ORDER BY VARCHAR_COL
                """;
        String plan = getVerboseExplain(sql);
        String expected = "5 <-> named_struct[('c1', DictDecode([6: VARCHAR_COL, INT, true], [<place-holder>], " +
                "[8: named_struct, struct<`c1` int(11), `c2` array<int(11)>, `c3` int(11)>, true].c1[true]), 'c2', " +
                "DictDecode([7: ARRAY_VARCHAR_COL, ARRAY<INT>, true], [<place-holder>], [8: named_struct, " +
                "struct<`c1` int(11), `c2` array<int(11)>, `c3` int(11)>, true].c2[true]), 'c3', [8: named_struct, " +
                "struct<`c1` int(11), `c2` array<int(11)>, `c3` int(11)>, true].c3[true]); args: " +
                "VARCHAR,VARCHAR,VARCHAR,INVALID_TYPE,VARCHAR,INT; result: struct<`c1` varchar(25), `c2` " +
                "array<varchar(40)>, `c3` int(11)>; args nullable: true; result nullable: true]";
        Assertions.assertTrue(plan.contains(expected), plan);
    }

    @Test
    public void testNamedStructGetFields() throws Exception {
        String sql = """
                WITH TB2 AS (
                    SELECT named_struct('c1', VARCHAR_COL, 'c2', ARRAY_VARCHAR_COL, 'c3', INTEGER_COL) AS S
                    FROM T
                )
                SELECT S.c1, S.c2, S.c3 FROM TB2
                """;
        String plan = getVerboseExplain(sql);
        String expected = "  |  11 <-> DictDecode([9: VARCHAR_COL, INT, true], [<place-holder>])\n" +
                "  |  12 <-> DictDecode([10: ARRAY_VARCHAR_COL, ARRAY<INT>, true], [<place-holder>])\n";
        Assertions.assertTrue(plan.contains(expected), plan);
    }

    @Test
    public void testOrderByDefineDictField() throws Exception {
        String sql = """
                SELECT UPPER(STRUCT(VARCHAR_COL, INTEGER_COL).col1)
                FROM T
                ORDER BY UPPER(STRUCT(VARCHAR_COL, INTEGER_COL).col1)
                """;
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("  Global Dict Exprs:\n" +
                "    7: DictDefine(6: VARCHAR_COL, [upper(<place-holder>)])\n" +
                "\n" +
                "  4:Decode\n" +
                "  |  <dict id 7> : <string id 5>"), plan);
    }

    @Test
    public void testArrayDictField() throws Exception {
        String sql = "SELECT STRUCT(ARRAY_VARCHAR_COL, VARCHAR_COL).col1 FROM T";
        String plan = getVerboseExplain(sql);
        String expected = "5 <-> DictDecode([6: ARRAY_VARCHAR_COL, ARRAY<INT>, true], [<place-holder>])";
        Assertions.assertTrue(plan.contains(expected), plan);
    }

    @Test
    public void testArrayElementDictField() throws Exception {
        String sql = "SELECT STRUCT(ARRAY_VARCHAR_COL, VARCHAR_COL).col1[1] FROM T";
        String plan = getVerboseExplain(sql);
        String expected = "5 <-> DictDecode([6: ARRAY_VARCHAR_COL, ARRAY<INT>, true], [<place-holder>], " +
                "[6: ARRAY_VARCHAR_COL, ARRAY<INT>, true][1])";
        Assertions.assertTrue(plan.contains(expected), plan);
    }

    @Test
    public void testStructField() throws Exception {
        String sql = """
                SELECT STRUCT(STRUCT(VARCHAR_COL), ARRAY_VARCHAR_COL), UPPER(VARCHAR_COL)
                FROM T
                ORDER BY INTEGER_COL
                """;
        String plan = getVerboseExplain(sql);
        String expected = "  1:Project\n" +
                "  |  output columns:\n" +
                "  |  4 <-> [4: INTEGER_COL, INT, true]\n" +
                "  |  5 <-> row[(row[(DictDecode([7: VARCHAR_COL, INT, true], [<place-holder>])); args: VARCHAR; " +
                "result: struct<`col1` varchar(25)>; args nullable: true; result nullable: true], [3: " +
                "ARRAY_VARCHAR_COL, ARRAY<VARCHAR(40)>, true]); args: INVALID_TYPE,INVALID_TYPE; result: " +
                "struct<`col1` struct<`col1` varchar(25)>, `col2` array<varchar(40)>>; args nullable: true;" +
                " result nullable: true]\n" +
                "  |  8 <-> DictDefine([7: VARCHAR_COL, INT, true], [upper[(<place-holder>); args: VARCHAR; result:" +
                " VARCHAR; args nullable: true; result nullable: true]])";
        Assertions.assertTrue(plan.contains(expected), plan);
    }

    @Test
    public void testJoin() throws Exception {
        String sql = """
                WITH TB1 AS (
                    SELECT struct(VARCHAR_COL) S1
                    FROM T
                    ORDER BY INTEGER_COL
                    limit 10
                ),
                TB2 AS (
                    SELECT struct(VARCHAR_COL2) S2
                    FROM T2
                    ORDER BY INTEGER_COL2
                    limit 10
                )
                SELECT S1, S2
                FROM TB1 CROSS JOIN TB2;
                """;
        String plan = getVerboseExplain(sql);
        String expected = "  10:Project\n" +
                "  |  output columns:\n" +
                "  |  5 <-> named_struct[('col1', DictDecode([11: VARCHAR_COL, INT, true], [<place-holder>], [13: " +
                "row, struct<`col1` int(11)>, true].col1[true])); args: VARCHAR,VARCHAR; result: struct<`col1` " +
                "varchar(25)>; args nullable: true; result nullable: true]\n" +
                "  |  10 <-> named_struct[('col1', DictDecode([12: VARCHAR_COL2, INT, true], [<place-holder>], [14:" +
                " row, struct<`col1` int(11)>, true].col1[true])); args: VARCHAR,VARCHAR; result: struct<`col1` " +
                "varchar(25)>; args nullable: true; result nullable: true]\n";
        Assertions.assertTrue(plan.contains(expected), plan);
    }

    @Test
    public void testTwoStageDecode() throws Exception {
        String sql = """
                SELECT STRUCT(VARCHAR_COL), ARRAY_VARCHAR_COL, INTEGER_COL
                FROM T
                ORDER BY KEY_COL
                """;
        String plan = getVerboseExplain(sql);
        String expected = "  6:Decode\n" +
                "  |  <dict id 7> : <string id 3>\n" +
                "  |  cardinality: 1\n" +
                "  |  \n" +
                "  5:Project\n" +
                "  |  output columns:\n" +
                "  |  4 <-> [4: INTEGER_COL, INT, true]\n" +
                "  |  5 <-> named_struct[('col1', DictDecode([6: VARCHAR_COL, INT, true], [<place-holder>], [8: row," +
                " struct<`col1` int(11)>, true].col1[true])); args: VARCHAR,VARCHAR; result: struct<`col1` varchar(25)>; " +
                "args nullable: true; result nullable: true]\n" +
                "  |  7 <-> [7: ARRAY_VARCHAR_COL, ARRAY<INT>, true]";
        Assertions.assertTrue(plan.contains(expected), plan);
    }

    @Test
    public void testAggregation() throws Exception {
        String sql = """
                WITH TB AS (
                    SELECT STRUCT(VARCHAR_COL, INTEGER_COL) S
                        FROM T
                ),
                TB2 AS (
                    SELECT ANY_VALUE(S) A
                    FROM TB
                )
                SELECT A
                FROM TB2
                """;
        ExecPlan plan2 = getExecPlan(sql);
        Assertions.assertNotNull(plan2);
        String plan = getVerboseExplain(sql);
        String expected = "  3:Project\n" +
                "  |  output columns:\n" +
                "  |  6 <-> named_struct[('col1', DictDecode([7: VARCHAR_COL, INT, true], [<place-holder>], [9: " +
                "any_value, struct<`col1` int(11), `col2` int(11)>, true].col1[true]), 'col2', [9: any_value, struct<`col1`" +
                " int(11), `col2` int(11)>, true].col2[true]); args: VARCHAR,VARCHAR,VARCHAR,INT; result: struct<`col1`" +
                " varchar(25), `col2` int(11)>; args nullable: true; result nullable: true]\n";
        Assertions.assertTrue(plan.contains(expected), plan);
    }

    @Test
    public void testAggregationGetFields() throws Exception {
        String sql = """
                WITH TB AS (
                    SELECT STRUCT(VARCHAR_COL, INTEGER_COL, ARRAY_VARCHAR_COL) S
                        FROM T
                ),
                TB2 AS (
                    SELECT ANY_VALUE(S) A
                    FROM TB
                )
                SELECT A.col1, A.col2, A.col3
                FROM TB2
                """;
        ExecPlan plan2 = getExecPlan(sql);
        Assertions.assertNotNull(plan2);
        String plan = getVerboseExplain(sql);
        String expected = "  3:Project\n" +
                "  |  output columns:\n" +
                "  |  7 <-> DictDecode([13: VARCHAR_COL, INT, true], [<place-holder>], [16: any_value, struct<`col1` " +
                "int(11), `col2` int(11), `col3` array<int(11)>>, true].col1[true])\n" +
                "  |  8 <-> [16: any_value, struct<`col1` int(11), `col2` int(11), `col3` array<int(11)>>, true].col2" +
                "[false]\n" +
                "  |  9 <-> DictDecode([14: ARRAY_VARCHAR_COL, ARRAY<INT>, true], [<place-holder>], [16: any_value, " +
                "struct<`col1` int(11), `col2` int(11), `col3` array<int(11)>>, true].col3[true])\n";
        Assertions.assertTrue(plan.contains(expected), plan);
    }

    @Test
    public void testJoinAggregation() throws Exception {
        String sql = """
                WITH TB AS (
                    SELECT STRUCT(VARCHAR_COL, INTEGER_COL) S
                        FROM T
                ),
                TB2 AS (
                    SELECT ANY_VALUE(S) A
                    FROM TB
                ),
                TB3 AS (
                    SELECT STRUCT(VARCHAR_COL2, INTEGER_COL2) S
                    FROM T2
                ),
                TB4 AS (
                    SELECT ANY_VALUE(S) A
                    from TB3
                )
                SELECT TB2.A c1, TB4.A c2
                FROM TB2 CROSS JOIN TB4
                """;
        String plan = getVerboseExplain(sql);
        String expected = "  8:Project\n" +
                "  |  output columns:\n" +
                "  |  6 <-> named_struct[('col1', DictDecode([13: VARCHAR_COL, INT, true], [<place-holder>], [16: " +
                "any_value, struct<`col1` int(11), `col2` int(11)>, true].col1[true]), 'col2', [16: any_value, struct" +
                "<`col1` int(11), `col2` int(11)>, true].col2[true]); args: VARCHAR,VARCHAR,VARCHAR,INT; result: struct" +
                "<`col1` varchar(25), `col2` int(11)>; args nullable: true; result nullable: true]\n" +
                "  |  12 <-> named_struct[('col1', DictDecode([14: VARCHAR_COL2, INT, true], [<place-holder>], [18: " +
                "any_value, struct<`col1` int(11), `col2` int(11)>, true].col1[true]), 'col2', [18: any_value, struct" +
                "<`col1` int(11), `col2` int(11)>, true].col2[true]); args: VARCHAR,VARCHAR,VARCHAR,INT; result: struct" +
                "<`col1` varchar(25), `col2` int(11)>; args nullable: true; result nullable: true]\n";
        Assertions.assertTrue(plan.contains(expected), plan);
    }

    @Test
    public void testNoStringFieldsInStruct() throws Exception {
        String sql = """
                SELECT STRUCT(INTEGER_COL), UPPER(VARCHAR_COL), STRUCT(INTEGER_COL).col1, STRUCT(1).col1
                FROM T;
                """;
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("  1:Project\n" +
                "  |  output columns:\n" +
                "  |  5 <-> [10: row, struct<`col1` int(11)>, true]\n" +
                "  |  6 <-> DictDecode([9: VARCHAR_COL, INT, true], [upper[(<place-holder>); args: VARCHAR; result: " +
                "VARCHAR; args nullable: true; result nullable: true]])\n" +
                "  |  7 <-> [10: row, struct<`col1` int(11)>, true].col1[true]\n" +
                "  |  8 <-> row[(1); args: TINYINT; result: struct<`col1` tinyint(4)>; args nullable: false; " +
                "result nullable: true].col1[true]"), plan);
    }

    @Test
    public void testAggregatedStructAsArgument() throws Exception {
        String sql = """
                WITH TB AS (
                    SELECT STRUCT(VARCHAR_COL, INTEGER_COL) S
                        from T
                ),
                TB2 AS (
                    SELECT ANY_VALUE(S) A
                    from TB
                )
                SELECT TO_JSON(A)
                FROM TB2
                """;
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("  3:Project\n" +
                "  |  output columns:\n" +
                "  |  7 <-> to_json[(named_struct[('col1', DictDecode([8: VARCHAR_COL, INT, true], [<place-holder>], " +
                "[10: any_value, struct<`col1` int(11), `col2` int(11)>, true].col1[true]), 'col2', [10: any_value, " +
                "struct<`col1` int(11), `col2` int(11)>, true].col2[true]); args: VARCHAR,VARCHAR,VARCHAR,INT; result: " +
                "struct<`col1` varchar(25), `col2` int(11)>; args nullable: true; result nullable: true]); args: " +
                "INVALID_TYPE; result: JSON; args nullable: true; result nullable: true]\n"), plan);
    }

    @Test
    public void testStructInScan() throws Exception {
        String sql = """
                SELECT STRUCT_COL, UPPER(STRUCT_COL.VARCHAR_FIELD), UPPER(VARCHAR_COL)
                FROM T_WITH_STRUCT
                """;
        String plan = getVerboseExplain(sql);
        String expected = "  1:Project\n" +
                "  |  output columns:\n" +
                "  |  5 <-> [5: STRUCT_COL, struct<`VARCHAR_FIELD` varchar(50), `INTEGER_FIELD` int(11)>, true]\n" +
                "  |  6 <-> upper[([5: STRUCT_COL, struct<`VARCHAR_FIELD` varchar(50), `INTEGER_FIELD` int(11)>, true]." +
                "VARCHAR_FIELD[true]); args: VARCHAR; result: VARCHAR; args nullable: true; result nullable: true]\n" +
                "  |  7 <-> DictDecode([8: VARCHAR_COL, INT, true], [upper[(<place-holder>); args: VARCHAR; " +
                "result: VARCHAR; args nullable: true; result nullable: true]])\n";
        Assertions.assertTrue(plan.contains(expected), plan);
    }

    @Test
    public void testArrayAggString1Stage() throws Exception {
        String sql = """
                SELECT /*+ SET_VAR(new_planner_agg_stage='1') */
                ARRAY_AGG(VARCHAR_COL ORDER BY VARCHAR_COL, INTEGER_COL)
                FROM T
                """;
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("  2:Decode\n" +
                "  |  <dict id 7> : <string id 5>\n" +
                "  |  cardinality: 1\n" +
                "  |  \n" +
                "  1:AGGREGATE (update finalize)\n" +
                "  |  aggregate: array_agg[([6: VARCHAR_COL, INT, true], [6: VARCHAR_COL, INT, true], " +
                "[4: INTEGER_COL, INT, true]); args: INT,INT,INT; result: ARRAY<INT>; " +
                "args nullable: true; result nullable: true]\n" +
                "  |  cardinality: 1"), plan);
    }

    @Test
    public void testArrayAggString2Stage() throws Exception {
        String sql = """
                SELECT /*+ SET_VAR(new_planner_agg_stage='2') */
                ARRAY_AGG(VARCHAR_COL ORDER BY VARCHAR_COL, INTEGER_COL)
                FROM T
                """;
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("  4:Decode\n" +
                "  |  <dict id 7> : <string id 5>\n" +
                "  |  cardinality: 1\n" +
                "  |  \n" +
                "  3:AGGREGATE (merge finalize)\n" +
                "  |  aggregate: array_agg[([7: array_agg, struct<`col1` array<int(11)>, `col2` array<int(11)>, " +
                "`col3` array<int(11)>>, true]); args: INT,INT,INT; result: ARRAY<INT>; args nullable: true; " +
                "result nullable: true]"), plan);
    }

    @Test
    public void testArrayAggString3Stage() throws Exception {
        String sql = """
                SELECT /*+ SET_VAR(new_planner_agg_stage='3') */
                ARRAY_AGG(DISTINCT VARCHAR_COL)
                FROM T
                GROUP BY KEY_COL 
                """;
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("Global Dict Exprs:\n" +
                "    7: DictDefine(6: VARCHAR_COL, [<place-holder>])\n" +
                "\n" +
                "  6:Decode\n" +
                "  |  <dict id 7> : <string id 5>\n" +
                "  |  cardinality: 1\n" +
                "  |  \n" +
                "  5:Project\n" +
                "  |  output columns:\n" +
                "  |  7 <-> [7: array_agg, ARRAY<INT>, true]\n" +
                "  |  cardinality: 1\n" +
                "  |  \n" +
                "  4:AGGREGATE (update finalize)\n" +
                "  |  aggregate: array_agg[([6: VARCHAR_COL, INT, true]); args: INT; result: ARRAY<INT>; " +
                "args nullable: true; result nullable: true]\n" +
                "  |  group by: [1: KEY_COL, INT, false]"), plan);
    }

    @Test
    public void testArrayAggString4Stage() throws Exception {
        String sql = """
                SELECT /*+ SET_VAR(new_planner_agg_stage='4') */
                ARRAY_AGG(DISTINCT VARCHAR_COL ORDER BY VARCHAR_COL, INTEGER_COL)
                FROM T
                """;
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("7:Decode\n" +
                "  |  <dict id 7> : <string id 5>\n" +
                "  |  cardinality: 1\n" +
                "  |  \n" +
                "  6:AGGREGATE (merge finalize)\n" +
                "  |  aggregate: array_agg[([7: array_agg, struct<`col1` array<int(11)>, `col2` array<int(11)>, " +
                "`col3` array<int(11)>>, true]); args: INT,INT,INT; result: ARRAY<INT>; args nullable: true; " +
                "result nullable: true]"), plan);
    }

    @Test
    public void testArrayAggString4StageGetElement() throws Exception {
        String sql = """
                SELECT /*+ SET_VAR(new_planner_agg_stage='4') */
                UPPER(ARRAY_AGG(DISTINCT VARCHAR_COL ORDER BY VARCHAR_COL, INTEGER_COL)[1])
                FROM T
                """;
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("Global Dict Exprs:\n" +
                "    9: DictDefine(8: VARCHAR_COL, [<place-holder>])\n" +
                "\n" +
                "  7:Project\n" +
                "  |  output columns:\n" +
                "  |  6 <-> DictDecode([9: array_agg, ARRAY<INT>, true], [upper[(<place-holder>); args: VARCHAR; " +
                "result: VARCHAR; args nullable: true; result nullable: true]], " +
                "[9: array_agg, ARRAY<INT>, true][1])\n" +
                "  |  cardinality: 1\n" +
                "  |  \n" +
                "  6:AGGREGATE (merge finalize)\n" +
                "  |  aggregate: array_agg[([9: array_agg, struct<`col1` array<int(11)>, `col2` array<int(11)>, " +
                "`col3` array<int(11)>>, true]); args: INT,INT,INT; result: ARRAY<INT>; args nullable: true;" +
                " result nullable: true]"), plan);
    }

    @Test
    public void testArrayAggMultipleStages() throws Exception {
        String sql = """
                select array_agg(distinct VARCHAR_COL order by 1 asc), array_agg(VARCHAR_COL order by 1 desc)
                from T
                order by 1;
                """;
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("  6:AGGREGATE (merge finalize)\n" +
                "  |  aggregate: array_agg[([8: array_agg, struct<`col1` array<int(11)>, `col2` array<int(11)>>, true]);" +
                " args: INT,INT; result: ARRAY<INT>; args nullable: true; result nullable: true], " +
                "array_agg[([9: array_agg, struct<`col1` array<int(11)>, `col2` array<int(11)>>, true]); args: INT,INT;" +
                " result: ARRAY<INT>; args nullable: true; result nullable: true]\n"), plan);
    }

    @Test
    public void testPartialEncoding() throws Exception {
        String sql = """
                select array_agg(VARCHAR_COL order by VARCHAR_COL2), GROUP_CONCAT(VARCHAR_COL2)
                from T JOIN T2 ON (KEY_COL = KEY_COL2)
                """;
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains(" 9:Decode\n" +
                "  |  <dict id 13> : <string id 9>\n" +
                "  |  cardinality: 1\n" +
                "  |  \n" +
                "  8:AGGREGATE (merge finalize)\n" +
                "  |  aggregate: array_agg[([13: array_agg, struct<`col1` array<int(11)>, `col2` array<varchar(25)>>," +
                " true]); args: INT,VARCHAR; result: ARRAY<INT>; args nullable: true; result nullable: true], " +
                "group_concat[([10: group_concat, struct<`col1` array<varchar>, `col2` array<varchar>>, true], ',');" +
                " args: VARCHAR,VARCHAR; result: VARCHAR; args nullable: true; result nullable: true]\n" +
                "  |  cardinality: 1"), plan);
    }

    @Test
    public void testArrayAggSortOnlyEncodingSingleStage() throws Exception {
        String sql = """
                SELECT /*+ SET_VAR(new_planner_agg_stage='1') */ ARRAY_AGG(INTEGER_COL ORDER BY VARCHAR_COL)
                FROM T
                """;
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("1:AGGREGATE (update finalize)\n" +
                "  |  aggregate: array_agg[([4: INTEGER_COL, INT, true], [6: VARCHAR_COL, INT, true]); args: INT,INT;" +
                " result: ARRAY<INT>; args nullable: true; result nullable: true]\n" +
                "  |  cardinality: 1"), plan);
    }

    @Test
    public void testArrayAggSortOnlyEncodingTwoStage() throws Exception {
        String sql = """
                SELECT /*+ SET_VAR(new_planner_agg_stage='2') */ ARRAY_AGG(INTEGER_COL ORDER BY VARCHAR_COL)
                FROM T
                """;
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("3:AGGREGATE (merge finalize)\n" +
                "  |  aggregate: array_agg[([5: array_agg, struct<`col1` array<int(11)>, `col2` array<int(11)>>, " +
                "true]); args: INT,INT; result: ARRAY<INT>; args nullable: true; result nullable: true]\n" +
                "  |  cardinality: 1"), plan);
    }

    @Test
    public void testArrayAggArrayOfString() throws Exception {
        String sql = """
                SELECT /*+ SET_VAR(new_planner_agg_stage='2') */ ARRAY_AGG(ARRAY_VARCHAR_COL)
                FROM T
                """;
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains(" 1:AGGREGATE (update serialize)\n" +
                "  |  aggregate: array_agg[([3: ARRAY_VARCHAR_COL, ARRAY<VARCHAR(40)>, true]); args: INVALID_TYPE; " +
                "result: struct<`col1` array<array<varchar(40)>>>; args nullable: true; result nullable: true]\n" +
                "  |  cardinality: 1"), plan);
    }

    @Test
    public void testArrayAggNonLowCardStringInput1Stage() throws Exception {
        String sql = """
                SELECT /*+ SET_VAR(new_planner_agg_stage='1') */
                ARRAY_AGG(VARCHAR_COL ORDER BY VARCHAR_COL2)
                FROM T JOIN T2 ON (KEY_COL = KEY_COL2)
                """;

        IDictManager dictManager = IDictManager.getInstance();
        new Expectations(dictManager) {
            {
                // Explicitly model: VARCHAR_COL has no dict; other columns keep the default behavior.
                dictManager.hasGlobalDict((OlapTable) any, ColumnId.create("VARCHAR_COL"), anyLong);
                result = false;
                minTimes = 0;

                dictManager.hasGlobalDict((OlapTable) any, (ColumnId) any, anyLong);
                result = true;
                minTimes = 0;
            }
        };

        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("6:AGGREGATE (update finalize)\n" +
                "  |  aggregate: array_agg[([2: VARCHAR_COL, VARCHAR, true], [10: VARCHAR_COL2, INT, true]); " +
                "args: VARCHAR,INT; result: ARRAY<VARCHAR(25)>; args nullable: true; result nullable: true]\n"), plan);
    }

    @Test
    public void testArrayAggNonLowCardStringInput2Stage() throws Exception {
        String sql = """
                SELECT /*+ SET_VAR(new_planner_agg_stage='2') */
                ARRAY_AGG(VARCHAR_COL ORDER BY VARCHAR_COL2)
                FROM T JOIN T2 ON (KEY_COL = KEY_COL2)
                """;

        IDictManager dictManager = IDictManager.getInstance();
        new Expectations(dictManager) {
            {
                dictManager.hasGlobalDict((OlapTable) any, ColumnId.create("VARCHAR_COL"), anyLong);
                result = false;
            }
        };

        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("7:AGGREGATE (merge finalize)\n" +
                "  |  aggregate: array_agg[([9: array_agg, struct<`col1` array<varchar(25)>, `col2` array<int(11)>>, " +
                "true]); args: VARCHAR,INT; result: ARRAY<VARCHAR(25)>; args nullable: true; result nullable: " +
                "true]"), plan);
    }

    @Test
    public void testArrayAggWithDecodeInMiddle() throws Exception {
        String sql = """ 
                SELECT
                GROUP_CONCAT(DISTINCT VARCHAR_COL), ARRAY_AGG(KEY_COL ORDER BY VARCHAR_COL)
                FROM T
                """;
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("1:AGGREGATE (update serialize)\n" +
                "  |  STREAMING\n" +
                "  |  aggregate: array_agg[([1: KEY_COL, INT, false], [7: VARCHAR_COL, INT, true]); args: INT,INT; " +
                "result: struct<`col1` array<int(11)>, `col2` array<int(11)>>; args nullable: true; result nullable: " +
                "true]\n" +
                "  |  group by: [7: VARCHAR_COL, INT, true]"), plan);
        Assertions.assertTrue(plan.contains("3:AGGREGATE (merge serialize)\n" +
                "  |  aggregate: array_agg[([6: array_agg, struct<`col1` array<int(11)>, `col2` array<int(11)>>, " +
                "true]); args: INT,INT; result: ARRAY<INT>; args nullable: true; result nullable: true]\n" +
                "  |  group by: [7: VARCHAR_COL, INT, true]"), plan);
        Assertions.assertTrue(plan.contains("5:AGGREGATE (update serialize)\n" +
                "  |  aggregate: group_concat[([2: VARCHAR_COL, VARCHAR(25), true], ','); args: VARCHAR,VARCHAR; " +
                "result: struct<`col1` array<varchar>, `col2` array<varchar>>; args nullable: true; result nullable: " +
                "true], array_agg[([6: array_agg, ARRAY<INT>, true]); args: INT,INT; result: struct<`col1` " +
                "array<int(11)>, `col2` array<int(11)>>; args nullable: true; result nullable: true]"), plan);
        Assertions.assertTrue(plan.contains("  7:AGGREGATE (merge finalize)\n" +
                "  |  aggregate: group_concat[([5: group_concat, struct<`col1` array<varchar>, `col2` " +
                "array<varchar>>, true], ','); args: VARCHAR,VARCHAR; result: VARCHAR; args nullable: true; result " +
                "nullable: true], array_agg[([6: array_agg, struct<`col1` array<int(11)>, `col2` array<int(11)>>, " +
                "true]); args: INT,INT; result: ARRAY<INT>; args nullable: true; result nullable: true]\n" +
                "  "), plan);
    }

    @Test
    public void testArrayAggConstantValueWithLowCardOrderKey() throws Exception {
        String sql = "SELECT array_agg('x' ORDER BY VARCHAR_COL) FROM T";
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("1:AGGREGATE (update finalize)\n" +
                "  |  aggregate: array_agg[('x', [6: VARCHAR_COL, INT, true]); args: VARCHAR,INT; " +
                "result: ARRAY<VARCHAR>; args nullable: true; result nullable: true]"), plan);
    }

    @Test
    public void testConstantStructFieldInLowCardExpr() throws Exception {
        // Reproduces issue 84329: a field of a constant struct has no entry in StructManager, so
        // DecodeContext.getUseStringRef and GlobalDictRewriter.visitSubfield must treat it as an
        // untracked constant operand instead of throwing NPE. Expected plan matches the equivalent
        // query with the constant field inlined (SELECT CONCAT(VARCHAR_COL, 'V') ...).
        String sql = "SELECT CONCAT(VARCHAR_COL, named_struct('f2', 'V').f2) x FROM T ORDER BY x";
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("  Global Dict Exprs:\n" +
                "    7: DictDefine(6: VARCHAR_COL, [concat(<place-holder>, 'V')])\n"), plan);
        Assertions.assertTrue(plan.contains(
                "7 <-> DictDefine([6: VARCHAR_COL, INT, true], [concat[(<place-holder>, 'V');"), plan);
        Assertions.assertTrue(plan.contains("  4:Decode\n  |  <dict id 7> : <string id 5>"), plan);

        sql = "SELECT /*+ SET_VAR(new_planner_agg_stage='2') */ " +
                "CONCAT(VARCHAR_COL, named_struct('f2', 'V').f2) x, COUNT(*) FROM T GROUP BY x";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("  Global Dict Exprs:\n" +
                "    8: DictDefine(7: VARCHAR_COL, [concat(<place-holder>, 'V')])\n"), plan);
        Assertions.assertTrue(plan.contains(
                "8 <-> DictDefine([7: VARCHAR_COL, INT, true], [concat[(<place-holder>, 'V');"), plan);
        Assertions.assertTrue(plan.contains("  5:Decode\n  |  <dict id 8> : <string id 5>"), plan);

        // Also works when struct low-cardinality optimization is disabled (issue 84329).
        sql = "SELECT /*+ SET_VAR(struct_low_cardinality_optimize = false) */ " +
                "CONCAT(VARCHAR_COL, named_struct('f2', 'V').f2) x, COUNT(*) FROM T GROUP BY x";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("  Global Dict Exprs:\n" +
                "    8: DictDefine(7: VARCHAR_COL, [concat(<place-holder>, 'V')])\n"), plan);
        Assertions.assertTrue(plan.contains("  3:Decode\n  |  <dict id 8> : <string id 5>"), plan);

        // Chained derived dict column over a constant-struct define expression exercises
        // DecodeContext.hasOwnDictCodes -> GlobalDictRewriter(-1).
        sql = "SELECT /*+ SET_VAR(new_planner_agg_stage='2') */ UPPER(x) y, COUNT(*) " +
                "FROM (SELECT CONCAT(VARCHAR_COL, named_struct('f2', 'V').f2) x FROM T GROUP BY x) sub GROUP BY y";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("  Global Dict Exprs:\n" +
                "    9: DictDefine(8: VARCHAR_COL, [concat(<place-holder>, 'V')])\n" +
                "    10: DictDefine(9: CONCAT, [upper(<place-holder>)])\n"), plan);

        // Mixing a tracked struct field and a constant struct field in the same define expression
        // keeps resolving the tracked field to VARCHAR_COL while ignoring the constant field.
        sql = "SELECT /*+ SET_VAR(new_planner_agg_stage='2') */ " +
                "CONCAT(STRUCT(VARCHAR_COL, INTEGER_COL).col1, named_struct('f2', 'V').f2) x, COUNT(*) " +
                "FROM T GROUP BY x";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("  Global Dict Exprs:\n" +
                "    8: DictDefine(7: VARCHAR_COL, [concat(<place-holder>, 'V')])\n"), plan);
    }

    @Test
    public void testNonInlinedConstantStructSubfield() throws Exception {
        // Multi-level subfields (fieldNames.size() > 1) and non-constructor constant structs
        // (e.g. CAST(NULL AS STRUCT<...>)) are not rewritten by CONSTRUCTED_FIELD_INLINER, so they
        // stay as SubfieldOperator through getUseStringRef, DictExprRewrite, and GlobalDictRewriter.
        // Expected plan: VARCHAR_COL remains dict-encoded and the constant subfield is kept intact
        // in both Project DictDefine and Global Dict Exprs.
        String sql = "SELECT /*+ SET_VAR(new_planner_agg_stage='2') */ " +
                "CONCAT(VARCHAR_COL, named_struct('f1', named_struct('f2', 'V')).f1.f2) x, COUNT(*) " +
                "FROM T GROUP BY x";
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("  Global Dict Exprs:\n" +
                "    8: DictDefine(7: VARCHAR_COL, " +
                "[concat(<place-holder>, named_struct('f1', named_struct('f2', 'V')).f1.f2[true])])\n"), plan);
        Assertions.assertTrue(plan.contains(
                "8 <-> DictDefine([7: VARCHAR_COL, INT, true], [concat[(<place-holder>, " +
                "named_struct[('f1', named_struct[('f2', 'V'); args: VARCHAR,VARCHAR; " +
                "result: struct<`f2` varchar>; args nullable: false; result nullable: true]); " +
                "args: VARCHAR,INVALID_TYPE; result: struct<`f1` struct<`f2` varchar>>; " +
                "args nullable: true; result nullable: true].f1.f2[true]);"), plan);
        Assertions.assertTrue(plan.contains("  5:Decode\n  |  <dict id 8> : <string id 5>"), plan);

        sql = "SELECT /*+ SET_VAR(new_planner_agg_stage='2') */ " +
                "CONCAT(VARCHAR_COL, CAST(NULL AS STRUCT<f2 VARCHAR>).f2) x, COUNT(*) FROM T GROUP BY x";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("  Global Dict Exprs:\n" +
                "    8: DictDefine(7: VARCHAR_COL, [concat(<place-holder>, NULL.f2[true])])\n"), plan);
        Assertions.assertTrue(plan.contains(
                "8 <-> DictDefine([7: VARCHAR_COL, INT, true], [concat[(<place-holder>, NULL.f2[true]);"), plan);
        Assertions.assertTrue(plan.contains("  5:Decode\n  |  <dict id 8> : <string id 5>"), plan);

        // Non-inlined constant struct subfields as constant arguments to low-cardinality array
        // functions reach DecodeContext.getUseStringRef from DictExprRewrite.visitCall.
        sql = "SELECT ARRAY_SLICE(ARRAY_VARCHAR_COL, CAST(NULL AS STRUCT<a INT>).a, 2) FROM T";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains(
                "5 <-> DictDecode([6: ARRAY_VARCHAR_COL, ARRAY<INT>, true], [<place-holder>], " +
                "array_slice[([6: ARRAY_VARCHAR_COL, ARRAY<INT>, true], cast(NULL.a[true] as BIGINT), 2);"), plan);

        sql = "SELECT ARRAY_SLICE(ARRAY_VARCHAR_COL, named_struct('a', named_struct('b', 1)).a.b, 2) FROM T";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains(
                "5 <-> DictDecode([6: ARRAY_VARCHAR_COL, ARRAY<INT>, true], [<place-holder>], " +
                "array_slice[([6: ARRAY_VARCHAR_COL, ARRAY<INT>, true], " +
                "cast(named_struct[('a', named_struct[('b', 1); args: VARCHAR,TINYINT; " +
                "result: struct<`b` tinyint(4)>; args nullable: false; result nullable: true]); " +
                "args: VARCHAR,INVALID_TYPE; result: struct<`a` struct<`b` tinyint(4)>>; " +
                "args nullable: true; result nullable: true].a.b[true] as BIGINT), 2);"), plan);
    }

    @Test
    public void testConstantArrayAndCollectionPreservedInGlobalDict() throws Exception {
        // Regression test for issue 84329: GlobalDictRewriter must not strip array/collection
        // operations (such as array_sort, array_min, or [idx]) inside constant subtrees
        // (whether wrapped in a constant struct subfield or appearing directly).
        // Expected plan: Global Dict Exprs matches the Project DictDefine so post-exchange
        // fragments reconstruct the same dictionary.
        String sql = "SELECT /*+ SET_VAR(new_planner_agg_stage='2') */ " +
                "CONCAT(VARCHAR_COL, named_struct('f', array_join(array_sort(['b', 'a']), '')).f) x, COUNT(*) " +
                "FROM T GROUP BY x";
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("  Global Dict Exprs:\n" +
                "    8: DictDefine(7: VARCHAR_COL, [concat(<place-holder>, array_join(array_sort(['b','a']), ''))])\n"),
                plan);
        Assertions.assertTrue(plan.contains(
                "8 <-> DictDefine([7: VARCHAR_COL, INT, true], [concat[(<place-holder>, " +
                "array_join[(array_sort[(['b','a']);"), plan);
        Assertions.assertTrue(plan.contains("  5:Decode\n  |  <dict id 8> : <string id 5>"), plan);

        // Multi-level constant struct subfield containing array_sort (not inlined by CONSTRUCTED_FIELD_INLINER).
        sql = "SELECT /*+ SET_VAR(new_planner_agg_stage='2') */ " +
                "CONCAT(VARCHAR_COL, named_struct('f1', " +
                "named_struct('f2', array_join(array_sort(['b', 'a']), ''))).f1.f2) x, COUNT(*) " +
                "FROM T GROUP BY x";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("  Global Dict Exprs:\n" +
                "    8: DictDefine(7: VARCHAR_COL, [concat(<place-holder>, " +
                "named_struct('f1', named_struct('f2', array_join(array_sort(['b','a']), ''))).f1.f2[true])])\n"),
                plan);
        Assertions.assertTrue(plan.contains(
                "8 <-> DictDefine([7: VARCHAR_COL, INT, true], [concat[(<place-holder>, " +
                "named_struct[('f1', named_struct[('f2', array_join[(array_sort[(['b','a']);"), plan);

        // Direct constant array function and constant collection element without struct wrapper.
        sql = "SELECT /*+ SET_VAR(new_planner_agg_stage='2') */ " +
                "CONCAT(VARCHAR_COL, array_join(array_sort(['b', 'a']), '')) x, COUNT(*) " +
                "FROM T GROUP BY x";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("  Global Dict Exprs:\n" +
                "    8: DictDefine(7: VARCHAR_COL, [concat(<place-holder>, array_join(array_sort(['b','a']), ''))])\n"),
                plan);
        Assertions.assertTrue(plan.contains(
                "8 <-> DictDefine([7: VARCHAR_COL, INT, true], [concat[(<place-holder>, " +
                "array_join[(array_sort[(['b','a']);"), plan);

        sql = "SELECT /*+ SET_VAR(new_planner_agg_stage='2') */ " +
                "CONCAT(VARCHAR_COL, array_min(array_sort(['b', 'a']))) x, COUNT(*) FROM T GROUP BY x";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("  Global Dict Exprs:\n" +
                "    8: DictDefine(7: VARCHAR_COL, [concat(<place-holder>, array_min(array_sort(['b','a'])))])\n"),
                plan);
        Assertions.assertTrue(plan.contains(
                "8 <-> DictDefine([7: VARCHAR_COL, INT, true], [concat[(<place-holder>, " +
                "array_min[(array_sort[(['b','a']);"), plan);

        sql = "SELECT /*+ SET_VAR(new_planner_agg_stage='2') */ " +
                "CONCAT(VARCHAR_COL, array_sort(['b', 'a'])[1]) x, COUNT(*) FROM T GROUP BY x";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("  Global Dict Exprs:\n" +
                "    8: DictDefine(7: VARCHAR_COL, [concat(<place-holder>, array_sort(['b','a'])[1])])\n"), plan);
        Assertions.assertTrue(plan.contains(
                "8 <-> DictDefine([7: VARCHAR_COL, INT, true], [concat[(<place-holder>, " +
                "array_sort[(['b','a']); args: INVALID_TYPE; result: ARRAY<VARCHAR>; " +
                "args nullable: true; result nullable: true][1]);"), plan);

        // Constant struct inside a constant array element access keeps both [1] and .f intact.
        sql = "SELECT /*+ SET_VAR(new_planner_agg_stage='2') */ " +
                "CONCAT(VARCHAR_COL, [named_struct('f', array_join(array_sort(['b', 'a']), ''))][1].f) x, COUNT(*) " +
                "FROM T GROUP BY x";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("  Global Dict Exprs:\n" +
                "    8: DictDefine(7: VARCHAR_COL, [concat(<place-holder>, " +
                "[named_struct('f', array_join(array_sort(['b','a']), ''))][1].f[true])])\n"), plan);
        Assertions.assertTrue(plan.contains(
                "8 <-> DictDefine([7: VARCHAR_COL, INT, true], [concat[(<place-holder>, " +
                "[named_struct[('f', array_join[(array_sort[(['b','a']); args: INVALID_TYPE; " +
                "result: ARRAY<VARCHAR>; args nullable: true; result nullable: true], ''); " +
                "args: INVALID_TYPE,VARCHAR; result: VARCHAR; args nullable: true; result nullable: true]); " +
                "args: VARCHAR,VARCHAR; result: struct<`f` varchar>; args nullable: true; " +
                "result nullable: true]][1].f[true]);"), plan);

        // Mixing a low-cardinality array column expression with a constant array expression folds
        // the dict-encoded array column while preserving the constant array_sort.
        sql = "SELECT /*+ SET_VAR(new_planner_agg_stage='2') */ " +
                "CONCAT(array_sort(ARRAY_VARCHAR_COL)[1], " +
                "named_struct('f', array_join(array_sort(['b', 'a']), '')).f) x, COUNT(*) " +
                "FROM T GROUP BY x";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("  Global Dict Exprs:\n" +
                "    8: DictDefine(7: ARRAY_VARCHAR_COL, " +
                "[concat(<place-holder>, array_join(array_sort(['b','a']), ''))])\n"), plan);
        Assertions.assertTrue(plan.contains(
                "8 <-> DictDefine([7: ARRAY_VARCHAR_COL, ARRAY<INT>, true], [concat[(<place-holder>, " +
                "array_join[(array_sort[(['b','a']);"), plan);
    }
}