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
import com.starrocks.type.TypeFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

public class PruneComplexSubfieldTest extends PlanTestNoneDBBase {
    private static final int MAX_LEN = TypeFactory.getOlapMaxVarcharLength();

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestNoneDBBase.beforeClass();
        String dbName = "prune_column_test";
        starRocksAssert.withDatabase(dbName).useDatabase(dbName);

        starRocksAssert.withTable("CREATE TABLE `pc0` (\n" +
                "  `v1` bigint NULL, \n" +
                "  `map1` MAP<INT, INT> NULL, \n" +
                "  `map2` MAP<INT, MAP<INT, INT>> NULL, " +
                "  `map3` MAP<INT, MAP<INT, MAP<INT, INT>>> NULL, " +
                "  `map4` MAP<INT, MAP<INT, MAP<INT, MAP<INT, INT>>>> NULL, " +
                "  `map5` MAP<INT, STRUCT<s1 INT, m2 MAP<INT, STRUCT<s2 int, s3 int>>>>," +
                "  `a1` ARRAY<INT> NULL" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`v1`)\n" +
                "DISTRIBUTED BY HASH(`v1`) BUCKETS 3\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"in_memory\" = \"false\",\n" +
                "\"storage_format\" = \"DEFAULT\"\n" +
                ");");

        starRocksAssert.withTable("CREATE TABLE `sc0` (\n" +
                "  `v1` bigint NULL, \n" +
                "  `st1` struct<s1 INT, s2 INT> NULL, \n" +
                "  `st2` struct<s1 INT, s2 INT, sm3 MAP<INT, INT>> NULL, \n" +
                "  `st3` struct<s1 INT, s2 INT, sa3 ARRAY<INT>> NULL, \n" +
                "  `st4` struct<s1 INT, s2 INT, ss3 struct<s31 INT, s32 INT>> NULL, \n" +
                "  `st5` struct<s1 INT, s2 INT, ss3 struct<s31 INT, s32 INT>, " +
                " ss4 struct<s41 INT, s52 struct<s421 INT, s423 INT>>> NULL," +
                "  `st6` struct<s1 INT, m2 MAP<int, STRUCT<s3 int, s4 int>>, " +
                "a3 ARRAY<STRUCT<s5 int, s6 int>>> NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`v1`)\n" +
                "DISTRIBUTED BY HASH(`v1`) BUCKETS 3\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"in_memory\" = \"false\",\n" +
                "\"storage_format\" = \"DEFAULT\"\n" +
                ");");

        starRocksAssert.withTable("CREATE TABLE `t0` (\n" +
                "  `v1` bigint NULL, \n" +
                "  `v2` bigint NULL \n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`v1`)\n" +
                "DISTRIBUTED BY HASH(`v1`) BUCKETS 3\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"in_memory\" = \"false\",\n" +
                "\"storage_format\" = \"DEFAULT\"\n" +
                ");");

        starRocksAssert.withTable("CREATE TABLE `tt` (\n" +
                "  `v1` bigint NULL, \n" +
                "  `ass` ARRAY<STRUCT<a int, b int, c int>> NULL " +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`v1`)\n" +
                "DISTRIBUTED BY HASH(`v1`) BUCKETS 3\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"in_memory\" = \"false\",\n" +
                "\"storage_format\" = \"DEFAULT\"\n" +
                ");");

        starRocksAssert.withTable("CREATE TABLE `js0` (\n" +
                "  `v1` bigint NULL, \n" +
                "  `j1` JSON NULL, \n" +
                "  `st1` struct<j1 Json, j2 Json> NULL, \n" +
                "  `ar1` Array<Json> NULL, \n" +
                "  `mp1` map<Int, Json> NULL \n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`v1`)\n" +
                "DISTRIBUTED BY HASH(`v1`) BUCKETS 3\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"in_memory\" = \"false\",\n" +
                "\"storage_format\" = \"DEFAULT\"\n" +
                ");");
        starRocksAssert.withTable("CREATE TABLE IF NOT EXISTS t1(\n" +
                "    tenant_id BIGINT NOT NULL,\n" +
                "    id BIGINT NOT NULL,\n" +
                "    c1 STRING NULL,\n" +
                "    c2 BIGINT NULL\n" +
                ")\n" +
                "DUPLICATE KEY (tenant_id, id)\n" +
                "DISTRIBUTED BY HASH (tenant_id)\n" +
                "PROPERTIES (\n" +
                "    \"replication_num\" = \"1\"\n" +
                ");");
        starRocksAssert.withTable("CREATE TABLE complex_nested (\n" +
                "    id int,\n" +
                "    nested struct<n_id int,\n" +
                "        xxx array<\n" +
                "            struct<\n" +
                "                sf1 varchar(100),\n" +
                "                sf2 int,\n" +
                "                sf3 varchar(100)\n" +
                "            >\n" +
                "        >\n" +
                "    >\n" +
                ") ENGINE=OLAP\n" +
                "partition by id\n" +
                "distributed by hash(id)\n" +
                "buckets 10\n" +
                "PROPERTIES (\n" +
                        "    \"replication_num\" = \"1\"\n" +
                        ");"
        );
        starRocksAssert.withTable("CREATE TABLE `arr2d_nested` (\n" +
                "  `id` int NULL, \n" +
                "  `col2d` array<array<struct<a int, b int>>> NULL \n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`id`)\n" +
                "DISTRIBUTED BY HASH(`id`) BUCKETS 3\n" +
                "PROPERTIES (\n" +
                "    \"replication_num\" = \"1\"\n" +
                ");"
        );
        starRocksAssert.withTable("CREATE TABLE `agg_state_arr` (\n" +
                "  `k` int NULL, \n" +
                "  `v` array_agg_distinct(varchar(100)) \n" +
                ") ENGINE=OLAP\n" +
                "AGGREGATE KEY(`k`)\n" +
                "DISTRIBUTED BY HASH(`k`) BUCKETS 3\n" +
                "PROPERTIES (\n" +
                "    \"replication_num\" = \"1\"\n" +
                ");"
        );
        FeConstants.runningUnitTest = false;
    }

    @BeforeEach
    public void setUp() {
        super.setUp();
        connectContext.getSessionVariable().setCboPruneSubfield(true);
        connectContext.getSessionVariable().setCboPruneJsonSubfield(true);
        connectContext.getSessionVariable().setEnablePruneComplexTypes(false);
        connectContext.getSessionVariable().setOptimizerExecuteTimeout(-1);
        connectContext.getSessionVariable().setCboCteReuse(true);
        connectContext.getSessionVariable().setCboCTERuseRatio(0);
        connectContext.getSessionVariable().setCboPruneJsonSubfieldDepth(2);
        connectContext.getSessionVariable().setCboPushDownAggregateMode(-1);
        connectContext.getSessionVariable().setEnableJSONV2Rewrite(false);
    }

    @AfterEach
    public void tearDown() {
        connectContext.getSessionVariable().setCboCteReuse(false);
        connectContext.getSessionVariable().setCboPruneSubfield(false);
        connectContext.getSessionVariable().setCboPruneJsonSubfield(false);
        connectContext.getSessionVariable().setEnablePruneComplexTypes(true);
        connectContext.getSessionVariable().setOptimizerExecuteTimeout(300000);
        connectContext.getSessionVariable().setCboCTERuseRatio(1.5);
        connectContext.getSessionVariable().setCboPruneJsonSubfieldDepth(1);
    }

    @Test
    public void testPredicateExprReuseKeepsAccessPathCoveringScanProjection() throws Exception {
        // `st6.a3[1].s5` appears in both the predicate and the output list. PullUpScanPredicateRule used to
        // project the intermediate `st6.a3` - the whole ARRAY<STRUCT<s5, s6>> - out of the scan even though
        // nothing referenced that slot, while the access path only delivered /st6/a3/INDEX/s5. The scan then
        // emitted an array whose `s6` field held no rows, which read out of bounds downstream.
        String sql = "select st6.a3[1].s5 from sc0 where v1 = st6.a3[1].s5 order by v1 limit 2";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/st6/a3/INDEX/s5]");
        // no slot holds the bare `st6.a3`, which would need /st6/a3 as a whole
        assertNotContains(plan, "].a3[true]\n");
    }

    @Test
    public void testJoinPruneColumn() throws Exception {
        String sql = "select sc0.st1.s1, st1.s2 from t0 join sc0 on sc0.v1 = t0.v1";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/st1/s1, /st1/s2]");
        assertContains(plan, "  1:Project\n"
                + "  |  output columns:\n"
                + "  |  3 <-> [3: v1, BIGINT, true]\n"
                + "  |  12 <-> [4: st1, struct<`s1` int(11), `s2` int(11)>, true].s1[false]\n"
                + "  |  13 <-> [4: st1, struct<`s1` int(11), `s2` int(11)>, true].s2[false]\n"
                + "  |  cardinality: 1\n"
                + "  |  \n"
                + "  0:OlapScanNode");
    }

    @Test
    public void testUnionAllPruneColumn() throws Exception {
        String sql = "select st1.s1 from (" +
                " select v1, st1, st2, st3 from sc0 x1 " +
                " union all " +
                " select v1, st1, st2, st3 from sc0 x2) x3";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "[/st1/s1]");
        assertContains(plan, "  5:Project\n"
                + "  |  output columns:\n"
                + "  |  22 <-> [9: st1, struct<`s1` int(11), `s2` int(11)>, true].s1[false]\n"
                + "  |  cardinality: 1\n"
                + "  |  \n"
                + "  4:OlapScanNode");
        assertContains(plan, "  2:Project\n"
                + "  |  output columns:\n"
                + "  |  21 <-> [2: st1, struct<`s1` int(11), `s2` int(11)>, true].s1[false]\n"
                + "  |  cardinality: 1\n"
                + "  |  \n"
                + "  1:OlapScanNode");
    }

    @Test
    public void testCTEPruneColumn() throws Exception {
        String sql =
                "with t1 as (select * from sc0) select x1.st1.s1, x2.st2.s2 from t1 x1 join t1 x2 on x1.v1 = x2.v1";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "  1:Project\n"
                + "  |  output columns:\n"
                + "  |  1 <-> [1: v1, BIGINT, true]\n"
                + "  |  26 <-> [2: st1, struct<`s1` int(11), `s2` int(11)>, true].s1[false]\n"
                + "  |  27 <-> [3: st2, struct<`s1` int(11), `s2` int(11), `sm3` map<int(11),int(11)>>, true].s2[false]\n"
                + "  |  cardinality: 1\n"
                + "  |  \n"
                + "  0:OlapScanNode");
        assertContains(plan, "ColumnAccessPath: [/st1/s1, /st2/s2]");
    }

    @Test
    public void testPruneMapColumn() throws Exception {
        String sql = "select map_keys(map1) from pc0";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "/map1/KEY");

        sql = "select map_values(map2) from pc0";
        plan = getVerboseExplain(sql);
        assertNotContains(plan, "ColumnAccessPath");

        sql = "select map_keys(map3[1][2]) from pc0";
        plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/map3/INDEX/INDEX/KEY]");

        sql = "select map_keys(map4[1][2]) from pc0";
        plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/map4/INDEX/INDEX/KEY]");

        sql = "select map1, " +
                "     map2, " +
                "     map_values(map1), " +
                "     map_keys(map1)," +
                "     map_values(map2), " +
                "     map_keys(map2)" +
                " from pc0";
        plan = getVerboseExplain(sql);
        assertNotContains(plan, "ColumnAccessPath");
    }

    @Test
    public void testPruneMapStructNest() throws Exception {
        String sql = "select map5[1].m2 from pc0";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/map5/INDEX/m2]");
    }

    @Test
    public void testIsNull() throws Exception {
        String sql = "select 1 from pc0 where map1 is null";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "[/map1/OFFSET]");
    }

    @Test
    public void testIsNullStruct() throws Exception {
        String sql = "select 1 from sc0 where st1.s2 is null";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "[/st1/s2]");
    }

    @Test
    public void testPruneStructColumn() throws Exception {
        String sql = "select st1 from sc0";
        String plan = getVerboseExplain(sql);
        assertNotContains(plan, "ColumnAccessPath");

        sql = "select st1.s1, st1.s2 from sc0";
        plan = getVerboseExplain(sql);
        assertContains(plan, "[/st1/s1, /st1/s2]");

        sql = "select st2.s1, st2.sm3 from sc0";
        plan = getVerboseExplain(sql);
        assertContains(plan, "[/st2/s1, /st2/sm3]");

        sql = "select st2.s1, map_keys(st2.sm3), st3.sa3 from sc0";
        plan = getVerboseExplain(sql);
        assertContains(plan, "[/st2/s1, /st2/sm3/KEY, /st3/sa3]");

        sql = "select st4.ss3, st4.s1 from sc0";
        plan = getVerboseExplain(sql);
        assertContains(plan, "[/st4/s1, /st4/ss3]");

        sql = "select st4.ss3, st4.ss3.s31 from sc0";
        plan = getVerboseExplain(sql);
        assertContains(plan, "[/st4/ss3]");

        sql = "select st4.ss3, st4.ss3.s31, st4 from sc0";
        plan = getVerboseExplain(sql);
        assertNotContains(plan, "ColumnAccessPath");

        sql = "select st5.ss4.s52.s421, st5.ss3.s32 from sc0";
        plan = getVerboseExplain(sql);
        assertContains(plan, "[/st5/ss3/s32, /st5/ss4/s52/s421]");
    }

    @Test
    public void testPruneGroupStructColumn() throws Exception {
        String sql = "select st1.s1, st1.s2 from sc0 group by st1";
        String plan = getVerboseExplain(sql);
        assertNotContains(plan, "ColumnAccessPath");

        sql = "select st1.s1, st1.s2 from sc0 group by st1.s1, st1.s2";
        plan = getVerboseExplain(sql);
        assertContains(plan, "[/st1/s1, /st1/s2]");
    }

    @Test
    public void testPruneMapValues() throws Exception {
        String sql = "select map_keys(map1), map_values(map1) from pc0";
        String plan = getVerboseExplain(sql);
        assertNotContains(plan, "ColumnAccessPath");

        sql = "select map_keys(map1), map_size(map1) from pc0";
        plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/map1/KEY]");
    }

    @Test
    public void testPruneComplexFunction() throws Exception {
        String sql = "select st6.m2[1].s3, st6.a3[2].s6 from sc0";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/st6/a3/INDEX/s6, /st6/m2/INDEX/s3]");

        sql = "select st6.a3[1].s5, st6.a3[2].s6 from sc0";
        plan = getVerboseExplain(sql);
        assertContains(plan, "/st6/a3/INDEX/s5");
        assertContains(plan, "/st6/a3/INDEX/s6");

        sql = "select st6.a3[1].s5, array_length(st6.a3) from sc0";
        plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/st6/a3/ALL]");

        sql = "select st6.m2[1].s3, map_keys(st6.m2) from sc0";
        plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/st6/m2/ALL]");

        sql = "select st6.m2[1].s3, map_size(st6.m2) from sc0";
        plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/st6/m2/ALL]");

        sql = "select st6.m2[1].s3, st6.m2[3].s4 from sc0";
        plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/st6/m2/INDEX/s3, /st6/m2/INDEX/s4]");

        sql = "select array_length(a1) from pc0";
        plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/a1/OFFSET]");

        sql = "select array_length(a1), a1[1] from pc0";
        plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/a1/ALL]");

        // An AGG_STATE_UNION column stores a serialized aggregate state, and the storage layer rebuilds
        // the array by running the aggregate function over it. Asking the BE for /v/OFFSET alone leaves
        // the merge an array that kept its offsets and lost its elements: array_length() answers 0 or 1,
        // and a wider merge indexes past the element column and kills the BE. No path for those columns.
        sql = "select array_length(v) from agg_state_arr";
        plan = getVerboseExplain(sql);
        assertNotContains(plan, "ColumnAccessPath");

        sql = "select a1[map1[1]] from pc0";
        plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/a1/ALL, /map1/INDEX]");

        sql = "select a1[map_size(map1)] from pc0";
        plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/a1/ALL, /map1/OFFSET]");

        sql = "select st6.m2[st1.s1].s3 from sc0";
        plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/st1/s1, /st6/m2/ALL/s3]");

        sql = "select a1[a1[1]] from pc0";
        plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/a1/ALL]");

        sql = "select a1[a1[a1[a1[a1[2]]]]] from pc0";
        plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/a1/ALL]");
    }

    @Test
    public void testPredicate() throws Exception {
        String sql = "select st6.m2[1].s3, st6.a3[2].s6 from sc0 where st6.m2[1].s3 = 1";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/st6/a3/INDEX/s6, /st6/m2/INDEX/s3]");
        assertContains(plan, "PredicateAccessPath: [/st6/m2/INDEX/s3]");

        sql = "select st6.m2[1].s3, st6.a3[2].s6 from sc0 where map_size(st6.m2) = 1";
        plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/st6/a3/INDEX/s6, /st6/m2/ALL]");
        assertContains(plan, "PredicateAccessPath: [/st6/m2/OFFSET]");

        sql = "select st6.m2[1].s3, st6.a3[2].s6 from sc0 where st6.m2 = map{1:row(1,1)}";
        plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/st6/a3/INDEX/s6, /st6/m2]");
        assertContains(plan, "PredicateAccessPath: [/st6/m2]");

        sql = "select map_keys(st6.m2), st6.a3[2].s6 from sc0 where map_size(st6.m2) = 1";
        plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/st6/a3/INDEX/s6, /st6/m2/KEY]");
        assertContains(plan, "PredicateAccessPath: [/st6/m2/OFFSET]");

        sql = "select array_length(a1), a1[1] from pc0 where a1[2] = 3";
        plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/a1/ALL]");
    }

    @Test
    public void testStructUpperCase() throws Exception {
        String sql = "select map5[1].S1, map5[2].M2[4].S3 from pc0;";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "map5[1].s1[true]");
        assertContains(plan, "map5[2].m2[true][4].s3[true]");

        sql = "select st1.S2, st2.SM3[1], ST3.SA3, ST5.SS3.S32 from sc0;";
        plan = getFragmentPlan(sql);
        assertContains(plan, "st1.s2[false]");
        assertContains(plan, "st2.sm3[true][1]");
        assertContains(plan, "st5.ss3.s32[false]");
        assertContains(plan, "st3.sa3[false]");
    }

    @Test
    public void testCTEInlinePruneColumn() throws Exception {
        String sql =
                "with t1 as (select * from sc0) select x1.st1.s1, x2.st2.s2 from t1 x1 join t1 x2 on x1.v1 = x2.v1";
        String plan;
        try {
            connectContext.getSessionVariable().setCboCTERuseRatio(10000000);
            plan = getVerboseExplain(sql);
        } finally {
            connectContext.getSessionVariable().setCboCTERuseRatio(1.15);
        }
        assertContains(plan, "  4:Project\n"
                + "  |  output columns:\n"
                + "  |  15 <-> [15: v1, BIGINT, true]\n"
                + "  |  25 <-> [17: st2, struct<`s1` int(11), `s2` int(11), `sm3` map<int(11),int(11)>>, true].s2[false]\n"
                + "  |  cardinality: 1\n"
                + "  |  \n"
                + "  3:OlapScanNode");
        assertContains(plan, "1:Project\n"
                + "  |  output columns:\n"
                + "  |  8 <-> [8: v1, BIGINT, true]\n"
                + "  |  24 <-> [9: st1, struct<`s1` int(11), `s2` int(11)>, true].s1[false]\n"
                + "  |  cardinality: 1\n"
                + "  |  \n"
                + "  0:OlapScanNode");
        assertContains(plan, "ColumnAccessPath: [/st1/s1]");
        assertContains(plan, "ColumnAccessPath: [/st2/s2]");
    }

    @Test
    public void testUnionJoinPruneColumn() throws Exception {
        String sql = "select x1.st3.sa3, x2.st2.sm3[1], x1.st4.ss3 from (" +
                "select * from sc0 " +
                "union all " +
                "select * from sc0) x1 join sc0 x2 on x1.v1 = x2.v1";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "  9:Project\n"
                + "  |  output columns:\n"
                + "  |  22 <-> [22: v1, BIGINT, true]\n"
                + "  |  33 <-> [24: st2, struct<`s1` int(11), `s2` int(11), `sm3` map<int(11),int(11)>>, true].sm3[true][1]\n"
                + "  |  cardinality: 1\n"
                + "  |  \n"
                + "  8:OlapScanNode");
        assertContains(plan, "ColumnAccessPath: [/st2/sm3/INDEX]");
        assertContains(plan, "  0:UNION\n" +
                "  |  output exprs:\n" +
                "  |      [15, BIGINT, true] | [34, struct<`s31` int(11), `s32` int(11)>, true] | " +
                "[32, ARRAY<INT>, true]\n" +
                "  |  child exprs:\n" +
                "  |      [1: v1, BIGINT, true] | [35: expr, struct<`s31` int(11), `s32` int(11)>, true] | " +
                "[36: expr, ARRAY<INT>, true]\n" +
                "  |      [8: v1, BIGINT, true] | [37: expr, struct<`s31` int(11), `s32` int(11)>, true] | " +
                "[38: expr, ARRAY<INT>, true]");
        assertContains(plan, "  5:Project\n"
                + "  |  output columns:\n"
                + "  |  8 <-> [8: v1, BIGINT, true]\n"
                + "  |  37 <-> [12: st4, struct<`s1` int(11), `s2` int(11), `ss3` struct<`s31` int(11), "
                + "`s32` int(11)>>, true].ss3[false]\n"
                + "  |  38 <-> [11: st3, struct<`s1` int(11), `s2` int(11), `sa3` array<int(11)>>, true].sa3[false]\n"
                + "  |  cardinality: 1\n"
                + "  |  \n"
                + "  4:OlapScanNode");
        assertContains(plan, "ColumnAccessPath: [/st3/sa3, /st4/ss3]");
        assertContains(plan, "  2:Project\n"
                + "  |  output columns:\n"
                + "  |  1 <-> [1: v1, BIGINT, true]\n"
                + "  |  35 <-> [5: st4, struct<`s1` int(11), `s2` int(11), "
                + "`ss3` struct<`s31` int(11), `s32` int(11)>>, true].ss3[false]\n"
                + "  |  36 <-> [4: st3, struct<`s1` int(11), `s2` int(11), `sa3` array<int(11)>>, true].sa3[false]\n"
                + "  |  cardinality: 1");
        assertContains(plan, "ColumnAccessPath: [/st3/sa3, /st4/ss3]");
    }

    @Test
    public void testUnionJoinPruneColumn2() throws Exception {
        String sql = "select x1.st3.sa3, x2.st2.sm3[1], x1.st4.ss3 from (" +
                "select v1, st1, st3, st4 from sc0 " +
                "union all " +
                "select v1, st1, st3, st4 from sc0 group by v1, st1, st3, st4) x1 join sc0 x2 on x1.v1 = x2.v1";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "30 <-> [21: st2, struct<`s1` int(11), `s2` int(11), "
                + "`sm3` map<int(11),int(11)>>, true].sm3[true][1]");
        assertContains(plan, "ColumnAccessPath: [/st2/sm3/INDEX]");
        assertContains(plan, "  0:UNION\n" +
                "  |  output exprs:\n" +
                "  |      [15, BIGINT, true] | [29, ARRAY<INT>, true] | " +
                "[31, struct<`s31` int(11), `s32` int(11)>, true]\n" +
                "  |  child exprs:\n" +
                "  |      [1: v1, BIGINT, true] | [32: expr, ARRAY<INT>, true] | " +
                "[33: expr, struct<`s31` int(11), `s32` int(11)>, true]\n" +
                "  |      [8: v1, BIGINT, true] | [34: expr, ARRAY<INT>, true] | " +
                "[35: expr, struct<`s31` int(11), `s32` int(11)>, true]");
        assertContains(plan, "  6:Project\n"
                + "  |  output columns:\n"
                + "  |  8 <-> [8: v1, BIGINT, true]\n"
                + "  |  34 <-> [11: st3, struct<`s1` int(11), `s2` int(11), `sa3` array<int(11)>>, true].sa3[false]\n"
                + "  |  35 <-> [12: st4, struct<`s1` int(11), `s2` int(11), "
                + "`ss3` struct<`s31` int(11), `s32` int(11)>>, true].ss3[false]\n"
                + "  |  cardinality: 1\n"
                + "  |  \n"
                + "  5:AGGREGATE");
        assertContains(plan, "  2:Project\n"
                + "  |  output columns:\n"
                + "  |  1 <-> [1: v1, BIGINT, true]\n"
                + "  |  32 <-> [4: st3, struct<`s1` int(11), `s2` int(11), `sa3` array<int(11)>>, true].sa3[false]\n"
                + "  |  33 <-> [5: st4, struct<`s1` int(11), `s2` int(11), "
                + "`ss3` struct<`s31` int(11), `s32` int(11)>>, true].ss3[false]\n"
                + "  |  cardinality: 1\n"
                + "  |  \n"
                + "  1:OlapScanNode");
        assertContains(plan, "ColumnAccessPath: [/st3/sa3, /st4/ss3]");
    }

    @Test
    public void testJoinPruneColumn2() throws Exception {
        String sql = "select x.st1.s1, st1.s2 from t0 join " +
                "(select v1, st1, st2, st3, st4 from sc0 group by v1, st1, st2, st3, st4) " +
                "x on x.v1 = t0.v1";
        String plan = getVerboseExplain(sql);
        assertNotContains(plan, "ColumnAccessPath");
        assertContains(plan, "  2:Project\n"
                + "  |  output columns:\n"
                + "  |  3 <-> [3: v1, BIGINT, true]\n"
                + "  |  12 <-> [4: st1, struct<`s1` int(11), `s2` int(11)>, true].s1[false]\n"
                + "  |  13 <-> [4: st1, struct<`s1` int(11), `s2` int(11)>, true].s2[false]\n");
    }

    @Test
    public void testJoinPruneColumn3() throws Exception {
        String sql = "select st1.s1, st1.s2 from t0 join " +
                "(select v1, st1 from sc0 group by v1, st1.s1, st1) " +
                "x on x.v1 = t0.v1";
        String plan = getVerboseExplain(sql);
        assertNotContains(plan, "ColumnAccessPath");
        assertContains(plan, "  1:Project\n"
                + "  |  output columns:\n"
                + "  |  3 <-> [3: v1, BIGINT, true]\n"
                + "  |  4 <-> [4: st1, struct<`s1` int(11), `s2` int(11)>, true]\n"
                + "  |  10 <-> [4: st1, struct<`s1` int(11), `s2` int(11)>, true].s1[true]");
        assertContains(plan, "  3:Project\n"
                + "  |  output columns:\n"
                + "  |  3 <-> [3: v1, BIGINT, true]\n"
                + "  |  13 <-> [4: st1, struct<`s1` int(11), `s2` int(11)>, true].s1[false]\n"
                + "  |  14 <-> [4: st1, struct<`s1` int(11), `s2` int(11)>, true].s2[false]");
    }

    @Test
    public void testPredicateScan() throws Exception {
        String sql = "select st3.sa3 from sc0 where st4.ss3.s31 = 1";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/st3/sa3, /st4/ss3/s31]");
        assertContains(plan, "PredicateAccessPath: [/st4/ss3/s31]");
    }

    @Test
    public void testCTEInlinePruneColumn2() throws Exception {
        String sql = "with t1 as (select * from sc0) " +
                "select x1.st1.s1, x2.st2.s2 from t1 x1 join " +
                "(select v1, st1, st2 from t1 group by v1, st1, st2) x2 on x1.v1 = x2.v1";
        String plan;
        try {
            connectContext.getSessionVariable().setCboCTERuseRatio(10000000);
            plan = getVerboseExplain(sql);
        } finally {
            connectContext.getSessionVariable().setCboCTERuseRatio(1.15);
        }
        assertContains(plan, "  7:Project\n"
                + "  |  output columns:\n"
                + "  |  15 <-> [15: v1, BIGINT, true]\n"
                + "  |  25 <-> [17: st2, struct<`s1` int(11), `s2` int(11), `sm3` map<int(11),int(11)>>, true].s2[false]\n"
                + "  |  cardinality: 1\n"
                + "  |  \n"
                + "  6:AGGREGATE");
        assertContains(plan, "  1:Project\n"
                + "  |  output columns:\n"
                + "  |  8 <-> [8: v1, BIGINT, true]\n"
                + "  |  24 <-> [9: st1, struct<`s1` int(11), `s2` int(11)>, true].s1[false]\n"
                + "  |  cardinality: 1\n"
                + "  |  \n"
                + "  0:OlapScanNode");
        assertContains(plan, "ColumnAccessPath: [/st1/s1]");
        assertNotContains(plan, "ColumnAccessPath: [/st2/s2]");
    }

    @Test
    public void testCTEInlinePruneColumn3() throws Exception {
        String sql = "with t1 as (select * from sc0) " +
                "select x1.st1.s1, x2.st2.s2 from t1 x1 join " +
                "(select v1, st1, st2 from t1 group by v1, st1,st2) x2 on x1.v1 = x2.v1";
        String plan;
        plan = getVerboseExplain(sql);
        assertContains(plan, "  12:Project\n"
                + "  |  output columns:\n"
                + "  |  15 <-> [15: v1, BIGINT, true]\n"
                + "  |  25 <-> [17: st2, struct<`s1` int(11), `s2` int(11), `sm3` map<int(11),int(11)>>, true].s2[false]\n"
                + "  |  cardinality: 1\n"
                + "  |  \n"
                + "  11:AGGREGATE");
        assertContains(plan, "  Output Exprs:1: v1 | 2: st1 | 3: st2 | 26: expr\n" +
                "  Input Partition: RANDOM\n" +
                "  MultiCastDataSinks:");
        assertContains(plan, "  1:Project\n"
                + "  |  output columns:\n"
                + "  |  1 <-> [1: v1, BIGINT, true]\n"
                + "  |  2 <-> [2: st1, struct<`s1` int(11), `s2` int(11)>, true]\n"
                + "  |  3 <-> [3: st2, struct<`s1` int(11), `s2` int(11), `sm3` map<int(11),int(11)>>, true]\n"
                + "  |  26 <-> [2: st1, struct<`s1` int(11), `s2` int(11)>, true].s1[true]\n"
                + "  |  cardinality: 1\n"
                + "  |  \n"
                + "  0:OlapScanNode");
        assertNotContains(plan, "ColumnAccessPath:");
    }

    @Test
    public void testNullPredicateOnOuterJoin() throws Exception {
        String sql = "select st1.s1, st3 is null from t0" +
                " left join " +
                "sc0 x on x.v1 = t0.v1";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "  6:Project\n"
                + "  |  output columns:\n"
                + "  |  10 <-> [12: expr, INT, true]\n"
                + "  |  11 <-> [6: st3, struct<`s1` int(11), `s2` int(11), `sa3` array<int(11)>>, true] IS NULL\n"
                + "  |  hasNullableGenerateChild: true\n"
                + "  |  cardinality: 1\n"
                + "  |  \n"
                + "  5:HASH JOIN");
        assertContains(plan, "  1:Project\n"
                + "  |  output columns:\n"
                + "  |  3 <-> [3: v1, BIGINT, true]\n"
                + "  |  6 <-> [6: st3, struct<`s1` int(11), `s2` int(11), `sa3` array<int(11)>>, true]\n"
                + "  |  12 <-> [4: st1, struct<`s1` int(11), `s2` int(11)>, true].s1[false]\n"
                + "  |  cardinality: 1\n"
                + "  |  \n"
                + "  0:OlapScanNode");
        assertContains(plan, "ColumnAccessPath: [/st1/s1]");
    }

    // Whether the plan computes the expression only in an input of the outer join. The plan prints the nodes top down, and
    // "|----" starts the first input.
    private static boolean isOnlyBelowOuterJoin(String plan, String expr) {
        Assertions.assertTrue(plan.contains(expr), plan);
        return plan.indexOf(expr) > startOfJoinInputs(plan);
    }

    private static int startOfJoinInputs(String plan) {
        int join = plan.indexOf("OUTER JOIN");
        Assertions.assertTrue(join >= 0, plan);
        return plan.indexOf("|----", join);
    }

    @Test
    public void testExpressionNotNullOnNullRowStaysAboveOuterJoin() throws Exception {
        // an unmatched row has a NULL v2, and array_position([10, 20], NULL) is 0
        for (String expr : List.of("array_position([10,20], ", "array_contains([10,20], ")) {
            String arg = expr + "x.v2)";
            for (String sql : List.of(
                    "select a.v1, " + arg + " from pc0 a left join t0 x on a.v1 = x.v1",
                    "select a.v1, " + arg + " from t0 x right join pc0 a on a.v1 = x.v1",
                    "select a.v1, " + arg + " from pc0 a full join t0 x on a.v1 = x.v1",
                    "select a.v1 from pc0 a left join t0 x on a.v1 = x.v1 where " + arg + " = 0")) {
                String plan = getFragmentPlan(sql);
                Assertions.assertFalse(isOnlyBelowOuterJoin(plan, expr), sql + "\n" + plan);
            }
        }

        // array_repeat(NULL, 2) is [NULL, NULL]
        for (String join : List.of("pc0 a left join t0 x", "t0 x right join pc0 a", "pc0 a full join t0 x")) {
            String plan = getFragmentPlan("select a.v1, array_length(array_repeat(x.v2, 2)) from " + join +
                    " on a.v1 = x.v1");
            Assertions.assertFalse(isOnlyBelowOuterJoin(plan, "array_repeat("), plan);
        }

        // NULL on such a row, or evaluated before it is made up
        Assertions.assertTrue(isOnlyBelowOuterJoin(getFragmentPlan(
                "select a.v1, array_contains(x.a1, 5) from t0 a left join pc0 x on a.v1 = x.v1"), "array_contains("));
        Assertions.assertTrue(isOnlyBelowOuterJoin(getFragmentPlan("select a.v1, array_join(cast(x.a1 as array<string>), ',', " +
                "coalesce(cast(x.v1 as string), '-')) from t0 a left join pc0 x on a.v1 = x.v1"), "array_join("));
        Assertions.assertTrue(isOnlyBelowOuterJoin(getFragmentPlan(
                "select a.v1, x.map1[1] from t0 a left join pc0 x on a.v1 = x.v1"), "[1]"));
        Assertions.assertTrue(isOnlyBelowOuterJoin(getFragmentPlan(
                "select a.v1, array_position([10,20], a.v2) from t0 a left join pc0 x on a.v1 = x.v1"), "array_position("));
        // used above the join and in its on-predicate
        String plan = getFragmentPlan("select a.v1, array_position([10,20], x.v2) from pc0 a left join t0 x " +
                "on a.v1 = array_position([10,20], x.v2)");
        Assertions.assertFalse(isOnlyBelowOuterJoin(plan, "array_position([10,20], "), plan);
        Assertions.assertTrue(plan.lastIndexOf("array_position([10,20], ") > startOfJoinInputs(plan), plan);
    }

    @Test
    public void testNoEqualsJoin() throws Exception {
        String sql = "select st2.s2, st4.ss3.s31 from t0" +
                " left join " +
                "sc0 x on x.st3.s1 + 1 >= t0.v1 + 2";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "  5:NESTLOOP JOIN\n" +
                "  |  join op: RIGHT OUTER JOIN\n" +
                "  |  other join predicates: cast([14: expr, INT, true] as BIGINT) + 1 >= [1: v1, BIGINT, true] + 2");
        assertContains(plan, "ColumnAccessPath: [/st2/s2, /st3/s1, /st4/ss3/s31]");
    }

    @Test
    public void testNoEqualsJoinHaving() throws Exception {
        String sql = "select st2.s2, st4.ss3.s31 from t0" +
                " left join " +
                "sc0 x on x.st3.s1 + 1 >= t0.v1 + 2 where x.st1.s2 = 2";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "  5:NESTLOOP JOIN\n" +
                "  |  join op: RIGHT OUTER JOIN\n" +
                "  |  other join predicates: cast([15: expr, INT, true] as BIGINT) + 1 >= [1: v1, BIGINT, true] + 2\n" +
                "  |  other predicates: [14: expr, INT, true] = 2");
        assertContains(plan, "ColumnAccessPath: [/st1/s2, /st2/s2, /st3/s1, /st4/ss3/s31]");
    }

    @Test
    public void testExprRefMultipleTableCols() throws Exception {
        String sql = "select t.c1, t.c2.s1 from (select array_map(x -> (x + t.v1), t.a1) c1, t.st1 c2 from " +
                "(select pc0.a1, sc0.* from pc0 join sc0) t) t join pc0";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  2:Project\n" +
                        "  |  <slot 8> : 8: v1\n" +
                        "  |  <slot 27> : 9: st1.s1[false]",
                "5:Project\n" +
                        "  |  <slot 16> : array_map(<slot 15> -> CAST(<slot 15> AS BIGINT) + 8: v1, 7: a1)\n" +
                        "  |  <slot 27> : 27: expr");
    }

    @Test
    public void testLiteralArrayPredicates() throws Exception {
        {
            String sql = "select pc0.a1 from pc0 where (([]) is not NULL)";
            String plan = getVerboseExplain(sql);
            assertContains(plan, "  0:OlapScanNode\n"
                    + "     table: pc0, rollup: pc0\n"
                    + "     preAggregation: on\n"
                    + "     partitionsRatio=0/1, tabletsRatio=0/0\n"
                    + "     tabletList=\n"
                    + "     actualRows=0, avgRowSize=1.0\n"
                    + "     Pruned type: 7 <-> [ARRAY<INT>]\n"
                    + "     cardinality: 1");

        }
        {
            String sql = "select st3.sa3, array_length(st3.sa3) from sc0 where (([1,2,3]) is NOT NULL)";
            String plan = getVerboseExplain(sql);
            assertContains(plan, "  0:OlapScanNode\n"
                    + "     table: sc0, rollup: sc0\n"
                    + "     preAggregation: on\n"
                    + "     partitionsRatio=0/1, tabletsRatio=0/0\n"
                    + "     tabletList=\n"
                    + "     actualRows=0, avgRowSize=3.0\n"
                    + "     Pruned type: 4 <-> [struct<`s1` int(11), `s2` int(11), `sa3` array<int(11)>>]\n"
                    + "     ColumnAccessPath: [/st3/sa3]\n"
                    + "     cardinality: 1");
        }
    }

    @Test
    public void testCommonPathMerge() throws Exception {
        {
            String sql = "select pc0.a1[0],pc0.a1[1] from pc0 where (([]) is not NULL)";
            String plan = getVerboseExplain(sql);
            assertContains(plan, "  0:OlapScanNode\n" +
                    "     table: pc0, rollup: pc0\n" +
                    "     preAggregation: on\n" +
                    "     partitionsRatio=0/1, tabletsRatio=0/0\n" +
                    "     tabletList=\n" +
                    "     actualRows=0, avgRowSize=3.0\n" +
                    "     Pruned type: 7 <-> [ARRAY<INT>]\n" +
                    "     ColumnAccessPath: [/a1/INDEX]\n" +
                    "     cardinality: 1");
        }
        {
            String sql = "select st3.sa3[0], array_length(st3.sa3) from sc0 where (([1,2,3]) is NOT NULL)";
            String plan = getVerboseExplain(sql);
            assertContains(plan, "     Pruned type: 4 <-> [struct<`s1` int(11), `s2` int(11), `sa3` array<int(11)>>]\n" +
                    "     ColumnAccessPath: [/st3/sa3/ALL]\n" +
                    "     cardinality: 1\n");
        }
    }

    @Test
    public void testSubfieldWithoutCols() throws Exception {
        String sql = "select [1, 2, 3] is null from pc0 t1 right join sc0 t2 on t1.v1 = t2.v1;";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "5:Project\n" +
                "  |  <slot 15> : FALSE");

        sql = "select [1, 2, 3][1] is null from pc0 t1 right join sc0 t2 on t1.v1 = t2.v1;";
        plan = getFragmentPlan(sql);
        assertContains(plan, "5:Project\n" +
                "  |  <slot 15> : [1,2,3][1] IS NULL");

        sql = "select map_keys(map{'a':1,'b':2}) is null from pc0 t1 right join sc0 t2 on t1.v1 = t2.v1;";
        plan = getFragmentPlan(sql);
        assertContains(plan, "5:Project\n" +
                "  |  <slot 15> : array_length(map_keys(map{'a':1,'b':2})) IS NULL");

        sql = "select row(1,2,3).col2 is null from pc0 t1 right join sc0 t2 on t1.v1 = t2.v1;";
        plan = getFragmentPlan(sql);
        assertContains(plan, "5:Project\n" +
                "  |  <slot 15> : row(1, 2, 3).col2[true] IS NULL");
    }

    @Test
    public void testForceReuseCTE1() throws Exception {
        String sql = "with cte1 as (select array_map((x -> uuid()), t.a1) c1, t.map1 c2 from pc0 t) " +
                "select * from " +
                "(select * from cte1) t1 join " +
                "(select * from cte1) t2 on t1.c1=t2.c1 ";
        assertContainsCTEReuse(sql);
    }

    @Test
    public void testForceReuseCTE2() throws Exception {
        String sql = "with cte1 as (select rand() as c1, t.map1 c2 from pc0 t) " +
                "select * from " +
                "(select * from cte1) t1 join " +
                "(select * from cte1) t2 on t1.c1=t2.c1 ";
        assertContainsCTEReuse(sql);
    }

    @Test
    public void testForceReuseCTE3() throws Exception {
        String sql = "with cte1 as (select random() as c1, t.map1 c2 from pc0 t) " +
                "select * from " +
                "(select * from cte1) t1 join " +
                "(select * from cte1) t2 on t1.c1=t2.c1 ";
        assertContainsCTEReuse(sql);
    }

    @Test
    public void testForceReuseCTE4() throws Exception {
        String sql = "with cte1 as (select v1 as c1, t.map1 c2 from pc0 t where rand() < 0.5) " +
                "select * from " +
                "(select * from cte1) t1 join " +
                "(select * from cte1) t2 on t1.c1=t2.c1 ";
        assertContainsCTEReuse(sql);
    }

    @Test
    public void testForceReuseCTE5() throws Exception {
        String sql = "with cte1 as (select rand() as c1, t.map1 c2 from pc0 t), " +
                "cte2 as (select c1, count(1) as c11 from cte1 group by c1)" +
                "select * from " +
                "(select * from cte1) t1 join " +
                "(select * from cte2) t2 on t1.c1=t2.c1 ";
        assertContainsCTEReuse(sql);
    }

    @Test
    public void testForceReuseCTE6() throws Exception {
        String sql = "with cte1 as (select c1 + 1 as c1, c2 from " +
                "   (select v1 as c1, t.map1 c2 from pc0 t where rand() < 0.5) t2) " +
                "select * from " +
                "(select * from cte1) t1 join " +
                "(select * from cte1) t2 on t1.c1=t2.c1 ";
        assertContainsCTEReuse(sql);
    }

    @Test
    public void testForceReuseCTE7() throws Exception {
        String sql = "with cte1 as (select c1 + 1 as c1, c2 from " +
                "   (select rand() as c1, t.map1 c2 from pc0 t) t2) " +
                "select * from " +
                "(select * from cte1) t1 join " +
                "(select * from cte1) t2 on t1.c1=t2.c1 ";
        assertContainsCTEReuse(sql);
    }

    @Test
    public void testForceReuseCTE8() throws Exception {
        String sql = "with cte1 as (select rank() over(order by c1) as c1, c2 from " +
                "   (select rand() as c1, t.map1 c2 from pc0 t) t2) " +
                "select * from " +
                "(select * from cte1) t1 join " +
                "(select * from cte1) t2 on t1.c1=t2.c1 ";
        assertContainsCTEReuse(sql);
    }

    @Test
    public void testForceReuseCTE9() throws Exception {
        String sql = "with cte1 as (select rand() as c1, t.map1 c2 from pc0 t), " +
                "cte2 as (select a.c1, b.c2 from cte1 as a join cte1 as b on a.c1 = b.c1)" +
                "select * from " +
                "(select * from cte2) t1 join " +
                "(select * from cte2) t2 on t1.c1=t2.c1 ";
        assertContainsCTEReuse(sql);
    }

    @Test
    public void testForceReuseCTE10() throws Exception {
        String sql = "with cte1 as (select rand() as c1, t.map1 c2 from pc0 t) " +
                "select * from cte1 union all " +
                "select * from cte1";
        assertContainsCTEReuse(sql);
    }

    @Test
    public void testForceReuseCTE11() throws Exception {
        String sql = "with cte1 as (select t.v1, sum(t.v1) from pc0 t group by t.v1 having rand() > 0.5) " +
                "select * from cte1 union all " +
                "select * from cte1";
        assertContainsCTEReuse(sql);
    }

    @Test
    public void testArrayIndexStruct() throws Exception {
        String sql = "select ass[1].a, ass[1].b from tt;";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "[/ass/INDEX/a, /ass/INDEX/b]");
    }

    @Test
    public void testJsonPruneNormal() throws Exception {
        String sql = "select " +
                "get_json_int(j1, '$.a.b.c'), " +
                "get_json_string(j1, '$.\"a.b.c\".e.f.g'), " +
                "json_query(j1, '$.a1.b1.c1'), " +
                "json_exists(j1, '$.a2.b2.c2'), " +
                "json_length(j1, '$.a3.b3[1].c3') " +
                "from js0;";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/j1/\"a.b.c\"/e(json), /j1/a/b(json), " +
                "/j1/a1/b1(json), /j1/a2/b2(json), /j1/a3/b3(json)]");

        sql = "select " +
                "JSON_EXISTS(j1, '$.a.b.c2'), " +
                "get_json_int(j1, 'asd') " +
                "from js0;";
        plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/j1/a/b(json), /j1/asd(bigint(20))]");
    }

    @Test
    public void testRepeatedCharSubfieldReadKeepsSubColumnPath() throws Exception {
        // A CHAR read of a JSON subfield is recorded as VARCHAR, because CHAR is not a type a flat
        // sub-column can be stored as. normalizePath() merges two recordings of the same leaf with
        // deriveCompatibleValueType, which compares primitive types and falls through to JSON when
        // they differ -- so the recorded type and the type being merged in have to be normalized on
        // the same terms. They were not: ColumnAccessPath normalized, the collector's own AccessPath
        // did not, and any subfield read as CHAR more than once (a projection and a predicate, two
        // projections) degraded to reading the whole document instead of the sub-column.
        String path = "ColumnAccessPath: [/j1/s(varchar(" + MAX_LEN + "))]";

        assertContains(getVerboseExplain("select cast(j1->'$.s' as char) from js0"), path);
        assertContains(getVerboseExplain(
                "select cast(j1->'$.s' as char), upper(cast(j1->'$.s' as char)) from js0"), path);
        assertContains(getVerboseExplain(
                "select cast(j1->'$.s' as char) from js0 where cast(j1->'$.s' as char) = 'x'"), path);
        assertContains(getVerboseExplain(
                "select cast(j1->'$.s' as char(20)) from js0 where cast(j1->'$.s' as char(20)) = 'x'"), path);
        // A width-declared and a length-less CHAR of the same leaf also have to agree.
        assertContains(getVerboseExplain(
                "select cast(j1->'$.s' as char(20)) from js0 where cast(j1->'$.s' as char) = 'x'"), path);
        // Mixing CHAR and VARCHAR used to degrade to JSON before the normalization; it no longer does.
        assertContains(getVerboseExplain(
                "select cast(j1->'$.s' as char), cast(j1->'$.s' as varchar) from js0"), path);
        // Control: VARCHAR alone was never affected either way.
        assertContains(getVerboseExplain(
                "select cast(j1->'$.s' as varchar) from js0 where cast(j1->'$.s' as varchar) = 'x'"), path);
        // Genuinely incompatible reads must still fall back to reading the document.
        assertContains(getVerboseExplain(
                "select cast(j1->'$.s' as char), cast(j1->'$.s' as bigint) from js0"),
                "ColumnAccessPath: [/j1/s(json)]");
    }

    @Test
    public void testJsonPathMerge() throws Exception {
        String sql = "select " +
                "get_json_int(j1, '$.a.b.c1'), " +
                "JSON_EXISTS(j1, '$.a.b.c2'), " +
                "json_length(j1, '$.a.b2.c1'), " +
                "json_length(j1, '$.a.b2.c3') " +
                "from js0;";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/j1/a/b(json), /j1/a/b2(json)]");

        sql = "select " +
                "get_json_int(j1, '$.a.b[1].c1'), " +
                "JSON_EXISTS(j1, '$.a.b[2].c2'), " +
                "JSON_EXISTS(j1, '$.a.b[2:2].c2'), " +
                "JSON_EXISTS(j1, '$.a.b[*].c2'), " +
                "JSON_EXISTS(j1, '$.\"a.b[*]\".c2'), " +
                "JSON_EXISTS(j1, '$.\"a.b[*]\".c2[1]'), " +
                "JSON_EXISTS(j1, '$.\"a.b[*]\".c2[2].a') " +
                "from js0;";
        plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/j1/\"a.b[*]\"/c2(json), /j1/a/b(json)]");
    }

    @Test
    public void testJsonPruneKeyReadWithPathsBelowIt() throws Exception {
        // A key read whole at a scalar type, with paths below it read in the same query: the key serves those reads
        // too, so it is read as JSON. It used to keep the BIGINT of its own read while the paths below it were
        // dropped, and get_json_int(j1, '$.q.6') then extracted from a BIGINT and read NULL.
        String sql = "select get_json_int(j1, '$.q'), get_json_int(j1, '$.q.6'), " +
                "get_json_int(j1, '$.q.\"7\"') from js0;";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/j1/q(json)]");

        // read alone, the key keeps the type of its read
        sql = "select get_json_int(j1, '$.q') from js0;";
        plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/j1/q(bigint(20))]");
    }

    @Test
    public void testJsonPruneKeyWithDash() throws Exception {
        // A key with '-' is a simple path like any other. It used to fail the key pattern and turn into the whole
        // column, and then no path read from the column was pruned.
        String sql = "select json_query(j1, '$.a-b'), json_query(j1, '$.c') from js0;";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/j1/a-b(json), /j1/c(json)]");

        sql = "select json_query(j1, '$.x.a-b[1]'), get_json_int(j1, '$.c') from js0;";
        plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/j1/c(bigint(20)), /j1/x/a-b(json)]");
    }

    @Test
    public void testJsonArrayPat() throws Exception {
        String sql = "select " +
                "get_json_int(j1, '$.a[2].b[1].c1'), " +
                "JSON_EXISTS(j1, '$.a[3].b[2].c2'), " +
                "JSON_EXISTS(j1, '$.a.b[2:2].c2'), " +
                "JSON_EXISTS(j1, '$.a.b[*].c2') " +
                "from js0;";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/j1/a(json)]");
    }

    @Test
    public void testJsonLongPath() throws Exception {
        String sql = "select j1->'1'->'2'->'3'->'4'->'5'->'6'->'7'->'8'->'9'->\n" +
                "'10'->'11'->'12'->'13'->'14'->'15' " +
                "from js0;";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "json_query[([2: j1, JSON, true], '1.2.3.4.5.6.7.8.9.10.11.12.13.14.15')");
        assertContains(plan, "ColumnAccessPath: [/j1/1/2(json)]");
    }

    @Test
    public void testJsonFlag() throws Exception {
        try {
            connectContext.getSessionVariable().setCboPruneJsonSubfield(false);
            String sql = "select " +
                    "JSON_EXISTS(j1, '$.a.b.c2'), " +
                    "get_json_int(j1, 'asd') " +
                    "from js0;";
            String plan = getVerboseExplain(sql);
            assertNotContains(plan, "ColumnAccessPath:");

            sql = "select sc0.st1.s1, st1.s2 from t0 join sc0 on sc0.v1 = t0.v1";
            plan = getVerboseExplain(sql);
            assertContains(plan, "ColumnAccessPath: [/st1/s1, /st1/s2]");
        } finally {
            connectContext.getSessionVariable().setCboPruneJsonSubfield(true);
        }
    }

    @Test
    public void testJsonErrorPath() throws Exception {
        String sql = "select " +
                "get_json_int(j1, '$asdfsdf') " +
                "from js0;";
        String plan = getVerboseExplain(sql);
        assertNotContains(plan, "ColumnAccessPath:");

        sql = "select " +
                "get_json_int(j1, '$.\"a.\"b[*]\"') " +
                "from js0;";
        plan = getVerboseExplain(sql);
        assertNotContains(plan, "ColumnAccessPath:");

        sql = "select " +
                "get_json_int(j1, '$.a.b.c1'), " +
                "json_length(j1, '$.*') " +
                "from js0;";
        plan = getVerboseExplain(sql);
        assertNotContains(plan, "ColumnAccessPath:");

        sql = "select " +
                "get_json_int(j1, '$.a.b.c1'), " +
                "json_length(j1, '$.*') " +
                "from js0;";
        plan = getVerboseExplain(sql);
        assertNotContains(plan, "ColumnAccessPath:");

        sql = "select " +
                "json_length(j1, '$.*') " +
                "from js0;";
        plan = getVerboseExplain(sql);
        assertNotContains(plan, "ColumnAccessPath:");

        sql = "select " +
                "json_length(j1, '$..abbb[3]') " +
                "from js0;";
        plan = getVerboseExplain(sql);
        assertNotContains(plan, "ColumnAccessPath:");

        sql = "select " +
                "json_length(j1, '$..abbb[3]') " +
                "from js0;";
        plan = getVerboseExplain(sql);
        assertNotContains(plan, "ColumnAccessPath:");
    }

    @Test
    public void testJsonPathWithoutRoot() throws Exception {
        String sql = "select " +
                "get_json_int(j1, 'asd') " +
                "from js0;";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/j1/asd(bigint(20))]");

        sql = "select " +
                "get_json_int(j1, 'a.b.c.d') " +
                "from js0;";
        plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/j1/a/b(json)]");

        sql = "select " +
                "get_json_int(j1, '$') " +
                "from js0;";
        plan = getVerboseExplain(sql);
        assertNotContains(plan, "ColumnAccessPath");

        sql = "select " +
                "get_json_int(j1, '$.') " +
                "from js0;";
        plan = getVerboseExplain(sql);
        assertNotContains(plan, "ColumnAccessPath");
    }

    @Test
    public void testSubfieldPathLose() throws Exception {
        String sql = "select v1 from pc0 where (a1 is not null) NOT IN (select t0.v1 from t0 where false)";
        String plan = getVerboseExplain(sql);

        assertContains(plan, "  RESULT SINK\n" +
                "\n" +
                "  1:Project\n" +
                "  |  output columns:\n" +
                "  |  1 <-> [1: v1, BIGINT, true]\n" +
                "  |  cardinality: 1\n" +
                "  |  \n" +
                "  0:OlapScanNode\n" +
                "     table: pc0, rollup: pc0");
        assertContains(plan, "ColumnAccessPath");
    }

    @Test
    public void testJsonArray() throws Exception {
        String sql = "select j1->'[0]' from js0;";
        String plan = getVerboseExplain(sql);
        assertNotContains(plan, "ColumnAccessPath:");

        sql = "select j1->' [0]' from js0;";
        plan = getVerboseExplain(sql);
        assertNotContains(plan, "ColumnAccessPath:");

        sql = "select j1->'a. [0]' from js0;";
        plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/j1/a(json)]");
    }

    @Test
    public void testPruneMapFromAllChild() throws Exception {
        String sql = "WITH A AS (SELECT 'a' as event_key, 'x' as property_key ), \n" +
                "          B AS (SELECT 'a' as event_key, map { 'x' :1 } as props ) \n" +
                "SELECT * FROM A JOIN B ON A.event_key = B.event_key WHERE props [property_key] = 1;";
        String plan = getFragmentPlan(sql);
        assertContains(plan, " 7:NESTLOOP JOIN\n" +
                "  |  join op: CROSS JOIN\n" +
                "  |  colocate: false, reason: \n" +
                "  |  \n" +
                "  |----6:EXCHANGE\n" +
                "  |    \n" +
                "  2:Project\n" +
                "  |  <slot 2> : 'a'\n" +
                "  |  <slot 3> : 'x'\n" +
                "  |  \n" +
                "  1:SELECT\n" +
                "  |  predicates: map{'x':1}['x'] = 1\n" +
                "  |  \n" +
                "  0:UNION\n" +
                "     constant exprs: \n" +
                "         NULL\n" +
                "\n" +
                "PLAN FRAGMENT 1\n" +
                " OUTPUT EXPRS:\n" +
                "  PARTITION: UNPARTITIONED\n" +
                "\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 06\n" +
                "    UNPARTITIONED\n" +
                "\n" +
                "  5:Project\n" +
                "  |  <slot 5> : 'a'\n" +
                "  |  <slot 6> : map{'x':1}\n" +
                "  |  \n" +
                "  4:SELECT\n" +
                "  |  predicates: map{'x':1}['x'] = 1\n" +
                "  |  \n" +
                "  3:UNION\n" +
                "     constant exprs: \n" +
                "         NULL");
    }

    @Test
    public void testCastJson() throws Exception {
        String sql = "select abs(j1->'$.a') from js0;";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "abs[(get_json_double[([2: j1, JSON, true], '$.a');");
        assertContains(plan, "ColumnAccessPath: [/j1/a(double)]");

        sql = "select abs(j1->'$.a'), concat(j1->'$.b', 'abc') from js0;";
        plan = getVerboseExplain(sql);
        assertContains(plan, "abs[(get_json_double[([2: j1, JSON, true], '$.a');");
        assertContains(plan, "concat[(get_json_string[([2: j1, JSON, true], '$.b');");
        assertContains(plan, "ColumnAccessPath: [/j1/a(double), /j1/b(varchar(" + MAX_LEN + "))]");

        sql = "select abs(j1->'$.a'), concat(j1->'$.a', 'abc') from js0;";
        plan = getVerboseExplain(sql);
        assertContains(plan, "abs[(get_json_double[([2: j1, JSON, true], '$.a');");
        assertContains(plan, "concat[(get_json_string[([2: j1, JSON, true], '$.a');");
        assertContains(plan, "ColumnAccessPath: [/j1/a(json)]");

        sql = "select abs(j1->'$.a'), concat(j1->'$.a', 'abc'), j1->'$.a'->'$.b' from js0;";
        plan = getVerboseExplain(sql);
        assertContains(plan, "abs[(get_json_double[([2: j1, JSON, true], '$.a');");
        assertContains(plan, "concat[(get_json_string[([2: j1, JSON, true], '$.a');");
        assertContains(plan, "json_query[([2: j1, JSON, true], '$.a.b');");
        assertContains(plan, "ColumnAccessPath: [/j1/a(json)]");

        sql = "select cast(j1->'a' as decimal) from js0";
        plan = getVerboseExplain(sql);
        assertContains(plan, "cast(get_json_double[([2: j1, JSON, true], 'a'); " +
                "args: JSON,VARCHAR; result: DOUBLE; " +
                "args nullable: true; result nullable: true] as DECIMAL64(10,0))");
        assertContains(plan, "ColumnAccessPath: [/j1/a(double)]");

        sql = "select cast(j1->'a' as bigint) from js0";
        plan = getFragmentPlan(sql);
        assertContains(plan, "get_json_int(2: j1, 'a')");

        sql = "select cast(j1->'a' as char(5)) from js0";
        plan = getFragmentPlan(sql);
        assertContains(plan, "CAST(get_json_string(2: j1, 'a') AS CHAR(5))");
        plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/j1/a(varchar(" + MAX_LEN + "))]");

        sql = "select v1 from js0 where cast(j1->'a' as char(5)) = 'hello'";
        plan = getFragmentPlan(sql);
        assertContains(plan, "CAST(get_json_string(2: j1, 'a') AS CHAR(5))");

        sql = "select 1 from js0 where CAST(PARSE_JSON('')  AS STRING) = 'asdf'";
        plan = getFragmentPlan(sql);
        assertContains(plan, "CAST(parse_json('') AS VARCHAR(65533)) = 'asdf'");
    }

    @Test
    public void testJsonBool() throws Exception {
        String sql = "select get_json_bool(j1, 'a') from js0";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/j1/a(json)]");
    }

    @Test
    public void testOtherFunctionJson() throws Exception {
        String sql = "select v1 from js0 where LOWER( COALESCE( j1 -> 'a', j1 -> 'b' ) ) = 'x'";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "lower(CAST(coalesce(json_query(2: j1, 'a'), json_query(2: j1, 'b')) AS VARCHAR)) = 'x'");
    }

    @Test
    public void testTopN() throws Exception {
        String sql = "select array_length(a1) " +
                "from (select * from pc0 order by a1 limit 10) x";
        String plan = getVerboseExplain(sql);
        assertNotContains(plan, "ColumnAccessPath");
        assertContains(plan, "  1:TOP-N\n" +
                "  |  order by: [7, ARRAY<INT>, true] ASC");
        assertContains(plan, "3:Project\n" +
                "  |  output columns:\n" +
                "  |  8 <-> array_length");

        sql = "select array_length(a1) " +
                "from (select * from pc0 order by v1 limit 10) x";
        plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/a1/OFFSET]");
        assertContains(plan, "1:Project");
    }

    @Test
    public void testMultiLevelJson() throws Exception {
        connectContext.getSessionVariable().setCboPruneJsonSubfieldDepth(20);
        String sql = "select " +
                "get_json_int(j1, '$.a.b.c.d') " +
                "from js0;";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/j1/a/b/c/d(bigint(20))]");

        sql = "select " +
                "get_json_int(st1.j1, '$.a.b.c') " +
                "from js0;";
        plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/st1/j1/a/b/c(bigint(20))]");

        sql = "select " +
                "get_json_int(ar1[1], '$.a.b.c'), " +
                "get_json_int(mp1[1], '$.a.b.c') " +
                "from js0;";
        plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/ar1/INDEX/a/b/c(bigint(20)), /mp1/INDEX/a/b/c(bigint(20))]");
    }

    @Test
    public void testCantPruneComplexJsonOnJoin() throws Exception {
        connectContext.getSessionVariable().setCboPruneJsonSubfieldDepth(20);
        String sql = "select x.v4 -> 'platform_id', x.v3 -> 'p2' " +
                "from (select JSON_OBJECT('p1', t0.v1, 'p2', js0.v1, 'p3', 3) as v3, js0.j1 as v4 " +
                "      from t0 left join js0 on js0.v1 = t0.v2 where cast(js0.j1 -> 'v4' as int) + t0.v2 > 1) x";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "  4:HASH JOIN\n" +
                "  |  join op: INNER JOIN (BROADCAST)\n" +
                "  |  equal join conjunct: [3: v1, BIGINT, true] = [2: v2, BIGINT, true]\n" +
                "  |  other join predicates: " +
                "cast(cast([13: json_query, JSON, true] as INT) as BIGINT) + [2: v2, BIGINT, true] > 1");
    }

    @Test
    public void testConstStructError() throws Exception {
        String sql = "with buckets as (\n" +
                "    SELECT named_struct(\n" +
                "            'start_date',\n" +
                "            str_to_date('2024-08-08T17:46:00', '%Y-%m-%dT%H:%i:%s'),\n" +
                "            'end_date',\n" +
                "            str_to_date('2024-08-14T17:46:58', '%Y-%m-%dT%H:%i:%s')\n" +
                "        ) as bucket\n" +
                ")\n" +
                "select date(b.bucket.start_date) \n" +
                "from buckets b\n" +
                "left join t1 c on b.bucket.start_date = c.c1\n" +
                "order by b.bucket.start_date;\n";

        String plan = getFragmentPlan(sql);
        assertContains(plan, "equal join conjunct: 9: expr = 10: cast");
    }

    @Test
    public void testPushDownNullFunctionJoin() throws Exception {
        String sql = "with buckets as (\n" +
                "    SELECT named_struct(\n" +
                "            'start_date',\n" +
                "            str_to_date('2024-08-08T17:46:00', '%Y-%m-%dT%H:%i:%s'),\n" +
                "            'end_date',\n" +
                "            str_to_date('2024-08-14T17:46:58', '%Y-%m-%dT%H:%i:%s')\n" +
                "        ) as bucket\n" +
                "    UNION ALL\n" +
                "    SELECT named_struct(\n" +
                "            'start_date',\n" +
                "            str_to_date('2024-08-15T17:46:00', '%Y-%m-%dT%H:%i:%s'),\n" +
                "            'end_date',\n" +
                "            str_to_date('2024-08-21T17:46:58', '%Y-%m-%dT%H:%i:%s')\n" +
                "        ) as bucket\n" +
                "),\n" +
                "test_cte as (\n" +
                "    select \"2024-08-08 17:46:00\" as bucket_start,\n" +
                "        ARRAY_SLICE(ARRAY_AGG([id, c1, c2]), 1, 10) as test_arr\n" +
                "    from t1\n" +
                ")\n" +
                "select date(b.bucket.start_date) ,\n" +
                "    coalesce(\n" +
                "        array_map(\n" +
                "            x->[x[1],\n" +
                "            x [2]], c.test_arr), [[]]) as test_output,\n" +
                "    c.test_arr\n" +
                "from buckets b\n" +
                "left join test_cte c on b.bucket.start_date = c.bucket_start\n" +
                "order by b.bucket.start_date;\n";

        String plan = getFragmentPlan(sql);
        assertContains(plan, "  9:Project\n"
                + "  |  <slot 13> : 13: ARRAY_SLICE\n"
                + "  |  <slot 14> : date(20: expr)\n"
                + "  |  <slot 16> : coalesce(array_map(<slot 15> -> [<slot 15>[1],<slot 15>[2]], 13: ARRAY_SLICE),"
                + " CAST([[]] AS ARRAY<ARRAY<VARCHAR>>))\n"
                + "  |  <slot 17> : 20: expr\n"
                + "  |  \n"
                + "  8:HASH JOIN");
        assertContains(plan, "  1:Project\n" +
                "  |  <slot 18> : clone(20: expr)\n" +
                "  |  <slot 20> : 20: expr");
    }

    @Test
    public void testProjectionPrune() throws Exception {
        connectContext.getSessionVariable().setEnablePruneComplexTypes(true);
        connectContext.getSessionVariable().setEnablePruneComplexTypesInUnnest(true);
        String sql = "SELECT amount_arr\n"
                + "FROM (\n"
                + "    SELECT c2, map_from_arrays(ARRAY_AGG(coalesce(id, 'xx')), ARRAY_AGG(a1)) data_map\n"
                + "    FROM (\n"
                + "        SELECT id, c2, ARRAY_AGG(c1) a1\n"
                + "        FROM t1\n"
                + "        GROUP BY id, c2\n"
                + "      ) tap_ev\n"
                + "    GROUP BY c2\n"
                + "    ORDER BY c2 DESC, MAX(a1[1]) DESC\n\n"
                + "    LIMIT 1000\n"
                + "    \n"
                + "  ) tap_ev CROSS JOIN "
                + "unnest(map_keys(tap_ev.`data_map`), map_values(tap_ev.`data_map`)) AS b(`dt_0`, `amount_arr`);";

        String plan = getVerboseExplain(sql);
        assertNotContains(plan, "UNKNOWN_TYPE\n");
        connectContext.getSessionVariable().setEnablePruneComplexTypes(false);
        connectContext.getSessionVariable().setEnablePruneComplexTypesInUnnest(false);
    }

    @Test
    public void testUnnestOutputMatchesInputWhenArrayAlsoAccessedDirectly() throws Exception {
        // The UNNEST input array (ass) is a scan column that is ALSO read directly as ass[1].a.
        // UNNEST needs the whole array, so no ColumnAccessPath survives for `ass` and the OLAP scan
        // materializes the full element struct. FE must therefore keep the declared type full as
        // well: narrowing it to the touched subfields {a, b} would declare a struct narrower than BE
        // reads back from the tablet schema, which desyncs the positional chunk encoding on shuffle
        // ("encode size does not equal when decoding", or a read_raw crash on the column after it).
        connectContext.getSessionVariable().setEnablePruneComplexTypes(true);
        connectContext.getSessionVariable().setEnablePruneComplexTypesInUnnest(true);
        try {
            String sql = "select ass[1].a, outcome.b from tt, unnest(ass) as t(outcome) order by v1 limit 10";
            String plan = getVerboseExplain(sql);
            assertNotContains(plan, "ColumnAccessPath");
            assertContains(plan, "returnTypes: [struct<`a` int(11), `b` int(11), `c` int(11)>]");
            assertNotContains(plan, "returnTypes: [struct<`b` int(11)>]");
        } finally {
            connectContext.getSessionVariable().setEnablePruneComplexTypes(false);
            connectContext.getSessionVariable().setEnablePruneComplexTypesInUnnest(false);
        }
    }

    @Test
    public void testUnnestOutputMatchesFullyMaterializedInput() throws Exception {
        // Regression for "encode size does not equal when decoding": SELECT x.* forces the parent
        // struct column (nested) to stay fully materialized, so the UNNEST input array (nested.xxx)
        // keeps every subfield. The UNNEST output type must therefore stay full to match what BE
        // materializes for that input; pruning it down to only the touched subfield made the
        // FE-declared tuple narrower than the shuffled chunk and crashed deserialization at the
        // exchange.
        connectContext.getSessionVariable().setEnablePruneComplexTypes(true);
        connectContext.getSessionVariable().setEnablePruneComplexTypesInUnnest(true);
        try {
            String sql = "select n.sf3, x.*" +
                    " from complex_nested x, unnest(x.`nested`.xxx) as t(n)" +
                    " where n.sf3 is not null";
            String plan = getVerboseExplain(sql);
            assertContains(plan, "returnTypes: [struct<`sf1` varchar(100), `sf2` int(11), `sf3` varchar(100)>]");
            assertNotContains(plan, "returnTypes: [struct<`sf3` varchar(100)>]");
        } finally {
            connectContext.getSessionVariable().setEnablePruneComplexTypes(false);
            connectContext.getSessionVariable().setEnablePruneComplexTypesInUnnest(false);
        }
    }

    @Test
    public void testPruneStackedUnnestOnNestedArray() throws Exception {
        // Stacked UNNEST of a 2D array: UNNEST(col2d) -> inner_arr (array<struct>), then
        // UNNEST(inner_arr) -> e (struct). The chain bottoms out at an OLAP scan column that UNNEST
        // reads whole, so no ColumnAccessPath is pushed down and BE materializes the full element
        // struct. Every type in the chain therefore has to stay full: pruning the outer output to
        // {a} would declare a struct narrower than the elements BE actually produces.
        connectContext.getSessionVariable().setEnablePruneComplexTypes(true);
        connectContext.getSessionVariable().setEnablePruneComplexTypesInUnnest(true);
        try {
            String sql = "select e.a from arr2d_nested, unnest(col2d) as t1(inner_arr), unnest(inner_arr) as t2(e)";
            String plan = getVerboseExplain(sql);
            assertNotContains(plan, "ColumnAccessPath");
            assertContains(plan, "returnTypes: [struct<`a` int(11), `b` int(11)>]");
            assertNotContains(plan, "returnTypes: [struct<`a` int(11)>]");
        } finally {
            connectContext.getSessionVariable().setEnablePruneComplexTypes(false);
            connectContext.getSessionVariable().setEnablePruneComplexTypesInUnnest(false);
        }
    }
}
