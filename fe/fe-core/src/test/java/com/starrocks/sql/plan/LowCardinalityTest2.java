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

import com.google.gson.GsonBuilder;
import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.OlapTable;
import com.starrocks.common.Config;
import com.starrocks.common.FeConstants;
import com.starrocks.planner.OlapScanNode;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.optimizer.dump.QueryDumpInfo;
import com.starrocks.sql.optimizer.dump.QueryDumpSerializer;
import com.starrocks.sql.optimizer.rule.tree.lowcardinality.DecodeCollector;
import com.starrocks.sql.optimizer.rule.tree.lowcardinality.DecodeInfo;
import com.starrocks.sql.optimizer.statistics.CachedStatisticStorage;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.IDictManager;
import com.starrocks.sql.optimizer.statistics.StatisticStorage;
import com.starrocks.statistic.StatisticsMetaManager;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Expectations;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

public class LowCardinalityTest2 extends PlanTestBase {
    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        StarRocksAssert starRocksAssert = new StarRocksAssert(connectContext);
        starRocksAssert.withTable("CREATE TABLE supplier_nullable ( S_SUPPKEY     INTEGER NOT NULL,\n" +
                "                             S_NAME        CHAR(25) NOT NULL,\n" +
                "                             S_ADDRESS     VARCHAR(40), \n" +
                "                             S_NATIONKEY   INTEGER NOT NULL,\n" +
                "                             S_PHONE       CHAR(15) NOT NULL,\n" +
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

        starRocksAssert.withTable("CREATE TABLE part_v2  ( P_PARTKEY     INTEGER NOT NULL,\n" +
                "                          P_NAME        VARCHAR(55) NOT NULL,\n" +
                "                          P_MFGR        VARCHAR(25) NOT NULL,\n" +
                "                          P_BRAND       VARCHAR(10) NOT NULL,\n" +
                "                          P_TYPE        VARCHAR(25) NOT NULL,\n" +
                "                          P_SIZE        INTEGER NOT NULL,\n" +
                "                          P_CONTAINER   VARCHAR(10) NOT NULL,\n" +
                "                          P_RETAILPRICE double NOT NULL,\n" +
                "                          P_COMMENT     VARCHAR(23) NOT NULL,\n" +
                "                          PAD char(1) NOT NULL)\n" +
                "ENGINE=OLAP\n" +
                "DUPLICATE KEY(`p_partkey`)\n" +
                "COMMENT \"OLAP\"\n" +
                "DISTRIBUTED BY HASH(`p_partkey`) BUCKETS 10\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"in_memory\" = \"false\"\n" +
                ");");

        starRocksAssert.withTable("CREATE TABLE lineorder_flat (\n" +
                "LO_ORDERDATE date NOT NULL COMMENT \"\",\n" +
                "LO_ORDERKEY int(11) NOT NULL COMMENT \"\",\n" +
                "LO_LINENUMBER tinyint(4) NOT NULL COMMENT \"\",\n" +
                "LO_CUSTKEY int(11) NOT NULL COMMENT \"\",\n" +
                "LO_PARTKEY int(11) NOT NULL COMMENT \"\",\n" +
                "LO_SUPPKEY int(11) NOT NULL COMMENT \"\",\n" +
                "LO_ORDERPRIORITY varchar(100) NOT NULL COMMENT \"\",\n" +
                "LO_SHIPPRIORITY tinyint(4) NOT NULL COMMENT \"\",\n" +
                "LO_QUANTITY tinyint(4) NOT NULL COMMENT \"\",\n" +
                "LO_EXTENDEDPRICE int(11) NOT NULL COMMENT \"\",\n" +
                "LO_ORDTOTALPRICE int(11) NOT NULL COMMENT \"\",\n" +
                "LO_DISCOUNT tinyint(4) NOT NULL COMMENT \"\",\n" +
                "LO_REVENUE int(11) NOT NULL COMMENT \"\",\n" +
                "LO_SUPPLYCOST int(11) NOT NULL COMMENT \"\",\n" +
                "LO_TAX tinyint(4) NOT NULL COMMENT \"\",\n" +
                "LO_COMMITDATE date NOT NULL COMMENT \"\",\n" +
                "LO_SHIPMODE varchar(100) NOT NULL COMMENT \"\",\n" +
                "C_NAME varchar(100) NOT NULL COMMENT \"\",\n" +
                "C_ADDRESS varchar(100) NOT NULL COMMENT \"\",\n" +
                "C_CITY varchar(100) NOT NULL COMMENT \"\",\n" +
                "C_NATION varchar(100) NOT NULL COMMENT \"\",\n" +
                "C_REGION varchar(100) NOT NULL COMMENT \"\",\n" +
                "C_PHONE varchar(100) NOT NULL COMMENT \"\",\n" +
                "C_MKTSEGMENT varchar(100) NOT NULL COMMENT \"\",\n" +
                "S_NAME varchar(100) NOT NULL COMMENT \"\",\n" +
                "S_ADDRESS varchar(100) NOT NULL COMMENT \"\",\n" +
                "S_CITY varchar(100) NOT NULL COMMENT \"\",\n" +
                "S_NATION varchar(100) NOT NULL COMMENT \"\",\n" +
                "S_REGION varchar(100) NOT NULL COMMENT \"\",\n" +
                "S_PHONE varchar(100) NOT NULL COMMENT \"\",\n" +
                "P_NAME varchar(100) NOT NULL COMMENT \"\",\n" +
                "P_MFGR varchar(100) NOT NULL COMMENT \"\",\n" +
                "P_CATEGORY varchar(100) NOT NULL COMMENT \"\",\n" +
                "P_BRAND varchar(100) NOT NULL COMMENT \"\",\n" +
                "P_COLOR varchar(100) NOT NULL COMMENT \"\",\n" +
                "P_TYPE varchar(100) NOT NULL COMMENT \"\",\n" +
                "P_SIZE tinyint(4) NOT NULL COMMENT \"\",\n" +
                "P_CONTAINER varchar(100) NOT NULL COMMENT \"\"\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(LO_ORDERDATE, LO_ORDERKEY)\n" +
                "COMMENT \"OLAP\"\n" +
                "DISTRIBUTED BY HASH(LO_ORDERKEY) BUCKETS 48\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"in_memory\" = \"false\"\n" +
                ");");
        starRocksAssert.withTable("CREATE TABLE `low_card_t1` (\n" +
                "  `d_date` date ,\n" +
                "  `c_user` varchar(50) ,\n" +
                "  `c_dept` varchar(50) ,\n" +
                "  `c_par` varchar(50) ,\n" +
                "  `c_nodevalue` varchar(50) ,\n" +
                "  `c_brokername` varchar(50) ,\n" +
                "  `f_asset` decimal128(20, 5) ,\n" +
                "  `f_asset_zb` decimal128(20, 5) ,\n" +
                "  `f_managerfee` decimal128(20, 5) ,\n" +
                "  `fee_zb` decimal128(20, 5) ,\n" +
                "  `cpc` int(11) \n" +
                ") ENGINE=OLAP \n" +
                "DUPLICATE KEY(`d_date`, `c_user`, `c_dept`, `c_par`)\n" +
                "COMMENT \"OLAP\"\n" +
                "DISTRIBUTED BY HASH(`d_date`, `c_user`, `c_dept`, `c_par`) BUCKETS 16 \n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"in_memory\" = \"false\",\n" +
                "\"storage_format\" = \"DEFAULT\",\n" +
                "\"enable_persistent_index\" = \"true\",\n" +
                "\"compression\" = \"LZ4\"\n" +
                ");");
        starRocksAssert.withTable("CREATE TABLE `low_card_t2` (\n" +
                "  `d_date` date ,\n" +
                "  `c_mr` varchar(40) ,\n" +
                "  `fee_zb` decimal128(20, 5) ,\n" +
                "  `c_new` int(11) ,\n" +
                "  `cpc` int(11)\n" +
                ") ENGINE=OLAP \n" +
                "PRIMARY KEY(`d_date`, `c_mr`)\n" +
                "COMMENT \"OLAP\"\n" +
                "DISTRIBUTED BY HASH(`d_date`, `c_mr`) BUCKETS 16 \n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"in_memory\" = \"false\",\n" +
                "\"storage_format\" = \"DEFAULT\",\n" +
                "\"enable_persistent_index\" = \"true\",\n" +
                "\"compression\" = \"LZ4\"\n" +
                ");");

        starRocksAssert.withTable("CREATE TABLE `low_card_t3` (\n" +
                "  `d_date` date ,\n" +
                "  `c_user` varchar(50) ,\n" +
                "  `c_dept` varchar(50) ,\n" +
                "  `c_par` varchar(50) ,\n" +
                "  `c_nodevalue` varchar(50) ,\n" +
                "  `c_brokername` varchar(50) ,\n" +
                "  `f_asset` decimal128(20, 5) ,\n" +
                "  `f_asset_zb` decimal128(20, 5) ,\n" +
                "  `f_managerfee` decimal128(20, 5) ,\n" +
                "  `fee_zb` decimal128(20, 5) ,\n" +
                "  `cpc` int(11) \n" +
                ") ENGINE=OLAP \n" +
                "DUPLICATE KEY(`d_date`, `c_user`, `c_dept`, `c_par`)\n" +
                "COMMENT \"OLAP\"\n" +
                "DISTRIBUTED BY HASH(`d_date`, `c_user`, `c_dept`, `c_par`) BUCKETS 16 \n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"in_memory\" = \"false\",\n" +
                "\"storage_format\" = \"DEFAULT\",\n" +
                "\"enable_persistent_index\" = \"true\",\n" +
                "\"compression\" = \"LZ4\"\n" +
                ");");

        FeConstants.USE_MOCK_DICT_MANAGER = true;
        connectContext.getSessionVariable().setSqlMode(2);
        connectContext.getSessionVariable().setEnableLowCardinalityOptimize(true);
        connectContext.getSessionVariable().setCboCteReuse(false);
        connectContext.getSessionVariable().setUseLowCardinalityOptimizeV2(true);
        connectContext.getSessionVariable().setEnableEliminateAgg(false);
        connectContext.getSessionVariable().setEnableRewriteSimpleAggToMetaScan(false);
    }

    @AfterAll
    public static void afterClass() {
        connectContext.getSessionVariable().setSqlMode(0);
        connectContext.getSessionVariable().setEnableLowCardinalityOptimize(false);
        connectContext.getSessionVariable().setUseLowCardinalityOptimizeV2(false);
    }

    // Query-dump capture path: enabling the dump makes buildPlan install a real QueryDumpInfo (shouldDumpQuery()
    // true), so the low-cardinality rewrite captures the accepted global dict into the dump. The mock dict manager
    // supplies the dict here. Exercises DecodeCollector capture + LowCardinalityRewriteRule commit + the
    // QueryDumpSerializer global_dict section.
    @Test
    public void testCaptureGlobalDictIntoQueryDump() throws Exception {
        connectContext.getSessionVariable().setEnableQueryDump(true);
        try {
            getFragmentPlan("select S_ADDRESS, count(*) from supplier_nullable group by S_ADDRESS");
            QueryDumpInfo dumpInfo = (QueryDumpInfo) connectContext.getDumpInfo();
            Assertions.assertTrue(dumpInfo.getTableGlobalDictMap().values().stream()
                            .anyMatch(m -> m.containsKey("S_ADDRESS")),
                    "low-cardinality rewrite should capture S_ADDRESS's global dict into the dump");
            String json = new GsonBuilder()
                    .registerTypeAdapter(QueryDumpInfo.class, new QueryDumpSerializer())
                    .create().toJson(dumpInfo, QueryDumpInfo.class);
            Assertions.assertTrue(json.contains("global_dict"),
                    "serialized dump should carry a global_dict section, json:\n" + json);
        } finally {
            connectContext.getSessionVariable().setEnableQueryDump(false);
        }
    }

    @Test
    public void testOlapScanNodeOutputColumns() throws Exception {
        connectContext.getSessionVariable().enableTrimOnlyFilteredColumnsInScanStage();
        try {
            String sql =
                    "SELECT C_CITY, S_CITY, year(LO_ORDERDATE) as year, sum(LO_REVENUE) AS revenue FROM lineorder_flat " +
                            "WHERE C_CITY in ('UNITED KI1', 'UNITED KI5') AND S_CITY in ( 'UNITED KI1', 'UNITED\n" +
                            "KI5') AND LO_ORDERDATE >= '1997-12-01' AND " +
                            "LO_ORDERDATE <= '1997-12-31' GROUP BY C_CITY, S_CITY, year " +
                            "ORDER BY year ASC, revenue DESC;";
            String plan = getThriftPlan(sql);
            Assertions.assertTrue(plan.contains("unused_output_column_name:[]"), plan);
        } finally {
            connectContext.getSessionVariable().disableTrimOnlyFilteredColumnsInScanStage();
        }
    }

    @Test
    public void testDecodeNodeRewrite() throws Exception {
        String sql = "select\n" +
                "            100.00 * sum(case\n" +
                "                             when p_type like 'PROMO%'\n" +
                "                                 then l_extendedprice * (1 - l_discount)\n" +
                "                             else 0\n" +
                "            end) / sum(l_extendedprice * (1 - l_discount)) as promo_revenue\n" +
                "from\n" +
                "    lineitem,\n" +
                "    part\n" +
                "where\n" +
                "        l_partkey = p_partkey\n" +
                "  and l_shipdate >= date '1997-02-01'\n" +
                "  and l_shipdate < date '1997-03-01';";
        String plan = getFragmentPlan(sql);
        assertNotContains(plan, "DecodeNode");
    }

    @Test
    public void testDecodeNodeRewrite2() throws Exception {
        String sql = "select\n" +
                "    p_brand,\n" +
                "    p_type,\n" +
                "    p_size,\n" +
                "    count(distinct ps_suppkey) as supplier_cnt\n" +
                "from\n" +
                "    partsupp,\n" +
                "    part\n" +
                "where\n" +
                "        p_partkey = ps_partkey\n" +
                "  and p_brand <> 'Brand#43'\n" +
                "  and p_type not like 'PROMO BURNISHED%'\n" +
                "  and p_size in (31, 43, 9, 6, 18, 11, 25, 1)\n" +
                "  and ps_suppkey not in (\n" +
                "    select\n" +
                "        s_suppkey\n" +
                "    from\n" +
                "        supplier\n" +
                "    where\n" +
                "            s_comment like '%Customer%Complaints%'\n" +
                ")\n" +
                "group by\n" +
                "    p_brand,\n" +
                "    p_type,\n" +
                "    p_size\n;";
        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("Decode\n" +
                "  |  <dict id 27> : <string id 11>"), plan);
    }

    // test simple group by one lowcardinality column
    @Test
    public void testDecodeNodeRewrite3() throws Exception {
        String sql = "select L_COMMENT from lineitem group by L_COMMENT";
        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  2:Decode\n" +
                "  |  <dict id 18> : <string id 16>\n"), plan);
    }

    @Test
    public void testPushdownRuntimeFilterAcrossDecodeNode() throws Exception {
        String sql = "with cte1 as (\n" +
                "select L_SHIPMODE,L_COMMENT\n" +
                "from(\n" +
                "select L_SHIPMODE, MAX(L_COMMENT) as L_COMMENT from lineitem group by L_SHIPMODE\n" +
                "union all\n" +
                "select L_SHIPMODE, \"ABCD\" from lineitem where L_SHIPMODE like \"A%\" group by L_SHIPMODE\n" +
                ") t\n" +
                "),\n" +
                "cte2 as (\n" +
                "select P_COMMENT from part where P_TYPE = \"AAAA\"\n" +
                ")\n" +
                "select cte1.L_SHIPMODE, cte1.L_COMMENT from cte1 join[broadcast] cte2 on cte1.L_SHIPMODE = cte2.P_COMMENT";

        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("  4:Decode\n" +
                "  |  <dict id 51> : <string id 18>\n" +
                "  |  cardinality: 1\n" +
                "  |  \n" +
                "  3:EXCHANGE\n" +
                "     distribution type: ROUND_ROBIN\n" +
                "     cardinality: 1\n" +
                "     probe runtime filters:\n" +
                "     - filter_id = 0, probe_expr = (<slot 15>)"), plan);
    }

    @Test
    public void testDecodeNodeRewrite4() throws Exception {
        String sql = "select dept_name from dept group by dept_name,state";
        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  3:Decode\n" +
                "  |  <dict id 4> : <string id 2>\n" +
                "  |  \n" +
                "  2:Project\n" +
                "  |  <slot 4> : 4: dept_name"), plan);
    }

    @Test
    public void testDecodeNodeRewriteLength() throws Exception {
        String sql = "select length(dept_name), char_length(dept_name) from dept group by dept_name,state";
        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  2:Project\n" +
                "  |  <slot 4> : DictDecode(6: dept_name, [length(<place-holder>)])\n" +
                "  |  <slot 5> : DictDecode(6: dept_name, [char_length(<place-holder>)])"), plan);
    }

    @Test
    public void testDecodeNodeRewrite5() throws Exception {
        String sql = "select S_ADDRESS from supplier where S_ADDRESS " +
                "like '%Customer%Complaints%' group by S_ADDRESS ";
        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  2:Decode\n" +
                "  |  <dict id 9> : <string id 3>"), plan);
        Assertions.assertTrue(
                plan.contains("PREDICATES: DictDecode(9: S_ADDRESS, [<place-holder> LIKE '%Customer%Complaints%'])"));
    }

    @Test
    public void testDecodeNodeRewrite6() throws Exception {
        String sql = "select count(S_ADDRESS) from supplier";
        String plan = getFragmentPlan(sql);
        assertNotContains(plan, "DecodeNode");
        Assertions.assertTrue(plan.contains("count(10: S_ADDRESS)"), plan);

        sql = "select count(distinct S_ADDRESS) from supplier";
        connectContext.getSessionVariable().setNewPlanerAggStage(4);
        try {
            plan = getFragmentPlan(sql);
            assertNotContains(plan, "DecodeNode");
            Assertions.assertTrue(plan.contains("count(10: S_ADDRESS)"), plan);
            Assertions.assertTrue(plan.contains("HASH_PARTITIONED: 10: S_ADDRESS"), plan);
        } finally {
            connectContext.getSessionVariable().setNewPlanerAggStage(0);
        }
    }

    @Test
    public void testDecodeNodeRewriteMultiAgg()
            throws Exception {
        boolean cboCteReuse = connectContext.getSessionVariable().isCboCteReuse();
        boolean enableLowCardinalityOptimize = connectContext.getSessionVariable().isEnableLowCardinalityOptimize();
        int newPlannerAggStage = connectContext.getSessionVariable().getNewPlannerAggStage();
        connectContext.getSessionVariable().setCboCteReuse(false);
        connectContext.getSessionVariable().setEnableLowCardinalityOptimize(true);
        connectContext.getSessionVariable().setNewPlanerAggStage(2);

        try {
            String sql = "select count(distinct S_ADDRESS), count(distinct S_NATIONKEY) from supplier";
            String plan = getVerboseExplain(sql);
            Assertions.assertTrue(plan.contains("dict_col=S_ADDRESS"), plan);
            sql = "select count(distinct S_ADDRESS), count(distinct S_NATIONKEY) from supplier " +
                    "having count(1) > 0";
            plan = getVerboseExplain(sql);
            Assertions.assertTrue(plan.contains("dict_col=S_ADDRESS"), plan);
            Assertions.assertFalse(plan.contains("Decode"), plan);
        } finally {
            connectContext.getSessionVariable().setCboCteReuse(cboCteReuse);
            connectContext.getSessionVariable().setEnableLowCardinalityOptimize(enableLowCardinalityOptimize);
            connectContext.getSessionVariable().setNewPlanerAggStage(newPlannerAggStage);
        }
    }

    @Test
    public void testIdentifyBlocking() throws Exception {
        String sql = "select * from low_card_t1 order by 1";
        boolean hasBlockingNode = new DecodeCollector.CheckBlockingNode().check(
                UtFrameUtils.getPlanAndFragment(connectContext, sql).second.getPhysicalPlan());
        Assertions.assertTrue(hasBlockingNode);
        sql = "select sum(cpc) from low_card_t1";
        hasBlockingNode = new DecodeCollector.CheckBlockingNode().check(
                UtFrameUtils.getPlanAndFragment(connectContext, sql).second.getPhysicalPlan());
        Assertions.assertTrue(hasBlockingNode);
        sql = "(select sum(cpc) from low_card_t1) union all (select sum(cpc) from low_card_t2)";
        hasBlockingNode = new DecodeCollector.CheckBlockingNode().check(
                UtFrameUtils.getPlanAndFragment(connectContext, sql).second.getPhysicalPlan());
        Assertions.assertFalse(hasBlockingNode);
        sql = "(select sum(cpc) from low_card_t1) union all (select sum(cpc) from low_card_t2) order by 1";
        hasBlockingNode = new DecodeCollector.CheckBlockingNode().check(
                UtFrameUtils.getPlanAndFragment(connectContext, sql).second.getPhysicalPlan());
        Assertions.assertTrue(hasBlockingNode);
        sql = "select sum(ss) from " +
                "((select sum(cpc) as ss from low_card_t1) union all (select sum(cpc) as ss from low_card_t2)) x";
        hasBlockingNode = new DecodeCollector.CheckBlockingNode().check(
                UtFrameUtils.getPlanAndFragment(connectContext, sql).second.getPhysicalPlan());
        Assertions.assertTrue(hasBlockingNode);
        sql = "select * from low_card_t1 a join low_card_t2 b on a.cpc = b.cpc";
        hasBlockingNode = new DecodeCollector.CheckBlockingNode().check(
                UtFrameUtils.getPlanAndFragment(connectContext, sql).second.getPhysicalPlan());
        Assertions.assertFalse(hasBlockingNode);
        sql = "select * from low_card_t1 a join low_card_t2 b on a.cpc = b.cpc order by 1";
        hasBlockingNode = new DecodeCollector.CheckBlockingNode().check(
                UtFrameUtils.getPlanAndFragment(connectContext, sql).second.getPhysicalPlan());
        Assertions.assertTrue(hasBlockingNode);
        sql = "select sum(a.cpc) from low_card_t1 a join low_card_t2 b on a.cpc = b.cpc order by 1";
        hasBlockingNode = new DecodeCollector.CheckBlockingNode().check(
                UtFrameUtils.getPlanAndFragment(connectContext, sql).second.getPhysicalPlan());
        Assertions.assertTrue(hasBlockingNode);
    }

    @Test
    public void testDecodeNodeRewrite7() throws Exception {
        String sql = "select S_ADDRESS, count(S_ADDRESS) from supplier group by S_ADDRESS";
        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  2:Decode\n" +
                "  |  <dict id 10> : <string id 3>"), plan);
        String thrift = getThriftPlan(sql);
        Assertions.assertTrue(thrift.contains("TGlobalDict(columnId:10, strings:[6D 6F 63 6B], ids:[1]"), thrift);
    }

    @Test
    public void testDecodeNodeRewrite8() throws Exception {
        String sql = "select S_ADDRESS, count(S_ADDRESS) from supplier group by S_ADDRESS";
        String plan = getCostExplain(sql);
        Assertions.assertTrue(plan.contains("  2:Decode\n" +
                "  |  <dict id 10> : <string id 3>\n" +
                "  |  cardinality: 1\n" +
                "  |  column statistics: \n" +
                "  |  * S_ADDRESS-->[-Infinity, Infinity, 0.0, 40.0, 10000.0] ESTIMATE\n" +
                "  |  * count-->[0.0, 1.0, 0.0, 8.0, 1.0] ESTIMATE"), plan);
    }

    @Test
    public void testDecodeNodeRewrite9() throws Exception {
        String sql = "select S_ADDRESS, upper(S_ADDRESS) from supplier";
        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  2:Decode\n" +
                "  |  <dict id 10> : <string id 3>\n" +
                "  |  \n" +
                "  1:Project\n" +
                "  |  <slot 9> : DictDecode(10: S_ADDRESS, [upper(<place-holder>)])\n" +
                "  |  <slot 10> : 10: S_ADDRESS"), plan);
        String thriftPlan = getThriftPlan(sql);
        Assertions.assertTrue(plan.contains("  2:Decode\n" +
                "  |  <dict id 10> : <string id 3>\n" +
                "  |  \n" +
                "  1:Project\n" +
                "  |  <slot 9> : DictDecode(10: S_ADDRESS, [upper(<place-holder>)])\n" +
                "  |  <slot 10> : 10: S_ADDRESS"), plan);
        Assertions.assertTrue(thriftPlan.contains("could_apply_dict_optimize:true"), thriftPlan);
    }

    @Test
    public void testDecodeRewrite9Scan() throws Exception {
        String sql = "select S_ADDRESS from supplier";
        String plan = getFragmentPlan(sql);
        Assertions.assertFalse(plan.contains("Decode"), plan);
    }

    @Test
    public void testDecodeNodeRewrite10() throws Exception {
        String sql = "select upper(S_ADDRESS) as a, count(*) from supplier group by a";
        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  3:Decode\n" +
                "  |  <dict id 12> : <string id 9>"), plan);
        Assertions.assertTrue(plan.contains("<slot 12> : DictDefine(11: S_ADDRESS, [upper(<place-holder>)])"), plan);

        sql = "select S_ADDRESS, count(*) from supplier_nullable group by S_ADDRESS";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("group by: [10: S_ADDRESS, INT, true]"), plan);
    }

    @Test
    public void testDecodeNodeRewriteMultiCountDistinct() throws Exception {
        String sql;
        String plan;
        try {
            connectContext.getSessionVariable().setNewPlanerAggStage(2);
            sql = "select count(distinct a),count(distinct b) from (" +
                    "select lower(upper(S_ADDRESS)) as a, upper(S_ADDRESS) as b, " +
                    "count(*) from supplier group by a,b) as t ";
            plan = getFragmentPlan(sql);
            assertNotContains(plan, "DecodeNode");
            Assertions.assertTrue(plan.contains("7:AGGREGATE (merge finalize)\n" +
                    "  |  output: multi_distinct_count(12: count), multi_distinct_count(13: count)"), plan);

            sql = "select count(distinct S_ADDRESS), count(distinct S_COMMENT) from supplier;";
            plan = getFragmentPlan(sql);
            Assertions.assertTrue(plan.contains(" multi_distinct_count(11: S_ADDRESS), " +
                    "multi_distinct_count(12: S_COMMENT)"), plan);
            connectContext.getSessionVariable().setNewPlanerAggStage(3);
            sql = "select max(S_ADDRESS), count(distinct S_ADDRESS) from supplier group by S_ADDRESS;";
            plan = getFragmentPlan(sql);
            Assertions.assertTrue(plan.contains("  4:AGGREGATE (update finalize)\n" +
                    "  |  output: max(12: max), count(11: S_ADDRESS)"), plan);
        } finally {
            connectContext.getSessionVariable().setNewPlanerAggStage(0);
        }
    }

    @Test
    public void testDecodeNodeRewriteDistinct() throws Exception {
        String sql;
        String plan;

        connectContext.getSessionVariable().setNewPlanerAggStage(0);
        sql = "select count(distinct S_ADDRESS) from supplier";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("  1:AGGREGATE (update finalize)\n" +
                "  |  aggregate: multi_distinct_count[([10: S_ADDRESS, INT, false]); " +
                "args: INT; result: BIGINT; args nullable: false; result nullable: false]"), plan);
        connectContext.getSessionVariable().setNewPlanerAggStage(2);
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("  3:AGGREGATE (merge finalize)\n" +
                "  |  aggregate: multi_distinct_count[([9: count, VARBINARY, false]); " +
                "args: INT; result: BIGINT; args nullable: true; result nullable: false]"), plan);
        connectContext.getSessionVariable().setNewPlanerAggStage(3);
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("  4:AGGREGATE (update serialize)\n" +
                "  |  aggregate: count[([10: S_ADDRESS, INT, false]); args: INT; result: BIGINT; " +
                "args nullable: false; result nullable: false]"), plan);
        connectContext.getSessionVariable().setNewPlanerAggStage(4);
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("  6:AGGREGATE (merge finalize)\n" +
                "  |  aggregate: count[([9: count, BIGINT, false]); args: INT; result: BIGINT; " +
                "args nullable: true; result nullable: false]"), plan);
        connectContext.getSessionVariable().setNewPlanerAggStage(0);

        sql = "select count(distinct S_ADDRESS, S_COMMENT) from supplier";
        plan = getFragmentPlan(sql);
        assertContains(plan, "count(if(3: S_ADDRESS IS NULL, NULL, 7: S_COMMENT))");
        Assertions.assertTrue(plan.contains("  4:Decode\n"
                + "  |  <dict id 10> : <string id 3>\n"
                + "  |  <dict id 11> : <string id 7>"));
    }

    @Test
    public void testDecodeNodeRewriteTwoPaseDistinct() throws Exception {
        connectContext.getSessionVariable().setNewPlanerAggStage(2);
        try {
            String sql = "select count(distinct S_ADDRESS), count(distinct S_NATIONKEY) from supplier";
            String plan = getVerboseExplain(sql);
            Assertions.assertTrue(plan.contains(" 3:AGGREGATE (merge finalize)\n" +
                    "  |  aggregate: multi_distinct_count[([9: count, VARBINARY, false]); " +
                    "args: INT; result: BIGINT; args nullable: true; result nullable: false], " +
                    "multi_distinct_count[([10: count, VARBINARY, false]); args: INT; result: BIGINT; " +
                    "args nullable: true; result nullable: false]"), plan);
        } finally {
            connectContext.getSessionVariable().setNewPlanerAggStage(0);
        }
    }

    @Test
    public void testDecodeNodeRewriteTwoPhaseAgg() throws Exception {
        String sql = "select lower(upper(S_ADDRESS)) as a, upper(S_ADDRESS) as b, count(*) from supplier group by a,b";
        connectContext.getSessionVariable().setNewPlanerAggStage(2);
        try {
            String plan = getFragmentPlan(sql);
            Assertions.assertTrue(plan.contains(" 1:Project\n" +
                    "  |  <slot 13> : DictDefine(12: S_ADDRESS, [lower(upper(<place-holder>))])\n" +
                    "  |  <slot 14> : DictDefine(12: S_ADDRESS, [upper(<place-holder>)])"), plan);
            Assertions.assertFalse(plan.contains("common expressions"));
            plan = getThriftPlan(sql);
            Assertions.assertTrue(plan.contains("global_dicts:[TGlobalDict(columnId:12, strings:[6D 6F 63 6B], ids:[1]"),
                    plan);

            sql = "select count(*) from supplier group by S_ADDRESS";
            plan = getFragmentPlan(sql);
            assertNotContains(plan, "DecodeNode");
            Assertions.assertTrue(plan.contains("  3:AGGREGATE (merge finalize)\n" +
                    "  |  output: count(9: count)\n" +
                    "  |  group by: 10: S_ADDRESS"), plan);

            sql = "select count(*) from supplier group by S_ADDRESS";
            plan = getThriftPlan(sql);
            Assertions.assertTrue(plan.contains("global_dicts:[TGlobalDict(columnId:10, strings:[6D 6F 63 6B], ids:[1]"),
                    plan);
            Assertions.assertTrue(plan.contains("partition:TDataPartition(type:RANDOM, partition_exprs:[]), " +
                    "query_global_dicts:[TGlobalDict(columnId:10, strings:[6D 6F 63 6B], ids:[1]"), plan);

            sql = "select count(distinct S_NATIONKEY) from supplier group by S_ADDRESS";
            plan = getThriftPlan(sql);
            Assertions.assertTrue(plan.contains(
                    "partition:TDataPartition(type:RANDOM, partition_exprs:[]), " +
                            "query_global_dicts:[TGlobalDict(columnId:10, strings:[6D 6F 63 6B], ids:[1]"), plan);
        } finally {
            connectContext.getSessionVariable().setNewPlanerAggStage(0);
        }
    }

    @Test
    public void testDecodeRewriteTwoFunctions() throws Exception {
        String sql;
        String plan;

        sql = "select substr(S_ADDRESS, 0, S_NATIONKEY), upper(S_ADDRESS) from supplier";
        plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  1:Project\n" +
                "  |  <slot 9> : substr(DictDecode(11: S_ADDRESS, [<place-holder>]), 0, 4: S_NATIONKEY)\n" +
                "  |  <slot 10> : DictDecode(11: S_ADDRESS, [upper(<place-holder>)])"), plan);

        sql = "select substr(S_ADDRESS, 0, 1), S_ADDRESS from supplier";
        plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  2:Decode\n" +
                "  |  <dict id 10> : <string id 3>\n" +
                "  |  \n" +
                "  1:Project\n" +
                "  |  <slot 9> : DictDecode(10: S_ADDRESS, [substr(<place-holder>, 0, 1)])\n" +
                "  |  <slot 10> : 10: S_ADDRESS"), plan);

        sql = "select substr(S_ADDRESS, 0, 1), lower(upper(S_ADDRESS)), S_ADDRESS from supplier";
        plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  2:Decode\n" +
                "  |  <dict id 11> : <string id 3>\n" +
                "  |  \n" +
                "  1:Project\n" +
                "  |  <slot 9> : DictDecode(11: S_ADDRESS, [substr(<place-holder>, 0, 1)])\n" +
                "  |  <slot 10> : DictDecode(11: S_ADDRESS, [lower(upper(<place-holder>))])\n" +
                "  |  <slot 11> : 11: S_ADDRESS"), plan);
    }

    @Test
    public void testDecodeRewrite1() throws Exception {
        String sql = "select substr(S_ADDRESS, 0, S_NATIONKEY), S_ADDRESS from supplier";
        String plan = getFragmentPlan(sql);
        assertNotContains(plan, "DecodeNode");
    }

    @Test
    public void testDecodeNodeTupleId() throws Exception {
        connectContext.getSessionVariable().setNewPlanerAggStage(2);
        try {
            String sql = "select count(*), S_ADDRESS from supplier group by S_ADDRESS";
            String plan = getThriftPlan(sql);
            Assertions.assertTrue(plan.contains("node_type:DECODE_NODE, num_children:1, limit:-1, row_tuples:[3]"), plan);
        } finally {
            connectContext.getSessionVariable().setNewPlanerAggStage(0);
        }
    }

    @Test
    public void testDecodeNodeRewrite11() throws Exception {
        String sql = "select lower(upper(S_ADDRESS)) as a, count(*) from supplier group by a";
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("  3:Decode\n" +
                "  |  <dict id 12> : <string id 9>"), plan);
        Assertions.assertTrue(plan.contains("group by: [12: lower, INT, true]"), plan);

        sql = "select lower(substr(S_ADDRESS, 0, 1)) as a, count(*) from supplier group by a";
        plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("<slot 12> : DictDefine(11: S_ADDRESS, [lower(substr(<place-holder>, 0, 1))])"),
                plan);

        sql = "select lower(upper(S_ADDRESS)) as a, upper(S_ADDRESS) as b, count(*) from supplier group by a,b";
        plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  3:Decode\n" +
                "  |  <dict id 13> : <string id 9>\n" +
                "  |  <dict id 14> : <string id 10>"), plan);

        sql = "select lower(upper(S_ADDRESS)) as a, upper(S_ADDRESS) as b, count(*) from supplier group by S_ADDRESS";
        plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  2:Project\n" +
                "  |  <slot 9> : 9: count\n" +
                "  |  <slot 10> : DictDecode(12: S_ADDRESS, [lower(upper(<place-holder>))])\n" +
                "  |  <slot 11> : DictDecode(12: S_ADDRESS, [upper(<place-holder>)])"), plan);
    }

    @Test
    public void testDecodeNodeRewrite12() throws Exception {
        String sql;
        String plan;

        sql = "select max(S_ADDRESS) from supplier";
        plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("Decode"), plan);

        sql = "select min(S_ADDRESS) from supplier";
        plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("Decode"), plan);

        sql = "select max(upper(S_ADDRESS)) from supplier";
        plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("Decode\n" +
                "  |  <dict id 13> : <string id 10>"), plan);

        sql = "select max(\"CONST\") from supplier";
        plan = getFragmentPlan(sql);
        assertNotContains(plan, "DecodeNode");
    }

    @Test
    public void testDecodeNodeRewrite13() throws Exception {
        FeConstants.runningUnitTest = true;
        try {

            String sql;
            String plan;
            // case join:
            // select unsupported_function(dict_col) from table1 join table2
            // Add Decode Node before unsupported Projection 1
            sql =
                    "select coalesce(l.S_ADDRESS,l.S_NATIONKEY) from supplier l join supplier r on l.s_suppkey = r.s_suppkey";
            plan = getFragmentPlan(sql);
            Assertions.assertTrue(plan.contains("  3:Project\n" +
                            "  |  <slot 17> : coalesce(DictDecode(18: S_ADDRESS, [<place-holder>]), " +
                            "CAST(4: S_NATIONKEY AS VARCHAR))"),
                    plan);

            // select unsupported_function(dict_col), dict_col from table1 join table2
            // Add Decode Node before unsupported Projection 2
            sql = "select coalesce(l.S_ADDRESS,l.S_NATIONKEY),l.S_ADDRESS,r.S_ADDRESS " +
                    "from supplier l join supplier r on l.s_suppkey = r.s_suppkey";
            plan = getFragmentPlan(sql);

            Assertions.assertTrue(plan.contains("  3:Project\n" +
                    "  |  <slot 17> : coalesce(DictDecode(18: S_ADDRESS, [<place-holder>]), CAST(4: S_NATIONKEY AS VARCHAR))\n" +
                    "  |  <slot 18> : 18: S_ADDRESS\n" +
                    "  |  <slot 19> : 19: S_ADDRESS"), plan);
            Assertions.assertTrue(plan.contains("  4:Decode\n" +
                    "  |  <dict id 18> : <string id 3>\n" +
                    "  |  <dict id 19> : <string id 11>"), plan);

            // select unsupported_function(dict_col), supported_func(dict_col), dict_col
            // from table1 join table2;
            // projection has both supported operator and no-supported operator
            sql = "select coalesce(l.S_ADDRESS,l.S_NATIONKEY), upper(l.S_ADDRESS), l.S_ADDRESS " +
                    "from supplier l join supplier r on l.s_suppkey = r.s_suppkey";
            plan = getFragmentPlan(sql);

            Assertions.assertTrue(plan.contains("<dict id 19> : <string id 3>"), plan);

            // select unsupported_function(dict_col), supported_func(table2.dict_col2), table2.dict_col2
            // from table1 join table2;
            // left table don't support dict optimize, but right table support it
            sql = "select coalesce(l.S_ADDRESS,l.S_NATIONKEY), upper(r.P_MFGR),r.P_MFGR " +
                    "from supplier l join part_v2 r on l.s_suppkey = r.P_PARTKEY";
            plan = getFragmentPlan(sql);
            Assertions.assertTrue(plan.contains("  5:Decode\n" +
                    "  |  <dict id 22> : <string id 11>"), plan);

            Assertions.assertTrue(plan.contains("  4:Project\n" +
                    "  |  <slot 19> : coalesce(DictDecode(21: S_ADDRESS, [<place-holder>]), CAST(4: S_NATIONKEY AS VARCHAR))\n" +
                    "  |  <slot 20> : DictDecode(22: P_MFGR, [upper(<place-holder>)])\n" +
                    "  |  <slot 22> : 22: P_MFGR"), plan);

        } finally {
            FeConstants.runningUnitTest = false;
        }
    }

    @Test
    public void testDecodeNodeRewrite14() throws Exception {
        String sql;
        String plan;
        // case agg:
        // select supported_agg(dict),unsupported_agg(dict) from table1
        // Add Decode Node before unsupported Projection 1
        sql = "select count(*), approx_count_distinct(S_ADDRESS) from supplier";
        plan = getFragmentPlan(sql);
        assertNotContains(plan, "DecodeNode");

        sql = "select max(S_ADDRESS), approx_count_distinct(S_ADDRESS) from supplier";
        plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  2:Decode\n" +
                "  |  <dict id 12> : <string id 9>"), plan);
    }

    @Test
    public void testWithCaseWhen() throws Exception {
        String sql;
        String plan;
        // test if with only one dictionary column
        sql = "select case when S_ADDRESS = 'key' then 1 else 0 end from supplier";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains(
                        "9 <-> DictDecode([10: S_ADDRESS, INT, false], [if[(<place-holder> = 'key', 1, 0); args: BOOLEAN,"
                                + "TINYINT,TINYINT; result: TINYINT; args nullable: false; result nullable: true]])"),
                plan);
        Assertions.assertTrue(plan.contains("dict_col=S_ADDRESS"), plan);
        // test case when result no-string
        sql = "select case when S_ADDRESS = 'key' then 1 when S_ADDRESS = '2' then 2 else 0 end from supplier";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("     dict_col=S_ADDRESS"), plan);
        // test case when output variable
        sql =
                "select case when S_ADDRESS = 'key' then 1 when S_ADDRESS = '2' then 2 else S_NATIONKEY end from supplier";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("     dict_col=S_ADDRESS"), plan);
        Assertions.assertTrue(plan.contains(
                "  |  9 <-> CASE WHEN DictDecode([10: S_ADDRESS, INT, false], [<place-holder> = 'key']) "
                        + "THEN 1 WHEN DictDecode([10: S_ADDRESS, INT, false], [<place-holder> = '2']) "
                        + "THEN 2 ELSE [4: S_NATIONKEY, INT, false] END"), plan);
        // test case when with common expression 1
        sql = "select S_ADDRESS = 'key' , " +
                "case when S_ADDRESS = 'key' then 1 when S_ADDRESS = '2' then 2 else 3 end from supplier";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("1:Project\n"
                + "  |  output columns:\n"
                + "  |  9 <-> DictDecode([11: S_ADDRESS, INT, false], [<place-holder> = 'key'])\n"
                + "  |  10 <-> DictDecode([11: S_ADDRESS, INT, false], [CASE WHEN <place-holder> = 'key' THEN 1 "
                + "WHEN <place-holder> = '2' THEN 2 ELSE 3 END])"), plan);
        Assertions.assertTrue(plan.contains("     dict_col=S_ADDRESS"), plan);
        // test case when result string
        sql = "select case when S_ADDRESS = 'key' then 'key1' when S_ADDRESS = '2' " +
                "then 'key2' else 'key3' end from supplier";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("DictDecode([10: S_ADDRESS, INT, false], [CASE WHEN <place-holder> = 'key' "
                + "THEN 'key1' WHEN <place-holder> = '2' THEN 'key2' ELSE 'key3' END])"), plan);
        // test case when with unsupported function call
        sql = "select case when S_ADDRESS = 'key' then rand() when S_ADDRESS = '2' " +
                "then 'key2' else 'key3' end from supplier";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains(" |  9 <-> CASE WHEN "
                + "DictDecode([10: S_ADDRESS, INT, false], [<place-holder> = 'key']) "
                + "THEN cast(rand[(); args: ; result: DOUBLE; args nullable: false; result nullable: true] as VARCHAR) "
                + "WHEN DictDecode([10: S_ADDRESS, INT, false], [<place-holder> = '2']) THEN 'key2' ELSE 'key3' END"), plan);
        assertNotContains(plan, "DecodeNode");
        // test multi low cardinality column input
        sql = "select if(S_ADDRESS = 'key', S_COMMENT, 'y') from supplier";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("  |  9 <-> if[(DictDecode([10: S_ADDRESS, INT, false], "
                + "[<place-holder> = 'key']), [7: S_COMMENT, VARCHAR, false], 'y'); args: BOOLEAN,VARCHAR,VARCHAR; "
                + "result: VARCHAR; args nullable: true; result nullable: true]"), plan);
    }

    @Test
    public void testLeftJoinWithUnion() throws Exception {
        String sql;
        String plan;

        sql = "SELECT subt1.S_ADDRESS\n" +
                "FROM (\n" +
                "        SELECT S_ADDRESS, S_NATIONKEY\n" +
                "        FROM supplier\n" +
                "    ) subt1 LEFT ANTI\n" +
                "    JOIN (\n" +
                "        SELECT S_ADDRESS, S_NATIONKEY\n" +
                "        FROM supplier\n" +
                "    ) subt0 ON subt1.S_NATIONKEY = subt0.S_NATIONKEY  \n" +
                "WHERE true\n" +
                "UNION ALL\n" +
                "SELECT subt1.S_ADDRESS\n" +
                "FROM (\n" +
                "        SELECT S_ADDRESS, S_NATIONKEY\n" +
                "        FROM supplier\n" +
                "    ) subt1 LEFT ANTI\n" +
                "    JOIN (\n" +
                "        SELECT S_ADDRESS, S_NATIONKEY\n" +
                "        FROM supplier\n" +
                "    ) subt0 ON subt1.S_NATIONKEY = subt0.S_NATIONKEY\n" +
                "WHERE (NOT (true));";
        plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  4:Project\n" +
                "  |  <slot 33> : DictDecode(34: S_ADDRESS, [<place-holder>])"), plan);
    }

    @Test
    public void testProject() throws Exception {
        String sql;
        String plan;

        // test cast low cardinality column as other type column
        sql = "select cast (S_ADDRESS as datetime)  from supplier";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("     dict_col=S_ADDRESS"), plan);

        // test simple string function
        sql = "select substring(S_ADDRESS,1,2)  from supplier";
        plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("<slot 9> : DictDecode(10: S_ADDRESS, [substring(<place-holder>, 1, 2)])"), plan);

        // test simple string function with two column
        // test worth for rewrite
        sql = "select substring(S_ADDRESS, S_SUPPKEY, 2)  from supplier";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains(
                "9 <-> substring[([3: S_ADDRESS, VARCHAR, false], [1: S_SUPPKEY, INT, false], 2); " +
                        "args: VARCHAR,INT,INT; result: VARCHAR; args nullable: false; result nullable: true]"), plan);
        assertNotContains(plan, "DecodeNode");

        // test string function with one column
        sql = "select substring(S_ADDRESS, S_ADDRESS, 1) from supplier";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("9 <-> DictDecode([10: S_ADDRESS, INT, false], "
                + "[substring[(<place-holder>, cast(<place-holder> as INT), 1); "
                + "args: VARCHAR,INT,INT; result: VARCHAR; args nullable: true; result nullable: true]])"), plan);

        // test simple string function with two column
        // test worth for rewrite
        sql = "select substring(upper(S_ADDRESS), S_SUPPKEY, 2) from supplier";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("9 <-> substring[(DictDecode([10: S_ADDRESS, INT, false], [upper[(<place-holder>); "
                + "args: VARCHAR; result: VARCHAR; args nullable: false; result nullable: true]]), "
                + "[1: S_SUPPKEY, INT, false], 2); args: VARCHAR,INT,INT; result: VARCHAR; "
                + "args nullable: true; result nullable: true]"), plan);

        // test two dictionary column
        // test worth for rewrite
        sql = "select concat(S_ADDRESS, S_COMMENT) from supplier";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains(
                "  |  9 <-> concat[([3: S_ADDRESS, VARCHAR, false], [7: S_COMMENT, VARCHAR, false]); " +
                        "args: VARCHAR; result: VARCHAR; args nullable: false; result nullable: true]"), plan);
        // Test common expression reuse 1
        // couldn't reuse case
        // DictExpr return varchar and int
        sql = "select if(S_SUPPKEY='kks', upper(S_ADDRESS), S_COMMENT), upper(S_ADDRESS) from supplier";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("9 <-> if[(cast([1: S_SUPPKEY, INT, false] as VARCHAR(1048576)) = 'kks', "
                + "[12: expr, VARCHAR, true], [7: S_COMMENT, VARCHAR, false]); args: BOOLEAN,VARCHAR,VARCHAR; result: "
                + "VARCHAR; args nullable: true; result nullable: true]\n"
                + "  |  10 <-> [12: expr, VARCHAR, true]\n"
                + "  |  common expressions:\n"
                + "  |  12 <-> DictDecode([11: S_ADDRESS, INT, false], [upper[(<place-holder>); args: VARCHAR; result: "
                + "VARCHAR; args nullable: false; result nullable: true]])"), plan);

        // TODO: return dict column for this case
        // common expression reuse 2
        // test input two string column
        sql = "select if(S_ADDRESS='kks', S_COMMENT, S_COMMENT) from supplier";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains(
                "9 <-> if[(DictDecode([10: S_ADDRESS, INT, false], [<place-holder> = 'kks']), [7: S_COMMENT, VARCHAR, "
                        + "false], [7: S_COMMENT, VARCHAR, false]); args: BOOLEAN,VARCHAR,VARCHAR; result: VARCHAR; args "
                        + "nullable: true; result nullable: true]"), plan);
        assertNotContains(plan, "DecodeNode");

        // common expression reuse 3
        sql =
                "select if(S_ADDRESS='kks', upper(S_COMMENT), S_COMMENT), concat(upper(S_COMMENT), S_ADDRESS) from supplier";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("9 <-> if[(DictDecode([11: S_ADDRESS, INT, false], [<place-holder> = 'kks']), "
                + "[13: expr, VARCHAR, true], DictDecode([12: S_COMMENT, INT, false], [<place-holder>])); args: "
                + "BOOLEAN,VARCHAR,VARCHAR; result: VARCHAR; args nullable: true; result nullable: true]"), plan);

        // support(support(unsupport(Column), unsupport(Column)))
        sql = "select REVERSE(SUBSTR(LEFT(REVERSE(S_ADDRESS),INSTR(REVERSE(S_ADDRESS),'/')-1),5)) FROM supplier";
        plan = getFragmentPlan(sql);
        assertContains(plan, "  |  <slot 9> : reverse(substr(left(11: expr, " +
                "CAST(CAST(instr(11: expr, '/') AS BIGINT) - 1 AS INT)), 5))\n" +
                "  |  common expressions:\n" +
                "  |  <slot 11> : DictDecode(10: S_ADDRESS, [reverse(<place-holder>)])");
    }

    @Test
    public void testScanPredicate() throws Exception {
        String sql;
        String plan;

        // Test Predicate dict columns both has support predicate and no-support predicate
        sql = "select count(*) from " +
                "supplier where S_ADDRESS like '%A%' and S_ADDRESS not like '%B%'";
        plan = getCostExplain(sql);
        Assertions.assertFalse(plan.contains(" dict_col=S_ADDRESS "));

        sql = "select * from supplier l join supplier r on " +
                "l.S_NAME = r.S_NAME where upper(l.S_ADDRESS) like '%A%' and upper(l.S_ADDRESS) not like '%B%'";
        plan = getCostExplain(sql);
        assertContains(plan, "0:OlapScanNode\n"
                + "     table: supplier, rollup: supplier\n"
                + "     preAggregation: on\n"
                + "     Predicates: DictDecode([17: S_ADDRESS, INT, false], [(upper[(<place-holder>); args: VARCHAR; result: "
                + "VARCHAR; args nullable: false; result nullable: true] LIKE '%A%') AND (NOT (upper[(<place-holder>); args: "
                + "VARCHAR; result: VARCHAR; args nullable: false; result nullable: true] LIKE '%B%'))])\n"
                + "     dict_col=S_ADDRESS,S_COMMENT\n");

        // Test Simple Filter
        sql = "select count(*) from supplier where S_ADDRESS = 'kks' group by S_ADDRESS ";
        plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("DictDecode(10: S_ADDRESS, [<place-holder> = 'kks'])"), plan);
        Assertions.assertTrue(plan.contains("group by: 10: S_ADDRESS"), plan);

        // Test unsupported predicate
        // binary columns only support slotRef op const
        sql = "select count(*) from supplier where S_ADDRESS + 2 > 'kks' group by S_ADDRESS";
        plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("group by: 10: S_ADDRESS"), plan);

        // Test Predicate with if predicate
        sql = "select count(*) from supplier where if(S_ADDRESS = 'kks', true, false)";
        plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("PREDICATES: DictDecode(12: S_ADDRESS, [<place-holder> = 'kks'])"),
                plan);

        // Test single input Expression
        sql = "select count(*) from supplier where if(S_ADDRESS = 'kks', cast(S_ADDRESS as boolean), false)";
        plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains(
                        "PREDICATES: DictDecode(12: S_ADDRESS, [if(<place-holder> = 'kks', " +
                                "CAST(<place-holder> AS BOOLEAN), FALSE)])"),
                plan);

        // Test multi input Expression with DictColumn
        sql = "select count(*) from supplier where if(S_ADDRESS = 'kks',cast(S_COMMENT as boolean), false)";
        plan = getFragmentPlan(sql);
        assertContains(plan,
                "predicates: if(DictDecode(12: S_ADDRESS, [<place-holder> = 'kks']), " +
                        "DictDecode(13: S_COMMENT, [CAST(<place-holder> AS BOOLEAN)]), FALSE)");

        // Test multi input Expression with No-String Column
        sql = "select count(*) from supplier where if(S_ADDRESS = 'kks',cast(S_NAME as boolean), false)";
        plan = getFragmentPlan(sql);
        assertContains(plan,
                "predicates: if(DictDecode(12: S_ADDRESS, [<place-holder> = 'kks']), CAST(2: S_NAME AS BOOLEAN), FALSE)");

        // Test Two input column. one could apply the other couldn't apply
        // The first expression that can accept a full rewrite. the second couldn't apply
        sql = "select count(*) from supplier where S_ADDRESS = 'kks' and S_COMMENT not like '%kks%'";
        plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("PREDICATES: DictDecode(12: S_ADDRESS, [<place-holder> = 'kks'])," +
                " DictDecode(13: S_COMMENT, [NOT (<place-holder> LIKE '%kks%')])"), plan);

        // Test Two input column. one could apply the other couldn't apply
        // Two Predicate, The first expression that can accept a partial rewrite.
        sql = "select count(*) from supplier where if(S_ADDRESS = 'kks',cast(S_COMMENT as boolean), false) " +
                "and S_COMMENT not like '%kks%'";
        plan = getFragmentPlan(sql);
        assertContains(plan, "  2:SELECT\n" +
                "  |  predicates: if(DictDecode(12: S_ADDRESS, [<place-holder> = 'kks']), " +
                "DictDecode(13: S_COMMENT, [CAST(<place-holder> AS BOOLEAN)]), FALSE)\n" +
                "  |  \n" +
                "  1:Project\n" +
                "  |  <slot 11> : 1\n" +
                "  |  <slot 12> : 12: S_ADDRESS\n" +
                "  |  <slot 13> : 13: S_COMMENT\n" +
                "  |  \n" +
                "  0:OlapScanNode\n" +
                "     TABLE: supplier\n" +
                "     PREAGGREGATION: ON\n" +
                "     PREDICATES: DictDecode(13: S_COMMENT, [NOT (<place-holder> LIKE '%kks%')])");

    }

    @Test
    public void testAggHaving() throws Exception {
        String sql = "select count(*) from supplier group by S_ADDRESS having S_ADDRESS = 'kks' ";
        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("DictDecode(10: S_ADDRESS, [<place-holder> = 'kks'])"), plan);
        Assertions.assertTrue(plan.contains("group by: 10: S_ADDRESS"), plan);

        sql = "select count(*) as b from supplier group by S_ADDRESS having b > 3";
        plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  |  group by: 10: S_ADDRESS\n" +
                "  |  having: 9: count > 3"), plan);
        // test couldn't push down predicate
        sql = "select sum(S_NATIONKEY) a, sum(S_ACCTBAL) as b, S_ADDRESS as c from supplier group by S_ADDRESS " +
                "having a < b*1.2 or c not like '%open%'";
        plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  2:Decode\n" +
                "  |  <dict id 11> : <string id 3>"), plan);

        // test couldn't push down having predicate
        sql = "SELECT count(*) a FROM supplier having max(S_ADDRESS)='123'";
        plan = getFragmentPlan(sql);
        Assertions.assertFalse(plan.contains("DecodeNode"), plan);
    }

    @Test
    public void testJoin() throws Exception {
        String sql;
        String plan;
        connectContext.getSessionVariable().setNewPlanerAggStage(2);
        try {
            sql = "select count(*) from supplier l " +
                    "join [shuffle] (select max(S_ADDRESS) as S_ADDRESS from supplier) r " +
                    "on l.S_ADDRESS = r.S_ADDRESS;";
            plan = getVerboseExplain(sql);
            assertNotContains(plan, "DecodeNode");
            sql = "select count(*) from supplier l " +
                    "join [broadcast] (select max(S_ADDRESS) as S_ADDRESS from supplier) r " +
                    "on l.S_ADDRESS = r.S_ADDRESS;";
            plan = getVerboseExplain(sql);
            assertNotContains(plan, "DecodeNode");

            sql = "select count(*) from supplier l " +
                    "join [broadcast] (select max(id_int) as id_int from table_int) r " +
                    "on l.S_ADDRESS = r.id_int where l.S_ADDRESS not like '%key%'";
            plan = getVerboseExplain(sql);
            assertNotContains(plan, "DecodeNode");

            sql = "select *\n" +
                    "from(\n" +
                    "        select S_SUPPKEY,\n" +
                    "            S_NATIONKEY\n" +
                    "        from supplier\n" +
                    "    ) l\n" +
                    "    right outer join [shuffle] (\n" +
                    "        select S_SUPPKEY,\n" +
                    "            max(S_ADDRESS) as MS\n" +
                    "        from supplier_nullable\n" +
                    "        group by S_SUPPKEY\n" +
                    "    ) r on l.S_SUPPKEY = r.S_SUPPKEY\n" +
                    "    and l.S_NATIONKEY = r.MS;";
            plan = getVerboseExplain(sql);
            Assertions.assertTrue(plan.contains("OutPut Partition: HASH_PARTITIONED: 9: S_SUPPKEY, 17"), plan);
        } finally {
            connectContext.getSessionVariable().setNewPlanerAggStage(0);
        }

        sql = "select * from test.join1 right join test.join2 on join1.id = join2.id where round(2.0, 0) > 3.0";
        plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  5:Decode\n" +
                "  |  <dict id 7> : <string id 3>\n" +
                "  |  <dict id 8> : <string id 6>"), plan);

        sql = "SELECT * \n" +
                "FROM   emp \n" +
                "WHERE  EXISTS (SELECT dept.dept_id \n" +
                "               FROM   dept \n" +
                "               WHERE  emp.dept_id = dept.dept_id \n" +
                "               ORDER  BY state) \n" +
                "ORDER  BY hiredate";
        plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  7:Decode\n" +
                "  |  <dict id 10> : <string id 2>"), plan);

        sql = "select * from join1 join pushdown_test on join1.id = pushdown_test.k1;";
        plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  6:Decode\n" +
                "  |  <dict id 17> : <string id 3>\n" +
                "  |  <dict id 16> : <string id 12>"), plan);
        Assertions.assertTrue(plan.contains("INNER JOIN (BROADCAST)"), plan);

        sql = "select part_v2.p_partkey from lineitem join part_v2 on L_COMMENT = hex(P_NAME);";
        plan = getFragmentPlan(sql);
        Assertions.assertFalse(plan.contains("DecodeNode"), plan);

        // TopN with HashJoinNode
        sql = "select * from supplier l join supplier_nullable r where l.S_SUPPKEY = r.S_SUPPKEY " +
                "order by l.S_ADDRESS limit 10";
        plan = getFragmentPlan(sql);
        assertContains(plan, plan, "  4:TOP-N\n" +
                "  |  order by: <slot 17> 17: S_ADDRESS ASC\n" +
                "  |  offset: 0\n" +
                "  |  limit: 10\n" +
                "  |  \n" +
                "  3:HASH JOIN\n" +
                "  |  join op: INNER JOIN (BROADCAST)\n" +
                "  |  colocate: false, reason: \n" +
                "  |  equal join conjunct: 1: S_SUPPKEY = 9: S_SUPPKEY");

        // Decode
        sql = "select max(S_ADDRESS), max(S_COMMENT) from " +
                "( select l.S_ADDRESS as S_ADDRESS,r.S_COMMENT as S_COMMENT,l.S_SUPPKEY from supplier l " +
                "join supplier_nullable r " +
                " on l.S_SUPPKEY = r.S_SUPPKEY ) tb group by S_SUPPKEY";
        plan = getFragmentPlan(sql);
        assertContains(plan, plan, "  9:Decode\n" +
                "  |  <dict id 21> : <string id 17>\n" +
                "  |  <dict id 22> : <string id 18>\n" +
                "  |  \n" +
                "  8:Project\n" +
                "  |  <slot 21> : 21: max\n" +
                "  |  <slot 22> : 22: max\n" +
                "  |  \n" +
                "  7:AGGREGATE (merge finalize)\n" +
                "  |  output: max(21: max), max(22: max)\n" +
                "  |  group by: 1: S_SUPPKEY");
        // the fragment on the top don't have to send global dicts
        sql = "select upper(ST_S_ADDRESS),\n" +
                "    upper(ST_S_COMMENT)\n" +
                "from (\n" +
                "        select ST_S_ADDRESS, ST_S_COMMENT\n" +
                "        from (\n" +
                "                select l.S_ADDRESS as ST_S_ADDRESS,\n" +
                "                    l.S_COMMENT ST_S_COMMENT,\n" +
                "                    l.S_SUPPKEY S_SUPPKEY,\n" +
                "                    l.S_NATIONKEY S_NATIONKEY\n" +
                "                from supplier l\n" +
                "                    join [shuffle] supplier m on l.S_SUPPKEY = m.S_SUPPKEY\n" +
                "                order by l.S_ADDRESS\n" +
                "                limit 10\n" +
                "        ) star join [shuffle] supplier r on star.S_NATIONKEY = r.S_NATIONKEY\n" +
                "        union select 1,2\n" +
                "    ) sys";
        plan = getFragmentPlan(sql);
        assertContains(plan, plan, "  20:AGGREGATE (update serialize)\n" +
                "  |  STREAMING\n" +
                "  |  group by: 32: cast, 33: cast\n" +
                "  |  \n" +
                "  0:UNION\n" +
                "  |  \n" +
                "  |----19:EXCHANGE\n" +
                "  |    \n" +
                "  16:Decode\n" +
                "  |  <dict id 38> : <string id 25>\n" +
                "  |  <dict id 39> : <string id 26>\n" +
                "  |  \n" +
                "  15:EXCHANGE");
        assertContains(plan, plan, "Decode");
        plan = getThriftPlan(sql);
        assertContains(plan.split("\n")[1], "query_global_dicts");
    }

    @Test
    public void testJoinGlobalDict() throws Exception {
        String sql =
                "select part_v2.P_COMMENT from lineitem join part_v2 " +
                        "on L_PARTKEY = p_partkey where p_mfgr = 'MFGR#1' or p_mfgr = 'MFGR#2';";
        String plan = getThriftPlan(sql);
        Assertions.assertTrue(plan.contains("dict_string_id_to_int_ids:{}"), plan);
        Assertions.assertTrue(plan.contains("DictDecode(28: P_MFGR, [<place-holder> IN ('MFGR#1', 'MFGR#2')])"), plan);
        Assertions.assertTrue(plan.contains("output_sink:TDataSink(type:RESULT_SINK, " +
                "result_sink:TResultSink(type:MYSQL_PROTOCAL, " +
                "is_binary_row:false)), partition:TDataPartition(type:RANDOM, partition_exprs:[]), " +
                "query_global_dicts:[TGlobalDict(columnId:28"), plan);
    }

    @Test
    public void testCountDistinctMultiColumns() throws Exception {
        FeConstants.runningUnitTest = true;
        try {
            String sql = "select count(distinct S_SUPPKEY, S_COMMENT) from supplier";
            String plan = getFragmentPlan(sql);
            Assertions.assertTrue(plan.contains("AGGREGATE (update serialize)\n" +
                    "  |  output: count(if(1: S_SUPPKEY IS NULL, NULL, 7: S_COMMENT))"), plan);

            sql = "select count(distinct S_ADDRESS, S_COMMENT) from supplier";
            plan = getFragmentPlan(sql);
            Assertions.assertTrue(plan.contains("4:Decode\n" +
                    "  |  <dict id 10> : <string id 3>\n" +
                    "  |  <dict id 11> : <string id 7>"), plan);
            Assertions.assertTrue(plan.contains("  5:AGGREGATE (update serialize)\n" +
                    "  |  output: count(if(3: S_ADDRESS IS NULL, NULL, 7: S_COMMENT))"), plan);
        } finally {
            FeConstants.runningUnitTest = false;
        }
    }

    @Test
    public void testNestedNullSensitiveDictKeepsIntermediate() throws Exception {
        // A NULL-sensitive outer expression (IS NULL) over a derived dict (the inner CASE result)
        // must keep the intermediate dict instead of being flattened through the child define.
        // Flattening would drop the derived dict's synthetic NULL code and the query would fail at
        // runtime with "Dict Decode failed, Dict can't take cover all key".
        String sql = "select distinct case when subq.x is null then '-' else subq.x end as x "
                + "from (select distinct case when S_ADDRESS = 'a' then 'A' else 'B' end as x "
                + "from supplier_nullable) subq";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "if(<place-holder> = 'a', 'A', 'B')");
        assertContains(plan, "if(<place-holder> IS NULL, '-', <place-holder>)");
        assertNotContains(plan, "if(if(");
    }

    @Test
    public void testNestedDictExprKeepsIntermediateDict() throws Exception {
        // The outer expression is not NULL-sensitive, but the inner CASE result has dictionary codes
        // of its own (BE builds them from the CASE define). Folding the outer IF onto S_ADDRESS would
        // make the fragment that receives the CASE codes after the exchange look them up in a mapping
        // built for S_ADDRESS codes ("Dict Decode failed"), so the IF must stay over the CASE dict.
        String sql = "select distinct if(subq.x = subq.x, subq.x, '-') as y "
                + "from (select distinct case when S_ADDRESS = 'a' then 'A' else 'B' end as x "
                + "from supplier_nullable) subq";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "if(<place-holder> = 'a', 'A', 'B')");
        assertContains(plan, "if(<place-holder> = <place-holder>, <place-holder>, '-')");
        assertNotContains(plan, "if(if(");
    }

    @Test
    public void testAggregateOverDerivedDictKeepsIntermediateDict() throws Exception {
        // max over a derived dict: the aggregate wrapper is still stripped from the define, but the
        // mapping is defined over the derived (upper) dict instead of being folded onto S_ADDRESS.
        String sql = "select max(x) from (select distinct upper(S_ADDRESS) as x from supplier_nullable) t";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "Global Dict Exprs:\n" +
                "    12: DictDefine(11: S_ADDRESS, [upper(<place-holder>)])\n" +
                "    13: DictDefine(upper, [<place-holder>])");
        assertNotContains(plan, "max(<place-holder>)");
    }

    @Test
    public void testAliasChainOverDerivedDictStaysFolded() throws Exception {
        // An alias (identity define) shares the codes of its source, so folding through it is safe
        // and the plan keeps the flat DictDefine over the base column.
        String sql = "select distinct upper(y) from (select x as y from (select S_ADDRESS as x " +
                "from supplier_nullable) a) b";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "DictDefine(10: S_ADDRESS, [upper(<place-holder>)])");
    }

    @Test
    public void testDictMappingGroupByNumericResultHasNoDictRange() throws Exception {
        connectContext.getSessionVariable().setNewPlanerAggStage(2);
        try {
            // A dict-mapping group-by key that returns a number yields the expression's values,
            // not dict codes, so the dict-size range must not be used as its min/max.
            String sql = "select count(*) from supplier group by "
                    + "case when S_ADDRESS = 'a' then 1001 when S_ADDRESS = 'b' then 1002 else 1003 end";
            String plan = getVerboseExplain(sql);
            assertContains(plan, "group by: [9: case, SMALLINT, true]");
            assertContains(plan, "9 <-> DictDecode(");
            assertNotContains(plan, "group by min-max stats");

            sql = "select count(*) from supplier group by cast(S_ADDRESS as int)";
            plan = getVerboseExplain(sql);
            assertContains(plan, "group by: [9: cast, INT, true]");
            assertContains(plan, "9 <-> DictDecode(");
            assertNotContains(plan, "group by min-max stats");
        } finally {
            connectContext.getSessionVariable().setNewPlanerAggStage(0);
        }
    }

    @Test
    public void testDictMappingGroupByReservesExtraCode() throws Exception {
        connectContext.getSessionVariable().setNewPlanerAggStage(2);
        try {
            // A value-adding dict-mapping group-by key (e.g. `case when x is null then '-'`,
            // ifnull, coalesce) can grow the derived dict to base dict size + 1 codes. The
            // compressed group-by key range must reserve that extra code, otherwise the code
            // overflows the packed key width and decode fails with "Dict can't take cover all key".
            String sql = "select count(*) from supplier group by "
                    + "case when S_ADDRESS is null then '-' else S_ADDRESS end";
            String plan = getVerboseExplain(sql);
            assertContains(plan, "group by min-max stats:\n" + "  |  - 0:2");

            sql = "select count(*) from supplier group by ifnull(S_ADDRESS, 'x')";
            plan = getVerboseExplain(sql);
            assertContains(plan, "group by min-max stats:\n" + "  |  - 0:2");
        } finally {
            connectContext.getSessionVariable().setNewPlanerAggStage(0);
        }
    }

    @Test
    public void testGroupByWithOrderBy() throws Exception {
        connectContext.getSessionVariable().setNewPlanerAggStage(2);
        try {
            String sql;
            String plan;

            sql = "select max(S_NAME) as b from supplier group by S_ADDRESS order by b";
            plan = getFragmentPlan(sql);
            Assertions.assertTrue(plan.contains("group by: 10: S_ADDRESS"), plan);

            sql = "select S_ADDRESS from supplier order by S_ADDRESS";
            plan = getVerboseExplain(sql);
            Assertions.assertTrue(plan.contains("  1:SORT\n" +
                    "  |  order by: [9, INT, false] ASC"), plan);

            sql = "select S_NAME from supplier_nullable order by upper(S_ADDRESS), S_NAME";
            plan = getVerboseExplain(sql);
            Assertions.assertTrue(plan.contains("  2:SORT\n" +
                    "  |  order by: [11, INT, true] ASC, [2, VARCHAR, false] ASC"), plan);
            Assertions.assertTrue(plan.contains("Global Dict Exprs:\n" +
                    "    11: DictDefine(10: S_ADDRESS, [upper(<place-holder>)])"), plan);
            sql = "select substr(S_ADDRESS, 0, 1) from supplier group by substr(S_ADDRESS, 0, 1) " +
                    "order by substr(S_ADDRESS, 0, 1)";
            plan = getVerboseExplain(sql);
            Assertions.assertTrue(plan.contains("  7:Decode\n" +
                    "  |  <dict id 11> : <string id 9>"), plan);
            Assertions.assertTrue(plan.contains("  5:SORT\n" +
                    "  |  order by: [11, INT, true] ASC"), plan);
            Assertions.assertTrue(plan.contains("Global Dict Exprs:\n" +
                    "    11: DictDefine(10: S_ADDRESS, [substr(<place-holder>, 0, 1)])"), plan);

            sql = "select approx_count_distinct(S_ADDRESS), upper(S_ADDRESS) from supplier " +
                    " group by upper(S_ADDRESS)" +
                    "order by 2";
            plan = getVerboseExplain(sql);
            assertContains(plan, "  2:AGGREGATE (update serialize)\n" +
                    "  |  STREAMING\n" +
                    "  |  aggregate: approx_count_distinct[([11: S_ADDRESS, INT, false]); args: INT; " +
                    "result: VARBINARY; args nullable: false; result nullable: false]\n" +
                    "  |  group by: [12: upper, INT, true]\n" +
                    "  |  group by min-max stats:\n" +
                    "  |  - 0:2\n" +
                    "  |  cardinality: 1\n");
            assertContains(plan, "Global Dict Exprs:\n" +
                    "    12: DictDefine(11: S_ADDRESS, [upper(<place-holder>)])");
            // TODO add a case: Decode node before Sort Node
        } finally {
            connectContext.getSessionVariable().setNewPlanerAggStage(0);
        }
    }

    @Test
    public void testAnalytic() throws Exception {
        // Test partition by string column
        String sql;
        String plan;

        // Analytic with where
        sql = "select sum(rm) from (" +
                "select row_number() over( partition by L_COMMENT order by L_PARTKEY) as rm from lineitem" +
                ") t where rm < 10";
        plan = getCostExplain(sql);
        assertContains(plan, "  3:ANALYTIC\n" +
                "  |  functions: [, row_number[(); args: ; result: BIGINT; " +
                "args nullable: false; result nullable: true], ]\n" +
                "  |  partition by: [20: L_COMMENT, INT, false]\n" +
                "  |  order by: [2: L_PARTKEY, INT, false] ASC\n" +
                "  |  window: ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW");

        // row number
        sql = "select * from (select L_COMMENT,l_quantity, row_number() over " +
                "(partition by L_COMMENT order by l_quantity desc) rn from lineitem )t where rn <= 10;";
        plan = getCostExplain(sql);
        assertContains(plan, "  5:Decode\n" +
                "  |  <dict id 19> : <string id 16>");
        assertContains(plan, "  3:ANALYTIC\n" +
                "  |  functions: [, row_number[(); args: ; result: BIGINT; " +
                "args nullable: false; result nullable: true], ]\n" +
                "  |  partition by: [19: L_COMMENT, INT, false]\n" +
                "  |  order by: [5: L_QUANTITY, DOUBLE, false] DESC\n" +
                "  |  window: ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW");

        // rank
        sql = "select * from (select L_COMMENT,l_quantity, rank() over " +
                "(partition by L_COMMENT order by l_quantity desc) rn from lineitem )t where rn <= 10;";
        plan = getCostExplain(sql);
        assertContains(plan, "  5:Decode\n" +
                "  |  <dict id 19> : <string id 16>");
        assertContains(plan, "  3:ANALYTIC\n" +
                "  |  functions: [, rank[(); args: ; result: BIGINT; " +
                "args nullable: false; result nullable: true], ]\n" +
                "  |  partition by: [19: L_COMMENT, INT, false]\n" +
                "  |  order by: [5: L_QUANTITY, DOUBLE, false] DESC\n" +
                "  |  window: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW");

        // mul-column partition by
        sql = "select * from (select L_COMMENT,l_quantity, rank() over " +
                "(partition by L_COMMENT, l_shipmode order by l_quantity desc) rn from lineitem )t where rn <= 10;";
        plan = getCostExplain(sql);
        assertContains(plan, "  6:Decode\n" +
                "  |  <dict id 19> : <string id 16>");
        assertContains(plan, "  3:ANALYTIC\n" +
                "  |  functions: [, rank[(); args: ; result: BIGINT; " +
                "args nullable: false; result nullable: true], ]\n" +
                "  |  partition by: [19: L_COMMENT, INT, false], [15: L_SHIPMODE, VARCHAR, false]\n" +
                "  |  order by: [5: L_QUANTITY, DOUBLE, false] DESC\n" +
                "  |  window: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW");

        // partition column with expr
        sql = "SELECT S_ADDRESS, MAX(S_SUPPKEY) over(partition by S_COMMENT order by S_NAME) FROM supplier_nullable";
        plan = getCostExplain(sql);
        assertContains(plan, "  4:Decode\n" +
                "  |  <dict id 10> : <string id 3>");
        assertContains(plan, "  3:Project\n" +
                "  |  output columns:\n" +
                "  |  9 <-> [9: max(1: S_SUPPKEY), INT, true]\n" +
                "  |  10 <-> [10: S_ADDRESS, INT, true]");
        assertContains(plan, "  2:ANALYTIC\n" +
                "  |  functions: [, max[([1: S_SUPPKEY, INT, false]); " +
                "args: INT; result: INT; args nullable: false; result nullable: true], ]\n" +
                "  |  partition by: [11: S_COMMENT, INT, false]\n" +
                "  |  order by: [2: S_NAME, VARCHAR, false] ASC\n" +
                "  |  window: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW");

        sql = "SELECT S_ADDRESS, MAX(S_SUPPKEY) over(partition by concat(S_COMMENT, 'a') order by S_NAME) FROM supplier_nullable";
        plan = getCostExplain(sql);
        assertContains(plan, "  3:ANALYTIC\n" +
                "  |  functions: [, max[([9: S_SUPPKEY, INT, false]); " +
                "args: INT; result: INT; args nullable: false; result nullable: true], ]\n" +
                "  |  partition by: [20: concat, INT, true]\n" +
                "  |  order by: [2: S_NAME, VARCHAR, false] ASC\n" +
                "  |  window: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW");
        assertContains(plan, "  2:SORT\n" +
                "  |  order by: [20, INT, true] ASC, [2, VARCHAR, false] ASC\n" +
                "  |  analytic partition by: [20: concat, INT, true]");

        assertContains(plan, "  1:Project\n" +
                "  |  output columns:\n" +
                "  |  2 <-> [2: S_NAME, CHAR, false]\n" +
                "  |  9 <-> [1: S_SUPPKEY, INT, false]\n" +
                "  |  11 <-> [3: S_ADDRESS, VARCHAR, true]\n" +
                "  |  20 <-> DictDefine([19: S_COMMENT, INT, false], [concat[(<place-holder>, 'a'); " +
                "args: VARCHAR; result: VARCHAR; args nullable: false; result nullable: true]])\n");

        // partition column is not dict column
        sql = "SELECT S_ADDRESS, MAX(S_SUPPKEY) over(partition by S_NAME order by S_COMMENT) FROM supplier_nullable";
        plan = getCostExplain(sql);
        assertContains(plan, "  4:Decode\n" +
                "  |  <dict id 10> : <string id 3>");
        assertContains(plan, "  3:Project\n" +
                "  |  output columns:\n" +
                "  |  9 <-> [9: max(1: S_SUPPKEY), INT, true]\n" +
                "  |  10 <-> [10: S_ADDRESS, INT, true]");
        assertContains(plan, "  2:ANALYTIC\n" +
                "  |  functions: [, max[([1: S_SUPPKEY, INT, false]); " +
                "args: INT; result: INT; args nullable: false; result nullable: true], ]\n" +
                "  |  partition by: [2: S_NAME, VARCHAR, false]\n" +
                "  |  order by: [11: S_COMMENT, INT, false] ASC\n" +
                "  |  window: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW");

        // there is not DecodeNode
        sql = "SELECT /*+SET_VAR(cbo_enable_low_cardinality_optimize=false)*/" +
                "S_ADDRESS, MAX(S_SUPPKEY) over(partition by S_COMMENT order by S_NAME) FROM supplier_nullable";
        plan = getCostExplain(sql);
        assertContains(plan, "  2:ANALYTIC\n" +
                "  |  functions: [, max[([1: S_SUPPKEY, INT, false]); args: INT; result: INT; " +
                "args nullable: false; result nullable: true], ]\n" +
                "  |  partition by: [7: S_COMMENT, VARCHAR, false]\n" +
                "  |  order by: [2: S_NAME, VARCHAR, false] ASC");
        assertContains(plan, "  1:SORT\n" +
                "  |  order by: [7, VARCHAR, false] ASC, [2, VARCHAR, false] ASC\n" +
                "  |  analytic partition by: [7: S_COMMENT, VARCHAR, false]");

    }

    @Test
    public void testProjectionPredicate() throws Exception {
        String sql = "select count(t.a) from(select S_ADDRESS in ('kks', 'kks2') as a from supplier) as t";
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains(" dict_col=S_ADDRESS"), plan);
        Assertions.assertTrue(plan.contains("9 <-> DictDecode([11: S_ADDRESS, INT, false], [<place-holder> IN ('kks', 'kks2')])"),
                plan);

        sql = "select count(t.a) from(select S_ADDRESS = 'kks' as a from supplier) as t";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains(" dict_col=S_ADDRESS"), plan);
        Assertions.assertTrue(plan.contains("9 <-> DictDecode([11: S_ADDRESS, INT, false], [<place-holder> = 'kks'])"), plan);

        sql = "select count(t.a) from(select S_ADDRESS is null as a from supplier) as t";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains(" dict_col=S_ADDRESS"), plan);
        Assertions.assertTrue(plan.contains("9 <-> DictDecode([11: S_ADDRESS, INT, false], [<place-holder> IS NULL])"), plan);

        sql = "select count(t.a) from(select S_ADDRESS is not null as a from supplier) as t";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains(" dict_col=S_ADDRESS"), plan);
        Assertions.assertTrue(plan.contains("9 <-> DictDecode([11: S_ADDRESS, INT, false], [<place-holder> IS NOT NULL])"), plan);

        sql = "select count(t.a) from(select S_ADDRESS <=> 'kks' as a from supplier) as t";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("DictDecode([11: S_ADDRESS, INT, false], [<place-holder> <=> 'kks'])"), plan);

        sql = "select S_ADDRESS not like '%key%' from supplier";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains(" dict_col=S_ADDRESS"), plan);

        connectContext.getSessionVariable().setNewPlanerAggStage(2);
        sql = "select count(distinct S_ADDRESS), count(distinct S_NAME) as a from supplier_nullable";
        plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("multi_distinct_count[([9: count, VARBINARY, false]);"), plan);
        Assertions.assertTrue(plan.contains("multi_distinct_count[([11: S_ADDRESS, INT, true]);"), plan);
        connectContext.getSessionVariable().setNewPlanerAggStage(0);
    }

    @Test
    public void testNestedExpressions() throws Exception {
        String sql;
        String plan;
        try {
            connectContext.getSessionVariable().setNewPlanerAggStage(2);
            sql = "select upper(lower(S_ADDRESS)) from supplier group by lower(S_ADDRESS);";
            plan = getVerboseExplain(sql);
            assertContains(plan, "  5:Project\n"
                    + "  |  output columns:\n"
                    + "  |  10 <-> DictDecode([12: lower, INT, true], [upper[(<place-holder>); args: VARCHAR; result: VARCHAR; "
                    + "args nullable: true; result nullable: true]])\n"
                    + "  |  cardinality: 1");
            Assertions.assertTrue(plan.contains("  4:AGGREGATE (merge finalize)\n" +
                    "  |  group by: [12: lower, INT, true]"), plan);
        } finally {
            connectContext.getSessionVariable().setNewPlanerAggStage(0);
        }
    }

    @Test
    public void testMultiMaxMin() throws Exception {
        String sql;
        String plan;
        try {
            connectContext.getSessionVariable().setNewPlanerAggStage(2);
            sql =
                    "select count(distinct S_ADDRESS), max(S_ADDRESS), count(distinct S_SUPPKEY) as a from supplier_nullable";
            plan = getVerboseExplain(sql);
            Assertions.assertTrue(plan.contains("1:AGGREGATE (update serialize)\n" +
                    "  |  aggregate: multi_distinct_count[([12: S_ADDRESS, INT, true]);"), plan);
            Assertions.assertTrue(plan.contains("3:AGGREGATE (merge finalize)\n" +
                    "  |  aggregate: multi_distinct_count[([9: count, VARBINARY, false]);"), plan);
        } finally {
            connectContext.getSessionVariable().setNewPlanerAggStage(0);
        }

        try {
            connectContext.getSessionVariable().setNewPlanerAggStage(2);
            sql = "select min(distinct S_ADDRESS), max(S_ADDRESS) from supplier_nullable";
            plan = getFragmentPlan(sql);
            Assertions.assertTrue(plan.contains("  1:AGGREGATE (update serialize)\n" +
                    "  |  output: min(11: S_ADDRESS), max(11: S_ADDRESS)"), plan);
            Assertions.assertTrue(plan.contains("  3:AGGREGATE (merge finalize)\n" +
                    "  |  output: min(12: min), max(13: max)"), plan);
            Assertions.assertTrue(plan.contains("  4:Decode\n" +
                    "  |  <dict id 12> : <string id 9>\n" +
                    "  |  <dict id 13> : <string id 10>"), plan);

            sql = "select max(upper(S_ADDRESS)) from supplier_nullable";
            plan = getFragmentPlan(sql);
            Assertions.assertTrue(plan.contains("  5:Decode\n" +
                    "  |  <dict id 13> : <string id 10>"), plan);
            sql = "select max(if(S_ADDRESS='kks', upper(S_COMMENT), S_COMMENT)), " +
                    "min(upper(S_COMMENT)) from supplier_nullable " +
                    "group by upper(S_COMMENT)";
            plan = getFragmentPlan(sql);
            Assertions.assertTrue(plan.contains("6:Decode\n" +
                    "  |  <dict id 16> : <string id 12>\n" +
                    "  |  \n" +
                    "  5:Project\n" +
                    "  |  <slot 11> : 11: max\n" +
                    "  |  <slot 16> : 16: min"), plan);
        } finally {
            connectContext.getSessionVariable().setNewPlanerAggStage(0);
        }
    }

    @Test
    public void testSubqueryWithLimit() throws Exception {
        String sql = "select t0.S_ADDRESS from (select S_ADDRESS, S_NATIONKEY from supplier_nullable limit 10) t0" +
                " inner join supplier on t0.S_NATIONKEY = supplier.S_NATIONKEY;";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "  7:Decode\n" +
                "  |  <dict id 17> : <string id 3>\n");
    }

    @Test
    public void testDecodeWithCast() throws Exception {
        String sql = "select reverse(conv(cast(S_ADDRESS as bigint), NULL, NULL)) from supplier";
        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  1:Project\n" +
                "  |  <slot 9> : reverse(conv(DictDecode(10: S_ADDRESS, [CAST(<place-holder> AS BIGINT)]), NULL, NULL))"), plan);
    }

    @Test
    public void testAssignWrongNullableProperty() throws Exception {
        String sql;
        String plan;

        sql = "SELECT S_ADDRESS, Dense_rank() OVER ( ORDER BY S_SUPPKEY) " +
                "FROM supplier UNION SELECT S_ADDRESS, Dense_rank() OVER ( ORDER BY S_SUPPKEY) FROM supplier;";
        plan = getFragmentPlan(sql);
        // SCAN->DECODE->SORT
        Assertions.assertTrue(plan.contains("Decode"), plan);

        // window function with full order by
        sql = "select rank() over (order by S_ADDRESS) as rk from supplier_nullable";
        plan = getVerboseExplain(sql);
        assertContains(plan, "  3:ANALYTIC\n" +
                "  |  functions: [, rank[(); args: ; result: BIGINT; args nullable: false; result nullable: true], ]\n" +
                "  |  order by: [10: S_ADDRESS, INT, true] ASC\n" +
                "  |  window: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW\n" +
                "  |  cardinality: 1");

        // Decode node under sort node
        sql = "select S_ADDRESS, S_COMMENT from (select S_ADDRESS, " +
                "S_COMMENT from supplier_nullable order by S_COMMENT limit 10) tb where S_ADDRESS = 'SS' order by S_ADDRESS ";
        plan = getFragmentPlan(sql);
        assertContains(plan, "  4:SORT\n" +
                "  |  order by: <slot 9> 9: S_ADDRESS ASC\n" +
                "  |  offset: 0\n" +
                "  |  \n" +
                "  3:SELECT\n" +
                "  |  predicates: DictDecode(9: S_ADDRESS, [<place-holder> = 'SS'])");
        assertContains(plan, "  6:Decode\n" +
                "  |  <dict id 9> : <string id 3>\n" +
                "  |  <dict id 10> : <string id 7>\n" +
                "  |  \n" +
                "  5:MERGING-EXCHANGE");
    }

    @Test
    public void testHavingAggFunctionOnConstant() throws Exception {
        String sql = "select S_ADDRESS from supplier GROUP BY S_ADDRESS HAVING (cast(count(null) as string)) IN (\"\")";
        String plan = getCostExplain(sql);
        assertContains(plan, "1:AGGREGATE (update finalize)\n" +
                "  |  aggregate: count[(NULL); args: BOOLEAN; result: BIGINT; args nullable: true; result nullable: false]\n" +
                "  |  group by: [10: S_ADDRESS, INT, false]");
        assertContains(plan, "  3:Decode\n" +
                "  |  <dict id 10> : <string id 3>\n" +
                "  |  cardinality: 1");
    }

    @Test
    public void testDecodeWithLimit() throws Exception {
        String sql = "select count(*), S_ADDRESS from supplier group by S_ADDRESS limit 10";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  3:Decode\n" +
                "  |  <dict id 10> : <string id 3>\n");
    }

    @Test
    public void testNoDecode() throws Exception {
        String sql = "select *, to_bitmap(S_SUPPKEY) from supplier limit 1";
        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  3:Decode\n" +
                "  |  <dict id 10> : <string id 3>\n" +
                "  |  <dict id 11> : <string id 7>"), plan);

        sql = "select hex(10), s_address from supplier";
        plan = getFragmentPlan(sql);
        Assertions.assertFalse(plan.contains("Decode"), plan);

        sql = "SELECT SUM(count) FROM (SELECT CAST((CAST((((\"C\")||(CAST(s_address AS STRING ) ))) " +
                "BETWEEN (((\"T\")||(\"\"))) AND (\"\") AS BOOLEAN) = true) " +
                "AND (CAST((((\"C\")||(CAST(s_address AS STRING ) ))) BETWEEN (((\"T\")||(\"\"))) " +
                "AND (\"\") AS BOOLEAN) IS NOT NULL) AS INT) as count FROM supplier ) t;";
        plan = getFragmentPlan(sql);
        Assertions.assertFalse(plan.contains("DecodeNode"), plan);

        sql =
                "SELECT SUM(count) FROM (SELECT CAST((CAST((s_address) BETWEEN (((CAST(s_address AS STRING ) )||(\"\"))) " +
                        "AND (s_address) AS BOOLEAN) = true) AND (CAST((s_address) " +
                        "BETWEEN (((CAST(s_address AS STRING ) )||(\"\"))) AND (s_address) AS BOOLEAN) IS NOT NULL) AS INT) " +
                        "as count FROM supplier ) t;";
        plan = getFragmentPlan(sql);
        assertNotContains(plan, "DecodeNode");
    }

    @Test
    public void testDecodeOnExchange() throws Exception {
        String sql = " SELECT \n" +
                "  DISTINCT * \n" +
                "FROM \n" +
                "  (\n" +
                "    SELECT \n" +
                "      DISTINCT t1.v4 \n" +
                "    FROM \n" +
                "      t1, \n" +
                "      test_all_type as t2, \n" +
                "      test_all_type as t0 \n" +
                "    WHERE \n" +
                "      NOT (\n" +
                "        (t2.t1a) != (\n" +
                "          concat(t0.t1a, \"ji\")\n" +
                "        )\n" +
                "      ) \n" +
                "  ) t;";
        String plan = getFragmentPlan(sql);
        assertNotContains(plan, "DecodeNode");
    }

    @Test
    public void testProjectWithUnionEmptySet() throws Exception {
        String sql;
        String plan;
        sql = "select t1a from test_all_type group by t1a union all select v4 from t1 where false";
        plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  2:Project\n"
                + "  |  <slot 16> : DictDecode(17: t1a, [<place-holder>])"), plan);

        // COW Case
        sql = "SELECT 'all', 'allx' where 1 = 2 union all select distinct S_ADDRESS, S_ADDRESS from supplier;";
        plan = getFragmentPlan(sql);
        assertContains(plan, "  2:Project\n" +
                "  |  <slot 14> : 17: expr\n" +
                "  |  <slot 15> : DictDecode(16: S_ADDRESS, [<place-holder>])\n" +
                "  |  common expressions:\n" +
                "  |  <slot 17> : DictDecode(16: S_ADDRESS, [<place-holder>])");

        sql = "SELECT 'all', 'all', 'all', 'all' where 1 = 2 union all " +
                "select distinct S_ADDRESS, S_SUPPKEY + 1, S_SUPPKEY + 1, S_ADDRESS + 1 from supplier;";
        plan = getFragmentPlan(sql);
        assertContains(plan, "  3:Project\n"
                + "  |  <slot 20> : DictDecode(24: S_ADDRESS, [<place-holder>])\n"
                + "  |  <slot 21> : 25: cast\n"
                + "  |  <slot 22> : CAST(14: expr AS VARCHAR)\n"
                + "  |  <slot 23> : CAST(DictDecode(24: S_ADDRESS, [CAST(<place-holder> AS DOUBLE)]) + 1.0 AS VARCHAR)\n"
                + "  |  common expressions:\n"
                + "  |  <slot 25> : CAST(14: expr AS VARCHAR)\n"
                + "  |  \n"
                + "  2:AGGREGATE (update finalize)\n"
                + "  |  group by: 24: S_ADDRESS, 14: expr\n"
                + "  |  \n"
                + "  1:Project\n"
                + "  |  <slot 14> : CAST(6: S_SUPPKEY AS BIGINT) + 1\n"
                + "  |  <slot 24> : 24: S_ADDRESS");

    }

    @Test
    public void testCTEWithDecode() throws Exception {
        boolean cboCteReuse = connectContext.getSessionVariable().isCboCteReuse();
        boolean enablePipelineEngine = connectContext.getSessionVariable().isEnablePipelineEngine();
        double cboCTERuseRatio = connectContext.getSessionVariable().getCboCTERuseRatio();
        try {
            connectContext.getSessionVariable().setCboCteReuse(true);
            connectContext.getSessionVariable().setEnablePipelineEngine(true);
            connectContext.getSessionVariable().setCboCTERuseRatio(0);
            String sql = "with v1 as( select S_ADDRESS a, count(*) b from supplier group by S_ADDRESS) " +
                    "select x1.a, x1.b from v1 x1 join v1 x2 on x1.a=x2.a";
            String plan = getThriftPlan(sql);
            Assertions.assertTrue(
                    plan.contains("query_global_dicts:[TGlobalDict(columnId:28, strings:[6D 6F 63 6B], ids:[1]"));
        } finally {
            connectContext.getSessionVariable().setCboCteReuse(cboCteReuse);
            connectContext.getSessionVariable().setEnablePipelineEngine(enablePipelineEngine);
            connectContext.getSessionVariable().setCboCTERuseRatio(cboCTERuseRatio);
        }
    }

    @Test
    public void testMetaScan() throws Exception {
        String sql = "select max(v1), min(v1) from t0 [_META_]";
        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  0:MetaScan\n" +
                "     Table: t0\n" +
                "     <id 6> : max_v1\n" +
                "     <id 7> : min_v1"), plan);
        String thrift = getThriftPlan(sql);
        Assertions.assertTrue(thrift.contains("id_to_names:{6=max_v1, 7=min_v1}"));
    }

    @Test
    public void testMetaScan2() throws Exception {
        String sql = "select max(t1c), min(t1d), dict_merge(t1a, 255) from test_all_type [_META_]";
        String plan = getFragmentPlan(sql);

        Assertions.assertTrue(plan.contains("  0:MetaScan\n" +
                "     Table: test_all_type\n" +
                "     <id 16> : dict_merge_t1a\n" +
                "     <id 14> : max_t1c\n" +
                "     <id 15> : min_t1d"), plan);

        String thrift = getThriftPlan(sql);
        Assertions.assertTrue(thrift.contains("TFunctionName(function_name:dict_merge), " +
                "binary_type:BUILTIN, arg_types:[TTypeDesc(types:[TTypeNode(type:ARRAY), " +
                "TTypeNode(type:SCALAR, scalar_type:TScalarType(type:VARCHAR, len:-1))]), " +
                "TTypeDesc(types:[TTypeNode(type:SCALAR, scalar_type:TScalarType(type:INT))])]"));
    }

    @Test
    public void testMetaScan3() throws Exception {
        String sql = "select max(t1c), min(t1d), dict_merge(t1a, 255) from test_all_type [_META_]";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "1:AGGREGATE (update serialize)\n" +
                "  |  output: max(max_t1c), min(min_t1d), dict_merge(dict_merge_t1a, 255)\n" +
                "  |  group by: \n" +
                "  |  \n" +
                "  0:MetaScan\n" +
                "     Table: test_all_type\n" +
                "     <id 16> : dict_merge_t1a\n" +
                "     <id 14> : max_t1c\n" +
                "     <id 15> : min_t1d");
    }

    @Test
    public void testMetaScan4() throws Exception {
        String sql = "select sum(t1c), min(t1d), t1a from test_all_type [_META_]";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "2:AGGREGATE (update serialize)\n" +
                "  |  output: sum(3: t1c), min(4: t1d), any_value(1: t1a)\n" +
                "  |  group by: \n" +
                "  |  \n" +
                "  1:Project\n" +
                "  |  <slot 1> : t1a\n" +
                "  |  <slot 3> : t1c\n" +
                "  |  <slot 4> : t1d\n" +
                "  |  \n" +
                "  0:MetaScan\n" +
                "     Table: test_all_type");
        sql = "select sum(t1c) from test_all_type [_META_] group by t1a";
        plan = getFragmentPlan(sql);
        assertContains(plan, "2:AGGREGATE (update serialize)\n" +
                "  |  STREAMING\n" +
                "  |  output: sum(3: t1c)\n" +
                "  |  group by: 1: t1a\n" +
                "  |  \n" +
                "  1:Project\n" +
                "  |  <slot 1> : t1a\n" +
                "  |  <slot 3> : t1c\n" +
                "  |  \n" +
                "  0:MetaScan\n" +
                "     Table: test_all_type");
    }

    @Test
    public void testMetaScanException() throws Exception {
        String sql = "select dict_merge(t1a, 10000000000) from test_all_type [_META_]";
        try {
            getFragmentPlan(sql);
            Assertions.fail();
        } catch (SemanticException e) {
            assertContains(e.getMessage(), "The second parameter of DICT_MERGE must be a constant positive integer");
        }
        sql = "select dict_merge(t1a, -1) from test_all_type [_META_]";
        try {
            getFragmentPlan(sql);
            Assertions.fail();
        } catch (SemanticException e) {
            assertContains(e.getMessage(), "The second parameter of DICT_MERGE must be a constant positive integer");
        }

    }

    @Test
    public void testHasGlobalDictButNotFound() throws Exception {
        IDictManager dictManager = IDictManager.getInstance();

        new Expectations(dictManager) {
            {
                dictManager.hasGlobalDict((OlapTable) any, ColumnId.create("S_ADDRESS"), anyLong);
                result = true;
                dictManager.getGlobalDict(anyLong, ColumnId.create("S_ADDRESS"));
                result = Optional.empty();
            }
        };

        String sql = "select S_ADDRESS from supplier group by S_ADDRESS";
        // Check No Exception
        String plan = getFragmentPlan(sql);
        assertNotContains(plan, "DecodeNode");
    }

    @Test
    public void testExtractProject() throws Exception {
        String sql;
        String plan;

        sql = "select max(upper(S_ADDRESS)), min(upper(S_ADDRESS)), max(S_ADDRESS), sum(S_SUPPKEY + 1) from supplier";
        plan = getFragmentPlan(sql);
        assertContains(plan, "  2:AGGREGATE (update finalize)\n" +
                "  |  output: max(18: upper), min(18: upper), max(17: S_ADDRESS), sum(1: S_SUPPKEY), count(1: S_SUPPKEY)\n" +
                "  |  group by: \n" +
                "  |  \n" +
                "  1:Project\n" +
                "  |  <slot 1> : 1: S_SUPPKEY\n" +
                "  |  <slot 17> : 17: S_ADDRESS\n" +
                "  |  <slot 18> : DictDefine(17: S_ADDRESS, [upper(<place-holder>)])");
    }

    @Test
    public void testCompoundPredicate() throws Exception {
        String sql = "select count(*) from supplier group by S_ADDRESS having " +
                "if(S_ADDRESS > 'a' and S_ADDRESS < 'b', true, false)";
        String plan = getVerboseExplain(sql);
        assertContains(plan,
                "Predicates: DictDecode([10: S_ADDRESS, INT, false], [(<place-holder> > 'a') AND (<place-holder> < 'b')])");

        sql = "select count(*) from supplier group by S_ADDRESS having " +
                "if(not S_ADDRESS like '%a%' and S_ADDRESS < 'b', true, false)";
        plan = getVerboseExplain(sql);
        assertContains(plan,
                "DictDecode([10: S_ADDRESS, INT, false], [(NOT (<place-holder> LIKE '%a%')) AND (<place-holder> < 'b')])");
    }

    @Test
    public void testComplexScalarOperator_1() throws Exception {
        String sql = "select case when s_address = 'test' then 'a' " +
                "when s_phone = 'b' then 'b' " +
                "when coalesce(s_address, 'c') = 'c' then 'c' " +
                "else 'a' end from supplier; ";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "1:Project\n" +
                "  |  <slot 9> : CASE WHEN DictDecode(10: S_ADDRESS, [<place-holder> = 'test']) THEN 'a' WHEN 5: " +
                "S_PHONE = 'b' THEN 'b' WHEN DictDecode(10: S_ADDRESS, [coalesce(<place-holder>, 'c') = 'c']) THEN" +
                " 'c' ELSE 'a' END");

        sql = "select case when s_address = 'test' then 'a' " +
                "when s_phone = 'b' then 'b' " +
                "when upper(s_address) = 'c' then 'c' " +
                "else 'a' end from supplier; ";
        plan = getFragmentPlan(sql);
        assertContains(plan, "1:Project\n" +
                "  |  <slot 9> : CASE WHEN DictDecode(10: S_ADDRESS, [<place-holder> = 'test']) THEN 'a' " +
                "WHEN 5: S_PHONE = 'b' THEN 'b' " +
                "WHEN DictDecode(10: S_ADDRESS, [upper(<place-holder>) = 'c']) THEN 'c' " +
                "ELSE 'a' END\n" +
                "  |");
    }

    @Test
    public void testComplexScalarOperator_2() throws Exception {
        String sql = "select count(*) from supplier where s_phone = 'a' or coalesce(s_address, 'c') = 'c' " +
                "or s_address = 'address'";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "0:OlapScanNode\n" +
                "     TABLE: supplier\n" +
                "     PREAGGREGATION: ON\n" +
                "     PREDICATES: ((5: S_PHONE = 'a') OR (DictDecode(12: S_ADDRESS, [coalesce(<place-holder>, 'c') = " +
                "'c']))) OR (DictDecode(12: S_ADDRESS, [<place-holder> = 'address']))");

        sql = "select count(*) from supplier where s_phone = 'a' or upper(s_address) = 'c' " +
                "or s_address = 'address'";
        plan = getFragmentPlan(sql);
        assertContains(plan, "0:OlapScanNode\n" +
                "     TABLE: supplier\n" +
                "     PREAGGREGATION: ON\n" +
                "     PREDICATES: ((5: S_PHONE = 'a') OR (DictDecode(12: S_ADDRESS, [upper(<place-holder>) = 'c']))) " +
                "OR (DictDecode(12: S_ADDRESS, [<place-holder> = 'address']))");
    }

    @Test
    public void testAggWithProjection() throws Exception {
        String sql = "select cast(max(s_address) as date) from supplier";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "2:Project\n" +
                "  |  <slot 10> : DictDecode(12: max, [CAST(<place-holder> AS DATE)])\n" +
                "  |  \n" +
                "  1:AGGREGATE (update finalize)\n" +
                "  |  output: max(11: S_ADDRESS)\n" +
                "  |  group by: ");
    }

    @Test
    public void testJoinWithProjection() throws Exception {
        String sql = "select s_address, cast(t1.s_address as date), cast(t1.s_phone as date), upper(t1.s_address)," +
                " cast(t2.a as date), 123 from supplier t1 join (select max(s_address) a from supplier) t2 ";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "  5:Project\n"
                + "  |  output columns:\n"
                + "  |  18 <-> DictDecode([23: S_ADDRESS, INT, false], [cast(<place-holder> as DATE)])\n"
                + "  |  19 <-> cast([5: S_PHONE, CHAR, false] as DATE)\n"
                + "  |  20 <-> DictDecode([23: S_ADDRESS, INT, false], [upper[(<place-holder>); args: VARCHAR; result: VARCHAR;"
                + " args nullable: false; result nullable: true]])\n"
                + "  |  21 <-> DictDecode([25: max, INT, true], [cast(<place-holder> as DATE)])\n"
                + "  |  22 <-> 123\n"
                + "  |  23 <-> [23: S_ADDRESS, INT, false]");
        assertContains(plan, "Global Dict Exprs:\n" +
                "    25: DictDefine(24: S_ADDRESS, [<place-holder>])");
    }

    @Test
    public void testShuffleJoinProjection() throws Exception {
        String sql = "select MIN(a1), MAX(a2), MIN(concat(b1, '1')), MAX(concat(b2, '2')) from " +
                "(select upper(s_address) a1, s_address b1, S_SUPPKEY c1 from supplier) t1 " +
                "inner join[shuffle] " +
                "(select lower(s_address) a2, s_address b2, S_SUPPKEY c2 from supplier) t2 " +
                "on t1.c1 = t2.c2 " +
                "group by c1;";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "  Global Dict Exprs:\n" +
                "    34: DictDefine(25: S_ADDRESS, [upper(<place-holder>)])");
        assertContains(plan, "  Global Dict Exprs:\n" +
                "    27: DictDefine(26: S_ADDRESS, [lower(<place-holder>)])");

        // min/max over a derived dict are defined over that dict (they carry its codes), not folded
        // onto S_ADDRESS
        assertContains(plan, "  Global Dict Exprs:\n" +
                "    32: DictDefine(concat, [<place-holder>])\n" +
                "    33: DictDefine(concat, [<place-holder>])\n" +
                "    34: DictDefine(25: S_ADDRESS, [upper(<place-holder>)])\n" +
                "    27: DictDefine(26: S_ADDRESS, [lower(<place-holder>)])\n" +
                "    28: DictDefine(25: S_ADDRESS, [concat(<place-holder>, '1')])\n" +
                "    29: DictDefine(26: S_ADDRESS, [concat(<place-holder>, '2')])\n" +
                "    30: DictDefine(34: upper, [<place-holder>])\n" +
                "    31: DictDefine(27: lower, [<place-holder>])\n");
    }

    @Test
    public void testShuffleJoinProjection2() throws Exception {
        String sql = "select MIN(a1), MAX(a2), MIN(concat(b1, '1')) d1, MAX(concat(b2, '2')) d2 from " +
                "(select upper(s_address) a1, s_address b1, S_SUPPKEY c1 from supplier) t1 " +
                "inner join[shuffle] " +
                "(select lower(s_address) a2, s_address b2, S_SUPPKEY c2 from supplier) t2 " +
                "on t1.c1 = t2.c2 " +
                "where a1 = 'XX'" +
                "group by c1 " +
                "having d2 = 'X2';";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "  Global Dict Exprs:\n" +
                "    34: DictDefine(25: S_ADDRESS, [upper(<place-holder>)])");
        assertContains(plan, "  Global Dict Exprs:\n" +
                "    27: DictDefine(26: S_ADDRESS, [lower(<place-holder>)])");

        // min/max over a derived dict are defined over that dict (they carry its codes), not folded
        // onto S_ADDRESS
        assertContains(plan, "  Global Dict Exprs:\n" +
                "    32: DictDefine(concat, [<place-holder>])\n" +
                "    33: DictDefine(concat, [<place-holder>])\n" +
                "    34: DictDefine(25: S_ADDRESS, [upper(<place-holder>)])\n" +
                "    27: DictDefine(26: S_ADDRESS, [lower(<place-holder>)])\n" +
                "    28: DictDefine(25: S_ADDRESS, [concat(<place-holder>, '1')])\n" +
                "    29: DictDefine(26: S_ADDRESS, [concat(<place-holder>, '2')])\n" +
                "    30: DictDefine(34: upper, [<place-holder>])\n" +
                "    31: DictDefine(27: lower, [<place-holder>])\n");
    }

    @Test
    public void testTopNWithProjection() throws Exception {
        String sql =
                "select t2.s_address, cast(t1.a as date), concat(t1.b, '') from (select max(s_address) a, min(s_phone) b " +
                        "from supplier group by s_address) t1 join (select s_address from supplier) t2 order by t1.a";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  10:Decode\n" +
                "  |  <dict id 22> : <string id 13>\n" +
                "  |  \n" +
                "  9:Project\n" +
                "  |  <slot 19> : 19: cast\n" +
                "  |  <slot 20> : 20: concat\n" +
                "  |  <slot 22> : 22: S_ADDRESS\n" +
                "  |  \n" +
                "  8:MERGING-EXCHANGE");
    }

    @Test
    public void testLogicalProperty() throws Exception {
        String sql = "select cast(max(s_address) as date) from supplier where s_suppkey = 1 group by S_PHONE";
        ExecPlan execPlan = getExecPlan(sql);
        OlapScanNode olapScanNode = (OlapScanNode) execPlan.getScanNodes().get(0);
        Assertions.assertEquals(0, olapScanNode.getBucketExprs().size());

        String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
        assertContains(plan, "3:Project\n" +
                "  |  <slot 10> : DictDecode(12: max, [CAST(<place-holder> AS DATE)])\n" +
                "  |  \n" +
                "  2:AGGREGATE (update finalize)\n" +
                "  |  output: max(11: S_ADDRESS)\n" +
                "  |  group by: 5: S_PHONE");
    }

    @Test
    public void testLowCardForLimit() throws Exception {
        String sql = "SELECT * from (SELECT t_a_0.`S_ADDRESS` AS f_ax_0, t_a_0.`S_ADDRESS` AS f_ax_1 FROM " +
                "(select * from (select * from supplier limit 20000) b) t_a_0) t_a_1 ORDER BY t_a_1.f_ax_0 desc LIMIT 0,20;";

        String plan = getFragmentPlan(sql);
        assertContains(plan, "3:Decode\n" +
                "  |  <dict id 9> : <string id 3>\n" +
                "  |  \n" +
                "  2:TOP-N\n" +
                "  |  order by: <slot 9> 9: S_ADDRESS DESC\n" +
                "  |  offset: 0\n" +
                "  |  limit: 20");

    }

    @Test
    public void testProjectAggregate() throws Exception {
        String sql = "SELECT /*+SET_VAR(enable_eliminate_agg=false)*/ DISTINCT x1, x2 from (" +
                "   SELECT lower(t_a_0.`c`) AS x1, t_a_0.`c` AS x2 " +
                "   FROM (select distinct upper(S_ADDRESS) c from supplier) t_a_0) t_a_1;";

        String plan = getVerboseExplain(sql);
        // lower() over the derived upper() dict stays over that dict instead of being folded onto
        // S_ADDRESS as lower(upper(...)): the fragment above the exchange evaluates it on upper's codes
        assertContains(plan, "Global Dict Exprs:\n" +
                "    12: DictDefine(11: S_ADDRESS, [upper(<place-holder>)])\n" +
                "    13: DictDefine(12: upper, [lower(<place-holder>)])");
        assertNotContains(plan, "lower(upper(");
    }

    @Test
    public void testNeedDecode_1() throws Exception {
        String sql = "with cte_1 as (\n" +
                "    select\n" +
                "        t0.P_NAME as a,\n" +
                "        t0.P_BRAND as b,\n" +
                "        t1.s_name as c,\n" +
                "        t1.s_address as d,\n" +
                "        t1.s_address as e,\n" +
                "        t1.s_nationkey as f\n" +
                "    from\n" +
                "        part_v2 t0\n" +
                "        left join supplier_nullable t1 on t0.P_SIZE > t1.s_suppkey\n" +
                ")\n" +
                "select\n" +
                "    cte_1.b,\n" +
                "    if(\n" +
                "        cte_1.d in ('hz', 'bj'),\n" +
                "        cte_1.b,\n" +
                "        if (cte_1.e in ('hz'), 1035, cte_1.f)\n" +
                "    ),\n" +
                "    count(distinct if(cte_1.c = '', cte_1.e, null))\n" +
                "from\n" +
                "    cte_1\n" +
                "group by\n" +
                "    cte_1.b,\n" +
                "    if(\n" +
                "        cte_1.d in ('hz', 'bj'),\n" +
                "        cte_1.b,\n" +
                "        if (cte_1.e in ('hz'), 1035, cte_1.f)\n" +
                "    );";

        String plan = getFragmentPlan(sql);
        assertContains(plan, "  5:Project\n" +
                "  |  <slot 19> : if(DictDecode(22: S_ADDRESS, [<place-holder> IN ('hz', 'bj')]), " +
                "DictDecode(23: P_BRAND, [<place-holder>]), CAST(if(DictDecode(22: S_ADDRESS, [<place-holder> = 'hz']), " +
                "1035, 14: S_NATIONKEY) AS VARCHAR))\n" +
                "  |  <slot 20> : if(12: S_NAME = '', DictDecode(22: S_ADDRESS, [<place-holder>]), NULL)\n" +
                "  |  <slot 23> : 23: P_BRAND");
    }

    @Test
    public void testNeedDecode_2() throws Exception {
        String sql = "with cte_1 as (\n" +
                "    select\n" +
                "        t0.P_NAME as a,\n" +
                "        t0.P_BRAND as b,\n" +
                "        t1.s_name as c,\n" +
                "        t1.s_address as d,\n" +
                "        t1.s_address as e,\n" +
                "        t1.s_nationkey as f\n" +
                "    from\n" +
                "        part_v2 t0\n" +
                "        left join supplier_nullable t1 on t0.P_SIZE > t1.s_suppkey\n" +
                ")\n" +
                "select\n" +
                "    if(\n" +
                "        cte_1.d in ('hz', 'bj'),\n" +
                "        cte_1.b,\n" +
                "        if (cte_1.e in ('hz'), 1035, cte_1.f)\n" +
                "    ),\n" +
                "    count(distinct if(cte_1.c = '', cte_1.e, null))\n" +
                "from\n" +
                "    cte_1\n" +
                "group by\n" +
                "    if(\n" +
                "        cte_1.d in ('hz', 'bj'),\n" +
                "        cte_1.b,\n" +
                "        if (cte_1.e in ('hz'), 1035, cte_1.f)\n" +
                "    );";

        String plan = getFragmentPlan(sql);
        assertContains(plan, "  5:Project\n" +
                "  |  <slot 19> : if(DictDecode(22: S_ADDRESS, [<place-holder> IN ('hz', 'bj')]), " +
                "DictDecode(23: P_BRAND, [<place-holder>]), CAST(if(DictDecode(22: S_ADDRESS, [<place-holder> = 'hz']), " +
                "1035, 14: S_NATIONKEY) AS VARCHAR))\n" +
                "  |  <slot 20> : if(12: S_NAME = '', DictDecode(22: S_ADDRESS, [<place-holder>]), NULL)");
    }

    @Test
    public void testProjectionRewrite() throws Exception {
        String sql = "SELECT '2023-03-26' D_DATE, c_user, concat(C_NODEVALUE, '-', C_BROKERNAME) AS C_NAME, c_dept, " +
                "c_par, '人', '1', '规', '1', 'KPI1' C_KPICODE, round(sum(if(c_par='01', F_ASSET_zb, F_ASSET))/100000000, 5) " +
                "F_CURRENTDATA FROM low_card_t1 WHERE c_par IN ( '02', '01' ) AND D_DATE='2023-03-26' " +
                "GROUP BY C_BROKERNAME, c_dept, c_par, c_user, C_NODEVALUE " +
                "union all " +
                "SELECT '2023-03-26' D_DATE, c_mr AS C_CODE, CASE WHEN c_mr = '01' THEN '部' ELSE '户部' END C_NAME, " +
                "c_mr c_dept, c_mr c_par, '门' AS C_ROLE, '3' AS F_ROLERANK, '入' AS C_KPITYPE, '2' AS F_KPIRANK, " +
                "'KPI2' C_KPICODE, ifnull(ROUND(SUM(fee_zb)/100000000, 5), 0) AS F_CURRENTDATA FROM low_card_t2 " +
                "WHERE c_mr IN ('02', '03') AND D_DATE>concat(year(str_to_date('2023-03-26', '%Y-%m-%d'))-1, '1231') " +
                "AND d_date<='2023-03-26' GROUP BY c_mr;";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "RESULT SINK\n" +
                "\n" +
                "  14:Decode\n" +
                "  |  <dict id 65> : <string id 40>\n" +
                "  |  <dict id 66> : <string id 42>\n" +
                "  |  <dict id 67> : <string id 43>\n" +
                "  |  <dict id 56> : <string id 48>\n" +
                "  |  <dict id 57> : <string id 39>\n" +
                "  |  <dict id 58> : <string id 44>\n" +
                "  |  <dict id 59> : <string id 45>\n" +
                "  |  <dict id 60> : <string id 46>\n" +
                "  |  <dict id 61> : <string id 47>\n" +
                "  |  \n" +
                "  0:UNION\n" +
                "  |  \n" +
                "  |----13:Project\n" +
                "  |    |  <slot 29> : 29: case\n" +
                "  |    |  <slot 35> : 35: ifnull\n" +
                "  |    |  <slot 62> : 62: cast\n" +
                "  |    |  <slot 63> : 63: cast\n" +
                "  |    |  <slot 64> : 64: cast\n" +
                "  |    |  <slot 75> : 1\n" +
                "  |    |  <slot 76> : 2\n" +
                "  |    |  <slot 77> : 2\n" +
                "  |    |  <slot 78> : 1\n" +
                "  |    |  <slot 79> : 2\n" +
                "  |    |  <slot 80> : 2\n" +
                "  |    |  \n" +
                "  |    12:Decode\n" +
                "  |    |  <dict id 68> : <string id 29>\n" +
                "  |    |  \n" +
                "  |    11:EXCHANGE\n" +
                "  |    \n" +
                "  6:Project\n" +
                "  |  <slot 15> : 15: concat\n" +
                "  |  <slot 21> : 21: round\n" +
                "  |  <slot 50> : 50: c_user\n" +
                "  |  <slot 51> : 51: c_dept\n" +
                "  |  <slot 52> : 52: c_par\n" +
                "  |  <slot 69> : 1\n" +
                "  |  <slot 70> : 1\n" +
                "  |  <slot 71> : 1\n" +
                "  |  <slot 72> : 2\n" +
                "  |  <slot 73> : 1\n" +
                "  |  <slot 74> : 1\n" +
                "  |  \n" +
                "  5:EXCHANGE");
    }

    @Test
    public void testShuffleJoinOn() throws Exception {
        String sql = "select * from " +
                "(select upper(P_NAME) u1, max(P_MFGR) from part_v2 group by u1) t1 " +
                "inner join[shuffle] " +
                "(select s_address l1, s_suppkey from supplier) t2 " +
                "on u1 = l1";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  7:Decode\n" +
                "  |  <dict id 22> : <string id 12>\n" +
                "  |  \n" +
                "  6:HASH JOIN\n" +
                "  |  join op: INNER JOIN (PARTITIONED)\n" +
                "  |  colocate: false, reason: \n" +
                "  |  equal join conjunct: 11: upper = 15: S_ADDRESS");
    }

    @Test
    public void testShuffleJoinOn2() throws Exception {
        String sql = "select * from (select * from " +
                "(select upper(P_NAME) u1, max(P_MFGR) from part_v2 group by u1) t1 " +
                "inner join[shuffle] " +
                "(select s_address l1, s_suppkey from supplier where s_address = 'BJ') t2 " +
                "on u1 = l1 " +
                "order by t2.s_suppkey limit 100) tt " +
                "where l1 = 'BJ'";
        String plan = getFragmentPlan(sql);
        // TODO: rewrite physical operator
        assertContains(plan, "  10:Decode\n" +
                "  |  <dict id 22> : <string id 12>");
    }

    @Test
    public void testDuplicateSortWindow() throws Exception {
        String sql = "SELECT S_ADDRESS, S_COMMENT, S_PHONE, " +
                "first_value(S_PHONE) OVER(ORDER BY S_ADDRESS, S_COMMENT rows between 1 preceding and 1 following) " +
                "FROM supplier " +
                "ORDER BY S_ADDRESS, S_COMMENT;\n";

        String plan = getVerboseExplain(sql);
        assertContains(plan, "  6:Decode\n" +
                "  |  <dict id 10> : <string id 3>\n" +
                "  |  <dict id 11> : <string id 7>");
        assertContains(plan, "  3:ANALYTIC\n" +
                "  |  functions: [, first_value[([5: S_PHONE, VARCHAR, false]); " +
                "args: VARCHAR; result: VARCHAR; args nullable: false; result nullable: true], ]\n" +
                "  |  order by: [10: S_ADDRESS, INT, false] ASC, [11: S_COMMENT, INT, false] ASC\n" +
                "  |  window: ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING");
    }

    @Test
    public void testCountDistinctPos() throws Exception {
        try {
            connectContext.getSessionVariable().setNewPlanerAggStage(3);
            String sql = "select count(distinct S_COMMENT), MAX(S_ADDRESS), MIN(S_NAME) from supplier";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "count(13: S_COMMENT), max(14: max), min(11: min)");
        } finally {
            connectContext.getSessionVariable().setNewPlanerAggStage(0);
        }
    }

    @Test
    public void testDateDiff() throws Exception {
        String sql = "select date_diff(S_COMMENT, '2017-02-28', S_ADDRESS), S_COMMENT, S_ADDRESS " +
                "from supplier order by S_COMMENT, S_ADDRESS";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "date_diff(DictDecode(11: S_COMMENT, [<place-holder>]), " +
                "'2017-02-28 00:00:00', " +
                "DictDecode(10: S_ADDRESS, [CAST(<place-holder> AS DATETIME)]))");
    }

    @Test
    public void testJoinShuffle() throws Exception {
        String sql = "select S_ADDRESS, S_COMMENT from supplier join[shuffle] " +
                " low_card_t2 on S_ADDRESS = c_new where S_ADDRESS in ('a', 'b')";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "  7:Decode\n" +
                "  |  <dict id 15> : <string id 7>\n" +
                "  |  cardinality: 1");
        assertContains(plan, "  1:EXCHANGE\n" +
                "     distribution type: SHUFFLE\n" +
                "     partition exprs: [3: S_ADDRESS, VARCHAR, false]\n" +
                "     cardinality: 1");
    }

    @Test
    public void testArrayFnSameStringFnReserve() throws Exception {
        String sql = "SELECT MAX(x1), MAX(y1) FROM (" +
                "   SELECT REVERSE(S_ADDRESS) x1, CONCAT(S_COMMENT, '1') y1, S_SUPPKEY FROM supplier_nullable) x " +
                "GROUP BY S_SUPPKEY ";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "17: DictDefine(REVERSE, [<place-holder>])");
        assertContains(plan, "15: DictDefine(13: S_ADDRESS, [reverse(<place-holder>)])");
    }

    @Test
    public void testTempPartition() throws Exception {
        FeConstants.unitTestView = false;
        try {
            String sql = "ALTER TABLE lineitem_partition ADD TEMPORARY PARTITION px VALUES [('1998-01-01'), ('1999-01-01'));";
            starRocksAssert.alterTable(sql);
            sql = "select distinct L_COMMENT from lineitem_partition TEMPORARY PARTITION(px)";
            String plan = getFragmentPlan(sql);
            assertNotContains(plan, "dict_col");
        } finally {
            FeConstants.unitTestView = true;
        }
    }

    @Test
    public void testExistRequiredDistribution() throws Exception {
        String sql = "select coalesce(l.S_ADDRESS,l.S_NATIONKEY) from supplier l join supplier r on l.s_suppkey = r.s_suppkey";
        ExecPlan execPlan = getExecPlan(sql);
        Assertions.assertTrue(execPlan.getOptExpression(3).isExistRequiredDistribution(),
                "joinNode is in the same fragment with a table contains global dict, " +
                        "we cannot change its distribution");
        Assertions.assertTrue(execPlan.getOptExpression(0).isExistRequiredDistribution(),
                "table contains global dict, we cannot change its distribution");

        Assertions.assertFalse(execPlan.getOptExpression(1).isExistRequiredDistribution(),
                "table doesn't contain global dict, we can change its distribution");
    }

    @Test
    public void testShortCircuitQuery() throws Exception {
        connectContext.getSessionVariable().setEnableShortCircuit(true);
        String sql = "select * from low_card_t2 where d_date='20160404' and c_mr = '12'";
        final String plan = getFragmentPlan(sql);
        assertContains(plan, "Short Circuit Scan: true");
    }

    @Test
    public void testAggregateWithUnion() throws Exception {
        try {
            connectContext.getSessionVariable().setNewPlanerAggStage(2);
            String sql = "SELECT *\n" +
                    "FROM (\n" +
                    "        SELECT DISTINCT concat(S_ADDRESS, 'a'), S_NAME, S_NATIONKEY\n" +
                    "        FROM supplier\n" +
                    "    ) t1\n" +
                    "UNION ALL\n" +
                    "SELECT *\n" +
                    "FROM (" +
                    "        SELECT * \n" +
                    "        from (select P_NAME, P_MFGR, COUNT(P_BRAND) \n" +
                    "        FROM part_v2 \n" +
                    "        GROUP BY concat(P_TYPE, 'b') ) xxx\n" +
                    "\n) t2;";
            String plan = getThriftPlan(sql);
            assertContains(plan, "TPlanFragment");
        } finally {
            connectContext.getSessionVariable().setNewPlanerAggStage(0);
        }
    }

    @Test
    public void testMultiDistinctCount() throws Exception {
        connectContext.getSessionVariable().setNewPlanerAggStage(4);
        String sql = "select multi_distinct_count(S_ADDRESS), count(distinct S_NATIONKEY) from supplier";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "  1:AGGREGATE (update serialize)\n" +
                "  |  STREAMING\n" +
                "  |  aggregate: multi_distinct_count[([11: S_ADDRESS, INT, false]); args: INT; result: VARBINARY; " +
                "args nullable: false; result nullable: false]\n" +
                "  |  group by: [4: S_NATIONKEY, INT, false]\n" +
                "  |  cardinality: 1");

        assertContains(plan, "  4:AGGREGATE (update serialize)\n" +
                "  |  aggregate: multi_distinct_count[([9: multi_distinct_count, BIGINT, false]); " +
                "args: INT; result: VARBINARY; " +
                "args nullable: true; result nullable: false], count[([4: S_NATIONKEY, INT, false]); " +
                "args: INT; result: BIGINT; " +
                "args nullable: false; result nullable: false]\n" +
                "  |  cardinality: 1\n" +
                "  |  \n" +
                "  3:AGGREGATE (merge serialize)\n" +
                "  |  aggregate: multi_distinct_count[([9: multi_distinct_count, VARBINARY, false]); " +
                "args: INT; result: BIGINT; " +
                "args nullable: true; result nullable: false]\n" +
                "  |  group by: [4: S_NATIONKEY, INT, false]\n" +
                "  |  cardinality: 1");
        assertContains(plan, "  6:AGGREGATE (merge finalize)\n" +
                "  |  aggregate: multi_distinct_count[([9: multi_distinct_count, VARBINARY, false]); " +
                "args: INT; result: BIGINT; " +
                "args nullable: true; result nullable: false], count[([10: count, BIGINT, false]); " +
                "args: INT; result: BIGINT; " +
                "args nullable: true; result nullable: false]\n" +
                "  |  cardinality: 1");
    }

    @Test
    public void testWindowFunction() throws Exception {
        String sql = "SELECT\n" +
                "    t.S_ADDRESS,\n" +
                "    t.min_date_create\n" +
                "FROM\n" +
                "    (\n" +
                "        SELECT\n" +
                "            tt.S_ADDRESS,\n" +
                "            MIN(tt.S_ADDRESS) OVER (PARTITION BY tt.S_ADDRESS) AS min_date_create,\n" +
                "            ROW_NUMBER () OVER (\n" +
                "                PARTITION BY tt.S_ADDRESS\n" +
                "                ORDER BY\n" +
                "                    tt.S_ADDRESS\n" +
                "            ) AS row_num\n" +
                "        FROM\n" +
                "            supplier tt\n" +
                "    ) t\n" +
                "WHERE\n" +
                "    t.row_num = 1;";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "  7:SELECT\n" +
                "  |  predicates: 10: row_number() = 1\n" +
                "  |  cardinality: 1\n" +
                "  |  \n" +
                "  6:ANALYTIC\n" +
                "  |  functions: [, row_number[(); args: ; result: BIGINT; args nullable: false; result nullable: true], ]\n" +
                "  |  partition by: [12: S_ADDRESS, INT, false]\n" +
                "  |  order by: [12: S_ADDRESS, INT, false] ASC\n" +
                "  |  window: ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW\n" +
                "  |  cardinality: 1");
        assertContains(plan, "  9:Decode\n" +
                "  |  <dict id 12> : <string id 3>\n" +
                "  |  <dict id 13> : <string id 9>");
    }

    @Test
    public void testMinWithPartialTopN() throws Exception {
        assertStringAggregateWithPartialTopN("min");
    }

    @Test
    public void testMaxWithPartialTopN() throws Exception {
        assertStringAggregateWithPartialTopN("max");
    }

    private void assertStringAggregateWithPartialTopN(String aggregate) throws Exception {
        int previousAggStage = connectContext.getSessionVariable().getNewPlannerAggStage();
        long previousTopNLimit = connectContext.getSessionVariable().getCboPushDownTopNLimit();
        int previousTopNMode = connectContext.getSessionVariable().getTopNPushDownAggMode();
        StatisticStorage previousStorage = connectContext.getGlobalStateMgr().getStatisticStorage();
        boolean previousRunningUnitTest = FeConstants.runningUnitTest;
        try {
            FeConstants.runningUnitTest = true;
            connectContext.getSessionVariable().setNewPlanerAggStage(2);
            connectContext.getSessionVariable().setCboPushDownTopNLimit(1000);
            connectContext.getSessionVariable().setEnablePreAggTopNPushDown(0);
            CachedStatisticStorage storage = new CachedStatisticStorage();
            connectContext.getGlobalStateMgr().setStatisticStorage(storage);
            for (boolean nullable : List.of(false, true)) {
                String tableName = "dict_aggregate_topn";
                starRocksAssert.withTable("CREATE TABLE " + tableName + " (k BIGINT, v VARCHAR(100) " +
                        (nullable ? "NULL" : "NOT NULL") + ") DUPLICATE KEY(k) " +
                        "DISTRIBUTED BY HASH(k) BUCKETS 2 PROPERTIES (\"replication_num\"=\"1\")");
                try {
                    OlapTable table = getOlapTable(tableName);
                    setTableStatistics(table, 10000);
                    storage.addColumnStatistic(table, "k", ColumnStatistic.builder().setMinValue(0).setMaxValue(999)
                            .setNullsFraction(0).setAverageRowSize(8).setDistinctValuesCount(1000).build());
                    storage.addColumnStatistic(table, "v", ColumnStatistic.builder().setNullsFraction(nullable ? 0.1 : 0)
                            .setAverageRowSize(3).setDistinctValuesCount(2).build());
                    String sql = "SELECT k, " + aggregate + "(v) FROM " + tableName +
                            " GROUP BY k ORDER BY k LIMIT 50";
                    String plan = getVerboseExplain(sql);
                    assertContains(plan, "dict_col=v", "AGGREGATE (update serialize)", "AGGREGATE (merge finalize)");
                    int localTopN = plan.lastIndexOf("TOP-N");
                    int localAggregate = plan.indexOf("AGGREGATE (update serialize)");
                    Assertions.assertTrue(localTopN > plan.indexOf("TOP-N"), plan);
                    Assertions.assertTrue(localTopN < localAggregate, plan);
                } finally {
                    starRocksAssert.dropTable(tableName);
                }
            }
        } finally {
            FeConstants.runningUnitTest = previousRunningUnitTest;
            connectContext.getGlobalStateMgr().setStatisticStorage(previousStorage);
            connectContext.getSessionVariable().setNewPlanerAggStage(previousAggStage);
            connectContext.getSessionVariable().setCboPushDownTopNLimit(previousTopNLimit);
            connectContext.getSessionVariable().setEnablePreAggTopNPushDown(previousTopNMode);
        }
    }

    @Test
    public void testPartitionTopNChildProjectKeepsLowCardinalityPartitionColumns() throws Exception {
        boolean enablePipelineEngine = connectContext.getSessionVariable().isEnablePipelineEngine();
        starRocksAssert.withTable("CREATE TABLE `wat_topn_basic` (\n" +
                "  `id` bigint NOT NULL,\n" +
                "  `fab` varchar(64),\n" +
                "  `product_id` varchar(128),\n" +
                "  `lot_id` varchar(128),\n" +
                "  `item_list_id` bigint,\n" +
                "  `test_program` varchar(1024),\n" +
                "  `lot_metrology_start_time` datetime,\n" +
                "  `status` varchar(8),\n" +
                "  `limit_filename` varchar(256),\n" +
                "  `limit_version` bigint\n" +
                ") ENGINE=OLAP DUPLICATE KEY(`id`) DISTRIBUTED BY HASH(`id`) BUCKETS 16\n" +
                "PROPERTIES (\"replication_num\" = \"1\")");
        starRocksAssert.withTable("CREATE TABLE `wat_topn_wafer` (\n" +
                "  `basic_id` bigint,\n" +
                "  `status` varchar(8),\n" +
                "  `wafer_id` varchar(128)\n" +
                ") ENGINE=OLAP DUPLICATE KEY(`basic_id`) DISTRIBUTED BY HASH(`basic_id`) BUCKETS 16\n" +
                "PROPERTIES (\"replication_num\" = \"1\")");
        starRocksAssert.withTable("CREATE TABLE `wat_topn_item_param` (\n" +
                "  `status` varchar(8),\n" +
                "  `item_list_id` bigint,\n" +
                "  `test_program` varchar(1024),\n" +
                "  `limit_filename` varchar(128),\n" +
                "  `limit_version` bigint,\n" +
                "  `item_number` varchar(128),\n" +
                "  `item_name` varchar(2048),\n" +
                "  `item_unit` varchar(128)\n" +
                ") ENGINE=OLAP DUPLICATE KEY(`status`, `item_list_id`) DISTRIBUTED BY HASH(`item_list_id`) BUCKETS 16\n" +
                "PROPERTIES (\"replication_num\" = \"1\")");
        starRocksAssert.withTable("CREATE TABLE `wat_topn_mapping` (\n" +
                "  `item_name` varchar(2048),\n" +
                "  `product_id` varchar(128),\n" +
                "  `status` varchar(8),\n" +
                "  `station` varchar(32),\n" +
                "  `mapping_item_name` varchar(2048)\n" +
                ") ENGINE=OLAP DUPLICATE KEY(`item_name`, `product_id`) DISTRIBUTED BY HASH(`product_id`) BUCKETS 16\n" +
                "PROPERTIES (\"replication_num\" = \"1\")");

        try {
            connectContext.getSessionVariable().setEnablePipelineEngine(true);
            String sql = "SELECT item_parameter.lot_id, item_parameter.item_number, item_parameter.limit_filename,\n" +
                    "       item_parameter.mapping_item_name, item_parameter.limit_version, item_parameter.item_unit,\n" +
                    "       item_parameter.product_id, item_parameter.test_program, item_parameter.item_name,\n" +
                    "       item_parameter.itemParamMatch\n" +
                    "FROM (\n" +
                    "  SELECT t.product_id, t.lot_id, t.test_program,\n" +
                    "    t6.item_number, t6.item_name, t6.limit_filename, t6.limit_version,\n" +
                    "    ifnull(t6.item_unit, ' ') AS item_unit,\n" +
                    "    t7.mapping_item_name,\n" +
                    "    t6.item_number AS itemParamMatch,\n" +
                    "    ROW_NUMBER() OVER (\n" +
                    "      PARTITION BY t.product_id, t.lot_id, t.test_program, t6.item_name,\n" +
                    "        t6.item_number, t7.mapping_item_name, t6.limit_filename, t6.limit_version\n" +
                    "      ORDER BY t.product_id, t.lot_id, t.test_program, t6.item_name, t7.mapping_item_name\n" +
                    "    ) AS row_num\n" +
                    "  FROM (\n" +
                    "    SELECT tt.fab, tt.product_id, tt.lot_id, tt.item_list_id,\n" +
                    "      tt.test_program, tt.limit_filename, tt.limit_version\n" +
                    "    FROM (\n" +
                    "      SELECT t.fab, t.product_id, t.lot_id, t.item_list_id,\n" +
                    "        t.test_program, t.limit_filename, t.limit_version,\n" +
                    "        ROW_NUMBER() OVER (\n" +
                    "          PARTITION BY t.fab, t.lot_id, t.test_program, b.wafer_id\n" +
                    "          ORDER BY t.lot_metrology_start_time\n" +
                    "        ) AS row_num\n" +
                    "      FROM wat_topn_basic t\n" +
                    "      JOIN wat_topn_wafer b ON t.id = b.basic_id AND b.status = '1'\n" +
                    "      WHERE t.status = '1'\n" +
                    "        AND t.product_id = 'ES0008AA'\n" +
                    "        AND t.test_program = 'RFsample_ES0008AA'\n" +
                    "        AND t.lot_id = 'AP59051'\n" +
                    "        AND t.limit_filename = 'ES0008AA_RFsample_ES0008AA.lim'\n" +
                    "        AND b.wafer_id = 'AP59051_09'\n" +
                    "    ) tt\n" +
                    "    WHERE tt.row_num = 1\n" +
                    "  ) t\n" +
                    "  JOIN wat_topn_item_param t6 ON t6.status = '1'\n" +
                    "    AND t.item_list_id = t6.item_list_id\n" +
                    "    AND t.test_program = t6.test_program\n" +
                    "    AND t.limit_filename = t6.limit_filename\n" +
                    "    AND t.limit_version = t6.limit_version\n" +
                    "  LEFT JOIN wat_topn_mapping t7 ON t6.item_name = t7.item_name\n" +
                    "    AND t7.product_id = t.product_id\n" +
                    "    AND t7.status = '1'\n" +
                    "    AND t7.station = 'WAT'\n" +
                    "  WHERE t6.test_program = 'RFsample_ES0008AA'\n" +
                    "    AND t6.limit_filename = 'ES0008AA_RFsample_ES0008AA.lim'\n" +
                    "    AND t6.item_number = 'R54'\n" +
                    "    AND ifnull(t6.item_name, t6.item_number) = 'RFdie_STRM04_STRM04_RF_S11_Zp_i'\n" +
                    ") item_parameter\n" +
                    "WHERE item_parameter.row_num = 1";
            String plan = getCostExplain(sql);
            assertContains(plan, "PARTITION-TOP-N", "Decode");
            Assertions.assertEquals(2, plan.split("PARTITION-TOP-N", -1).length - 1, plan);
            assertContains(plan, "  24:PARTITION-TOP-N\n" +
                    "  |  partition by: [37: product_id, INT, true] , [38: lot_id, INT, true] , " +
                    "[39: test_program, INT, true] , [34: item_name, INT, true] , " +
                    "[33: item_number, INT, true] , [48: mapping_item_name, INT, true] , " +
                    "[32: limit_filename, INT, true] , [19: limit_version, BIGINT, true]",
                    "  23:Project\n" +
                            "  |  output columns:\n" +
                            "  |  19 <-> [19: limit_version, BIGINT, true]\n" +
                            "  |  32 <-> [32: limit_filename, INT, true]\n" +
                            "  |  33 <-> [33: item_number, INT, true]\n" +
                            "  |  34 <-> [34: item_name, INT, true]\n" +
                            "  |  35 <-> [35: item_unit, INT, true]\n" +
                            "  |  37 <-> [37: product_id, INT, true]\n" +
                            "  |  38 <-> [38: lot_id, INT, true]\n" +
                            "  |  39 <-> [39: test_program, INT, true]\n" +
                            "  |  48 <-> [48: mapping_item_name, INT, true]",
                    "  10:PARTITION-TOP-N\n" +
                            "  |  partition by: [36: fab, INT, true] , [38: lot_id, INT, true] , " +
                            "[39: test_program, INT, true] , [43: wafer_id, INT, true]",
                    "  9:Project\n" +
                            "  |  output columns:\n" +
                            "  |  5 <-> [5: item_list_id, BIGINT, true]\n" +
                            "  |  7 <-> [7: lot_metrology_start_time, DATETIME, true]\n" +
                            "  |  10 <-> [10: limit_version, BIGINT, true]\n" +
                            "  |  36 <-> [36: fab, INT, true]\n" +
                            "  |  37 <-> [37: product_id, INT, true]\n" +
                            "  |  38 <-> [38: lot_id, INT, true]\n" +
                            "  |  39 <-> [39: test_program, INT, true]\n" +
                            "  |  41 <-> [41: limit_filename, INT, true]\n" +
                            "  |  43 <-> [43: wafer_id, INT, true]");
        } finally {
            connectContext.getSessionVariable().setEnablePipelineEngine(enablePipelineEngine);
        }
    }

    @Test
    public void testPartitionTopNPartitionByDecodedColumnKeepsStringRef() throws Exception {
        boolean enablePipelineEngine = connectContext.getSessionVariable().isEnablePipelineEngine();
        starRocksAssert.withTable("CREATE TABLE `topn_decoded_fact` (\n" +
                "  `id` bigint NOT NULL,\n" +
                "  `pid` bigint,\n" +
                "  `s` varchar(128),\n" +
                "  `ts` datetime\n" +
                ") ENGINE=OLAP DUPLICATE KEY(`id`) DISTRIBUTED BY HASH(`id`) BUCKETS 16\n" +
                "PROPERTIES (\"replication_num\" = \"1\")");
        starRocksAssert.withTable("CREATE TABLE `topn_decoded_map` (\n" +
                "  `id` bigint NOT NULL,\n" +
                "  `pid` bigint,\n" +
                "  `m` varchar(128)\n" +
                ") ENGINE=OLAP DUPLICATE KEY(`id`) DISTRIBUTED BY HASH(`id`) BUCKETS 16\n" +
                "PROPERTIES (\"replication_num\" = \"1\")");
        try {
            connectContext.getSessionVariable().setEnablePipelineEngine(true);
            // The inner window consumes `s` in dict form, so its Decode sits below the join.
            // The outer ranking-window filter becomes a PARTITION-TOP-N above the join whose
            // partition-by column must keep the string ref of `s` — rewriting it to the dict
            // ref would reference a slot already pruned below (slot_id not found on BE).
            String sql = "SELECT m, rn FROM (\n" +
                    "  SELECT t.s, r.m,\n" +
                    "         row_number() over (partition by t.s order by t.s) rn\n" +
                    "  FROM (\n" +
                    "    SELECT pid, s FROM (\n" +
                    "      SELECT pid, s, row_number() over (partition by s order by ts) rn2\n" +
                    "      FROM topn_decoded_fact\n" +
                    "    ) x WHERE rn2 = 1\n" +
                    "  ) t\n" +
                    "  LEFT JOIN topn_decoded_map r ON r.pid = t.pid\n" +
                    ") y WHERE rn = 1";
            String plan = getVerboseExplain(sql);
            Assertions.assertEquals(2, plan.split("PARTITION-TOP-N", -1).length - 1, plan);
            // `s` keeps its dict form through the join up to the outer window, so both
            // PARTITION-TOP-N and both ANALYTIC nodes must agree on the same dict ref;
            // a partition-by referencing a dict ref already decoded below would fail on
            // BE with "slot_id not found"
            assertContains(plan, "  10:PARTITION-TOP-N\n" +
                    "  |  partition by: [10: s, INT, true]");
            assertContains(plan, "  13:ANALYTIC\n" +
                    "  |  functions: [, row_number[(); args: ; result: BIGINT; " +
                    "args nullable: false; result nullable: true], ]\n" +
                    "  |  partition by: [10: s, INT, true]");
            assertContains(plan, "  1:PARTITION-TOP-N\n" +
                    "  |  partition by: [10: s, INT, true]");

            // lead() with a non-null default disables the dict form of `s` below the join,
            // so `s` arrives at the outer PARTITION-TOP-N already decoded; its partition-by
            // must keep the string ref — the dict slot no longer exists at that point and
            // referencing it fails on BE with "slot_id not found"
            String decodedSql = "SELECT m, rn FROM (\n" +
                    "  SELECT t.s, r.m,\n" +
                    "         row_number() over (partition by t.s order by t.s) rn\n" +
                    "  FROM (\n" +
                    "    SELECT pid, s FROM (\n" +
                    "      SELECT pid, s, lead(s, 1, 'NONE') over (partition by pid order by ts) nxt\n" +
                    "      FROM topn_decoded_fact\n" +
                    "    ) x WHERE nxt != 'ZZZ'\n" +
                    "  ) t\n" +
                    "  LEFT JOIN topn_decoded_map r ON r.pid = t.pid\n" +
                    ") y WHERE rn = 1";
            String decodedPlan = getVerboseExplain(decodedSql);
            int topnIdx = decodedPlan.indexOf("PARTITION-TOP-N");
            Assertions.assertTrue(topnIdx > 0, decodedPlan);
            String topnSection = decodedPlan.substring(topnIdx,
                    decodedPlan.indexOf("order by", topnIdx));
            Assertions.assertTrue(topnSection.contains(": s, VARCHAR"), decodedPlan);
            Assertions.assertFalse(topnSection.contains(": s, INT"), decodedPlan);
        } finally {
            connectContext.getSessionVariable().setEnablePipelineEngine(enablePipelineEngine);
        }
    }

    @Test
    public void testEnableLowCardinalityOptimizeForJoin() throws Exception {
        FeConstants.runningUnitTest = true;

        String sql;
        String plan;

        try {
            sql = "SELECT COUNT(distinct t1.c_user) FROM low_card_t1 t1 " +
                    "JOIN [broadcast] low_card_t1 t2 ON t1.c_user = t2.c_user " +
                    "JOIN [broadcast] low_card_t1 t3 ON t1.c_dept = t3.c_dept";
            plan = getVerboseExplain(sql);
            assertContains(plan, "  11:AGGREGATE (merge serialize)\n" +
                            "  |  group by: [35: c_user, INT, true]",
                    "  7:HASH JOIN\n" +
                            "  |  join op: INNER JOIN (BROADCAST)\n" +
                            "  |  equal join conjunct: [36: c_dept, INT, true] = [38: c_dept, INT, true]",
                    "  3:HASH JOIN\n" +
                            "  |  join op: INNER JOIN (BROADCAST)\n" +
                            "  |  equal join conjunct: [35: c_user, INT, true] = [37: c_user, INT, true]");

            // Do not support shuffle.

            sql = "SELECT COUNT(1) FROM low_card_t1 t1 " +
                    "JOIN [broadcast] low_card_t1 t2 ON t1.c_user = t2.c_user " +
                    "JOIN [shuffle] low_card_t1 t3 ON t1.c_dept = t3.c_dept";
            plan = getVerboseExplain(sql);
            assertContains(plan, "  8:HASH JOIN\n" +
                            "  |  join op: INNER JOIN (PARTITIONED)\n" +
                            "  |  equal join conjunct: [3: c_dept, VARCHAR, true] = [25: c_dept, VARCHAR, true]",
                    "  3:HASH JOIN\n" +
                            "  |  join op: INNER JOIN (BROADCAST)\n" +
                            "  |  equal join conjunct: [37: c_user, INT, true] = [38: c_user, INT, true]");

            sql = "SELECT COUNT(distinct t1.c_user) FROM low_card_t1 t1 " +
                    "JOIN [broadcast] low_card_t1 t2 ON t1.c_user = t2.c_user " +
                    "JOIN [shuffle] low_card_t1 t3 ON t1.c_user = t3.c_dept";
            plan = getVerboseExplain(sql);
            assertContains(plan, "  13:AGGREGATE (update serialize)\n" +
                            "  |  aggregate: count[([2: c_user, VARCHAR, true]); args: VARCHAR; " +
                            "result: BIGINT; args nullable: true; result nullable: false]",
                    "  8:HASH JOIN\n" +
                            "  |  join op: INNER JOIN (PARTITIONED)\n" +
                            "  |  equal join conjunct: [2: c_user, VARCHAR, true] = [25: c_dept, VARCHAR, true]",
                    "  3:HASH JOIN\n" +
                            "  |  join op: INNER JOIN (BROADCAST)\n" +
                            "  |  equal join conjunct: [2: c_user, VARCHAR, true] = [13: c_user, VARCHAR, true]");

            sql = "SELECT COUNT(1) FROM low_card_t2 t1 " +
                    "JOIN [colocate] low_card_t2 t2 ON t1.d_date = t2.d_date and t1.c_mr = t2.c_mr";
            plan = getVerboseExplain(sql);
            assertContains(plan, "  2:HASH JOIN\n" +
                    "  |  join op: INNER JOIN (COLOCATE)\n" +
                    "  |  colocate: true\n" +
                    "  |  equal join conjunct: [1: d_date, DATE, false] = [6: d_date, DATE, false]\n" +
                    "  |  equal join conjunct: [2: c_mr, VARCHAR, false] = [7: c_mr, VARCHAR, false]");

            sql = "SELECT COUNT(1) FROM low_card_t2 t1 " +
                    "JOIN [bucket] low_card_t2 t2 ON t1.d_date = t2.d_date and t1.c_mr = t2.c_mr";
            plan = getVerboseExplain(sql);
            assertContains(plan, "  3:HASH JOIN\n" +
                    "  |  join op: INNER JOIN (BUCKET_SHUFFLE)\n" +
                    "  |  equal join conjunct: [1: d_date, DATE, false] = [6: d_date, DATE, false]\n" +
                    "  |  equal join conjunct: [2: c_mr, VARCHAR, false] = [7: c_mr, VARCHAR, false]");

            // Both left and right keys in the ON equality condition must be low-cardinality column refs.
            sql = "SELECT COUNT(1) FROM low_card_t1 t1 " +
                    "JOIN [broadcast] low_card_t1 t2 ON t1.c_user = CAST(t2.d_date as string)";
            plan = getVerboseExplain(sql);
            assertContains(plan, "  4:HASH JOIN\n" +
                    "  |  join op: INNER JOIN (BROADCAST)\n" +
                    "  |  equal join conjunct: [2: c_user, VARCHAR, true] = [25: cast, VARCHAR(65533), true]");

            // Low-cardinality columns cannot be DefineExpr.
            sql = "SELECT COUNT(1) FROM low_card_t1 t1 " +
                    "JOIN [broadcast] low_card_t1 t2 ON t1.c_user = lower(t2.c_user) ";
            plan = getVerboseExplain(sql);
            assertContains(plan, "  4:HASH JOIN\n" +
                    "  |  join op: INNER JOIN (BROADCAST)\n" +
                    "  |  equal join conjunct: [2: c_user, VARCHAR, true] = [25: lower, VARCHAR, true]");

            // Each low-cardinality column can participate in only one equality condition.
            sql = "SELECT COUNT(1) FROM low_card_t1 t1 " +
                    "JOIN [broadcast] low_card_t1 t2 ON t1.c_user = t2.c_user " +
                    "JOIN [broadcast] low_card_t1 t3 ON t1.c_user = t3.c_dept";
            plan = getVerboseExplain(sql);
            assertContains(plan, "  7:HASH JOIN\n" +
                            "  |  join op: INNER JOIN (BROADCAST)\n" +
                            "  |  equal join conjunct: [2: c_user, VARCHAR, true] = [25: c_dept, VARCHAR, true]",
                    "  3:HASH JOIN\n" +
                            "  |  join op: INNER JOIN (BROADCAST)\n" +
                            "  |  equal join conjunct: [2: c_user, VARCHAR, true] = [13: c_user, VARCHAR, true]");

            // Contains non-low-cardinality string columns.
            sql = "SELECT COUNT(1) FROM low_card_t1 t1 " +
                    "JOIN [broadcast] low_card_t1 t2 ON t1.c_user = t2.c_user and t1.c_user = cast(t2.cpc as string)";
            plan = getVerboseExplain(sql);
            assertContains(plan, "  4:HASH JOIN\n" +
                    "  |  join op: INNER JOIN (BROADCAST)\n" +
                    "  |  equal join conjunct: [2: c_user, VARCHAR, true] = [13: c_user, VARCHAR, true]\n" +
                    "  |  equal join conjunct: [2: c_user, VARCHAR, true] = [25: cast, VARCHAR(65533), true]");
        } finally {
            FeConstants.runningUnitTest = false;
        }
    }

    @Test
    public void testShuffleJoinWithDistributionCheck() throws Exception {
        FeConstants.runningUnitTest = true;
        try {
            String sql;
            String plan;

            // Test case 1: Shuffle join where the join column appears in parent node's output
            sql = "SELECT max(t1.c_user) FROM low_card_t1 t1 " +
                    "JOIN [shuffle] low_card_t1 t2 ON t1.c_user = t2.c_user";
            plan = getVerboseExplain(sql);
            // The join should use original VARCHAR columns, not dictionary-encoded INT columns
            assertContains(plan, "equal join conjunct: [2: c_user, VARCHAR, true] = [13: c_user, VARCHAR, true]");
            // No Global Dict Exprs because c_user is disabled for shuffle join
            assertNotContains(plan, "Global Dict Exprs:");

            // Test case 2: Shuffle join with multiple join columns in parent node's output
            sql = "SELECT COUNT(1) FROM low_card_t1 t1 " +
                    "JOIN [shuffle] low_card_t1 t2 ON t1.c_user = t2.c_user AND t1.c_dept = t2.c_dept";
            plan = getVerboseExplain(sql);
            assertContains(plan, "equal join conjunct: [2: c_user, VARCHAR, true] = [13: c_user, VARCHAR, true]");
            assertContains(plan, "equal join conjunct: [3: c_dept, VARCHAR, true] = [14: c_dept, VARCHAR, true]");
            assertNotContains(plan, "Global Dict Exprs:");

            // Test case 3: Mixed scenario - shuffle join on c_user, but aggregate on c_dept
            // c_user should NOT use dictionary (shuffle join column)
            // c_dept SHOULD use dictionary (not involved in shuffle join)
            sql = "SELECT MIN(t1.c_dept), MAX(t2.c_dept) FROM low_card_t1 t1 " +
                    "JOIN [shuffle] low_card_t1 t2 ON t1.c_user = t2.c_user";
            plan = getVerboseExplain(sql);
            // c_user should use VARCHAR (shuffle join column)
            assertContains(plan, "equal join conjunct: [2: c_user, VARCHAR, true] = [13: c_user, VARCHAR, true]");
            assertContains(plan, "  9:Decode\n" +
                    "  |  <dict id 27> : <string id 23>\n" +
                    "  |  <dict id 28> : <string id 24>\n" +
                    "  |  cardinality: 1\n" +
                    "  |  \n" +
                    "  8:AGGREGATE (merge finalize)\n" +
                    "  |  aggregate: min[([27: min, INT, true]); args: INT; result: INT; " +
                    "args nullable: true; result nullable: true], max[([28: max, INT, true]); " +
                    "args: INT; result: INT; args nullable: true; result nullable: true]\n" +
                    "  |  cardinality: 1\n" +
                    "  |  \n" +
                    "  7:EXCHANGE\n" +
                    "     distribution type: GATHER\n" +
                    "     cardinality: 1");

            //Test case 4: context.outputStringColumns.isEmpty() is true for visitPhysicalJoin
            sql = "SELECT t2.c_user, t4.c_dept FROM (select * from (select c_dept, c_user, first_value(c_user) " +
                    "over(partition by c_user,c_dept order by c_dept) as rz from low_card_t3) t1 " +
                    "where rz = '1') t2" +
                    " JOIN [shuffle] (select * from (select c_dept, c_user, " +
                    "first_value(c_user) over(partition by c_user,c_dept order by c_dept) as rnz " +
                    "from low_card_t1) t3 where rnz = '1') t4 ON t2.c_user = t4.c_user and t2.c_dept = t4.c_dept;";
            plan = getVerboseExplain(sql);
            // Verify the execution plan don't contains Global Dict Exprs
            assertNotContains(plan, "Global Dict Exprs:");
            assertContains(plan, "  13:Project\n" +
                    "  |  output columns:\n" +
                    "  |  2 <-> [2: c_user, VARCHAR, true]\n" +
                    "  |  15 <-> [15: c_dept, VARCHAR, true]\n" +
                    "  |  cardinality: 1\n" +
                    "  |  \n" +
                    "  12:HASH JOIN\n" +
                    "  |  join op: INNER JOIN (BUCKET_SHUFFLE(S))\n" +
                    "  |  equal join conjunct: [2: c_user, VARCHAR, true] = [14: c_user, VARCHAR, true]\n" +
                    "  |  equal join conjunct: [3: c_dept, VARCHAR, true] = [15: c_dept, VARCHAR, true]\n" +
                    "  |  build runtime filters:\n" +
                    "  |  - filter_id = 0, build_expr = (14: c_user), remote = true\n" +
                    "  |  - filter_id = 1, build_expr = (15: c_dept), remote = true\n" +
                    "  |  output columns: 2, 15\n" +
                    "  |  cardinality: 1\n" +
                    "  |  \n" +
                    "  |----11:Project\n" +
                    "  |    |  output columns:\n" +
                    "  |    |  14 <-> [14: c_user, VARCHAR, true]\n" +
                    "  |    |  15 <-> [15: c_dept, VARCHAR, true]\n" +
                    "  |    |  cardinality: 1\n" +
                    "  |    |  \n" +
                    "  |    10:SELECT\n" +
                    "  |    |  predicates: 24: first_value(14: c_user) = '1'\n" +
                    "  |    |  cardinality: 1\n" +
                    "  |    |  \n" +
                    "  |    9:ANALYTIC\n" +
                    "  |    |  functions: [, first_value[([14: c_user, VARCHAR, true]); args: VARCHAR; " +
                    "result: VARCHAR; args nullable: true; result nullable: true], ]\n" +
                    "  |    |  partition by: [14: c_user, VARCHAR, true], [15: c_dept, VARCHAR, true]\n" +
                    "  |    |  order by: [15: c_dept, VARCHAR, true] ASC\n" +
                    "  |    |  window: ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW\n" +
                    "  |    |  cardinality: 1\n" +
                    "  |    |  \n" +
                    "  |    8:SORT\n" +
                    "  |    |  order by: [14, VARCHAR, true] ASC, [15, VARCHAR, true] ASC\n" +
                    "  |    |  analytic partition by: [14: c_user, VARCHAR, true], [15: c_dept, VARCHAR, true]\n" +
                    "  |    |  offset: 0\n" +
                    "  |    |  cardinality: 1\n" +
                    "  |    |  \n" +
                    "  |    7:EXCHANGE\n" +
                    "  |       distribution type: SHUFFLE\n" +
                    "  |       partition exprs: [14: c_user, VARCHAR, true], [15: c_dept, VARCHAR, true]\n" +
                    "  |       cardinality: 1\n" +
                    "  |    \n" +
                    "  5:Project\n" +
                    "  |  output columns:\n" +
                    "  |  2 <-> [2: c_user, VARCHAR, true]\n" +
                    "  |  3 <-> [3: c_dept, VARCHAR, true]\n" +
                    "  |  cardinality: 1\n" +
                    "  |  \n" +
                    "  4:SELECT\n" +
                    "  |  predicates: 12: first_value(2: c_user) = '1'\n" +
                    "  |  cardinality: 1\n" +
                    "  |  \n" +
                    "  3:ANALYTIC\n" +
                    "  |  functions: [, first_value[([2: c_user, VARCHAR, true]); args: VARCHAR; " +
                    "result: VARCHAR; args nullable: true; result nullable: true], ]\n" +
                    "  |  partition by: [2: c_user, VARCHAR, true], [3: c_dept, VARCHAR, true]\n" +
                    "  |  order by: [3: c_dept, VARCHAR, true] ASC\n" +
                    "  |  window: ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW\n" +
                    "  |  cardinality: 1\n" +
                    "  |  \n" +
                    "  2:SORT\n" +
                    "  |  order by: [2, VARCHAR, true] ASC, [3, VARCHAR, true] ASC\n" +
                    "  |  analytic partition by: [2: c_user, VARCHAR, true], [3: c_dept, VARCHAR, true]\n" +
                    "  |  offset: 0\n" +
                    "  |  cardinality: 1\n" +
                    "  |  \n" +
                    "  1:EXCHANGE\n" +
                    "     distribution type: SHUFFLE\n" +
                    "     partition exprs: [2: c_user, VARCHAR, true], [3: c_dept, VARCHAR, true]\n" +
                    "     cardinality: 1");
            // Both filters now cross the exchange and land on the scan, which is what actually
            // evaluates them; the probe columns are exactly the analytic partition-by columns,
            // so pruning here removes whole window partitions and cannot change a surviving row.
            assertContains(plan, "     probe runtime filters:\n" +
                    "     - filter_id = 0, probe_expr = (2: c_user), partition_exprs = (2: c_user,3: c_dept)\n" +
                    "     - filter_id = 1, probe_expr = (3: c_dept), partition_exprs = (2: c_user,3: c_dept)");

        } finally {
            FeConstants.runningUnitTest = false;
        }
    }

    @Test
    public void testUnionAll() throws Exception {
        String sql = """
                SELECT * FROM (
                    SELECT
                        S_ADDRESS
                    FROM
                        supplier
                    UNION ALL
                    SELECT
                        C_USER
                    FROM
                        low_card_t1
                ) T
                """;
        String plan = getVerboseExplain(sql);
        assertContains(plan, "Global Dict Exprs:\n" +
                "    24: DictDefine(22: S_ADDRESS, [<place-holder>])\n" +
                "    25: DictDefine(22: S_ADDRESS, [<place-holder>])\n" +
                "\n" +
                "  6:Decode\n" +
                "  |  <dict id 24> : <string id 21>\n" +
                "  |  cardinality: 2\n" +
                "  |  \n" +
                "  0:UNION\n" +
                "  |  output exprs:\n" +
                "  |      [24, INT, true]\n" +
                "  |  child exprs:\n" +
                "  |      [25: cast, INT, true]\n" +
                "  |      [23: c_user, INT, true]\n" +
                "  |  pass-through-operands: all\n" +
                "  |  cardinality: 2");
    }

    @Test
    public void testUnionDistinct() throws Exception {
        String sql = """
                SELECT * FROM (
                    SELECT
                        S_ADDRESS
                    FROM
                        supplier
                    UNION DISTINCT
                    SELECT
                        C_USER
                    FROM
                        low_card_t1
                ) T
                """;
        String plan = getVerboseExplain(sql);
        assertContains(plan, "  0:UNION\n" +
                "  |  output exprs:\n" +
                "  |      [21, VARCHAR(50), true]\n" +
                "  |  child exprs:\n" +
                "  |      [9: cast, VARCHAR, false]\n" +
                "  |      [11: c_user, VARCHAR(50), true]", plan);
    }

    @Test
    public void testUnionWithProjection() throws Exception {
        String sql = """
                WITH TB1 AS (
                    (
                        SELECT
                            C_USER
                        FROM
                            low_card_t1
                    )
                    UNION ALL
                    (
                        SELECT
                            C_USER
                        FROM
                            low_card_t1
                    )
                )
                SELECT
                    NULL
                FROM
                    TB1
                """;
        String plan = getVerboseExplain(sql);
        assertContains(plan, "  5:Project\n" +
                "  |  output columns:\n" +
                "  |  24 <-> NULL\n" +
                "  |  cardinality: 2\n" +
                "  |  \n" +
                "  0:UNION\n" +
                "  |  output exprs:\n" +
                "  |      [27, INT, true]\n" +
                "  |  child exprs:\n" +
                "  |      [25: c_user, INT, true]\n" +
                "  |      [26: c_user, INT, true]\n" +
                "  |  pass-through-operands: all\n" +
                "  |  cardinality: 2", plan);
    }

    @Test
    public void testUnionWithProjection2() throws Exception {
        String sql = """
                WITH TB1 AS (
                  SELECT
                     C_USER
                  FROM
                    low_card_t1
                ),
                TB2 AS (
                  (
                    SELECT
                      C_USER ,
                      CAST(1 AS BIGINT) AS CI
                    FROM
                      TB1
                  )
                  UNION ALL
                  (
                    SELECT
                      C_USER,
                      CAST(2 AS BIGINT) AS CI
                    FROM
                      TB1
                  )
                )
                SELECT
                  C_USER,
                  CASE CI WHEN  1  THEN C_USER ELSE  NULL  END
                FROM
                  TB2
                """;
        String plan = getVerboseExplain(sql);
        assertContains(plan, "  Global Dict Exprs:\n" +
                "    41: DictDefine(39: c_user, [<place-holder>])\n" +
                "\n" +
                "  8:Decode\n" +
                "  |  <dict id 41> : <string id 36>\n" +
                "  |  cardinality: 2\n" +
                "  |  \n" +
                "  7:Project\n" +
                "  |  output columns:\n" +
                "  |  38 <-> if[([37: cast, BIGINT, false] = 1, DictDecode([41: c_user, INT, true], " +
                "[<place-holder>]), NULL); args: BOOLEAN,VARCHAR,VARCHAR; result: VARCHAR(50); args nullable: true;" +
                " result nullable: true]\n" +
                "  |  41 <-> [41: c_user, INT, true]\n" +
                "  |  cardinality: 2\n" +
                "  |  \n" +
                "  0:UNION\n" +
                "  |  output exprs:\n" +
                "  |      [41, INT, true] | [37, BIGINT, false]\n" +
                "  |  child exprs:\n" +
                "  |      [39: c_user, INT, true] | [23: cast, BIGINT, false]\n" +
                "  |      [40: c_user, INT, true] | [35: cast, BIGINT, false]", plan);
    }

    @Test
    public void testUnionWithConstants() throws Exception {
        String sql = """
                  SELECT
                      C_USER a, C_USER as b, C_USER as c
                    FROM
                      low_card_t1
                  UNION ALL
                  SELECT
                    S_ADDRESS, 'zzz', NULL
                  FROM
                      supplier
                  """;
        String plan = getVerboseExplain(sql);
        assertContains(plan, "  8:Decode\n" +
                "  |  <dict id 33> : <string id 27>\n" +
                "  |  <dict id 31> : <string id 25>\n" +
                "  |  <dict id 32> : <string id 26>\n" +
                "  |  cardinality: 2\n" +
                "  |  \n" +
                "  0:UNION\n" +
                "  |  output exprs:\n" +
                "  |      [31, INT, true] | [32, INT, true] | [33, INT, true]\n" +
                "  |  child exprs:\n" +
                "  |      [28: c_user, INT, true] | [34: cast, INT, true] | [28: c_user, INT, true]\n" +
                "  |      [30: cast, INT, true] | [35: expr, INT, false] | [36: expr, INT, true]\n" +
                "  |  pass-through-operands: all\n" +
                "  |  cardinality: 2\n" +
                "  |  \n" +
                "  |----7:Project\n" +
                "  |    |  output columns:\n" +
                "  |    |  30 <-> [30: cast, INT, true]\n" +
                "  |    |  35 <-> 2\n" +
                "  |    |  36 <-> NULL", plan);
    }

    @Test
    public void testUnionWithAllConstants() throws Exception {
        String sql = """
                  SELECT
                      C_USER a, C_USER as b, C_USER as c
                    FROM
                      low_card_t1
                  UNION ALL
                  SELECT
                    NULL, 'zzz', NULL
                  FROM
                      supplier
                  """;
        String plan = getVerboseExplain(sql);
        assertContains(plan, "  0:UNION\n" +
                "  |  output exprs:\n" +
                "  |      [30, INT, true] | [31, INT, true] | [33, INT, true]\n" +
                "  |  child exprs:\n" +
                "  |      [29: c_user, INT, true] | [32: cast, INT, true] | [29: c_user, INT, true]\n" +
                "  |      [34: expr, INT, true] | [35: expr, INT, false] | [36: expr, INT, true]", plan);
    }

    @Test
    public void testUnionWithConstantFromOuterJoinNullSide() throws Exception {
        // t.x is the constant 'zzz' below the join, but the RIGHT JOIN outputs NULL for it on unmatched rows.
        // The union must take t.x from the join instead of the dictionary code of 'zzz'.
        String sql = """
                  SELECT C_USER FROM low_card_t1
                  UNION ALL
                  SELECT t.x FROM (SELECT DISTINCT 'zzz' AS x) t RIGHT JOIN supplier ON S_ADDRESS > 'a'
                  """;
        String plan = getVerboseExplain(sql);
        assertContains(plan, "  0:UNION\n" +
                "  |  output exprs:\n" +
                "  |      [23, VARCHAR, true]\n" +
                "  |  child exprs:\n" +
                "  |      [12: cast, VARCHAR, true]\n" +
                "  |      [14: expr, VARCHAR, true]");
        assertContains(plan, "  9:Project\n" +
                "  |  output columns:\n" +
                "  |  14 <-> [14: expr, VARCHAR, true]\n" +
                "  |  hasNullableGenerateChild: true\n" +
                "  |  cardinality: 1\n" +
                "  |  \n" +
                "  8:NESTLOOP JOIN\n" +
                "  |  join op: LEFT OUTER JOIN");
    }

    @Test
    public void testUnionSameChildColumnPartiallyMergeable() throws Exception {
        // C_USER feeds BOTH union output positions:
        //   position 0: C_USER / C_DEPT     -> both have a dictionary, the merge succeeds
        //   position 1: C_USER / CAST(int)  -> the cast has no dictionary, the merge fails
        // The failed position forces C_USER to be decoded before the union, so position 0 must not
        // stay dictionary encoded either - otherwise the left branch feeds a VARCHAR into an INT
        // dict-code slot and the BE aborts in FixedLengthColumnBase<int>::append.
        // Both sides of every position use the same type on purpose: any type mismatch makes the
        // planner wrap the children in casts, which gives each position its own column ref.
        String sql = """
                  SELECT * FROM (
                    SELECT C_USER a, C_USER b FROM low_card_t1
                    UNION ALL
                    SELECT C_DEPT, CAST(cpc AS VARCHAR(50)) FROM low_card_t1
                  ) t
                  """;
        String plan = getVerboseExplain(sql);
        // Neither position is dictionary encoded, and both branches feed the union strings.
        assertContains(plan, "  0:UNION\n" +
                "  |  output exprs:\n" +
                "  |      [24, VARCHAR(50), true] | [25, VARCHAR(50), true]\n" +
                "  |  child exprs:\n" +
                "  |      [2: c_user, VARCHAR(50), true] | [2: c_user, VARCHAR(50), true]\n" +
                "  |      [14: c_dept, VARCHAR(50), true] | [23: cast, VARCHAR(50), true]", plan);
    }

    @Test
    public void testUnionSameChildColumnFullyMergeable() throws Exception {
        // Same shape as testUnionSameChildColumnPartiallyMergeable, except that every position can
        // merge its dictionaries. Giving up on a position must not spread when nothing failed.
        String sql = """
                  SELECT * FROM (
                    SELECT C_USER a, C_USER b FROM low_card_t1
                    UNION ALL
                    SELECT C_DEPT, C_PAR FROM low_card_t1
                  ) t
                  """;
        String plan = getVerboseExplain(sql);
        assertContains(plan, "  0:UNION\n" +
                "  |  output exprs:\n" +
                "  |      [28, INT, true] | [29, INT, true]\n" +
                "  |  child exprs:\n" +
                "  |      [25: c_user, INT, true] | [25: c_user, INT, true]\n" +
                "  |      [26: c_dept, INT, true] | [27: c_par, INT, true]", plan);
    }

    @Test
    public void testLeadWindowFunctionLowCardinalityRewrite() throws Exception {
        String sql = "select S_SUPPKEY, S_ADDRESS, lead(S_ADDRESS, 1) over(order by S_SUPPKEY) from supplier";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "4:Decode\n" +
                "  |  <dict id 10> : <string id 3>\n" +
                "  |  <dict id 11> : <string id 9>\n" +
                "  |  \n" +
                "  3:ANALYTIC\n" +
                "  |  functions: [, lead(10: S_ADDRESS, 1, NULL), ]\n" +
                "  |  order by: 1: S_SUPPKEY ASC\n" +
                "  |  window: ROWS BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING");
    }

    @Test
    public void testCreateDecodeInfoDoesNotReturnSharedMutableSingleton() {
        DecodeInfo empty1 = DecodeInfo.create();
        DecodeInfo empty2 = DecodeInfo.create();

        DecodeInfo d1 = empty1.createDecodeInfo();
        d1.getDecodeStringColumns().union(new com.starrocks.sql.optimizer.base.ColumnRefSet(1));

        DecodeInfo d2 = empty2.createDecodeInfo();
        Assertions.assertTrue(d2.getOutputStringColumns().isEmpty());
        Assertions.assertTrue(d2.getInputStringColumns().isEmpty());
        Assertions.assertTrue(d2.getDecodeStringColumns().isEmpty());
    }

    @Test
    public void testPhysicalFilter() throws Exception {
        String sql = """
                  SELECT *
                  FROM (
                    SELECT
                      MAX(C_USER) OVER (PARTITION BY C_DEPT) max_user
                    FROM
                      low_card_t1
                  ) cte
                  WHERE max_user != 'abc'
                  """;
        String plan = getVerboseExplain(sql);
        assertContains(plan, "  3:SELECT\n" +
                "  |  predicates: DictDecode(15: max(2: c_user), [<place-holder> != 'abc'])\n" +
                "  |  cardinality: 1", plan);
    }

    @Test
    public void testCTEProduceAndConsume() throws Exception {
        String sql = """
                  WITH CTE AS (
                    SELECT
                      C_USER, C_DEPT
                    FROM
                      low_card_t1
                  )
                  SELECT /*+ SET_VAR(cbo_cte_reuse=true, cbo_cte_reuse_rate_v2=0) */
                    UPPER(T1.C_USER) s1
                  FROM
                    CTE AS T1 JOIN CTE AS T2 USING (C_DEPT)
                  """;
        String plan = getVerboseExplain(sql);
        assertContains(plan, "  Global Dict Exprs:\n" +
                "    37: DictDefine(35: c_user, [upper(<place-holder>)])\n" +
                "    38: DictDefine(35: c_user, [<place-holder>])\n" +
                "\n" +
                "  11:Decode\n" +
                "  |  <dict id 37> : <string id 34>\n" +
                "  |  cardinality: 1\n" +
                "  |  \n" +
                "  10:Project\n" +
                "  |  output columns:\n" +
                "  |  37 <-> DictDefine([38: c_user, INT, true], [upper[(<place-holder>); args: VARCHAR; result: " +
                "VARCHAR; args nullable: true; result nullable: true]])\n" +
                "  |  cardinality: 1", plan);
    }

    @Test
    public void testCTEConsumeDecodedColumnKeepsStringRef() throws Exception {
        // `c_par` is a passthrough low-card column that stays dict across the materialized CTE
        // (so the CTE-consume is visited by DecodeRewriter); `c_user` is in the global dict map
        // but is decoded inside the producer by lead(...,'NONE'). visitPhysicalCTEConsume must
        // NOT rewrite the c_user CTE-output entry to its dict ref, otherwise the consume carries
        // c_user as a dict (INT) slot the produce fragment no longer emits and BE fails with
        // "slot_id not found".
        String sql = """
                  WITH CTE AS (
                    SELECT c_par, c_user, c_dept,
                           lead(c_user, 1, 'NONE') over (partition by c_dept order by c_user) nx
                    FROM low_card_t1
                  ) [materialized]
                  SELECT /*+ SET_VAR(cbo_cte_reuse=true, cbo_cte_reuse_rate_v2=0) */
                    c_par, c_user, count(*) cnt
                  FROM CTE
                  WHERE nx != 'ZZZ'
                  GROUP BY c_par, c_user
                  """;
        String plan = getVerboseExplain(sql);
        // c_user was decoded in the producer; it must never be carried past the CTE as a dict ref.
        assertNotContains(plan, "c_user, INT");
    }

    @Test
    public void testCTEConsumeWithProjection() throws Exception {
        String sql = """
                  WITH CTE AS (
                    SELECT
                      C_USER
                    FROM
                      low_card_t1
                  ) [materialized]
                  SELECT /*+ SET_VAR(cbo_cte_reuse=true, cbo_cte_reuse_rate_v2=0) */
                    UPPER(C_USER) s1
                  FROM
                    CTE
                  """;
        String plan = getVerboseExplain(sql);
        assertContains(plan, "Global Dict Exprs:\n" +
                "    16: DictDefine(14: c_user, [upper(<place-holder>)])\n" +
                "    15: DictDefine(14: c_user, [<place-holder>])\n" +
                "\n" +
                "  4:Decode\n" +
                "  |  <dict id 16> : <string id 13>\n" +
                "  |  cardinality: 1\n" +
                "  |  \n" +
                "  3:Project\n" +
                "  |  output columns:\n" +
                "  |  16 <-> DictDefine([15: c_user, INT, true], [upper[(<place-holder>); args: VARCHAR; result: " +
                "VARCHAR; args nullable: true; result nullable: true]])\n" +
                "  |  cardinality: 1", plan);
    }

    @Test
    void testWindowSkewWithLowCardStringPassthrough() throws Exception {
        starRocksAssert.withTable(
                    "CREATE TABLE IF NOT EXISTS window_skew_lc (" +
                            "  p int NULL, c varchar(50) NULL) " +
                            "ENGINE=OLAP DUPLICATE KEY(p) " +
                            "DISTRIBUTED BY HASH(p) BUCKETS 3 PROPERTIES (\"replication_num\"=\"1\");");
        StatisticStorage prevStorage = connectContext.getGlobalStateMgr().getStatisticStorage();
        try {
            connectContext.getSessionVariable().setEnableSplitWindowSkewToUnion(true);
            FeConstants.runningUnitTest = true;
            if (!starRocksAssert.databaseExist("_statistics_")) {
                StatisticsMetaManager m = new StatisticsMetaManager();
                m.createStatisticsTablesForTest();
            }
            final OlapTable t = getOlapTable("window_skew_lc");
            setTableStatistics(t, 1000);
            CachedStatisticStorage storage = new CachedStatisticStorage();
            final List<String> cols = List.of("p", "c");
            storage.refreshColumnStatistics(t, cols, true);
            storage.addColumnStatistic(t, "c", ColumnStatistic.builder().setNullsFraction(0.3).build());
            storage.addColumnStatistic(t, "p", ColumnStatistic.builder().setNullsFraction(0.3).build());
            storage.getColumnStatistics(t, cols);
            connectContext.getGlobalStateMgr().setStatisticStorage(storage);

            String sql = """
                    WITH T AS (
                      SELECT
                        c,
                        ROW_NUMBER()  over (PARTITION BY (CASE WHEN p IS NULL THEN 1 ELSE 0 END) ORDER BY p DESC )
                      FROM
                        window_skew_lc
                    )
                    SELECT c FROM T
                    UNION ALL
                    SELECT NULL FROM T
                    """;

            String plan = getVerboseExplain(sql);
            assertContains(plan, "24:Decode\n" +
                    "  |  <dict id 36> : <string id 21>\n" +
                    "  |  cardinality: 2000\n" +
                    "  |  \n" +
                    "  0:UNION\n" +
                    "  |  output exprs:\n" +
                    "  |      [36, INT, true]\n" +
                    "  |  child exprs:\n" +
                    "  |      [37: c, INT, true]\n" +
                    "  |      [39: expr, INT, true]");
        } finally {
            FeConstants.runningUnitTest = false;
            starRocksAssert.dropTable("window_skew_lc");
            connectContext.getSessionVariable().setEnableSplitWindowSkewToUnion(false);
            connectContext.getGlobalStateMgr().setStatisticStorage(prevStorage);
        }
    }

    @Test
    void testUnionAllConstantInputsOnly() throws Exception {
        String sql = """
                select c_user, "abc", null const FROM low_card_t1 as s
                UNION ALL
                select c_mr, null, null FROM low_card_t2;
                """;
        String plan = getVerboseExplain(sql);
        assertContains(plan, "9:Decode\n" +
                "  |  <dict id 28> : <string id 24>\n" +
                "  |  <dict id 30> : <string id 23>\n" +
                "  |  cardinality: 2\n" +
                "  |  \n" +
                "  0:UNION\n" +
                "  |  output exprs:\n" +
                "  |      [30, INT, true] | [28, INT, true] | [25, BOOLEAN, true]\n" +
                "  |  child exprs:\n" +
                "  |      [26: c_user, INT, true] | [31: expr, INT, false] | [13: expr, BOOLEAN, true]\n" +
                "  |      [29: cast, INT, true] | [32: expr, INT, true] | [20: expr, BOOLEAN, true]", plan);
        String thrift = getThriftPlan(sql);
        Assertions.assertTrue(thrift.contains("TGlobalDict(columnId:28"), thrift);
    }

    @Test
    void unionAllDictificationWithAggregateUnionRewriteWithDictMapping() throws Exception {
        boolean prevConfig = Config.push_down_non_grouped_aggregate_below_union;
        try {
            Config.push_down_non_grouped_aggregate_below_union = true;
            String sql = """
                     SELECT
                       max(source), min(source), count(source), sum(length(source)),
                       max(value), min(value), count(value), sum(length(value))
                     FROM (
                         SELECT 'test_table_1' as source, c_user as value FROM low_card_t1
                         UNION ALL
                         SELECT 'test_table_2' as source, c_mr as value FROM low_card_t2
                     ) T;
                    """;

            String plan = getFragmentPlan(sql);
            // Aggregate is not pushed
            assertContains(plan, "  10:AGGREGATE (update serialize)\n" +
                    "  |  output: max(34: expr), min(34: expr), count(34: expr), sum(22: length), max(36: c_user)," +
                    " min(36: c_user), count(36: c_user), sum(23: length)\n" +
                    "  |  group by: \n" +
                    "  |  \n" +
                    "  9:Project\n" +
                    "  |  <slot 22> : DictDecode(34: expr, [length(<place-holder>)])\n" +
                    "  |  <slot 23> : DictDecode(36: c_user, [length(<place-holder>)])\n" +
                    "  |  <slot 34> : 34: expr\n" +
                    "  |  <slot 36> : 36: c_user\n" +
                    "  |  \n" +
                    "  0:UNION", plan);
        } finally {
            Config.push_down_non_grouped_aggregate_below_union = prevConfig;
        }
    }

    @Test
    void unionAllDictificationWithAggregateUnionRewriteWithoutDictMapping() throws Exception {
        boolean prevConfig = Config.push_down_non_grouped_aggregate_below_union;
        try {
            Config.push_down_non_grouped_aggregate_below_union = true;
            String sql = """
                     SELECT max(source), min(source), count(source), max(value), min(value), count(value)
                     FROM (
                         SELECT 'test_table_1' as source, c_user as value FROM low_card_t1
                         UNION ALL
                         SELECT 'test_table_2' as source, c_mr as value FROM low_card_t2
                     ) T;
                    """;

            String plan = getFragmentPlan(sql);
            // update stage is pushed below the union, merge stage is above it.
            assertContains(plan, "  11:AGGREGATE (merge serialize)\n" +
                    "  |  output: max(33: max), min(34: min), count(24: count), max(35: max), min(36: min), count(27: count)\n" +
                    "  |  group by: \n" +
                    "  |  \n" +
                    "  0:UNION", plan);
        } finally {
            Config.push_down_non_grouped_aggregate_below_union = prevConfig;
        }
    }

    @Test
    void testPredicateOnlyDictDecodeWithProjection() throws Exception {
        String sql = """
              WITH T1 AS ( SELECT C_USER, C_DEPT FROM low_card_t1) [MATERIALIZED]
              SELECT C_DEPT FROM T1 WHERE C_USER = "str"
                """;
        String plan = getVerboseExplain(sql);
        assertContains(plan, "Global Dict Exprs:\n" +
                "    16: DictDefine(14: c_user, [<place-holder>])\n" +
                "    17: DictDefine(15: c_dept, [<place-holder>])\n" +
                "\n" +
                "  5:Decode\n" +
                "  |  <dict id 17> : <string id 13>\n" +
                "  |  cardinality: 1\n" +
                "  |  \n" +
                "  4:Project\n" +
                "  |  output columns:\n" +
                "  |  17 <-> [17: c_dept, INT, true]\n" +
                "  |  cardinality: 1\n" +
                "  |  \n" +
                "  3:SELECT\n" +
                "  |  predicates: DictDecode(16: c_user, [<place-holder> = 'str'])\n" +
                "  |  cardinality: 1", plan);
    }
<<<<<<< HEAD
=======

    @Test
    public void testCteProducerCarriesOnlyItsOwnDictExprs() throws Exception {
        // RB-1203: both branches compare with the same scalar subquery, so it becomes a CTE producer. The producer
        // only reads S_COMMENT, but it inherited the dict column S_ADDRESS of the fragment holding the CTE anchor:
        // its fragment carried DictDefine(S_ADDRESS) without that dict, which fails as "Global dict expression
        // error!" once the fragment has no dict of its own.
        SessionVariable sv = connectContext.getSessionVariable();
        boolean cteReuse = sv.isCboCteReuse();
        boolean extractCommonPlan = sv.isCboExtractCommonPlan();
        int aggStage = sv.getNewPlannerAggStage();
        sv.setCboCteReuse(true);
        sv.setCboExtractCommonPlan(true);
        // Two phases put an exchange into the producer, as on a cluster.
        sv.setNewPlanerAggStage(2);
        try {
            for (String op : List.of("=", "in")) {
                String sql = "select S_ADDRESS from supplier where S_COMMENT " + op +
                        " (select max(S_COMMENT) from supplier t2) union all " +
                        "select S_ADDRESS from supplier where S_COMMENT " + op +
                        " (select max(S_COMMENT) from supplier t2)";
                String plan = getVerboseExplain(sql);
                int producer = plan.indexOf("MultiCastDataSinks");
                Assertions.assertTrue(producer > 0, plan);
                int next = plan.indexOf("PLAN FRAGMENT", producer);
                String producerFragment = plan.substring(producer, next < 0 ? plan.length() : next);
                assertNotContains(producerFragment, "S_ADDRESS");
                getThriftPlan(sql);
            }
        } finally {
            sv.setCboCteReuse(cteReuse);
            sv.setCboExtractCommonPlan(extractCommonPlan);
            sv.setNewPlanerAggStage(aggStage);
        }
    }

    // Every column a dict expression of a CTE producer's fragment refers to must be read or computed in that fragment;
    // otherwise it was inherited from the fragment holding the CTE anchor (RB-1203). The FE check in
    // PlanFragment.toThrift only rejects dict expressions in a fragment without any dict, so a producer with dicts of
    // its own hides such a leak; check the plan text instead. Returns the number of CTE producers.
    private static int assertCteProducersOnlyCarryTheirOwnDictExprs(String plan) {
        int producers = 0;
        for (String fragment : plan.split("(?=PLAN FRAGMENT )")) {
            if (!fragment.contains("MultiCastDataSinks")) {
                continue;
            }
            producers++;
            int start = fragment.indexOf("Global Dict Exprs:");
            if (start < 0) {
                continue;
            }
            int end = fragment.indexOf("\n\n", start);
            String exprs = fragment.substring(start, end < 0 ? fragment.length() : end);
            String rest = fragment.substring(0, start) + (end < 0 ? "" : fragment.substring(end));
            // "<id>: DictDefine(<column id>: <column>, ...)": the fragment uses the expression if it reads the column or
            // refers to the expression's own id, e.g. in a Decode node ("<dict id <id>>") or as a slot ("[<id>: "), or if
            // another dict expression of the fragment is defined on it (decoding at the CTE produce)
            Matcher matcher = Pattern.compile("(\\d+): Dict\\w+\\((?:\\d+: )?(\\w+)").matcher(exprs);
            while (matcher.find()) {
                String id = matcher.group(1);
                String column = matcher.group(2);
                Assertions.assertTrue(Pattern.compile("\\b" + column + "\\b|dict id " + id + ">|\\[" + id + ": ")
                                .matcher(rest).find() || Pattern.compile("Dict\\w+\\(" + id + ": ").matcher(exprs).find(),
                        "CTE producer carries a dict expression on " + column + " that it does not use:\n" + fragment);
            }
        }
        return producers;
    }

    // Both UNION ALL branches compare with the same scalar subquery, which common-plan extraction turns into a CTE
    private static String scalarSubqueryUnion(String subquery) {
        return "select S_ADDRESS from supplier where S_COMMENT = " + subquery +
                " union all select S_ADDRESS from supplier where S_COMMENT = " + subquery;
    }

    @Test
    public void testCteProducersOnlyCarryTheirOwnDictExprs() throws Exception {
        // RB-1203 / RB-1286: the shapes that make a CTE producer, with and without a dict of the producer's own (which
        // hides a leaked dict expression from the FE check), in one- and two-phase aggregation.
        String scalarUnion = scalarSubqueryUnion("(select max(S_COMMENT) from supplier t2)");
        List<String> sqls = List.of(
                scalarUnion,
                scalarSubqueryUnion("(select max(S_COMMENT) from supplier t2 group by S_NAME order by 1 limit 1)"),
                scalarSubqueryUnion("(select any_value(S_COMMENT) from supplier t2 group by S_NAME " +
                        "having count(*) > 1 limit 1)"),
                scalarSubqueryUnion("(select max(upper(S_COMMENT)) from supplier t2)"),
                // the producer reads a dict column of its own
                "select S_ADDRESS from supplier where S_COMMENT in " +
                        "(select S_COMMENT from supplier t2 where S_SUPPKEY > 2 group by S_COMMENT) union all " +
                        "select S_ADDRESS from supplier where S_COMMENT in " +
                        "(select S_COMMENT from supplier t2 where S_SUPPKEY > 2 group by S_COMMENT)",
                // aggregation on a dict column above the anchor
                "select S_ADDRESS, count(*) from (" + scalarUnion + ") t group by S_ADDRESS",
                // an explicit WITH referenced twice
                "with c as (select S_COMMENT, max(S_NAME) n from supplier group by S_COMMENT) " +
                        "select upper(S_ADDRESS) from supplier join c on supplier.S_COMMENT = c.S_COMMENT union all " +
                        "select lower(S_ADDRESS) from supplier join c on supplier.S_NAME = c.n",
                // nested CTEs: the inner producer must not inherit the outer producer's dict columns either
                "with a as (select S_COMMENT, S_NAME from supplier where S_SUPPKEY > 1), " +
                        "b as (select max(S_COMMENT) m from a union all select min(S_NAME) from a) " +
                        "select S_ADDRESS from supplier where S_COMMENT in (select m from b) union all " +
                        "select S_PHONE from supplier where S_NAME in (select m from b)",
                // NOT IN builds its CTE by itself
                "select S_ADDRESS not in (select S_COMMENT from supplier group by S_COMMENT), " +
                        "S_ADDRESS = (select max(S_COMMENT) from supplier) from supplier",
                // the producer outputs dict columns that the consumers compute on
                "with c as (select S_ADDRESS, S_COMMENT from supplier where S_SUPPKEY > 1) " +
                        "select upper(S_ADDRESS) from c where S_COMMENT = 'a' union all select lower(S_COMMENT) from c");
        SessionVariable sv = connectContext.getSessionVariable();
        boolean cteReuse = sv.isCboCteReuse();
        boolean extractCommonPlan = sv.isCboExtractCommonPlan();
        double cteReuseRatio = sv.getCboCTERuseRatio();
        int aggStage = sv.getNewPlannerAggStage();
        sv.setCboCteReuse(true);
        sv.setCboExtractCommonPlan(true);
        sv.setCboCTERuseRatio(0);
        try {
            for (int stage : List.of(1, 2)) {
                sv.setNewPlanerAggStage(stage);
                for (String sql : sqls) {
                    String plan = getVerboseExplain(sql);
                    Assertions.assertTrue(assertCteProducersOnlyCarryTheirOwnDictExprs(plan) > 0,
                            "no CTE producer for " + sql + "\n" + plan);
                    Assertions.assertTrue(plan.contains("Dict"), "no dict optimization for " + sql + "\n" + plan);
                    getThriftPlan(sql);
                }
            }
        } finally {
            sv.setCboCteReuse(cteReuse);
            sv.setCboExtractCommonPlan(extractCommonPlan);
            sv.setCboCTERuseRatio(cteReuseRatio);
            sv.setNewPlanerAggStage(aggStage);
        }
    }

    // A CTE whose consumers are self-joined with a shuffle join on its string columns (TPC-DS Q47/Q57 shape):
    // the shuffle join decodes the consumer columns, but that must not stop the CTE producer from keeping the
    // columns dict-encoded through its aggregate and analytic functions.
    @Test
    public void testCTEConsumerShuffleJoinKeepsProducerEncoded() throws Exception {
        String sql = """
                WITH v1 AS (
                  SELECT c_dept, c_user, d_date, sum(cpc) s,
                    avg(sum(cpc)) OVER (PARTITION BY c_dept, c_user) avg_s,
                    rank() OVER (PARTITION BY c_dept, c_user ORDER BY d_date) rn
                  FROM low_card_t1
                  GROUP BY c_dept, c_user, d_date
                )
                SELECT /*+ SET_VAR(cbo_cte_reuse=true, cbo_cte_reuse_rate_v2=0) */
                  v1.c_dept, v1.c_user, v1.s, v2.s, v3.s
                FROM v1 JOIN [shuffle] v1 v2
                  ON v1.c_dept = v2.c_dept AND v1.c_user = v2.c_user AND v1.rn = v2.rn + 1
                JOIN [shuffle] v1 v3
                  ON v1.c_dept = v3.c_dept AND v1.c_user = v3.c_user AND v1.rn = v3.rn - 1
                ORDER BY v1.c_dept, v1.c_user
                LIMIT 100
                """;
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  6:Decode\n" +
                "  |  <dict id 59> : <string id 2>\n" +
                "  |  <dict id 60> : <string id 3>\n" +
                "  |  \n" +
                "  5:Project");
        assertContains(plan, "  3:ANALYTIC\n" +
                "  |  functions: [, rank(), ]\n" +
                "  |  partition by: 60: c_dept, 59: c_user");
        assertContains(plan, "  |  analytic partition by: 60: c_dept, 59: c_user");
        assertContains(plan, "  |  group by: 60: c_dept, 59: c_user, 1: d_date");
    }

    // A CTE consumer column that is decoded at the CTE produce must not leave the other UNION ALL branch, whose
    // dictionary was merged with the producer column, dict-encoded.
    @Test
    public void testCTEProduceDecodeWithUnionMergedDict() throws Exception {
        String sql = """
                WITH v AS (SELECT S_ADDRESS FROM supplier GROUP BY S_ADDRESS)
                SELECT /*+ SET_VAR(cbo_cte_reuse=true, cbo_cte_reuse_rate_v2=0) */ u.S_ADDRESS
                FROM (SELECT S_ADDRESS FROM v UNION ALL SELECT S_ADDRESS FROM supplier) u
                JOIN [shuffle] v b ON u.S_ADDRESS = b.S_ADDRESS
                """;
        // plan validation rejects a UNION whose branches disagree on the column type
        getVerboseExplain(sql);
        getThriftPlan(sql);
    }
>>>>>>> 138de224429... [BugFix][RB-2297] Keep CTE producer columns dict-encoded when only a consumer column must be decoded (#72500)
}
