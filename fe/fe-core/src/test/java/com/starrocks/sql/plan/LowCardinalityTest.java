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

import com.google.common.collect.ImmutableMap;
import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.Tablet;
import com.starrocks.common.FeConstants;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.optimizer.statistics.ColumnDict;
import com.starrocks.sql.optimizer.statistics.IDictManager;
import com.starrocks.sql.optimizer.statistics.MockDictManager;
import com.starrocks.utframe.StarRocksAssert;
import mockit.Expectations;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

public class LowCardinalityTest extends PlanTestBase {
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
                "DUPLICATE KEY(`d_date`, `c_mr`)\n" +
                "COMMENT \"OLAP\"\n" +
                "DISTRIBUTED BY HASH(`d_date`, `c_mr`) BUCKETS 16 \n" +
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
        connectContext.getSessionVariable().setEnableEliminateAgg(false);
        connectContext.getSessionVariable().setEnableRewriteSimpleAggToMetaScan(false);
        FeConstants.runningUnitTest = true;
    }

    @AfterAll
    public static void afterClass() {
        connectContext.getSessionVariable().setSqlMode(0);
        connectContext.getSessionVariable().setEnableLowCardinalityOptimize(false);
    }

    @Test
    public void testOlapScanNodeOutputColumns() throws Exception {
        connectContext.getSessionVariable().enableTrimOnlyFilteredColumnsInScanStage();
        String sql =
                "SELECT C_CITY, S_CITY, year(LO_ORDERDATE) as year, sum(LO_REVENUE) AS revenue FROM lineorder_flat " +
                        "WHERE C_CITY in ('UNITED KI1', 'UNITED KI5') AND S_CITY in ( 'UNITED KI1', 'UNITED\n" +
                        "KI5') AND LO_ORDERDATE >= '1997-12-01' AND LO_ORDERDATE <= '1997-12-31' GROUP BY C_CITY, S_CITY, year " +
                        "ORDER BY year ASC, revenue DESC;";
        String plan = getThriftPlan(sql);
        Assertions.assertTrue(plan.contains("unused_output_column_name:[]"));
        connectContext.getSessionVariable().disableTrimOnlyFilteredColumnsInScanStage();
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
        assertNotContains(plan, "DecodeNode");
    }

    // test simple group by one lowcardinality column
    @Test
    public void testDecodeNodeRewrite3() throws Exception {
        String sql = "select L_COMMENT from lineitem group by L_COMMENT";
        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  4:Decode\n" +
                "  |  <dict id 18> : <string id 16>\n"));
    }

    @Test
    public void testDecodeNodeRewrite4() throws Exception {
        String sql = "select dept_name from dept group by dept_name,state";
        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  5:Decode\n" +
                "  |  <dict id 4> : <string id 2>\n" +
                "  |  \n" +
                "  4:Project\n" +
                "  |  <slot 4> : 4: dept_name"));
    }

    @Test
    public void testDecodeNodeRewrite5() throws Exception {
        String sql = "select S_ADDRESS from supplier where S_ADDRESS " +
                "like '%Customer%Complaints%' group by S_ADDRESS ";
        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  2:Decode\n" +
                "  |  <dict id 9> : <string id 3>"));
        Assertions.assertTrue(
                plan.contains("PREDICATES: DictDecode(9: S_ADDRESS, [<place-holder> LIKE '%Customer%Complaints%'])"));
    }

    @Test
    public void testDictCollectedAfterThePlanningCopyIsNotUsed() throws Exception {
        starRocksAssert.withTable("CREATE TABLE `t_dict_collected_later` (\n" +
                "  `k1` int NULL,\n" +
                "  `v` varchar(20) NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`k1`)\n" +
                "DISTRIBUTED BY HASH(`k1`) BUCKETS 1\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test")
                .getTable("t_dict_collected_later");
        PhysicalPartition physical = table.getPhysicalPartitions().iterator().next();
        long version = physical.getVisibleVersion();
        long versionTime = physical.getVisibleVersionTime();
        String sql = "select v from t_dict_collected_later group by v";
        // The partition holds no data, and a scan reads such a partition only while this is set. Other tests of this
        // class clear it, and the rewrite judges a dict by the partitions the scan reads.
        boolean runningUnitTest = FeConstants.runningUnitTest;
        FeConstants.runningUnitTest = true;
        try {
            Assertions.assertTrue(getFragmentPlan(sql).contains("Decode"), "a dict collected before the copy is used");

            // The scan reads the versions the plan's table copy recorded. A dict collected from a newer state may lack
            // a value they hold, one updated or deleted since and compacted away, which BE would encode as 0. While
            // nothing the scan reads moved since the copy, a later dict read it as recorded.
            ColumnDict collectedLater = new ColumnDict(ImmutableMap.of(
                    ByteBuffer.wrap("a".getBytes(StandardCharsets.UTF_8)), 1), Long.MAX_VALUE, Long.MAX_VALUE);
            AtomicBoolean loadAfterCopy = new AtomicBoolean();
            new MockUp<MockDictManager>() {
                @Mock
                public Optional<ColumnDict> getGlobalDict(long tableId, ColumnId columnName) {
                    if (loadAfterCopy.get()) {
                        physical.updateVisibleVersion(physical.getVisibleVersion() + 1);
                    }
                    return Optional.of(collectedLater);
                }
            };
            Assertions.assertTrue(getFragmentPlan(sql).contains("Decode"),
                    "a later dict while nothing read moved is used");
            loadAfterCopy.set(true);
            String plan = getFragmentPlan(sql);
            Assertions.assertTrue(plan.contains("partitions=1/1"), plan);
            Assertions.assertFalse(plan.contains("Decode"), plan);
        } finally {
            physical.updateVisibleVersion(version, versionTime);
            FeConstants.runningUnitTest = runningUnitTest;
        }
    }

    @Test
    public void testDecodeNodeRewrite6() throws Exception {
        String sql = "select count(S_ADDRESS) from supplier";
        String plan = getFragmentPlan(sql);
        assertNotContains(plan, "DecodeNode");
        Assertions.assertTrue(plan.contains("count(10: S_ADDRESS)"));

        sql = "select count(distinct S_ADDRESS) from supplier";
        connectContext.getSessionVariable().setNewPlanerAggStage(4);
        plan = getFragmentPlan(sql);
        assertNotContains(plan, "DecodeNode");
        Assertions.assertTrue(plan.contains("count(10: S_ADDRESS)"));
        Assertions.assertTrue(plan.contains("HASH_PARTITIONED: 10: S_ADDRESS"));
        connectContext.getSessionVariable().setNewPlanerAggStage(0);
    }

    @Test
    public void testDecodeNodeRewrite7() throws Exception {
        String sql = "select S_ADDRESS, count(S_ADDRESS) from supplier group by S_ADDRESS";
        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  2:Decode\n" +
                "  |  <dict id 10> : <string id 3>"));
        String thrift = getThriftPlan(sql);
        Assertions.assertTrue(thrift.contains("TGlobalDict(columnId:10, strings:[6D 6F 63 6B], ids:[1]"));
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
                "  |  * count-->[0.0, 1.0, 0.0, 8.0, 1.0] ESTIMATE"));
    }

    @Test
    public void testDecodeRewrite9Scan() throws Exception {
        String sql = "select S_ADDRESS from supplier";
        String plan = getFragmentPlan(sql);
        assertNotContains(plan, "DecodeNode");
    }

    @Test
    public void testDecodeNodeRewriteTwoPaseDistinct() throws Exception {
        connectContext.getSessionVariable().setNewPlanerAggStage(2);
        String sql = "select count(distinct S_ADDRESS), count(distinct S_NATIONKEY) from supplier";
        String plan = getVerboseExplain(sql);
        Assertions.assertTrue(plan.contains("3:AGGREGATE (merge finalize)\n" +
                "  |  aggregate: multi_distinct_count[([9: count, VARBINARY, false]); " +
                "args: INT; result: BIGINT; args nullable: true; result nullable: false], " +
                "multi_distinct_count[([10: count, VARBINARY, false]); args: INT; result: BIGINT; " +
                "args nullable: true; result nullable: false]"));
        connectContext.getSessionVariable().setNewPlanerAggStage(0);
    }

    @Test
    public void testDecodeNodeRewriteTwoPhaseAgg() throws Exception {
        String sql = "select lower(upper(S_ADDRESS)) as a, upper(S_ADDRESS) as b, count(*) from supplier group by a,b";
        connectContext.getSessionVariable().setNewPlanerAggStage(2);
        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  1:Project\n" +
                "  |  <slot 13> : DictDefine(12: S_ADDRESS, [lower(upper(<place-holder>))])\n" +
                "  |  <slot 14> : DictDefine(12: S_ADDRESS, [upper(<place-holder>)])"));
        Assertions.assertFalse(plan.contains("common expressions"));
        plan = getThriftPlan(sql);
        Assertions.assertTrue(plan.contains("global_dicts:[TGlobalDict(columnId:12, strings:[6D 6F 63 6B], ids:[1]"));

        sql = "select count(*) from supplier group by S_ADDRESS";
        plan = getFragmentPlan(sql);
        assertNotContains(plan, "DecodeNode");
        Assertions.assertTrue(plan.contains("  3:AGGREGATE (merge finalize)\n" +
                "  |  output: count(9: count)\n" +
                "  |  group by: 10: S_ADDRESS"));

        sql = "select count(*) from supplier group by S_ADDRESS";
        plan = getThriftPlan(sql);
        Assertions.assertTrue(plan.contains("global_dicts:[TGlobalDict(columnId:10, strings:[6D 6F 63 6B], ids:[1]"));
        Assertions.assertTrue(plan.contains("partition:TDataPartition(type:RANDOM, partition_exprs:[]), " +
                "query_global_dicts:[TGlobalDict(columnId:10, strings:[6D 6F 63 6B], ids:[1]"));

        sql = "select count(distinct S_NATIONKEY) from supplier group by S_ADDRESS";
        plan = getThriftPlan(sql);
        Assertions.assertTrue(plan.contains(
                "partition:TDataPartition(type:RANDOM, partition_exprs:[]), " +
                        "query_global_dicts:[TGlobalDict(columnId:10, strings:[6D 6F 63 6B], ids:[1]"), plan);

        connectContext.getSessionVariable().setNewPlanerAggStage(0);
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
        String sql = "select count(*), S_ADDRESS from supplier group by S_ADDRESS";
        String plan = getThriftPlan(sql);
        Assertions.assertTrue(plan.contains("node_type:DECODE_NODE, num_children:1, limit:-1, row_tuples:[3]"));
        connectContext.getSessionVariable().setNewPlanerAggStage(0);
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
        assertNotContains(plan, "DecodeNode");
    }

    @Test
    public void testLike() throws Exception {
        String sql = "select count(*) from supplier where S_ADDRESS like 'k' AND S_ADDRESS like S_COMMENT";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "DictDecode(12: S_ADDRESS, [<place-holder> = 'k'])");
    }

    @Test
    public void testAggHaving() throws Exception {
        String sql = "select count(*) from supplier group by S_ADDRESS having S_ADDRESS = 'kks' ";
        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("DictDecode(10: S_ADDRESS, [<place-holder> = 'kks'])"));
        Assertions.assertTrue(plan.contains("group by: 10: S_ADDRESS"));

        sql = "select count(*) as b from supplier group by S_ADDRESS having b > 3";
        plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  |  group by: 10: S_ADDRESS\n" +
                "  |  having: 9: count > 3"), plan);
        // test couldn't push down predicate
        sql = "select sum(S_NATIONKEY) a, sum(S_ACCTBAL) as b, S_ADDRESS as c from supplier group by S_ADDRESS " +
                "having a < b*1.2 or c not like '%open%'";
        plan = getFragmentPlan(sql);
        assertNotContains(plan, "DecodeNode");

        // test couldn't push down having predicate
        sql = "SELECT count(*) a FROM supplier having max(S_ADDRESS)='123'";
        plan = getFragmentPlan(sql);
        assertNotContains(plan, "DecodeNode");
    }

    @Test
    public void testJoinGlobalDict() throws Exception {
        String sql =
                "select part_v2.P_COMMENT from lineitem join part_v2 " +
                        "on L_PARTKEY = p_partkey where p_mfgr = 'MFGR#1' or p_mfgr = 'MFGR#2';";
        String plan = getThriftPlan(sql);
        Assertions.assertTrue(plan.contains("dict_string_id_to_int_ids:{}"));
        Assertions.assertTrue(plan.contains("DictDecode(28: P_MFGR, [<place-holder> IN ('MFGR#1', 'MFGR#2')])"), plan);
        Assertions.assertTrue(plan.contains("RESULT_SINK, result_sink:TResultSink(type:MYSQL_PROTOCAL, " +
                "is_binary_row:false)), partition:TDataPartition(type:RANDOM, partition_exprs:[]), " +
                "query_global_dicts:[TGlobalDict(columnId:28"), plan);
    }

    @Test
    public void testCountDistinctMultiColumns() throws Exception {
        FeConstants.runningUnitTest = true;
        String sql = "select count(distinct S_SUPPKEY, S_COMMENT) from supplier";
        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("2:Decode\n" +
                "  |  <dict id 10> : <string id 7>"));
        assertContains(plan, ":AGGREGATE (update serialize)\n" +
                "  |  output: count(if(1: S_SUPPKEY IS NULL, NULL, 7: S_COMMENT))");

        sql = "select count(distinct S_ADDRESS, S_COMMENT) from supplier";
        plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("4:Decode\n" +
                "  |  <dict id 10> : <string id 3>\n" +
                "  |  <dict id 11> : <string id 7>"));
        Assertions.assertTrue(plan.contains(" 5:AGGREGATE (update serialize)\n" +
                "  |  output: count(if(3: S_ADDRESS IS NULL, NULL, 7: S_COMMENT))"));
        FeConstants.runningUnitTest = false;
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

        assertContains(plan, "  2:SORT\n" +
                "  |  order by: [20, INT, false] ASC, [2, INT, false] ASC");
        Assertions.assertTrue(plan.contains("  1:PARTITION-TOP-N\n" +
                "  |  partition by: [20: L_COMMENT, INT, false] "), plan);
        Assertions.assertTrue(plan.contains("  |  order by: [20, INT, false] ASC, [2, INT, false] ASC"));

        // row number
        sql = "select * from (select L_COMMENT,l_quantity, row_number() over " +
                "(partition by L_COMMENT order by l_quantity desc) rn from lineitem )t where rn <= 10;";
        plan = getCostExplain(sql);
        assertContains(plan, "  1:PARTITION-TOP-N\n" +
                "  |  partition by: [19: L_COMMENT, INT, false] \n" +
                "  |  partition limit: 10\n" +
                "  |  order by: [19, INT, false] ASC, [5, DOUBLE, false] DESC\n" +
                "  |  offset: 0");

        // rank
        sql = "select * from (select L_COMMENT,l_quantity, rank() over " +
                "(partition by L_COMMENT order by l_quantity desc) rn from lineitem )t where rn <= 10;";
        plan = getCostExplain(sql);
        assertContains(plan, "  1:PARTITION-TOP-N\n" +
                "  |  type: RANK\n" +
                "  |  partition by: [19: L_COMMENT, INT, false] \n" +
                "  |  partition limit: 10\n" +
                "  |  order by: [19, INT, false] ASC, [5, DOUBLE, false] DESC");

        // mul-column partition by
        sql = "select * from (select L_COMMENT,l_quantity, rank() over " +
                "(partition by L_COMMENT, l_shipmode order by l_quantity desc) rn from lineitem )t where rn <= 10;";
        plan = getCostExplain(sql);
        assertContains(plan, "  1:PARTITION-TOP-N\n" +
                "  |  type: RANK\n" +
                "  |  partition by: [19: L_COMMENT, INT, false] , [15: L_SHIPMODE, CHAR, false] \n" +
                "  |  partition limit: 10\n" +
                "  |  order by: [19, INT, false] ASC, [15, VARCHAR, false] ASC, [5, DOUBLE, false] DESC\n" +
                "  |  offset: 0");
    }

    @Test
    public void testNoDecode() throws Exception {
        String sql = "select *, to_bitmap(S_SUPPKEY) from supplier limit 1";
        String plan = getFragmentPlan(sql);
        assertNotContains(plan, "DecodeNode");

        sql = "select hex(10), s_address from supplier";
        plan = getFragmentPlan(sql);
        assertNotContains(plan, "DecodeNode");

        sql = "SELECT SUM(count) FROM (SELECT CAST((CAST((((\"C\")||(CAST(s_address AS STRING ) ))) " +
                "BETWEEN (((\"T\")||(\"\"))) AND (\"\") AS BOOLEAN) = true) " +
                "AND (CAST((((\"C\")||(CAST(s_address AS STRING ) ))) BETWEEN (((\"T\")||(\"\"))) " +
                "AND (\"\") AS BOOLEAN) IS NOT NULL) AS INT) as count FROM supplier ) t;";
        plan = getFragmentPlan(sql);
        assertNotContains(plan, "DecodeNode");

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
    public void testCTEWithDecode() throws Exception {
        connectContext.getSessionVariable().setCboCteReuse(true);
        connectContext.getSessionVariable().setEnablePipelineEngine(true);
        connectContext.getSessionVariable().setCboCTERuseRatio(0);
        String sql = "with v1 as( select S_ADDRESS a, count(*) b from supplier group by S_ADDRESS) " +
                "select x1.a, x1.b from v1 x1 join v1 x2 on x1.a=x2.a";
        String plan = getThriftPlan(sql);
        Assertions.assertTrue(
                plan.contains("query_global_dicts:[TGlobalDict(columnId:28, strings:[6D 6F 63 6B], ids:[1]"));
        connectContext.getSessionVariable().setCboCteReuse(false);
        connectContext.getSessionVariable().setEnablePipelineEngine(false);
    }

    @Test
    public void testMetaScan() throws Exception {
        String sql = "select max(v1), min(v1) from t0 [_META_]";
        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  0:MetaScan\n" +
                "     Table: t0\n" +
                "     <id 6> : max_v1\n" +
                "     <id 7> : min_v1"));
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
                "     <id 15> : min_t1d"));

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
    public void testMetaScanWithTabletHint() throws Exception {
        // Get actual tablet ID from test_all_type table
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState()
                .getLocalMetastore().getDb("test").getTable("test_all_type");
        Partition partition = table.getPartitions().iterator().next();
        MaterializedIndex index = partition.getDefaultPhysicalPartition().getLatestBaseIndex();
        long actualTabletId = index.getTablets().get(0).getId();

        String sql = "select max(t1c), min(t1d) from test_all_type tablet(" + actualTabletId + ") [_META_]";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "0:MetaScan");
        assertContains(plan, "Table: test_all_type");
        assertContains(plan, "TabletIds: [" + actualTabletId + "]");
    }

    @Test
    public void testMetaScanWithMultipleTabletHints() throws Exception {
        // Get actual tablet IDs from test_all_type table
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState()
                .getLocalMetastore().getDb("test").getTable("test_all_type");
        List<Long> tabletIds = new ArrayList<>();
        for (Partition partition : table.getPartitions()) {
            MaterializedIndex index = partition.getDefaultPhysicalPartition().getLatestBaseIndex();
            for (Tablet tablet : index.getTablets()) {
                tabletIds.add(tablet.getId());
                if (tabletIds.size() >= 2) {
                    break;
                }
            }
            if (tabletIds.size() >= 2) {
                break;
            }
        }

        String sql = "select max(t1c), min(t1d) from test_all_type tablet(" +
                tabletIds.get(0) + ", " + tabletIds.get(1) + ") [_META_]";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "0:MetaScan");
        assertContains(plan, "Table: test_all_type");
    }

    @Test
    public void testMetaScanWithInvalidTabletHint() throws Exception {
        // Test that invalid tablet ID returns empty result (no tablets scanned)
        String sql = "select max(t1c), min(t1d) from test_all_type tablet(99999) [_META_]";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "MetaScan");
        // TabletIds should show empty list when hint provided but no match
        assertContains(plan, "TabletIds: []");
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
    public void testInformationFunc() throws Exception {
        String sql = "select if(current_role = 'root', concat(S_ADDRESS, 'ccc'), '***') from supplier order by 1";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "2:SORT\n" +
                "  |  order by: <slot 11> 11: if ASC\n" +
                "  |  offset: 0\n" +
                "  |  \n" +
                "  1:Project\n" +
                "  |  <slot 11> : DictDefine(10: S_ADDRESS, [concat(<place-holder>, 'ccc')])");
    }

    @Test
    public void testJoinWithMinMaxAgg() throws Exception {
        String sql = "\n" +
                "\n" +
                "with agged_supplier as (\n" +
                "    select S_NAME, max(S_ADDRESS) as mx_addr from supplier_nullable group by S_NAME\n" +
                "),\n" +
                "agged_supplier_1 as (\n" +
                "    select l.S_NAME, l.mx_addr mx_addr from agged_supplier l left join " +
                "[shuffle] supplier_nullable r on l.S_NAME=r.S_NAME\n" +
                "),\n" +
                "agged_supplier_2 as (\n" +
                "  select S_NAME, if(mx_addr = 'key', 'key2', S_NAME) mx_addr from agged_supplier_1 l\n" +
                "),\n" +
                "agged_supplier_4 as (\n" +
                "  select S_NAME, mx_addr from agged_supplier_2 l group by S_NAME,mx_addr\n" +
                "),\n" +
                "agged_supplier_5 as (\n" +
                "    select l.S_NAME, l.mx_addr from agged_supplier_4 l join supplier_nullable r\n" +
                ")\n" +
                "select l.S_NAME,l.mx_addr from agged_supplier_5 l \n" +
                "left join [shuffle] supplier_nullable z on l.S_NAME = z.S_NAME and l.mx_addr = z.S_ADDRESS\n" +
                ";";
        String plan = getCostExplain(sql);
        assertContains(plan, "  1:AGGREGATE (update finalize)\n" +
                "  |  aggregate: max[([38: S_ADDRESS, INT, true]); args: INT; " +
                "result: INT; args nullable: true; result nullable: true]\n" +
                "  |  group by: [2: S_NAME, CHAR, false]\n" +
                "  |  cardinality: 1\n" +
                "  |  column statistics: \n" +
                "  |  * S_NAME-->[-Infinity, Infinity, 0.0, 1.0, 1.0] UNKNOWN\n" +
                "  |  * max-->[-Infinity, Infinity, 0.0, 1.0, 1.0] UNKNOWN\n" +
                "  |  ");
    }


    @Test
    public void testNestedStringFunc() throws Exception {
        String sql = "SELECT CASE WHEN S_ADDRESS = '' THEN '' ELSE SUBSTR(MD5(S_ADDRESS), 1, 3) END AS value FROM supplier;";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "if(DictDecode(10: S_ADDRESS, [<place-holder> = '']), ''," +
                " substr(md5(DictDecode(10: S_ADDRESS, [<place-holder>])), 1, 3))");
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
    public void testRuntimeFilterOnProjectWithDictExpr() throws Exception {
        String sql = "WITH \n" +
                "   w1 AS (\n" +
                "     SELECT CASE\n" +
                "         WHEN P_NAME = 'a' THEN 'a1'\n" +
                "         WHEN P_BRAND = 'b' THEN 'b1'\n" +
                "         ELSE 'c1'\n" +
                "      END as P_NAME2, P_NAME from part_v2\n" +
                "      UNION ALL\n" +
                "      SELECT P_NAME, P_NAME from part_v2\n" +
                ")\n" +
                "SELECT count(1) \n" +
                "FROM  \n" +
                "   w1 t1 \n" +
                "   JOIN [broadcast] part_v2 t2 ON t1.P_NAME2 = t2.P_NAME AND t1.P_NAME = t2.P_NAME;";
        String plan = getCostExplain(sql);
        assertContains(plan, "  3:EXCHANGE\n"
                + "     distribution type: ROUND_ROBIN\n"
                + "     cardinality: 1\n"
                + "     probe runtime filters:\n"
                + "     - filter_id = 0, probe_expr = (11: case)\n"
                + "     - filter_id = 1, probe_expr = (2: P_NAME)");
    }

    // an ARRAY-returning expr must not define a dictionary: the BE reads the result as a BinaryColumn and crashes
    @Test
    public void testNoDictDefineForArrayResultOnScalarDictColumn() throws Exception {
        String sql = "select upper(S_ADDRESS) as t from supplier limit 10";
        assertContains(getVerboseExplain(sql), "DictDefine");

        sql = "select case S_ADDRESS when 'a' then ['123','1234'] end as t from supplier limit 10";
        assertNotContains(getVerboseExplain(sql), "DictDefine");

        sql = "select case S_ADDRESS when 'a' then ['123','1234'] else ['x'] end as t from supplier limit 10";
        assertNotContains(getVerboseExplain(sql), "DictDefine");

        sql = "select if(S_ADDRESS = 'a', ['123','1234'], null) as t from supplier limit 10";
        assertNotContains(getVerboseExplain(sql), "DictDefine");

        sql = "select coalesce(if(S_ADDRESS = 'a', ['1'], null), ['2']) as t from supplier limit 10";
        assertNotContains(getVerboseExplain(sql), "DictDefine");
    }

}
