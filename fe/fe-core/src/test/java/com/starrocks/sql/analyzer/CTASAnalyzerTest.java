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

package com.starrocks.sql.analyzer;

import com.starrocks.catalog.Column;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Table;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.FeConstants;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.AggregateType;
import com.starrocks.sql.ast.ColumnDef;
import com.starrocks.sql.ast.CreateDbStmt;
import com.starrocks.sql.ast.CreateTableAsSelectStmt;
import com.starrocks.sql.ast.CreateTableStmt;
import com.starrocks.sql.ast.KeysDesc;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.RandomDistributionDesc;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.TypeDef;
import com.starrocks.sql.optimizer.statistics.CachedStatisticStorage;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.StatisticStorage;
import com.starrocks.statistic.StatsConstants;
import com.starrocks.type.GeoType;
import com.starrocks.type.GeoTypeDescriptor;
import com.starrocks.type.IntegerType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.ScalarType;
import com.starrocks.type.StringType;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.List;
import java.util.Map;

import static com.starrocks.sql.optimizer.statistics.CachedStatisticStorageTest.DEFAULT_CREATE_TABLE_TEMPLATE;
import static com.starrocks.type.GeoTypeDescriptor.EdgeAlgorithm.PLANAR;
import static com.starrocks.type.GeoTypeDescriptor.EdgeAlgorithm.SPHERICAL;
import static com.starrocks.type.GeoTypeDescriptor.LogicalType.GEOGRAPHY;
import static com.starrocks.type.GeoTypeDescriptor.LogicalType.GEOMETRY;

public class CTASAnalyzerTest {
    private static ConnectContext connectContext;
    private static StarRocksAssert starRocksAssert;

    @BeforeAll
    public static void beforeClass() throws Exception {
        FeConstants.runningUnitTest = true;
        Config.alter_scheduler_interval_millisecond = 100;
        Config.dynamic_partition_enable = true;
        Config.dynamic_partition_check_interval_seconds = 1;
        UtFrameUtils.createMinStarRocksCluster();
        UtFrameUtils.addMockBackend(10002);
        UtFrameUtils.addMockBackend(10003);
        // create connect context
        connectContext = UtFrameUtils.createDefaultCtx();
        starRocksAssert = new StarRocksAssert(connectContext);

        // create statistic
        CreateDbStmt dbStmt = new CreateDbStmt(false, StatsConstants.STATISTICS_DB_NAME);
        try {
            GlobalStateMgr.getCurrentState().getLocalMetastore().createDb(dbStmt.getFullDbName());
        } catch (DdlException e) {
            return;
        }
        starRocksAssert.useDatabase(StatsConstants.STATISTICS_DB_NAME);
        starRocksAssert.withTable(DEFAULT_CREATE_TABLE_TEMPLATE);

        starRocksAssert.withDatabase("ctas").useDatabase("ctas")
                .withTable("create table test(c1 varchar(10),c2 varchar(10)) DISTRIBUTED BY HASH(c1) " +
                        "BUCKETS 8 PROPERTIES (\"replication_num\" = \"1\" );")
                .withTable("create table test_notnull(c1 varchar(10) not null, c2 varchar(10) not null) " +
                        "DISTRIBUTED BY HASH(c1) BUCKETS 8 PROPERTIES (\"replication_num\" = \"1\" );")
                .withTable("create table test3(c1 varchar(10),c2 varchar(10)) DISTRIBUTED BY HASH(c1) " +
                        "BUCKETS 8 PROPERTIES (\"replication_num\" = \"1\" );")
                .withTable("CREATE TABLE `lineorder` (\n" +
                        "  `lo_orderdate` date NOT NULL COMMENT \"\",\n" +
                        "  `lo_orderkey` int(11) NOT NULL COMMENT \"\",\n" +
                        "  `lo_linenumber` tinyint(4) NOT NULL COMMENT \"\",\n" +
                        "  `lo_custkey` int(11) NOT NULL COMMENT \"\",\n" +
                        "  `lo_partkey` int(11) NOT NULL COMMENT \"\",\n" +
                        "  `lo_suppkey` int(11) NOT NULL COMMENT \"\",\n" +
                        "  `lo_orderpriority` varchar(16) NULL COMMENT \"\",\n" +
                        "  `lo_shippriority` tinyint(4) NULL COMMENT \"\",\n" +
                        "  `lo_quantity` tinyint(4) NOT NULL COMMENT \"\",\n" +
                        "  `lo_extendedprice` int(11) NOT NULL COMMENT \"\",\n" +
                        "  `lo_ordtotalprice` int(11) NOT NULL COMMENT \"\",\n" +
                        "  `lo_discount` tinyint(4) NOT NULL COMMENT \"\",\n" +
                        "  `lo_revenue` int(11) NOT NULL COMMENT \"\",\n" +
                        "  `lo_supplycost` int(11) NOT NULL COMMENT \"\",\n" +
                        "  `lo_tax` tinyint(4) NOT NULL COMMENT \"\",\n" +
                        "  `lo_commitdate` int(11) NOT NULL COMMENT \"\",\n" +
                        "  `lo_shipmode` varchar(11) NOT NULL COMMENT \"\"\n" +
                        ") ENGINE=OLAP \n" +
                        "DUPLICATE KEY(`lo_orderdate`, `lo_orderkey`)\n" +
                        "COMMENT \"OLAP\"\n" +
                        "PARTITION BY RANGE(`lo_orderdate`)\n" +
                        "(PARTITION p1 VALUES [('1900-01-01'), ('1993-01-01')),\n" +
                        "PARTITION p2 VALUES [('1993-01-01'), ('1994-01-01')),\n" +
                        "PARTITION p3 VALUES [('1994-01-01'), ('1995-01-01')),\n" +
                        "PARTITION p4 VALUES [('1995-01-01'), ('1996-01-01')),\n" +
                        "PARTITION p5 VALUES [('1996-01-01'), ('1997-01-01')),\n" +
                        "PARTITION p6 VALUES [('1997-01-01'), ('1998-01-01')),\n" +
                        "PARTITION p7 VALUES [('1998-01-01'), ('1999-01-01')))\n" +
                        "DISTRIBUTED BY HASH(`lo_orderkey`) BUCKETS 96 \n" +
                        "PROPERTIES (\n" +
                        "\"replication_num\" = \"1\",\n" +
                        "\"colocate_with\" = \"groupc1\",\n" +
                        "\"in_memory\" = \"false\"\n" +
                        ");")
                .withTable("CREATE TABLE `customer` (\n" +
                        "  `c_custkey` int(11) NOT NULL COMMENT \"\",\n" +
                        "  `c_name` varchar(26) NOT NULL COMMENT \"\",\n" +
                        "  `c_address` varchar(41) NOT NULL COMMENT \"\",\n" +
                        "  `c_city` varchar(11) NOT NULL COMMENT \"\",\n" +
                        "  `c_nation` varchar(16) NOT NULL COMMENT \"\",\n" +
                        "  `c_region` varchar(13) NOT NULL COMMENT \"\",\n" +
                        "  `c_phone` varchar(16) NOT NULL COMMENT \"\",\n" +
                        "  `c_mktsegment` varchar(11) NOT NULL COMMENT \"\"\n" +
                        ") ENGINE=OLAP \n" +
                        "DUPLICATE KEY(`c_custkey`)\n" +
                        "COMMENT \"OLAP\"\n" +
                        "DISTRIBUTED BY HASH(`c_custkey`) BUCKETS 12 \n" +
                        "PROPERTIES (\n" +
                        "\"replication_num\" = \"1\",\n" +
                        "\"colocate_with\" = \"groupa2\",\n" +
                        "\"in_memory\" = \"false\"\n" +
                        ");")
                .withTable("CREATE TABLE `supplier` (\n" +
                        "  `s_suppkey` int(11) NOT NULL COMMENT \"\",\n" +
                        "  `s_name` varchar(26) NOT NULL COMMENT \"\",\n" +
                        "  `s_address` varchar(26) NOT NULL COMMENT \"\",\n" +
                        "  `s_city` varchar(11) NOT NULL COMMENT \"\",\n" +
                        "  `s_nation` varchar(16) NOT NULL COMMENT \"\",\n" +
                        "  `s_region` varchar(13) NOT NULL COMMENT \"\",\n" +
                        "  `s_phone` varchar(16) NOT NULL COMMENT \"\"\n" +
                        ") ENGINE=OLAP \n" +
                        "DUPLICATE KEY(`s_suppkey`)\n" +
                        "COMMENT \"OLAP\"\n" +
                        "DISTRIBUTED BY HASH(`s_suppkey`) BUCKETS 12 \n" +
                        "PROPERTIES (\n" +
                        "\"replication_num\" = \"1\",\n" +
                        "\"colocate_with\" = \"groupa4\",\n" +
                        "\"in_memory\" = \"false\"\n" +
                        ");")
                .withTable("CREATE TABLE `part` (\n" +
                        "  `p_partkey` int(11) NOT NULL COMMENT \"\",\n" +
                        "  `p_name` varchar(23) NOT NULL COMMENT \"\",\n" +
                        "  `p_mfgr` varchar(7) NOT NULL COMMENT \"\",\n" +
                        "  `p_category` varchar(8) NOT NULL COMMENT \"\",\n" +
                        "  `p_brand` varchar(10) NOT NULL COMMENT \"\",\n" +
                        "  `p_color` varchar(12) NOT NULL COMMENT \"\",\n" +
                        "  `p_type` varchar(26) NOT NULL COMMENT \"\",\n" +
                        "  `p_size` tinyint(4) NOT NULL COMMENT \"\",\n" +
                        "  `p_container` varchar(11) NOT NULL COMMENT \"\"\n" +
                        ") ENGINE=OLAP \n" +
                        "DUPLICATE KEY(`p_partkey`)\n" +
                        "COMMENT \"OLAP\"\n" +
                        "DISTRIBUTED BY HASH(`p_partkey`) BUCKETS 12 \n" +
                        "PROPERTIES (\n" +
                        "\"replication_num\" = \"1\",\n" +
                        "\"colocate_with\" = \"groupa5\",\n" +
                        "\"in_memory\" = \"false\"\n" +
                        ");")
                .withTable("CREATE TABLE `duplicate_table_with_null` (\n" +
                        "    `k1`  date,\n" +
                        "    `k2`  datetime,\n" +
                        "    `k3`  char(20),\n" +
                        "    `k4`  varchar(20),\n" +
                        "    `k5`  boolean,\n" +
                        "    `k6`  tinyint,\n" +
                        "    `k7`  smallint,\n" +
                        "    `k8`  int,\n" +
                        "    `k9`  bigint,\n" +
                        "    `k10` largeint,\n" +
                        "    `k11` float,\n" +
                        "    `k12` double,\n" +
                        "    `k13` decimal(27,9)\n" +
                        ") ENGINE=OLAP\n" +
                        "DUPLICATE KEY(`k1`, `k2`, `k3`, `k4`, `k5`)\n" +
                        "COMMENT \"OLAP\"\n" +
                        "DISTRIBUTED BY HASH(`k1`, `k2`, `k3`) BUCKETS 3\n" +
                        "PROPERTIES (\n" +
                        "    \"replication_num\" = \"1\"\n" +
                        ");")
                .withView("CREATE VIEW v1(vc1,vc2) as select k1+1,k2 from duplicate_table_with_null");
    }

    @Test
    public void testSimpleCase() throws Exception {
        ConnectContext ctx = starRocksAssert.getCtx();
        String ctassql1 = "create table test2 as select * from test;";

        UtFrameUtils.parseStmtWithNewParser(ctassql1, ctx);

        String ctassql2 = "create table test6 as select c1+c2 as cr from test3;";

        UtFrameUtils.parseStmtWithNewParser(ctassql2, ctx);

        String ctassql3 = "create table t1 as select k1,k2,k3,k4,k5,k6,k7,k8 from duplicate_table_with_null;";

        UtFrameUtils.parseStmtWithNewParser(ctassql3, ctx);
    }

    @Test
    public void testSelectColumn() throws Exception {
        ConnectContext ctx = starRocksAssert.getCtx();

        String sql = "create table t2 as select k1 as a,k2 as b from duplicate_table_with_null t2;";

        StatisticStorage storage = new CachedStatisticStorage();
        Table table = ctx.getGlobalStateMgr().getLocalMetastore().getDb("ctas")
                .getTable("duplicate_table_with_null");
        ColumnStatistic k1cs = new ColumnStatistic(1.5928416E9, 1.5982848E9,
                1.5256461111280627E-4, 4.0, 64.0);
        ColumnStatistic k2cs = new ColumnStatistic(1.5928416E9, 1.598350335E9,
                1.5256461111280627E-4, 8.0, 66109.0);
        storage.addColumnStatistic(table, "k1", k1cs);
        storage.addColumnStatistic(table, "k2", k2cs);

        ctx.getGlobalStateMgr().setStatisticStorage(storage);

        UtFrameUtils.parseStmtWithNewParser(sql, ctx);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "false | select 1 as id",
            "false | select * from (select 1 as id) s",
            "false | with s as (select 1 as id) select * from s",
            "false | with s(id) as (select 1), t as (select * from s) select * from (select * from t) d",
            "false | select * from (values (1), (2)) v(id)",
            "true | select * from (values (1), (null)) v(id)",
            "false | select id from (values (1, 10), (2, null)) v(id, amount)",
            "true | select * from (select 1 as id union all select cast(null as int)) s",
            "true | with s as (select 1 as id union all select cast(null as int)) select * from s",
            "true | select r.id from (select 1 as id) l left join (select 2 as id) r on l.id = r.id"
    })
    public void testCtasPreservesQueryOutputNullability(boolean nullable, String query) throws Exception {
        CreateTableAsSelectStmt ctas = (CreateTableAsSelectStmt) UtFrameUtils.parseStmtWithNewParser(
                "create table ctas_nullability as " + query, starRocksAssert.getCtx());

        Assertions.assertEquals(nullable, ctas.getCreateTableStmt().getColumns().get(0).isAllowNull(), query);
    }

    @Test
    public void testCTASWithDatePartition() throws Exception {
        ConnectContext ctx = starRocksAssert.getCtx();
        String partitionSQL = "create table test2 " +
                "PARTITION BY RANGE(`k1`)(" +
                "START (\"2021-03-01\") END (\"2022-04-01\") EVERY (INTERVAL 1 MONTH)\n" +
                ") AS select k1 from duplicate_table_with_null;";

        UtFrameUtils.parseStmtWithNewParser(partitionSQL, ctx);
    }

    @Test
    public void testTPCH() throws Exception {
        ConnectContext ctx = starRocksAssert.getCtx();
        String ctastpch = "CREATE TABLE lineorder_flat \n" +
                "    AS SELECT\n" +
                "    l.LO_ORDERKEY AS LO_ORDERKEY_1,\n" +
                "    l.LO_LINENUMBER AS LO_LINENUMBER,\n" +
                "    l.LO_CUSTKEY AS LO_CUSTKEY,\n" +
                "    l.LO_PARTKEY AS LO_PARTKEY,\n" +
                "    l.LO_SUPPKEY AS LO_SUPPKEY,\n" +
                "    l.LO_ORDERDATE AS LO_ORDERDATE,\n" +
                "    l.LO_ORDERPRIORITY AS LO_ORDERPRIORITY,\n" +
                "    l.LO_SHIPPRIORITY AS LO_SHIPPRIORITY,\n" +
                "    l.LO_QUANTITY AS LO_QUANTITY,\n" +
                "    l.LO_EXTENDEDPRICE AS LO_EXTENDEDPRICE,\n" +
                "    l.LO_ORDTOTALPRICE AS LO_ORDTOTALPRICE,\n" +
                "    l.LO_DISCOUNT AS LO_DISCOUNT,\n" +
                "    l.LO_REVENUE AS LO_REVENUE,\n" +
                "    l.LO_SUPPLYCOST AS LO_SUPPLYCOST,\n" +
                "    l.LO_TAX AS LO_TAX,\n" +
                "    l.LO_COMMITDATE AS LO_COMMITDATE,\n" +
                "    l.LO_SHIPMODE AS LO_SHIPMODE,\n" +
                "    c.C_NAME AS C_NAME,\n" +
                "    c.C_ADDRESS AS C_ADDRESS,\n" +
                "    c.C_CITY AS C_CITY,\n" +
                "    c.C_NATION AS C_NATION,\n" +
                "    c.C_REGION AS C_REGION,\n" +
                "    c.C_PHONE AS C_PHONE,\n" +
                "    c.C_MKTSEGMENT AS C_MKTSEGMENT,\n" +
                "    s.S_NAME AS S_NAME,\n" +
                "    s.S_ADDRESS AS S_ADDRESS,\n" +
                "    s.S_CITY AS S_CITY,\n" +
                "    s.S_NATION AS S_NATION,\n" +
                "    s.S_REGION AS S_REGION,\n" +
                "    s.S_PHONE AS S_PHONE,\n" +
                "    p.P_NAME AS P_NAME,\n" +
                "    p.P_MFGR AS P_MFGR,\n" +
                "    p.P_CATEGORY AS P_CATEGORY,\n" +
                "    p.P_BRAND AS P_BRAND,\n" +
                "    p.P_COLOR AS P_COLOR,\n" +
                "    p.P_TYPE AS P_TYPE,\n" +
                "    p.P_SIZE AS P_SIZE,\n" +
                "    p.P_CONTAINER AS P_CONTAINER\n" +
                "FROM lineorder AS l\n" +
                "INNER JOIN customer AS c ON c.C_CUSTKEY = l.LO_CUSTKEY\n" +
                "INNER JOIN supplier AS s ON s.S_SUPPKEY = l.LO_SUPPKEY\n" +
                "INNER JOIN part AS p ON p.P_PARTKEY = l.LO_PARTKEY;";
        UtFrameUtils.parseStmtWithNewParser(ctastpch, ctx);
    }

    @Test
    public void testVariousDataTypes() throws Exception {
        ConnectContext ctx = starRocksAssert.getCtx();
        starRocksAssert.withTable("" +
                "CREATE TABLE `t2` (\n" +
                "  `c_2_0` bigint(20) NOT NULL COMMENT \"\",\n" +
                "  `c_2_1` datetime NOT NULL COMMENT \"\",\n" +
                "  `c_2_2` int(11) NOT NULL COMMENT \"\",\n" +
                "  `c_2_3` varchar(1) NULL COMMENT \"\",\n" +
                "  `c_2_4` decimal64(13, 2) NOT NULL COMMENT \"\",\n" +
                "  `c_2_5` decimal128(28, 18) NULL COMMENT \"\",\n" +
                "  `c_2_6` varchar(1) NOT NULL COMMENT \"\",\n" +
                "  `c_2_7` date NOT NULL COMMENT \"\",\n" +
                "  `c_2_8` boolean NOT NULL COMMENT \"\",\n" +
                "  `c_2_9` smallint(6) NULL COMMENT \"\",\n" +
                "  `c_2_10` char(21) NOT NULL COMMENT \"\",\n" +
                "  `c_2_11` decimal128(30, 9) NULL COMMENT \"\",\n" +
                "  `c_2_12` boolean NOT NULL COMMENT \"\",\n" +
                "  `c_2_13` percentile PERCENTILE_UNION NOT NULL COMMENT \"\",\n" +
                "  `c_2_14` varchar(31) MAX NULL COMMENT \"\",\n" +
                "  `c_2_15` decimal128(25, 6) SUM NOT NULL COMMENT \"\"\n" +
                ") ENGINE=OLAP\n" +
                "AGGREGATE KEY(`c_2_0`, `c_2_1`, `c_2_2`, `c_2_3`, `c_2_4`, `c_2_5`, `c_2_6`, `c_2_7`, " +
                "`c_2_8`, `c_2_9`, `c_2_10`, `c_2_11`, `c_2_12`)\n" +
                "COMMENT \"OLAP\"\n" +
                "DISTRIBUTED BY HASH(`c_2_9`, `c_2_12`, `c_2_0`) BUCKETS 10\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"in_memory\" = \"false\"\n" +
                ");");

        String ctasSql = "CREATE TABLE `decimal_ctas1` as " +
                "SELECT  c_2_0, c_2_1, c_2_2, c_2_3, c_2_4, c_2_5, c_2_6, c_2_7, " +
                "c_2_8, c_2_9, c_2_10, c_2_11, c_2_12, c_2_14, c_2_15 " +
                "FROM     t2 WHERE     (NOT (false)) " +
                "GROUP BY c_2_0, c_2_1, c_2_2, c_2_3, c_2_4, c_2_5, c_2_6, c_2_7, " +
                "c_2_8, c_2_9, c_2_10, c_2_11, c_2_12, c_2_14, c_2_15";
        CreateTableAsSelectStmt createTableStmt =
                (CreateTableAsSelectStmt) UtFrameUtils.parseStmtWithNewParser(ctasSql, ctx);
        createTableStmt.getCreateTableStmt().getProperties().put("replication_num", "1");
        StarRocksAssert.utCreateTableWithRetry(createTableStmt.getCreateTableStmt(), ctx);


        String ctasSql2 = "CREATE TABLE v2 as select NULL from t2";
        UtFrameUtils.parseStmtWithNewParser(ctasSql2, ctx);

        String ctasSql3 = "CREATE TABLE json_kv as select * from test, lateral json_each(parse_json(c1));";
        UtFrameUtils.parseStmtWithNewParser(ctasSql3, ctx);
    }

    @Test
    public void testPKTable() throws Exception {
        ConnectContext ctx = starRocksAssert.getCtx();
        String sql = "CREATE table test123\n" +
                "PRIMARY KEY(`a`,`b`) \n" +
                "as select 1 as a,2 as b,\"\" as d,\"null\" as c;";
        CreateTableAsSelectStmt createTableStmt =
                (CreateTableAsSelectStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        KeysDesc keysDesc
                = createTableStmt.getCreateTableStmt().getKeysDesc();
        Assertions.assertEquals(KeysType.PRIMARY_KEYS, keysDesc.getKeysType());
    }

    @Test
    public void testCtasInfersNotNullForPrimaryKeyFromNullableExpression() throws Exception {
        String sql = "CREATE TABLE ctas_nullable_pk PRIMARY KEY (id) "
                + "AS SELECT CAST(NULL AS INT) AS id, CAST(NULL AS INT) AS payload";
        CreateTableAsSelectStmt stmt =
                (CreateTableAsSelectStmt) UtFrameUtils.parseStmtWithNewParser(sql, starRocksAssert.getCtx());
        List<ColumnDef> columns = stmt.getCreateTableStmt().getColumnDefs();
        Assertions.assertFalse(columns.get(0).isAllowNull());
        Assertions.assertTrue(columns.get(1).isAllowNull());
    }

    @Test
    public void testCTASView() throws Exception {
        ConnectContext ctx = starRocksAssert.getCtx();
        String sql = "CREATE TABLE tbl as select vc1,vc2 from v1";
        CreateTableAsSelectStmt createTableStmt =
                (CreateTableAsSelectStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        Assertions.assertTrue(createTableStmt.getCreateTableStmt().getDistributionDesc() instanceof RandomDistributionDesc);
    }

    @Test
    public void testCTASReplicaNum() throws Exception {
        ConnectContext ctx = starRocksAssert.getCtx();
        Table table = ctx.getGlobalStateMgr().getLocalMetastore().getDb("ctas")
                .getTable("duplicate_table_with_null");
        OlapTable olapTable = (OlapTable) table;
        olapTable.setReplicationNum((short) 3);
        String sql = "CREATE TABLE test_replica as select * from duplicate_table_with_null";
        CreateTableAsSelectStmt createTableStmt =
                (CreateTableAsSelectStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);

        Map<String, String> properties = createTableStmt.getCreateTableStmt().getProperties();
        Assertions.assertTrue(properties.containsKey("replication_num"));
        Assertions.assertEquals(properties.get("replication_num"), "3");

        String sql2 = "CREATE TABLE test_replica2 as select 1 as id";
        CreateTableAsSelectStmt createTableStmt2 =
                (CreateTableAsSelectStmt) UtFrameUtils.parseStmtWithNewParser(sql2, ctx);

        Map<String, String> properties2 = createTableStmt2.getCreateTableStmt().getProperties();
        Assertions.assertTrue(properties2.containsKey("replication_num"));
        Assertions.assertEquals(properties2.get("replication_num"), "3");
    }

    @Test
    public void testCTASAutomaticPartition() throws Exception {
        ConnectContext ctx = starRocksAssert.getCtx();
        String sql = "create table table_01 PARTITION BY date_trunc('day', k1) as " +
                "select k1, k2, k3 from  duplicate_table_with_null;";
        UtFrameUtils.parseStmtWithNewParser(sql, ctx);
    }

    @Test
    public void testCTASPrimaryKey() throws Exception {
        ConnectContext ctx = starRocksAssert.getCtx();
        String sql = "create table ctas_pk (c1, c2, c3) primary key (c1, c2) DISTRIBUTED BY HASH (c1) BUCKETS 1 \n" +
                "as select t1.c1, t1.c2, t2.c1 as c3 from test_notnull t1 left join test t2 on t1.c2 = t2.c2;";
        CreateTableAsSelectStmt ctasStmt =
                (CreateTableAsSelectStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        List<ColumnDef> columnDefs = ctasStmt.getCreateTableStmt().getColumnDefs();
        Assertions.assertFalse(columnDefs.get(0).isAllowNull());
        Assertions.assertFalse(columnDefs.get(1).isAllowNull());
        Assertions.assertTrue(columnDefs.get(2).isAllowNull());

        sql = "create table ctas_pk (Cc1, Cc2, c3) primary key (cC1, `cC2`) DISTRIBUTED BY HASH (Cc1) BUCKETS 1 \n" +
                "as select t1.c1, t1.c2, t2.c1 as c3 from test_notnull t1 left join test t2 on t1.c2 = t2.c2;";
        ctasStmt =
                (CreateTableAsSelectStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        columnDefs = ctasStmt.getCreateTableStmt().getColumnDefs();
        Assertions.assertFalse(columnDefs.get(0).isAllowNull());
        Assertions.assertFalse(columnDefs.get(1).isAllowNull());
        Assertions.assertTrue(columnDefs.get(2).isAllowNull());

        sql = "create table ctas_pk (Cc1, Cc2, c3) DISTRIBUTED BY HASH (Cc1) BUCKETS 1 \n" +
                "as select t1.c1, t1.c2, t2.c1 as c3 from test_notnull t1 left join test t2 on t1.c2 = t2.c2;";
        ctasStmt =
                (CreateTableAsSelectStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        columnDefs = ctasStmt.getCreateTableStmt().getColumnDefs();
        Assertions.assertFalse(columnDefs.get(0).isAllowNull());
        Assertions.assertFalse(columnDefs.get(1).isAllowNull());
        Assertions.assertTrue(columnDefs.get(2).isAllowNull());
    }

    @Test
    public void testCtasWithNullable() throws Exception {
        {
            String createSql = "create table emps (\n" +
                    "    empid int null,\n" +
                    "    deptno int null,\n" +
                    "    name varchar(25) null,\n" +
                    "    salary double\n" +
                    ")\n" +
                    "distributed by hash(`empid`) buckets 10\n" +
                    "properties (\n" +
                    "\"replication_num\" = \"1\"\n" +
                    ");";
            starRocksAssert.withTable(createSql);
            String ctas = "create table ttt as" +
                    " select empid,sum(salary),max(salary),min(length(name)),cast(avg(name) as int)" +
                    " from emps group by 1 order by 1;";
            CreateTableAsSelectStmt ctasStmt =
                    (CreateTableAsSelectStmt) UtFrameUtils.parseStmtWithNewParser(ctas, starRocksAssert.getCtx());
            QueryStatement queryStatement = ctasStmt.getQueryStatement();
            Assertions.assertEquals(5, queryStatement.getQueryRelation().getOutputExpression().size());
            Assertions.assertTrue(queryStatement.getQueryRelation().getOutputExpression().get(0) instanceof SlotRef);
            SlotRef col1 = (SlotRef) queryStatement.getQueryRelation().getOutputExpression().get(0);
            Assertions.assertTrue(col1.isNullable());
            starRocksAssert.dropTable("emps");
        }

        {
            String createSql = "create table emps (\n" +
                    "    empid int not null,\n" +
                    "    deptno int null,\n" +
                    "    name varchar(25) null,\n" +
                    "    salary double\n" +
                    ")\n" +
                    "distributed by hash(`empid`) buckets 10\n" +
                    "properties (\n" +
                    "\"replication_num\" = \"1\"\n" +
                    ");";
            starRocksAssert.withTable(createSql);
            String ctas = "create table ttt as" +
                    " select empid,sum(salary),max(salary),min(length(name)),cast(avg(name) as int)" +
                    " from emps group by 1 order by 1;";
            CreateTableAsSelectStmt ctasStmt =
                    (CreateTableAsSelectStmt) UtFrameUtils.parseStmtWithNewParser(ctas, starRocksAssert.getCtx());
            QueryStatement queryStatement = ctasStmt.getQueryStatement();
            Assertions.assertEquals(5, queryStatement.getQueryRelation().getOutputExpression().size());
            Assertions.assertTrue(queryStatement.getQueryRelation().getOutputExpression().get(0) instanceof SlotRef);
            SlotRef col1 = (SlotRef) queryStatement.getQueryRelation().getOutputExpression().get(0);
            Assertions.assertFalse(col1.isNullable());
            starRocksAssert.dropTable("emps");
        }
    }

    @Test
    public void testCTASPreservesDeclaredVarcharLength() throws Exception {
        ConnectContext ctx = starRocksAssert.getCtx();
        boolean savedFlag = Config.transform_type_prefer_string_for_varchar;
        try {
            Config.transform_type_prefer_string_for_varchar = true;

            String fromColumnSql = "create table test_varchar_from_column as select c1 from test;";
            CreateTableAsSelectStmt fromColumnStmt =
                    (CreateTableAsSelectStmt) UtFrameUtils.parseStmtWithNewParser(fromColumnSql, ctx);
            List<ColumnDef> fromColumnDefs = fromColumnStmt.getCreateTableStmt().getColumnDefs();
            Assertions.assertEquals(1, fromColumnDefs.size());
            assertVarcharLength(fromColumnDefs.get(0).getTypeDef(), 10);

            String castSql = "create table test_varchar_from_cast as select cast('abc' as varchar(64)) as c;";
            CreateTableAsSelectStmt castStmt =
                    (CreateTableAsSelectStmt) UtFrameUtils.parseStmtWithNewParser(castSql, ctx);
            List<ColumnDef> castColumnDefs = castStmt.getCreateTableStmt().getColumnDefs();
            Assertions.assertEquals(1, castColumnDefs.size());
            assertVarcharLength(castColumnDefs.get(0).getTypeDef(), 64);

            String stringSql = "create table test_varchar_from_string as select cast(c1 as string) as c from test;";
            CreateTableAsSelectStmt stringStmt =
                    (CreateTableAsSelectStmt) UtFrameUtils.parseStmtWithNewParser(stringSql, ctx);
            List<ColumnDef> stringColumnDefs = stringStmt.getCreateTableStmt().getColumnDefs();
            Assertions.assertEquals(1, stringColumnDefs.size());
            assertVarcharLength(stringColumnDefs.get(0).getTypeDef(), StringType.DEFAULT_STRING_LENGTH);
        } finally {
            Config.transform_type_prefer_string_for_varchar = savedFlag;
        }
    }

    @Test
    public void testRepeatedAnalysisReusesInferredColumns() throws Exception {
        ConnectContext ctx = starRocksAssert.getCtx();
        String sql = "create table test_repeated_analysis as select cast('abc' as varchar(10)) as c;";
        CreateTableAsSelectStmt stmt =
                (CreateTableAsSelectStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);

        Analyzer.analyze(stmt, ctx);

        Assertions.assertEquals(1, stmt.getCreateTableStmt().getColumnDefs().size());
        assertVarcharLength(stmt.getCreateTableStmt().getColumnDefs().get(0).getTypeDef(), 10);
    }

    @Test
    void testNativeGeoCtasRejectsGeometryWithoutDescriptor() throws Exception {
        boolean gate = Config.enable_experimental_geo_table;
        Config.enable_experimental_geo_table = true;
        try {
            starRocksAssert.withTable("CREATE TABLE ctas_legacy_geo (id INT NOT NULL, shape INT) "
                    + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num'='1')");
            Column shape = starRocksAssert.getTable("ctas", "ctas_legacy_geo").getColumn("shape");
            ScalarType legacy = new ScalarType(PrimitiveType.GEOMETRY);
            // Model catalog metadata written before GEOMETRY required a descriptor.
            shape.setType(legacy);
            try {
                CreateTableAsSelectStmt stmt = (CreateTableAsSelectStmt) UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer(
                        "CREATE TABLE ctas_legacy_rejected AS SELECT id, shape FROM ctas_legacy_geo", connectContext);
                SemanticException error = Assertions.assertThrows(SemanticException.class,
                        () -> Analyzer.analyze(stmt, connectContext));
                Assertions.assertEquals("Unsupported data type: GEOMETRY", error.getDetailMsg());
                Assertions.assertSame(legacy, stmt.getQueryStatement().getQueryRelation()
                        .getRelationFields().getAllFields().get(1).getType());
            } finally {
                shape.setType(IntegerType.INT);
            }
        } finally {
            Config.enable_experimental_geo_table = gate;
            starRocksAssert.dropTable("ctas_legacy_geo");
        }
    }

    @Test
    void testNativeGeoCtasCopiesDescriptors() throws Exception {
        boolean gate = Config.enable_experimental_geo_table;
        Config.enable_experimental_geo_table = true;
        try {
            starRocksAssert.withTable("CREATE TABLE ctas_geo_source (id INT NOT NULL, g GEOGRAPHY NULL, "
                    + "p GEOMETRY('EPSG:3857') NULL, z GEOMETRY('EPSG:03857') NULL, loc GEOMETRY('LOCAL:CITY') NULL) "
                    + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num'='1')");
            Table table = starRocksAssert.getTable("ctas", "ctas_geo_source");
            // Model a non-nullable query field without extending native GEO CREATE TABLE.
            table.getColumn("g").setIsAllowNull(false);
            CreateTableAsSelectStmt stmt = (CreateTableAsSelectStmt) UtFrameUtils.parseStmtWithNewParser(
                    "CREATE TABLE ctas_geo_copy (id, location, shape, padded, custom, tag) DUPLICATE KEY(id) "
                            + "DISTRIBUTED BY HASH(id) BUCKETS 1 "
                            + "AS SELECT id, g AS place, p, z, loc, 42 AS tag FROM ctas_geo_source WHERE id < 0",
                    connectContext);
            Assertions.assertFalse(stmt.getQueryStatement().getQueryRelation()
                    .getRelationFields().getAllFields().get(1).isNullable());
            Assertions.assertEquals(KeysType.DUP_KEYS, stmt.getCreateTableStmt().getKeysDesc().getKeysType());
            Assertions.assertEquals(List.of("id"), stmt.getCreateTableStmt().getKeysDesc().getKeysColumnNames());
            List<ColumnDef> columnDefs = stmt.getCreateTableStmt().getColumnDefs();
            List<Column> columns = stmt.getCreateTableStmt().getColumns();
            Assertions.assertEquals(List.of("id", "location", "shape", "padded", "custom", "tag"),
                    columns.stream().map(Column::getName).toList());
            Assertions.assertEquals(IntegerType.INT, columns.get(0).getType());
            Column tag = columns.get(5);
            Assertions.assertEquals(IntegerType.TINYINT, tag.getType());
            Assertions.assertFalse(tag.isKey());
            Assertions.assertEquals(AggregateType.NONE, tag.getAggregationType());
            List<GeoTypeDescriptor> descriptors = List.of(
                    new GeoTypeDescriptor(GEOGRAPHY, SPHERICAL, "OGC:CRS84", 4326),
                    new GeoTypeDescriptor(GEOMETRY, PLANAR, "EPSG:3857", 3857),
                    new GeoTypeDescriptor(GEOMETRY, PLANAR, "EPSG:03857", 3857),
                    new GeoTypeDescriptor(GEOMETRY, PLANAR, "LOCAL:CITY", null));
            for (int i = 1; i <= descriptors.size(); i++) {
                GeoType target = Assertions.assertInstanceOf(GeoType.class, columns.get(i).getType());
                Assertions.assertEquals(descriptors.get(i - 1), target.getGeoDescriptor());
                Assertions.assertEquals(table.getBaseSchema().get(i).getType(), target);
                Assertions.assertTrue(columns.get(i).isAllowNull());
                Assertions.assertFalse(columnDefs.get(i).isExplicitSqlType());
            }
        } finally {
            Config.enable_experimental_geo_table = gate;
            starRocksAssert.dropTable("ctas_geo_source");
        }
    }

    @Test
    void testNativeGeoCtasConstructorsAndTypedNull() throws Exception {
        boolean gate = Config.enable_experimental_geo_table;
        Config.enable_experimental_geo_table = true;
        try {
            CreateTableAsSelectStmt stmt = (CreateTableAsSelectStmt) UtFrameUtils.parseStmtWithNewParser(
                    "CREATE TABLE ctas_geo_expr AS SELECT 1 AS id, ST_GeogFromText('POINT (1 2)') AS wg, "
                            + "ST_GeomFromWKB(X'0101000000000000000000F03F0000000000000040','EPSG:03857') AS wp, "
                            + "CAST(NULL AS GEOGRAPHY) AS ng, CAST(NULL AS GEOMETRY('LOCAL:CITY')) AS np",
                    connectContext);
            List<Column> columns = stmt.getCreateTableStmt().getColumns();
            Assertions.assertEquals(List.of("id"), stmt.getCreateTableStmt().getKeysDesc().getKeysColumnNames());
            Assertions.assertInstanceOf(RandomDistributionDesc.class, stmt.getCreateTableStmt().getDistributionDesc());
            Assertions.assertEquals(List.of(GeoType.createGeographyType("OGC:CRS84"),
                            GeoType.createGeometryType("EPSG:03857"), GeoType.createGeographyType("OGC:CRS84"),
                            GeoType.createGeometryType("LOCAL:CITY")),
                    columns.subList(1, columns.size()).stream().map(Column::getType).toList());
            Assertions.assertTrue(columns.subList(1, columns.size()).stream().allMatch(Column::isAllowNull));
        } finally {
            Config.enable_experimental_geo_table = gate;
        }
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "false | AS SELECT 1 AS id, CAST(NULL AS GEOGRAPHY) AS g | Unsupported data type: GEOGRAPHY",
            "true | AS SELECT 1 AS id, [CAST(NULL AS GEOGRAPHY)] AS g | Unsupported data type: array<GEOGRAPHY>",
            "true | AS SELECT CAST(NULL AS GEOGRAPHY) AS g, 1 AS id | Data type of first column cannot be GEOGRAPHY",
            "true | AS SELECT CAST(NULL AS GEOGRAPHY) AS g | Data type of first column cannot be GEOGRAPHY",
            "true | PRIMARY KEY(id) DISTRIBUTED BY HASH(id) AS SELECT 1 AS id, CAST(NULL AS GEOGRAPHY) AS g "
                    + "| Native GEO columns require a DUPLICATE KEY table",
            "true | ORDER BY(g) AS SELECT 1 AS id, CAST(NULL AS GEOGRAPHY) AS g | Sort key column[g]",
            "true | PARTITION BY (g) AS SELECT 1 AS id, CAST(NULL AS GEOGRAPHY) AS g | Invalid partition column 'g'"
    })
    void testNativeGeoCtasRejectsUnsupportedDefinitions(boolean gate, String select, String message) {
        boolean previous = Config.enable_experimental_geo_table;
        Config.enable_experimental_geo_table = gate;
        try {
            Exception exception = Assertions.assertThrows(AnalysisException.class,
                    () -> UtFrameUtils.parseStmtWithNewParser("CREATE TABLE ctas_geo_rejected " + select, connectContext));
            Assertions.assertTrue(exception.getMessage().contains(message), exception.getMessage());
        } finally {
            Config.enable_experimental_geo_table = previous;
        }
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "DUPLICATE KEY(id) | CAST(NULL AS INT) | true | NONE | DUP_KEYS",
            "'' | CAST(42 AS INT) | false | NONE | DUP_KEYS",
            "DUPLICATE KEY(id, tag) | CAST(42 AS INT) | false | | DUP_KEYS",
            "PRIMARY KEY(id) | CAST(NULL AS INT) | true | REPLACE | PRIMARY_KEYS"
    })
    public void testRepeatedAnalysisPreservesKeyAndValueColumns(
            String keyClause, String value, boolean nullable, AggregateType aggregate, KeysType keysType) throws Exception {
        ConnectContext ctx = starRocksAssert.getCtx();
        String sql = "CREATE TABLE repeated_ctas " + keyClause
                + " DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num'='1')"
                + " AS SELECT CAST('a' AS VARCHAR(10)) AS id, " + value + " AS tag";
        CreateTableAsSelectStmt stmt = (CreateTableAsSelectStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        CreateTableStmt ddl = stmt.getCreateTableStmt();
        List<ColumnDef> originalDefs = List.copyOf(ddl.getColumnDefs());
        boolean tagIsKey = aggregate == null;

        for (int pass = 1; pass <= 3; pass++) {
            if (pass > 1) {
                Analyzer.analyze(stmt, ctx);
            }
            Assertions.assertEquals(keysType, ddl.getKeysDesc().getKeysType());
            Assertions.assertEquals(tagIsKey ? List.of("id", "tag") : List.of("id"),
                    ddl.getKeysDesc().getKeysColumnNames());
            List<ColumnDef> definitions = ddl.getColumnDefs();
            List<Column> columns = ddl.getColumns();
            Assertions.assertEquals(2, definitions.size());
            Assertions.assertEquals(2, columns.size());
            Assertions.assertSame(originalDefs.get(0), definitions.get(0));
            Assertions.assertSame(originalDefs.get(1), definitions.get(1));
            assertCtasColumn(definitions.get(0), columns.get(0), "id", "varchar(10)", true, false, null);
            assertCtasColumn(definitions.get(1), columns.get(1), "tag", "int(11)", tagIsKey, nullable, aggregate);
        }
    }

    @Test
    public void testReanalysisRetriesAfterExistingTableError() throws Exception {
        ConnectContext ctx = starRocksAssert.getCtx();
        String table = "ctas_reanalysis_existing_table";
        String create = "CREATE TABLE " + table;
        String options = " DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num'='1')";
        CreateTableAsSelectStmt stmt = (CreateTableAsSelectStmt) UtFrameUtils.parseStmtWithNewParser(
                create + options + " AS SELECT 1 AS id, 42 AS tag", ctx);
        CreateTableStmt ddl = stmt.getCreateTableStmt();
        List<ColumnDef> original = List.copyOf(ddl.getColumnDefs());
        assertRetainedDuplicateKeySchema(ddl, original);

        starRocksAssert.withTable(create + " (id INT, tag INT)" + options);
        try {
            SemanticException error = Assertions.assertThrows(SemanticException.class, () -> Analyzer.analyze(stmt, ctx));
            Assertions.assertEquals("Table '" + table + "' already exists", error.getDetailMsg());
            List<ColumnDef> definitions = stmt.getCreateTableStmt().getColumnDefs();
            Assertions.assertEquals(original.size(), definitions.size());
            Assertions.assertSame(original.get(0), definitions.get(0));
            Assertions.assertSame(original.get(1), definitions.get(1));
        } finally {
            starRocksAssert.dropTable(table);
        }

        Analyzer.analyze(stmt, ctx);
        Assertions.assertSame(ddl, stmt.getCreateTableStmt());
        assertRetainedDuplicateKeySchema(ddl, original);
    }

    private static void assertRetainedDuplicateKeySchema(CreateTableStmt ddl, List<ColumnDef> original) {
        Assertions.assertEquals(KeysType.DUP_KEYS, ddl.getKeysDesc().getKeysType());
        Assertions.assertEquals(List.of("id"), ddl.getKeysDesc().getKeysColumnNames());
        List<ColumnDef> definitions = ddl.getColumnDefs();
        List<Column> columns = ddl.getColumns();
        Assertions.assertEquals(2, definitions.size());
        Assertions.assertEquals(2, columns.size());
        Assertions.assertSame(original.get(0), definitions.get(0));
        Assertions.assertSame(original.get(1), definitions.get(1));
        assertCtasColumn(definitions.get(0), columns.get(0), "id", "tinyint(4)", true, false, null);
        assertCtasColumn(definitions.get(1), columns.get(1), "tag", "tinyint(4)", false, false, AggregateType.NONE);
    }

    private static void assertCtasColumn(ColumnDef definition, Column column, String name, String type, boolean key,
                                         boolean nullable, AggregateType aggregate) {
        Assertions.assertEquals(name, definition.getName());
        Assertions.assertEquals(type, definition.getType().toSql());
        Assertions.assertEquals(key, definition.isKey());
        Assertions.assertEquals(nullable, definition.isAllowNull());
        Assertions.assertEquals(aggregate, definition.getAggregateType());
        Assertions.assertEquals(name, column.getName());
        Assertions.assertEquals(definition.getType(), column.getType());
        Assertions.assertEquals(key, column.isKey());
        Assertions.assertEquals(nullable, column.isAllowNull());
        Assertions.assertEquals(aggregate, column.getAggregationType());
        Assertions.assertEquals(!key, column.isAggregationTypeImplicit());
    }

    private static void assertVarcharLength(TypeDef typeDef, int expectedLength) {
        ScalarType scalarType = (ScalarType) typeDef.getType();
        Assertions.assertEquals(PrimitiveType.VARCHAR, scalarType.getPrimitiveType());
        Assertions.assertEquals(expectedLength, scalarType.getLength());
    }

    @Test
    public void testCTASDefaultLimit() throws Exception {
        ConnectContext ctx = starRocksAssert.getCtx();
        String sql = "create table ctas_limit as select * from test_notnull t1;";
        try {
            ctx.getSessionVariable().setSqlSelectLimit(10);
            CreateTableAsSelectStmt ctasStmt =
                    (CreateTableAsSelectStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
            QueryStatement query = ctasStmt.getQueryStatement();
            Assertions.assertFalse(query.getQueryRelation().hasLimit());
        } finally {
            ctx.getSessionVariable().setSqlSelectLimit(SessionVariable.DEFAULT_SELECT_LIMIT);
        }
    }

    @Test
    public void testCTASParsesEngineClause() throws Exception {
        ConnectContext ctx = starRocksAssert.getCtx();
        String sql = "create table ctas_with_engine engine=olap as select * from test;";

        CreateTableAsSelectStmt stmt = (CreateTableAsSelectStmt)
                UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer(sql, ctx);
        Assertions.assertEquals("olap", stmt.getCreateTableStmt().getEngineName());
    }

    @Test
    public void testCTASWithoutEngineClauseParsesEmptyEngine() throws Exception {
        ConnectContext ctx = starRocksAssert.getCtx();
        String sql = "create table ctas_without_engine as select * from test;";

        CreateTableAsSelectStmt stmt = (CreateTableAsSelectStmt)
                UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer(sql, ctx);
        Assertions.assertEquals("", stmt.getCreateTableStmt().getEngineName());
    }

    @Test
    public void testCTASWithExplicitOlapEngineAnalyzesSuccessfully() throws Exception {
        ConnectContext ctx = starRocksAssert.getCtx();
        String sql = "create table ctas_explicit_olap engine=olap as select * from test;";

        CreateTableAsSelectStmt stmt = (CreateTableAsSelectStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        Assertions.assertEquals("olap", stmt.getCreateTableStmt().getEngineName());
    }

    @Test
    public void testCTASOlapListPartitionColumnStaysNotNull() throws Exception {
        ConnectContext ctx = starRocksAssert.getCtx();
        String sql = "create table ctas_olap_list_part (a, c) partition by (c) "
                + "distributed by hash(a) buckets 1 as select 1 as a, null as c;";

        CreateTableAsSelectStmt stmt = (CreateTableAsSelectStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        List<ColumnDef> columnDefs = stmt.getCreateTableStmt().getColumnDefs();
        // An OLAP list partition column is forced NOT NULL even when the query derives it as
        // nullable. Only external engines keep the derived nullability.
        Assertions.assertFalse(columnDefs.get(1).isAllowNull());
    }
}
