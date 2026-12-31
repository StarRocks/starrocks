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

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.HiveTable;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.common.AlreadyExistsException;
import com.starrocks.common.FeConstants;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.DDLStmtExecutor;
import com.starrocks.qe.SetExecutor;
import com.starrocks.qe.ShowExecutor;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.scheduler.history.TableKeeper;
import com.starrocks.server.CatalogMgr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.MetadataMgr;
import com.starrocks.sql.ast.AnalyzeHistogramDesc;
import com.starrocks.sql.ast.AnalyzeMultiColumnDesc;
import com.starrocks.sql.ast.AnalyzeStmt;
import com.starrocks.sql.ast.DropHistogramStmt;
import com.starrocks.sql.ast.DropStatsStmt;
import com.starrocks.sql.ast.KillAnalyzeStmt;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.SetStmt;
import com.starrocks.sql.ast.SetUserPropertyStmt;
import com.starrocks.sql.ast.ShowAnalyzeJobStmt;
import com.starrocks.sql.ast.ShowAnalyzeStatusStmt;
import com.starrocks.sql.ast.ShowBasicStatsMetaStmt;
import com.starrocks.sql.ast.ShowHistogramStatsMetaStmt;
import com.starrocks.sql.ast.ShowMultiColumnStatsMetaStmt;
import com.starrocks.sql.ast.ShowUserPropertyStmt;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.common.MetaUtils;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.plan.ConnectorPlanTestBase;
import com.starrocks.statistic.AnalyzeMgr;
import com.starrocks.statistic.AnalyzeStatus;
import com.starrocks.statistic.BasicStatsMeta;
import com.starrocks.statistic.ExternalAnalyzeJob;
import com.starrocks.statistic.ExternalAnalyzeStatus;
import com.starrocks.statistic.ExternalBasicStatsMeta;
import com.starrocks.statistic.FullStatisticsCollectJob;
import com.starrocks.statistic.HistogramStatsMeta;
import com.starrocks.statistic.MultiColumnStatsMeta;
import com.starrocks.statistic.NativeAnalyzeJob;
import com.starrocks.statistic.NativeAnalyzeStatus;
import com.starrocks.statistic.StatisticSQLBuilder;
import com.starrocks.statistic.StatisticUtils;
import com.starrocks.statistic.StatisticsMetaManager;
import com.starrocks.statistic.StatsConstants;
import com.starrocks.statistic.columns.ColumnUsage;
import com.starrocks.statistic.columns.ExternalColumnUsage;
import com.starrocks.statistic.columns.PredicateColumnsMgr;
import com.starrocks.statistic.columns.PredicateColumnsStorage;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeFail;
import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeSuccess;
import static com.starrocks.sql.analyzer.AnalyzeTestUtil.connectContext;
import static com.starrocks.sql.analyzer.AnalyzeTestUtil.getConnectContext;
import static com.starrocks.sql.analyzer.AnalyzeTestUtil.getStarRocksAssert;
import static com.starrocks.sql.ast.StatisticsType.MCDISTINCT;
import static com.starrocks.statistic.AnalyzeMgr.IS_MULTI_COLUMN_STATS;

public class AnalyzeStmtTest {
    private static StarRocksAssert starRocksAssert;

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        AnalyzeTestUtil.init();
        starRocksAssert = getStarRocksAssert();
        ConnectorPlanTestBase.mockHiveCatalog(getConnectContext());

        String createTblStmtStr = "create table db.tbl(kk1 int, kk2 varchar(32), kk3 int, kk4 int) "
                + "AGGREGATE KEY(kk1, kk2,kk3,kk4) distributed by hash(kk1) buckets 3 properties('replication_num' = "
                + "'1');";
        starRocksAssert = new StarRocksAssert();
        starRocksAssert.withDatabase("db").useDatabase("db");
        starRocksAssert.withTable(createTblStmtStr);

        createTblStmtStr = "create table db.tb2(kk1 int, kk2 json) "
                + "DUPLICATE KEY(kk1) distributed by hash(kk1) buckets 3 properties('replication_num' = '1');";
        starRocksAssert.withTable(createTblStmtStr);

        createTblStmtStr = "create table db.tb_unsupported_histogram("
                + "k1 int, "
                + "c_array array<int>, "
                + "c_struct struct<a int>, "
                + "c_map map<int, int>, "
                + "c_json json, "
                + "c_varbinary varbinary) "
                + "DUPLICATE KEY(k1) distributed by hash(k1) buckets 3 properties('replication_num' = '1');";
        starRocksAssert.withTable(createTblStmtStr);

        createTblStmtStr = "create table db.tb_metric_histogram("
                + "k1 int, "
                + "c_hll hll hll_union, "
                + "c_bitmap bitmap bitmap_union, "
                + "c_percentile percentile percentile_union) "
                + "AGGREGATE KEY(k1) distributed by hash(k1) buckets 3 properties('replication_num' = '1');";
        starRocksAssert.withTable(createTblStmtStr);

        String createStructTableSql = "CREATE TABLE struct_a(\n" +
                "a INT, \n" +
                "b STRUCT<a INT, c INT> COMMENT 'smith',\n" +
                "c STRUCT<a INT, b DOUBLE>,\n" +
                "d STRUCT<a INT, b ARRAY<STRUCT<a INT, b DOUBLE>>, c STRUCT<a INT>>,\n" +
                "struct_a STRUCT<struct_a STRUCT<struct_a INT>, other INT> COMMENT 'alias test'\n" +
                ") DISTRIBUTED BY HASH(`a`) BUCKETS 1\n" +
                "PROPERTIES (\n" +
                "    \"replication_num\" = \"1\"\n" +
                ");";
        starRocksAssert.withTable(createStructTableSql);

        String upperColumnTableSql = "CREATE TABLE upper_tbl(\n" +
                "Ka1 int, \n" +
                "Kb2 varchar(32), \n" +
                "Kc3 int, \n" +
                "Kd4 int" +
                ") DISTRIBUTED BY HASH(`Ka1`) BUCKETS 1\n" +
                "PROPERTIES (\n" +
                "    \"replication_num\" = \"1\"\n" +
                ");";
        starRocksAssert.withTable(upperColumnTableSql);
    }

    @Test
    public void testAllColumns() {
        String sql = "analyze table db.tbl";
        AnalyzeStmt analyzeStmt = (AnalyzeStmt) analyzeSuccess(sql);
        Assertions.assertEquals(4, analyzeStmt.getColumnNames().size());
    }

    @Test
    public void testShowUserProperty() {
        String sql = "SHOW PROPERTY FOR 'jack' LIKE '%load_cluster%'";
        ShowUserPropertyStmt showUserPropertyStmt = (ShowUserPropertyStmt) analyzeSuccess(sql);
        Assertions.assertEquals("jack", showUserPropertyStmt.getUser());
    }

    @Test
    public void testSetUserProperty() {
        String sql = "SET PROPERTY FOR 'tom' 'max_user_connections' = '100'";
        SetUserPropertyStmt setUserPropertyStmt = (SetUserPropertyStmt) analyzeSuccess(sql);
        Assertions.assertEquals("tom", setUserPropertyStmt.getUser());
    }

    @Test
    public void testSelectedColumns() {
        String sql = "analyze table db.tbl (kk1, kk2)";
        AnalyzeStmt analyzeStmt = (AnalyzeStmt) analyzeSuccess(sql);

        Assertions.assertTrue(!analyzeStmt.isSample());
        Assertions.assertEquals(2, analyzeStmt.getColumnNames().size());

        sql = "analyze table test.t0";
        analyzeStmt = (AnalyzeStmt) analyzeSuccess(sql);
        Assertions.assertEquals(3, analyzeStmt.getColumnNames().size());
    }

    @Test
    public void testStructColumns() {
        String sql = "analyze table db.struct_a (b.a, b.c)";
        AnalyzeStmt analyzeStmt = (AnalyzeStmt) analyzeSuccess(sql);
        Assertions.assertEquals("[b.a, b.c]", analyzeStmt.getColumnNames().toString());

        sql = "analyze table db.struct_a (d.c.a)";
        analyzeStmt = (AnalyzeStmt) analyzeSuccess(sql);
        Assertions.assertEquals("[d.c.a]", analyzeStmt.getColumnNames().toString());

        sql = "analyze table db.struct_a update histogram on b.a, b.c, d.c.a with 256 buckets";
        analyzeStmt = (AnalyzeStmt) analyzeSuccess(sql);
        Assertions.assertEquals("[b.a, b.c, d.c.a]", analyzeStmt.getColumnNames().toString());

        sql = "analyze table db.struct_a drop histogram on b.a, b.c, d.c.a";
        DropHistogramStmt dropHistogramStmt = (DropHistogramStmt) analyzeSuccess(sql);
        Assertions.assertEquals("[b.a, b.c, d.c.a]", dropHistogramStmt.getColumnNames().toString());
    }

    @Test
    public void testAnalyzeHiveTable() {
        String sql = "analyze table hive0.tpch.customer";
        AnalyzeStmt analyzeStmt = (AnalyzeStmt) analyzeSuccess(sql);

        Assertions.assertTrue(analyzeStmt.isExternal());

        sql = "analyze table hive0.tpch.customer(C_NAME, C_PHONE)";
        analyzeStmt = (AnalyzeStmt) analyzeSuccess(sql);
        Assertions.assertEquals("[c_name, c_phone]", analyzeStmt.getColumnNames().toString());
    }

    @Test
    public void testAnalyzeExternalPredicateColumns() {
        new MockUp<PredicateColumnsMgr>() {
            @Mock
            public List<ExternalColumnUsage> queryExternalPredicateColumns(Table table) {
                return List.of(new ExternalColumnUsage("table-hash", table.getCatalogName(),
                        table.getCatalogDBName(), table.getCatalogTableName(), "c_name",
                        ColumnUsage.UseCase.PREDICATE));
            }
        };

        AnalyzeStmt analyzeStmt = (AnalyzeStmt) analyzeSuccess(
                "analyze sample table hive0.tpch.customer predicate columns");
        Assertions.assertTrue(analyzeStmt.isExternal());
        Assertions.assertTrue(analyzeStmt.isSample());
        Assertions.assertEquals(List.of("c_name"), analyzeStmt.getColumnNames());
    }

    @Test
    public void testAnalyzeExternalPredicateColumnsWithoutUsage() {
        new MockUp<PredicateColumnsMgr>() {
            @Mock
            public List<ExternalColumnUsage> queryExternalPredicateColumns(Table table) {
                return List.of();
            }
        };

        analyzeFail("analyze sample table hive0.tpch.customer predicate columns",
                "No predicate columns found for external table 'customer'");
    }

    @ParameterizedTest
    @CsvSource({"false, true", "false, false", "true, true", "true, false"})
    public void testAnalyzePredicateColumnsExcludeUncollectibleColumns(boolean histogram, boolean includeVisible)
            throws Exception {
        String tableName = "tb_predicate_generated";
        starRocksAssert.withTable("CREATE TABLE db." + tableName +
                " (c1 DATETIME NOT NULL, c2 BIGINT, hidden BIGINT, ordinary BIGINT AS c2 + 1) " +
                "DUPLICATE KEY(c1) PARTITION BY c2, date_trunc('month', c1) " +
                "DISTRIBUTED BY HASH(c2) BUCKETS 1 PROPERTIES('replication_num'='1')");
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("db");
        OlapTable table = (OlapTable) starRocksAssert.getTable("db", tableName);
        table.maySetDatabaseId(db.getId());
        Column generatedPartition = table.getBaseSchema().stream()
                .filter(c -> c.getName().startsWith(FeConstants.GENERATED_PARTITION_COLUMN_PREFIX))
                .findFirst().orElseThrow();
        Column hidden = table.getColumn("hidden");
        hidden.setIsHidden(true);
        PredicateColumnsMgr mgr = PredicateColumnsMgr.getInstance();
        mgr.reset();
        try {
            mgr.recordColumnUsageForTest(table, generatedPartition, ColumnUsage.UseCase.PREDICATE);
            mgr.recordColumnUsageForTest(table, hidden, ColumnUsage.UseCase.PREDICATE);
            if (includeVisible) {
                mgr.recordColumnUsageForTest(table, table.getColumn("ordinary"), ColumnUsage.UseCase.PREDICATE);
            }
            Assertions.assertEquals(includeVisible ? 3 : 2,
                    mgr.queryPredicateColumns(new TableName("db", tableName)).size());
            String clause = histogram ? " update histogram on predicate columns" : " predicate columns";
            AnalyzeStmt stmt = (AnalyzeStmt) analyzeSuccess("analyze table db." + tableName + clause);
            Assertions.assertEquals(includeVisible ? List.of("ordinary") : List.of(), stmt.getColumnNames());
        } finally {
            mgr.reset();
            starRocksAssert.dropTable("db." + tableName);
        }
    }

    @ParameterizedTest
    @CsvSource({"AGGREGATE, SUM, false", "PRIMARY, , true"})
    public void testAnalyzePredicateColumnsRespectKeyModel(String keyModel, String aggregation, boolean includeValue)
            throws Exception {
        String tableName = "tb_predicate_value";
        starRocksAssert.withTable("CREATE TABLE db." + tableName + " (k BIGINT NOT NULL, v BIGINT " +
                (aggregation == null ? "" : aggregation) + ") " + keyModel + " KEY(k) " +
                "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')");
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("db");
        OlapTable table = (OlapTable) starRocksAssert.getTable("db", tableName);
        table.maySetDatabaseId(db.getId());
        PredicateColumnsMgr mgr = PredicateColumnsMgr.getInstance();
        mgr.reset();
        try {
            mgr.recordColumnUsageForTest(table, table.getColumn("v"), ColumnUsage.UseCase.PREDICATE);
            for (String clause : List.of(" predicate columns", " update histogram on predicate columns")) {
                AnalyzeStmt stmt = (AnalyzeStmt) analyzeSuccess("analyze table db." + tableName + clause);
                Assertions.assertEquals(includeValue ? List.of("v") : List.of(), stmt.getColumnNames());
            }
            AnalyzeStmt explicit = (AnalyzeStmt) analyzeSuccess("analyze table db." + tableName + " (v)");
            Assertions.assertEquals(List.of("v"), explicit.getColumnNames());
            AnalyzeStmt explicitHistogram = (AnalyzeStmt) analyzeSuccess(
                    "analyze table db." + tableName + " update histogram on v");
            Assertions.assertEquals(List.of("v"), explicitHistogram.getColumnNames());
        } finally {
            mgr.reset();
            starRocksAssert.dropTable("db." + tableName);
        }
    }

    @ParameterizedTest
    @CsvSource({"false, true", "false, false", "true, true", "true, false"})
    public void testAnalyzeExternalPredicateColumnsExcludeHiddenColumns(boolean histogram, boolean includeVisible) {
        Table table = GlobalStateMgr.getCurrentState().getMetadataMgr()
                .getTable(getConnectContext(), "hive0", "tpch", "customer");
        Column hidden = table.getColumn("c_name");
        boolean wasHidden = hidden.isHidden();
        hidden.setIsHidden(true);
        new MockUp<PredicateColumnsMgr>() {
            @Mock
            public List<ExternalColumnUsage> queryExternalPredicateColumns(Table analyzedTable) {
                List<ExternalColumnUsage> usages = new ArrayList<>();
                for (String column : includeVisible ? List.of("c_name", "c_phone") : List.of("c_name")) {
                    usages.add(new ExternalColumnUsage("table-hash", analyzedTable.getCatalogName(),
                            analyzedTable.getCatalogDBName(), analyzedTable.getCatalogTableName(), column,
                            ColumnUsage.UseCase.PREDICATE));
                }
                return usages;
            }
        };
        try {
            String clause = histogram ? " update histogram on predicate columns" : " predicate columns";
            String sql = "analyze table hive0.tpch.customer" + clause;
            if (includeVisible) {
                AnalyzeStmt stmt = (AnalyzeStmt) analyzeSuccess(sql);
                Assertions.assertEquals(List.of("c_phone"), stmt.getColumnNames());
            } else {
                analyzeFail(sql, "No predicate columns found for external table 'customer'");
            }
        } finally {
            hidden.setIsHidden(wasHidden);
        }
    }

    @Test
    public void testAnalyzeHiveResource() {
        new MockUp<MetaUtils>() {
            @Mock
            public Table getSessionAwareTable(ConnectContext session, Database database, TableName tableName) {
                return new HiveTable(1, "customer", Lists.newArrayList(), "resource_name",
                        CatalogMgr.ResourceMappingCatalog.getResourceMappingCatalogName("resource_name", "hive"),
                        "hive", "tpch", "", "",
                        0, Lists.newArrayList(), Lists.newArrayList(), Maps.newHashMap(),
                        Maps.newHashMap(), null, null);
            }
        };
        String sql = "analyze table tpch.customer";
        analyzeFail(sql, "Don't support analyze external table created by resource mapping.");
    }

    @Test
    public void testProperties() {
        String sql = "analyze full table db.tbl properties('expire_sec' = '30')";
        analyzeFail(sql, "Property 'expire_sec' is not valid");

        sql = "analyze full table db.tbl";
        AnalyzeStmt analyzeStmt = (AnalyzeStmt) analyzeSuccess(sql);
        Assertions.assertFalse(analyzeStmt.isAsync());

        sql = "analyze full table db.tbl with sync mode";
        analyzeStmt = (AnalyzeStmt) analyzeSuccess(sql);
        Assertions.assertFalse(analyzeStmt.isAsync());

        sql = "analyze full table db.tbl with async mode";
        analyzeStmt = (AnalyzeStmt) analyzeSuccess(sql);
        Assertions.assertTrue(analyzeStmt.isAsync());

        sql = "analyze full table db.tbl partition(`tbl`) with async mode";
        analyzeStmt = (AnalyzeStmt) analyzeSuccess(sql);
        Assertions.assertTrue(analyzeStmt.isAsync());
    }

    @Test
    public void testHistogramWeightedSampleProperty() {
        analyzeSuccess("analyze table hive0.tpch.customer update histogram on c_name " +
                "properties('histogram_weighted_sample' = 'false')");
        analyzeFail("analyze table db.tbl update histogram on kk1 properties('histogram_weighted_sample' = 'false')",
                "Property 'histogram_weighted_sample' is only supported for external tables");
    }

    @Test
    public void testExternalScanCapProperties() {
        // Accepted on external tables.
        analyzeSuccess("analyze table hive0.tpch.customer properties('scan_bytes_cap' = '1073741824')");
        analyzeSuccess("analyze table hive0.tpch.customer properties('scan_bytes_cap' = '2147483648', " +
                "'scan_files_cap' = '500', 'scan_rows_cap' = '10000000')");
        // -1 (unlimited) is a legal value.
        analyzeSuccess("analyze table hive0.tpch.customer properties('scan_rows_cap' = '-1')");

        // Rejected on internal (OLAP) tables instead of being silently ignored.
        analyzeFail("analyze full table db.tbl properties('scan_bytes_cap' = '1073741824')",
                "Property 'scan_bytes_cap' is only supported for external tables");
        analyzeFail("analyze full table db.tbl properties('scan_files_cap' = '500')",
                "Property 'scan_files_cap' is only supported for external tables");
        analyzeFail("analyze full table db.tbl properties('scan_rows_cap' = '10000')",
                "Property 'scan_rows_cap' is only supported for external tables");

        // Non-long values are rejected up front (same parser the collector uses), so they can't silently fall
        // back to the config default at collection time.
        analyzeFail("analyze table hive0.tpch.customer properties('scan_bytes_cap' = 'abc')",
                "Property 'scan_bytes_cap' value must be an integer");
        analyzeFail("analyze table hive0.tpch.customer properties('scan_bytes_cap' = '1e9')",
                "Property 'scan_bytes_cap' value must be an integer");
        analyzeFail("analyze table hive0.tpch.customer properties('scan_files_cap' = '1.0')",
                "Property 'scan_files_cap' value must be an integer");
        analyzeFail("analyze table hive0.tpch.customer properties('scan_rows_cap' = '99999999999999999999')",
                "Property 'scan_rows_cap' value must be an integer");
    }

    @Test
    public void testShow() throws MetaNotFoundException, AlreadyExistsException {
        String sql = "show analyze";
        analyzeSuccess(sql);
        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(testDb.getFullName(), "t0");

        NativeAnalyzeJob nativeAnalyzeJob = new NativeAnalyzeJob(testDb.getId(), table.getId(), Lists.newArrayList(),
                Lists.newArrayList(),
                StatsConstants.AnalyzeType.FULL,
                StatsConstants.ScheduleType.ONCE, Maps.newHashMap(),
                StatsConstants.ScheduleStatus.FINISH, LocalDateTime.MIN);
        Assertions.assertEquals("[-1, default_catalog, test, t0, ALL, FULL, ONCE, {}, FINISH, None, ]",
                ShowAnalyzeJobStmt.showAnalyzeJobs(getConnectContext(), nativeAnalyzeJob).toString());

        ExternalAnalyzeJob externalAnalyzeJob = new ExternalAnalyzeJob("hive0", "partitioned_db",
                "t1", Lists.newArrayList(), Lists.newArrayList(),
                StatsConstants.AnalyzeType.FULL,
                StatsConstants.ScheduleType.ONCE, Maps.newHashMap(), StatsConstants.ScheduleStatus.FINISH,
                LocalDateTime.MIN);
        Assertions.assertEquals("[-1, hive0, partitioned_db, t1, ALL, FULL, ONCE, {}, FINISH, None, ]",
                ShowAnalyzeJobStmt.showAnalyzeJobs(getConnectContext(), externalAnalyzeJob).toString());

        sql = "show analyze job";
        analyzeSuccess(sql);

        sql = "show analyze job where catalog = 'hive0'";
        ShowAnalyzeJobStmt stmt = (ShowAnalyzeJobStmt) analyzeSuccess(sql);
        getConnectContext().getGlobalStateMgr().getAnalyzeMgr().addAnalyzeJob(externalAnalyzeJob);
        String res = ShowExecutor.execute(stmt, getConnectContext()).getResultRows().toString();
        Assertions.assertTrue(res.contains("hive0, partitioned_db, t1, ALL, FULL, ONCE, {}, FINISH, None"));

        sql = "show analyze job where catalog = 'xxxx'";
        stmt = (ShowAnalyzeJobStmt) analyzeSuccess(sql);
        res = ShowExecutor.execute(stmt, getConnectContext()).getResultRows().toString();
        Assertions.assertEquals("[]", res);

        sql = "show analyze status where id = 1";
        analyzeFail(sql, "Detail message: Invalid right operator in predicate 'id = 1'. Right side must be a string literal." +
                " Example: column = 'value' or column LIKE 'pattern%'");
        analyzeSuccess("show analyze status where id = '1'");

        sql = "show analyze status where id > 1";
        analyzeFail(sql, "Invalid predicate in SHOW statement. Only '=' and 'LIKE' operators are supported. Found: 'id > 1'");

        sql = "show analyze status where max(id) = 6";
        analyzeFail(sql, "Invalid left operator in predicate 'max(id) = 6'. " +
                "Left side must be a column reference.");

        analyzeSuccess("show analyze status where db_name like '%tpc%'");
        analyzeSuccess("show analyze status where db_name like '%tpc%' and id = '123456'");

        AnalyzeStatus analyzeStatus = new NativeAnalyzeStatus(-1, testDb.getId(), table.getId(), Lists.newArrayList(),
                StatsConstants.AnalyzeType.FULL,
                StatsConstants.ScheduleType.ONCE, Maps.newHashMap(), LocalDateTime.of(
                2020, 1, 1, 1, 1));
        analyzeStatus.setEndTime(LocalDateTime.of(2020, 1, 1, 1, 1));
        analyzeStatus.setStatus(StatsConstants.ScheduleStatus.FAILED);
        analyzeStatus.setReason("Test Failed");
        Assertions.assertEquals("[-1, default_catalog.test, t0, ALL, FULL, ONCE, FAILED, " +
                        "2020-01-01 01:01:00, 2020-01-01 01:01:00, " +
                        "{}, Test Failed]",
                ShowAnalyzeStatusStmt.showAnalyzeStatus(getConnectContext(), analyzeStatus).toString());

        AnalyzeStatus extenalAnalyzeStatus = new ExternalAnalyzeStatus(-1, "hive0", "partitioned_db",
                "tx", "tx:xxxx", Lists.newArrayList(), StatsConstants.AnalyzeType.FULL,
                StatsConstants.ScheduleType.ONCE, Maps.newHashMap(), LocalDateTime.MIN);
        Assertions.assertNull(ShowAnalyzeStatusStmt.showAnalyzeStatus(getConnectContext(), extenalAnalyzeStatus));

        sql = "show histogram meta where updateTime = '2020-01-01 01:01:00'";
        ShowHistogramStatsMetaStmt showHistogramStatsMetaStmt = (ShowHistogramStatsMetaStmt) analyzeSuccess(sql);
        HistogramStatsMeta histogramStatsMeta = new HistogramStatsMeta(testDb.getId(), table.getId(), "v1",
                StatsConstants.AnalyzeType.HISTOGRAM, LocalDateTime.of(
                2020, 1, 1, 1, 1),
                Maps.newHashMap());
        Assertions.assertEquals("[test, t0, v1, HISTOGRAM, 2020-01-01 01:01:00, {}]",
                ShowExecutor.showHistogramStatsMeta(getConnectContext(), histogramStatsMeta).toString());

        getConnectContext().getGlobalStateMgr().getAnalyzeMgr().addHistogramStatsMeta(histogramStatsMeta);
        res = ShowExecutor.execute(showHistogramStatsMetaStmt, getConnectContext()).getResultRows().toString();
        Assertions.assertEquals("[[test, t0, v1, HISTOGRAM, 2020-01-01 01:01:00, {}]]", res);
    }

    @Test
    public void testShowWithOrderByLimit() {
        Database db = getConnectContext().getGlobalStateMgr().getLocalMetastore().getDb("db");

        Table tbl = db.getTable("tbl");
        Table tb2 = db.getTable("tb2");
        Table structA = db.getTable("struct_a");
        Table upperTbl = db.getTable("upper_tbl");

        AnalyzeMgr analyzeMgr = getConnectContext().getGlobalStateMgr().getAnalyzeMgr();
        analyzeMgr.dropBasicStatsMetaAndData(getConnectContext(),
                List.of(tbl.getId(), tb2.getId(), structA.getId(), upperTbl.getId()));


        BasicStatsMeta meta1 = new BasicStatsMeta(db.getId(), tbl.getId(), null,
                StatsConstants.AnalyzeType.FULL,
                LocalDateTime.of(2022, 1, 1, 10, 0),
                Maps.newHashMap(),
                1000);

        Map<String, String> sampleProps = new HashMap<>();
        sampleProps.put("sample_ratio", "0.3");

        BasicStatsMeta meta2 = new BasicStatsMeta(db.getId(), tb2.getId(),
                Arrays.asList("kk1", "kk2"),
                StatsConstants.AnalyzeType.SAMPLE,
                LocalDateTime.of(2022, 3, 15, 14, 30),
                sampleProps,
                500);

        BasicStatsMeta meta3 = new BasicStatsMeta(db.getId(), structA.getId(),
                Arrays.asList("a", "b"),
                StatsConstants.AnalyzeType.FULL,
                LocalDateTime.of(2021, 12, 31, 23, 59),
                Maps.newHashMap(),
                10000);

        Map<String, String> sampleProps2 = new HashMap<>();
        sampleProps2.put("sample_ratio", "0.5");
        sampleProps2.put("time_cost", "45s");

        BasicStatsMeta meta4 = new BasicStatsMeta(db.getId(), upperTbl.getId(),
                Arrays.asList("Ka1", "Kb2"),
                StatsConstants.AnalyzeType.SAMPLE,
                LocalDateTime.of(2023, 5, 20, 8, 45),
                sampleProps2,
                2500);

        analyzeMgr.addBasicStatsMeta(meta1);
        analyzeMgr.addBasicStatsMeta(meta2);
        analyzeMgr.addBasicStatsMeta(meta3);
        analyzeMgr.addBasicStatsMeta(meta4);

        // case 1: Sort by update time in descending order
        String sql1 = "show stats meta order by `UpdateTime` desc";
        ShowBasicStatsMetaStmt stmt1 = (ShowBasicStatsMetaStmt) analyzeSuccess(sql1);
        List<List<String>> res1 = ShowExecutor.execute(stmt1, getConnectContext()).getResultRows();

        // should be meta4, meta2, meta1, meta3
        Assertions.assertEquals(4, res1.size());

        // First row should be meta4 (2023-05-20)
        Assertions.assertEquals("db", res1.get(0).get(0)); // Database
        Assertions.assertEquals("upper_tbl", res1.get(0).get(1)); // Table
        Assertions.assertEquals("SAMPLE", res1.get(0).get(3)); // Type
        Assertions.assertEquals("2023-05-20 08:45:00", res1.get(0).get(4)); // UpdateTime
        Assertions.assertTrue(res1.get(0).get(5).contains("sample_ratio")); // Properties
        Assertions.assertTrue(res1.get(0).get(5).contains("time_cost")); // Properties

        // Second row should be meta2 (2022-03-15)
        Assertions.assertEquals("db", res1.get(1).get(0));
        Assertions.assertEquals("tb2", res1.get(1).get(1));
        Assertions.assertEquals("SAMPLE", res1.get(1).get(3));
        Assertions.assertEquals("2022-03-15 14:30:00", res1.get(1).get(4));
        Assertions.assertTrue(res1.get(1).get(5).contains("sample_ratio")); // Properties

        // Third row should be meta1 (2022-01-01)
        Assertions.assertEquals("db", res1.get(2).get(0));
        Assertions.assertEquals("tbl", res1.get(2).get(1));
        Assertions.assertEquals("FULL", res1.get(2).get(3));
        Assertions.assertEquals("2022-01-01 10:00:00", res1.get(2).get(4));

        // Fourth row should be meta3 (2021-12-31)
        Assertions.assertEquals("db", res1.get(3).get(0));
        Assertions.assertEquals("struct_a", res1.get(3).get(1));
        Assertions.assertEquals("FULL", res1.get(3).get(3));
        Assertions.assertEquals("2021-12-31 23:59:00", res1.get(3).get(4));

        // case 2: Sort by table name and limit results
        String sql2 = "show stats meta order by `Table` asc limit 2";
        ShowBasicStatsMetaStmt stmt2 = (ShowBasicStatsMetaStmt) analyzeSuccess(sql2);
        List<List<String>> res2 = ShowExecutor.execute(stmt2, getConnectContext()).getResultRows();

        // Should return the first 2 records sorted by table name
        Assertions.assertEquals(2, res2.size());

        // First row should be struct_a table
        Assertions.assertEquals("struct_a", res2.get(0).get(1)); // Table

        // Second row should be tb2 table
        Assertions.assertEquals("tb2", res2.get(1).get(1)); // Table

        // Test case 3: Sort by type
        String sql3 = "show stats meta order by `Type` asc";
        ShowBasicStatsMetaStmt stmt3 = (ShowBasicStatsMetaStmt) analyzeSuccess(sql3);
        List<List<String>> res3 = ShowExecutor.execute(stmt3, getConnectContext()).getResultRows();

        // should be sorted by type in alphabetical order
        Assertions.assertEquals(4, res3.size());

        // Types should be in alphabetical order: FULL, SAMPLE
        String[] expectedTypeOrder = {"FULL", "FULL", "SAMPLE", "SAMPLE"};
        for (int i = 0; i < res3.size(); i++) {
            Assertions.assertEquals(expectedTypeOrder[i], res3.get(i).get(3)); // Type
        }

        // case 4: Sort by type and update time
        String sql4 = "show stats meta order by `Type` asc, `UpdateTime` desc";
        ShowBasicStatsMetaStmt stmt4 = (ShowBasicStatsMetaStmt) analyzeSuccess(sql4);
        List<List<String>> res4 = ShowExecutor.execute(stmt4, getConnectContext()).getResultRows();

        // should be sorted by type ascending, and within each type by time descending
        Assertions.assertEquals(4, res4.size());

        // First and second rows should be FULL type, sorted by time descending
        Assertions.assertEquals("FULL", res4.get(0).get(3));
        Assertions.assertEquals("FULL", res4.get(1).get(3));

        LocalDateTime time1 = LocalDateTime.parse(res4.get(0).get(4),
                DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
        LocalDateTime time2 = LocalDateTime.parse(res4.get(1).get(4),
                DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
        Assertions.assertTrue(time1.isAfter(time2));

        Assertions.assertEquals("SAMPLE", res4.get(2).get(3));
        Assertions.assertEquals("SAMPLE", res4.get(3).get(3));

        LocalDateTime time3 = LocalDateTime.parse(res4.get(2).get(4),
                DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
        LocalDateTime time4 = LocalDateTime.parse(res4.get(3).get(4),
                DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
        Assertions.assertTrue(time3.isAfter(time4));

        // case 5: Filter by property content and sort
        String sql6 = "show stats meta where `Properties` like '%sample_ratio%' order by `Table` desc";
        ShowBasicStatsMetaStmt stmt6 = (ShowBasicStatsMetaStmt) analyzeSuccess(sql6);
        List<List<String>> res6 = ShowExecutor.execute(stmt6, getConnectContext()).getResultRows();

        // should have meta2 and meta4, sorted by table name in descending order
        Assertions.assertEquals(2, res6.size());

        // First row should be upper_tbl table
        Assertions.assertEquals("upper_tbl", res6.get(0).get(1)); // Table
        Assertions.assertEquals("SAMPLE", res6.get(0).get(3)); // Type

        // Second row should be tb2 table
        Assertions.assertEquals("tb2", res6.get(1).get(1)); // Table
        Assertions.assertEquals("SAMPLE", res6.get(1).get(3)); // Type

        // case 6: Complex condition with limit
        String sql7 = "show stats meta where `Type` = 'FULL' order by `UpdateTime` desc limit 1";
        ShowBasicStatsMetaStmt stmt7 = (ShowBasicStatsMetaStmt) analyzeSuccess(sql7);
        List<List<String>> res7 = ShowExecutor.execute(stmt7, getConnectContext()).getResultRows();

        // should only have meta1
        Assertions.assertEquals(1, res7.size());
        Assertions.assertEquals("db", res7.get(0).get(0)); // Database
        Assertions.assertEquals("tbl", res7.get(0).get(1)); // Table
        Assertions.assertEquals("ALL", res7.get(0).get(2)); // Columns
        Assertions.assertEquals("FULL", res7.get(0).get(3)); // Type
        Assertions.assertEquals("2022-01-01 10:00:00", res7.get(0).get(4)); // UpdateTime

        // case 7: Test limit only
        String sql8 = "show stats meta limit 3";
        ShowBasicStatsMetaStmt stmt8 = (ShowBasicStatsMetaStmt) analyzeSuccess(sql8);
        List<List<String>> res8 = ShowExecutor.execute(stmt8, getConnectContext()).getResultRows();

        Assertions.assertEquals(3, res8.size());

        // case 8: Test ORDER BY multiple columns and LIMIT combination
        String sql9 = "show stats meta order by `Database` asc, `Table` desc, `UpdateTime` desc limit 2";
        ShowBasicStatsMetaStmt stmt9 = (ShowBasicStatsMetaStmt) analyzeSuccess(sql9);
        List<List<String>> res9 = ShowExecutor.execute(stmt9, getConnectContext()).getResultRows();

        Assertions.assertEquals(2, res9.size());
        Assertions.assertEquals("upper_tbl", res9.get(0).get(1)); // Table
        Assertions.assertEquals("tbl", res9.get(1).get(1)); // Table
    }

    @Test
    public void testShowStatsMetaSkipsCostlyColumnsForFilteredRows() {
        Database db = getConnectContext().getGlobalStateMgr().getLocalMetastore().getDb("db");
        Table tbl = db.getTable("tbl");
        Table tb2 = db.getTable("tb2");
        AnalyzeMgr analyzeMgr = getConnectContext().getGlobalStateMgr().getAnalyzeMgr();
        analyzeMgr.dropBasicStatsMetaAndData(getConnectContext(), List.of(tbl.getId(), tb2.getId()));
        analyzeMgr.addBasicStatsMeta(new BasicStatsMeta(db.getId(), tbl.getId(), null,
                StatsConstants.AnalyzeType.FULL, LocalDateTime.of(2022, 1, 1, 10, 0), Maps.newHashMap(), 1000));
        analyzeMgr.addBasicStatsMeta(new BasicStatsMeta(db.getId(), tb2.getId(), null,
                StatsConstants.AnalyzeType.SAMPLE, LocalDateTime.of(2022, 3, 15, 14, 30), Maps.newHashMap(), 5000));
        // the catalog does not exist, so building its row fails
        analyzeMgr.replayAddExternalBasicStatsMeta(new ExternalBasicStatsMeta("no_such_catalog", "db1", "t1", null,
                StatsConstants.AnalyzeType.FULL, LocalDateTime.of(2022, 1, 1, 10, 0), Maps.newHashMap()));

        List<String> healthTables = new ArrayList<>();
        List<String> remoteDbs = new ArrayList<>();
        new MockUp<BasicStatsMeta>() {
            @Mock
            public BasicStatsMeta.TableHealthyMetrics getTableHealthyMetrics(Invocation inv, Table table) {
                healthTables.add(table.getName());
                return inv.proceed();
            }
        };
        new MockUp<MetadataMgr>() {
            @Mock
            public Database getDb(Invocation inv, ConnectContext context, String catalogName, String dbName) {
                remoteDbs.add(catalogName);
                return inv.proceed();
            }
        };
        try {
            // WHERE on a cheap column: health and remote tables are only loaded for the matching row
            List<List<String>> res = ShowExecutor.execute(
                    (ShowBasicStatsMetaStmt) analyzeSuccess("show stats meta where `Table` = 'tb2'"),
                    getConnectContext()).getResultRows();
            Assertions.assertEquals(1, res.size());
            Assertions.assertEquals("tb2", res.get(0).get(1));
            Assertions.assertFalse(res.get(0).get(6).isEmpty());
            Assertions.assertFalse(res.get(0).get(9).isEmpty());
            Assertions.assertFalse(res.get(0).get(10).isEmpty());
            Assertions.assertEquals(List.of("tb2"), healthTables);
            Assertions.assertTrue(remoteDbs.isEmpty(), remoteDbs.toString());

            // WHERE on a costly column: every row is built, and filtered afterwards
            healthTables.clear();
            res = ShowExecutor.execute(
                    (ShowBasicStatsMetaStmt) analyzeSuccess(
                            "show stats meta where `Healthy` like '%' and `Database` = 'db'"),
                    getConnectContext()).getResultRows();
            Assertions.assertTrue(res.stream().anyMatch(r -> r.get(1).equals("tbl")), res.toString());
            Assertions.assertTrue(res.stream().anyMatch(r -> r.get(1).equals("tb2")), res.toString());
            Assertions.assertTrue(healthTables.containsAll(List.of("tbl", "tb2")), healthTables.toString());
            Assertions.assertTrue(remoteDbs.contains("no_such_catalog"), remoteDbs.toString());

            // LIMIT without WHERE / ORDER BY stops once enough rows are built
            healthTables.clear();
            res = ShowExecutor.execute((ShowBasicStatsMetaStmt) analyzeSuccess("show stats meta limit 1"),
                    getConnectContext()).getResultRows();
            Assertions.assertEquals(1, res.size());
            Assertions.assertEquals(1, healthTables.size(), healthTables.toString());

            // the row of an unreachable catalog is skipped without failing the statement
            res = ShowExecutor.execute((ShowBasicStatsMetaStmt) analyzeSuccess("show stats meta"),
                    getConnectContext()).getResultRows();
            Assertions.assertTrue(res.stream().noneMatch(r -> r.get(0).startsWith("no_such_catalog")), res.toString());
        } finally {
            analyzeMgr.getExternalBasicStatsMetaMap().values().removeIf(m -> m.getCatalogName().equals("no_such_catalog"));
            analyzeMgr.dropBasicStatsMetaAndData(getConnectContext(), List.of(tbl.getId(), tb2.getId()));
        }
    }

    @Test
    public void testShowAnalyzeStatusLoadsTablesOnlyForFilteredRows() {
        Database db = getConnectContext().getGlobalStateMgr().getLocalMetastore().getDb("db");
        Table tbl = db.getTable("tbl");
        AnalyzeMgr analyzeMgr = getConnectContext().getGlobalStateMgr().getAnalyzeMgr();
        // the smallest ids, so these two come first in the id order of SHOW ANALYZE STATUS
        long nativeId = Long.MIN_VALUE + 1;
        long externalId = Long.MIN_VALUE + 2;
        AnalyzeStatus nativeStatus = new NativeAnalyzeStatus(nativeId, db.getId(), tbl.getId(),
                Lists.newArrayList(), StatsConstants.AnalyzeType.FULL, StatsConstants.ScheduleType.ONCE,
                Maps.newHashMap(), LocalDateTime.of(2022, 1, 1, 10, 0));
        nativeStatus.setStatus(StatsConstants.ScheduleStatus.FINISH);
        analyzeMgr.replayAddAnalyzeStatus(nativeStatus);
        // the catalog does not exist, so loading its table fails
        AnalyzeStatus externalStatus = new ExternalAnalyzeStatus(externalId, "no_such_catalog", "db1", "t1",
                "t1:uuid", Lists.newArrayList(), StatsConstants.AnalyzeType.FULL, StatsConstants.ScheduleType.ONCE,
                Maps.newHashMap(), LocalDateTime.of(2022, 1, 1, 10, 0));
        externalStatus.setStatus(StatsConstants.ScheduleStatus.FINISH);
        analyzeMgr.replayAddAnalyzeStatus(externalStatus);

        List<String> loadedCatalogs = new ArrayList<>();
        new MockUp<MetadataMgr>() {
            @Mock
            public Table getTable(Invocation inv, ConnectContext context, String catalogName, String dbName,
                                  String tblName) {
                loadedCatalogs.add(catalogName);
                return inv.proceed();
            }
        };
        try {
            // WHERE on a column known before the table is loaded: other rows never load their table
            List<List<String>> res = ShowExecutor.execute(
                    (ShowAnalyzeStatusStmt) analyzeSuccess("show analyze status where `Id` = '" + nativeId + "'"),
                    getConnectContext()).getResultRows();
            Assertions.assertEquals(1, res.size(), res.toString());
            Assertions.assertEquals("tbl", res.get(0).get(2));
            Assertions.assertTrue(loadedCatalogs.contains("default_catalog"), loadedCatalogs.toString());
            Assertions.assertFalse(loadedCatalogs.contains("no_such_catalog"), loadedCatalogs.toString());

            // WHERE on Columns, which needs the table: every row loads it, and is filtered afterwards
            loadedCatalogs.clear();
            res = ShowExecutor.execute(
                    (ShowAnalyzeStatusStmt) analyzeSuccess(
                            "show analyze status where `Columns` like '%' and `Table` = 'tbl'"),
                    getConnectContext()).getResultRows();
            Assertions.assertTrue(res.stream().anyMatch(r -> r.get(0).equals(String.valueOf(nativeId))),
                    res.toString());
            Assertions.assertTrue(loadedCatalogs.contains("no_such_catalog"), loadedCatalogs.toString());

            // LIMIT without WHERE / ORDER BY stops once enough rows are built
            loadedCatalogs.clear();
            res = ShowExecutor.execute((ShowAnalyzeStatusStmt) analyzeSuccess("show analyze status limit 1"),
                    getConnectContext()).getResultRows();
            Assertions.assertEquals(1, res.size());
            Assertions.assertEquals(String.valueOf(nativeId), res.get(0).get(0));
            Assertions.assertEquals(List.of("default_catalog"), loadedCatalogs);
        } finally {
            analyzeMgr.getAnalyzeStatusMap().remove(nativeId);
            analyzeMgr.getAnalyzeStatusMap().remove(externalId);
        }
    }

    @Test
    public void testStatisticsSqlBuilder() {
        Database database = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(database.getFullName(), "t0");
        System.out.println(table.getPartitions());
        Partition partition = (new ArrayList<>(table.getPartitions())).get(0);

        Column v1 = table.getColumn("v1");
        Column v2 = table.getColumn("v2");

        Assertions.assertEquals(String.format("SELECT cast(10 as INT), now(), " +
                        "db_id, table_id, column_name," +
                        " sum(row_count), " +
                        "cast(sum(data_size) as bigint), hll_union_agg(ndv), sum(null_count),  " +
                        "cast(max(cast(nullif(max, '') as bigint)) as string), " +
                        "cast(min(cast(nullif(min, '') as bigint)) as string), " +
                        "cast(avg(collection_size) as bigint) FROM column_statistics " +
                        "WHERE table_id = %d and column_name in (\"v1\", \"v2\") " +
                        "GROUP BY db_id, table_id, column_name", table.getId()),
                StatisticSQLBuilder.buildQueryFullStatisticsSQL(table.getId(),
                        Lists.newArrayList("v1", "v2"), Lists.newArrayList(v1.getType(), v2.getType())));

        Assertions.assertEquals(String.format(
                        "SELECT cast(1 as INT), update_time, db_id, table_id, column_name, row_count, " +
                                "data_size, distinct_count, null_count, max, min " +
                                "FROM table_statistic_v1 WHERE db_id = %d and table_id = %d and column_name in ('v1', 'v2')",
                        database.getId(), table.getId()),
                StatisticSQLBuilder.buildQuerySampleStatisticsSQL(database.getId(),
                        table.getId(), Lists.newArrayList("v1", "v2")));

        new FullStatisticsCollectJob(database, table,
                Lists.newArrayList(partition.getId()),
                Lists.newArrayList("v1", "v2"), StatsConstants.AnalyzeType.FULL,
                StatsConstants.ScheduleType.SCHEDULE,
                Maps.newHashMap());
    }

    @Test
    public void testHistogram() {
        String sql = "analyze table t0 update histogram on v1,v2 with 256 buckets";
        AnalyzeStmt analyzeStmt = (AnalyzeStmt) analyzeSuccess(sql);
        Assertions.assertTrue(analyzeStmt.getAnalyzeTypeDesc() instanceof AnalyzeHistogramDesc);
        Assertions.assertEquals(((AnalyzeHistogramDesc) (analyzeStmt.getAnalyzeTypeDesc())).getBuckets(), 256);

        sql = "analyze table t0 drop histogram on v1";
        DropHistogramStmt dropHistogramStmt = (DropHistogramStmt) analyzeSuccess(sql);
        Assertions.assertEquals("test", dropHistogramStmt.getDbName());
        Assertions.assertEquals("t0", dropHistogramStmt.getTableName());
        Assertions.assertEquals(dropHistogramStmt.getColumnNames().toString(), "[v1]");
    }

    @Test
    public void testIcebergHistogram() throws Exception {
        // mocking a catalog replaces the metadata manager the other tests' hive0 lives in: restore it afterwards
        MetadataMgr metadataMgr = GlobalStateMgr.getCurrentState().getMetadataMgr();
        ConnectorPlanTestBase.mockCatalog(getConnectContext(), "iceberg0");
        try {
            AnalyzeStmt analyzeStmt = (AnalyzeStmt) analyzeSuccess(
                    "analyze table iceberg0.unpartitioned_db.t0 update histogram on id with 64 buckets " +
                            "properties('scan_rows_cap' = '1000')");
            Assertions.assertTrue(analyzeStmt.getAnalyzeTypeDesc() instanceof AnalyzeHistogramDesc);
            Assertions.assertEquals(64, ((AnalyzeHistogramDesc) analyzeStmt.getAnalyzeTypeDesc()).getBuckets());
            Assertions.assertEquals("1000",
                    analyzeStmt.getProperties().get(StatsConstants.EXTERNAL_ANALYZE_SCAN_ROWS_CAP));
            // a partitioned table: the sample ratio comes from the snapshot's record count, no partition listing
            analyzeSuccess("analyze table iceberg0.partitioned_db.t1 update histogram on id with 64 buckets");
            // a scheduled job would run as a SAMPLE column statistics job
            analyzeFail("create analyze table iceberg0.unpartitioned_db.t0 update histogram on id with 64 buckets",
                    "Can't create a scheduled histogram job on table type is ICEBERG");
        } finally {
            ConnectorPlanTestBase.dropCatalog("iceberg0");
            GlobalStateMgr.getCurrentState().setMetadataMgr(metadataMgr);
        }
    }

    @Test
    public void testHistogramUnsupportedColumnType() {
        String msg = "Can't create histogram statistics on column type is";
        // complex types
        analyzeFail("analyze table db.tb_unsupported_histogram update histogram on c_array with 256 buckets", msg);
        analyzeFail("analyze table db.tb_unsupported_histogram update histogram on c_struct with 256 buckets", msg);
        analyzeFail("analyze table db.tb_unsupported_histogram update histogram on c_map with 256 buckets", msg);
        // json type
        analyzeFail("analyze table db.tb_unsupported_histogram update histogram on c_json with 256 buckets", msg);
        // binary type
        analyzeFail("analyze table db.tb_unsupported_histogram update histogram on c_varbinary with 256 buckets", msg);
        // only-metric types
        analyzeFail("analyze table db.tb_metric_histogram update histogram on c_hll with 256 buckets", msg);
        analyzeFail("analyze table db.tb_metric_histogram update histogram on c_bitmap with 256 buckets", msg);
        analyzeFail("analyze table db.tb_metric_histogram update histogram on c_percentile with 256 buckets", msg);
    }

    @Test
    public void testHistogramAllColumnsSkipsUnsupportedColumnType() {
        AnalyzeStmt analyzeStmt = (AnalyzeStmt) analyzeSuccess(
                "analyze table db.tb_unsupported_histogram update histogram on all columns");
        Assertions.assertEquals(List.of("k1"), analyzeStmt.getColumnNames());
    }

    @Test
    public void testHistogramSampleRatio() {
        OlapTable t0 = (OlapTable) starRocksAssert.getCtx().getGlobalStateMgr()
                .getLocalMetastore().getDb("db").getTable("tbl");
        for (Partition partition : t0.getAllPartitions()) {
            partition.getDefaultPhysicalPartition().getLatestBaseIndex().setRowCount(10000);
        }

        String sql = "analyze table db.tbl update histogram on kk1 with 256 buckets " +
                "properties(\"histogram_sample_ratio\"=\"0.1\")";
        AnalyzeStmt analyzeStmt = (AnalyzeStmt) analyzeSuccess(sql);
        Assertions.assertEquals("1", analyzeStmt.getProperties().get(StatsConstants.HISTOGRAM_SAMPLE_RATIO));

        for (Partition partition : t0.getAllPartitions()) {
            partition.getDefaultPhysicalPartition().getLatestBaseIndex().setRowCount(400000);
        }

        sql = "analyze table db.tbl update histogram on kk1 with 256 buckets " +
                "properties(\"histogram_sample_ratio\"=\"0.2\")";
        analyzeStmt = (AnalyzeStmt) analyzeSuccess(sql);
        Assertions.assertEquals("0.5", analyzeStmt.getProperties().get(StatsConstants.HISTOGRAM_SAMPLE_RATIO));

        for (Partition partition : t0.getAllPartitions()) {
            partition.getDefaultPhysicalPartition().getLatestBaseIndex().setRowCount(20000000);
        }
        sql = "analyze table db.tbl update histogram on kk1 with 256 buckets " +
                "properties(\"histogram_sample_ratio\"=\"0.9\")";
        analyzeStmt = (AnalyzeStmt) analyzeSuccess(sql);
        Assertions.assertEquals("0.5", analyzeStmt.getProperties().get(StatsConstants.HISTOGRAM_SAMPLE_RATIO));
    }

    @Test
    public void testDropStats() {
        String sql = "drop stats t0";
        DropStatsStmt dropStatsStmt = (DropStatsStmt) analyzeSuccess(sql);
        Assertions.assertEquals("t0", dropStatsStmt.getTableName());

        Assertions.assertEquals("DELETE FROM table_statistic_v1 WHERE TABLE_ID = 10004",
                StatisticSQLBuilder.buildDropStatisticsSQL(10004L, StatsConstants.AnalyzeType.SAMPLE));
        Assertions.assertEquals("DELETE FROM column_statistics WHERE TABLE_ID = 10004",
                StatisticSQLBuilder.buildDropStatisticsSQL(10004L, StatsConstants.AnalyzeType.FULL));
    }

    @Test
    public void testDropTableOnMultiColumnStats() {
        String sql = "drop multiple columns stats t0";
        DropStatsStmt dropStatsStmt = (DropStatsStmt) analyzeSuccess(sql);
        Assertions.assertEquals("t0", dropStatsStmt.getTableName());
        Assertions.assertTrue(dropStatsStmt.isMultiColumn());
        Assertions.assertEquals("DELETE FROM multi_column_statistics WHERE TABLE_ID = 10004",
                StatisticSQLBuilder.buildDropMultipleStatisticsSQL(10004L));
    }

    @Test
    public void testKillAnalyze() {
        String sql = "kill analyze 1";
        analyzeSuccess(sql);

        GlobalStateMgr.getCurrentState().getAnalyzeMgr().registerConnection(1, getConnectContext());
        Assertions.assertThrows(SemanticException.class,
                () -> GlobalStateMgr.getCurrentState().getAnalyzeMgr().unregisterConnection(2, true));
        GlobalStateMgr.getCurrentState().getAnalyzeMgr().unregisterConnection(1, true);
        Assertions.assertThrows(SemanticException.class,
                () -> GlobalStateMgr.getCurrentState().getAnalyzeMgr().unregisterConnection(1, true));
    }

    @Test
    public void testKillAnalyzeWithUserVariable() throws Exception {
        // Set user variable
        String setSql = "set @analyze_id = 123";
        SetStmt setStmt = (SetStmt) analyzeSuccess(setSql);
        SetExecutor setExecutor = new SetExecutor(getConnectContext(), setStmt);
        setExecutor.execute();

        // Test parsing and analyzing kill analyze with user variable
        String killSql = "kill analyze @analyze_id";
        KillAnalyzeStmt killAnalyzeStmt = (KillAnalyzeStmt) analyzeSuccess(killSql);
        Assertions.assertTrue(killAnalyzeStmt.hasUserVariable());
        Assertions.assertNotNull(killAnalyzeStmt.getUserVariableExpr());
        Assertions.assertEquals("analyze_id", killAnalyzeStmt.getUserVariableExpr().getName());

        // Test execution
        GlobalStateMgr.getCurrentState().getAnalyzeMgr().registerConnection(123, getConnectContext());
        StmtExecutor executor = StmtExecutor.newInternalExecutor(getConnectContext(), killAnalyzeStmt);
        executor.execute();
        Assertions.assertNull(getConnectContext().getState().getErrorCode());
        Assertions.assertEquals(
                "Getting analyzing error. Detail message: User variable 'analyze_id' must be an integer, but got " +
                        "varchar.",
                getConnectContext().getState().getErrorMessage());
    }

    @Test
    public void testKillAnalyzeWithUserVariableNotSet() throws Exception {
        // Test with unset user variable
        String killSql = "kill analyze @unset_var";
        KillAnalyzeStmt killAnalyzeStmt = (KillAnalyzeStmt) analyzeSuccess(killSql);
        StmtExecutor executor = StmtExecutor.newInternalExecutor(getConnectContext(), killAnalyzeStmt);
        executor.execute();
        String message = getConnectContext().getState().getErrorMessage();
        Assertions.assertTrue(message.contains("is not set"), message);
    }

    @Test
    public void testKillAnalyzeWithUserVariableNonInteger() throws Exception {
        // Set user variable to string
        String setSql = "set @analyze_id = 'not_a_number'";
        SetStmt setStmt = (SetStmt) analyzeSuccess(setSql);
        SetExecutor setExecutor = new SetExecutor(getConnectContext(), setStmt);
        setExecutor.execute();

        // Test kill analyze with non-integer user variable
        String killSql = "kill analyze @analyze_id";
        KillAnalyzeStmt killAnalyzeStmt = (KillAnalyzeStmt) analyzeSuccess(killSql);
        StmtExecutor executor = StmtExecutor.newInternalExecutor(getConnectContext(), killAnalyzeStmt);
        executor.execute();
        String message = getConnectContext().getState().getErrorMessage();
        Assertions.assertTrue(message.contains("must be an integer"), message);
    }

    @Test
    public void testDropAnalyzeTest() {
        String sql = "drop analyze 10";
        StatementBase stmt = analyzeSuccess(sql);
        try {
            DDLStmtExecutor.execute(stmt, getConnectContext());
        } catch (Exception ignore) {
            Assertions.fail();
        }
    }

    @Test
    public void testAnalyzeStatus() throws MetaNotFoundException {
        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(testDb.getFullName(), "t0");
        AnalyzeStatus analyzeStatus = new NativeAnalyzeStatus(-1, testDb.getId(), table.getId(), Lists.newArrayList(),
                StatsConstants.AnalyzeType.FULL,
                StatsConstants.ScheduleType.ONCE, Maps.newHashMap(), LocalDateTime.of(
                2020, 1, 1, 1, 1));
        analyzeStatus.setEndTime(LocalDateTime.of(2020, 1, 1, 1, 1));
        analyzeStatus.setStatus(StatsConstants.ScheduleStatus.RUNNING);
        Assertions.assertEquals(
                "[-1, default_catalog.test, t0, ALL, FULL, ONCE, RUNNING (0%), 2020-01-01 01:01:00, 2020-01-01 01:01:00," +
                        " {}, ]", ShowAnalyzeStatusStmt.showAnalyzeStatus(getConnectContext(), analyzeStatus).toString());

        analyzeStatus.setProgress(50);
        Assertions.assertEquals(
                "[-1, default_catalog.test, t0, ALL, FULL, ONCE, RUNNING (50%), 2020-01-01 01:01:00, 2020-01-01 01:01:00," +
                        " {}, ]", ShowAnalyzeStatusStmt.showAnalyzeStatus(getConnectContext(), analyzeStatus).toString());

        analyzeStatus.setStatus(StatsConstants.ScheduleStatus.FINISH);
        Assertions.assertEquals(
                "[-1, default_catalog.test, t0, ALL, FULL, ONCE, SUCCESS, 2020-01-01 01:01:00, 2020-01-01 01:01:00," +
                        " {}, ]", ShowAnalyzeStatusStmt.showAnalyzeStatus(getConnectContext(), analyzeStatus).toString());

        analyzeStatus.setStatus(StatsConstants.ScheduleStatus.FAILED);
        Assertions.assertEquals(
                "[-1, default_catalog.test, t0, ALL, FULL, ONCE, FAILED, 2020-01-01 01:01:00, 2020-01-01 01:01:00," +
                        " {}, ]", ShowAnalyzeStatusStmt.showAnalyzeStatus(getConnectContext(), analyzeStatus).toString());
    }

    @Test
    public void testObjectColumns() {
        Database database = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("db");
        OlapTable table =
                (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(database.getFullName(), "tb2");

        Column kk1 = table.getColumn("kk1");
        Column kk2 = table.getColumn("kk2");

        String pattern = String.format("SELECT cast(10 as INT), now(), db_id, table_id, column_name, sum(row_count), " +
                "cast(sum(data_size) as bigint), hll_union_agg(ndv), sum(null_count),  " +
                "cast(max(cast(nullif(max, '') as string)) as string), cast(min(cast(nullif(min, '') as string)) as string), " +
                "cast(avg(collection_size) as bigint) " +
                "FROM column_statistics WHERE table_id = %d and column_name in (\"kk2\") " +
                "GROUP BY db_id, table_id, column_name " +
                "UNION ALL SELECT cast(10 as INT), now(), db_id, table_id, column_name, " +
                "sum(row_count), cast(sum(data_size) as bigint), hll_union_agg(ndv), sum(null_count),  " +
                "cast(max(cast(nullif(max, '') as bigint)) as string), cast(min(cast(nullif(min, '') as bigint)) as string), " +
                "cast(avg(collection_size) as bigint) " +
                "FROM column_statistics WHERE table_id = %d and column_name in (\"kk1\") " +
                "GROUP BY db_id, table_id, column_name", table.getId(), table.getId());
        String content = StatisticSQLBuilder.buildQueryFullStatisticsSQL(table.getId(),
                Lists.newArrayList("kk1", "kk2"), Lists.newArrayList(kk1.getType(), kk2.getType()));
        Assertions.assertEquals(pattern, content);
    }

    @Test
    public void testQueryDict() throws Exception {
        String column = "case";
        String catalogName = "default_catalog";
        String dbName = "select";
        String tblName = "insert";
        String sql = "select cast(" + 1 + " as Int), " +
                "cast(" + 2 + " as bigint), " +
                "dict_merge(" + StatisticUtils.quoting(column) + ", 255) as _dict_merge_" + column +
                " from " + StatisticUtils.quoting(catalogName, dbName, tblName) + " [_META_]";
        QueryStatement stmt = (QueryStatement) UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer(sql, getConnectContext());
        Assertions.assertEquals("select.insert",
                ((SelectRelation) stmt.getQueryRelation()).getRelation().getResolveTableName().toString());
    }

    @Test
    public void testTypeKeys() throws Exception {
        analyzeSuccess("select count(*) from tarray group by v4");
        analyzeSuccess("select distinct v4 from tarray");
        analyzeSuccess("select * from tarray order by v4");
        analyzeSuccess("select DENSE_RANK() OVER(partition by v3 order by v4) from tarray");
        analyzeSuccess("select * from tarray join tarray y using(v4)");
        analyzeFail("select * from tarray join tarray y using(v5)");
        analyzeFail("select avg(v4) from tarray");
        analyzeFail("select count(*) from tarray group by v5");
        analyzeFail("select distinct v5 from tarray");
        analyzeFail("select * from tarray order by v5");
        analyzeFail("select DENSE_RANK() OVER(partition by v5 order by v4) from tarray");
    }

    @Test
    public void testAnalyzePredicateColumns() {
        StatisticsMetaManager statistic = new StatisticsMetaManager();
        statistic.createStatisticsTablesForTest();
        TableKeeper keeper = PredicateColumnsStorage.createKeeper();
        keeper.run();

        AnalyzeStmt stmt = (AnalyzeStmt) analyzeSuccess("analyze table db.tbl all columns");
        Assertions.assertTrue(stmt.isAllColumns());
        stmt = (AnalyzeStmt) analyzeSuccess("analyze table db.tbl predicate columns");
        Assertions.assertTrue(stmt.isUsePredicateColumns());
    }

    @Test
    public void testAnalyzeTableWithSampleRatio() {
        analyzeSuccess("analyze sample table db.tbl properties(\"high_weight_sample_ratio\" = \"0.6\")");
        analyzeSuccess("analyze sample table db.tbl properties(\"medium_high_weight_sample_ratio\" = \"0.6\")");
        analyzeSuccess("analyze sample table db.tbl properties(\"medium_low_weight_sample_ratio\" = \"0.6\")");
        analyzeSuccess("analyze sample table db.tbl properties(\"low_weight_sample_ratio\" = \"0.6\")");
    }

    @Test
    public void testUpperColumn() {
        try {
            AnalyzeTestUtil.connectContext.getSessionVariable().setEnableAnalyzePhasePruneColumns(true);
            analyzeSuccess("select Ka1 from db.upper_tbl");
        } finally {
            AnalyzeTestUtil.connectContext.getSessionVariable().setEnableAnalyzePhasePruneColumns(false);
        }
    }

    @Test
    public void testAnalyzeMultiColumnStats() {
        analyzeFail("analyze table db.tbl multiple columns");
        analyzeFail("analyze table db.tbl multiple columns (kk1)",
                "must greater than 1 column on multi-column combined analyze statement");
        analyzeFail("analyze table db.tbl multiple columns (kk1, kk2) partition(`tbl`)",
                "not support specify partition names on multi-column analyze statement");
        analyzeFail("analyze table db.tbl multiple columns (k1, k2, k3, k4, k5, k6, k7, k8, k9, k10, k11)",
                "column size 11 exceeded max size of 10 on multi-column combined analyze statement");
        analyzeFail("analyze table hive0.tpch.customer multiple columns (C_NAME, C_PHONE)",
                "Don't support analyze multi-columns combined statistics on external table");
        analyzeFail("analyze table hive0.tpch.customer multiple columns (C_NAME, C_PHONE) with async mode",
                "not support async analyze on multi-column analyze statement");

        analyzeSuccess("analyze full table db.tbl multiple columns (kk1, kk2)");
        analyzeSuccess("analyze sample table db.tbl multiple columns (kk1, kk2)");

        AnalyzeStmt stmt = (AnalyzeStmt) analyzeSuccess("analyze table db.tbl multiple columns (kk1, kk2)");
        Assertions.assertFalse(stmt.isAsync());
        Assertions.assertTrue(stmt.isSample());
        Assertions.assertTrue(stmt.getAnalyzeTypeDesc() instanceof AnalyzeMultiColumnDesc);
        Assertions.assertTrue(stmt.getAnalyzeTypeDesc().getStatsTypes().contains(MCDISTINCT));
    }

    @Test
    public void testShowMultiColumnStatsMeta() {
        String sql = "show multiple columns stats meta";
        Database database = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("db");
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable("db", "tbl");
        ShowMultiColumnStatsMetaStmt stmt = (ShowMultiColumnStatsMetaStmt) analyzeSuccess(sql);
        List<List<String>> res = ShowExecutor.execute(stmt, getConnectContext()).getResultRows();
        Assertions.assertTrue(res.isEmpty());
        List<Integer> columnIds = table.getColumns().stream()
                .filter(x -> !x.getName().equals("kk4"))
                .map(Column::getUniqueId).toList();
        MultiColumnStatsMeta meta = new MultiColumnStatsMeta(database.getId(), table.getId(), new HashSet<>(columnIds),
                StatsConstants.AnalyzeType.FULL, List.of(MCDISTINCT), LocalDateTime.of(2020, 1, 1, 1, 1),
                Map.of(IS_MULTI_COLUMN_STATS, "true"));
        getConnectContext().getGlobalStateMgr().getAnalyzeMgr().addMultiColumnStatsMeta(meta);
        res = ShowExecutor.execute(stmt, getConnectContext()).getResultRows();
        Assertions.assertEquals(
                "[[db, tbl, [kk1, kk2, kk3], FULL, MCDISTINCT, 2020-01-01 01:01:00, {is_multi_column_stats=true}]]",
                res.toString());
    }

    @Test
    public void testKillAllPendingTasks() throws Exception {
        new MockUp<StmtExecutor>() {
            @Mock
            private void executeAnalyze(AnalyzeStmt analyzeStmt, AnalyzeStatus analyzeStatus,
                                        Database db, Table table, long warehouseId, String warehouseName,
                                        int statisticCollectParallelism) throws InterruptedException {
                Thread.sleep(100000);
            }
        };

        new MockUp<StatisticUtils>() {
            @Mock
            public static boolean isEmptyTable(Table table) {
                return false;
            }
        };

        String sql = "analyze table db.tbl with async mode";
        AnalyzeStmt stmt = (AnalyzeStmt) analyzeSuccess(sql);
        StmtExecutor.newInternalExecutor(connectContext, stmt).execute();
        StmtExecutor.newInternalExecutor(connectContext, stmt).execute();
        StmtExecutor.newInternalExecutor(connectContext, stmt).execute();
        StmtExecutor.newInternalExecutor(connectContext, stmt).execute();
        StmtExecutor.newInternalExecutor(connectContext, stmt).execute();
        StmtExecutor.newInternalExecutor(connectContext, stmt).execute();
        String killSql = "kill all pending analyze";
        KillAnalyzeStmt killStmt = (KillAnalyzeStmt) analyzeSuccess(killSql);
        StmtExecutor.newInternalExecutor(connectContext, killStmt).execute();
        var types = connectContext.getGlobalStateMgr().getAnalyzeMgr().getAnalyzeStatusMap().values().stream()
                .map(AnalyzeStatus::getStatus).toList();
        int pendingSize = types.stream().filter(x -> x == StatsConstants.ScheduleStatus.PENDING).toList().size();
        int failedSize = types.stream().filter(x -> x == StatsConstants.ScheduleStatus.FAILED).toList().size();
        Assertions.assertEquals(3, pendingSize);
        Assertions.assertEquals(3, failedSize);
    }

    @Test
    public void testStatisticSQLBuilderBatchDropSqls() {
        List<Long> tableIds = List.of(1L, 2L, 3L);
        String sampleSql = StatisticSQLBuilder.buildDropStatisticsSQL(tableIds, StatsConstants.AnalyzeType.SAMPLE);
        Assertions.assertEquals("DELETE FROM table_statistic_v1 WHERE TABLE_ID IN (1, 2, 3)", sampleSql);

        String fullSql = StatisticSQLBuilder.buildDropStatisticsSQL(tableIds, StatsConstants.AnalyzeType.FULL);
        Assertions.assertEquals("DELETE FROM column_statistics WHERE TABLE_ID IN (1, 2, 3)", fullSql);

        Assertions.assertThrows(IllegalStateException.class, () ->
                StatisticSQLBuilder.buildDropStatisticsSQL(List.of(), StatsConstants.AnalyzeType.FULL));

        String mcSql = StatisticSQLBuilder.buildDropMultipleStatisticsSQL(List.of(10L, 20L));
        Assertions.assertEquals("DELETE FROM multi_column_statistics WHERE TABLE_ID IN (10, 20)", mcSql);

        String histogramSql = StatisticSQLBuilder.buildDropHistogramSQL(List.of(100L));
        Assertions.assertEquals("delete from histogram_statistics where table_id in (100)", histogramSql);
    }

    // The rows cap limits what a histogram collection reads: the sample ratio is sized on what is left of the table
    @Test
    public void testHistogramSampleRatioWithRowsCap() {
        Table table = connectContext.getGlobalStateMgr().getMetadataMgr()
                .getTable(getConnectContext(), "hive0", "tpch", "customer");
        TableName name = new TableName("hive0", "tpch", "customer");
        Assertions.assertEquals(0.1, histogramSampleRatio(name, table, 2_000_000_000L, "10000000"), 1e-9);
        // no cap: on the whole table
        Assertions.assertEquals(0.005, histogramSampleRatio(name, table, 2_000_000_000L, "-1"), 1e-9);
        // a table smaller than the sample is read whole
        Assertions.assertEquals(1, histogramSampleRatio(name, table, 100_000L, "10000000"), 1e-9);
    }

    private static double histogramSampleRatio(TableName name, Table table, long rows, String rowsCap) {
        new MockUp<MetadataMgr>() {
            @Mock
            public Statistics getTableStatistics(OptimizerContext session, String catalogName, Table table,
                                                 Map<ColumnRefOperator, Column> columns,
                                                 List<PartitionKey> partitionKeys, ScalarOperator predicate) {
                return Statistics.builder().setOutputRowCount(rows).build();
            }
        };
        Map<String, String> properties = new HashMap<>();
        properties.put(StatsConstants.HISTOGRAM_SAMPLE_RATIO, "0.1");
        properties.put(StatsConstants.EXTERNAL_ANALYZE_SCAN_ROWS_CAP, rowsCap);
        AnalyzeStmtAnalyzer.resolveHistogramSampleRatio(getConnectContext(), name, table, properties);
        return Double.parseDouble(properties.get(StatsConstants.HISTOGRAM_SAMPLE_RATIO));
    }
}
