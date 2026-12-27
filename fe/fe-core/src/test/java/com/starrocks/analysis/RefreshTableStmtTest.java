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


package com.starrocks.analysis;

import com.starrocks.catalog.Database;
import com.starrocks.catalog.Table;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.MetadataMgr;
import com.starrocks.sql.analyzer.AnalyzeTestUtil;
import com.starrocks.sql.ast.RefreshTableStmt;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Expectations;
import mockit.Injectable;
import mockit.Mocked;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

public class RefreshTableStmtTest {
    private static StarRocksAssert starRocksAssert;
    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        AnalyzeTestUtil.init();
        String createTbl = "create table db1.tbl1(k1 varchar(32), catalog varchar(32), external varchar(32), k4 int) "
                + "distributed by hash(k1) buckets 3 properties('replication_num' = '1')";
        starRocksAssert = new StarRocksAssert();
        starRocksAssert.withDatabase("db1").useDatabase("db1");
        starRocksAssert.withTable(createTbl);
        String sql_1 = "CREATE EXTERNAL CATALOG catalog1 PROPERTIES(\"type\"=\"hive\", \"hive.metastore.uris\"=\"thrift://127.0.0.1:9083\")";
        starRocksAssert.withCatalog(sql_1);
    }

    @Test
    // MetadataMgr stays @Mocked: the analyzer reads its own instance out of
    // GlobalStateMgr.getCurrentState().getMetadataMgr(), not the one injected here, so the
    // expectations recorded below only reach it because @Mocked covers every instance.
    //
    // Table and Database are only here to be non-null return values, and @Mocked covers every
    // instance of them too -- including the ones the TabletChecker daemon walks while this test
    // records. A call it makes then lands in this Expectations block as if the test had made it,
    // and the next `result =` binds to that instead, which fails as a type mismatch far from its
    // cause. @Injectable keeps the mock to the instance this test was handed.
    public void testRefreshTableParserAndAnalyzer(@Mocked MetadataMgr metadataMgr,
                                                  @Injectable Table table,
                                                  @Injectable Database database) {
        new Expectations() {
            {
                GlobalStateMgr.getCurrentState().getMetadataMgr();
                result = metadataMgr;

                metadataMgr.getTable((ConnectContext) any, anyString, anyString, anyString);
                result = table;

                metadataMgr.getDb((ConnectContext) any, anyString, anyString);
                result = database;
            }
        };
        String sql_1 = "REFRESH EXTERNAL TABLE db1.table1";
        StatementBase stmt = AnalyzeTestUtil.analyzeSuccess(sql_1);
        Assertions.assertTrue(stmt instanceof RefreshTableStmt);
        sql_1 = "REFRESH EXTERNAL TABLE catalog1.db1.table1";
        stmt = AnalyzeTestUtil.analyzeSuccess(sql_1);
        Assertions.assertTrue(stmt instanceof RefreshTableStmt);
        sql_1 = "REFRESH EXTERNAL TABLE catalog1.db1.table1.test";
        AnalyzeTestUtil.analyzeFail(sql_1, "Invalid table name format 'catalog1.db1.table1.test'");
        sql_1 = "REFRESH EXTERNAL TABLE catalog1.db1.table1 PARTITION(\"p1\", \"p2\")";
        stmt = AnalyzeTestUtil.analyzeSuccess(sql_1);
        Assertions.assertTrue(stmt instanceof RefreshTableStmt);
        Assertions.assertEquals(((RefreshTableStmt) stmt).getPartitions().size(), 2);
        Assertions.assertEquals("table1", ((RefreshTableStmt) stmt).getTableName());
        sql_1 = "REFRESH EXTERNAL TABLE catalog1.db1.table1 PARTITION(\"k1=0\\/k2=1\", \"k1=1\\/k2=2\")";
        stmt = AnalyzeTestUtil.analyzeSuccess(sql_1);
        Assertions.assertEquals(((RefreshTableStmt) stmt).getPartitions().size(), 2);
    }

    @Test
    public void testRefreshTableUnknownDbOrTable(@Mocked MetadataMgr metadataMgr,
                                                 @Injectable Database database) {
        new Expectations() {
            {
                GlobalStateMgr.getCurrentState().getMetadataMgr();
                result = metadataMgr;

                metadataMgr.getDb((ConnectContext) any, anyString, "not_exist_db");
                result = null;

                metadataMgr.getDb((ConnectContext) any, anyString, "db1");
                result = database;

                metadataMgr.getTable((ConnectContext) any, anyString, "db1", "not_exist_tbl");
                result = null;
            }
        };
        AnalyzeTestUtil.analyzeFail("REFRESH EXTERNAL TABLE catalog1.not_exist_db.table1",
                "Unknown database 'not_exist_db'");
        AnalyzeTestUtil.analyzeFail("REFRESH EXTERNAL TABLE catalog1.db1.not_exist_tbl",
                "Unknown table 'not_exist_tbl'");
    }

    @Test
    public void testRefreshTableDeletedFromDataSource(@Mocked MetadataMgr metadataMgr) throws Exception {
        new Expectations() {
            {
                GlobalStateMgr.getCurrentState().getMetadataMgr();
                result = metadataMgr;
                minTimes = 0;

                metadataMgr.supportsRefreshTableByName("catalog1");
                result = true;

                metadataMgr.refreshTableByName("catalog1", "db1", "deleted_tbl");
                result = true;
                times = 1;

                // The deleted table is neither resolved when analyzed nor when refreshed.
                metadataMgr.getDb((ConnectContext) any, anyString, anyString);
                times = 0;
                metadataMgr.getTable((ConnectContext) any, anyString, anyString, anyString);
                times = 0;
            }
        };
        RefreshTableStmt stmt = (RefreshTableStmt) AnalyzeTestUtil.analyzeSuccess(
                "REFRESH EXTERNAL TABLE catalog1.db1.deleted_tbl");
        GlobalStateMgr.getCurrentState().refreshExternalTable(AnalyzeTestUtil.getConnectContext(), stmt);
    }
}
