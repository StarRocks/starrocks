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


package com.starrocks.external.starrocks;

import com.starrocks.catalog.ExternalOlapTable;
import com.starrocks.catalog.Table;
import com.starrocks.common.util.PropertyAnalyzer;
import com.starrocks.leader.LeaderImpl;
import com.starrocks.qe.DDLStmtExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.AnalyzeTestUtil;
import com.starrocks.thrift.TGetTableMetaRequest;
import com.starrocks.thrift.TGetTableMetaResponse;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeSuccess;

public class TableMetaSyncerTest {
    private static StarRocksAssert starRocksAssert;

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        AnalyzeTestUtil.init();
        starRocksAssert = new StarRocksAssert(AnalyzeTestUtil.getConnectContext());
        starRocksAssert.withDatabase("test_db").useDatabase("test_db");
    }

    @Test
    public void syncTableMeta() throws Exception {
        DDLStmtExecutor.execute(analyzeSuccess(
                "CREATE TABLE test_table" +
                "(" +
                    "event_time DATETIME," +
                    "channel VARCHAR(32) DEFAULT ''," +
                    "user VARCHAR(128) DEFAULT ''," +
                    "is_anonymous TINYINT DEFAULT '0'," +
                    "is_minor TINYINT DEFAULT '0'," +
                    "is_new TINYINT DEFAULT '0'," +
                    "is_robot TINYINT DEFAULT '0'," +
                    "is_unpatrolled TINYINT DEFAULT '0'," +
                    "delta INT DEFAULT '0'," +
                    "added INT DEFAULT '0'," +
                    "deleted INT DEFAULT '0'" +
                ")" +
                "DUPLICATE KEY" +
                "(" +
                    "event_time," +
                    "channel," +
                    "user," +
                    "is_anonymous," +
                    "is_minor," +
                    "is_new," +
                    "is_robot," +
                    "is_unpatrolled" +
                ")" +
                "PARTITION BY RANGE(event_time)" +
                "(" +
                    "PARTITION p06 VALUES LESS THAN ('2015-09-12 06:00:00')," +
                    "PARTITION p12 VALUES LESS THAN ('2015-09-12 12:00:00')," +
                    "PARTITION p18 VALUES LESS THAN ('2015-09-12 18:00:00')," +
                    "PARTITION p24 VALUES LESS THAN ('2015-09-13 00:00:00')" +
                ")" +
                "DISTRIBUTED BY HASH(user)" +
                "properties (" +
                    "\"replication_num\" = \"1\"" +
                ")"), starRocksAssert.getCtx());


        DDLStmtExecutor.execute(analyzeSuccess(
                "CREATE EXTERNAL TABLE test_ext_table" +
                "(" +
                    "event_time DATETIME," +
                    "channel VARCHAR(32) DEFAULT ''," +
                    "user VARCHAR(128) DEFAULT ''," +
                    "is_anonymous TINYINT DEFAULT '0'," +
                    "is_minor TINYINT DEFAULT '0'," +
                    "is_new TINYINT DEFAULT '0'," +
                    "is_robot TINYINT DEFAULT '0'," +
                    "is_unpatrolled TINYINT DEFAULT '0'," +
                    "delta INT DEFAULT '0'," +
                    "added INT DEFAULT '0'," +
                    "deleted INT DEFAULT '0'" +
                ")" +
                "DUPLICATE KEY" +
                "(" +
                    "event_time," +
                    "channel," +
                    "user," +
                    "is_anonymous," +
                    "is_minor," +
                    "is_new," +
                    "is_robot," +
                    "is_unpatrolled" +
                ")" +
                "DISTRIBUTED BY HASH(user)" +
                "properties (" +
                    "\"host\" = \"127.0.0.2\"," +
                    "\"port\" = \"9020\"," +
                    "\"user\" = \"root\"," +
                    "\"password\" = \"\"," +
                    "\"database\" = \"test_db\"," +
                    "\"table\" = \"test_ext_table\"" +
                ")"), starRocksAssert.getCtx());

        TGetTableMetaRequest request = new TGetTableMetaRequest();
        request.setDb_name("test_db");
        request.setTable_name("test_table");

        LeaderImpl leader = new LeaderImpl();
        TGetTableMetaResponse response = leader.getTableMeta(request);

        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test_db").getTable("test_ext_table");
        ExternalOlapTable extTable = (ExternalOlapTable) table;
        extTable.updateMeta(request.getDb_name(), response.getTable_meta(), response.getBackends());
        Assertions.assertEquals(4, extTable.getPartitions().size());
    }

    // A sink into an external table forwards the remote table's flat_json.* settings to the writing CNs
    // (OlapTableSink), so the metadata sync must build the flat JSON config from the synced properties.
    @Test
    public void syncTableMetaBuildsFlatJsonConfig() throws Exception {
        DDLStmtExecutor.execute(analyzeSuccess(
                "CREATE TABLE test_flat_json_table (k1 INT, j1 JSON) " +
                "DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1 " +
                "properties (\"replication_num\" = \"1\", \"flat_json.enable\" = \"false\")"),
                starRocksAssert.getCtx());
        DDLStmtExecutor.execute(analyzeSuccess(
                "CREATE EXTERNAL TABLE test_flat_json_ext_table (k1 INT, j1 JSON) " +
                "DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) " +
                "properties (" +
                    "\"host\" = \"127.0.0.2\"," +
                    "\"port\" = \"9020\"," +
                    "\"user\" = \"root\"," +
                    "\"password\" = \"\"," +
                    "\"database\" = \"test_db\"," +
                    "\"table\" = \"test_flat_json_table\"" +
                ")"), starRocksAssert.getCtx());

        TGetTableMetaRequest request = new TGetTableMetaRequest();
        request.setDb_name("test_db");
        request.setTable_name("test_flat_json_table");
        TGetTableMetaResponse response = new LeaderImpl().getTableMeta(request);

        ExternalOlapTable extTable = (ExternalOlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getDb("test_db").getTable("test_flat_json_ext_table");
        extTable.updateMeta(request.getDb_name(), response.getTable_meta(), response.getBackends());
        Assertions.assertNotNull(extTable.getFlatJsonConfig());
        Assertions.assertFalse(extTable.getFlatJsonConfig().getFlatJsonEnable());
    }

    // A sink into an external table whose source table is cloud-native sends enable_tablet_write_log to the writing
    // CNs (OlapTableSink), so every metadata sync must rebuild it from the synced properties: on, off and unset.
    @Test
    public void syncTableMetaBuildsEnableTabletWriteLog() throws Exception {
        DDLStmtExecutor.execute(analyzeSuccess(
                "CREATE TABLE test_tablet_write_log_table (k1 INT, v1 INT) " +
                "DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1 " +
                "properties (\"replication_num\" = \"1\")"),
                starRocksAssert.getCtx());
        DDLStmtExecutor.execute(analyzeSuccess(
                "CREATE EXTERNAL TABLE test_tablet_write_log_ext_table (k1 INT, v1 INT) " +
                "DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) " +
                "properties (" +
                    "\"host\" = \"127.0.0.2\"," +
                    "\"port\" = \"9020\"," +
                    "\"user\" = \"root\"," +
                    "\"password\" = \"\"," +
                    "\"database\" = \"test_db\"," +
                    "\"table\" = \"test_tablet_write_log_table\"" +
                ")"), starRocksAssert.getCtx());
        ExternalOlapTable extTable = (ExternalOlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getDb("test_db").getTable("test_tablet_write_log_ext_table");
        Assertions.assertFalse(extTable.enableTabletWriteLog());

        syncEnableTabletWriteLog(extTable, "true");
        Assertions.assertTrue(extTable.enableTabletWriteLog());
        syncEnableTabletWriteLog(extTable, "false");
        Assertions.assertFalse(extTable.enableTabletWriteLog());
        syncEnableTabletWriteLog(extTable, "true");
        Assertions.assertTrue(extTable.enableTabletWriteLog());
        syncEnableTabletWriteLog(extTable, null);
        Assertions.assertFalse(extTable.enableTabletWriteLog());
    }

    // Syncs test_tablet_write_log_table into |extTable| with enable_tablet_write_log set to |value|, or unset when it
    // is null. Only a cloud-native table takes the property, and this cluster cannot create one, so the property goes
    // into the metadata the source FE returns, which carries every table property (LeaderImpl.getTableMeta).
    private static void syncEnableTabletWriteLog(ExternalOlapTable extTable, String value) throws Exception {
        TGetTableMetaRequest request = new TGetTableMetaRequest();
        request.setDb_name("test_db");
        request.setTable_name("test_tablet_write_log_table");
        TGetTableMetaResponse response = new LeaderImpl().getTableMeta(request);
        if (value != null) {
            response.getTable_meta().putToProperties(PropertyAnalyzer.PROPERTIES_ENABLE_TABLET_WRITE_LOG, value);
        }
        extTable.updateMeta(request.getDb_name(), response.getTable_meta(), response.getBackends());
    }
}
