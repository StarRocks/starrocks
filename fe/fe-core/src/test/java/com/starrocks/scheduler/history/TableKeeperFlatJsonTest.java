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

package com.starrocks.scheduler.history;

import com.starrocks.catalog.FlatJsonConfig;
import com.starrocks.catalog.OlapTable;
import com.starrocks.load.loadv2.LoadsHistorySyncer;
import com.starrocks.load.rejected.RejectedRecordsTable;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SimpleExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

public class TableKeeperFlatJsonTest {
    private static final String DB = "table_keeper_flat_json";
    private static final String ALTER_PREFIX = "ALTER TABLE " + DB + ".";

    private static StarRocksAssert starRocksAssert;

    @BeforeAll
    public static void beforeAll() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        starRocksAssert = new StarRocksAssert(ctx);
        starRocksAssert.withDatabase(DB).useDatabase(DB);
    }

    private static OlapTable table(String name) {
        return (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(DB, name);
    }

    // The DDL statements the keepers issue from here on.
    private static List<String> captureDdl() {
        List<String> ddl = new ArrayList<>();
        new MockUp<SimpleExecutor>() {
            @Mock
            public void executeDDL(String sql) {
                ddl.add(sql);
            }
        };
        return ddl;
    }

    private static List<String> flatJsonDdl(List<String> ddl) {
        return ddl.stream().filter(sql -> sql.contains("flat_json")).collect(Collectors.toList());
    }

    private static void createJsonTable(String name) throws Exception {
        starRocksAssert.withTable("CREATE TABLE " + DB + "." + name + " (k bigint, j json) " +
                "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num' = '1')");
        Assertions.assertFalse(table(name).containsFlatJsonConfig());
    }

    @Test
    public void testLoadsHistoryIsCreatedWithFlatJsonDisabled() throws Exception {
        TableKeeper keeper = LoadsHistorySyncer.createKeeper();
        Assertions.assertTrue(keeper.keepsFlatJsonOff());
        // Its CREATE TABLE has no database: run it in the test database instead of _statistics_.
        starRocksAssert.withTable(keeper.getCreateTableSql());
        OlapTable loadsHistory = table(keeper.getTableName());
        Assertions.assertNotNull(loadsHistory);
        Assertions.assertTrue(loadsHistory.containsFlatJsonConfig());
        Assertions.assertFalse(loadsHistory.getFlatJsonConfig().getFlatJsonEnable());

        // A table created this way needs no correction.
        List<String> ddl = captureDdl();
        new TableKeeper(DB, keeper.getTableName(), keeper.getCreateTableSql(), null, true).disableFlatJson();
        Assertions.assertEquals(List.of(), ddl);

        // The other history tables, which are read by path, keep following be.conf.
        Assertions.assertFalse(TaskRunHistoryTable.createKeeper().keepsFlatJsonOff());
        Assertions.assertFalse(RejectedRecordsTable.createKeeper().keepsFlatJsonOff());
    }

    @Test
    public void testTheKeeperDisablesFlatJsonOfATableThatFollowsTheBeConfig() throws Exception {
        createJsonTable("created_before");
        OlapTable table = table("created_before");

        TableKeeper keeper = new TableKeeper(DB, "created_before", "", null, true);
        List<String> ddl = captureDdl();
        keeper.run();
        Assertions.assertEquals(List.of(ALTER_PREFIX + "created_before SET ('flat_json.enable' = 'false')"),
                flatJsonDdl(ddl));

        // While the ALTER is running the table is not NORMAL: the next round does not issue another.
        ddl.clear();
        table.setState(OlapTable.OlapTableState.SCHEMA_CHANGE);
        try {
            keeper.run();
        } finally {
            table.setState(OlapTable.OlapTableState.NORMAL);
        }
        Assertions.assertEquals(List.of(), flatJsonDdl(ddl));

        // Once the ALTER is done the table has the property, and the keeper leaves it alone.
        table.setFlatJsonConfig(new FlatJsonConfig(false, 0.3, 0.3, 100));
        keeper.run();
        Assertions.assertEquals(List.of(), flatJsonDdl(ddl));
    }

    @Test
    public void testOnlyAKeeperThatKeepsFlatJsonOffTouchesIt() throws Exception {
        // e.g. the audit table an extension keeps, which a user can point at a table of their own
        createJsonTable("other_keeper");
        List<String> ddl = captureDdl();
        new TableKeeper(DB, "other_keeper", "", null).run();
        Assertions.assertEquals(List.of(), flatJsonDdl(ddl));
    }

    @Test
    public void testTheKeeperLeavesAFlatJsonPropertyOfTheTableAlone() throws Exception {
        // e.g. a user turned flat JSON on with ALTER TABLE
        starRocksAssert.withTable("CREATE TABLE " + DB + ".flat_on (k bigint, j json) " +
                "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 " +
                "PROPERTIES('replication_num' = '1', 'flat_json.enable' = 'true')");
        Assertions.assertTrue(table("flat_on").getFlatJsonConfig().getFlatJsonEnable());

        List<String> ddl = captureDdl();
        new TableKeeper(DB, "flat_on", "", null, true).run();
        Assertions.assertEquals(List.of(), flatJsonDdl(ddl));
    }

    @Test
    public void testAFailingReplicaCorrectionDoesNotKeepFlatJsonOn() throws Exception {
        createJsonTable("replicas_fail");
        new MockUp<TableKeeper>() {
            @Mock
            public void correctTable() {
                throw new RuntimeException("injected replica correction failure");
            }
        };
        List<String> ddl = captureDdl();
        new TableKeeper(DB, "replicas_fail", "", null, true).run();
        Assertions.assertEquals(List.of(ALTER_PREFIX + "replicas_fail SET ('flat_json.enable' = 'false')"),
                flatJsonDdl(ddl));
    }

    @Test
    public void testAFailedAlterOnlyLogs() throws Exception {
        createJsonTable("alter_fails");
        List<String> attempts = new ArrayList<>();
        new MockUp<SimpleExecutor>() {
            @Mock
            public void executeDDL(String sql) {
                attempts.add(sql);
                throw new RuntimeException("injected ALTER failure");
            }
        };
        TableKeeper keeper = new TableKeeper(DB, "alter_fails", "", null, true);
        keeper.disableFlatJson();
        // the next round tries again
        keeper.disableFlatJson();
        Assertions.assertEquals(2, flatJsonDdl(attempts).size());
        Assertions.assertFalse(table("alter_fails").containsFlatJsonConfig());
    }
}
