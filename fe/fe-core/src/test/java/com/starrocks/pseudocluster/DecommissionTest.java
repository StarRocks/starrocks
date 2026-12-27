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

package com.starrocks.pseudocluster;

import com.starrocks.catalog.Database;
import com.starrocks.catalog.Replica;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TabletInvertedIndex;
import com.starrocks.catalog.TabletMeta;
import com.starrocks.clone.ColocateTableBalancer;
import com.starrocks.clone.TabletScheduler;
import com.starrocks.common.Config;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LocalMetastore;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.util.Date;
import java.util.List;
import java.util.Random;

public class DecommissionTest {
    // Start dumping the scheduling state of the tablets left on the decommissioned backend after this
    // long, and repeat every DUMP_INTERVAL_MS. The pseudo FE logs to fe.log in its run dir, which is
    // deleted on shutdown, and CI keeps only the console, so a timeout is undiagnosable without this.
    private static final long DUMP_AFTER_MS = 60_000L;
    private static final long DUMP_INTERVAL_MS = 30_000L;

    @BeforeAll
    public static void setUp() throws Exception {
        Config.tablet_sched_checker_interval_seconds = 1;
        Config.tablet_sched_repair_delay_factor_second = 1;
        Config.tablet_checker_partition_batch_num = 1;
        Config.enable_new_publish_mechanism = false;
        Config.drop_backend_after_decommission = false;
        Config.sys_log_verbose_modules = new String[] {"com.starrocks.clone"};
        Config.alter_scheduler_interval_millisecond = 5000;
        Config.tablet_sched_slot_num_per_path = 32;
        Config.tablet_sched_colocate_balance_wait_system_stable_time_s = 1;
        PseudoBackend.reportIntervalMs = 1000;
        PseudoCluster.getOrCreateWithRandomPort(true, 4);
        GlobalStateMgr.getCurrentState().getTabletChecker().setInterval(500);
        ColocateTableBalancer.getInstance().setInterval(500);
        GlobalStateMgr.getCurrentState().getTabletScheduler().setInterval(500);
        PseudoCluster.getInstance().runSql(null, "create database test");
    }

    @AfterAll
    public static void tearDown() throws Exception {
        PseudoCluster.getInstance().runSql(null, "drop database test force");
        PseudoCluster.getInstance().shutdown(true);
    }

    @Test
    public void testDecommission() throws Exception {
        PseudoCluster cluster = PseudoCluster.getInstance();
        Config.statistic_collect_query_timeout = 3600;
        int numTable = 3;
        final String[] tableNames = new String[numTable];
        final String[] createTableSqls = new String[numTable];
        final String[] insertSqls = new String[numTable];
        for (int i = 0; i < numTable; i++) {
            tableNames[i] = "test_" + i;
            PseudoCluster.CreateTableSqlBuilder sqlBuilder = PseudoCluster.newCreateTableSqlBuilder().setTableName(tableNames[i])
                    .setBuckets(1);
            createTableSqls[i] = sqlBuilder.build();
            insertSqls[i] = PseudoCluster.buildInsertSql("test", tableNames[i]);
            cluster.runSqls("test", createTableSqls[i], insertSqls[i], insertSqls[i], insertSqls[i]);
        }
        cluster.runSql("test", "create database if not exists _statistics_");
        cluster.runSql("_statistics_", createTableSqls[0]);
        final PseudoBackend decommissionBE = cluster.getBackend(10001);
        int oldTabletNum = decommissionBE.getTabletManager().getNumTablet();
        cluster.runSql(null, String.format("ALTER SYSTEM DECOMMISSION BACKEND \"%s\"", decommissionBE.getHostHeartbeatPort()));
        Random rand = new Random(0);
        long decommissionStart = System.currentTimeMillis();
        long lastDump = 0;
        while (true) {
            int curTabletNum = decommissionBE.getTabletManager().getNumTablet();
            System.out.printf("%s #tablets: %d/%d: fullClone: %d wait...\n", new Date(), curTabletNum, oldTabletNum,
                    Tablet.getTotalFullClone());
            if (curTabletNum == 0) {
                break;
            }
            long now = System.currentTimeMillis();
            if (now - decommissionStart > DUMP_AFTER_MS && now - lastDump > DUMP_INTERVAL_MS) {
                dumpRemainingTablets(decommissionBE);
                lastDump = now;
            }
            cluster.runSql("test", insertSqls[rand.nextInt(numTable)]);
            Thread.sleep(3000);
        }
        System.out.println("decommission finished");

        // decommission from 3 to 2
        final PseudoBackend decommissionBE2 = cluster.getBackend(10002);
        oldTabletNum = decommissionBE2.getTabletManager().getNumTablet();
        Assertions.assertThrows(SQLException.class, () ->
                cluster.runSql(null, String.format("ALTER SYSTEM DECOMMISSION BACKEND \"%s\"",
                        decommissionBE2.getHostHeartbeatPort())));

        for (int i = 0; i < numTable; i++) {
            String tableName = tableNames[i];
            cluster.runSql("test", "drop table " + tableName);
        }
        cluster.runSql(null, String.format("ALTER SYSTEM DECOMMISSION BACKEND \"%s\"",
                decommissionBE2.getHostHeartbeatPort()));
    }

    /**
     * Prints, for every tablet still on the decommissioned backend, which table it belongs to, the
     * FE-side replica states and what the TabletScheduler is doing with it. Reads are read-only and
     * may be slightly stale, which is fine for diagnosis. Some of the calls briefly take monitors
     * (the TabletScheduler, the pseudo BE's tablet manager and tablets), so a dump may wait for them.
     */
    private static void dumpRemainingTablets(PseudoBackend be) {
        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        TabletScheduler scheduler = GlobalStateMgr.getCurrentState().getTabletScheduler();
        StringBuilder sb = new StringBuilder();
        sb.append("===== decommission diagnosis, backend ").append(be.getId()).append(" =====\n");
        try {
            for (Long tabletId : be.getTabletManager().getAllTabletInfo().keySet()) {
                Tablet beTablet = be.getTabletManager().getTablet(tabletId);
                sb.append("tablet ").append(tabletId)
                        .append(" be-version:").append(beTablet == null ? "dropped" : beTablet.versionInfo());

                TabletMeta meta = invertedIndex.getTabletMeta(tabletId);
                if (meta == null) {
                    sb.append(" fe-meta:none\n");
                    continue;
                }
                Database db = metastore.getDbIncludeRecycleBin(meta.getDbId());
                Table table = db == null ? null : metastore.getTableIncludeRecycleBin(db, meta.getTableId());
                String dbName = db == null ? String.valueOf(meta.getDbId()) : db.getFullName();
                String tableName = table == null ? String.valueOf(meta.getTableId()) : table.getName();
                sb.append(" table:").append(dbName).append('.').append(tableName).append('\n');

                for (Replica r : invertedIndex.getReplicasByTabletId(tabletId)) {
                    sb.append("  replica be:").append(r.getBackendId())
                            .append(" state:").append(r.getState())
                            .append(" version:").append(r.getVersion())
                            .append(" lastFailedVersion:").append(r.getLastFailedVersion())
                            .append(" watermarkTxn:").append(r.getWatermarkTxnId())
                            .append(" bad:").append(r.isBad()).append('\n');
                }

                sb.append("  in-scheduler:").append(scheduler.containsTablet(tabletId)).append('\n');
                appendSchedInfo(sb, "pending", scheduler.getPendingTabletsInfo(1000), tabletId);
                appendSchedInfo(sb, "running", scheduler.getRunningTabletsInfo(1000), tabletId);
                appendSchedInfo(sb, "history", scheduler.getHistoryTabletsInfo(1000), tabletId);
            }
        } catch (Exception e) {
            // diagnosis must never fail the test by itself
            sb.append("dump failed: ").append(e).append('\n');
        }
        System.out.print(sb);
    }

    // Each row is TabletSchedCtx#getBrief(): tablet id first, error message last.
    private static void appendSchedInfo(StringBuilder sb, String queue, List<List<String>> rows, long tabletId) {
        String id = String.valueOf(tabletId);
        for (List<String> row : rows) {
            if (!row.isEmpty() && row.get(0).equals(id)) {
                sb.append("  ").append(queue).append(": ").append(row).append('\n');
            }
        }
    }
}
