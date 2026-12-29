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

import com.google.common.collect.Sets;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Replica;
import com.starrocks.catalog.TabletInvertedIndex;
import com.starrocks.clone.TabletScheduler;
import com.starrocks.clone.TabletSchedulerStat;
import com.starrocks.common.Config;
import com.starrocks.common.FeConstants;
import com.starrocks.common.Pair;
import com.starrocks.common.util.PropertyAnalyzer;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.AlterSystemStmtAnalyzer;
import com.starrocks.system.Backend;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;

public class LocationMismatchRepairTest {
    @BeforeAll
    public static void setUp() throws Exception {
        FeConstants.runningUnitTest = true;
        Config.tablet_sched_checker_interval_seconds = 1;
        Config.tablet_sched_repair_delay_factor_second = 1;
        Config.tablet_checker_partition_batch_num = 1;
        Config.drop_backend_after_decommission = false;
        Config.sys_log_verbose_modules = new String[] {"com.starrocks.clone"};
        Config.tablet_sched_slot_num_per_path = 32;
        Config.tablet_sched_consecutive_full_clone_delay_sec = 1;
        // Disable balance
        Config.tablet_sched_disable_balance = true;
        TabletScheduler.stateUpdateIntervalMs = 1000;
        PseudoBackend.reportIntervalMs = 1000;
        PseudoCluster.getOrCreateWithRandomPort(true, 10);
    }

    @AfterAll
    public static void tearDown() throws Exception {
        PseudoCluster.getInstance().shutdown(true);
    }

    @BeforeEach
    public void before() throws SQLException {
        PseudoCluster cluster = PseudoCluster.getInstance();
        cluster.runSql(null, "create database test");
    }

    @AfterEach
    public void after() throws SQLException {
        PseudoCluster cluster = PseudoCluster.getInstance();
        cluster.runSql(null, "drop database test FORCE");
    }

    private void setBackendLocationProp() throws SQLException {
        PseudoCluster cluster = PseudoCluster.getInstance();
        int i = 0;
        int j = 0;
        for (PseudoBackend backend : cluster.getBackends()) {
            String stmtStr = "alter system modify backend '" + backend.getHostHeartbeatPort() + "' set ('" +
                        AlterSystemStmtAnalyzer.PROP_KEY_LOCATION + "' = 'rack:r" + i + "')";
            if (j % 2 == 1) {
                i++;
            }
            j++;
            System.out.println(stmtStr);
            cluster.runSql(null, stmtStr);
        }
    }

    private Set<Long> getBackendIdsWithLocProp(String locationKey, String locationVal) {
        PseudoCluster cluster = PseudoCluster.getInstance();
        Set<Long> backendIds = Sets.newHashSet();
        for (PseudoBackend pseudoBackend : cluster.getBackends()) {
            Backend backend = GlobalStateMgr.getCurrentState().getNodeMgr()
                        .getClusterInfo().getBackend(pseudoBackend.getId());
            if (backend.getLocation().containsKey(locationKey) &&
                        Objects.equals(backend.getLocation().get(locationKey), locationVal)) {
                backendIds.add(backend.getId());
            }
        }
        return backendIds;
    }

    private void printTabletReplicaInfo(OlapTable table) {
        table.getPartitions().forEach(partition -> {
            partition.getDefaultPhysicalPartition().getLatestBaseIndex().getTablets().forEach(tablet -> {
                StringBuffer stringBuffer = new StringBuffer();
                stringBuffer.append("tablet ").append(tablet.getId()).append(": ");
                for (Replica replica : tablet.getAllReplicas()) {
                    stringBuffer.append(replica.getBackendId()).append(" ")
                                .append(GlobalStateMgr.getCurrentState().getNodeMgr()
                                            .getClusterInfo().getBackend(
                                                        replica.getBackendId()).getLocation()).append(", ");
                }
                System.out.println(stringBuffer);
            });
        });
    }

    private List<Long> listTablets(String tableName) {
        List<Long> tabletIds = PseudoCluster.getInstance().listTablets("test", tableName);
        Assertions.assertNotNull(tabletIds, tableName);
        Assertions.assertFalse(tabletIds.isEmpty(), "No tablets for " + tableName);
        for (Long tabletId : tabletIds) {
            Assertions.assertTrue(tabletId != null && tabletId > 0, "Invalid tablet ID for " + tableName + ": " + tabletId);
        }
        return tabletIds;
    }

    private List<Long> getTabletReplicasBackendIds(long tabletId) {
        TabletInvertedIndex tabletInvertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        List<Replica> replicas = tabletInvertedIndex.getReplicasByTabletId(tabletId);
        // Keep duplicates so a fourth replica cannot be hidden by a set of backend IDs.
        List<Long> replicaBackendIds = new ArrayList<>(replicas.size());
        replicas.forEach(replica -> replicaBackendIds.add(replica.getBackendId()));
        return replicaBackendIds;
    }

    private Map<Long, Pair<String, String>> getReplicaLocations(List<Long> backendIds) {
        Map<Long, Pair<String, String>> locations = new HashMap<>();
        for (long backendId : backendIds) {
            Backend backend = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackend(backendId);
            Pair<String, String> location = backend == null ? null : backend.getSingleLevelLocationKV();
            locations.put(backendId, location == null ? null : new Pair<>(location.first, location.second));
        }
        return locations;
    }

    private void waitForReplicaCleanup(List<Long> tabletIds, Set<String> expectedRacks) throws InterruptedException {
        long start = System.nanoTime();
        long timeout = TimeUnit.SECONDS.toNanos(180);
        long window = TimeUnit.MILLISECONDS.toNanos(PseudoBackend.reportIntervalMs);
        Assertions.assertTrue(window > 0 && window < timeout, "Invalid backend report interval");
        Assertions.assertEquals(3, expectedRacks.size());
        Set<Long> stayedBackendIds = new HashSet<>();
        Set<Pair<String, String>> expectedLocations = new HashSet<>();
        for (String rack : expectedRacks) {
            Set<Long> backendIds = getBackendIdsWithLocProp("rack", rack);
            Assertions.assertFalse(backendIds.isEmpty(), "No backends on target rack " + rack);
            stayedBackendIds.addAll(backendIds);
            expectedLocations.add(new Pair<>("rack", rack));
        }

        // The index snapshots one tablet at a time. Sample the entire layout over one configured
        // report interval rather than relying on two back-to-back reads of a transient layout.
        Map<Long, Map<Long, Pair<String, String>>> previous = null;
        long stableSince = start;
        String lastChange = "none";
        while (true) {
            Map<Long, Map<Long, Pair<String, String>>> layout = new HashMap<>();
            List<String> pending = new ArrayList<>();
            for (long tabletId : tabletIds) {
                List<Long> backendIds = getTabletReplicasBackendIds(tabletId);
                Map<Long, Pair<String, String>> locations = getReplicaLocations(backendIds);
                layout.put(tabletId, locations);
                if (backendIds.size() != 3 || locations.size() != 3 || !stayedBackendIds.containsAll(locations.keySet())
                        || !locations.values().containsAll(expectedLocations)) {
                    pending.add("tablet " + tabletId + ": backends=" + backendIds + ", locations=" + locations);
                }
            }

            long now = System.nanoTime();
            if (!pending.isEmpty() || !layout.equals(previous)) {
                if (previous != null) {
                    lastChange = TimeUnit.NANOSECONDS.toMillis(now - start) + " ms: " + previous + " -> " + layout;
                }
                stableSince = now;
            }
            previous = pending.isEmpty() ? layout : null;
            long remaining = timeout - (now - start);
            if (remaining <= 0) {
                Assertions.fail("Timed out waiting for 3 replicas per tablet on racks " + expectedRacks
                        + ", target backends=" + stayedBackendIds + ", layout=" + layout + ", pending=" + pending
                        + ", stable ms=" + TimeUnit.NANOSECONDS.toMillis(now - stableSince)
                        + ", required ms=" + TimeUnit.NANOSECONDS.toMillis(window) + ", last change=" + lastChange);
            }
            if (pending.isEmpty() && now - stableSince >= window) {
                // Check the original rack intersection on the passing snapshot, without racing another index read.
                layout.forEach((tabletId, locations) -> {
                    Set<Long> intersection = Sets.intersection(stayedBackendIds, locations.keySet());
                    Set<Pair<String, String>> racks = new HashSet<>();
                    for (long backendId : intersection) {
                        racks.add(locations.get(backendId));
                    }
                    Assertions.assertEquals(3, racks.size(), "tablet " + tabletId + ": " + locations);
                });
                System.out.println("Replica cleanup wait (ms): " + TimeUnit.NANOSECONDS.toMillis(now - start));
                return;
            }
            TimeUnit.NANOSECONDS.sleep(Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(100)));
        }
    }

    @Test
    public void testRepairAfterChangeTableLocation() throws Exception {
        setBackendLocationProp();

        PseudoCluster cluster = PseudoCluster.getInstance();
        String sql = "CREATE TABLE test.`test_table_backend_no_loc` (\n" +
                    "    k1 int,\n" +
                    "    k2 VARCHAR NOT NULL\n" +
                    ") ENGINE=OLAP\n" +
                    "DUPLICATE KEY(`k1`)\n" +
                    "COMMENT \"OLAP\"\n" +
                    "DISTRIBUTED BY HASH(`k1`) BUCKETS 5\n" +
                    "PROPERTIES (\n" +
                    "    \"replication_num\" = \"3\",\n" +
                    "    \"in_memory\" = \"false\"\n" +
                    ");";
        cluster.runSql("test", sql);

        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable(db.getFullName(), "test_table_backend_no_loc");
        Assertions.assertNotNull(table.getLocation());
        Assertions.assertTrue(table.getLocation().keySet().contains("*"));

        printTabletReplicaInfo(table);

        // check: replica of table `test_table_backend_no_loc` will move tablet to rack r1, r2 and r3
        Set<Long> backendIds = getBackendIdsWithLocProp("rack", "r0");
        backendIds.addAll(getBackendIdsWithLocProp("rack", "r4"));
        System.out.println("move from backends: " + backendIds);
        List<Long> tabletIds = listTablets("test_table_backend_no_loc");
        int locationMismatchFullCloneNeeded = 0;
        for (long tabletId : tabletIds) {
            Set<Long> replicaBackendIds = new HashSet<>(getTabletReplicasBackendIds(tabletId));
            Set<Long> intersection = Sets.intersection(backendIds, replicaBackendIds);
            if (!intersection.isEmpty()) {
                locationMismatchFullCloneNeeded += intersection.size();
            }
        }

        TabletSchedulerStat stat = GlobalStateMgr.getCurrentState().getTabletScheduler().getStat();
        long oldCloneFinishedCnt = stat.counterCloneTaskSucceeded.get();
        long oldLocationMismatchErr = stat.counterReplicaLocMismatchErr.get();
        System.out.println("old clone finished: " + oldCloneFinishedCnt + ", old location mismatch: " +
                    oldLocationMismatchErr);
        sql = "ALTER TABLE test.`test_table_backend_no_loc` SET ('" +
                    PropertyAnalyzer.PROPERTIES_LABELS_LOCATION + "' = 'rack:r1,rack:r2,rack:r3');";
        cluster.runSql("test", sql);
        System.out.println("=========================");
        long start = System.currentTimeMillis();
        while (true) {
            if (stat.counterCloneTaskSucceeded.get() - oldCloneFinishedCnt >= locationMismatchFullCloneNeeded
                        && stat.counterReplicaLocMismatchErr.get() - oldLocationMismatchErr >=
                        locationMismatchFullCloneNeeded) {
                break;
            }
            System.out.println("wait for enough clone tasks for LOCATION_MISMATCH finished, " +
                        "current clone finished: " + stat.counterCloneTaskSucceeded.get() +
                        ", current location mismatch: " + stat.counterReplicaLocMismatchErr.get() +
                        ", expected clone finished: " + locationMismatchFullCloneNeeded);
            Thread.sleep(1000);
            if (System.currentTimeMillis() - start > 180000) {
                Assertions.fail("wait for enough clone tasks for LOCATION_MISMATCH finished timeout");
            }
        }

        System.out.println("Table repair counter wait (ms): " + (System.currentTimeMillis() - start));
        waitForReplicaCleanup(tabletIds, Set.of("r1", "r2", "r3"));
        printTabletReplicaInfo(table);
    }

    @Test
    public void testRepairLocationAfterDecommissionBackend() throws Exception {
        setBackendLocationProp();

        PseudoCluster cluster = PseudoCluster.getInstance();
        String sql = "CREATE TABLE test.`test_table_backend_no_loc` (\n" +
                    "    k1 int,\n" +
                    "    k2 VARCHAR NOT NULL\n" +
                    ") ENGINE=OLAP\n" +
                    "DUPLICATE KEY(`k1`)\n" +
                    "COMMENT \"OLAP\"\n" +
                    "DISTRIBUTED BY HASH(`k1`) BUCKETS 5\n" +
                    "PROPERTIES (\n" +
                    "    \"replication_num\" = \"3\",\n" +
                    "    \"" + PropertyAnalyzer.PROPERTIES_LABELS_LOCATION + "\" = \"rack:r0,rack:r1,rack:r2,rack:r4\",\n" +
                    "    \"in_memory\" = \"false\"\n" +
                    ");";
        cluster.runSql("test", sql);

        // decommission backends with 'rack:r4' location
        Set<Long> backendIds = getBackendIdsWithLocProp("rack", "r4");
        Assertions.assertFalse(backendIds.isEmpty(), "No backends to decommission on rack r4");
        List<Pair<PseudoBackend, Integer>> decommissionedBackends = new ArrayList<>();
        for (Long backendId : backendIds) {
            final PseudoBackend decommissionBE = cluster.getBackend(backendId);
            int oldTabletNum = decommissionBE.getTabletManager().getNumTablet();
            decommissionedBackends.add(new Pair<>(decommissionBE, oldTabletNum));
            sql = "ALTER SYSTEM DECOMMISSION BACKEND '" + decommissionBE.getHostHeartbeatPort() + "';";
            cluster.runSql(null, sql);
        }

        // wait for decommission finished
        long start = System.nanoTime();
        for (Pair<PseudoBackend, Integer> pair : decommissionedBackends) {
            PseudoBackend decommissionBE = pair.first;
            while (true) {
                int curTabletNum = decommissionBE.getTabletManager().getNumTablet();
                System.out.printf("#tablets: %d/%d: fullClone: %d wait...\n", curTabletNum, pair.second,
                            Tablet.getTotalFullClone());
                if (curTabletNum == 0) {
                    break;
                }
                Thread.sleep(1000);
            }
        }

        System.out.println("Decommission drain wait (ms): " + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
        List<Long> tabletIds = listTablets("test_table_backend_no_loc");
        waitForReplicaCleanup(tabletIds, Set.of("r0", "r1", "r2"));
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable(db.getFullName(), "test_table_backend_no_loc");
        printTabletReplicaInfo(table);
    }

    @Test
    public void testMVRepairAfterChangeTableLocation() throws Exception {
        setBackendLocationProp();

        PseudoCluster cluster = PseudoCluster.getInstance();
        // create base table
        String sql = "CREATE TABLE test.`test_base_table` (\n" +
                    "    k1 int,\n" +
                    "    k2 VARCHAR NOT NULL\n" +
                    ") ENGINE=OLAP\n" +
                    "DUPLICATE KEY(`k1`)\n" +
                    "COMMENT \"OLAP\"\n" +
                    "DISTRIBUTED BY HASH(`k1`) BUCKETS 5\n" +
                    "PROPERTIES (\n" +
                    "    \"replication_num\" = \"3\",\n" +
                    "    \"" + PropertyAnalyzer.PROPERTIES_LABELS_LOCATION + "\" = \"rack:*\",\n" +
                    "    \"in_memory\" = \"false\"\n" +
                    ");";
        cluster.runSql("test", sql);

        // create mv
        sql = "CREATE MATERIALIZED VIEW test_mv01\n" +
                    "DISTRIBUTED BY HASH(`k1`)\n" +
                    "buckets 5\n" +
                    "REFRESH MANUAL\n" +
                    "properties(\n" +
                    "    \"replication_num\" = \"3\"" +
                    ")\n" +
                    "AS SELECT test_base_table.k1 FROM test_base_table;";
        cluster.runSql("test", sql);

        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        OlapTable table =
                    (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "test_mv01");
        Assertions.assertNotNull(table.getLocation());
        Assertions.assertTrue(table.getLocation().keySet().contains("*"));

        printTabletReplicaInfo(table);

        // check: replica of table `test_mv01` will move tablet to rack r1, r2 and r3
        Set<Long> backendIds = getBackendIdsWithLocProp("rack", "r0");
        backendIds.addAll(getBackendIdsWithLocProp("rack", "r4"));
        System.out.println("move from backends: " + backendIds);
        List<Long> tabletIds = listTablets("test_mv01");
        int locationMismatchFullCloneNeeded = 0;
        for (long tabletId : tabletIds) {
            Set<Long> replicaBackendIds = new HashSet<>(getTabletReplicasBackendIds(tabletId));
            Set<Long> intersection = Sets.intersection(backendIds, replicaBackendIds);
            if (!intersection.isEmpty()) {
                locationMismatchFullCloneNeeded += intersection.size();
            }
        }

        TabletSchedulerStat stat = GlobalStateMgr.getCurrentState().getTabletScheduler().getStat();
        long oldCloneFinishedCnt = stat.counterCloneTaskSucceeded.get();
        long oldLocationMismatchErr = stat.counterReplicaLocMismatchErr.get();
        System.out.println("old clone finished: " + oldCloneFinishedCnt + ", old location mismatch: " +
                    oldLocationMismatchErr);
        sql = "ALTER MATERIALIZED VIEW test.`test_mv01` SET ('" +
                    PropertyAnalyzer.PROPERTIES_LABELS_LOCATION + "' = 'rack:r1,rack:r2,rack:r3');";
        cluster.runSql("test", sql);
        System.out.println("=========================");
        long start = System.currentTimeMillis();
        long totalTimes = 180;
        long times = 0;
        while (true) {
            if (stat.counterCloneTaskSucceeded.get() - oldCloneFinishedCnt >= locationMismatchFullCloneNeeded
                        && stat.counterReplicaLocMismatchErr.get() - oldLocationMismatchErr >=
                        locationMismatchFullCloneNeeded) {
                break;
            }
            times++;
            System.out.println("wait for enough clone tasks for LOCATION_MISMATCH finished, " +
                        "current clone finished: " + stat.counterCloneTaskSucceeded.get() +
                        ", current location mismatch: " + stat.counterReplicaLocMismatchErr.get() +
                        ", expected clone finished: " + locationMismatchFullCloneNeeded);
            Thread.sleep(1000);
            if (System.currentTimeMillis() - start > 180000 && times > totalTimes) {
                Assertions.fail("wait for enough clone tasks for LOCATION_MISMATCH finished timeout");
            }
        }

        System.out.println("MV repair counter wait (ms): " + (System.currentTimeMillis() - start));
        waitForReplicaCleanup(tabletIds, Set.of("r1", "r2", "r3"));
        printTabletReplicaInfo(table);
    }
}
