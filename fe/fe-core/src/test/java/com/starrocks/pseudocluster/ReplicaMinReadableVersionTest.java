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

import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Replica;
import com.starrocks.clone.TabletScheduler;
import com.starrocks.common.Config;
import com.starrocks.server.GlobalStateMgr;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

public class ReplicaMinReadableVersionTest {
    private static final long REPAIR_TIMEOUT_SECONDS = 120;
    private static final long POLL_INTERVAL_NANOS = TimeUnit.MILLISECONDS.toNanos(100);

    private static Long originalStateUpdateIntervalMs;
    private static PseudoCluster cluster;
    static String tableName = "test";

    @BeforeAll
    public static void setUp() throws Exception {
        Config.tablet_sched_checker_interval_seconds = 2;
        Config.tablet_sched_repair_delay_factor_second = 2;
        Config.alter_scheduler_interval_millisecond = 5000;
        originalStateUpdateIntervalMs = TabletScheduler.stateUpdateIntervalMs;
        try {
            // The FE starts before the BEs register, so its first load snapshot may miss the clone destination.
            TabletScheduler.stateUpdateIntervalMs = 1000;
            cluster = PseudoCluster.getOrCreateWithRandomPort(true, 3);
            cluster.runSql(null, "create database test");
            String createTable = PseudoCluster.newCreateTableSqlBuilder().setTableName(tableName)
                    .setBuckets(1).setReplication(3).build();
            cluster.runSql("test", createTable);
        } catch (Exception | Error setupFailure) {
            try {
                tearDown();
            } catch (RuntimeException | Error cleanupFailure) {
                setupFailure.addSuppressed(cleanupFailure);
            }
            throw setupFailure;
        }
    }

    @AfterAll
    public static void tearDown() {
        try {
            if (cluster != null) {
                cluster.shutdown(true);
            }
        } finally {
            cluster = null;
            if (originalStateUpdateIntervalMs != null) {
                TabletScheduler.stateUpdateIntervalMs = originalStateUpdateIntervalMs;
                originalStateUpdateIntervalMs = null;
            }
        }
    }

    @Test
    public void testReplicaMinReadableVersionReported() throws Exception {
        OlapTable olapTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test").getTable(tableName);
        long tableId = olapTable.getId();
        PseudoBackend be = cluster.getBackend(10001);
        Tablet tablet = be.getTabletsByTable(tableId).get(0);
        String insert = PseudoCluster.buildInsertSql("test", tableName);
        for (int i = 0; i < 10; i++) {
            cluster.runSql(null, insert, true);
        }
        Assertions.assertEquals(11, tablet.maxContinuousVersion());
        // remove a replica, then wait it to be cloned again, the cloned replica will only have version 11,
        // so it's minReadableVersion should change to 11
        cluster.runSql(null, "ADMIN SET REPLICA STATUS PROPERTIES(\"tablet_id\" = \"" + tablet.id +
                "\", \"backend_id\" = \"10001\", \"status\" = \"bad\");", true);
        waitForMinReadableVersion(tablet.id, 10001, 11);
    }

    private static void waitForMinReadableVersion(long tabletId, long backendId, long expectedVersion)
            throws InterruptedException {
        long timeoutNanos = TimeUnit.SECONDS.toNanos(REPAIR_TIMEOUT_SECONDS);
        long startNanos = System.nanoTime();
        Long lastMinReadableVersion = null;
        while (System.nanoTime() - startNanos < timeoutNanos) {
            if (Thread.interrupted()) {
                throw new InterruptedException("Interrupted waiting for replica repair");
            }
            // Cloning can replace the replica, so look it up again on every poll.
            Replica replica = GlobalStateMgr.getCurrentState().getTabletInvertedIndex().getReplica(tabletId, backendId);
            lastMinReadableVersion = replica == null ? null : replica.getMinReadableVersion();
            long remainingNanos = timeoutNanos - (System.nanoTime() - startNanos);
            if (remainingNanos <= 0) {
                break;
            }
            if (lastMinReadableVersion != null && lastMinReadableVersion == expectedVersion) {
                return;
            }
            TimeUnit.NANOSECONDS.sleep(Math.min(POLL_INTERVAL_NANOS, remainingNanos));
        }
        Assertions.fail("Timed out after " + REPAIR_TIMEOUT_SECONDS + "s waiting for tablet " + tabletId +
                " on BE " + backendId + " to report minReadableVersion=" + expectedVersion + "; last state: " +
                (lastMinReadableVersion == null ? "replica missing" : "minReadableVersion=" + lastMinReadableVersion));
    }
}
