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

package com.starrocks.clone;

import com.starrocks.common.Config;
import com.starrocks.pseudocluster.PseudoBackend;
import com.starrocks.pseudocluster.PseudoCluster;
import com.starrocks.pseudocluster.PseudoClusterUtils;
import com.starrocks.pseudocluster.Tablet;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.system.Backend;
import com.starrocks.system.SystemInfoService;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer.MethodName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;

import java.sql.SQLException;
import java.util.concurrent.TimeUnit;

@TestMethodOrder(MethodName.class)
public class DiskUsageSimTest {
    private final long bytesOneGB = (1L << 30);
    @BeforeAll
    public static void setUp() throws Exception {
        // set some parameters to speedup test
        Config.tablet_sched_checker_interval_seconds = 1;
        Config.tablet_sched_repair_delay_factor_second = 1;
        Config.enable_new_publish_mechanism = true;
        PseudoBackend.reportIntervalMs = 2000;
        PseudoCluster.getOrCreateWithRandomPort(true, 3);
        GlobalStateMgr.getCurrentState().getTabletChecker().setInterval(1000);
        PseudoCluster cluster = PseudoCluster.getInstance();
        cluster.runSql(null, "create database test");
        cluster.runSql("test",
                "create table test ( pk bigint NOT NULL, v0 string not null, v1 int not null )" +
                        " primary KEY (pk) DISTRIBUTED BY HASH(pk) BUCKETS 1 " +
                        "PROPERTIES(\"replication_num\" = \"3\", \"storage_medium\" = \"SSD\");");
    }

    @AfterAll
    public static void tearDown() throws Exception {
        PseudoCluster.getInstance().shutdown(true);
    }

    private void waitForDiskUsage(SystemInfoService systemInfoService, int rowsets) throws InterruptedException {
        long delta = rowsets * PseudoBackend.DEFAULT_SIZE_ON_DISK_PER_ROWSET_B;
        long expectedUsed = 2 * bytesOneGB + delta;
        long expectedAvailable = 8 * bytesOneGB - delta + 1;
        long timeoutMs = PseudoBackend.reportIntervalMs + 1000;
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (true) {
            if (Thread.interrupted()) {
                throw new InterruptedException("Interrupted waiting for disk usage of backend 10001");
            }
            // Backend.updateDisks writes these fields separately. Neither value alone is sufficient.
            Backend backend = systemInfoService.getBackend(10001);
            long used = backend.getDataUsedCapacityB();
            long available = backend.getAvailableCapacityB();
            if (used == expectedUsed && available == expectedAvailable) {
                return;
            }
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                Assertions.fail("Timed out after " + timeoutMs + " ms waiting for backend 10001 (" + rowsets +
                        " rowsets): expected used/available " + expectedUsed + "/" + expectedAvailable +
                        " bytes, observed " + used + "/" + available);
            }
            TimeUnit.NANOSECONDS.sleep(Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(50)));
        }
    }

    @Test
    public void test1SetInitialDiskCapacity() throws InterruptedException {
        PseudoCluster cluster = PseudoCluster.getInstance();
        SystemInfoService systemInfoService = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
        // test default value
        Assertions.assertEquals(PseudoBackend.DEFAULT_TOTA_CAP_B,
                systemInfoService.getBackend(10001).getTotalCapacityB());
        PseudoBackend backend1 = cluster.getBackend(10001);
        backend1.setInitialCapacity(10 * bytesOneGB, 8 * bytesOneGB, 2 * bytesOneGB);
        PseudoBackend backend2 = cluster.getBackend(10002);
        backend2.setInitialCapacity(20 * bytesOneGB, 8 * bytesOneGB, 6 * bytesOneGB);
        // setInitialCapacity calls Backend.setDisks directly. Matching values alone cannot prove a report
        // has arrived if the FE shares that Backend, so keep the initial reporting window.
        Thread.sleep(PseudoBackend.reportIntervalMs + 1000);
        Assertions.assertEquals(10 * bytesOneGB,
                systemInfoService.getBackend(10001).getTotalCapacityB());
        Assertions.assertEquals(20 * bytesOneGB,
                systemInfoService.getBackend(10002).getTotalCapacityB());
        Assertions.assertEquals(8 * bytesOneGB + 1,
                systemInfoService.getBackend(10001).getAvailableCapacityB());
        Assertions.assertEquals(2 * bytesOneGB,
                systemInfoService.getBackend(10001).getDataUsedCapacityB());
    }

    @Test
    public void test2DiskUsageAfterWrite() throws SQLException, InterruptedException {
        PseudoCluster cluster = PseudoCluster.getInstance();
        PseudoBackend be = cluster.getBackend(10001);
        be.setInitialCapacity(10 * bytesOneGB, 8 * bytesOneGB, 2 * bytesOneGB);
        cluster.runSql("test", "insert into test values (1,\"1\", 1), (2,\"2\",2), (3,\"3\",3);");
        SystemInfoService systemInfoService = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
        waitForDiskUsage(systemInfoService, 1);
        Assertions.assertEquals(2 * bytesOneGB + PseudoBackend.DEFAULT_SIZE_ON_DISK_PER_ROWSET_B,
                systemInfoService.getBackend(10001).getDataUsedCapacityB());
        Assertions.assertEquals(8 * bytesOneGB - PseudoBackend.DEFAULT_SIZE_ON_DISK_PER_ROWSET_B + 1,
                systemInfoService.getBackend(10001).getAvailableCapacityB());
    }

    @Test
    public void test3DiskUsageAfterIncrementalClone() throws SQLException, InterruptedException {
        PseudoCluster cluster = PseudoCluster.getInstance();
        // this will commit 2 transactions
        PseudoClusterUtils.triggerIncrementalCloneOnce(cluster, 10001);
        SystemInfoService systemInfoService = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
        waitForDiskUsage(systemInfoService, 3);
        System.out.println(systemInfoService.getBackend(10001).getDataUsedCapacityB());
        Assertions.assertEquals(2 * bytesOneGB + PseudoBackend.DEFAULT_SIZE_ON_DISK_PER_ROWSET_B * 3,
                systemInfoService.getBackend(10001).getDataUsedCapacityB());
        Assertions.assertEquals(8 * bytesOneGB - PseudoBackend.DEFAULT_SIZE_ON_DISK_PER_ROWSET_B * 3 + 1,
                systemInfoService.getBackend(10001).getAvailableCapacityB());
    }

    @Test
    public void test4DiskUsageAfterFullClone() throws SQLException, InterruptedException {
        PseudoCluster cluster = PseudoCluster.getInstance();
        PseudoBackend be = cluster.getBackend(10001);
        Config.tablet_sched_repair_delay_factor_second = 100;
        Config.tablet_sched_checker_interval_seconds = 100;
        be.setWriteFailureRate(1.0f);
        try {
            cluster.runSql("test", "insert into test values (1111,\"1\", 1), (2,\"2\",2), (3,\"3\",3);");
            cluster.runSql("test", "insert into test values (1222,\"1\", 1), (2,\"2\",2), (3,\"3\",3);");
            cluster.runSql("test", "insert into test values (1333,\"1\", 1), (2,\"2\",2), (3,\"3\",3);");
        } finally {
            be.setWriteFailureRate(0.0f);
        }

        // old versions of other replicas will be GCed, backend 10001 will have to full clone from other be
        long oldVersionExpireSec = Tablet.versionExpireSec;
        PseudoBackend.tabletCheckIntervalMs = 1000;
        Tablet.versionExpireSec = 1;
        try {
            Thread.sleep(Tablet.versionExpireSec * 1000 + PseudoBackend.tabletCheckIntervalMs + 2000);
        } finally {
            Tablet.versionExpireSec = oldVersionExpireSec;
        }

        Config.tablet_sched_repair_delay_factor_second = 1;
        Config.tablet_sched_checker_interval_seconds = 1;
        // wait for full clone finished
        long tabletId = cluster.listTablets("test", "test").get(0);
        Tablet tablet = be.getTablet(tabletId);
        while (true) {
            if (tablet.getCloneExecuted() >= 2) {
                break;
            }
            System.out.printf("wait tablet %d to finish full clone, current clone executed: %d\n",
                    tabletId, tablet.getCloneExecuted());
            Thread.sleep(1000);
        }
        // check disk usage after clone
        SystemInfoService systemInfoService = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
        waitForDiskUsage(systemInfoService, 6);
        Assertions.assertEquals(2 * bytesOneGB + PseudoBackend.DEFAULT_SIZE_ON_DISK_PER_ROWSET_B * 6,
                systemInfoService.getBackend(10001).getDataUsedCapacityB());
        Assertions.assertEquals(8 * bytesOneGB - PseudoBackend.DEFAULT_SIZE_ON_DISK_PER_ROWSET_B * 6 + 1,
                systemInfoService.getBackend(10001).getAvailableCapacityB());
    }

    @Test
    public void test5DiskUsageAfterTabletDropped() throws SQLException, InterruptedException {
        PseudoCluster cluster = PseudoCluster.getInstance();
        SystemInfoService systemInfoService = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
        // Zero rowsets also matches the initial state. Only shorten the wait for a known 6 -> 0 transition.
        Backend backend = systemInfoService.getBackend(10001);
        long sixRowsets = 6 * PseudoBackend.DEFAULT_SIZE_ON_DISK_PER_ROWSET_B;
        boolean sawFullCloneUsage = backend.getDataUsedCapacityB() == 2 * bytesOneGB + sixRowsets &&
                backend.getAvailableCapacityB() == 8 * bytesOneGB - sixRowsets + 1;
        cluster.runSql("test", "drop table test force");
        if (sawFullCloneUsage) {
            waitForDiskUsage(systemInfoService, 0);
        } else {
            Thread.sleep(PseudoBackend.reportIntervalMs + 1000);
        }
        // The disk usage should return to initial state after the only table dropped.
        Assertions.assertEquals(2 * bytesOneGB, systemInfoService.getBackend(10001).getDataUsedCapacityB());
        Assertions.assertEquals(8 * bytesOneGB + 1, systemInfoService.getBackend(10001).getAvailableCapacityB());
    }
}
