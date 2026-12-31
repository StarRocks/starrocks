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

package com.starrocks.planner;

import com.starrocks.catalog.LocalTablet;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Replica;
import com.starrocks.common.Config;
import com.starrocks.common.FeConstants;
import com.starrocks.qe.ConnectContext;
import com.starrocks.system.SystemInfoService;
import com.starrocks.thrift.TScanRangeLocations;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;

// A REPLICA clause together with enable_local_replica_selection.
public class LocalReplicaSelectionTest {
    private static ConnectContext ctx;
    private static Replica localReplica;
    private static Replica remoteReplica;

    @BeforeAll
    public static void setUp() throws Exception {
        FeConstants.runningUnitTest = true;
        UtFrameUtils.createMinStarRocksCluster();
        UtFrameUtils.addMockBackend(10002, "127.0.0.2", 9060);
        ctx = UtFrameUtils.createDefaultCtx();
        StarRocksAssert starRocksAssert = new StarRocksAssert(ctx);
        starRocksAssert.withDatabase("test").useDatabase("test")
                .withTable("CREATE TABLE t (k int) DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1" +
                        " PROPERTIES ('replication_num' = '2')");
        OlapTable table = (OlapTable) starRocksAssert.getTable("test", "t");
        LocalTablet tablet = (LocalTablet) table.getPartition("t").getDefaultPhysicalPartition()
                .getLatestBaseIndex().getTablets().get(0);
        localReplica = tablet.getImmutableReplicas().get(0);
        remoteReplica = tablet.getImmutableReplicas().get(1);
        new MockUp<SystemInfoService>() {
            @Mock
            public long getBackendIdByHost(String host) {
                return localReplica.getBackendId();
            }
        };
        Config.enable_local_replica_selection = true;
    }

    @AfterAll
    public static void tearDown() {
        Config.enable_local_replica_selection = false;
    }

    private static void assertScannedBackend(String clause, Replica expected) throws Exception {
        List<TScanRangeLocations> ranges = UtFrameUtils.getPlanAndFragment(ctx, "SELECT k FROM t" + clause).second
                .getScanNodes().get(0).getScanRangeLocations(0);
        Assertions.assertEquals(1, ranges.size(), clause);
        Assertions.assertEquals(List.of(expected.getBackendId()),
                ranges.get(0).getLocations().stream().map(location -> location.getBackend_id()).toList(), clause);
    }

    @Test
    public void testLocalReplicaIsPreferred() throws Exception {
        assertScannedBackend("", localReplica);
        assertScannedBackend(" REPLICA(" + localReplica.getId() + ")", localReplica);
        assertScannedBackend(" REPLICA(" + localReplica.getId() + ", " + remoteReplica.getId() + ")", localReplica);
    }

    @Test
    public void testNamedReplicaOnAnotherNodeIsRead() throws Exception {
        assertScannedBackend(" REPLICA(" + remoteReplica.getId() + ")", remoteReplica);
    }
}
