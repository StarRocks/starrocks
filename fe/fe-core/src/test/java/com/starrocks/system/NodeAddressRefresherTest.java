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

package com.starrocks.system;

import com.starrocks.common.Config;
import com.starrocks.common.util.DnsCache;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.NodeMgr;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Set;

public class NodeAddressRefresherTest {
    private int savedTtl;

    @BeforeEach
    public void setUp() {
        savedTtl = Config.dns_cache_ttl_seconds;
    }

    @AfterEach
    public void tearDown() {
        Config.dns_cache_ttl_seconds = savedTtl;
    }

    @Test
    public void testIntervalFollowsDnsCacheTtl() {
        Config.dns_cache_ttl_seconds = 60;
        Assertions.assertEquals(30_000L, NodeAddressRefresher.intervalMs());
        Config.dns_cache_ttl_seconds = 1;
        Assertions.assertEquals(1_000L, NodeAddressRefresher.intervalMs());
        Config.dns_cache_ttl_seconds = -1;
        Assertions.assertEquals(60_000L, NodeAddressRefresher.intervalMs());
    }

    // With a large TTL, the hostname of an alive node must still be looked up often enough not to expire from
    // DnsCache, or it would lose its last resolved IP.
    @Test
    public void testIntervalStaysWithinDnsCacheExpiry() {
        Assertions.assertEquals(900L, NodeAddressRefresher.MAX_INTERVAL_SECONDS);
        Config.dns_cache_ttl_seconds = 1700;
        Assertions.assertEquals(850_000L, NodeAddressRefresher.intervalMs());
        Config.dns_cache_ttl_seconds = 7200;
        Assertions.assertEquals(900_000L, NodeAddressRefresher.intervalMs());
        Config.dns_cache_ttl_seconds = Integer.MAX_VALUE;
        Assertions.assertEquals(900_000L, NodeAddressRefresher.intervalMs());
        Assertions.assertTrue(NodeAddressRefresher.intervalMs() * 4 <= DnsCache.EXPIRE_AFTER_ACCESS_SECONDS * 1000);
    }

    private static <T extends ComputeNode> T alive(T node) {
        node.setAlive(true);
        return node;
    }

    @Test
    public void testLooksUpAliveNodes() {
        SystemInfoService clusterInfo = new SystemInfoService();
        clusterInfo.addBackend(alive(new Backend(1, "be-0.starrocks.svc", 9050)));
        clusterInfo.addComputeNode(alive(new ComputeNode(2, "cn-0.starrocks.svc", 9050)));
        // a node on the same host as another is looked up once
        clusterInfo.addComputeNode(alive(new ComputeNode(3, "be-0.starrocks.svc", 9051)));
        // nodes that are down, e.g. ones never dropped after their hosts were removed, are not looked up
        Backend deadBackend = new Backend(4, "be-1.starrocks.svc", 9050);
        clusterInfo.addBackend(deadBackend);
        ComputeNode deadComputeNode = new ComputeNode(5, "cn-1.starrocks.svc", 9050);
        clusterInfo.addComputeNode(deadComputeNode);
        NodeMgr nodeMgr = Mockito.mock(NodeMgr.class);
        Mockito.when(nodeMgr.getClusterInfo()).thenReturn(clusterInfo);
        GlobalStateMgr globalStateMgr = Mockito.mock(GlobalStateMgr.class);
        Mockito.when(globalStateMgr.getNodeMgr()).thenReturn(nodeMgr);

        try (MockedStatic<GlobalStateMgr> mockedGlobalStateMgr = Mockito.mockStatic(GlobalStateMgr.class);
                MockedStatic<DnsCache> mockedDnsCache = Mockito.mockStatic(DnsCache.class)) {
            mockedGlobalStateMgr.when(GlobalStateMgr::getCurrentState).thenReturn(globalStateMgr);
            Assertions.assertEquals(Set.of("be-0.starrocks.svc", "cn-0.starrocks.svc"),
                    NodeAddressRefresher.hostsToRefresh());

            Config.dns_cache_ttl_seconds = 60;
            new NodeAddressRefresher().runAfterCatalogReady();
            mockedDnsCache.verify(() -> DnsCache.tryLookup("be-0.starrocks.svc"));
            mockedDnsCache.verify(() -> DnsCache.tryLookup("cn-0.starrocks.svc"));
            mockedDnsCache.verifyNoMoreInteractions();

            // a node that comes back is looked up again in the next cycle
            deadBackend.setAlive(true);
            deadComputeNode.setAlive(true);
            new NodeAddressRefresher().runAfterCatalogReady();
            mockedDnsCache.verify(() -> DnsCache.tryLookup("be-0.starrocks.svc"), Mockito.times(2));
            mockedDnsCache.verify(() -> DnsCache.tryLookup("cn-0.starrocks.svc"), Mockito.times(2));
            mockedDnsCache.verify(() -> DnsCache.tryLookup("be-1.starrocks.svc"));
            mockedDnsCache.verify(() -> DnsCache.tryLookup("cn-1.starrocks.svc"));
            mockedDnsCache.verifyNoMoreInteractions();

            // a zero TTL bypasses DnsCache, so there is nothing to keep resolved
            Config.dns_cache_ttl_seconds = 0;
            new NodeAddressRefresher().runAfterCatalogReady();
            mockedDnsCache.verifyNoMoreInteractions();
        }
    }
}
