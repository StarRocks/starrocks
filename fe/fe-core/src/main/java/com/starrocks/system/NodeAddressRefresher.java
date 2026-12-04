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

import com.google.common.annotations.VisibleForTesting;
import com.starrocks.common.Config;
import com.starrocks.common.util.DnsCache;
import com.starrocks.common.util.FrontendDaemon;
import com.starrocks.server.GlobalStateMgr;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.TimeUnit;

// Keeps the DnsCache entry of every alive node resolved, so that request paths, some of which hold a table
// lock, find an IP that is already stored. Each cycle only starts lookups in the background and never waits
// on DNS. It resolves the nodes of an FE that just started or of a node that was just added (once its first
// heartbeat succeeds), re-resolves nodes that no request has looked up for a while, and keeps their hostnames
// from expiring in DnsCache.
//
// BEs and CNs that are not alive are skipped, so a node that stays down, e.g. one that was never dropped
// after its host was removed, is not resolved again and again. A request that still uses such a node looks it
// up on its own, and the node is resolved again in the first cycle after it comes back.
//
// Runs on every FE, since loads and queries are planned on followers and observers too. Followers and
// observers learn whether a node is alive from the heartbeat results that the leader logs.
public class NodeAddressRefresher extends FrontendDaemon {

    public NodeAddressRefresher() {
        super("node-address-refresher", intervalMs());
    }

    // DnsCache drops a hostname that is not looked up for this long, together with its last resolved IP. Looking
    // up every alive node at least four times within that window keeps its hostname even when a cycle runs late.
    @VisibleForTesting
    static final long MAX_INTERVAL_SECONDS = DnsCache.EXPIRE_AFTER_ACCESS_SECONDS / 4;

    // DnsCache re-resolves a hostname when it is looked up more than dns_cache_ttl_seconds after its last
    // resolution, so looking it up twice per TTL re-resolves it within one and a half TTLs. A TTL of two hours
    // or more would space the cycles past the time after which DnsCache drops the hostname, so the interval is
    // capped at MAX_INTERVAL_SECONDS.
    @VisibleForTesting
    static long intervalMs() {
        int ttl = Config.dns_cache_ttl_seconds;
        long seconds = ttl > 0 ? Math.max(1, ttl / 2) : 60;
        return TimeUnit.SECONDS.toMillis(Math.min(seconds, MAX_INTERVAL_SECONDS));
    }

    @Override
    protected void runAfterCatalogReady() {
        // A zero TTL bypasses DnsCache, so there is nothing to keep resolved.
        if (Config.dns_cache_ttl_seconds == 0) {
            return;
        }
        for (String host : hostsToRefresh()) {
            DnsCache.tryLookup(host);
        }
    }

    @VisibleForTesting
    static Set<String> hostsToRefresh() {
        SystemInfoService clusterInfo = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
        Set<String> hosts = new HashSet<>();
        clusterInfo.getBackends().stream().filter(ComputeNode::isAlive).forEach(node -> hosts.add(node.getHost()));
        clusterInfo.getComputeNodes().stream().filter(ComputeNode::isAlive)
                .forEach(node -> hosts.add(node.getHost()));
        // FEs are not looked up: FE addresses are only compared to identify an FE, which resolves them directly
        // instead of using an address kept after DNS failed.
        return hosts;
    }
}
