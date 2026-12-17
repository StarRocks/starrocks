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

package com.starrocks.qe.scheduler.slot;

import com.starrocks.qe.GlobalVariable;
import com.starrocks.server.RunMode;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.SystemInfoService;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

public class ResourceUsageMonitorTest {
    private int prevCpuUsedPermilleLimit;

    @BeforeEach
    public void before() {
        prevCpuUsedPermilleLimit = GlobalVariable.getQueryQueueCpuUsedPermilleLimit();
    }

    @AfterEach
    public void after() {
        GlobalVariable.setQueryQueueCpuUsedPermilleLimit(prevCpuUsedPermilleLimit);
    }

    private static ComputeNode reportedNode(long id, int cpuUsedPermille) {
        ComputeNode node = new ComputeNode(id, "127.0.0.1", 9050 + (int) id);
        node.setAlive(true);
        node.updateResourceUsage(0, 0, cpuUsedPermille);
        return node;
    }

    // The queue of new queries does not wait for a decommissioning node, which gets none of them.
    @Test
    public void testDecommissionedNodeDoesNotOverloadTheCluster() {
        new MockUp<RunMode>() {
            @Mock
            public RunMode getCurrentRunMode() {
                return RunMode.SHARED_DATA;
            }
        };
        ComputeNode cool = reportedNode(1, 100);
        ComputeNode hot = reportedNode(2, 900);
        new MockUp<SystemInfoService>() {
            @Mock
            public Stream<ComputeNode> backendAndComputeNodeStream() {
                return List.of(cool, hot).stream();
            }
        };
        GlobalVariable.setQueryQueueCpuUsedPermilleLimit(800);

        ResourceUsageMonitor monitor = new ResourceUsageMonitor();
        AtomicInteger numAvailableNotifications = new AtomicInteger();
        monitor.registerResourceAvailableListener(numAvailableNotifications::incrementAndGet);

        monitor.notifyResourceUsageUpdate();
        assertThat(monitor.isGlobalResourceOverloaded()).isTrue();

        // the hot node is decommissioned: the cluster is available again, and the pending queries are woken up
        hot.setDecommissioned(true);
        assertThat(hot.isExcludedFromNewWork()).isTrue();
        monitor.notifyResourceUsageUpdate();
        assertThat(monitor.isGlobalResourceOverloaded()).isFalse();
        assertThat(numAvailableNotifications.get()).isEqualTo(1);

        // a report of the decommissioning node changes nothing
        hot.updateResourceUsage(10, 0, 1000);
        monitor.notifyResourceUsageUpdate();
        assertThat(monitor.isGlobalResourceOverloaded()).isFalse();

        // cancel: the node counts again
        hot.setDecommissioned(false);
        monitor.notifyResourceUsageUpdate();
        assertThat(monitor.isGlobalResourceOverloaded()).isTrue();
    }
}
