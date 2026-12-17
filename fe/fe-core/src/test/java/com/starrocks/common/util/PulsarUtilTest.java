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

package com.starrocks.common.util;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.starrocks.common.LoadException;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.load.routineload.PulsarRoutineLoadJob;
import com.starrocks.proto.PPulsarMetaProxyResult;
import com.starrocks.proto.PPulsarProxyRequest;
import com.starrocks.proto.PPulsarProxyResult;
import com.starrocks.proto.StatusPB;
import com.starrocks.rpc.BackendServiceClient;
import com.starrocks.rpc.RpcException;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.SystemInfoService;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.utframe.MockedWarehouseManager;
import com.starrocks.utframe.UtFrameUtils;
import com.starrocks.warehouse.cngroup.ComputeResource;
import mockit.Delegate;
import mockit.Expectations;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;

public class PulsarUtilTest {
    @Mocked
    private SystemInfoService systemInfoService;
    @Mocked
    GlobalStateMgr globalStateMgr;
    @Mocked
    SystemInfoService service;
    @Mocked
    BackendServiceClient client;

    @BeforeEach
    public void before() throws StarRocksException {
        new MockUp<RunMode>() {
            @Mock
            public RunMode getCurrentRunMode() {
                return RunMode.SHARED_DATA;
            }
        };

        new Expectations() {
            {
                BackendServiceClient.getInstance();
                minTimes = 0;
                result = client;
            }
        };
        UtFrameUtils.mockInitWarehouseEnv();
    }

    @Test
    public void testNoAliveComputeNode() throws StarRocksException {
        new MockUp<MockedWarehouseManager>() {
            @Mock
            public List<Long> getAllComputeNodeIds(ComputeResource computeResource) {
                return Lists.newArrayList();
            }
        };
        PulsarRoutineLoadJob job = new PulsarRoutineLoadJob(1L, "routine_load", 1L, 1L,
                "http://pulsar-service", "topic1", "sub1");
        Deencapsulation.setField(job, "convertedCustomProperties", ImmutableMap.of("key1", "value1"));
        LoadException e = Assertions.assertThrows(LoadException.class, () -> job.getAllPulsarPartitions());
        Assertions.assertTrue(e.getMessage().contains("No alive backends or computeNodes"));
    }

    @Test
    public void testWithAliveComputeNode() throws StarRocksException, RpcException {
        new MockUp<MockedWarehouseManager>() {
            @Mock
            public List<Long> getAllComputeNodeIds(ComputeResource computeResource) {
                return Lists.newArrayList(1L);
            }
        };

        StatusPB status = new com.starrocks.proto.StatusPB();
        status.setStatusCode(0);
        PPulsarProxyResult proxyResult = new PPulsarProxyResult();
        proxyResult.setStatus(status);
        PPulsarMetaProxyResult pulsarMetaResult = new PPulsarMetaProxyResult();
        List<String> partitions = Lists.newArrayList("partition1", "partition2");
        pulsarMetaResult.setPartitions(partitions);
        proxyResult.setPulsarMetaResult(pulsarMetaResult);
        ComputeNode node = new ComputeNode(1L, "127.0.0.1", 9050);
        node.setBrpcPort(8060);
        node.setAlive(true);
        new Expectations() {
            {
                service.getBackendOrComputeNode(1L);
                minTimes = 0;
                result = node;
                client.getPulsarInfo((TNetworkAddress) any, (PPulsarProxyRequest) any);
                result = CompletableFuture.completedFuture(proxyResult);
            }
        };
        PulsarRoutineLoadJob job = new PulsarRoutineLoadJob(1L, "routine_load", 1L, 1L,
                "http://pulsar-service", "topic1", "sub1");
        Deencapsulation.setField(job, "convertedCustomProperties", ImmutableMap.of("key1", "value1"));

        List<String> result = job.getAllPulsarPartitions();
        Assertions.assertEquals(partitions, result);
    }

    // A decommissioning node is alive, but is not picked to answer a new request about a Pulsar topic.
    @Test
    public void testDecommissionedNodeIsNotPicked() throws StarRocksException, RpcException {
        new MockUp<MockedWarehouseManager>() {
            @Mock
            public List<Long> getAllComputeNodeIds(ComputeResource computeResource) {
                return Lists.newArrayList(1L, 2L, 3L, 4L);
            }
        };

        ComputeNode decommissioned = new ComputeNode(1L, "127.0.0.1", 9050);
        decommissioned.setBrpcPort(8060);
        decommissioned.setAlive(true);
        decommissioned.setDecommissioned(true);

        ComputeNode normal = new ComputeNode(2L, "127.0.0.2", 9050);
        normal.setBrpcPort(8060);
        normal.setAlive(true);

        ComputeNode dead = new ComputeNode(3L, "127.0.0.3", 9050);
        dead.setBrpcPort(8060);
        dead.setAlive(false);

        StatusPB status = new StatusPB();
        status.setStatusCode(0);
        PPulsarProxyResult proxyResult = new PPulsarProxyResult();
        proxyResult.setStatus(status);
        PPulsarMetaProxyResult pulsarMetaResult = new PPulsarMetaProxyResult();
        List<String> partitions = Lists.newArrayList("partition1");
        pulsarMetaResult.setPartitions(partitions);
        proxyResult.setPulsarMetaResult(pulsarMetaResult);

        List<String> hosts = new ArrayList<>();
        new Expectations() {
            {
                service.getBackendOrComputeNode(1L);
                minTimes = 0;
                result = decommissioned;
                service.getBackendOrComputeNode(2L);
                minTimes = 0;
                result = normal;
                service.getBackendOrComputeNode(3L);
                minTimes = 0;
                result = dead;
                // the node 4 is not known any more
                service.getBackendOrComputeNode(4L);
                minTimes = 0;
                result = null;
                client.getPulsarInfo((TNetworkAddress) any, (PPulsarProxyRequest) any);
                minTimes = 0;
                result = new Delegate<Future<PPulsarProxyResult>>() {
                    Future<PPulsarProxyResult> getPulsarInfo(TNetworkAddress address, PPulsarProxyRequest request) {
                        hosts.add(address.getHostname());
                        return CompletableFuture.completedFuture(proxyResult);
                    }
                };
            }
        };

        PulsarRoutineLoadJob job = new PulsarRoutineLoadJob(1L, "routine_load", 1L, 1L,
                "http://pulsar-service", "topic1", "sub1");
        Deencapsulation.setField(job, "convertedCustomProperties", ImmutableMap.of("key1", "value1"));
        for (int i = 0; i < 20; i++) {
            Assertions.assertEquals(partitions, job.getAllPulsarPartitions());
        }
        Assertions.assertEquals(20, hosts.size());
        Assertions.assertTrue(hosts.stream().allMatch("127.0.0.2"::equals), hosts.toString());

        // every alive node is being decommissioned
        normal.setDecommissioned(true);
        LoadException e = Assertions.assertThrows(LoadException.class, () -> job.getAllPulsarPartitions());
        Assertions.assertTrue(e.getMessage().contains("No alive backends or computeNodes"), e.getMessage());
    }
}
