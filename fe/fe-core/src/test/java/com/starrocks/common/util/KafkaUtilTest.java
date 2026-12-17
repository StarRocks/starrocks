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
import com.starrocks.common.Config;
import com.starrocks.common.LoadException;
import com.starrocks.common.StarRocksException;
import com.starrocks.proto.PKafkaCommitOffsetProxyRequest;
import com.starrocks.proto.PKafkaMetaProxyResult;
import com.starrocks.proto.PKafkaOffsetBatchProxyResult;
import com.starrocks.proto.PKafkaOffsetProxyResult;
import com.starrocks.proto.PProxyRequest;
import com.starrocks.proto.PProxyResult;
import com.starrocks.proto.StatusPB;
import com.starrocks.rpc.BackendServiceClient;
import com.starrocks.rpc.RpcException;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.system.Backend;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.SystemInfoService;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.utframe.MockedWarehouseManager;
import com.starrocks.warehouse.cngroup.ComputeResource;
import mockit.Delegate;
import mockit.Expectations;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import mockit.Verifications;
import org.jetbrains.annotations.NotNull;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class KafkaUtilTest {
    @Mocked
    GlobalStateMgr globalStateMgr;
    @Mocked
    SystemInfoService service;
    @Mocked
    BackendServiceClient client;
    @Mocked
    WarehouseManager warehouseManager;

    @BeforeEach
    public void before() throws StarRocksException {
        new MockUp<RunMode>() {
            @Mock
            public RunMode getCurrentRunMode() {
                return RunMode.SHARED_DATA;
            }
        };

        new MockUp<GlobalStateMgr>() {
            @Mock
            public WarehouseManager getWarehouseMgr() {
                return warehouseManager;
            }
        };

        new Expectations() {
            {
                BackendServiceClient.getInstance();
                minTimes = 0;
                result = client;
                warehouseManager.getAllComputeNodeIds((ComputeResource) any);
                minTimes = 0;
                result = Lists.newArrayList(1L, 2L);
            }
        };
    }

    @Test
    public void testNoAliveComputeNode() throws StarRocksException {
        new Expectations() {
            {
                service.getBackendOrComputeNode(anyLong);
                result = null;
            }
        };

        KafkaUtil.ProxyAPI api = new KafkaUtil.ProxyAPI();
        LoadException e = Assertions.assertThrows(LoadException.class, () -> api.getBatchOffsets(null));
        Assertions.assertEquals(
                "Failed to send get kafka partition info request. err: No alive backends or compute nodes",
                e.getMessage());
    }

    @Test
    public void testGetInfoRpcException() throws StarRocksException, RpcException {
        Backend backend = new Backend(1L, "127.0.0.1", 9050);
        backend.setBeRpcPort(8060);
        backend.setAlive(true);

        new Expectations() {
            {
                service.getBackendOrComputeNode(anyLong);
                result = backend;
                client.getInfo((TNetworkAddress) any, (PProxyRequest) any);
                result = new RpcException("rpc failed");
            }
        };

        KafkaUtil.ProxyAPI api = new KafkaUtil.ProxyAPI();
        LoadException e = Assertions.assertThrows(LoadException.class, () -> api.getBatchOffsets(null));
        Assertions.assertTrue(e.getMessage().contains("err: rpc failed"));
    }

    @Test
    public void testGetInfoInterruptedException() throws StarRocksException, RpcException {
        Backend backend = new Backend(1L, "127.0.0.1", 9050);
        backend.setBeRpcPort(8060);
        backend.setAlive(true);

        new Expectations() {
            {
                service.getBackendOrComputeNode(anyLong);
                result = backend;

                client.getInfo((TNetworkAddress) any, (PProxyRequest) any);
                result = new InterruptedException("interrupted");
            }
        };

        KafkaUtil.ProxyAPI api = new KafkaUtil.ProxyAPI();
        LoadException e = Assertions.assertThrows(LoadException.class, () -> api.getBatchOffsets(null));
        Assertions.assertTrue(e.getMessage().contains("Got interrupted exception"));
    }

    @Test
    public void testGetInfoValidateObjectException() throws StarRocksException, RpcException {
        Backend backend = new Backend(1L, "127.0.0.1", 9050);
        backend.setBeRpcPort(8060);
        backend.setAlive(true);

        new Expectations() {
            {
                service.getBackendOrComputeNode(anyLong);
                result = backend;
                client.getInfo((TNetworkAddress) any, (PProxyRequest) any);
                result = new RpcException("Unable to validate object");
            }
        };

        KafkaUtil.ProxyAPI api = new KafkaUtil.ProxyAPI();
        LoadException e = Assertions.assertThrows(LoadException.class, () -> api.getBatchOffsets(null));
        Assertions.assertTrue(e.getMessage().contains("err: BE is not alive"));
    }

    @Test
    public void testGetInfoFailed() throws StarRocksException, RpcException {
        Backend backend = new Backend(1L, "127.0.0.1", 9050);
        backend.setBeRpcPort(8060);
        backend.setAlive(true);

        new Expectations() {
            {
                service.getBackendOrComputeNode(anyLong);
                result = backend;
                client.getInfo((TNetworkAddress) any, (PProxyRequest) any);
                result = createFailProxyResultFuture();
            }
        };

        KafkaUtil.ProxyAPI api = new KafkaUtil.ProxyAPI();
        LoadException e = Assertions.assertThrows(LoadException.class, () -> api.getBatchOffsets(null));
        Assertions.assertTrue(e.getMessage().contains("be process failed"));
    }

    @Test
    public void testWarehouseNotExist() {
        MockedWarehouseManager mockedWarehouseManager = new MockedWarehouseManager();
        new MockUp<GlobalStateMgr>() {
            @Mock
            public WarehouseManager getWarehouseMgr() {
                return mockedWarehouseManager;
            }
        };
        mockedWarehouseManager.setThrowUnknownWarehouseException();

        KafkaUtil.ProxyAPI api = new KafkaUtil.ProxyAPI();
        LoadException e = Assertions.assertThrows(LoadException.class, () -> api.getBatchOffsets(null));
        Assertions.assertEquals("Failed to send get kafka partition info request. err: " +
                "Warehouse id: 1 not exist.", e.getMessage());
    }

    @Test
    public void getOffsets_returnsCorrectOffsetsForLatest() throws StarRocksException, RpcException {
        List<Integer> partitions = Lists.newArrayList(0, 1, 2);
        List<Long> latestOffsets = Lists.newArrayList(100L, 200L, 300L);

        new Expectations() {
            {
                client.getInfo((TNetworkAddress) any, (PProxyRequest) any);
                result = new Future<PProxyResult>() {
                    @Override
                    public boolean cancel(boolean mayInterruptIfRunning) {
                        return false;
                    }

                    @Override
                    public boolean isCancelled() {
                        return false;
                    }

                    @Override
                    public boolean isDone() {
                        return true;
                    }

                    @Override
                    public PProxyResult get() {
                        PProxyResult proxyResult = new PProxyResult();
                        proxyResult.kafkaOffsetResult = new PKafkaOffsetProxyResult();
                        proxyResult.kafkaOffsetResult.partitionIds = partitions;
                        proxyResult.kafkaOffsetResult.latestOffsets = latestOffsets;
                        return proxyResult;
                    }

                    @Override
                    public PProxyResult get(long timeout, @NotNull TimeUnit unit) {
                        return get();
                    }
                };
            }
        };

        new MockUp<WarehouseManager>() {
            @Mock
            public List<Long> getAllComputeNodeIds(ComputeResource computeResource) {
                List<Long> nodes = new ArrayList<>();
                nodes.add(1234L);
                return nodes;
            }
        };
        Backend backend = new Backend(1L, "127.0.0.1", 9050);
        backend.setBeRpcPort(8060);
        backend.setAlive(true);
        new Expectations() {
            {
                service.getBackendOrComputeNode(anyLong);
                result = backend;
            }
        };
        new MockUp<ComputeNode>() {
            @Mock
            public boolean isAlive() {
                return true;
            }
        };
        StatusPB status = new com.starrocks.proto.StatusPB();
        status.setStatusCode(0);
        PProxyResult proxyResult = new PProxyResult();
        proxyResult.setStatus(status);
        PKafkaMetaProxyResult kafkaOffsetProxyResult = new PKafkaMetaProxyResult();
        kafkaOffsetProxyResult.setPartitionIds(partitions);
        proxyResult.setKafkaMetaResult(kafkaOffsetProxyResult);
        PKafkaOffsetProxyResult kafkaOffsetResult = new PKafkaOffsetProxyResult();
        kafkaOffsetResult.setPartitionIds(partitions);
        kafkaOffsetResult.setLatestOffsets(latestOffsets);
        proxyResult.setKafkaOffsetResult(kafkaOffsetResult);
        new Expectations() {
            {
                client.getInfo((TNetworkAddress) any, (PProxyRequest) any);
                result = CompletableFuture.completedFuture(proxyResult);
            }
        };

        KafkaUtil.ProxyAPI api = new KafkaUtil.ProxyAPI();
        Map<Integer, Long> offsets = api.getOffsets("brokerList", "topic", ImmutableMap.of(), partitions,
                true, WarehouseManager.DEFAULT_RESOURCE);
        Assertions.assertEquals(3, offsets.size());
        Assertions.assertEquals(Long.valueOf(100L), offsets.get(0));
        Assertions.assertEquals(Long.valueOf(200L), offsets.get(1));
        Assertions.assertEquals(Long.valueOf(300L), offsets.get(2));
    }

    @Test
    public void getOffsets_returnsCorrectOffsetsForBeginning() throws StarRocksException, RpcException {
        List<Integer> partitions = Lists.newArrayList(0, 1, 2);
        List<Long> beginningOffsets = Lists.newArrayList(0L, 10L, 20L);

        new Expectations() {
            {
                client.getInfo((TNetworkAddress) any, (PProxyRequest) any);
                result = new Future<PProxyResult>() {
                    @Override
                    public boolean cancel(boolean mayInterruptIfRunning) {
                        return false;
                    }

                    @Override
                    public boolean isCancelled() {
                        return false;
                    }

                    @Override
                    public boolean isDone() {
                        return true;
                    }

                    @Override
                    public PProxyResult get() {
                        PProxyResult proxyResult = new PProxyResult();
                        proxyResult.kafkaOffsetResult = new PKafkaOffsetProxyResult();
                        proxyResult.kafkaOffsetResult.partitionIds = partitions;
                        proxyResult.kafkaOffsetResult.beginningOffsets = beginningOffsets;
                        return proxyResult;
                    }

                    @Override
                    public PProxyResult get(long timeout, @NotNull TimeUnit unit) {
                        return get();
                    }
                };
            }
        };

        new MockUp<WarehouseManager>() {
            @Mock
            public List<Long> getAllComputeNodeIds(ComputeResource computeResource) {
                List<Long> nodes = new ArrayList<>();
                nodes.add(1234L);
                return nodes;
            }
        };
        Backend backend = new Backend(1L, "127.0.0.1", 9050);
        backend.setBeRpcPort(8060);
        backend.setAlive(true);
        new Expectations() {
            {
                service.getBackendOrComputeNode(anyLong);
                result = backend;
            }
        };
        new MockUp<ComputeNode>() {
            @Mock
            public boolean isAlive() {
                return true;
            }
        };
        StatusPB status = new com.starrocks.proto.StatusPB();
        status.setStatusCode(0);
        PProxyResult proxyResult = new PProxyResult();
        proxyResult.setStatus(status);
        PKafkaMetaProxyResult kafkaOffsetProxyResult = new PKafkaMetaProxyResult();
        kafkaOffsetProxyResult.setPartitionIds(partitions);
        proxyResult.setKafkaMetaResult(kafkaOffsetProxyResult);
        PKafkaOffsetProxyResult kafkaOffsetResult = new PKafkaOffsetProxyResult();
        kafkaOffsetResult.setPartitionIds(partitions);
        kafkaOffsetResult.setBeginningOffsets(beginningOffsets);
        proxyResult.setKafkaOffsetResult(kafkaOffsetResult);
        new Expectations() {
            {
                client.getInfo((TNetworkAddress) any, (PProxyRequest) any);
                result = CompletableFuture.completedFuture(proxyResult);
            }
        };
        KafkaUtil.ProxyAPI api = new KafkaUtil.ProxyAPI();
        Map<Integer, Long> offsets = api.getOffsets("brokerList", "topic", ImmutableMap.of(),
                partitions, false, WarehouseManager.DEFAULT_RESOURCE);
        Assertions.assertEquals(3, offsets.size());
        Assertions.assertEquals(Long.valueOf(0L), offsets.get(0));
        Assertions.assertEquals(Long.valueOf(10L), offsets.get(1));
        Assertions.assertEquals(Long.valueOf(20L), offsets.get(2));
    }

    public void getOffsets_throwsExceptionWhenProxyRequestFails() throws StarRocksException, RpcException {
        new Expectations() {
            {
                client.getInfo((TNetworkAddress) any, (PProxyRequest) any);
                result = new RpcException("rpc failed");
            }
        };
        new MockUp<WarehouseManager>() {
            @Mock
            public List<Long> getAllComputeNodeIds(ComputeResource computeResource) {
                List<Long> nodes = new ArrayList<>();
                nodes.add(1234L);
                return nodes;
            }
        };
        Backend backend = new Backend(1L, "127.0.0.1", 9050);
        backend.setBeRpcPort(8060);
        backend.setAlive(true);
        new Expectations() {
            {
                service.getBackendOrComputeNode(anyLong);
                result = backend;
            }
        };
        new MockUp<ComputeNode>() {
            @Mock
            public boolean isAlive() {
                return true;
            }
        };

        KafkaUtil.ProxyAPI api = new KafkaUtil.ProxyAPI();
        Assertions.assertThrows(LoadException.class, () -> {
            api.getOffsets("brokerList", "topic", ImmutableMap.of(), Lists.newArrayList(0, 1, 2),
                    true, WarehouseManager.DEFAULT_RESOURCE);
        });
    }

    private Future<PProxyResult> createSuccessProxyResultFuture() {
        PProxyResult proxyResult = new PProxyResult();
        StatusPB status = new StatusPB();
        // success
        status.statusCode = 0;
        status.errorMsgs = Lists.newArrayList();
        proxyResult.status = status;

        PKafkaOffsetProxyResult offsetResult = new PKafkaOffsetProxyResult();
        offsetResult.partitionIds = Lists.newArrayList(0);
        offsetResult.beginningOffsets = Lists.newArrayList(200L);
        offsetResult.latestOffsets = Lists.newArrayList(300L);
        PKafkaOffsetBatchProxyResult offsetBatchResult = new PKafkaOffsetBatchProxyResult();
        offsetBatchResult.results = Lists.newArrayList(offsetResult);
        proxyResult.kafkaOffsetBatchResult = offsetBatchResult;

        return new Future<PProxyResult>() {
            @Override
            public boolean cancel(boolean mayInterruptIfRunning) {
                return false;
            }

            @Override
            public boolean isCancelled() {
                return false;
            }

            @Override
            public boolean isDone() {
                return true;
            }

            @Override
            public PProxyResult get() throws InterruptedException, ExecutionException {
                return proxyResult;
            }

            @Override
            public PProxyResult get(long timeout, @NotNull TimeUnit unit)
                    throws InterruptedException, ExecutionException, TimeoutException {
                return proxyResult;
            }
        };
    }

    private Future<PProxyResult> createFailProxyResultFuture() {
        PProxyResult proxyResult = new PProxyResult();
        StatusPB status = new StatusPB();
        // cancelled
        status.statusCode = 1;
        status.errorMsgs = Lists.newArrayList("be process failed");
        proxyResult.status = status;

        return new Future<PProxyResult>() {
            @Override
            public boolean cancel(boolean mayInterruptIfRunning) {
                return false;
            }

            @Override
            public boolean isCancelled() {
                return false;
            }

            @Override
            public boolean isDone() {
                return true;
            }

            @Override
            public PProxyResult get() throws InterruptedException, ExecutionException {
                return proxyResult;
            }

            @Override
            public PProxyResult get(long timeout, @NotNull TimeUnit unit)
                    throws InterruptedException, ExecutionException, TimeoutException {
                return proxyResult;
            }
        };
    }

    @Test
    public void testGetInfoSuccess() throws StarRocksException, RpcException {
        Backend backend = new Backend(1L, "127.0.0.1", 9050);
        backend.setBeRpcPort(8060);
        backend.setAlive(true);

        new Expectations() {
            {
                service.getBackendOrComputeNode(anyLong);
                result = backend;
                client.getInfo((TNetworkAddress) any, (PProxyRequest) any);
                result = createSuccessProxyResultFuture();
            }
        };

        KafkaUtil.ProxyAPI api = new KafkaUtil.ProxyAPI();
        List<PKafkaOffsetProxyResult> results = api.getBatchOffsets(null);
        Assertions.assertEquals(1, results.size());
        PKafkaOffsetProxyResult result = results.get(0);
        Assertions.assertEquals(1, result.partitionIds.size());
        Assertions.assertEquals(0, result.partitionIds.get(0).intValue());
        Assertions.assertEquals(1, result.beginningOffsets.size());
        Assertions.assertEquals(200L, result.beginningOffsets.get(0).longValue());
        Assertions.assertEquals(1, result.latestOffsets.size());
        Assertions.assertEquals(300L, result.latestOffsets.get(0).longValue());
    }

    @Test
    public void testGetInfoRetry() throws StarRocksException, RpcException {
        Backend backend1 = new Backend(1L, "127.0.0.1", 9050);
        backend1.setBeRpcPort(8060);
        backend1.setAlive(true);

        Backend backend2 = new Backend(2L, "127.0.0.2", 9050);
        backend2.setBeRpcPort(8060);
        backend2.setAlive(true);

        new Expectations() {
            {
                service.getBackendOrComputeNode(1L);
                result = backend1;
                service.getBackendOrComputeNode(2L);
                result = backend2;
                client.getInfo((TNetworkAddress) any, (PProxyRequest) any);
                returns(createFailProxyResultFuture(), createSuccessProxyResultFuture());
            }
        };

        KafkaUtil.ProxyAPI api = new KafkaUtil.ProxyAPI();
        List<PKafkaOffsetProxyResult> results = api.getBatchOffsets(null);
        Assertions.assertEquals(1, results.size());
        PKafkaOffsetProxyResult result = results.get(0);
        Assertions.assertEquals(1, result.partitionIds.size());
        Assertions.assertEquals(0, result.partitionIds.get(0).intValue());
        Assertions.assertEquals(1, result.beginningOffsets.size());
        Assertions.assertEquals(200L, result.beginningOffsets.get(0).longValue());
        Assertions.assertEquals(1, result.latestOffsets.size());
        Assertions.assertEquals(300L, result.latestOffsets.get(0).longValue());
    }

    // an alive node whose heartbeat says it consumes Kafka scan ranges, and so commits offsets
    private static Backend aliveNode() {
        Backend backend = new Backend(1L, "127.0.0.1", 9050);
        backend.setBrpcPort(8060);
        backend.setAlive(true);
        backend.setKafkaScanRangeSupported(true);
        return backend;
    }

    private static PProxyResult proxyResult(TStatusCode code, String errorMsg) {
        StatusPB status = new StatusPB();
        status.setStatusCode(code.getValue());
        if (errorMsg != null) {
            status.setErrorMsgs(Lists.newArrayList(errorMsg));
        }
        PProxyResult result = new PProxyResult();
        result.setStatus(status);
        return result;
    }

    private static Map<Integer, Long> offsetsToCommit() {
        Map<Integer, Long> offsets = new LinkedHashMap<>();
        offsets.put(2, 199L);
        offsets.put(0, 99L);
        return offsets;
    }

    @Test
    public void testCommitOffsetsThroughTheNodeOfTheRound() throws Exception {
        Backend node = aliveNode();
        new Expectations() {
            {
                service.getBackendOrComputeNode(1L);
                result = node;
                client.getInfo((TNetworkAddress) any, (PProxyRequest) any);
                result = CompletableFuture.completedFuture(proxyResult(TStatusCode.OK, null));
            }
        };

        Map<Integer, Long> offsets = offsetsToCommit();
        KafkaUtil.commitOffsets("brokers", "topic", ImmutableMap.of("group.id", "g1"), offsets, 1L,
                WarehouseManager.DEFAULT_RESOURCE);

        List<TNetworkAddress> addresses = new ArrayList<>();
        List<PProxyRequest> requests = new ArrayList<>();
        new Verifications() {
            {
                client.getInfo(withCapture(addresses), withCapture(requests));
                times = 1;
            }
        };
        Assertions.assertEquals(new TNetworkAddress("127.0.0.1", 8060), addresses.get(0));
        PProxyRequest request = requests.get(0);
        Assertions.assertEquals(Long.valueOf(Config.routine_load_kafka_timeout_second), request.timeout);
        PKafkaCommitOffsetProxyRequest commit = request.kafkaCommitOffsetRequest;
        Assertions.assertEquals("brokers", commit.kafkaInfo.brokers);
        Assertions.assertEquals("topic", commit.kafkaInfo.topic);
        // offsets[i] is the last consumed offset of partition_ids[i]
        Assertions.assertEquals(2, commit.partitionIds.size());
        Assertions.assertEquals(2, commit.offsets.size());
        for (int i = 0; i < commit.partitionIds.size(); i++) {
            Assertions.assertEquals(offsets.get(commit.partitionIds.get(i)), commit.offsets.get(i));
        }
    }

    @Test
    public void testCommitOffsetsFailsWhenTheNodeReportsAnError() throws Exception {
        Backend node = aliveNode();
        new Expectations() {
            {
                service.getBackendOrComputeNode(1L);
                result = node;
                client.getInfo((TNetworkAddress) any, (PProxyRequest) any);
                result = CompletableFuture.completedFuture(
                        proxyResult(TStatusCode.INTERNAL_ERROR, "group coordinator not available"));
            }
        };

        KafkaUtil.ProxyAPI api = new KafkaUtil.ProxyAPI();
        LoadException e = Assertions.assertThrows(LoadException.class, () -> api.commitOffsets("brokers", "topic",
                ImmutableMap.of(), offsetsToCommit(), 1L, WarehouseManager.DEFAULT_RESOURCE));
        Assertions.assertTrue(e.getMessage().contains("Failed to commit kafka offsets in BE"), e.getMessage());
        Assertions.assertTrue(e.getMessage().contains("group coordinator not available"), e.getMessage());
    }

    @Test
    public void testCommitOffsetsFailsWhenTheRpcFails() throws Exception {
        Backend node = aliveNode();
        new Expectations() {
            {
                service.getBackendOrComputeNode(1L);
                result = node;
                client.getInfo((TNetworkAddress) any, (PProxyRequest) any);
                result = new RpcException("rpc failed");
            }
        };

        KafkaUtil.ProxyAPI api = new KafkaUtil.ProxyAPI();
        LoadException e = Assertions.assertThrows(LoadException.class, () -> api.commitOffsets("brokers", "topic",
                ImmutableMap.of(), offsetsToCommit(), 1L, WarehouseManager.DEFAULT_RESOURCE));
        Assertions.assertTrue(e.getMessage().contains("Failed to commit kafka offsets in BE"), e.getMessage());
        Assertions.assertTrue(e.getMessage().contains("rpc failed"), e.getMessage());
    }

    @Test
    public void testCommitOffsetsKeepsTheInterrupt() throws Exception {
        Backend node = aliveNode();
        new Expectations() {
            {
                service.getBackendOrComputeNode(1L);
                result = node;
                client.getInfo((TNetworkAddress) any, (PProxyRequest) any);
                result = new InterruptedException("interrupted");
            }
        };

        KafkaUtil.ProxyAPI api = new KafkaUtil.ProxyAPI();
        try {
            LoadException e = Assertions.assertThrows(LoadException.class, () -> api.commitOffsets("brokers",
                    "topic", ImmutableMap.of(), offsetsToCommit(), 1L, WarehouseManager.DEFAULT_RESOURCE));
            Assertions.assertTrue(e.getMessage().contains("Got interrupted when committing kafka offsets"),
                    e.getMessage());
            Assertions.assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            // clear the flag so that it does not leak into the other tests of this thread
            Thread.interrupted();
        }
    }

    @Test
    public void testCommitOffsetsGoesThroughAnotherNodeWhenTheNodeOfTheRoundIsDown() throws Exception {
        Backend down = new Backend(1L, "127.0.0.1", 9050);
        down.setBrpcPort(8060);
        down.setAlive(false);
        new Expectations() {
            {
                service.getBackendOrComputeNode(anyLong);
                result = down;
            }
        };

        // the request goes to any alive node of the warehouse, and there is none
        KafkaUtil.ProxyAPI api = new KafkaUtil.ProxyAPI();
        LoadException e = Assertions.assertThrows(LoadException.class, () -> api.commitOffsets("brokers", "topic",
                ImmutableMap.of(), offsetsToCommit(), 1L, WarehouseManager.DEFAULT_RESOURCE));
        Assertions.assertTrue(e.getMessage().contains("No alive backends or compute nodes"), e.getMessage());
        new Verifications() {
            {
                client.getInfo((TNetworkAddress) any, (PProxyRequest) any);
                times = 0;
            }
        };
    }

    // A node of an older version does not know the request and answers OK without committing, so the commit skips
    // such nodes, the node of the round included, and goes to a node that supports it.
    @Test
    public void testCommitOffsetsGoesOnlyToANodeThatSupportsIt() throws Exception {
        Backend old = aliveNode();
        old.setKafkaScanRangeSupported(false);
        Backend supported = new Backend(2L, "127.0.0.2", 9050);
        supported.setBrpcPort(8060);
        supported.setAlive(true);
        supported.setKafkaScanRangeSupported(true);
        new Expectations() {
            {
                service.getBackendOrComputeNode(1L);
                result = old;
                service.getBackendOrComputeNode(2L);
                result = supported;
                client.getInfo((TNetworkAddress) any, (PProxyRequest) any);
                result = CompletableFuture.completedFuture(proxyResult(TStatusCode.OK, null));
            }
        };

        KafkaUtil.commitOffsets("brokers", "topic", ImmutableMap.of("group.id", "g1"), offsetsToCommit(), 1L,
                WarehouseManager.DEFAULT_RESOURCE);

        List<TNetworkAddress> addresses = new ArrayList<>();
        new Verifications() {
            {
                client.getInfo(withCapture(addresses), (PProxyRequest) any);
                times = 1;
            }
        };
        Assertions.assertEquals(List.of(new TNetworkAddress("127.0.0.2", 8060)), addresses);
    }

    // With only nodes of an older version alive, the commit fails rather than going to one that would not commit.
    @Test
    public void testCommitOffsetsFailsWhenNoAliveNodeSupportsIt() throws Exception {
        Backend old = aliveNode();
        old.setKafkaScanRangeSupported(false);
        new Expectations() {
            {
                service.getBackendOrComputeNode(anyLong);
                result = old;
            }
        };

        KafkaUtil.ProxyAPI api = new KafkaUtil.ProxyAPI();
        LoadException e = Assertions.assertThrows(LoadException.class, () -> api.commitOffsets("brokers", "topic",
                ImmutableMap.of(), offsetsToCommit(), 1L, WarehouseManager.DEFAULT_RESOURCE));
        Assertions.assertTrue(e.getMessage().contains("No alive backend or compute node supports it"),
                e.getMessage());
        new Verifications() {
            {
                client.getInfo((TNetworkAddress) any, (PProxyRequest) any);
                times = 0;
            }
        };
    }

    // A heartbeat may say that a node runs an older version while the commit is retried: the retry leaves that node
    // out instead of sending it the request, which it would answer OK without committing.
    @Test
    public void testCommitOffsetsDoesNotRetryOnANodeThatStoppedSupportingIt() throws Exception {
        Backend old = new Backend(3L, "127.0.0.3", 9050);
        old.setBrpcPort(8060);
        old.setAlive(true);
        Backend node1 = aliveNode();
        Backend node2 = new Backend(2L, "127.0.0.2", 9050);
        node2.setBrpcPort(8060);
        node2.setAlive(true);
        node2.setKafkaScanRangeSupported(true);
        new Expectations() {
            {
                service.getBackendOrComputeNode(1L);
                result = node1;
                service.getBackendOrComputeNode(2L);
                result = node2;
                service.getBackendOrComputeNode(3L);
                result = old;
                client.getInfo((TNetworkAddress) any, (PProxyRequest) any);
                result = new Delegate() {
                    // the request to one of the two nodes fails, and meanwhile the other one reports an older version
                    Future<PProxyResult> getInfo(TNetworkAddress address, PProxyRequest request) {
                        Backend other = "127.0.0.1".equals(address.getHostname()) ? node2 : node1;
                        other.setKafkaScanRangeSupported(false);
                        return CompletableFuture.completedFuture(
                                proxyResult(TStatusCode.INTERNAL_ERROR, "group coordinator not available"));
                    }
                };
            }
        };

        // the node of the round runs an older version, so the commit goes to node 1 or node 2
        KafkaUtil.ProxyAPI api = new KafkaUtil.ProxyAPI();
        LoadException e = Assertions.assertThrows(LoadException.class, () -> api.commitOffsets("brokers", "topic",
                ImmutableMap.of(), offsetsToCommit(), 3L, WarehouseManager.DEFAULT_RESOURCE));
        Assertions.assertTrue(e.getMessage().contains("group coordinator not available"), e.getMessage());
        new Verifications() {
            {
                client.getInfo((TNetworkAddress) any, (PProxyRequest) any);
                times = 1;
            }
        };
    }

    // A decommissioning node is alive, but is not picked to answer a new request about a Kafka topic.
    @Test
    public void testDecommissionedNodeIsNotPicked() throws StarRocksException, RpcException {
        Backend decommissioned = new Backend(1L, "127.0.0.1", 9050);
        decommissioned.setBeRpcPort(8060);
        decommissioned.setBrpcPort(8060);
        decommissioned.setAlive(true);
        decommissioned.setDecommissioned(true);

        Backend normal = new Backend(2L, "127.0.0.2", 9050);
        normal.setBeRpcPort(8060);
        normal.setBrpcPort(8060);
        normal.setAlive(true);

        List<String> hosts = new ArrayList<>();
        new Expectations() {
            {
                service.getBackendOrComputeNode(1L);
                minTimes = 0;
                result = decommissioned;
                service.getBackendOrComputeNode(2L);
                minTimes = 0;
                result = normal;
                client.getInfo((TNetworkAddress) any, (PProxyRequest) any);
                minTimes = 0;
                result = new Delegate<Future<PProxyResult>>() {
                    Future<PProxyResult> getInfo(TNetworkAddress address, PProxyRequest request) {
                        hosts.add(address.getHostname());
                        return createSuccessProxyResultFuture();
                    }
                };
            }
        };

        KafkaUtil.ProxyAPI api = new KafkaUtil.ProxyAPI();
        for (int i = 0; i < 20; i++) {
            Assertions.assertEquals(1, api.getBatchOffsets(null).size());
        }
        Assertions.assertEquals(20, hosts.size());
        Assertions.assertTrue(hosts.stream().allMatch("127.0.0.2"::equals), hosts.toString());

        // every alive node is being decommissioned
        normal.setDecommissioned(true);
        LoadException e = Assertions.assertThrows(LoadException.class, () -> api.getBatchOffsets(null));
        Assertions.assertEquals(
                "Failed to send get kafka partition info request. err: No alive backends or compute nodes",
                e.getMessage());
    }
}
