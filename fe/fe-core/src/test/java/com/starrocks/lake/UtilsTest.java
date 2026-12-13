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


package com.starrocks.lake;

import com.baidu.jprotobuf.pbrpc.utils.TalkTimeoutController;
import com.google.common.collect.Lists;
import com.starrocks.alter.reshard.PublishTabletsInfo;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.RangeDistributionInfo;
import com.starrocks.catalog.Tablet;
import com.starrocks.catalog.TabletInvertedIndex;
import com.starrocks.catalog.TabletMeta;
import com.starrocks.common.Config;
import com.starrocks.common.NoAliveBackendException;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.DnsCache;
import com.starrocks.proto.AbortTxnRequest;
import com.starrocks.proto.AggregatePublishVersionRequest;
import com.starrocks.proto.PublishVersionRequest;
import com.starrocks.proto.PublishVersionResponse;
import com.starrocks.proto.StatusPB;
import com.starrocks.proto.TxnInfoPB;
import com.starrocks.proto.TxnTypePB;
import com.starrocks.rpc.BrpcProxy;
import com.starrocks.rpc.LakeService;
import com.starrocks.rpc.LakeServiceWithMetrics;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LocalMetastore;
import com.starrocks.server.NodeMgr;
import com.starrocks.server.WarehouseManager;
import com.starrocks.system.Backend;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.NodeSelector;
import com.starrocks.system.SystemInfoService;
import com.starrocks.thrift.TStorageMedium;
import com.starrocks.warehouse.cngroup.ComputeResource;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;

public class UtilsTest {

    @Mocked
    NodeMgr nodeMgr;

    @Test
    public void testChooseBackend() {

        new MockUp<GlobalStateMgr>() {
            @Mock
            public NodeMgr getNodeMgr() {
                return nodeMgr;
            }
        };

        new MockUp<NodeMgr>() {
            @Mock
            public SystemInfoService getClusterInfo() {
                SystemInfoService systemInfo = new SystemInfoService();
                return systemInfo;
            }
        };

        new MockUp<LakeTablet>() {
            @Mock
            public long getPrimaryComputeNodeId(long clusterId) throws StarRocksException {
                throw new StarRocksException("Failed to get primary backend");
            }
        };

        new MockUp<NodeSelector>() {
            @Mock
            public Long seqChooseBackendOrComputeId() throws StarRocksException {
                throw new StarRocksException("No backend or compute node alive.");
            }
        };
    }

    @Test
    public void testGetWarehouseIdByNodeId() {
        SystemInfoService systemInfo = new SystemInfoService();
        Backend b1 = new Backend(10001L, "192.168.0.1", 9050);
        b1.setBePort(9060);
        b1.setWarehouseId(10001L);
        Backend b2 = new Backend(10002L, "192.168.0.2", 9050);
        b2.setBePort(9060);
        b2.setWarehouseId(10002L);

        // add two backends to different warehouses
        systemInfo.addBackend(b1);
        systemInfo.addBackend(b2);

        // If the version of be is old, it may pass null.
        Assertions.assertEquals(WarehouseManager.DEFAULT_WAREHOUSE_ID,
                Utils.getWarehouseIdByNodeId(systemInfo, 0).orElse(WarehouseManager.DEFAULT_WAREHOUSE_ID).longValue());

        // pass a wrong tBackend
        Assertions.assertEquals(WarehouseManager.DEFAULT_WAREHOUSE_ID,
                Utils.getWarehouseIdByNodeId(systemInfo, 10003).orElse(WarehouseManager.DEFAULT_WAREHOUSE_ID).longValue());

        // pass a right tBackend
        Assertions.assertEquals(10001L, Utils.getWarehouseIdByNodeId(systemInfo, 10001).get().longValue());
        Assertions.assertEquals(10002L, Utils.getWarehouseIdByNodeId(systemInfo, 10002).get().longValue());
    }

    private static TxnInfoPB txn(long id, boolean unshare) {
        TxnInfoPB info = new TxnInfoPB();
        info.txnId = id;
        info.unshareCompaction = unshare;
        return info;
    }

    private static PublishVersionRequest req(TxnInfoPB... txnInfos) {
        PublishVersionRequest request = new PublishVersionRequest();
        request.setTxnInfos(List.of(txnInfos));
        return request;
    }

    /**
     * The UNSHARE publish retires a split's parent view, so it must not be handed parent metadata to
     * build. aggregatePublishWithCarryForward fills one request from two batches that share a single
     * parentTabletPublishInfos list, and the carry-forward batch's synthetic TXN_EMPTY infos do not
     * repeat the marker -- so the answer has to come from the whole request, not one batch.
     */
    @Test
    public void testUnshareMarkerIsReadAcrossEveryBatchInTheRequest() {
        TxnInfoPB unshare = txn(1001L, true);
        TxnInfoPB ordinary = txn(1002L, false);
        // A carry-forward batch as PublishVersionDaemon builds it: no marker of its own.
        TxnInfoPB carryForward = txn(-1L, false);

        Assertions.assertFalse(Utils.publishesUnshareCompaction(List.of(ordinary), List.of(req(ordinary))),
                "an ordinary publish still gets its parent metadata");
        Assertions.assertTrue(Utils.publishesUnshareCompaction(List.of(unshare), List.of(req(unshare))),
                "the batch carrying the marker is an unshare publish");
        Assertions.assertTrue(
                Utils.publishesUnshareCompaction(List.of(carryForward), List.of(req(carryForward), req(unshare))),
                "the carry-forward batch must not re-attach the parent view the first batch withheld");

        Assertions.assertFalse(Utils.publishesUnshareCompaction(null, null),
                "an empty request publishes no unshare compaction");
    }

    // The aggregator turns every ComputeNodePB into a brpc stub via
    // LakeServiceBrpcStubCache::get_stub(), which has to resolve the host before it can look up its
    // (EndPoint-keyed) cache. Shipping a hostname there therefore costs one uncached getaddrinfo per
    // sub-request per publish on the CN. Pin that FE sends the resolved IP instead.
    @Test
    public void testAggregatePublishSubRequestCarriesResolvedIp() throws Exception {
        ComputeNode node = new ComputeNode(1001L, "cn-0.starrocks-cn-search.svc.cluster.local", 9040);
        node.setBrpcPort(9050);

        PublishTabletsInfo tabletsInfo = new PublishTabletsInfo();
        tabletsInfo.addTabletId(101L);

        new MockUp<DnsCache>() {
            @Mock
            public String tryLookup(String hostname) {
                return "cn-0.starrocks-cn-search.svc.cluster.local".equals(hostname) ? "10.0.0.7" : hostname;
            }
        };

        new MockUp<GlobalStateMgr>() {
            @Mock
            public WarehouseManager getWarehouseMgr() {
                return new WarehouseManager();
            }
        };

        new MockUp<WarehouseManager>() {
            @Mock
            public boolean isResourceAvailable(ComputeResource computeResource) {
                return true;
            }
        };

        new MockUp<Utils>() {
            @Mock
            public Map<ComputeNode, PublishTabletsInfo> processTablets(List<Tablet> tablets,
                                                                      ComputeResource computeResource,
                                                                      WarehouseManager warehouseManager,
                                                                      List<Long> rebuildPindexTabletIds,
                                                                      long baseVersion, long newVersion)
                    throws NoAliveBackendException {
                return Collections.singletonMap(node, tabletsInfo);
            }
        };

        AggregatePublishVersionRequest request = new AggregatePublishVersionRequest();
        Utils.createSubRequestForAggregatePublish(Lists.newArrayList(), Lists.newArrayList(new TxnInfoPB()),
                1L, 2L, null, WarehouseManager.DEFAULT_RESOURCE, request);

        Assertions.assertEquals(1, request.getComputeNodes().size());
        Assertions.assertEquals("10.0.0.7", request.getComputeNodes().get(0).getHost());
        Assertions.assertEquals(9050, (int) request.getComputeNodes().get(0).getBrpcPort());
        // The node id must still be the real id: FE matches PBs back to ComputeNode objects by id
        // when choosing an aggregator.
        Assertions.assertEquals(1001L, (long) request.getComputeNodes().get(0).getId());
    }

    // One abort request per node. A tablet goes to the node the caller already knows while that node is alive; the
    // rest are looked up in one call, never one call per tablet. A tablet left without an alive node, or left out of
    // the reply, is skipped, and an RPC that fails does not keep the other nodes from getting theirs.
    @Test
    public void testAbortTxnWithCleanupSendsOneRequestPerNode() {
        ComputeNode node1 = new ComputeNode(1L, "cn-1", 9040);
        node1.setBrpcPort(8060);
        node1.setAlive(true);
        ComputeNode node2 = new ComputeNode(2L, "cn-2", 9040);
        node2.setBrpcPort(8060);
        node2.setAlive(true);
        ComputeNode deadNode = new ComputeNode(3L, "cn-3", 9040);
        deadNode.setBrpcPort(8060);
        deadNode.setAlive(false);
        SystemInfoService clusterInfo = Mockito.mock(SystemInfoService.class);
        Mockito.when(clusterInfo.getBackendOrComputeNode(1L)).thenReturn(node1);
        Mockito.when(clusterInfo.getBackendOrComputeNode(2L)).thenReturn(node2);
        Mockito.when(clusterInfo.getBackendOrComputeNode(3L)).thenReturn(deadNode);
        ComputeResource resource = WarehouseManager.DEFAULT_RESOURCE;
        WarehouseManager warehouseManager = Mockito.mock(WarehouseManager.class);
        // 102 was handled by the dead node and moves to an alive one; 104 has only the dead node; 105 is missing
        // from the reply.
        Map<Long, List<Long>> assigned = new HashMap<>();
        assigned.put(102L, List.of(3L, 1L));
        assigned.put(104L, List.of(3L));
        Mockito.when(warehouseManager.getAllComputeNodeIdsAssignToTablets(resource, List.of(102L, 104L, 105L)))
                .thenReturn(assigned);
        LakeService service1 = Mockito.mock(LakeService.class);
        LakeService service2 = Mockito.mock(LakeService.class);
        Mockito.when(service1.abortTxn(Mockito.any())).thenThrow(new RuntimeException("rpc failed"));
        new MockUp<GlobalStateMgr>() {
            @Mock
            public NodeMgr getNodeMgr() {
                return nodeMgr;
            }

            @Mock
            public WarehouseManager getWarehouseMgr() {
                return warehouseManager;
            }
        };
        new MockUp<NodeMgr>() {
            @Mock
            public SystemInfoService getClusterInfo() {
                return clusterInfo;
            }
        };
        new MockUp<BrpcProxy>() {
            @Mock
            public LakeService getLakeService(String host, int port) {
                return "cn-1".equals(host) ? service1 : service2;
            }
        };
        TxnInfoPB txnInfo = TxnInfoHelper.forJobPublish(7L, TxnTypePB.TXN_NORMAL, 0L, 0L);

        Utils.abortTxnWithCleanup(List.of(101L, 102L, 103L, 104L, 105L), Map.of(101L, 1L, 102L, 3L, 103L, 2L),
                txnInfo, resource);

        Mockito.verify(warehouseManager, Mockito.times(1)).getAllComputeNodeIdsAssignToTablets(Mockito.any(),
                Mockito.any());
        Mockito.verify(warehouseManager, Mockito.never()).getComputeNodeAssignedToTablet(Mockito.any(),
                Mockito.anyLong());
        ArgumentCaptor<AbortTxnRequest> request1 = ArgumentCaptor.forClass(AbortTxnRequest.class);
        Mockito.verify(service1, Mockito.times(1)).abortTxn(request1.capture());
        Assertions.assertEquals(List.of(101L, 102L), request1.getValue().tabletIds);
        Assertions.assertEquals(List.of(txnInfo), request1.getValue().txnInfos);
        Assertions.assertFalse(request1.getValue().skipCleanup);
        ArgumentCaptor<AbortTxnRequest> request2 = ArgumentCaptor.forClass(AbortTxnRequest.class);
        Mockito.verify(service2, Mockito.times(1)).abortTxn(request2.capture());
        Assertions.assertEquals(List.of(103L), request2.getValue().tabletIds);
        Assertions.assertEquals(List.of(txnInfo), request2.getValue().txnInfos);
        Assertions.assertFalse(request2.getValue().skipCleanup);
    }

    // ---- prefer_shared_initial_metadata predicate ----------------------------------------
    //
    // This predicate decides whether the BE may skip probing a tablet's own version-1 metadata key
    // and read the partition-shared object instead. A false positive is not merely a wasted request:
    // where a shared object exists but belongs to a DIFFERENT index, the read succeeds and returns
    // the wrong schema, so every clause below is a correctness guard.

    private static OlapTable lakeTable(boolean fileBundling) {
        new MockUp<LakeTable>() {
            @Mock
            public boolean isCloudNativeTableOrMaterializedView() {
                return true;
            }

            @Mock
            public Boolean isFileBundling() {
                return fileBundling;
            }
        };
        return new LakeTable();
    }

    private static PhysicalPartition singleIndexPartition() {
        return new PhysicalPartition(100L, 10L, new MaterializedIndex(1000L));
    }

    @Test
    public void testSharedInitialMetadataOnBundledSingleIndexPartition() {
        Assertions.assertTrue(Utils.preferSharedInitialMetadata(lakeTable(true), singleIndexPartition(),
                PhysicalPartition.PARTITION_INIT_VERSION));
    }

    @Test
    public void testSharedInitialMetadataRequiresFileBundling() {
        Assertions.assertFalse(Utils.preferSharedInitialMetadata(lakeTable(false), singleIndexPartition(),
                PhysicalPartition.PARTITION_INIT_VERSION),
                "only file_bundling makes DDL write the shared version-1 object");
    }

    @Test
    public void testSharedInitialMetadataExcludesRangeDistribution() {
        OlapTable table = lakeTable(true);
        table.setDefaultDistributionInfo(new RangeDistributionInfo());
        Assertions.assertFalse(Utils.preferSharedInitialMetadata(table, singleIndexPartition(),
                PhysicalPartition.PARTITION_INIT_VERSION),
                "DDL gives the tablets of a range-distribution table per-tablet version-1 metadata");
    }

    @Test
    public void testSharedInitialMetadataOnlyAtVersionOne() {
        Assertions.assertFalse(Utils.preferSharedInitialMetadata(lakeTable(true), singleIndexPartition(), 2L),
                "only version 1 is ever shared; later versions are per-tablet or bundled");
    }

    @Test
    public void testSharedInitialMetadataNotBeforeMetadataSwitchVersion() {
        PhysicalPartition partition = singleIndexPartition();
        // The partition predates the switch to bundling, so its version 1 is per-tablet even though
        // the table is bundling now.
        partition.setMetadataSwitchVersion(5L);
        Assertions.assertFalse(Utils.preferSharedInitialMetadata(lakeTable(true), partition,
                PhysicalPartition.PARTITION_INIT_VERSION));
    }

    /**
     * The regression guard. A rollup / schema-change shadow index keeps its own per-tablet version-1
     * metadata, and both alter jobs publish those tablets with base_version hardcoded to 1 and
     * enable_aggregate_publish set. Counting over ALL rather than VISIBLE is what keeps them out: a
     * shadow index is invisible to VISIBLE exactly while its tablets are reading version 1, so a
     * VISIBLE-based implementation would pass every other case here and hand the shadow tablets the
     * base index's metadata.
     */
    @Test
    public void testSharedInitialMetadataExcludesPartitionWithShadowIndex() {
        PhysicalPartition partition = singleIndexPartition();
        partition.createRollupIndex(
                new MaterializedIndex(2000L, 2000L, MaterializedIndex.IndexState.SHADOW, 0L));

        Assertions.assertEquals(1, partition.getLatestMaterializedIndices(
                MaterializedIndex.IndexExtState.VISIBLE).size(), "the shadow index is invisible to VISIBLE");
        Assertions.assertEquals(2, partition.getLatestMaterializedIndices(
                MaterializedIndex.IndexExtState.ALL).size());
        Assertions.assertFalse(Utils.preferSharedInitialMetadata(lakeTable(true), partition,
                PhysicalPartition.PARTITION_INIT_VERSION),
                "a shadow index in the same storage path must disable the hint");
    }

    @Test
    public void testSharedInitialMetadataExcludesPartitionWithRollupIndex() {
        PhysicalPartition partition = singleIndexPartition();
        partition.createRollupIndex(new MaterializedIndex(3000L, 3000L, MaterializedIndex.IndexState.NORMAL, 0L));

        Assertions.assertFalse(Utils.preferSharedInitialMetadata(lakeTable(true), partition,
                PhysicalPartition.PARTITION_INIT_VERSION),
                "DDL never writes the shared object for a multi-index partition");
    }

    @Test
    public void testSharedInitialMetadataNullSafe() {
        Assertions.assertFalse(Utils.preferSharedInitialMetadata(null, singleIndexPartition(), 1L));
        Assertions.assertFalse(Utils.preferSharedInitialMetadata(lakeTable(true), null, 1L));
    }

    // Both halves of the publish version timeout have to follow the config: PublishVersionRequest.timeoutMs
    // is the deadline the compute node applies to the publish task, and the brpc once-talk timeout is how
    // long FE waits for the answer. Raising only the former would make FE give up while the CN still
    // publishes, so each path is pinned on both.
    @Test
    public void testPublishVersionTimeoutFollowsConfig() throws Exception {
        ComputeNode node = new ComputeNode(1001L, "127.0.0.1", 9040);
        node.setBrpcPort(9050);
        PublishTabletsInfo tabletsInfo = new PublishTabletsInfo();
        tabletsInfo.addTabletId(101L);
        mockSingleNodePublish(node, tabletsInfo);

        List<PublishVersionRequest> sentRequests = new ArrayList<>();
        AtomicLong talkTimeoutAtSend = new AtomicLong();
        new MockUp<LakeServiceWithMetrics>() {
            @Mock
            public Future<PublishVersionResponse> publishVersion(PublishVersionRequest request) {
                sentRequests.add(request);
                talkTimeoutAtSend.set(TalkTimeoutController.getTalkTimeout());
                return CompletableFuture.completedFuture(new PublishVersionResponse());
            }
        };

        int savedTimeoutMs = Config.lake_publish_version_timeout_ms;
        Config.lake_publish_version_timeout_ms = 12345;
        try {
            Utils.publishVersionBatch(Lists.newArrayList(), Lists.newArrayList(new TxnInfoPB()), 1L, 2L,
                    null, null, WarehouseManager.DEFAULT_RESOURCE, null, null);
        } finally {
            Config.lake_publish_version_timeout_ms = savedTimeoutMs;
        }

        Assertions.assertEquals(1, sentRequests.size());
        Assertions.assertEquals(12345L, (long) sentRequests.get(0).getTimeoutMs());
        Assertions.assertEquals(12345L, talkTimeoutAtSend.get());
    }

    @Test
    public void testAggregatePublishVersionTimeoutFollowsConfig() throws Exception {
        ComputeNode node = new ComputeNode(1002L, "127.0.0.1", 9040);
        node.setBrpcPort(9050);
        PublishTabletsInfo tabletsInfo = new PublishTabletsInfo();
        tabletsInfo.addTabletId(202L);
        mockSingleNodePublish(node, tabletsInfo);

        new MockUp<LakeAggregator>() {
            @Mock
            public ComputeNode chooseAggregatorNode(ComputeResource computeResource,
                                                    Collection<ComputeNode> candidateNodes) {
                return node;
            }
        };

        List<AggregatePublishVersionRequest> sentRequests = new ArrayList<>();
        AtomicLong talkTimeoutAtSend = new AtomicLong();
        new MockUp<LakeServiceWithMetrics>() {
            @Mock
            public Future<PublishVersionResponse> aggregatePublishVersion(AggregatePublishVersionRequest request) {
                sentRequests.add(request);
                talkTimeoutAtSend.set(TalkTimeoutController.getTalkTimeout());
                PublishVersionResponse response = new PublishVersionResponse();
                response.status = new StatusPB();
                response.status.statusCode = 0;
                return CompletableFuture.completedFuture(response);
            }
        };

        int savedTimeoutMs = Config.lake_publish_version_timeout_ms;
        Config.lake_publish_version_timeout_ms = 23456;
        try {
            Utils.aggregatePublishVersion(Lists.newArrayList(), Lists.newArrayList(new TxnInfoPB()), 1L, 2L,
                    null, null, null, WarehouseManager.DEFAULT_RESOURCE, null, null);
        } finally {
            Config.lake_publish_version_timeout_ms = savedTimeoutMs;
        }

        Assertions.assertEquals(1, sentRequests.size());
        Assertions.assertEquals(1, sentRequests.get(0).getPublishReqs().size());
        Assertions.assertEquals(23456L, (long) sentRequests.get(0).getPublishReqs().get(0).getTimeoutMs());
        Assertions.assertEquals(23456L, talkTimeoutAtSend.get());
    }

<<<<<<< HEAD
=======
    @Test
    public void testRetryPublishRetainsPropertiesOnDirectAndAggregateRequests() throws Exception {
        ComputeNode node = new ComputeNode(1003L, "127.0.0.1", 9040);
        node.setBrpcPort(9050);
        PublishTabletsInfo tabletsInfo = new PublishTabletsInfo();
        tabletsInfo.addTabletId(101L);
        mockSingleNodePublish(node, tabletsInfo);
        new MockUp<LakeAggregator>() {
            @Mock
            public ComputeNode chooseAggregatorNode(ComputeResource computeResource,
                                                    Collection<ComputeNode> candidateNodes) {
                return node;
            }
        };
        List<PublishVersionRequest> requests = new ArrayList<>();
        new MockUp<LakeServiceWithMetrics>() {
            @Mock
            public Future<PublishVersionResponse> publishVersion(PublishVersionRequest request) {
                requests.add(request);
                return response();
            }

            @Mock
            public Future<PublishVersionResponse> aggregatePublishVersion(AggregatePublishVersionRequest request) {
                requests.addAll(request.getPublishReqs());
                return response();
            }

            private Future<PublishVersionResponse> response() {
                PublishVersionResponse response = new PublishVersionResponse();
                response.status = new StatusPB();
                response.status.statusCode = 0;
                return CompletableFuture.completedFuture(response);
            }
        };
        PublishProperty property = new PublishProperty(42L, Map.of("pk_index_memtable_max_count", "4"));
        for (boolean aggregate : List.of(false, true)) {
            Utils.publishVersion(Lists.newArrayList(), new TxnInfoPB(), 1L, 2L, null,
                    null, WarehouseManager.DEFAULT_RESOURCE, null, aggregate, null, true, property, true);
            // Alter jobs use the simplified overload; it must retain the same property and retry flag.
            Utils.publishVersion(Lists.newArrayList(), new TxnInfoPB(), 1L, 2L,
                    WarehouseManager.DEFAULT_RESOURCE, aggregate, property, true);
        }
        Assertions.assertEquals(4, requests.size());
        for (PublishVersionRequest request : requests) {
            Assertions.assertEquals(Boolean.TRUE, request.isRetryPublish);
            Assertions.assertEquals(42L, request.publishProperty.revision.longValue());
            Assertions.assertEquals(Map.of("pk_index_memtable_max_count", "4"), request.publishProperty.properties);
        }
    }

    // A publish carries the enable_tablet_write_log property of the table its tablets belong to, on the direct path and
    // on every sub-request of an aggregate publish, so that the CN records the primary key index sstables the publish
    // flushes whatever its own config says. A tablet whose table cannot be found sends false.
    @Test
    public void testPublishCarriesEnableTabletWriteLogOfTable() throws Exception {
        ComputeNode node = new ComputeNode(1004L, "127.0.0.1", 9040);
        node.setBrpcPort(9050);
        PublishTabletsInfo tabletsInfo = new PublishTabletsInfo();
        tabletsInfo.addTabletId(101L);

        // Tablet 101 belongs to a table that set the property; tablet 102 is not in the inverted index.
        TabletInvertedIndex invertedIndex = new TabletInvertedIndex();
        invertedIndex.addTablet(101L, new TabletMeta(10L, 20L, 30L, 40L, TStorageMedium.HDD, true));
        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.when(table.enableTabletWriteLog()).thenReturn(true);
        LocalMetastore localMetastore = Mockito.mock(LocalMetastore.class);
        Mockito.when(localMetastore.getTable(10L, 20L)).thenReturn(table);

        new MockUp<DnsCache>() {
            @Mock
            public String tryLookup(String hostname) {
                return hostname;
            }
        };
        new MockUp<GlobalStateMgr>() {
            @Mock
            public WarehouseManager getWarehouseMgr() {
                return new WarehouseManager();
            }

            @Mock
            public TabletInvertedIndex getTabletInvertedIndex() {
                return invertedIndex;
            }

            @Mock
            public LocalMetastore getLocalMetastore() {
                return localMetastore;
            }
        };
        new MockUp<WarehouseManager>() {
            @Mock
            public boolean isResourceAvailable(ComputeResource computeResource) {
                return true;
            }
        };
        new MockUp<Utils>() {
            @Mock
            public Map<ComputeNode, PublishTabletsInfo> processTablets(List<Tablet> tablets,
                                                                      ComputeResource computeResource,
                                                                      WarehouseManager warehouseManager,
                                                                      List<Long> rebuildPindexTabletIds,
                                                                      long baseVersion, long newVersion) {
                return Collections.singletonMap(node, tabletsInfo);
            }
        };
        new MockUp<BrpcProxy>() {
            @Mock
            public LakeService getLakeService(String host, int port) {
                return new LakeServiceWithMetrics(null);
            }
        };
        new MockUp<LakeAggregator>() {
            @Mock
            public ComputeNode chooseAggregatorNode(ComputeResource computeResource,
                                                    Collection<ComputeNode> candidateNodes) {
                return node;
            }
        };
        List<PublishVersionRequest> requests = new ArrayList<>();
        new MockUp<LakeServiceWithMetrics>() {
            @Mock
            public Future<PublishVersionResponse> publishVersion(PublishVersionRequest request) {
                requests.add(request);
                return response();
            }

            @Mock
            public Future<PublishVersionResponse> aggregatePublishVersion(AggregatePublishVersionRequest request) {
                requests.addAll(request.getPublishReqs());
                return response();
            }

            private Future<PublishVersionResponse> response() {
                PublishVersionResponse response = new PublishVersionResponse();
                response.status = new StatusPB();
                response.status.statusCode = 0;
                return CompletableFuture.completedFuture(response);
            }
        };

        for (boolean aggregate : List.of(false, true)) {
            Utils.publishVersion(Lists.<Tablet>newArrayList(new LakeTablet(101L)), new TxnInfoPB(), 1L, 2L,
                    WarehouseManager.DEFAULT_RESOURCE, aggregate, PublishProperty.NEVER_SET, false);
            Utils.publishVersion(Lists.<Tablet>newArrayList(new LakeTablet(102L)), new TxnInfoPB(), 1L, 2L,
                    WarehouseManager.DEFAULT_RESOURCE, aggregate, PublishProperty.NEVER_SET, false);
        }
        Assertions.assertEquals(4, requests.size());
        Assertions.assertEquals(Boolean.TRUE, requests.get(0).enableTabletWriteLog);
        Assertions.assertEquals(Boolean.FALSE, requests.get(1).enableTabletWriteLog);
        Assertions.assertEquals(Boolean.TRUE, requests.get(2).enableTabletWriteLog);
        Assertions.assertEquals(Boolean.FALSE, requests.get(3).enableTabletWriteLog);
    }

>>>>>>> 54b6f6c860a... [Enhancement][RB-2332] Support enabling the tablet write log per table (#72583)
    private void mockSingleNodePublish(ComputeNode node, PublishTabletsInfo tabletsInfo) {
        new MockUp<DnsCache>() {
            @Mock
            public String tryLookup(String hostname) {
                return hostname;
            }
        };

        new MockUp<GlobalStateMgr>() {
            @Mock
            public WarehouseManager getWarehouseMgr() {
                return new WarehouseManager();
            }
        };

        new MockUp<WarehouseManager>() {
            @Mock
            public boolean isResourceAvailable(ComputeResource computeResource) {
                return true;
            }
        };

        new MockUp<Utils>() {
            @Mock
            public Map<ComputeNode, PublishTabletsInfo> processTablets(List<Tablet> tablets,
                                                                      ComputeResource computeResource,
                                                                      WarehouseManager warehouseManager,
                                                                      List<Long> rebuildPindexTabletIds,
                                                                      long baseVersion, long newVersion)
                    throws NoAliveBackendException {
                return Collections.singletonMap(node, tabletsInfo);
            }
        };

        new MockUp<BrpcProxy>() {
            @Mock
            public LakeService getLakeService(String host, int port) {
                return new LakeServiceWithMetrics(null);
            }
        };
    }
}
