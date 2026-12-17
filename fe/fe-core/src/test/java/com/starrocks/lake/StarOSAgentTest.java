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

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.staros.client.StarClient;
import com.staros.client.StarClientException;
import com.staros.proto.CreateShardGroupInfo;
import com.staros.proto.CreateShardInfo;
import com.staros.proto.FileCacheInfo;
import com.staros.proto.FilePathInfo;
import com.staros.proto.FileStoreInfo;
import com.staros.proto.FileStoreType;
import com.staros.proto.PlacementPolicy;
import com.staros.proto.PlacementPreference;
import com.staros.proto.PlacementRelationship;
import com.staros.proto.ReplicaInfo;
import com.staros.proto.ReplicaRole;
import com.staros.proto.ReplicationType;
import com.staros.proto.S3FileStoreInfo;
import com.staros.proto.ServiceInfo;
import com.staros.proto.ShardGroupInfo;
import com.staros.proto.ShardInfo;
import com.staros.proto.StarStatus;
import com.staros.proto.StatusCode;
import com.staros.proto.UpdateShardGroupInfo;
import com.staros.proto.UpdateShardInfo;
import com.staros.proto.WarmupLevel;
import com.staros.proto.WorkerDrainStatus;
import com.staros.proto.WorkerGroupDetailInfo;
import com.staros.proto.WorkerGroupSpec;
import com.staros.proto.WorkerInfo;
import com.staros.proto.WorkerState;
import com.staros.util.Constant;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.Partition;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ExceptionChecker;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.WarehouseManager;
import com.starrocks.system.SystemInfoService;
import mockit.Delegate;
import mockit.Expectations;
import mockit.Mock;
import mockit.MockUp;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class StarOSAgentTest {
    private static final String SERVICE_NAME = "starrocks";

    private StarOSAgent starosAgent;
    private StarClient client;
    private int savedGetShardInfoBatchSize;

    @BeforeEach
    public void setUp() throws Exception {
        starosAgent = new StarOSAgent();
        client = starosAgent.initForTest();
        Config.cloud_native_storage_type = "S3";
        savedGetShardInfoBatchSize = Config.star_client_get_shard_info_batch_size;
    }

    @AfterEach
    public void tearDown() {
        Config.star_client_get_shard_info_batch_size = savedGetShardInfoBatchSize;
        if (client != null) {
            client.stop();
        }
    }

    @Test
    public void testRegisterAndBootstrapService() throws StarClientException {
        String expectedServiceId = "expected_service_id";
        new Expectations(client) {
            {
                client.registerService(SERVICE_NAME);
                result = null;
                client.bootstrapService("starrocks", SERVICE_NAME);
                result = expectedServiceId;
            }
        };

        starosAgent.registerAndBootstrapService();
        Assertions.assertEquals(expectedServiceId, Deencapsulation.getField(starosAgent, "serviceId"));
    }

    @Test
    public void testRegisterServiceException() throws StarClientException {
        String expectedServiceId = "expected_service_id";
        new Expectations(client) {
            {
                client.registerService(SERVICE_NAME);
                result = new StarClientException(StatusCode.ALREADY_EXIST, "service already exists!");
                client.bootstrapService("starrocks", SERVICE_NAME);
                result = expectedServiceId;
            }
        };

        starosAgent.registerAndBootstrapService();
        Assertions.assertEquals(expectedServiceId, Deencapsulation.getField(starosAgent, "serviceId"));
    }

    @Test
    public void testBootstrapServiceException() throws StarClientException {
        String expectedServiceId = "bootstrap_service_id";
        ServiceInfo serviceInfo = ServiceInfo.newBuilder().setServiceId(expectedServiceId).build();
        new Expectations(client) {
            {
                client.registerService("starrocks");
                result = null;
                client.bootstrapService("starrocks", SERVICE_NAME);
                result = new StarClientException(StatusCode.ALREADY_EXIST, "service already exists!");
                client.getServiceInfoByName(SERVICE_NAME);
                result = serviceInfo;
            }
        };

        starosAgent.registerAndBootstrapService();
        Assertions.assertEquals(expectedServiceId, Deencapsulation.getField(starosAgent, "serviceId"));
    }

    @Test
    public void testGetServiceId() throws StarClientException {
        String expectedServiceId = "get_expected_service_id";
        ServiceInfo serviceInfo = ServiceInfo.newBuilder().setServiceId(expectedServiceId).build();
        new Expectations(client) {
            {
                client.getServiceInfoByName(SERVICE_NAME);
                result = serviceInfo;
            }
        };

        starosAgent.getServiceId();
        Assertions.assertEquals(expectedServiceId, Deencapsulation.getField(starosAgent, "serviceId"));
    }

    @Test
    public void testAllocateFilePath() throws StarClientException {
        long dbId = 1000;
        long tableId = 123;

        new Expectations(client) {
            {
                client.allocateFilePath("1", FileStoreType.S3, anyString);
                result = FilePathInfo.newBuilder().build();
                client.allocateFilePath("2", FileStoreType.S3, anyString);
                result = new StarClientException(StatusCode.INVALID_ARGUMENT, "mocked exception");
            }
        };

        Deencapsulation.setField(starosAgent, "serviceId", "1");
        Config.cloud_native_storage_type = "s3";
        ExceptionChecker.expectThrowsNoException(() -> starosAgent.allocateFilePath(dbId, tableId));

        Config.cloud_native_storage_type = "ss";
        ExceptionChecker.expectThrowsWithMsg(DdlException.class, "Invalid cloud native storage type: ss",
                () -> starosAgent.allocateFilePath(dbId, tableId));

        Config.cloud_native_storage_type = "s3";
        Deencapsulation.setField(starosAgent, "serviceId", "2");
        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "Failed to allocate file path from StarMgr, error: INVALID_ARGUMENT:mocked exception",
                () -> starosAgent.allocateFilePath(dbId, tableId));

        new Expectations(client) {
            {
                client.allocateFilePath("1", "test-fskey", anyString);
                result = FilePathInfo.newBuilder().build();
                client.allocateFilePath("2", "test-fskey", anyString);
                result = new StarClientException(StatusCode.INVALID_ARGUMENT, "mocked exception");
            }
        };
        Config.cloud_native_storage_type = "s3";
        Deencapsulation.setField(starosAgent, "serviceId", "1");
        ExceptionChecker.expectThrowsNoException(() -> starosAgent.allocateFilePath("test-fskey", dbId, tableId));

        Deencapsulation.setField(starosAgent, "serviceId", "2");
        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "Failed to allocate file path from StarMgr, error: INVALID_ARGUMENT:mocked exception",
                () -> starosAgent.allocateFilePath("test-fskey", dbId, tableId));
    }

    @Test
    public void testAllocateFilePathWithRootDir() throws StarClientException {
        String serviceId = "1";
        String storageVolumeId = "test-sv-1";
        String rootDir = "/tmp/test-root";

        Deencapsulation.setField(starosAgent, "serviceId", serviceId);
        new Expectations(client) {
            {
                client.allocateFilePath(serviceId, storageVolumeId, "", rootDir);
                result = FilePathInfo.newBuilder().build();
            }
        };

        ExceptionChecker.expectThrowsNoException(() -> starosAgent.allocateFilePath(storageVolumeId, rootDir));

        new Expectations(client) {
            {
                client.allocateFilePath(serviceId, storageVolumeId, "", rootDir);
                result = new StarClientException(StatusCode.INVALID_ARGUMENT, "mocked exception");
            }
        };

        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "Failed to allocate file path from StarMgr, error: INVALID_ARGUMENT:mocked exception",
                () -> starosAgent.allocateFilePath(storageVolumeId, rootDir));
    }

    @Test
    public void testAddAndRemoveWorker() throws StarClientException {
        long expectedWorkerId = 10;
        new Expectations(client) {
            {
                client.addWorker("1", "127.0.0.1:8090", StarOSAgent.DEFAULT_WORKER_GROUP_ID);
                result = expectedWorkerId;
                client.removeWorker("1", expectedWorkerId, 0);
                result = null;
            }
        };

        String workerHost = "127.0.0.1:8090";
        Deencapsulation.setField(starosAgent, "serviceId", "1");
        starosAgent.addWorker(5, workerHost, 0);
        Assertions.assertEquals(expectedWorkerId, starosAgent.getWorkerId(workerHost));

        ExceptionChecker.expectThrowsNoException(
                () -> starosAgent.removeWorker(workerHost, StarOSAgent.DEFAULT_WORKER_GROUP_ID));
        Assertions.assertEquals(-1, starosAgent.getWorkerIdByNodeId(5));
    }

    @Test
    public void testAddWillRemovePreviousWorker() throws StarClientException {
        final String workerHost = "127.0.0.1:8090";
        final long workerId1 = 10;
        final long workerId2 = 11;
        new Expectations(client) {
            {
                client.addWorker("1", workerHost, 0);
                result = workerId1;
            }
        };

        long backendId = 5;
        Deencapsulation.setField(starosAgent, "serviceId", "1");
        starosAgent.addWorker(backendId, workerHost, 0);
        Assertions.assertEquals(workerId1, starosAgent.getWorkerIdByNodeId(backendId));

        final String workerHost2 = "127.0.0.1:8091";
        new Expectations(client) {
            {
                client.addWorker("1", workerHost2, StarOSAgent.DEFAULT_WORKER_GROUP_ID);
                result = workerId2;
                client.removeWorker("1", workerId1);
                result = null;
            }
        };
        starosAgent.addWorker(backendId, workerHost2, 0);
        Assertions.assertEquals(workerId2, starosAgent.getWorkerIdByNodeId(backendId));
    }

    @Test
    public void testAddWorkerException() throws StarClientException {
        long expectedWorkerId = 6;
        long nodeId = 5;
        WorkerInfo workerInfo = WorkerInfo.newBuilder().setWorkerId(expectedWorkerId).build();

        new Expectations(client) {
            {
                client.addWorker("1", "127.0.0.1:8090", StarOSAgent.DEFAULT_WORKER_GROUP_ID);
                result = new StarClientException(StatusCode.ALREADY_EXIST, "worker already exists");
                client.getWorkerInfo("1", "127.0.0.1:8090");
                result = workerInfo;
            }
        };

        String workerHost = "127.0.0.1:8090";
        Deencapsulation.setField(starosAgent, "serviceId", "1");
        starosAgent.addWorker(nodeId, workerHost, 0);
        Assertions.assertEquals(expectedWorkerId, starosAgent.getWorkerId(workerHost));
        Assertions.assertEquals(expectedWorkerId, starosAgent.getWorkerIdByNodeId(nodeId));

        new Expectations(client) {
            {
                client.addWorker("1", "127.0.0.1:8091", StarOSAgent.DEFAULT_WORKER_GROUP_ID);
                result = new StarClientException(StatusCode.ALREADY_EXIST, "worker already exists");
                client.getWorkerInfo("1", "127.0.0.1:8091");
                result = new StarClientException(StatusCode.GRPC, "network error");
            }
        };
        starosAgent.addWorker(10, "127.0.0.1:8091", 0);
        ExceptionChecker.expectThrows(NullPointerException.class,
                () -> starosAgent.getWorkerId("127.0.0.1:8091"));
    }

    @Test
    public void testRemoveWorkerException() throws StarClientException {
        new Expectations(client) {
            {
                client.getWorkerInfo("1", "127.0.0.1:8090");
                result = new StarClientException(StatusCode.GRPC, "network error");
            }
        };

        Deencapsulation.setField(starosAgent, "serviceId", "1");
        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "Failed to get worker id from starMgr.",
                () -> starosAgent.removeWorker("127.0.0.1:8090", StarOSAgent.DEFAULT_WORKER_GROUP_ID));

        WorkerInfo workerInfo = WorkerInfo.newBuilder().setWorkerId(10L).build();
        new Expectations(client) {
            {
                client.getWorkerInfo("1", "127.0.0.1:8090");
                result = workerInfo;
                client.removeWorker("1", 10, 0);
                result = new StarClientException(StatusCode.GRPC, "network error");
            }
        };

        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "Failed to remove worker.",
                () -> starosAgent.removeWorker("127.0.0.1:8090", StarOSAgent.DEFAULT_WORKER_GROUP_ID));
    }

    @Test
    public void testCreateAndListShardGroup() throws StarClientException {
        AtomicLong counter = new AtomicLong(1024);
        ShardInfo shard1 = ShardInfo.newBuilder().setShardId(10L).build();
        ShardInfo shard2 = ShardInfo.newBuilder().setShardId(11L).build();
        List<ShardInfo> shards = Lists.newArrayList(shard1, shard2);

        long groupId = 333;
        ShardGroupInfo info = ShardGroupInfo.newBuilder().setGroupId(groupId).build();
        List<ShardGroupInfo> groups = new ArrayList<>(1);
        groups.add(info);

        new Expectations(client) {
            {
                client.createShard("1", (List<CreateShardInfo>) any, anyLong);
                result = shards;
                client.createShardGroup("1", (List<CreateShardGroupInfo>) any);
                result = groups;
                client.listShardGroup("1");
                result = groups;
            }
        };

        new MockUp<GlobalStateMgr>() {
            @Mock
            public long getNextId() {
                return counter.getAndAdd(10);
            }
        };

        Deencapsulation.setField(starosAgent, "serviceId", "1");
        // test create shard group
        ExceptionChecker.expectThrowsNoException(() -> starosAgent.createShardGroup(0, 0, 1, 1));
        // test create shards
        FilePathInfo pathInfo = FilePathInfo.newBuilder().build();
        FileCacheInfo cacheInfo = FileCacheInfo.newBuilder().build();

        ExceptionChecker.expectThrowsNoException(() -> {
            List<Long> shardIds = starosAgent.createShards(2, pathInfo, cacheInfo, 333, null, Collections.EMPTY_MAP,
                    WarehouseManager.DEFAULT_RESOURCE);
            Assertions.assertNotNull(shardIds);
            Assertions.assertEquals(Lists.newArrayList(10L, 11L), shardIds);

            // list shard group
            List<ShardGroupInfo> realGroupIds = starosAgent.listShardGroup();
            Assertions.assertEquals(1, realGroupIds.size());
            Assertions.assertEquals(groupId, realGroupIds.get(0).getGroupId());
        });
    }

    /**
     * Stubs client.createShard to record the CreateShardInfo payload the agent built, so a test can
     * assert per-shard group ids / placement preferences. The returned list is refilled on each call.
     */
    private List<CreateShardInfo> installCreateShardCapture() throws StarClientException {
        List<CreateShardInfo> captured = new ArrayList<>();
        new Expectations(client) {
            {
                client.createShard("1", (List<CreateShardInfo>) any);
                result = new Delegate<List<ShardInfo>>() {
                    @SuppressWarnings("unused")
                    List<ShardInfo> createShard(String sid, List<CreateShardInfo> infos) {
                        captured.clear();
                        captured.addAll(infos);
                        List<ShardInfo> out = new ArrayList<>(infos.size());
                        for (CreateShardInfo info : infos) {
                            out.add(ShardInfo.newBuilder().setShardId(info.getShardId()).build());
                        }
                        return out;
                    }
                };
            }
        };
        return captured;
    }

    @Test
    public void testCreateShardsForSplitSpreadDropsWithShardPin() throws Exception {
        // Capture the CreateShardInfo payload the agent builds for client.createShard so we can
        // assert the per-shard placement preferences for both spreadNewShards modes.
        List<CreateShardInfo> captured = installCreateShardCapture();
        Deencapsulation.setField(starosAgent, "serviceId", "1");

        FilePathInfo pathInfo = FilePathInfo.newBuilder().build();
        FileCacheInfo cacheInfo = FileCacheInfo.newBuilder().build();
        long spreadGroupId = 700L;
        long oldShardId = 11L;
        // Two new shards split out of the same old shard (the degenerate pre-split case).
        Map<Long, Long> newToOldShardId = new LinkedHashMap<>();
        newToOldShardId.put(101L, oldShardId);
        newToOldShardId.put(102L, oldShardId);
        Map<Long, List<Long>> newShardIdToGroupIds = new LinkedHashMap<>();
        newShardIdToGroupIds.put(101L, Lists.newArrayList(spreadGroupId));
        newShardIdToGroupIds.put(102L, Lists.newArrayList(spreadGroupId));

        // unpinPlacement = true (pre-split, or an ORDER BY != PK split of a small index): no
        // WITH_SHARD pin, so StarOS spreads the new shards;
        // the (SPREAD) group ids are still carried.
        starosAgent.createShardsForSplit(newToOldShardId, newShardIdToGroupIds, pathInfo, cacheInfo,
                Collections.emptyMap(), WarehouseManager.DEFAULT_RESOURCE, true);
        Assertions.assertEquals(2, captured.size());
        for (CreateShardInfo info : captured) {
            Assertions.assertTrue(info.getPlacementPreferencesList().isEmpty(),
                    "pre-split shard must not pin placement to the old shard");
            Assertions.assertEquals(Lists.newArrayList(spreadGroupId), info.getGroupIdsList());
        }

        // unpinPlacement = false (ordinary online split): the WITH_SHARD pin to the old shard is kept so the
        // split reuses the source worker's warm cache.
        starosAgent.createShardsForSplit(newToOldShardId, newShardIdToGroupIds, pathInfo, cacheInfo,
                Collections.emptyMap(), WarehouseManager.DEFAULT_RESOURCE, false);
        Assertions.assertEquals(2, captured.size());
        for (CreateShardInfo info : captured) {
            Assertions.assertEquals(1, info.getPlacementPreferencesList().size());
            PlacementPreference pref = info.getPlacementPreferences(0);
            Assertions.assertEquals(PlacementPolicy.PACK, pref.getPlacementPolicy());
            Assertions.assertEquals(PlacementRelationship.WITH_SHARD, pref.getPlacementRelationship());
            Assertions.assertEquals(oldShardId, pref.getRelationshipTargetId());
        }
    }

    /**
     * A merge creates one shard per resharding tablet, and each must carry ITS OWN group list --
     * the index SPREAD group plus the PACK shard group of the colocate range that shard's tablet
     * belongs to. The three shards below deliberately carry three DIFFERENT PACK groups: the
     * builder is reused across the loop, so without a per-iteration {@code clearGroupIds()} each
     * shard would accumulate every previous shard's PACK group and this test goes red.
     */
    @Test
    public void testCreateShardsForMergePerShardGroupIds() throws Exception {
        List<CreateShardInfo> captured = installCreateShardCapture();
        Deencapsulation.setField(starosAgent, "serviceId", "1");

        FilePathInfo pathInfo = FilePathInfo.newBuilder().build();
        FileCacheInfo cacheInfo = FileCacheInfo.newBuilder().build();
        long spreadGroupId = 700L;
        Map<Long, List<Long>> newToOldShardIds = new LinkedHashMap<>();
        newToOldShardIds.put(201L, Lists.newArrayList(11L, 12L));
        newToOldShardIds.put(202L, Lists.newArrayList(13L));
        newToOldShardIds.put(203L, Lists.newArrayList(14L));
        Map<Long, List<Long>> newShardIdToGroupIds = new LinkedHashMap<>();
        newShardIdToGroupIds.put(201L, Lists.newArrayList(spreadGroupId, 801L));
        newShardIdToGroupIds.put(202L, Lists.newArrayList(spreadGroupId, 802L));
        newShardIdToGroupIds.put(203L, Lists.newArrayList(spreadGroupId, 803L));

        starosAgent.createShardsForMerge(newToOldShardIds, newShardIdToGroupIds, pathInfo, cacheInfo,
                Collections.emptyMap(), WarehouseManager.DEFAULT_RESOURCE);

        Assertions.assertEquals(3, captured.size());
        for (CreateShardInfo info : captured) {
            Assertions.assertEquals(newShardIdToGroupIds.get(info.getShardId()), info.getGroupIdsList(),
                    "shard " + info.getShardId() + " must carry exactly its own group ids");
            // Every source shard of the merge is still pinned so the output reuses a warm cache.
            Assertions.assertEquals(newToOldShardIds.get(info.getShardId()).size(),
                    info.getPlacementPreferencesList().size());
            for (PlacementPreference pref : info.getPlacementPreferencesList()) {
                Assertions.assertEquals(PlacementPolicy.PACK, pref.getPlacementPolicy());
                Assertions.assertEquals(PlacementRelationship.WITH_SHARD, pref.getPlacementRelationship());
            }
        }
    }

    /**
     * A new shard with no group assignment is refused rather than silently created group-less.
     * The guard sits inside the method's existing catch-all, so it surfaces as a DdlException --
     * same shape as createShardsForSplit -- which MergeTabletJob turns into a clean job abort.
     */
    @Test
    public void testCreateShardsForMergeRejectsMissingOrEmptyGroupIds() {
        Deencapsulation.setField(starosAgent, "serviceId", "1");
        FilePathInfo pathInfo = FilePathInfo.newBuilder().build();
        FileCacheInfo cacheInfo = FileCacheInfo.newBuilder().build();
        Map<Long, List<Long>> newToOldShardIds = new LinkedHashMap<>();
        newToOldShardIds.put(201L, Lists.newArrayList(11L));

        DdlException missing = Assertions.assertThrows(DdlException.class,
                () -> starosAgent.createShardsForMerge(newToOldShardIds, new LinkedHashMap<>(), pathInfo,
                        cacheInfo, Collections.emptyMap(), WarehouseManager.DEFAULT_RESOURCE),
                "a new shard with no group assignment must be rejected");
        Assertions.assertTrue(missing.getMessage().contains("Missing group ids for new shard 201"),
                "expected the missing-group-ids cause, got: " + missing.getMessage());

        Map<Long, List<Long>> emptyGroupIds = new LinkedHashMap<>();
        emptyGroupIds.put(201L, Lists.newArrayList());
        DdlException empty = Assertions.assertThrows(DdlException.class,
                () -> starosAgent.createShardsForMerge(newToOldShardIds, emptyGroupIds, pathInfo,
                        cacheInfo, Collections.emptyMap(), WarehouseManager.DEFAULT_RESOURCE),
                "a new shard with an empty group list must be rejected");
        Assertions.assertTrue(empty.getMessage().contains("Missing group ids for new shard 201"),
                "expected the missing-group-ids cause, got: " + empty.getMessage());
    }

    /**
     * Stubs both client.createShard overloads so that attempt {@code i} of a request fails with
     * {@code failures[i]} and the first attempt past the array succeeds. Every attempt's payload is
     * recorded; a test that issues several requests clears the list between them.
     */
    private List<List<CreateShardInfo>> installCreateShardAttempts(StatusCode... failures) {
        List<List<CreateShardInfo>> attempts = new ArrayList<>();
        new MockUp<StarClient>() {
            @Mock
            public List<ShardInfo> createShard(String serviceId, List<CreateShardInfo> createShardInfos)
                    throws StarClientException {
                return answerCreateShardAttempt(attempts, createShardInfos, failures);
            }

            @Mock
            public List<ShardInfo> createShard(String serviceId, List<CreateShardInfo> createShardInfos,
                                               long metaGroupId) throws StarClientException {
                return answerCreateShardAttempt(attempts, createShardInfos, failures);
            }
        };
        return attempts;
    }

    private static List<ShardInfo> answerCreateShardAttempt(List<List<CreateShardInfo>> attempts,
                                                            List<CreateShardInfo> createShardInfos,
                                                            StatusCode[] failures) throws StarClientException {
        attempts.add(new ArrayList<>(createShardInfos));
        int attempt = attempts.size() - 1;
        if (attempt < failures.length) {
            throw new StarClientException(failures[attempt], "attempt " + attempt + " failed");
        }
        List<ShardInfo> shardInfos = new ArrayList<>(createShardInfos.size());
        for (CreateShardInfo createShardInfo : createShardInfos) {
            shardInfos.add(ShardInfo.newBuilder().setShardId(createShardInfo.getShardId()).build());
        }
        return shardInfos;
    }

    private static void assertReplayedOnce(List<List<CreateShardInfo>> attempts, String caller) {
        Assertions.assertEquals(2, attempts.size(), caller + " must replay the request exactly once");
        Assertions.assertEquals(attempts.get(0), attempts.get(1), caller + " must replay the identical request");
    }

    /**
     * Create one split shard (new shard 101 out of old shard 11) through the agent.
     */
    private void createOneSplitShard() throws DdlException {
        Map<Long, Long> newToOldShardId = new LinkedHashMap<>();
        newToOldShardId.put(101L, 11L);
        Map<Long, List<Long>> newShardIdToGroupIds = new LinkedHashMap<>();
        newShardIdToGroupIds.put(101L, Lists.newArrayList(700L));
        starosAgent.createShardsForSplit(newToOldShardId, newShardIdToGroupIds, FilePathInfo.newBuilder().build(),
                FileCacheInfo.newBuilder().build(), Collections.emptyMap(), WarehouseManager.DEFAULT_RESOURCE,
                false);
    }

    /**
     * Every createShard caller replays the identical request once on a transport-level failure; see
     * StarOSAgent#createShardRetryOnTransportError for why that is safe.
     */
    @Test
    public void testCreateShardRetriesOnceOnTransportError() throws Exception {
        List<List<CreateShardInfo>> attempts = installCreateShardAttempts(StatusCode.GRPC);
        Deencapsulation.setField(starosAgent, "serviceId", "1");
        FilePathInfo pathInfo = FilePathInfo.newBuilder().build();
        FileCacheInfo cacheInfo = FileCacheInfo.newBuilder().build();

        createOneSplitShard();
        assertReplayedOnce(attempts, "split");

        attempts.clear();
        Map<Long, List<Long>> newToOldShardIds = new LinkedHashMap<>();
        newToOldShardIds.put(201L, Lists.newArrayList(11L, 12L));
        Map<Long, List<Long>> mergeGroupIds = new LinkedHashMap<>();
        mergeGroupIds.put(201L, Lists.newArrayList(700L));
        starosAgent.createShardsForMerge(newToOldShardIds, mergeGroupIds, pathInfo, cacheInfo,
                Collections.emptyMap(), WarehouseManager.DEFAULT_RESOURCE);
        assertReplayedOnce(attempts, "merge");

        attempts.clear();
        starosAgent.createShardWithVirtualTabletId(pathInfo, cacheInfo, 700L, Collections.emptyMap(), 301L,
                WarehouseManager.DEFAULT_RESOURCE);
        assertReplayedOnce(attempts, "virtual shard creation");
    }

    /**
     * createShards generates its shard ids itself, so the replay must reuse the ids of the first
     * attempt; fresh ids would create a second set of shards next to the ones StarMgr may have
     * committed.
     */
    @Test
    public void testCreateShardsRetryReusesShardIds() throws Exception {
        List<List<CreateShardInfo>> attempts = installCreateShardAttempts(StatusCode.GRPC);
        AtomicLong counter = new AtomicLong(1024);
        new MockUp<GlobalStateMgr>() {
            @Mock
            public long getNextId() {
                return counter.getAndAdd(10);
            }
        };
        Deencapsulation.setField(starosAgent, "serviceId", "1");

        List<Long> shardIds = starosAgent.createShards(2, FilePathInfo.newBuilder().build(),
                FileCacheInfo.newBuilder().build(), 333, null, Collections.emptyMap(),
                WarehouseManager.DEFAULT_RESOURCE);

        Assertions.assertEquals(Lists.newArrayList(1024L, 1034L), shardIds);
        assertReplayedOnce(attempts, "createShards");
    }

    @Test
    public void testCreateShardDoesNotRetryNonTransportError() throws Exception {
        List<List<CreateShardInfo>> attempts = installCreateShardAttempts(StatusCode.INVALID_ARGUMENT);
        Deencapsulation.setField(starosAgent, "serviceId", "1");

        ExceptionChecker.expectThrowsWithMsg(DdlException.class, "attempt 0 failed", this::createOneSplitShard);
        Assertions.assertEquals(1, attempts.size(), "a definite StarMgr answer must not be retried");
    }

    @Test
    public void testCreateShardReportsBothErrorsWhenRetryFails() throws Exception {
        List<List<CreateShardInfo>> attempts = installCreateShardAttempts(StatusCode.GRPC, StatusCode.GRPC);
        Deencapsulation.setField(starosAgent, "serviceId", "1");

        DdlException exception =
                ExceptionChecker.expectThrowsWithMsg(DdlException.class, "attempt 0 failed", this::createOneSplitShard);
        assertReplayedOnce(attempts, "split");
        Assertions.assertTrue(exception.getMessage().contains("attempt 1 failed"), exception.getMessage());
        Assertions.assertTrue(exception.getMessage().contains("outcome of the first attempt is unknown"),
                exception.getMessage());
    }

    /**
     * The replay would still send the request even though the caller has been asked to stop, so an
     * interrupted thread gets the first failure instead.
     */
    @Test
    public void testCreateShardDoesNotReplayOnInterruptedThread() {
        List<List<CreateShardInfo>> attempts = installCreateShardAttempts(StatusCode.GRPC);
        Deencapsulation.setField(starosAgent, "serviceId", "1");

        Thread.currentThread().interrupt();
        try {
            ExceptionChecker.expectThrowsWithMsg(DdlException.class, "attempt 0 failed", this::createOneSplitShard);
        } finally {
            Thread.interrupted();
        }
        Assertions.assertEquals(1, attempts.size(), "an interrupted caller must not start another request");
    }

    /**
     * StarMgr assigns a fresh id to an entry that carries none, so replaying such a request would create a
     * second shard; it gets the first failure instead.
     */
    @Test
    public void testCreateShardDoesNotReplayEntryWithoutShardId() {
        List<List<CreateShardInfo>> attempts = installCreateShardAttempts(StatusCode.GRPC);
        Deencapsulation.setField(starosAgent, "serviceId", "1");
        Map<Long, Long> newToOldShardId = new LinkedHashMap<>();
        newToOldShardId.put(101L, 11L);
        newToOldShardId.put(Constant.DEFAULT_ID, 12L);
        Map<Long, List<Long>> newShardIdToGroupIds = new LinkedHashMap<>();
        newShardIdToGroupIds.put(101L, Lists.newArrayList(700L));
        newShardIdToGroupIds.put(Constant.DEFAULT_ID, Lists.newArrayList(700L));

        ExceptionChecker.expectThrowsWithMsg(DdlException.class, "attempt 0 failed",
                () -> starosAgent.createShardsForSplit(newToOldShardId, newShardIdToGroupIds,
                        FilePathInfo.newBuilder().build(), FileCacheInfo.newBuilder().build(),
                        Collections.emptyMap(), WarehouseManager.DEFAULT_RESOURCE, false));
        Assertions.assertEquals(1, attempts.size(), "a request with an id-less entry must not be replayed");
    }

    @Test
    public void testClearPlacementPreference() throws StarClientException, DdlException {
        List<List<Long>> captured = new ArrayList<>();
        AtomicInteger calls = new AtomicInteger();
        new Expectations(client) {
            {
                client.clearPlacementPreference("1", (List<List<Long>>) any);
                result = new Delegate<Void>() {
                    @SuppressWarnings("unused")
                    void clearPlacementPreference(String sid, List<List<Long>> preferenceMembers) {
                        // Capture only; assert outside the mock so a binding failure cannot hide a
                        // failed assertion.
                        calls.incrementAndGet();
                        captured.clear();
                        captured.addAll(preferenceMembers);
                    }
                };
                minTimes = 0;
            }
        };
        Deencapsulation.setField(starosAgent, "serviceId", "1");

        starosAgent.clearPlacementPreference(List.of(List.of(10L, 11L)));
        Assertions.assertEquals(1, calls.get());
        Assertions.assertEquals(List.of(List.of(10L, 11L)), captured);

        // Nothing to clear must short-circuit before the RPC.
        starosAgent.clearPlacementPreference(List.of());
        Assertions.assertEquals(1, calls.get(), "an empty request must not issue an RPC");
    }

    @Test
    public void testClearPlacementPreferenceWrapsStarClientException() throws StarClientException {
        new Expectations(client) {
            {
                client.clearPlacementPreference("1", (List<List<Long>>) any);
                result = new StarClientException(StatusCode.INVALID_ARGUMENT, "mocked exception");
            }
        };
        Deencapsulation.setField(starosAgent, "serviceId", "1");

        DdlException thrown = Assertions.assertThrows(DdlException.class,
                () -> starosAgent.clearPlacementPreference(List.of(List.of(10L, 11L))));
        Assertions.assertTrue(thrown.getMessage().contains("mocked exception"),
                "expected the cause message, got: " + thrown.getMessage());
    }

    @Test
    void testListShardGroupExcepted() throws StarClientException {
        new Expectations(client) {
            {
                client.listShardGroup("1");
                result = new StarClientException(StatusCode.INTERNAL, "Mocked error");
            }
        };
        Deencapsulation.setField(starosAgent, "serviceId", "1");
        Assertions.assertThrows(DdlException.class, () -> starosAgent.listShardGroup());
    }

    @Test
    void testListShardGroupPagination() {
        long groupId = 3333;
        ShardGroupInfo info = ShardGroupInfo.newBuilder().setGroupId(groupId).build();
        List<ShardGroupInfo> groups = Collections.singletonList(info);

        // NOTE: jmockit Expectation can't mock interfaces returning `Pair` type, throwing error: java.util.Map$Entry is not mockable.
        // This is a workaround to mock the `listShardGroup` method of `StarClient`.
        new MockUp<StarClient>() {
            int invokeCount = 0;

            @Mock
            public Pair<List<ShardGroupInfo>, Long> listShardGroup(String serviceId, long startGroupId)
                    throws StarClientException {
                Assertions.assertEquals("1", serviceId);
                Assertions.assertEquals(0L, startGroupId);

                ++invokeCount;
                if (invokeCount == 1) { // first invocation
                    return Pair.of(groups, 33330L);
                } else { // remain invocations
                    throw new StarClientException(StatusCode.INTERNAL, "mocked exception");
                }
            }
        };

        Deencapsulation.setField(starosAgent, "serviceId", "1");
        ExceptionChecker.expectThrowsNoException(() -> {
            StarOSAgent.ListShardGroupResult realGroupIds = starosAgent.listShardGroup(0L);
            Assertions.assertEquals(1, realGroupIds.shardGroupInfos().size());
            Assertions.assertEquals(groupId, realGroupIds.shardGroupInfos().get(0).getGroupId());
            Assertions.assertEquals(33330L, realGroupIds.nextShardGroupId());
        });

        // second call should throw exception
        Assertions.assertThrows(DdlException.class, () -> starosAgent.listShardGroup(0L));
    }

    @Test
    public void testDeleteShardGroup() throws StarClientException {
        new Expectations(client) {
            {
                client.deleteShardGroup("1", Lists.newArrayList(1L, 2L), true);
                result = null;
            }
        };
        Deencapsulation.setField(starosAgent, "serviceId", "1");
        // test delete shard group
        ExceptionChecker.expectThrowsNoException(() -> starosAgent.deleteShardGroup(Lists.newArrayList(1L, 2L)));
    }

    @Test
    public void testReassignShardGroups() throws StarClientException {
        UpdateShardInfo expected = UpdateShardInfo.newBuilder()
                .setShardId(100L)
                .addAllAddGroupIds(Lists.newArrayList(2L))
                .addAllRemoveGroupIds(Lists.newArrayList(1L))
                .build();
        new Expectations(client) {
            {
                client.updateShard("1", Lists.newArrayList(expected));
                result = null;
            }
        };
        Deencapsulation.setField(starosAgent, "serviceId", "1");
        ExceptionChecker.expectThrowsNoException(() ->
                starosAgent.reassignShardGroups(100L, Lists.newArrayList(2L), Lists.newArrayList(1L)));
    }

    @Test
    public void testReassignShardGroupsNoOpWhenDeltaEmpty() throws StarClientException {
        new Expectations(client) {
            {
                client.updateShard(anyString, (List<UpdateShardInfo>) any);
                times = 0;
            }
        };
        Deencapsulation.setField(starosAgent, "serviceId", "1");
        ExceptionChecker.expectThrowsNoException(() ->
                starosAgent.reassignShardGroups(100L, Lists.newArrayList(), Lists.newArrayList()));
    }

    @Test
    public void testReassignShardGroupsWrapsClientException() throws StarClientException {
        new Expectations(client) {
            {
                client.updateShard(anyString, (List<UpdateShardInfo>) any);
                result = new StarClientException(StatusCode.INVALID_ARGUMENT, "mocked failure");
            }
        };
        Deencapsulation.setField(starosAgent, "serviceId", "1");
        Assertions.assertThrows(DdlException.class, () ->
                starosAgent.reassignShardGroups(100L, Lists.newArrayList(2L), Lists.newArrayList(1L)));
    }

    @Test
    public void testQueryShardGroupStable() throws StarClientException {
        List<Long> shardGroupIds = Lists.newArrayList(10L, 20L);
        new Expectations(client) {
            {
                client.queryShardGroupStable("1", shardGroupIds, StarOSAgent.DEFAULT_WORKER_GROUP_ID);
                result = Lists.newArrayList(true, false);
            }
        };
        Deencapsulation.setField(starosAgent, "serviceId", "1");
        List<Boolean> stable =
                starosAgent.queryShardGroupStable(shardGroupIds, StarOSAgent.DEFAULT_WORKER_GROUP_ID);
        Assertions.assertEquals(Lists.newArrayList(true, false), stable);
    }

    @Test
    public void testQueryShardGroupStableThrows() throws StarClientException {
        List<Long> shardGroupIds = Lists.newArrayList(10L);
        new Expectations(client) {
            {
                client.queryShardGroupStable("1", shardGroupIds, StarOSAgent.DEFAULT_WORKER_GROUP_ID);
                result = new StarClientException(StatusCode.INVALID_ARGUMENT, "non-PACK group");
            }
        };
        Deencapsulation.setField(starosAgent, "serviceId", "1");
        Assertions.assertThrows(StarClientException.class,
                () -> starosAgent.queryShardGroupStable(shardGroupIds, StarOSAgent.DEFAULT_WORKER_GROUP_ID));
    }

    @Test
    public void testGetBackendByShard() throws StarClientException {
        ReplicaInfo replica1 = ReplicaInfo.newBuilder()
                .setReplicaRole(ReplicaRole.PRIMARY)
                .setWorkerInfo(WorkerInfo.newBuilder().setWorkerId(1L).setWorkerState(WorkerState.ON).build())
                .build();
        ReplicaInfo replica2 = ReplicaInfo.newBuilder()
                .setReplicaRole(ReplicaRole.PRIMARY)
                .setWorkerInfo(WorkerInfo.newBuilder().setWorkerId(2L).setWorkerState(WorkerState.ON).build())
                .build();
        ReplicaInfo replica3 = ReplicaInfo.newBuilder()
                .setReplicaRole(ReplicaRole.PRIMARY)
                .setWorkerInfo(WorkerInfo.newBuilder().setWorkerId(3L).setWorkerState(WorkerState.OFF).build())
                .build();
        List<ReplicaInfo> replicas = Lists.newArrayList(replica1, replica2, replica3);

        ShardInfo shard = ShardInfo.newBuilder().setShardId(10L).addAllReplicaInfo(replicas).build();
        List<ShardInfo> shards = Lists.newArrayList(shard);

        new MockUp<SystemInfoService>() {
            @Mock
            public long getBackendIdWithStarletPort(String host, int starletPort) {
                return -1L;
            }

            @Mock
            public long getComputeNodeIdWithStarletPort(String host, int starletPort) {
                return -1L;
            }
        };

        new MockUp<WorkerInfo>() {
            @Mock
            public String getIpPort() {
                return "127.0.0.1:8090";
            }
        };

        new Expectations(client) {
            {
                client.getShardInfo("1", Lists.newArrayList(10L), StarOSAgent.DEFAULT_WORKER_GROUP_ID);
                result = shards;
            }
        };

        Deencapsulation.setField(starosAgent, "serviceId", "1");
        Map<Long, Long> workerToNode = Maps.newHashMap();
        Deencapsulation.setField(starosAgent, "workerToNode", workerToNode);

        ExceptionChecker.expectThrowsWithMsg(StarRocksException.class,
                "Failed to get primary backend. shard id: 10",
                () -> starosAgent.getPrimaryComputeNodeIdByShard(10L, StarOSAgent.DEFAULT_WORKER_GROUP_ID));
        ExceptionChecker.expectThrowsNoException(() -> Assertions.assertEquals(Lists.newArrayList(),
                starosAgent.getAllNodeIdsByShard(10L, StarOSAgent.DEFAULT_WORKER_GROUP_ID)));

        workerToNode.put(1L, 10001L);
        workerToNode.put(2L, 10002L);
        workerToNode.put(3L, 10003L);

        Deencapsulation.setField(starosAgent, "workerToNode", workerToNode);
        ExceptionChecker.expectThrowsNoException(() -> {
            Assertions.assertEquals(10001L, starosAgent.getPrimaryComputeNodeIdByShard(10L,
                    StarOSAgent.DEFAULT_WORKER_GROUP_ID));
            Assertions.assertEquals(Lists.newArrayList(10001L, 10002L, 10003L),
                    starosAgent.getAllNodeIdsByShard(10L, StarOSAgent.DEFAULT_WORKER_GROUP_ID));
        });
    }

    /**
     * Stubs client.getShardInfo to answer every shard with one replica on worker 1 (node 10001), except that the
     * calls whose 0-based index is in {@code failingCalls} fail. Records the shard ids of every call.
     */
    private List<List<Long>> installGetShardInfoBatches(Integer... failingCalls) {
        List<List<Long>> calls = new ArrayList<>();
        List<Integer> failing = Arrays.asList(failingCalls);
        new MockUp<StarClient>() {
            @Mock
            public List<ShardInfo> getShardInfo(String serviceId, List<Long> shardIds, long workerGroupId)
                    throws StarClientException {
                calls.add(new ArrayList<>(shardIds));
                if (failing.contains(calls.size() - 1)) {
                    throw new StarClientException(StatusCode.INTERNAL, "mocked error");
                }
                ReplicaInfo replica = ReplicaInfo.newBuilder()
                        .setReplicaRole(ReplicaRole.PRIMARY)
                        .setWorkerInfo(WorkerInfo.newBuilder().setWorkerId(1L).setWorkerState(WorkerState.ON).build())
                        .build();
                List<ShardInfo> shardInfos = new ArrayList<>();
                for (long shardId : shardIds) {
                    shardInfos.add(ShardInfo.newBuilder().setShardId(shardId).addReplicaInfo(replica).build());
                }
                return shardInfos;
            }
        };
        Deencapsulation.setField(starosAgent, "serviceId", "1");
        Map<Long, Long> workerToNode = Maps.newHashMap();
        workerToNode.put(1L, 10001L);
        Deencapsulation.setField(starosAgent, "workerToNode", workerToNode);
        return calls;
    }

    private static List<Long> shardIdRange(long from, long to) {
        List<Long> shardIds = new ArrayList<>();
        for (long shardId = from; shardId <= to; shardId++) {
            shardIds.add(shardId);
        }
        return shardIds;
    }

    @Test
    public void testGetAllNodeIdsByShardsInBatches() throws StarRocksException {
        Config.star_client_get_shard_info_batch_size = 3;
        List<List<Long>> calls = installGetShardInfoBatches();

        Map<Long, List<Long>> result =
                starosAgent.getAllNodeIdsByShards(shardIdRange(1, 8), StarOSAgent.DEFAULT_WORKER_GROUP_ID);
        Assertions.assertEquals(Lists.newArrayList(shardIdRange(1, 3), shardIdRange(4, 6), shardIdRange(7, 8)),
                calls);
        Assertions.assertEquals(shardIdRange(1, 8), result.keySet().stream().sorted().toList());
        result.values().forEach(nodeIds -> Assertions.assertEquals(List.of(10001L), nodeIds));

        // exactly one batch
        calls.clear();
        Assertions.assertEquals(3,
                starosAgent.getAllNodeIdsByShards(shardIdRange(1, 3), StarOSAgent.DEFAULT_WORKER_GROUP_ID).size());
        Assertions.assertEquals(List.of(shardIdRange(1, 3)), calls);

        // one more than a batch
        calls.clear();
        Assertions.assertEquals(4,
                starosAgent.getAllNodeIdsByShards(shardIdRange(1, 4), StarOSAgent.DEFAULT_WORKER_GROUP_ID).size());
        Assertions.assertEquals(List.of(shardIdRange(1, 3), List.of(4L)), calls);

        // less than a batch goes out as it is
        calls.clear();
        Assertions.assertEquals(2,
                starosAgent.getAllNodeIdsByShards(shardIdRange(1, 2), StarOSAgent.DEFAULT_WORKER_GROUP_ID).size());
        Assertions.assertEquals(List.of(shardIdRange(1, 2)), calls);

        // no shard, no call
        calls.clear();
        Assertions.assertTrue(
                starosAgent.getAllNodeIdsByShards(new ArrayList<>(), StarOSAgent.DEFAULT_WORKER_GROUP_ID).isEmpty());
        Assertions.assertTrue(calls.isEmpty());
    }

    @Test
    public void testGetAllNodeIdsByShardsNonPositiveBatchSize() throws StarRocksException {
        Config.star_client_get_shard_info_batch_size = 0;
        List<List<Long>> calls = installGetShardInfoBatches();

        Map<Long, List<Long>> result =
                starosAgent.getAllNodeIdsByShards(shardIdRange(1, 3), StarOSAgent.DEFAULT_WORKER_GROUP_ID);
        Assertions.assertEquals(List.of(List.of(1L), List.of(2L), List.of(3L)), calls);
        Assertions.assertEquals(3, result.size());
    }

    @Test
    public void testGetAllNodeIdsByShardsLaterBatchFails() throws StarRocksException {
        Config.star_client_get_shard_info_batch_size = 3;
        List<List<Long>> calls = installGetShardInfoBatches(1);

        // the shards of the first batch come back, and the batch after the failed one is not tried
        Map<Long, List<Long>> result =
                starosAgent.getAllNodeIdsByShards(shardIdRange(1, 8), StarOSAgent.DEFAULT_WORKER_GROUP_ID);
        Assertions.assertEquals(List.of(shardIdRange(1, 3), shardIdRange(4, 6)), calls);
        Assertions.assertEquals(shardIdRange(1, 3), result.keySet().stream().sorted().toList());
    }

    @Test
    public void testGetAllNodeIdsByShardsFirstBatchFails() {
        Config.star_client_get_shard_info_batch_size = 3;
        List<List<Long>> calls = installGetShardInfoBatches(0);

        ExceptionChecker.expectThrowsWithMsg(StarRocksException.class, "mocked error",
                () -> starosAgent.getAllNodeIdsByShards(shardIdRange(1, 8), StarOSAgent.DEFAULT_WORKER_GROUP_ID));
        Assertions.assertEquals(List.of(shardIdRange(1, 3)), calls);
    }

    @Test
    public void testRemoveWorkerFromMap() {
        String workerHost = "127.0.0.1:8090";
        Map<String, Long> mockWorkerToId = Maps.newHashMap();
        mockWorkerToId.put(workerHost, 5L);
        Deencapsulation.setField(starosAgent, "workerToId", mockWorkerToId);
        Assertions.assertEquals(5L, starosAgent.getWorkerId(workerHost));

        starosAgent.removeWorkerFromMap(5L, workerHost);
        ExceptionChecker.expectThrows(NullPointerException.class, () -> starosAgent.getWorkerId(workerHost));
    }

    private WorkerInfo newWorkerInfo(long workerId, String ipPort, int beHeartbeatPort, int bePort, int beHttpPort,
                                     int beBrpcPort, int tabletNum) {
        return WorkerInfo.newBuilder().setWorkerId(workerId).setIpPort(ipPort)
                .putWorkerProperties("be_heartbeat_port", String.valueOf(beHeartbeatPort))
                .putWorkerProperties("be_port", String.valueOf(bePort))
                .putWorkerProperties("be_http_port", String.valueOf(beHttpPort))
                .putWorkerProperties("be_brpc_port", String.valueOf(beBrpcPort))
                .setTabletNum(tabletNum)
                .build();
    }

    @Test
    public void testGetWorkers() throws StarClientException {
        String serviceId = "1";
        Deencapsulation.setField(starosAgent, "serviceId", serviceId);

        long workerId0 = 10000L;
        WorkerInfo worker0 = newWorkerInfo(workerId0, "127.0.0.1:8090", 9050, 9060, 8040, 8060, 10);
        long workerId1 = 10001L;
        WorkerInfo worker1 = newWorkerInfo(workerId1, "127.0.0.2:8091", 9051, 9061, 8041, 8061, 10);
        long groupId0 = 10L;
        WorkerGroupDetailInfo group0 = WorkerGroupDetailInfo.newBuilder().setGroupId(groupId0).addWorkersInfo(worker0)
                .addWorkersInfo(worker1).build();

        long workerId2 = 10002L;
        WorkerInfo worker2 = newWorkerInfo(workerId2, "127.0.0.3:8092", 9052, 9062, 8042, 8062, 10);
        long groupId1 = 11L;
        WorkerGroupDetailInfo group1 = WorkerGroupDetailInfo.newBuilder().setGroupId(groupId1).addWorkersInfo(worker2)
                .build();

        Map<Long, Long> workerToNode = Maps.newHashMap();
        workerToNode.put(workerId0, 1L);
        workerToNode.put(workerId1, 2L);
        workerToNode.put(workerId2, 3L);

        Deencapsulation.setField(starosAgent, "workerToNode", workerToNode);

        new Expectations(client) {
            {
                client.listWorkerGroup(serviceId, Lists.newArrayList(groupId0), true);
                result = Lists.newArrayList(group0);
                client.listWorkerGroup(serviceId, Lists.newArrayList(groupId1), true);
                result = Lists.newArrayList(group1);
            }
        };

        ExceptionChecker.expectThrowsNoException(() -> {
            {
                List<Long> nodes = starosAgent.getWorkersByWorkerGroup(groupId0);
                Assertions.assertEquals(2, nodes.size());
                Assertions.assertEquals(Arrays.asList(1L, 2L), nodes);
            }
            {
                List<Long> nodes = starosAgent.getWorkersByWorkerGroup(groupId1);
                Assertions.assertEquals(1, nodes.size());
                Assertions.assertEquals(Collections.singletonList(3L), nodes);
            }
        });
    }

    @Test
    public void testGetWorkerTabletNum() throws StarClientException {
        String serviceId = "1";
        String workerIpPort = "127.0.0.1:8093";
        long workerId = 20000L;
        int expectedTabletNum = 10086;
        Deencapsulation.setField(starosAgent, "serviceId", serviceId);
        WorkerInfo worker = newWorkerInfo(workerId, workerIpPort, 9050, 9060, 8040, 8060, expectedTabletNum);

        new Expectations(client) {
            {
                client.getWorkerInfo(serviceId, workerIpPort);
                result = worker;
            }
        };
        long tabletNum = starosAgent.getWorkerTabletNum(workerIpPort);
        Assertions.assertEquals(expectedTabletNum, worker.getTabletNum());
        Assertions.assertEquals(expectedTabletNum, tabletNum);
    }

    @Test
    public void testGetWorkerTabletNumExcepted() throws StarClientException {
        String serviceId = "1";
        String workerIpPort = "127.0.0.1:8093";
        Deencapsulation.setField(starosAgent, "serviceId", serviceId);

        new Expectations(client) {
            {
                client.getWorkerInfo(serviceId, workerIpPort);
                result = new StarClientException(StatusCode.INTERNAL, "injected error");
            }
        };

        ExceptionChecker.expectThrowsNoException(() -> {
            // no exception at all, return 0 instead
            long tabletNum = starosAgent.getWorkerTabletNum(workerIpPort);
            Assertions.assertEquals(0, tabletNum);
        });
    }

    @Test
    public void testAddFileStore() throws StarClientException {
        S3FileStoreInfo s3FsInfo = S3FileStoreInfo.newBuilder()
                .setRegion("region").setEndpoint("endpoint").build();
        FileStoreInfo fsInfo = FileStoreInfo.newBuilder().setFsKey("test-fskey")
                .setFsName("test-fsname").setFsType(FileStoreType.S3).setS3FsInfo(s3FsInfo).build();
        new Expectations(client) {
            {
                client.addFileStore(fsInfo, "1");
                result = fsInfo.getFsKey();
                minTimes = 0;

                client.addFileStore(fsInfo, "2");
                result = new StarClientException(StatusCode.INVALID_ARGUMENT, "mocked exception");
            }
        };

        Deencapsulation.setField(starosAgent, "serviceId", "1");
        ExceptionChecker.expectThrowsNoException(() -> {
            Assertions.assertEquals("test-fskey", starosAgent.addFileStore(fsInfo));
        });

        Deencapsulation.setField(starosAgent, "serviceId", "2");
        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "Failed to add file store, error: INVALID_ARGUMENT:mocked exception",
                () -> starosAgent.addFileStore(fsInfo));
    }

    @Test
    public void testListFileStore() throws StarClientException {
        S3FileStoreInfo s3FsInfo = S3FileStoreInfo.newBuilder()
                .setRegion("region").setEndpoint("endpoint").build();
        FileStoreInfo fsInfo = FileStoreInfo.newBuilder().setFsKey("test-fskey")
                .setFsName("test-fsname").setFsType(FileStoreType.S3).setS3FsInfo(s3FsInfo).build();
        new Expectations(client) {
            {
                client.listFileStore("1");
                result = new ArrayList<>(Arrays.asList(fsInfo));
                minTimes = 0;

                client.listFileStore("2");
                result = new StarClientException(StatusCode.INVALID_ARGUMENT, "mocked exception");
            }
        };

        Deencapsulation.setField(starosAgent, "serviceId", "1");
        ExceptionChecker.expectThrowsNoException(() -> {
            Assertions.assertEquals(1, starosAgent.listFileStore().size());
            Assertions.assertEquals("test-fskey", starosAgent.listFileStore().get(0).getFsKey());
        });

        Deencapsulation.setField(starosAgent, "serviceId", "2");
        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "Failed to list file store, error: INVALID_ARGUMENT:mocked exception",
                () -> starosAgent.listFileStore());
    }

    @Test
    public void testUpdateFileStore() throws StarClientException {
        S3FileStoreInfo s3FsInfo = S3FileStoreInfo.newBuilder()
                .setRegion("region").setEndpoint("endpoint").build();
        FileStoreInfo fsInfo = FileStoreInfo.newBuilder().setFsKey("test-fskey")
                .setFsName("test-fsname").setFsType(FileStoreType.S3).setS3FsInfo(s3FsInfo).build();
        new Expectations(client) {
            {
                client.updateFileStore(fsInfo, "1");
                result = new StarClientException(StatusCode.INVALID_ARGUMENT, "mocked exception");
            }
        };

        Deencapsulation.setField(starosAgent, "serviceId", "1");
        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "Failed to update file store, error: INVALID_ARGUMENT:mocked exception",
                () -> starosAgent.updateFileStore(fsInfo));
    }

    @Test
    public void testRemoveFileStoreByName() throws StarClientException {
        new Expectations(client) {
            {
                client.removeFileStoreByName("test-fsname", "1");
                result = new StarClientException(StatusCode.INVALID_ARGUMENT, "mocked exception");
            }
        };

        Deencapsulation.setField(starosAgent, "serviceId", "1");
        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "Failed to remove file store, error: INVALID_ARGUMENT:mocked exception",
                () -> starosAgent.removeFileStoreByName("test-fsname"));
    }

    @Test
    public void testGetFileStoreByName() throws StarClientException {
        S3FileStoreInfo s3FsInfo = S3FileStoreInfo.newBuilder()
                .setRegion("region").setEndpoint("endpoint").build();
        FileStoreInfo fsInfo = FileStoreInfo.newBuilder().setFsKey("test-fskey")
                .setFsName("test-fsname").setFsType(FileStoreType.S3).setS3FsInfo(s3FsInfo).build();
        new Expectations(client) {
            {
                client.getFileStoreByName("test-fsname", "1");
                result = fsInfo;

                client.getFileStoreByName("test-fsname", "2");
                result = new StarClientException(StatusCode.INVALID_ARGUMENT, "mocked exception");
            }
        };

        Deencapsulation.setField(starosAgent, "serviceId", "1");
        ExceptionChecker.expectThrowsNoException(() -> {
            Assertions.assertEquals("test-fskey", starosAgent.getFileStoreByName("test-fsname").getFsKey());
        });

        Deencapsulation.setField(starosAgent, "serviceId", "2");
        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "Failed to get file store, error: INVALID_ARGUMENT:mocked exception",
                () -> starosAgent.getFileStoreByName("test-fsname"));
    }

    @Test
    public void testGetFileStore() throws StarClientException {
        S3FileStoreInfo s3FsInfo = S3FileStoreInfo.newBuilder()
                .setRegion("region").setEndpoint("endpoint").build();
        FileStoreInfo fsInfo = FileStoreInfo.newBuilder().setFsKey("test-fskey")
                .setFsName("test-fsname").setFsType(FileStoreType.S3).setS3FsInfo(s3FsInfo).build();
        new Expectations(client) {
            {
                client.getFileStore("test-fskey", "1");
                result = fsInfo;

                client.getFileStore("test-fskey", "2");
                result = new StarClientException(StatusCode.INVALID_ARGUMENT, "mocked exception");
            }
        };

        Deencapsulation.setField(starosAgent, "serviceId", "1");
        ExceptionChecker.expectThrowsNoException(() -> {
            Assertions.assertEquals("test-fskey", starosAgent.getFileStore("test-fskey").getFsKey());
        });

        Deencapsulation.setField(starosAgent, "serviceId", "2");
        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "Failed to get file store, error: INVALID_ARGUMENT:mocked exception",
                () -> starosAgent.getFileStore("test-fskey"));
    }

    @Test
    public void testListDefaultWorkerGroupIpPort() throws StarClientException {
        Deencapsulation.setField(starosAgent, "serviceId", "1");

        long workerId0 = 10000L;
        WorkerInfo worker0 = newWorkerInfo(workerId0, "127.0.0.1:8090", 9050, 9060, 8040, 8060, 10);
        long workerId1 = 10001L;
        WorkerInfo worker1 = newWorkerInfo(workerId1, "127.0.0.2:8091", 9051, 9061, 8041, 8061, 10);
        WorkerGroupDetailInfo group = WorkerGroupDetailInfo.newBuilder().addWorkersInfo(worker0)
                .addWorkersInfo(worker1).build();

        new Expectations(client) {
            {
                client.listWorkerGroup(anyString, Collections.singletonList(StarOSAgent.DEFAULT_WORKER_GROUP_ID), true);
                result = Lists.newArrayList(group);
            }
        };

        ExceptionChecker.expectThrowsNoException(() -> {
            List<String> addresses = starosAgent.listWorkerGroupIpPort(StarOSAgent.DEFAULT_WORKER_GROUP_ID);
            Assertions.assertEquals("127.0.0.1:8090", addresses.get(0));
            Assertions.assertEquals("127.0.0.2:8091", addresses.get(1));
        });
    }

    @Test
    public void testCreateWorkerGroup() throws StarClientException {
        Deencapsulation.setField(starosAgent, "serviceId", "1");
        new Expectations(client) {
            {
                client.createWorkerGroup("1", "Starrocks", (WorkerGroupSpec) any,
                        null, null, anyInt, (ReplicationType) any, (WarmupLevel) any);
                result = WorkerGroupDetailInfo.newBuilder().build();
            }
        };
        ExceptionChecker.expectThrowsNoException(() -> {
            starosAgent.createWorkerGroup("size");
            starosAgent.createWorkerGroup("size", 1);
            starosAgent.createWorkerGroup("size", 1, ReplicationType.SYNC);
            starosAgent.createWorkerGroup("size", 1, ReplicationType.ASYNC, WarmupLevel.WARMUP_META);
            starosAgent.createWorkerGroup("size", 2, ReplicationType.NO_SET, WarmupLevel.WARMUP_NOT_SET,
                    Collections.emptyMap());
        });
    }

    @Test
    public void testUpdateWorkerGroup() throws StarClientException {
        new Expectations(client) {
            {
                client.updateWorkerGroup("1", 123, null, null, 1, (ReplicationType) any, (WarmupLevel) any);
                result = WorkerGroupDetailInfo.newBuilder().build();
            }
        };
        Deencapsulation.setField(starosAgent, "serviceId", "1");
        ExceptionChecker.expectThrowsNoException(() -> {
            starosAgent.updateWorkerGroup(123, 1);
            starosAgent.updateWorkerGroup(123, 1, ReplicationType.SYNC);
            starosAgent.updateWorkerGroup(123, 1, ReplicationType.ASYNC, WarmupLevel.WARMUP_META);
        });
    }

    @Test
    public void testListShard() throws StarClientException {
        ShardInfo shardInfo = ShardInfo.newBuilder().setShardId(1000L).build();
        List<List<ShardInfo>> infos = new ArrayList<>();
        infos.add(Lists.newArrayList(shardInfo));
        new Expectations(client) {
            {
                client.listShard("1", Lists.newArrayList(999L), StarOSAgent.DEFAULT_WORKER_GROUP_ID, true);
                result = infos;
            }
        };
        Deencapsulation.setField(starosAgent, "serviceId", "1");
        ExceptionChecker.expectThrowsNoException(() -> {
            List<Long> ids = starosAgent.listShard(999L);
            Assertions.assertEquals(1, ids.size());
            Assertions.assertEquals(1000L, ids.get(0));
        });
    }

    @Test
    public void testListShardPreservesClientException() throws StarClientException {
        StarClientException expectedException = new StarClientException(StatusCode.NOT_EXIST, "arbitrary message");
        new Expectations(client) {
            {
                client.listShard("1", Lists.newArrayList(999L), StarOSAgent.DEFAULT_WORKER_GROUP_ID, true);
                result = expectedException;
            }
        };
        Deencapsulation.setField(starosAgent, "serviceId", "1");

        DdlException exception = Assertions.assertThrows(DdlException.class, () -> starosAgent.listShard(999L));
        Assertions.assertSame(expectedException, exception.getCause());
    }

    @Test
    public void testUpdateWorkerGroupExcepted() throws StarClientException {
        long workerGroupId = 10086;
        Map<String, String> properties = new HashMap<>();
        properties.put("A", "a");
        StarClientException expectedException = new StarClientException(StarStatus.newBuilder()
                .setStatusCode(StatusCode.INTERNAL)
                .setErrorMsg("Injected internal error from unit test: testUpdateWorkerGroupExcepted")
                .build());
        new Expectations(client) {
            {
                client.updateWorkerGroup("1", workerGroupId, null, properties, 0, ReplicationType.NO_SET,
                        WarmupLevel.WARMUP_NOT_SET);
                result = expectedException;
                result = null;
                minTimes = 2;
                maxTimes = 2;
            }
        };

        Deencapsulation.setField(starosAgent, "serviceId", "1");
        // first call, exception thrown
        Assertions.assertThrows(DdlException.class, () -> starosAgent.updateWorkerGroup(workerGroupId, properties));
        // second call, no exception
        ExceptionChecker.expectThrowsNoException(() -> starosAgent.updateWorkerGroup(workerGroupId, properties));
    }

    @Test
    public void testGetWorkerGroupInfoNormal() throws StarClientException {
        long workerGroupId = 10086;
        Map<String, String> properties = new HashMap<>();
        properties.put("A", "a");
        WorkerGroupDetailInfo expectedInfo = WorkerGroupDetailInfo.newBuilder()
                .putAllProperties(properties)
                .setGroupId(workerGroupId)
                .build();

        new Expectations(client) {
            {
                client.listWorkerGroup("1", Lists.newArrayList(workerGroupId), false);
                result = expectedInfo;
                minTimes = 1;
                maxTimes = 1;
            }
        };
        Deencapsulation.setField(starosAgent, "serviceId", "1");

        List<WorkerGroupDetailInfo> infos = new ArrayList<>();
        ExceptionChecker.expectThrowsNoException(() -> {
            WorkerGroupDetailInfo info = starosAgent.getWorkerGroupInfo(workerGroupId);
            infos.add(info);
        });
        Assertions.assertEquals(1, infos.size());
        Assertions.assertEquals(expectedInfo.toString(), infos.get(0).toString());
    }

    @Test
    public void testGetWorkerGroupInfoExcepted() throws StarClientException {
        long workerGroupId = 10086;
        StarClientException expectedException = new StarClientException(StarStatus.newBuilder()
                .setStatusCode(StatusCode.INTERNAL)
                .setErrorMsg("Injected internal error from unit test: testGetWorkerGroupInfoExcepted")
                .build());
        new Expectations(client) {
            {
                client.listWorkerGroup("1", Lists.newArrayList(workerGroupId), false);
                result = expectedException;
                minTimes = 1;
                maxTimes = 1;
            }
        };
        Deencapsulation.setField(starosAgent, "serviceId", "1");
        Assertions.assertThrows(DdlException.class, () -> starosAgent.getWorkerGroupInfo(workerGroupId));
    }

    @Test
    public void testCreateShardGroupForVirtualTablet() throws StarClientException {
        String serviceId = "1";

        long groupId = 333;
        ShardGroupInfo info = ShardGroupInfo.newBuilder().setGroupId(groupId).build();
        List<ShardGroupInfo> shardGroupInfos = new ArrayList<>(1);
        shardGroupInfos.add(info);

        Deencapsulation.setField(starosAgent, "serviceId", "1");

        // normal case
        new Expectations(client) {
            {
                client.createShardGroup(serviceId, (List<CreateShardGroupInfo>) any);
                result = shardGroupInfos;
                client.listShardGroup(serviceId);
                result = shardGroupInfos;
            }
        };

        ExceptionChecker.expectThrowsNoException(() -> {
            long ret = starosAgent.createShardGroupForVirtualTablet();
            Assertions.assertEquals(groupId, ret);

            // list shard group
            List<ShardGroupInfo> realGroupIds = starosAgent.listShardGroup();
            Assertions.assertEquals(1, realGroupIds.size());
            Assertions.assertEquals(groupId, realGroupIds.get(0).getGroupId());
        });

        // inject error
        new Expectations(client) {
            {
                client.createShardGroup(serviceId, (List<CreateShardGroupInfo>) any);
                result = new StarClientException(StatusCode.INTERNAL, "Mocked error");
            }
        };
        Assertions.assertThrows(DdlException.class, () -> starosAgent.createShardGroupForVirtualTablet());
        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "Failed to create shard group. error: INTERNAL:Mocked error",
                () -> starosAgent.createShardGroupForVirtualTablet());
    }

    @Test
    public void testAllocateFilePathFromOtherService() throws StarClientException {
        long dbId = 1000;
        long tableId = 123;
        String storageVolumeId = "test-sv";
        String otherServiceId = "other-service-id";

        new Expectations(client) {
            {
                client.allocateFilePath("1", storageVolumeId, anyString, otherServiceId);
                result = FilePathInfo.newBuilder().setFullPath("s3://bucket/path").build();
                client.allocateFilePath("2", storageVolumeId, anyString, otherServiceId);
                result = new StarClientException(StatusCode.INVALID_ARGUMENT, "mocked exception");
            }
        };

        Deencapsulation.setField(starosAgent, "serviceId", "1");
        ExceptionChecker.expectThrowsNoException(() -> {
            FilePathInfo pathInfo = starosAgent.allocateFilePathFromOtherService(storageVolumeId, dbId, tableId,
                    otherServiceId);
            Assertions.assertNotNull(pathInfo);
            Assertions.assertEquals("s3://bucket/path", pathInfo.getFullPath());
        });

        Deencapsulation.setField(starosAgent, "serviceId", "2");
        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "Failed to allocate file path from StarMgr, error: INVALID_ARGUMENT:mocked exception",
                () -> starosAgent.allocateFilePathFromOtherService(storageVolumeId, dbId, tableId, otherServiceId));
    }

    @Test
    public void testCreateShardWithVirtualTabletId() throws StarClientException {
        long groupId = 333L;
        long vTabletId = 1000L;
        String serviceId = "1";

        ShardInfo shardInfo = ShardInfo.newBuilder().setShardId(vTabletId).build();
        List<ShardInfo> shardInfos = Lists.newArrayList(shardInfo);

        Deencapsulation.setField(starosAgent, "serviceId", serviceId);

        // normal case
        new Expectations(client) {
            {
                client.createShard(serviceId, (List<CreateShardInfo>) any);
                result = shardInfos;
                client.getShardInfo(serviceId, Lists.newArrayList(vTabletId), StarOSAgent.DEFAULT_WORKER_GROUP_ID);
                result = shardInfos;
            }
        };

        FilePathInfo pathInfo = FilePathInfo.newBuilder().build();
        FileCacheInfo cacheInfo = FileCacheInfo.newBuilder().build();
        Map<String, String> properties = Maps.newHashMap();
        properties.put("testProperty", "testValue");

        ExceptionChecker.expectThrowsNoException(() -> {
            starosAgent.createShardWithVirtualTabletId(pathInfo, cacheInfo, groupId, properties, vTabletId,
                    WarehouseManager.DEFAULT_RESOURCE);
            ShardInfo info = starosAgent.getShardInfo(vTabletId, StarOSAgent.DEFAULT_WORKER_GROUP_ID);
            Assertions.assertNotNull(info);
            Assertions.assertEquals(vTabletId, info.getShardId());
        });

        // inject error
        new Expectations(client) {
            {
                client.createShard(serviceId, (List<CreateShardInfo>) any);
                result = new StarClientException(StatusCode.INTERNAL, "Mocked error");
            }
        };

        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "Failed to create virtual shard. error: INTERNAL:Mocked error",
                () -> starosAgent.createShardWithVirtualTabletId(pathInfo, cacheInfo, groupId, properties, vTabletId,
                        WarehouseManager.DEFAULT_RESOURCE));
    }

    private Partition createPartitionWithShardGroupId(long id, String name, long shardGroupId) {
        MaterializedIndex baseIndex = new MaterializedIndex(id, MaterializedIndex.IndexState.NORMAL, shardGroupId);
        Partition partition = new Partition(id, id, name, baseIndex, null);
        return partition;
    }

    @Test
    public void testUpdateShardGroupEnableCache() throws StarClientException {
        String serviceId = "1";
        Deencapsulation.setField(starosAgent, "serviceId", serviceId);

        Partition partition1 = createPartitionWithShardGroupId(10001L, "p1", 100L);
        Partition partition2 = createPartitionWithShardGroupId(10002L, "p2", 200L);

        List<Partition> partitions = Lists.newArrayList(partition1, partition2);

        new Expectations(client) {
            {
                client.updateShardGroup(serviceId, (List<UpdateShardGroupInfo>) any);
                times = 1;
            }
        };

        // Test enableCache=true
        ExceptionChecker.expectThrowsNoException(() -> starosAgent.updateShardGroup(partitions, true));
    }

    @Test
    public void testUpdateShardGroupDisableCache() throws StarClientException {
        String serviceId = "1";
        Deencapsulation.setField(starosAgent, "serviceId", serviceId);

        Partition partition1 = createPartitionWithShardGroupId(10003L, "p1", 300L);

        List<Partition> partitions = Lists.newArrayList(partition1);

        new Expectations(client) {
            {
                client.updateShardGroup(serviceId, (List<UpdateShardGroupInfo>) any);
                times = 1;
            }
        };

        // Test enableCache=false
        ExceptionChecker.expectThrowsNoException(() -> starosAgent.updateShardGroup(partitions, false));
    }

    @Test
    public void testUpdateShardGroupException() throws StarClientException {
        String serviceId = "1";
        Deencapsulation.setField(starosAgent, "serviceId", serviceId);

        Partition partition1 = createPartitionWithShardGroupId(10004L, "part_a", 400L);
        Partition partition2 = createPartitionWithShardGroupId(10005L, "part_b", 500L);

        List<Partition> partitions = Lists.newArrayList(partition1, partition2);

        new Expectations(client) {
            {
                client.updateShardGroup(serviceId, (List<UpdateShardGroupInfo>) any);
                result = new StarClientException(StatusCode.INTERNAL, "mocked update error");
            }
        };

        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "Failed to alter partition shardGroups, PartitionNames: part_a part_b, error: INTERNAL:mocked update error",
                () -> starosAgent.updateShardGroup(partitions, true));
    }

    @Test
    public void testUpdateShardGroupEmptyList() throws StarClientException {
        String serviceId = "1";
        Deencapsulation.setField(starosAgent, "serviceId", serviceId);

        List<Partition> partitions = Lists.newArrayList();

        new Expectations(client) {
            {
                client.updateShardGroup(serviceId, (List<UpdateShardGroupInfo>) any);
                times = 1;
            }
        };

        // Empty list should still call updateShardGroup with empty list
        ExceptionChecker.expectThrowsNoException(() -> starosAgent.updateShardGroup(partitions, true));
    }

    // ==================== draining mark of a worker ====================

    @Test
    public void testSetWorkerDraining() throws Exception {
        WorkerInfo workerInfo = WorkerInfo.newBuilder().setWorkerId(10L).build();
        new Expectations(client) {
            {
                client.getWorkerInfo("1", "127.0.0.1:8090");
                result = workerInfo;
                client.updateWorkerDraining("1", 10L, 5L, true);
                result = workerInfo;
                times = 1;
                client.updateWorkerDraining("1", 10L, 5L, false);
                result = workerInfo;
                times = 1;
            }
        };

        Deencapsulation.setField(starosAgent, "serviceId", "1");
        starosAgent.setWorkerDraining("127.0.0.1:8090", 5L, true);
        starosAgent.setWorkerDraining("127.0.0.1:8090", 5L, false);
    }

    /** Records the arguments of StarClient.updateWorker and resolves the worker 127.0.0.1:(8080 + id) to id. */
    private static List<List<Object>> mockUpdateWorker() {
        List<List<Object>> calls = new ArrayList<>();
        new MockUp<StarClient>() {
            @Mock
            public WorkerInfo getWorkerInfo(String serviceId, String ipPort) throws StarClientException {
                long workerId = Long.parseLong(ipPort.substring(ipPort.indexOf(':') + 1)) - 8080;
                if (workerId >= 100) {
                    throw new StarClientException(StatusCode.NOT_EXIST, "worker not exist");
                }
                return WorkerInfo.newBuilder().setWorkerId(workerId).build();
            }

            @Mock
            public WorkerInfo updateWorker(String serviceId, long workerId, long workerGroupId, Boolean draining,
                                           List<Long> drainTargetWorkerIds, List<Long> drainExcludeWorkerIds) {
                calls.add(Arrays.asList(serviceId, workerId, workerGroupId, draining, drainTargetWorkerIds,
                        drainExcludeWorkerIds));
                return WorkerInfo.newBuilder().setWorkerId(workerId).build();
            }
        };
        return calls;
    }

    @Test
    public void testSetWorkerDrainingWithTargetsAndExcludes() throws Exception {
        List<List<Object>> calls = mockUpdateWorker();
        Deencapsulation.setField(starosAgent, "serviceId", "1");

        // The addresses are translated to worker ids.
        starosAgent.setWorkerDraining("127.0.0.1:8090", 5L,
                Lists.newArrayList("127.0.0.1:8091", "127.0.0.1:8092"), Lists.newArrayList("127.0.0.1:8093"));
        // An empty list is sent as such, so that it replaces the list StarMgr has.
        starosAgent.setWorkerDraining("127.0.0.1:8090", 5L, Lists.newArrayList(), Lists.newArrayList("127.0.0.1:8093"));

        Assertions.assertEquals(2, calls.size());
        Assertions.assertEquals(
                Arrays.asList("1", 10L, 5L, true, Lists.newArrayList(11L, 12L), Lists.newArrayList(13L)),
                calls.get(0));
        Assertions.assertEquals(
                Arrays.asList("1", 10L, 5L, true, Lists.newArrayList(), Lists.newArrayList(13L)),
                calls.get(1));

        // A node of a list that has no worker fails the call before StarMgr is asked to change anything.
        ExceptionChecker.expectThrowsWithMsg(DdlException.class, "worker 127.0.0.1:8190 does not exist",
                () -> starosAgent.setWorkerDraining("127.0.0.1:8090", 5L, Lists.newArrayList("127.0.0.1:8190"),
                        Lists.newArrayList()));
        ExceptionChecker.expectThrowsWithMsg(DdlException.class, "worker 127.0.0.1:8191 does not exist",
                () -> starosAgent.setWorkerDraining("127.0.0.1:8090", 5L, Lists.newArrayList(),
                        Lists.newArrayList("127.0.0.1:8191")));
        Assertions.assertEquals(2, calls.size());
    }

    @Test
    public void testSetWorkerDrainingException() throws Exception {
        Deencapsulation.setField(starosAgent, "serviceId", "1");

        // the worker does not exist
        new Expectations(client) {
            {
                client.getWorkerInfo("1", "127.0.0.1:8090");
                result = new StarClientException(StatusCode.NOT_EXIST, "worker not exist");
            }
        };
        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "worker 127.0.0.1:8090 does not exist",
                () -> starosAgent.setWorkerDraining("127.0.0.1:8090", 5L, true));

        // StarMgr cannot be reached to find the worker
        new Expectations(client) {
            {
                client.getWorkerInfo("1", "127.0.0.1:8090");
                result = new StarClientException(StatusCode.GRPC, "network error");
            }
        };
        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "Failed to get worker id from starMgr.",
                () -> starosAgent.setWorkerDraining("127.0.0.1:8090", 5L, true));

        // StarMgr fails to set the mark
        WorkerInfo workerInfo = WorkerInfo.newBuilder().setWorkerId(10L).build();
        new Expectations(client) {
            {
                client.getWorkerInfo("1", "127.0.0.1:8090");
                result = workerInfo;
                client.updateWorkerDraining("1", 10L, 5L, false);
                result = new StarClientException(StatusCode.GRPC, "network error");
                client.updateWorker("1", 10L, 5L, (Boolean) any, (List<Long>) any, (List<Long>) any);
                result = new StarClientException(StatusCode.GRPC, "network error");
            }
        };
        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "Failed to set worker draining. error:",
                () -> starosAgent.setWorkerDraining("127.0.0.1:8090", 5L, false));
        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "Failed to set worker draining. error:",
                () -> starosAgent.setWorkerDraining("127.0.0.1:8090", 5L, Lists.newArrayList(), Lists.newArrayList()));
    }

    @Test
    public void testIsWorkerDraining() throws Exception {
        Deencapsulation.setField(starosAgent, "serviceId", "1");
        new Expectations(client) {
            {
                client.getWorkerInfo("1", "127.0.0.1:8090");
                result = WorkerInfo.newBuilder().setWorkerId(10L).setDraining(true).build();
                client.getWorkerInfo("1", "127.0.0.1:8091");
                result = WorkerInfo.newBuilder().setWorkerId(11L).build();
                client.getWorkerInfo("1", "127.0.0.1:8092");
                result = new StarClientException(StatusCode.NOT_EXIST, "worker not exist");
                client.getWorkerInfo("1", "127.0.0.1:8093");
                result = new StarClientException(StatusCode.GRPC, "network error");
            }
        };

        Assertions.assertEquals(Boolean.TRUE, starosAgent.isWorkerDraining("127.0.0.1:8090"));
        Assertions.assertEquals(Boolean.FALSE, starosAgent.isWorkerDraining("127.0.0.1:8091"));
        // no worker: neither marked nor unmarked
        Assertions.assertNull(starosAgent.isWorkerDraining("127.0.0.1:8092"));
        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "Failed to get worker info from starMgr.",
                () -> starosAgent.isWorkerDraining("127.0.0.1:8093"));
    }

    // ==================== handover progress of a draining worker ====================

    @Test
    public void testGetWorkerDrainStatus() throws Exception {
        Deencapsulation.setField(starosAgent, "serviceId", "1");
        WorkerDrainStatus status = WorkerDrainStatus.newBuilder().setPendingShards(7).setWarmingReplicas(3)
                .setRemainingReplicas(20).setBlockedReason("no other worker").build();
        new Expectations(client) {
            {
                client.getWorkerInfo("1", "127.0.0.1:8090");
                result = WorkerInfo.newBuilder().setWorkerId(10L).build();
                client.getWorkerDrainStatus("1", 10L);
                result = status;

                // not draining, or the progress is not computed yet
                client.getWorkerInfo("1", "127.0.0.1:8091");
                result = WorkerInfo.newBuilder().setWorkerId(11L).build();
                client.getWorkerDrainStatus("1", 11L);
                result = null;

                // the worker does not exist
                client.getWorkerInfo("1", "127.0.0.1:8092");
                result = new StarClientException(StatusCode.NOT_EXIST, "worker not exist");

                // the worker is removed between the two calls
                client.getWorkerInfo("1", "127.0.0.1:8093");
                result = WorkerInfo.newBuilder().setWorkerId(13L).build();
                client.getWorkerDrainStatus("1", 13L);
                result = new StarClientException(StatusCode.NOT_EXIST, "worker not exist");

                client.getWorkerInfo("1", "127.0.0.1:8094");
                result = WorkerInfo.newBuilder().setWorkerId(14L).build();
                client.getWorkerDrainStatus("1", 14L);
                result = new StarClientException(StatusCode.GRPC, "network error");

                client.getWorkerInfo("1", "127.0.0.1:8095");
                result = new StarClientException(StatusCode.GRPC, "network error");
            }
        };

        Assertions.assertSame(status, starosAgent.getWorkerDrainStatus("127.0.0.1:8090"));
        Assertions.assertNull(starosAgent.getWorkerDrainStatus("127.0.0.1:8091"));
        Assertions.assertNull(starosAgent.getWorkerDrainStatus("127.0.0.1:8092"));
        Assertions.assertNull(starosAgent.getWorkerDrainStatus("127.0.0.1:8093"));
        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "Failed to get worker drain status from starMgr. error:",
                () -> starosAgent.getWorkerDrainStatus("127.0.0.1:8094"));
        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "Failed to get worker id from starMgr.",
                () -> starosAgent.getWorkerDrainStatus("127.0.0.1:8095"));
    }
}
