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

import com.google.common.collect.Collections2;
import com.google.common.collect.Lists;
import com.staros.client.StarClientException;
import com.staros.proto.FilePathInfo;
import com.staros.proto.FileStoreInfo;
import com.staros.proto.FileStoreType;
import com.staros.proto.PlacementPolicy;
import com.staros.proto.S3FileStoreInfo;
import com.staros.proto.ShardGroupInfo;
import com.staros.proto.ShardInfo;
import com.staros.proto.StatusCode;
import com.starrocks.alter.AlterJobV2;
import com.starrocks.alter.MaterializedViewHandler;
import com.starrocks.alter.SchemaChangeHandler;
import com.starrocks.alter.SchemaChangeJobV2;
import com.starrocks.alter.reshard.SplitTabletJob;
import com.starrocks.alter.reshard.TabletReshardJob;
import com.starrocks.alter.reshard.TabletReshardJobMgr;
import com.starrocks.catalog.ColocateTableIndex;
import com.starrocks.catalog.ColocateTableIndex.GroupId;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.DistributionInfo;
import com.starrocks.catalog.HashDistributionInfo;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PartitionInfo;
import com.starrocks.catalog.PartitionType;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.Tablet;
import com.starrocks.catalog.TabletInvertedIndex;
import com.starrocks.catalog.TabletMeta;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.util.concurrent.lock.LockManager;
import com.starrocks.lake.snapshot.ClusterSnapshotJob;
import com.starrocks.lake.snapshot.ClusterSnapshotJob.ClusterSnapshotJobState;
import com.starrocks.lake.snapshot.ClusterSnapshotMgr;
import com.starrocks.lake.snapshot.ClusterSnapshotUtils;
import com.starrocks.metric.MetricRepo;
import com.starrocks.persist.EditLog;
import com.starrocks.proto.DeleteTabletRequest;
import com.starrocks.proto.DeleteTabletResponse;
import com.starrocks.proto.DropTableRequest;
import com.starrocks.proto.DropTableResponse;
import com.starrocks.proto.StatusPB;
import com.starrocks.pseudocluster.PseudoBackend;
import com.starrocks.rpc.BrpcProxy;
import com.starrocks.rpc.LakeService;
import com.starrocks.rpc.RpcException;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LocalMetastore;
import com.starrocks.server.NodeMgr;
import com.starrocks.server.SharedDataStorageVolumeMgr;
import com.starrocks.server.StorageVolumeMgr;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.system.Backend;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.SystemInfoService;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.thrift.TStorageMedium;
import com.starrocks.transaction.GtidGenerator;
import com.starrocks.utframe.UtFrameUtils;
import com.starrocks.warehouse.cngroup.ComputeResource;
import com.starrocks.warehouse.cngroup.WarehouseComputeResourceProvider;
import mockit.Delegate;
import mockit.Expectations;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class StarMgrMetaSyncerTest {
    private static final Logger LOG = LogManager.getLogger(StarMgrMetaSyncerTest.class);

    @Mocked
    private GlobalStateMgr globalStateMgr;

    @Mocked
    private NodeMgr nodeMgr;

    @Mocked
    private SystemInfoService systemInfoService;

    @Mocked
    private StarOSAgent starOSAgent;

    @Mocked
    private ColocateTableIndex colocateTableIndex;

    @Mocked
    private LocalMetastore localMetastore;

    @Mocked
    private EditLog editLog;

    private ClusterSnapshotMgr clusterSnapshotMgr = new ClusterSnapshotMgr();
    private TabletReshardJobMgr tabletReshardJobMgr = new TabletReshardJobMgr();
    private StorageVolumeMgr storageVolumeMgr = new SharedDataStorageVolumeMgr();
    private TabletInvertedIndex tabletInvertedIndex = new TabletInvertedIndex();

    // PACK shard group ids surfaced by ColocateRangeMgr. Tests mutate this to register
    // live PACK groups that must not be reaped.
    private Set<Long> packShardGroupIds = new HashSet<>();

    private StarMgrMetaSyncer starMgrMetaSyncer;

    long shardGroupId = 12L;

    long tableId = 15L;

    private AtomicLong nextId = new AtomicLong(0);

    private long originalCleanConfigValue;

    @BeforeEach
    public void setUp() throws Exception {
        originalCleanConfigValue = Config.shard_group_clean_threshold_sec;
        long dbId = 1L;
        long tableId = 2L;
        long partitionId = 3L;
        long physicalPartitionId = 4L;


        new Expectations() {
            {
                GlobalStateMgr.getCurrentState();
                minTimes = 0;
                result = globalStateMgr;

                GlobalStateMgr.getServingState();
                minTimes = 0;
                result = globalStateMgr;
            }
        };

        new Expectations(globalStateMgr) {
            {
                globalStateMgr.getNodeMgr();
                minTimes = 0;
                result = nodeMgr;

                globalStateMgr.getLocalMetastore();
                minTimes = 0;
                result = localMetastore;

                globalStateMgr.getStarOSAgent();
                minTimes = 0;
                result = starOSAgent;

                globalStateMgr.getLockManager();
                minTimes = 0;
                result = new LockManager();

                globalStateMgr.getGtidGenerator();
                minTimes = 0;
                result = new GtidGenerator();

                globalStateMgr.getClusterSnapshotMgr();
                minTimes = 0;
                result = clusterSnapshotMgr;

                globalStateMgr.getStorageVolumeMgr();
                minTimes = 0;
                result = storageVolumeMgr;

                globalStateMgr.getColocateTableIndex();
                minTimes = 0;
                result = colocateTableIndex;

                globalStateMgr.getTabletInvertedIndex();
                minTimes = 0;
                result = tabletInvertedIndex;

                // StarMgrMetaSyncer.runAfterLeaseValid() only runs the destructive shard/worker deletion when
                // the captured leader lease is still valid; keep it valid so tests exercise that path.
                globalStateMgr.isLeaderLeaseValid((com.starrocks.server.LeaderLease) any);
                minTimes = 0;
                result = true;
            }
        };

        // PACK shard groups live in ColocateRangeMgr, surfaced via getAllPackShardGroupIds().
        // Default to an empty set so getAllPartitionShardGroupId() does not NPE on addAll(null);
        // tests mutate packShardGroupIds to register live PACK groups.
        new Expectations() {
            {
                colocateTableIndex.getAllPackShardGroupIds();
                minTimes = 0;
                result = packShardGroupIds;
            }
        };

        new Expectations() {
            {
                starOSAgent.getPrimaryComputeNodeIdByShard(anyLong, anyLong);
                minTimes = 0;
                result = 1;

                systemInfoService.getBackend(1);
                minTimes = 0;
                result = new Backend(10001, "host1", 1001);
            }
        };

        new Expectations(nodeMgr) {
            {
                nodeMgr.getClusterInfo();
                minTimes = 0;
                result = systemInfoService;
            }
        };

        new MockUp<LocalMetastore>() {
            @Mock
            public Database getDb(String dbName) {
                return new Database(dbId, dbName);
            }

            @Mock
             public List<Long> getDbIdsIncludeRecycleBin() {
                return Stream.of(dbId).collect(Collectors.toList());
            }

            @Mock
            public ColocateTableIndex getColocateTableIndex() {
                return colocateTableIndex;
            }

            @Mock
            public Database getDbIncludeRecycleBin(long dbId) {
                return new Database(dbId, "test");
            }

            @Mock
            public List<Table> getTablesIncludeRecycleBin(Database db) {
                List<Column> baseSchema = new ArrayList<>();
                KeysType keysType = KeysType.AGG_KEYS;
                PartitionInfo partitionInfo = new PartitionInfo(PartitionType.RANGE);
                DistributionInfo defaultDistributionInfo = new HashDistributionInfo();
                Table table = new LakeTable(tableId, "lake_table", baseSchema, keysType, partitionInfo, defaultDistributionInfo);
                List<Table> tableList = new ArrayList<>();
                tableList.add(table);
                return tableList;
            }

            @Mock
            public Collection<Partition> getAllPartitionsIncludeRecycleBin(OlapTable tbl) {
                MaterializedIndex baseIndex = new MaterializedIndex();
                baseIndex.setShardGroupId(shardGroupId);
                DistributionInfo distributionInfo = new HashDistributionInfo();
                return Lists.newArrayList(new Partition(partitionId, physicalPartitionId,
                        "p1", baseIndex, distributionInfo));
            }
        };
        // Stub getTabletReshardJobMgr() via MockUp rather than Expectations: TabletReshardJobMgr is a
        // FrontendDaemon (a Thread), which jmockit cannot cascade-mock inside an Expectations block.
        new MockUp<GlobalStateMgr>() {
            @Mock
            public TabletReshardJobMgr getTabletReshardJobMgr() {
                return tabletReshardJobMgr;
            }
        };

        UtFrameUtils.mockInitWarehouseEnv();

        // skip all the initialization in MetricRepo
        MetricRepo.hasInit = true;
        starMgrMetaSyncer = new StarMgrMetaSyncer();
    }

    @AfterEach
    public void tearDown() {
        Config.shard_group_clean_threshold_sec = originalCleanConfigValue;
    }

    @Test
    public void testNormal() throws Exception {
        Config.shard_group_clean_threshold_sec = 0;
        List<Long> allShardGroupId = Stream.of(1L, 2L, 3L, 4L, 12L).collect(Collectors.toList());
        // build shardGroupInfos

        List<ShardGroupInfo> shardGroupInfos = new ArrayList<>();
        for (long groupId : allShardGroupId) {
            ShardGroupInfo info = ShardGroupInfo.newBuilder()
                    .setGroupId(groupId)
                    .putLabels("tableId", String.valueOf(6L))
                    .putLabels("dbId", String.valueOf(66L))
                    .putLabels("partitionId", String.valueOf(666L))
                    .putLabels("indexId", String.valueOf(6666L))
                    .putProperties("createTime", String.valueOf(System.currentTimeMillis()))
                    .build();
            shardGroupInfos.add(info);
        }

        new MockUp<StarOSAgent>() {
            @Mock
            public void deleteShardGroup(List<Long> groupIds) throws
                    StarClientException {
                allShardGroupId.removeAll(groupIds);
                for (long groupId : groupIds) {
                    shardGroupInfos.removeIf(item -> item.getGroupId() == groupId);
                }
            }

            @Mock
            public List<ShardGroupInfo> listShardGroup() {
                return shardGroupInfos;
            }

            @Mock
            public StarOSAgent.ListShardGroupResult listShardGroup(long startGroupId) {
                return new StarOSAgent.ListShardGroupResult(shardGroupInfos, 0L);
            }
        };

        starMgrMetaSyncer.runAfterLeaseValid();
        Assertions.assertEquals(1, starOSAgent.listShardGroup().size());
    }

    @Test
    public void testDeleteUnusedWorker() throws Exception {
        new MockUp<SystemInfoService>() {
            @Mock
            public List<Backend> getBackends() {
                List<Backend> backends = new ArrayList<>();
                Backend be1 = new Backend(10001, "host1", 1001);
                be1.setStarletPort(888);
                backends.add(be1);
                Backend be2 = new Backend(10002, "host2", 1002);
                backends.add(be2);
                return backends;
            }

            @Mock
            public List<ComputeNode> getComputeNodes() {
                List<ComputeNode> computeNodes = new ArrayList<>();
                ComputeNode cn1 = new ComputeNode(10003, "host3", 1003);
                cn1.setStarletPort(999);
                computeNodes.add(cn1);
                ComputeNode cn2 = new ComputeNode(10004, "host4", 1004);
                computeNodes.add(cn2);
                return computeNodes;
            }
        };
        new MockUp<StarOSAgent>() {
            @Mock
            public List<String> listWorkerGroupIpPort(long workerGroupId) {
                List<String> addresses = new ArrayList<>();
                addresses.add("host0:777");
                addresses.add("host1:888");
                addresses.add("host3:999");
                addresses.add("host5:1000");
                return addresses;
            }
        };

        Assertions.assertEquals(2, starMgrMetaSyncer.deleteUnusedWorker());
    }

    @Test
    public void testSyncTableMetaDbNotExist() throws Exception {
        new MockUp<GlobalStateMgr>() {
            @Mock
            public Database getDb(String dbName) {
                return null;
            }

            @Mock
            public Database getDb(long dbId) {
                return null;
            }

            @Mock
            public List<Long> getDbIds() {
                return Lists.newArrayList(1000L);
            }
        };

        Assertions.assertThrows(DdlException.class, () -> starMgrMetaSyncer.syncTableMeta("db", "table", true));
        starMgrMetaSyncer.syncTableMetaAndColocationInfo();
    }

    @Test
    public void testSyncTableMetaTableNotExist() throws Exception {
        new MockUp<GlobalStateMgr>() {
            @Mock
            public Database getDb(String dbName) {
                return new Database(100, dbName);
            }
        };

        new MockUp<Database>() {
            @Mock
            public Table getTable(String tableName) {
                return null;
            }
        };

        Assertions.assertThrows(DdlException.class, () -> starMgrMetaSyncer.syncTableMeta("db", "table", true));
    }

    @Test
    public void testSyncTableMetaIgnoresMissingShardGroupForRecycleBinPartition() throws Exception {
        long dbId = 100;
        long tableId = 1000;
        long liveShardGroupId = 10000;
        long recycledShardGroupId = 10001;

        List<Column> baseSchema = new ArrayList<>();
        KeysType keysType = KeysType.AGG_KEYS;
        PartitionInfo partitionInfo = new PartitionInfo(PartitionType.RANGE);
        DistributionInfo defaultDistributionInfo = new HashDistributionInfo();
        OlapTable table = new LakeTable(tableId, "lake_table", baseSchema, keysType, partitionInfo, defaultDistributionInfo);

        MaterializedIndex liveIndex = new MaterializedIndex();
        liveIndex.setShardGroupId(liveShardGroupId);
        liveIndex.getTablets().add(new LakeTablet(10));
        Partition livePartition = new Partition(101, 201, "p_live", liveIndex, defaultDistributionInfo);
        table.addPartition(livePartition);

        MaterializedIndex recycledIndex = new MaterializedIndex();
        recycledIndex.setShardGroupId(recycledShardGroupId);
        recycledIndex.getTablets().add(new LakeTablet(20));
        Partition recycledPartition = new Partition(102, 202, "p_recycled", recycledIndex, defaultDistributionInfo);

        Database db = new Database(dbId, "db");
        Set<Long> deletedShardIds = new HashSet<>();

        new Expectations(localMetastore) {
            {
                localMetastore.getTable(dbId, tableId);
                result = table;

                localMetastore.getAllPartitionsIncludeRecycleBin(table);
                result = Lists.newArrayList(livePartition, recycledPartition);
            }
        };

        new MockUp<StarOSAgent>() {
            @Mock
            public List<Long> listShard(long groupId) throws DdlException {
                if (groupId == liveShardGroupId) {
                    return Lists.newArrayList(10L, 11L);
                }
                if (groupId == recycledShardGroupId) {
                    throw new DdlException("arbitrary message",
                            new StarClientException(StatusCode.NOT_EXIST, "arbitrary cause message"));
                }
                return Lists.newArrayList();
            }

            @Mock
            public void deleteShards(Set<Long> shardIds) {
                deletedShardIds.addAll(shardIds);
            }
        };

        Assertions.assertTrue(starMgrMetaSyncer.syncTableMetaInternal(db, table, false));
        Assertions.assertEquals(new HashSet<>(Lists.newArrayList(11L)), deletedShardIds);
    }

    @Test
    @Disabled
    public void testSyncTableMeta() throws Exception {
        long dbId = 100;
        long tableId = 1000;
        List<Long> shards = new ArrayList<>();

        new MockUp<GlobalStateMgr>() {
            @Mock
            public Database getDb(String dbName) {
                return new Database(dbId, dbName);
            }

            @Mock
            public Database getDb(long id) {
                return new Database(id, "aaa");
            }

            @Mock
            public List<Long> getDbIds() {
                return Lists.newArrayList(dbId);
            }
        };

        List<Column> baseSchema = new ArrayList<>();
        KeysType keysType = KeysType.AGG_KEYS;
        PartitionInfo partitionInfo = new PartitionInfo(PartitionType.RANGE);
        DistributionInfo defaultDistributionInfo = new HashDistributionInfo();
        Table table = new LakeTable(tableId, "bbb", baseSchema, keysType, partitionInfo, defaultDistributionInfo);

        new MockUp<Database>() {
            @Mock
            public Table getTable(String tableName) {
                return table;
            }

            @Mock
            public Table getTable(long tableId) {
                return table;
            }

            @Mock
            public List<Table> getTables() {
                return Lists.newArrayList(table);
            }
        };

        new MockUp<MaterializedIndex>() {
            @Mock
            public List<Tablet> getTablets() {
                List<Tablet> tablets = new ArrayList<>();
                tablets.add(new LakeTablet(111));
                tablets.add(new LakeTablet(222));
                tablets.add(new LakeTablet(333));
                return tablets;
            }
        };

        new MockUp<PhysicalPartition>() {
            @Mock
            public long getShardGroupId() {
                return 444;
            }
        };

        new MockUp<StarOSAgent>() {
            @Mock
            public List<Long> listShard(long groupId) throws DdlException {
                return shards;
            }

            @Mock
            public void deleteShards(Set<Long> shardIds) throws DdlException {
                shards.removeAll(shardIds);
            }
        };

        new MockUp<ColocateTableIndex>() {
            @Mock
            public boolean isMetaGroupColocateTable(long tableId) {
                return true;
            }

            @Mock
            public void updateLakeTableColocationInfo(OlapTable olapTable, boolean isJoin,
                                                      GroupId expectGroupId) throws DdlException {
                return;
            }
        };

        new MockUp<SystemInfoService>() {
            @Mock
            public ComputeNode getBackendOrComputeNode(long nodeId) {
                return null;
            }
        };

        shards.clear();
        shards.add(111L);
        shards.add(222L);
        shards.add(333L);
        starMgrMetaSyncer.syncTableMeta("db", "table", true);
        Assertions.assertEquals(3, shards.size());

        shards.clear();
        shards.add(111L);
        shards.add(222L);
        shards.add(333L);
        shards.add(444L);
        starMgrMetaSyncer.syncTableMetaAndColocationInfo();
        Assertions.assertEquals(3, shards.size());
        Assertions.assertEquals((long) shards.get(0), 111L);
        Assertions.assertEquals((long) shards.get(1), 222L);
        Assertions.assertEquals((long) shards.get(2), 333L);
    }

    @Test
    public void testDeleteTabletsIgnoreInvalidArgumentError() {
        Config.shard_group_clean_threshold_sec = 0;
        long groupIdToClear = shardGroupId + 1;
        List<Long> allShardGroupId = Lists.newArrayList(groupIdToClear);
        // build shardGroupInfos
        List<Long> allShardIds = Stream.of(1000L, 1001L, 1002L, 1003L).collect(Collectors.toList());
        int numOfShards = allShardIds.size();
        List<ShardGroupInfo> shardGroupInfos = new ArrayList<>();
        for (long groupId : allShardGroupId) {
            ShardGroupInfo info = ShardGroupInfo.newBuilder()
                    .setGroupId(groupId)
                    .putLabels("tableId", String.valueOf(6L))
                    .putLabels("dbId", String.valueOf(66L))
                    .putLabels("partitionId", String.valueOf(666L))
                    .putLabels("indexId", String.valueOf(6666L))
                    .putProperties("createTime", String.valueOf(System.currentTimeMillis() - 86400 * 1000))
                    .addAllShardIds(allShardIds)
                    .build();
            shardGroupInfos.add(info);
        }

        new MockUp<StarOSAgent>() {
            @Mock
            public void deleteShardGroup(List<Long> groupIds) throws
                    StarClientException {
                allShardGroupId.removeAll(groupIds);
                for (long groupId : groupIds) {
                    shardGroupInfos.removeIf(item -> item.getGroupId() == groupId);
                }
            }

            @Mock
            public StarOSAgent.ListShardGroupResult listShardGroup(long startGroupId) {
                return new StarOSAgent.ListShardGroupResult(shardGroupInfos, 0L);
            }

            @Mock
            public List<ShardInfo> listShardInfo(long groupId) {
                return groupId == groupIdToClear ? toShardInfos(allShardIds) : Lists.newArrayList();
            }

            @Mock
            public void deleteShards(Set<Long> shardIds) throws DdlException {
                allShardIds.removeAll(shardIds);
            }
        };

        new MockUp<WarehouseComputeResourceProvider>() {
            @Mock
            public boolean isResourceAvailable(ComputeResource computeResource) {
                return true;
            }
        };

        new MockUp<BrpcProxy>() {
            @Mock
            public LakeService getLakeService(String host, int port) throws RpcException {
                return new PseudoBackend.PseudoLakeService();
            }
        };

        new MockUp<PseudoBackend.PseudoLakeService>() {
            @Mock
            Future<DeleteTabletResponse> deleteTablet(DeleteTabletRequest request) {
                DeleteTabletResponse resp = new DeleteTabletResponse();
                resp.status = new StatusPB();
                resp.status.statusCode = TStatusCode.INTERNAL_ERROR.getValue();
                resp.failedTablets = new ArrayList<>(request.tabletIds);
                return CompletableFuture.completedFuture(resp);
            }
        };
        Deencapsulation.invoke(starMgrMetaSyncer, "deleteUnusedShardAndShardGroup");
        // No shards deleted
        Assertions.assertEquals(numOfShards, allShardIds.size());

        new MockUp<PseudoBackend.PseudoLakeService>() {
            @Mock
            Future<DeleteTabletResponse> deleteTablet(DeleteTabletRequest request) {
                DeleteTabletResponse resp = new DeleteTabletResponse();
                resp.status = new StatusPB();
                resp.status.statusCode = TStatusCode.INVALID_ARGUMENT.getValue();
                resp.failedTablets = new ArrayList<>(request.tabletIds);
                return CompletableFuture.completedFuture(resp);
            }
        };
        Deencapsulation.invoke(starMgrMetaSyncer, "deleteUnusedShardAndShardGroup");
        // can delete the shards, because the error is INVALID_ARGUMENT
        Assertions.assertEquals(0, allShardIds.size());
    }

    @Test
    public void testDeleteTabletWithExceptionNoCleanUp(@Mocked BrpcProxy brpcProxy)
            throws ExecutionException, InterruptedException {
        Config.shard_group_clean_threshold_sec = 0;
        long groupIdToClear = shardGroupId + 1;
        List<Long> allShardGroupId = Lists.newArrayList(groupIdToClear);
        // build shardGroupInfos
        List<Long> allShardIds = Stream.of(1000L, 1001L, 1002L, 1003L).collect(Collectors.toList());
        int numOfShards = allShardIds.size();
        List<ShardGroupInfo> shardGroupInfos = new ArrayList<>();
        for (long groupId : allShardGroupId) {
            ShardGroupInfo info = ShardGroupInfo.newBuilder()
                    .setGroupId(groupId)
                    .putLabels("tableId", String.valueOf(6L))
                    .putLabels("dbId", String.valueOf(66L))
                    .putLabels("partitionId", String.valueOf(666L))
                    .putLabels("indexId", String.valueOf(6666L))
                    .putProperties("createTime", String.valueOf(System.currentTimeMillis() - 86400 * 1000))
                    .addAllShardIds(allShardIds)
                    .build();
            shardGroupInfos.add(info);
        }

        new MockUp<StarOSAgent>() {
            @Mock
            public void deleteShardGroup(List<Long> groupIds) throws
                    StarClientException {
                allShardGroupId.removeAll(groupIds);
                for (long groupId : groupIds) {
                    shardGroupInfos.removeIf(item -> item.getGroupId() == groupId);
                }
            }

            @Mock
            public StarOSAgent.ListShardGroupResult listShardGroup(long startGroupId) {
                return new StarOSAgent.ListShardGroupResult(shardGroupInfos, 0L);
            }

            @Mock
            public List<ShardInfo> listShardInfo(long groupId) {
                return groupId == groupIdToClear ? toShardInfos(allShardIds) : Lists.newArrayList();
            }

            @Mock
            public void deleteShards(Set<Long> shardIds) throws DdlException {
                allShardIds.removeAll(shardIds);
            }
        };

        new MockUp<WarehouseComputeResourceProvider>() {
            @Mock
            public boolean isResourceAvailable(ComputeResource computeResource) {
                return true;
            }
        };

        PseudoBackend.PseudoLakeService lakeService = new PseudoBackend.PseudoLakeService();
        new MockUp<BrpcProxy>() {
            @Mock
            public LakeService getLakeService(String host, int port) throws RpcException {
                return lakeService;
            }
        };
        new Expectations(lakeService) {
            {
                lakeService.deleteTablet((DeleteTabletRequest) any);
                result = new RpcException("127.0.0.1", "mocked rpc exception");
            }
        };

        Deencapsulation.invoke(starMgrMetaSyncer, "deleteUnusedShardAndShardGroup");
        // No shards deleted
        Assertions.assertEquals(numOfShards, allShardIds.size());


        Future<DeleteTabletResponse> future = new CompletableFuture<>();
        new Expectations(lakeService) {
            {
                lakeService.deleteTablet((DeleteTabletRequest) any);
                result = future;
            }
        };
        new Expectations(future) {
            {
                future.get();
                result = new InterruptedException();
                result = new Exception();
            }
        };
        Deencapsulation.invoke(starMgrMetaSyncer, "deleteUnusedShardAndShardGroup");
        // No shards deleted
        Assertions.assertEquals(numOfShards, allShardIds.size());
    }

    @Test
    public void testDeleteShardAndShardGroupWithForceAndGetShardException() {
        boolean oldValue = Config.meta_sync_force_delete_shard_meta;
        Config.meta_sync_force_delete_shard_meta = true;
        Config.shard_group_clean_threshold_sec = 0;
        long groupIdToClear = shardGroupId + 1;
        // build shardGroupInfos
        List<Long> allShardIds = Stream.of(1000L, 1001L, 1002L, 1003L).collect(Collectors.toList());
        List<ShardGroupInfo> shardGroupInfos = new ArrayList<>();
        ShardGroupInfo info = ShardGroupInfo.newBuilder()
                .setGroupId(groupIdToClear)
                .putLabels("tableId", String.valueOf(6L))
                .putLabels("dbId", String.valueOf(66L))
                .putLabels("partitionId", String.valueOf(666L))
                .putLabels("indexId", String.valueOf(6666L))
                .putProperties("createTime", String.valueOf(System.currentTimeMillis() - 86400 * 1000))
                .addAllShardIds(allShardIds)
                .build();
        shardGroupInfos.add(info);

        // case get shard info failed, should also delete shards
        {
            new MockUp<StarOSAgent>() {
                @Mock
                public StarOSAgent.ListShardGroupResult listShardGroup(long startGroupId) {
                    return new StarOSAgent.ListShardGroupResult(shardGroupInfos, 0L);
                }

                @Mock
                public List<ShardInfo> listShardInfo(long groupId) {
                    return toShardInfos(allShardIds);
                }

                @Mock
                public void deleteShards(Set<Long> shardIds) {
                    allShardIds.removeAll(shardIds);
                }

                @Mock
                public ShardInfo getShardInfo(long shardId, long workerGroupId) throws StarClientException {
                    throw new StarClientException(StatusCode.INTERNAL, "failed to get shard info");
                }
            };

            Deencapsulation.invoke(starMgrMetaSyncer, "deleteUnusedShardAndShardGroup");
            Assertions.assertEquals(0, allShardIds.size());
        }
        Config.meta_sync_force_delete_shard_meta = oldValue;
    }

    @Test
    public void testDeleteShardAndShardGroupWithForceAndDeleteException() {
        boolean oldValue = Config.meta_sync_force_delete_shard_meta;
        Config.meta_sync_force_delete_shard_meta = true;
        Config.shard_group_clean_threshold_sec = 0;
        long groupIdToClear = shardGroupId + 1;
        // build shardGroupInfos
        List<Long> allShardIds = Stream.of(1000L, 1001L, 1002L, 1003L).collect(Collectors.toList());
        List<ShardGroupInfo> shardGroupInfos = new ArrayList<>();
        ShardGroupInfo info = ShardGroupInfo.newBuilder()
                .setGroupId(groupIdToClear)
                .putLabels("tableId", String.valueOf(6L))
                .putLabels("dbId", String.valueOf(66L))
                .putLabels("partitionId", String.valueOf(666L))
                .putLabels("indexId", String.valueOf(6666L))
                .putProperties("createTime", String.valueOf(System.currentTimeMillis() - 86400 * 1000))
                .addAllShardIds(allShardIds)
                .build();
        shardGroupInfos.add(info);
        // case: delete shards failed, should also delete shards
        {
            new MockUp<StarOSAgent>() {
                @Mock
                public StarOSAgent.ListShardGroupResult listShardGroup(long startGroupId) {
                    return new StarOSAgent.ListShardGroupResult(shardGroupInfos, 0L);
                }

                @Mock
                public List<ShardInfo> listShardInfo(long groupId) {
                    return toShardInfos(allShardIds);
                }

                @Mock
                public void deleteShards(Set<Long> shardIds) throws DdlException {
                    throw new DdlException("delete shard failed..");
                }

                @Mock
                public ShardInfo getShardInfo(long shardId, long workerGroupId) throws StarClientException {
                    ShardInfo.Builder builder = ShardInfo.newBuilder();
                    builder.setShardId(1000L);

                    FilePathInfo.Builder filePathBuilder = FilePathInfo.newBuilder();
                    FileStoreInfo.Builder fsBuilder = filePathBuilder.getFsInfoBuilder();

                    S3FileStoreInfo.Builder s3FsBuilder = fsBuilder.getS3FsInfoBuilder();
                    s3FsBuilder.setBucket("test-bucket");
                    s3FsBuilder.setRegion("test-region");

                    fsBuilder.setFsType(FileStoreType.S3);
                    fsBuilder.setFsKey("test-bucket");
                    fsBuilder.setS3FsInfo(s3FsBuilder.build());
                    FileStoreInfo fsInfo = fsBuilder.build();

                    filePathBuilder.setFsInfo(fsInfo);
                    filePathBuilder.setFullPath("s3://test-bucket/1/");

                    builder.setFilePath(filePathBuilder);
                    return builder.build();
                }
            };

            Deencapsulation.invoke(starMgrMetaSyncer, "deleteUnusedShardAndShardGroup");
            Assertions.assertEquals(4, allShardIds.size());
        }
        Config.meta_sync_force_delete_shard_meta = oldValue;
    }

    @Test
    public void testDeleteShardAndShardGroupWithForce() {
        boolean oldValue = Config.meta_sync_force_delete_shard_meta;
        Config.meta_sync_force_delete_shard_meta = true;
        Config.shard_group_clean_threshold_sec = 0;
        long groupIdToClear = shardGroupId + 1;
        // build shardGroupInfos
        List<Long> allShardIds = Stream.of(1000L, 1001L, 1002L, 1003L).collect(Collectors.toList());
        List<ShardGroupInfo> shardGroupInfos = new ArrayList<>();
        ShardGroupInfo info = ShardGroupInfo.newBuilder()
                .setGroupId(groupIdToClear)
                .putLabels("tableId", String.valueOf(6L))
                .putLabels("dbId", String.valueOf(66L))
                .putLabels("partitionId", String.valueOf(666L))
                .putLabels("indexId", String.valueOf(6666L))
                .putProperties("createTime", String.valueOf(System.currentTimeMillis() - 86400 * 1000))
                .addAllShardIds(allShardIds)
                .build();
        shardGroupInfos.add(info);
        // iterate 1: delete all shards
        new MockUp<StarOSAgent>() {
            @Mock
            public StarOSAgent.ListShardGroupResult listShardGroup(long startGroupId) {
                return new StarOSAgent.ListShardGroupResult(shardGroupInfos, 0L);
            }

            @Mock
            public List<ShardInfo> listShardInfo(long groupId) {
                return toShardInfos(allShardIds);
            }

            @Mock
            public void deleteShards(Set<Long> shardIds) {
                allShardIds.removeAll(shardIds);
            }

            @Mock
            public ShardInfo getShardInfo(long shardId, long workerGroupId) throws StarClientException {
                ShardInfo.Builder builder = ShardInfo.newBuilder();
                builder.setShardId(1000L);

                FilePathInfo.Builder filePathBuilder = FilePathInfo.newBuilder();
                FileStoreInfo.Builder fsBuilder = filePathBuilder.getFsInfoBuilder();

                S3FileStoreInfo.Builder s3FsBuilder = fsBuilder.getS3FsInfoBuilder();
                s3FsBuilder.setBucket("test-bucket");
                s3FsBuilder.setRegion("test-region");

                fsBuilder.setFsType(FileStoreType.S3);
                fsBuilder.setFsKey("test-bucket");
                fsBuilder.setS3FsInfo(s3FsBuilder.build());
                FileStoreInfo fsInfo = fsBuilder.build();

                filePathBuilder.setFsInfo(fsInfo);
                filePathBuilder.setFullPath("s3://test-bucket/1/");

                builder.setFilePath(filePathBuilder);
                return builder.build();
            }
        };

        Deencapsulation.invoke(starMgrMetaSyncer, "deleteUnusedShardAndShardGroup");
        Assertions.assertEquals(0, allShardIds.size());


        // iterate 2: delete empty group (shards has been deleted by iterate 1)
        new MockUp<StarOSAgent>() {
            @Mock
            public void deleteShardGroup(List<Long> groupIds) throws StarClientException {
                for (long groupId : groupIds) {
                    shardGroupInfos.removeIf(item -> item.getGroupId() == groupId);
                }
            }
        };
        Deencapsulation.invoke(starMgrMetaSyncer, "deleteUnusedShardAndShardGroup");
        Assertions.assertEquals(0, shardGroupInfos.size());

        Config.meta_sync_force_delete_shard_meta = oldValue;
    }

    // A range-colocate PACK shard group lives in ColocateRangeMgr (surfaced via
    // getAllPackShardGroupIds), not on any PhysicalPartition. It must be reported as FE-known
    // and never reaped by deleteUnusedShardAndShardGroup, even when older than the threshold.
    @Test
    public void testPackShardGroupNotReapedWhenStillReferenced() {
        boolean oldForceDelete = Config.meta_sync_force_delete_shard_meta;
        long oldCleanThreshold = Config.shard_group_clean_threshold_sec;
        Config.meta_sync_force_delete_shard_meta = false;
        Config.shard_group_clean_threshold_sec = 0;

        long packGroupId = 7777L;
        packShardGroupIds.add(packGroupId);

        // The PACK group id must be part of the FE-known shard group set.
        Set<Long> feKnown = starMgrMetaSyncer.getAllPartitionShardGroupId(new HashSet<>());
        Assertions.assertTrue(feKnown.contains(packGroupId));

        // An old PACK group present in StarOS must NOT be selected for deletion.
        List<ShardGroupInfo> shardGroupInfos = new ArrayList<>();
        shardGroupInfos.add(ShardGroupInfo.newBuilder()
                .setGroupId(packGroupId)
                .putLabels("tableId", String.valueOf(6L))
                .putLabels("dbId", String.valueOf(66L))
                .putLabels("partitionId", String.valueOf(0L))
                .putLabels("indexId", String.valueOf(0L))
                .putProperties("createTime", String.valueOf(System.currentTimeMillis() - 86400 * 1000))
                .build());
        List<Long> deletedGroups = new ArrayList<>();
        new MockUp<StarOSAgent>() {
            @Mock
            public StarOSAgent.ListShardGroupResult listShardGroup(long startGroupId) {
                return new StarOSAgent.ListShardGroupResult(shardGroupInfos, 0L);
            }

            @Mock
            public List<ShardInfo> listShardInfo(long groupId) {
                return Lists.newArrayList();
            }

            @Mock
            public void deleteShardGroup(List<Long> groupIds) {
                deletedGroups.addAll(groupIds);
            }
        };

        Deencapsulation.invoke(starMgrMetaSyncer, "deleteUnusedShardAndShardGroup");
        Assertions.assertFalse(deletedGroups.contains(packGroupId));
        Assertions.assertEquals(1, shardGroupInfos.size());

        Config.meta_sync_force_delete_shard_meta = oldForceDelete;
        Config.shard_group_clean_threshold_sec = oldCleanThreshold;
    }

    // A reshard leaves the pre-split parent shard group orphaned in StarOS. While an unexpired
    // automated snapshot covers the pre-reshard state, deleteUnusedShardAndShardGroup must not reap
    // it; once every covering snapshot expires it is reaped normally.
    @Test
    public void testReshardParentShardGroupRetainedByClusterSnapshot() {
        boolean oldForceDelete = Config.meta_sync_force_delete_shard_meta;
        long oldCleanThreshold = Config.shard_group_clean_threshold_sec;
        Config.meta_sync_force_delete_shard_meta = false;
        Config.shard_group_clean_threshold_sec = 0;

        long reshardTableId = 6L;
        long orphanGroupId = shardGroupId + 100; // not part of the FE-known shard group set

        SplitTabletJob reshardJob = new SplitTabletJob(1L, 66L, reshardTableId, Map.of());
        Deencapsulation.setField(reshardJob, "jobState", TabletReshardJob.JobState.FINISHED);
        Deencapsulation.setField(reshardJob, "finishedTimeMs", 1000L);
        tabletReshardJobMgr.getTabletReshardJobs().put(reshardJob.getJobId(), reshardJob);

        List<ShardGroupInfo> shardGroupInfos = new ArrayList<>();
        shardGroupInfos.add(ShardGroupInfo.newBuilder()
                .setGroupId(orphanGroupId)
                .putLabels("tableId", String.valueOf(reshardTableId))
                .putLabels("dbId", String.valueOf(66L))
                .putLabels("partitionId", String.valueOf(666L))
                .putLabels("indexId", String.valueOf(6666L))
                .putProperties("createTime", String.valueOf(System.currentTimeMillis() - 86400 * 1000))
                .build());
        List<Long> deletedGroups = new ArrayList<>();
        new MockUp<StarOSAgent>() {
            @Mock
            public StarOSAgent.ListShardGroupResult listShardGroup(long startGroupId) {
                return new StarOSAgent.ListShardGroupResult(shardGroupInfos, 0L);
            }

            @Mock
            public List<ShardInfo> listShardInfo(long groupId) {
                return Lists.newArrayList();
            }

            @Mock
            public void deleteShardGroup(List<Long> groupIds) {
                deletedGroups.addAll(groupIds);
            }
        };

        MaterializedViewHandler rollupHandler = new MaterializedViewHandler();
        SchemaChangeHandler schemaChangeHandler = new SchemaChangeHandler();
        new MockUp<GlobalStateMgr>() {
            @Mock
            public MaterializedViewHandler getRollupHandler() {
                return rollupHandler;
            }

            @Mock
            public SchemaChangeHandler getSchemaChangeHandler() {
                return schemaChangeHandler;
            }
        };

        final long[] boundary = {0L};
        new MockUp<ClusterSnapshotMgr>() {
            @Mock
            public boolean isAutomatedSnapshotOn() {
                return true;
            }

            @Mock
            public long getSafeDeletionTimeMs() {
                return boundary[0];
            }
        };

        // Covered by an unexpired automated snapshot (reshard finished at/after the boundary): retained.
        boundary[0] = 1000L;
        Deencapsulation.invoke(starMgrMetaSyncer, "deleteUnusedShardAndShardGroup");
        Assertions.assertFalse(deletedGroups.contains(orphanGroupId));

        // Every covering snapshot expired (reshard finished before the boundary): reaped.
        boundary[0] = 2000L;
        Deencapsulation.invoke(starMgrMetaSyncer, "deleteUnusedShardAndShardGroup");
        Assertions.assertTrue(deletedGroups.contains(orphanGroupId));

        Config.meta_sync_force_delete_shard_meta = oldForceDelete;
        Config.shard_group_clean_threshold_sec = oldCleanThreshold;
    }

    @Test
    public void testDeleteShardAndShardGroupWithoutForce() {
        boolean oldValue = Config.meta_sync_force_delete_shard_meta;
        Config.meta_sync_force_delete_shard_meta = false;
        Config.shard_group_clean_threshold_sec = 0;
        long groupIdToClear = shardGroupId + 1;
        // build shardGroupInfos
        List<Long> allShardIds = Stream.of(1000L, 1001L, 1002L, 1003L).collect(Collectors.toList());
        int numOfShards = allShardIds.size();
        List<ShardGroupInfo> shardGroupInfos = new ArrayList<>();
        ShardGroupInfo info = ShardGroupInfo.newBuilder()
                .setGroupId(groupIdToClear)
                .putLabels("tableId", String.valueOf(6L))
                .putLabels("dbId", String.valueOf(66L))
                .putLabels("partitionId", String.valueOf(666L))
                .putLabels("indexId", String.valueOf(6666L))
                .putProperties("createTime", String.valueOf(System.currentTimeMillis() - 86400 * 1000))
                .addAllShardIds(allShardIds)
                .build();
        shardGroupInfos.add(info);

        new MockUp<StarOSAgent>() {
            @Mock
            public void deleteShardGroup(List<Long> groupIds) {
                for (long groupId : groupIds) {
                    shardGroupInfos.removeIf(item -> item.getGroupId() == groupId);
                }
            }

            @Mock
            public StarOSAgent.ListShardGroupResult listShardGroup(long startGroupId) {
                return new StarOSAgent.ListShardGroupResult(shardGroupInfos, 0L);
            }

            @Mock
            public List<ShardInfo> listShardInfo(long groupId) {
                return groupId == groupIdToClear ? toShardInfos(allShardIds) : Lists.newArrayList();
            }

            @Mock
            public void deleteShards(Set<Long> shardIds) {
                allShardIds.removeAll(shardIds);
            }
        };

        new MockUp<BrpcProxy>() {
            @Mock
            public LakeService getLakeService(String host, int port) throws RpcException {
                return new PseudoBackend.PseudoLakeService();
            }
        };

        new MockUp<PseudoBackend.PseudoLakeService>() {
            @Mock
            Future<DeleteTabletResponse> deleteTablet(DeleteTabletRequest request) {
                DeleteTabletResponse resp = new DeleteTabletResponse();
                resp.status = new StatusPB();
                resp.status.statusCode = TStatusCode.INTERNAL_ERROR.getValue();
                resp.failedTablets = new ArrayList<>(request.tabletIds);
                return CompletableFuture.completedFuture(resp);
            }
        };
        Deencapsulation.invoke(starMgrMetaSyncer, "deleteUnusedShardAndShardGroup");
        // No shards deleted
        Assertions.assertEquals(numOfShards, allShardIds.size());

        Config.meta_sync_force_delete_shard_meta = oldValue;
    }

    @Test
    public void testSyncTableMetaInternal() throws Exception {
        long dbId = 100;
        long tableId = 1000;
        List<Long> shards = new ArrayList<>();
        Database db = new Database(dbId, "db");

        new MockUp<GlobalStateMgr>() {
            @Mock
            public Database getDb(String dbName) {
                return db;
            }

            @Mock
            public Database getDb(long id) {
                return db;
            }

            @Mock
            public List<Long> getDbIds() {
                return Lists.newArrayList(dbId);
            }
        };

        List<Column> baseSchema = new ArrayList<>();
        KeysType keysType = KeysType.AGG_KEYS;
        PartitionInfo partitionInfo = new PartitionInfo(PartitionType.RANGE);
        DistributionInfo defaultDistributionInfo = new HashDistributionInfo();
        Table table = new LakeTable(tableId, "bbb", baseSchema, keysType, partitionInfo, defaultDistributionInfo);

        new MockUp<Database>() {
            @Mock
            public Table getTable(String tableName) {
                return table;
            }

            @Mock
            public Table getTable(long tableId) {
                return table;
            }

            @Mock
            public List<Table> getTables() {
                return Lists.newArrayList(table);
            }
        };

        new MockUp<MaterializedIndex>() {
            @Mock
            public List<Tablet> getTablets() {
                List<Tablet> tablets = new ArrayList<>();
                tablets.add(new LakeTablet(111));
                tablets.add(new LakeTablet(222));
                tablets.add(new LakeTablet(333));
                return tablets;
            }
        };

        new MockUp<PhysicalPartition>() {
            @Mock
            public long getShardGroupId() {
                return 444;
            }
        };

        new MockUp<StarOSAgent>() {
            @Mock
            public List<Long> listShard(long groupId) throws DdlException {
                return shards;
            }

            @Mock
            public void deleteShards(Set<Long> shardIds) throws DdlException {
                shards.removeAll(shardIds);
            }
        };

        new MockUp<ColocateTableIndex>() {
            @Mock
            public boolean isMetaGroupColocateTable(long tableId) {
                return true;
            }

            @Mock
            public void updateLakeTableColocationInfo(OlapTable olapTable, boolean isJoin,
                                                      GroupId expectGroupId) throws DdlException {
                return;
            }
        };

        new MockUp<SystemInfoService>() {
            @Mock
            public ComputeNode getBackendOrComputeNode(long nodeId) {
                return null;
            }
        };

        shards.clear();
        shards.add(111L);
        shards.add(222L);
        shards.add(333L);
        shards.add(555L);
        // no node can delete the data, so the shard stays for the next round
        Assertions.assertFalse(starMgrMetaSyncer.syncTableMetaInternal(db, (OlapTable) table, true));
        Assertions.assertEquals(4, shards.size());

        // test aggregator
        new MockUp<LakeAggregator>() {
            @Mock
            public static ComputeNode chooseAggregatorNode(ComputeResource computeResource,
                                                           java.util.Collection<ComputeNode> candidateNodes) {
                return null;
            }
        };
        shards.clear();
        shards.add(111L);
        shards.add(222L);
        shards.add(333L);
        shards.add(555L);
        OlapTable olapTable = (OlapTable) table;
        olapTable.setFileBundling(true);
        Assertions.assertFalse(starMgrMetaSyncer.syncTableMetaInternal(db, olapTable, true));
        Assertions.assertEquals(4, shards.size());

        shards.clear();
        shards.add(111L);
        shards.add(222L);
        shards.add(333L);
        shards.add(555L);
        new MockUp<ClusterSnapshotMgr>() {
            @Mock
            public boolean isMaterializedIndexInClusterSnapshotInfo(
                    long dbId, long tableId, long partId, long physicalPartId, long indexId) {
                return tableId == 4245L;
            }

            @Mock
            public boolean isShardGroupIdInClusterSnapshotInfo(
                    long dbId, long tableId, long partId, long physicalPartId, long shardGroupId) {
                return tableId == 5424L;
            }
        };
        long oldTblId = table.getId();
        table.setId(4245L);
        Assertions.assertTrue(!starMgrMetaSyncer.syncTableMetaInternal(db, (OlapTable) table, true));
        Assertions.assertEquals(4, shards.size());

        table.setId(5424L);
        Assertions.assertTrue(!starMgrMetaSyncer.syncTableMetaInternal(db, (OlapTable) table, true));
        Assertions.assertEquals(4, shards.size());

        table.setId(oldTblId);
    }

    private static MaterializedIndex newIndex(long indexId, long shardGroupId, long... tabletIds) {
        MaterializedIndex index = new MaterializedIndex(indexId, MaterializedIndex.IndexState.NORMAL, shardGroupId);
        for (long tabletId : tabletIds) {
            index.addTablet(new LakeTablet(tabletId), null, false);
        }
        return index;
    }

    // A physical partition that returns its indexes in exactly the given order.
    private static PhysicalPartition newPhysicalPartition(long id, MaterializedIndex... indexes) {
        return new PhysicalPartition(id, 100L, indexes[0]) {
            @Override
            public List<MaterializedIndex> getAllMaterializedIndices(MaterializedIndex.IndexExtState extState) {
                return Lists.newArrayList(indexes);
            }
        };
    }

    // Syncs a table with the given physical partitions against the given StarMgr shard groups. Checks which shards are
    // deleted, and that each shard group is listed exactly once.
    private void syncAndCheckDeletedShards(Set<Long> expectedDeletedShards, Map<Long, List<Long>> groupToShards,
                                           PhysicalPartition... physicalPartitions) throws Exception {
        long dbId = 100L;
        long tableId = 1000L;
        Database db = new Database(dbId, "db");
        OlapTable table = new LakeTable(tableId, "table", new ArrayList<>(), KeysType.PRIMARY_KEYS,
                new PartitionInfo(PartitionType.RANGE), new HashDistributionInfo());
        Partition partition = new Partition(100L, "p", new HashDistributionInfo()) {
            @Override
            public Collection<PhysicalPartition> getSubPartitions() {
                return Lists.newArrayList(physicalPartitions);
            }
        };

        new Expectations(localMetastore) {{
                localMetastore.getTable(dbId, tableId);
                minTimes = 0;
                result = table;

                localMetastore.getAllPartitionsIncludeRecycleBin((OlapTable) any);
                minTimes = 0;
                result = Lists.newArrayList(partition);
            }};

        List<Long> listedGroups = new ArrayList<>();
        Set<Long> deletedShards = new HashSet<>();
        new MockUp<StarOSAgent>() {
            @Mock
            public List<Long> listShard(long groupId) {
                listedGroups.add(groupId);
                return groupToShards.get(groupId);
            }

            @Mock
            public void deleteShards(Set<Long> shardIds) {
                deletedShards.addAll(shardIds);
            }
        };

        boolean changed = starMgrMetaSyncer.syncTableMetaInternal(db, table, false);

        Assertions.assertEquals(expectedDeletedShards, deletedShards);
        Assertions.assertEquals(!expectedDeletedShards.isEmpty(), changed);
        Collections.sort(listedGroups);
        Assertions.assertEquals(new ArrayList<>(new TreeMap<>(groupToShards).keySet()), listedGroups);
    }

    // A superseded split parent can stay on the partition after its shards are gone from StarMgr, e.g. when a split
    // finished by a version that removed the parent at once is replayed. The live children must survive whichever
    // index is visited first.
    @Test
    public void testSyncTableMetaKeepsSplitChildrenWhenParentShardsAreGone() throws Exception {
        MaterializedIndex parent = newIndex(300L, 200L, 1L);
        MaterializedIndex children = newIndex(301L, 200L, 11L, 12L);
        Map<Long, List<Long>> groupToShards = Map.of(200L, List.of(11L, 12L));

        syncAndCheckDeletedShards(Set.of(), groupToShards, newPhysicalPartition(101L, parent, children));
        syncAndCheckDeletedShards(Set.of(), groupToShards, newPhysicalPartition(101L, children, parent));
    }

    @Test
    public void testSyncTableMetaKeepsChildrenOfRepeatedSplits() throws Exception {
        MaterializedIndex first = newIndex(300L, 200L, 1L);
        MaterializedIndex second = newIndex(301L, 200L, 11L, 12L);
        MaterializedIndex latest = newIndex(302L, 200L, 21L, 22L, 23L);

        for (List<MaterializedIndex> order : Collections2.permutations(List.of(first, second, latest))) {
            PhysicalPartition partition = newPhysicalPartition(101L, order.toArray(new MaterializedIndex[0]));
            syncAndCheckDeletedShards(Set.of(), Map.of(200L, List.of(21L, 22L, 23L)), partition);
            // 99 is not on any index, so it is still reclaimed.
            syncAndCheckDeletedShards(Set.of(99L), Map.of(200L, List.of(21L, 22L, 23L, 99L)), partition);
        }
    }

    // Physical partitions of one logical partition share a shard group; other groups are handled independently.
    @Test
    public void testSyncTableMetaKeepsSplitChildrenAcrossPhysicalPartitions() throws Exception {
        PhysicalPartition split = newPhysicalPartition(101L, newIndex(301L, 200L, 11L, 12L), newIndex(300L, 200L, 1L));
        PhysicalPartition gone = newPhysicalPartition(102L, newIndex(300L, 200L, 2L));
        PhysicalPartition otherGroup = newPhysicalPartition(103L, newIndex(300L, 201L, 3L));

        for (List<PhysicalPartition> order : Collections2.permutations(List.of(split, gone, otherGroup))) {
            syncAndCheckDeletedShards(Set.of(98L), Map.of(200L, List.of(11L, 12L), 201L, List.of(3L, 98L)),
                    order.toArray(new PhysicalPartition[0]));
        }
    }

    // A shard that no visited index holds, while its tablet is still registered, means the comparison missed a live
    // index. Nothing of that shard group may be deleted; other groups are not affected.
    @Test
    public void testSyncTableMetaKeepsShardGroupWithRegisteredTablet() throws Exception {
        PhysicalPartition[] partitions = {newPhysicalPartition(101L, newIndex(300L, 200L, 1L)),
                newPhysicalPartition(102L, newIndex(300L, 201L, 2L))};
        Map<Long, List<Long>> groupToShards = Map.of(200L, List.of(1L, 11L, 12L), 201L, List.of(2L, 98L));

        tabletInvertedIndex.addTablet(11L, new TabletMeta(100L, 1000L, 101L, 301L, TStorageMedium.HDD, true));
        syncAndCheckDeletedShards(Set.of(98L), groupToShards, partitions);

        tabletInvertedIndex.deleteTablet(11L);
        syncAndCheckDeletedShards(Set.of(11L, 12L, 98L), groupToShards, partitions);
    }

    @Test
    public void testSyncTableMetaKeepsShardsWhoseDataIsNotDeleted() throws Exception {
        long dbId = 100L;
        long tableId = 1000L;
        long computeNodeId = 10001L;
        ComputeNode computeNode = new ComputeNode(computeNodeId, "127.0.0.1", 9060);

        MaterializedIndex index = new MaterializedIndex();
        index.setShardGroupId(200L);
        index.getTablets().add(new LakeTablet(10));
        DistributionInfo distributionInfo = new HashDistributionInfo();
        Partition partition = new Partition(101, 201, "p", index, distributionInfo);
        OlapTable table = new LakeTable(tableId, "lake_table", new ArrayList<>(), KeysType.DUP_KEYS,
                new PartitionInfo(PartitionType.RANGE), distributionInfo);
        table.addPartition(partition);
        Database db = new Database(dbId, "db");

        new Expectations(localMetastore) {
            {
                localMetastore.getTable(dbId, tableId);
                minTimes = 0;
                result = table;

                localMetastore.getAllPartitionsIncludeRecycleBin(table);
                minTimes = 0;
                result = Lists.newArrayList(partition);
            }
        };

        // 10 is still used by the table, 11 and 12 are left over
        Set<Long> shards = new HashSet<>(Lists.newArrayList(10L, 11L, 12L));
        new MockUp<StarOSAgent>() {
            @Mock
            public List<Long> listShard(long groupId) {
                return new ArrayList<>(shards);
            }

            @Mock
            public Map<Long, List<Long>> getAllNodeIdsByShards(List<Long> shardIds, long workerGroupId) {
                return shardIds.stream().collect(Collectors.toMap(id -> id, id -> Lists.newArrayList(computeNodeId)));
            }

            @Mock
            public void deleteShards(Set<Long> shardIds) {
                shards.removeAll(shardIds);
            }
        };
        new MockUp<SystemInfoService>() {
            @Mock
            public ComputeNode getBackendOrComputeNode(long nodeId) {
                return computeNode;
            }
        };
        new MockUp<BrpcProxy>() {
            @Mock
            public LakeService getLakeService(String host, int port) {
                return new PseudoBackend.PseudoLakeService();
            }
        };
        List<Set<Long>> requests = new ArrayList<>();
        List<Future<DeleteTabletResponse>> responses = new ArrayList<>();
        new MockUp<PseudoBackend.PseudoLakeService>() {
            @Mock
            Future<DeleteTabletResponse> deleteTablet(DeleteTabletRequest request) {
                requests.add(new HashSet<>(request.tabletIds));
                return responses.remove(0);
            }
        };

        // The node is exiting and stops the deletion
        DeleteTabletResponse cancelled = new DeleteTabletResponse();
        cancelled.status = new StatusPB();
        cancelled.status.statusCode = TStatusCode.CANCELLED.getValue();
        cancelled.failedTablets = Lists.newArrayList(11L, 12L);
        responses.add(CompletableFuture.completedFuture(cancelled));
        Assertions.assertFalse(starMgrMetaSyncer.syncTableMetaInternal(db, table, true));
        Assertions.assertEquals(Set.of(10L, 11L, 12L), shards);

        // The node is killed before it answers
        responses.add(CompletableFuture.failedFuture(new RpcException("127.0.0.1", "connection closed")));
        Assertions.assertFalse(starMgrMetaSyncer.syncTableMetaInternal(db, table, true));
        Assertions.assertEquals(Set.of(10L, 11L, 12L), shards);

        // Only one of the tablets is deleted
        DeleteTabletResponse partial = new DeleteTabletResponse();
        partial.status = new StatusPB();
        partial.status.statusCode = TStatusCode.INTERNAL_ERROR.getValue();
        partial.failedTablets = Lists.newArrayList(12L);
        responses.add(CompletableFuture.completedFuture(partial));
        Assertions.assertTrue(starMgrMetaSyncer.syncTableMetaInternal(db, table, true));
        Assertions.assertEquals(Set.of(10L, 12L), shards);

        // The next round sends the rest again
        DeleteTabletResponse ok = new DeleteTabletResponse();
        ok.status = new StatusPB();
        ok.status.statusCode = TStatusCode.OK.getValue();
        responses.add(CompletableFuture.completedFuture(ok));
        Assertions.assertTrue(starMgrMetaSyncer.syncTableMetaInternal(db, table, true));
        Assertions.assertEquals(Set.of(10L), shards);
        Assertions.assertEquals(
                List.of(Set.of(11L, 12L), Set.of(11L, 12L), Set.of(11L, 12L), Set.of(12L)), requests);

        // The config allows to delete the shard although its data is not deleted
        shards.add(11L);
        cancelled.failedTablets = Lists.newArrayList(11L);
        responses.add(CompletableFuture.completedFuture(cancelled));
        boolean oldValue = Config.meta_sync_force_delete_shard_meta;
        Config.meta_sync_force_delete_shard_meta = true;
        try {
            Assertions.assertTrue(starMgrMetaSyncer.syncTableMetaInternal(db, table, true));
        } finally {
            Config.meta_sync_force_delete_shard_meta = oldValue;
        }
        Assertions.assertEquals(Set.of(10L), shards);
        Assertions.assertEquals(5, requests.size());

        // Without deleting data, the shards go without any request
        shards.add(12L);
        Assertions.assertTrue(starMgrMetaSyncer.syncTableMetaInternal(db, table, false));
        Assertions.assertEquals(Set.of(10L), shards);
        Assertions.assertEquals(5, requests.size());
    }

    @Test
    public void testSyncTableMetaProtectsSharedShardGroupInSnapshot() throws Exception {
        long dbId = 100L;
        long tableId = 1000L;
        long parentId = 100L;
        long oldPhysicalId = 101L;
        long newPhysicalId = 102L;
        long sharedGroupId = 200L;

        Database db = new Database(dbId, "db");
        OlapTable table = new LakeTable(tableId, "table", new ArrayList<>(), KeysType.AGG_KEYS,
                new PartitionInfo(PartitionType.RANGE), new HashDistributionInfo());

        MaterializedIndex oldIndex = new MaterializedIndex(300L,
                MaterializedIndex.IndexState.NORMAL, sharedGroupId);
        oldIndex.addTablet(new LakeTablet(111L), null, false);
        MaterializedIndex newIndex = new MaterializedIndex(300L,
                MaterializedIndex.IndexState.NORMAL, sharedGroupId);
        newIndex.addTablet(new LakeTablet(222L), null, false);

        PhysicalPartition oldPhysical = new PhysicalPartition(oldPhysicalId, parentId, oldIndex);
        PhysicalPartition newPhysical = new PhysicalPartition(newPhysicalId, parentId, newIndex);
        final boolean[] protectByIndex = {false};
        Set<Long> deletedShards = new HashSet<>();
        List<Partition> metastorePartitions = new ArrayList<>();

        new Expectations(localMetastore) {{
                localMetastore.getTable(dbId, tableId);
                minTimes = 0;
                result = table;

                localMetastore.getAllPartitionsIncludeRecycleBin((OlapTable) any);
                minTimes = 0;
                result = metastorePartitions;
            }};

        new MockUp<StarOSAgent>() {
            @Mock
            public List<Long> listShard(long groupId) {
                return Lists.newArrayList(111L, 222L, 333L);
            }

            @Mock
            public void deleteShards(Set<Long> shardIds) {
                deletedShards.addAll(shardIds);
            }
        };

        new MockUp<ClusterSnapshotMgr>() {
            @Mock
            public boolean isMaterializedIndexInClusterSnapshotInfo(
                    long ignoredDbId, long ignoredTableId, long ignoredPartId,
                    long physicalPartId, long ignoredIndexId) {
                return protectByIndex[0] && physicalPartId == oldPhysicalId;
            }

            @Mock
            public boolean isShardGroupIdInClusterSnapshotInfo(
                    long ignoredDbId, long ignoredTableId, long ignoredPartId,
                    long physicalPartId, long ignoredShardGroupId) {
                return !protectByIndex[0] && physicalPartId == oldPhysicalId;
            }
        };

        for (boolean protectByIndexValue : new boolean[] {true, false}) {
            protectByIndex[0] = protectByIndexValue;
            for (List<PhysicalPartition> physicalPartitionOrder :
                    Lists.newArrayList(Lists.newArrayList(oldPhysical, newPhysical),
                            Lists.newArrayList(newPhysical, oldPhysical))) {
                metastorePartitions.clear();
                metastorePartitions.add(new Partition(parentId, "p", new HashDistributionInfo()) {
                    @Override
                    public Collection<PhysicalPartition> getSubPartitions() {
                        return physicalPartitionOrder;
                    }
                });
                deletedShards.clear();

                boolean changed = starMgrMetaSyncer.syncTableMetaInternal(db, table, false);

                Assertions.assertFalse(changed);
                Assertions.assertTrue(deletedShards.isEmpty());
            }
        }
    }

    @Test
    public void testSyncerRejectByClusterSnapshot() {
        final ClusterSnapshotMgr localClusterSnapshotMgr = new ClusterSnapshotMgr();
        final StarMgrMetaSyncer syncer = new StarMgrMetaSyncer();

        new MockUp<GlobalStateMgr>() {
            @Mock
            public ClusterSnapshotMgr getClusterSnapshotMgr() {
                return localClusterSnapshotMgr;
            }
        };

        MaterializedViewHandler rollupHandler = new MaterializedViewHandler();
        SchemaChangeHandler schemaChangeHandler = new SchemaChangeHandler();

        new MockUp<GlobalStateMgr>() {
            @Mock
            public EditLog getEditLog() {
                return editLog;
            }

            @Mock
            public SchemaChangeHandler getSchemaChangeHandler() {
                return schemaChangeHandler;
            }

            @Mock
            public MaterializedViewHandler getRollupHandler() {
                return rollupHandler;
            }
        };

        AlterJobV2 alterjob = new SchemaChangeJobV2(1, 2, 100L, "table3", 100000);
        alterjob.setJobState(AlterJobV2.JobState.FINISHED);
        alterjob.setFinishedTimeMs(1000);
        schemaChangeHandler.addAlterJobV2(alterjob);

        ShardGroupInfo info1 = ShardGroupInfo.newBuilder()
                .setGroupId(99L)
                .putLabels("tableId", String.valueOf(6L))
                .putLabels("dbId", String.valueOf(66L))
                .putLabels("partitionId", String.valueOf(666L))
                .putLabels("indexId", String.valueOf(6666L))
                .putProperties("createTime", String.valueOf(System.currentTimeMillis()))
                .build();
        ShardGroupInfo info2 = ShardGroupInfo.newBuilder()
                .setGroupId(100L)
                .putLabels("tableId", String.valueOf(6L))
                .putLabels("dbId", String.valueOf(66L))
                .putLabels("partitionId", String.valueOf(666L))
                .putLabels("indexId", String.valueOf(6666L))
                .putProperties("createTime", String.valueOf(System.currentTimeMillis()))
                .build();
        List<ShardGroupInfo> shardGroupsInfo = new ArrayList();
        shardGroupsInfo.add(info1);
        shardGroupsInfo.add(info2);
        
        new MockUp<LocalMetastore>() {
            @Mock
            public List<Table> getTablesIncludeRecycleBin(Database db) {
                List<Column> baseSchema = new ArrayList<>();
                KeysType keysType = KeysType.AGG_KEYS;
                PartitionInfo partitionInfo = new PartitionInfo(PartitionType.RANGE);
                DistributionInfo defaultDistributionInfo = new HashDistributionInfo();
                Table table = new LakeTable(100, "lake_table", baseSchema, keysType, partitionInfo, defaultDistributionInfo);
                List<Table> tableList = new ArrayList<>();
                tableList.add(table);
                return tableList;
            }
        };
    
        new MockUp<StarOSAgent>() {
            @Mock
            public StarOSAgent.ListShardGroupResult listShardGroup(long startGroupId) {
                return new StarOSAgent.ListShardGroupResult(shardGroupsInfo, 0L);
            }
        };

        new MockUp<ClusterSnapshotMgr>() {
            @Mock
            public boolean isAutomatedSnapshotOn() {
                return true;
            }
        };

        new MockUp<ClusterSnapshotUtils>() {
            @Mock
            public static void clearClusterSnapshotFromRemote(ClusterSnapshotJob job) {
                return;
            }
        };

        new MockUp<GlobalStateMgr>() {
            @Mock
            public long getNextId() {
                long id = nextId.incrementAndGet();
                return id;
            }
        };

        long oldConfig = Config.shard_group_clean_threshold_sec;
        Config.shard_group_clean_threshold_sec = 0;
        syncer.runAfterLeaseValid();
        ClusterSnapshotJob j3 = localClusterSnapshotMgr.createAutomatedSnapshotJob();
        j3.setState(ClusterSnapshotJobState.FINISHED);
        syncer.runAfterLeaseValid();
        ClusterSnapshotJob j4 = localClusterSnapshotMgr.createAutomatedSnapshotJob();
        j4.setState(ClusterSnapshotJobState.FINISHED);
        syncer.runAfterLeaseValid();
        Config.shard_group_clean_threshold_sec = oldConfig;
    }

    @Test
    public void testStarMgrMetaSyncPerformance() {
        // Before the fix: scale: 500k, time cost: 67s
        // After the fix: scale: 1m, time cost: 0.3s
        int baseSize = 1000_000; // 10^6
        String strNow = String.valueOf(System.currentTimeMillis());
        String str4HrsAgo = String.valueOf(System.currentTimeMillis() - 4 * 3600 * 1000L);
        String str2HrsAgo = String.valueOf(System.currentTimeMillis() - 2 * 3600 * 1000L);

        HashSet<Long> groupIdsInFE = new HashSet<>(baseSize + 100);
        for (long i = 1; i <= baseSize; ++i) {
            groupIdsInFE.add(i);
        }

        long offset = 1000;
        // 1. add a few numbers in groupIdsInFE but not in shardGroupInfos list.
        for (long i = baseSize + offset; i < baseSize + offset + 10; ++i) {
            groupIdsInFE.add(i);
        }

        List<ShardGroupInfo> shardGroupInfos = new ArrayList<>(baseSize + 100);
        for (long i = 1; i <= baseSize; ++i) {
            shardGroupInfos.add(
                    ShardGroupInfo.newBuilder().setGroupId(i)
                    .putLabels("tableId", String.valueOf(6L))
                    .putLabels("dbId", String.valueOf(66L))
                    .putLabels("partitionId", String.valueOf(666L))
                    .putLabels("indexId", String.valueOf(6666L))
                    .putProperties("createTime", strNow).build());
        }

        // 2. add a few numbers in shardGroupInfos but not in groupIdsInFE abd the creation timestamp is NOT expired.
        List<Long> shardGroupSet1 = new ArrayList<>();
        offset += 2000;
        for (long i = baseSize + offset; i < baseSize + offset + 10; ++i) {
            shardGroupSet1.add(i);
            shardGroupInfos.add(
                    ShardGroupInfo.newBuilder().setGroupId(i)
                    .putLabels("tableId", String.valueOf(6L))
                    .putLabels("dbId", String.valueOf(66L))
                    .putLabels("partitionId", String.valueOf(666L))
                    .putLabels("indexId", String.valueOf(6666L))
                    .putProperties("createTime", str4HrsAgo).build());
        }

        // 3. add a few numbers in shardGroupInfos but not in groupIdsInFE and the creation timestamp is expired.
        List<Long> shardGroupSet2 = new ArrayList<>();
        offset += 2000;
        for (long i = baseSize + offset; i < baseSize + offset + 10; ++i) {
            shardGroupSet2.add(i);
            shardGroupInfos.add(
                    ShardGroupInfo.newBuilder().setGroupId(i)
                    .putLabels("tableId", String.valueOf(6L))
                    .putLabels("dbId", String.valueOf(66L))
                    .putLabels("partitionId", String.valueOf(666L))
                    .putLabels("indexId", String.valueOf(6666L))
                    .putProperties("createTime", str2HrsAgo).build());
        }

        List<Long> cleanedGroupIds = new ArrayList<>();

        new MockUp<StarOSAgent>() {
            @Mock
            public StarOSAgent.ListShardGroupResult listShardGroup(long startGroupId) {
                return new StarOSAgent.ListShardGroupResult(shardGroupInfos, 0L);
            }
        };

        new MockUp<StarMgrMetaSyncer>() {
            @Mock
            public int deleteUnusedWorker() {
                // DO NOTHING
                return 0;
            }

            @Mock
            public void syncTableMetaAndColocationInfo() {
                // DO NOTHING
            }

            @Mock
            public Set<Long> getAllPartitionShardGroupId(Set<Long> physicalPartitionIds) {
                return groupIdsInFE;
            }

            @Mock
            public void cleanShardGroupsOfTable(ComputeResource computeResource, List<ShardGroupInfo> expiredGroups,
                                                List<ShardGroupInfo> retainedGroups, Set<Long> livePartitionIds,
                                                StarOSAgent starOSAgent) {
                expiredGroups.forEach(group -> cleanedGroupIds.add(group.getGroupId()));
            }
        };

        long oldConfValue = Config.shard_group_clean_threshold_sec;
        {
            Config.shard_group_clean_threshold_sec = 3 * 3600; // 3 hours
            cleanedGroupIds.clear();
            // shardGroupSet1 will be expired
            long begin = System.currentTimeMillis();
            starMgrMetaSyncer.runAfterLeaseValid();
            long elapse = System.currentTimeMillis() - begin;
            LOG.warn("The check takes {}ms", elapse);
            Assertions.assertTrue(elapse < 5000, String.format("The check takes %dms.", elapse));
            Assertions.assertFalse(cleanedGroupIds.isEmpty());
            Assertions.assertEquals(new HashSet<>(shardGroupSet1), new HashSet<>(cleanedGroupIds));
        }
        {
            Config.shard_group_clean_threshold_sec = 3600; // 1 hour
            cleanedGroupIds.clear();
            // shardGroupSet1 and shardGroupSet2 will be expired
            long begin = System.currentTimeMillis();
            starMgrMetaSyncer.runAfterLeaseValid();
            long elapse = System.currentTimeMillis() - begin;
            LOG.warn("The check takes {}ms", elapse);
            Assertions.assertTrue(elapse < 5000, String.format("The check takes %dms.", elapse));
            Assertions.assertFalse(cleanedGroupIds.isEmpty());
            HashSet<Long> expectedSet = new HashSet<>(shardGroupSet1);
            expectedSet.addAll(shardGroupSet2);
            Assertions.assertEquals(expectedSet, new HashSet<>(cleanedGroupIds));
        }
        Config.shard_group_clean_threshold_sec = oldConfValue;
    }

    @Test
    public void testShardGroupWontBeCleanDueToDelay() {
        // Scenario:
        //  * 3 shardGroups created 2 seconds ago
        //  * shard_group_clean_threshold_sec = 4 seconds
        //  * getAllPartitionShardGroupId() call takes 3 seconds
        // Don't expect the shardGroups to be expired in this round check.
        String str2secsAgo = String.valueOf(System.currentTimeMillis() - 2 * 1000L);

        int size = 3;
        HashSet<Long> groupIds = new HashSet<>();
        List<ShardGroupInfo> shardGroupInfos = new ArrayList<>(size);
        for (long i = 1; i <= size; ++i) {
            groupIds.add(i);
            shardGroupInfos.add(
                    ShardGroupInfo.newBuilder().setGroupId(i)
                    .putLabels("tableId", String.valueOf(6L))
                    .putLabels("dbId", String.valueOf(66L))
                    .putLabels("partitionId", String.valueOf(666L))
                    .putLabels("indexId", String.valueOf(6666L))
                    .putProperties("createTime", str2secsAgo).build());
        }

        AtomicLong delayMs = new AtomicLong();
        delayMs.set(3 * 1000L);
        List<Long> cleanedGroupIds = new ArrayList<>();

        new MockUp<StarOSAgent>() {
            @Mock
            public StarOSAgent.ListShardGroupResult listShardGroup(long startGroupId) {
                return new StarOSAgent.ListShardGroupResult(shardGroupInfos, 0L);
            }
        };

        new MockUp<StarMgrMetaSyncer>() {
            @Mock
            public int deleteUnusedWorker() {
                // DO NOTHING
                return 0;
            }

            @Mock
            public void syncTableMetaAndColocationInfo() {
                // DO NOTHING
            }

            @Mock
            public Set<Long> getAllPartitionShardGroupId(Set<Long> physicalPartitionIds) {
                try {
                    Thread.sleep(delayMs.get());
                } catch (InterruptedException e) {
                    // DO NOTHING
                }
                return new HashSet<>();
            }

            @Mock
            public void cleanShardGroupsOfTable(ComputeResource computeResource, List<ShardGroupInfo> expiredGroups,
                                                List<ShardGroupInfo> retainedGroups, Set<Long> livePartitionIds,
                                                StarOSAgent starOSAgent) {
                expiredGroups.forEach(group -> cleanedGroupIds.add(group.getGroupId()));
            }
        };

        long oldConfValue = Config.shard_group_clean_threshold_sec;
        {
            Config.shard_group_clean_threshold_sec = 4; // 4 seconds
            cleanedGroupIds.clear();
            long begin = System.currentTimeMillis();
            starMgrMetaSyncer.runAfterLeaseValid();
            long elapse = System.currentTimeMillis() - begin;
            Assertions.assertTrue(elapse >= delayMs.get());
            // Nothing cleaned
            Assertions.assertTrue(cleanedGroupIds.isEmpty());
        }
        { // check again. should be expired in this round
            delayMs.set(1);
            Config.shard_group_clean_threshold_sec = 4; // 4 seconds
            cleanedGroupIds.clear();
            long begin = System.currentTimeMillis();
            starMgrMetaSyncer.runAfterLeaseValid();
            long elapse = System.currentTimeMillis() - begin;
            Assertions.assertTrue(elapse >= delayMs.get());
            // All cleaned
            Assertions.assertEquals(new HashSet<>(cleanedGroupIds), groupIds);
        }
        Config.shard_group_clean_threshold_sec = oldConfValue;
    }

    @Test
    public void testPaginationShardGroupListAndCleanUp() {
        long now = System.currentTimeMillis();
        String createTimeExpired = String.valueOf(now - (Config.shard_group_clean_threshold_sec + 3600) * 1000L);
        String createTimeNotExpired = String.valueOf(now);

        // generating [30k, 50k] items
        int size = 20_000 + ThreadLocalRandom.current().nextInt(10_000, 30_000);
        HashSet<Long> groupIds = new HashSet<>();
        HashSet<Long> expiredGroupIds = new HashSet<>();
        HashSet<Long> preservedGroupIds = new HashSet<>();
        TreeMap<Long, ShardGroupInfo> sortedShardGroups = new TreeMap<>();
        long groupId = 0;

        HashSet<Long> expectedCleanedGroupIds = new HashSet<>();
        for (long i = 1; i <= size; ++i) {
            // Generate non-sequential groupIds
            groupId += ThreadLocalRandom.current().nextInt(1, 1000);
            groupIds.add(groupId);

            // 50% chance to be expired
            boolean isExpired = ThreadLocalRandom.current().nextBoolean();
            String createTime = isExpired ? createTimeExpired : createTimeNotExpired;
            if (isExpired) {
                expiredGroupIds.add(groupId);
            }

            // 1/3 chance to be preserved
            boolean isPreserved = (ThreadLocalRandom.current().nextInt() % 3 == 0);
            if (isPreserved) {
                preservedGroupIds.add(groupId);
            }

            if (isExpired && !isPreserved) {
                expectedCleanedGroupIds.add(groupId);
            }
            ShardGroupInfo newItem = ShardGroupInfo.newBuilder().setGroupId(groupId)
                    .putLabels("tableId", String.valueOf(6L))
                    .putLabels("dbId", String.valueOf(66L))
                    .putLabels("partitionId", String.valueOf(666L))
                    .putLabels("indexId", String.valueOf(6666L))
                    .putProperties("createTime", createTime).build();
            sortedShardGroups.put(newItem.getGroupId(), newItem);
        }

        Set<Long> cleanedGroupIds = new HashSet<>();
        AtomicLong groupCounter = new AtomicLong(0);

        new MockUp<StarOSAgent>() {
            int limit = 2;

            @Mock
            public StarOSAgent.ListShardGroupResult listShardGroup(long startGroupId) {
                List<ShardGroupInfo> infos = new ArrayList<>();
                SortedMap<Long, ShardGroupInfo> truncatedSortedShardGroups = sortedShardGroups.tailMap(startGroupId);
                long nextGroupId = 0;
                long lastGroupId = 0;
                for (ShardGroupInfo info : truncatedSortedShardGroups.values()) {
                    if (infos.size() >= limit) {
                        nextGroupId = lastGroupId + 1;
                        break;
                    }
                    lastGroupId = info.getGroupId();
                    infos.add(info);
                }
                limit *= 2;
                if (limit > 1000) {
                    limit = 1000;
                }
                groupCounter.addAndGet(infos.size());
                return new StarOSAgent.ListShardGroupResult(infos, nextGroupId);
            }
        };

        new MockUp<StarMgrMetaSyncer>() {
            @Mock
            public int deleteUnusedWorker() {
                // DO NOTHING
                return 0;
            }

            @Mock
            public void syncTableMetaAndColocationInfo() {
                // DO NOTHING
            }

            @Mock
            public Set<Long> getAllPartitionShardGroupId(Set<Long> physicalPartitionIds) {
                return preservedGroupIds;
            }

            @Mock
            public void cleanShardGroupsOfTable(ComputeResource computeResource, List<ShardGroupInfo> expiredGroups,
                                                List<ShardGroupInfo> retainedGroups, Set<Long> livePartitionIds,
                                                StarOSAgent starOSAgent) {
                expiredGroups.forEach(group -> cleanedGroupIds.add(group.getGroupId()));
            }
        };

        // Not all the expired groups should be cleaned, some of them should be in the preservedGroupIds.
        Assertions.assertNotEquals(expiredGroupIds, expectedCleanedGroupIds);

        cleanedGroupIds.clear();
        Assertions.assertEquals(0L, groupCounter.get());
        starMgrMetaSyncer.runAfterLeaseValid();
        // all groups should be counted
        Assertions.assertEquals(groupIds.size(), groupCounter.get());
        // Assertions.assertEquals(expectedCleanedGroupIds.size(), cleanedGroupIds.size());
        // only groups in expectedCleanedGroupIds should be cleaned
        Assertions.assertEquals(expectedCleanedGroupIds, cleanedGroupIds);
    }

    @Test
    public void testDropTabletAndDeleteShardPartialFailedTablets() throws StarRocksException {
        ComputeResource computeResource = GlobalStateMgr.getCurrentState().getWarehouseMgr().getBackgroundComputeResource();
        List<Long> failedIds = Lists.newArrayList(1001L, 1003L);
        List<Long> successIds = Lists.newArrayList(1000L, 1002L);
        List<Long> allShardIds = new ArrayList<>(failedIds);
        allShardIds.addAll(successIds);
        long computeNodeId = 10001L;
        ComputeNode computeNode = new ComputeNode(computeNodeId, "127.0.0.1", 9060);

        new MockUp<BrpcProxy>() {
            @Mock
            public LakeService getLakeService(String host, int port) throws RpcException {
                return new PseudoBackend.PseudoLakeService();
            }
        };

        new MockUp<PseudoBackend.PseudoLakeService>() {
            @Mock
            Future<DeleteTabletResponse> deleteTablet(DeleteTabletRequest request) {
                DeleteTabletResponse resp = new DeleteTabletResponse();
                resp.status = new StatusPB();
                resp.status.statusCode = TStatusCode.INTERNAL_ERROR.getValue();
                resp.failedTablets = failedIds;
                return CompletableFuture.completedFuture(resp);
            }
        };

        new Expectations(starOSAgent) {
            {
                starOSAgent.getPrimaryComputeNodeIdByShard(anyLong, anyLong);
                result = computeNodeId;

                systemInfoService.getBackendOrComputeNode(computeNodeId);
                result = computeNode;
            }
        };

        Set<Long> deletedShardIds = new HashSet<>();
        new MockUp<StarOSAgent>() {
            @Mock
            public void deleteShards(Set<Long> shardIds) throws DdlException {
                deletedShardIds.addAll(shardIds);
            }
        };

        Assertions.assertTrue(deletedShardIds.isEmpty());
        StarMgrMetaSyncer.dropTabletAndDeleteShard(computeResource, allShardIds, starOSAgent, false, false);
        Assertions.assertEquals(successIds.size(), deletedShardIds.size());
        Set<Long> expectedShardIds = new HashSet<>(successIds);
        Assertions.assertEquals(expectedShardIds, deletedShardIds);
    }

    @Test
    public void testDropTabletAndDeleteShardNoFailedTablets() throws StarRocksException {
        ComputeResource computeResource = GlobalStateMgr.getCurrentState().getWarehouseMgr().getBackgroundComputeResource();
        List<Long> shardIds = Stream.of(1000L, 1001L, 1002L, 1003L).collect(Collectors.toList());
        long computeNodeId = 10001L;
        ComputeNode computeNode = new ComputeNode(computeNodeId, "127.0.0.1", 9060);

        new MockUp<BrpcProxy>() {
            @Mock
            public LakeService getLakeService(String host, int port) throws RpcException {
                return new PseudoBackend.PseudoLakeService();
            }
        };

        new MockUp<PseudoBackend.PseudoLakeService>() {
            @Mock
            Future<DeleteTabletResponse> deleteTablet(DeleteTabletRequest request) {
                DeleteTabletResponse resp = new DeleteTabletResponse();
                resp.status = new StatusPB();
                resp.status.statusCode = TStatusCode.OK.getValue();
                resp.failedTablets = Lists.newArrayList();
                return CompletableFuture.completedFuture(resp);
            }
        };

        new Expectations(starOSAgent) {
            {
                starOSAgent.getPrimaryComputeNodeIdByShard(anyLong, anyLong);
                result = computeNodeId;

                systemInfoService.getBackendOrComputeNode(computeNodeId);
                result = computeNode;
            }
        };

        Set<Long> deletedShardIds = new HashSet<>();
        new MockUp<StarOSAgent>() {
            @Mock
            public void deleteShards(Set<Long> shardIds) throws DdlException {
                deletedShardIds.addAll(shardIds);
            }
        };

        Assertions.assertTrue(deletedShardIds.isEmpty());
        StarMgrMetaSyncer.dropTabletAndDeleteShard(computeResource, shardIds, starOSAgent, false, false);
        Assertions.assertEquals(shardIds.size(), deletedShardIds.size());
        Set<Long> expectedShardIds = new HashSet<>(shardIds);
        Assertions.assertEquals(expectedShardIds, deletedShardIds);
    }

    @Test
    public void testDropTabletAndDeleteShardSendsRangeDistribution() throws StarRocksException {
        // The flag has to reach BE, because a reshard-consumed tablet whose metadata is already vacuumed
        // away has no other way to say its files are shared with the tablets that replaced it.
        ComputeResource computeResource = GlobalStateMgr.getCurrentState().getWarehouseMgr().getBackgroundComputeResource();
        List<Long> shardIds = Stream.of(2000L, 2001L).collect(Collectors.toList());
        long computeNodeId = 10001L;
        ComputeNode computeNode = new ComputeNode(computeNodeId, "127.0.0.1", 9060);

        List<DeleteTabletRequest> captured = Lists.newArrayList();
        new MockUp<BrpcProxy>() {
            @Mock
            public LakeService getLakeService(String host, int port) throws RpcException {
                return new PseudoBackend.PseudoLakeService();
            }
        };
        new MockUp<PseudoBackend.PseudoLakeService>() {
            @Mock
            Future<DeleteTabletResponse> deleteTablet(DeleteTabletRequest request) {
                captured.add(request);
                DeleteTabletResponse resp = new DeleteTabletResponse();
                resp.status = new StatusPB();
                resp.status.statusCode = TStatusCode.OK.getValue();
                resp.failedTablets = Lists.newArrayList();
                return CompletableFuture.completedFuture(resp);
            }
        };
        new Expectations(starOSAgent) {
            {
                starOSAgent.getPrimaryComputeNodeIdByShard(anyLong, anyLong);
                result = computeNodeId;
                systemInfoService.getBackendOrComputeNode(computeNodeId);
                result = computeNode;
            }
        };
        new MockUp<StarOSAgent>() {
            @Mock
            public void deleteShards(Set<Long> shardIds) throws DdlException {
            }
        };

        StarMgrMetaSyncer.dropTabletAndDeleteShard(computeResource, shardIds, starOSAgent, false, true);
        Assertions.assertEquals(1, captured.size());
        Assertions.assertEquals(Boolean.TRUE, captured.get(0).isRangeDistribution);

        captured.clear();
        StarMgrMetaSyncer.dropTabletAndDeleteShard(computeResource, shardIds, starOSAgent, false, false);
        Assertions.assertEquals(1, captured.size());
        Assertions.assertEquals(Boolean.FALSE, captured.get(0).isRangeDistribution);
    }

    @Test
    public void testDeleteUnusedShardAndShardGroupWithIndexSnapshotInfo() {
        boolean oldValue = Config.meta_sync_force_delete_shard_meta;
        Config.meta_sync_force_delete_shard_meta = false;
        Config.shard_group_clean_threshold_sec = 0;
        long groupIdToClear = shardGroupId + 1;
        // build shardGroupInfos
        List<Long> allShardIds = Stream.of(1000L, 1001L, 1002L, 1003L).collect(Collectors.toList());
        List<ShardGroupInfo> shardGroupInfos = new ArrayList<>();
        ShardGroupInfo info = ShardGroupInfo.newBuilder()
                .setGroupId(groupIdToClear)
                .putLabels("tableId", String.valueOf(6L))
                .putLabels("dbId", String.valueOf(66L))
                .putLabels("partitionId", String.valueOf(666L))
                .putLabels("indexId", String.valueOf(6666L))
                .putProperties("createTime", String.valueOf(System.currentTimeMillis() - 86400 * 1000))
                .addAllShardIds(allShardIds)
                .build();
        shardGroupInfos.add(info);

        new MockUp<StarOSAgent>() {
            @Mock
            public void deleteShardGroup(List<Long> groupIds) {
                for (long groupId : groupIds) {
                    shardGroupInfos.removeIf(item -> item.getGroupId() == groupId);
                }
            }

            @Mock
            public StarOSAgent.ListShardGroupResult listShardGroup(long startGroupId) {
                return new StarOSAgent.ListShardGroupResult(shardGroupInfos, 0L);
            }

            @Mock
            public List<ShardInfo> listShardInfo(long groupId) {
                return groupId == groupIdToClear ? toShardInfos(allShardIds) : Lists.newArrayList();
            }

            @Mock
            public void deleteShards(Set<Long> shardIds) {
                allShardIds.removeAll(shardIds);
            }
        };

        new Expectations(clusterSnapshotMgr) {
            {
                clusterSnapshotMgr.isMaterializedIndexInClusterSnapshotInfo(anyLong, anyLong, anyLong, anyLong);
                minTimes = 1;
                result = true;
            }
        };

        Deencapsulation.invoke(starMgrMetaSyncer, "deleteUnusedShardAndShardGroup");

        Config.meta_sync_force_delete_shard_meta = oldValue;
    }

    @Test
    public void testDeleteUnusedShardAndShardGroupWithShardGroupIdSnapshotInfo() {
        boolean oldValue = Config.meta_sync_force_delete_shard_meta;
        Config.meta_sync_force_delete_shard_meta = false;
        Config.shard_group_clean_threshold_sec = 0;
        long groupIdToClear = shardGroupId + 1;
        // build shardGroupInfos
        List<Long> allShardIds = Stream.of(1000L, 1001L, 1002L, 1003L).collect(Collectors.toList());
        List<ShardGroupInfo> shardGroupInfos = new ArrayList<>();
        ShardGroupInfo info = ShardGroupInfo.newBuilder()
                .setGroupId(groupIdToClear)
                .putLabels("tableId", String.valueOf(6L))
                .putLabels("dbId", String.valueOf(66L))
                .putLabels("partitionId", String.valueOf(666L))
                .putLabels("indexId", String.valueOf(6666L))
                .putProperties("createTime", String.valueOf(System.currentTimeMillis() - 86400 * 1000))
                .addAllShardIds(allShardIds)
                .build();
        shardGroupInfos.add(info);

        new MockUp<StarOSAgent>() {
            @Mock
            public void deleteShardGroup(List<Long> groupIds) {
                for (long groupId : groupIds) {
                    shardGroupInfos.removeIf(item -> item.getGroupId() == groupId);
                }
            }

            @Mock
            public StarOSAgent.ListShardGroupResult listShardGroup(long startGroupId) {
                return new StarOSAgent.ListShardGroupResult(shardGroupInfos, 0L);
            }

            @Mock
            public List<ShardInfo> listShardInfo(long groupId) {
                return groupId == groupIdToClear ? toShardInfos(allShardIds) : Lists.newArrayList();
            }

            @Mock
            public void deleteShards(Set<Long> shardIds) {
                allShardIds.removeAll(shardIds);
            }
        };

        new Expectations(clusterSnapshotMgr) {
            {
                clusterSnapshotMgr.isShardGroupIdInClusterSnapshotInfo(anyLong, anyLong, anyLong, anyLong);
                minTimes = 1;
                result = true;
            }
        };

        Deencapsulation.invoke(starMgrMetaSyncer, "deleteUnusedShardAndShardGroup");

        Config.meta_sync_force_delete_shard_meta = oldValue;
    }

    private static List<ShardInfo> toShardInfos(Collection<Long> shardIds) {
        return toShardInfos(shardIds, "s3://bucket/db66/6/666");
    }

    private static List<ShardInfo> toShardInfos(Collection<Long> shardIds, String directory) {
        return shardIds.stream()
                .map(id -> ShardInfo.newBuilder().setShardId(id)
                        .setFilePath(FilePathInfo.newBuilder().setFullPath(directory)).build())
                .collect(Collectors.toList());
    }

    /**
     * StarMgr with one shard group per page, and a CN that records the tablets of every deleteTablet request and the
     * directory of every dropTable request.
     */
    private class OrphanShardGroups {
        final TreeMap<Long, ShardGroupInfo> groups = new TreeMap<>();
        final Map<Long, List<ShardInfo>> shards = new HashMap<>();
        final List<Set<Long>> requests = new ArrayList<>();
        final List<String> removedDirectories = new ArrayList<>();
        long failToListPage = -1;
        final Set<Long> failToListGroups = new HashSet<>();
        TStatusCode deleteStatus = TStatusCode.OK;
        Runnable afterListing = () -> { };

        OrphanShardGroups() {
            Config.shard_group_clean_threshold_sec = 3600;
            new MockUp<StarOSAgent>() {
                @Mock
                public StarOSAgent.ListShardGroupResult listShardGroup(long startGroupId) throws DdlException {
                    Map.Entry<Long, ShardGroupInfo> page = groups.ceilingEntry(startGroupId);
                    if (page == null) {
                        return new StarOSAgent.ListShardGroupResult(Lists.newArrayList(), 0L);
                    }
                    if (page.getKey() == failToListPage) {
                        throw new DdlException("injected");
                    }
                    Long next = groups.higherKey(page.getKey());
                    ShardGroupInfo group = page.getValue().toBuilder().addAllShardIds(shards.get(page.getKey()).stream()
                            .map(ShardInfo::getShardId).collect(Collectors.toList())).build();
                    if (next == null) {
                        afterListing.run();
                    }
                    return new StarOSAgent.ListShardGroupResult(Lists.newArrayList(group), next == null ? 0L : next);
                }

                @Mock
                public List<ShardInfo> listShardInfo(long groupId) throws DdlException {
                    if (failToListGroups.contains(groupId)) {
                        throw new DdlException("injected");
                    }
                    return new ArrayList<>(shards.get(groupId));
                }

                @Mock
                public ShardInfo getShardInfo(long shardId, long workerGroupId) {
                    return shards.values().stream().flatMap(List::stream).filter(s -> s.getShardId() == shardId)
                            .findFirst().orElseThrow();
                }

                @Mock
                public long getPrimaryComputeNodeIdByShard(ShardInfo shardInfo) {
                    return 1;
                }

                @Mock
                public void deleteShards(Set<Long> shardIds) {
                    shards.values().forEach(list -> list.removeIf(shard -> shardIds.contains(shard.getShardId())));
                }

                @Mock
                public void deleteShardGroup(List<Long> groupIds) {
                    deleteShardGroup(groupIds, true);
                }

                @Mock
                public void deleteShardGroup(List<Long> groupIds, boolean deleteShards) {
                    for (long groupId : groupIds) {
                        groups.remove(groupId);
                        List<ShardInfo> members = shards.remove(groupId);
                        if (deleteShards) {
                            deleteShards(members.stream().map(ShardInfo::getShardId).collect(Collectors.toSet()));
                        }
                    }
                }
            };
            new MockUp<WarehouseComputeResourceProvider>() {
                @Mock
                public boolean isResourceAvailable(ComputeResource computeResource) {
                    return true;
                }
            };
            new MockUp<BrpcProxy>() {
                @Mock
                public LakeService getLakeService(String host, int port) {
                    return new PseudoBackend.PseudoLakeService();
                }

                @Mock
                public LakeService getLakeService(TNetworkAddress address) {
                    return new PseudoBackend.PseudoLakeService();
                }
            };
            new MockUp<PseudoBackend.PseudoLakeService>() {
                @Mock
                Future<DeleteTabletResponse> deleteTablet(DeleteTabletRequest request) {
                    requests.add(new HashSet<>(request.tabletIds));
                    DeleteTabletResponse resp = new DeleteTabletResponse();
                    resp.status = new StatusPB();
                    resp.status.statusCode = deleteStatus.getValue();
                    if (deleteStatus != TStatusCode.OK) {
                        resp.failedTablets = new ArrayList<>(request.tabletIds);
                    }
                    return CompletableFuture.completedFuture(resp);
                }

                @Mock
                public Future<DropTableResponse> dropTable(DropTableRequest request) {
                    removedDirectories.add(request.path);
                    DropTableResponse resp = new DropTableResponse();
                    resp.status = new StatusPB();
                    resp.status.statusCode = deleteStatus.getValue();
                    return CompletableFuture.completedFuture(resp);
                }
            };
        }

        void addGroup(long groupId, PlacementPolicy policy, long partitionId, long ageSec) {
            groups.put(groupId, ShardGroupInfo.newBuilder().setGroupId(groupId).setPolicy(policy)
                    .putLabels("dbId", "66").putLabels("tableId", "6")
                    .putLabels("partitionId", String.valueOf(partitionId)).putLabels("indexId", "6666")
                    .putProperties("createTime", String.valueOf(System.currentTimeMillis() - ageSec * 1000))
                    .build());
            shards.putIfAbsent(groupId, new ArrayList<>());
        }

        void addShards(long groupId, String directory, Long... shardIds) {
            shards.get(groupId).addAll(toShardInfos(List.of(shardIds), directory));
        }

        // shards whose StarMgr properties have the physical partition they belong to
        void addShardsOfPartition(long groupId, String directory, long physicalPartitionId, Long... shardIds) {
            for (ShardInfo shard : toShardInfos(List.of(shardIds), directory)) {
                shards.get(groupId).add(shard.toBuilder().putShardProperties(LakeTablet.PROPERTY_KEY_PARTITION_ID,
                        String.valueOf(physicalPartitionId)).build());
            }
        }

        Set<Set<Long>> runOneRound() {
            requests.clear();
            removedDirectories.clear();
            Deencapsulation.invoke(starMgrMetaSyncer, "deleteUnusedShardAndShardGroup");
            Set<Set<Long>> result = new HashSet<>(requests);
            // never ask for the same tablets twice in one round
            Assertions.assertEquals(requests.size(), result.size());
            return result;
        }
    }

    // A logical partition with two physical partitions (directories), a base index (group 101) and a synchronous
    // materialized view (group 102). The two groups are on different pages.
    private OrphanShardGroups orphanPartitionWithSyncMv(long mvAgeSec) {
        OrphanShardGroups orphans = new OrphanShardGroups();
        orphans.addGroup(101L, PlacementPolicy.SPREAD, 666L, 7200);
        orphans.addShards(101L, "s3://bucket/6/1", 1L, 2L);
        orphans.addShards(101L, "s3://bucket/6/2", 3L);
        orphans.addGroup(102L, PlacementPolicy.SPREAD, 666L, mvAgeSec);
        orphans.addShards(102L, "s3://bucket/6/1", 11L, 12L);
        return orphans;
    }

    @Test
    public void testOrphanTabletsOfOneDirectoryAreDeletedTogether() {
        OrphanShardGroups orphans = orphanPartitionWithSyncMv(7200);
        Assertions.assertEquals(Set.of(Set.of(1L, 2L, 11L, 12L), Set.of(3L)), orphans.runOneRound());
        Assertions.assertEquals(Set.of(101L, 102L), orphans.groups.keySet());

        // the groups are empty now
        Assertions.assertEquals(Set.of(), orphans.runOneRound());
        Assertions.assertTrue(orphans.groups.isEmpty());
    }

    // CN skips the tablets that are not in the newest metadata file of a request, and the materialized views of a live
    // partition can be dropped at different versions.
    @Test
    public void testOrphanTabletsOfLivePartitionAreDeletedPerShardGroup() {
        OrphanShardGroups orphans = new OrphanShardGroups();
        for (long groupId : List.of(101L, 102L, 103L)) {
            // The last group is too young to be cleaned.
            orphans.addGroup(groupId, PlacementPolicy.SPREAD, 3L, groupId == 103L ? 0 : 7200);
            // 4 is the physical partition FE references, 5 is gone
            for (long partitionId : List.of(4L, 5L)) {
                orphans.shards.get(groupId).add(ShardInfo.newBuilder().setShardId(groupId * 10 + partitionId)
                        .setFilePath(FilePathInfo.newBuilder().setFullPath("s3://bucket/6/" + partitionId))
                        .putShardProperties(LakeTablet.PROPERTY_KEY_PARTITION_ID, String.valueOf(partitionId)).build());
            }
        }
        Assertions.assertEquals(Set.of(Set.of(1014L), Set.of(1024L)), orphans.runOneRound());
        Assertions.assertEquals(List.of(), orphans.removedDirectories);

        orphans.addGroup(103L, PlacementPolicy.SPREAD, 3L, 7200);
        Assertions.assertEquals(Set.of(Set.of(1034L)), orphans.runOneRound());
        Assertions.assertEquals(List.of("s3://bucket/6/5"), orphans.removedDirectories);
    }

    // CN never deletes the data files of range-distributed tablets, so the deletion by tablets would leak them.
    @Test
    public void testDirectoryOfGonePartitionIsRemoved() {
        OrphanShardGroups orphans = new OrphanShardGroups();
        orphans.addGroup(101L, PlacementPolicy.SPREAD, 666L, 7200);
        orphans.addGroup(102L, PlacementPolicy.SPREAD, 666L, 0);
        orphans.addShardsOfPartition(101L, "s3://bucket/6/7", 7L, 1L, 2L);
        orphans.addShardsOfPartition(101L, "s3://bucket/6/8", 8L, 3L);
        orphans.addShardsOfPartition(102L, "s3://bucket/6/7", 7L, 11L);

        // The directory of partition 7 waits for the young group.
        Assertions.assertEquals(Set.of(), orphans.runOneRound());
        Assertions.assertEquals(List.of("s3://bucket/6/8"), orphans.removedDirectories);

        // The shards stay in StarMgr until the directory is removed.
        orphans.addGroup(102L, PlacementPolicy.SPREAD, 666L, 7200);
        orphans.deleteStatus = TStatusCode.INTERNAL_ERROR;
        Assertions.assertEquals(Set.of(), orphans.runOneRound());
        Assertions.assertEquals(List.of("s3://bucket/6/7"), orphans.removedDirectories);
        Assertions.assertEquals(2, orphans.shards.get(101L).size());
        Assertions.assertEquals(1, orphans.shards.get(102L).size());

        orphans.deleteStatus = TStatusCode.OK;
        Assertions.assertEquals(Set.of(), orphans.runOneRound());
        Assertions.assertEquals(List.of("s3://bucket/6/7"), orphans.removedDirectories);
        Assertions.assertTrue(orphans.shards.values().stream().allMatch(List::isEmpty));
    }

    @Test
    public void testDirectoryThatMayBeSharedIsNotRemoved() {
        OrphanShardGroups orphans = new OrphanShardGroups();
        orphans.addGroup(101L, PlacementPolicy.SPREAD, 666L, 7200);
        // the directory does not have the name of the partition
        orphans.addShardsOfPartition(101L, "s3://bucket/6", 7L, 1L);
        // one of the shards belongs to another partition, or to an unknown one
        orphans.addShardsOfPartition(101L, "s3://bucket/6/8", 8L, 2L);
        orphans.addShardsOfPartition(101L, "s3://bucket/6/8", 9L, 3L);
        orphans.addShardsOfPartition(101L, "s3://bucket/6/10", 10L, 4L);
        orphans.addShards(101L, "s3://bucket/6/10", 5L);
        // 4 is the physical partition FE references
        orphans.addShardsOfPartition(101L, "s3://bucket/6/11", 11L, 6L);
        orphans.addShardsOfPartition(101L, "s3://bucket/6/11", 4L, 7L);
        Assertions.assertEquals(Set.of(Set.of(1L), Set.of(2L, 3L), Set.of(4L, 5L), Set.of(6L), Set.of(7L)),
                orphans.runOneRound());
        Assertions.assertEquals(List.of(), orphans.removedDirectories);
    }

    @Test
    public void testOrphanTabletsAreRetriedTogetherAfterFailure() {
        OrphanShardGroups orphans = orphanPartitionWithSyncMv(7200);
        orphans.deleteStatus = TStatusCode.INTERNAL_ERROR;
        Set<Set<Long>> expected = Set.of(Set.of(1L, 2L, 11L, 12L), Set.of(3L));
        Assertions.assertEquals(expected, orphans.runOneRound());
        orphans.deleteStatus = TStatusCode.OK;
        Assertions.assertEquals(expected, orphans.runOneRound());
        Assertions.assertEquals(Set.of(), orphans.runOneRound());
    }

    @Test
    public void testOrphanTabletsWaitForYoungShardGroupOfSameDirectory() {
        OrphanShardGroups orphans = orphanPartitionWithSyncMv(0);
        // only the directory without a tablet of the young group is cleaned
        Assertions.assertEquals(Set.of(Set.of(3L)), orphans.runOneRound());

        orphans.addGroup(102L, PlacementPolicy.SPREAD, 666L, 7200);
        Assertions.assertEquals(Set.of(Set.of(1L, 2L, 11L, 12L)), orphans.runOneRound());
    }

    @Test
    public void testOrphanTabletsWaitForShardGroupInClusterSnapshot() {
        OrphanShardGroups orphans = orphanPartitionWithSyncMv(7200);
        Set<Long> groupsInSnapshot = new HashSet<>(Set.of(102L));
        new MockUp<ClusterSnapshotMgr>() {
            @Mock
            public boolean isShardGroupIdInClusterSnapshotInfo(long dbId, long tableId, long partId, long shardGroupId) {
                return groupsInSnapshot.contains(shardGroupId);
            }
        };
        Assertions.assertEquals(Set.of(Set.of(3L)), orphans.runOneRound());

        groupsInSnapshot.clear();
        Assertions.assertEquals(Set.of(Set.of(1L, 2L, 11L, 12L)), orphans.runOneRound());
    }

    // A failure only defers the directories of the partitions that are gone, which need all their shard groups.
    @Test
    public void testOrphanTabletsOfLivePartitionDoNotWaitForFailedShardGroup() {
        OrphanShardGroups orphans = orphanPartitionWithSyncMv(7200);
        orphans.addGroup(103L, PlacementPolicy.SPREAD, 3L, 7200);
        orphans.shards.get(103L).add(ShardInfo.newBuilder().setShardId(31L)
                .setFilePath(FilePathInfo.newBuilder().setFullPath("s3://bucket/6/4"))
                .putShardProperties(LakeTablet.PROPERTY_KEY_PARTITION_ID, "4").build());
        // the first group fails, the live partition is in the last one
        orphans.failToListGroups.add(101L);
        Assertions.assertEquals(Set.of(Set.of(31L)), orphans.runOneRound());

        // the failed group is a retained one
        orphans.failToListGroups.clear();
        orphans.addShards(103L, "s3://bucket/6/2", 32L);
        orphans.addGroup(104L, PlacementPolicy.SPREAD, 666L, 0);
        orphans.failToListGroups.add(104L);
        orphans.shards.get(103L).add(ShardInfo.newBuilder().setShardId(33L)
                .setFilePath(FilePathInfo.newBuilder().setFullPath("s3://bucket/6/4"))
                .putShardProperties(LakeTablet.PROPERTY_KEY_PARTITION_ID, "4").build());
        Assertions.assertEquals(Set.of(Set.of(33L)), orphans.runOneRound());

        orphans.failToListGroups.clear();
        Assertions.assertEquals(Set.of(Set.of(1L, 2L, 11L, 12L), Set.of(3L, 32L)), orphans.runOneRound());
    }

    // The catalog has a table only after all its partitions are restored from the snapshot, which can take longer than
    // Config.shard_group_clean_threshold_sec.
    @Test
    public void testShardGroupsOfTableBeingRestoredAreKept() {
        OrphanShardGroups orphans = orphanPartitionWithSyncMv(7200);
        Set<Long> restoringTableIds = new HashSet<>(Set.of(6L));
        new Expectations(clusterSnapshotMgr) {
            {
                clusterSnapshotMgr.getRestoringTableIds();
                result = new Delegate<Set<Long>>() {
                    Set<Long> getRestoringTableIds() {
                        return Set.copyOf(restoringTableIds);
                    }
                };
            }
        };
        new MockUp<LocalMetastore>() {
            @Mock
            public List<Long> getDbIdsIncludeRecycleBin() {
                // The restore ends right after FE has looked for the table in the catalog.
                restoringTableIds.clear();
                return List.of();
            }
        };
        Assertions.assertEquals(Set.of(), orphans.runOneRound());
        Assertions.assertTrue(restoringTableIds.isEmpty());
        Assertions.assertEquals(3, orphans.shards.get(101L).size());
        Assertions.assertEquals(2, orphans.shards.get(102L).size());

        // the table is not restored, so nothing needs its files anymore
        Assertions.assertEquals(Set.of(Set.of(1L, 2L, 11L, 12L), Set.of(3L)), orphans.runOneRound());
    }

    @Test
    public void testNoOrphanTabletIsDeletedWhenListingIsIncomplete() {
        OrphanShardGroups orphans = orphanPartitionWithSyncMv(7200);
        orphans.failToListPage = 102L;
        Assertions.assertEquals(Set.of(), orphans.runOneRound());

        orphans.failToListPage = -1;
        orphans.failToListGroups.add(102L);
        Assertions.assertEquals(Set.of(), orphans.runOneRound());

        orphans.failToListGroups.clear();
        Assertions.assertEquals(Set.of(Set.of(1L, 2L, 11L, 12L), Set.of(3L)), orphans.runOneRound());
    }

    // A force dropped table leaves its colocate group at once, but FE references its partitions until the recycle bin
    // removes their directories. The PACK groups are unused by then, while the SPREAD groups hold the same shards.
    @Test
    public void testUnusedPackShardGroupDoesNotDeleteItsShards() {
        OrphanShardGroups orphans = new OrphanShardGroups();
        orphans.addGroup(103L, PlacementPolicy.PACK, 0L, 7200);
        orphans.addShards(103L, "s3://bucket/6/1", 1L, 2L);
        orphans.addGroup(shardGroupId, PlacementPolicy.SPREAD, 666L, 7200);
        orphans.addShards(shardGroupId, "s3://bucket/6/1", 1L, 2L);
        Assertions.assertEquals(Set.of(), orphans.runOneRound());
        Assertions.assertEquals(2, orphans.shards.get(103L).size());

        // the shards are gone along with the SPREAD group
        orphans.shards.get(103L).clear();
        orphans.runOneRound();
        Assertions.assertFalse(orphans.groups.containsKey(103L));
    }

    // The shards of a PACK group can be too many for one response, which must not block the SPREAD groups.
    @Test
    public void testOrphanTabletsDoNotDependOnShardsOfPackShardGroup() {
        OrphanShardGroups orphans = orphanPartitionWithSyncMv(7200);
        orphans.addGroup(103L, PlacementPolicy.PACK, 0L, 7200);
        orphans.addShards(103L, "s3://bucket/6/1", 1L, 11L);
        orphans.addGroup(104L, PlacementPolicy.PACK, 0L, 0);
        orphans.addShards(104L, "s3://bucket/6/1", 2L, 12L);
        orphans.failToListGroups.addAll(Set.of(103L, 104L));
        Assertions.assertEquals(Set.of(Set.of(1L, 2L, 11L, 12L), Set.of(3L)), orphans.runOneRound());

        // the unused groups are empty now, only the young one is left
        Assertions.assertEquals(Set.of(), orphans.runOneRound());
        Assertions.assertEquals(Set.of(104L), orphans.groups.keySet());
    }

    // ColocateChecker can still move a shard into the PACK group of a table which is being dropped.
    @Test
    public void testShardJoiningEmptyPackShardGroupAfterListingIsKept() {
        OrphanShardGroups orphans = new OrphanShardGroups();
        orphans.addGroup(103L, PlacementPolicy.PACK, 0L, 7200);
        orphans.addGroup(shardGroupId, PlacementPolicy.SPREAD, 666L, 7200);
        orphans.addShards(shardGroupId, "s3://bucket/6/1", 1L);
        orphans.afterListing = () -> orphans.addShards(103L, "s3://bucket/6/1", 1L);
        Assertions.assertEquals(Set.of(), orphans.runOneRound());
        Assertions.assertFalse(orphans.groups.containsKey(103L));
        Assertions.assertEquals(1, orphans.shards.get(shardGroupId).size());
    }
}
