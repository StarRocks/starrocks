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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.staros.client.StarClientException;
import com.staros.proto.PlacementPolicy;
import com.staros.proto.ShardGroupInfo;
import com.staros.proto.ShardInfo;
import com.staros.proto.StatusCode;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.Tablet;
import com.starrocks.catalog.TabletInvertedIndex;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.LeaderDaemon;
import com.starrocks.common.util.NetUtils;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.metric.DoubleCounterMetric;
import com.starrocks.metric.LongCounterMetric;
import com.starrocks.metric.Metric;
import com.starrocks.metric.MetricRepo;
import com.starrocks.proto.DeleteTabletRequest;
import com.starrocks.proto.DeleteTabletResponse;
import com.starrocks.rpc.BrpcProxy;
import com.starrocks.rpc.LakeService;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.system.Backend;
import com.starrocks.system.ComputeNode;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.warehouse.cngroup.ComputeResource;
import org.apache.commons.lang.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

public class StarMgrMetaSyncer extends LeaderDaemon {
    private static final Logger LOG = LogManager.getLogger(StarMgrMetaSyncer.class);

    private static final LongCounterMetric SHARD_GROUP_DELETE_COUNTER = new LongCounterMetric(
            "starmgr_meta_sync_shard_group_deletion_total", Metric.MetricUnit.NOUNIT,
            "The number of shard groups deleted by StarMgrMetaSyncer");

    private static final LongCounterMetric SHARD_DELETE_COUNTER = new LongCounterMetric(
            "starmgr_meta_sync_shard_deletion_total", Metric.MetricUnit.NOUNIT,
            "The total number of shards deleted by StarMgrMetaSyncer");

    private static final LongCounterMetric REGISTERED_SHARD_KEPT_COUNTER = new LongCounterMetric(
            "starmgr_meta_sync_registered_shard_kept_total", Metric.MetricUnit.NOUNIT,
            "The number of times StarMgrMetaSyncer kept a shard that no index holds because its tablet is still registered");

    private static final DoubleCounterMetric META_SYNC_PROCESS_TIME_COST_TOTAL = new DoubleCounterMetric(
            "starmgr_meta_sync_process_time_total", Metric.MetricUnit.SECONDS,
            "The total number of seconds spent on meta sync by StarMgrMetaSyncer");

    // Log a warning when getAllPartitionShardGroupId takes longer than this.
    private static final long SLOW_COLLECTION_WARN_THRESHOLD_MS = 30_000L;

    // make sure the metrics are registered only once
    private static final AtomicBoolean IS_METRIC_REGISTERED = new AtomicBoolean(false);

    public StarMgrMetaSyncer() {
        super("star-mgr-meta-syncer", Config.star_mgr_meta_sync_interval_sec * 1000L);
    }

    @Override
    public synchronized void start() {
        super.start();
        if (IS_METRIC_REGISTERED.compareAndSet(false, true)) {
            // register metrics
            MetricRepo.addMetric(SHARD_GROUP_DELETE_COUNTER);
            MetricRepo.addMetric(SHARD_DELETE_COUNTER);
            MetricRepo.addMetric(REGISTERED_SHARD_KEPT_COUNTER);
            MetricRepo.addMetric(META_SYNC_PROCESS_TIME_COST_TOTAL);
        }
    }

    /**
     * Get the shard groups FE references, and add the physical partitions which reference them to
     * |physicalPartitionIds|.
     */
    @VisibleForTesting
    Set<Long> getAllPartitionShardGroupId(Set<Long> physicalPartitionIds) {
        HashSet<Long> groupIds = new HashSet<>();
        long startMs = System.currentTimeMillis();
        List<Long> dbIds = GlobalStateMgr.getCurrentState().getLocalMetastore().getDbIdsIncludeRecycleBin();
        for (Long dbId : dbIds) {
            Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDbIncludeRecycleBin(dbId);
            if (db == null || db.isSystemDatabase()) {
                continue;
            }

            // Snapshot the tables under an INTENTION_SHARED DB lock. IS blocks DROP TABLE
            // (which takes DB WRITE across the whole remove-from-idToTable -> add-to-recycleBin
            // sequence in Database#unprotectDropTable) so the snapshot cannot observe the
            // transient window where a non-force dropped table is in neither place - missing
            // such a table here would let deleteUnusedShardAndShardGroup erroneously reap its
            // shard groups and break RECOVER TABLE. IS (unlike READ) does not block concurrent
            // INTENTION_EXCLUSIVE table writers, so the snapshot stays cheap.
            List<Table> tables;
            Locker dbLocker = new Locker();
            dbLocker.lockDatabase(db.getId(), LockType.INTENTION_SHARED);
            try {
                tables = GlobalStateMgr.getCurrentState().getLocalMetastore().getTablesIncludeRecycleBin(db);
            } finally {
                dbLocker.unLockDatabase(db.getId(), LockType.INTENTION_SHARED);
            }

            // For each table, take a table-level READ lock under an INTENTION_SHARED DB lock
            // so unrelated DB-level shared-lock acquirers are not stalled during the traversal.
            for (Table table : tables) {
                if (!table.isCloudNativeTableOrMaterializedView()) {
                    continue;
                }
                long tableId = table.getId();
                Locker locker = new Locker();
                locker.lockTableWithIntensiveDbLock(db.getId(), tableId, LockType.READ);
                try {
                    GlobalStateMgr.getCurrentState().getLocalMetastore()
                            .getAllPartitionsIncludeRecycleBin((OlapTable) table)
                            .stream()
                            .map(Partition::getSubPartitions)
                            .flatMap(Collection::stream)
                            .forEach(p -> {
                                physicalPartitionIds.add(p.getId());
                                groupIds.addAll(p.getShardGroupIds());
                            });
                } finally {
                    locker.unLockTableWithIntensiveDbLock(db.getId(), tableId, LockType.READ);
                }
            }
        }
        // Range-colocate PACK shard groups live in ColocateRangeMgr, not on any
        // PhysicalPartition. Without unioning them in, deleteUnusedShardAndShardGroup would
        // treat a live PACK shard group as an orphan and reap it (along with its live tablets).
        groupIds.addAll(GlobalStateMgr.getCurrentState().getColocateTableIndex().getAllPackShardGroupIds());

        long elapsedMs = System.currentTimeMillis() - startMs;
        if (elapsedMs > SLOW_COLLECTION_WARN_THRESHOLD_MS) {
            LOG.warn("getAllPartitionShardGroupId is slow: elapsed={}ms, dbCount={}, groupCount={}",
                    elapsedMs, dbIds.size(), groupIds.size());
        }
        return groupIds;
    }

    // |isRangeDistribution| tells BE these tablets share physical files with the tablets a reshard
    // produced, so it must not delete their data files. BE can otherwise only infer that from a dropped
    // tablet's own metadata, which vacuum removes -- and then it deleted files a split child still read.
    //
    // Returns the shards deleted from StarMgr. The others stay there, so that the caller can try them again.
    public static Set<Long> dropTabletAndDeleteShard(ComputeResource computeResource,
                                                     List<Long> shardIds, StarOSAgent starOSAgent,
                                                     boolean isFileBundling, boolean isRangeDistribution) {
        if (shardIds.isEmpty()) {
            return Set.of();
        }
        Preconditions.checkNotNull(starOSAgent);
        Map<Long, Set<Long>> shardIdsByBeMap = new HashMap<>();

        // Resolve all shard owners in a single batched RPC. The result serves both:
        // - filebundling: collect candidate aggregator nodes (prefer a node that owns
        //   at least one shard), then assign all shards to the chosen aggregator.
        // - non-filebundling: group shards by their primary owner CN for per-node
        //   tablet deletion.
        // This avoids N per-shard getPrimaryComputeNodeIdByShard RPCs in either path.
        Map<Long, List<Long>> shardToNodeIds = null;
        try {
            shardToNodeIds = starOSAgent.getAllNodeIdsByShards(
                    shardIds, computeResource.getWorkerGroupId());
        } catch (Exception e) {
            LOG.warn("Failed to batch-resolve shard owners for {} shards, falling back",
                    shardIds.size(), e);
        }

        if (isFileBundling) {
            // Collect candidate aggregator nodes from the batched result, then pick one.
            Set<ComputeNode> candidateAggregatorNodes = Sets.newHashSet();
            if (shardToNodeIds != null) {
                for (List<Long> nodeIds : shardToNodeIds.values()) {
                    if (nodeIds == null || nodeIds.isEmpty()) {
                        continue;
                    }
                    ComputeNode owner = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo()
                            .getBackendOrComputeNode(nodeIds.get(0));
                    if (owner != null) {
                        candidateAggregatorNodes.add(owner);
                    }
                }
            }
            ComputeNode cn = LakeAggregator.chooseAggregatorNode(computeResource, candidateAggregatorNodes);
            if (cn != null) {
                shardIdsByBeMap.put(cn.getId(), Sets.newHashSet(shardIds));
            }
        } else {
            // Group shards by their primary owner CN.
            for (long shardId : shardIds) {
                try {
                    long ownerId = -1;
                    List<Long> nodeIds = (shardToNodeIds != null) ? shardToNodeIds.get(shardId) : null;
                    if (nodeIds != null && !nodeIds.isEmpty()) {
                        ownerId = nodeIds.get(0);
                    } else {
                        // Batched result missing this shard — fall back to per-shard RPC.
                        ownerId = starOSAgent.getPrimaryComputeNodeIdByShard(
                                shardId, computeResource.getWorkerGroupId());
                    }
                    shardIdsByBeMap.computeIfAbsent(ownerId, k -> Sets.newHashSet()).add(shardId);
                } catch (StarRocksException ignored) {
                    // ignore error
                }
            }
        }

        Map<Long, Future<DeleteTabletResponse>> futureMap = new HashMap<>();

        for (Map.Entry<Long, Set<Long>> entry : shardIdsByBeMap.entrySet()) {
            long backendId = entry.getKey();
            Set<Long> shards = entry.getValue();

            // 1. drop tablet
            ComputeNode node = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo()
                    .getBackendOrComputeNode(backendId);
            if (node == null) {
                continue;
            }
            DeleteTabletRequest request = new DeleteTabletRequest();
            request.tabletIds = Lists.newArrayList(shards);
            request.isRangeDistribution = isRangeDistribution;

            try {
                LakeService lakeService = BrpcProxy.getLakeService(node.getHost(), node.getBrpcPort());
                // Delete tablets in parallel
                futureMap.put(backendId, lakeService.deleteTablet(request));
            } catch (Throwable e) {
                LOG.info("Fail to send the deleteTablet request to host: {}. error: {}. Ignored for now.",
                        node.toString(), e.getMessage());
            }
        }

        Set<Long> shardToDelete = new HashSet<>();
        for (Map.Entry<Long, Future<DeleteTabletResponse>> entry : futureMap.entrySet()) {
            long nodeId = entry.getKey();
            Future<DeleteTabletResponse> future = entry.getValue();
            try {
                DeleteTabletResponse response = future.get();
                Set<Long> shards = shardIdsByBeMap.get(entry.getKey());
                if (response != null) {
                    if (response.failedTablets != null && !response.failedTablets.isEmpty()) {
                        // preserve failedTablets and log error
                        String errorMsg = "";
                        TStatusCode stCode = TStatusCode.UNKNOWN;
                        if (response.status != null && response.status.errorMsgs != null &&
                                !response.status.errorMsgs.isEmpty()) {
                            errorMsg = response.status.errorMsgs.get(0);
                        }
                        if (response.status != null) {
                            stCode = TStatusCode.findByValue(response.status.statusCode);
                        }
                        LOG.info("Fail to delete tablet from node: {}. StatusCode: {}, Error: {}, failedTablets: {}",
                                nodeId, stCode, errorMsg, response.failedTablets);

                        // ignore INVALID_ARGUMENT error, treat it as success
                        if (stCode != TStatusCode.INVALID_ARGUMENT) {
                            // preserve the shards that failed to delete, don't delete them from starMgr
                            response.failedTablets.forEach(shards::remove);
                        }
                    }
                    shardToDelete.addAll(shards);
                }
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                LOG.info("Interrupted while waiting for delete tablet response from node:{}, error: {}", nodeId,
                        exception.getMessage());
            } catch (Exception e) {
                LOG.info("Failed to get delete tablet response from node:{}, error: {}", nodeId, e.getMessage());
            }
        }

        // Delete shards from starMgr
        if (!shardToDelete.isEmpty()) {
            try {
                starOSAgent.deleteShards(shardToDelete);
                SHARD_DELETE_COUNTER.increase((long) shardToDelete.size());
            } catch (DdlException e) {
                LOG.info("Failed to delete shard: {} from starMgr, error: {}", shardToDelete, e.getMessage());
                return Set.of();
            }
        }
        return shardToDelete;
    }

    private boolean isSafeToDelete(long shardGroupId, ShardGroupInfo shardInfo) {
        long dbId = 0;
        long tableId = 0;
        long partitionId = 0;
        long indexId = 0;
        try {
            dbId = Long.parseLong(shardInfo.getLabels().get("dbId"));
            tableId = Long.parseLong(shardInfo.getLabels().get("tableId"));
            partitionId =  Long.parseLong(shardInfo.getLabels().get("partitionId"));
            indexId = Long.parseLong(shardInfo.getLabels().get("indexId"));
        } catch (Exception e) {
            LOG.debug("shardGroup:{} labels is not valid, ignore it for now. {}", shardGroupId, e.getMessage());
        }

        if (!GlobalStateMgr.getCurrentState().getClusterSnapshotMgr().isTableSafeToDeleteTablet(tableId)) {
            LOG.debug("table with id: {} can not be delete shard for now, because of automated cluster snapshot",
                      tableId);
            return false;
        }

        if (GlobalStateMgr.getCurrentState().getClusterSnapshotMgr().isMaterializedIndexInClusterSnapshotInfo(
                dbId, tableId, partitionId, indexId)) {
            LOG.debug("shard group {} can not be delete shard for now, because it exists in cluster snapshot info",
                      shardGroupId);
            return false;
        }

        if (GlobalStateMgr.getCurrentState().getClusterSnapshotMgr().isShardGroupIdInClusterSnapshotInfo(
                dbId, tableId, partitionId, shardGroupId)) {
            LOG.debug("shard group {} can not be delete shard for now, because it exists in cluster snapshot info",
                      shardGroupId);
            return false;
        }

        if (GlobalStateMgr.getCurrentState().getStorageVolumeMgr().hasStorageVolumeBindAsVirtualGroup(shardGroupId)) {
            LOG.debug("shard group {} can not be deleted for now, because it has been bind to storage volume",
                    shardGroupId);
            return false;
        }

        return true;
    }

    /**
     * Delete redundant shard & shard group.
     * 1. List shard groups from FE and from StarMgr
     * 2. Compare the list and get a list of shard groups that in StarMgr but not in FE
     * 3. shard groups with empty shards and older than threshold, will be permanently deleted.
     */
    private void deleteUnusedShardAndShardGroup() {
        StarOSAgent starOSAgent = GlobalStateMgr.getCurrentState().getStarOSAgent();

        // Take this timestamp as reference, all ShardGroups created after this timestamp will be safe for sure.
        long creationExpireTime = System.currentTimeMillis() - Config.shard_group_clean_threshold_sec * 1000L;

        // A table being restored has shard groups but is not in the catalog yet. Get these tables before collecting
        // the shard groups from the catalog, so a table that is registered in between is in at least one of them.
        Set<String> restoringTableKeys = GlobalStateMgr.getCurrentState().getClusterSnapshotMgr().getRestoringTableIds()
                .stream().map(String::valueOf).collect(Collectors.toSet());

        // Keep in mind that the collected shardGroupId may not be complete, all the subsequent operations
        // should tolerate inaccuracies in the list.
        Set<Long> partitionIdFe = new HashSet<>();
        Set<Long> groupIdFe = getAllPartitionShardGroupId(partitionIdFe);
        if (groupIdFe.size() > 100) {
            // Be a gentleman, avoid printing a long lists in log line.
            LOG.debug("There are {} elements in groupIdFe, the first 100 elements in groupIdFe is {}", groupIdFe.size(),
                    groupIdFe.stream().limit(100).collect(Collectors.toList()));
        } else {
            LOG.debug("groupIdFe is {}", groupIdFe);
        }

        // The groups of one partition can be on different pages, and they must be cleaned together (see
        // cleanShardGroupsOfTable), so finish the listing before cleaning anything.
        Map<String, List<ShardGroupInfo>> expiredGroups = new HashMap<>();
        Map<String, List<ShardGroupInfo>> retainedGroups = new HashMap<>();
        long nextShardGroupId = 0;
        do {
            StarOSAgent.ListShardGroupResult result;
            try {
                result = starOSAgent.listShardGroup(nextShardGroupId);
                nextShardGroupId = result.nextShardGroupId();
            } catch (DdlException exception) {
                LOG.info("Fail to list shardgroup from starmgr: {}. Abort the clean up", exception.getMessage());
                return;
            }

            for (ShardGroupInfo groupInfo : result.shardGroupInfos()) {
                long shardGroupId = groupInfo.getGroupId();
                if (shardGroupId == 0 || groupIdFe.contains(shardGroupId)) {
                    continue;
                }
                long createTimeTs = Long.parseLong(groupInfo.getPropertiesOrDefault("createTime", "0"));
                if (createTimeTs == 0) {
                    // It never expires, so the other groups of its partition do not wait for it.
                    LOG.debug("Can't parse createTime from shardGroup:{} properties, ignore it for now.", shardGroupId);
                    continue;
                }
                // A group without the label belongs to no table, handle it alone.
                String tableKey = groupInfo.getLabelsOrDefault("tableId", "group-" + shardGroupId);
                if (restoringTableKeys.contains(tableKey)) {
                    LOG.debug("skip shard group {} of table {} which is being restored", shardGroupId, tableKey);
                    continue;
                }
                boolean expired = createTimeTs < creationExpireTime && isSafeToDelete(shardGroupId, groupInfo);
                (expired ? expiredGroups : retainedGroups).computeIfAbsent(tableKey, k -> new ArrayList<>())
                        .add(groupInfo);
            }
        } while (nextShardGroupId != 0);

        for (Map.Entry<String, List<ShardGroupInfo>> entry : expiredGroups.entrySet()) {
            ComputeResource computeResourceLocal = computeResource;
            try {
                computeResourceLocal = GlobalStateMgr.getCurrentState().getWarehouseMgr()
                        .getBackgroundComputeResource(Long.parseLong(entry.getKey()));
            } catch (Exception e) {
                LOG.debug("can not get background compute resource, {}", e.getMessage());
                // continue, default compute resource is already set
            }
            cleanShardGroupsOfTable(computeResourceLocal, entry.getValue(),
                    retainedGroups.getOrDefault(entry.getKey(), Collections.emptyList()), partitionIdFe, starOSAgent);
        }
    }

    /**
     * Clean the shard groups of one table that FE no longer references: delete the empty groups, and delete the
     * shards of the other ones, whose groups are deleted by a later round.
     * If Config.meta_sync_force_delete_shard_meta is true, only delete shard meta from starMgr,
     * otherwise, delete shard meta and data.
     *
     * <p>The tablets of all the indexes of a physical partition share one directory, and with file bundling also the
     * metadata and data files in it. CN keeps a shared file unless every tablet in it is in the same request, but
     * still reports success, and then the shards are gone from starMgr and nothing refers to the file anymore. So
     * once a physical partition is gone from FE, all the tablets of its directory go in one request, and wait
     * together while one of their groups is retained.
     *
     * <p>That request removes the whole directory, as the recycle bin does for a partition it erases. Deleting by
     * tablets leaves files behind: CN keeps the data files of range-distributed tablets, because the tablets of a
     * reshard may share them, and the files that belong to no tablet. Only a directory that may have tablets of
     * another partition is left to the deletion by tablets.
     *
     * <p>While the partition is alive, its shared files stay anyway, and the unused indexes may have been dropped at
     * different versions. CN starts from the newest metadata file that has any tablet of the request, and skips the
     * tablets that are not in it. So there each group has its own request, and waits for no other group.
     *
     * <p>CN handles a single directory per request, whereas a shard group spans all the physical partitions of a
     * logical partition, so a request never has more than one directory.
     *
     * @param computeResource the compute resource to use for deleting tablets
     * @param expiredGroups   the shard groups to clean
     * @param retainedGroups  the other shard groups of the table that FE no longer references, which can't be
     *                        cleaned yet
     * @param livePartitionIds the physical partitions FE still references
     * @param starOSAgent     the StarOS agent to interact with StarMgr
     */
    @VisibleForTesting
    void cleanShardGroupsOfTable(ComputeResource computeResource, List<ShardGroupInfo> expiredGroups,
                                 List<ShardGroupInfo> retainedGroups, Set<Long> livePartitionIds,
                                 StarOSAgent starOSAgent) {
        long start = System.currentTimeMillis();
        // The shards of the partitions that are gone, by directory.
        Map<String, Set<Long>> directoryToShards = new HashMap<>();
        // The directories that may have tablets of another partition.
        Set<String> sharedDirectories = new HashSet<>();
        // The shards to delete by tablets. One element per shard group and directory of the live partitions, and one
        // per shared directory of the partitions that are gone.
        List<Set<Long>> requests = new ArrayList<>();
        boolean isComplete = true;
        for (ShardGroupInfo group : expiredGroups) {
            long groupId = group.getGroupId();
            try {
                if (group.getPolicy() == PlacementPolicy.PACK) {
                    // A PACK group only places shards, and spans partitions and tables. Each of its shards also belongs
                    // to the SPREAD group of its index, which decides whether the shard is still in use. Its shards are
                    // not queried, there can be too many for one response, and a failure would block the SPREAD groups.
                    if (group.getShardIdsCount() == 0) {
                        // A shard may have joined the group since it was listed, keep the shard.
                        starOSAgent.deleteShardGroup(Collections.singletonList(groupId), false);
                        SHARD_GROUP_DELETE_COUNTER.increase(1L);
                    } else {
                        LOG.debug("skip PACK shard group {} which still has {} shards", groupId, group.getShardIdsCount());
                    }
                    continue;
                }
                List<ShardInfo> shards = starOSAgent.listShardInfo(groupId);
                if (shards.isEmpty()) {
                    // clear the empty shard group immediately
                    starOSAgent.deleteShardGroup(Collections.singletonList(groupId));
                    SHARD_GROUP_DELETE_COUNTER.increase(1L);
                } else if (Config.meta_sync_force_delete_shard_meta) {
                    // delete shard from star manager only, not considering tablet data on be/cn
                    forceDeleteShards(groupId, starOSAgent,
                            shards.stream().map(ShardInfo::getShardId).collect(Collectors.toList()));
                } else {
                    Map<String, Set<Long>> liveDirectoryToShards = new HashMap<>();
                    for (ShardInfo shard : shards) {
                        String partitionId = shard.getShardPropertiesMap().get(LakeTablet.PROPERTY_KEY_PARTITION_ID);
                        boolean isLive = partitionId != null && livePartitionIds.contains(Long.parseLong(partitionId));
                        String directory = shard.getFilePath().getFullPath();
                        (isLive ? liveDirectoryToShards : directoryToShards)
                                .computeIfAbsent(directory, k -> new HashSet<>()).add(shard.getShardId());
                        if (isLive || partitionId == null
                                || LakeTableHelper.isSharedDirectory(directory, Long.parseLong(partitionId))) {
                            sharedDirectories.add(directory);
                        }
                    }
                    requests.addAll(liveDirectoryToShards.values());
                }
            } catch (Exception e) {
                LOG.warn("Failed to clean shard group {}, {}", groupId, e.getMessage());
                isComplete = false;
            }
        }

        int numDirectories = directoryToShards.size();
        for (ShardGroupInfo group : retainedGroups) {
            if (!isComplete || directoryToShards.isEmpty()) {
                break;
            }
            if (group.getPolicy() == PlacementPolicy.PACK) {
                continue;
            }
            try {
                for (ShardInfo shard : starOSAgent.listShardInfo(group.getGroupId())) {
                    directoryToShards.remove(shard.getFilePath().getFullPath());
                }
            } catch (Exception e) {
                LOG.warn("Failed to list the shards of shard group {}, {}", group.getGroupId(), e.getMessage());
                isComplete = false;
            }
        }
        if (!isComplete) {
            // The shards of a directory may be incomplete, retry in the next round. The requests of the live
            // partitions do not depend on the other groups.
            directoryToShards.clear();
        }
        int numDeferred = numDirectories - directoryToShards.size();
        if (requests.isEmpty() && numDirectories == 0) {
            return;
        }

        int numRemovedDirectories = 0;
        for (Map.Entry<String, Set<Long>> entry : directoryToShards.entrySet()) {
            if (sharedDirectories.contains(entry.getKey())) {
                requests.add(entry.getValue());
                continue;
            }
            try {
                if (removeDirectoryAndDeleteShards(computeResource, entry.getValue(), starOSAgent)) {
                    numRemovedDirectories++;
                }
            } catch (Exception e) {
                LOG.warn("Failed to remove directory {}, {}", entry.getKey(), e.getMessage());
            }
        }

        for (Set<Long> shardIds : requests) {
            try {
                // Since the DB and table cannot be determined, the file bundle flag is uniformly set to true,
                // allowing a single BE node to complete the tablet deletion.
                // Here, even for tables without file bundle enabled,
                // the tablet deletion can still be performed by a single node.
                //
                // Not range-distributed as far as FE can tell here; CN takes it from the metadata of the tablets.
                // What reaches here are the unused indexes of live partitions, and the directories that may have
                // tablets of another partition. Any other directory of a partition that is gone is removed above.
                dropTabletAndDeleteShard(computeResource, new ArrayList<>(shardIds), starOSAgent, true, false);
            } catch (Exception e) {
                LOG.warn("Failed to delete shards {}, {}", shardIds, e.getMessage());
            }
        }
        LOG.info("Cleaned unused shard groups of table {}: removed {} directories, requested deletion of {} shards " +
                        "in {} requests, deferred {} directories whose shard groups can't all be cleaned yet, cost: {} ms",
                expiredGroups.get(0).getLabelsOrDefault("tableId", ""), numRemovedDirectories,
                requests.stream().mapToInt(Set::size).sum(), requests.size(), numDeferred,
                System.currentTimeMillis() - start);
    }

    /**
     * Remove the directory that |shardIds| share, then delete the shards from StarMgr. If the directory can't be
     * removed, the shards stay in StarMgr, so that the next round tries it again.
     *
     * @return whether the directory is removed
     */
    private static boolean removeDirectoryAndDeleteShards(ComputeResource computeResource, Set<Long> shardIds,
                                                          StarOSAgent starOSAgent)
            throws StarClientException, DdlException {
        // The listed shards have no replicas, which choose the CN.
        ShardInfo shardInfo = starOSAgent.getShardInfo(shardIds.iterator().next(), computeResource.getWorkerGroupId());
        if (!LakeTableHelper.removeShardRootDirectory(shardInfo)) {
            return false;
        }
        starOSAgent.deleteShards(shardIds);
        SHARD_DELETE_COUNTER.increase((long) shardIds.size());
        return true;
    }

    private static void forceDeleteShards(long groupId, StarOSAgent starOSAgent, List<Long> shardIds)
            throws DdlException {
        LOG.debug("delete shards from starMgr only, shard group: {}", groupId);
        // before deleting shardIds, let's record the root directory of this shard group first
        // root directory has the format like `s3://bucket/xx/db15570/15648/15944`
        String rootDirectory = null;
        long shardId = shardIds.get(0);
        try {
            // all shards have the same root directory
            ShardInfo shardInfo = starOSAgent.getShardInfo(shardId, StarOSAgent.DEFAULT_WORKER_GROUP_ID);
            if (shardInfo != null) {
                rootDirectory = shardInfo.getFilePath().getFullPath();
            }
        } catch (Exception e) {
            LOG.warn("failed to get shard root directory from starMgr, shard id: {}, group id: {}, {}", shardId,
                    groupId, e.getMessage());
        }
        starOSAgent.deleteShards(new HashSet<>(shardIds));
        SHARD_DELETE_COUNTER.increase((long) shardIds.size());
        if (StringUtils.isNotEmpty(rootDirectory)) {
            LOG.info("shard group {} deleted from starMgr only, you may need to delete remote file path manually," +
                    " file path is: {}", groupId, rootDirectory);
        }
    }

    // get snapshot of star mgr workers and fe backend/compute node,
    // if worker not found in backend/compute node, remove it from star mgr
    public int deleteUnusedWorker() {
        int cnt = 0;
        try {
            final long workerGroupId = computeResource.getWorkerGroupId();
            List<String> workerAddresses = GlobalStateMgr.getCurrentState().getStarOSAgent().listWorkerGroupIpPort(workerGroupId);

            // filter backend
            List<Backend> backends = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackends();
            for (Backend backend : backends) {
                if (backend.getStarletPort() != 0) {
                    String workerAddr = NetUtils.getHostPortInAccessibleFormat(backend.getHost(),
                            backend.getStarletPort());
                    workerAddresses.remove(workerAddr);
                }
            }

            // filter compute node
            List<ComputeNode> computeNodes = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getComputeNodes();
            for (ComputeNode computeNode : computeNodes) {
                if (computeNode.getStarletPort() != 0) {
                    String workerAddr = NetUtils.getHostPortInAccessibleFormat(computeNode.getHost(),
                            computeNode.getStarletPort());
                    workerAddresses.remove(workerAddr);
                }
            }

            for (String unusedWorkerAddress : workerAddresses) {
                GlobalStateMgr.getCurrentState().getStarOSAgent().removeWorker(unusedWorkerAddress, workerGroupId);
                LOG.info("unused worker {} removed from star mgr", unusedWorkerAddress);
                cnt++;
            }
        } catch (Exception e) {
            LOG.warn("fail to delete unused worker, {}", e);
        }
        return cnt;
    }

    public void syncTableMetaAndColocationInfo() {
        List<Long> dbIds = GlobalStateMgr.getCurrentState().getLocalMetastore().getDbIds();
        for (Long dbId : dbIds) {
            Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
            if (db == null) {
                continue;
            }
            if (db.isSystemDatabase()) {
                continue;
            }

            List<Table> tables = GlobalStateMgr.getCurrentState().getLocalMetastore().getTables(db.getId());
            for (Table table : tables) {
                if (!table.isCloudNativeTableOrMaterializedView()) {
                    continue;
                }
                if (!GlobalStateMgr.getCurrentState().getClusterSnapshotMgr().isTableSafeToDeleteTablet(table.getId())) {
                    LOG.debug("table: {} can not be synced meta for now, because of automated cluster snapshot", table.getName());
                    continue;
                }
                try {
                    syncTableMetaAndColocationInfoInternal(db, (OlapTable) table, true /* forceDeleteData */);
                } catch (Exception e) {
                    LOG.info("fail to sync table {} meta, {}", table.getName(), e.getMessage());
                }
            }
        }
    }

    // return true if starmgr shard meta changed
    @VisibleForTesting
    public boolean syncTableMetaInternal(Database db, OlapTable table, boolean forceDeleteData) throws DdlException {
        StarOSAgent starOSAgent = GlobalStateMgr.getCurrentState().getStarOSAgent();
        HashMap<Long, Set<Long>> redundantGroupToShards = new HashMap<>();
        Set<Long> snapshotProtectedShardGroups = new HashSet<>();
        List<PhysicalPartition> physicalPartitions = new ArrayList<>();
        Locker locker = new Locker();
        // Intensive path: IS on DB + READ on this table. We only need table-scoped
        // consistency here (partition walk on one known table plus a flag flip);
        // DROP TABLE / DROP DATABASE both take DB WRITE which still conflict with
        // IS, so the manual re-check below is still sufficient to detect a drop
        // that committed before we acquired the lock.
        locker.lockTableWithIntensiveDbLock(db.getId(), table.getId(), LockType.READ);
        try {
            if (GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), table.getId()) == null) {
                return false; // table might be dropped
            }
            GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getAllPartitionsIncludeRecycleBin(table)
                    .stream()
                    .map(Partition::getSubPartitions)
                    .forEach(physicalPartitions::addAll);
            table.setShardGroupChanged(false);
        } finally {
            locker.unLockTableWithIntensiveDbLock(db.getId(), table.getId(), LockType.READ);
        }

        for (PhysicalPartition physicalPartition : physicalPartitions) {
            locker.lockTableWithIntensiveDbLock(db.getId(), table.getId(), LockType.READ);
            try {
                // schema change might replace the shards in the original shard group
                if (table.getState() != OlapTable.OlapTableState.NORMAL) {
                    return false;
                }
                // automatic bucketing will create new shards in the original shard group
                if (table.isAutomaticBucketing()) {
                    return false;
                }
                // automatic bucketing will change physicalPartitions make shard group changed even after it's done
                if (table.hasShardGroupChanged()) {
                    return false;
                }

                // no need to check db/table/partition again, everything still works
                for (MaterializedIndex materializedIndex :
                        physicalPartition.getAllMaterializedIndices(MaterializedIndex.IndexExtState.ALL)) {
                    long groupId = materializedIndex.getShardGroupId();
                    Set<Long> starmgrShardIdsSet = redundantGroupToShards.get(groupId);
                    if (starmgrShardIdsSet == null) {
                        List<Long> starmgrShardIds;
                        try {
                            starmgrShardIds = starOSAgent.listShard(groupId);
                        } catch (DdlException e) {
                            if (isShardGroupNotExist(e) && table.getPhysicalPartition(physicalPartition.getId()) == null) {
                                LOG.debug("skip syncing removed partition {} shard group {}, because it has been removed " +
                                                "from StarMgr",
                                        physicalPartition.getParentId(), groupId);
                                // This index's tablets are not subtracted, so the group must not be listed again.
                                redundantGroupToShards.put(groupId, new HashSet<>());
                                continue;
                            }
                            throw e;
                        }
                        starmgrShardIdsSet = new HashSet<>(starmgrShardIds);
                        // Remember the group even once nothing is left of it. Another index can share the group while
                        // its own shards are already gone from StarMgr (a superseded split parent); listing the group
                        // again for that index alone would make the live shards of the other indexes look redundant.
                        redundantGroupToShards.put(groupId, starmgrShardIdsSet);
                    }

                    for (Tablet tablet : materializedIndex.getTablets()) {
                        starmgrShardIdsSet.remove(tablet.getId());
                    }

                    boolean indexInSnapshot = GlobalStateMgr.getCurrentState()
                            .getClusterSnapshotMgr().isMaterializedIndexInClusterSnapshotInfo(
                                    db.getId(), table.getId(), physicalPartition.getParentId(),
                                    physicalPartition.getId(), materializedIndex.getId());
                    boolean shardGroupInSnapshot = GlobalStateMgr.getCurrentState()
                            .getClusterSnapshotMgr().isShardGroupIdInClusterSnapshotInfo(
                                    db.getId(), table.getId(), physicalPartition.getParentId(),
                                    physicalPartition.getId(), groupId);
                    if (indexInSnapshot || shardGroupInSnapshot) {
                        snapshotProtectedShardGroups.add(groupId);
                    }
                }
            } finally {
                locker.unLockTableWithIntensiveDbLock(db.getId(), table.getId(), LockType.READ);
            }
        }

        // what remains is in starmgr but not on any index in fe
        redundantGroupToShards.keySet().removeAll(snapshotProtectedShardGroups);
        redundantGroupToShards.values().removeIf(Set::isEmpty);
        redundantGroupToShards.entrySet().removeIf(entry -> hasRegisteredTablet(table, entry.getKey(), entry.getValue()));

        if (forceDeleteData) {
            boolean deleted = false;
            for (Set<Long> shardIds : redundantGroupToShards.values()) {
                try {
                    deleted |= !dropTabletAndDeleteShard(computeResource, new ArrayList<>(shardIds), starOSAgent,
                            table.isFileBundling(), table.isRangeDistribution()).isEmpty();
                } catch (Exception e) {
                    // ignore exception
                    LOG.info(e.getMessage());
                }
            }
            // A shard whose data is not deleted stays in starmgr for the next round: without it nothing would refer to
            // the data any more. The config allows to delete it anyway.
            if (!Config.meta_sync_force_delete_shard_meta) {
                return deleted;
            }
        }

        Set<Long> shardToDelete = new HashSet<>();
        redundantGroupToShards.values().forEach(shardToDelete::addAll);
        if (!shardToDelete.isEmpty()) {
            starOSAgent.deleteShards(shardToDelete);
            SHARD_DELETE_COUNTER.increase((long) shardToDelete.size());
        }
        return !shardToDelete.isEmpty();
    }

    // Deleting a shard cannot be undone. A tablet that is still registered may be live, so the comparison that found its
    // shard redundant cannot be trusted for the rest of the shard group either.
    private static boolean hasRegisteredTablet(OlapTable table, long groupId, Set<Long> redundantShardIds) {
        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        List<Long> registered = redundantShardIds.stream().filter(id -> invertedIndex.getTabletMeta(id) != null).toList();
        if (registered.isEmpty()) {
            return false;
        }
        LOG.error("Skip deleting {} redundant shards of shard group {} in table {} (id: {}): no index holds them, but {} of "
                + "their tablets are still registered, e.g. {}", redundantShardIds.size(), groupId, table.getName(),
                table.getId(), registered.size(), registered.subList(0, Math.min(registered.size(), 10)));
        REGISTERED_SHARD_KEPT_COUNTER.increase((long) registered.size());
        return true;
    }

    private boolean isShardGroupNotExist(DdlException e) {
        return e.getCause() instanceof StarClientException
                && ((StarClientException) e.getCause()).getCode() == StatusCode.NOT_EXIST;
    }

    private void syncTableColocationInfo(Database db, OlapTable table) throws DdlException {
        // quick check
        if (!GlobalStateMgr.getCurrentState().getColocateTableIndex().isMetaGroupColocateTable(table.getId())) {
            return;
        }
        Locker locker = new Locker();
        // Intensive path: IS on DB + READ on this table. Despite the "update" name,
        // the call below only reads olapTable.getShardGroupIds(); the real mutation
        // is of ColocateTableIndex's internal maps (guarded by its own writeLock)
        // and external StarOS state via updateMetaGroup(). DROP TABLE / DROP DATABASE
        // both take DB WRITE which still conflicts with IS, so the re-check below
        // still detects a drop that committed before we acquired the lock.
        locker.lockTableWithIntensiveDbLock(db.getId(), table.getId(), LockType.READ);
        try {
            // check db and table again
            if (GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(db.getId()) == null) {
                return;
            }
            if (GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), table.getId()) == null) {
                return;
            }
            GlobalStateMgr.getCurrentState().getColocateTableIndex().updateLakeTableColocationInfo(table, true /* isJoin */,
                    null /* expectGroupId */);
        } finally {
            locker.unLockTableWithIntensiveDbLock(db.getId(), table.getId(), LockType.READ);
        }
    }

    // delete all shards from this table that exist in starmgr but not in fe(mostly from schema change),
    // and update colocation info
    private void syncTableMetaAndColocationInfoInternal(Database db, OlapTable table, boolean forceDeleteData)
            throws DdlException {
        boolean changed = syncTableMetaInternal(db, table, forceDeleteData);
        // if meta is changed, need to sync colocation info
        if (changed) {
            syncTableColocationInfo(db, table);
        }
    }

    @Override
    protected void runAfterLeaseValid() {
        long newInterval = Config.star_mgr_meta_sync_interval_sec * 1000L;
        if (newInterval > 0 && getInterval() != newInterval) {
            setInterval(newInterval);
        }
        long start = System.currentTimeMillis();
        acquireBackgroundComputeResource();
        // Shard/tablet/worker deletion is an irreversible external side effect (object-store data and
        // starMgr shards). If this node started demoting mid-cycle (the interrupt may be eaten), skip the
        // destructive phase so it cannot reap shards using this node's now-stale metadata during the
        // follower window; the re-elected leader re-runs the sync from its own durable state.
        if (isCapturedLeaseValid()) {
            deleteUnusedShardAndShardGroup();
            deleteUnusedWorker();
        }
        syncTableMetaAndColocationInfo();
        long end = System.currentTimeMillis();
        META_SYNC_PROCESS_TIME_COST_TOTAL.increase((end - start) / 1000.0);
    }

    public void syncTableMeta(String dbName, String tableName, boolean forceDeleteData) throws DdlException {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbName);
        if (db == null) {
            throw new DdlException(String.format("db %s does not exist.", dbName));
        }

        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), tableName);
        if (table == null) {
            throw new DdlException(String.format("table %s does not exist.", tableName));
        }
        if (!table.isCloudNativeTableOrMaterializedView()) {
            throw new DdlException("only support cloud table or cloud mv.");
        }
        if (!GlobalStateMgr.getCurrentState().getClusterSnapshotMgr().isTableSafeToDeleteTablet(table.getId())) {
            throw new DdlException("table: " + table.getName() +
                                   " can not be synced meta for now, because of automated cluster snapshot");
        }

        syncTableMetaAndColocationInfoInternal(db, (OlapTable) table, forceDeleteData);
    }
}
