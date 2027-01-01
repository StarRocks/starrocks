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

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.staros.client.StarClientException;
import com.staros.proto.ShardInfo;
import com.staros.proto.StatusCode;
import com.starrocks.alter.AlterJobV2Builder;
import com.starrocks.alter.LakeTableAlterJobV2Builder;
import com.starrocks.alter.LakeTableRollupBuilder;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.Tablet;
import com.starrocks.common.Config;
import com.starrocks.common.StarRocksException;
import com.starrocks.proto.DropTableRequest;
import com.starrocks.proto.DropTabletCacheMeta;
import com.starrocks.proto.DropTabletCacheRequest;
import com.starrocks.proto.DropTabletCacheResponse;
import com.starrocks.proto.StatusPB;
import com.starrocks.rpc.BrpcProxy;
import com.starrocks.rpc.LakeService;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.system.ComputeNode;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.transaction.TransactionState;
import com.starrocks.warehouse.cngroup.ComputeResource;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Future;
import java.util.stream.Collectors;

public class LakeTableHelper {
    private static final Logger LOG = LogManager.getLogger(LakeTableHelper.class);

    static boolean deleteTable(long dbId, OlapTable table, boolean replay) {
        Preconditions.checkState(table.isCloudNativeTableOrMaterializedView());
        table.removeTableBinds(replay);
        // LakeTable's data cleaning operation is a time-consuming operation that may need to be repeated
        // many times before it succeeds, so we chose to let the recycle bin perform this work for two purposes:
        // 1. to avoid blocking the user's session for too long
        // 2. to utilize the recycle bin's delete retry capability to perform retries.
        GlobalStateMgr.getCurrentState().getRecycleBin().recycleTable(dbId, table, false);
        return true;
    }

    static boolean deleteTableFromRecycleBin(long dbId, OlapTable table, boolean replay) {
        Preconditions.checkState(table.isCloudNativeTableOrMaterializedView());
        table.removeTableBinds(replay);
        if (replay) {
            table.removeTabletsFromInvertedIndex();
            GlobalStateMgr.getCurrentState().getWarehouseMgr().removeTableWarehouseInfo(table.getId());
            return true;
        }
        LakeTableCleaner cleaner = new LakeTableCleaner(table);
        boolean succ = cleaner.cleanTable();
        if (succ) {
            table.removeTabletsFromInvertedIndex();
            GlobalStateMgr.getCurrentState().getWarehouseMgr().removeTableWarehouseInfo(table.getId());
        }
        return succ;
    }

    static AlterJobV2Builder alterTable(OlapTable table) {
        Preconditions.checkState(table.isCloudNativeTableOrMaterializedView());
        return new LakeTableAlterJobV2Builder(table);
    }

    static AlterJobV2Builder rollUp(OlapTable table) {
        Preconditions.checkState(table.isCloudNativeTableOrMaterializedView());
        return new LakeTableRollupBuilder(table);
    }

    static boolean removeShardRootDirectory(ShardInfo shardInfo) {
        DropTableRequest request = new DropTableRequest();
        final String path = shardInfo.getFilePath().getFullPath();
        request.tabletId = shardInfo.getShardId();
        request.path = path;
        ComputeNode node = Utils.chooseNode(shardInfo);
        if (node == null) {
            LOG.warn("Fail to remove {}: no alive node", path);
            return false;
        }
        TNetworkAddress address = new TNetworkAddress(node.getHost(), node.getBrpcPort());
        try {
            LakeService lakeService = BrpcProxy.getLakeService(address);
            StatusPB status = lakeService.dropTable(request).get().status;
            if (status != null && status.statusCode != 0) {
                LOG.warn("[{}]Fail to remove {}: {}", node.getHost(), path, StringUtils.join(status.errorMsgs, ","));
                return false;
            }
            LOG.info("Removed {} at node {}", path, node.getHost());
            return true;
        } catch (Exception e) {
            LOG.warn("Fail to remove {} on node {}: {}", path, node.getHost(), e.getMessage());
            return false;
        }
    }

    static Optional<ShardInfo> getAssociatedShardInfo(PhysicalPartition partition,
                                                      ComputeResource computeResource) throws StarClientException {
        List<MaterializedIndex> allIndices = partition.getLatestMaterializedIndices(MaterializedIndex.IndexExtState.ALL);
        final long workerGroupId = computeResource.getWorkerGroupId();
        for (MaterializedIndex materializedIndex : allIndices) {
            List<Tablet> tablets = materializedIndex.getTablets();
            if (tablets.isEmpty()) {
                continue;
            }
            LakeTablet tablet = (LakeTablet) tablets.get(0);
            try {
                if (GlobalStateMgr.isCheckpointThread()) {
                    throw new RuntimeException("Cannot call getShardInfo in checkpoint thread");
                }
                ShardInfo shardInfo = GlobalStateMgr.getCurrentState().getStarOSAgent().getShardInfo(tablet.getShardId(),
                        workerGroupId);

                return Optional.of(shardInfo);
            } catch (StarClientException e) {
                if (e.getCode() != StatusCode.NOT_EXIST) {
                    throw e;
                }
                // Shard does not exist, ignore this shard
            }
        }
        return Optional.empty();
    }

    /**
     * Attempts to drop cache for all tablets in the given partition.
     * This is a best-effort operation - errors are logged but not propagated.
     *
     * @param partition the partition whose tablet caches should be dropped
     * @param computeResource the compute resource used to locate the tablets
     */
    public static void dropPartitionCache(Partition partition, ComputeResource computeResource) {
        Map<Long, Long> tablets = new HashMap<>();
        // if we reach here, only catalog recycle bin will touch partition,
        // so we don't need db or table lock here
        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        partition.getSubPartitions().forEach(physicalPartition -> {
            long visibleVersion = physicalPartition.getVisibleVersion();
            physicalPartition.getAllMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE)
                    .forEach(materializedIndex ->
                            materializedIndex.getTablets().forEach(tablet ->
                            tablets.put(tablet.getId(), visibleVersion)));
        });
        Map<Long /* beId */, List<Pair<Long /* tabletId */, Long /* version */>>> tabletsByBeMap = new HashMap<>();
        for (Map.Entry<Long, Long> entry : tablets.entrySet()) {
            try {
                long beId = globalStateMgr.getStarOSAgent().getPrimaryComputeNodeIdByShard(
                        entry.getKey(), computeResource.getWorkerGroupId());
                tabletsByBeMap.computeIfAbsent(beId,
                        k -> Lists.newArrayList()).add(Pair.of(entry.getKey(), entry.getValue()));
            } catch (StarRocksException e) {
                // still continue, drop cache is a try-at-best behavior
                LOG.debug("Fail to get replica for tablet {} when drop cache, error: {}.",
                        entry.getKey(), e.getMessage());
            }
        }

        Map<Long, Future<DropTabletCacheResponse>> futureMap = new HashMap<>();
        for (Map.Entry<Long, List<Pair<Long, Long>>> entry : tabletsByBeMap.entrySet()) {
            long beId = entry.getKey();
            ComputeNode node = globalStateMgr.getNodeMgr().getClusterInfo()
                    .getBackendOrComputeNode(beId);
            if (node == null) {
                LOG.debug("Node {} not exist when drop cache.", beId);
                continue;
            }

            List<DropTabletCacheMeta> metas = Lists.newArrayList();
            for (Pair<Long, Long> e : entry.getValue()) {
                DropTabletCacheMeta meta = new DropTabletCacheMeta();
                meta.tabletId = e.getKey();
                meta.version = e.getValue();
                metas.add(meta);
            }
            DropTabletCacheRequest request = new DropTabletCacheRequest();
            request.tablets = metas;
            try {
                LakeService lakeService = BrpcProxy.getLakeService(node.getHost(), node.getBrpcPort());
                futureMap.put(beId, lakeService.dropTabletCache(request));
            } catch (Throwable e) {
                LOG.debug("Fail to send rpc request to node: {} when drop cache, error: {}.",
                        node.toString(), e.getMessage());
            }
        }

        for (Map.Entry<Long, Future<DropTabletCacheResponse>> entry : futureMap.entrySet()) {
            long beId = entry.getKey();
            Future<DropTabletCacheResponse> future = entry.getValue();
            DropTabletCacheResponse response = null;
            try {
                response = future.get();
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                LOG.debug("Interrupted while waiting for response from node: {} when drop cache, error: {}.",
                        beId, exception.getMessage());
                continue;
            } catch (Exception e) {
                LOG.debug("Failed to get response from node: {} when drop cache, error: {}.",
                        beId, e.getMessage());
                continue;
            }
            if (response != null && response.status != null && response.status.statusCode != 0) {
                String errorMsg = "";
                if (response.status.errorMsgs != null && !response.status.errorMsgs.isEmpty()) {
                    errorMsg = response.status.errorMsgs.get(0);
                }
                LOG.debug("Failed to drop cache from node: {}, error: {}.", beId, errorMsg);
            }
        }
    }

    static boolean removePartitionDirectory(Partition partition, ComputeResource computeResource, boolean dropCache)
            throws StarClientException {
        return removePartitionDirectory(partition, computeResource, dropCache, false);
    }

    static boolean removePartitionDirectory(Partition partition, ComputeResource computeResource, boolean dropCache,
                                            boolean forceRemoveSharedDirectory) throws StarClientException {
        boolean ret = true;

        if (Config.lake_enable_drop_tablet_cache && dropCache) {
            dropPartitionCache(partition, computeResource);
        }

        // Track removed paths to avoid double-removal when multiple sub-partitions share the same
        // underlying directory (common when forceRemoveSharedDirectory=true for table deletion).
        // Without deduplication, the second removal fails with a non-zero status code even though
        // the directory is already gone, causing erasePartition() to retry indefinitely.
        Set<String> removedPaths = new HashSet<>();
        for (PhysicalPartition subPartition : partition.getSubPartitions()) {
            ShardInfo shardInfo = getAssociatedShardInfo(subPartition, computeResource).orElse(null);
            if (shardInfo == null) {
                LOG.info("Skipped remove directory of empty partition {}", subPartition.getId());
                continue;
            }
            String path = shardInfo.getFilePath().getFullPath();
            if (!forceRemoveSharedDirectory && isSharedDirectory(path, subPartition.getId())) {
                LOG.info("Skipped remove possible directory shared by multiple partitions: {}", path);
                continue;
            }
            if (removedPaths.add(path) && !removeShardRootDirectory(shardInfo)) {
                ret = false;
            }
        }
        return ret;
    }

    /**
     * Id-based variant of {@link #removePartitionDirectory(Partition, ComputeResource, boolean, boolean)}
     * used by {@code RecycleLakeDeletedPartitionInfo}, which retains only a flat descriptor of a
     * non-recoverable lake partition instead of the full object graph. {@code subPartitions} carries one
     * entry per physical sub-partition as {physicalPartitionId, shardId}.
     */
    static boolean removePartitionDirectory(ComputeResource computeResource,
                                            List<long[]> physicalPartitionToShardIds,
                                            boolean forceRemoveSharedDirectory) throws StarClientException {
        boolean ret = true;
        Set<String> removedPaths = new HashSet<>();
        for (long[] pair : physicalPartitionToShardIds) {
            long physicalPartitionId = pair[0];
            long shardId = pair[1];
            if (shardId < 0) {
                LOG.info("Skipped remove directory of empty physical partition {}", physicalPartitionId);
                continue;
            }
            ShardInfo shardInfo;
            try {
                shardInfo = GlobalStateMgr.getCurrentState().getStarOSAgent()
                        .getShardInfo(shardId, computeResource.getWorkerGroupId());
            } catch (StarClientException e) {
                if (e.getCode() == StatusCode.NOT_EXIST) {
                    // Shard already gone, nothing to remove.
                    continue;
                }
                throw e;
            }
            String path = shardInfo.getFilePath().getFullPath();
            if (!forceRemoveSharedDirectory && isSharedDirectory(path, physicalPartitionId)) {
                LOG.info("Skipped remove possible directory shared by multiple partitions: {}", path);
                continue;
            }
            if (removedPaths.add(path) && !removeShardRootDirectory(shardInfo)) {
                ret = false;
            }
        }
        return ret;
    }

    /**
     * delete `partition`'s all shard group meta (shards meta included) from starmanager
     */
    static void deleteShardGroupMeta(Partition partition)  {
        // use Set to avoid duplicate shard group id
        Collection<PhysicalPartition> subPartitions = partition.getSubPartitions();
        Set<Long> needRemoveShardGroupIdSet = new HashSet<>();
        for (PhysicalPartition subPartition : subPartitions) {
            for (MaterializedIndex index : subPartition.getAllMaterializedIndices(MaterializedIndex.IndexExtState.ALL)) {
                needRemoveShardGroupIdSet.add(index.getShardGroupId());
            }
        }
        deleteShardGroupMeta(needRemoveShardGroupIdSet);
    }

    /**
     * Id-based variant of {@link #deleteShardGroupMeta(Partition)} for descriptors that no longer hold
     * the partition object graph.
     */
    static void deleteShardGroupMeta(Set<Long> needRemoveShardGroupIdSet) {
        if (needRemoveShardGroupIdSet.isEmpty()) {
            return;
        }
        StarOSAgent starOSAgent = GlobalStateMgr.getCurrentState().getStarOSAgent();
        starOSAgent.deleteShardGroup(new ArrayList<>(needRemoveShardGroupIdSet));
        LOG.debug("Deleted shard group related to partition, group ids: {}", needRemoveShardGroupIdSet);
    }

    public static boolean isSharedPartitionDirectory(PhysicalPartition physicalPartition, ComputeResource computeResource)
            throws StarClientException {
        ShardInfo shardInfo = getAssociatedShardInfo(physicalPartition, computeResource).orElse(null);
        if (shardInfo == null) {
            return false;
        }
        return isSharedDirectory(shardInfo.getFilePath().getFullPath(), physicalPartition.getId());
    }

    /**
     * Check if a directory is shared by multiple partitions.
     * If {@code path} ends with {@code partitionId}, it is considered exclusive to the
     * partition, otherwise it is considered shared.
     * <p>
     * Reference: {@link OlapTable#getPartitionFilePathInfo(long)}
     *
     * @return true if the directory is a shared directory, false otherwise
     */
    public static boolean isSharedDirectory(String path, long physicalPartitionId) {
        return !path.endsWith(String.format("/%d", physicalPartitionId));
    }

    /**
     * For version compatibility reason, check if column unique id is valid, and if finding any we should restore
     * column unique id
     *
     * @param table the table to restore column unique id
     */
    public static void restoreColumnUniqueIdIfNeeded(OlapTable table) {
        for (MaterializedIndexMeta indexMeta : table.getIndexMetaIdToMeta().values()) {
            List<Column> indexMetaSchema = indexMeta.getSchema();
            // check and restore column unique id for each schema
            if (restoreColumnUniqueId(indexMetaSchema)) {
                LOG.info("Column unique ids in table {} with index meta {} have been restored, columns size: {}",
                        table.getName(), indexMeta.getIndexMetaId(), indexMetaSchema.size());
            }
        }
    }

    /**
     * For tables created in the old version of StarRocks cluster, the column unique id is generated on BE and
     * is not saved in FE catalog. For these tables, we want to be able to record their column unique id in the
     * catalog after the upgrade, and the column unique id recorded must be consistent with the one on BE.
     * For shared data mode, the algorithm to generate column unique id on BE is simple: take the subscript of
     * each column as their unique id, so here we just need to follow the same algorithm to calculate the unique
     * id of each column.
     *
     * @param indexMetaSchema the columns to restore column unique id
     * @return true if the column unique id is restored, false otherwise
     */
    public static boolean restoreColumnUniqueId(List<Column> indexMetaSchema) {
        // unique id should have a integer value greater than or equal to 0
        boolean hasInvalidUniqueId = indexMetaSchema.stream().anyMatch(column -> column.getUniqueId() < 0);
        if (!hasInvalidUniqueId) {
            return false;
        }
        for (int i = 0; i < indexMetaSchema.size(); i++) {
            Column col = indexMetaSchema.get(i);
            col.setUniqueId(i);
        }
        return true;
    }

    public static boolean supportCombinedTxnLog(TransactionState.LoadJobSourceType sourceType) {
        return RunMode.isSharedDataMode() && Config.lake_use_combined_txn_log && sourceType.isLoadingTransaction();
    }

    // for now, only loading txn and compaction txn support combined txn log
    public static boolean isTransactionSupportCombinedTxnLog(TransactionState.LoadJobSourceType sourceType) {
        return sourceType.isLoadingTransaction() || sourceType == TransactionState.LoadJobSourceType.LAKE_COMPACTION;
    }

    // if one of the tables in tableIdList is LakeTable with file bundling, return true
    // else return false
    public static boolean fileBundling(long dbId, List<Long> tableIdList) {
        if (!RunMode.isSharedDataMode()) {
            return false;
        }
        // for each tableIdList
        for (Long tableId : tableIdList) {
            OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(dbId, tableId);
            if (table == null) {
                continue;
            }
            // check if table is LakeTable with file bundling
            if (table.isFileBundling()) {
                return true;
            }
        }
        return false;
    }

    public static Optional<Long> extractIdFromPath(String path) {
        if (path == null) {
            return Optional.empty();
        }
    
        int lastSlashIndex = path.lastIndexOf('/');
        if (lastSlashIndex == -1 || lastSlashIndex == path.length() - 1) {
            return Optional.empty();
        }
    
        String idPart = path.substring(lastSlashIndex + 1);
        try {
            return Optional.of(Long.parseLong(idPart));
        } catch (NumberFormatException e) {
            return Optional.empty();
        }
    }

    // Rollups created by old versions placed their tablets under the logical partition's directory instead of
    // the physical partition's, and publishing such tablets with file bundling fails.
    public static boolean checkLakeRollupAllowFileBundling(OlapTable table) {
        return table.getPartitions().stream()
                .flatMap(partition -> partition.getSubPartitions().stream())
                .allMatch(physicalPartition -> {
                    long physicalPartitionId = physicalPartition.getId();
                    List<Long> shardIds = physicalPartition.getAllMaterializedIndices(MaterializedIndex.IndexExtState.ALL)
                            .stream()
                            .flatMap(index -> index.getTablets().stream())
                            .map(tablet -> ((LakeTablet) tablet).getShardId())
                            .collect(Collectors.toList());

                    if (shardIds.isEmpty()) {
                        return true;
                    }
                    List<ShardInfo> shardInfos = new ArrayList<>();
                    try {
                        shardInfos = GlobalStateMgr.getCurrentState().getStarOSAgent()
                                .getShardInfo(shardIds, StarOSAgent.DEFAULT_WORKER_GROUP_ID);
                    } catch (Exception e) {
                        LOG.warn("checkLakeRollupAllowFileBundling got exception: {}", e.getMessage());
                        return false;
                    }
                    return shardInfos.stream()
                            .allMatch(shardInfo -> extractIdFromPath(shardInfo.getFilePath().getFullPath())
                                    .map(id -> id == physicalPartitionId)
                                    .orElse(false));
                });
    }

    /**
     * Computes the minimum active transaction ID that must be preserved for vacuum operations.
     * This considers:
     * 1. Database-level minimum active transaction ID from the global transaction manager
     * 2. Active schema change jobs' transaction IDs
     * 3. Active rollup (materialized view) jobs' transaction IDs
     * 4. Unfinished tablet split and merge jobs' transaction IDs
     *
     * The minimum across all these sources is returned to ensure vacuum does not delete
     * data still needed by any active operation.
     *
     * @param dbId the database ID
     * @param tableId the table ID
     * @return the minimum active transaction ID that must be preserved
     */
    public static long computeMinActiveTxnId(long dbId, long tableId) {
        long dbMinTxnId = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                .getMinActiveTxnIdOfDatabase(dbId);
        Optional<Long> schemaChangeMinTxnId = GlobalStateMgr.getCurrentState().getSchemaChangeHandler()
                .getActiveTxnIdOfTable(tableId);
        Optional<Long> rollupMinTxnId = GlobalStateMgr.getCurrentState().getRollupHandler()
                .getActiveTxnIdOfTable(tableId);
        Optional<Long> reshardMinTxnId = GlobalStateMgr.getCurrentState().getTabletReshardJobMgr()
                .getActiveTxnIdOfTable(tableId);
        return Math.min(Math.min(dbMinTxnId, schemaChangeMinTxnId.orElse(Long.MAX_VALUE)),
                Math.min(rollupMinTxnId.orElse(Long.MAX_VALUE), reshardMinTxnId.orElse(Long.MAX_VALUE)));
    }
}
