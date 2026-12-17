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
import com.google.common.collect.Maps;
import com.staros.client.StarClient;
import com.staros.client.StarClientException;
import com.staros.manager.StarManagerServer;
import com.staros.proto.CacheEnableState;
import com.staros.proto.CreateMetaGroupInfo;
import com.staros.proto.CreateShardGroupInfo;
import com.staros.proto.CreateShardInfo;
import com.staros.proto.FileCacheInfo;
import com.staros.proto.FilePathInfo;
import com.staros.proto.FileStoreInfo;
import com.staros.proto.FileStoreType;
import com.staros.proto.JoinMetaGroupInfo;
import com.staros.proto.PlacementPolicy;
import com.staros.proto.PlacementPreference;
import com.staros.proto.PlacementRelationship;
import com.staros.proto.QuitMetaGroupInfo;
import com.staros.proto.ReplicaInfo;
import com.staros.proto.ReplicationType;
import com.staros.proto.ServiceInfo;
import com.staros.proto.ShardGroupInfo;
import com.staros.proto.ShardInfo;
import com.staros.proto.StatusCode;
import com.staros.proto.UpdateMetaGroupInfo;
import com.staros.proto.UpdateShardGroupInfo;
import com.staros.proto.UpdateShardInfo;
import com.staros.proto.WarmupLevel;
import com.staros.proto.WorkerDrainStatus;
import com.staros.proto.WorkerGroupDetailInfo;
import com.staros.proto.WorkerGroupSpec;
import com.staros.proto.WorkerInfo;
import com.staros.util.Constant;
import com.staros.util.LockCloseable;
import com.starrocks.catalog.Partition;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.InternalErrorCode;
import com.starrocks.common.StarRocksException;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.system.ComputeNode;
import com.starrocks.warehouse.cngroup.ComputeResource;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import javax.validation.constraints.NotNull;

/**
 * StarOSAgent is responsible for
 * 1. Encapsulation of StarClient api.
 * 2. Maintenance of StarOS worker to StarRocks node map.
 */
public class StarOSAgent {
    private static final Logger LOG = LogManager.getLogger(StarOSAgent.class);

    public static final String SERVICE_NAME = "starrocks";

    // warehouse -> worker_group
    //  index -> worker_group_id
    public static final long DEFAULT_WORKER_GROUP_ID = 0L;

    protected StarClient client;
    protected String serviceId;
    protected Map<String, Long> workerToId;
    // The value of this map is the id of backends or compute nodes
    protected Map<Long, Long> workerToNode;
    protected ReentrantReadWriteLock rwLock;

    // NOTE: a simple record to return shard group infos and next shard group id when listing shard groups.
    // This is used to avoid the difficulty of mocking an interface with returned type of `Pair`, throwing
    // java.util.Map$Entry is not mockable.
    public record ListShardGroupResult(List<ShardGroupInfo> shardGroupInfos, long nextShardGroupId) {
    }

    public StarOSAgent() {
        serviceId = "";
        workerToId = Maps.newHashMap();
        workerToNode = Maps.newHashMap();
        rwLock = new ReentrantReadWriteLock();
    }

    public boolean init(StarManagerServer server) {
        client = new StarClient(server);
        client.connectServer(String.format("127.0.0.1:%d", Config.cloud_native_meta_port));
        GlobalStateMgr.getCurrentState().getConfigRefreshDaemon().registerListener(() -> {
            client.setClientReadTimeoutSec(Config.star_client_read_timeout_seconds);
            client.setClientListTimeoutSec(Config.star_client_list_timeout_seconds);
            client.setClientWriteTimeoutSec(Config.star_client_write_timeout_seconds);
        });
        return true;
    }

    public StarClient initForTest() {
        client = new StarClient(null);
        client.connectServer(String.format("127.0.0.1:%d", Config.cloud_native_meta_port));
        return client;
    }

    protected void prepare() {
        if (!serviceId.isEmpty()) {
            return;
        }

        try (LockCloseable ignored = new LockCloseable(rwLock.readLock())) {
            if (!serviceId.isEmpty()) {
                return;
            }
        }

        try (LockCloseable ignored = new LockCloseable(rwLock.writeLock())) {
            if (serviceId.isEmpty()) {
                getServiceId();
            }
        }
    }

    public void getServiceId() {
        try {
            ServiceInfo serviceInfo = client.getServiceInfoByName(SERVICE_NAME);
            serviceId = serviceInfo.getServiceId();
        } catch (StarClientException e) {
            LOG.warn("Failed to get serviceId from starMgr. Error: {}", e.getMessage());
            return;
        }
        LOG.info("get serviceId {} from starMgr", serviceId);
    }

    public String getRawServiceId() {
        return serviceId;
    }

    public String addFileStore(FileStoreInfo fsInfo) throws DdlException {
        prepare();
        try {
            return client.addFileStore(fsInfo, serviceId);
        } catch (StarClientException e) {
            throw new DdlException("Failed to add file store, error: " + e.getMessage());
        }
    }

    public void removeFileStoreByName(String fsName) throws DdlException {
        prepare();
        try {
            client.removeFileStoreByName(fsName, serviceId);
        } catch (StarClientException e) {
            throw new DdlException("Failed to remove file store, error: " + e.getMessage());
        }
    }

    public void updateFileStore(FileStoreInfo fsInfo) throws DdlException {
        prepare();
        try {
            client.updateFileStore(fsInfo, serviceId);
        } catch (StarClientException e) {
            throw new DdlException("Failed to update file store, error: " + e.getMessage());
        }
    }

    public void replaceFileStore(FileStoreInfo fsInfo) throws DdlException {
        prepare();
        try {
            client.replaceFileStore(fsInfo, serviceId);
        } catch (StarClientException e) {
            throw new DdlException("Failed to update file store, error: " + e.getMessage());
        }
    }

    public FileStoreInfo getFileStoreByName(String fsName) throws DdlException {
        prepare();
        try {
            return client.getFileStoreByName(fsName, serviceId);
        } catch (StarClientException e) {
            if (e.getCode() == StatusCode.NOT_EXIST) {
                return null;
            }
            throw new DdlException("Failed to get file store, error: " + e.getMessage());
        }
    }

    public FileStoreInfo getFileStore(String fsKey) throws DdlException {
        prepare();
        try {
            return client.getFileStore(fsKey, serviceId);
        } catch (StarClientException e) {
            if (e.getCode() == StatusCode.NOT_EXIST) {
                return null;
            }
            throw new DdlException("Failed to get file store, error: " + e.getMessage());
        }
    }

    public List<FileStoreInfo> listFileStore() throws DdlException {
        prepare();
        try {
            return client.listFileStore(serviceId);
        } catch (StarClientException e) {
            throw new DdlException("Failed to list file store, error: " + e.getMessage());
        }
    }

    private FileStoreType getFileStoreType(String storageType) {
        if (storageType == null) {
            return null;
        }
        for (FileStoreType type : FileStoreType.values()) {
            if (type.name().equalsIgnoreCase(storageType)) {
                return type;
            }
        }
        return null;
    }

    private static String constructTablePath(long dbId, long tableId) {
        return String.format("db%d/%d", dbId, tableId);
    }

    public FilePathInfo allocateFilePath(long dbId, long tableId) throws DdlException {
        prepare();
        try {
            FileStoreType fsType = getFileStoreType(Config.cloud_native_storage_type);
            if (fsType == null || fsType == FileStoreType.INVALID) {
                throw new DdlException("Invalid cloud native storage type: " + Config.cloud_native_storage_type);
            }
            String suffix = constructTablePath(dbId, tableId);
            FilePathInfo pathInfo = client.allocateFilePath(serviceId, fsType, suffix);
            LOG.debug("Allocate file path from starmgr: {}", pathInfo);
            return pathInfo;
        } catch (StarClientException e) {
            throw new DdlException("Failed to allocate file path from StarMgr, error: " + e.getMessage());
        }
    }

    /**
     * Currently this method is used for cluster migration, where we need to build source cluster's file path with
     * their service id
     * @param otherServiceId the source cluster's service id
     * @throws DdlException
     */
    public FilePathInfo allocateFilePathFromOtherService(String storageVolumeId, long dbId,
                                                         long tableId, String otherServiceId) throws DdlException {
        prepare();
        try {
            String suffix = constructTablePath(dbId, tableId);
            FilePathInfo pathInfo = client.allocateFilePath(serviceId, storageVolumeId, suffix, otherServiceId);
            LOG.debug("Allocate file path from starmgr: {}", pathInfo);
            return pathInfo;
        } catch (StarClientException e) {
            throw new DdlException("Failed to allocate file path from StarMgr, error: " + e.getMessage());
        }
    }

    public FilePathInfo allocateFilePath(String storageVolumeId, long dbId, long tableId) throws DdlException {
        prepare();
        try {
            String suffix = constructTablePath(dbId, tableId);
            FilePathInfo pathInfo = client.allocateFilePath(serviceId, storageVolumeId, suffix);
            LOG.debug("Allocate file path from starmgr: {}", pathInfo);
            return pathInfo;
        } catch (StarClientException e) {
            throw new DdlException("Failed to allocate file path from StarMgr, error: " + e.getMessage());
        }
    }

    public FilePathInfo allocateFilePath(String storageVolumeId, String rootDir) throws DdlException {
        prepare();
        try {
            FilePathInfo pathInfo = client.allocateFilePath(serviceId, storageVolumeId, "", rootDir);
            LOG.info("Allocate file path from starmgr: {}", pathInfo);
            return pathInfo;
        } catch (StarClientException e) {
            throw new DdlException("Failed to allocate file path from StarMgr, error: " + e.getMessage());
        }
    }

    public boolean registerAndBootstrapService() {
        try {
            client.registerService("starrocks");
        } catch (StarClientException e) {
            if (e.getCode() != StatusCode.ALREADY_EXIST) {
                LOG.error("Failed to register service from starMgr. Error: {}", e);
                return false;
            }
        }

        try (LockCloseable lock = new LockCloseable(rwLock.writeLock())) {
            try {
                serviceId = client.bootstrapService("starrocks", SERVICE_NAME);
                LOG.info("get serviceId: {} by bootstrapService to starMgr", serviceId);
            } catch (StarClientException e) {
                if (e.getCode() != StatusCode.ALREADY_EXIST) {
                    LOG.error("Failed to bootstrap service from starMgr. Error: {}", e);
                    return false;
                } else {
                    getServiceId();
                }
            }
        }
        return true;
    }

    // for ut only
    public long getWorkerId(String workerIpPort) {
        try (LockCloseable lock = new LockCloseable(rwLock.readLock())) {
            return workerToId.get(workerIpPort);
        }
    }

    private long getWorker(String workerIpPort) throws DdlException {
        long workerId = -1;
        try (LockCloseable lock = new LockCloseable(rwLock.readLock())) {
            if (workerToId.containsKey(workerIpPort)) {
                workerId = workerToId.get(workerIpPort);

            } else {
                // When FE && staros restart, workerToId is Empty, but staros already persisted
                // worker infos, so we need to get workerId from starMgr
                try {
                    WorkerInfo workerInfo = client.getWorkerInfo(serviceId, workerIpPort);
                    workerId = workerInfo.getWorkerId();
                } catch (StarClientException e) {
                    if (e.getCode() != StatusCode.NOT_EXIST) {
                        throw new DdlException("Failed to get worker id from starMgr. error: "
                                + e.getMessage());
                    }

                    LOG.info("worker {} not exist.", workerIpPort);
                }
            }
        }

        return workerId;
    }

    public long getWorkerTabletNum(String workerIpPort) {
        prepare();
        try {
            WorkerInfo workerInfo = client.getWorkerInfo(serviceId, workerIpPort);
            return workerInfo.getTabletNum();
        } catch (StarClientException e) {
            LOG.info("Failed to get worker tablet num from starMgr, Error: {}.", e.getMessage());
        }
        return 0;
    }

    /**
     * create a worker to represent the node in StarMgr
     *
     * @param nodeId can be backend id or compute node id
     * @param workerIpPort
     * @param workerGroupId
     */
    public void addWorker(long nodeId, String workerIpPort, long workerGroupId) {
        prepare();
        try (LockCloseable lock = new LockCloseable(rwLock.writeLock())) {
            if (serviceId.equals("")) {
                LOG.warn("When addWorker serviceId is empty");
                return;
            }

            if (workerToId.containsKey(workerIpPort)) {
                return;
            }

            long workerId = -1;
            try {
                workerId = client.addWorker(serviceId, workerIpPort, workerGroupId);
            } catch (StarClientException e) {
                if (e.getCode() != StatusCode.ALREADY_EXIST) {
                    LOG.warn("Failed to addWorker. Error: {}", e.getMessage());
                    return;
                } else {
                    // get workerId from starMgr
                    try {
                        WorkerInfo workerInfo = client.getWorkerInfo(serviceId, workerIpPort);
                        workerId = workerInfo.getWorkerId();
                    } catch (StarClientException e2) {
                        LOG.warn("Failed to get getWorkerInfo. Error: {}", e2.getMessage());
                        return;
                    }
                    LOG.info("worker {} already added in starMgr", workerId);
                }
            }
            tryRemovePreviousWorker(nodeId);
            workerToId.put(workerIpPort, workerId);
            workerToNode.put(workerId, nodeId);
            LOG.info("add worker {} success, nodeId is {}", workerId, nodeId);
        }
    }

    // remove previous worker with same node id
    private void tryRemovePreviousWorker(long nodeId) {
        long prevWorkerId = getWorkerIdByNodeIdInternal(nodeId);
        if (prevWorkerId < 0) {
            return;
        }
        try {
            client.removeWorker(serviceId, prevWorkerId);
        } catch (StarClientException e) {
            // TODO: fix this corner case later in star mgr
            LOG.error("Failed to remove worker {} with node id {}. error: {}", prevWorkerId, nodeId, e.getMessage());
        }
        workerToNode.remove(prevWorkerId);
        workerToId.entrySet().removeIf(e -> e.getValue() == prevWorkerId);
    }

    public void removeWorker(String workerIpPort, long workerGroupId) throws DdlException {
        prepare();

        long workerId = getWorker(workerIpPort);

        try {
            client.removeWorker(serviceId, workerId, workerGroupId);
        } catch (StarClientException e) {
            // when multi threads remove this worker, maybe we would get "NOT_EXIST"
            // but it is right, so only need to throw exception
            // if code is not StarClientException.ExceptionCode.NOT_EXIST
            if (e.getCode() != StatusCode.NOT_EXIST) {
                throw new DdlException("Failed to remove worker. error: " + e.getMessage());
            }
        }

        removeWorkerFromMap(workerId, workerIpPort);
    }

    /**
     * Sets or clears the draining mark of a worker. StarMgr hands the replicas of a draining worker over to other
     * workers of its group in the background, and keeps returning the draining worker as a location of a shard, so
     * the worker serves a shard until another worker is ready for it. Setting the value the worker already has
     * changes nothing.
     */
    public void setWorkerDraining(String workerIpPort, long workerGroupId, boolean draining) throws DdlException {
        prepare();

        long workerId = getExistingWorker(workerIpPort);
        try {
            client.updateWorkerDraining(serviceId, workerId, workerGroupId, draining);
        } catch (StarClientException e) {
            throw new DdlException("Failed to set worker draining. error: " + e.getMessage());
        }
    }

    /**
     * Sets the draining mark of a worker together with the workers its replicas may be handed over to.
     * A non-empty targetWorkerIpPorts makes them the only workers that receive the replicas; the workers in
     * excludeWorkerIpPorts never receive them. Both lists replace the ones StarMgr stored for the worker before,
     * and StarMgr drops them when the draining mark is cleared.
     */
    public void setWorkerDraining(String workerIpPort, long workerGroupId, List<String> targetWorkerIpPorts,
                                  List<String> excludeWorkerIpPorts) throws DdlException {
        prepare();

        long workerId = getExistingWorker(workerIpPort);
        List<Long> targetWorkerIds = new ArrayList<>();
        for (String target : targetWorkerIpPorts) {
            targetWorkerIds.add(getExistingWorker(target));
        }
        List<Long> excludeWorkerIds = new ArrayList<>();
        for (String exclude : excludeWorkerIpPorts) {
            excludeWorkerIds.add(getExistingWorker(exclude));
        }
        try {
            updateDrainingWorker(workerId, workerGroupId, targetWorkerIds, excludeWorkerIds);
        } catch (StarClientException e) {
            throw new DdlException("Failed to set worker draining. error: " + e.getMessage());
        }
    }

    // The only call of the client method that sets the draining mark of a worker with its handover lists.
    private void updateDrainingWorker(long workerId, long workerGroupId, List<Long> targetWorkerIds,
                                      List<Long> excludeWorkerIds) throws StarClientException {
        client.updateWorker(serviceId, workerId, workerGroupId, true, targetWorkerIds, excludeWorkerIds);
    }

    private long getExistingWorker(String workerIpPort) throws DdlException {
        long workerId = getWorker(workerIpPort);
        if (workerId < 0) {
            throw new DdlException("worker " + workerIpPort + " does not exist");
        }
        return workerId;
    }

    /**
     * @return whether the worker carries the draining mark, or null if the worker does not exist
     */
    public Boolean isWorkerDraining(String workerIpPort) throws DdlException {
        WorkerInfo workerInfo = getWorkerInfoIfExists(workerIpPort);
        return workerInfo == null ? null : workerInfo.getDraining();
    }

    private WorkerInfo getWorkerInfoIfExists(String workerIpPort) throws DdlException {
        prepare();
        try {
            return client.getWorkerInfo(serviceId, workerIpPort);
        } catch (StarClientException e) {
            if (e.getCode() == StatusCode.NOT_EXIST) {
                return null;
            }
            throw new DdlException("Failed to get worker info from starMgr. error: " + e.getMessage());
        }
    }

    public void removeWorkerFromMap(long workerId, String workerIpPort) {
        try (LockCloseable lock = new LockCloseable(rwLock.writeLock())) {
            workerToNode.remove(workerId);
            workerToId.remove(workerIpPort);
        }

        LOG.info("remove worker {} success from StarMgr", workerIpPort);
    }

    public void removeWorkerFromMap(String workerIpPort) {
        try (LockCloseable lock = new LockCloseable(rwLock.writeLock())) {
            Long workerId = workerToId.remove(workerIpPort);
            if (workerId != null) {
                workerToNode.remove(workerId);
            }
        }
        LOG.info("remove worker {} success from StarMgr", workerIpPort);
    }

    /**
     * get the worker id by node id
     *
     * @param nodeId can be backend id or compute node id
     */
    public long getWorkerIdByNodeId(long nodeId) {
        try (LockCloseable lock = new LockCloseable(rwLock.readLock())) {
            return getWorkerIdByNodeIdInternal(nodeId);
        }
    }

    // nodeId can be backend id or compute node id
    private long getWorkerIdByNodeIdInternal(long nodeId) {
        long workerId = -1;
        for (Map.Entry<Long, Long> entry : workerToNode.entrySet()) {
            if (entry.getValue() == nodeId) {
                workerId = entry.getKey();
                break;
            }
        }
        return workerId;
    }

    /**
     * Gets how far StarMgr is with handing the shards of a draining worker over to other workers.
     *
     * @return null if the progress is unknown: the worker does not exist, is not draining, or StarMgr has not
     * computed its progress yet. Null never means that the handover is complete.
     */
    public WorkerDrainStatus getWorkerDrainStatus(String workerIpPort) throws DdlException {
        prepare();

        long workerId = getWorker(workerIpPort);
        if (workerId < 0) {
            return null;
        }
        try {
            return client.getWorkerDrainStatus(serviceId, workerId);
        } catch (StarClientException e) {
            if (e.getCode() == StatusCode.NOT_EXIST) {
                return null;
            }
            throw new DdlException("Failed to get worker drain status from starMgr. error: " + e.getMessage());
        }
    }

    public long createShardGroup(long dbId, long tableId, long partitionId, long indexId) throws DdlException {
        return createShardGroup(dbId, tableId, partitionId, indexId, PlacementPolicy.SPREAD);
    }

    public long createShardGroup(long dbId, long tableId, long partitionId, long indexId,
                                  PlacementPolicy placementPolicy) throws DdlException {
        prepare();
        List<ShardGroupInfo> shardGroupInfos = null;
        try {
            List<CreateShardGroupInfo> createShardGroupInfos = new ArrayList<>();
            createShardGroupInfos.add(CreateShardGroupInfo.newBuilder()
                    .setPolicy(placementPolicy)
                    .putLabels("dbId", String.valueOf(dbId))
                    .putLabels("tableId", String.valueOf(tableId))
                    .putLabels("partitionId", String.valueOf(partitionId))
                    .putLabels("indexId", String.valueOf(indexId))
                    .putProperties("createTime", String.valueOf(System.currentTimeMillis()))
                    .build());
            shardGroupInfos = client.createShardGroup(serviceId, createShardGroupInfos);
            LOG.debug("Create shard group success. shard group infos: {}", shardGroupInfos);
            Preconditions.checkState(shardGroupInfos.size() == 1);
        } catch (StarClientException e) {
            throw new DdlException("Failed to create shard group. error: " + e.getMessage());
        }
        return shardGroupInfos.get(0).getGroupId();
    }

    // Used only for shared-data cluster replication
    public long createShardGroupForVirtualTablet() throws DdlException {
        prepare();
        List<ShardGroupInfo> shardGroupInfos;
        try {
            List<CreateShardGroupInfo> createShardGroupInfos = new ArrayList<>();
            createShardGroupInfos.add(CreateShardGroupInfo.newBuilder()
                    .setPolicy(PlacementPolicy.SPREAD)
                    .putProperties("createTime", String.valueOf(System.currentTimeMillis()))
                    .build());
            shardGroupInfos = client.createShardGroup(serviceId, createShardGroupInfos);
            Preconditions.checkState(shardGroupInfos.size() == 1);
        } catch (StarClientException e) {
            throw new DdlException("Failed to create shard group. error: " + e.getMessage());
        }
        return shardGroupInfos.get(0).getGroupId();
    }

    public void deleteShardGroup(List<Long> groupIds) {
        prepare();
        try {
            client.deleteShardGroup(serviceId, groupIds, true);
        } catch (StarClientException e) {
            LOG.warn("Failed to delete shard group. error: {}", e.getMessage());
        }
    }

    /**
     * Moves a shard between shard groups by applying an add/remove group-id delta through the
     * StarOS UpdateShard RPC, leaving the shard's other group memberships (e.g. its SPREAD group)
     * untouched. Used to migrate a range-colocate tablet into its expected PACK shard group after
     * a split's post-publish range reclassification. A no-op (no RPC) when both deltas are empty.
     */
    public void reassignShardGroups(long shardId, List<Long> addGroupIds, List<Long> removeGroupIds)
            throws DdlException {
        boolean noAdd = addGroupIds == null || addGroupIds.isEmpty();
        boolean noRemove = removeGroupIds == null || removeGroupIds.isEmpty();
        if (noAdd && noRemove) {
            return;
        }
        prepare();
        UpdateShardInfo.Builder builder = UpdateShardInfo.newBuilder().setShardId(shardId);
        if (!noAdd) {
            builder.addAllAddGroupIds(addGroupIds);
        }
        if (!noRemove) {
            builder.addAllRemoveGroupIds(removeGroupIds);
        }
        try {
            client.updateShard(serviceId, List.of(builder.build()));
        } catch (StarClientException e) {
            throw new DdlException("Failed to reassign shard " + shardId + " groups (add=" + addGroupIds
                    + ", remove=" + removeGroupIds + "). error: " + e.getMessage());
        }
    }

    /**
     * Dissolve the anonymous PACK groups StarOS created from creation-time placement preferences --
     * the WITH_SHARD pin a tablet split/merge uses so the new shards reuse the source worker's warm
     * cache. Until the pin is dropped the new shards cannot be spread across workers by the
     * background balancer, and StarOS only drops it on its own when the superseded shards are
     * deleted, which is tens of minutes later.
     *
     * <p>Each entry of {@code preferenceMembers} names the shards forming one preference group -- for
     * a reshard, the superseded shard the pin targeted and the new shard created with it. Naming the
     * members is what makes the request unambiguous: a shard can be the target of one preference and
     * the owner of another, so "every group containing this shard" would dissolve pins that belong to
     * a later reshard. Idempotent on the StarOS side.
     */
    public void clearPlacementPreference(List<List<Long>> preferenceMembers) throws DdlException {
        if (preferenceMembers.isEmpty()) {
            return;
        }
        prepare();
        try {
            client.clearPlacementPreference(serviceId, preferenceMembers);
        } catch (StarClientException e) {
            throw new DdlException("Failed to clear placement preference for " + preferenceMembers
                    + ". error: " + e.getMessage());
        }
    }

    public List<ShardGroupInfo> listShardGroup() throws DdlException {
        prepare();
        try {
            return client.listShardGroup(serviceId);
        } catch (StarClientException e) {
            throw new DdlException("list shard group failed. Error: " + e.getMessage());
        }
    }

    public ListShardGroupResult listShardGroup(long startGroupId) throws DdlException {
        prepare();
        try {
            Pair<List<ShardGroupInfo>, Long> result = client.listShardGroup(serviceId, startGroupId);
            return new ListShardGroupResult(result.getKey(), result.getValue());
        } catch (StarClientException e) {
            throw new DdlException("Failed to list shard group. Error: " + e.getMessage());
        }
    }

    @FunctionalInterface
    private interface CreateShardCall {
        List<ShardInfo> call(List<CreateShardInfo> createShardInfos) throws StarClientException;
    }

    /**
     * Send {@code createShardInfos} through {@code call}, replaying the identical request once if it fails
     * without a StarMgr status.
     *
     * <p>StarClient reports every gRPC-level failure, such as DEADLINE_EXCEEDED, as {@link StatusCode#GRPC},
     * and such a failure leaves the outcome unknown: StarMgr may have committed the shards and then outlasted
     * the client deadline, for example while waiting best-effort for their placement. The replay is sent only
     * when every entry carries a caller-assigned shard id. StarMgr answers ids it already holds with the
     * existing shards, so such a replay is safe and normally returns promptly; an entry without an id would
     * get a fresh one and create a second shard. A StarMgr status is a definite answer and is not retried,
     * and neither is a call whose thread has been interrupted. An unresponsive StarMgr fails both attempts,
     * so the worst-case wait is two write deadlines.
     */
    private List<ShardInfo> createShardRetryOnTransportError(List<CreateShardInfo> createShardInfos,
                                                             CreateShardCall call) throws StarClientException {
        try {
            return call.call(createShardInfos);
        } catch (StarClientException firstError) {
            boolean everyShardIdAssigned = createShardInfos.stream()
                    .allMatch(createShardInfo -> createShardInfo.getShardId() != Constant.DEFAULT_ID);
            if (firstError.getCode() != StatusCode.GRPC || Thread.currentThread().isInterrupted()
                    || !everyShardIdAssigned) {
                throw firstError;
            }
            List<ShardInfo> shardInfos;
            try {
                shardInfos = call.call(createShardInfos);
            } catch (StarClientException retryError) {
                throw new StarClientException(retryError.getCode(), "the outcome of the first attempt is unknown ("
                        + firstError.getMessage() + ") and replaying it failed: " + retryError.getMessage());
            }
            LOG.warn("Creating {} shards failed without a StarMgr status; replaying the request with the same shard"
                    + " ids succeeded. first attempt: {}", createShardInfos.size(), firstError.getMessage());
            return shardInfos;
        }
    }

    // ATTN
    // (https://github.com/StarRocks/starrocks/pull/60073)
    // The partitionId in pathInfo of LakeRollup may be different in different version.
    // The partitionId should be physical partitionId but LakeRollup use logical partitionId before this pr.
    public List<Long> createShards(int numShards, FilePathInfo pathInfo, FileCacheInfo cacheInfo, long groupId,
                                   @Nullable List<Long> matchShardIds, @NotNull Map<String, String> properties,
                                   ComputeResource computeResource)
        throws DdlException {
        return createShards(numShards, pathInfo, cacheInfo, List.of(groupId), matchShardIds, properties,
                Constant.DEFAULT_ID /* metaGroupId */, computeResource);
    }

    /**
     * Create shards that join {@code metaGroupId} at creation. Joining at creation has the same
     * effect as the later {@code updateMetaGroup} join for these shards: each is appended to the
     * meta group's anonymous group of its bucket position, so the very first placement already
     * honors the colocation constraint and no shard migration is needed after the data is loaded.
     */
    public List<Long> createShards(int numShards, FilePathInfo pathInfo, FileCacheInfo cacheInfo, long groupId,
                                   @Nullable List<Long> matchShardIds, @NotNull Map<String, String> properties,
                                   long metaGroupId, ComputeResource computeResource)
        throws DdlException {
        return createShards(numShards, pathInfo, cacheInfo, List.of(groupId), matchShardIds, properties,
                metaGroupId, computeResource);
    }

    public List<Long> createShards(int numShards, FilePathInfo pathInfo, FileCacheInfo cacheInfo,
                                   List<Long> groupIds, @Nullable List<Long> matchShardIds,
                                   @NotNull Map<String, String> properties,
                                   ComputeResource computeResource)
        throws DdlException {
        return createShards(numShards, pathInfo, cacheInfo, groupIds, matchShardIds, properties,
                Constant.DEFAULT_ID /* metaGroupId */, computeResource);
    }

    public List<Long> createShards(int numShards, FilePathInfo pathInfo, FileCacheInfo cacheInfo,
                                   List<Long> groupIds, @Nullable List<Long> matchShardIds,
                                   @NotNull Map<String, String> properties, long metaGroupId,
                                   ComputeResource computeResource)
        throws DdlException {
        Preconditions.checkArgument(groupIds != null && !groupIds.isEmpty(),
                "groupIds must not be null or empty");
        if (matchShardIds != null) {
            Preconditions.checkState(numShards == matchShardIds.size());
        }
        long workerGroupId = computeResource.getWorkerGroupId();
        prepare();
        List<ShardInfo> shardInfos = null;
        try {
            List<CreateShardInfo> createShardInfoList = new ArrayList<>(numShards);

            CreateShardInfo.Builder builder = CreateShardInfo.newBuilder();
            builder.setReplicaCount(1)
                    .addAllGroupIds(groupIds)
                    .setPathInfo(pathInfo)
                    .setCacheInfo(cacheInfo)
                    .putAllShardProperties(properties)
                    .setScheduleToWorkerGroup(workerGroupId);

            for (int i = 0; i < numShards; ++i) {
                builder.setShardId(GlobalStateMgr.getCurrentState().getNextId());
                if (matchShardIds != null) {
                    builder.clearPlacementPreferences();
                    PlacementPreference preference = PlacementPreference.newBuilder()
                            .setPlacementPolicy(PlacementPolicy.PACK)
                            .setPlacementRelationship(PlacementRelationship.WITH_SHARD)
                            .setRelationshipTargetId(matchShardIds.get(i))
                            .build();
                    builder.addPlacementPreferences(preference);
                }
                createShardInfoList.add(builder.build());
            }
            shardInfos = createShardRetryOnTransportError(createShardInfoList,
                    createShardInfos -> client.createShard(serviceId, createShardInfos, metaGroupId));
            LOG.debug("Create shards success. shard infos: {}", shardInfos);
        } catch (Exception e) {
            throw new DdlException("Failed to create shards. error: " + e.getMessage());
        }

        Preconditions.checkState(shardInfos.size() == numShards);
        return shardInfos.stream().map(ShardInfo::getShardId).collect(Collectors.toList());
    }

    /**
     * Create shards for a tablet split.
     *
     * <p>Each new shard joins its own list of group ids (PACK group per colocate range). Unless
     * {@code unpinPlacement} is set, it also pins placement to its old shard via
     * {@code PlacementRelationship.WITH_SHARD} so an online split reuses the source worker's warm
     * cache. Callers pass {@code unpinPlacement == true} when there is no warm cache worth keeping:
     * pre-split (the source tablet is empty) and an ORDER BY != PK online split of a still-small
     * index (its new shards are rewritten wholesale by the following UNSHARE compaction, which would
     * otherwise run entirely on the source worker). The WITH_SHARD pin is then dropped and StarOS
     * spreads the new shards across workers via the SPREAD group, preventing every tablet's
     * delta-writer / flush / spill-merge -- and that UNSHARE rewrite -- from funneling onto one node.
     * The colocate PACK group, when present, is unaffected.
     *
     * <p>{@code newToOldShardId} maps each new shard id to its parent old shard id (used only for
     * the WITH_SHARD pin; ignored when {@code unpinPlacement} is true).
     * {@code newShardIdToGroupIds} maps each new shard id to its target group ids
     * (typically {@code [SPREAD, PACK-for-this-shard's-ColocateRange]}). Both maps must
     * have the same key set; the call fails if a new shard has no group assignment.
     */
    public void createShardsForSplit(Map<Long, Long> newToOldShardId,
                                                 Map<Long, List<Long>> newShardIdToGroupIds,
                                                 FilePathInfo pathInfo,
                                                 FileCacheInfo cacheInfo,
                                                 @NotNull Map<String, String> properties,
                                                 ComputeResource computeResource,
                                                 boolean unpinPlacement) throws DdlException {
        long workerGroupId = computeResource.getWorkerGroupId();
        prepare();
        try {
            CreateShardInfo.Builder builder = CreateShardInfo.newBuilder();
            builder.setReplicaCount(1)
                    .setPathInfo(pathInfo)
                    .setCacheInfo(cacheInfo)
                    .putAllShardProperties(properties)
                    .setScheduleToWorkerGroup(workerGroupId);
            List<CreateShardInfo> createShardInfoList = new ArrayList<>(newToOldShardId.size());
            for (Map.Entry<Long, Long> entry : newToOldShardId.entrySet()) {
                long newShardId = entry.getKey();
                long oldShardId = entry.getValue();
                List<Long> groupIds = newShardIdToGroupIds.get(newShardId);
                Preconditions.checkArgument(groupIds != null && !groupIds.isEmpty(),
                        "Missing group ids for new shard " + newShardId);
                builder.clearPlacementPreferences();
                builder.clearGroupIds();
                builder.addAllGroupIds(groupIds);
                if (!unpinPlacement) {
                    builder.addPlacementPreferences(PlacementPreference.newBuilder()
                            .setPlacementPolicy(PlacementPolicy.PACK)
                            .setPlacementRelationship(PlacementRelationship.WITH_SHARD)
                            .setRelationshipTargetId(oldShardId)
                            .build());
                }
                builder.setShardId(newShardId);
                createShardInfoList.add(builder.build());
            }
            List<ShardInfo> shardInfos = createShardRetryOnTransportError(createShardInfoList,
                    createShardInfos -> client.createShard(serviceId, createShardInfos));
            Preconditions.checkState(shardInfos.size() == createShardInfoList.size());
            LOG.debug("Create per-new-shard split shards success. shard infos: {}", shardInfos);
        } catch (Exception e) {
            throw new DdlException("Failed to create per-new-shard split shards. error: " + e.getMessage());
        }
    }

    /**
     * Create shards for a tablet merge.
     *
     * <p>Each new shard joins its own list of group ids and pins placement to every source shard it
     * merges via {@code PlacementRelationship.WITH_SHARD}, so the merged shard lands on a worker that
     * already has some of the data cached.
     *
     * <p>{@code newToOldShardIds} maps each new shard id to the source shard ids it merges.
     * {@code newShardIdToGroupIds} maps each new shard id to its target group ids (typically
     * {@code [SPREAD, PACK-for-this-shard's-ColocateRange]}). Both maps must have the same key set;
     * the call fails if a new shard has no group assignment.
     */
    public void createShardsForMerge(Map<Long, List<Long>> newToOldShardIds,
            Map<Long, List<Long>> newShardIdToGroupIds, FilePathInfo pathInfo,
            FileCacheInfo cacheInfo, @NotNull Map<String, String> properties,
            ComputeResource computeResource) throws DdlException {
        long workerGroupId = computeResource.getWorkerGroupId();
        prepare();
        List<ShardInfo> shardInfos = null;
        try {
            CreateShardInfo.Builder builder = CreateShardInfo.newBuilder();
            builder.setReplicaCount(1)
                    .setPathInfo(pathInfo)
                    .setCacheInfo(cacheInfo)
                    .putAllShardProperties(properties)
                    .setScheduleToWorkerGroup(workerGroupId);

            List<CreateShardInfo> createShardInfoList = new ArrayList<>(newToOldShardIds.size());
            for (Map.Entry<Long, List<Long>> entry : newToOldShardIds.entrySet()) {
                long newShardId = entry.getKey();
                List<Long> oldShardIds = entry.getValue();
                Preconditions.checkState(oldShardIds != null && !oldShardIds.isEmpty(),
                        "Empty old shard ids for new shard " + newShardId);
                List<Long> groupIds = newShardIdToGroupIds.get(newShardId);
                Preconditions.checkArgument(groupIds != null && !groupIds.isEmpty(),
                        "Missing group ids for new shard " + newShardId);

                builder.clearGroupIds();
                builder.addAllGroupIds(groupIds);
                builder.clearPlacementPreferences();
                for (Long oldShardId : oldShardIds) {
                    PlacementPreference preference = PlacementPreference.newBuilder()
                            .setPlacementPolicy(PlacementPolicy.PACK)
                            .setPlacementRelationship(PlacementRelationship.WITH_SHARD)
                            .setRelationshipTargetId(oldShardId)
                            .build();
                    builder.addPlacementPreferences(preference);
                }

                builder.setShardId(newShardId);
                createShardInfoList.add(builder.build());
            }
            shardInfos = createShardRetryOnTransportError(createShardInfoList,
                    createShardInfos -> client.createShard(serviceId, createShardInfos));
            Preconditions.checkState(shardInfos.size() == createShardInfoList.size());
            LOG.debug("Create shards success. shard infos: {}", shardInfos);
        } catch (Exception e) {
            throw new DdlException("Failed to create shards. error: " + e.getMessage());
        }
    }

    // Used only for shared-data cluster replication
    public void createShardWithVirtualTabletId(FilePathInfo pathInfo, FileCacheInfo cacheInfo, long groupId,
                                      @NotNull Map<String, String> properties, long vTabletId,
                                      ComputeResource computeResource) throws DdlException {
        Preconditions.checkState(vTabletId != 0);
        long workerGroupId = computeResource.getWorkerGroupId();
        prepare();
        List<ShardInfo> shardInfos = null;
        try {
            List<CreateShardInfo> createShardInfoList = new ArrayList<>(1);

            CreateShardInfo.Builder builder = CreateShardInfo.newBuilder();
            builder.setReplicaCount(1)
                    .addGroupIds(groupId)
                    .setPathInfo(pathInfo)
                    .setCacheInfo(cacheInfo)
                    .putAllShardProperties(properties)
                    .setScheduleToWorkerGroup(workerGroupId);

            builder.setShardId(vTabletId);
            createShardInfoList.add(builder.build());
            shardInfos = createShardRetryOnTransportError(createShardInfoList,
                    createShardInfos -> client.createShard(serviceId, createShardInfos));
            Preconditions.checkState(shardInfos != null && shardInfos.size() == 1);
            LOG.debug("Create virtual shards success. shard infos: {}", shardInfos);
        } catch (Exception e) {
            throw new DdlException("Failed to create virtual shard. error: " + e.getMessage());
        }
    }

    public void updateShardGroup(List<Partition> partitionsList, boolean enableCache) throws DdlException {
        try {
            prepare();
            List<UpdateShardGroupInfo> updateShardGroupInfoList = new ArrayList<>(partitionsList.size());
            for (Partition partition : partitionsList) {
                updateShardGroupInfoList.add(
                        UpdateShardGroupInfo.newBuilder()
                                .setGroupId(partition.getDefaultPhysicalPartition().getShardGroupId())
                                .setEnableCache(enableCache ? CacheEnableState.ENABLED : CacheEnableState.DISABLED)
                                .build());
            }
            client.updateShardGroup(serviceId, updateShardGroupInfoList);
        } catch (StarClientException e) {
            StringBuilder partitionNamesBuilder = new StringBuilder();
            for (Partition partition : partitionsList) {
                partitionNamesBuilder.append(partition.getName()).append(" ");
            }
            throw new DdlException("Failed to alter partition shardGroups, PartitionNames: " +
                    partitionNamesBuilder.toString().trim() + ", error: " + e.getMessage());
        }
    }

    public List<Long> listShard(long groupId) throws DdlException {
        prepare();

        List<List<ShardInfo>> shardInfo;
        try {
            shardInfo = client.listShard(serviceId, Arrays.asList(groupId), DEFAULT_WORKER_GROUP_ID,
                                         true /* withoutReplicaInfo */);
        } catch (StarClientException e) {
            throw new DdlException(
                    String.format("Failed to list shards in group %d. error:%s", groupId, e.getMessage()), e);
        }
        return shardInfo.get(0).stream().map(ShardInfo::getShardId).collect(Collectors.toList());
    }

    public void deleteShards(Set<Long> shardIds) throws DdlException {
        if (shardIds.isEmpty()) {
            return;
        }
        prepare();
        try {
            client.deleteShard(serviceId, shardIds);
        } catch (StarClientException e) {
            LOG.warn("Failed to delete shards. error: {}", e.getMessage());
            throw new DdlException("Failed to delete shards. error: " + e.getMessage());
        }
    }

    private Optional<Long> getNodeIdByHostStarletPort(String host, int starletPort) {
        long nodeId = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo()
                .getBackendIdWithStarletPort(host, starletPort);
        if (nodeId == -1L) {
            nodeId = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo()
                .getComputeNodeIdWithStarletPort(host, starletPort);
        }
        return nodeId == -1 ? Optional.empty() : Optional.of(nodeId);
    }

    private Optional<Long> getNodeIdByHostHeartbeatPort(String host, int heartbeatPort) {
        ComputeNode node = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo()
                .getBackendWithHeartbeatPort(host, heartbeatPort);
        if (node == null) {
            node = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().
                    getComputeNodeWithHeartbeatPort(host, heartbeatPort);
        }
        return node == null ? Optional.empty() : Optional.of(node.getId());
    }

    private Optional<Long> getOrUpdateNodeIdByWorkerInfo(WorkerInfo info) {
        long workerId = info.getWorkerId();
        try (LockCloseable ignored = new LockCloseable(rwLock.readLock())) {
            // get the backend id directly from workerToBackend
            Long beId = workerToNode.get(workerId);
            if (beId != null) {
                return Optional.of(beId);
            }
        }
        String workerAddr = info.getIpPort();
        String[] hostPorts = workerAddr.split(":");
        String host = hostPorts[0];
        int starletPort = -1;
        try {
            starletPort = Integer.parseInt(hostPorts[1]);
        } catch (NumberFormatException ex) {
            LOG.warn("Malformed worker address info:" + workerAddr);
            return Optional.empty();
        }
        Optional<Long> result = getNodeIdByHostStarletPort(host, starletPort);
        if (!result.isPresent()) {
            LOG.info("can't find backendId with starletPort for {}, try using be_heartbeat_port to search again",
                    workerAddr);
            // FIXME: workaround fix of missing starletPort due to Backend::write() missing the field during
            //  saveImage(). Refer to: https://starrocks.atlassian.net/browse/SR-16340
            if (info.getWorkerPropertiesMap().containsKey("be_heartbeat_port")) {
                int heartbeatPort = -1;
                try {
                    heartbeatPort = Integer.parseInt(info.getWorkerPropertiesMap().get("be_heartbeat_port"));
                } catch (NumberFormatException ex) {
                    LOG.warn("Malformed be_heartbeat_port for worker:" + workerAddr);
                    return Optional.empty();
                }
                result = getNodeIdByHostHeartbeatPort(host, heartbeatPort);
            }
        }
        if (result.isPresent()) {
            try (LockCloseable ignored = new LockCloseable(rwLock.writeLock())) {
                workerToId.put(workerAddr, workerId);
                workerToNode.put(workerId, result.get());
            }
        }
        return result;
    }

    public long getPrimaryComputeNodeIdByShard(long shardId, long workerGroupId) throws StarRocksException {
        List<Long> backendIds = getAllNodeIdsByShard(shardId, workerGroupId);
        if (backendIds.isEmpty()) {
            // If BE stops, routine load task may catch UserException during load plan,
            // and the job state will changed to PAUSED.
            // The job will automatically recover from PAUSED to RUNNING if the error code is REPLICA_FEW_ERR
            // when all BEs become alive.
            throw new StarRocksException(InternalErrorCode.REPLICA_FEW_ERR,
                    "Failed to get primary backend. shard id: " + shardId);
        }
        return backendIds.iterator().next();
    }

    public long getPrimaryComputeNodeIdByShard(ShardInfo shardInfo) throws StarRocksException {
        List<Long> ids = getAllNodeIdsByShard(shardInfo);
        if (ids.isEmpty()) {
            // If BE stops, routine load task may catch UserException during load plan,
            // and the job state will changed to PAUSED.
            // The job will automatically recover from PAUSED to RUNNING if the error code is REPLICA_FEW_ERR
            // when all BEs become alive.
            throw new StarRocksException(InternalErrorCode.REPLICA_FEW_ERR,
                    "Failed to get primary backend. shard id: " + shardInfo.getShardId());
        }
        return ids.iterator().next();
    }

    public List<Long> getAllNodeIdsByShard(long shardId, long workerGroupId)
            throws StarRocksException {
        try {
            ShardInfo shardInfo = getShardInfo(shardId, workerGroupId);
            return getAllNodeIdsByShard(shardInfo);
        } catch (StarClientException e) {
            throw new StarRocksException(e);
        }
    }

    /**
     * Resolves the nodes of {@code shardIds} with one getShardInfo call per batch of at most
     * {@link Config#star_client_get_shard_info_batch_size} shards. StarMgr builds the reply of one call under its
     * ShardManager lock, so a whole-table list would block StarMgr writes and the follower's journal replay for
     * seconds; the lock is released between batches.
     *
     * <p>If the first batch fails, throws as a single call would. If a later batch fails, stops there and returns
     * the shards resolved so far: the callers look up a shard missing from the result on its own. Later batches are
     * not tried, because a failed call may already have waited for the read timeout.
     */
    public Map<Long, List<Long>> getAllNodeIdsByShards(List<Long> shardIds, long workerGroupId)
            throws StarRocksException {
        int batchSize = Math.max(1, Config.star_client_get_shard_info_batch_size);
        Map<Long, List<Long>> result = new HashMap<>();
        for (int start = 0; start < shardIds.size(); start += batchSize) {
            List<Long> batch = shardIds.subList(start, Math.min(start + batchSize, shardIds.size()));
            List<ShardInfo> shardInfos;
            try {
                shardInfos = getShardInfo(batch, workerGroupId);
            } catch (StarClientException e) {
                if (start == 0) {
                    throw new StarRocksException(e);
                }
                LOG.warn("Failed to get shard info of {} out of {} shards, return the {} shards resolved so far. "
                        + "error: {}", shardIds.size() - start, shardIds.size(), result.size(), e.getMessage());
                break;
            }
            for (ShardInfo shardInfo : shardInfos) {
                List<Long> nodeIds = getAllNodeIdsByShard(shardInfo);
                result.put(shardInfo.getShardId(), nodeIds);
            }
        }
        return result;
    }

    private List<Long> getAllNodeIdsByShard(ShardInfo shardInfo) {
        List<ReplicaInfo> replicas = shardInfo.getReplicaInfoList();
        List<Long> nodeIds = new ArrayList<>();
        replicas.stream()
                .map(x -> getOrUpdateNodeIdByWorkerInfo(x.getWorkerInfo()))
                .forEach(x -> x.ifPresent(nodeIds::add));

        return nodeIds;
    }

    public void createMetaGroup(long metaGroupId, List<Long> shardGroupIds) throws DdlException {
        prepare();

        try {
            CreateMetaGroupInfo createInfo = CreateMetaGroupInfo.newBuilder()
                    .setMetaGroupId(metaGroupId)
                    .setPlacementPolicy(PlacementPolicy.PACK)
                    .addAllShardGroupIds(shardGroupIds)
                    .build();
            client.createMetaGroup(serviceId, createInfo);
        } catch (StarClientException e) {
            throw new DdlException("Failed to create meta group. error: " + e.getMessage());
        }
    }

    public void updateMetaGroup(long metaGroupId, List<Long> shardGroupIds, boolean isJoin) throws DdlException {
        if (shardGroupIds == null || shardGroupIds.isEmpty()) {
            return;
        }

        prepare();

        try {
            UpdateMetaGroupInfo.Builder builder = UpdateMetaGroupInfo.newBuilder();

            if (isJoin) {
                JoinMetaGroupInfo joinInfo = JoinMetaGroupInfo.newBuilder()
                        .setMetaGroupId(metaGroupId)
                        .build();
                builder.setJoinInfo(joinInfo);
            } else {
                QuitMetaGroupInfo quitInfo = QuitMetaGroupInfo.newBuilder()
                        .setMetaGroupId(metaGroupId)
                        .setDeleteMetaGroupIfEmpty(true)
                        .build();
                builder.setQuitInfo(quitInfo);
            }

            builder.addAllShardGroupIds(shardGroupIds);

            client.updateMetaGroup(serviceId, builder.build());
        } catch (StarClientException e) {
            throw new DdlException("Failed to update meta group. error: " + e.getMessage());
        }
    }

    public boolean queryMetaGroupStable(long metaGroupId) {
        prepare();

        try {
            return client.queryMetaGroupStable(serviceId, metaGroupId);
        } catch (StarClientException e) {
            LOG.warn("Failed to query meta group {} whether stable. error:{}", metaGroupId, e.getMessage());
        }
        return false; // return false if any error happens
    }

    public List<Long> getWorkersByWorkerGroup(long workerGroupId) throws StarRocksException {
        List<Long> nodeIds = new ArrayList<>();
        prepare();
        try {
            List<WorkerGroupDetailInfo> workerGroupDetailInfos = client.
                    listWorkerGroup(serviceId, Collections.singletonList(workerGroupId), true);
            for (WorkerGroupDetailInfo detailInfo : workerGroupDetailInfos) {
                detailInfo.getWorkersInfoList()
                        .forEach(x -> getOrUpdateNodeIdByWorkerInfo(x).ifPresent(nodeIds::add));
            }
            return nodeIds;
        } catch (StarClientException e) {
            throw new StarRocksException("Failed to get workers by group id. error: " + e.getMessage());
        }
    }

    public List<String> listWorkerGroupIpPort(long workerGroupId) throws StarRocksException {
        List<String> addresses = new ArrayList<>();
        prepare();
        try {
            List<WorkerGroupDetailInfo> workerGroupDetailInfos = client.
                    listWorkerGroup(serviceId, Collections.singletonList(workerGroupId), true);
            Preconditions.checkState(1 == workerGroupDetailInfos.size());
            WorkerGroupDetailInfo workerGroupInfo = workerGroupDetailInfos.get(0);
            for (WorkerInfo workerInfo : workerGroupInfo.getWorkersInfoList()) {
                addresses.add(workerInfo.getIpPort());
            }
            return addresses;
        } catch (StarClientException e) {
            throw new StarRocksException("Fail to get workers by default group id, error: " + e.getMessage());
        }
    }

    // remove previous worker with same backend id
    private void tryRemovePreviousWorkerGroup(long workerGroupId) {
        try (LockCloseable lock = new LockCloseable(rwLock.writeLock())) {
            Iterator<Map.Entry<Long, Long>> iterator = workerToNode.entrySet().iterator();
            while (iterator.hasNext()) {
                Map.Entry<Long, Long> entry = iterator.next();
                long nodeId = entry.getValue();
                long workerId = entry.getKey();
                ComputeNode node = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackendOrComputeNode(nodeId);
                if (node == null) {
                    iterator.remove();
                    continue;
                }
                if (node.getWorkerGroupId() == workerGroupId) {
                    iterator.remove();
                    workerToId.entrySet().removeIf(e -> e.getValue() == workerId);
                }
            }
        }
    }

    public long createWorkerGroup(String size) throws DdlException {
        return createWorkerGroup(size, 1);
    }

    public long createWorkerGroup(String size, int replicaNumber) throws DdlException {
        return createWorkerGroup(size, replicaNumber, ReplicationType.NO_REPLICATION);
    }

    public long createWorkerGroup(String size, int replicaNumber, ReplicationType replicationType) throws DdlException {
        return createWorkerGroup(size, replicaNumber, replicationType, WarmupLevel.WARMUP_NOTHING);
    }

    public long createWorkerGroup(String size, int replicaNumber, ReplicationType replicationType,
                                  WarmupLevel warmupLevel)
            throws DdlException {
        return createWorkerGroup(size, replicaNumber, replicationType, warmupLevel, Collections.emptyMap());
    }

    public long createWorkerGroup(String size, int replicaNumber, ReplicationType replicationType,
                                  WarmupLevel warmupLevel, Map<String, String> properties) throws DdlException {
        prepare();

        // size should be x0, x1, x2, x4...
        WorkerGroupSpec spec = WorkerGroupSpec.newBuilder().setSize(size).build();
        // owner means tenant, now there is only one tenant, so pass "Starrocks" to starMgr
        String owner = "Starrocks";
        WorkerGroupDetailInfo result = null;
        try {
            result = client.createWorkerGroup(serviceId, owner, spec, Collections.emptyMap(), properties, replicaNumber,
                    replicationType, warmupLevel);
        } catch (StarClientException e) {
            LOG.warn("Failed to create worker group. error: {}", e.getMessage());
            throw new DdlException("Failed to create worker group. error: " + e.getMessage());
        }
        return result.getGroupId();
    }

    public void updateWorkerGroup(long workerGroupId, int replicaNumber) throws DdlException {
        updateWorkerGroup(workerGroupId, replicaNumber, ReplicationType.NO_SET);
    }

    public void updateWorkerGroup(long workerGroupId, int replicaNumber, ReplicationType replicationType)
            throws DdlException {
        updateWorkerGroup(workerGroupId, replicaNumber, replicationType, WarmupLevel.WARMUP_NOT_SET);
    }

    public void updateWorkerGroup(long workerGroupId, Map<String, String> properties) throws DdlException {
        prepare();
        try {
            client.updateWorkerGroup(serviceId, workerGroupId, null, properties, 0, ReplicationType.NO_SET,
                    WarmupLevel.WARMUP_NOT_SET);
        } catch (StarClientException e) {
            LOG.warn("Failed to update worker group properties. error: {}", e.getMessage());
            throw new DdlException("Failed to update worker group. error: " + e.getMessage());
        }
    }

    public void updateWorkerGroup(long workerGroupId, int replicaNumber, ReplicationType replicationType,
                                  WarmupLevel warmupLevel) throws DdlException {
        prepare();
        try {
            client.updateWorkerGroup(serviceId, workerGroupId, null, null, replicaNumber, replicationType, warmupLevel);
        } catch (StarClientException e) {
            LOG.warn("Failed to update worker group. error: {}", e.getMessage());
            throw new DdlException("Failed to update worker group. error: " + e.getMessage());
        }
    }

    public WorkerGroupDetailInfo getWorkerGroupInfo(long workerGroupId) throws DdlException {
        prepare();
        try {
            List<WorkerGroupDetailInfo> info =
                    client.listWorkerGroup(serviceId, Lists.newArrayList(workerGroupId), false);
            return info.get(0);
        } catch (StarClientException e) {
            String errMsg = "Failed to get worker group info (id=" + workerGroupId + "). error: " + e.getMessage();
            LOG.warn(errMsg);
            throw new DdlException(errMsg);
        }
    }

    public void deleteWorkerGroup(long groupId) throws DdlException {
        prepare();
        try {
            client.deleteWorkerGroup(serviceId, groupId);
        } catch (StarClientException e) {
            LOG.warn("Failed to delete worker group {}. error: {}", groupId, e.getMessage());
            throw new DdlException("Failed to delete worker group. error: " + e.getMessage());
        }

        tryRemovePreviousWorkerGroup(groupId);
    }

    // dump all starmgr meta, for DEBUG purpose
    public String dump() {
        prepare();

        try {
            return client.dump();
        } catch (StarClientException e) {
            return "Fail to dump starmgr meta, " + e.getMessage();
        }
    }

    @NotNull
    public ShardInfo getShardInfo(long shardId, long workerGroupId) throws StarClientException {
        prepare();
        List<ShardInfo> shardInfos = client.getShardInfo(serviceId, Lists.newArrayList(shardId), workerGroupId);
        Preconditions.checkState(shardInfos.size() == 1);
        return shardInfos.get(0);
    }

    @NotNull
    public List<ShardInfo> getShardInfo(List<Long> shardIds, long workerGroupId) throws StarClientException {
        prepare();
        List<ShardInfo> shardInfos = client.getShardInfo(serviceId, shardIds, workerGroupId);
        return shardInfos;
    }

    /**
     * Best-effort placement-convergence query for PACK shard groups. Returns, positionally aligned
     * with {@code shardGroupIds}, whether each PACK shard group has converged onto co-resident workers
     * in {@code workerGroupId} — every member shard has >=1 replica there and all member shards share
     * the same replica worker set; an empty PACK group is vacuously stable. Eventually-consistent:
     * callers must poll rather than treat a single {@code true} as durable. A non-PACK or non-existent
     * id, or an empty {@code shardGroupIds}, fails the whole RPC with {@link StarClientException}, so
     * callers must pass only existing PACK shard-group ids and never an empty list.
     */
    @NotNull
    public List<Boolean> queryShardGroupStable(List<Long> shardGroupIds, long workerGroupId)
            throws StarClientException {
        prepare();
        return client.queryShardGroupStable(serviceId, shardGroupIds, workerGroupId);
    }

    public static FilePathInfo allocatePartitionFilePathInfo(FilePathInfo tableFilePathInfo, long physicalPartitionId) {
        String allocPath = StarClient.allocateFilePath(tableFilePathInfo, Long.hashCode(physicalPartitionId));
        return tableFilePathInfo.toBuilder().setFullPath(String.format("%s/%d", allocPath, physicalPartitionId)).build();
    }
}
