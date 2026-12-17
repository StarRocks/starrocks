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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/system/SystemInfoService.java

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.system;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Multimap;
import com.google.gson.annotations.SerializedName;
import com.staros.proto.WorkerDrainStatus;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.DiskInfo;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PartitionInfo;
import com.starrocks.catalog.ResourceGroup;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.Tablet;
import com.starrocks.clone.TabletChecker;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReport;
import com.starrocks.common.FeConstants;
import com.starrocks.common.Pair;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.Status;
import com.starrocks.common.util.DnsCache;
import com.starrocks.common.util.NetUtils;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.datacache.DataCacheMetrics;
import com.starrocks.lake.StarOSAgent;
import com.starrocks.metric.MetricRepo;
import com.starrocks.persist.CancelDecommissionDiskInfo;
import com.starrocks.persist.DecommissionDiskInfo;
import com.starrocks.persist.DisableDiskInfo;
import com.starrocks.persist.DropBackendInfo;
import com.starrocks.persist.DropComputeNodeLog;
import com.starrocks.persist.UpdateBackendInfo;
import com.starrocks.persist.UpdateHistoricalNodeLog;
import com.starrocks.persist.gson.GsonPostProcessable;
import com.starrocks.persist.proto.BackendPB;
import com.starrocks.persist.proto.ComputeNodePB;
import com.starrocks.persist.proto.SystemInfoServicePB;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.ShowResultSet;
import com.starrocks.qe.ShowResultSetMetaData;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LocalMetastore;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.analyzer.AlterSystemStmtAnalyzer;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.AddBackendClause;
import com.starrocks.sql.ast.AddComputeNodeClause;
import com.starrocks.sql.ast.CancelAlterSystemStmt;
import com.starrocks.sql.ast.DecommissionBackendClause;
import com.starrocks.sql.ast.DecommissionComputeNodeClause;
import com.starrocks.sql.ast.DropBackendClause;
import com.starrocks.sql.ast.DropComputeNodeClause;
import com.starrocks.sql.ast.HostPort;
import com.starrocks.sql.ast.ModifyBackendClause;
import com.starrocks.system.Backend.BackendState;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TResourceGroupUsage;
import com.starrocks.thrift.TResourceUsage;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.type.TypeFactory;
import com.starrocks.warehouse.Warehouse;
import com.starrocks.warehouse.cngroup.ComputeResource;
import com.starrocks.warehouse.cngroup.ComputeResourceProvider;
import org.apache.commons.validator.routines.InetAddressValidator;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class SystemInfoService implements GsonPostProcessable {
    private static final Logger LOG = LogManager.getLogger(SystemInfoService.class);
    public static final String DEFAULT_CLUSTER = "default_cluster";

    // How often, at most, StarMgr is asked for the handover progress of one decommissioning node.
    @VisibleForTesting
    static final long HANDOVER_REFRESH_INTERVAL_MS = 5000L;

    @SerializedName(value = "be")
    protected volatile ConcurrentHashMap<Long, Backend> idToBackendRef;

    @SerializedName(value = "ce")
    protected volatile ConcurrentHashMap<Long, ComputeNode> idToComputeNodeRef;

    protected volatile ImmutableMap<Long, AtomicLong> idToReportVersionRef;
    private volatile ImmutableMap<Long, DiskInfo> pathHashToDishInfoRef;

    private final NodeSelector nodeSelector;

    public SystemInfoService() {
        idToBackendRef = new ConcurrentHashMap<>();
        idToComputeNodeRef = new ConcurrentHashMap<>();

        idToReportVersionRef = ImmutableMap.of();
        pathHashToDishInfoRef = ImmutableMap.of();

        nodeSelector = new NodeSelector(this);
    }

    public void addComputeNodes(AddComputeNodeClause addComputeNodeClause)
            throws DdlException {
        for (HostPort hostPort : addComputeNodeClause.getHostPortPairs()) {
            checkSameNodeExist(hostPort.getHost(), hostPort.getPort());
        }

        for (HostPort hostPort : addComputeNodeClause.getHostPortPairs()) {
            addComputeNode(hostPort.getHost(), hostPort.getPort(), addComputeNodeClause.getWarehouse(),
                    addComputeNodeClause.getCNGroupName());
        }
    }

    private ComputeNode getComputeNodeWithHeartbeatPort(String host, Integer heartPort) {
        for (ComputeNode computeNode : idToComputeNodeRef.values()) {
            if (computeNode.getHost().equals(host) && computeNode.getHeartbeatPort() == heartPort) {
                return computeNode;
            }
        }
        return null;
    }

    public NodeSelector getNodeSelector() {
        return nodeSelector;
    }

    /**
     * For test.
     */
    public void addComputeNode(ComputeNode computeNode) {
        idToComputeNodeRef.put(computeNode.getId(), computeNode);
    }

    /**
     * For TEST only!
     */
    public void dropComputeNode(ComputeNode computeNode) {
        idToComputeNodeRef.remove(computeNode.getId());
    }

    private boolean needUpdateHistoricalNodes(long warehouseId, long workerGroupId, long currentTime) {
        HistoricalNodeMgr historicalNodeMgr = GlobalStateMgr.getCurrentState().getHistoricalNodeMgr();
        long minUpdateIntervalSec = ConnectContext.getSessionVariableOrDefault().getHistoricalNodesMinUpdateInterval();
        if (currentTime - historicalNodeMgr.getLastUpdateTime(warehouseId, workerGroupId) < minUpdateIntervalSec * 1000L) {
            return false;
        }
        return true;
    }

    private void tryUpdateHistoricalComputeNodes(long warehouseId, long workerGroupId) {
        if (!Config.enable_trace_historical_node) {
            return;
        }
        long currentTime = System.currentTimeMillis();
        if (needUpdateHistoricalNodes(warehouseId, workerGroupId, currentTime)) {
            updateHistoricalComputeNodes(warehouseId, workerGroupId, currentTime);
        }
    }

    protected void updateHistoricalComputeNodes(long warehouseId, long workerGroupId, long updateTime) {
        List<Long> computeNodeIds;
        if (RunMode.isSharedDataMode()) {
            final WarehouseManager warehouseManager = GlobalStateMgr.getCurrentState().getWarehouseMgr();
            ComputeResourceProvider computeResourceProvider = warehouseManager.getComputeResourceProvider();
            ComputeResource computeResource = computeResourceProvider.ofComputeResource(warehouseId, workerGroupId);
            try {
                computeNodeIds = warehouseManager.getAllComputeNodeIds(computeResource);
            } catch (Exception e) {
                computeNodeIds = new ArrayList<>();
                LOG.warn("fail to get compute node ids when updating historical compute nodes");
            }
        } else {
            computeNodeIds = new ArrayList<>(idToComputeNodeRef.keySet());
        }

        GlobalStateMgr.getCurrentState().getEditLog().logUpdateHistoricalNode(
                new UpdateHistoricalNodeLog(warehouseId, workerGroupId, updateTime, null, computeNodeIds),
                wal -> replayUpdateHistoricalNode((UpdateHistoricalNodeLog) wal));
        LOG.info("update historical compute nodes, warehouseId: {}, workerGroupId: {}, nodes: {}", warehouseId, workerGroupId,
                computeNodeIds);
    }

    // Final entry of adding compute node
    public void addComputeNode(String host, int heartbeatPort, String warehouse, String cnGroupName) throws DdlException {
        ComputeNode newComputeNode = new ComputeNode(GlobalStateMgr.getCurrentState().getNextId(), host, heartbeatPort);
        newComputeNode.setBackendState(BackendState.using);
        // NOTICE: this will not update the state of warehouse, only set WarehouseId and groupId of newComputeNode.
        addComputeNodeToWarehouse(newComputeNode, warehouse, cnGroupName);

        // try to record the historical compute nodes
        // This will trigger another wal persist if update historical nodes is enabled.
        tryUpdateHistoricalComputeNodes(newComputeNode.getWarehouseId(), newComputeNode.getWorkerGroupId());

        // log
        GlobalStateMgr.getCurrentState().getEditLog().logAddComputeNode(
                newComputeNode, wal -> replayAddComputeNode((ComputeNode) wal));
        LOG.info("finished to add {} ", newComputeNode);

        // compute nodes are changed, regenerate tablet number metrics
        MetricRepo.generateBackendsTabletMetrics();
    }

    public boolean isSingleBackendAndComputeNode() {
        return idToBackendRef.size() + idToComputeNodeRef.size() == 1;
    }

    public void addBackends(AddBackendClause addBackendClause) throws DdlException {
        for (HostPort hostPort : addBackendClause.getHostPortPairs()) {
            checkSameNodeExist(hostPort.getHost(), hostPort.getPort());
        }

        for (HostPort hostPort : addBackendClause.getHostPortPairs()) {
            addBackend(hostPort.getHost(), hostPort.getPort(), addBackendClause.getWarehouse(),
                    addBackendClause.getCNGroupName());
        }
    }

    public void checkSameNodeExist(String host, int heartPort) throws DdlException {
        // check is already exist
        if (getBackendWithHeartbeatPort(host, heartPort) != null) {
            throw new DdlException("Backend already exists with same host " + host + " and port " + heartPort);
        }

        if (getComputeNodeWithHeartbeatPort(host, heartPort) != null) {
            throw new DdlException("Compute node already exists with same host " + host + " and port " + heartPort);
        }
    }

    // for test
    public void dropBackend(Backend backend) {
        idToBackendRef.remove(backend.getId());

        Map<Long, AtomicLong> copiedReportVersions = Maps.newHashMap(idToReportVersionRef);
        copiedReportVersions.remove(backend.getId());
        idToReportVersionRef = ImmutableMap.copyOf(copiedReportVersions);
    }

    // for test
    public void addBackend(Backend backend) {
        idToBackendRef.put(backend.getId(), backend);

        Map<Long, AtomicLong> copiedReportVersions = Maps.newHashMap(idToReportVersionRef);
        copiedReportVersions.put(backend.getId(), new AtomicLong(0L));
        idToReportVersionRef = ImmutableMap.copyOf(copiedReportVersions);
    }

    public void addComputeNodeToWarehouse(ComputeNode computeNode, String warehouseName, String cnGroupName)
            throws DdlException {
        Warehouse warehouse = GlobalStateMgr.getCurrentState().getWarehouseMgr().getWarehouseAllowNull(warehouseName);
        // check if the warehouse exist
        if (warehouse == null) {
            ErrorReport.reportDdlException(ErrorCode.ERR_UNKNOWN_WAREHOUSE, String.format("name: %s", warehouseName));
        }
        warehouse.addNodeToCNGroup(computeNode, cnGroupName);
    }

    private void tryUpdateHistoricalBackends(long warehouseId, long workerGroupId) {
        if (!Config.enable_trace_historical_node) {
            return;
        }
        long currentTime = System.currentTimeMillis();
        if (needUpdateHistoricalNodes(warehouseId, workerGroupId, currentTime)) {
            updateHistoricalBackends(warehouseId, workerGroupId, currentTime);
        }
    }

    protected void updateHistoricalBackends(long warehouseId, long workerGroupId, long updateTime) {
        if (RunMode.isSharedDataMode()) {
            final WarehouseManager warehouseManager = GlobalStateMgr.getCurrentState().getWarehouseMgr();
            ComputeResourceProvider computeResourceProvider = warehouseManager.getComputeResourceProvider();
            ComputeResource computeResource = computeResourceProvider.ofComputeResource(warehouseId, workerGroupId);
            List<Long> computeNodeIds;
            try {
                computeNodeIds = warehouseManager.getAllComputeNodeIds(computeResource);
            } catch (Exception e) {
                computeNodeIds = new ArrayList<>();
                LOG.warn("fail to get compute node ids when updating historical backends");
            }

            GlobalStateMgr.getCurrentState().getEditLog().logUpdateHistoricalNode(
                    new UpdateHistoricalNodeLog(warehouseId, workerGroupId, updateTime, null, computeNodeIds),
                    wal -> replayUpdateHistoricalNode((UpdateHistoricalNodeLog) wal));
            LOG.info("update historical compute nodes, warehouseId: {}, workerGroupId: {}, nodes: {}", warehouseId,
                    workerGroupId, computeNodeIds.toString());
        } else {
            List<Long> backendIds = new ArrayList<>(idToBackendRef.keySet());

            GlobalStateMgr.getCurrentState().getEditLog().logUpdateHistoricalNode(
                    new UpdateHistoricalNodeLog(warehouseId, workerGroupId, updateTime, backendIds, null),
                    wal -> replayUpdateHistoricalNode((UpdateHistoricalNodeLog) wal));
            LOG.info("update historical backend nodes, warehouseId: {}, workerGroupId: {}, nodeIds: {}", warehouseId,
                    workerGroupId, backendIds.toString());
        }
    }

    // Final entry of adding backend
    private void addBackend(String host, int heartbeatPort, String warehouse, String cnGroupName) throws DdlException {
        Backend newBackend = new Backend(GlobalStateMgr.getCurrentState().getNextId(), host, heartbeatPort);
        newBackend.setBackendState(BackendState.using);
        // NOTICE: this will not update the state of warehouse, only set WarehouseId and groupId of newBackend.
        addComputeNodeToWarehouse(newBackend, warehouse, cnGroupName);

        // try to record the historical backend nodes
        // This will trigger another wal persist if update historical nodes is enabled.
        tryUpdateHistoricalBackends(newBackend.getWarehouseId(), newBackend.getWorkerGroupId());

        // log
        GlobalStateMgr.getCurrentState().getEditLog().logAddBackend(newBackend, wal -> replayAddBackend((Backend) wal));
        LOG.info("finished to add {} ", newBackend);

        // backends are changed, regenerate tablet number metrics
        // Only changed on leader node.
        MetricRepo.generateBackendsTabletMetrics();
    }

    public ShowResultSet modifyBackendHost(ModifyBackendClause modifyBackendClause) throws DdlException {
        if (RunMode.isSharedDataMode()) {
            throw new DdlException("modify backend host is not supported in shared-data cluster.");
        }
        String willBeModifiedHost = modifyBackendClause.getSrcHost();
        String fqdn = modifyBackendClause.getDestHost();
        List<Backend> candidateBackends = getBackendOnlyWithHost(willBeModifiedHost);
        if (null == candidateBackends || candidateBackends.isEmpty()) {
            throw new DdlException(String.format("backend [%s] not found", willBeModifiedHost));
        }

        Backend backend = candidateBackends.get(0);
        // log
        UpdateBackendInfo info = new UpdateBackendInfo(backend.getId());
        info.setHost(fqdn);
        GlobalStateMgr.getCurrentState().getEditLog().logBackendStateChange(
                info, wal -> replayBackendStateChange((UpdateBackendInfo) wal));
        // DnsCache may still hold an IP the new hostname had for another node, e.g. one dropped shortly before, and
        // the next heartbeat does not resolve it again, since the backend neither restarted nor came back. The ALTER
        // statement has just resolved the hostname through the JVM (AlterSystemStmtAnalyzer), so resolve it again
        // now. This runs on the leader only; followers leave the entry to the regular refresh, as for a replayed
        // restart, since their JVM DNS cache may still hold the old IP.
        DnsCache.invalidate(fqdn);

        // Message
        StringBuilder formatSb = new StringBuilder();
        String opMessage;
        formatSb.append("%s:%d's host has been modified to %s");
        if (candidateBackends.size() >= 2) {
            formatSb.append("\nplease execute %d times, to modify the remaining backends\n");
            for (int i = 1; i < candidateBackends.size(); i++) {
                Backend be = candidateBackends.get(i);
                formatSb.append(NetUtils.getHostPortInAccessibleFormat(be.getHost(), be.getHeartbeatPort())).
                        append("\n");
            }
            opMessage = String.format(
                    formatSb.toString(), willBeModifiedHost,
                    backend.getHeartbeatPort(), fqdn, candidateBackends.size() - 1);
        } else {
            opMessage = String.format(formatSb.toString(), willBeModifiedHost, backend.getHeartbeatPort(), fqdn);
        }
        ShowResultSetMetaData.Builder builder = ShowResultSetMetaData.builder();
        builder.addColumn(new Column("Message", TypeFactory.createVarcharType(1024)));
        List<List<String>> messageResult = new ArrayList<>();
        messageResult.add(Collections.singletonList(opMessage));
        return new ShowResultSet(builder.build(), messageResult);
    }

    public ShowResultSet modifyBackendProperty(ModifyBackendClause modifyBackendClause) throws DdlException {
        String backendHostPort = modifyBackendClause.getBackendHostPort();
        Map<String, String> properties = modifyBackendClause.getProperties();

        // check backend existence
        Backend backend = getBackendWithHeartbeatPort(backendHostPort.split(":")[0],
                Integer.parseInt(backendHostPort.split(":")[1]));
        if (null == backend) {
            throw new DdlException(String.format("backend [%s] not found", backendHostPort));
        }

        ShowResultSetMetaData.Builder builder = ShowResultSetMetaData.builder();
        builder.addColumn(new Column("Message", TypeFactory.createVarcharType(1024)));
        List<List<String>> messageResult = new ArrayList<>();

        // update backend based on properties
        Map<String, String> location = new HashMap<>();
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            if (entry.getKey().equals(AlterSystemStmtAnalyzer.PROP_KEY_LOCATION)) {
                // "" means clean backend location label
                if (entry.getValue().isEmpty()) {
                    continue;
                }
                String[] locKV = entry.getValue().split(":");
                location.put(locKV[0].trim(), locKV[1].trim());
            } else {
                throw new UnsupportedOperationException("unsupported property: " + entry.getKey());
            }
        }

        // persistence
        UpdateBackendInfo info = new UpdateBackendInfo(backend.getId());
        info.setLocation(location);
        GlobalStateMgr.getCurrentState().getEditLog().logBackendStateChange(
                info, wal -> replayBackendStateChange((UpdateBackendInfo) wal));

        String opMessage = String.format("%s:%d's location has been modified to %s",
                backend.getHost(), backend.getHeartbeatPort(), properties);
        messageResult.add(Collections.singletonList(opMessage));
        // Return message
        return new ShowResultSet(builder.build(), messageResult);
    }

    public void decommissionBackend(DecommissionBackendClause decommissionBackendClause) throws DdlException {
        /*
         * check if the specified backends can be decommissioned
         * 1. backend should exist.
         * 2. after decommission, the remaining backend num should meet the replication num.
         * 3. after decommission, The remaining space capacity can store data on decommissioned backends.
         */

        List<Backend> decommissionBackends = Lists.newArrayList();
        Set<Long> decommissionIds = new HashSet<>();

        long needCapacity = 0L;
        long releaseCapacity = 0L;
        // check if exist
        for (HostPort hostPort : decommissionBackendClause.getHostPortPairs()) {
            Backend backend = getBackendWithHeartbeatPort(hostPort.getHost(), hostPort.getPort());
            if (backend == null) {
                throw new DdlException("Backend does not exist[" +
                        NetUtils.getHostPortInAccessibleFormat(hostPort.getHost(), hostPort.getPort()) + "]");
            }
            if (backend.isDecommissioned()) {
                // already under decommission, ignore it
                LOG.info(backend.getAddress() + " has already been decommissioned and will be ignored.");
                continue;
            }
            needCapacity += backend.getDataUsedCapacityB();
            releaseCapacity += backend.getAvailableCapacityB();
            decommissionBackends.add(backend);
            decommissionIds.add(backend.getId());
        }

        if (decommissionBackends.isEmpty()) {
            LOG.info("No backends will be decommissioned.");
        } else if (RunMode.isSharedDataMode()) {
            decommissionNodesInSharedData(decommissionBackends, Lists.newArrayList(), Lists.newArrayList());
        } else {
            // when decommission backends in shared_data mode, unnecessary to check clusterCapacity or table replica
            if (RunMode.isSharedNothingMode()) {
                if (getClusterAvailableCapacityB() - releaseCapacity < needCapacity) {
                    decommissionBackends.clear();
                    throw new DdlException("It will cause insufficient disk space if these BEs are decommissioned.");
                }

                long availableBackendCnt = getAvailableBackendIds()
                        .stream()
                        .filter(beId -> !decommissionIds.contains(beId))
                        .count();
                short maxReplicationNum = 0;
                LocalMetastore localMetastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
                for (long dbId : localMetastore.getDbIds()) {
                    Database db = localMetastore.getDb(dbId);
                    if (db == null || db.isStatisticsDatabase()) {
                        // system database can handle the decommission by themselves
                        continue;
                    }
                    Locker locker = new Locker();
                    locker.lockDatabase(db.getId(), LockType.READ);
                    try {
                        for (Table table : GlobalStateMgr.getCurrentState().getLocalMetastore().getTables(db.getId())) {
                            if (table instanceof OlapTable) {
                                OlapTable olapTable = (OlapTable) table;
                                PartitionInfo partitionInfo = olapTable.getPartitionInfo();
                                for (long partitionId : olapTable.getAllPartitionIds()) {
                                    short replicationNum = partitionInfo.getReplicationNum(partitionId);
                                    if (replicationNum > maxReplicationNum) {
                                        maxReplicationNum = replicationNum;
                                        if (availableBackendCnt < maxReplicationNum) {
                                            decommissionBackends.clear();
                                            throw new DdlException(
                                                    "It will cause insufficient BE number if these BEs " +
                                                            "are decommissioned because the table " +
                                                            db.getFullName() + "." + olapTable.getName() +
                                                            " requires " + maxReplicationNum + " replicas.");

                                        }
                                    }
                                }
                            }
                        }
                    } finally {
                        locker.unLockDatabase(db.getId(), LockType.READ);
                    }
                }
            }

            // set backend's state as 'decommissioned'
            // for decommission operation, here is no decommission job. the system handler will check
            // all backend in decommission state
            for (Backend backend : decommissionBackends) {
                UpdateBackendInfo info = new UpdateBackendInfo(backend.getId());
                info.setDecommissioned(true);
                GlobalStateMgr.getCurrentState().getEditLog().logBackendStateChange(
                        info, wal -> replayBackendStateChange((UpdateBackendInfo) wal));
                LOG.info("set backend {} to decommission", backend.getId());
            }
        }
    }

    /**
     * ALTER SYSTEM DECOMMISSION COMPUTE NODE, shared-data only. The node stays in the cluster: StarMgr hands its
     * tablets over to other nodes in the background and the node serves a tablet until another node is ready for it;
     * work that is not bound to a tablet stops going to the node at once. Nothing drops it afterwards: the operator
     * removes it with DROP COMPUTE NODE.
     *
     * With TO or EXCLUDE the statement also applies to a node that is already decommissioned, whose lists it
     * replaces. Without them such a node is skipped.
     */
    public void decommissionComputeNodes(DecommissionComputeNodeClause clause) throws DdlException {
        if (!RunMode.isSharedDataMode()) {
            throw new DdlException("DECOMMISSION COMPUTE NODE is only supported in shared-data mode");
        }
        List<ComputeNode> nodes = getComputeNodesByHostPorts(clause.getHostPortPairs());
        List<ComputeNode> targets = getComputeNodesByHostPorts(clause.getTargetHostPortPairs());
        List<ComputeNode> excludes = getComputeNodesByHostPorts(clause.getExcludeHostPortPairs());
        if (targets.isEmpty() && excludes.isEmpty()) {
            nodes.removeIf(node -> {
                if (node.isDecommissioned()) {
                    LOG.info("{} has already been decommissioned and will be ignored.", node.getAddress());
                    return true;
                }
                return false;
            });
        }
        checkHandoverNodes(nodes, targets, excludes);
        decommissionNodesInSharedData(nodes, targets, excludes);
    }

    private List<ComputeNode> getComputeNodesByHostPorts(List<HostPort> hostPorts) throws DdlException {
        List<ComputeNode> nodes = Lists.newArrayList();
        for (HostPort hostPort : hostPorts) {
            ComputeNode node = getComputeNodeWithHeartbeatPort(hostPort.getHost(), hostPort.getPort());
            if (node == null) {
                throw new DdlException("compute node does not exists[" +
                        NetUtils.getHostPortInAccessibleFormat(hostPort.getHost(), hostPort.getPort()) + "]");
            }
            nodes.add(node);
        }
        return nodes;
    }

    private static String heartbeatAddress(ComputeNode node) {
        return NetUtils.getHostPortInAccessibleFormat(node.getHost(), node.getHeartbeatPort());
    }

    private static String workerAddress(ComputeNode node) {
        return NetUtils.getHostPortInAccessibleFormat(node.getHost(), node.getStarletPort());
    }

    /** Checks the nodes given by TO and EXCLUDE of DECOMMISSION COMPUTE NODE against the nodes to decommission. */
    private void checkHandoverNodes(List<ComputeNode> nodes, List<ComputeNode> targets, List<ComputeNode> excludes)
            throws DdlException {
        Set<Long> decommissionIds = nodes.stream().map(ComputeNode::getId).collect(Collectors.toSet());
        Set<Long> excludeIds = excludes.stream().map(ComputeNode::getId).collect(Collectors.toSet());
        for (ComputeNode target : targets) {
            if (excludeIds.contains(target.getId())) {
                throw new DdlException("Node " + heartbeatAddress(target) + " is in both TO and EXCLUDE");
            }
            if (!target.isAvailable()) {
                throw new DdlException("Node " + heartbeatAddress(target) + " cannot be used in TO:" +
                        " it must be alive and not decommissioned");
            }
        }
        for (ComputeNode listed : Iterables.concat(targets, excludes)) {
            if (decommissionIds.contains(listed.getId())) {
                throw new DdlException("Node " + heartbeatAddress(listed) +
                        " is being decommissioned by this statement and cannot be used in TO or EXCLUDE");
            }
            for (ComputeNode node : nodes) {
                if (listed.getWarehouseId() != node.getWarehouseId()
                        || listed.getWorkerGroupId() != node.getWorkerGroupId()) {
                    throw new DdlException("Node " + heartbeatAddress(listed) + " cannot be used in TO or EXCLUDE:" +
                            " it is not in the warehouse node group of " + heartbeatAddress(node));
                }
            }
        }
    }

    /**
     * Marks the nodes as decommissioning, in the FE metadata and on their StarMgr workers.
     *
     * Without targets and excludes the FE mark is written first and decides: if the StarMgr call fails the statement
     * still succeeds, and SystemHandler sets the worker mark on its next round.
     *
     * The targets and excludes are kept by StarMgr only, so SystemHandler cannot send them again. When any is given,
     * StarMgr is therefore called first and its failure fails the statement before the FE mark of the node is
     * written; otherwise SystemHandler would later mark the worker without them, and StarMgr would hand the tablets
     * over to nodes the statement ruled out.
     */
    private void decommissionNodesInSharedData(List<? extends ComputeNode> nodes, List<ComputeNode> targets,
                                               List<ComputeNode> excludes) throws DdlException {
        Set<Long> decommissionIds = nodes.stream().map(ComputeNode::getId).collect(Collectors.toSet());
        Set<Long> targetIds = targets.stream().map(ComputeNode::getId).collect(Collectors.toSet());
        Set<Long> excludeIds = excludes.stream().map(ComputeNode::getId).collect(Collectors.toSet());
        boolean hasHandoverLists = !targets.isEmpty() || !excludes.isEmpty();
        // Every node group must keep a node that can take over: StarMgr hands the tablets of a decommissioning node
        // over to the other nodes of the same warehouse node group, or to the TO nodes only when there are any.
        for (ComputeNode node : nodes) {
            boolean hasSuccessor = backendAndComputeNodeStream().anyMatch(other ->
                    other.getWarehouseId() == node.getWarehouseId()
                            && other.getWorkerGroupId() == node.getWorkerGroupId()
                            && !decommissionIds.contains(other.getId())
                            && other.isAvailable()
                            && (targetIds.isEmpty()
                            ? !excludeIds.contains(other.getId()) : targetIds.contains(other.getId())));
            if (!hasSuccessor) {
                throw new DdlException("Cannot decommission " + heartbeatAddress(node) +
                        (targetIds.isEmpty()
                                ? ": no other alive node that is not decommissioned" +
                                (hasHandoverLists ? ", and that EXCLUDE allows," : "")
                                : ": no alive node of TO that is not decommissioned") +
                        " is left in its warehouse node group. Add a node to the node group first.");
            }
        }

        List<String> targetWorkers = targets.stream().map(SystemInfoService::workerAddress).collect(Collectors.toList());
        List<String> excludeWorkers =
                excludes.stream().map(SystemInfoService::workerAddress).collect(Collectors.toList());
        for (ComputeNode node : nodes) {
            if (hasHandoverLists) {
                if (node.getStarletPort() == 0) {
                    throw new DdlException("Cannot decommission " + heartbeatAddress(node) +
                            " with TO or EXCLUDE: the node has not reported its starlet port yet");
                }
                GlobalStateMgr.getCurrentState().getStarOSAgent().setWorkerDraining(workerAddress(node),
                        node.getWorkerGroupId(), targetWorkers, excludeWorkers);
            }
            if (!node.isDecommissioned()) {
                UpdateBackendInfo info = new UpdateBackendInfo(node.getId());
                info.setDecommissioned(true);
                info.setDecommissionStartTimeMs(System.currentTimeMillis());
                GlobalStateMgr.getCurrentState().getEditLog().logBackendStateChange(
                        info, wal -> replayBackendStateChange((UpdateBackendInfo) wal));
                LOG.info("set node {} to decommission", node.getId());
            }
            if (!hasHandoverLists) {
                try {
                    syncWorkerDecommission(node);
                } catch (DdlException e) {
                    LOG.warn("failed to mark the worker of node {} as draining, will retry: {}", node.getId(),
                            e.getMessage());
                }
            }
        }
    }

    /**
     * Makes the draining mark of the node's StarMgr worker equal to the node's decommission mark.
     * Does nothing for a node whose worker does not exist yet, i.e. a node that has not reported its starlet port.
     */
    public void syncWorkerDecommission(ComputeNode node) throws DdlException {
        if (node.getStarletPort() == 0) {
            return;
        }
        GlobalStateMgr.getCurrentState().getStarOSAgent().setWorkerDraining(workerAddress(node),
                node.getWorkerGroupId(), node.isDecommissioned());
    }

    private void cancelDecommissionNodesInSharedData(List<? extends ComputeNode> nodes) throws DdlException {
        for (ComputeNode node : nodes) {
            // Clear the worker mark first, and fail the statement if that fails: a node that the FE uses again while
            // StarMgr still moves its replicas away would lose the tablets it is given.
            if (node.getStarletPort() != 0) {
                GlobalStateMgr.getCurrentState().getStarOSAgent().setWorkerDraining(workerAddress(node),
                        node.getWorkerGroupId(), false);
            }
            UpdateBackendInfo info = new UpdateBackendInfo(node.getId());
            info.setDecommissioned(false);
            GlobalStateMgr.getCurrentState().getEditLog().logBackendStateChange(
                    info, wal -> replayBackendStateChange((UpdateBackendInfo) wal));
            LOG.info("cancel the decommission of node {}", node.getId());
        }
    }

    private void cancelDecommissionComputeNodes(CancelAlterSystemStmt stmt) throws DdlException {
        if (!RunMode.isSharedDataMode()) {
            throw new DdlException("CANCEL DECOMMISSION COMPUTE NODE is only supported in shared-data mode");
        }
        List<ComputeNode> nodes = Lists.newArrayList();
        for (HostPort hostPort : stmt.getHostPortPairs()) {
            ComputeNode node = getComputeNodeWithHeartbeatPort(hostPort.getHost(), hostPort.getPort());
            if (node == null) {
                throw new DdlException("compute node does not exists[" +
                        NetUtils.getHostPortInAccessibleFormat(hostPort.getHost(), hostPort.getPort()) + "]");
            }
            if (!node.isDecommissioned()) {
                LOG.info("compute node is not decommissioned[{}]", hostPort.getHost());
                continue;
            }
            nodes.add(node);
        }
        cancelDecommissionNodesInSharedData(nodes);
    }

    public void cancelDecommissionBackend(CancelAlterSystemStmt cancelAlterSystemStmt) throws DdlException {
        if (cancelAlterSystemStmt.isComputeNode()) {
            cancelDecommissionComputeNodes(cancelAlterSystemStmt);
            return;
        }
        // check if backends is under decommission
        List<Backend> backends = Lists.newArrayList();
        List<HostPort> hostPortPairs = cancelAlterSystemStmt.getHostPortPairs();
        for (HostPort hostPort : hostPortPairs) {
            // check if exist
            Backend backend = getBackendWithHeartbeatPort(hostPort.getHost(), hostPort.getPort());
            if (backend == null) {
                throw new DdlException("Backend does not exist[" +
                        NetUtils.getHostPortInAccessibleFormat(hostPort.getHost(), hostPort.getPort()) + "]");
            }

            if (!backend.isDecommissioned()) {
                // it's ok. just log
                LOG.info("backend is not decommissioned[{}]", hostPort.getHost());
                continue;
            }

            backends.add(backend);
        }

        if (RunMode.isSharedDataMode()) {
            cancelDecommissionNodesInSharedData(backends);
            return;
        }

        for (Backend backend : backends) {
            UpdateBackendInfo info = new UpdateBackendInfo(backend.getId());
            info.setDecommissioned(false);
            GlobalStateMgr.getCurrentState().getEditLog().logBackendStateChange(
                    info, wal -> replayBackendStateChange((UpdateBackendInfo) wal));
        }
    }

    public ShowResultSet modifyBackend(ModifyBackendClause modifyBackendClause) throws DdlException {
        String backendHostPort = modifyBackendClause.getBackendHostPort();
        if (backendHostPort == null) {
            // modify backend host
            return modifyBackendHost(modifyBackendClause);
        } else {
            // modify backend property
            return modifyBackendProperty(modifyBackendClause);
        }
    }

    public void dropComputeNodes(DropComputeNodeClause dropComputeNodeClause) throws DdlException {
        // Check every node before dropping any, so that a refused statement drops nothing.
        if (!dropComputeNodeClause.isForce()) {
            for (HostPort hostPort : dropComputeNodeClause.getHostPortPairs()) {
                checkNotDraining(getComputeNodeWithHeartbeatPort(hostPort.getHost(), hostPort.getPort()),
                        "ALTER SYSTEM DROP COMPUTE NODE ... FORCE");
            }
        }
        for (HostPort hostPort : dropComputeNodeClause.getHostPortPairs()) {
            dropComputeNode(hostPort.getHost(), hostPort.getPort(), dropComputeNodeClause.getWarehouse(),
                    dropComputeNodeClause.getCNGroupName());
        }
    }

    /**
     * Refuses to drop a decommissioning node whose tablets are not all handed over to other nodes or that still has
     * work to finish: dropping it fails that work and leaves the remaining tablets without a ready replica.
     * A node that is not being decommissioned is dropped as before, and so is one that is not alive, which has
     * nothing running that a drop could break. A node that has been draining for longer than
     * decommission_max_drain_time_sec is dropped as well, with what it still has.
     */
    private void checkNotDraining(ComputeNode node, String forceStatement) throws DdlException {
        if (node == null || !node.isAlive()) {
            return;
        }
        ComputeNode.DecommissionStatus status = node.getDecommissionStatus();
        if (status == ComputeNode.DecommissionStatus.DRAIN_TIMEOUT) {
            LOG.warn("dropping node {} that is not drained after decommission_max_drain_time_sec: {}running queries {}, " +
                            "running loads {}, running background tasks {}, unfetched query results {}",
                    node.getId(), handoverProgressToString(node), node.getNumRunningQueries(),
                    remainingWorkToString(node.getNumRunningLoads()),
                    remainingWorkToString(node.getNumRunningBackgroundTasks()),
                    remainingWorkToString(node.getNumUnfetchedQueryResults()));
        }
        if (status != ComputeNode.DecommissionStatus.DRAINING) {
            return;
        }
        throw new DdlException("Node " +
                NetUtils.getHostPortInAccessibleFormat(node.getHost(), node.getHeartbeatPort()) +
                " is being decommissioned and still has work to finish: " + handoverProgressToString(node) +
                "running queries " + node.getNumRunningQueries() +
                ", running loads " + remainingWorkToString(node.getNumRunningLoads()) +
                ", running background tasks " + remainingWorkToString(node.getNumRunningBackgroundTasks()) +
                ", unfetched query results " + remainingWorkToString(node.getNumUnfetchedQueryResults()) +
                ". Drop it after SHOW COMPUTE NODES shows it as DRAINED, or use " + forceStatement +
                " to drop it now and fail the work it is running.");
    }

    public static String remainingWorkToString(long value) {
        return value < 0 ? "not reported" : String.valueOf(value);
    }

    // Empty for a node that has no tablets to hand over.
    private static String handoverProgressToString(ComputeNode node) {
        if (!node.needsHandover()) {
            return "";
        }
        long pendingShards = node.getPendingShards();
        String blockedReason = node.getDrainBlockedReason();
        return "tablets not handed over to other nodes yet " + (pendingShards < 0 ? "unknown" : pendingShards) +
                (blockedReason.isEmpty() ? "" : " (blocked: " + blockedReason + ")") + ", ";
    }

    /*
     * The arg warehouse and cnGroupName can be null or empty,
     * which means ignore warehouse and cngroup when dropping compute node,
     * otherwise they will be checked and an exception will be thrown if they are not matched.
     * If the warehouse is null or empty, the cnGroupName will be ignored.
     */
    public void dropComputeNode(String host, int heartbeatPort, String warehouse, String cnGroupName)
            throws DdlException {
        ComputeNode dropComputeNode = getComputeNodeWithHeartbeatPort(host, heartbeatPort);
        if (dropComputeNode == null) {
            throw new DdlException("compute node does not exists[" +
                    NetUtils.getHostPortInAccessibleFormat(host, heartbeatPort) + "]");
        }

        if (!Strings.isNullOrEmpty(warehouse)) {
            // check if the warehouse exist
            if (GlobalStateMgr.getCurrentState().getWarehouseMgr().getWarehouseAllowNull(warehouse) == null) {
                ErrorReport.reportDdlException(ErrorCode.ERR_UNKNOWN_WAREHOUSE, String.format("name: %s", warehouse));
            }

            // check if warehouseName is right
            Warehouse wh = GlobalStateMgr.getCurrentState().getWarehouseMgr()
                    .getWarehouseAllowNull(dropComputeNode.getWarehouseId());
            if (wh != null) {
                if (!warehouse.equalsIgnoreCase(wh.getName())) {
                    throw new DdlException("compute node [" + host + ":" + heartbeatPort +
                            "] does not exist in warehouse " + warehouse);
                }
                if (!Strings.isNullOrEmpty(cnGroupName)) {
                    // validate cnGroupName if provided
                    wh.validateRemoveNodeFromCNGroup(dropComputeNode, cnGroupName);
                }
            }
            // Allow drop compute node if `wh` is null for whatever reason
        }

        // try to record the historical backend nodes
        tryUpdateHistoricalComputeNodes(dropComputeNode.getWarehouseId(), dropComputeNode.getWorkerGroupId());

        // remove worker
        if (RunMode.isSharedDataMode()) {
            int starletPort = dropComputeNode.getStarletPort();
            // only need to remove worker after be reported its starletPort
            if (starletPort != 0) {
                String workerAddr = NetUtils.getHostPortInAccessibleFormat(dropComputeNode.getHost(), starletPort);
                GlobalStateMgr.getCurrentState().getStarOSAgent()
                        .removeWorker(workerAddr, dropComputeNode.getWorkerGroupId());
            }
        }

        // log
        GlobalStateMgr.getCurrentState().getEditLog().logDropComputeNode(
                new DropComputeNodeLog(dropComputeNode.getId()),
                wal -> removeComputeNode((DropComputeNodeLog) wal));
        LOG.info("finished to drop {}", dropComputeNode);

        // compute nodes are changed, regenerate tablet number metrics
        MetricRepo.generateBackendsTabletMetrics();
    }

    public void dropBackends(DropBackendClause dropBackendClause) throws DdlException {
        List<HostPort> hostPortPairs = dropBackendClause.getHostPortPairs();
        boolean needCheckWithoutForce = !dropBackendClause.isForce();

        for (HostPort hostPort : hostPortPairs) {
            dropBackend(hostPort.getHost(), hostPort.getPort(), dropBackendClause.getWarehouse(), dropBackendClause.cngroupName,
                    needCheckWithoutForce);
        }
    }

    // for decommission
    public void dropBackend(long backendId) throws DdlException {
        Backend backend = getBackend(backendId);
        if (backend == null) {
            throw new DdlException("Backend[" + backendId + "] does not exist");
        }

        dropBackend(backend.getHost(), backend.getHeartbeatPort(), WarehouseManager.DEFAULT_WAREHOUSE_NAME, "", false);
    }

    protected void checkWhenNotForceDrop(Backend droppedBackend) {
        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        List<Long> tabletIds =
                GlobalStateMgr.getCurrentState().getTabletInvertedIndex().getTabletIdsByBackendId(droppedBackend.getId());
        List<Long> dbs = globalStateMgr.getLocalMetastore().getDbIds();

        dbs.stream().map(dbId -> globalStateMgr.getLocalMetastore().getDb(dbId)).forEach(db -> {
            Locker locker = new Locker();
            locker.lockDatabase(db.getId(), LockType.READ);
            try {
                GlobalStateMgr.getCurrentState().getLocalMetastore().getTables(db.getId()).stream()
                        .filter(Table::isOlapTableOrMaterializedView)
                        .map(table -> (OlapTable) table)
                        .filter(table -> table.getTableProperty().getReplicationNum() == 1)
                        .forEach(table -> table.getAllPhysicalPartitions().forEach(partition -> {
                            String errMsg = String.format("Tables such as [%s.%s] on the backend[%s:%d]" +
                                            " have only one replica. To avoid data loss," +
                                            " please change the replication_num of [%s.%s] to three." +
                                            " ALTER SYSTEM DROP BACKEND <backends> FORCE" +
                                            " can be used to forcibly drop the backend. ",
                                    db.getOriginName(), table.getName(), droppedBackend.getHost(),
                                    droppedBackend.getHeartbeatPort(), db.getOriginName(), table.getName());

                            partition.getAllMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE)
                                    .forEach(rollupIdx -> {
                                        boolean existIntersection = rollupIdx.getTablets().stream()
                                                .map(Tablet::getId).anyMatch(tabletIds::contains);

                                        if (existIntersection) {
                                            throw new RuntimeException(errMsg);
                                        }
                                    });
                        }));
            } finally {
                locker.unLockDatabase(db.getId(), LockType.READ);
            }
        });
    }

    /*
     * Final entry of dropping backend.
     * The arg warehouse and cnGroupName can be null or empty,
     * which means ignore warehouse and cngroup when dropping compute node,
     * otherwise they will be checked and an exception will be thrown if they are not matched.
     * If the warehouse is null or empty, the cnGroupName will be ignored.
     */
    public void dropBackend(String host, int heartbeatPort, String warehouse, String cnGroupName,
                            boolean needCheckWithoutForce) throws DdlException {
        Backend droppedBackend = getBackendWithHeartbeatPort(host, heartbeatPort);

        if (droppedBackend == null) {
            throw new DdlException("backend does not exists[" +
                    NetUtils.getHostPortInAccessibleFormat(host, heartbeatPort) + "]");
        }

        if (!Strings.isNullOrEmpty(warehouse)) {
            // check if the warehouse exist
            if (GlobalStateMgr.getCurrentState().getWarehouseMgr().getWarehouseAllowNull(warehouse) == null) {
                ErrorReport.reportDdlException(ErrorCode.ERR_UNKNOWN_WAREHOUSE, String.format("name: %s", warehouse));
            }

            // check if warehouseName is right
            Warehouse wh = GlobalStateMgr.getCurrentState().getWarehouseMgr()
                    .getWarehouseAllowNull(droppedBackend.getWarehouseId());
            if (wh != null) {
                if (!warehouse.equalsIgnoreCase(wh.getName())) {
                    LOG.warn("warehouseName in dropBackends is not equal, " +
                                    "warehouseName from dropBackendClause is {}, while actual one is {}",
                            warehouse, wh.getName());
                    throw new DdlException("backend [" + host + ":" + heartbeatPort +
                            "] does not exist in warehouse " + warehouse);
                }
                if (!Strings.isNullOrEmpty(cnGroupName)) {
                    // validate cnGroupName if provided
                    wh.validateRemoveNodeFromCNGroup(droppedBackend, cnGroupName);
                }
            }
            // allow dropping the node if `wh` is null for whatever reason
        }

        if (needCheckWithoutForce) {
            checkNotDraining(droppedBackend, "ALTER SYSTEM DROP BACKEND ... FORCE");
            try {
                checkWhenNotForceDrop(droppedBackend);
            } catch (RuntimeException e) {
                throw new DdlException(e.getMessage());
            }
        }

        // try to record the historical backend nodes
        tryUpdateHistoricalBackends(droppedBackend.getWarehouseId(), droppedBackend.getWorkerGroupId());

        // remove worker
        if (RunMode.isSharedDataMode()) {
            int starletPort = droppedBackend.getStarletPort();
            // only need to remove worker after be reported its starletPort
            if (starletPort != 0) {
                String workerAddr = NetUtils.getHostPortInAccessibleFormat(droppedBackend.getHost(), starletPort);
                GlobalStateMgr.getCurrentState().getStarOSAgent()
                        .removeWorker(workerAddr, droppedBackend.getWorkerGroupId());
            }
        }

        // log
        GlobalStateMgr.getCurrentState().getEditLog().logDropBackend(
                new DropBackendInfo(droppedBackend.getId()), wal -> removeBackend((DropBackendInfo) wal));
        LOG.info("finished to drop {}", droppedBackend);

        // backends are changed, regenerate tablet number metrics
        MetricRepo.generateBackendsTabletMetrics();
    }

    private Backend getBackendByHostPort(String hostPort) throws DdlException {
        String[] items = hostPort.split(":");
        if (items.length != 2) {
            throw new DdlException("invalid BE format: " + hostPort + ", host and port should be separated by ':'");
        }

        int port;
        try {
            port = Integer.parseInt(items[1]);
        } catch (NumberFormatException e) {
            throw new DdlException("invalid port format: " + items[1]);
        }

        Backend backend = getBackendWithHeartbeatPort(items[0], port);
        if (backend == null) {
            throw new DdlException("Backend: " + hostPort + " does not exist");
        }
        return backend;
    }

    public void decommissionDisks(String beHostPort, List<String> diskList) throws DdlException {
        Backend backend = getBackendByHostPort(beHostPort);
        for (String disk : diskList) {
            backend.checkDecommissionDisk(disk);
        }

        GlobalStateMgr.getCurrentState().getEditLog().logDecommissionDisk(
                new DecommissionDiskInfo(backend.getId(), diskList),
                wal -> replayDecommissionDisks((DecommissionDiskInfo) wal));
    }

    public void cancelDecommissionDisks(String beHostPort, List<String> diskList) throws DdlException {
        Backend backend = getBackendByHostPort(beHostPort);
        for (String disk : diskList) {
            backend.checkCancelDecommissionDisk(disk);
        }

        GlobalStateMgr.getCurrentState().getEditLog().logCancelDecommissionDisk(
                new CancelDecommissionDiskInfo(backend.getId(), diskList),
                wal -> replayCancelDecommissionDisks((CancelDecommissionDiskInfo) wal));
    }

    public void disableDisks(String beHostPort, List<String> diskList) throws DdlException {
        Backend backend = getBackendByHostPort(beHostPort);
        for (String disk : diskList) {
            backend.checkDisableDisk(disk);
        }

        GlobalStateMgr.getCurrentState().getEditLog().logDisableDisk(
                new DisableDiskInfo(backend.getId(), diskList),
                wal -> replayDisableDisks((DisableDiskInfo) wal));
    }

    public void replayDecommissionDisks(DecommissionDiskInfo info) {
        Backend backend = getBackend(info.getBeId());
        if (backend == null) {
            LOG.warn("replay decommission disk failed, backend:{} does not exist", info.getBeId());
            return;
        }
        for (String disk : info.getDiskList()) {
            try {
                backend.decommissionDisk(disk);
            } catch (DdlException e) {
                LOG.warn("replay decommission disk failed", e);
            }
        }
    }

    public void replayCancelDecommissionDisks(CancelDecommissionDiskInfo info) {
        Backend backend = getBackend(info.getBeId());
        if (backend == null) {
            LOG.warn("replay cancel decommission disk failed, backend:{} does not exist", info.getBeId());
            return;
        }
        for (String disk : info.getDiskList()) {
            try {
                backend.cancelDecommissionDisk(disk);
            } catch (DdlException e) {
                LOG.warn("replay cancel decommission disk failed", e);
            }
        }
    }

    public void replayDisableDisks(DisableDiskInfo info) {
        Backend backend = getBackend(info.getBeId());
        if (backend == null) {
            LOG.warn("replay disable disk failed, backend:{} does not exist", info.getBeId());
            return;
        }

        for (String disk : info.getDiskList()) {
            try {
                backend.disableDisk(disk);
            } catch (DdlException e) {
                LOG.warn("replay disable disk failed", e);
            }
        }
    }

    // only for test
    public void dropAllBackend() {
        // update idToBackend
        idToBackendRef.clear();
        // update idToReportVersion
        idToReportVersionRef = ImmutableMap.of();
    }

    // only for test
    public void dropAllComputeNode() {
        // update idToComputeNodeRef
        idToComputeNodeRef.clear();
    }

    public Backend getBackend(long backendId) {
        return idToBackendRef.get(backendId);
    }

    public ComputeNode getComputeNode(long computeNodeId) {
        return idToComputeNodeRef.get(computeNodeId);
    }

    public ComputeNode getBackendOrComputeNode(long nodeId) {
        ComputeNode backend = idToBackendRef.get(nodeId);
        if (backend == null) {
            backend = idToComputeNodeRef.get(nodeId);
        }
        return backend;
    }

    public void updateDataCacheMetrics(long backendId, DataCacheMetrics dataCacheMetrics) {
        ComputeNode node = getBackendOrComputeNode(backendId);
        if (node == null) {
            LOG.warn("updateDataCacheMetrics receives a non-exist backend/compute [id={}]", backendId);
            return;
        }
        node.updateDataCacheMetrics(dataCacheMetrics);
    }

    /**
     * Records what the node reports it still has to finish besides queries. Call it after updateResourceUsage of
     * the same report, which sets the number of running queries the drained state also depends on.
     */
    public void updateRemainingWork(long backendId, TResourceUsage usage) {
        ComputeNode node = getBackendOrComputeNode(backendId);
        if (node == null) {
            return;
        }
        node.updateRemainingWork(
                usage.isSetNum_running_loads() ? usage.getNum_running_loads() : -1,
                usage.isSetNum_running_background_tasks() ? usage.getNum_running_background_tasks() : -1,
                usage.isSetNum_unfetched_query_results() ? usage.getNum_unfetched_query_results() : -1);
        // After the report is counted: a report only counts once the handover was already known to be complete.
        refreshHandoverProgress(node, System.currentTimeMillis());
    }

    /**
     * Fetches from StarMgr how far the handover of the tablets of a decommissioning node is, at most once per
     * HANDOVER_REFRESH_INTERVAL_MS for a node. Does nothing for a node that has no tablets to hand over.
     * A failure to get the progress makes it unknown, and so does an answer without progress; the node is then not
     * taken as drained until a later fetch succeeds.
     * Must be called without any lock held, as it calls StarMgr.
     */
    @VisibleForTesting
    void refreshHandoverProgress(ComputeNode node, long nowMs) {
        long epoch = node.beginHandoverRefresh(nowMs, HANDOVER_REFRESH_INTERVAL_MS);
        if (epoch < 0) {
            return;
        }
        long pendingShards = -1;
        long warmingReplicas = -1;
        String blockedReason = "";
        try {
            String workerAddr = NetUtils.getHostPortInAccessibleFormat(node.getHost(), node.getStarletPort());
            WorkerDrainStatus status = GlobalStateMgr.getCurrentState().getStarOSAgent().getWorkerDrainStatus(workerAddr);
            if (status != null) {
                pendingShards = status.getPendingShards();
                warmingReplicas = status.getWarmingReplicas();
                blockedReason = status.getBlockedReason();
            }
        } catch (Exception e) {
            // Any failure: the report that triggered the fetch is already handled and must not fail because of it.
            LOG.warn("failed to get the handover progress of decommissioning node {} from StarMgr: {}", node.getId(),
                    e.getMessage());
        }
        node.updateHandoverProgress(epoch, pendingShards, warmingReplicas, blockedReason);
    }

    public void updateResourceUsage(long backendId, int numRunningQueries, long memUsedBytes,
                                    int cpuUsedPermille, List<TResourceGroupUsage> groupUsages) {
        ComputeNode node = getBackendOrComputeNode(backendId);
        if (node == null) {
            LOG.warn("updateResourceUsage receives a non-exist backend/compute [id={}]", backendId);
            return;
        }

        node.updateResourceUsage(numRunningQueries, memUsedBytes, cpuUsedPermille);

        if (groupUsages != null) {
            List<Pair<ResourceGroup, TResourceGroupUsage>> groupAndUsages = new ArrayList<>(groupUsages.size());
            for (TResourceGroupUsage usage : groupUsages) {
                ResourceGroup group = GlobalStateMgr.getCurrentState().getResourceGroupMgr()
                        .getResourceGroup(usage.getGroup_id());
                if (group == null) {
                    continue;
                }
                groupAndUsages.add(Pair.create(group, usage));
            }
            node.updateResourceGroupUsage(groupAndUsages);
        }

        GlobalStateMgr.getCurrentState().getResourceUsageMonitor().notifyResourceUsageUpdate();
    }

    public boolean checkBackendAvailable(long backendId) {
        Backend backend = idToBackendRef.get(backendId);
        return backend != null && backend.isAvailable();
    }

    public boolean checkNodeAvailable(ComputeNode node) {
        if (node != null) {
            if (node instanceof Backend) {
                return node.isAvailable();
            } else {
                return node.isAlive();
            }
        }
        return false;
    }

    public boolean checkBackendAlive(long backendId) {
        Backend backend = idToBackendRef.get(backendId);
        return backend != null && backend.isAlive();
    }

    public boolean checkComputeNodeAlive(long cnId) {
        ComputeNode computeNode = idToComputeNodeRef.get(cnId);
        return computeNode != null && computeNode.isAlive();
    }

    public ComputeNode getComputeNodeWithHeartbeatPort(String host, int heartPort) {
        for (ComputeNode computeNode : idToComputeNodeRef.values()) {
            if (NetUtils.isSameIP(computeNode.getHost(), host) && computeNode.getHeartbeatPort() == heartPort) {
                return computeNode;
            }
        }
        return null;
    }

    public Backend getBackendWithHeartbeatPort(String host, int heartPort) {
        for (Backend backend : idToBackendRef.values()) {
            if (NetUtils.isSameIP(backend.getHost(), host) && backend.getHeartbeatPort() == heartPort) {
                return backend;
            }
        }
        return null;
    }

    public long getBackendIdWithStarletPort(String host, int starletPort) {
        for (Backend backend : idToBackendRef.values()) {
            if (NetUtils.isSameIP(backend.getHost(), host) && backend.getStarletPort() == starletPort) {
                return backend.getId();
            }
        }
        return -1L;
    }

    public long getComputeNodeIdWithStarletPort(String host, int starletPort) {
        for (ComputeNode cn : idToComputeNodeRef.values()) {
            if (NetUtils.isSameIP(cn.getHost(), host) && cn.getStarletPort() == starletPort) {
                return cn.getId();
            }
        }
        return -1L;
    }

    public static TNetworkAddress toBrpcHost(TNetworkAddress host) throws Exception {
        ComputeNode computeNode = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackendWithBePort(
                host.getHostname(), host.getPort());
        if (computeNode == null) {
            computeNode =
                    GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo()
                            .getComputeNodeWithBePort(host.getHostname(), host.getPort());
            if (computeNode == null) {
                throw new StarRocksException(FeConstants.BACKEND_NODE_NOT_FOUND_ERROR);
            }
        }
        if (computeNode.getBrpcPort() < 0) {
            return null;
        }
        return new TNetworkAddress(computeNode.getHost(), computeNode.getBrpcPort());
    }

    public Backend getBackendWithBePort(String host, int bePort) {
        return getComputeNodeWithBePortCommon(host, bePort, idToBackendRef);
    }

    public ComputeNode getBackendOrComputeNodeWithBePort(String host, int bePort) {
        ComputeNode node = getBackendWithBePort(host, bePort);
        if (node == null) {
            node = getComputeNodeWithBePort(host, bePort);
        }
        return node;
    }

    public List<Backend> getBackendOnlyWithHost(String host) {
        List<Backend> resultBackends = new ArrayList<>();
        for (Backend backend : idToBackendRef.values()) {
            if (backend.getHost().equals(host)) {
                resultBackends.add(backend);
            }
        }
        return resultBackends;
    }

    /**
     * Returns backend ids whose location matches {@code location}.
     * Callers with a null/empty location should use {@link #getBackendIds()} / {@link #getTotalBackendNumber()}
     * instead — matching against an empty requirement is undefined for unlabelled BEs.
     */
    public List<Long> getLocationMatchedBackendIds(Multimap<String, String> location) {
        Preconditions.checkArgument(location != null && !location.isEmpty(),
                "location must be non-null and non-empty");
        return idToBackendRef.values().stream()
                .filter(backend -> TabletChecker.isLocationMatch(location, backend.getSingleLevelLocationKV()))
                .map(Backend::getId)
                .toList();
    }

    public List<Long> getBackendIds() {
        return getBackendIds(false);
    }

    public int getAliveBackendNumber() {
        return getBackendIds(true).size();
    }

    public int getRetainedBackendNumber() {
        return getRetainedBackends().size();
    }

    public int getSystemTableExpectedReplicationNum() {
        if (RunMode.isSharedDataMode()) {
            return 1;
        }
        return Integer.max(1, Integer.min(Config.default_replication_num, getRetainedBackendNumber()));
    }

    public int getTotalBackendNumber() {
        return idToBackendRef.size();
    }

    public int getTotalComputeNodeNumber() {
        return idToComputeNodeRef.size();
    }

    public int getAliveComputeNodeNumber() {
        return getComputeNodeIds(true).size();
    }

    public ComputeNode getComputeNodeWithBePort(String host, int bePort) {
        return getComputeNodeWithBePortCommon(host, bePort, idToComputeNodeRef);
    }

    private <T extends ComputeNode> T getComputeNodeWithBePortCommon(String host, int bePort,
                                                                     Map<Long, T> nodeRef) {
        // A node reports the host it was added with, so look for that first. It needs no DNS lookup, and it
        // cannot pick another node whose resolved IP is out of date and now belongs to the reporting node.
        T exactMatch = findWithHostAndBePort(nodeRef, host, bePort);
        if (exactMatch != null) {
            return exactMatch;
        }
        // The same goes for a node of the other kind, e.g. a CN when looking among BEs: callers look among BEs
        // first, and comparing IPs there could attribute a CN's report to a BE whose old IP the CN now has.
        if (findWithHostAndBePort(idToBackendRef, host, bePort) != null
                || findWithHostAndBePort(idToComputeNodeRef, host, bePort) != null) {
            return null;
        }

        Pair<String, String> targetPair;
        try {
            targetPair = NetUtils.getIpAndFqdnByHost(host);
        } catch (UnknownHostException e) {
            LOG.warn("failed to get right ip by fqdn {}", e.getMessage());
            return null;
        }

        for (T computeNode : nodeRef.values()) {
            Pair<String, String> curPair;
            try {
                curPair = NetUtils.getIpAndFqdnByHost(computeNode.getHost());
            } catch (UnknownHostException e) {
                LOG.warn("failed to get right ip by fqdn {}", e.getMessage());
                continue;
            }
            boolean hostMatch = false;
            // target, cur has same ip
            if (NetUtils.isSameIP(targetPair.first, curPair.first)) {
                hostMatch = true;
            }
            // target, cur has same fqdn and both of them are not equal ""
            if (!hostMatch && targetPair.second.equals(curPair.second) && !curPair.second.equals("")) {
                hostMatch = true;
            }
            if (hostMatch && (computeNode.getBePort() == bePort)) {
                return computeNode;
            }
        }
        return null;
    }

    private static <T extends ComputeNode> T findWithHostAndBePort(Map<Long, T> nodeRef, String host, int bePort) {
        for (T computeNode : nodeRef.values()) {
            if (computeNode.getHost().equals(host) && computeNode.getBePort() == bePort) {
                return computeNode;
            }
        }
        return null;
    }

    public List<Long> getComputeNodeIds(boolean needAlive) {
        if (needAlive) {
            return idToComputeNodeRef.entrySet().stream()
                    .filter(entry -> entry.getValue().isAlive())
                    .map(Map.Entry::getKey)
                    .collect(Collectors.toList());
        } else {
            return Lists.newArrayList(idToComputeNodeRef.keySet());
        }
    }

    public List<Long> getBackendIds(boolean needAlive) {
        if (needAlive) {
            return idToBackendRef.entrySet().stream()
                    .filter(entry -> entry.getValue().isAlive())
                    .map(Map.Entry::getKey)
                    .collect(Collectors.toList());
        } else {
            return Lists.newArrayList(idToBackendRef.keySet());
        }
    }

    public List<Long> getDecommissionedBackendIds() {
        return idToBackendRef.entrySet().stream()
                .filter(entry -> entry.getValue().isDecommissioned())
                .map(Map.Entry::getKey)
                .collect(Collectors.toList());
    }

    public List<Long> getAvailableBackendIds() {
        return idToBackendRef.entrySet().stream().filter(entry -> entry.getValue().isAvailable()).map(
                Map.Entry::getKey).collect(Collectors.toList());
    }

    public List<Long> getAvailableComputeNodeIds() {
        List<Long> computeNodeIds = Lists.newArrayList(idToComputeNodeRef.keySet());

        Iterator<Long> iter = computeNodeIds.iterator();
        while (iter.hasNext()) {
            ComputeNode cn = this.getComputeNode(iter.next());
            if (cn == null || !cn.isAvailable()) {
                iter.remove();
            }
        }
        return computeNodeIds;
    }

    public List<Backend> getBackends() {
        return Lists.newArrayList(idToBackendRef.values());
    }

    /**
     * Available: not decommissioned and alive
     */
    public List<Backend> getAvailableBackends() {
        return getBackends().stream()
                .filter(ComputeNode::isAvailable)
                .collect(Collectors.toList());
    }

    /**
     * Retained: not decommissioned, whatever alive or not
     */
    public List<Backend> getRetainedBackends() {
        return getBackends().stream().filter(x -> !x.isDecommissioned()).collect(Collectors.toList());
    }

    public List<ComputeNode> getComputeNodes() {
        return Lists.newArrayList(idToComputeNodeRef.values());
    }

    public List<ComputeNode> getAvailableComputeNodes() {
        return getComputeNodes().stream()
                .filter(ComputeNode::isAvailable)
                .collect(Collectors.toList());
    }

    public Stream<ComputeNode> backendAndComputeNodeStream() {
        return Stream.concat(idToBackendRef.values().stream(), idToComputeNodeRef.values().stream());
    }

    public ImmutableMap<Long, Backend> getIdToBackend() {
        return ImmutableMap.copyOf(idToBackendRef);
    }

    public ImmutableMap<Long, ComputeNode> getIdComputeNode() {
        return ImmutableMap.copyOf(idToComputeNodeRef);
    }

    public long getBackendReportVersion(long backendId) {
        AtomicLong atomicLong;
        if ((atomicLong = idToReportVersionRef.get(backendId)) == null) {
            return -1L;
        } else {
            return atomicLong.get();
        }
    }

    public void updateBackendReportVersion(long backendId, long newReportVersion, long dbId) {
        ComputeNode node = getBackendOrComputeNode(backendId);
        // only backend need to report version
        if (node instanceof Backend) {
            AtomicLong atomicLong;
            if ((atomicLong = idToReportVersionRef.get(backendId)) != null) {
                Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
                if (db != null) {
                    updateReportVersionIncrementally(atomicLong, newReportVersion);
                    LOG.debug("update backend {} report version: {}, db: {}", backendId, newReportVersion, dbId);
                } else {
                    LOG.warn("failed to update backend report version, db {} does not exist", dbId);
                }
            } else {
                LOG.warn("failed to update backend report version, backend {} does not exist", backendId);
            }
        }
    }

    protected synchronized void updateReportVersionIncrementally(AtomicLong currentVersion, long newVersion) {
        if (currentVersion.get() < newVersion) {
            currentVersion.set(newVersion);
        }
    }

    // FOR TEST ONLY
    public void clear() {
        this.idToBackendRef = new ConcurrentHashMap<>();
        this.idToComputeNodeRef = new ConcurrentHashMap<>();
        this.idToReportVersionRef = ImmutableMap.of();
    }

    public static Pair<String, Integer> validateHostAndPort(String hostPort, boolean resolveHost) {
        hostPort = hostPort.replaceAll("\\s+", "");
        if (hostPort.isEmpty()) {
            throw new SemanticException("Invalid host port: " + hostPort);
        }

        String[] hostInfo;
        try {
            hostInfo = NetUtils.resolveHostInfoFromHostPort(hostPort);
        } catch (AnalysisException e) {
            throw new SemanticException("Invalid host port: " + hostPort, e);
        }
        String host = hostInfo[0];
        if (Strings.isNullOrEmpty(host)) {
            throw new SemanticException("Host is null");
        }

        int heartbeatPort;
        try {
            // validate host
            if (resolveHost && !InetAddressValidator.getInstance().isValid(host)) {
                // maybe this is a hostname
                // if no IP address for the host could be found, 'getByName'
                // will throw
                // UnknownHostException
                InetAddress inetAddress = InetAddress.getByName(host);
                host = inetAddress.getHostAddress();
            }

            // validate port
            heartbeatPort = Integer.parseInt(hostInfo[1]);

            if (heartbeatPort <= 0 || heartbeatPort >= 65536) {
                throw new SemanticException("Port is out of range: " + heartbeatPort);
            }

            return new Pair<>(host, heartbeatPort);
        } catch (UnknownHostException e) {
            throw new SemanticException("Unknown host: " + e.getMessage());
        } catch (Exception e) {
            throw new SemanticException("Encounter unknown exception: " + e.getMessage());
        }
    }

    public void replayAddComputeNode(ComputeNode newComputeNode) {
        // update idToComputeNode
        idToComputeNodeRef.put(newComputeNode.getId(), newComputeNode);
    }

    public void replayAddBackend(Backend newBackend) {
        // update idToBackend
        idToBackendRef.put(newBackend.getId(), newBackend);

        // set new backend's report version as 0L
        Map<Long, AtomicLong> copiedReportVersions = Maps.newHashMap(idToReportVersionRef);
        copiedReportVersions.put(newBackend.getId(), new AtomicLong(0L));
        idToReportVersionRef = ImmutableMap.copyOf(copiedReportVersions);
    }

    private ComputeNode removeComputeNode(DropComputeNodeLog dropComputeNodeLog) {
        // update idToComputeNode
        ComputeNode cn = idToComputeNodeRef.remove(dropComputeNodeLog.getComputeNodeId());
        if (cn == null) {
            LOG.error("compute node {} does not exist when remove compute node", dropComputeNodeLog.getComputeNodeId());
            return null;
        }

        // BackendCoreStat is a global state, checkpoint should not modify it.
        if (!GlobalStateMgr.isCheckpointThread()) {
            // remove from BackendCoreStat
            BackendResourceStat.getInstance().removeBe(cn.getWarehouseId(), dropComputeNodeLog.getComputeNodeId());
        }

        return cn;
    }

    public void replayDropComputeNode(DropComputeNodeLog dropComputeNodeLog) {
        LOG.debug("replayDropComputeNode: {}", dropComputeNodeLog);

        ComputeNode cn = removeComputeNode(dropComputeNodeLog);
        if (cn == null) {
            return;
        }

        // clear map in starosAgent
        if (RunMode.isSharedDataMode()) {
            int starletPort = cn.getStarletPort();
            if (starletPort == 0) {
                return;
            }
            String workerAddr = NetUtils.getHostPortInAccessibleFormat(cn.getHost(), starletPort);
            GlobalStateMgr.getCurrentState().getStarOSAgent().removeWorkerFromMap(workerAddr);
        }
    }

    private Backend removeBackend(DropBackendInfo info) {
        // update idToBackend
        Backend backend = idToBackendRef.remove(info.getId());
        if (backend == null) {
            LOG.error("backend {} does not exist when remove backend", info.getId());
            return null;
        }

        // update idToReportVersion
        Map<Long, AtomicLong> copiedReportVersions = Maps.newHashMap(idToReportVersionRef);
        copiedReportVersions.remove(backend.getId());
        idToReportVersionRef = ImmutableMap.copyOf(copiedReportVersions);

        // BackendCoreStat is a global state, checkpoint should not modify it.
        if (!GlobalStateMgr.isCheckpointThread()) {
            // remove from BackendCoreStat
            BackendResourceStat.getInstance().removeBe(backend.getWarehouseId(), backend.getId());
        }
        return backend;
    }

    public void replayDropBackend(DropBackendInfo info) {
        LOG.debug("replayDropBackend: {}", info.getId());

        Backend backend = removeBackend(info);
        if (backend == null) {
            return;
        }

        // clear map in starosAgent
        if (RunMode.isSharedDataMode()) {
            int starletPort = backend.getStarletPort();
            if (starletPort == 0) {
                return;
            }
            String workerAddr = NetUtils.getHostPortInAccessibleFormat(backend.getHost(), starletPort);
            GlobalStateMgr.getCurrentState().getStarOSAgent().removeWorkerFromMap(workerAddr);
        }
    }

    public void replayUpdateHistoricalNode(UpdateHistoricalNodeLog log) {
        LOG.debug("replayUpdateHistoricalNode, warehouse: {}, updateTime: {}, backendIds: {}, computeNodeIds: {}",
                log.getWarehouse(), log.getUpdateTime(), log.getBackendIds(), log.getComputeNodeIds());

        HistoricalNodeMgr historicalNodeMgr = GlobalStateMgr.getCurrentState().getHistoricalNodeMgr();
        long warehouseId = log.getWarehouseId();
        long workerGroupId = log.getWorkerGroupId();

        // To handle the old log format
        if (log.getWarehouse() != null && log.getWarehouse().length() > 0 && warehouseId == 0 && workerGroupId == 0) {
            final WarehouseManager warehouseManager = GlobalStateMgr.getCurrentState().getWarehouseMgr();
            Warehouse wh = warehouseManager.getWarehouseAllowNull(log.getWarehouse());
            if (wh != null) {
                warehouseId = wh.getId();
                workerGroupId = StarOSAgent.DEFAULT_WORKER_GROUP_ID;
            }
        }

        if (log.getBackendIds() != null) {
            historicalNodeMgr.updateHistoricalBackendIds(warehouseId, workerGroupId, log.getBackendIds(), log.getUpdateTime());
        }
        if (log.getComputeNodeIds() != null) {
            historicalNodeMgr.updateHistoricalComputeNodeIds(warehouseId, workerGroupId, log.getComputeNodeIds(),
                    log.getUpdateTime());
        }
    }

    // A log that clears the mark needs nothing: clearing the mark clears the start time. A log that sets the mark
    // without a start time was written by a version that did not record it, and leaves the node without one.
    private static void applyDecommissionStartTime(ComputeNode node, UpdateBackendInfo info) {
        if (info.getDecommissioned() && info.getDecommissionStartTimeMs() != null) {
            node.setDecommissionStartTimeMs(info.getDecommissionStartTimeMs());
        }
    }

    public void replayBackendStateChange(UpdateBackendInfo info) {
        long id = info.getId();
        Backend backend = getBackend(id);
        if (backend == null) {
            // A compute node only has its decommission mark changed through this log.
            ComputeNode computeNode = getComputeNode(id);
            if (computeNode != null && info.getDecommissioned() != null) {
                computeNode.setDecommissioned(info.getDecommissioned());
                applyDecommissionStartTime(computeNode, info);
                computeNode.syncBackendResourceStat();
            }
            // Otherwise the backend may already be dropped. this may happen when
            // 1. SystemHandler drop the decommission backend
            // 2. at same time, user try to cancel the decommission of that backend.
            // These two operations do not guarantee the order.
            return;
        }
        if (info.getDecommissioned() != null) {
            backend.setDecommissioned(info.getDecommissioned());
            applyDecommissionStartTime(backend, info);
            if (RunMode.isSharedDataMode()) {
                backend.syncBackendResourceStat();
            }
        }
        if (info.getHost() != null) {
            backend.setHost(info.getHost());
        }
        if (info.getLocation() != null) {
            backend.setLocation(info.getLocation());
        }
        if (info.getDiskInfoMap() != null) {
            backend.replayUpdateDiskInfo(info.getDiskInfoMap());
        }
    }

    public long getClusterAvailableCapacityB() {
        List<Backend> clusterBackends = getBackends();
        long capacity = 0L;
        for (Backend backend : clusterBackends) {
            // Here we do not check if backend is alive,
            // We suppose the dead backends will back to alive later.
            if (backend.isDecommissioned()) {
                // Data on decommissioned backend will move to other backends,
                // So we need to minus size of those data.
                capacity -= backend.getDataUsedCapacityB();
            } else {
                capacity += backend.getAvailableCapacityB();
            }
        }
        return capacity;
    }

    public void checkClusterCapacity() throws DdlException {
        if (RunMode.isSharedDataMode()) {
            return;
        }

        if (getClusterAvailableCapacityB() <= 0L) {
            throw new SemanticException("Cluster has no available capacity");
        }
    }

    /*
     * Try to randomly get a backend id by given host.
     * If not found, return -1
     */
    public long getBackendIdByHost(String host) {
        ImmutableMap<Long, Backend> idToBackend = ImmutableMap.copyOf(idToBackendRef);
        List<Backend> selectedBackends = Lists.newArrayList();
        for (Backend backend : idToBackend.values()) {
            if (backend.getHost().equals(host)) {
                selectedBackends.add(backend);
            }
        }

        if (selectedBackends.isEmpty()) {
            return -1L;
        }

        Collections.shuffle(selectedBackends);
        return selectedBackends.get(0).getId();
    }

    public String getBackendHostById(long backendId) {
        Backend backend = getBackend(backendId);
        return backend == null ? null : backend.getHost();
    }

    /*
     * Check if the specified disks' capacity has reached the limit.
     * bePathsMap is (BE id -> list of path hash)
     * If usingHardLimit is true, it will check with the usingHardLimit threshold.
     *
     * return Status.OK if not reach the limit
     */
    public Status checkExceedDiskCapacityLimit(Multimap<Long, Long> bePathsMap, boolean usingHardLimit) {
        LOG.debug("pathBeMap: {}", bePathsMap);
        if (RunMode.getCurrentRunMode() != RunMode.SHARED_DATA) {
            ImmutableMap<Long, DiskInfo> pathHashToDiskInfo = pathHashToDishInfoRef;
            for (Long beId : bePathsMap.keySet()) {
                for (Long pathHash : bePathsMap.get(beId)) {
                    DiskInfo diskInfo = pathHashToDiskInfo.get(pathHash);
                    if (diskInfo != null && diskInfo.exceedLimit(usingHardLimit)) {
                        return new Status(TStatusCode.CANCELLED,
                                "disk " + pathHash + " on backend " + beId + " exceed limit usage");
                    }
                }
            }
        }
        return Status.OK;
    }

    // update the path info when disk report
    // there is only one thread can update path info, so no need to worry about concurrency control
    public void updatePathInfo(List<DiskInfo> addedDisks, List<DiskInfo> removedDisks) {
        Map<Long, DiskInfo> copiedPathInfos = Maps.newHashMap(pathHashToDishInfoRef);
        for (DiskInfo diskInfo : addedDisks) {
            copiedPathInfos.put(diskInfo.getPathHash(), diskInfo);
        }
        for (DiskInfo diskInfo : removedDisks) {
            copiedPathInfos.remove(diskInfo.getPathHash());
        }
        ImmutableMap<Long, DiskInfo> newPathInfos = ImmutableMap.copyOf(copiedPathInfos);
        pathHashToDishInfoRef = newPathInfos;
        LOG.debug("update path infos: {}", newPathInfos);
    }

    public long getTotalCpuCores() {
        return Stream.concat(
                        idToBackendRef.values().stream(),
                        idToComputeNodeRef.values().stream()
                )
                .mapToLong(ComputeNode::getCpuCores)
                .sum();
    }

    /**
     * @deprecated only reached when a v2 (GSON) image is loaded: this object is never deserialized
     *             from the edit log. Remove together with the v2 image format; the v3 path calls
     *             {@link #rebuildDerivedState()} directly.
     */
    @Override
    public void gsonPostProcess() throws IOException {
        rebuildDerivedState();
    }

    /** Rebuilds the runtime state derived from the persisted node maps; runs after either image format is loaded. */
    private void rebuildDerivedState() {
        Map<Long, AtomicLong> idToReportVersion = new HashMap<>();
        for (long beId : idToBackendRef.keySet()) {
            idToReportVersion.put(beId, new AtomicLong(0));
        }
        idToReportVersionRef = ImmutableMap.copyOf(idToReportVersion);

        // BackendCoreStat is a global state, checkpoint should not modify it.
        if (!GlobalStateMgr.isCheckpointThread()) {
            // update BackendCoreStat
            backendAndComputeNodeStream().forEach(ComputeNode::syncBackendResourceStat);
        }
    }


    // ---- image v3 -------------------------------------------------------------------------------

    public SystemInfoServicePB toProto() {
        SystemInfoServicePB.Builder builder = SystemInfoServicePB.newBuilder();
        if (idToBackendRef != null) {
            for (Backend backend : idToBackendRef.values()) {
                builder.addBackends(backend.toBackendProto());
            }
        }
        if (idToComputeNodeRef != null) {
            for (ComputeNode node : idToComputeNodeRef.values()) {
                builder.addComputeNodes(node.toComputeNodeProto());
            }
        }
        return builder.build();
    }

    public static SystemInfoService fromProto(SystemInfoServicePB pb) {
        SystemInfoService systemInfo = new SystemInfoService();
        for (BackendPB backendPb : pb.getBackendsList()) {
            Backend backend = Backend.fromProto(backendPb);
            systemInfo.idToBackendRef.put(backend.getId(), backend);
        }
        for (ComputeNodePB nodePb : pb.getComputeNodesList()) {
            ComputeNode node = ComputeNode.fromProto(nodePb);
            systemInfo.idToComputeNodeRef.put(node.getId(), node);
        }
        systemInfo.rebuildDerivedState();
        return systemInfo;
    }
}
