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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/system/HeartbeatMgr.java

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

import com.google.common.base.Strings;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.starrocks.catalog.FsBroker;
import com.starrocks.common.Config;
import com.starrocks.common.ThreadPoolManager;
import com.starrocks.common.Version;
import com.starrocks.common.util.LeaderDaemon;
import com.starrocks.common.util.MachineInfo;
import com.starrocks.common.util.NetUtils;
import com.starrocks.common.util.Util;
import com.starrocks.encryption.KeyMgr;
import com.starrocks.http.rest.ActionStatus;
import com.starrocks.http.rest.BootstrapFinishAction.BootstrapResult;
import com.starrocks.monitor.jvm.JvmStats;
import com.starrocks.persist.HbPackage;
import com.starrocks.rpc.ThriftConnectionPool;
import com.starrocks.rpc.ThriftRPCRequestExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.service.FrontendOptions;
import com.starrocks.system.HeartbeatResponse.HbStatus;
import com.starrocks.thrift.TBackendInfo;
import com.starrocks.thrift.TBrokerOperationStatus;
import com.starrocks.thrift.TBrokerOperationStatusCode;
import com.starrocks.thrift.TBrokerPingBrokerRequest;
import com.starrocks.thrift.TBrokerVersion;
import com.starrocks.thrift.THeartbeatResult;
import com.starrocks.thrift.TMasterInfo;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TNodeType;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.transaction.GlobalTransactionMgr;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Heartbeat manager run as a daemon at a fix interval.
 * For now, it will send heartbeat to all Frontends, Backends and Brokers
 */
public class HeartbeatMgr extends LeaderDaemon {
    private static final Logger LOG = LogManager.getLogger(HeartbeatMgr.class);
    private static final AtomicReference<TMasterInfo> MASTER_INFO = new AtomicReference<>();

    private final boolean needRegisterMetric;
    // Package-private so same-package tests can swap in a stuck pool to exercise the
    // restart guard without reflection.
    volatile ExecutorService executor;
    // Aborts the transactions that a restarted node's old process left behind, off the heartbeat thread.
    // Package-private so same-package tests can run it in place.
    final AtomicReference<ExecutorService> restartAbortExecutor = new AtomicReference<>();
    // Node id -> the process uid that the node last answered a heartbeat with in this leader term.
    private final Map<Long, TUniqueId> nodeProcessUids = new ConcurrentHashMap<>();
    // Node id -> the uids of the node's processes known to have exited in this leader term, the latest
    // MAX_EXITED_PROCESSES of them. A set is replaced, never changed, so that readers need no lock.
    private final Map<Long, Set<TUniqueId>> exitedProcessUids = new ConcurrentHashMap<>();
    private static final int MAX_EXITED_PROCESSES = 16;

    public HeartbeatMgr(boolean needRegisterMetric) {
        super("heartbeat-mgr", Config.heartbeat_timeout_second * 1000L);
        this.needRegisterMetric = needRegisterMetric;
    }

    @Override
    public synchronized void start() {
        // The re-activation cleanliness gate verifies the previous pool terminated before start() runs
        // (onStopped awaits its termination and only then clears isRunning), so there is no restart
        // guard here - just rebuild the pool if a previous demotion shut it down (or on first start).
        if (executor == null || executor.isShutdown()) {
            executor = ThreadPoolManager.newDaemonFixedThreadPool(Config.heartbeat_mgr_threads_num,
                    Config.heartbeat_mgr_blocking_queue_size, "heartbeat-mgr-pool", needRegisterMetric);
        }
        ExecutorService abortPool = restartAbortExecutor.get();
        if (abortPool == null || abortPool.isShutdown()) {
            // Unbounded, so that the heartbeat thread never waits for it. A task is a node and a process uid.
            restartAbortExecutor.set(ThreadPoolManager.newDaemonFixedThreadPoolWithUnboundedQueue(1,
                    "coordinator-restart-abort", false));
        }
        nodeProcessUids.clear();
        exitedProcessUids.clear();
        super.start();
    }

    @Override
    protected synchronized void onStopped() {
        // Shut down the heartbeat pool and wait until it actually terminates, so this worker does not
        // clear isRunning until the in-flight heartbeat RPCs return (the re-activation gate reads
        // isRunning as the single quiescence signal). start() rebuilds the pool on re-election.
        shutdownNowAndAwaitTermination("HeartbeatMgr.executor", executor);
        // Null for consistency with the other pool-owning daemons; start() lazily rebuilds either way.
        executor = null;
        shutdownNowAndAwaitTermination("HeartbeatMgr.restartAbortExecutor", restartAbortExecutor.getAndSet(null));
    }

    public void setLeader(int clusterId, String token, long epoch) {
        TMasterInfo tMasterInfo = new TMasterInfo(new TNetworkAddress(FrontendOptions.getLocalHostAddress(), Config.rpc_port),
                epoch);
        tMasterInfo.setCluster_id(clusterId);
        tMasterInfo.setToken(token);
        tMasterInfo.setHttp_port(Config.http_port);
        long flags = HeartbeatFlags.getHeartbeatFlags();
        tMasterInfo.setHeartbeat_flags(flags);
        tMasterInfo.setMin_active_txn_id(GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getMinActiveTxnId());
        tMasterInfo.setEncrypted(KeyMgr.isEncrypted());
        MASTER_INFO.set(tMasterInfo);
    }

    /**
     * At each round:
     * 1. send heartbeat to all nodes
     * 2. collect the heartbeat response from all nodes, and handle them
     */
    @Override
    protected void runAfterLeaseValid() {
        ImmutableMap<Long, Backend> idToBackendRef =
                GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getIdToBackend();
        if (idToBackendRef == null) {
            return;
        }

        Set<Long> aliveWarehouseIds = GlobalStateMgr.getCurrentState().getWarehouseMgr().getAliveWarehouseIds();
        Set<Long> backendsForSuspendedWarehouse = Sets.newHashSet();

        List<Future<HeartbeatResponse>> hbResponses = Lists.newArrayList();

        long startTime = System.currentTimeMillis();
        // send backend heartbeat
        for (Backend backend : idToBackendRef.values()) {
            boolean isWarehouseAvailable = aliveWarehouseIds.contains(backend.getWarehouseId());
            if (!isWarehouseAvailable) {
                backendsForSuspendedWarehouse.add(backend.getId());
            }
            BackendHeartbeatHandler handler = new BackendHeartbeatHandler(backend, isWarehouseAvailable);
            hbResponses.add(executor.submit(handler));
        }

        // send compute node heartbeat
        for (ComputeNode computeNode : GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getIdComputeNode()
                .values()) {
            boolean isWarehouseAvailable = aliveWarehouseIds.contains(computeNode.getWarehouseId());
            if (!isWarehouseAvailable) {
                backendsForSuspendedWarehouse.add(computeNode.getId());
            }
            BackendHeartbeatHandler handler = new BackendHeartbeatHandler(computeNode, isWarehouseAvailable);
            hbResponses.add(executor.submit(handler));
        }

        // send frontend heartbeat
        List<Frontend> frontends = GlobalStateMgr.getCurrentState().getNodeMgr().getFrontends(null);
        for (Frontend frontend : frontends) {
            FrontendHeartbeatHandler handler = new FrontendHeartbeatHandler(frontend,
                    GlobalStateMgr.getCurrentState().getNodeMgr().getClusterId(),
                    GlobalStateMgr.getCurrentState().getNodeMgr().getToken());
            hbResponses.add(executor.submit(handler));
        }

        // send broker heartbeat;
        Map<String, List<FsBroker>> brokerMap = Maps.newHashMap(
                GlobalStateMgr.getCurrentState().getBrokerMgr().getBrokerListMap());
        for (Map.Entry<String, List<FsBroker>> entry : brokerMap.entrySet()) {
            for (FsBroker brokerAddress : entry.getValue()) {
                BrokerHeartbeatHandler handler = new BrokerHeartbeatHandler(entry.getKey(), brokerAddress,
                        MASTER_INFO.get().getNetwork_address().getHostname());
                hbResponses.add(executor.submit(handler));
            }
        }

        // collect all heartbeat responses and handle them.
        // and we also find the node whose info has been changed, if changed, we need to collect them and write
        // an edit log to synchronize the info to fe followers.
        HbPackage hbPackage = new HbPackage();
        for (Future<HeartbeatResponse> future : hbResponses) {
            boolean isChanged = false;
            try {
                // the heartbeat rpc's timeout is 5 seconds, so we will not be blocked here too long.
                HeartbeatResponse response = future.get();
                if (response.getStatus() != HbStatus.OK) {
                    boolean isBackendForSuspendedWarehouse = response.getType() == HeartbeatResponse.Type.BACKEND &&
                            backendsForSuspendedWarehouse.contains(((BackendHbResponse) response).getBeId());
                    if (isBackendForSuspendedWarehouse) {
                        LOG.debug("get bad heartbeat response: {}", response);
                    } else {
                        LOG.warn("get bad heartbeat response: {}", response);
                    }
                }
                isChanged = handleHbResponse(response, false);

                if (isChanged) {
                    hbPackage.addHbResponse(response);
                }
            } catch (InterruptedException e) {
                // Demotion interrupts the worker to make it stop promptly. Restore the flag so
                // LeaderDaemon.loop observes the stop request and abandon the rest - the next
                // leader will re-run heartbeats from scratch.
                Thread.currentThread().interrupt();
                LOG.warn("heartbeat drain interrupted, abandoning remaining responses");
                return;
            } catch (ExecutionException e) {
                LOG.warn("got exception when doing heartbeat", e);
            }
        } // end for all results

        // write edit log
        GlobalStateMgr.getCurrentState().getEditLog().logHeartbeat(hbPackage);

        GlobalStateMgr.getCurrentState().getResourceGroupMgr().createBuiltinResourceGroupsIfNotExist();

        // set sleep time to (heartbeat_timeout - timeUsed),
        // so that the frequency of calling the heartbeat rpc can be stabilized at heartbeat_timeout
        setInterval(Math.max(1L, Config.heartbeat_timeout_second * 1000L - (System.currentTimeMillis() - startTime)));
    }

    private boolean handleHbResponse(HeartbeatResponse response, boolean isReplay) {
        switch (response.getType()) {
            case FRONTEND: {
                FrontendHbResponse hbResponse = (FrontendHbResponse) response;
                Frontend fe = GlobalStateMgr.getCurrentState().getNodeMgr().getFeByName(hbResponse.getName());
                if (fe != null) {
                    return fe.handleHbResponse(hbResponse, isReplay);
                }
                break;
            }
            case BACKEND: {
                BackendHbResponse hbResponse = (BackendHbResponse) response;
                ComputeNode computeNode =
                        GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackend(hbResponse.getBeId());
                if (computeNode == null) {
                    computeNode =
                            GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getComputeNode(hbResponse.getBeId());
                }
                if (computeNode != null) {
                    boolean isChanged = computeNode.handleHbResponse(hbResponse, isReplay);
                    if (hbResponse.getStatus() != HbStatus.OK) {
                        // invalid all connections cached in ClientPool
                        ThriftConnectionPool.backendPool.clearPool(
                                new TNetworkAddress(computeNode.getHost(), computeNode.getBePort()));
                        if (!isReplay && !computeNode.isAlive()) {
                            GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                                    .abortTxnWhenCoordinateBeDown(computeNode.getHost(), 100);
                        }
                    } else {
                        if (!isReplay) {
                            abortTxnsOfExitedProcesses(computeNode, hbResponse.getProcessUid());
                        }
                        if (RunMode.isSharedDataMode() && !isReplay) {
                            // addWorker
                            int starletPort = computeNode.getStarletPort();
                            if (starletPort != 0) {
                                String workerAddr = NetUtils.getHostPortInAccessibleFormat(computeNode.getHost(),
                                        starletPort);

                                GlobalStateMgr.getCurrentState().getStarOSAgent().
                                        addWorker(computeNode.getId(), workerAddr, computeNode.getWorkerGroupId());
                            }
                        }
                    }
                    return isChanged;
                }
                break;
            }
            case BROKER: {
                BrokerHbResponse hbResponse = (BrokerHbResponse) response;
                FsBroker broker = GlobalStateMgr.getCurrentState().getBrokerMgr().getBroker(
                        hbResponse.getName(), hbResponse.getHost(), hbResponse.getPort());
                if (broker != null) {
                    boolean isChanged = broker.handleHbResponse(hbResponse, isReplay);
                    if (hbResponse.getStatus() != HbStatus.OK) {
                        // invalid all connections cached in ClientPool
                        ThriftConnectionPool.brokerPool.clearPool(new TNetworkAddress(broker.ip, broker.port));
                    }
                    return isChanged;
                }
                break;
            }
            default:
                break;
        }
        return false;
    }

    // A node that restarts within the heartbeat retry window is never found dead, so the transactions that its earlier
    // processes coordinated would stay until their timeout. When the node answers with another process uid than
    // before, the processes of the node's transactions that carry another uid and began before this answer is handled
    // have exited: no later process can have begun one by then, since a process learns the leader address only from a
    // heartbeat, and the next one is sent after this. Mark them and the previous process exited, and abort the
    // transactions of the node's exited processes. A node that has not answered in this leader term, or sends no
    // process uid, is left alone.
    private void abortTxnsOfExitedProcesses(ComputeNode node, TUniqueId processUid) {
        if (processUid == null) {
            return;
        }
        TUniqueId oldProcessUid = nodeProcessUids.put(node.getId(), processUid);
        ExecutorService pool = restartAbortExecutor.get();
        if (oldProcessUid == null || oldProcessUid.equals(processUid) || pool == null) {
            return;
        }
        long backendId = node.getId();
        String host = node.getHost();
        // Before taking the watermark, so that a late begin of the old process, which gets a later transaction id,
        // finds it exited (see isProcessExited).
        markProcessExited(backendId, oldProcessUid);
        GlobalTransactionMgr txnMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
        long beganBefore = txnMgr.getTransactionIDGenerator().peekNextTransactionId();
        pool.execute(() -> {
            try {
                for (TUniqueId exited : txnMgr.getExitedCoordinateProcesses(backendId, processUid, beganBefore)) {
                    markProcessExited(backendId, exited);
                }
                // After marking them: a late begin of one of these processes either registered its transaction
                // before this and is aborted here, or finds its process exited (see isProcessExited).
                txnMgr.abortTxnWhenCoordinateBeRestart(backendId, host,
                        exitedProcessUids.getOrDefault(backendId, Set.of()));
            } catch (Exception e) {
                LOG.warn("failed to abort the transactions of the exited processes of coordinate BE {}", host, e);
            }
        });
    }

    private void markProcessExited(long nodeId, TUniqueId processUid) {
        exitedProcessUids.compute(nodeId, (id, uids) -> {
            Set<TUniqueId> next = uids == null ? new LinkedHashSet<>() : new LinkedHashSet<>(uids);
            next.add(processUid);
            if (next.size() > MAX_EXITED_PROCESSES) {
                next.remove(next.iterator().next());
            }
            return next;
        });
    }

    // Whether the process of a node is known in this leader term to have exited. A begin request that such a process
    // sent before it exited may arrive after its transactions were aborted, and must be aborted as well.
    public boolean isProcessExited(long nodeId, TUniqueId processUid) {
        Set<TUniqueId> uids = exitedProcessUids.get(nodeId);
        return uids != null && uids.contains(processUid);
    }

    // backend heartbeat
    public static class BackendHeartbeatHandler implements Callable<HeartbeatResponse> {
        private final ComputeNode computeNode;
        private final boolean isWarehouseAvailable;

        public BackendHeartbeatHandler(ComputeNode computeNode, boolean isWarehouseAvailable) {
            this.computeNode = computeNode;
            this.isWarehouseAvailable = isWarehouseAvailable;
        }

        @Override
        public HeartbeatResponse call() {
            long computeNodeId = computeNode.getId();
            TNetworkAddress beAddr = new TNetworkAddress(computeNode.getHost(), computeNode.getHeartbeatPort());
            try {
                TMasterInfo copiedMasterInfo = new TMasterInfo(MASTER_INFO.get());
                copiedMasterInfo.setBackend_ip(computeNode.getHost());
                long flags = HeartbeatFlags.getHeartbeatFlags();
                copiedMasterInfo.setHeartbeat_flags(flags);
                copiedMasterInfo.setBackend_id(computeNodeId);
                copiedMasterInfo.setMin_active_txn_id(
                        GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getMinActiveTxnId());
                copiedMasterInfo.setRun_mode(RunMode.toTRunMode(RunMode.getCurrentRunMode()));
                copiedMasterInfo.setStop_regular_tablet_report(true);
                if (computeNode instanceof Backend) {
                    copiedMasterInfo.setDisabled_disks(((Backend) computeNode).getDisabledDisks());
                    copiedMasterInfo.setDecommissioned_disks(((Backend) computeNode).getDecommissionedDisks());
                    copiedMasterInfo.setNode_type(TNodeType.Backend);
                } else {
                    copiedMasterInfo.setNode_type(TNodeType.Compute);
                }
                THeartbeatResult result = ThriftRPCRequestExecutor.callNoRetry(
                        ThriftConnectionPool.beHeartbeatPool,
                        beAddr,
                        client -> client.heartbeat(copiedMasterInfo));

                if (result.getStatus().getStatus_code() == TStatusCode.OK) {
                    TBackendInfo tBackendInfo = result.getBackend_info();
                    int bePort = tBackendInfo.getBe_port();
                    int httpPort = tBackendInfo.getHttp_port();
                    int arrowPort = tBackendInfo.getArrow_flight_port();
                    int brpcPort = -1;
                    int starletPort = 0;
                    boolean isSetStoragePath = false;
                    if (tBackendInfo.isSetBrpc_port()) {
                        brpcPort = tBackendInfo.getBrpc_port();
                    }
                    if (tBackendInfo.isSetStarlet_port()) {
                        starletPort = tBackendInfo.getStarlet_port();
                    }
                    if (tBackendInfo.isSetIs_set_storage_path()) {
                        isSetStoragePath = tBackendInfo.isIs_set_storage_path();
                    }
                    String version = "";
                    if (tBackendInfo.isSetVersion()) {
                        version = tBackendInfo.getVersion();
                    }

                    // Update number of hardware of cores of corresponding backend.
                    // BackendCoreStat will be updated in ComputeNode.handleHbResponse.
                    int cpuCores = tBackendInfo.isSetNum_hardware_cores() ? tBackendInfo.getNum_hardware_cores() : 0;
                    long memLimitBytes = tBackendInfo.isSetMem_limit_bytes() ? tBackendInfo.getMem_limit_bytes() : 0;

                    // backend.updateOnce(bePort, httpPort, beRpcPort, brpcPort);
                    BackendHbResponse backendHbResponse = new BackendHbResponse(
                            computeNodeId, bePort, httpPort, brpcPort, starletPort,
                            System.currentTimeMillis(), version, cpuCores, memLimitBytes, isSetStoragePath,
                            arrowPort);
                    if (tBackendInfo.isSetReboot_time()) {
                        backendHbResponse.setRebootTime(tBackendInfo.getReboot_time());
                    }
                    if (tBackendInfo.isSetProcess_uid()) {
                        backendHbResponse.setProcessUid(tBackendInfo.getProcess_uid());
                    }
                    if (tBackendInfo.isSetKafka_scan_range_supported()) {
                        backendHbResponse.setKafkaScanRangeSupported(tBackendInfo.isKafka_scan_range_supported());
                    }
                    backendHbResponse.setSupportLakeIndexFastPath(tBackendInfo.isSetSupport_lake_index_fast_path()
                            && tBackendInfo.isSupport_lake_index_fast_path());
                    return backendHbResponse;
                } else {
                    return new BackendHbResponse(computeNodeId, result.getStatus().getStatus_code(),
                            result.getStatus().getError_msgs().isEmpty() ? "Unknown error"
                                    : result.getStatus().getError_msgs().get(0));
                }
            } catch (Exception e) {
                if (isWarehouseAvailable) {
                    LOG.warn("backend heartbeat got exception, addr: {}:{}",
                            computeNode.getHost(), computeNode.getHeartbeatPort(), e);
                } else {
                    LOG.debug("backend heartbeat got exception, addr: {}:{}",
                            computeNode.getHost(), computeNode.getHeartbeatPort(), e);
                }
                return new BackendHbResponse(computeNodeId, TStatusCode.UNKNOWN,
                        Strings.isNullOrEmpty(e.getMessage()) ? "got exception" : e.getMessage());
            }
        }
    }

    // frontend heartbeat
    public static class FrontendHeartbeatHandler implements Callable<HeartbeatResponse> {
        private final Frontend fe;
        private final int clusterId;
        private final String token;

        public FrontendHeartbeatHandler(Frontend fe, int clusterId, String token) {
            this.fe = fe;
            this.clusterId = clusterId;
            this.token = token;
        }

        @Override
        public HeartbeatResponse call() {
            if (fe.getHost().equals(GlobalStateMgr.getCurrentState().getNodeMgr().getSelfNode().first)) {
                // heartbeat to self
                if (GlobalStateMgr.getCurrentState().isReady()) {
                    FrontendHbResponse response = new FrontendHbResponse(fe.getNodeName(), Config.query_port,
                            Config.rpc_port, GlobalStateMgr.getCurrentState().getMaxJournalId(),
                            System.currentTimeMillis(), GlobalStateMgr.getCurrentState().getFeStartTime(),
                            Version.STARROCKS_VERSION + "-" + Version.STARROCKS_COMMIT_HASH,
                            JvmStats.getJvmHeapUsedPercent(), MachineInfo.getInstance().getCpuCores(),
                            MachineInfo.getInstance().getMacAddress());
                    response.setRebuildsLakeIndexPayload(true);
                    return response;
                } else {
                    return new FrontendHbResponse(fe.getNodeName(), "not ready");
                }
            }

            String accessibleHostPort = NetUtils.getHostPortInAccessibleFormat(fe.getHost(), Config.http_port);
            String url = "http://" + accessibleHostPort
                    + "/api/bootstrap?cluster_id=" + clusterId + "&token=" + token;
            try {
                String resultStr = Util.getResultForUrl(url, null,
                        Config.heartbeat_timeout_second * 1000, Config.heartbeat_timeout_second * 1000);
                /*
                 * return:
                 * {"replayedJournalId":191224,"queryPort":9131,"rpcPort":9121,"status":"OK","msg":"Success"}
                 * {"replayedJournalId":0,"queryPort":0,"rpcPort":0,"status":"FAILED","msg":"not ready"}
                 */
                BootstrapResult result = BootstrapResult.fromJson(resultStr);
                if (result.getStatus() != ActionStatus.OK) {
                    return new FrontendHbResponse(fe.getNodeName(), result.getMessage());
                } else {
                    FrontendHbResponse response = new FrontendHbResponse(fe.getNodeName(), result.getQueryPort(),
                            result.getRpcPort(), result.getReplayedJournal(), System.currentTimeMillis(),
                            result.getFeStartTime(), result.getFeVersion(), result.getHeapUsedPercent(),
                            result.getCpuCores(), result.getMacAddress());
                    response.setRebuildsLakeIndexPayload(result.rebuildsLakeIndexPayload());
                    return response;
                }
            } catch (Exception e) {
                return new FrontendHbResponse(fe.getNodeName(),
                        Strings.isNullOrEmpty(e.getMessage()) ? "got exception" : e.getMessage());
            }
        }
    }

    // broker heartbeat handler
    public static class BrokerHeartbeatHandler implements Callable<HeartbeatResponse> {
        private String brokerName;
        private FsBroker broker;
        private String clientId;

        public BrokerHeartbeatHandler(String brokerName, FsBroker broker, String clientId) {
            this.brokerName = brokerName;
            this.broker = broker;
            this.clientId = clientId;
        }

        @Override
        public HeartbeatResponse call() {
            try {
                TBrokerPingBrokerRequest request = new TBrokerPingBrokerRequest(TBrokerVersion.VERSION_ONE,
                        clientId);
                TBrokerOperationStatus status = ThriftRPCRequestExecutor.callNoRetry(
                        ThriftConnectionPool.brokerHeartbeatPool,
                        new TNetworkAddress(broker.ip, broker.port),
                        client -> client.ping(request));

                if (status.getStatusCode() != TBrokerOperationStatusCode.OK) {
                    return new BrokerHbResponse(brokerName, broker.ip, broker.port, status.getMessage());
                } else {
                    return new BrokerHbResponse(brokerName, broker.ip, broker.port, System.currentTimeMillis());
                }

            } catch (Exception e) {
                return new BrokerHbResponse(brokerName, broker.ip, broker.port,
                        Strings.isNullOrEmpty(e.getMessage()) ? "got exception" : e.getMessage());
            }
        }
    }

    public void replayHearbeat(HbPackage hbPackage) {
        for (HeartbeatResponse hbResult : hbPackage.getHbResults()) {
            handleHbResponse(hbResult, true);
        }
    }
}
