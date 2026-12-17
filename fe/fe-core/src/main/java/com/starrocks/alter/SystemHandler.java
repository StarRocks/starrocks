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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/alter/SystemHandler.java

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

package com.starrocks.alter;

import com.google.common.base.Preconditions;
import com.starrocks.catalog.BrokerMgr;
import com.starrocks.catalog.CatalogRecycleBin;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Replica;
import com.starrocks.catalog.Replica.ReplicaState;
import com.starrocks.catalog.TabletInvertedIndex;
import com.starrocks.catalog.TabletMeta;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorReport;
import com.starrocks.common.Pair;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.NetUtils;
import com.starrocks.ha.FrontendNodeType;
import com.starrocks.lake.StarOSAgent;
import com.starrocks.qe.ShowResultSet;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.sql.ast.AddBackendClause;
import com.starrocks.sql.ast.AddComputeNodeClause;
import com.starrocks.sql.ast.AddFollowerClause;
import com.starrocks.sql.ast.AddObserverClause;
import com.starrocks.sql.ast.AlterClause;
import com.starrocks.sql.ast.AstVisitorExtendInterface;
import com.starrocks.sql.ast.CancelAlterSystemStmt;
import com.starrocks.sql.ast.CancelStmt;
import com.starrocks.sql.ast.CleanTabletSchedQClause;
import com.starrocks.sql.ast.CreateImageClause;
import com.starrocks.sql.ast.DecommissionBackendClause;
import com.starrocks.sql.ast.DecommissionComputeNodeClause;
import com.starrocks.sql.ast.DropBackendClause;
import com.starrocks.sql.ast.DropComputeNodeClause;
import com.starrocks.sql.ast.DropFollowerClause;
import com.starrocks.sql.ast.DropObserverClause;
import com.starrocks.sql.ast.HostPort;
import com.starrocks.sql.ast.ModifyBackendClause;
import com.starrocks.sql.ast.ModifyBrokerClause;
import com.starrocks.sql.ast.ModifyFrontendAddressClause;
import com.starrocks.sql.ast.TransferLeaderClause;
import com.starrocks.staros.StarMgrServer;
import com.starrocks.system.Backend;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.Frontend;
import com.starrocks.system.SystemInfoService;
import org.apache.commons.lang.NotImplementedException;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/*
 * SystemHandler is for
 * 1. add/drop/decommission backends
 * 2. add/drop frontends
 * 3. add/drop/modify brokers
 */
public class SystemHandler extends AlterHandler {
    private static final Logger LOG = LogManager.getLogger(SystemHandler.class);
    private static final long RECYCLE_BIN_CHECK_INTERVAL = 10 * 60 * 1000L; // 10 min
    private long lastRecycleBinCheckTime = 0L;

    public SystemHandler() {
        super("cluster");
    }

    @Override
    // add synchronized to avoid process 2 or more stmts at same time
    public synchronized ShowResultSet process(List<AlterClause> alterClauses, Database dummyDb,
                                              OlapTable dummyTbl) throws StarRocksException {
        Preconditions.checkArgument(alterClauses.size() == 1);
        AlterClause alterClause = alterClauses.get(0);
        alterClause.accept(SystemHandler.Visitor.getInstance(), null);
        return null;
    }

    protected static class Visitor implements AstVisitorExtendInterface<Void, Void> {
        private static final SystemHandler.Visitor INSTANCE = new SystemHandler.Visitor();

        public static SystemHandler.Visitor getInstance() {
            return INSTANCE;
        }

        @Override
        public Void visitAddFollowerClause(AddFollowerClause clause, Void context) {
            ErrorReport.wrapWithRuntimeException(() -> {
                GlobalStateMgr.getCurrentState().getNodeMgr()
                        .addFrontend(FrontendNodeType.FOLLOWER, clause.getHost(), clause.getPort());
            });
            return null;
        }

        @Override
        public Void visitDropFollowerClause(DropFollowerClause clause, Void context) {
            ErrorReport.wrapWithRuntimeException(() -> {
                GlobalStateMgr.getCurrentState().getNodeMgr()
                        .dropFrontend(FrontendNodeType.FOLLOWER, clause.getHost(), clause.getPort());

            });
            return null;
        }

        @Override
        public Void visitAddObserverClause(AddObserverClause clause, Void context) {
            ErrorReport.wrapWithRuntimeException(() -> {
                GlobalStateMgr.getCurrentState().getNodeMgr()
                        .addFrontend(FrontendNodeType.OBSERVER, clause.getHost(), clause.getPort());
            });
            return null;
        }

        @Override
        public Void visitDropObserverClause(DropObserverClause clause, Void context) {
            ErrorReport.wrapWithRuntimeException(() -> {
                GlobalStateMgr.getCurrentState().getNodeMgr()
                        .dropFrontend(FrontendNodeType.OBSERVER, clause.getHost(), clause.getPort());
            });
            return null;
        }

        @Override
        public Void visitModifyFrontendHostClause(ModifyFrontendAddressClause clause, Void context) {
            ErrorReport.wrapWithRuntimeException(() -> {
                GlobalStateMgr.getCurrentState().getNodeMgr().modifyFrontendHost(clause);
            });
            return null;
        }

        @Override
        public Void visitTransferLeaderClause(TransferLeaderClause clause, Void context) {
            ErrorReport.wrapWithRuntimeException(() -> {
                if (RunMode.isSharedDataMode()) {
                    // Graceful in-place demotion is not supported in shared-data mode (StarMgr writes its
                    // own journal outside the WAL fence); the transfer would succeed but the old leader
                    // would exit and restart instead of demoting in place. Reject up front with the
                    // manual alternative rather than surprise the operator with a process restart.
                    throw new DdlException("ALTER SYSTEM TRANSFER LEADER is not supported in shared-data mode; "
                            + "to transfer leadership, restart the current leader FE to trigger an election");
                }
                // Re-check leadership NOW, after this statement got through process()'s monitor: a
                // concurrent TRANSFER LEADER may have completed while this one queued on the lock, and
                // this FE may already be a follower. Unlike other DDL (whose journal write the WAL gate
                // rejects after demotion), this clause never writes the journal - without this check it
                // would drive ANOTHER transfer through the JE admin from a non-leader node.
                if (!GlobalStateMgr.getCurrentState().isLeader()) {
                    throw new DdlException("this FE is no longer the leader (a leader transfer may have just"
                            + " completed); connect to the current leader and retry");
                }
                String host = clause.getHost();
                int port = clause.getPort();
                Frontend target = null;
                for (Frontend fe : GlobalStateMgr.getCurrentState().getNodeMgr().getFrontends(null)) {
                    // NetUtils.isSameIP instead of bare equals so non-canonical IP text still matches
                    // (e.g. IPv6 "::1" vs "0:0:0:0:0:0:0:1"), consistent with DROP FOLLOWER's lookup.
                    if (NetUtils.isSameIP(fe.getHost(), host) && fe.getEditLogPort() == port) {
                        target = fe;
                        break;
                    }
                }
                if (target == null) {
                    throw new DdlException("frontend [" + host + ":" + port + "] not found");
                }
                if (target.getRole() != FrontendNodeType.FOLLOWER) {
                    throw new DdlException("can only transfer leader to a FOLLOWER frontend, but ["
                            + host + ":" + port + "] is " + target.getRole());
                }
                if (!target.isAlive()) {
                    throw new DdlException("target frontend [" + host + ":" + port + "] is not alive");
                }
                String leaderNodeName = GlobalStateMgr.getCurrentState().getHaProtocol().getLeaderNodeName();
                if (target.getNodeName().equals(leaderNodeName)) {
                    throw new DdlException("frontend [" + host + ":" + port + "] is already the leader");
                }
                // Catch-up window for the target replica before the transfer aborts. This statement is
                // forwarded to and runs on the current leader, so the transfer triggers the leader's
                // in-place safe demotion.
                final int catchUpTimeoutMs = 30000;
                GlobalStateMgr.getCurrentState().getHaProtocol()
                        .transferToLeader(target.getNodeName(), catchUpTimeoutMs, clause.isForce());
            });
            return null;
        }

        @Override
        public Void visitAddBackendClause(AddBackendClause clause, Void context) {
            ErrorReport.wrapWithRuntimeException(() -> {
                GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().addBackends(clause);
            });
            return null;
        }

        @Override
        public Void visitDropBackendClause(DropBackendClause clause, Void context) {
            ErrorReport.wrapWithRuntimeException(() -> {
                GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().dropBackends(clause);
            });
            return null;
        }

        @Override
        public Void visitModifyBackendClause(ModifyBackendClause clause, Void context) {
            ErrorReport.wrapWithRuntimeException(() -> {
                GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().modifyBackend(clause);
            });
            return null;
        }

        @Override
        public Void visitDecommissionBackendClause(DecommissionBackendClause clause, Void context) {
            ErrorReport.wrapWithRuntimeException(() -> {
                GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().decommissionBackend(clause);
            });
            return null;
        }

        @Override
        public Void visitModifyBrokerClause(ModifyBrokerClause clause, Void context) {
            ErrorReport.wrapWithRuntimeException(() -> {
                BrokerMgr brokerMgr = GlobalStateMgr.getCurrentState().getBrokerMgr();
                switch (clause.getOp()) {
                    case OP_ADD:
                        brokerMgr.addBrokers(clause.getBrokerName(), convertHostPortsToPairs(clause.getHostPortPairs()));
                        break;
                    case OP_DROP:
                        brokerMgr.dropBrokers(clause.getBrokerName(), convertHostPortsToPairs(clause.getHostPortPairs()));
                        break;
                    case OP_DROP_ALL:
                        brokerMgr.dropAllBroker(clause.getBrokerName());
                        break;
                    default:
                        break;
                }
            });
            return null;
        }

        @Override
        public Void visitAddComputeNodeClause(AddComputeNodeClause clause, Void context) {
            ErrorReport.wrapWithRuntimeException(() -> {
                GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().addComputeNodes(clause);
            });
            return null;
        }

        @Override
        public Void visitDropComputeNodeClause(DropComputeNodeClause clause, Void context) {
            ErrorReport.wrapWithRuntimeException(() -> {
                GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().dropComputeNodes(clause);
            });
            return null;
        }

        @Override
        public Void visitDecommissionComputeNodeClause(DecommissionComputeNodeClause clause, Void context) {
            ErrorReport.wrapWithRuntimeException(() -> {
                GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().decommissionComputeNodes(clause);
            });
            return null;
        }

        @Override
        public Void visitCreateImageClause(CreateImageClause clause, Void context) {
            ErrorReport.wrapWithRuntimeException(() -> {
                GlobalStateMgr.getCurrentState().triggerNewImage();
                if (RunMode.isSharedDataMode()) {
                    StarMgrServer.getCurrentState().triggerNewImage();
                }
            });
            return null;
        }

        @Override
        public Void visitCleanTabletSchedQClause(CleanTabletSchedQClause clause, Void context) {
            ErrorReport.wrapWithRuntimeException(() -> {
                GlobalStateMgr.getCurrentState().getTabletScheduler().forceCleanSchedQ();
            });
            return null;
        }
    }

    @Override
    protected void runAfterLeaseValid() {
        super.runAfterLeaseValid();

        if (RunMode.isSharedDataMode()) {
            // A decommissioned node of a shared-data cluster is never dropped here: it may still be running loads
            // and background tasks, and only the operator knows when it can go.
            syncWorkerDecommission();
            return;
        }

        // check all decommissioned backends, if there is no tablet on that backend, drop it.
        SystemInfoService systemInfoService = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        // check if decommission is finished
        for (Long beId : systemInfoService.getBackendIds(false)) {
            Backend backend = systemInfoService.getBackend(beId);
            if (backend == null || !backend.isDecommissioned()) {
                continue;
            }

            List<Long> backendTabletIds = invertedIndex.getTabletIdsByBackendId(beId);
            if (canDropBackend(backendTabletIds)) {
                if (Config.drop_backend_after_decommission) {
                    try {
                        systemInfoService.dropBackend(beId);
                        if (backendTabletIds.isEmpty()) {
                            LOG.info("no tablet on decommission backend {}, drop it", beId);
                        } else {
                            LOG.info("force drop decommission backend {}, the tablets on it are all in recycle bin", beId);
                        }
                    } catch (DdlException e) {
                        // does not matter, maybe backend not exists
                        LOG.info("backend {} drop failed after decommission {}", beId, e.getMessage());
                    }
                }
            } else {
                LOG.info("backend {} lefts {} replicas to decommission(show up to 20): {}", beId,
                        backendTabletIds.size(),
                        backendTabletIds.stream().limit(20).collect(Collectors.toList()));
            }
        }
    }

    /**
     * Sets the draining mark on the StarMgr worker of every decommissioned node that does not carry it: the call
     * made by the statement failed, the node had no worker yet, or its worker was replaced since.
     *
     * The FE does not keep the TO and EXCLUDE nodes of DECOMMISSION COMPUTE NODE, so a worker marked here is drained
     * to any node of its group. A statement that gives them does not rely on this round: it fails if it cannot set
     * them on the worker.
     *
     * Synchronized like process() and cancel(): CANCEL DECOMMISSION clears the worker mark before the node's, and a
     * round that ran between the two would set the worker mark again on a node that is then no longer decommissioned.
     */
    protected synchronized void syncWorkerDecommission() {
        SystemInfoService systemInfoService = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
        StarOSAgent starOSAgent = GlobalStateMgr.getCurrentState().getStarOSAgent();
        List<ComputeNode> marked = systemInfoService.backendAndComputeNodeStream()
                .filter(node -> node.isDecommissioned() && node.getStarletPort() != 0)
                .collect(Collectors.toList());
        for (ComputeNode node : marked) {
            String workerAddr = NetUtils.getHostPortInAccessibleFormat(node.getHost(), node.getStarletPort());
            try {
                Boolean draining = starOSAgent.isWorkerDraining(workerAddr);
                if (draining != null && !draining) {
                    systemInfoService.syncWorkerDecommission(node);
                    LOG.info("marked the worker {} of decommissioned node {} as draining", workerAddr, node.getId());
                }
            } catch (Exception e) {
                // Any failure, so that one node does not keep the round from reaching the others.
                LOG.warn("failed to mark the worker {} of decommissioned node {} as draining: {}", workerAddr,
                        node.getId(), e.getMessage());
            }
        }
    }

    /**
     * If the following conditions are met, it can be forced to drop the backend
     * 1. All the tablets are in recycle bin.
     * 2. All the replication number of tablets is bigger than the retained backend number
     *    (which means there is no backend to migrate, so decommission is blocked),
     *    and at least one healthy replica on retained backend.
     * 3. There are at least 1 available backend.
     */
    protected boolean canDropBackend(List<Long> backendTabletIds) {
        if (backendTabletIds.isEmpty()) {
            return true;
        }

        // There is only on replica for shared data mode, so tablets can be migrated to other backends.
        if (RunMode.isSharedDataMode()) {
            return false;
        }

        if (lastRecycleBinCheckTime + RECYCLE_BIN_CHECK_INTERVAL > System.currentTimeMillis()) {
            return false;
        }
        lastRecycleBinCheckTime = System.currentTimeMillis();

        SystemInfoService systemInfoService = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
        int availableBECnt =  systemInfoService.getAvailableBackends().size();
        if (availableBECnt < 1) {
            return false;
        }

        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        CatalogRecycleBin recycleBin = GlobalStateMgr.getCurrentState().getRecycleBin();
        List<Backend> retainedBackends = systemInfoService.getRetainedBackends();
        int retainedHostCnt = (int) retainedBackends.stream().map(Backend::getHost).distinct().count();
        Set<Long> retainedBackendIds = retainedBackends.stream().map(Backend::getId).collect(Collectors.toSet());
        for (Long tabletId : backendTabletIds) {
            TabletMeta tabletMeta = invertedIndex.getTabletMeta(tabletId);
            if (tabletMeta == null) {
                continue;
            }

            if (!recycleBin.isTabletInRecycleBin(tabletMeta)) {
                return false;
            }

            List<Replica> replicas = invertedIndex.getReplicasByTabletId(tabletId);
            if (replicas.isEmpty()) {
                continue;
            }
            // It means the replica can be migrated to retained backends.
            if (replicas.size() <= retainedHostCnt) {
                return false;
            }

            // Make sure there is at least one normal replica on retained backends.
            boolean hasNormalReplica = false;
            for (Replica replica : replicas) {
                if (replica.getState() == ReplicaState.NORMAL && retainedBackendIds.contains(replica.getBackendId())) {
                    hasNormalReplica = true;
                    break;
                }
            }
            if (!hasNormalReplica) {
                return false;
            }
        }

        return true;
    }

    @Override
    public synchronized void cancel(CancelStmt stmt) throws DdlException {
        CancelAlterSystemStmt cancelAlterSystemStmt = (CancelAlterSystemStmt) stmt;
        ErrorReport.wrapWithRuntimeException(() -> GlobalStateMgr.getCurrentState().getNodeMgr()
                .getClusterInfo().cancelDecommissionBackend(cancelAlterSystemStmt));
    }

    @Override
    public List<List<Comparable>> getAlterJobInfosByDb(Database db) {
        throw new NotImplementedException();
    }

    private static Collection<Pair<String, Integer>> convertHostPortsToPairs(Collection<HostPort> hostPorts) {
        return hostPorts.stream()
                .map(hostPort -> new Pair<>(hostPort.getHost(), hostPort.getPort()))
                .collect(java.util.stream.Collectors.toList());
    }
}
