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

package com.starrocks.system;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Objects;
import com.google.gson.annotations.SerializedName;
import com.starrocks.alter.DecommissionType;
import com.starrocks.catalog.ResourceGroup;
import com.starrocks.common.Config;
import com.starrocks.common.Pair;
import com.starrocks.common.io.Writable;
import com.starrocks.common.util.DnsCache;
import com.starrocks.datacache.DataCacheMetrics;
import com.starrocks.persist.gson.GsonPostProcessable;
import com.starrocks.persist.image.ProtoEnums;
import com.starrocks.persist.proto.ComputeNodeCorePB;
import com.starrocks.persist.proto.ComputeNodePB;
import com.starrocks.qe.CoordinatorMonitor;
import com.starrocks.qe.GlobalVariable;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LeaderLease;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TResourceGroupUsage;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.thrift.TUniqueId;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

/**
 * This class extends the primary identifier of a compute node with computing capabilities
 * and no storage capacity。
 */
public class ComputeNode implements IComputable, Writable, GsonPostProcessable {
    private static final Logger LOG = LogManager.getLogger(ComputeNode.class);

    @SerializedName("id")
    private long id;
    @SerializedName("host")
    private String host;
    @SerializedName("version")
    private String version;

    @SerializedName("heartbeatPort")
    private int heartbeatPort; // heartbeat
    @SerializedName("bePort")
    private volatile int bePort; // be
    @SerializedName("httpPort")
    private volatile int httpPort; // web service
    @SerializedName("beRpcPort")
    private volatile int beRpcPort; // be rpc port
    @SerializedName("brpcPort")
    private volatile int brpcPort = -1;
    @SerializedName("arrowFlightPort")
    private volatile int arrowFlightPort; // be arrow port

    @SerializedName("cpuCores")
    private volatile int cpuCores = 0; // Cpu cores of node
    @SerializedName("mlb")
    private volatile long memLimitBytes = 0;

    @SerializedName("lastUpdateMs")
    private volatile long lastUpdateMs;
    @SerializedName("lastStartTime")
    private volatile long lastStartTime;
    @SerializedName("isAlive")
    private AtomicBoolean isAlive;

    @SerializedName("isDecommissioned")
    private final AtomicBoolean isDecommissioned;
    @SerializedName("decommissionType")
    private volatile int decommissionType;

    // to index the state in some cluster
    @SerializedName("backendState")
    private volatile int backendState;

    @SerializedName("heartbeatErrMsg")
    private String heartbeatErrMsg = "";

    @SerializedName("lastMissingHeartbeatTime")
    private long lastMissingHeartbeatTime = -1;

    @SerializedName("heartbeatRetryTimes")
    private int heartbeatRetryTimes = 0;

    // port of starlet on BE
    @SerializedName("starletPort")
    private volatile int starletPort = 0;

    @SerializedName("lastWriteFail")
    private volatile boolean lastWriteFail = false;

    @SerializedName("workerGroupId")
    private long workerGroupId = 0;

    @SerializedName("warehouseId")
    private long warehouseId = WarehouseManager.DEFAULT_WAREHOUSE_ID;
    // Indicate there is whether storage_path or not with CN node
    // It must be true for Backend
    @SerializedName("isSetStoragePath")
    private volatile boolean isSetStoragePath = false;

    // Whether the node can consume Kafka scan ranges of routine load rounds, from its last successful heartbeat. Not
    // persisted: until the first heartbeat after a restart, the rounds that would use the node run in the classic way.
    // Unlike the lake fast path below, a failed heartbeat keeps it, or every heartbeat that fails once would send the
    // next round back to the classic way. That leaves a short window: a node that exits abnormally and is back on an
    // older version before its next successful heartbeat fails the rounds planned on it meanwhile, which abort and are
    // retried after a backoff, in the classic way once that heartbeat arrives, and does not commit the consumer group
    // offsets sent to it, which only the lag the group shows depends on; no data is lost.
    private volatile boolean kafkaScanRangeSupported = false;

    // Whether the node reported in its last heartbeat that it handles the lake ADD/DROP INDEX fast path.
    // Persisted for admission checks, but dispatch still requires a live heartbeat of the current leader session.
    @SerializedName("supportLakeIndexFastPath")
    private volatile boolean supportLakeIndexFastPath = false;

    // Only a live heartbeat can certify the capability in a leader session. Images and replayed heartbeat
    // timestamps belong to another FE's wall clock and must never certify the current leader's session.
    // A failed heartbeat withdraws it: the node may come back on another binary, and only its next successful
    // heartbeat says which.
    private transient volatile LeaderLease lakeIndexFastPathHeartbeatLease = LeaderLease.INVALID;

    // The process uid of the node's last live heartbeat answer, kept by the leader to notice a restart. Runtime only,
    // like the process uid of the transactions it began.
    private transient volatile TUniqueId processUid;

    // Tracking the heartbeat status, CONNECTING/ALIVE/SHUTDOWN/DISCONNECTED
    @SerializedName("status")
    private Status status;

    private volatile DataCacheMetrics dataCacheMetrics = null;

    private volatile int numRunningQueries = 0;
    private volatile long memUsedBytes = 0;
    private volatile int cpuUsedPermille = 0;
    private volatile long lastUpdateResourceUsageMs = 0;
    private final AtomicReference<Map<Long, ResourceGroupUsage>> groupIdToUsage = new AtomicReference<>(new HashMap<>());

    /**
     * Other similar status might be confusing with this one.
     * - HeartbeatResponse.HbStatus: {OK, BAD}
     * - HeartbeatResponse.AliveStatus: {ALIVE, NOT_ALIVE}
     * - Backend.BackendState: {using, offline, free}
     * NOTE: The status will be serialized along with the ComputeNode object,
     * so be cautious changing the enum name.
     */
    public enum Status {
        CONNECTING,         // New added node, no heartbeat probing yet
        OK,                 // Heartbeat OK
        SHUTDOWN,           // Heartbeat response code indicating shutdown in progress
        DISCONNECTED,       // Heartbeat failed consecutively for `n` times
    }

    public ComputeNode() {
        this.host = "";
        this.version = "";
        this.lastUpdateMs = 0;
        this.lastStartTime = 0;
        this.isAlive = new AtomicBoolean();
        this.isDecommissioned = new AtomicBoolean(false);

        this.bePort = 0;
        this.httpPort = 0;
        this.beRpcPort = 0;
        this.arrowFlightPort = -1;

        this.backendState = Backend.BackendState.free.ordinal();

        this.decommissionType = DecommissionType.SystemDecommission.ordinal();
        this.status = Status.CONNECTING;
    }

    public ComputeNode(long id, String host, int heartbeatPort) {
        this.id = id;
        this.host = host;
        this.version = "";
        this.heartbeatPort = heartbeatPort;
        this.bePort = -1;
        this.httpPort = -1;
        this.beRpcPort = -1;
        this.arrowFlightPort = -1;
        this.lastUpdateMs = -1L;
        this.lastStartTime = -1L;

        this.isAlive = new AtomicBoolean(false);
        this.isDecommissioned = new AtomicBoolean(false);

        this.backendState = Backend.BackendState.free.ordinal();
        this.decommissionType = DecommissionType.SystemDecommission.ordinal();
        this.status = Status.CONNECTING;
    }

    public void setLastWriteFail(boolean lastWriteFail) {
        this.lastWriteFail = lastWriteFail;
    }

    public boolean getLastWriteFail() {
        return this.lastWriteFail;
    }

    public int getStarletPort() {
        return starletPort;
    }

    // for test only
    public void setStarletPort(int starletPort) {
        this.starletPort = starletPort;
    }

    public boolean isSetStoragePath() {
        return isSetStoragePath;
    }

    // for test only
    public void setIsStoragePath(boolean isSetStoragePath) {
        this.isSetStoragePath = isSetStoragePath;
    }

    public boolean isKafkaScanRangeSupported() {
        return kafkaScanRangeSupported;
    }

    // for test only
    public void setKafkaScanRangeSupported(boolean kafkaScanRangeSupported) {
        this.kafkaScanRangeSupported = kafkaScanRangeSupported;
    }

    public boolean isSupportLakeIndexFastPath() {
        return supportLakeIndexFastPath;
    }

    public boolean hasLakeIndexFastPathHeartbeat(LeaderLease leaderLease) {
        return leaderLease != null && leaderLease.isValid() && leaderLease.equals(lakeIndexFastPathHeartbeatLease);
    }

    // for test only
    public void setSupportLakeIndexFastPath(boolean supportLakeIndexFastPath) {
        this.supportLakeIndexFastPath = supportLakeIndexFastPath;
    }

    public long getId() {
        return id;
    }

    public String getHost() {
        return host;
    }

    // The result will be in the IP string format.
    public String getIP() {
        return DnsCache.tryLookup(host);
    }

    public String getVersion() {
        return version;
    }

    public int getBePort() {
        return bePort;
    }

    public int getHeartbeatPort() {
        return heartbeatPort;
    }

    public int getHttpPort() {
        return httpPort;
    }

    public int getBeRpcPort() {
        return beRpcPort;
    }

    public int getBrpcPort() {
        return brpcPort;
    }

    public int getArrowFlightPort() {
        return arrowFlightPort;
    }

    public void setArrowFlightPort(int arrowFlightPort) {
        this.arrowFlightPort = arrowFlightPort;
    }

    public TNetworkAddress getAddress() {
        return new TNetworkAddress(host, bePort);
    }

    public TNetworkAddress getBrpcAddress() {
        return new TNetworkAddress(host, brpcPort);
    }

    public TNetworkAddress getBrpcIpAddress() {
        return new TNetworkAddress(getIP(), brpcPort);
    }

    public TNetworkAddress getHttpAddress() {
        return new TNetworkAddress(host, httpPort);
    }

    public String getHeartbeatErrMsg() {
        return heartbeatErrMsg;
    }

    public long getWorkerGroupId() {
        return workerGroupId;
    }

    public void setWorkerGroupId(long workerGroupId) {
        this.workerGroupId = workerGroupId;
    }

    public void setWarehouseId(long warehouseId) {
        this.warehouseId = warehouseId;
    }

    public long getWarehouseId() {
        return warehouseId;
    }

    // For TEST ONLY
    @VisibleForTesting
    public void updateOnce(int bePort, int httpPort, int beRpcPort) {
        if (this.bePort != bePort) {
            this.bePort = bePort;
        }

        if (this.httpPort != httpPort) {
            this.httpPort = httpPort;
        }

        if (this.beRpcPort != beRpcPort) {
            this.beRpcPort = beRpcPort;
        }

        long currentTime = System.currentTimeMillis();
        this.lastUpdateMs = currentTime;
        if (!isAlive()) {
            this.lastStartTime = currentTime;
            LOG.info("{} is alive,", this.toString());
        }
        setAlive(true);
        heartbeatErrMsg = "";
    }

    public boolean setDecommissioned(boolean isDecommissioned) {
        if (this.isDecommissioned.compareAndSet(!isDecommissioned, isDecommissioned)) {
            LOG.warn("{} set decommission: {}", this.toString(), isDecommissioned);
            return true;
        }
        return false;
    }

    public void setId(long id) {
        this.id = id;
    }

    public void setHost(String host) {
        this.host = host;
    }

    public void setBackendState(Backend.BackendState state) {
        this.backendState = state.ordinal();
    }

    protected void setHeartbeatPort(int heartbeatPort) {
        this.heartbeatPort = heartbeatPort;
    }

    /**
     * Set liveness and adjust the Internal status accordingly
     * |    Status    |  IsAlive |
     * |  CONNECTING  |   false  |
     * |     OK       |   true   |
     * |  SHUTDOWN    |   false  |
     * | DISCONNECTED |   false  |
     */
    public boolean setAlive(boolean isAlive) {
        boolean success = this.isAlive.compareAndSet(!isAlive, isAlive);
        if (success) {
            if (isAlive) {
                // force reset the status to OK under no condition
                this.status = Status.OK;
            } else {
                if (this.status == Status.OK) {
                    // force set to disconnected if target status is not alive but current status is OK
                    this.status = Status.DISCONNECTED;
                }
            }
        }
        return success;
    }

    public void setBePort(int agentPort) {
        this.bePort = agentPort;
    }

    public void setHttpPort(int httpPort) {
        this.httpPort = httpPort;
    }

    public void setBeRpcPort(int beRpcPort) {
        this.beRpcPort = beRpcPort;
    }

    public void setBrpcPort(int brpcPort) {
        this.brpcPort = brpcPort;
    }

    public long getLastUpdateMs() {
        return this.lastUpdateMs;
    }

    public void setLastUpdateMs(long currentTime) {
        this.lastUpdateMs = currentTime;
    }

    public TUniqueId getProcessUid() {
        return processUid;
    }

    public void setProcessUid(TUniqueId processUid) {
        this.processUid = processUid;
    }

    public long getLastStartTime() {
        return this.lastStartTime;
    }

    public void setLastStartTime(long currentTime) {
        this.lastStartTime = currentTime;
    }

    public long getLastMissingHeartbeatTime() {
        return lastMissingHeartbeatTime;
    }

    @VisibleForTesting
    public void setLastMissingHeartbeatTime(long lastMissingHeartbeatTime) {
        this.lastMissingHeartbeatTime = lastMissingHeartbeatTime;
    }

    public boolean isAlive() {
        return this.isAlive.get();
    }

    public boolean isDecommissioned() {
        return this.isDecommissioned.get();
    }

    public boolean isAvailable() {
        return this.status == Status.OK && !this.isDecommissioned.get();
    }

    public int getNumRunningQueries() {
        return numRunningQueries;
    }

    public long getMemUsedBytes() {
        return memUsedBytes;
    }

    public long getMemLimitBytes() {
        return memLimitBytes;
    }

    public double getMemUsedPct() {
        if (0 == memLimitBytes) {
            return 0;
        }
        return ((double) memUsedBytes) / memLimitBytes;
    }

    public int getCpuUsedPermille() {
        return cpuUsedPermille;
    }

    public void updateResourceUsage(int numRunningQueries, long memUsedBytes, int cpuUsedPermille) {
        this.numRunningQueries = numRunningQueries;
        // memLimitBytes is set by heartbeats instead of reports.
        this.memUsedBytes = memUsedBytes;
        this.cpuUsedPermille = cpuUsedPermille;
        this.lastUpdateResourceUsageMs = System.currentTimeMillis();
    }

    public void updateDataCacheMetrics(DataCacheMetrics dataCacheMetrics) {
        this.dataCacheMetrics = dataCacheMetrics;
    }

    public void updateResourceGroupUsage(List<Pair<ResourceGroup, TResourceGroupUsage>> groupAndUsages) {
        Map<Long, ResourceGroupUsage> newGroupIdToUsage = groupAndUsages.stream().collect(Collectors.toMap(
                groupAndUsage -> groupAndUsage.first.getId(),
                groupAndUsage -> ResourceGroupUsage.fromThrift(groupAndUsage.second, groupAndUsage.first)
        ));
        groupIdToUsage.set(newGroupIdToUsage);
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(id);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof ComputeNode)) {
            return false;
        }

        ComputeNode computeNode = (ComputeNode) obj;

        return (id == computeNode.id) && (host.equals(computeNode.host)) && (heartbeatPort == computeNode.heartbeatPort)
                && (bePort == computeNode.bePort) && (isAlive.get() == computeNode.isAlive.get());
    }

    @Override
    public String toString() {
        return "ComputeNode [id=" + id + ", host=" + host + ", heartbeatPort=" + heartbeatPort + ", alive=" +
                isAlive.get() + ", status=" + status + "]";
    }

    public Backend.BackendState getBackendState() {
        switch (backendState) {
            case 0:
                return Backend.BackendState.using;
            case 1:
                return Backend.BackendState.offline;
            default:
                return Backend.BackendState.free;
        }
    }

    public void setDecommissionType(DecommissionType type) {
        decommissionType = type.ordinal();
    }

    public void setVersion(String version) {
        this.version = version;
    }

    public AtomicBoolean getIsAlive() {
        return isAlive;
    }

    public void setDecommissionType(int decommissionType) {
        this.decommissionType = decommissionType;
    }

    public void setBackendState(int backendState) {
        this.backendState = backendState;
    }

    public DecommissionType getDecommissionType() {
        if (decommissionType == DecommissionType.ClusterDecommission.ordinal()) {
            return DecommissionType.ClusterDecommission;
        }
        return DecommissionType.SystemDecommission;
    }

    public int getCpuCores() {
        return cpuCores;
    }

    @VisibleForTesting
    public void setCpuCores(int cpuCores) {
        this.cpuCores = cpuCores;
    }

    @VisibleForTesting
    public void setMemLimitBytes(long memLimitBytes) {
        this.memLimitBytes = memLimitBytes;
    }

    /**
     * handle Compute node's heartbeat response.
     * return true if any port changed, or alive state is changed.
     */
    public boolean handleHbResponse(BackendHbResponse hbResponse, boolean isReplay) {
        boolean isChanged = false;
        boolean changedToShutdown = false;
        boolean becomeDead = false;
        // the node restarted or came back, possibly with a new IP
        boolean mayHaveNewAddress = false;
        int oldHeartbeatRetryTimes = this.heartbeatRetryTimes;
        if (hbResponse.getStatus() == HeartbeatResponse.HbStatus.OK) {
            if (this.version == null) {
                return false;
            }
            if (!this.version.equals(hbResponse.getVersion())) {
                isChanged = true;
                this.version = hbResponse.getVersion();
            }

            if (this.bePort != hbResponse.getBePort()) {
                isChanged = true;
                this.bePort = hbResponse.getBePort();
            }

            if (this.httpPort != hbResponse.getHttpPort()) {
                isChanged = true;
                this.httpPort = hbResponse.getHttpPort();
            }

            if (this.brpcPort != hbResponse.getBrpcPort()) {
                isChanged = true;
                this.brpcPort = hbResponse.getBrpcPort();
            }

            if (RunMode.isSharedDataMode() && this.starletPort != hbResponse.getStarletPort()) {
                isChanged = true;
                this.starletPort = hbResponse.getStarletPort();
            }

            if (this.arrowFlightPort != hbResponse.getArrowFlightPort()) {
                isChanged = true;
                this.arrowFlightPort = hbResponse.getArrowFlightPort();
            }

            if (RunMode.isSharedDataMode() && this.isSetStoragePath != hbResponse.isSetStoragePath()) {
                isChanged = true;
                this.isSetStoragePath = hbResponse.isSetStoragePath();
            }
            // runtime only, so a change needs no journal
            this.kafkaScanRangeSupported = hbResponse.isKafkaScanRangeSupported();

            if (this.supportLakeIndexFastPath != hbResponse.isSupportLakeIndexFastPath()) {
                isChanged = true;
                this.supportLakeIndexFastPath = hbResponse.isSupportLakeIndexFastPath();
            }
            if (!isReplay) {
                // Publish the session after the flag so a reader that observes this lease sees its capability.
                this.lakeIndexFastPathHeartbeatLease = GlobalStateMgr.getCurrentState().captureLeaderLease();
            }

            this.lastUpdateMs = hbResponse.getHbTime();
            // NOTE: remove the compatibility where the reboot time is not set.
            // The RebootTime must be set in the heartbeat response if the backend version is >= 2.4.
            if (hbResponse.getRebootTime() > this.lastStartTime) {
                this.lastStartTime = hbResponse.getRebootTime();
                isChanged = true;
                // reboot time change means the BE has been restarted
                // but alive state may be not changed since the BE may be restarted in a short time
                // we need notify coordinator to cancel query
                becomeDead = true;
                mayHaveNewAddress = true;
            }

            if (!isAlive.get()) {
                isChanged = true;
                LOG.info("{} is alive, last start time: {}, hbTime: {}", this.toString(), this.lastStartTime,
                        hbResponse.getHbTime());
                setAlive(true);
                mayHaveNewAddress = true;
            }

            if (this.cpuCores != hbResponse.getCpuCores()) {
                isChanged = true;
                this.cpuCores = hbResponse.getCpuCores();

                // BackendCoreStat is a global state, checkpoint should not modify it.
                if (!GlobalStateMgr.isCheckpointThread()) {
                    BackendResourceStat.getInstance()
                            .setNumCoresOfBe(warehouseId, hbResponse.getBeId(), hbResponse.getCpuCores());
                }
            }

            if (this.memLimitBytes != hbResponse.getMemLimitBytes()) {
                isChanged = true;
                this.memLimitBytes = hbResponse.getMemLimitBytes();

                // BackendCoreStat is a global state, checkpoint should not modify it.
                if (!GlobalStateMgr.isCheckpointThread()) {
                    BackendResourceStat.getInstance()
                            .setMemLimitBytesOfBe(warehouseId, hbResponse.getBeId(), hbResponse.getMemLimitBytes());
                }
            }

            heartbeatErrMsg = "";
            this.heartbeatRetryTimes = 0;
        } else {
            if (!isReplay) {
                // The node may be down, restarting or shutting down. It is not marked dead until several heartbeats
                // fail, so without this a node restarted on an older binary within that time would still pass for
                // a node with the fast path until its next successful heartbeat.
                this.lakeIndexFastPathHeartbeatLease = LeaderLease.INVALID;
            }
            boolean isShutdown = (hbResponse.getStatusCode() == TStatusCode.SHUTDOWN);
            String deadMessage = "";
            boolean needSetAlive = false;
            if (isShutdown) {
                heartbeatRetryTimes = 0;
                lastUpdateMs = hbResponse.getHbTime();
                deadMessage = "the target node is in shutting down";
                needSetAlive = true;
            } else {
                this.heartbeatRetryTimes++;
                if (this.heartbeatRetryTimes > Config.heartbeat_retry_times) {
                    deadMessage = "exceed heartbeatRetryTimes";
                    needSetAlive = true;
                    lastMissingHeartbeatTime = System.currentTimeMillis();
                }
            }

            if (needSetAlive) {
                if (isAlive.compareAndSet(true, false)) {
                    LOG.info("{} is dead due to {}", this, deadMessage);
                }
                heartbeatErrMsg = hbResponse.getMsg() == null ? "Unknown error" : hbResponse.getMsg();
                Status targetStatus = isShutdown ? Status.SHUTDOWN : Status.DISCONNECTED;
                if (status != targetStatus) {
                    status = targetStatus;
                    switch (targetStatus) {
                        case SHUTDOWN:
                            changedToShutdown = true;
                            break;
                        case DISCONNECTED:
                            becomeDead = true;
                            break;
                    }
                }
            }
            // When the master receives an error heartbeat info which status not ok, 
            // this heartbeat info also need to be synced to follower.
            // Since the failed heartbeat info also modifies fe's memory, (this.heartbeatRetryTimes++;)
            // if this heartbeat is not synchronized to the follower, 
            // that will cause the Follower and leader’s memory to be inconsistent
            isChanged = true;
        }
        if (!isReplay) {
            hbResponse.aliveStatus = isAlive.get() ?
                    HeartbeatResponse.AliveStatus.ALIVE : HeartbeatResponse.AliveStatus.NOT_ALIVE;
        } else {
            if (hbResponse.aliveStatus != null) {
                // Override the aliveStatus detected by the counter `heartbeatRetryTimes`, in two cases
                // 1. the follower has a different `heartbeatRetryTimes` value compared to the Leader, the follower
                //    must follow the leader's aliveStatus decision.
                // 2. editLog replay in leader FE's startup, where the value of `heartbeatRetryTimes` is changed.
                boolean newIsAlive = hbResponse.aliveStatus == HeartbeatResponse.AliveStatus.ALIVE;
                if (setAlive(newIsAlive)) {
                    LOG.info("{} alive status is changed to {}", this, newIsAlive);
                    mayHaveNewAddress |= newIsAlive;
                }
            }
        }

        if (!GlobalStateMgr.isCheckpointThread()) {
            if (changedToShutdown) {
                // only notify the resource usage changed when the node turns to SHUTDOWN status
                // Don't add it to CoordinatorMonitor, otherwise FE will proactively cancel queries
                // where the node is still trying to complete.
                GlobalStateMgr.getCurrentState().getResourceUsageMonitor().notifyBackendDead();
            }
            if (becomeDead) {
                // the node is firmly dead.
                CoordinatorMonitor.getInstance().addDeadBackend(id);
            }
            if (mayHaveNewAddress) {
                if (!isReplay) {
                    // The leader's heartbeat has just reached the node by its hostname, so the JVM DNS cache holds
                    // its current IP. Resolve the hostname again now instead of handing out the old IP for up to one
                    // more TTL.
                    DnsCache.invalidate(host);
                } else {
                    // A follower's JVM DNS cache may still hold the old IP, and resolving now would keep that for
                    // another TTL. But an entry older than the TTL, e.g. one not refreshed while the node was down,
                    // comes from a JVM DNS cache entry that has expired as well: start its refresh now, so the
                    // first request that uses the node gets the result rather than the old IP.
                    DnsCache.refreshIfDue(host);
                }
            }
        }
        // If heartbeatRetryTimes is changed, replicate this HbResponse to followers as well.
        return isChanged || oldHeartbeatRetryTimes != this.heartbeatRetryTimes;
    }

    public Optional<DataCacheMetrics> getDataCacheMetrics() {
        return Optional.ofNullable(dataCacheMetrics);
    }

    public boolean isResourceUsageFresh() {
        if (!isAvailable()) {
            return false;
        }

        long currentMs = System.currentTimeMillis();
        // The resource usage is not fresh enough to decide whether it is overloaded.
        return currentMs - lastUpdateResourceUsageMs <= GlobalVariable.getQueryQueueResourceUsageIntervalMs();
    }

    public boolean isResourceOverloaded() {
        if (!isResourceUsageFresh()) {
            return false;
        }

        if (GlobalVariable.isQueryQueueCpuUsedPermilleLimitEffective() &&
                cpuUsedPermille >= GlobalVariable.getQueryQueueCpuUsedPermilleLimit()) {
            return true;
        }

        return GlobalVariable.isQueryQueueMemUsedPctLimitEffective() &&
                getMemUsedPct() >= GlobalVariable.getQueryQueueMemUsedPctLimit();
    }

    public Collection<ResourceGroupUsage> getResourceGroupUsages() {
        return groupIdToUsage.get().values();
    }

    public boolean isResourceGroupOverloaded(long groupId) {
        if (!isResourceUsageFresh()) {
            return false;
        }

        Map<Long, ResourceGroupUsage> currGroupIdToUsage = groupIdToUsage.get();

        if (!currGroupIdToUsage.containsKey(groupId)) {
            return false;
        }

        ResourceGroupUsage usage = currGroupIdToUsage.get(groupId);
        if (usage.group.isMaxCpuCoresEffective() && usage.isCpuCoreUsagePermilleEffective() &&
                usage.cpuCoreUsagePermille >= usage.group.getMaxCpuCores() * 1000) {
            return true;
        }

        // Treat the group as overloaded when its effective memory usage exceeds the threshold
        return usage.group.isMemUsedPctLimitEffective() && usage.isMemUsagePctEffective() &&
                usage.getMemUsagePct() >= usage.group.getMemUsedPctLimit();
    }

    public Status getStatus() {
        return status;
    }

    @Override
    public void gsonPostProcess() {
        if (isAlive.get()) {
            // Upgraded from an old version where the status is not properly set.
            // reset the status according to the aliveness
            status = Status.OK;
        }
    }

    public static class ResourceGroupUsage {
        private final ResourceGroup group;
        private final int cpuCoreUsagePermille;
        private final long memUsageBytes;
        private final int numRunningQueries;
        private final long memLimitBytes;
        private final String memPool;
        private final long memPoolMemUsageBytes;
        private final long memPoolMemLimitBytes;

        private ResourceGroupUsage(ResourceGroup group,
                                   int cpuCoreUsagePermille,
                                   long memUsageBytes,
                                   int numRunningQueries,
                                   long memLimitBytes,
                                   String memPool,
                                   long memPoolMemUsageBytes,
                                   long memPoolMemLimitBytes) {
            this.group = group;
            this.cpuCoreUsagePermille = cpuCoreUsagePermille;
            this.memUsageBytes = memUsageBytes;
            this.numRunningQueries = numRunningQueries;
            this.memLimitBytes = memLimitBytes;
            this.memPool = memPool;
            this.memPoolMemUsageBytes = memPoolMemUsageBytes;
            this.memPoolMemLimitBytes = memPoolMemLimitBytes;
        }

        private static ResourceGroupUsage fromThrift(TResourceGroupUsage tUsage, ResourceGroup group) {
            return new ResourceGroupUsage(group, tUsage.getCpu_core_used_permille(), tUsage.getMem_used_bytes(),
                    tUsage.getNum_running_queries(), tUsage.getMem_limit_bytes(), tUsage.getMem_pool(),
                    tUsage.getMem_pool_mem_used_bytes(), tUsage.getMem_pool_mem_limit_bytes());
        }

        public boolean isCpuCoreUsagePermilleEffective() {
            return cpuCoreUsagePermille > 0;
        }

        public ResourceGroup getGroup() {
            return group;
        }

        public int getCpuCoreUsagePermille() {
            return cpuCoreUsagePermille;
        }

        public long getMemUsageBytes() {
            return memUsageBytes;
        }

        public long getEffectiveMemUsageBytes() {
            return isSharedMemPool() ? memPoolMemUsageBytes : memUsageBytes;
        }

        public int getNumRunningQueries() {
            return numRunningQueries;
        }

        public long getMemLimitBytes() {
            return memLimitBytes;
        }

        public long getEffectiveMemLimitBytes() {
            return isSharedMemPool() ? memPoolMemLimitBytes : memLimitBytes;
        }

        public boolean isMemUsagePctEffective() {
            return getEffectiveMemLimitBytes() > 0;
        }

        // For a group with a shared named mem_pool memLimitBytes holds the pool's limit
        // So the usage must be compared against the pool-level usage and limit instead
        public double getMemUsagePct() {
            long limitBytes = getEffectiveMemLimitBytes();
            return limitBytes > 0 ? (double) getEffectiveMemUsageBytes() / limitBytes : 0.0;
        }

        public String getMemPool() {
            return memPool;
        }

        public long getMemPoolMemUsageBytes() {
            return memPoolMemUsageBytes;
        }

        public long getMemPoolMemLimitBytes() {
            return memPoolMemLimitBytes;
        }

        public boolean isSharedMemPool() {
            return memPool != null && !ResourceGroup.DEFAULT_MEM_POOL.equals(memPool);
        }
    }


    // ---- image v3 -------------------------------------------------------------------------------

    /**
     * Named after the message rather than {@code toProto()} on purpose: Backend extends this class and
     * has its own message, and an overriding {@code toProto()} would need a common return type.
     */
    public ComputeNodePB toComputeNodeProto() {
        return ComputeNodePB.newBuilder().setCore(toCoreProto()).build();
    }

    public static ComputeNode fromProto(ComputeNodePB pb) {
        ComputeNode node = new ComputeNode();
        if (pb.hasCore()) {
            node.fillFromCoreProto(pb.getCore());
        } else {
            LOG.warn("Missing compute node core in image");
        }
        return node;
    }

    /** The fields declared on this class; shared by the ComputeNode and Backend messages. */
    protected ComputeNodeCorePB toCoreProto() {
        ComputeNodeCorePB.Builder builder = ComputeNodeCorePB.newBuilder()
                .setId(id)
                .setHeartbeatPort(heartbeatPort)
                .setBePort(bePort)
                .setHttpPort(httpPort)
                .setBeRpcPort(beRpcPort)
                .setBrpcPort(brpcPort)
                .setArrowFlightPort(arrowFlightPort)
                .setCpuCores(cpuCores)
                .setMemLimitBytes(memLimitBytes)
                .setLastUpdateMs(lastUpdateMs)
                .setLastStartTime(lastStartTime)
                .setDecommissionType(decommissionType)
                .setBackendState(backendState)
                .setLastMissingHeartbeatTime(lastMissingHeartbeatTime)
                .setHeartbeatRetryTimes(heartbeatRetryTimes)
                .setStarletPort(starletPort)
                .setLastWriteFail(lastWriteFail)
                .setWorkerGroupId(workerGroupId)
                .setWarehouseId(warehouseId)
                .setIsSetStoragePath(isSetStoragePath)
                .setSupportLakeIndexFastPath(supportLakeIndexFastPath);
        if (isAlive != null) {
            builder.setIsAlive(isAlive.get());
        }
        if (isDecommissioned != null) {
            builder.setIsDecommissioned(isDecommissioned.get());
        }
        if (status != null) {
            builder.setStatus(ProtoEnums.toProto(status, ComputeNodeCorePB.Status.class));
        }
        if (host != null) {
            builder.setHost(host);
        }
        if (version != null) {
            builder.setVersion(version);
        }
        if (heartbeatErrMsg != null) {
            builder.setHeartbeatErrMsg(heartbeatErrMsg);
        }
        return builder.build();
    }

    /**
     * Counterpart of {@link #toCoreProto()}. Unlike GSON loading this runs no compatibility fix-up
     * ({@link #gsonPostProcess()} repairs images written before {@code status} existed).
     */
    protected void fillFromCoreProto(ComputeNodeCorePB pb) {
        id = pb.getId();
        host = pb.getHost();
        if (pb.hasVersion()) {
            version = pb.getVersion();
        }
        if (pb.hasHeartbeatPort()) {
            heartbeatPort = pb.getHeartbeatPort();
        }
        if (pb.hasBePort()) {
            bePort = pb.getBePort();
        }
        if (pb.hasHttpPort()) {
            httpPort = pb.getHttpPort();
        }
        if (pb.hasBeRpcPort()) {
            beRpcPort = pb.getBeRpcPort();
        }
        if (pb.hasBrpcPort()) {
            brpcPort = pb.getBrpcPort();
        }
        if (pb.hasArrowFlightPort()) {
            arrowFlightPort = pb.getArrowFlightPort();
        }
        if (pb.hasCpuCores()) {
            cpuCores = pb.getCpuCores();
        }
        if (pb.hasMemLimitBytes()) {
            memLimitBytes = pb.getMemLimitBytes();
        }
        if (pb.hasLastUpdateMs()) {
            lastUpdateMs = pb.getLastUpdateMs();
        }
        if (pb.hasLastStartTime()) {
            lastStartTime = pb.getLastStartTime();
        }
        if (pb.hasIsAlive()) {
            isAlive.set(pb.getIsAlive());
        }
        if (pb.hasIsDecommissioned()) {
            isDecommissioned.set(pb.getIsDecommissioned());
        }
        if (pb.hasDecommissionType()) {
            int ordinal = pb.getDecommissionType();
            if (ordinal >= 0 && ordinal < DecommissionType.values().length) {
                decommissionType = ordinal;
            } else {
                LOG.warn("Unknown decommissionType {} for image node {}", ordinal, id);
            }
        }
        if (pb.hasBackendState()) {
            int ordinal = pb.getBackendState();
            if (ordinal >= 0 && ordinal < Backend.BackendState.values().length) {
                backendState = ordinal;
            } else {
                LOG.warn("Unknown backendState {} for image node {}", ordinal, id);
            }
        }
        if (pb.hasHeartbeatErrMsg()) {
            heartbeatErrMsg = pb.getHeartbeatErrMsg();
        }
        if (pb.hasLastMissingHeartbeatTime()) {
            lastMissingHeartbeatTime = pb.getLastMissingHeartbeatTime();
        }
        if (pb.hasHeartbeatRetryTimes()) {
            heartbeatRetryTimes = pb.getHeartbeatRetryTimes();
        }
        if (pb.hasStarletPort()) {
            starletPort = pb.getStarletPort();
        }
        if (pb.hasLastWriteFail()) {
            lastWriteFail = pb.getLastWriteFail();
        }
        if (pb.hasWorkerGroupId()) {
            workerGroupId = pb.getWorkerGroupId();
        }
        if (pb.hasWarehouseId()) {
            warehouseId = pb.getWarehouseId();
        }
        if (pb.hasIsSetStoragePath()) {
            isSetStoragePath = pb.getIsSetStoragePath();
        }
        if (pb.hasSupportLakeIndexFastPath()) {
            supportLakeIndexFastPath = pb.getSupportLakeIndexFastPath();
        }
        if (pb.hasStatus()) {
            status = ProtoEnums.fromProto(pb.getStatus(), pb.getStatusValue(), Status.class, status);
        }
    }
}
