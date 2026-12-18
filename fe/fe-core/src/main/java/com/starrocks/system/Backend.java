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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/system/Backend.java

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

import com.google.common.base.Objects;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.gson.JsonObject;
import com.google.gson.annotations.SerializedName;
import com.starrocks.catalog.DiskInfo;
import com.starrocks.catalog.DiskInfo.DiskState;
import com.starrocks.common.DdlException;
import com.starrocks.common.Pair;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.persist.UpdateBackendInfo;
import com.starrocks.persist.UpdateDiskInfo;
import com.starrocks.persist.image.ProtoMaps;
import com.starrocks.persist.proto.BackendPB;
import com.starrocks.persist.proto.DiskInfoPB;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.thrift.TDisk;
import com.starrocks.thrift.TStorageMedium;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/**
 * This class extends the primary identifier of a Backend with ephemeral state,
 * e.g. usage information, current administrative state etc.
 */
public class Backend extends ComputeNode {

    public enum BackendState {
        using, /* backend belongs to a cluster*/
        offline,
        free /* backend is not belong to any clusters */
    }

    private static final Logger LOG = LogManager.getLogger(Backend.class);

    // rootPath -> DiskInfo
    @SerializedName(value = "d")
    private volatile ConcurrentHashMap<String, DiskInfo> disksRef;

    @SerializedName("loc")
    private Map<String, String> location = new HashMap<>();

    // This is used for the first time we initiate pathHashToDishInfo in SystemInfoService.
    // after initiating it, this variable is set to true.
    private boolean initPathInfo = false;

    // the max tablet compaction score of this backend.
    // this field is set by tablet report or collection, and just for metric monitor, no need to persist.
    private volatile long tabletMaxCompactionScore = 0;

    // additional backendStatus information for BE, display in JSON format
    private final BackendStatus backendStatus = new BackendStatus();

    public Backend() {
        super();
        this.disksRef = new ConcurrentHashMap<>();
    }

    public Backend(long id, String host, int heartbeatPort) {
        super(id, host, heartbeatPort);
        this.disksRef = new ConcurrentHashMap<>();
    }

    public void setDisks(ImmutableMap<String, DiskInfo> disks) {
        this.disksRef = new ConcurrentHashMap<>(disks);
    }

    public Map<String, String> getLocation() {
        return location;
    }

    /**
     * Currently only single-level location label is supported.
     *
     * @return null if location map is empty, otherwise return the first key-value pair
     */
    public Pair<String, String> getSingleLevelLocationKV() {
        if (location.isEmpty()) {
            return null;
        } else {
            Preconditions.checkArgument(location.size() == 1);
            return new Pair<>(location.keySet().iterator().next(), location.values().iterator().next());
        }
    }

    public void setLocation(Map<String, String> location) {
        this.location = location;
    }

    public ImmutableMap<String, DiskInfo> getDisks() {
        return ImmutableMap.copyOf(this.disksRef);
    }

    public boolean hasPathHash() {
        return disksRef.values().stream().allMatch(DiskInfo::hasPathHash);
    }

    public long getTotalCapacityB() {
        long totalCapacityB = 0L;
        for (DiskInfo diskInfo : disksRef.values()) {
            if (diskInfo.canReadWrite()) {
                totalCapacityB += diskInfo.getTotalCapacityB();
            }
        }
        return totalCapacityB;
    }

    public long getDataTotalCapacityB() {
        long dataTotalCapacityB = 0L;
        for (DiskInfo diskInfo : disksRef.values()) {
            if (diskInfo.canReadWrite()) {
                dataTotalCapacityB += diskInfo.getDataTotalCapacityB();
            }
        }
        return dataTotalCapacityB;
    }

    public long getAvailableCapacityB() {
        // when cluster init, disks is empty, return 1L.
        long availableCapacityB = 1L;
        for (DiskInfo diskInfo : disksRef.values()) {
            if (diskInfo.canReadWrite()) {
                availableCapacityB += diskInfo.getAvailableCapacityB();
            }
        }
        return availableCapacityB;
    }

    public long getDataUsedCapacityB() {
        long dataUsedCapacityB = 0L;
        for (DiskInfo diskInfo : disksRef.values()) {
            if (diskInfo.canReadWrite()) {
                dataUsedCapacityB += diskInfo.getDataUsedCapacityB();
            }
        }
        return dataUsedCapacityB;
    }

    public double getMaxDiskUsedPct() {
        double maxPct = 0.0;
        for (DiskInfo diskInfo : disksRef.values()) {
            if (diskInfo.canReadWrite()) {
                double percent = diskInfo.getUsedPct();
                if (percent > maxPct) {
                    maxPct = percent;
                }
            }
        }
        return maxPct;
    }

    // For create table and the storageMedium should be specified
    public boolean checkDiskExceedLimitForCreate(TStorageMedium storageMedium) {
        if (getDiskNumByStorageMedium(storageMedium) <= 0) {
            return true;
        }
        boolean exceedLimit = true;
        for (DiskInfo diskInfo : disksRef.values()) {
            if (diskInfo.canCreateTablet() && diskInfo.getStorageMedium() == storageMedium &&
                    !diskInfo.exceedLimit(true)) {
                exceedLimit = false;
                break;
            }
        }
        return exceedLimit;
    }

    // For create table
    public boolean checkDiskExceedLimitForCreate() {
        if (getDiskNum() <= 0) {
            return true;
        }
        boolean exceedLimit = true;
        for (DiskInfo diskInfo : disksRef.values()) {
            if (diskInfo.canCreateTablet() && !diskInfo.exceedLimit(true)) {
                exceedLimit = false;
                break;
            }
        }
        return exceedLimit;
    }

    // For data load
    public boolean checkDiskExceedLimit() {
        if (getDiskNum() <= 0) {
            return true;
        }
        boolean exceedLimit = true;
        for (DiskInfo diskInfo : disksRef.values()) {
            if (diskInfo.canReadWrite() && !diskInfo.exceedLimit(true)) {
                exceedLimit = false;
                break;
            }
        }
        return exceedLimit;
    }

    public void updateDisks(Map<String, TDisk> backendDisks, SystemInfoService systemInfoService) {
        // The very first time to init the path info
        if (!initPathInfo) {
            boolean allPathHashUpdated = true;
            for (DiskInfo diskInfo : disksRef.values()) {
                if (diskInfo.getPathHash() == 0) {
                    allPathHashUpdated = false;
                    break;
                }
            }
            if (allPathHashUpdated) {
                initPathInfo = true;
                systemInfoService.updatePathInfo(new ArrayList<>(disksRef.values()), Lists.newArrayList());
            }
        }

        // update status or add new diskInfo
        Map<String, UpdateDiskInfo> updateDiskInfoMap = Maps.newHashMap();
        List<DiskInfo> addedDisks = Lists.newArrayList();
        List<DiskInfo> removedDisks = Lists.newArrayList();
        /*
         * set isChanged to true only if a new disk is added or old disk is dropped or disk state is changed.
         * we ignore the change of capacity because capacity info is only used in master FE.
         */
        boolean isChanged = false;
        for (TDisk tDisk : backendDisks.values()) {
            String rootPath = tDisk.getRoot_path();
            boolean isUsed = tDisk.isUsed();

            DiskInfo diskInfo = disksRef.get(rootPath);
            if (diskInfo == null) {
                diskInfo = new DiskInfo(rootPath);
                addedDisks.add(diskInfo);
                isChanged = true;
                LOG.info("add new disk info. backendId: {}, rootPath: {}", getId(), rootPath);
            }
            UpdateDiskInfo updateDiskInfo = new UpdateDiskInfo(rootPath, diskInfo.getState());
            updateDiskInfoMap.put(rootPath, updateDiskInfo);

            // if the disk state is decommissioned/disable, ignore the report state from BE,
            // because these states is set by user.
            if (diskInfo.getState() != DiskState.DECOMMISSIONED && diskInfo.getState() != DiskState.DISABLED) {
                if (isUsed) {
                    if (diskInfo.getState() != DiskState.ONLINE) {
                        isChanged = true;
                        updateDiskInfo.setState(DiskState.ONLINE);
                    }
                } else {
                    if (diskInfo.getState() != DiskState.OFFLINE) {
                        isChanged = true;
                        updateDiskInfo.setState(DiskState.OFFLINE);
                    }
                }
            }
            LOG.debug("update disk info. backendId: {}, diskInfo: {}", getId(), diskInfo.toString());
        }

        // remove not exist rootPath in backend
        for (DiskInfo diskInfo : disksRef.values()) {
            String rootPath = diskInfo.getRootPath();
            if (!backendDisks.containsKey(rootPath)) {
                removedDisks.add(diskInfo);
                isChanged = true;
                LOG.warn("remove not exist rootPath. backendId: {}, rootPath: {}", getId(), rootPath);
            }
        }

        if (isChanged) {
            // log disk changing
            UpdateBackendInfo updateBackendInfo = new UpdateBackendInfo(getId());
            updateBackendInfo.setDiskInfoMap(updateDiskInfoMap);
            GlobalStateMgr.getCurrentState().getEditLog().logBackendStateChange(
                    updateBackendInfo, wal -> systemInfoService.replayBackendStateChange((UpdateBackendInfo) wal));
            systemInfoService.updatePathInfo(addedDisks, removedDisks);
        }

        // update leader side disk info
        for (TDisk tDisk : backendDisks.values()) {
            String rootPath = tDisk.getRoot_path();
            DiskInfo diskInfo = disksRef.get(rootPath);
            diskInfo.setTotalCapacityB(tDisk.getDisk_total_capacity());
            diskInfo.setDataUsedCapacityB(tDisk.getData_used_capacity());
            diskInfo.setAvailableCapacityB(tDisk.getDisk_available_capacity());
            if (tDisk.isSetPath_hash()) {
                diskInfo.setPathHash(tDisk.getPath_hash());
            }

            if (tDisk.isSetStorage_medium()) {
                diskInfo.setStorageMedium(tDisk.getStorage_medium());
            }
        }
    }

    public void replayUpdateDiskInfo(Map<String, UpdateDiskInfo> info) {
        // add or update
        for (UpdateDiskInfo updateDiskInfo : info.values()) {
            String rootPath = updateDiskInfo.getRootPath();
            DiskInfo diskInfo = disksRef.computeIfAbsent(rootPath, DiskInfo::new);
            diskInfo.setState(updateDiskInfo.getState());
        }

        // remove
        List<String> pathToRemove = new ArrayList<>();
        for (DiskInfo diskInfo : disksRef.values()) {
            if (!info.containsKey(diskInfo.getRootPath())) {
                pathToRemove.add(diskInfo.getRootPath());
            }
        }
        for (String path : pathToRemove) {
            disksRef.remove(path);
        }
    }

    public void checkDecommissionDisk(String rootPath) throws DdlException {
        DiskInfo diskInfo = disksRef.get(rootPath);
        if (diskInfo == null) {
            throw new DdlException("Disk: " + rootPath + " does not exist");
        }
        if (diskInfo.getState() == DiskState.DISABLED) {
            throw new DdlException("Disk " + rootPath + " is in DISABLED state, can not decommission");
        }
    }

    public void decommissionDisk(String rootPath) throws DdlException {
        DiskInfo diskInfo = disksRef.get(rootPath);
        if (diskInfo == null) {
            return;
        }
        diskInfo.setState(DiskState.DECOMMISSIONED);
        LOG.info("disk {} is set to DECOMMISSIONED", rootPath);
    }

    public void checkCancelDecommissionDisk(String rootPath) throws DdlException {
        DiskInfo diskInfo = disksRef.get(rootPath);
        if (diskInfo == null) {
            throw new DdlException("Disk: " + rootPath + " does not exist");
        }
    }

    public void cancelDecommissionDisk(String rootPath) throws DdlException {
        DiskInfo diskInfo = disksRef.get(rootPath);
        if (diskInfo == null) {
            return;
        }
        if (diskInfo.getState() == DiskState.DECOMMISSIONED) {
            diskInfo.setState(DiskState.ONLINE);
            LOG.info("disk {} is recovered to ONLINE, previous state is DECOMMISSIONED", rootPath);
        }
    }

    public void checkDisableDisk(String rootPath) throws DdlException {
        DiskInfo diskInfo = disksRef.get(rootPath);
        if (diskInfo == null) {
            throw new DdlException("Disk: " + rootPath + " does not exist");
        }
        if (diskInfo.getState() == DiskState.DECOMMISSIONED) {
            throw new DdlException("Disk " + rootPath + " is in DECOMMISSIONED state, can not disable");
        }
    }

    public void disableDisk(String rootPath) throws DdlException {
        DiskInfo diskInfo = disksRef.get(rootPath);
        if (diskInfo == null) {
            return;
        }
        diskInfo.setState(DiskState.DISABLED);
        LOG.info("disk {} is set to DISABLED", rootPath);
    }

    public String getDiskRootPath(long pathHash) {
        String rootPath = "Unknown";
        for (DiskInfo diskInfo : disksRef.values()) {
            if (diskInfo.getPathHash() == pathHash) {
                rootPath = diskInfo.getRootPath();
                break;
            }
        }
        return rootPath;
    }

    public void setStorageMediumForAllDisks(TStorageMedium m) {
        for (DiskInfo diskInfo : disksRef.values()) {
            diskInfo.setStorageMedium(m);
        }
    }

    public BackendStatus getBackendStatus() {
        return backendStatus;
    }

    @Override
    public boolean isSetStoragePath() {
        return true;
    }




    @Override
    public int hashCode() {
        return Objects.hashCode(getId());
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof Backend)) {
            return false;
        }

        Backend backend = (Backend) obj;

        return (getId() == backend.getId()) && (getHost().equals(backend.getHost()))
                && (getHeartbeatPort() == backend.getHeartbeatPort())
                && (getBePort() == backend.getBePort()) && (getIsAlive().get() == backend.getIsAlive().get());
    }

    @Override
    public String toString() {
        return "Backend [id=" + getId() + ", host=" + getHost() + ", heartbeatPort=" + getHeartbeatPort()
                + ", alive=" + getIsAlive().get() + ", status=" + getStatus() + "]";
    }

    public void setTabletMaxCompactionScore(long compactionScore) {
        tabletMaxCompactionScore = compactionScore;
    }

    public long getTabletMaxCompactionScore() {
        return tabletMaxCompactionScore;
    }

    private long getDiskNumByStorageMedium(TStorageMedium storageMedium) {
        return disksRef.values().stream().filter(v -> v.getStorageMedium() == storageMedium).count();
    }

    public int getAvailableBackendStorageTypeCnt() {
        if (!getIsAlive().get()) {
            return 0;
        }
        ImmutableMap<String, DiskInfo> disks = this.getDisks();
        Set<TStorageMedium> set = Sets.newHashSet();
        for (DiskInfo diskInfo : disks.values()) {
            if (diskInfo.canCreateTablet()) {
                set.add(diskInfo.getStorageMedium());
            }
        }
        return set.size();
    }

    private int getDiskNum() {
        return disksRef.size();
    }

    public List<String> getDisabledDisks() {
        return disksRef.values()
                .stream()
                .filter(diskInfo -> diskInfo.getState() == DiskState.DISABLED)
                .map(DiskInfo::getRootPath)
                .collect(Collectors.toList());
    }

    public List<String> getDecommissionedDisks() {
        return disksRef.values()
                .stream()
                .filter(diskInfo -> diskInfo.getState() == DiskState.DECOMMISSIONED)
                .map(DiskInfo::getRootPath)
                .collect(Collectors.toList());
    }

    public boolean isDiskDecommissioned(long pathHash) {
        return disksRef.values()
                .stream()
                .anyMatch(diskInfo -> (pathHash == diskInfo.getPathHash())
                        && diskInfo.getState() == DiskState.DECOMMISSIONED);
    }

    /**
     * Surfaced in the {@code Status} column of {@code SHOW BACKENDS} /
     * {@code SHOW PROC '/backends'} via {@link #toShowBackendsJson()}. The JSON shape
     * {@code {"lastSuccessReportTabletsTime":"yyyy-MM-dd HH:mm:ss"}} (or {@code "N/A"}
     * when no report has happened yet) is part of the user-visible SQL contract.
     * {@code toShowBackendsJson()} writes that shape explicitly so the storage type
     * can stay a long without leaking into the SQL output.
     *
     * <p>When adding new state, extend {@code toShowBackendsJson()} alongside it -
     * this class is never persisted (no {@code @SerializedName}) and never
     * deserialized, so the explicit serializer is the entire contract.
     */
    public static class BackendStatus {
        // Epoch-millisecond timestamp of the last successful tablet report from the BE.
        // Stored as a long so internal consumers (ReportHandler, MetaRecoveryDaemon)
        // can compare directly without going through a wall-clock string round-trip
        // whose result depended on the session timezone. 0 means "never reported";
        // display code renders that as "N/A".
        public long lastSuccessReportTabletsTimeMs = 0L;

        /**
         * Display string for {@link #lastSuccessReportTabletsTimeMs}. Renders 0 (the
         * "never reported" sentinel) as {@code "N/A"} and any positive value as a
         * "yyyy-MM-dd HH:mm:ss" wall-clock in the caller's session timezone.
         * Used by the HTTP backends page, the v2 REST node-info response, and
         * {@link #toShowBackendsJson()}.
         */
        public String getLastSuccessReportTabletsTimeStr() {
            return lastSuccessReportTabletsTimeMs <= 0L
                    ? "N/A"
                    : TimeUtils.longToTimeString(lastSuccessReportTabletsTimeMs);
        }

        /**
         * Renders this status as the JSON value that appears in the {@code Status}
         * column of {@code SHOW BACKENDS} / {@code SHOW PROC '/backends'}. The shape
         * is pinned to what the previous String-backed implementation produced, so
         * external tooling that parses the documented JSON keeps working after the
         * storage type was switched to a long.
         */
        public String toShowBackendsJson() {
            JsonObject obj = new JsonObject();
            obj.addProperty("lastSuccessReportTabletsTime", getLastSuccessReportTabletsTimeStr());
            return obj.toString();
        }
    }


    // ---- image v3 -------------------------------------------------------------------------------

    public BackendPB toBackendProto() {
        BackendPB.Builder builder = BackendPB.newBuilder().setCore(toCoreProto());
        if (disksRef != null) {
            for (DiskInfo disk : disksRef.values()) {
                builder.addDisks(disk.toProto());
            }
        }
        if (location != null) {
            builder.putAllLocation(ProtoMaps.withoutNullValues(location));
        }
        return builder.build();
    }

    public static Backend fromProto(BackendPB pb) {
        Backend backend = new Backend();
        if (pb.hasCore()) {
            backend.fillFromCoreProto(pb.getCore());
        } else {
            LOG.warn("Missing backend core in image");
        }
        ConcurrentHashMap<String, DiskInfo> disks = new ConcurrentHashMap<>();
        for (DiskInfoPB diskPb : pb.getDisksList()) {
            DiskInfo disk = DiskInfo.fromProto(diskPb);
            disks.put(disk.getRootPath(), disk);
        }
        backend.disksRef = disks;
        backend.location = new HashMap<>(pb.getLocationMap());
        return backend;
    }
}
