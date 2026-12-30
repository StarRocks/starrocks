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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/system/BackendHbResponse.java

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

import com.google.gson.annotations.SerializedName;
import com.starrocks.common.io.Writable;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.thrift.TUniqueId;

/**
 * Backend heartbeat response contains Backend's be port, http port and brpc port
 */
public class BackendHbResponse extends HeartbeatResponse implements Writable {

    @SerializedName(value = "beId")
    private long beId;
    @SerializedName(value = "bePort")
    private int bePort;
    @SerializedName(value = "httpPort")
    private int httpPort;
    @SerializedName(value = "brpcPort")
    private int brpcPort;
    @SerializedName(value = "arrowFlightPort")
    private int arrowFlightPort;

    @SerializedName(value = "starletPort")
    private int starletPort;
    @SerializedName(value = "version")
    private String version = "";
    @SerializedName(value = "cpuCores")
    private int cpuCores;
    @SerializedName(value = "mlb")
    private long memLimitBytes;
    @SerializedName(value = "rebootTime")
    private long rebootTime = -1L;

    @SerializedName(value = "statusCode")
    private TStatusCode statusCode = TStatusCode.OK;

    private boolean isSetStoragePath = false;

    // Whether the node can consume Kafka scan ranges of routine load rounds. Only the leader uses it to schedule, so
    // it is not journaled.
    private boolean kafkaScanRangeSupported = false;

    // The node's process, a random id that it draws at startup. Only the leader uses it, to tell that the node
    // restarted, so it is not journaled.
    private TUniqueId processUid;

    // Journaled so that a follower, which may become the leader, knows it before the next heartbeat.
    @SerializedName(value = "supportLakeIndexFastPath")
    private boolean supportLakeIndexFastPath = false;

    public BackendHbResponse() {
        super(HeartbeatResponse.Type.BACKEND);
    }

    public BackendHbResponse(long beId, int bePort, int httpPort, int brpcPort,
                             int starletPort, long hbTime, String version, int cpuCores, long memLimitBytes,
                             boolean isSetStoragePath, int arrowFlightPort) {
        this(beId, bePort, httpPort, brpcPort, starletPort, hbTime, version, cpuCores, memLimitBytes);
        this.arrowFlightPort = arrowFlightPort;
        this.isSetStoragePath = isSetStoragePath;
    }

    public BackendHbResponse(long beId, int bePort, int httpPort, int brpcPort,
                             int starletPort, long hbTime, String version, int cpuCores, long memLimitBytes) {
        super(HeartbeatResponse.Type.BACKEND);
        this.beId = beId;
        this.status = HbStatus.OK;
        this.bePort = bePort;
        this.httpPort = httpPort;
        this.brpcPort = brpcPort;
        this.starletPort = starletPort;
        this.hbTime = hbTime;
        this.version = version;
        this.cpuCores = cpuCores;
        this.memLimitBytes = memLimitBytes;
    }

    public BackendHbResponse(long beId, TStatusCode statusCode, String errMsg) {
        super(HeartbeatResponse.Type.BACKEND);
        this.status = HbStatus.BAD;
        this.beId = beId;
        this.statusCode = statusCode;
        this.msg = errMsg;
        // still record the current timestamp as the heartbeat time
        this.hbTime = System.currentTimeMillis();
    }

    public long getRebootTime() {
        return rebootTime;
    }

    public void setRebootTime(long rebootTime) {
        this.rebootTime = rebootTime * 1000;
    }

    public long getBeId() {
        return beId;
    }

    public int getBePort() {
        return bePort;
    }

    public int getHttpPort() {
        return httpPort;
    }

    public int getBrpcPort() {
        return brpcPort;
    }

    public int getArrowFlightPort() {
        return arrowFlightPort;
    }

    public int getStarletPort() {
        return starletPort;
    }

    public String getVersion() {
        return version;
    }

    public int getCpuCores() {
        return cpuCores;
    }

    public long getMemLimitBytes() {
        return memLimitBytes;
    }

    public boolean isSetStoragePath() {
        return isSetStoragePath;
    }

    public boolean isKafkaScanRangeSupported() {
        return kafkaScanRangeSupported;
    }

    public void setKafkaScanRangeSupported(boolean kafkaScanRangeSupported) {
        this.kafkaScanRangeSupported = kafkaScanRangeSupported;
    }

    public TUniqueId getProcessUid() {
        return processUid;
    }

    public void setProcessUid(TUniqueId processUid) {
        this.processUid = processUid;
    }

    public boolean isSupportLakeIndexFastPath() {
        return supportLakeIndexFastPath;
    }

    public void setSupportLakeIndexFastPath(boolean supportLakeIndexFastPath) {
        this.supportLakeIndexFastPath = supportLakeIndexFastPath;
    }

    public TStatusCode getStatusCode() {
        return statusCode;
    }

    public void setStatusCode(TStatusCode statusCode) {
        this.statusCode = statusCode;
    }




}
