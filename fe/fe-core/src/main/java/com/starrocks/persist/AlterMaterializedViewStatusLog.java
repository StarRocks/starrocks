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

package com.starrocks.persist;

import com.google.gson.annotations.SerializedName;
import com.starrocks.catalog.BaseTableInfo;
import com.starrocks.catalog.mv.ExternalBaseSnapshot;
import com.starrocks.common.io.Writable;

import java.util.List;
import java.util.Map;

public class AlterMaterializedViewStatusLog implements Writable {

    @SerializedName(value = "dbId")
    private long dbId;
    @SerializedName(value = "tableId")
    private long tableId;
    @SerializedName(value = "status")
    private String status;
    @SerializedName(value = "reason")
    private String reason;
    // ACTIVE only: the base tables the leader activated the MV with. Replay adopts them instead of
    // re-analyzing the define query, which would resolve every base table through the connector while
    // holding the MV lock. Null in entries written by older versions, which replay the old way.
    @SerializedName(value = "baseTableInfos")
    private List<BaseTableInfo> baseTableInfos;
    // INACTIVE only: also clear the visible version maps and the confirmed freshness, because the MV's data no longer
    // matches what its definition reads. Null in entries written by older versions, which did not journal the clear:
    // GSON builds the entry without running the constructor, which sets it for every entry written now.
    @SerializedName(value = "clearVersionMap")
    private Boolean clearVersionMap;
    // INACTIVE only: the inactivation came from a refresh, which leaves the MV's task scheduled so that the next
    // refresh can activate the MV again. Replay must not suspend the task either. Null in older entries.
    @SerializedName(value = "keepTaskScheduled")
    private Boolean keepTaskScheduled;
    // ACTIVE only: the external base table baselines the leader captured when activating the MV, see
    // ExternalBaseTableChangeDetector. Replay restores them instead of resolving the tables through the connector.
    // Null in entries that carry none.
    @SerializedName(value = "baseTableFingerprints")
    private Map<String, ExternalBaseSnapshot> externalBaselines;

    public AlterMaterializedViewStatusLog(long dbId, long tableId, String status, String reason) {
        this.dbId = dbId;
        this.tableId = tableId;
        this.status = status;
        this.reason = reason;
        this.clearVersionMap = false;
    }

    public long getDbId() {
        return dbId;
    }

    public void setDbId(long dbId) {
        this.dbId = dbId;
    }

    public long getTableId() {
        return tableId;
    }

    public void setTableId(long tableId) {
        this.tableId = tableId;
    }

    public String getStatus() {
        return status;
    }

    public void setStatus(String status) {
        this.status = status;
    }

    public String getReason() {
        return reason;
    }

    public List<BaseTableInfo> getBaseTableInfos() {
        return baseTableInfos;
    }

    public void setBaseTableInfos(List<BaseTableInfo> baseTableInfos) {
        this.baseTableInfos = baseTableInfos;
    }

    public boolean isClearVersionMap() {
        return Boolean.TRUE.equals(clearVersionMap);
    }

    // Whether the entry was written by a version that did not journal the clear.
    public boolean isClearVersionMapUnset() {
        return clearVersionMap == null;
    }

    public void setClearVersionMap(boolean clearVersionMap) {
        this.clearVersionMap = clearVersionMap;
    }

    public Map<String, ExternalBaseSnapshot> getExternalBaselines() {
        return externalBaselines;
    }

    public void setExternalBaselines(Map<String, ExternalBaseSnapshot> externalBaselines) {
        this.externalBaselines = externalBaselines;
    }

    public boolean isKeepTaskScheduled() {
        return Boolean.TRUE.equals(keepTaskScheduled);
    }

    public void setKeepTaskScheduled(boolean keepTaskScheduled) {
        this.keepTaskScheduled = keepTaskScheduled;
    }
}
