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


package com.starrocks.sql.ast;

import com.starrocks.sql.parser.NodePosition;

import java.util.List;

/**
 * Sets replica status through single-replica properties or an explicit batch of replica targets.
 */
public class AdminSetReplicaStatusStmt extends DdlStmt {

    public static final String TABLET_ID = "tablet_id";
    public static final String BACKEND_ID = "backend_id";
    public static final String STATUS = "status";

    public static final int MAX_BATCH_SIZE = 1000;

    public record ReplicaTarget(long tabletId, long backendId) {
        @Override
        public String toString() {
            return "(" + tabletId + ", " + backendId + ")";
        }
    }

    private final PropertySet properties;
    private final List<ReplicaTarget> replicaTargets;
    private final ReplicaStatus batchStatus;
    private long tabletId = -1;
    private long backendId = -1;
    private ReplicaStatus legacyStatus;

    public AdminSetReplicaStatusStmt(PropertySet properties, NodePosition pos) {
        super(pos);
        this.properties = properties;
        this.replicaTargets = null;
        this.batchStatus = null;
    }

    public AdminSetReplicaStatusStmt(List<ReplicaTarget> replicaTargets, ReplicaStatus status, NodePosition pos) {
        super(pos);
        this.properties = null;
        this.replicaTargets = List.copyOf(replicaTargets);
        this.batchStatus = status;
    }

    public boolean isBatch() {
        return replicaTargets != null;
    }

    public List<ReplicaTarget> getReplicaTargets() {
        return replicaTargets;
    }

    public PropertySet getProperties() {
        return properties;
    }

    public long getTabletId() {
        return tabletId;
    }

    public long getBackendId() {
        return backendId;
    }

    public ReplicaStatus getStatus() {
        return isBatch() ? batchStatus : legacyStatus;
    }

    public void setTabletId(long tabletId) {
        this.tabletId = tabletId;
    }

    public void setBackendId(long backendId) {
        this.backendId = backendId;
    }

    public void setStatus(ReplicaStatus status) {
        this.legacyStatus = status;
    }

    @Override
    public <R, C> R accept(AstVisitor<R, C> visitor, C context) {
        return visitor.visitAdminSetReplicaStatusStatement(this, context);
    }
}
