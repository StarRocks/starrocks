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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/catalog/MaterializedIndex.java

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

package com.starrocks.catalog;

import com.google.common.base.Objects;
import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.gson.annotations.SerializedName;
import com.starrocks.clone.BalanceStat;
import com.starrocks.clone.BalanceStat.BalanceType;
import com.starrocks.common.Range;
import com.starrocks.common.io.Writable;
import com.starrocks.lake.LakeTablet;
import com.starrocks.persist.gson.GsonPostProcessable;
import com.starrocks.persist.image.ProtoEnums;
import com.starrocks.persist.proto.MaterializedIndexPB;
import com.starrocks.persist.proto.TabletPB;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.thrift.TIndexState;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import javax.annotation.Nullable;

public class MaterializedIndex extends MetaObject implements Writable, GsonPostProcessable {
    public enum IndexState {
        NORMAL,
        @Deprecated
        ROLLUP,
        @Deprecated
        SCHEMA_CHANGE,
        SHADOW; // index in SHADOW state is visible to load process, but invisible to query

        public boolean isVisible() {
            return this == IndexState.NORMAL || this == IndexState.SCHEMA_CHANGE;
        }

        public TIndexState toThrift() {
            switch (this) {
                case NORMAL:
                    return TIndexState.NORMAL;
                case SHADOW:
                    return TIndexState.SHADOW;
                default:
                    return null;
            }
        }

        public static IndexState fromThrift(TIndexState tState) {
            switch (tState) {
                case NORMAL:
                    return IndexState.NORMAL;
                case SHADOW:
                    return IndexState.SHADOW;
                default:
                    return null;
            }
        }
    }

    public enum IndexExtState {
        ALL,
        VISIBLE, // index state in NORMAL and SCHEMA_CHANGE
        SHADOW // index state in SHADOW
    }

    @SerializedName(value = "id")
    private long id;
    @SerializedName(value = "metaId")
    private long metaId = 0L;
    @SerializedName(value = "state")
    private IndexState state;
    @SerializedName(value = "rowCount")
    private long rowCount;

    private Map<Long, Tablet> idToTablets;
    @SerializedName(value = "tablets")
    private List<Tablet> tablets;

    @SerializedName(value = "shardGroupId")
    private long shardGroupId = PhysicalPartition.INVALID_SHARD_GROUP_ID;

    // The partition version at which this index generation became the serving generation: the
    // tablet split/merge commit version that installed it. 0 for a generation created with the
    // partition and for any index not produced by a reshard, so a 0 here means "start of this
    // partition's history" rather than "version 0". The tablets of this generation hold no
    // metadata below it -- the retiring generation's last data version is takeoverVersion - 1 --
    // which is what the autovacuum retain floor needs in order not to ask a backend to retain a
    // version that does not exist for the tablets it is sending.
    @SerializedName(value = "takeoverVersion")
    private long takeoverVersion = 0;

    // If this is an index of LakeTable and the index state is SHADOW, all transactions
    // whose txn id is less than 'visibleTxnId' will ignore this index when sending
    // PublishVersionRequest requests to BE nodes.
    private long visibleTxnId;

    // For a SHADOW index of a lake table, the watershed txn id W of the alter job that exposed it.
    // LakeTableTxnStateListener rejects the commit of a transaction with an id at or above W that did not write
    // this index (lake compaction is exempt, see checkShadowIndexesLoaded). An id above W only means it was drawn
    // after W, possibly before the exposure finished. A writer that begins its transaction before resolving
    // tablets still sees the index: it resolves them under the table READ lock, and the exposure holds the table
    // WRITE lock. 0 when not stamped: an index no lake alter exposed, or a shadow index loaded from an image
    // written by an FE without this field (replaying the exposure from the journal stamps it). The stamp stays on
    // the index after the alter makes it NORMAL, but the commit check only looks at SHADOW indexes. Kept apart
    // from visibleTxnId because it must not change which transactions publish to the index (a LakeRollupJob leaves
    // its index visible to every transaction), and persisted, unlike visibleTxnId, so the commit check survives
    // an FE restart.
    @SerializedName(value = "shadowWatershedTxnId")
    private long shadowWatershedTxnId = 0;

    // Tablet distribution balance stat
    private AtomicReference<BalanceStat> balanceStat = new AtomicReference<>(BalanceStat.BALANCED_STAT);

    public MaterializedIndex() {
        this(0, IndexState.NORMAL, PhysicalPartition.INVALID_SHARD_GROUP_ID);
    }

    public MaterializedIndex(long id) {
        this(id, IndexState.NORMAL);
    }

    public MaterializedIndex(long id, @Nullable IndexState state) {
        this(id, state, 0, PhysicalPartition.INVALID_SHARD_GROUP_ID);
    }

    public MaterializedIndex(long id, @Nullable IndexState state, long shardGroupId) {
        this(id, state, 0, shardGroupId);
    }

    public MaterializedIndex(long id, long metaId, @Nullable IndexState state, long shardGroupId) {
        this(id, metaId, state, 0, shardGroupId);
    }

    public MaterializedIndex(long id, @Nullable IndexState state, long visibleTxnId, long shardGroupId) {
        this(id, id, state, visibleTxnId, shardGroupId);
    }

    /**
     * Construct a new instance of {@link MaterializedIndex}.
     * <p>
     * {@code visibleTxnId} will be ignored if {@code state} is not {@code IndexState.SHADOW}
     *
     * @param id           the id of the index
     * @param metaId       the meta id of the index
     * @param state        the state of the index
     * @param visibleTxnId the minimum transaction id that can see this index.
     */
    public MaterializedIndex(long id, long metaId, @Nullable IndexState state, long visibleTxnId, long shardGroupId) {
        this.id = id;
        this.metaId = metaId;
        this.state = state == null ? IndexState.NORMAL : state;
        this.idToTablets = new HashMap<>();
        this.tablets = new ArrayList<>();
        this.rowCount = 0;
        this.visibleTxnId = (this.state == IndexState.SHADOW) ? visibleTxnId : 0;
        this.shardGroupId = shardGroupId;
    }

    /**
     * Checks whether {@code this} {@link MaterializedIndex} is visible to a transaction.
     * <p>
     * If this {@link MaterializedIndex} is not visible to a transaction,
     * {@link com.starrocks.transaction.PublishVersionDaemon} will not send {@link com.starrocks.proto.PublishVersionRequest}
     * to tablets of this index.
     * <p>
     * Only used for {@link com.starrocks.lake.LakeTable} now.
     *
     * @param txnId the id of a transaction created by {@link com.starrocks.transaction.DatabaseTransactionMgr}
     * @return true iff this index is visible to the transaction, false otherwise.
     */
    public boolean visibleForTransaction(long txnId) {
        return state == IndexState.NORMAL || visibleTxnId <= txnId;
    }

    /**
     * @return the watershed txn id of the lake alter job that exposed this SHADOW index, or 0 if none was
     *         stamped. See {@link #shadowWatershedTxnId}.
     */
    public long getShadowWatershedTxnId() {
        return shadowWatershedTxnId;
    }

    public void setShadowWatershedTxnId(long shadowWatershedTxnId) {
        Preconditions.checkState(state == IndexState.SHADOW);
        this.shadowWatershedTxnId = shadowWatershedTxnId;
    }

    /**
     * Update the value of visibleTxnId.
     *
     * @param visibleTxnId the new value of visibleTxnId.
     */
    public void setVisibleTxnId(long visibleTxnId) {
        Preconditions.checkState(state == IndexState.SHADOW);
        this.visibleTxnId = visibleTxnId;
    }

    public void setShardGroupId(long shardGroupId) {
        this.shardGroupId = shardGroupId;
    }

    public long getShardGroupId() {
        return shardGroupId;
    }

    public void setTakeoverVersion(long takeoverVersion) {
        this.takeoverVersion = takeoverVersion;
    }

    public long getTakeoverVersion() {
        return takeoverVersion;
    }

    public List<Tablet> getTablets() {
        return tablets;
    }

    public List<Long> getTabletIdsInOrder() {
        List<Long> tabletIds = Lists.newArrayListWithCapacity(tablets.size());
        for (Tablet tablet : tablets) {
            tabletIds.add(tablet.getId());
        }
        return tabletIds;
    }

    public Tablet getTablet(long tabletId) {
        return idToTablets.get(tabletId);
    }

    public void clearTabletsForRestore() {
        idToTablets.clear();
        tablets.clear();
    }

    public void addTablet(Tablet tablet, TabletMeta tabletMeta) {
        addTablet(tablet, tabletMeta, true);
    }

    public void addTablet(Tablet tablet, TabletMeta tabletMeta, boolean updateInvertedIndex) {
        idToTablets.put(tablet.getId(), tablet);
        tablets.add(tablet);
        if (updateInvertedIndex) {
            GlobalStateMgr.getCurrentState().getTabletInvertedIndex().addTablet(tablet.getId(), tabletMeta);
        }
    }

    public Tablet removeTablet(long tabletId) {
        Tablet tablet = idToTablets.remove(tabletId);
        if (tablet != null) {
            tablets.remove(tablet);
            GlobalStateMgr.getCurrentState().getTabletInvertedIndex().deleteTablet(tabletId);
        }
        return tablet;
    }

    public void setIdForRestore(long idxMetaId) {
        this.id = idxMetaId;
        this.metaId = idxMetaId;
    }

    public long getId() {
        return id;
    }

    public long getMetaId() {
        return metaId;
    }

    public void setState(IndexState state) {
        this.state = state;
    }

    public IndexState getState() {
        return this.state;
    }

    public long getRowCount() {
        return rowCount;
    }

    public void setRowCount(long rowCount) {
        this.rowCount = rowCount;
    }

    public long getDataSize() {
        return getDataSize(false);
    }

    public long getDataSize(boolean singleReplica) {
        long dataSize = 0;
        for (Tablet tablet : getTablets()) {
            dataSize += tablet.getDataSize(singleReplica);
        }
        return dataSize;
    }

    public long getTabletMaxDataSize() {
        long maxDataSize = 0;
        for (Tablet tablet : getTablets()) {
            maxDataSize = Math.max(maxDataSize, tablet.getDataSize(true));
        }
        return maxDataSize;
    }

    public long getReplicaCount() {
        if (tablets.isEmpty()) {
            return 0L;
        }

        Tablet t = tablets.get(0);
        if (t instanceof LakeTablet) {
            return tablets.size();
        } else {
            Preconditions.checkState(t instanceof LocalTablet);
            long replicaCount = 0;
            for (Tablet tablet : getTablets()) {
                LocalTablet localTablet = (LocalTablet) tablet;
                replicaCount += localTablet.getImmutableReplicas().size();
            }
            return replicaCount;
        }
    }

    public int getTabletOrderIdx(long tabletId) {
        int idx = 0;
        for (Tablet tablet : tablets) {
            if (tablet.getId() == tabletId) {
                return idx;
            }
            idx++;
        }
        return -1;
    }

    public void setBalanceStat(BalanceStat balanceStat) {
        this.balanceStat.set(balanceStat);
    }

    public BalanceStat getBalanceStat() {
        return balanceStat.get();
    }

    public boolean isTabletBalanced() {
        return getBalanceStat().isBalanced();
    }

    public BalanceType getBalanceType() {
        return getBalanceStat().getBalanceType();
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(idToTablets);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof MaterializedIndex)) {
            return false;
        }
        MaterializedIndex other = (MaterializedIndex) obj;
        return idToTablets.equals(other.idToTablets) && state.equals(other.state) && (rowCount == other.rowCount)
                && (visibleTxnId == other.visibleTxnId);
    }

    @Override
    public String toString() {
        StringBuilder buffer = new StringBuilder();
        buffer.append("index id: ").append(id).append("; ");
        buffer.append("index meta id: ").append(metaId).append("; ");
        buffer.append("index state: ").append(state.name()).append("; ");
        buffer.append("shardGroupId: ").append(shardGroupId).append("; ");
        buffer.append("takeoverVersion: ").append(takeoverVersion).append("; ");
        buffer.append("row count: ").append(rowCount).append("; ");
        buffer.append("visibleTxnId: ").append(visibleTxnId).append("; ");
        buffer.append("tablets size: ").append(tablets.size()).append("; ");
        buffer.append("tablets: [");
        for (Tablet tablet : tablets) {
            buffer.append("tablet: ").append(tablet.toString()).append(", ");
        }
        buffer.append("]; ");

        return buffer.toString();
    }

    @Override
    public void gsonPostProcess() {
        // build "idToTablets" from "tablets"
        if (metaId == 0L) {
            metaId = id;
        }
        rebuildTabletIndex();
    }

    /**
     * Shares adjacent tablet range bounds to reduce memory usage.
     * For adjacent tablets where upperBound[i-1] equals lowerBound[i],
     * makes them share the same Tuple object instance.
     *
     * <p>This method validates that adjacent tablet ranges are continuous:
     * the previous tablet's upper bound must equal the current tablet's lower bound,
     * and neither bound can be null.
     *
     * <p>For non-range distribution tables, TabletRange may be null, in which case
     * this method skips processing for those tablets.
     *
     * <p>This method should be called after deserialization or tablet split
     * operations to optimize memory usage.
     *
     * @throws IllegalStateException if adjacent tablet ranges are not continuous
     *         or if any bound is null (when both TabletRanges are non-null)
     */
    public void shareAdjacentTabletRangeBounds() {
        for (int i = 1; i < tablets.size(); i++) {
            Tablet prevTablet = tablets.get(i - 1);
            Tablet currTablet = tablets.get(i);

            TabletRange prevTabletRange = prevTablet.getRange();
            TabletRange currTabletRange = currTablet.getRange();
            // Skip if either TabletRange is null (non-range distribution tables)
            if (prevTabletRange == null || currTabletRange == null) {
                break;
            }

            Range<Tuple> prevRange = prevTabletRange.getRange();
            Range<Tuple> currRange = currTabletRange.getRange();

            Tuple prevUpperBound = prevRange.getUpperBound();
            Tuple currLowerBound = currRange.getLowerBound();

            // Validate range continuity
            if (prevUpperBound == null || currLowerBound == null || !prevUpperBound.equals(currLowerBound)) {
                continue;
            }

            // Share the same Tuple object: use prevUpperBound as the shared bound
            Range<Tuple> newRange = Range.of(
                    prevUpperBound,  // Share the same Tuple object
                    currRange.getUpperBound(),
                    currRange.isLowerBoundIncluded(),
                    currRange.isUpperBoundIncluded());
            currTablet.setRange(new TabletRange(newRange));
        }
    }

    /**
     * Rebuilds the tablet lookup from the persisted tablet list. Uses the same rules as the GSON hook.
     */
    private void rebuildTabletIndex() {
        // build "idToTablets" from "tablets"
        for (Tablet tablet : tablets) {
            idToTablets.put(tablet.getId(), tablet);
        }
        // Share adjacent tablet range bounds to reduce memory usage
        shareAdjacentTabletRangeBounds();
    }

    public MaterializedIndexPB toProto() {
        MaterializedIndexPB.Builder builder = MaterializedIndexPB.newBuilder()
                .setMeta(toMetaObjectProto())
                .setId(id)
                .setMetaId(metaId)
                .setRowCount(rowCount)
                .setShardGroupId(shardGroupId)
                .setTakeoverVersion(takeoverVersion)
                .setShadowWatershedTxnId(shadowWatershedTxnId);
        if (state != null) {
            builder.setState(ProtoEnums.toProto(state, MaterializedIndexPB.State.class));
        }
        if (tablets != null) {
            for (Tablet tablet : tablets) {
                builder.addTablets(tablet.toProto());
            }
        }
        return builder.build();
    }

    public static MaterializedIndex fromProto(MaterializedIndexPB pb) {
        // The same constructor GSON uses.
        MaterializedIndex index = new MaterializedIndex();
        if (pb.hasMeta()) {
            index.fillFromMetaObjectProto(pb.getMeta());
        }
        index.id = pb.getId();
        if (pb.hasMetaId()) {
            index.metaId = pb.getMetaId();
        }
        if (pb.hasState()) {
            index.state = ProtoEnums.fromProto(pb.getState(), pb.getStateValue(),
                    IndexState.class, index.state);
        }
        if (pb.hasRowCount()) {
            index.rowCount = pb.getRowCount();
        }
        index.tablets = new ArrayList<>(pb.getTabletsCount());
        for (TabletPB tablet : pb.getTabletsList()) {
            index.tablets.add(Tablet.fromProto(tablet));
        }
        if (pb.hasShardGroupId()) {
            index.shardGroupId = pb.getShardGroupId();
        }
        if (pb.hasTakeoverVersion()) {
            index.takeoverVersion = pb.getTakeoverVersion();
        }
        if (pb.hasShadowWatershedTxnId()) {
            index.shadowWatershedTxnId = pb.getShadowWatershedTxnId();
        }
        index.rebuildTabletIndex();
        return index;
    }
}
