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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/transaction/PartitionCommitInfo.java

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

package com.starrocks.transaction;

import com.google.common.collect.Lists;
import com.google.gson.annotations.SerializedName;
import com.starrocks.catalog.ColumnId;
import com.starrocks.common.io.Writable;
import com.starrocks.lake.compaction.Quantiles;
import com.starrocks.persist.image.ProtoLists;
import com.starrocks.persist.proto.PartitionCommitInfoPB;
import com.starrocks.persist.proto.StringListPB;
import com.starrocks.proto.TabletStatPB;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

public class PartitionCommitInfo implements Writable {

    @SerializedName(value = "partitionId")
    private long physicalPartitionId;
    @SerializedName(value = "version")
    private long version;

    // For LakeTable, the value of versionTime indicates different circumstances:
    //  = 0 : this partition has not published yet
    //  > 0 : last publish version task succeeded and versionTime is the last execution time
    //
    // A failed attempt is recorded in lastPublishFailureTime instead of by negating this field:
    // versionTime is also the timestamp handed to Partition#updateVisibleVersion, so it must never
    // carry a negative value into the image.
    //
    // For OlapTable, versionTime always greater than 0.
    @SerializedName(value = "versionTime")
    private long versionTime;

    @SerializedName(value = "dataVersion")
    private long dataVersion;

    @SerializedName(value = "versionEpoch")
    private long versionEpoch;

    // For low cardinality string column with global dict
    // TODO(KKS): move invalidDictCacheColumns and validDictCacheColumns to TableCommitInfo
    // Currently, for support FE rollback, we persist the invalidDictCacheColumns in PartitionCommitInfo by json,
    // not TableCommitInfo.

    @SerializedName(value = "invalidColumns")
    private List<ColumnId> invalidDictCacheColumns = Lists.newArrayList();
    @SerializedName(value = "validColumns")
    private List<ColumnId> validDictCacheColumns = Lists.newArrayList();
    @SerializedName(value = "DictCollectedVersion")
    private List<Long> dictCollectedVersions = Lists.newArrayList();

    // Empty identities use collected versions; conflicts go in invalidDictCacheColumns.
    @SerializedName("dictContentIdentities")
    private List<Long> dictContentIdentities = Lists.newArrayList();

    public List<Long> getDictContentIdentities() {
        return dictContentIdentities;
    }

    public void setDictContentIdentities(List<Long> identities) {
        this.dictContentIdentities = identities == null ? Lists.newArrayList() : Lists.newArrayList(identities);
    }

    // compaction score quantiles of lake table
    @SerializedName(value = "compactionScore")
    private Quantiles compactionScore;

    // Per-tablet stats collected during publish: for lake tables from the publish RPC response
    // (range-distribution tablets, and any tablet on first import), for shared-nothing tables
    // from TTabletInfo on first import. Transient (not serialized), leader-only. Consumed for
    // first-load statistics collection and (lake only) real-time reshard triggering.
    //
    // Deliberately an unsynchronized HashMap: exactly one thread may touch a given instance at a
    // time, and that must stay true.
    //  - shared-nothing: written only by the thread finishing the transaction, via
    //    TransactionState.applyPublishTaskTabletStats() under the txn write lock. The thrift
    //    finishTask handlers write to their own PublishVersionTask, never here.
    //  - lake: written only by the publish thread that owns this partition, which happens-before
    //    the finish through the publish CompletableFuture.
    // Writing this map from a thread that does not own it is a bug, not a tuning question - it is
    // what made the publish daemon's snapshot throw ConcurrentModificationException in issue #77595.
    // Leaving it unsynchronized keeps such a mistake loud instead of silently truncating stats.
    private final Map<Long, TabletStatPB> tabletStats = new HashMap<>();

    // Persisted: replaying a double write's commit has to move the next version of the temp partition to the version
    // after it, as the leader did (OlapTableTxnLogApplier.applyCommitLog), not just one past its own; a follower that
    // took the other branch would carry a next version below the visible one into the partition the optimize swaps in,
    // and stall every load to it once it leads.
    @SerializedName(value = "isDoubleWrite")
    private boolean isDoubleWrite = false;

    // Paces the "fail to publish partition" error log for this partition. Deliberately not
    // serialized: it only throttles logging inside one FE process. Races between publish
    // threads can at worst let one extra line through, which is not worth a lock here.
    private long lastPublishErrorLogTime = 0;

    // When the last publish attempt for this partition failed, used to space out retries.
    // Deliberately not serialized: it is in-process retry state, and a leader that has just taken
    // over should attempt a publish immediately rather than inherit a stale back-off.
    private long lastPublishFailureTime = 0;

    // Whether a publish request for this partition's tablets has been sent, see
    // PublishVersionRequest.is_retry_publish. Deliberately not serialized, like lastPublishFailureTime: a leader
    // that has just taken over sends its first request as a first attempt.
    private volatile boolean publishSent = false;

    public PartitionCommitInfo() {

    }

    public PartitionCommitInfo(long physicalPartitionId, long version, long visibleTime) {
        super();
        this.physicalPartitionId = physicalPartitionId;
        this.version = version;
        this.versionTime = visibleTime;
    }

    public PartitionCommitInfo(long physicalPartitionId, long version, long visibleTime,
                               List<ColumnId> invalidDictCacheColumns,
                               List<ColumnId> validDictCacheColumns,
                               List<Long> dictCollectedVersions) {
        super();
        this.physicalPartitionId = physicalPartitionId;
        this.version = version;
        this.versionTime = visibleTime;
        this.invalidDictCacheColumns = invalidDictCacheColumns;
        this.validDictCacheColumns = validDictCacheColumns;
        this.dictCollectedVersions = dictCollectedVersions;
    }

    public PartitionCommitInfo(PartitionCommitInfo partitionCommitInfo) {
        this.physicalPartitionId = partitionCommitInfo.physicalPartitionId;
        this.version = partitionCommitInfo.version;
        this.versionTime = partitionCommitInfo.versionTime;
        this.dataVersion = partitionCommitInfo.dataVersion;
        this.versionEpoch = partitionCommitInfo.versionEpoch;
        this.invalidDictCacheColumns = partitionCommitInfo.invalidDictCacheColumns == null
                ? Lists.newArrayList()
                : Lists.newArrayList(partitionCommitInfo.invalidDictCacheColumns);
        this.validDictCacheColumns = partitionCommitInfo.validDictCacheColumns == null
                ? Lists.newArrayList()
                : Lists.newArrayList(partitionCommitInfo.validDictCacheColumns);
        this.dictCollectedVersions = partitionCommitInfo.dictCollectedVersions == null
                ? Lists.newArrayList()
                : Lists.newArrayList(partitionCommitInfo.dictCollectedVersions);
        setDictContentIdentities(partitionCommitInfo.dictContentIdentities);
        this.compactionScore = partitionCommitInfo.compactionScore == null
                ? null
                : new Quantiles(partitionCommitInfo.compactionScore);
        this.tabletStats.putAll(partitionCommitInfo.tabletStats);
        this.isDoubleWrite = partitionCommitInfo.isDoubleWrite;
    }

    public void setVersionTime(long time) {
        this.versionTime = time;
    }

    // Records a failed publish attempt. versionTime is left alone so it keeps meaning
    // "the time this partition became visible", which is what the txn log appliers read.
    public void markPublishFailed(long now) {
        this.lastPublishFailureTime = now;
    }

    public void markPublishSucceeded(long now) {
        this.lastPublishFailureTime = 0;
        this.versionTime = now;
    }

    // Marks the publish request as sent and returns whether an earlier request was already sent. Call it right
    // before sending, after every check that can still skip the send.
    public boolean getAndMarkPublishSent() {
        boolean sent = publishSent;
        publishSent = true;
        return sent;
    }

    // 0 when the last attempt did not fail.
    public long getLastPublishFailureTime() {
        return lastPublishFailureTime;
    }

    // Returns true at most once per intervalMs. A partition that keeps failing to publish is
    // retried continuously, so logging every failure turns one stuck partition into a steady
    // stream of identical messages.
    public boolean shouldLogPublishError(long now, long intervalMs) {
        if (now - lastPublishErrorLogTime < intervalMs) {
            return false;
        }
        lastPublishErrorLogTime = now;
        return true;
    }

    public long getPhysicalPartitionId() {
        return physicalPartitionId;
    }

    public long getVersion() {
        return version;
    }

    public void setVersion(long version) {
        this.version = version;
    }

    public long getVersionTime() {
        return versionTime;
    }

    public long getDataVersion() {
        return dataVersion;
    }

    public void setDataVersion(long dataVersion) {
        this.dataVersion = dataVersion;
    }

    public long getVersionEpoch() {
        return versionEpoch;
    }

    public void setVersionEpoch(long versionEpoch) {
        this.versionEpoch = versionEpoch;
    }

    public void setIsDoubleWrite(boolean isDoubleWrite) {
        this.isDoubleWrite = isDoubleWrite;
    }

    public boolean isDoubleWrite() {
        return isDoubleWrite;
    }

    public List<ColumnId> getInvalidDictCacheColumns() {
        return invalidDictCacheColumns;
    }

    public List<ColumnId> getValidDictCacheColumns() {
        return validDictCacheColumns;
    }

    public List<Long> getDictCollectedVersions() {
        return dictCollectedVersions;
    }

    /**
     * Takes over the dictionary metadata of another commit info of the same load, one the commit drops or one whose
     * partition may be dropped before the load becomes visible. The listener puts the metadata of a table on one of its
     * partitions only (OlapTableTxnStateListener.preWriteCommitLog), and without it the global dicts of the table are
     * neither invalidated nor advanced when the load becomes visible.
     */
    public void takeDictMetadataFrom(PartitionCommitInfo other) {
        invalidDictCacheColumns.addAll(other.invalidDictCacheColumns);
        if (validDictCacheColumns.isEmpty() && !other.validDictCacheColumns.isEmpty()) {
            validDictCacheColumns.addAll(other.validDictCacheColumns);
            dictCollectedVersions.addAll(other.dictCollectedVersions);
            dictContentIdentities.addAll(other.dictContentIdentities);
        }
    }

    public void setCompactionScore(Quantiles compactionScore) {
        this.compactionScore = compactionScore;
    }

    public Map<Long, TabletStatPB> getTabletStats() {
        return tabletStats;
    }

    // Single entry point for adding stats, so every writer of tabletStats is greppable and can be
    // checked against the single-owner-thread rule documented on the field.
    public void putAllTabletStats(@Nullable Map<Long, TabletStatPB> stats) {
        if (stats == null) {
            return;
        }
        // Lake entries come straight off a publish RPC response; every consumer null-checks the
        // value, so drop null stats here instead of storing them.
        stats.forEach((tabletId, stat) -> {
            if (stat != null) {
                tabletStats.put(tabletId, stat);
            }
        });
    }

    @Nullable
    public Quantiles getCompactionScore() {
        return compactionScore;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder("partitionId=");
        sb.append(physicalPartitionId);
        sb.append(", version=").append(version);
        sb.append(", versionTime=").append(versionTime);
        sb.append(", isDoubleWrite=").append(isDoubleWrite);
        return sb.toString();
    }

    public PartitionCommitInfoPB toProto() {
        PartitionCommitInfoPB.Builder builder = PartitionCommitInfoPB.newBuilder();
        builder.setPhysicalPartitionId(physicalPartitionId);
        builder.setVersion(version);
        builder.setVersionTime(versionTime);
        builder.setDataVersion(dataVersion);
        builder.setVersionEpoch(versionEpoch);
        builder.setIsDoubleWrite(isDoubleWrite);
        if (invalidDictCacheColumns != null) {
            builder.setInvalidDictCacheColumns(StringListPB.newBuilder().addAllValues(invalidDictCacheColumns.stream()
                    .filter(Objects::nonNull).map(ColumnId::getId).filter(Objects::nonNull).collect(Collectors.toList())));
        }
        if (validDictCacheColumns != null) {
            builder.setValidDictCacheColumns(StringListPB.newBuilder().addAllValues(validDictCacheColumns.stream()
                    .filter(Objects::nonNull).map(ColumnId::getId).filter(Objects::nonNull).collect(Collectors.toList())));
        }
        if (dictCollectedVersions != null) {
            builder.setDictCollectedVersions(ProtoLists.int64List(dictCollectedVersions));
        }
        if (dictContentIdentities != null) {
            builder.setDictContentIdentities(ProtoLists.nullableInt64List(dictContentIdentities));
        }
        if (compactionScore != null) {
            builder.setCompactionScore(compactionScore.toProto());
        }
        return builder.build();
    }

    public static PartitionCommitInfo fromProto(PartitionCommitInfoPB pb) {
        PartitionCommitInfo value = new PartitionCommitInfo();
        value.physicalPartitionId = pb.getPhysicalPartitionId();
        if (pb.hasVersion()) {
            value.version = pb.getVersion();
        }
        if (pb.hasVersionTime()) {
            value.versionTime = pb.getVersionTime();
        }
        if (pb.hasDataVersion()) {
            value.dataVersion = pb.getDataVersion();
        }
        if (pb.hasVersionEpoch()) {
            value.versionEpoch = pb.getVersionEpoch();
        }
        if (pb.hasIsDoubleWrite()) {
            value.isDoubleWrite = pb.getIsDoubleWrite();
        }
        // Missing dictionary fields keep the constructor's empty lists, matching V2 image loading.
        if (pb.hasInvalidDictCacheColumns()) {
            value.invalidDictCacheColumns = pb.getInvalidDictCacheColumns().getValuesList().stream()
                    .map(ColumnId::create).collect(Collectors.toList());
        }
        if (pb.hasValidDictCacheColumns()) {
            value.validDictCacheColumns = pb.getValidDictCacheColumns().getValuesList().stream()
                    .map(ColumnId::create).collect(Collectors.toList());
        }
        if (pb.hasDictCollectedVersions()) {
            value.dictCollectedVersions = new ArrayList<>(pb.getDictCollectedVersions().getValuesList());
        }
        if (pb.hasCompactionScore()) {
            value.compactionScore = Quantiles.fromProto(pb.getCompactionScore());
        }
        if (pb.hasDictContentIdentities()) {
            value.dictContentIdentities = ProtoLists.toNullableLongs(pb.getDictContentIdentities());
        }
        return value;
    }
}
