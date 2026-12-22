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

package com.starrocks.task;

import com.google.common.hash.Hashing;
import com.starrocks.thrift.TReplicateSnapshotRequest;
import com.starrocks.thrift.TSnapshotInfo;
import com.starrocks.thrift.TTabletType;
import com.starrocks.thrift.TTaskType;

import java.util.List;

public class ReplicateSnapshotTask extends AgentTask {
    private final long transactionId;

    private final TTabletType tabletType;
    private final int schemaHash;
    private final long visibleVersion;
    private final long dataVersion;

    private final String srcToken;
    private final long srcTabletId;
    private final TTabletType srcTabletType;
    private final int srcSchemaHash;
    private final long srcVisibleVersion;
    private final List<TSnapshotInfo> srcSnapshotInfos;
    private final byte[] encryptionMeta;

    // for lake
    private final long virtualTabletId;
    private final long srcDbId;
    private final long srcTableId;
    private final long srcPartitionId;
    // Full path of source partition (only set for S3 storage when FE provides the full path)
    private final String srcPartitionFullPath;

    public ReplicateSnapshotTask(long backendId, long dbId, long tableId, long partitionId, long indexId, long tabletId,
            TTabletType tabletType, long transactionId, int schemaHash, long visibleVersion, long dataVersion,
            String srcToken, long srcTabletId, TTabletType srcTabletType, int srcSchemaHash,
            long srcVisibleVersion, List<TSnapshotInfo> srcSnapshotInfos, byte[] encryptionMeta) {
        super(null, backendId, TTaskType.REPLICATE_SNAPSHOT, dbId, tableId, partitionId, indexId, tabletId, tabletId,
                System.currentTimeMillis());
        this.transactionId = transactionId;
        this.tabletType = tabletType;
        this.schemaHash = schemaHash;
        this.visibleVersion = visibleVersion;
        this.dataVersion = dataVersion;
        this.srcToken = srcToken;
        this.srcTabletId = srcTabletId;
        this.srcTabletType = srcTabletType;
        this.srcSchemaHash = srcSchemaHash;
        this.srcVisibleVersion = srcVisibleVersion;
        this.srcSnapshotInfos = srcSnapshotInfos;
        this.encryptionMeta = encryptionMeta;

        this.virtualTabletId = -1;
        this.srcDbId = -1;
        this.srcTableId = -1;
        this.srcPartitionId = -1;
        this.srcPartitionFullPath = null;
    }

    // Both BE deduplication and FE finish reports use the signature. A retry must not consume a report
    // from an aborted transaction, while redispatching the same transaction after failover must stay idempotent.
    private static long lakeTaskSignature(long transactionId, long tabletId) {
        return Hashing.murmur3_128().newHasher().putLong(transactionId).putLong(tabletId).hash().asLong();
    }

    // for lake
    public ReplicateSnapshotTask(long backendId, long dbId, long tableId, long partitionId, long indexId,
                                          long tabletId, TTabletType tabletType, long transactionId,
                                          int schemaHash, long visibleVersion, long dataVersion,
                                          long srcTabletId, TTabletType srcTabletType,
                                          int srcSchemaHash, long srcVisibleVersion,
                                          byte[] encryptionMeta, long virtualTabletId,
                                          long srcDbId, long srcTableId, long srcPartitionId,
                                          String srcPartitionFullPath) {
        this(backendId, dbId, tableId, partitionId, indexId, tabletId, tabletType, transactionId,
                schemaHash, visibleVersion, dataVersion, srcTabletId, srcTabletType, srcSchemaHash,
                srcVisibleVersion, encryptionMeta, virtualTabletId, srcDbId, srcTableId, srcPartitionId,
                srcPartitionFullPath, true);
    }

    // for lake
    public ReplicateSnapshotTask(long backendId, long dbId, long tableId, long partitionId, long indexId,
                                          long tabletId, TTabletType tabletType, long transactionId,
                                          int schemaHash, long visibleVersion, long dataVersion,
                                          long srcTabletId, TTabletType srcTabletType,
                                          int srcSchemaHash, long srcVisibleVersion,
                                          byte[] encryptionMeta, long virtualTabletId,
                                          long srcDbId, long srcTableId, long srcPartitionId,
                                          String srcPartitionFullPath, boolean useTransactionScopedSignature) {
        super(null, backendId, TTaskType.REPLICATE_SNAPSHOT, dbId, tableId, partitionId, indexId, tabletId,
                useTransactionScopedSignature ? lakeTaskSignature(transactionId, tabletId) : tabletId,
                System.currentTimeMillis());
        this.transactionId = transactionId;
        this.tabletType = tabletType;
        this.schemaHash = schemaHash;
        this.visibleVersion = visibleVersion;
        this.dataVersion = dataVersion;
        this.srcTabletId = srcTabletId;
        this.srcTabletType = srcTabletType;
        this.srcSchemaHash = srcSchemaHash;
        this.srcVisibleVersion = srcVisibleVersion;
        this.encryptionMeta = encryptionMeta;
        this.virtualTabletId = virtualTabletId;
        this.srcDbId = srcDbId;
        this.srcTableId = srcTableId;
        this.srcPartitionId = srcPartitionId;
        this.srcPartitionFullPath = srcPartitionFullPath;

        this.srcToken = null;
        this.srcSnapshotInfos = null;
    }

    public TReplicateSnapshotRequest toThrift() {
        TReplicateSnapshotRequest request = new TReplicateSnapshotRequest();
        request.setTransaction_id(transactionId);

        request.setTable_id(tableId);
        request.setPartition_id(partitionId);
        request.setTablet_id(tabletId);
        request.setTablet_type(tabletType);
        request.setSchema_hash(schemaHash);
        request.setVisible_version(visibleVersion);
        request.setData_version(dataVersion);

        request.setSrc_token(srcToken);
        request.setSrc_tablet_id(srcTabletId);
        request.setSrc_tablet_type(srcTabletType);
        request.setSrc_schema_hash(srcSchemaHash);
        request.setSrc_visible_version(srcVisibleVersion);
        request.setSrc_snapshot_infos(srcSnapshotInfos);
        request.setEncryption_meta(encryptionMeta);

        request.setVirtual_tablet_id(virtualTabletId);
        request.setSrc_db_id(srcDbId);
        request.setSrc_table_id(srcTableId);
        request.setSrc_partition_id(srcPartitionId);

        // Full path of source partition (only set when partitioned prefix is enabled)
        if (srcPartitionFullPath != null) {
            request.setSrc_partition_full_path(srcPartitionFullPath);
        }

        return request;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append("transaction id: ").append(transactionId);
        sb.append(", tablet id: ").append(tabletId).append(", tablet type: ").append(tabletType);
        sb.append(", schema hash: ").append(schemaHash);
        sb.append(", visible version: ").append(visibleVersion);
        sb.append(", data version: ").append(dataVersion);
        sb.append(", src token: ").append(srcToken).append(", src tablet id: ").append(srcTabletId);
        sb.append(", src tablet type:").append(srcTabletType).append(", src schema hash: ").append(srcSchemaHash);
        sb.append(", src visible version: ").append(srcVisibleVersion);
        sb.append(", src snapshot infos: ").append(srcSnapshotInfos);
        sb.append(", dest backend: ").append(backendId);
        sb.append(", src db id: ").append(srcDbId);
        sb.append(", src table id: ").append(srcTableId);
        sb.append(", src partition id: ").append(srcPartitionId);
        sb.append(", src partition full path: ").append(srcPartitionFullPath);
        return sb.toString();
    }
}