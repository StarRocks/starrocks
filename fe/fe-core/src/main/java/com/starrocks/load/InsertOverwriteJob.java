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


package com.starrocks.load;

import com.google.gson.annotations.SerializedName;
import com.starrocks.persist.image.ProtoEnums;
import com.starrocks.persist.image.ProtoLists;
import com.starrocks.persist.proto.InsertOverwriteJobPB;
import com.starrocks.sql.ast.InsertStmt;

import java.util.ArrayList;
import java.util.List;

public class InsertOverwriteJob {
    @SerializedName(value = "jobId")
    private long jobId;

    @SerializedName(value = "jobState")
    private InsertOverwriteJobState jobState;

    @SerializedName(value = "sourcePartitionIds")
    private List<Long> sourcePartitionIds;

    @SerializedName(value = "tmpPartitionIds")
    private List<Long> tmpPartitionIds;

    @SerializedName(value = "targetDbId")
    private long targetDbId;

    @SerializedName(value = "targetTableId")
    private long targetTableId;

    @SerializedName(value = "warehouseId")
    private long warehouseId;

    @SerializedName(value = "sourcePartitionNames")
    private List<String> sourcePartitionNames;

    @SerializedName(value = "dynamicOverwrite")
    private boolean dynamicOverwrite = false;

    // Transaction ID for dynamic overwrite, used to identify temp partitions after FE restart.
    // Temp partition name prefix is "txn{txnId}_".
    @SerializedName(value = "txnId")
    private long txnId = -1;

    private transient InsertStmt insertStmt;

    public InsertOverwriteJob() {
    }

    public InsertOverwriteJob(long jobId, InsertStmt insertStmt, long targetDbId,
                              long targetTableId, long warehouseId, boolean dynamicOverwrite) {
        this.jobId = jobId;
        this.insertStmt = insertStmt;
        this.sourcePartitionIds = insertStmt.getTargetPartitionIds();
        this.jobState = InsertOverwriteJobState.OVERWRITE_PENDING;
        this.targetDbId = targetDbId;
        this.targetTableId = targetTableId;
        this.warehouseId = warehouseId;
        this.dynamicOverwrite = dynamicOverwrite;
    }

    // used to replay InsertOverwriteJob
    public InsertOverwriteJob(long jobId, long targetDbId, long targetTableId,
                              List<Long> sourcePartitionIds, boolean dynamicOverwrite) {
        this.jobId = jobId;
        this.targetDbId = targetDbId;
        this.targetTableId = targetTableId;
        this.sourcePartitionIds = sourcePartitionIds;
        this.jobState = InsertOverwriteJobState.OVERWRITE_PENDING;
        this.dynamicOverwrite = dynamicOverwrite;
    }

    public long getJobId() {
        return jobId;
    }

    public void setJobId(long jobId) {
        this.jobId = jobId;
    }

    public InsertOverwriteJobState getJobState() {
        return jobState;
    }

    public void setJobState(InsertOverwriteJobState newState) {
        jobState = newState;
    }

    public List<Long> getSourcePartitionIds() {
        return sourcePartitionIds;
    }

    public void setSourcePartitionIds(List<Long> sourcePartitionIds) {
        this.sourcePartitionIds = sourcePartitionIds;
    }

    public List<String> getSourcePartitionNames() {
        return sourcePartitionNames;
    }

    public void setSourcePartitionNames(List<String> sourcePartitionNames) {
        this.sourcePartitionNames = sourcePartitionNames;
    }

    public List<Long> getTmpPartitionIds() {
        return tmpPartitionIds;
    }

    public void setTmpPartitionIds(List<Long> tmpPartitionIds) {
        this.tmpPartitionIds = tmpPartitionIds;
    }

    public long getTargetDbId() {
        return targetDbId;
    }

    public long getTargetTableId() {
        return targetTableId;
    }

    public boolean isFinished() {
        return jobState == InsertOverwriteJobState.OVERWRITE_SUCCESS
                || jobState == InsertOverwriteJobState.OVERWRITE_FAILED;
    }

    public InsertStmt getInsertStmt() {
        return insertStmt;
    }

    public long getWarehouseId() {
        return warehouseId;
    }

    public boolean isDynamicOverwrite() {
        return dynamicOverwrite;
    }

    public long getTxnId() {
        return txnId;
    }

    public void setTxnId(long txnId) {
        this.txnId = txnId;
    }

    public InsertOverwriteJobPB toProto() {
        InsertOverwriteJobPB.Builder builder = InsertOverwriteJobPB.newBuilder();
        builder.setJobId(jobId);
        if (jobState != null) {
            builder.setJobState(ProtoEnums.toProto(jobState, InsertOverwriteJobPB.State.class));
        }
        if (sourcePartitionIds != null) {
            builder.setSourcePartitionIds(ProtoLists.int64List(sourcePartitionIds));
        }
        if (tmpPartitionIds != null) {
            builder.setTmpPartitionIds(ProtoLists.int64List(tmpPartitionIds));
        }
        builder.setTargetDbId(targetDbId);
        builder.setTargetTableId(targetTableId);
        builder.setWarehouseId(warehouseId);
        if (sourcePartitionNames != null) {
            builder.setSourcePartitionNames(ProtoLists.stringList(sourcePartitionNames));
        }
        builder.setDynamicOverwrite(dynamicOverwrite);
        builder.setTxnId(txnId);
        return builder.build();
    }

    public static InsertOverwriteJob fromProto(InsertOverwriteJobPB pb) {
        InsertOverwriteJob result = new InsertOverwriteJob();
        result.jobId = pb.getJobId();
        if (pb.hasJobState()) {
            result.jobState = ProtoEnums.fromProto(pb.getJobState(), pb.getJobStateValue(),
                    InsertOverwriteJobState.class, InsertOverwriteJobState.OVERWRITE_FAILED);
        }
        if (pb.hasSourcePartitionIds()) {
            result.sourcePartitionIds = new ArrayList<>(pb.getSourcePartitionIds().getValuesList());
        }
        if (pb.hasTmpPartitionIds()) {
            result.tmpPartitionIds = new ArrayList<>(pb.getTmpPartitionIds().getValuesList());
        }
        result.targetDbId = pb.getTargetDbId();
        result.targetTableId = pb.getTargetTableId();
        if (pb.hasWarehouseId()) {
            result.warehouseId = pb.getWarehouseId();
        }
        if (pb.hasSourcePartitionNames()) {
            result.sourcePartitionNames = new ArrayList<>(pb.getSourcePartitionNames().getValuesList());
        }
        if (pb.hasDynamicOverwrite()) {
            result.dynamicOverwrite = pb.getDynamicOverwrite();
        }
        if (pb.hasTxnId()) {
            result.txnId = pb.getTxnId();
        }
        return result;
    }
}
