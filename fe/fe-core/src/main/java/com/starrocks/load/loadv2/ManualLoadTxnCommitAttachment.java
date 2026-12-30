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


package com.starrocks.load.loadv2;

import com.google.gson.annotations.SerializedName;
import com.starrocks.persist.proto.ManualLoadTxnCommitAttachmentPB;
import com.starrocks.persist.proto.TxnCommitAttachmentPB;
import com.starrocks.thrift.TManualLoadTxnCommitAttachment;
import com.starrocks.transaction.TransactionState;
import com.starrocks.transaction.TxnCommitAttachment;

public class ManualLoadTxnCommitAttachment extends TxnCommitAttachment {
    @SerializedName("ls")
    private long loadedRows;
    @SerializedName("fr")
    private long filteredRows;
    // Persisted with the transaction so that a stream load task replayed from it keeps the counters.
    @SerializedName("us")
    private long unselectedRows;
    // -1 when unknown: the backend did not send it, or the attachment was persisted without it
    @SerializedName("rb")
    private long receivedBytes = -1;
    @SerializedName("lb")
    private long loadedBytes;
    // optional
    @SerializedName("eu")
    private String errorLogUrl;
    @SerializedName("bt")
    private long beginTxnTime;
    @SerializedName("pt")
    private long planTime;
    @SerializedName("rt")
    private long receiveDataTime;

    public ManualLoadTxnCommitAttachment() {
        super(TransactionState.LoadJobSourceType.BACKEND_STREAMING);
    }

    public ManualLoadTxnCommitAttachment(TManualLoadTxnCommitAttachment tManualLoadTxnCommitAttachment) {
        super(TransactionState.LoadJobSourceType.BACKEND_STREAMING);
        this.loadedRows = tManualLoadTxnCommitAttachment.getLoadedRows();
        this.loadedBytes = tManualLoadTxnCommitAttachment.getLoadedBytes();
        if (tManualLoadTxnCommitAttachment.isSetReceivedBytes()) {
            this.receivedBytes = tManualLoadTxnCommitAttachment.getReceivedBytes();
        }
        this.filteredRows = tManualLoadTxnCommitAttachment.getFilteredRows();
        this.unselectedRows = tManualLoadTxnCommitAttachment.getUnselectedRows();
        if (tManualLoadTxnCommitAttachment.isSetErrorLogUrl()) {
            this.errorLogUrl = tManualLoadTxnCommitAttachment.getErrorLogUrl();
        }
        this.beginTxnTime = tManualLoadTxnCommitAttachment.getBeginTxnTime();
        this.planTime = tManualLoadTxnCommitAttachment.getPlanTime();
        this.receiveDataTime = tManualLoadTxnCommitAttachment.getReceiveDataTime();
    }

    public long getLoadedRows() {
        return loadedRows;
    }

    public long getReceivedBytes() {
        return receivedBytes;
    }

    public long getLoadedBytes() {
        return loadedBytes;
    }

    public long getFilteredRows() {
        return filteredRows;
    }

    public long getUnselectedRows() {
        return unselectedRows;
    }

    public String getErrorLogUrl() {
        return errorLogUrl;
    }

    public long getBeginTxnTime() {
        return beginTxnTime;
    }

    public long getPlanTime() {
        return planTime;
    }

    public long getReceiveDataTime() {
        return receiveDataTime;
    }




    @Override
    protected void fillProtoVariant(TxnCommitAttachmentPB.Builder parent) {
        ManualLoadTxnCommitAttachmentPB.Builder builder = ManualLoadTxnCommitAttachmentPB.newBuilder();
        builder.setLoadedRows(loadedRows);
        builder.setFilteredRows(filteredRows);
        builder.setUnselectedRows(unselectedRows);
        builder.setReceivedBytes(receivedBytes);
        builder.setLoadedBytes(loadedBytes);
        builder.setBeginTxnTime(beginTxnTime);
        builder.setPlanTime(planTime);
        builder.setReceiveDataTime(receiveDataTime);
        if (errorLogUrl != null) {
            builder.setErrorLogUrl(errorLogUrl);
        }
        parent.setKind(TxnCommitAttachmentPB.Kind.MANUAL_LOAD).setManualLoad(builder);
    }

    @Override
    protected void fillFromVariantProto(TxnCommitAttachmentPB parent) {
        ManualLoadTxnCommitAttachmentPB pb = parent.getManualLoad();
        if (pb.hasLoadedRows()) {
            loadedRows = pb.getLoadedRows();
        }
        if (pb.hasFilteredRows()) {
            filteredRows = pb.getFilteredRows();
        }
        if (pb.hasUnselectedRows()) {
            unselectedRows = pb.getUnselectedRows();
        }
        if (pb.hasReceivedBytes()) {
            receivedBytes = pb.getReceivedBytes();
        }
        if (pb.hasLoadedBytes()) {
            loadedBytes = pb.getLoadedBytes();
        }
        if (pb.hasBeginTxnTime()) {
            beginTxnTime = pb.getBeginTxnTime();
        }
        if (pb.hasPlanTime()) {
            planTime = pb.getPlanTime();
        }
        if (pb.hasReceiveDataTime()) {
            receiveDataTime = pb.getReceiveDataTime();
        }
        if (pb.hasErrorLogUrl()) {
            errorLogUrl = pb.getErrorLogUrl();
        }
    }
}
