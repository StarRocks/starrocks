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

package com.starrocks.lake.compaction;

import com.google.gson.annotations.SerializedName;
import com.starrocks.persist.proto.CompactionTxnCommitAttachmentPB;
import com.starrocks.persist.proto.TxnCommitAttachmentPB;
import com.starrocks.transaction.TransactionState;
import com.starrocks.transaction.TxnCommitAttachment;

public class CompactionTxnCommitAttachment extends TxnCommitAttachment {
    @SerializedName("fc")
    private boolean forceCommit = false;
    @SerializedName("ds")
    private boolean unshare = false;

    public CompactionTxnCommitAttachment() {
        super(TransactionState.LoadJobSourceType.LAKE_COMPACTION);
        this.forceCommit = false;
        this.unshare = false;
    }

    public CompactionTxnCommitAttachment(boolean forceCommit) {
        this(forceCommit, false);
    }

    public CompactionTxnCommitAttachment(boolean forceCommit, boolean unshare) {
        super(TransactionState.LoadJobSourceType.LAKE_COMPACTION);
        this.forceCommit = forceCommit;
        this.unshare = unshare;
    }

    public boolean getForceCommit() {
        return forceCommit;
    }

    public boolean isUnshare() {
        return unshare;
    }


    @Override
    protected void fillProtoVariant(TxnCommitAttachmentPB.Builder parent) {
        CompactionTxnCommitAttachmentPB.Builder builder = CompactionTxnCommitAttachmentPB.newBuilder();
        builder.setForceCommit(forceCommit);
        builder.setUnshare(unshare);
        parent.setKind(TxnCommitAttachmentPB.Kind.COMPACTION).setCompaction(builder);
    }

    @Override
    protected void fillFromVariantProto(TxnCommitAttachmentPB parent) {
        CompactionTxnCommitAttachmentPB pb = parent.getCompaction();
        if (pb.hasForceCommit()) {
            forceCommit = pb.getForceCommit();
        }
        if (pb.hasUnshare()) {
            unshare = pb.getUnshare();
        }
    }
}
