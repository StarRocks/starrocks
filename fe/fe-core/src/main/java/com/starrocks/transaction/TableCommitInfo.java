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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/transaction/TableCommitInfo.java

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

import com.google.common.collect.Maps;
import com.google.gson.annotations.SerializedName;
import com.starrocks.common.io.Writable;
import com.starrocks.persist.image.ProtoMaps;
import com.starrocks.persist.proto.TableCommitInfoPB;

import java.util.Map;

public class TableCommitInfo implements Writable {

    @SerializedName("td")
    private long tableId;
    @SerializedName("pc")
    private Map<Long, PartitionCommitInfo> idToPartitionCommitInfo;

    public TableCommitInfo() {
        this.idToPartitionCommitInfo = Maps.newHashMap();
    }

    public TableCommitInfo(long tableId) {
        this.tableId = tableId;
        idToPartitionCommitInfo = Maps.newHashMap();
    }

    public TableCommitInfo(TableCommitInfo tableCommitInfo) {
        this.tableId = tableCommitInfo.tableId;
        this.idToPartitionCommitInfo = Maps.newHashMap();
        if (tableCommitInfo.idToPartitionCommitInfo != null) {
            for (Map.Entry<Long, PartitionCommitInfo> entry : tableCommitInfo.idToPartitionCommitInfo.entrySet()) {
                this.idToPartitionCommitInfo.put(entry.getKey(),
                        entry.getValue() == null ? null : new PartitionCommitInfo(entry.getValue()));
            }
        }
    }

    public long getTableId() {
        return tableId;
    }

    public Map<Long, PartitionCommitInfo> getIdToPartitionCommitInfo() {
        return idToPartitionCommitInfo;
    }

    public void addPartitionCommitInfo(PartitionCommitInfo info) {
        this.idToPartitionCommitInfo.put(info.getPhysicalPartitionId(), info);
    }

    public void removePartition(long partitionId) {
        this.idToPartitionCommitInfo.remove(partitionId);
    }

    public PartitionCommitInfo getPartitionCommitInfo(long partitionId) {
        return this.idToPartitionCommitInfo.get(partitionId);
    }

    public TableCommitInfoPB toProto() {
        TableCommitInfoPB.Builder builder = TableCommitInfoPB.newBuilder();
        builder.setTableId(tableId);
        ProtoMaps.forEachNonNull(idToPartitionCommitInfo, (id, info) -> builder.addPartitionCommitInfos(info.toProto()));
        return builder.build();
    }

    public static TableCommitInfo fromProto(TableCommitInfoPB pb) {
        TableCommitInfo value = new TableCommitInfo();
        value.tableId = pb.getTableId();
        pb.getPartitionCommitInfosList().forEach(info -> value.idToPartitionCommitInfo.put(
                info.getPhysicalPartitionId(), PartitionCommitInfo.fromProto(info)));
        return value;
    }
}
