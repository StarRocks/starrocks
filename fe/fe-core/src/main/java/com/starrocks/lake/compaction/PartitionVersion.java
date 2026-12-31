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
import com.starrocks.persist.proto.PartitionVersionPB;

import java.util.Objects;

public class PartitionVersion {
    static final long INITIAL_VERSION = 0;

    @SerializedName(value = "version")
    private final long version;
    @SerializedName(value = "createTime")
    private final long createTime;

    public PartitionVersion(long version, long createTime) {
        this.version = version;
        this.createTime = createTime;
    }

    public long getVersion() {
        return version;
    }

    public long getCreateTime() {
        return createTime;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        PartitionVersion that = (PartitionVersion) o;
        return version == that.version && createTime == that.createTime;
    }

    @Override
    public int hashCode() {
        return Objects.hash(version, createTime);
    }

    public PartitionVersionPB toProto() {
        return PartitionVersionPB.newBuilder()
                .setVersion(version)
                .setCreateTime(createTime)
                .build();
    }

    public static PartitionVersion fromProto(PartitionVersionPB pb) {
        return new PartitionVersion(pb.hasVersion() ? pb.getVersion() : INITIAL_VERSION,
                pb.hasCreateTime() ? pb.getCreateTime() : System.currentTimeMillis());
    }
}
