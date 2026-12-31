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

package com.starrocks.catalog;

import com.google.common.base.Preconditions;
import com.google.common.collect.Range;
import com.google.gson.annotations.SerializedName;
import com.google.protobuf.ByteString;
import com.starrocks.common.util.RangeUtils;
import com.starrocks.lake.DataCacheInfo;
import com.starrocks.persist.gson.GsonPostProcessable;
import com.starrocks.persist.gson.GsonPreProcessable;
import com.starrocks.persist.proto.RecyclePartitionInfoPB;
import com.starrocks.persist.proto.RecycleRangePartitionInfoPB;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInput;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;

public class RecycleRangePartitionInfo extends RecyclePartitionInfoV2 implements GsonPreProcessable,
        GsonPostProcessable {

    private Range<PartitionKey> range;
    // because Range<PartitionKey> and PartitionKey can not be serialized by gson
    // ATTN: call preSerialize before serialization and postDeserialized after deserialization
    @SerializedName(value = "serializedRange")
    private byte[] serializedRange;

    public RecycleRangePartitionInfo(long dbId, long tableId, Partition partition, Range<PartitionKey> range,
                                     DataProperty dataProperty, short replicationNum,
                                     DataCacheInfo dataCacheInfo) {
        super(dbId, tableId, partition, dataProperty, replicationNum, dataCacheInfo);
        this.range = range;
    }

    @Override
    public Range<PartitionKey> getRange() {
        return range;
    }

    private byte[] serializeRange(Range<PartitionKey> range) throws IOException {
        ByteArrayOutputStream stream = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(stream);
        RangeUtils.writeRange(dos, range);
        return stream.toByteArray();
    }

    private Range<PartitionKey> deserializeRange(byte[] serializedRange) throws IOException {
        InputStream inputStream = new ByteArrayInputStream(serializedRange);
        DataInput dataInput = new DataInputStream(inputStream);
        return RangeUtils.readRange(dataInput);
    }

    @Override
    public void gsonPreProcess() throws IOException {
        serializedRange = serializeRange(range);
    }

    @Override
    public void gsonPostProcess() throws IOException {
        range = deserializeRange(serializedRange);
    }

    @Override
    protected RecyclePartitionInfoPB.Kind protoKind() {
        return RecyclePartitionInfoPB.Kind.RECYCLE_RANGE_PARTITION_INFO;
    }

    @Override
    protected void fillProtoVariant(RecyclePartitionInfoPB.Builder builder) throws IOException {
        // RangeUtils has a wire representation for the null range used by legacy recycled partitions.
        builder.setRange(RecycleRangePartitionInfoPB.newBuilder().setRange(ByteString.copyFrom(serializeRange(range))));
    }

    @Override
    protected void fillFromVariantProto(RecyclePartitionInfoPB pb) throws IOException {
        Preconditions.checkArgument(pb.hasRange() && pb.getRange().hasRange(), "missing recycled partition range");
        range = RangePartitionInfo.fromProtoRange(pb.getRange().getRange());
    }
}
