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

package com.starrocks.connector.iceberg;

import com.starrocks.connector.PartitionInfo;

import java.util.concurrent.TimeUnit;

public class Partition implements PartitionInfo {
    private final long modifiedTime;
    private final long version;
    private int specId;
    // Row counts from the Iceberg PARTITIONS metadata table. recordCount is the pre-delete live-data-file row
    // count; the delete counts track rows logically removed by MOR delete files. -1 means unknown (metadata
    // did not carry it). Used by bounded-cost statistics collection to extrapolate a truncated sample back to
    // the full partition, and to gate that extrapolation when deletes make record_count unreliable as a
    // live-row total (see IcebergPartitionTraits#getPartitionRowCounts).
    private long recordCount = -1;
    private long positionDeleteRecordCount = -1;
    private long equalityDeleteRecordCount = -1;
    // Live data files and their total size, also from the PARTITIONS table; -1 when unknown. Lets statistics
    // collection size a query covering several partitions against the scan caps before it runs.
    private long dataFileCount = -1;
    private long dataFileSizeInBytes = -1;

    @Override
    public long getModifiedTime() {
        return modifiedTime;
    }

    public long getRecordCount() {
        return recordCount;
    }

    public void setRecordCount(long recordCount) {
        this.recordCount = recordCount;
    }

    public long getPositionDeleteRecordCount() {
        return positionDeleteRecordCount;
    }

    public void setPositionDeleteRecordCount(long positionDeleteRecordCount) {
        this.positionDeleteRecordCount = positionDeleteRecordCount;
    }

    public long getEqualityDeleteRecordCount() {
        return equalityDeleteRecordCount;
    }

    public void setEqualityDeleteRecordCount(long equalityDeleteRecordCount) {
        this.equalityDeleteRecordCount = equalityDeleteRecordCount;
    }

    public long getDataFileCount() {
        return dataFileCount;
    }

    public void setDataFileCount(long dataFileCount) {
        this.dataFileCount = dataFileCount;
    }

    public long getDataFileSizeInBytes() {
        return dataFileSizeInBytes;
    }

    public void setDataFileSizeInBytes(long dataFileSizeInBytes) {
        this.dataFileSizeInBytes = dataFileSizeInBytes;
    }

    @Override
    public long getVersion() {
        return version;
    }

    @Override
    public TimeUnit getModifiedTimeUnit() {
        return TimeUnit.MICROSECONDS;
    }

    public int getSpecId() {
        return specId;
    }

    public Partition(long modifiedTime) {
        this(modifiedTime, modifiedTime, -1);
    }

    public Partition(long modifiedTime, int specId) {
        this(modifiedTime, modifiedTime, specId);
    }

    public Partition(long modifiedTime, long version) {
        this(modifiedTime, version, -1);
    }

    public Partition(long modifiedTime, long version, int specId) {
        this.modifiedTime = modifiedTime;
        this.version = version;
        this.specId = specId;
    }
}
