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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/catalog/RandomDistributionInfo.java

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
import com.google.common.collect.Lists;
import com.google.gson.annotations.SerializedName;
import com.starrocks.persist.proto.DistributionInfoPB;
import com.starrocks.persist.proto.RandomDistributionInfoPB;
import com.starrocks.sql.ast.DistributionDesc;
import com.starrocks.sql.ast.RandomDistributionDesc;

import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * Random partition.
 */
public class RandomDistributionInfo extends DistributionInfo {

    @SerializedName("b")
    private int bucketNum;

    public RandomDistributionInfo() {
        super();
    }

    public RandomDistributionInfo(int bucketNum) {
        super(DistributionInfoType.RANDOM);
        this.bucketNum = bucketNum;
    }

    @Override
    protected void fillProtoVariant(DistributionInfoPB.Builder builder) {
        builder.setKind(DistributionInfoPB.Kind.RANDOM)
                .setRandom(RandomDistributionInfoPB.newBuilder().setBucketNum(bucketNum));
    }

    void fillFromVariantProto(RandomDistributionInfoPB pb) {
        if (pb.hasBucketNum()) {
            bucketNum = pb.getBucketNum();
        }
    }

    @Override
    public DistributionDesc toDistributionDesc(Map<ColumnId, Column> schema) {
        return new RandomDistributionDesc(bucketNum);
    }

    @Override
    public boolean supportColocate() {
        return false;
    }

    @Override
    public int getBucketNum() {
        return bucketNum;
    }

    @Override
    public void setBucketNum(int bucketNum) {
        this.bucketNum = bucketNum;
    }

    @Override
    public RandomDistributionInfo copy() {
        return new RandomDistributionInfo(bucketNum);
    }

    @Override
    public String toSql(Map<ColumnId, Column> schema) {
        StringBuilder builder = new StringBuilder();
        builder.append("DISTRIBUTED BY RANDOM");
        if (bucketNum > 0) {
            builder.append(" BUCKETS ").append(bucketNum);
        }
        return builder.toString();
    }




    @Override
    public List<ColumnId> getDistributionColumns() {
        return Collections.emptyList();
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(type, bucketNum);
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }

        if (!(other instanceof RandomDistributionInfo)) {
            return false;
        }

        RandomDistributionInfo randomDistributionInfo = (RandomDistributionInfo) other;

        return type == randomDistributionInfo.type
                && bucketNum == randomDistributionInfo.bucketNum;
    }

    public HashDistributionInfo toHashDistributionInfo(List<Column> baseSchema) {
        List<Column> keyColumns = Lists.newArrayList();
        for (Column column : baseSchema) {
            if (column.isKey()) {
                keyColumns.add(column);
            }
        }
        HashDistributionInfo hashDistributionInfo = new HashDistributionInfo(bucketNum, keyColumns);
        return hashDistributionInfo;
    }
}
