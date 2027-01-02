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

package com.starrocks.statistic;

import com.google.gson.annotations.SerializedName;
import com.starrocks.common.io.Writable;
import com.starrocks.persist.image.ProtoDateTimes;
import com.starrocks.persist.image.ProtoEnums;
import com.starrocks.persist.image.ProtoMaps;
import com.starrocks.persist.proto.AnalyzeTypePB;
import com.starrocks.persist.proto.ExternalHistogramStatsMetaPB;

import java.time.LocalDateTime;
import java.util.Map;

public class ExternalHistogramStatsMeta implements Writable {
    @SerializedName("catalogName")
    private String catalogName;
    @SerializedName("dbName")
    private String dbName;

    @SerializedName("tableName")
    private String tableName;

    @SerializedName("column")
    private String column;

    @SerializedName("type")
    private StatsConstants.AnalyzeType type;

    @SerializedName("updateTime")
    private LocalDateTime updateTime;

    @SerializedName("properties")
    private Map<String, String> properties;

    // The table UUID resolved on the leader at analyze time. It is the key used by the connector
    // statistics cache, so persisting it lets followers invalidate the cache during journal replay
    // without resolving external table metadata (which may block on HMS/object storage).
    // May be null for journals written before this field was introduced (see replay fallback).
    @SerializedName("tableUUID")
    private String tableUUID;

    public ExternalHistogramStatsMeta(String catalogName, String dbName, String tableName, String column,
                                      StatsConstants.AnalyzeType type,
                                      LocalDateTime updateTime,
                                      Map<String, String> properties) {
        this.catalogName = catalogName;
        this.dbName = dbName;
        this.tableName = tableName;
        this.column = column;
        this.type = type;
        this.updateTime = updateTime;
        this.properties = properties;
    }

    public String getCatalogName() {
        return catalogName;
    }

    public String getDbName() {
        return dbName;
    }

    public String getTableName() {
        return tableName;
    }

    public String getColumn() {
        return column;
    }

    public String getTableUUID() {
        return tableUUID;
    }

    public void setTableUUID(String tableUUID) {
        this.tableUUID = tableUUID;
    }

    public StatsConstants.AnalyzeType getType() {
        return type;
    }

    public LocalDateTime getUpdateTime() {
        return updateTime;
    }

    public Map<String, String> getProperties() {
        return properties;
    }

    public ExternalHistogramStatsMetaPB toProto() {
        ExternalHistogramStatsMetaPB.Builder builder = ExternalHistogramStatsMetaPB.newBuilder();
        if (catalogName != null) {
            builder.setCatalogName(catalogName);
        }
        if (dbName != null) {
            builder.setDbName(dbName);
        }
        if (tableName != null) {
            builder.setTableName(tableName);
        }
        if (column != null) {
            builder.setColumn(column);
        }
        if (type != null) {
            builder.setType(ProtoEnums.toProto(type, AnalyzeTypePB.class, "ANALYZE_"));
        }
        if (updateTime != null) {
            builder.setUpdateTime(ProtoDateTimes.toEpochSecond(updateTime));
        }
        if (properties != null) {
            builder.setProperties(ProtoMaps.toStringMapProto(properties));
        }
        if (tableUUID != null) {
            builder.setTableUuid(tableUUID);
        }
        return builder.build();
    }

    // A protobuf constructor leaves the existing GSON construction path unchanged.
    private ExternalHistogramStatsMeta(ExternalHistogramStatsMetaPB pb) {
        if (pb.hasCatalogName()) {
            catalogName = pb.getCatalogName();
        }
        if (pb.hasDbName()) {
            dbName = pb.getDbName();
        }
        if (pb.hasTableName()) {
            tableName = pb.getTableName();
        }
        if (pb.hasColumn()) {
            column = pb.getColumn();
        }
        if (pb.hasType()) {
            type = ProtoEnums.fromProto(pb.getType(), pb.getTypeValue(),
                    StatsConstants.AnalyzeType.class, "ANALYZE_", type);
        }
        if (pb.hasUpdateTime()) {
            updateTime = ProtoDateTimes.fromEpochSecond(pb.getUpdateTime());
        }
        if (pb.hasProperties()) {
            properties = ProtoMaps.fromStringMapProto(pb.getProperties());
        }
        if (pb.hasTableUuid()) {
            tableUUID = pb.getTableUuid();
        }
    }

    public static ExternalHistogramStatsMeta fromProto(ExternalHistogramStatsMetaPB pb) {
        return new ExternalHistogramStatsMeta(pb);
    }
}
