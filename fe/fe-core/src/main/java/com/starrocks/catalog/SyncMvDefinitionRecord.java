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

import com.google.gson.annotations.SerializedName;
import com.starrocks.persist.proto.SyncMvDefinitionRecordPB;
import com.starrocks.type.AggStateDesc;
import com.starrocks.type.ArrayType;
import com.starrocks.type.MapType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.ScalarType;
import com.starrocks.type.StructField;
import com.starrocks.type.StructType;
import com.starrocks.type.Type;

import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

/**
 * What a synchronous materialized view remembers about the CREATE statement it was built from: the sql_mode the
 * statement was parsed with and, for each MV column with a define expression, the result type it had then.
 * Types are kept as canonical strings so that a later re-analysis can be compared against them.
 */
public class SyncMvDefinitionRecord {
    @SerializedName("sqlMode")
    private final long sqlMode;

    // lower-cased column name (shadow prefix removed) -> recorded type
    @SerializedName("resultTypes")
    private final Map<String, String> resultTypes;

    public SyncMvDefinitionRecord(long sqlMode, Map<String, String> resultTypes) {
        this.sqlMode = sqlMode;
        this.resultTypes = new HashMap<>();
        resultTypes.forEach((name, type) -> this.resultTypes.put(normalize(name), type));
    }

    public static SyncMvDefinitionRecord capture(long sqlMode, List<Column> mvColumns) {
        Map<String, String> types = new HashMap<>();
        for (Column column : mvColumns) {
            if (column.getDefineExpr() != null) {
                types.put(column.getName(), recordedType(column.getDefineExpr().getType()));
            }
        }
        return new SyncMvDefinitionRecord(sqlMode, types);
    }

    public static SyncMvDefinitionRecord fromProto(SyncMvDefinitionRecordPB pb) {
        return new SyncMvDefinitionRecord(pb.getSqlMode(), pb.getResultTypesMap());
    }

    public SyncMvDefinitionRecordPB toProto() {
        return SyncMvDefinitionRecordPB.newBuilder().setSqlMode(sqlMode).putAllResultTypes(resultTypes).build();
    }

    public long getSqlMode() {
        return sqlMode;
    }

    @Nullable
    public String getResultType(String columnName) {
        return resultTypes.get(normalize(columnName));
    }

    /**
     * Canonical form of a type: VARCHAR and CHAR carry no length, decimals keep precision and scale, and an
     * aggregate state type is followed by "|fn(T1,T2)->R", plus " nullable" when the result may be null.
     */
    public static String recordedType(Type type) {
        StringBuilder sb = new StringBuilder(structure(type));
        AggStateDesc desc = type.getAggStateDesc();
        if (desc != null) {
            sb.append('|').append(desc.getFunctionName()).append('(')
                    .append(desc.getArgTypes().stream().map(SyncMvDefinitionRecord::recordedType)
                            .collect(Collectors.joining(",")))
                    .append(")->").append(recordedType(desc.getReturnType()));
            if (desc.getResultNullable()) {
                sb.append(" nullable");
            }
        }
        return sb.toString();
    }

    private static String structure(Type type) {
        if (type.isArrayType()) {
            return "ARRAY<" + recordedType(((ArrayType) type).getItemType()) + ">";
        }
        if (type.isMapType()) {
            MapType mapType = (MapType) type;
            return "MAP<" + recordedType(mapType.getKeyType()) + "," + recordedType(mapType.getValueType()) + ">";
        }
        if (type.isStructType()) {
            return "STRUCT<" + ((StructType) type).getFields().stream()
                    .map((StructField f) -> f.getName() + " " + recordedType(f.getType()))
                    .collect(Collectors.joining(",")) + ">";
        }
        PrimitiveType primitiveType = type.getPrimitiveType();
        if (type.isDecimalV3()) {
            ScalarType scalarType = (ScalarType) type;
            return primitiveType + "(" + scalarType.getScalarPrecision() + "," + scalarType.getScalarScale() + ")";
        }
        return primitiveType.toString();
    }

    private static String normalize(String columnName) {
        return Column.removeNamePrefix(columnName).toLowerCase(Locale.ROOT);
    }
}
