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

package com.starrocks.connector.kudu;

import com.starrocks.type.NullType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeFactory;
import com.starrocks.type.VarbinaryType;
import org.apache.kudu.ColumnSchema;
import org.apache.kudu.ColumnTypeAttributes;

// Keep the optional Kudu enum out of shared schema converters' switch initialization.
public final class KuduColumnTypeConverter {
    private KuduColumnTypeConverter() {
    }

    public static Type fromKuduType(ColumnSchema columnSchema) {
        org.apache.kudu.Type kuduType = columnSchema.getType();
        if (kuduType == null) {
            return NullType.NULL;
        }

        PrimitiveType primitiveType;

        switch (kuduType) {
            case BOOL:
                primitiveType = PrimitiveType.BOOLEAN;
                break;
            case INT8:
                primitiveType = PrimitiveType.TINYINT;
                break;
            case INT16:
                primitiveType = PrimitiveType.SMALLINT;
                break;
            case INT32:
                primitiveType = PrimitiveType.INT;
                break;
            case INT64:
                primitiveType = PrimitiveType.BIGINT;
                break;
            case FLOAT:
                primitiveType = PrimitiveType.FLOAT;
                break;
            case DOUBLE:
                primitiveType = PrimitiveType.DOUBLE;
                break;
            case DATE:
                primitiveType = PrimitiveType.DATE;
                break;
            case UNIXTIME_MICROS:
                primitiveType = PrimitiveType.DATETIME;
                break;
            case STRING:
                return TypeFactory.createDefaultCatalogString();
            case VARCHAR:
                return TypeFactory.createVarcharType(columnSchema.getTypeAttributes().getLength());
            case DECIMAL:
                ColumnTypeAttributes typeAttributes = columnSchema.getTypeAttributes();
                int precision = typeAttributes.getPrecision();
                int scale = typeAttributes.getScale();
                return TypeFactory.createUnifiedDecimalType(precision, scale);
            case BINARY:
                return VarbinaryType.VARBINARY;
            default:
                primitiveType = PrimitiveType.UNKNOWN_TYPE;
        }
        return TypeFactory.createType(primitiveType);
    }
}
