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

package com.starrocks.type;

import com.google.common.base.Preconditions;
import com.starrocks.common.Pair;
import com.starrocks.proto.PScalarType;
import com.starrocks.proto.PTypeDesc;
import com.starrocks.thrift.TPrimitiveType;
import com.starrocks.thrift.TScalarType;
import com.starrocks.thrift.TStructField;
import com.starrocks.thrift.TTypeDesc;
import com.starrocks.thrift.TTypeNode;
import com.starrocks.thrift.TTypeNodeType;

import java.util.ArrayList;

/**
 * Utility class for deserializing Type objects from Thrift and Protobuf formats.
 * This class centralizes all type deserialization logic.
 */
public class TypeDeserializer {

    /**
     * Deserializes a Type from its Thrift representation.
     *
     * @param thrift The TTypeDesc to deserialize
     * @return The deserialized Type
     */
    public static Type fromThrift(TTypeDesc thrift) {
        Preconditions.checkState(!thrift.types.isEmpty());
        Pair<Type, Integer> t = fromThrift(thrift, 0);
        Preconditions.checkState(t.second.equals(thrift.getTypesSize()));
        return t.first;
    }

    public static PrimitiveType fromThrift(TPrimitiveType tPrimitiveType) {
        return switch (tPrimitiveType) {
            case NULL_TYPE -> PrimitiveType.NULL_TYPE;
            case BOOLEAN -> PrimitiveType.BOOLEAN;
            case TINYINT -> PrimitiveType.TINYINT;
            case SMALLINT -> PrimitiveType.SMALLINT;
            case INT -> PrimitiveType.INT;
            case BIGINT -> PrimitiveType.BIGINT;
            case LARGEINT -> PrimitiveType.LARGEINT;
            case FLOAT -> PrimitiveType.FLOAT;
            case DOUBLE -> PrimitiveType.DOUBLE;
            case VARCHAR -> PrimitiveType.VARCHAR;
            case CHAR -> PrimitiveType.CHAR;
            case HLL -> PrimitiveType.HLL;
            case OBJECT -> PrimitiveType.BITMAP;
            case PERCENTILE -> PrimitiveType.PERCENTILE;
            case DECIMAL32 -> PrimitiveType.DECIMAL32;
            case DECIMAL64 -> PrimitiveType.DECIMAL64;
            case DECIMAL128 -> PrimitiveType.DECIMAL128;
            case DECIMAL256 -> PrimitiveType.DECIMAL256;
            case DATE -> PrimitiveType.DATE;
            case DATETIME -> PrimitiveType.DATETIME;
            case TIME -> PrimitiveType.TIME;
            case VARBINARY -> PrimitiveType.VARBINARY;
            case JSON -> PrimitiveType.JSON;
            case FUNCTION -> PrimitiveType.FUNCTION;
            case VARIANT -> PrimitiveType.VARIANT;
            case FILE -> PrimitiveType.FILE;
            case TIMESTAMPTZ -> PrimitiveType.TIMESTAMPTZ;
            case GEOGRAPHY -> PrimitiveType.GEOGRAPHY;
            case GEOMETRY -> PrimitiveType.GEOMETRY;
            default -> PrimitiveType.INVALID_TYPE;
        };
    }

    /**
     * Constructs a Type rooted at the TTypeNode at nodeIdx in TTypeDesc.
     * Returned pair: The resulting Type and the next nodeIdx that is not a child
     * type of the result.
     */
    private static Pair<Type, Integer> fromThrift(TTypeDesc col, int nodeIdx) {
        TTypeNode node = col.getTypes().get(nodeIdx);
        Type type = null;
        int tmpNodeIdx = nodeIdx;
        switch (node.getType()) {
            case SCALAR: {
                type = scalarTypeFromThrift(node);
                ++tmpNodeIdx;
                break;
            }
            case ARRAY: {
                Preconditions.checkState(tmpNodeIdx + 1 < col.getTypesSize());
                Pair<Type, Integer> childType = fromThrift(col, tmpNodeIdx + 1);
                type = new ArrayType(childType.first);
                tmpNodeIdx = childType.second;
                break;
            }
            case MAP: {
                Preconditions.checkState(tmpNodeIdx + 2 < col.getTypesSize());
                Pair<Type, Integer> keyType = fromThrift(col, tmpNodeIdx + 1);
                Pair<Type, Integer> valueType = fromThrift(col, keyType.second);
                type = new MapType(keyType.first, valueType.first);
                tmpNodeIdx = valueType.second;
                break;
            }
            case STRUCT: {
                Preconditions.checkState(tmpNodeIdx + node.getStruct_fieldsSize() < col.getTypesSize());
                ArrayList<StructField> structFields = new ArrayList<>();
                ++tmpNodeIdx;
                for (int i = 0; i < node.getStruct_fieldsSize(); ++i) {
                    TStructField thriftField = node.getStruct_fields().get(i);
                    String name = thriftField.getName();
                    String comment = null;
                    if (thriftField.isSetComment()) {
                        comment = thriftField.getComment();
                    }
                    Pair<Type, Integer> res = fromThrift(col, tmpNodeIdx);
                    tmpNodeIdx = res.second;
                    structFields.add(new StructField(name, res.first, comment));
                }
                type = new StructType(structFields);
                break;
            }
        }
        return new Pair<Type, Integer>(type, tmpNodeIdx);
    }

    private static Type scalarTypeFromThrift(TTypeNode node) {
        Preconditions.checkState(node.isSetScalar_type());
        TScalarType scalarType = node.getScalar_type();
        if (scalarType.isSetGeo()) {
            return new GeoType(fromThrift(scalarType.getType()), GeoTypeSerde.fromThrift(scalarType.geo));
        }
        Preconditions.checkArgument(scalarType.getType() != TPrimitiveType.GEOGRAPHY
                        && scalarType.getType() != TPrimitiveType.GEOMETRY,
                "Native geo primitives require a geo descriptor");
        
        if (scalarType.getType() == TPrimitiveType.CHAR) {
            Preconditions.checkState(scalarType.isSetLen());
            return TypeFactory.createCharType(scalarType.getLen());
        } else if (scalarType.getType() == TPrimitiveType.VARCHAR) {
            Preconditions.checkState(scalarType.isSetLen());
            return TypeFactory.createVarcharType(scalarType.getLen());
        } else if (scalarType.getType() == TPrimitiveType.VARBINARY) {
            return TypeFactory.createVarbinary(scalarType.getLen());
        } else if (scalarType.getType() == TPrimitiveType.HLL) {
            return HLLType.HLL;
        } else if (scalarType.getType() == TPrimitiveType.DECIMAL) {
            Preconditions.checkState(scalarType.isSetPrecision() && scalarType.isSetScale());
            return TypeFactory.createDecimalV2Type(scalarType.getPrecision(), scalarType.getScale());
        } else if (scalarType.getType() == TPrimitiveType.DECIMALV2) {
            Preconditions.checkState(scalarType.isSetPrecision() && scalarType.isSetScale());
            return TypeFactory.createDecimalV2Type(scalarType.getPrecision(), scalarType.getScale());
        } else if (scalarType.getType() == TPrimitiveType.DECIMAL32 ||
                scalarType.getType() == TPrimitiveType.DECIMAL64 ||
                scalarType.getType() == TPrimitiveType.DECIMAL128 ||
                scalarType.getType() == TPrimitiveType.DECIMAL256) {
            Preconditions.checkState(scalarType.isSetPrecision() && scalarType.isSetScale());
            return TypeFactory.createDecimalV3Type(
                    TypeDeserializer.fromThrift(scalarType.getType()),
                    scalarType.getPrecision(),
                    scalarType.getScale());
        } else {
            return TypeFactory.createType(TypeDeserializer.fromThrift(scalarType.getType()));
        }
    }

    /**
     * Deserializes a Type from its Protobuf representation.
     *
     * @param pTypeDesc The PTypeDesc to deserialize
     * @return The deserialized Type
     */
    public static Type fromProtobuf(PTypeDesc pTypeDesc) {
        return fromProtobuf(pTypeDesc, 0).first;
    }

    private static Pair<Type, Integer> fromProtobuf(PTypeDesc pTypeDesc, int nodeIndex) {
        Preconditions.checkState(pTypeDesc.types.size() > nodeIndex);
        TTypeNodeType tTypeNodeType = TTypeNodeType.findByValue(pTypeDesc.types.get(nodeIndex).type);
        switch (tTypeNodeType) {
            case SCALAR: {
                PScalarType scalarType = pTypeDesc.types.get(nodeIndex).scalarType;
                return new Pair<>(createType(scalarType), 1);
            }
            case ARRAY: {
                Preconditions.checkState(pTypeDesc.types.size() > nodeIndex + 1);
                Pair<Type, Integer> res = fromProtobuf(pTypeDesc, nodeIndex + 1);
                return new Pair<>(new ArrayType(res.first), 1 + res.second);
            }
            case MAP: {
                Preconditions.checkState(pTypeDesc.types.size() > nodeIndex + 2);
                Pair<Type, Integer> keyRes = fromProtobuf(pTypeDesc, nodeIndex + 1);
                int keyStep = keyRes.second;

                Pair<Type, Integer> valueRes = fromProtobuf(pTypeDesc, nodeIndex + 1 + keyStep);
                int valueStep = valueRes.second;
                return new Pair<>(new MapType(keyRes.first, valueRes.first), 1 + keyStep + valueStep);
            }
            case STRUCT: {
                Preconditions.checkState(pTypeDesc.types.size() >=
                        nodeIndex + 1 + pTypeDesc.types.get(nodeIndex).structFields.size());
                ArrayList<StructField> fields = new ArrayList<>();

                int totalStep = 0;
                for (int i = 0; i < pTypeDesc.types.get(nodeIndex).structFields.size(); ++i) {
                    String fieldName = pTypeDesc.types.get(nodeIndex).structFields.get(i).name;
                    Pair<Type, Integer> res = fromProtobuf(pTypeDesc, nodeIndex + 1 + totalStep);
                    fields.add(new StructField(fieldName, res.first));
                    totalStep += res.second;
                }
                return new Pair<>(new StructType(fields), 1 + totalStep);
            }
        }
        // NEVER REACH.
        Preconditions.checkState(false);
        return null;
    }

    public static ScalarType createType(PScalarType ptype) {
        TPrimitiveType tPrimitiveType = TPrimitiveType.findByValue(ptype.type);
        if (ptype.geo != null) {
            return new GeoType(fromThrift(tPrimitiveType), GeoTypeSerde.fromProtobuf(ptype.geo));
        }
        Preconditions.checkArgument(tPrimitiveType != TPrimitiveType.GEOGRAPHY && tPrimitiveType != TPrimitiveType.GEOMETRY,
                "Native geo primitives require a geo descriptor");

        switch (tPrimitiveType) {
            case CHAR:
                return TypeFactory.createCharType(ptype.len);
            case VARCHAR:
                return TypeFactory.createVarcharType(ptype.len);
            case VARBINARY:
                return TypeFactory.createVarbinary(ptype.len);
            case DECIMALV2:
                return TypeFactory.createDecimalV2Type(ptype.precision, ptype.scale);
            case DECIMAL32:
            case DECIMAL64:
            case DECIMAL128:
            case DECIMAL256:
                return TypeFactory.createDecimalV3Type(TypeDeserializer.fromThrift(tPrimitiveType), ptype.precision, ptype.scale);
            default:
                return TypeFactory.createType(TypeDeserializer.fromThrift(tPrimitiveType));
        }
    }
}
