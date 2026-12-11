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
import com.google.common.collect.Lists;
import com.starrocks.catalog.Function;
import com.starrocks.proto.PScalarType;
import com.starrocks.proto.PStructField;
import com.starrocks.proto.PTypeDesc;
import com.starrocks.proto.PTypeNode;
import com.starrocks.thrift.TAggStateDesc;
import com.starrocks.thrift.TFunctionVersion;
import com.starrocks.thrift.TPrimitiveType;
import com.starrocks.thrift.TScalarType;
import com.starrocks.thrift.TStructField;
import com.starrocks.thrift.TTypeDesc;
import com.starrocks.thrift.TTypeNode;
import com.starrocks.thrift.TTypeNodeType;

import java.util.ArrayList;
import java.util.List;

/**
 * Utility class for serializing Type objects to Thrift format.
 * This class centralizes all type serialization logic.
 * For deserialization, see {@link TypeDeserializer}.
 */
public class TypeSerializer {

    private TypeSerializer() {
    }

    public static TPrimitiveType toThrift(PrimitiveType primitiveType) {
        switch (primitiveType) {
            case INVALID_TYPE:
                return TPrimitiveType.INVALID_TYPE;
            case NULL_TYPE:
                return TPrimitiveType.NULL_TYPE;
            case BOOLEAN:
                return TPrimitiveType.BOOLEAN;
            case TINYINT:
                return TPrimitiveType.TINYINT;
            case SMALLINT:
                return TPrimitiveType.SMALLINT;
            case INT:
                return TPrimitiveType.INT;
            case BIGINT:
                return TPrimitiveType.BIGINT;
            case LARGEINT:
                return TPrimitiveType.LARGEINT;
            case FLOAT:
                return TPrimitiveType.FLOAT;
            case DOUBLE:
                return TPrimitiveType.DOUBLE;
            case DATE:
                return TPrimitiveType.DATE;
            case DATETIME:
                return TPrimitiveType.DATETIME;
            case CHAR:
                return TPrimitiveType.CHAR;
            case VARCHAR:
                return TPrimitiveType.VARCHAR;
            case DECIMALV2:
                return TPrimitiveType.DECIMALV2;
            case HLL:
                return TPrimitiveType.HLL;
            case TIME:
                return TPrimitiveType.TIME;
            case BITMAP:
                return TPrimitiveType.OBJECT;
            case PERCENTILE:
                return TPrimitiveType.PERCENTILE;
            case DECIMAL32:
                return TPrimitiveType.DECIMAL32;
            case DECIMAL64:
                return TPrimitiveType.DECIMAL64;
            case DECIMAL128:
                return TPrimitiveType.DECIMAL128;
            case DECIMAL256:
                return TPrimitiveType.DECIMAL256;
            case JSON:
                return TPrimitiveType.JSON;
            case VARIANT:
                return TPrimitiveType.VARIANT;
            case FILE:
                return TPrimitiveType.FILE;
            case TIMESTAMPTZ:
                return TPrimitiveType.TIMESTAMPTZ;
            case FUNCTION:
                return TPrimitiveType.FUNCTION;
            case BINARY:
                return TPrimitiveType.BINARY;
            case VARBINARY:
                return TPrimitiveType.VARBINARY;
            case UNKNOWN_TYPE:
                return TPrimitiveType.INVALID_TYPE;
            case GEOGRAPHY:
                return TPrimitiveType.GEOGRAPHY;
            case GEOMETRY:
                return TPrimitiveType.GEOMETRY;
            default:
                throw new IllegalArgumentException("Unknown primitive type: " + primitiveType);
        }
    }

    public static java.util.List<TPrimitiveType> toThrift(PrimitiveType[] types) {
        java.util.List<TPrimitiveType> result = Lists.newArrayList();
        for (PrimitiveType type : types) {
            result.add(toThrift(type));
        }
        return result;
    }

    public static TTypeDesc toThrift(Type type) {
        TTypeDesc container = new TTypeDesc();
        container.setTypes(new ArrayList<>());
        TypeSerializer.toThrift(type, container);
        return container;
    }

    /**
     * Converts a Type to its Thrift representation.
     *
     * @param type      The Type to serialize
     * @param container The TTypeDesc container to populate
     */
    public static void toThrift(Type type, TTypeDesc container) {
        if (type instanceof ScalarType) {
            scalarTypeToThrift((ScalarType) type, container);
        } else if (type instanceof ArrayType) {
            arrayTypeToThrift((ArrayType) type, container);
        } else if (type instanceof MapType) {
            mapTypeToThrift((MapType) type, container);
        } else if (type instanceof StructType) {
            structTypeToThrift((StructType) type, container);
        } else if (type instanceof PseudoType) {
            pseudoTypeToThrift((PseudoType) type, container);
        } else {
            throw new IllegalArgumentException("Unknown type: " + type.getClass().getName());
        }
    }

    public static PTypeDesc toProtobuf(Type type) {
        PTypeDesc container = new PTypeDesc();
        container.types = new ArrayList<>();
        toProtobuf(type, container);
        return container;
    }

    public static void toProtobuf(Type type, PTypeDesc container) {
        if (type instanceof ScalarType) {
            scalarTypeToProtobuf((ScalarType) type, container);
        } else if (type instanceof ArrayType) {
            arrayTypeToProtobuf((ArrayType) type, container);
        } else if (type instanceof MapType) {
            mapTypeToProtobuf((MapType) type, container);
        } else if (type instanceof StructType) {
            structTypeToProtobuf((StructType) type, container);
        } else if (type instanceof PseudoType) {
            pseudoTypeToProtobuf((PseudoType) type, container);
        } else {
            throw new IllegalArgumentException("Unknown type: " + type.getClass().getName());
        }
    }

    private static void scalarTypeToThrift(ScalarType type, TTypeDesc container) {
        TTypeNode node = new TTypeNode();
        container.types.add(node);
        PrimitiveType primitiveType = type.getPrimitiveType();

        switch (primitiveType) {
            case CHAR:
            case VARCHAR:
            case VARBINARY:
            case HLL: {
                node.setType(TTypeNodeType.SCALAR);
                TScalarType scalarType = new TScalarType();
                scalarType.setType(TypeSerializer.toThrift(primitiveType));
                scalarType.setLen(type.getLength());
                node.setScalar_type(scalarType);
                break;
            }
            case DECIMALV2:
            case DECIMAL32:
            case DECIMAL64:
            case DECIMAL128:
            case DECIMAL256: {
                node.setType(TTypeNodeType.SCALAR);
                TScalarType scalarType = new TScalarType();
                scalarType.setType(TypeSerializer.toThrift(primitiveType));
                scalarType.setScale(type.getScalarScale());
                scalarType.setPrecision(type.getScalarPrecision());
                node.setScalar_type(scalarType);
                break;
            }
            default: {
                node.setType(TTypeNodeType.SCALAR);
                TScalarType scalarType = new TScalarType();
                scalarType.setType(TypeSerializer.toThrift(primitiveType));
                if (type.isDatetimeNtz()) {
                    scalarType.setDatetime_is_ntz(true);
                }
                if (type.isGeoType()) {
                    scalarType.setGeo(GeoTypeSerde.toThrift(Preconditions.checkNotNull(type.getGeoDescriptor())));
                }
                node.setScalar_type(scalarType);
                break;
            }
        }
    }

    private static void scalarTypeToProtobuf(ScalarType type, PTypeDesc container) {
        PTypeNode node = new PTypeNode();
        container.types.add(node);
        node.type = TTypeNodeType.SCALAR.getValue();

        PrimitiveType primitiveType = type.getPrimitiveType();
        PScalarType scalarType = new PScalarType();
        scalarType.type = TypeSerializer.toThrift(primitiveType).getValue();
        switch (primitiveType) {
            case CHAR:
            case VARCHAR:
            case VARBINARY:
            case HLL:
                scalarType.len = type.getLength();
                break;
            case DECIMALV2:
            case DECIMAL32:
            case DECIMAL64:
            case DECIMAL128:
            case DECIMAL256:
                scalarType.precision = type.getScalarPrecision();
                scalarType.scale = type.getScalarScale();
                break;
            default:
                break;
        }
        node.scalarType = scalarType;
        if (type.isGeoType()) {
            scalarType.geo = GeoTypeSerde.toProtobuf(Preconditions.checkNotNull(type.getGeoDescriptor()));
        }
    }

    private static void arrayTypeToThrift(ArrayType type, TTypeDesc container) {
        TTypeNode node = new TTypeNode();
        container.types.add(node);
        Preconditions.checkNotNull(type.getItemType());
        node.setType(TTypeNodeType.ARRAY);
        toThrift(type.getItemType(), container);
    }

    private static void arrayTypeToProtobuf(ArrayType type, PTypeDesc container) {
        PTypeNode node = new PTypeNode();
        container.types.add(node);
        Preconditions.checkNotNull(type.getItemType());
        node.type = TTypeNodeType.ARRAY.getValue();
        toProtobuf(type.getItemType(), container);
    }

    private static void mapTypeToThrift(MapType type, TTypeDesc container) {
        TTypeNode node = new TTypeNode();
        container.types.add(node);
        node.setType(TTypeNodeType.MAP);
        toThrift(type.getKeyType(), container);
        toThrift(type.getValueType(), container);
    }

    private static void mapTypeToProtobuf(MapType type, PTypeDesc container) {
        PTypeNode node = new PTypeNode();
        container.types.add(node);
        node.type = TTypeNodeType.MAP.getValue();
        toProtobuf(type.getKeyType(), container);
        toProtobuf(type.getValueType(), container);
    }

    private static void structTypeToThrift(StructType type, TTypeDesc container) {
        TTypeNode node = new TTypeNode();
        container.types.add(node);
        Preconditions.checkNotNull(type.getFields());
        Preconditions.checkState(!type.getFields().isEmpty(),
                "StructType must contains at least one StructField.");
        node.setType(TTypeNodeType.STRUCT);
        node.setStruct_fields(Lists.newArrayList());
        node.setIs_named(type.isNamed());
        for (StructField field : type.getFields()) {
            structFieldToThrift(field, container, node);
        }
    }

    private static void structTypeToProtobuf(StructType type, PTypeDesc container) {
        PTypeNode node = new PTypeNode();
        container.types.add(node);
        Preconditions.checkNotNull(type.getFields());
        Preconditions.checkState(!type.getFields().isEmpty(),
                "StructType must contains at least one StructField.");
        node.type = TTypeNodeType.STRUCT.getValue();
        node.structFields = new ArrayList<>();
        for (StructField field : type.getFields()) {
            structFieldToProtobuf(field, container, node);
        }
    }

    private static void structFieldToThrift(StructField field, TTypeDesc container, TTypeNode node) {
        TStructField tfield = new TStructField();
        tfield.setName(field.getName());
        tfield.setComment(field.getComment());
        tfield.setId(field.getFieldId());
        tfield.setPhysical_name(field.getFieldPhysicalName());
        node.struct_fields.add(tfield);
        toThrift(field.getType(), container);
    }

    private static void structFieldToProtobuf(StructField field, PTypeDesc container, PTypeNode node) {
        PStructField pfield = new PStructField();
        pfield.name = field.getName();
        if (field.getComment() != null) {
            pfield.comment = field.getComment();
        }
        node.structFields.add(pfield);
        toProtobuf(field.getType(), container);
    }

    private static void pseudoTypeToThrift(PseudoType type, TTypeDesc container) {
        Preconditions.checkArgument(false, "PseudoType should not exposed to external");
    }

    private static void pseudoTypeToProtobuf(PseudoType type, PTypeDesc container) {
        Preconditions.checkArgument(false, "PseudoType should not exposed to external");
    }

    /**
     * Converts an AggStateDesc to its Thrift representation.
     *
     * @param aggStateDesc The AggStateDesc to serialize
     * @return The TAggStateDesc thrift object
     */
    public static TAggStateDesc toThrift(AggStateDesc aggStateDesc) {
        TAggStateDesc tAggStateDesc = new TAggStateDesc();
        tAggStateDesc.setAgg_func_name(Function.rectifyFunctionName(aggStateDesc.getFunctionName()));
        
        List<Type> argTypes = aggStateDesc.getArgTypes();
        for (Type argType : argTypes) {
            TTypeDesc tTypeDesc = new TTypeDesc();
            tTypeDesc.setTypes(new ArrayList<TTypeNode>());
            toThrift(argType, tTypeDesc);
            tAggStateDesc.addToArg_types(tTypeDesc);
        }
        
        tAggStateDesc.setResult_nullable(aggStateDesc.getResultNullable());
        tAggStateDesc.setFunc_version(TFunctionVersion.RUNTIME_FILTER_SERIALIZE_VERSION_3.getValue());

        TTypeDesc tTypeDesc = new TTypeDesc();
        tTypeDesc.setTypes(new ArrayList<TTypeNode>());
        toThrift(aggStateDesc.getReturnType(), tTypeDesc);
        tAggStateDesc.setRet_type(tTypeDesc);
        Preconditions.checkState(!tTypeDesc.types.isEmpty());

        return tAggStateDesc;
    }
}
