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

import com.starrocks.persist.image.ProtoEnums;
import com.starrocks.persist.image.ProtoKinds;
import com.starrocks.persist.proto.AggStateDescPB;
import com.starrocks.persist.proto.ArrayTypePB;
import com.starrocks.persist.proto.GeoTypeDescriptorPB;
import com.starrocks.persist.proto.MapTypePB;
import com.starrocks.persist.proto.ScalarTypePB;
import com.starrocks.persist.proto.StructFieldPB;
import com.starrocks.persist.proto.StructTypePB;
import com.starrocks.persist.proto.TypePB;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.List;

/**
 * Converts the fe-type classes to and from their image v3 messages.
 *
 * <p>The classes themselves live in fe-type, which cannot see the generated proto classes, so the conversion sits
 * here in fe-core. It shares the package with {@link TypeFactory} so that it can use the package-private
 * {@link ScalarType} setters and rebuild a scalar type field by field.
 */
public final class TypeProtoConverter {
    private static final Logger LOG = LogManager.getLogger(TypeProtoConverter.class);

    private TypeProtoConverter() {
    }

    public static TypePB toProto(Type type) {
        TypePB.Builder builder = TypePB.newBuilder();
        if (type instanceof ScalarType scalarType) {
            // Scalar types share the same core fields. Native GEO adds its semantic descriptor.
            builder.setKind(TypePB.Kind.SCALAR).setScalar(toScalarProto(scalarType));
        } else if (type instanceof ArrayType arrayType) {
            ArrayTypePB.Builder array = ArrayTypePB.newBuilder();
            if (arrayType.getItemType() != null) {
                array.setItemType(toProto(arrayType.getItemType()));
            }
            builder.setKind(TypePB.Kind.ARRAY).setArray(array);
        } else if (type instanceof MapType mapType) {
            MapTypePB.Builder map = MapTypePB.newBuilder();
            if (mapType.getKeyType() != null) {
                map.setKeyType(toProto(mapType.getKeyType()));
            }
            if (mapType.getValueType() != null) {
                map.setValueType(toProto(mapType.getValueType()));
            }
            builder.setKind(TypePB.Kind.MAP).setMap(map);
        } else if (type instanceof StructType structType) {
            StructTypePB.Builder struct = StructTypePB.newBuilder().setNamed(structType.isNamed());
            if (structType.getFields() != null) {
                for (StructField field : structType.getFields()) {
                    if (field != null) {
                        struct.addFields(toProto(field));
                    }
                }
            }
            builder.setKind(TypePB.Kind.STRUCT).setStruct(struct);
        } else if (type instanceof AnyElementType) {
            builder.setKind(TypePB.Kind.ANY_ELEMENT);
        } else if (type instanceof AnyArrayType) {
            builder.setKind(TypePB.Kind.ANY_ARRAY);
        } else if (type.getClass() == PseudoType.class) {
            builder.setKind(TypePB.Kind.PSEUDO);
        } else {
            throw new IllegalArgumentException("type class " + type.getClass().getName() + " cannot be persisted");
        }
        return builder.build();
    }

    public static Type fromProto(TypePB pb) {
        ProtoKinds.checkKnown(pb.getKind(), pb.getKindValue());
        switch (pb.getKind()) {
            case SCALAR:
                return pb.hasScalar() ? fromScalarProto(pb.getScalar()) : missingType("scalar payload");
            case ARRAY:
                if (!pb.hasArray()) {
                    return missingType("array payload");
                }
                ArrayTypePB array = pb.getArray();
                return new ArrayType(array.hasItemType() ? fromProto(array.getItemType()) : missingType("array item"));
            case MAP:
                if (!pb.hasMap()) {
                    return missingType("map payload");
                }
                MapTypePB map = pb.getMap();
                return new MapType(map.hasKeyType() ? fromProto(map.getKeyType()) : missingType("map key"),
                        map.hasValueType() ? fromProto(map.getValueType()) : missingType("map value"));
            case STRUCT:
                return pb.hasStruct() ? fromStructProto(pb.getStruct()) : missingType("struct payload");
            case PSEUDO:
                return new PseudoType();
            case ANY_ELEMENT:
                return new AnyElementType();
            case ANY_ARRAY:
                return new AnyArrayType();
            default:
                throw ProtoKinds.unknown(pb.getKind(), pb.getKindValue());
        }
    }

    private static ScalarType missingType(String field) {
        LOG.warn("Missing {} in image, using INVALID_TYPE", field);
        return new ScalarType();
    }

    private static Type fromStructProto(StructTypePB pb) {
        List<StructField> fields = new ArrayList<>(pb.getFieldsCount());
        for (StructFieldPB field : pb.getFieldsList()) {
            fields.add(fromProto(field));
        }
        try {
            return new StructType(fields, pb.hasNamed() ? pb.getNamed() : StructType.DEFAULT_IS_NAMED);
        } catch (IllegalArgumentException | UnsupportedOperationException e) {
            LOG.warn("Invalid struct fields in image, using INVALID_TYPE", e);
            return new ScalarType();
        }
    }

    public static AggStateDescPB toProto(AggStateDesc desc) {
        AggStateDescPB.Builder builder = AggStateDescPB.newBuilder();
        if (desc.getFunctionName() != null) {
            builder.setFunctionName(desc.getFunctionName());
        }
        if (desc.getReturnType() != null) {
            builder.setReturnType(toProto(desc.getReturnType()));
        }
        if (desc.getResultNullable() != null) {
            builder.setResultNullable(desc.getResultNullable());
        }
        if (desc.getArgTypes() != null) {
            for (Type argType : desc.getArgTypes()) {
                if (argType != null) {
                    builder.addArgTypes(toProto(argType));
                }
            }
        }
        return builder.build();
    }

    public static AggStateDesc fromProto(AggStateDescPB pb) {
        List<Type> argTypes = new ArrayList<>(pb.getArgTypesCount());
        for (TypePB argType : pb.getArgTypesList()) {
            argTypes.add(fromProto(argType));
        }
        Type returnType = pb.hasReturnType() ? fromProto(pb.getReturnType()) : missingType("aggregate state return type");
        if (pb.hasResultNullable()) {
            return new AggStateDesc(pb.getFunctionName(), returnType, argTypes, pb.getResultNullable());
        }
        return new AggStateDesc(pb.getFunctionName(), returnType, argTypes);
    }

    private static ScalarTypePB toScalarProto(ScalarType type) {
        ScalarTypePB.Builder builder = ScalarTypePB.newBuilder()
                .setLen(type.getLength())
                .setPrecision(type.getScalarPrecision())
                .setScale(type.getScalarScale());
        if (type.getPrimitiveType() != null) {
            builder.setType(ProtoEnums.toProto(type.getPrimitiveType(), ScalarTypePB.PrimitiveType.class));
        }
        if (type instanceof GeoType geo && geo.getGeoDescriptor() != null) {
            builder.setGeo(toProto(geo.getGeoDescriptor()));
        }
        return builder.build();
    }

    private static ScalarType fromScalarProto(ScalarTypePB pb) {
        PrimitiveType primitive = ProtoEnums.fromProto(pb.getType(), pb.getTypeValue(),
                PrimitiveType.class, PrimitiveType.INVALID_TYPE);
        ScalarType type = pb.hasGeo() ? restoreGeoType(primitive, pb.getGeo()) : new ScalarType(primitive);
        if (pb.hasLen()) {
            type.setLength(pb.getLen());
        }
        if (pb.hasPrecision()) {
            type.setPrecision(pb.getPrecision());
        }
        if (pb.hasScale()) {
            type.setScale(pb.getScale());
        }
        return type;
    }

    private static GeoTypeDescriptorPB toProto(GeoTypeDescriptor descriptor) {
        GeoTypeDescriptorPB.Builder builder = GeoTypeDescriptorPB.newBuilder();
        if (descriptor.logicalType() != null) {
            builder.setLogicalType(ProtoEnums.toProto(descriptor.logicalType(), GeoTypeDescriptorPB.LogicalType.class));
        }
        if (descriptor.edgeAlgorithm() != null) {
            builder.setEdgeAlgorithm(ProtoEnums.toProto(descriptor.edgeAlgorithm(),
                    GeoTypeDescriptorPB.EdgeAlgorithm.class, "EDGE_ALGORITHM_"));
        }
        if (descriptor.crs() != null) {
            builder.setCrs(descriptor.crs());
        }
        if (descriptor.srid() != null) {
            builder.setSrid(descriptor.srid());
        }
        return builder.build();
    }

    private static ScalarType restoreGeoType(PrimitiveType primitive, GeoTypeDescriptorPB pb) {
        if (pb.hasLogicalType() && pb.hasEdgeAlgorithm() && pb.hasCrs()) {
            GeoTypeDescriptor.LogicalType logicalType = ProtoEnums.fromProto(pb.getLogicalType(), pb.getLogicalTypeValue(),
                    GeoTypeDescriptor.LogicalType.class, GeoTypeDescriptor.LogicalType.UNKNOWN);
            GeoTypeDescriptor.EdgeAlgorithm edges = ProtoEnums.fromProto(pb.getEdgeAlgorithm(), pb.getEdgeAlgorithmValue(),
                    GeoTypeDescriptor.EdgeAlgorithm.class, "EDGE_ALGORITHM_", GeoTypeDescriptor.EdgeAlgorithm.UNKNOWN);
            try {
                return new GeoType(primitive, new GeoTypeDescriptor(logicalType, edges, pb.getCrs(),
                        pb.hasSrid() ? pb.getSrid() : null));
            } catch (IllegalArgumentException e) {
                LOG.warn("Invalid GEO descriptor for {} in image, restoring the scalar type", primitive, e);
            }
        } else {
            LOG.warn("Incomplete GEO descriptor for {} in image, restoring the scalar type", primitive);
        }
        return new ScalarType(primitive);
    }

    private static StructFieldPB toProto(StructField field) {
        StructFieldPB.Builder builder = StructFieldPB.newBuilder().setFieldId(field.getFieldId());
        if (field.getName() != null) {
            builder.setName(field.getName());
        }
        if (field.getType() != null) {
            builder.setType(toProto(field.getType()));
        }
        if (field.getComment() != null) {
            builder.setComment(field.getComment());
        }
        if (field.getFieldPhysicalName() != null) {
            builder.setFieldPhysicalName(field.getFieldPhysicalName());
        }
        return builder.build();
    }

    private static StructField fromProto(StructFieldPB pb) {
        StructField field = new StructField();
        field.setName(pb.getName());
        if (pb.hasType()) {
            field.setType(fromProto(pb.getType()));
        } else {
            field.setType(missingType("struct field type"));
        }
        if (pb.hasFieldId()) {
            field.setFieldId(pb.getFieldId());
        }
        if (pb.hasFieldPhysicalName()) {
            field.setFieldPhysicalName(pb.getFieldPhysicalName());
        }
        if (pb.hasComment()) {
            field.setComment(pb.getComment());
        }
        return field;
    }
}
