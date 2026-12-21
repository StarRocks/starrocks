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

import com.baidu.bjf.remoting.protobuf.ProtobufProxy;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Table;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.planner.SlotDescriptor;
import com.starrocks.planner.SlotId;
import com.starrocks.proto.GeoEdgeAlgorithmPB;
import com.starrocks.proto.GeoTypeDescPB;
import com.starrocks.proto.PTypeDesc;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.common.TypeManager;
import com.starrocks.statistic.base.ColumnClassifier;
import com.starrocks.statistic.base.ComplexTypeColumnStats;
import com.starrocks.statistic.base.PrimitiveTypeColumnStats;
import com.starrocks.thrift.TGeoEdgeAlgorithm;
import com.starrocks.thrift.TGeoTypeDesc;
import com.starrocks.thrift.TPrimitiveType;
import com.starrocks.thrift.TTypeDesc;
import org.apache.thrift.TDeserializer;
import org.apache.thrift.TSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class NativeGeoTypeTest {
    static GeoTypeDescriptor descriptor(PrimitiveType primitive) {
        boolean geography = primitive == PrimitiveType.GEOGRAPHY;
        return new GeoTypeDescriptor(
                geography ? GeoTypeDescriptor.LogicalType.GEOGRAPHY : GeoTypeDescriptor.LogicalType.GEOMETRY,
                geography ? GeoTypeDescriptor.EdgeAlgorithm.SPHERICAL : GeoTypeDescriptor.EdgeAlgorithm.PLANAR,
                "OGC:CRS84", 4326);
    }

    @Test
    public void testNestedGeoType() {
        for (Type scalar : List.of(IntegerType.BIGINT, NullType.NULL, UnknownType.UNKNOWN_TYPE,
                new ScalarType(PrimitiveType.GEOGRAPHY), new ScalarType(PrimitiveType.GEOMETRY))) {
            assertFalse(scalar.hasNestedGeoType());
        }
        assertFalse(new MapType(VarcharType.VARCHAR, new ArrayType(IntegerType.BIGINT)).hasNestedGeoType());
        assertFalse(new StructType(List.of(new ArrayType(NullType.NULL))).hasNestedGeoType());
        for (PrimitiveType primitive : new PrimitiveType[] {PrimitiveType.GEOGRAPHY, PrimitiveType.GEOMETRY}) {
            Type geo = new GeoType(primitive, descriptor(primitive));
            for (Type type : List.of(new ArrayType(geo), new MapType(geo, IntegerType.INT),
                    new MapType(IntegerType.INT, geo), new StructType(List.of(IntegerType.INT, geo)))) {
                assertTrue(type.hasNestedGeoType(), type.toSql());
                assertTrue(new ArrayType(new StructType(List.of(type))).hasNestedGeoType());
                assertTrue(new MapType(VarcharType.VARCHAR, type).hasNestedGeoType());
            }
        }
    }

    @Test
    public void testScanSlotPreservesGeoDescriptor() {
        for (PrimitiveType primitive : new PrimitiveType[] {PrimitiveType.GEOGRAPHY, PrimitiveType.GEOMETRY}) {
            ScalarType type = new GeoType(primitive, descriptor(primitive));
            SlotDescriptor slot = new SlotDescriptor(new SlotId(0), null);
            slot.setColumn(new Column("shape", type));
            assertEquals(type, slot.getType());
            assertNotSame(type, slot.getType());
            assertEquals(TypeSerializer.toThrift(type), TypeSerializer.toThrift(slot.getType()));
            assertSame(type, slot.getOriginType());
        }
    }

    @Test
    public void testGeoTypeClass() {
        for (PrimitiveType primitive : new PrimitiveType[] {PrimitiveType.GEOGRAPHY, PrimitiveType.GEOMETRY}) {
            GeoTypeDescriptor descriptor = descriptor(primitive);
            GeoType type = new GeoType(primitive, descriptor);
            assertSame(GeoType.class, type.clone().getClass());
            assertEquals(primitive, type.getPrimitiveType());
            assertSame(descriptor, type.getGeoDescriptor());
            GeoType same = new GeoType(primitive, descriptor(primitive));
            assertEquals(type, same);
            assertEquals(type.hashCode(), same.hashCode());
            // A GEO type without a descriptor is still a plain ScalarType and differs from a described one.
            assertNotEquals(new ScalarType(primitive), type);
            assertNotEquals(type, new ScalarType(primitive));
            // The descriptor lives on GeoType alone: a plain ScalarType has none, and a clone keeps the class.
            assertNull(new ScalarType(primitive).getGeoDescriptor());
            assertSame(GeoType.class, type.clone().getClass());
            assertSame(descriptor, type.clone().getGeoDescriptor());
            assertEquals(type, type.clone());

            // FE metadata keeps the descriptor under the GeoType subtype label.
            Column column = new Column("shape", type);
            String json = GsonUtils.GSON.toJson(column);
            assertTrue(json.contains("\"clazz\":\"GeoType\""));
            Type restored = GsonUtils.GSON.fromJson(json, Column.class).getType();
            assertSame(GeoType.class, restored.getClass());
            assertEquals(type, restored);
            assertEquals(descriptor, ((GeoType) restored).getGeoDescriptor());
        }
        // The descriptor is written whole, as one nested object.
        GeoType geometry3857 = GeoType.createGeometryType("EPSG:3857");
        String geometryJson = "{\"clazz\":\"GeoType\",\"geo\":{\"logicalType\":\"GEOMETRY\",\"edgeAlgorithm\":\"PLANAR\","
                + "\"crs\":\"EPSG:3857\",\"srid\":3857},\"type\":\"GEOMETRY\",\"len\":-1,\"precision\":0,\"scale\":0}";
        assertEquals(geometryJson, GsonUtils.GSON.toJson(geometry3857, Type.class));
        assertEquals(geometry3857, GsonUtils.GSON.fromJson(geometryJson, Type.class));
        // A null SRID is omitted and read back as null.
        GeoType custom = GeoType.createGeometryType("custom:local");
        assertFalse(GsonUtils.GSON.toJson(custom, Type.class).contains("srid"));
        assertEquals(custom, GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(custom, Type.class), Type.class));
        // Nested in a complex type, the descriptor survives too.
        Type nested = new ArrayType(new MapType(IntegerType.INT, new StructType(List.of(geometry3857))));
        assertEquals(nested, GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(nested, Type.class), Type.class));
        // GEO metadata written before descriptors were persisted stays a plain ScalarType and is written back as is.
        String legacyJson = "{\"clazz\":\"ScalarType\",\"type\":\"GEOMETRY\",\"len\":-1,\"precision\":0,\"scale\":0}";
        Type legacy = GsonUtils.GSON.fromJson(legacyJson, Type.class);
        assertSame(ScalarType.class, legacy.getClass());
        assertNull(((ScalarType) legacy).getGeoDescriptor());
        assertEquals(legacyJson, GsonUtils.GSON.toJson(legacy, Type.class));
        // The descriptor is a value: equal by content, with a stable text form.
        GeoTypeDescriptor one = GeoTypeDescriptor.geometry("EPSG:3857");
        assertEquals(one, one);
        assertEquals(one, GeoTypeDescriptor.geometry("EPSG:3857"));
        assertEquals(one.hashCode(), GeoTypeDescriptor.geometry("EPSG:3857").hashCode());
        assertNotEquals(one, GeoTypeDescriptor.geometry("EPSG:4326"));
        assertNotEquals(one, new GeoTypeDescriptor(one.logicalType(), one.edgeAlgorithm(), one.crs(), null));
        assertNotEquals(one, GeoTypeDescriptor.geography("EPSG:3857"));
        assertNotEquals(one, "EPSG:3857");
        assertEquals("GeoTypeDescriptor[logicalType=GEOMETRY, edgeAlgorithm=PLANAR, crs=EPSG:3857, srid=3857]",
                one.toString());
        assertThrows(NullPointerException.class, () -> new GeoTypeDescriptor(null, one.edgeAlgorithm(), "x", null));
        assertThrows(NullPointerException.class, () -> new GeoTypeDescriptor(one.logicalType(), null, "x", null));
        assertThrows(NullPointerException.class, () -> new GeoTypeDescriptor(one.logicalType(), one.edgeAlgorithm(),
                null, null));
        // The convenience factories fill in everything that follows from the kind and the CRS.
        assertEquals(new GeoType(PrimitiveType.GEOGRAPHY, descriptor(PrimitiveType.GEOGRAPHY)),
                GeoType.createGeographyType("OGC:CRS84"));
        assertEquals(new GeoTypeDescriptor(GeoTypeDescriptor.LogicalType.GEOGRAPHY,
                GeoTypeDescriptor.EdgeAlgorithm.SPHERICAL, "CUSTOM:LOCAL", null),
                GeoType.createGeographyType("custom:local").getGeoDescriptor());
        GeoType geometry = GeoType.createGeometryType("EPSG:3857");
        assertEquals(PrimitiveType.GEOMETRY, geometry.getPrimitiveType());
        assertEquals(new GeoTypeDescriptor(GeoTypeDescriptor.LogicalType.GEOMETRY,
                GeoTypeDescriptor.EdgeAlgorithm.PLANAR, "EPSG:3857", 3857),
                geometry.getGeoDescriptor());
        assertThrows(IllegalArgumentException.class, () -> GeoType.createGeographyType(""));
        assertThrows(IllegalArgumentException.class, () -> GeoType.createGeometryType(""));
        assertThrows(NullPointerException.class, () -> GeoType.createGeographyType((String) null));
        assertThrows(NullPointerException.class, () -> GeoType.createGeometryType((String) null));

        // The descriptor overloads fix the primitive type and validate the descriptor against it.
        GeoTypeDescriptor geographyDescriptor = descriptor(PrimitiveType.GEOGRAPHY);
        GeoTypeDescriptor geometryDescriptor = descriptor(PrimitiveType.GEOMETRY);
        assertEquals(new GeoType(PrimitiveType.GEOGRAPHY, geographyDescriptor),
                GeoType.createGeographyType(geographyDescriptor));
        assertEquals(new GeoType(PrimitiveType.GEOMETRY, geometryDescriptor),
                GeoType.createGeometryType(geometryDescriptor));
        assertSame(geometryDescriptor, GeoType.createGeometryType(geometryDescriptor).getGeoDescriptor());
        assertThrows(IllegalArgumentException.class, () -> GeoType.createGeographyType(geometryDescriptor));
        assertThrows(IllegalArgumentException.class, () -> GeoType.createGeometryType(geographyDescriptor));
        assertThrows(NullPointerException.class, () -> GeoType.createGeographyType((GeoTypeDescriptor) null));
        assertThrows(NullPointerException.class, () -> GeoType.createGeometryType((GeoTypeDescriptor) null));

        GeoTypeDescriptor geography = descriptor(PrimitiveType.GEOGRAPHY);
        assertThrows(IllegalArgumentException.class, () -> new GeoType(PrimitiveType.GEOMETRY, geography));
        assertThrows(IllegalArgumentException.class, () -> new GeoType(PrimitiveType.INT, geography));
        assertThrows(NullPointerException.class, () -> new GeoType(PrimitiveType.GEOGRAPHY, null));
    }

    @Test
    public void testWireRoundTrips() throws Exception {
        for (PrimitiveType primitive : new PrimitiveType[] {PrimitiveType.GEOGRAPHY, PrimitiveType.GEOMETRY}) {
            ScalarType type = new GeoType(primitive, descriptor(primitive));
            TTypeDesc thrift = TypeSerializer.toThrift(type);
            assertEquals(TGeoTypeDesc.class, thrift.types.get(0).scalar_type.geo.getClass());
            assertEquals(primitive, TypeDeserializer.fromThrift(thrift.types.get(0).scalar_type.type));
            TTypeDesc decoded = new TTypeDesc();
            new TDeserializer().deserialize(decoded, new TSerializer().serialize(thrift));
            assertEquals(type, TypeDeserializer.fromThrift(decoded));
            var codec = ProtobufProxy.create(PTypeDesc.class);
            PTypeDesc protobuf = codec.decode(codec.encode(TypeSerializer.toProtobuf(type)));
            assertEquals(GeoTypeDescPB.class, protobuf.types.get(0).scalarType.geo.getClass());
            assertEquals(type, TypeDeserializer.fromProtobuf(protobuf));
            assertFalse(type.isSupported());
            assertSame(type.getGeoDescriptor(), type.clone().getGeoDescriptor());
            Type nested = new ArrayType(type);
            assertEquals(nested, TypeDeserializer.fromThrift(TypeSerializer.toThrift(nested)));
            assertEquals(nested, TypeDeserializer.fromProtobuf(TypeSerializer.toProtobuf(nested)));
        }
    }

    @Test
    public void testRejectConflictingPrimitive() {
        var geography = descriptor(PrimitiveType.GEOGRAPHY);
        assertThrows(IllegalArgumentException.class, () -> new GeoType(PrimitiveType.VARBINARY, geography));
        assertThrows(IllegalArgumentException.class, () -> GeoType.createGeometryType(geography));
        ScalarType type = GeoType.createGeographyType(geography);
        TTypeDesc thrift = TypeSerializer.toThrift(type);
        thrift.types.get(0).scalar_type.setType(TPrimitiveType.VARBINARY);
        assertThrows(IllegalArgumentException.class, () -> TypeDeserializer.fromThrift(thrift));
        PTypeDesc proto = TypeSerializer.toProtobuf(type);
        proto.types.get(0).scalarType.type = TPrimitiveType.GEOMETRY.getValue();
        assertThrows(IllegalArgumentException.class, () -> TypeDeserializer.fromProtobuf(proto));
    }

    @Test
    public void testRejectMissingMetadataAndWrongEdge() {
        for (PrimitiveType primitive : new PrimitiveType[] {PrimitiveType.GEOGRAPHY, PrimitiveType.GEOMETRY}) {
            ScalarType type = new GeoType(primitive, descriptor(primitive));
            TTypeDesc thrift = TypeSerializer.toThrift(type);
            thrift.types.get(0).scalar_type.geo.setEdge_algorithm(
                    primitive == PrimitiveType.GEOGRAPHY ? TGeoEdgeAlgorithm.PLANAR : TGeoEdgeAlgorithm.SPHERICAL);
            assertThrows(IllegalArgumentException.class, () -> TypeDeserializer.fromThrift(thrift));
            thrift.types.get(0).scalar_type.unsetGeo();
            assertThrows(IllegalArgumentException.class, () -> TypeDeserializer.fromThrift(thrift));
            PTypeDesc proto = TypeSerializer.toProtobuf(type);
            proto.types.get(0).scalarType.geo.edgeAlgorithm = primitive == PrimitiveType.GEOGRAPHY
                    ? GeoEdgeAlgorithmPB.GEO_EDGE_ALGORITHM_PLANAR
                    : GeoEdgeAlgorithmPB.GEO_EDGE_ALGORITHM_SPHERICAL;
            assertThrows(IllegalArgumentException.class, () -> TypeDeserializer.fromProtobuf(proto));
            proto.types.get(0).scalarType.geo = null;
            assertThrows(IllegalArgumentException.class, () -> TypeDeserializer.fromProtobuf(proto));
        }
    }

    @Test
    public void testDescriptorIdentity() {
        var geography = descriptor(PrimitiveType.GEOGRAPHY);
        ScalarType type = GeoType.createGeographyType(geography);
        ScalarType copy = GeoType.createGeographyType(geography);
        assertEquals(type, copy);
        assertEquals(type.hashCode(), copy.hashCode());
        assertNotEquals(type, GeoType.createGeometryType(descriptor(PrimitiveType.GEOMETRY)));
        assertNotEquals(type, new ScalarType(PrimitiveType.VARBINARY));
        assertNotEquals(type, new ScalarType(PrimitiveType.GEOGRAPHY));
    }

    @Test
    public void testOrdinaryTypeUnchanged() {
        ScalarType type = new ScalarType(PrimitiveType.INT);
        assertEquals(type, TypeDeserializer.fromThrift(TypeSerializer.toThrift(type)));
        assertEquals(type, TypeDeserializer.fromProtobuf(TypeSerializer.toProtobuf(type)));
    }

    @Test
    public void testSemanticWireFixture() throws Exception {
        // Shared with the BE FrontendWireFixture test: no column/storage wrapper.
        String wire = "0a1a08001216081e2a12080110011a094f47433a435253383420e621";
        var codec = ProtobufProxy.create(PTypeDesc.class);
        ScalarType type = GeoType.createGeographyType(descriptor(PrimitiveType.GEOGRAPHY));
        assertEquals(type, TypeDeserializer.fromProtobuf(codec.decode(HexFormat.of().parseHex(wire))));
        assertEquals(wire, HexFormat.of().formatHex(codec.encode(TypeSerializer.toProtobuf(type))));
    }

    @Test
    public void testBackendSemanticOnlyWireFixtures() throws Exception {
        // Produced by BE TypeDescriptor::to_thrift/to_protobuf with direct geo type metadata,
        // then serialized with Thrift TBinaryProtocol and protobuf SerializeAsString respectively.
        String[] protobufWires = {
                "0a2508001221081e10ffffffffffffffffff012a12080110011a094f47433a435253383420e621",
                "0a2508001221081f10ffffffffffffffffff012a12080210061a094f47433a435253383420e621"
        };
        String[] thriftWires = {
                "0f00010c00000001080001000000000c00020800010000001e080002ffffffff0c000608000100000001"
                        + "080002000000010b0003000000094f47433a4352533834080004000010e600000000",
                "0f00010c00000001080001000000000c00020800010000001f080002ffffffff0c000608000100000002"
                        + "080002000000060b0003000000094f47433a4352533834080004000010e600000000"
        };
        PrimitiveType[] primitives = {PrimitiveType.GEOGRAPHY, PrimitiveType.GEOMETRY};
        var codec = ProtobufProxy.create(PTypeDesc.class);
        for (int i = 0; i < primitives.length; i++) {
            ScalarType expected = new GeoType(primitives[i], descriptor(primitives[i]));
            PTypeDesc proto = codec.decode(HexFormat.of().parseHex(protobufWires[i]));
            TTypeDesc thrift = new TTypeDesc();
            new TDeserializer().deserialize(thrift, HexFormat.of().parseHex(thriftWires[i]));
            assertEquals(expected, TypeDeserializer.fromProtobuf(proto));
            assertEquals(expected, TypeDeserializer.fromThrift(thrift));
            // BE writes the unused scalar length (-1); FE omits it. Compare semantic wire content.
            proto.types.get(0).scalarType.len = null;
            thrift.types.get(0).scalar_type.unsetLen();
            assertEquals(HexFormat.of().formatHex(codec.encode(proto)),
                    HexFormat.of().formatHex(codec.encode(TypeSerializer.toProtobuf(expected))));
            assertEquals(thrift, TypeSerializer.toThrift(expected));
        }
    }

    @Test
    public void testRejectMissingSemanticMetadata() {
        for (PrimitiveType primitive : new PrimitiveType[] {PrimitiveType.GEOGRAPHY, PrimitiveType.GEOMETRY}) {
            ScalarType type = new GeoType(primitive, descriptor(primitive));
            TTypeDesc thrift = TypeSerializer.toThrift(type);
            PTypeDesc proto = TypeSerializer.toProtobuf(type);
            thrift.types.get(0).scalar_type.setGeo(new TGeoTypeDesc());
            proto.types.get(0).scalarType.geo = new GeoTypeDescPB();
            assertThrows(IllegalArgumentException.class, () -> TypeDeserializer.fromThrift(thrift));
            assertThrows(IllegalArgumentException.class, () -> TypeDeserializer.fromProtobuf(proto));
        }
    }

    @Test
    public void testSemanticFieldsPreservedWithoutSrid() throws Exception {
        for (PrimitiveType primitive : new PrimitiveType[] {PrimitiveType.GEOGRAPHY, PrimitiveType.GEOMETRY}) {
            GeoTypeDescriptor metadata = descriptor(primitive);
            ScalarType expected = new GeoType(primitive, new GeoTypeDescriptor(metadata.logicalType(),
                    metadata.edgeAlgorithm(), metadata.crs(), null));
            TTypeDesc thrift = TypeSerializer.toThrift(expected);
            assertFalse(thrift.types.get(0).scalar_type.geo.isSetSrid());
            TTypeDesc decoded = new TTypeDesc();
            new TDeserializer().deserialize(decoded, new TSerializer().serialize(thrift));
            var codec = ProtobufProxy.create(PTypeDesc.class);
            PTypeDesc proto = codec.decode(codec.encode(TypeSerializer.toProtobuf(expected)));
            assertNull(proto.types.get(0).scalarType.geo.srid);
            assertEquals(expected, TypeDeserializer.fromThrift(decoded));
            assertEquals(expected, TypeDeserializer.fromProtobuf(proto));
        }
    }

    @Test
    public void testCompatibilityMatrixAfterGeoReordering() {
        assertEquals(PrimitiveType.UNKNOWN_TYPE, PrimitiveType.values()[PrimitiveType.values().length - 1]);
        assertTrue(PrimitiveType.GEOGRAPHY.ordinal() < PrimitiveType.UNKNOWN_TYPE.ordinal());
        assertTrue(PrimitiveType.GEOMETRY.ordinal() < PrimitiveType.UNKNOWN_TYPE.ordinal());
        assertEquals(PrimitiveType.BIGINT,
                TypeCompatibilityMatrix.getCompatibleType(PrimitiveType.INT, PrimitiveType.BIGINT));
        assertEquals(PrimitiveType.INVALID_TYPE,
                TypeCompatibilityMatrix.getCompatibleType(PrimitiveType.INT, PrimitiveType.UNKNOWN_TYPE));
        assertEquals(PrimitiveType.UNKNOWN_TYPE,
                TypeCompatibilityMatrix.getCompatibleType(PrimitiveType.UNKNOWN_TYPE, PrimitiveType.UNKNOWN_TYPE));
    }

    @Test
    public void testGeoCapabilities() {
        for (PrimitiveType primitive : new PrimitiveType[] {PrimitiveType.GEOGRAPHY, PrimitiveType.GEOMETRY}) {
            ScalarType type = new GeoType(primitive, descriptor(primitive));
            assertGeoCapabilitiesRejected(new ScalarType(primitive));
            assertGeoCapabilitiesRejected(type);
            assertGeoCapabilitiesRejected(TypeDeserializer.fromThrift(TypeSerializer.toThrift(type)));
            assertGeoCapabilitiesRejected(TypeDeserializer.fromProtobuf(TypeSerializer.toProtobuf(type)));
        }
    }

    @Test
    public void testNestedGeoCapabilities() {
        for (PrimitiveType primitive : new PrimitiveType[] {PrimitiveType.GEOGRAPHY, PrimitiveType.GEOMETRY}) {
            ScalarType geo = new GeoType(primitive, descriptor(primitive));
            for (Type type : List.of(new ArrayType(geo), new MapType(IntegerType.INT, geo),
                    new MapType(geo, IntegerType.INT),
                    new StructType(List.of(IntegerType.INT, geo)),
                    new ArrayType(new StructType(List.of(new ArrayType(geo)))))) {
                assertGeoCapabilitiesRejected(type);
                assertGeoCapabilitiesRejected(TypeDeserializer.fromThrift(TypeSerializer.toThrift(type)));
                assertGeoCapabilitiesRejected(TypeDeserializer.fromProtobuf(TypeSerializer.toProtobuf(type)));
            }
        }
    }

    @Test
    public void testOrdinaryCapabilitiesUnchanged() {
        for (Type type : List.of(IntegerType.INT, VarcharType.VARCHAR, DateType.DATE,
                new ArrayType(IntegerType.INT), new StructType(List.of(IntegerType.INT)))) {
            assertTrue(type.canJoinOn());
            assertTrue(type.canGroupBy());
            assertTrue(type.canOrderBy());
            assertTrue(type.canDistinct());
            assertEquals(!type.isComplexType(), type.canDistributedBy());
        }
        Type map = new MapType(IntegerType.INT, VarcharType.VARCHAR);
        assertTrue(map.canJoinOn());
        assertTrue(map.canGroupBy());
        assertTrue(map.canDistinct());
        assertFalse(map.canOrderBy());
        assertFalse(map.canDistributedBy());
        Type binary = new ScalarType(PrimitiveType.VARBINARY);
        assertTrue(binary.canJoinOn());
        assertTrue(binary.canGroupBy());
        assertTrue(binary.canOrderBy());
        assertTrue(binary.canDistributedBy());
        assertFalse(binary.canDistinct());
        assertGeoCapabilitiesRejected(new ScalarType(PrimitiveType.JSON));
    }

    private static void assertGeoCapabilitiesRejected(Type type) {
        assertFalse(type.canJoinOn(), type.toSql());
        assertFalse(type.canGroupBy(), type.toSql());
        assertFalse(type.canOrderBy(), type.toSql());
        assertFalse(type.canDistinct(), type.toSql());
        assertFalse(type.canDistributedBy(), type.toSql());
        assertFalse(type.canBeMVKey(), type.toSql());
    }

    @Test
    public void testGeoPartitionBy() {
        for (PrimitiveType primitive : new PrimitiveType[] {PrimitiveType.GEOGRAPHY, PrimitiveType.GEOMETRY}) {
            ScalarType geo = new GeoType(primitive, descriptor(primitive));
            for (Type scalar : List.of(new ScalarType(primitive), geo,
                    TypeDeserializer.fromThrift(TypeSerializer.toThrift(geo)),
                    TypeDeserializer.fromProtobuf(TypeSerializer.toProtobuf(geo)))) {
                for (Type type : List.of(scalar, new ArrayType(scalar), new ArrayType(new ArrayType(scalar)),
                        new MapType(IntegerType.INT, scalar), new StructType(List.of(scalar)))) {
                    assertFalse(type.canPartitionBy(), type.toSql());
                }
            }
        }
    }

    @Test
    public void testGeoStatistics() {
        for (PrimitiveType primitive : new PrimitiveType[] {PrimitiveType.GEOGRAPHY, PrimitiveType.GEOMETRY}) {
            ScalarType geo = new GeoType(primitive, descriptor(primitive));
            for (Type type : List.of(new ScalarType(primitive), geo,
                    TypeDeserializer.fromThrift(TypeSerializer.toThrift(geo)),
                    TypeDeserializer.fromProtobuf(TypeSerializer.toProtobuf(geo)))) {
                assertFalse(type.canStatistic(), type.toSql());
                Table table = new Table(1, "geo_stats", Table.TableType.OLAP,
                        List.of(new Column("g", type), new Column("i", IntegerType.INT)));
                for (boolean manual : new boolean[] {false, true}) {
                    ColumnClassifier classifier = ColumnClassifier.of(
                            List.of("g", "i"), List.of(type, IntegerType.INT), table, manual);
                    assertEquals(1, classifier.getColumnStats().size());
                    assertTrue(classifier.getColumnStats().get(0) instanceof PrimitiveTypeColumnStats);
                    assertEquals(1, classifier.getUnSupportCollectColumns().size());
                    var unsupported = classifier.getUnSupportCollectColumns().get(0);
                    assertTrue(unsupported instanceof ComplexTypeColumnStats);
                    assertEquals("''", unsupported.getMax());
                    assertEquals("''", unsupported.getMin());
                    assertEquals("00", unsupported.getNDV());
                }
            }
        }
    }

    @Test
    public void testGeoPseudoTypeMatching() {
        for (PrimitiveType primitive : new PrimitiveType[] {PrimitiveType.GEOGRAPHY, PrimitiveType.GEOMETRY}) {
            ScalarType geo = new GeoType(primitive, descriptor(primitive));
            for (Type type : List.of(new ScalarType(primitive), geo,
                    TypeDeserializer.fromThrift(TypeSerializer.toThrift(geo)),
                    TypeDeserializer.fromProtobuf(TypeSerializer.toProtobuf(geo)))) {
                assertTrue(type.matchesType(AnyElementType.ANY_ELEMENT));
                assertTrue(AnyElementType.ANY_ELEMENT.matchesType(type));
                assertEquals(primitive == PrimitiveType.GEOGRAPHY,
                        type.matchesType(AnyGeographyType.GEOGRAPHY));
                assertEquals(primitive == PrimitiveType.GEOGRAPHY,
                        AnyGeographyType.GEOGRAPHY.matchesType(type));
                assertFalse(type.matchesType(AnyArrayType.ANY_ARRAY));
                assertFalse(type.matchesType(AnyMapType.ANY_MAP));
                assertFalse(type.matchesType(AnyStructType.ANY_STRUCT));
                assertFalse(type.matchesType(IntegerType.INT));
                assertFalse(type.matchesType(VarbinaryType.VARBINARY));
                assertEquals(geo.equals(type), geo.matchesType(type));
            }
            GeoTypeDescriptor metadata = descriptor(primitive);
            ScalarType withoutSrid = new GeoType(primitive, new GeoTypeDescriptor(
                    metadata.logicalType(), metadata.edgeAlgorithm(), metadata.crs(), null));
            assertFalse(geo.matchesType(withoutSrid));
            assertFalse(withoutSrid.matchesType(geo));
        }
        assertFalse(GeoType.createGeographyType(descriptor(PrimitiveType.GEOGRAPHY))
                .matchesType(GeoType.createGeometryType(descriptor(PrimitiveType.GEOMETRY))));
    }

    @Test
    public void testOrdinaryPartitionStatisticsAndPseudoTypes() {
        for (Type type : List.of(IntegerType.INT, VarcharType.VARCHAR, DateType.DATE,
                new ArrayType(IntegerType.INT), new ArrayType(new ArrayType(IntegerType.INT)))) {
            assertTrue(type.canPartitionBy());
            assertTrue(type.canStatistic());
            assertTrue(type.matchesType(AnyElementType.ANY_ELEMENT));
        }
        Type map = new MapType(IntegerType.INT, VarcharType.VARCHAR);
        assertFalse(map.canPartitionBy());
        assertTrue(map.canStatistic());
        for (Type type : List.of(JsonType.JSON, VarbinaryType.VARBINARY,
                new StructType(List.of(IntegerType.INT)))) {
            assertFalse(type.canPartitionBy());
            assertFalse(type.canStatistic());
        }
    }

    @Test
    public void testRejectEmptyCrsEvenWithSrid() throws Exception {
        var codec = ProtobufProxy.create(PTypeDesc.class);
        for (PrimitiveType primitive : new PrimitiveType[] {PrimitiveType.GEOGRAPHY, PrimitiveType.GEOMETRY}) {
            GeoTypeDescriptor metadata = descriptor(primitive);
            for (Integer srid : new Integer[] {null, 4326}) {
                GeoTypeDescriptor emptyCrs = new GeoTypeDescriptor(metadata.logicalType(), metadata.edgeAlgorithm(), "", srid);
                assertThrows(IllegalArgumentException.class, () -> new GeoType(primitive, emptyCrs));
                ScalarType valid = new GeoType(primitive, new GeoTypeDescriptor(metadata.logicalType(),
                        metadata.edgeAlgorithm(), metadata.crs(), srid));
                assertEquals(valid, TypeDeserializer.fromThrift(TypeSerializer.toThrift(valid)));
                assertEquals(valid, TypeDeserializer.fromProtobuf(TypeSerializer.toProtobuf(valid)));
                for (boolean missing : new boolean[] {false, true}) {
                    TTypeDesc thrift = TypeSerializer.toThrift(valid);
                    if (missing) {
                        thrift.types.get(0).scalar_type.geo.unsetCrs();
                    } else {
                        thrift.types.get(0).scalar_type.geo.setCrs("");
                    }
                    TTypeDesc decoded = new TTypeDesc();
                    new TDeserializer().deserialize(decoded, new TSerializer().serialize(thrift));
                    assertThrows(IllegalArgumentException.class, () -> TypeDeserializer.fromThrift(decoded));
                    PTypeDesc proto = TypeSerializer.toProtobuf(valid);
                    proto.types.get(0).scalarType.geo.crs = missing ? null : "";
                    PTypeDesc decodedProto = codec.decode(codec.encode(proto));
                    assertThrows(IllegalArgumentException.class, () -> TypeDeserializer.fromProtobuf(decodedProto));
                }
            }
        }
    }


    @Test
    public void testDescriptorAwareGeoIdentityCast() {
        Type geometry3857 = GeoType.createGeometryType("EPSG:3857");
        Type geometry4326 = GeoType.createGeometryType("EPSG:4326");
        ScalarType geography = GeoType.createGeographyType(descriptor(PrimitiveType.GEOGRAPHY));
        for (Type geo : List.of(geometry3857, geometry4326, geography)) {
            for (Type wrapped : geoCastTypes(geo)) {
                assertTrue(TypeManager.canCastTo(wrapped, wrapped.clone()));
                assertTrue(TypeManager.canCastTo(NullType.NULL, wrapped));
            }
        }
        assertTrue(TypeManager.canCastTo(new ArrayType(NullType.NULL), new ArrayType(geometry3857)));
        GeoTypeDescriptor metadata = geography.getGeoDescriptor();
        Type differentEdge = GeoType.createGeographyType(new GeoTypeDescriptor(
                metadata.logicalType(), GeoTypeDescriptor.EdgeAlgorithm.KARNEY,
                metadata.crs(), metadata.srid()));
        Type differentSrid = GeoType.createGeographyType(new GeoTypeDescriptor(
                metadata.logicalType(), metadata.edgeAlgorithm(), metadata.crs(), null));
        Type differentCrs = GeoType.createGeographyType(new GeoTypeDescriptor(
                metadata.logicalType(), metadata.edgeAlgorithm(), "EPSG:4326", metadata.srid()));
        for (Type[] pair : List.of(new Type[] {geometry3857, geometry4326}, new Type[] {geography, geometry4326},
                new Type[] {geography, differentCrs}, new Type[] {geography, differentEdge},
                new Type[] {geography, differentSrid},
                new Type[] {geography, VarcharType.VARCHAR}, new Type[] {geometry3857, VarbinaryType.VARBINARY})) {
            List<Type> from = geoCastTypes(pair[0]);
            List<Type> to = geoCastTypes(pair[1]);
            for (int i = 0; i < from.size(); i++) {
                assertFalse(TypeManager.canCastTo(from.get(i), to.get(i)));
                assertFalse(TypeManager.canCastTo(to.get(i), from.get(i)));
            }
        }
        assertTrue(TypeManager.canCastTo(new ArrayType(IntegerType.INT), new ArrayType(IntegerType.BIGINT)));
        assertFalse(TypeManager.canCastTo(new ArrayType(IntegerType.INT), IntegerType.INT));
        assertFalse(TypeManager.canCastTo(AnyArrayType.ANY_ARRAY, AnyArrayType.ANY_ARRAY));
        assertFalse(TypeManager.canCastTo(AnyArrayType.ANY_ARRAY, new ArrayType(IntegerType.INT)));
    }

    private static List<Type> geoCastTypes(Type leaf) {
        return List.of(leaf, new ArrayType(leaf), new MapType(IntegerType.INT, leaf),
                new StructType(List.of(leaf)), new ArrayType(new StructType(List.of(new ArrayType(leaf)))));
    }

    @Test
    public void testGeoSemanticCompatibilityDoesNotEnableCasts() {
        for (PrimitiveType primitive : new PrimitiveType[] {PrimitiveType.GEOGRAPHY, PrimitiveType.GEOMETRY}) {
            GeoTypeDescriptor metadata = descriptor(primitive);
            ScalarType withSrid = new GeoType(primitive, metadata);
            ScalarType withoutSrid = new GeoType(primitive, new GeoTypeDescriptor(
                    metadata.logicalType(), metadata.edgeAlgorithm(), metadata.crs(), null));

            assertNotEquals(withSrid, withoutSrid);
            assertTrue(metadata.isSemanticallyCompatible(withoutSrid.getGeoDescriptor()));
            assertTrue(withoutSrid.getGeoDescriptor().isSemanticallyCompatible(metadata));
            assertFalse(TypeManager.canCastTo((Type) withSrid, withoutSrid));
            assertFalse(TypeManager.canCastTo((Type) withoutSrid, withSrid));
            assertTrue(TypeManager.canCastTo(NullType.NULL, withSrid));
            assertFalse(TypeManager.isImplicitlyCastable(withSrid, withoutSrid, true));
            assertFalse(TypeManager.isImplicitlyCastable(withoutSrid, withSrid, true));
            assertTrue(TypeManager.isImplicitlyCastable(NullType.NULL, withSrid, true));
            assertTrue(TypeManager.getAssignmentCompatibleType(withSrid, withoutSrid, true).isInvalid());
            assertTrue(TypeManager.getAssignmentCompatibleType(withoutSrid, withSrid, true).isInvalid());

            for (Type[] pair : List.of(
                    new Type[] {new ArrayType(withSrid), new ArrayType(withoutSrid)},
                    new Type[] {new MapType(IntegerType.INT, withSrid),
                            new MapType(IntegerType.INT, withoutSrid)},
                    new Type[] {new StructType(List.of(withSrid)), new StructType(List.of(withoutSrid))})) {
                assertFalse(TypeManager.canCastTo(pair[0], pair[1]));
                assertFalse(TypeManager.canCastTo(pair[1], pair[0]));
                assertTrue(TypeManager.getCommonSuperType(pair[0], pair[1]).isInvalid());
            }
        }
    }

    @Test
    public void testGeoCrsAndSridConflicts() {
        for (PrimitiveType primitive : new PrimitiveType[] {PrimitiveType.GEOGRAPHY, PrimitiveType.GEOMETRY}) {
            GeoTypeDescriptor metadata = descriptor(primitive);
            ScalarType geo = new GeoType(primitive, metadata);
            ScalarType differentCrs = new GeoType(primitive, new GeoTypeDescriptor(
                    metadata.logicalType(), metadata.edgeAlgorithm(), "EPSG:4326", 4326));

            assertFalse(metadata.isSemanticallyCompatible(differentCrs.getGeoDescriptor()));
            assertFalse(TypeManager.canCastTo(geo, differentCrs));
            assertFalse(TypeManager.canCastTo(differentCrs, geo));
            assertFalse(TypeManager.isImplicitlyCastable(geo, differentCrs, true));
            assertIncompatibleGeoPair(geo, differentCrs);
            assertThrows(IllegalArgumentException.class, () -> new GeoType(primitive,
                    new GeoTypeDescriptor(metadata.logicalType(), metadata.edgeAlgorithm(), metadata.crs(), 3857)));
            assertThrows(IllegalArgumentException.class, () -> new GeoType(primitive,
                    new GeoTypeDescriptor(metadata.logicalType(), metadata.edgeAlgorithm(), "EPSG:3857", 4326)));
        }
        ScalarType geography = new GeoType(
                PrimitiveType.GEOGRAPHY, descriptor(PrimitiveType.GEOGRAPHY));
        ScalarType geometry = new GeoType(
                PrimitiveType.GEOMETRY, descriptor(PrimitiveType.GEOMETRY));
        assertFalse(TypeManager.canCastTo(geography, geometry));
        assertFalse(TypeManager.canCastTo(geometry, geography));
        assertIncompatibleGeoPair(geography, geometry);
    }

    @Test
    public void testGeoCastOverloadsAgree() {
        for (PrimitiveType primitive : new PrimitiveType[] {PrimitiveType.GEOGRAPHY, PrimitiveType.GEOMETRY}) {
            GeoTypeDescriptor metadata = descriptor(primitive);
            ScalarType geo = new GeoType(primitive, metadata);
            assertGeoCastOverloads(true, geo, new GeoType(primitive, new GeoTypeDescriptor(
                    metadata.logicalType(), metadata.edgeAlgorithm(),
                    metadata.crs(), metadata.srid())));
            assertGeoCastOverloads(true, NullType.NULL, geo);
            assertGeoCastOverloads(false, geo, NullType.NULL);
            PrimitiveType otherKind = primitive == PrimitiveType.GEOGRAPHY ? PrimitiveType.GEOMETRY : PrimitiveType.GEOGRAPHY;
            for (ScalarType other : List.of(
                    new GeoType(primitive, new GeoTypeDescriptor(metadata.logicalType(),
                            metadata.edgeAlgorithm(), "EPSG:4326", 4326)),
                    new GeoType(primitive, new GeoTypeDescriptor(metadata.logicalType(),
                            metadata.edgeAlgorithm(), metadata.crs(), null)),
                    new GeoType(otherKind, descriptor(otherKind)), VarcharType.VARCHAR, VarbinaryType.VARBINARY)) {
                assertGeoCastOverloads(false, geo, other);
                assertGeoCastOverloads(false, other, geo);
            }
        }
        ScalarType geography = GeoType.createGeographyType(descriptor(PrimitiveType.GEOGRAPHY));
        GeoTypeDescriptor metadata = geography.getGeoDescriptor();
        ScalarType differentEdge = GeoType.createGeographyType(new GeoTypeDescriptor(
                metadata.logicalType(), GeoTypeDescriptor.EdgeAlgorithm.KARNEY,
                metadata.crs(), metadata.srid()));
        assertGeoCastOverloads(false, geography, differentEdge);
        assertGeoCastOverloads(false, differentEdge, geography);
    }

    private static void assertGeoCastOverloads(boolean expected, ScalarType from, ScalarType to) {
        assertEquals(expected, TypeManager.canCastTo((Type) from, (Type) to));
        assertEquals(expected, TypeManager.canCastTo(from, to));
    }

    @Test
    public void testCanonicalCrsDefinesTypeIdentity() {
        List<List<String>> compatible = List.of(
                List.of("EPSG:3857", "epsg:3857"),
                List.of("EPSG:03857", "EpSg:03857"),
                List.of("OGC:CRS84", "ogc:crs84"),
                List.of("LOCAL:CITY", "Local:City"));
        List<List<String>> incompatible = List.of(
                List.of("EPSG:3857", "EPSG:03857"),
                List.of("EPSG:3857", "EPSG:4326"),
                List.of("EPSG:4326", "OGC:CRS84"),
                List.of("EPSG:3857", "ESRI:3857"),
                List.of("LOCAL:City", "LOCAL:Region"),
                List.of("LOCAL:City", "LOCAL:City "),
                List.of("LOCAL:Ä", "LOCAL:ä"),
                List.of("OGC:CRſ84", "OGC:CRS84"));
        for (List<String> pair : compatible) {
            GeoType left = GeoType.createGeometryType(pair.get(0));
            GeoType right = GeoType.createGeometryType(pair.get(1));
            assertEquals(pair.get(0), right.getGeoDescriptor().crs());
            assertEquals(left, right);
            assertEquals(left.hashCode(), right.hashCode());
        }
        for (List<String> pair : incompatible) {
            assertNotEquals(GeoTypeDescriptor.geometry(pair.get(0)), GeoTypeDescriptor.geometry(pair.get(1)));
        }

        GeoType lower = GeoType.createGeometryType("EpSg:03857");
        GeoType upper = GeoType.createGeometryType("EPSG:03857");
        assertEquals(1, new HashSet<>(List.of(lower, upper)).size());
        assertEquals("GEOMETRY('EPSG:03857')", lower.toSql());
        assertEquals(Integer.valueOf(3857), lower.getGeoDescriptor().srid());
        assertEquals(lower, TypeDeserializer.fromThrift(TypeSerializer.toThrift(lower)));
        assertEquals(lower, TypeDeserializer.fromProtobuf(TypeSerializer.toProtobuf(lower)));
        assertEquals(lower, GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(lower, Type.class), Type.class));
        assertEquals(lower, TypeProtoConverter.fromProto(TypeProtoConverter.toProto(lower)));
        assertFalse(lower.getGeoDescriptor().isSemanticallyCompatible(GeoTypeDescriptor.geography("EpSg:03857")));
    }

    @ParameterizedTest
    @CsvSource(value = {
            "epsg:3857, EPSG:3857, 3857",
            "EpSg:03857, EPSG:03857, 3857",
            "Local:City, LOCAL:CITY, NULL",
            "epsg:3857, EPSG:3857, NULL"
    }, nullValues = "NULL")
    public void testConstructorCanonicalizesCrsAndPreservesSrid(String crs, String expectedCrs, Integer srid) {
        var logicalType = GeoTypeDescriptor.LogicalType.GEOMETRY;
        var edgeAlgorithm = GeoTypeDescriptor.EdgeAlgorithm.PLANAR;
        var descriptor = new GeoTypeDescriptor(logicalType, edgeAlgorithm, crs, srid);
        var expected = new GeoTypeDescriptor(logicalType, edgeAlgorithm, expectedCrs, srid);
        assertEquals(expectedCrs, descriptor.crs());
        assertEquals(srid, descriptor.srid());
        assertEquals(expected, descriptor);
        assertEquals(expected.hashCode(), descriptor.hashCode());
    }

    @Test
    public void testTypeValidationRejectsConflictingSridFromConstructor() {
        var descriptor = new GeoTypeDescriptor(GeoTypeDescriptor.LogicalType.GEOMETRY,
                GeoTypeDescriptor.EdgeAlgorithm.PLANAR, "epsg:3857", 4326);
        assertEquals(Integer.valueOf(4326), descriptor.srid());
        assertThrows(IllegalArgumentException.class, () -> GeoType.createGeometryType(descriptor));
    }

    @Test
    public void testGeometrySridUsesBackendIntegerSyntax() {
        for (String crs : List.of("EPSG:4326", "EPSG:004326", "epsg:004326", "OGC:CRS84", "ogc:crs84")) {
            assertEquals(Integer.valueOf(4326), GeoTypeDescriptor.geometry(crs).srid());
        }
        assertEquals(Integer.valueOf(-4326), GeoTypeDescriptor.geometry("EPSG:-4326").srid());
        assertEquals(Integer.valueOf(0), GeoTypeDescriptor.geometry("EPSG:-0").srid());
        assertEquals(Integer.valueOf(Integer.MIN_VALUE), GeoTypeDescriptor.geometry("EPSG:-2147483648").srid());
        assertEquals(Integer.valueOf(Integer.MAX_VALUE), GeoTypeDescriptor.geometry("EPSG:2147483647").srid());
        for (String crs : List.of("EPSG:+4326", "EPSG:４３２６", "EPSG: 4326", "EPSG:4326 ",
                "EPSG:", "EPSG:-", "EPSG:2147483648", "EPSG:-2147483649", "CUSTOM:LOCAL", "OGC:CRſ84")) {
            GeoTypeDescriptor descriptor = GeoTypeDescriptor.geometry(crs);
            assertNull(descriptor.srid(), crs);
            assertEquals(crs, descriptor.crs());
            descriptor.validate(PrimitiveType.GEOMETRY);
        }
    }

    @Test
    public void testUnsupportedGeoCommonTypes() {
        List<ScalarType> ordinary = List.of(BooleanType.BOOLEAN, IntegerType.INT, IntegerType.BIGINT,
                FloatType.DOUBLE, DateType.DATE, DateType.DATETIME, VarcharType.VARCHAR,
                TypeFactory.createVarcharType(16), TypeFactory.createCharType(8), VarbinaryType.VARBINARY,
                TypeFactory.createDecimalV2Type(10, 2),
                TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL32, 9, 2),
                TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL64, 18, 4),
                TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL128, 38, 8),
                TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL256, 76, 8), JsonType.JSON, VariantType.VARIANT);
        for (PrimitiveType primitive : new PrimitiveType[] {PrimitiveType.GEOGRAPHY, PrimitiveType.GEOMETRY}) {
            GeoTypeDescriptor metadata = descriptor(primitive);
            ScalarType geo = new GeoType(primitive, metadata);
            for (ScalarType other : ordinary) {
                assertIncompatibleGeoPair(geo, other);
            }
            assertIncompatibleGeoPair(geo, new ScalarType(primitive));
            assertIncompatibleGeoPair(geo, new GeoType(primitive, new GeoTypeDescriptor(
                    metadata.logicalType(), metadata.edgeAlgorithm(), "EPSG:4326", 4326)));
        }
        assertIncompatibleGeoPair(
                GeoType.createGeographyType(descriptor(PrimitiveType.GEOGRAPHY)),
                GeoType.createGeometryType(descriptor(PrimitiveType.GEOMETRY)));
    }

    @Test
    public void testNestedGeoCommonTypeDiagnostic() {
        for (PrimitiveType primitive : new PrimitiveType[] {PrimitiveType.GEOGRAPHY, PrimitiveType.GEOMETRY}) {
            ScalarType geo = new GeoType(primitive, descriptor(primitive));
            List<Type> geoTypes = List.of(geo, new ArrayType(geo), new MapType(IntegerType.INT, geo),
                    new MapType(geo, IntegerType.INT), new StructType(List.of(geo)));
            List<Type> intTypes = List.of(IntegerType.INT, new ArrayType(IntegerType.INT),
                    new MapType(IntegerType.INT, IntegerType.INT), new MapType(IntegerType.INT, IntegerType.INT),
                    new StructType(List.of(IntegerType.INT)));
            for (int i = 0; i < geoTypes.size(); i++) {
                Type left = geoTypes.get(i);
                Type right = intTypes.get(i);
                assertTrue(TypeManager.getCommonSuperType(left, right).isInvalid());
                assertTrue(TypeManager.getCommonSuperType(right, left).isInvalid());
                SemanticException error = assertThrows(SemanticException.class,
                        () -> TypeManager.getCommonSuperType(List.of(left, right)));
                assertTrue(error.getMessage().contains("cannot be matched"));
            }
        }
    }

    @Test
    public void testCommonTypeShortcutsUnchanged() {
        for (PrimitiveType primitive : new PrimitiveType[] {PrimitiveType.GEOGRAPHY, PrimitiveType.GEOMETRY}) {
            ScalarType geo = new GeoType(primitive, descriptor(primitive));
            for (boolean strict : new boolean[] {false, true}) {
                assertSame(geo, TypeManager.getAssignmentCompatibleType(geo, geo.clone(), strict));
                assertTrue(TypeManager.isImplicitlyCastable(geo, geo.clone(), strict));
                assertSame(geo, TypeManager.getAssignmentCompatibleType(geo, NullType.NULL, strict));
                assertSame(geo, TypeManager.getAssignmentCompatibleType(NullType.NULL, geo, strict));
                assertSame(UnknownType.UNKNOWN_TYPE,
                        TypeManager.getAssignmentCompatibleType(geo, UnknownType.UNKNOWN_TYPE, strict));
                assertSame(InvalidType.INVALID,
                        TypeManager.getAssignmentCompatibleType(geo, InvalidType.INVALID, strict));
            }
            assertTrue(TypeManager.canCastTo((Type) geo, geo.clone()));
            assertTrue(TypeManager.canCastTo(NullType.NULL, geo));
        }
        assertEquals(IntegerType.BIGINT, TypeManager.getCommonSuperType(IntegerType.INT, IntegerType.BIGINT));
        assertEquals(VarcharType.VARCHAR, TypeManager.getCommonSuperType(IntegerType.INT, VarcharType.VARCHAR));
        assertEquals(TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL64, 18, 2), TypeManager.getCommonSuperType(
                TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL32, 9, 2),
                TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL64, 18, 2)));
    }

    private static void assertIncompatibleGeoPair(ScalarType left, ScalarType right) {
        for (boolean strict : new boolean[] {false, true}) {
            assertSame(InvalidType.INVALID, TypeManager.getAssignmentCompatibleType(left, right, strict));
            assertSame(InvalidType.INVALID, TypeManager.getAssignmentCompatibleType(right, left, strict));
        }
    }
}
