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

package com.starrocks.persist.image;

import com.starrocks.authentication.UserIdentityUtils;
import com.starrocks.catalog.AggregateFunction;
import com.starrocks.catalog.Catalog;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.DefaultExpr;
import com.starrocks.catalog.DiskInfo;
import com.starrocks.catalog.FsBroker;
import com.starrocks.catalog.Function;
import com.starrocks.catalog.GlobalFunctionMgr;
import com.starrocks.catalog.Resource;
import com.starrocks.catalog.ScalarFunction;
import com.starrocks.catalog.SqlFunction;
import com.starrocks.catalog.TableFunction;
import com.starrocks.ha.FrontendNodeType;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.persist.gson.SubtypeNotFoundException;
import com.starrocks.persist.proto.AggStateDescPB;
import com.starrocks.persist.proto.AggregateFunctionPB;
import com.starrocks.persist.proto.ArrayTypePB;
import com.starrocks.persist.proto.BackendPB;
import com.starrocks.persist.proto.ColumnPB;
import com.starrocks.persist.proto.ComputeNodeCorePB;
import com.starrocks.persist.proto.ComputeNodePB;
import com.starrocks.persist.proto.ComputeResourcePB;
import com.starrocks.persist.proto.DefaultExprPB;
import com.starrocks.persist.proto.DiskInfoPB;
import com.starrocks.persist.proto.FrontendPB;
import com.starrocks.persist.proto.FsBrokerPB;
import com.starrocks.persist.proto.FunctionCorePB;
import com.starrocks.persist.proto.FunctionNamePB;
import com.starrocks.persist.proto.FunctionPB;
import com.starrocks.persist.proto.GeoTypeDescriptorPB;
import com.starrocks.persist.proto.HiveResourcePB;
import com.starrocks.persist.proto.MapTypePB;
import com.starrocks.persist.proto.NodeMgrPB;
import com.starrocks.persist.proto.ResourceCorePB;
import com.starrocks.persist.proto.ResourcePB;
import com.starrocks.persist.proto.ScalarFunctionPB;
import com.starrocks.persist.proto.ScalarTypePB;
import com.starrocks.persist.proto.SparkResourcePB;
import com.starrocks.persist.proto.SqlFunctionPB;
import com.starrocks.persist.proto.StringListPB;
import com.starrocks.persist.proto.StringMapPB;
import com.starrocks.persist.proto.StructFieldPB;
import com.starrocks.persist.proto.StructTypePB;
import com.starrocks.persist.proto.TableFunctionPB;
import com.starrocks.persist.proto.TypePB;
import com.starrocks.persist.proto.UserIdentityPB;
import com.starrocks.server.NodeMgr;
import com.starrocks.system.Backend;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.Frontend;
import com.starrocks.type.AggStateDesc;
import com.starrocks.type.GeoType;
import com.starrocks.type.MapType;
import com.starrocks.type.NullType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.ScalarType;
import com.starrocks.type.StructType;
import com.starrocks.type.TypeProtoConverter;
import com.starrocks.warehouse.cngroup.ComputeResource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ImageV3FieldPresenceTest {
    private static final TypePB INT = TypePB.newBuilder().setKind(TypePB.Kind.SCALAR)
            .setScalar(ScalarTypePB.newBuilder().setType(ScalarTypePB.PrimitiveType.INT)).build();
    private static final FunctionCorePB FUNCTION = FunctionCorePB.newBuilder()
            .setName(FunctionNamePB.newBuilder().setFn("f")).setRetType(INT).build();

    @Test
    void nodeDefaultsAndExplicitZeroes() throws Exception {
        ComputeNodeCorePB base = ComputeNodeCorePB.newBuilder().setId(41).setHost("host").build();
        ComputeNode restored = ComputeNode.fromProto(ComputeNodePB.newBuilder().setCore(base).build());
        assertEquals("", restored.getVersion());
        assertEquals("", restored.getHeartbeatErrMsg());
        assertEquals(-1, restored.getBrpcPort());
        assertEquals(-1, restored.getArrowFlightPort());
        assertEquals(-1L, restored.getLastMissingHeartbeatTime());
        assertEquals(Backend.BackendState.free, restored.getBackendState());
        assertEquals(ComputeNode.Status.CONNECTING, restored.getStatus());

        // A backend uses the same core. Writing a real model must retain each explicit zero on the wire.
        ComputeNodeCorePB zero = base.toBuilder().setBrpcPort(0).setArrowFlightPort(0).setLastMissingHeartbeatTime(0)
                .setBackendState(0).setSupportLakeIndexFastPath(false).setVersion("").setHeartbeatErrMsg("").build();
        Backend backend = Backend.fromProto(BackendPB.newBuilder().setCore(zero).build());
        BackendPB encoded = BackendPB.parseFrom(backend.toBackendProto().toByteArray());
        assertTrue(encoded.getCore().hasBrpcPort());
        assertTrue(encoded.getCore().hasArrowFlightPort());
        assertTrue(encoded.getCore().hasLastMissingHeartbeatTime());
        assertTrue(encoded.getCore().hasBackendState());
        assertTrue(encoded.getCore().hasSupportLakeIndexFastPath());
        assertTrue(encoded.getCore().hasVersion());
        assertTrue(encoded.getCore().hasHeartbeatErrMsg());
        Backend loaded = Backend.fromProto(encoded);
        assertEquals(0, loaded.getBrpcPort());
        assertEquals(0, loaded.getArrowFlightPort());
        assertEquals(0L, loaded.getLastMissingHeartbeatTime());
        assertEquals(Backend.BackendState.using, loaded.getBackendState());
        assertFalse(loaded.isSupportLakeIndexFastPath());

        FsBroker broker = FsBroker.fromProto(FsBrokerPB.getDefaultInstance());
        assertEquals(-1L, broker.lastStartTime);
        broker.lastStartTime = 0;
        FsBrokerPB brokerPB = FsBrokerPB.parseFrom(broker.toProto().toByteArray());
        assertTrue(brokerPB.hasLastStartTime());
        assertEquals(0L, FsBroker.fromProto(brokerPB).lastStartTime);
    }

    @Test
    void nodeManagerMissingSubmessages(@TempDir Path dir) throws Exception {
        Path file = LoadImageTestSupport.save(dir, image -> {
            try (SectionWriter writer = image.beginSection(SectionId.NODE_MGR)) {
                writer.writeManager(NodeMgrPB.getDefaultInstance());
            }
        });
        NodeMgr loaded = new NodeMgr();
        LoadImageTestSupport.load(file, loaded.getImageV3Loaders());
        NodeMgrPB saved = loaded.toProto();
        assertTrue(saved.hasLeaderIp());
        assertEquals("", saved.getLeaderIp());
        assertTrue(saved.hasLeaderRpcPort());
        assertTrue(saved.hasLeaderHttpPort());
        assertNotNull(loaded.getClusterInfo());
        assertNotNull(loaded.getBrokerMgr());
    }

    @Test
    void columnDefaultsAndExplicitZeroes() throws Exception {
        ColumnPB base = ColumnPB.newBuilder().setName("c").build();
        Column missing = Column.fromProto(base);
        assertEquals(-1, missing.getUniqueId());
        assertEquals(-1L, missing.getCreatedTime());
        assertEquals("c", missing.getColumnId().getId());
        assertEquals("c", Column.fromProto(base.toBuilder().setColumnId("").build()).getColumnId().getId());
        assertSame(NullType.NULL, missing.getType());
        assertNull(missing.getComment());
        AggStateDesc sharedState = NullType.NULL.getAggStateDesc();
        Column missingType = Column.fromProto(base.toBuilder().setAggStateDesc(AggStateDescPB.newBuilder()
                .setFunctionName("sum").setReturnType(INT)).build());
        assertNull(missingType.getAggStateDesc());
        assertSame(sharedState, NullType.NULL.getAggStateDesc());

        Column zero = Column.fromProto(base.toBuilder().setUniqueId(0).setCreatedTime(0).setComment("").build());
        ColumnPB wire = ColumnPB.parseFrom(zero.toProto().toByteArray());
        assertTrue(wire.hasUniqueId());
        assertTrue(wire.hasCreatedTime());
        assertTrue(wire.hasComment());
        assertTrue(wire.hasIsKey());
        Column restored = Column.fromProto(wire);
        assertEquals(0, restored.getUniqueId());
        assertEquals(0L, restored.getCreatedTime());
        assertEquals("", restored.getComment());

        DefaultExpr legacy = GsonUtils.GSON.fromJson("{\"expr\":\"now(3)\"}", DefaultExpr.class);
        assertTrue(DefaultExpr.fromProto(legacy.toProto()).hasArgs());
        DefaultExprPB explicit = DefaultExprPB.parseFrom(new DefaultExpr("now(3)", false).toProto().toByteArray());
        assertTrue(explicit.hasHasArguments());
        assertFalse(DefaultExpr.fromProto(explicit).hasArgs());
    }

    @Test
    void functionDefaultsAndExplicitFalse() throws Exception {
        FunctionPB scalar = FunctionPB.newBuilder().setKind(FunctionPB.Kind.SCALAR).setCore(FUNCTION)
                .setScalar(ScalarFunctionPB.getDefaultInstance()).build();
        ScalarFunction missing = (ScalarFunction) Function.fromProto(scalar);
        assertTrue(missing.getIsolationType());
        assertEquals("", missing.getChecksum());
        ScalarFunction explicitlyShared = (ScalarFunction) Function.fromProto(scalar.toBuilder()
                .setScalar(ScalarFunctionPB.newBuilder().setIsolated(false)).build());
        FunctionPB wire = FunctionPB.parseFrom(explicitlyShared.toProto().toByteArray());
        assertTrue(wire.getScalar().hasIsolated());
        assertTrue(wire.getCore().hasChecksum());
        assertFalse(((ScalarFunction) Function.fromProto(wire)).getIsolationType());

        FunctionPB aggregate = FunctionPB.newBuilder().setKind(FunctionPB.Kind.AGGREGATE).setCore(FUNCTION)
                .setAggregate(AggregateFunctionPB.getDefaultInstance()).build();
        assertTrue(((AggregateFunction) Function.fromProto(aggregate)).getIsolationType());
        AggregateFunction shared = (AggregateFunction) Function.fromProto(aggregate.toBuilder()
                .setAggregate(AggregateFunctionPB.newBuilder().setIsolated(false)).build());
        wire = FunctionPB.parseFrom(shared.toProto().toByteArray());
        assertTrue(wire.getAggregate().hasIsolated());
        assertFalse(((AggregateFunction) Function.fromProto(wire)).getIsolationType());

        FunctionPB table = FunctionPB.newBuilder().setKind(FunctionPB.Kind.TABLE).setCore(FUNCTION)
                .setTable(TableFunctionPB.getDefaultInstance()).build();
        TableFunction restored = (TableFunction) Function.fromProto(table);
        assertTrue(restored.toProto().getTable().hasSymbolName());
        assertEquals("", restored.toProto().getTable().getSymbolName());
        assertFalse(restored.toProto().getTable().hasDefaultColumnNames());

        FunctionPB sql = FunctionPB.newBuilder().setKind(FunctionPB.Kind.SQL).setCore(FUNCTION)
                .setSql(SqlFunctionPB.getDefaultInstance()).build();
        SqlFunction sqlFunction = (SqlFunction) Function.fromProto(sql);
        assertEquals("", sqlFunction.getChecksum());
        assertNull(sqlFunction.getSql());
        SqlFunction emptySql = (SqlFunction) Function.fromProto(sql.toBuilder().setSql(SqlFunctionPB.newBuilder()
                .setSql("")).build());
        assertTrue(emptySql.toProto().getSql().hasSql());
        assertEquals("", ((SqlFunction) Function.fromProto(emptySql.toProto())).getSql());
    }

    @Test
    void malformedFunctionDoesNotBlockFollowingEntries(@TempDir Path dir) throws Exception {
        FunctionPB.Builder scalar = FunctionPB.newBuilder().setKind(FunctionPB.Kind.SCALAR)
                .setScalar(ScalarFunctionPB.getDefaultInstance());
        FunctionPB missingName = scalar.build();
        FunctionCorePB.Builder core = FUNCTION.toBuilder().addArgTypes(INT).addArgTypes(INT)
                .setArgNames(StringListPB.newBuilder().addValues("only_one"));
        FunctionPB partial = scalar.setCore(core).build();
        FunctionPB valid = scalar.setCore(FUNCTION.toBuilder().setName(FunctionNamePB.newBuilder().setFn("next"))).build();
        Path file = LoadImageTestSupport.save(dir, image -> {
            try (SectionWriter writer = image.beginSection(SectionId.GLOBAL_FUNCTION_MGR)) {
                writer.writeEntry(missingName);
                writer.writeEntry(partial);
                writer.writeEntry(valid);
            }
        });
        GlobalFunctionMgr manager = new GlobalFunctionMgr();
        LoadImageTestSupport.load(file, manager.getImageV3Loaders());
        List<Function> functions = manager.getFunctions();
        assertEquals(2, functions.size());
        Function recovered = functions.stream().filter(f -> f.functionName().equals("f")).findFirst().orElseThrow();
        assertFalse(recovered.hasNamedArg());
        assertEquals(2, recovered.getArgs().length);
        assertTrue(functions.stream().anyMatch(f -> f.functionName().equals("next")));
    }

    @Test
    void typeDefaultsAndExplicitZeroes() throws Exception {
        assertEquals(-1, ((ScalarType) TypeProtoConverter.fromProto(INT)).getLength());
        TypePB zeroLength = INT.toBuilder().setScalar(INT.getScalar().toBuilder().setLen(0)).build();
        TypePB wire = TypePB.parseFrom(TypeProtoConverter.toProto(TypeProtoConverter.fromProto(zeroLength)).toByteArray());
        assertTrue(wire.getScalar().hasLen());
        assertEquals(0, ((ScalarType) TypeProtoConverter.fromProto(wire)).getLength());

        GeoType geometry = GeoType.createGeometryType("EPSG:3857");
        TypePB geo = TypeProtoConverter.toProto(geometry);
        ScalarTypePB.Builder noLength = geo.getScalar().toBuilder().clearLen();
        assertEquals(geometry.getLength(),
                ((GeoType) TypeProtoConverter.fromProto(geo.toBuilder().setScalar(noLength).build())).getLength());

        StructFieldPB field = StructFieldPB.newBuilder().setName("f").setType(INT).build();
        TypePB struct = TypePB.newBuilder().setKind(TypePB.Kind.STRUCT)
                .setStruct(StructTypePB.newBuilder().addFields(field)).build();
        StructType restored = (StructType) TypeProtoConverter.fromProto(struct);
        assertFalse(restored.isNamed());
        assertEquals(-1, restored.getField(0).getFieldId());
        assertEquals("", restored.getField(0).getFieldPhysicalName());
        assertNull(restored.getField(0).getComment());

        StructTypePB explicit = struct.getStruct().toBuilder().setNamed(false)
                .setFields(0, field.toBuilder().setFieldId(0).setFieldPhysicalName("").setComment("")).build();
        wire = TypePB.parseFrom(TypeProtoConverter.toProto(TypeProtoConverter.fromProto(
                struct.toBuilder().setStruct(explicit).build())).toByteArray());
        assertTrue(wire.getStruct().hasNamed());
        assertTrue(wire.getStruct().getFields(0).hasFieldId());
        assertTrue(wire.getStruct().getFields(0).hasFieldPhysicalName());
        assertEquals(0, ((StructType) TypeProtoConverter.fromProto(wire)).getField(0).getFieldId());

        AggStateDescPB agg = AggStateDescPB.newBuilder().setFunctionName("sum").setReturnType(INT).build();
        assertTrue(TypeProtoConverter.fromProto(agg).getResultNullable());
        assertFalse(TypeProtoConverter.fromProto(agg.toBuilder().setFunctionName("count").build()).getResultNullable());
        AggStateDesc value = TypeProtoConverter.fromProto(agg.toBuilder().setResultNullable(false).build());
        AggStateDescPB encoded = AggStateDescPB.parseFrom(TypeProtoConverter.toProto(value).toByteArray());
        assertTrue(encoded.hasResultNullable());
        assertFalse(TypeProtoConverter.fromProto(encoded).getResultNullable());
    }

    @Test
    void resourceMapPresenceUsesTheModelDefaults() throws Exception {
        ResourceCorePB core = ResourceCorePB.newBuilder().setName("r").build();
        ResourcePB spark = ResourcePB.newBuilder().setCore(core).setKind(ResourcePB.Kind.SPARK_RESOURCE)
                .setSparkResource(SparkResourcePB.getDefaultInstance()).build();
        SparkResourcePB defaults = Resource.fromProto(spark).toProto().getSparkResource();
        assertTrue(defaults.hasSparkConfigs());
        assertTrue(defaults.hasBrokerProperties());
        assertTrue(defaults.getSparkConfigs().getValuesMap().isEmpty());

        ResourcePB hive = ResourcePB.newBuilder().setCore(core).setKind(ResourcePB.Kind.HIVE_RESOURCE)
                .setHiveResource(HiveResourcePB.getDefaultInstance()).build();
        assertFalse(Resource.fromProto(hive).toProto().getHiveResource().hasProperties());
        Resource explicitEmpty = Resource.fromProto(hive.toBuilder().setHiveResource(HiveResourcePB.newBuilder()
                .setProperties(StringMapPB.getDefaultInstance())).build());
        HiveResourcePB encoded = ResourcePB.parseFrom(explicitEmpty.toProto().toByteArray()).getHiveResource();
        assertTrue(encoded.hasProperties());
        assertTrue(encoded.getProperties().getValuesMap().isEmpty());
    }

    @Test
    void ordinaryEnumsUseModelFallbacks() {
        for (int raw : new int[] {0, 999}) {
            Frontend frontend = Frontend.fromProto(FrontendPB.newBuilder().setRoleValue(raw).build());
            assertEquals(FrontendNodeType.UNKNOWN, frontend.getRole());
            assertNull(DiskInfo.fromProto(DiskInfoPB.newBuilder().setStateValue(raw).build()).getState());
            ComputeNodeCorePB core = ComputeNodeCorePB.newBuilder().setStatusValue(raw).build();
            assertEquals(ComputeNode.Status.CONNECTING, ComputeNode.fromProto(ComputeNodePB.newBuilder()
                    .setCore(core).build()).getStatus());
            assertNull(Column.fromProto(ColumnPB.newBuilder().setAggregationTypeValue(raw).build()).getAggregationType());
            assertNull(Function.fromProto(FunctionPB.newBuilder().setKind(FunctionPB.Kind.SCALAR)
                    .setScalar(ScalarFunctionPB.getDefaultInstance()).setCore(FUNCTION.toBuilder().setBinaryTypeValue(raw))
                    .build()).getBinaryType());
            assertEquals(PrimitiveType.INVALID_TYPE, TypeProtoConverter.fromProto(INT.toBuilder()
                    .setScalar(ScalarTypePB.newBuilder().setTypeValue(raw)).build()).getPrimitiveType());
        }
        DiskInfo disk = DiskInfo.fromProto(DiskInfoPB.getDefaultInstance());
        assertFalse(disk.toProto().hasState());
        assertFalse(Frontend.fromProto(FrontendPB.getDefaultInstance()).toProto().hasRole());
    }

    @Test
    void missingAndUnknownKindsAreReportedBeforePayloads() {
        for (int number : new int[] {0, 999}) {
            assertThrows(SubtypeNotFoundException.class, () -> Function.fromProto(
                    FunctionPB.newBuilder().setKindValue(number).setCore(FUNCTION).build()));
            assertThrows(SubtypeNotFoundException.class, () -> Resource.fromProto(
                    ResourcePB.newBuilder().setKindValue(number).build()));
            assertThrows(SubtypeNotFoundException.class, () -> ComputeResource.fromProto(
                    ComputeResourcePB.newBuilder().setKindValue(number).build()));
            assertThrows(SubtypeNotFoundException.class, () -> TypeProtoConverter.fromProto(
                    TypePB.newBuilder().setKind(TypePB.Kind.ARRAY).setArray(ArrayTypePB.newBuilder()
                            .setItemType(TypePB.newBuilder().setKindValue(number))).build()));
        }
    }

    @Test
    void invalidSubmessagesAndExpressionsRecover() {
        for (GeoTypeDescriptorPB geo : List.of(GeoTypeDescriptorPB.getDefaultInstance(),
                GeoTypeDescriptorPB.newBuilder().setLogicalTypeValue(999).setEdgeAlgorithmValue(999).setCrs("EPSG:4326").build(),
                GeoTypeDescriptorPB.newBuilder().setLogicalType(GeoTypeDescriptorPB.LogicalType.GEOMETRY)
                        .setEdgeAlgorithm(GeoTypeDescriptorPB.EdgeAlgorithm.EDGE_ALGORITHM_PLANAR).setCrs("").build())) {
            TypePB pb = TypePB.newBuilder().setKind(TypePB.Kind.SCALAR).setScalar(
                    ScalarTypePB.newBuilder().setType(ScalarTypePB.PrimitiveType.GEOGRAPHY).setGeo(geo)).build();
            ScalarType restored = assertInstanceOf(ScalarType.class, TypeProtoConverter.fromProto(pb));
            assertEquals(PrimitiveType.GEOGRAPHY, restored.getPrimitiveType());
            assertNull(restored.getGeoDescriptor());
        }
        MapType map = (MapType) TypeProtoConverter.fromProto(TypePB.newBuilder().setKind(TypePB.Kind.MAP)
                .setMap(MapTypePB.newBuilder().setValueType(INT)).build());
        assertEquals(PrimitiveType.INVALID_TYPE, map.getKeyType().getPrimitiveType());
        assertEquals(PrimitiveType.INT, map.getValueType().getPrimitiveType());
        assertEquals(PrimitiveType.INVALID_TYPE, TypeProtoConverter.fromProto(TypePB.newBuilder()
                .setKind(TypePB.Kind.STRUCT).setStruct(StructTypePB.getDefaultInstance()).build()).getPrimitiveType());

        DefaultExpr expr = DefaultExpr.fromProto(DefaultExprPB.newBuilder().setSerializedExpr(") (").build());
        assertNull(expr.getExprObject());
        Column column = Column.fromProto(ColumnPB.newBuilder().setName("c").setGeneratedColumnExpr(") (").build());
        assertFalse(column.isGeneratedColumn());
        assertEquals("c", column.getColumnId().getId());
    }

    @Test
    void nullReferencesAreOmittedOnWrite() {
        Map<String, String> values = new HashMap<>();
        values.put("keep", "value");
        values.put("omit", null);
        Catalog catalog = new Catalog(7L, "catalog", values, null);
        assertEquals(Map.of("keep", "value"), Catalog.fromProto(catalog.toProto()).getConfig());
        Backend backend = new Backend();
        backend.setLocation(values);
        assertEquals(Map.of("keep", "value"), Backend.fromProto(backend.toBackendProto()).getLocation());

        Column partialColumn = new Column();
        partialColumn.setName(null);
        partialColumn.setType(null);
        partialColumn.setColumnId(ColumnId.create(null));
        ColumnPB columnPB = partialColumn.toProto();
        assertEquals("", columnPB.getName());
        assertFalse(columnPB.hasType());
        assertFalse(columnPB.hasColumnId());

        AggStateDesc partial = GsonUtils.GSON.fromJson("{\"functionName\":\"sum\"}", AggStateDesc.class);
        AggStateDescPB pb = TypeProtoConverter.toProto(partial);
        assertFalse(pb.hasReturnType());
        assertFalse(pb.hasResultNullable());
        AggStateDesc restored = TypeProtoConverter.fromProto(pb);
        assertTrue(restored.getResultNullable());
        assertEquals(PrimitiveType.INVALID_TYPE, restored.getReturnType().getPrimitiveType());
    }

    @Test
    void collectionWrappersRetainEmptyValuesAndDropUnencodableElements() {
        Map<String, String> source = new LinkedHashMap<>();
        source.put("empty", "");
        source.put("last", "v");
        source.put(null, "unaddressable");
        source.put("missing", null);
        assertEquals(Map.of("empty", "", "last", "v"), ProtoMaps.toStringMapProto(source).getValuesMap());
        assertTrue(ProtoMaps.withoutNullValues(null).isEmpty());
        assertEquals(List.of("", "v"), ProtoLists.toStrings(ProtoLists.stringList(Arrays.asList("", null, "v"))));
        assertEquals(List.of(0, 3), ProtoLists.toIntegers(ProtoLists.int32List(Arrays.asList(0, null, 3))));
        assertEquals(List.of(0L, 3L), ProtoLists.toLongs(ProtoLists.int64List(Arrays.asList(0L, null, 3L))));
    }

    @Test
    void identityFlagsArePresentEvenWhenFalse() {
        UserIdentityPB sparse = UserIdentityPB.newBuilder().setUser("analytics").setHost("%").build();
        UserIdentityPB restored = UserIdentityUtils.toProto(UserIdentityUtils.fromProto(sparse));
        assertTrue(restored.hasIsDomain());
        assertFalse(restored.getIsDomain());
        assertTrue(restored.hasEphemeral());
        assertFalse(restored.getEphemeral());
        UserIdentityPB domain = sparse.toBuilder().setIsDomain(true).setEphemeral(true).build();
        assertEquals(domain, UserIdentityUtils.toProto(UserIdentityUtils.fromProto(domain)));
    }
}
