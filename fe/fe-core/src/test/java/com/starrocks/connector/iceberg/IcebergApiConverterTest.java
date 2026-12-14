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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.IcebergView;
import com.starrocks.common.DdlException;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.hive.RemoteFileInputFormat;
import com.starrocks.persist.ColumnIdExpr;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.ListPartitionDesc;
import com.starrocks.sql.ast.OrderByElement;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.thrift.TIcebergColumnStats;
import com.starrocks.thrift.TIcebergDataFile;
import com.starrocks.thrift.TIcebergSchema;
import com.starrocks.thrift.TIcebergSchemaField;
import com.starrocks.type.ArrayType;
import com.starrocks.type.BooleanType;
import com.starrocks.type.CharType;
import com.starrocks.type.DateType;
import com.starrocks.type.DecimalType;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.MapType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.ScalarType;
import com.starrocks.type.StructType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeFactory;
import com.starrocks.type.VarbinaryType;
import com.starrocks.type.VarcharType;
import com.starrocks.type.VariantType;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Partitioning;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortField;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.EdgeAlgorithm;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DateTimeUtil;
import org.apache.iceberg.util.StructProjection;
import org.apache.iceberg.view.SQLViewRepresentation;
import org.apache.iceberg.view.View;
import org.apache.iceberg.view.ViewVersion;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import static com.starrocks.connector.ColumnTypeConverter.fromIcebergType;
import static com.starrocks.connector.PartitionUtil.convertIcebergPartitionToPartitionName;
import static com.starrocks.connector.iceberg.IcebergCatalogProperties.ICEBERG_CATALOG_TYPE;
import static org.apache.iceberg.TableProperties.AVRO_COMPRESSION;
import static org.apache.iceberg.TableProperties.DEFAULT_FILE_FORMAT;
import static org.apache.iceberg.TableProperties.ORC_COMPRESSION;
import static org.apache.iceberg.TableProperties.PARQUET_COMPRESSION;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class IcebergApiConverterTest {

    @Test
    public void testToViewCopiesPropertiesForEachWrapper() {
        View source = mock(View.class);
        ViewVersion version = mock(ViewVersion.class);
        SQLViewRepresentation sql = mock(SQLViewRepresentation.class);
        Map<String, String> properties = Map.of("comment", "original");
        when(source.name()).thenReturn("v");
        when(source.properties()).thenReturn(properties);
        when(source.schema()).thenReturn(new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())));
        when(source.currentVersion()).thenReturn(version);
        when(source.sqlFor("starrocks")).thenReturn(sql);
        when(sql.sql()).thenReturn("SELECT 1 AS id");
        when(version.defaultNamespace()).thenReturn(Namespace.of("db"));

        IcebergView first = IcebergApiConverter.toView("catalog", "db", source);
        IcebergView second = IcebergApiConverter.toView("catalog", "db", source);
        first.getProperties().put("comment", "wrapper-only");
        first.getFullSchema().get(0).setName("wrapper-only");
        assertEquals("original", second.getProperties().get("comment"));
        assertEquals("original", second.getComment());
        assertEquals("original", source.properties().get("comment"));
        assertEquals("id", second.getFullSchema().get(0).getName());
    }

    @Test
    public void testGetHdfsFileFormat() {
        RemoteFileInputFormat fileFormat = IcebergApiConverter.getHdfsFileFormat(FileFormat.PARQUET);
        assertTrue(fileFormat.equals(RemoteFileInputFormat.PARQUET));
        assertThrows(StarRocksConnectorException.class, () -> IcebergApiConverter.getHdfsFileFormat(FileFormat.AVRO),
                "Unexpected file format: %s");
    }

    @Test
    public void testDecimal() {
        int precision = 9;
        int scale = 5;
        org.apache.iceberg.types.Type icebergType = Types.DecimalType.of(precision, scale);
        Type resType = fromIcebergType(icebergType);
        assertEquals(resType, TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL32, 9, scale));
        resType = fromIcebergType(Types.DecimalType.of(10, scale));
        assertEquals(resType, TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL64, 10, scale));
        resType = fromIcebergType(Types.DecimalType.of(19, scale));
        assertEquals(resType, TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL128, 19, scale));
    }

    @Test
    public void testString() {
        Type stringType = TypeFactory.createDefaultCatalogString();
        org.apache.iceberg.types.Type icebergType = Types.StringType.get();
        Type resType = fromIcebergType(icebergType);
        assertEquals(resType, stringType);
    }

    @Test
    public void testUUID() {
        org.apache.iceberg.types.Type icebergType = Types.UUIDType.get();
        Type resType = fromIcebergType(icebergType);
        assertTrue(resType.isStringType());
        assertEquals(resType, TypeFactory.createVarcharType(36));
    }

    @Test
    public void testArray() {
        assertEquals(fromIcebergType(Types.ListType.ofRequired(136, Types.IntegerType.get())),
                new ArrayType(IntegerType.INT));
        assertEquals(fromIcebergType(Types.ListType.ofRequired(136,
                        Types.ListType.ofRequired(136, Types.IntegerType.get()))),
                new ArrayType(new ArrayType(IntegerType.INT)));
    }

    @Test
    public void testVariant() {
        Type variantType = fromIcebergType(Types.VariantType.get());
        Assertions.assertTrue(variantType.isVariantType());
        Assertions.assertEquals(VariantType.VARIANT, variantType);
    }

    @Test
    public void testUnsupported() {
        org.apache.iceberg.types.Type icebergType = Types.MapType.ofRequired(1, 2,
                Types.ListType.ofRequired(136, Types.IntegerType.get()), Types.StringType.get());
        Type resType = fromIcebergType(icebergType);
        assertTrue(resType.isUnknown());

        org.apache.iceberg.types.Type keyUnknownMapType = Types.MapType.ofRequired(1, 2,
                Types.FixedType.ofLength(1), Types.StringType.get());
        Type resKeyUnknowType = fromIcebergType(keyUnknownMapType);
        assertTrue(resKeyUnknowType.isUnknown());

        org.apache.iceberg.types.Type valueUnknownMapType = Types.MapType.ofRequired(1, 2,
                Types.StringType.get(), Types.FixedType.ofLength(1));
        Type resValueUnknowType = fromIcebergType(valueUnknownMapType);
        assertTrue(resValueUnknowType.isUnknown());

        List<Types.NestedField> fields = new ArrayList<>();
        fields.add(Types.NestedField.optional(1, "a", Types.IntegerType.get()));
        fields.add(Types.NestedField.required(1, "b", Types.FixedType.ofLength(1)));
        org.apache.iceberg.types.Type unknownSubfieldStructType = Types.StructType.of(fields);
        Type unknownStructType = fromIcebergType(unknownSubfieldStructType);
        assertTrue(unknownStructType.isUnknown());
    }

    @Test
    public void testMap() {
        org.apache.iceberg.types.Type icebergType = Types.MapType.ofRequired(1, 2,
                Types.StringType.get(), Types.IntegerType.get());
        Type resType = fromIcebergType(icebergType);
        assertEquals(resType,
                new MapType(TypeFactory.createDefaultCatalogString(), IntegerType.INT));
    }

    @Test
    public void testStruct() {
        List<Types.NestedField> fields = new ArrayList<>();
        fields.add(Types.NestedField.optional(1, "a", Types.IntegerType.get()));
        fields.add(Types.NestedField.required(1, "b", Types.StringType.get()));
        org.apache.iceberg.types.Type icebergType = Types.StructType.of(fields);
        Type resType = fromIcebergType(icebergType);
        assertTrue(resType.isStructType());
    }

    @Test
    public void testNativeGeographyIsExposedWithoutConfiguration() {
        Schema schema = new Schema(
                Types.NestedField.optional(1, "geo", Types.GeographyType.crs84()),
                Types.NestedField.required(2, "required_geo", Types.GeographyType.crs84()),
                Types.NestedField.optional(3, "id", Types.IntegerType.get()));
        List<Column> columns = IcebergApiConverter.toFullSchemas(schema);
        assertEquals(PrimitiveType.GEOGRAPHY, columns.get(0).getType().getPrimitiveType());
        assertTrue(columns.get(0).isAllowNull());
        assertEquals(PrimitiveType.GEOGRAPHY, columns.get(1).getType().getPrimitiveType());
        assertFalse(columns.get(1).isAllowNull());
        assertTrue(columns.get(2).getType().isIntegerType());
    }

    @Test
    public void testOnlyCanonicalGeographyIsExposed() {
        for (EdgeAlgorithm edge : EdgeAlgorithm.values()) {
            for (String crs : new String[] {"OGC:CRS84", "EPSG:4326", "srid:4326", "EPSG:3857"}) {
                Schema schema = new Schema(
                        Types.NestedField.optional(1, "geo", Types.GeographyType.of(crs, edge)));
                Type type = IcebergApiConverter.toFullSchemas(schema).get(0).getType();
                assertEquals(!crs.equals("OGC:CRS84") || edge != EdgeAlgorithm.SPHERICAL, type.isUnknown());
            }
        }
    }

    @Test
    public void testNestedGeographyMapping() {
        Schema schema = new Schema(
                Types.NestedField.optional(1, "array_geo",
                        Types.ListType.ofOptional(2, Types.GeographyType.crs84())),
                Types.NestedField.optional(3, "struct_geo", Types.StructType.of(
                        Types.NestedField.optional(4, "shape", Types.GeographyType.crs84()))),
                Types.NestedField.optional(5, "map_geo", Types.MapType.ofOptional(
                        6, 7, Types.IntegerType.get(), Types.GeographyType.crs84())),
                Types.NestedField.optional(8, "list_struct_geo", Types.ListType.ofOptional(9, Types.StructType.of(
                        Types.NestedField.optional(10, "shape", Types.GeographyType.crs84())))),
                Types.NestedField.optional(11, "geo_key", Types.MapType.ofOptional(
                        12, 13, Types.GeographyType.crs84(), Types.IntegerType.get())));
        List<Column> columns = IcebergApiConverter.toFullSchemas(schema);
        List<Type> leaves = List.of(
                ((ArrayType) columns.get(0).getType()).getItemType(),
                ((StructType) columns.get(1).getType()).getField("shape").getType(),
                ((MapType) columns.get(2).getType()).getValueType(),
                ((StructType) ((ArrayType) columns.get(3).getType()).getItemType()).getField("shape").getType());
        List<TIcebergSchemaField> fields = IcebergApiConverter.getTIcebergSchema(schema).getFields();
        List<TIcebergSchemaField> scanLeaves = List.of(fields.get(0).getChildren().get(0),
                fields.get(1).getChildren().get(0), fields.get(2).getChildren().get(1),
                fields.get(3).getChildren().get(0).getChildren().get(0));
        assertEquals(List.of(2, 4, 7, 10), scanLeaves.stream().map(TIcebergSchemaField::getField_id).toList());
        for (int i = 0; i < leaves.size(); i++) {
            assertEquals(PrimitiveType.GEOGRAPHY, leaves.get(i).getPrimitiveType());
            var descriptor = ((ScalarType) leaves.get(i)).getGeoDescriptor();
            var metadata = scanLeaves.get(i).getGeo_metadata();
            assertEquals("GEOGRAPHY", metadata.getKind().name());
            assertEquals("OGC:CRS84", metadata.getCrs());
            assertEquals("SPHERICAL", metadata.getEdge_algorithm());
            assertEquals(metadata.getCrs(), descriptor.crs());
            assertEquals(metadata.getEdge_algorithm(), descriptor.edgeAlgorithm().name());
            assertEquals(4326, descriptor.srid());
        }
        assertTrue(columns.get(4).getType().isUnknown());
    }

    @Test
    public void testUnsupportedNestedGeographyMapsWholeColumnToUnknown() {
        var badCrs = Types.GeographyType.of("EPSG:4326", EdgeAlgorithm.SPHERICAL);
        var badEdge = Types.GeographyType.of("OGC:CRS84", EdgeAlgorithm.VINCENTY);
        var geoKey = Types.MapType.ofOptional(4, 5, Types.GeographyType.crs84(), Types.IntegerType.get());
        var structKey = Types.StructType.of(Types.NestedField.required(3, "shape", Types.GeographyType.crs84()));
        for (var type : List.of(
                Types.ListType.ofOptional(2, badCrs),
                Types.MapType.ofOptional(2, 3, Types.IntegerType.get(), badEdge),
                Types.StructType.of(Types.NestedField.optional(2, "readable", Types.IntegerType.get()),
                        Types.NestedField.optional(3, "bad_map", geoKey)),
                Types.MapType.ofOptional(2, 4, structKey, Types.GeographyType.crs84()))) {
            assertTrue(fromIcebergType(type).isUnknown(), type.toString());
        }
    }

    @Test
    public void testIdentityPartitionNames() throws Exception {
        List<Types.NestedField> fields = Lists.newArrayList();
        fields.add(Types.NestedField.optional(1, "id", new Types.IntegerType()));
        fields.add(Types.NestedField.optional(2, "dt", new Types.DateType()));
        fields.add(Types.NestedField.optional(3, "data", new Types.StringType()));

        Schema schema = new Schema(fields);
        PartitionSpec.Builder builder = PartitionSpec.builderFor(schema);
        PartitionSpec partitionSpec = builder.identity("dt").build();
        org.apache.iceberg.Table table = mock(org.apache.iceberg.Table.class);
        when(table.spec()).thenReturn(partitionSpec);
        when(table.schema()).thenReturn(schema);
        try (MockedStatic<Partitioning> mockedStatic = Mockito.mockStatic(Partitioning.class)) {
            mockedStatic.when(() -> Partitioning.partitionType(table)).thenReturn(partitionSpec.partitionType());

            StructLike partitionData = DataFiles.data(partitionSpec, "dt=2022-08-01");
            StructProjection partition = StructProjection.create(schema, schema);
            partition.wrap(partitionData);
            String partitionName = convertIcebergPartitionToPartitionName(table, partitionSpec, partition);
            assertEquals("dt=2022-08-01", partitionName);
        }

        // Second test case
        builder = PartitionSpec.builderFor(schema);
        partitionSpec = builder.identity("id").identity("dt").build();
        when(table.spec()).thenReturn(partitionSpec);
        try (MockedStatic<Partitioning> mockedStatic = Mockito.mockStatic(Partitioning.class)) {
            mockedStatic.when(() -> Partitioning.partitionType(table)).thenReturn(partitionSpec.partitionType());

            StructLike partitionData = DataFiles.data(partitionSpec, "id=1/dt=2022-08-01");
            StructProjection partition = StructProjection.create(schema, schema);
            partition.wrap(partitionData);
            String partitionName = convertIcebergPartitionToPartitionName(table, partitionSpec, partition);
            assertEquals("id=1/dt=2022-08-01", partitionName);
        }
    }

    @Test
    public void testPartitionNamesEscapeSlashAndPercent() throws Exception {
        List<Types.NestedField> fields = Lists.newArrayList();
        fields.add(Types.NestedField.optional(1, "host", new Types.StringType()));
        fields.add(Types.NestedField.optional(2, "ts", Types.TimestampType.withoutZone()));

        Schema schema = new Schema(fields);
        PartitionSpec partitionSpec = PartitionSpec.builderFor(schema).identity("host").day("ts").build();
        org.apache.iceberg.Table table = mock(org.apache.iceberg.Table.class);
        when(table.spec()).thenReturn(partitionSpec);
        when(table.schema()).thenReturn(schema);

        // raw identity value -> expected partition name segment
        String[][] cases = {
                {"https://a.b.com", "host=https:%2F%2Fa.b.com"},
                {"a%20b", "host=a%2520b"},
                {"50%/x", "host=50%25%2Fx"},
                {"10:00:00", "host=10:00:00"},
        };
        for (String[] c : cases) {
            try (MockedStatic<Partitioning> mockedStatic = Mockito.mockStatic(Partitioning.class)) {
                mockedStatic.when(() -> Partitioning.partitionType(table)).thenReturn(partitionSpec.partitionType());

                // build the struct directly: a path string cannot carry a raw '/' in a value
                org.apache.iceberg.PartitionData partitionData =
                        new org.apache.iceberg.PartitionData(partitionSpec.partitionType());
                partitionData.set(0, c[0]);
                partitionData.set(1, (int) java.time.LocalDate.parse("2025-04-14").toEpochDay());
                StructProjection partition = StructProjection.create(schema, schema);
                partition.wrap(partitionData);
                String partitionName = convertIcebergPartitionToPartitionName(table, partitionSpec, partition);
                assertEquals(c[1] + "/ts_day=2025-04-14", partitionName);
                assertEquals(List.of(c[0], "2025-04-14"),
                        com.starrocks.connector.PartitionUtil.toPartitionValues(partitionName));
            }
        }
    }

    @Test
    public void testNonIdentityPartitionNames() throws Exception {
        List<Types.NestedField> fields = Lists.newArrayList();
        fields.add(Types.NestedField.optional(1, "id", new Types.IntegerType()));
        fields.add(Types.NestedField.optional(2, "ts", Types.TimestampType.withoutZone()));
        fields.add(Types.NestedField.optional(3, "data", new Types.StringType()));

        Schema schema = new Schema(fields);
        PartitionSpec.Builder builder = PartitionSpec.builderFor(schema);
        PartitionSpec partitionSpec = builder.hour("ts").build();
        org.apache.iceberg.Table table = mock(org.apache.iceberg.Table.class);
        when(table.spec()).thenReturn(partitionSpec);
        when(table.schema()).thenReturn(schema);

        try (MockedStatic<Partitioning> mockedStatic = Mockito.mockStatic(Partitioning.class)) {
            mockedStatic.when(() -> Partitioning.partitionType(table)).thenReturn(partitionSpec.partitionType());

            StructLike partitionData = DataFiles.data(partitionSpec, "ts_hour=62255");
            StructProjection partition = StructProjection.create(schema, schema);
            partition.wrap(partitionData);
            String partitionName = convertIcebergPartitionToPartitionName(table, partitionSpec, partition);
            assertEquals("ts_hour=1977-02-06-23", partitionName);
        }

        // Second test case
        builder = PartitionSpec.builderFor(schema);
        partitionSpec = builder.hour("ts").truncate("data", 2).build();
        when(table.spec()).thenReturn(partitionSpec);

        try (MockedStatic<Partitioning> mockedStatic = Mockito.mockStatic(Partitioning.class)) {
            mockedStatic.when(() -> Partitioning.partitionType(table)).thenReturn(partitionSpec.partitionType());

            StructLike partitionData = DataFiles.data(partitionSpec, "ts_hour=365/data_trunc=xy");
            StructProjection partition = StructProjection.create(schema, schema);
            partition.wrap(partitionData);
            String partitionName = convertIcebergPartitionToPartitionName(table, partitionSpec, partition);
            assertEquals("ts_hour=1970-01-16-05/data_trunc=xy", partitionName);
        }
    }

    @Test
    public void testToIcebergApiSchema() {
        List<Column> columns = Lists.newArrayList();
        columns.add(new Column("c1", BooleanType.BOOLEAN));
        columns.add(new Column("c2", IntegerType.INT));
        columns.add(new Column("c3", IntegerType.BIGINT));
        columns.add(new Column("c4", FloatType.FLOAT));
        columns.add(new Column("c5", FloatType.DOUBLE));
        columns.add(new Column("c6", DateType.DATE));
        columns.add(new Column("c7", DateType.DATETIME));
        columns.add(new Column("c8", VarcharType.VARCHAR));
        columns.add(new Column("c9", CharType.CHAR));
        columns.add(new Column("c10", DecimalType.DECIMAL32));
        columns.add(new Column("c11", DecimalType.DECIMAL64));
        columns.add(new Column("c12", DecimalType.DECIMAL128));
        columns.add(new Column("c13", new ArrayType(IntegerType.INT)));
        columns.add(new Column("c14", new MapType(IntegerType.INT, IntegerType.INT)));
        columns.add(new Column("c15", new StructType(ImmutableList.of(IntegerType.INT))));
        columns.add(new Column("c16", DateType.TIME));
        columns.add(new Column("c17", VariantType.VARIANT));

        Schema schema = IcebergApiConverter.toIcebergApiSchema(columns);
        assertEquals("table {\n" +
                "  1: c1: required boolean\n" +
                "  2: c2: required int\n" +
                "  3: c3: required long\n" +
                "  4: c4: required float\n" +
                "  5: c5: required double\n" +
                "  6: c6: required date\n" +
                "  7: c7: required timestamp\n" +
                "  8: c8: required string\n" +
                "  9: c9: required string\n" +
                "  10: c10: required decimal(-1, -1)\n" +
                "  11: c11: required decimal(-1, -1)\n" +
                "  12: c12: required decimal(-1, -1)\n" +
                "  13: c13: required list<int>\n" +
                "  14: c14: required map<int, int>\n" +
                "  15: c15: required struct<21: col1: optional int>\n" +
                "  16: c16: required time\n" +
                "  17: c17: required variant\n" +
                "}", schema.toString());
        ListPartitionDesc partDesc = new ListPartitionDesc(Lists.newArrayList("c1"), null);
        PartitionSpec spec = IcebergApiConverter.parsePartitionFields(schema, partDesc);
        assertTrue(spec.isPartitioned());
        assertEquals(1, spec.fields().size());
    }

    @Test
    public void testRebuildCreateTableProperties() {
        Map<String, String> source = ImmutableMap.of("file_format", "orc");
        Map<String, String> target = IcebergApiConverter.rebuildCreateTableProperties(source);
        assertEquals("orc", target.get(DEFAULT_FILE_FORMAT));

        source = ImmutableMap.of("file_format", "orc", "compression_codec", "snappy");
        target = IcebergApiConverter.rebuildCreateTableProperties(source);
        assertEquals("snappy", target.get(ORC_COMPRESSION));

        source = ImmutableMap.of("file_format", "parquet", "compression_codec", "snappy");
        target = IcebergApiConverter.rebuildCreateTableProperties(source);
        assertEquals("snappy", target.get(PARQUET_COMPRESSION));

        source = ImmutableMap.of("file_format", "avro", "compression_codec", "zstd");
        target = IcebergApiConverter.rebuildCreateTableProperties(source);
        assertEquals("zstd", target.get(AVRO_COMPRESSION));

        source = ImmutableMap.of("write.format.default", "orc");
        target = IcebergApiConverter.rebuildCreateTableProperties(source);
        assertEquals("orc", target.get(DEFAULT_FILE_FORMAT));

        source = ImmutableMap.of("write.format.default", "parquet", "compression_codec", "snappy");
        target = IcebergApiConverter.rebuildCreateTableProperties(source);
        assertEquals("parquet", target.get(DEFAULT_FILE_FORMAT));
        assertEquals("snappy", target.get(PARQUET_COMPRESSION));

        source = ImmutableMap.of("write.format.default", "parquet", "write.parquet.compression-codec", "snappy");
        target = IcebergApiConverter.rebuildCreateTableProperties(source);
        assertEquals("parquet", target.get(DEFAULT_FILE_FORMAT));
        assertEquals("snappy", target.get(PARQUET_COMPRESSION));
    }

    @Test
    public void testReverseByteBuffer() {
        byte[] bytes = new byte[] {1, 2, 3, 4, 5};
        ByteBuffer byteBuffer = ByteBuffer.wrap(bytes);
        IcebergApiConverter.reverseBuffer(byteBuffer);
        assertEquals(5, byteBuffer.remaining());
        assertEquals(5, byteBuffer.get(0));
        assertEquals(4, byteBuffer.get(1));
        assertEquals(3, byteBuffer.get(2));
        assertEquals(2, byteBuffer.get(3));
        assertEquals(1, byteBuffer.get(4));
    }

    // Iceberg spec Appendix D (single-value serialization) requires a decimal bound to be the unscaled
    // value as two's-complement big-endian binary using the minimum number of bytes. buildDataFileMetrics
    // must re-encode BE's raw, fixed-width Parquet statistics (little-endian INT32/INT64 for
    // decimal32/64, sign-extended big-endian FIXED_LEN_BYTE_ARRAY for decimal128) down to that minimal
    // form for every precision, not just precision <= 18 -- a strict Iceberg REST catalog such as
    // Databricks Unity Catalog rejects a non-minimal bound at commit.
    @Test
    public void testBuildDataFileMetricsDecimalBoundsAreMinimalEncoded() {
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.required(2, "d32", Types.DecimalType.of(9, 2)),
                Types.NestedField.required(3, "d64", Types.DecimalType.of(18, 5)),
                Types.NestedField.required(4, "d128", Types.DecimalType.of(38, 5)));
        Table nativeTable = mock(Table.class);
        when(nativeTable.schema()).thenReturn(schema);

        long d32Lower = -12345L;
        long d32Upper = 123456L;
        long d64Lower = 150000L;
        long d64Upper = 999999999999L;
        long d128Lower = 150000L;
        long d128Upper = 250000L;

        Map<Integer, ByteBuffer> lowerBounds = new HashMap<>();
        Map<Integer, ByteBuffer> upperBounds = new HashMap<>();
        lowerBounds.put(2, rawLittleEndianStat(d32Lower, 4));
        upperBounds.put(2, rawLittleEndianStat(d32Upper, 4));
        lowerBounds.put(3, rawLittleEndianStat(d64Lower, 8));
        upperBounds.put(3, rawLittleEndianStat(d64Upper, 8));
        lowerBounds.put(4, rawPaddedBigEndianStat(d128Lower, 16));
        upperBounds.put(4, rawPaddedBigEndianStat(d128Upper, 16));

        TIcebergColumnStats columnStats = new TIcebergColumnStats();
        columnStats.setLower_bounds(lowerBounds);
        columnStats.setUpper_bounds(upperBounds);

        TIcebergDataFile dataFile = new TIcebergDataFile();
        dataFile.setFormat("parquet");
        dataFile.setColumn_stats(columnStats);

        Metrics metrics = IcebergApiConverter.buildDataFileMetrics(dataFile, nativeTable);

        assertMinimalDecimalBound(metrics.lowerBounds().get(2), 9, 2, d32Lower);
        assertMinimalDecimalBound(metrics.upperBounds().get(2), 9, 2, d32Upper);
        assertMinimalDecimalBound(metrics.lowerBounds().get(3), 18, 5, d64Lower);
        assertMinimalDecimalBound(metrics.upperBounds().get(3), 18, 5, d64Upper);
        assertMinimalDecimalBound(metrics.lowerBounds().get(4), 38, 5, d128Lower);
        assertMinimalDecimalBound(metrics.upperBounds().get(4), 38, 5, d128Upper);
    }

    private static Table metricsTable(Schema schema, Map<String, String> props) {
        Table nativeTable = mock(Table.class);
        when(nativeTable.schema()).thenReturn(schema);
        when(nativeTable.properties()).thenReturn(props);
        when(nativeTable.sortOrder()).thenReturn(SortOrder.unsorted());
        return nativeTable;
    }

    private static ByteBuffer str(String s) {
        return Conversions.toByteBuffer(Types.StringType.get(), s);
    }

    private static ByteBuffer bin(byte... bytes) {
        return ByteBuffer.wrap(bytes);
    }

    private static Metrics fullMetrics(Map<Integer, ByteBuffer> lower, Map<Integer, ByteBuffer> upper) {
        Map<Integer, Long> sizes = new HashMap<>();
        Map<Integer, Long> counts = new HashMap<>();
        Map<Integer, Long> nulls = new HashMap<>();
        for (Integer id : lower.keySet()) {
            sizes.put(id, 100L);
            counts.put(id, 10L);
            nulls.put(id, 1L);
        }
        return new Metrics(10L, sizes, counts, nulls, null, lower, upper);
    }

    @Test
    public void testApplyWriteMetricsConfigWithoutPropertyUsesIcebergDefault() {
        // No write.metadata.metrics.* property: Iceberg's default truncate(16) applies, like Spark and Trino.
        Schema schema = new Schema(
                Types.NestedField.optional(1, "c1", Types.StringType.get()),
                Types.NestedField.optional(2, "c2", Types.IntegerType.get()));
        String longStr = "abcdefghijklmnopqrstuvwxyz";
        Map<Integer, ByteBuffer> lower = new HashMap<>(Map.of(1, str(longStr), 2, Conversions.toByteBuffer(
                Types.IntegerType.get(), 1)));
        Map<Integer, ByteBuffer> upper = new HashMap<>(lower);
        Metrics metrics = fullMetrics(lower, upper);

        for (Map<String, String> props : List.of(Map.<String, String>of(), Map.of("write.format.default", "parquet"))) {
            Metrics result = IcebergApiConverter.applyWriteMetricsConfig(metrics, metricsTable(schema, props));
            assertEquals(str(longStr.substring(0, 16)), result.lowerBounds().get(1));
            assertEquals(str("abcdefghijklmnoq"), result.upperBounds().get(1));
            assertEquals(Conversions.toByteBuffer(Types.IntegerType.get(), 1), result.lowerBounds().get(2));
            assertEquals(2, result.valueCounts().size());
        }

        // max-inferred-column-defaults limits how many columns get the inferred default; the rest get none.
        Metrics result = IcebergApiConverter.applyWriteMetricsConfig(metrics, metricsTable(schema,
                Map.of("write.metadata.metrics.max-inferred-column-defaults", "1")));
        assertEquals(str(longStr.substring(0, 16)), result.lowerBounds().get(1));
        assertFalse(result.lowerBounds().containsKey(2));
        assertFalse(result.valueCounts().containsKey(2));

        // default = none disables the stats of every column.
        result = IcebergApiConverter.applyWriteMetricsConfig(metrics, metricsTable(schema,
                Map.of("write.metadata.metrics.default", "none")));
        assertTrue(result.columnSizes().isEmpty());
        assertTrue(result.valueCounts().isEmpty());
        assertTrue(result.nullValueCounts().isEmpty());
        assertTrue(result.lowerBounds().isEmpty());
        assertTrue(result.upperBounds().isEmpty());
    }

    @Test
    public void testApplyWriteMetricsConfigKeepsSortColumnBounds() {
        // Iceberg keeps at least truncate(16) for sort columns even when the default is none or counts, so
        // file-level pruning on the sort key keeps working. An explicit column mode still wins.
        Schema schema = new Schema(
                Types.NestedField.optional(1, "c1", Types.StringType.get()),
                Types.NestedField.optional(2, "c2", Types.StringType.get()),
                Types.NestedField.optional(3, "c3", Types.StringType.get()));
        String value = "abcdefghijklmnopqrstuvwxyz";
        Map<Integer, ByteBuffer> lower = new HashMap<>(Map.of(1, str(value), 2, str(value), 3, str(value)));
        Metrics metrics = fullMetrics(lower, new HashMap<>(lower));
        Table nativeTable = metricsTable(schema, Map.of("write.metadata.metrics.default", "counts",
                "write.metadata.metrics.column.c3", "none"));
        when(nativeTable.sortOrder()).thenReturn(SortOrder.builderFor(schema).asc("c1").asc("c3").build());

        Metrics result = IcebergApiConverter.applyWriteMetricsConfig(metrics, nativeTable);
        assertEquals(str(value.substring(0, 16)), result.lowerBounds().get(1));
        assertEquals(10L, result.valueCounts().get(1));
        assertFalse(result.lowerBounds().containsKey(2));
        assertEquals(10L, result.valueCounts().get(2));
        assertFalse(result.lowerBounds().containsKey(3));
        assertFalse(result.valueCounts().containsKey(3));
    }

    @Test
    public void testApplyWriteMetricsConfigNestedFields() {
        // Nested fields are addressed by their dotted name (s.a); list and map fields follow the same lookup.
        Schema schema = new Schema(
                Types.NestedField.optional(1, "s", Types.StructType.of(
                        Types.NestedField.optional(2, "a", Types.StringType.get()),
                        Types.NestedField.optional(3, "b", Types.StringType.get()))),
                Types.NestedField.optional(4, "l", Types.ListType.ofOptional(5, Types.StringType.get())),
                Types.NestedField.optional(6, "m", Types.MapType.ofOptional(7, 8,
                        Types.StringType.get(), Types.StringType.get())));
        String value = "abcdefghijklmnopqrstuvwxyz";
        Map<Integer, ByteBuffer> lower = new HashMap<>();
        for (int id : new int[] {2, 3, 5, 7, 8}) {
            lower.put(id, str(value));
        }
        Metrics metrics = fullMetrics(lower, new HashMap<>(lower));
        Map<String, String> props = Map.of(
                "write.metadata.metrics.column.s.a", "none",
                "write.metadata.metrics.column.s.b", "full",
                "write.metadata.metrics.column.l.element", "counts",
                "write.metadata.metrics.column.m.value", "truncate(4)");
        Metrics result = IcebergApiConverter.applyWriteMetricsConfig(metrics, metricsTable(schema, props));

        assertFalse(result.valueCounts().containsKey(2));
        assertFalse(result.lowerBounds().containsKey(2));
        assertEquals(str(value), result.lowerBounds().get(3));
        assertEquals(10L, result.valueCounts().get(5));
        assertFalse(result.lowerBounds().containsKey(5));
        // m.key is unset: the inferred default truncate(16)
        assertEquals(str(value.substring(0, 16)), result.lowerBounds().get(7));
        assertEquals(str("abcd"), result.lowerBounds().get(8));
        assertEquals(str("abce"), result.upperBounds().get(8));
    }

    @Test
    public void testApplyWriteMetricsConfigDropsInvalidUtf8StringBound() {
        // BE reports a string column's raw bytes; a bound that is not valid UTF-8 is dropped, not a failure.
        Schema schema = new Schema(Types.NestedField.optional(1, "c1", Types.StringType.get()));
        Map<Integer, ByteBuffer> lower = new HashMap<>(Map.of(1, bin((byte) 0xF0)));
        Map<Integer, ByteBuffer> upper = new HashMap<>(Map.of(1, bin((byte) 0xF0)));
        Metrics result = IcebergApiConverter.applyWriteMetricsConfig(fullMetrics(lower, upper),
                metricsTable(schema, Map.of()));
        assertFalse(result.lowerBounds().containsKey(1));
        assertFalse(result.upperBounds().containsKey(1));
        assertEquals(10L, result.valueCounts().get(1));
        assertEquals(1L, result.nullValueCounts().get(1));
    }

    @Test
    public void testApplyWriteMetricsConfigModes() {
        Schema schema = new Schema(
                Types.NestedField.optional(1, "c1", Types.StringType.get()),
                Types.NestedField.optional(2, "c2", Types.StringType.get()),
                Types.NestedField.optional(3, "c3", Types.StringType.get()),
                Types.NestedField.optional(4, "c4", Types.StringType.get()),
                Types.NestedField.optional(5, "c5", Types.BinaryType.get()),
                Types.NestedField.optional(6, "c6", Types.IntegerType.get()),
                Types.NestedField.optional(7, "c7", Types.StringType.get()));
        Map<Integer, ByteBuffer> lower = new HashMap<>();
        Map<Integer, ByteBuffer> upper = new HashMap<>();
        for (int id = 1; id <= 4; id++) {
            lower.put(id, str("aaaaaaaaaaaaaaaaaaaaaaaa"));
            upper.put(id, str("bbbbbbbbbbbbbbbbbbbbbbbb"));
        }
        lower.put(5, bin((byte) 1, (byte) 2, (byte) 3, (byte) 4, (byte) 5, (byte) 6));
        upper.put(5, bin((byte) 1, (byte) 2, (byte) 3, (byte) 4, (byte) 5, (byte) 6));
        lower.put(6, Conversions.toByteBuffer(Types.IntegerType.get(), -5));
        upper.put(6, Conversions.toByteBuffer(Types.IntegerType.get(), 5));
        // c7: an upper bound with no larger prefix cannot be truncated, so it is dropped.
        String maxChar = new String(Character.toChars(Character.MAX_CODE_POINT));
        lower.put(7, str(maxChar.repeat(3)));
        upper.put(7, str(maxChar.repeat(3)));
        Metrics metrics = fullMetrics(lower, upper);

        Map<String, String> props = new HashMap<>();
        props.put("write.metadata.metrics.column.c1", "full");
        props.put("write.metadata.metrics.column.c2", "none");
        props.put("write.metadata.metrics.column.c3", "counts");
        props.put("write.metadata.metrics.column.c4", "truncate(4)");
        props.put("write.metadata.metrics.column.c5", "truncate(4)");
        props.put("write.metadata.metrics.column.c6", "truncate(4)");
        props.put("write.metadata.metrics.column.c7", "truncate(2)");
        Metrics result = IcebergApiConverter.applyWriteMetricsConfig(metrics, metricsTable(schema, props));

        assertEquals(10L, result.recordCount());
        // full
        assertEquals(str("aaaaaaaaaaaaaaaaaaaaaaaa"), result.lowerBounds().get(1));
        assertEquals(str("bbbbbbbbbbbbbbbbbbbbbbbb"), result.upperBounds().get(1));
        // none: every stat of the column is gone, column size included
        assertFalse(result.columnSizes().containsKey(2));
        assertFalse(result.valueCounts().containsKey(2));
        assertFalse(result.nullValueCounts().containsKey(2));
        assertFalse(result.lowerBounds().containsKey(2));
        assertFalse(result.upperBounds().containsKey(2));
        // counts
        assertEquals(100L, result.columnSizes().get(3));
        assertEquals(10L, result.valueCounts().get(3));
        assertEquals(1L, result.nullValueCounts().get(3));
        assertFalse(result.lowerBounds().containsKey(3));
        assertFalse(result.upperBounds().containsKey(3));
        // truncate(4) on STRING: min is a prefix, max is a prefix with the last char incremented
        assertEquals(str("aaaa"), result.lowerBounds().get(4));
        assertEquals(str("bbbc"), result.upperBounds().get(4));
        assertEquals(10L, result.valueCounts().get(4));
        // truncate(4) on BINARY
        assertEquals(bin((byte) 1, (byte) 2, (byte) 3, (byte) 4), result.lowerBounds().get(5));
        assertEquals(bin((byte) 1, (byte) 2, (byte) 3, (byte) 5), result.upperBounds().get(5));
        // truncate on a non string/binary type keeps the bound
        assertEquals(Conversions.toByteBuffer(Types.IntegerType.get(), -5), result.lowerBounds().get(6));
        assertEquals(Conversions.toByteBuffer(Types.IntegerType.get(), 5), result.upperBounds().get(6));
        // untruncatable max dropped, min still truncated
        assertEquals(str(maxChar.repeat(2)), result.lowerBounds().get(7));
        assertFalse(result.upperBounds().containsKey(7));
    }

    @Test
    public void testApplyWriteMetricsConfigFollowsIcebergInferredDefault() {
        // Once a metrics property is set, unset columns follow Iceberg's default: truncate(16) for the first
        // 100 columns (max-inferred-column-defaults), none past them.
        List<Types.NestedField> fields = new ArrayList<>();
        for (int id = 1; id <= 102; id++) {
            fields.add(Types.NestedField.optional(id, "c" + id, Types.StringType.get()));
        }
        Schema schema = new Schema(fields);
        String value = "abcdefghijklmnopqrstuvwxyz";
        Map<Integer, ByteBuffer> lower = new HashMap<>();
        for (int id = 1; id <= 102; id++) {
            lower.put(id, str(value));
        }
        Metrics metrics = fullMetrics(lower, new HashMap<>(lower));
        Metrics result = IcebergApiConverter.applyWriteMetricsConfig(metrics,
                metricsTable(schema, Map.of("write.metadata.metrics.column.c1", "full")));

        assertEquals(str(value), result.lowerBounds().get(1));
        assertEquals(str(value.substring(0, 16)), result.lowerBounds().get(2));
        assertEquals(str(value.substring(0, 16)), result.lowerBounds().get(100));
        assertFalse(result.lowerBounds().containsKey(101));
        assertFalse(result.valueCounts().containsKey(102));

        // An explicit default switches the inference off.
        result = IcebergApiConverter.applyWriteMetricsConfig(metrics,
                metricsTable(schema, Map.of("write.metadata.metrics.default", "counts")));
        assertTrue(result.lowerBounds().isEmpty());
        assertEquals(102, result.valueCounts().size());
    }

    @Test
    public void testApplyWriteMetricsConfigAfterDecimalFixup() {
        Schema schema = new Schema(
                Types.NestedField.optional(1, "c1", Types.DecimalType.of(9, 2)),
                Types.NestedField.optional(2, "c2", Types.DecimalType.of(9, 2)));
        Map<Integer, ByteBuffer> lowerBounds = new HashMap<>();
        Map<Integer, ByteBuffer> upperBounds = new HashMap<>();
        lowerBounds.put(1, rawLittleEndianStat(-12345L, 4));
        upperBounds.put(1, rawLittleEndianStat(123456L, 4));
        lowerBounds.put(2, rawLittleEndianStat(1L, 4));
        upperBounds.put(2, rawLittleEndianStat(2L, 4));
        TIcebergColumnStats columnStats = new TIcebergColumnStats();
        columnStats.setLower_bounds(lowerBounds);
        columnStats.setUpper_bounds(upperBounds);
        TIcebergDataFile dataFile = new TIcebergDataFile();
        dataFile.setFormat("parquet");
        dataFile.setColumn_stats(columnStats);

        Table nativeTable = metricsTable(schema, Map.of("write.metadata.metrics.column.c2", "none"));
        Metrics metrics = IcebergApiConverter.applyWriteMetricsConfig(
                IcebergApiConverter.buildDataFileMetrics(dataFile, nativeTable), nativeTable);
        // c1 gets the inferred truncate(16), which leaves a decimal bound alone: still minimal big-endian.
        assertMinimalDecimalBound(metrics.lowerBounds().get(1), 9, 2, -12345L);
        assertMinimalDecimalBound(metrics.upperBounds().get(1), 9, 2, 123456L);
        assertFalse(metrics.lowerBounds().containsKey(2));
        assertFalse(metrics.upperBounds().containsKey(2));
    }

    // BE reports bounds for every Parquet leaf column, including fields nested in a struct, list elements and map
    // values. Those decimal bounds must be converted the same way as top-level ones: left little-endian, a reader
    // decodes decimal(9,2) bound -123.45 as a different value and may skip a file that matches. Non-decimal bounds
    // stay as they are.
    @Test
    public void testBuildDataFileMetricsNestedDecimalBounds() {
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "s", Types.StructType.of(
                        Types.NestedField.optional(3, "d32", Types.DecimalType.of(9, 2)),
                        Types.NestedField.optional(4, "d64", Types.DecimalType.of(18, 5)),
                        Types.NestedField.optional(5, "d128", Types.DecimalType.of(38, 5)))),
                Types.NestedField.optional(6, "l", Types.ListType.ofOptional(7, Types.DecimalType.of(9, 2))),
                Types.NestedField.optional(8, "m", Types.MapType.ofOptional(9, 10, Types.StringType.get(),
                        Types.DecimalType.of(18, 5))));
        Table nativeTable = mock(Table.class);
        when(nativeTable.schema()).thenReturn(schema);

        Map<Integer, ByteBuffer> lowerBounds = new HashMap<>();
        Map<Integer, ByteBuffer> upperBounds = new HashMap<>();
        lowerBounds.put(1, rawLittleEndianStat(7, 4));
        upperBounds.put(1, rawLittleEndianStat(70000, 4));
        lowerBounds.put(3, rawLittleEndianStat(-12345L, 4));
        upperBounds.put(3, rawLittleEndianStat(123456L, 4));
        lowerBounds.put(4, rawLittleEndianStat(150000L, 8));
        upperBounds.put(4, rawLittleEndianStat(999999999999L, 8));
        lowerBounds.put(5, rawPaddedBigEndianStat(-150000L, 16));
        upperBounds.put(5, rawPaddedBigEndianStat(250000L, 16));
        // keyed by the list element id and the map value id
        lowerBounds.put(7, rawLittleEndianStat(-500L, 4));
        upperBounds.put(7, rawLittleEndianStat(77777L, 4));
        lowerBounds.put(10, rawLittleEndianStat(12L, 8));
        upperBounds.put(10, rawLittleEndianStat(4000000000L, 8));

        TIcebergColumnStats columnStats = new TIcebergColumnStats();
        columnStats.setLower_bounds(lowerBounds);
        columnStats.setUpper_bounds(upperBounds);
        TIcebergDataFile dataFile = new TIcebergDataFile();
        dataFile.setFormat("parquet");
        dataFile.setColumn_stats(columnStats);

        Metrics metrics = IcebergApiConverter.buildDataFileMetrics(dataFile, nativeTable);

        assertMinimalDecimalBound(metrics.lowerBounds().get(3), 9, 2, -12345L);
        assertMinimalDecimalBound(metrics.upperBounds().get(3), 9, 2, 123456L);
        assertMinimalDecimalBound(metrics.lowerBounds().get(4), 18, 5, 150000L);
        assertMinimalDecimalBound(metrics.upperBounds().get(4), 18, 5, 999999999999L);
        assertMinimalDecimalBound(metrics.lowerBounds().get(5), 38, 5, -150000L);
        assertMinimalDecimalBound(metrics.upperBounds().get(5), 38, 5, 250000L);
        assertMinimalDecimalBound(metrics.lowerBounds().get(7), 9, 2, -500L);
        assertMinimalDecimalBound(metrics.upperBounds().get(7), 9, 2, 77777L);
        assertMinimalDecimalBound(metrics.lowerBounds().get(10), 18, 5, 12L);
        assertMinimalDecimalBound(metrics.upperBounds().get(10), 18, 5, 4000000000L);
        assertEquals(7, (int) Conversions.fromByteBuffer(Types.IntegerType.get(), metrics.lowerBounds().get(1)));
        assertEquals(70000, (int) Conversions.fromByteBuffer(Types.IntegerType.get(), metrics.upperBounds().get(1)));
    }

    // Mimics ParquetFileWriter::_statistics' EncodeMin/EncodeMax for decimal32/decimal64: the raw
    // native-endian (little-endian) fixed-width Parquet INT32/INT64 physical statistic.
    private static ByteBuffer rawLittleEndianStat(long unscaledValue, int width) {
        ByteBuffer buf = ByteBuffer.allocate(width).order(ByteOrder.LITTLE_ENDIAN);
        if (width == 4) {
            buf.putInt((int) unscaledValue);
        } else {
            buf.putLong(unscaledValue);
        }
        buf.flip();
        return buf;
    }

    // Mimics ParquetFileWriter::_statistics' EncodeMin/EncodeMax for decimal128: the raw, sign-extended,
    // fixed-width big-endian Parquet FIXED_LEN_BYTE_ARRAY physical statistic.
    private static ByteBuffer rawPaddedBigEndianStat(long unscaledValue, int width) {
        byte[] minimal = BigInteger.valueOf(unscaledValue).toByteArray();
        byte[] padded = new byte[width];
        Arrays.fill(padded, (byte) (unscaledValue < 0 ? 0xFF : 0x00));
        System.arraycopy(minimal, 0, padded, width - minimal.length, minimal.length);
        return ByteBuffer.wrap(padded);
    }

    // Asserts a decimal bound follows spec Appendix D: the unscaled value as two's-complement
    // big-endian binary using the minimum number of bytes, and decodes to the expected value.
    private static void assertMinimalDecimalBound(ByteBuffer bound, int precision, int scale, long expectedUnscaled) {
        assertNotNull(bound);
        byte[] expectedMinimal = BigInteger.valueOf(expectedUnscaled).toByteArray();
        byte[] actual = new byte[bound.remaining()];
        bound.duplicate().get(actual);
        Assertions.assertArrayEquals(expectedMinimal, actual,
                "decimal(" + precision + "," + scale + ") bound must use the minimum number of bytes");
        BigDecimal decoded = (BigDecimal) Conversions.fromByteBuffer(Types.DecimalType.of(precision, scale), bound);
        assertEquals(new BigDecimal(BigInteger.valueOf(expectedUnscaled), scale), decoded);
    }

    @Test
    public void testTime() {
        Type timeType = DateType.TIME;
        org.apache.iceberg.types.Type icebergType = Types.TimeType.get();
        Type resType = fromIcebergType(icebergType);
        assertEquals(resType, timeType);
    }

    @Test
    public void testConvertDbNameToNamespace() {
        assertEquals(Namespace.of(""), IcebergApiConverter.convertDbNameToNamespace(""));
        assertEquals(Namespace.of("a"), IcebergApiConverter.convertDbNameToNamespace("a"));
        assertEquals(Namespace.of("a", "b", "c"), IcebergApiConverter.convertDbNameToNamespace("a.b.c"));
    }

    @Test
    public void testToIcebergPropsWithProps() {
        Map<String, String> toBeIcebergProps = ImmutableMap.of("k1", "v1", "k2", "v2");
        Map<String, String> toBeIcebergPropsWithCatType = ImmutableMap.of("k1", "v1", "k2", "v2",
                ICEBERG_CATALOG_TYPE, "rest");
        Map<String, String> icebergPropsWithCatType = IcebergApiConverter.toIcebergProps(
                Optional.of(toBeIcebergProps), "rest");

        assertEquals(toBeIcebergPropsWithCatType, icebergPropsWithCatType);
    }

    @Test
    public void testToIcebergPropsWithoutProps() {
        Map<String, String> toBeIcebergPropsWithCatType = ImmutableMap.of(ICEBERG_CATALOG_TYPE, "rest");
        Map<String, String> icebergPropsWithCatType = IcebergApiConverter.toIcebergProps(
                Optional.empty(), "rest");

        assertEquals(toBeIcebergPropsWithCatType, icebergPropsWithCatType);
    }

    @Test
    public void testToIcebergApiSchema2() {
        List<Column> columns = Lists.newArrayList();
        columns.add(new Column("c1", BooleanType.BOOLEAN));
        columns.add(new Column("c2", IntegerType.INT));
        columns.add(new Column("c3", IntegerType.BIGINT));
        columns.add(new Column("c4", FloatType.FLOAT));
        columns.add(new Column("c5", FloatType.DOUBLE));
        columns.add(new Column("c6", DateType.DATE));
        columns.add(new Column("c7", DateType.DATETIME));
        columns.add(new Column("c8", VarcharType.VARCHAR));
        columns.add(new Column("c9", CharType.CHAR));
        columns.add(new Column("c10", DecimalType.DECIMAL32));
        columns.add(new Column("c11", DecimalType.DECIMAL64));
        columns.add(new Column("c12", DecimalType.DECIMAL128));

        Schema schema = IcebergApiConverter.toIcebergApiSchema(columns);

        List<String> exprStr = Lists.newArrayList("bucket(c12,1)",
                "truncate(c11,1)", "bucket(c10,1)",
                "truncate(c9,1)", "truncate(c8,1)",
                "year(c7)", "month(c6)", "void(c5)"
        );

        List<String> colNames = Lists.newArrayList("__generated_partition_column_(c12,1)",
                "__generated_partition_column_(c11,1)", "__generated_partition_column_(c10,1)",
                "__generated_partition_column_(c9,1)", "__generated_partition_column_(c8,1)",
                "__generated_partition_column_(c7)", "__generated_partition_column_(c6)",
                "__generated_partition_column_(c5)"
        );

        List<Expr> partitionExprs = exprStr.stream()
                .map(expr -> ColumnIdExpr.fromSql(expr).getExpr())
                .collect(Collectors.toList());

        ListPartitionDesc partDesc = new ListPartitionDesc(colNames, null);
        partDesc.setPartitionExprs(partitionExprs);
        PartitionSpec spec = IcebergApiConverter.parsePartitionFields(schema, partDesc);
        assertTrue(spec.isPartitioned());
        assertEquals(8, spec.fields().size());
    }

    @Test
    public void testToIcebergApiSchema3() {
        List<Column> columns = Lists.newArrayList();
        columns.add(new Column("c1", BooleanType.BOOLEAN));
        columns.add(new Column("c2", IntegerType.INT));
        columns.add(new Column("c3", IntegerType.BIGINT));
        columns.add(new Column("c4", FloatType.FLOAT));
        columns.add(new Column("c5", FloatType.DOUBLE));
        columns.add(new Column("c6", DateType.DATE));
        columns.add(new Column("c7", DateType.DATETIME));
        columns.add(new Column("c8", VarcharType.VARCHAR));
        columns.add(new Column("c9", CharType.CHAR));
        columns.add(new Column("c10", DecimalType.DECIMAL32));
        columns.add(new Column("c11", DecimalType.DECIMAL64));
        columns.add(new Column("c12", DecimalType.DECIMAL128));

        Schema schema = IcebergApiConverter.toIcebergApiSchema(columns);

        List<String> exprStr = Lists.newArrayList("degrees(c1)"
        );

        List<String> colNames = Lists.newArrayList("__generated_partition_column_(c1)"
        );

        List<Expr> partitionExprs = exprStr.stream()
                .map(expr -> ColumnIdExpr.fromSql(expr).getExpr())
                .collect(Collectors.toList());

        ListPartitionDesc partDesc = new ListPartitionDesc(colNames, null);
        partDesc.setPartitionExprs(partitionExprs);
        assertThrows(SemanticException.class, () -> IcebergApiConverter.parsePartitionFields(schema, partDesc),
                "Unsupported partition transform degrees for column c1");
    }

    @Test
    public void testToIcebergApiSchema4() {
        List<Column> columns = Lists.newArrayList();
        columns.add(new Column("c1", BooleanType.BOOLEAN));
        columns.add(new Column("c2", IntegerType.INT));

        Schema schema = IcebergApiConverter.toIcebergApiSchema(columns);

        List<String> exprStr = Lists.newArrayList("c6"
        );

        List<String> colNames = Lists.newArrayList("c6"
        );

        List<Expr> partitionExprs = exprStr.stream()
                .map(expr -> ColumnIdExpr.fromSql(expr).getExpr())
                .collect(Collectors.toList());

        ListPartitionDesc partDesc = new ListPartitionDesc(colNames, null);
        partDesc.setPartitionExprs(partitionExprs);
        assertThrows(SemanticException.class, () -> IcebergApiConverter.parsePartitionFields(schema, partDesc),
                "Column c6 not found in schema");
    }

    @Test
    public void testToIcebergApiSchema5() {
        List<Column> columns = Lists.newArrayList();
        columns.add(new Column("c6", DateType.DATE));
        columns.add(new Column("c7", DateType.DATETIME));

        Schema schema = IcebergApiConverter.toIcebergApiSchema(columns);

        List<String> exprStr = Lists.newArrayList(
                "hour(c7)", "day(c6)"
        );

        List<String> colNames = Lists.newArrayList(
                "__generated_partition_column_(c7)", "__generated_partition_column_(c6)"
        );

        List<Expr> partitionExprs = exprStr.stream()
                .map(expr -> ColumnIdExpr.fromSql(expr).getExpr())
                .collect(Collectors.toList());

        ListPartitionDesc partDesc = new ListPartitionDesc(colNames, null);
        partDesc.setPartitionExprs(partitionExprs);
        PartitionSpec spec = IcebergApiConverter.parsePartitionFields(schema, partDesc);
        assertTrue(spec.isPartitioned());
        assertEquals(2, spec.fields().size());
    }

    @Test
    public void testToIcebergApiSchema6() {
        List<Column> columns = Lists.newArrayList();
        columns.add(new Column("c6", DateType.DATE));
        columns.add(new Column("c7", DateType.DATETIME));

        Schema schema = IcebergApiConverter.toIcebergApiSchema(columns);

        List<String> exprStr = Lists.newArrayList(
                "hour(1)", "day(1)"
        );

        List<String> colNames = Lists.newArrayList(
                "__generated_partition_column_(c7)", "__generated_partition_column_(c6)"
        );

        List<Expr> partitionExprs = exprStr.stream()
                .map(expr -> ColumnIdExpr.fromSql(expr).getExpr())
                .collect(Collectors.toList());

        ListPartitionDesc partDesc = new ListPartitionDesc(colNames, null);
        partDesc.setPartitionExprs(partitionExprs);
        assertThrows(SemanticException.class, () -> IcebergApiConverter.parsePartitionFields(schema, partDesc),
                "Unsupported partition transform hour for arguments");
    }

    @Test
    public void testToIcebergApiSchema7() {
        List<Column> columns = Lists.newArrayList();
        columns.add(new Column("c6", DateType.DATE));
        columns.add(new Column("c7", DateType.DATETIME));

        Schema schema = IcebergApiConverter.toIcebergApiSchema(columns);

        List<String> exprStr = Lists.newArrayList(
                "1", "1"
        );

        List<String> colNames = Lists.newArrayList(
                "__generated_partition_column_(c7)", "__generated_partition_column_(c6)"
        );

        List<Expr> partitionExprs = exprStr.stream()
                .map(expr -> ColumnIdExpr.fromSql(expr).getExpr())
                .collect(Collectors.toList());

        ListPartitionDesc partDesc = new ListPartitionDesc(colNames, null);
        partDesc.setPartitionExprs(partitionExprs);

        assertThrows(SemanticException.class, () -> IcebergApiConverter.parsePartitionFields(schema, partDesc),
                "Unsupported partition definition");
    }

    @Test
    public void testIcebergColumnType() {
        org.apache.iceberg.types.Type type;
        type = IcebergApiConverter.toIcebergColumnType(IntegerType.INT);
        assertEquals(org.apache.iceberg.types.Type.TypeID.INTEGER, type.typeId());
        type = IcebergApiConverter.toIcebergColumnType(BooleanType.BOOLEAN);
        assertEquals(org.apache.iceberg.types.Type.TypeID.BOOLEAN, type.typeId());
        type = IcebergApiConverter.toIcebergColumnType(IntegerType.TINYINT);
        assertEquals(org.apache.iceberg.types.Type.TypeID.INTEGER, type.typeId());
        type = IcebergApiConverter.toIcebergColumnType(DecimalType.DECIMAL64);
        assertEquals(org.apache.iceberg.types.Type.TypeID.DECIMAL, type.typeId());
        type = IcebergApiConverter.toIcebergColumnType(IntegerType.BIGINT);
        assertEquals(org.apache.iceberg.types.Type.TypeID.LONG, type.typeId());
        type = IcebergApiConverter.toIcebergColumnType(FloatType.DOUBLE);
        assertEquals(org.apache.iceberg.types.Type.TypeID.DOUBLE, type.typeId());
        type = IcebergApiConverter.toIcebergColumnType(FloatType.FLOAT);
        assertEquals(org.apache.iceberg.types.Type.TypeID.FLOAT, type.typeId());
        type = IcebergApiConverter.toIcebergColumnType(DateType.DATE);
        assertEquals(org.apache.iceberg.types.Type.TypeID.DATE, type.typeId());
        type = IcebergApiConverter.toIcebergColumnType(DateType.DATETIME);
        assertEquals(org.apache.iceberg.types.Type.TypeID.TIMESTAMP, type.typeId());
        type = IcebergApiConverter.toIcebergColumnType(DateType.TIME);
        assertEquals(org.apache.iceberg.types.Type.TypeID.TIME, type.typeId());
        type = IcebergApiConverter.toIcebergColumnType(VarcharType.VARCHAR);
        assertEquals(org.apache.iceberg.types.Type.TypeID.STRING, type.typeId());
        type = IcebergApiConverter.toIcebergColumnType(VarbinaryType.VARBINARY);
        assertEquals(org.apache.iceberg.types.Type.TypeID.BINARY, type.typeId());
    }

    @Test
    public void testToIcebergSortOrder() {
        List<Types.NestedField> fields = Lists.newArrayList();
        fields.add(Types.NestedField.optional(1, "id", new Types.IntegerType()));
        fields.add(Types.NestedField.optional(2, "dt", new Types.DateType()));
        fields.add(Types.NestedField.optional(3, "data", new Types.StringType()));
        Schema schema = new Schema(fields);

        try {
            SortOrder nullSortOrder = IcebergApiConverter.toIcebergSortOrder(schema, null);
            assertEquals(nullSortOrder, null);
        } catch (DdlException e) {
            assertTrue(false);
        }

        List<OrderByElement> orderByElements = new ArrayList<>();
        Expr expr1 = ColumnIdExpr.fromSql("id").getExpr();
        orderByElements.add(new OrderByElement(expr1, true, true));
        Expr expr2 = ColumnIdExpr.fromSql("dt").getExpr();
        orderByElements.add(new OrderByElement(expr2, false, false));

        SortOrder sortOrder = null;
        try {
            sortOrder = IcebergApiConverter.toIcebergSortOrder(schema, orderByElements);
        } catch (DdlException e) {
            assertTrue(false);
        }
        List<SortField> sortFields = sortOrder.fields();
        assertEquals(sortFields.size(), 2);

        // duplicate sorted columns
        Expr expr3 = ColumnIdExpr.fromSql("id").getExpr();
        orderByElements.add(new OrderByElement(expr3, true, true));

        DdlException e = assertThrows(DdlException.class,
                () -> IcebergApiConverter.toIcebergSortOrder(schema, orderByElements));
        assertTrue(e.getMessage().contains("Duplicate sort key column id is not allowed."), e.getMessage());
    }

    @Test
    public void testTIcebergSchemaCarriesNestedInitialDefault() {
        // BE fills a struct subfield missing from a data file with its initial-default.
        Types.NestedField a = Types.NestedField.optional("a").withId(2).ofType(Types.IntegerType.get()).build();
        Types.NestedField b = Types.NestedField.optional("b").withId(3).ofType(Types.IntegerType.get())
                .withInitialDefault(7).build();
        // BE reads TIMESTAMPTZ in the session time zone, so the default is sent in that zone.
        Types.NestedField tz = Types.NestedField.optional("tz").withId(4).ofType(Types.TimestampType.withZone())
                .withInitialDefault(1_700_000_000_000_000L).build();
        Types.NestedField ntz = Types.NestedField.optional("ntz").withId(5).ofType(Types.TimestampType.withoutZone())
                .withInitialDefault(1_700_000_000_000_000L).build();
        Schema schema = new Schema(Types.NestedField.optional(1, "s", Types.StructType.of(a, b, tz, ntz)));
        ConnectContext context = new ConnectContext();
        context.getSessionVariable().setTimeZone("Asia/Shanghai");
        ConnectContext.set(context);
        try {
            TIcebergSchema tSchema = IcebergApiConverter.getTIcebergSchema(schema);
            List<TIcebergSchemaField> children = tSchema.getFields().get(0).getChildren();
            Assertions.assertFalse(children.get(0).isSetInitial_default());
            assertEquals("7", children.get(1).getInitial_default());
            // 1700000000 s = 2023-11-14 22:13:20 UTC
            assertEquals("2023-11-15 06:13:20.000000", children.get(2).getInitial_default());
            assertEquals("2023-11-14 22:13:20", children.get(3).getInitial_default());
            // the cached schema keeps the session-independent value
            assertEquals("2023-11-14 22:13:20", IcebergApiConverter.toInitialDefaultValueString(tz));

            // year 0 stays year 0 (a year-of-era pattern would print 0001)
            context.getSessionVariable().setTimeZone("UTC");
            long yearZeroMicros = java.time.LocalDateTime.of(0, 6, 15, 1, 2, 3)
                    .toEpochSecond(java.time.ZoneOffset.UTC) * 1_000_000L;
            Types.NestedField yearZero = Types.NestedField.optional("y0").withId(6)
                    .ofType(Types.TimestampType.withZone()).withInitialDefault(yearZeroMicros).build();
            assertEquals("0000-06-15 01:02:03.000000", IcebergApiConverter.toReadInitialDefaultValueString(yearZero));
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    public void testSetMappedNames() {
        Schema schema = new Schema(
                Types.NestedField.optional(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "c1_new", Types.StringType.get()),
                Types.NestedField.optional(3, "c2", Types.IntegerType.get()));
        // c1 was renamed to c1_new after the table was migrated; c2 has no mapping entry
        String mapping = "[{\"field-id\": 1, \"names\": [\"id\"]}, {\"field-id\": 2, \"names\": [\"c1_new\", \"c1\"]}]";

        TIcebergSchema tSchema = IcebergApiConverter.getTIcebergSchema(schema);
        IcebergApiConverter.setMappedNames(tSchema, Map.of(TableProperties.DEFAULT_NAME_MAPPING, mapping));
        Assertions.assertFalse(tSchema.getFields().get(0).isSetMapped_names());
        assertEquals(List.of("c1"), tSchema.getFields().get(1).getMapped_names());
        Assertions.assertFalse(tSchema.getFields().get(2).isSetMapped_names());

        // nested entries are not read: only the top-level names are sent
        String nested = "[{\"field-id\": 2, \"names\": [\"c1_new\", \"c1\"], \"fields\": " +
                "[{\"field-id\": 9, \"names\": [\"x\", \"y\"]}]}]";
        TIcebergSchema nestedSchema = IcebergApiConverter.getTIcebergSchema(schema);
        IcebergApiConverter.setMappedNames(nestedSchema, Map.of(TableProperties.DEFAULT_NAME_MAPPING, nested));
        assertEquals(List.of("c1"), nestedSchema.getFields().get(1).getMapped_names());

        // no mapping, or one that does not parse: nothing is set
        TIcebergSchema withoutMapping = IcebergApiConverter.getTIcebergSchema(schema);
        IcebergApiConverter.setMappedNames(withoutMapping, Map.of());
        IcebergApiConverter.setMappedNames(withoutMapping, Map.of(TableProperties.DEFAULT_NAME_MAPPING, "{"));
        Assertions.assertTrue(withoutMapping.getFields().stream().noneMatch(TIcebergSchemaField::isSetMapped_names));
    }

    @Test
    public void testInitialDefaultForBinaryAndUuid() {
        // BINARY and UUID initial-defaults used to read as NULL silently.
        java.util.UUID uuid = java.util.UUID.fromString("f79c3e09-677c-4bbd-a479-3f349cb785e7");
        Types.NestedField binary = Types.NestedField.optional("c_bin").withId(1).ofType(Types.BinaryType.get())
                .withInitialDefault(ByteBuffer.wrap("abc".getBytes(java.nio.charset.StandardCharsets.UTF_8)))
                .build();
        Types.NestedField uuidField = Types.NestedField.optional("c_uuid").withId(2).ofType(Types.UUIDType.get())
                .withInitialDefault(uuid).build();
        assertEquals("abc", IcebergApiConverter.toInitialDefaultValueString(binary));
        assertEquals(uuid.toString(), IcebergApiConverter.toInitialDefaultValueString(uuidField));

        // Bytes that are not valid UTF-8 cannot reach BE intact through the thrift string, so no default is sent.
        Types.NestedField rawBinary = Types.NestedField.optional("c_raw").withId(3).ofType(Types.BinaryType.get())
                .withInitialDefault(ByteBuffer.wrap(new byte[] {(byte) 0xff, (byte) 0xfe})).build();
        Assertions.assertNull(IcebergApiConverter.toInitialDefaultValueString(rawBinary));
    }

    @Test
    public void testToFullSchemasWithInitialDefaultValue() {
        // Columns added with a DEFAULT carry the same initial-default and write-default; the column default is the
        // write-default.
        List<Types.NestedField> fields = Lists.newArrayList();
        fields.add(Types.NestedField.optional("c_bool").withId(1)
                .ofType(Types.BooleanType.get()).withInitialDefault(true).withWriteDefault(true).build());
        fields.add(Types.NestedField.optional("c_int").withId(2)
                .ofType(Types.IntegerType.get()).withInitialDefault(7).withWriteDefault(7).build());
        fields.add(Types.NestedField.optional("c_date").withId(3)
                .ofType(Types.DateType.get()).withInitialDefault(2).withWriteDefault(2).build());
        long tsMicros = DateTimeUtil.microsFromTimestamp(LocalDateTime.of(2024, 1, 2, 3, 4, 5));
        fields.add(Types.NestedField.optional("c_ts").withId(4)
                .ofType(Types.TimestampType.withoutZone()).withInitialDefault(tsMicros).withWriteDefault(tsMicros).build());
        fields.add(Types.NestedField.optional("c_no_default").withId(5)
                .ofType(Types.StringType.get()).build());

        Schema schema = new Schema(fields);
        List<Column> columns = IcebergApiConverter.toFullSchemas(schema);

        assertEquals("1", columns.get(0).getDefaultValue());
        assertEquals("7", columns.get(1).getDefaultValue());
        assertEquals("1970-01-03", columns.get(2).getDefaultValue());
        assertEquals("2024-01-02 03:04:05", columns.get(3).getDefaultValue());
        Assertions.assertNull(columns.get(4).getDefaultValue());
    }

    @Test
    public void testToIcebergApiSchemaWithColumnDefaultValue() {
        Column boolCol = new Column("c_bool", BooleanType.BOOLEAN, true);
        boolCol.setDefaultValue("1");
        Column intCol = new Column("c_int", IntegerType.INT, true);
        intCol.setDefaultValue("7");
        Column tsCol = new Column("c_ts", DateType.DATETIME, true);
        tsCol.setDefaultValue("2024-01-02 03:04:05");

        Schema schema = IcebergApiConverter.toIcebergApiSchema(List.of(boolCol, intCol, tsCol));
        Types.NestedField boolField = schema.findField("c_bool");
        Types.NestedField intField = schema.findField("c_int");
        Types.NestedField tsField = schema.findField("c_ts");

        assertTrue((Boolean) boolField.initialDefault());
        assertTrue((Boolean) boolField.writeDefault());
        assertEquals(7, intField.initialDefault());
        assertEquals(7, intField.writeDefault());
        long expectedMicros = DateTimeUtil.microsFromTimestamp(LocalDateTime.of(2024, 1, 2, 3, 4, 5));
        assertEquals(expectedMicros, ((Number) tsField.initialDefault()).longValue());
        assertEquals(expectedMicros, ((Number) tsField.writeDefault()).longValue());
    }

    @Test
    public void testToFullSchemasUsesIcebergNullabilityAndWriteDefaultLookup() {
        List<Types.NestedField> fields = Lists.newArrayList();
        fields.add(Types.NestedField.required("c_required").withId(1).ofType(Types.IntegerType.get()).build());
        fields.add(Types.NestedField.optional("c_optional").withId(2)
                .ofType(Types.IntegerType.get()).withWriteDefault(9).build());
        Schema schema = new Schema(fields);

        List<Column> columns = IcebergApiConverter.toFullSchemas(schema);
        assertFalse(columns.get(0).isAllowNull());
        assertTrue(columns.get(1).isAllowNull());
        assertEquals("9", IcebergApiConverter.getWriteDefaultValue(schema, "c_optional"));
    }

    @Test
    public void testToDefaultValueStringWithWriteDefault() {
        List<Types.NestedField> fields = Lists.newArrayList();
        // Boolean with write default
        fields.add(Types.NestedField.optional("c_bool").withId(1)
                .ofType(Types.BooleanType.get()).withWriteDefault(false).build());
        // Long with write default
        fields.add(Types.NestedField.optional("c_long").withId(2)
                .ofType(Types.LongType.get()).withWriteDefault(100L).build());
        // Float with write default
        fields.add(Types.NestedField.optional("c_float").withId(3)
                .ofType(Types.FloatType.get()).withWriteDefault(1.5f).build());
        // Double with write default
        fields.add(Types.NestedField.optional("c_double").withId(4)
                .ofType(Types.DoubleType.get()).withWriteDefault(3.14159).build());
        // Decimal with write default
        fields.add(Types.NestedField.optional("c_decimal").withId(5)
                .ofType(Types.DecimalType.of(10, 2)).withWriteDefault(new java.math.BigDecimal("99.99")).build());
        // String with write default
        fields.add(Types.NestedField.optional("c_string").withId(6)
                .ofType(Types.StringType.get()).withWriteDefault("default_value").build());

        Schema schema = new Schema(fields);
        List<Column> columns = IcebergApiConverter.toFullSchemas(schema);

        assertEquals("0", columns.get(0).getDefaultValue()); // false -> "0"
        assertEquals("100", columns.get(1).getDefaultValue());
        assertEquals("1.5", columns.get(2).getDefaultValue());
        assertEquals("3.14159", columns.get(3).getDefaultValue());
        assertEquals("99.99", columns.get(4).getDefaultValue());
        assertEquals("default_value", columns.get(5).getDefaultValue());
    }

    @Test
    public void testToDefaultValueStringWithTime() {
        List<Types.NestedField> fields = Lists.newArrayList();
        // Time type
        long timeMicros = 3661000000L; // 01:01:01.000000
        fields.add(Types.NestedField.optional("c_time").withId(1)
                .ofType(Types.TimeType.get()).withInitialDefault(timeMicros).withWriteDefault(timeMicros).build());

        Schema schema = new Schema(fields);
        List<Column> columns = IcebergApiConverter.toFullSchemas(schema);
        assertNotNull(columns.get(0).getDefaultValue());
    }

    @Test
    public void testToDefaultValueStringWithTimestampTz() {
        List<Types.NestedField> fields = Lists.newArrayList();
        // Timestamp with timezone
        long tsMicros = DateTimeUtil.microsFromTimestamp(LocalDateTime.of(2024, 6, 15, 10, 30, 45));
        fields.add(Types.NestedField.optional("c_ts_tz").withId(1)
                .ofType(Types.TimestampType.withZone()).withInitialDefault(tsMicros).withWriteDefault(tsMicros).build());

        Schema schema = new Schema(fields);
        List<Column> columns = IcebergApiConverter.toFullSchemas(schema);
        assertNotNull(columns.get(0).getDefaultValue());
        assertTrue(columns.get(0).getDefaultValue().contains("2024"));
    }

    @Test
    public void testToIcebergDefaultLiteralWithVariousTypes() {
        // Test TINYINT
        Column tinyIntCol = new Column("c_tinyint", IntegerType.TINYINT, true);
        tinyIntCol.setDefaultValue("10");
        Schema schema1 = IcebergApiConverter.toIcebergApiSchema(List.of(tinyIntCol));
        Types.NestedField tinyIntField = schema1.findField("c_tinyint");
        assertNotNull(tinyIntField.initialDefault());
        assertEquals(10, tinyIntField.initialDefault());

        // Test SMALLINT
        Column smallIntCol = new Column("c_smallint", IntegerType.SMALLINT, true);
        smallIntCol.setDefaultValue("100");
        Schema schema2 = IcebergApiConverter.toIcebergApiSchema(List.of(smallIntCol));
        Types.NestedField smallIntField = schema2.findField("c_smallint");
        assertEquals(100, smallIntField.initialDefault());

        // Test BIGINT
        Column bigIntCol = new Column("c_bigint", IntegerType.BIGINT, true);
        bigIntCol.setDefaultValue("1000000");
        Schema schema3 = IcebergApiConverter.toIcebergApiSchema(List.of(bigIntCol));
        Types.NestedField bigIntField = schema3.findField("c_bigint");
        assertEquals(1000000L, bigIntField.initialDefault());

        // Test FLOAT
        Column floatCol = new Column("c_float", FloatType.FLOAT, true);
        floatCol.setDefaultValue("3.14");
        Schema schema4 = IcebergApiConverter.toIcebergApiSchema(List.of(floatCol));
        Types.NestedField floatField = schema4.findField("c_float");
        assertEquals(3.14f, floatField.initialDefault());

        // Test CHAR
        Column charCol = new Column("c_char", new CharType(10), true);
        charCol.setDefaultValue("abc");
        Schema schema5 = IcebergApiConverter.toIcebergApiSchema(List.of(charCol));
        Types.NestedField charField = schema5.findField("c_char");
        assertEquals("abc", charField.initialDefault());
    }

    @Test
    public void testToIcebergDefaultLiteralBooleanFormats() {
        // Test "1" for true
        Column col1 = new Column("c1", BooleanType.BOOLEAN, true);
        col1.setDefaultValue("1");
        Schema schema1 = IcebergApiConverter.toIcebergApiSchema(List.of(col1));
        assertTrue((Boolean) schema1.findField("c1").initialDefault());

        // Test "true" for true
        Column col2 = new Column("c2", BooleanType.BOOLEAN, true);
        col2.setDefaultValue("true");
        Schema schema2 = IcebergApiConverter.toIcebergApiSchema(List.of(col2));
        assertTrue((Boolean) schema2.findField("c2").initialDefault());

        // Test "TRUE" for true
        Column col3 = new Column("c3", BooleanType.BOOLEAN, true);
        col3.setDefaultValue("TRUE");
        Schema schema3 = IcebergApiConverter.toIcebergApiSchema(List.of(col3));
        assertTrue((Boolean) schema3.findField("c3").initialDefault());

        // Test "0" for false
        Column col4 = new Column("c4", BooleanType.BOOLEAN, true);
        col4.setDefaultValue("0");
        Schema schema4 = IcebergApiConverter.toIcebergApiSchema(List.of(col4));
        assertFalse((Boolean) schema4.findField("c4").initialDefault());

        // Test "false" for false
        Column col5 = new Column("c5", BooleanType.BOOLEAN, true);
        col5.setDefaultValue("false");
        Schema schema5 = IcebergApiConverter.toIcebergApiSchema(List.of(col5));
        assertFalse((Boolean) schema5.findField("c5").initialDefault());

        // Test "FALSE" for false
        Column col6 = new Column("c6", BooleanType.BOOLEAN, true);
        col6.setDefaultValue("FALSE");
        Schema schema6 = IcebergApiConverter.toIcebergApiSchema(List.of(col6));
        assertFalse((Boolean) schema6.findField("c6").initialDefault());
    }

    @Test
    public void testToIcebergDefaultLiteralInvalidBoolean() {
        Column col = new Column("c_bool", BooleanType.BOOLEAN, true);
        col.setDefaultValue("invalid");
        assertThrows(StarRocksConnectorException.class, () -> {
            IcebergApiConverter.toIcebergApiSchema(List.of(col));
        });
    }

    @Test
    public void testGetWriteDefaultValueCaseInsensitive() {
        List<Types.NestedField> fields = Lists.newArrayList();
        fields.add(Types.NestedField.optional("MyColumn").withId(1)
                .ofType(Types.IntegerType.get()).withWriteDefault(42).build());
        Schema schema = new Schema(fields);

        // Test case insensitive lookup
        assertEquals("42", IcebergApiConverter.getWriteDefaultValue(schema, "MyColumn"));
        assertEquals("42", IcebergApiConverter.getWriteDefaultValue(schema, "mycolumn"));
        assertEquals("42", IcebergApiConverter.getWriteDefaultValue(schema, "MYCOLUMN"));
    }

    @Test
    public void testGetWriteDefaultValueNotFound() {
        List<Types.NestedField> fields = Lists.newArrayList();
        fields.add(Types.NestedField.optional("col1").withId(1)
                .ofType(Types.IntegerType.get()).build());
        Schema schema = new Schema(fields);

        assertNull(IcebergApiConverter.getWriteDefaultValue(schema, "nonexistent"));
    }

    @Test
    public void testToIcebergApiSchemaWithNullDefaultValue() {
        Column col1 = new Column("c1", IntegerType.INT, true);
        // No default value set
        col1.setDefaultValue(null);

        Schema schema = IcebergApiConverter.toIcebergApiSchema(List.of(col1));
        Types.NestedField field = schema.findField("c1");

        // Should not have default value
        assertNull(field.initialDefaultLiteral());
        assertNull(field.writeDefaultLiteral());
    }

    @Test
    public void testToIcebergApiSchemaWithDecimalTypes() {
        Column decimal32Col = new Column("c_d32", TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL32, 9, 2), true);
        decimal32Col.setDefaultValue("123.45");

        Column decimal64Col = new Column("c_d64", TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL64, 18, 4), true);
        decimal64Col.setDefaultValue("123456.7890");

        Column decimal128Col = new Column("c_d128", TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL128, 28, 8), true);
        decimal128Col.setDefaultValue("123456789.12345678");

        Schema schema = IcebergApiConverter.toIcebergApiSchema(List.of(decimal32Col, decimal64Col, decimal128Col));

        assertNotNull(schema.findField("c_d32").initialDefault());
        assertNotNull(schema.findField("c_d64").initialDefault());
        assertNotNull(schema.findField("c_d128").initialDefault());
    }

    @Test
    public void testToIcebergApiSchemaWithDateDefault() {
        Column dateCol = new Column("c_date", DateType.DATE, true);
        dateCol.setDefaultValue("2024-06-15");

        Schema schema = IcebergApiConverter.toIcebergApiSchema(List.of(dateCol));
        Types.NestedField field = schema.findField("c_date");

        assertNotNull(field.initialDefault());
    }

    @Test
    public void testToIcebergApiSchemaWithDatetimeDefault() {
        Column datetimeCol = new Column("c_datetime", DateType.DATETIME, true);
        datetimeCol.setDefaultValue("2024-06-15 10:30:45");

        Schema schema = IcebergApiConverter.toIcebergApiSchema(List.of(datetimeCol));
        Types.NestedField field = schema.findField("c_datetime");

        assertNotNull(field.initialDefault());
    }

    @Test
    public void testToIcebergApiSchemaWithDatetimeDefaultWithT() {
        // Test datetime with 'T' separator
        Column datetimeCol = new Column("c_datetime", DateType.DATETIME, true);
        datetimeCol.setDefaultValue("2024-06-15T10:30:45");

        Schema schema = IcebergApiConverter.toIcebergApiSchema(List.of(datetimeCol));
        Types.NestedField field = schema.findField("c_datetime");

        assertNotNull(field.initialDefault());
    }

    @Test
    public void testDifferingInitialAndWriteDefaults() {
        // Case A: Both initial-default and write-default set to different values
        List<Types.NestedField> fields = Lists.newArrayList();
        fields.add(Types.NestedField.optional("c_both").withId(1)
                .ofType(Types.IntegerType.get()).withInitialDefault(5).withWriteDefault(10).build());
        // Case B: Only write-default (no initial-default)
        fields.add(Types.NestedField.optional("c_write_only").withId(2)
                .ofType(Types.IntegerType.get()).withWriteDefault(10).build());
        // Case C: Only initial-default (no write-default)
        fields.add(Types.NestedField.optional("c_initial_only").withId(3)
                .ofType(Types.IntegerType.get()).withInitialDefault(5).build());

        Schema schema = new Schema(fields);
        List<Column> columns = IcebergApiConverter.toFullSchemas(schema);

        // toFullSchemas stores only the write-default (the INSERT path); without one, INSERT writes NULL
        assertEquals("10", columns.get(0).getDefaultValue()); // write-default wins
        assertEquals("10", columns.get(1).getDefaultValue()); // write-default only
        assertNull(columns.get(2).getDefaultValue());         // initial-default is never written

        // toInitialDefaultValueString returns ONLY the initial-default
        assertEquals("5", IcebergApiConverter.toInitialDefaultValueString(schema.findField("c_both")));
        assertNull(IcebergApiConverter.toInitialDefaultValueString(schema.findField("c_write_only")));
        assertEquals("5", IcebergApiConverter.toInitialDefaultValueString(schema.findField("c_initial_only")));
    }

    @Test
    public void testGetTIcebergSchemaPreservesIsAdjustedToUtc() {
        Schema schema = new Schema(
                Types.NestedField.optional(1, "ts_tz", Types.TimestampType.withZone()),
                Types.NestedField.optional(2, "ts_ntz", Types.TimestampType.withoutZone()),
                Types.NestedField.optional(3, "s", Types.StructType.of(
                        Types.NestedField.optional(4, "nested_tz", Types.TimestampType.withZone()),
                        Types.NestedField.optional(5, "nested_ntz", Types.TimestampType.withoutZone()))),
                Types.NestedField.optional(6, "arr_tz", Types.ListType.ofOptional(7, Types.TimestampType.withZone()))
        );

        TIcebergSchema tSchema = IcebergApiConverter.getTIcebergSchema(schema);
        List<TIcebergSchemaField> fields = tSchema.getFields();
        assertTrue(fields.get(0).isSetIs_adjusted_to_utc() && fields.get(0).isIs_adjusted_to_utc());
        assertFalse(fields.get(1).isSetIs_adjusted_to_utc() && fields.get(1).isIs_adjusted_to_utc());

        List<TIcebergSchemaField> structChildren = fields.get(2).getChildren();
        assertTrue(structChildren.get(0).isSetIs_adjusted_to_utc() && structChildren.get(0).isIs_adjusted_to_utc());
        assertFalse(structChildren.get(1).isSetIs_adjusted_to_utc() && structChildren.get(1).isIs_adjusted_to_utc());

        TIcebergSchemaField elemField = fields.get(3).getChildren().get(0);
        assertTrue(elemField.isSetIs_adjusted_to_utc() && elemField.isIs_adjusted_to_utc());
    }

    @Test
    public void testToPartitionFieldTimestamptz() {
        Schema schema = new Schema(
                Types.NestedField.optional(1, "ts_tz", Types.TimestampType.withZone()),
                Types.NestedField.optional(2, "ts_ntz", Types.TimestampType.withoutZone())
        );
        List<PartitionSpec> tzSpecs = List.of(
                PartitionSpec.builderFor(schema).identity("ts_tz").build(),
                PartitionSpec.builderFor(schema).year("ts_tz").build(),
                PartitionSpec.builderFor(schema).month("ts_tz").build(),
                PartitionSpec.builderFor(schema).day("ts_tz").build(),
                PartitionSpec.builderFor(schema).hour("ts_tz").build(),
                PartitionSpec.builderFor(schema).bucket("ts_tz", 8).build());
        List<String> expectedTzSinkExprs = List.of(
                "__iceberg_transform_timestamptz_identity(`ts_tz`)",
                "__iceberg_transform_timestamptz_year(`ts_tz`)",
                "__iceberg_transform_timestamptz_month(`ts_tz`)",
                "__iceberg_transform_timestamptz_day(`ts_tz`)",
                "__iceberg_transform_timestamptz_hour(`ts_tz`)",
                "__iceberg_transform_timestamptz_bucket(`ts_tz`, 8)");
        List<String> expectedTzDisplayExprs = List.of(
                "`ts_tz`",
                "year(`ts_tz`)",
                "month(`ts_tz`)",
                "day(`ts_tz`)",
                "hour(`ts_tz`)",
                "bucket(`ts_tz`, 8)");
        for (int i = 0; i < tzSpecs.size(); i++) {
            assertEquals(List.of(expectedTzSinkExprs.get(i)),
                    IcebergApiConverter.toPartitionFields(tzSpecs.get(i), schema, true));
            // Display mode (withTransfomPrefix=false, used by SHOW CREATE TABLE) must stay unchanged.
            assertEquals(List.of(expectedTzDisplayExprs.get(i)),
                    IcebergApiConverter.toPartitionFields(tzSpecs.get(i), schema, false));
        }

        List<PartitionSpec> ntzSpecs = List.of(
                PartitionSpec.builderFor(schema).identity("ts_ntz").build(),
                PartitionSpec.builderFor(schema).month("ts_ntz").build(),
                PartitionSpec.builderFor(schema).bucket("ts_ntz", 8).build());
        List<String> expectedNtzSinkExprs = List.of(
                "`ts_ntz`",
                "__iceberg_transform_month(`ts_ntz`)",
                "__iceberg_transform_bucket(`ts_ntz`, 8)");
        for (int i = 0; i < ntzSpecs.size(); i++) {
            assertEquals(List.of(expectedNtzSinkExprs.get(i)),
                    IcebergApiConverter.toPartitionFields(ntzSpecs.get(i), schema, true));
        }
    }

    @Test
    public void testGetSessionTimestamptzWriteDefaultValue() {
        long utcMicros = ((Number) org.apache.iceberg.expressions.Literal.of("2026-01-01T10:00:00Z")
                .to(Types.TimestampType.withZone()).value()).longValue();
        long ntzMicros = ((Number) org.apache.iceberg.expressions.Literal.of("2026-01-01T10:00:00")
                .to(Types.TimestampType.withoutZone()).value()).longValue();
        Schema schema = new Schema(
                Types.NestedField.optional("ts_tz")
                        .withId(1)
                        .ofType(Types.TimestampType.withZone())
                        .withWriteDefault(org.apache.iceberg.expressions.Literal.of(utcMicros))
                        .build(),
                Types.NestedField.optional("ts_ntz")
                        .withId(2)
                        .ofType(Types.TimestampType.withoutZone())
                        .withWriteDefault(org.apache.iceberg.expressions.Literal.of(ntzMicros))
                        .build(),
                Types.NestedField.optional(3, "ts_no_default", Types.TimestampType.withZone()));

        assertEquals("2026-01-01 18:00:00.000000",
                IcebergApiConverter.getSessionTimestamptzWriteDefaultValue(
                        schema, "ts_tz", java.time.ZoneId.of("Asia/Shanghai")));
        assertEquals("2026-01-01 05:00:00.000000",
                IcebergApiConverter.getSessionTimestamptzWriteDefaultValue(
                        schema, "ts_tz", java.time.ZoneId.of("-05:00")));
        assertEquals("2026-01-01 10:00:00.000000",
                IcebergApiConverter.getSessionTimestamptzWriteDefaultValue(
                        schema, "ts_tz", java.time.ZoneId.of("UTC")));
        assertNull(IcebergApiConverter.getSessionTimestamptzWriteDefaultValue(
                schema, "ts_ntz", java.time.ZoneId.of("Asia/Shanghai")));
        assertNull(IcebergApiConverter.getSessionTimestamptzWriteDefaultValue(
                schema, "ts_no_default", java.time.ZoneId.of("Asia/Shanghai")));

        // DST fall-back overlap in America/New_York on 2026-11-01: 05:30Z (-04:00, earlier occurrence)
        // round-trips accurately, whereas 06:30Z (-05:00, second occurrence) cannot be distinguished from
        // 05:30Z in offset-less DATETIME and must be rejected rather than silently shifted.
        long earlierOverlapMicros = ((Number) org.apache.iceberg.expressions.Literal.of("2026-11-01T05:30:00Z")
                .to(Types.TimestampType.withZone()).value()).longValue();
        long laterOverlapMicros = ((Number) org.apache.iceberg.expressions.Literal.of("2026-11-01T06:30:00Z")
                .to(Types.TimestampType.withZone()).value()).longValue();
        Schema overlapSchema = new Schema(
                Types.NestedField.optional("ts_earlier")
                        .withId(10)
                        .ofType(Types.TimestampType.withZone())
                        .withWriteDefault(org.apache.iceberg.expressions.Literal.of(earlierOverlapMicros))
                        .build(),
                Types.NestedField.optional("ts_later")
                        .withId(11)
                        .ofType(Types.TimestampType.withZone())
                        .withWriteDefault(org.apache.iceberg.expressions.Literal.of(laterOverlapMicros))
                        .build());
        assertEquals("2026-11-01 01:30:00.000000",
                IcebergApiConverter.getSessionTimestamptzWriteDefaultValue(
                        overlapSchema, "ts_earlier", java.time.ZoneId.of("America/New_York")));
        assertEquals("2026-11-01 06:30:00.000000",
                IcebergApiConverter.getSessionTimestamptzWriteDefaultValue(
                        overlapSchema, "ts_later", java.time.ZoneId.of("UTC")));
        Assertions.assertThrows(com.starrocks.sql.analyzer.SemanticException.class,
                () -> IcebergApiConverter.getSessionTimestamptzWriteDefaultValue(
                        overlapSchema, "ts_later", java.time.ZoneId.of("America/New_York")));

        // Out-of-range localized DATETIME (outside [0000, 9999]) must also be rejected rather than
        // allowing non-throwing string-to-datetime casts to silently materialize NULL.
        long maxBoundaryMicros = ((Number) org.apache.iceberg.expressions.Literal.of("9999-12-31T23:59:59Z")
                .to(Types.TimestampType.withZone()).value()).longValue();
        long minBoundaryMicros = ((Number) org.apache.iceberg.expressions.Literal.of("0000-01-01T00:00:00Z")
                .to(Types.TimestampType.withZone()).value()).longValue();
        Schema rangeSchema = new Schema(
                Types.NestedField.optional("ts_max")
                        .withId(20)
                        .ofType(Types.TimestampType.withZone())
                        .withWriteDefault(org.apache.iceberg.expressions.Literal.of(maxBoundaryMicros))
                        .build(),
                Types.NestedField.optional("ts_min")
                        .withId(21)
                        .ofType(Types.TimestampType.withZone())
                        .withWriteDefault(org.apache.iceberg.expressions.Literal.of(minBoundaryMicros))
                        .build());
        Assertions.assertThrows(com.starrocks.sql.analyzer.SemanticException.class,
                () -> IcebergApiConverter.getSessionTimestamptzWriteDefaultValue(
                        rangeSchema, "ts_max", java.time.ZoneId.of("Asia/Shanghai")));
        Assertions.assertThrows(com.starrocks.sql.analyzer.SemanticException.class,
                () -> IcebergApiConverter.getSessionTimestamptzWriteDefaultValue(
                        rangeSchema, "ts_min", java.time.ZoneId.of("-05:00")));

        // Verify resolveInsertDefaultValue delegates cleanly and falls back to column default for non-Iceberg tables.
        com.starrocks.catalog.Column tzCol = new com.starrocks.catalog.Column(
                "ts_tz", com.starrocks.type.DateType.DATETIME, false, null, "2026-01-01 10:00", "");
        com.starrocks.catalog.Column fallbackCol = new com.starrocks.catalog.Column(
                "ts_other", com.starrocks.type.DateType.DATETIME, false, null, "2026-01-01 10:00", "");
        org.apache.iceberg.Table nativeTable = org.mockito.Mockito.mock(org.apache.iceberg.Table.class);
        org.mockito.Mockito.when(nativeTable.schema()).thenReturn(schema);
        com.starrocks.catalog.IcebergTable icebergTable = new com.starrocks.catalog.IcebergTable(
                1L, "t", "iceberg_cat", "res", "db", "t", "", List.of(tzCol), nativeTable, Map.of());
        com.starrocks.qe.ConnectContext session = new com.starrocks.qe.ConnectContext();
        session.getSessionVariable().setTimeZone("Asia/Shanghai");
        assertEquals("2026-01-01 18:00:00.000000",
                IcebergApiConverter.resolveInsertDefaultValue(icebergTable, tzCol, session));
        assertEquals("2026-01-01 10:00",
                IcebergApiConverter.resolveInsertDefaultValue(icebergTable, fallbackCol, session));
        com.starrocks.catalog.Table nonIcebergTable = org.mockito.Mockito.mock(com.starrocks.catalog.Table.class);
        assertEquals("2026-01-01 10:00",
                IcebergApiConverter.resolveInsertDefaultValue(nonIcebergTable, tzCol, session));
    }

}
