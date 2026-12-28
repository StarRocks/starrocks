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

package com.starrocks.connector.delta;

import com.google.common.collect.ImmutableMap;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.DeltaLakeTable;
import com.starrocks.common.Config;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.type.IntegerType;
import com.starrocks.type.UnknownType;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.FloatType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.types.TimestampType;
import io.delta.kernel.types.VariantType;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Each table that milestone 1 refuses to write has a case here, and so does the table it accepts.
 */
public class DeltaLakeWriteValidatorTest {
    private static final String LOCATION = "s3://bucket/warehouse/t";
    private boolean writeEnabled;

    @BeforeEach
    public void enableWrite() {
        writeEnabled = Config.enable_delta_lake_write;
        Config.enable_delta_lake_write = true;
    }

    @AfterEach
    public void restoreConfig() {
        Config.enable_delta_lake_write = writeEnabled;
    }

    private static StructType schema() {
        return new StructType()
                .add("id", io.delta.kernel.types.IntegerType.INTEGER)
                .add("name", StringType.STRING)
                .add("dt", DateType.DATE);
    }

    private static void validate(Map<String, String> properties, StructType schema, List<String> partitions) {
        DeltaLakeWriteValidator.validate(properties, schema, partitions, false, LOCATION, new Configuration(false), "");
    }

    private static String refusal(Map<String, String> properties, StructType schema, List<String> partitions) {
        StarRocksConnectorException e = assertThrows(StarRocksConnectorException.class,
                () -> validate(properties, schema, partitions));
        assertTrue(e.getMessage().startsWith("Cannot write the Delta Lake table: "), e.getMessage());
        return e.getMessage();
    }

    private static String refusal(Map<String, String> properties) {
        return refusal(properties, schema(), List.of());
    }

    @Test
    public void testPlainTablesAreAccepted() {
        assertDoesNotThrow(() -> validate(Map.of(), schema(), List.of()));
        assertDoesNotThrow(() -> validate(Map.of(), schema(), List.of("dt")));
        assertDoesNotThrow(() -> validate(Map.of("delta.columnMapping.mode", "none",
                "delta.enableDeletionVectors", "false", "delta.enableChangeDataFeed", "false",
                "delta.appendOnly", "true"), schema(), List.of("dt", "name")));
        StructType wide = schema().add("tags", new ArrayType(StringType.STRING, true))
                .add("amount", new DecimalType(10, 2)).add("ts", TimestampNTZType.TIMESTAMP_NTZ);
        assertDoesNotThrow(() -> validate(Map.of(), wide, List.of("amount", "ts")));
    }

    @Test
    public void testWritingIsOffByDefault() {
        Config.enable_delta_lake_write = false;
        DeltaLakeTable table = Mockito.mock(DeltaLakeTable.class);
        StarRocksConnectorException e = assertThrows(StarRocksConnectorException.class,
                () -> DeltaLakeWriteValidator.validate(table));
        assertTrue(e.getMessage().contains("enable_delta_lake_write"), e.getMessage());
    }

    @Test
    public void testColumnMapping() {
        assertTrue(refusal(Map.of("delta.columnMapping.mode", "name")).contains("column mapping"));
        assertTrue(refusal(Map.of("delta.columnMapping.mode", "id")).contains("column mapping"));
    }

    @Test
    public void testDeletionVectorsAndChangeDataFeed() {
        assertTrue(refusal(Map.of("delta.enableDeletionVectors", "true")).contains("deletion vectors"));
        assertTrue(refusal(Map.of("delta.enableChangeDataFeed", "TRUE")).contains("change data feed"));
    }

    @Test
    public void testClusteredTable() {
        StarRocksConnectorException e = assertThrows(StarRocksConnectorException.class, () ->
                DeltaLakeWriteValidator.validate(Map.of(), schema(), List.of(), true, LOCATION,
                        new Configuration(false), ""));
        assertTrue(e.getMessage().contains("liquid clustering"));
    }

    @Test
    public void testTableFeatures() {
        for (String feature : List.of("materializePartitionColumns", "allowColumnDefaults", "catalogManaged")) {
            assertThrows(StarRocksConnectorException.class,
                    () -> DeltaLakeWriteValidator.validateWriterFeatures(Set.of(feature)), feature);
        }
        assertDoesNotThrow(() -> DeltaLakeWriteValidator.validateWriterFeatures(Set.of("appendOnly")));
        assertTrue(refusal(Map.of("delta.feature.catalogManaged", "supported")).contains("catalog-managed"));
        assertTrue(refusal(Map.of("delta.feature.catalogOwned-preview", "supported")).contains("catalog-managed"));
    }

    @Test
    public void testPartitionColumnsInDataFiles() {
        assertTrue(refusal(Map.of("delta.writePartitionColumnsToParquet", "true"))
                .contains("writePartitionColumnsToParquet"));
    }

    @Test
    public void testCheckConstraint() {
        assertTrue(refusal(Map.of("delta.constraints.positive_id", "id > 0")).contains("CHECK constraint"));
    }

    @Test
    public void testVariantColumn() {
        StructType variant = schema().add("payload", VariantType.VARIANT);
        assertTrue(refusal(Map.of(), variant, List.of()).contains("VARIANT"));
        StructType nested = schema().add("tags", new ArrayType(VariantType.VARIANT, true));
        assertTrue(refusal(Map.of(), nested, List.of()).contains("VARIANT"));
    }

    @Test
    public void testNotNullColumn() {
        StructType notNull = new StructType().add("id", io.delta.kernel.types.IntegerType.INTEGER, false);
        assertTrue(refusal(Map.of(), notNull, List.of()).contains("NOT NULL"));
        StructType nested = new StructType().add("s", new StructType()
                .add("a", LongType.LONG, false));
        assertTrue(refusal(Map.of(), nested, List.of()).contains("s.a"));
    }

    @Test
    public void testGeneratedIdentityAndDefaultColumns() {
        StructType generated = schema().add("g", LongType.LONG, FieldMetadata.builder()
                .putString("delta.generationExpression", "id * 2").build());
        assertTrue(refusal(Map.of(), generated, List.of()).contains("generated column"));

        StructType identity = schema().add("i", LongType.LONG, FieldMetadata.builder()
                .putLong("delta.identity.start", 1L).putLong("delta.identity.step", 1L).build());
        assertTrue(refusal(Map.of(), identity, List.of()).contains("identity column"));

        StructType defaults = schema().add("d", LongType.LONG, FieldMetadata.builder()
                .putString("CURRENT_DEFAULT", "5").build());
        assertTrue(refusal(Map.of(), defaults, List.of()).contains("default value"));
    }

    @Test
    public void testCharAndVarcharColumns() {
        StructType varchar = schema().add("v", StringType.STRING, FieldMetadata.builder()
                .putString("__CHAR_VARCHAR_TYPE_STRING", "varchar(10)").build());
        assertTrue(refusal(Map.of(), varchar, List.of()).contains("CHAR or VARCHAR"));
        StructType nested = schema().add("s", new StructType().add("c", StringType.STRING, FieldMetadata.builder()
                .putString("__CHAR_VARCHAR_TYPE_STRING", "char(3)").build()));
        assertTrue(refusal(Map.of(), nested, List.of()).contains("s.c"));
    }

    @Test
    public void testMissingLogStoreIsRefused() {
        assertDoesNotThrow(() -> DeltaLakeWriteSupport.checkLogStoreAvailable(String.class.getName()));
        StarRocksConnectorException e = assertThrows(StarRocksConnectorException.class,
                () -> DeltaLakeWriteSupport.checkLogStoreAvailable("io.delta.storage.NoSuchLogStore"));
        assertTrue(e.getMessage().contains("Delta Kernel 4.5"), e.getMessage());
    }

    @Test
    public void testTimestampWithTimeZoneColumn() {
        StructType timestamp = schema().add("ts", TimestampType.TIMESTAMP);
        assertTrue(refusal(Map.of(), timestamp, List.of()).contains("TIMESTAMP"));
        StructType nested = schema().add("tags", new ArrayType(TimestampType.TIMESTAMP, true));
        assertTrue(refusal(Map.of(), nested, List.of()).contains("tags.element"));
    }

    @Test
    public void testPartitionColumnTypes() {
        StructType types = schema().add("f", FloatType.FLOAT).add("d", DoubleType.DOUBLE).add("b", BinaryType.BINARY)
                .add("a", new ArrayType(StringType.STRING, true));
        for (String column : new String[] {"f", "d", "b", "a"}) {
            assertTrue(refusal(Map.of(), types, List.of(column)).contains("partition column '" + column + "'"), column);
        }
        assertTrue(refusal(Map.of(), schema(), List.of("missing")).contains("not in the table schema"));
    }

    @Test
    public void testLocationIsChecked() {
        StarRocksConnectorException e = assertThrows(StarRocksConnectorException.class, () ->
                DeltaLakeWriteValidator.validate(Map.of(), schema(), List.of(), false, "gs://bucket/t",
                        new Configuration(false), ""));
        assertTrue(e.getMessage().contains("only tables on AWS S3"));
    }

    @Test
    public void testColumnsStarRocksCannotMapAreRefused() {
        List<Column> columns = List.of(new Column("id", IntegerType.INT), new Column("odd", UnknownType.UNKNOWN_TYPE));
        StarRocksConnectorException e = assertThrows(StarRocksConnectorException.class,
                () -> DeltaLakeWriteValidator.validateStarRocksTypes(columns));
        assertTrue(e.getMessage().contains("'odd'"));
        assertDoesNotThrow(() -> DeltaLakeWriteValidator.validateStarRocksTypes(columns.subList(0, 1)));
    }

    @Test
    public void testImmutableMapOfPropertiesIsAccepted() {
        assertDoesNotThrow(() -> validate(ImmutableMap.of("delta.dataSkippingNumIndexedCols", "4"), schema(),
                List.of()));
    }
}
