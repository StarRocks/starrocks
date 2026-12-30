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

// language: java
package com.starrocks.planner;

import com.google.common.collect.Maps;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.connector.CatalogConnector;
import com.starrocks.connector.ConnectorMgr;
import com.starrocks.connector.iceberg.IcebergUtil;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.credential.CloudConfigurationFactory;
import com.starrocks.qe.SessionVariable;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.thrift.TCompressionType;
import com.starrocks.thrift.TDataSink;
import com.starrocks.thrift.TIcebergTableSink;
import com.starrocks.thrift.TIcebergWriteMode;
import com.starrocks.thrift.TParquetEncryptionInfo;
import com.starrocks.type.IntegerType;
import com.starrocks.type.VarcharType;
import mockit.Expectations;
import mockit.Mocked;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.encryption.EncryptedInputFile;
import org.apache.iceberg.encryption.EncryptedOutputFile;
import org.apache.iceberg.encryption.EncryptionManager;
import org.apache.iceberg.encryption.PlaintextEncryptionManager;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static com.starrocks.connector.iceberg.IcebergUtil.PARQUET_COLUMN_COMPRESSION_CODEC_PREFIX;
import static com.starrocks.connector.iceberg.IcebergUtil.PARQUET_COLUMN_COMPRESSION_LEVEL_PREFIX;
import static org.apache.iceberg.TableProperties.PARQUET_COMPRESSION;
import static org.apache.iceberg.TableProperties.PARQUET_COMPRESSION_LEVEL;
import static org.apache.iceberg.TableProperties.PARQUET_DICT_SIZE_BYTES;
import static org.apache.iceberg.TableProperties.PARQUET_PAGE_SIZE_BYTES;
import static org.apache.iceberg.TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES;

public class IcebergTableSinkTest {

    @Test
    public void testCompressionFromNativeTableProperty(@Mocked GlobalStateMgr globalStateMgr, @Mocked ConnectorMgr connectorMgr,
                                                       @Mocked CatalogConnector connector, @Mocked IcebergTable icebergTable,
                                                       @Mocked Table nativeTable, @Mocked FileIO fileIO,
                                                       @Mocked SessionVariable sessionVariable) {
        // nativeTable.properties contains parquet compression -> should use it
        Map<String, String> nativeProps = Maps.newHashMap();
        nativeProps.put(PARQUET_COMPRESSION, "zstd");
        nativeProps.put(PARQUET_PAGE_SIZE_BYTES, "65536");
        nativeProps.put(PARQUET_DICT_SIZE_BYTES, "131072");
        nativeProps.put(PARQUET_ROW_GROUP_SIZE_BYTES, "1048576");
        nativeProps.put(PARQUET_COMPRESSION_LEVEL, "9");
        nativeProps.put("write.parquet.page-version", "v2");
        nativeProps.put("write.parquet.page-row-limit", "1000");
        nativeProps.put("write.parquet.dict-encoding-enabled.column.c1", "false");
        nativeProps.put("write.parquet.encoding.column.c1", "DELTA_BINARY_PACKED");
        Schema icebergSchema = new Schema(Types.NestedField.required(1, "c1", Types.IntegerType.get()));

        CloudConfiguration cc = CloudConfigurationFactory.buildCloudConfigurationForStorage(new HashMap<>());

        new Expectations() {
            {
                // iceberg table / native table basic
                icebergTable.getNativeTable();
                result = nativeTable;

                icebergTable.getCatalogName();
                result = "catA";

                icebergTable.getId();
                result = 101L;

                icebergTable.getUUID();
                result = "uuidA";

                nativeTable.location();
                result = "s3://bucket/a";

                nativeTable.properties();
                result = nativeProps;

                nativeTable.schema();
                result = icebergSchema;
                minTimes = 0;

                nativeTable.io();
                result = fileIO;

                fileIO.properties();
                result = new HashMap<String, String>();

                // Global state and connector metadata fallback path
                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;

                globalStateMgr.getConnectorMgr();
                result = connectorMgr;

                connectorMgr.getConnector("catA");
                result = connector;

                connector.getMetadata().getCloudConfiguration();
                result = cc;

                // session variable should not be used for compression in this case, but stub anyway
                sessionVariable.getConnectorSinkCompressionCodec();
                result = "gzip";

                sessionVariable.getConnectorSinkTargetMaxFileSize();
                result = 0L;
            }
        };

        TupleDescriptor desc = new TupleDescriptor(new TupleId(0));
        IcebergTableSink sink = new IcebergTableSink(icebergTable, desc, false, sessionVariable, null);
        TDataSink t = sink.toThrift();
        // compression_type should map "zstd" -> TCompressionType.ZSTD
        Assertions.assertEquals(TCompressionType.ZSTD, t.getIceberg_table_sink().getCompression_type());
        Assertions.assertEquals(65536, t.getIceberg_table_sink().getParquet_page_size_bytes());
        Assertions.assertEquals(131072, t.getIceberg_table_sink().getParquet_dict_size_bytes());
        Assertions.assertEquals(1048576, t.getIceberg_table_sink().getParquet_row_group_size_bytes());
        Assertions.assertEquals(9, t.getIceberg_table_sink().getParquet_compression_level());
        Assertions.assertEquals("v2", t.getIceberg_table_sink().getParquet_data_page_version());
        Assertions.assertEquals(1000, t.getIceberg_table_sink().getParquet_page_row_limit());
        Assertions.assertFalse(t.getIceberg_table_sink().isSetParquet_column_compression_codec());
        Assertions.assertFalse(t.getIceberg_table_sink().isSetParquet_column_compression_level());
        Assertions.assertEquals(false, t.getIceberg_table_sink().getParquet_column_dict_encoding_enabled().get("c1"));
        Assertions.assertEquals("DELTA_BINARY_PACKED", t.getIceberg_table_sink().getParquet_column_encoding().get("c1"));
    }

    @Test
    public void testCompressionFromSessionVariableFallback(@Mocked GlobalStateMgr globalStateMgr,
                                                           @Mocked ConnectorMgr connectorMgr, @Mocked CatalogConnector connector,
                                                           @Mocked IcebergTable icebergTable, @Mocked Table nativeTable,
                                                           @Mocked FileIO fileIO, @Mocked SessionVariable sessionVariable) {
        // nativeTable.properties does NOT contain parquet compression -> should fallback to sessionVariable
        Map<String, String> nativeProps = Maps.newHashMap(); // empty

        CloudConfiguration cc = CloudConfigurationFactory.buildCloudConfigurationForStorage(new HashMap<>());

        new Expectations() {
            {
                icebergTable.getNativeTable();
                result = nativeTable;

                icebergTable.getCatalogName();
                result = "catB";

                icebergTable.getId();
                result = 102L;

                icebergTable.getUUID();
                result = "uuidB";

                nativeTable.location();
                result = "s3://bucket/b";

                nativeTable.properties();
                result = nativeProps;

                nativeTable.io();
                result = fileIO;

                fileIO.properties();
                result = new HashMap<String, String>();

                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;

                globalStateMgr.getConnectorMgr();
                result = connectorMgr;

                connectorMgr.getConnector("catB");
                result = connector;

                connector.getMetadata().getCloudConfiguration();
                result = cc;

                // session variable provides fallback compression codec
                sessionVariable.getConnectorSinkCompressionCodec();
                result = "gzip";
                sessionVariable.getConnectorSinkTargetMaxFileSize();
                result = 0L;
            }
        };

        TupleDescriptor desc = new TupleDescriptor(new TupleId(0));
        IcebergTableSink sink = new IcebergTableSink(icebergTable, desc, false, sessionVariable, null);
        TDataSink t = sink.toThrift();
        // fallback "gzip" -> TCompressionType.GZIP
        Assertions.assertEquals(TCompressionType.GZIP, t.getIceberg_table_sink().getCompression_type());
        Assertions.assertFalse(t.getIceberg_table_sink().isSetParquet_page_size_bytes());
        Assertions.assertFalse(t.getIceberg_table_sink().isSetParquet_dict_size_bytes());
        Assertions.assertFalse(t.getIceberg_table_sink().isSetParquet_row_group_size_bytes());
        Assertions.assertFalse(t.getIceberg_table_sink().isSetParquet_compression_level());
        Assertions.assertFalse(t.getIceberg_table_sink().isSetParquet_data_page_version());
        Assertions.assertFalse(t.getIceberg_table_sink().isSetParquet_page_row_limit());
        Assertions.assertFalse(t.getIceberg_table_sink().isSetParquet_column_compression_codec());
        Assertions.assertFalse(t.getIceberg_table_sink().isSetParquet_column_compression_level());
        Assertions.assertFalse(t.getIceberg_table_sink().isSetParquet_column_dict_encoding_enabled());
        Assertions.assertFalse(t.getIceberg_table_sink().isSetParquet_column_encoding());
    }

    @Test
    public void testRowDeltaSinkSerializesParquetColumnEncoding(@Mocked GlobalStateMgr globalStateMgr,
                                                                @Mocked ConnectorMgr connectorMgr,
                                                                @Mocked CatalogConnector connector,
                                                                @Mocked IcebergTable icebergTable,
                                                                @Mocked Table nativeTable, @Mocked FileIO fileIO,
                                                                @Mocked SessionVariable sessionVariable) {
        Map<String, String> nativeProps = Maps.newHashMap();
        nativeProps.put("write.parquet.dict-encoding-enabled.column.c1", "true");
        nativeProps.put("write.parquet.encoding.column.c1", "DELTA_BINARY_PACKED");
        Schema icebergSchema = new Schema(Types.NestedField.required(1, "c1", Types.IntegerType.get()));
        CloudConfiguration cc = CloudConfigurationFactory.buildCloudConfigurationForStorage(new HashMap<>());

        new Expectations() {
            {
                icebergTable.getNativeTable();
                result = nativeTable;

                icebergTable.getCatalogName();
                result = "catRowDelta";

                icebergTable.getId();
                result = 103L;

                icebergTable.getUUID();
                result = "uuidRowDelta";

                nativeTable.location();
                result = "s3://bucket/row-delta";

                nativeTable.properties();
                result = nativeProps;

                nativeTable.schema();
                result = icebergSchema;
                minTimes = 0;

                nativeTable.io();
                result = fileIO;

                fileIO.properties();
                result = new HashMap<String, String>();

                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;

                globalStateMgr.getConnectorMgr();
                result = connectorMgr;

                connectorMgr.getConnector("catRowDelta");
                result = connector;

                connector.getMetadata().getCloudConfiguration();
                result = cc;

                sessionVariable.getConnectorSinkCompressionCodec();
                result = "gzip";

                sessionVariable.getConnectorSinkTargetMaxFileSize();
                result = 0L;
            }
        };

        TupleDescriptor desc = new TupleDescriptor(new TupleId(0));
        Column fileColumn = new Column(IcebergTable.FILE_PATH, VarcharType.VARCHAR);
        SlotDescriptor fileSlot = new SlotDescriptor(new SlotId(0), desc);
        fileSlot.setColumn(fileColumn);
        desc.addSlot(fileSlot);
        Column posColumn = new Column(IcebergTable.ROW_POSITION, IntegerType.BIGINT);
        SlotDescriptor posSlot = new SlotDescriptor(new SlotId(1), desc);
        posSlot.setColumn(posColumn);
        desc.addSlot(posSlot);

        IcebergRowDeltaSink sink = new IcebergRowDeltaSink(icebergTable, desc, sessionVariable,
                TIcebergWriteMode.ROW_DELTA_UPDATE);
        sink.init();
        TDataSink t = sink.toThrift();
        Assertions.assertEquals(false, t.getIceberg_table_sink().getParquet_column_dict_encoding_enabled().get("c1"));
        Assertions.assertEquals("DELTA_BINARY_PACKED", t.getIceberg_table_sink().getParquet_column_encoding().get("c1"));
    }

    @Test
    public void testParquetDataPageVersionValidation() {
        Assertions.assertEquals("v2", IcebergUtil.getParquetDataPageVersion(
                Map.of("write.parquet.page-version", "V2")));
        Assertions.assertEquals("v1", IcebergUtil.getParquetDataPageVersion(
                Map.of("write.parquet.page-version", "v1")));
        Assertions.assertNull(IcebergUtil.getParquetDataPageVersion(Map.of()));
        Assertions.assertThrows(IllegalArgumentException.class, () -> IcebergUtil.getParquetDataPageVersion(
                Map.of("write.parquet.page-version", "2.6")));
    }

    @Test
    public void testParquetColumnDictEncodingValidation() {
        Assertions.assertEquals(Map.of("c1", false), IcebergUtil.getParquetColumnDictEncodingEnabled(
                Map.of("write.parquet.dict-encoding-enabled.column.c1", "false")));
        Assertions.assertEquals(Map.of("c1", true), IcebergUtil.getParquetColumnDictEncodingEnabled(
                Map.of("write.parquet.dict-encoding-enabled.column.c1", "TRUE")));
        Assertions.assertNull(IcebergUtil.getParquetColumnDictEncodingEnabled(Map.of()));
        Assertions.assertThrows(IllegalArgumentException.class, () -> IcebergUtil.getParquetColumnDictEncodingEnabled(
                Map.of("write.parquet.dict-encoding-enabled.column.c1", "maybe")));
    }

    @Test
    public void testParquetColumnEncodingValidation() {
        Assertions.assertEquals(Map.of("c1", "DELTA_BINARY_PACKED"), IcebergUtil.getParquetColumnEncoding(
                Map.of("write.parquet.encoding.column.c1", "delta_binary_packed")));
        Assertions.assertNull(IcebergUtil.getParquetColumnEncoding(Map.of()));
        Assertions.assertThrows(IllegalArgumentException.class, () -> IcebergUtil.getParquetColumnEncoding(
                Map.of("write.parquet.encoding.column.c1", "RLE")));

        Map<String, String> encoding = IcebergUtil.getParquetColumnEncoding(
                Map.of("write.parquet.encoding.column.c1", "DELTA_BINARY_PACKED"));
        Assertions.assertEquals(Map.of("c1", false),
                IcebergUtil.mergeParquetColumnDictEncodingEnabled(Map.of("c1", true), encoding));
        Assertions.assertEquals(Map.of("c1", false),
                IcebergUtil.mergeParquetColumnDictEncodingEnabled(null, encoding));

        Schema schema = new Schema(Types.NestedField.required(1, "c1", Types.IntegerType.get()),
                Types.NestedField.required(2, "name", Types.StringType.get()));
        Assertions.assertEquals(Map.of("c1", "DELTA_BINARY_PACKED"), IcebergUtil.getParquetColumnEncoding(
                Map.of("write.parquet.encoding.column.c1", "DELTA_BINARY_PACKED"), schema));
        Assertions.assertThrows(IllegalArgumentException.class, () -> IcebergUtil.getParquetColumnEncoding(
                Map.of("write.parquet.encoding.column.name", "DELTA_BINARY_PACKED"), schema));
        Assertions.assertThrows(IllegalArgumentException.class, () -> IcebergUtil.getParquetColumnEncoding(
                Map.of("write.parquet.encoding.column.missing", "PLAIN"), schema));
        Assertions.assertThrows(IllegalArgumentException.class, () -> IcebergUtil.getParquetColumnDictEncodingEnabled(
                Map.of("write.parquet.dict-encoding-enabled.column.missing", "false"), schema));

        Schema decimalSchema = new Schema(Types.NestedField.required(1, "d32", Types.DecimalType.of(9, 2)),
                Types.NestedField.required(2, "d64", Types.DecimalType.of(18, 5)),
                Types.NestedField.required(3, "d128", Types.DecimalType.of(38, 5)));
        Assertions.assertEquals(Map.of("d32", "DELTA_BINARY_PACKED"), IcebergUtil.getParquetColumnEncoding(
                Map.of("write.parquet.encoding.column.d32", "DELTA_BINARY_PACKED"), decimalSchema));
        Assertions.assertEquals(Map.of("d64", "DELTA_BINARY_PACKED"), IcebergUtil.getParquetColumnEncoding(
                Map.of("write.parquet.encoding.column.d64", "DELTA_BINARY_PACKED"), decimalSchema));
        IllegalArgumentException wideDecimal = Assertions.assertThrows(IllegalArgumentException.class,
                () -> IcebergUtil.getParquetColumnEncoding(
                        Map.of("write.parquet.encoding.column.d128", "DELTA_BINARY_PACKED"), decimalSchema));
        Assertions.assertTrue(wideDecimal.getMessage().contains("d128"), wideDecimal.getMessage());

        Schema nestedSchema = new Schema(Types.NestedField.required(1, "items",
                Types.ListType.ofRequired(2, Types.IntegerType.get())));
        Assertions.assertEquals(Map.of("items.list.element", "DELTA_BINARY_PACKED"),
                IcebergUtil.getParquetColumnEncoding(
                        Map.of("write.parquet.encoding.column.items.element", "DELTA_BINARY_PACKED"), nestedSchema));
        Assertions.assertEquals(Map.of("items.list.element", false),
                IcebergUtil.getParquetColumnDictEncodingEnabled(
                        Map.of("write.parquet.dict-encoding-enabled.column.items.element", "false"), nestedSchema));

        Assertions.assertTrue(IcebergUtil.hasParquetColumnEncodingProperties(
                Map.of("write.parquet.encoding.column.c1", "PLAIN")));
        Assertions.assertTrue(IcebergUtil.hasParquetColumnEncodingProperties(
                Map.of("write.parquet.dict-encoding-enabled.column.c1", "false")));
        Assertions.assertFalse(IcebergUtil.hasParquetColumnEncodingProperties(Map.of()));
        Assertions.assertFalse(IcebergUtil.hasParquetColumnEncodingProperties(null));
    }

    @Test
    public void testParquetPageRowLimitValidation() {
        Assertions.assertEquals(20000, IcebergUtil.getParquetPageRowLimit(
                Map.of("write.parquet.page-row-limit", "20000")));
        Assertions.assertNull(IcebergUtil.getParquetPageRowLimit(Map.of()));
        Assertions.assertThrows(IllegalArgumentException.class, () -> IcebergUtil.getParquetPageRowLimit(
                Map.of("write.parquet.page-row-limit", "0")));
        Assertions.assertThrows(IllegalArgumentException.class, () -> IcebergUtil.getParquetPageRowLimit(
                Map.of("write.parquet.page-row-limit", "-1")));
        Assertions.assertThrows(IllegalArgumentException.class, () -> IcebergUtil.getParquetPageRowLimit(
                Map.of("write.parquet.page-row-limit", "2147483648")));
        Assertions.assertThrows(IllegalArgumentException.class, () -> IcebergUtil.getParquetPageRowLimit(
                Map.of("write.parquet.page-row-limit", "abc")));
    }

    @Test
    public void testRowDeltaSinkParquetPageRowLimit(@Mocked GlobalStateMgr globalStateMgr,
                                                    @Mocked ConnectorMgr connectorMgr,
                                                    @Mocked CatalogConnector connector,
                                                    @Mocked IcebergTable icebergTable,
                                                    @Mocked Table nativeTable, @Mocked FileIO fileIO,
                                                    @Mocked SessionVariable sessionVariable) {
        Map<String, String> nativeProps = Maps.newHashMap();
        nativeProps.put(PARQUET_COMPRESSION, "zstd");
        nativeProps.put("write.parquet.page-row-limit", "1000");

        CloudConfiguration cc = CloudConfigurationFactory.buildCloudConfigurationForStorage(new HashMap<>());

        new Expectations() {
            {
                icebergTable.getNativeTable();
                result = nativeTable;

                icebergTable.getCatalogName();
                result = "catRowDelta";

                icebergTable.getId();
                result = 103L;

                icebergTable.getUUID();
                result = "uuidRowDelta";

                nativeTable.location();
                result = "s3://bucket/row-delta";

                nativeTable.properties();
                result = nativeProps;

                nativeTable.spec();
                result = PartitionSpec.unpartitioned();

                nativeTable.io();
                result = fileIO;

                fileIO.properties();
                result = new HashMap<String, String>();

                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;

                globalStateMgr.getConnectorMgr();
                result = connectorMgr;

                connectorMgr.getConnector("catRowDelta");
                result = connector;

                connector.getMetadata().getCloudConfiguration();
                result = cc;

                sessionVariable.getConnectorSinkCompressionCodec();
                result = "gzip";

                sessionVariable.getConnectorSinkTargetMaxFileSize();
                result = 0L;
            }
        };

        TupleDescriptor desc = new TupleDescriptor(new TupleId(0));
        SlotDescriptor fileSlot = new SlotDescriptor(new SlotId(0), desc);
        fileSlot.setColumn(new Column(IcebergTable.FILE_PATH, VarcharType.VARCHAR));
        fileSlot.setType(VarcharType.VARCHAR);
        desc.addSlot(fileSlot);
        SlotDescriptor posSlot = new SlotDescriptor(new SlotId(1), desc);
        posSlot.setColumn(new Column(IcebergTable.ROW_POSITION, IntegerType.BIGINT));
        posSlot.setType(IntegerType.BIGINT);
        desc.addSlot(posSlot);

        IcebergRowDeltaSink sink = new IcebergRowDeltaSink(icebergTable, desc, sessionVariable,
                TIcebergWriteMode.ROW_DELTA_UPDATE);
        sink.init();
        TDataSink t = sink.toThrift();
        Assertions.assertEquals(1000, t.getIceberg_table_sink().getParquet_page_row_limit());
    }

    /**
     * Minimal non-plaintext EncryptionManager. StandardEncryptionManager needs a KMS client, and none
     * of these tests reach a KMS -- initEncryption only asks "is this the plaintext manager?", so any
     * other implementation exercises the encrypted branch.
     */
    private static class StubEncryptionManager implements EncryptionManager {
        @Override
        public InputFile decrypt(EncryptedInputFile encrypted) {
            throw new UnsupportedOperationException("not reached: FE never decrypts on the write path");
        }

        @Override
        public EncryptedOutputFile encrypt(OutputFile rawOutput) {
            throw new UnsupportedOperationException("not reached: BE does the encrypting");
        }
    }

    private TIcebergTableSink encryptedSinkThrift(Map<String, String> nativeProps,
                                                 EncryptionManager encryptionManager,
                                                 GlobalStateMgr globalStateMgr, ConnectorMgr connectorMgr,
                                                 CatalogConnector connector, IcebergTable icebergTable,
                                                 Table nativeTable, FileIO fileIO,
                                                 SessionVariable sessionVariable) {
        CloudConfiguration cc = CloudConfigurationFactory.buildCloudConfigurationForStorage(new HashMap<>());
        new Expectations() {
            {
                icebergTable.getNativeTable();
                result = nativeTable;
                icebergTable.getCatalogName();
                result = "catEnc";
                icebergTable.getId();
                result = 200L;
                icebergTable.getUUID();
                result = "uuidEnc";

                nativeTable.location();
                result = "s3://bucket/enc";
                nativeTable.properties();
                result = nativeProps;
                nativeTable.io();
                result = fileIO;
                nativeTable.encryption();
                result = encryptionManager;

                fileIO.properties();
                result = new HashMap<String, String>();

                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;
                globalStateMgr.getConnectorMgr();
                result = connectorMgr;
                connectorMgr.getConnector("catEnc");
                result = connector;
                connector.getMetadata().getCloudConfiguration();
                result = cc;

                sessionVariable.getConnectorSinkCompressionCodec();
                result = "gzip";
                sessionVariable.getConnectorSinkTargetMaxFileSize();
                result = 0L;
            }
        };

        TupleDescriptor desc = new TupleDescriptor(new TupleId(0));
        return new IcebergTableSink(icebergTable, desc, false, sessionVariable, null)
                .toThrift().getIceberg_table_sink();
    }

    @Test
    public void testEncryptionSignalCarriesTableDekLengthAndNoKeyMaterial(
            @Mocked GlobalStateMgr globalStateMgr, @Mocked ConnectorMgr connectorMgr,
            @Mocked CatalogConnector connector, @Mocked IcebergTable icebergTable, @Mocked Table nativeTable,
            @Mocked FileIO fileIO, @Mocked SessionVariable sessionVariable) {
        Map<String, String> props = Maps.newHashMap();
        props.put(TableProperties.ENCRYPTION_TABLE_KEY, "my-kms-key");
        props.put(TableProperties.ENCRYPTION_DEK_LENGTH, "32");

        TIcebergTableSink sink = encryptedSinkThrift(props, new StubEncryptionManager(), globalStateMgr,
                connectorMgr, connector, icebergTable, nativeTable, fileIO, sessionVariable);

        Assertions.assertTrue(sink.isSetParquet_encryption_info(), "an encrypted table must signal encryption to BE");
        TParquetEncryptionInfo enc = sink.getParquet_encryption_info();
        Assertions.assertEquals(32, enc.getDek_length(), "the table's encryption.data-key-length must reach BE");
        Assertions.assertEquals("AES_GCM_V1", enc.getEncryption_algorithm());
        // The whole point of the write protocol: FE says how long a key to make and never sends one.
        // Key material on this leg would mean the DEK was generated somewhere it should not have been.
        Assertions.assertFalse(enc.isSetFile_dek(), "FE must never send key material on the write path");
        Assertions.assertFalse(enc.isSetAad_prefix(), "FE must not send an AAD prefix on the write path");
    }

    @Test
    public void testEncryptionSignalDefaultsDekLengthWhenPropertyAbsent(
            @Mocked GlobalStateMgr globalStateMgr, @Mocked ConnectorMgr connectorMgr,
            @Mocked CatalogConnector connector, @Mocked IcebergTable icebergTable, @Mocked Table nativeTable,
            @Mocked FileIO fileIO, @Mocked SessionVariable sessionVariable) {
        // No encryption.data-key-length on the table. FE is the only side that can see the table, so
        // FE is the only side that may default it -- and it defaults to Iceberg's own value, so the
        // file matches what another Iceberg engine would have written.
        Map<String, String> props = Maps.newHashMap();
        props.put(TableProperties.ENCRYPTION_TABLE_KEY, "my-kms-key");

        TIcebergTableSink sink = encryptedSinkThrift(props, new StubEncryptionManager(), globalStateMgr,
                connectorMgr, connector, icebergTable, nativeTable, fileIO, sessionVariable);

        Assertions.assertTrue(sink.isSetParquet_encryption_info());
        Assertions.assertEquals(TableProperties.ENCRYPTION_DEK_LENGTH_DEFAULT,
                sink.getParquet_encryption_info().getDek_length());
        // Guards the case that used to let BE silently pick a length for itself.
        Assertions.assertTrue(sink.getParquet_encryption_info().isSetDek_length(),
                "dek_length must always be populated when encryption is on");
    }

    @Test
    public void testPlaintextTableSendsNoEncryptionInfo(
            @Mocked GlobalStateMgr globalStateMgr, @Mocked ConnectorMgr connectorMgr,
            @Mocked CatalogConnector connector, @Mocked IcebergTable icebergTable, @Mocked Table nativeTable,
            @Mocked FileIO fileIO, @Mocked SessionVariable sessionVariable) {
        // An unencrypted table must stay unencrypted: a stray signal here would encrypt a table whose
        // readers have no key for it. The key-length property is present on purpose -- it must not be
        // what decides.
        Map<String, String> props = Maps.newHashMap();
        props.put(TableProperties.ENCRYPTION_DEK_LENGTH, "32");

        TIcebergTableSink sink = encryptedSinkThrift(props, PlaintextEncryptionManager.instance(), globalStateMgr,
                connectorMgr, connector, icebergTable, nativeTable, fileIO, sessionVariable);

        Assertions.assertFalse(sink.isSetParquet_encryption_info(),
                "a plaintext table must not signal encryption even when it carries a key-length property");
    }

    @Test
    public void testUnparseableDekLengthFailsRatherThanFallingBackToTheDefault(
            @Mocked GlobalStateMgr globalStateMgr, @Mocked ConnectorMgr connectorMgr,
            @Mocked CatalogConnector connector, @Mocked IcebergTable icebergTable, @Mocked Table nativeTable,
            @Mocked FileIO fileIO, @Mocked SessionVariable sessionVariable) {
        // PropertyUtil.propertyAsInt falls back to the default only when the property is ABSENT; a
        // present-but-unparseable value throws. That is the safe direction: silently reading
        // "thirty-two" as 16 would write a weaker key than the table asked for. It does not trim
        // either, so " 32 " throws too -- matching Iceberg, which rejects the same configuration.
        Map<String, String> props = Maps.newHashMap();
        props.put(TableProperties.ENCRYPTION_TABLE_KEY, "my-kms-key");
        props.put(TableProperties.ENCRYPTION_DEK_LENGTH, "thirty-two");

        Assertions.assertThrows(NumberFormatException.class,
                () -> encryptedSinkThrift(props, new StubEncryptionManager(), globalStateMgr, connectorMgr,
                        connector, icebergTable, nativeTable, fileIO, sessionVariable));
    }

    @Test
    public void testTableWithoutAKeyIdSendsNoEncryptionInfoWhateverTheManagerIs(
            @Mocked GlobalStateMgr globalStateMgr, @Mocked ConnectorMgr connectorMgr,
            @Mocked CatalogConnector connector, @Mocked IcebergTable icebergTable, @Mocked Table nativeTable,
            @Mocked FileIO fileIO, @Mocked SessionVariable sessionVariable) {
        // encryption.key-id is what makes a table encrypted, and it is what the commit path reads:
        // IcebergMetadata.encryptionKeyMetadata builds key_metadata only when the property is present.
        // Keying this signal off the manager's type instead would tell the BE to encrypt a table whose
        // commit records no key, leaving files nothing can ever decrypt. A key-length property with no
        // key-id must not be enough to turn encryption on.
        Map<String, String> props = Maps.newHashMap();
        props.put(TableProperties.ENCRYPTION_DEK_LENGTH, "32");

        TIcebergTableSink sink = encryptedSinkThrift(props, new StubEncryptionManager(), globalStateMgr,
                connectorMgr, connector, icebergTable, nativeTable, fileIO, sessionVariable);

        Assertions.assertFalse(sink.isSetParquet_encryption_info(),
                "a table that does not declare encryption.key-id must never be signalled as encrypted");
    }

    @Test
    public void testInvalidParquetWriterSizes() {
        Map<String, String> invalidPageSizeProperties = Map.of(PARQUET_PAGE_SIZE_BYTES, "0");
        Map<String, String> invalidDictSizeProperties = Map.of(PARQUET_DICT_SIZE_BYTES, "2147483648");
        Assertions.assertThrows(IllegalArgumentException.class, () ->
                com.starrocks.connector.iceberg.IcebergUtil.getPositiveIntProperty(
                        invalidPageSizeProperties, PARQUET_PAGE_SIZE_BYTES));
        Assertions.assertThrows(IllegalArgumentException.class, () ->
                com.starrocks.connector.iceberg.IcebergUtil.getPositiveIntProperty(
                        invalidDictSizeProperties, PARQUET_DICT_SIZE_BYTES));
    }

    @Test
    public void testCompressionLevelValidation() {
        Assertions.assertEquals(5,
                com.starrocks.connector.iceberg.IcebergUtil.getParquetCompressionLevel(
                        Map.of(PARQUET_COMPRESSION_LEVEL, "5"), "gzip"));
        Assertions.assertThrows(IllegalArgumentException.class, () ->
                com.starrocks.connector.iceberg.IcebergUtil.getParquetCompressionLevel(
                        Map.of(PARQUET_COMPRESSION_LEVEL, "not-a-level"), "zstd"));
        Assertions.assertThrows(IllegalArgumentException.class, () ->
                com.starrocks.connector.iceberg.IcebergUtil.getParquetCompressionLevel(
                        Map.of(PARQUET_COMPRESSION_LEVEL, "23"), "zstd"));
        Assertions.assertThrows(IllegalArgumentException.class, () ->
                com.starrocks.connector.iceberg.IcebergUtil.getParquetCompressionLevel(
                        Map.of(PARQUET_COMPRESSION_LEVEL, "5"), "snappy"));
    }

    @Test
    public void testColumnCompressionCodecSerializesOnThrift(@Mocked GlobalStateMgr globalStateMgr,
                                                            @Mocked ConnectorMgr connectorMgr,
                                                            @Mocked CatalogConnector connector,
                                                            @Mocked IcebergTable icebergTable,
                                                            @Mocked Table nativeTable, @Mocked FileIO fileIO,
                                                            @Mocked SessionVariable sessionVariable) {
        Map<String, String> nativeProps = Maps.newHashMap();
        nativeProps.put(PARQUET_COMPRESSION, "zstd");
        nativeProps.put(PARQUET_COLUMN_COMPRESSION_CODEC_PREFIX + "c1", "snappy");
        Schema schema = new Schema(Types.NestedField.required(1, "c1", Types.IntegerType.get()));

        CloudConfiguration cc = CloudConfigurationFactory.buildCloudConfigurationForStorage(new HashMap<>());
        new Expectations() {
            {
                icebergTable.getNativeTable();
                result = nativeTable;
                icebergTable.getCatalogName();
                result = "catCol";
                icebergTable.getId();
                result = 103L;
                icebergTable.getUUID();
                result = "uuidCol";
                nativeTable.location();
                result = "s3://bucket/col";
                nativeTable.properties();
                result = nativeProps;
                nativeTable.schema();
                result = schema;
                nativeTable.io();
                result = fileIO;
                fileIO.properties();
                result = new HashMap<String, String>();
                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;
                globalStateMgr.getConnectorMgr();
                result = connectorMgr;
                connectorMgr.getConnector("catCol");
                result = connector;
                connector.getMetadata().getCloudConfiguration();
                result = cc;
                sessionVariable.getConnectorSinkCompressionCodec();
                result = "gzip";
                sessionVariable.getConnectorSinkTargetMaxFileSize();
                result = 0L;
            }
        };

        TIcebergTableSink sink = new IcebergTableSink(icebergTable, new TupleDescriptor(new TupleId(0)), false,
                sessionVariable, null).toThrift().getIceberg_table_sink();
        Assertions.assertEquals(TCompressionType.ZSTD, sink.getCompression_type());
        Assertions.assertEquals(TCompressionType.SNAPPY, sink.getParquet_column_compression_codec().get("c1"));
        Assertions.assertFalse(sink.isSetParquet_column_compression_level()
                && sink.getParquet_column_compression_level().containsKey("c1"));
    }

    @Test
    public void testRowDeltaColumnCompressionCodecSerializesOnThrift(@Mocked GlobalStateMgr globalStateMgr,
                                                                    @Mocked ConnectorMgr connectorMgr,
                                                                    @Mocked CatalogConnector connector,
                                                                    @Mocked IcebergTable icebergTable,
                                                                    @Mocked Table nativeTable, @Mocked FileIO fileIO,
                                                                    @Mocked SessionVariable sessionVariable) {
        Map<String, String> nativeProps = Maps.newHashMap();
        nativeProps.put(PARQUET_COMPRESSION, "zstd");
        nativeProps.put(PARQUET_COLUMN_COMPRESSION_CODEC_PREFIX + "c1", "gzip");
        nativeProps.put(PARQUET_COLUMN_COMPRESSION_LEVEL_PREFIX + "c1", "3");
        Schema schema = new Schema(Types.NestedField.required(1, "c1", Types.IntegerType.get()));

        CloudConfiguration cc = CloudConfigurationFactory.buildCloudConfigurationForStorage(new HashMap<>());
        new Expectations() {
            {
                icebergTable.getNativeTable();
                result = nativeTable;
                icebergTable.getCatalogName();
                result = "catRowDelta";
                icebergTable.getId();
                result = 104L;
                icebergTable.getUUID();
                result = "uuidRowDelta";
                nativeTable.location();
                result = "s3://bucket/rowdelta";
                nativeTable.properties();
                result = nativeProps;
                nativeTable.schema();
                result = schema;
                nativeTable.io();
                result = fileIO;
                fileIO.properties();
                result = new HashMap<String, String>();
                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;
                globalStateMgr.getConnectorMgr();
                result = connectorMgr;
                connectorMgr.getConnector("catRowDelta");
                result = connector;
                connector.getMetadata().getCloudConfiguration();
                result = cc;
                sessionVariable.getConnectorSinkCompressionCodec();
                result = "gzip";
                sessionVariable.getConnectorSinkTargetMaxFileSize();
                result = 0L;
            }
        };

        TupleDescriptor desc = new TupleDescriptor(new TupleId(0));
        SlotDescriptor fileSlot = new SlotDescriptor(new SlotId(0), desc);
        fileSlot.setColumn(new Column(IcebergTable.FILE_PATH, VarcharType.VARCHAR));
        desc.addSlot(fileSlot);
        SlotDescriptor posSlot = new SlotDescriptor(new SlotId(1), desc);
        posSlot.setColumn(new Column(IcebergTable.ROW_POSITION, IntegerType.BIGINT));
        desc.addSlot(posSlot);

        IcebergRowDeltaSink rowDeltaSink = new IcebergRowDeltaSink(icebergTable, desc, sessionVariable,
                TIcebergWriteMode.ROW_DELTA_UPDATE);
        rowDeltaSink.init();
        TIcebergTableSink sink = rowDeltaSink.toThrift().getIceberg_table_sink();
        Assertions.assertEquals(TCompressionType.ZSTD, sink.getCompression_type());
        Assertions.assertEquals(TCompressionType.GZIP, sink.getParquet_column_compression_codec().get("c1"));
        Assertions.assertEquals(3, sink.getParquet_column_compression_level().get("c1"));
    }

    @Test
    public void testColumnCompressionFallbackAndValidation() {
        Assertions.assertFalse(IcebergUtil.hasParquetColumnCompressionProperties(Map.of()));
        Assertions.assertFalse(IcebergUtil.hasParquetColumnCompressionProperties(Map.of(PARQUET_COMPRESSION, "zstd")));
        Assertions.assertTrue(IcebergUtil.hasParquetColumnCompressionProperties(
                Map.of(PARQUET_COLUMN_COMPRESSION_CODEC_PREFIX + "c1", "snappy")));
        Assertions.assertTrue(IcebergUtil.hasParquetColumnCompressionProperties(
                Map.of(PARQUET_COLUMN_COMPRESSION_LEVEL_PREFIX + "c1", "3")));

        Assertions.assertTrue(IcebergUtil.getParquetColumnCompressionCodecs(Map.of()).isEmpty());
        Assertions.assertTrue(IcebergUtil.getParquetColumnCompressionLevels(Map.of(), "zstd", 9).isEmpty());

        Map<String, TCompressionType> codecs = IcebergUtil.getParquetColumnCompressionCodecs(
                Map.of(PARQUET_COLUMN_COMPRESSION_CODEC_PREFIX + "c1", "snappy"));
        Assertions.assertEquals(TCompressionType.SNAPPY, codecs.get("c1"));

        Map<String, Integer> snappyLevels = IcebergUtil.getParquetColumnCompressionLevels(
                Map.of(PARQUET_COMPRESSION, "zstd",
                        PARQUET_COMPRESSION_LEVEL, "9",
                        PARQUET_COLUMN_COMPRESSION_CODEC_PREFIX + "c1", "snappy"),
                "zstd", 9);
        Assertions.assertFalse(snappyLevels.containsKey("c1"));

        Map<String, Integer> sameCodecLevels = IcebergUtil.getParquetColumnCompressionLevels(
                Map.of(PARQUET_COMPRESSION, "zstd",
                        PARQUET_COMPRESSION_LEVEL, "9",
                        PARQUET_COLUMN_COMPRESSION_CODEC_PREFIX + "c1", "zstd"),
                "zstd", 9);
        Assertions.assertEquals(9, sameCodecLevels.get("c1"));

        Map<String, Integer> explicitLevels = IcebergUtil.getParquetColumnCompressionLevels(
                Map.of(PARQUET_COLUMN_COMPRESSION_LEVEL_PREFIX + "c1", "5"),
                "gzip", null);
        Assertions.assertEquals(5, explicitLevels.get("c1"));

        Schema schema = new Schema(Types.NestedField.required(1, "c1", Types.IntegerType.get()));
        Map<String, TCompressionType> known = IcebergUtil.getParquetColumnCompressionCodecs(
                Map.of(PARQUET_COLUMN_COMPRESSION_CODEC_PREFIX + "c1", "gzip",
                        PARQUET_COLUMN_COMPRESSION_CODEC_PREFIX + "missing", "snappy"),
                schema);
        Assertions.assertEquals(Map.of("c1", TCompressionType.GZIP), known);

        Schema nested = new Schema(
                Types.NestedField.required(1, "c1", Types.IntegerType.get()),
                Types.NestedField.required(2, "items", Types.ListType.ofRequired(3, Types.IntegerType.get())));
        Map<String, TCompressionType> nestedCodecs = IcebergUtil.getParquetColumnCompressionCodecs(
                Map.of(PARQUET_COLUMN_COMPRESSION_CODEC_PREFIX + "c1", "gzip",
                        PARQUET_COLUMN_COMPRESSION_CODEC_PREFIX + "items.element", "snappy"),
                nested);
        Assertions.assertEquals(TCompressionType.GZIP, nestedCodecs.get("c1"));
        Assertions.assertEquals(TCompressionType.SNAPPY, nestedCodecs.get("items.list.element"));
        Assertions.assertEquals("items.list.element",
                IcebergUtil.parquetPathForIcebergColumn(nested, "items.element"));
        Schema mapSchema = new Schema(Types.NestedField.required(1, "attrs",
                Types.MapType.ofRequired(2, 3, Types.StringType.get(), Types.IntegerType.get())));
        Assertions.assertEquals("attrs.key_value.value",
                IcebergUtil.parquetPathForIcebergColumn(mapSchema, "attrs.value"));
        Assertions.assertThrows(IllegalArgumentException.class, () -> IcebergUtil.getParquetColumnCompressionCodecs(
                Map.of(PARQUET_COLUMN_COMPRESSION_CODEC_PREFIX + "c1", "zlib")));

        Assertions.assertThrows(IllegalArgumentException.class, () -> IcebergUtil.getParquetColumnCompressionCodecs(
                Map.of(PARQUET_COLUMN_COMPRESSION_CODEC_PREFIX + "c1", "lz4raw")));
        Assertions.assertThrows(IllegalArgumentException.class, () -> IcebergUtil.getParquetColumnCompressionLevels(
                Map.of(PARQUET_COLUMN_COMPRESSION_LEVEL_PREFIX + "c1", "5"),
                "snappy", null));
        Assertions.assertThrows(IllegalArgumentException.class, () -> IcebergUtil.getParquetColumnCompressionLevels(
                Map.of(PARQUET_COLUMN_COMPRESSION_CODEC_PREFIX + "c1", "snappy",
                        PARQUET_COLUMN_COMPRESSION_LEVEL_PREFIX + "c1", "3"),
                "zstd", 9));
        Assertions.assertThrows(IllegalArgumentException.class, () -> IcebergUtil.getParquetColumnCompressionLevels(
                Map.of(PARQUET_COLUMN_COMPRESSION_LEVEL_PREFIX + "c1", "23"),
                "zstd", null));
    }
}
