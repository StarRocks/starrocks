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

package com.starrocks.planner;

import com.starrocks.catalog.PaimonTable;
import com.starrocks.catalog.TableOperation;
import com.starrocks.connector.ColumnTypeConverter;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.paimon.PaimonSinkExtra;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.thrift.TDataSink;
import com.starrocks.thrift.TDataSinkType;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.thrift.TPaimonDmlType;
import com.starrocks.thrift.TPaimonTableSink;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.fs.Path;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.starrocks.thrift.TPaimonOverwriteMode.APPEND;
import static com.starrocks.thrift.TPaimonOverwriteMode.FULL;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class PaimonTableSinkTest {
    @Test
    public void testFrozenWriterContractAndRedactedExplain() {
        FileStoreTable nativeTable = nativeTable(-1);
        PaimonTable table = table(nativeTable).copyForWrite();
        PaimonSinkExtra extra = PaimonSinkExtra.from(table, APPEND, Map.of("p", "2026-10-29"),
                "operation_1", "Asia/Shanghai");
        clearInvocations(nativeTable);
        GlobalStateMgr state = mock(GlobalStateMgr.class, RETURNS_DEEP_STUBS);
        when(state.getConnectorMgr().getConnector("paimon_write").getMetadata().getCloudConfiguration())
                .thenReturn(new CloudConfiguration());
        try (MockedStatic<GlobalStateMgr> globals = mockStatic(GlobalStateMgr.class)) {
            globals.when(GlobalStateMgr::getCurrentState).thenReturn(state);
            TupleDescriptor tuple = new TupleDescriptor(new TupleId(7));
            PaimonTableSink sink = new PaimonTableSink(table, tuple, extra);
            TDataSink thrift = sink.toThrift();
            Assertions.assertEquals(TDataSinkType.PAIMON_TABLE_SINK, thrift.getType());
            TPaimonTableSink writer = thrift.getPaimon_table_sink();
            Assertions.assertEquals(table.getId(), writer.getTarget_table_id());
            Assertions.assertEquals(7, writer.getTuple_id());
            Assertions.assertEquals(nativeTable.location().toString(), writer.getLocation());
            Assertions.assertEquals("native-identity", writer.getTable_identity());
            Assertions.assertEquals(17L, writer.getSchema_id());
            Assertions.assertEquals(PaimonSinkExtra.canonicalSchemaJson(nativeTable), writer.getSchema_json());
            Map<String, String> persistedOptions = new HashMap<>(nativeTable.schema().options());
            persistedOptions.remove("path");
            Assertions.assertEquals(nativeTable.schema().copy(persistedOptions), TableSchema.fromJson(writer.getSchema_json()));
            Assertions.assertTrue(nativeTable.schema().options().containsKey("path"));
            Assertions.assertFalse(writer.getOptions().containsKey("path"));
            Assertions.assertEquals(List.of("p", "id", "value"), writer.getColumn_names());
            Assertions.assertEquals(List.of("p"), writer.getPartition_columns());
            Assertions.assertEquals(extra.getBucketColumns(), writer.getBucket_columns());
            Assertions.assertEquals(List.of(), writer.getPrimary_key_columns());
            Assertions.assertEquals(-1, writer.getBucket_count());
            Assertions.assertEquals("starrocks-operation_1", writer.getCommit_user());
            Assertions.assertEquals("operation_1", writer.getOperation_id());
            Assertions.assertEquals(APPEND, writer.getWrite_mode());
            Assertions.assertEquals(TPaimonDmlType.INSERT, writer.getDml_type());
            Assertions.assertEquals("APPEND", writer.getOverwrite_mode());
            Assertions.assertEquals(Map.of("p", "2026-10-29"), writer.getStatic_partition());
            Assertions.assertEquals("Asia/Shanghai", writer.getTime_zone());
            Assertions.assertEquals(PaimonSinkExtra.WRITER_PROTOCOL_VERSION, writer.getWriter_protocol_version());
            Assertions.assertTrue(writer.isSetCloud_configuration());
            Assertions.assertFalse(writer.isSetBucket_routed());
            Assertions.assertSame(extra, sink.getPaimonSinkExtra());
            Assertions.assertSame(tuple, sink.getTupleDescriptor());
            Assertions.assertNull(sink.getExchNodeId());
            Assertions.assertNull(sink.getOutputPartition());
            Assertions.assertTrue(sink.canUsePipeLine());
            Assertions.assertFalse(sink.canUseRuntimeAdaptiveDop());

            writer.getOptions().put("secret.option", "changed");
            writer.getColumn_names().clear();
            writer.getStatic_partition().clear();
            TPaimonTableSink fresh = sink.getThriftTableSink();
            Assertions.assertEquals("do-not-explain", fresh.getOptions().get("secret.option"));
            Assertions.assertEquals(3, fresh.getColumn_namesSize());
            Assertions.assertEquals(Map.of("p", "2026-10-29"), fresh.getStatic_partition());
            String explain = sink.getExplainString("  ", TExplainLevel.NORMAL);
            Assertions.assertTrue(explain.contains("Paimon TABLE SINK"));
            Assertions.assertTrue(explain.contains("OVERWRITE MODE: APPEND"));
            Assertions.assertFalse(explain.contains("DML TYPE:"));
            Assertions.assertFalse(explain.contains("do-not-explain"));
            Assertions.assertFalse(explain.contains("secret.option"));
            Assertions.assertFalse(explain.contains("file:///"));
            verify(nativeTable, never()).uuid();
        }
    }

    @Test
    public void testFixedBucketsRequireInstalledRouting() {
        FileStoreTable nativeTable = nativeTable(4);
        PaimonTable table = table(nativeTable).copyForWrite();
        PaimonSinkExtra extra = PaimonSinkExtra.from(table, APPEND, Map.of(), "operation_2", "UTC");
        GlobalStateMgr state = mock(GlobalStateMgr.class, RETURNS_DEEP_STUBS);
        when(state.getConnectorMgr().getConnector("paimon_write").getMetadata().getCloudConfiguration())
                .thenReturn(new CloudConfiguration());
        try (MockedStatic<GlobalStateMgr> globals = mockStatic(GlobalStateMgr.class)) {
            globals.when(GlobalStateMgr::getCurrentState).thenReturn(state);
            PaimonTableSink sink = new PaimonTableSink(table, new TupleDescriptor(new TupleId(1)), extra);
            Assertions.assertThrows(IllegalStateException.class, sink::toThrift);
            Assertions.assertThrows(IllegalArgumentException.class, () -> sink.setBucketRouting(-1));
            sink.setBucketRouting(99);
            TPaimonTableSink writer = sink.toThrift().getPaimon_table_sink();
            Assertions.assertTrue(writer.isBucket_routed());
            Assertions.assertEquals(99, writer.getRouting_bucket_slot_id());
            Assertions.assertTrue(sink.getExplainString("", TExplainLevel.NORMAL).contains("BUCKET ROUTING: NATIVE"));
        }
    }

    @Test
    public void testReadIdentityIsLazyAndWriteTargetKeepsItsIdentity() {
        FileStoreTable nativeTable = nativeTable(-1);
        PaimonTable table = table(nativeTable);
        Assertions.assertTrue(table.supportInsert());
        Assertions.assertFalse(table.supportsUpdate());
        verify(nativeTable, never()).uuid();

        PaimonTable writeTarget = table.copyForWrite();
        Assertions.assertEquals("native-identity", writeTarget.getNativeWriteIdentity());
        verify(nativeTable).uuid();

        FileStoreTable refreshed = nativeTable(-1);
        when(refreshed.uuid()).thenReturn("refreshed-identity");
        table.setPaimonNativeTable(refreshed);
        verify(refreshed, never()).uuid();
        Assertions.assertSame(nativeTable, writeTarget.getNativeTable());
        Assertions.assertEquals("native-identity", writeTarget.getNativeWriteIdentity());
        Assertions.assertTrue(table.getUUID().contains("refreshed-identity"));
        Assertions.assertEquals("refreshed-identity", table.copyForWrite().getNativeWriteIdentity());
        verify(refreshed).uuid();
    }

    @Test
    public void testChangedSchemaCannotUseFrozenContract() {
        FileStoreTable nativeTable = nativeTable(-1);
        PaimonTable table = table(nativeTable).copyForWrite();
        PaimonSinkExtra extra = PaimonSinkExtra.from(table, APPEND, Map.of(), "operation_3", "UTC");
        TableSchema changed = TableSchema.create(18, Schema.newBuilder().column("other", DataTypes.INT()).build());
        when(nativeTable.schema()).thenReturn(changed);
        Assertions.assertThrows(StarRocksConnectorException.class,
                () -> new PaimonTableSink(table, new TupleDescriptor(new TupleId(1)), extra));
    }

    @Test
    public void testDeleteContractsAndExplainDmlType() {
        FileStoreTable appendOnly = nativeTable(-1);
        PaimonTable appendTable = table(appendOnly);
        Assertions.assertFalse(appendTable.supportsUpdate());
        PaimonTable appendTarget = appendTable.copyForWrite();
        Assertions.assertThrows(StarRocksConnectorException.class,
                () -> PaimonSinkExtra.from(appendTarget, APPEND, TPaimonDmlType.DELETE, Map.of(), "op_del", "UTC"));
        Assertions.assertThrows(StarRocksConnectorException.class,
                () -> PaimonSinkExtra.from(appendTarget, APPEND, TPaimonDmlType.UPDATE, Map.of(), "op_upd", "UTC"));

        FileStoreTable pkNative = pkNativeTable(4, Map.of());
        PaimonTable pkTable = table(pkNative);
        Assertions.assertTrue(pkTable.supportsUpdate());
        Assertions.assertTrue(pkTable.supportsOperation(TableOperation.DELETE));
        Assertions.assertTrue(pkTable.supportsOperation(TableOperation.UPDATE));
        PaimonTable pkTarget = pkTable.copyForWrite();
        for (TPaimonDmlType dmlType : List.of(TPaimonDmlType.DELETE, TPaimonDmlType.UPDATE)) {
            Assertions.assertThrows(StarRocksConnectorException.class,
                    () -> PaimonSinkExtra.from(pkTarget, FULL, dmlType, Map.of(), "op_full_" + dmlType, "UTC"));
            Assertions.assertThrows(StarRocksConnectorException.class,
                    () -> PaimonSinkExtra.from(pkTarget, APPEND, dmlType, Map.of("p", "2026-10-29"),
                            "op_static_" + dmlType, "UTC"));
        }

        FileStoreTable ignoreDeleteNative = pkNativeTable(4, Map.of("ignore-delete", "true"));
        PaimonTable ignoreDeleteTarget = table(ignoreDeleteNative).copyForWrite();
        Assertions.assertThrows(StarRocksConnectorException.class,
                () -> PaimonSinkExtra.from(ignoreDeleteTarget, APPEND, TPaimonDmlType.DELETE, Map.of(),
                        "op_ignore_del", "UTC"));
        Assertions.assertDoesNotThrow(() -> PaimonSinkExtra.from(ignoreDeleteTarget, APPEND, TPaimonDmlType.UPDATE,
                Map.of(), "op_ignore_del_upd", "UTC"));

        FileStoreTable dvNative = pkNativeTable(4, Map.of("deletion-vectors.enabled", "true"));
        PaimonTable dvTarget = table(dvNative).copyForWrite();
        Assertions.assertThrows(StarRocksConnectorException.class,
                () -> PaimonSinkExtra.from(dvTarget, APPEND, TPaimonDmlType.DELETE, Map.of(), "op_dv_del", "UTC"));
        Assertions.assertThrows(StarRocksConnectorException.class,
                () -> PaimonSinkExtra.from(dvTarget, APPEND, TPaimonDmlType.UPDATE, Map.of(), "op_dv_upd", "UTC"));

        GlobalStateMgr state = mock(GlobalStateMgr.class, RETURNS_DEEP_STUBS);
        when(state.getConnectorMgr().getConnector("paimon_write").getMetadata().getCloudConfiguration())
                .thenReturn(new CloudConfiguration());
        try (MockedStatic<GlobalStateMgr> globals = mockStatic(GlobalStateMgr.class)) {
            globals.when(GlobalStateMgr::getCurrentState).thenReturn(state);
            PaimonSinkExtra deleteExtra = PaimonSinkExtra.from(pkTarget, APPEND, TPaimonDmlType.DELETE, Map.of(),
                    "op_DELETE", "UTC");
            PaimonTableSink deleteSink = new PaimonTableSink(pkTarget, new TupleDescriptor(new TupleId(3)), deleteExtra);
            deleteSink.setBucketRouting(12);
            TPaimonTableSink deleteThrift = deleteSink.toThrift().getPaimon_table_sink();
            Assertions.assertEquals(TPaimonDmlType.DELETE, deleteThrift.getDml_type());
            Assertions.assertEquals(PaimonSinkExtra.DELETE_WRITER_PROTOCOL_VERSION,
                    deleteThrift.getWriter_protocol_version());
            Assertions.assertTrue(deleteSink.getExplainString("", TExplainLevel.NORMAL).contains("DML TYPE: DELETE"));

            PaimonSinkExtra updateExtra = PaimonSinkExtra.from(pkTarget, APPEND, TPaimonDmlType.UPDATE, Map.of(),
                    "op_UPDATE", "UTC");
            PaimonTableSink updateSink = new PaimonTableSink(pkTarget, new TupleDescriptor(new TupleId(4)), updateExtra);
            updateSink.setBucketRouting(13);
            TPaimonTableSink updateThrift = updateSink.toThrift().getPaimon_table_sink();
            Assertions.assertEquals(TPaimonDmlType.UPDATE, updateThrift.getDml_type());
            Assertions.assertEquals(PaimonSinkExtra.UPDATE_WRITER_PROTOCOL_VERSION,
                    updateThrift.getWriter_protocol_version());
            Assertions.assertTrue(updateSink.getExplainString("", TExplainLevel.NORMAL).contains("DML TYPE: UPDATE"));
        }
    }

    private static PaimonTable table(FileStoreTable nativeTable) {
        return new PaimonTable("paimon_write", "db", "target",
                ColumnTypeConverter.fromPaimonSchemas(nativeTable.rowType().getFields()), nativeTable);
    }

    private static FileStoreTable pkNativeTable(int buckets, Map<String, String> extraOptions) {
        Map<String, String> options = new HashMap<>(Map.of("bucket", Integer.toString(buckets),
                "file.format", "parquet", "path", new Path("file:///paimon/write_target").toString()));
        options.putAll(extraOptions);
        TableSchema schema = TableSchema.create(17, Schema.newBuilder()
                .column("p", DataTypes.DATE().notNull())
                .column("id", DataTypes.INT().notNull())
                .column("value", DataTypes.STRING())
                .partitionKeys("p")
                .primaryKey("p", "id")
                .options(options).build());
        FileStoreTable nativeTable = mock(FileStoreTable.class);
        when(nativeTable.schema()).thenReturn(schema);
        when(nativeTable.rowType()).thenReturn(schema.logicalRowType());
        when(nativeTable.partitionKeys()).thenReturn(schema.partitionKeys());
        when(nativeTable.primaryKeys()).thenReturn(schema.primaryKeys());
        when(nativeTable.options()).thenReturn(options);
        when(nativeTable.coreOptions()).thenReturn(new CoreOptions(options));
        when(nativeTable.uuid()).thenReturn("native-identity");
        when(nativeTable.location()).thenReturn(new Path("file:///paimon/write_target"));
        return nativeTable;
    }

    private static FileStoreTable nativeTable(int buckets) {
        Map<String, String> options = new HashMap<>(Map.of("bucket", Integer.toString(buckets),
                "file.format", "parquet", "secret.option", "do-not-explain",
                "path", new Path("file:///paimon/write_target").toString()));
        TableSchema schema = TableSchema.create(17, Schema.newBuilder()
                .column("p", DataTypes.DATE()).column("id", DataTypes.INT()).column("value", DataTypes.STRING())
                .partitionKeys("p").options(options).build());
        FileStoreTable nativeTable = mock(FileStoreTable.class);
        when(nativeTable.schema()).thenReturn(schema);
        when(nativeTable.rowType()).thenReturn(schema.logicalRowType());
        when(nativeTable.partitionKeys()).thenReturn(schema.partitionKeys());
        when(nativeTable.primaryKeys()).thenReturn(schema.primaryKeys());
        when(nativeTable.options()).thenReturn(options);
        when(nativeTable.uuid()).thenReturn("native-identity");
        when(nativeTable.location()).thenReturn(new Path("file:///paimon/write_target"));
        return nativeTable;
    }
}
