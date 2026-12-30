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

package com.starrocks.connector.paimon;

import com.starrocks.catalog.PaimonTable;
import com.starrocks.catalog.TableName;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.profile.Tracers;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.common.util.RuntimeProfile;
import com.starrocks.connector.ConnectorProperties;
import com.starrocks.connector.ConnectorType;
import com.starrocks.connector.HdfsEnvironment;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.CreateTableStmt;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.thrift.TPaimonCommitInfo;
import com.starrocks.thrift.TPaimonDmlType;
import com.starrocks.thrift.TPaimonOverwriteMode;
import com.starrocks.thrift.TReportExecStatusParams;
import com.starrocks.thrift.TSinkCommitInfo;
import com.starrocks.thrift.TStatus;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.VarcharType;
import mockit.Mock;
import mockit.MockUp;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryRowWriter;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.io.DataOutputSerializer;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReaderIterator;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.CommitMessageSerializer;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.utils.SnapshotManager;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.function.Consumer;

import static com.starrocks.connector.paimon.PaimonSinkExtra.PublicationState.ABORTED;
import static com.starrocks.connector.paimon.PaimonSinkExtra.PublicationState.COMMITTED;
import static com.starrocks.connector.paimon.PaimonSinkExtra.PublicationState.PREPARED;
import static com.starrocks.connector.paimon.PaimonSinkExtra.PublicationState.PUBLISHING;
import static com.starrocks.connector.paimon.PaimonSinkExtra.PublicationState.UNKNOWN;
import static com.starrocks.connector.paimon.PaimonSinkExtra.PublicationState.WRITING;
import static com.starrocks.thrift.TPaimonOverwriteMode.APPEND;
import static com.starrocks.thrift.TPaimonOverwriteMode.DYNAMIC;
import static com.starrocks.thrift.TPaimonOverwriteMode.FULL;
import static com.starrocks.thrift.TPaimonOverwriteMode.STATIC;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * FE metadata/publication tests against a temporary Java SDK filesystem catalog.
 * Java writers below only manufacture data fixtures and public SerializeList reports; these tests do not execute C++.
 */
public class PaimonWriteMetadataTest {
    private static final TUniqueId SINK_INSTANCE = new TUniqueId(1, 2);
    private static final String PRODUCER = DebugUtil.printId(SINK_INSTANCE) + ":0";
    private static final String CATALOG = "paimon_write";
    private static final String DB = "write_db";
    private static final String TABLE = "target";
    private static final Identifier TARGET = Identifier.create(DB, TABLE);

    @TempDir
    java.nio.file.Path warehouse;

    private Catalog catalog;
    private PaimonMetadata metadata;

    @BeforeEach
    public void setUp() throws Exception {
        catalog = newCatalog();
        metadata = newMetadata(catalog);
        metadata.createDb(null, DB, Map.of());
    }

    @AfterEach
    public void tearDown() throws Exception {
        if (catalog != null) {
            catalog.close();
        }
    }

    @Test
    public void testMetadataLookupDoesNotResolveWriteIdentity() throws Exception {
        createTarget();
        FileStoreTable nativeTarget = spy(nativeTable());
        Catalog observedCatalog = spy(catalog);
        doReturn(nativeTarget).when(observedCatalog).getTable(TARGET);
        PaimonMetadata checked = newMetadata(observedCatalog);

        PaimonTable table = (PaimonTable) checked.getTable(null, DB, TABLE);
        assertSame(table, checked.getTable(null, DB, TABLE));
        verify(nativeTarget, never()).uuid();
        assertNotNull(table.copyForWrite().getNativeWriteIdentity());
        verify(nativeTarget).uuid();
    }

    @Test
    public void testPublicationTraceRetainsOwningQueryAcrossThreads() throws Exception {
        createTarget();
        try {
            Tracers.register();
            Tracers.init(Tracers.Mode.VARS, Tracers.Module.EXTERNAL, true, false);
            PaimonSinkExtra operation = operation(APPEND, Map.of(), "traced_commit");
            assertPublicationTrace(operation, WRITING);
            java.util.concurrent.CompletableFuture.runAsync(() -> {
                Tracers.register();
                Tracers.init(Tracers.Mode.VARS, Tracers.Module.EXTERNAL, true, false);
                try {
                    operation.transition(WRITING, PREPARED);
                    operation.transition(PREPARED, PUBLISHING);
                    operation.transition(PUBLISHING, COMMITTED);
                    assertTrue(Tracers.getAllVars().isEmpty());
                } finally {
                    Tracers.close();
                }
            }).get();
            assertPublicationTrace(operation, COMMITTED);
        } finally {
            Tracers.close();
        }
    }

    @Test
    public void testPublicationTraceCoversEmptyAbortAndUnknownOutcomes() throws Exception {
        createTarget();
        for (PaimonSinkExtra.PublicationState outcome : List.of(COMMITTED, ABORTED, UNKNOWN)) {
            try {
                Tracers.register();
                Tracers.init(Tracers.Mode.VARS, Tracers.Module.EXTERNAL, true, false);
                PaimonSinkExtra operation = operation(APPEND, Map.of(), "traced_" + outcome);
                assertPublicationTrace(operation, WRITING);
                if (outcome == COMMITTED) {
                    List<TSinkCommitInfo> reports = List.of(report(operation, PRODUCER, List.of()));
                    completeProducerReports(operation, reports);
                    metadata.finishSink(DB, TABLE, reports, null, operation, null);
                } else if (outcome == ABORTED) {
                    metadata.abortSink(DB, TABLE, List.of(), operation, null);
                } else {
                    operation.transition(WRITING, PREPARED);
                    operation.transition(PREPARED, PUBLISHING);
                    operation.transition(PUBLISHING, UNKNOWN);
                }
                assertPublicationTrace(operation, outcome);
            } finally {
                Tracers.close();
            }
        }
    }

    private static void assertPublicationTrace(PaimonSinkExtra operation, PaimonSinkExtra.PublicationState state) {
        RuntimeProfile profile = new RuntimeProfile("Planner");
        Tracers.toRuntimeProfile(profile);
        assertEquals(operation.getOperationId(), profile.getInfoString("PaimonOperationId"));
        assertEquals(state.name(), profile.getInfoString("PaimonPublicationState"));
    }

    @Test
    public void testSameTableOperationsFreezeIndependentContractsAndPublicationStates() throws Exception {
        createTarget();
        FileStoreTable nativeTarget = spy(nativeTable());
        Map<String, String> sourceOptions = new HashMap<>(nativeTarget.options());
        doReturn(sourceOptions).when(nativeTarget).options();
        PaimonTable target = new PaimonTable(CATALOG, DB, TABLE, List.of(), nativeTarget).copyForWrite();
        Map<String, String> partition = new HashMap<>(Map.of("p", "one"));
        PaimonSinkExtra first = PaimonSinkExtra.from(target, APPEND, partition, "first_operation", "Asia/Shanghai");
        PaimonSinkExtra second = PaimonSinkExtra.from(target, APPEND, Map.of(), "second_operation", "UTC");
        partition.put("p", "changed");
        sourceOptions.put("file.compression", "gzip");
        assertFalse(first.getOptions().containsValue("gzip"));
        assertFalse(second.getOptions().containsValue("gzip"));
        assertNotSame(first, second);
        assertEquals(Map.of("p", "one"), first.getStaticPartition());
        assertEquals(first.getTableIdentity(), second.getTableIdentity());
        assertEquals(nativeTable().schema().copy(Map.of("bucket", "-1", "write-only", "true", "file.format", "parquet")),
                org.apache.paimon.schema.TableSchema.fromJson(first.getSchemaJson()));
        assertEquals(nativeTable().schema().id(), first.getSchemaId());
        assertEquals(nativeTable().location().toString(), first.getLocation());
        assertEquals(List.of("id", "p", "v"), first.getColumnNames());
        assertEquals(List.of("p"), first.getPartitionColumns());
        assertEquals("starrocks-first_operation", first.getCommitUser());
        assertEquals(BatchWriteBuilder.COMMIT_IDENTIFIER, first.getCommitIdentifier());
        assertEquals("Asia/Shanghai", first.getTimeZone());
        assertFalse(first.isOverwrite());
        assertFalse(second.isOverwrite());
        assertThrows(UnsupportedOperationException.class, () -> first.getStaticPartition().clear());
        assertThrows(UnsupportedOperationException.class, () -> first.getOptions().put("bucket", "8"));
        assertThrows(UnsupportedOperationException.class, () -> first.getColumnNames().clear());
        assertThrows(UnsupportedOperationException.class, () -> first.getPartitionColumns().clear());
        assertTrue(first.canAbort());
        assertThrows(StarRocksConnectorException.class, () -> first.transition(PREPARED, COMMITTED));
        assertEquals(WRITING, first.getPublicationState());
        first.transition(WRITING, PREPARED);
        assertTrue(first.canAbort());
        first.transition(PREPARED, PUBLISHING);
        assertFalse(first.canAbort());
        first.transition(PUBLISHING, UNKNOWN);
        assertFalse(first.canAbort());
        assertEquals(WRITING, second.getPublicationState());
        assertTrue(second.canAbort());
    }

    @Test
    public void testChangedSdkSchemaCannotPublishUsingFrozenOperation() throws Exception {
        createTarget();
        PaimonSinkExtra operation = operation(APPEND, Map.of(), "schema_change");
        String frozen = operation.getSchemaJson();
        List<TSinkCommitInfo> reports = List.of(report(operation, PRODUCER, List.of()));
        completeProducerReports(operation, reports);
        catalog.alterTable(TARGET, SchemaChange.setOption("file.compression", "gzip"), false);
        assertThrows(StarRocksConnectorException.class,
                () -> metadata.finishSink(DB, TABLE, reports, null, operation, null));
        assertEquals(WRITING, operation.getPublicationState());
        assertEquals(frozen, operation.getSchemaJson());
        try (Catalog fresh = newCatalog()) {
            FileStoreTable changed = (FileStoreTable) fresh.getTable(TARGET);
            assertTrue(changed.schema().id() > operation.getSchemaId());
            assertThrows(StarRocksConnectorException.class, () -> operation.validateTable(changed));
            assertNull(changed.snapshotManager().latestSnapshotId());
        }
    }

    @Test
    public void testFinishRequiresAllScheduledReportsBeforeDecodingOrLoadingTarget() throws Exception {
        createTarget();
        PaimonSinkExtra operation = operation(APPEND, Map.of(), "missing_report");
        Catalog noIo = mock(Catalog.class);
        PaimonMetadata checked = newMetadata(noIo);
        operation.setLoadedRows(0);
        assertThrows(StarRocksConnectorException.class,
                () -> checked.finishSink(DB, TABLE, List.of(), null, operation, null));

        TSinkCommitInfo marker = report(operation, PRODUCER, List.of());
        TSinkCommitInfo second = report(operation, DebugUtil.printId(SINK_INSTANCE) + ":1", List.of());
        completeProducerReports(operation, List.of(marker, second));

        TSinkCommitInfo malformed = marker.deepCopy();
        malformed.getPaimon_commit_info().setCommit_messages(new byte[3]);
        StarRocksConnectorException incomplete = assertThrows(StarRocksConnectorException.class,
                () -> checked.finishSink(DB, TABLE, List.of(malformed), null, operation, null));
        assertTrue(incomplete.getMessage().contains("Missing Paimon sink driver prepare markers"));
        StarRocksConnectorException invalidPayload = assertThrows(StarRocksConnectorException.class,
                () -> checked.finishSink(DB, TABLE, List.of(malformed, second), null, operation, null));
        assertTrue(invalidPayload.getMessage().contains("Invalid Paimon native commit payload size"));
        assertEquals(WRITING, operation.getPublicationState());
        verifyNoInteractions(noIo);
    }

    @Test
    public void testEmptyAppendIsCommittedNoOp() throws Exception {
        createTarget();
        seed(row(1, "one", 10), row(2, "two", 20));
        long before = latestSnapshot().id();
        PaimonTable cached = table();
        for (TPaimonOverwriteMode mode : List.of(APPEND, DYNAMIC)) {
            PaimonSinkExtra operation = operation(mode, Map.of(), "empty_" + mode);
            List<TSinkCommitInfo> reports = List.of(report(operation, PRODUCER, List.of()));
            completeProducerReports(operation, reports);
            metadata.finishSink(DB, TABLE, reports, null, operation, null);
            assertEquals(COMMITTED, operation.getPublicationState());
            assertFalse(operation.canAbort());
            assertEquals(before, latestSnapshot().id());
            assertEquals(List.of("1|one|10", "2|two|20"), freshRows());
            assertSame(cached, table());
            // A completed operation is idempotent, even if a late report is malformed.
            metadata.finishSink(DB, TABLE, List.of(new TSinkCommitInfo()), null, operation, null);
            metadata.abortSink(DB, TABLE, null, operation, null);
            assertEquals(COMMITTED, operation.getPublicationState());
        }
    }

    @Test
    public void testFinishSinkInvalidatesOtherFesOnceCommitted() throws Exception {
        // The commit writes no edit log: the other FEs must drop the pre-commit table before the statement returns
        createTarget();
        seed(row(1, "one", 10));
        long before = latestSnapshot().id();
        List<String> invalidated = new ArrayList<>();
        List<Long> snapshotWhenAsked = new ArrayList<>();
        new MockUp<GlobalStateMgr>() {
            // Dispatched before the invalidation: it also reaches an FE of an earlier version
            @Mock
            public Future<?> refreshOthersFeTableAsync(TableName tableName, List<String> partitions) {
                invalidated.add("refresh " + tableName.getCatalog() + "." + tableName.getDb() + "." + tableName.getTbl()
                        + partitions);
                return CompletableFuture.completedFuture(null);
            }

            @Mock
            public void invalidateOthersFeTable(TableName tableName, int timeoutMs) {
                invalidated.add(tableName.getCatalog() + "." + tableName.getDb() + "." + tableName.getTbl() + "@"
                        + timeoutMs);
                try {
                    snapshotWhenAsked.add(latestSnapshot().id());
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }
        };

        // an empty append publishes nothing: nothing to tell
        PaimonSinkExtra empty = operation(APPEND, Map.of(), "empty_append");
        List<TSinkCommitInfo> emptyReports = List.of(report(empty, PRODUCER, List.of()));
        completeProducerReports(empty, emptyReports);
        metadata.finishSink(DB, TABLE, emptyReports, null, empty, null);
        assertEquals(List.of(), invalidated);

        PaimonSinkExtra operation = operation(APPEND, Map.of(), "append");
        TSinkCommitInfo producer = report(operation, PRODUCER, prepare(row(2, "two", 20)));
        completeProducerReports(operation, List.of(producer));
        metadata.finishSink(DB, TABLE, List.of(producer), null, operation, null);
        // nor does a repeated finish of a committed operation
        metadata.finishSink(DB, TABLE, List.of(producer), null, operation, null);

        assertEquals(List.of("refresh " + CATALOG + "." + DB + "." + TABLE + "[]",
                CATALOG + "." + DB + "." + TABLE + "@" + Config.external_table_commit_invalidate_other_fe_timeout_ms),
                invalidated);
        assertEquals(1, snapshotWhenAsked.size());
        assertTrue(snapshotWhenAsked.get(0) > before, "asked before the commit was published");
    }

    @Test
    public void testEmptyFullOverwritePublishesFreshSnapshotAndClearsAllPartitions() throws Exception {
        createTarget();
        seed(row(1, "one", 10), row(2, "two", 20));
        long before = latestSnapshot().id();
        PaimonTable cached = table();
        assertEquals(Set.of("p=one", "p=two"), new HashSet<>(metadata.listPartitionNames(DB, TABLE, null)));
        PaimonSinkExtra operation = operation(FULL, Map.of(), "empty_full");
        List<TSinkCommitInfo> reports = List.of(report(operation, PRODUCER, List.of()));
        completeProducerReports(operation, reports);
        metadata.finishSink(DB, TABLE, reports, null, operation, null);
        assertPublishedAfter(operation, before);
        assertTrue(freshRows().isEmpty());
        assertNotSame(cached, table());
        assertTrue(metadata.listPartitionNames(DB, TABLE, null).isEmpty());
        long committed = latestSnapshot().id();
        metadata.finishSink(DB, TABLE, List.of(), null, operation, null);
        metadata.abortSink(DB, TABLE, null, operation, null);
        assertEquals(committed, latestSnapshot().id());
        assertEquals(COMMITTED, operation.getPublicationState());
    }

    @Test
    public void testEmptyStaticOverwriteRemovesOnlyItsExplicitPartition() throws Exception {
        createTarget();
        seed(row(1, "one", 10), row(2, "two", 20), row(3, "one", 30));
        long before = latestSnapshot().id();
        assertEquals(2, metadata.listPartitionNames(DB, TABLE, null).size());
        PaimonSinkExtra operation = operation(STATIC, Map.of("p", "one"), "empty_static");
        List<TSinkCommitInfo> reports = List.of(report(operation, PRODUCER, List.of()));
        completeProducerReports(operation, reports);
        metadata.finishSink(DB, TABLE, reports, null, operation, null);
        assertPublishedAfter(operation, before);
        assertEquals(List.of("2|two|20"), freshRows());
        assertEquals(List.of("p=two"), metadata.listPartitionNames(DB, TABLE, null));
    }

    @Test
    public void testDynamicOverwriteConsumesNativeProtocolReportsFromJavaDataFixturesExactlyOnce() throws Exception {
        createTarget();
        seed(row(1, "one", 10), row(2, "two", 20), row(3, "one", 30));
        long before = latestSnapshot().id();
        PaimonTable cached = table();
        PaimonSinkExtra operation = operation(DYNAMIC, Map.of(), "dynamic_fixture");
        List<CommitMessage> prepared = prepare(row(4, "one", 40), row(5, "one", 50));
        TSinkCommitInfo producer = report(operation, PRODUCER, prepared);
        assertEquals(12, producer.getPaimon_commit_info().getSerializer_version());
        assertEquals(prepared.size(), ByteBuffer.wrap(producer.getPaimon_commit_info().getCommit_messages()).getInt());
        assertEquals(prepared.size(), PaimonCommitCodec.collect(List.of(producer, producer.deepCopy()), operation)
                .validateOwnership(nativeTable()).size());
        completeProducerReports(operation, List.of(producer));
        metadata.finishSink(DB, TABLE, List.of(producer, producer.deepCopy()), null, operation, null);
        assertPublishedAfter(operation, before);
        assertEquals(List.of("2|two|20", "4|one|40", "5|one|50"), freshRows());
        assertNotSame(cached, table());
        long committed = latestSnapshot().id();
        metadata.finishSink(DB, TABLE, List.of(producer), null, operation, null);
        assertEquals(committed, latestSnapshot().id());
    }

    @Test
    public void testAbortKnownUnpublishedFilesPreservesPreviouslyCommittedData() throws Exception {
        createTarget();
        seed(row(1, "one", 10));
        long before = latestSnapshot().id();
        PaimonSinkExtra operation = operation(APPEND, Map.of(), "known_abort");
        TSinkCommitInfo producer = report(operation, PRODUCER, prepare(row(2, "two", 20)));
        List<String> ownedFiles = producer.getPaimon_commit_info().getOwned_files();
        assertFalse(ownedFiles.isEmpty());
        assertFilesExist(ownedFiles, true);
        metadata.abortSink(DB, TABLE, List.of(producer), operation, null);
        assertEquals(ABORTED, operation.getPublicationState());
        assertFalse(operation.canAbort());
        assertFilesExist(ownedFiles, false);
        assertEquals(before, latestSnapshot().id());
        assertEquals(List.of("1|one|10"), freshRows());
        metadata.abortSink(DB, TABLE, null, operation, null);
        assertThrows(StarRocksConnectorException.class,
                () -> metadata.finishSink(DB, TABLE, List.of(producer), null, operation, null));
    }

    @Test
    public void testStatementCancellationBeforePublicationRemainsSafelyAbortable() throws Exception {
        createTarget();
        seed(row(1, "one", 10));
        long before = latestSnapshot().id();
        PaimonSinkExtra operation = operation(APPEND, Map.of(), "cancel_before_publish");
        TSinkCommitInfo producer = report(operation, PRODUCER, prepare(row(2, "two", 20)));
        completeProducerReports(operation, List.of(producer));
        ConnectContext context = new ConnectContext();
        StmtExecutor executor = mock(StmtExecutor.class);
        when(executor.isCancelled()).thenReturn(true);
        context.setExecutor(executor);
        assertFalse(context.isKilled());
        assertTrue(context.isStatementCancelled());
        assertThrows(StarRocksConnectorException.class,
                () -> metadata.finishSink(DB, TABLE, List.of(producer), null, operation, context));
        assertEquals(PREPARED, operation.getPublicationState());
        assertTrue(operation.canAbort());
        assertEquals(before, latestSnapshot().id());
        metadata.abortSink(DB, TABLE, List.of(producer), operation, context);
        assertEquals(ABORTED, operation.getPublicationState());
        assertFilesExist(producer.getPaimon_commit_info().getOwned_files(), false);
        assertEquals(List.of("1|one|10"), freshRows());
    }

    @Test
    public void testUnknownPublicationNeverAbortsOrRetries() throws Exception {
        createTarget();
        PaimonSinkExtra operation = operation(APPEND, Map.of(), "unknown_publication");
        List<TSinkCommitInfo> reports = List.of(report(operation, PRODUCER, prepare(row(2, "two", 20))));
        completeProducerReports(operation, reports);
        Catalog isolated = mock(Catalog.class);
        FileStoreTable target = spy(nativeTable());
        TableCommitImpl commit = mock(TableCommitImpl.class);
        SnapshotManager snapshots = mock(SnapshotManager.class);
        when(isolated.getTable(TARGET)).thenReturn(target);
        doReturn(commit).when(target).newCommit(operation.getCommitUser());
        doReturn(snapshots).when(target).snapshotManager();
        when(snapshots.latestSnapshotOfUserFromFilesystem(operation.getCommitUser())).thenReturn(Optional.empty());
        doThrow(new IllegalStateException("publication acknowledgement lost"))
                .when(commit).commit(eq(operation.getCommitIdentifier()), anyList());
        PaimonMetadata faulted = newMetadata(isolated);
        assertThrows(PaimonCommitUnknownException.class,
                () -> faulted.finishSink(DB, TABLE, reports, null, operation, null));
        assertEquals(UNKNOWN, operation.getPublicationState());
        assertFalse(operation.canAbort());
        verify(commit, never()).abort(anyList());
        clearInvocations(isolated, target, commit, snapshots);
        // UNKNOWN must return before even decoding reports or resolving the target.
        faulted.abortSink(DB, TABLE, null, operation, null);
        assertThrows(StarRocksConnectorException.class,
                () -> faulted.finishSink(DB, TABLE, reports, null, operation, null));
        verifyNoInteractions(isolated, target, commit, snapshots);
        assertEquals(UNKNOWN, operation.getPublicationState());
        assertNull(nativeTable().snapshotManager().latestSnapshotId());
    }

    @Test
    public void testDurableSnapshotProvesCommitDespiteSdkCloseFailure() throws Exception {
        createTarget();
        seed(row(1, "one", 10));
        long before = latestSnapshot().id();
        PaimonSinkExtra operation = operation(APPEND, Map.of(), "visible_after_close_failure");
        List<TSinkCommitInfo> reports = List.of(report(operation, PRODUCER, prepare(row(2, "two", 20))));
        completeProducerReports(operation, reports);
        Catalog isolated = mock(Catalog.class);
        FileStoreTable target = spy(nativeTable());
        TableCommitImpl commit = spy(target.newCommit(operation.getCommitUser()));
        when(isolated.getTable(TARGET)).thenReturn(target);
        doReturn(commit).when(target).newCommit(operation.getCommitUser());
        doAnswer(invocation -> {
            invocation.callRealMethod();
            throw new IOException("maintenance close acknowledgement lost");
        }).when(commit).close();
        PaimonMetadata faulted = newMetadata(isolated);
        faulted.finishSink(DB, TABLE, reports, null, operation, null);
        assertPublishedAfter(operation, before);
        assertEquals(List.of("1|one|10", "2|two|20"), freshRows());
        verify(commit, never()).abort(anyList());
        clearInvocations(isolated, target, commit);
        faulted.abortSink(DB, TABLE, null, operation, null);
        verifyNoInteractions(isolated, target, commit);
    }

    @Test
    public void testMalformedReportsFailBeforeLoadingOrPublishingTarget() throws Exception {
        createTarget();
        PaimonSinkExtra operation = operation(APPEND, Map.of(), "malformed_reports");
        Catalog noIo = mock(Catalog.class);
        PaimonMetadata checked = newMetadata(noIo);
        TSinkCommitInfo valid = report(operation, PRODUCER, List.of());
        completeProducerReports(operation, List.of(valid));
        List<Consumer<TPaimonCommitInfo>> corruptions = List.of(
                info -> info.setOperation_id("another_operation"),
                info -> info.setTable_identity("another_table"),
                info -> info.setSchema_id(operation.getSchemaId() + 1),
                info -> info.unsetSchema_id(),
                info -> info.setProducer_id(""),
                info -> info.setAttempt_id(-1),
                info -> info.setPrepare_complete(false),
                info -> info.unsetPrepare_complete(),
                info -> info.setRow_count(-1),
                info -> info.setRow_count(1),
                info -> info.setSerializer_version(11),
                info -> info.setSerializer_version(14),
                info -> info.setCommit_messages(new byte[3]),
                info -> info.setCommit_messages(ByteBuffer.allocate(4).putInt(-1).array()),
                info -> info.setCommit_messages(ByteBuffer.allocate(4).putInt(Integer.MAX_VALUE).array()),
                info -> info.setCommit_messages(new byte[5]),
                info -> info.setCommit_messages(new byte[] {(byte) 0xac, (byte) 0xed, 0, 5}));
        for (Consumer<TPaimonCommitInfo> corruption : corruptions) {
            TSinkCommitInfo invalid = valid.deepCopy();
            corruption.accept(invalid.getPaimon_commit_info());
            assertThrows(StarRocksConnectorException.class,
                    () -> checked.finishSink(DB, TABLE, List.of(invalid), null, operation, null));
            assertEquals(WRITING, operation.getPublicationState());
        }
        assertThrows(StarRocksConnectorException.class,
                () -> checked.finishSink(DB, TABLE, null, null, operation, null));
        assertThrows(StarRocksConnectorException.class,
                () -> checked.finishSink(DB, TABLE, Collections.singletonList(null), null, operation, null));
        assertThrows(StarRocksConnectorException.class,
                () -> checked.finishSink(DB, TABLE, List.of(new TSinkCommitInfo()), null, operation, null));
        assertThrows(StarRocksConnectorException.class,
                () -> checked.finishSink(DB, TABLE, List.of(valid), "unsupported_branch", operation, null));
        assertThrows(StarRocksConnectorException.class,
                () -> checked.finishSink(DB, TABLE, List.of(valid), null, new Object(), null));
        checked.abortSink(DB, TABLE, null, new Object(), null);
        verifyNoInteractions(noIo);
        assertEquals(WRITING, operation.getPublicationState());
        assertNull(nativeTable().snapshotManager().latestSnapshotId());
    }

    @Test
    public void testCodecDeduplicatesOnlyIdenticalProducerAttempts() throws Exception {
        createTarget();
        PaimonSinkExtra operation = operation(APPEND, Map.of(), "duplicate_reports");
        TSinkCommitInfo valid = report(operation, PRODUCER, List.of());
        assertTrue(PaimonCommitCodec.collect(List.of(valid, valid.deepCopy(),
                report(operation, "producer_1", List.of())), operation).validateOwnership(nativeTable()).isEmpty());
        List<Consumer<TPaimonCommitInfo>> conflicts = List.of(
                info -> info.setAttempt_id(1), info -> info.setSerializer_version(11),
                info -> info.setRow_count(1), info -> info.setCommit_messages(new byte[5]),
                info -> info.setOwned_files(List.of(operation.getLocation() + "/different-receipt.parquet")));
        for (Consumer<TPaimonCommitInfo> conflict : conflicts) {
            TSinkCommitInfo duplicate = valid.deepCopy();
            conflict.accept(duplicate.getPaimon_commit_info());
            assertThrows(StarRocksConnectorException.class,
                    () -> PaimonCommitCodec.collect(List.of(valid, duplicate), operation));
        }
        assertEquals(WRITING, operation.getPublicationState());
    }

    @Test
    public void testUnownedAndSharedFileReportsFailBeforePublishOrAbort() throws Exception {
        createTarget();
        PaimonSinkExtra operation = operation(APPEND, Map.of(), "invalid_file_contract");
        List<CommitMessage> prepared = prepare(row(1, "one", 10));
        TSinkCommitInfo valid = report(operation, PRODUCER, prepared);
        assertFalse(PaimonCommitCodec.collect(List.of(valid), operation).validateOwnership(nativeTable()).isEmpty());
        List<TSinkCommitInfo> invalid = new ArrayList<>();
        TSinkCommitInfo unowned = valid.deepCopy();
        unowned.getPaimon_commit_info().unsetOwned_files();
        invalid.add(unowned);
        TSinkCommitInfo outside = valid.deepCopy();
        outside.getPaimon_commit_info().setOwned_files(List.of("file:///another-table/not-owned.parquet"));
        invalid.add(outside);
        CommitMessageImpl message = (CommitMessageImpl) prepared.get(0);
        invalid.add(report(operation, PRODUCER, List.of(new CommitMessageImpl(message.partition(), 1,
                message.totalBuckets(), message.newFilesIncrement(), message.compactIncrement()))));
        TSinkCommitInfo wrongPartition = valid.deepCopy();
        DataOutputSerializer wrongPartitionPayload = new DataOutputSerializer(256);
        new CommitMessageSerializer().serializeList(List.of(new CommitMessageImpl(BinaryRow.EMPTY_ROW, message.bucket(),
                message.totalBuckets(), message.newFilesIncrement(), message.compactIncrement())), wrongPartitionPayload);
        wrongPartition.getPaimon_commit_info().setCommit_messages(wrongPartitionPayload.getCopyOfBuffer());
        invalid.add(wrongPartition);
        invalid.add(report(operation, PRODUCER, List.of(new CommitMessageImpl(message.partition(), message.bucket(),
                8, message.newFilesIncrement(), message.compactIncrement()))));
        invalid.add(report(operation, PRODUCER, List.of(new CommitMessageImpl(message.partition(), message.bucket(),
                message.totalBuckets(), new DataIncrement(message.newFilesIncrement().newFiles(),
                message.newFilesIncrement().newFiles(), List.of()), message.compactIncrement()))));
        var file = message.newFilesIncrement().newFiles().get(0);
        for (var unsupported : List.of(file.newExternalPath(valid.getPaimon_commit_info().getOwned_files().get(0)),
                file.copy(List.of("auxiliary.index")))) {
            invalid.add(report(operation, PRODUCER, List.of(new CommitMessageImpl(message.partition(), message.bucket(),
                    message.totalBuckets(), new DataIncrement(List.of(unsupported), List.of(), List.of()),
                    message.compactIncrement()))));
        }
        Catalog noIo = mock(Catalog.class);
        PaimonMetadata checked = newMetadata(noIo);
        for (TSinkCommitInfo malformed : invalid) {
            assertThrows(StarRocksConnectorException.class,
                    () -> checked.finishSink(DB, TABLE, List.of(malformed), null, operation, null));
            assertThrows(StarRocksConnectorException.class,
                    () -> checked.abortSink(DB, TABLE, List.of(malformed), operation, null));
            assertEquals(WRITING, operation.getPublicationState());
        }
        verifyNoInteractions(noIo);
        assertFilesExist(valid.getPaimon_commit_info().getOwned_files(), true);
        metadata.abortSink(DB, TABLE, List.of(valid), operation, null);
        assertEquals(ABORTED, operation.getPublicationState());
    }

    @Test
    public void testSameFileNameInDifferentPartitionCannotBorrowOwnershipForCommitOrAbort() throws Exception {
        createTarget();
        PaimonSinkExtra operation = operation(APPEND, Map.of(), "partition_receipt_mismatch");
        List<CommitMessage> prepared = prepare(row(1, "one", 10));
        TSinkCommitInfo valid = report(operation, PRODUCER, prepared);
        CommitMessageImpl message = (CommitMessageImpl) prepared.get(0);
        BinaryRow otherPartition = new BinaryRow(1);
        BinaryRowWriter writer = new BinaryRowWriter(otherPartition);
        writer.writeString(0, BinaryString.fromString("two"));
        writer.complete();
        TSinkCommitInfo misrouted = report(operation, PRODUCER, List.of(new CommitMessageImpl(otherPartition,
                message.bucket(), message.totalBuckets(), message.newFilesIncrement(), message.compactIncrement())));
        misrouted.getPaimon_commit_info().setOwned_files(valid.getPaimon_commit_info().getOwned_files());
        assertOwnershipMismatchRejected(operation, misrouted);
        assertFilesExist(valid.getPaimon_commit_info().getOwned_files(), true);
    }

    @Test
    public void testSameFileNameInDifferentBucketCannotBorrowOwnershipForCommitOrAbort() throws Exception {
        assertTrue(metadata.createTable(null, create("create table " + CATALOG + "." + DB + "." + TABLE
                + " (id int not null, p varchar(20), v int) engine=paimon partition by(p) "
                + "properties ('bucket'='4', 'bucket-key'='id', 'file.format'='parquet', 'write-only'='true')")));
        PaimonSinkExtra operation = operation(APPEND, Map.of(), "bucket_receipt_mismatch");
        List<CommitMessage> prepared = prepare(row(1, "one", 10));
        TSinkCommitInfo valid = report(operation, PRODUCER, prepared);
        CommitMessageImpl message = (CommitMessageImpl) prepared.get(0);
        int otherBucket = (message.bucket() + 1) % operation.getBucketCount();
        TSinkCommitInfo misrouted = report(operation, PRODUCER, List.of(new CommitMessageImpl(message.partition(),
                otherBucket, message.totalBuckets(), message.newFilesIncrement(), message.compactIncrement())));
        misrouted.getPaimon_commit_info().setOwned_files(valid.getPaimon_commit_info().getOwned_files());
        assertOwnershipMismatchRejected(operation, misrouted);
        assertFilesExist(valid.getPaimon_commit_info().getOwned_files(), true);
    }

    @Test
    public void testOwnershipReceiptsUseSdkPartitionEscapingAndNullMarkers() throws Exception {
        createTarget();
        PaimonSinkExtra operation = operation(APPEND, Map.of(), "encoded_partition_receipts");
        List<CommitMessage> prepared = prepare(row(1, "a/b=50%雪", 10), GenericRow.of(2, null, 20));
        TSinkCommitInfo valid = report(operation, PRODUCER, prepared);
        assertEquals(prepared.size(), PaimonCommitCodec.collect(List.of(valid), operation)
                .validateOwnership(nativeTable()).size());
        completeProducerReports(operation, List.of(valid));
        metadata.finishSink(DB, TABLE, List.of(valid), null, operation, null);
        assertEquals(COMMITTED, operation.getPublicationState());
        assertEquals(operation.getCommitUser(), latestSnapshot().commitUser());
        assertFilesExist(valid.getPaimon_commit_info().getOwned_files(), true);
    }

    private void assertOwnershipMismatchRejected(PaimonSinkExtra operation, TSinkCommitInfo misrouted) throws Exception {
        FileStoreTable target = spy(nativeTable());
        Catalog checkedCatalog = mock(Catalog.class);
        when(checkedCatalog.getTable(TARGET)).thenReturn(target);
        PaimonMetadata checked = newMetadata(checkedCatalog);
        completeProducerReports(operation, List.of(misrouted));
        StarRocksConnectorException publishError = assertThrows(StarRocksConnectorException.class,
                () -> checked.finishSink(DB, TABLE, List.of(misrouted), null, operation, null));
        assertTrue(publishError.getMessage().contains("exact operation ownership receipt"));
        StarRocksConnectorException abortError = assertThrows(StarRocksConnectorException.class,
                () -> checked.abortSink(DB, TABLE, List.of(misrouted), operation, null));
        assertTrue(abortError.getMessage().contains("exact operation ownership receipt"));
        verify(target, never()).newCommit(operation.getCommitUser());
        assertEquals(WRITING, operation.getPublicationState());
        assertNull(nativeTable().snapshotManager().latestSnapshotId());
    }

    @Test
    public void testFileSchemaIdMustMatchFrozenSchemaBeforePublication() throws Exception {
        createTarget();
        List<CommitMessage> oldSchemaFiles = prepare(row(1, "one", 10));
        catalog.alterTable(TARGET, SchemaChange.setOption("file.compression", "gzip"), false);
        catalog.invalidateTable(TARGET);
        FileStoreTable changed = nativeTable();
        PaimonTable target = new PaimonTable(CATALOG, DB, TABLE, List.of(), changed).copyForWrite();
        PaimonSinkExtra operation = PaimonSinkExtra.from(target, APPEND, Map.of(), "wrong_file_schema", "UTC");
        assertTrue(operation.getSchemaId() > ((CommitMessageImpl) oldSchemaFiles.get(0))
                .newFilesIncrement().newFiles().get(0).schemaId());
        TSinkCommitInfo stale = report(operation, PRODUCER, oldSchemaFiles);
        completeProducerReports(operation, List.of(stale));
        Catalog noIo = mock(Catalog.class);
        assertThrows(StarRocksConnectorException.class,
                () -> newMetadata(noIo).finishSink(DB, TABLE, List.of(stale), null, operation, null));
        verifyNoInteractions(noIo);
        assertEquals(WRITING, operation.getPublicationState());
        assertNull(changed.snapshotManager().latestSnapshotId());
    }

    private Catalog newCatalog() {
        Options options = new Options();
        options.setString("warehouse", warehouse.toUri().toString());
        options.setString("cache-enabled", "true");
        return CatalogFactory.createCatalog(CatalogContext.create(options));
    }

    private static PaimonMetadata newMetadata(Catalog catalog) {
        return new PaimonMetadata(CATALOG, new HdfsEnvironment(), catalog, new ConnectorProperties(ConnectorType.PAIMON));
    }

    private static CreateTableStmt create(String sql) {
        return (CreateTableStmt) SqlParser.parse(sql, 0L).get(0);
    }

    private static CreateTableStmt targetStatement() {
        return create("create table " + CATALOG + "." + DB + "." + TABLE
                + " (id int not null, p varchar(20), v int) engine=paimon partition by(p) "
                + "properties ('bucket'='-1', 'file.format'='parquet', 'write-only'='true')");
    }

    private void createTarget() throws DdlException {
        assertTrue(metadata.createTable(null, targetStatement()));
    }


    private PaimonTable table() {
        return (PaimonTable) metadata.getTable(null, DB, TABLE);
    }

    private FileStoreTable nativeTable() throws Catalog.TableNotExistException {
        return (FileStoreTable) catalog.getTable(TARGET);
    }

    private PaimonSinkExtra operation(TPaimonOverwriteMode mode, Map<String, String> partition, String operationId) {
        return PaimonSinkExtra.from(table().copyForWrite(), mode, partition, operationId, "UTC");
    }

    private static GenericRow row(int id, String partition, int value) {
        return GenericRow.of(id, BinaryString.fromString(partition), value);
    }

    private void seed(GenericRow... rows) throws Exception {
        // Only fixture setup uses Java's writer/commit builder, never the metadata publication under test.
        BatchWriteBuilder builder = nativeTable().newBatchWriteBuilder();
        try (BatchTableWrite writer = builder.newWrite(); var commit = builder.newCommit()) {
            for (GenericRow row : rows) {
                writer.write(row);
            }
            commit.commit(writer.prepareCommit());
        }
    }

    private List<CommitMessage> prepare(GenericRow... rows) throws Exception {
        // The fixture writer stops at PrepareCommit. Metadata must decode the public wire protocol and publish it.
        try (BatchTableWrite writer = nativeTable().newBatchWriteBuilder().newWrite()) {
            for (GenericRow row : rows) {
                writer.write(row);
            }
            return writer.prepareCommit();
        }
    }

    private TSinkCommitInfo report(PaimonSinkExtra operation, String producer, List<CommitMessage> messages) throws Exception {
        CommitMessageSerializer serializer = new CommitMessageSerializer();
        DataOutputSerializer output = new DataOutputSerializer(256);
        serializer.serializeList(messages, output);
        List<String> ownedFiles = new ArrayList<>();
        long rows = 0;
        FileStoreTable table = nativeTable();
        for (CommitMessage message : messages) {
            for (var file : ((CommitMessageImpl) message).newFilesIncrement().newFiles()) {
                ownedFiles.add(table.store().pathFactory().createDataFilePathFactory(message.partition(), message.bucket())
                        .toPath(file).toString());
                rows += file.rowCount();
            }
        }
        TPaimonCommitInfo info = new TPaimonCommitInfo();
        info.setOperation_id(operation.getOperationId());
        info.setProducer_id(producer);
        info.setAttempt_id(0);
        info.setSerializer_version(serializer.getVersion());
        info.setCommit_messages(output.getCopyOfBuffer());
        info.setSchema_id(operation.getSchemaId());
        info.setTable_identity(operation.getTableIdentity());
        info.setRow_count(rows);
        info.setOwned_files(ownedFiles);
        info.setPrepare_complete(true);
        return new TSinkCommitInfo().setPaimon_commit_info(info);
    }

    private static void completeProducerReports(PaimonSinkExtra operation, List<TSinkCommitInfo> reports) {
        operation.initCommitValidator(Map.of(SINK_INSTANCE, reports.size()), new RuntimeProfile("Paimon write"));
        TReportExecStatusParams finalReport = new TReportExecStatusParams();
        finalReport.setFragment_instance_id(SINK_INSTANCE);
        finalReport.setStatus(new TStatus(TStatusCode.OK));
        finalReport.setDone(true);
        finalReport.setSink_commit_infos(reports);
        operation.getCommitValidator().validateReport(SINK_INSTANCE, finalReport);
        operation.setLoadedRows(reports.stream().mapToLong(info -> info.getPaimon_commit_info().getRow_count()).sum());
    }

    private Snapshot latestSnapshot() throws Exception {
        try (Catalog fresh = newCatalog()) {
            Snapshot snapshot = ((FileStoreTable) fresh.getTable(TARGET)).snapshotManager().latestSnapshot();
            assertNotNull(snapshot);
            return snapshot;
        }
    }

    private void assertPublishedAfter(PaimonSinkExtra operation, long previousSnapshot) throws Exception {
        assertEquals(COMMITTED, operation.getPublicationState());
        assertFalse(operation.canAbort());
        Snapshot snapshot = latestSnapshot();
        assertTrue(snapshot.id() > previousSnapshot);
        assertEquals(operation.getCommitUser(), snapshot.commitUser());
        assertEquals(operation.getCommitIdentifier(), snapshot.commitIdentifier());
        assertEquals(operation.getSchemaId(), snapshot.schemaId());
    }

    private List<String> freshRows() throws Exception {
        // A new SDK catalog and reader are intentional: do not mistake an FE/native cache for durable visibility.
        try (Catalog fresh = newCatalog()) {
            var read = fresh.getTable(TARGET).newReadBuilder();
            List<String> result = new ArrayList<>();
            for (var split : read.newScan().plan().splits()) {
                try (var rows = new RecordReaderIterator<>(read.newRead().createReader(split))) {
                    while (rows.hasNext()) {
                        var row = rows.next();
                        result.add(row.getInt(0) + "|" + row.getString(1) + "|" + row.getInt(2));
                    }
                }
            }
            Collections.sort(result);
            return result;
        }
    }

    private void assertFilesExist(List<String> paths, boolean expected) throws Exception {
        for (String path : paths) {
            assertEquals(expected, nativeTable().fileIO().exists(new Path(path)), path);
        }
    }

    @Test
    public void testRollingUpgradeV13PayloadWithWireVersion12PublishesAndAborts() throws Exception {
        try (InputStream v12Fixture = getClass().getResourceAsStream("/paimon/public-v0.3.0-commit-v12.base64");
                InputStream v13Fixture = getClass().getResourceAsStream("/paimon/public-v0.4.0-commit-v13.base64")) {
            assertNotNull(v12Fixture);
            assertNotNull(v13Fixture);
            byte[] v12Single =
                    Base64.getMimeDecoder().decode(new String(v12Fixture.readAllBytes(), StandardCharsets.US_ASCII));
            byte[] v13Single =
                    Base64.getMimeDecoder().decode(new String(v13Fixture.readAllBytes(), StandardCharsets.US_ASCII));
            assertArrayEquals(v13Single, convertV12SingleMessageToV13(v12Single));
        }

        createTarget();
        seed(row(1, "one", 10));
        long initialSnapshot = latestSnapshot().id();

        PaimonSinkExtra publishOp = operation(APPEND, Map.of(), "rolling_publish");
        TSinkCommitInfo publishReport = report(publishOp, PRODUCER, prepare(row(2, "two", 20)));
        publishReport.getPaimon_commit_info().setSerializer_version(12);
        publishReport.getPaimon_commit_info().setCommit_messages(
                convertV12MessageListToV13(publishReport.getPaimon_commit_info().getCommit_messages()));
        completeProducerReports(publishOp, List.of(publishReport));
        metadata.finishSink(DB, TABLE, List.of(publishReport), null, publishOp, null);
        assertPublishedAfter(publishOp, initialSnapshot);
        assertEquals(List.of("1|one|10", "2|two|20"), freshRows());

        long afterPublish = latestSnapshot().id();
        PaimonSinkExtra abortOp = operation(APPEND, Map.of(), "rolling_abort");
        TSinkCommitInfo abortReport = report(abortOp, PRODUCER, prepare(row(3, "three", 30)));
        abortReport.getPaimon_commit_info().setSerializer_version(12);
        abortReport.getPaimon_commit_info().setCommit_messages(
                convertV12MessageListToV13(abortReport.getPaimon_commit_info().getCommit_messages()));
        List<String> abortedFiles = abortReport.getPaimon_commit_info().getOwned_files();
        assertFilesExist(abortedFiles, true);
        metadata.abortSink(DB, TABLE, List.of(abortReport), abortOp, null);
        assertEquals(ABORTED, abortOp.getPublicationState());
        assertFilesExist(abortedFiles, false);
        assertEquals(afterPublish, latestSnapshot().id());
        assertEquals(List.of("1|one|10", "2|two|20"), freshRows());
    }

    @Test
    public void testRowLevelDeleteCommitMessagesPublishThroughFinishSink() throws Exception {
        Identifier pkId = Identifier.create(DB, "pk_target");
        assertTrue(metadata.createTable(null, create("create table " + CATALOG + "." + DB + ".pk_target"
                + " (id int not null, p varchar(20) not null, v int) primary key(id, p) partition by(p)"
                + " properties ('bucket'='2', 'file.format'='parquet', 'write-only'='true')")));
        FileStoreTable pkNative = (FileStoreTable) catalog.getTable(pkId);
        BatchWriteBuilder seedBuilder = pkNative.newBatchWriteBuilder();
        try (BatchTableWrite writer = seedBuilder.newWrite(); var commit = seedBuilder.newCommit()) {
            writer.write(row(1, "one", 10));
            writer.write(row(2, "one", 20));
            writer.write(row(3, "two", 30));
            commit.commit(writer.prepareCommit());
        }

        PaimonTable refreshedTable = ((PaimonTable) metadata.getTable(null, DB, "pk_target")).copyForWrite();
        PaimonSinkExtra deleteOp = PaimonSinkExtra.from(refreshedTable, APPEND, TPaimonDmlType.DELETE, Map.of(),
                "row_level_delete", "UTC");
        List<CommitMessage> deleteMessages;
        try (BatchTableWrite writer = ((FileStoreTable) catalog.getTable(pkId)).newBatchWriteBuilder().newWrite()) {
            writer.write(GenericRow.ofKind(RowKind.DELETE, 2, BinaryString.fromString("one"), 20));
            deleteMessages = writer.prepareCommit();
        }
        TSinkCommitInfo deleteReport = reportForTable((FileStoreTable) catalog.getTable(pkId), deleteOp, PRODUCER,
                deleteMessages);
        completeProducerReports(deleteOp, List.of(deleteReport));
        metadata.finishSink(DB, "pk_target", List.of(deleteReport), null, deleteOp, null);
        assertEquals(COMMITTED, deleteOp.getPublicationState());
        assertEquals(List.of("1|one|10", "3|two|30"), freshRowsFor(pkId));

        PaimonTable updateTable = ((PaimonTable) metadata.getTable(null, DB, "pk_target")).copyForWrite();
        PaimonSinkExtra updateOp = PaimonSinkExtra.from(updateTable, APPEND, TPaimonDmlType.UPDATE, Map.of(),
                "row_level_update", "UTC");
        List<CommitMessage> updateMessages;
        try (BatchTableWrite writer = ((FileStoreTable) catalog.getTable(pkId)).newBatchWriteBuilder().newWrite()) {
            writer.write(GenericRow.ofKind(RowKind.UPDATE_AFTER, 3, BinaryString.fromString("two"), 300));
            updateMessages = writer.prepareCommit();
        }
        TSinkCommitInfo updateReport = reportForTable((FileStoreTable) catalog.getTable(pkId), updateOp, PRODUCER,
                updateMessages);
        completeProducerReports(updateOp, List.of(updateReport));
        metadata.finishSink(DB, "pk_target", List.of(updateReport), null, updateOp, null);
        assertEquals(COMMITTED, updateOp.getPublicationState());
        assertEquals(List.of("1|one|10", "3|two|300"), freshRowsFor(pkId));
    }

    @Test
    public void testExecuteMetadataDeleteTruncatesPartitionsAndWholeTableAndChecksSchema() throws Exception {
        Identifier pkId = Identifier.create(DB, "pk_meta_delete");
        assertTrue(metadata.createTable(null, create("create table " + CATALOG + "." + DB + ".pk_meta_delete"
                + " (id int not null, dt date not null, region varchar(16) not null, v int)"
                + " primary key(id, dt, region) partition by(dt, region)"
                + " properties ('bucket'='2', 'file.format'='parquet', 'write-only'='true')")));

        int day1 = (int) LocalDate.of(2026, 10, 29).toEpochDay();
        int day2 = (int) LocalDate.of(2026, 10, 30).toEpochDay();
        FileStoreTable pkNative = (FileStoreTable) catalog.getTable(pkId);
        BatchWriteBuilder builder = pkNative.newBatchWriteBuilder();
        try (BatchTableWrite writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.write(GenericRow.of(1, day1, BinaryString.fromString("cn"), 10));
            writer.write(GenericRow.of(2, day1, BinaryString.fromString("us"), 20));
            writer.write(GenericRow.of(3, day2, BinaryString.fromString("cn"), 30));
            writer.write(GenericRow.of(4, day2, BinaryString.fromString("us"), 40));
            commit.commit(writer.prepareCommit());
        }

        ColumnRefOperator dtCol = new ColumnRefOperator(1, DateType.DATE, "dt", false);
        ColumnRefOperator regionCol = new ColumnRefOperator(2, VarcharType.VARCHAR, "region", false);
        ColumnRefOperator idCol = new ColumnRefOperator(3, IntegerType.INT, "id", false);

        // 1. Exact single partition delete: dt = '2026-10-29' AND region = 'cn'
        PaimonTable target1 = ((PaimonTable) metadata.getTable(null, DB, "pk_meta_delete")).copyForWrite();
        ScalarOperator singlePartPred = CompoundPredicateOperator.and(
                new BinaryPredicateOperator(BinaryType.EQ, dtCol,
                        ConstantOperator.createDate(LocalDateTime.of(2026, 10, 29, 0, 0, 0))),
                new BinaryPredicateOperator(BinaryType.EQ, regionCol, ConstantOperator.createVarchar("cn")));
        assertTrue(metadata.canDeleteUsingMetadata(target1, singlePartPred));
        assertFalse(metadata.canDeleteUsingMetadata(target1,
                new BinaryPredicateOperator(BinaryType.EQ, idCol, ConstantOperator.createInt(1))));
        metadata.executeMetadataDelete(target1, singlePartPred, null);
        assertEquals(List.of("2|2026-10-29|us|20", "3|2026-10-30|cn|30", "4|2026-10-30|us|40"),
                freshMultiPartRowsFor(pkId));

        // 2. Partial partition delete: dt = '2026-10-30' (truncates both cn and us under 2026-10-30)
        PaimonTable target2 = ((PaimonTable) metadata.getTable(null, DB, "pk_meta_delete")).copyForWrite();
        ScalarOperator partialPartPred = new BinaryPredicateOperator(BinaryType.EQ, dtCol,
                ConstantOperator.createDate(LocalDateTime.of(2026, 10, 30, 0, 0, 0)));
        assertTrue(metadata.canDeleteUsingMetadata(target2, partialPartPred));
        metadata.executeMetadataDelete(target2, partialPartPred, null);
        assertEquals(List.of("2|2026-10-29|us|20"), freshMultiPartRowsFor(pkId));

        // 3. Schema change between planning and execution must reject metadata delete
        PaimonTable staleTarget = ((PaimonTable) metadata.getTable(null, DB, "pk_meta_delete")).copyForWrite();
        catalog.alterTable(pkId, SchemaChange.setOption("file.compression", "zstd"), false);
        assertThrows(StarRocksConnectorException.class, () -> metadata.executeMetadataDelete(staleTarget, null, null));
        assertEquals(List.of("2|2026-10-29|us|20"), freshMultiPartRowsFor(pkId));

        // 4. Refresh FE metadata cache after external DDL, then verify cancelled statement never truncates
        metadata.refreshTable(DB, metadata.getTable(null, DB, "pk_meta_delete"), null, false);
        PaimonTable target3 = ((PaimonTable) metadata.getTable(null, DB, "pk_meta_delete")).copyForWrite();
        assertTrue(metadata.canDeleteUsingMetadata(target3, null));
        ConnectContext cancelled = new ConnectContext();
        StmtExecutor cancelledExecutor = mock(StmtExecutor.class);
        when(cancelledExecutor.isCancelled()).thenReturn(true);
        cancelled.setExecutor(cancelledExecutor);
        assertTrue(cancelled.isStatementCancelled());
        assertThrows(StarRocksConnectorException.class,
                () -> metadata.executeMetadataDelete(target3, partialPartPred, cancelled));
        assertThrows(StarRocksConnectorException.class,
                () -> metadata.executeMetadataDelete(target3, null, cancelled));
        assertEquals(List.of("2|2026-10-29|us|20"), freshMultiPartRowsFor(pkId));

        // 5. Whole-table metadata delete (predicate == null)
        metadata.executeMetadataDelete(target3, null, null);
        assertEquals(List.of(), freshMultiPartRowsFor(pkId));
    }

    private TSinkCommitInfo reportForTable(FileStoreTable table, PaimonSinkExtra operation, String producer,
                                           List<CommitMessage> messages) throws Exception {
        CommitMessageSerializer serializer = new CommitMessageSerializer();
        DataOutputSerializer output = new DataOutputSerializer(256);
        serializer.serializeList(messages, output);
        List<String> ownedFiles = new ArrayList<>();
        long rows = 0;
        for (CommitMessage message : messages) {
            for (var file : ((CommitMessageImpl) message).newFilesIncrement().newFiles()) {
                ownedFiles.add(table.store().pathFactory()
                        .createDataFilePathFactory(message.partition(), message.bucket())
                        .toPath(file).toString());
                rows += file.rowCount();
            }
        }
        TPaimonCommitInfo info = new TPaimonCommitInfo();
        info.setOperation_id(operation.getOperationId());
        info.setProducer_id(producer);
        info.setAttempt_id(0);
        info.setSerializer_version(serializer.getVersion());
        info.setCommit_messages(output.getCopyOfBuffer());
        info.setSchema_id(operation.getSchemaId());
        info.setTable_identity(operation.getTableIdentity());
        info.setRow_count(rows);
        info.setOwned_files(ownedFiles);
        info.setPrepare_complete(true);
        return new TSinkCommitInfo().setPaimon_commit_info(info);
    }

    private List<String> freshRowsFor(Identifier identifier) throws Exception {
        try (Catalog fresh = newCatalog()) {
            var read = fresh.getTable(identifier).newReadBuilder();
            List<String> result = new ArrayList<>();
            for (var split : read.newScan().plan().splits()) {
                try (var rows = new RecordReaderIterator<>(read.newRead().createReader(split))) {
                    while (rows.hasNext()) {
                        var row = rows.next();
                        result.add(row.getInt(0) + "|" + row.getString(1) + "|" + row.getInt(2));
                    }
                }
            }
            Collections.sort(result);
            return result;
        }
    }

    private List<String> freshMultiPartRowsFor(Identifier identifier) throws Exception {
        try (Catalog fresh = newCatalog()) {
            var read = fresh.getTable(identifier).newReadBuilder();
            List<String> result = new ArrayList<>();
            for (var split : read.newScan().plan().splits()) {
                try (var rows = new RecordReaderIterator<>(read.newRead().createReader(split))) {
                    while (rows.hasNext()) {
                        var row = rows.next();
                        result.add(row.getInt(0) + "|" + LocalDate.ofEpochDay(row.getInt(1)) + "|"
                                + row.getString(2) + "|" + row.getInt(3));
                    }
                }
            }
            Collections.sort(result);
            return result;
        }
    }

    private static byte[] convertV12MessageListToV13(byte[] listBytes) throws IOException {
        ByteBuffer in = ByteBuffer.wrap(listBytes);
        int count = in.getInt();
        ByteArrayOutputStream out = new ByteArrayOutputStream(listBytes.length + 16 * count);
        out.write(ByteBuffer.allocate(Integer.BYTES).putInt(count).array());
        assertEquals(1, count);
        byte[] single = new byte[in.remaining()];
        in.get(single);
        out.write(convertV12SingleMessageToV13(single));
        return out.toByteArray();
    }

    private static byte[] convertV12SingleMessageToV13(byte[] msg) throws IOException {
        ByteBuffer in = ByteBuffer.wrap(msg);
        ByteArrayOutputStream out = new ByteArrayOutputStream(msg.length + 16);
        int partitionSize = in.getInt();
        byte[] partitionBytes = new byte[partitionSize];
        in.get(partitionBytes);
        int bucket = in.getInt();
        byte hasTotalBuckets = in.get();
        Integer totalBuckets = hasTotalBuckets != 0 ? in.getInt() : null;

        out.write(ByteBuffer.allocate(Integer.BYTES).putInt(partitionSize).array());
        out.write(partitionBytes);
        out.write(ByteBuffer.allocate(Integer.BYTES).putInt(bucket).array());
        out.write(hasTotalBuckets);
        if (totalBuckets != null) {
            out.write(ByteBuffer.allocate(Integer.BYTES).putInt(totalBuckets).array());
        }

        // Convert the 6 DataFileMeta lists (newFiles, deletedFiles, changelogFiles, compactBefore,
        // compactAfter, compactChangelog) interleaved with empty data index lists (slots 3 and 4).
        for (int listIdx = 0; listIdx < 8; listIdx++) {
            int cnt = in.getInt();
            out.write(ByteBuffer.allocate(Integer.BYTES).putInt(cnt).array());
            if (listIdx == 3 || listIdx == 4) {
                assertEquals(0, cnt);
                continue;
            }
            for (int i = 0; i < cnt; i++) {
                int rowLen = in.getInt();
                byte[] row = new byte[rowLen];
                in.get(row);
                byte[] upgraded = appendNullField20ToDataFileMetaRow(row);
                out.write(ByteBuffer.allocate(Integer.BYTES).putInt(upgraded.length).array());
                out.write(upgraded);
            }
        }
        byte[] tail = new byte[in.remaining()];
        in.get(tail);
        out.write(tail);
        return out.toByteArray();
    }

    private static byte[] appendNullField20ToDataFileMetaRow(byte[] row) {
        final int fixedV12 = 8 + 20 * 8;
        final int[] varFields = {0, 3, 4, 5, 6, 11, 14, 16, 17, 19};
        byte[] out = new byte[row.length + 8];
        System.arraycopy(row, 0, out, 0, fixedV12);
        Arrays.fill(out, fixedV12, fixedV12 + 8, (byte) 0);
        System.arraycopy(row, fixedV12, out, fixedV12 + 8, row.length - fixedV12);
        // Bit 20 + 8 (HEADER_SIZE_IN_BITS=8) = bit 28 => byte 3, bit 4.
        out[3] |= 0x10;
        ByteBuffer le = ByteBuffer.wrap(out).order(ByteOrder.LITTLE_ENDIAN);
        for (int field : varFields) {
            int byteIdx = (field + 8) / 8;
            int bitIdx = (field + 8) % 8;
            if ((out[byteIdx] & (1 << bitIdx)) == 0) {
                long packed = le.getLong(8 + field * 8);
                if ((packed & (1L << 63)) == 0) {
                    long offset = packed >>> 32;
                    long length = packed & 0xffffffffL;
                    le.putLong(8 + field * 8, ((offset + 8L) << 32) | length);
                }
            }
        }
        return out;
    }


}
