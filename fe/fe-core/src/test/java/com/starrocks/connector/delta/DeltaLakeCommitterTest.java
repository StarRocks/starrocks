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

import com.starrocks.thrift.TDeltaLakeColumnStats;
import com.starrocks.thrift.TDeltaLakeDataFile;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.engine.JsonHandler;
import io.delta.kernel.exceptions.CommitStateUnknownException;
import io.delta.kernel.exceptions.ConcurrentWriteException;
import io.delta.kernel.exceptions.MaxCommitRetryLimitReachedException;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterable;
import io.delta.kernel.utils.CloseableIterator;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class DeltaLakeCommitterTest {

    @Test
    public void testClassifyKeepsFilesWhenTheOutcomeIsUnknown() {
        // an attempt to write the log entry ended without a known result
        DeltaLakeCommitException ambiguous = DeltaLakeCommitter.classify(new RuntimeException("timeout"), true);
        assertTrue(ambiguous.isOutcomeUnknown());
        assertEquals("commit_outcome_unknown", ambiguous.getReason());
        assertTrue(ambiguous.getMessage().contains("outcome unknown"));

        // even the conflict exceptions leave the outcome unknown after an ambiguous attempt
        assertTrue(DeltaLakeCommitter.classify(new ConcurrentWriteException("race"), true).isOutcomeUnknown());

        // Kernel's own unknown-state exception
        assertTrue(DeltaLakeCommitter.classify(Mockito.mock(CommitStateUnknownException.class), false)
                .isOutcomeUnknown());
    }

    @Test
    public void testClassifyAllowsDeletionAfterACleanFailure() {
        DeltaLakeCommitException conflict = DeltaLakeCommitter.classify(new ConcurrentWriteException("race"), false);
        assertFalse(conflict.isOutcomeUnknown());
        assertEquals("conflict", conflict.getReason());

        DeltaLakeCommitException exhausted = DeltaLakeCommitter.classify(
                new MaxCommitRetryLimitReachedException(1, 3, new RuntimeException("lost")), false);
        assertFalse(exhausted.isOutcomeUnknown());
        assertEquals("conflict", exhausted.getReason());

        assertFalse(DeltaLakeCommitter.classify(new IllegalStateException("bad"), false).isOutcomeUnknown());
    }

    @Test
    public void testTrackingJsonHandlerOnlyTreatsFileAlreadyExistsAsClean() throws Exception {
        JsonHandler delegate = Mockito.mock(JsonHandler.class);
        java.util.concurrent.atomic.AtomicBoolean flag = new java.util.concurrent.atomic.AtomicBoolean();
        DeltaLakeCommitter.TrackingJsonHandler handler = new DeltaLakeCommitter.TrackingJsonHandler(delegate, flag);

        Mockito.doThrow(new RuntimeException("wrapped", new FileAlreadyExistsException("v1.json")))
                .when(delegate).writeJsonFileAtomically(Mockito.anyString(), Mockito.any(), Mockito.anyBoolean());
        assertThrows(RuntimeException.class, () -> handler.writeJsonFileAtomically("v1.json", null, false));
        assertFalse(flag.get());

        Mockito.doThrow(new IOException("connection reset"))
                .when(delegate).writeJsonFileAtomically(Mockito.anyString(), Mockito.any(), Mockito.anyBoolean());
        assertThrows(IOException.class, () -> handler.writeJsonFileAtomically("v1.json", null, false));
        assertTrue(flag.get());
    }

    @Test
    public void testTrackingJsonHandlerRecordsAWriteThatSucceeded() throws Exception {
        // A failure inside Kernel after the log entry was written must not let the files be deleted.
        JsonHandler delegate = Mockito.mock(JsonHandler.class);
        java.util.concurrent.atomic.AtomicBoolean flag = new java.util.concurrent.atomic.AtomicBoolean();
        DeltaLakeCommitter.TrackingJsonHandler handler = new DeltaLakeCommitter.TrackingJsonHandler(delegate, flag);

        handler.writeJsonFileAtomically("v1.json", null, false);
        assertTrue(flag.get());
        assertTrue(DeltaLakeCommitter.classify(new IllegalStateException("after the write"), flag.get())
                .isOutcomeUnknown());
    }

    private static TDeltaLakeDataFile file(String path, long rows) {
        TDeltaLakeDataFile file = new TDeltaLakeDataFile();
        file.setPath(path);
        file.setFile_size_in_bytes(123);
        file.setRecord_count(rows);
        TDeltaLakeColumnStats id = new TDeltaLakeColumnStats();
        id.setName("id");
        id.setNull_count(0);
        id.setMin_value("1");
        id.setMax_value("9");
        file.setColumn_stats(List.of(id));
        return file;
    }

    private static Snapshot createTable(Engine engine, Path dir) {
        StructType schema = new StructType().add("id", IntegerType.INTEGER).add("name", StringType.STRING);
        TableManager.buildCreateTableTransaction(dir.toString(), schema, "test").build(engine)
                .commit(engine, CloseableIterable.emptyIterable());
        return TableManager.loadSnapshot(dir.toString()).build(engine);
    }

    @Test
    public void testWriterFeaturesComeFromTheProtocol(@TempDir Path dir) {
        Engine engine = DefaultEngine.create(new Configuration());
        StructType schema = new StructType().add("id", IntegerType.INTEGER);
        TableManager.buildCreateTableTransaction(dir.toString(), schema, "test")
                .withTableProperties(Map.of("delta.feature.materializePartitionColumns", "supported"))
                .build(engine).commit(engine, CloseableIterable.emptyIterable());
        Snapshot snapshot = TableManager.loadSnapshot(dir.toString()).build(engine);

        assertTrue(snapshot.getTableProperties().isEmpty());
        assertTrue(DeltaUtils.getWriterFeatures(snapshot).contains("materializePartitionColumns"));
    }

    @Test
    public void testCommitWritesAnAppendToTheLog(@TempDir Path dir) throws Exception {
        Engine engine = DefaultEngine.create(new Configuration());
        Snapshot snapshot = createTable(engine, dir);
        AtomicInteger beforeCommit = new AtomicInteger();

        DeltaLakeCommitter.Result result = DeltaLakeCommitter.commit(engine, snapshot,
                List.of(file("a b/100%25.parquet", 3), file("c.parquet", 4)), 3, 1000L, beforeCommit::incrementAndGet);

        assertEquals(1, beforeCommit.get());
        assertEquals(1L, result.getCommittedVersion());
        assertEquals(0L, result.getReadVersion());
        assertEquals(2, result.getFiles());
        assertEquals(7L, result.getRows());
        assertEquals(246L, result.getBytes());

        String log = Files.readString(dir.resolve("_delta_log/00000000000000000001.json"), StandardCharsets.UTF_8);
        List<String> adds = log.lines().filter(line -> line.contains("\"add\"")).collect(Collectors.toList());
        assertEquals(2, adds.size());
        // Kernel makes the reported path a URI path: the space and the percent sign are encoded
        assertTrue(adds.get(0).contains("a%20b/100%2525.parquet"), adds.get(0));
        assertTrue(adds.get(0).contains("numRecords\\\":3"), adds.get(0));
        assertTrue(adds.get(0).contains("minValues\\\":{\\\"id\\\":1}"), adds.get(0));
        assertTrue(adds.get(0).contains("maxValues\\\":{\\\"id\\\":9}"), adds.get(0));
        assertTrue(adds.get(1).contains("\"path\":\"c.parquet\""), adds.get(1));
    }

    @Test
    public void testNothingIsWrittenWhenTheFilesCannotBePrepared(@TempDir Path dir) {
        Engine engine = DefaultEngine.create(new Configuration());
        Snapshot snapshot = createTable(engine, dir);
        TDeltaLakeDataFile bad = file("", 1);
        AtomicInteger beforeCommit = new AtomicInteger();

        DeltaLakeCommitException e = assertThrows(DeltaLakeCommitException.class, () -> DeltaLakeCommitter.commit(
                engine, snapshot, List.of(bad), 3, 1000L, beforeCommit::incrementAndGet));
        assertFalse(e.isOutcomeUnknown());
        assertEquals(0, beforeCommit.get());
        assertFalse(Files.exists(dir.resolve("_delta_log/00000000000000000001.json")));
    }

    @Test
    public void testAnIoErrorWhileWritingTheLogEntryKeepsTheFiles(@TempDir Path dir) {
        Engine real = DefaultEngine.create(new Configuration());
        Snapshot snapshot = createTable(real, dir);
        JsonHandler failing = Mockito.mock(JsonHandler.class, invocation -> {
            if (invocation.getMethod().getName().equals("writeJsonFileAtomically")) {
                throw new IOException("connection reset");
            }
            return invocation.getMethod().invoke(real.getJsonHandler(), invocation.getArguments());
        });
        Engine engine = Mockito.mock(Engine.class, invocation -> invocation.getMethod().getName()
                .equals("getJsonHandler") ? failing : invocation.getMethod().invoke(real, invocation.getArguments()));

        DeltaLakeCommitException e = assertThrows(DeltaLakeCommitException.class, () -> DeltaLakeCommitter.commit(
                engine, snapshot, List.of(file("a.parquet", 1)), 3, 1000L, () -> { }));
        assertTrue(e.isOutcomeUnknown(), e.getMessage());
    }

    @Test
    public void testIteratorOfIsAnIterator() throws Exception {
        try (CloseableIterator<String> it = DeltaLakeCommitter.iteratorOf(List.of("x", "y").iterator())) {
            assertEquals(List.of("x", "y"), it.toInMemoryList());
        }
    }
    @Test
    public void testCommitWritesACheckpointWhenOneIsDue(@TempDir Path dir) throws Exception {
        Engine engine = DefaultEngine.create(new Configuration());
        createTable(engine, dir);
        // Kernel asks for a checkpoint every delta.checkpointInterval (10) versions.
        for (int i = 1; i <= 10; i++) {
            Snapshot snapshot = TableManager.loadSnapshot(dir.toString()).build(engine);
            DeltaLakeCommitter.commit(engine, snapshot, List.of(file("f" + i + ".parquet", 1)), 3, 1000L, () -> {
            });
        }
        assertTrue(Files.exists(dir.resolve("_delta_log/00000000000000000010.checkpoint.parquet")));
        assertFalse(Files.exists(dir.resolve("_delta_log/00000000000000000009.checkpoint.parquet")));
    }
}
