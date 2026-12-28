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

import com.google.common.collect.Maps;
import com.starrocks.connector.ConnectorProperties;
import com.starrocks.connector.ConnectorType;
import com.starrocks.connector.HdfsEnvironment;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.thrift.TDeltaLakeColumnStats;
import com.starrocks.thrift.TDeltaLakeDataFile;
import com.starrocks.thrift.TSinkCommitInfo;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.engine.JsonHandler;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterable;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class DeltaLakeMetadataWriteTest {
    private final DeltaMetastoreOperations deltaOps = Mockito.mock(DeltaMetastoreOperations.class);
    private final DeltaLakeMetadata metadata = new DeltaLakeMetadata(new HdfsEnvironment(Maps.newHashMap()), "delta0",
            deltaOps, null, new ConnectorProperties(ConnectorType.DELTALAKE));

    private static Snapshot createTable(Engine engine, Path dir) {
        StructType schema = new StructType().add("id", IntegerType.INTEGER);
        TableManager.buildCreateTableTransaction(dir.toString(), schema, "test").build(engine)
                .commit(engine, CloseableIterable.emptyIterable());
        return TableManager.loadSnapshot(dir.toString()).build(engine);
    }

    private static TSinkCommitInfo commitInfo(String path, long rows) {
        TDeltaLakeDataFile file = new TDeltaLakeDataFile();
        file.setPath(path);
        file.setFile_size_in_bytes(10);
        file.setRecord_count(rows);
        TDeltaLakeColumnStats id = new TDeltaLakeColumnStats();
        id.setName("id");
        id.setNull_count(0);
        id.setMin_value("1");
        id.setMax_value("2");
        file.setColumn_stats(List.of(id));
        TSinkCommitInfo info = new TSinkCommitInfo();
        info.setDelta_lake_data_file(file);
        return info;
    }

    @Test
    public void testInvalidateCachedTableDropsTheSnapshot() {
        metadata.invalidateCachedTable("db", "tbl");
        Mockito.verify(deltaOps).invalidateTable("db", "tbl");
    }

    @Test
    public void testFinishSinkNeedsTheWriteContext() {
        assertThrows(StarRocksConnectorException.class,
                () -> metadata.finishSink("db", "tbl", List.of(commitInfo("a.parquet", 1)), null, "not a context",
                        null));
    }

    @Test
    public void testFinishSinkWithoutFilesCommitsNothing(@TempDir Path dir) {
        Engine engine = DefaultEngine.create(new Configuration());
        DeltaLakeSinkExtra extra = new DeltaLakeSinkExtra(dir.toString(),
                createTable(engine, dir), engine);

        metadata.finishSink("db", "tbl", null, null, extra, null);
        metadata.finishSink("db", "tbl", List.of(new TSinkCommitInfo()), null, extra, null);

        assertFalse(Files.exists(dir.resolve("_delta_log/00000000000000000001.json")));
        assertTrue(extra.canDeleteFiles());
        Mockito.verifyNoInteractions(deltaOps);
    }

    @Test
    public void testFinishSinkAppendsToTheLogAndInvalidatesTheCache(@TempDir Path dir) {
        Engine engine = DefaultEngine.create(new Configuration());
        DeltaLakeSinkExtra extra = new DeltaLakeSinkExtra(dir.toString(),
                createTable(engine, dir), engine);

        metadata.finishSink("db", "tbl", List.of(commitInfo("a.parquet", 2), commitInfo("b.parquet", 3)), null,
                extra, null);

        assertTrue(Files.exists(dir.resolve("_delta_log/00000000000000000001.json")));
        // the log entry may have been written: the data files must not be deleted any more
        assertFalse(extra.canDeleteFiles());
        Mockito.verify(deltaOps).invalidateTable("db", "tbl");
    }

    @Test
    public void testFinishSinkKeepsTheFilesDeletableAfterACleanFailure(@TempDir Path dir) {
        Engine engine = DefaultEngine.create(new Configuration());
        DeltaLakeSinkExtra extra = new DeltaLakeSinkExtra(dir.toString(),
                createTable(engine, dir), engine);

        // a file with no path is refused before anything is written
        DeltaLakeCommitException e = assertThrows(DeltaLakeCommitException.class,
                () -> metadata.finishSink("db", "tbl", List.of(commitInfo("", 1)), null, extra, null));
        assertFalse(e.isOutcomeUnknown());
        assertTrue(extra.canDeleteFiles());
        assertFalse(Files.exists(dir.resolve("_delta_log/00000000000000000001.json")));
        Mockito.verifyNoInteractions(deltaOps);
    }

    @Test
    public void testFinishSinkKeepsTheFilesWhenTheOutcomeIsUnknown(@TempDir Path dir) {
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
        DeltaLakeSinkExtra extra = new DeltaLakeSinkExtra(dir.toString(), snapshot, engine);

        DeltaLakeCommitException e = assertThrows(DeltaLakeCommitException.class,
                () -> metadata.finishSink("db", "tbl", List.of(commitInfo("a.parquet", 1)), null, extra, null));
        assertTrue(e.isOutcomeUnknown());
        assertFalse(extra.canDeleteFiles());
        // The commit may have landed, so the next read must load the table again.
        Mockito.verify(deltaOps).invalidateTable("db", "tbl");
    }

    @Test
    public void testAbortSinkDeletesTheUncommittedFiles(@TempDir Path dir) throws Exception {
        Engine engine = DefaultEngine.create(new Configuration());
        DeltaLakeSinkExtra extra = new DeltaLakeSinkExtra(dir.toString(),
                createTable(engine, dir), engine);
        Path data = Files.writeString(dir.resolve("a.parquet"), "x");
        Path other = Files.writeString(dir.resolve("b.parquet"), "y");

        metadata.abortSink("db", "tbl", List.of(commitInfo("a.parquet", 1), new TSinkCommitInfo()), extra, null);

        assertFalse(Files.exists(data));
        assertTrue(Files.exists(other));
    }

    @Test
    public void testAbortSinkKeepsTheFilesOfACommitThatMayHaveLanded(@TempDir Path dir) throws Exception {
        Engine engine = DefaultEngine.create(new Configuration());
        DeltaLakeSinkExtra extra = new DeltaLakeSinkExtra(dir.toString(),
                createTable(engine, dir), engine);
        extra.markCommitStarted();
        Path data = Files.writeString(dir.resolve("a.parquet"), "x");

        metadata.abortSink("db", "tbl", List.of(commitInfo("a.parquet", 1)), extra, null);

        assertTrue(Files.exists(data));
        assertEquals(dir.toString(), extra.getLocation());
    }

    @Test
    public void testAbortSinkIgnoresWhatItDoesNotKnow(@TempDir Path dir) throws Exception {
        Path data = Files.writeString(dir.resolve("a.parquet"), "x");
        metadata.abortSink("db", "tbl", List.of(commitInfo("a.parquet", 1)), "not a context", null);
        Engine engine = DefaultEngine.create(new Configuration());
        DeltaLakeSinkExtra extra = new DeltaLakeSinkExtra(dir.toString(), null, engine);
        metadata.abortSink("db", "tbl", null, extra, null);
        assertTrue(Files.exists(data));
    }
}
