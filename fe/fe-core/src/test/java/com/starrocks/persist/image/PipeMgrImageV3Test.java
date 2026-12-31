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

import com.starrocks.common.Config;
import com.starrocks.common.Pair;
import com.starrocks.load.pipe.FilePipeSource;
import com.starrocks.load.pipe.Pipe;
import com.starrocks.load.pipe.PipeId;
import com.starrocks.load.pipe.PipeManager;
import com.starrocks.load.pipe.PipeTaskDesc;
import com.starrocks.load.pipe.filelist.FileListRepo;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.persist.proto.FilePipeSourcePB;
import com.starrocks.persist.proto.IndexEntryPB;
import com.starrocks.persist.proto.PipePB;
import com.starrocks.persist.proto.StringMapPB;
import com.starrocks.server.GlobalStateMgr;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.starrocks.common.jmockit.Deencapsulation.getField;
import static com.starrocks.common.jmockit.Deencapsulation.setField;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

public class PipeMgrImageV3Test {
    @TempDir
    Path tempDir;
    private GlobalStateMgr global;

    @BeforeEach
    public void setUp() {
        global = LoadImageTestSupport.global();
    }

    static Pipe pipe(long id, Pipe.State state) {
        Pipe pipe = GsonUtils.GSON.fromJson("""
                {
                  "name": "pipe-%d",
                  "id": {"dbId": 8, "id": %d},
                  "type": "FILE",
                  "state": "RUNNING",
                  "originSql": "insert into db.target select * from files('path'='s3://bucket/file','format'='parquet')",
                  "filePipeSource": {
                    "pipe_id": {"dbId": 8, "id": %d},
                    "path": "s3://bucket/file",
                    "format": "parquet",
                    "table_properties": {"path": "s3://bucket/file", "format": "parquet", "aws.s3.region": "region"},
                    "auto_ingest": false,
                    "batch_size": 12345,
                    "batch_files": 12,
                    "eos": true
                  },
                  "targetTable": {"tbl": "target", "fullDb": "db"},
                  "properties": {"poll_interval": "120", "auto_ingest": "false", "batch_size": "1048576",
                                 "batch_files": "7", "task.query_timeout": "123", "warehouse": "default_warehouse"},
                  "createdTime": 123456789,
                  "load_status": {"loadedFiles": 37, "loadedBytes": 4294967296, "loadingFiles": 9,
                                  "lastLoadedTime": 1000000},
                  "task_execution_variables": {"query_timeout": "1", "exec_mem_limit": "4294967296"}
                }
                """.formatted(id, id, id), Pipe.class);
        pipe.setState(state);
        return pipe;
    }

    private PipeManager restore(PipeManager source) throws Exception {
        Path path = LoadImageTestSupport.save(tempDir, source.getRepo()::save);
        PipeManager restored = new PipeManager();
        List<IndexEntryPB> sections = LoadImageTestSupport.load(path, restored.getRepo().getImageV3Loaders());
        assertEquals(310, sections.get(0).getType());
        assertEquals(source.getAllPipes().size(), sections.get(0).getNumEntries());
        assertEquals(0, sections.get(0).getManagerLength());
        return restored;
    }

    private static Pipe gsonCopy(Pipe source) {
        return GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(source), Pipe.class);
    }

    @Test
    public void testAllFieldsAndStatesMatchV2() throws Exception {
        PipeManager source = new PipeManager();
        for (Pipe.State state : Pipe.State.values()) {
            Pipe pipe = pipe(state.ordinal() + 1, state);
            LoadImageTestSupport.assertAllPersistedFieldsPresent(pipe);
            LoadImageTestSupport.assertAllPersistedFieldsPresent(pipe.getPipeSource());
            source.putPipe(pipe);
        }
        PipeManager expected = new PipeManager();
        LoadImageTestSupport.v2(source.getRepo()::save, expected.getRepo()::load);
        PipeManager restored = restore(source);
        for (Pipe value : expected.getAllPipes()) {
            Pipe actual = restored.getPipeById(value.getPipeId());
            GsonEquivalence.assertEquivalent(value, actual);
            assertEquals(123456789L, actual.getCreatedTime());
            assertEquals(120, actual.getPollIntervalSecond());
            assertEquals("123", actual.getTaskProperties().get("query_timeout"));
            assertEquals("default_warehouse", actual.getTaskProperties().get("warehouse"));
            assertFalse(actual.getFileRunner().isRecovered());
            assertFalse(actual.getFileRunner().isRunnable());
            assertTrue(actual.getFileRunner().getRunningTasks().isEmpty());
            assertEquals(value.getState(), actual.getState());
        }
        Map<Pair<Long, String>, PipeId> names = getField(restored, "nameToId");
        assertEquals(4, names.size());
        assertEquals(new PipeId(8, 1), names.get(Pair.create(8L, "pipe-1")));
        verifyNoInteractions(global.getEditLog());
    }

    @Test
    public void testLoadStatusClearsOnlyRuntimeCountersLikeV2() throws Exception {
        Pipe source = pipe(1, Pipe.State.RUNNING);
        source.getLoadStatus().loadingFiles = 11;
        source.getLoadStatus().lastLoadedTime = LocalDateTime.of(2020, 3, 4, 5, 6, 7);
        source.getLoadStatus().loadRows = 200;
        PipePB pb = PipePB.parseFrom(source.toProto().toByteArray());
        assertEquals(11, pb.getLoadStatus().getLoadingFiles());
        assertTrue(pb.getLoadStatus().hasLastLoadedTime());
        Pipe restored = Pipe.fromProto(pb);
        Pipe expected = gsonCopy(source);
        GsonEquivalence.assertEquivalent(expected, restored);
        assertEquals(37, restored.getLoadStatus().loadedFiles);
        assertEquals(4294967296L, restored.getLoadStatus().loadedBytes);
        assertEquals(0, restored.getLoadStatus().loadingFiles);
        assertEquals(0, restored.getLoadStatus().loadRows);
        assertNull(restored.getLoadStatus().lastLoadedTime);
        assertEquals(11, source.getLoadStatus().loadingFiles);
        assertNotNull(source.getLoadStatus().lastLoadedTime);
    }

    @Test
    public void testTransientTaskStateIsRebuiltWithoutJournalWrites() {
        Pipe source = pipe(1, Pipe.State.RUNNING);
        Map<Long, PipeTaskDesc> tasks = getField(source.getFileRunner(), "runningTasks");
        tasks.put(9L, mock(PipeTaskDesc.class));
        setField(source.getFileRunner(), "recovered", true);
        setField(source.getFileRunner(), "failedTaskExecutionCount", 8);
        source.getFileRunner().setLastPolledTime(1234);
        source.getLastErrorInfo().errorMessage = "previous leader error";
        source.getLastErrorInfo().errorTime = LocalDateTime.now();
        Pipe restored = Pipe.fromProto(source.toProto());
        assertNotSame(source.getFileRunner(), restored.getFileRunner());
        assertTrue(restored.getFileRunner().getRunningTasks().isEmpty());
        assertFalse(restored.getFileRunner().isRecovered());
        assertEquals(0, restored.getFileRunner().getFailedTaskExecutionCount());
        assertEquals(0, restored.getFileRunner().getLastPolledTime());
        assertNull(restored.getLastErrorInfo().errorMessage);
        assertNull(restored.getLastErrorInfo().errorTime);
        assertNotSame(source.getLastErrorInfo(), restored.getLastErrorInfo());
        assertNotSame(getField(source, "lock"), getField(restored, "lock"));
        verifyNoInteractions(global.getEditLog());
    }

    @Test
    public void testFileRepoRebuiltAndBoundToRestoredParentPipeId() {
        Pipe source = pipe(1, Pipe.State.SUSPEND);
        PipePB pb = source.toProto().toBuilder().setPipeSource(source.toProto().getPipeSource().toBuilder()
                .setPipeId(new PipeId(999, 888).toProto())).build();
        Pipe restored = Pipe.fromProto(pb);
        FileListRepo repo = restored.getPipeSource().getFileListRepo();
        assertNotNull(repo);
        assertNotSame(source.getPipeSource().getFileListRepo(), repo);
        assertEquals(new PipeId(8, 1), getField(repo, "pipeId"));
        assertEquals(new PipeId(8, 1), getField(restored.getPipeSource(), "pipeId"));
        assertEquals("s3://bucket/file", restored.getPipeSource().getPath());
        assertEquals("parquet", restored.getPipeSource().getFormat());
    }

    @Test
    public void testPropertiesOverridePersistedSourceAndTaskDefaultsAsV2() {
        PipePB pb = pipe(1, Pipe.State.RUNNING).toProto();
        pb = pb.toBuilder().setPipeSource(pb.getPipeSource().toBuilder().setAutoIngest(true)
                .setBatchSize(1).setBatchFiles(2)).build();
        Pipe restored = Pipe.fromProto(pb);
        assertFalse(restored.getPipeSource().getAutoIngest());
        assertEquals(1048576L, restored.getPipeSource().getBatchSize());
        assertEquals(7L, restored.getPipeSource().getBatchFiles());
        assertEquals("123", restored.getTaskProperties().get("query_timeout"));
        restored.processProperties(Map.of("poll_interval", "300", "task.query_timeout", "456"));
        assertEquals(300, restored.getPollIntervalSecond());
        assertEquals("456", restored.getTaskProperties().get("query_timeout"));
        restored.getPipeSource().getTableProperties().put("new_property", "new_value");
        assertEquals("new_value", restored.getPipeSource().getTableProperties().get("new_property"));
    }

    @Test
    public void testEmptyPropertiesPreserveV2RecoveryDefaults() {
        Pipe source = pipe(1, Pipe.State.RUNNING);
        source.getProperties().clear();
        Pipe expected = gsonCopy(source);
        Pipe restored = Pipe.fromProto(source.toProto());
        GsonEquivalence.assertEquivalent(expected, restored);
        assertEquals(Config.pipe_default_poll_interval_s, expected.getPollIntervalSecond());
        assertEquals(Config.pipe_default_poll_interval_s, restored.getPollIntervalSecond());
        assertEquals(1048576L, restored.getPipeSource().getBatchSize());
    }

    @Test
    public void testRecoveryReenablesSchedulingOnlyForRunningPipes() {
        for (Pipe.State state : Pipe.State.values()) {
            Pipe restored = Pipe.fromProto(pipe(1, state).toProto());
            FileListRepo repo = mock(FileListRepo.class);
            when(repo.listFilesByState(FileListRepo.PipeFileState.LOADING, -1)).thenReturn(List.of());
            setField(restored.getPipeSource(), "fileListRepo", repo);
            assertFalse(restored.getFileRunner().isRunnable());
            restored.getFileRunner().recovery();
            assertTrue(restored.getFileRunner().isRecovered());
            assertEquals(state == Pipe.State.RUNNING, restored.getFileRunner().isRunnable());
            restored.getFileRunner().recovery();
            verify(repo).listFilesByState(FileListRepo.PipeFileState.LOADING, -1);
            restored.getFileRunner().resetForLeaderHandoff();
            assertFalse(restored.getFileRunner().isRecovered());
        }
    }

    @Test
    public void testFileSourceNullEmptyAndZeroValues() {
        FilePipeSource source = new FilePipeSource("", "", new HashMap<>());
        source.initPipeId(new PipeId(0, 0));
        source.setBatchFiles(0);
        source.setBatchSize(0);
        source.setAutoIngest(false);
        FilePipeSource restored = FilePipeSource.fromProto(source.toProto());
        GsonEquivalence.assertEquivalent(source, restored);
        assertEquals(0, restored.getBatchFiles());
        assertEquals(0, restored.getBatchSize());
        assertFalse(restored.getAutoIngest());
        restored.getTableProperties().put("key", "value");
        assertTrue(source.getTableProperties().isEmpty());
        FilePipeSource absent = FilePipeSource.fromProto(FilePipeSourcePB.getDefaultInstance());
        assertNull(absent.getPath());
        assertNull(absent.getFormat());
        assertNull(absent.getTableProperties());
        assertNull(getField(absent.getFileListRepo(), "pipeId"));
    }

    @Test
    public void testUnknownStateAndInvalidPropertiesPreventPipeExecution() {
        PipePB pb = pipe(1, Pipe.State.RUNNING).toProto();
        assertEquals(Pipe.State.ERROR, Pipe.fromProto(pb.toBuilder().setStateValue(900).build()).getState());
        assertNull(Pipe.fromProto(pb.toBuilder().setTypeValue(901).build()));
        for (PipePB invalid : List.of(pb.toBuilder().clearPipeSource().build(), pb.toBuilder().clearId().build(),
                pb.toBuilder().clearTargetTable().build())) {
            assertThrows(IllegalArgumentException.class, () -> Pipe.fromProto(invalid));
        }
        for (String property : List.of("unsupported", "poll_interval")) {
            assertEquals(Pipe.State.SUSPEND, Pipe.fromProto(pb.toBuilder()
                    .setProperties(StringMapPB.newBuilder().putValues(property, "bad")).build()).getState());
        }
    }

    @Test
    public void testUnknownPipeTypeDoesNotReachLeaderScheduling() throws Exception {
        PipePB healthy = pipe(2, Pipe.State.SUSPEND).toProto();
        PipePB unknown = pipe(1, Pipe.State.RUNNING).toProto().toBuilder().setTypeValue(901).clearPipeSource().build();
        Path file = LoadImageTestSupport.entries(tempDir, SectionId.PIPE_MGR, List.of(unknown, healthy));
        PipeManager restored = new PipeManager();
        LoadImageTestSupport.load(file, restored.getRepo().getImageV3Loaders());
        assertEquals(1, restored.getFileRunners().size());
        Pipe valid = restored.getPipeById(new PipeId(8, 2));
        setField(valid.getPipeSource(), "fileListRepo", mock(FileListRepo.class));
        restored.getScheduleHandlers().get(0).runCycle(1);
        assertTrue(valid.getFileRunner().isRecovered());
    }

    @Test
    public void testMalformedPropertiesFollowTheRecoveryPolicyForEachPipe() throws Exception {
        Path image = LoadImageTestSupport.entries(tempDir, SectionId.PIPE_MGR, List.of(
                pipe(1, Pipe.State.RUNNING).toProto().toBuilder()
                        .setProperties(StringMapPB.newBuilder().putValues("auto_ingest", "invalid")).build(),
                pipe(2, Pipe.State.RUNNING).toProto().toBuilder()
                        .setProperties(StringMapPB.newBuilder().putValues("batch_size", "invalid")).build(),
                pipe(3, Pipe.State.RUNNING).toProto()));
        PipeManager restored = new PipeManager();
        LoadImageTestSupport.load(image, restored.getRepo().getImageV3Loaders());
        assertEquals(Pipe.State.SUSPEND, restored.getPipeById(new PipeId(8, 1)).getState());
        Pipe fallback = restored.getPipeById(new PipeId(8, 2));
        assertEquals(Pipe.State.RUNNING, fallback.getState());
        assertEquals(Pipe.DEFAULT_BATCH_SIZE, fallback.getPipeSource().getBatchSize());
        assertEquals("invalid", fallback.getProperties().get("batch_size"));
        assertTrue(fallback.getLastErrorJson().contains("is ignored and the default 1GB is used"));
        assertEquals(Pipe.State.RUNNING, restored.getPipeById(new PipeId(8, 3)).getState());
    }

    @Test
    public void testPipePropertiesAndTaskVariablesRemainCaseInsensitive() {
        PipePB image = pipe(1, Pipe.State.RUNNING).toProto().toBuilder()
                .setProperties(StringMapPB.newBuilder().putValues("Task.Query_Timeout", "12"))
                .setTaskExecutionVariables(StringMapPB.newBuilder().putValues("Query_Timeout", "10")).build();
        Pipe restored = Pipe.fromProto(image);
        assertEquals("12", restored.getProperties().get("task.query_timeout"));
        assertEquals("12", restored.getTaskProperties().get("QUERY_TIMEOUT"));
        restored.processProperties(Map.of("TASK.QUERY_TIMEOUT", "14"));
        assertEquals(1, restored.getProperties().size());
        assertEquals(1, restored.getTaskProperties().size());
        assertEquals("14", restored.getProperties().get("Task.Query_Timeout"));
        assertEquals("14", restored.getTaskProperties().get("Query_Timeout"));
    }

    @Test
    public void testIndependentPipesRemainSeparateEntriesAndNameIndexCanBeRemoved() throws Exception {
        PipeManager source = new PipeManager();
        for (int i = 1; i <= 1024; i++) {
            source.putPipe(pipe(i, Pipe.State.SUSPEND));
        }
        PipeManager restored = restore(source);
        assertEquals(1024, restored.getAllPipes().size());
        assertEquals(1024, restored.getAllPipesOfDb(8).size());
        Pipe last = restored.getPipeById(new PipeId(8, 1024));
        restored.removePipe(last);
        assertNull(restored.getPipeById(last.getPipeId()));
        Map<Pair<Long, String>, PipeId> names = getField(restored, "nameToId");
        assertFalse(names.containsKey(last.getDbAndName()));
        assertEquals(1023, names.size());
    }

    @Test
    public void testEmptyImageRetainsExistingPipesLikeV2() throws Exception {
        PipeManager restored = new PipeManager();
        restored.putPipe(pipe(1, Pipe.State.SUSPEND));
        Path path = LoadImageTestSupport.save(tempDir, new PipeManager().getRepo()::save);
        LoadImageTestSupport.load(path, restored.getRepo().getImageV3Loaders());
        assertEquals(1, restored.getAllPipes().size());
        assertEquals("pipe-1", restored.getPipeById(new PipeId(8, 1)).getName());
    }

    @Test
    public void sparseSourceRetainsBatchDefaultsAndExplicitZerosSurviveRewriting() {
        FilePipeSource defaults = FilePipeSource.fromProto(FilePipeSourcePB.getDefaultInstance());
        assertTrue(defaults.getAutoIngest());
        assertEquals(Pipe.DEFAULT_BATCH_SIZE, defaults.getBatchSize());
        assertEquals(Pipe.DEFAULT_BATCH_FILES, defaults.getBatchFiles());

        FilePipeSourcePB zero = FilePipeSourcePB.newBuilder().setAutoIngest(false).setBatchSize(0).setBatchFiles(0).build();
        FilePipeSourcePB saved = FilePipeSource.fromProto(zero).toProto();
        assertTrue(saved.hasAutoIngest());
        assertFalse(saved.getAutoIngest());
        assertTrue(saved.hasBatchSize());
        assertEquals(0L, saved.getBatchSize());
        assertTrue(saved.hasBatchFiles());
        assertEquals(0L, saved.getBatchFiles());
    }
}
