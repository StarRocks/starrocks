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

import com.starrocks.connector.statistics.TableChangesSince;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.utils.FileStatus;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

// The commits after the last checkpoint tell appends (their files' record counts), data-preserving rewrites and
// anything else apart.
public class DeltaLakeChangesSinceAnalyzeTest {
    @TempDir
    Path dir;

    private final Engine engine = DefaultEngine.create(new Configuration(false));
    private final List<FileStatus> deltas = new ArrayList<>();

    @BeforeEach
    public void setUp() {
        deltas.clear();
    }

    private static String commitInfo(long timestamp, String operation) {
        return "{\"commitInfo\":{\"timestamp\":" + timestamp + ",\"operation\":\"" + operation + "\"}}";
    }

    private static String add(String path, boolean dataChange, Long records) {
        String stats = records == null ? "" : ",\"stats\":\"{\\\"numRecords\\\":" + records + "}\"";
        return "{\"add\":{\"path\":\"" + path + "\",\"partitionValues\":{},\"size\":1,\"modificationTime\":1,"
                + "\"dataChange\":" + dataChange + stats + "}}";
    }

    private static String remove(String path, boolean dataChange) {
        return "{\"remove\":{\"path\":\"" + path + "\",\"dataChange\":" + dataChange + "}}";
    }

    // a commit file the store wrote at fileTime
    private void commit(long fileTime, String... lines) throws IOException {
        Path file = dir.resolve(String.format("%020d.json", deltas.size()));
        Files.writeString(file, String.join("\n", lines) + "\n", StandardCharsets.UTF_8);
        deltas.add(FileStatus.of(file.toUri().toString(), Files.size(file), fileTime));
    }

    private TableChangesSince since(long analyzedAt) throws IOException {
        return DeltaLakeChangesSinceAnalyze.since(engine, deltas, analyzedAt);
    }

    @Test
    public void testAppendsAndRewrites() throws IOException {
        commit(100, commitInfo(100, "WRITE"), add("a", true, 10L));
        commit(200, commitInfo(200, "WRITE"), add("b", true, 20L), add("c", true, 5L));
        commit(300, commitInfo(300, "OPTIMIZE"), remove("b", false), remove("c", false), add("d", false, 25L));
        commit(400, commitInfo(400, "WRITE"), add("e", true, 40L));

        Assertions.assertEquals(65, since(150).appendedRows());
        Assertions.assertEquals(40, since(300).appendedRows());
        Assertions.assertTrue(since(400).isUnchanged());
        // ANALYZE before the first commit kept: the commits before it are not read
        Assertions.assertTrue(since(50).isUnknown());
    }

    @Test
    public void testDeleteIsUnknown() throws IOException {
        commit(100, commitInfo(100, "WRITE"), add("a", true, 10L));
        commit(200, commitInfo(200, "DELETE"), remove("a", true), add("b", true, 5L));
        Assertions.assertTrue(since(150).isUnknown());
        Assertions.assertTrue(since(200).isUnchanged());
    }

    @Test
    public void testMetadataChangeIsUnknown() throws IOException {
        commit(100, commitInfo(100, "WRITE"), add("a", true, 10L));
        commit(200, commitInfo(200, "SET TBLPROPERTIES"), "{\"metaData\":{\"id\":\"x\",\"format\":{\"provider\":"
                + "\"parquet\",\"options\":{}},\"schemaString\":\"{}\",\"partitionColumns\":[],\"configuration\":{}}}");
        Assertions.assertTrue(since(150).isUnknown());
    }

    @Test
    public void testFilesWithoutStatsUseOutputRows() throws IOException {
        commit(100, commitInfo(100, "WRITE"), add("a", true, 10L));
        commit(200, "{\"commitInfo\":{\"timestamp\":200,\"operation\":\"WRITE\","
                + "\"operationMetrics\":{\"numFiles\":\"1\",\"numOutputRows\":\"7\"}}}", add("b", true, null));
        Assertions.assertEquals(7, since(150).appendedRows());
        // neither the files nor the commit record the rows
        commit(300, commitInfo(300, "WRITE"), add("c", true, null));
        Assertions.assertTrue(since(150).isUnknown());
        Assertions.assertTrue(since(250).isUnknown());
    }

    @Test
    public void testInCommitTimestampWins() throws IOException {
        commit(100, commitInfo(100, "WRITE"), add("a", true, 10L));
        commit(500, "{\"commitInfo\":{\"timestamp\":500,\"inCommitTimestamp\":200,\"operation\":\"WRITE\"}}",
                add("b", true, 3L));
        Assertions.assertTrue(since(300).isUnchanged());
        Assertions.assertEquals(3, since(150).appendedRows());
    }

    // Without in-commit timestamps the commit file's time counts, not the writer's commitInfo.timestamp: a commit
    // that landed after ANALYZE is counted however early its writer stamped it
    @Test
    public void testFileTimeWithoutInCommitTimestamps() throws IOException {
        commit(100, commitInfo(100, "WRITE"), add("a", true, 10L));
        commit(300, commitInfo(120, "WRITE"), add("b", true, 3L));
        Assertions.assertEquals(3, since(200).appendedRows());
    }

    // A history longer than the planning thread reads is not told
    @Test
    public void testLongHistoryIsUnknown() throws IOException {
        for (int i = 0; i <= DeltaLakeChangesSinceAnalyze.MAX_COMMITS; i++) {
            commit(100 + i, commitInfo(100 + i, "WRITE"), add("f" + i, true, 1L));
        }
        Assertions.assertTrue(since(100).isUnknown());
        Assertions.assertEquals(DeltaLakeChangesSinceAnalyze.MAX_COMMITS - 1, since(100 + 1).appendedRows());
    }
}
