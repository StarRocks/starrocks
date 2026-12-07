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

package com.starrocks.load.pipe;

import com.starrocks.analysis.TableName;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

class PipeBatchSizeReplayTest {

    private static final String OVERFLOWING = "17179869184G";

    @Test
    void testImageRoundTripUsesTheDefaultForAnOverflowingBatchSize() {
        FilePipeSource source = new FilePipeSource("s3://bucket/path", "csv", new HashMap<>());
        // What an older FE stored: the raw string and the wrapped product.
        source.setBatchSize(0L);
        Pipe pipe = newPipe(source);
        pipe.getProperties().put("batch_size", OVERFLOWING);

        Pipe loaded = Pipe.fromJson(pipe.toJson());

        Assertions.assertEquals(Pipe.DEFAULT_BATCH_SIZE, loaded.getPipeSource().getBatchSize());
        Assertions.assertEquals(OVERFLOWING, loaded.getProperties().get("batch_size"));
        Assertions.assertNotNull(loaded.getIgnoredBatchSizeError());
        Assertions.assertTrue(loaded.getLastErrorJson().contains("is ignored and the default 1GB is used"));
        Assertions.assertFalse(loaded.toJson().contains("ignoredBatchSizeError"));
    }

    @Test
    void testAlterReplayUsesTheDefaultForAnOverflowingBatchSize() {
        FilePipeSource source = new FilePipeSource("s3://bucket/path", "csv", new HashMap<>());
        source.setBatchSize(2L * 1024 * 1024);
        Pipe pipe = newPipe(source);

        pipe.replayProperties(Map.of("batch_size", OVERFLOWING));

        Assertions.assertEquals(Pipe.DEFAULT_BATCH_SIZE, source.getBatchSize());
        Assertions.assertEquals(OVERFLOWING, pipe.getProperties().get("batch_size"));
        Assertions.assertNotNull(pipe.getIgnoredBatchSizeError());
    }

    @Test
    void testValidAlterClearsTheIgnoredBatchSizeError() {
        FilePipeSource source = new FilePipeSource("s3://bucket/path", "csv", new HashMap<>());
        Pipe pipe = newPipe(source);
        pipe.replayProperties(Map.of("batch_size", OVERFLOWING));
        Assertions.assertNotNull(pipe.getIgnoredBatchSizeError());

        pipe.processProperties(Map.of("batch_size", "2MB"));

        Assertions.assertEquals(2L * 1024 * 1024, source.getBatchSize());
        Assertions.assertNull(pipe.getIgnoredBatchSizeError());
        Assertions.assertNull(pipe.getLastErrorJson());
    }

    @Test
    void testReplayOfAValidAlterAlsoClearsTheError() {
        FilePipeSource source = new FilePipeSource("s3://bucket/path", "csv", new HashMap<>());
        Pipe pipe = newPipe(source);
        pipe.replayProperties(Map.of("batch_size", OVERFLOWING));

        pipe.replayProperties(Map.of("batch_size", "2MB"));

        Assertions.assertEquals(2L * 1024 * 1024, source.getBatchSize());
        Assertions.assertNull(pipe.getIgnoredBatchSizeError());
    }

    @Test
    void testLastErrorShowsTheIgnoredBatchSizeAndTheRuntimeError() {
        FilePipeSource source = new FilePipeSource("s3://bucket/path", "csv", new HashMap<>());
        Pipe pipe = newPipe(source);
        pipe.replayProperties(Map.of("batch_size", OVERFLOWING));
        pipe.recordPipeError("poll from source failed: boom");

        String lastError = pipe.getLastErrorJson();

        Assertions.assertTrue(lastError.contains("is ignored and the default 1GB is used"));
        Assertions.assertTrue(lastError.contains("poll from source failed: boom"));
    }

    @Test
    void testStatementPathStillRejectsAnOverflowingBatchSize() {
        FilePipeSource source = new FilePipeSource("s3://bucket/path", "csv", new HashMap<>());
        source.setBatchSize(Pipe.DEFAULT_BATCH_SIZE);
        Pipe pipe = newPipe(source);

        Map<String, String> properties = Map.of("batch_size", OVERFLOWING);
        Assertions.assertThrows(RuntimeException.class, () -> pipe.processProperties(properties));
        Assertions.assertEquals(Pipe.DEFAULT_BATCH_SIZE, source.getBatchSize());
    }

    @Test
    void testReplayUsesTheDefaultForAMalformedBatchSize() {
        FilePipeSource source = new FilePipeSource("s3://bucket/path", "csv", new HashMap<>());
        source.setBatchSize(1L);
        Pipe pipe = newPipe(source);

        pipe.replayProperties(Map.of("batch_size", "abc"));

        Assertions.assertEquals(Pipe.DEFAULT_BATCH_SIZE, source.getBatchSize());
        Assertions.assertNotNull(pipe.getIgnoredBatchSizeError());
    }

    private static Pipe newPipe(FilePipeSource source) {
        return new Pipe(new PipeId(1, 2), "p", new TableName("db", "t"), source,
                "insert into t select * from files()");
    }
}
