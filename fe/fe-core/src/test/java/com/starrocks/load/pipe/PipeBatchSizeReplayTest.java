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

import com.starrocks.catalog.TableName;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

class PipeBatchSizeReplayTest {

    @Test
    void testImageRestoreKeepsDeserializedBatchSizeWhenStoredStringOverflows() {
        FilePipeSource source = new FilePipeSource("s3://bucket/path", "csv", new HashMap<>());
        source.setBatchSize(0L);
        Pipe pipe = newPipe(source);

        Map<String, String> properties = new HashMap<>();
        properties.put("batch_size", "17179869184G");
        pipe.restorePersistedProperties(properties);

        Assertions.assertEquals(0L, source.getBatchSize());
        Assertions.assertEquals("17179869184G", pipe.getProperties().get("batch_size"));
    }

    @Test
    void testAlterReplayAppliesTheWrappedValueInsteadOfThePreviousBatchSize() {
        FilePipeSource source = new FilePipeSource("s3://bucket/path", "csv", new HashMap<>());
        source.setBatchSize(Pipe.DEFAULT_BATCH_SIZE);
        Pipe pipe = newPipe(source);

        Map<String, String> properties = new HashMap<>();
        properties.put("batch_size", "17179869184G");
        pipe.replayAlterProperties(properties);

        Assertions.assertEquals(0L, source.getBatchSize());
    }

    @Test
    void testStatementPathStillRejectsAnOverflowingBatchSize() {
        FilePipeSource source = new FilePipeSource("s3://bucket/path", "csv", new HashMap<>());
        source.setBatchSize(Pipe.DEFAULT_BATCH_SIZE);
        Pipe pipe = newPipe(source);

        Map<String, String> properties = new HashMap<>();
        properties.put("batch_size", "17179869184G");
        Assertions.assertThrows(RuntimeException.class, () -> pipe.processProperties(properties));
        Assertions.assertEquals(Pipe.DEFAULT_BATCH_SIZE, source.getBatchSize());
    }

    @Test
    void testReplayStillAppliesABatchSizeThatFits() {
        FilePipeSource source = new FilePipeSource("s3://bucket/path", "csv", new HashMap<>());
        source.setBatchSize(1L);
        Pipe pipe = newPipe(source);

        Map<String, String> properties = new HashMap<>();
        properties.put("batch_size", "2MB");
        pipe.replayAlterProperties(properties);

        Assertions.assertEquals(2L * 1024 * 1024, source.getBatchSize());
    }

    @Test
    void testImageRestoreRejectsAUnitWhoseTextMentionsOverflow() {
        FilePipeSource source = new FilePipeSource("s3://bucket/path", "csv", new HashMap<>());
        source.setBatchSize(5L);
        Pipe pipe = newPipe(source);

        Map<String, String> properties = new HashMap<>();
        properties.put("batch_size", "1data volume overflow");
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> pipe.restorePersistedProperties(properties));
        Assertions.assertEquals(5L, source.getBatchSize());
    }

    @Test
    void testReplayStillRejectsAMalformedBatchSize() {
        FilePipeSource source = new FilePipeSource("s3://bucket/path", "csv", new HashMap<>());
        source.setBatchSize(1L);
        Pipe pipe = newPipe(source);

        Map<String, String> properties = new HashMap<>();
        properties.put("batch_size", "abc");
        Assertions.assertThrows(RuntimeException.class, () -> pipe.replayAlterProperties(properties));
        Assertions.assertEquals(1L, source.getBatchSize());
    }

    private static Pipe newPipe(FilePipeSource source) {
        return new Pipe(new PipeId(1, 2), "p", new TableName("db", "t"), source,
                "insert into t select * from files()");
    }
}
