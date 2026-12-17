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

package com.starrocks.connector.iceberg;

import com.starrocks.connector.exception.StarRocksConnectorException;
import org.apache.iceberg.MetadataParser;
import org.apache.iceberg.io.CloseableIterator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class AsyncIterableTest {
    private final ScheduledExecutorService producer = Executors.newSingleThreadScheduledExecutor();

    @AfterEach
    public void tearDown() {
        producer.shutdownNow();
        Thread.interrupted();
    }

    @Test
    public void testWaitsForAnItemThatArrivesLater() {
        ConcurrentLinkedQueue<String> queue = new ConcurrentLinkedQueue<>();
        MetadataParser parser = Mockito.mock(MetadataParser.class);
        producer.schedule(() -> queue.add("task"), 50, TimeUnit.MILLISECONDS);

        CloseableIterator<String> it = new AsyncIterable<>(queue, parser).iterator();
        Assertions.assertTrue(it.hasNext());
        Assertions.assertEquals("task", it.next());
    }

    @Test
    public void testReturnsFalseWhenTheParserFinishes() {
        ConcurrentLinkedQueue<String> queue = new ConcurrentLinkedQueue<>();
        MetadataParser parser = Mockito.mock(MetadataParser.class);
        AtomicBoolean finished = new AtomicBoolean(false);
        Mockito.when(parser.parseFinish()).thenAnswer(invocation -> finished.get());
        producer.schedule(() -> finished.set(true), 50, TimeUnit.MILLISECONDS);

        Assertions.assertFalse(new AsyncIterable<>(queue, parser).iterator().hasNext());
    }

    @Test
    public void testRethrowsTheParserFailure() {
        ConcurrentLinkedQueue<String> queue = new ConcurrentLinkedQueue<>();
        MetadataParser parser = Mockito.mock(MetadataParser.class);
        Mockito.when(parser.parseError()).thenReturn(true);
        Mockito.when(parser.getMetadataParserException()).thenReturn(new StarRocksConnectorException("parse failed"));

        CloseableIterator<String> it = new AsyncIterable<>(queue, parser).iterator();
        Assertions.assertThrows(StarRocksConnectorException.class, it::hasNext);
    }

    // An interrupt does not end the wait (as before) and stays set for the caller.
    @Test
    public void testKeepsTheInterruptOfTheWaitingThread() {
        ConcurrentLinkedQueue<String> queue = new ConcurrentLinkedQueue<>();
        MetadataParser parser = Mockito.mock(MetadataParser.class);
        // build the iterator first: class initialization (e.g. coverage instrumentation) can fail on an interrupted thread
        CloseableIterator<String> it = new AsyncIterable<>(queue, parser).iterator();
        producer.schedule(() -> queue.add("task"), 50, TimeUnit.MILLISECONDS);

        Thread.currentThread().interrupt();
        Assertions.assertTrue(it.hasNext());
        Assertions.assertTrue(Thread.interrupted());
    }
}
