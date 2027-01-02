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

package org.apache.iceberg;

import com.starrocks.connector.iceberg.AsyncIterable;
import com.starrocks.connector.metadata.MetadataCollectJob;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.QueryState;
import com.starrocks.thrift.TResultBatch;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.metrics.DefaultMetricsContext;
import org.apache.iceberg.metrics.ScanMetrics;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;

public class MetadataParserTest {
    @Test
    public void testEarlyCloseDiscardsLateTasksAndDrainsBatches() throws Exception {
        Table table = Mockito.mock(Table.class);
        Mockito.when(table.spec()).thenReturn(PartitionSpec.unpartitioned());
        MetadataCollectJob job = Mockito.mock(MetadataCollectJob.class);
        ConnectContext context = Mockito.mock(ConnectContext.class);
        QueryState state = new QueryState();
        state.setEof();
        Mockito.when(context.getState()).thenReturn(state);
        Mockito.when(job.getContext()).thenReturn(context);
        ConcurrentLinkedQueue<TResultBatch> batches = new ConcurrentLinkedQueue<>();
        Mockito.when(job.getResultQueue()).thenReturn(batches);
        ExecutorService executor = Mockito.mock(ExecutorService.class);
        ScanMetrics metrics = ScanMetrics.of(new DefaultMetricsContext());
        MetadataParser parser = new MetadataParser(table, "", Map.of(), Map.of(), executor,
                metrics, null, job, 1);
        FileScanTask task = Mockito.mock(FileScanTask.class);
        AsyncIterable<FileScanTask> iterable = new AsyncIterable<>(parser.getFileScanTaskQueue(), parser);
        try (CloseableIterator<FileScanTask> iterator = iterable.iterator()) {
            Assertions.assertTrue(parser.publish(List.of(task, task)));
            Assertions.assertSame(task, iterator.next());
        }

        // A worker that started before close finishes after the scan budget was reached.
        Assertions.assertFalse(parser.publish(List.of(task)));
        Assertions.assertTrue(parser.getFileScanTaskQueue().isEmpty());
        batches.add(new TResultBatch());
        parser.parse();
        Assertions.assertTrue(batches.isEmpty());
        Mockito.verifyNoInteractions(executor);
        Assertions.assertTrue(parser.parseFinish());
        Assertions.assertFalse(parser.parseError());
        Assertions.assertEquals(1L, metrics.skippedDataFiles().value());
    }
}
