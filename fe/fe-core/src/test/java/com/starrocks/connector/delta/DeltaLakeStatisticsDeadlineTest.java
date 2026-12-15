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

import com.starrocks.catalog.Column;
import com.starrocks.catalog.DeltaLakeTable;
import com.starrocks.catalog.Table;
import com.starrocks.common.Pair;
import com.starrocks.connector.ConnectorProperties;
import com.starrocks.connector.ConnectorType;
import com.starrocks.connector.HdfsEnvironment;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsDeadline;
import com.starrocks.type.IntegerType;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.ScanBuilderImpl;
import io.delta.kernel.internal.ScanImpl;
import io.delta.kernel.internal.SnapshotImpl;
import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.lang.reflect.Method;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;

// The statistics file iterator stops at its deadline even while the files it reads yield nothing to return (empty
// batches, or files a partition residual rejects), instead of only between the files it returns.
public class DeltaLakeStatisticsDeadlineTest {
    // Enough batches that one pass over them would take far longer than the deadline below.
    private static final int BATCHES = 5000;
    // A whole pass takes about 10 s; the budget leaves room for a slow runner to spend tens of
    // milliseconds before the first batch is read and still stop well inside the pass.
    private static final double DEADLINE_MILLIS = 500;

    // BATCHES empty batches, each taking a few milliseconds to read
    private static final class SlowEmptyBatches implements CloseableIterator<FilteredColumnarBatch> {
        private final FilteredColumnarBatch batch;
        int read;
        boolean closed;

        SlowEmptyBatches(FilteredColumnarBatch batch) {
            this.batch = batch;
        }

        @Override
        public boolean hasNext() {
            return read < BATCHES;
        }

        @Override
        public FilteredColumnarBatch next() {
            if (read >= BATCHES) {
                throw new NoSuchElementException();
            }
            read++;
            try {
                Thread.sleep(2);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return batch;
        }

        @Override
        public void close() {
            closed = true;
        }
    }

    private static <T> CloseableIterator<T> empty() {
        return new CloseableIterator<>() {
            @Override
            public boolean hasNext() {
                return false;
            }

            @Override
            public T next() {
                throw new NoSuchElementException();
            }

            @Override
            public void close() {
            }
        };
    }

    @Test
    public void testDeadlinePassesWhileNothingIsReturned() throws Exception {
        DeltaLakeMetadata metadata = new DeltaLakeMetadata(new HdfsEnvironment(new java.util.HashMap<>()), "delta0",
                Mockito.mock(DeltaMetastoreOperations.class), null, new ConnectorProperties(ConnectorType.DELTALAKE));

        DeltaLakeTable table = Mockito.mock(DeltaLakeTable.class);
        Engine engine = DeltaLakeEngine.create(new Configuration(false), new DeltaLakeCatalogProperties(Map.of()),
                null, null);
        SnapshotImpl snapshot = Mockito.mock(SnapshotImpl.class);
        Metadata meta = Mockito.mock(Metadata.class);
        Mockito.when(meta.getSchema()).thenReturn(Mockito.mock(StructType.class));
        Mockito.when(meta.getPartitionColNames()).thenReturn(Set.of());
        Mockito.when(table.getColumns()).thenReturn(List.of(new Column("c1", IntegerType.INT)));
        Mockito.when(table.getDeltaMetadata()).thenReturn(meta);
        Mockito.when(table.getDeltaEngine()).thenReturn(engine);
        Mockito.when(table.getDeltaSnapshot()).thenReturn(snapshot);
        ScanBuilderImpl scanBuilder = Mockito.mock(ScanBuilderImpl.class);
        ScanImpl scan = Mockito.mock(ScanImpl.class);
        Mockito.when(snapshot.getScanBuilder()).thenReturn(scanBuilder);
        Mockito.when(scanBuilder.withFilter(Mockito.any())).thenReturn(scanBuilder);
        Mockito.when(scanBuilder.build()).thenReturn(scan);
        FilteredColumnarBatch batch = Mockito.mock(FilteredColumnarBatch.class);
        Mockito.when(batch.getRows()).thenAnswer(invocation -> empty());
        SlowEmptyBatches batches = new SlowEmptyBatches(batch);
        // the first scan, with no batches, only warms up
        Mockito.when(scan.getScanFiles(engine, true)).thenReturn(empty(), batches);

        Method build = DeltaLakeMetadata.class.getDeclaredMethod("buildFileScanTaskIterator", Table.class,
                ScalarOperator.class, boolean.class, ScanStatsDeadline.class);
        build.setAccessible(true);
        // A cold first pass (class loading, the Hadoop filesystem access setup) can outlast a 50 ms deadline before
        // the iterator opens the batches at all, so it would throw without ever reading or closing them. Run that
        // pass once without a deadline first.
        try (CloseableIterator<?> warmUp = (CloseableIterator<?>) build.invoke(metadata, table,
                ConstantOperator.TRUE, false, ScanStatsDeadline.NONE)) {
            Assertions.assertFalse(warmUp.hasNext());
        }

        @SuppressWarnings("unchecked")
        CloseableIterator<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> iterator =
                (CloseableIterator<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>>) build.invoke(metadata, table,
                        ConstantOperator.TRUE, false, ScanStatsDeadline.afterMillis(DEADLINE_MILLIS));

        // The iterator gives up at the deadline instead of reading every batch, inside one hasNext()
        RuntimeException e = Assertions.assertThrows(RuntimeException.class, iterator::hasNext);
        Assertions.assertEquals("DeadlinePassed", e.getClass().getSimpleName());
        Assertions.assertTrue(batches.read < BATCHES / 2, "read " + batches.read + " batches");
        iterator.close();
        Assertions.assertTrue(batches.closed);
    }
}
