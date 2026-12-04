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

import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.connector.PlanMode;
import com.starrocks.connector.iceberg.hive.IcebergHiveCatalog;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.StarRocksIcebergTableScan;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.ParallelIterable;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static com.starrocks.connector.iceberg.IcebergMetadataTest.DEFAULT_CONFIG;

// Planning with the manifest entry cache: a single complete cached data manifest is filtered inline, and the scan
// reports how much manifest metadata came from the cache.
public class IcebergManifestCacheStatsTest extends TableTestBase {
    private static final String CATALOG_NAME = "iceberg_catalog";
    private static final String DB_NAME = "db";
    private static final String TABLE_NAME = "ta";
    private static final int FILES = 8;

    private CachingIcebergCatalog newCatalog(Map<String, String> extraProperties) {
        Map<String, String> properties = new HashMap<>(DEFAULT_CONFIG);
        properties.putAll(extraProperties);
        IcebergHiveCatalog hiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        return new CachingIcebergCatalog(CATALOG_NAME, hiveCatalog, new IcebergCatalogProperties(properties),
                Executors.newSingleThreadExecutor());
    }

    private static ByteBuffer id(int value) {
        return Conversions.toByteBuffer(Types.IntegerType.get(), value);
    }

    // file i holds ids [10 * i, 10 * i + 9]. The table is sorted by `id`, so the manifest cache keeps its min/max
    // and a warm scan prunes the same files as a cold one.
    private void appendFiles(Table table) {
        table.replaceSortOrder().asc("id").commit();
        appendFiles(table.newAppend(), 0);
    }

    private void appendFiles(AppendFiles append, int start) {
        for (int i = start; i < start + FILES; i++) {
            append.appendFile(DataFiles.builder(SPEC_A)
                    .withPath("/path/to/data-id-" + i + ".parquet")
                    .withFileSizeInBytes(10)
                    .withPartitionPath("data_bucket=0")
                    .withRecordCount(10)
                    .withMetrics(new Metrics(10L, Map.of(1, 40L + i), Map.of(1, 10L), Map.of(1, 0L), null,
                            Map.of(1, id(10 * i)), Map.of(1, id(10 * i + 9))))
                    .build());
        }
        append.commit();
    }

    private static Set<String> planFiles(TableScan scan) throws IOException {
        try (CloseableIterable<FileScanTask> tasks = scan.planFiles()) {
            return filePaths(tasks);
        }
    }

    private static Set<String> filePaths(Iterable<FileScanTask> tasks) {
        Set<String> files = new TreeSet<>();
        for (FileScanTask task : tasks) {
            files.add(task.file().location());
        }
        return files;
    }

    private static TableScan newScan(CachingIcebergCatalog catalog, Table table, Expression filter) {
        StarRocksIcebergTableScanContext scanContext =
                new StarRocksIcebergTableScanContext(CATALOG_NAME, DB_NAME, TABLE_NAME, PlanMode.LOCAL);
        return catalog.getTableScan(table, scanContext)
                .useSnapshot(table.currentSnapshot().snapshotId())
                .filter(filter);
    }

    @Test
    public void testCachedManifestPlanning() throws IOException {
        CachingIcebergCatalog catalog = newCatalog(Map.of());
        Table table = mockedNativeTableA;
        appendFiles(table);
        Expression filter = Expressions.in("id", 25, 105);
        ExecutorService executor = Mockito.mock(ExecutorService.class);
        Mockito.doAnswer(invocation -> {
            invocation.<Runnable>getArgument(0).run();
            return null;
        }).when(executor).execute(Mockito.any(Runnable.class));

        Set<String> singleMatch = Set.of("/path/to/data-id-2.parquet");
        StarRocksIcebergTableScan coldScan = (StarRocksIcebergTableScan) newScan(catalog, table, filter)
                .planWith(executor);
        Assertions.assertEquals(singleMatch, planFiles(coldScan));
        Assertions.assertEquals(0, coldScan.getCachedDataManifests());
        Assertions.assertEquals(0L, coldScan.getCachedDataFileEntries());

        Mockito.clearInvocations(executor);
        StarRocksIcebergTableScan warmScan = (StarRocksIcebergTableScan) newScan(catalog, table, filter)
                .planWith(executor);
        try (CloseableIterable<FileScanTask> tasks = warmScan.planFiles()) {
            // Inspect planning inside SnapshotScan's completion wrapper, but consume and close the wrapper
            // so the scan-report callback still runs.
            CloseableIterable<?> plannedTasks = Deencapsulation.getField(tasks, "val$iterable");
            Assertions.assertFalse(plannedTasks instanceof ParallelIterable<?>, "One cached manifest filters inline");
            Assertions.assertEquals(singleMatch, filePaths(tasks));
        }
        Assertions.assertEquals(1, warmScan.getCachedDataManifests());
        Assertions.assertEquals(FILES, warmScan.getCachedDataFileEntries());
        Mockito.verify(executor, Mockito.never()).execute(Mockito.any(Runnable.class));

        // Add one cold manifest without merging the already cached manifest.
        appendFiles(table.newFastAppend(), FILES);
        Assertions.assertEquals(2, table.currentSnapshot().dataManifests(table.io()).size());
        Set<String> twoMatches = Set.of("/path/to/data-id-2.parquet", "/path/to/data-id-10.parquet");
        StarRocksIcebergTableScan mixedScan = (StarRocksIcebergTableScan) newScan(catalog, table, filter)
                .planWith(executor);
        Assertions.assertEquals(twoMatches, planFiles(mixedScan));
        Assertions.assertEquals(1, mixedScan.getCachedDataManifests());
        Assertions.assertEquals(FILES, mixedScan.getCachedDataFileEntries());
        // The one cold manifest plans inline; the cached one is filtered on the planning executor.
        Mockito.verify(executor, Mockito.times(1)).execute(Mockito.any(Runnable.class));

        // A fresh catalog has no cached manifests, so both cold reads use the supplied planning executor.
        Mockito.clearInvocations(executor);
        StarRocksIcebergTableScan coldMultiScan = (StarRocksIcebergTableScan) newScan(newCatalog(Map.of()), table, filter)
                .planWith(executor);
        Assertions.assertEquals(twoMatches, planFiles(coldMultiScan));
        Assertions.assertEquals(0, coldMultiScan.getCachedDataManifests());
        Assertions.assertEquals(0L, coldMultiScan.getCachedDataFileEntries());
        Mockito.verify(executor, Mockito.times(2)).execute(Mockito.any(Runnable.class));

        // More than one cached manifest keeps filtering them in parallel on the planning executor.
        Mockito.clearInvocations(executor);
        StarRocksIcebergTableScan multiScan = (StarRocksIcebergTableScan) newScan(catalog, table, filter)
                .planWith(executor);
        try (CloseableIterable<FileScanTask> tasks = multiScan.planFiles()) {
            CloseableIterable<?> plannedTasks = Deencapsulation.getField(tasks, "val$iterable");
            Assertions.assertInstanceOf(ParallelIterable.class, plannedTasks);
            Assertions.assertEquals(twoMatches, filePaths(tasks));
        }
        Assertions.assertEquals(2, multiScan.getCachedDataManifests());
        Assertions.assertEquals(2L * FILES, multiScan.getCachedDataFileEntries());
        Mockito.verify(executor, Mockito.times(2)).execute(Mockito.any(Runnable.class));
    }
}
