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

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.starrocks.connector.ConnectorMetadataCache;
import com.starrocks.connector.ConnectorMetadataCache.Kind;
import com.starrocks.connector.ConnectorMetadataCache.ScopedCache;
import com.starrocks.connector.ConnectorMetadataCache.Store;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

public class StarRocksIcebergTableScanCacheRaceTest {
    @Test
    public void testStalePlaceholderDoesNotInvalidateConcurrentPublication() throws Exception {
        for (boolean scoped : new boolean[] {false, true}) {
            try (CacheFixture fixture = new CacheFixture(scoped)) {
                Cache<String, Set<DataFile>> cache = Mockito.spy(fixture.cache);
                ManifestFile manifest = manifest("m");
                Set<DataFile> stale = Set.of();
                Set<DataFile> complete = Set.of(Mockito.mock(DataFile.class));
                cache.put("m", stale);
                CountDownLatch inspected = new CountDownLatch(1);
                CountDownLatch published = new CountDownLatch(1);
                Mockito.doAnswer(invocation -> {
                    Set<DataFile> observed = fixture.cache.getIfPresent("m");
                    inspected.countDown();
                    Assertions.assertTrue(published.await(30, TimeUnit.SECONDS));
                    return observed;
                }).when(cache).getIfPresent("m");
                ExecutorService executor = Executors.newSingleThreadExecutor();
                try {
                    Future<Set<DataFile>> lookup = executor.submit(
                            () -> StarRocksIcebergTableScan.getCompleteCachedFiles(cache, manifest));
                    Assertions.assertTrue(inspected.await(30, TimeUnit.SECONDS));
                    cache.put("m", complete);
                    published.countDown();
                    Assertions.assertNull(lookup.get(30, TimeUnit.SECONDS));
                    Assertions.assertSame(complete, fixture.cache.getIfPresent("m"));
                } finally {
                    published.countDown();
                    executor.shutdownNow();
                }
            }
        }
    }

    @Test
    public void testMissPlaceholderDoesNotOverwriteConcurrentPublication() throws Exception {
        for (boolean scoped : new boolean[] {false, true}) {
            try (CacheFixture fixture = new CacheFixture(scoped)) {
                ManifestFile manifest = manifest("m");
                Set<DataFile> complete = Set.of(Mockito.mock(DataFile.class));
                CountDownLatch missed = new CountDownLatch(1);
                CountDownLatch published = new CountDownLatch(1);
                ExecutorService executor = Executors.newSingleThreadExecutor();
                try {
                    Future<?> miss = executor.submit(() -> {
                        Assertions.assertNull(StarRocksIcebergTableScan.getCompleteCachedFiles(fixture.cache, manifest));
                        missed.countDown();
                        try {
                            Assertions.assertTrue(published.await(30, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new IllegalStateException(e);
                        }
                        ConnectorMetadataCache.putIfAbsent(fixture.cache, "m", Set.of());
                    });
                    Assertions.assertTrue(missed.await(30, TimeUnit.SECONDS));
                    fixture.cache.put("m", complete);
                    published.countDown();
                    miss.get(30, TimeUnit.SECONDS);
                    Assertions.assertSame(complete,
                            StarRocksIcebergTableScan.getCompleteCachedFiles(fixture.cache, manifest));
                } finally {
                    published.countDown();
                    executor.shutdownNow();
                }
            }
        }
    }

    @Test
    public void testCompleteHitDoesNotUseAtomicMutationPath() {
        @SuppressWarnings("unchecked")
        Cache<String, Set<DataFile>> cache = Mockito.mock(Cache.class);
        ManifestFile manifest = manifest("m");
        Set<DataFile> complete = Set.of(Mockito.mock(DataFile.class));
        Mockito.when(cache.getIfPresent("m")).thenReturn(complete);
        Assertions.assertSame(complete, StarRocksIcebergTableScan.getCompleteCachedFiles(cache, manifest));
        Mockito.verify(cache).getIfPresent("m");
        Mockito.verifyNoMoreInteractions(cache);
    }

    @Test
    public void testEmptyManifestAndPartialDeleteCache() {
        Store store = ConnectorMetadataCache.newPrivate(1L << 30);
        String scope = ConnectorMetadataCache.register("delete-race", 3600);
        try {
            ScopedCache<String, Set<DeleteFile>> cache = new ScopedCache<>(store, scope, Kind.DELETE_FILES);
            ManifestFile manifest = manifest("m");
            Set<DeleteFile> partial = Set.of();
            cache.put("m", partial);
            Assertions.assertNull(StarRocksIcebergTableScan.getCompleteCachedFiles(cache, manifest));
            Assertions.assertNull(cache.getIfPresent("m"));
            Set<DeleteFile> complete = Set.of(Mockito.mock(DeleteFile.class));
            cache.put("m", complete);
            Assertions.assertSame(complete, StarRocksIcebergTableScan.getCompleteCachedFiles(cache, manifest));
            Mockito.when(manifest.addedFilesCount()).thenReturn(0);
            cache.put("m", partial);
            Assertions.assertSame(partial, StarRocksIcebergTableScan.getCompleteCachedFiles(cache, manifest));
        } finally {
            ConnectorMetadataCache.unregister(scope, Set.of(store));
        }
    }

    private static ManifestFile manifest(String path) {
        ManifestFile manifest = Mockito.mock(ManifestFile.class);
        Mockito.when(manifest.path()).thenReturn(path);
        Mockito.when(manifest.existingFilesCount()).thenReturn(0);
        Mockito.when(manifest.addedFilesCount()).thenReturn(1);
        Mockito.when(manifest.firstRowId()).thenReturn(null);
        return manifest;
    }

    private static final class CacheFixture implements AutoCloseable {
        final Store store = ConnectorMetadataCache.newPrivate(1L << 30);
        final String scope = ConnectorMetadataCache.register("race", 3600);
        final Cache<String, Set<DataFile>> cache;

        CacheFixture(boolean scoped) {
            cache = scoped ? new ScopedCache<>(store, scope, Kind.DATA_FILES) : Caffeine.newBuilder().build();
        }

        @Override
        public void close() {
            ConnectorMetadataCache.unregister(scope, Set.of(store));
        }
    }
}
