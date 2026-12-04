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
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.AbstractSet;
import java.util.Iterator;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

public class StarRocksIcebergTableScanCacheRaceTest {
    @Test
    public void testStalePlaceholderDoesNotInvalidateConcurrentPublication() throws Exception {
        Cache<String, Set<DataFile>> backing = Caffeine.newBuilder().build();
        Cache<String, Set<DataFile>> cache = Mockito.spy(backing);
        ManifestFile manifest = manifest("m");
        Set<DataFile> stale = Set.of();
        Set<DataFile> complete = Set.of(Mockito.mock(DataFile.class));
        cache.put("m", stale);
        CountDownLatch inspected = new CountDownLatch(1);
        CountDownLatch published = new CountDownLatch(1);
        Mockito.doAnswer(invocation -> {
            Set<DataFile> observed = backing.getIfPresent("m");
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
            Assertions.assertSame(complete, backing.getIfPresent("m"));
        } finally {
            published.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    public void testMissPlaceholderDoesNotOverwriteConcurrentPublication() throws Exception {
        Cache<String, Set<DataFile>> cache = Caffeine.newBuilder().build();
        ManifestFile manifest = manifest("m");
        Set<DataFile> complete = Set.of(Mockito.mock(DataFile.class));
        CountDownLatch missed = new CountDownLatch(1);
        CountDownLatch published = new CountDownLatch(1);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<?> miss = executor.submit(() -> {
                Assertions.assertNull(StarRocksIcebergTableScan.getCompleteCachedFiles(cache, manifest));
                missed.countDown();
                try {
                    Assertions.assertTrue(published.await(30, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
                StarRocksIcebergTableScan.putIfAbsent(cache, "m", Set.of());
            });
            Assertions.assertTrue(missed.await(30, TimeUnit.SECONDS));
            cache.put("m", complete);
            published.countDown();
            miss.get(30, TimeUnit.SECONDS);
            Assertions.assertSame(complete, StarRocksIcebergTableScan.getCompleteCachedFiles(cache, manifest));
        } finally {
            published.countDown();
            executor.shutdownNow();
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
        Cache<String, Set<DeleteFile>> cache = Caffeine.newBuilder().build();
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
    }

    @Test
    public void testConditionalOperationsOnPlainCache() {
        Cache<String, Set<String>> cache = Caffeine.newBuilder().build();
        Set<String> first = noComparisonSet();
        Set<String> second = noComparisonSet();
        StarRocksIcebergTableScan.putIfAbsent(cache, "m", first);
        StarRocksIcebergTableScan.putIfAbsent(cache, "m", second);
        Assertions.assertSame(first, cache.getIfPresent("m"));
        StarRocksIcebergTableScan.invalidateIfSame(cache, "m", second);
        Assertions.assertSame(first, cache.getIfPresent("m"));
        StarRocksIcebergTableScan.invalidateIfSame(cache, "m", first);
        Assertions.assertNull(cache.getIfPresent("m"));
        StarRocksIcebergTableScan.invalidateIfSame(cache, "missing", first);
    }

    private static ManifestFile manifest(String path) {
        ManifestFile manifest = Mockito.mock(ManifestFile.class);
        Mockito.when(manifest.path()).thenReturn(path);
        Mockito.when(manifest.existingFilesCount()).thenReturn(0);
        Mockito.when(manifest.addedFilesCount()).thenReturn(1);
        Mockito.when(manifest.firstRowId()).thenReturn(null);
        return manifest;
    }

    private static Set<String> noComparisonSet() {
        return new AbstractSet<>() {
            @Override
            public Iterator<String> iterator() {
                return Set.of("file").iterator();
            }

            @Override
            public boolean equals(Object other) {
                throw new AssertionError("conditional invalidation must compare identity");
            }

            @Override
            public int size() {
                return 1;
            }
        };
    }
}
