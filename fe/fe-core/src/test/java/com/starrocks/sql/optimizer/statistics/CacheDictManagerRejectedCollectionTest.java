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

package com.starrocks.sql.optimizer.statistics;

import com.github.benmanes.caffeine.cache.AsyncCacheLoader;
import com.github.benmanes.caffeine.cache.AsyncLoadingCache;
import com.starrocks.catalog.ColumnId;
import com.starrocks.common.Pair;
import com.starrocks.common.Status;
import com.starrocks.common.ThreadPoolManager;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.sql.optimizer.base.ColumnIdentifier;
import com.starrocks.statistic.StatisticExecutor;
import com.starrocks.thrift.TGlobalDict;
import com.starrocks.thrift.TStatisticData;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * A dict collection the collect pool does not run must fail, so that a later lookup can collect again. Before, the
 * pool dropped it (dict_collect_reject_policy = ignore) and its future never completed: the column had no dict on
 * that FE until a load or a DROP removed the entry.
 */
public class CacheDictManagerRejectedCollectionTest {

    @BeforeEach
    public void setUp() {
        new MockUp<StatisticExecutor>() {
            @Mock
            public Pair<List<TStatisticData>, Status> queryDictSync(Long dbId, Long tableId, ColumnId columnId) {
                TGlobalDict globalDict = new TGlobalDict();
                globalDict.addToIds(1);
                globalDict.addToStrings(ByteBuffer.wrap("a".getBytes(StandardCharsets.UTF_8)));
                TStatisticData data = new TStatisticData();
                data.setDict(globalDict);
                data.setMeta_version(1000L);
                return Pair.create(List.of(data), Status.OK);
            }
        };
    }

    private static AsyncLoadingCache<ColumnIdentifier, Optional<ColumnDict>> cacheOf(CacheDictManager manager) {
        return Deencapsulation.getField(manager, "dictStatistics");
    }

    private static void assertNotRun(CompletableFuture<Optional<ColumnDict>> future) {
        Assertions.assertTrue(future.isCancelled(), "a collection the pool did not run must fail at once");
        CancellationException e = Assertions.assertThrows(CancellationException.class, future::get);
        Assertions.assertInstanceOf(RejectedExecutionException.class, e.getCause());
    }

    @Test
    public void testACollectionThePoolDropsFailsAndALaterLookupCollectsAgain() throws Exception {
        CacheDictManager manager = new CacheDictManager();
        ColumnIdentifier column = new ColumnIdentifier(30201L, ColumnId.create("c1"));
        column.setDbId(30200L);

        // Keep every thread of the collect pool busy, as a burst of collections does.
        ThreadPoolExecutor pool = ThreadPoolManager.getStatsCacheThread();
        int threads = pool.getMaximumPoolSize();
        CountDownLatch started = new CountDownLatch(threads);
        CountDownLatch release = new CountDownLatch(1);
        try {
            for (int i = 0; i < threads; i++) {
                pool.execute(() -> {
                    started.countDown();
                    try {
                        release.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
            }
            Assertions.assertTrue(started.await(10, TimeUnit.SECONDS), "the collect pool did not fill up");

            assertNotRun(cacheOf(manager).get(column));
            // Caffeine dropped the failed entry, so nothing waits on it.
            Assertions.assertNull(cacheOf(manager).getIfPresent(column));
            Assertions.assertFalse(manager.getGlobalDict(column.getTableId(), column.getColumnName()).isPresent());
        } finally {
            release.countDown();
        }

        // Once the pool has room, the next lookup collects the dict.
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        CompletableFuture<Optional<ColumnDict>> future = cacheOf(manager).get(column);
        while (future.isCancelled()) {
            Assertions.assertTrue(System.nanoTime() < deadline, "the collect pool did not free up");
            Thread.sleep(10);
            future = cacheOf(manager).get(column);
        }
        Assertions.assertTrue(future.get(10, TimeUnit.SECONDS).isPresent());
    }

    @Test
    public void testACollectionThePoolRejectsFails() throws Exception {
        CacheDictManager manager = new CacheDictManager();
        AsyncCacheLoader<ColumnIdentifier, Optional<ColumnDict>> loader = Deencapsulation.getField(manager,
                "dictLoader");
        ColumnIdentifier column = new ColumnIdentifier(30211L, ColumnId.create("c1"));

        // dict_collect_reject_policy = queue throws once its queue stays full.
        CompletableFuture<Optional<ColumnDict>> rejected = loader.asyncLoad(column, task -> {
            throw new RejectedExecutionException("queue full");
        });
        assertNotRun(rejected);

        // A collection that runs is not affected.
        CompletableFuture<Optional<ColumnDict>> run = loader.asyncLoad(column, Runnable::run);
        Assertions.assertTrue(run.get(10, TimeUnit.SECONDS).isPresent());
    }
}
