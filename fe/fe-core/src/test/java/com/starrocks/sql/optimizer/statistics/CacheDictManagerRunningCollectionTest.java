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

import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.OlapTable;
import com.starrocks.common.Pair;
import com.starrocks.common.Status;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.sql.plan.PlanTestBase;
import com.starrocks.statistic.StatisticExecutor;
import com.starrocks.thrift.TGlobalDict;
import com.starrocks.thrift.TStatisticData;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

// Invalidates a dict while its collection runs, with the [_META_] scan mocked to block until the test lets it end.
public class CacheDictManagerRunningCollectionTest extends PlanTestBase {
    private static final String TABLE = "dict_running_collection_t";
    private static final ColumnId COLUMN = ColumnId.create("s1");

    private final AtomicInteger started = new AtomicInteger();
    private final AtomicInteger running = new AtomicInteger();
    private final AtomicInteger maxRunning = new AtomicInteger();
    private final Semaphore mayEnd = new Semaphore(0);
    private volatile boolean failScan = false;
    // Whether a cancelled collection stops at once, or only when the test lets it end.
    private volatile boolean stopWhenCancelled = false;
    private volatile ConnectContext scanContext;
    private ColumnId column = COLUMN;
    private CacheDictManager mgr;
    private OlapTable table;

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        starRocksAssert.withTable("CREATE TABLE `" + TABLE + "` (`k1` int NULL, `s1` varchar(10) NULL)\n" +
                "DUPLICATE KEY(`k1`) DISTRIBUTED BY HASH(`k1`) BUCKETS 1\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
    }

    @BeforeEach
    public void setUp() {
        mgr = new CacheDictManager();
        table = getOlapTable(TABLE);
        // The thrash guard keeps its state in statics; do not let one test's invalidations forbid the column in another.
        mgr.enableGlobalDict(table.getId());
        table.maySetDatabaseId(connectContext.getGlobalStateMgr().getLocalMetastore().getDb("test").getId());
        new MockUp<StatisticExecutor>() {
            @Mock
            public Pair<List<TStatisticData>, Status> queryDictSync(ConnectContext context, Long dbId, Long tableId,
                                                                    ColumnId columnId) throws Exception {
                scanContext = context;
                // The n-th collection returns version n.
                int version = started.incrementAndGet();
                maxRunning.accumulateAndGet(running.incrementAndGet(), Math::max);
                try {
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
                    while (!mayEnd.tryAcquire(10, TimeUnit.MILLISECONDS)) {
                        assertTrue(System.nanoTime() < deadline);
                        if (stopWhenCancelled && context.isStatementCancelled()) {
                            throw new RuntimeException("cancelled");
                        }
                    }
                } finally {
                    running.decrementAndGet();
                }
                if (failScan) {
                    throw new RuntimeException("injected scan failure");
                }
                TGlobalDict dict = new TGlobalDict();
                dict.setIds(List.of(1));
                dict.setStrings(List.of(ByteBuffer.wrap("a".getBytes(StandardCharsets.UTF_8))));
                TStatisticData data = new TStatisticData();
                data.setDict(dict);
                data.setMeta_version(version);
                return Pair.create(List.of(data), Status.OK);
            }
        };
    }

    @AfterEach
    public void tearDown() {
        mayEnd.release(1000);
        await().atMost(30, TimeUnit.SECONDS).until(() -> running.get() == 0);
    }

    private boolean lookup() {
        return mgr.hasGlobalDict(table, column, 0L);
    }

    private void startCollection() {
        int before = started.get();
        await().atMost(30, TimeUnit.SECONDS).until(() -> {
            assertFalse(lookup());
            return started.get() > before;
        });
    }

    @Test
    public void testInvalidationDoesNotStartASecondCollection() {
        startCollection();
        for (int i = 0; i < 5; i++) {
            mgr.removeGlobalDict(table, COLUMN);
            assertFalse(lookup());
            assertFalse(lookup());
        }
        // Time for a second collection to start, were there one.
        await().during(500, TimeUnit.MILLISECONDS).atMost(10, TimeUnit.SECONDS).until(() -> started.get() == 1);

        // The invalidated collection ends: its dict is not used, and the column is collected again.
        mayEnd.release(1);
        startCollection();
        mayEnd.release(1);
        await().atMost(30, TimeUnit.SECONDS).until(this::lookup);
        assertEquals(2, mgr.getGlobalDict(table.getId(), COLUMN).orElseThrow().getVersion());
        assertEquals(2, started.get());
        assertEquals(1, maxRunning.get());
    }

    @Test
    public void testFailedCollectionDoesNotBlockTheNextOne() {
        failScan = true;
        startCollection();
        mgr.removeGlobalDict(table, COLUMN);
        mayEnd.release(1);
        await().atMost(30, TimeUnit.SECONDS).until(() -> running.get() == 0);

        failScan = false;
        startCollection();
        mayEnd.release(1);
        await().atMost(30, TimeUnit.SECONDS).until(this::lookup);
        assertEquals(1, maxRunning.get());
    }

    @Test
    public void testSyncReadWaitsForTheInvalidatedCollection() throws Exception {
        startCollection();
        mgr.removeGlobalDict(table, COLUMN);

        CompletableFuture<Optional<ColumnDict>> read =
                CompletableFuture.supplyAsync(() -> mgr.getGlobalDictSync(table, COLUMN));
        await().during(300, TimeUnit.MILLISECONDS).atMost(10, TimeUnit.SECONDS)
                .until(() -> started.get() == 1 && !read.isDone());

        mayEnd.release(2);
        assertEquals(2, read.get(30, TimeUnit.SECONDS).orElseThrow().getVersion());
        assertEquals(1, maxRunning.get());
    }

    // The collection stops without being let to end, and the column is collected again.
    private void assertCancelsTheCollection(Runnable invalidate) {
        stopWhenCancelled = true;
        startCollection();
        assertFalse(scanContext.isStatementCancelled());
        invalidate.run();
        assertTrue(scanContext.isStatementCancelled());
        await().atMost(30, TimeUnit.SECONDS).until(() -> running.get() == 0);

        startCollection();
        assertFalse(scanContext.isStatementCancelled());
        mayEnd.release(1);
        await().atMost(30, TimeUnit.SECONDS).until(this::lookup);
        assertEquals(2, started.get());
        assertEquals(1, maxRunning.get());
    }

    @Test
    public void testInvalidationCancelsTheCollection() {
        assertCancelsTheCollection(() -> mgr.removeGlobalDict(table, COLUMN));
    }

    @Test
    public void testLoadNotCheckedAgainstTheDictCancelsTheCollection() {
        assertCancelsTheCollection(() -> mgr.removeGlobalDictsNotValidatedBy(table, List.of()));
    }

    @Test
    public void testJsonInvalidationCancelsTheSubfieldCollection() {
        column = ColumnId.create("j1.f1");
        assertCancelsTheCollection(() -> mgr.removeGlobalDictForJson(table.getId(), ColumnId.create("j1")));
    }

    @Test
    public void testInvalidationCancelsTheDeployedQuery() {
        startCollection();
        StmtExecutor executor = Mockito.mock(StmtExecutor.class);
        scanContext.setExecutor(executor);
        mgr.removeGlobalDict(table, COLUMN);
        Mockito.verify(executor, Mockito.timeout(30_000)).cancel(Mockito.anyString());
    }

    @Test
    public void testSyncReadDoesNotReturnTheEmptyOfASkippedCollection() throws Exception {
        startCollection();
        mgr.removeGlobalDict(table, COLUMN);
        // Leaves the empty entry of a skipped collection, which only hasGlobalDict drops.
        assertTrue(mgr.getGlobalDict(table.getId(), COLUMN).isEmpty());
        assertTrue(mgr.hasGlobalDict(table.getId(), COLUMN));

        mayEnd.release(2);
        assertEquals(2, mgr.getGlobalDictSync(table, COLUMN).orElseThrow().getVersion());
        assertEquals(1, maxRunning.get());
    }
}
