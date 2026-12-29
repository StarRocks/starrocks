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
package com.starrocks.connector.statistics;

import com.starrocks.common.Config;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ConnectorMetadataSummaryStoreTest {
    private final ConnectorMetadataSummaryStore store = ConnectorMetadataSummaryStore.get();
    private double ratio;

    // a summary of n partitions takes n bytes
    private record Summary(long version, long partitionCount) implements ConnectorMetadataSummary {
        @Override
        public long estimatedBytes() {
            return partitionCount;
        }
    }

    private static void limitBytes(long bytes) {
        Config.connector_metadata_summary_memory_ratio = (bytes + 0.25) / Runtime.getRuntime().maxMemory();
    }

    @BeforeEach
    public void setUp() {
        store.clear();
        ratio = Config.connector_metadata_summary_memory_ratio;
    }

    @AfterEach
    public void tearDown() throws InterruptedException {
        store.awaitBuilds(10_000);
        store.clear();
        Config.connector_metadata_summary_memory_ratio = ratio;
    }

    @Test
    public void testPublishedOnlyForItsVersion() {
        Summary summary = new Summary(1, 10);
        assertSame(summary, store.buildNow("t1", "t1", previous -> summary));
        assertSame(summary, store.published("t1", 1));
        assertNull(store.published("t1", 2));
        assertEquals("published", store.request("t1", 1, "t1", previous -> summary));
        // a builder that publishes nothing keeps the published summary, and sees it as the previous one
        Summary[] seen = new Summary[1];
        assertSame(summary, store.buildNow("t1", "t1", previous -> {
            seen[0] = (Summary) previous;
            return null;
        }));
        assertSame(summary, seen[0]);
    }

    @Test
    public void testLookupStandsInByLineage() {
        Summary summary = new Summary(3, 10);
        store.buildNow("t1", "t1", previous -> summary);
        int[] asked = new int[1];
        SummaryLineage lineage = (kept, version) -> {
            asked[0]++;
            return version > kept && version <= kept + 2 ? (int) (version - kept) : -1;
        };
        ConnectorMetadataSummaryStore.Lookup exact = store.lookup("t1", 3, lineage);
        assertSame(summary, exact.summary());
        assertTrue(!exact.stale());
        assertEquals(0, asked[0]);
        ConnectorMetadataSummaryStore.Lookup stale = store.lookup("t1", 5, lineage);
        assertSame(summary, stale.summary());
        assertEquals(2, stale.commitsBehind());
        assertNull(store.lookup("t1", 6, lineage));
        assertNull(store.lookup("t1", 2, SummaryLineage.NONE));
        // asked again by every lookup: a version number may be committed again after a rollback
        store.lookup("t1", 5, lineage);
        store.lookup("t1", 6, lineage);
        assertEquals(4, asked[0]);
        // the lineage of a table whose commits are not read: by the version numbers alone
        SummaryLineage behind = SummaryLineage.versionsBehind();
        assertEquals(2, store.lookup("t1", 5, behind).commitsBehind());
        assertEquals(SummaryLineage.MAX_VERSIONS_BEHIND,
                store.lookup("t1", 3 + SummaryLineage.MAX_VERSIONS_BEHIND, behind).commitsBehind());
        assertNull(store.lookup("t1", 4 + SummaryLineage.MAX_VERSIONS_BEHIND, behind));
        assertNull(store.lookup("t1", 2, behind));
        // a lineage that fails stands nothing in
        assertNull(store.lookup("t1", 7, (kept, version) -> {
            throw new IllegalStateException("log unreadable");
        }));
        assertNull(store.lookup("t2", 3, lineage));
    }

    @Test
    public void testLeastRecentlyUsedDroppedPastTheMemoryBudget() throws InterruptedException {
        limitBytes(25);
        store.buildNow("old", "old", previous -> new Summary(1, 10));
        Thread.sleep(5);
        store.buildNow("used", "used", previous -> new Summary(1, 10));
        Thread.sleep(5);
        assertNotNull(store.published("old", 1));
        Thread.sleep(5);
        store.buildNow("new", "new", previous -> new Summary(1, 10));
        assertNotNull(store.published("old", 1));
        assertNull(store.published("used", 1));
        assertNotNull(store.published("new", 1));
        assertEquals(20, store.estimateSize());
    }

    @Test
    public void testSummaryOverTheWholeBudgetIsNotPublished() {
        limitBytes(25);
        store.buildNow("kept", "kept", previous -> new Summary(1, 10));
        // larger than the whole budget: not published, so it pushes out no other summary, and backed off
        assertNull(store.buildNow("huge", "huge", previous -> new Summary(1, 30)));
        assertNotNull(store.published("kept", 1));
        assertTrue(store.request("huge", 1, "huge", previous -> new Summary(1, 30))
                .startsWith("not retried yet: too large"));
    }

    @Test
    public void testSummariesOfEmptyTablesTakeBudgetToo() {
        limitBytes(2);
        store.buildNow("e1", "e1", previous -> new Summary(1, 0));
        store.buildNow("e2", "e2", previous -> new Summary(1, 0));
        store.buildNow("e3", "e3", previous -> new Summary(1, 0));
        int kept = 0;
        for (String key : new String[] {"e1", "e2", "e3"}) {
            kept += store.published(key, 1) == null ? 0 : 1;
        }
        assertEquals(2, kept);
        assertEquals(2, store.estimateCount().get("MetadataSummary"));
    }

    @Test
    public void testFailedTableIsNotRetriedAtOnce() {
        assertNull(store.buildNow("t1", "t1", previous -> {
            throw new IllegalStateException("broken");
        }));
        String reason = store.request("t1", 1, "t1", previous -> new Summary(1, 1));
        assertTrue(reason.startsWith("not retried yet: failed: broken"), reason);
        assertNull(store.buildNow("t2", "t2", previous -> {
            throw new ConnectorMetadataSummary.TooLargeException("more than 1 partitions");
        }));
        reason = store.request("t2", 1, "t2", previous -> new Summary(1, 1));
        assertTrue(reason.startsWith("not retried yet: too large"), reason);
    }

    @Test
    public void testTooLargeTableIsRetriedOnceTheLimitIsRaised() throws InterruptedException {
        long perTable = Config.connector_metadata_summary_max_partitions_per_table;
        try {
            assertNull(store.buildNow("t1", "t1", previous -> {
                throw new ConnectorMetadataSummary.TooLargeException("more than 1 partitions");
            }));
            String reason = store.request("t1", 1, "t1", previous -> new Summary(1, 1));
            assertTrue(reason.startsWith("not retried yet: too large"), reason);
            Config.connector_metadata_summary_max_partitions_per_table = perTable + 1;
            assertNull(store.request("t1", 1, "t1", previous -> new Summary(1, 1)));
            store.awaitBuilds(10_000);
            assertNotNull(store.published("t1", 1));
        } finally {
            Config.connector_metadata_summary_max_partitions_per_table = perTable;
        }
    }

    // over the files a build may read, the table is tried again once that limit is raised, not the partition one
    @Test
    public void testTableOverTheFileLimitIsRetriedOnceThatLimitIsRaised() throws InterruptedException {
        long perTable = Config.connector_metadata_summary_max_partitions_per_table;
        long maxFiles = Config.connector_metadata_summary_max_data_files_per_build;
        try {
            Config.connector_metadata_summary_max_data_files_per_build = 10;
            assertNull(store.buildNow("t1", "t1", previous -> {
                ConnectorMetadataSummaryStore.checkFilesToRead(11);
                return new Summary(1, 1);
            }));
            Config.connector_metadata_summary_max_partitions_per_table = perTable + 1;
            String reason = store.request("t1", 1, "t1", previous -> new Summary(1, 1));
            assertTrue(reason.startsWith("not retried yet: too large"), reason);
            Config.connector_metadata_summary_max_data_files_per_build = 0;
            assertNull(store.request("t1", 1, "t1", previous -> new Summary(1, 1)));
            store.awaitBuilds(10_000);
            assertNotNull(store.published("t1", 1));

            // the limit lowered while a build that started without one runs: the back-off holds the limit the build
            // was refused under, so raising it above that lets the table be tried again
            assertNull(store.buildNow("t2", "t2", previous -> {
                Config.connector_metadata_summary_max_data_files_per_build = 10;
                ConnectorMetadataSummaryStore.checkFilesToRead(11);
                return new Summary(1, 1);
            }));
            reason = store.request("t2", 1, "t2", previous -> new Summary(1, 1));
            assertTrue(reason.startsWith("not retried yet: too large"), reason);
            Config.connector_metadata_summary_max_data_files_per_build = 50;
            assertNull(store.request("t2", 1, "t2", previous -> new Summary(1, 1)));
            store.awaitBuilds(10_000);
            assertNotNull(store.published("t2", 1));
        } finally {
            Config.connector_metadata_summary_max_partitions_per_table = perTable;
            Config.connector_metadata_summary_max_data_files_per_build = maxFiles;
        }
    }

    @Test
    public void testRequestBuildsInTheBackground() throws InterruptedException {
        assertNull(store.request("t1", 3, "t1", previous -> new Summary(3, 1)));
        store.awaitBuilds(10_000);
        assertNotNull(store.published("t1", 3));
    }
    @Test
    public void testLoweredLimitsApplyToPublishedSummaries() throws InterruptedException {
        long perTable = Config.connector_metadata_summary_max_partitions_per_table;
        try {
            store.buildNow("big", "big", previous -> new Summary(1, 10));
            store.buildNow("small", "small", previous -> new Summary(1, 3));
            Config.connector_metadata_summary_max_partitions_per_table = 5;
            assertNull(store.published("big", 1));
            assertNotNull(store.published("small", 1));
            assertEquals("over the per-table partition limit",
                    store.request("big", 1, "big", previous -> new Summary(1, 10)));
            Config.connector_metadata_summary_max_partitions_per_table = perTable;
            // a lowered memory limit drops summaries at the next build, even one that publishes nothing
            store.buildNow("other", "other", previous -> new Summary(1, 4));
            limitBytes(5);
            store.request("missing", 1, "missing", previous -> null);
            store.awaitBuilds(10_000);
            assertEquals(1, store.estimateCount().get("MetadataSummary"));
        } finally {
            Config.connector_metadata_summary_max_partitions_per_table = perTable;
        }
    }

    @Test
    public void testRequestDoesNotWaitForAnEviction() throws Exception {
        java.util.concurrent.CountDownLatch held = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch release = new java.util.concurrent.CountDownLatch(1);
        // holds the monitor eviction takes
        Thread holder = new Thread(() -> {
            synchronized (store) {
                held.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        });
        holder.start();
        try {
            held.await();
            assertTimeoutPreemptively(java.time.Duration.ofSeconds(5),
                    () -> assertNull(store.request("waiting", 1, "waiting", previous -> new Summary(1, 1))));
        } finally {
            release.countDown();
            holder.join();
        }
        store.awaitBuilds(10_000);
        assertNotNull(store.published("waiting", 1));
    }
}
