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

import com.google.common.annotations.VisibleForTesting;
import com.starrocks.common.Config;
import com.starrocks.common.ThreadPoolManager;
import com.starrocks.memory.MemoryTrackable;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * The metadata summaries of the external tables of this FE, at most one per table: that of the latest version a query
 * asked for. Connectors build them on a pool of their own, apart from the pools that plan scans and from ANALYZE.
 * <p>
 * The planner only reads ({@link #published}, {@link #kept}): it never builds a summary nor waits for one. A query that
 * finds none for the version it reads asks for it ({@link #request}) and estimates without it meanwhile, or from the
 * kept summary of an earlier version. One build per table runs at a time, with a bounded queue; a table that fails is
 * not tried again for a while. All summaries together take at most {@code connector_metadata_summary_memory_ratio} of
 * the FE heap by their estimated size: the least recently used are dropped. Nothing is persisted or sent to other
 * FEs; a restarted FE builds them again.
 */
public final class ConnectorMetadataSummaryStore implements MemoryTrackable {
    private static final Logger LOG = LogManager.getLogger(ConnectorMetadataSummaryStore.class);
    private static final long RETRY_AFTER_FAILURE_MS = TimeUnit.MINUTES.toMillis(5);
    private static final long RETRY_AFTER_TOO_LARGE_MS = TimeUnit.HOURS.toMillis(1);

    private static final ConnectorMetadataSummaryStore INSTANCE = new ConnectorMetadataSummaryStore();

    /**
     * Builds the summary of a table version from the published one of an earlier version, or from nothing.
     * Returns null to publish nothing (a version older than the published one, a cancelled build).
     */
    @FunctionalInterface
    public interface Builder {
        ConnectorMetadataSummary build(ConnectorMetadataSummary previous);
    }

    /**
     * The summary a scan of a version counts over: the one of that version ({@code commitsBehind} 0), or the kept one of
     * an earlier version the scanned one only appended to, {@code commitsBehind} commits back.
     */
    public record Lookup(ConnectorMetadataSummary summary, int commitsBehind) {
        public boolean stale() {
            return commitsBehind > 0;
        }
    }

    private static final class Entry {
        final ConnectorMetadataSummary summary;
        volatile long lastAccessMillis = System.currentTimeMillis();

        Entry(ConnectorMetadataSummary summary) {
            this.summary = summary;
        }
    }

    // by table key (connector and table identity)
    private final Map<String, Entry> summaries = new ConcurrentHashMap<>();
    private final Set<String> building = ConcurrentHashMap.newKeySet();
    // a table not built again before a time, after a failure or for its size; dropped once that time passes, or for a
    // table too large, once the limit it ran past is raised above the one it ran under: the per-table partition limit
    // (tooLargeAt) or the files a build may read (tooManyFilesAt); -1 when not that limit
    private record Backoff(long untilMillis, String reason, long tooLargeAt, long tooManyFilesAt) {
        boolean expired() {
            return System.currentTimeMillis() >= untilMillis
                    || (tooLargeAt >= 0 && Config.connector_metadata_summary_max_partitions_per_table > tooLargeAt)
                    || (tooManyFilesAt >= 0 && maxFilesToRead() > tooManyFilesAt);
        }
    }

    private final Map<String, Backoff> backoffs = new ConcurrentHashMap<>();
    private volatile ThreadPoolExecutor executor;

    public static ConnectorMetadataSummaryStore get() {
        return INSTANCE;
    }

    /** The summary of {@code version} of the table, when it is published; null otherwise. */
    public ConnectorMetadataSummary published(String tableKey, long version) {
        Entry entry = summaries.get(tableKey);
        if (entry == null || entry.summary.version() != version) {
            return null;
        }
        // one built before the per-table limit was lowered below it is not used
        if (entry.summary.partitionCount() > Config.connector_metadata_summary_max_partitions_per_table) {
            return null;
        }
        entry.lastAccessMillis = System.currentTimeMillis();
        return entry.summary;
    }

    /**
     * The summary to count a scan of {@code version} over: the published one of that version, else the kept one of an
     * earlier version when {@code lineage} tells the scanned version only appended to it; null otherwise.
     */
    public Lookup lookup(String tableKey, long version, SummaryLineage lineage) {
        Entry entry = summaries.get(tableKey);
        if (entry == null
                || entry.summary.partitionCount() > Config.connector_metadata_summary_max_partitions_per_table) {
            return null;
        }
        entry.lastAccessMillis = System.currentTimeMillis();
        long keptVersion = entry.summary.version();
        if (keptVersion == version) {
            return new Lookup(entry.summary, 0);
        }
        // asked again by every query: a version number may be committed again after a rollback, and a failure to
        // read the history now is not one later
        int behind;
        try {
            behind = lineage.appendOnlyCommitsSince(keptVersion, version);
        } catch (RuntimeException e) {
            LOG.debug("Failed to tell the commits of {} from version {} to {}", tableKey, keptVersion, version, e);
            behind = -1;
        }
        return behind > 0 ? new Lookup(entry.summary, behind) : null;
    }

    /**
     * The summary kept for the table, whatever version it is of; null when none is kept. While the summary of a newer
     * version is built, a connector may estimate from this one when it knows how the versions differ.
     */
    public ConnectorMetadataSummary kept(String tableKey) {
        Entry entry = summaries.get(tableKey);
        if (entry == null
                || entry.summary.partitionCount() > Config.connector_metadata_summary_max_partitions_per_table) {
            return null;
        }
        entry.lastAccessMillis = System.currentTimeMillis();
        return entry.summary;
    }

    /**
     * Asks for the summary of {@code version} to be built in the background; returns at once. Nothing is queued when
     * it is published or a build of the table is running, when the table is waiting to be retried, or when the queue
     * is full.
     *
     * @param name for the log: the table and the version
     * @return why nothing was queued, for the trace; null when queued
     */
    public String request(String tableKey, long version, String name, Builder builder) {
        Entry kept = summaries.get(tableKey);
        if (kept != null && kept.summary.version() == version) {
            if (kept.summary.partitionCount() > Config.connector_metadata_summary_max_partitions_per_table) {
                summaries.remove(tableKey, kept);
                return "over the per-table partition limit";
            }
            return "published";
        }
        Backoff backoff = backoffs.get(tableKey);
        if (backoff != null) {
            if (!backoff.expired()) {
                return "not retried yet: " + backoff.reason();
            }
            backoffs.remove(tableKey, backoff);
        }
        // the backoffs of tables no query asks for any more
        if (backoffs.size() > 1000) {
            backoffs.values().removeIf(Backoff::expired);
        }
        if (!building.add(tableKey)) {
            return "building";
        }
        // a build that ended between the checks above and taking the slot published the summary or backed off
        Entry built = summaries.get(tableKey);
        Backoff failed = backoffs.get(tableKey);
        if ((built != null && built.summary.version() == version) || (failed != null && !failed.expired())) {
            building.remove(tableKey);
            return built != null && built.summary.version() == version ? "published" : "not retried yet: "
                    + failed.reason();
        }
        try {
            executor().execute(() -> build(tableKey, name, builder));
            return null;
        } catch (RejectedExecutionException e) {
            building.remove(tableKey);
            return "queue full";
        }
    }

    /** Builds and publishes a summary now, on the calling thread: for tests. */
    @VisibleForTesting
    public ConnectorMetadataSummary buildNow(String tableKey, String name, Builder builder) {
        building.add(tableKey);
        build(tableKey, name, builder);
        Entry entry = summaries.get(tableKey);
        return entry == null ? null : entry.summary;
    }

    /** Waits up to {@code timeoutMillis} for the queued builds to finish: for tests. */
    @VisibleForTesting
    public void awaitBuilds(long timeoutMillis) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMillis;
        while (!building.isEmpty() && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }
    }

    @VisibleForTesting
    public void clear() {
        summaries.clear();
        building.clear();
        backoffs.clear();
    }

    private void build(String tableKey, String name, Builder builder) {
        long start = System.nanoTime();
        // the per-table limit this build runs under, read before the builder reads it
        long limit = Config.connector_metadata_summary_max_partitions_per_table;
        try {
            // summaries over a lowered memory limit are dropped by the next build, here on the build thread rather
            // than on the planning thread that asked for it
            evict();
            Entry previous = summaries.get(tableKey);
            ConnectorMetadataSummary summary = builder.build(previous == null ? null : previous.summary);
            if (summary == null) {
                return;
            }
            if (cost(summary) > memoryLimit()) {
                // published, it would only push out the others and then itself
                throw new ConnectorMetadataSummary.TooLargeException(
                        "about " + summary.estimatedBytes() + " bytes, over the store's budget");
            }
            summaries.put(tableKey, new Entry(summary));
            backoffs.remove(tableKey);
            evict();
            LOG.info("Built the metadata summary of {}: {} partitions, about {} bytes, in {} ms", name,
                    summary.partitionCount(), summary.estimatedBytes(),
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
        } catch (ConnectorMetadataSummary.TooLargeException e) {
            summaries.remove(tableKey);
            fail(tableKey, "too large: " + e.getMessage(), RETRY_AFTER_TOO_LARGE_MS,
                    e.overFileLimit() ? -1 : limit, e.fileLimit());
        } catch (Throwable e) {
            LOG.warn("Failed to build the metadata summary of {}", name, e);
            fail(tableKey, "failed: " + e.getMessage(), RETRY_AFTER_FAILURE_MS, -1, -1);
        } finally {
            building.remove(tableKey);
        }
    }

    private void fail(String tableKey, String reason, long retryMillis, long tooLargeAt, long tooManyFilesAt) {
        backoffs.put(tableKey,
                new Backoff(System.currentTimeMillis() + retryMillis, reason, tooLargeAt, tooManyFilesAt));
    }

    // a summary costs at least a byte, so summaries of empty tables are dropped too
    private static long cost(Entry entry) {
        return cost(entry.summary);
    }

    private static long cost(ConnectorMetadataSummary summary) {
        return Math.max(1, summary.estimatedBytes());
    }

    /** The most file entries a build may read; Long.MAX_VALUE when not limited. */
    public static long maxFilesToRead() {
        long max = Config.connector_metadata_summary_max_data_files_per_build;
        return max > 0 ? max : Long.MAX_VALUE;
    }

    /** Throws {@link ConnectorMetadataSummary.TooLargeException} when a build would read more file entries than allowed. */
    public static void checkFilesToRead(long files) {
        long max = maxFilesToRead();
        if (files > max) {
            throw new ConnectorMetadataSummary.TooLargeException(files + " files to read, more than " + max, max);
        }
    }

    private static long memoryLimit() {
        return Math.round(Runtime.getRuntime().maxMemory() * Config.connector_metadata_summary_memory_ratio);
    }

    // Drops the least recently used summaries while all take more of the heap than allowed.
    private synchronized void evict() {
        long limit = memoryLimit();
        long total = summaries.values().stream().mapToLong(ConnectorMetadataSummaryStore::cost).sum();
        if (total <= limit) {
            return;
        }
        // the access times read once: a hit may move one while the candidates are sorted
        record Candidate(String key, Entry entry, long accessMillis) {
        }
        List<Candidate> candidates = summaries.entrySet().stream()
                .map(entry -> new Candidate(entry.getKey(), entry.getValue(), entry.getValue().lastAccessMillis))
                .sorted(Comparator.comparingLong(Candidate::accessMillis)).toList();
        for (Candidate candidate : candidates) {
            if (total <= limit) {
                break;
            }
            if (summaries.remove(candidate.key(), candidate.entry())) {
                total -= cost(candidate.entry());
            }
        }
    }

    @Override
    public long estimateSize() {
        return summaries.values().stream().mapToLong(entry -> entry.summary.estimatedBytes()).sum();
    }

    @Override
    public Map<String, Long> estimateCount() {
        Map<String, Long> counts = new HashMap<>();
        counts.put("MetadataSummary", (long) summaries.size());
        counts.put("MetadataSummaryPartition",
                summaries.values().stream().mapToLong(entry -> entry.summary.partitionCount()).sum());
        return counts;
    }

    private ThreadPoolExecutor executor() {
        ThreadPoolExecutor pool = executor;
        if (pool == null) {
            synchronized (this) {
                if (executor == null) {
                    executor = ThreadPoolManager.newDaemonFixedThreadPoolWithAbortPolicy(
                            Math.max(1, Config.connector_metadata_summary_build_threads),
                            Math.max(1, Config.connector_metadata_summary_build_queue_size),
                            "connector-metadata-summary", true);
                }
                pool = executor;
            }
        }
        return pool;
    }
}
