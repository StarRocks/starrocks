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

package com.starrocks.connector;

import com.google.common.base.Strings;
import com.google.common.hash.Hashing;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.PriorityQueue;
import java.util.function.Function;

// Bounded-cost statistics-scan budget (design 2.2), shared by the connectors whose statistics scans are cut
// by (bytes, files, rows) caps. Each connector supplies a task view - what it reads (path hash), how many bytes
// and how many rows - and the sampler keeps the tasks with the smallest hash, just enough to reach the first
// positive cap (soft cap: the task that trips it is kept). Ranking by hash rather than by listing order spreads
// the sample over the whole table: listing order follows write order, so a prefix of it is one narrow slice of a
// table that was written sorted or clustered by some column, and its statistics would be stored as the whole
// table's. The hash makes the pick repeatable across runs and independent of listing order.
public final class ScanBudgetSampler {
    private static final Logger LOG = LogManager.getLogger(ScanBudgetSampler.class);

    private ScanBudgetSampler() {
    }

    // One task as the sampler sees it: its hash rank, its byte size, its estimated row count and the data files it opens.
    public record Task(long hash, long bytes, long rows, long files) {
        public Task(long hash, long bytes, long rows) {
            this(hash, bytes, rows, 1);
        }
    }

    // A picked-sample iterator that closes the delegate. Its close() is unchecked so callers can use it in
    // try-with-resources without adding a catch for a close failure.
    public interface CloseableTaskIterator<T> extends Iterator<T>, AutoCloseable {
        @Override
        void close();
    }

    // How many tasks a capped statistics scan lists: `ratio` times the files cap, so the share of listed files
    // that is read stays the same when the cap moves. 0 (no limit) without a files cap or a positive ratio.
    public static long maxEnumeratedFiles(long filesCap, long ratio) {
        if (filesCap <= 0 || ratio <= 0) {
            return 0;
        }
        return filesCap > Long.MAX_VALUE / ratio ? 0 : filesCap * ratio;
    }

    // Hash of where the task reads, so a file split into several tasks gives each split its own rank.
    public static long sampleHash(String location, long offset) {
        return Hashing.murmur3_128().newHasher()
                .putUnencodedChars(Strings.nullToEmpty(location))
                .putLong(offset)
                .hash().asLong();
    }

    // Wraps a lazy task iterator with the bounded-cost statistics-scan budget. Returns the picked tasks in
    // listing order; the delegate is drained (planner metadata only) and closed as soon as the sample is picked.
    // `maxEnumerated` (> 0) bounds the drain: past that many tasks the delegate is closed and the sample is
    // picked among the tasks listed so far, so FE planning work stays bounded on a table with very many files,
    // at the price of a sample spread over a listing prefix instead of the whole scope.
    public static <T, D extends Iterator<T> & AutoCloseable> CloseableTaskIterator<T> boundedIterator(
            D delegate, Function<T, Task> view, long bytesCap, long filesCap, long rowsCap, long maxEnumerated) {
        return new CloseableTaskIterator<>() {
            private Iterator<T> picked = null;
            private boolean closed = false;

            @Override
            public boolean hasNext() {
                return pick().hasNext();
            }

            @Override
            public T next() {
                return pick().next();
            }

            private Iterator<T> pick() {
                if (picked == null) {
                    try {
                        picked = pickSampleTasks(delegate, view, bytesCap, filesCap, rowsCap, maxEnumerated).iterator();
                    } finally {
                        close();
                    }
                }
                return picked;
            }

            // Idempotent: the delegate is closed as soon as it has been drained, and again by the caller.
            @Override
            public void close() {
                if (closed) {
                    return;
                }
                closed = true;
                try {
                    delegate.close();
                } catch (Exception e) {
                    LOG.warn("close budgeted scan task iterator failed", e);
                }
            }
        };
    }

    private static final class RankedTask<T> {
        final T task;
        final long hash;
        final long seq;
        final long bytes;
        final long rows;
        final long files;

        RankedTask(T task, long hash, long seq, long bytes, long rows, long files) {
            this.task = task;
            this.hash = hash;
            this.seq = seq;
            this.bytes = bytes;
            this.rows = rows;
            this.files = files;
        }
    }

    // Bottom-k by hash: a max-heap holds the smallest-hash tasks seen so far, and its largest is dropped whenever
    // the rest still reach a cap, so the heap is always the shortest hash-ordered run that reaches one. A task
    // with a larger hash than everything kept is dropped right away once a cap is reached. Returned in listing
    // order. Stops listing after `maxEnumerated` tasks when it is positive.
    public static <T> List<T> pickSampleTasks(Iterator<T> tasks, Function<T, Task> view, long bytesCap, long filesCap,
                                              long rowsCap, long maxEnumerated) {
        PriorityQueue<RankedTask<T>> heap = new PriorityQueue<>(
                Comparator.comparingLong((RankedTask<T> t) -> t.hash).thenComparingLong(t -> t.seq).reversed());
        long bytes = 0;
        long rows = 0;
        long files = 0;
        long seq = 0;
        while (true) {
            if (maxEnumerated > 0 && seq >= maxEnumerated) {
                LOG.info("[ExternalStats] statistics sample stopped listing files after {} tasks " +
                        "(connector_table_analyze_sample_enumeration_ratio); picked among those", seq);
                break;
            }
            if (!tasks.hasNext()) {
                break;
            }
            T task = tasks.next();
            Task meta = view.apply(task);
            RankedTask<T> ranked = new RankedTask<>(task, meta.hash(), seq++, meta.bytes(), meta.rows(), meta.files());
            heap.add(ranked);
            bytes += ranked.bytes;
            rows += ranked.rows;
            files += ranked.files;
            while (heap.size() > 1) {
                RankedTask<T> top = heap.peek();
                if (!capReached(bytes - top.bytes, files - top.files, rows - top.rows,
                        bytesCap, filesCap, rowsCap)) {
                    break;
                }
                heap.poll();
                bytes -= top.bytes;
                rows -= top.rows;
                files -= top.files;
            }
        }
        List<RankedTask<T>> kept = new ArrayList<>(heap);
        kept.sort(Comparator.comparingLong(t -> t.seq));
        if (seq > kept.size()) {
            LOG.info("[ExternalStats] statistics sample picked | listed={} picked={} files={} bytes={} rows={} " +
                            "caps=(bytes={},files={},rows={})", seq, kept.size(), files, bytes, rows,
                    bytesCap, filesCap, rowsCap);
        }
        List<T> out = new ArrayList<>(kept.size());
        for (RankedTask<T> t : kept) {
            out.add(t.task);
        }
        return out;
    }

    private static boolean capReached(long bytes, long files, long rows, long bytesCap, long filesCap,
                                      long rowsCap) {
        return (bytesCap > 0 && bytes >= bytesCap) || (filesCap > 0 && files >= filesCap)
                || (rowsCap > 0 && rows >= rowsCap);
    }
}
