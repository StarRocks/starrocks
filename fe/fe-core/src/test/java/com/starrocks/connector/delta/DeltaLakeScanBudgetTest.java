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

import com.starrocks.common.Pair;
import com.starrocks.connector.ScanBudgetSampler;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.FileStatus;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;

// Unit tests for the Delta Lake side of the bounded-cost statistics-scan budget.
public class DeltaLakeScanBudgetTest {
    private static final long ROW_SIZE = 100;

    private static Pair<FileScanTask, DeltaLakeAddFileStatsSerDe> file(String path, long size, long records) {
        return file(path, size, records, false);
    }

    private static Pair<FileScanTask, DeltaLakeAddFileStatsSerDe> file(String path, long size, long records,
                                                                      boolean estimated) {
        FileScanTask task = new FileScanTask(FileStatus.of(path, size, 0), records, Map.of(), null, estimated);
        return new Pair<>(task, null);
    }

    private static List<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> files(int n, long size, long records) {
        return files(n, size, records, false);
    }

    private static List<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> files(int n, long size, long records,
                                                                             boolean estimated) {
        List<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> list = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            list.add(file(String.format("s3://b/t/data/%05d.parquet", i), size, records, estimated));
        }
        return list;
    }

    private static class RecordingIterator
            implements CloseableIterator<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> {
        private final Iterator<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> delegate;
        boolean closed = false;
        int consumed = 0;

        RecordingIterator(List<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> tasks) {
            this.delegate = tasks.iterator();
        }

        @Override
        public boolean hasNext() {
            return delegate.hasNext();
        }

        @Override
        public Pair<FileScanTask, DeltaLakeAddFileStatsSerDe> next() {
            consumed++;
            return delegate.next();
        }

        @Override
        public void close() {
            closed = true;
        }
    }

    private static List<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> drain(
            CloseableIterator<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> it) {
        List<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> out = new ArrayList<>();
        while (it.hasNext()) {
            out.add(it.next());
        }
        try {
            it.close();
        } catch (java.io.IOException e) {
            throw new RuntimeException(e);
        }
        return out;
    }

    private static List<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> pick(
            List<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> tasks, long bytesCap, long filesCap, long rowsCap) {
        return DeltaLakeMetadata.pickSampleTasks(tasks.iterator(), ROW_SIZE, bytesCap, filesCap, rowsCap, 0);
    }

    @Test
    public void testFilesCapKeepsSmallestHashRun() {
        List<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> tasks = files(20, 1_000, 10);
        List<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> kept = pick(tasks, -1, 5, -1);
        Assertions.assertEquals(5, kept.size());
        // The kept tasks are the five smallest by hash, returned in listing order.
        long maxKeptHash = kept.stream().mapToLong(p -> DeltaLakeMetadata.sampleHash(p.first)).max().getAsLong();
        for (Pair<FileScanTask, DeltaLakeAddFileStatsSerDe> task : tasks) {
            if (!kept.contains(task)) {
                Assertions.assertTrue(DeltaLakeMetadata.sampleHash(task.first) >= maxKeptHash);
            }
        }
        List<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> sorted = new ArrayList<>(kept);
        sorted.sort(Comparator.comparingInt(tasks::indexOf));
        Assertions.assertEquals(sorted, kept);
    }

    @Test
    public void testRowsCapUsesAddFileRecords() {
        // 10 files x 100 records: rowsCap 350 -> four tasks (400 >= 350).
        Assertions.assertEquals(4, pick(files(10, 10_000, 100), -1, -1, 350).size());
    }

    @Test
    public void testBytesCapUsesAddFileSize() {
        // 10 files x 100 bytes, filesCap would allow 5, bytesCap 250 -> three tasks (300 >= 250).
        Assertions.assertEquals(3, pick(files(10, 100, 1), 250, 5, -1).size());
    }

    @Test
    public void testFirstCapWins() {
        // bytesCap trips at 3 tasks (300 >= 250), rowsCap would trip at 5 (50 >= 40). The tighter budget stops first.
        Assertions.assertEquals(3, pick(files(10, 100, 10), 250, 10, 40).size());
    }

    @Test
    public void testUnderBudgetKeepsEverything() {
        List<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> tasks = files(5, 100, 10);
        Assertions.assertEquals(5, pick(tasks, 10_000, 100, 10_000).size());
    }

    // An add-file without numRecords is marked estimated; the sampler falls back to bytes / row width, the same
    // estimate the scan itself makes for such a file.
    @Test
    public void testMissingNumRecordsFallsBackToBytesEstimate() {
        // 10 files x 1,000 bytes, rowSize 100 -> 10 estimated rows each; rowsCap 35 -> four files.
        Assertions.assertEquals(4, pick(files(10, 1_000, 0, true), -1, -1, 35).size());
        // A known record count wins over the byte estimate: 2 records in a 10,000-byte file is 2 rows, not 100.
        Assertions.assertEquals(3, pick(files(10, 10_000, 2), -1, -1, 5).size());
    }

    @Test
    public void testTinyMissingRecordsFilesStillBindRowsCap() {
        // Files smaller than one row: the byte estimate floors to 0, but each non-empty unknown file costs 1 row.
        Assertions.assertEquals(5, pick(files(10, 10, 0, true), -1, -1, 5).size());
    }

    @Test
    public void testEmptyFilesAreSkippedBeforeSampling() {
        List<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> tasks = new ArrayList<>();
        tasks.add(file("s3://b/t/data/empty-exact.parquet", 100, 0));
        tasks.add(file("s3://b/t/data/empty-estimated.parquet", 0, 0, true));
        tasks.add(file("s3://b/t/data/a.parquet", 100, 10));
        tasks.add(file("s3://b/t/data/b.parquet", 100, 20));
        List<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> out = drain(
                DeltaLakeMetadata.boundedFileScanTaskIterator(new RecordingIterator(tasks), ROW_SIZE, -1, 1, -1, 0));
        Assertions.assertEquals(1, out.size());
        Assertions.assertTrue(out.get(0).first.getRecords() > 0);
        Assertions.assertTrue(out.get(0).first.getFileStatus().getPath().endsWith("a.parquet")
                || out.get(0).first.getFileStatus().getPath().endsWith("b.parquet"));
    }

    @Test
    public void testEnumerationLimitStopsListing() {
        List<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> all = files(100, 100, 1);
        RecordingIterator delegate = new RecordingIterator(all);
        List<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> out = drain(
                DeltaLakeMetadata.boundedFileScanTaskIterator(delegate, ROW_SIZE, -1, 4, -1, 20));
        Assertions.assertEquals(4, out.size());
        Assertions.assertEquals(20, delegate.consumed);
        Assertions.assertTrue(delegate.closed);
        Assertions.assertTrue(all.subList(0, 20).containsAll(out));
        // Unlimited (<= 0) lists everything.
        RecordingIterator full = new RecordingIterator(all);
        drain(DeltaLakeMetadata.boundedFileScanTaskIterator(full, ROW_SIZE, -1, 4, -1, 0));
        Assertions.assertEquals(100, full.consumed);
    }

    @Test
    public void testSampleIsRepeatableAcrossListingOrder() {
        List<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> listing = files(200, 100, 10);
        List<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> reversed = new ArrayList<>(listing);
        java.util.Collections.reverse(reversed);
        Set<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> a = new HashSet<>(pick(listing, -1, -1, 200));
        Set<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> b = new HashSet<>(pick(reversed, -1, -1, 200));
        Assertions.assertEquals(20, a.size());
        Assertions.assertEquals(a, b);
    }

    @Test
    public void testBoundedIteratorClosesDelegateAndPicksUnderCaps() {
        RecordingIterator delegate = new RecordingIterator(files(10, 100, 100));
        List<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> out = drain(
                DeltaLakeMetadata.boundedFileScanTaskIterator(delegate, ROW_SIZE, -1, -1, 350, 0));
        Assertions.assertEquals(4, out.size());
        Assertions.assertTrue(delegate.closed);
        Assertions.assertEquals(10, delegate.consumed);
    }

    @Test
    public void testMaxEnumeratedFollowsFilesCap() {
        Assertions.assertEquals(100_000, ScanBudgetSampler.maxEnumeratedFiles(1000, 100));
        Assertions.assertEquals(0, ScanBudgetSampler.maxEnumeratedFiles(0, 100));
    }
}
