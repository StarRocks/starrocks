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

import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.io.CloseableIterator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;

// Unit tests for the bounded-cost statistics-scan budget helpers (design 2.2/2.4).
public class IcebergScanBudgetTest {

    // A CloseableIterator over an in-memory list that records whether close() was called, so we can assert
    // the budget stops the underlying planner early instead of draining it.
    private static class RecordingIterator implements CloseableIterator<FileScanTask> {
        private final Iterator<FileScanTask> delegate;
        boolean closed = false;
        int consumed = 0;

        RecordingIterator(List<FileScanTask> tasks) {
            this.delegate = tasks.iterator();
        }

        @Override
        public boolean hasNext() {
            return delegate.hasNext();
        }

        @Override
        public FileScanTask next() {
            consumed++;
            return delegate.next();
        }

        @Override
        public void close() {
            closed = true;
        }
    }

    // task.length() controls the byte budget; file().recordCount()/fileSizeInBytes() feed the row estimate.
    private static FileScanTask task(long length, long recordCount, long fileSizeInBytes) {
        FileScanTask task = Mockito.mock(FileScanTask.class);
        Mockito.when(task.length()).thenReturn(length);
        DataFile file = Mockito.mock(DataFile.class);
        Mockito.when(file.recordCount()).thenReturn(recordCount);
        Mockito.when(file.fileSizeInBytes()).thenReturn(fileSizeInBytes);
        Mockito.when(task.file()).thenReturn(file);
        return task;
    }

    private static FileScanTask task(String location, long length) {
        FileScanTask task = task(length, length, length);
        Mockito.when(task.file().location()).thenReturn(location);
        return task;
    }

    private static List<FileScanTask> tasks(int n, long length) {
        List<FileScanTask> list = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            list.add(task(length, length, length));
        }
        return list;
    }

    private static List<FileScanTask> drain(CloseableIterator<FileScanTask> it) throws Exception {
        List<FileScanTask> out = new ArrayList<>();
        while (it.hasNext()) {
            out.add(it.next());
        }
        it.close();
        return out;
    }

    @Test
    public void testBytesCapSoftStopWithOvershoot() throws Exception {
        // 10 tasks x 100 bytes. bytesCap = 250 -> three tasks (300 bytes) are kept: the task that trips the cap
        // is kept (soft cap, one-task overshoot).
        RecordingIterator delegate = new RecordingIterator(tasks(10, 100));
        List<FileScanTask> out = drain(IcebergMetadata.boundedFileScanTaskIterator(delegate, 250, -1, -1));
        Assertions.assertEquals(3, out.size());
        // The planner is listed in full to rank every task, then closed.
        Assertions.assertTrue(delegate.closed);
        Assertions.assertEquals(10, delegate.consumed);
    }

    @Test
    public void testEnumerationLimitStopsListing() throws Exception {
        // Past maxEnumerated the planner is closed and the sample is picked among the tasks listed so far.
        List<FileScanTask> all = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            all.add(task("f" + i, 100));
        }
        RecordingIterator delegate = new RecordingIterator(all);
        List<FileScanTask> out = drain(IcebergMetadata.boundedFileScanTaskIterator(delegate, -1, 4, -1, 20));
        Assertions.assertEquals(4, out.size());
        Assertions.assertEquals(20, delegate.consumed);
        Assertions.assertTrue(delegate.closed);
        Assertions.assertTrue(all.subList(0, 20).containsAll(out));
        // Unlimited (<= 0) lists everything.
        RecordingIterator full = new RecordingIterator(all);
        drain(IcebergMetadata.boundedFileScanTaskIterator(full, -1, 4, -1, 0));
        Assertions.assertEquals(100, full.consumed);
    }

    @Test
    public void testEnumerationLimitFollowsFilesCap() {
        Assertions.assertEquals(100_000, IcebergMetadata.maxEnumeratedFiles(1000, 100));
        Assertions.assertEquals(500_000, IcebergMetadata.maxEnumeratedFiles(5000, 100));
        // No files cap or no ratio: unlimited, and no overflow into a negative limit.
        Assertions.assertEquals(0, IcebergMetadata.maxEnumeratedFiles(0, 100));
        Assertions.assertEquals(0, IcebergMetadata.maxEnumeratedFiles(1000, 0));
        Assertions.assertEquals(0, IcebergMetadata.maxEnumeratedFiles(Long.MAX_VALUE / 2, 100));
    }

    @Test
    public void testFilesCap() throws Exception {
        RecordingIterator delegate = new RecordingIterator(tasks(10, 100));
        List<FileScanTask> out = drain(IcebergMetadata.boundedFileScanTaskIterator(delegate, -1, 4, -1));
        Assertions.assertEquals(4, out.size());
        Assertions.assertTrue(delegate.closed);
    }

    @Test
    public void testRowsCap() throws Exception {
        // Each whole-file task estimates recordCount rows = 100. rowsCap = 350 -> stops after 4 tasks (400 >= 350).
        RecordingIterator delegate = new RecordingIterator(tasks(10, 100));
        List<FileScanTask> out = drain(IcebergMetadata.boundedFileScanTaskIterator(delegate, -1, -1, 350));
        Assertions.assertEquals(4, out.size());
    }

    @Test
    public void testFirstCapWins() throws Exception {
        // bytesCap trips at 3 tasks (300 >= 250), filesCap would trip at 5. The tighter budget stops first.
        RecordingIterator delegate = new RecordingIterator(tasks(10, 100));
        List<FileScanTask> out = drain(IcebergMetadata.boundedFileScanTaskIterator(delegate, 250, 5, -1));
        Assertions.assertEquals(3, out.size());
    }

    @Test
    public void testUnderBudgetDrainsFully() throws Exception {
        // No cap is reached -> every task is returned and the delegate is exhausted naturally.
        RecordingIterator delegate = new RecordingIterator(tasks(5, 100));
        List<FileScanTask> out = drain(IcebergMetadata.boundedFileScanTaskIterator(delegate, 10000, 100, 100000));
        Assertions.assertEquals(5, out.size());
    }

    @Test
    public void testEstimateTaskRowsWholeFile() {
        // task.length() >= fileSizeInBytes -> exact record count.
        Assertions.assertEquals(1000, IcebergMetadata.estimateTaskRows(task(500, 1000, 500)));
    }

    @Test
    public void testEstimateTaskRowsProrated() {
        // Split covers half the file bytes -> ~half the rows.
        Assertions.assertEquals(500, IcebergMetadata.estimateTaskRows(task(500, 1000, 1000)));
    }

    @Test
    public void testEstimateTaskRowsDegenerate() {
        // Zero file size cannot be pro-rated; fall back to the record count (or 0 when unknown).
        Assertions.assertEquals(1000, IcebergMetadata.estimateTaskRows(task(500, 1000, 0)));
        Assertions.assertEquals(0, IcebergMetadata.estimateTaskRows(task(500, 0, 0)));
    }

    // A table written sorted by some column lists its files in that order, so the first files hold only one end
    // of the range. The sample must come from across the listing, not its head.
    @Test
    public void testSampleSpreadsOverListing() throws Exception {
        List<FileScanTask> listing = new ArrayList<>();
        for (int i = 0; i < 1000; i++) {
            listing.add(task(String.format("s3://b/t/data/%05d.parquet", i), 100));
        }
        List<FileScanTask> out = drain(IcebergMetadata.boundedFileScanTaskIterator(
                new RecordingIterator(listing), -1, 50, -1));
        Assertions.assertEquals(50, out.size());
        int[] positions = out.stream().mapToInt(listing::indexOf).sorted().toArray();
        // Kept in listing order, and spread: some from each tenth of the listing.
        Assertions.assertTrue(positions[0] < 100);
        Assertions.assertTrue(positions[positions.length - 1] >= 900);
        Assertions.assertTrue(positions[positions.length / 2] > 200 && positions[positions.length / 2] < 800);
    }

    // The same files are picked whatever order the planner lists them in, so repeated runs agree.
    @Test
    public void testSampleIndependentOfListingOrder() throws Exception {
        List<FileScanTask> listing = new ArrayList<>();
        for (int i = 0; i < 200; i++) {
            listing.add(task("f-" + i, 100));
        }
        List<FileScanTask> reversed = new ArrayList<>(listing);
        Collections.reverse(reversed);
        Set<FileScanTask> a = new HashSet<>(drain(IcebergMetadata.boundedFileScanTaskIterator(
                new RecordingIterator(listing), -1, -1, 2000)));
        Set<FileScanTask> b = new HashSet<>(drain(IcebergMetadata.boundedFileScanTaskIterator(
                new RecordingIterator(reversed), -1, -1, 2000)));
        Assertions.assertEquals(20, a.size());
        Assertions.assertEquals(a, b);
    }

    // Uneven task sizes: the kept set is the shortest hash-ordered run that reaches the cap, so dropping its
    // largest-hash task must leave the cap unreached.
    @Test
    public void testSampleIsMinimalRunReachingCap() throws Exception {
        List<FileScanTask> listing = new ArrayList<>();
        for (int i = 0; i < 300; i++) {
            listing.add(task("g-" + i, 10 + (i * 37) % 200));
        }
        List<FileScanTask> out = drain(IcebergMetadata.boundedFileScanTaskIterator(
                new RecordingIterator(listing), 5000, -1, -1));
        long bytes = out.stream().mapToLong(FileScanTask::length).sum();
        Assertions.assertTrue(bytes >= 5000);
        FileScanTask last = out.stream().max(Comparator.comparingLong(IcebergMetadata::sampleHash)).get();
        Assertions.assertTrue(bytes - last.length() < 5000);
        long maxKept = IcebergMetadata.sampleHash(last);
        for (FileScanTask t : listing) {
            if (!out.contains(t)) {
                Assertions.assertTrue(IcebergMetadata.sampleHash(t) > maxKept);
            }
        }
    }
}
