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

    private static List<FileScanTask> unwrap(List<FileScanTask> sampled) {
        List<FileScanTask> out = new ArrayList<>();
        for (FileScanTask t : sampled) {
            out.add(((IcebergSampledScanTask) t).getDelegate());
        }
        return out;
    }

    // Many one-row files next to two big ones: the big ones are read for certain, weighted down to the inclusion rate
    // of the hashed rest, so a weighted count keeps the big files' share.
    @Test
    public void testWeightedSampleTakesBigFilesForCertain() throws Exception {
        List<FileScanTask> listing = new ArrayList<>();
        for (int i = 0; i < 600; i++) {
            listing.add(task("s3://b/small-" + i, 1));
        }
        FileScanTask big1 = task("s3://b/big-1", 5000);
        FileScanTask big2 = task("s3://b/big-2", 5000);
        listing.add(big1);
        listing.add(big2);
        Collections.shuffle(listing, new java.util.Random(7));

        List<FileScanTask> out = IcebergMetadata.pickWeightedSampleTasks(listing.iterator(), -1, 100, -1, 0);
        Assertions.assertEquals(100, out.size());
        double certainWeight = 98.0 / 600;
        double weightedBig = 0;
        double weightedSmall = 0;
        for (FileScanTask t : out) {
            IcebergSampledScanTask sampled = (IcebergSampledScanTask) t;
            if (sampled.getDelegate() == big1 || sampled.getDelegate() == big2) {
                Assertions.assertEquals(certainWeight, sampled.getWeight(), 1e-9);
                weightedBig += sampled.getWeight() * sampled.file().recordCount();
            } else {
                Assertions.assertEquals(1.0, sampled.getWeight(), 1e-9);
                weightedSmall += sampled.getWeight() * sampled.file().recordCount();
            }
        }
        Assertions.assertTrue(unwrap(out).containsAll(List.of(big1, big2)));
        // big files hold 10000 of 10600 rows
        Assertions.assertEquals(10000.0 / 10600, weightedBig / (weightedBig + weightedSmall), 1e-9);
    }

    // Files of one size: nothing reaches the certain threshold, every weight is 1 and the pick is the uniform one.
    @Test
    public void testWeightedSampleOnEvenFilesIsTheUniformPick() throws Exception {
        List<FileScanTask> listing = new ArrayList<>();
        for (int i = 0; i < 300; i++) {
            listing.add(task("s3://b/f-" + i, 10));
        }
        List<FileScanTask> uniform = IcebergMetadata.pickSampleTasks(listing.iterator(), 2000, 50, -1, 0);
        List<FileScanTask> weighted = IcebergMetadata.pickWeightedSampleTasks(listing.iterator(), 2000, 50, -1, 0);
        for (FileScanTask t : weighted) {
            Assertions.assertEquals(1.0, ((IcebergSampledScanTask) t).getWeight(), 1e-9);
        }
        Assertions.assertEquals(uniform, unwrap(weighted));
    }

    // Same with the rows or the bytes cap binding before the files cap: the threshold for a certain task follows how
    // many tasks the uniform pick actually takes, so equal-size tasks never qualify.
    @Test
    public void testWeightedSampleOnEvenFilesUnderRowsOrBytesCapIsTheUniformPick() throws Exception {
        List<FileScanTask> listing = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            listing.add(task("s3://b/f-" + i, 100));
        }
        // rows cap first
        Assertions.assertEquals(IcebergMetadata.pickSampleTasks(listing.iterator(), -1, 100, 400, 0),
                unwrap(IcebergMetadata.pickWeightedSampleTasks(listing.iterator(), -1, 100, 400, 0)));
        // bytes cap first
        Assertions.assertEquals(IcebergMetadata.pickSampleTasks(listing.iterator(), 300, 100, -1, 0),
                unwrap(IcebergMetadata.pickWeightedSampleTasks(listing.iterator(), 300, 100, -1, 0)));
    }

    // The certain part uses at most half of each cap: a big file over half the rows cap stays in the hashed pick.
    @Test
    public void testWeightedSampleCertainPartWithinHalfTheCaps() throws Exception {
        List<FileScanTask> listing = new ArrayList<>();
        for (int i = 0; i < 600; i++) {
            listing.add(task("s3://b/small-" + i, 1));
        }
        listing.add(task("s3://b/big", 5000));
        List<FileScanTask> out = IcebergMetadata.pickWeightedSampleTasks(listing.iterator(), -1, 100, 6000, 0);
        for (FileScanTask t : out) {
            Assertions.assertEquals(1.0, ((IcebergSampledScanTask) t).getWeight(), 1e-9);
        }
    }

    @Test
    public void testWeightedSampleSkipsATaskOverHalfTheCapsAndTakesTheNext() throws Exception {
        List<FileScanTask> listing = new ArrayList<>();
        for (int i = 0; i < 1000; i++) {
            listing.add(task("s3://b/small-" + i, 1000));
        }
        FileScanTask huge = task("s3://b/huge", 6_000_000);
        FileScanTask big = task("s3://b/big", 4_000_000);
        listing.add(huge);
        listing.add(big);
        // rows cap 10M: the 6M task is over half of it, the 4M one still fits and is certain
        List<FileScanTask> out = IcebergMetadata.pickWeightedSampleTasks(listing.iterator(), -1, 100, 10_000_000, 0);
        IcebergSampledScanTask certain = null;
        for (FileScanTask t : out) {
            IcebergSampledScanTask sampled = (IcebergSampledScanTask) t;
            if (sampled.getDelegate() == big) {
                certain = sampled;
            }
            if (sampled.getDelegate() == huge) {
                Assertions.assertEquals(1.0, sampled.getWeight(), 1e-9);
            }
        }
        Assertions.assertNotNull(certain);
        Assertions.assertTrue(certain.getWeight() < 1.0, String.valueOf(certain.getWeight()));
    }

    @Test
    public void testWeightedSampleWithOneFileCapIsTheUniformPick() throws Exception {
        List<FileScanTask> listing = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            listing.add(task("s3://b/small-" + i, 1));
        }
        listing.add(task("s3://b/big", 1000));
        List<FileScanTask> weighted = IcebergMetadata.pickWeightedSampleTasks(listing.iterator(), -1, 1, -1, 0);
        List<FileScanTask> uniform = IcebergMetadata.pickSampleTasks(listing.iterator(), -1, 1, -1, 0);
        Assertions.assertEquals(uniform, weighted);
        Assertions.assertEquals(1, weighted.size());
        Assertions.assertFalse(weighted.get(0) instanceof IcebergSampledScanTask);
    }

    @Test
    public void testWeightedIteratorNeedsFilesCap() throws Exception {
        CloseableIterator<FileScanTask> it =
                IcebergMetadata.boundedFileScanTaskIterator(new RecordingIterator(tasks(10, 100)), 250, -1, -1, 0, true);
        for (FileScanTask t : drain(it)) {
            Assertions.assertFalse(t instanceof IcebergSampledScanTask);
        }
    }
}
