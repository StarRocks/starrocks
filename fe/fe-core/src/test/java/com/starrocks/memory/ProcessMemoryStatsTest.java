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

package com.starrocks.memory;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.StringReader;
import java.lang.management.MemoryPoolMXBean;
import java.lang.management.MemoryType;
import java.lang.management.MemoryUsage;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ProcessMemoryStatsTest {
    private static final long KB = 1024L;
    private static final long MB = 1024L * KB;
    private static final long GB = 1024L * MB;
    // VmRSS of data/proc_self_status_normal
    private static final long NORMAL_RSS_BYTES = 6291456L * KB;
    private static final Path NO_PROC = Paths.get("/nonexistent/proc/self/status");

    private static Path resource(String name) throws URISyntaxException {
        return Paths.get(ProcessMemoryStatsTest.class.getClassLoader().getResource("data/" + name).toURI());
    }

    private static MemoryPoolMXBean pool(String name, MemoryType type, MemoryUsage collectionUsage) {
        MemoryPoolMXBean pool = Mockito.mock(MemoryPoolMXBean.class);
        Mockito.when(pool.getName()).thenReturn(name);
        Mockito.when(pool.getType()).thenReturn(type);
        Mockito.when(pool.getCollectionUsage()).thenReturn(collectionUsage);
        return pool;
    }

    private static MemoryPoolMXBean heapPool(String name, long usedAfterGc) {
        return pool(name, MemoryType.HEAP, new MemoryUsage(0, usedAfterGc, usedAfterGc, -1));
    }

    private static MemoryPoolMXBean nonHeapPool(String name) {
        return pool(name, MemoryType.NON_HEAP, null);
    }

    // the heap side only
    private static ProcessMemoryStats statsOf(List<MemoryPoolMXBean> pools, LongSupplier heapMax) {
        return new ProcessMemoryStats(() -> pools, heapMax, NO_PROC, () -> 16 * GB);
    }

    // the process side only
    private static ProcessMemoryStats statsOf(Path procStatusFile, LongSupplier memoryLimit) {
        return new ProcessMemoryStats(List::of, () -> 8 * GB, procStatusFile, memoryLimit);
    }

    private static ProcessMemoryStats statsOf(List<MemoryPoolMXBean> pools) {
        return statsOf(pools, () -> 8 * GB);
    }

    private static List<String> selectedNames(String... poolNames) {
        List<MemoryPoolMXBean> pools = new ArrayList<>();
        for (String name : poolNames) {
            pools.add(heapPool(name, 0));
        }
        pools.add(nonHeapPool("Metaspace"));
        pools.add(nonHeapPool("CodeHeap 'non-nmethods'"));
        return ProcessMemoryStats.selectOldGenPools(pools).stream()
                .map(MemoryPoolMXBean::getName).collect(Collectors.toList());
    }

    @Test
    public void testSelectOldGenPools() {
        // the collectors GcNames lists
        assertEquals(List.of("G1 Old Gen"), selectedNames("G1 Eden Space", "G1 Survivor Space", "G1 Old Gen"));
        assertEquals(List.of("PS Old Gen"), selectedNames("PS Eden Space", "PS Survivor Space", "PS Old Gen"));
        assertEquals(List.of("Tenured Gen"), selectedNames("Eden Space", "Survivor Space", "Tenured Gen"));
        // generational collectors it does not list
        assertEquals(List.of("ZGC Old Generation"), selectedNames("ZGC Old Generation", "ZGC Young Generation"));
        assertEquals(List.of("Shenandoah Old Gen"), selectedNames("Shenandoah Young Gen", "Shenandoah Old Gen"));
        // one heap pool, no generations: the whole heap
        assertEquals(List.of("ZHeap"), selectedNames("ZHeap"));
        assertEquals(List.of("Shenandoah"), selectedNames("Shenandoah"));
        // no heap pool at all
        assertEquals(List.of(), selectedNames());
    }

    @Test
    public void testOldGenUsedAfterGc() {
        // only the old generation counts, whatever the other pools hold
        assertEquals(611 * MB, statsOf(List.of(heapPool("G1 Eden Space", 7 * MB), heapPool("G1 Survivor Space", 3 * MB),
                heapPool("G1 Old Gen", 611 * MB), nonHeapPool("Metaspace"))).getOldGenUsedAfterGcBytes());
        // no collection of the old generation yet: the JVM reports 0
        assertEquals(0, statsOf(List.of(heapPool("G1 Eden Space", 0), heapPool("G1 Old Gen", 0)))
                .getOldGenUsedAfterGcBytes());
        // not generational
        assertEquals(110 * MB, statsOf(List.of(heapPool("ZHeap", 110 * MB), nonHeapPool("Metaspace")))
                .getOldGenUsedAfterGcBytes());
        // a pool the JVM records no collection usage for
        assertEquals(ProcessMemoryStats.UNKNOWN,
                statsOf(List.of(pool("Epsilon Heap", MemoryType.HEAP, null))).getOldGenUsedAfterGcBytes());
        assertEquals(ProcessMemoryStats.UNKNOWN, statsOf(List.of()).getOldGenUsedAfterGcBytes());
    }

    @Test
    public void testOldGenUsedAfterGcNeverThrows() {
        MemoryPoolMXBean broken = Mockito.mock(MemoryPoolMXBean.class);
        Mockito.when(broken.getName()).thenReturn("G1 Old Gen");
        Mockito.when(broken.getType()).thenReturn(MemoryType.HEAP);
        Mockito.when(broken.getCollectionUsage()).thenThrow(new InternalError("Memory Pool not found"));
        assertEquals(ProcessMemoryStats.UNKNOWN, statsOf(List.of(broken)).getOldGenUsedAfterGcBytes());
        assertEquals(ProcessMemoryStats.UNKNOWN, statsOf(List.of(broken)).getHeapMemoryUsedPercent(), 0);

        ProcessMemoryStats noPools = new ProcessMemoryStats(() -> {
            throw new IllegalStateException("no platform MBean server");
        }, () -> 8 * GB, NO_PROC, () -> 16 * GB);
        assertEquals(ProcessMemoryStats.UNKNOWN, noPools.getOldGenUsedAfterGcBytes());
        assertEquals(ProcessMemoryStats.UNKNOWN, noPools.getOldGenUsedAfterGcBytes());
        assertEquals(ProcessMemoryStats.UNKNOWN, noPools.getHeapMemoryUsedPercent(), 0);
    }

    @Test
    public void testHeapMax() {
        List<MemoryPoolMXBean> pools = List.of(heapPool("G1 Old Gen", 2 * GB));
        assertEquals(8 * GB, statsOf(pools, () -> 8 * GB).getHeapMaxBytes());
        // MemoryUsage.getMax() is -1 when the maximum is undefined
        for (long reported : new long[] {0, -1, Long.MIN_VALUE}) {
            ProcessMemoryStats stats = statsOf(pools, () -> reported);
            assertEquals(ProcessMemoryStats.UNKNOWN, stats.getHeapMaxBytes());
            assertEquals(2 * GB, stats.getOldGenUsedAfterGcBytes());
            assertEquals(ProcessMemoryStats.UNKNOWN, stats.getHeapMemoryUsedPercent(), 0);
        }
        ProcessMemoryStats failing = statsOf(pools, () -> {
            throw new IllegalStateException("no platform MBean server");
        });
        assertEquals(ProcessMemoryStats.UNKNOWN, failing.getHeapMaxBytes());
        assertEquals(ProcessMemoryStats.UNKNOWN, failing.getHeapMemoryUsedPercent(), 0);
    }

    @Test
    public void testHeapMemoryUsedPercent() {
        // what survived the last collection of the old generation, over the maximum heap size
        assertEquals(25.0, statsOf(List.of(heapPool("G1 Eden Space", 3 * GB), heapPool("G1 Old Gen", 2 * GB)),
                () -> 8 * GB).getHeapMemoryUsedPercent(), 0);
        // rounded to two decimal places
        assertEquals(33.33, statsOf(List.of(heapPool("G1 Old Gen", GB)), () -> 3 * GB).getHeapMemoryUsedPercent(), 0);
        assertEquals(66.67, statsOf(List.of(heapPool("G1 Old Gen", 2 * GB)), () -> 3 * GB)
                .getHeapMemoryUsedPercent(), 0);
        assertEquals(1.52, statsOf(List.of(heapPool("G1 Old Gen", 130895936L)), () -> 8 * GB)
                .getHeapMemoryUsedPercent(), 0);
        assertEquals(0.0, statsOf(List.of(heapPool("G1 Old Gen", 1)), () -> 3 * GB).getHeapMemoryUsedPercent(), 0);
        // no collection of the old generation yet
        assertEquals(0.0, statsOf(List.of(heapPool("G1 Old Gen", 0)), () -> 8 * GB).getHeapMemoryUsedPercent(), 0);
        // not generational: the whole heap after its last collection
        assertEquals(50.0, statsOf(List.of(heapPool("ZHeap", 4 * GB)), () -> 8 * GB).getHeapMemoryUsedPercent(), 0);
        // a full heap
        assertEquals(100.0, statsOf(List.of(heapPool("G1 Old Gen", 8 * GB)), () -> 8 * GB)
                .getHeapMemoryUsedPercent(), 0);
    }

    @Test
    public void testHeapUsageIsOneReading() {
        MemoryPoolMXBean old = heapPool("G1 Old Gen", 2 * GB);
        ProcessMemoryStats stats = statsOf(List.of(heapPool("G1 Eden Space", 3 * GB), old), () -> 8 * GB);
        ProcessMemoryStats.Usage usage = stats.getHeapUsage();
        // the bytes and the percentage come from the same single reading of the pool
        Mockito.verify(old, Mockito.times(1)).getCollectionUsage();
        assertEquals(2 * GB, usage.getUsedBytes());
        assertEquals(8 * GB, usage.getLimitBytes());
        assertEquals(25.0, usage.getUsedPercent(), 0);
        // and nothing is read again afterwards, whatever the pool reports by then
        Mockito.when(old.getCollectionUsage()).thenReturn(new MemoryUsage(0, 4 * GB, 4 * GB, -1));
        assertEquals(2 * GB, usage.getUsedBytes());
        assertEquals(25.0, usage.getUsedPercent(), 0);
        Mockito.verify(old, Mockito.times(1)).getCollectionUsage();
        // a new reading sees the new value
        assertEquals(50.0, stats.getHeapUsage().getUsedPercent(), 0);
        assertEquals(50.0, stats.getHeapMemoryUsedPercent(), 0);
    }

    @Test
    public void testHeapUsageUnknown() {
        ProcessMemoryStats.Usage noMax = statsOf(List.of(heapPool("G1 Old Gen", 2 * GB)), () -> -1).getHeapUsage();
        assertEquals(2 * GB, noMax.getUsedBytes());
        assertEquals(ProcessMemoryStats.UNKNOWN, noMax.getLimitBytes());
        assertEquals(ProcessMemoryStats.UNKNOWN, noMax.getUsedPercent(), 0);

        ProcessMemoryStats.Usage noPool = statsOf(List.of(), () -> 8 * GB).getHeapUsage();
        assertEquals(ProcessMemoryStats.UNKNOWN, noPool.getUsedBytes());
        assertEquals(8 * GB, noPool.getLimitBytes());
        assertEquals(ProcessMemoryStats.UNKNOWN, noPool.getUsedPercent(), 0);
    }

    @Test
    public void testParseVmRss() throws Exception {
        try (BufferedReader reader = Files.newBufferedReader(resource("proc_self_status_normal"))) {
            assertEquals(NORMAL_RSS_BYTES, ProcessMemoryStats.parseVmRssBytes(reader));
        }
        // a kernel thread has no Vm* lines at all
        try (BufferedReader reader = Files.newBufferedReader(resource("proc_self_status_no_rss"))) {
            assertEquals(ProcessMemoryStats.UNKNOWN, ProcessMemoryStats.parseVmRssBytes(reader));
        }
        // VmHWM also starts with "Vm" and must not be taken for VmRSS
        assertEquals(2068 * KB, ProcessMemoryStats.parseVmRssBytes(
                new BufferedReader(new StringReader("VmHWM:\t    9999 kB\nVmRSS:\t    2068 kB\n"))));
        assertEquals(ProcessMemoryStats.UNKNOWN,
                ProcessMemoryStats.parseVmRssBytes(new BufferedReader(new StringReader(""))));
    }

    @Test
    public void testProcessMemory() throws Exception {
        Path status = resource("proc_self_status_normal");
        ProcessMemoryStats stats = statsOf(status, () -> 8 * GB);
        assertEquals(NORMAL_RSS_BYTES, stats.getRssBytes());
        assertEquals(8 * GB, stats.getMemoryLimitBytes());
        // 6 GB of 8 GB
        assertEquals(75.0, stats.getProcessMemoryUsedPercent(), 0);
        // rounded to two decimal places: 6 GB of 9 GB, and of 371 GB
        assertEquals(66.67, statsOf(status, () -> 9 * GB).getProcessMemoryUsedPercent(), 0);
        assertEquals(1.62, statsOf(status, () -> 371 * GB).getProcessMemoryUsedPercent(), 0);
    }

    @Test
    public void testRssUnknown() throws Exception {
        // not Linux: there is no /proc
        ProcessMemoryStats noProc = statsOf(NO_PROC, () -> 8 * GB);
        assertEquals(ProcessMemoryStats.UNKNOWN, noProc.getRssBytes());
        assertEquals(8 * GB, noProc.getMemoryLimitBytes());
        assertEquals(ProcessMemoryStats.UNKNOWN, noProc.getProcessMemoryUsedPercent(), 0);

        ProcessMemoryStats noRssLine = statsOf(resource("proc_self_status_no_rss"), () -> 8 * GB);
        assertEquals(ProcessMemoryStats.UNKNOWN, noRssLine.getRssBytes());
        assertEquals(ProcessMemoryStats.UNKNOWN, noRssLine.getProcessMemoryUsedPercent(), 0);

        ProcessMemoryStats malformed = statsOf(resource("proc_self_status_malformed"), () -> 8 * GB);
        assertEquals(ProcessMemoryStats.UNKNOWN, malformed.getRssBytes());
        assertEquals(ProcessMemoryStats.UNKNOWN, malformed.getProcessMemoryUsedPercent(), 0);
    }

    @Test
    public void testMemoryLimitUnknown() throws Exception {
        Path status = resource("proc_self_status_normal");
        for (long reported : new long[] {0, -1, Long.MIN_VALUE}) {
            ProcessMemoryStats stats = statsOf(status, () -> reported);
            assertEquals(ProcessMemoryStats.UNKNOWN, stats.getMemoryLimitBytes());
            assertEquals(NORMAL_RSS_BYTES, stats.getRssBytes());
            assertEquals(ProcessMemoryStats.UNKNOWN, stats.getProcessMemoryUsedPercent(), 0);
        }
        ProcessMemoryStats failing = statsOf(status, () -> {
            throw new UnsupportedOperationException("no such attribute");
        });
        assertEquals(ProcessMemoryStats.UNKNOWN, failing.getMemoryLimitBytes());
        assertEquals(ProcessMemoryStats.UNKNOWN, failing.getProcessMemoryUsedPercent(), 0);
    }

    @Test
    public void testMemoryLimitIsReadOnce() throws Exception {
        Path status = resource("proc_self_status_normal");
        AtomicInteger reads = new AtomicInteger();
        ProcessMemoryStats stats = statsOf(status, () -> reads.incrementAndGet() == 1 ? 8 * GB : 16 * GB);
        assertEquals(8 * GB, stats.getMemoryLimitBytes());
        // kept from then on, whatever the JVM would report later
        assertEquals(8 * GB, stats.getMemoryLimitBytes());
        assertEquals(8 * GB, stats.getProcessUsage().getLimitBytes());
        assertEquals(75.0, stats.getProcessMemoryUsedPercent(), 0);
        assertEquals(1, reads.get());

        // an answer that is no limit is not kept: the JVM is asked again until it tells
        AtomicInteger attempts = new AtomicInteger();
        ProcessMemoryStats late = statsOf(status, () -> {
            switch (attempts.incrementAndGet()) {
                case 1:
                    return -1;
                case 2:
                    throw new UnsupportedOperationException("no such attribute");
                default:
                    return 8 * GB;
            }
        });
        assertEquals(ProcessMemoryStats.UNKNOWN, late.getMemoryLimitBytes());
        assertEquals(ProcessMemoryStats.UNKNOWN, late.getMemoryLimitBytes());
        assertEquals(8 * GB, late.getMemoryLimitBytes());
        assertEquals(8 * GB, late.getMemoryLimitBytes());
        assertEquals(3, attempts.get());
    }

    @Test
    public void testProcessUsageIsOneReading(@TempDir Path tempDir) throws IOException {
        Path status = tempDir.resolve("status");
        Files.writeString(status, "VmRSS:\t 1048576 kB\n");
        AtomicInteger limitReads = new AtomicInteger();
        ProcessMemoryStats stats = statsOf(status, () -> {
            limitReads.incrementAndGet();
            return 4 * GB;
        });
        ProcessMemoryStats.Usage usage = stats.getProcessUsage();
        assertEquals(1, limitReads.get());
        assertEquals(GB, usage.getUsedBytes());
        assertEquals(4 * GB, usage.getLimitBytes());
        assertEquals(25.0, usage.getUsedPercent(), 0);
        // the reading does not follow the process afterwards
        Files.writeString(status, "VmRSS:\t 2097152 kB\n");
        assertEquals(GB, usage.getUsedBytes());
        assertEquals(25.0, usage.getUsedPercent(), 0);
        assertEquals(1, limitReads.get());
        // a new reading does, and a file that is gone by then is unknown, not the last value
        assertEquals(50.0, stats.getProcessUsage().getUsedPercent(), 0);
        Files.delete(status);
        ProcessMemoryStats.Usage gone = stats.getProcessUsage();
        assertEquals(ProcessMemoryStats.UNKNOWN, gone.getUsedBytes());
        assertEquals(4 * GB, gone.getLimitBytes());
        assertEquals(ProcessMemoryStats.UNKNOWN, gone.getUsedPercent(), 0);
    }

    @Test
    public void testThisJvm() {
        ProcessMemoryStats stats = ProcessMemoryStats.getInstance();
        // every collector HotSpot ships records the usage after a collection and defines a maximum heap size
        long actual = stats.getOldGenUsedAfterGcBytes();
        long total = stats.getHeapMaxBytes();
        assertTrue(actual >= 0, "actual: " + actual);
        assertTrue(total > 0, "total: " + total);
        assertTrue(actual <= total, "actual: " + actual + ", total: " + total);
        double percent = stats.getHeapMemoryUsedPercent();
        assertTrue(percent >= 0 && percent <= 100, "percent: " + percent);

        // What the process side reports depends on where the test runs: there is no /proc outside Linux, and
        // the JVM can fail to tell the memory limit. So "unknown" is accepted here, and the fixtures above are
        // what checks the values.
        ProcessMemoryStats.Usage usage = stats.getProcessUsage();
        long rss = usage.getUsedBytes();
        long limit = usage.getLimitBytes();
        assertTrue(rss > 0 || rss == ProcessMemoryStats.UNKNOWN, "rss: " + rss);
        assertTrue(limit > 0 || limit == ProcessMemoryStats.UNKNOWN, "limit: " + limit);
        if (!Files.exists(Paths.get("/proc/self/status"))) {
            assertEquals(ProcessMemoryStats.UNKNOWN, rss);
        }
        if (rss > 0 && limit > 0) {
            assertTrue(usage.getUsedPercent() > 0, "percent: " + usage.getUsedPercent());
        } else {
            assertEquals(ProcessMemoryStats.UNKNOWN, usage.getUsedPercent(), 0);
        }
    }
}
