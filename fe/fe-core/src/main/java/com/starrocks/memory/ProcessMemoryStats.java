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

import com.google.common.annotations.VisibleForTesting;
import com.starrocks.monitor.jvm.GcNames;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.BufferedReader;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryPoolMXBean;
import java.lang.management.MemoryType;
import java.lang.management.MemoryUsage;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * How much memory this FE really holds, seen from two sides. In the heap: what the old generation still held
 * after it was last collected, by itself and against the maximum heap size, because the heap counters read at
 * any other moment also count the garbage that is waiting to be collected. For the whole process: its resident
 * set size against the memory it may use, which also covers what lies outside the heap. Every value is read
 * when asked for, nothing here runs in the background, and no getter throws: a value that can not be read is
 * reported as {@link #UNKNOWN}.
 */
public class ProcessMemoryStats {
    private static final Logger LOG = LogManager.getLogger(ProcessMemoryStats.class);

    /**
     * What a getter returns when the value can not be read.
     */
    public static final long UNKNOWN = -1L;

    private static final String VM_RSS_PREFIX = "VmRSS:";

    private static final ProcessMemoryStats INSTANCE = new ProcessMemoryStats(
            ManagementFactory::getMemoryPoolMXBeans,
            () -> ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getMax(),
            Paths.get("/proc/self/status"),
            ProcessMemoryStats::readTotalMemoryFromJvm);

    private final Supplier<List<MemoryPoolMXBean>> memoryPoolsReader;
    private final LongSupplier heapMaxReader;
    private final Path procStatusFile;
    private final LongSupplier memoryLimitReader;
    private final AtomicBoolean rssFailureLogged = new AtomicBoolean(false);

    // The pools of a JVM never change, so they are picked once.
    private volatile List<MemoryPoolMXBean> oldGenPools;
    // Read once as well, see getMemoryLimitBytes(). 0 until it has been read.
    private volatile long memoryLimitBytes;

    public static ProcessMemoryStats getInstance() {
        return INSTANCE;
    }

    @VisibleForTesting
    ProcessMemoryStats(Supplier<List<MemoryPoolMXBean>> memoryPoolsReader, LongSupplier heapMaxReader,
                       Path procStatusFile, LongSupplier memoryLimitReader) {
        this.memoryPoolsReader = memoryPoolsReader;
        this.heapMaxReader = heapMaxReader;
        this.procStatusFile = procStatusFile;
        this.memoryLimitReader = memoryLimitReader;
    }

    /**
     * Bytes the old generation still held when the last garbage collection that collected it ended. Unlike
     * the current usage of the old generation, this leaves out the garbage that has piled up since then.
     *
     * <p>The value is whatever the JVM recorded for the pool ({@link MemoryPoolMXBean#getCollectionUsage()}),
     * so how fresh it is depends on the collector. G1 records it after the remark and cleanup pauses of every
     * concurrent marking cycle and after a mixed or a full collection, but not after a young collection. It
     * starts marking only once the old generation has filled up to a threshold, and until then the value stays
     * where it is.
     *
     * <p>A collector that has a single heap pool (ZGC and Shenandoah when not generational) has no old
     * generation; for it this is the heap usage after its last collection.
     *
     * @return the bytes; 0 while no such collection has happened since the JVM started; {@link #UNKNOWN} if
     *         the JVM records no such value for any of the pools
     */
    public long getOldGenUsedAfterGcBytes() {
        List<MemoryPoolMXBean> pools = oldGenPools;
        if (pools == null) {
            try {
                pools = selectOldGenPools(memoryPoolsReader.get());
            } catch (RuntimeException e) {
                LOG.warn("failed to list the JVM memory pools", e);
                pools = List.of();
            }
            oldGenPools = pools;
        }

        boolean recorded = false;
        long bytes = 0;
        for (MemoryPoolMXBean pool : pools) {
            try {
                MemoryUsage usage = pool.getCollectionUsage();
                if (usage != null) {
                    recorded = true;
                    bytes += Math.max(usage.getUsed(), 0);
                }
            } catch (RuntimeException | InternalError e) {
                // Reading a pool can fail on some JVMs ("Memory Pool not found"), JvmStats skips such a
                // pool as well.
            }
        }
        return recorded ? bytes : UNKNOWN;
    }

    /**
     * The maximum size of the heap in bytes, which is what -Xmx sets.
     *
     * @return the bytes, or {@link #UNKNOWN} if the JVM defines no maximum
     */
    public long getHeapMaxBytes() {
        try {
            long bytes = heapMaxReader.getAsLong();
            return bytes > 0 ? bytes : UNKNOWN;
        } catch (RuntimeException e) {
            return UNKNOWN;
        }
    }

    /**
     * {@link #getOldGenUsedAfterGcBytes()} as a percentage of {@link #getHeapMaxBytes()}: how much of the
     * heap is taken by what survived the last collection of the old generation. It is only as fresh as
     * {@link #getOldGenUsedAfterGcBytes()} is.
     *
     * @return the percentage, between 0 and 100 and rounded to two decimal places, or {@link #UNKNOWN} if
     *         either of the two is unknown
     */
    public double getHeapMemoryUsedPercent() {
        return getHeapUsage().getUsedPercent();
    }

    /**
     * {@link #getOldGenUsedAfterGcBytes()} and {@link #getHeapMaxBytes()} from a single reading. Take this
     * when both the bytes and the percentage are needed: they then agree with each other, and the JVM is
     * asked once instead of twice.
     */
    public Usage getHeapUsage() {
        return new Usage(getOldGenUsedAfterGcBytes(), getHeapMaxBytes());
    }

    /**
     * Resident set size of this process in bytes: VmRSS of /proc/self/status. It is what the process holds of
     * the memory of the machine, the heap as far as it has been touched and everything outside the heap.
     *
     * @return the bytes, or {@link #UNKNOWN} where /proc is not there (any system but Linux) or can not be read
     */
    public long getRssBytes() {
        try (BufferedReader reader = Files.newBufferedReader(procStatusFile, StandardCharsets.UTF_8)) {
            long bytes = parseVmRssBytes(reader);
            if (bytes == UNKNOWN) {
                logRssFailureOnce("it has no " + VM_RSS_PREFIX + " line");
            }
            return bytes;
        } catch (NoSuchFileException e) {
            // Not Linux. Nothing to report, and nothing worth a log line.
            return UNKNOWN;
        } catch (IOException | RuntimeException e) {
            logRssFailureOnce(e.toString());
            return UNKNOWN;
        }
    }

    /**
     * The memory this process may use, in bytes: the memory limit of its cgroup if it has one below the
     * physical memory of the machine, else the physical memory. It is what the JVM itself works with
     * ({@code OperatingSystemMXBean#getTotalMemorySize()}), which knows cgroup v1 and v2 and the limit of a
     * cgroup that is not a container. The JVM looks at the cgroup of the process only: a limit that is set
     * on a parent cgroup and not on that one is not seen.
     *
     * <p>The limit is read once and kept: it hardly ever changes while a process runs, and asking the JVM
     * means reading the cgroup files again each time. A limit that is changed on a running FE is therefore
     * seen only after a restart. As long as the JVM does not tell, it is asked again.
     *
     * @return the bytes, or {@link #UNKNOWN} if the JVM does not tell
     */
    public long getMemoryLimitBytes() {
        long bytes = memoryLimitBytes;
        if (bytes > 0) {
            return bytes;
        }
        try {
            bytes = memoryLimitReader.getAsLong();
        } catch (RuntimeException e) {
            return UNKNOWN;
        }
        if (bytes <= 0) {
            return UNKNOWN;
        }
        memoryLimitBytes = bytes;
        return bytes;
    }

    /**
     * {@link #getRssBytes()} as a percentage of {@link #getMemoryLimitBytes()}: how close the process is to
     * the memory it may use. Unlike {@link #getHeapMemoryUsedPercent()} it follows the memory outside the heap
     * as well, and it moves as soon as memory is taken, but it does not tell how full an already touched heap
     * is.
     *
     * @return the percentage, normally between 0 and 100 and rounded to two decimal places, or
     *         {@link #UNKNOWN} if either of the two is unknown
     */
    public double getProcessMemoryUsedPercent() {
        return getProcessUsage().getUsedPercent();
    }

    /**
     * {@link #getRssBytes()} and {@link #getMemoryLimitBytes()} from a single reading, for a caller that needs
     * both the bytes and the percentage.
     */
    public Usage getProcessUsage() {
        return new Usage(getRssBytes(), getMemoryLimitBytes());
    }

    /**
     * Picks the pools that make up the old generation. A name {@link GcNames} knows is taken as it maps it;
     * for the collectors it does not list, the pool whose name says so ("ZGC Old Generation", "Shenandoah
     * Old Gen"). With no such pool the collector is not generational and every heap pool is taken.
     */
    @VisibleForTesting
    static List<MemoryPoolMXBean> selectOldGenPools(List<MemoryPoolMXBean> pools) {
        List<MemoryPoolMXBean> heapPools = new ArrayList<>();
        List<MemoryPoolMXBean> oldPools = new ArrayList<>();
        for (MemoryPoolMXBean pool : pools) {
            if (pool.getType() != MemoryType.HEAP) {
                continue;
            }
            heapPools.add(pool);
            if (isOldGenPool(pool.getName())) {
                oldPools.add(pool);
            }
        }
        return oldPools.isEmpty() ? heapPools : oldPools;
    }

    private static boolean isOldGenPool(String poolName) {
        String generation = GcNames.getByMemoryPoolName(poolName, null);
        if (generation != null) {
            return GcNames.OLD.equals(generation);
        }
        String lowerName = poolName.toLowerCase(Locale.ROOT);
        return lowerName.contains("old") || lowerName.contains("tenured");
    }

    /**
     * Reads the VmRSS line of /proc/[pid]/status, which looks like "VmRSS:     51728 kB".
     *
     * @return the resident set size in bytes, or {@link #UNKNOWN} if there is no such line
     */
    @VisibleForTesting
    static long parseVmRssBytes(BufferedReader reader) throws IOException {
        String line;
        while ((line = reader.readLine()) != null) {
            if (!line.startsWith(VM_RSS_PREFIX)) {
                continue;
            }
            String[] parts = line.substring(VM_RSS_PREFIX.length()).trim().split("\\s+");
            return Long.parseLong(parts[0]) * 1024L;
        }
        return UNKNOWN;
    }

    private void logRssFailureOnce(String reason) {
        if (rssFailureLogged.compareAndSet(false, true)) {
            LOG.warn("failed to read the resident set size from {}: {}. This is logged only once",
                    procStatusFile, reason);
        }
    }

    private static long readTotalMemoryFromJvm() {
        java.lang.management.OperatingSystemMXBean os = ManagementFactory.getOperatingSystemMXBean();
        if (os instanceof com.sun.management.OperatingSystemMXBean) {
            return ((com.sun.management.OperatingSystemMXBean) os).getTotalMemorySize();
        }
        return UNKNOWN;
    }

    /**
     * One reading of bytes in use next to the limit they count against: for the heap, what the old generation
     * held after its last collection and the maximum heap size; for the process, its resident set size and its
     * memory limit. Either value is {@link #UNKNOWN} if it could not be read.
     */
    public static final class Usage {
        private final long usedBytes;
        private final long limitBytes;

        private Usage(long usedBytes, long limitBytes) {
            this.usedBytes = usedBytes;
            this.limitBytes = limitBytes;
        }

        public long getUsedBytes() {
            return usedBytes;
        }

        public long getLimitBytes() {
            return limitBytes;
        }

        /**
         * @return the bytes in use as a percentage of the limit, rounded to two decimal places, or
         *         {@link #UNKNOWN} if either of the two is unknown
         */
        public double getUsedPercent() {
            if (usedBytes < 0 || limitBytes <= 0) {
                return UNKNOWN;
            }
            return Math.round(usedBytes * 10000.0 / limitBytes) / 100.0;
        }
    }
}
