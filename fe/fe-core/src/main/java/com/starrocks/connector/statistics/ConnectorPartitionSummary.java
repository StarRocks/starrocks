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
import com.google.common.hash.Hashing;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

/**
 * What the ANALYZE rows behind one column's aggregate said about each partition, kept in the order of
 * partition_name so the summaries of two columns of the same table line up position by position.
 *
 * <p>The aggregate the optimizer plans with (see {@link ConnectorTableColumnStats}) merges these rows into a
 * single row count, min, max and distinct count, which loses what a partition predicate needs: how many rows each
 * partition holds and where its values lie. Only columns the table is partitioned by get a summary.
 *
 * <p>The numeric arrays use NaN, and the string arrays null, for "not collected" (an empty min / max).
 */
public final class ConnectorPartitionSummary {
    // the heap of one entry of the point index: a map node, its table slot and a one-element int array
    private static final long POINT_ENTRY_BYTES = 64;

    private final long[] rowCounts;
    private final long[] nullCounts;
    private final double[] distinctCounts;
    // Numeric / temporal columns, in the domain ColumnStatistic uses; null for a character column.
    private final double[] mins;
    private final double[] maxs;
    // Character columns only; null otherwise.
    private final String[] stringMins;
    private final String[] stringMaxs;
    // Identifies the ordered set of partition names, so two summaries cover the same partitions.
    private final long fingerprint;
    // hashPartitionName of each partition, in the order of the other arrays; null when not known.
    private final long[] partitionNameHashes;
    // Computed on first use and kept with the cached summary: planning only reads it.
    private volatile PartitionSpans spans;
    // A character column's entries whose min and max are one value (merged entries, see isPointEntry), by that value:
    // an IN list is matched against them by lookup, not by comparing each point with each entry. Computed on first use
    // like the spans, and counted in estimatedBytes.
    private volatile Map<String, int[]> pointEntries;

    public ConnectorPartitionSummary(long[] rowCounts, long[] nullCounts, double[] distinctCounts,
                                     double[] mins, double[] maxs, String[] stringMins, String[] stringMaxs,
                                     long fingerprint) {
        this(rowCounts, nullCounts, distinctCounts, mins, maxs, stringMins, stringMaxs, fingerprint, null);
    }

    public ConnectorPartitionSummary(long[] rowCounts, long[] nullCounts, double[] distinctCounts,
                                     double[] mins, double[] maxs, String[] stringMins, String[] stringMaxs,
                                     long fingerprint, long[] partitionNameHashes) {
        this.rowCounts = rowCounts;
        this.nullCounts = nullCounts;
        this.distinctCounts = distinctCounts;
        this.mins = mins;
        this.maxs = maxs;
        this.stringMins = stringMins;
        this.stringMaxs = stringMaxs;
        this.fingerprint = fingerprint;
        this.partitionNameHashes = partitionNameHashes;
    }

    // A partition name's identity in a summary: 8 bytes kept per partition instead of the name.
    public static long hashPartitionName(String partitionName) {
        return Hashing.murmur3_128().hashString(partitionName, StandardCharsets.UTF_8).asLong();
    }

    // null when not known
    public long[] getPartitionNameHashes() {
        return partitionNameHashes;
    }

    public int size() {
        return rowCounts.length;
    }

    public long rowCount(int i) {
        return rowCounts[i];
    }

    public long nullCount(int i) {
        return nullCounts[i];
    }

    public double distinctCount(int i) {
        return distinctCounts[i];
    }

    public boolean isString() {
        return stringMins != null;
    }

    public double min(int i) {
        return mins[i];
    }

    public double max(int i) {
        return maxs[i];
    }

    public String stringMin(int i) {
        return stringMins[i];
    }

    public String stringMax(int i) {
        return stringMaxs[i];
    }

    /**
     * Whether entry i holds one known value: its min and max are the same string. The loader keeps a merged entry's
     * bounds as one string (ConnectorPartitionSummaryLoader#buildColumn); a point lies in such an entry exactly when it
     * equals that value.
     */
    boolean isPointEntry(int i) {
        return stringMins != null && stringMins[i] != null && stringMins[i] == stringMaxs[i];
    }

    @VisibleForTesting
    boolean pointIndexBuilt() {
        return pointEntries != null;
    }

    /** The point entries (see {@link #isPointEntry}) by their value; empty for a numeric column. */
    Map<String, int[]> pointEntries() {
        Map<String, int[]> current = pointEntries;
        if (current == null) {
            current = new HashMap<>();
            if (stringMins != null) {
                // the entries of each value counted first, so each value's array is allocated once
                Map<String, Integer> counts = new HashMap<>();
                for (int i = 0; i < stringMins.length; i++) {
                    if (isPointEntry(i)) {
                        counts.merge(stringMins[i], 1, Integer::sum);
                    }
                }
                Map<String, Integer> filled = new HashMap<>();
                for (int i = 0; i < stringMins.length; i++) {
                    if (isPointEntry(i)) {
                        String value = stringMins[i];
                        int[] entries = current.computeIfAbsent(value, v -> new int[counts.get(v)]);
                        entries[filled.merge(value, 1, Integer::sum) - 1] = i;
                    }
                }
            }
            pointEntries = current;
        }
        return current;
    }

    // A rough heap size, for weighing the summary in the statistics cache.
    public long estimatedBytes() {
        long bytes = 16L + (long) rowCounts.length * (partitionNameHashes == null ? 24 : 32);
        if (mins != null) {
            bytes += (long) mins.length * 16;
        } else {
            // a merged entry's min and max are one string (ConnectorPartitionSummaryLoader#buildColumn), and it takes
            // an entry of the point index (pointEntries) once used
            for (int i = 0; i < stringMins.length; i++) {
                bytes += 80 + (stringMins[i] == null ? 0 : stringMins[i].length() * 2L)
                        + (stringMaxs[i] == null || isPointEntry(i) ? 0 : stringMaxs[i].length() * 2L)
                        + (isPointEntry(i) ? POINT_ENTRY_BYTES : 0);
            }
        }
        return bytes;
    }

    // The summary's weight in the connector column statistics cache: 1 per KB (the entry itself weighs 1).
    public int cacheWeight() {
        return (int) Math.min(Integer.MAX_VALUE, estimatedBytes() / 1024);
    }

    PartitionSpans spans(double granule, boolean isDate, boolean isIntegral) {
        PartitionSpans current = spans;
        if (current == null || !current.matches(granule, isDate, isIntegral)) {
            current = PartitionSpans.of(this, granule, isDate, isIntegral);
            spans = current;
        }
        return current;
    }

    public long getFingerprint() {
        return fingerprint;
    }

    public long totalRowCount() {
        long sum = 0;
        for (long rowCount : rowCounts) {
            sum += rowCount;
        }
        return sum;
    }
}
