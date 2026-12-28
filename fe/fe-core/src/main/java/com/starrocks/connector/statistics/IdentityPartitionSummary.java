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
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.BooleanSupplier;

/**
 * The partitions of one version of a table partitioned by identity only (Hive, Paimon, Delta Lake): one row per partition
 * value tuple with its record count and file count. {@link IdentityPartitionCount} counts a scan's rows over it by
 * evaluating the partition conjuncts on each tuple.
 * <p>
 * A value is a constant of its column's type; {@code null} stands for a NULL partition value, and {@link #UNBOUND}
 * for one that does not bind to a constant (a type the evaluation does not take, a value that does not parse): a
 * conjunct on that column is not decided for that partition.
 * <p>
 * Past {@code connector_metadata_summary_max_partitions_per_table} the partitions with the greatest values are kept, for
 * a table partitioned by time the latest, and the rows of the others are kept by ranges of the first partition column
 * ({@link FoldedPartitions}). A connector that lists its partitions without their rows need not read those past the
 * limit ({@link #unreadPartitions()}): it folds them with estimated rows.
 */
public final class IdentityPartitionSummary implements ConnectorMetadataSummary {
    /** A partition value that does not bind to a constant; compared by identity. */
    public static final ConstantOperator UNBOUND = ConstantOperator.createVarchar("<unbound partition value>");

    // the estimated heap of a partition: its arrays and their headers; of a value; and of a character of a string one
    private static final long BYTES_PER_PARTITION = 64;
    private static final long BYTES_PER_VALUE = 48;
    private static final long BYTES_PER_CHAR = 2;

    private final long version;
    // the partition columns, lower-cased, in the order of the values
    final List<String> columns;
    final ConstantOperator[][] values;
    final long[] rows;
    final long[] files;
    // the partitions past the limit; empty for a table within it
    final List<FoldedPartitions.Range<ConstantOperator>> folded;
    private final long unreadPartitions;
    private final long estimatedBytes;

    private IdentityPartitionSummary(long version, List<String> columns, ConstantOperator[][] values, long[] rows,
                                     long[] files, List<FoldedPartitions.Range<ConstantOperator>> folded,
                                     long unreadPartitions, long estimatedBytes) {
        this.version = version;
        this.columns = columns;
        this.values = values;
        this.rows = rows;
        this.files = files;
        this.folded = folded;
        this.unreadPartitions = unreadPartitions;
        this.estimatedBytes = estimatedBytes;
    }

    @Override
    public long version() {
        return version;
    }

    @Override
    public long partitionCount() {
        return rows.length;
    }

    @Override
    public long estimatedBytes() {
        return estimatedBytes;
    }

    @Override
    public IdentityPartitionSummary identityPartitions() {
        return this;
    }

    /** The lower-cased partition columns. */
    public List<String> columns() {
        return columns;
    }

    /** The folded partitions whose rows were not read but estimated. */
    public long unreadPartitions() {
        return unreadPartitions;
    }

    public long totalRows() {
        return Arrays.stream(rows).sum() + Math.round(folded.stream().mapToDouble(FoldedPartitions.Range::rows).sum());
    }

    /**
     * Collects the partitions of a version. Partitions with the same tuple are merged; a partition with no rows left
     * (a Paimon entry of deleted files) is dropped at {@link #build}. Of more distinct
     * partitions than {@code connector_metadata_summary_max_partitions_per_table} the greatest are kept and the others
     * folded; it throws {@link TooLargeException} when the first value of one does not bind, so has no order.
     */
    public static final class Builder {
        private final long version;
        private final List<String> columns;
        private final long maxPartitions = Config.connector_metadata_summary_max_partitions_per_table;
        private final Map<List<ConstantOperator>, long[]> partitions = new HashMap<>();
        private final BooleanSupplier cancelled;
        private long unreadPartitions;
        private final FoldedPartitions<ConstantOperator> folded = new FoldedPartitions<>(Comparator.naturalOrder());
        // the greatest partition folded: a partition not above it is folded too, so that none is kept in part
        private List<ConstantOperator> greatestFolded;

        public Builder(long version, List<String> columns, BooleanSupplier cancelled) {
            this.version = version;
            this.columns = columns.stream().map(name -> name.toLowerCase(Locale.ROOT)).toList();
            this.cancelled = cancelled;
        }

        /** Adds {@code rows} and {@code files} to the partition of {@code values} (one per column, see the class). */
        public void add(ConstantOperator[] values, long rows, long files) {
            if (values.length != columns.size()) {
                throw new IllegalArgumentException("expected " + columns.size() + " partition values, got "
                        + values.length);
            }
            long[] counts = partitions.get(Arrays.asList(values));
            if (counts == null) {
                if (greatestFolded != null && compare(Arrays.asList(values), greatestFolded) <= 0) {
                    foldOne(values[0], rows);
                    return;
                }
                if (maxPartitions <= 0) {
                    throw new TooLargeException("more than " + maxPartitions + " partitions");
                }
                // folded down to the limit once twice over it, to sort seldom
                if (partitions.size() >= 2 * maxPartitions) {
                    fold();
                }
                if (cancelled != null && (partitions.size() & 1023) == 0 && cancelled.getAsBoolean()) {
                    throw new IllegalStateException("cancelled");
                }
                counts = new long[2];
                partitions.put(Arrays.asList(values.clone()), counts);
            }
            counts[0] += rows;
            counts[1] += files;
        }

        /** Folds a partition past the limit that was not read, of {@code firstValue} and an estimated {@code rows}. */
        public void addUnread(ConstantOperator firstValue, double rows) {
            foldOne(firstValue, rows);
            unreadPartitions++;
        }

        // Folds all but the greatest maxPartitions partitions.
        private void fold() {
            List<Map.Entry<List<ConstantOperator>, long[]>> sorted = new ArrayList<>(partitions.entrySet());
            sorted.sort((a, b) -> compare(a.getKey(), b.getKey()));
            int excess = (int) (sorted.size() - maxPartitions);
            for (Map.Entry<List<ConstantOperator>, long[]> entry : sorted.subList(0, excess)) {
                foldOne(entry.getKey().get(0), entry.getValue()[0]);
                partitions.remove(entry.getKey());
            }
            greatestFolded = sorted.get(excess - 1).getKey();
        }

        private void foldOne(ConstantOperator firstValue, double rows) {
            // its value is none of those the rows of a range are divided by
            if (rows == 0) {
                return;
            }
            if (firstValue == UNBOUND) {
                throw new TooLargeException("more than " + maxPartitions + " partitions, and their values of "
                        + columns.get(0) + " have no order");
            }
            folded.add(firstValue, rows);
        }

        // The order of the partitions, by one value after the other: a NULL one first, those that do not bind alike.
        private static int compare(List<ConstantOperator> a, List<ConstantOperator> b) {
            for (int i = 0; i < a.size(); i++) {
                ConstantOperator x = a.get(i);
                ConstantOperator y = b.get(i);
                int compared = rank(x) != rank(y) ? Integer.compare(rank(x), rank(y))
                        : x == null || x == UNBOUND ? 0 : x.compareTo(y);
                if (compared != 0) {
                    return compared;
                }
            }
            return 0;
        }

        private static int rank(ConstantOperator value) {
            return value == null ? 0 : value == UNBOUND ? 1 : 2;
        }

        public IdentityPartitionSummary build() {
            partitions.values().removeIf(counts -> counts[0] <= 0);
            if (partitions.size() > maxPartitions) {
                fold();
            }
            List<Map.Entry<List<ConstantOperator>, long[]>> live = new ArrayList<>(partitions.entrySet());
            int n = live.size();
            ConstantOperator[][] values = new ConstantOperator[n][];
            long[] rows = new long[n];
            long[] files = new long[n];
            long bytes = 256 + n * (BYTES_PER_PARTITION + BYTES_PER_VALUE * columns.size());
            for (int i = 0; i < n; i++) {
                values[i] = live.get(i).getKey().toArray(new ConstantOperator[0]);
                rows[i] = live.get(i).getValue()[0];
                files[i] = live.get(i).getValue()[1];
                for (ConstantOperator value : values[i]) {
                    bytes += stringBytes(value);
                }
            }
            List<FoldedPartitions.Range<ConstantOperator>> ranges = folded.ranges();
            for (FoldedPartitions.Range<ConstantOperator> range : ranges) {
                bytes += BYTES_PER_PARTITION + 2 * BYTES_PER_VALUE + stringBytes(range.least())
                        + stringBytes(range.greatest());
            }
            return new IdentityPartitionSummary(version, columns, values, rows, files, ranges, unreadPartitions, bytes);
        }

        private static long stringBytes(ConstantOperator value) {
            return value != null && value != UNBOUND && value.getType().isStringType()
                    ? BYTES_PER_CHAR * value.getVarchar().length() : 0;
        }
    }
}
