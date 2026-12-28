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

import com.google.common.hash.Hashing;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * The partitions of a table over the limit of its summary ({@code connector_metadata_summary_max_partitions_per_table}),
 * folded by their value of one partition field into disjoint ranges with the rows of each. A range is one value while
 * there are few of them; past {@code 2 * MAX_RANGES} neighbours are joined.
 *
 * @param <T> the values of the partition field
 */
public final class FoldedPartitions<T> {
    public static final int MAX_RANGES = 1024;

    // the bits of a range that mark the values it has seen: more than the values of a range of a table of a million
    // partitions
    private static final int SEEN_BITS = 1024;

    /** The estimated heap of the marks of the values seen by a range of several. */
    public static final long SEEN_BYTES = SEEN_BITS / 8 + 16;

    /**
     * The partitions with a value in [{@code least}, {@code greatest}] (both null: a NULL one), and how many distinct
     * values the range has: exact for those joined into it, estimated for those added to it later.
     */
    public record Range<T>(T least, T greatest, double rows, long values) {
        public boolean isOneValue() {
            return values == 1;
        }
    }

    private static final class Slot<T> {
        final T least;
        final T greatest;
        double rows;
        double values;
        // null for one value; a value may be added again, by another partition or file, so its hash is marked here
        final BitSet seen;

        Slot(T least, T greatest, double rows, double values, BitSet seen) {
            this.least = least;
            this.greatest = greatest;
            this.rows = rows;
            this.values = values;
            this.seen = seen;
        }

        Slot<T> copy() {
            return new Slot<>(least, greatest, rows, values, seen == null ? null : (BitSet) seen.clone());
        }

        // A new value finds its bit taken as often as the bits are: each that does not stands for those that did.
        void add(T value, double moreRows) {
            rows += moreRows;
            if (seen != null) {
                int bit = bit(value);
                if (!seen.get(bit)) {
                    values += (double) SEEN_BITS / (SEEN_BITS - seen.cardinality());
                    seen.set(bit);
                }
            }
        }

        Slot<T> join(Slot<T> next) {
            BitSet marks = new BitSet(SEEN_BITS);
            markIn(marks);
            next.markIn(marks);
            return new Slot<>(least, next.greatest, rows + next.rows, values + next.values, marks);
        }

        private void markIn(BitSet marks) {
            if (seen == null) {
                marks.set(bit(least));
            } else {
                marks.or(seen);
            }
        }

        // the hash of a CharSequence is not that of its text
        private static int bit(Object value) {
            int hash = value instanceof CharSequence text ? text.toString().hashCode() : value.hashCode();
            return Hashing.murmur3_32_fixed().hashInt(hash).asInt() & (SEEN_BITS - 1);
        }

        Range<T> range() {
            return new Range<>(least, greatest, rows, Math.round(values));
        }
    }

    private final Comparator<? super T> order;
    private Slot<T> nulls;
    // by their least value
    private TreeMap<T, Slot<T>> ranges;

    public FoldedPartitions(Comparator<? super T> order) {
        this.order = order;
        this.ranges = new TreeMap<>(order);
    }

    public FoldedPartitions<T> copy() {
        FoldedPartitions<T> copy = new FoldedPartitions<>(order);
        copy.nulls = nulls == null ? null : nulls.copy();
        ranges.forEach((least, range) -> copy.ranges.put(least, range.copy()));
        return copy;
    }

    public void add(T value, double rows) {
        if (value == null) {
            if (nulls == null) {
                nulls = new Slot<>(null, null, 0, 1, null);
            }
            nulls.add(null, rows);
            return;
        }
        Map.Entry<T, Slot<T>> floor = ranges.floorEntry(value);
        if (floor != null && order.compare(value, floor.getValue().greatest) <= 0) {
            floor.getValue().add(value, rows);
            return;
        }
        ranges.put(value, new Slot<>(value, value, rows, 1, null));
        if (ranges.size() > 2 * MAX_RANGES) {
            joinNeighbours();
        }
    }

    /** The ranges that hold rows. */
    public List<Range<T>> ranges() {
        if (ranges.size() > MAX_RANGES) {
            joinNeighbours();
        }
        List<Range<T>> live = new ArrayList<>();
        ranges.values().forEach(range -> live.add(range.range()));
        if (nulls != null) {
            live.add(nulls.range());
        }
        live.removeIf(range -> range.rows() <= 0);
        return live;
    }

    private void joinNeighbours() {
        TreeMap<T, Slot<T>> joined = new TreeMap<>(order);
        Slot<T> pending = null;
        for (Slot<T> range : ranges.values()) {
            if (pending == null) {
                pending = range;
                continue;
            }
            joined.put(pending.least, pending.join(range));
            pending = null;
        }
        if (pending != null) {
            joined.put(pending.least, pending);
        }
        ranges = joined;
    }
}
