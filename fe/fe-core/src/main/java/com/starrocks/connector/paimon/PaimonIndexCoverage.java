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

package com.starrocks.connector.paimon;

import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SimpleExecutor;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.utils.Range;

import java.util.ArrayList;
import java.util.List;

import static com.starrocks.connector.paimon.PaimonGlobalIndexPlanner.intersectRangesPreservingBoundaries;
import static com.starrocks.connector.paimon.PaimonGlobalIndexPlanner.mergeRanges;

/** Closed row-ID intervals for a single pinned data scan, never part of the index child query. */
record PaimonIndexCoverage(long snapshotId, boolean ann, boolean indexedOnly, List<Range> covered,
                           List<Range> uncovered, long coveredRows, long uncoveredRows) {
    static PaimonIndexCoverage of(long snapshotId, boolean ann, boolean indexedOnly,
                                  List<Range> visible, List<Range> indexed) {
        checkRangeBudget((long) visible.size() + indexed.size());
        List<Range> data = mergeRanges(visible);
        if (count(data) != count(visible)) {
            // Callers have already coalesced each partition. Do not assign one ID to two partitions.
            throw new IllegalArgumentException("Ambiguous Paimon row IDs across partitions");
        }
        List<Range> covered = intersectRangesPreservingBoundaries(data, mergeRanges(indexed));
        List<Range> gaps = new ArrayList<>();
        int i = 0;
        int processed = 0;
        for (Range range : data) {
            checkProgress(++processed);
            long next = range.from;
            while (i < covered.size() && covered.get(i).from <= range.to) {
                checkProgress(i);
                Range segment = covered.get(i++);
                if (next < segment.from) {
                    gaps.add(new Range(next, segment.from - 1));
                }
                next = Math.addExact(segment.to, 1);
            }
            if (next <= range.to) {
                gaps.add(new Range(next, range.to));
            }
        }
        return new PaimonIndexCoverage(snapshotId, ann, indexedOnly, List.copyOf(covered), List.copyOf(gaps),
                count(covered), count(gaps));
    }

    private static long count(List<Range> ranges) {
        long rows = 0;
        for (Range range : ranges) {
            if (range.from < 0 || range.to == Long.MAX_VALUE || range.to < range.from) {
                throw new IllegalArgumentException("Invalid Paimon data row range");
            }
            rows = Math.addExact(rows, range.count());
        }
        return rows;
    }

    static void checkProgress(int count) {
        if ((count & 1023) == 0) {
            var caller = ConnectContext.get();
            if (caller != null) {
                SimpleExecutor.checkInternalQueryState(caller);
            }
        }
    }

    static void checkRangeBudget(long ranges) {
        // Allow for temporary lists, references and new Range objects, not just two serialized longs.
        if (ranges > PaimonGlobalIndexRequest.resultBudget() / 4 / 128) {
            throw new IllegalArgumentException("Paimon coverage exceeds the range planning budget");
        }
    }

    String state() {
        if (coveredRows == 0) {
            return uncoveredRows == 0 ? "empty" : "zero";
        }
        return uncoveredRows == 0 ? "full" : "partial";
    }

    boolean hybrid() {
        return !indexedOnly && uncoveredRows > 0 && coveredRows > 0;
    }

    boolean useOrdinaryScan() {
        // AUTO only: do not run the child query to save less than half of the row domain.
        // Also bound the absolute size of the unpruned tail independently of its encoded size.
        return !indexedOnly && (uncoveredRows > coveredRows
                || uncoveredRows > PaimonGlobalIndexRequest.resultBudget() / Long.BYTES);
    }

    List<Range> hybridRanges(GlobalIndexResult hits) {
        // Only the bounded child result is materialized. Never enumerate IDs from a gap.
        List<Range> candidates = hits.results().toRangeList();
        checkRangeBudget((long) candidates.size() + covered.size() + uncovered.size());
        List<Range> ranges = new ArrayList<>(intersectRangesPreservingBoundaries(candidates, covered));
        ranges.addAll(uncovered);
        return mergeRanges(ranges);
    }
}
