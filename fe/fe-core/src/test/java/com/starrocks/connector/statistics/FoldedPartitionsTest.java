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

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Comparator;
import java.util.List;

public class FoldedPartitionsTest {
    private static final int STEP = 50;

    // ranges of two values each, STEP apart
    private static FoldedPartitions<Integer> sparse() {
        FoldedPartitions<Integer> folded = new FoldedPartitions<>(Comparator.naturalOrder());
        for (int i = 0; i <= 2 * FoldedPartitions.MAX_RANGES; i++) {
            folded.add(i * STEP, 1);
        }
        return folded;
    }

    private static long values(FoldedPartitions<Integer> folded) {
        return folded.ranges().stream().mapToLong(FoldedPartitions.Range::values).sum();
    }

    @Test
    public void testValuesAddedWithinRanges() {
        FoldedPartitions<Integer> folded = sparse();
        FoldedPartitions<Integer> before = folded.copy();
        Assertions.assertEquals(2 * FoldedPartitions.MAX_RANGES + 1, values(before));
        int end = 2 * FoldedPartitions.MAX_RANGES * STEP;
        for (int value = 0; value < end; value++) {
            if (value % STEP != 0) {
                folded.add(value, 1);
            }
        }
        List<FoldedPartitions.Range<Integer>> ranges = folded.ranges();
        Assertions.assertTrue(ranges.size() <= FoldedPartitions.MAX_RANGES);
        Assertions.assertEquals(end + 1, ranges.stream().mapToDouble(FoldedPartitions.Range::rows).sum(), 0.1);
        Assertions.assertEquals(end + 1, values(folded), end * 0.02);
        // a row a value
        for (FoldedPartitions.Range<Integer> range : ranges) {
            Assertions.assertEquals(1, range.rows() / range.values(), 0.4);
        }
        // the copy does not see them
        Assertions.assertEquals(2 * FoldedPartitions.MAX_RANGES + 1, values(before));
    }

    @Test
    public void testValuesAddedAgain() {
        FoldedPartitions<Integer> folded = sparse();
        for (int i = 0; i < 100; i++) {
            folded.add(0, 1);
            folded.add(STEP, 1);
            folded.add(STEP / 2, 1);
        }
        FoldedPartitions.Range<Integer> range = folded.ranges().get(0);
        Assertions.assertEquals(0, range.least());
        Assertions.assertTrue(range.rows() >= 302);
        // the values between the first two: one more, unless it shares a bit with one of them
        Assertions.assertEquals(range.greatest() / STEP + 1, range.values(), 1);
    }

    @Test
    public void testNulls() {
        FoldedPartitions<Integer> folded = new FoldedPartitions<>(Comparator.naturalOrder());
        folded.add(null, 3);
        folded.add(null, 4);
        Assertions.assertEquals(List.of(new FoldedPartitions.Range<Integer>(null, null, 7, 1)), folded.ranges());
    }
}
