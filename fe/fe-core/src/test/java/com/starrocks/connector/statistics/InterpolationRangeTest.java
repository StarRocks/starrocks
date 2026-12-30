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

public class InterpolationRangeTest {
    private static InterpolationRange file(double min, double max, double unit) {
        InterpolationRange range = new InterpolationRange();
        range.keepBounds(min, max, unit);
        return range;
    }

    @Test
    public void testDiscreteEndpointsCountOneUnitPerValue() {
        // a file of 1..10: x <= 5 keeps 1..5, x > 5 keeps 6..10, x = 3 keeps one value
        InterpolationRange le = new InterpolationRange();
        Assertions.assertTrue(le.keep(InterpolationRange.Comparison.LE, 5, 1));
        Assertions.assertEquals(0.5, le.shareOf(file(1, 10, 1)), 1e-9);
        InterpolationRange gt = new InterpolationRange();
        Assertions.assertTrue(gt.keep(InterpolationRange.Comparison.GT, 5, 1));
        Assertions.assertEquals(0.5, gt.shareOf(file(1, 10, 1)), 1e-9);
        InterpolationRange eq = new InterpolationRange();
        Assertions.assertTrue(eq.keep(InterpolationRange.Comparison.EQ, 3, 1));
        Assertions.assertEquals(0.1, eq.shareOf(file(1, 10, 1)), 1e-9);
        // conjuncts on one column intersect: 3 <= x < 5 keeps 3, 4
        InterpolationRange both = new InterpolationRange();
        both.keep(InterpolationRange.Comparison.GE, 3, 1);
        both.keep(InterpolationRange.Comparison.LT, 5, 1);
        Assertions.assertEquals(0.2, both.shareOf(file(1, 10, 1)), 1e-9);
        // outside the file
        InterpolationRange outside = new InterpolationRange();
        outside.keep(InterpolationRange.Comparison.GT, 20, 1);
        Assertions.assertEquals(0, outside.shareOf(file(1, 10, 1)), 1e-9);
    }

    @Test
    public void testContinuousKeepsWhetherEachEndIsIncluded() {
        InterpolationRange le = new InterpolationRange();
        le.keep(InterpolationRange.Comparison.LE, 2.5, 0);
        Assertions.assertEquals(0.5, le.shareOf(file(0, 5, 0)), 1e-9);
        // a single value: kept or not, by whether the end is included
        Assertions.assertEquals(1, le.shareOf(file(2.5, 2.5, 0)), 1e-9);
        InterpolationRange gt = new InterpolationRange();
        gt.keep(InterpolationRange.Comparison.GT, 2.5, 0);
        Assertions.assertEquals(0, gt.shareOf(file(2.5, 2.5, 0)), 1e-9);
        // an equality has no width to compare
        InterpolationRange eq = new InterpolationRange();
        Assertions.assertFalse(eq.keep(InterpolationRange.Comparison.EQ, 2.5, 0));
    }

    @Test
    public void testExact() {
        Assertions.assertEquals(5, InterpolationRange.exact(5, 1), 0);
        Assertions.assertTrue(Double.isNaN(InterpolationRange.exact(Math.pow(2, 60), 1)));
        Assertions.assertEquals(Math.pow(2, 60), InterpolationRange.exact(Math.pow(2, 60), 0), 0);
        Assertions.assertTrue(Double.isNaN(InterpolationRange.exact(Double.POSITIVE_INFINITY, 0)));
    }
}
