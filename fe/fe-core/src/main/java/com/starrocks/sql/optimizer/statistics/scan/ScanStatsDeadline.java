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

package com.starrocks.sql.optimizer.statistics.scan;

import java.util.concurrent.TimeUnit;

/**
 * When a statistics collection must give up. A source checks it between the reads it cannot interrupt (one manifest)
 * and every few entries, so a unit cost estimated too low (a slow object store, a busy FE) cannot hold planning for
 * much longer than the budget.
 */
public final class ScanStatsDeadline {
    public static final ScanStatsDeadline NONE = new ScanStatsDeadline(Long.MAX_VALUE, false);

    private final long deadlineNanos;
    private final boolean bounded;

    private ScanStatsDeadline(long deadlineNanos, boolean bounded) {
        this.deadlineNanos = deadlineNanos;
        this.bounded = bounded;
    }

    /**
     * How far past the planning budget a collection may run before it is dropped: the predicted work is an estimate,
     * so a collection slightly slower than predicted still publishes its result.
     */
    public static final double GRACE = 1.5;

    /** The deadline of a collection started now under {@code budgetMillis}; none for a negative budget. */
    public static ScanStatsDeadline forBudget(long budgetMillis) {
        return budgetMillis > 0 ? afterMillis(budgetMillis * GRACE) : NONE;
    }

    public static ScanStatsDeadline afterMillis(double millis) {
        return new ScanStatsDeadline(System.nanoTime() + (long) (millis * TimeUnit.MILLISECONDS.toNanos(1)), true);
    }

    public boolean passed() {
        return bounded && System.nanoTime() - deadlineNanos > 0;
    }
}
