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

import com.starrocks.sql.optimizer.statistics.Statistics;

import java.util.HashMap;
import java.util.Map;
import java.util.function.Supplier;

/**
 * The file-level scan statistics collected in one query, by what they were computed from, for the scans planned
 * again in the same query (a scan derived more than once, a self-join), and the scans whose collection ran out of
 * time, so they do not spend their budget again. Only the aggregated statistics are kept, never the files they
 * were read from.
 */
public final class ExternalScanStatsCache {
    private final Map<String, Statistics> collected = new HashMap<>();
    // The scans whose collection ran out of time, with the budget they had.
    private final Map<String, Long> timedOut = new HashMap<>();
    // The source a statistics provider chose for a table version the first time the query asked, by its key.
    private final Map<String, Object> pinned = new HashMap<>();

    public synchronized Statistics collected(String key) {
        return key == null ? null : collected.get(key);
    }

    public synchronized void remember(String key, Statistics statistics) {
        if (key != null && statistics != null) {
            collected.put(key, statistics);
        }
    }

    /** Whether the collection of this key ran out of time earlier in the query, under the same budget. */
    public synchronized boolean timedOut(String key, long budget) {
        return key != null && Long.valueOf(budget).equals(timedOut.get(key));
    }

    public synchronized void rememberTimedOut(String key, long budget) {
        if (key != null) {
            timedOut.put(key, budget);
        }
    }

    /**
     * The source chosen for {@code key} earlier in the query, or the one {@code first} chooses now and every later
     * scan of the query gets: the scans of one query see one source even when another becomes available meanwhile.
     */
    @SuppressWarnings("unchecked")
    public synchronized <T> T pin(String key, Supplier<T> first) {
        return (T) pinned.computeIfAbsent(key, k -> first.get());
    }
}
