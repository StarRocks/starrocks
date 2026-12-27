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

/**
 * The metadata a statistics source will read for one scan, counted before reading it: the manifest entries the scan
 * planner keeps in memory are only decoded, the others are read from storage first.
 *
 * @param coldManifests manifests not in memory, each opened from storage
 * @param coldEntries   entries of those manifests, deleted ones included
 * @param cachedEntries entries served from memory
 * @param decodesBounds whether each entry's column statistics are aggregated too, not only its partition and rows
 */
public record ScanStatsWork(long coldManifests, long coldEntries, long cachedEntries, boolean decodesBounds) {
    // Measured: an entry read from storage for its partition and row count; an entry in memory is visited many times
    // faster (122,883 cached entries took 241-274 ms); opening a manifest waits on the object store. Aggregating the
    // column statistics too adds about 10% whatever the number of columns (1 column 245-291 ms, 29 columns 263-284
    // ms over the same entries): the cost is in visiting the entry, not in its bounds.
    static final double ENTRY_MICROS = 20.0;
    static final double CACHED_ENTRY_MICROS = 2.0;
    static final double MANIFEST_OPEN_MILLIS = 20.0;
    static final double BOUNDS_FACTOR = 1.25;

    /** Work on manifests none of which is in memory. */
    public ScanStatsWork(long coldManifests, long coldEntries, boolean decodesBounds) {
        this(coldManifests, coldEntries, 0, decodesBounds);
    }

    /** The planning time the work is expected to take. */
    public double estimateMillis() {
        double entryMicros = coldEntries * ENTRY_MICROS + cachedEntries * CACHED_ENTRY_MICROS;
        return coldManifests * MANIFEST_OPEN_MILLIS + entryMicros * (decodesBounds ? BOUNDS_FACTOR : 1.0) / 1000.0;
    }

    @Override
    public String toString() {
        return "coldManifests=" + coldManifests + ", coldEntries=" + coldEntries + ", cachedEntries=" + cachedEntries
                + ", bounds=" + decodesBounds;
    }
}
