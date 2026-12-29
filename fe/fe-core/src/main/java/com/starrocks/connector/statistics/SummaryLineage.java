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

/**
 * How the versions of a table relate, so the planner may count over the kept summary of an earlier version while the
 * summary of the scanned one is built in the background ({@link ConnectorMetadataSummaryStore#lookup}).
 * <p>
 * A connector whose history is in the table metadata already loaded (Iceberg snapshot operations) tells exactly which
 * commits only appended. One whose history takes reading a file per commit (Paimon snapshots, Delta Lake commits)
 * does not read it on the planning thread: it takes the kept summary while it is at most {@link
 * #MAX_VERSIONS_BEHIND} versions behind ({@link #versionsBehind}), whatever those commits did, and drops it past that.
 * Either way the summary of the scanned version is asked for meanwhile.
 */
@FunctionalInterface
public interface SummaryLineage {
    /** A lineage that never lets a kept summary stand in for another version. */
    SummaryLineage NONE = (keptVersion, version) -> -1;

    /** The most versions a kept summary may be behind the scanned version to stand in for it. */
    int MAX_VERSIONS_BEHIND = 100;

    /**
     * The lineage of a table whose versions are numbered one per commit and whose commits are not read: the kept
     * summary stands in while at most {@link #MAX_VERSIONS_BEHIND} versions behind. It misses the rows appended since
     * and still counts the rows removed or overwritten since, until the summary of the scanned version is published.
     */
    static SummaryLineage versionsBehind() {
        return versionsBehind(MAX_VERSIONS_BEHIND);
    }

    /** As {@link #versionsBehind()}, at most {@code max} versions behind. */
    static SummaryLineage versionsBehind(int max) {
        return (keptVersion, version) -> version > keptVersion && version - keptVersion <= max
                ? (int) (version - keptVersion) : -1;
    }

    /**
     * How many commits {@code version} is ahead of {@code keptVersion} when every one of them only appended rows or
     * rewrote files without changing their rows, so the summary of {@code keptVersion} misses the rows appended since
     * and counts none removed. -1 otherwise: a commit removed or overwrote rows or changed the table metadata, or the
     * history between is not known or longer than the connector reads on the planning thread. A connector that does
     * not read its commits answers by the version numbers alone ({@link #versionsBehind}).
     */
    int appendOnlyCommitsSince(long keptVersion, long version);
}
