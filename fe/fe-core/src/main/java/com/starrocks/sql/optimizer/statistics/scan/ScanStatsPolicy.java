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

import com.starrocks.common.Config;
import com.starrocks.common.profile.Tracers;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.Statistics;

import java.util.List;
import java.util.function.Predicate;

/**
 * Decides where the statistics of an external table scan come from (layer 1). Every gate on that decision (session
 * and catalog switches, the statistics blacklist, incremental reads, configuration limits) belongs to a policy, so
 * the sources only read and the combiner only merges. A new estimation strategy is a new policy.
 * <p>
 * A policy has no side effects: it reads through {@link ScanStatsSources} and returns its choice.
 */
public interface ScanStatsPolicy {
    // The partition source may open one data manifest per this many budgeted entries: 100 at the default budget.
    long ENTRIES_PER_MANIFEST_OPEN = 500;

    /** Select the partition source only within the budget, before opening any data manifest. */
    static Statistics partitionMetadata(ScanStatsRequest request, ScanStatsSources sources) {
        return partitionMetadata(request, sources, applied -> true);
    }

    /**
     * Like {@link #partitionMetadata(ScanStatsRequest, ScanStatsSources)}, but skips the collection when the caller
     * would not use a row count that applies exactly these conjuncts.
     */
    static Statistics partitionMetadata(ScanStatsRequest request, ScanStatsSources sources,
                                        Predicate<List<ScalarOperator>> usable) {
        long budget = Config.iceberg_partition_stats_max_manifest_entries;
        if (budget <= 0 || request.predicate() == null || request.limit() >= 0 || request.isIncrementalRead()) {
            return null;
        }
        PartitionStatsPlan plan = sources.partitionMetadata(request);
        if (plan == null) {
            return null;
        }
        if (plan.manifestEntries() < 0 || plan.manifestEntries() > budget) {
            Tracers.record(Tracers.Module.EXTERNAL, "ScanStats.partitionSource", "declined: entry budget");
            return null;
        }
        // Each uncached manifest is a separate remote read, so many small manifests cost more than their entries.
        if (plan.manifests() > Math.max(1, budget / ENTRIES_PER_MANIFEST_OPEN)) {
            Tracers.record(Tracers.Module.EXTERNAL, "ScanStats.partitionSource", "declined: manifest budget");
            return null;
        }
        if (plan.appliedConjuncts() != null && !usable.test(plan.appliedConjuncts())) {
            Tracers.record(Tracers.Module.EXTERNAL, "ScanStats.partitionSource", "declined: predicate not absorbed");
            return null;
        }
        return plan.collect().get();
    }

    ScanStatsResult estimate(ScanStatsRequest request, ScanStatsSources sources);
}
