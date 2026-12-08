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
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.Statistics;

import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

/**
 * Decides where the statistics of an external table scan come from (layer 1). Every gate on that decision (session
 * and catalog switches, the statistics blacklist, incremental reads, the planning budget) belongs to a policy, so
 * the sources only read and the combiner only merges. A new estimation strategy is a new policy.
 * <p>
 * The metadata sources are tried from the most precise to the cheapest: the file-level source (the manifest entries
 * kept in memory, within the planning budget), then the table format's manifest-level metadata, then ANALYZE, then
 * the defaults.
 * A source that cannot answer, or would not answer within the budget, is skipped before anything is read.
 */
public interface ScanStatsPolicy {
    // How far past its budget a collection may run before it gives up: the unit costs are estimates.
    double DEADLINE_GRACE = 1.5;

    String TRACE = "ScanStats.fileSource";

    /** The file-level metadata statistics of the scan, within the planning budget; null when not collected. */
    static Statistics fileMetadata(ScanStatsRequest request, ScanStatsSources sources) {
        return fileMetadata(request, sources, applied -> true);
    }

    /**
     * Like {@link #fileMetadata(ScanStatsRequest, ScanStatsSources)}, but skips the collection when the caller would
     * not use a row count that applies exactly these conjuncts.
     */
    static Statistics fileMetadata(ScanStatsRequest request, ScanStatsSources sources,
                                   Predicate<List<ScalarOperator>> usable) {
        // 0 turns the source off; a negative budget sets no limit (tests that want the file-level statistics always)
        long budget = Config.external_scan_stats_planning_budget_ms;
        if (budget == 0 || request.limit() >= 0 || request.isIncrementalRead()) {
            return null;
        }
        // One deadline from here: planning the source (listing and filtering the manifests) counts too.
        long start = System.nanoTime();
        ScanStatsDeadline deadline = budget > 0
                ? ScanStatsDeadline.afterMillis(budget * DEADLINE_GRACE) : ScanStatsDeadline.NONE;
        ScanStatsPlan plan = sources.fileMetadata(request);
        if (plan == null) {
            // the source records why it cannot answer
            return null;
        }
        if (plan.appliedConjuncts() != null && !usable.test(plan.appliedConjuncts())) {
            Tracers.record(Tracers.Module.EXTERNAL, TRACE, "declined: predicate not absorbed");
            return null;
        }
        ExternalScanStatsCache cache = queryCache(request);
        Statistics collected = cache.collected(plan.cacheKey());
        if (collected != null) {
            Tracers.record(Tracers.Module.EXTERNAL, TRACE, "reused");
            return collected;
        }
        if (cache.timedOut(plan.cacheKey(), budget)) {
            // the same scan derived again in this query: it would run out of time again
            Tracers.record(Tracers.Module.EXTERNAL, TRACE, "declined: timed out earlier in the query");
            return null;
        }
        double predicted = plan.work().estimateMillis();
        Tracers.record(Tracers.Module.EXTERNAL, TRACE + ".work", plan.work().toString());
        Tracers.record(Tracers.Module.EXTERNAL, TRACE + ".predictedMs",
                String.format(Locale.ROOT, "%.1f of %d", predicted, budget));
        if (budget > 0 && predicted > budget) {
            Tracers.record(Tracers.Module.EXTERNAL, TRACE, "declined: over budget");
            return null;
        }
        Statistics statistics = deadline.passed() ? null : plan.collect().apply(deadline);
        Tracers.record(Tracers.Module.EXTERNAL, TRACE + ".actualMs",
                String.valueOf(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start)));
        if (deadline.passed()) {
            // a result finished past the deadline is dropped too, so the budget bounds what is published
            cache.rememberTimedOut(plan.cacheKey(), budget);
            Tracers.record(Tracers.Module.EXTERNAL, TRACE, "declined: deadline");
            return null;
        }
        if (statistics == null) {
            Tracers.record(Tracers.Module.EXTERNAL, TRACE, "declined while collecting");
            return null;
        }
        Tracers.record(Tracers.Module.EXTERNAL, TRACE, "collected");
        cache.remember(plan.cacheKey(), statistics);
        return statistics;
    }

    // The cache of the query planning the scan; a request without an optimizer context has one of its own.
    private static ExternalScanStatsCache queryCache(ScanStatsRequest request) {
        OptimizerContext session = request.session();
        return session == null ? new ExternalScanStatsCache() : session.getExternalScanStatsCache();
    }

    ScanStatsResult estimate(ScanStatsRequest request, ScanStatsSources sources);
}
