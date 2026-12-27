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

import com.starrocks.common.profile.Tracers;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.Statistics;

import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Runs one file-level metadata statistics collection of a scan: the planning budget, the deadline, the per-query
 * cache and the trace. The policy decides whether the source should run and the source does the reading; this class
 * owns only the budget mechanics every file-level source shares.
 */
final class FileStatsCollectionRunner {
    static final String TRACE = "ScanStats.fileSource";

    private final ScanStatsRequest request;
    private final ScanStatsSwitches switches;
    private final long budgetMillis;
    // One key per collection attempt: the source's table and the attempt's number in the query, so the scans of one
    // query (a join of two formats, the same table twice) do not overwrite each other's trace.
    private final String traceKey;

    FileStatsCollectionRunner(ScanStatsRequest request, ScanStatsSwitches switches, long budgetMillis) {
        this.request = request;
        this.switches = switches;
        this.budgetMillis = budgetMillis;
        this.traceKey = TRACE + "." + request.table().getName()
                + (request.estimateId() > 0 ? "." + request.estimateId() : "");
    }

    /**
     * The file-level metadata statistics of the scan, within the planning budget; null when not collected. The plan
     * is asked for only once the collection starts, so a scan that skips it does not prepare one.
     */
    Statistics collect(Supplier<ScanStatsPlan> plans) {
        return collect(plans, applied -> true, () -> true);
    }

    /**
     * {@code usable} says whether the caller would use a row count that applies exactly these conjuncts (the
     * collection is skipped otherwise); {@code interpolate} says, asked only when the source may count a partly kept
     * partition as an estimate, whether the caller would use such an estimate. When not, the source counts exactly or
     * declines at the first partly kept partition.
     */
    Statistics collect(Supplier<ScanStatsPlan> plans, Predicate<List<ScalarOperator>> usable,
                       BooleanSupplier interpolate) {
        // 0 turns the source off; a negative budget sets no limit (tests that want the file-level statistics always)
        long budget = budgetMillis;
        if (budget == 0 || switches.fileSourceOff()) {
            // A separate key: the entrance skip says nothing about the collection another scan of the query did.
            Tracers.record(Tracers.Module.EXTERNAL, traceKey + ".skipped",
                    "declined: " + (switches.incrementalRead() ? DeclineReason.INCREMENTAL_READ : DeclineReason.OFF)
                            + ": " + (budget == 0 ? "budget = 0"
                            : switches.incrementalRead() ? "incremental read" : "scan has a limit"));
            return null;
        }
        // One deadline from here: planning the source (listing and filtering the manifests) counts too.
        long start = System.nanoTime();
        ScanStatsDeadline deadline = ScanStatsDeadline.forBudget(budget);
        ScanStatsPlan plan = plans.get();
        if (plan == null) {
            // the source records why it cannot answer
            return null;
        }
        if (plan.appliedConjuncts() != null && !usable.test(plan.appliedConjuncts())) {
            decline(DeclineReason.PREDICATE_NOT_ABSORBED, "predicate not absorbed");
            return null;
        }
        boolean exact = plan.interpolableConjuncts() != null && !plan.interpolableConjuncts().isEmpty()
                && !interpolate.getAsBoolean();
        if (exact) {
            Tracers.record(Tracers.Module.EXTERNAL, traceKey,
                    "exact count asked: an estimate would not be used");
        }
        // the exact collection may decline where the estimating one answers: they are cached apart
        String cacheKey = exact && plan.cacheKey() != null ? plan.cacheKey() + "|exact" : plan.cacheKey();
        ExternalScanStatsCache cache = queryCache(request);
        Statistics collected = cache.collected(cacheKey);
        if (collected != null) {
            // a report the request's view cannot map (another scan's predicate) is not reused: collected again
            Statistics view = plan.requestView().apply(collected);
            if (view != null) {
                Tracers.record(Tracers.Module.EXTERNAL, traceKey, "reused");
                return view;
            }
            Tracers.record(Tracers.Module.EXTERNAL, traceKey, "not reused: report not mapped");
        }
        if (cache.timedOut(cacheKey, budget)) {
            // the same scan derived again in this query: it would run out of time again
            decline(DeclineReason.DEADLINE, "timed out earlier in the query");
            return null;
        }
        double predicted = plan.work().estimateMillis();
        Tracers.record(Tracers.Module.EXTERNAL, traceKey + ".work", plan.work().toString());
        Tracers.record(Tracers.Module.EXTERNAL, traceKey + ".predictedMs",
                String.format(Locale.ROOT, "%.1f of %d", predicted, budget));
        if (budget > 0 && predicted > budget) {
            decline(DeclineReason.OVER_BUDGET, "over budget");
            return null;
        }
        Statistics statistics = deadline.passed() ? null
                : plan.collector().collect(deadline, !exact);
        Tracers.record(Tracers.Module.EXTERNAL, traceKey + ".actualMs",
                String.valueOf(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start)));
        if (deadline.passed()) {
            // a result finished past the deadline is dropped too, so the budget bounds what is published
            cache.rememberTimedOut(cacheKey, budget);
            decline(DeclineReason.DEADLINE, "deadline");
            return null;
        }
        if (statistics == null) {
            Tracers.record(Tracers.Module.EXTERNAL, traceKey, "declined while collecting");
            return null;
        }
        Statistics view = plan.requestView().apply(statistics);
        if (view == null) {
            decline(DeclineReason.PREDICATE_NOT_ABSORBED, "report not mapped onto the request");
            return null;
        }
        Tracers.record(Tracers.Module.EXTERNAL, traceKey, "collected");
        cache.remember(cacheKey, statistics);
        return view;
    }

    private void decline(DeclineReason reason, String detail) {
        Tracers.record(Tracers.Module.EXTERNAL, traceKey, "declined: " + reason + ": " + detail);
    }

    // The cache of the query planning the scan; a request without an optimizer context has one of its own.
    private static ExternalScanStatsCache queryCache(ScanStatsRequest request) {
        OptimizerContext session = request.session();
        return session == null ? new ExternalScanStatsCache() : session.getExternalScanStatsCache();
    }
}
