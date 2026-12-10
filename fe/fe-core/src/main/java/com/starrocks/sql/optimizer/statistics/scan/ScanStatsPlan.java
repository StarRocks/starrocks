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

import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.Statistics;

import java.util.List;
import java.util.function.Function;

/**
 * A metadata statistics source of one scan, prepared without reading anything the source has not already read: the
 * policy compares its predicted work with the planning budget before invoking collect. Collect reads the metadata as
 * a stream and keeps only aggregates; it gives up and returns null once the deadline passes, or when it finds the
 * scan cannot be answered, leaving the cheaper sources in charge.
 *
 * @param cacheKey         identifies what collect computes (table version, filter, columns, mode): a scan planned
 *                         again in the same query reuses the result instead of reading the metadata again
 * @param work             what collect will read, for the cost model
 * @param appliedConjuncts the conjuncts a collected row count will report as applied, known before collection so a
 *                         policy that would not use the result can skip it
 * @param interpolableConjuncts the applied conjuncts that may keep a partition only in part, so that collect counts
 *                         them as an estimate (see {@link Statistics#getEstimatedConjuncts()}); empty when every
 *                         applied conjunct is counted exactly
 * @param collector        reads the metadata (see {@link Collector})
 * @param requestView      maps the collected statistics (the cache's canonical form) onto the request's own column
 *                         references; identity when the collector already returns them
 */
public record ScanStatsPlan(String cacheKey, ScanStatsWork work, List<ScalarOperator> appliedConjuncts,
                            List<ScalarOperator> interpolableConjuncts, Collector collector,
                            Function<Statistics, Statistics> requestView) {
    /** The reading half of a plan: what the policy invokes once the plan's predicted work fits the budget. */
    @FunctionalInterface
    public interface Collector {
        /**
         * @param interpolate estimate a partly kept partition where the source can; when false, decline at the first
         *                    partly kept partition instead, for a policy that would not use an estimate: the source
         *                    does not read on past that point
         * @return the collected statistics, or null when the deadline passed or the scan cannot be answered
         */
        Statistics collect(ScanStatsDeadline deadline, boolean interpolate);
    }

    /** A plan whose collected statistics are already on the request's own column references. */
    public ScanStatsPlan(String cacheKey, ScanStatsWork work, List<ScalarOperator> appliedConjuncts,
                         List<ScalarOperator> interpolableConjuncts, Collector collector) {
        this(cacheKey, work, appliedConjuncts, interpolableConjuncts, collector, Function.identity());
    }

    /** A plan whose applied conjuncts are all counted exactly. */
    public ScanStatsPlan(String cacheKey, ScanStatsWork work, List<ScalarOperator> appliedConjuncts,
                         Function<ScanStatsDeadline, Statistics> collect) {
        this(cacheKey, work, appliedConjuncts, List.of(),
                (deadline, interpolate) -> collect.apply(deadline), Function.identity());
    }

    /** Collects, estimating a partly kept partition where the source can. */
    public Statistics collect(ScanStatsDeadline deadline) {
        return collector.collect(deadline, true);
    }

    /** Collects, declining at the first partly kept partition. */
    public Statistics collectExact(ScanStatsDeadline deadline) {
        return collector.collect(deadline, false);
    }
}
