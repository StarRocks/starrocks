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
 * @param collect          the collection, estimating a partly kept partition where it can
 * @param collectExact     the collection that declines at the first partly kept partition instead, for a policy that
 *                         would not use an estimate: it does not read on past that point
 */
public record ScanStatsPlan(String cacheKey, ScanStatsWork work, List<ScalarOperator> appliedConjuncts,
                            List<ScalarOperator> interpolableConjuncts,
                            Function<ScanStatsDeadline, Statistics> collect,
                            Function<ScanStatsDeadline, Statistics> collectExact) {
    /** A plan whose applied conjuncts are all counted exactly. */
    public ScanStatsPlan(String cacheKey, ScanStatsWork work, List<ScalarOperator> appliedConjuncts,
                         Function<ScanStatsDeadline, Statistics> collect) {
        this(cacheKey, work, appliedConjuncts, List.of(), collect, collect);
    }
}
