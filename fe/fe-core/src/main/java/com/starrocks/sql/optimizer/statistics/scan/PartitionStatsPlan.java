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
import java.util.function.Supplier;

/**
 * A snapshot-bound partition source, prepared without opening data manifests. The policy checks the number of
 * entries before invoking collect. A declined collection returns null and leaves the existing sources available.
 *
 * @param manifests        the data manifests collect may open, each a separate remote read when not cached
 * @param appliedConjuncts the conjuncts a collected row count will report as applied, known before collection so a
 *                         policy that would not use the result can skip it; null when the source cannot tell
 */
public record PartitionStatsPlan(long manifests, long manifestEntries, List<ScalarOperator> appliedConjuncts,
                                 Supplier<Statistics> collect) {
    public PartitionStatsPlan(long manifestEntries, Supplier<Statistics> collect) {
        this(0, manifestEntries, null, collect);
    }
}
