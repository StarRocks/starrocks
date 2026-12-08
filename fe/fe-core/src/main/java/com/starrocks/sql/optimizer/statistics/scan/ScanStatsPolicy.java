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
 * Decides where the statistics of an external table scan come from (layer 1). Every gate on that decision (session
 * and catalog switches, the statistics blacklist, incremental reads, configuration limits) belongs to a policy, so
 * the sources only read and the combiner only merges. A new estimation strategy is a new policy.
 * <p>
 * A policy has no side effects: it reads through {@link ScanStatsSources} and returns its choice.
 */
public interface ScanStatsPolicy {
    ScanStatsResult estimate(ScanStatsRequest request, ScanStatsSources sources);
}
