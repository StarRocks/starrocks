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
 * and catalog switches, the statistics blacklist, incremental reads, the planning budget) is read once into
 * {@link ScanStatsSwitches}, so the sources only read and the combiner only merges. A new estimation strategy is a
 * new policy.
 * <p>
 * The metadata sources are tried from the most precise to the cheapest: the file-level source (the manifest entries
 * kept in memory, within the planning budget, run by {@link StatsCollectionRunner}), then the table format's
 * manifest-level metadata, then ANALYZE, then the defaults.
 * A source that cannot answer, or would not answer within the budget, is skipped before anything is read.
 */
public interface ScanStatsPolicy {
    ScanStatsResult estimate(ScanStatsRequest request, ScanStatsSources sources);
}
