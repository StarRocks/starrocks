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

import com.starrocks.sql.optimizer.statistics.Statistics;

import java.util.List;

/**
 * The statistics a {@link ScanStatsPolicy} chose for a scan.
 *
 * @param tableStatistics the statistics before the policy's refinement from the per-partition ANALYZE rows (see
 *                        {@link AnalyzeScanStatsPolicy}): what a query dump records. A metadata-first policy has no
 *                        such refinement, so it records the estimate the scan uses
 * @param scanStatistics  the statistics the scan is planned with (may already include some of its conjuncts, see
 *                        {@link ScanAppliedConjuncts})
 * @param usedAnalyze     whether the statistics come from ANALYZE (the dump then also records their per-column rows)
 * @param decisions       the policy's decisions in order, for logs and the query trace
 */
public record ScanStatsResult(Statistics tableStatistics,
                              Statistics scanStatistics,
                              boolean usedAnalyze,
                              List<String> decisions) {
}
