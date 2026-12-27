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

package com.starrocks.sql.optimizer.dump;

import com.starrocks.common.Pair;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.optimizer.statistics.scan.PartitionRowsEstimate;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsPlan;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsRequest;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsSources;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Supplier;

/**
 * Passes every question of one scan's statistics estimate to the real sources and records the answers in an
 * {@link ExternalScanStatsRecord}, for a query dump. It answers exactly what the delegate answers.
 * <p>
 * The file-level source is recorded as the policy received it: the statistics its plan's request view produced, which
 * is what the collection returns once it is within the budget and the deadline; a collection that declined leaves no
 * statistics, so the replay declines too however long it would take there.
 */
public final class RecordingScanStatsSources implements ScanStatsSources {
    private final ScanStatsSources delegate;
    private final ExternalScanStatsRecord record;

    public RecordingScanStatsSources(ScanStatsSources delegate, ScanStatsRequest request) {
        this.delegate = delegate;
        this.record = ExternalScanStatsRecord.forRequest(request);
    }

    public ExternalScanStatsRecord record() {
        return record;
    }

    @Override
    public Statistics analyzed(ScanStatsRequest request) {
        Statistics statistics = delegate.analyzed(request);
        record.analyzed = ExternalScanStatsRecord.StatisticsDump.from(statistics);
        return statistics;
    }

    @Override
    public Map<ColumnRefOperator, Long> analyzedAtMillis(ScanStatsRequest request) {
        Map<ColumnRefOperator, Long> times = delegate.analyzedAtMillis(request);
        if (times != null) {
            Map<String, Long> byName = new LinkedHashMap<>();
            times.forEach((ref, millis) -> byName.put(ref.getName(), millis));
            record.analyzedAtMillis = byName;
        }
        return times;
    }

    @Override
    public Statistics connectorMetadata(ScanStatsRequest request) {
        Statistics statistics = delegate.connectorMetadata(request);
        record.connectorMetadata = ExternalScanStatsRecord.StatisticsDump.from(statistics);
        return statistics;
    }

    @Override
    public ScanStatsPlan fileMetadata(ScanStatsRequest request) {
        ScanStatsPlan plan = delegate.fileMetadata(request);
        if (plan == null) {
            return null;
        }
        record.filePlanApplied = ExternalScanStatsRecord.render(plan.appliedConjuncts());
        return new ScanStatsPlan(plan.cacheKey(), plan.work(), plan.appliedConjuncts(),
                plan.interpolableConjuncts(), plan.collector(), collected -> {
                    Statistics view = plan.requestView().apply(collected);
                    if (view != null) {
                        record.fileMetadata = ExternalScanStatsRecord.StatisticsDump.from(view);
                    }
                    return view;
                });
    }

    @Override
    public Statistics metadataCount(ScanStatsRequest request) {
        Statistics statistics = delegate.metadataCount(request);
        record.metadataCount = ExternalScanStatsRecord.StatisticsDump.from(statistics);
        return statistics;
    }

    @Override
    public long fileSourceBudgetMs(ScanStatsRequest request) {
        long budget = delegate.fileSourceBudgetMs(request);
        record.fileSourceBudgetMs = budget;
        return budget;
    }

    @Override
    public Map<String, Pair<Double, Double>> partitionSourceColumnRanges(ScanStatsRequest request) {
        try {
            Map<String, Pair<Double, Double>> ranges = delegate.partitionSourceColumnRanges(request);
            record.partitionRanges = ExternalScanStatsRecord.fromRanges(ranges);
            return ranges;
        } catch (RuntimeException e) {
            record.partitionRangesFailed = true;
            throw e;
        }
    }

    @Override
    public PartitionRowsEstimate analyzedPartitionRows(ScanStatsRequest request, Statistics analyzed,
                                                       Supplier<Map<String, Pair<Double, Double>>> ranges) {
        PartitionRowsEstimate estimate = delegate.analyzedPartitionRows(request, analyzed, ranges);
        record.partitionRows = ExternalScanStatsRecord.PartitionRowsDump.from(estimate);
        return estimate;
    }
}
