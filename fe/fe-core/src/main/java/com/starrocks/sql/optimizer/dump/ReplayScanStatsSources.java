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

import com.starrocks.catalog.Table;
import com.starrocks.common.Pair;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.optimizer.statistics.scan.PartitionRowsEstimate;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsPlan;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsRequest;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsSources;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsWork;
import org.apache.commons.collections4.map.CaseInsensitiveMap;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Answers the statistics sources of an external table scan from the {@link ExternalScanStatsRecord}s of a query
 * dump, so a replay plans each scan from what the cluster's sources answered while the scan statistics policy runs
 * for real. A scan the dump has no record for (an older dump, another predicate after a plan change) is answered by
 * the delegate, as before records existed.
 */
public final class ReplayScanStatsSources implements ScanStatsSources {
    private static final Logger LOG = LogManager.getLogger(ReplayScanStatsSources.class);
    private static final ScanStatsWork NO_WORK = new ScanStatsWork(0, 0, false);

    private final ScanStatsSources delegate;
    // db.table (case-insensitive) -> the records of its scans
    private final Map<String, List<ExternalScanStatsRecord>> records;

    public ReplayScanStatsSources(ScanStatsSources delegate, Map<String, List<ExternalScanStatsRecord>> records) {
        this.delegate = delegate;
        this.records = new CaseInsensitiveMap<>(records);
    }

    public static String tableKey(Table table) {
        return table.getCatalogDBName() + "." + table.getName();
    }

    private Replayed find(ScanStatsRequest request) {
        List<ExternalScanStatsRecord> tableRecords = records.get(tableKey(request.table()));
        if (tableRecords == null) {
            return null;
        }
        String key = ExternalScanStatsRecord.scanKey(request);
        for (ExternalScanStatsRecord record : tableRecords) {
            if (record.scanKey().equals(key)) {
                try {
                    return new Replayed(record, request);
                } catch (RuntimeException e) {
                    LOG.warn("query dump scan statistics of {} do not map onto the replayed scan: {}",
                            tableKey(request.table()), e.getMessage());
                    return null;
                }
            }
        }
        return null;
    }

    @Override
    public Statistics analyzed(ScanStatsRequest request) {
        Replayed replayed = find(request);
        return replayed == null ? delegate.analyzed(request) : replayed.analyzed;
    }

    @Override
    public Map<ColumnRefOperator, Long> analyzedAtMillis(ScanStatsRequest request) {
        Replayed replayed = find(request);
        return replayed == null ? delegate.analyzedAtMillis(request) : replayed.analyzedAtMillis;
    }

    @Override
    public Statistics connectorMetadata(ScanStatsRequest request) {
        Replayed replayed = find(request);
        return replayed == null ? delegate.connectorMetadata(request) : replayed.connectorMetadata;
    }

    @Override
    public ScanStatsPlan fileMetadata(ScanStatsRequest request) {
        Replayed replayed = find(request);
        if (replayed == null) {
            return delegate.fileMetadata(request);
        }
        if (replayed.fileMetadata == null) {
            return null;
        }
        Statistics collected = replayed.fileMetadata;
        return new ScanStatsPlan(null, NO_WORK, replayed.filePlanApplied, List.of(),
                (deadline, interpolate) -> collected, Function.identity());
    }

    @Override
    public Statistics metadataCount(ScanStatsRequest request) {
        Replayed replayed = find(request);
        return replayed == null ? delegate.metadataCount(request) : replayed.metadataCount;
    }

    // The collection that answered on the cluster answers here with no limit (replay time is not the cluster's);
    // one that declined, or did not run, is left off or declines again for want of statistics.
    @Override
    public long fileSourceBudgetMs(ScanStatsRequest request) {
        Replayed replayed = find(request);
        if (replayed == null) {
            return delegate.fileSourceBudgetMs(request);
        }
        if (replayed.fileMetadata != null) {
            return -1;
        }
        return replayed.record.fileSourceBudgetMs == null ? 0 : replayed.record.fileSourceBudgetMs;
    }

    @Override
    public Map<String, Pair<Double, Double>> partitionSourceColumnRanges(ScanStatsRequest request) {
        Replayed replayed = find(request);
        if (replayed == null) {
            return delegate.partitionSourceColumnRanges(request);
        }
        if (Boolean.TRUE.equals(replayed.record.partitionRangesFailed)) {
            throw new IllegalStateException("reading the partition ranges failed when the dump was taken");
        }
        return ExternalScanStatsRecord.toRanges(replayed.record.partitionRanges);
    }

    @Override
    public PartitionRowsEstimate analyzedPartitionRows(ScanStatsRequest request, Statistics analyzed,
                                                       Supplier<Map<String, Pair<Double, Double>>> ranges) {
        Replayed replayed = find(request);
        return replayed == null ? delegate.analyzedPartitionRows(request, analyzed, ranges) : replayed.partitionRows;
    }

    /** A record mapped onto the replayed request; mapping fails as a whole when one reference is missing. */
    private static final class Replayed {
        private final ExternalScanStatsRecord record;
        private final Statistics analyzed;
        private final Map<ColumnRefOperator, Long> analyzedAtMillis;
        private final Statistics connectorMetadata;
        private final Statistics metadataCount;
        private final Statistics fileMetadata;
        private final List<ScalarOperator> filePlanApplied;
        private final PartitionRowsEstimate partitionRows;

        private Replayed(ExternalScanStatsRecord record, ScanStatsRequest request) {
            ExternalScanStatsRecord.RequestView view = new ExternalScanStatsRecord.RequestView(request);
            this.record = record;
            this.analyzed = record.analyzed == null ? null : record.analyzed.toStatistics(view);
            Map<ColumnRefOperator, Long> times = new HashMap<>();
            if (record.analyzedAtMillis != null) {
                record.analyzedAtMillis.forEach((name, millis) -> {
                    ColumnRefOperator ref = view.column(name);
                    if (ref != null) {
                        times.put(ref, millis);
                    }
                });
            }
            this.analyzedAtMillis = times;
            this.connectorMetadata = record.connectorMetadata == null ? null
                    : record.connectorMetadata.toStatistics(view);
            this.metadataCount = record.metadataCount == null ? null : record.metadataCount.toStatistics(view);
            this.fileMetadata = record.fileMetadata == null ? null : record.fileMetadata.toStatistics(view);
            this.filePlanApplied = view.conjuncts(record.filePlanApplied);
            this.partitionRows = record.partitionRows == null ? null : record.partitionRows.toEstimate(view);
        }
    }
}
