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

import com.google.gson.annotations.SerializedName;
import com.starrocks.common.Pair;
import com.starrocks.connector.statistics.TableChangesSince;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.ColumnStatisticDump;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.optimizer.statistics.scan.DeclineReason;
import com.starrocks.sql.optimizer.statistics.scan.PartitionRowsEstimate;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsReportKey;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsRequest;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * What the statistics sources of one external table scan answered when a query dump was taken
 * ({@link com.starrocks.sql.optimizer.statistics.scan.ScanStatsSources}), so a replay can feed the same answers to
 * the scan statistics policy and plan the scan as the cluster did, without the table's metadata.
 * <p>
 * A scan is identified by its predicate (columns rendered by name, see {@link ScanStatsReportKey}), its columns and
 * its limit, so two scans of one table that filter differently (a self-join) keep their own answers. Column
 * references and conjuncts are recorded by name and by rendering, and mapped back onto the replayed request; a field
 * left null means the source was not asked (or answered null), and the replay answers null for it too.
 */
public final class ExternalScanStatsRecord {
    @SerializedName("predicate")
    public String predicate;
    @SerializedName("columns")
    public List<String> columns;
    @SerializedName("limit")
    public long limit;

    @SerializedName("analyzed")
    public StatisticsDump analyzed;
    @SerializedName("analyzed_at")
    public Map<String, Long> analyzedAtMillis;
    @SerializedName("connector_metadata")
    public StatisticsDump connectorMetadata;
    @SerializedName("metadata_count")
    public StatisticsDump metadataCount;
    @SerializedName("file_budget_ms")
    public Long fileSourceBudgetMs;
    // the conjuncts the file-level plan reported it would apply, before collecting; null when it reported none
    @SerializedName("file_plan_applied")
    public List<String> filePlanApplied;
    // the file-level statistics the policy got from the collection (after its budget and deadline); null when the
    // collection declined or did not run
    @SerializedName("file_metadata")
    public StatisticsDump fileMetadata;
    @SerializedName("partition_ranges")
    public Map<String, List<String>> partitionRanges;
    // true when reading the partition ranges failed (the source threw)
    @SerializedName("partition_ranges_failed")
    public Boolean partitionRangesFailed;
    @SerializedName("partition_rows")
    public PartitionRowsDump partitionRows;

    /** The identity of a scan: what the record is matched on. */
    public static String scanKey(ScanStatsRequest request) {
        return scanKey(ScanStatsReportKey.print(request.predicate()), columnNames(request), request.limit());
    }

    public String scanKey() {
        return scanKey(predicate, columns, limit);
    }

    private static String scanKey(String predicate, List<String> columns, long limit) {
        return predicate + "|" + String.join(",", columns) + "|" + limit;
    }

    static List<String> columnNames(ScanStatsRequest request) {
        Set<String> names = new TreeSet<>();
        request.columns().keySet().forEach(ref -> names.add(ref.getName().toLowerCase(Locale.ROOT)));
        return new ArrayList<>(names);
    }

    static ExternalScanStatsRecord forRequest(ScanStatsRequest request) {
        ExternalScanStatsRecord record = new ExternalScanStatsRecord();
        record.predicate = ScanStatsReportKey.print(request.predicate());
        record.columns = columnNames(request);
        record.limit = request.limit();
        return record;
    }

    static List<String> render(List<ScalarOperator> conjuncts) {
        return conjuncts == null ? null : conjuncts.stream().map(ScanStatsReportKey::print).toList();
    }

    static Map<String, List<String>> fromRanges(Map<String, Pair<Double, Double>> ranges) {
        if (ranges == null) {
            return null;
        }
        Map<String, List<String>> out = new LinkedHashMap<>();
        ranges.forEach((column, range) -> out.put(column,
                List.of(Double.toString(range.first), Double.toString(range.second))));
        return out;
    }

    static Map<String, Pair<Double, Double>> toRanges(Map<String, List<String>> ranges) {
        if (ranges == null) {
            return Map.of();
        }
        Map<String, Pair<Double, Double>> out = new HashMap<>();
        ranges.forEach((column, range) -> out.put(column,
                Pair.create(Double.parseDouble(range.get(0)), Double.parseDouble(range.get(1)))));
        return out;
    }

    /**
     * The objects a replayed request refers to: its column references by name and its conjuncts by rendering. A
     * recorded name or rendering the request does not have makes the record not apply to it.
     */
    static final class RequestView {
        private final Map<String, ColumnRefOperator> columns = new HashMap<>();
        private final Map<String, ScalarOperator> conjuncts = new HashMap<>();

        RequestView(ScanStatsRequest request) {
            request.columns().keySet().forEach(ref -> columns.putIfAbsent(ref.getName().toLowerCase(Locale.ROOT), ref));
            if (request.predicate() != null) {
                Utils.extractConjuncts(request.predicate())
                        .forEach(conjunct -> conjuncts.putIfAbsent(ScanStatsReportKey.print(conjunct), conjunct));
            }
        }

        ColumnRefOperator column(String name) {
            return columns.get(name.toLowerCase(Locale.ROOT));
        }

        /** The request's conjuncts rendered as {@code rendered}; null when one of them is not there. */
        List<ScalarOperator> conjuncts(List<String> rendered) {
            if (rendered == null) {
                return null;
            }
            List<ScalarOperator> mapped = new ArrayList<>(rendered.size());
            for (String key : rendered) {
                ScalarOperator conjunct = conjuncts.get(key);
                if (conjunct == null) {
                    throw new IllegalStateException("recorded conjunct not in the replayed scan: " + key);
                }
                mapped.add(conjunct);
            }
            return mapped;
        }
    }

    /** The serialization form of the {@link Statistics} a source answered for the scan. */
    public static final class StatisticsDump {
        @SerializedName("row_count")
        public String rowCount;
        @SerializedName("source")
        public String statsSource;
        @SerializedName("granularity")
        public String granularity;
        @SerializedName("may_inaccurate")
        public boolean tableRowCountMayInaccurate;
        // null when the source did not report its applied conjuncts, as Statistics#getAppliedConjuncts
        @SerializedName("applied")
        public List<String> applied;
        @SerializedName("estimated")
        public List<String> estimated;
        @SerializedName("columns")
        public Map<String, ColumnStatisticDump> columns;
        // column -> [ndv, computed at millis]
        @SerializedName("version_ndv")
        public Map<String, List<String>> versionNdv;

        static StatisticsDump from(Statistics statistics) {
            if (statistics == null) {
                return null;
            }
            StatisticsDump dump = new StatisticsDump();
            dump.rowCount = Double.toString(statistics.getOutputRowCount());
            dump.statsSource = statistics.getStatsSource() == null ? null : statistics.getStatsSource().name();
            dump.granularity = statistics.getRowCountGranularity() == null ? null
                    : statistics.getRowCountGranularity().name();
            dump.tableRowCountMayInaccurate = statistics.isTableRowCountMayInaccurate();
            dump.applied = statistics.hasReportedAppliedConjuncts() ? render(statistics.getAppliedConjuncts()) : null;
            dump.estimated = statistics.getEstimatedConjuncts().isEmpty() ? null
                    : render(statistics.getEstimatedConjuncts());
            dump.columns = new LinkedHashMap<>();
            statistics.getColumnStatistics().forEach((ref, statistic) ->
                    dump.columns.put(ref.getName(), ColumnStatisticDump.from(statistic)));
            if (!statistics.getVersionDistinctValues().isEmpty()) {
                dump.versionNdv = new LinkedHashMap<>();
                statistics.getVersionDistinctValues().forEach((ref, ndv) -> dump.versionNdv.put(ref.getName(),
                        List.of(Double.toString(ndv.ndv()), Long.toString(ndv.computedAtMillis()))));
            }
            return dump;
        }

        Statistics toStatistics(RequestView view) {
            Statistics.Builder builder = Statistics.builder()
                    .setOutputRowCount(Double.parseDouble(rowCount))
                    .setTableRowCountMayInaccurate(tableRowCountMayInaccurate);
            if (statsSource != null) {
                builder.setStatsSource(Statistics.StatsSource.valueOf(statsSource));
            }
            if (granularity != null) {
                builder.setRowCountGranularity(Statistics.RowCountGranularity.valueOf(granularity));
            }
            if (applied != null) {
                builder.setAppliedConjuncts(view.conjuncts(applied));
            }
            if (estimated != null) {
                builder.setEstimatedConjuncts(view.conjuncts(estimated));
            }
            if (columns != null) {
                columns.forEach((name, statistic) -> {
                    ColumnRefOperator ref = view.column(name);
                    if (ref != null) {
                        builder.addColumnStatistic(ref, statistic.toColumnStatistic());
                    }
                });
            }
            if (versionNdv != null) {
                Map<ColumnRefOperator, Statistics.VersionNdv> ndvs = new HashMap<>();
                versionNdv.forEach((name, value) -> {
                    ColumnRefOperator ref = view.column(name);
                    if (ref != null) {
                        ndvs.put(ref, new Statistics.VersionNdv(Double.parseDouble(value.get(0)),
                                Long.parseLong(value.get(1))));
                    }
                });
                builder.setVersionDistinctValues(ndvs);
            }
            return builder.build();
        }
    }

    /** The serialization form of a {@link PartitionRowsEstimate}, before {@code CollectedFreshnessRule} applies. */
    public static final class PartitionRowsDump {
        @SerializedName("rows")
        public String rows;
        @SerializedName("applied")
        public List<String> applied;
        @SerializedName("covered")
        public List<String> coveredPartitionColumns;
        @SerializedName("rows_estimated")
        public boolean rowsEstimated;
        // TableChangesSince#toString: UNKNOWN, UNCHANGED or APPENDED(n)
        @SerializedName("changes")
        public String changes;
        @SerializedName("reaches_unanalyzed")
        public boolean reachesUnanalyzed;
        @SerializedName("several_partition_columns")
        public boolean severalPartitionColumns;
        @SerializedName("declined")
        public String declinedReason;

        static PartitionRowsDump from(PartitionRowsEstimate estimate) {
            if (estimate == null) {
                return null;
            }
            PartitionRowsDump dump = new PartitionRowsDump();
            dump.rows = Double.toString(estimate.rows());
            dump.applied = render(estimate.appliedConjuncts());
            dump.coveredPartitionColumns = new ArrayList<>(new TreeSet<>(estimate.coveredPartitionColumns()));
            dump.rowsEstimated = estimate.rowsEstimated();
            if (estimate.freshness() != null) {
                dump.changes = estimate.freshness().changes() == null ? null
                        : estimate.freshness().changes().toString();
                dump.reachesUnanalyzed = estimate.freshness().reachesUnanalyzed();
                dump.severalPartitionColumns = estimate.freshness().severalPartitionColumns();
            }
            dump.declinedReason = estimate.declinedReason() == null ? null : estimate.declinedReason().name();
            return dump;
        }

        PartitionRowsEstimate toEstimate(RequestView view) {
            if (declinedReason != null) {
                return PartitionRowsEstimate.declined(DeclineReason.valueOf(declinedReason));
            }
            PartitionRowsEstimate.AnalyzedPartitionFreshness freshness =
                    new PartitionRowsEstimate.AnalyzedPartitionFreshness(parseChanges(changes), reachesUnanalyzed,
                            severalPartitionColumns);
            return new PartitionRowsEstimate(Double.parseDouble(rows),
                    applied == null ? List.of() : view.conjuncts(applied),
                    coveredPartitionColumns == null ? Set.of() : Set.copyOf(coveredPartitionColumns),
                    rowsEstimated, freshness);
        }

        private static TableChangesSince parseChanges(String changes) {
            if (changes == null || changes.equals("UNCHANGED")) {
                return TableChangesSince.UNCHANGED;
            }
            if (changes.startsWith("APPENDED(") && changes.endsWith(")")) {
                return TableChangesSince.appended(Long.parseLong(changes.substring(9, changes.length() - 1)));
            }
            return TableChangesSince.UNKNOWN;
        }
    }
}
