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

import com.google.common.collect.Maps;
import com.starrocks.catalog.Column;
import com.starrocks.common.Pair;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.statistics.Bucket;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.Histogram;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.optimizer.statistics.StatisticsEstimateUtils;
import com.starrocks.statistic.StatisticUtils;
import com.starrocks.type.Type;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

/**
 * How statistics from different sources are merged for a scan. Each rule says which source answers which quantity;
 * every policy uses these instead of merging on its own, so a rule is written once for all table formats.
 */
public final class ScanStatsCombiner {
    private ScanStatsCombiner() {
    }

    /**
     * Row count, bounds and NDV from table metadata, histograms from ANALYZE, their counts scaled to the metadata row
     * count.
     */
    public static Statistics withAnalyzedHistograms(Statistics metadata, Statistics analyzed) {
        Map<ColumnRefOperator, ColumnStatistic> analyzedColumns = analyzed.getColumnStatistics();
        Map<ColumnRefOperator, ColumnStatistic> combined = Maps.newHashMap();
        double rows = metadata.getOutputRowCount();
        metadata.getColumnStatistics().forEach((column, statistic) -> {
            if (analyzedColumns.containsKey(column)) {
                combined.put(column, ColumnStatistic.buildFrom(statistic)
                        .setHistogram(histogramForRows(analyzedColumns.get(column).getHistogram(), rows,
                                statistic.isUnknown() ? 0 : statistic.getNullsFraction())).build());
            } else {
                combined.put(column, statistic);
            }
        });
        return Statistics.builder().addColumnStatistics(combined)
                .setOutputRowCount(metadata.getOutputRowCount())
                .setStatsSource(Statistics.StatsSource.TABLE_METADATA_WITH_ANALYZE)
                .setAppliedConjuncts(metadata.getAppliedConjuncts())
                .setEstimatedConjuncts(metadata.getEstimatedConjuncts()).build();
    }

    /**
     * Statistics of the table version's metadata (row count, and bounds when the format reports them for the scanned
     * files) with the value distribution ANALYZE measured:
     * <ul>
     *   <li>row count and applied conjuncts: metadata, which describes the version read and the scan predicate;</li>
     *   <li>bounds: metadata when it reports both ends; otherwise ANALYZE min/max widened to the range the version's
     *       partitions cover (data written after ANALYZE);</li>
     *   <li>null fraction and average size: ANALYZE (a format reports null counts only for files that keep them);</li>
     *   <li>NDV: whichever of ANALYZE's and the one the metadata read for the version scanned (a Puffin sketch, the
     *       identity partition values of the counted files) was computed later; ANALYZE's when either time is not
     *       known. The identity count, exact for the scan, always wins. Capped at the row count;</li>
     *   <li>histogram: ANALYZE, its counts scaled to the metadata row count. When metadata bounds narrow ANALYZE's
     *       (the scan keeps fewer files) the histogram is clipped to them; when the bounds widen it (data outside the
     *       range ANALYZE saw) it is dropped, since it does not describe those rows.</li>
     * </ul>
     * A column without ANALYZE statistics keeps its metadata statistics.
     */
    public static Statistics metadataWithAnalyzedDistribution(Statistics metadata, Statistics analyzed,
                                                              Map<ColumnRefOperator, Column> columns,
                                                              Map<String, Pair<Double, Double>> ranges) {
        return metadataWithAnalyzedDistribution(metadata, analyzed, columns, ranges, Map.of());
    }

    /**
     * {@link #metadataWithAnalyzedDistribution(Statistics, Statistics, Map, Map)}, with when the ANALYZE statistics
     * of each column were collected (epoch millis; a column left out has no known time).
     */
    public static Statistics metadataWithAnalyzedDistribution(Statistics metadata, Statistics analyzed,
                                                              Map<ColumnRefOperator, Column> columns,
                                                              Map<String, Pair<Double, Double>> ranges,
                                                              Map<ColumnRefOperator, Long> analyzedAtMillis) {
        double rows = metadata.getOutputRowCount();
        Statistics.Builder builder = Statistics.buildFrom(metadata);
        for (Map.Entry<ColumnRefOperator, ColumnStatistic> entry : metadata.getColumnStatistics().entrySet()) {
            ColumnStatistic fromMetadata = entry.getValue();
            ColumnStatistic fromAnalyze = analyzed.getColumnStatistics().get(entry.getKey());
            if (fromAnalyze == null || fromAnalyze.isUnknown()) {
                continue;
            }
            double min = fromAnalyze.getMinValue();
            double max = fromAnalyze.getMaxValue();
            if (fromMetadata.isUnknown() || Double.isInfinite(fromMetadata.getMinValue())
                    || Double.isInfinite(fromMetadata.getMaxValue())) {
                Column column = columns.get(entry.getKey());
                Pair<Double, Double> range = column == null ? null
                        : ranges.get(column.getName().toLowerCase(Locale.ROOT));
                if (range != null) {
                    min = Math.min(min, range.first);
                    max = Math.max(max, range.second);
                }
            } else {
                min = fromMetadata.getMinValue();
                max = fromMetadata.getMaxValue();
            }
            // the histogram describes ANALYZE's value range: clip it to narrowed bounds, drop it for widened ones
            Histogram histogram = fromAnalyze.getHistogram();
            if (histogram != null && (min != fromAnalyze.getMinValue() || max != fromAnalyze.getMaxValue())) {
                Type type = entry.getKey().getType();
                // a histogram places date and time values on whole seconds, file bounds may keep fractions of one:
                // compare on the seconds the bounds lie in
                double clipMin = type.isDateType() ? Math.floor(min) : min;
                double clipMax = type.isDateType() ? Math.floor(max) : max;
                histogram = clipMin >= fromAnalyze.getMinValue() && clipMax <= fromAnalyze.getMaxValue()
                        ? clipHistogram(histogram, clipMin, clipMax, type) : null;
            }
            ColumnStatistic.Builder merged = ColumnStatistic.buildFrom(fromAnalyze).setMinValue(min).setMaxValue(max)
                    .setHistogram(histogram == null ? null
                            : scaleHistogram(histogram, rows * (1 - fromAnalyze.getNullsFraction())));
            Statistics.VersionNdv versionNdv = metadata.getVersionDistinctValues().get(entry.getKey());
            double ndv = isNewer(versionNdv, analyzedAtMillis.get(entry.getKey())) ? versionNdv.ndv()
                    : fromAnalyze.getDistinctValuesCount();
            merged.setDistinctValuesCount(Math.max(1, Math.min(ndv, rows)));
            builder.addColumnStatistic(entry.getKey(), merged.build());
        }
        return builder.setStatsSource(Statistics.StatsSource.TABLE_METADATA_WITH_ANALYZE).build();
    }

    /**
     * The metadata statistics with the NDVs read for the version scanned (identity partition values, Puffin NDVs) set
     * on their columns, for metadata planned without ANALYZE statistics. The other estimates of such a column stay
     * unknown: no value range, no nulls, the width of its type.
     */
    public static Statistics withVersionDistinctValues(Statistics metadata) {
        if (metadata.getVersionDistinctValues().isEmpty()) {
            return metadata;
        }
        double rows = metadata.getOutputRowCount();
        Statistics.Builder builder = Statistics.buildFrom(metadata);
        Map<ColumnRefOperator, Statistics.VersionNdv> versionNdvs = metadata.getVersionDistinctValues();
        for (Map.Entry<ColumnRefOperator, Statistics.VersionNdv> entry : versionNdvs.entrySet()) {
            ColumnStatistic column = metadata.getColumnStatistics().get(entry.getKey());
            if (column == null || !column.isUnknown()) {
                continue;
            }
            builder.addColumnStatistic(entry.getKey(), ColumnStatistic.buildFrom(column)
                    .setAverageRowSize(entry.getKey().getType().getTypeSize())
                    .setDistinctValuesCount(Math.max(1, Math.min(entry.getValue().ndv(), rows)))
                    .setType(ColumnStatistic.StatisticType.ESTIMATE).build());
        }
        return builder.build();
    }

    // Whether the NDV read for the version scanned was computed after ANALYZE collected its statistics.
    private static boolean isNewer(Statistics.VersionNdv versionNdv, Long analyzedAtMillis) {
        return versionNdv != null && (versionNdv.computedAtMillis() == Statistics.VersionNdv.EXACT
                || analyzedAtMillis != null && versionNdv.computedAtMillis() > analyzedAtMillis);
    }

    /**
     * The statistics with every column histogram's counts scaled to the statistics row count; unchanged when the row
     * count is unknown.
     */
    public static Statistics withHistogramsScaledToRowCount(Statistics statistics) {
        double rows = statistics.getOutputRowCount();
        if (!Double.isFinite(rows) || rows <= 0) {
            return statistics;
        }
        Statistics.Builder builder = null;
        for (Map.Entry<ColumnRefOperator, ColumnStatistic> entry : statistics.getColumnStatistics().entrySet()) {
            ColumnStatistic column = entry.getValue();
            if (column.getHistogram() == null) {
                continue;
            }
            if (builder == null) {
                builder = Statistics.buildFrom(statistics);
            }
            double nullsFraction = column.isUnknown() ? 0 : column.getNullsFraction();
            builder.addColumnStatistic(entry.getKey(), ColumnStatistic.buildFrom(column)
                    .setHistogram(histogramForRows(column.getHistogram(), rows, nullsFraction)).build());
        }
        return builder == null ? statistics : builder.build();
    }

    /**
     * The histogram with its counts scaled to the non-null rows of {@code rows}: the stored counts are those of the rows
     * the collection read, which under a scan cap are a part of the table. Unchanged when it cannot be scaled.
     */
    public static Histogram histogramForRows(Histogram histogram, double rows, double nullsFraction) {
        if (histogram == null || !Double.isFinite(rows) || rows <= 0) {
            return histogram;
        }
        Histogram scaled = scaleHistogram(histogram, rows * (1 - nullsFraction));
        return scaled == null ? histogram : scaled;
    }

    /**
     * The part of the histogram inside [{@code min}, {@code max}]: a bucket keeps the share of its rows its overlap with
     * the range covers (its upper repeats only when the upper value is in range), a most common value is kept when it
     * lies in the range or cannot be placed. Null when nothing is left, or when only most common values are left of a
     * range that keeps other values.
     */
    static Histogram clipHistogram(Histogram histogram, double min, double max, Type type) {
        boolean discrete = type.isFixedPointType();
        List<Bucket> buckets = new ArrayList<>();
        long previous = 0;
        long cumulative = 0;
        // a bucket the range overlaps whose kept share rounded to no rows
        boolean lostRows = false;
        for (Bucket bucket : histogram.getBuckets()) {
            long bucketRows = bucket.getCount() - previous;
            previous = bucket.getCount();
            double lower = Math.max(bucket.getLower(), min);
            double upper = Math.min(bucket.getUpper(), max);
            if (lower > upper) {
                continue;
            }
            boolean keepsUpper = bucket.getUpper() <= max;
            // the share of the values below the bucket's upper value the range keeps: integer positions for an
            // integer column (so a one-value range keeps that value's rows), the overlap of the ranges otherwise
            double share;
            if (discrete) {
                double positions = bucket.getUpper() - bucket.getLower();
                double kept = Math.min(bucket.getUpper() - 1, upper) - Math.ceil(lower) + 1;
                share = positions <= 0 ? 1 : Math.max(0, Math.min(1, kept / positions));
            } else {
                double width = bucket.getUpper() - bucket.getLower();
                share = width <= 0 ? 1 : Math.min(1, (upper - lower) / width);
            }
            long interior = Math.round(Math.max(0, bucketRows - bucket.getUpperRepeats()) * share);
            long rows = interior + (keepsUpper ? bucket.getUpperRepeats() : 0);
            if (rows <= 0) {
                lostRows |= share > 0 && bucketRows > bucket.getUpperRepeats();
                continue;
            }
            cumulative += rows;
            Long distinct = null;
            if (bucket.getDistinctCount().isPresent()) {
                distinct = Math.max(1, Math.min(rows, Math.round(Math.max(0, bucket.getDistinctCount().get() - 1) * share)
                        + (keepsUpper ? 1 : 0)));
            }
            long repeats;
            if (keepsUpper) {
                repeats = bucket.getUpperRepeats();
            } else {
                // the new upper value takes its share of the kept rows: an equality on it reads the upper repeats
                double values = distinct != null ? distinct
                        : discrete ? Math.max(1, Math.floor(upper) - Math.ceil(lower) + 1) : 0;
                repeats = values <= 0 ? 0 : Math.min(rows, Math.max(1, Math.round(rows / values)));
            }
            buckets.add(distinct != null ? new Bucket(lower, upper, cumulative, repeats, distinct)
                    : new Bucket(lower, upper, cumulative, repeats));
        }
        Map<String, Long> mcv = new HashMap<>();
        histogram.getMCV().forEach((value, count) -> {
            Optional<Double> position = StatisticUtils.convertStatisticsToDouble(type, value);
            if (position.isEmpty() || (position.get() >= min && position.get() <= max)) {
                mcv.put(value, count);
            }
        });
        // Only most common values left although the range keeps values between them: scaled, they would take every
        // row of the scan, and a value outside them would get none. Without the histogram NDV estimates both.
        if (buckets.isEmpty() && (mcv.isEmpty() || lostRows)) {
            return null;
        }
        return new Histogram(buckets, mcv);
    }

    /**
     * A copy of the histogram whose counts add up to {@code nonNullRows} instead of the rows ANALYZE saw, keeping each
     * bucket's and value's share; null when it cannot be scaled.
     */
    static Histogram scaleHistogram(Histogram histogram, double nonNullRows) {
        double factor = nonNullRows / histogram.getTotalRows();
        if (!Double.isFinite(factor) || factor <= 0) {
            return null;
        }
        List<Bucket> buckets = new ArrayList<>(histogram.getBuckets().size());
        long previousScaled = 0;
        for (Bucket bucket : histogram.getBuckets()) {
            // counts are cumulative: keep them increasing, and the upper repeats within the bucket's own rows
            long scaled = Math.max(previousScaled, Math.round(bucket.getCount() * factor));
            long bucketRows = scaled - previousScaled;
            long repeats = Math.min(bucketRows, Math.round(bucket.getUpperRepeats() * factor));
            buckets.add(bucket.getDistinctCount().isPresent()
                    ? new Bucket(bucket.getLower(), bucket.getUpper(), scaled, repeats,
                            Math.min(bucket.getDistinctCount().get(), Math.max(1, bucketRows)))
                    : new Bucket(bucket.getLower(), bucket.getUpper(), scaled, repeats));
            previousScaled = scaled;
        }
        Map<String, Long> mcv = new HashMap<>();
        histogram.getMCV().forEach((value, count) -> mcv.put(value, Math.max(1, Math.round(count * factor))));
        return new Histogram(buckets, mcv);
    }

    /**
     * ANALYZE min/max are a snapshot of the last collection: partitions ingested since then lie outside them, and a
     * predicate selecting only those would be estimated at 0 rows. Widen each partition source column to the range
     * the table version's partitions cover, as table metadata reports it. Only widens: a range never narrows ANALYZE
     * min/max, and a column without ANALYZE statistics is left alone. Row count and NDV stay the ANALYZE values.
     */
    public static Statistics widenColumnRanges(Statistics statistics, Map<ColumnRefOperator, Column> columns,
                                               Map<String, Pair<Double, Double>> ranges) {
        if (ranges.isEmpty()) {
            return statistics;
        }
        Statistics.Builder builder = null;
        for (Map.Entry<ColumnRefOperator, ColumnStatistic> entry : statistics.getColumnStatistics().entrySet()) {
            ColumnStatistic stat = entry.getValue();
            Column column = columns.get(entry.getKey());
            if (stat.isUnknown() || column == null) {
                continue;
            }
            Pair<Double, Double> range = ranges.get(column.getName().toLowerCase(Locale.ROOT));
            if (range == null) {
                continue;
            }
            double min = Math.min(stat.getMinValue(), range.first);
            double max = Math.max(stat.getMaxValue(), range.second);
            if (min == stat.getMinValue() && max == stat.getMaxValue()) {
                continue;
            }
            if (builder == null) {
                builder = Statistics.buildFrom(statistics);
            }
            builder.addColumnStatistic(entry.getKey(),
                    ColumnStatistic.buildFrom(stat).setMinValue(min).setMaxValue(max).build());
        }
        return builder == null ? statistics : builder.build();
    }

    /**
     * The whole-table ANALYZE statistics with the scan row count taken from the per-partition ANALYZE rows
     * ({@link Statistics.StatsSource#ANALYZE_PARTITIONS}) and the conjuncts they applied: the other columns then hold
     * no more distinct values than the rows the scan keeps, as estimating those conjuncts would have made them.
     */
    public static Statistics withAnalyzedPartitionRows(Statistics analyzed, PartitionRowsEstimate estimate) {
        Statistics refined = Statistics.buildFrom(analyzed).setOutputRowCount(estimate.rows())
                .setStatsSource(Statistics.StatsSource.ANALYZE_PARTITIONS)
                .setAppliedConjuncts(estimate.appliedConjuncts()).setEstimatedConjuncts(List.of()).build();
        return StatisticsEstimateUtils.adjustStatisticsByRowCount(refined, estimate.rows());
    }
}
