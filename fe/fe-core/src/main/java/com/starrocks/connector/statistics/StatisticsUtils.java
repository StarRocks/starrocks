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

package com.starrocks.connector.statistics;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.starrocks.catalog.Catalog;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.connector.ConnectorType;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.statistic.ColumnStatsMeta;
import com.starrocks.statistic.ExternalBasicStatsMeta;
import com.starrocks.statistic.StatsConstants;
import com.starrocks.type.ScalarType;
import com.starrocks.type.Type;
import io.trino.hive.$internal.org.apache.commons.lang3.tuple.ImmutableTriple;
import io.trino.hive.$internal.org.apache.commons.lang3.tuple.Triple;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

public class StatisticsUtils {

    // Nominal relative error of the backend's HLL sketch: 1.04/sqrt(2^14 registers), about 0.8% (see
    // be/src/types/constexpr.h). U and S are two separate estimates over related sets, so anything
    // within a couple of sigma of a boundary is treated as sitting on it.
    private static final double HLL_RELATIVE_ERROR_BAND = 0.02;

    private static final Logger LOG = LogManager.getLogger(StatisticsUtils.class);

    // Marks the identifier part of a table UUID built by buildEncodedTableUUID. '~' never starts an identifier
    // of the other formats (create time, Iceberg UUID).
    private static final String ENCODED_TABLE_UUID_PREFIX = "~enc1~";

    public static Table getTableByUUID(ConnectContext context, String tableUUID) {
        return resolveStatisticsTable(context, parseStatisticsTableName(tableUUID), tableUUID);
    }

    public static Triple<String, Database, Table> getTableTripleByUUID(ConnectContext context, String tableUUID) {
        StatisticsTableName name = parseStatisticsTableName(tableUUID);
        Database db = GlobalStateMgr.getCurrentState().getMetadataMgr().getDb(context, name.catalog(), name.database());
        if (db == null) {
            throw new SemanticException("Database [%s.%s] does not exist", name.catalog(), name.database());
        }

        return ImmutableTriple.of(name.catalog(), db, resolveStatisticsTable(context, name, tableUUID));
    }

    private static Table resolveStatisticsTable(ConnectContext context, StatisticsTableName name, String tableUUID) {
        Table table = GlobalStateMgr.getCurrentState().getMetadataMgr()
                .getTable(context, name.catalog(), name.database(), name.table());
        if (table == null || !table.getUUID().equals(tableUUID)) {
            throw new SemanticException("Table [%s.%s.%s] does not exist", name.catalog(), name.database(), name.table());
        }
        return table;
    }

    private static StatisticsTableName parseStatisticsTableName(String tableUUID) {
        StatisticsTableName encoded = parseEncodedTableUUID(tableUUID);
        if (encoded != null) {
            return encoded;
        }
        int catalogEnd = tableUUID.indexOf('.');
        int tableEnd = tableUUID.lastIndexOf('.');
        int databaseEnd = tableUUID.lastIndexOf('.', tableEnd - 1);
        Preconditions.checkState(catalogEnd > 0 && databaseEnd > catalogEnd + 1 &&
                tableEnd > databaseEnd + 1 && tableEnd < tableUUID.length() - 1,
                "Invalid connector statistics table UUID");

        String catalogName = tableUUID.substring(0, catalogEnd);
        // Iceberg namespaces can contain dots. Decode them without changing the persisted UUID.
        if (tableUUID.indexOf('.', catalogEnd + 1) != databaseEnd) {
            Catalog catalog = GlobalStateMgr.getCurrentState().getCatalogMgr().getCatalogByName(catalogName);
            Preconditions.checkState(catalog != null && ConnectorType.ICEBERG.getName().equalsIgnoreCase(catalog.getType()),
                    "Invalid connector statistics table UUID");
        }

        return new StatisticsTableName(catalogName, tableUUID.substring(catalogEnd + 1, databaseEnd),
                tableUUID.substring(databaseEnd + 1, tableEnd));
    }

    private record StatisticsTableName(String catalog, String database, String table) {
    }

    /**
     * Builds a table UUID that splits into exactly catalog, database, table and identifier even when the names
     * contain dots: dots and percent signs in them are percent-encoded, and the identifier part starts with
     * {@link #ENCODED_TABLE_UUID_PREFIX} so the parser decodes the names again. UUIDs of other formats are unchanged.
     */
    public static String buildEncodedTableUUID(String catalog, String database, String table, String identifier) {
        return String.join(".", catalog, encodeTableUUIDPart(database), encodeTableUUIDPart(table),
                ENCODED_TABLE_UUID_PREFIX + encodeTableUUIDPart(identifier));
    }

    private static StatisticsTableName parseEncodedTableUUID(String tableUUID) {
        String[] parts = tableUUID.split("\\.", -1);
        if (parts.length != 4 || !parts[3].startsWith(ENCODED_TABLE_UUID_PREFIX)) {
            return null;
        }
        Preconditions.checkState(!parts[0].isEmpty() && !parts[1].isEmpty() && !parts[2].isEmpty(),
                "Invalid connector statistics table UUID");
        return new StatisticsTableName(parts[0], decodeTableUUIDPart(parts[1]), decodeTableUUIDPart(parts[2]));
    }

    private static String encodeTableUUIDPart(String part) {
        return part.replace("%", "%25").replace(".", "%2E");
    }

    // An encoded part has every literal '%' as "%25", so "%2E" only ever comes from an encoded dot.
    private static String decodeTableUUIDPart(String part) {
        return part.replace("%2E", ".").replace("%25", "%");
    }

    public static List<String> getTableNameByUUID(String tableUUID) {
        String[] splits = tableUUID.split("\\.", -1);
        if (splits.length > 4 || parseEncodedTableUUID(tableUUID) != null) {
            StatisticsTableName name = parseStatisticsTableName(tableUUID);
            // Check the UUID before callers use the decoded name to build statistics SQL.
            try (ConnectContext.ContextScope scope = ConnectContext.enterOnlyReadIcebergCacheScope(ConnectContext.get())) {
                resolveStatisticsTable(scope.getContext(), name, tableUUID);
            }
            return ImmutableList.of(name.catalog(), name.database(), name.table());
        }
        Preconditions.checkState(splits.length >= 3 && !splits[2].isEmpty());
        return ImmutableList.of(splits[0], splits[1], splits[2]);
    }

    public static Statistics buildDefaultStatistics(Set<ColumnRefOperator> columns) {
        Statistics.Builder statisticsBuilder = Statistics.builder();
        statisticsBuilder.setOutputRowCount(Config.default_statistics_output_row_count);
        statisticsBuilder.addColumnStatistics(
                columns.stream().collect(Collectors.toMap(column -> column, column -> ColumnStatistic.unknown())));
        statisticsBuilder.setStatsSource(Statistics.StatsSource.NONE);
        return statisticsBuilder.build();
    }

    public static ConnectorTableColumnStats estimateColumnStatistics(Table table, String columnName,
                                                                     ConnectorTableColumnStats connectorTableColumnStats) {
        return estimateColumnStatistics(table, columnName, connectorTableColumnStats, getExternalBasicStatsMeta(table));
    }

    /**
     * The analyze metadata of a connector table. Resolving it rebuilds the table from the connector
     * (a 1000-column Iceberg table takes about 1 ms), so callers estimating several columns of the same
     * table look it up once and pass it to
     * {@link #estimateColumnStatistics(Table, String, ConnectorTableColumnStats, ExternalBasicStatsMeta)}.
     */
    public static ExternalBasicStatsMeta getExternalBasicStatsMeta(Table table) {
        try (ConnectContext.ContextScope scope = ConnectContext.enterOnlyReadIcebergCacheScope(ConnectContext.get())) {
            Triple<String, Database, Table> tableIdentifier = getTableTripleByUUID(scope.getContext(), table.getUUID());
            return GlobalStateMgr.getCurrentState().getAnalyzeMgr().
                    getExternalTableBasicStatsMeta(tableIdentifier.getLeft(), tableIdentifier.getMiddle().getFullName(),
                            tableIdentifier.getRight().getName());
        }
    }

    public static ConnectorTableColumnStats estimateColumnStatistics(Table table, String columnName,
                                                                     ConnectorTableColumnStats connectorTableColumnStats,
                                                                     ExternalBasicStatsMeta externalBasicStatsMeta) {
        ConnectorTableColumnStats estimated = estimateColumnStatisticsWithoutSummary(table, columnName,
                connectorTableColumnStats, externalBasicStatsMeta);
        // The per-partition summary describes the rows as collected, whichever way the aggregate was scaled.
        if (connectorTableColumnStats.getPartitionSummary() != null && !estimated.isUnknown()) {
            return estimated.withPartitionSummary(connectorTableColumnStats.getPartitionSummary());
        }
        return estimated;
    }

    private static ConnectorTableColumnStats estimateColumnStatisticsWithoutSummary(
            Table table, String columnName, ConnectorTableColumnStats connectorTableColumnStats,
            ExternalBasicStatsMeta externalBasicStatsMeta) {
        // Rows in external_column_statistics only ever reach the CBO through this method, and they are
        // per-partition rows aggregated with no partition filter and no completeness gate (see
        // StatisticSQLBuilder#buildQueryExternalFullStatisticsSQL). ColumnStatsMeta is what says how many
        // partitions those rows actually cover, so without it the aggregate is an unknown fraction of the
        // table. A collection job that dies partway can leave exactly that state behind: its rows are
        // flushed but its metadata is never committed. Trusting them as whole-table values hands the
        // optimizer a confident underestimate, which is worse than having no statistics at all - so treat
        // any row set we cannot size as unknown.
        if (externalBasicStatsMeta == null) {
            LOG.warn("External statistics rows exist without any ExternalBasicStatsMeta, treating column {} of " +
                    "table {} as unknown (a previous collection likely failed before committing metadata)",
                    columnName, table.getName());
            return ConnectorTableColumnStats.unknown();
        }

        Map<String, ColumnStatsMeta> columnStatsMetaMap = externalBasicStatsMeta.getColumnStatsMetaMap();
        if (!columnStatsMetaMap.containsKey(columnName)) {
            LOG.warn("External statistics rows exist without a ColumnStatsMeta, treating column {} of table {} " +
                    "as unknown (a previous collection likely failed before committing metadata)",
                    columnName, table.getName());
            return ConnectorTableColumnStats.unknown();
        }

        ColumnStatsMeta columnStatsMeta = columnStatsMetaMap.get(columnName);
        if (columnStatsMeta.getType() == StatsConstants.AnalyzeType.FULL) {
            return applySampleNdvEstimate(connectorTableColumnStats, columnStatsMeta.getSampleNdvEstimate(),
                    columnType(table, columnName));
        }

        // The column statistics analyze type is sample, so scale it up to the whole table.
        //
        // The denominator comes from the rows themselves - how many partitions actually contributed
        // to the aggregate - rather than from the partition set recorded in the metadata. The two are
        // maintained on different paths: the rows in external_column_statistics accumulate across
        // runs, while the recorded set is written by whichever collection job last committed, and a
        // run that only covered part of what it asked for makes them disagree. Dividing a numerator
        // by a denominator derived from somewhere else is what produced both of the estimation bugs
        // this replaced; taken from the same aggregate, they cannot disagree by construction.
        //
        // A backend too old to report it sends 0, and then the recorded set is all there is.
        int sampledPartitionSize =
                (int) Math.min(Integer.MAX_VALUE, connectorTableColumnStats.getCollectedPartitionCount());
        if (sampledPartitionSize <= 0) {
            // or, for a column collected batch by batch, the number of partitions it still misses
            Integer remaining = columnStatsMeta.getRemainingPartitionCount();
            sampledPartitionSize = remaining != null ? columnStatsMeta.getAllPartitionSize() - remaining
                    : columnStatsMeta.getSampledPartitionsHashValue().size();
        }
        int totalPartitionSize = columnStatsMeta.getAllPartitionSize();

        // A SAMPLE meta that covers no partition cannot scale anything (and would divide by zero).
        if (sampledPartitionSize <= 0 || totalPartitionSize <= 0) {
            LOG.warn("Unusable sampled partition counts in ColumnStatsMeta for column {} of table {}: " +
                    "sampled={} total={}, treating it as unknown",
                    columnName, table.getName(), sampledPartitionSize, totalPartitionSize);
            return ConnectorTableColumnStats.unknown();
        }

        double avgPartitionRowCount = connectorTableColumnStats.getRowCount() * 1.0 / sampledPartitionSize;
        // Round once, at the end. Truncating the average first - (long) avg * total - throws away
        // everything below a whole row per partition before it is multiplied back up, so a column
        // whose sampled partitions hold less than one row each scales to zero however large the
        // table is. The result also feeds the distinct-value ceiling below, so a zero row count
        // takes the distinct count down with it.
        long totalRowCount = Math.round(avgPartitionRowCount * totalPartitionSize);

        // A stratified sample recorded its whole-table row and null counts when it was collected (see
        // ExternalSampleStatisticsCollectJob#estimateStrata); they account for partitions unlike the rest, which
        // the average above does not.
        double rowCountEstimate = columnStatsMeta.getSampleRowCountEstimate();
        if (rowCountEstimate > 0) {
            totalRowCount = Math.round(rowCountEstimate);
        }
        ColumnStatistic columnStatistic = scaleNdv(connectorTableColumnStats, sampledPartitionSize,
                totalPartitionSize, totalRowCount);
        if (rowCountEstimate > 0) {
            // The stratified estimate replaces, not just raises, the distinct count: the scaling above treats the
            // outlier partitions as partitions like the rest, which is what the strata are there to avoid.
            double nullsFraction = Math.max(0, Math.min(1, columnStatsMeta.getSampleNullCountEstimate() / rowCountEstimate));
            ColumnStatistic.Builder builder = ColumnStatistic.buildFrom(columnStatistic).setNullsFraction(nullsFraction);
            double ndvEstimate = columnStatsMeta.getSampleNdvEstimate();
            if (ndvEstimate > 0) {
                double ndv = Math.min(ndvEstimate, rangeNdvCeiling(columnStatistic, columnType(table, columnName)));
                builder.setDistinctValuesCount(Math.max(1, Math.min(ndv, totalRowCount * (1 - nullsFraction))));
            }
            columnStatistic = builder.build();
        }
        // Only an unpartitioned table records a sample estimate, and there the partition scaling above is 1x.
        return applySampleNdvEstimate(new ConnectorTableColumnStats(columnStatistic, totalRowCount,
                connectorTableColumnStats.getUpdateTime(),
                connectorTableColumnStats.getCollectedPartitionCount(),
                connectorTableColumnStats.getPerPartitionNdvSum(),
                connectorTableColumnStats.getThirdNdv(),
                connectorTableColumnStats.getTwoThirdsNdv(),
                connectorTableColumnStats.getThirdPartitionCount(),
                connectorTableColumnStats.getTwoThirdsPartitionCount()), columnStatsMeta.getSampleNdvEstimate(),
                columnType(table, columnName));
    }

    // Uses the whole-table distinct count estimated when the rows were collected from a truncated sample of an
    // unpartitioned table (see ColumnStatsMeta#getSampleNdvEstimate) in place of the sketch's count, which only
    // covers the sampled rows. Never below the sketch, never above the non-null rows, and for a column with an
    // integral domain never above the values its min and max leave room for. That last bound is what keeps a
    // foreign key in check: a sample of a fraction of a percent reads every file as bringing new values (rows of
    // one key sit together in one file), so the growth models scale it as if it never saturates, while the
    // sampled min and max - spread over the whole table - already span the domain it saturates at.
    @VisibleForTesting
    static ConnectorTableColumnStats applySampleNdvEstimate(ConnectorTableColumnStats stats, double ndvEstimate,
                                                            Type columnType) {
        ColumnStatistic columnStatistic = stats.getColumnStatistic();
        if (ndvEstimate <= 0 || columnStatistic == null || ndvEstimate <= columnStatistic.getDistinctValuesCount()) {
            return stats;
        }
        double estimated = Math.min(ndvEstimate, rangeNdvCeiling(columnStatistic, columnType));
        double nullsFraction = columnStatistic.getNullsFraction();
        boolean usableNullsFraction = !Double.isNaN(nullsFraction) && nullsFraction >= 0 && nullsFraction < 1;
        double nonNullRows = usableNullsFraction ? stats.getRowCount() * (1 - nullsFraction) : stats.getRowCount();
        if (nonNullRows > 0) {
            estimated = Math.min(estimated, nonNullRows);
        }
        if (estimated <= columnStatistic.getDistinctValuesCount()) {
            return stats;
        }
        ColumnStatistic scaled = ColumnStatistic.buildFrom(columnStatistic).setDistinctValuesCount(estimated).build();
        return new ConnectorTableColumnStats(scaled, stats.getRowCount(), stats.getUpdateTime(),
                stats.getCollectedPartitionCount(), stats.getPerPartitionNdvSum(), stats.getThirdNdv(),
                stats.getTwoThirdsNdv(), stats.getThirdPartitionCount(), stats.getTwoThirdsPartitionCount());
    }

    // How many distinct values fit between the column's min and max: integers step by 1, decimals by their
    // scale, dates (stored as epoch seconds) by a day. Infinity for any other type or an unknown range.
    @VisibleForTesting
    static double rangeNdvCeiling(ColumnStatistic columnStatistic, Type columnType) {
        double min = columnStatistic.getMinValue();
        double max = columnStatistic.getMaxValue();
        if (columnType == null || Double.isNaN(min) || Double.isNaN(max) || Double.isInfinite(min)
                || Double.isInfinite(max) || max < min) {
            return Double.POSITIVE_INFINITY;
        }
        double step;
        if (columnType.isIntegerType() || columnType.isLargeIntType()) {
            step = 1;
        } else if (columnType.isDecimalOfAnyVersion() && columnType instanceof ScalarType scalarType) {
            step = Math.pow(10, -scalarType.getScalarScale());
        } else if (columnType.isDateType() && !columnType.isDatetime()) {
            step = 86400;
        } else {
            return Double.POSITIVE_INFINITY;
        }
        // Beyond 2^53 (or the decimal's equivalent) a double cannot tell neighboring values apart, so distinct
        // values may share a min/max and the range would undercount them: no ceiling then.
        if (Math.max(Math.ulp(min), Math.ulp(max)) > step) {
            return Double.POSITIVE_INFINITY;
        }
        return Math.floor((max - min) / step + 1e-9) + 1;
    }

    private static Type columnType(Table table, String columnName) {
        Column column = table == null ? null : table.getColumn(columnName);
        return column == null ? null : column.getType();
    }

    /**
     * Replaces the sampled distinct count with an estimate for the whole table.
     *
     * <p>Row counts are scaled by the ratio of partitions; the distinct count is not, and left alone it
     * is simply the number of distinct values in the partitions that happened to be sampled. That is the
     * single most consequential number the optimizer gets - join cardinality estimates are built on it -
     * and it is wrong in a fixed direction, so plans are wrong in a fixed direction too.
     *
     * <p>How wrong depends on something the samples themselves reveal: whether a column's values repeat
     * across partitions. Sum the per-partition distinct counts and compare with the merged distinct
     * count. If they are equal, each partition holds values no other partition has - an order key, a
     * time-derived id - and the table's distinct count grows with the table. If the merged count equals
     * one partition's worth, every partition draws from the same small set - a foreign key into a
     * dimension - and the table has no more distinct values than one partition does. Real columns fall
     * between, and the occupancy model below interpolates between those two ends instead of picking one.
     *
     * <p>The occupancy model assumes every value is equally likely to turn up in a partition, and real
     * columns rarely are: a few values that every partition holds make the partitions overlap a lot even
     * while the rest keep bringing new values, and the model reads that overlap as a domain nearly used up.
     * Where the backend reports how the merged count grew over the collected partitions, the growth curve
     * is read directly as well, and the larger of the two estimates is taken: the curve can only add what
     * the collected partitions were still adding at the end.
     */
    private static ColumnStatistic scaleNdv(ConnectorTableColumnStats stats, int sampledPartitionSize,
                                            int totalPartitionSize, long totalRowCount) {
        ColumnStatistic columnStatistic = stats.getColumnStatistic();
        double mergedNdv = columnStatistic.getDistinctValuesCount();
        long perPartitionNdvSum = stats.getPerPartitionNdvSum();
        if (perPartitionNdvSum <= 0 || mergedNdv <= 0 || totalPartitionSize <= sampledPartitionSize
                || stats.getCollectedPartitionCount() <= 0) {
            // Nothing to work with (a backend too old to report the sum, or an empty column), or nothing
            // to scale to. Leaving the sampled value alone is what happened before this existed.
            return columnStatistic;
        }

        double estimated = extrapolateSampledNdv(mergedNdv, perPartitionNdvSum, sampledPartitionSize,
                stats.getThirdNdv(), stats.getThirdPartitionCount(),
                stats.getTwoThirdsNdv(), stats.getTwoThirdsPartitionCount(), totalPartitionSize);

        // A column cannot hold more distinct values than it has non-null rows. Unlike the two above,
        // this is a physical bound, so it applies even below mergedNdv: a sampled distinct count above
        // the extrapolated non-null row count means the two disagree, and the row count is the one that
        // cannot be exceeded.
        // An unset null fraction arrives as NaN, which would silently disable the whole bound; with no
        // idea how many rows are null, every row is the honest ceiling.
        double nullsFraction = columnStatistic.getNullsFraction();
        boolean usableNullsFraction = !Double.isNaN(nullsFraction) && nullsFraction >= 0 && nullsFraction < 1;
        double nonNullRows = usableNullsFraction ? totalRowCount * (1 - nullsFraction) : totalRowCount;
        if (nonNullRows > 0) {
            estimated = Math.min(estimated, nonNullRows);
        }
        return ColumnStatistic.buildFrom(columnStatistic).setDistinctValuesCount(estimated).build();
    }

    /**
     * The distinct count over {@code totalUnits} units (partitions, or files of one partition) estimated from
     * {@code sampledUnits} of them: the larger of the occupancy model and the growth curve, never below what
     * was seen and never above the same growth applied to every unit. Both bounds are properties of the
     * model, not of the data: they say the estimate is somewhere between "the remaining units add nothing"
     * and "they add as much as the sampled ones did". The caller applies the non-null row bound.
     *
     * @param mergedNdv       distinct count over all sampled units
     * @param perUnitNdvSum   sum of the per-unit distinct counts
     * @param thirdNdv        distinct count over a hash-picked third of the sampled units
     * @param twoThirdsNdv    distinct count over a hash-picked two thirds, containing the third
     */
    public static double extrapolateSampledNdv(double mergedNdv, double perUnitNdvSum, int sampledUnits,
                                               double thirdNdv, long thirdUnits, double twoThirdsNdv,
                                               long twoThirdsUnits, int totalUnits) {
        if (mergedNdv <= 0 || perUnitNdvSum <= 0 || sampledUnits <= 0 || totalUnits <= sampledUnits) {
            return mergedNdv;
        }
        double estimated = extrapolateNdv(mergedNdv, perUnitNdvSum, sampledUnits, totalUnits);
        estimated = Math.max(estimated, extrapolateNdvFromGrowth(thirdNdv, thirdUnits, twoThirdsNdv,
                twoThirdsUnits, mergedNdv, sampledUnits, totalUnits));
        double linearCeiling = mergedNdv * totalUnits / (double) sampledUnits;
        return Math.max(mergedNdv, Math.min(estimated, linearCeiling));
    }

    /**
     * Estimates the distinct count over {@code totalPartitions} from what {@code sampledPartitions}
     * showed.
     *
     * <p>Model: every partition holds {@code d = S/P} distinct values drawn from a shared domain of
     * size {@code D}. The expected number of distinct values across P partitions is then
     * {@code D * (1 - (1 - d/D)^P)} - the coupon-collector curve. Both ends fall out of it rather than
     * being special-cased: when the partitions share nothing the curve is still straight and the
     * estimate grows in proportion; when they all hold the same values it does not grow at all.
     *
     * <p>Solved for {@code q = d/D} - the chance that one partition holds a given value - rather than
     * for D itself. q is in [0, 1] whatever the data says, while D has no upper bound derivable from
     * U, S, P and N: an earlier version bisected D over [d, S*N], and whenever U came close to S the
     * root lay outside that range and the search pinned itself to the wrong end.
     *
     * <p>What this cannot do: (U, S, P, N) do not identify the answer. A table whose unsampled
     * partitions repeat the sampled values and one whose every unsampled partition brings new values
     * produce the same four numbers and differ by a factor of N/P. The estimate is a bounded guess
     * between those two readings, which is worth having next to the alternative of not extrapolating
     * at all - it is not a measurement.
     */
    @VisibleForTesting
    static double extrapolateNdv(double mergedNdv, double perPartitionNdvSum, int sampledPartitions,
                                 int totalPartitions) {
        if (sampledPartitions <= 0 || totalPartitions <= sampledPartitions) {
            return mergedNdv;
        }
        double d = perPartitionNdvSum / sampledPartitions;
        if (d <= 0) {
            return mergedNdv;
        }
        double linear = mergedNdv * totalPartitions / (double) sampledPartitions;

        // For exact sets d <= U <= S: a value lives in at least one partition, and in no more than all
        // of them counted separately. Measured through HLL, both ends are only known to within the
        // sketch's own error, and a U sitting inside that error of an end is far better explained by
        // the end itself than by an overlap that happens to hide in the noise. Comparing exactly, as
        // an earlier version did, made the same disjoint column come out either at full linear growth
        // or well below it depending on which way the sketch happened to round.
        if (mergedNdv <= d * (1 + HLL_RELATIVE_ERROR_BAND)) {
            return mergedNdv;
        }
        if (mergedNdv >= perPartitionNdvSum * (1 - HLL_RELATIVE_ERROR_BAND)) {
            return linear;
        }

        // U/d = (1 - (1-q)^P) / q, which decreases from P at q -> 0 to 1 at q = 1, so the measured
        // ratio has exactly one q behind it. 100 halvings of [0, 1] is past the point where a double
        // tells the endpoints apart.
        double target = mergedNdv / d;
        double low = 0;
        double high = 1;
        for (int i = 0; i < 100; i++) {
            double mid = low + (high - low) / 2;
            if (occupancyRatio(mid, sampledPartitions) > target) {
                low = mid;
            } else {
                high = mid;
            }
        }

        // Same curve over every partition. Written as d * ratio rather than (d/q) * (...) so a tiny q
        // cannot blow the intermediate up to infinity before the multiplication brings it back.
        return d * occupancyRatio((low + high) / 2, totalPartitions);
    }

    /**
     * Estimates the distinct count over {@code totalPartitions} from how the merged distinct count grew
     * over the {@code sampledPartitions} collected ones, or returns 0 when the growth says nothing.
     *
     * <p>Input: the merged distinct count over two nested subsets of the collected partitions - about a
     * third ({@code thirdPartitions} of them) and about two thirds ({@code twoThirdsPartitions}), picked by
     * a hash of the partition name (see StatisticSQLBuilder's V4 query) - and over all of them. Because the
     * subsets are a hash pick, they are a random order over the collected partitions, and the curve is how
     * the count grows when partitions like these are added; extrapolating it assumes the partitions that
     * were not collected are like the ones that were, the same assumption the sampling itself rests on.
     *
     * <p>Model: the merged count after k partitions is {@code A - B * r^k} - each partition adds a fixed
     * fraction r of what the previous one added. Three points determine it. r = 1 is a column that keeps
     * adding the same number of new values (an order key, a stream of new ids next to a fixed set of hot
     * values) and grows linearly; r near 0 is one that has stopped growing. Unlike the occupancy model
     * this does not assume anything about how the values are spread over the partitions; it only assumes
     * the trend in what the last partitions added carries on.
     *
     * <p>Growth within the sketch's own error is no evidence of a trend - a column that has stopped
     * growing shows marginal increments of either sign from HLL noise alone, and a ratio of two of those
     * extrapolated over many partitions is noise amplified - so that case returns 0 and leaves the estimate
     * to the occupancy model.
     */
    @VisibleForTesting
    static double extrapolateNdvFromGrowth(double thirdNdv, long thirdPartitions, double twoThirdsNdv,
                                           long twoThirdsPartitions, double mergedNdv, int sampledPartitions,
                                           int totalPartitions) {
        if (thirdNdv <= 0 || twoThirdsNdv <= 0 || thirdPartitions <= 0 || twoThirdsPartitions <= thirdPartitions
                || sampledPartitions <= twoThirdsPartitions || totalPartitions <= sampledPartitions) {
            return 0;
        }
        double earlierGrowth = twoThirdsNdv - thirdNdv;
        double laterGrowth = mergedNdv - twoThirdsNdv;
        if (earlierGrowth <= twoThirdsNdv * HLL_RELATIVE_ERROR_BAND
                || laterGrowth <= mergedNdv * HLL_RELATIVE_ERROR_BAND) {
            return 0;
        }

        int earlierSpan = (int) (twoThirdsPartitions - thirdPartitions);
        int laterSpan = (int) (sampledPartitions - twoThirdsPartitions);
        int remaining = totalPartitions - sampledPartitions;
        double ratio = laterGrowth / earlierGrowth;
        // At r = 1 the two spans add in proportion to their sizes; growth at least that fast is linear.
        if (ratio >= laterSpan / (double) earlierSpan) {
            return mergedNdv + laterGrowth * remaining / laterSpan;
        }

        // Solve laterGrowth / earlierGrowth = r^a * (1 - r^b) / (1 - r^a) for r, with a, b the two spans,
        // over L = ln r < 0; the right side rises from 0 as L -> -inf to b/a as L -> 0. Written with
        // expm1 so an r close to 1 - the slowly bending curves that matter most - keeps its precision.
        double low = -50;
        double high = -1e-12;
        for (int i = 0; i < 100; i++) {
            double mid = low + (high - low) / 2;
            if (growthRatio(mid, earlierSpan, laterSpan) > ratio) {
                high = mid;
            } else {
                low = mid;
            }
        }
        double logR = low + (high - low) / 2;
        // What the remaining partitions add: laterGrowth * r^b * (1 - r^remaining) / (1 - r^b).
        return mergedNdv + laterGrowth * Math.exp(laterSpan * logR)
                * Math.expm1(remaining * logR) / Math.expm1(laterSpan * logR);
    }

    // r^a * (1 - r^b) / (1 - r^a) for r = e^logR: how much the b partitions after the first a add,
    // relative to what those a added, when every partition adds r times what the one before it did.
    private static double growthRatio(double logR, int earlierSpan, int laterSpan) {
        return Math.exp(earlierSpan * logR) * Math.expm1(laterSpan * logR) / Math.expm1(earlierSpan * logR);
    }

    // (1 - (1-q)^partitions) / q: how many distinct values `partitions` partitions cover, per
    // partition's worth. log1p/expm1 keep the precision when q is tiny and the exponent large, where
    // (1-q) would otherwise round to 1.
    private static double occupancyRatio(double q, int partitions) {
        if (q <= 0) {
            return partitions;
        }
        if (q >= 1) {
            return 1;
        }
        return -Math.expm1(partitions * Math.log1p(-q)) / q;
    }
}
