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

package com.starrocks.connector.iceberg.cost;

import com.starrocks.catalog.Column;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.connector.statistics.ConnectorNdvEstimator;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.Statistics;
import org.apache.iceberg.BlobMetadata;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.StatisticsFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.puffin.StandardBlobTypes;
import org.apache.iceberg.types.Comparators;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;
import java.util.function.ToLongFunction;
import java.util.stream.Collectors;

import static com.google.common.collect.Iterables.getOnlyElement;
import static com.starrocks.connector.ColumnTypeConverter.fromIcebergType;

public class IcebergStatisticProvider {
    private static final Logger LOG = LogManager.getLogger(IcebergStatisticProvider.class);
    public static final String NDV_PROP = "ndv";
    // How far the row count may move from the analyzed snapshot before its Puffin NDV is too stale to use.
    static final double PUFFIN_NDV_MAX_ROW_DRIFT = 0.1;

    public IcebergStatisticProvider() {
    }

    // Build row-count-only statistics from a pre-computed cardinality (e.g. manifest-pruned row count),
    // without enumerating DataFiles. Column statistics are left UNKNOWN here; NDV estimation is handled
    // separately by the column-statistics path.
    public Statistics buildRowCountStatistics(
            Map<ColumnRefOperator, Column> colRefToColumnMetaMap, long rowCount) {
        Statistics.Builder statisticsBuilder = Statistics.builder();
        statisticsBuilder.setOutputRowCount(Math.max(rowCount, 1));
        statisticsBuilder.addColumnStatistics(buildUnknownColumnStatistics(colRefToColumnMetaMap.keySet()));
        statisticsBuilder.setStatsSource(Statistics.StatsSource.TABLE_METADATA);
        return statisticsBuilder.build();
    }

    /**
     * Column statistics of a scan from the aggregate of its data files' metrics (see {@link #accumulate}), with the
     * Puffin NDVs that still describe the queried snapshot when the session reads them. The aggregate is built by the
     * caller for one scan and dropped with it: nothing here keeps files or statistics across scans.
     */
    public Map<ColumnRefOperator, ColumnStatistic> buildFileLevelColumnStatistics(
            IcebergTable icebergTable, Map<ColumnRefOperator, Column> colRefToColumnMetaMap, OptimizerContext session,
            TvrVersionRange version, IcebergFileStats icebergFileStats) {
        return buildFileLevelColumnStatistics(icebergTable, colRefToColumnMetaMap, session, version, icebergFileStats,
                Map.of());
    }

    /**
     * @param identityPartitionNdv the distinct identity partition values of the counted files, by source column id:
     *                             the NDV of that column when Puffin NDVs are read
     */
    public Map<ColumnRefOperator, ColumnStatistic> buildFileLevelColumnStatistics(
            IcebergTable icebergTable, Map<ColumnRefOperator, Column> colRefToColumnMetaMap, OptimizerContext session,
            TvrVersionRange version, IcebergFileStats icebergFileStats, Map<Integer, Long> identityPartitionNdv) {
        return buildFileLevelColumnStatistics(icebergTable, colRefToColumnMetaMap, session, version, icebergFileStats,
                identityPartitionNdv, null);
    }

    /**
     * @param puffinNdv the fresh Puffin NDVs of the version, by column id, when the caller has already read them; null
     *                  to read them here
     */
    public Map<ColumnRefOperator, ColumnStatistic> buildFileLevelColumnStatistics(
            IcebergTable icebergTable, Map<ColumnRefOperator, Column> colRefToColumnMetaMap, OptimizerContext session,
            TvrVersionRange version, IcebergFileStats icebergFileStats, Map<Integer, Long> identityPartitionNdv,
            Map<Integer, PuffinNdv> puffinNdv) {
        if (icebergFileStats == null) {
            return buildUnknownColumnStatistics(colRefToColumnMetaMap.keySet());
        }
        // The read schema of the queried snapshot: a renamed column must not pick up another column's statistics.
        Schema readSchema = icebergTable.getReadSchema();
        Map<Integer, Long> colIdToNdvs = new HashMap<>();
        if (session != null && session.getSessionVariable().enableReadIcebergPuffinNdv()) {
            if (puffinNdv != null) {
                for (Map.Entry<Integer, PuffinNdv> entry : puffinNdv.entrySet()) {
                    colIdToNdvs.put(entry.getKey(), entry.getValue().ndv());
                }
            } else {
                Set<Integer> primitiveColumnsFieldIds = readSchema.columns().stream()
                        .filter(column -> column.type().isPrimitiveType())
                        .map(Types.NestedField::fieldId).collect(Collectors.toSet());
                colIdToNdvs = readFreshNumDistinctValues(icebergTable.getNativeTable(), primitiveColumnsFieldIds,
                        version);
            }
            colIdToNdvs.putAll(identityPartitionNdv);
        }
        return buildColumnStatistics(readSchema, colRefToColumnMetaMap, icebergFileStats, colIdToNdvs);
    }

    /**
     * The NDVs read for the version scanned, by column, whether or not the columns' statistics carry them (see
     * {@link Statistics#getVersionDistinctValues}): the identity partition values of the counted files, exact for the
     * scan, else the Puffin NDV of the snapshot with the time it was computed at. Capped at {@code rows}.
     */
    public static Map<ColumnRefOperator, Statistics.VersionNdv> versionDistinctValues(
            IcebergTable table, Map<ColumnRefOperator, Column> columns, Map<Integer, PuffinNdv> puffinNdv,
            Map<Integer, Long> identityNdv, long rows) {
        if (puffinNdv.isEmpty() && identityNdv.isEmpty()) {
            return Map.of();
        }
        Schema readSchema = table.getReadSchema() == null ? table.getNativeTable().schema() : table.getReadSchema();
        Map<ColumnRefOperator, Statistics.VersionNdv> ndvs = new HashMap<>();
        columns.forEach((ref, column) -> {
            Types.NestedField field = readSchema.findField(column.getName());
            if (field == null) {
                return;
            }
            Long identity = identityNdv.get(field.fieldId());
            PuffinNdv puffin = puffinNdv.get(field.fieldId());
            if (identity != null) {
                ndvs.put(ref, Statistics.VersionNdv.exact(Math.max(Math.min(identity, rows), 1)));
            } else if (puffin != null) {
                ndvs.put(ref, new Statistics.VersionNdv(Math.max(Math.min(puffin.ndv(), rows), 1),
                        puffin.computedAtMillis()));
            }
        });
        return ndvs;
    }

    /**
     * The fresh Puffin NDVs (see {@link #readFreshNumDistinctValues}) of the primitive columns among {@code columns},
     * by column id; empty when the session does not read them.
     */
    public static Map<Integer, PuffinNdv> readFreshPuffinNdvs(IcebergTable table,
                                                             Map<ColumnRefOperator, Column> columns,
                                                             OptimizerContext session, TvrVersionRange version) {
        if (columns.isEmpty() || session == null || !session.getSessionVariable().enableReadIcebergPuffinNdv()) {
            return Map.of();
        }
        Schema readSchema = table.getReadSchema() == null ? table.getNativeTable().schema() : table.getReadSchema();
        Set<Integer> fieldIds = columns.values().stream()
                .map(column -> readSchema.findField(column.getName()))
                .filter(field -> field != null && field.type().isPrimitiveType())
                .map(Types.NestedField::fieldId)
                .collect(Collectors.toSet());
        return readFreshPuffinNdvs(table.getNativeTable(), fieldIds, version);
    }

    public Map<ColumnRefOperator, ColumnStatistic> buildUnknownColumnStatistics(Set<ColumnRefOperator> columns) {
        return columns.stream().collect(Collectors.toMap(column -> column, column -> ColumnStatistic.unknown()));
    }

    /**
     * Adds one live data file to the aggregated statistics of a scan, starting them when {@code stats} is null, and
     * returns them. Only the aggregate is kept, never the file: the caller streams the files of the scan through it.
     *
     * @param deletedRows rows of the file its deletion vector deletes, 0 when there is none
     */
    public IcebergFileStats accumulate(IcebergFileStats stats, DataFile dataFile, List<PartitionField> partitionFields,
                                       Map<Integer, Type.PrimitiveType> idToTypeMapping,
                                       List<Types.NestedField> nonPartitionPrimitiveColumns, long deletedRows) {
        // an empty data file says nothing about the values
        if (dataFile.recordCount() == 0) {
            return stats;
        }
        if (stats == null) {
            stats = new IcebergFileStats(idToTypeMapping,
                    nonPartitionPrimitiveColumns,
                    dataFile.recordCount(),
                    dataFile.fileSizeInBytes(),
                    IcebergFileStats.toMap(idToTypeMapping, dataFile.lowerBounds()),
                    IcebergFileStats.toMap(idToTypeMapping, dataFile.upperBounds()),
                    dataFile.nullValueCounts(),
                    dataFile.columnSizes());
        } else {
            stats.incrementFileCount();
            stats.incrementRecordCount(dataFile.recordCount());
            stats.incrementSize(dataFile.fileSizeInBytes());
            updateSummaryMin(stats, partitionFields, IcebergFileStats.toMap(idToTypeMapping,
                    dataFile.lowerBounds()), dataFile.nullValueCounts(), dataFile.recordCount());
            updateSummaryMax(stats, partitionFields, IcebergFileStats.toMap(idToTypeMapping,
                    dataFile.upperBounds()), dataFile.nullValueCounts(), dataFile.recordCount());
            stats.updateNullCount(dataFile.nullValueCounts());
            updateColumnSizes(stats, dataFile.columnSizes(), dataFile.recordCount());
        }
        stats.incrementDeletionVectorRowCount(deletedRows);
        return stats;
    }

    private Map<ColumnRefOperator, ColumnStatistic> buildColumnStatistics(
            Schema readSchema, Map<ColumnRefOperator, Column> colRefToColumnMetaMap,
            IcebergFileStats icebergFileStats, Map<Integer, Long> colIdToNdv) {
        Map<ColumnRefOperator, ColumnStatistic> columnStatistics = new HashMap<>();
        List<Types.NestedField> columns = readSchema.columns();
        Map<Integer, String> idToColumnNames = columns.stream().
                filter(column -> !fromIcebergType(column.type()).isUnknown())
                .collect(Collectors.toMap(Types.NestedField::fieldId, Types.NestedField::name));

        for (Map.Entry<Integer, String> idColumn : idToColumnNames.entrySet()) {
            List<ColumnRefOperator> columnList = colRefToColumnMetaMap.keySet().stream().filter(
                    key -> key.getName().equalsIgnoreCase(idColumn.getValue())).collect(Collectors.toList());
            if (columnList.size() != 1) {
                LOG.debug("This column is not required column name " + idColumn.getValue() + " column list size "
                        + columnList.size());
                continue;
            }

            columnStatistics.put(columnList.get(0), buildColumnStatistic(
                    idColumn.getKey(), colRefToColumnMetaMap.get(columnList.get(0)), icebergFileStats, colIdToNdv));
        }

        // when we rewrit plan, we will add some artificial columns which not eixst in iceberg table,
        // and we will mark those columns as unknown column statistics.
        for (ColumnRefOperator c : colRefToColumnMetaMap.keySet()) {
            if (!columnStatistics.containsKey(c)) {
                columnStatistics.put(c, ColumnStatistic.unknown());
            }
        }

        return columnStatistics;
    }

    private ColumnStatistic buildColumnStatistic(
            Integer fieldId,
            Column column,
            IcebergFileStats icebergStats,
            Map<Integer, Long> colIdToNdv) {
        ColumnStatistic.Builder builder = ColumnStatistic.builder();

        if (icebergStats.canUseStats(fieldId, icebergStats.getMinValues())) {
            if (column.getType().isStringType()) {
                String minString = icebergStats.getMinValues().get(fieldId).toString();
                builder.setMinString(minString);
            } else {
                Optional<Double> res = icebergStats.getMinValue(fieldId);
                res.ifPresent(builder::setMinValue);
            }
        }

        if (icebergStats.canUseStats(fieldId, icebergStats.getMaxValues())) {
            if (column.getType().isStringType()) {
                String maxString = icebergStats.getMaxValues().get(fieldId).toString();
                builder.setMaxString(maxString);
            } else {
                Optional<Double> res = icebergStats.getMaxValue(fieldId);
                res.ifPresent(builder::setMaxValue);
            }
        }

        Long nullCount = icebergStats.getNullCounts() == null ? null : icebergStats.getNullCounts().get(fieldId);
        if (nullCount != null) {
            builder.setNullsFraction(nullCount * 1.0 / Math.max(icebergStats.getRecordCount(), 1));
        } else {
            builder.setNullsFraction(0);
        }

        Map<Integer, Long> columnSizes = icebergStats.getColumnSizes();
        long columnSizeRecordCount = icebergStats.getColumnSizeRecordCount(fieldId);
        if (columnSizes != null && columnSizes.containsKey(fieldId) && columnSizeRecordCount > 0) {
            // columnSizes from Iceberg is compressed (physical) size, so use typeSize as lower bound
            // Use per-field columnSizeRecordCount to get accurate average when
            // some files lack column size metrics for specific fields
            double physicalSize = (double) columnSizes.get(fieldId) / columnSizeRecordCount;
            double logicalSize = column.getType().getTypeSize();
            builder.setAverageRowSize(Math.max(physicalSize, logicalSize));
        } else {
            builder.setAverageRowSize(column.getType().getTypeSize());
        }

        Long ndv = colIdToNdv.get(fieldId);
        if (ndv != null) {
            builder.setDistinctValuesCount(Math.max(Math.min(ndv, icebergStats.getLiveRecordCount()), 1));
            builder.setType(ColumnStatistic.StatisticType.ESTIMATE);
        } else {
            double estimatedNdv = estimateNdvFallback(fieldId, icebergStats);
            builder.setDistinctValuesCount(estimatedNdv);
            builder.setType(ColumnStatistic.StatisticType.ESTIMATE);
        }

        return builder.build();
    }

    // Estimate NDV when Puffin stats are unavailable.
    // Delegates to ConnectorNdvEstimator which implements the same three-tier strategy
    // (range → size → type-fraction) in a connector-agnostic way.
    private double estimateNdvFallback(Integer fieldId, IcebergFileStats icebergStats) {
        ConnectorNdvEstimator.TypeCategory category = toTypeCategory(fieldId, icebergStats);
        Optional<Double> minVal = icebergStats.getMinValue(fieldId);
        Optional<Double> maxVal = icebergStats.getMaxValue(fieldId);
        double minDouble = minVal.orElse(Double.NaN);
        double maxDouble = maxVal.orElse(Double.NaN);

        Map<Integer, Long> columnSizes = icebergStats.getColumnSizes();
        long colSizeBytes = (columnSizes != null && columnSizes.containsKey(fieldId))
                ? columnSizes.get(fieldId) : -1L;
        long colSizeRcnt = icebergStats.getColumnSizeRecordCount(fieldId);

        int typeWidthHint = icebergTypeWidthBytes(fieldId, icebergStats);
        return ConnectorNdvEstimator.estimate(
                category, minDouble, maxDouble, colSizeBytes, colSizeRcnt,
                icebergStats.getLiveRecordCount(), typeWidthHint);
    }

    /**
     * Returns the physical storage width (bytes) of an Iceberg primitive type for use as a
     * Tier-2 size-NDV hint.  Preserves the 4-byte vs 8-byte distinction that was in the
     * original per-type estimator before the shared-utility refactor.
     */
    private static int icebergTypeWidthBytes(Integer fieldId, IcebergFileStats icebergStats) {
        Map<Integer, Type.PrimitiveType> typeMapping = icebergStats.getIdToTypeMapping();
        if (typeMapping == null) {
            return 0;
        }
        Type.PrimitiveType type = typeMapping.get(fieldId);
        if (type instanceof Types.BooleanType) {
            return 1;
        } else if (type instanceof Types.LongType || type instanceof Types.DoubleType
                || type instanceof Types.TimestampType || type instanceof Types.TimeType) {
            return 8;
        } else if (type instanceof Types.IntegerType || type instanceof Types.FloatType
                || type instanceof Types.DateType) {
            return 4;
        }
        return 0; // STRING/BINARY/other: let the category default (4) apply
    }

    private static ConnectorNdvEstimator.TypeCategory toTypeCategory(Integer fieldId, IcebergFileStats icebergStats) {
        Map<Integer, Type.PrimitiveType> typeMapping = icebergStats.getIdToTypeMapping();
        if (typeMapping == null) {
            return ConnectorNdvEstimator.TypeCategory.OTHER;
        }
        Type.PrimitiveType type = typeMapping.get(fieldId);
        if (type instanceof Types.BooleanType) {
            return ConnectorNdvEstimator.TypeCategory.BOOLEAN;
        } else if (type instanceof Types.IntegerType || type instanceof Types.LongType) {
            return ConnectorNdvEstimator.TypeCategory.INTEGER_LIKE;
        } else if (type instanceof Types.FloatType || type instanceof Types.DoubleType) {
            return ConnectorNdvEstimator.TypeCategory.FLOAT_LIKE;
        } else if (type instanceof Types.DateType) {
            // IcebergFileStats converts epoch-days → epoch-seconds (×86400)
            return ConnectorNdvEstimator.TypeCategory.DATE_IN_EPOCH_SECONDS;
        } else if (type instanceof Types.TimestampType) {
            // IcebergFileStats converts epoch-µs → epoch-seconds (÷1_000_000)
            return ConnectorNdvEstimator.TypeCategory.TIMESTAMP_IN_EPOCH_MICROS;
        } else if (type instanceof Types.StringType || type instanceof Types.BinaryType) {
            return ConnectorNdvEstimator.TypeCategory.STRING_LIKE;
        }
        return ConnectorNdvEstimator.TypeCategory.OTHER;
    }

    public void updateColumnSizes(IcebergFileStats icebergFileStats, Map<Integer, Long> addedColumnSizes,
                                  long recordCount) {
        Map<Integer, Long> columnSizes = icebergFileStats.getColumnSizes();
        if (!icebergFileStats.hasValidColumnMetrics() || columnSizes == null || addedColumnSizes == null) {
            return;
        }
        Set<Integer> updatedFieldIds = new HashSet<>();
        for (Types.NestedField column : icebergFileStats.getNonPartitionPrimitiveColumns()) {
            int id = column.fieldId();

            Long addedSize = addedColumnSizes.get(id);
            if (addedSize != null) {
                columnSizes.put(id, addedSize + columnSizes.getOrDefault(id, 0L));
                updatedFieldIds.add(id);
            }
        }
        if (!updatedFieldIds.isEmpty()) {
            icebergFileStats.incrementColumnSizeRecordCounts(updatedFieldIds, recordCount);
        }
    }

    private void updateSummaryMin(IcebergFileStats icebergFileStats,
                                  List<PartitionField> partitionFields,
                                  Map<Integer, Object> lowerBounds,
                                  Map<Integer, Long> nullCounts,
                                  long recordCount) {
        icebergFileStats.updateStats(icebergFileStats.getMinValues(), lowerBounds, nullCounts, recordCount,
                i -> (i > 0));
        updatePartitionedStats(icebergFileStats, partitionFields, icebergFileStats.getMinValues(), lowerBounds,
                i -> (i > 0));
    }

    private void updateSummaryMax(IcebergFileStats icebergFileStats,
                                  List<PartitionField> partitionFields,
                                  Map<Integer, Object> upperBounds,
                                  Map<Integer, Long> nullCounts,
                                  long recordCount) {
        icebergFileStats.updateStats(icebergFileStats.getMaxValues(), upperBounds, nullCounts, recordCount,
                i -> (i < 0));
        updatePartitionedStats(icebergFileStats, partitionFields, icebergFileStats.getMaxValues(), upperBounds,
                i -> (i < 0));
    }

    private void updatePartitionedStats(
            IcebergFileStats icebergFileStats,
            List<PartitionField> partitionFields,
            Map<Integer, Object> current,
            Map<Integer, Object> newStats,
            Predicate<Integer> predicate) {
        if (!icebergFileStats.hasValidColumnMetrics()) {
            return;
        }

        Set<Integer> corruptedStats = icebergFileStats.getCorruptedStats(current);
        for (PartitionField field : partitionFields) {
            int id = field.sourceId();
            if (corruptedStats.contains(id)) {
                continue;
            }

            Object newValue = newStats.get(id);
            if (newValue == null) {
                current.remove(id);
                corruptedStats.add(id);
                continue;
            }

            Object oldValue = current.putIfAbsent(id, newValue);
            if (oldValue != null) {
                Comparator<Object> comparator = Comparators.forType(icebergFileStats.getIdToTypeMapping().get(id));
                if (predicate.test(comparator.compare(oldValue, newValue))) {
                    current.put(id, newValue);
                }
            }
        }
    }

    // The Puffin NDVs that still describe the queried snapshot. An NDV is fresh when the snapshot it was computed
    // on (the blob's source snapshot) is the queried one, or an ancestor the data has barely moved from since: every
    // snapshot in between only appended rows or rewrote files (compaction keeps the rows), and total-records moved by
    // at most PUFFIN_NDV_MAX_ROW_DRIFT. An overwrite or a delete in between, or a missing total-records summary,
    // makes older NDVs stale. A blob a writer carried over to a newer statistics file (e.g. Trino keeps the blobs of
    // unchanged columns across OPTIMIZE) is judged by its own source snapshot; if that snapshot has expired, the
    // statistics file's snapshot stands in for it.
    public static Map<Integer, Long> readFreshNumDistinctValues(Table table, Set<Integer> columnIds, TvrVersionRange version) {
        Map<Integer, Long> ndvs = new HashMap<>();
        readFreshPuffinNdvs(table, columnIds, version).forEach((id, puffin) -> ndvs.put(id, puffin.ndv()));
        return ndvs;
    }

    /**
     * A Puffin NDV, with the commit time of the snapshot it was computed on (the blob's source snapshot), or
     * {@link #UNKNOWN_TIME} when that snapshot is no longer in the metadata: never newer than an ANALYZE.
     */
    public record PuffinNdv(long ndv, long computedAtMillis) {
        public static final long UNKNOWN_TIME = Long.MIN_VALUE;
    }

    /** {@link #readFreshNumDistinctValues}, with the time each NDV was computed at. */
    public static Map<Integer, PuffinNdv> readFreshPuffinNdvs(Table table, Set<Integer> columnIds,
                                                             TvrVersionRange version) {
        if (version == null || version.isEmpty() || table.statisticsFiles().isEmpty()) {
            return new HashMap<>();
        }
        Snapshot queried = table.snapshot(version.to().getVersion());
        if (queried == null) {
            return new HashMap<>();
        }
        // Snapshots the queried data has barely moved from, nearest first.
        Set<Long> freshSnapshotIds = new LinkedHashSet<>();
        for (Snapshot snapshot = queried; snapshot != null && withinRowDrift(snapshot, queried); ) {
            freshSnapshotIds.add(snapshot.snapshotId());
            if (!DataOperations.APPEND.equals(snapshot.operation())
                    && !DataOperations.REPLACE.equals(snapshot.operation())) {
                break;
            }
            Long parentId = snapshot.parentId();
            snapshot = parentId == null ? null : table.snapshot(parentId);
        }
        Map<Long, StatisticsFile> snapshotIdToStatsFile = new HashMap<>();
        for (StatisticsFile statisticsFile : table.statisticsFiles()) {
            snapshotIdToStatsFile.put(statisticsFile.snapshotId(), statisticsFile);
        }
        for (Long snapshotId : freshSnapshotIds) {
            StatisticsFile statisticsFile = snapshotIdToStatsFile.get(snapshotId);
            if (statisticsFile != null) {
                // A blob whose source snapshot is gone (expired, or by a concurrent refresh) has no known time:
                // the statistics file's snapshot does not tell when the sketch was computed.
                return readNumDistinctValues(statisticsFile, columnIds,
                        blob -> freshSnapshotIds.contains(blob.sourceSnapshotId())
                                || table.snapshot(blob.sourceSnapshotId()) == null,
                        blob -> {
                            Snapshot source = table.snapshot(blob.sourceSnapshotId());
                            return source != null ? source.timestampMillis() : PuffinNdv.UNKNOWN_TIME;
                        });
            }
        }
        return new HashMap<>();
    }

    private static Map<Integer, PuffinNdv> readNumDistinctValues(StatisticsFile statisticsFile, Set<Integer> columnIds,
                                                                 Predicate<BlobMetadata> blobFilter,
                                                                 ToLongFunction<BlobMetadata> computedAtMillis) {
        Map<Integer, PuffinNdv> colIdToNdv = new HashMap<>();
        for (BlobMetadata blobMetadata : statisticsFile.blobMetadata()) {
            if (!blobMetadata.type().equals(StandardBlobTypes.APACHE_DATASKETCHES_THETA_V1)
                    || blobMetadata.fields().size() != 1
                    || !columnIds.contains(getOnlyElement(blobMetadata.fields()))
                    || !blobFilter.test(blobMetadata)) {
                continue;
            }
            String ndv = blobMetadata.properties().get(NDV_PROP);
            if (ndv == null) {
                continue;
            }
            try {
                colIdToNdv.put(getOnlyElement(blobMetadata.fields()),
                        new PuffinNdv(Long.parseLong(ndv), computedAtMillis.applyAsLong(blobMetadata)));
            } catch (NumberFormatException e) {
                // a malformed property must not fail the query; the column falls back to the estimate
                LOG.warn("Ignore malformed puffin ndv {} of field {} in {}", ndv, blobMetadata.fields(),
                        statisticsFile.path());
            }
        }
        return colIdToNdv;
    }

    private static boolean withinRowDrift(Snapshot analyzed, Snapshot queried) {
        if (analyzed.snapshotId() == queried.snapshotId()) {
            return true;
        }
        Long analyzedRows = totalRecords(analyzed);
        Long queriedRows = totalRecords(queried);
        if (analyzedRows == null || queriedRows == null) {
            return false;
        }
        return Math.abs(queriedRows - analyzedRows) <= PUFFIN_NDV_MAX_ROW_DRIFT * Math.max(analyzedRows, 1);
    }

    private static Long totalRecords(Snapshot snapshot) {
        String value = snapshot.summary() == null ? null : snapshot.summary().get(SnapshotSummary.TOTAL_RECORDS_PROP);
        if (value == null) {
            return null;
        }
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException e) {
            return null;
        }
    }
}