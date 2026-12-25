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
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.Statistics;
import org.apache.iceberg.BlobMetadata;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.StatisticsFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.puffin.StandardBlobTypes;
import org.apache.iceberg.types.Types;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.function.ToLongFunction;
import java.util.stream.Collectors;

import static com.google.common.collect.Iterables.getOnlyElement;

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
     * The fresh Puffin NDVs (see {@link #readFreshPuffinNdvs(Table, Set, TvrVersionRange)}) of the primitive columns
     * among {@code columns}, by column id; empty when the session does not read them.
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
     * A Puffin NDV, with the commit time of the snapshot it was computed on (the blob's source snapshot), or
     * {@link #UNKNOWN_TIME} when that snapshot is no longer in the metadata: never newer than an ANALYZE.
     */
    public record PuffinNdv(long ndv, long computedAtMillis) {
        public static final long UNKNOWN_TIME = Long.MIN_VALUE;
    }

    // The Puffin NDVs that still describe the queried snapshot. An NDV is fresh when the snapshot it was computed
    // on (the blob's source snapshot) is the queried one, or an ancestor the data has barely moved from since: every
    // snapshot in between only appended rows or rewrote files (compaction keeps the rows), and total-records moved by
    // at most PUFFIN_NDV_MAX_ROW_DRIFT. An overwrite or a delete in between, or a missing total-records summary,
    // makes older NDVs stale. A blob a writer carried over to a newer statistics file (e.g. Trino keeps the blobs of
    // unchanged columns across OPTIMIZE) is judged by its own source snapshot; if that snapshot has expired, the
    // statistics file's snapshot stands in for it.
    // Each NDV comes with the time it was computed at (see PuffinNdv).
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