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

package com.starrocks.connector.iceberg;

import com.google.common.collect.Sets;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.common.profile.Tracers;
import com.starrocks.connector.iceberg.cost.IcebergFileStats;
import com.starrocks.connector.iceberg.cost.IcebergStatisticProvider;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.optimizer.statistics.scan.DeclineReason;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsDeadline;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsPlan;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsRequest;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsSwitches;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsWork;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.ResidualEvaluator;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.ContentFileUtil;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * File-level statistics of an Iceberg scan read from the manifest entries of its snapshot: the live row count of the
 * data files the partition predicate keeps, after the deletion vectors of those files, and with
 * {@code enable_iceberg_column_statistics} the column bounds aggregated over those files (without it, those of the
 * columns of the conjuncts the count does not apply, when the request asks for them). The count is exact for the
 * partitions the predicate keeps whole; a partition it keeps only in part (a few hours of a day partition) counts by
 * the share of its range the predicate covers.
 * <p>
 * Only the entries the scan planner keeps in memory are read: a manifest not kept declines the source before anything
 * is read, so planning never waits on remote storage here (except with a budget without a limit, for tests). Only
 * aggregates are kept: no {@code FileScanTask} is built, split or cached. The work is counted from the manifest list
 * before anything is read, for the planning budget, and the collection gives up at the deadline.
 */
final class IcebergFileStatsSource {
    // The most IN values the source evaluates for each file's partition.
    static final int MAX_IN_VALUES = 1000;
    // How many entries are read between two deadline checks.
    private static final int DEADLINE_CHECK_ENTRIES = 1024;
    private static final String TRACE = "ICEBERG.fileStats";

    /** The live entries of each manifest the scan planner keeps in memory; null for a manifest not kept whole. */
    interface ManifestEntries {
        ManifestEntries NONE = new ManifestEntries() {
            @Override
            public Set<DataFile> dataFiles(ManifestFile manifest) {
                return null;
            }

            @Override
            public Set<DeleteFile> deleteFiles(ManifestFile manifest) {
                return null;
            }
        };

        Set<DataFile> dataFiles(ManifestFile manifest);

        Set<DeleteFile> deleteFiles(ManifestFile manifest);

        /** Whether the data manifest is in memory, without visiting its entries: for the work estimate. */
        default boolean holdsDataFiles(ManifestFile manifest) {
            return dataFiles(manifest) != null;
        }

        /** Whether the delete manifest is in memory, without visiting its entries: for the work estimate. */
        default boolean holdsDeleteFiles(ManifestFile manifest) {
            return deleteFiles(manifest) != null;
        }

        /**
         * The cached entries, and a manifest not cached read from storage, keeping the column statistics of
         * {@code statsFieldIds} only (none when null): for a budget without a limit only, as the read waits on remote
         * storage. A read not finished by the deadline returns null, as a manifest not cached.
         */
        static ManifestEntries orRead(ManifestEntries cached, org.apache.iceberg.Table table,
                                      Set<Integer> statsFieldIds, ScanStatsDeadline deadline) {
            return new ManifestEntries() {
                @Override
                public Set<DataFile> dataFiles(ManifestFile manifest) {
                    Set<DataFile> files = cached.dataFiles(manifest);
                    if (files != null || deadline.passed()) {
                        return files;
                    }
                    return read(ManifestFiles.read(manifest, table.io(), table.specs()), deadline,
                            file -> statsFieldIds == null ? file.copyWithoutStats()
                                    : file.copyWithStats(statsFieldIds));
                }

                @Override
                public Set<DeleteFile> deleteFiles(ManifestFile manifest) {
                    Set<DeleteFile> files = cached.deleteFiles(manifest);
                    if (files != null || deadline.passed()) {
                        return files;
                    }
                    return read(ManifestFiles.readDeleteManifest(manifest, table.io(), table.specs()), deadline,
                            DeleteFile::copyWithoutStats);
                }
            };
        }

        private static <F extends ContentFile<F>> Set<F> read(ManifestReader<F> manifestReader,
                                                              ScanStatsDeadline deadline,
                                                              java.util.function.UnaryOperator<F> copy) {
            Set<F> files = new HashSet<>();
            try (ManifestReader<F> reader = manifestReader) {
                for (F file : reader) {
                    if (files.size() % DEADLINE_CHECK_ENTRIES == 0 && deadline.passed()) {
                        return null;
                    }
                    files.add(copy.apply(file));
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return files;
        }

        static ManifestEntries of(IcebergCatalog catalog) {
            if (!(catalog instanceof CachingIcebergCatalog cache)) {
                return NONE;
            }
            return new ManifestEntries() {
                @Override
                public Set<DataFile> dataFiles(ManifestFile manifest) {
                    return cache.cachedPartitionStatsFiles(manifest);
                }

                @Override
                public Set<DeleteFile> deleteFiles(ManifestFile manifest) {
                    return cache.cachedDeleteFiles(manifest);
                }

                @Override
                public boolean holdsDataFiles(ManifestFile manifest) {
                    return cache.holdsCachedDataFiles(manifest);
                }

                @Override
                public boolean holdsDeleteFiles(ManifestFile manifest) {
                    return cache.cachedDeleteFiles(manifest) != null;
                }
            };
        }
    }

    private IcebergFileStatsSource() {
    }

    static ScanStatsPlan plan(ScanStatsRequest request, ManifestEntries cached, IcebergStatisticProvider provider) {
        // no manifest cache narrows the columns: every manifest not in memory is read with its statistics
        return plan(request, cached, provider, fieldIds -> fieldIds);
    }

    /**
     * @param statsKeptByCache the field ids, of those given, whose column statistics every manifest cache entry keeps,
     *                         so the cached entries can serve their bounds too; the bounds of the other requested
     *                         columns stay unknown
     */
    static ScanStatsPlan plan(ScanStatsRequest request, ManifestEntries cached, IcebergStatisticProvider provider,
                              Function<Set<Integer>, Set<Integer>> statsKeptByCache) {
        IcebergTable table = (IcebergTable) request.table();
        org.apache.iceberg.Table nativeTable = table.getNativeTable();
        Snapshot snapshot = nativeTable.snapshot(request.versionRange().end().get());
        if (snapshot == null) {
            return decline(DeclineReason.NO_METADATA, "snapshot not found");
        }
        // A read bound to a historical schema (time travel across a column rename) may name other columns than the
        // current schema the partition specs bind to: its columns resolve by the read schema, but its partition
        // predicates are not applied.
        Schema readSchema = table.getReadSchema() == null ? nativeTable.schema() : table.getReadSchema();
        boolean currentSchema = readSchema.schemaId() == nativeTable.schema().schemaId();
        Set<String> partitionColumns = table.getPartitionSourceColumnNames();
        List<ScalarOperator> applied = new ArrayList<>();
        int inValues = 0;
        Expression filter = Expressions.alwaysTrue();
        ScalarOperatorToIcebergExpr converter = new ScalarOperatorToIcebergExpr();
        ScalarOperatorToIcebergExpr.IcebergContext context =
                new ScalarOperatorToIcebergExpr.IcebergContext(nativeTable.schema().asStruct());
        for (ScalarOperator conjunct : Utils.extractConjuncts(request.predicate())) {
            IcebergPartitionPredicates.PartitionConjunct partitionConjunct =
                    IcebergPartitionPredicates.classify(conjunct, table, null, partitionColumns);
            if (!partitionConjunct.onSourceColumns()) {
                continue;
            }
            if (!currentSchema) {
                return decline(DeclineReason.HISTORICAL_SCHEMA, "partition predicate on a historical read schema");
            }
            if (!partitionConjunct.resolvedByPartitionValues()) {
                return decline(DeclineReason.PARTITION_PREDICATE_NOT_CONVERTIBLE,
                        "partition predicate not resolved by partition values");
            }
            // Every file's partition is checked against the whole filter, so a long IN list costs per file.
            if (conjunct instanceof InPredicateOperator) {
                inValues += conjunct.getChildren().size() - 1;
                if (inValues > MAX_IN_VALUES) {
                    return decline(DeclineReason.PARTITION_PREDICATE_NOT_CONVERTIBLE, "too many IN values");
                }
            }
            Expression converted = converter.convertStrict(List.of(conjunct), context);
            if (converted == null) {
                return decline(DeclineReason.PARTITION_PREDICATE_NOT_CONVERTIBLE, "partition predicate not convertible");
            }
            // SQL never matches NULL with a comparison, but Iceberg's residual comparisons order NULL first, so a
            // NULL partition would pass `p < 2` or `p != 1`. Only IS NULL itself may keep it.
            if (!(conjunct instanceof IsNullPredicateOperator)) {
                Expression notNull = converter.convertStrict(
                        List.of(new IsNullPredicateOperator(true, conjunct.getChild(0))), context);
                if (notNull == null) {
                    return decline(DeclineReason.PARTITION_PREDICATE_NOT_CONVERTIBLE, "partition predicate not convertible");
                }
                converted = Expressions.and(converted, notNull);
            }
            applied.add(conjunct);
            filter = Expressions.and(filter, converted);
        }

        List<ManifestFile> dataManifests = IcebergApiConverter.filterManifests(
                snapshot.dataManifests(nativeTable.io()), nativeTable, filter);
        List<ManifestFile> deleteManifests = IcebergApiConverter.filterManifests(
                snapshot.deleteManifests(nativeTable.io()), nativeTable, filter);
        // Only manifests in memory are read: checked per manifest, without visiting its entries, before anything is
        // read. A budget without a limit (tests that want stable statistics) reads the others from storage too.
        long budget = ScanStatsSwitches.configuredIcebergFileSourceBudgetMs();
        long coldManifests = 0;
        long coldEntries = 0;
        long memoryEntries = 0;
        for (int i = 0; i < dataManifests.size() + deleteManifests.size(); i++) {
            boolean data = i < dataManifests.size();
            ManifestFile manifest = data ? dataManifests.get(i) : deleteManifests.get(i - dataManifests.size());
            long entries = manifestEntries(List.of(manifest));
            if (entries < 0) {
                return decline(DeclineReason.NO_ROW_COUNTS, "manifest file counts missing");
            }
            if (data ? cached.holdsDataFiles(manifest) : cached.holdsDeleteFiles(manifest)) {
                memoryEntries += entries;
            } else if (budget > 0) {
                return decline(DeclineReason.MANIFEST_NOT_IN_MEMORY,
                        (data ? "data" : "delete") + " manifest not in memory");
            } else {
                coldManifests++;
                coldEntries += entries;
            }
        }

        // Counting the rows alone is over the budget: decline before reading anything else (the Puffin NDVs).
        ScanStatsWork rowsOnly = new ScanStatsWork(coldManifests, coldEntries, memoryEntries, false);
        if (budget > 0 && rowsOnly.estimateMillis() > budget) {
            Tracers.record(Tracers.Module.EXTERNAL, TRACE + ".plan", rowsOnly.toString());
            return decline(DeclineReason.OVER_BUDGET, "over the planning budget");
        }
        boolean allColumns = request.session() != null
                && request.session().getSessionVariable().enableIcebergColumnStatistics();
        // The Puffin NDVs that describe the snapshot read, from the table metadata alone (no manifest is read).
        Map<Integer, IcebergStatisticProvider.PuffinNdv> puffinNdv = IcebergStatisticProvider.readFreshPuffinNdvs(
                table, request.columns(), request.session(), request.versionRange());
        // The Puffin NDVs add no work: they go with the statistics of the columns aggregated anyway, and are
        // reported apart (versionDistinctValues) for the merge with an ANALYZE distribution.
        Set<Integer> requestedFieldIds = request.columns().isEmpty() ? Set.of()
                : allColumns ? requestedFieldIds(request, readSchema)
                : request.predicateColumnBounds() && !applied.isEmpty()
                ? residualFieldIds(request, readSchema, applied, partitionColumns) : Set.of();
        if (!puffinNdv.isEmpty()) {
            Tracers.record(Tracers.Module.EXTERNAL, TRACE + ".puffinNdv", puffinNdv.size() + " columns");
        }
        // Only the columns whose statistics the cached entries keep are aggregated, from every manifest alike: the
        // other requested columns stay unknown rather than turning the bounds of all of them off.
        Set<Integer> boundsFieldIds = requestedFieldIds.isEmpty() ? Set.of()
                : Set.copyOf(statsKeptByCache.apply(requestedFieldIds));
        if (boundsFieldIds.size() < requestedFieldIds.size()) {
            Tracers.record(Tracers.Module.EXTERNAL, TRACE + ".bounds",
                    boundsFieldIds.size() + " of " + requestedFieldIds.size() + " columns kept by the manifest cache");
        }
        boolean bounds = !boundsFieldIds.isEmpty() || (allColumns && !request.columns().isEmpty()
                && requestedFieldIds.isEmpty());
        ScanStatsWork work = new ScanStatsWork(coldManifests, coldEntries, memoryEntries, bounds);
        if (!allColumns && bounds && budget > 0 && work.estimateMillis() > budget) {
            // the bounds of the predicate's columns are asked for on top of the row count: not at its expense
            Tracers.record(Tracers.Module.EXTERNAL, TRACE + ".bounds", "over the planning budget: rows only");
            bounds = false;
            boundsFieldIds = Set.of();
            work = new ScanStatsWork(coldManifests, coldEntries, memoryEntries, false);
        }
        Tracers.record(Tracers.Module.EXTERNAL, TRACE + ".plan", work.toString());
        // Known from the manifest list alone, so a scan over the budget reads nothing.
        if (budget > 0 && work.estimateMillis() > budget) {
            return decline(DeclineReason.OVER_BUDGET, "over the planning budget");
        }

        // The statistics are those of the request's own column references: another scan of the same table (a
        // self-join) has other references and reuses nothing.
        String cacheKey = table.getUUID() + "@" + snapshot.snapshotId() + "|" + filter
                + "|" + (bounds ? new TreeSet<>(boundsFieldIds).toString() : "rows")
                + "|" + request.columns().entrySet().stream()
                .sorted(Comparator.comparingInt(entry -> entry.getKey().getId()))
                .map(entry -> entry.getKey().getId() + ":" + entry.getValue().getName())
                .collect(Collectors.joining(","))
                + "|" + applied;
        Expression partitionFilter = filter;
        List<ScalarOperator> appliedConjuncts = List.copyOf(applied);
        Set<Integer> collectedFieldIds = bounds ? boundsFieldIds : null;
        // with only the predicate's columns asked for, the scan's other columns stay unknown, as without bounds
        Set<Integer> unknownFieldIds = !bounds ? Set.of() : Set.copyOf(Sets.difference(
                allColumns ? requestedFieldIds : columnFieldIds(request, readSchema), boundsFieldIds));
        ManifestEntries cachedEntries = cached;
        boolean readsStorage = coldManifests > 0;
        // A conjunct on a column some spec partitions by a non-identity transform may keep a partition in part.
        Set<Integer> rangePartitioned = nativeTable.specs().values().stream()
                .flatMap(spec -> spec.fields().stream())
                .filter(field -> !field.transform().isIdentity())
                .map(PartitionField::sourceId)
                .collect(Collectors.toSet());
        List<ScalarOperator> interpolable = appliedConjuncts.stream()
                .filter(conjunct -> {
                    Types.NestedField field = conjunctField(conjunct, nativeTable.schema());
                    return field != null && rangePartitioned.contains(field.fieldId());
                })
                .collect(Collectors.toList());
        return new ScanStatsPlan(cacheKey, work, appliedConjuncts, interpolable, (deadline, interpolate) ->
                collect(request, table, dataManifests, deleteManifests, partitionFilter, appliedConjuncts,
                        readsStorage ? ManifestEntries.orRead(cachedEntries, nativeTable, collectedFieldIds, deadline)
                                : cachedEntries, provider, collectedFieldIds, unknownFieldIds, puffinNdv, interpolate,
                        deadline));
    }

    // The column of `column = non-NULL constant`, or null.
    private static ColumnRefOperator equalityColumn(ScalarOperator conjunct) {
        if (!(conjunct instanceof BinaryPredicateOperator predicate) || predicate.getBinaryType() != BinaryType.EQ) {
            return null;
        }
        if (predicate.getChild(0) instanceof ColumnRefOperator ref
                && predicate.getChild(1) instanceof ConstantOperator constant && !constant.isNull()) {
            return ref;
        }
        if (predicate.getChild(1) instanceof ColumnRefOperator ref
                && predicate.getChild(0) instanceof ConstantOperator constant && !constant.isNull()) {
            return ref;
        }
        return null;
    }
    private static boolean readsPuffinNdv(ScanStatsRequest request) {
        return request.session() != null && request.session().getSessionVariable().enableReadIcebergPuffinNdv();
    }

    // The column of an applied conjunct (a comparison of a column with constants), or null.
    private static Types.NestedField conjunctField(ScalarOperator conjunct, Schema schema) {
        if (conjunct.getChildren().isEmpty() || !(conjunct.getChild(0) instanceof ColumnRefOperator column)) {
            return null;
        }
        return schema.caseInsensitiveFindField(column.getName());
    }

    // Deleted entries also have to be decoded by a reader even though they do not contribute rows.
    static long manifestEntries(List<ManifestFile> manifests) {
        long entries = 0;
        for (ManifestFile manifest : manifests) {
            Integer added = manifest.addedFilesCount();
            Integer existing = manifest.existingFilesCount();
            Integer deleted = manifest.deletedFilesCount();
            if (added == null || existing == null || deleted == null || added < 0 || existing < 0 || deleted < 0) {
                return -1;
            }
            try {
                entries = Math.addExact(entries, (long) added + existing + deleted);
            } catch (ArithmeticException e) {
                return -1;
            }
        }
        return entries;
    }

    private static Statistics collect(ScanStatsRequest request, IcebergTable table, List<ManifestFile> dataManifests,
                                      List<ManifestFile> deleteManifests, Expression filter,
                                      List<ScalarOperator> applied, ManifestEntries cached,
                                      IcebergStatisticProvider provider, Set<Integer> boundsFieldIds,
                                      Set<Integer> unknownFieldIds,
                                      Map<Integer, IcebergStatisticProvider.PuffinNdv> puffinNdv,
                                      boolean interpolate, ScanStatsDeadline deadline) {
        org.apache.iceberg.Table nativeTable = table.getNativeTable();
        Map<Integer, PartitionSpec> specs = nativeTable.specs();
        Counter counter = new Counter(deadline);
        // Deletion vectors first, by the data file they belong to: a vector left behind by a removed data file (some
        // writers keep it) matches no live file and subtracts nothing.
        Map<String, Long> deletionVectors = new HashMap<>();
        boolean otherDeletes = false;
        for (ManifestFile manifest : deleteManifests) {
            Set<DeleteFile> deleteFiles = cached.deleteFiles(manifest);
            if (deleteFiles == null) {
                return declineCollect(DeclineReason.MANIFEST_NOT_IN_MEMORY, "delete manifest no longer in memory");
            }
            ResidualEvaluator evaluator = ResidualEvaluator.of(specs.get(manifest.partitionSpecId()), filter, true);
            for (DeleteFile deleteFile : deleteFiles) {
                if (!counter.next()) {
                    return declineCollect(DeclineReason.DEADLINE, "deadline");
                }
                if (evaluator.residualFor(deleteFile.partition()).op() == Expression.Operation.FALSE) {
                    continue;
                }
                if (ContentFileUtil.isDV(deleteFile) && deleteFile.referencedDataFile() != null) {
                    deletionVectors.merge(deleteFile.referencedDataFile(), deleteFile.recordCount(), Long::sum);
                } else {
                    // A position delete can repeat a position or outlive its data file and an equality delete
                    // overlaps the data in an unknown way: their rows stay counted (an upper bound).
                    otherDeletes = true;
                }
            }
        }
        if (otherDeletes) {
            Tracers.record(Tracers.Module.EXTERNAL, TRACE + ".rowsUpperBound", "position or equality deletes");
        }

        boolean partitionNdv = readsPuffinNdv(request);
        BoundsAccumulator accumulator = boundsFieldIds == null ? null
                : new BoundsAccumulator(nativeTable, provider, partitionNdv, boundsFieldIds);
        RowCount count = new RowCount(deletionVectors, interpolate);
        for (ManifestFile manifest : dataManifests) {
            Set<DataFile> files = cached.dataFiles(manifest);
            if (files == null) {
                return declineCollect(DeclineReason.MANIFEST_NOT_IN_MEMORY, "data manifest no longer in memory");
            }
            PartitionSpec spec = specs.get(manifest.partitionSpecId());
            ResidualEvaluator evaluator = ResidualEvaluator.of(spec, filter, true);
            CountResult result = countRows(files, manifest.partitionSpecId(), spec, evaluator, counter, accumulator,
                    count);
            if (result == CountResult.DEADLINE) {
                return declineCollect(DeclineReason.DEADLINE, "deadline");
            }
            if (result == CountResult.OTHER_SPEC) {
                // the evaluator is bound to the manifest's spec
                return declineCollect(DeclineReason.NOT_APPLICABLE, "a cached file of another partition spec");
            }
            if (result == CountResult.UNKNOWN) {
                return declineCollect(DeclineReason.PARTIAL_PARTITION_NOT_INTERPOLABLE, interpolate
                        ? "partition predicate only partly matched by a file's partition, without a range to interpolate"
                        : "partition predicate only partly matched by a file's partition, exact count asked");
            }
        }
        long rows = Math.round(count.rows);
        long deletedRows = Math.round(count.deletedRows);
        // A conjunct on an interpolated column is in the row count as an estimate: reported apart from the exact
        // ones, so a policy can tell an interpolated count from an exact one.
        Schema schema = nativeTable.schema();
        List<ScalarOperator> estimated = applied.stream()
                .filter(conjunct -> {
                    Types.NestedField field = conjunctField(conjunct, schema);
                    return field != null && count.interpolatedFieldIds.contains(field.fieldId());
                })
                .collect(Collectors.toList());
        if (count.partialFiles > 0) {
            Tracers.record(Tracers.Module.EXTERNAL, TRACE + ".interpolated",
                    count.partialFiles + " files partly matched by " + estimated);
        }

        long liveRows = Math.max(rows - deletedRows, 0);
        Statistics.Builder builder = Statistics.builder().setOutputRowCount(Math.max(liveRows, 1))
                .setStatsSource(Statistics.StatsSource.TABLE_METADATA)
                .setRowCountGranularity(Statistics.RowCountGranularity.PARTITION)
                .setAppliedConjuncts(applied)
                .setEstimatedConjuncts(estimated);
        IcebergFileStats stats = accumulator == null ? null : accumulator.stats;
        // The identity partition count is exact for the scan only when every counted file is kept whole and no
        // position or equality delete may remove a partition's last rows: a partly matched file may keep no row of
        // its identity value. Otherwise it is not used, and does not override a newer ANALYZE NDV.
        Map<Integer, Long> exactIdentityNdv = accumulator == null || otherDeletes || count.partialFiles > 0
                ? Map.of() : accumulator.identityPartitionNdv();
        Map<ColumnRefOperator, ColumnStatistic> columnStatistics = provider.buildFileLevelColumnStatistics(table,
                request.columns(), request.session(), request.versionRange(), stats, exactIdentityNdv, puffinNdv);
        if (!unknownFieldIds.isEmpty()) {
            // columns whose statistics were not aggregated: no bounds, no null count, no derived NDV
            Schema readSchema = table.getReadSchema() == null ? nativeTable.schema() : table.getReadSchema();
            Map<ColumnRefOperator, ColumnStatistic> withUnknown = new HashMap<>(columnStatistics);
            request.columns().forEach((ref, column) -> {
                Types.NestedField field = readSchema.findField(column.getName());
                if (field != null && unknownFieldIds.contains(field.fieldId())) {
                    withUnknown.put(ref, ColumnStatistic.unknown());
                }
            });
            columnStatistics = withUnknown;
        }
        builder.addColumnStatistics(columnStatistics);
        Map<ColumnRefOperator, Statistics.VersionNdv> versionNdv = new HashMap<>(
                IcebergStatisticProvider.versionDistinctValues(table, request.columns(), puffinNdv, exactIdentityNdv,
                        liveRows));
        // An exactly applied `column = constant` leaves one value of the column in the scan, whatever the NDV of
        // the whole snapshot.
        applied.stream().filter(conjunct -> !estimated.contains(conjunct)).forEach(conjunct -> {
            ColumnRefOperator ref = equalityColumn(conjunct);
            if (ref != null && request.columns().containsKey(ref)) {
                versionNdv.put(ref, Statistics.VersionNdv.exact(1));
            }
        });
        builder.setVersionDistinctValues(versionNdv);
        Tracers.record(Tracers.Module.EXTERNAL, TRACE + ".rows", rows + " - " + deletedRows + " deleted");
        return builder.build();
    }

    enum CountResult { OK, DEADLINE, OTHER_SPEC, UNKNOWN }

    // The rows of the counted data files and of their deletion vectors, both scaled by the share of each file the
    // partition predicate keeps.
    static final class RowCount {
        private final Map<String, Long> deletionVectors;
        // false: a partly matched file is UNKNOWN, as the caller wants an exact count or none
        private final boolean interpolate;
        double rows;
        double deletedRows;
        long partialFiles;
        // the columns of the partition predicate interpolated for a partly matched file
        final Set<Integer> interpolatedFieldIds = new HashSet<>();

        RowCount(Map<String, Long> deletionVectors, boolean interpolate) {
            this.deletionVectors = deletionVectors;
            this.interpolate = interpolate;
        }
    }

    // A retained partition must satisfy the entire partition predicate, or else the file's rows are scaled by the
    // share of its range the predicate keeps (IcebergRangeFraction): the predicate is applied to every file, so it is
    // reported applied and not estimated again. A partial match that cannot be interpolated (a bucket, a string)
    // gives UNKNOWN, leaving the existing estimator in charge instead of applying a whole-table selectivity to
    // already-pruned rows. DEADLINE when the collection ran out of time, OTHER_SPEC for a file not of `specId`
    // (negative: not checked), which the evaluator is not bound to.
    static CountResult countRows(Iterable<DataFile> files, int specId, PartitionSpec spec, ResidualEvaluator evaluator,
                                 Counter counter, BoundsAccumulator accumulator, RowCount count) {
        for (DataFile file : files) {
            if (counter != null && !counter.next()) {
                return CountResult.DEADLINE;
            }
            if (specId >= 0 && file.specId() != specId) {
                return CountResult.OTHER_SPEC;
            }
            Expression residual = evaluator.residualFor(file.partition());
            if (residual.op() == Expression.Operation.FALSE) {
                continue;
            }
            if (file.recordCount() < 0) {
                return CountResult.UNKNOWN;
            }
            double fraction = 1;
            Set<Integer> interpolated = Set.of();
            if (residual.op() != Expression.Operation.TRUE) {
                if (!count.interpolate) {
                    return CountResult.UNKNOWN;
                }
                interpolated = new HashSet<>();
                fraction = IcebergRangeFraction.of(residual, file, spec, interpolated);
                if (Double.isNaN(fraction)) {
                    return CountResult.UNKNOWN;
                }
                count.interpolatedFieldIds.addAll(interpolated);
                count.partialFiles++;
            }
            long deleted = count.deletionVectors.getOrDefault(file.location(), 0L);
            count.rows += fraction * file.recordCount();
            count.deletedRows += fraction * Math.min(deleted, file.recordCount());
            if (accumulator != null && fraction > 0) {
                accumulator.add(file, deleted, fraction, interpolated);
            }
        }
        return CountResult.OK;
    }

    // The rows `files` keep under `evaluator`, or -1 when they cannot be estimated.
    static long countRows(Iterable<DataFile> files, PartitionSpec spec, ResidualEvaluator evaluator) {
        RowCount count = new RowCount(Map.of(), true);
        return countRows(files, -1, spec, evaluator, null, null, count) == CountResult.OK
                ? Math.round(count.rows) : -1;
    }

    private static Set<Integer> requestedFieldIds(ScanStatsRequest request, Schema readSchema) {
        return request.columns().values().stream()
                .map(column -> readSchema.findField(column.getName()))
                .filter(field -> field != null && field.type().isPrimitiveType())
                .map(Types.NestedField::fieldId)
                .collect(Collectors.toSet());
    }

    // The field ids of the request's columns, of any type.
    private static Set<Integer> columnFieldIds(ScanStatsRequest request, Schema readSchema) {
        return request.columns().values().stream()
                .map(column -> readSchema.findField(column.getName()))
                .filter(field -> field != null)
                .map(Types.NestedField::fieldId)
                .collect(Collectors.toSet());
    }

    // The primitive columns, other than partition source columns, of the conjuncts the row count does not apply.
    private static Set<Integer> residualFieldIds(ScanStatsRequest request, Schema readSchema,
                                                 List<ScalarOperator> applied, Set<String> partitionColumns) {
        Set<Integer> fieldIds = new HashSet<>();
        for (ScalarOperator conjunct : Utils.extractConjuncts(request.predicate())) {
            if (conjunct.isNotEvalEstimate() || applied.contains(conjunct)) {
                continue;
            }
            for (ColumnRefOperator ref : Utils.extractColumnRef(conjunct)) {
                Column column = request.columns().get(ref);
                String name = column != null ? column.getName() : ref.getName();
                if (partitionColumns.contains(name.toLowerCase(Locale.ROOT))) {
                    continue;
                }
                Types.NestedField field = readSchema.findField(name);
                if (field != null && field.type().isPrimitiveType()) {
                    fieldIds.add(field.fieldId());
                }
            }
        }
        return fieldIds;
    }

    private static ScanStatsPlan decline(DeclineReason reason, String detail) {
        Tracers.record(Tracers.Module.EXTERNAL, TRACE + ".declined", reason + ": " + detail);
        return null;
    }

    private static Statistics declineCollect(DeclineReason reason, String detail) {
        Tracers.record(Tracers.Module.EXTERNAL, TRACE + ".declined", reason + ": " + detail);
        return null;
    }

    // Counts the entries read, checking the deadline every DEADLINE_CHECK_ENTRIES of them.
    static final class Counter {
        private final ScanStatsDeadline deadline;
        private long entries;

        Counter(ScanStatsDeadline deadline) {
            this.deadline = deadline;
        }

        boolean next() {
            return ++entries % DEADLINE_CHECK_ENTRIES != 0 || !deadline.passed();
        }
    }

    // The most distinct identity partition values kept per column for its NDV.
    private static final int MAX_IDENTITY_VALUES = 100_000;
    private static final Set<Object> OVERFLOWED = Set.of();

    // The column statistics of the counted data files, aggregated as they are read.
    static final class BoundsAccumulator {
        private final IcebergStatisticProvider provider;
        private final List<PartitionField> partitionFields;
        private final Map<Integer, Type.PrimitiveType> idToTypeMapping;
        private final List<Types.NestedField> nonPartitionPrimitiveColumns;
        private final Map<Integer, PartitionSpec> specs;
        // the distinct values of each identity partition column, by source column id; null when not wanted
        private final Map<Integer, Set<Object>> identityValues;
        // the partition specs of the counted files
        private final Set<Integer> specIds = new HashSet<>();
        private IcebergFileStats stats;

        BoundsAccumulator(org.apache.iceberg.Table nativeTable, IcebergStatisticProvider provider,
                          boolean partitionNdv) {
            this(nativeTable, provider, partitionNdv, null);
        }

        // `fieldIds`: the columns whose bounds are aggregated, null for all. The bounds of the other columns an entry
        // keeps are not decoded: those columns are reported unknown.
        BoundsAccumulator(org.apache.iceberg.Table nativeTable, IcebergStatisticProvider provider,
                          boolean partitionNdv, Set<Integer> fieldIds) {
            this.provider = provider;
            this.specs = nativeTable.specs();
            this.identityValues = partitionNdv ? new HashMap<>() : null;
            this.partitionFields = nativeTable.spec().fields();
            List<Types.NestedField> columns = nativeTable.schema().columns().stream()
                    .filter(column -> fieldIds == null || fieldIds.contains(column.fieldId()))
                    .collect(Collectors.toList());
            this.idToTypeMapping = columns.stream()
                    .filter(column -> column.type().isPrimitiveType())
                    .collect(Collectors.toMap(Types.NestedField::fieldId, column -> column.type().asPrimitiveType()));
            Set<Integer> identityPartitionIds = partitionFields.stream()
                    .filter(field -> field.transform().isIdentity())
                    .map(PartitionField::sourceId)
                    .collect(Collectors.toSet());
            this.nonPartitionPrimitiveColumns = columns.stream()
                    .filter(column -> !identityPartitionIds.contains(column.fieldId()) && column.type().isPrimitiveType())
                    .collect(Collectors.toList());
        }

        // `deletedRows`: the rows of the file's deletion vectors; `fraction`: the share of the file's rows the
        // partition predicate keeps, over the range of the `interpolated` columns. A partly kept file counts with its
        // row, null and size counts scaled to that share, so the null fractions and sizes describe the rows the scan
        // counts, and with no NULLs in the interpolated columns, which the predicate does not keep; its bounds stay
        // those of the whole file.
        void add(ContentFile<?> file, long deletedRows, double fraction, Set<Integer> interpolated) {
            DataFile dataFile = fraction < 1 ? scaled((DataFile) file, fraction, interpolated) : (DataFile) file;
            stats = provider.accumulate(stats, dataFile, partitionFields, idToTypeMapping,
                    nonPartitionPrimitiveColumns, Math.round(deletedRows * fraction));
            if (identityValues != null && file.recordCount() > 0) {
                specIds.add(file.specId());
                // a file its deletion vectors delete whole keeps no row of its partition
                if (file.recordCount() > deletedRows) {
                    addIdentityValues(file);
                }
            }
        }

        // The aggregate of the counted files so far; null before the first one.
        IcebergFileStats stats() {
            return stats;
        }

        private static DataFile scaled(DataFile file, double fraction, Set<Integer> interpolated) {
            long rows = Math.max(Math.round(file.recordCount() * fraction), 1);
            return new DataFileWrapper(file) {
                @Override
                public long recordCount() {
                    return rows;
                }

                @Override
                public Map<Integer, Long> nullValueCounts() {
                    Map<Integer, Long> counts = scaleRows(super.nullValueCounts());
                    if (counts != null) {
                        interpolated.forEach(id -> counts.computeIfPresent(id, (key, value) -> 0L));
                    }
                    return counts;
                }

                @Override
                public Map<Integer, Long> valueCounts() {
                    return scaleRows(super.valueCounts());
                }

                @Override
                public Map<Integer, Long> columnSizes() {
                    // bytes, not rows: no row cap
                    Map<Integer, Long> sizes = super.columnSizes();
                    if (sizes == null) {
                        return null;
                    }
                    Map<Integer, Long> scaled = new HashMap<>();
                    sizes.forEach((id, value) -> scaled.put(id, value == null ? null : Math.round(value * fraction)));
                    return scaled;
                }

                // counts of rows, at most the scaled rows
                private Map<Integer, Long> scaleRows(Map<Integer, Long> counts) {
                    if (counts == null) {
                        return null;
                    }
                    Map<Integer, Long> scaled = new HashMap<>();
                    // a column all NULL stays all NULL: its count is the file's
                    long fileRows = file.recordCount();
                    counts.forEach((id, value) -> scaled.put(id, value == null ? null
                            : value == fileRows ? rows : Math.min(Math.round(value * fraction), rows)));
                    return scaled;
                }
            };
        }

        // Only an identity partition value is a value of its source column (bucket(16, id) has 16 values for a column
        // of any number of distinct values). A column with too many values to keep is left to the other estimates.
        private void addIdentityValues(ContentFile<?> file) {
            PartitionSpec spec = specs.get(file.specId());
            if (spec == null) {
                return;
            }
            List<PartitionField> fields = spec.fields();
            for (int i = 0; i < fields.size(); i++) {
                PartitionField field = fields.get(i);
                if (!field.transform().isIdentity()) {
                    continue;
                }
                Object value = file.partition().get(i, Object.class);
                if (value == null) {
                    continue;
                }
                Set<Object> values = identityValues.computeIfAbsent(field.sourceId(), id -> new HashSet<>());
                if (values != OVERFLOWED) {
                    values.add(value);
                    if (values.size() > MAX_IDENTITY_VALUES) {
                        identityValues.put(field.sourceId(), OVERFLOWED);
                    }
                }
            }
        }

        // Under one partition spec only: after a spec change the values of an older identity field cover only the
        // files written under it, not the column.
        Map<Integer, Long> identityPartitionNdv() {
            if (identityValues == null || specIds.size() > 1) {
                return Map.of();
            }
            Map<Integer, Long> ndv = new HashMap<>();
            identityValues.forEach((id, values) -> {
                if (values != OVERFLOWED && !values.isEmpty()) {
                    ndv.put(id, (long) values.size());
                }
            });
            return ndv;
        }
    }
}
