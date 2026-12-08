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

import com.starrocks.catalog.IcebergTable;
import com.starrocks.common.profile.Tracers;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rule.transformation.ListPartitionPruner;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.optimizer.statistics.scan.PartitionStatsPlan;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsRequest;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.ResidualEvaluator;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/** Snapshot partition row counts without FileScanTask allocation, splitting, or a new cache. */
final class IcebergPartitionStatsSource {
    // The most IN values the source evaluates for each file's partition.
    static final int MAX_IN_VALUES = 1000;

    private IcebergPartitionStatsSource() {
    }

    static PartitionStatsPlan plan(ScanStatsRequest request, IcebergCatalog catalog) {
        IcebergTable table = (IcebergTable) request.table();
        org.apache.iceberg.Table nativeTable = table.getNativeTable();
        Snapshot snapshot = nativeTable.snapshot(request.versionRange().end().get());
        if (snapshot == null) {
            return null;
        }
        // Delete accounting is owned by the delete-rule workstream. Until it supplies a common adjustment,
        // decline rather than introduce a different estimate for snapshots with deletes.
        if (!snapshot.deleteManifests(nativeTable.io()).isEmpty()) {
            return null;
        }
        // A read bound to a historical schema (time travel across a column rename) may name other columns than the
        // current schema the partition specs bind to: keep it on the existing estimate.
        Schema readSchema = table.getReadSchema();
        if (readSchema == null || readSchema.schemaId() != nativeTable.schema().schemaId()) {
            return null;
        }
        Set<String> partitionColumns = table.getPartitionSourceColumnNames();
        List<ScalarOperator> applied = new ArrayList<>();
        int inValues = 0;
        Expression filter = Expressions.alwaysTrue();
        ScalarOperatorToIcebergExpr converter = new ScalarOperatorToIcebergExpr();
        ScalarOperatorToIcebergExpr.IcebergContext context =
                new ScalarOperatorToIcebergExpr.IcebergContext(nativeTable.schema().asStruct());
        for (ScalarOperator conjunct : Utils.extractConjuncts(request.predicate())) {
            if (conjunct.isNotEvalEstimate() || Utils.extractColumnRef(conjunct).isEmpty()
                    || Utils.extractColumnRef(conjunct).stream()
                    .anyMatch(ref -> !partitionColumns.contains(ref.getName().toLowerCase(Locale.ROOT)))) {
                continue;
            }
            // Match the applied-conjunct contract consumed by StatisticsCalculator. Compound predicates and
            // function/cast operands can be converted by Iceberg but would remain in optimizer selectivity.
            if (conjunct.getChildren().isEmpty() || !conjunct.getChild(0).isColumnRef()
                    || !ListPartitionPruner.canPruneWithConjunct(conjunct)
                    || !table.getPartitionColumnNames().stream()
                    .anyMatch(name -> name.equalsIgnoreCase(((ColumnRefOperator) conjunct.getChild(0)).getName()))) {
                return null;
            }
            // Every file's partition is checked against the whole filter, so a long IN list costs per file.
            if (conjunct instanceof InPredicateOperator) {
                inValues += conjunct.getChildren().size() - 1;
                if (inValues > MAX_IN_VALUES) {
                    return null;
                }
            }
            Expression converted = converter.convertStrict(List.of(conjunct), context);
            if (converted == null) {
                return null;
            }
            // SQL never matches NULL with a comparison, but Iceberg's residual comparisons order NULL first, so a
            // NULL partition would pass `p < 2` or `p != 1`. Only IS NULL itself may keep it.
            if (!(conjunct instanceof IsNullPredicateOperator)) {
                Expression notNull = converter.convertStrict(
                        List.of(new IsNullPredicateOperator(true, conjunct.getChild(0))), context);
                if (notNull == null) {
                    return null;
                }
                converted = Expressions.and(converted, notNull);
            }
            applied.add(conjunct);
            filter = Expressions.and(filter, converted);
        }
        if (applied.isEmpty()) {
            return null;
        }
        List<ManifestFile> manifests = IcebergApiConverter.filterManifests(
                snapshot.dataManifests(nativeTable.io()), nativeTable, filter);
        long entries = manifestEntries(manifests);
        Expression partitionFilter = filter;
        return entries < 0 ? null : new PartitionStatsPlan(manifests.size(), entries, List.copyOf(applied),
                () -> collect(request, nativeTable, manifests, partitionFilter, applied, catalog));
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

    private static Statistics collect(ScanStatsRequest request, org.apache.iceberg.Table table,
                                      List<ManifestFile> manifests, Expression filter,
                                      List<ScalarOperator> applied, IcebergCatalog catalog) {
        long rows = 0;
        for (ManifestFile manifest : manifests) {
            ResidualEvaluator evaluator = ResidualEvaluator.of(table.specs().get(manifest.partitionSpecId()), filter, true);
            long manifestRows = countManifestRows(table, manifest, evaluator, catalog);
            if (manifestRows < 0) {
                return null;
            }
            rows = Math.addExact(rows, manifestRows);
        }
        Statistics.Builder builder = Statistics.builder().setOutputRowCount(rows)
                .setStatsSource(Statistics.StatsSource.TABLE_METADATA)
                .setRowCountGranularity(Statistics.RowCountGranularity.PARTITION)
                .setAppliedConjuncts(applied);
        request.columns().keySet().forEach(ref -> builder.addColumnStatistic(ref,
                ColumnStatistic.unknown()));
        return builder.build();
    }

    // Counts one manifest from the scan planner's complete cache entry when present, else from a narrow read of the
    // manifest itself; -1 when a kept partition cannot be counted exactly.
    private static long countManifestRows(org.apache.iceberg.Table table, ManifestFile manifest,
                                          ResidualEvaluator evaluator, IcebergCatalog catalog) {
        Set<DataFile> cached = catalog instanceof CachingIcebergCatalog cachingCatalog
                ? cachingCatalog.cachedPartitionStatsFiles(manifest) : null;
        if (cached != null) {
            Tracers.count(Tracers.Module.EXTERNAL, "ICEBERG.partitionStats.cachedManifests", 1);
            return countRows(cached, evaluator);
        }
        Tracers.count(Tracers.Module.EXTERNAL, "ICEBERG.partitionStats.dataManifestReads", 1);
        try (ManifestReader<DataFile> reader = ManifestFiles.read(manifest, table.io(), table.specs())
                .select(List.of("partition", "record_count"))) {
            return countRows(reader, evaluator);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    // A retained partition must satisfy the entire partition predicate. Partial transform matches decline, leaving
    // the existing estimator in charge instead of applying a whole-table selectivity to already-pruned rows.
    static long countRows(Iterable<DataFile> files, ResidualEvaluator evaluator) {
        long rows = 0;
        for (DataFile file : files) {
            Expression residual = evaluator.residualFor(file.partition());
            if (residual.op() == Expression.Operation.FALSE) {
                continue;
            }
            if (residual.op() != Expression.Operation.TRUE || file.recordCount() < 0) {
                return -1;
            }
            rows = Math.addExact(rows, file.recordCount());
        }
        return rows;
    }
}
