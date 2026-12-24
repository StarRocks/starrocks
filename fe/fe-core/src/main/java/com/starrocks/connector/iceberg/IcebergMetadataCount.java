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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.common.profile.Tracers;
import com.starrocks.connector.iceberg.cost.IcebergStatisticProvider;
import com.starrocks.connector.statistics.ConnectorMetadataSummaryStore;
import com.starrocks.connector.statistics.SummaryLineage;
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
import com.starrocks.sql.optimizer.statistics.scan.ExternalScanStatsCache;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsRequest;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsSwitches;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.expressions.Evaluator;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Projections;
import org.apache.iceberg.expressions.ResidualEvaluator;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * The row count of an Iceberg scan from the table version's metadata, without reading any manifest entry: over the
 * partitions of the {@link IcebergPartitionSummary} of the snapshot when it is published, or while it is built, of an
 * earlier snapshot the scanned one only appended to (missing the rows appended since); otherwise over the manifests of
 * the snapshot's manifest list (whose partition summaries are coarser). Both are units with a row count, counted
 * by the same rules.
 * <p>
 * Each partition conjunct is either owned by the count or left to the optimizer, never shared:
 * <ul>
 *   <li>a conjunct that every unit decides (keeps whole or drops) or, for a range on a column the unit has the range
 *       of, interpolates, is applied: the count uses it and reports it ({@link Statistics#getAppliedConjuncts()}),
 *       with those it interpolated somewhere as estimated ({@link Statistics#getEstimatedConjuncts()});</li>
 *   <li>any other is not used at all, not even to drop a unit it decides, and the optimizer estimates it.</li>
 * </ul>
 * Two passes: the first finds the owned conjuncts, the second counts with them only. The count is cached by the
 * snapshot and the owned predicate, not by the scan's column references, so the scans of one query (a self-join, an
 * inlined CTE) and later queries reuse it.
 */
final class IcebergMetadataCount {
    static final String TRACE = "ICEBERG.metadataCount";
    // the most IN values a conjunct may have to be counted
    private static final int MAX_IN_VALUES = 1000;
    private static final int MAX_IDENTITY_VALUES = 100_000;
    // the most the counts cached on one summary, and over the manifests of all tables, may take
    private static final long MAX_MANIFEST_COUNT_BYTES = 16L << 20;
    // what evaluating one conjunct on one partition costs, measured on the planning thread (about 0.13 us on 55k
    // partitions and 6 conjuncts), rounded up
    private static final long NANOS_PER_PARTITION_CONJUNCT = 200;
    private static final int DEADLINE_CHECK_INTERVAL = 1024;
    // what deciding one conjunct on one manifest costs (it binds an evaluator each time), rounded up
    private static final long NANOS_PER_MANIFEST_CONJUNCT = 2_000;
    // the most snapshots the kept summary may be behind the scanned snapshot to be counted over in its place
    private static final int MAX_SNAPSHOTS_BEHIND = 100;
    // the counts over manifest units, by table, snapshot and predicate
    private static final Cache<String, Count> MANIFEST_COUNTS = CacheBuilder.newBuilder()
            .maximumWeight(MAX_MANIFEST_COUNT_BYTES)
            .weigher((String key, Count count) -> (int) Math.min(Integer.MAX_VALUE, bytes(key, count)))
            .expireAfterAccess(30, TimeUnit.MINUTES).build();

    enum Unit {
        PARTITION, MANIFEST
    }

    /**
     * A count: the rows, and the keys ({@link Candidate#key}) of the conjuncts it applied and of those it interpolated.
     */
    record Count(Unit unit, double rows, Set<String> applied, Set<String> estimated, Map<Integer, Long> identityNdv,
                 long units, long keptUnits) {
    }

    /**
     * A partition conjunct the count may own, with its Iceberg expression (NULLs dropped) and its key; or the comparison
     * of a STRING column cast to a date, which has no Iceberg expression (always true here).
     */
    record Candidate(ScalarOperator conjunct, Expression expression, String key, boolean range, int fieldId,
                     IcebergStringDateConjunct stringDate) {
    }

    private IcebergMetadataCount() {
    }

    /**
     * The metadata statistics of a scan reading a whole snapshot: the row count and the conjuncts it applies, the
     * column statistics left unknown (the identity partition NDVs and the Puffin NDVs reported apart). Null when the
     * snapshot is missing or a manifest has no row counts.
     */
    static Statistics count(ScanStatsRequest request, IcebergTable table, IcebergStatisticProvider provider,
                            ConnectorMetadataSummaryStore store) {
        org.apache.iceberg.Table nativeTable = table.getNativeTable();
        String trace = traceKey(request);
        Snapshot snapshot = nativeTable.snapshot(request.versionRange().end().get());
        if (snapshot == null) {
            Tracers.record(Tracers.Module.EXTERNAL, trace, "snapshot not found");
            return null;
        }
        long start = System.nanoTime();
        List<Candidate> candidates = candidates(request, table);
        String tableKey = IcebergPartitionSummary.tableKey(table.getUUID());
        // the scans of one query count from one source: the summary of the snapshot when the first of them asked, else
        // the kept summary of an earlier snapshot the scanned one only appended to, or the manifests
        Supplier<Optional<ConnectorMetadataSummaryStore.Lookup>> lookup = () -> Optional.ofNullable(
                store.lookup(tableKey, snapshot.snapshotId(), lineage(nativeTable)))
                .filter(found -> found.summary() instanceof IcebergPartitionSummary);
        ExternalScanStatsCache queryCache = request.session() == null ? null
                : request.session().getExternalScanStatsCache();
        ConnectorMetadataSummaryStore.Lookup found = (queryCache == null ? lookup.get()
                : queryCache.pin("metadataCount:" + tableKey + "@" + snapshot.snapshotId(), lookup)).orElse(null);
        IcebergPartitionSummary summary = found == null ? null : (IcebergPartitionSummary) found.summary();
        if (found != null && found.stale()) {
            // misses the rows appended since: better than none until the summary of the snapshot is published
            Tracers.record(Tracers.Module.EXTERNAL, trace + ".stale", "summary of snapshot " + summary.snapshotId
                    + ", " + found.commitsBehind() + " snapshots behind");
        }
        if (summary == null || summary.snapshotId != snapshot.snapshotId()) {
            Snapshot current = nativeTable.currentSnapshot();
            if (planningBudgetMs() == 0) {
                // a budget of 0 counts over the manifests only: a summary would never be read
                Tracers.record(Tracers.Module.EXTERNAL, trace + ".summary", "not requested: planning budget 0");
            } else if (current != null && current.snapshotId() == snapshot.snapshotId()) {
                String notQueued = store.request(tableKey, snapshot.snapshotId(),
                        "Iceberg table " + nativeTable.name() + " snapshot " + snapshot.snapshotId(),
                        IcebergPartitionSummary.builder(nativeTable, snapshot));
                Tracers.record(Tracers.Module.EXTERNAL, trace + ".summary",
                        notQueued == null ? "requested" : "not requested: " + notQueued);
            } else {
                Tracers.record(Tracers.Module.EXTERNAL, trace + ".summary", "not the latest snapshot");
            }
            // a single-table query that keeps the default statistics without metadata takes a count over partitions
            // only: the manifests are not read for it
            if (summary == null && ScanStatsSwitches.singleTableDefault(request)) {
                return null;
            }
        }
        String key = key(candidates);
        boolean[] counted = new boolean[1];
        Count count = summary == null ? null : partitionCount(request, summary, nativeTable, candidates, key,
                tableKey + "@" + snapshot.snapshotId() + "|" + key, counted);
        if (count == null && summary != null && ScanStatsSwitches.singleTableDefault(request)) {
            // as without a summary: no manifest is read for it
            return null;
        }
        if (count == null) {
            long budgetMs = planningBudgetMs();
            // the budget is part of the key: a count that left its conjuncts to the optimizer for a small budget is
            // not reused under a larger one
            String manifestKey = table.getUUID() + "@" + snapshot.snapshotId() + "|" + budgetMs + "|" + key;
            count = MANIFEST_COUNTS.getIfPresent(manifestKey);
            if (count == null) {
                counted[0] = true;
                count = countManifests(table, snapshot, candidates, budgetMs, trace);
                if (count != null) {
                    MANIFEST_COUNTS.put(manifestKey, count);
                }
            }
        }
        if (count == null) {
            Tracers.record(Tracers.Module.EXTERNAL, trace, "manifest row counts missing");
            return null;
        }
        Count result = count;
        List<ScalarOperator> applied = candidates.stream().filter(c -> result.applied().contains(c.key()))
                .map(Candidate::conjunct).collect(Collectors.toList());
        List<ScalarOperator> estimated = candidates.stream().filter(c -> result.estimated().contains(c.key()))
                .map(Candidate::conjunct).collect(Collectors.toList());
        long rows = Math.round(count.rows());
        Tracers.record(Tracers.Module.EXTERNAL, trace, count.unit() + ": " + rows + " rows in " + count.keptUnits()
                + " of " + count.units() + " units, " + applied.size() + " of " + candidates.size()
                + " conjuncts applied (" + estimated.size() + " interpolated), "
                + (counted[0] ? "counted" : "reused") + " in "
                + TimeUnit.NANOSECONDS.toMicros(System.nanoTime() - start) + " us"
                + (summary != null && summary.unsubtractedDeleteFiles > 0
                ? ", " + summary.unsubtractedDeleteFiles + " position or equality delete files not subtracted" : ""));

        // the identity values of an earlier snapshot's summary miss those appended since: reported as exact for the
        // scanned snapshot they would override newer statistics, so none are reported
        Map<Integer, Long> identityNdv = count.unit() == Unit.PARTITION && summary.snapshotId != snapshot.snapshotId()
                ? Map.of() : count.identityNdv();
        Map<Integer, IcebergStatisticProvider.PuffinNdv> puffinNdv = IcebergStatisticProvider.readFreshPuffinNdvs(
                table, request.columns(), request.session(), request.versionRange());
        // the count reads no data file: the column statistics stay unknown, the NDVs of the version go apart
        Map<ColumnRefOperator, ColumnStatistic> columnStatistics =
                provider.buildUnknownColumnStatistics(request.columns().keySet());
        Map<ColumnRefOperator, Statistics.VersionNdv> versionNdv = new HashMap<>(
                IcebergStatisticProvider.versionDistinctValues(table, request.columns(), puffinNdv, identityNdv, rows));
        // an applied `column = constant` leaves one value of the column in the scan
        applied.stream().filter(conjunct -> !estimated.contains(conjunct)).forEach(conjunct -> {
            ColumnRefOperator ref = equalityColumn(conjunct);
            if (ref != null && request.columns().containsKey(ref)) {
                versionNdv.put(ref, Statistics.VersionNdv.exact(1));
            }
        });
        return Statistics.builder().setOutputRowCount(Math.max(rows, 1))
                .setStatsSource(Statistics.StatsSource.TABLE_METADATA)
                .setRowCountGranularity(count.unit() == Unit.PARTITION ? Statistics.RowCountGranularity.PARTITION
                        : Statistics.RowCountGranularity.MANIFEST)
                .setAppliedConjuncts(applied)
                .setEstimatedConjuncts(estimated)
                .addColumnStatistics(columnStatistics)
                .setVersionDistinctValues(versionNdv)
                .build();
    }

    /**
     * How many snapshots the summary's snapshot {@code summarySnapshotId} is behind {@code snapshot} when the summary
     * may be counted over in its place: it is an ancestor at most {@link #MAX_SNAPSHOTS_BEHIND} back, and every commit
     * since only appended files or rewrote them, so the summary misses the rows appended since and counts none removed.
     * -1 otherwise.
     */
    @VisibleForTesting
    static int snapshotsBehind(org.apache.iceberg.Table table, long summarySnapshotId, Snapshot snapshot) {
        int behind = 0;
        Snapshot commit = snapshot;
        while (commit != null && commit.snapshotId() != summarySnapshotId) {
            if (behind == MAX_SNAPSHOTS_BEHIND || !(DataOperations.APPEND.equals(commit.operation())
                    || DataOperations.REPLACE.equals(commit.operation()))) {
                return -1;
            }
            behind++;
            commit = commit.parentId() == null ? null : table.snapshot(commit.parentId());
        }
        return commit == null ? -1 : behind;
    }

    // the snapshots of the table as a lineage of the kept summary: see snapshotsBehind
    static SummaryLineage lineage(org.apache.iceberg.Table table) {
        return (keptSnapshotId, snapshotId) -> {
            Snapshot snapshot = table.snapshot(snapshotId);
            return snapshot == null ? -1 : snapshotsBehind(table, keptSnapshotId, snapshot);
        };
    }

<<<<<<< HEAD
    // iceberg_scan_stats_planning_budget_ms, the planning budget of the count; the deprecated
    // external_scan_stats_planning_budget_ms still applies while it is at its default
=======
    // the planning budget of the count
>>>>>>> 8652e82fbb1... [Refactor] Move the remaining connector checks of external statistics collection into table capabilities (#75219)
    static long planningBudgetMs() {
        return ScanStatsSwitches.configuredIcebergPlanningBudgetMs();
    }

    @VisibleForTesting
    static void clearManifestCounts() {
        MANIFEST_COUNTS.invalidateAll();
    }

    // The partition conjuncts the count may own: those on partition source columns that partition values resolve and
    // the Iceberg converter takes strictly, and the comparisons of a STRING one cast to a date. A read on a historical
    // schema owns none.
    static List<Candidate> candidates(ScanStatsRequest request, IcebergTable table) {
        if (request.predicate() == null) {
            return List.of();
        }
        org.apache.iceberg.Table nativeTable = table.getNativeTable();
        Schema schema = nativeTable.schema();
        Schema readSchema = table.getReadSchema() == null ? schema : table.getReadSchema();
        if (readSchema.schemaId() != schema.schemaId()) {
            return List.of();
        }
        Set<String> partitionColumns = table.getPartitionSourceColumnNames();
        ScalarOperatorToIcebergExpr converter = new ScalarOperatorToIcebergExpr();
        ScalarOperatorToIcebergExpr.IcebergContext context =
                new ScalarOperatorToIcebergExpr.IcebergContext(schema.asStruct());
        List<Candidate> candidates = new ArrayList<>();
        Set<String> keys = new HashSet<>();
        for (ScalarOperator conjunct : Utils.extractConjuncts(request.predicate())) {
            IcebergPartitionPredicates.PartitionConjunct partitionConjunct =
                    IcebergPartitionPredicates.classify(conjunct, table, null, partitionColumns);
            IcebergStringDateConjunct stringDate = IcebergStringDateConjunct.of(conjunct);
            if (stringDate != null && partitionConjunct.onSourceColumns()) {
                Types.NestedField source = schema.caseInsensitiveFindField(stringDate.column().getName());
                if (source != null && keys.add(stringDate.key())) {
                    candidates.add(new Candidate(conjunct, org.apache.iceberg.expressions.Expressions.alwaysTrue(),
                            stringDate.key(), false, source.fieldId(), stringDate));
                }
                continue;
            }
            if (!partitionConjunct.onSourceColumns() || !partitionConjunct.resolvedByPartitionValues()) {
                continue;
            }
            if (conjunct instanceof InPredicateOperator && conjunct.getChildren().size() - 1 > MAX_IN_VALUES) {
                continue;
            }
            Expression converted = converter.convertStrict(List.of(conjunct), context);
            if (converted == null) {
                continue;
            }
            // SQL never matches NULL with a comparison, but Iceberg orders NULL first: only IS NULL keeps it
            if (!(conjunct instanceof IsNullPredicateOperator)) {
                Expression notNull = converter.convertStrict(
                        List.of(new IsNullPredicateOperator(true, conjunct.getChild(0))), context);
                if (notNull == null) {
                    continue;
                }
                converted = org.apache.iceberg.expressions.Expressions.and(converted, notNull);
            }
            String key = key(converted);
            if (!keys.add(key)) {
                continue;
            }
            boolean range = conjunct instanceof BinaryPredicateOperator predicate
                    && predicate.getBinaryType().isRange();
            Types.NestedField field = conjunct.getChildren().isEmpty()
                    || !(conjunct.getChild(0) instanceof ColumnRefOperator column)
                    ? null : schema.caseInsensitiveFindField(column.getName());
            candidates.add(new Candidate(conjunct, converted, key, range, field == null ? -1 : field.fieldId(), null));
        }
        return candidates;
    }

    private static String key(List<Candidate> candidates) {
        return candidates.stream().map(Candidate::key).collect(Collectors.toCollection(TreeSet::new)).toString();
    }

    // The key of an unbound Iceberg expression: its operations, the names of the columns, and each literal with its
    // type and length, so that string literals holding the delimiters cannot make two predicates look alike.
    static String key(Expression expression) {
        StringBuilder key = new StringBuilder();
        appendKey(expression, key);
        return key.toString();
    }

    // The text of a literal value; a binary one by its bytes (a ByteBuffer's own text holds only its positions).
    private static String literalText(Object value) {
        if (value instanceof java.nio.ByteBuffer buffer) {
            java.nio.ByteBuffer view = buffer.duplicate();
            StringBuilder hex = new StringBuilder(view.remaining() * 2);
            while (view.hasRemaining()) {
                hex.append(String.format("%02x", view.get()));
            }
            return hex.toString();
        }
        return String.valueOf(value);
    }

    private static void appendKey(Expression expression, StringBuilder key) {
        if (expression instanceof org.apache.iceberg.expressions.And and) {
            key.append("and(");
            appendKey(and.left(), key);
            key.append(',');
            appendKey(and.right(), key);
            key.append(')');
        } else if (expression instanceof org.apache.iceberg.expressions.Or or) {
            key.append("or(");
            appendKey(or.left(), key);
            key.append(',');
            appendKey(or.right(), key);
            key.append(')');
        } else if (expression instanceof org.apache.iceberg.expressions.Not not) {
            key.append("not(");
            appendKey(not.child(), key);
            key.append(')');
        } else if (expression instanceof org.apache.iceberg.expressions.UnboundPredicate<?> predicate) {
            // the term: a column, or a transform of one
            String name = predicate.term().toString();
            key.append(predicate.op()).append('(').append(name.length()).append(':').append(name);
            if (predicate.literals() != null) {
                for (org.apache.iceberg.expressions.Literal<?> literal : predicate.literals()) {
                    Object value = literal.value();
                    String text = literalText(value);
                    key.append(',').append(value == null ? "null" : value.getClass().getSimpleName())
                            .append(text.length()).append(':').append(text);
                }
            }
            key.append(')');
        } else {
            // TRUE, FALSE, and any other kind, which holds no literal
            key.append(expression.op()).append('|').append(expression);
        }
    }

    // The evaluators of the candidates under one spec, bound once.
    private static final class SpecEvaluators {
        final PartitionSpec spec;
        final Evaluator[] inclusive;
        final Evaluator[] strict;
        final ResidualEvaluator[] residuals;
        // whether a partly kept partition can be interpolated: a range on a column the spec has the range of
        final boolean[] interpolable;
        final List<Integer> sources;
        // the comparisons of a STRING column cast to a date (null for the others), the position of the column's identity
        // field (-1 without one), and the shares by value: a value repeats over the other partition fields
        final IcebergStringDateConjunct[] stringDates;
        final int[] stringDatePositions;
        final List<Map<Object, Double>> stringDateShares = new ArrayList<>();

        SpecEvaluators(PartitionSpec spec, List<Candidate> candidates) {
            this.spec = spec;
            int n = candidates.size();
            inclusive = new Evaluator[n];
            strict = new Evaluator[n];
            residuals = new ResidualEvaluator[n];
            interpolable = new boolean[n];
            sources = IcebergPartitionSummary.rangeSources(spec);
            stringDates = new IcebergStringDateConjunct[n];
            stringDatePositions = new int[n];
            for (int i = 0; i < n; i++) {
                stringDates[i] = candidates.get(i).stringDate();
                stringDatePositions[i] = identityPosition(spec, candidates.get(i).fieldId());
                stringDateShares.add(new HashMap<>());
                Expression expression = candidates.get(i).expression();
                inclusive[i] = new Evaluator(spec.partitionType(),
                        Projections.inclusive(spec, true).project(expression), true);
                strict[i] = new Evaluator(spec.partitionType(),
                        Projections.strict(spec, true).project(expression), true);
                interpolable[i] = candidates.get(i).range() && sources.contains(candidates.get(i).fieldId());
            }
        }

        // The share of the partition's rows the i-th candidate keeps: 0 or 1 when it decides the partition, the share
        // of the partition's range otherwise, NaN when it cannot be interpolated.
        double fraction(int i, StructLike partition, IcebergPartitionSummary.Counts counts, Expression expression,
                        Set<Integer> interpolatedFieldIds) {
            if (stringDates[i] != null) {
                return stringDateShare(i, partition);
            }
            if (!inclusive[i].eval(partition)) {
                return 0;
            }
            if (strict[i].eval(partition)) {
                return 1;
            }
            if (!interpolable[i]) {
                return Double.NaN;
            }
            if (residuals[i] == null) {
                residuals[i] = ResidualEvaluator.of(spec, expression, true);
            }
            return IcebergRangeFraction.of(residuals[i].residualFor(partition),
                    partitionFile(spec, sources, partition, counts), spec, interpolatedFieldIds);
        }

        // 0 or 1 by the partition's value of the column, NaN when the spec or the value does not tell.
        private double stringDateShare(int i, StructLike partition) {
            if (stringDatePositions[i] < 0) {
                return Double.NaN;
            }
            Object value = partition.get(stringDatePositions[i], Object.class);
            if (value == null) {
                return 0;
            }
            return stringDateShares.get(i).computeIfAbsent(value, v -> {
                Integer compared = stringDates[i].compare(v);
                return compared == null ? Double.NaN : stringDates[i].keeps(compared) ? 1.0 : 0.0;
            });
        }

        private static int identityPosition(PartitionSpec spec, int fieldId) {
            List<PartitionField> fields = spec.fields();
            for (int p = 0; p < fields.size(); p++) {
                if (fields.get(p).sourceId() == fieldId && fields.get(p).transform().isIdentity()) {
                    return p;
                }
            }
            return -1;
        }

        // The share of the partition's rows several ranges on one column keep together, each keeping it in part.
        // Bound per call: only the partitions at the ends of a range get here.
        double jointFraction(List<Integer> indexes, StructLike partition, IcebergPartitionSummary.Counts counts,
                             List<Candidate> candidates) {
            Expression joint = org.apache.iceberg.expressions.Expressions.alwaysTrue();
            for (int i : indexes) {
                joint = org.apache.iceberg.expressions.Expressions.and(joint, candidates.get(i).expression());
            }
            return IcebergRangeFraction.of(ResidualEvaluator.of(spec, joint, true).residualFor(partition),
                    partitionFile(spec, sources, partition, counts), spec, new HashSet<>());
        }
    }

    // The count over the partitions of the summary, within the planning budget of the scan's metadata statistics
    // (iceberg_scan_stats_planning_budget_ms): a count predicted above it is not started, one running past it by half
    // again gives up, and the scan counts over the manifests instead. Null then, and with a budget of 0.
    private static Count partitionCount(ScanStatsRequest request, IcebergPartitionSummary summary,
                                        org.apache.iceberg.Table nativeTable, List<Candidate> candidates, String key,
                                        String queryKey, boolean[] counted) {
        String trace = traceKey(request);
        long budgetMs = planningBudgetMs();
        if (budgetMs == 0) {
            Tracers.record(Tracers.Module.EXTERNAL, trace + ".partitions", "planning budget 0");
            return null;
        }
        Count count = summary.counts.get(key);
        if (count != null) {
            return count;
        }
        ExternalScanStatsCache queryCache = request.session() == null ? null
                : request.session().getExternalScanStatsCache();
        if (queryCache != null && queryCache.timedOut(queryKey, budgetMs)) {
            Tracers.record(Tracers.Module.EXTERNAL, trace + ".partitions",
                    "ran out of the planning budget earlier in the query");
            return null;
        }
        long deadlineNanos = Long.MAX_VALUE;
        if (budgetMs > 0) {
            long predictedNanos = predictedNanos(summary, candidates);
            if (predictedNanos > TimeUnit.MILLISECONDS.toNanos(budgetMs)) {
                Tracers.record(Tracers.Module.EXTERNAL, trace + ".partitions", "predicted "
                        + TimeUnit.NANOSECONDS.toMillis(predictedNanos) + " ms over the budget of " + budgetMs + " ms");
                return null;
            }
            deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(budgetMs * 3 / 2);
        }
        // counted outside the map so a long count of one predicate holds no other: two scans asking for the same new
        // predicate at once may both count it
        counted[0] = true;
        count = countPartitions(summary, nativeTable.specs(), candidates, deadlineNanos);
        if (count == null) {
            Tracers.record(Tracers.Module.EXTERNAL, trace + ".partitions", "ran past the planning budget of "
                    + budgetMs + " ms");
            if (queryCache != null) {
                queryCache.rememberTimedOut(queryKey, budgetMs);
            }
            return null;
        }
        long bytes = bytes(key, count);
        if (bytes > summary.maxCountBytes) {
            // larger than the whole reserve of the summary: used once, not kept
            return count;
        }
        // the clearing and the accounting under one lock, so a count added while the map is cleared is not left
        // uncharged; lookups take no lock
        synchronized (summary.counts) {
            Count raced = summary.counts.get(key);
            if (raced != null) {
                return raced;
            }
            if (summary.countBytes.get() + bytes > summary.maxCountBytes) {
                summary.counts.clear();
                summary.countBytes.set(0);
            }
            summary.counts.put(key, count);
            summary.countBytes.addAndGet(bytes);
        }
        return count;
    }

    // The estimated heap size of a cached count and its key: the key, the applied and interpolated conjunct keys
    // (each a part of the key), the identity NDVs, and the objects around them.
    static long bytes(String key, Count count) {
        long bytes = 256 + key.length();
        for (String conjunct : count.applied()) {
            bytes += 64 + conjunct.length();
        }
        for (String conjunct : count.estimated()) {
            bytes += 64 + conjunct.length();
        }
        return bytes + 64L * count.identityNdv().size();
    }

    // What a count over the summary's partitions is predicted to take: each pass evaluates every conjunct on every
    // partition with rows.
    static long predictedNanos(IcebergPartitionSummary summary, List<Candidate> candidates) {
        return 2L * summary.liveKeys.length * Math.max(1, candidates.size()) * NANOS_PER_PARTITION_CONJUNCT;
    }

    // The count over the partitions of the summary.
    // Null when it runs past the deadline (System.nanoTime()), checked every DEADLINE_CHECK_INTERVAL partitions.
    static Count countPartitions(IcebergPartitionSummary summary, Map<Integer, PartitionSpec> specs,
                                 List<Candidate> candidates, long deadlineNanos) {
        int n = candidates.size();
        Map<Integer, SpecEvaluators> evaluators = new HashMap<>();
        summary.partitions.keySet().forEach(specId -> evaluators.put(specId,
                new SpecEvaluators(specs.get(specId), candidates)));
        // first pass: a candidate some partition does not decide and cannot interpolate is not owned
        boolean[] owned = new boolean[n];
        java.util.Arrays.fill(owned, true);
        Set<Integer> scratch = new HashSet<>();
        int[] specIds = summary.liveSpecIds;
        StructLike[] keys = summary.liveKeys;
        IcebergPartitionSummary.Counts[] counts = summary.liveCounts;
        long units = keys.length;
        for (int p = 0; p < keys.length; p++) {
            if (pastDeadline(p, deadlineNanos)) {
                return null;
            }
            SpecEvaluators evaluator = evaluators.get(specIds[p]);
            for (int i = 0; i < n; i++) {
                if (owned[i] && Double.isNaN(evaluator.fraction(i, keys[p], counts[p],
                        candidates.get(i).expression(), scratch))) {
                    owned[i] = false;
                }
            }
        }
        // second pass: the rows the owned candidates keep
        double rows = 0;
        long kept = 0;
        boolean[] estimated = new boolean[n];
        Set<Integer> matchedSpecs = new HashSet<>();
        Map<Integer, Set<Object>> identityValues = new HashMap<>();
        for (int p = 0; p < keys.length; p++) {
            if (pastDeadline(p, deadlineNanos)) {
                return null;
            }
            SpecEvaluators evaluator = evaluators.get(specIds[p]);
            StructLike key = keys[p];
            double fraction = 1;
            // the owned conjuncts that keep the partition in part, by the column they range over
            Map<Integer, List<Integer>> partial = null;
            for (int i = 0; i < n && fraction > 0; i++) {
                if (!owned[i]) {
                    continue;
                }
                double share = evaluator.fraction(i, key, counts[p], candidates.get(i).expression(), scratch);
                if (share <= 0) {
                    fraction = 0;
                } else if (share < 1) {
                    estimated[i] = true;
                    if (partial == null) {
                        partial = new HashMap<>();
                    }
                    partial.computeIfAbsent(candidates.get(i).fieldId(), id -> new ArrayList<>()).add(i);
                }
            }
            if (fraction <= 0) {
                continue;
            }
            if (partial != null) {
                for (List<Integer> sameColumn : partial.values()) {
                    // the ranges of one column are interpolated together: `ts >= a AND ts < b` keeps their overlap
                    fraction *= sameColumn.size() == 1
                            ? evaluator.fraction(sameColumn.get(0), key, counts[p],
                                    candidates.get(sameColumn.get(0)).expression(), scratch)
                            : evaluator.jointFraction(sameColumn, key, counts[p], candidates);
                }
            }
            if (fraction <= 0 || Double.isNaN(fraction)) {
                continue;
            }
            rows += fraction * counts[p].liveRows();
            kept++;
            matchedSpecs.add(specIds[p]);
            addIdentityValues(evaluator.spec, key, identityValues);
        }
        Set<String> appliedKeys = new HashSet<>();
        Set<String> estimatedKeys = new HashSet<>();
        for (int i = 0; i < n; i++) {
            if (owned[i]) {
                appliedKeys.add(candidates.get(i).key());
            }
            if (estimated[i]) {
                estimatedKeys.add(candidates.get(i).key());
            }
        }
        // the identity values of the kept partitions are the column's values in the scan only when every kept
        // partition is kept whole, under one spec, and no position or equality delete (not subtracted) may have deleted
        // all rows of a value
        Map<Integer, Long> identityNdv = new HashMap<>();
        if (matchedSpecs.size() <= 1 && estimatedKeys.isEmpty() && summary.unsubtractedDeleteFiles == 0) {
            identityValues.forEach((id, values) -> {
                if (values != null && !values.isEmpty()) {
                    identityNdv.put(id, (long) values.size());
                }
            });
        }
        return new Count(Unit.PARTITION, rows, Set.copyOf(appliedKeys), Set.copyOf(estimatedKeys),
                Map.copyOf(identityNdv), units, kept);
    }

    private static boolean pastDeadline(int partition, long deadlineNanos) {
        return deadlineNanos != Long.MAX_VALUE && partition % DEADLINE_CHECK_INTERVAL == 0
                && System.nanoTime() > deadlineNanos;
    }

    private static void addIdentityValues(PartitionSpec spec, StructLike partition,
                                          Map<Integer, Set<Object>> identityValues) {
        List<PartitionField> fields = spec.fields();
        for (int i = 0; i < fields.size(); i++) {
            PartitionField field = fields.get(i);
            Object value = partition.get(i, Object.class);
            if (!field.transform().isIdentity() || value == null) {
                continue;
            }
            // null: too many values to keep
            if (identityValues.containsKey(field.sourceId()) && identityValues.get(field.sourceId()) == null) {
                continue;
            }
            Set<Object> values = identityValues.computeIfAbsent(field.sourceId(), id -> new HashSet<>());
            values.add(value);
            if (values.size() > MAX_IDENTITY_VALUES) {
                identityValues.put(field.sourceId(), null);
            }
        }
    }

    // The count over the manifests of the snapshot's manifest list: a manifest is a unit whose partition summary
    // decides an identity conjunct or not (IcebergManifestConjuncts). Null when a manifest has no row counts.
    private static boolean isZero(Integer count) {
        return count != null && count == 0;
    }

    static Count countManifests(IcebergTable table, Snapshot snapshot, List<Candidate> candidates, long budgetMs) {
        return countManifests(table, snapshot, candidates, budgetMs, TRACE);
    }

    // The trace key of an estimate: suffixed by its number in the statement, so the scans of one query keep theirs.
    private static String traceKey(ScanStatsRequest request) {
        return request.estimateId() > 0 ? TRACE + "." + request.estimateId() : TRACE;
    }

    static Count countManifests(IcebergTable table, Snapshot snapshot, List<Candidate> candidates, long budgetMs,
                                String trace) {
        org.apache.iceberg.Table nativeTable = table.getNativeTable();
        List<ScalarOperator> conjuncts = candidates.stream().map(Candidate::conjunct).collect(Collectors.toList());
        List<ScalarOperator> accepted = IcebergManifestConjuncts.accepted(table, conjuncts);
        IcebergManifestConjuncts decision = IcebergManifestConjuncts.of(nativeTable, accepted);
        List<ManifestFile> manifests = snapshot.dataManifests(nativeTable.io());
        // with a budget, conjuncts on more manifests than it allows deciding are left to the optimizer; 0 (manifest
        // units only) and a negative budget do not limit it
        // an IN list is bound and evaluated value by value: each value weighs as a conjunct
        long weight = accepted.stream().mapToLong(conjunct -> conjunct instanceof InPredicateOperator
                ? Math.max(1, conjunct.getChildren().size() - 1) : 1).sum();
        long predictedNanos = 2L * manifests.size() * weight * NANOS_PER_MANIFEST_CONJUNCT;
        if (budgetMs > 0 && predictedNanos > TimeUnit.MILLISECONDS.toNanos(budgetMs)) {
            Tracers.record(Tracers.Module.EXTERNAL, trace + ".manifests", "predicted "
                    + TimeUnit.NANOSECONDS.toMillis(predictedNanos) + " ms over the budget of " + budgetMs
                    + " ms: conjuncts left to the optimizer");
            accepted = List.of();
            decision = IcebergManifestConjuncts.of(nativeTable, accepted);
        }
        long[] manifestRows = new long[manifests.size()];
        for (int m = 0; m < manifests.size(); m++) {
            ManifestFile manifest = manifests.get(m);
            Long added = manifest.addedRowsCount();
            Long existing = manifest.existingRowsCount();
            // a missing row count stands for zero rows only when its file count says there are no files; a manifest
            // listed inline by an old v1 snapshot has neither, and the count is not known then
            if ((added == null && !isZero(manifest.addedFilesCount()))
                    || (existing == null && !isZero(manifest.existingFilesCount()))) {
                return null;
            }
            manifestRows[m] = (added == null ? 0 : added) + (existing == null ? 0 : existing);
        }
        int n = accepted.size();
        boolean[] owned = new boolean[n];
        java.util.Arrays.fill(owned, true);
        long units = 0;
        for (int m = 0; m < manifests.size(); m++) {
            if (manifestRows[m] == 0) {
                continue;
            }
            units++;
            for (int i = 0; i < n; i++) {
                if (owned[i] && decision.truth(manifests.get(m), i) == IcebergManifestConjuncts.Truth.UNKNOWN) {
                    owned[i] = false;
                }
            }
        }
        double rows = 0;
        long kept = 0;
        for (int m = 0; m < manifests.size(); m++) {
            if (manifestRows[m] == 0) {
                continue;
            }
            boolean keep = true;
            for (int i = 0; i < n && keep; i++) {
                keep = !owned[i] || decision.truth(manifests.get(m), i) == IcebergManifestConjuncts.Truth.TRUE;
            }
            if (keep) {
                rows += manifestRows[m];
                kept++;
            }
        }
        Set<String> appliedKeys = new HashSet<>();
        for (int i = 0; i < n; i++) {
            if (owned[i]) {
                ScalarOperator conjunct = accepted.get(i);
                candidates.stream().filter(c -> c.conjunct() == conjunct).findFirst()
                        .ifPresent(c -> appliedKeys.add(c.key()));
            }
        }
        return new Count(Unit.MANIFEST, rows, Set.copyOf(appliedKeys), Set.of(), Map.of(), units, kept);
    }

    // A partition as one data file: its rows, and the bounds and NULL counts of its range-partitioned columns.
    private static DataFile partitionFile(PartitionSpec spec, List<Integer> sources, StructLike partition,
                                          IcebergPartitionSummary.Counts counts) {
        Map<Integer, ByteBuffer> lower = new HashMap<>();
        Map<Integer, ByteBuffer> upper = new HashMap<>();
        Map<Integer, Long> nulls = new HashMap<>();
        for (int i = 0; i < sources.size(); i++) {
            int source = sources.get(i);
            nulls.put(source, counts.nulls[i]);
            if (!counts.boundsMissing && counts.lo[i] != null && counts.hi[i] != null) {
                org.apache.iceberg.types.Type type = spec.schema().findType(source);
                lower.put(source, Conversions.toByteBuffer(type, counts.lo[i]));
                upper.put(source, Conversions.toByteBuffer(type, counts.hi[i]));
            }
        }
        return DataFiles.builder(spec)
                .withPath("partition-summary")
                .withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(1)
                .withPartition(partition)
                .withMetrics(new Metrics(counts.liveRows(), null, null, nulls, null, lower, upper))
                .build();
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
        return null;
    }
}
