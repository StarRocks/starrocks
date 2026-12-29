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

import com.starrocks.catalog.Column;
import com.starrocks.common.profile.Tracers;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.PartitionExpressionEvaluator;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.optimizer.statistics.scan.ExternalScanStatsCache;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsReportKey;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsRequest;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * The row count of a scan over the partitions of an {@link IdentityPartitionSummary}, without reading the table's
 * metadata. The partition conjuncts are evaluated by StarRocks itself on each partition's values (bound as constants
 * and folded, as the external partition pruning does), not by the table format's predicate conversion.
 * <p>
 * Each conjunct is either owned by the count or left whole to the optimizer, never shared: a conjunct that references
 * only partition columns and that every partition decides (keeps whole or drops) is applied, counted and reported
 * ({@link Statistics#getAppliedConjuncts()}); any other is not used at all, not even to drop a partition it decides.
 * Identity partitioning keeps exactly the rows of the partitions it keeps, so nothing is interpolated, except for the
 * partitions past the limit of a summary, which it folds into ranges of the first partition column: a range the
 * conjuncts keep in part is interpolated. A scan with a conjunct a range they do not drop leaves open is not counted.
 * <p>
 * The count is not cached: it is bounded by the planning budget and by {@link #MAX_DECISIONS}, and a count that runs
 * past the budget is not tried again over the same summary in the query.
 */
public final class IdentityPartitionCount {
    // the most IN values a conjunct may have to be counted
    private static final int MAX_IN_VALUES = 1000;
    // the work (comparisons, see Candidate#work) between two checks of the deadline
    private static final int DEADLINE_CHECK_INTERVAL = 1024;
    // what one unit of work is taken to cost, as evaluating one conjunct on one partition for the Iceberg summary
    private static final long NANOS_PER_PARTITION_CONJUNCT = 200;
    // the most decisions remembered by referenced values over all the candidates of a count
    private static final int MAX_MEMO_ENTRIES = 1 << 16;
    // the most decisions of a count (candidates times partitions, a byte each), whatever the planning budget
    private static final long MAX_DECISIONS = 4L << 20;

    // A count: its rows, the candidates it applied, and the distinct values of each partition column kept.
    private record Count(double rows, boolean[] applied, Map<String, Long> distinctValues, long partitions, long kept) {
    }

    // a conjunct the count may own: its printed form, the index in the summary's columns of each reference, and the
    // work of deciding it on one partition (an IN list compares each of its values)
    private record Candidate(ScalarOperator conjunct, String key, ColumnRefOperator[] refs, int[] columns) {
        int work() {
            return 1 + (conjunct instanceof InPredicateOperator ? conjunct.getChildren().size() - 1 : 0);
        }
    }

    private IdentityPartitionCount() {
    }

    /**
     * The statistics of a scan counted over the summary of {@code source}'s version, or meanwhile over the kept one of
     * an earlier version its lineage accepts; null when there is none or the count runs past {@code budgetMs}. Unless
     * the summary of the version is published it is asked for, to be built in the background. This is the whole flow of
     * a connector whose tables are partitioned by identity: the connector only decides which scans it counts and how a
     * summary is built.
     *
     * @param trace the trace key of the connector; the state of the summary goes to {@code trace + ".summary"}
     */
    public static Statistics countOrRequest(ScanStatsRequest request, IdentityPartitionSource source, long budgetMs,
                                            String trace) {
        ConnectorMetadataSummaryStore store = ConnectorMetadataSummaryStore.get();
        ConnectorMetadataSummaryStore.Lookup found = lookup(request, store, source.tableKey(), source.version(),
                source.lineage());
        if (found != null && !found.stale()) {
            Tracers.record(Tracers.Module.EXTERNAL, trace + ".summary", "published");
        } else if (source.notBuiltFor() != null) {
            Tracers.record(Tracers.Module.EXTERNAL, trace + ".summary", source.notBuiltFor());
        } else {
            ConnectorMetadataSummaryStore.Builder builder = source.builder().get();
            if (builder != null) {
                String notQueued = store.request(source.tableKey(), source.version(), source.name(), builder);
                Tracers.record(Tracers.Module.EXTERNAL, trace + ".summary", notQueued == null ? "requested"
                        : "not requested: " + notQueued);
            }
        }
        return found == null ? null : count(request, found, budgetMs, trace);
    }

    /**
     * The summary to count a scan of {@code version} over ({@link ConnectorMetadataSummaryStore#lookup}), the same one
     * for all the scans of a query (the first scan to ask decides); null when there is none.
     */
    public static ConnectorMetadataSummaryStore.Lookup lookup(ScanStatsRequest request,
                                                              ConnectorMetadataSummaryStore store, String tableKey,
                                                              long version, SummaryLineage lineage) {
        Supplier<Optional<ConnectorMetadataSummaryStore.Lookup>> lookup = () -> Optional.ofNullable(
                store.lookup(tableKey, version, lineage))
                .filter(found -> found.summary().identityPartitions() != null);
        ExternalScanStatsCache queryCache = request.session() == null ? null
                : request.session().getExternalScanStatsCache();
        return (queryCache == null ? lookup.get()
                : queryCache.pin("identityPartitionCount:" + tableKey + "@" + version, lookup)).orElse(null);
    }

    /**
     * The statistics of the scan counted over the summary {@code found}: as {@link #count(ScanStatsRequest,
     * IdentityPartitionSummary, long, String)}, without the NDVs of the partition columns when the summary is of an
     * earlier version (it misses the partitions appended since).
     */
    public static Statistics count(ScanStatsRequest request, ConnectorMetadataSummaryStore.Lookup found,
                                   long budgetMs, String trace) {
        IdentityPartitionSummary summary = found.summary().identityPartitions();
        if (!found.stale()) {
            return count(request, summary, budgetMs, trace);
        }
        // misses the rows appended since: better than none until the summary of the version is published
        Tracers.record(Tracers.Module.EXTERNAL, trace + ".stale", "summary of version " + summary.version() + ", "
                + found.commitsBehind() + " commits behind");
        Statistics statistics = count(request, summary, budgetMs, trace);
        return statistics == null ? null
                : Statistics.buildFrom(statistics).setVersionDistinctValues(Map.of()).build();
    }

    /**
     * The statistics of the scan counted over {@code summary}: the row count, the conjuncts it applied, the column
     * statistics unknown and the NDVs of the partition columns read for the version. Null when the count runs past
     * {@code budgetMs} by half again (a value of 0 or less sets no limit).
     *
     * @param trace the trace key of the connector
     */
    public static Statistics count(ScanStatsRequest request, IdentityPartitionSummary summary, long budgetMs,
                                   String trace) {
        long start = System.nanoTime();
        ExternalScanStatsCache queryCache = request.session() == null ? null
                : request.session().getExternalScanStatsCache();
        // a count over this summary ran past the budget earlier in the query: not tried again
        String timeoutKey = "identityPartitionCount:" + trace + "@" + summary.version();
        if (queryCache != null && queryCache.timedOut(timeoutKey, budgetMs)) {
            Tracers.record(Tracers.Module.EXTERNAL, trace, "ran past the planning budget earlier in the query");
            return null;
        }
        List<Candidate> candidates = candidates(request, summary);
        long decisions = (long) candidates.size() * (summary.values.length + summary.folded.size());
        if (decisions > MAX_DECISIONS) {
            Tracers.record(Tracers.Module.EXTERNAL, trace, candidates.size() + " conjuncts on "
                    + summary.values.length + " partitions: more than " + MAX_DECISIONS + " decisions");
            return null;
        }
        long predicted = predictedNanos(summary, candidates);
        if (budgetMs > 0 && predicted > TimeUnit.MILLISECONDS.toNanos(budgetMs)) {
            Tracers.record(Tracers.Module.EXTERNAL, trace, "predicted " + TimeUnit.NANOSECONDS.toMillis(predicted)
                    + " ms over the planning budget of " + budgetMs + " ms");
            return null;
        }
        long deadline = budgetMs > 0 ? System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(budgetMs * 3 / 2)
                : Long.MAX_VALUE;
        Count count = countPartitions(summary, candidates, deadline);
        if (count == null) {
            Tracers.record(Tracers.Module.EXTERNAL, trace, "ran past the planning budget of " + budgetMs + " ms");
            if (queryCache != null) {
                queryCache.rememberTimedOut(timeoutKey, budgetMs);
            }
            return null;
        }
        Count result = count;
        List<ScalarOperator> applied = new ArrayList<>();
        for (int i = 0; i < candidates.size(); i++) {
            if (count.applied()[i]) {
                applied.add(candidates.get(i).conjunct());
            }
        }
        Folded folded = null;
        if (!summary.folded.isEmpty()) {
            folded = applied.size() < candidates.size() ? null : countFolded(summary, candidates);
            if (folded == null) {
                Tracers.record(Tracers.Module.EXTERNAL, trace, "a conjunct is not decided on the partitions folded into "
                        + summary.folded.size() + " ranges");
                return null;
            }
        }
        boolean allCounted = folded == null || folded.kept() == 0;
        // the rows of partitions that were not read are estimates, whichever conjuncts keep them
        List<ScalarOperator> estimated = allCounted ? List.of()
                : summary.unreadPartitions() > 0 ? applied : folded.interpolated();
        long rows = Math.round(count.rows() + (folded == null ? 0 : folded.rows()));
        Tracers.record(Tracers.Module.EXTERNAL, trace, "PARTITION: " + rows + " rows in " + count.kept() + " of "
                + count.partitions() + " partitions, "
                + (folded == null ? "" : Math.round(folded.rows()) + " rows of them in " + folded.kept() + " of "
                + summary.folded.size() + " ranges of folded partitions ("
                + summary.unreadPartitions() + " not read), ") + applied.size() + " of " + candidates.size()
                + " conjuncts applied, counted in " + TimeUnit.NANOSECONDS.toMicros(System.nanoTime() - start)
                + " us");

        Map<ColumnRefOperator, Statistics.VersionNdv> versionNdv = new HashMap<>();
        Statistics.Builder builder = Statistics.builder().setOutputRowCount(Math.max(rows, 1))
                .setStatsSource(Statistics.StatsSource.TABLE_METADATA)
                .setRowCountGranularity(Statistics.RowCountGranularity.PARTITION)
                .setAppliedConjuncts(applied)
                .setEstimatedConjuncts(estimated);
        request.columns().forEach((ref, column) -> {
            builder.addColumnStatistic(ref, ColumnStatistic.unknown());
            Long ndv = result.distinctValues().get(column.getName().toLowerCase(Locale.ROOT));
            // the values of folded partitions are not known
            if (ndv != null && allCounted) {
                versionNdv.put(ref, Statistics.VersionNdv.exact(Math.max(ndv, 1)));
            }
        });
        return builder.setVersionDistinctValues(versionNdv).build();
    }

    // The rows the candidates keep of the folded partitions, the ranges kept, and the candidates that keep one in part.
    private record Folded(double rows, long kept, List<ScalarOperator> interpolated) {
    }

    // Null when a candidate leaves open what it keeps of a range the others do not drop.
    private static Folded countFolded(IdentityPartitionSummary summary, List<Candidate> candidates) {
        double rows = 0;
        long kept = 0;
        boolean[] interpolated = new boolean[candidates.size()];
        double[] shares = new double[candidates.size()];
        for (FoldedPartitions.Range<ConstantOperator> range : summary.folded) {
            double share = 1;
            boolean dropped = false;
            for (int i = 0; i < shares.length && !dropped; i++) {
                shares[i] = foldedShare(candidates.get(i), range, summary.columns.size());
                dropped = shares[i] == 0;
                share *= shares[i];
            }
            if (dropped) {
                continue;
            }
            if (Double.isNaN(share)) {
                return null;
            }
            rows += share * range.rows();
            kept++;
            for (int i = 0; i < shares.length; i++) {
                interpolated[i] |= shares[i] < 1;
            }
        }
        List<ScalarOperator> conjuncts = new ArrayList<>();
        for (int i = 0; i < interpolated.length; i++) {
            if (interpolated[i]) {
                conjuncts.add(candidates.get(i).conjunct());
            }
        }
        return new Folded(rows, kept, conjuncts);
    }

    // The share of the rows of a range the candidate keeps, NaN when it is not known. A range of one value of the first
    // partition column is decided as a partition is, its other values not bound. Of one of several values a comparison
    // of the column that keeps only one end keeps half (there are many ranges, so the ends weigh little), and an
    // equality its share of the values.
    private static double foldedShare(Candidate candidate, FoldedPartitions.Range<ConstantOperator> range,
                                      int columns) {
        if (range.isOneValue()) {
            ConstantOperator[] partition = new ConstantOperator[columns];
            Arrays.fill(partition, IdentityPartitionSummary.UNBOUND);
            partition[0] = range.least();
            Boolean decision = decide(candidate, partition, new HashMap<>(), new int[1]);
            return decision == null ? Double.NaN : decision ? 1 : 0;
        }
        ScalarOperator conjunct = candidate.conjunct();
        if (candidate.columns().length != 1 || candidate.columns()[0] != 0) {
            return Double.NaN;
        }
        Boolean least = decideDirectly(conjunct, range.least());
        Boolean greatest = decideDirectly(conjunct, range.greatest());
        if (least == null || greatest == null) {
            return Double.NaN;
        }
        if (conjunct instanceof BinaryPredicateOperator binary && binary.getBinaryType().isRange()) {
            return least.equals(greatest) ? (least ? 1 : 0) : 0.5;
        }
        if (conjunct instanceof IsNullPredicateOperator) {
            return least ? 1 : 0;
        }
        // =, <>, IN and NOT IN: the constants within the range, each taken for one of its values
        long within = conjunct.getChildren().stream().skip(1).map(ConstantOperator.class::cast)
                .filter(constant -> constant.compareTo(range.least()) >= 0
                        && constant.compareTo(range.greatest()) <= 0).distinct().count();
        double share = Math.min(1, (double) within / range.values());
        boolean negated = conjunct instanceof InPredicateOperator in ? in.isNotIn()
                : ((BinaryPredicateOperator) conjunct).getBinaryType() == BinaryType.NE;
        return negated ? 1 - share : share;
    }

    // The conjuncts the count may own: those referencing partition columns only, deterministic and folded by the FE
    // as by the backend (PartitionExpressionEvaluator.isFoldSafe), one of a kind.
    private static List<Candidate> candidates(ScanStatsRequest request, IdentityPartitionSummary summary) {
        if (request.predicate() == null || summary.columns.isEmpty()) {
            return List.of();
        }
        Map<String, Integer> indexes = new HashMap<>();
        for (int i = 0; i < summary.columns.size(); i++) {
            indexes.put(summary.columns.get(i), i);
        }
        List<Candidate> candidates = new ArrayList<>();
        Set<String> keys = new HashSet<>();
        for (ScalarOperator conjunct : Utils.extractConjuncts(request.predicate())) {
            if (conjunct.isNotEvalEstimate()
                    || (conjunct instanceof InPredicateOperator && conjunct.getChildren().size() - 1 > MAX_IN_VALUES)) {
                continue;
            }
            List<ColumnRefOperator> refs = conjunct.getColumnRefs().stream().distinct().toList();
            if (refs.isEmpty()) {
                continue;
            }
            int[] columns = new int[refs.size()];
            boolean partitionOnly = true;
            for (int i = 0; i < refs.size() && partitionOnly; i++) {
                Column column = request.columns().get(refs.get(i));
                Integer index = indexes.get((column != null ? column.getName() : refs.get(i).getName())
                        .toLowerCase(Locale.ROOT));
                partitionOnly = index != null;
                columns[i] = index == null ? -1 : index;
            }
            if (!partitionOnly || !PartitionExpressionEvaluator.isFoldSafe(conjunct)) {
                continue;
            }
            String key = key(conjunct);
            if (keys.add(key)) {
                candidates.add(new Candidate(conjunct, key, refs.toArray(new ColumnRefOperator[0]), columns));
            }
        }
        return candidates;
    }

    // What a count over the summary's partitions is predicted to take: each pass goes over every partition with every
    // candidate, an IN list comparing each of its values. A count predicted over the planning budget is not started,
    // which also bounds its decision matrix.
    private static long predictedNanos(IdentityPartitionSummary summary, List<Candidate> candidates) {
        long work = Math.max(1, candidates.stream().mapToLong(Candidate::work).sum());
        return 2L * (summary.values.length + summary.folded.size()) * work * NANOS_PER_PARTITION_CONJUNCT;
    }

    // The key a candidate is deduplicated by: its printed form followed by each constant, NULL or with its type and
    // length, so that a NULL and the string 'null', or string constants holding quotes or delimiters, cannot make two
    // conjuncts alike.
    static String key(ScalarOperator conjunct) {
        StringBuilder key = new StringBuilder(ScanStatsReportKey.print(conjunct));
        appendConstants(conjunct, key);
        return key.toString();
    }

    private static void appendConstants(ScalarOperator operator, StringBuilder key) {
        if (operator instanceof ConstantOperator constant) {
            if (constant.isNull()) {
                key.append("|NULL");
                return;
            }
            String text = String.valueOf(constant.getValue());
            key.append('|').append(constant.getType()).append(':').append(text.length()).append(':').append(text);
            return;
        }
        for (ScalarOperator child : operator.getChildren()) {
            appendConstants(child, key);
        }
    }

    // The count over the summary's partitions with the candidates every partition decides. Null past the deadline
    // (System.nanoTime()), checked every DEADLINE_CHECK_INTERVAL partitions.
    private static Count countPartitions(IdentityPartitionSummary summary, List<Candidate> candidates, long deadline) {
        int n = candidates.size();
        int partitions = summary.values.length;
        // the decision of each candidate on each partition: 1 keeps, 0 drops
        byte[][] decisions = new byte[n][partitions];
        boolean[] owned = new boolean[n];
        Arrays.fill(owned, true);
        List<Map<List<ConstantOperator>, Boolean>> memos = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            memos.add(new HashMap<>());
        }
        int[] memoEntries = new int[1];
        Work work = new Work(deadline);
        for (int p = 0; p < partitions; p++) {
            for (int i = 0; i < n; i++) {
                if (!owned[i]) {
                    continue;
                }
                if (work.add(candidates.get(i).work())) {
                    return null;
                }
                Boolean decision = decide(candidates.get(i), summary.values[p], memos.get(i), memoEntries);
                if (decision == null) {
                    owned[i] = false;
                } else {
                    decisions[i][p] = (byte) (decision ? 1 : 0);
                }
            }
        }
        double rows = 0;
        long kept = 0;
        // the distinct values of each column over the kept partitions, NULL apart
        List<Set<ConstantOperator>> distinct = new ArrayList<>();
        for (int c = 0; c < summary.columns.size(); c++) {
            distinct.add(new HashSet<>());
        }
        boolean[] boundColumn = new boolean[summary.columns.size()];
        Arrays.fill(boundColumn, true);
        for (int p = 0; p < partitions; p++) {
            if (work.add(n + summary.columns.size())) {
                return null;
            }
            boolean keep = true;
            for (int i = 0; i < n && keep; i++) {
                keep = !owned[i] || decisions[i][p] == 1;
            }
            if (!keep) {
                continue;
            }
            rows += summary.rows[p];
            kept++;
            ConstantOperator[] values = summary.values[p];
            for (int c = 0; c < values.length; c++) {
                if (values[c] == IdentityPartitionSummary.UNBOUND) {
                    boundColumn[c] = false;
                } else if (values[c] != null) {
                    distinct.get(c).add(values[c]);
                }
            }
        }
        if (work.past()) {
            return null;
        }
        // only columns whose kept values all bound: an unbound value could equal another
        Map<String, Long> distinctValues = new TreeMap<>();
        for (int c = 0; c < summary.columns.size(); c++) {
            if (boundColumn[c]) {
                distinctValues.put(summary.columns.get(c), (long) distinct.get(c).size());
            }
        }
        return new Count(rows, owned, distinctValues, partitions, kept);
    }

    // The work of a count, checked against its deadline (System.nanoTime()) every DEADLINE_CHECK_INTERVAL units.
    private static final class Work {
        private final long deadline;
        private long sinceCheck;

        Work(long deadline) {
            this.deadline = deadline;
        }

        // adds units of work; true when the deadline has passed
        boolean add(int units) {
            sinceCheck += units;
            if (sinceCheck < DEADLINE_CHECK_INTERVAL) {
                return false;
            }
            sinceCheck = 0;
            return past();
        }

        boolean past() {
            return deadline != Long.MAX_VALUE && System.nanoTime() > deadline;
        }
    }

    // The truth of a predicate on every row of a partition, in SQL's three values; a Java null where it is not decided.
    private enum Truth {
        TRUE, FALSE, UNKNOWN
    }

    // Whether every row of the partition satisfies the candidate (true), none does (false), or neither is certain
    // (null). Decided once per distinct tuple of the referenced values, while the memo has room.
    private static Boolean decide(Candidate candidate, ConstantOperator[] partition,
                                  Map<List<ConstantOperator>, Boolean> memo, int[] memoEntries) {
        ConstantOperator[] values = new ConstantOperator[candidate.columns().length];
        for (int i = 0; i < values.length; i++) {
            values[i] = partition[candidate.columns()[i]];
            if (values[i] == IdentityPartitionSummary.UNBOUND) {
                return null;
            }
        }
        List<ConstantOperator> tuple = Arrays.asList(values);
        if (memo.containsKey(tuple)) {
            return memo.get(tuple);
        }
        // NULL partition values are left out of the binding
        Map<ColumnRefOperator, ConstantOperator> binding = new HashMap<>();
        for (int i = 0; i < values.length; i++) {
            if (values[i] != null) {
                binding.put(candidate.refs()[i], values[i]);
            }
        }
        Truth truth = truth(candidate.conjunct(), binding);
        // a WHERE conjunct keeps no row that is UNKNOWN
        Boolean decision = truth == null ? null : truth == Truth.TRUE;
        if (memoEntries[0] < MAX_MEMO_ENTRIES) {
            memo.put(tuple, decision);
            memoEntries[0]++;
        }
        return decision;
    }

    // AND, OR and NOT combined from their operands in SQL's three-valued logic, as the backend evaluates them (the FE
    // constant folding does not fold a compound of constants); any other operator decided as a whole.
    private static Truth truth(ScalarOperator operator, Map<ColumnRefOperator, ConstantOperator> binding) {
        if (operator instanceof CompoundPredicateOperator compound) {
            if (compound.isNot()) {
                Truth child = truth(compound.getChild(0), binding);
                return child == null ? null : child == Truth.TRUE ? Truth.FALSE
                        : child == Truth.FALSE ? Truth.TRUE : Truth.UNKNOWN;
            }
            boolean and = compound.isAnd();
            boolean undecided = false;
            boolean unknown = false;
            for (ScalarOperator child : compound.getChildren()) {
                Truth truth = truth(child, binding);
                if (truth == null) {
                    undecided = true;
                } else if (truth == (and ? Truth.FALSE : Truth.TRUE)) {
                    return truth;
                } else if (truth == Truth.UNKNOWN) {
                    unknown = true;
                }
            }
            return undecided ? null : unknown ? Truth.UNKNOWN : and ? Truth.TRUE : Truth.FALSE;
        }
        List<ColumnRefOperator> refs = operator.getColumnRefs();
        if (refs.stream().anyMatch(ref -> !binding.containsKey(ref))) {
            return truthOnNull(operator);
        }
        if (containsNullConstant(operator)) {
            return null;
        }
        Boolean decision = refs.size() == 1 ? decideDirectly(operator, binding.get(refs.get(0))) : null;
        if (decision != null) {
            return decision ? Truth.TRUE : Truth.FALSE;
        }
        // folded, a NULL result (a division by zero, a cast that fails) is UNKNOWN, not FALSE: it matters under a NOT
        ConstantOperator folded = PartitionExpressionEvaluator.evaluateConstant(operator, binding);
        return folded == null ? null : folded.isNull() ? Truth.UNKNOWN
                : folded.getBoolean() ? Truth.TRUE : Truth.FALSE;
    }

    // A predicate on a partition whose value of a referenced column is NULL: a test of NULL is decided, a comparison
    // or IN list of the column itself is UNKNOWN; any other is not decided.
    private static Truth truthOnNull(ScalarOperator operator) {
        if (operator instanceof IsNullPredicateOperator isNull && isNull.getChild(0) instanceof ColumnRefOperator) {
            return isNull.isNotNull() ? Truth.FALSE : Truth.TRUE;
        }
        if (operator instanceof BinaryPredicateOperator binary
                && binary.getBinaryType() != BinaryType.EQ_FOR_NULL
                && (binary.getChild(0) instanceof ColumnRefOperator && binary.getChild(1) instanceof ConstantOperator
                || binary.getChild(1) instanceof ColumnRefOperator && binary.getChild(0) instanceof ConstantOperator)) {
            return Truth.UNKNOWN;
        }
        if (operator instanceof InPredicateOperator in && in.getChild(0) instanceof ColumnRefOperator
                && in.getChildren().stream().skip(1).allMatch(child -> child instanceof ConstantOperator)) {
            return Truth.UNKNOWN;
        }
        return null;
    }

    private static boolean containsNullConstant(ScalarOperator operator) {
        if (operator instanceof ConstantOperator constant) {
            return constant.isNull();
        }
        return operator.getChildren().stream().anyMatch(IdentityPartitionCount::containsNullConstant);
    }

    // The common shapes compared without folding: `column <op> constant`, `column [NOT] IN (constants)` and
    // `column IS [NOT] NULL`, with the constants of the column's type; null for any other, which is folded.
    private static Boolean decideDirectly(ScalarOperator conjunct, ConstantOperator value) {
        if (!comparable(value)) {
            return null;
        }
        if (conjunct instanceof IsNullPredicateOperator isNull && isNull.getChild(0) instanceof ColumnRefOperator) {
            return isNull.isNotNull();
        }
        if (conjunct instanceof BinaryPredicateOperator binary && binary.getChild(0) instanceof ColumnRefOperator
                && binary.getChild(1) instanceof ConstantOperator constant && sameType(constant, value)) {
            int compared = value.compareTo(constant);
            return switch (binary.getBinaryType()) {
                case EQ, EQ_FOR_NULL -> compared == 0;
                case NE -> compared != 0;
                case LT -> compared < 0;
                case LE -> compared <= 0;
                case GT -> compared > 0;
                case GE -> compared >= 0;
            };
        }
        if (conjunct instanceof InPredicateOperator in && in.getChild(0) instanceof ColumnRefOperator) {
            boolean found = false;
            for (int i = 1; i < in.getChildren().size(); i++) {
                if (!(in.getChild(i) instanceof ConstantOperator constant) || !sameType(constant, value)) {
                    return null;
                }
                found |= value.compareTo(constant) == 0;
            }
            return in.isNotIn() != found;
        }
        return null;
    }

    private static boolean sameType(ConstantOperator constant, ConstantOperator value) {
        if (constant.isNull() || !comparable(constant)) {
            return false;
        }
        return constant.getType().isStringType() ? value.getType().isStringType()
                : constant.getType().getPrimitiveType() == value.getType().getPrimitiveType();
    }

    // compareTo agrees with the backend: not for a non-ASCII string (UTF-16 against byte order), nor for the types
    // the FE folding does not take
    private static boolean comparable(ConstantOperator value) {
        if (value.getType().isFloatingPointType() || value.getType().isDecimalOfAnyVersion()) {
            return false;
        }
        if (value.getType().isStringType()) {
            String text = value.getVarchar();
            for (int i = 0; i < text.length(); i++) {
                if (text.charAt(i) > 0x7F) {
                    return false;
                }
            }
        }
        return true;
    }
}
