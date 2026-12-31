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

package com.starrocks.connector;

import com.google.common.annotations.VisibleForTesting;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.PartitionExpressionEvaluator;
import com.starrocks.type.Type;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;

/**
 * StarRocks-side residual partition pruning for STRING partition columns compared against a temporal value.
 *
 * <p>When a query compares a STRING partition column with a DATE/DATETIME value, binary-predicate coercion
 * wraps the column in a cast, e.g. {@code CAST(c AS DATETIME) = '2020-06-14 00:00:00'}. The backend evaluates
 * this in the DATETIME domain (parses the string then compares). Several connectors' native predicate
 * pushdown, however, only compare the column in its declared STRING type: they unwrap the cast and render the
 * temporal constant back to a string ({@code '2020-06-14 00:00:00'}), which never equals a {@code 'yyyy-MM-dd'}
 * partition value, so every data file is pruned and the query wrongly returns empty.
 *
 * <p>To keep pruning consistent with the backend filter, such conjuncts are kept out of the pushed predicate
 * (classified by {@link com.starrocks.sql.optimizer.rewrite.ExternalScanPredicates#splitStringPartitionCast})
 * and evaluated here against each file's partition values, reusing StarRocks' own {@code CAST(VARCHAR AS
 * DATETIME)} folding (identical parsing semantics to the backend). A file is dropped only when a residual
 * conjunct definitively folds to {@code false}; anything indeterminate (unfoldable, parse failure, non-boolean)
 * keeps the file, so the pruning can only ever be more conservative than the backend filter (never unsound).
 *
 * <p>The same evaluation serves other deterministic conjuncts on identity partition columns that the native
 * engine cannot evaluate, e.g. {@code CAST(concat(year, month, day) AS INT) = 20260901} (see
 * {@link com.starrocks.sql.optimizer.rewrite.ExternalScanPredicates#splitPartitionResidual}). A column of such a
 * conjunct is bound to its partition value as a constant of the column's type (see {@link #isBindableType}).
 *
 * <p>The connector supplies the identity string partition column names and, per file, the raw string partition
 * values; the evaluation logic here is connector agnostic.
 */
public class PartitionCastPredicatePruner {
    private static final Logger LOG = LogManager.getLogger(PartitionCastPredicatePruner.class);

    // the partition value that stands for NULL, see bind
    private static final String PARTITION_NULL_VALUE = "null";

    // a date or datetime without a time zone, which the FE applies and the backend ignores
    private static final Pattern PLAIN_TEMPORAL = Pattern.compile(
            "[0-9]{4}-[0-9]{2}-[0-9]{2}([ T][0-9]{2}:[0-9]{2}:[0-9]{2}(\\.[0-9]{1,6})?)?");

    private PartitionCastPredicatePruner() {
    }

    /**
     * Returns {@code true} if the partition (given as column name -> raw string value) may satisfy the residual
     * conjuncts, i.e. no conjunct definitively evaluates to {@code false}. Any conjunct that cannot be folded to
     * a boolean constant (parse failure, unbound reference, etc.) is treated as a possible match.
     *
     * <p>A NULL partition value ({@code null} under the column's name) is bound as a typed NULL when the conjunct
     * {@link PartitionExpressionEvaluator#propagatesNull propagates} it, else it keeps the file; so does a column
     * without an entry.
     *
     * @param partitionValues column name (any case) -> raw partition string value.
     */
    public static boolean partitionMayMatch(List<ScalarOperator> residualConjuncts,
                                            Map<String, String> partitionValues) {
        return residualConjuncts.isEmpty() || mayMatch(residualConjuncts, lowerCaseNames(partitionValues));
    }

    // lowerValues: lower-cased column name -> raw value. A column without an entry is unknown and keeps the file; an
    // entry with a null value is a NULL partition value.
    private static boolean mayMatch(List<ScalarOperator> residualConjuncts, Map<String, String> lowerValues) {
        for (ScalarOperator conjunct : residualConjuncts) {
            Map<ColumnRefOperator, ConstantOperator> binding = new HashMap<>();
            boolean allBound = true;
            boolean bindNull = PartitionExpressionEvaluator.propagatesNull(conjunct);
            for (ColumnRefOperator ref : conjunct.getColumnRefs()) {
                String name = ref.getName().toLowerCase(Locale.ROOT);
                String raw = lowerValues.get(name);
                ConstantOperator value = raw == null && bindNull && lowerValues.containsKey(name)
                        && isBindableType(ref.getType()) ? ConstantOperator.createNull(ref.getType()) : bind(ref, raw);
                if (value == null) {
                    allBound = false;
                    break;
                }
                binding.put(ref, value);
            }
            // Cannot bind every reference to a partition value: be conservative and keep the file.
            if (allBound && Boolean.FALSE.equals(foldResidual(conjunct, binding))) {
                return false;
            }
        }
        return true;
    }

    private static Map<String, String> lowerCaseNames(Map<String, String> partitionValues) {
        Map<String, String> lowerValues = new HashMap<>();
        partitionValues.forEach((name, value) -> lowerValues.put(name.toLowerCase(Locale.ROOT), value));
        return lowerValues;
    }

    /**
     * {@link #partitionMayMatch} for the files of one scan: the residual conjuncts are folded once per distinct tuple
     * of the partition values they reference, not once per file.
     */
    public static final class ResidualMatcher {
        // Past this many tuples the conjuncts are folded per file again, so the memory of one scan stays bounded.
        private static final int MAX_CACHED_TUPLES = 10000;

        private final List<ScalarOperator> residualConjuncts;
        private final Set<String> referencedColumns = new HashSet<>();
        // referenced column (lower case) -> raw value, to the result. Files may be pulled by different threads.
        private final Map<Map<String, String>, Boolean> results = new ConcurrentHashMap<>();

        public ResidualMatcher(List<ScalarOperator> residualConjuncts) {
            this.residualConjuncts = residualConjuncts;
            for (ScalarOperator conjunct : residualConjuncts) {
                for (ColumnRefOperator ref : conjunct.getColumnRefs()) {
                    referencedColumns.add(ref.getName().toLowerCase(Locale.ROOT));
                }
            }
        }

        public boolean mayMatch(Map<String, String> partitionValues) {
            if (residualConjuncts.isEmpty()) {
                return true;
            }
            Map<String, String> tuple = lowerCaseNames(partitionValues);
            tuple.keySet().retainAll(referencedColumns);
            Boolean result = results.get(tuple);
            if (result == null) {
                result = PartitionCastPredicatePruner.mayMatch(residualConjuncts, tuple);
                if (results.size() < MAX_CACHED_TUPLES) {
                    results.put(tuple, result);
                }
            }
            return result;
        }

        @VisibleForTesting
        int cachedTuples() {
            return results.size();
        }
    }

    /**
     * Whether a partition column of {@code type} can be bound to its partition value: a string column to the value
     * itself, an integer or DATE column to the value parsed in its canonical form ({@code 42}, {@code 2026-09-01}).
     * Other types (e.g. TIMESTAMP, whose partition value depends on the writer's time zone) are not bound.
     */
    public static boolean isBindableType(Type type) {
        return type.isStringType() || type.isTinyint() || type.isSmallint() || type.isInt() || type.isBigint()
                || type.isDate();
    }

    // The constant a column reference stands for in a partition with raw value `value`, or null when it cannot be
    // bound (no value, i.e. a NULL partition; an unsupported type; a value that does not parse), which keeps the file.
    private static ConstantOperator bind(ColumnRefOperator ref, String value) {
        return bindValue(ref.getType(), value);
    }

    /**
     * The constant a partition column of {@code type} stands for in a partition with raw value {@code value}, or
     * null when it cannot be bound: no value or {@code 'null'} (a NULL partition, see {@link #isNullPartitionValue}),
     * an unsupported type, a value that does not parse.
     */
    public static ConstantOperator bindValue(Type type, String value) {
        // 'null' stands for a NULL partition value in the Delta Lake and Iceberg partition keys (DeltaLakeTable /
        // IcebergApiConverter.PARTITION_NULL_VALUE; the Delta Lake scanner reads it as NULL), so binding it as the
        // string 'null' could fold differently from the scanner: keep the file.
        if (isNullPartitionValue(value)) {
            return null;
        }
        if (type.isStringType()) {
            return ConstantOperator.createVarchar(value);
        }
        try {
            if (type.isTinyint() || type.isSmallint() || type.isInt() || type.isBigint()) {
                return ConstantOperator.createVarchar(value).castTo(type).orElse(null);
            }
            if (type.isDate()) {
                return ConstantOperator.createDate(LocalDate.parse(value).atStartOfDay());
            }
        } catch (RuntimeException e) {
            LOG.debug("partition value {} does not parse as {}, keep file", value, type, e);
        }
        return null;
    }

    /** Whether a raw partition value stands for NULL: none, or {@code 'null'}, which the scanner reads as NULL. */
    public static boolean isNullPartitionValue(String value) {
        return value == null || PARTITION_NULL_VALUE.equals(value);
    }

    /**
     * Whether {@link #partitionDefinitelyMatches} can decide {@code conjunct} at all. In an AND / OR / NOT, a
     * predicate whose FE folding can differ from the backend (e.g. {@code lower(q) = 'ä'}) leaves it undecided for
     * every partition.
     */
    public static boolean isDecidable(ScalarOperator conjunct) {
        if (!(conjunct instanceof CompoundPredicateOperator)) {
            return true;
        }
        return conjunct.getChildren().stream().allMatch(child -> child instanceof CompoundPredicateOperator
                ? isDecidable(child)
                : isTemporalCastPredicate(child) || PartitionExpressionEvaluator.isFoldSafe(child));
    }

    // Folds a residual conjunct with its columns bound to the partition values: null when it is undecided. The
    // predicates under an AND / OR / NOT must all fold as the backend evaluates them, since any of them can decide it.
    private static Boolean foldResidual(ScalarOperator conjunct, Map<ColumnRefOperator, ConstantOperator> binding) {
        if (conjunct instanceof CompoundPredicateOperator && !foldsAsBackend(conjunct, binding)) {
            return null;
        }
        return PartitionExpressionEvaluator.fold(conjunct, binding);
    }

    private static boolean foldsAsBackend(ScalarOperator predicate, Map<ColumnRefOperator, ConstantOperator> binding) {
        if (predicate instanceof CompoundPredicateOperator) {
            return predicate.getChildren().stream().allMatch(child -> foldsAsBackend(child, binding));
        }
        if (isTemporalCastPredicate(predicate)) {
            return predicate.getColumnRefs().stream().map(binding::get)
                    .allMatch(value -> value.isNull() || PLAIN_TEMPORAL.matcher(value.getVarchar()).matches());
        }
        return PartitionExpressionEvaluator.evaluateConstant(predicate, binding) != null;
    }

    // A comparison, IN or IS NULL over casts of string columns to DATE / DATETIME and temporal constants.
    private static boolean isTemporalCastPredicate(ScalarOperator predicate) {
        if (!(predicate instanceof BinaryPredicateOperator || predicate instanceof InPredicateOperator
                || predicate instanceof IsNullPredicateOperator)) {
            return false;
        }
        return predicate.getChildren().stream().allMatch(child -> asTemporalConstant(child) != null
                || (child instanceof CastOperator && (child.getType().isDate() || child.getType().isDatetime())
                && child.getChild(0) instanceof ColumnRefOperator && child.getChild(0).getType().isStringType()));
    }

    /**
     * Returns {@code true} only if EVERY residual conjunct definitively folds to {@code true} for the given
     * partition values. This is the inverse of {@link #partitionMayMatch}: metadata-level DELETE may drop a whole
     * partition/file only when all of its rows definitely match, so anything indeterminate (an unbound reference,
     * a parse failure, a non-boolean or {@code null} fold, or a definite {@code false}) makes this return
     * {@code false} - an indeterminate partition is never deleted.
     *
     * @param partitionValues column name (any case) -> raw partition string value.
     */
    public static boolean partitionDefinitelyMatches(List<ScalarOperator> residualConjuncts,
                                                     Map<String, String> partitionValues) {
        if (residualConjuncts.isEmpty()) {
            return true;
        }
        Map<String, String> lowerValues = new HashMap<>();
        for (Map.Entry<String, String> entry : partitionValues.entrySet()) {
            if (entry.getValue() != null) {
                lowerValues.put(entry.getKey().toLowerCase(Locale.ROOT), entry.getValue());
            }
        }
        for (ScalarOperator conjunct : residualConjuncts) {
            Map<ColumnRefOperator, ConstantOperator> replaceMap = new HashMap<>();
            for (ColumnRefOperator ref : conjunct.getColumnRefs()) {
                ConstantOperator value = bind(ref, lowerValues.get(ref.getName().toLowerCase(Locale.ROOT)));
                if (value == null) {
                    // Cannot bind every reference to a partition value -> not a definite match -> do not delete.
                    return false;
                }
                replaceMap.put(ref, value);
            }
            Boolean result = foldResidual(conjunct, replaceMap);
            if (result == null || !result) {
                // Indeterminate or definitely false -> not a definite match -> do not delete.
                return false;
            }
        }
        return true;
    }

    /**
     * Coarse manifest/partition-group level check for the residual conjuncts, given each referenced column's
     * temporal value range {@code [min, max]} (parsed from the group's partition summary). Returns {@code false}
     * only when some residual conjunct provably cannot be satisfied by ANY value within the ranges, so the group
     * can be pruned; returns {@code true} (keep) for anything it cannot decide. This never prunes a group that
     * might contain a match, so the resulting row-count estimate stays a safe over-estimate.
     *
     * @param partitionDateRanges column name (any case) -> [minDate, maxDate] for the group.
     */
    public static boolean rangeMayMatch(List<ScalarOperator> residualConjuncts,
                                        Map<String, LocalDateTime[]> partitionDateRanges) {
        Map<String, LocalDateTime[]> lowerRanges = new HashMap<>();
        for (Map.Entry<String, LocalDateTime[]> entry : partitionDateRanges.entrySet()) {
            lowerRanges.put(entry.getKey().toLowerCase(Locale.ROOT), entry.getValue());
        }
        for (ScalarOperator conjunct : residualConjuncts) {
            if (!conjunctMayMatchRange(conjunct, lowerRanges)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether {@link #rangeMayMatch} can prune a group with this conjunct, i.e. it has the
     * {@code CAST(<string col> AS DATETIME) <op> <temporal const>} shape with {@code op} one of {@code =, <, <=, >, >=}.
     * Any other residual conjunct keeps every group.
     */
    public static boolean isRangePrunable(ScalarOperator conjunct) {
        if (!(conjunct instanceof BinaryPredicateOperator)) {
            return false;
        }
        BinaryPredicateOperator bp = (BinaryPredicateOperator) conjunct;
        switch (bp.getBinaryType()) {
            case EQ:
            case LT:
            case LE:
            case GT:
            case GE:
                return temporalCastColumnName(bp.getChild(0)) != null && asTemporalConstant(bp.getChild(1)) != null;
            default:
                return false;
        }
    }

    // False only if the conjunct provably cannot be satisfied by any value within the ranges. Handles the simple
    // CAST(<string col>) <op> <temporal const> shape (column on the left); everything else keeps the group.
    private static boolean conjunctMayMatchRange(ScalarOperator conjunct, Map<String, LocalDateTime[]> lowerRanges) {
        if (!(conjunct instanceof BinaryPredicateOperator)) {
            return true;
        }
        BinaryPredicateOperator bp = (BinaryPredicateOperator) conjunct;
        String columnName = temporalCastColumnName(bp.getChild(0));
        ConstantOperator constant = asTemporalConstant(bp.getChild(1));
        if (columnName == null || constant == null) {
            return true;
        }
        LocalDateTime[] range = lowerRanges.get(columnName.toLowerCase(Locale.ROOT));
        if (range == null || range.length != 2 || range[0] == null || range[1] == null) {
            return true;
        }
        LocalDateTime lo = range[0];
        LocalDateTime hi = range[1];
        // The comparisons below assume an ordered range (lo <= hi). A caller may supply an inverted
        // range when min/max was computed in a different ordering domain than the parsed temporal
        // values (e.g. Iceberg's string-domain partition summary parsed back into dates for non
        // lexicographically-sortable date strings). Treat it as unknown and conservatively keep, so
        // pruning stays a safe over-estimate instead of silently under-counting.
        if (lo.isAfter(hi)) {
            return true;
        }
        LocalDateTime c = constant.getDatetime();
        // Does some value d in [lo, hi] satisfy (d <op> c)?
        switch (bp.getBinaryType()) {
            case EQ:
                return !c.isBefore(lo) && !c.isAfter(hi);
            case LT:
                return lo.isBefore(c);
            case LE:
                return !lo.isAfter(c);
            case GT:
                return hi.isAfter(c);
            case GE:
                return !hi.isBefore(c);
            default:
                return true;
        }
    }

    private static String temporalCastColumnName(ScalarOperator operator) {
        // Only DATETIME casts are range-pruned. CAST(col AS DATE) compares with day-truncation semantics,
        // but the manifest bounds/constant here are full LocalDateTimes; range-pruning such a cast could drop
        // a day-matching manifest (e.g. bound 2020-06-14T12:00 vs a midnight DATE constant), turning the safe
        // over-estimate into an under-estimate. So DATE casts are left unhandled here (conservatively kept).
        // string-vs-temporal binary predicates coerce to DATETIME, so a bare CAST(col AS DATE) only arises
        // from explicit user casts and is rare.
        if (operator instanceof CastOperator && operator.getType().isDatetime()) {
            ScalarOperator child = operator.getChild(0);
            if (child instanceof ColumnRefOperator && child.getType().isStringType()) {
                return ((ColumnRefOperator) child).getName();
            }
        }
        return null;
    }

    private static ConstantOperator asTemporalConstant(ScalarOperator operator) {
        if (operator instanceof ConstantOperator) {
            ConstantOperator constant = (ConstantOperator) operator;
            if (!constant.isNull() && (constant.getType().isDate() || constant.getType().isDatetime())) {
                return constant;
            }
        }
        return null;
    }
}
