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

package com.starrocks.sql.optimizer.rewrite;

import com.google.common.collect.Lists;
import com.google.common.collect.Range;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PartitionInfo;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.RangePartitionInfo;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.profile.Tracers;
import com.starrocks.planner.PartitionColumnFilter;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.LiteralExprFactory;
import com.starrocks.sql.ast.expression.MaxLiteral;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.ColumnFilterConverter;
import com.starrocks.sql.optimizer.operator.logical.LogicalOlapScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.type.PrimitiveType;

import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Decides which conjuncts on the partition column a range-partitioned OLAP scan may drop once partition pruning
 * has chosen its partitions.
 *
 * <p>Pruning needs "every row the predicate accepts lies in a selected partition". Dropping a conjunct needs the
 * converse: "every row of the selected partitions satisfies the conjunct", the rows whose partition column is
 * NULL included. The partitions are known only by their bounds, so a conjunct is dropped only when every step
 * below shows its part of that, and it stays on the scan as soon as one step cannot. A partition layout, a column
 * type or a predicate shape that no step knows about therefore keeps its conjuncts.
 *
 * <ol>
 *   <li>The scan: a RANGE partition on a single column whose partition keys {@link #isSteppable} can step
 *       through.</li>
 *   <li>The conjunct: a bound on the partition column that {@link ColumnFilterConverter} turns into a range, not
 *       an IN list. A range that reaches the partition column through the partition expression, where the
 *       expression maps several values onto the bound's partition value, cannot cover a partition: the partition
 *       also holds the values that only map onto the bound. Equality is still let through, as it always has
 *       been.</li>
 *   <li>The bounds: of the partition key's type, and together covering the span of the selected partitions
 *       ({@link #coversLower}, {@link #coversUpper}).</li>
 *   <li>The scan again: a partition column that is also a distribution column keeps the conjuncts on the scan
 *       (bucket pruning reads them), and when the selected partitions hold the NULL partition values, the
 *       conjuncts left on the scan must still reject those rows ({@link #rejectsNullPartitionValue}).</li>
 * </ol>
 *
 * <p>Every conjunct that is kept for one of these reasons is reported to the optimizer trace.
 */
final class PartitionPredicateEliminator {
    enum KeepReason {
        NOT_A_RANGE_BOUND,
        IN_LIST,
        RANGE_MAPPED_THROUGH_PARTITION_EXPR,
        NO_BOUND,
        BOUND_TYPE_DIFFERS_FROM_PARTITION_KEY,
        BOUNDS_DO_NOT_COVER_SELECTED_PARTITIONS,
        NULL_PARTITION_VALUES_NOT_REJECTED,
    }

    /**
     * remaining: the conjuncts that stay on the scan. covered: the conjuncts that the selected partitions satisfy.
     * They are left out of remaining, except when the partition column is a distribution column.
     */
    record Decision(ScalarOperator remaining, List<ScalarOperator> covered) {
    }

    // The partition key types that PartitionKey.predecessor() and successor() step through.
    private static final Set<PrimitiveType> STEPPABLE_TYPES = EnumSet.of(
            PrimitiveType.TINYINT, PrimitiveType.SMALLINT, PrimitiveType.INT, PrimitiveType.BIGINT,
            PrimitiveType.LARGEINT, PrimitiveType.DATE, PrimitiveType.DATETIME, PrimitiveType.CHAR,
            PrimitiveType.VARCHAR);

    private PartitionPredicateEliminator() {
    }

    /**
     * Returns null when the scan keeps all of its conjuncts.
     */
    static Decision decide(LogicalOlapScanOperator scan, List<Long> selectedPartitionIds) {
        OlapTable table = (OlapTable) scan.getTable();
        PartitionInfo tablePartitionInfo = table.getPartitionInfo();
        if (!tablePartitionInfo.isRangePartition() || selectedPartitionIds.isEmpty()) {
            return null;
        }
        RangePartitionInfo partitionInfo = (RangePartitionInfo) tablePartitionInfo;
        if (partitionInfo.getPartitionColumnsSize() != 1) {
            return null;
        }

        String columnName = partitionInfo.getPartitionColumns(table.getIdToColumn()).get(0).getName();
        Column column = table.getColumn(columnName);
        List<Range<PartitionKey>> ranges =
                selectedPartitionIds.stream().map(partitionInfo::getRange).collect(Collectors.toList());
        if (!ranges.stream().allMatch(PartitionPredicateEliminator::isSteppable)) {
            trace("keeps the conjuncts on {}: its partition keys are not of a type that can be stepped through",
                    columnName);
            return null;
        }
        SelectedSpan span = SelectedSpan.of(ranges, column);

        List<ScalarOperator> conjuncts = Utils.extractConjuncts(scan.getPredicate());
        List<ScalarOperator> covered = Lists.newArrayList();
        for (ScalarOperator conjunct : conjuncts) {
            if (!Utils.containColumnRef(conjunct, columnName)) {
                continue;
            }
            KeepReason reason = checkCovered(conjunct, columnName, table, span);
            if (reason == null) {
                covered.add(conjunct);
            } else {
                trace("keeps {}: {}", conjunct, reason);
            }
        }
        if (covered.isEmpty()) {
            return null;
        }

        List<ScalarOperator> remaining = Lists.newArrayList(conjuncts);
        boolean keepOnScan = table.getDistributionColumnNames().contains(columnName);
        if (!keepOnScan) {
            remaining.removeAll(covered);
        }

        if (column.isAllowNull() && span.holdsNullPartitionValues()
                && !rejectsNullPartitionValue(remaining, columnName)) {
            trace("keeps {}: {}", covered, KeepReason.NULL_PARTITION_VALUES_NOT_REJECTED);
            return null;
        }
        if (keepOnScan) {
            trace("keeps {} on the scan, though the selected partitions satisfy them: {} is a distribution column",
                    covered, columnName);
        } else {
            trace("drops {}: the selected partitions satisfy them", covered);
        }
        return new Decision(Utils.compoundAnd(remaining), covered);
    }

    // Steps 2 and 3 for one conjunct on the partition column. Returns null when the selected partitions satisfy it.
    private static KeepReason checkCovered(ScalarOperator conjunct, String columnName, OlapTable table,
                                           SelectedSpan span) {
        Map<String, PartitionColumnFilter> filters = new HashMap<>();
        ColumnFilterConverter.convertColumnFilter(conjunct, filters, table);
        PartitionColumnFilter filter = filters.get(columnName);
        if (filter == null) {
            return KeepReason.NOT_A_RANGE_BOUND;
        }
        if (filter.getInPredicateLiterals() != null) {
            return KeepReason.IN_LIST;
        }
        if (filter.isMappedThroughPartitionExpr() && !isEquality(conjunct)) {
            return KeepReason.RANGE_MAPPED_THROUGH_PARTITION_EXPR;
        }

        LiteralExpr lower = filter.getLowerBound();
        LiteralExpr upper = filter.getUpperBound();
        if ((lower == null || lower.isConstantNull()) && (upper == null || upper.isConstantNull())) {
            return KeepReason.NO_BOUND;
        }
        if ((lower != null && !comparable(lower, span.min)) || (upper != null && !comparable(upper, span.max))) {
            return KeepReason.BOUND_TYPE_DIFFERS_FROM_PARTITION_KEY;
        }
        if ((lower != null && !coversLower(span, lower, filter.lowerBoundInclusive))
                || (upper != null && !coversUpper(span, upper, filter.upperBoundInclusive))) {
            return KeepReason.BOUNDS_DO_NOT_COVER_SELECTED_PARTITIONS;
        }
        return null;
    }

    private static boolean isEquality(ScalarOperator conjunct) {
        return conjunct instanceof BinaryPredicateOperator binary && binary.getBinaryType().isEqual();
    }

    private static boolean isSteppable(Range<PartitionKey> range) {
        return STEPPABLE_TYPES.contains(range.lowerEndpoint().getTypes().get(0))
                && STEPPABLE_TYPES.contains(range.upperEndpoint().getTypes().get(0));
    }

    // A bound is compared with a partition key only if both are of one type. MAXVALUE compares with anything.
    private static boolean comparable(LiteralExpr bound, PartitionKey key) {
        LiteralExpr keyLiteral = key.getKeys().get(0);
        return bound instanceof MaxLiteral || keyLiteral instanceof MaxLiteral
                || bound.getType().matchesType(keyLiteral.getType());
    }

    // The lowest selected value satisfies the lower bound.
    private static boolean coversLower(SelectedSpan span, LiteralExpr lower, boolean inclusive) {
        int cmp = span.min.compareTo(keyOf(lower));
        return cmp > 0 || (cmp == 0 && inclusive);
    }

    // The highest selected value satisfies the upper bound. When the span ends before an exclusive DATETIME key,
    // the values just below that key (down to its last microsecond) are selected too, so the bound must reach the
    // key itself; otherwise span.max is the highest selected key.
    private static boolean coversUpper(SelectedSpan span, LiteralExpr upper, boolean inclusive) {
        int cmp = span.max.compareTo(keyOf(upper));
        return span.maxExclusive ? cmp <= 0 : (cmp < 0 || (cmp == 0 && inclusive));
    }

    private static PartitionKey keyOf(LiteralExpr bound) {
        PartitionKey key = new PartitionKey();
        key.pushColumn(bound, bound.getType().getPrimitiveType());
        return key;
    }

    // The conjuncts left on the scan reject every row whose partition column is NULL, whatever the other columns
    // hold: with only the partition column set to NULL, they fold to NULL or FALSE. Setting the other columns to
    // NULL as well would let `k_id < 7` pass, although it keeps the NULL-partition rows whose k_id is below 7.
    private static boolean rejectsNullPartitionValue(List<ScalarOperator> remaining, String partitionColumnName) {
        ScalarOperator predicate = Utils.compoundAnd(remaining);
        if (predicate == null) {
            return false;
        }
        BaseScalarOperatorShuttle shuttle = new BaseScalarOperatorShuttle() {
            @Override
            public ScalarOperator visitVariableReference(ColumnRefOperator variable, Void context) {
                if (variable.getName().equalsIgnoreCase(partitionColumnName)) {
                    return ConstantOperator.createNull(variable.getType());
                }
                return variable;
            }
        };
        ScalarOperator value = new ScalarOperatorRewriter().rewrite(predicate.clone().accept(shuttle, null),
                ScalarOperatorRewriter.DEFAULT_REWRITE_RULES);
        return (value.isConstantRef() && ((ConstantOperator) value).isNull())
                || value.equals(ConstantOperator.createBoolean(false));
    }

    private static void trace(String format, Object... args) {
        Tracers.log(Tracers.Module.OPTIMIZER,
                a -> "[PartitionPredicateEliminator] " + String.format(format.replace("{}", "%s"), a), args);
    }

    /**
     * The selected partitions as one closed span [min, max] of partition keys, or [min, max) when maxExclusive.
     * The conjuncts are ranges, so covering the span covers every selected partition in it.
     */
    private record SelectedSpan(PartitionKey min, PartitionKey max, boolean maxExclusive) {
        static SelectedSpan of(List<Range<PartitionKey>> ranges, Column column) {
            PartitionKey min = Collections.min(ranges.stream()
                    .map(r -> r.contains(r.lowerEndpoint()) ? r.lowerEndpoint() : r.lowerEndpoint().successor())
                    .collect(Collectors.toList()));
            // A DATETIME has microseconds, but PartitionKey.predecessor() steps back a whole second, so for an
            // open upper bound [.., u) keep u itself and compare against it exclusively.
            Range<PartitionKey> last = Collections.max(ranges,
                    (r1, r2) -> r1.upperEndpoint().compareTo(r2.upperEndpoint()));
            if (column.getType().isDatetime() && !last.contains(last.upperEndpoint())) {
                return new SelectedSpan(min, last.upperEndpoint(), true);
            }
            PartitionKey max = Collections.max(ranges.stream()
                    .map(r -> r.contains(r.upperEndpoint()) ? r.upperEndpoint() : r.upperEndpoint().predecessor())
                    .collect(Collectors.toList()));
            return new SelectedSpan(min, max, false);
        }

        // NULL partition values sort as the type's minimum, which only the first partition can hold.
        boolean holdsNullPartitionValues() {
            PartitionKey nullValue = new PartitionKey();
            try {
                for (int i = 0; i < min.getKeys().size(); ++i) {
                    nullValue.pushColumn(LiteralExprFactory.createInfinity(min.getKeys().get(i).getType(), false),
                            min.getTypes().get(i));
                }
                return min.compareTo(nullValue) <= 0;
            } catch (AnalysisException e) {
                return false;
            }
        }
    }
}
