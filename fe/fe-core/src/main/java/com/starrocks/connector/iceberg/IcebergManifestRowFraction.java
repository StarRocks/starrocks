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

import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.expressions.And;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.NamedReference;
import org.apache.iceberg.expressions.Projections;
import org.apache.iceberg.expressions.UnboundPredicate;
import org.apache.iceberg.transforms.Transform;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The share of a manifest's rows a scan predicate selects, extrapolated from the manifest list alone: the predicate
 * is projected onto the partition fields, and a range it puts on an ordered field (a year / month / day / hour
 * transform) is compared with the field's [lower, upper] summary in the manifest, assuming rows spread evenly over
 * the partitions in that range. No manifest file is opened. Identity fields are not extrapolated: their values can
 * be sparse (one timestamp per day), so the width of the value range says nothing about the number of partitions.
 *
 * <p>Without it, a manifest that matches is counted in full, so a table written into few manifests estimates a
 * one-day filter as the whole table. A partition the range only partly covers (a bound inside a day) is counted
 * in full, and a field the predicate does not bound, or a manifest without usable summaries, keeps a fraction of 1:
 * the estimate only moves towards the rows the predicate can select, never below them for an evenly spread table.
 *
 * <p>The filter is only the range comparisons the optimizer drops from its selectivity ({@link #isRangeComparison}),
 * on a source column that is ordered in every spec, so a comparison is accounted for exactly once. Several fields of
 * one source column (year(ts) and day(ts)) bound the same rows, so a source column contributes its narrowest share;
 * shares of different columns multiply.
 */
public final class IcebergManifestRowFraction {
    // Per spec id, the projected [lower, upper] bound per partition field position, in the partition value domain.
    private final Map<Integer, Map<Integer, long[]>> boundsBySpec = new HashMap<>();
    private final Map<Integer, PartitionSpec> specs;

    public IcebergManifestRowFraction(Map<Integer, PartitionSpec> specs, Expression filter) {
        this.specs = specs;
        if (filter == null || filter.op() == Expression.Operation.TRUE) {
            return;
        }
        Set<Integer> orderedSources = orderedSourcesInEverySpec(specs.values());
        for (Map.Entry<Integer, PartitionSpec> entry : specs.entrySet()) {
            Map<Integer, long[]> bounds = projectedBounds(entry.getValue(), filter, orderedSources);
            if (!bounds.isEmpty()) {
                boundsBySpec.put(entry.getKey(), bounds);
            }
        }
    }

    /** In (0, 1]; 1 when nothing about the manifest narrows the predicate's share. */
    public double fraction(ManifestFile manifest) {
        Map<Integer, long[]> bounds = boundsBySpec.get(manifest.partitionSpecId());
        List<ManifestFile.PartitionFieldSummary> summaries = manifest.partitions();
        PartitionSpec spec = specs.get(manifest.partitionSpecId());
        if (bounds == null || summaries == null || spec == null) {
            return 1.0;
        }
        List<Types.NestedField> partitionTypes = spec.partitionType().fields();
        // per source column, the narrowest share of its fields
        Map<Integer, Double> sourceShares = new HashMap<>();
        for (Map.Entry<Integer, long[]> entry : bounds.entrySet()) {
            int position = entry.getKey();
            if (position >= summaries.size() || position >= partitionTypes.size()) {
                continue;
            }
            ManifestFile.PartitionFieldSummary summary = summaries.get(position);
            if (summary.lowerBound() == null || summary.upperBound() == null) {
                continue;
            }
            Type type = partitionTypes.get(position).type();
            Long lower = toLong(Conversions.fromByteBuffer(type, summary.lowerBound()));
            Long upper = toLong(Conversions.fromByteBuffer(type, summary.upperBound()));
            if (lower == null || upper == null || lower > upper) {
                continue;
            }
            long[] range = entry.getValue();
            long from = Math.max(lower, range[0]);
            long to = Math.min(upper, range[1]);
            // A non-overlapping range means the manifest is pruned anyway; keep a positive share for safety.
            double covered = to < from ? 1.0 : (double) to - from + 1;
            double share = Math.min(1.0, covered / ((double) upper - lower + 1));
            sourceShares.merge(spec.fields().get(position).sourceId(), share, Math::min);
        }
        double fraction = 1.0;
        for (double share : sourceShares.values()) {
            fraction *= share;
        }
        return fraction;
    }

    /** Whether a range on this field's source column narrows the extrapolated share: a time transform field. */
    public static boolean isOrderedField(PartitionField field) {
        Transform<?, ?> transform = field.transform();
        if (transform.isIdentity()) {
            return false;
        }
        String name = transform.toString();
        return name.equals("year") || name.equals("month") || name.equals("day") || name.equals("hour");
    }

    /** A comparison the optimizer drops from its selectivity: a bare column {@code <, <=, >, >=} a constant. */
    public static boolean isRangeComparison(ScalarOperator conjunct) {
        if (!(conjunct instanceof BinaryPredicateOperator binary) || !binary.getChild(0).isColumnRef()
                || !binary.getChild(1).isConstant()) {
            return false;
        }
        switch (binary.getBinaryType()) {
            case LT:
            case LE:
            case GT:
            case GE:
                return true;
            default:
                return false;
        }
    }

    /**
     * The filter to extrapolate from: the range comparisons among the conjuncts, each converted strictly as the
     * optimizer does when it decides to drop it from its selectivity (an ambiguous bound, such as a local time in a
     * daylight-saving overlap, is not converted and keeps its selectivity). Null when none is left.
     */
    public static Expression extrapolatedFilter(List<ScalarOperator> conjuncts,
                                                ScalarOperatorToIcebergExpr.IcebergContext context) {
        ScalarOperatorToIcebergExpr converter = new ScalarOperatorToIcebergExpr();
        Expression filter = null;
        for (ScalarOperator conjunct : conjuncts) {
            if (!isRangeComparison(conjunct)) {
                continue;
            }
            Expression converted = converter.convertStrict(List.of(conjunct), context);
            if (converted != null) {
                filter = filter == null ? converted : Expressions.and(filter, converted);
            }
        }
        return filter;
    }

    private static Set<Integer> orderedSourcesInEverySpec(Iterable<PartitionSpec> specs) {
        Set<Integer> result = null;
        for (PartitionSpec spec : specs) {
            Set<Integer> sources = new HashSet<>();
            for (PartitionField field : spec.fields()) {
                if (isOrderedField(field)) {
                    sources.add(field.sourceId());
                }
            }
            if (result == null) {
                result = sources;
            } else {
                result.retainAll(sources);
            }
        }
        return result == null ? Set.of() : result;
    }

    private static Map<Integer, long[]> projectedBounds(PartitionSpec spec, Expression filter,
                                                       Set<Integer> orderedSources) {
        Map<Integer, long[]> bounds = new HashMap<>();
        if (spec.isUnpartitioned()) {
            return bounds;
        }
        Expression projected;
        try {
            projected = Projections.inclusive(spec, false).project(filter);
        } catch (RuntimeException e) {
            return bounds;
        }
        Map<String, Integer> positions = new HashMap<>();
        List<PartitionField> fields = spec.fields();
        for (int i = 0; i < fields.size(); i++) {
            if (isOrderedField(fields.get(i)) && orderedSources.contains(fields.get(i).sourceId())) {
                positions.put(fields.get(i).name(), i);
            }
        }
        for (Expression conjunct : conjuncts(projected)) {
            // Check the operation first: literal() throws on a set predicate (IN / NOT IN) and is null on a unary one.
            if (!(conjunct instanceof UnboundPredicate<?> predicate) || !isRangeOperation(predicate.op())
                    || !(predicate.term() instanceof NamedReference<?> ref)) {
                continue;
            }
            Integer position = positions.get(ref.name());
            if (position == null || predicate.literal() == null) {
                continue;
            }
            Long value = toLong(predicate.literal().value());
            if (value == null) {
                continue;
            }
            long[] range = bounds.computeIfAbsent(position, p -> new long[] {Long.MIN_VALUE, Long.MAX_VALUE});
            switch (predicate.op()) {
                case EQ:
                    range[0] = Math.max(range[0], value);
                    range[1] = Math.min(range[1], value);
                    break;
                case LT:
                    range[1] = Math.min(range[1], value - 1);
                    break;
                case LT_EQ:
                    range[1] = Math.min(range[1], value);
                    break;
                case GT:
                    range[0] = Math.max(range[0], value + 1);
                    break;
                case GT_EQ:
                    range[0] = Math.max(range[0], value);
                    break;
                default:
                    break;
            }
        }
        bounds.values().removeIf(range -> range[0] == Long.MIN_VALUE && range[1] == Long.MAX_VALUE);
        return bounds;
    }

    private static boolean isRangeOperation(Expression.Operation op) {
        switch (op) {
            case EQ:
            case LT:
            case LT_EQ:
            case GT:
            case GT_EQ:
                return true;
            default:
                return false;
        }
    }

    private static List<Expression> conjuncts(Expression expression) {
        List<Expression> result = new ArrayList<>();
        if (expression instanceof And and) {
            result.addAll(conjuncts(and.left()));
            result.addAll(conjuncts(and.right()));
        } else {
            result.add(expression);
        }
        return result;
    }

    private static Long toLong(Object value) {
        return value instanceof Integer || value instanceof Long ? ((Number) value).longValue() : null;
    }
}
