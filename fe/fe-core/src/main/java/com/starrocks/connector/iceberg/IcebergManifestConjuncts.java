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
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.expressions.Evaluator;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.ManifestEvaluator;
import org.apache.iceberg.expressions.Projections;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * The conjuncts a manifest-list row count accepts (the accept protocol), and whether a manifest's partition summary
 * proves each of them true or false for every row of the manifest, which is counted whole or not at all.
 * <p>
 * Accepted: a comparison (=, <, <=, >, >=) of a column with a constant, an IN list of constants, or IS [NOT] NULL, on
 * a column identity-partitioned in every partition spec, which the Iceberg converter takes strictly; and a comparison of
 * such a STRING column cast to DATE or DATETIME ({@link IcebergStringDateConjunct}). Left to the optimizer for now: an
 * OR, any other cast, a range on a transformed column (interpolated before), a NOT IN, a function.
 * <p>
 * A manifest is decided when the conjunct cannot match it (the inclusive manifest evaluator), or its summary of the
 * column holds one value (with or without NULLs the conjunct treats alike), or a range whose both ends a range
 * comparison or IS NOT NULL keeps, without NULLs it drops. A summary missing, a NaN, or a range an equality or IN
 * splits leaves it undecided, and the count declines.
 */
public final class IcebergManifestConjuncts {
    enum Truth {
        TRUE, FALSE, UNKNOWN
    }

    private final org.apache.iceberg.Table nativeTable;
    private final Schema schema;
    // the accepted conjuncts as Iceberg expressions, with their source column and whether they are convex
    private final List<Expression> expressions;
    private final List<String> columns;
    private final List<Boolean> convex;
    // whether the conjunct keeps a NULL: only IS NULL does (a comparison or IN with NULL is not true)
    private final List<Boolean> keepsNull;
    // the comparisons of a STRING column cast to a date, whose expression is null; null for the others
    private final List<IcebergStringDateConjunct> stringDates;

    private IcebergManifestConjuncts(org.apache.iceberg.Table nativeTable, List<Expression> expressions,
                                     List<String> columns, List<Boolean> convex, List<Boolean> keepsNull,
                                     List<IcebergStringDateConjunct> stringDates) {
        this.nativeTable = nativeTable;
        this.schema = nativeTable.schema();
        this.expressions = expressions;
        this.columns = columns;
        this.convex = convex;
        this.keepsNull = keepsNull;
        this.stringDates = stringDates;
    }

    /** The conjuncts a manifest-list count of the table accepts. */
    public static List<ScalarOperator> accepted(IcebergTable table, List<ScalarOperator> conjuncts) {
        org.apache.iceberg.Table nativeTable;
        try {
            nativeTable = table.getNativeTable();
        } catch (Exception e) {
            return List.of();
        }
        if (nativeTable == null) {
            return List.of();
        }
        Set<String> identityInEverySpec = identityColumnsInEverySpec(nativeTable, nativeTable.schema());
        if (identityInEverySpec == null || identityInEverySpec.isEmpty()) {
            return List.of();
        }
        Set<String> partitionSourceColumns = table.getPartitionSourceColumnNames();
        ScalarOperatorToIcebergExpr.IcebergContext context =
                new ScalarOperatorToIcebergExpr.IcebergContext(nativeTable.schema().asStruct());
        ScalarOperatorToIcebergExpr converter = new ScalarOperatorToIcebergExpr();
        return conjuncts.stream()
                .filter(conjunct -> isAcceptedShape(conjunct) || IcebergStringDateConjunct.of(conjunct) != null)
                .filter(conjunct -> {
                    IcebergPartitionPredicates.PartitionConjunct partitionConjunct =
<<<<<<< HEAD
                            IcebergPartitionPredicates.classify(conjunct, table, identityInEverySpec,
                                    partitionSourceColumns);
                    return partitionConjunct.name() != null && partitionConjunct.bareColumn()
                            && partitionConjunct.identityInEverySpec();
=======
                            IcebergPartitionPredicates.classify(conjunct, table, everySpec, partitionSourceColumns);
                    return partitionConjunct.name() != null && partitionConjunct.identityInEverySpec();
>>>>>>> 89199ef ([BugFix] Fix external statistics estimates, bound Hive statistics scans and summary build accounting (#88096))
                })
                .filter(conjunct -> IcebergStringDateConjunct.of(conjunct) != null
                        || converter.convertStrict(List.of(conjunct), context) != null)
                .collect(Collectors.toList());
    }

    // The lower-cased source columns identity-partitioned in every partition spec; null when the table has no spec.
    private static Set<String> identityColumnsInEverySpec(org.apache.iceberg.Table nativeTable, Schema schema) {
        Set<String> identityColumns = null;
        for (PartitionSpec spec : nativeTable.specs().values()) {
            Set<String> specIdentityColumns = new HashSet<>();
            for (PartitionField field : spec.fields()) {
                String name = schema.findColumnName(field.sourceId());
                if (name != null && field.transform().isIdentity()) {
                    specIdentityColumns.add(name.toLowerCase(Locale.ROOT));
                }
            }
            if (identityColumns == null) {
                identityColumns = specIdentityColumns;
            } else {
                identityColumns.retainAll(specIdentityColumns);
            }
        }
        return identityColumns;
    }

    /** The decision over the manifests of the table for {@code accepted} (each from {@link #accepted}). */
    static IcebergManifestConjuncts of(org.apache.iceberg.Table nativeTable, List<ScalarOperator> accepted) {
        ScalarOperatorToIcebergExpr.IcebergContext context =
                new ScalarOperatorToIcebergExpr.IcebergContext(nativeTable.schema().asStruct());
        ScalarOperatorToIcebergExpr converter = new ScalarOperatorToIcebergExpr();
        List<Expression> expressions = new ArrayList<>();
        List<String> columns = new ArrayList<>();
        List<Boolean> convex = new ArrayList<>();
        List<Boolean> keepsNull = new ArrayList<>();
        List<IcebergStringDateConjunct> stringDates = new ArrayList<>();
        for (ScalarOperator conjunct : accepted) {
            IcebergStringDateConjunct stringDate = IcebergStringDateConjunct.of(conjunct);
            stringDates.add(stringDate);
            expressions.add(stringDate != null ? null : converter.convertStrict(List.of(conjunct), context));
            columns.add((stringDate != null ? stringDate.column() : (ColumnRefOperator) conjunct.getChild(0)).getName());
            convex.add(isConvex(conjunct));
            keepsNull.add(conjunct instanceof IsNullPredicateOperator isNull && !isNull.isNotNull());
        }
        return new IcebergManifestConjuncts(nativeTable, expressions, columns, convex, keepsNull, stringDates);
    }

    // `column op constant`, `column IN (constants)`, `column IS [NOT] NULL`
    private static boolean isAcceptedShape(ScalarOperator conjunct) {
        if (conjunct.isNotEvalEstimate() || conjunct.getChildren().isEmpty() || !conjunct.getChild(0).isColumnRef()) {
            return false;
        }
        if (conjunct instanceof BinaryPredicateOperator predicate) {
            BinaryType op = predicate.getBinaryType();
            return (op == BinaryType.EQ || op.isRange()) && predicate.getChild(1) instanceof ConstantOperator constant
                    && !constant.isNull();
        }
        if (conjunct instanceof InPredicateOperator in) {
            return !in.isNotIn() && in.getListChildren().stream()
                    .allMatch(child -> child instanceof ConstantOperator constant && !constant.isNull());
        }
        return conjunct instanceof IsNullPredicateOperator;
    }

    // keeps every value between two values it keeps: a range comparison or IS NOT NULL
    private static boolean isConvex(ScalarOperator conjunct) {
        if (conjunct instanceof BinaryPredicateOperator predicate) {
            return predicate.getBinaryType().isRange();
        }
        return conjunct instanceof IsNullPredicateOperator isNull && isNull.isNotNull();
    }

    /** FALSE when an accepted conjunct drops every row of the manifest, TRUE when all keep every row. */
    Truth truth(ManifestFile manifest) {
        boolean decided = true;
        for (int i = 0; i < expressions.size(); i++) {
            Truth truth = truth(manifest, i);
            if (truth == Truth.FALSE) {
                return Truth.FALSE;
            }
            decided &= truth == Truth.TRUE;
        }
        return decided ? Truth.TRUE : Truth.UNKNOWN;
    }

    /** Whether the {@code conjunct}-th accepted conjunct keeps every row of the manifest, none, or not known. */
    Truth truth(ManifestFile manifest, int conjunct) {
        PartitionSpec spec = nativeTable.specs().get(manifest.partitionSpecId());
        if (spec == null) {
            return Truth.UNKNOWN;
        }
        Expression expression = expressions.get(conjunct);
        IcebergStringDateConjunct stringDate = stringDates.get(conjunct);
        if (stringDate == null && !ManifestEvaluator.forRowFilter(expression, spec, false).eval(manifest)) {
            return Truth.FALSE;
        }
        int position = identityPosition(spec, columns.get(conjunct));
        List<ManifestFile.PartitionFieldSummary> summaries = manifest.partitions();
        if (position < 0 || summaries == null || position >= summaries.size()) {
            return Truth.UNKNOWN;
        }
        ManifestFile.PartitionFieldSummary summary = summaries.get(position);
        Boolean containsNull = summary.containsNull();
        if (containsNull == null || Boolean.TRUE.equals(summary.containsNaN())) {
            return Truth.UNKNOWN;
        }
        if (stringDate != null) {
            return truth(stringDate, spec.partitionType().fields().get(position).type(), summary);
        }
        Types.StructType partitionType = spec.partitionType();
        Evaluator evaluator = new Evaluator(partitionType, Projections.inclusive(spec, false).project(expression),
                false);
        int size = partitionType.fields().size();
        boolean nullKept = keepsNull.get(conjunct);
        ByteBuffer lower = summary.lowerBound();
        ByteBuffer upper = summary.upperBound();
        if (lower == null && upper == null) {
            // no non-NULL value: only NULLs, or no row
            return !containsNull || nullKept ? Truth.TRUE : Truth.FALSE;
        }
        if (lower == null || upper == null) {
            return Truth.UNKNOWN;
        }
        Type type = partitionType.fields().get(position).type();
        boolean lowerKept = evaluator.eval(row(size, position, Conversions.fromByteBuffer(type, lower)));
        if (lower.equals(upper)) {
            // one value, and maybe NULLs
            if (containsNull && lowerKept != nullKept) {
                return Truth.UNKNOWN;
            }
            return lowerKept ? Truth.TRUE : Truth.FALSE;
        }
        boolean upperKept = evaluator.eval(row(size, position, Conversions.fromByteBuffer(type, upper)));
        if (convex.get(conjunct) && lowerKept && upperKept && (!containsNull || nullKept)) {
            return Truth.TRUE;
        }
        return Truth.UNKNOWN;
    }

    // As above for a STRING column cast to a date. The bounds are in string order, which is the order of the dates when
    // the values have one format; bounds of different lengths show they do not.
    private static Truth truth(IcebergStringDateConjunct conjunct, Type type, ManifestFile.PartitionFieldSummary summary) {
        ByteBuffer lower = summary.lowerBound();
        ByteBuffer upper = summary.upperBound();
        if (lower == null && upper == null) {
            // no non-NULL value: only NULLs, or no row
            return summary.containsNull() ? Truth.FALSE : Truth.TRUE;
        }
        if (lower == null || upper == null) {
            return Truth.UNKNOWN;
        }
        Integer low = conjunct.compare(Conversions.fromByteBuffer(type, lower));
        Integer high = conjunct.compare(Conversions.fromByteBuffer(type, upper));
        if (low == null || high == null || lower.remaining() != upper.remaining()) {
            return Truth.UNKNOWN;
        }
        boolean oneValue = lower.equals(upper);
        if (!conjunct.keeps(low) && !conjunct.keeps(high)
                && (oneValue || conjunct.op().isRange() || low > 0 || high < 0)) {
            return Truth.FALSE;
        }
        return conjunct.keeps(low) && conjunct.keeps(high) && (oneValue || conjunct.op().isRange())
                && !summary.containsNull() ? Truth.TRUE : Truth.UNKNOWN;
    }

    // The position in the spec's partition tuple of the identity field of the column; -1 when there is none.
    private int identityPosition(PartitionSpec spec, String column) {
        Types.NestedField field = schema.caseInsensitiveFindField(column);
        if (field == null) {
            return -1;
        }
        List<PartitionField> fields = spec.fields();
        for (int i = 0; i < fields.size(); i++) {
            if (fields.get(i).sourceId() == field.fieldId() && fields.get(i).transform().isIdentity()) {
                return i;
            }
        }
        return -1;
    }

    // A partition tuple holding `value` at `position` only.
    private static StructLike row(int size, int position, Object value) {
        return new StructLike() {
            @Override
            public int size() {
                return size;
            }

            @Override
            public <T> T get(int pos, Class<T> javaClass) {
                return pos == position && value != null ? javaClass.cast(value) : null;
            }

            @Override
            public <T> void set(int pos, T value) {
                throw new UnsupportedOperationException();
            }
        };
    }
}
