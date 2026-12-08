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

import com.google.common.collect.ImmutableList;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rule.tree.VariantPathRewriteRule;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.variants.PhysicalType;
import org.apache.iceberg.variants.Variant;
import org.apache.iceberg.variants.VariantObject;
import org.apache.iceberg.variants.VariantValue;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

/**
 * Skips data files by the bounds that Apache Iceberg keeps in the manifest for the fully shredded fields of a VARIANT
 * column.
 *
 * <p>Iceberg stores the lower and the upper bounds of a VARIANT column as a variant object: one entry per fully shredded
 * leaf field, keyed by the normalized path of the field ({@code $['address']['zip']}), with a typed primitive as value.
 * The path rewrite ({@link VariantPathRewriteRule}) turns {@code get_variant_int(v, '$.address.zip')} into a column
 * reference named {@code v.address.zip}; a comparison of such a reference with constants is checked here against the
 * bounds of every file, and a file is dropped when no value between its bounds can satisfy the comparison.
 *
 * <p>A file is kept whenever there is any doubt: no bounds, no entry for the path, bounds of different types, a bound
 * that is not a primitive, or a type that is not compared exactly. The null count of a field is unknown, which does not
 * matter: a NULL never satisfies a comparison.
 */
public final class VariantBoundsPruner {
    private static final Logger LOG = LogManager.getLogger(VariantBoundsPruner.class);

    private VariantBoundsPruner() {
    }

    /**
     * A conjunct on one variant path: {@code path OP constant}, or {@code path IN (constants)}.
     */
    public static final class PathPredicate {
        private final int variantFieldId;
        private final String boundKey;
        private final com.starrocks.type.Type valueType;
        private final BinaryType binaryType;
        private final List<ConstantOperator> constants;

        private PathPredicate(int variantFieldId, String boundKey, com.starrocks.type.Type valueType,
                              BinaryType binaryType, List<ConstantOperator> constants) {
            this.variantFieldId = variantFieldId;
            this.boundKey = boundKey;
            this.valueType = valueType;
            this.binaryType = binaryType;
            this.constants = constants;
        }

        public int getVariantFieldId() {
            return variantFieldId;
        }

        public String getBoundKey() {
            return boundKey;
        }
    }

    /**
     * Collects the conjuncts that compare a rewritten variant path with constants. Everything else is ignored.
     */
    public static List<PathPredicate> extract(List<ScalarOperator> conjuncts, Schema schema) {
        ImmutableList.Builder<PathPredicate> result = ImmutableList.builder();
        for (ScalarOperator conjunct : conjuncts) {
            PathPredicate predicate = extractOne(conjunct, schema);
            if (predicate != null) {
                result.add(predicate);
            }
        }
        return result.build();
    }

    /**
     * The names of the variant columns that the predicates read, for the scan to keep their bounds. The names are
     * resolved by field id in {@code schema}, which is the schema that the statistics are requested against and may
     * differ from the schema that the predicates were bound to: a field that it does not have is left out.
     */
    public static List<String> variantColumnNames(List<PathPredicate> predicates, Schema schema) {
        List<String> names = new ArrayList<>();
        for (PathPredicate predicate : predicates) {
            String name = schema.findColumnName(predicate.variantFieldId);
            if (name != null && !names.contains(name)) {
                names.add(name);
            }
        }
        return names;
    }

    private static PathPredicate extractOne(ScalarOperator conjunct, Schema schema) {
        if (conjunct instanceof BinaryPredicateOperator) {
            BinaryPredicateOperator binary = (BinaryPredicateOperator) conjunct;
            BinaryType type = binary.getBinaryType();
            if (type == BinaryType.NE || type == BinaryType.EQ_FOR_NULL) {
                return null;
            }
            ScalarOperator left = binary.getChild(0);
            ScalarOperator right = binary.getChild(1);
            if (left instanceof ColumnRefOperator && right instanceof ConstantOperator) {
                return build((ColumnRefOperator) left, type, ImmutableList.of((ConstantOperator) right), schema);
            }
            if (right instanceof ColumnRefOperator && left instanceof ConstantOperator) {
                return build((ColumnRefOperator) right, type.commutative(), ImmutableList.of((ConstantOperator) left),
                        schema);
            }
            return null;
        }
        if (conjunct instanceof InPredicateOperator) {
            InPredicateOperator in = (InPredicateOperator) conjunct;
            if (in.isNotIn() || in.isSubquery() || !(in.getChild(0) instanceof ColumnRefOperator)) {
                return null;
            }
            List<ConstantOperator> values = new ArrayList<>();
            for (int i = 1; i < in.getChildren().size(); i++) {
                if (!(in.getChild(i) instanceof ConstantOperator)) {
                    return null;
                }
                values.add((ConstantOperator) in.getChild(i));
            }
            return values.isEmpty() ? null
                    : build((ColumnRefOperator) in.getChild(0), BinaryType.EQ, values, schema);
        }
        return null;
    }

    private static PathPredicate build(ColumnRefOperator ref, BinaryType binaryType,
                                       List<ConstantOperator> constants, Schema schema) {
        if (!ref.getHints().contains(VariantPathRewriteRule.COLUMN_REF_HINT)) {
            return null;
        }
        // The reference is named column.key.key...; the keys of a rewritten path are letters, digits, '_' and '-'.
        String[] parts = ref.getName().split("\\.");
        if (parts.length < 2) {
            return null;
        }
        Types.NestedField field = schema.caseInsensitiveFindField(parts[0]);
        if (field == null || field.type().typeId() != Type.TypeID.VARIANT) {
            return null;
        }
        StringBuilder key = new StringBuilder("$");
        for (int i = 1; i < parts.length; i++) {
            key.append("['").append(parts[i]).append("']");
        }
        for (ConstantOperator constant : constants) {
            if (constant.isNull() || !constant.getType().equals(ref.getType())) {
                return null;
            }
        }
        return new PathPredicate(field.fieldId(), key.toString(), ref.getType(), binaryType, constants);
    }

    /**
     * Returns false only when the bounds of the file prove that no row satisfies one of the predicates.
     */
    public static boolean mayMatch(ContentFile<?> file, List<PathPredicate> predicates) {
        Map<Integer, ByteBuffer> lowerBounds = file.lowerBounds();
        Map<Integer, ByteBuffer> upperBounds = file.upperBounds();
        if (predicates.isEmpty() || lowerBounds == null || upperBounds == null) {
            return true;
        }
        for (PathPredicate predicate : predicates) {
            try {
                if (!mayMatch(predicate, lowerBounds.get(predicate.variantFieldId),
                        upperBounds.get(predicate.variantFieldId))) {
                    return false;
                }
            } catch (RuntimeException e) {
                // A bound that cannot be read or compared is no proof: keep the file.
                LOG.debug("variant bound of {} is not usable, keep file {}", predicate.boundKey, file.location(), e);
            }
        }
        return true;
    }

    private static boolean mayMatch(PathPredicate predicate, ByteBuffer lowerBuffer, ByteBuffer upperBuffer) {
        if (lowerBuffer == null || upperBuffer == null) {
            return true;
        }
        VariantValue lowerValue = boundValue(lowerBuffer, predicate.boundKey);
        VariantValue upperValue = boundValue(upperBuffer, predicate.boundKey);
        if (lowerValue == null || upperValue == null) {
            return true;
        }
        ConstantOperator lower = toConstant(lowerValue, predicate.valueType);
        ConstantOperator upper = toConstant(upperValue, predicate.valueType);
        if (lower == null || upper == null) {
            return true;
        }
        for (ConstantOperator constant : predicate.constants) {
            if (rangeMayContain(predicate.binaryType, lower, upper, constant)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether a value between {@code lower} and {@code upper} (both included) may satisfy {@code value OP constant}.
     */
    static boolean rangeMayContain(BinaryType type, ConstantOperator lower,
                                   ConstantOperator upper, ConstantOperator constant) {
        switch (type) {
            case EQ:
                return compare(lower, constant) <= 0 && compare(constant, upper) <= 0;
            case LT:
                return compare(lower, constant) < 0;
            case LE:
                return compare(lower, constant) <= 0;
            case GT:
                return compare(upper, constant) > 0;
            case GE:
                return compare(upper, constant) >= 0;
            default:
                return true;
        }
    }

    /**
     * Compares two values in the order of the bounds. Iceberg and the backend order strings by their UTF-8 bytes, while
     * {@link ConstantOperator#compareTo} orders Java strings by UTF-16 code units, which disagree for the characters
     * outside the basic multilingual plane against U+E000..U+FFFF. A string is therefore compared as unsigned bytes.
     */
    private static int compare(ConstantOperator left, ConstantOperator right) {
        if (left.getType().isVarchar() && right.getType().isVarchar()) {
            return Arrays.compareUnsigned(left.getVarchar().getBytes(StandardCharsets.UTF_8),
                    right.getVarchar().getBytes(StandardCharsets.UTF_8));
        }
        return left.compareTo(right);
    }

    private static VariantValue boundValue(ByteBuffer buffer, String boundKey) {
        Object bound = Conversions.fromByteBuffer(Types.VariantType.get(), buffer.duplicate());
        if (!(bound instanceof Variant)) {
            return null;
        }
        VariantValue root = ((Variant) bound).value();
        if (root.type() != PhysicalType.OBJECT) {
            return null;
        }
        VariantObject object = root.asObject();
        VariantValue value = object.get(boundKey);
        if (value == null || value.type() == PhysicalType.OBJECT || value.type() == PhysicalType.ARRAY) {
            return null;
        }
        return value;
    }

    /**
     * The bound as a constant of the type of the path, only for the types that compare exactly: an integer bound for
     * BIGINT, a floating point bound for DOUBLE, a string for VARCHAR, a date for DATE. Anything else gives null.
     */
    private static ConstantOperator toConstant(VariantValue value, com.starrocks.type.Type valueType) {
        Object primitive = value.asPrimitive().get();
        switch (value.type()) {
            case INT8:
            case INT16:
            case INT32:
            case INT64:
                return valueType.isBigint() ? ConstantOperator.createBigint(((Number) primitive).longValue()) : null;
            case FLOAT:
            case DOUBLE:
                return valueType.isDouble() ? ConstantOperator.createDouble(((Number) primitive).doubleValue()) : null;
            case STRING:
                return valueType.isVarchar() ? ConstantOperator.createVarchar((String) primitive) : null;
            case DATE:
                return valueType.isDate()
                        ? ConstantOperator.createDate(LocalDate.ofEpochDay(((Number) primitive).longValue()).atStartOfDay())
                        : null;
            default:
                return null;
        }
    }
}
