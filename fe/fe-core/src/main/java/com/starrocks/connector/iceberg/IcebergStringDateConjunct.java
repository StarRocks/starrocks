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

import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;

import java.util.regex.Pattern;

/**
 * A comparison (=, <, <=, >, >=) of a STRING column cast to DATE or DATETIME with a constant, which Iceberg cannot
 * express: {@code CAST(dt AS DATETIME) = '2020-06-14 00:00:00'}. The metadata row counts decide it on an identity
 * partition value by casting the value in the FE.
 * <p>
 * For row counts only, never to prune files: the FE cast may read a value differently from the backend (e.g. one with a
 * time zone suffix). A value the FE cannot read decides nothing.
 */
record IcebergStringDateConjunct(ColumnRefOperator column, BinaryType op, ConstantOperator constant) {
    // the zero-padded formats, whose order as text is that of the dates
    private static final Pattern SORTABLE = Pattern.compile(
            "\\d{8}(\\d{6})?|\\d{4}-\\d{2}-\\d{2}([ T]\\d{2}:\\d{2}:\\d{2}(\\.\\d+)?)?");

    /** The conjunct as such a comparison, or null when it is none. */
    static IcebergStringDateConjunct of(ScalarOperator conjunct) {
        if (conjunct instanceof BinaryPredicateOperator predicate && !conjunct.isNotEvalEstimate()
                && (predicate.getBinaryType() == BinaryType.EQ || predicate.getBinaryType().isRange())
                && predicate.getChild(0) instanceof CastOperator cast
                && (cast.getType().isDate() || cast.getType().isDatetime())
                && cast.getChild(0) instanceof ColumnRefOperator column && column.getType().isStringType()
                && predicate.getChild(1) instanceof ConstantOperator constant && !constant.isNull()
                && constant.getType().equals(cast.getType())) {
            return new IcebergStringDateConjunct(column, predicate.getBinaryType(), constant);
        }
        return null;
    }

    /** How the partition value compares with the constant, as {@link Comparable#compareTo}; null when it does not cast. */
    Integer compare(Object value) {
        try {
            return ConstantOperator.createVarchar(value.toString()).castTo(constant.getType())
                    .filter(date -> !date.isNull()).map(date -> date.compareTo(constant)).orElse(null);
        } catch (RuntimeException e) {
            return null;
        }
    }

    /** Whether both dates are of one format whose order as text is that of the dates: not so for {@code 2024-1-31}. */
    static boolean sameSortableFormat(String left, String right) {
        return left.length() == right.length() && SORTABLE.matcher(left).matches() && SORTABLE.matcher(right).matches()
                && (left.charAt(4) == '-') == (right.charAt(4) == '-');
    }

    /** Whether the comparison keeps a value that compares with the constant as {@code compared}. */
    boolean keeps(int compared) {
        return switch (op) {
            case EQ -> compared == 0;
            case LT -> compared < 0;
            case LE -> compared <= 0;
            case GT -> compared > 0;
            case GE -> compared >= 0;
            default -> throw new IllegalStateException("unexpected comparison " + op);
        };
    }

    /** The key of the comparison in a cached count: the column by name, not by its reference. */
    String key() {
        String name = column.getName();
        return "cast(" + name.length() + ":" + name + " " + constant.getType() + ")" + op + constant;
    }
}
