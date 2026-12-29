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

import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.And;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.NamedReference;
import org.apache.iceberg.expressions.Not;
import org.apache.iceberg.expressions.Or;
import org.apache.iceberg.expressions.UnboundPredicate;
import org.apache.iceberg.types.Types;

import java.util.List;

/**
 * The Iceberg expressions a metadata DELETE removes whole files by.
 * <p>
 * A DELETE removes the rows its predicate is TRUE on, and keeps those it is FALSE or NULL on. Iceberg has no NULL
 * truth value and orders a null value before every other one: on a null value {@code c < 1}, {@code c != 1} and
 * {@code c NOT IN (1)} hold, and {@code c LIKE 'a%'} fails. Evaluated on the partition tuple or the column bounds of a
 * file whose column is null, the converted predicate would remove rows the DELETE must keep. So every comparison is
 * taken on non-null values only, and a NOT is pushed down to the comparisons it negates, which are also taken on
 * non-null values only: {@code NOT (c < 1)} is not TRUE on a null {@code c}. The result is TRUE only where the
 * predicate is TRUE.
 * <p>
 * Iceberg evaluates both sides of an AND, so a null check does not keep a {@code LIKE} from failing: a {@code LIKE}
 * is kept only on a required column, and otherwise the DELETE is not done on metadata.
 */
public final class IcebergDeletePredicates {
    private IcebergDeletePredicates() {
    }

    /**
     * The conjuncts as an Iceberg expression that is TRUE only where they are all TRUE, or null when a conjunct does
     * not convert.
     */
    public static Expression convert(List<ScalarOperator> conjuncts, Schema schema) {
        Expression converted = new ScalarOperatorToIcebergExpr().convertStrict(conjuncts,
                new ScalarOperatorToIcebergExpr.IcebergContext(schema.asStruct()));
        return converted == null ? null : definitelyTrue(converted, schema);
    }

    /**
     * {@code expression} over {@code schema} restricted to where it is TRUE under SQL's three-valued logic, or null
     * when it has a form this does not know or that Iceberg cannot evaluate on a null value.
     */
    static Expression definitelyTrue(Expression expression, Schema schema) {
        return restrict(expression, schema, true);
    }

    // Where `expression` is TRUE (positive) or FALSE (negative) for SQL, with no comparison on a null value.
    private static Expression restrict(Expression expression, Schema schema, boolean positive) {
        switch (expression.op()) {
            case TRUE:
                return positive ? Expressions.alwaysTrue() : Expressions.alwaysFalse();
            case FALSE:
                return positive ? Expressions.alwaysFalse() : Expressions.alwaysTrue();
            case NOT:
                return restrict(((Not) expression).child(), schema, !positive);
            case AND: {
                And and = (And) expression;
                return combine(restrict(and.left(), schema, positive), restrict(and.right(), schema, positive),
                        positive);
            }
            case OR: {
                Or or = (Or) expression;
                return combine(restrict(or.left(), schema, positive), restrict(or.right(), schema, positive),
                        !positive);
            }
            default:
                break;
        }
        if (!(expression instanceof UnboundPredicate<?> predicate)) {
            return null;
        }
        Expression atom = positive ? predicate : predicate.negate();
        switch (predicate.op()) {
            case IS_NULL:
            case NOT_NULL:
            case IS_NAN:
            case NOT_NAN:
                // TRUE or FALSE on every value, null included
                return atom;
            case STARTS_WITH:
            case NOT_STARTS_WITH:
                // fails on a null value, whatever is ANDed with it
                return isRequired(predicate, schema) ? atom : null;
            default:
                // the null check first: Iceberg skips the comparison when it is false
                return Expressions.and(Expressions.notNull(predicate.term()), atom);
        }
    }

    private static boolean isRequired(UnboundPredicate<?> predicate, Schema schema) {
        if (!(predicate.term() instanceof NamedReference<?> reference)) {
            return false;
        }
        Types.NestedField field = schema.caseInsensitiveFindField(reference.name());
        return field != null && field.isRequired();
    }

    private static Expression combine(Expression left, Expression right, boolean and) {
        if (left == null || right == null) {
            return null;
        }
        return and ? Expressions.and(left, right) : Expressions.or(left, right);
    }
}
