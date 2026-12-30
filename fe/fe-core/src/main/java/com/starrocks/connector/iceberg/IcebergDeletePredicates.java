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
import org.apache.iceberg.expressions.Not;
import org.apache.iceberg.expressions.Or;
import org.apache.iceberg.expressions.UnboundPredicate;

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
 * A prefix {@code LIKE} still fails on a null partition value: Iceberg's {@code ResidualEvaluator}, which
 * {@code DeleteFiles} uses, evaluates both sides of an AND and its {@code startsWith} does not check for null. The
 * DELETE then fails without a commit. It is not refused up front, because that would also refuse the tables without
 * a null partition value, where it works, and a table of format version 1 or 3 has no row-level delete to fall back
 * to.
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
        return converted == null ? null : definitelyTrue(converted);
    }

    /**
     * {@code expression} restricted to where it is TRUE under SQL's three-valued logic, or null when it has a form
     * this does not know.
     */
    static Expression definitelyTrue(Expression expression) {
        return restrict(expression, true);
    }

    // Where `expression` is TRUE (positive) or FALSE (negative) for SQL, with no comparison on a null value.
    private static Expression restrict(Expression expression, boolean positive) {
        switch (expression.op()) {
            case TRUE:
                return positive ? Expressions.alwaysTrue() : Expressions.alwaysFalse();
            case FALSE:
                return positive ? Expressions.alwaysFalse() : Expressions.alwaysTrue();
            case NOT:
                return restrict(((Not) expression).child(), !positive);
            case AND: {
                And and = (And) expression;
                return combine(restrict(and.left(), positive), restrict(and.right(), positive), positive);
            }
            case OR: {
                Or or = (Or) expression;
                return combine(restrict(or.left(), positive), restrict(or.right(), positive), !positive);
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
            default:
                return Expressions.and(Expressions.notNull(predicate.term()), atom);
        }
    }

    private static Expression combine(Expression left, Expression right, boolean and) {
        if (left == null || right == null) {
            return null;
        }
        return and ? Expressions.and(left, right) : Expressions.or(left, right);
    }
}
