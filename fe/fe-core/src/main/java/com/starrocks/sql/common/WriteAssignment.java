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

package com.starrocks.sql.common;

import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableWriteTrait;
import com.starrocks.sql.ast.IcebergRewriteStmt;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.expression.ArrayExpr;
import com.starrocks.sql.ast.expression.CastExpr;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.MapExpr;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.type.Type;

/**
 * Casts the values that a statement writes to the types of their columns. For a table with
 * {@link TableWriteTrait#CHECKED_ASSIGNMENT} the cast keeps an overflow for the sink to report. So far this covers only
 * DECIMALs, also in an ARRAY, MAP or STRUCT. The callers do not need to know which types it covers.
 */
public final class WriteAssignment {
    private final boolean checked;

    private WriteAssignment(boolean checked) {
        this.checked = checked;
    }

    public static WriteAssignment to(Table table) {
        return new WriteAssignment(table.getWriteTraits().contains(TableWriteTrait.CHECKED_ASSIGNMENT));
    }

    public static WriteAssignment of(InsertStmt stmt) {
        // A rewrite of data files keeps the values that they already have
        return stmt instanceof IcebergRewriteStmt ? new WriteAssignment(false) : to(stmt.getTargetTable());
    }

    public boolean isChecked() {
        return checked;
    }

    public Expr cast(Expr value, Type columnType) {
        Expr result = TypeManager.addCastExpr(value, columnType);
        return result != value && keepsOverflow(columnType) ? keepOverflow(result) : result;
    }

    public ScalarOperator cast(ScalarOperator value, Type columnType) {
        return new CastOperator(columnType, value, true, keepsOverflow(columnType));
    }

    /**
     * For a value that becomes a branch of a CASE, before the analysis. The CASE takes the common type of its branches,
     * which for two DECIMALs may be DOUBLE: a value that is already of the type of its column keeps its digits.
     */
    public Expr castBeforeCase(Expr value, Type columnType) {
        return keepsOverflow(columnType) ? new CastExpr(columnType, value).withDecimalOverflowKept(true) : value;
    }

    private boolean keepsOverflow(Type columnType) {
        return checked && CastOperator.containsDecimalV3(columnType);
    }

    private static Expr keepOverflow(Expr expr) {
        if (expr instanceof CastExpr cast && cast.isImplicit()) {
            return cast.withDecimalOverflowKept(true);
        }
        if (expr instanceof ArrayExpr || expr instanceof MapExpr) {
            // addCastExpr() casts the elements
            for (int i = 0; i < expr.getChildren().size(); i++) {
                expr.setChild(i, keepOverflow(expr.getChild(i)));
            }
        }
        return expr;
    }
}
