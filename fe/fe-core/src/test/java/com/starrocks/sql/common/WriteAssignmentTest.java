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

import com.starrocks.catalog.HiveTable;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PaimonTable;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableWriteTrait;
import com.starrocks.sql.ast.expression.ArrayExpr;
import com.starrocks.sql.ast.expression.CastExpr;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.type.ArrayType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeFactory;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class WriteAssignmentTest {
    private static final Type DECIMAL = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL32, 7, 2);
    private static final WriteAssignment CHECKED = WriteAssignment.to(new HiveTable());
    private static final WriteAssignment NOT_CHECKED = WriteAssignment.to(new OlapTable());

    private static Expr bigint() {
        SlotRef slot = new SlotRef(null, "n");
        slot.setType(IntegerType.BIGINT);
        return slot;
    }

    private static boolean keepsOverflow(Expr expr) {
        return ((CastExpr) expr).keepsDecimalOverflow();
    }

    @Test
    public void testFollowsTheTraitOfTheTable() {
        assertTrue(CHECKED.isChecked());
        assertFalse(NOT_CHECKED.isChecked());
        assertFalse(WriteAssignment.to(new PaimonTable()).isChecked());
        assertTrue(WriteAssignment.to(new Table(Table.TableType.DELTALAKE) {
            @Override
            public Set<TableWriteTrait> getWriteTraits() {
                return Set.of(TableWriteTrait.CHECKED_ASSIGNMENT);
            }
        }).isChecked());
    }

    @Test
    public void testOnlyDecimalsKeepAnOverflow() {
        ColumnRefOperator column = new ColumnRefOperator(1, IntegerType.BIGINT, "n", true);
        for (Type type : List.of(DECIMAL, IntegerType.INT)) {
            boolean isDecimal = type == DECIMAL;
            assertEquals(isDecimal, keepsOverflow(CHECKED.cast(bigint(), type)));
            assertFalse(keepsOverflow(NOT_CHECKED.cast(bigint(), type)));
            assertEquals(new CastOperator(type, column, true, isDecimal), CHECKED.cast(column, type));
            assertEquals(new CastOperator(type, column, true), NOT_CHECKED.cast(column, type));
        }
    }

    @Test
    public void testElementsOfAnArray() {
        Expr array = new ArrayExpr(new ArrayType(IntegerType.BIGINT), List.of(bigint()));
        assertTrue(keepsOverflow(CHECKED.cast(array, new ArrayType(DECIMAL)).getChild(0)));
    }

    @Test
    public void testCastBeforeCase() {
        Expr value = bigint();
        assertTrue(keepsOverflow(CHECKED.castBeforeCase(value, DECIMAL)));
        assertSame(value, CHECKED.castBeforeCase(value, IntegerType.INT));
        assertSame(value, NOT_CHECKED.castBeforeCase(value, DECIMAL));
    }
}
