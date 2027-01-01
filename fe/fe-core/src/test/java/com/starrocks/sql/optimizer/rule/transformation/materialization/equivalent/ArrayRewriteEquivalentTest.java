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

package com.starrocks.sql.optimizer.rule.transformation.materialization.equivalent;

import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.type.DecimalType;
import com.starrocks.type.IntegerType;
import org.junit.jupiter.api.Test;

import java.util.List;

import static com.starrocks.catalog.FunctionSet.COUNT;
import static com.starrocks.catalog.FunctionSet.MULTI_DISTINCT_COUNT;
import static com.starrocks.catalog.FunctionSet.MULTI_DISTINCT_SUM;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ArrayRewriteEquivalentTest {
    private final ArrayRewriteEquivalent equivalent = new ArrayRewriteEquivalent();
    private final ColumnRefOperator required = new ColumnRefOperator(1, IntegerType.INT, "required", false);
    private final ColumnRefOperator nullable = new ColumnRefOperator(2, IntegerType.INT, "nullable", true);

    @Test
    void rejectsMultipleArguments() {
        assertRejected(new CallOperator(COUNT, IntegerType.BIGINT, List.of(required, nullable), null, true));
        assertRejected(new CallOperator(MULTI_DISTINCT_COUNT, IntegerType.BIGINT, List.of(required, nullable)));
        assertRejected(new CallOperator(MULTI_DISTINCT_SUM, IntegerType.BIGINT, List.of(required, nullable)));
    }

    @Test
    void supportsNullableArgumentForDistinctCounts() {
        assertTrue(equivalent.isSupportPushDownRewrite(
                new CallOperator(COUNT, IntegerType.BIGINT, List.of(nullable), null, true)));
        assertTrue(equivalent.isSupportPushDownRewrite(
                new CallOperator(MULTI_DISTINCT_COUNT, IntegerType.BIGINT, List.of(nullable))));
        assertTrue(equivalent.isSupportPushDownRewrite(
                new CallOperator(COUNT, IntegerType.BIGINT, List.of(required), null, true)));
        assertTrue(equivalent.isSupportPushDownRewrite(
                new CallOperator(MULTI_DISTINCT_COUNT, IntegerType.BIGINT, List.of(required))));
        assertTrue(equivalent.isSupportPushDownRewrite(
                new CallOperator(MULTI_DISTINCT_SUM, IntegerType.BIGINT, List.of(nullable))));
    }

    @Test
    void rejectsNullableDecimal256DistinctCounts() {
        ColumnRefOperator decimal = new ColumnRefOperator(3, DecimalType.DEFAULT_DECIMAL256, "decimal", true);
        assertRejected(new CallOperator(COUNT, IntegerType.BIGINT, List.of(decimal), null, true));
        assertRejected(new CallOperator(MULTI_DISTINCT_COUNT, IntegerType.BIGINT, List.of(decimal)));
    }

    @Test
    void supportsNonNullableDecimal256DistinctCounts() {
        ColumnRefOperator decimal = new ColumnRefOperator(3, DecimalType.DEFAULT_DECIMAL256, "decimal", false);
        assertTrue(equivalent.isSupportPushDownRewrite(
                new CallOperator(COUNT, IntegerType.BIGINT, List.of(decimal), null, true)));
    }

    private void assertRejected(CallOperator call) {
        assertFalse(equivalent.isSupportPushDownRewrite(call));
        var context = new IRewriteEquivalent.RewriteEquivalentContext(call.getChild(0), call);
        assertNull(equivalent.rewrite(context, null, null, call));
    }
}
