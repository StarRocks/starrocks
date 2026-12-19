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

package com.starrocks.sql.analyzer;

import com.starrocks.catalog.Function;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.type.ArrayType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeFactory;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeFail;
import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeSuccess;

public class AnalyzeArrayTest {
    @BeforeAll
    public static void beforeClass() throws Exception {
        AnalyzeTestUtil.init();
    }

    @Test
    public void testArray() {
        analyzeFail("select [1,2,3][1:2]");
        analyzeSuccess("select []");
        analyzeSuccess("select [][-1]");
        analyzeSuccess("select [1,2,3][v1] from t0");

        analyzeSuccess(" select\n" +
                "            array_contains([1], 1),\n" +
                "            array_contains(ARRAY<SMALLINT>[1], 1),\n" +
                "            array_contains(ARRAY<INT>[1], 1),\n" +
                "            array_contains(ARRAY<float>[1], cast(1.0 as float)),\n" +
                "            array_contains(ARRAY<double>[1], cast(1.0 as double)),\n" +
                "            array_contains(ARRAY<date>['2020-01-01', '2020-01-02'], cast('2020-01-2' as date)),\n" +
                "            array_contains(ARRAY<date>['2020-01-01', '2020-01-02'], cast('2020-01-1' as date)),\n" +
                "            array_contains(['x', 'y', null], null),\n" +
                "            array_contains(['x', 'y', null], 'x'),\n" +
                "            array_contains(['x', 'y', null], 'y'),\n" +
                "            array_contains([true, false, true], true),\n" +
                "            array_contains([true, false, true], false)");
        analyzeSuccess("select array_length(null)");
        analyzeSuccess("select cardinality(null)");
        analyzeSuccess("select cardinality([])");
        analyzeSuccess("select element_at([3,2], 0)");

        analyzeFail("select element_at([3,2])");
        analyzeFail("select element_at(1,[3,2])");
        analyzeSuccess("select array_concat([])");
        analyzeSuccess("select array_concat([1,2,3])");

        analyzeSuccess("select array_generate(9)");
        analyzeSuccess("select array_generate(1,9999999999999999)");
        analyzeSuccess("select array_generate(1,9999999999999999, 10000)");
        analyzeSuccess("select array_generate(1,NULL,1)");
        analyzeSuccess("select array_generate(1,NULL)");
        analyzeSuccess(" select array_generate(1, array_length([1,2,3]),1)");
        analyzeFail("select array_generate()");
        analyzeFail("select array_generate('c')");
        analyzeFail("select array_generate(a,b) from t");

    }

    @Test
    public void testArrayConcat() {
        analyzeSuccess("select array_concat([1.0, 2.0, 3.0], [2.00, 2.0])");
        analyzeSuccess("select array_concat([1.0, 2.0, 3.0], ['2.00', '2.0'])");
        analyzeFail("select array_concat([1, 2, 3], [[1, 1], [2, 2]])");
    }

    @Test
    public void testArrayFlatten() {
        analyzeFail("select array_flatten()");
        analyzeFail("select array_flatten(1)");
        analyzeFail("select array_flatten([1, 2, 3])");
        analyzeSuccess("select array_flatten([[1, 2], [1, 4]])");
    }

    @Test
    public void testNullOrEmpty() {
        analyzeFail("select null_or_empty()");
        analyzeSuccess("select null_or_empty('abc')");
        analyzeSuccess("select null_or_empty([])");
        analyzeSuccess("select null_or_empty([1, 2, 3])");
        analyzeSuccess("select null_or_empty([[1, 2], [1, 4]])");
    }

    @Test
    public void testUntypedNullInArrayPosition() {
        // An untyped NULL reaches resolvePolymorphicArrayFunction as NullType. Casting it to ArrayType
        // threw ClassCastException whenever the element argument was a complex type, even though the
        // same call with a scalar element already resolved.
        analyzeSuccess("select array_contains(NULL, 1)");
        analyzeSuccess("select array_contains(NULL, 'x')");
        analyzeSuccess("select array_contains(NULL, NULL)");
        analyzeSuccess("select array_contains(NULL, [1, 2])");
        analyzeSuccess("select array_contains(NULL, row(20, 'world'))");
        analyzeSuccess("select array_position(NULL, 1)");
        analyzeSuccess("select array_position(NULL, [1, 2])");
        // Typed arrays and a NULL element keep working.
        analyzeSuccess("select array_contains([1, 2], NULL)");
        analyzeSuccess("select array_contains(cast(NULL as array<int>), 1)");
    }

    @Test
    public void testUntypedNullWithDecimalInArrayContainsAndPosition() {
        // Issue 84420: untyped NULL with a DecimalV3 argument must resolve to concrete decimal
        // argument types rather than leaving wildcard decimal args for ImplicitCastRule to reject.
        Type decimal32 = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL32, 2, 1);
        Type decimal64 = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL64, 10, 2);
        Type decimal128 = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL128, 38, 0);

        assertResolvedArrayCallArgs("select array_contains(NULL, 1.5)", new ArrayType(decimal32), decimal32);
        assertResolvedArrayCallArgs("select array_position(NULL, 1.5)", new ArrayType(decimal32), decimal32);
        assertResolvedArrayCallArgs("select array_contains(NULL, cast(NULL as decimal(10, 2)))",
                new ArrayType(decimal64), decimal64);
        assertResolvedArrayCallArgs("select array_position(NULL, cast(NULL as decimal(10, 2)))",
                new ArrayType(decimal64), decimal64);
        assertResolvedArrayCallArgs("select array_contains(NULL, dround(NULL))",
                new ArrayType(decimal128), decimal128);
        assertResolvedArrayCallArgs("select array_position(NULL, dround(NULL))",
                new ArrayType(decimal128), decimal128);
        // Nested decimal array elements keep using the polymorphic path.
        assertResolvedArrayCallArgs("select array_contains(NULL, [1.5])",
                new ArrayType(new ArrayType(decimal32)), new ArrayType(decimal32));
        assertResolvedArrayCallArgs("select array_position(NULL, [1.5])",
                new ArrayType(new ArrayType(decimal32)), new ArrayType(decimal32));
    }

    private static void assertResolvedArrayCallArgs(String sql, Type expectedArg0, Type expectedArg1) {
        QueryStatement stmt = (QueryStatement) analyzeSuccess(sql);
        FunctionCallExpr call = (FunctionCallExpr) ((SelectRelation) stmt.getQueryRelation())
                .getOutputExpression().get(0);
        Function fn = call.getFn();
        Assertions.assertNotNull(fn);
        Assertions.assertEquals(expectedArg0, fn.getArgs()[0]);
        Assertions.assertEquals(expectedArg1, fn.getArgs()[1]);
        Assertions.assertFalse(((ArrayType) fn.getArgs()[0]).getItemType().isWildcardDecimal());
        Assertions.assertFalse(fn.getArgs()[1].isWildcardDecimal());
    }
}
