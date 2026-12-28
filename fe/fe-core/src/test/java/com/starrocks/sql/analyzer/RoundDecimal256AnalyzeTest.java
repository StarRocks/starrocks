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

import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.ScalarType;
import com.starrocks.type.Type;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeSuccess;

/**
 * round / dround / truncate on a DECIMAL256 argument resolve to their DECIMAL256 implementation and return a
 * DECIMAL256, instead of building a DECIMAL128 type with the argument's precision.
 */
public class RoundDecimal256AnalyzeTest {
    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        AnalyzeTestUtil.init();
    }

    private static FunctionCallExpr firstCall(String sql) {
        QueryStatement statement = (QueryStatement) analyzeSuccess(sql);
        return (FunctionCallExpr) ((SelectRelation) statement.getQueryRelation()).getOutputExpression().get(0);
    }

    private static void assertCall(String sql, long functionId, PrimitiveType type, int precision, int scale) {
        FunctionCallExpr call = firstCall(sql);
        Assertions.assertEquals(functionId, call.getFn().getFunctionId(), sql);
        Type returnType = call.getType();
        Assertions.assertEquals(type, returnType.getPrimitiveType(), sql);
        Assertions.assertEquals(precision, ((ScalarType) returnType).getScalarPrecision(), sql);
        Assertions.assertEquals(scale, ((ScalarType) returnType).getScalarScale(), sql);
        Assertions.assertEquals(type, call.getFn().getArgs()[0].getPrimitiveType(), sql);
    }

    @Test
    public void testDecimal256() {
        assertCall("select round(cast(v1 as decimal(76, 12))) from t0", 101273, PrimitiveType.DECIMAL256, 76, 0);
        assertCall("select round(cast(v1 as decimal(39, 5)), 2) from t0", 101283, PrimitiveType.DECIMAL256, 76, 2);
        assertCall("select dround(cast(v1 as decimal(50, 2))) from t0", 101253, PrimitiveType.DECIMAL256, 76, 0);
        assertCall("select dround(cast(v1 as decimal(50, 2)), 1) from t0", 101263, PrimitiveType.DECIMAL256, 76, 1);
        assertCall("select truncate(cast(v1 as decimal(76, 12)), 1) from t0", 101293,
                PrimitiveType.DECIMAL256, 76, 1);
        // a negative scale gives an integral result
        assertCall("select truncate(cast(v1 as decimal(50, 4)), -2) from t0", 101293, PrimitiveType.DECIMAL256, 76, 0);
        // a larger scale is capped at the precision of DECIMAL256, not of DECIMAL128
        assertCall("select round(cast(v1 as decimal(50, 4)), 60) from t0", 101283, PrimitiveType.DECIMAL256, 76, 60);
        // a column scale keeps the scale of the argument, also when the column needs a cast to INT
        assertCall("select truncate(cast(v1 as decimal(50, 4)), v2) from t0", 101293, PrimitiveType.DECIMAL256, 76, 4);
        assertCall("select round(cast(v1 as decimal(50, 4)), v2) from t0", 101283, PrimitiveType.DECIMAL256, 76, 4);
        assertCall("select dround(cast(v1 as decimal(50, 4)), cast(v2 as int)) from t0", 101263,
                PrimitiveType.DECIMAL256, 76, 4);
        // in a predicate
        analyzeSuccess("select v1 from t0 where round(cast(v1 as decimal(50, 2))) > 0");
    }

    @Test
    public void testDecimal128IsUnchanged() {
        assertCall("select round(cast(v1 as decimal(38, 9))) from t0", 10127, PrimitiveType.DECIMAL128, 38, 0);
        assertCall("select round(cast(v1 as decimal(38, 9)), 2) from t0", 10128, PrimitiveType.DECIMAL128, 38, 2);
        assertCall("select truncate(cast(v1 as decimal(18, 2)), 1) from t0", 10129, PrimitiveType.DECIMAL128, 38, 1);
        assertCall("select dround(cast(v1 as decimal(9, 2))) from t0", 10125, PrimitiveType.DECIMAL128, 38, 0);
        assertCall("select round(cast(v1 as decimal(38, 4)), 60) from t0", 10128, PrimitiveType.DECIMAL128, 38, 38);
        assertCall("select truncate(cast(v1 as decimal(38, 4)), v2) from t0", 10129, PrimitiveType.DECIMAL128, 38, 4);
        assertCall("select round(cast(v1 as decimal(18, 4)), cast(v2 as int)) from t0", 10128,
                PrimitiveType.DECIMAL128, 38, 4);
    }
}
