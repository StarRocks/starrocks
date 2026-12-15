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
import com.starrocks.sql.ast.expression.AnalyticExpr;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeSuccess;

/**
 * A syntax-sugar function name (boolor_agg is bool_or) must be rewritten when the call has an OVER clause too.
 */
public class WindowFunctionSyntaxSugarTest {
    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        AnalyzeTestUtil.init();
    }

    @Test
    public void testBoolOrAggWithOver() {
        QueryStatement stmt = (QueryStatement) analyzeSuccess("select v1, boolor_agg(v2 > 1) over () from t0");
        AnalyticExpr analyticExpr = (AnalyticExpr) ((SelectRelation) stmt.getQueryRelation()).getOutputExpression().get(1);
        Assertions.assertEquals("bool_or", analyticExpr.getFnCall().getFunctionName());

        analyzeSuccess("select v1, boolor_agg(v2 > 1) over (partition by v3) from t0");
        analyzeSuccess("select v1, boolor_agg(v2 > 1) over (partition by v3 order by v1) from t0");
        analyzeSuccess("select v1, bool_or(v2 > 1) over (partition by v3) from t0");
        analyzeSuccess("select v3, boolor_agg(v2 > 1) from t0 group by v3");
    }
}
