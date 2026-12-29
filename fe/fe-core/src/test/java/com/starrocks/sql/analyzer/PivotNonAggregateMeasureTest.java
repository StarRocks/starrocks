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

import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeFail;
import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeSuccess;

/**
 * The PIVOT measure is parsed with the generic functionCall rule, which also yields window functions and special
 * forms that are not a FunctionCallExpr. They used to fail with a ClassCastException in the parser.
 */
public class PivotNonAggregateMeasureTest {

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        AnalyzeTestUtil.init();
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "sum(v1) over ()",
            "row_number() over (order by v1)",
            "sum(v1) over (partition by v3 order by v1 rows between current row and unbounded following)",
            "abs(v1)",
    })
    public void testNonAggregateMeasureIsRejected(String measure) {
        analyzeFail("select * from t0 pivot (" + measure + " for v2 in (1, 2, 3))",
                "Measure expression in PIVOT must use aggregate function");
    }

    @ParameterizedTest
    @ValueSource(strings = {"sum(v1)", "count(*)", "max(v1) as m"})
    public void testAggregateMeasureStillWorks(String measure) {
        analyzeSuccess("select * from t0 pivot (" + measure + " for v2 in (1, 2, 3))");
    }
}
