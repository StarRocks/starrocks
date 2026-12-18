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
import org.junit.jupiter.api.Test;

import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeFail;
import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeSuccess;

/**
 * An agg-state combinator (xxx_merge / xxx_union) called on an ordinary value is rejected with a message that says
 * it needs an agg_state argument, not with the internal "AggState's AggFunc should have AggStateDesc".
 */
public class AggStateCombinatorPlainArgumentTest {
    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        AnalyzeTestUtil.init();
    }

    @Test
    public void testPlainArgumentIsRejected() {
        analyzeFail("select sum_merge(v1) from t0",
                "sum_merge requires an agg_state argument, such as the result of sum_state(...), but got bigint(20)");
        analyzeFail("select any_value_union(v1) from t0",
                "any_value_union requires an agg_state argument, such as the result of any_value_state(...)");
        analyzeFail("select any_value_merge(cast(v1 as tinyint)) over (partition by v2) from t0",
                "any_value_merge requires an agg_state argument");
    }

    @Test
    public void testAggStateArgumentIsAccepted() {
        analyzeSuccess("select sum_merge(sum_state(v1)) from t0");
        analyzeSuccess("select any_value_union(any_value_state(v1)) from t0");
    }
}
