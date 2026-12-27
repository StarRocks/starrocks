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
 * When a decimal function such as if() finds no common type for its arguments, the error names the
 * argument types, not the INVALID_TYPE placeholder they were normalized to.
 */
public class DecimalFunctionNoMatchMessageTest {
    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        AnalyzeTestUtil.init();
    }

    @Test
    public void testIfWithIncompatibleBranches() {
        analyzeFail("select if(v1 > 1, v_varbinary, cast(v1 as decimal(10, 2))) from tbinary, t0",
                "No matching function with signature: if(boolean, varbinary(1048576), decimal(10, 2))");
    }

    @Test
    public void testCompatibleBranchesStillWork() {
        analyzeSuccess("select if(v1 > 1, cast(v1 as decimal(10, 2)), cast(v2 as decimal(12, 4))) from t0");
        analyzeSuccess("select coalesce(cast(v1 as decimal(10, 2)), v2) from t0");
    }
}
