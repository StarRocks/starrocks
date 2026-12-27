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

public class SubstrArgumentCountTest {
    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        AnalyzeTestUtil.init();
    }

    @Test
    public void testWrongArgumentCountKeepsArguments() {
        analyzeFail("select substr('abcdef', 1, 2, 3)",
                "No matching function with signature: substr(varchar, tinyint(4), tinyint(4), tinyint(4)).");
        analyzeFail("select substring('abcdef', 2, 3, 4, 5)",
                "No matching function with signature: substring(varchar, tinyint(4), tinyint(4), tinyint(4), tinyint(4)).");
        analyzeFail("select substr('abcdef')",
                "No matching function with signature: substr(varchar).");
        analyzeFail("select substr(v1) from t0",
                "No matching function with signature: substr(bigint(20)).");
    }

    @Test
    public void testValidArgumentCount() {
        analyzeSuccess("select substr('abcdef', 2, 3)");
        analyzeSuccess("select substring('abcdef', 2)");
        analyzeSuccess("select substr(cast(v1 as varchar), v2, 1) from t0");
    }
}
