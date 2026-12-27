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

public class StructSubfieldChainTest {
    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        AnalyzeTestUtil.init();
    }

    @Test
    public void testChainThroughNonStructField() {
        analyzeFail("select named_struct('a', 1).a.b",
                "Cannot resolve subfield 'b' of type tinyint(4), it is not a struct type");
        analyzeFail("select named_struct('a', v1 = 10, 'b', v2 = 1).b.c from t0",
                "Cannot resolve subfield 'c' of type boolean, it is not a struct type");
        analyzeFail("select named_struct('a', named_struct('x', 1)).a.x.y.z",
                "Cannot resolve subfield 'y' of type tinyint(4), it is not a struct type");
        // a struct column is resolved as a column path, which already reports this cleanly
        analyzeFail("select (vs).a.b from ttypes", "Column '`vs`.`a`.`b`' cannot be resolved");
    }

    @Test
    public void testValidChains() {
        analyzeSuccess("select named_struct('a', 1).a");
        analyzeSuccess("select named_struct('a', named_struct('x', 1)).a.x");
        analyzeSuccess("select vs.a from ttypes");
        analyzeFail("select named_struct('a', 1).c", "Struct subfield 'c' cannot be resolved");
    }
}
