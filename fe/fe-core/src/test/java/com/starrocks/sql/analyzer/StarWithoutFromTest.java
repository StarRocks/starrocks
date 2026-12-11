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

public class StarWithoutFromTest {
    private static final String NO_TABLE = "No tables used";

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        AnalyzeTestUtil.init();
    }

    @Test
    public void testStarWithoutFrom() {
        analyzeFail("select *", NO_TABLE);
        analyzeFail("select * where 1 = 1", NO_TABLE);
        analyzeFail("select *, 1", NO_TABLE);
        // unchanged: FROM DUAL already rejected any star
        analyzeFail("select * from dual", NO_TABLE);
        analyzeFail("select t0.* from dual", NO_TABLE);
    }

    @Test
    public void testStarWithoutFromInSubquery() {
        // a correlated scalar subquery: * used to expand to the NULL column of the dual relation
        analyzeFail("select (select * where v1 = 4) from t0", NO_TABLE);
        analyzeFail("select (select *) || 'x' from t0", NO_TABLE);
        analyzeFail("select * from t0 where exists (select * where v1 = 3)", NO_TABLE);
        analyzeFail("select v1 in (select *) from t0", NO_TABLE);
    }

    @Test
    public void testStarWithFrom() {
        analyzeSuccess("select * from t0");
        analyzeSuccess("select t0.* from t0");
        analyzeSuccess("select * from (values (1, 2)) v");
        analyzeSuccess("select (select max(v4) from t1 where t1.v4 = t0.v1) from t0");
        analyzeSuccess("select 1, 'a' where 1 = 1");
        analyzeSuccess("select count(*)");
    }
}
