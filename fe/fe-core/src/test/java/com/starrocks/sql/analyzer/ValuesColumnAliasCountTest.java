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
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;

import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeFail;
import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeSuccess;

public class ValuesColumnAliasCountTest {
    private static final String MSG = "VALUES list and column names list have different column counts";

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        AnalyzeTestUtil.init();
    }

    @Test
    public void testFewerAliasesThanColumns() {
        analyzeFail("select * from (values (1, 2)) v (a)", MSG);
        analyzeFail("select * from (values (1, 2, 3), (4, 5, 6)) v (a, b)", MSG);
        analyzeFail("select a from (values (1, 2)) v (a)", MSG);
    }

    @Test
    public void testMoreAliasesThanColumns() {
        analyzeFail("select * from (values (1, 2)) v (a, b, c)", MSG);
        analyzeFail("select * from (values (1)) v (a, b)", MSG);
    }

    @Test
    public void testMatchingAliases() {
        QueryStatement stmt = (QueryStatement) analyzeSuccess("select * from (values (1, 2)) v (a, b)");
        Assertions.assertEquals(List.of("a", "b"), stmt.getQueryRelation().getColumnOutputNames());
        stmt = (QueryStatement) analyzeSuccess("select * from (values (1, 2)) v");
        Assertions.assertEquals(List.of("column_0", "column_1"), stmt.getQueryRelation().getColumnOutputNames());
        analyzeSuccess("select * from (select 1, 2) v (a, b)");
        analyzeFail("select * from (select 1, 2) v (a)",
                "SELECT list and column names list have different column counts");
    }
}
