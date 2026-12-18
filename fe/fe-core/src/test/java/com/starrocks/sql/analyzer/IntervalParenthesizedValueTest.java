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
import com.starrocks.sql.ast.SelectListItem;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.expression.TimestampArithmeticExpr;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeSuccess;

public class IntervalParenthesizedValueTest {
    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        AnalyzeTestUtil.init();
    }

    private static SelectListItem firstItem(String sql) {
        QueryStatement stmt = (QueryStatement) analyzeSuccess(sql);
        return ((SelectRelation) stmt.getQueryRelation()).getSelectList().getItems().get(0);
    }

    @Test
    public void testParenthesizedIntervalAtEndOfSelectItem() {
        for (String sql : new String[] {
                "select th + interval (1) day from tall",
                "select th + interval (tc + 1) day from tall",
                "select th - interval (7) month from tall",
                "select ti + interval (1) week from tall",
                "select th + interval (1) millisecond from tall"}) {
            SelectListItem item = firstItem(sql);
            Assertions.assertTrue(item.getExpr() instanceof TimestampArithmeticExpr, sql);
            Assertions.assertNull(item.getAlias(), sql);
        }
        SelectListItem item = firstItem("select th + interval (1) day as x from tall");
        Assertions.assertTrue(item.getExpr() instanceof TimestampArithmeticExpr);
        Assertions.assertEquals("x", item.getAlias());
    }

    @Test
    public void testUnitKeywordAsAliasStillWorks() {
        SelectListItem item = firstItem("select abs(-1) day from tall");
        Assertions.assertEquals("day", item.getAlias());
        analyzeSuccess("select date_add(th, interval (1) day) from tall");
        analyzeSuccess("select th from tall where th < date '2026-01-01' + interval (1) day");
    }
}
