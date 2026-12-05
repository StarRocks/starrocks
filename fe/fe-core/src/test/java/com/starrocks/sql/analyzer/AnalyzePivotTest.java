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

import com.starrocks.common.Config;
import com.starrocks.sql.ast.PivotRelation;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.stream.Collectors;

import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeFail;
import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeSuccess;

public class AnalyzePivotTest {

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        AnalyzeTestUtil.init();
    }

    @Test
    public void testPivot() {
        analyzeSuccess("select * from t0 pivot (sum(v1) for v2 in (1, 2, 3))");
        analyzeSuccess("select * from t0 pivot (sum(v1), count(*) for v2 in (1, 2, 3))");
        analyzeSuccess("select * from t0 pivot (sum(v1), count(*) for (v2, v3) in ((1,1), (2, 2), (3, 3)))");

        // alias
        analyzeSuccess("select * from t0 pivot (sum(v1) as s for v2 in (1, 2, 3))");
        analyzeSuccess("select * from t0 pivot (sum(v1) as s, count(*) as c for v2 in (1, 2, 3))");
        analyzeSuccess("select * from t0 " +
                "pivot (sum(v1) as s, count(*) as c for (v2, v3) in ((1,1), (2, 2), (3, 3)))");

        analyzeSuccess("select * from t0 pivot (sum(v1) as s for v2 in (1 as one, 2 as two, 3 as three))");
        analyzeSuccess("select * from t0 " +
                "pivot (sum(v1) as s, count(*) as c for v2 in (1 as one, 2 as two, 3 as three))");
        analyzeSuccess("select * from t0 " +
                "pivot (sum(v1) as s, count(*) as c for (v2, v3) in ((1,1) as one , (2, 2) as two, (3, 3) as three))");

        // null
        analyzeSuccess("select * from t0 pivot (sum(v1) as s for v2 in (1, 2, 3, null))");
        analyzeSuccess("select * from t0 " +
                "pivot (sum(v1) as s, count(*) as c for (v2, v3) in ((null, null) as one , (2, 2) as two, (3, 3) as three))");

        // order by
        analyzeSuccess("select * from t0 " +
                "pivot (count(*) as c for (v2, v3) in ((1,1) as one , (2, 2) as two, (3, 3) as three))" +
                "order by v1 limit 2");

        // type
        analyzeSuccess("select * from t0 pivot (sum(v1) for v2 in (1.5, 2.5, 3.5))");

        // not aggregate function
        analyzeFail("select * from t0 pivot (abs(v1) for v2 in (1, 2, 3))",
                "Measure expression in PIVOT must use aggregate function");
    }

    private static List<String> pivotGroupByColumns(String sql) {
        QueryStatement stmt = (QueryStatement) analyzeSuccess(sql);
        PivotRelation pivot = (PivotRelation) ((SelectRelation) stmt.getQueryRelation()).getRelation();
        return pivot.getGroupByKeys().stream()
                .map(e -> ((SlotRef) e).getColumnName().toLowerCase())
                .collect(Collectors.toList());
    }

    @Test
    public void testPivotTableGroupByVisibleColumnsOnly() {
        // invisible fields of a table scope (e.g. _tablet_id_) must not become implicit grouping keys
        boolean oldEnableVirtualColumns = Config.enable_virtual_columns;
        Config.enable_virtual_columns = true;
        try {
            Assertions.assertEquals(List.of("v3"),
                    pivotGroupByColumns("select * from t0 pivot (sum(v1) for v2 in (1, 2))"));
            Assertions.assertEquals(List.of("v3"),
                    pivotGroupByColumns("select * from (select * from t0) t pivot (sum(v1) for v2 in (1, 2))"));
            Assertions.assertEquals(List.of(),
                    pivotGroupByColumns("select * from t0 pivot (sum(v1) for (v2, v3) in ((1, 1), (2, 2)))"));
            Assertions.assertEquals(List.of("v3", "v4", "v5", "v6"),
                    pivotGroupByColumns("select * from t0 join t1 on v1 = v4 pivot (sum(v1) for v2 in (1, 2))"));
        } finally {
            Config.enable_virtual_columns = oldEnableVirtualColumns;
        }
    }
}
