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

import com.starrocks.sql.ast.JoinRelation;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeFail;
import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeSuccess;

public class LateralAfterCommaTest {
    private static final String MSG = "Only support lateral join with UDTF";

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        AnalyzeTestUtil.init();
    }

    @Test
    public void testLateralNonTableFunctionAfterComma() {
        analyzeFail("select a.v1, b.v4 from t0 a, lateral t1 b", MSG);
        analyzeFail("select a.v1, x.v4 from t0 a, lateral (select v4 from t1 where t1.v4 = a.v1) x", MSG);
        analyzeFail("select * from t0 a, t1 b, lateral t2 c", MSG);
        // the same as the explicit forms
        analyzeFail("select a.v1, b.v4 from t0 a join lateral t1 b", MSG);
        analyzeFail("select a.v1, b.v4 from t0 a cross join lateral t1 b", MSG);
    }

    @Test
    public void testLateralAfterCommaInUpdateFrom() {
        analyzeFail("update tprimary set v2 = tp2.v2 from tprimary2 tp2, lateral t0 where tprimary.pk = tp2.pk", MSG);
        analyzeFail("update tprimary set v2 = tp2.v2 from t0, lateral tprimary2 tp2 where tprimary.pk = tp2.pk", MSG);
        analyzeSuccess("update tprimary set v2 = tp2.v2 from tprimary2 tp2, t0 where tprimary.pk = tp2.pk");
        analyzeSuccess("update tprimary set v2 = tp2.v2 from tprimary2 tp2 where tprimary.pk = tp2.pk");
    }

    @Test
    public void testLateralAfterCommaInParentheses() {
        analyzeFail("select * from (t0 a, lateral t1 b)", MSG);
        analyzeFail("select * from t2, (t0 a, lateral t1 b)", MSG);
        analyzeSuccess("select * from (t0 a, t1 b)");
        analyzeSuccess("select a.v1, u from (t0 a, lateral unnest([1, 2]) as t(u))");
    }

    @Test
    public void testLateralAfterCommaInDeleteUsing() {
        analyzeFail("delete from tprimary using tprimary2 tp2, lateral t0 where tprimary.pk = tp2.pk", MSG);
        analyzeFail("delete from tprimary using t0, lateral tprimary2 tp2 where tprimary.pk = tp2.pk", MSG);
        analyzeSuccess("delete from tprimary using tprimary2 tp2, t0 where tprimary.pk = tp2.pk");
        analyzeSuccess("delete from tprimary using tprimary2 tp2 where tprimary.pk = tp2.pk");
    }

    @Test
    public void testCommaJoins() {
        QueryStatement stmt = (QueryStatement) analyzeSuccess("select a.v1, u from t0 a, lateral unnest([1, 2]) as t(u)");
        JoinRelation join = (JoinRelation) ((SelectRelation) stmt.getQueryRelation()).getRelation();
        Assertions.assertTrue(join.isLateral());
        analyzeSuccess("select a.v1, u from t0 a, unnest([1, 2]) as t(u)");
        stmt = (QueryStatement) analyzeSuccess("select a.v1, b.v4 from t0 a, t1 b");
        join = (JoinRelation) ((SelectRelation) stmt.getQueryRelation()).getRelation();
        Assertions.assertFalse(join.isLateral());
        analyzeSuccess("select * from t0 a, t1 b, lateral unnest([1, 2]) as t(u)");
    }
}
