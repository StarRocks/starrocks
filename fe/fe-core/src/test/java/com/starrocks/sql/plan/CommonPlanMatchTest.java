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


package com.starrocks.sql.plan;

import com.starrocks.catalog.OlapTable;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.Operator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalHashAggregateOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalProjectOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.MatchExprOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;

public class CommonPlanMatchTest extends PlanTestBase {
    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        starRocksAssert.withTable("CREATE TABLE common_match (k INT, search_text VARCHAR(200), " +
                "INDEX gin_text(search_text) USING GIN(\"parser\"=\"english\",\"imp_lib\"=\"builtin\")) " +
                "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES(\"replication_num\"=\"1\")");
        OlapTable table = (OlapTable) starRocksAssert.getDb("test").getTable("common_match");
        setTableStatistics(table, 100000);
        connectContext.getSessionVariable().setCboExtractCommonPlan(true);
        connectContext.getSessionVariable().setCboCTERuseRatio(0);
    }

    @ParameterizedTest
    @ValueSource(strings = {"MATCH", "MATCH_ANY", "MATCH_ALL"})
    public void testDifferentMatchPredicatesStayOnSeparateScans(String match) throws Exception {
        for (String aggregate : List.of("count(*)", "count(k)", "sum(k)", "max(k)", "count(distinct k)")) {
            String sql = "SELECT 'etl', " + aggregate + " FROM common_match WHERE search_text " + match + " 'etl' " +
                    "UNION ALL SELECT 'okta', " + aggregate +
                    " FROM common_match WHERE search_text " + match + " 'okta'";
            assertFusion(sql, false);
        }
    }

    @Test
    public void testNestedAndOrMatchPredicates() throws Exception {
        for (String predicate : List.of(
                "search_text MATCH 'etl' AND k > 1",
                "search_text MATCH 'etl' OR k = 1",
                "(search_text MATCH 'etl' OR search_text MATCH 'okta') AND k > 1",
                "(search_text MATCH 'etl' AND k > 1) OR k = 0")) {
            String sql = "SELECT count(*) FROM common_match WHERE " + predicate +
                    " UNION ALL SELECT count(*) FROM common_match WHERE k > 2";
            assertFusion(sql, false);
        }
    }

    @Test
    public void testMatchOnGroupingKeyIsNotMovedAboveScan() throws Exception {
        String sql = "SELECT search_text, count(*) FROM common_match WHERE search_text MATCH 'etl' " +
                "GROUP BY search_text UNION ALL " +
                "SELECT search_text, count(*) FROM common_match WHERE search_text MATCH 'okta' GROUP BY search_text";
        assertFusion(sql, false);
    }

    @Test
    public void testMatchWithUnfilteredBranch() throws Exception {
        assertFusion("SELECT count(*) FROM common_match WHERE search_text MATCH 'etl' " +
                "UNION ALL SELECT count(*) FROM common_match", false);
    }

    @Test
    public void testSharedMatchStillFuses() throws Exception {
        assertFusion("SELECT 'etl', count(*) FROM common_match WHERE search_text MATCH 'etl' " +
                "UNION ALL SELECT 'again', count(*) FROM common_match WHERE search_text MATCH 'etl'", true);
        assertFusion("SELECT count(*) FROM common_match WHERE search_text MATCH 'etl' AND k > 1 " +
                "UNION ALL SELECT count(*) FROM common_match WHERE search_text MATCH 'etl' AND k > 2", true);
        assertFusion("SELECT count(*) FROM common_match WHERE search_text MATCH 'etl' " +
                "UNION ALL SELECT sum(k) FROM common_match WHERE search_text MATCH 'etl'", true);
        assertFusion("SELECT count(*) FROM common_match WHERE (search_text MATCH 'etl' OR k = 0) AND k > 1 " +
                "UNION ALL SELECT count(*) FROM common_match WHERE (search_text MATCH 'etl' OR k = 0) AND k > 2", true);
    }

    @Test
    public void testOrdinaryFiltersStillFuse() throws Exception {
        String sql = "SELECT count(*) FROM common_match WHERE k > 1 " +
                "UNION ALL SELECT count(*) FROM common_match WHERE k > 2";
        String plan = assertFusion(sql, true);
        assertContains(plan, "count_if");
    }

    @Test
    public void testUnsafeMatchDoesNotDisableOtherFusionCandidates() throws Exception {
        String sql = "SELECT count(*) FROM common_match WHERE search_text MATCH 'etl' " +
                "UNION ALL SELECT count(*) FROM common_match WHERE search_text MATCH 'okta' " +
                "UNION ALL SELECT count(*) FROM t0 WHERE v1 > 1 " +
                "UNION ALL SELECT count(*) FROM t0 WHERE v1 > 2";
        assertFusion(sql, true);
    }

    private String assertFusion(String sql, boolean expectedFusion) throws Exception {
        String plan = getFragmentPlan(sql);
        Assertions.assertEquals(expectedFusion, plan.contains("MultiCastDataSinks"), plan);
        if (sql.contains("MATCH")) {
            assertContains(plan, "MATCH");
        }
        assertMatchOnlyOnScan(getExecPlan(sql).getPhysicalPlan());
        return plan;
    }

    private void assertMatchOnlyOnScan(OptExpression expression) {
        Operator operator = expression.getOp();
        if (!(operator instanceof PhysicalScanOperator)) {
            assertNoMatch(operator.getPredicate());
        }
        if (operator.getProjection() != null) {
            operator.getProjection().getAllMaps().values().forEach(this::assertNoMatch);
        }
        if (operator instanceof PhysicalProjectOperator project) {
            project.getColumnRefMap().values().forEach(this::assertNoMatch);
            project.getCommonSubOperatorMap().values().forEach(this::assertNoMatch);
        }
        if (operator instanceof PhysicalHashAggregateOperator aggregate) {
            aggregate.getAggregations().values().forEach(this::assertNoMatch);
        }
        expression.getInputs().forEach(this::assertMatchOnlyOnScan);
    }

    private void assertNoMatch(ScalarOperator scalar) {
        if (scalar != null) {
            Assertions.assertTrue(Utils.collect(scalar, MatchExprOperator.class).isEmpty(), scalar.toString());
        }
    }
}
