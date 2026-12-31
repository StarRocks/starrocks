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
import com.starrocks.catalog.Table;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.EmptyStatisticStorage;
import org.apache.commons.lang3.StringUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.HashSet;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class CTEPlanTest extends PlanTestBase {
    private static class TestStorage extends EmptyStatisticStorage {
        @Override
        public ColumnStatistic getColumnStatistic(Table table, String column) {
            return new ColumnStatistic(0, 2000000, 0, 8, 2000000);
        }
    }

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();

        GlobalStateMgr globalStateMgr = connectContext.getGlobalStateMgr();
        globalStateMgr.setStatisticStorage(new TestStorage());

        OlapTable t0 = (OlapTable) globalStateMgr.getLocalMetastore().getDb("test").getTable("t0");
        setTableStatistics(t0, 20000000);

        OlapTable t1 = (OlapTable) globalStateMgr.getLocalMetastore().getDb("test").getTable("t1");
        setTableStatistics(t1, 2000000);
    }

    @BeforeEach
    public void alwaysCTEReuse() {
        connectContext.getSessionVariable().setCboCTERuseRatio(0);
    }

    @AfterEach
    public void defaultCTEReuse() {
        connectContext.getSessionVariable().setCboCTERuseRatio(1.5);
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(0);
        connectContext.getSessionVariable().setCboCTEForceReuseLimitWithoutOrderBy(true);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testMultiFlatCTE(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql = "with x0 as (select * from t0), x1 as (select * from t1) " +
                "select * from (select * from x0 union all select * from x1 union all select * from x0) tt;";
        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("MultiCastDataSinks\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 02\n" +
                "    RANDOM\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 07\n" +
                "    RANDOM"));
        Assertions.assertTrue(plan.contains("  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 06\n" +
                "    RANDOM\n" +
                "\n" +
                "  5:OlapScanNode\n" +
                "     TABLE: t1"));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testMultiContainsCTE(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql = "with x0 as (select * from t0), x1 as (select * from x0) " +
                "select * from (select * from x0 union all select * from x1 union all select * from x0) tt;";
        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("MultiCastDataSinks\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 02\n" +
                "    RANDOM\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 05\n" +
                "    RANDOM\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 08\n" +
                "    RANDOM"));
    }

    @Test
    public void testNestedCTEReuseUnderForceInlineLimit() throws Exception {
        // Regression: when the number of distinct reused CTE moulds exceeds cbo_cte_max_limit,
        // isForceInline() flips true partway through transform (and stays true). A nested CTE (x2)
        // that was already registered/anchored must keep being re-anchored in every duplicated copy
        // of its enclosing CTE's (x1) definition. Otherwise the later copies emit consumes for x2
        // with no matching anchor in that copy, leaving unclosed CTE ids at the memo root and
        // failing with "no executable plan for this sql".
        int oldLimit = connectContext.getSessionVariable().getCboCTEMaxLimit();
        connectContext.getSessionVariable().setCboCTEMaxLimit(1);
        connectContext.getSessionVariable().setCboCTERuseRatio(0);
        try {
            String sql = "WITH x1 as (" +
                    "   WITH x2 as (SELECT * FROM t0)" +
                    "   SELECT * from x2 " +
                    "   UNION ALL " +
                    "   SELECT * from x2 " +
                    ") \n" +
                    "SELECT * from x1 " +
                    "UNION ALL " +
                    "SELECT * from x1 ";
            // Must produce an executable plan (no "no executable plan for this sql").
            String plan = getFragmentPlan(sql);
            Assertions.assertTrue(plan.contains("TABLE: t0"), plan);
        } finally {
            connectContext.getSessionVariable().setCboCTEMaxLimit(oldLimit);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testFromUseCte(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql = "with x0 as (select * from t0) " +
                "select * from (" +
                "   with x1 as (select * from t1) " +
                "   select * from x1 join x0 on x1.v4 = x0.v1" +
                ") tt";
        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  3:HASH JOIN\n" +
                "  |  join op: INNER JOIN (BROADCAST)\n" +
                "  |  colocate: false, reason: \n" +
                "  |  equal join conjunct: 1: v4 = 4: v1"), plan);
        Assertions.assertFalse(plan.contains("MultiCastDataSinks"));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testSubqueryUserSameCTE(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql = "with x0 as (select * from t0) " +
                "select * from x0 x,t1 y where v1 in (select v2 from x0 z where z.v1 = x.v1)";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  MultiCastDataSinks\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 01\n" +
                "    RANDOM\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 03\n" +
                "    RANDOM");

        sql = "with x0 as (select * from t0) " +
                "select * from x0 t,t1 where v1 in (select v2 from x0 where t.v1 = v1)";
        plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("MultiCastDataSinks\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 01\n" +
                "    RANDOM\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 03\n" +
                "    RANDOM"));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testCTEJoinReorderLoseStatistics(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        connectContext.getSessionVariable().setMaxTransformReorderJoins(1);

        String sql = "with xx as (select * from t0) select * from xx as x0 join xx as x1 on x0.v1 = x1.v1;";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  MultiCastDataSinks\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 01\n" +
                "    RANDOM\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 04\n" +
                "    RANDOM");

        connectContext.getSessionVariable().setMaxTransformReorderJoins(4);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testOneCTEInline(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql = "with x0 as (select * from t0), x1 as (select * from t1) " +
                "select * from (select * from x0 union all select * from x1 union all select * from x0) tt;";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "MultiCastDataSinks\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 02\n" +
                "    RANDOM\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 07\n" +
                "    RANDOM");
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testOneCTEInlineComplex(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql = "with x0 as (select * from t0), x1 as (select * from x0) " +
                "select * from x1;";
        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  RESULT SINK\n" +
                "\n" +
                "  0:OlapScanNode\n" +
                "     TABLE: t0"));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testOneCTEInlineComplex2(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql = "with x0 as (select * from t0), x1 as (select * from x0), x2 as (select * from x1), " +
                "x3 as (select * from x2) " +
                "select * from x3;";
        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("  RESULT SINK\n" +
                "\n" +
                "  0:OlapScanNode\n" +
                "     TABLE: t0"));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testCTEPredicate(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql = "with xx as (select * from t0) " +
                "select x1.v1 from xx x1 join xx x2 on x1.v2=x2.v3 where x1.v3 = 4 and x2.v2=3;";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  0:OlapScanNode\n" +
                "     TABLE: t0\n" +
                "     PREAGGREGATION: ON\n" +
                "     PREDICATES: (2: v2 = 3) OR (3: v3 = 4)");
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testCTELimit(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql = "with xx as (select * from t0) " +
                "select x1.v1 from (select * from xx limit 1) x1 " +
                "join (select * from xx limit 3) x2 on x1.v2=x2.v3;";
        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("MultiCastDataSinks"));
        Assertions.assertTrue(plan.contains("cardinality=1\n" +
                "     avgRowSize=24.0\n" +
                "     limit: 3"));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testCTEPredicateLimit(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql = "with xx as (select * from t0) " +
                "select x1.v1 from " +
                "(select * from xx where xx.v2 = 2 limit 1) x1 join " +
                "(select * from xx where xx.v3 = 4 limit 3) x2 on x1.v2=x2.v3;";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "0:OlapScanNode\n" +
                "     TABLE: t0\n" +
                "     PREAGGREGATION: ON\n" +
                "     PREDICATES: (3: v3 = 4) OR (2: v2 = 2)\n" +
                "     partitions=0/1\n" +
                "     rollup: t0\n" +
                "     tabletRatio=0/0\n" +
                "     tabletList=\n" +
                "     cardinality=1\n" +
                "     avgRowSize=24.0\n");
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testCTEPruneColumns(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql = "with xx as (select * from t0) select v1 from xx union all select v2 from xx;";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "MultiCastDataSinks\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 02\n" +
                "    RANDOM\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 05\n" +
                "    RANDOM");
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testComplexCTE(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql = "WITH " +
                "  s AS (select * from t0), \n" +
                "  a AS (select * from s), \n" +
                "  a2 AS (select * from s), \n" +
                "  b AS (" +
                "    select v3, v1, v2 from s\n" +
                "    UNION\n" +
                "    select v3 + 1, v1 + 2, v2 + 3 from s" +
                "  )\n" +
                "  select * from b;";
        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("MultiCastDataSinks\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 02\n" +
                "    RANDOM\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 05\n" +
                "    RANDOM"));
    }

    @ParameterizedTest
    @ValueSource(ints = {0})
    public void testComplexCTEAllCostInline(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        connectContext.getSessionVariable().setCboCTERuseRatio(Double.MAX_VALUE);

        String sql = "WITH x1 AS (select * from t0), \n" +
                " x2 AS (select * from x1) \n" +
                " select * " +
                " from (select x2.* from x1 join x2 on x1.v2 = x2.v2) as s1" +
                " join (select x1.* from x1 join x2 on x1.v3 = x2.v3) as s2 on s1.v2 = s2.v2;";
        String plan = getFragmentPlan(sql);
        Assertions.assertFalse(plan.contains("MultiCastDataSinks"));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testSubqueryWithPushPredicate(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql = "select * from " +
                "(with xx as (select * from t0) select x1.* from xx x1 join xx x2 on x1.v2 = x2.v2) s " +
                "where s.v1 = 2;";

        String plan = getFragmentPlan(sql);
        defaultCTEReuse();
        assertContains(plan, "3:SELECT\n" +
                "  |  predicates: 4: v1 = 2\n" +
                "  |  \n" +
                "  2:Project\n" +
                "  |  <slot 4> : 1: v1\n" +
                "  |  <slot 5> : 2: v2\n" +
                "  |  <slot 6> : 3: v3");
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testSubqueryWithPushLimit(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sqlWithPredicate = "select * from " +
                "(with xx as (select * from t0) " +
                "select x1.* from xx x1 left outer join[broadcast] xx x2 on x1.v2 = x2.v2) s " +
                "where s.v1 = 2 limit 10;";

        connectContext.getSessionVariable().setEnableMultiCastLimitPushDown(false);
        String plan = getFragmentPlan(sqlWithPredicate);
        Assertions.assertTrue(plan.contains("  3:SELECT\n" +
                "  |  predicates: 4: v1 = 2\n" +
                "  |  limit: 10"));

        connectContext.getSessionVariable().setEnableMultiCastLimitPushDown(true);
        plan = getFragmentPlan(sqlWithPredicate);
        Assertions.assertFalse(plan.contains("  1:EXCHANGE\n" +
                "     limit: 10"));

        String sqlWithoutPredicate = "select * from " +
                "(with xx as (select * from t0) " +
                "select x1.* from xx x1 left outer join[broadcast] xx x2 on x1.v2 = x2.v2) s " +
                "limit 10;";

        connectContext.getSessionVariable().setEnableMultiCastLimitPushDown(false);
        plan = getFragmentPlan(sqlWithoutPredicate);
        Assertions.assertFalse(plan.contains("  3:SELECT\n" +
                "  |  predicates: 4: v1 = 2\n" +
                "  |  limit: 10"));

        connectContext.getSessionVariable().setEnableMultiCastLimitPushDown(true);
        plan = getFragmentPlan(sqlWithoutPredicate);
        Assertions.assertTrue(plan.contains("  1:EXCHANGE\n" +
                "     limit: 10"));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testLeftJoinCTEWithConstOnPredicates(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql1 = "WITH \n" +
                "    w_t0 as (SELECT * FROM t0) \n" +
                "SELECT * \n" +
                "FROM t1 LEFT JOIN w_t0 \n" +
                "ON t1.v4 = w_t0.v1 \n" +
                "AND false;\n";

        getFragmentPlan(sql1);

        String sql2 = "WITH \n" +
                "    w_t0 as (SELECT * FROM t0) \n" +
                "SELECT * \n" +
                "FROM w_t0 LEFT JOIN t1 \n" +
                "ON t1.v4 = w_t0.v1 \n" +
                "AND true;\n";

        getFragmentPlan(sql2);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testCTEConsumeTuple(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql = "WITH w_t0 as (SELECT * FROM t0) \n" +
                "SELECT x0.v1, x1.v2 FROM  w_t0 x0, w_t0 x1";

        String plan = getFragmentPlan(sql);
        assertContains(plan, "MultiCastDataSinks\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 01\n" +
                "    RANDOM\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 03\n" +
                "    RANDOM");

        String thrift = getThriftPlan(sql);
        assertNotContains(thrift, "tuple_id:3");
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testCTEAnchorOperatorOutputColumns(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql = "SELECT \n" +
                "  CAST(\n" +
                "    (CAST(t1.v4 AS FLOAT) IN ((SELECT subt0.v1 FROM t0 AS subt0 WHERE NULL))) \n" +
                "    AND CAST(\n" +
                "      CAST(t1.v4 AS FLOAT) IN ((SELECT subt0.v1 FROM t0 AS subt0 WHERE NULL)) AS BOOLEAN\n" +
                "    ) AS INT\n" +
                "  ) as count \n" +
                "FROM (SELECT t1.v4 FROM t1) t1";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "33:Project\n" +
                "  |  <slot 12> : CAST((7: expr) AND (CASE WHEN (16: countRows IS NULL) OR (16: countRows = 0) " +
                "THEN FALSE WHEN CAST(CAST(1: v4 AS FLOAT) AS DOUBLE) IS NULL THEN NULL WHEN 14: cast IS NOT NULL " +
                "THEN TRUE WHEN 17: countNotNulls < 16: countRows THEN NULL ELSE FALSE END) AS INT)\n");
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testCTEAnchorOperatorOutputColumns1(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql = "SELECT (t1.v4 IN (SELECT subt0.v1 FROM t0 AS subt0 WHERE NULL)) IS NULL\n" +
                "FROM t1";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "16:Project\n" +
                "  |  <slot 8> : CASE WHEN (11: countRows IS NULL) OR (11: countRows = 0) " +
                "THEN FALSE WHEN 1: v4 IS NULL THEN NULL WHEN 9: v1 IS NOT NULL " +
                "THEN TRUE WHEN 12: countNotNulls < 11: countRows THEN NULL ELSE FALSE END IS NULL\n");
    }

    @ParameterizedTest
    @ValueSource(ints = {0})
    public void testEmptyPredicate(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        connectContext.getSessionVariable().setCboCTERuseRatio(2);
        String sql = "WITH w_t0 as (SELECT * FROM t0) \n" +
                "SELECT v1, v2, v3 FROM  w_t0 x0 where false union select v1, v2, v3 from w_t0 x1 where abs(1) = 2";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  PARTITION: RANDOM\n" +
                "\n" +
                "  RESULT SINK\n" +
                "\n" +
                "  2:AGGREGATE (update finalize)");
    }

    @ParameterizedTest
    @ValueSource(ints = {0})
    public void testEmptyCTE(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql = "WITH w_t0 as (SELECT * FROM t0), " +
                "          w_t1 as (select * from t1)\n" +
                "SELECT v1, v2, v3 FROM w_t0 x0 where false " +
                "union " +
                "select v1, v2, v3 from w_t0 x1 where abs(1) = 2 " +
                "union " +
                "select v4, v5, v6 from w_t1 x2 where 1 > 2 " +
                "union " +
                "select v4, v5, v6 from w_t1 x2 where not null ";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  PARTITION: RANDOM\n" +
                "\n" +
                "  RESULT SINK\n" +
                "\n" +
                "  2:AGGREGATE (update finalize)\n");
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testCTEExchangePruneColumn(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql = "WITH w_t0 as (SELECT * FROM t0) \n" +
                "SELECT x0.v1, x1.v2 FROM  w_t0 x0, w_t0 x1";

        String thrift = getThriftPlan(sql);
        assertContains(thrift, "TMultiCastDataStreamSink");
        assertContains(thrift, "dest_dop:0, output_columns:[1]");
        assertContains(thrift, "dest_dop:0, output_columns:[2]");
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testMultiNestCTE(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTERuseRatio(10000);
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql = "WITH x1 as (" +
                "   WITH x2 as (SELECT * FROM t0)" +
                "   SELECT * from x2 " +
                "   UNION ALL " +
                "   SELECT * from x2 " +
                ") \n" +
                "SELECT * from x1 " +
                "UNION ALL " +
                "SELECT * from x1 ";
        if (forceReuseNodeCount != 1) {
            defaultCTEReuse();
            String plan = getFragmentPlan(sql);
            Assertions.assertEquals(4, StringUtils.countMatches(plan, "TABLE: t0"));
            Assertions.assertEquals(0, StringUtils.countMatches(plan, "MultiCastDataSinks"));
        }

        alwaysCTEReuse();
        String plan = getFragmentPlan(sql);
        Assertions.assertEquals(1, StringUtils.countMatches(plan, "TABLE: t0"));
        Assertions.assertEquals(2, StringUtils.countMatches(plan, "MultiCastDataSinks"));
    }


    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testMultiNestCTE2(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTERuseRatio(10000);
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql = "WITH x1 as (" +
                "   WITH x2 as (" +
                "       WITH x3 as (SELECT * FROM t0)" +
                "       SELECT * FROM x3 " +
                "       UNION ALL " +
                "       SELECT * FROM x3 " +
                "   )" +
                "   SELECT * from x2 " +
                "   UNION ALL " +
                "   SELECT * from x2 " +
                ") \n" +
                "SELECT * from x1 " +
                "UNION ALL " +
                "SELECT * from x1 ";
        if (forceReuseNodeCount != 1) {
            defaultCTEReuse();
            String plan = getFragmentPlan(sql);
            Assertions.assertEquals(8, StringUtils.countMatches(plan, "TABLE: t0"));
            Assertions.assertEquals(0, StringUtils.countMatches(plan, "MultiCastDataSinks"));
        }

        alwaysCTEReuse();
        String plan = getFragmentPlan(sql);
        Assertions.assertEquals(1, StringUtils.countMatches(plan, "TABLE: t0"));
        Assertions.assertEquals(3, StringUtils.countMatches(plan, "MultiCastDataSinks"));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testMultiNestCTE3(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTERuseRatio(10000000);
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql = "WITH x1 as (" +
                "   WITH x2 as (SELECT * FROM t0)" +
                "   SELECT * from x2 " +
                "   UNION ALL " +
                "   SELECT * from x2 " +
                ") \n" +
                "SELECT * from (" +
                "   with x3 as (" +
                "       SELECT * from x1 " +
                "       UNION ALL " +
                "       SELECT * from x1 " +
                "   )" +
                "   select * from x3" +
                "   union all " +
                "   select * from x3" +
                ") x4 ";
        if (forceReuseNodeCount != 1) {
            String plan = getFragmentPlan(sql);
            defaultCTEReuse();
            Assertions.assertEquals(8, StringUtils.countMatches(plan, "TABLE: t0"));
            Assertions.assertEquals(0, StringUtils.countMatches(plan, "MultiCastDataSinks"));
        }

        alwaysCTEReuse();
        String plan = getFragmentPlan(sql);
        Assertions.assertEquals(1, StringUtils.countMatches(plan, "TABLE: t0"));
        Assertions.assertEquals(3, StringUtils.countMatches(plan, "MultiCastDataSinks"));
    }

    @ParameterizedTest
    @ValueSource(ints = {0})
    public void testMultiNestCTE4(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        connectContext.getSessionVariable().setCboCTERuseRatio(Double.MAX_VALUE);
        String sql = "WITH x1 as (" +
                "   WITH x2 as (SELECT * FROM t0)" +
                "   SELECT * from x2 " +
                "   UNION ALL " +
                "   SELECT * from x2 " +
                ") \n" +
                "SELECT * from (" +
                "   with x3 as (" +
                "       SELECT * from x1 " +
                "       UNION ALL " +
                "       SELECT * from x1 " +
                "   )" +
                "   select * from x3" +
                "   union all " +
                "   select * from x3" +
                ") x4 join (" +
                "   with x5 as (" +
                "       SELECT * from x1 " +
                "       UNION ALL " +
                "       SELECT * from x1 " +
                "   )" +
                "   select * from x5" +
                "   union all " +
                "   select * from x5" +
                ") x7";
        if (forceReuseNodeCount != 1) {
            String plan = getFragmentPlan(sql);
            defaultCTEReuse();
            Assertions.assertEquals(16, StringUtils.countMatches(plan, "TABLE: t0"));
            Assertions.assertEquals(0, StringUtils.countMatches(plan, "MultiCastDataSinks"));
        }

        alwaysCTEReuse();
        String plan = getFragmentPlan(sql);
        Assertions.assertEquals(1, StringUtils.countMatches(plan, "TABLE: t0"));
        Assertions.assertEquals(4, StringUtils.countMatches(plan, "MultiCastDataSinks"));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testMultiRefCTE(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql = "WITH x1 as (" +
                " select * from t0" +
                "), " +
                " x2 as (" +
                " select * from x1" +
                " union all" +
                " select * from x1" +
                ")" +
                "SELECT * from x1 " +
                "UNION ALL " +
                "SELECT * from x2 ";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  MultiCastDataSinks\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 02\n" +
                "    RANDOM\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 06\n" +
                "    RANDOM\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 09\n" +
                "    RANDOM\n" +
                "\n" +
                "  0:OlapScanNode");
    }

    @ParameterizedTest
    @ValueSource(ints = {0})
    public void testCTELimitNumInline(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        connectContext.getSessionVariable().setCboCTEMaxLimit(4);
        defaultCTEReuse();
        String sql = "with x1 as (select * from t0),\n" +
                "     x2 as (select * from t0),\n" +
                "     x3 as (select * from t0),\n" +
                "     x4 as (select * from t0),\n" +
                "     x5 as (select * from t0)\n" +
                "select * from x1 union all\n" +
                "select * from x1 union all\n" +
                "select * from x2 union all\n" +
                "select * from x2 union all\n" +
                "select * from x3 union all\n" +
                "select * from x3 union all\n" +
                "select * from x4 union all\n" +
                "select * from x4 union all\n" +
                "select * from x5 union all\n" +
                "select * from x5;";
        String plan = getFragmentPlan(sql);
        connectContext.getSessionVariable().setCboCTEMaxLimit(10);
        System.out.println(plan);
        Assertions.assertFalse(plan.contains("MultiCastDataSinks"));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testCTELimitNumReuse(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        connectContext.getSessionVariable().setCboCTEMaxLimit(4);
        connectContext.getSessionVariable().setCboCTERuseRatio(100000);
        String sql = "with x1 as (select * from t0),\n" +
                "     x2 as (select * from t0),\n" +
                "     x3 as (select * from t0),\n" +
                "     x4 as (select * from t0),\n" +
                "     x5 as (select * from t0),\n" +
                "     x6 as (select * from t0)\n" +
                "select * from x1 union all\n" +
                "select * from x1 union all\n" +
                "select * from x1 union all\n" +
                "select * from x2 union all\n" +
                "select * from x2 union all\n" +
                "select * from x2 union all\n" +
                "select * from x3 union all\n" +
                "select * from x3 union all\n" +
                "select * from x3 union all\n" +
                "select * from x4 union all\n" +
                "select * from x4 union all\n" +
                "select * from x4 union all\n" +
                "select * from x5 union all\n" +
                "select * from x5 union all\n" +
                "select * from x5 union all\n" +
                "select * from x6 union all\n" +
                "select * from x6;";
        String plan = getFragmentPlan(sql);
        connectContext.getSessionVariable().setCboCTEMaxLimit(10);
        Assertions.assertEquals(5, StringUtils.countMatches(plan, "MultiCastDataSinks"));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testAllCTEConsumePruned(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql = "select * from t0 where (abs(2) = 1 or v1 in (select v4 from t1)) and v1 = 2 and v1 = 5";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "0:EMPTYSET");
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testCTEColumnPruned(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql = "WITH x1 as (" +
                " select * from t0" +
                ") " +
                "SELECT t1.* from t1, x1 " +
                "UNION ALL " +
                "SELECT t2.* from t2, x1 ";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  MultiCastDataSinks\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 03\n" +
                "    RANDOM\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 10\n" +
                "    RANDOM");
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testMultiDistinctWithLimit(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        {
            String sql = "select sum(distinct(v1)), avg(distinct(v2)) from t0 limit 1";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "2:Project\n" +
                    "  |  <slot 4> : 4: sum\n" +
                    "  |  <slot 5> : CAST(7: multi_distinct_sum AS DOUBLE) / CAST(6: multi_distinct_count AS DOUBLE)\n" +
                    "  |  limit: 1\n" +
                    "  |  \n" +
                    "  1:AGGREGATE (update finalize)\n" +
                    "  |  output: multi_distinct_sum(1: v1), multi_distinct_count(2: v2), multi_distinct_sum(2: v2)\n" +
                    "  |  group by: \n" +
                    "  |  limit: 1");
        }
        {
            String sql = "select sum(distinct(v1)), avg(distinct(v2)) from t0 group by v3 limit 1";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "2:Project\n" +
                    "  |  <slot 4> : 4: sum\n" +
                    "  |  <slot 5> : CAST(7: multi_distinct_sum AS DOUBLE) / CAST(6: multi_distinct_count AS DOUBLE)\n" +
                    "  |  limit: 1\n" +
                    "  |  \n" +
                    "  1:AGGREGATE (update finalize)\n" +
                    "  |  output: multi_distinct_sum(1: v1), multi_distinct_count(2: v2), multi_distinct_sum(2: v2)\n" +
                    "  |  group by: 3: v3\n" +
                    "  |  limit: 1");
        }
        {
            String sql = "select count(distinct v1, v2), avg(distinct(v2)) from t0 limit 1";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "29:Project\n" +
                    "  |  <slot 4> : 4: count\n" +
                    "  |  <slot 5> : CAST(8: sum AS DOUBLE) / CAST(10: count AS DOUBLE)\n" +
                    "  |  limit: 1\n" +
                    "  |  \n" +
                    "  28:NESTLOOP JOIN\n" +
                    "  |  join op: CROSS JOIN\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  limit: 1");
        }
        {
            String sql = "select count(distinct v1, v2), avg(distinct(v2)) from t0 group by v3 limit 1";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "20:HASH JOIN\n" +
                    "  |  join op: INNER JOIN (BUCKET_SHUFFLE(S))\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 8: v3 <=> 14: v3\n" +
                    "  |  limit: 1");
        }
        {
            String sql = "select count(distinct v2, v3) from t0 limit 5;\n";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "6:AGGREGATE (merge finalize)\n" +
                    "  |  output: count(4: count)\n" +
                    "  |  group by: \n" +
                    "  |  limit: 5\n" +
                    "  |  \n" +
                    "  5:EXCHANGE");
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testNestCte(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql = "select /*+SET_VAR(cbo_max_reorder_node_use_exhaustive=1)*/* " +
                "from t0 " +
                "where (t0.v1 in (with c1 as (select v4 as v2 from t1) select x1.v2 from c1 x1 join c1 x2 join c1 x3)) is null;";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  MultiCastDataSinks\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 14\n" +
                "    RANDOM\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 21\n" +
                "    RANDOM");
    }

    @ParameterizedTest
    @ValueSource(ints = {0})
    public void testGatherWindowCTE(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql = " WITH with_t_0 as (\n" +
                "  SELECT v3 FROM t0 \n" +
                ")\n" +
                "SELECT\n" +
                "  subt0.v3,\n" +
                "  ROW_NUMBER() OVER (PARTITION BY subt0.v3, subt0.v2),\n" +
                "  LAST_VALUE(subt0.v1) OVER (ORDER BY subt0.v3)\n" +
                "FROM t0 subt0, with_t_0\n" +
                "UNION ALL\n" +
                "SELECT\n" +
                "  subt0.v3,\n" +
                "  ROW_NUMBER() OVER (PARTITION BY subt0.v3, subt0.v2),\n" +
                "  LAST_VALUE(subt0.v1) OVER (ORDER BY subt0.v3)\n" +
                "FROM t0 subt0, with_t_0";

        String plan = getFragmentPlan(sql);
        assertContains(plan, "  24:ANALYTIC\n" +
                "  |  functions: [, row_number(), ]\n" +
                "  |  partition by: 14: v3, 13: v2\n" +
                "  |  window: ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW\n" +
                "  |  \n" +
                "  23:SORT\n" +
                "  |  order by: <slot 14> 14: v3 ASC, <slot 13> 13: v2 ASC\n" +
                "  |  analytic partition by: 14: v3, 13: v2\n" +
                "  |  offset: 0");
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testNullTypeHack(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql = "WITH cte_1 AS (\n" +
                "  SELECT null v1\n" +
                ")\n" +
                "SELECT  \n" +
                "  CASE \n" +
                "    WHEN a.v1 = b.v1 THEN 1 \n" +
                "    ELSE -1 \n" +
                "  END IS_OK\n" +
                "FROM cte_1 a, cte_1 b";

        String plan = getThriftPlan(sql);
        assertNotContains(plan, "NULL_TYPE");
    }

    @ParameterizedTest
    @ValueSource(ints = {0})
    public void testMergePushdownPredicate(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql = "with with_t_0 as (select v1, v2, v4 from t0 join t1),\n" +
                "          with_t_1 as (select v1, v2, v5 from t0 join t1)\n" +
                "select v5, 1 from with_t_1 join with_t_0 left semi join\n" +
                "(select v2 from with_t_0 where v4 = 123) subwith_t_0\n" +
                "on with_t_0.v1 = subwith_t_0.v2 and with_t_0.v1 > 0\n" +
                "where with_t_0.v4 < 100;";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "6:SELECT\n" +
                "  |  predicates: 13: v1 > 0, 16: v4 < 100");
        assertContains(plan, "9:SELECT\n" +
                "  |  predicates: 20: v2 > 0, 22: v4 = 123");
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testCTEForceUseUnForce(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql = "with " +
                "x1 as (select * from t0),\n" +
                "y1 as (select count(distinct v1, v2), count(distinct v2, v3) from x1)," +
                "y2 as (select count(distinct v3, v2), count(distinct v1, v3) from x1)" +
                "select * " +
                "from y1 join y2" +
                "        join t3";
        connectContext.getSessionVariable().setOptimizerExecuteTimeout(-1);
        connectContext.getSessionVariable().setMaxTransformReorderJoins(1);
        defaultCTEReuse();
        String plan = getFragmentPlan(sql);
        connectContext.getSessionVariable().setMaxTransformReorderJoins(8);
        assertContains(plan, "  MultiCastDataSinks\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 01\n" +
                "    RANDOM\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 21\n" +
                "    RANDOM\n" +
                "\n" +
                "  0:OlapScanNode\n" +
                "     TABLE: t0");
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testEnableLambdaPushdownFalse(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql =
                "with input1 as (\n" +
                "  select [1,2,3] as x\n" +
                "),\n" +
                "input2 AS (\n" +
                "  SELECT\n" +
                "    array_min( array_map(x -> coalesce(x, 0), x )) AS x\n" +
                "  FROM\n" +
                "    input1\n" +
                "),\n" +
                "input3 as (\n" +
                "  select x+1 as a, x+2 as b, x+3 as c\n" +
                "  from input2\n" +
                ")\n" +
                "SELECT * from input3\n" +
                "where a + b + c <10";

        connectContext.getSessionVariable().setEnableLambdaPushdown(false);
        defaultCTEReuse();
        String plan = getFragmentPlan(sql);
        connectContext.getSessionVariable().setEnableLambdaPushdown(true);
        assertContains(plan, "  |  predicates: " +
                "CAST(CAST(9: cast + 1 AS INT) + CAST(9: cast + 2 AS INT) AS BIGINT) + CAST(9: cast + 3 AS BIGINT) < 10\n" +
                "  |    common sub expr:\n" +
                "  |    <slot 9> : CAST(4: array_min AS SMALLINT)");
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testEnableLambdaPushdownTrue(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql =
                "with input1 as (\n" +
                        "  select [1,2,3] as x\n" +
                        "),\n" +
                        "input2 AS (\n" +
                        "  SELECT\n" +
                        "    array_min( array_map(x -> coalesce(x, 0), x )) AS x\n" +
                        "  FROM\n" +
                        "    input1\n" +
                        "),\n" +
                        "input3 as (\n" +
                        "  select x+1 as a, x+2 as b, x+3 as c\n" +
                        "  from input2\n" +
                        ")\n" +
                        "SELECT * from input3\n" +
                        "where a + b + c <10";

        connectContext.getSessionVariable().setEnableLambdaPushdown(true);
        defaultCTEReuse();
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  1:SELECT\n" +
                "  |  predicates: " +
                "CAST(CAST(14: cast + 1 AS INT) + CAST(14: cast + 2 AS INT) AS BIGINT) + CAST(14: cast + 3 AS BIGINT) < 10\n" +
                "  |    common sub expr:\n" +
                "  |    <slot 12> : array_map(<slot 3> -> coalesce(<slot 3>, 0), [1,2,3])\n" +
                "  |    <slot 13> : array_min(12: array_map)\n" +
                "  |    <slot 14> : CAST(13: array_min AS SMALLINT)");
    }

    @ParameterizedTest
    @ValueSource(ints = {0})
    public void testConstantCTE(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql = "with cte as (select 111) select * from cte join (select * from (select * from t1 join cte) t1) t2";
        String plan = getFragmentPlan(sql);
        assertContains(plan,
                "1:Project\n" +
                        "  |  <slot 4> : 111\n" +
                        "  |  <slot 5> : 5: v4\n" +
                        "  |  <slot 6> : 6: v5\n" +
                        "  |  <slot 7> : 7: v6\n" +
                        "  |  <slot 9> : 111");

        sql = "with cte1 as (select 222), cte2 as (select 333), cte3 as (select v1 from t0) " +
                "select * from (select * from cte1 union all select * from cte2 union all" +
                " select v1 from cte3 union all" +
                " select * from cte1) tt;";
        plan = getFragmentPlan(sql);
        assertContains(plan,
                "3:UNION\n" +
                        "     constant exprs: \n" +
                        "         222\n" +
                        "         333\n" +
                        "         222");

        sql = "with x1 as (select 111), x2 as (select * from x1 union all select * from x1) select * from x1 join x2";
        plan = getFragmentPlan(sql);
        assertNotContains(plan, "MultiCastDataSinks");

        sql = "with x0 as (select 333), x1 as (select * from x0) " +
                "select * from (select * from x0 union all select * from x1 union all select * from x0) tt;";
        plan = getFragmentPlan(sql);
        assertNotContains(plan, "MultiCastDataSinks");

        sql = "select * from " +
                "(with xx as (select 444 as v2) select x1.* from xx x1 join xx x2 on x1.v2 = x2.v2) s " +
                "where s.v2 = 444;";
        plan = getFragmentPlan(sql);
        assertContains(plan,
                "1:Project\n" +
                        "  |  <slot 4> : 444");
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testCTELimitSelect(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql = "with cte as (select * from t0)" +
                " select case when not exists (select 1 from cte where v2 = 1) then 'A' else 'B' end," +
                "        case when not exists (select 1 from cte where v3 = 1) then 'C' else 'D' end, " +
                "        case when not exists (select 1 from cte) then 'E' else 'F' end " +
                " from t2;";

        connectContext.getSessionVariable().setEnableMultiCastLimitPushDown(false);
        String plan = getFragmentPlan(sql);
        assertNotContains(plan, "  12:EXCHANGE\n" +
                "     limit: 1");
        assertNotContains(plan, "  6:EXCHANGE\n" +
                "     limit: 1");
        assertNotContains(plan, "  1:EXCHANGE\n" +
                "     limit: 1");

        // consumers that don't have a predicate can push down the limit to the exchange node.
        connectContext.getSessionVariable().setEnableMultiCastLimitPushDown(true);
        plan = getFragmentPlan(sql);
        assertNotContains(plan, "  12:EXCHANGE\n" +
                "     limit: 1");
        assertNotContains(plan, "  6:EXCHANGE\n" +
                "     limit: 1");
        assertContains(plan, "  1:EXCHANGE\n" +
                "     limit: 1");
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testCTEWithNonDeterministicFunction(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql = "with\n" +
                "t0 as(select rand() randnum),\n" +
                "t1 as(select randnum, 't1_randnum' type from t0),\n" +
                "t2 as(select randnum, 't2_randnum' type from t0),\n" +
                "t3 as(select randnum, 't3_randnum' type from t0),\n" +
                "t4 as(select * from t1 union all select * from t2 union all select * from t3)\n" +
                "select * from t4;";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "MultiCastDataSinks\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 03\n" +
                "    RANDOM\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 07\n" +
                "    RANDOM\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 11\n" +
                "    RANDOM\n" +
                "\n" +
                "  1:Project\n" +
                "  |  <slot 2> : rand()");
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testCTEWithLimitWithoutOrderBy(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        // CTE with LIMIT but no ORDER BY should force CTE reuse
        String sql = "with\n"
                + "cte0 as(select * from t0 limit 10),\n"
                + "cte1 as(select * from cte0),\n"
                + "cte2 as(select * from cte0),\n"
                + "cte3 as(select * from cte1 union all select * from cte2)\n"
                + "select * from cte3;";
        String plan = getFragmentPlan(sql);
        // Should force CTE reuse because cte0 has LIMIT without ORDER BY
        assertContains(plan, "MultiCastDataSinks");
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testCTEWithOrderByAndLimit(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        connectContext.getSessionVariable().setCboCTERuseRatio(1.5);
        // CTE with ORDER BY and LIMIT should not force CTE reuse via ForceCTEReuseRule
        // (ORDER BY makes it stable, so the rule won't trigger)
        String sql = "with\n"
                + "cte0 as(select * from t0 order by v1 limit 10),\n"
                + "cte1 as(select * from cte0),\n"
                + "cte2 as(select * from cte0)\n"
                + "select * from cte1 union all select * from cte2;";
        getFragmentPlan(sql);
        assertNotContains("MultiCast");
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testCTEWithLimitWithoutOrderByMultipleConsume(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        // CTE with LIMIT without ORDER BY, consumed multiple times, should force reuse
        String sql = "with\n"
                + "cte0 as(select * from t0 limit 5),\n"
                + "cte1 as(select * from cte0),\n"
                + "cte2 as(select * from cte0),\n"
                + "cte3 as(select * from cte0)\n"
                + "select * from cte1 union all select * from cte2 union all select * from cte3;";
        String plan = getFragmentPlan(sql);
        // Should force CTE reuse because cte0 has LIMIT without ORDER BY
        assertContains(plan, "MultiCastDataSinks");
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testCTEWithNonDeterministicAndLimitWithoutOrderBy(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        // CTE with both non-deterministic function and LIMIT without ORDER BY
        String sql = "with\n"
                + "cte0 as(select rand() as r, v1 from t0 limit 10),\n"
                + "cte1 as(select * from cte0),\n"
                + "cte2 as(select * from cte0)\n"
                + "select * from cte1 union all select * from cte2;";
        String plan = getFragmentPlan(sql);
        // Should force CTE reuse because of both non-deterministic function and LIMIT without ORDER BY
        assertContains(plan, "MultiCastDataSinks");
        assertContains(plan, "rand()");
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testCTEWithLimitWithoutOrderBySingleConsume(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        connectContext.getSessionVariable().setCboCTERuseRatio(0);
        // CTE with LIMIT without ORDER BY, but only consumed once
        // Even with single consume, should force reuse due to LIMIT without ORDER BY
        String sql = "with\n"
                + "cte0 as(select * from t0 limit 10)\n"
                + "select * from cte0;";
        getFragmentPlan(sql);
        assertContains("MultiCast");
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testCTEWithLimitWithoutOrderBySessionVariable(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        // Test with session variable enabled (default)
        connectContext.getSessionVariable().setCboCTEForceReuseLimitWithoutOrderBy(true);
        String sql = "with\n"
                + "cte0 as(select * from t0 limit 10),\n"
                + "cte1 as(select * from cte0),\n"
                + "cte2 as(select * from cte0)\n"
                + "select * from cte1 union all select * from cte2;";
        String plan = getFragmentPlan(sql);
        // Should force CTE reuse when variable is enabled
        assertContains(plan, "MultiCastDataSinks");

        // Test with session variable disabled
        connectContext.getSessionVariable().setCboCTEForceReuseLimitWithoutOrderBy(false);
        plan = getFragmentPlan(sql);
        // Should not force CTE reuse when variable is disabled
        // (CTE reuse decision will be based on other factors like ratio and consume count)
        // Note: The actual behavior depends on CTE reuse ratio and consume count
    }

    @ParameterizedTest
<<<<<<< HEAD
=======
    @ValueSource(ints = {0, 1})
    public void testReuseFusionMetaUnionWithCastAndIfNull(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        connectContext.getSessionVariable().setCboExtractCommonPlan(true);
        String sql = "SELECT cast(9 AS INT) AS c1, cast(28714 AS BIGINT) AS c2, 'k1' AS c3, " +
                "cast(COUNT(*) AS BIGINT) AS c4, cast(0 AS BIGINT) AS c5, '00' AS c6, cast(0 AS BIGINT) AS c7, " +
                "IFNULL(cast(MAX(`k1`) AS VARCHAR), '') AS c8, IFNULL(cast(MIN(`k1`) AS VARCHAR), '') AS c9, " +
                "cast(-1 AS BIGINT) FROM `baseall` [_META_] " +
                "UNION ALL " +
                "SELECT cast(9 AS INT) AS c1, cast(28714 AS BIGINT) AS c2, 'k2' AS c3, " +
                "cast(COUNT(*) AS BIGINT) AS c4, cast(0 AS BIGINT) AS c5, '00' AS c6, cast(0 AS BIGINT) AS c7, " +
                "IFNULL(cast(MAX(`k2`) AS VARCHAR), '') AS c8, IFNULL(cast(MIN(`k2`) AS VARCHAR), '') AS c9, " +
                "cast(-1 AS BIGINT) FROM `baseall` [_META_]";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "UNION");
        assertContains(plan, "MetaScan");

        Config.enable_virtual_columns = true;
        sql = "SELECT cast(9 AS INT) AS c1, cast(28714 AS BIGINT) AS c2, 'k2' AS c3, " +
                "cast(COUNT(*) AS BIGINT) AS c4, cast(0 AS BIGINT) AS c5, '00' AS c6, cast(0 AS BIGINT) AS c7, " +
                "IFNULL(cast(MAX(`k2`) AS VARCHAR), '') AS c8, IFNULL(cast(MIN(`k2`) AS VARCHAR), '') AS c9, " +
                "cast(-1 AS BIGINT) FROM `baseall`";
        plan = getFragmentPlan(sql);
        assertContains(plan, "OlapScan");
        Config.enable_virtual_columns = false;
    }

    @Test
    public void testCommonPlanExtractionLeftJoinResidualPredicate() throws Exception {
        boolean cboExtractCommonPlan = connectContext.getSessionVariable().isCboExtractCommonPlan();
        connectContext.getSessionVariable().setCboExtractCommonPlan(true);
        try {
            String sql = "SELECT t0.v2, COUNT(*) AS cnt " +
                    "FROM t0 LEFT JOIN t1 ON t0.v3 = t1.v4 " +
                    "WHERE t1.v4 IS NULL " +
                    "GROUP BY t0.v2 " +
                    "UNION ALL " +
                    "SELECT t0.v2, COUNT(*) AS cnt " +
                    "FROM t0 LEFT JOIN t1 ON t0.v3 = t1.v4 " +
                    "WHERE t1.v4 IS NULL " +
                    "GROUP BY t0.v2";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "MultiCastDataSinks");
            assertContains(plan, "LEFT OUTER JOIN");
        } finally {
            connectContext.getSessionVariable().setCboExtractCommonPlan(cboExtractCommonPlan);
        }
    }

    @Test
    public void testCommonPlanExtractionFusesVarbinaryAgg() throws Exception {
        // ds_hll_accumulate's VARBINARY state has no `_if` variant, so the filter is folded in with
        // if(BOOLEAN, VARBINARY, VARBINARY).
        boolean cboExtractCommonPlan = connectContext.getSessionVariable().isCboExtractCommonPlan();
        connectContext.getSessionVariable().setCboExtractCommonPlan(true);
        try {
            String sql = "with a as (select ds_hll_accumulate(v1) as sk from t0 where v2 = 1), " +
                    "b as (select ds_hll_accumulate(v1) as sk from t0 where v2 = 2) " +
                    "select a.sk, b.sk from a, b";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "MultiCastDataSinks");
            assertContains(plan, "ds_hll_count_distinct_union(if(12: v2 = 1, 20: ds_hll_count_distinct_state, NULL))");
        } finally {
            connectContext.getSessionVariable().setCboExtractCommonPlan(cboExtractCommonPlan);
        }
    }

    @ParameterizedTest
>>>>>>> 406d49f372d ([BugFix][RB-2818][RB-1930][RB-2333][RB-2953] Fix COUNT(DISTINCT) over empty frames, DECIMAL256 short key lookup, nested CTE reuse and three other small bugs (#76421))
    @ValueSource(ints = {0})
    public void testCTEMaterializedHintForcesReuse(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        connectContext.getSessionVariable().setCboCTERuseRatio(10000000);

        // Without hint: cost-based inlines because reuse ratio is very high
        String sqlNoHint = "with xx as (select * from t0) " +
                "select v1 from xx union all select v2 from xx;";
        String planNoHint = getFragmentPlan(sqlNoHint);
        assertNotContains(planNoHint, "MultiCastDataSinks");

        // With [materialized] hint: forced reuse regardless of cost
        String sqlHint = "with xx as (select * from t0) [materialized] " +
                "select v1 from xx union all select v2 from xx;";
        String planHint = getFragmentPlan(sqlHint);
        assertContains(planHint, "MultiCastDataSinks");
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testCTENotMaterializedHintForcesInline(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        // @BeforeEach sets setCboCTERuseRatio(0) which means always reuse

        // Without hint: CTE is materialized
        String sqlNoHint = "with xx as (select * from t0) " +
                "select v1 from xx union all select v2 from xx;";
        String planNoHint = getFragmentPlan(sqlNoHint);
        assertContains(planNoHint, "MultiCastDataSinks");

        // With [not_materialized] hint: forced inline
        String sqlHint = "with xx as (select * from t0) [not_materialized] " +
                "select v1 from xx union all select v2 from xx;";
        String planHint = getFragmentPlan(sqlHint);
        assertNotContains(planHint, "MultiCastDataSinks");
        Assertions.assertEquals(2, StringUtils.countMatches(planHint, "TABLE: t0"));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testCTEMixedMaterializationHints(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);

        String sql = "with x0 as (select * from t0) [materialized], " +
                "x1 as (select * from t1) [not_materialized] " +
                "select * from (" +
                "select * from x0 union all select * from x0 union all " +
                "select * from x1 union all select * from x1) tt;";
        String plan = getFragmentPlan(sql);
        // x0 is materialized: t0 scanned once, distributed via MultiCast
        assertContains(plan, "MultiCastDataSinks");
        Assertions.assertEquals(1, StringUtils.countMatches(plan, "TABLE: t0"));
        // x1 is inlined: t1 scanned twice (once per reference)
        Assertions.assertEquals(2, StringUtils.countMatches(plan, "TABLE: t1"));
    }

    @ParameterizedTest
    @ValueSource(ints = {0})
    public void testCTEMaterializedHintSingleRef(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);

        // Without hint, single-referenced CTE is inlined
        String sqlNoHint = "with xx as (select * from t0) select * from xx;";
        String planNoHint = getFragmentPlan(sqlNoHint);
        assertNotContains(planNoHint, "MultiCastDataSinks");

        // With [materialized] hint, even single-referenced CTE is materialized
        String sqlHint = "with xx as (select * from t0) [materialized] select * from xx;";
        String planHint = getFragmentPlan(sqlHint);
        assertContains(planHint, "MultiCastDataSinks");
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testCTENotMaterializedWithJoin(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);

        // CTE used in a self-join with [not_materialized]: both references should be inlined
        String sql = "with xx as (select * from t0) [not_materialized] " +
                "select x1.v1 from xx x1 join xx x2 on x1.v2 = x2.v3;";
        String plan = getFragmentPlan(sql);
        assertNotContains(plan, "MultiCastDataSinks");
        Assertions.assertEquals(2, StringUtils.countMatches(plan, "TABLE: t0"));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testNonDeterministicCTEWithMaterializedHint(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        connectContext.getSessionVariable().setCboCTERuseRatio(10000000);

        // Without hint: ForceCTEReuseRule forces materialization despite high reuse ratio
        String sqlNoHint = "with xx as (select rand() as r, v1 from t0) " +
                "select r from xx union all select r from xx;";
        String planNoHint = getFragmentPlan(sqlNoHint);
        assertContains(planNoHint, "MultiCastDataSinks");
        assertContains(planNoHint, "rand()");

        // With [materialized] hint: both hint and ForceCTEReuseRule agree, should materialize
        String sqlHint = "with xx as (select rand() as r, v1 from t0) [materialized] " +
                "select r from xx union all select r from xx;";
        String planHint = getFragmentPlan(sqlHint);
        assertContains(planHint, "MultiCastDataSinks");
        assertContains(planHint, "rand()");
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testNonDeterministicCTEWithNotMaterializedHint(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);

        // Without hint: ForceCTEReuseRule forces materialization for non-deterministic CTE
        String sqlNoHint = "with xx as (select rand() as r, v1 from t0) " +
                "select r from xx union all select r from xx;";
        String planNoHint = getFragmentPlan(sqlNoHint);
        assertContains(planNoHint, "MultiCastDataSinks");

        // With [not_materialized] hint: hint overrides ForceCTEReuseRule, CTE is inlined
        String sqlHint = "with xx as (select rand() as r, v1 from t0) [not_materialized] " +
                "select r from xx union all select r from xx;";
        String planHint = getFragmentPlan(sqlHint);
        assertNotContains(planHint, "MultiCastDataSinks");
        Assertions.assertEquals(2, StringUtils.countMatches(planHint, "TABLE: t0"));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testNonDeterministicCTEMixedHints(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        connectContext.getSessionVariable().setCboCTERuseRatio(10000000);

        String sql = "with x0 as (select rand() as r, v1 from t0) [materialized], " +
                "x1 as (select random() as r, v4 from t1) [not_materialized] " +
                "select * from (" +
                "select r, v1 from x0 union all select r, v1 from x0 union all " +
                "select r, v4 from x1 union all select r, v4 from x1) tt;";
        String plan = getFragmentPlan(sql);
        // x0 with MATERIALIZED: materialized despite high ratio, t0 scanned once
        assertContains(plan, "MultiCastDataSinks");
        Assertions.assertEquals(1, StringUtils.countMatches(plan, "TABLE: t0"));
        // x1 with NOT MATERIALIZED: inlined even though it has random(), t1 scanned twice
        Assertions.assertEquals(2, StringUtils.countMatches(plan, "TABLE: t1"));
    }

    @Test
    public void testRecursiveCTERejectsMaterializationHint() {
        Assertions.assertThrows(SemanticException.class,
                () -> getFragmentPlan(
                        "with recursive cte(a) as (" +
                        "select 1 union all select a + 1 from cte where a < 10) [materialized] " +
                        "select * from cte"),
                "[materialized]/[not_materialized] hints are not allowed on recursive CTEs");

        Assertions.assertThrows(SemanticException.class,
                () -> getFragmentPlan(
                        "with recursive cte(a) as (" +
                        "select 1 union all select a + 1 from cte where a < 10) [not_materialized] " +
                        "select * from cte"),
                "[materialized]/[not_materialized] hints are not allowed on recursive CTEs");
    }

    // A project right above a CTE consume exchange must not put one column into two slots: the consume
    // predicate filters the chunk in place and would filter that shared column twice.
    private static final Pattern CONSUME_PROJECT =
            Pattern.compile("\\n  \\d+:Project\\n((?:  \\|  [^\\n]*\\n)+)  \\d+:EXCHANGE");
    private static final Pattern PLAIN_SLOT = Pattern.compile("<slot \\d+> : (\\d+): \\w+$");

    private static void assertConsumeProjectsOwnTheirColumns(String plan) {
        Matcher project = CONSUME_PROJECT.matcher(plan);
        while (project.find()) {
            Set<String> referenced = new HashSet<>();
            for (String line : project.group(1).split("\\n")) {
                Matcher slot = PLAIN_SLOT.matcher(line.trim());
                if (slot.find()) {
                    Assertions.assertTrue(referenced.add(slot.group(1)), "column shared by two slots:\n" + plan);
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testConsumeOfColumnOutputTwice(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql = "with c(k, x, x2) as (select v1, v2, v2 from t0) " +
                "select * from c where k > 1 union all select * from c where k < 0";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "MultiCastDataSinks");
        assertConsumeProjectsOwnTheirColumns(plan);
        if (forceReuseNodeCount > 0) {
            assertContains(plan, "clone(2: v2)");
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testConsumeOfAggregateWrittenTwice(int forceReuseNodeCount) throws Exception {
        connectContext.getSessionVariable().setCboCTEForceReuseNodeCount(forceReuseNodeCount);
        String sql = "with c(k, mn, mn2, mx, mx2) as " +
                "(select v1, min(v2), min(v2), max(v3), max(v3) from t0 group by v1) " +
                "select * from c where k > 1 union all select * from c where k < 0";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "MultiCastDataSinks");
        assertConsumeProjectsOwnTheirColumns(plan);
        if (forceReuseNodeCount > 0) {
            assertContains(plan, "clone(");
        }
    }
}
