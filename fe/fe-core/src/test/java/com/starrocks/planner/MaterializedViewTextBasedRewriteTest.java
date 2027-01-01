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

package com.starrocks.planner;

import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.OlapTable;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.ParseNode;
import com.starrocks.sql.common.QueryDebugOptions;
import com.starrocks.sql.optimizer.CachingMvPlanContextBuilder;
import com.starrocks.sql.optimizer.rule.transformation.materialization.MvUtils;
import com.starrocks.sql.plan.PlanTestBase;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

@TestMethodOrder(MethodOrderer.MethodName.class)
public class MaterializedViewTextBasedRewriteTest extends MaterializedViewTestBase {
    @BeforeAll
    public static void beforeClass() throws Exception {
        MaterializedViewTestBase.beforeClass();
        connectContext.getSessionVariable().setEnableMaterializedViewTextMatchRewrite(true);
        starRocksAssert.useDatabase(MATERIALIZED_DB_NAME);
        QueryDebugOptions debugOptions = new QueryDebugOptions();
        debugOptions.setEnableQueryTraceLog(true);
        connectContext.getSessionVariable().setQueryDebugOptions(debugOptions.toString());
        starRocksAssert.withTable("create table user_tags (" +
                " time date, " +
                " user_id int, " +
                " user_name varchar(20), " +
                " tag_id int" +
                ")  partition by range (time) (partition p1 values less than MAXVALUE) " +
                "   distributed by hash(time)");
    }

    @Test
    public void testTextMatchRewriteKeepsTabletAndReplicaHints() {
        // RB-1181: the query text compared with the MV's defining query does not carry TABLET (...) / REPLICA (...)
        // hints, so a hinted query was answered from an MV on the whole table and read every tablet.
        String mv = "select user_id, time, user_name, tag_id from user_tags";
        testRewriteOK(mv, mv);
        OlapTable table = (OlapTable) getTable(MATERIALIZED_DB_NAME, "user_tags");
        long tabletId = table.getAllPhysicalPartitions().iterator().next().getLatestBaseIndex().getTablets().get(0).getId();
        testRewriteFail(mv, "select user_id, time, user_name, tag_id from user_tags TABLET (" + tabletId + ")")
                .contains("tabletRatio=1/");
        testRewriteFail(mv, "select user_id, time, user_name, tag_id from user_tags TABLET (" + tabletId + ") t");
    }

    @Test
    public void testNotInSubqueryIgnoreNull() {
        String notIn = "select user_id, tag_id from user_tags where user_id not in (select tag_id from user_tags)";
        String other = "select user_id, sum(tag_id) from user_tags group by user_id";
        String property = "'session.enable_not_in_subquery_ignore_null' = 'true'";
        testRewriteOK(notIn, notIn);
        testRewriteFail(notIn, notIn, property);
        connectContext.getSessionVariable().setEnableNotInSubqueryIgnoreNull(true);
        try {
            testRewriteFail(notIn, notIn).contains("LEFT ANTI JOIN");
            testRewriteOK(notIn, notIn, property);
            testRewriteOK(notIn, notIn, "'session.ENABLE_NOT_IN_subquery_ignore_null' = 'ON'");
            testRewriteOK(other, other);
            // the plan of the mv does not depend on the session that builds it
            testRewriteFail(notIn, "select user_id, tag_id from user_tags t where not exists " +
                    "(select 1 from user_tags s where s.tag_id = t.user_id)");
            Assertions.assertTrue(connectContext.getSessionVariable().isEnableNotInSubqueryIgnoreNull());
        } finally {
            connectContext.getSessionVariable().setEnableNotInSubqueryIgnoreNull(false);
        }
    }

    @Test
    public void testTextMatchRewrite0() {
        {
            String query= "select user_id, time, sum(tag_id) from user_tags group by user_id, time " +
                    "order by user_id, time;";
            testRewriteOK(query, query);
        }
        {
            String query= "select user_id, time, sum(tag_id) from user_tags group by user_id, time " +
                    "order by user_id, time limit 10;";
            testRewriteOK(query, query);
        }
        {
            String query= "select user_id, time, sum(tag_id) as alias from user_tags " +
                    "group by user_id, time order by user_id, time limit 10;";
            testRewriteOK(query, query);
        }
        {
            String query= "select user_id, time, sum(tag_id) as alias1, sum(tag_id + 1) as alias2, sum(tag_id + 3)  as alias3 " +
                    "from user_tags " +
                    "group by user_id, time order by user_id, time limit 10;";
            testRewriteOK(query, query);
        }
        {
            String mv = "select user_id, time, sum(tag_id) as alias from user_tags " +
                    "group by user_id, time order by user_id, time limit 10;";
            String query= "select user_id, time, sum(tag_id + 1) as alias from user_tags " +
                    "group by user_id, time order by user_id, time limit 10;";
            testRewriteFail(mv, query);
        }
        // TODO: subset of mv
        {
            String mv = "select user_id, time, sum(tag_id) as alias1, sum(tag_id + 1) as alias2 from user_tags " +
                    "group by user_id, time order by user_id, time limit 10;";
            String query= "select user_id, time, sum(tag_id + 1) as alias1 from user_tags " +
                    "group by user_id, time order by user_id, time limit 10;";
            testRewriteFail(mv, query);
        }
        {
            // with noisy space or \n
            String mv = "select user_id, time, sum(tag_id) as alias1 from user_tags \n" +
                    "group by user_id, time order by user_id, time limit 10;";
            String query= "select user_id, time, sum(tag_id) as alias1 from  user_tags " +
                    "group by user_id, time order by user_id, time limit 10;";
            testRewriteOK(mv, query);
        }
    }

    @Test
    public void testTextMatchRewrite1() {
        {
            String query= "select user_id, time, bitmap_union(to_bitmap(tag_id)) from user_tags group by user_id, time " +
                    "order by user_id, time;";
            testRewriteOK(query, query);
        }
        {
            String query= "select user_id, time, bitmap_union(to_bitmap(tag_id)) from user_tags group by user_id, time " +
                    "order by user_id, time limit 10;";
            testRewriteOK(query, query);
        }
        {
            String query= "select user_id, time, bitmap_union(to_bitmap(tag_id)) as alias from user_tags " +
                    "group by user_id, time order by user_id, time limit 10;";
            testRewriteOK(query, query);
        }
        {
            // TODO: support different aliases
            String mv = "select user_id, time, bitmap_union(to_bitmap(tag_id)) as alias1 from user_tags " +
                    "group by user_id, time order by user_id, time limit 10;";
            String query= "select user_id, time, bitmap_union(to_bitmap(tag_id)) as alias2 from user_tags " +
                    "group by user_id, time order by user_id, time limit 10;";
            testRewriteFail(mv, query);
        }
        {
            // with noisy space or \n
            String mv = "select user_id, time, bitmap_union(to_bitmap(tag_id)) as alias1 from user_tags \n" +
                    "group by user_id, time order by user_id, time limit 10;";
            String query= "select user_id, time, bitmap_union(to_bitmap(tag_id)) as alias1 from  user_tags " +
                    "group by user_id, time order by user_id, time limit 10;";
            testRewriteOK(mv, query);
        }
        {
            // TODO: with different output order
            String mv = "select time, user_id, bitmap_union(to_bitmap(tag_id)) as alias1 from user_tags \n" +
                    "group by user_id, time order by user_id, time limit 10;";
            String query= "select user_id, time, bitmap_union(to_bitmap(tag_id)) as alias1 from  user_tags " +
                    "group by user_id, time order by user_id, time limit 10;";
            testRewriteFail(mv, query);
        }
    }

    @Test
    public void testTextMatchRewrite2() {
        String mv = "select user_id, time, bitmap_union(to_bitmap(tag_id)) from user_tags group by user_id, time " +
                " order by user_id, time";
        // sub-query's order by will be squashed.
        testRewriteOK(mv, "select * from (" + mv + ") as a;");
        testRewriteOK(mv, "select * from (select user_id, time, bitmap_union(to_bitmap(tag_id)) " +
                "from user_tags group by user_id, time) as a order by user_id, time;");
    }

    @Test
    public void testTextMatchRewrite3() {
        String mv = "select user_id, time, bitmap_union(to_bitmap(tag_id)) from user_tags group by user_id, time";
        testRewriteOK(mv, "select * from (" + mv + ") as a;");
        testRewriteOK(mv, "select * from (" + mv + ") as a order by user_id, time;");
        testRewriteOK(mv, "select * from (" + mv + ") as a order by user_id, time limit 10;");
    }

    @Test
    public void testTextMatchRewrite4() {
        String query = "select user_id, time, bitmap_union(to_bitmap(tag_id)) from user_tags where time = '2023-01-01' " +
                " group by user_id, time" +
                "  union all " +
                " select user_id, time, bitmap_union(to_bitmap(tag_id)) from user_tags where time = '2023-01-01' " +
                " group by user_id, time;";
        testRewriteOK(query, query);
    }

    @Test
    public void testTextMatchRewrite5() {
        String mv = "select user_id, time, bitmap_union(to_bitmap(tag_id)) as a from user_tags group by user_id, time";
        {
            String query = String.format("select * from (%s) a where time = '2023-01-01'", mv);
            testRewriteOK(mv, query);
        }
        {
            String query = String.format("select * from (%s) a where time = '2023-01-01' " +
                    "union all select * from (%s) b where time = '2023-01-02'", mv, mv);
            testRewriteOK(mv, query);
        }
        {
            String query = String.format("select count(*) from (" +
                    " select * from (%s) a where time = '2023-01-01' " +
                    " union all " +
                    " select * from (%s) b where time = '2023-01-02'" +
                    ") total", mv, mv);
            testRewriteOK(mv, query);
        }
        {
            String query = String.format("select time, bitmap_union(total.a) from (" +
                    " select * from (%s) a where time = '2023-01-01' " +
                    " union all " +
                    " select * from (%s) b where time = '2023-01-02'" +
                    ") total group by time", mv, mv);
            testRewriteOK(mv, query);
        }
    }

    @Test
    public void testTextMatchRewriteWithExtraTableInfo1() {
        String mv = "select user_id, time, bitmap_union(to_bitmap(tag_id)) as a from user_tags group by user_id, time";
        String query = "select user_tags.user_id, user_tags.time, bitmap_union(to_bitmap(user_tags.tag_id)) as a " +
                "from user_tags group by user_id, time";
        testRewriteOK(mv, query);
    }

    @Test
    public void testTextMatchRewriteWithExtraTableInfo2() {
        String mv = "select user_id, time, bitmap_union(to_bitmap(tag_id)) as a from user_tags group by user_id, time";
        String query = "select `user_tags`.user_id, `user_tags`.time, bitmap_union(to_bitmap(`user_tags`.tag_id)) as a " +
                "from user_tags group by user_id, time";
        testRewriteOK(mv, query);
    }

    @Test
    public void testTextMatchRewriteWithExtraDbTableInfo() {
        String mv = "select user_id, time, bitmap_union(to_bitmap(tag_id)) as a from user_tags group by user_id, time";
        String query = "select test_mv.user_tags.user_id, test_mv.user_tags.time, " +
                "bitmap_union(to_bitmap(test_mv.user_tags.tag_id)) as a " +
                "from user_tags group by user_id, time";
        testRewriteOK(mv, query);
    }

    @Test
    public void testMvAstCache() {
        String query = "select user_id, time, bitmap_union(to_bitmap(tag_id)) from user_tags group by user_id, time " +
                "order by user_id, time;";
        ParseNode parseNode1 = MvUtils.getQueryAst(query, connectContext);
        ParseNode parseNode2 = MvUtils.getQueryAst(query, connectContext);
        Assertions.assertFalse(parseNode2.equals(parseNode1));

        CachingMvPlanContextBuilder.AstKey astKey1 = new CachingMvPlanContextBuilder.AstKey(parseNode1);
        CachingMvPlanContextBuilder.AstKey astKey2 = new CachingMvPlanContextBuilder.AstKey(parseNode2);
        Assertions.assertTrue(astKey2.equals(astKey1));
    }

    @Test
    public void testTextMatchRewriteWithOrder1() {
        String query = "select user_id, time, sum(tag_id) from user_tags group by user_id, time " +
                "order by user_id, time;";
        testRewriteOK(query, query)
                .contains("  2:SORT\n" +
                        "  |  order by: <slot 2> 2: user_id ASC, <slot 1> 1: time ASC\n" +
                        "  |  offset: 0")
                .contains("  1:Project\n" +
                        "  |  <slot 1> : 10: time\n" +
                        "  |  <slot 2> : 9: user_id\n" +
                        "  |  <slot 5> : 11: sum(tag_id)");
    }

    @Test
    public void testTextMatchRewriteWithOrder2() {
        String query = "select user_id, time, sum(tag_id) from user_tags group by user_id, time " +
                "order by user_id + 1, time;";
        testRewriteFail(query, query);
    }

    @Test
    public void testTextMatchRewriteWithOrder3() {
        {
            String query = "select user_id + 1, time, sum(tag_id) from user_tags group by user_id, time " +
                    "order by user_id + 1, time;";
            testRewriteOK(query, query);
        }
        {
            String query = "select user_id + 1, time, sum(tag_id) from user_tags group by user_id + 1, time " +
                    "order by user_id + 1, time;";
            testRewriteOK(query, query);
        }
    }

    @Test
    public void testTextMatchRewriteWithUnionAll1() {
        {
            String query = "select user_id + 1, time, sum(tag_id) from user_tags group by user_id + 1, time \n" +
                    "union all\n" +
                    "select user_id + 1, time, sum(tag_id) from user_tags group by user_id + 1, time;";
            testRewriteOK(query, query);
        }
        {
            String mv = "select user_id + 1, time, sum(tag_id) from user_tags group by user_id + 1, time \n" +
                    "union all\n" +
                    "select user_id + 1, time, sum(tag_id) from user_tags group by user_id + 1, time;";
            String query = "select user_id + 1, time, sum(tag_id) from user_tags group by user_id + 1, time " +
                    "union all " +
                    "select user_id + 1, time, sum(tag_id) from user_tags group by user_id + 1, time;";
            testRewriteOK(mv, query);
        }
        {
            String mv = "select user_id + 1, time, sum(tag_id) from user_tags group by user_id + 1, time \n" +
                    "union all\n" +
                    "select user_id + 1, time, sum(tag_id) from user_tags group by user_id + 1, time;";
            String query = "select * from (select user_id + 1, time, sum(tag_id) from user_tags group by user_id + 1, time " +
                    "union all " +
                    "select user_id + 1, time, sum(tag_id) from user_tags group by user_id + 1, time) as t ;";
            testRewriteOK(mv, query);
        }
        {
            String mv = "select user_id + 1, time, sum(tag_id) from user_tags group by user_id + 1, time \n" +
                    "union all\n" +
                    "select user_id + 1, time, sum(tag_id) from user_tags group by user_id + 1, time;";
            String query = "select * from (select user_id + 1, time, sum(tag_id) from user_tags group by user_id + 1, time " +
                    "union all " +
                    "select user_id + 1, time, sum(tag_id) from user_tags group by user_id + 1, time) as t order by time;";
            testRewriteOK(mv, query);
        }
    }

    @Test
    public void testTextMatchRewriteWithSubQuery1() {
        String mv = "select user_id, time, bitmap_union(to_bitmap(tag_id)) as a from user_tags group by user_id, time";
        String query = String.format("select user_id, count(time) from (%s) as t group by user_id limit 3;", mv);
        testRewriteOK(mv, query);
    }

    @Test
    public void testTextMatchRewriteWithSubQuery2() {
        String mv = "select user_id, time, bitmap_union(to_bitmap(tag_id)) as a from user_tags group by user_id, time limit 3";
        String query = String.format("select user_id, count(time) from (%s) as t group by user_id limit 3;", mv);
        testRewriteOK(mv, query);
    }

    @Test
    public void testTextMatchRewriteWithSubQuery3() {
        String mv = "select user_id, time, bitmap_union(to_bitmap(tag_id)) as a from user_tags group by user_id, time order by " +
                "user_id, time";
        String query = String.format("select user_id, count(time) from (%s) as t group by user_id limit 3;", mv);
        testRewriteOK(mv, query);
    }

    @Test
    public void testTextMatchRewriteWithSubQuery4() {
        String mv = "select * from (select user_id, time, bitmap_union(to_bitmap(tag_id)) as a from user_tags group by user_id," +
                " time order by user_id, time) s where user_id != 'xxxx'";
        String query = String.format("select user_id, count(time) from (%s) as t group by user_id limit 3;", mv);
        testRewriteOK(mv, query);
    }

    @Test
    public void testTextMatchRewriteWithSubQuery5() {
        String mv = "select * from (" +
                "   select user_id, time, bitmap_union(to_bitmap(tag_id)) as a from user_tags " +
                "   group by user_id, time order by user_id, time) s where user_id != 'xxxx'";
        String query = String.format("with cte1 as (select * from (%s) as t) select user_id, count(time) " +
                "  from cte1 as t group by user_id limit 3;", mv);
        testRewriteOK(mv, query);
    }

    @Test
    public void testTextMatchRewriteWithSubQuery6() {
        String mv = "select * from (" +
                "   select user_id, time, bitmap_union(to_bitmap(tag_id)) as a from user_tags " +
                "   group by user_id, time order by user_id, time) s where user_id != 'xxxx'";
        String query = String.format("with cte1 as (select * from (%s) as t) select user_id, count(time) " +
                "  from cte1 as t group by user_id limit 3;", mv);
        testRewriteOK(mv, query);
    }

    @Test
    public void testTextMatchRewriteWithCteBody() {
        String mv = "select user_id, time from user_tags where tag_id = 1 " +
                "union all " +
                "select user_id, time from user_tags where tag_id = 2";
        {
            // single reference, inlined CTE
            String query = String.format("with events as (%s) select user_id, count(*) from events group by user_id", mv);
            testRewriteOK(mv, query).notContain("TABLE: user_tags");
        }
        {
            // multiple references, CTE may be reused
            String query = String.format("with events as (%s) " +
                    "select user_id, count(*) from events group by user_id " +
                    "union all " +
                    "select user_id, count(*) from events where user_id > 10 group by user_id", mv);
            testRewriteOK(mv, query).notContain("TABLE: user_tags");
        }
        {
            // forced CTE producer
            String query = String.format("with events as (%s) [materialized] " +
                    "select user_id, count(*) from events group by user_id", mv);
            testRewriteOK(mv, query).notContain("TABLE: user_tags");
        }
        {
            // CTE body differs from mv definition
            String query = String.format("with events as (%s and user_id > 1) " +
                    "select user_id, count(*) from events group by user_id", mv);
            testRewriteNonmatch(mv, query);
        }
    }

    @Test
    public void testTextMatchRewriteWithExtraOrder1() {
        String mv = "select user_id, time, bitmap_union(to_bitmap(tag_id)) as a from user_tags group by user_id, time";
        String query = String.format("select user_id from (%s) t order by user_id, time;", mv);
        testRewriteOK(mv, query);
    }

    @Test
    public void testTextMatchRewriteWithExtraOrder2() {
        String mv = "select user_id, count(1) from (select user_id, time, bitmap_union(to_bitmap(tag_id)) as a from user_tags " +
                "group by user_id, time) t group by user_id";
        String query = String.format("%s order by user_id;", mv);
        // TODO: support text based view for more patterns, now only rewrite the same query and subquery
        testRewriteFail(mv, query);
    }

    @Test
    public void testMVRewriteWithNonDeterministicFunctions() {
        starRocksAssert.withMaterializedView("create materialized view mv0" +
                " distributed by random" +
                " as select current_date(), t1a, t1b from test.test_all_type ;", () -> {
            {
                String query = " select current_date(), t1a, t1b from test.test_all_type";
                sql(query).nonMatch("mv0");
            }
        });
    }

    @Test
    public void testTextMatchRewriteWithSubQueryFilter() {
        starRocksAssert.withMaterializedView("create materialized view mv0" +
                " distributed by  random" +
                " as select user_id, time, bitmap_union(to_bitmap(tag_id)) as a from user_tags group by user_id,time;",
                () -> {
                    String query = "select * from (select user_id, time, bitmap_union(to_bitmap(tag_id)) as a from user_tags group by " +
                            " user_id,time) s where user_id != 'xxxx'";
                    String plan = getQueryPlan(query);
                    PlanTestBase.assertContains(plan, "  0:OlapScanNode\n" +
                            "     TABLE: mv0\n" +
                            "     PREAGGREGATION: ON\n" +
                            "     PREDICATES: CAST(6: user_id AS VARCHAR(1048576)) != 'xxxx'");
                });
    }

    @Test
    public void testGetMvsByAstReturnsNullForNullAst() {
        Assertions.assertNull(CachingMvPlanContextBuilder.getInstance().getMvsByAst(null));
    }

    @Test
    public void testGetMvsByAstReturnsEmptySetWhenNotInMap() throws Exception {
        String query = "select user_id, time, sum(tag_id) from user_tags group by user_id, time order by user_id, time;";

        ParseNode parseNode = MvUtils.getQueryAst(query, connectContext);
        CachingMvPlanContextBuilder.AstKey astKey = new CachingMvPlanContextBuilder.AstKey(parseNode);
        {
            Set<MaterializedView> result =
                    CachingMvPlanContextBuilder.getInstance().getMvsByAst(astKey);
            Assertions.assertNotNull(result);
            Assertions.assertTrue(result.isEmpty());
        }

        {
            starRocksAssert.withMaterializedView("create materialized view test_mv0 " +
                    "distributed by random refresh manual as " + query);
            Set<MaterializedView> result =
                    CachingMvPlanContextBuilder.getInstance().getMvsByAst(astKey);
            Assertions.assertNotNull(result);
            MaterializedView actualMV = result.iterator().next();
            MaterializedView expectedMV = getMv(MATERIALIZED_DB_NAME, "test_mv0");
            Assertions.assertEquals(expectedMV, actualMV);
        }
    }

    /**
     * Regression test for the bug where a dropped MV still remains in MV_PLAN_CACHE_PENDING.
     *
     * Scenario (mirrors replay order during FE startup when isReady=false):
     *   1. MV is created  → mv set active → cacheMaterializedView() → triggerLoadMVPlanCacheAsync() → enters pending
     *   2. MV is dropped  → evictMaterializedViewCache() must also remove it from pending
     *
     * Without the fix, the dropped MV remains in MV_PLAN_CACHE_PENDING.
     */
    @Test
    public void testEvictRemovesMvFromPendingCache() throws Exception {
        new MockUp<GlobalStateMgr>() {
            @Mock
            public boolean isReady() {
                return false;
            }
        };
        String mvName = "test_mv_evict_pending";
        String createMvSql = "create materialized view " + mvName + " distributed by random refresh manual " +
                "as select user_id, time, sum(tag_id) from user_tags group by user_id, time";

        starRocksAssert.withMaterializedView(createMvSql);
        MaterializedView mv = getMv(MATERIALIZED_DB_NAME, mvName);
        try {
            mv.setActive();

            Assertions.assertTrue(CachingMvPlanContextBuilder.getInstance().isPending(mv),
                    "MV should be in pending after triggerLoadMVPlanCacheAsync with isReady=false");
        } finally {
            starRocksAssert.dropMaterializedView(mvName);

            Assertions.assertFalse(CachingMvPlanContextBuilder.getInstance().isPending(mv),
                    "MV should be removed from pending after evictMaterializedViewCache");
        }
    }

    /**
     * Regression test for the bug where a dropped MV still remains in MV_PLAN_CACHE_PENDING.
     *
     * Scenario (mirrors replay order during FE startup when isReady=false):
     *   1. MV is created  → mv set active → cacheMaterializedView() → triggerLoadMVPlanCacheAsync() → enters pending
     *   2. MV is dropped  → evictMaterializedViewCache() must also remove it from pending
     *   3. After FE ready → triggerPendingMVPlanCacheLoads() must not re-insert the dropped MV
     *
     * Without the fix, step 3 would load the stale MV object into MV_PLAN_CONTEXT_CACHE.
     */
    @Test
    public void testEvictRemovesMvFromPendingCache2() throws Exception {
        new MockUp<GlobalStateMgr>() {
            @Mock
            public boolean isReady() {
                return false;
            }
        };
        String mvName = "test_mv_evict_pending";
        String createMvSql = "create materialized view " + mvName + " distributed by random refresh manual " +
                "as select user_id, time, sum(tag_id) from user_tags group by user_id, time";

        starRocksAssert.withMaterializedView(createMvSql);
        MaterializedView mv = getMv(MATERIALIZED_DB_NAME, mvName);
        try {
            mv.setActive();

            // MV should now be in pending.
            Assertions.assertTrue(CachingMvPlanContextBuilder.getInstance().isPending(mv),
                    "MV should be in pending after triggerLoadMVPlanCacheAsync with isReady=false");
        } finally {
            new MockUp<GlobalStateMgr>() {
                @Mock
                public boolean isReady() {
                    return true;
                }
            };
            starRocksAssert.dropMaterializedView(mvName);

            // Simulate the racing condition: MV was dropped during replay, but its stale entry is still
            // present in MV_PLAN_CACHE_PENDING
            Map<Long, MaterializedView> pendingMap =
                    Deencapsulation.getField(CachingMvPlanContextBuilder.getInstance(), "MV_PLAN_CACHE_PENDING");
            pendingMap.put(mv.getId(), mv);

            CachingMvPlanContextBuilder.getInstance().triggerPendingMVPlanCacheLoads();

            Assertions.assertFalse(CachingMvPlanContextBuilder.getInstance().isPending(mv),
                    "MV should be removed from pending after triggerPendingMVPlanCacheLoads");

            Assertions.assertFalse(CachingMvPlanContextBuilder.getInstance().contains(mv),
                    "MV should not be cached after triggerPendingMVPlanCacheLoads");
        }
    }

    /**
     * Normal path
     *
     * Scenario (mirrors replay order during FE startup when isReady=false):
     *   1. MV is created  → mv set active → cacheMaterializedView() → triggerLoadMVPlanCacheAsync() → enters pending
     *   2. After FE ready → triggerPendingMVPlanCacheLoads() must re-insert the MV
     *
     */
    @Test
    public void testEvictRemovesMvFromPendingCache3() throws Exception {
        new MockUp<GlobalStateMgr>() {
            @Mock
            public boolean isReady() {
                return false;
            }
        };
        String mvName = "test_mv_evict_pending";
        String createMvSql = "create materialized view " + mvName + " distributed by random refresh manual " +
                "as select user_id, time, sum(tag_id) from user_tags group by user_id, time";

        starRocksAssert.withMaterializedView(createMvSql, name -> {
            MaterializedView mv = getMv(MATERIALIZED_DB_NAME, mvName);
            mv.setActive();

            // MV should now be in pending.
            Assertions.assertTrue(CachingMvPlanContextBuilder.getInstance().isPending(mv),
                    "MV should be in pending after triggerLoadMVPlanCacheAsync with isReady=false");

            new MockUp<GlobalStateMgr>() {
                @Mock
                public boolean isReady() {
                    return true;
                }
            };

            CachingMvPlanContextBuilder.getInstance().triggerPendingMVPlanCacheLoads();

            Assertions.assertFalse(CachingMvPlanContextBuilder.getInstance().isPending(mv),
                    "MV should be removed from pending after triggerPendingMVPlanCacheLoads");

            Assertions.assertTrue(CachingMvPlanContextBuilder.getInstance().contains(mv),
                    "MV should be cached after triggerPendingMVPlanCacheLoads");
        });
    }

    /**
     * Eviction must not have to re-derive the mv's ast keys, because deriving them re-analyzes the
     * define query and resolves every base table -- through the connector for an external one --
     * while the caller holds a metadata lock (AlterJobMgr's replay paths, backup/restore,
     * MaterializedView#onDropImpl under the DROP db WRITE lock).
     *
     * Pinned from the outside: an mv whose parse node cannot be produced still leaves the ast cache.
     * That is also the case that used to leak, and it is not hypothetical -- setInactiveAndReason is
     * the path taken when something about the mv is already broken.
     */
    @Test
    public void testEvictRemovesMvFromAstCacheWithoutReparsingDefineQuery() throws Exception {
        String mvName = "test_mv_evict_ast_no_reparse";
        String createMvSql = "create materialized view " + mvName + " distributed by random refresh manual " +
                "as select user_id, time, sum(tag_id) from user_tags group by user_id, time";

        starRocksAssert.withMaterializedView(createMvSql, name -> {
            MaterializedView mv = getMv(MATERIALIZED_DB_NAME, mvName);
            mv.setActive();
            Assertions.assertFalse(
                    CachingMvPlanContextBuilder.getInstance().getAstsOfRelatedMvs(Set.of(mv)).isEmpty(),
                    "MV should be in the ast cache after setActive");

            // the ast keys are now unobtainable, as they are once the define query no longer resolves
            new MockUp<MaterializedView>() {
                @Mock
                public ParseNode getDefineQueryParseNode() {
                    return null;
                }
            };

            CachingMvPlanContextBuilder.getInstance().evictMaterializedViewCache(mv);

            Assertions.assertTrue(
                    CachingMvPlanContextBuilder.getInstance().getAstsOfRelatedMvs(Set.of(mv)).isEmpty(),
                    "MV must leave the ast cache even when its ast keys cannot be re-derived");
        });
    }

    /**
     * loadMVAstCache derives the ast keys before it publishes them, and deriving them parses and analyzes the
     * define query -- long enough for the mv to stop being cacheable in the meantime, by being dropped,
     * replaced, or having rewrite turned off. Publishing anyway leaves an entry that nothing will ever remove,
     * because the remover is evictMaterializedViewCache and whatever made the mv uncacheable has already run
     * it.
     *
     * <p>Reproduced without threads, by making the second read of the condition disagree with the first --
     * which is exactly what that interleaving does.
     */
    @Test
    public void testAstCacheIsNotPublishedWhenTheMvStopsBeingCacheable() throws Exception {
        String mvName = "test_mv_ast_publish_recheck";
        String createMvSql = "create materialized view " + mvName + " distributed by random refresh manual " +
                "as select user_id, time, sum(tag_id) from user_tags group by user_id, time";

        starRocksAssert.withMaterializedView(createMvSql, name -> {
            MaterializedView mv = getMv(MATERIALIZED_DB_NAME, mvName);

            // Control: with nothing in the way this path does publish, so an empty cache at the end of the
            // test means the re-check refused it and not that the load never ran.
            CachingMvPlanContextBuilder.getInstance().evictMaterializedViewCache(mv);
            CachingMvPlanContextBuilder.getInstance().cacheMaterializedView(mv);
            Assertions.assertFalse(
                    CachingMvPlanContextBuilder.getInstance().getAstsOfRelatedMvs(Set.of(mv)).isEmpty(),
                    "a cacheable MV should reach the ast cache");

            CachingMvPlanContextBuilder.getInstance().evictMaterializedViewCache(mv);
            Assertions.assertTrue(
                    CachingMvPlanContextBuilder.getInstance().getAstsOfRelatedMvs(Set.of(mv)).isEmpty());

            // Cacheable on the way in, no longer cacheable by the time the ast keys are ready.
            AtomicInteger reads = new AtomicInteger();
            new MockUp<MaterializedView>() {
                @Mock
                public boolean isEnableRewrite() {
                    return reads.getAndIncrement() == 0;
                }
            };

            CachingMvPlanContextBuilder.getInstance().cacheMaterializedView(mv);

            Assertions.assertTrue(
                    CachingMvPlanContextBuilder.getInstance().getAstsOfRelatedMvs(Set.of(mv)).isEmpty(),
                    "an MV that stopped being cacheable must not be published into the ast cache");
        });
    }
}
