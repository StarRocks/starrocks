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

import com.starrocks.utframe.StarRocksAssert;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

public class GeneratedColumnTest extends PlanTestBase {
    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        StarRocksAssert starRocksAssert = new StarRocksAssert(connectContext);
        starRocksAssert.withTable("CREATE TABLE `tmc` (\n" +
                "  `v1` bigint(20) NULL COMMENT \"\",\n" +
                "  `v2` bigint(20) NULL COMMENT \"\",\n" +
                "  `v3` bigint(20) NULL AS v1 + 1 COMMENT \"\",\n" +
                "  `v4` bigint(20) NULL AS v1 + v2 COMMENT \"\"\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`v1`)\n" +
                "COMMENT \"OLAP\"\n" +
                "DISTRIBUTED BY HASH(`v1`) BUCKETS 3\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"in_memory\" = \"false\",\n" +
                "\"enable_persistent_index\" = \"true\",\n" +
                "\"replicated_storage\" = \"false\",\n" +
                "\"compression\" = \"LZ4\"\n" +
                ");");
        starRocksAssert.withTable("CREATE TABLE `tmc2` (\n" +
                "  `v1` bigint(20) NULL COMMENT \"\",\n" +
                "  `v2` array<bigint> NULL COMMENT \"\",\n" +
                "  `v3` bigint(20) NULL AS array_max(v2) COMMENT \"\"\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`v1`)\n" +
                "COMMENT \"OLAP\"\n" +
                "DISTRIBUTED BY HASH(`v1`) BUCKETS 3\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"in_memory\" = \"false\",\n" +
                "\"enable_persistent_index\" = \"true\",\n" +
                "\"replicated_storage\" = \"false\",\n" +
                "\"compression\" = \"LZ4\"\n" +
                ")");

        starRocksAssert.withView("create view view_1 as select v3 from tmc;");

        starRocksAssert.withView("create view view_2 as select v3, v4 from tmc;");
    }

    @Test
    public void test() throws Exception {
        String sql = "select v1+v2 from tmc";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "OUTPUT EXPRS:4: v4");

        sql = "select tmc.v1 + tmc.v2 from tmc";
        plan = getFragmentPlan(sql);
        assertContains(plan, "OUTPUT EXPRS:4: v4");

        sql = "select v1+1 from tmc";
        plan = getFragmentPlan(sql);
        assertContains(plan, "OUTPUT EXPRS:3: v3");

        sql = "select v1+1 from tmc order by v1+v2;";
        plan = getFragmentPlan(sql);
        assertContains(plan, "OUTPUT EXPRS:3: v3");
        assertContains(plan, "order by: <slot 4> 4: v4 ASC");

        sql = "select v1+1 as v from tmc order by v";
        plan = getFragmentPlan(sql);
        assertContains(plan, "order by: <slot 3> 3: v3 ASC");

        sql = "select v1+1 as v from tmc order by v1+v2";
        plan = getFragmentPlan(sql);
        assertContains(plan, "OUTPUT EXPRS:3: v3");
        assertContains(plan, "order by: <slot 4> 4: v4 ASC");

        sql = "select v1 from tmc where v1+v2 = v2";
        plan = getFragmentPlan(sql);
        assertContains(plan, "OUTPUT EXPRS:1: v1");
        assertContains(plan, "PREDICATES: 4: v4 = 2: v2");

        sql = "select v1+v2 from tmc where v1+v2 = 2";
        plan = getFragmentPlan(sql);
        assertContains(plan, "OUTPUT EXPRS:4: v4");
        assertContains(plan, "PREDICATES: 4: v4 = 2");

        sql = "select v1+v2 from tmc group by v1+v2";
        plan = getFragmentPlan(sql);
        assertContains(plan, "OUTPUT EXPRS:4: v4");
        assertContains(plan, "group by: 4: v4");

        sql = "select sum(v1+v2) from tmc";
        plan = getFragmentPlan(sql);
        assertContains(plan, "output: sum(4: v4)");

        sql = "select v1+v2 as v,sum(v1) from tmc group by v having v = 1";
        plan = getFragmentPlan(sql);
        assertContains(plan, "group by: 4: v4");

        sql = "select sum(v1+v2) over() from tmc";
        plan = getFragmentPlan(sql);
        assertContains(plan, "functions: [, sum(4: v4), ]");

        sql = "select array_max(v2) from tmc2";
        plan = getFragmentPlan(sql);
        assertContains(plan, "OUTPUT EXPRS:3: v3");

        sql = "select tmc.v1 + 1 from tmc,tmc2";
        plan = getFragmentPlan(sql);
        assertContains(plan, "<slot 3> : 3: v3");

        sql = "select v1+1 from tmc union all (select v1 from tmc2)";
        plan = getFragmentPlan(sql);
        assertContains(plan, "OUTPUT EXPRS:8: v3");

        sql = "select v1+1 from tmc union all (select v1 from tmc2)";
        plan = getFragmentPlan(sql);
        assertContains(plan, "OUTPUT EXPRS:8: v3");

        //Plan Can not be rewrite
        sql = "select v1+v2 from tmc group by v1,v2";
        plan = getFragmentPlan(sql);

        assertContains(plan, "OUTPUT EXPRS:5: expr");
        assertContains(plan, " group by: 1: v1, 2: v2");

        sql = " select v.v1 + 1 from tmc as v,tmc2 as tmc";
        plan = getFragmentPlan(sql);
        assertContains(plan, "<slot 3> : 3: v3");

        sql = " select v.v1 + 1 from tmc as v,tmc2 as tmc";
        plan = getFragmentPlan(sql);
        assertContains(plan, "<slot 3> : 3: v3");

        sql = " select * from view_1";
        plan = getFragmentPlan(sql);

        sql = " select * from view_2";
        plan = getFragmentPlan(sql);
    }

    // The generated column expression kept in Column is never analyzed, so collection constructors in it still
    // carry the parser's placeholder types: null for [...] and ANY_MAP for map{...} / map(k, v). SHOW CREATE TABLE
    // must render them as valid SQL that can be executed again. Primary key tables render columns through another
    // method of Column and must produce the same output as the other table types.
    @Test
    public void testShowCreateTableWithCollectionLiteralInGeneratedColumn() throws Exception {
        String[][] cases = {
                // {column definition, expected rendering}
                {"c boolean AS array_contains([a, b], 3)", "AS array_contains([`a`, `b`], 3)"},
                {"m varchar(20) AS map{'k': s}['k']", "AS MAP{'k':`s`}['k']"},
                {"m varchar(20) AS map('k', s)['k']", "AS MAP{'k':`s`}['k']"},
                {"d2 boolean AS array_contains(ARRAY<DATE>['2020-01-01'], d)",
                        "AS array_contains(ARRAY<DATE>['2020-01-01'], `d`)"},
                {"x int AS named_struct('f', a).f", "AS named_struct('f', `a`).`f`"},
        };
        String[] keyTypes = {"DUPLICATE KEY(id)", "PRIMARY KEY(id)"};
        int idx = 0;
        for (String keyType : keyTypes) {
            for (String[] c : cases) {
                String table = "gen_col_collection_" + idx;
                String copy = table + "_copy";
                idx++;
                starRocksAssert.withTable("CREATE TABLE " + table + " (id int NOT NULL, a int, b int, " +
                        "s varchar(20), d date, " + c[0] + ") " + keyType +
                        " DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
                try {
                    String ddl = starRocksAssert.showCreateTable("show create table " + table);
                    Assertions.assertFalse(ddl.contains("PseudoType"), ddl);
                    assertContains(ddl, c[1]);

                    // The rendered DDL must be executable and render the same way again.
                    starRocksAssert.withTable(ddl.replace("`" + table + "`", "`" + copy + "`"));
                    String copyDdl = starRocksAssert.showCreateTable("show create table " + copy);
                    Assertions.assertEquals(ddl.replace("`" + table + "`", "`" + copy + "`"), copyDdl);
                } finally {
                    starRocksAssert.dropTable("if exists " + table);
                    starRocksAssert.dropTable("if exists " + copy);
                }
            }
        }
    }

    private static void withJoinTables(ThrowingRunnable test) throws Exception {
        StarRocksAssert starRocksAssert = new StarRocksAssert(connectContext);
        starRocksAssert.withTable("CREATE TABLE gen_join (k int, a int, j json, plus_one bigint AS a + 1, " +
                "not_null int AS coalesce(a, 0), no_a boolean AS a is null, name string AS get_json_string(j, '$.n')) " +
                "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        starRocksAssert.withTable("CREATE TABLE plain_join (k int, x int) " +
                "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        try {
            test.run();
        } finally {
            starRocksAssert.dropTable("gen_join");
            starRocksAssert.dropTable("plain_join");
        }
    }

    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    // The side a semi or anti join does not output is not visible, so its generated columns can't be used
    @Test
    public void testSemiAntiJoinWithGeneratedColumn() throws Exception {
        withJoinTables(() -> {
            for (String join : new String[] {"left semi join", "left anti join"}) {
                assertContains(getFragmentPlan("select p.x from plain_join p " + join + " gen_join g on p.k = g.k"),
                        "HASH JOIN");
                assertContains(getFragmentPlan("select p.x from plain_join p " + join
                        + " (select * from gen_join) g on p.k = g.k"), "HASH JOIN");
                assertContains(getFragmentPlan("select g.a + 1 from gen_join g " + join + " plain_join p on p.k = g.k"),
                        "plus_one");
            }
            for (String join : new String[] {"right semi join", "right anti join"}) {
                assertContains(getFragmentPlan("select p.x from gen_join g " + join + " plain_join p on p.k = g.k"),
                        "HASH JOIN");
                assertContains(getFragmentPlan("select g.a + 1 from plain_join p " + join + " gen_join g on p.k = g.k"),
                        "plus_one");
            }
            // a.a is the column of the outer query, not that of the hidden side of the semi join
            assertNotContains(getFragmentPlan("select count(*) from gen_join a where exists (select 1 from plain_join p "
                    + "left semi join gen_join a on p.k = a.k where p.x = coalesce(a.a, 0))"), "Invalid");
        });
    }

    // A generated column is NULL in a row that an outer join fills with NULL, whatever its expression gives for NULL
    @Test
    public void testOuterJoinWithGeneratedColumn() throws Exception {
        withJoinTables(() -> {
            String[] nullExtended = {"plain_join p left join gen_join g on p.k = g.k",
                    "gen_join g right join plain_join p on p.k = g.k",
                    "gen_join g full join plain_join p on p.k = g.k",
                    "plain_join p full join gen_join g on p.k = g.k",
                    "plain_join p left join (select * from gen_join) g on p.k = g.k",
                    "plain_join p left join (gen_join g join plain_join p2 on g.k = p2.k) on p.k = g.k"};
            for (String from : nullExtended) {
                String plan = getFragmentPlan("select coalesce(g.a, 0), g.a is null from " + from);
                assertNotContains(plan, "not_null");
                assertNotContains(plan, "no_a");
                assertNotContains(getFragmentPlan("select count(*) from " + from + " where g.a is null"), "no_a");
                // these are NULL if the columns are NULL, so the generated columns are still used
                assertContains(getFragmentPlan("select g.a + 1 from " + from), "plus_one");
                assertContains(getFragmentPlan("select get_json_string(g.j, '$.n') from " + from), "name");
            }
            for (String from : new String[] {"gen_join g left join plain_join p on p.k = g.k",
                    "plain_join p right join gen_join g on p.k = g.k", "plain_join p join gen_join g on p.k = g.k"}) {
                assertContains(getFragmentPlan("select coalesce(g.a, 0) from " + from), "not_null");
                assertContains(getFragmentPlan("select g.a is null from " + from), "no_a");
            }
        });
    }

    // USING outputs a joined column once, so that of the other side is not visible
    @Test
    public void testJoinUsingWithGeneratedColumn() throws Exception {
        StarRocksAssert starRocksAssert = new StarRocksAssert(connectContext);
        starRocksAssert.withTable("CREATE TABLE gen_using (k int, a int, k_plus_one bigint AS k + 1, " +
                "a_plus_one bigint AS a + 1) DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 " +
                "PROPERTIES ('replication_num' = '1')");
        try {
            for (String join : new String[] {"join", "left join", "right join", "full join"}) {
                String from = " from gen_using l " + join + " gen_using r using(k)";
                assertContains(getFragmentPlan("select l.a + 1, r.a + 1" + from), "a_plus_one");
                String plan = getFragmentPlan("select k + 1" + from);
                if (join.equals("full join")) {
                    assertNotContains(plan, "k_plus_one");
                } else {
                    assertContains(plan, "k_plus_one");
                }
            }
            for (String join : new String[] {"left semi join", "left anti join"}) {
                assertContains(getFragmentPlan("select l.k + 1 from gen_using l " + join + " gen_using r using(k)"),
                        "k_plus_one");
            }
            for (String join : new String[] {"right semi join", "right anti join"}) {
                assertContains(getFragmentPlan("select r.k + 1 from gen_using l " + join + " gen_using r using(k)"),
                        "k_plus_one");
            }
        } finally {
            starRocksAssert.dropTable("gen_using");
        }
    }
}
