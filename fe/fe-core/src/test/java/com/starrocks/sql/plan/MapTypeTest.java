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

public class MapTypeTest extends PlanTestBase {

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        StarRocksAssert starRocksAssert = new StarRocksAssert(connectContext);
        starRocksAssert.withTable("create table test_map(" +
                "c0 INT, " +
                "c1 map<int,varchar(65533)>, " +
                "c2 map<int, map<int,double>>) " +
                " duplicate key(c0) distributed by hash(c0) buckets 1 " +
                "properties('replication_num'='1');");
    }

    @Test
    public void testMapFunc() throws Exception { // get super common return type
        String sql = "select map_concat(map{16865432442:3},map{3.323777777:'3'})";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "MAP<DECIMAL128(28,9),VARCHAR>");

        sql = "with t0 as (\n" +
                "    select c1 from (values(map())) as t(c1)\n" +
                ")\n" +
                "select map_concat(map('a',1, 'b',2), c1)\n" +
                "from t0;";
        plan = getFragmentPlan(sql);
        assertContains(plan, "map_concat(map{'a':1,'b':2}, CAST(1: c1 AS MAP<VARCHAR,TINYINT>))");

        sql = "with t0 as (\n" +
                "    select c1 from (values(map())) as t(c1)\n" +
                ")\n" +
                "select map_concat(c1, map('a',1, 'b',2))\n" +
                "from t0;";
        plan = getFragmentPlan(sql);
        assertContains(plan, "map_concat(CAST(1: c1 AS MAP<VARCHAR,TINYINT>), map{'a':1,'b':2})");
    }

    @Test
    public void testMapEquals() throws Exception {
        String sql = "select c1 != NULL from test_map;";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "<slot 4> : NULL");
    }

    @Test
    public void testInsertErrorType() throws Exception {
        String sql = "insert into test_map values (1, map{1: map{1:2}}, map{1:1});";
        try {
            String plan = getFragmentPlan(sql);
        } catch (Exception e) {
            assertContains(e.getMessage(), 
                    "Cannot cast 'map{1:map{1:2}}' from " + 
                    "MAP<TINYINT,MAP<TINYINT,TINYINT>> to MAP<INT,VARCHAR(65533)>.");
        }
    }

    @Test
    public void testComplexAnyValue() throws Exception {
        String sql = "select any_value(c2) from test_map limit 1";
        String plan = getFragmentPlan(sql);
        assertContains("1:AGGREGATE (update finalize)\n" +
                "  |  output: any_value(3: c2)\n" +
                "  |  group by: \n" +
                "  |  limit: 1");
    }
<<<<<<< HEAD
=======

    @Test
    public void testIsNullOnMapLiteralWithNullType() throws Exception {
        // map{} is MAP<NULL_TYPE, NULL_TYPE>; the strict lookup found no map_size signature for it
        String[] sqls = {
                "select map{} is null",
                "select map{} is not null",
                "select map{1:NULL} is null",
                "select map{NULL:'a'} is null",
                "select count(*) from test_map where map{} is null",
                "select map{} is null from test_map",
        };
        for (String sql : sqls) {
            getFragmentPlan(sql);
        }
        String plan = getFragmentPlan("select map{1:'a'} is null from test_map");
        assertContains(plan, "map_size");
        // the NULL_TYPE literals are rewritten to map_size as well, cast to the generated argument type
        plan = getFragmentPlan("select map{} is null, map{1:NULL} is not null from test_map");
        assertContains(plan, "map_size(CAST(map{} AS MAP<BOOLEAN,BOOLEAN>)) IS NULL");
        assertContains(plan, "map_size(CAST(map{1:NULL} AS MAP<TINYINT,BOOLEAN>)) IS NOT NULL");
    }

    @Test
    public void testMapLiteralInAggregateQuery() throws Exception {
        String[] sqls = {
                "select count(*), map{1:'a'} from test_map",
                "select c0, map{1:'a'} from test_map group by c0",
                "select c0 from test_map group by c0 having map{1:'a'} is not null",
                "select c0 from test_map group by c0 having map_size(map{1:'a'}) > 0",
                "select c0 from test_map group by c0 order by map_size(map{1:'a'})",
                "select c0, map{c0:'a'} from test_map group by c0",
        };
        for (String sql : sqls) {
            getFragmentPlan(sql);
        }
        try {
            getFragmentPlan("select count(*), map{c0:'a'} from test_map");
            Assertions.fail("map on a non-grouped column must be rejected");
        } catch (Exception e) {
            assertContains(e.getMessage(), "GROUP BY clause");
        }
    }
>>>>>>> f1d982e ([BugFix] Allow map literals in the select list, HAVING and ORDER BY of aggregate queries (#84303))
}
