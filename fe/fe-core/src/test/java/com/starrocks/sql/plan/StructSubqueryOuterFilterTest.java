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

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * An outer filter over subfields (struct field, array element) of values built from IN subqueries is pushed into
 * the join on-predicate of a rewritten subquery. Subfield pushdown used to replace such a subfield in the
 * on-predicate with a column that only the project above the join computes, so the join referenced a column none
 * of its inputs produce ("Input dependency cols check failed" or a missing column statistic).
 */
public class StructSubqueryOuterFilterTest extends PlanTestBase {

    private static final String TWO_STRUCTS =
            "SELECT (named_struct('a', c_tinyint NOT IN (SELECT c_smallint FROM ts_sq), 'b', c_smallint)[-1]) + " +
                    "(named_struct('a', c_tinyint NOT IN (SELECT c_largeint FROM ts_sq tr2), 'b', k_int)[-1]) c1 " +
                    "FROM ts_sq";

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        starRocksAssert.withTable("CREATE TABLE ts_sq (c_tinyint TINYINT, c_smallint SMALLINT, " +
                "c_largeint LARGEINT, k_int INT) DUPLICATE KEY(c_tinyint) DISTRIBUTED BY HASH(c_tinyint) BUCKETS 1 " +
                "PROPERTIES('replication_num' = '1')");
        starRocksAssert.withTable("CREATE TABLE ts_sales (sale_id INT NOT NULL, customer_id INT, product_id INT, " +
                "quantity INT, price DECIMAL(12, 2)) DUPLICATE KEY(sale_id) DISTRIBUTED BY HASH(sale_id) BUCKETS 3 " +
                "PROPERTIES('replication_num' = '1')");
    }

    @Test
    public void testIsNullFilter() throws Exception {
        String plan = getFragmentPlan("SELECT c1 FROM (" + TWO_STRUCTS + ") t1 WHERE c1 IS NULL");
        assertContains(plan, "NESTLOOP JOIN");
        assertContains(plan, "IS NULL");
    }

    @Test
    public void testCompareFilter() throws Exception {
        String plan = getFragmentPlan("SELECT c1 FROM (" + TWO_STRUCTS + ") t1 WHERE c1 > 0");
        assertContains(plan, "NESTLOOP JOIN");
        assertContains(plan, "> 0");
    }

    @Test
    public void testInAndIndexVariants() throws Exception {
        getFragmentPlan("SELECT c1 FROM (SELECT (named_struct('a', c_tinyint IN (SELECT c_smallint FROM ts_sq), " +
                "'b', c_smallint)[-1]) + (named_struct('a', c_tinyint IN (SELECT c_largeint FROM ts_sq tr2), " +
                "'b', k_int)[-1]) c1 FROM ts_sq) t1 WHERE c1 IS NULL");
        getFragmentPlan("SELECT c1 FROM (SELECT (named_struct('a', c_tinyint NOT IN (SELECT c_smallint FROM ts_sq), " +
                "'b', c_smallint)[2]) + (named_struct('a', c_tinyint NOT IN (SELECT c_largeint FROM ts_sq tr2), " +
                "'b', k_int)[2]) c1 FROM ts_sq) t1 WHERE c1 IS NULL");
    }

    @Test
    public void testManyArrayElementsFilter() throws Exception {
        // with five subqueries the joins get reordered, and an on-predicate over both join sides meets
        // an array element that the parent project asked to push down
        String[][] parts = {
                {"price", "customer_id", "customer_id AND product_id = 6",
                        "(price * price) DIV (product_id | product_id)"},
                {"quantity", "sale_id", "quantity AND product_id = 1",
                        "(product_id * customer_id) DIV (price | sale_id)"},
                {"quantity", "customer_id", "product_id AND price = 7.70",
                        "(customer_id * price) DIV (customer_id | quantity)"},
                {"sale_id", "quantity", "customer_id AND product_id = 4",
                        "(product_id * customer_id) DIV (price | customer_id)"},
                {"sale_id", "quantity", "quantity AND price = 33.33",
                        "(customer_id * sale_id) DIV (quantity | quantity)"}};
        StringBuilder args = new StringBuilder();
        for (int i = 0; i < parts.length; i++) {
            String[] p = parts[i];
            args.append(i == 0 ? "" : ", ").append(String.format(
                    "([(%s NOT IN (SELECT %s FROM ts_sales tr%d)), (%s)][1]) + (%s)", p[0], p[1], i, p[2], p[3]));
        }
        String plan = getFragmentPlan("SELECT c1 FROM (SELECT murmur_hash3_32(" + args +
                ") FROM ts_sales) t(c1) WHERE c1 IS NULL");
        assertContains(plan, "NESTLOOP JOIN");
    }
}
