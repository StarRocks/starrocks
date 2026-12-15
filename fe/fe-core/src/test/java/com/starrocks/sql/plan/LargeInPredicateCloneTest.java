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

import com.starrocks.sql.common.LargeInPredicateException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * LargeInPredicate.clone() rebuilt the predicate from its raw parts and lost the analyzed type and constant type.
 * A clone taken after analysis then reached the enclosing arithmetic as INVALID_TYPE and the statement failed with
 * "cast type INVALID_TYPE with type double is invalid" instead of planning (or taking the large IN retry).
 */
public class LargeInPredicateCloneTest extends PlanTestBase {

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        starRocksAssert.withTable("CREATE TABLE t_product (product_id INT NOT NULL, product_name VARCHAR(50) NULL, " +
                "category VARCHAR(20) NULL) DUPLICATE KEY(product_id) DISTRIBUTED BY HASH(product_id) BUCKETS 3 " +
                "PROPERTIES ('replication_num' = '1')");
    }

    @BeforeEach
    public void setUpThreshold() {
        connectContext.getSessionVariable().setLargeInPredicateThreshold(2);
    }

    @AfterEach
    public void resetThreshold() {
        connectContext.getSessionVariable().setLargeInPredicateThreshold(100000);
    }

    // what StmtExecutor does on a LargeInPredicateException: plan the statement again without the large IN rewrite
    private String planWithRetry(String sql) throws Exception {
        try {
            return getFragmentPlan(sql);
        } catch (LargeInPredicateException e) {
            connectContext.getSessionVariable().setEnableLargeInPredicate(false);
            try {
                return getFragmentPlan(sql);
            } finally {
                connectContext.getSessionVariable().setEnableLargeInPredicate(true);
            }
        }
    }

    @Test
    public void testClonedLargeInKeepsType() throws Exception {
        String[] sqls = {
                "SELECT MAP{(CAST(product_name NOT IN (SELECT product_name FROM t_product) AS DECIMAL(10,2)) = " +
                        "(NOT product_name = 'saw')) : MAP{(CAST(product_name LIKE 'a%' AS DATETIME) = " +
                        "(CAST(product_name AS VARCHAR) = product_name)) : " +
                        "((product_name IS NULL) / (product_name NOT IN ('hammer', 'ball')))}} FROM t_product",
                "SELECT MAP{(CAST(product_name NOT IN (SELECT product_name FROM t_product) AS DECIMAL(10,2)) = " +
                        "(NOT product_name = 'saw')) : MAP{(CAST(product_name LIKE 'a%' AS DATETIME) = " +
                        "(CAST(product_name AS VARCHAR) = product_name)) : " +
                        "((product_name IS NULL) / (product_name NOT IN ('hammer', 'ball')))}, " +
                        "((CASE product_name WHEN product_name THEN product_name WHEN product_name THEN product_name END) " +
                        "NOT IN (SELECT tr2.product_name FROM t_product tr2 JOIN t_product tr3 " +
                        "ON tr2.product_name = 'apple')) : MAP{((product_name NOT BETWEEN 'sawz' AND 'sawz') IS NULL) : " +
                        "(CAST(product_name <=> 'apple' AS DECIMALV2(27,9)))}} FROM t_product",
        };
        for (String sql : sqls) {
            String plan = planWithRetry(sql);
            assertContains(plan, "t_product");
        }
    }
}
