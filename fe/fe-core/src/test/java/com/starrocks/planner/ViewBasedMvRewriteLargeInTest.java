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

import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.operator.logical.LogicalRawValuesOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.rule.transformation.materialization.MvUtils;
import com.starrocks.type.IntegerType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

// A large IN is rewritten to a join with a LogicalRawValuesOperator. The view-based mv rewrite clones the plan that
// keeps the views, so it is given up without any error if that operator cannot be cloned.
public class ViewBasedMvRewriteLargeInTest extends MaterializedViewTestBase {
    private static final String QUERY = "SELECT k, v FROM v_large_in WHERE k IN (1, 2, 3)";

    @BeforeAll
    public static void beforeClass() throws Exception {
        MaterializedViewTestBase.beforeClass();
        starRocksAssert.useDatabase(MATERIALIZED_DB_NAME);
        starRocksAssert.withTable("CREATE TABLE t_large_in (k bigint, v bigint) DUPLICATE KEY(k) " +
                "DISTRIBUTED BY HASH(k) BUCKETS 3 PROPERTIES('replication_num'='1')");
        // The UNION ALL keeps the other mv rewrites from matching once the view is inlined.
        starRocksAssert.withView("CREATE VIEW v_large_in AS " +
                "SELECT k, v FROM t_large_in UNION ALL SELECT k, v + 1 FROM t_large_in");
        createAndRefreshMV(MATERIALIZED_DB_NAME, "CREATE MATERIALIZED VIEW mv_large_in DISTRIBUTED BY RANDOM " +
                "REFRESH DEFERRED MANUAL PROPERTIES('replication_num'='1') AS SELECT k, v FROM v_large_in");
        connectContext.getSessionVariable().setEnableViewBasedMvRewrite(true);
    }

    @BeforeEach
    public void lowerThreshold() {
        connectContext.getSessionVariable().setLargeInPredicateThreshold(2);
    }

    @AfterEach
    public void restoreLargeInVariables() {
        connectContext.getSessionVariable().setLargeInPredicateThreshold(100000);
        connectContext.getSessionVariable().setEnableLargeInPredicate(true);
    }

    @Test
    public void testLargeInOnViewUsesMv() throws Exception {
        // The mv matches with an ordinary IN, so it has to match with a large one too.
        connectContext.getSessionVariable().setEnableLargeInPredicate(false);
        String plan = getFragmentPlan(QUERY);
        assertContains(plan, "TABLE: mv_large_in");
        assertNotContains(plan, "RAW_VALUES");

        connectContext.getSessionVariable().setEnableLargeInPredicate(true);
        plan = getFragmentPlan(QUERY);
        assertContains(plan, "TABLE: mv_large_in");
        assertContains(plan, "RAW_VALUES");
    }

    @Test
    public void testCloneRawValues() {
        ColumnRefOperator column = new ColumnRefFactory().create("const_value", IntegerType.BIGINT, false);
        LogicalRawValuesOperator rawValues = new LogicalRawValuesOperator(
                List.of(column), IntegerType.BIGINT, "1, 2, 3", List.of(1L, 2L, 3L), 3);
        rawValues.setLimit(2);

        LogicalRawValuesOperator cloned = MvUtils.cloneExpression(OptExpression.create(rawValues)).getOp().cast();
        Assertions.assertNotSame(rawValues, cloned);
        Assertions.assertEquals(rawValues, cloned);
        Assertions.assertEquals("1, 2, 3", cloned.getRawText());
        Assertions.assertEquals(2, cloned.getLimit());
    }
}
