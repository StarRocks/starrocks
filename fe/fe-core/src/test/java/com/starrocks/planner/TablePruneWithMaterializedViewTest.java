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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * With a related materialized view, predicates of ON that read one table stay in the join until the materialized view
 * rewrite is done. The join reorder of enable_rbo_table_prune runs before it and must not lose them.
 */
public class TablePruneWithMaterializedViewTest extends MaterializedViewTestBase {
    private boolean multiStagesRewrite;

    @BeforeEach
    public void setVariables() {
        multiStagesRewrite = connectContext.getSessionVariable().isEnableMaterializedViewMultiStagesRewrite();
        connectContext.getSessionVariable().setEnableMaterializedViewMultiStagesRewrite(true);
        connectContext.getSessionVariable().setEnableRboTablePrune(true);
    }

    @AfterEach
    public void resetVariables() {
        connectContext.getSessionVariable().setEnableMaterializedViewMultiStagesRewrite(multiStagesRewrite);
        connectContext.getSessionVariable().setEnableRboTablePrune(false);
    }

    @Test
    public void testPredicateOfOneTableIsKept() throws Exception {
        starRocksAssert.withTable("create table tp1 (k int not null, g int not null, a int, d date) " +
                "primary key(k) distributed by hash(k) buckets 1 properties('replication_num'='1')");
        starRocksAssert.withTable("create table tp2 (k int not null, g int not null, a int, d date) " +
                "primary key(k) distributed by hash(k) buckets 1 properties('replication_num'='1')");
        starRocksAssert.withTable("create table tp3 (k int not null, g int not null, a int, d date) " +
                "primary key(k) distributed by hash(k) buckets 1 properties('replication_num'='1')");
        starRocksAssert.withMaterializedView("create materialized view tp_mv distributed by random refresh deferred manual " +
                "properties('replication_num'='1') as select k, g, a, d from tp1 where a > 1");

        assertContains(getFragmentPlan("select k, g, a, d from tp1 where a > 1"), "tp_mv");

        String plan = getFragmentPlan("select t2.k from tp1 t1 join tp2 t2 on t1.a = t2.g and t1.d = '2024-03-14'");
        assertContains(plan, "d = '2024-03-14'");

        // each one exactly once, whatever the order of the joins is
        plan = getFragmentPlan("select t2.k from tp1 t1 join tp2 t2 on t1.a = t2.g and t1.d = '2024-03-14' " +
                "join tp3 t3 on t2.k = t3.k and t3.d = '2024-03-15' and t2.a = 77");
        assertContains(plan, "d = '2024-03-14'");
        assertContains(plan, "d = '2024-03-15'");
        assertContains(plan, "a = 77");
    }
}
