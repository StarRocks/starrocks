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

import com.starrocks.common.FeConstants;
import com.starrocks.common.Pair;
import com.starrocks.common.profile.Tracers;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Pins the partition-column conjuncts that a scan drops, and the reason it keeps the others, on the partition
 * layouts that are common in practice. The rows these plans return are checked by
 * PartitionPredicateEliminationPropertyTest; this test makes sure that the conjuncts which may be dropped still
 * are, as metadata scans, query cache and MV partition compensation read the dropped ones.
 */
public class PartitionPredicateEliminatorTest extends PlanTestBase {
    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        FeConstants.runningUnitTest = true;
        String props = " DISTRIBUTED BY HASH(k1) BUCKETS 3 PROPERTIES ('replication_num' = '1')";
        String days = " (START ('2024-01-01') END ('2024-01-06') EVERY (INTERVAL 1 DAY))";
        starRocksAssert.withTable("CREATE TABLE pe_day_date (k1 INT NOT NULL, d DATE NOT NULL, v1 INT NULL) "
                + "DUPLICATE KEY(k1, d) PARTITION BY date_trunc('day', d)" + days + props);
        starRocksAssert.withTable("CREATE TABLE pe_day_datetime (k1 INT NOT NULL, dt DATETIME NOT NULL, v1 INT NULL) "
                + "DUPLICATE KEY(k1, dt) PARTITION BY date_trunc('day', dt)" + days + props);
        starRocksAssert.withTable("CREATE TABLE pe_month_date (k1 INT NOT NULL, d DATE NOT NULL, v1 INT NULL) "
                + "DUPLICATE KEY(k1, d) PARTITION BY date_trunc('month', d) "
                + "(START ('2024-01-01') END ('2024-06-01') EVERY (INTERVAL 1 MONTH))" + props);
        starRocksAssert.withTable("CREATE TABLE pe_str2date (k1 INT NOT NULL, ds VARCHAR(20) NOT NULL, v1 INT NULL) "
                + "DUPLICATE KEY(k1, ds) PARTITION BY RANGE(str2date(ds, '%Y-%m-%d'))" + days + props);
        starRocksAssert.withTable("CREATE TABLE pe_range_date (k1 INT NOT NULL, d DATE NOT NULL, v1 INT NULL) "
                + "DUPLICATE KEY(k1, d) PARTITION BY RANGE(d)" + days + props);
        starRocksAssert.withTable("CREATE TABLE pe_tinyint (k1 INT NOT NULL, p TINYINT NOT NULL, v1 INT NULL) "
                + "DUPLICATE KEY(k1, p) PARTITION BY RANGE(p) (PARTITION p0 VALUES LESS THAN ('0'), "
                + "PARTITION p1 VALUES LESS THAN ('10'), PARTITION p2 VALUES LESS THAN ('20'))" + props);
        starRocksAssert.withTable("CREATE TABLE pe_largeint (k1 INT NOT NULL, p LARGEINT NOT NULL, v1 INT NULL) "
                + "DUPLICATE KEY(k1, p) PARTITION BY RANGE(p) (PARTITION p0 VALUES LESS THAN ('0'), "
                + "PARTITION p1 VALUES LESS THAN ('10'), PARTITION p2 VALUES LESS THAN ('20'))" + props);
        starRocksAssert.withTable("CREATE TABLE pe_nullable (k1 INT NOT NULL, d DATE NULL, v1 INT NULL) "
                + "DUPLICATE KEY(k1, d) PARTITION BY RANGE(d) (PARTITION p0 VALUES LESS THAN ('2024-01-01'), "
                + "PARTITION p1 VALUES LESS THAN ('2024-02-01'))" + props);
        starRocksAssert.withTable("CREATE TABLE pe_dist (k1 INT NOT NULL, d DATE NOT NULL, v1 INT NULL) "
                + "DUPLICATE KEY(k1, d) PARTITION BY RANGE(d)" + days
                + " DISTRIBUTED BY HASH(d) BUCKETS 3 PROPERTIES ('replication_num' = '1')");
    }

    @Test
    public void testCoveredBoundsAreDropped() throws Exception {
        // Expression partitions whose partition values are the column's own values at these bounds.
        assertDropped("select * from pe_day_date where d >= '2024-01-02' and d < '2024-01-04'", "pe_day_date", "2/5");
        assertDropped("select * from pe_day_date where d = '2024-01-02'", "pe_day_date", "1/5");
        assertDropped("select * from pe_day_datetime where dt >= '2024-01-02' and dt < '2024-01-04'",
                "pe_day_datetime", "2/5");
        assertDropped("select * from pe_month_date where d >= '2024-02-01' and d < '2024-04-01'",
                "pe_month_date", "2/5");
        assertDropped("select * from pe_str2date where ds >= '2024-01-02' and ds < '2024-01-04'", "pe_str2date", "2/5");
        // The partition expression itself.
        assertDropped("select * from pe_day_datetime where date_trunc('day', dt) = '2024-01-02'",
                "pe_day_datetime", "1/5");
        assertDropped("select * from pe_day_datetime where date_trunc('day', dt) >= '2024-01-02' "
                + "and date_trunc('day', dt) < '2024-01-04'", "pe_day_datetime", "2/5");
        assertDropped("select * from pe_month_date where date_trunc('month', d) = '2024-02-01'", "pe_month_date", "1/5");
        // Plain RANGE partitions, inclusive and exclusive upper bounds, and other key types.
        assertDropped("select * from pe_range_date where d >= '2024-01-02' and d < '2024-01-04'", "pe_range_date", "2/5");
        assertDropped("select * from pe_range_date where d >= '2024-01-02' and d <= '2024-01-03'",
                "pe_range_date", "2/5");
        assertDropped("select * from pe_range_date where d >= '2024-01-02 00:00:00' and d < '2024-01-04'",
                "pe_range_date", "2/5");
        assertDropped("select * from pe_tinyint where p >= 0 and p < 20", "pe_tinyint", "2/3");
        assertDropped("select * from pe_largeint where p >= 0 and p < 20", "pe_largeint", "2/3");
    }

    @Test
    public void testDroppedBoundsLetCountUseMetadata() throws Exception {
        String plan = getFragmentPlan("select count(*) from pe_range_date where d >= '2024-01-02' and d < '2024-01-04'");
        assertContains(plan, "MetaScan");
    }

    @Test
    public void testKeepReasons() throws Exception {
        assertKept("select * from pe_range_date where d > '2024-01-02' and d < '2024-01-04'",
                "PREDICATES: 2: d > '2024-01-02'", "BOUNDS_DO_NOT_COVER_SELECTED_PARTITIONS");
        assertKept("select * from pe_tinyint where p >= 0 and p < 15",
                "PREDICATES: 2: p < 15", "BOUNDS_DO_NOT_COVER_SELECTED_PARTITIONS");
        assertKept("select * from pe_range_date where d in ('2024-01-02', '2024-01-03')",
                "PREDICATES: 2: d IN ('2024-01-02', '2024-01-03')", "IN_LIST");
        assertKept("select * from pe_day_datetime where date(dt) = '2024-01-02'",
                "PREDICATES: date(2: dt) = '2024-01-02'", "NOT_A_RANGE_BOUND");
        // p0 also holds the NULL partition values, and only the bound on d rejects them.
        assertKept("select * from pe_nullable where d < '2024-01-01' and v1 = 1",
                "PREDICATES: 2: d < '2024-01-01', 3: v1 = 1", "NULL_PARTITION_VALUES_NOT_REJECTED");
        // Bucket pruning reads the bounds on a distribution column.
        assertKept("select * from pe_dist where d >= '2024-01-02' and d < '2024-01-04'",
                "PREDICATES: 2: d >= '2024-01-02', 2: d < '2024-01-04'", "d is a distribution column");
    }

    private void assertDropped(String sql, String table, String partitions) throws Exception {
        Pair<String, String> planAndTrace = planWithTrace(sql);
        assertContains(planAndTrace.first, "TABLE: " + table + "\n     PREAGGREGATION: ON\n     partitions=" + partitions);
        assertTrue(planAndTrace.second.contains("[PartitionPredicateEliminator] drops"), planAndTrace.second);
    }

    private void assertKept(String sql, String predicates, String reason) throws Exception {
        Pair<String, String> planAndTrace = planWithTrace(sql);
        assertContains(planAndTrace.first, predicates);
        assertTrue(planAndTrace.second.contains(reason), planAndTrace.second);
    }

    private Pair<String, String> planWithTrace(String sql) throws Exception {
        Tracers.register(connectContext);
        Tracers.init(connectContext, "LOGS", "OPTIMIZER");
        try {
            String plan = getFragmentPlan(sql);
            return Pair.create(plan, Tracers.printLogs());
        } finally {
            Tracers.close();
        }
    }
}
