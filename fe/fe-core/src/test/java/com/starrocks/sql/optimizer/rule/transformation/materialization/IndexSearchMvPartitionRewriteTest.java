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

package com.starrocks.sql.optimizer.rule.transformation.materialization;

import com.starrocks.common.Config;
import com.starrocks.sql.plan.PlanTestBase;
import com.starrocks.thrift.TExplainLevel;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * An ANN top-k over a partitioned table whose partitioned MV is only partly refreshed. MV rewrite would answer the
 * stale partitions from the base table through a union, which hides the scan from the vector index rewrite.
 */
public class IndexSearchMvPartitionRewriteTest extends MVTestBase {
    private static final String VECTOR_INDEX = "INDEX idx_vec (embedding) USING VECTOR ('index_type' = 'hnsw', "
            + "'dim' = '8', 'metric_type' = 'l2_distance', 'is_vector_normed' = 'false', 'M' = '16', "
            + "'efconstruction' = '40')";

    @BeforeAll
    public static void beforeClass() throws Exception {
        MVTestBase.beforeClass();
        Config.enable_experimental_vector = true;
        starRocksAssert.withTable("CREATE TABLE t_vec_pt (k1 INT NOT NULL, embedding ARRAY<FLOAT> NOT NULL, "
                + VECTOR_INDEX + ") DUPLICATE KEY(k1) "
                + "PARTITION BY RANGE(k1) (PARTITION p1 VALUES LESS THAN ('3'), "
                + "PARTITION p2 VALUES LESS THAN ('6'), PARTITION p3 VALUES LESS THAN ('9')) "
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1 PROPERTIES ('replication_num' = '1');");
        cluster.runSql(DB_NAME, "insert into t_vec_pt values (1, [1,1,1,1,1,1,1,1]), (4, [2,2,2,2,2,2,2,2])");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv_vec_pt (k1, embedding, " + VECTOR_INDEX
                + ") PARTITION BY (k1) DISTRIBUTED BY HASH(k1) BUCKETS 1 REFRESH DEFERRED MANUAL "
                + "PROPERTIES ('replication_num' = '1') AS SELECT k1, embedding FROM t_vec_pt;");
        // Only p1 is refreshed: p2 holds a row the MV does not have yet.
        starRocksAssert.refreshMvPartition("REFRESH MATERIALIZED VIEW mv_vec_pt PARTITION START ('1') END ('3')");
    }

    @Test
    public void testPlainTopNCompensatesStalePartitions() throws Exception {
        // The setup really produces a compensation union: a plain top-N reads the MV and the stale base partitions.
        String plan = getFragmentPlan("SELECT k1 FROM t_vec_pt ORDER BY k1 LIMIT 5", TExplainLevel.VERBOSE);
        PlanTestBase.assertContains(plan, "UNION", "mv_vec_pt", "t_vec_pt");
    }

    @Test
    public void testAnnTopNSkipsStalePartitionCompensation() throws Exception {
        String plan = getFragmentPlan("SELECT k1 FROM t_vec_pt "
                + "ORDER BY approx_l2_distance(embedding, [1,1,1,1,1,1,1,1]) LIMIT 5", TExplainLevel.VERBOSE);
        PlanTestBase.assertNotContains(plan, "UNION", "mv_vec_pt", "VECTORINDEX: OFF");
        PlanTestBase.assertContains(plan, "t_vec_pt", "VECTORINDEX: ON");
    }
}
