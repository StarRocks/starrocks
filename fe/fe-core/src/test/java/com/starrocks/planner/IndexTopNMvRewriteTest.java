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

import com.starrocks.common.Config;
import com.starrocks.common.FeConstants;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;

/**
 * An ANN (approx_* vector function) or BM25 score() query over a table that MVs cover skips MV rewrite: a union with
 * compensation from the base table, or an MV without the same vector index, loses the ANN index, and any MV changes
 * the BM25 scores. Queries without these functions still use MVs.
 */
public class IndexTopNMvRewriteTest extends MaterializedViewTestBase {

    private static final String INDEX_DEFS =
            "INDEX idx_gin (content) USING GIN ('imp_lib' = 'builtin', 'parser' = 'english', "
                    + "'index_options' = 'DOCS_AND_FREQS'), "
                    + "INDEX idx_vec (embedding) USING VECTOR ('index_type' = 'hnsw', 'dim' = '8', "
                    + "'metric_type' = 'l2_distance', 'is_vector_normed' = 'false', 'M' = '16', "
                    + "'efconstruction' = '40')";

    private static final String ANN_ORDER_BY =
            " ORDER BY approx_l2_distance(embedding, [1,1,1,1,1,1,1,1]) LIMIT 5";

    @BeforeAll
    public static void beforeClass() throws Exception {
        MaterializedViewTestBase.beforeClass();
        Config.enable_experimental_gin = true;
        FeConstants.enablePruneEmptyOutputScan = false;

        starRocksAssert.withTable("CREATE TABLE t_index_topn ("
                + " k BIGINT NOT NULL,"
                + " content VARCHAR(65533) NOT NULL,"
                + " embedding ARRAY<FLOAT> NOT NULL, "
                + INDEX_DEFS
                + ") DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 "
                + "PROPERTIES ('replication_num' = '1');");
        // A partial MV (k < 20000) with the same indexes: a query over the whole table can only use it
        // through union rewrite, while a query on k < 10000 is fully answered by it.
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv_index_topn "
                + "(k, content, embedding, " + INDEX_DEFS + ") "
                + "DISTRIBUTED BY HASH(k) BUCKETS 1 REFRESH DEFERRED MANUAL "
                + "PROPERTIES ('replication_num' = '1') "
                + "AS SELECT k, content, embedding FROM t_index_topn WHERE k < 20000;");
    }

    @Test
    public void testAnnTopNSkipsMvUnionRewrite() throws Exception {
        String plan = getVerboseExplain("SELECT k FROM t_index_topn" + ANN_ORDER_BY);
        assertNotContains(plan, "UNION", "mv_index_topn", "VECTORINDEX: OFF");
        assertContains(plan, "table: t_index_topn", "VECTORINDEX: ON");
        assertContains(plan, "LimitK: 5, Order: ASC");
    }

    @Test
    public void testPlainTopNStillUsesMvUnionRewrite() throws Exception {
        String plan = getVerboseExplain("SELECT k FROM t_index_topn ORDER BY k LIMIT 5");
        assertContains(plan, "UNION", "table: mv_index_topn", "table: t_index_topn");
    }

    @Test
    public void testAnnTopNKeepsTheBaseTableWhenAnMvCoversIt() throws Exception {
        // The MV answers k < 10000 on its own; the ANN search still runs on the base table's vector index.
        String plan = getVerboseExplain("SELECT k FROM t_index_topn WHERE k < 10000" + ANN_ORDER_BY);
        assertNotContains(plan, "UNION", "mv_index_topn", "VECTORINDEX: OFF");
        assertContains(plan, "table: t_index_topn", "VECTORINDEX: ON");
    }

    @Test
    public void testAnnTopNSkipsTextMatchRewrite() throws Exception {
        // The subquery is the MV's own definition, which text-based rewrite would replace with the MV.
        connectContext.getSessionVariable().setEnableMaterializedViewTextMatchRewrite(true);
        try {
            String plan = getVerboseExplain("SELECT k FROM (SELECT k, content, embedding FROM t_index_topn "
                    + "WHERE k < 20000) t" + ANN_ORDER_BY);
            assertNotContains(plan, "mv_index_topn", "VECTORINDEX: OFF");
            assertContains(plan, "table: t_index_topn", "VECTORINDEX: ON");
        } finally {
            connectContext.getSessionVariable().setEnableMaterializedViewTextMatchRewrite(false);
        }
    }

    @Test
    public void testAnnTopNThroughSubqueryAliasSkipsMvRewrite() throws Exception {
        // The order key is the distance a subquery outputs under another name.
        String plan = getVerboseExplain("SELECT k FROM (SELECT k, approx_l2_distance(embedding, [1,1,1,1,1,1,1,1]) "
                + "AS d FROM t_index_topn WHERE k < 30000) t ORDER BY d LIMIT 5");
        assertNotContains(plan, "UNION", "mv_index_topn");
        assertContains(plan, "table: t_index_topn");
    }

    @Test
    public void testAnnTopNThroughCteSkipsMvRewrite() throws Exception {
        // A CTE referenced once is inlined when the plan is built, so the distance is computed in the query.
        String plan = getVerboseExplain("WITH c AS (SELECT k, embedding FROM t_index_topn WHERE k < 30000) "
                + "SELECT k FROM c" + ANN_ORDER_BY);
        assertNotContains(plan, "UNION", "mv_index_topn", "VECTORINDEX: OFF");
        assertContains(plan, "table: t_index_topn", "VECTORINDEX: ON");
    }

    @Test
    public void testAnyApproxVectorFunctionSkipsMvRewrite() throws Exception {
        // approx_* functions are there for ANN searches, so the query stays off MVs even where this one is no
        // index top-k: a distance without a sort or inside an expression, two order keys, an order the l2 index
        // does not serve.
        for (String query : List.of(
                "SELECT k, approx_l2_distance(embedding, [1,1,1,1,1,1,1,1]) FROM t_index_topn WHERE k < 30000",
                "SELECT k, approx_l2_distance(embedding, [1,1,1,1,1,1,1,1]) + 1 FROM t_index_topn WHERE k < 30000",
                "SELECT k FROM t_index_topn WHERE k < 30000 "
                        + "ORDER BY approx_l2_distance(embedding, [1,1,1,1,1,1,1,1]), k LIMIT 5",
                "SELECT k FROM t_index_topn WHERE k < 30000 "
                        + "ORDER BY approx_l2_distance(embedding, [1,1,1,1,1,1,1,1]) DESC LIMIT 5",
                "SELECT k FROM t_index_topn WHERE k < 30000 "
                        + "ORDER BY approx_cosine_similarity(embedding, [1,1,1,1,1,1,1,1]) DESC LIMIT 5")) {
            String plan = getVerboseExplain(query);
            assertNotContains(plan, "UNION", "mv_index_topn");
            assertContains(plan, "table: t_index_topn");
        }
    }

    @Test
    public void testAnnTopNOverViewSkipsViewBasedMvRewrite() throws Exception {
        // View-based rewrite works on a separately prepared plan that keeps the view as a scan.
        starRocksAssert.withView("CREATE VIEW v_index_topn AS SELECT k, content, embedding FROM t_index_topn");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv_view_topn "
                + "DISTRIBUTED BY HASH(k) BUCKETS 1 REFRESH DEFERRED MANUAL "
                + "PROPERTIES ('replication_num' = '1') "
                + "AS SELECT k, content, embedding FROM v_index_topn WHERE k >= 30000 AND k < 40000;");
        connectContext.getSessionVariable().setEnableViewBasedMvRewrite(true);
        try {
            String plan = getVerboseExplain("SELECT k FROM v_index_topn WHERE k >= 31000 AND k < 32000"
                    + ANN_ORDER_BY);
            assertNotContains(plan, "mv_view_topn", "VECTORINDEX: OFF");
            assertContains(plan, "table: t_index_topn", "VECTORINDEX: ON");
        } finally {
            starRocksAssert.dropMaterializedView("mv_view_topn");
            starRocksAssert.dropView("v_index_topn");
        }
    }

    @Test
    public void testBm25TopNSkipsMvUnionRewrite() throws Exception {
        // Union rewrite of a MATCH query needs an MV that carries the same MATCH. Over that union the
        // score() is left unplanned and the query fails instead of ranking with BM25.
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv_match_topn "
                + "(k, content, embedding, " + INDEX_DEFS + ") "
                + "DISTRIBUTED BY HASH(k) BUCKETS 1 REFRESH DEFERRED MANUAL "
                + "PROPERTIES ('replication_num' = '1') "
                + "AS SELECT k, content, embedding FROM t_index_topn WHERE content MATCH 'apache' AND k < 20000;");
        try {
            String plan = getVerboseExplain("SELECT k, score() FROM t_index_topn WHERE content MATCH 'apache' "
                    + "ORDER BY score() DESC LIMIT 5");
            assertNotContains(plan, "UNION", "mv_match_topn");
            assertContains(plan, "table: t_index_topn", "BM25 SCORE:");

            // The MV answers this query on its own, but score() would then use the MV's statistics.
            plan = getVerboseExplain("SELECT k, score() FROM t_index_topn WHERE content MATCH 'apache' AND k < 10000 "
                    + "ORDER BY score() DESC LIMIT 5");
            assertNotContains(plan, "UNION", "mv_match_topn", "mv_index_topn");
            assertContains(plan, "table: t_index_topn", "BM25 SCORE:");

            // A plain MATCH filter over the same scan still uses union rewrite.
            plan = getVerboseExplain("SELECT k FROM t_index_topn WHERE content MATCH 'apache'");
            assertContains(plan, "UNION", "table: mv_match_topn", "table: t_index_topn");
        } finally {
            starRocksAssert.dropMaterializedView("mv_match_topn");
        }
    }
}
