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

package com.starrocks.benchmark;

import com.starrocks.common.Config;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.optimizer.CachingMvPlanContextBuilder;
import com.starrocks.sql.optimizer.rule.transformation.materialization.MVTestBase;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.runner.RunnerException;

import java.util.concurrent.TimeUnit;

/**
 * JMH benchmark of MV rewrite with many identical candidate MVs, comparing runs with and without
 * {@code cbo_materialized_view_rewrite_rule_output_limit} and {@code cbo_materialized_view_rewrite_candidate_limit}.
 * Run {@link #main} from the IDE with the fe-core test classpath.
 *
 * <p>This is not a unit test and must not get {@code @Test} methods: JMH generates subclasses of this class, and the
 * FE UT run would execute every one of them. Each benchmark still asserts that the query is rewritten, so that a
 * scenario that stops hitting the MVs fails instead of timing a different plan.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3)
@Measurement(iterations = 20)
@Fork(1)
public class MvRewritePerfBench extends MVTestBase {

    private static final int MV_NUM = 40;

    private static final String JOIN_QUERY = " select t0.v1, t0.v2, t0.v3, t1.k1 from t0 left join t1 on t0.v1 = t1.v1";
    private static final String AGG_QUERY =
            " select t0.v1, sum(t1.v1), count(t1.v2) from t0 left join t1 on t0.v1 = t1.v1 group by t0.v1";

    public static void main(String[] args) throws RunnerException {
        MockedClusterBenchRunner.run(MvRewritePerfBench.class);
    }

    @Setup(Level.Trial)
    public void setUpTrial() throws Exception {
        MVTestBase.beforeClass();

        // Env
        Config.mv_plan_cache_max_size = 1024;
        CachingMvPlanContextBuilder.getInstance().rebuildCache();
        starRocksAssert.getCtx().setDumpInfo(null);

        // Base tables
        starRocksAssert.withTable(cluster, "t0");
        starRocksAssert.withTable(cluster, "t1");
        cluster.runSql("test", "insert into t0 values(1, 1, 1), (2,2,2)");
        cluster.runSql("test", "insert into t1 values(1, 1, 1), (2,2,2)");

        // MV_NUM msv with same schema
        for (int i = 0; i < MV_NUM; i++) {
            // join MV
            String joinMV = "mv_candidate_join_" + i;
            starRocksAssert.withRefreshedMaterializedView("create materialized view " + joinMV +
                    " refresh async as " + JOIN_QUERY);

            // agg MV
            String aggMV = "mv_candidate_agg_" + i;
            starRocksAssert.withRefreshedMaterializedView("create materialized view " + aggMV +
                    " refresh async as " + AGG_QUERY);
        }

        LOG.info("prepared {} materialized views", MV_NUM);
    }

    @TearDown(Level.Trial)
    public void tearDownTrial() throws Exception {
        MVTestBase.tearDown();
    }

    @Setup(Level.Iteration)
    public void setUpIteration() throws Exception {
        before();
        starRocksAssert.getCtx().getSessionVariable().setEnableQueryDump(false);
        starRocksAssert.getCtx().getSessionVariable().setCboMaterializedViewRewriteRuleOutputLimit(
                SessionVariable.DEFAULT_SESSION_VARIABLE.getCboMaterializedViewRewriteRuleOutputLimit());
        starRocksAssert.getCtx().getSessionVariable().setCboMaterializedViewRewriteCandidateLimit(
                SessionVariable.DEFAULT_SESSION_VARIABLE.getCboMaterializedViewRewriteCandidateLimit());
    }

    @TearDown(Level.Iteration)
    public void tearDownIteration() throws Exception {
        after();
    }

    @Benchmark
    public void joinWithRuleOutputLimit() throws Exception {
        starRocksAssert.getCtx().getSessionVariable().setCboMaterializedViewRewriteRuleOutputLimit(3);
        starRocksAssert.query(JOIN_QUERY).explainContains("mv_candidate_join");
    }

    @Benchmark
    public void joinWithoutRuleOutputLimit() throws Exception {
        starRocksAssert.getCtx().getSessionVariable().setCboMaterializedViewRewriteRuleOutputLimit(1000);
        starRocksAssert.query(JOIN_QUERY).explainContains("mv_candidate_join");
    }

    @Benchmark
    public void joinWithCandidateLimit() throws Exception {
        starRocksAssert.getCtx().getSessionVariable().setCboMaterializedViewRewriteCandidateLimit(3);
        starRocksAssert.getCtx().getSessionVariable().setCboMaterializedViewRewriteRuleOutputLimit(0);
        starRocksAssert.query(JOIN_QUERY).explainContains("mv_candidate_join");
    }

    @Benchmark
    public void joinWithoutCandidateLimit() throws Exception {
        starRocksAssert.getCtx().getSessionVariable().setCboMaterializedViewRewriteCandidateLimit(0);
        starRocksAssert.getCtx().getSessionVariable().setCboMaterializedViewRewriteRuleOutputLimit(0);
        starRocksAssert.query(JOIN_QUERY).explainContains("mv_candidate_join");
    }

    @Benchmark
    public void aggWithRuleOutputLimit() throws Exception {
        starRocksAssert.getCtx().getSessionVariable().setCboMaterializedViewRewriteRuleOutputLimit(3);
        starRocksAssert.query(AGG_QUERY).explainContains("mv_candidate_agg");
    }

    @Benchmark
    public void aggWithoutRuleOutputLimit() throws Exception {
        starRocksAssert.getCtx().getSessionVariable().setCboMaterializedViewRewriteRuleOutputLimit(1000);
        starRocksAssert.query(AGG_QUERY).explainContains("mv_candidate_agg");
    }
}
