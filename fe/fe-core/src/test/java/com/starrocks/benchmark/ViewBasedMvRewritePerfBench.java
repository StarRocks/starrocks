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
 * JMH benchmark of view-based MV rewrite, with {@code enable_view_based_mv_rewrite} on and off. Run {@link #main}
 * from the IDE with the fe-core test classpath.
 *
 * <p>This is not a unit test and must not get {@code @Test} methods: JMH generates subclasses of this class, and the
 * FE UT run would execute every one of them. Each benchmark still asserts the expected plan, so that a scenario that
 * stops rewriting as intended fails instead of timing a different plan.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3)
@Measurement(iterations = 20)
@Fork(1)
public class ViewBasedMvRewritePerfBench extends MVTestBase {

    private static final int MV_NUM = 4;

    private static final String T2_VIEW_JOIN_QUERY = "select v1.v1, total1, total2 " +
            "from t2_view_1 v1 join t2_view_2 v2 " +
            "on v1.v1 = v2.v1";

    public static void main(String[] args) throws RunnerException {
        MockedClusterBenchRunner.run(ViewBasedMvRewritePerfBench.class);
    }

    @Setup(Level.Trial)
    public void setUpTrial() throws Exception {
        MVTestBase.beforeClass();

        // Env
        Config.mv_plan_cache_max_size = 1024;
        CachingMvPlanContextBuilder.getInstance().rebuildCache();
        starRocksAssert.getCtx().setDumpInfo(null);
        connectContext.getSessionVariable().setCboMaterializedViewRewriteCandidateLimit(1000);
        connectContext.getSessionVariable().setCboMaterializedViewRewriteRuleOutputLimit(1000);

        // Base tables
        starRocksAssert.withTable(cluster, "t0");
        starRocksAssert.withTable(cluster, "t1");
        starRocksAssert.withTable(cluster, "t2");
        cluster.runSql("test", "insert into t0 values(1, 1, 1), (2,2,2)");
        cluster.runSql("test", "insert into t1 values(1, 1, 1), (2,2,2)");

        starRocksAssert.withView("create view t0_view_1 as select v1, sum(v2) as total1 from t0 group by v1");
        starRocksAssert.withView("create view t0_view_2 as select v1, sum(v3) as total2 from t0 group by v1");
        starRocksAssert.withView("create view join_view_1 " +
                "as " +
                "select v1.v1, total1, total2 " +
                "from t0_view_1 v1 join t0_view_2 v2 " +
                "on v1.v1 = v2.v1");

        starRocksAssert.withRefreshedMaterializedView("create materialized view mv_agg_join_1 " +
                " refresh async as " +
                " select * from join_view_1");

        starRocksAssert.withRefreshedMaterializedView("create materialized view mv_agg_1 " +
                " refresh async as " +
                " select * from t0_view_1");

        // use another table
        starRocksAssert.withView("create view t1_view_1 as select k1, sum(v1) as total1 from t1 group by k1");
        starRocksAssert.withView("create view t1_view_2 as select k1, sum(v2) as total2 from t1 group by k1");
        starRocksAssert.withView("create view join_view_2 " +
                "as " +
                "select v1.k1, total1, total2 " +
                "from t1_view_1 v1 join t1_view_2 v2 " +
                "on v1.k1 = v2.k1");

        starRocksAssert.withView("create view t2_view_1 as select v1, sum(v2) as total1 from t2 group by v1");
        starRocksAssert.withView("create view t2_view_2 as select v1, sum(v3) as total2 from t2 group by v1");
        // MV_NUM MVs with same schema
        for (int i = 0; i < MV_NUM; i++) {
            // join MV
            String joinMV = "mv_candidate_join_" + i;
            starRocksAssert.withRefreshedMaterializedView("create materialized view " + joinMV +
                    " refresh async as " +
                    " select * from join_view_2");

            String viewJoinMv = "mv_candidate_view_join_" + i;
            starRocksAssert.withRefreshedMaterializedView("create materialized view " + viewJoinMv +
                    " refresh async as " + T2_VIEW_JOIN_QUERY);
        }
    }

    @TearDown(Level.Trial)
    public void tearDownTrial() throws Exception {
        MVTestBase.tearDown();
    }

    @Setup(Level.Iteration)
    public void setUpIteration() throws Exception {
        before();
        starRocksAssert.getCtx().getSessionVariable().setEnableQueryDump(false);
        connectContext.getSessionVariable().setEnableViewBasedMvRewrite(true);
    }

    @TearDown(Level.Iteration)
    public void tearDownIteration() throws Exception {
        after();
    }

    @Benchmark
    public void basic() throws Exception {
        starRocksAssert.query("select * from join_view_1").explainContains("mv_agg_join_1");
    }

    @Benchmark
    public void basicDisabled() throws Exception {
        connectContext.getSessionVariable().setEnableViewBasedMvRewrite(false);
        starRocksAssert.query("select * from join_view_1").explainWithout("mv_agg_join_1");
    }

    // the following two benchmarks compare view based mv rewrite with the original SPJG mv rewrite
    @Benchmark
    public void viewBasedVsSpjg() throws Exception {
        starRocksAssert.query("select * from t0_view_1").explainContains("mv_agg_1");
    }

    @Benchmark
    public void viewBasedVsSpjgDisabled() throws Exception {
        connectContext.getSessionVariable().setEnableViewBasedMvRewrite(false);
        starRocksAssert.query("select * from t0_view_1").explainContains("mv_agg_1");
    }

    @Benchmark
    public void manyMvs() throws Exception {
        starRocksAssert.query("select * from join_view_2").explainContains("mv_candidate_join_");
    }

    @Benchmark
    public void manyMvsDisabled() throws Exception {
        connectContext.getSessionVariable().setEnableViewBasedMvRewrite(false);
        starRocksAssert.query("select * from join_view_2").explainWithout("mv_candidate_join_");
    }

    @Benchmark
    public void manyMvsJoin() throws Exception {
        starRocksAssert.query(T2_VIEW_JOIN_QUERY).explainContains("mv_candidate_view_join_");
    }
}
