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

import com.starrocks.common.Pair;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.sql.optimizer.dump.QueryDumpInfo;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.sql.plan.ReplayFromDumpTestBase;
import com.starrocks.utframe.UtFrameUtils;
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
 * JMH benchmark of the planner on a specific query dump (an MV join rewrite). Run {@link #main} from the IDE with the
 * fe-core test classpath.
 *
 * <p>This is not a unit test and must not get {@code @Test} methods: JMH generates subclasses of this class, and the
 * FE UT run would execute every one of them.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3)
@Measurement(iterations = 10)
@Fork(1)
public class QueryDumpPlannerBench extends ReplayFromDumpTestBase {

    private String sql;

    public static void main(String[] args) throws RunnerException {
        MockedClusterBenchRunner.run(QueryDumpPlannerBench.class);
    }

    @Setup(Level.Trial)
    public void setUpTrial() throws Exception {
        ReplayFromDumpTestBase.beforeClass();
        String dump = getDumpInfoFromFile("query_dump/materialized-view/mv_join_rewrite");
        QueryDumpInfo queryDumpInfo = getDumpInfoFromJson(dump);
        sql = UtFrameUtils.setUpTestDump(connectContext, queryDumpInfo);
    }

    @TearDown(Level.Trial)
    public void tearDownTrial() throws Exception {
        UtFrameUtils.tearDownTestDump();
        ReplayFromDumpTestBase.afterClass();
    }

    @Setup(Level.Iteration)
    public void setUpIteration() {
        // Not before(): it resets BackendResourceStat, dropping the BE core counts setUpTestDump loaded from the dump.
        // It also forces cbo_push_down_aggregate_mode, which the dump's session variables should decide here.
        connectContext.setQueryId(UUIDUtil.genUUID());
        connectContext.setExecutionId(UUIDUtil.toTUniqueId(connectContext.getQueryId()));
        collectTables(starRocksAssert, existedTables);
        connectContext.setThreadLocalInfo();
    }

    @TearDown(Level.Iteration)
    public void tearDownIteration() throws Exception {
        after();
    }

    /**
     * round: 0.01 [+- 0.00], round.block: 0.00 [+- 0.00], round.gc: 0.00 [+- 0.00], GC.calls: 82, GC.time: 0.14,
     * time.total: 14.64, time.warmup: 0.82, time.bench: 13.82
     */
    @Benchmark
    public Pair<String, ExecPlan> benchDump() throws Exception {
        return UtFrameUtils.replaySql(connectContext, sql);
    }
}
