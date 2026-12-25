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

package com.starrocks.scheduler.mv.ivm;

import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.OlapTable;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.thrift.TAdaptiveLoadSpillMerge;
import com.starrocks.thrift.TOlapTableSink;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

public class IvmLoadSpillMergeFlagTest extends IvmCloudNativeRefreshTestBase {
    private static final String DB = "db_ivm_load_spill_merge_flag";

    @BeforeAll
    public static void beforeClass() throws Exception {
        setUpSharedDataCluster(DB);
    }

    @Test
    public void testOnlyTheIncrementalRunOfAnIncrementalViewIsFlagged() throws Exception {
        OlapTable fact = createFact("fact_first_build");
        loadEveryPartition(fact);
        MaterializedView mv = createMv("mv_first_build", fact, "INCREMENTAL");
        List<Boolean> flags = captureFlags();

        runJob(mv, fact);
        Assertions.assertFalse(flags.isEmpty());
        Assertions.assertFalse(flags.contains(true), "the first full build is flagged: " + flags);

        flags.clear();
        loadPartition(fact, "p1");
        Assertions.assertEquals("INCREMENTAL", executedRefreshMode(runFirstBatch(mv)));
        Assertions.assertEquals(List.of(true), flags);

        flags.clear();
        loadPartition(fact, "p1");
        Assertions.assertEquals("PCT", executedRefreshMode(runForceFirstBatch(mv)));
        Assertions.assertEquals(List.of(false), flags, "a FORCE rebuild is flagged");
    }

    @Test
    public void testARunThatFallsBackToPctIsNotFlagged() throws Exception {
        OlapTable fact = createFact("fact_fallback");
        loadEveryPartition(fact);
        MaterializedView mv = createMv("mv_fallback", fact, "AUTO");
        List<Boolean> flags = captureFlags();
        runJob(mv, fact);

        flags.clear();
        loadPartition(fact, "p1");
        rejectIncrementalExecutionOnce();
        Assertions.assertEquals("PCT", executedRefreshMode(runFirstBatch(mv)));
        Assertions.assertEquals(List.of(false), flags);
    }

    @Test
    public void testAPctViewIsNotFlagged() throws Exception {
        OlapTable fact = createFact("fact_pct");
        loadEveryPartition(fact);
        MaterializedView mv = createMv("mv_pct", fact, "PCT");
        List<Boolean> flags = captureFlags();
        runJob(mv, fact);

        flags.clear();
        loadPartition(fact, "p1");
        Assertions.assertEquals("PCT", executedRefreshMode(runFirstBatch(mv)));
        Assertions.assertEquals(List.of(false), flags);
    }

    @Test
    public void testAViewCanTurnItOffForItsIncrementalRun() throws Exception {
        OlapTable fact = createFact("fact_turned_off");
        loadEveryPartition(fact);
        MaterializedView mv = createMv("mv_turned_off", fact, "INCREMENTAL");
        starRocksAssert.alterMvProperties("ALTER MATERIALIZED VIEW mv_turned_off " +
                "SET ('session.enable_adaptive_load_spill_merge' = 'false')");
        List<Boolean> flags = captureFlags();
        runJob(mv, fact);

        flags.clear();
        loadPartition(fact, "p1");
        Assertions.assertEquals("INCREMENTAL", executedRefreshMode(runFirstBatch(mv)));
        Assertions.assertEquals(List.of(false), flags);
    }

    @Test
    public void testAViewSetsTheSizesOfItsIncrementalRun() throws Exception {
        OlapTable fact = createFact("fact_sizes");
        loadEveryPartition(fact);
        MaterializedView mv = createMv("mv_sizes", fact, "INCREMENTAL");
        List<TAdaptiveLoadSpillMerge> merges = new ArrayList<>();
        mockLakeDml((insertStmt, execPlan) -> merges.add(sinkOf(execPlan).getAdaptive_load_spill_merge()));
        runJob(mv, fact);

        merges.clear();
        loadPartition(fact, "p1");
        runFirstBatch(mv);
        starRocksAssert.alterMvProperties("ALTER MATERIALIZED VIEW mv_sizes " +
                "SET ('session.adaptive_load_spill_merge_min_bytes' = '134217728')");
        starRocksAssert.alterMvProperties("ALTER MATERIALIZED VIEW mv_sizes " +
                "SET ('session.adaptive_load_spill_merge_tasks' = '4')");
        loadPartition(fact, "p1");
        runFirstBatch(mv);
        Assertions.assertEquals(List.of(sizes(256L << 20, 8), sizes(128L << 20, 4)), merges);
    }

    @Test
    public void testAnOrdinaryInsertFollowsTheSessionVariables() throws Exception {
        OlapTable source = createFact("fact_insert_source");
        createFact("fact_insert_target");
        loadEveryPartition(source);
        Assertions.assertFalse(sinkOf(planInsert("")).isSetAdaptive_load_spill_merge());
        Assertions.assertEquals(sizes(256L << 20, 8),
                sinkOf(planInsert("/*+ SET_VAR(enable_adaptive_load_spill_merge = true) */")).getAdaptive_load_spill_merge());
        Assertions.assertEquals(sizes(1L << 20, 3),
                sinkOf(planInsert("/*+ SET_VAR(enable_adaptive_load_spill_merge = true, " +
                        "adaptive_load_spill_merge_min_bytes = 1048576, adaptive_load_spill_merge_tasks = 3) */"))
                        .getAdaptive_load_spill_merge());
    }

    private static ExecPlan planInsert(String hint) throws Exception {
        return UtFrameUtils.getPlanAndFragment(starRocksAssert.getCtx(),
                "INSERT " + hint + " INTO fact_insert_target SELECT * FROM fact_insert_source").second;
    }

    private static TAdaptiveLoadSpillMerge sizes(long minBytes, int tasks) {
        return new TAdaptiveLoadSpillMerge().setMin_bytes(minBytes).setTasks(tasks);
    }

    private static List<Boolean> captureFlags() {
        List<Boolean> flags = new ArrayList<>();
        mockLakeDml((insertStmt, execPlan) -> flags.add(sinkOf(execPlan).isSetAdaptive_load_spill_merge()));
        return flags;
    }

    private static TOlapTableSink sinkOf(ExecPlan plan) {
        TOlapTableSink sink = plan.getFragments().get(0).toThrift().getOutput_sink().getOlap_table_sink();
        Assertions.assertTrue(sink.isIs_lake_table());
        return sink;
    }
}
