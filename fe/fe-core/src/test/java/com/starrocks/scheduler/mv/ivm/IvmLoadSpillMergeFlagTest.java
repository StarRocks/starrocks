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
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.TableName;
import com.starrocks.connector.iceberg.MockIcebergMetadata;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.scheduler.TaskRunContext;
import com.starrocks.scheduler.mv.MVRefreshProcessor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.DmlStmt;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.plan.ConnectorPlanTestBase;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.thrift.TAdaptiveLoadSpillMerge;
import com.starrocks.thrift.TOlapTableSink;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class IvmLoadSpillMergeFlagTest extends IvmIcebergRefreshJobTestBase {
    /** What each write of a refresh sent to the CNs, null when it left the merge size to them. */
    private final List<TAdaptiveLoadSpillMerge> merges = new ArrayList<>();

    /** Hides the shared-nothing cluster of the base class: only a write to a cloud native table carries the sizes. */
    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster(RunMode.SHARED_DATA);
        connectContext = UtFrameUtils.createDefaultCtx();
        UtFrameUtils.setDefaultConfigForAsyncMVTest(connectContext);
        starRocksAssert = new StarRocksAssert(connectContext);
        starRocksAssert.withDatabase(DB_NAME).useDatabase(DB_NAME);
        ConnectorPlanTestBase.mockCatalog(connectContext, MockIcebergMetadata.MOCKED_ICEBERG_CATALOG_NAME);
    }

    /** The shared DML fake bumps replica versions through LocalTablet, which a cloud native view does not have. */
    @BeforeEach
    public void captureWrites() {
        new MockUp<StmtExecutor>() {
            @Mock
            public void handleDMLStmt(ExecPlan execPlan, DmlStmt stmt) {
                InsertStmt insertStmt = (InsertStmt) stmt;
                merges.add(sinkOf(execPlan).getAdaptive_load_spill_merge());
                TableName tableName = TableName.fromTableRef(insertStmt.getTableRef());
                OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                        .getTable(tableName.getDb(), tableName.getTbl());
                for (Long partitionId : insertStmt.getTargetPartitionIds()) {
                    PhysicalPartition partition = table.getPartition(partitionId).getDefaultPhysicalPartition();
                    partition.setVisibleVersion(partition.getVisibleVersion() + 1, System.currentTimeMillis());
                }
            }
        };
    }

    @Test
    public void testOnlyTheIncrementalRunOfAnIncrementalViewIsFlagged() throws Exception {
        MaterializedView mv = createFactMv("mv_first_build", "incremental");
        runJob(mv);
        assertNoneFlagged("the first full build is flagged");

        merges.clear();
        loadFact();
        Assertions.assertEquals("INCREMENTAL", executedRefreshMode(runFirstBatch(mv)));
        Assertions.assertEquals(List.of(sizes(256L << 20, 8)), merges);

        merges.clear();
        loadFact();
        Assertions.assertEquals("PCT", executedRefreshMode(runForceFirstBatch(mv)));
        assertNoneFlagged("a FORCE rebuild is flagged");
    }

    @Test
    public void testARunThatFallsBackToPctIsNotFlagged() throws Exception {
        MaterializedView mv = createFactMv("mv_fallback", "auto");
        runJob(mv);

        merges.clear();
        loadFact();
        failOnceAfterIncrementalPlanning();
        Assertions.assertEquals("PCT", executedRefreshMode(runFirstBatch(mv)));
        assertNoneFlagged("the fallback is flagged");
    }

    @Test
    public void testAPctViewIsNotFlagged() throws Exception {
        MaterializedView mv = createFactMv("mv_pct", "pct");
        runJob(mv);

        merges.clear();
        loadFact();
        Assertions.assertEquals("PCT", executedRefreshMode(runFirstBatch(mv)));
        assertNoneFlagged("a PCT refresh is flagged");
    }

    @Test
    public void testAViewCanTurnItOffForItsIncrementalRun() throws Exception {
        MaterializedView mv = createFactMv("mv_turned_off", "incremental");
        starRocksAssert.alterMvProperties("ALTER MATERIALIZED VIEW mv_turned_off " +
                "SET ('session.enable_adaptive_load_spill_merge' = 'false')");
        runJob(mv);

        merges.clear();
        loadFact();
        Assertions.assertEquals("INCREMENTAL", executedRefreshMode(runFirstBatch(mv)));
        assertNoneFlagged("the view turned it off");
    }

    @Test
    public void testAViewSetsTheSizesOfItsIncrementalRun() throws Exception {
        MaterializedView mv = createFactMv("mv_sizes", "incremental");
        starRocksAssert.alterMvProperties("ALTER MATERIALIZED VIEW mv_sizes " +
                "SET ('session.adaptive_load_spill_merge_min_bytes' = '134217728')");
        starRocksAssert.alterMvProperties("ALTER MATERIALIZED VIEW mv_sizes " +
                "SET ('session.adaptive_load_spill_merge_tasks' = '4')");
        runJob(mv);

        merges.clear();
        loadFact();
        Assertions.assertEquals("INCREMENTAL", executedRefreshMode(runFirstBatch(mv)));
        Assertions.assertEquals(List.of(sizes(128L << 20, 4)), merges);
    }

    @Test
    public void testAnOrdinaryInsertFollowsTheSessionVariables() throws Exception {
        starRocksAssert.withTable("CREATE TABLE insert_target (id INT, data STRING) DISTRIBUTED BY HASH(id) BUCKETS 1");
        Assertions.assertFalse(sinkOf(planInsert("")).isSetAdaptive_load_spill_merge());
        Assertions.assertEquals(sizes(256L << 20, 8),
                sinkOf(planInsert("/*+ SET_VAR(enable_adaptive_load_spill_merge = true) */")).getAdaptive_load_spill_merge());
        Assertions.assertEquals(sizes(1L << 20, 3),
                sinkOf(planInsert("/*+ SET_VAR(enable_adaptive_load_spill_merge = true, " +
                        "adaptive_load_spill_merge_min_bytes = 1048576, adaptive_load_spill_merge_tasks = 3) */"))
                        .getAdaptive_load_spill_merge());
    }

    private void assertNoneFlagged(String message) {
        Assertions.assertFalse(merges.isEmpty(), "nothing was written");
        Assertions.assertEquals(Collections.nCopies(merges.size(), null), merges, message);
    }

    private static void failOnceAfterIncrementalPlanning() {
        boolean[] armed = {true};
        new MockUp<MVIVMRefreshProcessor>() {
            @Mock
            public MVRefreshProcessor.ProcessExecPlan getProcessExecPlan(Invocation invocation,
                                                                          TaskRunContext taskRunContext) {
                MVRefreshProcessor.ProcessExecPlan plan = invocation.proceed();
                if (armed[0]) {
                    armed[0] = false;
                    throw new SemanticException("incremental planning failed (simulated)");
                }
                return plan;
            }
        };
    }

    private static ExecPlan planInsert(String hint) throws Exception {
        return UtFrameUtils.getPlanAndFragment(connectContext,
                "INSERT " + hint + " INTO insert_target SELECT id, data FROM insert_target").second;
    }

    private static TAdaptiveLoadSpillMerge sizes(long minBytes, int tasks) {
        return new TAdaptiveLoadSpillMerge().setMin_bytes(minBytes).setTasks(tasks);
    }

    private static TOlapTableSink sinkOf(ExecPlan plan) {
        TOlapTableSink sink = plan.getFragments().get(0).toThrift().getOutput_sink().getOlap_table_sink();
        Assertions.assertTrue(sink.isIs_lake_table());
        return sink;
    }
}
