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

import com.starrocks.catalog.BaseTableInfo;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.common.tvr.TvrTableDelta;
import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.load.loadv2.IVMInsertLoadTxnCallback;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.scheduler.Constants;
import com.starrocks.scheduler.ExecuteOption;
import com.starrocks.scheduler.Task;
import com.starrocks.scheduler.TaskBuilder;
import com.starrocks.scheduler.TaskManager;
import com.starrocks.scheduler.TaskRun;
import com.starrocks.scheduler.mv.MVRefreshProcessor;
import com.starrocks.scheduler.mv.hybrid.MVHybridRefreshProcessor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.DmlStmt;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.transaction.InsertTxnCommitAttachment;
import com.starrocks.transaction.TransactionException;
import com.starrocks.transaction.TransactionState;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * EXPLAIN / TRACE REFRESH plans a refresh but must not touch the pinning state a refresh in flight commits from.
 */
public class IvmExplainPinStateIsolationTest extends MVIVMIcebergTestBase {
    private static final String QUERY = "SELECT id, data, date FROM `iceberg0`.`partitioned_db`.`t1`";

    @BeforeAll
    public static void beforeClass() throws Exception {
        MVIVMIcebergTestBase.beforeClass();
        starRocksAssert.useDatabase("test");
    }

    @Test
    public void testExplainOnThePctPathLeavesTheStagedWindowAlone() throws Exception {
        // Without a baseline the view rebuilds through PCT, and so does its EXPLAIN.
        MaterializedView mv = createMaterializedViewWithRefreshMode(QUERY, "incremental", "`date`", null);
        advanceTableVersionTo(2);
        mockListTableDeltaTraits();
        MaterializedView.AsyncRefreshContext context = mv.getRefreshScheme().getAsyncRefreshContext();
        context.replaceTempBaseTableInfoTvrDeltaMap("in-flight", Map.of(baseTableInfo(mv), TvrTableDelta.of(0L, 1L)));
        Map<BaseTableInfo, TvrVersionRange> staged = new HashMap<>(context.getTempBaseTableInfoTvrDeltaMap());

        TaskRun explainRun = explain(mv);

        Assertions.assertEquals("in-flight", context.getTempTvrOwnerStartTaskRunId());
        Assertions.assertEquals(staged, context.getTempBaseTableInfoTvrDeltaMap());
        // The explain still plans against a snapshot it froze, just not one the view keeps.
        Assertions.assertEquals(1, explainRun.getStatus().getMvTaskRunExtraMessage().getPinnedSnapshotIdMap().size());
        context.clearTempBaseTableInfoTvrDeltaState();
    }

    @Test
    public void testBatchedRebuildKeepsItsPinThroughAnExplain() throws Exception {
        MaterializedView mv = createMaterializedViewWithRefreshMode(QUERY, "incremental", "`date`",
                Map.of("partition_refresh_number", "1"));
        advanceTableVersionTo(2);
        mockListTableDeltaTraits();
        TaskRun batch = withMVRefreshTaskRun("test", mv);
        MaterializedView.AsyncRefreshContext context = mv.getRefreshScheme().getAsyncRefreshContext();
        String job = context.getTempTvrOwnerStartTaskRunId();
        Map<BaseTableInfo, TvrVersionRange> frozen = new HashMap<>(context.getTempBaseTableInfoTvrDeltaMap());
        Assertions.assertNotNull(job);

        explain(mv);

        Assertions.assertEquals(job, mv.getRefreshScheme().getAsyncRefreshContext().getTempTvrOwnerStartTaskRunId());
        int batches = 1;
        for (batch = nextOf(batch); batch != null; batch = nextOf(batch)) {
            batch.initStatus(UUIDUtil.genUUID().toString(), System.currentTimeMillis());
            Assertions.assertEquals(Constants.TaskRunState.SUCCESS, batch.executeTaskRun());
            batches++;
        }
        Assertions.assertTrue(batches > 1, "the rebuild was not batched");
        Assertions.assertEquals(frozen.get(baseTableInfo(mv)).end(), tvrBaseline(mv).get(baseTableInfo(mv)).end());
    }

    @Test
    public void testCommitRefusesAWindowAnotherRunStaged() throws Exception {
        MaterializedView mv = createMaterializedViewWithRefreshMode(QUERY, "incremental");
        seedTvrBaselineAtVersionZero(mv);
        MaterializedView.AsyncRefreshContext context = mv.getRefreshScheme().getAsyncRefreshContext();
        Map<BaseTableInfo, TvrVersionRange> window = Map.of(baseTableInfo(mv), TvrTableDelta.of(0L, 1L));

        context.replaceTempBaseTableInfoTvrDeltaMap("other-run", window);
        TransactionState replaced = insertTxnState();
        Assertions.assertThrows(TransactionException.class,
                () -> new IVMInsertLoadTxnCallback(mv.getDbId(), mv.getId(), "this-run").beforeCommitted(replaced));
        Assertions.assertNull(commitInfoOf(replaced));

        context.replaceTempBaseTableInfoTvrDeltaMap("this-run", window);
        TransactionState own = insertTxnState();
        new IVMInsertLoadTxnCallback(mv.getDbId(), mv.getId(), "this-run").beforeCommitted(own);
        Assertions.assertNotNull(commitInfoOf(own));

<<<<<<< HEAD
        // A window cleared under the run (ALTER ... ACTIVE / INACTIVE) still commits with nothing to install.
        context.clearTempBaseTableInfoTvrDeltaState();
        TransactionState cleared = insertTxnState();
        new IVMInsertLoadTxnCallback(mv.getDbId(), mv.getId(), "this-run").beforeCommitted(cleared);
=======
        // A window cleared under the run (ALTER ... ACTIVE / INACTIVE) fails the commit instead of applying it unrecorded.
        refreshContext(mv).clearTempBaseTableInfoTvrDeltaState();
        TransactionState cleared = insertTxnState();
        Assertions.assertThrows(TransactionException.class,
                () -> commitCallback(mv, "this-run").beforeCommitted(cleared));
>>>>>>> 9d76568 ([BugFix] Stage the IVM change window under the MV write lock (#86651))
        Assertions.assertNull(commitInfoOf(cleared));
    }

    @Test
    public void testIncrementalInsertCarriesItsRunAsTheStagingOwner() throws Exception {
        MaterializedView mv = createMaterializedViewWithRefreshMode(QUERY, "incremental");
        seedTvrBaselineAtVersionZero(mv);
        advanceTableVersionTo(2);
        mockListTableDeltaTraitsPerVersion(1, 1);
        List<String> owners = new ArrayList<>();
        new MockUp<StmtExecutor>() {
            @Mock
            public void handleDMLStmt(ExecPlan execPlan, DmlStmt stmt) {
                owners.add(ConnectContext.get().getTvrStagingOwner());
            }
        };

        TaskRun run = withMVRefreshTaskRun("test", mv);

        Assertions.assertEquals("INCREMENTAL", run.getStatus().getMvTaskRunExtraMessage().getRefreshMode());
        Assertions.assertEquals(List.of(run.getStatus().getStartTaskRunId()), owners);
        Assertions.assertNull(ConnectContext.get().getTvrStagingOwner());
    }

    private static TaskRun explain(MaterializedView mv) throws Exception {
        TaskManager taskManager = GlobalStateMgr.getCurrentState().getTaskManager();
        Task task = taskManager.getTask(TaskBuilder.getMvTaskName(mv.getId()));
        ExecuteOption option = new ExecuteOption(Constants.TaskRunPriority.HIGH.value(), false,
                new HashMap<>(task.getProperties()));
        StatementBase statement = getAnalyzedPlan("EXPLAIN REFRESH MATERIALIZED VIEW " + mv.getName(),
                starRocksAssert.getCtx());
        TaskRun taskRun = taskManager.buildTaskRun(task, option);
        taskManager.getMVRefreshExecPlan(taskRun, task, option, statement);
        return taskRun;
    }

    private static TaskRun nextOf(TaskRun executed) {
        MVRefreshProcessor processor = getMVTaskRunProcessor(executed).getMVRefreshProcessor();
        if (processor instanceof MVHybridRefreshProcessor hybrid) {
            return hybrid.getCurrentProcessor().getNextTaskRun();
        }
        return processor.getNextTaskRun();
    }

    private static BaseTableInfo baseTableInfo(MaterializedView mv) {
        List<BaseTableInfo> infos = mv.getBaseTableInfos();
        Assertions.assertEquals(1, infos.size());
        return infos.get(0);
    }

    private static Map<BaseTableInfo, TvrVersionRange> tvrBaseline(MaterializedView mv) {
        return mv.getRefreshScheme().getAsyncRefreshContext().getBaseTableInfoTvrVersionRangeMap();
    }

    private static Object commitInfoOf(TransactionState txnState) {
        return ((InsertTxnCommitAttachment) txnState.getTxnCommitAttachment()).getIvmRefreshCommitInfo();
    }
}
