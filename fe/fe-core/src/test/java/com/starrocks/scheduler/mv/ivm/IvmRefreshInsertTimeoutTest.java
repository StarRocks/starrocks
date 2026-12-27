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
import com.starrocks.scheduler.Constants;
import com.starrocks.scheduler.Task;
import com.starrocks.scheduler.TaskBuilder;
import com.starrocks.scheduler.TaskRun;
import com.starrocks.scheduler.TaskRunBuilder;
import com.starrocks.server.GlobalStateMgr;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Map;

public class IvmRefreshInsertTimeoutTest extends IvmIcebergRefreshJobTestBase {
    @Test
    public void testIncrementalRefreshInsertTimeoutFollowsQueryTimeout() throws Exception {
        loadFact();
        MaterializedView mv = createFactMv("mv_insert_timeout", "incremental");
        String alterMv = "ALTER MATERIALIZED VIEW " + mv.getName() + " SET ";
        starRocksAssert.alterMvProperties(alterMv + "('session.query_timeout' = '100')");
        runJob(mv);

        loadFact();
        TaskRun run = newRun(mv);
        Assertions.assertEquals(Constants.TaskRunState.SUCCESS, executeBatch(run));
        Assertions.assertEquals("INCREMENTAL", executedRefreshMode(run));
        Assertions.assertEquals(100, refreshInsertTimeout(run));
        Assertions.assertFalse(mv.getTableProperty().getProperties().containsKey("session.insert_timeout"));
        runRemainingBatches(run);

        starRocksAssert.alterMvProperties(alterMv + "('session.query_timeout' = '200')");
        loadFact();
        run = newRun(mv);
        Assertions.assertEquals(Constants.TaskRunState.SUCCESS, executeBatch(run));
        Assertions.assertEquals("INCREMENTAL", executedRefreshMode(run));
        Assertions.assertEquals(200, refreshInsertTimeout(run));
        Assertions.assertFalse(mv.getTableProperty().getProperties().containsKey("session.insert_timeout"));
        runRemainingBatches(run);
    }

    private static int refreshInsertTimeout(TaskRun run) {
        return getMVTaskRunProcessor(run).getMVRefreshProcessor().getMvContext().getExecPlan()
                .getConnectContext().getSessionVariable().getInsertTimeoutS();
    }

    private static TaskRun newRun(MaterializedView mv) {
        Task task = GlobalStateMgr.getCurrentState().getTaskManager().getTask(TaskBuilder.getMvTaskName(mv.getId()));
        task.getProperties().put(TaskRun.IS_TEST, "true");
        return TaskRunBuilder.newBuilder(task).properties(Map.of()).build();
    }
}
